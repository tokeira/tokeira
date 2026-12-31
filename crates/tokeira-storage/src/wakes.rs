//! What this process's commits tell this process's background loops.
//!
//! A background loop looks for rows that are left to work on. While it finds none it looks
//! ever more seldom, and it can only do that because the store tells it of each row that is
//! written for it. So this belongs to the store and not to the callers: they commit from many
//! places, and one that forgot to tell would show only as work that is a minute late.
//!
//! # How it stays complete
//!
//! Each function that writes such a row takes a `Written` and names the part of a loop's work
//! that the row belongs to. The transaction around it hands the `Written` to
//! `StoreWakes::tell` once it is over, unless it certainly wrote nothing. A commit whose
//! answer was lost may have written, so it tells too, and at worst a loop looks in vain.
//!
//! # What it promises
//!
//! - A row is told once its transaction is over, so a loop that is woken can read it. If the
//!   answer to the commit takes longer than a tenth of a second, or the caller goes away before
//!   it, nobody knows when that is. Then the row is told ten times a second until the answer is
//!   there or the store is done with the connection, and once more then. Only a commit whose
//!   connection broke or was closed can land after its last wake-up. The looks that follow it
//!   find that.
//! - The rounds over the outgoing work can also ask which commits wait long for their answer
//!   ([`StoreWakes::late_outgoing`]). That is no wake-up, and asking changes nothing.
//! - Nothing is noted for a part before a loop has waited for it. In a fleet most loops never
//!   rest and so never wait, and what was noted for them would only grow. A loop therefore
//!   looks once more after it has begun to wait, before it rests for longer.
//! - Between two waits nothing is lost. What was told meanwhile ends the next wait at once.
//! - There is at most one note for each part, however many commits there were.
//!
//! What another process commits is never told. A loop whose rows another process can write
//! keeps its pace.

use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError, RwLock},
    time::Duration,
};

#[cfg(any(test, feature = "dsql", feature = "test-support"))]
use std::pin::pin;
#[cfg(any(test, feature = "test-support"))]
use std::sync::atomic::{AtomicBool, Ordering};

use time::OffsetDateTime;
use tokeira_kernel::OperationKind;
#[cfg(any(test, feature = "test-support"))]
use tokeira_types::TaskKind;
use tokeira_types::{QueueKey, ShardId};
use tokio::{sync::Notify, time::Instant};

use crate::{
    ActivityDiscoveryRange, IntentRow, OperationRow, WorkflowDiscoveryRange, WorkflowDispatchRow,
};
#[cfg(any(test, feature = "test-support"))]
use crate::{
    WorkflowDispatchRouting,
    test_hooks::{HintGate, Rediscovery, ResourceKey},
};

#[cfg(test)]
pub(crate) mod contract;
#[cfg(test)]
mod tests;

/// What finds the work of a wake-up that is lost.
#[cfg(any(test, feature = "test-support"))]
const SAFETY_LOOK: &str = "the loop's next look";

#[cfg(any(test, feature = "test-support"))]
tokio::task_local! {
    /// Set within [`StoreWakes::unanswered`]: what was written there and isn't told yet.
    static HELD_BACK: Arc<Mutex<Vec<Written>>>;
}

/// One of the streams of a shard's outgoing work, each of which is read by itself.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum OutgoingStream {
    /// What open runs ask of others, one stream for each kind.
    Operation(OperationKind),
    /// What closed runs leave behind for others.
    Intent,
    /// Runs that were written in parts and are published, but not yet settled.
    Publication,
}

/// The tasks that one look of discovery asks for.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum DiscoveryRange {
    /// Workflow tasks of a queue that is not sticky.
    Workflow(WorkflowDiscoveryRange),
    /// Activity tasks of a queue.
    Activity(ActivityDiscoveryRange),
}

type Streams = BTreeSet<(ShardId, OutgoingStream)>;

/// Queues, each with the time from which the first task that was written can be found.
type Queues = HashMap<DiscoveryRange, OffsetDateTime>;

/// How often the loops are told of a commit that isn't over. The server may have applied it at
/// any moment, and a loop that didn't rest would find its rows at its next look. So this is as
/// short as the shortest pace of a loop that can rest, which is that of the outgoing work. A
/// commit is nearly always answered sooner, and then the loops are told once.
#[cfg(any(test, feature = "dsql", feature = "test-support"))]
const TOLD_EVERY: Duration = Duration::from_millis(100);

/// Wait for `over`, which ends a commit, and call `tell` every tenth of a second until then.
#[cfg(any(test, feature = "dsql", feature = "test-support"))]
pub(crate) async fn telling_until<F: Future>(over: F, tell: impl Fn()) -> F::Output {
    let mut over = pin!(over);
    loop {
        tokio::select! {
            // An answer that is there makes one more wake-up needless.
            biased;
            ended = &mut over => return ended,
            () = tokio::time::sleep(TOLD_EVERY) => tell(),
        }
    }
}

/// How long a commit has waited for its answer before each round over the outgoing work reads
/// its streams. DSQL answers within 10 to 40 ms as a rule. Such a commit names them itself once
/// it is over, and a read before that would only be one more.
const LATE: Duration = Duration::from_millis(50);

/// The commits that wrote outgoing work and aren't over, each with the time at which it was sent.
type Commits = Mutex<BTreeMap<u64, (Instant, Streams)>>;

/// One of them. It is over when this is dropped.
#[cfg(any(test, feature = "dsql", feature = "test-support"))]
#[derive(Debug)]
pub(crate) struct Sent(Arc<Commits>, u64);

#[cfg(any(test, feature = "dsql", feature = "test-support"))]
impl Drop for Sent {
    fn drop(&mut self) {
        let mut commits = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        commits.remove(&self.1);
    }
}

/// The parts that one transaction has written rows into.
///
/// Each attempt of a write has its own. One for all of them would also name what an attempt
/// wrote that was refused.
#[derive(Clone, Debug, Default)]
pub(crate) struct Written {
    images: BTreeSet<u32>,
    /// Shards, each with the time at which the first of its sticky tasks was scheduled.
    sticky: BTreeMap<ShardId, OffsetDateTime>,
    schedules: bool,
    outgoing: Streams,
    queues: Queues,
}

impl Written {
    /// A visibility record was written into `partition`.
    pub(crate) fn image(&mut self, partition: u32) {
        self.images.insert(partition);
    }

    /// A workflow task was written, whether it was there before or not.
    pub(crate) fn workflow_task(&mut self, row: &WorkflowDispatchRow) {
        match row.range() {
            // No look asks when a workflow task was scheduled, so each can be found at once.
            // Its own time could be later than now, if a node whose clock was ahead set it.
            Some(range) => self.task(DiscoveryRange::Workflow(range), OffsetDateTime::UNIX_EPOCH),
            None => self.sticky_task(row.execution_home, row.scheduled_at),
        }
    }

    fn sticky_task(&mut self, home: ShardId, scheduled_at: OffsetDateTime) {
        self.sticky
            .entry(home)
            .and_modify(|first| *first = scheduled_at.min(*first))
            .or_insert(scheduled_at);
    }

    /// An activity task was written into `queue`. No look returns it before `dispatch_at`.
    pub(crate) fn activity_task(&mut self, queue: &QueueKey, dispatch_at: OffsetDateTime) {
        let range = ActivityDiscoveryRange::of(queue);
        self.task(DiscoveryRange::Activity(range), dispatch_at);
    }

    fn task(&mut self, range: DiscoveryRange, from: OffsetDateTime) {
        merge_task(&mut self.queues, range, from);
    }

    /// An operation was written. One that waits for its next attempt counts as well, because
    /// a look returns it.
    pub(crate) fn operation(&mut self, row: &OperationRow) {
        let stream = OutgoingStream::Operation(row.incarnation.key.kind);
        self.outgoing.insert((row.source_home, stream));
    }

    /// Something was written that a closed run leaves behind.
    pub(crate) fn intent(&mut self, row: &IntentRow) {
        self.outgoing
            .insert((row.source_home, OutgoingStream::Intent));
    }

    /// A run that was written in parts was published.
    pub(crate) fn publication(&mut self, home: ShardId) {
        self.outgoing.insert((home, OutgoingStream::Publication));
    }

    /// It was set when a schedule is due.
    pub(crate) fn schedule(&mut self) {
        self.schedules = true;
    }
}

fn merge_task(queues: &mut Queues, range: DiscoveryRange, from: OffsetDateTime) {
    queues
        .entry(range)
        .and_modify(|first| *first = from.min(*first))
        .or_insert(from);
}

/// Names that a loop takes all at once.
#[derive(Debug, Default)]
struct Names<T> {
    names: Mutex<T>,
    added: Notify,
}

impl<T: Default + PartialEq> Names<T> {
    fn lock(&self) -> MutexGuard<'_, T> {
        // Each critical section is one merge or one take, so the names are whole.
        self.names.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn add(&self, merge: impl FnOnce(&mut T)) {
        merge(&mut self.lock());
        self.added.notify_one();
    }

    /// Whoever drops this future loses nothing: it takes the names and returns them without
    /// a pause in between.
    async fn take(&self) -> T {
        loop {
            self.added.notified().await;
            let taken = std::mem::take(&mut *self.lock());
            // Two commits can leave one permit each, and the first take has the names of
            // both.
            if taken != T::default() {
                return taken;
            }
        }
    }
}

/// Tells this process's loops what this process's commits have written.
///
/// There is one for each process, and one loop waits for each part. Of two loops that wait
/// for the same part only one is woken.
#[derive(Debug, Default)]
pub struct StoreWakes {
    /// The partitions that a loop has waited for.
    images: RwLock<BTreeMap<u32, Arc<Notify>>>,
    /// The shards whose sticky tasks a loop has waited for. Each has the time at which the
    /// first of the tasks was scheduled that were written since the loop's last wait.
    sticky: RwLock<BTreeMap<ShardId, Arc<Names<Option<OffsetDateTime>>>>>,
    // Each of these is there once a loop has waited for it.
    schedules: OnceLock<Arc<Notify>>,
    outgoing: OnceLock<Arc<Names<Streams>>>,
    queues: OnceLock<Arc<Names<Queues>>>,
    /// Those that a loop asks for in each round, whether it was told or not.
    commits: Arc<Commits>,
    #[cfg(any(test, feature = "test-support"))]
    gate: OnceLock<Arc<dyn HintGate>>,
    #[cfg(any(test, feature = "test-support"))]
    never_rest: AtomicBool,
}

/// What notifies the loop that has waited for a part.
fn listener<K: Ord, N>(parts: &RwLock<BTreeMap<K, Arc<N>>>, part: K) -> Option<Arc<N>> {
    let parts = parts.read().unwrap_or_else(PoisonError::into_inner);
    parts.get(&part).cloned()
}

/// What notifies the loop that waits for a part from now on.
fn listen<K: Ord + Copy, N: Default>(parts: &RwLock<BTreeMap<K, Arc<N>>>, part: K) -> Arc<N> {
    listener(parts, part).unwrap_or_else(|| {
        let mut parts = parts.write().unwrap_or_else(PoisonError::into_inner);
        Arc::clone(parts.entry(part).or_default())
    })
}

impl StoreWakes {
    /// Let a test hold back, delay or drop each wake-up. A process has one gate, which its
    /// construction gives, also when it builds its parts a second time.
    #[cfg(any(test, feature = "test-support"))]
    pub fn set_hint_gate(&self, gate: Option<Arc<dyn HintGate>>) {
        if let Some(gate) = gate {
            self.gate.get_or_init(|| gate);
        }
    }

    /// The gate that a test has attached, if any. The process's other hints go through it too.
    #[cfg(any(test, feature = "test-support"))]
    pub fn hint_gate(&self) -> Option<Arc<dyn HintGate>> {
        self.gate.get().cloned()
    }

    /// Keep every loop of this process at the pace that it has while there is work, so that a
    /// test can compare it with one whose loops rest. It has to be said before they start.
    #[cfg(any(test, feature = "test-support"))]
    pub fn never_rest(&self) {
        self.never_rest.store(true, Ordering::Relaxed);
    }

    /// Whether a part without work may rest. It always may, except where a test has said
    /// otherwise.
    pub fn may_rest(&self) -> bool {
        #[cfg(any(test, feature = "test-support"))]
        let never = self.never_rest.load(Ordering::Relaxed);
        #[cfg(not(any(test, feature = "test-support")))]
        let never = false;
        !never
    }

    /// What tells the loops of another process on the same store. What a test has attached
    /// goes with it, because the test only reaches the store that it hands to the process.
    pub(crate) fn for_another_process(&self) -> Self {
        Self {
            #[cfg(any(test, feature = "test-support"))]
            gate: self.gate.clone(),
            #[cfg(any(test, feature = "test-support"))]
            never_rest: AtomicBool::new(!self.may_rest()),
            ..Self::default()
        }
    }

    /// Take note that a commit of `written` is sent now, for as long as the caller keeps this.
    #[cfg(any(test, feature = "dsql", feature = "test-support"))]
    pub(crate) fn sent(&self, written: &Written) -> Option<Sent> {
        // As with the wake-ups, nothing is noted before a loop has waited for it.
        if written.outgoing.is_empty() || self.outgoing.get().is_none() {
            return None;
        }
        let mut commits = self.commits.lock().unwrap_or_else(PoisonError::into_inner);
        let id = commits.last_key_value().map_or(0, |(last, _)| last + 1);
        commits.insert(id, (Instant::now(), written.outgoing.clone()));
        Some(Sent(Arc::clone(&self.commits), id))
    }

    /// The streams of the commits that have waited for their answer for longer than usual, which
    /// is 50 ms. The store may have applied each of them at any moment since, and only the next
    /// wake-up would tell of it. To ask changes nothing, so a read that finds no row yet uses
    /// nothing up.
    pub fn late_outgoing(&self) -> BTreeSet<(ShardId, OutgoingStream)> {
        let commits = self.commits.lock().unwrap_or_else(PoisonError::into_inner);
        let late = commits.values().filter(|(sent, _)| sent.elapsed() >= LATE);
        late.flat_map(|(_, streams)| streams.iter().copied())
            .collect()
    }

    /// Make `call`, whose answer is slow or lost, as a commit on DSQL is made: what it writes is
    /// told every tenth of a second while the caller waits, and once more when that is over.
    /// The in-memory store would otherwise tell it at the very moment at which it is there.
    ///
    /// DSQL's rows are written before the commit is sent, so they are told from then on, also
    /// if nobody can read them yet. `ahead` are those of which the caller knows it before.
    #[cfg(any(test, feature = "test-support"))]
    pub(crate) async fn unanswered<F: Future>(&self, ahead: Written, call: F) -> F::Output {
        struct Held<'a>(&'a StoreWakes, Arc<Mutex<Vec<Written>>>);

        impl Held<'_> {
            fn tell(&self) {
                let written = self.1.lock().unwrap_or_else(PoisonError::into_inner);
                for written in written.clone() {
                    self.0.tell(written);
                }
            }
        }

        impl Drop for Held<'_> {
            fn drop(&mut self) {
                self.tell();
            }
        }

        let _sent = self.sent(&ahead);
        let held = Held(self, Arc::new(Mutex::new(vec![ahead])));
        telling_until(HELD_BACK.scope(held.1.clone(), call), || held.tell()).await
    }

    /// Wake the loops whose work `written` names. Called once the transaction is over, unless
    /// it certainly wrote nothing. It is called earlier too if the answer to the commit takes
    /// longer than a tenth of a second or the caller goes away before it.
    pub(crate) fn tell(&self, written: Written) {
        #[cfg(any(test, feature = "test-support"))]
        if let Ok(held) = HELD_BACK.try_with(Arc::clone) {
            let mut held = held.lock().unwrap_or_else(PoisonError::into_inner);
            return held.push(written);
        }
        let Written {
            images,
            sticky,
            schedules,
            outgoing,
            queues,
        } = written;
        for partition in images {
            if let Some(waiting) = listener(&self.images, partition) {
                crate::notify_hint!(
                    self.gate.get(),
                    waiting,
                    notify_one,
                    "stored_visibility_record",
                    named("projection_partition", partition),
                    vec![named("projection_partition", partition)],
                    Rediscovery::Pass(SAFETY_LOOK.into()),
                );
            }
        }
        for (home, scheduled_at) in sticky {
            if let Some(waiting) = listener(&self.sticky, home) {
                let merge = move |first: &mut Option<OffsetDateTime>| {
                    *first = Some(first.map_or(scheduled_at, |first| first.min(scheduled_at)));
                };
                // The time goes with the wake-up, so that a gate that drops it drops it too.
                crate::send_hint!(
                    self.gate.get(),
                    crate::test_hooks::Hint::new(
                        "stored_sticky_task",
                        ResourceKey::Shard(home),
                        vec![ResourceKey::Shard(home)],
                        Rediscovery::Pass(SAFETY_LOOK.into()),
                    ),
                    {
                        let waiting = Arc::clone(&waiting);
                        move || waiting.add(merge)
                    },
                    waiting.add(merge)
                );
            }
        }
        if schedules && let Some(waiting) = self.schedules.get() {
            crate::notify_hint!(
                self.gate.get(),
                waiting,
                notify_one,
                "stored_schedule",
                named("component", "schedules"),
                vec![named("component", "schedules")],
                Rediscovery::Pass(SAFETY_LOOK.into()),
            );
        }
        if !outgoing.is_empty()
            && let Some(waiting) = self.outgoing.get()
        {
            // The names go with the wake-up, so that a gate that drops it drops them too.
            crate::send_hint!(
                self.gate.get(),
                crate::test_hooks::Hint::new(
                    "stored_outgoing_work",
                    named("component", "outbound"),
                    outgoing
                        .iter()
                        .map(|(home, _)| ResourceKey::Shard(*home))
                        .collect(),
                    Rediscovery::Pass(SAFETY_LOOK.into()),
                ),
                {
                    let (waiting, outgoing) = (Arc::clone(waiting), outgoing.clone());
                    move || waiting.add(|streams| streams.extend(outgoing))
                },
                waiting.add(|streams| streams.extend(outgoing))
            );
        }
        if !queues.is_empty()
            && let Some(waiting) = self.queues.get()
        {
            let merge = |all: &mut Queues, queues: Queues| {
                for (range, from) in queues {
                    merge_task(all, range, from);
                }
            };
            crate::send_hint!(
                self.gate.get(),
                crate::test_hooks::Hint::new(
                    "stored_tasks",
                    named("component", "discovery"),
                    resources(&queues),
                    Rediscovery::Pass(SAFETY_LOOK.into()),
                ),
                {
                    let (waiting, queues) = (Arc::clone(waiting), queues.clone());
                    move || waiting.add(|all| merge(all, queues))
                },
                waiting.add(|all| merge(all, queues))
            );
        }
    }

    /// Wait until a visibility record was written into `partition`.
    pub async fn image(&self, partition: u32) {
        listen(&self.images, partition).notified().await;
    }

    /// Wait until sticky tasks were written for runs of `home`. Returns when the first of them
    /// was scheduled, on the clock of the runs. That can be long ago, because a commit writes
    /// the task that its run is waiting with once more.
    pub async fn sticky(&self, home: ShardId) -> OffsetDateTime {
        let first = listen(&self.sticky, home).take().await;
        first.expect("a wait ends with a time")
    }

    /// Wait until a schedule was written.
    ///
    /// The renewal of a lease doesn't count. It comes every few seconds for as long as this
    /// process holds a schedule, and only puts off the time at which the lease would lapse.
    pub async fn schedule(&self) {
        self.schedules.get_or_init(Arc::default).notified().await;
    }

    /// Wait until rows of outgoing work were written, and take the names of their streams.
    pub async fn outgoing(&self) -> BTreeSet<(ShardId, OutgoingStream)> {
        self.outgoing.get_or_init(Arc::default).take().await
    }

    /// Wait until tasks were written, and take their queues, each with the time from which
    /// the first of them can be found.
    ///
    /// A time that is past means at once. The time of an activity is on the clock that
    /// discovery looks by, and the times of its other tasks come with the look at the queue.
    pub async fn queues(&self) -> HashMap<DiscoveryRange, OffsetDateTime> {
        self.queues.get_or_init(Arc::default).take().await
    }
}

#[cfg(any(test, feature = "test-support"))]
fn named(domain: &str, key: impl ToString) -> ResourceKey {
    ResourceKey::Named {
        domain: domain.into(),
        key: key.to_string(),
    }
}

/// The queues in an order of their own, because a test compares the wake-ups of two runs.
#[cfg(any(test, feature = "test-support"))]
fn resources(queues: &Queues) -> Vec<ResourceKey> {
    let mut resources: Vec<_> = queues.keys().map(DiscoveryRange::resource).collect();
    resources.sort_by_cached_key(|resource| format!("{resource:?}"));
    resources
}

#[cfg(any(test, feature = "test-support"))]
impl DiscoveryRange {
    /// The queue as the other hints of a test name it.
    fn resource(&self) -> ResourceKey {
        let queue = match self {
            Self::Workflow(range) => {
                let (deployment, build_id) = match &range.routing {
                    WorkflowDispatchRouting::Live => (None, None),
                    WorkflowDispatchRouting::Exact {
                        deployment,
                        build_id,
                    } => (Some(deployment.clone()), build_id.clone()),
                };
                QueueKey {
                    namespace_id: range.namespace_id,
                    task_queue: range.queue_name.clone(),
                    task_kind: TaskKind::Workflow,
                    deployment,
                    build_id,
                }
            }
            Self::Activity(range) => QueueKey {
                namespace_id: range.namespace_id,
                task_queue: range.queue_name.clone(),
                task_kind: TaskKind::Activity,
                deployment: None,
                build_id: None,
            },
        };
        ResourceKey::Queue(queue)
    }
}
