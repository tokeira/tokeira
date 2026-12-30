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
//!   answer to the commit takes longer than a second, or the caller goes away before it, nobody
//!   knows when that is. Then the row is told once a second until the answer is there or the
//!   store is done with the connection. Only a commit whose connection broke or was closed can
//!   land after its last wake-up. The looks that follow it find that.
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
};

#[cfg(any(test, feature = "test-support"))]
use std::sync::atomic::{AtomicBool, Ordering};

use time::OffsetDateTime;
use tokeira_kernel::OperationKind;
#[cfg(any(test, feature = "test-support"))]
use tokeira_types::TaskKind;
use tokeira_types::{QueueKey, ShardId};
use tokio::sync::Notify;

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

/// The parts that one transaction has written rows into.
///
/// Each attempt of a write has its own. One for all of them would also name what an attempt
/// wrote that was refused.
#[derive(Clone, Debug, Default)]
pub(crate) struct Written {
    images: BTreeSet<u32>,
    sticky: BTreeSet<ShardId>,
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
            None => {
                self.sticky.insert(row.execution_home);
            }
        }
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
    /// The shards whose sticky tasks a loop has waited for.
    sticky: RwLock<BTreeMap<ShardId, Arc<Notify>>>,
    // Each of these is there once a loop has waited for it.
    schedules: OnceLock<Arc<Notify>>,
    outgoing: OnceLock<Arc<Names<Streams>>>,
    queues: OnceLock<Arc<Names<Queues>>>,
    #[cfg(any(test, feature = "test-support"))]
    gate: OnceLock<Arc<dyn HintGate>>,
    #[cfg(any(test, feature = "test-support"))]
    never_rest: AtomicBool,
}

/// The notifier of a part that a loop has waited for.
fn listener<K: Ord>(parts: &RwLock<BTreeMap<K, Arc<Notify>>>, part: K) -> Option<Arc<Notify>> {
    let parts = parts.read().unwrap_or_else(PoisonError::into_inner);
    parts.get(&part).cloned()
}

/// The notifier of a part that a loop waits for from now on.
fn listen<K: Ord + Copy>(parts: &RwLock<BTreeMap<K, Arc<Notify>>>, part: K) -> Arc<Notify> {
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

    /// Wake the loops whose work `written` names. Called once the transaction is over, unless
    /// it certainly wrote nothing. It is called earlier too if the answer to the commit takes
    /// longer than a second or the caller goes away before it.
    pub(crate) fn tell(&self, written: Written) {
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
        for home in sticky {
            if let Some(waiting) = listener(&self.sticky, home) {
                crate::notify_hint!(
                    self.gate.get(),
                    waiting,
                    notify_one,
                    "stored_sticky_task",
                    ResourceKey::Shard(home),
                    vec![ResourceKey::Shard(home)],
                    Rediscovery::Pass(SAFETY_LOOK.into()),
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

    /// Wait until a sticky task was written for a run of `home`.
    pub async fn sticky(&self, home: ShardId) {
        listen(&self.sticky, home).notified().await;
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
