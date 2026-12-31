//! Which worker gets which task: the queues of the fast path, in memory.
//!
//! **The queues can be lost.** A task gets here from the engine, once the change that owes it is
//! durable, and the run goes on owing it until a worker has started it. A restart reads the runs
//! and queues their tasks again. So a poll can get a task that somebody has started already or
//! that nobody needs any more. Its start is a change of the run, which the kernel refuses then,
//! and the poll goes on to the next one.
//!
//! **A restart changes no order.** A queue hands its tasks out in the order in which they were
//! added, and a run knows when each of its tasks was. So those that an earlier server had come
//! back to their old places, in whatever order somebody finds them ([`Matching::push`]).
//!
//! **Nothing waits for a worker in vain.** A task that its run doesn't need any more leaves its
//! queue with the change that has made it so ([`Matching::keep`]), and a query leaves with the
//! client that has asked it ([`QueryOffer`]). A queue that no worker polls would keep them.
//!
//! **A sticky queue is a queue like any other.** A worker that keeps a run in its cache names a
//! queue of its own, and the run's next task goes there while the worker still polls it
//! ([`Matching::has_poller`]).
//!
//! **No versions.** The fast path refuses versioned workers and versioned starts, so a queue is a
//! namespace's task queue of one kind.
//!
//! **An idle queue goes.** Each start of a worker makes a sticky queue under a new name, so they
//! would pile up. v1.32.0 unloads a queue that nobody has used for five minutes
//! (`matching.maxTaskQueueIdleTime`, `common/dynamicconfig/constants.go:1320 @ v1.32.0`). Here
//! that needs no clock: whoever makes a queue first looks for idle ones, if there are twice as
//! many queues as the last such look has left ([`Matching::queue`]).

use std::{
    collections::{BTreeMap, HashMap, VecDeque},
    sync::{
        Arc, Mutex, Weak,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    },
    time::Duration,
};

use time::OffsetDateTime;
use tokeira_chasm::ExecutionKey;
use tokeira_runtime::{
    DEFAULT_PRIORITY_KEY, PriorityBacklogStats, QueryTask,
    poller_scaling::{self, MatchBacklog, PollMatch, ReadyBacklog, ScalingBook},
};
use tokeira_types::{NamespaceId, QueueKey, RunKey, TaskKind};
use tokio::sync::Notify;

use crate::pauses::Pauses;

#[cfg(test)]
mod tests;

/// A queue: one namespace's task queue of one kind.
pub(crate) type QueueId = (NamespaceId, String, TaskKind);

/// The queue that `queue` names.
pub(crate) fn queue_id(queue: &QueueKey) -> QueueId {
    (
        queue.namespace_id,
        queue.task_queue.0.clone(),
        queue.task_kind,
    )
}

/// How long nobody may have used a queue that goes. See the module's documentation.
const IDLE: Duration = Duration::from_secs(5 * 60);

/// Below so many queues nobody looks for idle ones.
const FEW_QUEUES: usize = 256;

/// A task for a worker.
#[derive(Debug, Clone)]
pub(crate) enum Entry {
    Workflow {
        key: ExecutionKey,
        logical_seq: u64,
        /// Whether it is in the sticky queue of a worker. The run then has a deadline that
        /// moves the task to its normal queue if nobody starts it.
        sticky: bool,
    },
    Activity {
        key: ExecutionKey,
        activity_id: String,
        /// The event that scheduled it. Two activities can have the same ID one after the
        /// other, and then only this tells them apart.
        scheduled_event_id: i64,
        attempt: u32,
        stamp: u64,
    },
}

impl Entry {
    /// The run whose task it is.
    pub(crate) fn key(&self) -> &ExecutionKey {
        match self {
            Self::Workflow { key, .. } | Self::Activity { key, .. } => key,
        }
    }

    /// Whether a queue that goes may forget the task.
    fn may_go(&self) -> bool {
        matches!(self, Self::Workflow { sticky: true, .. })
    }
}

/// Where an entry is in its queue. An entry put back after a failed start keeps it, as
/// v1.32.0 keeps a respooled task's `CreateTime`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
struct Place {
    /// Whether this server has queued it first. What an earlier one has comes before all of
    /// that, whatever the clocks of the two say.
    own: bool,
    /// When it was queued first.
    added: tokio::time::Instant,
    /// No other entry has the same.
    number: u64,
}

/// Where the tasks of a run are, and in which queue each of them is.
type Offers = HashMap<Place, Weak<Queue>>;

/// How many tasks of a run are forgotten at a time. The polls wait meanwhile.
const AT_ONCE: usize = 64;

/// An entry in a queue, with when it was queued and whether it is backlog.
#[derive(Debug)]
pub(crate) struct Queued {
    pub(crate) entry: Entry,
    /// Whose task it is.
    run: RunKey,
    place: Place,
    /// Whether the entry is backlog. v1.32.0's matching hands a new task to a
    /// poll already waiting, when one is and no backlog is ahead of it, and
    /// writes the task to its backlog only when not (`MatchTaskImmediately`,
    /// `matcher_data.go:361-383`, then `SpoolTask`,
    /// `task_queue_partition_manager.go:618-660` @ v1.32.0); a task handed over
    /// is never backlog. The fast path queues every entry and wakes a waiting
    /// poll, so it marks the entry that poll will take as not backlog, and as
    /// backlog after all if the poll leaves first ([`Entries::withdraw`]).
    spooled: bool,
    /// How long it waits aside each time that its start is refused ([`Matching::put_aside`]).
    pub(crate) pauses: Pauses,
}

/// What a poll takes from a queue. A backlog task comes with its place in the
/// backlog, which it holds until its start ends.
#[derive(Debug)]
pub(crate) enum Popped {
    Task(Box<Queued>, Option<Starting>),
    Query(Box<QueryTask>),
}

/// How long a queue counts as served after a poll on it began: v1.32.0's
/// `stickyPollerUnavailableWindow` (`matching_engine.go:73` @ v1.32.0).
const STICKY_POLLER_WINDOW: Duration = Duration::from_secs(10);

/// How long after its latest poll began a queue still counts as served for a
/// query nobody took (`matching.queryPollerUnavailableWindow`,
/// `common/dynamicconfig/constants.go:1456-1460` @ v1.32.0).
const QUERY_POLLER_WINDOW: Duration = Duration::from_secs(20);

/// A queue's poller-scaling state: the existing brokers' limiter and
/// add/dispatch counts ([`ScalingBook`]), and the backlog tasks polls are
/// starting.
#[derive(Debug, Default)]
struct Scaling {
    /// One book per queue, so it goes when the queue is unloaded.
    book: ScalingBook<()>,
    /// When each backlog task a poll took and is still starting was queued.
    /// v1.32.0's backlog holds a task until its start ends (`completeTask`
    /// releases it, `pri_task_reader.go:111` @ v1.32.0), so
    /// `DescribeTaskQueue` still counts it.
    starting: Vec<tokio::time::Instant>,
}

impl Scaling {
    /// A task arrived. The fast path keeps no task priority, so every task
    /// counts under the default key, as v1.32.0 counts one without
    /// (`physical_task_queue_manager.go:973-975` @ v1.32.0).
    fn added(&mut self, now: tokio::time::Instant) {
        self.book.queue(&(), now).added(DEFAULT_PRIORITY_KEY, now);
    }

    /// A poll took a task. It counts before the task is started (`PollTask`,
    /// `physical_task_queue_manager.go:532` @ v1.32.0).
    fn dispatched(&mut self, now: tokio::time::Instant) {
        self.book
            .queue(&(), now)
            .dispatched(DEFAULT_PRIORITY_KEY, now);
    }

    /// A backlog task queued at `added` has finished starting.
    fn started(&mut self, added: tokio::time::Instant) {
        if let Some(at) = self.starting.iter().position(|&other| other == added) {
            self.starting.swap_remove(at);
        }
    }
}

/// A backlog task a poll took and is starting: it stays in the backlog until
/// this is dropped, when the start ends however it ends (a failed start puts
/// the entry back in the queue, where it counts again) or the poll goes away.
#[derive(Debug)]
pub(crate) struct Starting {
    queue: Arc<Queue>,
    added: tokio::time::Instant,
}

impl Drop for Starting {
    fn drop(&mut self) {
        self.queue
            .scaling
            .lock()
            .expect("scaling lock poisoned")
            .started(self.added);
    }
}

/// A queue's entries in queue order, which is also the order they were
/// queued, with how many are backlog and how many are offered to waiting
/// polls.
#[derive(Debug, Default)]
struct Entries {
    queued: BTreeMap<Place, Queued>,
    /// Entries that are not backlog: each is meant for a poll waiting now.
    offered: usize,
    spooled: usize,
    /// Backlog that no poll may take for now ([`Matching::put_aside`]).
    aside: BTreeMap<Place, Queued>,
}

/// A task that waits aside in its queue ([`Matching::put_aside`]).
#[derive(Debug)]
pub(crate) struct Aside {
    queue: Weak<Queue>,
    place: Place,
}

impl Aside {
    /// The polls can take the task again, unless it has left its queue meanwhile.
    pub(crate) fn ends(self) {
        let Some(queue) = self.queue.upgrade() else {
            return;
        };
        let mut entries = queue.entries.lock().expect("queue lock poisoned");
        if let Some(queued) = entries.aside.remove(&self.place) {
            entries.insert(queued);
            queue.ready.notify_one();
        }
    }
}

impl Entries {
    /// All that wait here, whether or not a poll may take them now.
    fn all(&self) -> impl Iterator<Item = &Queued> {
        self.queued.values().chain(self.aside.values())
    }

    fn insert(&mut self, queued: Queued) {
        if queued.spooled {
            self.spooled += 1;
        } else {
            self.offered += 1;
        }
        self.queued.insert(queued.place, queued);
    }

    fn take(&mut self) -> Option<Queued> {
        let first = *self.queued.first_key_value()?.0;
        self.remove(first)
    }

    fn remove(&mut self, place: Place) -> Option<Queued> {
        let queued = self.queued.remove(&place)?;
        if queued.spooled {
            self.spooled -= 1;
        } else {
            self.offered -= 1;
        }
        Some(queued)
    }

    /// The backlog entries: how many, and when the oldest was queued. Only
    /// offered entries, as many as there are waiting polls, can come before the
    /// first backlog entry.
    fn backlog(&self) -> (usize, Option<tokio::time::Instant>) {
        let oldest = self
            .queued
            .values()
            .find(|queued| queued.spooled)
            .map(|queued| queued.place.added);
        let aside = self.aside.keys().next().map(|place| place.added);
        let oldest = [oldest, aside].into_iter().flatten().min();
        (self.spooled + self.aside.len(), oldest)
    }

    /// Make offered entries backlog until no more are offered than `waiting`
    /// polls can take: a poll that leaves without taking the entry it was
    /// woken for leaves it unmatched, which v1.32.0 would have written to its
    /// backlog when it was added. The newest go first; the age they keep is
    /// their own.
    fn withdraw(&mut self, waiting: usize) {
        for queued in self.queued.values_mut().rev() {
            if self.offered <= waiting {
                break;
            }
            if !queued.spooled {
                queued.spooled = true;
                self.offered -= 1;
                self.spooled += 1;
            }
        }
    }
}

/// A direct query that no worker has taken yet.
#[derive(Debug)]
struct OfferedQuery {
    task: QueryTask,
    /// Dropped when a worker takes the query, which tells whoever offered it
    /// ([`QueryOffer::is_taken`]).
    untaken: Arc<()>,
}

/// The offer of a direct query to one queue. The query leaves the queue when this
/// is dropped. It has everything that its client has sent, and in a queue that
/// nobody polls it would stay for ever.
#[derive(Debug)]
pub(crate) struct QueryOffer {
    queue: Weak<Queue>,
    untaken: Weak<()>,
}

impl QueryOffer {
    /// Whether a worker has taken the query, or its queue has dropped it.
    pub(crate) fn is_taken(&self) -> bool {
        self.untaken.strong_count() == 0
    }
}

impl Drop for QueryOffer {
    fn drop(&mut self) {
        if !self.is_taken()
            && let Some(queue) = self.queue.upgrade()
        {
            let mut queries = queue.queries.lock().expect("queue lock poisoned");
            queries.retain(|query| Arc::as_ptr(&query.untaken) != self.untaken.as_ptr());
        }
    }
}

#[derive(Debug, Default)]
struct Queue {
    entries: Mutex<Entries>,
    /// Direct queries for a workflow queue. They are memory only, as v1.32.0's
    /// query tasks are (matching never persists them), so losing them loses a
    /// reply the caller times out on, never workflow state.
    queries: Mutex<VecDeque<OfferedQuery>>,
    // `notify_one` stores a permit when nobody waits, so a push between a
    // poller's empty check and its wait still wakes it.
    ready: Notify,
    /// Polls waiting on this queue right now, for [`Matching::has_poller`].
    waiting: AtomicUsize,
    /// When the latest poll on this queue began, for [`Matching::has_poller`].
    last_poll: Mutex<Option<tokio::time::Instant>>,
    /// Set once [`Matching::unload`] has taken this queue out of matching: the
    /// polls still waiting on it end empty.
    unloaded: AtomicBool,
    /// What the queue's poller-scaling decisions read. A queue made afresh
    /// (first use, or after an unload) starts it afresh, as a reloaded v1.32.0
    /// physical queue does.
    scaling: Mutex<Scaling>,
}

/// A poll waiting on a queue, for as long as this value lives. A poll that
/// leaves without being woken withdraws the offer of any entry meant for it.
struct PollWaiting<'a> {
    queue: &'a Queue,
    woken: bool,
}

impl<'a> PollWaiting<'a> {
    fn new(queue: &'a Queue) -> Self {
        queue.waiting.fetch_add(1, Ordering::Relaxed);
        Self {
            queue,
            woken: false,
        }
    }
}

impl Drop for PollWaiting<'_> {
    fn drop(&mut self) {
        // Under the entries lock, so a push sees the count and the offers
        // change together.
        let mut entries = self.queue.entries.lock().expect("queue lock poisoned");
        let waiting = self.queue.waiting.fetch_sub(1, Ordering::Relaxed) - 1;
        if !self.woken {
            entries.withdraw(waiting);
        }
    }
}

/// In-memory task lists with long-poll waiters. See the module documentation.
#[derive(Debug, Default)]
pub(crate) struct Matching {
    queues: Mutex<Queues>,
    /// Where the tasks of each run are, for [`Self::keep`]. An entry is here before it
    /// gets into its queue, and until it has left that. If its queue goes, the run's
    /// next change takes it from here.
    ///
    /// This lock is taken last. All queues share it, so nobody has it for longer than it
    /// takes to look something up.
    offers: Mutex<HashMap<RunKey, Offers>>,
    /// Counts the entries, for their [`Place`].
    made: AtomicU64,
}

#[derive(Debug, Default)]
struct Queues {
    by_id: HashMap<QueueId, Arc<Queue>>,
    /// How many there have to be before somebody looks for idle ones.
    many: usize,
}

impl Queue {
    /// Put back an entry that a poll has taken ([`Matching::unpop`]).
    fn put_back(&self, mut queued: Queued) {
        queued.spooled = true;
        self.entries
            .lock()
            .expect("queue lock poisoned")
            .insert(queued);
        self.ready.notify_one();
    }

    /// Whether nobody has used the queue for a while and nothing would miss it.
    fn is_idle(&self) -> bool {
        let last_poll = *self.last_poll.lock().expect("queue lock poisoned");
        let entries = self.entries.lock().expect("queue lock poisoned");
        let queries = self.queries.lock().expect("queue lock poisoned");
        self.waiting.load(Ordering::Relaxed) == 0
            && last_poll.is_none_or(|began| began.elapsed() > IDLE)
            && entries.all().all(|queued| queued.entry.may_go())
            && queries.is_empty()
    }
}

impl Matching {
    /// The queue `id`, which is made if there is none.
    fn queue(&self, id: &QueueId) -> Arc<Queue> {
        let mut queues = self.queues.lock().expect("matching lock poisoned");
        if let Some(queue) = queues.by_id.get(id) {
            return Arc::clone(queue);
        }
        if queues.by_id.len() >= queues.many.max(FEW_QUEUES) {
            // Whoever is about to use a queue has a share of it, and can only have got that
            // under this lock.
            queues
                .by_id
                .retain(|_, queue| Arc::strong_count(queue) > 1 || !queue.is_idle());
            queues.many = 2 * queues.by_id.len();
        }
        Arc::clone(queues.by_id.entry(id.clone()).or_default())
    }

    /// Queue `entry` of `run`: offered to a waiting poll when one is free and no
    /// backlog is ahead of it, as v1.32.0 matches it, and backlog otherwise
    /// ([`Queued::spooled`]). It counts as added, as every task history hands
    /// v1.32.0's matching does (`TrySyncMatch`,
    /// `physical_task_queue_manager.go:722` @ v1.32.0).
    ///
    /// If an earlier server has queued it already, `before` says when. Then it gets its place back,
    /// before everything that this server has queued. It is backlog, as what v1.32.0 reads from
    /// its store when it loads a queue again, and it has counted as added when it was.
    pub(crate) fn push(
        &self,
        id: &QueueId,
        run: RunKey,
        entry: Entry,
        before: Option<tokio::time::Instant>,
    ) {
        let queue = self.queue(id);
        {
            // Stamped under the lock, so whoever comes later is behind this one.
            let mut entries = queue.entries.lock().expect("queue lock poisoned");
            let place = Place {
                own: before.is_none(),
                added: before.unwrap_or_else(tokio::time::Instant::now),
                number: self.made.fetch_add(1, Ordering::Relaxed),
            };
            let spooled = before.is_some()
                || entries.spooled > 0
                || queue.waiting.load(Ordering::Relaxed) <= entries.offered;
            self.is_offered(run, &queue, place);
            entries.insert(Queued {
                entry,
                run,
                place,
                spooled,
                pauses: Pauses::default(),
            });
        }
        if before.is_none() {
            queue
                .scaling
                .lock()
                .expect("scaling lock poisoned")
                .added(tokio::time::Instant::now());
        }
        queue.ready.notify_one();
    }

    fn is_offered(&self, run: RunKey, queue: &Arc<Queue>, place: Place) {
        let mut offers = self.offers.lock().expect("offers lock poisoned");
        let of_run = offers.entry(run).or_default();
        of_run.insert(place, Arc::downgrade(queue));
    }

    /// The tasks of `run` that were at `places` aren't in a queue any more.
    fn have_left(&self, run: RunKey, places: &[Place]) {
        let mut offers = self.offers.lock().expect("offers lock poisoned");
        if let Some(of_run) = offers.get_mut(&run) {
            for place in places {
                of_run.remove(place);
            }
            if of_run.is_empty() {
                offers.remove(&run);
            }
        }
    }

    /// Take the tasks of `run` out of their queues that it doesn't need any more, which `needs`
    /// says by what `read` gives. Nobody else would ever do that in a queue that no worker polls.
    ///
    /// Memory has each change before its tasks are queued, and `read` comes after the look at
    /// what is queued. So it knows of everything that is judged here, and a task that comes
    /// meanwhile isn't. One that a run doesn't need it never needs again.
    pub(crate) fn keep<S>(
        &self,
        run: RunKey,
        read: impl FnOnce() -> S,
        needs: impl Fn(&S, &Entry) -> bool,
    ) {
        let of_run = {
            let offers = self.offers.lock().expect("offers lock poisoned");
            offers.get(&run).cloned()
        };
        let Some(of_run) = of_run else {
            return;
        };
        let state = read();
        let goes = |(place, queue): (Place, Weak<Queue>)| {
            let Some(queue) = queue.upgrade() else {
                return Some(place);
            };
            let mut entries = queue.entries.lock().expect("queue lock poisoned");
            // If a poll has just taken it, that can bring it back.
            let waits = entries.queued.get(&place);
            let entry = &waits.or_else(|| entries.aside.get(&place))?.entry;
            if needs(&state, entry) {
                return None;
            }
            let gone = entries.remove(place);
            gone.or_else(|| entries.aside.remove(&place))
                .map(|gone| gone.place)
        };
        let gone: Vec<Place> = of_run.into_iter().filter_map(goes).collect();
        for some in gone.chunks(AT_ONCE) {
            self.have_left(run, some);
        }
    }

    /// The queue `id`, if anything ever used it. Asking doesn't make it.
    fn known(&self, id: &QueueId) -> Option<Arc<Queue>> {
        self.queues
            .lock()
            .expect("matching lock poisoned")
            .by_id
            .get(id)
            .cloned()
    }

    /// Whether a worker serves queue `id`: a poll waits on it now, or one began
    /// within [`STICKY_POLLER_WINDOW`]. This is v1.32.0's sticky-worker check
    /// (`stickyWorkerAvailable`, `matching_engine.go:3611-3613`, over
    /// `HasPollerAfter`, `physical_task_queue_manager.go:646-655` @ v1.32.0),
    /// which also dates a poll from when it began. Asking does not create the
    /// queue, so a queue nobody ever polled has no worker.
    pub(crate) fn has_poller(&self, id: &QueueId) -> bool {
        self.known(id).is_some_and(|queue| {
            queue.waiting.load(Ordering::Relaxed) > 0
                || queue
                    .last_poll
                    .lock()
                    .expect("queue lock poisoned")
                    .is_some_and(|began| began.elapsed() < STICKY_POLLER_WINDOW)
        })
    }

    /// Unload queue `id`, as v1.32.0's `ForceUnloadTaskQueuePartition` does for
    /// a shutting-down worker's sticky queue (`workflow_handler.go:3050-3061`
    /// @ v1.32.0): the queue forgets its polls, so [`Self::has_poller`] finds
    /// no worker until one polls it again, and the polls still waiting on it
    /// end empty.
    ///
    /// Its tasks and queries go with it. A sticky task keeps its
    /// schedule-to-start timer, which moves it to the normal queue; a sticky
    /// query's dropped reply moves it there at once.
    /// A poll that took the queue just before the unload, and starts waiting
    /// just after the wake, waits out its own timeout instead; only a worker
    /// that is shutting down polls there.
    ///
    /// A worker chooses the name, and a normal queue can have the same. Then the queue has
    /// tasks that nothing would bring again, and it stays.
    pub(crate) fn unload(&self, id: &QueueId) {
        let mut queues = self.queues.lock().expect("matching lock poisoned");
        let may_go = |queue: &Arc<Queue>| {
            let entries = queue.entries.lock().expect("queue lock poisoned");
            entries.all().all(|queued| queued.entry.may_go())
        };
        if !queues.by_id.get(id).is_some_and(may_go) {
            return;
        }
        let queue = queues.by_id.remove(id).expect("it was there just now");
        drop(queues);
        queue.unloaded.store(true, Ordering::Relaxed);
        queue.ready.notify_waiters();
    }

    /// Queue a direct query. It counts as added, as v1.32.0 counts a query
    /// matching dispatches (`DispatchQueryTask`,
    /// `physical_task_queue_manager.go:607-615` @ v1.32.0); it never counts as
    /// backlog, which holds only tasks. It stays in the queue as long as the
    /// answer lives, or until a worker takes it.
    pub(crate) fn push_query(&self, id: &QueueId, task: QueryTask) -> QueryOffer {
        let queue = self.queue(id);
        let offered = OfferedQuery {
            task,
            untaken: Arc::new(()),
        };
        let offer = QueryOffer {
            queue: Arc::downgrade(&queue),
            untaken: Arc::downgrade(&offered.untaken),
        };
        queue
            .queries
            .lock()
            .expect("queue lock poisoned")
            .push_back(offered);
        queue
            .scaling
            .lock()
            .expect("scaling lock poisoned")
            .added(tokio::time::Instant::now());
        queue.ready.notify_one();
        offer
    }

    /// Whether no worker serves the queries on queue `id`: no poll waits on it,
    /// and the latest began more than [`QUERY_POLLER_WINDOW`] ago
    /// (`TimeSinceLastPoll`, `matcher_data.go:322-328,603-607` @ v1.32.0).
    pub(crate) fn unpolled(&self, id: &QueueId) -> bool {
        self.known(id).is_none_or(|queue| {
            queue.waiting.load(Ordering::Relaxed) == 0
                && queue
                    .last_poll
                    .lock()
                    .expect("queue lock poisoned")
                    .is_none_or(|began| began.elapsed() > QUERY_POLLER_WINDOW)
        })
    }

    /// Put back an entry a poll took but could not start, as backlog, where its
    /// age puts it: ahead of every entry queued after it. That is the front,
    /// unless another poll's failed start put back an older entry first.
    /// v1.32.0 writes a task whose handed-over start failed to its backlog
    /// (`shouldBacklogSyncMatchTaskOnError`,
    /// `task_queue_partition_manager.go:620,709-717` @ v1.32.0).
    ///
    /// The run can have changed since the poll took the entry, and that change didn't
    /// find it here. So the caller has a look after this ([`Self::keep`]).
    pub(crate) fn unpop(&self, id: &QueueId, queued: Queued) {
        let queue = self.queue(id);
        self.is_offered(queued.run, &queue, queued.place);
        queue.put_back(queued);
    }

    /// [`Self::unpop`] for an entry whose next start is likely to fail as well. It is backlog of
    /// queue `id`, but doesn't keep the polls from the others until its time aside
    /// [ends](Aside::ends).
    pub(crate) fn put_aside(&self, id: &QueueId, mut queued: Queued) -> Aside {
        let (queue, place) = (self.queue(id), queued.place);
        self.is_offered(queued.run, &queue, place);
        queued.spooled = true;
        let mut entries = queue.entries.lock().expect("queue lock poisoned");
        entries.aside.insert(place, queued);
        drop(entries);
        Aside {
            queue: Arc::downgrade(&queue),
            place,
        }
    }

    /// The poller-scaling decision for a poll on queue `id` that matched as
    /// `matched` says, made now ([`ScalingBook::decide_unversioned`]). It rests
    /// on the backlog the match saw and on the queue's rates now, for a sticky
    /// queue too. A queue unloaded since the match gives no decision.
    pub(crate) fn scaling_decision(
        &self,
        id: &QueueId,
        matched: &PollMatch,
        poll_started: tokio::time::Instant,
        recent_pollers: usize,
    ) -> Option<i32> {
        poller_scaling::decide_by_wait(matched.waited(poll_started)).or_else(|| {
            self.known(id)?
                .scaling
                .lock()
                .expect("scaling lock poisoned")
                .book
                .decide_unversioned(&(), matched, tokio::time::Instant::now(), recent_pollers)
        })
    }

    /// Queue `id`'s statistics for `DescribeTaskQueue` by priority key: its
    /// backlog entries, the backlog tasks polls are still starting, as v1.32.0's
    /// backlog holds a task until it is started, and with `rates` its add and
    /// dispatch rates now. The fast path keeps no task priority, so everything
    /// counts under the default key.
    pub(crate) fn stats(&self, id: &QueueId, rates: bool) -> PriorityBacklogStats {
        let Some(queue) = self.known(id) else {
            return PriorityBacklogStats::new();
        };
        let now = tokio::time::Instant::now();
        let entries = queue.entries.lock().expect("queue lock poisoned");
        let mut scaling = queue.scaling.lock().expect("scaling lock poisoned");
        let backlog = backlog_of(&entries, &scaling, now);
        backlog.with_rates(if rates {
            scaling.book.snapshot(&(), now)
        } else {
            PriorityBacklogStats::new()
        })
    }

    /// Wait for a task on queue `id` that a poll would take but for its worker's
    /// own rate limit, and count one delayed match. `DescribeTaskQueue` then
    /// reports rate limiting as active, and a poll gets no advice to add pollers
    /// (`onRateLimited`, `physical_task_queue_manager.go:551-555,687-701`
    /// @ v1.32.0).
    ///
    /// This is no poll: it takes nothing, and a wake that it gets in a poll's
    /// place goes on to the next waiter.
    pub(crate) async fn observe_rate_limit(&self, id: &QueueId) {
        let queue = self.queue(id);
        let has_task = || {
            !queue
                .entries
                .lock()
                .expect("queue lock poisoned")
                .queued
                .is_empty()
        };
        loop {
            let ready = queue.ready.notified();
            if has_task() {
                let now = tokio::time::Instant::now();
                let mut scaling = queue.scaling.lock().expect("scaling lock poisoned");
                scaling.book.queue(&(), now).limited(now);
                return;
            }
            ready.await;
            // Only for a task that is there: a permit left by one that another
            // poll took would otherwise come straight back here, for ever.
            if has_task() {
                queue.ready.notify_one();
            }
        }
    }

    /// Take the next entry, or the next live direct query when no entry is ready:
    /// workflow tasks go first, as in the existing broker, so read-only work never
    /// delays progress. Only queues of workflow tasks have queries.
    ///
    /// This waits until `deadline` and takes nothing after it, however late somebody
    /// polls it. Without a deadline it looks once and doesn't wait.
    ///
    /// A take records its match in the poll's slot
    /// ([`poller_scaling::record_poll_match`]) for the poll's scaling decision
    /// ([`Self::scaling_decision`]).
    pub(crate) async fn pop(
        &self,
        id: &QueueId,
        deadline: Option<tokio::time::Instant>,
    ) -> Option<Popped> {
        let queue = self.queue(id);
        let began = tokio::time::Instant::now();
        *queue.last_poll.lock().expect("queue lock poisoned") = Some(began);
        loop {
            if queue.unloaded.load(Ordering::Relaxed) {
                return None;
            }
            // One critical section for the take and the emptiness check.
            // Lock order: entries, queries, scaling.
            let taken = {
                let mut entries = queue.entries.lock().expect("queue lock poisoned");
                let mut queries = queue.queries.lock().expect("queue lock poisoned");
                // Asked with the locks, so nothing comes between this and the take. What
                // the poll was perhaps woken for is for the next one.
                if deadline.is_some_and(|ends| tokio::time::Instant::now() >= ends) {
                    if !entries.queued.is_empty() || !queries.is_empty() {
                        queue.ready.notify_one();
                    }
                    entries.withdraw(queue.waiting.load(Ordering::Relaxed));
                    return None;
                }
                let task = entries.take();
                let mut query = None;
                if task.is_none() {
                    // A query whose caller gave up has nobody to answer;
                    // drop it rather than hand a worker dead work.
                    let now = OffsetDateTime::now_utc();
                    while let Some(OfferedQuery {
                        task: candidate, ..
                    }) = queries.pop_front()
                    {
                        if !candidate.response_tx.is_closed() && candidate.deadline > now {
                            query = Some(Box::new(candidate));
                            break;
                        }
                    }
                }
                // This poll was perhaps to take a newer one, which is left without a poll then.
                if task.as_ref().is_some_and(|queued| queued.spooled) {
                    entries.withdraw(queue.waiting.load(Ordering::Relaxed));
                }
                let more = !entries.queued.is_empty() || !queries.is_empty();
                if task.is_none() && query.is_none() {
                    None
                } else {
                    // Pass the wake on: another entry may be waiting for
                    // another poller.
                    if more {
                        queue.ready.notify_one();
                    }
                    let now = tokio::time::Instant::now();
                    let mut scaling = queue.scaling.lock().expect("scaling lock poisoned");
                    scaling.dispatched(now);
                    let spooled = task.as_ref().filter(|queued| queued.spooled);
                    let starting = spooled.map(|queued| {
                        let added = queued.place.added;
                        scaling.starting.push(added);
                        Starting {
                            queue: Arc::clone(&queue),
                            added,
                        }
                    });
                    // The match sees the backlog with the task it took, if that
                    // came from the backlog (`pri_task_reader.go:139-153`
                    // @ v1.32.0).
                    poller_scaling::record_poll_match(began, now, || MatchBacklog {
                        default: backlog_of(&entries, &scaling, now),
                        ..MatchBacklog::default()
                    });
                    Some((task, query, starting))
                }
            };
            if let Some((task, query, starting)) = taken {
                return match (task, query) {
                    (Some(queued), _) => {
                        self.have_left(queued.run, &[queued.place]);
                        Some(Popped::Task(Box::new(queued), starting))
                    }
                    (None, query) => query.map(Popped::Query),
                };
            }
            let ends = deadline?;
            // Counted through a guard: a poll whose client goes away is dropped
            // mid-wait, and must leave the count, and any entry offered to it,
            // as it should.
            let mut waiting = PollWaiting::new(&queue);
            // Whether something came or the time is over, the next round finds out.
            let _ = tokio::time::timeout_at(ends, queue.ready.notified()).await;
            waiting.woken = true;
        }
    }
}

/// The backlog as a match or `DescribeTaskQueue` sees it: the queue's backlog
/// entries and the backlog tasks being started. How many, and how long the
/// oldest has waited.
fn backlog_of(entries: &Entries, scaling: &Scaling, now: tokio::time::Instant) -> ReadyBacklog {
    let (queued, oldest_queued) = entries.backlog();
    let oldest_starting = scaling.starting.iter().min().copied();
    let mut backlog = ReadyBacklog::default();
    if let Some(oldest) = [oldest_queued, oldest_starting].into_iter().flatten().min() {
        backlog.add(
            DEFAULT_PRIORITY_KEY as i16,
            queued + scaling.starting.len(),
            now.saturating_duration_since(oldest),
        );
    }
    backlog
}
