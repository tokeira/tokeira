//! Ready tasks in delivery order, with the counts and ages that poller scaling
//! reads.
//!
//! A take samples the backlog under the broker lock, and a queue can hold
//! hundreds of tasks. Each list therefore keeps its tasks' creation times by
//! source and priority band as tasks come and go. The fields are private to
//! this module, so no way of adding or removing a task can miss them.

use std::{
    collections::{BTreeMap, HashMap, HashSet, VecDeque, btree_map, hash_map::Entry},
    fmt::Debug,
};

use tokeira_storage::DeliveryOrder;
use tokeira_types::{NamespaceId, QueueKey, TaskQueueName};
use tokio::time::Duration;

use crate::{
    poller_scaling::{MatchBacklog, ReadyBacklog, TaskSource, band_index},
    task_ordering::PRIORITY_LEVELS,
};

/// What the counts need from a ready task. A task doesn't change any of these
/// while it waits.
pub trait Ready {
    /// A moment on the clock that the task's creation was read from.
    type Time: Copy + Ord + Debug;

    /// Which queue's statistics the task counts in.
    fn source(&self) -> TaskSource;
    /// The task's priority. One outside the bands counts in the nearest.
    fn priority_key(&self) -> i16;
    /// When the task was created, which gives its age in the backlog.
    fn created(&self) -> Self::Time;
}

/// The tasks of one source and priority band.
#[derive(Debug)]
struct Band<T> {
    count: usize,
    /// How many tasks were created at each time, so that the oldest is first.
    created: BTreeMap<T, usize>,
}

impl<T> Default for Band<T> {
    fn default() -> Self {
        Self {
            count: 0,
            created: BTreeMap::new(),
        }
    }
}

#[derive(Debug)]
struct Counts<T>([[Band<T>; PRIORITY_LEVELS as usize]; 2]);

impl<T> Default for Counts<T> {
    fn default() -> Self {
        Self(Default::default())
    }
}

impl<T: Copy + Ord> Counts<T> {
    fn bands(&self, source: TaskSource) -> &[Band<T>; PRIORITY_LEVELS as usize] {
        &self.0[source as usize]
    }

    fn band<R: Ready<Time = T>>(&mut self, task: &R) -> &mut Band<T> {
        &mut self.0[task.source() as usize][band_index(task.priority_key())]
    }

    fn add<R: Ready<Time = T>>(&mut self, task: &R) {
        let band = self.band(task);
        band.count += 1;
        *band.created.entry(task.created()).or_default() += 1;
    }

    fn remove<R: Ready<Time = T>>(&mut self, task: &R) {
        let band = self.band(task);
        band.count -= 1;
        if let btree_map::Entry::Occupied(mut at) = band.created.entry(task.created()) {
            *at.get_mut() -= 1;
            if *at.get() == 0 {
                at.remove();
            }
        }
    }
}

/// Ready tasks indexed by runtime-assigned delivery order.
///
/// The collision bucket is a correctness guard for best-effort order rebuilt
/// after independent process loss: equal disposable order values must never
/// cause one logical task to overwrite another.
#[derive(Debug)]
pub struct OrderedReady<T: Ready> {
    entries: BTreeMap<DeliveryOrder, VecDeque<T>>,
    len: usize,
    counts: Counts<T::Time>,
}

impl<T: Ready> Default for OrderedReady<T> {
    fn default() -> Self {
        Self {
            entries: BTreeMap::new(),
            len: 0,
            counts: Counts::default(),
        }
    }
}

impl<T: Ready> OrderedReady<T> {
    /// How many tasks wait.
    pub fn len(&self) -> usize {
        self.len
    }

    /// Whether no task waits.
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// Add a task. Of two with the same order, the one added first is delivered first.
    pub fn insert(&mut self, order: DeliveryOrder, value: T) {
        self.counts.add(&value);
        self.entries.entry(order).or_default().push_back(value);
        self.len += 1;
    }

    /// The task that is delivered next.
    pub fn front(&self) -> Option<&T> {
        self.entries
            .first_key_value()
            .and_then(|(_, bucket)| bucket.front())
    }

    /// Take the task that is delivered next.
    pub fn pop_front(&mut self) -> Option<T> {
        let order = *self.entries.first_key_value()?.0;
        self.take_from(order, 0)
    }

    /// All waiting tasks in delivery order.
    pub fn iter(&self) -> impl DoubleEndedIterator<Item = &T> {
        self.entries.values().flat_map(VecDeque::iter)
    }

    /// The counts don't follow a change to anything that [`Ready`] reads.
    #[cfg(test)]
    pub(super) fn iter_mut(&mut self) -> impl Iterator<Item = &mut T> {
        self.entries.values_mut().flat_map(VecDeque::iter_mut)
    }

    /// Take the first task in delivery order that `predicate` picks. It is asked once about
    /// that task and about each before it.
    pub fn remove_where(&mut self, predicate: impl Fn(&T) -> bool) -> Option<T> {
        let (order, position) = self
            .entries
            .iter()
            .find_map(|(order, bucket)| Some((*order, bucket.iter().position(&predicate)?)))?;
        self.take_from(order, position)
    }

    /// Remove the task at `position` in `order`'s bucket.
    fn take_from(&mut self, order: DeliveryOrder, position: usize) -> Option<T> {
        let bucket = self
            .entries
            .get_mut(&order)
            .expect("selected delivery-order bucket exists");
        let value = bucket.remove(position);
        if bucket.is_empty() {
            self.entries.remove(&order);
        }
        if let Some(value) = &value {
            self.len -= 1;
            self.counts.remove(value);
        }
        value
    }

    /// Drop every task that `keep` refuses.
    pub fn retain(&mut self, mut keep: impl FnMut(&T) -> bool) {
        let Self {
            entries,
            len,
            counts,
        } = self;
        entries.retain(|_, bucket| {
            bucket.retain(|value| {
                let kept = keep(value);
                if !kept {
                    *len -= 1;
                    counts.remove(value);
                }
                kept
            });
            !bucket.is_empty()
        });
    }

    /// Add this list's tasks of `source` to `backlog`. `age` gives how long ago a
    /// creation time was. It reads the counts kept by priority, not the tasks.
    pub fn count_into(
        &self,
        source: TaskSource,
        backlog: &mut ReadyBacklog,
        age: impl Fn(T::Time) -> Duration,
    ) {
        for (key, band) in (1..).zip(self.counts.bands(source)) {
            if let Some((&oldest, _)) = band.created.first_key_value() {
                backlog.add(key, band.count, age(oldest));
            }
        }
    }
}

/// One tier's ready lists by queue.
#[derive(Debug)]
pub(super) struct ReadyQueues<T: Ready> {
    queues: HashMap<QueueKey, OrderedReady<T>>,
    /// The queues above by name. Work that counts on the default queue waits
    /// on the queues of the versions it was routed to.
    names: HashMap<(NamespaceId, TaskQueueName), HashSet<QueueKey>>,
}

impl<T: Ready> Default for ReadyQueues<T> {
    fn default() -> Self {
        Self {
            queues: HashMap::new(),
            names: HashMap::new(),
        }
    }
}

fn name(queue: &QueueKey) -> (NamespaceId, TaskQueueName) {
    (queue.namespace_id, queue.task_queue.clone())
}

impl<T: Ready> ReadyQueues<T> {
    pub(super) fn get(&self, queue: &QueueKey) -> Option<&OrderedReady<T>> {
        self.queues.get(queue)
    }

    pub(super) fn get_mut(&mut self, queue: &QueueKey) -> Option<&mut OrderedReady<T>> {
        self.queues.get_mut(queue)
    }

    /// The queue's list, for adding to it.
    pub(super) fn entry(&mut self, queue: QueueKey) -> Entry<'_, QueueKey, OrderedReady<T>> {
        if !self.queues.contains_key(&queue) {
            self.names
                .entry(name(&queue))
                .or_default()
                .insert(queue.clone());
        }
        self.queues.entry(queue)
    }

    pub(super) fn retain(&mut self, mut keep: impl FnMut(&OrderedReady<T>) -> bool) {
        let Self { queues, names } = self;
        queues.retain(|queue, ready| {
            let kept = keep(ready);
            if !kept {
                forget_name(names, queue);
            }
            kept
        });
    }

    pub(super) fn keys(&self) -> impl Iterator<Item = &QueueKey> {
        self.queues.keys()
    }

    pub(super) fn iter(&self) -> impl Iterator<Item = (&QueueKey, &OrderedReady<T>)> {
        self.queues.iter()
    }

    #[cfg(test)]
    pub(super) fn iter_mut(&mut self) -> impl Iterator<Item = (&QueueKey, &mut OrderedReady<T>)> {
        self.queues.iter_mut()
    }

    #[cfg(test)]
    pub(super) fn values(&self) -> impl Iterator<Item = &OrderedReady<T>> {
        self.queues.values()
    }

    pub(super) fn values_mut(&mut self) -> impl Iterator<Item = &mut OrderedReady<T>> {
        self.queues.values_mut()
    }

    /// The names of the namespace's queues.
    pub(super) fn names_in(
        &self,
        namespace_id: NamespaceId,
    ) -> impl Iterator<Item = &TaskQueueName> {
        self.names
            .keys()
            .filter(move |(namespace, _)| *namespace == namespace_id)
            .map(|(_, name)| name)
    }

    /// Every task on a queue of `queue`'s name, whichever version it waits for.
    pub(super) fn of_every_version(&self, queue: &QueueKey) -> impl Iterator<Item = &T> {
        self.names
            .get(&name(queue))
            .into_iter()
            .flatten()
            .filter_map(|named| self.queues.get(named))
            .flat_map(OrderedReady::iter)
    }

    /// The ready work that a poll on `queue` reads, by source: the default
    /// queue's, on every queue of this name, and `queue`'s own.
    ///
    /// It walks the queues of one name, not their tasks. A name has as many
    /// queues as versions that were routed work.
    pub(super) fn sample(
        &self,
        queue: &QueueKey,
        age: impl Fn(T::Time) -> Duration,
    ) -> MatchBacklog {
        let mut sample = MatchBacklog::default();
        for named in self.names.get(&name(queue)).into_iter().flatten() {
            let Some(ready) = self.queues.get(named) else {
                continue;
            };
            ready.count_into(TaskSource::Default, &mut sample.default, &age);
            if named == queue {
                ready.count_into(TaskSource::Own, &mut sample.own, &age);
            }
        }
        sample
    }
}

fn forget_name(
    names: &mut HashMap<(NamespaceId, TaskQueueName), HashSet<QueueKey>>,
    queue: &QueueKey,
) {
    if let Entry::Occupied(mut named) = names.entry(name(queue)) {
        named.get_mut().remove(queue);
        if named.get().is_empty() {
            named.remove();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;
    use tokeira_types::{BuildId, DeploymentId, TaskKind};

    #[derive(Clone, Debug)]
    struct Task {
        id: usize,
        source: TaskSource,
        key: i16,
        created: u64,
    }

    impl Ready for Task {
        type Time = u64;

        fn source(&self) -> TaskSource {
            self.source
        }

        fn priority_key(&self) -> i16 {
            self.key
        }

        fn created(&self) -> u64 {
            self.created
        }
    }

    #[derive(Clone, Debug)]
    enum Step {
        Insert {
            queue: usize,
            own: bool,
            key: i16,
            created: u64,
        },
        Take(usize),
        Claim {
            queue: usize,
            id: usize,
        },
        Expire(usize),
        Move {
            from: usize,
            to: usize,
            id: usize,
        },
        DropEmpty,
    }

    /// Two names with three queues each.
    fn queue(index: usize) -> QueueKey {
        let build = index % 3;
        QueueKey {
            namespace_id: NamespaceId(Default::default()),
            task_queue: TaskQueueName(format!("queue-{}", index / 3)),
            task_kind: TaskKind::Workflow,
            deployment: (build > 0).then(|| DeploymentId("d".into())),
            build_id: (build > 0).then(|| BuildId(build.to_string())),
        }
    }

    fn order(task: &Task) -> DeliveryOrder {
        DeliveryOrder {
            priority_key: task.key.clamp(1, 5),
            fair_pass: task.created as i64 % 2,
            insertion_tie: 0,
        }
    }

    fn step() -> impl Strategy<Value = Step> {
        prop_oneof![
            4 => (0usize..6, any::<bool>(), 0i16..8, 0u64..6).prop_map(
                |(queue, own, key, created)| Step::Insert { queue, own, key, created }
            ),
            1 => (0usize..6).prop_map(Step::Take),
            1 => (0usize..6, 0usize..40).prop_map(|(queue, id)| Step::Claim { queue, id }),
            1 => (2usize..5).prop_map(Step::Expire),
            1 => (0usize..6, 0usize..6, 0usize..40)
                .prop_map(|(from, to, id)| Step::Move { from, to, id }),
            1 => Just(Step::DropEmpty),
        ]
    }

    /// The sample, from the tasks themselves.
    fn recount(ready: &ReadyQueues<Task>, polled: &QueueKey, now: u64) -> MatchBacklog {
        let mut sample = MatchBacklog::default();
        for (queue, tasks) in ready.iter() {
            for task in tasks.iter() {
                let counts = match task.source {
                    TaskSource::Default => queue.task_queue == polled.task_queue,
                    TaskSource::Own => queue == polled,
                };
                if counts {
                    let age = Duration::from_secs(now - task.created);
                    sample.of(task.source).add(task.key, 1, age);
                }
            }
        }
        sample
    }

    #[test]
    fn a_task_is_picked_by_asking_once_about_each_up_to_it() {
        let mut ready = OrderedReady::default();
        // Three have the same order, so that the one to pick is inside a bucket.
        for (id, key) in [(0, 1), (1, 3), (2, 3), (3, 3), (4, 5)] {
            let source = TaskSource::Default;
            let task = Task {
                id,
                source,
                key,
                created: 0,
            };
            ready.insert(order(&task), task);
        }
        let asked = std::cell::RefCell::new(Vec::new());
        let pick = |wanted: usize| {
            let asked = &asked;
            move |task: &Task| {
                asked.borrow_mut().push(task.id);
                task.id == wanted
            }
        };
        assert_eq!(ready.remove_where(pick(2)).map(|task| task.id), Some(2));
        assert_eq!(asked.take(), [0, 1, 2]);
        assert!(ready.remove_where(pick(2)).is_none());
        assert_eq!(asked.take(), [0, 1, 3, 4]);
        assert_eq!(ready.len(), 4);
    }

    proptest! {
        // Feature: v132-batch-operations-and-workers, Property 10b: the counts equal a recount of the ready tasks
        #[test]
        fn counts_follow_every_way_in_and_out(steps in prop::collection::vec(step(), 1..60)) {
            let now = 10;
            let mut ready = ReadyQueues::default();
            for (id, step) in steps.into_iter().enumerate() {
                match step {
                    Step::Insert { queue: index, own, key, created } => {
                        let source = if own { TaskSource::Own } else { TaskSource::Default };
                        let task = Task { id, source, key, created };
                        ready
                            .entry(queue(index))
                            .or_default()
                            .insert(order(&task), task);
                    }
                    Step::Take(index) => {
                        if let Some(tasks) = ready.get_mut(&queue(index)) {
                            tasks.pop_front();
                        }
                    }
                    Step::Claim { queue: index, id } => {
                        if let Some(tasks) = ready.get_mut(&queue(index)) {
                            tasks.remove_where(|task| task.id == id);
                        }
                    }
                    Step::Expire(divisor) => {
                        for tasks in ready.values_mut() {
                            tasks.retain(|task| task.id % divisor != 0);
                        }
                    }
                    Step::Move { from, to, id } => {
                        let moved = ready
                            .get_mut(&queue(from))
                            .and_then(|tasks| tasks.remove_where(|task| task.id == id));
                        if let Some(task) = moved {
                            ready.entry(queue(to)).or_default().insert(order(&task), task);
                        }
                    }
                    Step::DropEmpty => ready.retain(|tasks| !tasks.is_empty()),
                }
                for index in 0..6 {
                    let polled = queue(index);
                    prop_assert_eq!(
                        ready.sample(&polled, |created| Duration::from_secs(now - created)),
                        recount(&ready, &polled, now)
                    );
                }
                for (_, tasks) in ready.iter() {
                    prop_assert_eq!(tasks.len(), tasks.iter().count());
                }
            }
        }
    }
}
