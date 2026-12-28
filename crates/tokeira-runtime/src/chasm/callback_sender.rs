//! Sends the completion callbacks of closed activities beside the commits that
//! stage them, as v1.32.0 does from a queue of its own
//! (`service/history/outbound_queue_factory.go @ v1.32.0`).
//!
//! A receiver may take ten seconds to answer, or never answer. Whoever commits,
//! fires timers or scans the outboxes therefore only hands a callback over and goes
//! on. Each one becomes a task of the engine's shutdown group, which bounds its life.
//!
//! The outbox of the execution stays the authority. A callback that is refused here,
//! or whose attempt a stop drops, is still pending there, and the outbox scan hands
//! it over again. So nothing is lost if the process ends at any point, and an attempt
//! whose answer wasn't committed is repeated.
//!
//! What the sender knows is one node's and disposable: which callbacks it has, how
//! many go to an address at once, and which addresses fail.

use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    future::Future,
    sync::{Arc, Mutex, MutexGuard},
    time::Duration,
};

use time::OffsetDateTime;
use tokeira_chasm::{ExecutionKey, TaskId};
use tokeira_types::NamespaceId;
use tokio::sync::{Notify, OwnedMutexGuard, OwnedSemaphorePermit, Semaphore};
use tokio_util::sync::CancellationToken;

use crate::{
    RuntimeShutdownHandle,
    circuit_breaker::{Breakers, Destination, Permit},
};

/// How much of the sender one address, one namespace or all of them may have.
///
/// v1.32.0 limits only what goes to one address of a namespace, and holds up nobody
/// else. Here an attempt also holds a connection and the activity's result, so there
/// is a limit for all. The shares below it keep that promise: whatever one address
/// does, half of its namespace's share stays free, and whatever one namespace does,
/// half of everything does.
#[derive(Clone, Copy, Debug)]
struct Room {
    /// Attempts at once.
    at_once: usize,
    /// Callbacks the sender has, those that wait for a place included. The rest stays
    /// in the store.
    in_hand: usize,
}

/// `at_once` is v1.32.0's (`history.outboundQueue.groupLimiter.concurrency`,
/// `common/dynamicconfig/constants.go:2368-2372 @ v1.32.0`).
const ADDRESS: Room = Room {
    at_once: 100,
    in_hand: 1_024,
};
const NAMESPACE: Room = Room {
    at_once: 250,
    in_hand: 2_048,
};
const ALL: Room = Room {
    at_once: 500,
    in_hand: 4_096,
};

/// Executions read at once, since the reads share the connections of the requests.
/// The timer pass evaluates as many.
const READS_AT_ONCE: usize = super::sweeper::MAX_CONCURRENT_EVALUATIONS;

/// How long a deletion waits at most for the sender to read what it is about to
/// delete.
const TAKE_UP_WITHIN: Duration = Duration::from_secs(1);

/// The engine's sender of completion callbacks. Clones share one line.
#[derive(Clone, Debug)]
pub struct CallbackSender {
    shared: Arc<Shared>,
    begin: Option<CancellationToken>,
}

struct Shared {
    tasks: RuntimeShutdownHandle,
    scan: Arc<Notify>,
    clock: Arc<dyn Fn() -> i64 + Send + Sync>,
    reads: Semaphore,
    // Not the set of the workflows' callbacks: an activity's receiver that fails
    // doesn't stop theirs. A dead address gets more attempts for that: at least six, and
    // up to 100 if they are under way together.
    breakers: Breakers,
    line: Mutex<Line>,
}

// Manual impl: the clock has no `Debug` bound.
impl std::fmt::Debug for Shared {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CallbackSender")
            .field("line", &self.line)
            .finish_non_exhaustive()
    }
}

#[derive(Debug)]
struct Line {
    all: Share,
    namespaces: HashMap<NamespaceId, Share>,
    addresses: BTreeMap<Destination, Share>,
    executions: HashMap<ExecutionKey, Execution>,
    /// Addresses with callbacks that the breaker has left to the scan.
    stopped: BTreeSet<Destination>,
}

/// What one address, one namespace or all of them have of the sender.
#[derive(Debug)]
struct Share {
    room: Room,
    in_hand: usize,
    /// Whether a callback was refused for want of room since the last scan was asked for.
    left: bool,
    places: Arc<Semaphore>,
}

impl Share {
    fn new(room: Room) -> Self {
        Self {
            room,
            in_hand: 0,
            left: false,
            places: Arc::new(Semaphore::new(room.at_once)),
        }
    }

    /// Whether another callback has to stay in the store.
    fn refuses(&mut self) -> bool {
        let full = self.in_hand >= self.room.in_hand;
        self.left |= full;
        full
    }

    /// Tell whether those that were refused should come now. That is once half of the
    /// room is free, so that a long line costs few scans.
    fn give_back(&mut self) -> bool {
        self.in_hand -= 1;
        self.in_hand <= self.room.in_hand / 2 && std::mem::take(&mut self.left)
    }
}

#[derive(Debug, Default)]
struct Execution {
    /// By the task's offset, which is unique within the execution: whether the
    /// sender has read what it needs of the execution.
    tasks: HashMap<u32, bool>,
    taken_up: Arc<Notify>,
    turn: Arc<tokio::sync::Mutex<()>>,
}

/// One callback that has been handed over. Dropping it, with or without an answer,
/// gives back everything it holds.
#[derive(Debug)]
pub struct CallbackAttempt {
    shared: Arc<Shared>,
    key: ExecutionKey,
    offset: u32,
    turn: Arc<tokio::sync::Mutex<()>>,
    namespace: NamespaceId,
    address: Option<Destination>,
    places: Vec<OwnedSemaphorePermit>,
    admission: Option<Permit>,
    /// Whether the breaker has left this one to the scan.
    stopped: bool,
}

impl CallbackSender {
    /// A sender whose attempts belong to `tasks` and end with them.
    ///
    /// `scan` is notified when callbacks that were left in the store could go out now.
    /// The owner then has to scan the outboxes a little later. `clock` is the engine's,
    /// in Unix nanoseconds.
    pub fn new(
        tasks: RuntimeShutdownHandle,
        scan: Arc<Notify>,
        clock: Arc<dyn Fn() -> i64 + Send + Sync>,
    ) -> Self {
        Self {
            shared: Arc::new(Shared {
                tasks,
                scan,
                clock,
                reads: Semaphore::new(READS_AT_ONCE),
                breakers: Breakers::default(),
                line: Mutex::new(Line {
                    all: Share::new(ALL),
                    namespaces: HashMap::new(),
                    addresses: BTreeMap::new(),
                    executions: HashMap::new(),
                    stopped: BTreeSet::new(),
                }),
            }),
            begin: None,
        }
    }

    /// Take callbacks at once, but begin none of them before `begin` fires.
    ///
    /// For a start: before the node's own callback address listens, the attempts to it
    /// would fail, and a few of those stop the address for a minute.
    pub fn begin_with(mut self, begin: CancellationToken) -> Self {
        self.begin = Some(begin);
        self
    }

    /// Run `send` for the callback behind `task` in the background, and return at once.
    ///
    /// Does nothing if the sender has this task already, has no room, or is stopping.
    /// The task then is still pending in the store.
    pub fn hand_over<F>(
        &self,
        key: &ExecutionKey,
        task: TaskId,
        send: impl FnOnce(CallbackAttempt) -> F,
    ) where
        F: Future<Output = ()> + Send + 'static,
    {
        let stop = self.shared.tasks.cancellation_token();
        if stop.is_cancelled() {
            return;
        }
        // An ID that is no UUID is no namespace of this server. All of those count as one.
        let namespace = NamespaceId(key.namespace_id.parse().unwrap_or_default());
        let Some(turn) = self.shared.line().take(key, task, namespace) else {
            return;
        };
        let work = send(CallbackAttempt {
            shared: self.shared.clone(),
            key: key.clone(),
            offset: task.offset,
            turn,
            namespace,
            address: None,
            places: Vec::new(),
            admission: None,
            stopped: false,
        });
        let begin = self.begin.clone();
        drop(self.shared.tasks.spawn(async move {
            if let Some(begin) = begin {
                stop.run_until_cancelled(begin.cancelled()).await;
            }
            if !stop.is_cancelled() {
                work.await;
            }
        }));
    }

    /// Wait until the sender has read `key` for every callback that it has of it, or
    /// until a second has passed or the node stops.
    ///
    /// A deletion waits for this and for no delivery. An attempt that has read the
    /// execution goes out although the execution is gone by then. One that hasn't is
    /// lost with it, and so is one that waits for a place.
    pub async fn taken_up(&self, key: &ExecutionKey) {
        let all_taken_up = async {
            while let Some(taken_up) = self.shared.unread(key) {
                let mut changed = std::pin::pin!(taken_up.notified());
                changed.as_mut().enable();
                // The last one can have been taken up before the wait was registered.
                if self.shared.unread(key).is_some() {
                    changed.await;
                }
            }
        };
        let stop = self.shared.tasks.cancellation_token();
        stop.run_until_cancelled(tokio::time::timeout(TAKE_UP_WITHIN, all_taken_up))
            .await;
    }
}

impl Line {
    /// Take the callback behind `task`, unless it is here already or finds no room.
    /// Returns what the callbacks of its execution take turns with.
    fn take(
        &mut self,
        key: &ExecutionKey,
        task: TaskId,
        namespace: NamespaceId,
    ) -> Option<Arc<tokio::sync::Mutex<()>>> {
        // The scan finds a callback again for as long as its attempt runs.
        let known = self
            .executions
            .get(key)
            .is_some_and(|execution| execution.tasks.contains_key(&task.offset));
        if known || self.all.refuses() {
            return None;
        }
        let share = self
            .namespaces
            .entry(namespace)
            .or_insert_with(|| Share::new(NAMESPACE));
        if share.refuses() {
            return None;
        }
        share.in_hand += 1;
        self.all.in_hand += 1;
        let execution = self.executions.entry(key.clone()).or_default();
        execution.tasks.insert(task.offset, false);
        Some(execution.turn.clone())
    }

    /// The places of `address`, of its namespace and of all, for a callback that now
    /// counts to the address, or `None` if that has no room for it.
    fn places(
        &mut self,
        address: &Destination,
        namespace: NamespaceId,
    ) -> Option<[Arc<Semaphore>; 3]> {
        let share = self
            .addresses
            .entry(address.clone())
            .or_insert_with(|| Share::new(ADDRESS));
        if share.refuses() {
            return None;
        }
        share.in_hand += 1;
        Some([
            share.places.clone(),
            self.namespaces[&namespace].places.clone(),
            self.all.places.clone(),
        ])
    }
}

impl Shared {
    fn line(&self) -> MutexGuard<'_, Line> {
        self.line.lock().expect("callback line lock poisoned")
    }

    /// What tells of the next change, if a callback of `key` still has to be read.
    fn unread(&self, key: &ExecutionKey) -> Option<Arc<Notify>> {
        let line = self.line();
        let execution = line.executions.get(key)?;
        let unread = execution.tasks.values().any(|taken_up| !taken_up);
        unread.then(|| execution.taken_up.clone())
    }

    fn now(&self) -> OffsetDateTime {
        OffsetDateTime::from_unix_timestamp_nanos(i128::from((self.clock)()))
            .expect("i64 nanoseconds are representable")
    }
}

impl CallbackAttempt {
    /// Fires when the node stops. An attempt that still waits, for a place or for its
    /// receiver, has to end then: waiting on would hold up the next owner of the
    /// store. One that has its answer goes on and commits it.
    pub fn stopping(&self) -> CancellationToken {
        self.shared.tasks.cancellation_token()
    }

    /// Run a read of the store, a bounded number at once.
    pub async fn read<T>(&self, read: impl Future<Output = T>) -> T {
        let _read = self
            .shared
            .reads
            .acquire()
            .await
            .expect("the reads are never closed");
        read.await
    }

    /// Wait for a place among the attempts to the host of `url`, in the namespace of
    /// the execution, and tell whether the attempt may begin. The place is held until
    /// this attempt is dropped.
    ///
    /// It may not begin if the address has too many in line already or has failed too
    /// often in a row. The callback then stays pending with no attempt counted, and
    /// the scan hands it over again.
    ///
    /// `waits` is called before a wait, which can be long. The caller then gives up
    /// what it has read of the execution and reads it again afterwards.
    pub async fn place(&mut self, url: &str, waits: impl FnOnce()) -> bool {
        let address = Destination::callback(self.namespace, url);
        let Some(shares) = self.shared.line().places(&address, self.namespace) else {
            return false;
        };
        self.address = Some(address.clone());

        let mut waits = Some(waits);
        for places in shares {
            let place = match places.clone().try_acquire_owned() {
                Ok(place) => place,
                Err(_) => {
                    if let Some(waits) = waits.take() {
                        waits();
                    }
                    // A deletion needn't wait for a place that may take this long.
                    self.taken_up();
                    places
                        .acquire_owned()
                        .await
                        .expect("the places are never closed")
                }
            };
            self.places.push(place);
        }
        self.taken_up();

        // Asked last, so that those in line learn of a stop as soon as a place is free.
        let admitted = self
            .shared
            .breakers
            .admit(address.clone(), self.shared.now());
        match admitted {
            Ok(admission) => {
                self.admission = Some(admission);
                true
            }
            Err(_) => {
                self.stopped = true;
                let mut line = self.shared.line();
                // Without its entry an address is found by the next regular scan.
                if line.stopped.len() < ALL.in_hand {
                    line.stopped.insert(address);
                }
                false
            }
        }
    }

    /// Tell how the receiver answered: `down` if another attempt may do better. An
    /// attempt that failed before it reached the receiver tells nothing.
    pub fn answered(&mut self, down: bool) {
        let Some(admission) = self.admission.take() else {
            return;
        };
        admission.finish(down, self.shared.now());
        let recovered = !down
            && self
                .address
                .as_ref()
                .is_some_and(|address| self.shared.line().stopped.remove(address));
        if recovered {
            self.shared.scan.notify_one();
        }
    }

    /// Wait for this callback's turn to commit. The callbacks of one execution share
    /// its root, so they would only make each other's commits fail.
    pub async fn turn(&self) -> OwnedMutexGuard<()> {
        self.turn.clone().lock_owned().await
    }

    fn taken_up(&self) {
        if let Some(execution) = self.shared.line().executions.get_mut(&self.key)
            && let Some(taken_up) = execution.tasks.get_mut(&self.offset)
            && !*taken_up
        {
            *taken_up = true;
            execution.taken_up.notify_waiters();
        }
    }
}

impl Drop for CallbackAttempt {
    fn drop(&mut self) {
        // Before the shares are looked at: one that nobody has any more is forgotten.
        self.places.clear();
        let mut guard = self.shared.line();
        let line = &mut *guard;
        if let Some(execution) = line.executions.get_mut(&self.key) {
            execution.tasks.remove(&self.offset);
            execution.taken_up.notify_waiters();
            if execution.tasks.is_empty() {
                line.executions.remove(&self.key);
            }
        }
        let mut scan = line.all.give_back();
        if let Some(share) = line.namespaces.get_mut(&self.namespace) {
            scan |= share.give_back();
            if share.in_hand == 0 {
                line.namespaces.remove(&self.namespace);
            }
        }
        if let Some(address) = &self.address
            && let Some(share) = line.addresses.get_mut(address)
        {
            // The rest of a stopped address would only be refused as well, scan after
            // scan. It is asked for when the address answers again.
            scan |= share.give_back() && !self.stopped;
            if share.in_hand == 0 {
                line.addresses.remove(address);
            }
        }
        if scan {
            self.shared.scan.notify_one();
        }
    }
}

#[cfg(test)]
#[path = "callback_sender_tests.rs"]
mod tests;
