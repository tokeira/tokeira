//! How fast a node's batches send.
//!
//! Each batch starts at most 50 attempts a second, retries included, whatever its
//! request asks for (`common/dynamicconfig/constants.go:3438-3442`,
//! `service/worker/batcher/activities.go:448-450 @ v1.32.0`: nothing reads the
//! request's `max_operations_per_second`). There is no limit on how many batches
//! run, so while a node is overloaded its batches also share one such pace
//! between them.
//!
//! - The start limit's rule says when a node is overloaded
//!   ([`StartLimit::is_overloaded`]), so the shared pace needs no rule of its own.
//!   A limit need not be set: batches alone can overload a node on which no
//!   client starts anything.
//! - Batches take turns. A batch has one attempt in the queue at a time, however
//!   many of its targets are waiting, so a small batch gets as many turns as a
//!   large one.
//! - The wait for a turn is no part of the attempt: hundreds of batches may wait
//!   far longer than the 30 s an attempt has, and none of them fails a target by it.
//! - While the node is not overloaded, an attempt reads one flag and takes no shared
//!   lock.

use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

use tokeira_runtime::{StartLimit, record_lease::HeldLease};
use tokio::{
    sync::Semaphore,
    time::{Instant, sleep_until},
};
use tokio_util::sync::CancellationToken;

/// The time between two attempts at 50 a second. v1.32.0's limiter also lets the
/// first 50 through at once; Tokeira spaces every attempt evenly, so that the start
/// of a batch is no burst for the runs it touches.
pub(crate) const ATTEMPT_INTERVAL: Duration = Duration::from_millis(20);

/// Hands out places that are at least [`ATTEMPT_INTERVAL`] apart. Time that passed
/// unused is not made up for.
#[derive(Debug, Default)]
struct Spacing(Mutex<Option<Instant>>);

impl Spacing {
    /// The first free place, now or later.
    fn next(&self) -> Instant {
        Self::after(*self.lock())
    }

    /// Give out `place`, which was free.
    fn give(&self, place: Instant) {
        *self.lock() = Some(place + ATTEMPT_INTERVAL);
    }

    /// Give out the first free place.
    fn take(&self) -> Instant {
        let mut next = self.lock();
        let place = Self::after(*next);
        *next = Some(place + ATTEMPT_INTERVAL);
        place
    }

    fn after(next: Option<Instant>) -> Instant {
        let now = Instant::now();
        next.map_or(now, |next| next.max(now))
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Option<Instant>> {
        self.0
            .lock()
            .expect("nothing can panic while the next place is read or written")
    }
}

/// The pace that a node's batches share while the node is overloaded.
#[derive(Debug)]
pub(crate) struct NodePace {
    /// `None` when load admission is off: the node then has no load signals.
    limit: Option<Arc<StartLimit>>,
    /// The batches waiting for a turn, first come first served. The one at the
    /// front keeps its place here until its turn comes, 20 ms at the most. Only
    /// batches ever wait for this, and only while they share the pace.
    queue: Semaphore,
    turns: Spacing,
}

impl NodePace {
    pub(crate) fn new(limit: Option<Arc<StartLimit>>) -> Self {
        Self {
            limit,
            queue: Semaphore::new(1),
            turns: Spacing::default(),
        }
    }

    /// Whether the node's batches share one pace now. Shadow mode counts too: it
    /// refuses nothing, and neither does this.
    fn is_shared(&self) -> bool {
        self.limit
            .as_ref()
            .is_some_and(|limit| limit.is_overloaded())
    }

    /// Wait for a turn. Once the node has recovered, the waiting batches pass one
    /// after the other with no wait.
    async fn turn(&self) {
        let _front = self
            .queue
            .acquire()
            .await
            .expect("the queue is never closed");
        if !self.is_shared() {
            return;
        }
        let place = self.turns.next();
        sleep_until(place).await;
        // The place is given out only now, so a batch that ends while it waits at
        // the front costs the others nothing.
        self.turns.give(place);
    }
}

/// One batch's part of the pace, and its right to go on.
#[derive(Debug)]
pub(crate) struct BatchPace {
    node: Arc<NodePace>,
    /// This batch's place in the node's queue, for one attempt at a time.
    place: Semaphore,
    own: Spacing,
    lease: HeldLease,
    ended: CancellationToken,
}

impl BatchPace {
    /// `ended` is cancelled when this node has to let go of the batch: the batch was
    /// stopped or deleted, the lease was lost, or the node is shutting down.
    pub(crate) fn new(node: Arc<NodePace>, lease: HeldLease, ended: CancellationToken) -> Self {
        Self {
            node,
            place: Semaphore::new(1),
            own: Spacing::default(),
            lease,
            ended,
        }
    }

    /// Wait until an attempt may begin: the node's shared pace, if there is one, has
    /// reached this batch, and the lease allows sending. `false` if the batch ended
    /// first.
    pub(crate) async fn wait_to_begin(&self) -> bool {
        let turn = async {
            if self.node.is_shared() {
                let _only = self
                    .place
                    .acquire()
                    .await
                    .expect("the place is never closed");
                self.node.turn().await;
            }
        };
        self.unless_ended(turn).await.is_some() && self.wait_to_send().await
    }

    /// Wait for the batch's own pace, as part of the attempt
    /// (`service/worker/batcher/activities.go:962-969 @ v1.32.0`). `false` if the
    /// batch ended first.
    pub(crate) async fn wait_for_own_turn(&self) -> bool {
        self.unless_ended(sleep_until(self.own.take()))
            .await
            .is_some()
    }

    /// Wait until the lease allows sending, which it nearly always does at once. Ask
    /// right before each call. `false` if the batch ended first.
    pub(crate) async fn wait_to_send(&self) -> bool {
        self.unless_ended(self.lease.wait_to_send())
            .await
            .unwrap_or(false)
    }

    /// Wait for `wait`, and drop it if the batch ends first.
    pub(crate) async fn unless_ended<T>(&self, wait: impl Future<Output = T>) -> Option<T> {
        tokio::select! {
            biased;
            () = self.ended.cancelled() => None,
            value = wait => Some(value),
        }
    }
}
