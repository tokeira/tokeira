//! What a workflow does to others, and its close, which waits for that.
//!
//! A run signals or cancels another one, or starts a child, only while it is open, and then its
//! history says how that went. v1.32.0 keeps the lock of the run from before the call until that is
//! recorded (`transfer_queue_active_task_executor.go:511-1177 @ v1.32.0`). Here these are two
//! appends, and every other change of the run would wait for them. But only the close has to. So
//! each call has a share in its workflow for as long, and a close has the whole of it.
//!
//! **A close that waits comes before the calls that begin after it.** Otherwise a run that calls
//! others all the time could never close. The semaphore goes by the order of those who ask.
//!
//! **Whoever waits here has no lock of a workflow ID.** A call that has its share still needs the
//! lock of the other workflow, and then that of its own one.
//!
//! **A close waits only while there is hope.** The log of the other workflow can be away, and then
//! nobody knows how long the call will take. Or the call is over, and the store refuses the record
//! of how it went. The call says so ([`Hold::stuck`]), and all closes that wait for it are refused,
//! as a change is that the store doesn't take.

use std::{
    collections::{HashMap, hash_map::Entry},
    sync::{Arc, Mutex, PoisonError},
};

use tokeira_storage::fast_path::IdHash;
use tokio::sync::{Semaphore, watch};

use crate::writer::WriteError;

/// All shares in one workflow. No run has as many calls under way (`limit.numPendingSignals.error`
/// and its like allow 2,000 of each kind, `common/dynamicconfig/constants.go @ v1.32.0`).
const WHOLE: u32 = 1 << 20;

/// The workflows with a call under way, or with a close that is.
#[derive(Clone, Debug, Default)]
pub(super) struct Calls(Arc<Mutex<HashMap<IdHash, Workflow>>>);

#[derive(Debug)]
struct Workflow {
    shares: Arc<Shares>,
    /// How many have some of them or wait for that. The last one takes this out of the map.
    holders: usize,
}

#[derive(Debug)]
struct Shares {
    all: Semaphore,
    /// Why calls can't go on at the moment, once for each of them.
    stuck: watch::Sender<Vec<WriteError>>,
}

impl Default for Workflow {
    fn default() -> Self {
        let shares = Shares {
            all: Semaphore::new(WHOLE as usize),
            stuck: watch::Sender::default(),
        };
        Self {
            shares: Arc::new(shares),
            holders: 0,
        }
    }
}

/// A share in a workflow or the whole of it, until this is dropped.
#[derive(Debug)]
pub struct Hold {
    id: IdHash,
    calls: Calls,
    shares: Arc<Shares>,
    /// How many of them this has. None as long as it waits.
    held: usize,
}

/// A call can't go on as long as this lives.
#[derive(Debug)]
pub(crate) struct Stuck<'a>(&'a Shares);

impl Calls {
    /// A share in the workflow `id`, for a call.
    pub(super) async fn share(&self, id: IdHash) -> Hold {
        let mut hold = self.nothing(id);
        let share = hold.shares.all.acquire().await;
        share.expect("nobody closes the semaphore").forget();
        hold.held = 1;
        hold
    }

    /// The whole of the workflow `id`, for a change that closes its run. If a call can't come to
    /// its end, this says why.
    pub(super) async fn whole(&self, id: IdHash) -> Result<Hold, WriteError> {
        let mut hold = self.nothing(id);
        let mut stuck = hold.shares.stuck.subscribe();
        tokio::select! {
            biased;
            whole = hold.shares.all.acquire_many(WHOLE) => {
                whole.expect("nobody closes the semaphore").forget();
            }
            why = stuck.wait_for(|calls| !calls.is_empty()) => {
                return Err(why.expect("this has the sender")[0].clone());
            }
        }
        hold.held = WHOLE as usize;
        Ok(hold)
    }

    /// [`Self::whole`] if nobody has a share of it or waits for one.
    pub(super) fn whole_now(&self, id: IdHash) -> Option<Hold> {
        let mut hold = self.nothing(id);
        hold.shares.all.try_acquire_many(WHOLE).ok()?.forget();
        hold.held = WHOLE as usize;
        Some(hold)
    }

    /// How many have something of the workflow `id` or wait for it.
    #[cfg(test)]
    pub(super) fn holders(&self, id: IdHash) -> usize {
        let workflows = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        workflows.get(&id).map_or(0, |workflow| workflow.holders)
    }

    /// It is there before the wait for more, so that it also cleans up if the caller stops waiting.
    fn nothing(&self, id: IdHash) -> Hold {
        let mut workflows = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let workflow = workflows.entry(id).or_default();
        workflow.holders += 1;
        Hold {
            id,
            calls: self.clone(),
            shares: workflow.shares.clone(),
            held: 0,
        }
    }
}

impl Hold {
    /// The call that has this can't go on for now, and `why`.
    pub(crate) fn stuck(&self, why: WriteError) -> Stuck<'_> {
        self.shares.stuck.send_modify(|calls| calls.push(why));
        Stuck(&self.shares)
    }
}

impl Drop for Stuck<'_> {
    fn drop(&mut self) {
        // Any of them will do. They count the calls, and to a close they say the same.
        self.0.stuck.send_modify(|calls| {
            calls.pop();
        });
    }
}

impl Drop for Hold {
    fn drop(&mut self) {
        let mut workflows = self.calls.0.lock().unwrap_or_else(PoisonError::into_inner);
        self.shares.all.add_permits(self.held);
        if let Entry::Occupied(mut workflow) = workflows.entry(self.id) {
            workflow.get_mut().holders -= 1;
            if workflow.get().holders == 0 {
                workflow.remove();
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{
        pin::pin,
        sync::atomic::{AtomicUsize, Ordering},
        time::Duration,
    };

    use tokeira_types::Uuid;
    use tokio::time::timeout;

    use super::*;

    const ID: IdHash = IdHash(Uuid::from_u128(7));

    // Every close of a workflow makes an entry, so one that stayed would be a leak.
    #[tokio::test]
    async fn nothing_stays_of_a_workflow_that_nobody_holds() {
        let calls = Calls::default();
        let known = || calls.0.lock().unwrap().len();
        let (first, second) = (calls.share(ID).await, calls.share(ID).await);
        drop(first);
        assert_eq!(known(), 1);
        let gives_up = timeout(Duration::ZERO, calls.whole(ID));
        assert!(gives_up.await.is_err(), "a call is under way");
        assert_eq!(known(), 1);
        drop(second);
        assert_eq!(known(), 0);
        drop(calls.whole(ID).await.unwrap());
        assert_eq!(known(), 0);
    }

    // The others may still go on, but the close needs all of them.
    #[tokio::test]
    async fn a_close_waits_for_no_call_that_is_stuck() {
        let calls = Calls::default();
        let (first, second) = (calls.share(ID).await, calls.share(ID).await);
        let why = || WriteError::AppendsFailing("away".into());
        let (one, other) = (first.stuck(why()), second.stuck(why()));
        assert_eq!(calls.whole(ID).await.unwrap_err(), why());
        drop(one);
        assert_eq!(calls.whole(ID).await.unwrap_err(), why());
        drop(other);
        let mut close = pin!(calls.whole(ID));
        assert!(timeout(Duration::ZERO, &mut close).await.is_err());
        let stuck = second.stuck(why());
        assert_eq!(close.await.unwrap_err(), why());
        drop(stuck);
        drop((first, second));
        calls.whole(ID).await.unwrap();
    }

    // Each of the two could take the other one for somebody who is still there.
    #[tokio::test]
    async fn two_that_let_go_at_once_leave_nothing() {
        let calls = Calls::default();
        let (mut one, mut two) = (Vec::new(), Vec::new());
        for n in 0..50_000 {
            let id = IdHash(Uuid::from_u128(n));
            one.push(calls.share(id).await);
            two.push(calls.share(id).await);
        }
        let arrived = AtomicUsize::new(0);
        std::thread::scope(|threads| {
            for holds in [one, two] {
                threads.spawn(|| {
                    for (n, hold) in holds.into_iter().enumerate() {
                        // A barrier would wake one after the other, and so they would never meet.
                        arrived.fetch_add(1, Ordering::SeqCst);
                        while arrived.load(Ordering::SeqCst) < 2 * (n + 1) {
                            std::hint::spin_loop();
                        }
                        drop(hold);
                    }
                });
            }
        });
        assert_eq!(calls.0.lock().unwrap().len(), 0);
    }
}
