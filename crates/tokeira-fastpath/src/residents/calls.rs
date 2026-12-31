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

use std::{
    collections::HashMap,
    sync::{Arc, Mutex, PoisonError},
};

use tokeira_storage::fast_path::IdHash;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

/// All shares in one workflow. No run has as many calls under way (`limit.numPendingSignals.error`
/// and its like allow 2,000 of each kind, `common/dynamicconfig/constants.go @ v1.32.0`).
const WHOLE: u32 = 1 << 20;

/// The workflows with a call under way, or with a close that is.
#[derive(Clone, Debug, Default)]
pub(super) struct Calls(Arc<Mutex<HashMap<IdHash, Arc<Semaphore>>>>);

/// A share in a workflow or the whole of it, until this is dropped.
#[derive(Debug)]
pub struct Hold {
    id: IdHash,
    calls: Calls,
    shares: Arc<Semaphore>,
    /// `None` as long as this waits for them.
    held: Option<OwnedSemaphorePermit>,
}

impl Calls {
    /// A share in the workflow `id`, for a call.
    pub(super) async fn share(&self, id: IdHash) -> Hold {
        self.hold(id, 1).await
    }

    /// The whole of the workflow `id`, for a change that can close its run.
    pub(super) async fn whole(&self, id: IdHash) -> Hold {
        self.hold(id, WHOLE).await
    }

    /// [`Self::whole`] if nobody has a share of it or waits for one.
    pub(super) fn whole_now(&self, id: IdHash) -> Option<Hold> {
        let mut hold = self.nothing(id);
        hold.held = Some(hold.shares.clone().try_acquire_many_owned(WHOLE).ok()?);
        Some(hold)
    }

    fn nothing(&self, id: IdHash) -> Hold {
        Hold {
            id,
            calls: self.clone(),
            shares: self.shares(id),
            held: None,
        }
    }

    async fn hold(&self, id: IdHash, shares: u32) -> Hold {
        // It is there before the wait, so that it also cleans up if the caller stops waiting.
        let mut hold = self.nothing(id);
        let held = hold.shares.clone().acquire_many_owned(shares).await;
        hold.held = Some(held.expect("nobody closes the semaphore"));
        hold
    }

    fn shares(&self, id: IdHash) -> Arc<Semaphore> {
        let mut workflows = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let shares = workflows.entry(id);
        shares
            .or_insert_with(|| Arc::new(Semaphore::new(WHOLE as usize)))
            .clone()
    }
}

impl Drop for Hold {
    fn drop(&mut self) {
        let mut workflows = self.calls.0.lock().unwrap_or_else(PoisonError::into_inner);
        self.held = None;
        // The map has one, and this has one. Others only get one under this lock.
        if Arc::strong_count(&self.shares) == 2 {
            workflows.remove(&self.id);
        }
    }
}

#[cfg(test)]
mod tests {
    use tokeira_types::Uuid;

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
        let gives_up = tokio::time::timeout(Default::default(), calls.whole(ID));
        assert!(gives_up.await.is_err(), "a call is under way");
        assert_eq!(known(), 1);
        drop(second);
        assert_eq!(known(), 0);
        drop(calls.whole(ID).await);
        assert_eq!(known(), 0);
    }
}
