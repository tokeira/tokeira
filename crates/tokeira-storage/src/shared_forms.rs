//! Which forms of shared data a process may write during an upgrade.
//!
//! A run belongs to one shard, so an earlier release never writes a run that
//! this one has moved. Namespaces, standalone activities and worker deployments
//! have no shard: nodes of both releases read them and write them back until the
//! last earlier node is gone. One newer form there can stop every earlier node,
//! and an earlier node's write drops what it doesn't know. While the upgrade
//! runs, their writers therefore keep to the older form, and refuse the few
//! changes that have none.

use std::sync::Arc;

use tokio::sync::watch;

/// Which forms of shared data this process may write. It goes from `Previous`
/// to `Current` once, when the store says that the upgrade is finished.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SharedForms {
    /// Only what the release before can read and write back.
    Previous,
    /// Every form of this release: no earlier node is left.
    Current,
}

/// The one answer that every writer of a process shares.
///
/// Clones see the same answer. It never goes back to [`SharedForms::Previous`],
/// so a call that read it before the change writes the older form, which this
/// release always reads. Read it once for each decision: two reads in one write
/// could give two answers.
///
/// It begins with what the store said at the start, so nothing has to set it on
/// a store whose upgrade was finished by then. Who sets it later:
///
/// | Process | Set by |
/// |---|---|
/// | A node with a placement controller | Its task that reads how far the upgrade has got, within 4 seconds of the finish while the store answers each read within 2 seconds. A node's first read may take 5 seconds, and so may one that follows a slow or failed read |
/// | A process that runs alone, and an embedded engine | Its task that takes the shards, at once after it has recorded the finish itself. It does that when every shard answers |
///
/// A process must therefore pass clones of one handle to everything that writes
/// shared data. A second handle would stay on the older form without anybody
/// noticing.
#[derive(Clone, Debug)]
pub struct SharedFormsHandle {
    /// A watch and not a flag beside a wake-up: it keeps its value, so whoever
    /// begins to wait during the change can't miss it.
    forms: Arc<watch::Sender<SharedForms>>,
}

impl SharedFormsHandle {
    /// Start with `forms`, as the store gave it.
    #[must_use]
    pub fn new(forms: SharedForms) -> Self {
        Self {
            forms: Arc::new(watch::Sender::new(forms)),
        }
    }

    /// The forms that a write decided now may use.
    #[must_use]
    pub fn get(&self) -> SharedForms {
        *self.forms.borrow()
    }

    /// Allow every form from now on, and say whether this call made the change.
    /// Call it only after the store has recorded that the upgrade is finished.
    pub fn finish(&self) -> bool {
        self.forms.send_if_modified(|forms| {
            std::mem::replace(forms, SharedForms::Current) == SharedForms::Previous
        })
    }

    /// Wait until every form is allowed. Returns at once if that is so already.
    ///
    /// For work that has to begin when the upgrade ends, such as the pass that
    /// rebuilds visibility. A writer never waits here: it asks [`Self::get`],
    /// and the older form is always right.
    pub async fn wait_until_current(&self) {
        let mut forms = self.forms.subscribe();
        let _ = forms.wait_for(|forms| *forms == SharedForms::Current).await;
    }

    /// Refuse a change that has no older form while an earlier node may be left.
    ///
    /// # Errors
    ///
    /// [`UpgradeNotFinished`] while the answer is [`SharedForms::Previous`].
    pub fn require_current(&self) -> Result<(), UpgradeNotFinished> {
        match self.get() {
            SharedForms::Previous => Err(UpgradeNotFinished),
            SharedForms::Current => Ok(()),
        }
    }
}

/// A change that the release before can't read, asked for while a node of it may
/// still be there. Nothing was written, and the same call succeeds once the
/// upgrade is finished.
///
/// The edge maps it to UNAVAILABLE, which clients retry. The text goes to the
/// caller as it stands, so it names no node, shard or namespace.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("the upgrade isn't finished, please retry later")]
pub struct UpgradeNotFinished;

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use tokio::{sync::Barrier, time::timeout};

    use super::*;

    #[test]
    fn every_clone_sees_the_change_and_it_never_goes_back() {
        let handle = SharedFormsHandle::new(SharedForms::Previous);
        let writer = handle.clone();
        assert_eq!(writer.get(), SharedForms::Previous);
        assert_eq!(writer.require_current(), Err(UpgradeNotFinished));
        for made_the_change in [true, false] {
            assert_eq!(handle.finish(), made_the_change);
            assert_eq!(writer.get(), SharedForms::Current);
            assert_eq!(writer.require_current(), Ok(()));
        }
        let finished = SharedFormsHandle::new(SharedForms::Current);
        assert_eq!(finished.get(), SharedForms::Current);
        assert!(!finished.finish());
    }

    /// Before, during and after the change, two at a time.
    #[tokio::test(flavor = "multi_thread", worker_threads = 3)]
    async fn a_waiter_is_woken_whenever_it_comes() {
        async fn woken<T>(waiters: impl Future<Output = T>) -> T {
            timeout(Duration::from_secs(10), waiters)
                .await
                .expect("a wake-up was lost")
        }
        let two = |handle: &SharedFormsHandle| {
            let (one, other) = (handle.clone(), handle.clone());
            async move {
                tokio::join!(one.wait_until_current(), other.wait_until_current());
            }
        };

        let handle = SharedFormsHandle::new(SharedForms::Previous);
        let mut waiting = std::pin::pin!(two(&handle));
        tokio::select! {
            biased;
            () = &mut waiting => panic!("nothing has changed yet"),
            () = std::future::ready(()) => {}
        }
        assert!(handle.finish());
        woken(waiting).await;
        woken(two(&handle)).await;

        // Many times, so that the change falls between a waiter's look and its
        // wait in some of them.
        for _ in 0..500 {
            let handle = SharedFormsHandle::new(SharedForms::Previous);
            let begin = Arc::new(Barrier::new(3));
            let waiters = [(); 2].map(|()| {
                let (handle, begin) = (handle.clone(), begin.clone());
                tokio::spawn(async move {
                    begin.wait().await;
                    handle.wait_until_current().await;
                })
            });
            begin.wait().await;
            assert!(handle.finish());
            for waiter in waiters {
                woken(waiter).await.expect("the waiter doesn't panic");
            }
        }
    }

    #[test]
    fn the_refusal_names_nothing_of_the_store() {
        assert_eq!(
            UpgradeNotFinished.to_string(),
            "the upgrade isn't finished, please retry later"
        );
    }
}
