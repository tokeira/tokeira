//! Whether this server serves the fast path, and why not.

use tokeira_storage::fast_path::{FORMAT, LOGS};
use tokio::sync::watch;
use uuid::Uuid;

/// How far the fast path is in this process.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Serving {
    /// No namespace has asked for it so far.
    Closed,
    /// The logs are being taken over and read. Calls wait.
    Opening,
    /// It serves.
    Serving,
    /// It has ended for good in this process.
    Stopped(StopReason),
}

/// Why the fast path has ended in this process. Each says what to do about it.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum StopReason {
    /// Another server has the logs.
    #[error(
        "another server has taken over log {log} of the fast path{}. Only one server can use a \
         store. If it should be this one, stop the other one and restart this one",
        .by.map(|by| format!(" as owner {by}")).unwrap_or_default()
    )]
    Replaced {
        /// The log that showed it.
        log: u8,
        /// The new owner, if the store could still say it.
        by: Option<Uuid>,
    },
    /// The store is that of another release. Nothing in it was changed.
    #[error(
        "log {log} of the fast path has format {format} and is one of {logs}. This release knows \
         formats up to {FORMAT} and stores with {LOGS} logs. Run the release that ran on this \
         store last, or a later one"
    )]
    UnknownFormat {
        /// The log.
        log: u8,
        /// The newest form of its records and rows.
        format: u16,
        /// How many logs the store has.
        logs: u16,
    },
    /// Memory and the log disagree. Neither can be used to go on.
    #[error(
        "memory and log {log} of the fast path disagree: {why}. A restart reads the log again. \
         Please report this, because it is a defect"
    )]
    Diverged {
        /// The log.
        log: u8,
        /// What doesn't fit.
        why: String,
    },
    /// The server is being stopped.
    #[error("the server is stopping")]
    ShuttingDown,
}

/// The one place that says how far the fast path is. All logs share it, so the first one that
/// has to stop stops the others.
#[derive(Debug)]
pub(crate) struct State(watch::Sender<Serving>);

impl State {
    pub(crate) fn new(serving: Serving) -> Self {
        Self(watch::Sender::new(serving))
    }

    /// Stop for `reason`, unless it has stopped before. Gives the reason that counts.
    pub(crate) fn stop(&self, reason: StopReason) -> StopReason {
        let mut counts = reason;
        self.0.send_if_modified(|serving| {
            if let Serving::Stopped(first) = serving {
                counts = first.clone();
                return false;
            }
            if counts == StopReason::ShuttingDown {
                tracing::info!("the fast path takes no more calls, because {counts}");
            } else {
                tracing::error!(reason = %counts, "the fast path has stopped");
            }
            *serving = Serving::Stopped(counts.clone());
            true
        });
        counts
    }

    pub(crate) fn stopped(&self) -> Option<StopReason> {
        match &*self.0.borrow() {
            Serving::Stopped(reason) => Some(reason.clone()),
            _ => None,
        }
    }

    pub(crate) async fn until_stopped(&self) -> StopReason {
        let mut serving = self.0.subscribe();
        let stopped = serving.wait_for(|serving| matches!(serving, Serving::Stopped(_)));
        match stopped.await.as_deref() {
            Ok(Serving::Stopped(reason)) => reason.clone(),
            _ => unreachable!("this has the sender, and waits for a stop"),
        }
    }
}
