//! The last steps of an embedded engine's start, and the end of its shards.
//!
//! The host gives the start a time limit and waits for it. The engine is built
//! within that limit, and everything of its own that can fail comes there. A
//! start that fails or runs out of time by then leaves the store as it found
//! it, and the host can go back to the release before.
//!
//! Then the migrations are recorded, after which no earlier release can start on
//! the store ([`LastSteps`]). From there on the host gets its engine, whatever
//! its shards do: an error would leave it without this release and without the
//! one before. Only the loss of the engine's claim still ends the start, since
//! another process serves the store then.

use std::{fmt, pin::Pin, sync::Arc, time::Duration};

use anyhow::{Result, anyhow};
use tokeira_runtime::TokeiraRuntime;
use tokeira_storage::{LeaseRepository, RunRepository};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;
use tracing::{error, warn};

use super::{AloneStart, OwnShards, Stage};
use crate::{
    CleanupAction, EmbeddedEngineStartError, EmbeddedStartupPhase, StackStartupGuard,
    chasm_extensions::embedded_stack_error, prepare_self_assignment, startup_phase_failure,
    upgrade_readiness::named,
};

/// How far past the start's time limit its recording may go on.
///
/// Dropping a recording leaves nobody knowing whether it was committed, so the
/// limit doesn't cut it off. It is as long as one attempt may take, which leaves
/// the attempt that the limit falls into its whole time.
const RECORDING_GRACE: Duration = crate::RECORDING_ATTEMPT_LIMIT;

type Recording = Pin<Box<dyn Future<Output = Result<()>> + Send>>;

/// What is left to do for an embedded engine that is complete: record the
/// migrations, begin its work, and wait for its shards.
///
/// Until it has succeeded it owns the engine's tasks. If it fails or is dropped,
/// they are told to end before the claim is given back.
pub(crate) struct LastSteps {
    guard: StackStartupGuard,
    start: AloneStart,
    shards: u32,
    record: Box<dyn Fn() -> Recording + Send + Sync>,
    begin: Box<dyn FnOnce() + Send>,
    background: CancellationToken,
}

impl fmt::Debug for LastSteps {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LastSteps")
            .field("start", &self.start)
            .field("shards", &self.shards)
            .finish_non_exhaustive()
    }
}

impl LastSteps {
    /// `recorded` is cancelled once the migrations are recorded, for the work
    /// that waits for that. `own` begins then too.
    pub(crate) fn new<R>(
        guard: StackStartupGuard,
        repository: Arc<R>,
        recorded: CancellationToken,
        own: OwnShards<R>,
    ) -> Self
    where
        R: LeaseRepository + RunRepository + 'static,
    {
        let tasks = guard.engine_tasks.clone();
        Self {
            guard,
            start: own.start.clone(),
            shards: own.shards,
            background: own.background.clone(),
            record: Box::new(move || {
                let repository = Arc::clone(&repository);
                Box::pin(async move { repository.prepare_to_take().await })
            }),
            begin: Box::new(move || {
                recorded.cancel();
                let _takes = tasks.spawn(own.serve());
            }),
        }
    }

    /// A successor returns as soon as it records, so the host can reconnect
    /// its clients while recovery runs. An ordinary start waits until each
    /// shard has been tried once or until `deadline`. The takes continue.
    ///
    /// The caller holds the claim, and has seen to it that the claim's loss
    /// cancels the engine's background work.
    pub(crate) async fn run(self, deadline: Instant) -> Result<(), EmbeddedEngineStartError> {
        let Self {
            mut guard,
            start,
            shards,
            record,
            begin,
            background,
        } = self;
        start.enter(super::Part::Record);
        record_migrations(&*record, deadline, &background, start.stop()).await?;
        start.recorded(shards);
        begin();
        if start.embedded_successor.is_some() {
            guard.disarm();
            return Ok(());
        }
        tokio::select! {
            biased;
            () = background.cancelled() => return Err(claim_lost()),
            () = start.every_shard_tried() => {}
            () = tokio::time::sleep_until(deadline) => {}
        }
        if let Stage::Taking(takes) = &*start.watch().borrow() {
            let silent = takes.silent();
            if !silent.is_empty() {
                warn!(
                    shards = named(&silent),
                    "the embedded engine starts although not every shard answers yet; calls for \
                     the others get UNAVAILABLE, which clients try again, until they are recovered"
                );
            }
        }
        guard.disarm();
        Ok(())
    }
}

/// Record the migrations with `record`, which can be called again at any time.
///
/// Doesn't begin after `deadline`. A recording that has begun goes on until
/// [`RECORDING_GRACE`] after it. If it can't tell whether it was committed, it is
/// asked for again on another connection, and finds out: it succeeds at once if
/// it was. Any other error of the schema stays one, and ends the start.
async fn record_migrations(
    record: &(dyn Fn() -> Recording + Send + Sync),
    deadline: Instant,
    background: &CancellationToken,
    stop: &CancellationToken,
) -> Result<(), EmbeddedEngineStartError> {
    let phase = EmbeddedStartupPhase::RuntimeRestore;
    if Instant::now() >= deadline {
        return Err(EmbeddedEngineStartError::DeadlineExceeded { phase });
    }
    // A stop may prevent another attempt. It must never drop the current
    // one, which can commit even after the host has stopped waiting.
    let recording = prepare_self_assignment(None, stop, record);
    tokio::select! {
        biased;
        () = background.cancelled() => Err(claim_lost()),
        recorded = tokio::time::timeout_at(deadline + RECORDING_GRACE, recording) => match recorded {
            Ok(recorded) => recorded.map_err(embedded_stack_error),
            Err(_) => {
                error!(
                    "the start's time is over, and it isn't known whether this release's \
                     migrations are recorded; if they are, earlier releases refuse this store"
                );
                Err(EmbeddedEngineStartError::DeadlineExceeded { phase })
            }
        },
    }
}

fn claim_lost() -> EmbeddedEngineStartError {
    startup_phase_failure(
        EmbeddedStartupPhase::Ownership,
        "the engine lost its claim on the cluster before its start was complete",
    )
}

/// What gives an embedded engine's shards back at its shutdown. To be called
/// when its tasks have ended, so that no take can still get a lease.
pub(crate) fn release_shards<R>(runtime: Arc<TokeiraRuntime<R>>) -> CleanupAction
where
    R: LeaseRepository + RunRepository + 'static,
{
    Box::new(move |deadline| {
        Box::pin(async move {
            let released = runtime.release_self_assigned_shards();
            tokio::time::timeout_at(deadline.into(), released)
                .await
                .unwrap_or_else(|_| {
                    Err(anyhow!(
                        "the shutdown's time was over before every shard was released"
                    ))
                })
        })
    })
}

#[cfg(test)]
mod tests;
