//! Acquire the workflow named by a history lease. An empty run ID or an
//! explicit ID naming a reserved successor allows two attempts at each of
//! three nested layers (eight history attempts). Explicit IDs stay fixed.
//! Only an effect-free observation can be discarded.
//! A committed close cannot reopen. Reading the current pointer and its
//! reservation in one snapshot after that close detects a replacement even
//! while its publication is pending. Later ID reuse can linearize after the
//! check. Successful writes stay pinned to the run their fence admitted.
//! See [`WorkflowService::retry_moved`] for delays, expiration and deadlines.

use std::time::Duration;

use tokeira_kernel::{LoadedRun, Reject, WorkflowState};
use tokeira_runtime::{
    CurrentRunChanged, ResetPublicationConflict, WorkflowExecutionRef, lane::KernelRejected,
    resolve_published_run,
};
use tokeira_types::{ExecutionRef, NamespaceId, RunId, RunKey, WorkflowId};
use uuid::Uuid;

use super::{
    BatchDispatchContext, DeleteWorkflowRequest, EdgeError, EdgeResult, FRONTEND_INVALID_RUN_ID,
    WorkflowDeletion, WorkflowDeletionNotFound, WorkflowService, missing_execution,
    parse_request_run_id, validated_run_id,
};
use crate::routing::ensure_local;

/// Keep a closed refusal distinct until the pointer check. Other refusals
/// can share its public status and text without permitting another attempt.
pub(super) enum AttemptError {
    Failed(EdgeError),
    Closed(EdgeError),
    /// The run was deleted after the call had found it. [`WorkflowService::with_run`]
    /// writes the answer, because only it knows whether the caller named the run.
    Missing(EdgeError),
    Moved,
}

impl From<EdgeError> for AttemptError {
    fn from(error: EdgeError) -> Self {
        Self::Failed(error)
    }
}

impl From<anyhow::Error> for AttemptError {
    fn from(error: anyhow::Error) -> Self {
        Self::runtime(error, EdgeError::from)
    }
}

impl AttemptError {
    /// Classify the typed refusal before applying the operation's wire mapping.
    pub(super) fn runtime(
        error: anyhow::Error,
        map: impl FnOnce(anyhow::Error) -> EdgeError,
    ) -> Self {
        if error.is::<CurrentRunChanged>() {
            return Self::Moved;
        }
        match error.downcast_ref::<KernelRejected>() {
            Some(KernelRejected(Reject::RunClosed(_))) => Self::Closed(map(error)),
            Some(KernelRejected(Reject::MissingRun)) => Self::Missing(map(error)),
            _ => Self::Failed(map(error)),
        }
    }
}

/// The selected run and whether the request permits following a replacement.
#[derive(Clone, Copy)]
pub(super) struct RunTarget<'a> {
    /// History notifications must use this attempt's key after success.
    pub(super) key: RunKey,
    /// A resolved explicit ID stays pinned, even on a closed run.
    pub(super) current: bool,
    service: &'a WorkflowService,
    namespace_id: NamespaceId,
    namespace: &'a str,
    workflow_id: &'a str,
}

impl RunTarget<'_> {
    /// The run's state. A closed run is checked as [`Self::confirm_closed`] checks it.
    pub(super) async fn load(self) -> Result<WorkflowState, AttemptError> {
        let LoadedRun::Existing(state) = self.service.repo.load_run(self.key).await? else {
            let missing = missing_execution(self.namespace, self.workflow_id, None);
            return Err(AttemptError::Missing(missing));
        };
        if !state.is_open() {
            self.confirm_closed().await?;
        }
        Ok(state)
    }

    /// Delete the run. Without a run ID, only while it is the workflow's current one.
    pub(super) async fn delete(
        self,
        request: DeleteWorkflowRequest,
    ) -> Result<WorkflowDeletion, AttemptError> {
        let runtime = &self.service.runtime;
        let result = if self.current {
            runtime.delete_current_workflow(self.key, request).await
        } else {
            runtime.delete_workflow(self.key, request).await
        };
        result.map_err(|error| {
            AttemptError::runtime(error, |error| {
                if error.is::<WorkflowDeletionNotFound>() {
                    return missing_execution(self.namespace, self.workflow_id, None);
                }
                EdgeError::from(error)
            })
        })
    }

    /// A size refusal commits the close and reservation before publication.
    /// Even a successful no-op on the predecessor would lose a cancel here
    /// (service/history/api/consistency_checker.go:257-272 @ v1.32.0).
    pub(super) async fn confirm_closed(self) -> Result<(), AttemptError> {
        if !self.current {
            return Ok(());
        }
        let workflow_id = WorkflowId(self.workflow_id.to_owned());
        let current = self
            .service
            .repo
            .lookup_run(self.namespace_id, &workflow_id, None)
            .await?
            .map(|run| run.current())
            .ok_or_else(|| EdgeError::WorkflowNotFound {
                namespace: self.namespace.to_owned(),
                workflow_id: self.workflow_id.to_owned(),
            })?;
        if current != self.key {
            return Err(AttemptError::Moved);
        }
        Ok(())
    }

    /// Check the publication fence only on a confirmed, effect-free conflict.
    pub(super) async fn reset_error(self, error: anyhow::Error) -> AttemptError {
        // A failed publication wrote no participant. Distinguish a replacement
        // from an unrelated change to the same run before retrying the reset.
        if self.current
            && error.is::<ResetPublicationConflict>()
            && let Err(error) = self.confirm_closed().await
        {
            return error;
        }
        error.into()
    }
}

impl WorkflowService {
    /// Repeat all run-dependent validation on a replacement. The returned
    /// key belongs to the successful attempt, even if another start follows.
    pub(super) async fn with_run<
        'a,
        T: Send,
        F: Future<Output = Result<T, AttemptError>> + Send,
    >(
        &'a self,
        namespace: &'a str,
        workflow_id: &'a str,
        run_id: Option<&str>,
        apply: impl Fn(RunTarget<'a>) -> F + Sync,
    ) -> EdgeResult<(RunKey, T)> {
        let run_id = parse_request_run_id(run_id)?;
        let namespace = (self.resolve_namespace_id(namespace).await?, namespace);
        self.with_run_in(namespace, workflow_id, run_id, apply)
            .await
    }

    /// [`Self::with_run`] for one target of a batch, on the node that owns the workflow.
    ///
    /// v1.32.0's batcher sends each listed ID, unchecked, through the frontend call for
    /// the item. That call validates it, and follows a target without one, as any client's
    /// (`service/worker/batcher/activities.go:255-300, 680-791 @ v1.32.0`). The batch keeps
    /// only the item's outcome, and every refusing layer answers INVALID_ARGUMENT, so one
    /// text serves.
    pub(super) async fn with_batch_run<
        'a,
        T: Send,
        F: Future<Output = Result<T, AttemptError>> + Send,
    >(
        &'a self,
        ctx: &'a BatchDispatchContext,
        target: &'a WorkflowExecutionRef,
        apply: impl Fn(RunTarget<'a>) -> F + Sync,
    ) -> EdgeResult<(RunKey, T)> {
        let workflow_id = target.workflow_id.as_str();
        ensure_local(
            self.router
                .route_workflow(ctx.namespace_id, workflow_id)
                .await?,
        )?;
        let run_id = target
            .run_id
            .as_deref()
            .map(|run_id| validated_run_id(run_id, FRONTEND_INVALID_RUN_ID))
            .transpose()?;
        let namespace = (ctx.namespace_id, ctx.namespace_name.as_str());
        self.with_run_in(namespace, workflow_id, run_id, apply)
            .await
    }

    /// [`Self::with_run`] with a namespace and a run ID that are already checked. It leaves
    /// open whether this node owns the workflow.
    pub(super) async fn with_run_in<
        'a,
        T: Send,
        F: Future<Output = Result<T, AttemptError>> + Send,
    >(
        &'a self,
        (namespace_id, namespace): (NamespaceId, &'a str),
        workflow_id: &'a str,
        run_id: Option<RunId>,
        apply: impl Fn(RunTarget<'a>) -> F + Sync,
    ) -> EdgeResult<(RunKey, T)> {
        self.retry_moved(|| async {
            let execution = ExecutionRef {
                namespace_id,
                workflow_id: WorkflowId(workflow_id.to_owned()),
                run_id,
            };
            // An explicit ID goes straight to the named lease, even if closed
            // (service/history/api/consistency_checker.go:187-198,236-272 @ v1.32.0).
            let key = if run_id.is_some() {
                resolve_published_run(self.repo.as_ref(), &execution).await?
            } else {
                // A lease checks for a move only after observing closure.
                // An open run can still admit a fenced transition directly.
                self.repo
                    .find_latest_run(namespace_id, &execution.workflow_id)
                    .await?
            };
            let target = RunTarget {
                key: key.ok_or_else(|| missing_execution(namespace, workflow_id, run_id))?,
                current: run_id.is_none(),
                service: self,
                namespace_id,
                namespace,
                workflow_id,
            };
            // Boxed, so that the three retry layers don't carry the attempt through their
            // own frames. In a debug build, a reset would then overflow a thread's 2 MiB.
            match Box::pin(apply(target)).await {
                Err(AttemptError::Closed(error)) => {
                    target.confirm_closed().await?;
                    Err(AttemptError::Failed(error))
                }
                // A run deleted meanwhile answers as one that was never there:
                // v1.32.0 loads it when it takes the lease, and then holds it
                // (service/history/api/consistency_checker.go:236-300,
                // common/persistence/execution_manager.go:474-481 @ v1.32.0).
                Err(AttemptError::Missing(_)) => {
                    Err(missing_execution(namespace, workflow_id, run_id).into())
                }
                result => result.map(|value| (target.key, value)),
            }
        })
        .await
    }

    /// Poll releases the lease before waiting. Pin the waiter to the run
    /// whose state passed the check, just as for the admin read
    /// (service/history/api/pollupdate/api.go:29-47,64-77 and
    /// service/history/api/describemutablestate/api.go:33-65 @ v1.32.0).
    pub(super) async fn read_selected_run(
        &self,
        namespace: &str,
        workflow_id: &str,
        run_id: Option<&str>,
    ) -> EdgeResult<WorkflowState> {
        let (_, state) = self
            .with_run(namespace, workflow_id, run_id, RunTarget::load)
            .await?;
        Ok(state)
    }

    /// Each outer retry starts a fresh inner policy. Each layer must have
    /// room before its one-minute expiration for its full 50, 50 or 200 ms
    /// interval before jitter. A draw in [40, 50) or [160, 200) ms past the
    /// RPC deadline stops just that layer. Only an effect-free refusal retries.
    pub(super) async fn retry_moved<T, F: Future<Output = Result<T, AttemptError>> + Send>(
        &self,
        attempt: impl Fn() -> F + Sync,
    ) -> EdgeResult<T> {
        // service/history/fx.go:264-268, service/fx.go:44,159-180,
        // common/resource/fx.go:328-334,
        // service/frontend/fx.go:320,386-391,931,962-972 and
        // common/util.go:45-56,179-181,192-202,217-227,338-369 @ v1.32.0.
        let history = || self.retry_layer(Duration::from_millis(50), jittered, &attempt);
        let client = || self.retry_layer(Duration::from_millis(50), jittered, history);
        self.retry_layer(Duration::from_millis(200), jittered, client)
            .await
            .map_err(|error| match error {
                AttemptError::Moved => unavailable(),
                AttemptError::Failed(error)
                | AttemptError::Closed(error)
                | AttemptError::Missing(error) => error,
            })
    }

    async fn retry_layer<T, F: Future<Output = Result<T, AttemptError>> + Send>(
        &self,
        initial: Duration,
        draw: impl FnOnce(Duration) -> Duration + Send,
        attempt: impl Fn() -> F + Sync,
    ) -> Result<T, AttemptError> {
        let started = self.clock().now();
        match attempt().await {
            Err(AttemptError::Moved) => {}
            result => return result,
        }
        // With just one delay the exponent is zero and neither maximum
        // interval binds. Expiration must fit the full interval BEFORE jitter
        // (common/backoff/retrypolicy.go:19-22,141-184 @ v1.32.0).
        if self.clock().now() - started > time::Duration::MINUTE - initial {
            return Err(AttemptError::Moved);
        }
        let delay = draw(initial);
        // Only wall time is injected. The RPC deadline and its timer both
        // run on Tokio's monotonic clock (common/backoff/retry.go:85-99 @ v1.32.0).
        let wake = tokio::time::Instant::now() + delay;
        if crate::grpc::deadline::call_deadline().is_some_and(|deadline| wake > deadline) {
            // Return the last error so the caller can draw a shorter delay
            // (common/backoff/retry.go:85-87,96-100 @ v1.32.0).
            return Err(AttemptError::Moved);
        }
        tokio::time::sleep_until(wake).await;
        attempt().await
    }
}

fn unavailable() -> EdgeError {
    // service/history/consts/const.go:29-30 @ v1.32.0
    EdgeError::ServiceUnavailable(CurrentRunChanged.to_string())
}

fn jittered(initial: Duration) -> Duration {
    // Draw uniformly from the first 32 random bits, outside the UUID version
    // and variant fields. Transport retries must not advance workflow IDs.
    let spread = (initial / 5).subsec_nanos();
    let threshold = spread.wrapping_neg() % spread;
    loop {
        let sample = Uuid::new_v4().as_fields().0;
        if sample >= threshold {
            return initial - initial / 5 + Duration::from_nanos(u64::from(sample % spread));
        }
    }
}

/// Terminate and cancel discard the supplied run ID before taking the lease
/// when the caller restricts the chain. The kernel compares that restriction
/// against the same image it acts on, on every attempt
/// (service/history/api/terminateworkflow/api.go:31-57 @ v1.32.0,
/// service/history/api/requestcancelworkflow/api.go:29-61 @ v1.32.0).
pub(super) fn target_id<'a>(run_id: Option<&'a str>, first: Option<&str>) -> Option<&'a str> {
    run_id.filter(|_| first.is_none_or(str::is_empty))
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, Ordering};

    use super::*;
    use crate::{grpc::deadline::within_deadline, workflow_service::tests::update_test_service};

    // A run deleted after a call found it answers as one that isn't there, and
    // names the run ID if the caller did
    // (common/persistence/execution_manager.go:474-481 @ v1.32.0).
    #[tokio::test]
    async fn a_run_deleted_during_a_call_is_not_found() {
        let (service, _runtime, _, workflow_id, run_id) = update_test_service().await.unwrap();
        let run_id = run_id.0.to_string();
        for named in [None, Some(run_id.as_str())] {
            let error = service
                .with_run("default", &workflow_id.0, named, |_| async {
                    Err::<(), _>(anyhow::Error::new(KernelRejected(Reject::MissingRun)).into())
                })
                .await
                .unwrap_err();
            match named {
                None => assert!(
                    matches!(&error, EdgeError::WorkflowNotFound { workflow_id: id, .. }
                        if *id == workflow_id.0),
                    "{error:?}"
                ),
                Some(run_id) => assert!(
                    matches!(&error, EdgeError::NotFound(message) if *message == format!(
                        "workflow execution not found for workflow ID \"{}\" and run ID \"{run_id}\"",
                        workflow_id.0
                    )),
                    "{error:?}"
                ),
            }
            assert_eq!(error.status_code(), http::StatusCode::NOT_FOUND);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn client_delay_can_fit_when_history_delay_would_cross_the_deadline() {
        let (service, _runtime, ..) = update_test_service().await.unwrap();
        let mut headers = http::HeaderMap::new();
        headers.insert("grpc-timeout", "45m".parse().unwrap());
        let first = AtomicBool::new(true);
        let initial = Duration::from_millis(50);
        let history = || {
            service.retry_layer(
                initial,
                |_| Duration::from_millis(48),
                || async {
                    if first.swap(false, Ordering::SeqCst) {
                        Err(AttemptError::Moved)
                    } else {
                        Ok(())
                    }
                },
            )
        };
        let start = tokio::time::Instant::now();
        let result = within_deadline(
            &headers,
            service.retry_layer(initial, |_| Duration::from_millis(42), history),
        )
        .await;
        assert!(result.is_ok());
        assert_eq!(start.elapsed(), Duration::from_millis(42));
    }
}
