//! The fast path behind the edge's existing seams, routed per namespace.
//!
//! The edge reaches workflow semantics through [`WorkflowRuntimeApi`] and reads
//! runs through [`RunRepository`]. Each gets a router here:
//!
//! - [`RoutedRuntime`] sends a call to the fast path when its namespace is a
//!   fast-path namespace or its run is a fast-path run, and to the existing runtime
//!   otherwise. It implements every method of the trait, defaulted ones included,
//!   so the existing runtime's own overrides are never replaced by a default.
//! - [`RoutedRunRepository`] answers the reads the edge makes (state, history,
//!   current run, a namespace's runs) for fast-path runs from the fast path, and
//!   refuses any other call that names a fast-path run, so no fast-path run can
//!   reach the existing run tables.
//! - [`RoutedWorkerDeployments`] serves the edge's Worker Deployment calls from
//!   the existing runtime and refuses a versioned poll's version registration in
//!   a fast-path namespace, since the fast path's queues are not split by
//!   version.
//!
//! The edge's own resolver reads only through the repository, so built over a
//! [`RoutedRunRepository`] it resolves and describes fast-path runs unchanged.
//! Nothing in the edge changes: its request translation, long polls, task tokens
//! and poll responses serve fast-path namespaces as they serve the others.
//!
//! [`FastPathRuntime`] is the fast path's own [`WorkflowRuntimeApi`]: the stage 1
//! surface, and a clear `Unimplemented` for everything outside it.

// Every trait method has its own routing or delegating body, so none of the
// existing runtime's overrides is lost to a trait default; the signatures are the
// traits', verbatim. When a trait changes, the compiler names the method to add.
#![allow(clippy::too_many_arguments)]

use std::{collections::BTreeMap, future::Future, sync::Arc};

use anyhow::{Result, anyhow};
use async_trait::async_trait;
use time::OffsetDateTime;
use tokeira_edge::{
    EdgeError, EdgeResult,
    workflow_service::{
        DeploymentMutationOutcome, WorkerDeploymentRuntimeApi, WorkflowCompletionDetails,
        WorkflowMutationOutcome, WorkflowRuntimeApi,
    },
};
use tokeira_kernel::{
    CancelRequest, FieldChange, HistoryEvent, LoadedRun, NexusResolution, ResetRequest,
    SignalRequest, SignalWithStartRequest, StartRequest, TerminateRequest, Transition,
    WorkflowState, WorkflowTaskCompletedRequest,
};
use tokeira_runtime::{
    CreateDeployment, CreateVersion, DeleteDeployment, DeleteVersion, DeleteWorkflowRequest,
    DeploymentPage, DeploymentView, DescribeVersion, ListDeployments, MultiOperationResult,
    PendingUpdateTransport, QueryResult, RegisterPolledDeployment, ResetWorkflowResult, SetCurrent,
    SetCurrentOutcome, SetManager, SetManagerOutcome, SetRamping, SetRampingOutcome,
    SignalWithStartResult, StartWorkflowResult, StartedActivityTask, StartedWorkflowTask,
    TaskQueueVersioningView, UpdateActivitiesOptionsRequest, UpdateComputeConfig,
    UpdateLifecycleSnapshot, UpdateMetadata, UpdateTransportResolution, UpdateWaitPolicy,
    ValidateComputeConfig, VersionMetadataView, VersionView, WorkflowActivation, WorkflowDeletion,
};
use tokeira_storage::{
    ActivityDispatchIdentity, AttributedHistoryEvent, BacklogBandStats, BacklogEntry,
    BacklogPersistError, CommitResult, DeleteRunRequest, DeleteRunResult, DeploymentKey,
    DispatchableActivityTask, DispatchableWorkflowTask, DueActivityDispatch, DueTimer,
    PairCommitResult, RecoveryCursor, RecoveryPage, RequestRecord, RunBulkWrite, RunHistoryStats,
    RunRepository, StaleTimer, TransitionAuditRecord, VersionTaskQueue, WorkerDeploymentVersionKey,
    WorkflowDiscoveryRange, WorkflowDispatchPage, WorkflowDispatchPosition,
    WorkflowRuleCreateResult, WorkflowRuleDeleteResult, WriteFence,
};
use tokeira_types::{
    ActivityTaskToken, EventPrincipal, ExecutionRef, NamespaceId, Payload, Payloads, QueueKey,
    RequestContext, RequestId, RunId, RunKey, ShardId, Uuid, WorkflowId, WorkflowRuleRecord,
};

use crate::{backend::FastPath, workflow::FailOutcome};

/// Refuse `what` as gRPC `Unimplemented`, which the edge forwards unchanged.
/// Everything the fast path does not run is refused this way, never answered
/// differently from v1.31.0, so a client learns to use the existing path.
pub(crate) fn unimplemented(what: &str) -> anyhow::Error {
    anyhow::Error::new(tonic::Status::unimplemented(out_of_scope(what)))
}

/// What a refusal of `what` says, whichever error type carries it.
fn out_of_scope(what: &str) -> String {
    format!(
        "{what} is outside the fast path's scope; run this workflow in a namespace on the \
         existing path"
    )
}

fn outcome(state: &WorkflowState) -> WorkflowMutationOutcome {
    WorkflowMutationOutcome {
        completion: None,
        transition_seq: state.transition_seq.0,
        last_event_id: state.last_event_id,
        was_duplicate: false,
        execution_status: state.status,
        new_run_id: None,
    }
}

/// The fast path's [`WorkflowRuntimeApi`].
#[derive(Debug, Clone)]
pub struct FastPathRuntime {
    backend: Arc<FastPath>,
}

impl FastPathRuntime {
    /// Serve `backend`.
    pub fn new(backend: Arc<FastPath>) -> Self {
        Self { backend }
    }

    /// The run `execution` names: its run id's, or the current one, open or
    /// closed. "execution not found" is the message the edge maps to
    /// `NotFound` for queries and updates.
    async fn run_of(&self, execution: &ExecutionRef) -> Result<RunKey> {
        self.backend
            .resolve(
                execution.namespace_id,
                &execution.workflow_id,
                execution.run_id,
            )
            .await?
            .ok_or_else(|| anyhow!("execution not found"))
    }

    /// Run `call` on its own task and wait for it.
    ///
    /// The edge drops a request's future when its client cancels the RPC, and a
    /// mutating call cut there leaves a commit without what follows it: the CHASM
    /// engine hands a commit's side-effect tasks (a workflow or activity task for
    /// matching) to their executors inline, after the commit, in the caller's
    /// future. A dispatch lost that way stays lost until the next replay, because
    /// matching is memory and nothing sweeps the outboxes while the process lives.
    /// Under load the SDK retries a start whose first attempt it gave up on; the
    /// retry is deduplicated, dispatches nothing, and the run waits forever. On its
    /// own task the call runs to the end, and a cancelled client loses only the
    /// reply.
    async fn detached<T, Fut>(&self, call: impl FnOnce(Arc<FastPath>) -> Fut) -> Result<T>
    where
        T: Send + 'static,
        Fut: Future<Output = Result<T>> + Send + 'static,
    {
        tokio::spawn(call(Arc::clone(&self.backend)))
            .await
            .map_err(|error| anyhow!("a fast-path call did not finish: {error}"))?
    }
}

#[async_trait]
impl WorkflowRuntimeApi for FastPathRuntime {
    async fn start_workflow(&self, mut req: StartRequest) -> Result<WorkflowMutationOutcome> {
        // This answer has no room for an eager task, so a start through it
        // runs without one, as the existing runtime's `start_workflow` does: a
        // task started for a caller that never receives it would only wait
        // out its timeout.
        req.eager_execution_accepted = false;
        match self
            .detached(move |fast| async move { fast.start(req).await })
            .await?
        {
            StartWorkflowResult::Started {
                mutation_metadata, ..
            } => Ok(WorkflowMutationOutcome {
                completion: None,
                transition_seq: mutation_metadata.transition_seq.0,
                last_event_id: mutation_metadata.last_event_id,
                was_duplicate: false,
                execution_status: mutation_metadata.execution_status,
                new_run_id: None,
            }),
            StartWorkflowResult::Deduped {
                execution_status, ..
            } => Ok(WorkflowMutationOutcome {
                completion: None,
                transition_seq: 0,
                last_event_id: 0,
                was_duplicate: true,
                execution_status,
                new_run_id: None,
            }),
            other => Err(anyhow!("current execution already exists: {other:?}")),
        }
    }

    async fn start_workflow_with_policy(&self, req: StartRequest) -> Result<StartWorkflowResult> {
        self.detached(move |fast| async move { fast.start(req).await })
            .await
    }

    async fn start_workflow_with_policy_and_callback_limit(
        &self,
        req: StartRequest,
        completion_callback_limit: usize,
    ) -> Result<StartWorkflowResult> {
        self.detached(move |fast| async move {
            fast.start_with_callback_limit(req, completion_callback_limit)
                .await
        })
        .await
    }

    async fn start_workflow_refusing_new_run(
        &self,
        req: StartRequest,
        completion_callback_limit: usize,
        own_refusal: Option<String>,
    ) -> Result<StartWorkflowResult> {
        self.detached(move |fast| async move {
            fast.start_refusing_new_run(req, completion_callback_limit, own_refusal)
                .await
        })
        .await
    }

    async fn signal_with_start_workflow(
        &self,
        _req: SignalWithStartRequest,
    ) -> Result<SignalWithStartResult> {
        Err(unimplemented("SignalWithStartWorkflowExecution"))
    }

    async fn signal_workflow(
        &self,
        run_key: RunKey,
        req: SignalRequest,
    ) -> Result<WorkflowMutationOutcome> {
        Ok(outcome(
            &self
                .detached(move |fast| async move { fast.signal(run_key, req).await })
                .await?,
        ))
    }

    async fn poll_workflow_task(
        &self,
        queue: QueueKey,
        worker_identity: tokeira_types::WorkerIdentity,
        timeout: std::time::Duration,
    ) -> Result<Option<StartedWorkflowTask>> {
        self.backend
            .poll_workflow_task(&queue, worker_identity, timeout)
            .await
    }

    /// A poll whose kind is not given: `normal_queue` is set only for a sticky
    /// one.
    async fn poll_workflow_activation(
        &self,
        queue: QueueKey,
        normal_queue: Option<QueueKey>,
        worker_identity: tokeira_types::WorkerIdentity,
        timeout: std::time::Duration,
    ) -> Result<Option<WorkflowActivation>> {
        let sticky = normal_queue.is_some();
        self.poll_workflow_activation_with_kind(
            queue,
            normal_queue,
            sticky,
            worker_identity,
            timeout,
        )
        .await
    }

    /// A sticky poll waits on its sticky queue alone (`FastPath::poll_workflow_activation`);
    /// the normal name it carries is not read.
    async fn poll_workflow_activation_with_kind(
        &self,
        queue: QueueKey,
        _normal_queue: Option<QueueKey>,
        is_sticky: bool,
        worker_identity: tokeira_types::WorkerIdentity,
        timeout: std::time::Duration,
    ) -> Result<Option<WorkflowActivation>> {
        self.backend
            .poll_workflow_activation(&queue, is_sticky, worker_identity, timeout)
            .await
    }

    async fn complete_workflow_task(
        &self,
        req: WorkflowTaskCompletedRequest,
    ) -> Result<WorkflowMutationOutcome> {
        let started_event_id = req.token.started_event_id;
        let (state, workflow_task) = self
            .detached(move |fast| async move { fast.complete_workflow_task(req).await })
            .await?;
        let mut result = outcome(&state);
        // What the existing adapter derives from the committed image, with no
        // eager activities (stripped). The inline task, when the completion
        // started one, goes back as the existing runtime returns it; the edge
        // renders it and attaches its updates and held queries. No quiescent
        // state: given one, the edge releases held queries to the existing
        // runtime's matching, which fast-path workers never poll. The fast path
        // has released them already (`FastPath::complete_workflow_task`).
        result.completion = Some(Box::new(WorkflowCompletionDetails {
            workflow_task,
            activity_tasks: Vec::new(),
            quiescent_state: None,
            reset_history_event_id: if state.previous_started_event_id < started_event_id {
                state.previous_started_event_id
            } else {
                0
            },
        }));
        Ok(result)
    }

    async fn fail_workflow_task(
        &self,
        token: tokeira_types::WorkflowTaskToken,
        failure_cause: tokeira_kernel::WorkflowTaskFailedCause,
        failure_details: Option<Payload>,
        worker_identity: tokeira_types::WorkerIdentity,
        request: RequestContext,
        now: OffsetDateTime,
    ) -> Result<()> {
        self.detached(move |fast| async move {
            fast.fail_workflow_task(
                token,
                failure_cause,
                failure_details,
                worker_identity,
                request,
                now,
            )
            .await
        })
        .await
    }

    async fn poll_activity_task(
        &self,
        queue: QueueKey,
        worker_identity: tokeira_types::WorkerIdentity,
        timeout: std::time::Duration,
    ) -> Result<Option<StartedActivityTask>> {
        self.backend
            .poll_activity_task(&queue, worker_identity, timeout)
            .await
    }

    async fn workflow_poller_scaling_decision(
        &self,
        queue: &QueueKey,
        matched: &tokeira_runtime::PollMatch,
        poll_started: tokio::time::Instant,
        recent_pollers: usize,
        sticky: bool,
    ) -> Option<i32> {
        self.backend
            .poller_scaling_decision(queue, matched, poll_started, recent_pollers, sticky)
    }

    async fn activity_poller_scaling_decision(
        &self,
        queue: &QueueKey,
        matched: &tokeira_runtime::PollMatch,
        poll_started: tokio::time::Instant,
        recent_pollers: usize,
    ) -> Option<i32> {
        self.backend
            .poller_scaling_decision(queue, matched, poll_started, recent_pollers, false)
    }

    async fn task_queue_backlog_stats(
        &self,
        queue: &QueueKey,
    ) -> tokeira_runtime::BrokerBacklogStats {
        self.backend.task_queue_backlog(queue)
    }

    async fn task_queue_rates_by_priority(
        &self,
        queue: &QueueKey,
    ) -> tokeira_edge::workflow_service::PriorityRates {
        self.backend.task_queue_rates(queue)
    }

    async fn complete_activity_task(
        &self,
        token: ActivityTaskToken,
        result: Payloads,
        worker_identity: Option<tokeira_types::WorkerIdentity>,
        request: RequestContext,
    ) -> Result<WorkflowMutationOutcome> {
        Ok(outcome(
            &self
                .detached(move |fast| async move {
                    fast.complete_activity(token, result, worker_identity, request)
                        .await
                })
                .await?,
        ))
    }

    async fn fail_activity_task(
        &self,
        token: ActivityTaskToken,
        failure: Payload,
        failure_classification: tokeira_runtime::retry::ActivityFailure,
        last_heartbeat_details: Option<Payloads>,
        worker_identity: Option<tokeira_types::WorkerIdentity>,
        request: RequestContext,
    ) -> Result<()> {
        let _: FailOutcome = self
            .detached(move |fast| async move {
                fast.fail_activity(
                    token,
                    failure,
                    failure_classification,
                    last_heartbeat_details,
                    worker_identity,
                    request,
                )
                .await
            })
            .await?;
        Ok(())
    }

    async fn record_activity_heartbeat(
        &self,
        token: ActivityTaskToken,
        details: Option<Payloads>,
        identity: Option<tokeira_types::WorkerIdentity>,
    ) -> Result<tokeira_runtime::ActivityHeartbeatOutcome> {
        self.detached(
            move |fast| async move { fast.record_heartbeat(token, details, identity).await },
        )
        .await
    }

    // The trait's defaults answer `RunNotFound`, which the edge renders as
    // "workflow not found" for a run that exists, so fast-path runs answer here.
    async fn complete_activity_task_by_id(
        &self,
        run_key: RunKey,
        activity_id: &str,
        result: Payloads,
        identity: Option<tokeira_types::WorkerIdentity>,
        request: RequestContext,
    ) -> Result<WorkflowMutationOutcome> {
        let activity_id = activity_id.to_owned();
        Ok(outcome(
            &self
                .detached(move |fast| async move {
                    fast.complete_activity_by_id(run_key, &activity_id, result, identity, request)
                        .await
                })
                .await?,
        ))
    }

    async fn fail_activity_task_by_id(
        &self,
        run_key: RunKey,
        activity_id: &str,
        failure: Payload,
        failure_classification: tokeira_runtime::retry::ActivityFailure,
        identity: Option<tokeira_types::WorkerIdentity>,
        request: RequestContext,
    ) -> Result<()> {
        let activity_id = activity_id.to_owned();
        let _: FailOutcome = self
            .detached(move |fast| async move {
                fast.fail_activity_by_id(
                    run_key,
                    &activity_id,
                    failure,
                    failure_classification,
                    identity,
                    request,
                )
                .await
            })
            .await?;
        Ok(())
    }

    async fn cancel_activity_task_by_id(
        &self,
        run_key: RunKey,
        activity_id: &str,
        details: Option<Payloads>,
        identity: Option<tokeira_types::WorkerIdentity>,
        request: RequestContext,
    ) -> Result<WorkflowMutationOutcome> {
        let activity_id = activity_id.to_owned();
        Ok(outcome(
            &self
                .detached(move |fast| async move {
                    fast.cancel_activity_by_id(run_key, &activity_id, details, identity, request)
                        .await
                })
                .await?,
        ))
    }

    async fn record_activity_heartbeat_by_id(
        &self,
        run_key: RunKey,
        activity_id: &str,
        details: Option<Payloads>,
        identity: Option<tokeira_types::WorkerIdentity>,
    ) -> Result<tokeira_runtime::ActivityHeartbeatOutcome> {
        let activity_id = activity_id.to_owned();
        self.detached(move |fast| async move {
            fast.record_heartbeat_by_id(run_key, &activity_id, details, identity)
                .await
        })
        .await
    }

    async fn cancel_activity_task(
        &self,
        token: ActivityTaskToken,
        details: Option<Payloads>,
        worker_identity: Option<tokeira_types::WorkerIdentity>,
        request: RequestContext,
    ) -> Result<WorkflowMutationOutcome> {
        Ok(outcome(
            &self
                .detached(move |fast| async move {
                    fast.cancel_activity(token, details, worker_identity, request)
                        .await
                })
                .await?,
        ))
    }

    async fn reset_sticky_task_queue(&self, run_key: RunKey) -> Result<()> {
        self.detached(move |fast| async move { fast.reset_sticky_task_queue(run_key).await })
            .await
    }

    async fn unload_sticky_task_queue(
        &self,
        namespace_id: tokeira_types::NamespaceId,
        sticky_task_queue: tokeira_types::TaskQueueName,
    ) {
        self.backend
            .unload_sticky_task_queue(namespace_id, &sticky_task_queue.0);
    }

    // The operator calls on activities and on a run below are outside the fast
    // path's scope. Each is refused before it reads or writes anything; the
    // trait's defaults would answer them `Internal`.

    async fn update_activity_options(
        &self,
        _run_key: RunKey,
        _req: UpdateActivitiesOptionsRequest,
    ) -> Result<WorkflowMutationOutcome> {
        Err(unimplemented("UpdateActivityOptions"))
    }

    async fn pause_activities(
        &self,
        _run_key: RunKey,
        _req: tokeira_kernel::PauseActivityRequest,
    ) -> Result<WorkflowMutationOutcome> {
        Err(unimplemented("PauseActivity"))
    }

    async fn unpause_activities(
        &self,
        _run_key: RunKey,
        _req: tokeira_runtime::UnpauseActivitiesRequest,
    ) -> Result<WorkflowMutationOutcome> {
        Err(unimplemented("UnpauseActivity"))
    }

    async fn reset_activities(
        &self,
        _run_key: RunKey,
        _req: tokeira_runtime::ResetActivitiesRequest,
    ) -> Result<WorkflowMutationOutcome> {
        Err(unimplemented("ResetActivity"))
    }

    async fn delete_workflow(
        &self,
        _run_key: RunKey,
        _request: DeleteWorkflowRequest,
    ) -> Result<WorkflowDeletion> {
        Err(unimplemented("DeleteWorkflowExecution"))
    }

    async fn update_workflow_execution_options(
        &self,
        _run_key: RunKey,
        _versioning_override: tokeira_kernel::VersioningOverrideChange,
        _priority: FieldChange<tokeira_kernel::Priority>,
        _request: RequestContext,
    ) -> Result<WorkflowMutationOutcome> {
        Err(unimplemented("UpdateWorkflowExecutionOptions"))
    }

    async fn pause_workflow(
        &self,
        _run_key: RunKey,
        _req: tokeira_kernel::PauseWorkflowRequest,
    ) -> Result<WorkflowMutationOutcome> {
        Err(unimplemented("PauseWorkflowExecution"))
    }

    async fn unpause_workflow(
        &self,
        _run_key: RunKey,
        _req: tokeira_kernel::UnpauseWorkflowRequest,
    ) -> Result<WorkflowMutationOutcome> {
        Err(unimplemented("UnpauseWorkflowExecution"))
    }

    async fn terminate_workflow(
        &self,
        run_key: RunKey,
        req: TerminateRequest,
    ) -> Result<WorkflowMutationOutcome> {
        Ok(outcome(
            &self
                .detached(move |fast| async move { fast.terminate(run_key, req).await })
                .await?,
        ))
    }

    async fn cancel_workflow(
        &self,
        run_key: RunKey,
        req: CancelRequest,
    ) -> Result<WorkflowMutationOutcome> {
        Ok(outcome(
            &self
                .detached(move |fast| async move { fast.request_cancel(run_key, req).await })
                .await?,
        ))
    }

    async fn reset_workflow(
        &self,
        _execution: ExecutionRef,
        _req: ResetRequest,
    ) -> Result<ResetWorkflowResult> {
        Err(unimplemented("ResetWorkflowExecution"))
    }

    async fn query_workflow(
        &self,
        execution: ExecutionRef,
        query_type: String,
        query_args: Payloads,
        timeout: std::time::Duration,
    ) -> Result<QueryResult> {
        // The current run, open or closed: v1.31.0 answers a query on a closed
        // run by worker replay (`service/frontend/workflow_handler.go` @
        // v1.31.0), and the fast path keeps closed runs.
        let run_key = self.run_of(&execution).await?;
        self.backend
            .query(run_key, query_type, query_args, timeout)
            .await
    }

    async fn update_workflow(
        &self,
        execution: ExecutionRef,
        update_id: String,
        update_name: String,
        input: Payloads,
        request: RequestContext,
        timeout: std::time::Duration,
        wait_policy: UpdateWaitPolicy,
        request_bytes: u64,
    ) -> Result<UpdateLifecycleSnapshot> {
        let run_key = self.run_of(&execution).await?;
        self.detached(move |fast| async move {
            fast.update(
                run_key,
                update_id,
                update_name,
                input,
                request,
                timeout,
                wait_policy,
                request_bytes,
            )
            .await
        })
        .await
    }

    async fn execute_multi_operation(
        &self,
        start: StartRequest,
        update_id: String,
        update_name: String,
        input: Payloads,
        request: RequestContext,
        timeout: std::time::Duration,
        wait_policy: UpdateWaitPolicy,
        update_request_bytes: u64,
        refusals: tokeira_runtime::NewRunRefusals,
    ) -> Result<MultiOperationResult> {
        self.detached(move |fast| async move {
            fast.start_and_update(
                start,
                update_id,
                update_name,
                input,
                request,
                timeout,
                wait_policy,
                update_request_bytes,
                refusals,
            )
            .await
        })
        .await
    }

    async fn poll_workflow_update(
        &self,
        execution: ExecutionRef,
        update_id: String,
        wait_policy: UpdateWaitPolicy,
        timeout: std::time::Duration,
    ) -> Result<UpdateLifecycleSnapshot> {
        let run_key = self.run_of(&execution).await?;
        self.backend
            .wait_for_update(run_key, update_id, wait_policy, timeout)
            .await
    }

    // The edge asks for these when it hands out a started workflow task, and
    // puts each on the task as an update request message.
    async fn pending_update_transports(
        &self,
        run_key: RunKey,
        include_sent: bool,
    ) -> Result<Vec<PendingUpdateTransport>> {
        self.backend.updates_to_send(run_key, include_sent).await
    }

    // The edge never calls this; the existing runtime's adapter is its only
    // caller. Nothing waits on a transport here, so nothing is resolved.
    async fn resolve_update_transport(
        &self,
        _run_key: RunKey,
        _update_id: String,
        _resolution: UpdateTransportResolution,
    ) -> Result<bool> {
        Ok(false)
    }

    // Asked before a completion that accepts an update commits, so the
    // acceptance event carries the request's name and input.
    async fn peek_update_info(
        &self,
        run_key: RunKey,
        update_id: String,
    ) -> Result<Option<(String, Payloads)>> {
        Ok(self.backend.update_info(run_key, &update_id))
    }

    async fn resolve_nexus_operation(
        &self,
        run_key: RunKey,
        operation_id: String,
        scheduled_event_id: i64,
        expected_attempt: Option<u32>,
        resolution: NexusResolution,
    ) -> Result<bool> {
        self.backend
            .resolve_nexus_operation(
                run_key,
                operation_id,
                scheduled_event_id,
                expected_attempt,
                resolution,
            )
            .await
    }

    async fn record_nexus_cancellation_attempt(
        &self,
        run_key: RunKey,
        operation_id: String,
        scheduled_event_id: i64,
        requested_event_id: i64,
        expected_attempt: u32,
        outcome: tokeira_kernel::NexusCancellationAttemptOutcome,
    ) -> Result<bool> {
        self.backend
            .record_nexus_cancellation_attempt(
                run_key,
                operation_id,
                scheduled_event_id,
                requested_event_id,
                expected_attempt,
                outcome,
            )
            .await
    }
}

/// Routes each [`WorkflowRuntimeApi`] call to the fast path or the existing
/// runtime. See the module documentation.
#[derive(Clone)]
pub struct RoutedRuntime {
    existing: Arc<dyn WorkflowRuntimeApi>,
    fast: Arc<FastPathRuntime>,
}

impl std::fmt::Debug for RoutedRuntime {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RoutedRuntime").finish_non_exhaustive()
    }
}

impl RoutedRuntime {
    /// Route between `existing` and `fast`.
    pub fn new(existing: Arc<dyn WorkflowRuntimeApi>, fast: Arc<FastPathRuntime>) -> Self {
        Self { existing, fast }
    }

    fn namespace(&self, namespace_id: NamespaceId) -> bool {
        self.fast.backend.owns_namespace(namespace_id)
    }

    fn run(&self, run_key: RunKey) -> bool {
        self.fast.backend.owns_run(run_key)
    }
}

#[async_trait]
impl WorkflowRuntimeApi for RoutedRuntime {
    async fn start_workflow(&self, req: StartRequest) -> Result<WorkflowMutationOutcome> {
        if self.namespace(req.namespace_id) {
            self.fast.start_workflow(req).await
        } else {
            self.existing.start_workflow(req).await
        }
    }

    async fn start_workflow_with_policy(&self, req: StartRequest) -> Result<StartWorkflowResult> {
        if self.namespace(req.namespace_id) {
            self.fast.start_workflow_with_policy(req).await
        } else {
            self.existing.start_workflow_with_policy(req).await
        }
    }

    async fn start_workflow_with_policy_and_callback_limit(
        &self,
        req: StartRequest,
        completion_callback_limit: usize,
    ) -> Result<StartWorkflowResult> {
        if self.namespace(req.namespace_id) {
            self.fast
                .start_workflow_with_policy_and_callback_limit(req, completion_callback_limit)
                .await
        } else {
            self.existing
                .start_workflow_with_policy_and_callback_limit(req, completion_callback_limit)
                .await
        }
    }

    // Forwarded rather than left to the trait's default, which refuses on
    // every path: the existing runtime refuses only where a run is about to
    // be started, and the fast path does the same.
    async fn start_workflow_refusing_new_run(
        &self,
        req: StartRequest,
        completion_callback_limit: usize,
        own_refusal: Option<String>,
    ) -> Result<StartWorkflowResult> {
        if self.namespace(req.namespace_id) {
            self.fast
                .start_workflow_refusing_new_run(req, completion_callback_limit, own_refusal)
                .await
        } else {
            self.existing
                .start_workflow_refusing_new_run(req, completion_callback_limit, own_refusal)
                .await
        }
    }

    async fn signal_with_start_workflow(
        &self,
        req: SignalWithStartRequest,
    ) -> Result<SignalWithStartResult> {
        if self.namespace(req.namespace_id) {
            self.fast.signal_with_start_workflow(req).await
        } else {
            self.existing.signal_with_start_workflow(req).await
        }
    }

    async fn signal_with_start_workflow_refusing_new_run(
        &self,
        req: SignalWithStartRequest,
        own_refusal: Option<String>,
    ) -> Result<SignalWithStartResult> {
        if self.namespace(req.namespace_id) {
            self.fast
                .signal_with_start_workflow_refusing_new_run(req, own_refusal)
                .await
        } else {
            self.existing
                .signal_with_start_workflow_refusing_new_run(req, own_refusal)
                .await
        }
    }

    async fn signal_workflow(
        &self,
        run_key: RunKey,
        req: SignalRequest,
    ) -> Result<WorkflowMutationOutcome> {
        if self.run(run_key) {
            self.fast.signal_workflow(run_key, req).await
        } else {
            self.existing.signal_workflow(run_key, req).await
        }
    }

    async fn reset_sticky_task_queue(&self, run_key: RunKey) -> Result<()> {
        if self.run(run_key) {
            self.fast.reset_sticky_task_queue(run_key).await
        } else {
            self.existing.reset_sticky_task_queue(run_key).await
        }
    }

    async fn unload_sticky_task_queue(
        &self,
        namespace_id: tokeira_types::NamespaceId,
        sticky_task_queue: tokeira_types::TaskQueueName,
    ) {
        if self.namespace(namespace_id) {
            self.fast
                .unload_sticky_task_queue(namespace_id, sticky_task_queue)
                .await
        } else {
            self.existing
                .unload_sticky_task_queue(namespace_id, sticky_task_queue)
                .await
        }
    }

    async fn poll_workflow_task(
        &self,
        queue: tokeira_types::QueueKey,
        worker_identity: tokeira_types::WorkerIdentity,
        timeout: std::time::Duration,
    ) -> Result<Option<StartedWorkflowTask>> {
        if self.namespace(queue.namespace_id) {
            self.fast
                .poll_workflow_task(queue, worker_identity, timeout)
                .await
        } else {
            self.existing
                .poll_workflow_task(queue, worker_identity, timeout)
                .await
        }
    }

    async fn poll_workflow_activation(
        &self,
        queue: tokeira_types::QueueKey,
        normal_queue: Option<tokeira_types::QueueKey>,
        worker_identity: tokeira_types::WorkerIdentity,
        timeout: std::time::Duration,
    ) -> Result<Option<WorkflowActivation>> {
        if self.namespace(queue.namespace_id) {
            self.fast
                .poll_workflow_activation(queue, normal_queue, worker_identity, timeout)
                .await
        } else {
            self.existing
                .poll_workflow_activation(queue, normal_queue, worker_identity, timeout)
                .await
        }
    }

    async fn poll_workflow_activation_with_kind(
        &self,
        queue: tokeira_types::QueueKey,
        normal_queue: Option<tokeira_types::QueueKey>,
        is_sticky: bool,
        worker_identity: tokeira_types::WorkerIdentity,
        timeout: std::time::Duration,
    ) -> Result<Option<WorkflowActivation>> {
        if self.namespace(queue.namespace_id) {
            self.fast
                .poll_workflow_activation_with_kind(
                    queue,
                    normal_queue,
                    is_sticky,
                    worker_identity,
                    timeout,
                )
                .await
        } else {
            self.existing
                .poll_workflow_activation_with_kind(
                    queue,
                    normal_queue,
                    is_sticky,
                    worker_identity,
                    timeout,
                )
                .await
        }
    }

    async fn poll_workflow_activation_within(
        &self,
        queue: tokeira_types::QueueKey,
        normal_queue: Option<tokeira_types::QueueKey>,
        is_sticky: bool,
        worker_identity: tokeira_types::WorkerIdentity,
        timeout: std::time::Duration,
        caller_deadline: Option<tokio::time::Instant>,
    ) -> Result<Option<WorkflowActivation>> {
        if self.namespace(queue.namespace_id) {
            self.fast
                .poll_workflow_activation_within(
                    queue,
                    normal_queue,
                    is_sticky,
                    worker_identity,
                    timeout,
                    caller_deadline,
                )
                .await
        } else {
            self.existing
                .poll_workflow_activation_within(
                    queue,
                    normal_queue,
                    is_sticky,
                    worker_identity,
                    timeout,
                    caller_deadline,
                )
                .await
        }
    }

    async fn workflow_poller_scaling_decision(
        &self,
        queue: &tokeira_types::QueueKey,
        matched: &tokeira_runtime::PollMatch,
        poll_started: tokio::time::Instant,
        recent_pollers: usize,
        sticky: bool,
    ) -> Option<i32> {
        if self.namespace(queue.namespace_id) {
            self.fast
                .workflow_poller_scaling_decision(
                    queue,
                    matched,
                    poll_started,
                    recent_pollers,
                    sticky,
                )
                .await
        } else {
            self.existing
                .workflow_poller_scaling_decision(
                    queue,
                    matched,
                    poll_started,
                    recent_pollers,
                    sticky,
                )
                .await
        }
    }

    async fn workflow_poll_cancelled(
        &self,
        _queue: &tokeira_types::QueueKey,
        _worker: &tokeira_types::WorkerIdentity,
    ) -> bool {
        if self.namespace(_queue.namespace_id) {
            self.fast.workflow_poll_cancelled(_queue, _worker).await
        } else {
            self.existing.workflow_poll_cancelled(_queue, _worker).await
        }
    }

    async fn complete_workflow_task(
        &self,
        req: WorkflowTaskCompletedRequest,
    ) -> Result<WorkflowMutationOutcome> {
        if self.run(req.token.run_key) {
            self.fast.complete_workflow_task(req).await
        } else {
            self.existing.complete_workflow_task(req).await
        }
    }

    async fn fail_workflow_task(
        &self,
        token: tokeira_types::WorkflowTaskToken,
        failure_cause: tokeira_kernel::WorkflowTaskFailedCause,
        failure_details: Option<tokeira_types::Payload>,
        worker_identity: tokeira_types::WorkerIdentity,
        request: tokeira_types::RequestContext,
        now: time::OffsetDateTime,
    ) -> Result<()> {
        if self.run(token.run_key) {
            self.fast
                .fail_workflow_task(
                    token,
                    failure_cause,
                    failure_details,
                    worker_identity,
                    request,
                    now,
                )
                .await
        } else {
            self.existing
                .fail_workflow_task(
                    token,
                    failure_cause,
                    failure_details,
                    worker_identity,
                    request,
                    now,
                )
                .await
        }
    }

    async fn poll_activity_task(
        &self,
        queue: tokeira_types::QueueKey,
        worker_identity: tokeira_types::WorkerIdentity,
        timeout: std::time::Duration,
    ) -> Result<Option<StartedActivityTask>> {
        if self.namespace(queue.namespace_id) {
            self.fast
                .poll_activity_task(queue, worker_identity, timeout)
                .await
        } else {
            self.existing
                .poll_activity_task(queue, worker_identity, timeout)
                .await
        }
    }

    async fn poll_activity_task_within(
        &self,
        queue: tokeira_types::QueueKey,
        worker_identity: tokeira_types::WorkerIdentity,
        timeout: std::time::Duration,
        caller_deadline: Option<tokio::time::Instant>,
    ) -> Result<Option<StartedActivityTask>> {
        if self.namespace(queue.namespace_id) {
            self.fast
                .poll_activity_task_within(queue, worker_identity, timeout, caller_deadline)
                .await
        } else {
            self.existing
                .poll_activity_task_within(queue, worker_identity, timeout, caller_deadline)
                .await
        }
    }

    async fn poll_activity_task_until_woken<'a>(
        &'a self,
        queue: tokeira_types::QueueKey,
        worker_identity: tokeira_types::WorkerIdentity,
        timeout: std::time::Duration,
        caller_deadline: Option<tokio::time::Instant>,
        wake: std::pin::Pin<Box<dyn Future<Output = ()> + Send + 'a>>,
    ) -> Result<Option<StartedActivityTask>> {
        if self.namespace(queue.namespace_id) {
            self.fast
                .poll_activity_task_until_woken(
                    queue,
                    worker_identity,
                    timeout,
                    caller_deadline,
                    wake,
                )
                .await
        } else {
            self.existing
                .poll_activity_task_until_woken(
                    queue,
                    worker_identity,
                    timeout,
                    caller_deadline,
                    wake,
                )
                .await
        }
    }

    async fn poll_activity_task_offer(
        &self,
        _queue: tokeira_types::QueueKey,
        _worker_identity: tokeira_types::WorkerIdentity,
        _timeout: std::time::Duration,
    ) -> Result<Option<tokeira_runtime::ActivityTaskOffer>> {
        if self.namespace(_queue.namespace_id) {
            self.fast
                .poll_activity_task_offer(_queue, _worker_identity, _timeout)
                .await
        } else {
            self.existing
                .poll_activity_task_offer(_queue, _worker_identity, _timeout)
                .await
        }
    }

    async fn start_activity_task_offer(
        &self,
        _offer: tokeira_runtime::ActivityTaskOffer,
        _worker_identity: tokeira_types::WorkerIdentity,
    ) -> Result<Option<StartedActivityTask>> {
        self.existing
            .start_activity_task_offer(_offer, _worker_identity)
            .await
    }

    async fn republish_activity_offer(&self, _offer: tokeira_runtime::ActivityTaskOffer) {
        self.existing.republish_activity_offer(_offer).await
    }

    async fn activity_poller_scaling_decision(
        &self,
        queue: &tokeira_types::QueueKey,
        matched: &tokeira_runtime::PollMatch,
        poll_started: tokio::time::Instant,
        recent_pollers: usize,
    ) -> Option<i32> {
        if self.namespace(queue.namespace_id) {
            self.fast
                .activity_poller_scaling_decision(queue, matched, poll_started, recent_pollers)
                .await
        } else {
            self.existing
                .activity_poller_scaling_decision(queue, matched, poll_started, recent_pollers)
                .await
        }
    }

    async fn task_queue_backlog_stats(
        &self,
        _queue: &tokeira_types::QueueKey,
    ) -> tokeira_runtime::BrokerBacklogStats {
        if self.namespace(_queue.namespace_id) {
            self.fast.task_queue_backlog_stats(_queue).await
        } else {
            self.existing.task_queue_backlog_stats(_queue).await
        }
    }

    async fn task_queue_backlog_stats_by_priority(
        &self,
        queue: &tokeira_types::QueueKey,
    ) -> tokeira_runtime::PriorityBacklogStats {
        if self.namespace(queue.namespace_id) {
            self.fast.task_queue_backlog_stats_by_priority(queue).await
        } else {
            self.existing
                .task_queue_backlog_stats_by_priority(queue)
                .await
        }
    }

    async fn task_queue_rates_by_priority(
        &self,
        queue: &tokeira_types::QueueKey,
    ) -> tokeira_edge::workflow_service::PriorityRates {
        if self.namespace(queue.namespace_id) {
            self.fast.task_queue_rates_by_priority(queue).await
        } else {
            self.existing.task_queue_rates_by_priority(queue).await
        }
    }

    async fn sticky_task_queue_backlog_stats_by_priority(
        &self,
        queue: &tokeira_types::QueueKey,
    ) -> tokeira_runtime::PriorityBacklogStats {
        if self.namespace(queue.namespace_id) {
            self.fast
                .sticky_task_queue_backlog_stats_by_priority(queue)
                .await
        } else {
            self.existing
                .sticky_task_queue_backlog_stats_by_priority(queue)
                .await
        }
    }

    async fn absorb_unversioned_backlog(&self, _queue: &tokeira_types::QueueKey) {
        if self.namespace(_queue.namespace_id) {
            self.fast.absorb_unversioned_backlog(_queue).await
        } else {
            self.existing.absorb_unversioned_backlog(_queue).await
        }
    }

    async fn cancel_outstanding_worker_polls(
        &self,
        _namespace_id: tokeira_types::NamespaceId,
        _task_queue: tokeira_types::TaskQueueName,
        _worker: tokeira_types::WorkerIdentity,
        _task_classes: &[tokeira_types::WorkerTaskClass],
    ) -> bool {
        self.existing
            .cancel_outstanding_worker_polls(_namespace_id, _task_queue, _worker, _task_classes)
            .await
    }

    async fn complete_activity_task(
        &self,
        token: ActivityTaskToken,
        result: Payloads,
        worker_identity: Option<tokeira_types::WorkerIdentity>,
        request: RequestContext,
    ) -> Result<WorkflowMutationOutcome> {
        if self.run(token.run_key) {
            self.fast
                .complete_activity_task(token, result, worker_identity, request)
                .await
        } else {
            self.existing
                .complete_activity_task(token, result, worker_identity, request)
                .await
        }
    }

    async fn fail_activity_task(
        &self,
        token: ActivityTaskToken,
        failure: Payload,
        failure_classification: tokeira_runtime::retry::ActivityFailure,
        last_heartbeat_details: Option<Payloads>,
        worker_identity: Option<tokeira_types::WorkerIdentity>,
        request: RequestContext,
    ) -> Result<()> {
        if self.run(token.run_key) {
            self.fast
                .fail_activity_task(
                    token,
                    failure,
                    failure_classification,
                    last_heartbeat_details,
                    worker_identity,
                    request,
                )
                .await
        } else {
            self.existing
                .fail_activity_task(
                    token,
                    failure,
                    failure_classification,
                    last_heartbeat_details,
                    worker_identity,
                    request,
                )
                .await
        }
    }

    async fn cancel_activity_task(
        &self,
        token: ActivityTaskToken,
        details: Option<Payloads>,
        worker_identity: Option<tokeira_types::WorkerIdentity>,
        request: RequestContext,
    ) -> Result<WorkflowMutationOutcome> {
        if self.run(token.run_key) {
            self.fast
                .cancel_activity_task(token, details, worker_identity, request)
                .await
        } else {
            self.existing
                .cancel_activity_task(token, details, worker_identity, request)
                .await
        }
    }

    async fn record_activity_heartbeat(
        &self,
        token: ActivityTaskToken,
        details: Option<Payloads>,
        identity: Option<tokeira_types::WorkerIdentity>,
    ) -> Result<tokeira_runtime::ActivityHeartbeatOutcome> {
        if self.run(token.run_key) {
            self.fast
                .record_activity_heartbeat(token, details, identity)
                .await
        } else {
            self.existing
                .record_activity_heartbeat(token, details, identity)
                .await
        }
    }

    async fn complete_activity_task_by_id(
        &self,
        run_key: RunKey,
        activity_id: &str,
        result: Payloads,
        identity: Option<tokeira_types::WorkerIdentity>,
        request: RequestContext,
    ) -> Result<WorkflowMutationOutcome> {
        if self.run(run_key) {
            self.fast
                .complete_activity_task_by_id(run_key, activity_id, result, identity, request)
                .await
        } else {
            self.existing
                .complete_activity_task_by_id(run_key, activity_id, result, identity, request)
                .await
        }
    }

    async fn fail_activity_task_by_id(
        &self,
        run_key: RunKey,
        activity_id: &str,
        failure: Payload,
        failure_classification: tokeira_runtime::retry::ActivityFailure,
        identity: Option<tokeira_types::WorkerIdentity>,
        request: RequestContext,
    ) -> Result<()> {
        if self.run(run_key) {
            self.fast
                .fail_activity_task_by_id(
                    run_key,
                    activity_id,
                    failure,
                    failure_classification,
                    identity,
                    request,
                )
                .await
        } else {
            self.existing
                .fail_activity_task_by_id(
                    run_key,
                    activity_id,
                    failure,
                    failure_classification,
                    identity,
                    request,
                )
                .await
        }
    }

    async fn cancel_activity_task_by_id(
        &self,
        run_key: RunKey,
        activity_id: &str,
        details: Option<Payloads>,
        identity: Option<tokeira_types::WorkerIdentity>,
        request: RequestContext,
    ) -> Result<WorkflowMutationOutcome> {
        if self.run(run_key) {
            self.fast
                .cancel_activity_task_by_id(run_key, activity_id, details, identity, request)
                .await
        } else {
            self.existing
                .cancel_activity_task_by_id(run_key, activity_id, details, identity, request)
                .await
        }
    }

    async fn record_activity_heartbeat_by_id(
        &self,
        run_key: RunKey,
        activity_id: &str,
        details: Option<Payloads>,
        identity: Option<tokeira_types::WorkerIdentity>,
    ) -> Result<tokeira_runtime::ActivityHeartbeatOutcome> {
        if self.run(run_key) {
            self.fast
                .record_activity_heartbeat_by_id(run_key, activity_id, details, identity)
                .await
        } else {
            self.existing
                .record_activity_heartbeat_by_id(run_key, activity_id, details, identity)
                .await
        }
    }

    async fn update_activity_options(
        &self,
        run_key: RunKey,
        req: UpdateActivitiesOptionsRequest,
    ) -> Result<WorkflowMutationOutcome> {
        if self.run(run_key) {
            self.fast.update_activity_options(run_key, req).await
        } else {
            self.existing.update_activity_options(run_key, req).await
        }
    }

    async fn pause_activities(
        &self,
        run_key: RunKey,
        req: tokeira_kernel::PauseActivityRequest,
    ) -> Result<WorkflowMutationOutcome> {
        if self.run(run_key) {
            self.fast.pause_activities(run_key, req).await
        } else {
            self.existing.pause_activities(run_key, req).await
        }
    }

    async fn unpause_activities(
        &self,
        run_key: RunKey,
        req: tokeira_runtime::UnpauseActivitiesRequest,
    ) -> Result<WorkflowMutationOutcome> {
        if self.run(run_key) {
            self.fast.unpause_activities(run_key, req).await
        } else {
            self.existing.unpause_activities(run_key, req).await
        }
    }

    async fn reset_activities(
        &self,
        run_key: RunKey,
        req: tokeira_runtime::ResetActivitiesRequest,
    ) -> Result<WorkflowMutationOutcome> {
        if self.run(run_key) {
            self.fast.reset_activities(run_key, req).await
        } else {
            self.existing.reset_activities(run_key, req).await
        }
    }

    async fn terminate_workflow(
        &self,
        run_key: RunKey,
        req: TerminateRequest,
    ) -> Result<WorkflowMutationOutcome> {
        if self.run(run_key) {
            self.fast.terminate_workflow(run_key, req).await
        } else {
            self.existing.terminate_workflow(run_key, req).await
        }
    }

    async fn delete_workflow(
        &self,
        run_key: RunKey,
        request: DeleteWorkflowRequest,
    ) -> Result<WorkflowDeletion> {
        if self.run(run_key) {
            self.fast.delete_workflow(run_key, request).await
        } else {
            self.existing.delete_workflow(run_key, request).await
        }
    }

    async fn update_workflow_execution_options(
        &self,
        run_key: RunKey,
        versioning_override: tokeira_kernel::VersioningOverrideChange,
        priority: FieldChange<tokeira_kernel::Priority>,
        request: RequestContext,
    ) -> Result<WorkflowMutationOutcome> {
        if self.run(run_key) {
            self.fast
                .update_workflow_execution_options(run_key, versioning_override, priority, request)
                .await
        } else {
            self.existing
                .update_workflow_execution_options(run_key, versioning_override, priority, request)
                .await
        }
    }

    async fn cancel_workflow(
        &self,
        run_key: RunKey,
        req: CancelRequest,
    ) -> Result<WorkflowMutationOutcome> {
        if self.run(run_key) {
            self.fast.cancel_workflow(run_key, req).await
        } else {
            self.existing.cancel_workflow(run_key, req).await
        }
    }

    async fn pause_workflow(
        &self,
        run_key: RunKey,
        req: tokeira_kernel::PauseWorkflowRequest,
    ) -> Result<WorkflowMutationOutcome> {
        if self.run(run_key) {
            self.fast.pause_workflow(run_key, req).await
        } else {
            self.existing.pause_workflow(run_key, req).await
        }
    }

    async fn unpause_workflow(
        &self,
        run_key: RunKey,
        req: tokeira_kernel::UnpauseWorkflowRequest,
    ) -> Result<WorkflowMutationOutcome> {
        if self.run(run_key) {
            self.fast.unpause_workflow(run_key, req).await
        } else {
            self.existing.unpause_workflow(run_key, req).await
        }
    }

    async fn reset_workflow(
        &self,
        execution: ExecutionRef,
        req: ResetRequest,
    ) -> Result<ResetWorkflowResult> {
        if self.namespace(execution.namespace_id) {
            self.fast.reset_workflow(execution, req).await
        } else {
            self.existing.reset_workflow(execution, req).await
        }
    }

    async fn query_workflow(
        &self,
        execution: ExecutionRef,
        query_type: String,
        query_args: Payloads,
        timeout: std::time::Duration,
    ) -> Result<QueryResult> {
        if self.namespace(execution.namespace_id) {
            self.fast
                .query_workflow(execution, query_type, query_args, timeout)
                .await
        } else {
            self.existing
                .query_workflow(execution, query_type, query_args, timeout)
                .await
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn update_workflow(
        &self,
        execution: ExecutionRef,
        update_id: String,
        update_name: String,
        input: Payloads,
        request: RequestContext,
        timeout: std::time::Duration,
        wait_policy: UpdateWaitPolicy,
        request_bytes: u64,
    ) -> Result<UpdateLifecycleSnapshot> {
        if self.namespace(execution.namespace_id) {
            self.fast
                .update_workflow(
                    execution,
                    update_id,
                    update_name,
                    input,
                    request,
                    timeout,
                    wait_policy,
                    request_bytes,
                )
                .await
        } else {
            self.existing
                .update_workflow(
                    execution,
                    update_id,
                    update_name,
                    input,
                    request,
                    timeout,
                    wait_policy,
                    request_bytes,
                )
                .await
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn execute_multi_operation(
        &self,
        start: StartRequest,
        update_id: String,
        update_name: String,
        input: Payloads,
        request: RequestContext,
        timeout: std::time::Duration,
        wait_policy: UpdateWaitPolicy,
        update_request_bytes: u64,
        refusals: tokeira_runtime::NewRunRefusals,
    ) -> Result<MultiOperationResult> {
        if self.namespace(start.namespace_id) {
            self.fast
                .execute_multi_operation(
                    start,
                    update_id,
                    update_name,
                    input,
                    request,
                    timeout,
                    wait_policy,
                    update_request_bytes,
                    refusals,
                )
                .await
        } else {
            self.existing
                .execute_multi_operation(
                    start,
                    update_id,
                    update_name,
                    input,
                    request,
                    timeout,
                    wait_policy,
                    update_request_bytes,
                    refusals,
                )
                .await
        }
    }

    async fn poll_workflow_update(
        &self,
        execution: ExecutionRef,
        update_id: String,
        wait_policy: UpdateWaitPolicy,
        timeout: std::time::Duration,
    ) -> Result<UpdateLifecycleSnapshot> {
        if self.namespace(execution.namespace_id) {
            self.fast
                .poll_workflow_update(execution, update_id, wait_policy, timeout)
                .await
        } else {
            self.existing
                .poll_workflow_update(execution, update_id, wait_policy, timeout)
                .await
        }
    }

    async fn pending_update_transports(
        &self,
        run_key: RunKey,
        include_sent: bool,
    ) -> Result<Vec<PendingUpdateTransport>> {
        if self.run(run_key) {
            self.fast
                .pending_update_transports(run_key, include_sent)
                .await
        } else {
            self.existing
                .pending_update_transports(run_key, include_sent)
                .await
        }
    }

    async fn resolve_update_transport(
        &self,
        run_key: RunKey,
        update_id: String,
        resolution: UpdateTransportResolution,
    ) -> Result<bool> {
        if self.run(run_key) {
            self.fast
                .resolve_update_transport(run_key, update_id, resolution)
                .await
        } else {
            self.existing
                .resolve_update_transport(run_key, update_id, resolution)
                .await
        }
    }

    async fn peek_update_info(
        &self,
        run_key: RunKey,
        update_id: String,
    ) -> Result<Option<(String, Payloads)>> {
        if self.run(run_key) {
            self.fast.peek_update_info(run_key, update_id).await
        } else {
            self.existing.peek_update_info(run_key, update_id).await
        }
    }

    async fn resolve_nexus_worker_result(
        &self,
        _authority: tokeira_runtime::NexusDeliveryAuthority,
        _result: tokeira_runtime::NexusWorkerResult,
    ) -> Result<bool> {
        self.existing
            .resolve_nexus_worker_result(_authority, _result)
            .await
    }

    async fn resolve_nexus_operation(
        &self,
        run_key: RunKey,
        operation_id: String,
        scheduled_event_id: i64,
        expected_attempt: Option<u32>,
        resolution: NexusResolution,
    ) -> Result<bool> {
        if self.run(run_key) {
            self.fast
                .resolve_nexus_operation(
                    run_key,
                    operation_id,
                    scheduled_event_id,
                    expected_attempt,
                    resolution,
                )
                .await
        } else {
            self.existing
                .resolve_nexus_operation(
                    run_key,
                    operation_id,
                    scheduled_event_id,
                    expected_attempt,
                    resolution,
                )
                .await
        }
    }

    async fn record_nexus_cancellation_attempt(
        &self,
        run_key: RunKey,
        operation_id: String,
        scheduled_event_id: i64,
        requested_event_id: i64,
        expected_attempt: u32,
        outcome: tokeira_kernel::NexusCancellationAttemptOutcome,
    ) -> Result<bool> {
        if self.run(run_key) {
            self.fast
                .record_nexus_cancellation_attempt(
                    run_key,
                    operation_id,
                    scheduled_event_id,
                    requested_event_id,
                    expected_attempt,
                    outcome,
                )
                .await
        } else {
            self.existing
                .record_nexus_cancellation_attempt(
                    run_key,
                    operation_id,
                    scheduled_event_id,
                    requested_event_id,
                    expected_attempt,
                    outcome,
                )
                .await
        }
    }
}

/// Routes the edge's run reads to the fast path for fast-path runs and refuses
/// every other call that names one. See the module documentation.
#[derive(Clone)]
pub struct RoutedRunRepository {
    inner: Arc<dyn RunRepository>,
    fast: Arc<FastPath>,
}

impl std::fmt::Debug for RoutedRunRepository {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RoutedRunRepository")
            .finish_non_exhaustive()
    }
}

impl RoutedRunRepository {
    /// Route between `inner` and `fast`.
    pub fn new(inner: Arc<dyn RunRepository>, fast: Arc<FastPath>) -> Self {
        Self { inner, fast }
    }
}

fn events(history: Vec<(HistoryEvent, Option<EventPrincipal>)>) -> Vec<HistoryEvent> {
    history.into_iter().map(|(event, _)| event).collect()
}

fn attributed(history: Vec<(HistoryEvent, Option<EventPrincipal>)>) -> Vec<AttributedHistoryEvent> {
    history
        .into_iter()
        .map(|(event, principal)| AttributedHistoryEvent { event, principal })
        .collect()
}

#[async_trait]
impl RunRepository for RoutedRunRepository {
    fn commit_concurrency_ceiling(&self) -> Option<usize> {
        self.inner.commit_concurrency_ceiling()
    }

    async fn read_published_preparations(
        &self,
        home: tokeira_types::ShardId,
        bound: tokeira_storage::ScanBound<tokeira_types::Uuid>,
        after: Option<tokeira_types::Uuid>,
        limit: usize,
    ) -> anyhow::Result<
        tokeira_storage::OutboundPage<tokeira_types::Uuid, tokeira_storage::PreparationToken>,
    > {
        self.inner
            .read_published_preparations(home, bound, after, limit)
            .await
    }

    async fn complete_run_preparation(
        &self,
        token: tokeira_storage::PreparationToken,
        fence: tokeira_storage::WriteFence,
    ) -> anyhow::Result<bool> {
        self.inner.complete_run_preparation(token, fence).await
    }

    async fn commit_successor_fallback(
        &self,
        run: tokeira_types::RunKey,
        closing: tokeira_kernel::Transition,
        start: Box<tokeira_kernel::StartRequest>,
        fence: tokeira_storage::WriteFence,
    ) -> anyhow::Result<tokeira_storage::CommitResult> {
        if self.fast.owns_run(run) {
            anyhow::bail!("commit_successor_fallback is not supported for a fast-path run");
        }
        self.inner
            .commit_successor_fallback(run, closing, start, fence)
            .await
    }

    async fn find_run_preparation(
        &self,
        request_key: &str,
    ) -> Result<Option<tokeira_storage::PreparationToken>> {
        self.inner.find_run_preparation(request_key).await
    }

    async fn prepare_run_publication(
        &self,
        preparation: Box<tokeira_storage::RunPreparation>,
        fence: WriteFence,
    ) -> Result<tokeira_storage::PreparationToken> {
        self.inner.prepare_run_publication(preparation, fence).await
    }

    async fn publish_prepared_run(
        &self,
        token: tokeira_storage::PreparationToken,
        fence: WriteFence,
    ) -> Result<tokeira_storage::PublicationResult> {
        self.inner.publish_prepared_run(token, fence).await
    }

    async fn abandon_prepared_run(
        &self,
        token: tokeira_storage::PreparationToken,
        fence: WriteFence,
    ) -> Result<bool> {
        self.inner.abandon_prepared_run(token, fence).await
    }

    async fn read_operation_page(
        &self,
        home: ShardId,
        kind: tokeira_kernel::OperationKind,
        bound: tokeira_storage::ScanBound<tokeira_kernel::OperationKey>,
        after: Option<tokeira_kernel::OperationKey>,
        limit: usize,
    ) -> Result<
        tokeira_storage::OutboundPage<tokeira_kernel::OperationKey, tokeira_storage::OperationRow>,
    > {
        self.inner
            .read_operation_page(home, kind, bound, after, limit)
            .await
    }

    async fn read_intent_page(
        &self,
        home: ShardId,
        bound: tokeira_storage::ScanBound<tokeira_storage::IntentKey>,
        after: Option<tokeira_storage::IntentKey>,
        limit: usize,
    ) -> Result<
        tokeira_storage::OutboundPage<
            tokeira_storage::IntentKey,
            tokeira_storage::IntentDescriptor,
        >,
    > {
        self.inner.read_intent_page(home, bound, after, limit).await
    }

    async fn load_intent(
        &self,
        key: tokeira_storage::IntentKey,
    ) -> Result<Option<tokeira_storage::IntentRow>> {
        self.inner.load_intent(key).await
    }

    async fn reconcile_outbound_run(
        &self,
        home: ShardId,
        run: RunKey,
        fence: WriteFence,
    ) -> Result<()> {
        if self.fast.owns_run(run) {
            anyhow::bail!("reconcile_outbound_run is not supported for a fast-path run");
        }
        self.inner.reconcile_outbound_run(home, run, fence).await
    }

    async fn expand_close_batch(
        &self,
        key: tokeira_storage::IntentKey,
        fence: WriteFence,
    ) -> Result<bool> {
        self.inner.expand_close_batch(key, fence).await
    }

    async fn retire_intent(
        &self,
        proof: tokeira_storage::IntentRetirement,
        fence: WriteFence,
    ) -> Result<bool> {
        self.inner.retire_intent(proof, fence).await
    }

    async fn load_outbound_source(&self, run: RunKey) -> Result<LoadedRun> {
        if self.fast.owns_run(run) {
            anyhow::bail!("load_outbound_source is not supported for a fast-path run");
        }
        self.inner.load_outbound_source(run).await
    }

    async fn commit_outbound_transition(
        &self,
        run: RunKey,
        transition: Transition,
        guard: tokeira_storage::DeliveryGuard,
        source_fence: WriteFence,
        fence: WriteFence,
    ) -> Result<CommitResult> {
        if self.fast.owns_run(run) {
            anyhow::bail!("commit_outbound_transition is not supported for a fast-path run");
        }
        self.inner
            .commit_outbound_transition(run, transition, guard, source_fence, fence)
            .await
    }

    async fn commit_transition_pair(
        &self,
        run_key: RunKey,
        closing: Transition,
        successor_run_key: RunKey,
        successor: Transition,
        fence: WriteFence,
    ) -> Result<PairCommitResult> {
        if self.fast.owns_run(run_key) {
            anyhow::bail!("commit_transition_pair is not supported for a fast-path run");
        }
        self.inner
            .commit_transition_pair(run_key, closing, successor_run_key, successor, fence)
            .await
    }

    fn outbound_ready(&self) -> bool {
        self.inner.outbound_ready()
    }

    async fn ensure_outbound_prepared(&self) -> Result<()> {
        self.inner.ensure_outbound_prepared().await
    }

    async fn outbound_upgrade_status(
        &self,
    ) -> Result<tokeira_storage::outbound_upgrade::OutboundUpgradeStatus> {
        self.inner.outbound_upgrade_status().await
    }

    async fn read_outbound_upgrade_run(
        &self,
        after: Option<RunKey>,
    ) -> Result<Option<WorkflowState>> {
        self.inner.read_outbound_upgrade_run(after).await
    }

    async fn commit_outbound_upgrade_page(
        &self,
        expected: Option<tokeira_storage::outbound_upgrade::OutboundUpgradeProgress>,
        next: tokeira_storage::outbound_upgrade::OutboundUpgradeProgress,
        write: Option<tokeira_storage::outbound_upgrade::OutboundUpgradeWrite>,
    ) -> Result<()> {
        self.inner
            .commit_outbound_upgrade_page(expected, next, write)
            .await
    }

    fn placement_ready(&self) -> bool {
        self.inner.placement_ready()
    }

    fn recovery_is_empty(&self) -> bool {
        self.inner.recovery_is_empty()
    }

    async fn prepare_placement_page(&self) -> Result<tokeira_storage::PlacementPage> {
        self.inner.prepare_placement_page().await
    }

    async fn resolve_execution(&self, execution: &ExecutionRef) -> Result<Option<RunKey>> {
        if self.fast.owns_namespace(execution.namespace_id) {
            return self
                .fast
                .resolve(
                    execution.namespace_id,
                    &execution.workflow_id,
                    execution.run_id,
                )
                .await;
        }
        self.inner.resolve_execution(execution).await
    }

    async fn find_latest_run(
        &self,
        namespace_id: NamespaceId,
        workflow_id: &WorkflowId,
    ) -> Result<Option<RunKey>> {
        if self.fast.owns_namespace(namespace_id) {
            return self.fast.resolve(namespace_id, workflow_id, None).await;
        }
        self.inner.find_latest_run(namespace_id, workflow_id).await
    }

    async fn list_runs_for_namespace(&self, namespace_id: NamespaceId) -> Result<Vec<RunKey>> {
        if self.fast.owns_namespace(namespace_id) {
            return Ok(self.fast.runs_in(namespace_id));
        }
        self.inner.list_runs_for_namespace(namespace_id).await
    }

    async fn load_run(&self, run_key: RunKey) -> Result<LoadedRun> {
        if self.fast.owns_run(run_key) {
            return Ok(match self.fast.load_run(run_key).await? {
                Some(state) => LoadedRun::Existing(state),
                None => LoadedRun::Absent,
            });
        }
        self.inner.load_run(run_key).await
    }

    async fn validate_activity_start_observation(
        &self,
        observed: &WorkflowState,
        activity_id: &str,
        home: ShardId,
        fence: WriteFence,
    ) -> Result<bool> {
        self.inner
            .validate_activity_start_observation(observed, activity_id, home, fence)
            .await
    }

    async fn load_run_with_stats(&self, run_key: RunKey) -> Result<(LoadedRun, RunHistoryStats)> {
        if self.fast.owns_run(run_key) {
            return Ok(match self.fast.load_run_with_history_size(run_key).await? {
                Some((state, history_size_bytes)) => (
                    LoadedRun::Existing(state),
                    RunHistoryStats { history_size_bytes },
                ),
                None => (LoadedRun::Absent, RunHistoryStats::default()),
            });
        }
        self.inner.load_run_with_stats(run_key).await
    }

    async fn read_history(
        &self,
        run_key: RunKey,
        after_event_id: i64,
        limit: usize,
    ) -> Result<Vec<HistoryEvent>> {
        if self.fast.owns_run(run_key) {
            return Ok(events(
                self.fast.history(run_key, after_event_id, limit).await?,
            ));
        }
        self.inner
            .read_history(run_key, after_event_id, limit)
            .await
    }

    async fn read_history_to_end(
        &self,
        run_key: RunKey,
        after_event_id: i64,
    ) -> Result<Vec<HistoryEvent>> {
        if self.fast.owns_run(run_key) {
            return Ok(events(
                self.fast
                    .history(run_key, after_event_id, usize::MAX)
                    .await?,
            ));
        }
        self.inner
            .read_history_to_end(run_key, after_event_id)
            .await
    }

    async fn read_history_event(
        &self,
        run_key: RunKey,
        event_id: i64,
    ) -> Result<Option<HistoryEvent>> {
        if self.fast.owns_run(run_key) {
            return Ok(events(
                self.fast
                    .history(run_key, event_id.saturating_sub(1), 1)
                    .await?,
            )
            .into_iter()
            .find(|event| event.event_id == event_id));
        }
        self.inner.read_history_event(run_key, event_id).await
    }

    async fn read_attributed_history(
        &self,
        run_key: RunKey,
        after_event_id: i64,
        limit: usize,
    ) -> Result<Vec<AttributedHistoryEvent>> {
        if self.fast.owns_run(run_key) {
            return Ok(attributed(
                self.fast.history(run_key, after_event_id, limit).await?,
            ));
        }
        self.inner
            .read_attributed_history(run_key, after_event_id, limit)
            .await
    }

    async fn read_attributed_history_to_end(
        &self,
        run_key: RunKey,
        after_event_id: i64,
    ) -> Result<Vec<AttributedHistoryEvent>> {
        if self.fast.owns_run(run_key) {
            return Ok(attributed(
                self.fast
                    .history(run_key, after_event_id, usize::MAX)
                    .await?,
            ));
        }
        self.inner
            .read_attributed_history_to_end(run_key, after_event_id)
            .await
    }

    async fn lookup_request_dedupe(
        &self,
        execution: &ExecutionRef,
        request_id: &RequestId,
    ) -> Result<Option<RequestRecord>> {
        self.inner
            .lookup_request_dedupe(execution, request_id)
            .await
    }

    async fn read_transition_audit(&self, run_key: RunKey) -> Result<Vec<TransitionAuditRecord>> {
        if self.fast.owns_run(run_key) {
            // The fast path keeps no transition audit records.
            return Ok(Vec::new());
        }
        self.inner.read_transition_audit(run_key).await
    }

    async fn has_open_pinned_workflows(
        &self,
        _namespace_id: NamespaceId,
        _version: &WorkerDeploymentVersionKey,
    ) -> Result<bool> {
        self.inner
            .has_open_pinned_workflows(_namespace_id, _version)
            .await
    }

    async fn has_deployment_task_queue_pressure(
        &self,
        namespace_id: NamespaceId,
        version: &WorkerDeploymentVersionKey,
        task_queue: &VersionTaskQueue,
        rate_window_start: OffsetDateTime,
    ) -> Result<bool> {
        self.inner
            .has_deployment_task_queue_pressure(
                namespace_id,
                version,
                task_queue,
                rate_window_start,
            )
            .await
    }

    async fn create_workflow_rule(
        &self,
        _namespace_id: NamespaceId,
        _rule: WorkflowRuleRecord,
        _max_rules: usize,
    ) -> Result<WorkflowRuleCreateResult> {
        self.inner
            .create_workflow_rule(_namespace_id, _rule, _max_rules)
            .await
    }

    async fn get_workflow_rule(
        &self,
        _namespace_id: NamespaceId,
        _rule_id: &str,
    ) -> Result<Option<WorkflowRuleRecord>> {
        self.inner.get_workflow_rule(_namespace_id, _rule_id).await
    }

    async fn delete_workflow_rule(
        &self,
        _namespace_id: NamespaceId,
        _rule_id: &str,
    ) -> Result<WorkflowRuleDeleteResult> {
        self.inner
            .delete_workflow_rule(_namespace_id, _rule_id)
            .await
    }

    async fn list_workflow_rules(
        &self,
        _namespace_id: NamespaceId,
    ) -> Result<Vec<WorkflowRuleRecord>> {
        self.inner.list_workflow_rules(_namespace_id).await
    }

    async fn commit_transition(
        &self,
        run_key: RunKey,
        transition: Transition,
        fence: WriteFence,
    ) -> Result<CommitResult> {
        if self.fast.owns_run(run_key) {
            anyhow::bail!("commit_transition is not supported for a fast-path run");
        }
        self.inner
            .commit_transition(run_key, transition, fence)
            .await
    }

    async fn commit_transition_for_bundle(
        &self,
        run_key: RunKey,
        execution_home_bundle: ShardId,
        transition: Transition,
        fence: WriteFence,
    ) -> Result<CommitResult> {
        if self.fast.owns_run(run_key) {
            anyhow::bail!("commit_transition_for_bundle is not supported for a fast-path run");
        }
        self.inner
            .commit_transition_for_bundle(run_key, execution_home_bundle, transition, fence)
            .await
    }

    async fn delete_run_for_bundle(
        &self,
        run_key: RunKey,
        execution_home_bundle: ShardId,
        request: DeleteRunRequest,
        fence: WriteFence,
    ) -> Result<DeleteRunResult> {
        if self.fast.owns_run(run_key) {
            anyhow::bail!("delete_run_for_bundle is not supported for a fast-path run");
        }
        self.inner
            .delete_run_for_bundle(run_key, execution_home_bundle, request, fence)
            .await
    }

    async fn materialize_reset_successor(
        &self,
        base_run_key: RunKey,
        fork_event_id: i64,
        successor_run_id: RunId,
        expected_current: Option<RunKey>,
        fence: WriteFence,
    ) -> Result<()> {
        if self.fast.owns_run(base_run_key) {
            anyhow::bail!("materialize_reset_successor is not supported for a fast-path run");
        }
        self.inner
            .materialize_reset_successor(
                base_run_key,
                fork_event_id,
                successor_run_id,
                expected_current,
                fence,
            )
            .await
    }

    async fn abandon_materialization(&self, run_key: RunKey, fence: WriteFence) -> Result<()> {
        if self.fast.owns_run(run_key) {
            anyhow::bail!("abandon_materialization is not supported for a fast-path run");
        }
        self.inner.abandon_materialization(run_key, fence).await
    }

    async fn purge_run(&self, run_key: RunKey) -> Result<()> {
        if self.fast.owns_run(run_key) {
            anyhow::bail!("purge_run is not supported for a fast-path run");
        }
        self.inner.purge_run(run_key).await
    }

    async fn list_run_bulk_writes(
        &self,
        shard_id: ShardId,
        after: Option<RunKey>,
        limit: usize,
    ) -> Result<Vec<RunBulkWrite>> {
        self.inner
            .list_run_bulk_writes(shard_id, after, limit)
            .await
    }

    async fn list_activity_dispatch_page(
        &self,
        range: &tokeira_storage::ActivityDiscoveryRange,
        cutoff: OffsetDateTime,
        after: Option<tokeira_storage::ActivityDispatchPosition>,
        limit: std::num::NonZeroU32,
    ) -> Result<tokeira_storage::ActivityDispatchPage> {
        self.inner
            .list_activity_dispatch_page(range, cutoff, after, limit)
            .await
    }

    async fn list_activity_dispatch_home_page(
        &self,
        home: ShardId,
        after: Option<tokeira_storage::ActivityHomePosition>,
        limit: std::num::NonZeroU32,
    ) -> Result<tokeira_storage::ActivityHomePage> {
        self.inner
            .list_activity_dispatch_home_page(home, after, limit)
            .await
    }

    async fn list_workflow_dispatch_page(
        &self,
        range: &WorkflowDiscoveryRange,
        after: Option<WorkflowDispatchPosition>,
        limit: std::num::NonZeroU32,
    ) -> Result<WorkflowDispatchPage> {
        self.inner
            .list_workflow_dispatch_page(range, after, limit)
            .await
    }

    async fn list_sticky_workflow_dispatch(
        &self,
        _home: ShardId,
        _after: Option<RunKey>,
        _limit: std::num::NonZeroU32,
    ) -> Result<tokeira_storage::StickyWorkflowDispatchPage> {
        self.inner
            .list_sticky_workflow_dispatch(_home, _after, _limit)
            .await
    }

    async fn list_workflow_dispatch_for_home(
        &self,
        home: ShardId,
        after: Option<RunKey>,
        limit: std::num::NonZeroU32,
    ) -> Result<Vec<RunKey>> {
        self.inner
            .list_workflow_dispatch_for_home(home, after, limit)
            .await
    }

    async fn reconcile_workflow_dispatch_run(
        &self,
        _home: ShardId,
        _run_key: RunKey,
        _fence: WriteFence,
    ) -> Result<()> {
        if self.fast.owns_run(_run_key) {
            anyhow::bail!("reconcile_workflow_dispatch_run is not supported for a fast-path run");
        }
        self.inner
            .reconcile_workflow_dispatch_run(_home, _run_key, _fence)
            .await
    }

    async fn reconcile_activity_dispatch_page(
        &self,
        _home: ShardId,
        _run_key: RunKey,
        _after: Option<tokeira_storage::ActivityRepairCursor>,
        _fence: WriteFence,
    ) -> Result<tokeira_storage::ActivityRepairPage> {
        if self.fast.owns_run(_run_key) {
            anyhow::bail!("reconcile_activity_dispatch_page is not supported for a fast-path run");
        }
        self.inner
            .reconcile_activity_dispatch_page(_home, _run_key, _after, _fence)
            .await
    }

    async fn list_dispatchable_workflow_tasks(
        &self,
        queue: &QueueKey,
        limit: usize,
    ) -> Result<Vec<DispatchableWorkflowTask>> {
        self.inner
            .list_dispatchable_workflow_tasks(queue, limit)
            .await
    }

    async fn list_due_dispatchable_activity_tasks(
        &self,
        queue: &QueueKey,
        now: OffsetDateTime,
        limit: usize,
    ) -> Result<Vec<DispatchableActivityTask>> {
        self.inner
            .list_due_dispatchable_activity_tasks(queue, now, limit)
            .await
    }

    async fn list_all_dispatchable_activity_tasks(
        &self,
        queue: &QueueKey,
        limit: usize,
    ) -> Result<Vec<DispatchableActivityTask>> {
        self.inner
            .list_all_dispatchable_activity_tasks(queue, limit)
            .await
    }

    async fn persist_to_backlog(
        &self,
        entries: Vec<BacklogEntry>,
    ) -> std::result::Result<(), BacklogPersistError> {
        self.inner.persist_to_backlog(entries).await
    }

    async fn drain_backlog(&self, queue: &QueueKey, limit: usize) -> Result<Vec<BacklogEntry>> {
        self.inner.drain_backlog(queue, limit).await
    }

    async fn dispose_workflow_backlog_page(
        &self,
        _after: Option<Uuid>,
    ) -> Result<tokeira_storage::WorkflowBacklogDisposal> {
        self.inner.dispose_workflow_backlog_page(_after).await
    }

    async fn backlog_stats_by_priority(
        &self,
        _queue: &QueueKey,
    ) -> Result<BTreeMap<i16, BacklogBandStats>> {
        self.inner.backlog_stats_by_priority(_queue).await
    }

    async fn list_versioned_backlog_queue_keys(&self) -> Result<Vec<QueueKey>> {
        self.inner.list_versioned_backlog_queue_keys().await
    }

    async fn list_due_timers(&self, now: OffsetDateTime, limit: usize) -> Result<Vec<DueTimer>> {
        self.inner.list_due_timers(now, limit).await
    }

    async fn list_recovery_candidates_for_shard(
        &self,
        shard_id: ShardId,
        cursor: Option<&RecoveryCursor>,
        limit: usize,
    ) -> Result<RecoveryPage> {
        self.inner
            .list_recovery_candidates_for_shard(shard_id, cursor, limit)
            .await
    }

    async fn list_due_dispatchable_activity_tasks_for_shard(
        &self,
        shard_id: ShardId,
        now: OffsetDateTime,
        after: Option<&DueActivityDispatch>,
        limit: usize,
    ) -> Result<Vec<DueActivityDispatch>> {
        self.inner
            .list_due_dispatchable_activity_tasks_for_shard(shard_id, now, after, limit)
            .await
    }

    async fn delete_activity_dispatch_if_matches(
        &self,
        candidate: &ActivityDispatchIdentity,
    ) -> Result<bool> {
        self.inner
            .delete_activity_dispatch_if_matches(candidate)
            .await
    }

    async fn list_due_timers_for_shard(
        &self,
        shard_id: ShardId,
        now: OffsetDateTime,
        after: Option<&DueTimer>,
        limit: usize,
    ) -> Result<Vec<DueTimer>> {
        self.inner
            .list_due_timers_for_shard(shard_id, now, after, limit)
            .await
    }

    async fn delete_due_timer_if_matches(
        &self,
        timer: &DueTimer,
        reason: StaleTimer,
    ) -> Result<bool> {
        self.inner.delete_due_timer_if_matches(timer, reason).await
    }
}

/// The edge's Worker Deployment calls, served by the existing runtime, with
/// the one that would put a fast-path namespace's task queue into a Worker
/// Deployment Version refused.
///
/// Worker versioning is outside the fast path's scope: its queues are not
/// split by version (`backend::QueueId`). A versioned worker's poll registers
/// its version with the task queue before the poll reaches matching (the edge's
/// `PollWorkflowTaskQueue`, `PollActivityTaskQueue` and `PollNexusTaskQueue`),
/// and in v1.31.0 a registered version that becomes current or ramping takes
/// the queue's unversioned tasks for its own pollers. Refusing the registration
/// refuses the poll before anything commits, so no fast-path task queue ever
/// belongs to a version. Every other call reaches the existing registry
/// unchanged: with no version holding a fast-path task queue, none of them
/// changes where a fast-path task goes. A start that names a version is
/// refused by the fast path itself (`backend::refuse_versioned_start`).
#[derive(Clone)]
pub struct RoutedWorkerDeployments {
    existing: Arc<dyn WorkerDeploymentRuntimeApi>,
    fast: Arc<FastPath>,
}

impl std::fmt::Debug for RoutedWorkerDeployments {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RoutedWorkerDeployments")
            .finish_non_exhaustive()
    }
}

impl RoutedWorkerDeployments {
    /// Serve `existing`, refusing version registration in `fast`'s namespaces.
    pub fn new(existing: Arc<dyn WorkerDeploymentRuntimeApi>, fast: Arc<FastPath>) -> Self {
        Self { existing, fast }
    }
}

#[async_trait]
impl WorkerDeploymentRuntimeApi for RoutedWorkerDeployments {
    async fn create_worker_deployment(
        &self,
        req: CreateDeployment,
    ) -> EdgeResult<DeploymentMutationOutcome<DeploymentView>> {
        self.existing.create_worker_deployment(req).await
    }

    async fn describe_worker_deployment(&self, key: DeploymentKey) -> EdgeResult<DeploymentView> {
        self.existing.describe_worker_deployment(key).await
    }

    async fn delete_worker_deployment(&self, req: DeleteDeployment) -> EdgeResult<()> {
        self.existing.delete_worker_deployment(req).await
    }

    async fn list_worker_deployments(&self, req: ListDeployments) -> EdgeResult<DeploymentPage> {
        self.existing.list_worker_deployments(req).await
    }

    async fn create_worker_deployment_version(&self, req: CreateVersion) -> EdgeResult<()> {
        self.existing.create_worker_deployment_version(req).await
    }

    async fn describe_worker_deployment_version(
        &self,
        req: DescribeVersion,
    ) -> EdgeResult<VersionView> {
        self.existing.describe_worker_deployment_version(req).await
    }

    async fn delete_worker_deployment_version(&self, req: DeleteVersion) -> EdgeResult<()> {
        self.existing.delete_worker_deployment_version(req).await
    }

    async fn set_worker_deployment_current_version(
        &self,
        req: SetCurrent,
    ) -> EdgeResult<DeploymentMutationOutcome<SetCurrentOutcome>> {
        self.existing
            .set_worker_deployment_current_version(req)
            .await
    }

    async fn set_worker_deployment_ramping_version(
        &self,
        req: SetRamping,
    ) -> EdgeResult<DeploymentMutationOutcome<SetRampingOutcome>> {
        self.existing
            .set_worker_deployment_ramping_version(req)
            .await
    }

    async fn update_worker_deployment_version_compute_config(
        &self,
        req: UpdateComputeConfig,
    ) -> EdgeResult<()> {
        self.existing
            .update_worker_deployment_version_compute_config(req)
            .await
    }

    async fn validate_worker_deployment_version_compute_config(
        &self,
        req: ValidateComputeConfig,
    ) -> EdgeResult<()> {
        self.existing
            .validate_worker_deployment_version_compute_config(req)
            .await
    }

    async fn update_worker_deployment_version_metadata(
        &self,
        req: UpdateMetadata,
    ) -> EdgeResult<VersionMetadataView> {
        self.existing
            .update_worker_deployment_version_metadata(req)
            .await
    }

    async fn set_worker_deployment_manager(
        &self,
        req: SetManager,
    ) -> EdgeResult<DeploymentMutationOutcome<SetManagerOutcome>> {
        self.existing.set_worker_deployment_manager(req).await
    }

    async fn register_polled_deployment(&self, req: RegisterPolledDeployment) -> EdgeResult<()> {
        if self.fast.owns_namespace(req.namespace_id) {
            return Err(EdgeError::Unimplemented(out_of_scope("worker versioning")));
        }
        self.existing.register_polled_deployment(req).await
    }

    async fn apply_version_drainage(
        &self,
        namespace_id: NamespaceId,
        deployment_name: tokeira_storage::DeploymentName,
        build_id: tokeira_storage::BuildId,
        status: tokeira_storage::VersionDrainageStatus,
    ) -> EdgeResult<()> {
        self.existing
            .apply_version_drainage(namespace_id, deployment_name, build_id, status)
            .await
    }

    async fn task_queue_versioning(
        &self,
        namespace_id: NamespaceId,
        task_queue: String,
    ) -> EdgeResult<Option<TaskQueueVersioningView>> {
        self.existing
            .task_queue_versioning(namespace_id, task_queue)
            .await
    }

    async fn validate_pinned_workflow_version(
        &self,
        namespace_id: NamespaceId,
        task_queue: String,
        deployment_name: String,
        build_id: String,
    ) -> EdgeResult<()> {
        self.existing
            .validate_pinned_workflow_version(namespace_id, task_queue, deployment_name, build_id)
            .await
    }

    async fn reactivate_pinned_version(
        &self,
        namespace_id: NamespaceId,
        deployment_name: String,
        build_id: String,
    ) -> EdgeResult<()> {
        self.existing
            .reactivate_pinned_version(namespace_id, deployment_name, build_id)
            .await
    }
}
