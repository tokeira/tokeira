use std::sync::Arc;

use anyhow::{Result, anyhow};
use async_trait::async_trait;
use tokeira_kernel::{
    CancelRequest, LoadedRun, NexusResolution, ResetRequest, SignalRequest, StartRequest,
    TerminateRequest, WorkflowTaskCompletedRequest,
};
use tokeira_runtime::{
    AdmittedUpdateRequest, CreateDeployment, CreateVersion, DeleteDeployment, DeleteVersion,
    DeleteWorkflowRequest, DeploymentPage, DeploymentRegistry, DeploymentView, DescribeVersion,
    ListDeployments, MultiOperationResult, QueryResult, RegisterPolledDeployment, RegistryError,
    ResetWorkflowResult, SetCurrent, SetCurrentOutcome, SetManager, SetManagerOutcome, SetRamping,
    SetRampingOutcome, SignalWithStartResult, StartWorkflowResult, StartedActivityTask,
    TaskQueueVersioningView, TokeiraRuntime, UpdateActivitiesOptionsRequest, UpdateComputeConfig,
    UpdateLifecycleSnapshot, UpdateMetadata, UpdateTransportResolution, UpdateWaitPolicy,
    ValidateComputeConfig, VersionMetadataView, VersionReactivation, VersionView, WorkflowDeletion,
    resolve_version_selector,
};
use tokeira_storage::{
    BuildId, CommitResult, ConflictToken, DeploymentKey, DeploymentName, DeploymentTaskQueueType,
    RunRepository,
};
use tokeira_types::{
    ActivityTaskToken, ExecutionRef, NamespaceId, Payload, Payloads, QueueKey, RequestContext,
    RunKey, TaskKind, TaskQueueName, WorkerIdentity,
};

use super::nexus_completion::RemoteNexusCompletions;
use crate::{
    errors::{EdgeError, EdgeResult},
    workflow_service::{
        DeploymentMutationOutcome, WorkerDeploymentRuntimeApi, WorkflowMutationOutcome,
        WorkflowRuntimeApi,
    },
};

#[cfg(test)]
#[path = "deployment_outage_tests.rs"]
mod deployment_outage_tests;
#[cfg(test)]
#[path = "released_query_tests.rs"]
mod released_query_tests;

#[derive(Clone, Debug)]
pub struct RuntimeAdapter<R> {
    runtime: Arc<TokeiraRuntime<R>>,
    /// Who to ask about a completion of a caller elsewhere; only a node of a fleet
    /// has somebody.
    owners: Option<Arc<RemoteNexusCompletions>>,
    #[cfg(test)]
    pub(crate) completion_barrier: Option<(Arc<tokio::sync::Notify>, Arc<tokio::sync::Notify>)>,
    #[cfg(test)]
    pub(crate) completion_now: Option<time::OffsetDateTime>,
}

impl<R> RuntimeAdapter<R> {
    pub fn new(runtime: Arc<TokeiraRuntime<R>>) -> Self {
        Self {
            runtime,
            owners: None,
            #[cfg(test)]
            completion_barrier: None,
            #[cfg(test)]
            completion_now: None,
        }
    }

    /// Ask `owners` about a Nexus completion whose caller is on another node.
    pub fn with_nexus_completions(mut self, owners: RemoteNexusCompletions) -> Self {
        self.owners = Some(Arc::new(owners));
        self
    }

    fn worker_deployment_registry(&self) -> EdgeResult<DeploymentRegistry>
    where
        R: RunRepository + 'static,
    {
        self.runtime.deployment_registry().ok_or_else(|| {
            EdgeError::FailedPrecondition(
                "worker deployment registry is not configured for this runtime".to_string(),
            )
        })
    }

    /// Have the tasks that already wait, here and on every other node, go to the
    /// versions that the namespace's new routing gives them, for polls that already
    /// wait there. Each task follows its own route: setting a current version
    /// leaves a concurrent ramp its share, and clearing one brings tasks back to
    /// unversioned workers.
    ///
    /// The change is stored by now, so its caller doesn't wait for this.
    fn follow_new_routing(&self, namespace_id: NamespaceId)
    where
        R: RunRepository + 'static,
    {
        let runtime = self.runtime.clone();
        let shutdown = runtime.shutdown_handle();
        let cancel = shutdown.cancellation_token();
        let _task = shutdown.spawn(async move {
            let here = async {
                if let Err(error) = runtime.follow_new_routing(namespace_id).await {
                    // The stored routing decides in any case. A later poll or
                    // discovery takes the tasks to their versions.
                    tracing::warn!(?error, ?namespace_id, "failed to reroute waiting tasks");
                }
            };
            let elsewhere = async {
                if let Some(registry) = runtime.deployment_registry() {
                    registry.announce_routing(namespace_id).await;
                }
            };
            tokio::select! {
                biased;
                () = cancel.cancelled() => {}
                _ = async { tokio::join!(here, elsewhere) } => {}
            }
        });
    }
}

async fn reroute_waiting_tasks<R>(runtime: &TokeiraRuntime<R>, queue: &QueueKey)
where
    R: RunRepository + 'static,
{
    let rerouted = match queue.task_kind {
        TaskKind::Workflow => runtime.reroute_waiting_workflow_tasks(queue).await,
        TaskKind::Activity => runtime.reroute_waiting_activities(queue).await,
    };
    if let Err(error) = rerouted {
        // Poll admission remains available: the durable run/dispatch
        // state survives and a later poll or recovery sweep retries
        // this derived-coordinate reconciliation.
        tracing::warn!(?error, ?queue, "failed to reroute waiting tasks");
    }
}

#[async_trait]
impl<R> WorkflowRuntimeApi for RuntimeAdapter<R>
where
    R: RunRepository + 'static,
{
    fn request_schedule_refresh(
        &self,
        store: &Arc<tokeira_runtime::ScheduleStore>,
        snapshot: &tokeira_runtime::ScheduleEntry,
    ) {
        store.request_refresh(&self.runtime, snapshot);
    }

    async fn create_schedule(
        &self,
        store: &Arc<tokeira_runtime::ScheduleStore>,
        entry: tokeira_runtime::ScheduleEntry,
        patch: Option<tokeira_runtime::SchedulePatch>,
        request_id: &str,
    ) -> Result<Vec<u8>, tokeira_runtime::ScheduleError> {
        store
            .submit_create(&self.runtime, entry, patch, request_id)
            .await
    }

    async fn submit_schedule_change(
        &self,
        store: &Arc<tokeira_runtime::ScheduleStore>,
        namespace_id: NamespaceId,
        schedule_id: &tokeira_runtime::ScheduleId,
        change: tokeira_runtime::ScheduleChange,
        request_id: &str,
    ) -> Result<(), tokeira_runtime::ScheduleError> {
        store
            .submit_change(&self.runtime, namespace_id, schedule_id, change, request_id)
            .await
    }

    async fn start_workflow(&self, req: StartRequest) -> Result<WorkflowMutationOutcome> {
        let result = self.runtime.start_workflow(req).await?;
        commit_result_to_outcome(result)
    }

    async fn start_workflow_with_policy(&self, req: StartRequest) -> Result<StartWorkflowResult> {
        self.runtime.start_workflow_with_policy(req).await
    }

    async fn start_workflow_with_policy_and_callback_limit(
        &self,
        req: StartRequest,
        completion_callback_limit: usize,
    ) -> Result<StartWorkflowResult> {
        self.runtime
            .start_workflow_with_policy_and_callback_limit(req, completion_callback_limit)
            .await
    }

    async fn start_workflow_refusing_new_run(
        &self,
        req: StartRequest,
        completion_callback_limit: usize,
        own_refusal: Option<String>,
    ) -> Result<StartWorkflowResult> {
        self.runtime
            .start_workflow_with_policy_refusing_new_run(
                req,
                completion_callback_limit,
                own_refusal,
            )
            .await
    }

    async fn signal_with_start_workflow(
        &self,
        req: tokeira_kernel::SignalWithStartRequest,
    ) -> Result<SignalWithStartResult> {
        self.runtime
            .signal_with_start_workflow_for_client(req)
            .await
    }

    async fn signal_with_start_for_system(
        &self,
        req: tokeira_kernel::SignalWithStartRequest,
        delivery: tokeira_runtime::SystemNexusDelivery,
    ) -> Result<SignalWithStartResult> {
        self.runtime
            .signal_with_start_for_system(req, delivery)
            .await
    }

    fn callback_waits_for_upgrade(&self, run_key: RunKey, index: usize) -> bool {
        self.runtime
            .completion_callback_tracking()
            .waits_for_upgrade(run_key, index)
    }

    fn upgrade_unfinished(&self) -> bool {
        self.runtime
            .completion_callback_tracking()
            .upgrade_unfinished()
    }

    async fn signal_workflow(
        &self,
        run_key: tokeira_types::RunKey,
        req: SignalRequest,
    ) -> Result<WorkflowMutationOutcome> {
        // Admission before reads: the claim is a pure in-memory check, so a
        // signal to a lane or run at its bound is refused having read nothing
        // past the run-key resolution its caller already made. An early return
        // below drops the claim, which gives it back.
        let reservation = self.runtime.reserve_submit(run_key)?;
        let execution = execution_for_run(self.runtime.as_ref(), run_key).await?;
        let result = self
            .runtime
            .signal_workflow_reserved(execution, req, reservation)
            .await?;
        commit_result_to_outcome(result)
    }

    async fn reset_sticky_task_queue(&self, run_key: tokeira_types::RunKey) -> Result<()> {
        let execution = execution_for_run(self.runtime.as_ref(), run_key).await?;
        self.runtime.reset_sticky_task_queue(execution).await?;
        Ok(())
    }

    async fn poll_workflow_task(
        &self,
        queue: tokeira_types::QueueKey,
        worker_identity: tokeira_types::WorkerIdentity,
        timeout: std::time::Duration,
    ) -> Result<Option<tokeira_runtime::StartedWorkflowTask>> {
        self.runtime
            .poll_workflow_task(queue, worker_identity, timeout)
            .await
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
        self.runtime
            .fail_workflow_task(
                token,
                failure_cause,
                failure_details,
                worker_identity,
                request,
                now,
            )
            .await?;
        Ok(())
    }

    async fn poll_workflow_activation(
        &self,
        queue: tokeira_types::QueueKey,
        normal_queue: Option<tokeira_types::QueueKey>,
        worker_identity: tokeira_types::WorkerIdentity,
        timeout: std::time::Duration,
    ) -> Result<Option<tokeira_runtime::WorkflowActivation>> {
        self.runtime
            .poll_workflow_activation(queue, normal_queue, worker_identity, timeout)
            .await
    }

    async fn poll_workflow_activation_with_kind(
        &self,
        queue: tokeira_types::QueueKey,
        normal_queue: Option<tokeira_types::QueueKey>,
        is_sticky: bool,
        worker_identity: tokeira_types::WorkerIdentity,
        timeout: std::time::Duration,
    ) -> Result<Option<tokeira_runtime::WorkflowActivation>> {
        self.runtime
            .poll_workflow_activation_with_kind(
                queue,
                normal_queue,
                is_sticky,
                worker_identity,
                timeout,
            )
            .await
    }

    async fn poll_workflow_activation_within<'a>(
        &'a self,
        queue: tokeira_types::QueueKey,
        normal_queue: Option<tokeira_types::QueueKey>,
        is_sticky: bool,
        worker_identity: tokeira_types::WorkerIdentity,
        timeout: std::time::Duration,
        caller_deadline: Option<tokio::time::Instant>,
        rewait: &'a (dyn Fn() -> std::time::Duration + Send + Sync),
        moved: std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + 'a>>,
    ) -> Result<Option<tokeira_runtime::WorkflowActivation>> {
        self.runtime
            .poll_workflow_activation_within(
                queue,
                normal_queue,
                is_sticky,
                worker_identity,
                timeout,
                caller_deadline,
                rewait,
                moved,
            )
            .await
    }

    async fn workflow_poller_scaling_decision(
        &self,
        queue: &tokeira_types::QueueKey,
        normal_queue: Option<&tokeira_types::QueueKey>,
        matched: &tokeira_runtime::PollMatch,
        poll_started: tokio::time::Instant,
        recent_pollers: usize,
        sticky: bool,
    ) -> Option<i32> {
        self.runtime
            .workflow_poller_scaling_decision(
                queue,
                normal_queue,
                matched,
                poll_started,
                recent_pollers,
                sticky,
            )
            .await
    }

    async fn workflow_poll_cancelled(
        &self,
        queue: &tokeira_types::QueueKey,
        worker: &WorkerIdentity,
    ) -> bool {
        self.runtime.broker().is_worker_denied(queue, worker).await
    }

    async fn preflight_workflow_task_completion(
        &self,
        req: &WorkflowTaskCompletedRequest,
        deployment: tokeira_runtime::CompletionDeployment,
    ) -> Result<()> {
        self.runtime
            .preflight_workflow_task_completion(req, deployment)
            .await
    }

    async fn reject_paginated_workflow_task(
        &self,
        req: WorkflowTaskCompletedRequest,
        namespace: &str,
        deployment: tokeira_runtime::CompletionDeployment,
    ) -> Result<std::convert::Infallible> {
        self.runtime
            .reject_paginated_workflow_task(req, namespace, deployment)
            .await
    }

    async fn complete_workflow_task(
        &self,
        req: WorkflowTaskCompletedRequest,
    ) -> Result<WorkflowMutationOutcome> {
        let deployment = if req.deployment_version.is_some() {
            tokeira_runtime::CompletionDeployment::VersionedOptions
        } else {
            tokeira_runtime::CompletionDeployment::None
        };
        self.complete_workflow_task_with_deployment(req, deployment)
            .await
    }

    async fn complete_workflow_task_with_deployment(
        &self,
        req: WorkflowTaskCompletedRequest,
        deployment: tokeira_runtime::CompletionDeployment,
    ) -> Result<WorkflowMutationOutcome> {
        self.complete_workflow_task_with_validation(req, deployment, None, Default::default())
            .await
    }

    async fn complete_workflow_task_with_validation(
        &self,
        req: WorkflowTaskCompletedRequest,
        deployment: tokeira_runtime::CompletionDeployment,
        successor_error: Option<tokeira_runtime::ContinueAsNewError>,
        answers: tokeira_runtime::QueryAnswers,
    ) -> Result<WorkflowMutationOutcome> {
        #[cfg(test)]
        let req = WorkflowTaskCompletedRequest {
            now: self.completion_now.unwrap_or(req.now),
            ..req
        };
        let started_event_id = req.token.started_event_id;
        let completed = self
            .runtime
            .complete_workflow_task_with_validation(req, deployment, successor_error, answers)
            .await?;
        let result = completed.commit;
        let details = match &result {
            CommitResult::Applied { new_state } => Some(Box::new(
                crate::workflow_service::WorkflowCompletionDetails {
                    workflow_task: completed.workflow_task,
                    activity_tasks: completed.activity_tasks,
                    reset_history_event_id: if new_state.previous_started_event_id
                        < started_event_id
                    {
                        new_state.previous_started_event_id
                    } else {
                        0
                    },
                },
            )),
            _ => None,
        };
        let mut outcome = commit_result_to_outcome(result)?;
        outcome.completion = details;
        #[cfg(test)]
        if let Some((committed, release)) = &self.completion_barrier {
            committed.notify_one();
            release.notified().await;
        }
        Ok(outcome)
    }

    async fn poll_activity_task(
        &self,
        queue: tokeira_types::QueueKey,
        worker_identity: tokeira_types::WorkerIdentity,
        timeout: std::time::Duration,
    ) -> Result<Option<StartedActivityTask>> {
        self.runtime
            .poll_activity_task(queue, worker_identity, timeout)
            .await
    }

    async fn poll_activity_task_within(
        &self,
        queue: tokeira_types::QueueKey,
        waits_unversioned: bool,
        worker_identity: tokeira_types::WorkerIdentity,
        timeout: std::time::Duration,
        caller_deadline: Option<tokio::time::Instant>,
        rewait: &(dyn Fn() -> std::time::Duration + Send + Sync),
    ) -> Result<Option<StartedActivityTask>> {
        self.runtime
            .poll_activity_task_within(
                queue,
                waits_unversioned,
                worker_identity,
                timeout,
                caller_deadline,
                rewait,
            )
            .await
    }

    async fn poll_activity_task_until_woken<'a>(
        &'a self,
        queue: tokeira_types::QueueKey,
        waits_unversioned: bool,
        worker_identity: tokeira_types::WorkerIdentity,
        timeout: std::time::Duration,
        caller_deadline: Option<tokio::time::Instant>,
        rewait: &'a (dyn Fn() -> std::time::Duration + Send + Sync),
        wake: std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + 'a>>,
    ) -> Result<Option<StartedActivityTask>> {
        self.runtime
            .poll_activity_task_until_woken(
                queue,
                waits_unversioned,
                worker_identity,
                timeout,
                caller_deadline,
                rewait,
                wake,
            )
            .await
    }

    async fn poll_activity_task_offer(
        &self,
        queue: tokeira_types::QueueKey,
        worker_identity: tokeira_types::WorkerIdentity,
        timeout: std::time::Duration,
    ) -> Result<Option<tokeira_runtime::ActivityTaskOffer>> {
        self.runtime
            .poll_activity_task_offer(queue, worker_identity, timeout)
            .await
    }

    async fn start_activity_task_offer(
        &self,
        offer: tokeira_runtime::ActivityTaskOffer,
        worker_identity: tokeira_types::WorkerIdentity,
    ) -> Result<Option<StartedActivityTask>> {
        self.runtime
            .start_activity_task_offer(offer, worker_identity)
            .await
    }

    async fn republish_activity_offer(&self, offer: tokeira_runtime::ActivityTaskOffer) {
        self.runtime.republish_activity_offer(offer).await;
    }

    async fn activity_poller_scaling_decision(
        &self,
        queue: &tokeira_types::QueueKey,
        matched: &tokeira_runtime::PollMatch,
        poll_started: tokio::time::Instant,
        recent_pollers: usize,
    ) -> Option<i32> {
        self.runtime
            .activity_poller_scaling_decision(queue, matched, poll_started, recent_pollers)
            .await
    }

    async fn observe_worker_rate_limit(&self, queue: &QueueKey) {
        self.runtime
            .activity_broker()
            .observe_worker_rate_limit(queue)
            .await;
    }

    async fn task_queue_backlog_stats(
        &self,
        queue: &tokeira_types::QueueKey,
    ) -> tokeira_runtime::BrokerBacklogStats {
        match queue.task_kind {
            tokeira_types::TaskKind::Activity => {
                self.runtime.activity_broker().backlog_stats(queue).await
            }
            tokeira_types::TaskKind::Workflow => self.runtime.broker().backlog_stats(queue).await,
        }
    }

    async fn task_queue_backlog_stats_by_priority(
        &self,
        queue: &tokeira_types::QueueKey,
    ) -> tokeira_runtime::PriorityBacklogStats {
        self.runtime
            .task_queue_backlog_stats_by_priority(queue)
            .await
    }

    async fn task_queue_stats_by_version(
        &self,
        queue: &QueueKey,
        report_stats: bool,
    ) -> EdgeResult<tokeira_runtime::TaskQueueVersionStats> {
        self.runtime
            .task_queue_stats_by_version(queue, report_stats)
            .await
            .map_err(registry_error_to_edge)
    }

    async fn nexus_queue_stats_by_version(
        &self,
        namespace_id: NamespaceId,
        task_queue: &TaskQueueName,
        report_stats: bool,
    ) -> EdgeResult<tokeira_runtime::TaskQueueVersionStats> {
        self.runtime
            .nexus_queue_stats_by_version(namespace_id, task_queue, report_stats)
            .await
            .map_err(registry_error_to_edge)
    }

    async fn sticky_task_queue_backlog_stats_by_priority(
        &self,
        queue: &tokeira_types::QueueKey,
    ) -> tokeira_runtime::PriorityBacklogStats {
        self.runtime
            .sticky_task_queue_backlog_stats_by_priority(queue)
            .await
    }

    async fn reroute_waiting_tasks(&self, queue: &tokeira_types::QueueKey) {
        reroute_waiting_tasks(&self.runtime, queue).await;
    }

    async fn cancel_outstanding_worker_polls(
        &self,
        namespace_id: NamespaceId,
        task_queue: TaskQueueName,
        worker: WorkerIdentity,
        task_classes: &[tokeira_types::WorkerTaskClass],
    ) -> bool {
        self.runtime
            .cancel_outstanding_worker_polls(namespace_id, task_queue, worker, task_classes)
            .await
    }

    async fn complete_activity_task(
        &self,
        token: ActivityTaskToken,
        result: Payloads,
        worker_identity: Option<tokeira_types::WorkerIdentity>,
        request: RequestContext,
    ) -> Result<WorkflowMutationOutcome> {
        let commit = self
            .runtime
            .complete_activity_task(token, result, worker_identity, request)
            .await?;
        commit_result_to_outcome(commit)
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
        self.runtime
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

    async fn cancel_activity_task(
        &self,
        token: ActivityTaskToken,
        details: Option<Payloads>,
        worker_identity: Option<tokeira_types::WorkerIdentity>,
        request: RequestContext,
    ) -> Result<WorkflowMutationOutcome> {
        let result = self
            .runtime
            .cancel_activity_task(token, details, worker_identity, request)
            .await?;
        commit_result_to_outcome(result)
    }

    async fn record_activity_heartbeat(
        &self,
        token: ActivityTaskToken,
        details: Option<Payloads>,
        identity: Option<tokeira_types::WorkerIdentity>,
    ) -> Result<tokeira_runtime::ActivityHeartbeatOutcome> {
        self.runtime
            .record_activity_heartbeat(token, details, identity)
            .await
    }

    async fn pause_activities(
        &self,
        run_key: RunKey,
        req: tokeira_kernel::PauseActivityRequest,
    ) -> Result<WorkflowMutationOutcome> {
        let result = self.runtime.pause_activities(run_key, req).await?;
        commit_result_to_outcome(result)
    }

    async fn unpause_activities(
        &self,
        run_key: RunKey,
        req: tokeira_runtime::UnpauseActivitiesRequest,
    ) -> Result<WorkflowMutationOutcome> {
        let result = self.runtime.unpause_activities(run_key, req).await?;
        commit_result_to_outcome(result)
    }

    async fn reset_activities(
        &self,
        run_key: RunKey,
        req: tokeira_runtime::ResetActivitiesRequest,
    ) -> Result<WorkflowMutationOutcome> {
        let result = self.runtime.reset_activities(run_key, req).await?;
        commit_result_to_outcome(result)
    }

    async fn complete_activity_task_by_id(
        &self,
        run_key: RunKey,
        activity_id: &str,
        result: Payloads,
        identity: Option<tokeira_types::WorkerIdentity>,
        request: RequestContext,
    ) -> Result<WorkflowMutationOutcome> {
        let commit = self
            .runtime
            .complete_activity_task_by_id(run_key, activity_id, result, identity, request)
            .await?;
        commit_result_to_outcome(commit)
    }

    async fn fail_activity_task_by_id(
        &self,
        run_key: RunKey,
        activity_id: &str,
        failure: Payload,
        failure_classification: tokeira_runtime::retry::ActivityFailure,
        last_heartbeat_details: Option<Payloads>,
        identity: Option<tokeira_types::WorkerIdentity>,
        request: RequestContext,
    ) -> Result<()> {
        self.runtime
            .fail_activity_task_by_id(
                run_key,
                activity_id,
                failure,
                failure_classification,
                last_heartbeat_details,
                identity,
                request,
            )
            .await
    }

    async fn cancel_activity_task_by_id(
        &self,
        run_key: RunKey,
        activity_id: &str,
        details: Option<Payloads>,
        identity: Option<tokeira_types::WorkerIdentity>,
        request: RequestContext,
    ) -> Result<WorkflowMutationOutcome> {
        let commit = self
            .runtime
            .cancel_activity_task_by_id(run_key, activity_id, details, identity, request)
            .await?;
        commit_result_to_outcome(commit)
    }

    async fn record_activity_heartbeat_by_id(
        &self,
        run_key: RunKey,
        activity_id: &str,
        details: Option<Payloads>,
        identity: Option<tokeira_types::WorkerIdentity>,
    ) -> Result<tokeira_runtime::ActivityHeartbeatOutcome> {
        self.runtime
            .record_activity_heartbeat_by_id(run_key, activity_id, details, identity)
            .await
    }

    async fn update_activity_options(
        &self,
        run_key: RunKey,
        req: UpdateActivitiesOptionsRequest,
    ) -> Result<(
        WorkflowMutationOutcome,
        Option<tokeira_kernel::ActivityOriginalOptions>,
    )> {
        let (result, restored) = self.runtime.update_activity_options(run_key, req).await?;
        Ok((commit_result_to_outcome(result)?, restored))
    }

    async fn terminate_workflow(
        &self,
        run_key: tokeira_types::RunKey,
        req: TerminateRequest,
    ) -> Result<WorkflowMutationOutcome> {
        let execution = execution_for_run(self.runtime.as_ref(), run_key).await?;
        let result = self.runtime.terminate_workflow(execution, req).await?;
        commit_result_to_outcome(result)
    }

    async fn delete_workflow(
        &self,
        run_key: RunKey,
        request: DeleteWorkflowRequest,
    ) -> Result<WorkflowDeletion> {
        self.runtime.delete_workflow(run_key, request).await
    }

    async fn delete_current_workflow(
        &self,
        run_key: RunKey,
        request: DeleteWorkflowRequest,
    ) -> Result<WorkflowDeletion> {
        self.runtime
            .delete_workflow_target(run_key, request, true)
            .await
    }

    async fn update_workflow_execution_options(
        &self,
        run_key: tokeira_types::RunKey,
        versioning_override: tokeira_kernel::VersioningOverrideChange,
        priority: tokeira_kernel::FieldChange<tokeira_kernel::PriorityPatch>,
        request: tokeira_types::RequestContext,
        implied_pin: Option<tokeira_runtime::ImpliedPin>,
        reactivation: VersionReactivation,
    ) -> Result<WorkflowMutationOutcome> {
        let execution = execution_for_run(self.runtime.as_ref(), run_key).await?;
        let result = self
            .runtime
            .update_workflow_execution_options(
                execution,
                versioning_override,
                priority,
                request,
                implied_pin,
                reactivation,
            )
            .await?;
        commit_result_to_outcome(result)
    }

    async fn cancel_workflow(
        &self,
        run_key: tokeira_types::RunKey,
        req: CancelRequest,
    ) -> Result<WorkflowMutationOutcome> {
        let execution = execution_for_run(self.runtime.as_ref(), run_key).await?;
        let result = self.runtime.cancel_workflow(execution, req).await?;
        commit_result_to_outcome(result)
    }

    async fn pause_workflow(
        &self,
        run_key: tokeira_types::RunKey,
        req: tokeira_kernel::PauseWorkflowRequest,
    ) -> Result<WorkflowMutationOutcome> {
        let execution = execution_for_run(self.runtime.as_ref(), run_key).await?;
        let result = self.runtime.pause_workflow(execution, req).await?;
        commit_result_to_outcome(result)
    }

    async fn unpause_workflow(
        &self,
        run_key: tokeira_types::RunKey,
        req: tokeira_kernel::UnpauseWorkflowRequest,
    ) -> Result<WorkflowMutationOutcome> {
        let execution = execution_for_run(self.runtime.as_ref(), run_key).await?;
        let result = self.runtime.unpause_workflow(execution, req).await?;
        commit_result_to_outcome(result)
    }

    async fn reset_workflow(
        &self,
        execution: ExecutionRef,
        req: ResetRequest,
    ) -> Result<ResetWorkflowResult> {
        self.runtime.reset_workflow(execution, req).await
    }

    async fn query_workflow(
        &self,
        execution: ExecutionRef,
        query_type: String,
        query_args: Payloads,
        reject_condition: tokeira_proto::enums::QueryRejectCondition,
        timeout: std::time::Duration,
    ) -> Result<QueryResult> {
        let timeout: time::Duration =
            time::Duration::try_from(timeout).map_err(|_| anyhow!("invalid timeout"))?;
        self.runtime
            .query_workflow_with_condition(
                execution,
                query_type,
                query_args,
                reject_condition,
                timeout,
            )
            .await
    }

    async fn update_workflow(
        &self,
        execution: ExecutionRef,
        update: AdmittedUpdateRequest,
        request: RequestContext,
        timeout: std::time::Duration,
        wait_policy: UpdateWaitPolicy,
        request_bytes: u64,
        callbacks_without_request_id: bool,
    ) -> Result<UpdateLifecycleSnapshot> {
        let timeout: time::Duration =
            time::Duration::try_from(timeout).map_err(|_| anyhow!("invalid timeout"))?;
        self.runtime
            .update_workflow(
                execution,
                update,
                request,
                timeout,
                wait_policy,
                request_bytes,
                callbacks_without_request_id,
            )
            .await
    }

    async fn execute_multi_operation(
        &self,
        start: StartRequest,
        update: AdmittedUpdateRequest,
        request: RequestContext,
        timeout: std::time::Duration,
        wait_policy: UpdateWaitPolicy,
        update_request_bytes: u64,
        callbacks_without_request_id: bool,
        refusals: tokeira_runtime::NewRunRefusals,
    ) -> Result<MultiOperationResult> {
        let timeout: time::Duration =
            time::Duration::try_from(timeout).map_err(|_| anyhow!("invalid timeout"))?;
        self.runtime
            .execute_multi_operation_refusing_new_run(
                start,
                update,
                request,
                timeout,
                wait_policy,
                update_request_bytes,
                callbacks_without_request_id,
                refusals,
            )
            .await
    }

    async fn poll_workflow_update(
        &self,
        execution: ExecutionRef,
        update_id: String,
        wait_policy: UpdateWaitPolicy,
        timeout: std::time::Duration,
    ) -> Result<UpdateLifecycleSnapshot> {
        let timeout: time::Duration =
            time::Duration::try_from(timeout).map_err(|_| anyhow!("invalid timeout"))?;
        self.runtime
            .poll_workflow_update(execution, update_id, wait_policy, timeout)
            .await
    }

    async fn started_update_transports(
        &self,
        token: &tokeira_types::WorkflowTaskToken,
    ) -> Result<Vec<AdmittedUpdateRequest>> {
        Ok(self.runtime.update_registry().take_task_updates(token))
    }

    async fn pending_update_transports(
        &self,
        run_key: tokeira_types::RunKey,
        include_sent: bool,
    ) -> Result<Vec<AdmittedUpdateRequest>> {
        Ok(self
            .runtime
            .pending_update_transports(run_key, include_sent))
    }

    async fn resolve_update_transport(
        &self,
        run_key: tokeira_types::RunKey,
        update_id: String,
        resolution: UpdateTransportResolution,
    ) -> Result<bool> {
        Ok(self
            .runtime
            .resolve_update_transport(run_key, &update_id, resolution))
    }

    async fn peek_update_info(
        &self,
        run_key: tokeira_types::RunKey,
        update_id: String,
    ) -> Result<Option<AdmittedUpdateRequest>> {
        Ok(self
            .runtime
            .update_registry()
            .peek_update_info(run_key, &update_id))
    }

    async fn resolve_nexus_worker_result(
        &self,
        authority: tokeira_runtime::NexusDeliveryAuthority,
        result: tokeira_runtime::NexusWorkerResult,
    ) -> Result<bool> {
        self.runtime
            .resolve_nexus_worker_result(authority, result)
            .await
    }

    async fn resolve_nexus_operation(
        &self,
        run_key: tokeira_types::RunKey,
        operation_id: String,
        scheduled_event_id: i64,
        expected_attempt: Option<u32>,
        resolution: NexusResolution,
    ) -> Result<bool> {
        self.runtime
            .resolve_nexus_operation(
                run_key,
                operation_id,
                scheduled_event_id,
                expected_attempt,
                resolution,
            )
            .await
    }

    async fn complete_at_owner(
        &self,
        home: tokeira_types::ShardId,
        completion: tokeira_proto::internal::runtime::CompleteNexusOperationRequest,
    ) -> Option<crate::CallbackResponse> {
        self.owners.as_ref()?.complete(home, completion).await
    }

    async fn record_nexus_cancellation_attempt(
        &self,
        run_key: tokeira_types::RunKey,
        operation_id: String,
        scheduled_event_id: i64,
        requested_event_id: i64,
        expected_attempt: u32,
        outcome: tokeira_kernel::NexusCancellationAttemptOutcome,
    ) -> Result<bool> {
        self.runtime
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

#[async_trait]
impl<R> WorkerDeploymentRuntimeApi for RuntimeAdapter<R>
where
    R: RunRepository + 'static,
{
    async fn create_worker_deployment(
        &self,
        req: CreateDeployment,
    ) -> EdgeResult<DeploymentMutationOutcome<DeploymentView>> {
        let registry = self.worker_deployment_registry()?;
        // Capture the name before `req` is consumed: an explicit create collision must
        // name the deployment in the error, matching v1.32.0
        // `ErrWorkerDeploymentAlreadyExists = "Worker Deployment with name %q already exists"`
        // (`service/worker/workerdeployment/util.go:107 @ v1.32.0`).
        let deployment_name = req.deployment_name.0.clone();
        let view = registry.create_deployment(req).await.map_err(|error| match error {
            RegistryError::AlreadyExists => EdgeError::AlreadyExists(format!(
                "Worker Deployment with name {deployment_name:?} already exists"
            )),
            RegistryError::AlreadyExistsAutoCreated => EdgeError::AlreadyExists(format!(
                "Worker Deployment with name {deployment_name:?} already exists (auto-created from worker polls)"
            )),
            other => deployment_call_error(&deployment_name, other),
        })?;
        Ok(deployment_mutation_outcome(view.conflict_token, view))
    }

    async fn describe_worker_deployment(&self, key: DeploymentKey) -> EdgeResult<DeploymentView> {
        let deployment_name = key.deployment_name.0.clone();
        self.worker_deployment_registry()?
            .describe_deployment(key)
            .await
            .map_err(|error| deployment_call_error(&deployment_name, error))
    }

    async fn worker_deployment_exists(&self, key: DeploymentKey) -> EdgeResult<bool> {
        self.worker_deployment_registry()?
            .deployment_exists(&key)
            .await
            // The caller can retry it, like the visibility reads of the same
            // describe.
            .map_err(|error| EdgeError::failed_read(error, "worker deployment read failed"))
    }

    async fn delete_worker_deployment(&self, req: DeleteDeployment) -> EdgeResult<()> {
        let deployment_name = req.deployment_name.0.clone();
        self.worker_deployment_registry()?
            .delete_deployment(req)
            .await
            .map_err(|error| deployment_call_error(&deployment_name, error))
    }

    async fn list_worker_deployments(&self, req: ListDeployments) -> EdgeResult<DeploymentPage> {
        self.worker_deployment_registry()?
            .list_deployments(req)
            .await
            // A listing names no deployment, and v1.32.0 leaves the name in the text empty
            // (service/worker/workerdeployment/client.go:721 @ v1.32.0).
            .map_err(|error| deployment_call_error("", error))
    }

    async fn create_worker_deployment_version(&self, req: CreateVersion) -> EdgeResult<()> {
        let deployment_name = req.deployment_name.0.clone();
        self.worker_deployment_registry()?
            .create_version(req)
            .await
            .map_err(|error| deployment_call_error(&deployment_name, error))
    }

    async fn describe_worker_deployment_version(
        &self,
        req: DescribeVersion,
    ) -> EdgeResult<VersionView> {
        let report_stats = req.report_task_queue_stats;
        let namespace_id = req.namespace_id;
        let deployment_name =
            named_deployment(&req.deployment_name, req.build_id.as_ref(), &req.version);
        let mut view = self
            .worker_deployment_registry()?
            .describe_version(req)
            .await
            .map_err(|error| deployment_call_error(&deployment_name, error))?;
        if report_stats {
            self.runtime
                .populate_version_stats(namespace_id, &mut view)
                .await
                .map_err(|error| deployment_call_error(&deployment_name, error))?;
        }
        Ok(view)
    }

    async fn delete_worker_deployment_version(&self, req: DeleteVersion) -> EdgeResult<()> {
        let namespace_id = req.namespace_id;
        let deployment_name =
            named_deployment(&req.deployment_name, req.build_id.as_ref(), &req.version);
        self.worker_deployment_registry()?
            .delete_version(req)
            .await
            .map_err(|error| deployment_call_error(&deployment_name, error))?;
        // A pinned run's activity leaves a version that is gone for the queue's own
        // routing (service/matching/task_queue_partition_manager.go:2156-2209 and
        // service/matching/matching_engine.go:2291-2303 @ v1.32.0).
        self.follow_new_routing(namespace_id);
        Ok(())
    }

    async fn set_worker_deployment_current_version(
        &self,
        req: SetCurrent,
    ) -> EdgeResult<DeploymentMutationOutcome<SetCurrentOutcome>> {
        let deployment_name = req.deployment_name.0.clone();
        let view = self
            .worker_deployment_registry()?
            .set_current_version(req)
            .await
            .map_err(|error| deployment_call_error(&deployment_name, error))?;
        self.follow_new_routing(view.deployment.namespace_id);
        Ok(deployment_mutation_outcome(view.conflict_token, view))
    }

    async fn set_worker_deployment_ramping_version(
        &self,
        req: SetRamping,
    ) -> EdgeResult<DeploymentMutationOutcome<SetRampingOutcome>> {
        let deployment_name = req.deployment_name.0.clone();
        let view = self
            .worker_deployment_registry()?
            .set_ramping_version(req)
            .await
            .map_err(|error| deployment_call_error(&deployment_name, error))?;
        self.follow_new_routing(view.deployment.namespace_id);
        Ok(deployment_mutation_outcome(view.conflict_token, view))
    }

    async fn update_worker_deployment_version_compute_config(
        &self,
        req: UpdateComputeConfig,
    ) -> EdgeResult<()> {
        let deployment_name = req.deployment_name.0.clone();
        self.worker_deployment_registry()?
            .update_compute_config(req)
            .await
            .map_err(|error| deployment_call_error(&deployment_name, error))
    }

    async fn validate_worker_deployment_version_compute_config(
        &self,
        req: ValidateComputeConfig,
    ) -> EdgeResult<()> {
        self.worker_deployment_registry()?
            .validate_compute_config(req)
            .await
            // Every failure is INVALID_ARGUMENT in v1.32.0, also one of its own store
            // (service/worker/workerdeployment/client.go:2148-2163 @ v1.32.0). That tells
            // the caller to change a configuration that nobody has checked, so a store
            // that didn't answer stays UNAVAILABLE here.
            .map_err(registry_error_to_edge)
    }

    async fn update_worker_deployment_version_metadata(
        &self,
        req: UpdateMetadata,
    ) -> EdgeResult<VersionMetadataView> {
        let deployment_name =
            named_deployment(&req.deployment_name, req.build_id.as_ref(), &req.version);
        self.worker_deployment_registry()?
            .update_version_metadata(req)
            .await
            .map_err(|error| deployment_call_error(&deployment_name, error))
    }

    async fn set_worker_deployment_manager(
        &self,
        req: SetManager,
    ) -> EdgeResult<DeploymentMutationOutcome<SetManagerOutcome>> {
        let deployment_name = req.deployment_name.0.clone();
        let view = self
            .worker_deployment_registry()?
            .set_manager(req)
            .await
            .map_err(|error| deployment_call_error(&deployment_name, error))?;
        Ok(deployment_mutation_outcome(view.conflict_token, view))
    }

    async fn register_polled_deployment(
        &self,
        req: RegisterPolledDeployment,
        poll_deadline: tokio::time::Instant,
    ) -> EdgeResult<()> {
        let namespace_id = req.namespace_id;
        let new = self
            .worker_deployment_registry()?
            .ensure_poll_registered(req, poll_deadline)
            .await
            .map_err(registry_error_to_edge)?;
        // The version now serves the queue, which can bring it tasks that went
        // elsewhere before. The poll may be for a sticky queue, on another node than
        // the queue that it registers.
        if new {
            self.follow_new_routing(namespace_id);
        }
        Ok(())
    }

    async fn apply_version_drainage(
        &self,
        namespace_id: tokeira_types::NamespaceId,
        deployment_name: tokeira_storage::DeploymentName,
        build_id: tokeira_storage::BuildId,
        status: tokeira_storage::VersionDrainageStatus,
    ) -> EdgeResult<()> {
        self.worker_deployment_registry()?
            .apply_version_drainage(namespace_id, deployment_name, build_id, status)
            .await
            .map_err(registry_error_to_edge)
    }

    async fn task_queue_versioning(
        &self,
        namespace_id: tokeira_types::NamespaceId,
        task_queue: String,
        queue_type: DeploymentTaskQueueType,
    ) -> EdgeResult<Option<TaskQueueVersioningView>> {
        self.worker_deployment_registry()?
            .task_queue_versioning(namespace_id, &task_queue, queue_type)
            .await
            .map_err(registry_error_to_edge)
    }

    async fn validate_pinned_workflow_version(
        &self,
        namespace_id: tokeira_types::NamespaceId,
        task_queue: String,
        deployment_name: String,
        build_id: String,
    ) -> EdgeResult<VersionReactivation> {
        self.worker_deployment_registry()?
            .validate_pinned_workflow_version(
                namespace_id,
                &task_queue,
                &deployment_name,
                &build_id,
            )
            .await
            .map_err(registry_error_to_edge)
    }

    fn reactivate_pinned_version(
        &self,
        namespace_id: tokeira_types::NamespaceId,
        deployment_name: String,
        build_id: String,
        reactivation: VersionReactivation,
    ) {
        match self.worker_deployment_registry() {
            Ok(registry) => {
                registry.spawn_reactivation(namespace_id, deployment_name, build_id, reactivation)
            }
            Err(error) => {
                tracing::warn!(?namespace_id, %deployment_name, %build_id, %error, "version reactivation unavailable after commit")
            }
        }
    }
}

fn deployment_mutation_outcome<T>(
    conflict_token: ConflictToken,
    view: T,
) -> DeploymentMutationOutcome<T> {
    DeploymentMutationOutcome {
        conflict_token,
        view,
    }
}

/// The deployment of the version that a request names, whether by its two parts or by the
/// older single string. It is empty when neither form names one.
fn named_deployment(
    deployment_name: &DeploymentName,
    build_id: Option<&BuildId>,
    version: &str,
) -> String {
    resolve_version_selector(deployment_name, build_id, version)
        .ok()
        .flatten()
        .map(|version| version.deployment_name.0)
        .unwrap_or_default()
}

/// The answer to a worker deployment call that failed.
///
/// v1.32.0 keeps deployments in workflows of its own. Whatever makes a call to one of them
/// fail for now, a busy workflow or a database that is away, the caller reads the same
/// text and tries again later (`convertAndRecordError`,
/// service/worker/workerdeployment/client.go:1629-1664 @ v1.32.0). A refused database
/// connection keeps its own status there and here (util.go:371-415).
fn deployment_call_error(deployment_name: &str, error: RegistryError) -> EdgeError {
    match error {
        RegistryError::StoreUnavailable(_)
        | RegistryError::Conflicts(_)
        | RegistryError::RoutingUnavailable => {
            // The text that the caller gets hides the cause.
            tracing::warn!(deployment_name, %error, "worker deployment call failed");
        }
        RegistryError::ResourceExhausted(_) => {}
        error => return registry_error_to_edge(error),
    }
    EdgeError::ForwardedStatus(Box::new(super::errors::deployment_busy_status(
        deployment_name,
    )))
}

/// The answer to a call that failed on a deployment's record without being a worker
/// deployment call itself, such as a start that pins a version. A store that didn't answer
/// makes it `UNAVAILABLE` (common/worker_versioning/worker_versioning.go:302-330 @ v1.32.0
/// passes the error on).
pub(crate) fn registry_error_to_edge(error: RegistryError) -> EdgeError {
    match error {
        RegistryError::UnknownForm(form) => EdgeError::from(anyhow::Error::new(form)),
        RegistryError::Conflicts(refusal) => EdgeError::from(anyhow::Error::new(refusal)),
        RegistryError::RoutingUnavailable
        | RegistryError::PollersUnknown(_)
        | RegistryError::StorageClosed(_) => EdgeError::ServiceUnavailable(error.to_string()),
        // The frontend passes through the matching call's deadline status.
        // service/frontend/workflow_handler.go:3398-3404 @ v1.32.0
        RegistryError::RoutingTimedOut => EdgeError::ForwardedStatus(Box::new(
            tonic::Status::deadline_exceeded(super::deadline::DEADLINE_EXCEEDED_MESSAGE),
        )),
        RegistryError::AlreadyExists => {
            EdgeError::AlreadyExists("worker deployment already exists".to_string())
        }
        RegistryError::AlreadyExistsAutoCreated => EdgeError::AlreadyExists(
            "worker deployment already exists (auto-created from worker polls)".to_string(),
        ),
        RegistryError::NotFound => EdgeError::NotFound("worker deployment not found".to_string()),
        RegistryError::NotFoundMessage(message) => EdgeError::NotFound(message),
        RegistryError::FailedPrecondition(message) => EdgeError::FailedPrecondition(message),
        RegistryError::DeploymentVersionNotReady => {
            EdgeError::ServiceUnavailable(error.to_string())
        }
        RegistryError::RegistrationCancelled => {
            EdgeError::ForwardedStatus(Box::new(tonic::Status::cancelled(error.to_string())))
        }
        RegistryError::Internal(message) => {
            crate::workflow_service::masked_internal_error(&message, "worker deployment call")
        }
        RegistryError::StoreUnavailable(message) => EdgeError::StoreUnavailable(message),
        RegistryError::StoreAtCapacity(_) => EdgeError::PersistenceLimitExceeded,
        // Explicit version creation and worker registration share the
        // namespace-scoped deployment cause and the workflow's message.
        // service/worker/workerdeployment/client.go:383-404,1361-1367 and
        // service/matching/physical_task_queue_manager.go:809-817,828-838 @ v1.32.0
        RegistryError::DeploymentLimitReached(_) | RegistryError::RegistrationLimitReached(_) => {
            EdgeError::ForwardedStatus(Box::new(super::errors::deployment_limit_status(
                error.to_string(),
            )))
        }
        RegistryError::ResourceExhausted(message) => EdgeError::ResourceExhausted(message),
        RegistryError::InvalidArgument(message) => EdgeError::BadRequest(message),
        RegistryError::UpgradeNotFinished(refused) => refused.into(),
    }
}

pub fn commit_result_to_outcome(result: CommitResult) -> Result<WorkflowMutationOutcome> {
    match result {
        CommitResult::Applied { new_state } => {
            let new_run_id = if new_state.status == tokeira_types::ExecutionStatus::ContinuedAsNew {
                // The new run ID is not directly
                // available on WorkflowState; the
                // caller should extract it from the
                // ContinuedAsNew history event. For
                // now we leave it as None.
                None
            } else {
                None
            };
            Ok(WorkflowMutationOutcome {
                completion: None,

                transition_seq: new_state.transition_seq.0,
                last_event_id: new_state.last_event_id,
                was_duplicate: false,
                execution_status: new_state.status,
                new_run_id,
                run_id: Some(new_state.run_id),
            })
        }
        CommitResult::Duplicate => Ok(WorkflowMutationOutcome {
            completion: None,

            transition_seq: 0,
            last_event_id: 0,
            was_duplicate: true,
            execution_status: tokeira_types::ExecutionStatus::Running,
            new_run_id: None,
            run_id: None,
        }),
        CommitResult::Conflict { reason } => Err(anyhow!("conflict: {reason}")),
        CommitResult::CurrentExecutionConflict {
            existing_run_key, ..
        } => {
            // This generic mutation adapter preserves only the conflicting run
            // key in an untyped error. Typed already-started details come from
            // start_workflow_with_policy's separate conflict-resolution path.
            Err(anyhow!(
                "current execution already exists: {existing_run_key:?}"
            ))
        }
    }
}

async fn execution_for_run<R>(
    runtime: &TokeiraRuntime<R>,
    run_key: tokeira_types::RunKey,
) -> Result<ExecutionRef>
where
    R: RunRepository + 'static,
{
    let loaded = runtime.repo().load_run(run_key).await?;
    match loaded {
        LoadedRun::Existing(state) => Ok(ExecutionRef {
            namespace_id: state.namespace_id,
            workflow_id: state.workflow_id,
            run_id: Some(state.run_id),
        }),
        // The caller resolved the key, so the run has just been deleted.
        LoadedRun::Absent => {
            Err(tokeira_runtime::KernelRejected(tokeira_kernel::Reject::MissingRun).into())
        }
    }
}
