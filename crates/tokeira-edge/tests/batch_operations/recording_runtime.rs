//! A runtime that records what a batch asks of it, and can hold each call.

use std::{
    sync::atomic::{AtomicUsize, Ordering},
    time::Duration,
};

use anyhow::Result;
use async_trait::async_trait;
use tokeira_edge::{WorkflowMutationOutcome, WorkflowRuntimeApi};
use tokeira_kernel::{
    CancelRequest, NexusResolution, ResetRequest, SignalRequest, StartRequest, TerminateRequest,
    WorkflowTaskCompletedRequest,
};
use tokeira_runtime::{
    AdmittedUpdateRequest, DeleteWorkflowRequest, QueryResult, ResetReapplyExclusions,
    ResetWorkflowResult, SignalWithStartResult, StartWorkflowResult, UpdateLifecycleSnapshot,
    UpdateTransportResolution, UpdateWaitPolicy, WorkflowDeletion,
};
use tokeira_storage::{ProjectionContext, ProjectionRecord};
use tokeira_types::{
    ActivityTaskToken, ArchetypeId, ExecutionRef, ExecutionStatus, Memo, Payload, Payloads,
    QueueKey, RequestContext, RunId, RunKey, SearchAttributes, TaskQueueName, TransitionSeq,
    VisibilityLifecycleState, WorkerIdentity, WorkflowId, WorkflowType,
};
use tokio::sync::{Semaphore, watch};

#[derive(Clone, Debug, PartialEq)]
pub(crate) enum RecordedCall {
    Terminate {
        run_key: RunKey,
        identity: String,
        reason: String,
    },
    Cancel {
        run_key: RunKey,
        reason: String,
    },
    Signal {
        run_key: RunKey,
        signal_name: String,
        request_id: String,
        input_bytes: usize,
    },
    Reset {
        execution: ExecutionRef,
        fork_event_id: i64,
        reason: String,
        post_reset_options: Vec<tokeira_kernel::PostResetOptions>,
        request_id: String,
        reapply_exclusions: ResetReapplyExclusions,
    },
    /// A change to a workflow's options or to its activities.
    Change {
        run_key: RunKey,
    },
}

pub(crate) struct RecordingRuntime {
    calls: watch::Sender<Vec<RecordedCall>>,
    /// Each call takes a permit before it answers.
    gate: Semaphore,
    /// How long each call takes once it has its permit.
    takes: Duration,
    /// Signals refused as busy before one is accepted.
    busy_signals: AtomicUsize,
    /// Resets that are carried out although their answer is lost.
    lost_resets: AtomicUsize,
    /// Every run is deleted once the batch has found it.
    deletes_runs: bool,
}

impl Default for RecordingRuntime {
    fn default() -> Self {
        Self {
            calls: watch::Sender::default(),
            gate: Semaphore::new(OPEN),
            takes: Duration::ZERO,
            busy_signals: AtomicUsize::new(0),
            lost_resets: AtomicUsize::new(0),
            deletes_runs: false,
        }
    }
}

/// More permits than a test makes calls.
const OPEN: usize = 1_000_000;

impl RecordingRuntime {
    /// Answers the first `answers` calls, and holds the others until [`Self::open`].
    pub(crate) fn holding_after(answers: usize) -> Self {
        Self {
            gate: Semaphore::new(answers),
            ..Self::default()
        }
    }

    pub(crate) fn taking(takes: Duration) -> Self {
        Self {
            takes,
            ..Self::default()
        }
    }

    pub(crate) fn busy_for(signals: usize) -> Self {
        Self {
            busy_signals: AtomicUsize::new(signals),
            ..Self::default()
        }
    }

    /// Holds the first reset until [`Self::open`], and then loses its answer.
    pub(crate) fn losing_a_reset() -> Self {
        Self {
            lost_resets: AtomicUsize::new(1),
            ..Self::holding_after(0)
        }
    }

    pub(crate) fn deleting_runs() -> Self {
        Self {
            deletes_runs: true,
            ..Self::default()
        }
    }

    pub(crate) fn open(&self) {
        self.gate.add_permits(OPEN);
    }

    pub(crate) fn calls(&self) -> Vec<RecordedCall> {
        self.calls.borrow().clone()
    }

    /// Wait until `count` calls have been made.
    pub(crate) async fn arrived(&self, count: usize) {
        self.calls
            .subscribe()
            .wait_for(|calls| calls.len() >= count)
            .await
            .expect("the runtime outlives the wait");
    }

    async fn record(&self, call: RecordedCall) {
        self.calls.send_modify(|calls| calls.push(call));
        self.gate
            .acquire()
            .await
            .expect("the gate is never closed")
            .forget();
        if !self.takes.is_zero() {
            tokio::time::sleep(self.takes).await;
        }
    }

    fn check_run(&self) -> Result<()> {
        if self.deletes_runs {
            return Err(tokeira_runtime::KernelRejected(tokeira_kernel::Reject::MissingRun).into());
        }
        Ok(())
    }

    fn answer(&self) -> Result<WorkflowMutationOutcome> {
        self.check_run()?;
        Ok(outcome())
    }
}

#[async_trait]
impl WorkflowRuntimeApi for RecordingRuntime {
    async fn start_workflow(&self, _req: StartRequest) -> Result<WorkflowMutationOutcome> {
        unreachable!()
    }

    async fn start_workflow_with_policy(&self, _req: StartRequest) -> Result<StartWorkflowResult> {
        unreachable!()
    }

    async fn start_workflow_with_policy_and_callback_limit(
        &self,
        _req: StartRequest,
        _completion_callback_limit: usize,
    ) -> Result<StartWorkflowResult> {
        unreachable!()
    }

    async fn signal_with_start_workflow(
        &self,
        _req: tokeira_kernel::SignalWithStartRequest,
    ) -> Result<SignalWithStartResult> {
        unreachable!()
    }

    async fn signal_workflow(
        &self,
        run_key: RunKey,
        req: SignalRequest,
    ) -> Result<WorkflowMutationOutcome> {
        self.record(RecordedCall::Signal {
            run_key,
            signal_name: req.signal_name,
            request_id: req.request.request_id.0,
            input_bytes: req.input.0.iter().map(|payload| payload.data.len()).sum(),
        })
        .await;
        if take_one(&self.busy_signals) {
            return Err(anyhow::Error::new(tokeira_runtime::WorkflowBusy));
        }
        self.answer()
    }

    async fn poll_workflow_task(
        &self,
        _queue: QueueKey,
        _worker_identity: WorkerIdentity,
        _timeout: Duration,
    ) -> Result<Option<tokeira_runtime::StartedWorkflowTask>> {
        unreachable!()
    }

    async fn complete_workflow_task(
        &self,
        _req: WorkflowTaskCompletedRequest,
    ) -> Result<WorkflowMutationOutcome> {
        unreachable!()
    }

    async fn poll_activity_task(
        &self,
        _queue: QueueKey,
        _worker_identity: WorkerIdentity,
        _timeout: Duration,
    ) -> Result<Option<tokeira_runtime::StartedActivityTask>> {
        unreachable!()
    }

    async fn complete_activity_task(
        &self,
        _token: ActivityTaskToken,
        _result: Payloads,
        _worker_identity: Option<WorkerIdentity>,
        _request: RequestContext,
    ) -> Result<WorkflowMutationOutcome> {
        unreachable!()
    }

    async fn fail_activity_task(
        &self,
        _token: ActivityTaskToken,
        _failure: Payload,
        _failure_classification: tokeira_runtime::retry::ActivityFailure,
        _last_heartbeat_details: Option<Payloads>,
        _worker_identity: Option<WorkerIdentity>,
        _request: RequestContext,
    ) -> Result<()> {
        unreachable!()
    }

    async fn record_activity_heartbeat(
        &self,
        _token: ActivityTaskToken,
        _details: Option<Payloads>,
        _identity: Option<tokeira_types::WorkerIdentity>,
    ) -> Result<tokeira_runtime::ActivityHeartbeatOutcome> {
        unreachable!()
    }

    async fn terminate_workflow(
        &self,
        run_key: RunKey,
        req: TerminateRequest,
    ) -> Result<WorkflowMutationOutcome> {
        self.record(RecordedCall::Terminate {
            run_key,
            identity: req.identity,
            reason: req.reason,
        })
        .await;
        self.answer()
    }

    async fn delete_workflow(
        &self,
        run_key: RunKey,
        _request: DeleteWorkflowRequest,
    ) -> Result<WorkflowDeletion> {
        self.record(RecordedCall::Terminate {
            run_key,
            identity: "history-service".to_string(),
            reason: String::new(),
        })
        .await;
        let run_id = RunId::new();
        Ok(WorkflowDeletion {
            tombstone: ProjectionRecord {
                partition_id: 0,
                fanout: 1,
                run_key,
                transition_seq: TransitionSeq(2),
                context: ProjectionContext {
                    archetype_id: ArchetypeId::WORKFLOW,
                    namespace_id: tokeira_types::DEFAULT_NAMESPACE_ID,
                    business_id: "deleted".to_string(),
                    authority_epoch: 0,
                    status_keyword: "Terminated".to_string(),
                    lifecycle_state: VisibilityLifecycleState::Deleted,
                    workflow_id: WorkflowId("deleted".to_string()),
                    run_id,
                    workflow_type: WorkflowType("test".to_string()),
                    task_queue: TaskQueueName("queue".to_string()),
                    execution_status: ExecutionStatus::Terminated,
                    start_time: time::OffsetDateTime::UNIX_EPOCH,
                    update_time: time::OffsetDateTime::UNIX_EPOCH,
                    execution_time: None,
                    close_time: Some(time::OffsetDateTime::UNIX_EPOCH),
                    history_length: 0,
                    execution_duration: Some(0),
                    state_transition_count: 2,
                    transition_count: 2,
                    history_size_bytes: 0,
                    parent_workflow_id: None,
                    parent_run_id: None,
                    root_workflow_id: Some(WorkflowId("deleted".to_string())),
                    root_run_id: Some(run_id),
                    search_attr_generation: 2,
                    memo: Memo::default(),
                    search_attributes: SearchAttributes::default(),
                },
            },
        })
    }

    async fn delete_current_workflow(
        &self,
        run_key: RunKey,
        request: DeleteWorkflowRequest,
    ) -> Result<WorkflowDeletion> {
        self.delete_workflow(run_key, request).await
    }

    async fn cancel_workflow(
        &self,
        run_key: RunKey,
        req: CancelRequest,
    ) -> Result<WorkflowMutationOutcome> {
        self.record(RecordedCall::Cancel {
            run_key,
            reason: req.reason,
        })
        .await;
        self.answer()
    }

    async fn update_workflow_execution_options(
        &self,
        run_key: RunKey,
        _versioning_override: tokeira_kernel::VersioningOverrideChange,
        _priority: tokeira_kernel::FieldChange<tokeira_kernel::PriorityPatch>,
        _request: RequestContext,
        _implied_pin: Option<tokeira_runtime::ImpliedPin>,
        _reactivation: tokeira_runtime::VersionReactivation,
    ) -> Result<WorkflowMutationOutcome> {
        self.record(RecordedCall::Change { run_key }).await;
        self.answer()
    }

    async fn update_activity_options(
        &self,
        run_key: RunKey,
        _req: tokeira_runtime::UpdateActivitiesOptionsRequest,
    ) -> Result<(
        WorkflowMutationOutcome,
        Option<tokeira_kernel::ActivityOriginalOptions>,
    )> {
        self.record(RecordedCall::Change { run_key }).await;
        Ok((self.answer()?, None))
    }

    async fn unpause_activities(
        &self,
        run_key: RunKey,
        _req: tokeira_runtime::UnpauseActivitiesRequest,
    ) -> Result<WorkflowMutationOutcome> {
        self.record(RecordedCall::Change { run_key }).await;
        self.answer()
    }

    async fn reset_activities(
        &self,
        run_key: RunKey,
        _req: tokeira_runtime::ResetActivitiesRequest,
    ) -> Result<WorkflowMutationOutcome> {
        self.record(RecordedCall::Change { run_key }).await;
        self.answer()
    }

    async fn pause_workflow(
        &self,
        _run_key: RunKey,
        _req: tokeira_kernel::PauseWorkflowRequest,
    ) -> Result<WorkflowMutationOutcome> {
        Ok(outcome())
    }

    async fn unpause_workflow(
        &self,
        _run_key: RunKey,
        _req: tokeira_kernel::UnpauseWorkflowRequest,
    ) -> Result<WorkflowMutationOutcome> {
        Ok(outcome())
    }

    async fn reset_workflow(
        &self,
        execution: ExecutionRef,
        req: ResetRequest,
    ) -> Result<ResetWorkflowResult> {
        self.record(RecordedCall::Reset {
            execution,
            fork_event_id: req.fork_event_id,
            reason: req.reason,
            post_reset_options: req.post_reset_options,
            request_id: req.request.request_id.0,
            reapply_exclusions: ResetReapplyExclusions {
                signal: req.reapply_exclude_signal,
                update: req.reapply_exclude_update,
                nexus: req.reapply_exclude_nexus,
                all: req.reapply_exclude_all,
            },
        })
        .await;
        self.check_run()?;
        anyhow::ensure!(!take_one(&self.lost_resets), "the answer was lost");
        Ok(ResetWorkflowResult {
            successor_run_key: RunKey::new(),
            successor_run_id: RunId::new(),
        })
    }

    async fn query_workflow(
        &self,
        _execution: ExecutionRef,
        _query_type: String,
        _query_args: Payloads,
        _reject_condition: tokeira_proto::enums::QueryRejectCondition,
        _timeout: Duration,
    ) -> Result<QueryResult> {
        unreachable!()
    }

    async fn update_workflow(
        &self,
        _execution: ExecutionRef,
        _update: tokeira_runtime::AdmittedUpdateRequest,
        _request: RequestContext,
        _timeout: Duration,
        _wait_policy: UpdateWaitPolicy,
        _request_bytes: u64,
        _callbacks_without_request_id: bool,
    ) -> Result<UpdateLifecycleSnapshot> {
        unreachable!()
    }

    async fn pending_update_transports(
        &self,
        _run_key: RunKey,
        _include_sent: bool,
    ) -> Result<Vec<AdmittedUpdateRequest>> {
        Ok(Vec::new())
    }

    async fn resolve_update_transport(
        &self,
        _run_key: RunKey,
        _update_id: String,
        _resolution: UpdateTransportResolution,
    ) -> Result<bool> {
        Ok(false)
    }

    async fn peek_update_info(
        &self,
        _run_key: RunKey,
        _update_id: String,
    ) -> Result<Option<AdmittedUpdateRequest>> {
        Ok(None)
    }

    async fn resolve_nexus_operation(
        &self,
        _run_key: RunKey,
        _operation_id: String,
        _scheduled_event_id: i64,
        _expected_attempt: Option<u32>,
        _resolution: NexusResolution,
    ) -> Result<bool> {
        Ok(false)
    }

    async fn record_nexus_cancellation_attempt(
        &self,
        _run_key: RunKey,
        _operation_id: String,
        _scheduled_event_id: i64,
        _requested_event_id: i64,
        _expected_attempt: u32,
        _outcome: tokeira_kernel::NexusCancellationAttemptOutcome,
    ) -> Result<bool> {
        Ok(false)
    }
}

/// Whether there was one left to take.
fn take_one(left: &AtomicUsize) -> bool {
    left.try_update(Ordering::Relaxed, Ordering::Relaxed, |left| {
        left.checked_sub(1)
    })
    .is_ok()
}

fn outcome() -> WorkflowMutationOutcome {
    WorkflowMutationOutcome {
        completion: None,
        transition_seq: 1,
        last_event_id: 1,
        was_duplicate: false,
        execution_status: ExecutionStatus::Running,
        new_run_id: None,
        run_id: None,
    }
}
