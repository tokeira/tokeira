//! Crash cuts through the real lane and repository, with publication discarded.
//!
//! These assert the corrected contract and must fail on the recorded baseline.
//! A fresh runtime gets only committed storage; no captured dispatch is replayed.

use std::sync::{
    Arc, Mutex, RwLock,
    atomic::{AtomicUsize, Ordering},
};

use anyhow::{Result, bail};
use async_trait::async_trait;
use opentelemetry::KeyValue;
use proptest::prelude::*;
use time::{Duration, OffsetDateTime};
use tokeira_kernel::{
    BasicKernel, ChildStartConfirmedRequest, ChildStartResult, Command, DispatchOp,
    HistoryEventKind, Kernel, LoadedRun, NexusOperationResolvedRequest, NexusResolution,
    ParentClosePolicy, StartRequest, StartWorkflowTaskRequest, WorkflowCommand,
    WorkflowIdReusePolicy, WorkflowState, WorkflowTaskCompletedRequest,
};
use tokeira_storage::{CommitResult, InMemoryStore, RunRepository};
use tokeira_types::{
    ExecutionRef, Memo, Payload, Payloads, RequestContext, RunId, RunKey, SearchAttributes,
    ShardEpoch, ShardId, TaskQueueName, WorkerIdentity, WorkflowId, WorkflowTaskToken,
};

use crate::{
    LaneConfig, TokeiraRuntime, UpdateRegistry,
    activity_timeout::ActivityTrackingState,
    lane::{DispatchPublisher, LaneHandle, spawn_lane},
    nexus::{
        NexusCancelResult, NexusCompletionDeps, NexusCompletionRuntimeConfig,
        NexusEndpointRegistry, NexusEndpointSpec, NexusEndpointSpecTarget, NexusHttpClient,
        NexusNamespaceResolver, NexusStartCallback, NexusStartResult, NexusTimeoutTrackingState,
    },
    runtime::{RuntimeConfig, tests::sample_start_request},
    shard::ShardOwner,
    timeout::WorkflowTimeoutTrackingState,
    wft_timeout::WftTimeoutTrackingState,
};

use super::{fan_out_measurement::FanOutMeasurement, test_repository::Repository};

#[derive(Debug, Default)]
struct HeldCallbackClient {
    calls: Mutex<Vec<crate::nexus::NexusCompletion>>,
    release: tokio::sync::Notify,
}

#[async_trait]
impl crate::nexus::NexusCompletionClient for HeldCallbackClient {
    async fn complete_operation(
        &self,
        _: &str,
        _: &str,
        _: &str,
        completion: crate::nexus::NexusCompletion,
        _: &[tokeira_kernel::Link],
    ) -> Result<crate::nexus::CompletionDeliveryOutcome> {
        self.calls.lock().unwrap().push(completion);
        self.release.notified().await;
        Ok(crate::nexus::CompletionDeliveryOutcome::Delivered)
    }
}

#[derive(Clone, Debug)]
struct LostPublication;

#[async_trait]
impl DispatchPublisher for LostPublication {
    async fn publish(&self, _: RunKey, _: ShardId, _: &[DispatchOp]) -> Result<()> {
        Ok(())
    }

    async fn submit_to_run(&self, _: RunKey, _: Command) -> Result<CommitResult> {
        bail!("crash cut: follow-up submission lost")
    }
}

struct Fixture {
    repo: Arc<Repository>,
    lane: LaneHandle,
    owner: Arc<RwLock<ShardOwner>>,
    source: StartRequest,
    target: StartRequest,
}

/// The operation whose start gets no answer from [`NexusClient`].
pub(super) const SILENT: &str = "silent";

#[derive(Debug, Default)]
pub(super) struct NexusClient {
    starts: AtomicUsize,
    cancels: AtomicUsize,
}

pub(super) struct CallerNamespace;

/// Where the operations of this client's endpoints report to.
pub(super) fn callbacks() -> NexusCompletionDeps {
    NexusCompletionDeps {
        config: NexusCompletionRuntimeConfig {
            callback_url_template: Some(
                "https://frontend.example/namespaces/{{.NamespaceName}}/nexus/callback".into(),
            ),
            ..Default::default()
        },
        ..Default::default()
    }
}

pub(super) async fn endpoint(name: &str, target: NexusEndpointSpecTarget) -> NexusEndpointRegistry {
    let endpoints = NexusEndpointRegistry::default();
    let endpoint = NexusEndpointSpec {
        name: name.into(),
        description: Vec::new(),
        target,
    };
    endpoints.create(endpoint, 0).await.unwrap();
    endpoints
}

#[async_trait]
impl NexusNamespaceResolver for CallerNamespace {
    async fn name_for_id(&self, _: tokeira_types::NamespaceId) -> Result<Option<String>> {
        Ok(Some("caller".into()))
    }
}

#[async_trait]
impl NexusHttpClient for NexusClient {
    async fn start_operation(
        &self,
        _: &str,
        _: &str,
        _: &str,
        _: &str,
        _: &Payloads,
        _: Option<Duration>,
        _: &[KeyValue],
    ) -> Result<NexusStartResult> {
        bail!("workflow dispatch requires a callback")
    }

    async fn start_with_callback(
        &self,
        _: &str,
        operation: &tokeira_kernel::PendingNexusOperation,
        callback: &NexusStartCallback,
        _timeouts: crate::NexusRequestOptions,
        _: &[KeyValue],
    ) -> Result<NexusStartResult> {
        assert_eq!(
            callback.url,
            "https://frontend.example/namespaces/caller/nexus/callback"
        );
        self.starts.fetch_add(1, Ordering::SeqCst);
        if operation.operation == SILENT {
            std::future::pending::<()>().await;
        }
        Ok(NexusStartResult::SyncCompleted {
            result: Payloads::default(),
            links: Vec::new(),
        })
    }

    async fn cancel_operation(
        &self,
        _: &str,
        _: &str,
        _: &str,
        _: &str,
        _timeouts: crate::NexusRequestOptions,
        _: &[KeyValue],
    ) -> Result<NexusCancelResult> {
        self.cancels.fetch_add(1, Ordering::SeqCst);
        Ok(NexusCancelResult::Succeeded)
    }
}

fn executor() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .start_paused(true)
        .build()
        .unwrap()
}

fn request(label: &str, seed: u64) -> StartRequest {
    let mut request = sample_start_request(None, None);
    request.workflow_id = WorkflowId(format!("outbound-{label}-{seed}"));
    request.namespace_id = tokeira_types::NamespaceId(uuid::Uuid::from_u128(u128::from(seed) + 1));
    request.run_id = RunId(uuid::Uuid::from_u128(
        u128::from(seed) * 8 + if label == "source" { 1 } else { 2 },
    ));
    request.original_execution_run_id = Some(request.run_id);
    request.run_key = RunKey::derive(request.namespace_id, &request.workflow_id, request.run_id);
    request.task_queue = TaskQueueName(format!("outbound-{label}"));
    request.request.request_id.0 = format!("start-{label}-{seed}");
    request.now = OffsetDateTime::now_utc();
    request.request.received_at = request.now;
    request
}

async fn state(repo: &InMemoryStore, key: RunKey) -> WorkflowState {
    let LoadedRun::Existing(state) = repo.load_run(key).await.unwrap() else {
        panic!("fixture run must exist")
    };
    state
}

fn applied(result: CommitResult) -> WorkflowState {
    let CommitResult::Applied { new_state } = result else {
        panic!("fixture transition must apply: {result:?}")
    };
    new_state
}

impl Fixture {
    async fn new(seed: u64) -> Self {
        Self::with_config(seed, LaneConfig::default()).await
    }

    async fn with_config(seed: u64, config: LaneConfig) -> Self {
        let repo = Arc::new(Repository::default());
        let mut owner = ShardOwner::new(1);
        owner.record_acquired(ShardId(0), ShardEpoch::ZERO);
        owner.mark_active(ShardId(0));
        let owner = Arc::new(RwLock::new(owner));
        let lane = spawn_lane(
            BasicKernel,
            repo.clone(),
            LostPublication,
            owner.clone(),
            ActivityTrackingState::default(),
            WorkflowTimeoutTrackingState::default(),
            WftTimeoutTrackingState::default(),
            NexusTimeoutTrackingState::default(),
            UpdateRegistry::new(),
            config,
        );
        let source = request("source", seed);
        let mut target = request("target", seed);
        target.namespace_id = source.namespace_id;
        target.run_key = RunKey::derive(target.namespace_id, &target.workflow_id, target.run_id);
        applied(
            lane.submit(source.run_key, Command::Start(source.clone()))
                .await
                .unwrap(),
        );
        Self {
            repo,
            lane,
            owner,
            source,
            target,
        }
    }

    fn publisher(&self) -> crate::publisher::RuntimeDispatchPublisher<Repository> {
        crate::publisher::RuntimeDispatchPublisher::new(
            crate::InMemoryBroker::default(),
            crate::InMemoryActivityBroker::default(),
            self.repo.clone(),
            Arc::new(Mutex::new(vec![self.lane.clone()])),
            1,
            Arc::new(NexusClient::default()),
            Arc::new(crate::nexus::NoopNexusCompletionClient),
            Default::default(),
            Default::default(),
            Default::default(),
            Default::default(),
            Default::default(),
            Default::default(),
            crate::fairness::DeliveryMetrics::new(),
        )
    }

    async fn complete(
        &self,
        start: &StartRequest,
        commands: Vec<WorkflowCommand>,
    ) -> WorkflowState {
        let before = state(&self.repo, start.run_key).await;
        let pending = before.pending_workflow_task.unwrap();
        let started = applied(
            self.lane
                .submit(
                    start.run_key,
                    Command::WorkflowTaskStarted(StartWorkflowTaskRequest {
                        worker_version: None,
                        logical_seq: pending.logical_seq,
                        worker_identity: WorkerIdentity("exploration".into()),
                        request_id: format!("wft:{}:{}", start.run_id.0, pending.logical_seq.0),
                        history_size_bytes: 0,
                        advice_policy: tokeira_kernel::ContinueAsNewAdvicePolicy::V1_31_0,
                        deployment_transition: None,
                        deployment_transition_revision_number: None,
                        polled_task_queue: start.task_queue.clone(),
                        now: start.now,
                        target_version_changed_enabled: false,
                        target_revision_number: 0,
                        target_deployment_version: None,
                    }),
                )
                .await
                .unwrap(),
        );
        let task = started.pending_workflow_task.unwrap();
        let successor_plan = commands
            .iter()
            .any(|command| matches!(command, WorkflowCommand::ContinueAsNew { .. }))
            .then(|| crate::successor::SuccessorPlan::ContinueAsNew {
                links: Vec::new(),
                recorded_expiration: None,
                zero_execution_timeout: false,
            });
        applied(
            self.lane
                .submit_with_successor(
                    start.run_key,
                    Command::WorkflowTaskCompleted(WorkflowTaskCompletedRequest {
                        client_discards_speculative_with_events: false,
                        token: WorkflowTaskToken {
                            run_key: start.run_key,
                            logical_seq: task.logical_seq,
                            started_event_id: task.started_event_id.unwrap(),
                            attempt: task.attempt,
                            shard_epoch: ShardEpoch::ZERO,
                        },
                        identity: WorkerIdentity("exploration".into()),
                        sdk_metadata: None,
                        metering_metadata: None,
                        worker_version: None,
                        versioning_behavior: Default::default(),
                        deployment_version: None,
                        worker_deployment_name: None,
                        sticky: None,
                        commands,
                        eager_activities: Default::default(),
                        inline_workflow_task: None,
                        heartbeat: Default::default(),
                        force_new_workflow_task: false,
                        limits: Default::default(),
                        delivered_update_ids: Vec::new(),
                        request: RequestContext::unattributed(start.now),
                        now: start.now,
                        command_annotations: Default::default(),
                        command_sizes: Vec::new(),
                    }),
                    successor_plan,
                )
                .await
                .unwrap(),
        )
    }

    fn child_command(&self, bytes: Vec<u8>) -> WorkflowCommand {
        WorkflowCommand::StartChildWorkflow {
            inherit_build_id: false,
            versioning_override: None,
            child_workflow_id: self.target.workflow_id.clone(),
            namespace_id: self.target.namespace_id,
            namespace: None,
            workflow_type: self.target.workflow_type.clone(),
            task_queue: self.target.task_queue.clone(),
            input: Payloads(vec![Payload::new(bytes)]),
            header: None,
            memo: Memo::default(),
            search_attributes: SearchAttributes::default(),
            workflow_execution_timeout: None,
            workflow_run_timeout: None,
            workflow_task_timeout: Duration::seconds(10),
            retry_policy: None,
            cron_schedule: None,
            parent_close_policy: ParentClosePolicy::Terminate,
            reuse_policy: WorkflowIdReusePolicy::RejectDuplicate,
            priority: None,
        }
    }

    async fn restart(&self) -> TokeiraRuntime<Repository> {
        let runtime = TokeiraRuntime::new_with_config(self.repo.clone(), RuntimeConfig::default());
        Self::advance_after_restart(runtime).await
    }

    async fn restart_with_nexus(&self, client: Arc<NexusClient>) -> TokeiraRuntime<Repository> {
        self.restart_target(
            client,
            NexusEndpointSpecTarget::External {
                url: "https://nexus.example.test".into(),
            },
            tokeira_clock::system_clock(),
        )
        .await
    }

    async fn restart_target(
        &self,
        client: Arc<NexusClient>,
        target: NexusEndpointSpecTarget,
        clock: Arc<dyn tokeira_clock::Clock>,
    ) -> TokeiraRuntime<Repository> {
        Self::advance_after_restart(self.build_target(client, target, clock).await).await
    }

    async fn build_target(
        &self,
        client: Arc<NexusClient>,
        target: NexusEndpointSpecTarget,
        clock: Arc<dyn tokeira_clock::Clock>,
    ) -> TokeiraRuntime<Repository> {
        let endpoints = endpoint("exploration", target).await;
        let config = RuntimeConfig::default();
        TokeiraRuntime::new_with_nexus_and_shards_and_endpoint(
            self.repo.clone(),
            config.lane_count,
            config.lane,
            config.timer_scanner,
            config.workflow_timeout_scanner,
            config.activity_timeout_scanner,
            config.nexus_timeout_scanner,
            endpoints,
            client,
            callbacks(),
            1,
            "restart".into(),
            "127.0.0.1:0".into(),
            true,
            Some(Arc::new(CallerNamespace)),
            clock,
        )
    }

    async fn advance_after_restart(
        runtime: TokeiraRuntime<Repository>,
    ) -> TokeiraRuntime<Repository> {
        runtime.ready().await.unwrap();
        // Advance the injected scheduler, never wall-clock sleeps. Each round
        // gives bounded scanners and their memory-store submissions an opportunity.
        for _ in 0..8 {
            tokio::time::advance(std::time::Duration::from_secs(1)).await;
            for _ in 0..16 {
                tokio::task::yield_now().await;
            }
        }
        runtime
    }

    async fn create_confirmed_child(&mut self) {
        self.create_confirmed_child_with_policy(ParentClosePolicy::Terminate)
            .await;
    }

    async fn create_confirmed_child_with_policy(&mut self, policy: ParentClosePolicy) {
        let proof = self.create_confirmed_child_with_owed_release(policy).await;
        applied(
            self.lane
                .submit(
                    self.target.run_key,
                    Command::ParentChildStartRecorded(proof),
                )
                .await
                .unwrap(),
        );
    }

    async fn create_confirmed_child_with_owed_release(
        &mut self,
        policy: ParentClosePolicy,
    ) -> tokeira_kernel::ParentChildStartRecordedRequest {
        let mut command = self.child_command(Vec::new());
        if let WorkflowCommand::StartChildWorkflow {
            parent_close_policy,
            ..
        } = &mut command
        {
            *parent_close_policy = policy;
        }
        let parent = self.complete(&self.source, vec![command]).await;
        let child = parent
            .children
            .values()
            .find(|entry| entry.child_workflow_id == self.target.workflow_id)
            .unwrap();
        self.target.parent_run_key = Some(self.source.run_key);
        self.target.parent_run_id = Some(self.source.run_id);
        self.target.parent_workflow_id = Some(self.source.workflow_id.clone());
        self.target.parent_namespace_id = Some(self.source.namespace_id);
        self.target.parent_initiated_event_id = child.initiated_event_id;
        applied(
            self.lane
                .submit(self.target.run_key, Command::Start(self.target.clone()))
                .await
                .unwrap(),
        );
        let confirmed = applied(
            self.lane
                .submit(
                    self.source.run_key,
                    Command::ChildStartConfirmed(ChildStartConfirmedRequest {
                        child_workflow_id: self.target.workflow_id.clone(),
                        initiated_event_id: child.initiated_event_id,
                        result: ChildStartResult::Started {
                            child_run_id: self.target.run_id,
                            workflow_type: self.target.workflow_type.clone(),
                        },
                        now: self.source.now,
                    }),
                )
                .await
                .unwrap(),
        );
        let proof = &confirmed.outbound.as_ref().unwrap().child_releases[&child.initiated_event_id];
        tokeira_kernel::ParentChildStartRecordedRequest {
            parent_run_key: self.source.run_key,
            initiating_event: child.initiated_event_id,
            first_child_run_id: self.target.run_id,
            parent_started_event_id: proof.parent_started_event_id.unwrap(),
            now: self.source.now,
        }
    }
}

// Feature: outbound-dispatch-recovery, Property 20: End-to-end crash refinement.
#[tokio::test]
#[ignore = "measurement: run explicitly"]
async fn child_fan_out_starts_every_child() -> Result<()> {
    let fixture = Fixture::new(0).await;
    let children: Vec<_> = (0..100)
        .map(|index| WorkflowId(format!("fan-out-child-{index}")))
        .collect();
    let commands = children
        .iter()
        .map(|id| {
            let mut command = fixture.child_command(Vec::new());
            if let WorkflowCommand::StartChildWorkflow {
                child_workflow_id,
                parent_close_policy,
                ..
            } = &mut command
            {
                *child_workflow_id = id.clone();
                *parent_close_policy = ParentClosePolicy::Abandon;
            }
            command
        })
        .collect();
    let parent = fixture.complete(&fixture.source, commands).await;
    assert_eq!(parent.children.len(), children.len());
    let measurement = FanOutMeasurement::new(Some(fixture.repo.outbound_committed.clone()));
    let runtime = TokeiraRuntime::new_with_config(fixture.repo.clone(), RuntimeConfig::default());
    let result = measurement
        .run(
            "memory",
            fixture.repo.as_ref(),
            &fixture.source,
            ShardId(0),
            &children,
            std::time::Duration::from_secs(10 * 60),
            runtime.ready(),
        )
        .await;
    let shutdown = runtime.shutdown_handle();
    shutdown.begin_shutdown();
    let stopped = shutdown
        .wait(std::time::Instant::now() + std::time::Duration::from_secs(10))
        .await;
    result?;
    stopped?;
    Ok(())
}

// Feature: outbound-dispatch-recovery, Property 21: A close's outbound writes stay within budget
#[test]
fn obsolete_leftover_operation_reconciles_source() {
    executor().block_on(Box::pin(async {
        let fixture = Fixture::new(0).await;
        let commands = (0..4)
            .map(
                |i| WorkflowCommand::RequestCancelExternalWorkflowExecution {
                    reason: String::new(),
                    child_workflow_only: false,
                    target_namespace_id: fixture.target.namespace_id,
                    target_namespace: None,
                    target_workflow_id: WorkflowId(format!("absent-{i}")),
                    target_run_id: None,
                    control: String::new(),
                },
            )
            .collect();
        fixture.complete(&fixture.source, commands).await;
        fixture
            .repo
            .set_outbound_write_budget(tokeira_storage::write_budget::WriteBudget {
                rows: 1,
                bytes: 4_096,
            })
            .await;
        applied(
            fixture
                .lane
                .submit(
                    fixture.source.run_key,
                    Command::Terminate(tokeira_kernel::TerminateRequest {
                        first_execution_run_id: None,
                        reason: "close with deferred deletions".into(),
                        details: None,
                        identity: String::new(),
                        links: Vec::new(),
                        request: RequestContext::unattributed(fixture.source.now),
                        now: fixture.source.now,
                    }),
                )
                .await
                .unwrap(),
        );
        let page = fixture
            .repo
            .read_operation_page(
                ShardId(0),
                tokeira_kernel::OperationKind::ExternalCancel,
                tokeira_storage::ScanBound::Capture,
                None,
                100,
            )
            .await
            .unwrap();
        assert_eq!(page.rows.len(), 3);
        let attempt = super::driver::Attempt::capture(&fixture.owner, ShardId(0)).unwrap();
        let error = fixture
            .publisher()
            .drive_outbound_operation(page.rows[0].clone(), attempt, &fixture.owner)
            .await
            .unwrap_err();
        assert!(matches!(
            error.downcast_ref::<tokeira_storage::RecoveryError>(),
            Some(tokeira_storage::RecoveryError::Obsolete)
        ));
        assert_eq!(fixture.repo.reconcile_calls.load(Ordering::SeqCst), 1);
        let remaining = fixture
            .repo
            .read_operation_page(
                ShardId(0),
                tokeira_kernel::OperationKind::ExternalCancel,
                tokeira_storage::ScanBound::Capture,
                None,
                100,
            )
            .await
            .unwrap();
        assert_eq!(remaining.rows.len(), 2);
    }));
}

// Feature: outbound-dispatch-recovery, Property 22: A source's unrelated commits don't void its deliveries.
#[test]
fn source_outcome_survives_unrelated_source_advance() {
    executor().block_on(Box::pin(async {
        let fixture = Fixture::new(0).await;
        let before = fixture
            .complete(
                &fixture.source,
                vec![WorkflowCommand::RequestCancelExternalWorkflowExecution {
                    reason: String::new(),
                    child_workflow_only: false,
                    target_namespace_id: fixture.target.namespace_id,
                    target_namespace: None,
                    target_workflow_id: fixture.target.workflow_id.clone(),
                    target_run_id: None,
                    control: String::new(),
                }],
            )
            .await;
        let operations = tokeira_storage::derive_operations(&before, ShardId(0)).unwrap();
        assert_eq!(operations.len(), 1);
        let concurrent = BasicKernel
            .apply(
                LoadedRun::Existing(before.clone()),
                Command::Signal(tokeira_kernel::SignalRequest {
                    signal_name: "concurrent transition".into(),
                    input: Payloads::default(),
                    header: None,
                    links: Vec::new(),
                    request: RequestContext::unattributed(fixture.source.now),
                    now: fixture.source.now,
                }),
            )
            .unwrap();
        *fixture
            .repo
            .source_transition_before_outcome
            .lock()
            .unwrap() = Some(concurrent);
        let attempt = super::driver::Attempt::capture(&fixture.owner, ShardId(0)).unwrap();
        fixture
            .publisher()
            .drive_outbound_operation(operations[0].clone(), attempt, &fixture.owner)
            .await
            .unwrap();
        let after = state(&fixture.repo, fixture.source.run_key).await;
        assert!(after.transition_seq > before.transition_seq);
        assert!(
            tokeira_storage::derive_operations(&after, ShardId(0))
                .unwrap()
                .is_empty()
        );
        assert_eq!(fixture.repo.reconcile_calls.load(Ordering::SeqCst), 0);
    }));
}

fn sibling_transition(source: &WorkflowState) -> tokeira_kernel::Transition {
    BasicKernel
        .apply(
            LoadedRun::Existing(source.clone()),
            Command::Signal(tokeira_kernel::SignalRequest {
                signal_name: "sibling commit".into(),
                input: Payloads::default(),
                header: None,
                links: Vec::new(),
                request: RequestContext {
                    request_id: tokeira_types::RequestId(format!(
                        "sibling-{}",
                        source.transition_seq.0
                    )),
                    ..RequestContext::unattributed(source.started_at)
                },
                now: source.started_at,
            }),
        )
        .unwrap()
}

#[tokio::test]
async fn zero_timeout_child_transfer_keeps_presence_without_deadlines() {
    let fixture = Fixture::new(0).await;
    let mut command = fixture.child_command(Vec::new());
    let WorkflowCommand::StartChildWorkflow {
        workflow_execution_timeout,
        workflow_run_timeout,
        ..
    } = &mut command
    else {
        unreachable!()
    };
    *workflow_execution_timeout = Some(Duration::ZERO);
    *workflow_run_timeout = Some(Duration::ZERO);
    let before = fixture.complete(&fixture.source, vec![command]).await;
    let row = tokeira_storage::derive_operations(&before, ShardId(0))
        .unwrap()
        .remove(0);
    let initiated = row.incarnation.key.initiating_event;
    let attempt = super::driver::Attempt::capture(&fixture.owner, ShardId(0)).unwrap();
    fixture
        .publisher()
        .drive_outbound_operation(row, attempt, &fixture.owner)
        .await
        .unwrap();
    let parent = state(&fixture.repo, before.run_key).await;
    let seed = &parent.outbound.as_ref().unwrap().child_seeds[&initiated];
    let key = RunKey::derive(
        before.namespace_id,
        &fixture.target.workflow_id,
        seed.child_run_id,
    );
    let event = fixture
        .repo
        .read_history_event(key, 1)
        .await
        .unwrap()
        .unwrap();
    let HistoryEventKind::WorkflowExecutionStartedV2 {
        workflow_execution_timeout,
        workflow_run_timeout,
        ..
    } = event.kind
    else {
        panic!("expected child start")
    };
    assert_eq!(
        (workflow_execution_timeout, workflow_run_timeout),
        (Some(Duration::ZERO), Some(Duration::ZERO))
    );
    let child = state(&fixture.repo, key).await;
    assert_eq!(
        (child.workflow_execution_timeout, child.workflow_run_timeout),
        (None, None)
    );
}

/// A start with a cron schedule names it as what began the run, and no other child
/// start names anything. The server makes the start for the parent, so no client's
/// identity stands in it (common/util.go:591-593 and startWorkflow in
/// service/history/transfer_queue_active_task_executor.go:1697-1720 @ v1.32.0).
#[tokio::test]
async fn a_child_start_names_its_cron_schedule_and_no_identity() {
    for schedule in [None, Some(""), Some("0 0 1 1 *")] {
        let fixture = Fixture::new(0).await;
        let mut command = fixture.child_command(Vec::new());
        let WorkflowCommand::StartChildWorkflow { cron_schedule, .. } = &mut command else {
            unreachable!()
        };
        *cron_schedule = schedule.map(Into::into);
        let before = fixture.complete(&fixture.source, vec![command]).await;
        let row = tokeira_storage::derive_operations(&before, ShardId(0))
            .unwrap()
            .remove(0);
        let initiated = row.incarnation.key.initiating_event;
        let attempt = super::driver::Attempt::capture(&fixture.owner, ShardId(0)).unwrap();
        fixture
            .publisher()
            .drive_outbound_operation(row, attempt, &fixture.owner)
            .await
            .unwrap();
        let parent = state(&fixture.repo, before.run_key).await;
        let seed = &parent.outbound.as_ref().unwrap().child_seeds[&initiated];
        let key = RunKey::derive(
            before.namespace_id,
            &fixture.target.workflow_id,
            seed.child_run_id,
        );
        let event = fixture.repo.read_history_event(key, 1).await.unwrap();
        let HistoryEventKind::WorkflowExecutionStartedV2 {
            initiator,
            identity,
            ..
        } = event.unwrap().kind
        else {
            panic!("expected child start")
        };
        let cron = schedule.is_some_and(|schedule| !schedule.is_empty());
        assert_eq!(
            initiator,
            cron.then_some(tokeira_kernel::ContinueAsNewInitiator::CronSchedule),
            "{schedule:?}"
        );
        assert_eq!(identity, "", "{schedule:?}");
    }
}

#[tokio::test]
async fn legacy_child_uses_the_winning_transfer_assignment_or_stamp() {
    for (assigned, explicit) in [(true, false), (false, false), (false, true)] {
        let fixture = Fixture::new(0).await;
        let mut command = fixture.child_command(Vec::new());
        let WorkflowCommand::StartChildWorkflow {
            inherit_build_id,
            versioning_override,
            task_queue,
            ..
        } = &mut command
        else {
            unreachable!()
        };
        *inherit_build_id = true;
        *task_queue = fixture.source.task_queue.clone();
        *versioning_override =
            explicit.then_some(Ok(tokeira_kernel::VersioningOverride::AutoUpgrade));
        let before = fixture.complete(&fixture.source, vec![command]).await;
        let row = tokeira_storage::derive_operations(&before, ShardId(0))
            .unwrap()
            .remove(0);
        let mut concurrent = sibling_transition(&before);
        let stamp = tokeira_kernel::WorkerVersionStamp {
            build_id: "stamp".into(),
            use_versioning: true,
        };
        concurrent
            .next_state
            .versioning_info
            .get_or_insert_default()
            .most_recent_worker_version_stamp = Some(stamp.clone());
        concurrent.next_state.build_id =
            assigned.then(|| tokeira_types::BuildId("assigned".into()));
        fixture
            .repo
            .metadata_before_commit
            .lock()
            .unwrap()
            .push_back(concurrent);
        let attempt = super::driver::Attempt::capture(&fixture.owner, ShardId(0)).unwrap();
        fixture
            .publisher()
            .drive_outbound_operation(row.clone(), attempt, &fixture.owner)
            .await
            .unwrap();
        let parent = state(&fixture.repo, before.run_key).await;
        let initiated = row.incarnation.key.initiating_event;
        let seed = &parent.outbound.as_ref().unwrap().child_seeds[&initiated];
        let key = RunKey::derive(
            before.namespace_id,
            &fixture.target.workflow_id,
            seed.child_run_id,
        );
        let event = fixture
            .repo
            .read_history_event(key, 1)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            event.kind.inherited_build_id().map(|id| id.0.as_str()),
            assigned.then_some("assigned")
        );
        assert_eq!(
            event.kind.source_version_stamp(),
            (!assigned && !explicit).then_some(&stamp)
        );
        assert!(
            fixture
                .repo
                .read_history_event(before.run_key, initiated)
                .await
                .unwrap()
                .unwrap()
                .kind
                .inherit_build_id()
        );
    }
}

#[tokio::test]
async fn child_membership_retries_startup_and_rechecks_a_reserved_seed() {
    for lose_seed_reply in [false, true] {
        let fixture = Fixture::new(0).await;
        let mut command = fixture.child_command(Vec::new());
        let WorkflowCommand::StartChildWorkflow {
            versioning_override,
            ..
        } = &mut command
        else {
            unreachable!()
        };
        *versioning_override = Some(Ok(tokeira_kernel::VersioningOverride::OneTime {
            target: tokeira_kernel::WorkerDeploymentVersionRef {
                deployment_name: "d".into(),
                build_id: "b".into(),
            },
        }));
        let before = fixture.complete(&fixture.source, vec![command]).await;
        let row = tokeira_storage::derive_operations(&before, ShardId(0))
            .unwrap()
            .remove(0);
        let slot = Arc::new(RwLock::new(None));
        let publisher = fixture
            .publisher()
            .with_worker_deployment_registry(slot.clone());
        let drive = || {
            publisher.drive_outbound_operation(
                row.clone(),
                super::driver::Attempt::capture(&fixture.owner, ShardId(0)).unwrap(),
                &fixture.owner,
            )
        };
        let error = drive().await.unwrap_err();
        assert!(
            error.to_string().contains("registry installation"),
            "{error}"
        );
        assert_eq!(state(&fixture.repo, before.run_key).await, before);

        if lose_seed_reply {
            let registry = crate::DeploymentRegistry::new(
                Arc::new(InMemoryStore::default()),
                Default::default(),
            );
            registry
                .register_polled_deployment(crate::RegisterPolledDeployment {
                    namespace_id: fixture.target.namespace_id,
                    deployment_name: tokeira_storage::DeploymentName("d".into()),
                    build_id: tokeira_storage::BuildId("b".into()),
                    task_queue: fixture.target.task_queue.0.clone(),
                    task_queue_type: tokeira_storage::DeploymentTaskQueueType::Workflow,
                    identity: "worker".into(),
                })
                .await
                .unwrap();
            *slot.write().unwrap() = Some(registry);
            fixture
                .repo
                .lose_child_seed_reply
                .store(true, Ordering::SeqCst);
            assert!(
                drive()
                    .await
                    .unwrap_err()
                    .to_string()
                    .contains("lost child seed")
            );
            let seeded = state(&fixture.repo, before.run_key).await;
            assert!(
                seeded
                    .outbound
                    .unwrap()
                    .child_seeds
                    .contains_key(&row.incarnation.key.initiating_event)
            );
        }
        *slot.write().unwrap() = Some(crate::DeploymentRegistry::new(
            Arc::new(InMemoryStore::default()),
            Default::default(),
        ));
        drive().await.unwrap();
        let after = state(&fixture.repo, before.run_key).await;
        assert!(after.children.is_empty());
        assert!(
            tokeira_storage::derive_operations(&after, ShardId(0))
                .unwrap()
                .is_empty()
        );
        assert!(fixture.repo.read_history(before.run_key, before.last_event_id, 10).await.unwrap().iter().any(|event|
            matches!(&event.kind, HistoryEventKind::StartChildWorkflowExecutionFailed {cause, ..} if cause == "INVALID_VERSIONING_OVERRIDE")
        ));
    }
}

async fn metadata_fixture(release: bool, retries: u32) -> Fixture {
    let mut fixture = Fixture::with_config(
        0,
        LaneConfig {
            max_occ_retries: retries,
            ..Default::default()
        },
    )
    .await;
    if release {
        fixture
            .create_confirmed_child_with_owed_release(ParentClosePolicy::Abandon)
            .await;
    } else {
        fixture
            .complete(&fixture.source, vec![fixture.child_command(Vec::new())])
            .await;
    }
    fixture
}

// Feature: outbound-dispatch-recovery, Property 22: A source's unrelated commits don't void its deliveries.
#[test]
fn child_metadata_retries_sibling_commits_within_the_attempt() {
    executor().block_on(Box::pin(async {
        for release in [false, true] {
            let fixture = metadata_fixture(release, 2).await;
            let before = state(&fixture.repo, fixture.source.run_key).await;
            let row = tokeira_storage::derive_operations(&before, ShardId(0))
                .unwrap()
                .remove(0);
            let mut concurrent = sibling_transition(&before);
            concurrent.next_state.root_workflow_id = Some(WorkflowId("fresh-root".into()));
            fixture
                .repo
                .metadata_before_commit
                .lock()
                .unwrap()
                .push_back(concurrent);
            let attempt = super::driver::Attempt::capture(&fixture.owner, ShardId(0)).unwrap();
            // One successful executor call is an advanced outcome; the driver
            // never sees the metadata OCC loss and never backs this attempt off.
            fixture
                .publisher()
                .drive_outbound_operation(row.clone(), attempt, &fixture.owner)
                .await
                .unwrap();
            assert_eq!(fixture.repo.metadata_commit_calls.load(Ordering::SeqCst), 2);
            let after = state(&fixture.repo, fixture.source.run_key).await;
            assert!(
                !tokeira_storage::derive_operations(&after, ShardId(0))
                    .unwrap()
                    .contains(&row)
            );
            if release {
                assert!(after.outbound.as_ref().unwrap().child_releases.is_empty());
            } else {
                let child = &after.children[&row.incarnation.key.initiating_event];
                let seed = &after.outbound.as_ref().unwrap().child_seeds[&child.initiated_event_id];
                assert_eq!(seed.root_workflow_id, Some(WorkflowId("fresh-root".into())));
                assert!(child.started_event_id.is_some());
                let target = state(
                    &fixture.repo,
                    RunKey::derive(
                        after.namespace_id,
                        &child.child_workflow_id,
                        seed.child_run_id,
                    ),
                )
                .await;
                assert_eq!(target.root_workflow_id, seed.root_workflow_id);
            }
            assert_eq!(fixture.repo.reconcile_calls.load(Ordering::SeqCst), 0);
        }
    }));
}

// Feature: outbound-dispatch-recovery, Property 22: A source's unrelated commits don't void its deliveries.
#[test]
fn child_metadata_retry_refuses_a_resolved_operation_without_writing() {
    executor().block_on(Box::pin(async {
        for release in [false, true] {
            let fixture = metadata_fixture(release, 2).await;
            let before = state(&fixture.repo, fixture.source.run_key).await;
            let row = tokeira_storage::derive_operations(&before, ShardId(0))
                .unwrap()
                .remove(0);
            let mut concurrent = sibling_transition(&before);
            if release {
                concurrent
                    .next_state
                    .outbound
                    .as_mut()
                    .unwrap()
                    .child_releases
                    .clear();
            } else {
                concurrent.next_state.children.clear();
            }
            let resolved = concurrent.next_state.clone();
            fixture
                .repo
                .metadata_before_commit
                .lock()
                .unwrap()
                .push_back(concurrent);
            let attempt = super::driver::Attempt::capture(&fixture.owner, ShardId(0)).unwrap();
            let error = fixture
                .publisher()
                .drive_outbound_operation(row, attempt, &fixture.owner)
                .await
                .unwrap_err();
            assert!(matches!(
                error.downcast_ref::<tokeira_storage::RecoveryError>(),
                Some(tokeira_storage::RecoveryError::Obsolete)
            ));
            assert_eq!(fixture.repo.metadata_commit_calls.load(Ordering::SeqCst), 1);
            assert_eq!(fixture.repo.reconcile_calls.load(Ordering::SeqCst), 1);
            assert_eq!(state(&fixture.repo, fixture.source.run_key).await, resolved);
            if !release {
                assert!(
                    fixture
                        .repo
                        .find_latest_run(fixture.target.namespace_id, &fixture.target.workflow_id)
                        .await
                        .unwrap()
                        .is_none()
                );
            }
        }
    }));
}

// Feature: outbound-dispatch-recovery, Property 22: A source's unrelated commits don't void its deliveries.
#[test]
fn child_metadata_retry_exhaustion_uses_the_lane_budget() {
    executor().block_on(Box::pin(async {
        for release in [false, true] {
            for retries in [0, 2] {
                let fixture = metadata_fixture(release, retries).await;
                let before = state(&fixture.repo, fixture.source.run_key).await;
                let row = tokeira_storage::derive_operations(&before, ShardId(0))
                    .unwrap()
                    .remove(0);
                let mut concurrent_state = before;
                for _ in 0..=retries {
                    let concurrent = sibling_transition(&concurrent_state);
                    concurrent_state = concurrent.next_state.clone();
                    fixture
                        .repo
                        .metadata_before_commit
                        .lock()
                        .unwrap()
                        .push_back(concurrent);
                }
                let attempt = super::driver::Attempt::capture(&fixture.owner, ShardId(0)).unwrap();
                let error = fixture
                    .publisher()
                    .drive_outbound_operation(row.clone(), attempt, &fixture.owner)
                    .await
                    .unwrap_err();
                assert!(
                    error
                        .to_string()
                        .contains("outbound transition did not apply: Conflict")
                );
                assert!(
                    error
                        .downcast_ref::<tokeira_storage::RecoveryError>()
                        .is_none(),
                    "ordinary errors remain retryable by the driver"
                );
                assert_eq!(
                    fixture.repo.metadata_commit_calls.load(Ordering::SeqCst),
                    retries as usize + 1
                );
                assert_eq!(
                    state(&fixture.repo, fixture.source.run_key).await,
                    concurrent_state
                );
                assert!(
                    tokeira_storage::derive_operations(&concurrent_state, ShardId(0))
                        .unwrap()
                        .contains(&row)
                );
            }
        }
    }));
}

// Feature: outbound-dispatch-recovery, Property 22: A source's unrelated commits don't void its deliveries.
#[test]
fn child_metadata_retry_adopts_the_committed_seed() {
    executor().block_on(Box::pin(async {
        let fixture = metadata_fixture(false, 2).await;
        let before = state(&fixture.repo, fixture.source.run_key).await;
        let row = tokeira_storage::derive_operations(&before, ShardId(0))
            .unwrap()
            .remove(0);
        let initiation = row.incarnation.key.initiating_event;
        let winning = tokeira_kernel::ChildStartSeed {
            child_run_id: RunId::new(),
            request_id: tokeira_types::RequestId("winning-seed".into()),
            prepared_at: before.started_at,
            parent_namespace_name: None,
            root_workflow_id: Some(before.workflow_id.clone()),
            root_run_id: Some(before.run_id),
            effective_priority: None,
            versioning_info: None,
        };
        let mut concurrent = sibling_transition(&before);
        concurrent
            .next_state
            .outbound
            .as_mut()
            .unwrap()
            .child_seeds
            .insert(initiation, winning.clone());
        fixture
            .repo
            .metadata_before_commit
            .lock()
            .unwrap()
            .push_back(concurrent);
        let attempt = super::driver::Attempt::capture(&fixture.owner, ShardId(0)).unwrap();
        fixture
            .publisher()
            .drive_outbound_operation(row, attempt, &fixture.owner)
            .await
            .unwrap();
        assert_eq!(fixture.repo.metadata_commit_calls.load(Ordering::SeqCst), 1);
        let after = state(&fixture.repo, fixture.source.run_key).await;
        assert_eq!(
            after.outbound.as_ref().unwrap().child_seeds[&initiation],
            winning
        );
        assert_eq!(
            after.children[&initiation].child_run_id,
            Some(winning.child_run_id)
        );
    }));
}

// Feature: outbound-dispatch-recovery, Property 22: A source's unrelated commits don't void its deliveries.
#[test]
fn obsolete_destination_after_current_pointer_moves_does_not_reconcile() {
    executor().block_on(Box::pin(async {
        let fixture = metadata_fixture(false, 2).await;
        let before = state(&fixture.repo, fixture.source.run_key).await;
        let row = tokeira_storage::derive_operations(&before, ShardId(0))
            .unwrap()
            .remove(0);
        let competing = BasicKernel
            .apply(LoadedRun::Absent, Command::Start(fixture.target.clone()))
            .unwrap();
        *fixture.repo.transition_before_destination.lock().unwrap() = Some(competing);
        let attempt = super::driver::Attempt::capture(&fixture.owner, ShardId(0)).unwrap();
        let error = fixture
            .publisher()
            .drive_outbound_operation(row.clone(), attempt, &fixture.owner)
            .await
            .unwrap_err();
        assert!(matches!(
            error.downcast_ref::<tokeira_storage::RecoveryError>(),
            Some(tokeira_storage::RecoveryError::Obsolete)
        ));
        let after = state(&fixture.repo, fixture.source.run_key).await;
        assert!(
            tokeira_storage::derive_operations(&after, ShardId(0))
                .unwrap()
                .contains(&row)
        );
        let seed =
            &after.outbound.as_ref().unwrap().child_seeds[&row.incarnation.key.initiating_event];
        let losing_child = RunKey::derive(
            after.namespace_id,
            &fixture.target.workflow_id,
            seed.child_run_id,
        );
        assert_eq!(
            fixture.repo.load_run(losing_child).await.unwrap(),
            LoadedRun::Absent
        );
        assert_eq!(fixture.repo.reconcile_calls.load(Ordering::SeqCst), 0);
    }));
}

fn check_external_delivery_survives_lost_publication(
    seed: u64,
    cancel: bool,
    cuts: u8,
) -> proptest::test_runner::TestCaseResult {
    executor().block_on(async {
        let fixture = Fixture::new(seed).await;
        applied(
            fixture
                .lane
                .submit(
                    fixture.target.run_key,
                    Command::Start(fixture.target.clone()),
                )
                .await
                .unwrap(),
        );
        let command = if cancel {
            WorkflowCommand::RequestCancelExternalWorkflowExecution {
                reason: String::new(),
                child_workflow_only: false,
                target_namespace_id: fixture.target.namespace_id,
                target_namespace: None,
                target_workflow_id: fixture.target.workflow_id.clone(),
                target_run_id: None,
                control: "control".into(),
            }
        } else {
            WorkflowCommand::SignalExternalWorkflowExecution {
                child_workflow_only: false,
                target_namespace_id: fixture.target.namespace_id,
                target_namespace: None,
                target_workflow_id: fixture.target.workflow_id.clone(),
                target_run_id: None,
                signal_name: "recover".into(),
                input: Payloads::default(),
                header: None,
                control: "control".into(),
            }
        };
        fixture.complete(&fixture.source, vec![command]).await;
        fixture.repo.lose_outbound_reply.store(
            if cuts & 1 != 0 { 8 } else { 0 } | if cuts & 2 != 0 { 32 } else { 0 },
            Ordering::SeqCst,
        );
        fixture
            .repo
            .fail_outbound_before
            .store(if cuts & 4 != 0 { 32 } else { 0 }, Ordering::SeqCst);
        let _restarted = fixture.restart().await;
        let history = fixture
            .repo
            .read_history(fixture.target.run_key, 0, 64)
            .await
            .unwrap();
        let delivered = history
            .iter()
            .filter(|event| {
                if cancel {
                    matches!(
                        event.kind,
                        HistoryEventKind::WorkflowExecutionCancelRequested { .. }
                    )
                } else {
                    matches!(
                        event.kind,
                        HistoryEventKind::WorkflowExecutionSignaled { .. }
                    )
                }
            })
            .count();
        prop_assert_eq!(
            delivered,
            1,
            "committed external operation was lost after restart (cancel={})",
            cancel
        );
        let source = state(&fixture.repo, fixture.source.run_key).await;
        prop_assert!(
            source.pending_external_signals.is_empty()
                && source.pending_external_cancels.is_empty()
        );
        Ok(())
    })
}

async fn nexus_before_restart(seed: u64, cancel: bool, timeout: Option<Duration>) -> Fixture {
    let fixture = Fixture::new(seed).await;
    let pending = fixture
        .complete(
            &fixture.source,
            vec![WorkflowCommand::ScheduleNexusOperation {
                operation_id: "operation".into(),
                endpoint: "exploration".into(),
                service: "service".into(),
                operation: "operation".into(),
                input: Payloads::default(),
                schedule_to_close_timeout: None,
                schedule_to_start_timeout: timeout.filter(|_| !cancel),
                start_to_close_timeout: timeout.filter(|_| cancel),
            }],
        )
        .await;
    if cancel {
        let scheduled_event_id = pending.pending_nexus_operations["operation"].scheduled_event_id;
        applied(
            fixture
                .lane
                .submit(
                    fixture.source.run_key,
                    Command::NexusOperationResolved(NexusOperationResolvedRequest {
                        expected_attempt: None,
                        operation_id: "operation".into(),
                        scheduled_event_id,
                        resolution: NexusResolution::Started {
                            operation_token: "token".into(),
                            links: Vec::new(),
                        },
                        now: fixture.source.now,
                    }),
                )
                .await
                .unwrap(),
        );
        fixture
            .complete(
                &fixture.source,
                vec![WorkflowCommand::CancelNexusOperation { scheduled_event_id }],
            )
            .await;
    }
    fixture.repo.single_event_reads.store(0, Ordering::SeqCst);
    fixture
}

#[tokio::test(start_paused = true)]
async fn breaker_wait_preserves_attempt_and_deadline_or_recovers_once() {
    for (cancel, expires) in [(false, true), (false, false), (true, false)] {
        let fixture = nexus_before_restart(1, cancel, expires.then(|| Duration::seconds(10))).await;
        let clock = Arc::new(WorkerClock(Mutex::new(fixture.source.now)));
        let client = Arc::new(NexusClient::default());
        let runtime = fixture
            .build_target(
                client.clone(),
                NexusEndpointSpecTarget::External {
                    url: "https://nexus.example.test".into(),
                },
                clock.clone(),
            )
            .await;
        let broker = runtime.nexus_task_broker();
        let key = crate::circuit_breaker::Destination::nexus(
            fixture.source.namespace_id,
            "exploration",
            cancel,
        );
        for _ in 0..6 {
            broker
                .breakers
                .admit(key.clone(), fixture.source.now)
                .unwrap()
                .finish(true, fixture.source.now);
        }
        let run = fixture.source.run_key;
        let before = state(&fixture.repo, run).await;
        let runtime = Fixture::advance_after_restart(runtime).await;
        let held = state(&fixture.repo, run).await;
        assert_eq!(
            client.starts.load(Ordering::SeqCst) + client.cancels.load(Ordering::SeqCst),
            0
        );
        assert_eq!(
            held.pending_nexus_operations,
            before.pending_nexus_operations
        );
        assert_eq!(held.last_event_id, before.last_event_id);
        assert_eq!(fixture.repo.single_event_reads.load(Ordering::SeqCst), 0);
        *clock.0.lock().unwrap() += Duration::seconds(if expires { 10 } else { 61 });
        let _runtime = Fixture::advance_after_restart(runtime).await;
        let after = state(&fixture.repo, run).await;
        assert_eq!(
            client.starts.load(Ordering::SeqCst),
            usize::from(!expires && !cancel)
        );
        assert_eq!(client.cancels.load(Ordering::SeqCst), usize::from(cancel));
        if !cancel {
            assert!(after.pending_nexus_operations.is_empty());
        }
        assert_eq!(broker.breakers.blocked(&key), expires);
    }
}

#[tokio::test(start_paused = true)]
async fn breaker_holds_callback_paths_on_one_host_without_changing_the_attempt() {
    let mut fixture = Fixture::new(1).await;
    let run = fixture.target.run_key;
    let ns = fixture.target.namespace_id;
    fixture.target.completion_callbacks = vec![tokeira_kernel::CompletionCallback {
        spec: tokeira_kernel::CallbackSpec::Nexus {
            url: "https://example.test/second".into(),
            header: Default::default(),
        },
        links: Vec::new(),
        trigger: tokeira_kernel::CallbackTrigger::WorkflowClosed,
        registration_time: None,
        state: tokeira_kernel::CallbackState::Standby,
        attempt: 0,
        last_attempt_failure: None,
        last_attempt_complete_time: None,
        next_attempt_at: None,
    }];
    applied(
        fixture
            .lane
            .submit(run, Command::Start(fixture.target.clone()))
            .await
            .unwrap(),
    );
    let before = fixture
        .complete(
            &fixture.target,
            vec![WorkflowCommand::CompleteWorkflow {
                result: Payloads::default(),
            }],
        )
        .await;
    let client = Arc::new(HeldCallbackClient::default());
    let runtime = TokeiraRuntime::new_with_nexus_config(
        fixture.repo.clone(),
        RuntimeConfig::default(),
        NexusEndpointRegistry::default(),
        Arc::new(NexusClient::default()),
        NexusCompletionDeps {
            client: client.clone(),
            ..Default::default()
        },
    );
    let broker = runtime.nexus_task_broker();
    let key = crate::circuit_breaker::Destination::callback(ns, "https://example.test/first");
    let now = OffsetDateTime::now_utc();
    for _ in 0..6 {
        broker
            .breakers
            .admit(key.clone(), now)
            .unwrap()
            .finish(true, now);
    }
    let _runtime = Fixture::advance_after_restart(runtime).await;
    assert!(client.calls.lock().unwrap().is_empty());
    let held = state(&fixture.repo, run).await;
    assert_eq!(held.completion_callbacks, before.completion_callbacks);
    assert_eq!(
        held.completion_callbacks[0].state,
        tokeira_kernel::CallbackState::Scheduled
    );
    assert_eq!(held.last_event_id, before.last_event_id);
}

#[tokio::test(start_paused = true)]
async fn below_minimum_skips_the_scheduled_event_read_on_restart() {
    for cancel in [false, true] {
        let fixture = nexus_before_restart(1, cancel, Some(Duration::milliseconds(1400))).await;
        let client = Arc::new(NexusClient::default());
        let _restarted = fixture.restart_with_nexus(client.clone()).await;
        let source = state(&fixture.repo, fixture.source.run_key).await;
        if cancel {
            assert_eq!(
                source.pending_nexus_operations["operation"]
                    .cancellation
                    .as_ref()
                    .unwrap()
                    .state,
                tokeira_kernel::NexusOperationCancellationState::Failed
            );
        } else {
            assert!(source.pending_nexus_operations.is_empty());
        }
        assert_eq!(client.starts.load(Ordering::SeqCst), 0);
        assert_eq!(client.cancels.load(Ordering::SeqCst), 0);
        assert_eq!(fixture.repo.single_event_reads.load(Ordering::SeqCst), 0);
    }
}

#[tokio::test]
async fn retryable_cancel_after_close_deadline_still_records_backoff() {
    let fixture = nexus_before_restart(1, true, None).await;
    let mut source = state(&fixture.repo, fixture.source.run_key).await;
    let op = source
        .pending_nexus_operations
        .get_mut("operation")
        .unwrap();
    op.schedule_to_close_timeout = Some(Duration::seconds(2));
    let now = op.scheduled_at + Duration::seconds(3);
    let c = op.cancellation.as_ref().unwrap();
    let failure = tokeira_proto::failure::Failure {
        message: "temporarily unavailable".into(),
        ..Default::default()
    };
    let request = tokeira_kernel::NexusCancellationAttemptedRequest {
        operation_id: op.operation_id.clone(),
        scheduled_event_id: op.scheduled_event_id,
        requested_event_id: c.requested_event_id,
        expected_attempt: c.attempt,
        outcome: crate::cancellation_failure_outcome(
            &tokeira_types::RandomIdentities,
            op,
            failure.clone(),
            true,
            now,
        ),
        now,
    };
    let transition = BasicKernel
        .apply(
            LoadedRun::Existing(source),
            Command::NexusCancellationAttempted(request),
        )
        .unwrap();
    assert!(transition.history_events.is_empty());
    let saved = transition.next_state.pending_nexus_operations["operation"]
        .cancellation
        .as_ref()
        .unwrap();
    assert_eq!(
        saved.state,
        tokeira_kernel::NexusOperationCancellationState::BackingOff
    );
    assert!(
        (Duration::milliseconds(800)..Duration::SECOND)
            .contains(&(saved.next_attempt_at.unwrap() - now))
    );
    assert_eq!(
        saved.last_attempt_failure,
        Some(tokeira_proto::conversions::common::failure_to_payload(
            &failure
        ))
    );
    assert_eq!(saved.attempt, 1);
}

#[tokio::test(start_paused = true)]
async fn expired_worker_offer_balances_demand_once_with_or_without_poll() {
    for poll in [false, true] {
        let fixture = nexus_before_restart(1, true, None).await;
        let source = state(&fixture.repo, fixture.source.run_key).await;
        let row = tokeira_storage::derive_operations(&source, ShardId(0))
            .unwrap()
            .into_iter()
            .find(|r| r.incarnation.key.kind == tokeira_kernel::OperationKind::NexusCancel)
            .unwrap();
        let attempt =
            crate::outbound::driver::Attempt::capture(&fixture.owner, ShardId(0)).unwrap();
        let delivery = crate::NexusDeliveryAuthority::new(
            row.clone(),
            attempt,
            fixture.source.now,
            std::time::Duration::from_secs(2),
        );
        let broker = crate::NexusTaskBroker::default();
        let metrics = crate::WorkerComputeQueueMetrics::default();
        broker.set_worker_compute_queue_metrics(metrics.clone());
        let key = crate::NexusQueueKey::from_version(
            source.namespace_id,
            TaskQueueName("q".into()),
            Some(&tokeira_kernel::WorkerDeploymentVersionRef {
                deployment_name: "deployment".into(),
                build_id: "build".into(),
            }),
        );
        broker
            .publish_recoverable_workflow(
                crate::nexus::NexusDispatch::fixed(key.clone()),
                source.run_key,
                "operation".into(),
                row.incarnation.key.initiating_event,
                crate::NexusWorkflowAttempt {
                    generation: 0,
                    requested_event_id: Some(row.incarnation.requested_event),
                },
                crate::NexusTaskRequest::CancelOperation {
                    endpoint: "endpoint".into(),
                    service: "service".into(),
                    operation: "operation".into(),
                    operation_id: "operation".into(),
                    operation_token: "token".into(),
                },
                delivery.clone(),
                Default::default(),
            )
            .await;
        tokio::time::advance(std::time::Duration::from_secs(1)).await;
        if poll {
            assert!(
                broker
                    .poll_versioned(key.clone(), std::time::Duration::ZERO)
                    .await
                    .is_none()
            );
        }
        assert_eq!(
            broker.workflow_delivery(&row).await.as_ref(),
            Some(&delivery)
        );
        broker.retire_delivery(&delivery).await;
        assert!(broker.workflow_delivery(&row).await.is_none());
        assert_eq!(broker.route_counts().await, (0, 0));
        let counts = *metrics.snapshot().values().next().unwrap();
        assert_eq!((counts.adds, counts.removals, counts.dispatches), (1, 1, 0));
    }
}

#[derive(Debug)]
struct HistoryReadClock {
    repo: Arc<Repository>,
    now: OffsetDateTime,
    cost: Duration,
}

impl tokeira_clock::Clock for HistoryReadClock {
    fn now(&self) -> OffsetDateTime {
        if self.repo.single_event_reads.load(Ordering::SeqCst) == 0 {
            self.now
        } else {
            self.now + self.cost
        }
    }
}

#[tokio::test(start_paused = true)]
async fn history_read_can_exhaust_start_and_cancel_budgets() {
    for cancel in [false, true] {
        let fixture = nexus_before_restart(1, cancel, Some(Duration::seconds(2))).await;
        let client = Arc::new(NexusClient::default());
        let clock = Arc::new(HistoryReadClock {
            repo: fixture.repo.clone(),
            now: fixture.source.now,
            cost: Duration::milliseconds(501),
        });
        let _runtime = fixture
            .restart_target(
                client.clone(),
                NexusEndpointSpecTarget::External {
                    url: "https://nexus.example.test".into(),
                },
                clock,
            )
            .await;
        let source = state(&fixture.repo, fixture.source.run_key).await;
        if cancel {
            assert_eq!(
                source.pending_nexus_operations["operation"]
                    .cancellation
                    .as_ref()
                    .unwrap()
                    .state,
                tokeira_kernel::NexusOperationCancellationState::Failed
            );
        } else {
            assert!(source.pending_nexus_operations.is_empty());
        }
        assert_eq!(fixture.repo.single_event_reads.load(Ordering::SeqCst), 1);
        assert_eq!(client.starts.load(Ordering::SeqCst), 0);
        assert_eq!(client.cancels.load(Ordering::SeqCst), 0);
    }
}

#[derive(Debug)]
struct WorkerClock(Mutex<OffsetDateTime>);

impl tokeira_clock::Clock for WorkerClock {
    fn now(&self) -> OffsetDateTime {
        *self.0.lock().unwrap()
    }
}

impl Fixture {
    async fn restart_worker(&self, clock: Arc<WorkerClock>) -> TokeiraRuntime<Repository> {
        self.restart_target(
            Arc::new(NexusClient::default()),
            NexusEndpointSpecTarget::Worker {
                namespace_name: "caller".into(),
                namespace_id: self.source.namespace_id.0.to_string(),
                task_queue: "worker".into(),
            },
            clock,
        )
        .await
    }

    fn run_timeout(&self) -> Command {
        Command::WorkflowExecutionTimedOut(tokeira_kernel::WorkflowExecutionTimedOutRequest {
            timeout_type: tokeira_kernel::WorkflowTimeoutType::RunTimeout,
            retry_state: tokeira_kernel::RetryState::RetryPolicyNotSet,
            new_execution_run_id: None,
            now: self.source.now + Duration::seconds(8),
        })
    }
}

#[tokio::test(start_paused = true)]
async fn breaker_worker_probe_releases_on_loss_and_settles_only_once() {
    for end in [
        "run",
        "operation",
        "ownership",
        "shutdown",
        "expiry",
        "malformed handler failure",
        "success",
    ] {
        let fixture = nexus_before_restart(1, false, None).await;
        let now = fixture.source.now;
        let clock = Arc::new(WorkerClock(Mutex::new(now)));
        let ns = fixture.source.namespace_id;
        let runtime = fixture
            .build_target(
                Arc::new(NexusClient::default()),
                NexusEndpointSpecTarget::Worker {
                    namespace_name: "caller".into(),
                    namespace_id: ns.0.to_string(),
                    task_queue: "worker".into(),
                },
                clock.clone(),
            )
            .await;
        let broker = runtime.nexus_task_broker();
        let key = crate::circuit_breaker::Destination::nexus(ns, "exploration", false);
        let then = now - Duration::seconds(61);
        for _ in 0..6 {
            broker
                .breakers
                .admit(key.clone(), then)
                .unwrap()
                .finish(true, then);
        }
        let mut runtime = Fixture::advance_after_restart(runtime).await;
        let task = broker
            .poll(
                ns,
                TaskQueueName("worker".into()),
                std::time::Duration::ZERO,
            )
            .await
            .unwrap();
        let Some(crate::NexusTaskCorrelation::Workflow {
            authority: Some(delivery),
            ..
        }) = broker.correlation(&task.token.task_id).await
        else {
            panic!("worker delivery")
        };
        assert!(broker.nexus_blocked(ns, "exploration", false));
        assert!(!crate::NexusTaskBroker::default().nexus_blocked(ns, "exploration", false));
        assert!(broker.breakers.admit(key.clone(), now).is_err());
        let run = fixture.source.run_key;
        match end {
            "run" => {
                applied(runtime.submit(run, fixture.run_timeout()).await.unwrap());
            }
            "operation" => {
                applied(
                    runtime
                        .submit(
                            run,
                            Command::NexusOperationResolved(NexusOperationResolvedRequest {
                                expected_attempt: None,
                                operation_id: "operation".into(),
                                scheduled_event_id: delivery.row.incarnation.key.initiating_event,
                                resolution: NexusResolution::TimedOut {
                                    timeout_type: tokeira_kernel::NexusTimeoutType::ScheduleToClose,
                                },
                                now,
                            }),
                        )
                        .await
                        .unwrap(),
                );
            }
            "ownership" => {
                delivery.attempt.acquisition.cancel.cancel();
                let _runtime = Fixture::advance_after_restart(runtime).await;
            }
            "shutdown" => {
                runtime.shutdown_handle().begin_shutdown();
                runtime.shutdown_nexus_timeout_scanner().await.unwrap();
            }
            "expiry" => {
                *clock.0.lock().unwrap() += Duration::seconds(10);
                let _runtime = Fixture::advance_after_restart(runtime).await;
                assert!(
                    broker
                        .breakers
                        .admit(key.clone(), now + Duration::seconds(11))
                        .is_err()
                );
                let probe = broker
                    .breakers
                    .admit(key.clone(), now + Duration::seconds(70))
                    .unwrap();
                delivery.report_destination(false, now);
                assert!(broker.breakers.blocked(&key));
                probe.finish(false, now);
                continue;
            }
            "malformed handler failure" => {
                broker.consume(&task.token.task_id).await.unwrap();
                delivery.report_destination(true, now);
                assert!(
                    !runtime
                        .resolve_nexus_worker_result(
                            delivery,
                            crate::NexusWorkerResult::ConversionFailed("nested failure".into()),
                        )
                        .await
                        .unwrap()
                );
                assert!(broker.breakers.admit(key.clone(), now).is_err());
                assert!(
                    broker
                        .breakers
                        .admit(key, now + Duration::seconds(61))
                        .is_ok()
                );
                continue;
            }
            "success" => {
                broker.consume(&task.token.task_id).await.unwrap();
                assert!(
                    runtime
                        .resolve_nexus_worker_result(
                            delivery.clone(),
                            crate::NexusWorkerResult::Start(NexusResolution::Completed {
                                result: Payloads::default(),
                                links: Vec::new()
                            })
                        )
                        .await
                        .unwrap()
                );
                assert!(!broker.breakers.blocked(&key));
            }
            _ => unreachable!(),
        }
        let probe = broker.breakers.admit(key.clone(), now).expect(end);
        delivery.report_destination(true, now);
        probe.finish(false, now);
        assert!(!broker.breakers.blocked(&key));
    }
}

#[tokio::test(start_paused = true)]
async fn run_and_operation_timeouts_retire_only_unpolled_worker_routes() {
    for operation_timer in [false, true] {
        for poll in [false, true] {
            let fixture =
                nexus_before_restart(1, false, operation_timer.then(|| Duration::seconds(10)))
                    .await;
            let clock = Arc::new(WorkerClock(Mutex::new(fixture.source.now)));
            let runtime = fixture.restart_worker(clock.clone()).await;
            let broker = runtime.nexus_task_broker();
            assert_eq!(broker.route_counts().await, (1, 1));
            let task = if poll {
                let task = broker
                    .poll(
                        fixture.source.namespace_id,
                        TaskQueueName("worker".into()),
                        std::time::Duration::ZERO,
                    )
                    .await
                    .unwrap();
                assert_eq!(broker.route_counts().await, (1, 0));
                Some(task)
            } else {
                None
            };
            let run = fixture.source.run_key;
            let command = if operation_timer {
                let state = state(&fixture.repo, run).await;
                Command::NexusOperationResolved(NexusOperationResolvedRequest {
                    expected_attempt: None,
                    operation_id: "operation".into(),
                    scheduled_event_id: state.pending_nexus_operations["operation"]
                        .scheduled_event_id,
                    resolution: NexusResolution::TimedOut {
                        timeout_type: tokeira_kernel::NexusTimeoutType::ScheduleToStart,
                    },
                    now: fixture.source.now + Duration::seconds(10),
                })
            } else {
                fixture.run_timeout()
            };
            let saved = applied(runtime.submit(run, command).await.unwrap());
            assert!(saved.pending_nexus_operations.is_empty());
            assert_eq!(saved.is_open(), operation_timer);
            assert_eq!(broker.route_counts().await, (usize::from(poll), 0));
            *clock.0.lock().unwrap() += Duration::seconds(20);
            tokio::time::advance(std::time::Duration::from_secs(20)).await;
            let runtime = Fixture::advance_after_restart(runtime).await;
            // The driver has seen by now that the row is gone, so the next sweep drops
            // the route.
            *clock.0.lock().unwrap() += Duration::seconds(1);
            let _runtime = Fixture::advance_after_restart(runtime).await;
            assert_eq!(broker.route_counts().await, (0, 0));
            if let Some(task) = task {
                assert!(broker.consume(&task.token.task_id).await.is_none());
            }
        }
    }
}

#[tokio::test(start_paused = true)]
async fn lost_close_notification_sweeps_worker_routes_without_a_new_publish() {
    for poll in [false, true] {
        let fixture = nexus_before_restart(1, false, None).await;
        let clock = Arc::new(WorkerClock(Mutex::new(fixture.source.now)));
        let runtime = fixture.restart_worker(clock.clone()).await;
        let broker = runtime.nexus_task_broker();
        if poll {
            broker
                .poll(
                    fixture.source.namespace_id,
                    TaskQueueName("worker".into()),
                    std::time::Duration::ZERO,
                )
                .await
                .unwrap();
        }
        let run = fixture.source.run_key;
        let closed = BasicKernel
            .apply(
                fixture.repo.load_run(run).await.unwrap(),
                fixture.run_timeout(),
            )
            .unwrap();
        applied(
            fixture
                .repo
                .inner
                .commit_transition(run, closed, tokeira_storage::WriteFence::Unfenced)
                .await
                .unwrap(),
        );
        assert_eq!(broker.route_counts().await, (1, usize::from(!poll)));
        *clock.0.lock().unwrap() += Duration::seconds(20);
        tokio::time::advance(std::time::Duration::from_secs(20)).await;
        let runtime = Fixture::advance_after_restart(runtime).await;
        // The driver has seen by now that the row is gone, so the next sweep drops the
        // route.
        *clock.0.lock().unwrap() += Duration::seconds(1);
        let _runtime = Fixture::advance_after_restart(runtime).await;
        assert_eq!(broker.route_counts().await, (0, 0));
    }
}

#[tokio::test(start_paused = true)]
async fn worker_expiry_losing_to_a_new_incarnation_retires_only_the_old_delivery() {
    let fixture = nexus_before_restart(1, false, None).await;
    let clock = Arc::new(WorkerClock(Mutex::new(fixture.source.now)));
    let runtime = fixture.restart_worker(clock).await;
    let broker = runtime.nexus_task_broker();
    let run = fixture.source.run_key;
    let source = state(&fixture.repo, run).await;
    let scheduled_event_id = source.pending_nexus_operations["operation"].scheduled_event_id;
    let competing = BasicKernel
        .apply(
            LoadedRun::Existing(source),
            Command::NexusOperationResolved(NexusOperationResolvedRequest {
                operation_id: "operation".into(),
                scheduled_event_id,
                expected_attempt: Some(0),
                resolution: NexusResolution::AttemptFailed {
                    completed_at: fixture.source.now,
                    failure: Payload {
                        data: b"winner".to_vec(),
                        metadata: Default::default(),
                        external_payloads: Vec::new(),
                    },
                    next_attempt_at: fixture.source.now + Duration::minutes(1),
                },
                now: fixture.source.now,
            }),
        )
        .unwrap();
    *fixture
        .repo
        .source_transition_before_outcome
        .lock()
        .unwrap() = Some(competing);
    assert_eq!(broker.route_counts().await, (1, 1));
    tokio::time::advance(std::time::Duration::from_secs(2)).await;
    let _runtime = Fixture::advance_after_restart(runtime).await;
    let source = state(&fixture.repo, run).await;
    let pending = &source.pending_nexus_operations["operation"];
    assert_eq!(pending.attempt, 1);
    assert_eq!(
        pending.last_attempt_failure.as_ref().unwrap().data,
        b"winner"
    );
    assert_eq!(broker.route_counts().await, (0, 0));
}

#[tokio::test(start_paused = true)]
async fn unpolled_worker_backs_off_after_one_read_per_attempt() {
    assert_worker_timeout(false).await;
}

#[tokio::test(start_paused = true)]
async fn polled_worker_without_a_reply_records_an_upstream_timeout() {
    assert_worker_timeout(true).await;
}

async fn assert_worker_timeout(poll: bool) {
    for cancel in [false, true] {
        let recorder = metrics_util::debugging::DebuggingRecorder::new();
        let _metrics = metrics::set_default_local_recorder(&recorder);
        let fixture = nexus_before_restart(1, cancel, None).await;
        let ns = fixture.source.namespace_id;
        let clock = Arc::new(WorkerClock(Mutex::new(fixture.source.now)));
        let runtime = fixture.restart_worker(clock.clone()).await;
        let broker = runtime.nexus_task_broker();
        assert_eq!(broker.route_counts().await, (1, 1));
        assert_eq!(fixture.repo.single_event_reads.load(Ordering::SeqCst), 1);
        let task = if poll {
            Some(
                broker
                    .poll(
                        ns,
                        TaskQueueName("worker".into()),
                        std::time::Duration::ZERO,
                    )
                    .await
                    .unwrap(),
            )
        } else {
            None
        };
        let deadline = fixture.source.now + Duration::seconds(9);
        *clock.0.lock().unwrap() = deadline + Duration::milliseconds(750);
        tokio::time::advance(std::time::Duration::from_secs(9)).await;
        assert!(
            broker
                .poll(
                    ns,
                    TaskQueueName("worker".into()),
                    std::time::Duration::ZERO
                )
                .await
                .is_none()
        );
        if let Some(task) = task {
            assert!(broker.consume(&task.token.task_id).await.is_none());
        }
        let _runtime = Fixture::advance_after_restart(runtime).await;
        let source = state(&fixture.repo, fixture.source.run_key).await;
        let op = &source.pending_nexus_operations["operation"];
        let (attempt, failure, next) = if cancel {
            let c = op.cancellation.as_ref().unwrap();
            assert_eq!(
                c.state,
                tokeira_kernel::NexusOperationCancellationState::BackingOff
            );
            assert_eq!(c.last_attempt_complete_time, Some(deadline));
            (c.attempt, &c.last_attempt_failure, c.next_attempt_at)
        } else {
            assert!(!op.started);
            assert_eq!(op.last_attempt_complete_time, Some(deadline));
            (op.attempt, &op.last_attempt_failure, op.next_attempt_at)
        };
        assert_eq!(attempt, 1);
        assert!(
            (Duration::milliseconds(800)..Duration::SECOND).contains(&(next.unwrap() - deadline))
        );
        let failure =
            tokeira_proto::conversions::common::payload_to_failure(failure.as_ref().unwrap());
        assert_eq!(failure.message, "upstream timeout");
        assert!(failure.cause.is_none());
        assert!(
            matches!(failure.failure_info, Some(tokeira_proto::failure::failure::FailureInfo::NexusHandlerFailureInfo(info))
            if info.r#type == "UPSTREAM_TIMEOUT" && info.retry_behavior == 0)
        );
        assert_eq!(
            fixture.repo.single_event_reads.load(Ordering::SeqCst),
            attempt as usize
        );
        let method = if cancel {
            "CancelOperation"
        } else {
            "StartOperation"
        };
        assert!(
            recorder
                .snapshotter()
                .snapshot()
                .into_vec()
                .iter()
                .any(|(key, _, _, value)| {
                    let labels = key
                        .key()
                        .labels()
                        .map(|l| (l.key(), l.value()))
                        .collect::<std::collections::BTreeMap<_, _>>();
                    key.key().name() == crate::metrics::NEXUS_OUTBOUND_REQUESTS_TOTAL
                        && labels["outcome"] == "handler-error:UPSTREAM_TIMEOUT"
                        && labels["method"] == method
                        && labels["failure_source"] == "worker"
                        && *value == metrics_util::debugging::DebugValue::Counter(1)
                })
        );
    }
}

fn check_untimed_nexus_survives_lost_publication(
    seed: u64,
    cancel: bool,
    cuts: u8,
) -> proptest::test_runner::TestCaseResult {
    executor().block_on(async {
        let fixture = nexus_before_restart(seed, cancel, None).await;
        let client = Arc::new(NexusClient::default());
        let bit = if cancel { 128 } else { 64 };
        fixture
            .repo
            .lose_outbound_reply
            .store(if cuts & 1 != 0 { bit } else { 0 }, Ordering::SeqCst);
        fixture
            .repo
            .fail_outbound_before
            .store(if cuts & 2 != 0 { bit } else { 0 }, Ordering::SeqCst);
        let _restarted = fixture.restart_with_nexus(client.clone()).await;
        let attempts = if cancel {
            client.cancels.load(Ordering::SeqCst)
        } else {
            client.starts.load(Ordering::SeqCst)
        };
        prop_assert_eq!(
            fixture.repo.single_event_reads.load(Ordering::SeqCst),
            attempts
        );
        prop_assert!(
            attempts > 0,
            "untimed Nexus first attempt was lost (cancel={})",
            cancel
        );
        let source = state(&fixture.repo, fixture.source.run_key).await;
        if cancel {
            prop_assert_eq!(
                source.pending_nexus_operations["operation"]
                    .cancellation
                    .as_ref()
                    .unwrap()
                    .state,
                tokeira_kernel::NexusOperationCancellationState::Succeeded
            );
        } else {
            prop_assert!(source.pending_nexus_operations.is_empty());
        }
        Ok(())
    })
}

fn check_close_obligation_survives_lost_publication(
    seed: u64,
    close_child: bool,
    retirement_loss: u8,
) -> proptest::test_runner::TestCaseResult {
    executor().block_on(async {
        let mut fixture = Fixture::new(seed).await;
        fixture.create_confirmed_child().await;
        let closing = if close_child {
            &fixture.target
        } else {
            &fixture.source
        };
        fixture
            .complete(
                closing,
                vec![WorkflowCommand::CompleteWorkflow {
                    result: Payloads::default(),
                }],
            )
            .await;
        fixture.repo.lose_outbound_reply.store(16, Ordering::SeqCst);
        fixture
            .repo
            .lose_retirement
            .store(retirement_loss, Ordering::SeqCst);
        let _restarted = fixture.restart().await;
        let settled = if close_child {
            fixture
                .repo
                .read_history(fixture.source.run_key, 0, 64)
                .await
                .unwrap()
                .iter()
                .any(|event| {
                    matches!(
                        event.kind,
                        HistoryEventKind::ChildWorkflowExecutionCompleted { .. }
                    )
                })
        } else {
            state(&fixture.repo, fixture.target.run_key).await.status
                == tokeira_types::ExecutionStatus::Terminated
        };
        prop_assert!(
            settled,
            "committed close obligation was lost (child-result={})",
            close_child
        );
        prop_assert!(
            fixture
                .repo
                .read_intent_page(ShardId(0), tokeira_storage::ScanBound::Capture, None, 100)
                .await
                .unwrap()
                .rows
                .is_empty()
        );
        let history = fixture
            .repo
            .read_history(
                if close_child {
                    fixture.source.run_key
                } else {
                    fixture.target.run_key
                },
                0,
                100,
            )
            .await
            .unwrap();
        prop_assert_eq!(
            history
                .iter()
                .filter(|event| if close_child {
                    matches!(
                        event.kind,
                        HistoryEventKind::ChildWorkflowExecutionCompleted { .. }
                    )
                } else {
                    matches!(
                        event.kind,
                        HistoryEventKind::WorkflowExecutionTerminated { .. }
                    )
                })
                .count(),
            1
        );
        Ok(())
    })
}

fn check_refused_reset_leaves_all_participants_unchanged(
    seed: u64,
    distinct_current: bool,
) -> proptest::test_runner::TestCaseResult {
    executor().block_on(async {
        let fixture = Fixture::new(seed).await;
        fixture
            .complete(
                &fixture.source,
                if distinct_current {
                    vec![WorkflowCommand::CompleteWorkflow {
                        result: Payloads::default(),
                    }]
                } else {
                    Vec::new()
                },
            )
            .await;
        let mut current = fixture.source.clone();
        if distinct_current {
            current.run_id = RunId(uuid::Uuid::from_u128(u128::from(seed) * 8 + 3));
            current.run_key =
                RunKey::derive(current.namespace_id, &current.workflow_id, current.run_id);
            current.request.request_id.0 = "new-current".into();
            applied(
                fixture
                    .lane
                    .submit(current.run_key, Command::Start(current.clone()))
                    .await
                    .unwrap(),
            );
        }
        let runtime = fixture.restart().await;
        let before_base = fixture.repo.load_run(fixture.source.run_key).await.unwrap();
        let before_current = fixture.repo.load_run(current.run_key).await.unwrap();
        let history = fixture
            .repo
            .read_history(fixture.source.run_key, 0, 64)
            .await
            .unwrap();
        let fork_event_id = history
            .iter()
            .find(|event| matches!(event.kind, HistoryEventKind::WorkflowTaskCompleted { .. }))
            .unwrap()
            .event_id;
        fixture.repo.fail_reset.store(true, Ordering::SeqCst);
        let result = runtime
            .reset_workflow(
                ExecutionRef {
                    namespace_id: fixture.source.namespace_id,
                    workflow_id: fixture.source.workflow_id.clone(),
                    run_id: Some(fixture.source.run_id),
                },
                tokeira_kernel::ResetRequest {
                    fork_event_id,
                    new_run_id: RunId(uuid::Uuid::from_u128(u128::from(seed) * 8 + 4)),
                    reapply_exclude_signal: false,
                    reapply_exclude_update: false,
                    reapply_exclude_nexus: false,
                    reapply_exclude_all: false,
                    post_reset_options: Vec::new(),
                    expected_current_run_key: None,
                    reason: "exploration".into(),
                    request: RequestContext::unattributed(fixture.source.now),
                    now: fixture.source.now,
                },
            )
            .await;
        prop_assert!(
            result.is_err(),
            "injected reset preparation failure must reach caller"
        );
        prop_assert_eq!(
            fixture.repo.load_run(fixture.source.run_key).await.unwrap(),
            before_base,
            "failed reset changed base before new branch could publish"
        );
        prop_assert_eq!(
            fixture.repo.load_run(current.run_key).await.unwrap(),
            before_current
        );
        Ok(())
    })
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(100))]

    // Feature: outbound-dispatch-recovery, Property 20: End-to-end crash refinement
    #[test]
    fn close_batch_survives_restarts_and_lost_replies(
        seed in any::<u64>(), count in 8usize..15, cuts in 0u8..4,
    ) {
        executor().block_on(Box::pin(async {
            let mut fixture = Fixture::new(seed).await;
            fixture
                .repo
                .set_outbound_write_budget(tokeira_storage::write_budget::WriteBudget {
                    rows: 6,
                    bytes: 100_000,
                })
                .await;
            let mut children = Vec::new();
            for i in 0..count {
                fixture.target = request(&format!("batch-child-{i}"), seed);
                let policy = if i % 2 == 0 {
                    ParentClosePolicy::Terminate
                } else {
                    ParentClosePolicy::RequestCancel
                };
                fixture.create_confirmed_child_with_policy(policy).await;
                children.push((fixture.target.clone(), policy));
            }
            let closed = fixture
                .complete(
                    &fixture.source,
                    vec![WorkflowCommand::CompleteWorkflow {
                        result: Payloads::default(),
                    }],
                )
                .await;
            let page = fixture
                .repo
                .read_intent_page(ShardId(0), tokeira_storage::ScanBound::Capture, None, 100)
                .await
                .unwrap();
            prop_assert_eq!(page.rows.len(), 1);
            let key = page.rows[0].key;
            prop_assert_eq!(key.kind, tokeira_storage::IntentKind::CloseBatch);
            prop_assert!(
                !fixture
                    .repo
                    .read_operation_page(
                        ShardId(0),
                        tokeira_kernel::OperationKind::ChildRelease,
                        tokeira_storage::ScanBound::Capture,
                        None,
                        100,
                    )
                    .await
                    .unwrap()
                    .rows
                    .is_empty()
            );
            fixture.repo.lose_expansion.store(cuts, Ordering::SeqCst);
            // Cut the first expansion before discovery; a lost committed reply
            // must leave the next key discoverable by a fresh runtime.
            let _ = fixture
                .repo
                .expand_close_batch(key, tokeira_storage::WriteFence::Unfenced)
                .await;
            fixture.repo.lose_outbound_reply.store(3, Ordering::SeqCst);
            fixture.repo.lose_retirement.store(3, Ordering::SeqCst);
            for _ in 0..2 {
                let runtime = fixture.restart().await;
                let shutdown = runtime.shutdown_handle();
                shutdown.begin_shutdown();
                drop(runtime);
                shutdown
                    .wait(std::time::Instant::now() + std::time::Duration::from_secs(5))
                    .await
                    .unwrap();
            }
            prop_assert!(
                fixture
                    .repo
                    .read_operation_page(
                        ShardId(0),
                        tokeira_kernel::OperationKind::ChildRelease,
                        tokeira_storage::ScanBound::Capture,
                        None,
                        100,
                    )
                    .await
                    .unwrap()
                    .rows
                    .is_empty()
            );
            for (child, policy) in &children {
                let actual = state(&fixture.repo, child.run_key).await;
                if *policy == ParentClosePolicy::Terminate {
                    prop_assert_eq!(actual.status, tokeira_types::ExecutionStatus::Terminated);
                } else {
                    prop_assert!(actual.cancel_requested);
                }
                let history = fixture
                    .repo
                    .read_history(child.run_key, 0, 100)
                    .await
                    .unwrap();
                prop_assert_eq!(
                    history
                        .iter()
                        .filter(|event| matches!(
                            (&event.kind, policy),
                            (
                                HistoryEventKind::WorkflowExecutionTerminated { .. },
                                ParentClosePolicy::Terminate
                            ) | (
                                HistoryEventKind::WorkflowExecutionCancelRequested { .. },
                                ParentClosePolicy::RequestCancel
                            )
                        ))
                        .count(),
                    1
                );
            }
            prop_assert!(
                fixture
                    .repo
                    .read_intent_page(ShardId(0), tokeira_storage::ScanBound::Capture, None, 100)
                    .await
                    .unwrap()
                    .rows
                    .is_empty()
            );
            fixture
                .repo
                .delete_run_for_bundle(
                    closed.run_key,
                    ShardId(0),
                    tokeira_storage::DeleteRunRequest {
                        expected_seq: closed.transition_seq,
                        deleted_at: closed.started_at,
                    },
                    tokeira_storage::WriteFence::Unfenced,
                )
                .await
                .unwrap();
            fixture.repo.purge_run(closed.run_key).await.unwrap();
            prop_assert!(matches!(
                fixture
                    .repo
                    .load_outbound_source(closed.run_key)
                    .await
                    .unwrap(),
                LoadedRun::Existing(_)
            ));
            for (child, policy) in &children {
                if *policy == ParentClosePolicy::RequestCancel {
                    applied(
                        fixture
                            .lane
                            .submit(
                                child.run_key,
                                Command::Terminate(tokeira_kernel::TerminateRequest {
                                    first_execution_run_id: None,
                                    reason: "settle canceled child".into(),
                                    details: None,
                                    identity: "test".into(),
                                    links: Vec::new(),
                                    request: RequestContext::unattributed(child.now),
                                    now: child.now,
                                }),
                            )
                            .await
                            .unwrap(),
                    );
                }
            }
            let runtime = fixture.restart().await;
            prop_assert!(
                fixture
                    .repo
                    .read_intent_page(ShardId(0), tokeira_storage::ScanBound::Capture, None, 100)
                    .await
                    .unwrap()
                    .rows
                    .is_empty()
            );
            fixture.repo.purge_run(closed.run_key).await.unwrap();
            prop_assert_eq!(
                fixture
                    .repo
                    .load_outbound_source(closed.run_key)
                    .await
                    .unwrap(),
                LoadedRun::Absent
            );
            let shutdown = runtime.shutdown_handle();
            shutdown.begin_shutdown();
            drop(runtime);
            shutdown
                .wait(std::time::Instant::now() + std::time::Duration::from_secs(5))
                .await
                .unwrap();
            Ok(())
        }))?;
    }

    // Feature: outbound-dispatch-recovery, Property 20: End-to-end crash refinement.
    #[test]
    fn request_cancel_releases_child_after_parent_close(seed in any::<u64>()) {
        executor().block_on(Box::pin(async {
            let mut fixture = Fixture::new(seed).await;
            fixture.create_confirmed_child_with_owed_release(ParentClosePolicy::RequestCancel)
                .await;
            fixture.complete(&fixture.source, vec![WorkflowCommand::CompleteWorkflow {
                result: Payloads::default(),
            }]).await;
            let runtime = fixture.restart().await;
            let child = state(&fixture.repo, fixture.target.run_key).await;
            prop_assert!(child.cancel_requested);
            prop_assert!(child.pending_workflow_task.is_some(),
                "parent close cancellation must schedule the child's first task");
            prop_assert!(child.outbound.unwrap().child_gate.unwrap().released);
            prop_assert!(fixture.repo.read_history(child.run_key, 0, 100).await.unwrap()
                .iter().any(|event| matches!(event.kind,
                    HistoryEventKind::WorkflowExecutionCancelRequested { .. })), "cancel history");
            prop_assert!(fixture.repo.read_intent_page(ShardId(0),
                tokeira_storage::ScanBound::Capture, None, 100).await.unwrap().rows.is_empty());
            let shutdown = runtime.shutdown_handle();
            shutdown.begin_shutdown();
            drop(runtime);
            shutdown.wait(std::time::Instant::now() + std::time::Duration::from_secs(5))
                .await.unwrap();
            Ok(())
        }))?;
    }

    // Feature: outbound-dispatch-recovery, Property 20: End-to-end crash refinement.
    #[test]
    fn release_intent_after_cancel_retires(seed in any::<u64>()) {
        executor().block_on(Box::pin(async {
            let mut fixture = Fixture::new(seed).await;
            fixture.repo.hold_child_releases.store(true, Ordering::SeqCst);
            fixture.create_confirmed_child_with_owed_release(ParentClosePolicy::Abandon).await;
            let canceled = applied(fixture.lane.submit(fixture.target.run_key,
                Command::Cancel(tokeira_kernel::CancelRequest {
                    first_execution_run_id: None,
                    reason: "client cancels before parent close".into(), external_initiator: None,
                    external_initiated_event_id: 0, links: Vec::new(),
                    request: RequestContext::unattributed(fixture.target.now),
                    now: fixture.target.now,
                })).await.unwrap());
            prop_assert!(canceled.cancel_requested);
            prop_assert!(canceled.pending_workflow_task.is_some());
            prop_assert!(canceled.outbound.unwrap().child_gate.unwrap().released);
            fixture.complete(&fixture.source, vec![WorkflowCommand::CompleteWorkflow {
                result: Payloads::default(),
            }]).await;
            let intents = fixture.repo.read_intent_page(ShardId(0),
                tokeira_storage::ScanBound::Capture, None, 100).await.unwrap().rows;
            prop_assert_eq!(intents.len(), 1);
            let key = intents[0].key;
            prop_assert_eq!(key.source_run, fixture.source.run_key);
            prop_assert_eq!(key.kind, tokeira_storage::IntentKind::ChildRelease);
            fixture.repo.hold_child_releases.store(false, Ordering::SeqCst);
            let runtime = fixture.restart().await;
            prop_assert!(fixture.repo.load_intent(key).await.unwrap().is_none(),
                "a no-op child release must still retire its intent");
            prop_assert!(fixture.repo.read_intent_page(ShardId(0),
                tokeira_storage::ScanBound::Capture, None, 100).await.unwrap().rows.is_empty());
            let history = fixture.repo.read_history(fixture.target.run_key, 0, 100).await.unwrap();
            prop_assert_eq!(history.iter().filter(|event| matches!(event.kind,
                HistoryEventKind::WorkflowTaskScheduled { .. })).count(), 1);
            let shutdown = runtime.shutdown_handle();
            shutdown.begin_shutdown();
            drop(runtime);
            shutdown.wait(std::time::Instant::now() + std::time::Duration::from_secs(5))
                .await.unwrap();
            Ok(())
        }))?;
    }

    // Feature: outbound-dispatch-recovery, Property 20: End-to-end crash refinement.
    #[test]
    fn abandon_release_survives_parent_deletion(seed in any::<u64>(), open in any::<bool>()) {
        executor().block_on(Box::pin(async {
            let mut fixture = Fixture::new(seed).await;
            fixture.create_confirmed_child_with_owed_release(ParentClosePolicy::Abandon).await;
            if !open {
                fixture.complete(&fixture.source, vec![WorkflowCommand::CompleteWorkflow {
                    result: Payloads::default(),
                }]).await;
            }
            fixture.repo.hold_child_releases.store(true, Ordering::SeqCst);
            let deleting = fixture.restart().await;
            deleting.delete_workflow(fixture.source.run_key, crate::DeleteWorkflowRequest {
                request: RequestContext::unattributed(fixture.source.now),
                now: fixture.source.now, purge_inline: true,
            }).await.unwrap();
            let shutdown = deleting.shutdown_handle();
            shutdown.begin_shutdown();
            drop(deleting);
            shutdown.wait(std::time::Instant::now() + std::time::Duration::from_secs(5))
                .await.unwrap();
            prop_assert!(!state(&fixture.repo, fixture.target.run_key).await
                .outbound.unwrap().child_gate.unwrap().released);
            let retained = fixture.repo.load_outbound_source(fixture.source.run_key)
                .await.unwrap();
            fixture.repo.hold_child_releases.store(false, Ordering::SeqCst);
            let runtime = fixture.restart().await;
            let child = state(&fixture.repo, fixture.target.run_key).await;
            prop_assert!(child.pending_workflow_task.is_some(),
                "deletion must preserve the child's owed first-task release");
            prop_assert!(child.outbound.unwrap().child_gate.unwrap().released);
            prop_assert!(fixture.repo.read_intent_page(ShardId(0),
                tokeira_storage::ScanBound::Capture, None, 100).await.unwrap().rows.is_empty());
            fixture.repo.purge_run(fixture.source.run_key).await.unwrap();
            prop_assert_eq!(fixture.repo.load_outbound_source(fixture.source.run_key)
                .await.unwrap(), retained);
            let shutdown = runtime.shutdown_handle();
            shutdown.begin_shutdown();
            drop(runtime);
            shutdown.wait(std::time::Instant::now() + std::time::Duration::from_secs(5))
                .await.unwrap();
            let closed = tokeira_kernel::Kernel::apply(&BasicKernel,
                fixture.repo.load_run(fixture.target.run_key).await.unwrap(),
                Command::Terminate(tokeira_kernel::TerminateRequest {
                    first_execution_run_id: None,
                    reason: "settle future child result".into(), details: None,
                    identity: "fixture".into(), links: Vec::new(),
                    request: RequestContext::unattributed(fixture.target.now),
                    now: fixture.target.now,
                })).unwrap();
            applied(fixture.repo.commit_transition(fixture.target.run_key, closed,
                tokeira_storage::WriteFence::Unfenced).await.unwrap());
            let runtime = fixture.restart().await;
            fixture.repo.purge_run(fixture.source.run_key).await.unwrap();
            prop_assert_eq!(fixture.repo.load_outbound_source(fixture.source.run_key)
                .await.unwrap(), LoadedRun::Absent);
            let shutdown = runtime.shutdown_handle();
            shutdown.begin_shutdown();
            drop(runtime);
            shutdown.wait(std::time::Instant::now() + std::time::Duration::from_secs(5))
                .await.unwrap();
            Ok(())
        }))?;
    }

    // Feature: outbound-dispatch-recovery, Property 9: Callback recovery preservation.
    #[test]
    fn callback_recovery_preserves_payload_deadline_and_one_attempt_authority(seed in any::<u64>(), bytes in proptest::collection::vec(any::<u8>(), 0..256), phase in 0u8..5, failed in any::<bool>()) {
        executor().block_on(Box::pin(async {
            let mut fixture = Fixture::new(seed).await;
            fixture.target.completion_callbacks = vec![tokeira_kernel::CompletionCallback {
                spec: tokeira_kernel::CallbackSpec::Nexus { url: "https://callback.example.test".into(), header: Default::default() },
                links: Vec::new(), trigger: tokeira_kernel::CallbackTrigger::WorkflowClosed, registration_time: None,
                state: tokeira_kernel::CallbackState::Standby, attempt: 0, last_attempt_failure: None,
                last_attempt_complete_time: None, next_attempt_at: None,
            }];
            applied(fixture.lane.submit(fixture.target.run_key, Command::Start(fixture.target.clone())).await.unwrap());
            let payload = Payload::new(bytes);
            fixture.complete(&fixture.target, vec![if failed { WorkflowCommand::FailWorkflow { failure: payload.clone() } }
                else { WorkflowCommand::CompleteWorkflow { result: Payloads(vec![payload.clone()]) } }]).await;
            if phase != 0 {
                let outcome = match phase {
                    1 | 2 => tokeira_kernel::CallbackAttemptOutcome::RetryableFailure {
                        failure: Payload::new(Vec::new()), next_attempt_at: OffsetDateTime::now_utc() + if phase == 1 { Duration::hours(-1) } else { Duration::hours(1) },
                    },
                    3 => tokeira_kernel::CallbackAttemptOutcome::Succeeded,
                    _ => tokeira_kernel::CallbackAttemptOutcome::NonRetryableFailure { failure: Payload::new(Vec::new()) },
                };
                applied(fixture.lane.submit(fixture.target.run_key, Command::CompletionCallbackAttempted(tokeira_kernel::CompletionCallbackAttemptedRequest {
                    callback_index: 0, outcome, now: OffsetDateTime::now_utc(),
                })).await.unwrap());
            }
            let before = state(&fixture.repo, fixture.target.run_key).await.completion_callbacks[0].clone();
            let client = Arc::new(HeldCallbackClient::default());
            let runtime = TokeiraRuntime::new_with_nexus_config(fixture.repo.clone(), RuntimeConfig::default(),
                NexusEndpointRegistry::default(), Arc::new(NexusClient::default()), NexusCompletionDeps {
                    client: client.clone(), scanner: crate::nexus::CompletionCallbackScannerConfig { scan_interval: std::time::Duration::from_millis(10), max_per_scan: 100 },
                    ..Default::default()
                });
            runtime.ready().await.unwrap();
            for _ in 0..24 {
                tokio::time::advance(std::time::Duration::from_millis(10)).await;
                for _ in 0..16 { tokio::task::yield_now().await; }
            }
            let due = phase <= 1;
            prop_assert_eq!(client.calls.lock().unwrap().len(), usize::from(due), "repeated scans must not overlap a pending callback HTTP attempt");
            if due {
                let expected = if failed { crate::nexus::NexusCompletion::Failed(crate::completion_failure_body(
                    "operation failed", &payload, "", false,
                )) } else { crate::nexus::NexusCompletion::Succeeded(Payloads(vec![payload])) };
                prop_assert_eq!(client.calls.lock().unwrap()[0].clone(), expected);
                client.release.notify_one();
                for _ in 0..128 { tokio::task::yield_now().await; }
                let callback = state(&fixture.repo, fixture.target.run_key).await.completion_callbacks[0].clone();
                prop_assert_eq!(callback.state, tokeira_kernel::CallbackState::Succeeded);
                prop_assert_eq!(callback.attempt, before.attempt + 1);
            } else {
                prop_assert_eq!(state(&fixture.repo, fixture.target.run_key).await.completion_callbacks[0].clone(), before);
            }
            let shutdown = runtime.shutdown_handle(); shutdown.begin_shutdown(); drop(runtime);
            shutdown.wait(std::time::Instant::now() + std::time::Duration::from_secs(5)).await.unwrap();
            Ok(())
        }))?;
    }

    // Feature: outbound-dispatch-recovery, Property 20: End-to-end crash refinement
    #[test]
    fn child_start_survives_lost_publication(seed in any::<u64>(), bytes in proptest::collection::vec(any::<u8>(), 0..64), lost_replies in 0u8..16) {
        executor().block_on(Box::pin(async {
            let fixture = Fixture::new(seed).await;
            let pending = fixture.complete(&fixture.source, vec![fixture.child_command(bytes.clone())]).await;
            assert_eq!(pending.children.len(), 1);
            fixture.repo.lose_outbound_reply.store(lost_replies, Ordering::SeqCst);
            fixture.repo.lose_child_seed_reply.store(lost_replies & 8 != 0, Ordering::SeqCst);
            let _restarted = fixture.restart().await;
            let child = fixture.repo.resolve_execution(&ExecutionRef {
                namespace_id: fixture.target.namespace_id,
                workflow_id: fixture.target.workflow_id.clone(),
                run_id: None,
            }).await.unwrap();
            prop_assert!(child.is_some(), "committed child initiation was lost after restart");
            let LoadedRun::Existing(child) = fixture.repo.load_run(child.unwrap()).await.unwrap() else { panic!("created child missing"); };
            let LoadedRun::Existing(parent) = fixture.repo.load_run(fixture.source.run_key).await.unwrap() else { panic!("parent missing"); };
            let (&initiation, entry) = pending.children.first_key_value().unwrap();
            prop_assert_eq!(&entry.child_workflow_id, &fixture.target.workflow_id);
            let selected = &parent.outbound.as_ref().unwrap().child_seeds[&initiation];
            prop_assert_eq!(selected.child_run_id, child.run_id);
            prop_assert!(child.outbound.as_ref().unwrap().child_gate.as_ref().unwrap().released);
            prop_assert!(parent.outbound.as_ref().unwrap().child_releases.is_empty());
            let history = fixture.repo.read_history(child.run_key, 0, 64).await.unwrap();
            let starts: Vec<_> = history.iter().filter_map(|event| match &event.kind {
                HistoryEventKind::WorkflowExecutionStartedV2 { input, .. } => Some(input), _ => None,
            }).collect();
            prop_assert_eq!(starts.len(), 1);
            prop_assert_eq!(starts[0], &Payloads(vec![Payload::new(bytes)]));
            Ok(())
        }))?;
    }

    // Feature: outbound-dispatch-recovery, Property 20: End-to-end crash refinement
    #[test]
    fn external_signal_survives_lost_publication(seed in any::<u64>(), cuts in 0u8..8) {
        check_external_delivery_survives_lost_publication(seed, false, cuts)?;
    }

    // Feature: outbound-dispatch-recovery, Property 20: End-to-end crash refinement
    #[test]
    fn external_cancel_survives_lost_publication(seed in any::<u64>(), cuts in 0u8..8) {
        check_external_delivery_survives_lost_publication(seed, true, cuts)?;
    }

    // Feature: outbound-dispatch-recovery, Property 6: Child start precedes execution exactly once
    #[test]
    fn child_confirmation_is_idempotent(seed in any::<u64>(), copies in 2usize..5) {
        executor().block_on(Box::pin(async {
            let fixture = Fixture::new(seed).await;
            let pending = fixture.complete(&fixture.source, vec![fixture.child_command(Vec::new())]).await;
            let child = pending.children.values().find(|entry| entry.child_workflow_id == fixture.target.workflow_id).unwrap();
            let confirmed = ChildStartConfirmedRequest {
                child_workflow_id: fixture.target.workflow_id.clone(),
                initiated_event_id: child.initiated_event_id,
                result: ChildStartResult::Started { child_run_id: fixture.target.run_id, workflow_type: fixture.target.workflow_type.clone() },
                now: fixture.source.now,
            };
            for _ in 0..copies {
                fixture.lane.submit(fixture.source.run_key, Command::ChildStartConfirmed(confirmed.clone())).await.unwrap();
            }
            let history = fixture.repo.read_history(fixture.source.run_key, 0, 64).await.unwrap();
            let count = history.iter().filter(|event| matches!(event.kind, HistoryEventKind::ChildWorkflowExecutionStarted { .. })).count();
            prop_assert_eq!(count, 1, "duplicate child confirmation authored duplicate history");
            Ok(())
        }))?;
    }

    // Feature: outbound-dispatch-recovery, Property 20: End-to-end crash refinement
    #[test]
    fn untimed_nexus_start_survives_lost_publication(seed in any::<u64>(), cuts in 0u8..4) {
        check_untimed_nexus_survives_lost_publication(seed, false, cuts)?;
    }

    // Feature: outbound-dispatch-recovery, Property 20: End-to-end crash refinement
    #[test]
    fn untimed_nexus_cancel_survives_lost_publication(seed in any::<u64>(), cuts in 0u8..4) {
        check_untimed_nexus_survives_lost_publication(seed, true, cuts)?;
    }

    // Feature: outbound-dispatch-recovery, Property 20: End-to-end crash refinement
    #[test]
    fn parent_close_survives_lost_publication(seed in any::<u64>(), retirement_loss in 0u8..4) {
        check_close_obligation_survives_lost_publication(seed, false, retirement_loss)?;
    }

    // Feature: outbound-dispatch-recovery, Property 10: Parent-close actions stay within the child chain.
    #[test]
    fn parent_close_checks_first_run_parent_and_initiation(seed in any::<u64>(), policy in 0u8..3, lineage in 0u8..5, lost_reply in any::<bool>()) {
        executor().block_on(Box::pin(async {
            let mut fixture = Fixture::new(seed).await;
            let policy = match policy { 0 => ParentClosePolicy::Abandon, 1 => ParentClosePolicy::RequestCancel, _ => ParentClosePolicy::Terminate };
            fixture.create_confirmed_child_with_policy(policy).await;
            if lineage != 0 {
                fixture.complete(&fixture.target, vec![WorkflowCommand::CompleteWorkflow { result: Payloads::default() }]).await;
                let first = fixture.target.run_id;
                fixture.target.run_id = RunId::new();
                fixture.target.run_key = RunKey::derive(fixture.target.namespace_id, &fixture.target.workflow_id, fixture.target.run_id);
                fixture.target.request.request_id.0 = "next-child".into();
                // A run of another chain names no run of this one.
                let before = if lineage == 2 { RunId::new() } else { first };
                fixture.target.first_execution_run_id = Some(before);
                fixture.target.continued_execution_run_id = Some(before);
                fixture.target.original_execution_run_id = Some(fixture.target.run_id);
                if lineage == 3 { fixture.target.parent_run_key = Some(RunKey::new()); fixture.target.parent_run_id = Some(RunId::new()); }
                if lineage == 4 { fixture.target.parent_initiated_event_id += 1; }
                applied(fixture.lane.submit(fixture.target.run_key, Command::Start(fixture.target.clone())).await.unwrap());
            }
            fixture.complete(&fixture.source, vec![WorkflowCommand::CompleteWorkflow { result: Payloads::default() }]).await;
            fixture.repo.lose_outbound_reply.store(if lost_reply { 16 } else { 0 }, Ordering::SeqCst);
            let runtime = fixture.restart().await;
            let target = state(&fixture.repo, fixture.target.run_key).await;
            let matching = lineage < 2;
            prop_assert_eq!(target.status == tokeira_types::ExecutionStatus::Terminated, matching && policy == ParentClosePolicy::Terminate);
            prop_assert_eq!(target.cancel_requested, matching && policy == ParentClosePolicy::RequestCancel);
            let history = fixture.repo.read_history(target.run_key, 0, 100).await.unwrap();
            prop_assert!(history.iter().filter(|event| matches!(event.kind, HistoryEventKind::WorkflowExecutionTerminated { .. } | HistoryEventKind::WorkflowExecutionCancelRequested { .. })).count() <= 1, "at most one close-policy effect");
            prop_assert!(fixture.repo.read_intent_page(ShardId(0), tokeira_storage::ScanBound::Capture, None, 100).await.unwrap().rows.is_empty());
            let shutdown = runtime.shutdown_handle(); shutdown.begin_shutdown(); drop(runtime);
            shutdown.wait(std::time::Instant::now() + std::time::Duration::from_secs(5)).await.unwrap();
            Ok(())
        }))?;
    }

    // Feature: outbound-dispatch-recovery, Property 20: End-to-end crash refinement
    #[test]
    fn child_result_survives_lost_publication(seed in any::<u64>(), retirement_loss in 0u8..4) {
        check_close_obligation_survives_lost_publication(seed, true, retirement_loss)?;
    }

    // Feature: outbound-dispatch-recovery, Property 6: Child start precedes execution exactly once
    #[test]
    fn child_first_task_waits_for_parent_confirmation(seed in any::<u64>()) {
        executor().block_on(Box::pin(async {
            let mut fixture = Fixture::new(seed).await;
            let parent = fixture.complete(&fixture.source, vec![fixture.child_command(Vec::new())]).await;
            fixture.target.parent_run_key = Some(fixture.source.run_key);
            fixture.target.parent_run_id = Some(fixture.source.run_id);
            fixture.target.parent_workflow_id = Some(fixture.source.workflow_id.clone());
            fixture.target.parent_namespace_id = Some(fixture.source.namespace_id);
            let (&id, entry) = parent.children.first_key_value().unwrap();
            prop_assert_eq!(&entry.child_workflow_id, &fixture.target.workflow_id);
            fixture.target.parent_initiated_event_id = id;
            applied(fixture.lane.submit(fixture.target.run_key, Command::Start(fixture.target.clone())).await.unwrap());
            let tasks = fixture.repo.list_dispatchable_workflow_tasks(&tokeira_types::QueueKey {
                namespace_id: fixture.target.namespace_id,
                task_queue: fixture.target.task_queue.clone(),
                task_kind: tokeira_types::TaskKind::Workflow,
                deployment: None,
                build_id: None,
            }, 100).await.unwrap();
            prop_assert!(tasks.is_empty(), "child first task became runnable before parent recorded its start");
            Ok(())
        }))?;
    }

    // Feature: outbound-dispatch-recovery, Property 12: Reset publication is all or nothing
    #[test]
    fn complete_reset_is_visible_and_retry_uses_published_identity(seed in any::<u64>(), distinct in any::<bool>(), lost_reply in any::<bool>()) {
        executor().block_on(Box::pin(async {
            let fixture = Fixture::new(seed).await;
            fixture.complete(&fixture.source, if distinct { vec![WorkflowCommand::CompleteWorkflow { result: Payloads::default() }] } else { Vec::new() }).await;
            let mut current = fixture.source.clone();
            if distinct {
                current.run_id = RunId(uuid::Uuid::from_u128(u128::from(seed) * 8 + 3));
                current.run_key = RunKey::derive(current.namespace_id, &current.workflow_id, current.run_id);
                current.request.request_id.0 = "current".into();
                applied(fixture.lane.submit(current.run_key, Command::Start(current.clone())).await.unwrap());
            }
            let before_base = state(&fixture.repo, fixture.source.run_key).await;
            let prefix = fixture.repo.read_attributed_history(fixture.source.run_key, 0, 3).await.unwrap();
            let runtime = fixture.restart().await;
            let execution = ExecutionRef { namespace_id: fixture.source.namespace_id, workflow_id: fixture.source.workflow_id.clone(), run_id: Some(fixture.source.run_id) };
            let mut context = RequestContext::unattributed(fixture.source.now);
            context.request_id.0 = format!("reset-request-{seed}");
            let reset = tokeira_kernel::ResetRequest {
                fork_event_id: 4, new_run_id: RunId(uuid::Uuid::from_u128(u128::from(seed) * 8 + 4)),
                reapply_exclude_signal: false, reapply_exclude_update: false, reapply_exclude_nexus: false, reapply_exclude_all: false,
                post_reset_options:Vec::new(), expected_current_run_key: None,
                reason: "reset".into(), request: context, now: OffsetDateTime::now_utc(),
            };
            fixture.repo.lose_publication_reply.store(lost_reply, Ordering::SeqCst);
            let first = runtime.reset_workflow(execution.clone(), reset.clone()).await;
            prop_assert_eq!(first.is_err(), lost_reply);
            let mut retry = reset.clone(); retry.new_run_id = RunId::new();
            let result = runtime.reset_workflow(execution, retry).await.unwrap();
            prop_assert_eq!(result.successor_run_id, reset.new_run_id);
            let successor = state(&fixture.repo, result.successor_run_key).await;
            prop_assert!(successor.pending_workflow_task.as_ref().unwrap().started_event_id.is_none());
            prop_assert_eq!(successor.outbound.as_ref().unwrap().reset_request_id.as_ref(), Some(&reset.request.request_id));
            prop_assert_eq!(fixture.repo.find_latest_run(current.namespace_id, &current.workflow_id).await.unwrap(), Some(successor.run_key));
            prop_assert!(!state(&fixture.repo, current.run_key).await.is_open());
            let base = state(&fixture.repo, fixture.source.run_key).await;
            prop_assert_eq!(base.reset_run_id, Some(reset.new_run_id));
            if distinct { prop_assert_eq!(base.last_event_id, before_base.last_event_id); }
            let history = fixture.repo.read_attributed_history_to_end(successor.run_key, 0).await.unwrap();
            prop_assert_eq!(&history[..3], prefix.as_slice());
            prop_assert!(matches!(history[3].event.kind, HistoryEventKind::WorkflowTaskFailed { failure_cause: tokeira_kernel::WorkflowTaskFailedCause::ResetWorkflow, .. }), "expected reset event order");
            prop_assert!(matches!(history.last().unwrap().event.kind, HistoryEventKind::WorkflowTaskScheduled { .. }), "expected reset event order");
            let shutdown = runtime.shutdown_handle(); shutdown.begin_shutdown(); drop(runtime);
            shutdown.wait(std::time::Instant::now() + std::time::Duration::from_secs(5)).await.unwrap();
            Ok(())
        }))?;
    }

    // Feature: outbound-dispatch-recovery, Property 13: Reset retry preserves request and semantic order.
    #[test]
    fn reset_reconnects_child_and_retains_deleted_redirect_until_result(seed in any::<u64>(), delete_base in any::<bool>(), lost_reply in any::<bool>()) {
        executor().block_on(Box::pin(async {
            let mut fixture = Fixture::new(seed).await;
            fixture.create_confirmed_child().await;
            fixture.complete(&fixture.source, Vec::new()).await;
            let history = fixture.repo.read_history(fixture.source.run_key, 0, 100).await.unwrap();
            let fork_event_id = history.iter().rev().find(|event| matches!(event.kind, HistoryEventKind::WorkflowTaskCompleted { .. })).unwrap().event_id;
            let runtime = fixture.restart().await;
            let mut context = RequestContext::unattributed(fixture.source.now);
            context.request_id.0 = format!("reset-child-{seed}");
            let reset = tokeira_kernel::ResetRequest {
                fork_event_id, new_run_id: RunId::new(), reapply_exclude_signal: false, reapply_exclude_update: false, reapply_exclude_nexus: false, reapply_exclude_all: false,
                post_reset_options:Vec::new(), expected_current_run_key: None,
                reason: "reset child lineage".into(), request: context, now: OffsetDateTime::now_utc(),
            };
            let execution = ExecutionRef { namespace_id: fixture.source.namespace_id, workflow_id: fixture.source.workflow_id.clone(), run_id: Some(fixture.source.run_id) };
            fixture.repo.lose_publication_reply.store(lost_reply, Ordering::SeqCst);
            let first = runtime.reset_workflow(execution.clone(), reset.clone()).await;
            prop_assert_eq!(first.is_err(), lost_reply);
            let published = runtime.reset_workflow(execution, reset.clone()).await.unwrap();
            prop_assert_eq!(published.successor_run_id, reset.new_run_id);
            let parent = state(&fixture.repo, published.successor_run_key).await;
            prop_assert_eq!(parent.children[&fixture.target.parent_initiated_event_id].child_run_id, Some(fixture.target.run_id));
            prop_assert!(state(&fixture.repo, fixture.target.run_key).await.is_open());
            if delete_base {
                let base = state(&fixture.repo, fixture.source.run_key).await;
                fixture.repo.delete_run_for_bundle(base.run_key, ShardId(0), tokeira_storage::DeleteRunRequest {
                    expected_seq: base.transition_seq, deleted_at: OffsetDateTime::now_utc(),
                }, tokeira_storage::WriteFence::Unfenced).await.unwrap();
                fixture.repo.purge_run(base.run_key).await.unwrap();
                prop_assert!(matches!(fixture.repo.load_outbound_source(base.run_key).await.unwrap(), LoadedRun::Existing(_)));
            }
            fixture.complete(&fixture.target, vec![WorkflowCommand::CompleteWorkflow { result: Payloads(vec![Payload::new("child result")]) }]).await;
            fixture.repo.lose_outbound_reply.store(16, Ordering::SeqCst);
            for _ in 0..12 {
                tokio::time::advance(std::time::Duration::from_secs(1)).await;
                for _ in 0..32 { tokio::task::yield_now().await; }
            }
            let history = fixture.repo.read_history(parent.run_key, 0, 100).await.unwrap();
            let outcomes = history.iter().filter(|event| matches!(event.kind, HistoryEventKind::ChildWorkflowExecutionCompleted { .. })).count();
            prop_assert_eq!(outcomes, 1);
            prop_assert!(state(&fixture.repo, parent.run_key).await.children.is_empty());
            prop_assert_eq!(fixture.repo.find_latest_run(fixture.target.namespace_id, &fixture.target.workflow_id).await.unwrap(), Some(fixture.target.run_key));
            if delete_base {
                fixture.repo.purge_run(fixture.source.run_key).await.unwrap();
                prop_assert_eq!(fixture.repo.load_outbound_source(fixture.source.run_key).await.unwrap(), LoadedRun::Absent);
            }
            let shutdown = runtime.shutdown_handle(); shutdown.begin_shutdown(); drop(runtime);
            shutdown.wait(std::time::Instant::now() + std::time::Duration::from_secs(5)).await.unwrap();
            Ok(())
        }))?;
    }

    // Feature: outbound-dispatch-recovery, Property 20: End-to-end crash refinement
    #[test]
    fn refused_reset_preserves_current_base(seed in any::<u64>()) {
        check_refused_reset_leaves_all_participants_unchanged(seed, false)?;
    }

    // Feature: outbound-dispatch-recovery, Property 20: End-to-end crash refinement
    #[test]
    fn refused_reset_preserves_distinct_current(seed in any::<u64>()) {
        check_refused_reset_leaves_all_participants_unchanged(seed, true)?;
    }

    // Feature: outbound-dispatch-recovery, Property 20: End-to-end crash refinement
    #[test]
    fn oversized_successor_survives_lost_separate_start(seed in any::<u64>(), lose_publish_reply in any::<bool>()) {
        executor().block_on(Box::pin(async {
            let fixture = Fixture::new(seed).await;
            let successor = RunId(uuid::Uuid::from_u128(u128::from(seed) * 8 + 5));
            let key = RunKey::derive(fixture.source.namespace_id, &fixture.source.workflow_id, successor);
            fixture.repo.refuse_pair.store(true, Ordering::SeqCst);
            fixture.repo.lose_publication_reply.store(lose_publish_reply, Ordering::SeqCst);
            fixture.complete(&fixture.source, vec![WorkflowCommand::ContinueAsNew {
                inherit_build_id: false,
                new_run_id: successor, workflow_type: fixture.source.workflow_type.clone(),
                task_queue: fixture.source.task_queue.clone(), input: Payloads::default(),
                memo: Memo::default(), search_attributes: SearchAttributes::default(),
                workflow_execution_timeout: None, workflow_run_timeout: Some(Duration::hours(1)),
                workflow_task_timeout: fixture.source.workflow_task_timeout,
                retry_policy: None, header: None, initial_versioning_behavior: Default::default(),
                successor_versioning_info: None,
            }]).await;
            prop_assert!(!state(&fixture.repo, fixture.source.run_key).await.status.is_open());
            let restarted = fixture.restart().await;
            prop_assert!(matches!(fixture.repo.load_run(key).await.unwrap(), LoadedRun::Existing(_)),
                "size fallback closed predecessor but lost its successor after restart");
            prop_assert!(restarted.workflow_timeout_tracking().snapshot().iter().any(|entry| entry.run_key == key),
                "lost publication reply must not lose successor deadlines after intent retirement");
            Ok(())
        }))?;
    }
}

#[path = "child_replacement_tests.rs"]
mod child_replacement_tests;
