//! Exercise authenticated peer delivery with two independent runtimes. Manual
//! discovery holds the source outcome open until the duplicate is observed.

use super::*;
use metrics_util::debugging::{DebugValue, DebuggingRecorder};
use std::sync::{
    Mutex,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};
use tokeira_clock::Clock;
use tokeira_kernel::{
    BasicKernel, Command as KernelCommand, HistoryEvent, LoadedRun, NexusOperationResolvedRequest,
    NexusTimeoutType, StartRequest, Transition, WorkflowState,
};
use tokeira_proto::{
    enums::{WorkflowIdConflictPolicy as Conflict, WorkflowIdReusePolicy as Reuse},
    workflowservice::StartWorkflowExecutionRequest,
};
use tokeira_runtime::{
    LaneConfig, NoopNexusHttpClient, OutboundDeliveryOutcome as Outcome,
    OutboundDeliveryReference as Reference, OutboundDeliveryTransport, RuntimeShutdownHandle,
    TokeiraRuntime, construction::RuntimeConstruction, manual::RuntimePass, test_clock::TestClock,
};
use tokeira_storage::{
    CommitResult, ExecutionHomeFence, InMemoryStore, LeaseRepository, RunRepository, WriteFence,
    test_hooks::{
        ResourceKey, StoreCall, StoreCompletion, StoreDecision, StoreFault, StoreHook, TaskKey,
        in_task, repository::HookedRepository,
    },
};
use tokeira_types::{
    DEFAULT_NAMESPACE_ID, RandomIdentities, RunKey, ShardEpoch, ShardId, TransitionSeq,
    execution_home_bundle,
};
use tokio::sync::{Barrier, Notify};

use crate::{
    InMemoryNamespaceCache, NamespaceCache, ResolvedNamespace,
    grpc::{
        outbound_delivery::{
            RemoteOutboundDelivery,
            tests::channel::{Refusal, system_peer},
        },
        runtime_adapter::RuntimeAdapter,
    },
    translate::to_internal::{signal_with_start_request, start_request},
};

type Node = TokeiraRuntime<InMemoryStore>;

struct Enabled {
    service: WorkflowService,
    case: Case,
    store: Arc<InMemoryStore>,
    hydrated: Barrier,
    executions: AtomicUsize,
    answers: Mutex<Vec<NexusResolution>>,
    observed_completion: Mutex<Option<time::OffsetDateTime>>,
}

#[derive(Debug)]
struct Ahead(TestClock);

impl Clock for Ahead {
    fn now(&self) -> time::OffsetDateTime {
        self.0.now() + time::Duration::hours(1)
    }
}

#[async_trait]
impl SystemNexusHandler for Enabled {
    fn target(
        &self,
        namespace: &str,
        pending: &PendingNexusOperation,
    ) -> Result<WorkflowId, SystemNexusFailure> {
        scheduled_request(namespace, pending, true)
            .map(|r| WorkflowId(r.workflow_id))
            .map_err(service_error)
    }

    async fn execute(
        &self,
        ns: NamespaceId,
        caller: Link,
        pending: &PendingNexusOperation,
        delivery: SystemNexusDelivery,
    ) -> Result<(RunId, bool), Outcome> {
        *self.observed_completion.lock().unwrap() = pending.last_attempt_complete_time;
        let call = self.executions.fetch_add(1, Ordering::SeqCst);
        let failure = match self.case {
            Case::SystemOverload if call == 0 => {
                return Err(delivery_refusal(EdgeError::LaneOverloaded("full".into())));
            }
            Case::Service(code) => Some(code),
            Case::TransientOnce(code) if call == 0 => Some(code),
            Case::SlowUnavailable if call == 0 => {
                tokio::time::advance(std::time::Duration::from_millis(2980)).await;
                Some(Code::Unavailable)
            }
            Case::RetryTimeout if call == 0 => Some(Code::Internal),
            Case::RetryTimeout => return std::future::pending().await,
            _ => None,
        };
        if let Some(code) = failure {
            return Err(delivery_refusal(EdgeError::ForwardedStatus(Box::new(
                Status::new(code, "service answer"),
            ))));
        }
        match self.case {
            Case::Timeout => return std::future::pending().await,
            Case::Concurrent => {
                self.hydrated.wait().await;
            }
            Case::LeaseLost if call == 0 => {
                let target = self.target("default", pending).unwrap();
                let shard = home(&target.0);
                self.store
                    .relinquish_bundle(shard, "destination".into(), ShardEpoch(1))
                    .await
                    .unwrap();
                self.store
                    .try_acquire_bundle(shard, "replacement".into(), "replacement:1".into())
                    .await
                    .unwrap();
            }
            Case::Advanced => {
                let Link::WorkflowEvent {
                    workflow_id,
                    run_id,
                    ..
                } = &caller
                else {
                    panic!()
                };
                let key = RunKey::derive(
                    ns,
                    &WorkflowId(workflow_id.clone()),
                    RunId(run_id.parse().unwrap()),
                );
                let command =
                    KernelCommand::NexusOperationResolved(NexusOperationResolvedRequest {
                        expected_attempt: Some(pending.attempt),
                        operation_id: pending.operation_id.clone(),
                        scheduled_event_id: pending.scheduled_event_id,
                        resolution: service_failure(
                            &RandomIdentities,
                            pending,
                            SystemNexusFailure {
                                system_resource_exhausted: false,
                                code: Code::Unavailable,
                                message: "Unavailable: earlier attempt".into(),
                            },
                            pending.scheduled_at,
                        ),
                        now: pending.scheduled_at,
                    });
                let transition = BasicKernel
                    .apply(self.store.load_run(key).await.unwrap(), command)
                    .unwrap();
                let fence = WriteFence::Lease(ExecutionHomeFence {
                    home: home(workflow_id),
                    owner: "source".into(),
                    epoch: ShardEpoch(1),
                });
                assert!(matches!(
                    self.store
                        .commit_transition(key, transition, fence)
                        .await
                        .unwrap(),
                    CommitResult::Applied { .. }
                ));
            }
            _ => {}
        }
        self.service
            .apply_system_operation(ns, caller, pending, true, delivery)
            .await
    }

    fn resolve(
        &self,
        namespace: &str,
        pending: &PendingNexusOperation,
        answer: Result<(WorkflowId, RunId, bool), SystemNexusFailure>,
    ) -> anyhow::Result<NexusResolution> {
        let result = self.service.resolve(namespace, pending, answer)?;
        if let Case::Repeat(repeats) = self.case {
            assert_eq!(pending.attempt, 0);
            let mut answers = self.answers.lock().unwrap();
            answers.push(result.clone());
            if answers.len() <= repeats {
                anyhow::bail!("source result save failed");
            }
        }
        Ok(result)
    }
}

#[derive(Clone, Copy, Debug)]
enum Case {
    Deliver,
    Stale,
    LostReply,
    LoseOnce,
    TransientOnce(Code),
    SlowUnavailable,
    RetryTimeout,
    SystemOverload,
    NotOwner,
    WrongTarget,
    Replace,
    Legacy,
    Intermediary,
    Timeout,
    Repeat(usize),
    RunTimeout(time::Duration),
    Malformed,
    Concurrent,
    LeaseLost,
    Advanced,
    Skew,
    Collision,
    Service(Code),
}

#[derive(Debug)]
struct Peer {
    transport: RemoteOutboundDelivery,
    replied: Notify,
    store: Arc<InMemoryStore>,
    case: Case,
    repeats: usize,
    observed: Mutex<Option<(Reference, Outcome)>>,
}

#[async_trait]
impl OutboundDeliveryTransport for Peer {
    async fn deliver(
        &self,
        mut reference: Reference,
        remaining: Option<std::time::Duration>,
    ) -> anyhow::Result<Outcome> {
        if matches!(self.case, Case::RetryTimeout) && self.observed.lock().unwrap().is_some() {
            assert!((2949..=2960).contains(&remaining.unwrap().as_millis()));
        }
        if matches!(self.case, Case::Stale) && self.observed.lock().unwrap().is_none() {
            let WriteFence::Lease(ref fence) = reference.source_fence else {
                panic!("missing lease")
            };
            self.store
                .relinquish_bundle(fence.home, fence.owner.clone(), fence.epoch)
                .await?;
            self.store
                .try_acquire_bundle(fence.home, "replacement".into(), "replacement:1".into())
                .await?;
        }
        match self.case {
            Case::NotOwner => {
                reference.destination_home = ShardId((reference.destination_home.0 + 1) % 8)
            }
            Case::WrongTarget => reference.destination = RunKey::new(),
            Case::Malformed => reference.destination = RunKey(uuid::Uuid::nil()),
            _ => {}
        }
        let call = || self.transport.deliver(reference.clone(), remaining);
        let first = if matches!(self.case, Case::Concurrent) {
            let (a, b) = tokio::join!(call(), call());
            let (a, b) = (a?, b?);
            match (&a, &b) {
                (Outcome::Applied { run_id, seq }, duplicate)
                | (duplicate, Outcome::Applied { run_id, seq }) => {
                    assert_eq!(
                        *duplicate,
                        Outcome::DuplicateVerified {
                            run_id: *run_id,
                            seq: *seq
                        }
                    );
                    duplicate.clone()
                }
                _ => panic!("expected one create and one duplicate, got {a:?}, {b:?}"),
            }
        } else {
            call().await?
        };
        if matches!(self.case, Case::LostReply | Case::LoseOnce)
            && reference.authority.operation().unwrap().attempt == 0
        {
            let mut observed = self.observed.lock().unwrap();
            if let Some((original, Outcome::Applied { run_id, seq })) = observed.as_ref() {
                assert_eq!(original, &reference);
                assert_eq!(
                    first,
                    Outcome::DuplicateVerified {
                        run_id: *run_id,
                        seq: *seq
                    }
                );
            } else {
                assert!(matches!(first, Outcome::Applied { .. }));
                *observed = Some((reference, first));
                anyhow::bail!("reply lost after commit")
            }
            if matches!(self.case, Case::LostReply) {
                anyhow::bail!("reply lost again")
            }
        }
        let mut answer = first.clone();
        for _ in 0..self.repeats {
            answer = call().await?;
            if let Outcome::Applied { run_id, seq } = first {
                assert_eq!(answer, Outcome::DuplicateVerified { run_id, seq });
            } else {
                assert_eq!(answer, first);
            }
        }
        *self.observed.lock().unwrap() = Some((reference, first));
        self.replied.notify_one();
        Ok(answer)
    }
}

fn home(id: &str) -> ShardId {
    execution_home_bundle(DEFAULT_NAMESPACE_ID.0.as_bytes(), id.as_bytes(), 8)
}

fn edge_context(request_id: &str, now: time::OffsetDateTime) -> EdgeContext {
    EdgeContext {
        request_id: RequestId::new(request_id),
        claims: None,
        auth_principal: None,
        namespace: Some(ResolvedNamespace::default()),
        received_at: now,
        is_long_poll: false,
    }
}

fn initial(workflow: &str, request_id: Option<&str>) -> Transition {
    let mut req = valid();
    req.workflow_id = workflow.into();
    req.namespace = "default".into();
    req.request_id = request_id
        .map(str::to_owned)
        .unwrap_or_else(|| format!("start-{workflow}"));
    let now = TestClock::new().now();
    let context = edge_context(&req.request_id, now);
    let mut request = signal_with_start_request(
        translate::signal_with_start_history_request(req).unwrap(),
        &context,
        now,
    )
    .unwrap();
    if let Some(id) = request_id {
        request.signal_name = "client-signal".into();
        let run = RunId(id.parse().unwrap());
        request.run_id = run;
        request.run_key = RunKey::derive(request.namespace_id, &request.workflow_id, run);
        request.first_execution_run_id = Some(run);
        request.original_execution_run_id = Some(run);
    }
    BasicKernel
        .apply(LoadedRun::Absent, KernelCommand::SignalWithStart(request))
        .unwrap()
}

async fn node<R: RunRepository + 'static>(
    repo: Arc<R>,
    store: Arc<InMemoryStore>,
    mut service: WorkflowService,
    name: &str,
    home: ShardId,
    case: Case,
) -> (Arc<TokeiraRuntime<R>>, Arc<Enabled>) {
    let registry = NexusEndpointRegistry::default();
    let cache = Arc::new(InMemoryNamespaceCache::new());
    cache.insert(ResolvedNamespace::default()).await.unwrap();
    let clock: Arc<dyn Clock> = if matches!(case, Case::Skew) {
        Arc::new(Ahead(TestClock::new()))
    } else {
        Arc::new(TestClock::new())
    };
    service.interceptors = Arc::new(
        crate::interceptors::EdgeInterceptors::permissive(cache.clone()).with_clock(clock.clone()),
    );
    let runtime = Arc::new(TokeiraRuntime::new_with_construction(
        repo,
        2,
        LaneConfig {
            controller_managed_placement: true,
            ..Default::default()
        },
        Default::default(),
        Default::default(),
        Default::default(),
        Default::default(),
        registry.clone(),
        Arc::new(NoopNexusHttpClient),
        Default::default(),
        8,
        name.into(),
        format!("{name}:1"),
        false,
        Some(cache),
        clock,
        RuntimeConstruction::manual(Arc::new(RandomIdentities), RuntimeShutdownHandle::manual()),
    ));
    service.runtime = Arc::new(RuntimeAdapter::new(runtime.clone()));
    service.repo = store.clone();
    let handler = Arc::new(Enabled {
        service,
        case,
        store: store.clone(),
        hydrated: Barrier::new(2),
        executions: AtomicUsize::new(0),
        answers: Mutex::default(),
        observed_completion: Mutex::default(),
    });
    registry
        .attach_system(&(handler.clone() as Arc<dyn SystemNexusHandler>))
        .unwrap();
    store
        .try_acquire_bundle(home, name.into(), format!("{name}:1"))
        .await
        .unwrap();
    runtime
        .recover_self_assigned_shard(home, ShardEpoch(1))
        .await
        .unwrap();
    (runtime, handler)
}

async fn close_target(receiver: &Node, key: RunKey, now: time::OffsetDateTime) {
    let command = KernelCommand::Terminate(tokeira_kernel::TerminateRequest {
        first_execution_run_id: None,
        reason: "closed".into(),
        details: None,
        identity: "caller".into(),
        links: Vec::new(),
        request: tokeira_types::RequestContext::unattributed(now),
        now,
    });
    assert!(matches!(
        receiver.submit(key, command).await.unwrap(),
        CommitResult::Applied { .. }
    ));
}

struct Exchange {
    store: Arc<InMemoryStore>,
    caller: String,
    source: RunKey,
    op: PendingNexusOperation,
    sender: Arc<Node>,
    receiver: Arc<Node>,
    source_handler: Arc<Enabled>,
    target_handler: Arc<Enabled>,
    peer: Arc<Peer>,
}

async fn seed(
    req: &Request,
    mut op: PendingNexusOperation,
    case: Case,
    existing: bool,
) -> (Arc<InMemoryStore>, String, RunKey, PendingNexusOperation) {
    let store = Arc::new(InMemoryStore::with_shard_count(8));
    let target_home = home(&req.workflow_id);
    let caller = (0..)
        .map(|i| format!("caller-{i}"))
        .find(|id| home(id) != target_home)
        .unwrap();
    let mut start = initial(&caller, None);
    if let Case::RunTimeout(limit) = case {
        start.next_state.workflow_run_timeout = Some(limit);
    }
    op.scheduled_at = start.next_state.started_at;
    start.next_state.last_event_id += 1;
    op.scheduled_event_id = start.next_state.last_event_id;
    start.history_events.push(HistoryEvent {
        event_group_markers: vec![],
        user_metadata: None,
        event_id: op.scheduled_event_id,
        happened_at: op.scheduled_at,
        kind: HistoryEventKind::NexusOperationScheduled {
            workflow_task_completed_event_id: 0,
            operation_id: op.operation_id.clone(),
            endpoint: op.endpoint.clone(),
            endpoint_id: String::new(),
            service: op.service.clone(),
            operation: op.operation.clone(),
            input: op.input.clone(),
            nexus_header: Default::default(),
            schedule_to_close_timeout: op.schedule_to_close_timeout,
            schedule_to_start_timeout: op.schedule_to_start_timeout,
            start_to_close_timeout: None,
        },
    });
    start.event_principals.push(None);
    start
        .next_state
        .pending_nexus_operations
        .insert(op.operation_id.clone(), op.clone());
    let source = start.next_state.run_key;
    store
        .commit_transition(source, start, WriteFence::Unfenced)
        .await
        .unwrap();
    if existing {
        let start = initial(
            &req.workflow_id,
            matches!(case, Case::Collision).then_some(op.operation_id.as_str()),
        );
        store
            .commit_transition(start.next_state.run_key, start, WriteFence::Unfenced)
            .await
            .unwrap();
    }
    tokeira_storage::prepare_execution_placement(store.as_ref())
        .await
        .unwrap();
    (store, caller, source, op)
}

async fn prepare(
    req: &Request,
    op: PendingNexusOperation,
    case: Case,
    existing: bool,
    repeats: usize,
    local: bool,
) -> Exchange {
    let (store, caller, source, op) = seed(req, op, case, existing).await;
    let target_home = home(&req.workflow_id);
    let (service, original, ..) = update_test_service().await.unwrap();
    original.shutdown_handle().begin_shutdown();
    let (sender, source_handler) = node(
        store.clone(),
        store.clone(),
        service.clone(),
        "source",
        home(&caller),
        if local || matches!(case, Case::Repeat(_)) {
            case
        } else {
            Case::Deliver
        },
    )
    .await;
    let refusal = match case {
        Case::Legacy => Some(Refusal::Legacy),
        Case::Intermediary => Some(Refusal::Intermediary),
        _ => None,
    };
    let (receiver, target_handler) = if local {
        store
            .try_acquire_bundle(target_home, "source".into(), "source:1".into())
            .await
            .unwrap();
        sender
            .recover_self_assigned_shard(target_home, ShardEpoch(1))
            .await
            .unwrap();
        (sender.clone(), source_handler.clone())
    } else {
        node(
            store.clone(),
            store.clone(),
            service,
            "destination",
            target_home,
            case,
        )
        .await
    };
    let peer = Arc::new(Peer {
        transport: system_peer(receiver.clone(), refusal),
        replied: Notify::new(),
        store: store.clone(),
        case,
        repeats,
        observed: Mutex::default(),
    });
    if !local {
        sender.set_outbound_delivery_transport(peer.clone());
    }
    Exchange {
        store,
        caller,
        source,
        op,
        sender,
        receiver,
        source_handler,
        target_handler,
        peer,
    }
}

async fn exercise(case: Case, existing: bool, repeats: usize) {
    let policy = if matches!(case, Case::Replace) {
        Conflict::TerminateExisting
    } else {
        Conflict::Unspecified
    };
    exercise_policy(case, existing, repeats, policy, None).await;
}

async fn exercise_policy(
    case: Case,
    existing: bool,
    repeats: usize,
    conflict: Conflict,
    closed: Option<Reuse>,
) {
    let mut req = valid();
    req.workflow_id_conflict_policy = conflict as i32;
    req.workflow_id_reuse_policy = closed.unwrap_or(Reuse::Unspecified) as i32;
    let replace = conflict == Conflict::TerminateExisting;
    let lost = matches!(case, Case::LostReply);
    let collision = matches!(case, Case::Collision);
    let rejected = closed == Some(Reuse::RejectDuplicate);
    let fresh = replace || closed.is_some();
    let duplicate = ((lost || collision) && !fresh) || matches!(case, Case::Concurrent);
    let mut op = pending(&req);
    if matches!(case, Case::Skew) {
        op.schedule_to_close_timeout = Some(time::Duration::minutes(1));
    }
    let Exchange {
        store,
        caller,
        source,
        op,
        sender,
        receiver,
        source_handler: _source,
        target_handler: _target,
        peer,
    } = prepare(&req, op, case, existing, repeats, false).await;
    let workflow = WorkflowId(req.workflow_id.clone());
    let mut initial_key = store
        .find_latest_run(DEFAULT_NAMESPACE_ID, &workflow)
        .await
        .unwrap();
    if collision && closed.is_some() {
        close_target(&receiver, initial_key.unwrap(), op.scheduled_at).await;
    }
    let began = tokio::time::Instant::now();
    let mut passes = sender.manual_passes();
    passes.outbound.run_once().await;
    passes.outbound.join_in_flight().await;

    if matches!(case, Case::Timeout) {
        assert_eq!(began.elapsed(), std::time::Duration::from_secs(10));
    }
    if lost {
        initial_key = store
            .find_latest_run(DEFAULT_NAMESPACE_ID, &workflow)
            .await
            .unwrap();
        if closed.is_some() {
            close_target(&receiver, initial_key.unwrap(), op.scheduled_at).await;
        }
        let LoadedRun::Existing(state) = store.load_run(source).await.unwrap() else {
            panic!("source")
        };
        assert_eq!(state.pending_nexus_operations[&op.operation_id].attempt, 1);
        let mut tick = tokio::time::interval(passes.outbound.bounds().fallback);
        let budget = passes.outbound.bounds().failure_backoff.unwrap();
        tokio::time::timeout(budget, async {
            loop {
                tokio::select! {
                    biased;
                    _ = peer.replied.notified() => break,
                    _ = tick.tick() => passes.outbound.run_once().await,
                }
            }
            passes.outbound.join_in_flight().await;
        })
        .await
        .expect("retry delivered");
    }
    let LoadedRun::Existing(state) = store.load_run(source).await.unwrap() else {
        panic!("source")
    };
    let target = store
        .find_latest_run(DEFAULT_NAMESPACE_ID, &WorkflowId(req.workflow_id.clone()))
        .await
        .unwrap();
    let history = store.read_history_to_end(source, 0).await.unwrap();
    let observed = peer.observed.lock().unwrap().clone();
    if rejected {
        assert_eq!(target, initial_key);
        assert!(state.pending_nexus_operations.is_empty());
        let Outcome::SystemFailure(error) = observed.unwrap().1 else {
            panic!("reuse should fail")
        };
        assert_eq!(error.code, Code::AlreadyExists);
        assert!(
            error
                .message
                .starts_with("WorkflowExecutionAlreadyStarted: ")
        );
        assert!(
            history
                .iter()
                .any(|e| matches!(e.kind, HistoryEventKind::NexusOperationFailed { .. }))
        );
        sender.shutdown_handle().begin_shutdown();
        receiver.shutdown_handle().begin_shutdown();
        return;
    }
    if (lost && fresh) || (collision && closed.is_some()) || (existing && replace) {
        let initial_key = initial_key.unwrap();
        let LoadedRun::Existing(previous) = store.load_run(initial_key).await.unwrap() else {
            panic!("missing first target")
        };
        assert_eq!(previous.status, tokeira_types::ExecutionStatus::Terminated);
        let key = target.unwrap();
        assert_ne!(key, initial_key);
    }
    match case {
        Case::Repeat(_)
        | Case::RunTimeout(_)
        | Case::TransientOnce(_)
        | Case::LoseOnce
        | Case::SlowUnavailable
        | Case::RetryTimeout
        | Case::SystemOverload => unreachable!(),
        Case::Deliver
        | Case::LostReply
        | Case::Replace
        | Case::Skew
        | Case::Concurrent
        | Case::Collision => {
            let (reference, first) = observed.expect("target owner answered");
            let LoadedRun::Existing(current) = store.load_run(target.unwrap()).await.unwrap()
            else {
                panic!("missing target")
            };
            assert!(current.status.is_open());
            let target_id = current.run_id;
            if fresh || (!existing && !lost) {
                assert_eq!(reference.destination, current.run_key);
            }
            if duplicate {
                assert!(
                    matches!(first, Outcome::DuplicateVerified { run_id, .. } if run_id == target_id)
                );
            } else {
                assert!(
                    matches!(first, Outcome::Applied { run_id, .. } if run_id == target_id),
                    "{case:?} {first:?}"
                );
            }
            assert!(state.pending_nexus_operations.is_empty());
            let response = recorded_completion(&history);
            assert_eq!(response.run_id, target_id.0.to_string());
            assert_eq!(
                response.started,
                (!existing || fresh) && repeats == 0 && !duplicate,
                "{case:?}"
            );
            assert_eq!(
                peer.transport.deliver(reference, None).await.unwrap(),
                Outcome::Obsolete
            );
        }
        Case::Stale => {
            assert_eq!(observed.unwrap().1, Outcome::NotOwner);
            assert_eq!(state.pending_nexus_operations[&op.operation_id], op);
        }
        Case::Advanced => {
            assert_eq!(observed.unwrap().1, Outcome::Obsolete);
            let saved = &state.pending_nexus_operations[&op.operation_id];
            assert_eq!(saved.attempt, 1);
            assert!(saved.next_attempt_at.is_some());
        }
        Case::Legacy
        | Case::Intermediary
        | Case::Timeout
        | Case::NotOwner
        | Case::Service(_)
        | Case::WrongTarget
        | Case::LeaseLost
        | Case::Malformed => {
            match case {
                Case::WrongTarget => assert_eq!(observed.unwrap().1, Outcome::Obsolete),
                Case::LeaseLost | Case::NotOwner => {
                    assert_eq!(observed.unwrap().1, Outcome::NotOwner)
                }
                Case::Legacy => {
                    assert_eq!(observed.unwrap().1, Outcome::Retryable)
                }
                Case::Intermediary | Case::Timeout => assert!(observed.is_none()),
                _ => {}
            }
            let error = match case {
                Case::Timeout => SystemNexusFailure {
                    system_resource_exhausted: false,
                    code: Code::DeadlineExceeded,
                    message: "DeadlineExceeded: context deadline exceeded".into(),
                },
                Case::Malformed => SystemNexusFailure {
                    system_resource_exhausted: false,
                    code: Code::InvalidArgument,
                    message: "InvalidArgument: invalid system Nexus delivery reference".into(),
                },
                Case::Service(code) => service_error(EdgeError::ForwardedStatus(Box::new(
                    Status::new(code, "service answer"),
                ))),
                _ => service_error(EdgeError::ServiceUnavailable(
                    "system Nexus target owner unavailable".into(),
                )),
            };
            match service_failure(&RandomIdentities, &op, error, op.scheduled_at) {
                NexusResolution::AttemptFailed { failure, .. } => {
                    let saved = &state.pending_nexus_operations[&op.operation_id];
                    assert_eq!(saved.attempt, 1, "{case:?}");
                    assert_eq!(saved.last_attempt_failure.as_ref(), Some(&failure));
                    assert!(saved.next_attempt_at.is_some());
                }
                NexusResolution::Failed { failure } => {
                    assert!(state.pending_nexus_operations.is_empty());
                    assert!(history.iter().any(|e| matches!(&e.kind,
                        HistoryEventKind::NexusOperationFailed { failure: saved, .. } if *saved == failure)));
                }
                _ => panic!("service failure expected"),
            }
        }
    }
    let delivered = matches!(
        case,
        Case::Deliver
            | Case::LostReply
            | Case::Replace
            | Case::Skew
            | Case::Concurrent
            | Case::Collision
    );
    assert_eq!(target.is_some(), existing || delivered);
    if let Some(key) = target {
        let events = store.read_history_to_end(key, 0).await.unwrap();
        let signals: Vec<_> = events
            .iter()
            .filter_map(|e| match &e.kind {
                HistoryEventKind::WorkflowExecutionSignaled {
                    request_id, links, ..
                } => Some((request_id, links)),
                _ => None,
            })
            .collect();
        assert_eq!(
            signals.len(),
            usize::from(existing && !fresh) + usize::from(delivered && !(collision && duplicate))
        );
        if delivered {
            let (request_id, links) = signals.last().unwrap();
            assert_eq!(**request_id, op.operation_id);
            if collision && duplicate {
                assert!(links.is_empty());
            } else {
                assert!(
                    matches!(&links[..], [Link::WorkflowEvent { workflow_id, .. }] if workflow_id == &caller)
                );
            }
        }
    }
    for node in [sender, receiver] {
        node.shutdown_handle().begin_shutdown();
    }
}

#[tokio::test(start_paused = true)]
async fn describe_and_remote_start_keep_the_last_completed_attempt_on_retry() {
    let request = valid();
    let mut op = pending(&request);
    let now = TestClock::new().now();
    let completed = now - time::Duration::milliseconds(830);
    let failure = tokeira_proto::failure::Failure {
        message: "retry this start".into(),
        ..Default::default()
    };
    op.attempt = 1;
    op.last_attempt_complete_time = Some(completed);
    op.last_attempt_failure = Some(tokeira_proto::conversions::common::failure_to_payload(
        &failure,
    ));
    op.next_attempt_at = Some(now);
    let case = prepare(&request, op, Case::Deliver, false, 0, false).await;
    let retry = KernelCommand::NexusOperationRetry(tokeira_kernel::NexusOperationRetryRequest {
        operation_id: case.op.operation_id.clone(),
        scheduled_event_id: case.op.scheduled_event_id,
        now,
    });
    assert!(matches!(
        case.sender.submit(case.source, retry).await.unwrap(),
        CommitResult::Applied { .. }
    ));
    let LoadedRun::Existing(mut state) = case.store.load_run(case.source).await.unwrap() else {
        panic!("missing retry")
    };
    let operations = crate::translate::describe_pending_nexus_operations(&state);
    let [operation] = operations.as_slice() else {
        panic!("one pending start")
    };
    let info = crate::grpc::translate::pending_nexus_operation_to_proto(operation);
    assert_eq!(
        info.state,
        tokeira_proto::enums::PendingNexusOperationState::Scheduled as i32
    );
    assert!(info.next_attempt_schedule_time.is_none());
    assert_eq!(info.attempt, 1);
    assert_eq!(info.last_attempt_failure.as_ref(), Some(&failure));
    assert_eq!(
        info.last_attempt_complete_time,
        Some(prost_types::Timestamp {
            seconds: completed.unix_timestamp(),
            nanos: completed.nanosecond() as i32,
        })
    );
    state
        .pending_nexus_operations
        .get_mut(&case.op.operation_id)
        .unwrap()
        .delivery_stopped = true;
    let stopped = crate::translate::describe_pending_nexus_operations(&state);
    assert_eq!(
        crate::grpc::translate::pending_nexus_operation_to_proto(&stopped[0]),
        info
    );
    let mut pass = case.sender.manual_passes().outbound;
    pass.run_once().await;
    pass.join_in_flight().await;
    assert_eq!(
        *case.target_handler.observed_completion.lock().unwrap(),
        Some(completed)
    );
    case.shutdown();
}

#[tokio::test(start_paused = true)]
async fn system_nexus_two_owners_verify_duplicate_before_resolving() {
    for existing in [false, true] {
        exercise(Case::Deliver, existing, 0).await;
        exercise(Case::Deliver, existing, 1).await;
    }
}

#[tokio::test(start_paused = true)]
async fn system_nexus_stale_source_cannot_deliver() {
    exercise(Case::Stale, false, 0).await;
}

#[tokio::test(start_paused = true)]
async fn system_nexus_lost_reply_is_verified_across_attempts() {
    for existing in [true, false] {
        exercise(Case::LostReply, existing, 1).await;
    }
}

#[tokio::test(start_paused = true)]
async fn system_nexus_checks_placement_and_replacement() {
    exercise(Case::NotOwner, false, 1).await;
    exercise(Case::WrongTarget, false, 1).await;
    exercise(Case::Replace, true, 0).await;
    exercise(Case::Replace, true, 1).await;
}

#[tokio::test(start_paused = true)]
async fn system_nexus_unknown_phase_records_an_attempt() {
    exercise(Case::Legacy, false, 1).await;
    exercise(Case::Intermediary, false, 0).await;
    exercise(Case::Timeout, false, 0).await;
    exercise(Case::Malformed, false, 0).await;
}

#[tokio::test(start_paused = true)]
async fn system_nexus_concurrent_creates_share_one_signal() {
    exercise(Case::Concurrent, false, 0).await;
}

#[tokio::test(start_paused = true)]
async fn system_nexus_commit_rechecks_both_owners_and_attempt() {
    exercise(Case::LeaseLost, false, 0).await;
    exercise(Case::Advanced, false, 0).await;
}

#[tokio::test(start_paused = true)]
async fn system_nexus_deadline_uses_caller_clock() {
    exercise(Case::Skew, false, 0).await;
}

#[tokio::test(start_paused = true)]
async fn system_nexus_client_id_and_lost_reply_follow_running_conflict_policy() {
    for policy in [
        Conflict::Unspecified,
        Conflict::UseExisting,
        Conflict::TerminateExisting,
    ] {
        exercise_policy(Case::Collision, true, 0, policy, None).await;
        exercise_policy(Case::LostReply, false, 0, policy, None).await;
    }
}

#[tokio::test(start_paused = true)]
async fn system_nexus_client_id_and_lost_reply_follow_closed_reuse_policy() {
    for policy in [
        Reuse::AllowDuplicate,
        Reuse::AllowDuplicateFailedOnly,
        Reuse::RejectDuplicate,
    ] {
        exercise_policy(
            Case::Collision,
            true,
            0,
            Conflict::UseExisting,
            Some(policy),
        )
        .await;
        exercise_policy(
            Case::LostReply,
            false,
            0,
            Conflict::UseExisting,
            Some(policy),
        )
        .await;
    }
}

impl Exchange {
    async fn latest(&self) -> Option<RunKey> {
        self.store
            .find_latest_run(DEFAULT_NAMESPACE_ID, &WorkflowId(valid().workflow_id))
            .await
            .unwrap()
    }

    async fn invoke(&self, pass: &mut RuntimePass<InMemoryStore>) -> NexusResolution {
        let count = self.source_handler.answers.lock().unwrap().len();
        let mut tick = tokio::time::interval(pass.bounds().fallback);
        tokio::time::timeout(pass.bounds().failure_backoff.unwrap(), async {
            loop {
                tick.tick().await;
                pass.run_once().await;
                pass.join_in_flight().await;
                if let Some(result) = self.source_handler.answers.lock().unwrap().get(count) {
                    return result.clone();
                }
            }
        })
        .await
        .expect("invocation within the outbound retry bound")
    }

    fn shutdown(&self) {
        self.sender.shutdown_handle().begin_shutdown();
        self.receiver.shutdown_handle().begin_shutdown();
    }
}

fn recorded_completion(history: &[HistoryEvent]) -> SignalWithStartWorkflowExecutionResponse {
    let (result, links) = history
        .iter()
        .find_map(|event| match &event.kind {
            HistoryEventKind::NexusOperationCompleted { result, links, .. } => {
                Some((result, links))
            }
            _ => None,
        })
        .expect("operation completed");
    decode_completion(result, links)
}

fn completed(result: NexusResolution) -> SignalWithStartWorkflowExecutionResponse {
    let NexusResolution::Completed { result, links } = result else {
        panic!("expected completion, got {result:?}")
    };
    decode_completion(&result, &links)
}

fn decode_completion(
    result: &Payloads,
    links: &[Link],
) -> SignalWithStartWorkflowExecutionResponse {
    let response =
        SignalWithStartWorkflowExecutionResponse::decode(result.0[0].data.as_slice()).unwrap();
    assert!(response.first_execution_run_id.is_empty());
    assert_eq!(links.len(), 1);
    assert_eq!(
        translate::kernel_link_to_proto(&links[0]),
        *response.signal_link.as_ref().unwrap()
    );
    response
}

#[derive(Clone, Copy, Debug)]
enum BetweenCalls {
    Keep,
    TerminateExisting,
    Close(Reuse),
    ClientReplacement,
}

async fn repeat(
    local: bool,
    between: BetweenCalls,
    existing: bool,
    retries: usize,
    signal: String,
) {
    let mut req = valid();
    req.signal_name = signal;
    req.workflow_id_conflict_policy = if matches!(between, BetweenCalls::TerminateExisting) {
        Conflict::TerminateExisting
    } else {
        Conflict::UseExisting
    } as i32;
    if let BetweenCalls::Close(policy) = between {
        req.workflow_id_reuse_policy = policy as i32;
    }
    let case = prepare(
        &req,
        pending(&req),
        Case::Repeat(retries),
        existing,
        0,
        local,
    )
    .await;
    let mut passes = case.sender.manual_passes();
    let first = completed(case.invoke(&mut passes.outbound).await);
    assert_eq!(first.started, !existing);
    let first_key = case.latest().await.unwrap();
    let first_history = case.store.read_history_to_end(first_key, 0).await.unwrap();
    let LoadedRun::Existing(source) = case.store.load_run(case.source).await.unwrap() else {
        panic!()
    };
    assert_eq!(
        source.pending_nexus_operations[&case.op.operation_id],
        case.op
    );
    let replacement = match between {
        BetweenCalls::Close(_) => {
            close_target(&case.receiver, first_key, case.op.scheduled_at).await;
            None
        }
        BetweenCalls::ClientReplacement => {
            let mut client = valid();
            client.namespace = "default".into();
            client.request_id = "replacement".into();
            client.workflow_id_conflict_policy = Conflict::TerminateExisting as i32;
            let answer = case
                .target_handler
                .service
                .signal_with_start_workflow_execution(
                    &Default::default(),
                    translate::signal_with_start_request_to_edge(client).unwrap(),
                )
                .await
                .unwrap();
            assert!(answer.started);
            Some(answer.run_id.0.to_string())
        }
        _ => None,
    };
    for _ in 0..retries {
        let result = case.invoke(&mut passes.outbound).await;
        if matches!(between, BetweenCalls::Close(Reuse::RejectDuplicate)) {
            assert!(
                matches!(result, NexusResolution::Failed { .. }),
                "{result:?}"
            );
            assert_eq!(case.latest().await, Some(first_key));
            let history = case
                .store
                .read_history_to_end(case.source, 0)
                .await
                .unwrap();
            assert!(history.iter().any(|event| matches!(&event.kind, HistoryEventKind::NexusOperationFailed { failure, .. } if tokeira_proto::conversions::common::payload_to_failure(failure).cause.unwrap().message.starts_with("WorkflowExecutionAlreadyStarted: "))));
            case.shutdown();
            return;
        }
        let answer = completed(result);
        let current = case.latest().await.unwrap();
        match between {
            BetweenCalls::Keep => {
                assert_eq!(
                    answer,
                    SignalWithStartWorkflowExecutionResponse {
                        started: false,
                        ..first.clone()
                    }
                );
                assert_eq!(
                    first_history,
                    case.store.read_history_to_end(first_key, 0).await.unwrap()
                );
            }
            BetweenCalls::TerminateExisting | BetweenCalls::Close(_) => {
                assert!(answer.started);
                assert_ne!(answer.run_id, first.run_id);
                assert_ne!(current, first_key);
                let LoadedRun::Existing(previous) = case.store.load_run(first_key).await.unwrap()
                else {
                    panic!()
                };
                assert_eq!(previous.status, tokeira_types::ExecutionStatus::Terminated);
            }
            BetweenCalls::ClientReplacement => {
                assert!(!answer.started);
                assert_eq!(Some(&answer.run_id), replacement.as_ref());
            }
        }
        assert_eq!(
            current,
            RunKey::derive(
                DEFAULT_NAMESPACE_ID,
                &WorkflowId(req.workflow_id.clone()),
                RunId(answer.run_id.parse().unwrap())
            )
        );
        let events = case.store.read_history_to_end(current, 0).await.unwrap();
        let signals = events
            .iter()
            .filter_map(|event| match &event.kind {
                HistoryEventKind::WorkflowExecutionSignaled {
                    request_id,
                    links,
                    signal_name,
                    ..
                } if request_id == &case.op.operation_id => Some((signal_name, links)),
                _ => None,
            })
            .collect::<Vec<_>>();
        assert_eq!(signals.len(), 1);
        assert_eq!(signals[0].0, &req.signal_name);
        let link = Link::WorkflowEvent {
            namespace: "default".into(),
            workflow_id: case.caller.clone(),
            run_id: source.run_id.0.to_string(),
            reference: Some(LinkWorkflowEventReference::Event {
                event_id: case.op.scheduled_event_id,
                event_type: EventType::NexusOperationScheduled as i32,
            }),
        };
        assert_eq!(signals[0].1, &[link]);
    }
    assert_eq!(
        case.target_handler.executions.load(Ordering::SeqCst),
        retries + 1
    );
    let history = case
        .store
        .read_history_to_end(case.source, 0)
        .await
        .unwrap();
    assert_eq!(
        history
            .iter()
            .filter(|e| matches!(e.kind, HistoryEventKind::NexusOperationCompleted { .. }))
            .count(),
        1
    );
    case.shutdown();
}

#[tokio::test(start_paused = true)]
async fn system_nexus_repeat_replaces_its_own_run() {
    for local in [true, false] {
        repeat(
            local,
            BetweenCalls::TerminateExisting,
            false,
            1,
            "replace".into(),
        )
        .await;
    }
}

#[tokio::test(start_paused = true)]
async fn system_nexus_repeat_applies_reuse_to_its_closed_run() {
    for local in [true, false] {
        for policy in [Reuse::AllowDuplicate, Reuse::RejectDuplicate] {
            repeat(
                local,
                BetweenCalls::Close(policy),
                false,
                1,
                "closed".into(),
            )
            .await;
        }
    }
}

#[tokio::test(start_paused = true)]
async fn system_nexus_repeat_signals_client_replacement() {
    for local in [true, false] {
        repeat(
            local,
            BetweenCalls::ClientReplacement,
            false,
            1,
            "client".into(),
        )
        .await;
    }
}

#[tokio::test(start_paused = true)]
async fn system_nexus_repeat_validates_use_existing() {
    for local in [true, false] {
        repeat(local, BetweenCalls::Keep, false, 1, "keep".into()).await;
    }
}

/// Another request of a client has used the operation's ID for the run: the plain
/// start that created it, or a cancellation. The operation still signals the run,
/// once, and proves its own commit. A repeat of the operation is a duplicate
/// (`service/history/api/signalwithstartworkflow/signal_with_start_workflow.go:319-343`;
/// `service/history/workflow/mutable_state_impl.go:2511-2530 @ v1.32.0`).
#[tokio::test(start_paused = true)]
async fn system_nexus_signals_a_run_that_holds_its_id_for_another_request() {
    for local in [true, false] {
        for cancels in [false, true] {
            let mut req = valid();
            req.workflow_id_conflict_policy = Conflict::UseExisting as i32;
            let case = prepare(&req, pending(&req), Case::Repeat(1), false, 0, local).await;
            let id = case.op.operation_id.clone();
            let now = case.op.scheduled_at;
            let start_id = if cancels { "client" } else { id.as_str() };
            let start = StartWorkflowExecutionRequest {
                namespace: "default".into(),
                workflow_id: req.workflow_id.clone(),
                workflow_type: req.workflow_type.clone(),
                task_queue: req.task_queue.clone(),
                request_id: start_id.into(),
                ..Default::default()
            };
            let start = start_request(
                translate::start_request_to_edge(start).unwrap(),
                &edge_context(start_id, now),
                now,
            )
            .unwrap();
            let key = start.run_key;
            let execution = tokeira_types::ExecutionRef {
                namespace_id: start.namespace_id,
                workflow_id: start.workflow_id.clone(),
                run_id: None,
            };
            let started = case.receiver.start_workflow(start).await.unwrap();
            assert!(matches!(started, CommitResult::Applied { .. }));
            if cancels {
                let cancel = tokeira_kernel::CancelRequest {
                    first_execution_run_id: None,
                    reason: "stop".into(),
                    external_initiator: None,
                    external_initiated_event_id: 0,
                    links: Vec::new(),
                    request: tokeira_types::RequestContext {
                        request_id: tokeira_types::RequestId(id.clone()),
                        ..tokeira_types::RequestContext::unattributed(now)
                    },
                    now,
                };
                let cancelled = case.receiver.cancel_workflow(execution, cancel).await;
                assert!(matches!(cancelled.unwrap(), CommitResult::Applied { .. }));
            }

            let mut passes = case.sender.manual_passes();
            let mut answers = Vec::new();
            for _ in 0..2 {
                answers.push(completed(case.invoke(&mut passes.outbound).await));
                let history = case.store.read_history_to_end(key, 0).await.unwrap();
                let signals = history
                    .iter()
                    .filter(|event| {
                        matches!(&event.kind, HistoryEventKind::WorkflowExecutionSignaled { request_id, .. }
                            if *request_id == id)
                    })
                    .count();
                assert_eq!(signals, 1, "local={local} cancels={cancels}");
                assert_eq!(case.latest().await, Some(key));
            }
            assert!(!answers[0].started);
            assert_eq!(answers[0], answers[1]);
            case.shutdown();
        }
    }
}

#[tokio::test(start_paused = true)]
async fn system_nexus_minimum_precedes_delivery() {
    let recorder = DebuggingRecorder::new();
    let _metrics = metrics::set_default_local_recorder(&recorder);
    let mut skipped = 0;
    for local in [true, false] {
        for millis in [1499, 1500, 1501] {
            let req = valid();
            let timeout = time::Duration::milliseconds(millis + 1000);
            let longer = time::Duration::minutes(1);
            let start_timeout = (millis < 1500).then_some(NexusTimeoutType::ScheduleToStart);
            let close_timeout = (millis < 1500).then_some(NexusTimeoutType::ScheduleToClose);
            for (start, close, scenario, expected_timeout) in [
                (Some(timeout), Some(longer), Case::Deliver, start_timeout),
                (Some(timeout), Some(timeout), Case::Deliver, start_timeout),
                (None, Some(timeout), Case::Deliver, close_timeout),
                (
                    None,
                    Some(timeout),
                    Case::RunTimeout(timeout),
                    close_timeout,
                ),
                // The fixture writes history directly. A recorded longer start or
                // absent close survives recovery on either owner. Only the
                // command handler applies the bounds (components/nexusoperations/workflow/commands.go:193-234,
                // components/nexusoperations/executors.go:220-230 @ v1.32.0).
                (Some(longer), Some(timeout), Case::Deliver, None),
                (None, None, Case::RunTimeout(timeout), None),
            ] {
                let mut op = pending(&req);
                op.schedule_to_start_timeout = start;
                op.schedule_to_close_timeout = close;
                let case = prepare(&req, op, scenario, false, 0, local).await;
                let mut passes = case.sender.manual_passes();
                tokio::time::advance(std::time::Duration::from_secs(1)).await;
                passes.outbound.run_once().await;
                passes.outbound.join_in_flight().await;
                let history = case
                    .store
                    .read_history_to_end(case.source, 0)
                    .await
                    .unwrap();
                let admitted = expected_timeout.is_none();
                skipped += u64::from(!admitted);
                assert_eq!(
                    case.target_handler.executions.load(Ordering::SeqCst),
                    usize::from(admitted)
                );
                assert_eq!(case.latest().await.is_some(), admitted);
                assert_eq!(
                    case.peer.observed.lock().unwrap().is_some(),
                    !local && admitted
                );
                assert!(history.iter().any(|e| match e.kind {
                    HistoryEventKind::NexusOperationCompleted { .. } => admitted,
                    HistoryEventKind::NexusOperationTimedOut {
                        timeout_type: actual,
                        ..
                    } => Some(actual) == expected_timeout,
                    _ => false,
                }));
                case.shutdown();
            }
        }
    }
    let count = recorder
        .snapshotter()
        .snapshot()
        .into_vec()
        .into_iter()
        .filter(|(key, _, _, _)| {
            key.key().name() == tokeira_runtime::metrics::NEXUS_OUTBOUND_REQUESTS_TOTAL
                && key
                    .key()
                    .labels()
                    .any(|l| l.key() == "outcome" && l.value() == "operation-timeout")
        })
        .map(|(_, _, _, value)| match value {
            DebugValue::Counter(count) => count,
            _ => unreachable!(),
        })
        .sum::<u64>();
    assert_eq!(count, skipped);
}

#[tokio::test(start_paused = true)]
async fn system_nexus_call_wait_respects_source_budget() {
    for local in [true, false] {
        for (limit, expected) in [(None, 10), (Some(15), 10), (Some(3), 3)] {
            let req = valid();
            let mut op = pending(&req);
            op.schedule_to_start_timeout = limit.map(time::Duration::seconds);
            let case = prepare(&req, op, Case::Timeout, false, 0, local).await;
            let mut passes = case.sender.manual_passes();
            let begin = tokio::time::Instant::now();
            passes.outbound.run_once().await;
            tokio::time::timeout(
                std::time::Duration::from_secs(11),
                passes.outbound.join_in_flight(),
            )
            .await
            .unwrap();
            assert_eq!(begin.elapsed(), std::time::Duration::from_secs(expected));
            let LoadedRun::Existing(source) = case.store.load_run(case.source).await.unwrap()
            else {
                panic!()
            };
            let saved = &source.pending_nexus_operations[&case.op.operation_id];
            let NexusResolution::AttemptFailed { failure, .. } = service_failure(
                &RandomIdentities,
                &case.op,
                SystemNexusFailure {
                    system_resource_exhausted: false,
                    code: Code::DeadlineExceeded,
                    message: "DeadlineExceeded: context deadline exceeded".into(),
                },
                case.op.scheduled_at,
            ) else {
                panic!()
            };
            assert_eq!(saved.last_attempt_failure.as_ref(), Some(&failure));
            assert!(saved.next_attempt_at.is_some());
            assert!(case.latest().await.is_none());
            case.shutdown();
        }
    }
}

#[derive(Debug)]
struct VerificationRead {
    peer: Arc<Peer>,
    reads: AtomicUsize,
}

#[async_trait]
impl StoreHook for VerificationRead {
    async fn before(&self, call: &StoreCall) -> StoreDecision {
        if call.method == "lookup_request_dedupe" {
            let observed = self.peer.observed.lock().unwrap();
            let (reference, outcome) = observed.as_ref().expect("peer has replied");
            assert!(matches!(outcome, Outcome::Applied { .. }));
            assert_eq!(reference.authority.operation().unwrap().attempt, 0);
            if self.reads.fetch_add(1, Ordering::SeqCst) == 0 {
                return StoreDecision::Fault(StoreFault::TimeoutBeforeApply);
            }
        }
        StoreDecision::Apply
    }

    fn after(&self, _: &StoreCall, _: &StoreCompletion) {}

    fn synchronous(&self, _: &StoreCall, _: &StoreCompletion) {}
}

#[tokio::test(start_paused = true)]
async fn system_nexus_verification_read_error_keeps_the_attempt_pending() {
    let scenario = Box::pin(async {
        let mut req = valid();
        req.workflow_id_conflict_policy = Conflict::TerminateExisting as i32;
        let (store, caller, source, op) = seed(&req, pending(&req), Case::Deliver, false).await;
        let (service, original, ..) = update_test_service().await.unwrap();
        original.shutdown_handle().begin_shutdown();
        let (receiver, _target) = node(
            store.clone(),
            store.clone(),
            service.clone(),
            "destination",
            home(&req.workflow_id),
            Case::Deliver,
        )
        .await;
        let peer = Arc::new(Peer {
            transport: system_peer(receiver.clone(), None),
            replied: Notify::new(),
            store: store.clone(),
            case: Case::Deliver,
            repeats: 0,
            observed: Mutex::default(),
        });
        let hook = Arc::new(VerificationRead {
            peer: peer.clone(),
            reads: AtomicUsize::default(),
        });
        let repo = Arc::new(HookedRepository::new(store.as_ref().clone(), hook.clone()));
        let (sender, _source) = node(
            repo,
            store.clone(),
            service,
            "source",
            home(&caller),
            Case::Deliver,
        )
        .await;
        sender.set_outbound_delivery_transport(peer.clone());
        let mut pass = sender.manual_passes().outbound;
        pass.run_once().await;
        pass.join_in_flight().await;
        assert_eq!(hook.reads.load(Ordering::SeqCst), 1);
        let LoadedRun::Existing(state) = store.load_run(source).await.unwrap() else {
            panic!()
        };
        assert_eq!(state.pending_nexus_operations[&op.operation_id], op);
        let first = peer.observed.lock().unwrap().take().unwrap().0;
        tokio::time::advance(pass.bounds().failure_backoff.unwrap()).await;
        pass.run_once().await;
        pass.join_in_flight().await;
        assert_eq!(hook.reads.load(Ordering::SeqCst), 2);
        let second = peer.observed.lock().unwrap().take().unwrap().0;
        assert_eq!(first.authority, second.authority);
        assert_ne!(first.phase, second.phase);
        let LoadedRun::Existing(state) = store.load_run(source).await.unwrap() else {
            panic!()
        };
        assert!(state.pending_nexus_operations.is_empty());
        let LoadedRun::Existing(replaced) = store.load_run(first.destination).await.unwrap() else {
            panic!("missing first start")
        };
        assert_eq!(replaced.status, tokeira_types::ExecutionStatus::Terminated);
        let LoadedRun::Existing(replacement) = store.load_run(second.destination).await.unwrap()
        else {
            panic!("missing replacement")
        };
        assert!(replacement.status.is_open());
        let response = recorded_completion(&store.read_history_to_end(source, 0).await.unwrap());
        assert!(response.started);
        assert_eq!(response.run_id, replacement.run_id.0.to_string());
        sender.shutdown_handle().begin_shutdown();
        receiver.shutdown_handle().begin_shutdown();
    });
    in_task(TaskKey::root("verify-system-reply"), scenario).await;
}

/// What happens to the winner, or to the delivery, between the store's refusal
/// of a delivery's create and the delivery's first read of the winner.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum AfterRefusal {
    Nothing,
    WinnerCloses,
    /// The winner closes with a successor that is reserved and not yet current.
    SuccessorReserved,
    /// The winner closes, and another start's run is current.
    SuccessorCurrent,
    LeaseLost,
}

impl AfterRefusal {
    fn closes(self) -> bool {
        !matches!(self, Self::Nothing | Self::LeaseLost)
    }
}

/// One create that a delivery loses.
#[derive(Debug)]
struct Loss {
    winner: Vec<Transition>,
    then: AfterRefusal,
}

/// Commits another run of the target workflow just before each of a delivery's
/// first creates reaches the store.
#[derive(Debug)]
struct LostCreate {
    store: Arc<InMemoryStore>,
    home: ShardId,
    losses: Mutex<std::collections::VecDeque<Loss>>,
    /// The winner that the delivery has yet to read.
    refused: Mutex<Option<(RunKey, AfterRefusal)>>,
    /// The run that follows the winner.
    successor: Mutex<Option<RunKey>>,
    /// Fails the next read of a request record once the last winner was read.
    lose_answer: AtomicBool,
}

impl LostCreate {
    fn new(store: Arc<InMemoryStore>, home: ShardId, losses: Vec<Loss>) -> Self {
        Self {
            store,
            home,
            losses: Mutex::new(losses.into()),
            refused: Mutex::default(),
            successor: Mutex::default(),
            lose_answer: AtomicBool::default(),
        }
    }

    fn all_lost(&self) -> bool {
        self.losses.lock().unwrap().is_empty() && self.refused.lock().unwrap().is_none()
    }

    fn fence(&self) -> WriteFence {
        WriteFence::Lease(ExecutionHomeFence {
            home: self.home,
            owner: "source".into(),
            epoch: ShardEpoch(1),
        })
    }

    /// Commits from a task of its own, as another caller would. A close committed
    /// on top of the delivery's frames overflows an unoptimized test's stack.
    async fn commit(&self, transition: Transition) {
        let (store, fence) = (self.store.clone(), self.fence());
        let key = transition.next_state.run_key;
        let result =
            tokio::spawn(async move { store.commit_transition(key, transition, fence).await });
        assert!(matches!(
            result.await.unwrap().unwrap(),
            CommitResult::Applied { .. }
        ));
    }

    /// Closes `run` and reserves the run that follows it, in one commit.
    async fn reserve_successor(&self, run: WorkflowState) {
        let start = following(&run);
        *self.successor.lock().unwrap() = Some(start.run_key);
        let key = run.run_key;
        let timeout = KernelCommand::WorkflowExecutionTimedOut(
            tokeira_kernel::WorkflowExecutionTimedOutRequest {
                timeout_type: tokeira_kernel::WorkflowTimeoutType::RunTimeout,
                retry_state: tokeira_kernel::RetryState::InProgress,
                new_execution_run_id: Some(start.run_id),
                now: start.now,
            },
        );
        let close = BasicKernel
            .apply(LoadedRun::Existing(run), timeout)
            .unwrap();
        let (store, fence) = (self.store.clone(), self.fence());
        let result = tokio::spawn(async move {
            store
                .commit_successor_fallback(key, close, Box::new(start), fence)
                .await
        });
        assert!(matches!(
            result.await.unwrap().unwrap(),
            CommitResult::Applied { .. }
        ));
    }

    async fn act(&self, key: RunKey, then: AfterRefusal) {
        let LoadedRun::Existing(run) = self.store.load_run(key).await.unwrap() else {
            panic!("missing winner")
        };
        match then {
            AfterRefusal::Nothing => {}
            AfterRefusal::WinnerCloses => self.commit(closing(&run)).await,
            AfterRefusal::SuccessorReserved => self.reserve_successor(run).await,
            AfterRefusal::SuccessorCurrent => {
                self.commit(closing(&run)).await;
                let next = initial(&run.workflow_id.0, None);
                *self.successor.lock().unwrap() = Some(next.next_state.run_key);
                self.commit(next).await;
            }
            AfterRefusal::LeaseLost => {
                self.store
                    .relinquish_bundle(self.home, "source".into(), ShardEpoch(1))
                    .await
                    .unwrap();
                self.store
                    .try_acquire_bundle(self.home, "replacement".into(), "replacement:1".into())
                    .await
                    .unwrap();
            }
        }
    }
}

#[async_trait]
impl StoreHook for LostCreate {
    async fn before(&self, call: &StoreCall) -> StoreDecision {
        if call.method == "commit_outbound_transition" && !call.declared_runs.is_empty() {
            let loss = self.losses.lock().unwrap().pop_front();
            if let Some(loss) = loss {
                let key = loss.winner[0].next_state.run_key;
                for transition in loss.winner {
                    self.commit(transition).await;
                }
                *self.refused.lock().unwrap() = Some((key, loss.then));
            }
        } else if matches!(call.method.as_str(), "load_run" | "load_outbound_source") {
            let refused = self
                .refused
                .lock()
                .unwrap()
                .take_if(|(key, _)| call.resources.contains(&ResourceKey::Run(*key)));
            if let Some((key, then)) = refused {
                self.act(key, then).await;
            }
        } else if call.method == "lookup_request_dedupe"
            && self.all_lost()
            && self.lose_answer.swap(false, Ordering::SeqCst)
        {
            return StoreDecision::Fault(StoreFault::TimeoutBeforeApply);
        }
        StoreDecision::Apply
    }

    fn after(&self, _: &StoreCall, _: &StoreCompletion) {}

    fn synchronous(&self, _: &StoreCall, _: &StoreCompletion) {}
}

/// How the winning run holds the operation's request ID.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Holding {
    Start,
    /// As an accepted update's. The store has no request record for it.
    Update,
    Signal,
    Nothing,
}

/// A run of `workflow` that holds the operation's request ID as `holding` says.
fn winning_run(workflow: &str, op: &PendingNexusOperation, holding: Holding) -> Vec<Transition> {
    let mut run = vec![initial(
        workflow,
        (holding == Holding::Start).then_some(op.operation_id.as_str()),
    )];
    let now = op.scheduled_at;
    let first_task = run[0].next_state.pending_workflow_task.clone().unwrap();
    let context = |id: &str| tokeira_types::RequestContext {
        request_id: tokeira_types::RequestId(id.into()),
        ..tokeira_types::RequestContext::unattributed(now)
    };
    let mut apply = |command| {
        let loaded = LoadedRun::Existing(run.last().unwrap().next_state.clone());
        run.push(BasicKernel.apply(loaded, command).unwrap());
        run.last().unwrap().next_state.clone()
    };
    match holding {
        Holding::Start | Holding::Nothing => {}
        Holding::Signal => {
            apply(KernelCommand::Signal(tokeira_kernel::SignalRequest {
                signal_name: "signal".into(),
                input: Payloads::default(),
                header: None,
                links: Vec::new(),
                request: context(&op.operation_id),
                now,
            }));
        }
        Holding::Update => {
            let state = apply(KernelCommand::WorkflowTaskStarted(
                tokeira_kernel::StartWorkflowTaskRequest {
                    worker_version: None,
                    logical_seq: first_task.logical_seq,
                    worker_identity: WorkerIdentity("worker".into()),
                    request_id: "start-task".into(),
                    history_size_bytes: 0,
                    advice_policy: tokeira_kernel::ContinueAsNewAdvicePolicy::V1_31_0,
                    deployment_transition: None,
                    deployment_transition_revision_number: None,
                    polled_task_queue: TaskQueueName("queue".into()),
                    now,
                    target_version_changed_enabled: false,
                    target_revision_number: 0,
                    target_deployment_version: None,
                },
            ));
            let task = state.pending_workflow_task.unwrap();
            apply(KernelCommand::WorkflowTaskCompleted(
                tokeira_kernel::WorkflowTaskCompletedRequest {
                    client_discards_speculative_with_events: false,
                    token: tokeira_types::WorkflowTaskToken {
                        run_key: state.run_key,
                        logical_seq: task.logical_seq,
                        started_event_id: task.started_event_id.unwrap(),
                        attempt: task.attempt,
                        shard_epoch: ShardEpoch::ZERO,
                    },
                    identity: WorkerIdentity("worker".into()),
                    sdk_metadata: None,
                    metering_metadata: None,
                    worker_version: None,
                    versioning_behavior: Default::default(),
                    deployment_version: None,
                    worker_deployment_name: None,
                    sticky: None,
                    commands: vec![tokeira_kernel::WorkflowCommand::ProtocolMessage {
                        message_id: "accept".into(),
                        body: tokeira_kernel::UpdateProtocolBody::Accepted {
                            update_id: "update".into(),
                            accepted_request: Some(tokeira_kernel::AdmittedUpdateRequest {
                                request_id: op.operation_id.clone(),
                                ..tokeira_kernel::AdmittedUpdateRequest::new(
                                    "update",
                                    "handler",
                                    Payloads::default(),
                                )
                            }),
                            sequencing_event_id: 1,
                        },
                    }],
                    eager_activities: Default::default(),
                    inline_workflow_task: None,
                    heartbeat: Default::default(),
                    force_new_workflow_task: false,
                    limits: Default::default(),
                    delivered_update_ids: Vec::new(),
                    request: context("complete-task"),
                    now,
                    command_annotations: Default::default(),
                    command_sizes: Vec::new(),
                },
            ));
        }
    }
    run
}

/// Terminates `run`.
fn closing(run: &WorkflowState) -> Transition {
    let now = TestClock::new().now();
    let close = KernelCommand::Terminate(tokeira_kernel::TerminateRequest {
        first_execution_run_id: None,
        reason: "closed".into(),
        details: None,
        identity: "client".into(),
        links: Vec::new(),
        request: tokeira_types::RequestContext::unattributed(now),
        now,
    });
    BasicKernel
        .apply(LoadedRun::Existing(run.clone()), close)
        .unwrap()
}

/// The start of the run that follows `run` in its chain.
fn following(run: &WorkflowState) -> StartRequest {
    let now = TestClock::new().now();
    let start = StartWorkflowExecutionRequest {
        namespace: "default".into(),
        workflow_id: run.workflow_id.0.clone(),
        workflow_type: valid().workflow_type,
        task_queue: valid().task_queue,
        request_id: "following".into(),
        ..Default::default()
    };
    let mut start = start_request(
        translate::start_request_to_edge(start).unwrap(),
        &edge_context("following", now),
        now,
    )
    .unwrap();
    start.continued_execution_run_id = Some(run.run_id);
    start.first_execution_run_id = Some(run.first_execution_run_id.unwrap_or(run.run_id));
    start
}

/// What a delivery that lost creates left behind.
struct Lost {
    store: Arc<InMemoryStore>,
    hook: Arc<LostCreate>,
    op: PendingNexusOperation,
    source: RunKey,
}

impl Lost {
    async fn run(&self, key: RunKey) -> WorkflowState {
        let LoadedRun::Existing(run) = self.store.load_run(key).await.unwrap() else {
            panic!("missing run")
        };
        run
    }

    async fn latest(&self) -> RunKey {
        self.store
            .find_latest_run(DEFAULT_NAMESPACE_ID, &WorkflowId(valid().workflow_id))
            .await
            .unwrap()
            .unwrap()
    }

    /// Every run of the target workflow.
    async fn runs(&self) -> Vec<RunKey> {
        let mut runs = self
            .store
            .list_runs_for_namespace(DEFAULT_NAMESPACE_ID)
            .await
            .unwrap();
        runs.retain(|key| *key != self.source);
        runs
    }

    async fn history(&self) -> Vec<HistoryEvent> {
        self.store
            .read_history_to_end(self.source, 0)
            .await
            .unwrap()
    }
}

/// Run one pass over an operation whose creates lose as `losses` says, and lose
/// the answer once if `lose_answer`.
async fn lose_creates(
    conflict: Conflict,
    reuse: Reuse,
    lose_answer: bool,
    losses: impl FnOnce(&PendingNexusOperation) -> Vec<Loss>,
) -> Lost {
    let mut req = valid();
    req.workflow_id_conflict_policy = conflict as i32;
    req.workflow_id_reuse_policy = reuse as i32;
    let (store, caller, source, op) = seed(&req, pending(&req), Case::Deliver, false).await;
    let target = home(&req.workflow_id);
    let hook = Arc::new(LostCreate::new(store.clone(), target, losses(&op)));
    hook.lose_answer.store(lose_answer, Ordering::SeqCst);
    let (service, original, ..) = update_test_service().await.unwrap();
    original.shutdown_handle().begin_shutdown();
    let (sender, _handler) = node(
        Arc::new(HookedRepository::new(store.as_ref().clone(), hook.clone())),
        store.clone(),
        service,
        "source",
        home(&caller),
        Case::Deliver,
    )
    .await;
    store
        .try_acquire_bundle(target, "source".into(), "source:1".into())
        .await
        .unwrap();
    sender
        .recover_self_assigned_shard(target, ShardEpoch(1))
        .await
        .unwrap();
    let mut pass = sender.manual_passes().outbound;
    pass.run_once().await;
    pass.join_in_flight().await;
    if lose_answer {
        tokio::time::advance(pass.bounds().failure_backoff.unwrap()).await;
        pass.run_once().await;
        pass.join_in_flight().await;
    }
    sender.shutdown_handle().begin_shutdown();
    assert!(hook.all_lost(), "{conflict:?} {reuse:?}");
    assert!(!hook.lose_answer.load(Ordering::SeqCst));
    Lost {
        store,
        hook,
        op,
        source,
    }
}

/// The policies that reach history. The validator refuses `FAIL` first, and
/// `REJECT_DUPLICATE` with `TERMINATE_EXISTING`
/// (`chasm/lib/workflow/validator.go:111-131, 197-208 @ v1.32.0`).
const POLICIES: [(Conflict, Reuse); 3] = [
    (Conflict::UseExisting, Reuse::AllowDuplicate),
    (Conflict::UseExisting, Reuse::RejectDuplicate),
    (Conflict::TerminateExisting, Reuse::AllowDuplicate),
];

/// A delivery whose create loses to a run that holds the operation's request ID
/// as its start's or an update's is answered from that run under every policy.
/// Whether the run is open, closed or already followed by another makes no
/// difference, but the delivery must still hold its lease
/// (`service/history/api/signalwithstartworkflow/signal_with_start_workflow.go:291-305`;
/// `service/history/handler.go:1014-1042 @ v1.32.0`).
#[tokio::test(start_paused = true)]
async fn system_nexus_lost_create_is_answered_from_the_recorded_run() {
    for (conflict, reuse) in POLICIES {
        for holding in [Holding::Start, Holding::Update] {
            for then in [
                AfterRefusal::Nothing,
                AfterRefusal::WinnerCloses,
                AfterRefusal::SuccessorReserved,
                AfterRefusal::SuccessorCurrent,
                AfterRefusal::LeaseLost,
            ] {
                let label = format!("{conflict:?} {reuse:?} {holding:?} {then:?}");
                let scenario = Box::pin(async {
                    let mut key = None;
                    let lost = lose_creates(conflict, reuse, false, |op| {
                        let winner = winning_run(&valid().workflow_id, op, holding);
                        key = Some(winner[0].next_state.run_key);
                        vec![Loss { winner, then }]
                    })
                    .await;
                    let key = key.unwrap();
                    let winner = lost.run(key).await;
                    // The winner's own start signalled it once.
                    assert_eq!(winner.signal_count, 1, "{label}");
                    assert_eq!(winner.status.is_open(), !then.closes(), "{label}");
                    let successor = *lost.hook.successor.lock().unwrap();
                    for run in lost.runs().await {
                        assert!(run == key || Some(run) == successor, "{label}");
                    }
                    if then == AfterRefusal::SuccessorCurrent {
                        let next = lost.run(successor.unwrap()).await;
                        assert!(next.status.is_open(), "{label}");
                        assert_eq!(next.signal_count, 1, "{label}");
                    }
                    let caller = lost.run(lost.source).await;
                    let pending = caller
                        .pending_nexus_operations
                        .contains_key(&lost.op.operation_id);
                    assert_eq!(pending, then == AfterRefusal::LeaseLost, "{label}");
                    if !pending {
                        let response = recorded_completion(&lost.history().await);
                        assert!(!response.started, "{label}");
                        assert_eq!(response.run_id, winner.run_id.0.to_string(), "{label}");
                    }
                });
                in_task(TaskKey::root("lost-system-create"), scenario).await;
            }
        }
    }
}

/// A winner that holds the ID as a signal's, or not at all, meets the policies
/// (`service/history/api/signalwithstartworkflow/signal_with_start_workflow.go:291-305 @ v1.32.0`).
#[tokio::test(start_paused = true)]
async fn system_nexus_lost_create_meets_the_policies_without_a_recorded_request() {
    for holding in [Holding::Signal, Holding::Nothing] {
        let scenario = Box::pin(async {
            let mut key = None;
            let lost = lose_creates(
                Conflict::TerminateExisting,
                Reuse::AllowDuplicate,
                false,
                |op| {
                    let winner = winning_run(&valid().workflow_id, op, holding);
                    key = Some(winner[0].next_state.run_key);
                    vec![Loss {
                        winner,
                        then: AfterRefusal::Nothing,
                    }]
                },
            )
            .await;
            let key = key.unwrap();
            assert!(
                recorded_completion(&lost.history().await).started,
                "{holding:?}"
            );
            assert_ne!(lost.latest().await, key, "{holding:?}");
            assert_eq!(
                lost.run(key).await.status,
                tokeira_types::ExecutionStatus::Terminated,
                "{holding:?}"
            );
        });
        in_task(TaskKey::root("unrecorded-system-create"), scenario).await;
    }
}

/// A delivery goes on losing creates until its deadline, and a create lost in
/// a late round is answered like one lost in the first
/// (`service/history/handler.go:1014-1042 @ v1.32.0`).
#[tokio::test(start_paused = true)]
async fn system_nexus_create_lost_in_a_late_round_is_answered() {
    for (conflict, reuse) in [
        (Conflict::UseExisting, Reuse::AllowDuplicate),
        (Conflict::TerminateExisting, Reuse::AllowDuplicate),
    ] {
        for earlier in [4, 7] {
            let label = format!("{conflict:?} {earlier}");
            let scenario = Box::pin(async {
                let mut key = None;
                let lost = lose_creates(conflict, reuse, false, |op| {
                    let workflow = valid().workflow_id;
                    let mut losses: Vec<_> = (0..earlier)
                        .map(|_| Loss {
                            winner: winning_run(&workflow, op, Holding::Nothing),
                            then: AfterRefusal::WinnerCloses,
                        })
                        .collect();
                    let winner = winning_run(&workflow, op, Holding::Update);
                    key = Some(winner[0].next_state.run_key);
                    losses.push(Loss {
                        winner,
                        then: AfterRefusal::Nothing,
                    });
                    losses
                })
                .await;
                let key = key.unwrap();
                let winner = lost.run(key).await;
                assert!(winner.status.is_open(), "{label}");
                assert_eq!(winner.signal_count, 1, "{label}");
                assert_eq!(lost.latest().await, key, "{label}");
                assert_eq!(lost.runs().await.len(), earlier + 1, "{label}");
                let response = recorded_completion(&lost.history().await);
                assert!(!response.started, "{label}");
                assert_eq!(response.run_id, winner.run_id.0.to_string(), "{label}");
            });
            in_task(TaskKey::root("late-system-create"), scenario).await;
        }
    }
}

/// When the answer of a lost create is lost too, the delivery is sent again and
/// is a new call: the policies meet the run that is current by then, and the
/// answer names the run that they leave current
/// (`service/history/api/signalwithstartworkflow/signal_with_start_workflow.go:41-75`;
/// `client/history/retryable_client_gen.go:944-957 @ v1.32.0`).
#[tokio::test(start_paused = true)]
async fn system_nexus_lost_answer_of_a_lost_create_meets_the_policies() {
    for (conflict, reuse) in POLICIES {
        let label = format!("{conflict:?} {reuse:?}");
        let scenario = Box::pin(async {
            let mut key = None;
            let lost = lose_creates(conflict, reuse, true, |op| {
                let winner = winning_run(&valid().workflow_id, op, Holding::Start);
                key = Some(winner[0].next_state.run_key);
                vec![Loss {
                    winner,
                    then: AfterRefusal::Nothing,
                }]
            })
            .await;
            let key = key.unwrap();
            let replaces = conflict == Conflict::TerminateExisting;
            let winner = lost.run(key).await;
            assert_eq!(winner.signal_count, 1, "{label}");
            assert_eq!(winner.status.is_open(), !replaces, "{label}");
            let current = lost.latest().await;
            assert_eq!(current == key, !replaces, "{label}");
            let response = recorded_completion(&lost.history().await);
            assert_eq!(response.started, replaces, "{label}");
            assert_eq!(
                response.run_id,
                lost.run(current).await.run_id.0.to_string(),
                "{label}"
            );
        });
        in_task(TaskKey::root("lost-system-answer"), scenario).await;
    }
}

#[derive(Debug)]
struct CorruptProof(RunId);

#[async_trait]
impl OutboundDeliveryTransport for CorruptProof {
    async fn deliver(
        &self,
        _: Reference,
        _: Option<std::time::Duration>,
    ) -> anyhow::Result<Outcome> {
        Ok(Outcome::DuplicateVerified {
            run_id: self.0,
            seq: TransitionSeq::ZERO,
        })
    }
}

#[tokio::test(start_paused = true)]
async fn system_nexus_corrupt_request_record_charges_one_attempt() {
    let request = valid();
    let case = prepare(&request, pending(&request), Case::Deliver, false, 0, false).await;
    let mut start = initial(&request.workflow_id, Some(&case.op.operation_id));
    start.next_state.transition_seq = TransitionSeq::ZERO;
    let run_id = start.next_state.run_id;
    let fence = WriteFence::Lease(ExecutionHomeFence {
        home: home(&request.workflow_id),
        owner: "destination".into(),
        epoch: ShardEpoch(1),
    });
    assert!(matches!(
        case.store
            .commit_transition(start.next_state.run_key, start, fence)
            .await
            .unwrap(),
        CommitResult::Applied { .. }
    ));
    let proof = case
        .store
        .lookup_request_dedupe(
            &ExecutionRef {
                namespace_id: DEFAULT_NAMESPACE_ID,
                workflow_id: WorkflowId(request.workflow_id),
                run_id: Some(run_id),
            },
            &tokeira_types::RequestId(case.op.operation_id.clone()),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(proof.first_seen_transition_seq, TransitionSeq::ZERO);
    case.sender
        .set_outbound_delivery_transport(Arc::new(CorruptProof(run_id)));
    let mut pass = case.sender.manual_passes().outbound;
    pass.run_once().await;
    pass.join_in_flight().await;
    let LoadedRun::Existing(state) = case.store.load_run(case.source).await.unwrap() else {
        panic!("missing caller")
    };
    let saved = &state.pending_nexus_operations[&case.op.operation_id];
    assert_eq!(saved.attempt, 1);
    assert!(saved.next_attempt_at.is_some());
    let failure = tokeira_proto::conversions::common::payload_to_failure(
        saved.last_attempt_failure.as_ref().unwrap(),
    );
    assert_eq!(
        failure.message,
        "Unavailable: system Nexus target owner unavailable"
    );
    case.shutdown();
}

#[tokio::test(start_paused = true)]
async fn system_nexus_history_retry_is_inside_one_attempt() {
    for local in [true, false] {
        for (mode, calls) in [
            (Case::TransientOnce(Code::Unavailable), 2),
            (Case::TransientOnce(Code::Internal), 2),
            (Case::SystemOverload, 2),
            (Case::Service(Code::Internal), 2),
            (Case::Service(Code::Unavailable), 2),
            (Case::Service(Code::DeadlineExceeded), 1),
            (Case::Service(Code::ResourceExhausted), 1),
            (Case::Service(Code::Aborted), 1),
        ] {
            let request = valid();
            let case = prepare(&request, pending(&request), mode, false, 0, local).await;
            let mut pass = case.sender.manual_passes().outbound;
            let start = tokio::time::Instant::now();
            pass.run_once().await;
            pass.join_in_flight().await;
            assert_eq!(
                case.target_handler.executions.load(Ordering::SeqCst),
                calls,
                "{mode:?} local={local}"
            );
            if matches!(mode, Case::SystemOverload) {
                assert!(
                    (800..=1001).contains(&start.elapsed().as_millis()),
                    "{:?}",
                    start.elapsed()
                );
            } else if calls == 2 {
                assert!(
                    (40..=51).contains(&start.elapsed().as_millis()),
                    "{:?}",
                    start.elapsed()
                );
            }
            let LoadedRun::Existing(state) = case.store.load_run(case.source).await.unwrap() else {
                panic!()
            };
            if let Case::Service(code) = mode {
                let saved = &state.pending_nexus_operations[&case.op.operation_id];
                assert_eq!(saved.attempt, 1);
                let failure = service_error(EdgeError::ForwardedStatus(Box::new(Status::new(
                    code,
                    "service answer",
                ))));
                let NexusResolution::AttemptFailed { failure, .. } =
                    service_failure(&RandomIdentities, &case.op, failure, case.op.scheduled_at)
                else {
                    panic!()
                };
                assert_eq!(saved.last_attempt_failure.as_ref(), Some(&failure));
                assert!(saved.next_attempt_at.is_some());
            } else {
                assert!(state.pending_nexus_operations.is_empty());
                assert!(case.latest().await.is_some());
            }
            case.shutdown();
        }
    }
}

#[tokio::test(start_paused = true)]
async fn system_nexus_history_retry_keeps_the_start_proposal() {
    let mut request = valid();
    request.workflow_id_conflict_policy = Conflict::TerminateExisting as i32;
    let case = prepare(&request, pending(&request), Case::LoseOnce, false, 0, false).await;
    let mut pass = case.sender.manual_passes().outbound;
    pass.run_once().await;
    pass.join_in_flight().await;
    let LoadedRun::Existing(state) = case.store.load_run(case.source).await.unwrap() else {
        panic!()
    };
    assert!(state.pending_nexus_operations.is_empty());
    let key = case.latest().await.unwrap();
    let history = case
        .store
        .read_history_to_end(case.source, 0)
        .await
        .unwrap();
    let response = recorded_completion(&history);
    let observed = case.peer.observed.lock().unwrap();
    let (reference, outcome) = observed.as_ref().unwrap();
    assert_eq!(reference.destination, key);
    let Outcome::DuplicateVerified { run_id, .. } = outcome else {
        panic!("expected duplicate, got {outcome:?}")
    };
    assert_eq!(response.run_id, run_id.0.to_string());
    assert!(!response.started);
    case.shutdown();
}

async fn history_call_with_budget(
    local: bool,
    mode: Case,
    budget_ms: i64,
) -> (usize, std::time::Duration, Option<String>) {
    let request = valid();
    let mut op = pending(&request);
    op.schedule_to_start_timeout = Some(time::Duration::milliseconds(budget_ms));
    let case = prepare(&request, op, mode, false, 0, local).await;
    let mut pass = case.sender.manual_passes().outbound;
    let start = tokio::time::Instant::now();
    pass.run_once().await;
    pass.join_in_flight().await;
    let elapsed = start.elapsed();
    let calls = case.target_handler.executions.load(Ordering::SeqCst);
    let LoadedRun::Existing(state) = case.store.load_run(case.source).await.unwrap() else {
        panic!("missing caller")
    };
    let failure = if let Some(saved) = state.pending_nexus_operations.get(&case.op.operation_id) {
        assert_eq!(saved.attempt, 1);
        let failure = tokeira_proto::conversions::common::payload_to_failure(
            saved.last_attempt_failure.as_ref().unwrap(),
        );
        Some(failure.message)
    } else {
        let history = case
            .store
            .read_history_to_end(case.source, 0)
            .await
            .unwrap();
        assert!(recorded_completion(&history).started);
        None
    };
    case.shutdown();
    (calls, elapsed, failure)
}

#[tokio::test(start_paused = true)]
async fn system_nexus_history_retry_requires_time_for_the_delay() {
    for local in [true, false] {
        let (calls, elapsed, failure) =
            history_call_with_budget(local, Case::SlowUnavailable, 3000).await;
        assert_eq!(calls, 1);
        assert_eq!(elapsed, std::time::Duration::from_millis(2980));
        assert_eq!(failure.as_deref(), Some("Unavailable: service answer"));

        let (calls, elapsed, failure) =
            history_call_with_budget(local, Case::SlowUnavailable, 3100).await;
        assert_eq!(calls, 2);
        assert!((3020..=3031).contains(&elapsed.as_millis()));
        assert_eq!(failure, None);
    }
}

#[tokio::test(start_paused = true)]
async fn system_nexus_history_retry_shares_the_original_deadline() {
    for local in [true, false] {
        let (calls, elapsed, failure) =
            history_call_with_budget(local, Case::RetryTimeout, 3000).await;
        assert_eq!(calls, 2);
        assert_eq!(elapsed, std::time::Duration::from_millis(3000));
        assert_eq!(
            failure.as_deref(),
            Some("DeadlineExceeded: context deadline exceeded")
        );
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(100))]
    // Feature: v132-nexus, Property 8
    // Repeated invocations validate the running target but record the signal only once.
    #[test]
    fn system_operation_retries(existing in any::<bool>(), retries in 1usize..5,
        signal in "[a-z]{1,12}", local in any::<bool>()) {
        tokio::runtime::Builder::new_current_thread().enable_all().start_paused(true).build().unwrap()
            .block_on(repeat(local, BetweenCalls::Keep, existing, retries, signal));
    }

    // Feature: v132-nexus, Property 15
    // Repeats preserve the local answer and commit at most one target effect.
    #[test]
    fn system_nexus_remote_outcomes(existing in any::<bool>(), repeats in 0usize..5,
        case in prop_oneof![Just(Case::Deliver), Just(Case::Legacy), Just(Case::Intermediary), Just(Case::NotOwner),
            (1i32..=16).prop_map(|code| Case::Service(Code::from_i32(code)))]) {
        tokio::runtime::Builder::new_current_thread().enable_all().start_paused(true).build().unwrap()
            .block_on(exercise(case, existing, repeats));
    }
}
