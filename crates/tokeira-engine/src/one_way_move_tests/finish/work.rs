//! A worker completes the first task of a real parent on its serving runtime.
//! Only an older receiver's rejection is scripted. Both the wait and the
//! successful retry go through the ordinary delivery driver and transport.

use tokeira_kernel::{
    HistoryEventKind as Kind, LoadedRun, ParentClosePolicy, StartRequest, StartWorkflowTaskRequest,
    VersioningOverride, WorkflowCommand, WorkflowIdReusePolicy, WorkflowState,
    WorkflowTaskCompletedRequest,
};
use tokeira_proto::internal::runtime as wire;
use tokeira_types::{
    Memo, Payloads, RequestContext, SearchAttributes, ShardEpoch, WorkerIdentity, WorkflowId,
    WorkflowTaskToken,
};
use tokio_stream::{StreamExt as _, wrappers::ReceiverStream};
use tonic::{Request, Response, Status, transport::Server};

use super::*;
use crate::one_way_move_tests::fleet::{start_request, workflow_ids};

#[derive(Clone, Default)]
pub(super) struct Earlier(Arc<Mutex<Vec<(Instant, u32, i32)>>>);

#[async_trait]
impl wire::outbound_delivery_server::OutboundDelivery for Earlier {
    async fn deliver(
        &self,
        req: Request<wire::OutboundDeliveryRequest>,
    ) -> Result<Response<wire::OutboundDeliveryResponse>, Status> {
        let req = req.into_inner();
        lock(&self.0).push((Instant::now(), req.destination_home, req.phase));
        // crates/tokeira-edge/src/grpc/outbound_delivery.rs:147-149,171-178 @ v0.9.1
        Err(Status::invalid_argument("malformed outbound reference"))
    }
}

impl Earlier {
    pub(super) fn serve(fleet: &Fleet) -> Self {
        let earlier = Self::default();
        for old in &fleet.old {
            let incoming = ReceiverStream::new(fleet.listen(&old.node.endpoint));
            let service =
                wire::outbound_delivery_server::OutboundDeliveryServer::new(earlier.clone());
            tokio::spawn(
                Server::builder()
                    .add_service(service)
                    .serve_with_incoming(incoming.map(Ok::<_, std::io::Error>)),
            );
        }
        earlier
    }

    pub(super) fn tries(&self, shard: ShardId) -> Vec<Instant> {
        lock(&self.0)
            .iter()
            .filter_map(|&(at, home, phase)| {
                assert!(
                    phase > 6,
                    "an older receiver could have accepted phase {phase}"
                );
                (home == shard.0).then_some(at)
            })
            .collect()
    }
}

pub(super) struct Family {
    pub(super) parent: RunKey,
    child: WorkflowId,
}

fn request(u: &Upgrade, name: &str, shard: ShardId) -> StartRequest {
    let id = workflow_ids(name, shard).next().unwrap();
    start_request(u.fleet.clock.now(), id.clone(), &id)
}

impl Family {
    pub(super) async fn begin(
        u: &Upgrade,
        from: ShardId,
        to: ShardId,
        signal: Option<ShardId>,
    ) -> Self {
        let worker = u.probes[u.owner(from)]
            .worker
            .get()
            .unwrap()
            .upgrade()
            .unwrap();
        let start = request(u, "parent", from);
        let child = request(u, "child", to);
        let parent = start.run_key;
        let mut commands = vec![start_child(&child)];
        if let Some(target) = signal {
            commands.push(WorkflowCommand::SignalExternalWorkflowExecution {
                child_workflow_only: false,
                target_namespace_id: start.namespace_id,
                target_namespace: None,
                target_workflow_id: request(u, "parent", target).workflow_id,
                target_run_id: None,
                signal_name: "greeting".into(),
                input: Payloads::default(),
                header: None,
                control: String::new(),
            });
        }
        worker.submit(parent, Command::Start(start)).await;
        for _ in 0..2 {
            let LoadedRun::Existing(state) = u.fleet.store.load_run(parent).await.unwrap() else {
                panic!("missing parent")
            };
            let command = next_step(&state, &commands, u.fleet.clock.now()).unwrap();
            worker.submit(parent, command).await;
        }
        Self {
            parent,
            child: child.workflow_id,
        }
    }

    pub(super) async fn child(&self, fleet: &Fleet) -> Option<RunKey> {
        fleet
            .store
            .find_latest_run(tokeira_types::DEFAULT_NAMESPACE_ID, &self.child)
            .await
            .unwrap()
    }

    pub(super) async fn once(&self, fleet: &Fleet) {
        let child = self.child(fleet).await.expect("the child started");
        let LoadedRun::Existing(state) = fleet.store.load_run(child).await.unwrap() else {
            panic!("missing child")
        };
        assert_eq!(
            state.versioning_override(),
            Some(&VersioningOverride::AutoUpgrade)
        );
        once(fleet, child, |kind| {
            matches!(
                kind,
                Kind::WorkflowExecutionStarted { .. }
                    | Kind::WorkflowExecutionStartedV2 { .. }
                    | Kind::WorkflowExecutionStartedV3 { .. }
            )
        })
        .await;
        once(fleet, self.parent, |kind| matches!(kind, Kind::ChildWorkflowExecutionStarted {child_workflow_id, ..} if *child_workflow_id == self.child)).await;
    }
}

async fn once(fleet: &Fleet, run: RunKey, event: impl Fn(&Kind) -> bool) {
    let history = fleet.store.read_history_to_end(run, 0).await.unwrap();
    assert_eq!(
        history.iter().filter(|e| event(&e.kind)).count(),
        1,
        "{run:?}"
    );
}

pub(super) async fn signal(fleet: &Fleet, sender: RunKey, target: RunKey) {
    once(fleet, target, |kind| matches!(kind, Kind::WorkflowExecutionSignaled {signal_name, ..} if signal_name == "greeting")).await;
    once(fleet, sender, |kind| {
        matches!(
            kind,
            Kind::ExternalWorkflowExecutionSignaled { .. }
                | Kind::ExternalWorkflowExecutionSignaledV2 { .. }
        )
    })
    .await;
}

fn start_child(start: &StartRequest) -> WorkflowCommand {
    WorkflowCommand::StartChildWorkflow {
        inherit_build_id: false,
        versioning_override: Some(Ok(VersioningOverride::AutoUpgrade)),
        child_workflow_id: start.workflow_id.clone(),
        namespace_id: start.namespace_id,
        namespace: None,
        workflow_type: start.workflow_type.clone(),
        task_queue: start.task_queue.clone(),
        input: Payloads::default(),
        header: None,
        memo: Memo::default(),
        search_attributes: SearchAttributes::default(),
        workflow_execution_timeout: None,
        workflow_run_timeout: None,
        workflow_task_timeout: start.workflow_task_timeout,
        retry_policy: None,
        cron_schedule: None,
        parent_close_policy: ParentClosePolicy::Abandon,
        reuse_policy: WorkflowIdReusePolicy::RejectDuplicate,
        priority: None,
    }
}

fn next_step(
    state: &WorkflowState,
    commands: &[WorkflowCommand],
    now: time::OffsetDateTime,
) -> Option<Command> {
    let gate = state.outbound.as_ref()?.child_gate.as_ref();
    if gate.is_some_and(|gate| !gate.released) {
        return None;
    }
    let task = state.pending_workflow_task.as_ref()?;

    let identity = WorkerIdentity("worker".into());
    let Some(started_event_id) = task.started_event_id else {
        return Some(Command::WorkflowTaskStarted(StartWorkflowTaskRequest {
            worker_version: None,
            logical_seq: task.logical_seq,
            worker_identity: identity,
            request_id: format!("task-{}", task.logical_seq.0),
            history_size_bytes: 0,
            advice_policy: tokeira_kernel::ContinueAsNewAdvicePolicy::V1_31_0,
            deployment_transition: None,
            deployment_transition_revision_number: None,
            polled_task_queue: state.task_queue.clone(),
            now,
            target_version_changed_enabled: false,
            target_revision_number: 0,
            target_deployment_version: None,
        }));
    };
    Some(Command::WorkflowTaskCompleted(
        WorkflowTaskCompletedRequest {
            client_discards_speculative_with_events: false,
            token: WorkflowTaskToken {
                run_key: state.run_key,
                logical_seq: task.logical_seq,
                started_event_id,
                attempt: task.attempt,
                shard_epoch: ShardEpoch::ZERO,
            },
            identity,
            sdk_metadata: None,
            metering_metadata: None,
            worker_version: None,
            versioning_behavior: Default::default(),
            deployment_version: None,
            worker_deployment_name: None,
            sticky: None,
            commands: commands.to_vec(),
            eager_activities: Default::default(),
            inline_workflow_task: None,
            heartbeat: Default::default(),
            force_new_workflow_task: false,
            limits: Default::default(),
            delivered_update_ids: Vec::new(),
            request: RequestContext::unattributed(now),
            now,
            command_annotations: Default::default(),
            command_sizes: Vec::new(),
        },
    ))
}
