//! Nexus tasks between two nodes of this release while one of the two stops.
//!
//! The node that serves a workflow sends the tasks of its Nexus operations to
//! the home of the handlers' queue, and waits nine seconds for each answer. A
//! task that no worker has answered by then is a failed attempt, and six of
//! them in a row pause the endpoint for a minute. So the tasks have to be at
//! their next home in what is left of that time.
//!
//! No node here is of an older release. The tests are in this place for its
//! fleet of whole servers.

use std::{collections::BTreeSet, time::Duration};

use tokeira_edge::ResolvedNamespace;
use tokeira_proto::{
    enums::CommandType,
    operatorservice::{CreateNexusEndpointRequest, operator_service_client::OperatorServiceClient},
    public::temporal::api::{
        command::v1::{Command, ScheduleNexusOperationCommandAttributes, command::Attributes},
        common::v1::{WorkflowExecution, WorkflowType},
        nexus::v1::{
            EndpointSpec, EndpointTarget, Response, StartOperationResponse, endpoint_target,
            request, response,
            start_operation_response::{Sync as Succeeded, Variant as Started},
        },
        taskqueue::v1::TaskQueue,
        workflow::v1::PendingNexusOperationInfo,
    },
    workflowservice::{
        DescribeWorkflowExecutionRequest, PollNexusTaskQueueRequest, PollWorkflowTaskQueueRequest,
        RespondNexusTaskCompletedRequest, RespondWorkflowTaskCompletedRequest,
        StartWorkflowExecutionRequest, workflow_service_client::WorkflowServiceClient,
    },
};
use tokeira_types::{ShardId, bundle_for_partition, workflow_queue_partition};
use tokio::time::{Instant, timeout};
use tonic::{Code, Request, Status, transport::Channel};

use super::{
    fleet::{Fleet, LOOK, SHARDS, Silence, elapse, every_shard, fact, workflow_ids},
    placement_cluster::Address,
};

/// The node that serves the workflow, and the home of its handlers' queue.
const SENDER: usize = 0;
const HOME: usize = 1;

const ENDPOINT: &str = "handlers";
/// As many as would pause their endpoint if each had a failed attempt.
const OPERATIONS: usize = 6;
/// How long after its last work a controller looks as seldom as in any quiet
/// fleet, with some to spare.
const SETTLED: Duration = Duration::from_secs(30);
/// How much of the nine seconds is over when the stop begins.
const BEFORE_THE_STOP: Duration = Duration::from_secs(5);
/// How long a worker waits after a refused poll, as the SDKs do the first time.
const ASK_AGAIN: Duration = Duration::from_millis(100);
/// How long after the end of its call a sender sends the task again.
const SEND_AGAIN: Duration = Duration::from_secs(1);
/// How long a node that serves every shard needs, at most, to come to the
/// operations of each. It reads the eight kinds of outbound work of its shards in
/// turn, 16 every 100 milliseconds.
const ROUND: Duration = Duration::from_millis(100 * (8 * SHARDS as u64 / 16));

type Client = WorkflowServiceClient<Channel>;

/// A shard that the new node `index` serves.
fn shard_of(fleet: &Fleet, index: usize) -> ShardId {
    let node = fleet.new[index].id;
    every_shard()
        .find(|shard| fleet.served_by(*shard) == Some(node))
        .expect("each of the two nodes serves some of the shards")
}

/// A queue whose home is `shard`.
fn queue_at(prefix: &str, shard: ShardId) -> String {
    let namespace = ResolvedNamespace::default().namespace_id;
    (0_u32..)
        .map(|n| format!("{prefix}-{n}"))
        .find(|queue| {
            let partition = workflow_queue_partition(namespace, queue, SHARDS);
            bundle_for_partition(partition, SHARDS) == shard
        })
        .expect("every shard has queues")
}

fn queue(name: &str) -> Option<TaskQueue> {
    Some(TaskQueue {
        name: name.to_owned(),
        ..Default::default()
    })
}

/// Create the handlers' endpoint, for every node of the fleet.
async fn create_endpoint(channel: Channel, handlers: &str) {
    let worker = endpoint_target::Worker {
        namespace: "default".to_owned(),
        task_queue: handlers.to_owned(),
    };
    let request = CreateNexusEndpointRequest {
        spec: Some(EndpointSpec {
            name: ENDPOINT.to_owned(),
            description: None,
            target: Some(EndpointTarget {
                variant: Some(endpoint_target::Variant::Worker(worker)),
            }),
        }),
    };
    OperatorServiceClient::new(channel)
        .create_nexus_endpoint(request)
        .await
        .expect("the endpoint is new");
}

/// Start the workflow and have it schedule its operations, all in one command
/// batch.
async fn schedule(node: &mut Client, workflow_id: &str, workflow_queue: &str) {
    let start = StartWorkflowExecutionRequest {
        namespace: "default".to_owned(),
        workflow_id: workflow_id.to_owned(),
        workflow_type: Some(WorkflowType {
            name: "caller".to_owned(),
        }),
        task_queue: queue(workflow_queue),
        request_id: workflow_id.to_owned(),
        ..Default::default()
    };
    node.start_workflow_execution(start)
        .await
        .expect("its node takes the start");
    let mut poll = Request::new(PollWorkflowTaskQueueRequest {
        namespace: "default".to_owned(),
        task_queue: queue(workflow_queue),
        identity: "worker".to_owned(),
        ..Default::default()
    });
    poll.set_timeout(Duration::from_secs(10));
    let task = node
        .poll_workflow_task_queue(poll)
        .await
        .expect("the queue is at home here")
        .into_inner();
    let operation = Command {
        command_type: CommandType::ScheduleNexusOperation.into(),
        attributes: Some(Attributes::ScheduleNexusOperationCommandAttributes(
            ScheduleNexusOperationCommandAttributes {
                endpoint: ENDPOINT.to_owned(),
                service: "service".to_owned(),
                operation: "do".to_owned(),
                ..Default::default()
            },
        )),
        ..Default::default()
    };
    node.respond_workflow_task_completed(RespondWorkflowTaskCompletedRequest {
        namespace: "default".to_owned(),
        identity: "worker".to_owned(),
        task_token: task.task_token,
        commands: vec![operation; OPERATIONS],
        ..Default::default()
    })
    .await
    .expect("the commands are good");
}

/// The operations that the workflow waits for, with what their attempts have
/// come to.
async fn waits_for(node: &mut Client, workflow_id: &str) -> Vec<PendingNexusOperationInfo> {
    let describe = DescribeWorkflowExecutionRequest {
        namespace: "default".to_owned(),
        execution: Some(WorkflowExecution {
            workflow_id: workflow_id.to_owned(),
            ..Default::default()
        }),
    };
    node.describe_workflow_execution(describe)
        .await
        .expect("the node serves the workflow")
        .into_inner()
        .pending_nexus_operations
}

/// A task that a worker has got.
struct Taken {
    at: Instant,
    token: Vec<u8>,
    /// Names the operation, however often its task is handed out.
    request_id: String,
}

/// One poll of a worker at `node`.
async fn poll(node: &mut Client, handlers: &str) -> Result<Option<Taken>, Status> {
    let mut poll = Request::new(PollNexusTaskQueueRequest {
        namespace: "default".to_owned(),
        task_queue: queue(handlers),
        identity: "handler".to_owned(),
        ..Default::default()
    });
    poll.set_timeout(Duration::from_secs(60));
    let task = node.poll_nexus_task_queue(poll).await?.into_inner();
    let start = match task.request.and_then(|request| request.variant) {
        Some(request::Variant::StartOperation(start)) => start,
        other => {
            assert_eq!(other, None, "the operations only start");
            return Ok(None);
        }
    };
    Ok(Some(Taken {
        at: Instant::now(),
        token: task.task_token,
        request_id: start.request_id,
    }))
}

/// Have a worker at `node` take a task of each operation, one after another.
/// Until the node is the home of the queue, it refuses the worker.
async fn take_each(node: &mut Client, handlers: &str) -> Vec<Taken> {
    let mut taken = Vec::new();
    let all = timeout(Duration::from_secs(30), async {
        while taken.len() < OPERATIONS {
            match poll(node, handlers).await {
                Ok(task) => taken.extend(task),
                Err(refused) => {
                    assert_eq!(refused.code(), Code::Unavailable, "{refused}");
                    elapse(ASK_AGAIN).await;
                }
            }
        }
    })
    .await;
    assert!(all.is_ok(), "only {} tasks came", taken.len());
    taken
}

/// A worker's answer that the operation has succeeded.
async fn answer(node: &mut Client, task: &Taken) -> Result<(), Status> {
    let done = response::Variant::StartOperation(StartOperationResponse {
        variant: Some(Started::SyncSuccess(Succeeded::default())),
    });
    let answer = RespondNexusTaskCompletedRequest {
        namespace: "default".to_owned(),
        identity: "handler".to_owned(),
        task_token: task.token.clone(),
        response: Some(Response {
            variant: Some(done),
        }),
        ..Default::default()
    };
    node.respond_nexus_task_completed(answer).await.map(drop)
}

/// Stop the node `stops` in the middle of the operations' attempts, with a
/// worker `busy` with each of them or without any worker.
async fn stop_during_attempts(stops: usize, busy: bool) {
    let stays = if stops == HOME { SENDER } else { HOME };
    let address = Address::of_pipes();
    let mut fleet = Fleet::of_this_release().await;
    let _controller = fleet.start_controller(&address);
    fleet.add_new_nodes(&address, 2).await;
    fleet
        .until("every shard is served", |fleet| fleet.silent().is_empty())
        .await;
    let handlers = queue_at("handlers", shard_of(&fleet, HOME));
    let workflow_queue = queue_at("workflows", shard_of(&fleet, SENDER));
    let workflow_id = workflow_ids("caller", shard_of(&fleet, SENDER))
        .next()
        .expect("every shard has workflows");
    let channels = fleet.new.iter().map(|node| fleet.channel(&node.endpoint()));
    let channels: Vec<_> = channels.collect();
    create_endpoint(channels[HOME].clone(), &handlers).await;
    let mut nodes: Vec<_> = channels
        .into_iter()
        .map(WorkflowServiceClient::new)
        .collect();
    elapse(SETTLED).await;

    schedule(&mut nodes[SENDER], &workflow_id, &workflow_queue).await;
    let first = match busy {
        true => take_each(&mut nodes[HOME], &handlers).await,
        false => Vec::new(),
    };
    elapse(BEFORE_THE_STOP).await;
    let before = waits_for(&mut nodes[SENDER], &workflow_id).await;
    assert_eq!(before.len(), OPERATIONS);
    assert!(
        before.iter().all(|it| it.last_attempt_failure.is_none()),
        "{before:?}"
    );

    let leaves = Some(fleet.new[stops].id);
    let moves = every_shard()
        .filter(|shard| fleet.served_by(*shard) == leaves)
        .count();
    let node = &mut nodes[stays];
    let begun = Instant::now();
    let stop = fleet.stop(stops);
    let work = async {
        // The sender has ended its calls by then if it is the one that stops. A
        // worker that came sooner could get a task that nobody waits for.
        elapse(ASK_AGAIN).await;
        let second = take_each(node, &handlers).await;
        let after = waits_for(node, &workflow_id).await;
        // The handlers that were busy run again, and their first runs are void.
        for task in &first {
            let refused = answer(node, task).await.expect_err("nobody waits for it");
            assert_eq!(refused.code(), Code::NotFound, "{refused}");
        }
        for task in &second {
            answer(node, task).await.expect("it is in time");
        }
        (second, after)
    };
    let ((), (second, after)) = tokio::join!(stop, work);

    let requests = |tasks: &[Taken]| {
        let ids = tasks.iter().map(|task| task.request_id.clone());
        ids.collect::<BTreeSet<_>>()
    };
    assert_eq!(requests(&second).len(), OPERATIONS, "each came once");
    if busy {
        assert_eq!(requests(&second), requests(&first));
    }
    let way = second.iter().map(|task| task.at - begun).max();
    let way = way.expect("there are tasks");
    let who = if stops == HOME { "home" } else { "sender" };
    let failed = after.iter().filter(|it| it.last_attempt_failure.is_some());
    fact(&format!(
        "Nexus tasks, the {who} stops, busy workers: {busy}: at the next home after {way:?}, \
         with {} failed attempts",
        failed.count()
    ));
    fleet
        .until("every shard is served again", |fleet| {
            fleet.silent().is_empty()
        })
        .await;
    fleet.assert_new_nodes_have_every_shard();
    let silences = fleet.silences(begun);
    let lengths = silences.iter().map(Silence::length);
    let ends = silences.iter().map(|silence| silence.until - begun);
    fact(&format!(
        "Nexus tasks, the {who} stops, busy workers: {busy}: {} of its {moves} shards were \
         silent for {LOOK:?} or more, the shortest for {:?}, the longest for {:?}, the last until \
         {:?} after the beginning of the stop",
        silences.len(),
        lengths.clone().min(),
        lengths.max(),
        ends.max()
    ));
    // Whatever counts towards a pause is a failed attempt too.
    assert_eq!(after, before);
    let (longest, made_of) = match stops {
        HOME => (
            SEND_AGAIN + ASK_AGAIN,
            "the second until the sender sends the tasks again",
        ),
        _ => (
            ROUND + ASK_AGAIN,
            "a round of the next owner through the outbound work of its shards",
        ),
    };
    assert!(
        way <= longest,
        "the last task took {way:?}. At most {longest:?} are right: {made_of}, and {ASK_AGAIN:?} \
         until a refused worker asks again. The shards have their next owner by then."
    );
    assert!(
        silences.is_empty(),
        "nobody answered for some shards for {LOOK:?} or more. The end of the node's stream \
         wakes the controller, which offers them at once, and this store answers at once: \
         {silences:?}"
    );
    let left = waits_for(&mut nodes[stays], &workflow_id).await;
    assert!(left.is_empty(), "{left:?}");
}

#[tokio::test(start_paused = true)]
async fn waiting_nexus_tasks_outlast_the_stop_of_their_home() {
    stop_during_attempts(HOME, false).await;
}

#[tokio::test(start_paused = true)]
async fn nexus_tasks_of_busy_workers_outlast_the_stop_of_their_home() {
    stop_during_attempts(HOME, true).await;
}

#[tokio::test(start_paused = true)]
async fn nexus_tasks_outlast_the_stop_of_their_sender() {
    for busy in [false, true] {
        stop_during_attempts(SENDER, busy).await;
    }
}
