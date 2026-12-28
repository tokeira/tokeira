//! One call between two nodes: who may make it, how much it carries, and how the caller
//! tells the ends apart.

use tokeira_proto::{
    internal::runtime::NexusTaskUnanswered, public::temporal::api::nexus::v1 as nexus_v1,
};
use tokeira_runtime::{NexusTaskCorrelation, NexusTaskRequest, NexusTaskToken};
use tokeira_storage::WorkerTaskProvenanceStore as _;
use tokeira_types::{
    BuildId, DEFAULT_NAMESPACE_ID, DeploymentId, WorkerTaskClass, WorkerTaskOrigin,
};
use tokio::task::JoinSet;
use tonic::transport::{Server, server::Router};

use super::*;
use crate::grpc::nexus_completion::tests::endpoint;

fn task(fleet: &Fleet, size: usize) -> NexusTask {
    let task_queue = TaskQueueName(fleet.queue.clone());
    NexusTask {
        token: NexusTaskToken {
            namespace_id: DEFAULT_NAMESPACE_ID.0.to_string(),
            task_queue: fleet.queue.clone(),
            task_id: "task".into(),
        },
        request: NexusTaskRequest::StartOperation {
            endpoint: "endpoint".into(),
            service: "service".into(),
            operation: "do".into(),
            request_id: "request".into(),
            payload: Some(tokeira_types::Payload::new(vec![b'x'; size])),
            scheduled_time: None,
            callback_url: None,
            callback_token: None,
        },
        header: Default::default(),
        origin: WorkerTaskOrigin {
            namespace_id: DEFAULT_NAMESPACE_ID,
            normal_task_queue: task_queue,
            task_class: WorkerTaskClass::Nexus,
            deployment: DeploymentId(String::new()),
            build_id: BuildId(String::new()),
        },
    }
}

/// A home of which the test decides what it says.
struct Says(Result<Outcome, Code>);

#[tonic::async_trait]
impl NexusTaskDispatch for Says {
    async fn dispatch_nexus_task(
        &self,
        _: Request<wire::DispatchNexusTaskRequest>,
    ) -> Result<Response<wire::DispatchNexusTaskResponse>, Status> {
        match &self.0 {
            Ok(outcome) => Ok(dispatch_response(outcome.clone())),
            Err(code) => Err(Status::new(*code, "from the home")),
        }
    }
}

/// Give a task from the caller's node to `home`.
async fn call(fleet: &Fleet, home: NexusTaskHome) -> NexusCallEnd {
    let peers = &fleet.nodes[CALLER].peers;
    peers
        .dispatch(home, task(fleet, 1), None, TIME_TO_ANSWER)
        .await
}

/// A home that says `answer` to every call.
pub(super) fn home_that_says(answer: Result<Outcome, Code>) -> Router {
    let says = NexusTaskDispatchServer::new(Says(answer)).max_encoding_message_size(usize::MAX);
    Server::builder().add_service(says)
}

/// How a call to a home that says `answer` ends.
async fn end_of(answer: Result<Outcome, Code>) -> NexusCallEnd {
    let fleet = Fleet::new().await;
    fleet.replace(HOME, home_that_says(answer));
    call(&fleet, fleet.home()).await
}

fn completed(size: usize) -> Outcome {
    Outcome::Completed(nexus_v1::Response {
        variant: Some(done(Some(Payload {
            data: vec![b'x'; size],
            ..Default::default()
        }))),
    })
}

// Only what the home itself says about the task is final.
#[tokio::test(start_paused = true)]
async fn each_end_of_a_call_has_its_name() {
    let nothing = wire::NexusTaskFailure::default();
    for (answer, expected) in [
        (
            Ok(Outcome::Unanswered(NexusTaskUnanswered::TimedOut.into())),
            "timed_out",
        ),
        (
            Ok(Outcome::Unanswered(NexusTaskUnanswered::NotHome.into())),
            "moved",
        ),
        (
            Ok(Outcome::Unanswered(NexusTaskUnanswered::Moved.into())),
            "moved",
        ),
        (Ok(Outcome::Unanswered(0)), "failed"),
        (Ok(Outcome::Unanswered(99)), "failed"),
        (Ok(Outcome::Failed(nothing)), "failed"),
        // More than tonic takes unless it is told otherwise.
        (Ok(completed(5 * 1024 * 1024)), "answered"),
        (Ok(completed(MAX_MESSAGE)), "failed"),
        (Err(Code::Unimplemented), "unsupported"),
        (Err(Code::ResourceExhausted), "no_room"),
        (Err(Code::DeadlineExceeded), "timed_out"),
        (Err(Code::Unavailable), "unreachable"),
        (Err(Code::Unknown), "failed"),
        (Err(Code::Internal), "failed"),
        (Err(Code::Cancelled), "failed"),
        (Err(Code::Unauthenticated), "failed"),
        (Err(Code::PermissionDenied), "failed"),
        (Err(Code::InvalidArgument), "failed"),
    ] {
        let case = match &answer {
            Ok(Outcome::Completed(_)) => "a completion".to_owned(),
            other => format!("{other:?}"),
        };
        assert_eq!(outcome_label(&end_of(answer).await), expected, "{case}");
    }
}

// A broken connection says nothing about the task, whatever status the transport makes
// of it.
#[tokio::test(start_paused = true)]
async fn a_broken_connection_is_no_error_of_the_home() {
    let fleet = Fleet::new().await;
    let (end, ()) = tokio::join!(call(&fleet, fleet.home()), async {
        pass(Duration::from_secs(1)).await;
        fleet.break_connections(HOME).await;
    });
    assert_eq!(outcome_label(&end), "unreachable");

    fleet.cut_off(HOME);
    let end = call(&fleet, fleet.home()).await;
    assert_eq!(outcome_label(&end), "unreachable");
}

// A home of 0.9.1 has the gate for its peers, and lacks the service behind it.
#[tokio::test(start_paused = true)]
async fn a_server_without_the_service_says_so() {
    let fleet = Fleet::of([Release::Current, Release::Earlier, Release::Current]).await;
    let end = call(&fleet, fleet.home()).await;
    assert_eq!(outcome_label(&end), "unsupported");
}

// The calls to an address that doesn't answer wait for one try to connect, and not each
// for its own. There are more of them than the channel's own queue takes.
#[tokio::test(start_paused = true)]
async fn a_silent_home_fails_its_calls_together() {
    const CALLS: usize = 1_200;
    let fleet = Fleet::new().await;
    fleet.silence(HOME);
    let end = || {
        let peers = fleet.nodes[CALLER].peers.clone();
        let (home, task) = (fleet.home(), task(&fleet, 1));
        async move {
            let began = Instant::now();
            let end = peers.dispatch(home, task, None, TIME_TO_ANSWER).await;
            (outcome_label(&end), began.elapsed().as_secs())
        }
    };
    let calls: JoinSet<_> = (0..CALLS).map(|_| end()).collect();
    assert_eq!(calls.join_all().await, vec![("unreachable", 5); CALLS]);

    // Each task comes again after a second, and other tasks come in between.
    assert_eq!(end().await, ("unreachable", 0));
    pass(Duration::from_secs(1)).await;
    assert_eq!(end().await, ("unreachable", 5));
}

// The home knows the bundle and the epoch better than the routes do.
#[tokio::test(start_paused = true)]
async fn only_the_present_home_takes_a_task() {
    let fleet = Fleet::new().await;
    let call = request(&fleet);
    let epoch = wire::DispatchNexusTaskRequest {
        epoch: call.epoch + 1,
        ..call.clone()
    };
    let bundle = wire::DispatchNexusTaskRequest {
        bundle_id: (call.bundle_id + 1) % 8,
        ..call.clone()
    };
    for (node, call) in [(HOME, epoch), (HOME, bundle), (OTHER, call)] {
        let mut client = fleet.client(node);
        let answer = client.dispatch_nexus_task(with_credential(&fleet, call));
        let answer = timeout(Duration::from_secs(1), answer).await;
        let result = answer.unwrap().unwrap().into_inner().result;
        let refusal = Outcome::Unanswered(NexusTaskUnanswered::NotHome.into());
        assert_eq!(result, Some(refusal));
    }
}

fn request(fleet: &Fleet) -> wire::DispatchNexusTaskRequest {
    dispatch_request(fleet.home(), task(fleet, 1), None, TIME_TO_ANSWER).unwrap()
}

fn with_credential(
    fleet: &Fleet,
    call: wire::DispatchNexusTaskRequest,
) -> Request<wire::DispatchNexusTaskRequest> {
    let now = fleet.peer.unix_seconds().unwrap();
    let credential = fleet.peer.signer().nexus_dispatch_token_at(now).unwrap();
    let mut request = Request::new(call);
    request.set_timeout(TIME_TO_ANSWER);
    request
        .metadata_mut()
        .insert("authorization", credential.authorization().parse().unwrap());
    request
}

#[tokio::test(start_paused = true)]
async fn only_a_peers_credential_for_tasks_opens_the_service() {
    let fleet = Fleet::new().await;
    let now = fleet.peer.unix_seconds().unwrap();
    let signer = fleet.peer.signer();
    let stranger = endpoint();
    for (case, credential) in [
        ("none", None),
        ("an offer's", Some(signer.token_at(now))),
        ("a delivery's", Some(signer.outbound_token_at(now))),
        (
            "a completion's",
            Some(signer.nexus_completion_token_at(now)),
        ),
        (
            "another fleet's",
            Some(stranger.signer().nexus_dispatch_token_at(now)),
        ),
    ] {
        let mut call = Request::new(request(&fleet));
        if let Some(credential) = credential {
            let credential = credential.unwrap().authorization().parse().unwrap();
            call.metadata_mut().insert("authorization", credential);
        }
        let status = fleet
            .client(HOME)
            .dispatch_nexus_task(call)
            .await
            .unwrap_err();
        let refused = matches!(
            status.code(),
            Code::Unauthenticated | Code::PermissionDenied
        );
        assert!(refused, "{case}: {status:?}");
    }
    let nobody = fleet.nodes[HOME].poll(&fleet.queue, SOON).await;
    assert_eq!(nobody, None, "no worker got a task");
}

#[tokio::test(start_paused = true)]
async fn a_malformed_call_reaches_no_worker() {
    let fleet = Fleet::new().await;
    let good = request(&fleet);
    let time = |seconds, nanos| Some(prost_types::Duration { seconds, nanos });
    for (code, call) in [
        (
            Code::Unimplemented,
            wire::DispatchNexusTaskRequest {
                protocol_version: 0,
                ..good.clone()
            },
        ),
        (
            Code::Unimplemented,
            wire::DispatchNexusTaskRequest {
                protocol_version: 2,
                ..good.clone()
            },
        ),
        (
            Code::InvalidArgument,
            wire::DispatchNexusTaskRequest {
                namespace_id: vec![1; 15],
                ..good.clone()
            },
        ),
        (
            Code::InvalidArgument,
            wire::DispatchNexusTaskRequest {
                task_queue: String::new(),
                ..good.clone()
            },
        ),
        (
            Code::InvalidArgument,
            wire::DispatchNexusTaskRequest {
                remaining: None,
                ..good.clone()
            },
        ),
        (
            Code::InvalidArgument,
            wire::DispatchNexusTaskRequest {
                remaining: time(0, 0),
                ..good.clone()
            },
        ),
        (
            Code::InvalidArgument,
            wire::DispatchNexusTaskRequest {
                remaining: time(-1, 0),
                ..good.clone()
            },
        ),
        (
            Code::InvalidArgument,
            wire::DispatchNexusTaskRequest {
                request: None,
                ..good.clone()
            },
        ),
        (
            Code::InvalidArgument,
            wire::DispatchNexusTaskRequest {
                request: Some(Default::default()),
                ..good.clone()
            },
        ),
    ] {
        let case = format!("{call:?}");
        let status = fleet
            .client(HOME)
            .dispatch_nexus_task(with_credential(&fleet, call))
            .await
            .unwrap_err();
        assert_eq!(status.code(), code, "{case}");
    }
    let nobody = fleet.nodes[HOME].poll(&fleet.queue, SOON).await;
    assert_eq!(nobody, None, "no worker got a task");
}

// The transport carries 200 calls on one connection unless it is told otherwise, and the
// next one would wait for a worker to answer an earlier one.
#[tokio::test(start_paused = true)]
async fn one_connection_carries_many_open_calls() {
    const CALLS: usize = 300;
    let fleet = Fleet::new().await;
    let mut calls = JoinSet::new();
    for _ in 0..CALLS {
        let peers = fleet.nodes[CALLER].peers.clone();
        let (home, task) = (fleet.home(), task(&fleet, 1));
        calls.spawn(async move { peers.dispatch(home, task, None, TIME_TO_ANSWER).await });
    }
    // All the tasks are taken before the first is answered.
    let mut taken = Vec::new();
    while taken.len() < CALLS {
        let task = fleet.nodes[HOME].poll(&fleet.queue, SOON).await;
        taken.push(task.unwrap_or_else(|| panic!("only {} calls came", taken.len())));
    }
    for task in taken {
        let answered = fleet.nodes[HOME].answer(task.task_token, done(None)).await;
        answered.unwrap();
    }
    for end in calls.join_all().await {
        assert_eq!(outcome_label(&end), "answered");
    }
}

/// Where a task is when its home begins to stop.
#[derive(Clone, Copy, Debug)]
enum Has {
    /// It waits for the versions of its namespace, before it gets into its queue.
    NoQueue,
    NoWorker,
    ABusyWorker,
}

// The home still holds the queue, as while the store is slow to release it, so nothing else
// would end the call before the window does.
#[tokio::test(start_paused = true)]
async fn a_stopping_home_ends_its_calls_at_once() {
    for has in [Has::NoQueue, Has::NoWorker, Has::ABusyWorker] {
        let home = match has {
            Has::NoQueue => Release::WithoutVersions,
            Has::NoWorker | Has::ABusyWorker => Release::Current,
        };
        let fleet = Fleet::of([Release::Current, home, Release::Current]).await;
        let node = &fleet.nodes[HOME];
        let (end, stopped) = tokio::join!(
            async {
                let end = call(&fleet, fleet.home()).await;
                (outcome_label(&end), Instant::now())
            },
            async {
                pass(Duration::from_secs(1)).await;
                if let Has::ABusyWorker = has {
                    node.poll(&fleet.queue, SOON).await.expect("it has a task");
                }
                let tasks = match has {
                    Has::NoQueue => (0, 0),
                    Has::NoWorker => (1, 1),
                    Has::ABusyWorker => (1, 0),
                };
                let broker = node.runtime.nexus_task_broker();
                assert_eq!(broker.route_counts().await, tasks, "{has:?}");
                node.begin_stop().await;
                Instant::now()
            }
        );
        assert_eq!(end, ("unreachable", stopped), "{has:?}");
        let left = node.runtime.nexus_task_broker().route_counts().await;
        assert_eq!(left, (0, 0), "{has:?}: nobody waits for an answer");

        // The routes still name the home, so the task comes back to it.
        let again = call(&fleet, fleet.home()).await;
        assert_eq!(
            (outcome_label(&again), Instant::now()),
            ("unreachable", stopped),
            "{has:?}"
        );
    }
}

// A sender goes on to the next home at once when it hears that the queue has moved, and
// only after a second when its call fails.
#[tokio::test(start_paused = true)]
async fn a_stopping_home_without_the_queue_says_so() {
    let fleet = Fleet::new().await;
    let home = fleet.home();
    fleet.give_up_queue(HOME).await;
    fleet.nodes[HOME].begin_stop().await;
    assert_eq!(outcome_label(&call(&fleet, home).await), "moved");
}

// The worker is told that its answer has arrived, so its handler mustn't run again.
#[tokio::test(start_paused = true)]
async fn an_answer_that_has_arrived_outlasts_the_stop() {
    let fleet = Fleet::new().await;
    let node = &fleet.nodes[HOME];
    let (end, ()) = tokio::join!(call(&fleet, fleet.home()), async {
        let task = node.poll(&fleet.queue, SOON).await.unwrap();
        node.answer(task.task_token, done(None)).await.unwrap();
        node.long_polls.stop();
    });
    assert_eq!(outcome_label(&end), "answered");
}

// The node deletes its record of a task that a worker with a credential has answered. That
// worker hears OK, so a store that takes its time mustn't make its handler run again.
#[tokio::test(start_paused = true)]
async fn an_answer_waits_for_no_record() {
    for fails in [false, true] {
        let fleet = Fleet::new().await;
        fleet.deploy("b2").await;
        let node = &fleet.nodes[HOME];
        node.records.hold_deletions(true);
        let (end, told) = tokio::join!(call(&fleet, fleet.home()), async {
            let task = node.poll_of(Some("b2"), &fleet.queue, SOON).await.unwrap();
            let answer = async {
                if fails {
                    node.fail_of(Some("b2"), task.task_token).await
                } else {
                    let done = done(None);
                    node.answer_of(Some("b2"), task.task_token, done).await
                }
            };
            let stop = async {
                node.records.deletion().await;
                node.begin_stop().await;
                pass(Duration::from_secs(1)).await;
                node.records.hold_deletions(false);
            };
            tokio::join!(answer, stop).0
        });
        assert_eq!(outcome_label(&end), "answered", "a failed handler: {fails}");
        told.unwrap();
    }
}

// A node that crashes between the two leaves the record behind.
#[tokio::test(start_paused = true)]
async fn a_record_that_outlives_its_answer_opens_nothing() {
    let fleet = Fleet::new().await;
    fleet.deploy("b2").await;
    let node = &fleet.nodes[HOME];
    node.records.hold_deletions(true);
    let (end, token) = tokio::join!(call(&fleet, fleet.home()), async {
        let task = node.poll_of(Some("b2"), &fleet.queue, SOON).await.unwrap();
        tokio::select! {
            told = node.answer_of(Some("b2"), task.task_token.clone(), done(None)) => {
                panic!("the store holds the deletion: {told:?}")
            }
            () = node.records.deletion() => task.task_token,
        }
    });
    assert_eq!(outcome_label(&end), "answered");
    node.records.hold_deletions(false);

    let again = node.answer_of(Some("b2"), token, done(None)).await;
    assert_eq!(again.unwrap_err().code(), Code::NotFound);
    let later = time::OffsetDateTime::now_utc() + TIME_TO_ANSWER * 2;
    let removed = node.records.delete_expired(later, 10).await.unwrap();
    assert_eq!(removed, 1, "it ends with the task's time");
}

// On another thread a worker's answer can have taken the task just when the call ends.
#[tokio::test(start_paused = true)]
async fn an_answer_on_its_last_step_outlasts_the_stop() {
    for (arrives, label, waited) in [
        (true, "answered", LAST_STEP / 2),
        (false, "unreachable", LAST_STEP),
    ] {
        let fleet = Fleet::new().await;
        let node = &fleet.nodes[HOME];
        let (end, stopped) = tokio::join!(
            async {
                let end = call(&fleet, fleet.home()).await;
                (outcome_label(&end), Instant::now())
            },
            async {
                let task = node.poll(&fleet.queue, SOON).await.unwrap();
                let task = NexusTaskToken::decode(&task.task_token).unwrap();
                let broker = node.runtime.nexus_task_broker();
                let taken = broker.consume(&task.task_id).await;
                let Some(NexusTaskCorrelation::Http { waiter_id, .. }) = taken else {
                    panic!("a call waits for the task");
                };
                node.begin_stop().await;
                let stopped = Instant::now();
                pass(LAST_STEP / 2).await;
                if arrives {
                    let answer = nexus_v1::Response {
                        variant: Some(done(None)),
                    };
                    let answer = NexusWorkerAnswer::Completed(answer);
                    assert!(node.waiters.complete(&waiter_id, answer));
                }
                stopped
            }
        );
        assert_eq!(end, (label, stopped + waited));
    }
}

// Nobody waits for the answer any more, so no worker may begin with the task.
#[tokio::test(start_paused = true)]
async fn a_call_that_its_caller_ends_takes_the_task_back() {
    let fleet = Fleet::new().await;
    let ended = timeout(Duration::from_secs(1), call(&fleet, fleet.home())).await;
    assert!(ended.is_err(), "nobody has answered");
    // The end of the call is on its way to the home.
    pass(Duration::from_millis(10)).await;
    let nobody = fleet.nodes[HOME].poll(&fleet.queue, SOON).await;
    assert_eq!(nobody, None);
}
