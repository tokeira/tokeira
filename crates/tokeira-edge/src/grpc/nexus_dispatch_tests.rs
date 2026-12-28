//! Nexus tasks whose workers poll at another node than the caller's.

use metrics_util::debugging::{DebugValue, DebuggingRecorder};
use proptest::prelude::*;
use prost::Message as _;
use tokeira_kernel::{HistoryEventKind, NexusOperationCancellationState};
use tokeira_proto::{
    common::Payload,
    public::temporal::api::nexus::v1::{request as nexus_request, response as nexus_answer},
};
use tokeira_runtime::{
    NexusEndpointSpec, NexusWorkerComputeProvider, NoopNexusHttpClient, ProviderActionInput,
    RemoteNexusProvider, WorkerComputeProviderAction, WorkerComputeProviderOutcome,
    build_provider_action, nexus_content_type_header,
};
use tokeira_types::{DEFAULT_NAMESPACE_ID, RunKey};
use tokio::task::JoinHandle;

use super::*;
use crate::nexus_http::{NexusHttpRequest, NexusHttpResponse};
use fleet::{
    CALLER, ENDPOINT, Fleet, HOME, OTHER, Release, begun, canceling, done, eventually, pass,
};

#[path = "nexus_dispatch_tests/calls.rs"]
mod calls;
#[path = "nexus_dispatch_tests/fleet.rs"]
mod fleet;

/// A request has ten seconds, and one of them is left for the answer's way back.
const TIME_TO_ANSWER: Duration = Duration::from_secs(9);

/// A worker that waits at the queue's home gets a task well within this time.
const SOON: Duration = Duration::from_secs(3);

/// An HTTP caller gets its bytes as they are.
fn payload(text: &str) -> Option<Payload> {
    Some(Payload {
        metadata: [("encoding".to_owned(), b"binary/plain".to_vec())].into(),
        data: text.into(),
        ..Default::default()
    })
}

/// Whatever gives a worker something to do.
#[derive(Clone, Copy, Debug)]
enum Kind {
    Start,
    Cancel,
    Http,
    Compute,
}

const KINDS: [Kind; 4] = [Kind::Start, Kind::Cancel, Kind::Http, Kind::Compute];

/// A task on its way, and what its caller waits for.
enum Asked {
    Run(RunKey),
    Http(JoinHandle<NexusHttpResponse>),
    Compute(Uuid, JoinHandle<WorkerComputeProviderOutcome>),
}

fn http_request(queue: &str) -> NexusHttpRequest {
    NexusHttpRequest {
        method: "POST".into(),
        path: format!("/namespaces/default/task-queues/{queue}/nexus-services/service/do"),
        query: None,
        content_headers: nexus_content_type_header(Some("application/json")),
        headers: Vec::new(),
        body: b"1".to_vec(),
        body_too_large: false,
        body_read_failed: false,
    }
}

fn compute_action(now: time::OffsetDateTime) -> WorkerComputeProviderAction {
    build_provider_action(ProviderActionInput {
        action_id: Uuid::from_u128(9),
        controller_key: tokeira_types::ControllerInstanceKey {
            namespace_id: tokeira_types::DEFAULT_NAMESPACE_ID,
            deployment_name: tokeira_types::DeploymentId("deployment".into()),
            build_id: tokeira_types::BuildId("build".into()),
        },
        namespace_name: "default".into(),
        scaling_group: tokeira_types::ScalingGroupId("group".into()),
        fingerprint: tokeira_types::ConfigurationFingerprint::from_bytes([1; 32]),
        provider: RemoteNexusProvider {
            provider_type: "remote".into(),
            details: None,
            nexus_endpoint: ENDPOINT.into(),
        },
        reason: tokeira_types::WorkerComputeInvokeReason::NoSyncMatch,
        task_queues: Vec::new(),
        now,
    })
    .unwrap()
}

impl Kind {
    /// Let a caller at the node [`CALLER`] ask for it.
    async fn ask(self, fleet: &Fleet) -> Asked {
        let caller = &fleet.nodes[CALLER];
        match self {
            Self::Start => Asked::Run(fleet.schedule().await),
            Self::Cancel => {
                let run = fleet.schedule().await;
                let start = fleet.nodes[HOME].poll(&fleet.queue, SOON).await.unwrap();
                fleet.nodes[HOME]
                    .answer(start.task_token, begun())
                    .await
                    .unwrap();
                eventually("the operation's start", async || {
                    fleet
                        .operation(run)
                        .await
                        .filter(|operation| operation.started)
                })
                .await;
                fleet.cancel(run).await;
                Asked::Run(run)
            }
            Self::Http => {
                let (http, request) = (caller.http.clone(), http_request(&fleet.queue));
                Asked::Http(tokio::spawn(async move { http.handle(request).await }))
            }
            Self::Compute => {
                let provider = NexusWorkerComputeProvider::new(
                    caller.endpoints.clone(),
                    Arc::new(NoopNexusHttpClient),
                    caller.runtime.nexus_task_broker(),
                );
                let now = fleet.clock.now();
                let action = compute_action(now);
                Asked::Compute(
                    action.action_id,
                    tokio::spawn(async move { provider.deliver(&action, 1, now).await.outcome }),
                )
            }
        }
    }
}

impl Asked {
    /// The worker's answer that says that all is well.
    fn answer(&self) -> nexus_answer::Variant {
        match self {
            Self::Run(_) | Self::Http(_) => done(payload("done")),
            Self::Compute(action, _) => {
                let response = tokeira_proto::compute::v1::InvokeWorkerResponse {
                    request_id: action.to_string(),
                };
                let kind = tokeira_proto::compute::INVOKE_WORKER_RESPONSE_MESSAGE_TYPE;
                done(Some(Payload {
                    data: response.encode_to_vec(),
                    metadata: [
                        ("encoding".to_owned(), b"binary/protobuf".to_vec()),
                        ("messageType".to_owned(), kind.as_bytes().to_vec()),
                    ]
                    .into(),
                    ..Default::default()
                }))
            }
        }
    }

    /// The caller has got the answer.
    async fn answered(self, fleet: &Fleet, kind: Kind) {
        match self {
            Self::Run(run) => {
                eventually("the worker's answer", async || {
                    fleet
                        .history(run)
                        .await
                        .into_iter()
                        .any(|event| {
                            matches!(
                                (kind, event.kind),
                                (
                                    Kind::Start,
                                    HistoryEventKind::NexusOperationCompleted { .. }
                                ) | (
                                    Kind::Cancel,
                                    HistoryEventKind::NexusOperationCancelRequestCompleted { .. },
                                )
                            )
                        })
                        .then_some(())
                })
                .await;
            }
            Self::Http(response) => {
                let response = response.await.unwrap();
                assert_eq!((response.status, response.body), (200, b"done".to_vec()));
            }
            Self::Compute(_, outcome) => {
                assert_eq!(
                    outcome.await.unwrap(),
                    WorkerComputeProviderOutcome::Delivered
                );
            }
        }
    }
}

// Feature: v132-nexus, Property 18: One worker gets a Nexus task
// Examples for each kind of task and each node that the answer can arrive at.
#[tokio::test(start_paused = true)]
async fn a_task_reaches_the_worker_at_another_node() {
    for kind in KINDS {
        for at in [HOME, CALLER, OTHER] {
            let fleet = Fleet::new().await;
            let asked = kind.ask(&fleet).await;
            let task = fleet.nodes[HOME]
                .poll(&fleet.queue, SOON)
                .await
                .unwrap_or_else(|| panic!("{kind:?}: the worker gets no task"));
            assert_eq!(
                fleet.nodes[HOME].poll(&fleet.queue, SOON).await,
                None,
                "{kind:?}: a second worker gets it too"
            );
            let answer = match kind {
                Kind::Cancel => canceling(),
                _ => asked.answer(),
            };
            fleet.nodes[at]
                .answer(task.task_token, answer)
                .await
                .unwrap_or_else(|status| panic!("{kind:?} at {at}: {status}"));
            asked.answered(&fleet, kind).await;
        }
    }
}

// The node records such a worker with the task's deadline, which each kind of task keeps in
// a place of its own.
#[tokio::test(start_paused = true)]
async fn a_worker_with_a_credential_for_one_build_gets_each_kind_of_task() {
    for home in [HOME, CALLER] {
        for kind in [Kind::Start, Kind::Http, Kind::Compute] {
            let fleet = Fleet::new().await;
            fleet.deploy("b2").await;
            if home != HOME {
                fleet.move_queue(HOME, home).await;
            }
            let asked = kind.ask(&fleet).await;
            let node = &fleet.nodes[home];
            let task = node
                .poll_of(Some("b2"), &fleet.queue, SOON)
                .await
                .unwrap_or_else(|| panic!("{kind:?}: the worker at {home} gets no task"));
            node.answer_of(Some("b2"), task.task_token, asked.answer())
                .await
                .unwrap();
            asked.answered(&fleet, kind).await;
        }
    }
}

// The worker sees the same request wherever its caller is.
#[tokio::test(start_paused = true)]
async fn a_worker_sees_the_same_request_from_either_node() {
    for kind in KINDS {
        let mut seen = Vec::new();
        for home in [HOME, CALLER] {
            let fleet = Fleet::new().await;
            if home != HOME {
                fleet.move_queue(HOME, home).await;
            }
            if matches!(kind, Kind::Cancel) && home != HOME {
                // `ask` has the start done by the queue's first home.
                fleet.move_queue(home, HOME).await;
            }
            let _asked = kind.ask(&fleet).await;
            if matches!(kind, Kind::Cancel) && home != HOME {
                fleet.move_queue(HOME, home).await;
            }
            let task = fleet.nodes[home].poll(&fleet.queue, SOON).await.unwrap();
            let mut request = task.request.unwrap();
            // They tell how long the task took, and the case with a move takes longer.
            assert!(request.header.remove("request-timeout").is_some());
            assert!(request.header.remove("Request-Timeout").is_some());
            request.header.remove("operation-timeout");
            request.scheduled_time = None;
            // Each request has ids of its own.
            request.header.remove("nexus-request-id");
            if let Some(nexus_request::Variant::StartOperation(start)) = &mut request.variant {
                start.request_id.clear();
                start.callback_header.values_mut().for_each(String::clear);
            }
            seen.push(request);
        }
        assert_eq!(seen[0], seen[1], "{kind:?}");
        // This HTTP request names the queue itself.
        let through = if matches!(kind, Kind::Http) {
            ""
        } else {
            ENDPOINT
        };
        assert_eq!(seen[0].endpoint, through, "{kind:?}");
    }
}

// The name of the time of the call, and not the one that the operation was scheduled with.
#[tokio::test(start_paused = true)]
async fn a_worker_hears_the_present_name_of_the_endpoint() {
    for home in [HOME, CALLER] {
        let fleet = Fleet::new().await;
        let Asked::Run(_) = Kind::Cancel.ask(&fleet).await else {
            unreachable!("a run cancels its operation");
        };
        if home != HOME {
            fleet.move_queue(HOME, home).await;
        }
        let endpoints = &fleet.nodes[CALLER].endpoints;
        let found = endpoints.store().find_by_name(ENDPOINT).await.unwrap();
        let found = found.expect("the fleet has it");
        let spec = NexusEndpointSpec {
            name: "renamed".into(),
            ..found.spec
        };
        endpoints
            .update(&found.id, found.version, spec, 2)
            .await
            .unwrap();
        // Nobody has taken the first call, so the operation makes another one.
        pass(TIME_TO_ANSWER * 2).await;
        let worker = async || fleet.nodes[home].poll(&fleet.queue, SOON).await;
        let task = eventually("another call", worker).await;
        assert_eq!(task.request.unwrap().endpoint, "renamed");
    }
}

// Without a worker the wait ends as at one node, with the timeout as the reason.
#[tokio::test(start_paused = true)]
async fn an_attempt_without_a_worker_times_out() {
    let fleet = Fleet::new().await;
    let run = fleet.schedule().await;
    pass(TIME_TO_ANSWER - Duration::from_millis(500)).await;
    assert_eq!(fleet.operation(run).await.unwrap().attempt, 0);
    let failed = eventually("the failed attempt", async || {
        fleet
            .operation(run)
            .await
            .filter(|operation| operation.attempt == 1)
    })
    .await;
    let failure = tokeira_proto::conversions::common::payload_to_failure(
        failed.last_attempt_failure.as_ref().unwrap(),
    );
    assert_eq!(failure.message, "upstream timeout");
}

/// How the calls between the nodes have ended, and how many of them in each way.
fn counted_calls(recorder: &DebuggingRecorder) -> Vec<(String, DebugValue)> {
    recorder
        .snapshotter()
        .snapshot()
        .into_vec()
        .into_iter()
        .filter(|(key, ..)| {
            key.key().name() == tokeira_runtime::metrics::NEXUS_DISPATCH_CALLS_TOTAL
        })
        .map(|(key, _, _, count)| {
            let outcome = key.key().labels().next().unwrap().value().to_owned();
            (outcome, count)
        })
        .collect()
}

// The caller's node ends the call before the home's own word on the end can arrive.
#[test]
fn a_call_without_an_answer_is_counted_once() {
    for (kind, window) in [
        (Kind::Start, TIME_TO_ANSWER),
        (Kind::Http, Duration::from_secs(60)),
        (Kind::Compute, LONGEST_WAIT),
    ] {
        let recorder = DebuggingRecorder::new();
        let _recording = metrics::set_default_local_recorder(&recorder);
        // An operation goes on with its next attempts for as long as its fleet runs.
        on_paused_time(async {
            let fleet = Fleet::new().await;
            let _asked = kind.ask(&fleet).await;
            pass(window + Duration::from_millis(500)).await;
        });
        let once = ("timed_out".to_owned(), DebugValue::Counter(1));
        assert_eq!(counted_calls(&recorder), [once], "{kind:?}");
    }
}

// Only a call that is open at the end of the window has run out of time.
#[tokio::test(start_paused = true)]
async fn a_window_without_a_home_counts_no_call() {
    let recorder = DebuggingRecorder::new();
    let _recording = metrics::set_default_local_recorder(&recorder);
    let fleet = Fleet::new().await;

    let Asked::Http(caller) = Kind::Http.ask(&fleet).await else {
        unreachable!("an HTTP request was made");
    };
    pass(Duration::from_secs(1)).await;
    caller.abort();
    pass(Duration::from_secs(1)).await;
    let counted = counted_calls(&recorder);
    assert!(counted.is_empty(), "the caller has gone: {counted:?}");

    fleet.leave_queue(HOME).await;
    let run = fleet.schedule().await;
    pass(TIME_TO_ANSWER + Duration::from_millis(500)).await;
    assert_eq!(fleet.operation(run).await.unwrap().attempt, 1);
    let counted = counted_calls(&recorder);
    assert!(counted.is_empty(), "no home has got a call: {counted:?}");
}

// An operation that begins in the middle of an upgrade waits for a node that knows the call.
#[tokio::test(start_paused = true)]
async fn a_home_of_an_earlier_release_costs_no_attempt() {
    let fleet = Fleet::of([Release::Current, Release::Earlier, Release::Current]).await;
    let run = fleet.schedule().await;
    pass(TIME_TO_ANSWER * 3).await;
    let waiting = fleet.operation(run).await.unwrap();
    assert_eq!((waiting.attempt, waiting.last_attempt_failure), (0, None));

    fleet.move_queue(HOME, OTHER).await;
    let task = fleet.nodes[OTHER].poll(&fleet.queue, SOON).await.unwrap();
    let asked = Asked::Run(run);
    fleet.nodes[OTHER]
        .answer(task.task_token, asked.answer())
        .await
        .unwrap();
    asked.answered(&fleet, Kind::Start).await;
}

// A worker keeps the task when its queue leaves the node, and that node takes the answer.
#[tokio::test(start_paused = true)]
async fn an_answer_counts_at_the_home_that_gave_the_task_out() {
    let fleet = Fleet::new().await;
    let asked = Kind::Start.ask(&fleet).await;
    let task = fleet.nodes[HOME].poll(&fleet.queue, SOON).await.unwrap();
    fleet.move_queue(HOME, OTHER).await;
    pass(Duration::from_secs(1)).await;
    fleet.nodes[HOME]
        .answer(task.task_token, asked.answer())
        .await
        .unwrap();
    asked.answered(&fleet, Kind::Start).await;
}

// The task waits at a home without workers, and goes with the queue to the next one.
#[tokio::test(start_paused = true)]
async fn a_waiting_task_follows_its_queue() {
    for (from, to) in [(HOME, OTHER), (HOME, CALLER)] {
        for kind in [Kind::Start, Kind::Http, Kind::Compute] {
            let fleet = Fleet::new().await;
            let asked = kind.ask(&fleet).await;
            pass(Duration::from_secs(2)).await;
            fleet.move_queue(from, to).await;
            let task = fleet.nodes[to]
                .poll(&fleet.queue, SOON)
                .await
                .unwrap_or_else(|| panic!("{kind:?} from {from} to {to}"));
            fleet.nodes[to]
                .answer(task.task_token, asked.answer())
                .await
                .unwrap();
            if let Asked::Run(run) = asked {
                assert_eq!(fleet.operation(run).await.map_or(0, |it| it.attempt), 0);
            }
            asked.answered(&fleet, kind).await;
        }
    }
}

// The queue leaves the caller's own node with the task still in its broker.
#[tokio::test(start_paused = true)]
async fn a_task_follows_its_queue_from_the_callers_node() {
    let fleet = Fleet::new().await;
    fleet.move_queue(HOME, CALLER).await;
    let asked = Kind::Start.ask(&fleet).await;
    pass(Duration::from_secs(1)).await;
    fleet.move_queue(CALLER, OTHER).await;
    let task = fleet.nodes[OTHER].poll(&fleet.queue, SOON).await.unwrap();
    fleet.nodes[OTHER]
        .answer(task.task_token, asked.answer())
        .await
        .unwrap();
    asked.answered(&fleet, Kind::Start).await;
}

// The home gives the queue up before the routes say so, and has none of its calls then.
#[tokio::test(start_paused = true)]
async fn routes_that_lag_behind_cost_no_attempt() {
    let fleet = Fleet::new().await;
    let asked = Kind::Start.ask(&fleet).await;
    fleet.give_up_queue(HOME).await;
    pass(Duration::from_secs(2)).await;
    fleet.take_queue(OTHER).await;
    pass(Duration::from_secs(2)).await;
    fleet.tell_routes();
    let task = fleet.nodes[OTHER].poll(&fleet.queue, SOON).await.unwrap();
    fleet.nodes[OTHER]
        .answer(task.task_token, asked.answer())
        .await
        .unwrap();
    asked.answered(&fleet, Kind::Start).await;
}

// The connection breaks while the task waits, and the next call finds a new one. While a
// worker has the task, that makes a second worker begin with it, as at v1.32.0.
#[tokio::test(start_paused = true)]
async fn a_broken_connection_costs_no_attempt() {
    for taken in [false, true] {
        let fleet = Fleet::new().await;
        let asked = Kind::Start.ask(&fleet).await;
        if taken {
            fleet.nodes[HOME].poll(&fleet.queue, SOON).await.unwrap();
        } else {
            pass(Duration::from_secs(1)).await;
        }
        fleet.break_connections(HOME).await;
        let task = fleet.nodes[HOME].poll(&fleet.queue, SOON).await.unwrap();
        fleet.nodes[HOME]
            .answer(task.task_token, asked.answer())
            .await
            .unwrap();
        asked.answered(&fleet, Kind::Start).await;
    }
}

// Nobody can reach the home up to the end, so the attempt fails, and not because of the
// worker.
#[tokio::test(start_paused = true)]
async fn a_home_out_of_reach_makes_the_attempt_fail() {
    let fleet = Fleet::new().await;
    fleet.cut_off(HOME);
    let run = fleet.schedule().await;
    let failed = eventually("the failed attempt", async || {
        fleet
            .operation(run)
            .await
            .filter(|operation| operation.attempt == 1)
    })
    .await;
    let failure = tokeira_proto::conversions::common::payload_to_failure(
        failed.last_attempt_failure.as_ref().unwrap(),
    );
    assert_eq!(failure.message, "service unavailable");
}

// The home is gone and its address says nothing. When the routes name the next home, some
// tasks wait for a connection to the old one, or all of them for their next try.
#[tokio::test(start_paused = true)]
async fn tasks_leave_a_silent_home_together() {
    const TASKS: usize = 20;
    for (kind, millis) in [
        (Kind::Start, 5_500),
        (Kind::Start, 7_000),
        (Kind::Http, 31_000),
        (Kind::Http, 35_500),
    ] {
        let fleet = Fleet::new().await;
        fleet.silence(HOME);
        let run = match kind {
            Kind::Start => Some(fleet.schedule_many(TASKS).await),
            _ => {
                for _ in 0..TASKS {
                    kind.ask(&fleet).await;
                }
                None
            }
        };
        pass(Duration::from_millis(millis)).await;
        fleet.move_queue(HOME, OTHER).await;
        let named = Instant::now();
        for taken in 0..TASKS {
            let task = fleet.nodes[OTHER].poll(&fleet.queue, SOON).await;
            assert!(task.is_some(), "{kind:?} at {millis}: only {taken} came");
        }
        let took = named.elapsed();
        assert!(
            took <= Duration::from_secs(1),
            "{kind:?} at {millis}: {took:?}"
        );
        if let Some(run) = run {
            let operations = fleet.operations(run).await;
            assert!(operations.iter().all(|operation| operation.attempt == 0));
        }
    }
}

// The home stops late in a task's window, and has the queue for a moment longer. The task
// goes to the next home in what is left, also when a worker of the old one is busy with it.
#[tokio::test(start_paused = true)]
async fn a_stopping_home_costs_no_attempt() {
    for kind in KINDS {
        for busy in [false, true] {
            let case = format!("{kind:?}, a busy worker: {busy}");
            let fleet = Fleet::new().await;
            let asked = kind.ask(&fleet).await;
            pass(Duration::from_secs(5)).await;
            if busy {
                let first = fleet.nodes[HOME].poll(&fleet.queue, SOON).await;
                assert!(first.is_some(), "{case}");
            }
            fleet.nodes[HOME].begin_stop().await;
            let stopped = Instant::now();
            pass(Duration::from_millis(500)).await;
            fleet.move_queue(HOME, OTHER).await;
            let task = fleet.nodes[OTHER]
                .poll(&fleet.queue, SOON)
                .await
                .unwrap_or_else(|| panic!("{case}: it didn't come"));
            let took = stopped.elapsed();
            assert!(took <= Duration::from_millis(1_100), "{case}: {took:?}");
            let answer = match kind {
                Kind::Cancel => canceling(),
                _ => asked.answer(),
            };
            fleet.nodes[OTHER]
                .answer(task.task_token, answer)
                .await
                .unwrap();
            if let (Kind::Start, Asked::Run(run)) = (kind, &asked) {
                let failed = fleet.operation(*run).await.map_or(0, |it| it.attempt);
                assert_eq!(failed, 0, "{case}");
            }
            asked.answered(&fleet, kind).await;
        }
    }
}

/// Six operations end one window each, for this `reason`, or without a counted attempt.
/// Whether that pauses their endpoint, which it then does for a minute.
async fn six_windows_pause(fleet: &Fleet, reason: Option<&str>) -> bool {
    let run = fleet.schedule_many(6).await;
    pass(TIME_TO_ANSWER + Duration::from_secs(1)).await;
    ended_windows_pause(fleet, run, reason).await
}

/// As [`six_windows_pause`], for operations of `run` whose windows have just ended.
async fn ended_windows_pause(fleet: &Fleet, run: RunKey, reason: Option<&str>) -> bool {
    let operations = fleet.operations(run).await;
    assert_eq!(operations.len(), 6);
    for operation in operations {
        let failure = operation
            .last_attempt_failure
            .as_ref()
            .map(|failure| tokeira_proto::conversions::common::payload_to_failure(failure).message);
        assert_eq!(failure.as_deref(), reason);
        assert_eq!(operation.attempt == 1, reason.is_some());
    }
    let broker = fleet.nodes[CALLER].runtime.nexus_task_broker();
    broker.nexus_blocked(DEFAULT_NAMESPACE_ID, ENDPOINT, false)
}

#[tokio::test(start_paused = true)]
async fn six_windows_without_an_answer_pause_the_endpoint() {
    let fleet = Fleet::new().await;
    assert!(six_windows_pause(&fleet, Some("upstream timeout")).await);
    let task = fleet.nodes[HOME].poll(&fleet.queue, SOON * 5).await;
    assert_eq!(task, None, "the pause lasts for a minute");
}

#[tokio::test(start_paused = true)]
async fn six_errors_of_the_home_pause_the_endpoint() {
    let fleet = Fleet::new().await;
    fleet.replace(HOME, calls::home_that_says(Err(Code::Internal)));
    assert!(six_windows_pause(&fleet, Some("internal error")).await);
}

// The queue has its next home long before a pause would be over.
#[tokio::test(start_paused = true)]
async fn six_windows_without_a_home_pause_no_endpoint() {
    let fleet = Fleet::new().await;
    fleet.leave_queue(HOME).await;
    assert!(!six_windows_pause(&fleet, Some("service unavailable")).await);
    fleet.take_queue(OTHER).await;
    fleet.tell_routes();
    let task = fleet.nodes[OTHER].poll(&fleet.queue, SOON).await;
    assert!(task.is_some());
}

// The store is slow to release the queue, so no next home has it when the windows end.
#[tokio::test(start_paused = true)]
async fn six_windows_with_a_stopping_home_pause_no_endpoint() {
    for busy in [false, true] {
        let fleet = Fleet::new().await;
        let run = fleet.schedule_many(6).await;
        let began = Instant::now();
        if busy {
            for _ in 0..6 {
                let task = fleet.nodes[HOME].poll(&fleet.queue, SOON).await;
                assert!(task.is_some());
            }
        }
        pass(Duration::from_secs(5)).await;
        fleet.nodes[HOME].begin_stop().await;
        pass(TIME_TO_ANSWER + Duration::from_secs(1) - began.elapsed()).await;
        let paused = ended_windows_pause(&fleet, run, Some("service unavailable")).await;
        assert!(!paused, "busy workers: {busy}");
        fleet.move_queue(HOME, OTHER).await;
        let task = fleet.nodes[OTHER].poll(&fleet.queue, SOON).await;
        assert!(task.is_some(), "busy workers: {busy}");
    }
}

#[tokio::test(start_paused = true)]
async fn six_windows_with_a_full_home_pause_no_endpoint() {
    let fleet = Fleet::new().await;
    let home = fleet.nodes[HOME].runtime.nexus_task_broker();
    let mut others = Vec::new();
    while let Ok(lease) = home
        .publish_relayed(
            RelayedNexusTask {
                namespace_id: DEFAULT_NAMESPACE_ID,
                task_queue: TaskQueueName("without workers".into()),
                request: Default::default(),
                remaining: LONGEST_WAIT,
                counted_as: None,
            },
            "waiter".into(),
        )
        .await
    {
        others.push(lease);
    }
    assert!(!six_windows_pause(&fleet, Some("resource exhausted")).await);
    drop(others);
    let task = fleet.nodes[HOME].poll(&fleet.queue, SOON).await;
    assert!(task.is_some());
}

#[tokio::test(start_paused = true)]
async fn six_windows_with_a_home_of_an_earlier_release_pause_no_endpoint() {
    let fleet = Fleet::of([Release::Current, Release::Earlier, Release::Current]).await;
    assert!(!six_windows_pause(&fleet, None).await);
    fleet.move_queue(HOME, OTHER).await;
    let task = fleet.nodes[OTHER].poll(&fleet.queue, SOON).await;
    assert!(task.is_some());
}

// After a pause one call tries the endpoint out. If the queue has no home just then, the
// trial isn't lost, and no second pause begins.
#[tokio::test(start_paused = true)]
async fn a_trial_without_a_home_is_followed_by_the_next_one() {
    let fleet = Fleet::new().await;
    assert!(six_windows_pause(&fleet, Some("upstream timeout")).await);
    fleet.leave_queue(HOME).await;
    pass(Duration::from_secs(60) + TIME_TO_ANSWER).await;
    fleet.take_queue(OTHER).await;
    fleet.tell_routes();
    let task = fleet.nodes[OTHER].poll(&fleet.queue, SOON).await;
    assert!(task.is_some());
}

// The worker's answer succeeds and changes nothing
// (`tests/nexus_workflow_test.go:1457-1474 @ v1.32.0`).
#[tokio::test(start_paused = true)]
async fn a_worker_may_answer_after_the_operation_has_ended() {
    let fleet = Fleet::new().await;
    let run = fleet.schedule().await;
    let task = fleet.nodes[HOME].poll(&fleet.queue, SOON).await.unwrap();
    fleet.terminate(run).await;
    pass(Duration::from_secs(4)).await;
    let before = fleet.history(run).await;
    assert!(matches!(
        before.last().unwrap().kind,
        HistoryEventKind::WorkflowExecutionTerminated { .. }
    ));
    fleet.nodes[HOME]
        .answer(task.task_token, done(payload("late")))
        .await
        .unwrap();
    pass(TIME_TO_ANSWER * 2).await;
    assert_eq!(fleet.history(run).await, before);
    for node in &fleet.nodes {
        let left = node.runtime.nexus_task_broker().route_counts().await;
        assert_eq!(left, (0, 0));
    }
}

// The next operation starts as soon as a worker has answered one of the first hundred, and
// its wait is no attempt (`common/dynamicconfig/constants.go:2363-2372 @ v1.32.0`).
#[tokio::test(start_paused = true)]
async fn an_endpoint_has_a_hundred_open_calls_at_most() {
    let fleet = Fleet::new().await;
    let runs = fleet.schedule_in_runs(103).await;
    let home = &fleet.nodes[HOME];
    let mut taken = Vec::new();
    while let Some(task) = home.poll(&fleet.queue, Duration::from_secs(1)).await {
        taken.push(task.task_token);
    }
    assert_eq!(taken.len(), 100);
    for _ in 0..3 {
        let answered = home.answer(taken.pop().unwrap(), done(None)).await;
        answered.unwrap();
        home.poll(&fleet.queue, Duration::from_secs(2))
            .await
            .expect("the next operation has the free place");
    }
    let mut waiting = Vec::new();
    for run in runs {
        waiting.extend(fleet.operations(run).await);
    }
    assert_eq!(waiting.len(), 100);
    for operation in waiting {
        assert_eq!(operation.attempt, 0, "{operation:?}");
    }
}

#[tokio::test(start_paused = true)]
async fn a_second_answer_is_unknown_at_every_node() {
    for first in [HOME, CALLER, OTHER] {
        let fleet = Fleet::new().await;
        let asked = Kind::Start.ask(&fleet).await;
        let task = fleet.nodes[HOME].poll(&fleet.queue, SOON).await.unwrap();
        fleet.nodes[first]
            .answer(task.task_token.clone(), asked.answer())
            .await
            .unwrap();
        asked.answered(&fleet, Kind::Start).await;
        for again in &fleet.nodes {
            let status = again
                .answer(task.task_token.clone(), done(payload("again")))
                .await
                .unwrap_err();
            assert_eq!(status.code(), Code::NotFound);
        }
    }
}

// The worker sends such an answer again, and it can still count: the node that gave the
// task out takes it for as long as the time lasts.
#[tokio::test(start_paused = true)]
async fn an_answer_that_finds_no_home_may_come_again() {
    let fleet = Fleet::new().await;
    let asked = Kind::Start.ask(&fleet).await;
    let task = fleet.nodes[HOME].poll(&fleet.queue, SOON).await.unwrap();
    fleet.leave_queue(HOME).await;
    for node in [CALLER, OTHER] {
        let status = fleet.nodes[node]
            .answer(task.task_token.clone(), asked.answer())
            .await
            .unwrap_err();
        assert_eq!(
            status.code(),
            Code::Unavailable,
            "without a home, at {node}"
        );
    }
    fleet.nodes[HOME]
        .answer(task.task_token, asked.answer())
        .await
        .unwrap();
    asked.answered(&fleet, Kind::Start).await;

    let fleet = Fleet::new().await;
    fleet.schedule().await;
    let task = fleet.nodes[HOME].poll(&fleet.queue, SOON).await.unwrap();
    fleet.cut_off(HOME);
    let status = fleet.nodes[OTHER]
        .answer(task.task_token, done(None))
        .await
        .unwrap_err();
    assert_eq!(status.code(), Code::Unavailable, "with a home out of reach");
}

// Such a home gives out the tasks of its own callers only. An answer is an ordinary request
// of a worker, which that release knows too.
#[tokio::test(start_paused = true)]
async fn an_answer_goes_on_to_a_home_of_an_earlier_release() {
    for at in [CALLER, OTHER] {
        let fleet = Fleet::of([Release::Current, Release::Earlier, Release::Current]).await;
        let (http, request) = (fleet.nodes[HOME].http.clone(), http_request(&fleet.queue));
        let asked = Asked::Http(tokio::spawn(async move { http.handle(request).await }));
        let task = fleet.nodes[HOME].poll(&fleet.queue, SOON).await.unwrap();
        fleet.nodes[at]
            .answer(task.task_token, asked.answer())
            .await
            .unwrap();
        asked.answered(&fleet, Kind::Http).await;
    }
}

// The home judges a worker by the worker's own credential, whichever node passes the
// answer on. A refused answer leaves the task to the worker that has it.
#[tokio::test(start_paused = true)]
async fn a_worker_of_another_build_is_refused_at_every_node() {
    for at in [HOME, CALLER, OTHER] {
        let fleet = Fleet::new().await;
        fleet.deploy("b2").await;
        let asked = Kind::Start.ask(&fleet).await;
        let task = fleet.nodes[HOME]
            .poll_of(Some("b2"), &fleet.queue, SOON)
            .await
            .unwrap();
        let answer =
            |build| fleet.nodes[at].answer_of(Some(build), task.task_token.clone(), asked.answer());
        let status = answer("b1").await.unwrap_err();
        assert_eq!(status.code(), Code::PermissionDenied, "at {at}");
        answer("b2").await.unwrap();
        asked.answered(&fleet, Kind::Start).await;
    }
}

// The node with the run reports a waiting operation under the run's version, and not at all
// for a run without one. The workers that the task waits for can have another version, and
// only their queue's home knows which.
#[tokio::test(start_paused = true)]
async fn a_waiting_task_counts_once_for_its_workers() {
    for (kind, caller) in [
        (Kind::Start, None),
        (Kind::Start, Some("b1")),
        (Kind::Start, Some("b2")),
        (Kind::Cancel, None),
        (Kind::Cancel, Some("b1")),
        (Kind::Cancel, Some("b2")),
        (Kind::Http, None),
        (Kind::Compute, None),
    ] {
        let mut fleet = Fleet::new().await;
        fleet.caller_build = caller;
        let _asked = kind.ask(&fleet).await;
        pass(Duration::from_secs(1)).await;
        // The task waits already, and is for the workers of this version from now on.
        fleet.deploy("b2").await;
        pass(Duration::from_secs(1)).await;
        assert_eq!(fleet.demand("b2").await, 1, "{kind:?} of {caller:?}");
    }
}

// The time runs from the moment at which the caller's node began to look for a worker,
// also when the task had to be sent again (`service/matching/matching_engine.go:2781-2790
// @ v1.32.0`).
#[tokio::test(start_paused = true)]
async fn a_worker_sees_what_is_left_of_the_time() {
    let milliseconds = |text: &str| text.strip_suffix("ms").unwrap().parse::<u64>().unwrap();
    for moves in [false, true] {
        let fleet = Fleet::new().await;
        let compute = Kind::Compute.ask(&fleet).await;
        let http = fleet.nodes[CALLER].http.clone();
        let mut request = http_request(&fleet.queue);
        for (name, value) in [("operation-timeout", "50s"), ("request-timeout", "40s")] {
            request.headers.push((name.into(), value.into()));
        }
        let http = tokio::spawn(async move { http.handle(request).await });
        pass(Duration::from_secs(21)).await;
        let mut at = HOME;
        if moves {
            fleet.move_queue(HOME, OTHER).await;
            at = OTHER;
        }
        for _ in 0..2 {
            let task = fleet.nodes[at].poll(&fleet.queue, SOON).await.unwrap();
            let header = task.request.unwrap().header;
            let left = &header["request-timeout"];
            assert_eq!(left, &header["Request-Timeout"]);
            match header.get("operation-timeout") {
                // The caller's own node keeps a second of the forty for the way back.
                Some(operation) => {
                    let left = left.strip_suffix('s').unwrap().parse::<f64>().unwrap();
                    assert!(
                        (15.0..=19.0).contains(&left),
                        "{left} seconds of the request"
                    );
                    let operation = milliseconds(operation);
                    assert!((26_000..=30_000).contains(&operation), "{operation} ms");
                }
                // Two minutes less twenty-one seconds.
                None => assert!(left.starts_with("1m3"), "{left} of the attempt"),
            }
        }
        drop((compute, http));
    }
}

/// Run `test` on a clock of its own that stands still while there is something to do.
fn on_paused_time<T>(test: impl Future<Output = T>) -> T {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .start_paused(true)
        .build()
        .unwrap()
        .block_on(test)
}

#[derive(Clone, Copy, Debug)]
enum Step {
    /// The queue moves to this node, or stays if it is there.
    Move(usize),
    /// A worker looks for a task at the queue's home.
    Poll,
    /// The connections to every node break, and new ones can be made.
    Break,
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(48))]

    // Feature: v132-nexus, Property 18: One worker gets a Nexus task
    #[test]
    fn one_worker_gets_a_task(
        steps in prop::collection::vec(
            prop_oneof![
                3 => (0usize..3).prop_map(Step::Move),
                3 => Just(Step::Poll),
                1 => Just(Step::Break),
            ],
            0..8,
        ),
    ) {
        on_paused_time(async {
            let fleet = Fleet::new().await;
            let asked = Kind::Start.ask(&fleet).await;
            let (mut home, mut breaks) = (HOME, 0);
            let mut taken = Vec::new();
            for step in steps {
                match step {
                    Step::Move(to) if to == home => {}
                    Step::Move(to) => {
                        fleet.move_queue(home, to).await;
                        home = to;
                    }
                    Step::Poll => {
                        let poll = fleet.nodes[home].poll(&fleet.queue, Duration::from_secs(1));
                        taken.extend(poll.await.map(|task| (home, task.task_token)));
                    }
                    Step::Break => {
                        for node in 0..fleet.nodes.len() {
                            fleet.break_connections(node).await;
                        }
                        breaks += 1;
                    }
                }
            }
            prop_assert!(taken.len() <= 1 + breaks, "{} workers have it", taken.len());
            if taken.is_empty() {
                let task = fleet.nodes[home].poll(&fleet.queue, SOON).await;
                prop_assert!(task.is_some(), "the worker at the home gets it");
                taken.extend(task.map(|task| (home, task.task_token)));
            }
            if breaks == 0 {
                let (at, token) = taken.remove(0);
                fleet.nodes[at].answer(token, asked.answer()).await.unwrap();
                asked.answered(&fleet, Kind::Start).await;
            }
            Ok(())
        })?;
    }

    // Feature: v132-nexus, Property 20: An answer counts once, on whichever node it arrives
    #[test]
    fn an_answer_counts_once(
        // Where each copy arrives, and whether a worker of the task's build sends it.
        copies in prop::collection::vec((0usize..3, any::<bool>()), 1..7),
    ) {
        on_paused_time(async {
            let fleet = Fleet::new().await;
            fleet.deploy("b2").await;
            let run = fleet.schedule().await;
            let token = fleet.nodes[HOME]
                .poll_of(Some("b2"), &fleet.queue, SOON)
                .await
                .unwrap()
                .task_token;
            let mut counts = None;
            for (number, (at, own)) in copies.into_iter().enumerate() {
                let text = number.to_string();
                // The task's own worker is told of its second answer by the node's record
                // of the task, so these copies come without such a credential.
                let status = fleet.nodes[at]
                    .answer_of((!own).then_some("b1"), token.clone(), done(payload(&text)))
                    .await
                    .map_err(|status| status.code());
                let expected = match (own, &counts) {
                    (false, _) => Err(Code::PermissionDenied),
                    (true, Some(_)) => Err(Code::NotFound),
                    (true, None) => {
                        counts = Some(text.into_bytes());
                        Ok(())
                    }
                };
                prop_assert_eq!(status, expected, "copy {} at {}", number, at);
            }
            pass(Duration::from_secs(1)).await;
            let results: Vec<_> = fleet
                .history(run)
                .await
                .into_iter()
                .filter_map(|event| match event.kind {
                    HistoryEventKind::NexusOperationCompleted { result, .. } => {
                        Some(result.0[0].data.clone())
                    }
                    _ => None,
                })
                .collect();
            prop_assert_eq!(results, Vec::from_iter(counts));
            Ok(())
        })?;
    }
}

// The cancellation has its own attempts, which a move of the queue doesn't use up either.
#[tokio::test(start_paused = true)]
async fn a_cancellation_follows_its_queue() {
    let fleet = Fleet::new().await;
    let Asked::Run(run) = Kind::Cancel.ask(&fleet).await else {
        unreachable!("a run cancels its operation");
    };
    pass(Duration::from_secs(1)).await;
    fleet.move_queue(HOME, OTHER).await;
    let task = fleet.nodes[OTHER].poll(&fleet.queue, SOON).await.unwrap();
    fleet.nodes[OTHER]
        .answer(task.task_token, canceling())
        .await
        .unwrap();
    let cancellation = eventually("the end of the cancellation", async || {
        fleet
            .operation(run)
            .await?
            .cancellation
            .filter(|it| it.state == NexusOperationCancellationState::Succeeded)
    })
    .await;
    assert_eq!(cancellation.attempt, 1);
}
