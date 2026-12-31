//! What a workflow calls over Nexus.

use std::{
    collections::{BTreeMap, VecDeque},
    sync::Mutex,
};

use async_trait::async_trait;
use tokeira_kernel::{
    CommandAnnotations, HistoryEventKind, Link, LinkWorkflowEventReference,
    NexusCancellationAttemptOutcome, NexusCompletionOutcome, NexusOperationCancellationState,
    NexusResolution, PendingNexusOperation,
};
use tokeira_proto::{
    conversions::common::payload_to_failure,
    failure::{Failure, failure::FailureInfo},
};
use tokeira_runtime::{
    InvalidNexusCompletion, KeyValue, NexusCancelResult, NexusCompletionToken,
    NexusEndpointRegistry, NexusHttpClient, NexusHttpFailureBody, NexusRequestOptions,
    NexusStartCallback, NexusStartResult, NexusTask, NexusTaskBroker, NexusTaskRequest,
    NexusWorkflowAttempt, SYSTEM_CALLBACK_URL, admit_nexus_completion_failure,
    nexus::MAX_CONVERSION_FAILURES,
};
use tokeira_storage::{InMemoryStore, NexusEndpointSpec, NexusEndpointSpecTarget};
use tokeira_types::{Payload, Payloads, Uuid};
use tokio::sync::watch;

use super::{callbacks::Named, updates::asks_to_try_again, *};
use crate::testing::workflows::{complete_workflow, schedule_activity};

/// The endpoint whose calls go to workers, and their queue.
const WORKERS: &str = "workers";
const NEXUS_QUEUE: &str = "fastpath-nexus-queue";
/// The endpoint outside.
const OUTSIDE: &str = "outside";
const ADDRESS: &str = "http://handler.test/nexus";
/// The handler's name for a started operation.
const OPERATION_TOKEN: &str = "operation-token";
/// Longer than anything here lasts, but for an operation that nobody can record.
const A_WHILE: Duration = Duration::from_secs(60);

/// A handler outside. It gives the answers that it has been told, one after the other, and the last
/// one again and again.
struct Handler {
    answers: Mutex<VecDeque<NexusStartResult>>,
    /// It answers only while this is true.
    awake: watch::Sender<bool>,
    calls: Mutex<Vec<StartCall>>,
}

/// A call as the handler has got it.
#[derive(Clone, Debug)]
struct StartCall {
    address: String,
    request_id: String,
    callback: Arc<NexusStartCallback>,
    options: NexusRequestOptions,
}

impl Handler {
    fn answers(answers: impl IntoIterator<Item = NexusStartResult>) -> Arc<Self> {
        Arc::new(Self {
            answers: Mutex::new(answers.into_iter().collect()),
            awake: watch::Sender::new(true),
            calls: Mutex::default(),
        })
    }

    fn calls(&self) -> Vec<StartCall> {
        self.calls.lock().unwrap().clone()
    }
}

#[async_trait]
impl NexusHttpClient for Handler {
    async fn start_operation(
        &self,
        _: &str,
        _: &str,
        _: &str,
        _: &str,
        _: &Payloads,
        _: Option<time::Duration>,
        _: &[KeyValue],
    ) -> Result<NexusStartResult> {
        unreachable!("a workflow's start has a callback")
    }

    async fn start_with_callback(
        &self,
        address: &str,
        op: &PendingNexusOperation,
        callback: &NexusStartCallback,
        options: NexusRequestOptions,
        _: &[KeyValue],
    ) -> Result<NexusStartResult> {
        self.calls.lock().unwrap().push(StartCall {
            address: address.into(),
            request_id: op.operation_id.clone(),
            callback: Arc::new(NexusStartCallback {
                url: callback.url.clone(),
                token: callback.token.clone(),
                link: callback.link.clone(),
            }),
            options,
        });
        self.awake.subscribe().wait_for(|awake| *awake).await?;
        let mut answers = self.answers.lock().unwrap();
        Ok(match answers.len() {
            1 => answers[0].clone(),
            _ => answers.pop_front().expect("the handler has an answer"),
        })
    }

    async fn cancel_operation(
        &self,
        _: &str,
        _: &str,
        _: &str,
        operation_token: &str,
        _: NexusRequestOptions,
        _: &[KeyValue],
    ) -> Result<NexusCancelResult> {
        assert_eq!(operation_token, OPERATION_TOKEN);
        Ok(NexusCancelResult::Succeeded)
    }
}

/// The two endpoints, and a handler for the one outside.
async fn endpoints(http: Arc<Handler>) -> NexusDeps {
    let endpoints = NexusEndpointRegistry::new(Arc::new(InMemoryStore::default()));
    let targets = [
        (
            WORKERS,
            NexusEndpointSpecTarget::Worker {
                namespace_name: "fast".into(),
                namespace_id: NAMESPACE_ID.0.to_string(),
                task_queue: NEXUS_QUEUE.into(),
            },
        ),
        (
            OUTSIDE,
            NexusEndpointSpecTarget::External {
                url: ADDRESS.into(),
            },
        ),
    ];
    for (name, target) in targets {
        let spec = NexusEndpointSpec {
            name: name.into(),
            description: Vec::new(),
            target,
        };
        endpoints.create(spec, 0).await.unwrap();
    }
    let mut deps = NexusDeps {
        endpoints,
        http,
        ..NexusDeps::default()
    };
    let template = "https://caller.test/{{.NamespaceName}}/callback";
    deps.completion_config.callback_url_template = Some(template.into());
    deps
}

async fn workers_only() -> NexusDeps {
    endpoints(Handler::answers([])).await
}

fn uses(deps: &NexusDeps) -> impl FnOnce(&mut FastPathConfig) + use<> {
    let deps = deps.clone();
    move |config| {
        config.nexus = deps;
        config.namespace_names = Some(Arc::new(Named));
    }
}

/// Ask for an operation at `endpoint`, which may take as long as `limit`.
pub(super) fn schedule_operation(
    endpoint: &str,
    limit: impl Into<Option<Duration>>,
) -> WorkflowCommand {
    schedule_as("operation", endpoint, limit)
}

fn schedule_as(id: &str, endpoint: &str, limit: impl Into<Option<Duration>>) -> WorkflowCommand {
    WorkflowCommand::ScheduleNexusOperation {
        operation_id: id.into(),
        endpoint: endpoint.into(),
        service: "greeter".into(),
        operation: "greet".into(),
        input: payloads("hello"),
        schedule_to_close_timeout: limit.into().map(|limit| limit.try_into().unwrap()),
        schedule_to_start_timeout: None,
        start_to_close_timeout: None,
    }
}

/// The next task for the workers of [`WORKERS`].
async fn nexus_task(tasks: &NexusTaskBroker) -> NexusTask {
    let task = tasks.poll(NAMESPACE_ID, TaskQueueName(NEXUS_QUEUE.into()), A_WHILE);
    task.await.expect("the workers have got nothing")
}

/// The workers of [`WORKERS`] wait for a while and get nothing.
async fn no_worker_is_called(deps: &NexusDeps) {
    let queue = TaskQueueName(NEXUS_QUEUE.into());
    let task = deps.tasks.poll(NAMESPACE_ID, queue, A_WHILE).await;
    assert!(task.is_none(), "{task:?}");
}

/// Once `names` can be looked up, neither the workers of [`WORKERS`], who wait for that, nor
/// `handler` get anything.
async fn nobody_is_called(deps: &NexusDeps, handler: &Handler, names: &watch::Sender<bool>) {
    let come_back = async {
        looks_for_a_name(names).await;
        names.send(true).unwrap();
    };
    tokio::join!(no_worker_is_called(deps), come_back);
    assert!(handler.calls().is_empty(), "{:?}", handler.calls());
}

/// The token of the callback that comes with a start, and what the start says of itself.
fn start_of(task: &NexusTask) -> (NexusCompletionToken, String) {
    let NexusTaskRequest::StartOperation {
        request_id,
        callback_url,
        callback_token,
        ..
    } = &task.request
    else {
        panic!("{task:?}");
    };
    assert_eq!(callback_url.as_deref(), Some(SYSTEM_CALLBACK_URL));
    let token = NexusCompletionToken::decode(callback_token.as_deref().unwrap()).unwrap();
    (token, request_id.clone())
}

fn started() -> NexusResolution {
    NexusResolution::Started {
        operation_token: OPERATION_TOKEN.into(),
        links: Vec::new(),
    }
}

/// The callback of a started operation of the workflow `workflow_id`.
fn callback_of(workflow_id: &str, outcome: NexusCompletionOutcome) -> NexusResolution {
    NexusResolution::CompletionReceived {
        namespace_id: Some(NAMESPACE_ID),
        workflow_id: Some(WorkflowId(workflow_id.into())),
        operation_token: OPERATION_TOKEN.into(),
        start_links: Vec::new(),
        start_time: None,
        outcome,
    }
}

fn succeeds() -> NexusCompletionOutcome {
    NexusCompletionOutcome::Succeeded {
        result: payloads("done"),
    }
}

impl Server {
    /// [`WORKFLOW`] has asked for these operations.
    async fn that_calls(deps: &NexusDeps, commands: Vec<WorkflowCommand>) -> Self {
        let store = InMemoryFastPathStore::default();
        let server = Self::with(store, clock(), uses(deps));
        server.begin().await;
        server.task().await;
        server.complete(commands).await;
        server
    }

    /// [`WORKFLOW`] has asked for an operation, and no name can be looked up until the sender says
    /// so.
    async fn that_calls_without_names(
        deps: &NexusDeps,
        endpoint: &str,
        limit: impl Into<Option<Duration>>,
    ) -> (Self, watch::Sender<bool>) {
        let (answers, names) = watch::channel(false);
        let server = Self::with(InMemoryFastPathStore::default(), clock(), |config| {
            uses(deps)(config);
            config.namespace_names = Some(Arc::new(SlowNames(names)));
        });
        server.begin().await;
        server.task().await;
        let asks = schedule_operation(endpoint, limit);
        server.complete(vec![asks]).await;
        (server, answers)
    }

    /// The operation that the workflow waits for.
    async fn operation(&self) -> PendingNexusOperation {
        let operations = self.run().await.pending_nexus_operations;
        operations.into_values().next().expect("no operation")
    }

    /// The events about operations.
    async fn nexus_kinds(&self) -> Vec<String> {
        let mut kinds = self.kinds().await;
        kinds.retain(|kind| kind.starts_with("NexusOperation"));
        kinds
    }

    /// Record something of the operation `op`, as the edge does. An answer to a call names the
    /// attempt that it is for.
    async fn resolve(
        &self,
        op: &PendingNexusOperation,
        attempt: Option<u32>,
        resolution: NexusResolution,
    ) -> Result<bool> {
        self.resolve_nexus_operation(
            run_key(WORKFLOW, RUN),
            op.operation_id.clone(),
            op.scheduled_event_id,
            attempt,
            resolution,
        )
        .await
    }

    /// A worker has started the operation, and it goes on by itself.
    async fn with_a_started_operation(deps: &NexusDeps) -> (Self, PendingNexusOperation) {
        let server = Self::that_calls(deps, vec![schedule_operation(WORKERS, None)]).await;
        let task = nexus_task(&deps.tasks).await;
        assert!(deps.tasks.consume(&task.token.task_id).await.is_some());
        let op = server.operation().await;
        assert!(server.resolve(&op, Some(0), started()).await.unwrap());
        let op = server.operation().await;
        (server, op)
    }

    /// The failure in the last event about an operation.
    async fn nexus_failure(&self) -> Failure {
        let run = run_key(WORKFLOW, RUN);
        let events = self.history(run, 0, usize::MAX).await.unwrap();
        let failure = events
            .iter()
            .rev()
            .find_map(|(event, _)| match &event.kind {
                HistoryEventKind::NexusOperationFailed { failure, .. }
                | HistoryEventKind::NexusOperationCanceledWithFailure { failure, .. }
                | HistoryEventKind::NexusOperationCancelRequestFailed { failure, .. } => {
                    Some(failure)
                }
                _ => None,
            });
        payload_to_failure(failure.expect("no operation has failed"))
    }
}

/// The type of a handler's failure.
fn handler_type(failure: &Failure) -> &str {
    match &failure.failure_info {
        Some(FailureInfo::NexusHandlerFailureInfo(info)) => &info.r#type,
        _ => panic!("{failure:?}"),
    }
}

const SCHEDULED: &str = "NexusOperationScheduled";
const STARTED: &str = "NexusOperationStarted";
const COMPLETED: &str = "NexusOperationCompleted";
const CANCEL_REQUESTED: &str = "NexusOperationCancelRequested";

// The endpoint was deleted after the workflow had asked for the operation. That fails it for good,
// and the workflow goes on (`components/nexusoperations/executors.go:178-190 @ v1.32.0`).
#[tokio::test(start_paused = true)]
async fn an_operation_at_an_endpoint_that_is_gone_fails() {
    let deps = NexusDeps::default();
    let server = Server::that_calls(&deps, vec![schedule_operation("gone", None)]).await;
    server.task().await;
    assert_eq!(
        server.nexus_kinds().await,
        [SCHEDULED, "NexusOperationFailed"]
    );
    let cause = server.nexus_failure().await.cause.unwrap();
    assert_eq!(handler_type(&cause), "NOT_FOUND");
}

// The call goes to the endpoint with the ID that the operation was scheduled with, also once that
// has another name (`lookupEndpoint`, `components/nexusoperations/executors.go:929-942 @ v1.32.0`).
#[tokio::test(start_paused = true)]
async fn an_endpoint_is_found_under_its_new_name() {
    let deps = workers_only().await;
    let id = deps.endpoints.resolve(WORKERS).await.unwrap().unwrap().id;
    let server = Server::with(InMemoryFastPathStore::default(), clock(), uses(&deps));
    server.begin().await;
    server.task().await;
    let commands = vec![schedule_operation("its-old-name", None)];
    let mut completion = server.completion(commands).await;
    let annotations = CommandAnnotations {
        nexus_endpoint_id: id,
        nexus_header: BTreeMap::from([("greeting".into(), "warm".into())]),
        ..CommandAnnotations::default()
    };
    completion.command_annotations.insert(0, annotations);
    server.answer(completion).await.unwrap();
    let task = nexus_task(&deps.tasks).await;
    assert_eq!(task.header["greeting"], "warm");
    let (token, _) = start_of(&task);
    assert_eq!(token.endpoint, "its-old-name");
}

// The start goes to the workers with a callback to this server. What comes back through that ends
// the operation once, and the workflow gets a task for it.
#[tokio::test(start_paused = true)]
async fn a_worker_starts_an_operation_and_its_callback_ends_it_once() {
    let deps = workers_only().await;
    let server = Server::that_calls(&deps, vec![schedule_operation(WORKERS, None)]).await;
    let task = nexus_task(&deps.tasks).await;
    let (token, request_id) = start_of(&task);
    let op = server.operation().await;
    assert_eq!(request_id, op.operation_id);
    assert_eq!(token.originator_run_key, run_key(WORKFLOW, RUN));
    assert_eq!(token.scheduled_event_id, op.scheduled_event_id);

    assert!(deps.tasks.consume(&task.token.task_id).await.is_some());
    assert!(server.resolve(&op, Some(0), started()).await.unwrap());
    assert!(!server.resolve(&op, Some(0), started()).await.unwrap());
    assert!(server.operation().await.started);
    server.task().await;
    server.complete(Vec::new()).await;

    let done = || callback_of(WORKFLOW, succeeds());
    assert!(server.resolve(&op, None, done()).await.unwrap());
    assert!(!server.resolve(&op, None, done()).await.unwrap());
    server.task().await;
    server.complete(vec![complete_workflow()]).await;
    assert!(!server.resolve(&op, None, done()).await.unwrap());
    assert_eq!(server.nexus_kinds().await, [SCHEDULED, STARTED, COMPLETED]);
}

// A callback for a run that this server doesn't know is like one that comes twice.
#[tokio::test(start_paused = true)]
async fn a_callback_for_an_unknown_run_changes_nothing() {
    let server = Server::new();
    let recorded = server.resolve_nexus_operation(
        run_key("nobody", RUN),
        "operation".into(),
        5,
        None,
        callback_of("nobody", succeeds()),
    );
    assert!(!recorded.await.unwrap());
}

// The failure of a callback reaches the workflow as the cause of one that names the operation. That
// of a canceled operation is always a canceled failure (`handleOperationError`,
// `components/nexusoperations/completion.go:46-120`, `createNexusOperationFailure`,
// `executors.go:944-960 @ v1.32.0`).
#[tokio::test(start_paused = true)]
async fn the_failure_of_a_callback_names_the_operation() {
    let failure = admit_nexus_completion_failure(br#"{"message":"boom"}"#).unwrap();
    let failed = NexusCompletionOutcome::Failed {
        failure: failure.clone(),
    };
    let canceled = NexusCompletionOutcome::Canceled { failure };
    for (outcome, is_canceled) in [(failed, false), (canceled, true)] {
        let deps = workers_only().await;
        let (server, op) = Server::with_a_started_operation(&deps).await;
        let ended = server.resolve(&op, None, callback_of(WORKFLOW, outcome));
        assert!(ended.await.unwrap());
        let failure = server.nexus_failure().await;
        let Some(FailureInfo::NexusOperationExecutionFailureInfo(info)) = &failure.failure_info
        else {
            panic!("{failure:?}");
        };
        assert_eq!(
            (&*info.endpoint, &*info.service, &*info.operation),
            (WORKERS, "greeter", "greet")
        );
        assert_eq!(info.operation_token, OPERATION_TOKEN);
        assert_eq!(info.scheduled_event_id, op.scheduled_event_id);
        let cause = failure.cause.unwrap();
        assert_eq!(cause.message, "boom");
        let says_canceled = matches!(
            cause.failure_info,
            Some(FailureInfo::CanceledFailureInfo(_))
        );
        assert_eq!(says_canceled, is_canceled);
    }
}

// A callback for another workflow is like a repeat. One with a failure that can't be read has an
// error of its own (`service/frontend/nexus_completion_http_handler.go:236-249 @ v1.32.0`).
#[tokio::test(start_paused = true)]
async fn a_callback_that_does_not_fit_changes_nothing() {
    let deps = workers_only().await;
    let (server, op) = Server::with_a_started_operation(&deps).await;
    let foreign = callback_of("another", succeeds());
    assert!(!server.resolve(&op, None, foreign).await.unwrap());
    let unreadable = NexusCompletionOutcome::Failed {
        failure: Payload {
            metadata: [("encoding".into(), b"temporal/failure+proto".to_vec())].into(),
            data: vec![0xff],
            external_payloads: Vec::new(),
        },
    };
    let error = server
        .resolve(&op, None, callback_of(WORKFLOW, unreadable))
        .await
        .unwrap_err();
    assert!(error.is::<InvalidNexusCompletion>(), "{error:?}");
    assert_eq!(server.nexus_kinds().await, [SCHEDULED, STARTED]);
}

// A worker that is asked to cancel an operation says that it will, and that is recorded
// (`executeCancelationTask`, `components/nexusoperations/executors.go:680 @ v1.32.0`).
#[tokio::test(start_paused = true)]
async fn a_cancel_reaches_the_worker() {
    let deps = workers_only().await;
    let (server, op) = Server::with_a_started_operation(&deps).await;
    server.task().await;
    let cancel = WorkflowCommand::CancelNexusOperation {
        scheduled_event_id: op.scheduled_event_id,
    };
    server.complete(vec![cancel]).await;
    let task = nexus_task(&deps.tasks).await;
    let NexusTaskRequest::CancelOperation {
        operation_token, ..
    } = &task.request
    else {
        panic!("{task:?}");
    };
    assert_eq!(operation_token, OPERATION_TOKEN);
    let requested = server.operation().await.cancellation.unwrap();
    assert!(deps.tasks.consume(&task.token.task_id).await.is_some());
    let recorded = server.record_nexus_cancellation_attempt(
        run_key(WORKFLOW, RUN),
        op.operation_id,
        op.scheduled_event_id,
        requested.requested_event_id,
        requested.attempt,
        NexusCancellationAttemptOutcome::Succeeded,
    );
    assert!(recorded.await.unwrap());
    assert_eq!(
        server.nexus_kinds().await[2..],
        [
            "NexusOperationCancelRequested",
            "NexusOperationCancelRequestCompleted"
        ]
    );
}

// A cancellation that no worker answers is tried again. If the endpoint is gone by then, the
// cancellation fails and the operation goes on
// (`components/nexusoperations/executors.go:694-709,864-871 @ v1.32.0`).
#[tokio::test(start_paused = true)]
async fn a_cancel_that_nobody_answers_is_tried_again() {
    let deps = workers_only().await;
    let (server, op) = Server::with_a_started_operation(&deps).await;
    server.task().await;
    let cancel = WorkflowCommand::CancelNexusOperation {
        scheduled_event_id: op.scheduled_event_id,
    };
    server.complete(vec![cancel]).await;
    nexus_task(&deps.tasks).await;
    let id = deps.endpoints.resolve(WORKERS).await.unwrap().unwrap().id;
    deps.endpoints.delete(&id).await.unwrap();
    time_passes(Duration::from_millis(9_100)).await;
    let cancellation = server.operation().await.cancellation.unwrap();
    assert_eq!(cancellation.attempt, 1);
    let failure = payload_to_failure(&cancellation.last_attempt_failure.unwrap());
    assert_eq!(handler_type(&failure), "UPSTREAM_TIMEOUT");

    server.task().await;
    let cancellation = server.operation().await.cancellation.unwrap();
    assert_eq!(cancellation.state, NexusOperationCancellationState::Failed);
    let failure = server.nexus_failure().await;
    assert_eq!(handler_type(&failure), "NOT_FOUND");
}

// An operation that no worker answers ends at its deadline
// (`components/nexusoperations/executors.go:271-273 @ v1.32.0`).
#[tokio::test(start_paused = true)]
async fn an_operation_without_an_answer_times_out() {
    let deps = workers_only().await;
    let limit = Duration::from_secs(3);
    let server = Server::that_calls(&deps, vec![schedule_operation(WORKERS, limit)]).await;
    nexus_task(&deps.tasks).await;
    time_passes(limit).await;
    server.task().await;
    let kinds = server.nexus_kinds().await;
    assert_eq!(kinds, [SCHEDULED, "NexusOperationTimedOut"]);
}

// Nobody is called for an operation that has less than one and a half seconds left
// (`MinRequestTimeout`, `components/nexusoperations/config.go:21-26`, `executors.go:271-276 @
// v1.32.0`).
#[tokio::test(start_paused = true)]
async fn nobody_is_called_for_an_operation_with_too_little_time() {
    let handler = Handler::answers([]);
    let deps = endpoints(handler.clone()).await;
    let limit = Duration::from_millis(1_400);
    let server = Server::that_calls(&deps, vec![schedule_operation(OUTSIDE, limit)]).await;
    let began = Instant::now();
    server.task().await;
    assert!(began.elapsed() < limit);
    let kinds = server.nexus_kinds().await;
    assert_eq!(kinds, [SCHEDULED, "NexusOperationTimedOut"]);
    assert!(handler.calls().is_empty());
}

// The name of the caller's namespace goes with a call. Looking it up can take a while, and the time
// of the operation runs meanwhile (`components/nexusoperations/executors.go:162-164,220-248 @
// v1.32.0`).
#[tokio::test(start_paused = true)]
async fn a_call_has_the_time_that_is_left_after_the_look_for_a_name() {
    let handler = Handler::answers([NexusStartResult::SyncCompleted {
        result: payloads("done"),
        links: Vec::new(),
    }]);
    let deps = endpoints(handler.clone()).await;
    let limit = Duration::from_secs(6);
    let (server, names) = Server::that_calls_without_names(&deps, OUTSIDE, limit).await;
    time_passes(Duration::from_secs(2)).await;
    names.send(true).unwrap();
    server.task().await;
    assert_eq!(server.nexus_kinds().await, [SCHEDULED, COMPLETED]);
    let calls = handler.calls();
    let [call] = &calls[..] else {
        panic!("{calls:?}")
    };
    let left = Duration::from_millis(3_900)..=Duration::from_secs(4);
    assert!(left.contains(&call.options.request), "{call:?}");
    assert_eq!(
        call.options.headers["operation-timeout"],
        format!("{}ms", call.options.request.as_millis())
    );
}

// The operation has timed out before the call could go out.
#[tokio::test(start_paused = true)]
async fn nobody_is_called_for_an_operation_that_ended_during_the_look_for_a_name() {
    for endpoint in [WORKERS, OUTSIDE] {
        let handler = Handler::answers([]);
        let deps = endpoints(handler.clone()).await;
        let limit = Duration::from_secs(2);
        let (server, names) = Server::that_calls_without_names(&deps, endpoint, limit).await;
        time_passes(Duration::from_millis(2_500)).await;
        let ended = [SCHEDULED, "NexusOperationTimedOut"];
        assert_eq!(server.nexus_kinds().await, ended);
        nobody_is_called(&deps, &handler, &names).await;
        assert_eq!(server.nexus_kinds().await, ended);
    }
}

// Another server has the store by then, and makes the call. This one was told to stop, or it only
// has no claim any more. It writes nothing, so the store doesn't tell it either.
#[tokio::test(start_paused = true)]
async fn a_server_that_was_replaced_during_the_look_for_a_name_calls_nobody() {
    for (endpoint, stops) in [
        (WORKERS, true),
        (OUTSIDE, true),
        (WORKERS, false),
        (OUTSIDE, false),
    ] {
        let handler = Handler::answers([]);
        let deps = endpoints(handler.clone()).await;
        let (server, names) = Server::that_calls_without_names(&deps, endpoint, None).await;
        time_passes(Duration::from_secs(1)).await;
        if stops {
            server.logs().shut_down().await;
        }
        server.holds.store(false, Ordering::Relaxed);
        let next = workers_only().await;
        let (_next_names, away) = watch::channel(false);
        let next = Server::with(server.store.clone(), server.clock.clone(), |config| {
            uses(&next)(config);
            config.namespace_names = Some(Arc::new(SlowNames(away)));
        });
        next.ready().await.unwrap();
        assert_eq!(server.ready().await.is_err(), stops);
        nobody_is_called(&deps, &handler, &names).await;
    }
}

// The claim runs out while memory is asked whether the run still waits. Another server can have made
// the call by then, and memory doesn't know that. So the claim is asked after the run.
#[tokio::test(start_paused = true)]
async fn a_claim_that_runs_out_during_the_look_at_the_run_stops_the_call() {
    let deps = workers_only().await;
    let server = Server::with(InMemoryFastPathStore::default(), clock(), uses(&deps));
    server.ready().await.unwrap();
    let still_waits = || {
        server.holds.store(false, Ordering::Relaxed);
        true
    };
    asks_to_try_again(server.may_call(still_waits));
    server.holds.store(true, Ordering::Relaxed);
    let request = NexusTaskRequest::CancelOperation {
        endpoint: WORKERS.into(),
        service: "greeter".into(),
        operation: "greet".into(),
        operation_id: OPERATION_TOKEN.into(),
        operation_token: OPERATION_TOKEN.into(),
    };
    let queued = deps.tasks.publish_call(
        NAMESPACE_ID,
        TaskQueueName(NEXUS_QUEUE.into()),
        run_key(WORKFLOW, RUN),
        "operation".into(),
        5,
        NexusWorkflowAttempt::default(),
        request,
        BTreeMap::new(),
        A_WHILE,
        || server.may_call(still_waits),
    );
    asks_to_try_again(queued.await);
    no_worker_is_called(&deps).await;
}

// The store was away for so long that the claim ran out. Nobody else has taken it since.
#[tokio::test(start_paused = true)]
async fn a_call_is_made_when_the_server_has_its_claim_again() {
    for endpoint in [WORKERS, OUTSIDE] {
        let handler = Handler::answers([NexusStartResult::SyncCompleted {
            result: payloads("done"),
            links: Vec::new(),
        }]);
        let deps = endpoints(handler.clone()).await;
        let (server, names) = Server::that_calls_without_names(&deps, endpoint, None).await;
        server.holds.store(false, Ordering::Relaxed);
        nobody_is_called(&deps, &handler, &names).await;
        server.holds.store(true, Ordering::Relaxed);
        let is_called = async || match endpoint {
            OUTSIDE => server.nexus_kinds().await == [SCHEDULED, COMPLETED],
            _ => {
                nexus_task(&deps.tasks).await;
                true
            }
        };
        let began = Instant::now();
        server.until("the call", is_called).await;
        assert!(began.elapsed() <= Duration::from_secs(10));
    }
}

#[tokio::test(start_paused = true)]
async fn a_call_does_not_wait_for_ever_for_the_name_of_its_namespace() {
    let deps = workers_only().await;
    let (names, lost) = watch::channel(false);
    let server = Server::with(InMemoryFastPathStore::default(), clock(), |config| {
        uses(&deps)(config);
        config.namespace_names = Some(Arc::new(LostNames(lost)));
    });
    server.begin().await;
    server.task().await;
    let asks = schedule_operation(WORKERS, None);
    server.complete(vec![asks]).await;
    time_passes(Duration::from_secs(1)).await;
    names.send(true).unwrap();
    let began = Instant::now();
    nexus_task(&deps.tasks).await;
    assert!(began.elapsed() < Duration::from_secs(3));
}

// A metric needs the name of the namespace as well. That one is known from before the call.
#[tokio::test(start_paused = true)]
async fn an_answer_is_recorded_although_no_name_can_be_looked_up() {
    let handler = Handler::answers([NexusStartResult::SyncCompleted {
        result: payloads("done"),
        links: Vec::new(),
    }]);
    handler.awake.send_replace(false);
    let deps = endpoints(handler.clone()).await;
    let (server, names) = Server::that_calls_without_names(&deps, OUTSIDE, None).await;
    names.send(true).unwrap();
    soon("the call", || handler.calls().len() == 1).await;
    names.send(false).unwrap();
    handler.awake.send_replace(true);
    server.has(run_key(WORKFLOW, RUN), COMPLETED).await;
    assert_eq!(server.nexus_kinds().await, [SCHEDULED, COMPLETED]);
}

// The workers have ten seconds less the one that matching keeps for itself. The attempt has failed
// then, whether or not one of them had the task, and an answer comes too late
// (`service/matching/matching_engine.go:2713-2717`,
// `service/frontend/nexus_handler.go:483-486 @ v1.32.0`).
#[tokio::test(start_paused = true)]
async fn a_start_that_no_worker_answers_is_made_again() {
    let deps = workers_only().await;
    let server = Server::that_calls(&deps, vec![schedule_operation(WORKERS, None)]).await;
    let began = Instant::now();
    let first = nexus_task(&deps.tasks).await;
    time_passes(Duration::from_millis(9_050)).await;
    let op = server.operation().await;
    assert_eq!(op.attempt, 1);
    let failure = payload_to_failure(&op.last_attempt_failure.unwrap());
    assert_eq!(handler_type(&failure), "UPSTREAM_TIMEOUT");
    assert!(deps.tasks.consume(&first.token.task_id).await.is_none());

    let second = nexus_task(&deps.tasks).await;
    let took = began.elapsed();
    assert!(
        (Duration::from_millis(9_800)..Duration::from_millis(10_100)).contains(&took),
        "{took:?}"
    );
    assert_eq!(start_of(&second).1, start_of(&first).1);
}

// The worker has answered, but the server couldn't record it. The call is made again, and counts
// as the same attempt.
#[tokio::test(start_paused = true)]
async fn a_worker_whose_answer_got_lost_is_asked_again() {
    let deps = workers_only().await;
    let server = Server::that_calls(&deps, vec![schedule_operation(WORKERS, None)]).await;
    let first = nexus_task(&deps.tasks).await;
    assert!(deps.tasks.consume(&first.token.task_id).await.is_some());
    let second = nexus_task(&deps.tasks).await;
    assert_eq!(start_of(&second).1, start_of(&first).1);
    let op = server.operation().await;
    assert_eq!(op.attempt, 0);
    assert!(server.resolve(&op, Some(0), started()).await.unwrap());
}

// The next server makes the calls that the last one hadn't an answer to. The last one takes its
// tasks back, so that nobody answers it any more.
#[tokio::test(start_paused = true)]
async fn a_restart_makes_an_open_call_again() {
    let (last, next) = (workers_only().await, workers_only().await);
    let server = Server::that_calls(&last, vec![schedule_operation(WORKERS, None)]).await;
    let first = nexus_task(&last.tasks).await;
    let server = server.restarted_with(uses(&next)).await;
    let second = nexus_task(&next.tasks).await;
    assert_eq!(start_of(&second), start_of(&first));
    assert!(last.tasks.consume(&first.token.task_id).await.is_none());
    let op = server.operation().await;
    assert_eq!(op.attempt, 0);
    assert!(server.resolve(&op, Some(0), started()).await.unwrap());
}

// The start has many others to see to first, and a worker completes its task before this workflow has
// its turn. The start hands out the activity that has waited for longer, and nobody else does that.
// The completion's own call is the completion's to make, and the start doesn't repeat it.
#[tokio::test(start_paused = true)]
async fn work_goes_out_once_if_a_workflow_goes_on_before_the_start_gets_to_it() {
    let deps = workers_only().await;
    let server = Server::new();
    // Sooner than the task of this one times out.
    let soon = time::Duration::seconds(8);
    server.begin_others(log_of(WORKFLOW), 200, soon).await;
    server.begin().await;
    server.task().await;
    server.complete(vec![schedule_activity()]).await;
    server.nudge("nudge").await;
    server.task().await;
    let server = server.restarted_with(uses(&deps)).await;
    let asks = schedule_operation(WORKERS, None);
    server.complete(vec![asks]).await;
    let through = server.waiting(OTHERS, TaskKind::Workflow);
    assert!(through < 200, "the start is through already");
    assert_eq!(server.waiting(QUEUE, TaskKind::Activity), 0);
    server.hands_out(OTHERS, TaskKind::Workflow, 200).await;
    turns().await;
    assert_eq!(server.waiting(QUEUE, TaskKind::Activity), 1);
    nexus_task(&deps.tasks).await;
    let queue = TaskQueueName(NEXUS_QUEUE.into());
    let second = deps.tasks.poll(NAMESPACE_ID, queue, Duration::from_secs(1));
    let second = second.await;
    assert!(second.is_none(), "{second:?}");
}

// A handler outside gets the address and the token for its callback, and the link to the event that
// has asked for the operation. An answer with the result ends the operation at once.
#[tokio::test(start_paused = true)]
async fn a_handler_outside_ends_an_operation_with_its_answer() {
    let handler = Handler::answers([NexusStartResult::SyncCompleted {
        result: payloads("done"),
        links: Vec::new(),
    }]);
    let deps = endpoints(handler.clone()).await;
    let server = Server::that_calls(&deps, vec![schedule_operation(OUTSIDE, None)]).await;
    server.task().await;
    assert_eq!(server.nexus_kinds().await, [SCHEDULED, COMPLETED]);
    let calls = handler.calls();
    let [call] = &calls[..] else {
        panic!("{calls:?}")
    };
    assert_eq!(call.address, ADDRESS);
    assert_eq!(call.request_id, "operation");
    assert_eq!(call.callback.url, "https://caller.test/fast/callback");
    assert_eq!(call.options.request, Duration::from_secs(10));
    let token = NexusCompletionToken::decode(&call.callback.token).unwrap();
    assert_eq!(token.originator_run_key, run_key(WORKFLOW, RUN));
    let Link::WorkflowEvent {
        namespace,
        workflow_id,
        run_id,
        reference: Some(LinkWorkflowEventReference::Event { event_id, .. }),
    } = &call.callback.link
    else {
        panic!("{:?}", call.callback.link);
    };
    assert_eq!((&**namespace, &**workflow_id), ("fast", WORKFLOW));
    assert_eq!(*run_id, Uuid::from_u128(RUN).to_string());
    assert_eq!(*event_id, token.scheduled_event_id);
}

// A handler that is busy is called again after a pause, also by the next server, and with the same
// request ID.
#[tokio::test(start_paused = true)]
async fn a_busy_handler_is_called_again_after_a_restart() {
    let busy = NexusStartResult::HandlerError {
        error_type: "UNAVAILABLE".into(),
        failure: None,
        retryable: true,
    };
    let handler = Handler::answers([
        busy,
        NexusStartResult::AsyncAccepted {
            operation_token: OPERATION_TOKEN.into(),
            links: Vec::new(),
        },
    ]);
    let deps = endpoints(handler.clone()).await;
    let server = Server::that_calls(&deps, vec![schedule_operation(OUTSIDE, None)]).await;
    let pauses = async || server.operation().await.next_attempt_at.is_some();
    server.until("the pause before the next call", pauses).await;
    let server = server.restarted_with(uses(&deps)).await;
    assert_eq!(handler.calls().len(), 1);
    server.task().await;
    assert_eq!(server.nexus_kinds().await, [SCHEDULED, STARTED]);
    let calls = handler.calls();
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[0].request_id, calls[1].request_id);
}

// The store goes away while the handler has two calls. Both answers wait for it, although it refuses
// the second change in the meantime, and nobody is called twice.
#[tokio::test(start_paused = true)]
async fn an_outage_makes_no_call_twice() {
    let handler = Handler::answers([NexusStartResult::SyncCompleted {
        result: payloads("done"),
        links: Vec::new(),
    }]);
    handler.awake.send_replace(false);
    let deps = endpoints(handler.clone()).await;
    let operations = ["first", "second"].map(|id| schedule_as(id, OUTSIDE, None));
    let server = Server::that_calls(&deps, operations.into()).await;
    turns().await;
    assert_eq!(handler.calls().len(), 2);
    server.down.store(true, Ordering::Relaxed);
    handler.awake.send_replace(true);
    time_passes(Duration::from_secs(30)).await;
    server.down.store(false, Ordering::Relaxed);
    let done = [SCHEDULED, SCHEDULED, COMPLETED, COMPLETED];
    let are_there = async || server.nexus_kinds().await == done;
    server.until("the result of both", are_there).await;
    nothing_follows().await;
    assert_eq!(handler.calls().len(), 2);
}

// A handler whose answers can't be written to history is called 70 times. After that nobody is
// called any more, also not by the next server. The operation waits for its callback
// (`service/history/queues/executable.go:574-581,613-623 @ v1.32.0`).
#[tokio::test(start_paused = true)]
async fn a_handler_whose_answers_cannot_be_written_is_left_alone() {
    let mut failure = NexusHttpFailureBody::default();
    let kind = "temporal.api.failure.v1.Failure";
    failure.metadata = Some([("type".to_owned(), kind.to_owned())].into());
    let handler = Handler::answers([NexusStartResult::SyncFailed { failure }]);
    let deps = endpoints(handler.clone()).await;
    let server = Server::that_calls(&deps, vec![schedule_operation(OUTSIDE, None)]).await;
    let calls = || u32::try_from(handler.calls().len()).unwrap();
    let hours = Duration::from_secs(4 * 3_600);
    time_passes(hours).await;
    assert_eq!(calls(), MAX_CONVERSION_FAILURES);
    let op = server.operation().await;
    assert!(op.delivery_stopped);
    assert_eq!(op.attempt, 0);

    let server = server.restarted_with(uses(&deps)).await;
    time_passes(hours).await;
    assert_eq!(calls(), MAX_CONVERSION_FAILURES);
    let done = callback_of(WORKFLOW, succeeds());
    assert!(server.resolve(&op, None, done).await.unwrap());
    server.task().await;
    assert_eq!(server.nexus_kinds().await, [SCHEDULED, STARTED, COMPLETED]);
}

// The completion that asks for an operation ends the workflow as well. Nobody is called then, and
// nothing is left to do (`components/nexusoperations/tasks.go:98-100,179-181 @ v1.32.0`).
#[tokio::test(start_paused = true)]
async fn an_operation_that_its_own_completion_gives_up_calls_nobody() {
    let scheduled_event_id = 5;
    let schedule = || schedule_operation(WORKERS, Duration::from_secs(5));
    let cancel = WorkflowCommand::CancelNexusOperation { scheduled_event_id };
    let mut events = vec![SCHEDULED];
    for commands in [
        vec![schedule(), complete_workflow()],
        vec![schedule(), cancel, complete_workflow()],
    ] {
        let deps = workers_only().await;
        let server = Server::that_calls(&deps, commands).await;
        let ends = [&events[..], &["WorkflowExecutionCompleted"]].concat();
        server.ends_with(run_key(WORKFLOW, RUN), &ends).await;
        no_worker_is_called(&deps).await;
        let _server = server.restarted_with(uses(&deps)).await;
        no_worker_is_called(&deps).await;
        events.push(CANCEL_REQUESTED);
    }
}

// The same for an operation that has started, whose cancellation would be a call at once
// (`components/nexusoperations/workflow/commands.go:220-239,299-323`,
// `components/nexusoperations/tasks.go:98-103,179-183 @ v1.32.0`).
#[tokio::test(start_paused = true)]
async fn a_cancellation_that_its_own_completion_gives_up_calls_nobody() {
    let deps = workers_only().await;
    let (server, op) = Server::with_a_started_operation(&deps).await;
    server.task().await;
    let scheduled_event_id = op.scheduled_event_id;
    let cancel = WorkflowCommand::CancelNexusOperation { scheduled_event_id };
    let ended = server.try_complete(vec![cancel, complete_workflow()]).await;
    assert_eq!(ended.unwrap().state.status, ExecutionStatus::Completed);
    let ends = [CANCEL_REQUESTED, "WorkflowExecutionCompleted"];
    server.ends_with(run_key(WORKFLOW, RUN), &ends).await;
    no_worker_is_called(&deps).await;
    let _server = server.restarted_with(uses(&deps)).await;
    no_worker_is_called(&deps).await;
}
