//! Completion callbacks: who hears of the end of a workflow.

use std::{collections::VecDeque, sync::Mutex};

use async_trait::async_trait;
use tokeira_kernel::{
    CallbackState, CompletionCallback, HistoryEventKind, Link, LinkWorkflowEventReference,
    OnConflictOptions, WorkflowIdConflictPolicy, WorkflowTaskFailedCause,
};
use tokeira_proto::{conversions::common::payload_to_failure, enums::EventType};
use tokeira_runtime::{
    CompletionDeliveryOutcome, NexusCompletion, NexusCompletionClient,
    UpdateCallbacksWithoutRequestId, UpdateWaitPolicy, WorkflowTaskHeartbeatTimedOut,
    chasm::RebuildStats,
};
use tokeira_storage::fast_path::Place;
use tokeira_types::Uuid;

use super::{
    super::{callbacks::Delivery, debts::Work as _},
    stored::OVERDUE,
    *,
};
use crate::{
    callback::delivery_key,
    record::ROOT,
    testing::workflows::{
        NEXT, attempts, callback, complete_workflow, continue_as_new, fail_workflow, start_request,
    },
};

const URL: &str = "http://caller.test/callback";

/// A receiver of callbacks. It gives the answers that it has been told, and takes everything once
/// there are no more.
#[derive(Default)]
struct Receiver {
    answers: Mutex<VecDeque<CompletionDeliveryOutcome>>,
    /// The addresses that never answer.
    silent: Vec<&'static str>,
    heard: Mutex<Vec<(String, NexusCompletion, Vec<Link>)>>,
}

#[async_trait]
impl NexusCompletionClient for Receiver {
    async fn complete_operation(
        &self,
        url: &str,
        _token: &str,
        _operation_token: &str,
        completion: NexusCompletion,
        links: &[Link],
    ) -> Result<CompletionDeliveryOutcome> {
        let heard = (url.to_owned(), completion, links.to_vec());
        self.heard.lock().unwrap().push(heard);
        if self.silent.contains(&url) {
            std::future::pending::<()>().await;
        }
        let answer = self.answers.lock().unwrap().pop_front();
        Ok(answer.unwrap_or(CompletionDeliveryOutcome::Delivered))
    }
}

/// The one namespace has a name.
pub(super) struct Named;

#[async_trait]
impl NexusNamespaceResolver for Named {
    async fn name_for_id(&self, _: NamespaceId) -> Result<Option<String>> {
        Ok(Some("fast".into()))
    }
}

impl Receiver {
    fn answers(answers: impl IntoIterator<Item = CompletionDeliveryOutcome>) -> Arc<Self> {
        Arc::new(Self {
            answers: Mutex::new(answers.into_iter().collect()),
            ..Self::default()
        })
    }

    fn silent_at(url: &'static str) -> Arc<Self> {
        Arc::new(Self {
            silent: vec![url],
            ..Self::default()
        })
    }

    /// Have a server send its callbacks here.
    fn hears(self: &Arc<Self>) -> impl FnOnce(&mut FastPathConfig) + use<> {
        let receiver = self.clone();
        move |config| {
            config.nexus.completions = receiver;
            config.namespace_names = Some(Arc::new(Named));
        }
    }

    /// The addresses at which it has heard something, in that order.
    fn urls(&self) -> Vec<String> {
        let heard = self.heard.lock().unwrap();
        heard.iter().map(|(url, ..)| url.clone()).collect()
    }

    /// What it has heard, and the links that came with it.
    fn last(&self) -> (NexusCompletion, Vec<Link>) {
        let heard = self.heard.lock().unwrap();
        let (_, completion, links) = heard.last().unwrap().clone();
        (completion, links)
    }
}

fn busy() -> CompletionDeliveryOutcome {
    CompletionDeliveryOutcome::RetryableError {
        detail: "busy".into(),
    }
}

/// The link to event `event_id` of [`WORKFLOW`].
fn link(reference: LinkWorkflowEventReference) -> Link {
    Link::WorkflowEvent {
        namespace: "fast".into(),
        workflow_id: WORKFLOW.into(),
        run_id: Uuid::from_u128(RUN).to_string(),
        reference: Some(reference),
    }
}

impl Server {
    fn told(receiver: &Arc<Receiver>) -> Self {
        let store = InMemoryFastPathStore::default();
        Self::with(store, clock(), receiver.hears())
    }

    /// [`WORKFLOW`] has these callbacks, and a worker has its first task.
    async fn begins_with(&self, urls: &[&str]) {
        let start = StartRequest {
            completion_callbacks: urls.iter().map(|url| callback(url)).collect(),
            ..self.start_request()
        };
        self.send(start).await.unwrap();
        self.task().await;
    }

    /// A request for the update `u1` that brings a callback of its own.
    fn brings_a_callback(&self, request_id: &str) -> UpdateCall {
        let mut call = self.update_call("u1");
        call.policy = UpdateWaitPolicy::Admitted;
        call.request = request(request_id, self.now());
        call.update.request_id = request_id.into();
        // The run keeps them as they came, and nobody reads them here.
        call.update.completion_callbacks = vec![b"a callback".to_vec()];
        call
    }

    /// The requests whose callbacks are in the history, apart from that of the first one for an
    /// update.
    async fn attached(&self) -> Vec<String> {
        let history = self.history(run_key(WORKFLOW, RUN), 0, usize::MAX).await;
        let requests = history.unwrap().into_iter();
        let requests = requests.filter_map(|(event, _)| match event.kind {
            HistoryEventKind::WorkflowUpdateCallbacksAttached {
                workflow_update_options,
            } => Some(workflow_update_options[0].attached_request_id.clone()),
            _ => None,
        });
        requests.collect()
    }

    /// The callbacks of [`WORKFLOW`], once everything has gone as far as it can now.
    async fn callbacks(&self) -> Vec<CompletionCallback> {
        turns().await;
        self.run().await.completion_callbacks
    }

    /// How far each of them is, and after how many attempts.
    async fn progress(&self) -> Vec<(CallbackState, u32)> {
        let callbacks = self.callbacks().await.into_iter();
        callbacks.map(|it| (it.state, it.attempt)).collect()
    }

    /// Wait until they are so far.
    async fn gets_to(&self, progress: &[(CallbackState, u32)]) {
        let is_there = async || self.progress().await == progress;
        self.until("the record of a callback", is_there).await;
    }
}

// `chasm/lib/callback/invocable_outbound.go` and `GetNexusCompletion`,
// `mutable_state_impl.go:881-912 @ v1.32.0`.
#[tokio::test(start_paused = true)]
async fn a_callback_hears_the_result_and_which_workflow_it_was() {
    let receiver = Receiver::answers([]);
    let server = Server::told(&receiver);
    server.begins_with(&[URL]).await;
    assert_eq!(server.progress().await, [(CallbackState::Standby, 0)]);
    assert!(receiver.urls().is_empty());
    server.complete(vec![complete_workflow()]).await;
    assert_eq!(server.progress().await, [(CallbackState::Succeeded, 1)]);
    assert_eq!(receiver.urls(), [URL]);
    let started = link(LinkWorkflowEventReference::Event {
        event_id: 1,
        event_type: EventType::WorkflowExecutionStarted as i32,
    });
    assert_eq!(
        receiver.last(),
        (
            NexusCompletion::Succeeded(payloads("result")),
            vec![started]
        )
    );
    // The first attempt costs no more than one append beside the close.
    let calls = server.calls.load(Ordering::Relaxed);
    time_passes(Duration::from_secs(86_400)).await;
    assert_eq!(server.calls.load(Ordering::Relaxed), calls);
}

// `TransitionAttemptFailed`, `chasm/lib/callback/statemachine.go:60-89 @ v1.32.0`.
#[tokio::test(start_paused = true)]
async fn a_callback_that_is_busy_is_tried_again_after_a_pause() {
    let receiver = Receiver::answers([busy(), busy()]);
    let server = Server::told(&receiver);
    server.begins_with(&[URL]).await;
    server.complete(vec![complete_workflow()]).await;
    let mut waited = Vec::new();
    for attempt in [1, 2] {
        let callbacks = server.callbacks().await;
        assert_eq!(callbacks[0].state, CallbackState::BackingOff);
        assert_eq!(callbacks[0].attempt, attempt);
        let failure = callbacks[0].last_attempt_failure.as_ref().unwrap();
        assert_eq!(payload_to_failure(failure).message, "busy");
        let due = callbacks[0].next_attempt_at.unwrap() - server.now();
        waited.push(due);
        let due = Duration::try_from(due).unwrap();
        time_passes(due - Duration::from_millis(1)).await;
        assert_eq!(receiver.urls().len(), attempt as usize);
        time_passes(Duration::from_millis(2)).await;
        assert_eq!(receiver.urls().len(), attempt as usize + 1);
    }
    assert!(waited[0] < waited[1], "{waited:?}");
    assert_eq!(server.progress().await, [(CallbackState::Succeeded, 3)]);
    assert!(server.callbacks().await[0].last_attempt_failure.is_none());
}

#[tokio::test(start_paused = true)]
async fn a_callback_does_not_wait_for_ever_for_the_name_of_its_namespace() {
    let receiver = Receiver::answers([]);
    let (is_back, names) = watch::channel(false);
    let store = InMemoryFastPathStore::default();
    let server = Server::with(store, clock(), |config| {
        receiver.hears()(config);
        config.namespace_names = Some(Arc::new(LostNames(names)));
    });
    server.begins_with(&[URL]).await;
    server.complete(vec![complete_workflow()]).await;
    time_passes(Duration::from_secs(1)).await;
    is_back.send(true).unwrap();
    server.gets_to(&[(CallbackState::Succeeded, 1)]).await;
    nothing_follows().await;
    assert_eq!(receiver.urls(), [URL]);
}

/// A registry of namespaces that gives its first answer only once it is told to, and all others at
/// once.
struct FirstIsSlow(AtomicBool, SlowNames);

#[async_trait]
impl NexusNamespaceResolver for FirstIsSlow {
    async fn name_for_id(&self, id: NamespaceId) -> Result<Option<String>> {
        match self.0.swap(true, Ordering::Relaxed) {
            false => self.1.name_for_id(id).await,
            true => Named.name_for_id(id).await,
        }
    }
}

impl Server {
    /// [`WORKFLOW`] has ended, and the delivery of its one callback waits for a name until the
    /// sender says that it can have it.
    async fn that_looks_for_a_name(receiver: &Arc<Receiver>) -> (Self, watch::Sender<bool>) {
        let (names, answers) = watch::channel(false);
        let store = InMemoryFastPathStore::default();
        let server = Self::with(store, clock(), |config| {
            receiver.hears()(config);
            let slow = FirstIsSlow(AtomicBool::new(false), SlowNames(answers));
            config.namespace_names = Some(Arc::new(slow));
        });
        server.begins_with(&[URL]).await;
        server.complete(vec![complete_workflow()]).await;
        looks_for_a_name(&names).await;
        (server, names)
    }
}

// The claim can run out while a name is looked up, and then another server can have made the call.
#[tokio::test(start_paused = true)]
async fn a_server_without_its_claim_calls_nobody_back() {
    let receiver = Receiver::answers([]);
    let (server, names) = Server::that_looks_for_a_name(&receiver).await;
    server.holds.store(false, Ordering::Relaxed);
    names.send(true).unwrap();
    nothing_follows().await;
    assert!(receiver.urls().is_empty(), "{:?}", receiver.urls());
    // Nobody has taken the store, and the claim is there again.
    server.holds.store(true, Ordering::Relaxed);
    server.gets_to(&[(CallbackState::Succeeded, 1)]).await;
    assert_eq!(receiver.urls(), [URL]);
}

#[tokio::test(start_paused = true)]
async fn a_callback_that_was_done_during_the_look_for_a_name_is_not_made_again() {
    let receiver = Receiver::answers([]);
    let (server, names) = Server::that_looks_for_a_name(&receiver).await;
    let run_id = RunId(Uuid::from_u128(RUN));
    let source = execution_key(NAMESPACE_ID, &WorkflowId(WORKFLOW.into()), run_id);
    let mut other = Delivery::new(source, 0);
    other.attempt(&server.fast).await.unwrap();
    names.send(true).unwrap();
    nothing_follows().await;
    assert_eq!(server.progress().await, [(CallbackState::Succeeded, 1)]);
    assert_eq!(receiver.urls(), [URL]);
}

// `TransitionFailed`, `chasm/lib/callback/statemachine.go:92-111 @ v1.32.0`.
#[tokio::test(start_paused = true)]
async fn a_callback_that_refuses_is_left_alone() {
    let refuses = CompletionDeliveryOutcome::NonRetryableError {
        detail: "no such operation".into(),
    };
    let receiver = Receiver::answers([refuses]);
    let server = Server::told(&receiver);
    server.begins_with(&[URL]).await;
    server.complete(vec![complete_workflow()]).await;
    assert_eq!(server.progress().await, [(CallbackState::Failed, 1)]);
    time_passes(Duration::from_secs(86_400)).await;
    assert_eq!(receiver.urls(), [URL]);
    let server = server.restarted_with(receiver.hears()).await;
    assert_eq!(server.progress().await, [(CallbackState::Failed, 1)]);
    assert_eq!(receiver.urls(), [URL]);
}

#[tokio::test(start_paused = true)]
async fn a_callback_that_never_answers_holds_up_no_other_and_is_tried_again() {
    const SILENT: &str = "http://silent.test/callback";
    let receiver = Receiver::silent_at(SILENT);
    let server = Server::told(&receiver);
    server.begins_with(&[SILENT, URL]).await;
    server.complete(vec![complete_workflow()]).await;
    assert_eq!(
        server.progress().await,
        [(CallbackState::Scheduled, 0), (CallbackState::Succeeded, 1)]
    );
    time_passes(Duration::from_millis(10_001)).await;
    assert_eq!(
        server.progress().await,
        [
            (CallbackState::BackingOff, 1),
            (CallbackState::Succeeded, 1)
        ]
    );
    let failure = server.callbacks().await[0].last_attempt_failure.clone();
    let failure = payload_to_failure(&failure.unwrap());
    assert!(failure.message.contains("timed out"), "{failure:?}");
}

#[tokio::test(start_paused = true)]
async fn a_restart_goes_on_with_the_callbacks_where_they_were() {
    for tail in TAILS {
        callbacks_go_on(tail).await;
    }
}

async fn callbacks_go_on(tail: TailBound) {
    // One never had an answer, one waits for its next attempt, and one is done.
    const SILENT: &str = "http://silent.test/callback";
    const BUSY: &str = "http://busy.test/callback";
    let receiver = Receiver::silent_at(SILENT);
    let store = InMemoryFastPathStore::default();
    let server = Server::keeps(tail, store, clock(), receiver.hears());
    receiver.answers.lock().unwrap().push_back(busy());
    server.begins_with(&[SILENT, BUSY, URL]).await;
    server.complete(vec![complete_workflow()]).await;
    let before = server.callbacks().await;
    let states = before.iter().map(|it| it.state.clone());
    assert_eq!(
        Vec::from_iter(states),
        [
            CallbackState::Scheduled,
            CallbackState::BackingOff,
            CallbackState::Succeeded
        ]
    );

    let next = Receiver::answers([]);
    let server = server.restarted_with(next.hears()).await;
    turns().await;
    assert_eq!(next.urls(), [SILENT]);
    assert_eq!(server.callbacks().await[1..], before[1..]);
    let done = [1, 2, 1].map(|attempts| (CallbackState::Succeeded, attempts));
    server.gets_to(&done).await;
    nothing_follows().await;
    assert_eq!(next.urls(), [SILENT, BUSY]);
}

// A workflow with a callback that waits isn't finished for the store, so the next server finds it
// among the active runs and goes on with it. The delivery itself is due at its next attempt, and is
// deleted together with the workflow.
#[tokio::test(start_paused = true)]
async fn a_workflow_is_stored_as_finished_once_its_callbacks_are_done() {
    let receiver = Receiver::answers([busy()]);
    let store = InMemoryFastPathStore::default();
    let server = Server::keeps(SHORT, store, clock(), receiver.hears());
    server.begins_with(&[URL]).await;
    server.complete(vec![complete_workflow()]).await;
    server.gets_to(&[(CallbackState::BackingOff, 1)]).await;
    let run = run_key(WORKFLOW, RUN);
    let (log, delivery) = place(&delivery_key(&server.run().await)).unwrap();
    let is_there = |place: Place| matches!(place, Place::Active { .. });
    assert!(is_there(server.copied_to(delivery).await));
    server.another_begins(log).await;
    assert_eq!(server.copied_to(run).await, OVERDUE);

    server.gets_to(&[(CallbackState::Succeeded, 2)]).await;
    assert!(server.deletes_at(log, run).await.year() < 9999);
    let Place::Finished { delete_at } = server.copied_to(delivery).await else {
        panic!("nobody has anything left to do for it");
    };
    assert_eq!(delete_at.year(), 9999);
}

// The copy of a workflow goes to its right place only with a later change. Until then the store has
// its deliveries as finished, and says of the workflow that it owes something. The next server
// begins with that, and has to look the deliveries up before it calls anybody.
#[tokio::test(start_paused = true)]
async fn a_callback_that_is_done_is_not_made_again_by_the_next_server() {
    let receiver = Receiver::answers([busy()]);
    let store = InMemoryFastPathStore::default();
    let server = Server::keeps(SHORT, store, clock(), receiver.hears());
    server.begins_with(&[URL]).await;
    server.complete(vec![complete_workflow()]).await;
    server.gets_to(&[(CallbackState::Succeeded, 2)]).await;
    let before = server.callbacks().await;
    let (_, delivery) = place(&delivery_key(&server.run().await)).unwrap();
    let is_done = |place: Place| matches!(place, Place::Finished { .. });
    assert!(is_done(server.copied_to(delivery).await));
    assert_eq!(server.copied_to(run_key(WORKFLOW, RUN)).await, OVERDUE);

    let next = Receiver::answers([]);
    // With room for nothing, the log of a server that makes the call again would never rest.
    let server = Server {
        tail: LONG,
        ..server
    };
    let server = server.restarted_with(next.hears()).await;
    nothing_follows().await;
    assert!(next.urls().is_empty(), "{:?}", next.urls());
    assert_eq!(server.callbacks().await, before);
}

// A finished run has its callbacks for as long as it is in memory, and there can be many. The
// engine goes through its timers for each deadline of a running one.
#[tokio::test(start_paused = true)]
async fn a_restart_gives_the_engine_no_timer_for_a_run_that_has_finished() {
    let receiver = Receiver::answers([]);
    let server = Server::told(&receiver);
    server.begins_with(&[URL]).await;
    let (log, run) = (log_of(WORKFLOW), run_key(WORKFLOW, RUN));
    let (key, open) = {
        let table = server.logs().residents().table(log);
        let resident = table.get(run).unwrap();
        let root = resident.nodes()[ROOT].clone();
        (resident.key().unwrap().clone(), root)
    };
    server.complete(vec![complete_workflow()]).await;
    server.gets_to(&[(CallbackState::Succeeded, 1)]).await;
    let server = server.restarted_with(receiver.hears()).await;
    server.ready().await.unwrap();
    turns().await;
    let is_left = server.logs().residents().table(log).hand_out(run);
    assert_eq!(is_left, None, "the start hasn't got to it");
    // If the engine had anything of the finished run, it would refuse the timer of an older
    // version, which is the timeout of the workflow task here.
    let mut stats = RebuildStats::default();
    let (engine, now) = (&server.engine, server.engine.now());
    engine
        .rebuild_execution(&key, &open, now, &*server.dispatch, &mut stats)
        .await;
    assert_eq!(stats.timers_armed, 1);
    assert_eq!(receiver.urls(), [URL]);
}

// The start still has others to see to when the workflow closes. The close calls back itself, and the
// receiver takes its time, so that nothing yet says that it has been called.
#[tokio::test(start_paused = true)]
async fn a_callback_hears_once_of_a_close_that_comes_before_the_start_gets_to_the_workflow() {
    let receiver = Receiver::silent_at(URL);
    let server = Server::told(&receiver);
    // Some have closed, and the others end sooner than the task of this one.
    let (log, soon) = (log_of(WORKFLOW), time::Duration::seconds(8));
    for run in server.begin_others(log - 1, 200, soon).await {
        let terminate = server.terminate_request("terminate");
        server.terminate(run, terminate).await.unwrap();
    }
    server.begin_others(log, 200, soon).await;
    server.begins_with(&[URL]).await;

    let server = server.restarted_with(receiver.hears()).await;
    server.complete(vec![complete_workflow()]).await;
    let through = server.waiting(OTHERS, TaskKind::Workflow);
    assert!(through < 200, "the start is through already");
    server.hands_out(OTHERS, TaskKind::Workflow, 200).await;
    turns().await;
    assert_eq!(server.progress().await, [(CallbackState::Scheduled, 0)]);
    assert_eq!(receiver.urls(), [URL]);
}

// The receiver has heard the call, but the store refuses the record of that. By the next attempt to
// record it, another call has been made and recorded, and the one after that is due. The answer to
// the first call says nothing about that one.
#[tokio::test(start_paused = true)]
async fn an_answer_that_was_not_recorded_never_counts_for_a_later_call() {
    let receiver = Receiver::answers([busy(), busy()]);
    let (names, answers) = watch::channel(false);
    let store = InMemoryFastPathStore::default();
    let server = Server::with(store, clock(), |config| {
        receiver.hears()(config);
        config.namespace_names = Some(Arc::new(LostNames(answers)));
    });
    server.begins_with(&[URL]).await;
    // The server's own delivery asks for a name and hears nothing for a while.
    server.complete(vec![complete_workflow()]).await;
    turns().await;
    names.send(true).unwrap();
    let run_id = RunId(Uuid::from_u128(RUN));
    let source = execution_key(NAMESPACE_ID, &WorkflowId(WORKFLOW.into()), run_id);
    let mut other = Delivery::new(source, 0);
    server.refuses.store(1, Ordering::Relaxed);
    assert!(other.attempt(&server.fast).await.is_err());
    assert_eq!(receiver.urls(), [URL]);

    server.gets_to(&[(CallbackState::BackingOff, 1)]).await;
    assert_eq!(receiver.urls(), [URL, URL]);
    names.send(false).unwrap();
    let due = server.callbacks().await[0].next_attempt_at.unwrap() - server.now();
    time_passes(Duration::try_from(due).unwrap() + Duration::from_millis(1)).await;
    names.send(true).unwrap();
    other.attempt(&server.fast).await.unwrap();
    assert_eq!(server.progress().await, [(CallbackState::Succeeded, 2)]);
    assert_eq!(receiver.urls(), [URL, URL, URL]);
}

// The receiver took each call. Only the records of that are missing: one is in the append whose
// fate nobody knows, and the other is refused, as nothing gets through.
#[tokio::test(start_paused = true)]
async fn an_outage_makes_no_callback_come_twice() {
    const SECOND: &str = "http://caller.test/second";
    let receiver = Receiver::answers([]);
    let server = Server::told(&receiver);
    server.begins_with(&[URL, SECOND]).await;
    // Once the close is written nothing more is.
    server.takes_time.store(true, Ordering::Relaxed);
    server.complete(vec![complete_workflow()]).await;
    server.down.store(true, Ordering::Relaxed);
    time_passes(Duration::from_secs(120)).await;
    assert_eq!(receiver.urls(), [URL, SECOND]);
    let owed = (CallbackState::Scheduled, 0);
    assert_eq!(server.progress().await, [owed.clone(), owed]);
    server.down.store(false, Ordering::Relaxed);
    let done = (CallbackState::Succeeded, 1);
    server.gets_to(&[done.clone(), done]).await;
    nothing_follows().await;
    assert_eq!(receiver.urls(), [URL, SECOND]);
}

// The deliveries of the first run are still open when the second one closes.
#[tokio::test(start_paused = true)]
async fn each_run_of_a_workflow_id_has_its_own_callbacks() {
    let receiver = Receiver::answers([busy(), busy()]);
    let server = Server::told(&receiver);
    server.begins_with(&[URL]).await;
    server.complete(vec![complete_workflow()]).await;
    assert_eq!(server.progress().await, [(CallbackState::BackingOff, 1)]);
    let again = StartRequest {
        completion_callbacks: vec![callback(URL)],
        request: request("again", server.now()),
        ..start_request(WORKFLOW, NEXT, server.now())
    };
    server.send(again).await.unwrap();
    let next = run_key(WORKFLOW, NEXT);
    server.complete_run(next, vec![complete_workflow()]).await;
    assert_eq!(server.progress().await, [(CallbackState::BackingOff, 1)]);
    let of_next = async || server.state_of(next).await.completion_callbacks[0].clone();
    assert_eq!(of_next().await.state, CallbackState::BackingOff);
    let server = server.restarted_with(receiver.hears()).await;
    server.gets_to(&[(CallbackState::Succeeded, 2)]).await;
    let is_done = async || {
        let of_next = server.state_of(next).await.completion_callbacks[0].clone();
        (of_next.state, of_next.attempt) == (CallbackState::Succeeded, 2)
    };
    server.until("the callback of the next run", is_done).await;
    nothing_follows().await;
    assert_eq!(receiver.urls().len(), 4);
}

// Its key is no secret: whoever knows the run can work it out.
#[tokio::test(start_paused = true)]
async fn nobody_finds_the_deliveries_as_a_workflow() {
    let receiver = Receiver::answers([busy()]);
    let server = Server::told(&receiver);
    server.begins_with(&[URL]).await;
    server.complete(vec![complete_workflow()]).await;
    let key = delivery_key(&server.run().await);
    let (log, run) = place(&key).unwrap();
    let run_id = RunId(Uuid::parse_str(&key.run_id).unwrap());
    let id = WorkflowId(WORKFLOW.into());
    let look = async |server: &Server| {
        turns().await;
        assert!(server.logs.residents().table(log).get(run).is_some());
        let found = server.resolve(NAMESPACE_ID, &id, Some(run_id)).await;
        assert_eq!(found.unwrap(), None);
        assert_eq!(server.load_run(run).await.unwrap(), None);
        let error = server.history(run, 0, 1).await.unwrap_err();
        assert!(is_missing(&error), "{error:?}");
        // The last run of the workflow is still the workflow's.
        let last = server.resolve(NAMESPACE_ID, &id, None).await.unwrap();
        assert_eq!(last, Some(run_key(WORKFLOW, RUN)));
    };
    look(&server).await;
    look(&server.restarted_with(receiver.hears()).await).await;
}

// The callbacks belong to the chain, and only its last run calls them. After a time of a cron
// schedule each run has called its own, so the next one has none (`retry.go:191-197 @ v1.32.0`).
#[tokio::test(start_paused = true)]
async fn a_chain_calls_back_when_it_ends() {
    let receiver = Receiver::answers([]);
    let goes_on = async |start: StartRequest, command| {
        let server = Server::told(&receiver);
        server.send(start).await.unwrap();
        server.task().await;
        server.complete(vec![command]).await;
        turns().await;
        let id = WorkflowId(WORKFLOW.into());
        let next = server.resolve(NAMESPACE_ID, &id, None).await.unwrap();
        (server, next.unwrap())
    };
    let start = |now| StartRequest {
        completion_callbacks: vec![callback(URL)],
        ..start_request(WORKFLOW, RUN, now)
    };
    let now = OffsetDateTime::now_utc();

    let retried = StartRequest {
        retry_policy: Some(attempts(2)),
        ..start(now)
    };
    for (first, command) in [
        (retried, fail_workflow()),
        (start(now), continue_as_new(None)),
    ] {
        let (server, next) = goes_on(first, command).await;
        assert_eq!(server.progress().await, [(CallbackState::Standby, 0)]);
        assert!(receiver.urls().is_empty());
        server.complete_run(next, vec![complete_workflow()]).await;
        turns().await;
        assert_eq!(receiver.urls(), [URL]);
        assert_eq!(server.progress().await, [(CallbackState::Standby, 0)]);
        receiver.heard.lock().unwrap().clear();
    }

    let cron = StartRequest {
        client_cron_schedule: Some("@every 1s".into()),
        cron_schedule: Some("@every 1s".into()),
        ..start(now)
    };
    let (server, next) = goes_on(cron, complete_workflow()).await;
    assert_eq!(receiver.urls(), [URL]);
    assert_eq!(server.progress().await, [(CallbackState::Succeeded, 1)]);
    let next = server.state_of(next).await;
    assert!(next.completion_callbacks.is_empty());
}

// `handleUseExistingWorkflowOnConflictOptions`, `startworkflow/api.go:696-787 @ v1.32.0`.
#[tokio::test(start_paused = true)]
async fn a_start_that_uses_the_running_workflow_leaves_its_callbacks_there() {
    let receiver = Receiver::answers([]);
    let server = Server::told(&receiver);
    server.begin().await;
    server.task().await;
    server.complete(Vec::new()).await;
    let again = StartRequest {
        request: request("again", server.now()),
        conflict_policy: WorkflowIdConflictPolicy::UseExisting,
        on_conflict_options: Some(OnConflictOptions {
            attach_request_id: true,
            attach_completion_callbacks: true,
            attach_links: false,
        }),
        completion_callbacks: vec![callback(URL)],
        ..start_request(WORKFLOW, NEXT, server.now())
    };
    for _ in 0..2 {
        server.send(again.clone()).await.unwrap();
        assert_eq!(server.progress().await, [(CallbackState::Standby, 0)]);
    }
    server.nudge("wake").await;
    server.task().await;
    server.complete(vec![complete_workflow()]).await;
    assert_eq!(server.progress().await, [(CallbackState::Succeeded, 1)]);
    // The workflow has begun by another request, so the link names this one.
    let attached = link(LinkWorkflowEventReference::RequestId {
        request_id: "again".into(),
        event_type: EventType::WorkflowExecutionOptionsUpdated as i32,
    });
    assert_eq!(receiver.last().1, [attached]);
}

// `dedupLinksFromCallbacks`, `workflow_handler.go:688 @ v1.32.0`.
#[tokio::test(start_paused = true)]
async fn a_start_drops_the_links_that_its_callbacks_have() {
    let server = Server::new();
    let [shared, own] = ["shared", "own"].map(|job_id| Link::BatchJob {
        job_id: job_id.into(),
    });
    let start = StartRequest {
        completion_callbacks: vec![CompletionCallback {
            links: vec![shared.clone()],
            ..callback(URL)
        }],
        links: vec![shared, own.clone()],
        ..server.start_request()
    };
    server.send(start).await.unwrap();
    let first = server.event(run_key(WORKFLOW, RUN), 1).await.kind;
    let HistoryEventKind::WorkflowExecutionStartedV2 { links, .. } = first else {
        panic!("{first:?}");
    };
    assert_eq!(links, [own]);
}

// `update/update.go:384-447 @ v1.32.0`.
#[tokio::test(start_paused = true)]
async fn the_callbacks_of_an_update_need_a_request_id_and_count_once() {
    let server = Server::new();
    server.begin_and_wait().await;
    let run = run_key(WORKFLOW, RUN);
    let brings = |request_id: &str| server.brings_a_callback(request_id);
    let attached = async || server.attached().await;
    let nameless = async || {
        let mut call = brings("");
        call.callbacks_without_request_id = true;
        let error = server.update(run, call).await.unwrap_err();
        assert!(error.is::<UpdateCallbacksWithoutRequestId>(), "{error:?}");
    };
    nameless().await;
    assert!(server.run().await.admitted_updates.is_empty());
    server.update(run, brings("first")).await.unwrap();
    nameless().await;
    // No worker has it yet. Then v1.32.0 forgets what a repeated request brings.
    server.update(run, brings("too early")).await.unwrap();

    // Its worker has it, and has failed over it. What comes now waits for the next attempt.
    let task = task_of(server.poll_at(QUEUE, Duration::from_secs(30)).await);
    assert_eq!(server.updates_of_the_task().await, ["u1"]);
    let failed = server.fail_workflow_task(
        task.token,
        WorkflowTaskFailedCause::NonDeterminismError,
        None,
        worker(),
        request("fail", server.now()),
    );
    failed.await.unwrap();
    for _ in 0..2 {
        server.update(run, brings("waits")).await.unwrap();
    }
    assert!(attached().await.is_empty());
    server
        .poll_at(QUEUE, Duration::from_secs(30))
        .await
        .unwrap();
    assert_eq!(server.updates_of_the_task().await, ["u1"]);
    server.complete(vec![server.accept("u1").await]).await;
    assert_eq!(attached().await, ["waits"]);
    for _ in 0..2 {
        server.update(run, brings("late")).await.unwrap();
        server.update(run, brings("first")).await.unwrap();
    }
    assert_eq!(attached().await, ["waits", "late"]);
    nameless().await;
}

// One heartbeat too many starts a task as well, but its worker gets an error and hears nothing of
// that. So nobody has the update that would have gone with it, and a repeated request comes too
// early (`respondworkflowtaskcompleted/api.go:768-792`, `recordworkflowtaskstarted/api.go:452-457
// @ v1.32.0`).
#[tokio::test(start_paused = true)]
async fn an_update_goes_with_no_task_that_its_worker_does_not_hear_of() {
    let server = Server::new();
    server.begin().await;
    server.task().await;
    let began = Instant::now();
    while began.elapsed() <= Duration::from_secs(30 * 60) {
        let more = wants_the_next(server.more_time().await);
        server.answer(more).await.unwrap();
        tokio::time::advance(Duration::from_secs(5)).await;
    }
    let run = run_key(WORKFLOW, RUN);
    let first = server.brings_a_callback("first");
    server.update(run, first).await.unwrap();
    let more = wants_the_next(server.more_time().await);
    let error = server.answer(more).await.unwrap_err();
    assert!(error.is::<WorkflowTaskHeartbeatTimedOut>(), "{error:?}");
    let again = server.brings_a_callback("too early");
    server.update(run, again).await.unwrap();

    server.task_after_its_timeout().await;
    assert_eq!(server.updates_of_the_task().await, ["u1"]);
    server.complete(vec![server.accept("u1").await]).await;
    assert_eq!(server.attached().await, [""; 0]);
}
