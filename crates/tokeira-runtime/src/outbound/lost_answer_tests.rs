//! Commits that the store applies while their answer is lost. What the run waits for comes in
//! time all the same.
//!
//! Nothing helps the server here: the caller doesn't try again, no other command comes for the
//! run, and no shard changes its owner.

use std::{
    cell::{Cell, RefCell},
    collections::BTreeMap,
    future::Future,
    pin::pin,
    sync::RwLock,
};

use anyhow::{Result, anyhow};
use time::OffsetDateTime;
use tokeira_kernel::{
    CallbackSpec, CallbackState, CompletionCallback, LoadedRun, NexusOperationResolvedRequest,
    NexusResolution, StickySpec, WorkflowTaskTimeoutType,
};
use tokeira_storage::{DeleteRunRequest, WriteFence, codec::decode_workflow_state};
use tokeira_types::{ActivityTaskToken, QueueKey, TaskKind, TaskQueueName, TransitionSeq};
use tokio::{sync::Barrier, time::timeout};
use tokio_util::sync::CancellationToken;

use super::*;
use crate::{
    lost_answers::LostAnswers,
    outbound::{
        bug_condition_exploration_tests::SILENT,
        test_repository::{Unanswered, meets},
    },
    recovery::track_stored_waits,
    runtime::WorkflowActivation,
    shard::{ShardAcquisition, ShardOwner},
    wft_timeout::{WftTimeoutEntry, WftTimeoutKind},
};

/// The timeout under test. Every other one of the run is ten minutes or more.
const LIMIT: time::Duration = time::Duration::seconds(20);

/// How much later than its time a timeout may come. Some scanners look once a second.
const TOLERANCE: time::Duration = time::Duration::milliseconds(1_100);

impl Server {
    /// Send a command whose commit gets no answer.
    async fn unanswered(&self, run: RunKey, what: Unanswered, command: Command) {
        *self.repo.unanswered.lock().unwrap() = Some((run, what));
        self.runtime.submit(run, command).await.unwrap_err();
        self.has_lost_it();
    }

    /// As [`Self::unanswered`], for the answer to a workflow task.
    async fn unanswered_task(&self, run: RunKey, commands: Vec<WorkflowCommand>) {
        let answer = self.task_answer(run, commands, false).await;
        *self.repo.unanswered.lock().unwrap() = Some((run, Unanswered::Applied));
        self.completes_task(run, answer).await.unwrap_err();
        self.has_lost_it();
    }

    fn has_lost_it(&self) {
        let planned = self.repo.unanswered.lock().unwrap();
        assert!(planned.is_none(), "the call failed before its commit");
    }

    /// The store applies the commit whose connection broke before.
    async fn applies_late(&self, run: RunKey) {
        let late = self.repo.late.lock().unwrap().take().expect("a commit");
        let done = self
            .store
            .commit_transition(run, late, WriteFence::Unfenced);
        let done = done.await.unwrap();
        assert!(matches!(done, CommitResult::Applied { .. }), "{done:?}");
    }

    fn unsettled(&self, run: RunKey) -> bool {
        let owner = self.runtime.shard_ownership();
        let owner = owner.read().unwrap();
        owner.lost_answers.unsettled(run)
    }

    /// Wait until the loop has looked once more.
    async fn looks(&self) {
        let owner = self.runtime.shard_ownership();
        let looked = owner.read().unwrap().lost_answers.looked.clone();
        let looks = timeout(Duration::from_secs(60), looked.notified()).await;
        assert!(looks.is_ok(), "the loop doesn't look within a minute");
    }

    /// Wait until the loop has found the commit to `run` that got no answer.
    async fn finds(&self, run: RunKey) {
        self.looks().await;
        while self.unsettled(run) {
            self.looks().await;
        }
    }

    /// When the first event was written that `is` accepts.
    async fn written_at(
        &self,
        run: RunKey,
        is: impl Fn(&HistoryEventKind) -> bool,
    ) -> Option<OffsetDateTime> {
        let history = self.store.read_history(run, 0, 1_000).await.unwrap();
        let event = history.iter().find(|event| is(&event.kind))?;
        Some(event.happened_at)
    }

    /// Wait for an event that belongs at `due`.
    async fn comes_in_time(
        &self,
        run: RunKey,
        due: OffsetDateTime,
        is: impl Fn(&HistoryEventKind) -> bool,
    ) {
        took!("the timeout", self.written_at(run, &is).await.is_some());
        let late = self.written_at(run, &is).await.unwrap() - due;
        assert!((time::Duration::ZERO..=TOLERANCE).contains(&late), "{late}");
    }

    async fn opens_with(&self, change: impl FnOnce(&mut StartRequest)) -> StartRequest {
        let mut start = self.request("asks", 3);
        change(&mut start);
        self.submit(start.run_key, Command::Start(start.clone()))
            .await;
        start
    }

    fn signal(&self) -> Command {
        let now = self.clock.now();
        Command::Signal(SignalRequest {
            signal_name: "go".into(),
            input: Payloads::default(),
            header: None,
            links: Vec::new(),
            request: RequestContext::unattributed(now),
            now,
        })
    }

    /// The run waits, and its worker keeps it. The next workflow task goes to that worker's own
    /// queue for [`LIMIT`].
    async fn is_kept_by_its_worker(&self, run: RunKey) {
        self.starts_task(run).await;
        let mut answer = self.task_answer(run, Vec::new(), false).await;
        answer.sticky = Some(StickySpec {
            legacy_deployment: false,
            queue: TaskQueueName("its-own".into()),
            schedule_to_start_timeout: LIMIT,
        });
        self.completes_task(run, answer).await.unwrap();
    }

    /// The deadline that the server tracks for the workflow task of the run.
    fn tracked_task(&self, run: RunKey) -> Option<WftTimeoutEntry> {
        let tracked = self.runtime.wft_timeout_tracking().snapshot();
        tracked.into_iter().find(|entry| entry.run_key == run)
    }

    /// Track what `state` waits for, as the server's own loop does.
    fn track(&self, state: &WorkflowState, held: &ShardAcquisition) {
        let runtime = &self.runtime;
        track_stored_waits(
            state,
            held.shard_id,
            &runtime
                .workflow_timeout_tracking()
                .for_acquisition(held.clone()),
            &runtime.wft_timeout_tracking().for_acquisition(held.clone()),
            &runtime.activity_tracking().for_acquisition(held.clone()),
            &runtime
                .nexus_timeout_tracking()
                .for_acquisition(held.clone()),
            &runtime
                .completion_callback_tracking()
                .for_acquisition(held.clone()),
            self.clock.now(),
        );
    }

    /// Look at `run` as after a lost answer, and let `meanwhile` happen after the read and
    /// before the state is tracked.
    async fn looks_while(&self, run: RunKey, meanwhile: impl AsyncFn()) {
        let state = self.of(run).await;
        let owner = self.runtime.shard_ownership();
        let home = execution_home_bundle(
            state.namespace_id.0.as_bytes(),
            state.workflow_id.0.as_bytes(),
            SHARDS,
        );
        let held = owner.read().unwrap().acquisition(home).unwrap();
        let lost = LostAnswers::default();
        lost.note([(run, state.transition_seq)], &held);
        let read = |run| {
            let meanwhile = &meanwhile;
            async move {
                let loaded = self.store.load_run(run).await;
                meanwhile().await;
                loaded
            }
        };
        let over = CancellationToken::new();
        let looks = lost.clone().run(
            owner,
            read,
            |state, held| self.track(state, held),
            over.clone(),
        );
        let settled = async {
            took!("the look ends", !lost.unsettled(run));
            over.cancel();
        };
        tokio::join!(looks, settled);
    }
}

fn is_task_timeout(event: &HistoryEventKind) -> bool {
    matches!(event, HistoryEventKind::WorkflowTaskTimedOut { .. })
}

fn is_task_timeout_of(event: &HistoryEventKind, kind: WorkflowTaskTimeoutType) -> bool {
    matches!(event, HistoryEventKind::WorkflowTaskTimedOut { timeout_type, .. } if *timeout_type == kind)
}

fn is_run_timeout(event: &HistoryEventKind) -> bool {
    matches!(event, HistoryEventKind::WorkflowExecutionTimedOut { .. })
}

/// The worker that asked has an error, and nobody else knows of the task.
#[test]
fn a_workflow_task_whose_start_has_no_answer_is_given_out_again() {
    paused().block_on(async {
        let server = Server::start().await;
        let run = server.opens_with(|start| start.workflow_task_timeout = LIMIT);
        let run = run.await;
        let queue = QueueKey {
            namespace_id: run.namespace_id,
            task_queue: run.task_queue.clone(),
            task_kind: TaskKind::Workflow,
            deployment: None,
            build_id: None,
        };
        let asks = || {
            let worker = WorkerIdentity("worker".into());
            let queue = queue.clone();
            server
                .runtime
                .poll_workflow_activation(queue, None, worker, Duration::from_secs(30))
        };
        *server.repo.unanswered.lock().unwrap() = Some((run.run_key, Unanswered::Applied));
        assert!(asks().await.is_err());
        server.has_lost_it();
        let started = server.clock.now();
        let state = server.of(run.run_key).await;
        let task = state.pending_workflow_task.expect("a task");
        assert!(task.started_event_id.is_some());

        server
            .comes_in_time(run.run_key, started + LIMIT, is_task_timeout)
            .await;
        let Some(WorkflowActivation::WorkflowTask(again)) = asks().await.unwrap() else {
            panic!("the task isn't given out");
        };
        assert_eq!(again.token.attempt, task.attempt + 1);
    });
}

/// A task keeps its number when it starts. So the task doesn't say that the deadline which is
/// tracked by then is over, only the state does.
#[test]
fn a_start_without_an_answer_takes_the_place_of_the_deadline_of_its_schedule() {
    paused().block_on(async {
        let server = Server::start().await;
        let run = server.opens_with(|start| start.workflow_task_timeout = LIMIT);
        let run = run.await.run_key;
        server.is_kept_by_its_worker(run).await;
        server.submit(run, server.signal()).await;
        let scheduled = server.tracked_task(run).expect("the deadline is tracked");
        assert_eq!(scheduled.kind, WftTimeoutKind::ScheduleToStart);

        sleep(Duration::from_secs(5)).await;
        let started = server.clock.now();
        let start = server.task_start(run).await;
        server.unanswered(run, Unanswered::Applied, start).await;
        sleep(LOOK).await;
        let tracked = server.tracked_task(run).expect("the timeout is tracked");
        assert_eq!(tracked.kind, WftTimeoutKind::StartToClose);
        assert_eq!(tracked.logical_seq, scheduled.logical_seq);
        server
            .comes_in_time(run, started + LIMIT, is_task_timeout)
            .await;
        let of_the_start =
            |event: &_| is_task_timeout_of(event, WorkflowTaskTimeoutType::StartToClose);
        assert!(server.has(run, of_the_start).await);
    });
}

#[test]
fn a_task_for_the_workers_own_queue_moves_on_though_its_schedule_has_no_answer() {
    paused().block_on(async {
        let server = Server::start().await;
        let run = server.opens("asks", 3).await.run_key;
        server.is_kept_by_its_worker(run).await;
        let scheduled = server.clock.now();
        server
            .unanswered(run, Unanswered::Applied, server.signal())
            .await;
        let of_the_schedule =
            |event: &_| is_task_timeout_of(event, WorkflowTaskTimeoutType::ScheduleToStart);
        server
            .comes_in_time(run, scheduled + LIMIT, of_the_schedule)
            .await;
    });
}

#[test]
fn a_new_workflow_ends_in_time_though_its_start_has_no_answer() {
    let limits: [fn(&mut StartRequest); 2] = [
        |start| start.workflow_run_timeout = Some(LIMIT),
        |start| start.workflow_execution_timeout = Some(LIMIT),
    ];
    for limit in limits {
        paused().block_on(async {
            let server = Server::start().await;
            let mut start = server.request("asks", 3);
            limit(&mut start);
            let (run, began) = (start.run_key, start.now);
            let start = Command::Start(start);
            server.unanswered(run, Unanswered::Applied, start).await;
            server
                .comes_in_time(run, began + LIMIT, is_run_timeout)
                .await;
        });
    }
}

/// The end of one run and the start of the next are one commit.
#[test]
fn the_next_run_ends_in_time_though_the_commit_of_both_has_no_answer() {
    paused().block_on(async {
        let server = Server::start().await;
        let first = server.opens("asks", 3).await;
        server.starts_task(first.run_key).await;
        let mut next = continues(&first, Payloads::default());
        let WorkflowCommand::ContinueAsNew {
            workflow_run_timeout,
            ..
        } = &mut next
        else {
            unreachable!()
        };
        *workflow_run_timeout = Some(LIMIT);
        server.unanswered_task(first.run_key, vec![next]).await;
        let next = server.state(&first).await.expect("the next run");
        assert_ne!(next.run_key, first.run_key);
        let began = server.written_at(next.run_key, |_| true).await.unwrap();
        // The run's time begins after the pause between two runs that follow each other fast.
        let pause = next.workflow_start_delay.unwrap_or_default();
        server
            .comes_in_time(next.run_key, began + pause + LIMIT, is_run_timeout)
            .await;
    });
}

/// How long an activity or an operation may wait for its start, if the timeout after the start
/// is under test. What is tracked for the schedule is due long after that one.
const LONG_WAIT: time::Duration = time::Duration::minutes(10);

fn activity(run: &StartRequest, wait: time::Duration) -> WorkflowCommand {
    WorkflowCommand::ScheduleActivity {
        activity_id: "work".into(),
        activity_type: "work".into(),
        task_queue: run.task_queue.clone(),
        input: Payloads::default(),
        header: None,
        request_eager_execution: false,
        use_workflow_build_id: false,
        retry_policy: None,
        deployment: None,
        build_id: None,
        schedule_to_close_timeout: None,
        schedule_to_start_timeout: Some(wait),
        start_to_close_timeout: Some(LIMIT),
        heartbeat_timeout: None,
        priority: None,
    }
}

fn is_activity_timeout(event: &HistoryEventKind) -> bool {
    matches!(event, HistoryEventKind::ActivityTaskTimedOut { .. })
}

impl Server {
    async fn asks_for_work(&self, run: &StartRequest) -> Result<Option<ActivityTaskToken>> {
        let queue = QueueKey {
            namespace_id: run.namespace_id,
            task_queue: run.task_queue.clone(),
            task_kind: TaskKind::Activity,
            deployment: None,
            build_id: None,
        };
        let worker = WorkerIdentity("worker".into());
        let wait = Duration::from_secs(1);
        let asked = self.runtime.poll_activity_task(queue, worker, wait).await?;
        Ok(asked.map(|task| task.token))
    }

    async fn starts_work(&self, run: &StartRequest) -> ActivityTaskToken {
        self.asks_for_work(run).await.unwrap().expect("an activity")
    }

    /// The activity completes, and the commit gets no answer.
    async fn completes_unanswered(&self, token: ActivityTaskToken) {
        *self.repo.unanswered.lock().unwrap() = Some((token.run_key, Unanswered::Applied));
        let request = RequestContext::unattributed(self.clock.now());
        let result = Payloads::default();
        let done = self
            .runtime
            .complete_activity_task(token, result, None, request);
        done.await.unwrap_err();
        self.has_lost_it();
    }

    /// The workflow asks to cancel the activity that `token` names.
    async fn cancels_work(&self, token: &ActivityTaskToken) {
        let scheduled_event_id = token.schedule_event_id;
        self.submit(token.run_key, self.signal()).await;
        let cancels = WorkflowCommand::RequestCancelActivity { scheduled_event_id };
        self.does(token.run_key, vec![cancels]).await;
    }
}

#[test]
fn an_activity_times_out_though_its_schedule_has_no_answer() {
    paused().block_on(async {
        let server = Server::start().await;
        let run = server.opens("asks", 3).await;
        server.starts_task(run.run_key).await;
        let scheduled = server.clock.now();
        server
            .unanswered_task(run.run_key, vec![activity(&run, LIMIT)])
            .await;
        server
            .comes_in_time(run.run_key, scheduled + LIMIT, is_activity_timeout)
            .await;
    });
}

// The server tracks the activity as one that hasn't started.
#[test]
fn an_activity_times_out_though_its_start_has_no_answer() {
    paused().block_on(async {
        let server = Server::start().await;
        let run = server.opens("asks", 3).await;
        let work = activity(&run, LONG_WAIT);
        server.does(run.run_key, vec![work]).await;
        sleep(Duration::from_secs(5)).await;
        assert_eq!(server.runtime.activity_tracking().snapshot().len(), 1);
        *server.repo.unanswered.lock().unwrap() = Some((run.run_key, Unanswered::Applied));
        let asked = server.asks_for_work(&run).await;
        assert!(!matches!(asked, Ok(Some(_))));
        server.has_lost_it();
        let state = server.of(run.run_key).await;
        let started = state.activities["work"].started_at.expect("it has started");
        server
            .comes_in_time(run.run_key, started + LIMIT, is_activity_timeout)
            .await;
    });
}

/// The scanner has read the run while it had no activity. It goes on when the next one with
/// the ID of the first is tracked.
#[test]
fn an_activity_with_an_earlier_ones_id_times_out_though_its_schedule_has_no_answer() {
    paused().block_on(async {
        let server = Server::start().await;
        let workflow = server.opens("asks", 3).await;
        let run = workflow.run_key;
        server.does(run, vec![activity(&workflow, LONG_WAIT)]).await;
        let first = server.starts_work(&workflow).await;
        server.completes_unanswered(first).await;
        server.finds(run).await;
        let scanner = Arc::new(Barrier::new(2));
        *server.repo.held_load.lock().unwrap() = Some((run, scanner.clone()));
        meets(&scanner, "the scanner reads the run").await;

        server.starts_task(run).await;
        let due = server.clock.now() + LIMIT;
        server
            .unanswered_task(run, vec![activity(&workflow, LIMIT)])
            .await;
        server.finds(run).await;
        meets(&scanner, "the scanner goes on").await;
        server.comes_in_time(run, due, is_activity_timeout).await;
    });
}

/// The first one was to be canceled. Its entry is still there when the next one starts.
#[test]
fn an_activity_with_an_earlier_ones_id_is_not_told_to_cancel() {
    paused().block_on(async {
        let server = Server::start().await;
        let workflow = server.opens("asks", 3).await;
        let run = workflow.run_key;
        server.does(run, vec![activity(&workflow, LONG_WAIT)]).await;
        let first = server.starts_work(&workflow).await;
        server.cancels_work(&first).await;
        server.completes_unanswered(first).await;
        server.does(run, vec![activity(&workflow, LONG_WAIT)]).await;
        let next = server.starts_work(&workflow).await;
        let told = server.runtime.record_activity_heartbeat(next, None, None);
        assert!(!told.await.unwrap().cancel_requested);
    });
}

fn nexus_operation(wait: time::Duration) -> WorkflowCommand {
    WorkflowCommand::ScheduleNexusOperation {
        operation_id: "operation".into(),
        endpoint: ENDPOINT.into(),
        service: "service".into(),
        operation: SILENT.into(),
        input: Payloads::default(),
        schedule_to_close_timeout: None,
        schedule_to_start_timeout: Some(wait),
        start_to_close_timeout: Some(LIMIT),
    }
}

fn is_nexus_timeout(event: &HistoryEventKind) -> bool {
    matches!(event, HistoryEventKind::NexusOperationTimedOut { .. })
}

#[test]
fn a_nexus_operation_times_out_though_its_schedule_has_no_answer() {
    paused().block_on(async {
        let server = Server::start().await;
        // The call would be found in the end, and what comes of it would be tracked.
        server.repo.hold_discovery.store(true, Ordering::SeqCst);
        let run = server.opens("asks", 3).await.run_key;
        server.starts_task(run).await;
        let scheduled = server.clock.now();
        server
            .unanswered_task(run, vec![nexus_operation(LIMIT)])
            .await;
        server
            .comes_in_time(run, scheduled + LIMIT, is_nexus_timeout)
            .await;
    });
}

// The server tracks the operation as one that hasn't started.
#[test]
fn a_nexus_operation_times_out_though_its_start_has_no_answer() {
    paused().block_on(async {
        let server = Server::start().await;
        let run = server.opens("asks", 3).await.run_key;
        server.does(run, vec![nexus_operation(LONG_WAIT)]).await;
        sleep(Duration::from_secs(5)).await;
        assert_eq!(server.runtime.nexus_timeout_tracking().snapshot().len(), 1);
        let state = server.of(run).await;
        let started = server.clock.now();
        let start = Command::NexusOperationResolved(NexusOperationResolvedRequest {
            operation_id: "operation".into(),
            scheduled_event_id: state.pending_nexus_operations["operation"].scheduled_event_id,
            expected_attempt: None,
            resolution: NexusResolution::Started {
                operation_token: "token".into(),
                links: Vec::new(),
            },
            now: started,
        });
        server.unanswered(run, Unanswered::Applied, start).await;
        server
            .comes_in_time(run, started + LIMIT, is_nexus_timeout)
            .await;
    });
}

fn is_called_back(start: &mut StartRequest) {
    start.completion_callbacks = vec![CompletionCallback {
        spec: CallbackSpec::Nexus {
            url: "https://caller.example.test/callback".into(),
            header: BTreeMap::new(),
        },
        links: Vec::new(),
        trigger: Default::default(),
        registration_time: None,
        state: Default::default(),
        attempt: 0,
        last_attempt_failure: None,
        next_attempt_at: None,
        last_attempt_complete_time: None,
    }];
}

impl Server {
    async fn calls_back(&self, run: RunKey) {
        took!(
            "the caller hears of the end",
            self.of(run).await.completion_callbacks[0].state == CallbackState::Succeeded
        );
    }
}

#[test]
fn the_caller_hears_of_the_end_though_that_has_no_answer() {
    paused().block_on(async {
        let server = Server::start().await;
        let run = server.opens_with(is_called_back).await.run_key;
        server.starts_task(run).await;
        server.unanswered_task(run, vec![completes()]).await;
        assert!(!server.of(run).await.is_open());
        server.calls_back(run).await;
    });
}

/// The run that ends isn't the one that was reset, so its caller is told.
#[test]
fn the_caller_hears_of_the_end_by_a_reset_that_has_no_answer() {
    paused().block_on(async {
        let server = Server::start().await;
        let older = server.opens_with(is_called_back).await;
        let next = continues(&older, Payloads::default());
        server.does(older.run_key, vec![next]).await;
        let current = server.state(&older).await.expect("the next run").run_key;
        assert_ne!(current, older.run_key);
        let reply = &server.repo.lose_publication_reply;
        reply.store(true, Ordering::SeqCst);
        server.tries_reset(&older, 0).await.unwrap_err();
        assert!(!reply.load(Ordering::SeqCst));
        assert!(!server.of(current).await.is_open());
        server.calls_back(current).await;
    });
}

/// DSQL can apply a commit whose connection is gone for as long as a transaction may run.
#[test]
fn a_commit_that_is_applied_later_is_found_too() {
    // How many seconds after the commit it is applied, and when that is found at the latest.
    for (applied, found) in [(2, 3), (40, 63), (290, 303)] {
        paused().block_on(async {
            let server = Server::start().await;
            let run = server.opens_with(|start| start.workflow_task_timeout = LIMIT);
            let run = run.await.run_key;
            let started = server.clock.now();
            let start = server.task_start(run).await;
            server.unanswered(run, Unanswered::Late, start).await;
            sleep(Duration::from_secs(applied)).await;
            server.applies_late(run).await;
            took!("the timeout", server.has(run, is_task_timeout).await);
            // It counts from the start, however late the start is found.
            let due = LIMIT.max(time::Duration::seconds(found));
            let at = server.written_at(run, is_task_timeout).await.unwrap();
            assert!((LIMIT..=due + TOLERANCE).contains(&(at - started)));
            assert!(!server.unsettled(run));
        });
    }
}

/// The signal waits behind the task and has the next number, which the store never gets. The
/// task has started in what the store has.
#[test]
fn a_workflow_task_times_out_though_the_commit_after_its_start_never_comes() {
    paused().block_on(async {
        let server = Server::start().await;
        let run = server.opens_with(|start| start.workflow_task_timeout = LIMIT);
        let run = run.await.run_key;
        let started = server.clock.now();
        let start = server.task_start(run).await;
        // The first look finds nothing, so the signal's commit comes before the second one.
        *server.repo.missed_load.lock().unwrap() = Some(run);
        server.unanswered(run, Unanswered::Applied, start).await;
        server.looks().await;
        assert!(server.repo.missed_load.lock().unwrap().is_none());
        assert!(server.tracked_task(run).is_none());
        server
            .unanswered(run, Unanswered::Late, server.signal())
            .await;
        server
            .comes_in_time(run, started + LIMIT, is_task_timeout)
            .await;
    });
}

/// DSQL fails a transaction after five minutes. So the server doesn't look for ever.
#[test]
fn a_commit_that_is_never_applied_is_given_up() {
    paused().block_on(async {
        let server = Server::start().await;
        let run = server.opens("asks", 3).await.run_key;
        let start = server.task_start(run).await;
        server.unanswered(run, Unanswered::Late, start).await;
        sleep(Duration::from_secs(300)).await;
        assert!(server.unsettled(run));
        sleep(Duration::from_secs(4)).await;
        assert!(!server.unsettled(run));
        assert!(server.tracked_task(run).is_none());
        // The run goes on as if nothing had been.
        server.does(run, vec![completes()]).await;
    });
}

/// The timeout comes to the run's lane, and the lane trusts the state that it holds. If that
/// was read before the commit was applied, the task hasn't started there, and the lane refuses
/// the timeout. Nobody sends it again.
#[test]
fn no_older_state_is_kept_that_would_refuse_the_timeout() {
    for by_a_lookup in [false, true] {
        paused().block_on(async {
            let server = Server::start().await;
            let run = server.opens_with(|start| start.workflow_task_timeout = LIMIT);
            let run = run.await.run_key;
            let started = server.clock.now();
            let start = server.task_start(run).await;
            server.unanswered(run, Unanswered::Late, start).await;
            sleep(LOOK).await;
            if by_a_lookup {
                let lane = server.runtime.pick_lane(run);
                lane.execution_identity(run, &*server.repo).await.unwrap();
            } else {
                let Command::WorkflowTaskStarted(mut unknown) = server.task_start(run).await else {
                    unreachable!()
                };
                unknown.logical_seq.0 += 7;
                let unknown = Command::WorkflowTaskStarted(unknown);
                server.runtime.submit(run, unknown).await.unwrap_err();
            }
            server.applies_late(run).await;
            server
                .comes_in_time(run, started + LIMIT, is_task_timeout)
                .await;
        });
    }
}

#[test]
fn nothing_is_tracked_for_a_run_that_has_ended_by_then() {
    for deleted in [false, true] {
        paused().block_on(async {
            let server = Server::start().await;
            let run = server.opens_with(|start| start.workflow_run_timeout = Some(LIMIT));
            let run = run.await.run_key;
            let start = server.task_start(run).await;
            // The first look finds nothing, so the run can end before the second one.
            *server.repo.missed_load.lock().unwrap() = Some(run);
            server.unanswered(run, Unanswered::Applied, start).await;
            sleep(LOOK).await;
            assert!(server.repo.missed_load.lock().unwrap().is_none());
            assert!(server.unsettled(run));
            server.submit(run, server.terminate()).await;
            if deleted {
                let ended = server.of(run).await;
                let request = DeleteRunRequest {
                    expected_seq: ended.transition_seq,
                    deleted_at: server.clock.now(),
                };
                let fence = WriteFence::Unfenced;
                let gone = server
                    .store
                    .delete_run_for_bundle(run, ShardId(3), request, fence);
                gone.await.unwrap();
                server.store.purge_run(run).await.unwrap();
            }
            sleep(Duration::from_secs(304)).await;
            assert!(!server.unsettled(run));
            assert!(server.tracked_task(run).is_none());
            let tracked = server.runtime.workflow_timeout_tracking().snapshot();
            assert!(tracked.iter().all(|entry| entry.run_key != run));
        });
    }
}

/// The next task has its answer and its deadline before the state is tracked in which the one
/// before it runs.
#[test]
fn an_older_deadline_never_takes_the_place_of_a_later_one() {
    paused().block_on(async {
        let server = Server::start().await;
        let run = server.opens("asks", 3).await.run_key;
        server.starts_task(run).await;
        let before = server.tracked_task(run).expect("the first deadline");
        let next = async || server.answers_task(run, Vec::new(), true).await;
        server.looks_while(run, next).await;
        let after = server.tracked_task(run).expect("the second deadline");
        assert!(after.logical_seq > before.logical_seq);
        let running = server.of(run).await.pending_workflow_task.unwrap();
        assert_eq!(after.logical_seq, running.logical_seq);
    });
}

/// The same task: its start has an answer and is tracked before the state is tracked in which
/// it only waits.
#[test]
fn the_deadline_of_a_schedule_never_takes_the_place_of_its_starts() {
    paused().block_on(async {
        let server = Server::start().await;
        let run = server.opens("asks", 3).await.run_key;
        server.is_kept_by_its_worker(run).await;
        server.submit(run, server.signal()).await;
        let starts = async || server.starts_task(run).await;
        server.looks_while(run, starts).await;
        let tracked = server.tracked_task(run).expect("the timeout is tracked");
        assert_eq!(tracked.kind, WftTimeoutKind::StartToClose);
    });
}

/// The sweep of the next acquisition reads every run anyway, and it may be over by now.
#[test]
fn nothing_is_tracked_for_an_acquisition_that_is_over() {
    paused().block_on(async {
        let server = Server::start().await;
        let run = server.opens("asks", 3).await.run_key;
        server.starts_task(run).await;
        let returns = async || {
            let owner = server.runtime.shard_ownership();
            let mut owner = owner.write().unwrap();
            let tracked = server.runtime.wft_timeout_tracking();
            tracked.remove(run);
            owner.remove(ShardId(3));
            owner.record_acquired(ShardId(3), ShardEpoch(1));
            owner.mark_active(ShardId(3));
        };
        server.looks_while(run, returns).await;
        assert!(server.tracked_task(run).is_none());
        // The same look, with nothing in between.
        server.looks_while(run, async || {}).await;
        assert!(server.tracked_task(run).is_some());
    });
}

/// The loop alone, with a store that only answers reads.
struct Looks {
    owner: Arc<RwLock<ShardOwner>>,
    lost: LostAnswers,
    /// What the store holds of each run that it knows.
    state: WorkflowState,
    read: RefCell<Vec<RunKey>>,
    under_way: Cell<usize>,
    most_at_once: Cell<usize>,
    tracked: Cell<usize>,
}

const HOME: ShardId = ShardId(0);

impl Looks {
    async fn new() -> Self {
        let server = Server::start().await;
        let run = server.opens("asks", 3).await.run_key;
        let mut owner = ShardOwner::new(1);
        owner.record_acquired(HOME, ShardEpoch(1));
        owner.mark_active(HOME);
        Self {
            owner: Arc::new(RwLock::new(owner)),
            lost: LostAnswers::default(),
            state: server.of(run).await,
            read: RefCell::default(),
            under_way: Cell::new(0),
            most_at_once: Cell::new(0),
            tracked: Cell::new(0),
        }
    }

    fn held(&self) -> ShardAcquisition {
        self.owner.read().unwrap().acquisition(HOME).unwrap()
    }

    /// Note runs whose commit the store has if it knows them.
    fn note(&self, runs: impl IntoIterator<Item = RunKey>) {
        let written = self.state.transition_seq;
        let runs = runs.into_iter().map(|run| (run, written));
        self.lost.note(runs, &self.held());
    }

    /// Run the loop while `test` runs. A read takes 10 ms and has the answer that `store`
    /// gives then.
    async fn during(&self, store: impl Fn(RunKey) -> Result<LoadedRun>, test: impl Future) {
        let read = |run| {
            let store = &store;
            async move {
                self.read.borrow_mut().push(run);
                self.under_way.set(self.under_way.get() + 1);
                self.most_at_once
                    .set(self.most_at_once.get().max(self.under_way.get()));
                sleep(Duration::from_millis(10)).await;
                self.under_way.set(self.under_way.get() - 1);
                store(run)
            }
        };
        let track = |_: &WorkflowState, _: &ShardAcquisition| {
            self.tracked.set(self.tracked.get() + 1);
        };
        let looks =
            self.lost
                .clone()
                .run(self.owner.clone(), read, track, CancellationToken::new());
        tokio::select! {
            () = looks => unreachable!("nobody stops the loop"),
            _ = test => {}
        }
    }

    fn known(&self) -> Result<LoadedRun> {
        Ok(LoadedRun::Existing(self.state.clone()))
    }
}

fn runs(count: u128) -> impl Iterator<Item = RunKey> {
    (0..count).map(|nth| RunKey(uuid::Uuid::from_u128(nth)))
}

/// Ten thousand runs have lost an answer when the store goes down. While it is down, the loop
/// asks it a few times a minute, and not once for each run. When it is back, all are done soon.
#[test]
fn an_outage_with_many_runs_doesnt_load_the_store() {
    const RUNS: u128 = 10_000;
    paused().block_on(async {
        let looks = Looks::new().await;
        looks.note(runs(RUNS));
        let back = Instant::now() + Duration::from_secs(600);
        let store = |_| {
            if Instant::now() < back {
                return Err(anyhow!("the store is down"));
            }
            looks.known()
        };
        let test = async {
            tokio::time::sleep_until(back).await;
            let asked = looks.read.borrow().len();
            assert_eq!(looks.tracked.get(), 0);
            // Looks after 0, 1, 3, 7, 15, 31 and 63 seconds, then each minute.
            assert!(asked <= 8 * 16, "{asked} reads in ten minutes");
            let done = took!(
                "all are done",
                runs(RUNS).all(|run| !looks.lost.unsettled(run))
            );
            assert_eq!(looks.tracked.get(), RUNS as usize);
            assert_eq!(looks.read.borrow().len(), asked + RUNS as usize);
            assert_eq!(looks.most_at_once.get(), 8);
            // At most a minute until the loop asks again, then 1,250 times eight reads.
            assert!(done < Duration::from_secs(75), "{done:?}");
        };
        looks.during(store, test).await;
    });
}

/// A run that can't be read ends the pass each time, and the others still get their turn.
#[test]
fn a_run_that_cant_be_read_doesnt_hold_up_the_others() {
    paused().block_on(async {
        let looks = Looks::new().await;
        looks.note(runs(100));
        let broken = RunKey(uuid::Uuid::from_u128(0));
        let store = |run| {
            if run == broken {
                return Err(anyhow!("this row is locked"));
            }
            looks.known()
        };
        let test = async {
            let done = took!(
                "the others are done",
                runs(100).skip(1).all(|run| !looks.lost.unsettled(run))
            );
            assert!(done < Duration::from_secs(5), "{done:?}");
            assert!(looks.lost.unsettled(broken));
        };
        looks.during(store, test).await;
    });
}

/// A state that this release can't decode stays like that. No other loop serves the run
/// either.
#[test]
fn a_run_that_cant_be_decoded_is_given_up() {
    paused().block_on(async {
        let looks = Looks::new().await;
        looks.note(runs(1));
        let store = |run| decode_workflow_state(run, &[99]).map(LoadedRun::Existing);
        let test = async {
            took!(
                "it is given up",
                runs(1).all(|run| !looks.lost.unsettled(run))
            );
            assert_eq!(looks.read.borrow().len(), 1);
        };
        looks.during(store, test).await;
    });
}

/// The second commit can be applied for five minutes, too, and the first one never comes after
/// it.
#[test]
fn the_next_lost_answer_begins_the_five_minutes_again() {
    paused().block_on(async {
        let looks = Looks::new().await;
        let run = runs(1).next().unwrap();
        looks.note([run]);
        let store = |_| {
            let mut state = looks.state.clone();
            state.transition_seq = TransitionSeq(state.transition_seq.0 - 1);
            Ok(LoadedRun::Existing(state))
        };
        let test = async {
            sleep(Duration::from_secs(290)).await;
            looks.note([run]);
            sleep(Duration::from_secs(300)).await;
            assert!(looks.lost.unsettled(run));
            sleep(Duration::from_secs(4)).await;
            assert!(!looks.lost.unsettled(run));
            // After 0, 1, 3, 7, 15, 31 and 63 seconds, then each minute until 243 or 303.
            assert_eq!(looks.read.borrow().len(), 10 + 11);
            // Each state is tracked, because a commit before the noted ones can be in it.
            assert_eq!(looks.tracked.get(), 10 + 11);
        };
        looks.during(store, test).await;
    });
}

/// A run whose shard has gone isn't even read. The next owner's sweep does that.
#[test]
fn an_entry_goes_with_its_acquisition() {
    paused().block_on(async {
        let looks = Looks::new().await;
        looks.note(runs(3));
        {
            let mut owner = looks.owner.write().unwrap();
            owner.record_acquired(HOME, ShardEpoch(2));
            owner.mark_active(HOME);
        }
        let store = |_| looks.known();
        let test = async {
            took!(
                "all are over",
                runs(3).all(|run| !looks.lost.unsettled(run))
            );
            assert!(looks.read.borrow().is_empty());
            assert_eq!(looks.tracked.get(), 0);
        };
        looks.during(store, test).await;
    });
}

/// A server without lost answers spends nothing on them, not even a clock.
#[test]
fn the_loop_has_no_clock_while_nothing_is_noted() {
    paused().block_on(async {
        let looks = Looks::new().await;
        let track = |_: &WorkflowState, _: &ShardAcquisition| {};
        let read = |_| async { looks.known() };
        let owner = looks.owner.clone();
        let lost = looks.lost.clone();
        let mut idle = pin!(lost.run(owner, read, track, CancellationToken::new()));
        let mut polls = 0;
        let idle = poll_fn(|context| {
            polls += 1;
            idle.as_mut().poll(context)
        });
        assert!(timeout(Duration::from_secs(3_600), idle).await.is_err());
        // Once at the start, perhaps once more for its first time, and once as the hour ends.
        assert!(polls <= 3, "{polls} polls in an hour");
    });
}

#[path = "late_caller_tests.rs"]
mod late_caller;
