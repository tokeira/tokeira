//! An activity's ID is free as soon as the activity has closed, and the run that gave
//! it up still sends its callbacks.

use tokeira_chasm::{BusinessIdConflictPolicy as Conflict, BusinessIdReusePolicy as Reuse};
use tokeira_runtime::chasm::ChasmTimerSweeper;

use super::*;
use crate::chasm_activity::StartActivity;

const OTHER: &str = "http://other.example/callback";
const ID: &str = "activity";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Close {
    Completed,
    Failed,
    Canceled,
    Terminated,
    TimedOut,
}

const CLOSES: [(Close, ActivityStatus); 5] = [
    (Close::Completed, ActivityStatus::Completed),
    (Close::Failed, ActivityStatus::Failed),
    (Close::Canceled, ActivityStatus::Canceled),
    (Close::Terminated, ActivityStatus::Terminated),
    (Close::TimedOut, ActivityStatus::TimedOut),
];

/// Close a run that somebody at `url` waits for.
pub(super) async fn closed(fixture: &Fixture, run: &str, url: &str, close: Close) -> ExecutionKey {
    let key = fixture.awaited_run(ID, run, url).await;
    let bridge = &fixture.bridge;
    if close == Close::Canceled {
        // No worker has it, so the request closes it.
        let (who, why) = ("client".into(), "enough".into());
        bridge
            .request_cancel(key.clone(), who, "cancel".into(), why)
            .await
            .unwrap();
        return key;
    }
    bridge
        .record_started(key.clone(), fixture.engine.now(), "worker".into())
        .await
        .unwrap();
    match close {
        Close::Completed => {
            let done = bridge.record_completed(key.clone(), Vec::new(), "worker".into());
            done.await.unwrap();
        }
        Close::Failed => {
            let (message, none) = ("boom".into(), Vec::new());
            let failed =
                bridge.record_failed(key.clone(), message, none.clone(), none, "worker".into());
            failed.await.unwrap();
        }
        Close::Terminated => {
            let (why, who) = ("stop".into(), "client".into());
            bridge
                .terminate(key.clone(), why, "terminate".into(), who)
                .await
                .unwrap();
        }
        Close::TimedOut => {
            fixture.clock.fetch_add(2 * SEC, Ordering::SeqCst);
            fire_timers(fixture).await;
        }
        Close::Canceled => unreachable!("closed above"),
    }
    key
}

async fn fire_timers(fixture: &Fixture) {
    ChasmTimerSweeper::new(fixture.engine.clone())
        .with_evaluator(
            archetype_id_for_fqn(ActivityExecution::FQN),
            fixture.bridge.clone(),
        )
        .sweep_once()
        .await;
}

pub(super) fn start(run: &str, reuse: Reuse, conflict: Conflict) -> StartActivity {
    StartActivity {
        links: Vec::new(),
        attach_links: false,
        attach_callbacks: false,
        start_delay_nanos: None,
        callbacks: Vec::new(),
        version_target: None,
        namespace_id: NAMESPACE.into(),
        activity_id: ID.into(),
        run_id: run.into(),
        activity_type: "type".into(),
        task_queue: "queue".into(),
        input: Vec::new(),
        schedule_to_start_nanos: 0,
        schedule_to_close_nanos: 0,
        start_to_close_nanos: 3_600 * SEC,
        heartbeat_nanos: 0,
        run_timeout_nanos: 0,
        request_id: Some(format!("start-{run}")),
        policy: BusinessIdPolicy { reuse, conflict },
        header: Vec::new(),
        retry_policy: Vec::new(),
        retry_initial_interval_nanos: SEC,
        retry_backoff_coefficient: 2.0,
        retry_maximum_interval_nanos: 100 * SEC,
        maximum_attempts: 1,
        priority: Vec::new(),
        search_attributes: Vec::new(),
        user_metadata: Vec::new(),
    }
}

/// Start the activity again with the default policies.
pub(super) async fn start_again(fixture: &Fixture, run: &str) -> ExecutionKey {
    let request = start(run, Reuse::AllowDuplicate, Conflict::Fail);
    let outcome = fixture.bridge.start(request).await.unwrap();
    assert!(outcome.started);
    outcome.reference.execution_key
}

async fn current(fixture: &Fixture) -> Option<String> {
    fixture.bridge.current_run(NAMESPACE, ID).await.unwrap()
}

async fn callback(fixture: &Fixture, key: &ExecutionKey) -> (CallbackState, i32) {
    let callback = &fixture.state(key).await.callbacks[0];
    (callback.state(), callback.attempt)
}

/// How many runs the scan of the outboxes comes to.
pub(super) async fn in_the_scan(fixture: &Fixture) -> usize {
    fixture
        .store
        .scan_current_executions(LifecycleState::Running, None, 100)
        .await
        .unwrap()
        .len()
}

/// v1.32.0 takes a run for closed as soon as its status is
/// (`chasm/lib/activity/activity.go:166-178`,
/// `service/history/chasm_engine.go:1005-1009 @ v1.32.0`).
#[tokio::test(start_paused = true)]
async fn an_id_is_free_as_soon_as_its_activity_has_closed() {
    for (close, status) in CLOSES {
        for conflict in [Conflict::Fail, Conflict::UseExisting] {
            for (url, state) in [
                (SILENT, (CallbackState::Scheduled, 0)),
                (OTHER, (CallbackState::BackingOff, 1)),
            ] {
                let fixture = Fixture::delivering();
                *fixture.client.outcome.lock().unwrap() =
                    Some(CompletionDeliveryOutcome::RetryableError {
                        detail: "later".into(),
                    });
                let old = closed(&fixture, "old", url, close).await;
                fixture.let_it_send().await;
                assert_eq!(fixture.calls(), 1);

                let request = start("new", Reuse::AllowDuplicate, conflict);
                let outcome = fixture.bridge.start(request).await;
                let outcome = outcome.unwrap_or_else(|error| panic!("{close:?} {url}: {error}"));
                assert!(outcome.started, "{close:?} {conflict:?} {url}");
                assert_eq!(outcome.reference.execution_key.run_id, "new");
                assert_eq!(current(&fixture).await.as_deref(), Some("new"));

                let description = fixture.bridge.describe(old.clone()).await.unwrap();
                assert_eq!(description.status, status);
                assert_eq!(callback(&fixture, &old).await, state);
            }
        }
    }
}

#[tokio::test(start_paused = true)]
async fn a_reuse_policy_looks_at_the_outcome_alone() {
    for (close, _) in CLOSES {
        for conflict in [Conflict::Fail, Conflict::UseExisting] {
            for reuse in [Reuse::AllowDuplicateFailedOnly, Reuse::RejectDuplicate] {
                let fixture = Fixture::delivering();
                closed(&fixture, "old", SILENT, close).await;
                let answer = fixture.bridge.start(start("new", reuse, conflict)).await;
                let admitted =
                    reuse == Reuse::AllowDuplicateFailedOnly && close != Close::Completed;
                match answer {
                    Ok(outcome) => assert!(outcome.started && admitted, "{close:?} {reuse:?}"),
                    Err(EdgeError::ActivityExecutionAlreadyStarted { run_id, .. }) => {
                        assert!(!admitted && run_id == "old", "{close:?} {reuse:?}");
                    }
                    Err(error) => panic!("{close:?} {reuse:?}: {error}"),
                }
            }
        }
    }
}

#[tokio::test(start_paused = true)]
async fn a_new_run_takes_the_callbacks_that_come_with_its_start() {
    let fixture = Fixture::delivering();
    let old = closed(&fixture, "old", SILENT, Close::Completed).await;
    let mut request = start("new", Reuse::AllowDuplicate, Conflict::UseExisting);
    request.attach_callbacks = true;
    request.callbacks = vec![CallbackSpec {
        target: CallbackTarget::Nexus {
            url: OTHER.into(),
            header: BTreeMap::new(),
        },
        links: Vec::new(),
    }];
    let outcome = fixture.bridge.start(request).await.unwrap();
    assert!(outcome.started);
    let new = fixture.state(&outcome.reference.execution_key).await;
    assert_eq!(new.callbacks.len(), 1);
    assert_eq!(new.callbacks[0].state(), CallbackState::Standby);
    assert_eq!(fixture.state(&old).await.callbacks.len(), 1);
}

/// Each of the runs is found without the others, however many there are.
#[tokio::test(start_paused = true)]
async fn replaced_runs_send_their_callbacks_after_a_restart() {
    let fixture = Fixture::delivering();
    let mut replaced = Vec::new();
    for index in 0..5 {
        let run = format!("run-{index}");
        replaced.push(closed(&fixture, &run, SILENT, Close::Completed).await);
    }
    start_again(&fixture, "new").await;

    let next = fixture.successor();
    next.client.silent.store(false, Ordering::SeqCst);
    let stats = next.rebuild().await;
    assert_eq!(stats.unserviceable, 0);
    next.sent().await;
    assert_eq!(next.calls(), 5);
    for key in &replaced {
        assert_eq!(callback(&next, key).await, (CallbackState::Succeeded, 1));
    }

    // They have nothing left to do, and the next scan leaves them out for good.
    next.rebuild().await;
    assert_eq!(in_the_scan(&next).await, 1);
    assert_eq!(next.calls(), 5);
    assert_eq!(current(&next).await.as_deref(), Some("new"));
}

#[tokio::test(start_paused = true)]
async fn a_replaced_run_goes_on_with_its_attempts_after_a_restart() {
    let fixture = Fixture::delivering();
    *fixture.client.outcome.lock().unwrap() = Some(CompletionDeliveryOutcome::RetryableError {
        detail: "later".into(),
    });
    let old = closed(&fixture, "old", OTHER, Close::Terminated).await;
    fixture.sent().await;
    start_again(&fixture, "new").await;

    let next = fixture.successor();
    next.rebuild().await;
    next.sent().await;
    assert_eq!(next.calls(), 0);
    next.clock.fetch_add(60 * SEC, Ordering::SeqCst);
    fire_timers(&next).await;
    next.sent().await;
    assert_eq!(callback(&next, &old).await, (CallbackState::Succeeded, 2));
}

/// Deleting one run says nothing about another one of the same ID.
#[tokio::test(start_paused = true)]
async fn deleting_the_current_run_loses_no_callback_of_an_older_one() {
    let fixture = Fixture::delivering();
    let old = closed(&fixture, "old", SILENT, Close::Completed).await;
    let new = start_again(&fixture, "new").await;
    fixture.bridge.delete(new).await.unwrap();
    assert_eq!(current(&fixture).await, None);

    let next = fixture.successor();
    next.client.silent.store(false, Ordering::SeqCst);
    next.rebuild().await;
    next.sent().await;
    assert_eq!(callback(&next, &old).await, (CallbackState::Succeeded, 1));
    assert_eq!(current(&next).await, None);
    start_again(&next, "newest").await;
}

#[tokio::test(start_paused = true)]
async fn deleting_a_replaced_run_leaves_the_current_one_alone() {
    let fixture = Fixture::delivering();
    let old = closed(&fixture, "old", SILENT, Close::Completed).await;
    fixture.let_it_send().await;
    start_again(&fixture, "new").await;
    fixture.bridge.delete(old.clone()).await.unwrap();
    assert!(fixture.engine.root_node(&old).await.unwrap().is_none());
    assert_eq!(current(&fixture).await.as_deref(), Some("new"));

    let next = fixture.successor();
    next.rebuild().await;
    next.let_it_send().await;
    assert_eq!(next.calls(), 0);
    assert_eq!(in_the_scan(&next).await, 1);
}

/// A component starts its activity again in every scan until the activity has reported
/// back, and knows it by the request ID of the current run.
#[tokio::test]
async fn an_activity_keeps_its_id_until_its_component_knows_the_outcome() {
    let fixture = Fixture::new(None, false, Default::default());
    let staged = StartActivityTask {
        activity_id: ID.into(),
        ..staged_request()
    };
    let (parent, task) = fixture.parent(staged, false).await;
    let config = ActivityConfig::default();
    let starts = StartActivityExecutor::new(Arc::downgrade(&fixture.engine), config, 1000);
    starts.execute(&parent, &task).await.unwrap();
    let run = current(&fixture).await.unwrap();
    let child = ExecutionKey::new(NAMESPACE, ID, &run);
    let bridge = &fixture.bridge;
    bridge
        .record_started(child.clone(), 100 * SEC, "worker".into())
        .await
        .unwrap();
    bridge
        .record_completed(child.clone(), Vec::new(), "worker".into())
        .await
        .unwrap();

    let request = start("other", Reuse::AllowDuplicate, Conflict::Fail);
    let refused = fixture.bridge.start(request).await.unwrap_err();
    assert!(
        matches!(&refused, EdgeError::ActivityExecutionAlreadyStarted { run_id, .. } if *run_id == run),
        "{refused}"
    );
    starts.execute(&parent, &task).await.unwrap();
    assert_eq!(current(&fixture).await, Some(run));

    let root = fixture.engine.root_node(&child).await.unwrap().unwrap();
    let report = root.metadata.outbox.side_effect_tasks[0].clone();
    fixture.deliver(&child, &report).await;
    assert_eq!(
        callback(&fixture, &child).await,
        (CallbackState::Succeeded, 1)
    );
    start_again(&fixture, "other").await;
}
