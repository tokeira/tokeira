//! Callbacks go out beside the commits: nothing that commits, fires timers, scans
//! the outboxes or stops waits for a receiver, and none is lost by that.

use std::time::Duration;

use tokeira_runtime::chasm::{ChasmTimerSweeper, PollRequest};
use tokeira_storage::test_hooks::{
    StoreCall, StoreCompletion, StoreDecision, StoreFault, StoreHook, TaskKey, in_task,
    repository::HookedRepository,
};
use tokio::time::Instant;

use super::*;

const OTHER: &str = "http://other.example/callback";

/// Close an activity that a caller at `url` waits for.
async fn closed(fixture: &Fixture, id: &str, url: &str) -> ExecutionKey {
    let key = fixture.awaited_activity_at(id, url).await;
    complete(fixture, &key).await;
    key
}

async fn all_closed(fixture: &Fixture, count: usize, url: &str) -> Vec<ExecutionKey> {
    let mut keys = Vec::new();
    for index in 0..count {
        keys.push(closed(fixture, &format!("activity-{index}"), url).await);
    }
    keys
}

async fn complete(fixture: &Fixture, key: &ExecutionKey) {
    fixture
        .bridge
        .record_completed(key.clone(), Vec::new(), "worker".into())
        .await
        .unwrap();
}

/// The state of an activity's callback, and how many attempts have counted.
async fn callback(fixture: &Fixture, key: &ExecutionKey) -> (CallbackState, i32) {
    let callback = &fixture.state(key).await.callbacks[0];
    (callback.state(), callback.attempt)
}

/// Wait for the end of all attempts, which may take their time.
async fn ended(fixture: &Fixture) {
    fixture.tasks.close_registration();
    let in_an_hour = std::time::Instant::now() + Duration::from_secs(3_600);
    fixture.tasks.wait(in_an_hour).await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn a_start_waits_for_no_receiver() {
    let before = Fixture::new(None, false, Default::default());
    let owed = all_closed(&before, 50, SILENT).await;

    let node = before.successor();
    let begun = Instant::now();
    let stats = node.rebuild().await;
    assert_eq!(begun.elapsed(), Duration::ZERO);
    assert_eq!(stats.effects_dispatched, 50);
    node.let_it_send().await;
    assert_eq!(node.calls(), 50);
    for key in &owed {
        assert_eq!(callback(&node, key).await, (CallbackState::Scheduled, 0));
    }
}

#[tokio::test(start_paused = true)]
async fn silent_receivers_hold_up_no_timeout() {
    let fixture = Fixture::new(None, false, Default::default());
    let again = all_closed(&fixture, 320, SILENT).await;
    for key in &again {
        let callback = fixture.state(key).await.callbacks[0].clone();
        let root = fixture.engine.root_node(key).await.unwrap().unwrap();
        let task = root.metadata.outbox.side_effect_tasks[0].clone();
        let outcome = fixture.deliver.nexus_outcome(
            key,
            &callback,
            Ok(CompletionDeliveryOutcome::RetryableError {
                detail: "later".into(),
            }),
        );
        fixture
            .engine
            .apply_side_effect_outcome(key, task.task_type_id, task.id, outcome.unwrap())
            .await
            .unwrap();
    }
    fixture.clock.store(110 * SEC, Ordering::SeqCst);
    // Due after all of them, so the pass comes to it last.
    let timed = fixture.awaited_activity_at("timed", OTHER).await;
    fixture.clock.store(111 * SEC, Ordering::SeqCst);
    fixture.delivers();

    let begun = Instant::now();
    let fired = ChasmTimerSweeper::new(fixture.engine.clone())
        .with_evaluator(
            archetype_id_for_fqn(ActivityExecution::FQN),
            fixture.bridge.clone(),
        )
        .sweep_once()
        .await;
    assert_eq!(begun.elapsed(), Duration::ZERO);
    assert_eq!(fired, 321);
    assert_eq!(
        fixture.state(&timed).await.status(),
        ActivityStatus::TimedOut
    );
    assert_eq!(
        callback(&fixture, &again[319]).await,
        (CallbackState::Scheduled, 1)
    );
}

#[tokio::test(start_paused = true)]
async fn a_waiting_call_wakes_at_the_commit() {
    let fixture = Fixture::delivering();
    let key = fixture.awaited_activity_at("activity", SILENT).await;
    let root = fixture.engine.root_node(&key).await.unwrap().unwrap();
    let request = PollRequest {
        key: key.clone(),
        since: root.metadata.versioned_transition,
    };

    let begun = Instant::now();
    let wait = async {
        fixture.engine.poll_component(request).await.unwrap();
        begun.elapsed()
    };
    let commit = async {
        complete(&fixture, &key).await;
        begun.elapsed()
    };
    let (woke, answered) = tokio::join!(wait, commit);
    assert_eq!((woke, answered), (Duration::ZERO, Duration::ZERO));
}

#[tokio::test(start_paused = true)]
async fn a_silent_address_leaves_the_places_of_others_alone() {
    let fixture = Fixture::delivering();
    let silent = all_closed(&fixture, 150, SILENT).await;
    let other = closed(&fixture, "other", OTHER).await;
    let begun = Instant::now();
    fixture.let_it_send().await;
    assert_eq!(begun.elapsed(), Duration::ZERO);
    assert_eq!(fixture.calls(), 101);
    assert_eq!(
        callback(&fixture, &other).await,
        (CallbackState::Succeeded, 1)
    );

    // The first hundred have stopped the address. The others cost it no more calls
    // and no attempt.
    ended(&fixture).await;
    assert_eq!(begun.elapsed(), LONGEST_DELIVERY);
    assert_eq!(fixture.calls(), 101);
    let mut tried = 0;
    for key in &silent {
        match callback(&fixture, key).await {
            (CallbackState::BackingOff, 1) => tried += 1,
            left => assert_eq!(left, (CallbackState::Scheduled, 0)),
        }
    }
    assert_eq!(tried, 100);
}

/// What waits for a place keeps nothing of its activity, and by the end of the wait
/// another node may have sent the callback.
#[tokio::test(start_paused = true)]
async fn a_callback_that_waited_for_its_place_is_read_again() {
    let fixture = Fixture::delivering();
    let owed = all_closed(&fixture, 102, SILENT).await;
    fixture.let_it_send().await;
    assert_eq!(fixture.calls(), 100);

    let other = fixture.successor();
    other.client.speak();
    let root = other.engine.root_node(&owed[100]).await.unwrap().unwrap();
    let task = root.metadata.outbox.side_effect_tasks[0].clone();
    other.deliver(&owed[100], &task).await;
    assert_eq!(other.calls(), 1);

    fixture.client.speak();
    fixture.sent().await;
    assert_eq!(fixture.calls(), 101);
    for key in &owed {
        assert_eq!(callback(&fixture, key).await, (CallbackState::Succeeded, 1));
    }
}

/// Every node scans all activities, so two can send a callback at the same time. The
/// receiver has to stand that, and the activity counts one attempt.
#[tokio::test(start_paused = true)]
async fn two_nodes_that_send_a_callback_count_it_once() {
    for (answer, left) in [
        (None, (CallbackState::Succeeded, 1)),
        (
            Some(CompletionDeliveryOutcome::RetryableError {
                detail: "later".into(),
            }),
            (CallbackState::BackingOff, 1),
        ),
    ] {
        let before = Fixture::new(None, false, Default::default());
        let key = closed(&before, "activity", SILENT).await;
        let nodes = [before.successor(), before.successor()];
        for node in &nodes {
            *node.client.outcome.lock().unwrap() = answer.clone();
            node.rebuild().await;
            node.let_it_send().await;
            assert_eq!(node.calls(), 1);
        }
        for node in &nodes {
            node.client.speak();
            node.sent().await;
            assert_eq!(callback(node, &key).await, left);
        }
    }
}

/// A store whose commits to an activity all lose, for as long as `refuses` says so.
#[derive(Debug, Default)]
struct Contended {
    refuses: AtomicBool,
}

#[async_trait]
impl StoreHook for Contended {
    async fn before(&self, call: &StoreCall) -> StoreDecision {
        if call.method == "persist_dirty" && self.refuses.load(Ordering::SeqCst) {
            StoreDecision::Fault(StoreFault::SerializationConflict)
        } else {
            StoreDecision::Apply
        }
    }

    fn after(&self, _: &StoreCall, _: &StoreCompletion) {}

    fn synchronous(&self, _: &StoreCall, _: &StoreCompletion) {}
}

/// Hands over like the executor, and names each attempt for the store.
struct NamedAttempts(DeliverCallbackExecutor);

#[async_trait]
impl SideEffectExecutor for NamedAttempts {
    fn task_type_id(&self) -> u32 {
        DELIVER_CALLBACK_TASK_ID
    }

    async fn execute(&self, key: &ExecutionKey, task: &ScheduledTask) -> anyhow::Result<()> {
        let wanted = DeliverCallback::decode(&task.payload)?;
        let (callbacks, owner, id) = (self.0.clone(), key.clone(), task.id);
        self.0.sender.hand_over(key, id, |attempt| {
            in_task(TaskKey::root("attempt"), async move {
                let _ = callbacks.deliver(&owner, id, &wanted, attempt).await;
            })
        });
        Ok(())
    }
}

/// The receiver has answered, and the answer can't be written. The callback goes out
/// again with the next scan, and until then the activity shows no attempt.
#[tokio::test(start_paused = true)]
async fn an_outcome_that_the_store_never_takes_is_sent_again() {
    in_task(TaskKey::root("test"), async {
        let contended = Arc::new(Contended::default());
        let store = Arc::new(InMemoryChasmNodeStore::new());
        let store = Arc::new(HookedRepository::new(store, contended.clone()));
        let clock = Arc::new(AtomicI64::new(100 * SEC));
        let fixture = Fixture::on(store, clock, None, false, Default::default());
        let sends = Arc::new(NamedAttempts(fixture.deliver.clone()));
        let key = closed(&fixture, "activity", OTHER).await;
        fixture.mux.register(sends).unwrap();

        contended.refuses.store(true, Ordering::SeqCst);
        for calls in 1..=2 {
            fixture.rebuild().await;
            fixture.sent().await;
            assert_eq!(fixture.calls(), calls);
            assert_eq!(
                callback(&fixture, &key).await,
                (CallbackState::Scheduled, 0)
            );
        }
        contended.refuses.store(false, Ordering::SeqCst);
        fixture.rebuild().await;
        fixture.sent().await;
        assert_eq!(fixture.calls(), 3);
        assert_eq!(
            callback(&fixture, &key).await,
            (CallbackState::Succeeded, 1)
        );
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn an_attempt_ends_even_if_its_client_has_no_limit() {
    let fixture = Fixture::delivering();
    let key = closed(&fixture, "activity", SILENT).await;
    let begun = Instant::now();
    ended(&fixture).await;
    assert_eq!(begun.elapsed(), LONGEST_DELIVERY);
    let callback = &fixture.state(&key).await.callbacks[0];
    assert_eq!(callback.state(), CallbackState::BackingOff);
    let failure = Failure::decode(callback.last_attempt_failure.as_slice()).unwrap();
    assert!(
        failure.message.contains("callback delivery timed out"),
        "{failure:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn a_stop_leaves_the_callbacks_under_way_to_the_next_node() {
    let fixture = Fixture::delivering();
    // One more than an address gets at once, so one waits for its place.
    let owed = all_closed(&fixture, 101, SILENT).await;
    fixture.let_it_send().await;
    assert_eq!(fixture.calls(), 100);

    let begun = Instant::now();
    fixture.tasks.begin_shutdown();
    ended(&fixture).await;
    assert_eq!(begun.elapsed(), Duration::ZERO);
    let late = closed(&fixture, "late", OTHER).await;
    fixture.let_it_send().await;
    assert_eq!(fixture.calls(), 100);
    for key in owed.iter().chain([&late]) {
        assert_eq!(callback(&fixture, key).await, (CallbackState::Scheduled, 0));
    }

    let next = fixture.successor();
    next.client.silent.store(false, Ordering::SeqCst);
    next.rebuild().await;
    next.sent().await;
    assert_eq!(next.calls(), 102);
    for key in owed.iter().chain([&late]) {
        assert_eq!(callback(&next, key).await, (CallbackState::Succeeded, 1));
    }
}

#[tokio::test(start_paused = true)]
async fn what_a_failing_address_was_spared_reaches_it_later() {
    let fixture = Fixture::delivering();
    *fixture.client.outcome.lock().unwrap() = Some(CompletionDeliveryOutcome::RetryableError {
        detail: "later".into(),
    });
    let owed = all_closed(&fixture, 9, OTHER).await;
    fixture.sent().await;
    assert_eq!(fixture.calls(), 6);
    let (tried, spared) = owed.split_at(6);
    for key in tried {
        assert_eq!(
            callback(&fixture, key).await,
            (CallbackState::BackingOff, 1)
        );
    }
    for key in spared {
        assert_eq!(callback(&fixture, key).await, (CallbackState::Scheduled, 0));
    }

    // Within the minute the regular scan finds them, and the address is left alone.
    fixture.rebuild().await;
    fixture.sent().await;
    assert_eq!(fixture.calls(), 6);

    *fixture.client.outcome.lock().unwrap() = None;
    fixture.clock.fetch_add(61 * SEC, Ordering::SeqCst);
    fixture.rebuild().await;
    fixture.sent().await;
    // The first answer asks for the scan that takes the rest along.
    fixture.scan.notified().await;
    fixture.rebuild().await;
    fixture.sent().await;
    assert_eq!(fixture.calls(), 9);
    for key in spared {
        assert_eq!(callback(&fixture, key).await, (CallbackState::Succeeded, 1));
    }
}

/// v1.32.0's delete task doesn't wait for the callbacks either. One that is under way
/// goes out, and what becomes of it is kept nowhere
/// (`chasm/lib/callback/tasks.go:118-150 @ v1.32.0`).
#[tokio::test(start_paused = true)]
async fn a_deletion_waits_for_no_receiver() {
    let fixture = Fixture::delivering();
    let key = fixture.awaited_activity_at("activity", SILENT).await;
    let begun = Instant::now();
    fixture.bridge.delete(key.clone()).await.unwrap();
    assert_eq!(begun.elapsed(), Duration::ZERO);
    fixture.let_it_send().await;
    assert_eq!(fixture.calls(), 1);
    ended(&fixture).await;
    assert!(fixture.engine.root_node(&key).await.unwrap().is_none());
}
