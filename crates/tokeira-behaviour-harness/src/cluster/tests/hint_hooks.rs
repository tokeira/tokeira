//! Notification mechanics exercised through the production-built manual stack.

use super::*;
use std::{pin::Pin, sync::Mutex as StdMutex};
use tokeira_runtime::test_hooks::{
    Hint, HintDelivery, Rediscovery, ResourceKey, StoreCall, StoreCompletion, StoreDecision,
};

#[derive(Clone, Copy, Debug, Default)]
enum Delivery {
    #[default]
    Inline,
    Retain,
    Drop,
}

#[derive(Debug, Default)]
struct Recorder {
    hints: StdMutex<Vec<Hint>>,
    workflow: StdMutex<Delivery>,
    selected: StdMutex<BTreeMap<String, Delivery>>,
    retained: StdMutex<Vec<HintDelivery>>,
}

impl HintGate for Recorder {
    fn send(&self, hint: Hint, delivery: HintDelivery) {
        let mode = if let Some(mode) = self.selected.lock().unwrap().get(&hint.kind) {
            *mode
        } else if hint.kind == "workflow_poller" {
            *self.workflow.lock().unwrap()
        } else {
            Delivery::Inline
        };
        self.hints.lock().unwrap().push(hint);
        match mode {
            Delivery::Inline => delivery.deliver(),
            Delivery::Retain => self.retained.lock().unwrap().push(delivery),
            Delivery::Drop => {}
        }
    }
}

impl Recorder {
    fn release(&self) {
        let deliveries = std::mem::take(&mut *self.retained.lock().unwrap());
        assert!(!deliveries.is_empty());
        for delivery in deliveries {
            delivery.deliver();
        }
    }
}

#[test]
fn manual_examples_record_keyed_broker_hints() {
    run_paused(async || {
        let mut kinds = BTreeSet::new();
        for case in examples() {
            let gate = Arc::new(Recorder::default());
            let mut cluster = TestCluster::with_hooks(&case, 123, None, Some(gate.clone()))
                .await
                .unwrap();
            for step in case.steps.clone() {
                if cluster.step(step).await.is_err() {
                    assert_eq!(case.key, "quiesce-exhaustion");
                    break;
                }
            }
            cluster.shutdown().await.unwrap();
            let hints = gate.hints.lock().unwrap();
            assert!(!hints.is_empty(), "{}", case.key);
            let mut occurrences = BTreeMap::<TaskKey, u64>::new();
            for hint in hints.iter() {
                kinds.insert(hint.kind.clone());
                let task = hint
                    .task
                    .clone()
                    .expect("every broker sender has a task key");
                assert!(!task.0.is_empty());
                let expected = occurrences.entry(task).or_default();
                assert_eq!(hint.occurrence, Some(*expected));
                *expected += 1;
                assert!(!hint.work.is_empty());
                assert!(matches!(
                    hint.rediscovery,
                    Rediscovery::Pass(_) | Rediscovery::Recheck(_)
                ));
                if hint.kind.ends_with("poller") {
                    assert!(matches!(hint.recipient, ResourceKey::Queue(_)));
                }
            }
        }
        assert!(kinds.contains("workflow_poller"));
        assert!(kinds.contains("activity_poller"));
    });
}

#[test]
fn manual_stack_gates_are_independent() {
    run_paused(async || {
        let first = Arc::new(Recorder::default());
        let second = Arc::new(Recorder::default());
        let mut a = TestCluster::with_hooks(&scenario(), 42, None, Some(first.clone()))
            .await
            .unwrap();
        let mut b = TestCluster::with_hooks(&scenario(), 42, None, Some(second.clone()))
            .await
            .unwrap();
        let second_count = second.hints.lock().unwrap().len();
        a.step(start("run")).await.unwrap();
        let first_count = first.hints.lock().unwrap().len();
        assert!(first_count > 0);
        assert_eq!(second.hints.lock().unwrap().len(), second_count);
        b.step(start("run")).await.unwrap();
        assert_eq!(first.hints.lock().unwrap().len(), first_count);
        assert_eq!(second.hints.lock().unwrap().len(), first_count);
        a.shutdown().await.unwrap();
        b.shutdown().await.unwrap();
    });
}

async fn parked_workflow_poll(gate: Arc<Recorder>, poll_seconds: u64) -> TestCluster {
    let mut cluster = TestCluster::with_hooks(&scenario(), 42, None, Some(gate))
        .await
        .unwrap();
    for step in [
        start("run"),
        poll("first", TaskKind::Workflow),
        settled("first"),
        respond("first", vec![]),
    ] {
        cluster.step(step).await.unwrap();
    }
    let mut next = poll("next", TaskKind::Workflow);
    let Step::Poll { deadline_ns, .. } = &mut next else {
        unreachable!()
    };
    *deadline_ns = poll_seconds * SECOND;
    cluster.step(next).await.unwrap();
    for _ in 0..64 {
        tokio::task::yield_now().await;
    }
    cluster.collect().await.unwrap();
    assert!(cluster.slots["next"].reply.is_none());
    cluster
}

async fn announce_work(cluster: &mut TestCluster, gate: &Recorder, mode: Delivery) {
    gate.hints.lock().unwrap().clear();
    *gate.workflow.lock().unwrap() = mode;
    cluster.step(signal("run")).await.unwrap();
    for _ in 0..64 {
        tokio::task::yield_now().await;
    }
    cluster.collect().await.unwrap();
    assert!(
        gate.hints
            .lock()
            .unwrap()
            .iter()
            .any(|hint| hint.kind == "workflow_poller")
    );
    assert!(cluster.slots["next"].reply.is_none());
}

#[test]
fn retained_broker_hint_wakes_the_original_poller_when_released() {
    run_paused(async || {
        let gate = Arc::new(Recorder::default());
        let mut cluster = parked_workflow_poll(gate.clone(), 3).await;
        announce_work(&mut cluster, &gate, Delivery::Retain).await;
        gate.release();
        for _ in 0..64 {
            tokio::task::yield_now().await;
        }
        cluster.collect().await.unwrap();
        assert!(
            cluster.slots["next"]
                .token
                .as_ref()
                .is_some_and(|token| !token.is_empty())
        );
        assert_eq!(cluster.elapsed_ns, 0);
        cluster.shutdown().await.unwrap();
    });
}

#[test]
fn dropped_broker_hint_is_found_by_discovery_after_offer_expiry() {
    run_paused(async || {
        let gate = Arc::new(Recorder::default());
        let mut cluster = parked_workflow_poll(gate.clone(), 600).await;
        announce_work(&mut cluster, &gate, Delivery::Drop).await;
        assert!(gate.retained.lock().unwrap().is_empty());
        assert!(gate.hints.lock().unwrap().iter().any(|hint| {
            hint.kind == "workflow_poller"
                && hint.rediscovery == Rediscovery::Pass("DiscoveryPass::run_once".into())
        }));
        cluster
            .step(Step::Advance {
                by: Advance::Duration { nanos: 6 * SECOND },
            })
            .await
            .unwrap();
        let before = gate
            .hints
            .lock()
            .unwrap()
            .iter()
            .filter(|hint| hint.kind == "workflow_poller")
            .count();
        cluster
            .step(Step::Pass {
                pass: PassKind::Discovery,
            })
            .await
            .unwrap();
        for _ in 0..64 {
            tokio::task::yield_now().await;
        }
        let after = gate
            .hints
            .lock()
            .unwrap()
            .iter()
            .filter(|hint| hint.kind == "workflow_poller")
            .count();
        assert!(
            after > before,
            "discovery must reconstruct the expired offer from its durable row"
        );
        assert!(cluster.slots["next"].reply.is_none());
        cluster
            .step(poll("found", TaskKind::Workflow))
            .await
            .unwrap();
        for _ in 0..64 {
            tokio::task::yield_now().await;
        }
        cluster.collect().await.unwrap();
        assert!(
            cluster.slots["found"]
                .token
                .as_ref()
                .is_some_and(|token| !token.is_empty())
        );
        cluster.shutdown().await.unwrap();
    });
}

#[test]
fn dropped_discovery_demand_is_found_by_the_periodic_pass() {
    run_paused(async || {
        let gate = Arc::new(Recorder::default());
        gate.selected
            .lock()
            .unwrap()
            .insert("workflow_discovery_demand".into(), Delivery::Drop);
        let mut cluster = TestCluster::with_hooks(&scenario(), 42, None, Some(gate.clone()))
            .await
            .unwrap();
        cluster.step(start("run")).await.unwrap();
        cluster
            .step(Step::Advance {
                by: Advance::Duration { nanos: 6 * SECOND },
            })
            .await
            .unwrap();
        cluster
            .step(poll("found", TaskKind::Workflow))
            .await
            .unwrap();
        for _ in 0..64 {
            tokio::task::yield_now().await;
        }
        cluster.collect().await.unwrap();
        assert!(cluster.slots["found"].reply.is_none());
        assert!(
            gate.hints
                .lock()
                .unwrap()
                .iter()
                .any(|hint| hint.kind == "workflow_discovery_demand"
                    && hint.rediscovery == Rediscovery::Pass("DiscoveryPass::run_once".into()))
        );
        cluster
            .step(Step::Pass {
                pass: PassKind::Discovery,
            })
            .await
            .unwrap();
        for _ in 0..64 {
            tokio::task::yield_now().await;
        }
        cluster.collect().await.unwrap();
        assert!(
            cluster.slots["found"]
                .token
                .as_ref()
                .is_some_and(|token| !token.is_empty())
        );
        cluster.shutdown().await.unwrap();
    });
}

#[test]
fn examples_record_discovery_offer_and_outbound_hints() {
    run_paused(async || {
        let mut kinds = BTreeSet::new();
        for case in examples() {
            let gate = Arc::new(Recorder::default());
            let mut cluster = TestCluster::with_hooks(&case, 123, None, Some(gate.clone()))
                .await
                .unwrap();
            for step in case.steps.clone() {
                if cluster.step(step).await.is_err() {
                    assert_eq!(case.key, "quiesce-exhaustion");
                    break;
                }
            }
            cluster.shutdown().await.unwrap();
            for hint in gate.hints.lock().unwrap().iter() {
                assert!(hint.task.is_some(), "{hint:?}");
                kinds.insert(hint.kind.clone());
            }
        }
        for kind in [
            "workflow_discovery_demand",
            "workflow_discovery_retirement",
            "activity_discovery_demand",
            "activity_discovery_retirement",
            "activity_offer_release",
            "outbound_publication",
        ] {
            assert!(kinds.contains(kind), "{kind}: {kinds:?}");
        }
    });
}

#[test]
fn dropped_timer_deadline_is_found_after_time_advances() {
    run_paused(async || {
        let gate = Arc::new(Recorder::default());
        gate.selected
            .lock()
            .unwrap()
            .insert("timer_deadline".into(), Delivery::Drop);
        let mut cluster = TestCluster::with_hooks(&scenario(), 5, None, Some(gate.clone()))
            .await
            .unwrap();
        for step in [
            start("run"),
            poll("task", TaskKind::Workflow),
            settled("task"),
            respond("task", vec![timer()]),
        ] {
            cluster.step(step).await.unwrap();
        }
        assert!(
            gate.hints
                .lock()
                .unwrap()
                .iter()
                .any(|hint| hint.kind == "timer_deadline"
                    && hint.rediscovery == Rediscovery::Pass("TimerPass::run_once".into()))
        );
        cluster
            .step(Step::Advance {
                by: Advance::Duration { nanos: 5 * SECOND },
            })
            .await
            .unwrap();
        assert!(
            !cluster
                .history("default", "run", "", 1)
                .await
                .unwrap()
                .events
                .iter()
                .any(|event| event.event_type == EventType::TimerFired as i32)
        );
        cluster
            .step(Step::Pass {
                pass: PassKind::Timers,
            })
            .await
            .unwrap();
        assert!(
            cluster
                .history("default", "run", "", 1)
                .await
                .unwrap()
                .events
                .iter()
                .any(|event| event.event_type == EventType::TimerFired as i32)
        );
        cluster.shutdown().await.unwrap();
    });
}

#[test]
fn examples_record_deadline_hints() {
    run_paused(async || {
        let mut kinds = BTreeSet::new();
        for case in examples() {
            let gate = Arc::new(Recorder::default());
            let mut cluster = TestCluster::with_hooks(&case, 123, None, Some(gate.clone()))
                .await
                .unwrap();
            for step in case.steps.clone() {
                if cluster.step(step).await.is_err() {
                    assert_eq!(case.key, "quiesce-exhaustion");
                    break;
                }
            }
            cluster.shutdown().await.unwrap();
            for hint in gate.hints.lock().unwrap().iter() {
                assert!(hint.task.is_some(), "{hint:?}");
                kinds.insert(hint.kind.clone());
            }
        }
        for kind in [
            "timer_deadline",
            "workflow_deadline",
            "workflow_task_deadline",
            "activity_deadline",
        ] {
            assert!(kinds.contains(kind), "{kind}: {kinds:?}");
        }
    });
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum Event {
    Enter(StoreCall),
    Complete(StoreCall, StoreCompletion),
    Hint(Hint),
}
impl Event {
    fn task(&self) -> &TaskKey {
        match self {
            Self::Enter(call) | Self::Complete(call, _) => &call.key.task,
            Self::Hint(hint) => hint.task.as_ref().expect("every hint sender is scoped"),
        }
    }
}

#[derive(Debug, Default)]
struct CombinedRecorder(StdMutex<Vec<Event>>);
impl StoreHook for CombinedRecorder {
    fn before<'a, 'b, 'f>(
        &'a self,
        call: &'b StoreCall,
    ) -> Pin<Box<dyn Future<Output = StoreDecision> + Send + 'f>>
    where
        'a: 'f,
        'b: 'f,
        Self: 'f,
    {
        Box::pin(async move {
            self.0.lock().unwrap().push(Event::Enter(call.clone()));
            StoreDecision::Apply
        })
    }
    fn after(&self, call: &StoreCall, completion: &StoreCompletion) {
        self.0
            .lock()
            .unwrap()
            .push(Event::Complete(call.clone(), completion.clone()));
    }
    fn synchronous(&self, call: &StoreCall, completion: &StoreCompletion) {
        let mut events = self.0.lock().unwrap();
        events.push(Event::Enter(call.clone()));
        events.push(Event::Complete(call.clone(), completion.clone()));
    }
}
impl HintGate for CombinedRecorder {
    fn send(&self, hint: Hint, delivery: HintDelivery) {
        self.0.lock().unwrap().push(Event::Hint(hint));
        delivery.deliver();
    }
}

async fn complete_records(case: &Scenario) -> Vec<Event> {
    let recorder = Arc::new(CombinedRecorder::default());
    let mut cluster =
        TestCluster::with_hooks(case, 123, Some(recorder.clone()), Some(recorder.clone()))
            .await
            .unwrap();
    for step in case.steps.clone() {
        if cluster.step(step).await.is_err() {
            assert_eq!(case.key, "quiesce-exhaustion");
            break;
        }
    }
    cluster.shutdown().await.unwrap();
    let events = recorder.0.lock().unwrap().clone();
    let mut hint_ordinals = BTreeMap::<TaskKey, u64>::new();
    let mut store_ordinals = BTreeMap::<TaskKey, u64>::new();
    let mut completions = 0;
    for event in &events {
        assert!(!event.task().0.is_empty());
        match event {
            Event::Enter(call) => {
                let next = store_ordinals.entry(call.key.task.clone()).or_default();
                assert_eq!(call.key.ordinal, *next);
                *next += 1;
            }
            Event::Complete(_, _) => completions += 1,
            Event::Hint(hint) => {
                let next = hint_ordinals.entry(event.task().clone()).or_default();
                assert_eq!(hint.occurrence, Some(*next));
                *next += 1;
                assert!(!hint.kind.is_empty());
                assert!(!hint.work.is_empty());
                if let ResourceKey::Named { domain, key } = &hint.recipient {
                    assert!(!domain.is_empty() && !key.is_empty());
                }
                let (Rediscovery::Pass(name)
                | Rediscovery::Recheck(name)
                | Rediscovery::AcquisitionOnly(name)) = &hint.rediscovery;
                assert!(!name.is_empty());
            }
        }
    }
    assert!(!hint_ordinals.is_empty());
    assert!(!store_ordinals.is_empty());
    assert_eq!(completions, store_ordinals.values().sum::<u64>());
    events
}

#[test]
// Cross-task order is diagnostic; only each task's event sequence is asserted.
#[allow(clippy::print_stdout)]
fn complete_hint_and_store_records_repeat_within_each_task() {
    run_paused(async || {
        for case in examples() {
            let first = complete_records(&case).await;
            let second = complete_records(&case).await;
            let per_task = |events: &[Event]| {
                let mut tasks = BTreeMap::<_, Vec<Event>>::new();
                for event in events {
                    tasks
                        .entry(event.task().clone())
                        .or_default()
                        .push(event.clone());
                }
                tasks
            };
            let tasks = per_task(&first);
            assert_eq!(tasks, per_task(&second), "{}", case.key);
            println!(
                "combined repetition: {} tasks={} events={} hints={} overall_order_repeated={}",
                case.key,
                tasks.len(),
                first.len(),
                first
                    .iter()
                    .filter(|event| matches!(event, Event::Hint(_)))
                    .count(),
                first == second
            );
            if let Some((index, (left, right))) = first
                .iter()
                .zip(&second)
                .enumerate()
                .find(|(_, (left, right))| left != right)
            {
                println!("first inter-task ordering difference at {index}: {left:?} / {right:?}");
            }
        }
    });
}
