//! Scheduler mechanics use the real fixture without claiming model agreement.

use super::*;

#[derive(Debug, PartialEq)]
struct Execution {
    observations: Vec<Observation>,
    completions: Vec<Observation>,
    history: Vec<HistoryEvent>,
    stored_histories: serde_json::Value,
    error: Option<HarnessError>,
    trace: Vec<Event>,
    choices: Vec<u32>,
}

async fn replay(case: &ReplayCase) -> Execution {
    replay_host(case, false).await
}

async fn replay_host(case: &ReplayCase, reverse_host: bool) -> Execution {
    let mut cluster = TestCluster::replay(case).await.unwrap();
    cluster.reverse_host = reverse_host;
    let scheduler = cluster.scheduler.as_ref().unwrap().clone();
    let mut observations = Vec::new();
    let mut error = None;
    for step in case.scenario.steps.clone() {
        match cluster.step(step).await {
            Ok(observation) => observations.push(observation),
            Err(failure) => {
                error = Some(failure);
                break;
            }
        }
    }
    let history = if error.is_none() {
        cluster
            .history("default", "run", "", 2)
            .await
            .unwrap()
            .events
    } else {
        Vec::new()
    };
    cluster.shutdown().await.unwrap();
    let stored_histories =
        serde_json::to_value(cluster.host_store.history_snapshot().await).unwrap();
    Execution {
        observations,
        completions: cluster.completions.clone(),
        history,
        stored_histories,
        error,
        trace: scheduler.trace(),
        choices: scheduler.choices(),
    }
}

fn overlap() -> Scenario {
    let mut case = scenario();
    case.steps = vec![
        start("run"),
        Step::Overlap {
            actions: ["left", "right"]
                .map(|name| {
                    call(
                        name,
                        RpcRequest::SignalWorkflowExecution(api::SignalWorkflowExecutionRequest {
                            namespace: "default".into(),
                            workflow_execution: Some(common::WorkflowExecution {
                                workflow_id: "run".into(),
                                run_id: String::new(),
                            }),
                            signal_name: name.into(),
                            ..Default::default()
                        }),
                    )
                })
                .into(),
        },
    ];
    case
}

#[test]
fn canonical_schedule_repeats_complete_example_traces() {
    run_paused(async || {
        for scenario in examples() {
            let mut case = ReplayCase::new(scenario, 123);
            case.choices = vec![u32::MAX; 100];
            let first = replay(&case).await;
            case.choices = first.choices.clone();
            let second = replay(&case).await;
            assert_eq!(first, second, "{}", case.scenario.key);
            let encoded = serde_json::to_string(&first.trace).unwrap();
            assert_eq!(
                first.trace,
                serde_json::from_str::<Vec<Event>>(&encoded).unwrap()
            );
            if case.scenario.key == "quiesce-exhaustion" {
                let error = first.error.unwrap();
                assert_eq!(error.class, FailureClass::Incomplete);
                assert_eq!(error.context.unwrap().choices, first.choices);
            } else {
                assert!(first.error.is_none(), "{:?}", first.error);
            }
        }
    });
}

#[test]
fn overlapping_signals_can_commit_in_either_order() {
    run_paused(async || {
        let mut case = ReplayCase::new(overlap(), 42);
        let first = replay(&case).await;
        assert!(first.error.is_none(), "{:?}", first.error);
        assert!(!first.choices.is_empty());
        case.choices = vec![1; first.choices.len()];
        let second = replay(&case).await;
        assert!(second.error.is_none(), "{:?}", second.error);
        let names = |events: &[HistoryEvent]| {
            events.iter().filter_map(|event| {
            match &event.attributes {
                Some(tokeira_proto::history::history_event::Attributes::WorkflowExecutionSignaledEventAttributes(signal)) => Some(signal.signal_name.clone()),
                _ => None,
            }
        }).collect::<Vec<_>>()
        };
        let mut expected = names(&first.history);
        assert_eq!(expected.len(), 2);
        expected.reverse();
        assert_eq!(names(&second.history), expected);
        case.choices = second.choices.clone();
        assert_eq!(second, replay(&case).await);
    });
}

#[test]
fn missing_modulo_and_unused_choices_are_canonical() {
    run_paused(async || {
        let mut case = ReplayCase::new(overlap(), 9);
        let missing = replay(&case).await;
        assert!(missing.choices.iter().all(|choice| *choice == 0));
        case.choices = vec![0; 1000];
        assert_eq!(missing, replay(&case).await);
        let widths: Vec<_> = missing
            .trace
            .iter()
            .filter_map(|event| match event {
                Event::Decision { runnable, .. } if runnable.len() > 1 => {
                    Some(runnable.len() as u32)
                }
                _ => None,
            })
            .collect();
        assert_eq!(widths.len(), missing.choices.len());
        case.choices = widths.iter().map(|width| width * 100).collect();
        assert_eq!(missing, replay(&case).await);
    });
}

#[test]
fn schedulers_are_independent_and_decisions_contain_ordered_entry_keys() {
    run_paused(async || {
        let case = ReplayCase::new(scenario(), 37);
        let mut first = TestCluster::replay(&case).await.unwrap();
        let mut second = TestCluster::replay(&case).await.unwrap();
        let first_scheduler = first.scheduler.as_ref().unwrap().clone();
        let second_scheduler = second.scheduler.as_ref().unwrap().clone();
        let before = second_scheduler.trace();
        first.step(start("run")).await.unwrap();
        assert_eq!(before, second_scheduler.trace());
        second.step(start("run")).await.unwrap();
        assert_eq!(first_scheduler.trace(), second_scheduler.trace());
        let trace = first_scheduler.trace();
        assert!(
            trace
                .iter()
                .any(|event| matches!(event, Event::Decision { .. }))
        );
        for event in &trace {
            if let Event::Decision { runnable, chosen } = event {
                assert!(runnable.contains(chosen));
                assert!(runnable.windows(2).all(
                    |pair| (&pair[0].task, pair[0].ordinal) < (&pair[1].task, pair[1].ordinal)
                ));
            }
            if let Event::Complete { completion, .. } = event {
                assert!(completion.fault.is_none());
            }
        }
        for pair in trace.windows(2) {
            if let Event::HintSend(hint) = &pair[0] {
                assert_eq!(&pair[1], &Event::HintDeliver(hint.clone()));
            }
        }
        first.shutdown().await.unwrap();
        second.shutdown().await.unwrap();
    });
}

// Feature: conformance-harness, Property 1
// Logical inputs fix all observations despite fresh hashes and reversed child launches.
proptest! {
    #![proptest_config(ProptestConfig::with_cases(100))]
    #[test]
    fn generated_execution_ignores_host_order(
        example in 0usize..8,
        seed in any::<u64>(),
        choices in prop::collection::vec(any::<u32>(), 0..80),
        eager in any::<bool>(),
        standalone in any::<bool>(),
    ) {
        run_paused(async move || {
            let mut scenarios = examples();
            scenarios.push(overlap());
            scenarios.push(retired_queues());
            let mut scenario = scenarios.remove(example);
            scenario.setup.mode.eager_activities = eager;
            scenario.setup.mode.standalone_activities = standalone;
            let mut case = ReplayCase::new(scenario, seed);
            case.choices = choices;
            let first = replay_host(&case, false).await;
            let second = replay_host(&case, true).await;
            let expected_runs = match example {
                3 => 2,
                7 => 0,
                _ => 1,
            };
            prop_assert_eq!(first.stored_histories.as_object().unwrap().len(), expected_runs);
            prop_assert_eq!(first, second);
            Ok(())
        })?;
    }
}

fn equal_timers(reverse: bool) -> Scenario {
    let mut case = scenario();
    let mut timers = ["z", "a"]
        .map(|name| {
            let mut command = timer();
            let Some(command::command::Attributes::StartTimerCommandAttributes(timer)) =
                &mut command.attributes
            else {
                unreachable!()
            };
            timer.timer_id = name.into();
            command
        })
        .to_vec();
    if reverse {
        timers.reverse();
    }
    case.steps = vec![
        start("run"),
        poll("workflow", TaskKind::Workflow),
        settled("workflow"),
        respond("workflow", timers),
        Step::Advance {
            by: Advance::Duration { nanos: 5 * SECOND },
        },
        Step::Pass {
            pass: PassKind::Timers,
        },
    ];
    case
}

#[test]
fn equal_timer_deadlines_ignore_insertion_order() {
    run_paused(async || {
        // Tokeira currently orders equal deadlines by timer ID. Temporal orders by
        // started-event ID (service/history/workflow/timer_sequence.go,
        // TimerSequenceIDs.Less @ v1.31.0); keep that difference visible.
        for reverse in [false, true] {
            let case = ReplayCase::new(equal_timers(reverse), 27);
            let execution = replay_host(&case, reverse).await;
            assert!(execution.error.is_none());
            let fired: Vec<_> = execution
                .history
                .iter()
                .filter_map(|event| match &event.attributes {
                    Some(
                        tokeira_proto::history::history_event::Attributes::TimerFiredEventAttributes(
                            timer,
                        ),
                    ) => Some(timer.timer_id.as_str()),
                    _ => None,
                })
                .collect();
            assert_eq!(fired, ["a", "z"]);
            assert_eq!(execution, replay_host(&case, !reverse).await);
        }
    });
}

fn retired_queues() -> Scenario {
    let mut case = scenario();
    case.key = "retired-queues".into();
    case.setup.queues.extend(["z", "a", "m"].map(|name| Queue {
        namespace: "default".into(),
        name: name.into(),
        kind: TaskKind::Workflow,
    }));
    case.steps = vec![
        Step::Overlap {
            actions: ["z", "a", "m"]
                .map(|name| {
                    let mut step = poll(name, TaskKind::Workflow);
                    if let Step::Poll {
                        queue, deadline_ns, ..
                    } = &mut step
                    {
                        *queue = name.into();
                        *deadline_ns = 5 * SECOND;
                    }
                    step
                })
                .into(),
        },
        Step::Advance {
            by: Advance::Duration { nanos: 5 * SECOND },
        },
        Step::Advance {
            by: Advance::Duration { nanos: 31 * SECOND },
        },
        Step::Pass {
            pass: PassKind::Discovery,
        },
    ];
    case
}

#[test]
fn retired_queue_notifications_ignore_host_order() {
    run_paused(async || {
        let case = ReplayCase::new(retired_queues(), 30);
        let first = replay_host(&case, false).await;
        assert!(first.error.is_none(), "{:?}", first.error);
        assert_eq!(first, replay_host(&case, true).await);
    });
}

fn bounded_overlap(children: usize) -> ReplayCase {
    let mut scenario = overlap();
    let Step::Overlap { actions } = &mut scenario.steps[1] else {
        unreachable!()
    };
    for index in 2..children {
        actions.push(call(
            &format!("signal-{index}"),
            RpcRequest::SignalWorkflowExecution(api::SignalWorkflowExecutionRequest {
                namespace: "default".into(),
                workflow_execution: Some(common::WorkflowExecution {
                    workflow_id: "run".into(),
                    run_id: String::new(),
                }),
                signal_name: format!("signal-{index}"),
                ..Default::default()
            }),
        ));
    }
    let mut case = ReplayCase::new(scenario, 81);
    case.schedule_bounds = Some(crate::replay::ScheduleBounds {
        max_choices: 32,
        max_runs: 1000,
    });
    case
}

#[test]
fn exhaustive_schedules_visit_every_alternative_once() {
    run_paused(async || {
        let case = bounded_overlap(2);
        let exploration = exploration::exhaustive(&case).await.unwrap();
        assert!(exploration.result.is_ok(), "{:?}", exploration.result);
        let mut leaves = BTreeSet::new();
        let mut branches = BTreeMap::<
            Vec<u32>,
            (
                Vec<tokeira_runtime::test_hooks::OperationKey>,
                BTreeSet<u32>,
            ),
        >::new();
        for run in &exploration.runs {
            assert!(run.result.is_ok());
            assert!(leaves.insert(run.case.choices.clone()));
            let mut prefix = vec![];
            for event in &run.trace {
                if let Event::Decision { runnable, chosen } = event {
                    if runnable.len() == 1 {
                        continue;
                    }
                    let choice = runnable.iter().position(|key| key == chosen).unwrap() as u32;
                    let (eligible, visited) = branches
                        .entry(prefix.clone())
                        .or_insert((runnable.clone(), BTreeSet::new()));
                    assert_eq!(eligible, runnable);
                    visited.insert(choice);
                    prefix.push(choice);
                }
            }
            assert_eq!(prefix, run.case.choices);
        }
        assert!(leaves.len() > 1);
        for (eligible, visited) in branches.values() {
            assert_eq!(*visited, (0..eligible.len() as u32).collect());
        }
        assert_eq!(exploration.runs.len(), 50);
    });
}

#[test]
fn schedule_bounds_never_claim_exhaustive_completion() {
    run_paused(async || {
        let mut case = bounded_overlap(2);
        case.schedule_bounds.as_mut().unwrap().max_choices = 0;
        let exhausted = exploration::exhaustive(&case).await.unwrap();
        let error = exhausted.result.unwrap_err();
        assert_eq!(error.class, FailureClass::Incomplete);
        assert_eq!(error.message, "schedule choice bound exhausted");
        assert_eq!(exhausted.runs.len(), 1);
        assert!(exhausted.runs[0].result.is_err());
        case.schedule_bounds = Some(crate::replay::ScheduleBounds {
            max_choices: 32,
            max_runs: 1,
        });
        let exhausted = exploration::exhaustive(&case).await.unwrap();
        assert_eq!(exhausted.runs.len(), 1);
        assert!(exhausted.runs[0].result.is_ok());
        let error = exhausted.result.unwrap_err();
        assert_eq!(error.class, FailureClass::Incomplete);
        assert_eq!(error.message, "schedule run bound exhausted");
    });
}

#[test]
fn priority_samples_replay_without_the_sampler() {
    run_paused(async || {
        let case = bounded_overlap(4);
        let mut vectors = BTreeSet::new();
        for seed in 0..8 {
            let sampled = exploration::sample(&case, seed, 4, 20).await.unwrap();
            assert!(sampled.result.is_ok(), "{:?}", sampled.result);
            assert!(!sampled.case.choices.is_empty());
            vectors.insert(sampled.case.choices.clone());
            assert_eq!(
                sampled,
                exploration::sample(&case, seed, 4, 20).await.unwrap()
            );
            assert_eq!(sampled, exploration::replay(&sampled.case).await.unwrap());
        }
        assert!(vectors.len() > 1);
    });
}

#[test]
fn exploration_bounds_are_optional_in_old_text_and_strict_when_present() {
    on_cluster_stack(|| {
        let old = ReplayCase::new(scenario(), 0).to_text().unwrap();
        assert!(!old.contains("schedule_bounds"));
        assert_eq!(ReplayCase::from_text(&old).unwrap().schedule_bounds, None);
        let case = bounded_overlap(2);
        assert_eq!(
            case,
            ReplayCase::from_text(&case.to_text().unwrap()).unwrap()
        );
        let mut invalid = serde_json::to_value(case).unwrap();
        invalid["schedule_bounds"]["unknown"] = 1.into();
        assert!(ReplayCase::from_text(&invalid.to_string()).is_err());
    });
}

#[test]
fn exploration_requires_bounds_and_singletons_do_not_spend_choices() {
    run_paused(async || {
        let mut case = ReplayCase::new(scenario(), 1);
        assert_eq!(
            exploration::exhaustive(&case).await.unwrap_err().class,
            FailureClass::Input
        );
        case.schedule_bounds = Some(crate::replay::ScheduleBounds {
            max_choices: 0,
            max_runs: 1,
        });
        let explored = exploration::exhaustive(&case).await.unwrap();
        assert!(explored.result.is_ok());
        assert_eq!(explored.runs.len(), 1);
        assert!(explored.runs[0].case.choices.is_empty());
        case.schedule_bounds.as_mut().unwrap().max_runs = 0;
        let exhausted = exploration::exhaustive(&case).await.unwrap();
        assert_eq!(
            exhausted.result.unwrap_err().class,
            FailureClass::Incomplete
        );
        assert!(exhausted.runs.is_empty());
        assert_eq!(
            exploration::sample(&case, 0, 1, 0).await.unwrap_err().class,
            FailureClass::Input
        );
    });
}
