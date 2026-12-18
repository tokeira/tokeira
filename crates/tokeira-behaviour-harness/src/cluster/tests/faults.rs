//! Recorded interventions must both happen and replay at their actual boundaries.

use super::*;
use crate::replay::FaultChoice;
use scheduler::faults::{Effect, Followup, named};
use tokeira_runtime::test_hooks::{OperationKey, Rediscovery, StoreOutcome};

fn retry_start(handle: &str) -> Step {
    let Step::Call { mut call } = start("run") else {
        unreachable!()
    };
    call.handle = handle.into();
    let RpcRequest::StartWorkflowExecution(request) = &mut call.request else {
        unreachable!()
    };
    request.request_id = "same-start".into();
    Step::Call { call }
}

fn retry_case(seed: u64) -> ReplayCase {
    let mut scenario = scenario();
    scenario.steps = vec![retry_start("first"), retry_start("retry")];
    ReplayCase::new(scenario, seed)
}

fn commit_key(trace: &[Event]) -> OperationKey {
    trace
        .iter()
        .find_map(|event| match event {
            Event::Enter(call) if call.method == "commit_transition_for_bundle" => {
                Some(call.key.clone())
            }
            _ => None,
        })
        .unwrap()
}

async fn with_store_fault(mut case: ReplayCase, fault: &str) -> ReplayCase {
    let baseline = exploration::replay(&case).await.unwrap();
    assert!(baseline.result.is_ok(), "{:?}", baseline.result);
    case.fault_choices = vec![FaultChoice {
        operation: named("store", &commit_key(&baseline.trace)),
        fault: fault.into(),
    }];
    case
}

async fn assert_replay(case: &ReplayCase) -> exploration::Run {
    let first = exploration::replay(case).await.unwrap();
    assert_eq!(
        first.trace,
        serde_json::from_str::<Vec<Event>>(&serde_json::to_string(&first.trace).unwrap()).unwrap()
    );
    let recorded = ReplayCase::from_text(&first.case.to_text().unwrap()).unwrap();
    let mut reversed = TestCluster::replay(&recorded).await.unwrap();
    reversed.reverse_host = true;
    assert_eq!(
        first,
        exploration::execute(&recorded, reversed).await.unwrap()
    );
    first
}

#[test]
fn claimed_lost_reply_on_a_refused_attempt_stays_zero() {
    on_cluster_stack(|| {
        let key = OperationKey {
            task: TaskKey::root("refused"),
            ordinal: 0,
        };
        let choice = FaultChoice {
            operation: named("store", &key),
            fault: "ambiguous-after-apply".into(),
        };
        let scheduler = Scheduler::new(vec![]).with_faults(&[choice]).unwrap();
        let call = tokeira_runtime::test_hooks::StoreCall {
            origin: Some(key.task.clone()),
            declared_runs: Vec::new(),
            participants_known: true,
            repository: "RunRepository".into(),
            method: "commit_transition".into(),
            key,
            access: tokeira_runtime::test_hooks::StoreAccess::Write(vec![
                tokeira_runtime::test_hooks::WriteDomain::RunState,
            ]),
            resources: vec![],
        };
        let mut completion =
            tokeira_runtime::test_hooks::repository::completion(StoreOutcome::Conflict);
        completion.fault = Some(tokeira_runtime::test_hooks::StoreFault::AmbiguousAfterApply);
        scheduler.after(&call, &completion);
        assert_eq!(
            scheduler.check_faults().unwrap_err().class,
            FailureClass::Incomplete
        );
    });
}

#[test]
fn a_read_guard_does_not_count_as_an_overtaking_write() {
    on_cluster_stack(|| {
        let original = tokeira_types::RunKey(Default::default());
        let other = tokeira_types::RunKey("00000000-0000-0000-0000-000000000001".parse().unwrap());
        let key = OperationKey {
            task: TaskKey::root("late"),
            ordinal: 0,
        };
        let choice = FaultChoice {
            operation: named("store", &key),
            fault: "late-landing".into(),
        };
        let scheduler = Scheduler::new(vec![])
            .with_faults(std::slice::from_ref(&choice))
            .unwrap();
        let call = tokeira_runtime::test_hooks::StoreCall {
            origin: Some(key.task.clone()),
            declared_runs: Vec::new(),
            participants_known: true,
            repository: "RunRepository".into(),
            method: "commit_transition".into(),
            key,
            access: tokeira_runtime::test_hooks::StoreAccess::Write(vec![
                tokeira_runtime::test_hooks::WriteDomain::RunState,
            ]),
            resources: vec![tokeira_runtime::test_hooks::ResourceKey::Run(original)],
        };
        let mut timeout = tokeira_runtime::test_hooks::repository::completion(StoreOutcome::Error);
        timeout.fault = Some(tokeira_runtime::test_hooks::StoreFault::LateLanding);
        timeout.returned_error = Some("timeout".into());
        scheduler.after(&call, &timeout);
        let mut guarded = call.clone();
        guarded.key.ordinal = 1;
        guarded
            .resources
            .push(tokeira_runtime::test_hooks::ResourceKey::Run(other));
        let mut applied =
            tokeira_runtime::test_hooks::repository::completion(StoreOutcome::Applied);
        applied.applied_runs = vec![tokeira_runtime::test_hooks::AppliedRun {
            run: other,
            transition_seq: tokeira_types::TransitionSeq(1),
        }];
        scheduler.after(&guarded, &applied);
        applied.applied_runs[0].run = original;
        applied.fault = Some(tokeira_runtime::test_hooks::StoreFault::LateLanding);
        scheduler.record(Event::LateComplete {
            call,
            completion: applied,
        });
        let counts = scheduler.fault_counts(&[choice]).unwrap();
        assert_eq!(
            counts[0].followups,
            [(
                2,
                Followup::LateOrder {
                    intervening_commits: 1,
                    same_run_commits: 0
                }
            )]
        );
    });
}

#[test]
fn fault_choice_domains_are_disjoint_and_malformed_choices_are_input_errors() {
    on_cluster_stack(|| {
        let key = OperationKey {
            task: TaskKey::root("task"),
            ordinal: 0,
        };
        assert_ne!(named("store", &key), named("hint", &key));
        for choice in [
            FaultChoice {
                operation: "hint:null".into(),
                fault: "drop".into(),
            },
            FaultChoice {
                operation: named("store", &key),
                fault: "drop".into(),
            },
            FaultChoice {
                operation: named("hint", &key),
                fault: "serialization-conflict".into(),
            },
        ] {
            assert_eq!(
                Scheduler::new(vec![])
                    .with_faults(&[choice])
                    .unwrap_err()
                    .class,
                FailureClass::Input
            );
        }
        let choice = FaultChoice {
            operation: named("hint", &key),
            fault: "drop".into(),
        };
        assert_eq!(
            Scheduler::new(vec![])
                .with_faults(&[choice.clone(), choice])
                .unwrap_err()
                .class,
            FailureClass::Input
        );
    });
}

#[test]
fn recorded_store_faults_apply_once_and_count_where_they_happen() {
    run_paused(async || {
        for fault in [
            "serialization-conflict",
            "timeout-before-apply",
            "ambiguous-after-apply",
            "late-landing",
        ] {
            let case = with_store_fault(retry_case(91), fault).await;
            let run = assert_replay(&case).await;
            assert!(run.result.is_ok(), "{fault}: {:?}", run.result);
            assert_eq!(run.faults.len(), 1);
            if fault == "serialization-conflict" {
                assert!(
                    run.faults[0].followups.iter().any(|(_, followup)| matches!(
                        followup,
                        Followup::RetryAttempt(StoreOutcome::Applied)
                    )),
                    "{:?}",
                    run.faults
                );
            } else if fault == "ambiguous-after-apply" {
                // A repeated Start request ID returns the existing execution:
                // service/history/api/startworkflow/api.go, Starter.handleConflict @ v1.31.0.
                assert!(
                    run.faults[0].followups.iter().any(|(_, followup)| matches!(
                        followup,
                        Followup::RetryCall {
                            acknowledged: true,
                            commits: 0
                        }
                    )),
                    "{:?}",
                    run.faults
                );
            }
            let applied: Vec<_> = run
                .trace
                .iter()
                .filter_map(|event| match event {
                    Event::Complete { completion, .. } | Event::LateComplete { completion, .. }
                        if !completion.applied_runs.is_empty() =>
                    {
                        Some(completion)
                    }
                    _ => None,
                })
                .collect();
            assert_eq!(applied.len(), 1, "{fault}");
            let effects: Vec<_> = run.faults[0]
                .effects
                .iter()
                .map(|(_, effect)| effect)
                .collect();
            match fault {
                "serialization-conflict" => {
                    assert_eq!(effects, [&Effect::Prevented(StoreOutcome::Conflict)])
                }
                "timeout-before-apply" => {
                    assert_eq!(effects, [&Effect::Prevented(StoreOutcome::Error)])
                }
                "ambiguous-after-apply" => assert_eq!(effects, [&Effect::ReplyLost]),
                _ => assert_eq!(
                    effects,
                    [
                        &Effect::TimedOutWithAttemptHeld,
                        &Effect::Landed(StoreOutcome::Applied)
                    ]
                ),
            }
            let returns: Vec<_> = run
                .trace
                .iter()
                .filter_map(|event| match event {
                    Event::Return {
                        result: Ok(reply), ..
                    } => Some(reply),
                    _ => None,
                })
                .collect();
            assert!(
                returns.last().unwrap().outcome.is_ok(),
                "retry must acknowledge the one durable effect"
            );
        }
    });
}

#[test]
fn unused_refused_and_synchronous_fault_choices_cannot_pass() {
    run_paused(async || {
        let mut case = retry_case(92);
        let baseline = exploration::replay(&case).await.unwrap();
        for method in ["load_run", "commit_concurrency_ceiling"] {
            let key = baseline
                .trace
                .iter()
                .find_map(|event| match event {
                    Event::Enter(call) if call.method == method => Some(call.key.clone()),
                    _ => None,
                })
                .unwrap();
            case.fault_choices = vec![FaultChoice {
                operation: named("store", &key),
                fault: "ambiguous-after-apply".into(),
            }];
            let result = if method == "commit_concurrency_ceiling" {
                let result = exploration::replay(&case).await.unwrap_err();
                assert_eq!(
                    result,
                    exploration::replay(&ReplayCase::from_text(&case.to_text().unwrap()).unwrap())
                        .await
                        .unwrap_err()
                );
                result
            } else {
                assert_replay(&case).await.result.unwrap_err()
            };
            assert_eq!(result.class, FailureClass::Input);
        }
        case.fault_choices = vec![FaultChoice {
            operation: named(
                "store",
                &OperationKey {
                    task: TaskKey::root("absent"),
                    ordinal: 0,
                },
            ),
            fault: "timeout-before-apply".into(),
        }];
        let result = assert_replay(&case).await.result.unwrap_err();
        assert_eq!(result.class, FailureClass::Incomplete);
        assert!(result.message.contains("never took effect"));
    });
}

#[test]
fn recorded_hints_delay_drop_deliver_and_refuse_acquisition_only_drop() {
    run_paused(async || {
        let mut case = retry_case(93);
        let baseline = exploration::replay(&case).await.unwrap();
        let hints: Vec<_> = baseline
            .trace
            .iter()
            .filter_map(|event| match event {
                Event::HintSend(hint) => Some(hint),
                _ => None,
            })
            .collect();
        let droppable = hints
            .iter()
            .find(|h| !matches!(h.rediscovery, Rediscovery::AcquisitionOnly(_)))
            .unwrap();
        let key = |h: &tokeira_runtime::test_hooks::Hint| OperationKey {
            task: h.task.clone().unwrap(),
            ordinal: h.occurrence.unwrap(),
        };
        for (choice, expected) in [
            ("delay", Effect::Delayed),
            ("drop", Effect::Dropped),
            ("deliver", Effect::Delivered),
        ] {
            case.fault_choices = vec![FaultChoice {
                operation: named("hint", &key(droppable)),
                fault: choice.into(),
            }];
            let run = assert_replay(&case).await;
            assert!(run.result.is_ok(), "{:?}", run.result);
            assert_eq!(run.faults[0].effects[0].1, expected);
            if choice == "delay" {
                assert_eq!(run.faults[0].effects[1].1, Effect::Delivered);
                assert!(matches!(
                    run.trace[run.faults[0].effects[1].0 - 1],
                    Event::Decision { .. }
                ));
            }
        }
        case = retry_case(93);
        case.scenario.steps.extend([
            call(
                "terminate",
                RpcRequest::TerminateWorkflowExecution(api::TerminateWorkflowExecutionRequest {
                    namespace: "default".into(),
                    workflow_execution: Some(common::WorkflowExecution {
                        workflow_id: "run".into(),
                        run_id: String::new(),
                    }),
                    ..Default::default()
                }),
            ),
            call(
                "delete",
                RpcRequest::DeleteWorkflowExecution(api::DeleteWorkflowExecutionRequest {
                    namespace: "default".into(),
                    workflow_execution: Some(common::WorkflowExecution {
                        workflow_id: "run".into(),
                        run_id: String::new(),
                    }),
                }),
            ),
        ]);
        let baseline = exploration::replay(&case).await.unwrap();
        let acquisition = baseline
            .trace
            .iter()
            .find_map(|event| match event {
                Event::HintSend(hint)
                    if matches!(hint.rediscovery, Rediscovery::AcquisitionOnly(_)) =>
                {
                    Some(hint)
                }
                _ => None,
            })
            .unwrap();
        case.fault_choices = vec![FaultChoice {
            operation: named("hint", &key(acquisition)),
            fault: "drop".into(),
        }];
        assert_eq!(
            assert_replay(&case).await.result.unwrap_err().class,
            FailureClass::Input
        );
        case.fault_choices[0].fault = "delay".into();
        assert!(assert_replay(&case).await.result.is_ok());
    });
}

fn overlapping_signals(seed: u64) -> ReplayCase {
    let mut scenario = scenario();
    scenario.steps = vec![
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
                            request_id: name.into(),
                            ..Default::default()
                        }),
                    )
                })
                .into(),
        },
    ];
    ReplayCase::new(scenario, seed)
}

#[test]
fn late_attempt_can_lose_to_a_newer_write_in_the_runnable_set() {
    run_paused(async || {
        let mut case = overlapping_signals(94);
        let baseline = exploration::replay(&case).await.unwrap();
        let key = baseline
            .trace
            .iter()
            .filter_map(|event| match event {
                Event::Complete { call, completion } if !completion.applied_runs.is_empty() => {
                    Some(call.key.clone())
                }
                _ => None,
            })
            .nth(1)
            .unwrap();
        case.fault_choices = vec![FaultChoice {
            operation: named("store", &key),
            fault: "late-landing".into(),
        }];
        let mut found = false;
        for choice in 0..8 {
            case.choices = vec![choice; 100];
            let run = exploration::replay(&case).await.unwrap();
            assert!(run.result.is_ok(), "{:?}", run.result);
            if run.faults[0]
                .effects
                .iter()
                .any(|(_, effect)| *effect == Effect::Landed(StoreOutcome::Conflict))
            {
                let timeout = run.faults[0].effects[0].0;
                let late = run.faults[0].effects[1].0;
                assert!(run.trace[timeout + 1..late].iter().any(|event| matches!(event, Event::Complete { completion, .. } if !completion.applied_runs.is_empty())));
                assert_eq!(run, assert_replay(&run.case).await);
                found = true;
                break;
            }
        }
        assert!(found, "a held attempt must compete with newer writes");
    });
}

#[test]
fn exhaustive_and_sampled_fault_schedules_keep_explicit_choices() {
    run_paused(async || {
        let mut case = with_store_fault(retry_case(95), "late-landing").await;
        case.schedule_bounds = Some(crate::replay::ScheduleBounds {
            max_choices: 32,
            max_runs: 1000,
        });
        let all = exploration::exhaustive(&case).await.unwrap();
        assert!(all.result.is_ok(), "{:?}", all.result);
        for run in all.runs {
            assert_eq!(run, assert_replay(&run.case).await);
        }
        for seed in 0..3 {
            let run = exploration::sample(&case, seed, 2, 8).await.unwrap();
            assert_eq!(run, assert_replay(&run.case).await);
        }
    });
}

#[test]
fn unchosen_late_attempt_is_cancelled_and_replays_as_never_landed() {
    run_paused(async || {
        let mut case = overlapping_signals(96);
        let baseline = exploration::replay(&case).await.unwrap();
        let key = baseline
            .trace
            .iter()
            .filter_map(|event| match event {
                Event::Complete { call, completion } if !completion.applied_runs.is_empty() => {
                    Some(call.key.clone())
                }
                _ => None,
            })
            .nth(1)
            .unwrap();
        case.fault_choices = vec![FaultChoice {
            operation: named("store", &key),
            fault: "late-landing".into(),
        }];
        let full = exploration::replay(&case).await.unwrap();
        let mut held = false;
        let mut depth = 0;
        let mut bound = None;
        for event in &full.trace {
            if matches!(event, Event::LateHeld(_)) {
                held = true;
            }
            if let Event::Decision { runnable, .. } = event
                && runnable.len() > 1
            {
                if held {
                    bound = Some(depth);
                    break;
                }
                depth += 1;
            }
        }
        case.schedule_bounds = Some(crate::replay::ScheduleBounds {
            max_choices: bound.expect("late attempt competes with another runnable"),
            max_runs: 1,
        });
        let run = assert_replay(&case).await;
        assert_eq!(run.result.unwrap_err().class, FailureClass::Incomplete);
        assert_eq!(run.faults[0].effects.last().unwrap().1, Effect::NeverLanded);
        assert!(
            !run.trace
                .iter()
                .any(|event| matches!(event, Event::LateComplete { .. }))
        );
    });
}

#[test]
fn dropped_offer_counts_rediscovery_at_the_actual_pass_step() {
    run_paused(async || {
        let mut scenario = scenario();
        scenario.steps = vec![
            start("run"),
            poll("initial", TaskKind::Workflow),
            settled("initial"),
            respond("initial", vec![]),
            poll("waiting", TaskKind::Workflow),
            signal("run"),
            Step::Advance {
                by: Advance::Duration { nanos: 6 * SECOND },
            },
            Step::Pass {
                pass: PassKind::Discovery,
            },
            poll("found", TaskKind::Workflow),
        ];
        let mut case = ReplayCase::new(scenario, 97);
        let baseline = exploration::replay(&case).await.unwrap();
        let signal = baseline.trace.iter().position(|event| matches!(event, Event::Invoke { request, .. } if matches!(request.as_ref(), RpcRequest::SignalWorkflowExecution(_)))).unwrap();
        let hint = baseline.trace[signal..]
            .iter()
            .find_map(|event| match event {
                Event::HintSend(hint) if hint.kind == "workflow_poller" => Some(hint),
                _ => None,
            })
            .unwrap();
        case.fault_choices = vec![FaultChoice {
            operation: named(
                "hint",
                &OperationKey {
                    task: hint.task.clone().unwrap(),
                    ordinal: hint.occurrence.unwrap(),
                },
            ),
            fault: "drop".into(),
        }];
        let run = assert_replay(&case).await;
        assert!(run.result.is_ok(), "{:?}", run.result);
        assert!(
            run.faults[0].followups.iter().any(|(_, followup)| matches!(
                followup,
                Followup::Rediscovered {
                    pass: PassKind::Discovery,
                    ..
                }
            )),
            "{:?}",
            run.faults
        );
    });
}

// Feature: conformance-harness, Property 1
// Recorded faults and runnable deliveries fix effects and counts across fresh stacks.
proptest! {
    #![proptest_config(ProptestConfig::with_cases(100))]
    #[test]
    fn generated_fault_and_hint_choices_replay_exactly(
        seed in any::<u64>(),
        choices in prop::collection::vec(any::<u32>(), 0..40),
        fault in 0usize..4,
        delivery in 0usize..3,
    ) {
        run_paused(async move || {
            let mut case = retry_case(seed);
            case.scenario.steps.push(overlapping_signals(seed).scenario.steps.pop().unwrap());
            case.choices = choices;
            let names = ["serialization-conflict", "timeout-before-apply", "ambiguous-after-apply", "late-landing"];
            case = with_store_fault(case, names[fault]).await;
            let stores = exploration::replay(&case).await.unwrap();
            let hint = stores.trace.iter().find_map(|event| match event {
                Event::HintSend(hint) if !matches!(hint.rediscovery, Rediscovery::AcquisitionOnly(_)) => Some(hint),
                _ => None,
            }).unwrap();
            let key = OperationKey { task: hint.task.clone().unwrap(), ordinal: hint.occurrence.unwrap() };
            case.fault_choices.push(FaultChoice { operation: named("hint", &key), fault: ["deliver", "delay", "drop"][delivery].into() });
            let run = assert_replay(&case).await;
            assert!(run.result.is_ok(), "{:?}", run.result);
            assert_eq!(run.faults.len(), 2);
        });
    }
}
