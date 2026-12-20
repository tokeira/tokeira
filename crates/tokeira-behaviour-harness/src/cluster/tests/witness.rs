//! Checked traces come from complete scheduled stacks, including bounded failures.

use super::*;
use crate::{
    cluster::witness::{Owner, Point, check},
    error::WitnessRule,
    replay::FaultChoice,
};
use tokeira_runtime::test_hooks::{StoreCall, StoreCompletion, StoreFault, StoreOutcome};

#[test]
fn recorded_examples_have_fixed_commits_and_admissible_observations() {
    run_paused(async || {
        for scenario in examples() {
            let name = scenario.key.clone();
            for (eager, standalone) in [(false, false), (true, false), (false, true), (true, true)]
            {
                for choices in [Vec::new(), vec![u32::MAX; 100]] {
                    let mut case = ReplayCase::new(scenario.clone(), 123);
                    case.choices = choices;
                    case.scenario.setup.mode.eager_activities = eager;
                    case.scenario.setup.mode.standalone_activities = standalone;
                    case.mode = case.scenario.setup.mode.clone();
                    let run = exploration::replay(&case).await.unwrap();
                    assert_eq!(run.witness, check(&run.trace));
                    let witness = run
                        .witness
                        .unwrap_or_else(|error| panic!("{name}: {error:?}"));
                    assert!(
                        witness
                            .commits
                            .windows(2)
                            .all(|pair| pair[0].at < pair[1].at)
                    );
                    assert!(witness.observations.iter().all(
                        |observation| match &observation.point {
                            Point::Cuts(cuts) => !cuts.is_empty(),
                            Point::Recorded { .. } => !observation.versions.is_empty(),
                        }
                    ));
                }
            }
        }
    });
}

async fn recorded(steps: Vec<Step>) -> exploration::Run {
    let mut case = scenario();
    case.steps = steps;
    let run = exploration::replay(&ReplayCase::new(case, 321))
        .await
        .unwrap();
    assert!(run.result.is_ok(), "{:?}", run.result);
    assert!(run.witness.is_ok(), "{:?}", run.witness);
    run
}

fn reject_as(trace: &[Event], rule: WitnessRule) {
    let error = check(trace).unwrap_err();
    assert_eq!(error.class, FailureClass::Witness);
    assert_eq!(error.witness_rule, Some(rule), "{error}");
    assert_eq!(
        error,
        serde_json::from_str(&serde_json::to_string(&error).unwrap()).unwrap()
    );
}

fn applications(trace: &[Event]) -> Vec<(StoreCall, StoreCompletion)> {
    trace
        .iter()
        .filter_map(|event| match event {
            Event::Complete { call, completion } if !completion.applied_runs.is_empty() => {
                Some((call.clone(), completion.clone()))
            }
            _ => None,
        })
        .collect()
}

fn concurrent_entries(commits: &[(StoreCall, StoreCompletion)]) -> Vec<Event> {
    commits
        .iter()
        .map(|(call, _)| Event::Enter(call.clone()))
        .chain(commits.iter().map(|(call, completion)| Event::Complete {
            call: call.clone(),
            completion: completion.clone(),
        }))
        .collect()
}

#[test]
fn mutation_order_retry_pre_apply_and_acknowledged_effect_are_distinct_rules() {
    run_paused(async || {
        let run = recorded(vec![start("run"), signal("run")]).await;
        let commits = applications(&run.trace);
        assert_eq!(commits.len(), 2);
        let baseline = concurrent_entries(&commits);
        check(&baseline).unwrap();
        let mut swapped = baseline.clone();
        swapped.swap(2, 3);
        reject_as(&swapped, WitnessRule::MutationOrder);

        let (mut retry, mut receipt) = commits[0].clone();
        retry.key.ordinal += 10000;
        receipt.applied_runs[0].transition_seq = commits[1].1.applied_runs[0].transition_seq.next();
        let mut duplicated = baseline.clone();
        duplicated.extend([
            Event::Enter(retry.clone()),
            Event::Complete {
                call: retry,
                completion: receipt,
            },
        ]);
        reject_as(&duplicated, WitnessRule::Retry);

        for fault in [
            StoreFault::SerializationConflict,
            StoreFault::TimeoutBeforeApply,
        ] {
            let mut pre_apply = baseline.clone();
            let Event::Complete { completion, .. } = &mut pre_apply[2] else {
                unreachable!()
            };
            completion.fault = Some(fault);
            reject_as(&pre_apply, WitnessRule::PreApply);
        }
        let mut missing_effect = run.trace.clone();
        let receipt = missing_effect
            .iter_mut()
            .find_map(|event| match event {
                Event::Complete { completion, .. } if !completion.applied_runs.is_empty() => {
                    Some(completion)
                }
                _ => None,
            })
            .unwrap();
        receipt.applied_runs.clear();
        reject_as(&missing_effect, WitnessRule::AcknowledgedEffect);
    });
}

#[test]
fn read_intervals_and_current_versions_are_checked_but_snapshots_keep_their_versions() {
    run_paused(async || {
        let run = recorded(vec![start("run"), signal("run")]).await;
        let commits = applications(&run.trace);
        let mut current = run
            .trace
            .iter()
            .filter_map(|event| match event {
                Event::Complete { call, completion }
                    if call.method == "load_run" && !completion.read_versions.is_empty() =>
                {
                    Some((call.clone(), completion.clone()))
                }
                _ => None,
            })
            .next()
            .unwrap();
        current.0.key.ordinal += 10000;
        current.1.read_versions[0].transition_seq =
            Some(commits[0].1.applied_runs[0].transition_seq);
        let read_trace = |repository: &str, method: &str| {
            let mut call = current.0.clone();
            call.repository = repository.into();
            call.method = method.into();
            let mut trace = concurrent_entries(&commits);
            trace.extend([
                Event::Enter(call.clone()),
                Event::Complete {
                    call,
                    completion: current.1.clone(),
                },
            ]);
            trace
        };
        for method in ["load_run", "history_event_sequence"] {
            reject_as(
                &read_trace("RunRepository", method),
                WitnessRule::ReadVersion,
            );
        }
        let trace = read_trace("ProjectionLog", "read_page");
        let witness = check(&trace).unwrap();
        assert!(witness.observations.iter().any(|read| matches!(
            read.point,
            Point::Recorded {
                historical: true,
                ..
            }
        )));

        let mut moved = run.trace.clone();
        let read = moved.iter().rposition(|event| matches!(event, Event::Complete { call, completion } if call.method == "load_run" && !completion.read_versions.is_empty())).unwrap();
        let event = moved.remove(read);
        moved.push(event);
        reject_as(&moved, WitnessRule::ObservationPoint);
        let Event::Complete { call, completion } = moved.last_mut().unwrap() else {
            unreachable!()
        };
        completion.read_versions.clear();
        let key = call.key.clone();
        check(&moved).unwrap();
        let entry = moved
            .iter()
            .position(|event| matches!(event, Event::Enter(call) if call.key == key))
            .unwrap();
        let event = moved.remove(entry);
        moved.insert(moved.len() - 1, event);
        reject_as(&moved, WitnessRule::ObservationPoint);
    });
}

#[test]
fn atomic_pair_loses_neither_declared_participant() {
    run_paused(async || {
        let continuation = command::Command {
            command_type: CommandType::ContinueAsNewWorkflowExecution as i32,
            attributes: Some(
                command::command::Attributes::ContinueAsNewWorkflowExecutionCommandAttributes(
                    command::ContinueAsNewWorkflowExecutionCommandAttributes::default(),
                ),
            ),
            ..Default::default()
        };
        let run = recorded(vec![
            start("run"),
            poll("workflow", TaskKind::Workflow),
            settled("workflow"),
            respond("workflow", vec![continuation]),
        ])
        .await;
        let mut trace = run.trace.clone();
        let receipt = trace
            .iter_mut()
            .find_map(|event| match event {
                Event::Complete { completion, .. } if completion.applied_runs.len() > 1 => {
                    Some(completion)
                }
                _ => None,
            })
            .expect("continue-as-new commits its pair");
        receipt.applied_runs.pop();
        reject_as(&trace, WitnessRule::Atomicity);
    });
}

#[test]
fn guarded_pair_acknowledgement_requires_run_receipts() {
    run_paused(async || {
        let continuation = command::Command {
            command_type: CommandType::ContinueAsNewWorkflowExecution as i32,
            attributes: Some(
                command::command::Attributes::ContinueAsNewWorkflowExecutionCommandAttributes(
                    command::ContinueAsNewWorkflowExecutionCommandAttributes::default(),
                ),
            ),
            ..Default::default()
        };
        let run = recorded(vec![
            start("run"),
            poll("workflow", TaskKind::Workflow),
            settled("workflow"),
            respond("workflow", vec![continuation]),
        ])
        .await;
        let mut trace = run.trace;
        for event in &mut trace {
            if let Event::Enter(call) | Event::Complete { call, .. } = event
                && call.method == "commit_transition_pair"
            {
                call.method = "commit_outbound_transition_pair".into();
            }
        }
        check(&trace).unwrap();
        let receipt = trace
            .iter_mut()
            .find_map(|event| match event {
                Event::Complete { call, completion }
                    if call.method == "commit_outbound_transition_pair" =>
                {
                    Some(completion)
                }
                _ => None,
            })
            .expect("the guarded pair must acknowledge both runs");
        assert_eq!(receipt.outcome, StoreOutcome::Applied);
        assert_eq!(receipt.declared_runs.len(), 2);
        assert_eq!(receipt.applied_runs.len(), 2);
        receipt.applied_runs.clear();
        reject_as(&trace, WitnessRule::AcknowledgedEffect);
    });
}

#[test]
fn missing_origins_receipts_and_held_dispositions_are_witness_errors() {
    run_paused(async || {
        let run = recorded(vec![start("run")]).await;
        let commits = applications(&run.trace);
        let baseline = concurrent_entries(&commits);
        let mut missing = baseline.clone();
        for event in &mut missing {
            match event {
                Event::Enter(call) | Event::Complete { call, .. } => call.origin = None,
                _ => {}
            }
        }
        reject_as(&missing, WitnessRule::Origin);
        reject_as(&baseline[..1], WitnessRule::Records);
        reject_as(&baseline[1..], WitnessRule::Records);
        check(&[
            baseline[0].clone(),
            Event::Cancelled(commits[0].0.key.clone()),
        ])
        .unwrap();
        let mut held = baseline.clone();
        held.insert(1, Event::LateHeld(commits[0].0.clone()));
        reject_as(&held, WitnessRule::Records);
        let mut missing_return = run.trace.clone();
        missing_return.pop();
        reject_as(&missing_return, WitnessRule::Records);
    });
}

#[test]
fn unknown_participants_require_an_effect_or_uncertainty() {
    run_paused(async || {
        let run = recorded(vec![start("run")]).await;
        let (mut call, mut receipt) = applications(&run.trace).remove(0);
        call.participants_known = false;
        receipt.participants_known = false;
        let applied = vec![
            Event::Enter(call.clone()),
            Event::Complete {
                call: call.clone(),
                completion: receipt.clone(),
            },
        ];
        reject_as(&applied, WitnessRule::Participants);
        receipt.applied_runs.clear();
        receipt.outcome = StoreOutcome::Error;
        receipt.returned_error = Some("timeout".into());
        receipt.fault = Some(StoreFault::TimeoutBeforeApply);
        check(&[
            Event::Enter(call.clone()),
            Event::Complete {
                call: call.clone(),
                completion: receipt.clone(),
            },
        ])
        .unwrap();
        receipt.fault = None;
        reject_as(
            &[
                Event::Enter(call.clone()),
                Event::Complete {
                    call: call.clone(),
                    completion: receipt.clone(),
                },
            ],
            WitnessRule::Participants,
        );
        receipt.fault = Some(StoreFault::LateLanding);
        check(&[
            Event::Enter(call.clone()),
            Event::LateHeld(call.clone()),
            Event::Complete {
                call: call.clone(),
                completion: receipt,
            },
            Event::LateCancelled(call.key),
        ])
        .unwrap();
    });
}

#[test]
fn late_landing_can_follow_a_return_and_a_later_calls_commit() {
    run_paused(async || {
        let baseline = recorded(vec![start("run"), start("other")]).await;
        let first = applications(&baseline.trace)[0].0.key.clone();
        let mut case = baseline.case;
        case.fault_choices = vec![FaultChoice {
            operation: scheduler::faults::named("store", &first),
            fault: "late-landing".into(),
        }];
        let run = exploration::replay(&case).await.unwrap();
        let witness = run.witness.as_ref().unwrap();
        let late = witness.commits.iter().find(|commit| commit.late).unwrap();
        let later = witness
            .commits
            .iter()
            .find(|commit| !commit.late && !commit.receipt.applied_runs.is_empty())
            .unwrap();
        let interval = |owner: &Owner| {
            witness
                .intervals
                .iter()
                .find(|interval| &interval.owner == owner)
                .unwrap()
        };
        let first_interval = interval(&late.owner);
        let later_interval = interval(&later.owner);
        let timeout = run.trace.iter().find(|event| matches!(event, Event::Complete { call, completion } if call.key == first && completion.fault == Some(StoreFault::LateLanding))).unwrap().clone();
        let trace = vec![
            run.trace[first_interval.invocation].clone(),
            Event::Enter(late.call.clone()),
            Event::LateHeld(late.call.clone()),
            timeout,
            run.trace[first_interval.returned.unwrap()].clone(),
            run.trace[later_interval.invocation].clone(),
            Event::Enter(later.call.clone()),
            Event::Complete {
                call: later.call.clone(),
                completion: later.receipt.clone(),
            },
            run.trace[later_interval.returned.unwrap()].clone(),
            Event::LateComplete {
                call: late.call.clone(),
                completion: late.receipt.clone(),
            },
        ];
        let accepted = check(&trace).unwrap();
        assert!(accepted.commits.last().unwrap().late);
        assert!(
            accepted.ambiguities[0].applied_possible && accepted.ambiguities[0].unapplied_possible
        );
        let mut premature_success = trace.clone();
        let Event::Return {
            result: success, ..
        } = &trace[8]
        else {
            unreachable!()
        };
        let Event::Return { result, .. } = &mut premature_success[4] else {
            unreachable!()
        };
        *result = success.clone();
        reject_as(&premature_success, WitnessRule::AcknowledgedEffect);
        let mut ordinary = trace;
        ordinary.remove(3);
        ordinary.remove(2);
        let Event::LateComplete {
            call,
            mut completion,
        } = ordinary.pop().unwrap()
        else {
            unreachable!()
        };
        completion.fault = None;
        ordinary.push(Event::Complete { call, completion });
        reject_as(&ordinary, WitnessRule::RealTime);
        let Event::Complete { completion, .. } = ordinary.last_mut().unwrap() else {
            unreachable!()
        };
        completion.fault = Some(StoreFault::AmbiguousAfterApply);
        completion.returned_error = Some("reply lost".into());
        reject_as(&ordinary, WitnessRule::RealTime);
    });
}

#[test]
fn deletion_changes_current_absence_without_invalidating_retained_images() {
    run_paused(async || {
        let run = recorded(vec![
            start("run"),
            poll("workflow", TaskKind::Workflow),
            settled("workflow"),
            respond("workflow", vec![close()]),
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
        ])
        .await;
        let commits = applications(&run.trace);
        let removed = commits
            .iter()
            .find(|(call, _)| call.method == "delete_run_for_bundle")
            .unwrap();
        let mut trace = concurrent_entries(&commits);
        let (mut read, mut receipt) = run
            .trace
            .iter()
            .find_map(|event| match event {
                Event::Complete { call, completion } if call.method == "load_run" => {
                    Some((call.clone(), completion.clone()))
                }
                _ => None,
            })
            .unwrap();
        read.key.ordinal += 10000;
        receipt.read_versions[0].transition_seq = None;
        trace.extend([
            Event::Enter(read.clone()),
            Event::Complete {
                call: read.clone(),
                completion: receipt.clone(),
            },
        ]);
        check(&trace).unwrap();
        receipt.read_versions[0].transition_seq = Some(removed.1.applied_runs[0].transition_seq);
        *trace.last_mut().unwrap() = Event::Complete {
            call: read,
            completion: receipt,
        };
        reject_as(&trace, WitnessRule::ReadVersion);
    });
}

#[test]
fn multi_commit_reset_is_retained_without_assuming_a_public_contract() {
    run_paused(async || {
        let run = recorded(vec![
            start("run"),
            poll("workflow", TaskKind::Workflow),
            settled("workflow"),
            respond("workflow", vec![]),
            call(
                "reset",
                RpcRequest::ResetWorkflowExecution(api::ResetWorkflowExecutionRequest {
                    namespace: "default".into(),
                    workflow_execution: Some(common::WorkflowExecution {
                        workflow_id: "run".into(),
                        run_id: String::new(),
                    }),
                    workflow_task_finish_event_id: 4,
                    request_id: "reset".into(),
                    ..Default::default()
                }),
            ),
        ])
        .await;
        let witness = run.witness.unwrap();
        assert!(
            witness
                .commits
                .iter()
                .any(|commit| commit.call.method == "publish_prepared_run"
                    && commit.receipt.applied_runs.len() == 2)
        );
        assert!(!witness.multi_commit_calls.is_empty());
        for (task, positions) in witness.multi_commit_calls {
            assert_eq!(
                positions
                    .iter()
                    .map(|at| witness
                        .commits
                        .iter()
                        .find(|commit| commit.at == *at)
                        .unwrap()
                        .call
                        .method
                        .as_str())
                    .collect::<Vec<_>>(),
                vec![
                    "prepare_run_publication",
                    "publish_prepared_run",
                    "complete_run_preparation"
                ]
            );
            assert!(run.trace.iter().any(|event| matches!(event, Event::Invoke { task: owner, request, .. } if *owner == task && matches!(request.as_ref(), RpcRequest::ResetWorkflowExecution(_)))));
        }
    });
}

#[test]
fn older_error_records_do_not_require_a_witness_rule() {
    on_cluster_stack(|| {
        let error: HarnessError =
            serde_json::from_str(r#"{"class":"Incomplete","message":"bound","context":null}"#)
                .unwrap();
        assert_eq!(error.witness_rule, None);
    });
}

#[test]
fn lane_children_are_internal_and_request_ids_are_scoped_to_the_run() {
    run_paused(async || {
        let run = recorded(vec![start("run"), start("other")]).await;
        let mut commits = applications(&run.trace);
        let first_request = commits[0]
            .0
            .resources
            .iter()
            .find_map(|resource| match resource {
                tokeira_runtime::test_hooks::ResourceKey::Named { domain, key }
                    if domain == "transition-request" =>
                {
                    Some(key.split_once('/').unwrap().1.to_owned())
                }
                _ => None,
            })
            .unwrap();
        let second_run = commits[1].1.applied_runs[0].run;
        for resource in &mut commits[1].0.resources {
            if let tokeira_runtime::test_hooks::ResourceKey::Named { domain, key } = resource
                && domain == "transition-request"
            {
                *key = format!("{}/{first_request}", second_run.0);
            }
        }
        check(&concurrent_entries(&commits)).unwrap();

        let original = run
            .witness
            .unwrap()
            .commits
            .into_iter()
            .find(|commit| !commit.receipt.applied_runs.is_empty())
            .unwrap();
        let Owner::Public(submitter, invocation) = &original.owner else {
            unreachable!()
        };
        let returned = run
            .trace
            .iter()
            .find(|event| matches!(event, Event::Return { task, .. } if task == submitter))
            .unwrap()
            .clone();
        let lane =
            TaskIdentity::new(original.call.key.task.clone()).with_origin(Some(submitter.clone()));
        let child = lane.child("callback");
        let mut call = original.call;
        call.key = child.operation();
        call.origin = child.origin().cloned();
        let trace = [
            run.trace[*invocation].clone(),
            returned,
            Event::Enter(call.clone()),
            Event::Complete {
                call,
                completion: original.receipt,
            },
        ];
        let witness = check(&trace).unwrap();
        assert_eq!(
            witness.commits[0].owner,
            Owner::Internal(child.key().clone())
        );
    });
}

#[test]
fn lost_reply_stays_open_until_a_later_observation_proves_the_effect() {
    run_paused(async || {
        let Step::Call { mut call } = start("run") else {
            unreachable!()
        };
        let RpcRequest::StartWorkflowExecution(request) = &mut call.request else {
            unreachable!()
        };
        request.request_id = "same".into();
        let first = Step::Call { call: call.clone() };
        call.handle = "retry".into();
        let retry = Step::Call { call };
        let baseline = recorded(vec![first]).await;
        let key = applications(&baseline.trace)[0].0.key.clone();
        let mut case = baseline.case;
        case.fault_choices = vec![FaultChoice {
            operation: scheduler::faults::named("store", &key),
            fault: "ambiguous-after-apply".into(),
        }];
        let unobserved = exploration::replay(&case).await.unwrap().witness.unwrap();
        assert!(
            unobserved.ambiguities[0].applied_possible
                && unobserved.ambiguities[0].unapplied_possible
        );
        case.scenario.steps.push(retry);
        let observed = exploration::replay(&case).await.unwrap().witness.unwrap();
        assert!(observed.ambiguities[0].applied_possible);
        assert!(!observed.ambiguities[0].unapplied_possible);
        assert!(observed.ambiguities[0].resolved_at.unwrap() > observed.ambiguities[0].at);
        assert!(
            observed
                .observations
                .iter()
                .any(|observation| observation.operation.is_some()
                    && matches!(
                        observation.point,
                        Point::Recorded {
                            historical: false,
                            ..
                        }
                    )
                    && !observation.versions.is_empty())
        );
    });
}
