//! Public transaction comparisons use source-only contracts and explicit schedules.

use super::*;
use crate::{
    cluster::witness::{self, Point},
    error::WitnessRule,
    replay::FaultChoice,
};
use tokeira_proto::enums::{WorkflowIdConflictPolicy, WorkflowIdReusePolicy};
use tokeira_runtime::test_hooks::{ResourceKey, StoreAccess, StoreFault, StoreOutcome};

fn describe() -> Step {
    call(
        "describe",
        RpcRequest::DescribeWorkflowExecution(api::DescribeWorkflowExecutionRequest {
            namespace: "default".into(),
            execution: Some(common::WorkflowExecution {
                workflow_id: "run".into(),
                run_id: String::new(),
            }),
        }),
    )
}

fn replacement(signalled: bool, legacy: bool) -> Step {
    let Step::Call { mut call } = start("run") else {
        unreachable!()
    };
    call.handle = "replacement".into();
    let RpcRequest::StartWorkflowExecution(r) = &mut call.request else {
        unreachable!()
    };
    r.request_id = "replacement".into();
    r.workflow_id_conflict_policy = if legacy {
        0
    } else {
        WorkflowIdConflictPolicy::TerminateExisting as i32
    };
    r.workflow_id_reuse_policy = if legacy {
        4
    } else {
        WorkflowIdReusePolicy::AllowDuplicate as i32
    };
    if signalled {
        call.request = RpcRequest::SignalWithStartWorkflowExecution(
            api::SignalWithStartWorkflowExecutionRequest {
                namespace: r.namespace.clone(),
                workflow_id: r.workflow_id.clone(),
                workflow_type: r.workflow_type.clone(),
                task_queue: r.task_queue.clone(),
                workflow_task_timeout: r.workflow_task_timeout,
                request_id: r.request_id.clone(),
                workflow_id_conflict_policy: r.workflow_id_conflict_policy,
                workflow_id_reuse_policy: r.workflow_id_reuse_policy,
                signal_name: "initial".into(),
                ..Default::default()
            },
        );
    }
    Step::Call { call }
}

fn contender() -> Step {
    let Step::Call { mut call } = start("run") else {
        unreachable!()
    };
    call.handle = "contender".into();
    let RpcRequest::StartWorkflowExecution(r) = &mut call.request else {
        unreachable!()
    };
    r.request_id = "contender".into();
    r.workflow_id_conflict_policy = WorkflowIdConflictPolicy::Fail as i32;
    Step::Call { call }
}

fn reset() -> Step {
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
    )
}

fn reset_case(overlap: bool) -> ReplayCase {
    let mut scenario = scenario();
    scenario.steps = vec![
        start("run"),
        poll("workflow", TaskKind::Workflow),
        settled("workflow"),
        respond("workflow", vec![]),
    ];
    scenario.steps.push(if overlap {
        Step::Overlap {
            actions: vec![reset(), describe(), signal("run")],
        }
    } else {
        reset()
    });
    ReplayCase::new(scenario, 321)
}

fn replacement_case(signalled: bool, legacy: bool, competition: u8) -> ReplayCase {
    let mut scenario = scenario();
    scenario.steps = vec![start("run")];
    let action = replacement(signalled, legacy);
    match competition {
        0 => overlap_with_retries(&mut scenario, vec![action, describe()]),
        1 => scenario.steps.push(Step::Overlap {
            actions: vec![action, contender()],
        }),
        _ => scenario.steps.push(action),
    }
    ReplayCase::new(scenario, 321)
}

async fn compare_replacement(
    signalled: bool,
    competition: u8,
    choices: &[u32],
) -> Vec<exploration::Run> {
    let mut runs = Vec::new();
    let mut differences = Vec::new();
    for legacy in [false, true] {
        let mut case = replacement_case(signalled, legacy, competition);
        case.choices = choices.to_vec();
        if competition == 2 {
            let baseline = exploration::replay(&case).await.unwrap();
            let key = baseline
                .trace
                .iter()
                .rev()
                .find_map(|event| match event {
                    Event::Complete { call, completion } if !completion.applied_runs.is_empty() => {
                        Some(call.key.clone())
                    }
                    _ => None,
                })
                .unwrap();
            case.fault_choices = vec![FaultChoice {
                operation: scheduler::faults::named("store", &key),
                fault: "timeout-before-apply".into(),
            }];
        }
        let run = exploration::replay(&case).await.unwrap();
        if competition == 2 {
            assert_eq!(run.faults.len(), 1);
        }
        if let Err(error) = &run.witness {
            differences.push(format!(
                "legacy={legacy}, choices {:?}: {error:?}",
                run.case.choices
            ));
        } else {
            assert!(run.result.is_ok(), "{:?}", run.result);
        }
        runs.push(run);
    }
    assert!(differences.is_empty(), "{}", differences.join("\n"));
    runs
}

#[test]
fn model_start_replacement_describe() {
    run_paused(async || {
        for (choices, before) in [
            (&[0, 0, 0, 1, 1][..], true),
            (&[0, 0, 0, 1, 0, 1][..], false),
        ] {
            for run in compare_replacement(false, 0, choices).await {
                assert!(adjacent_replacement_read(&run, before));
            }
        }
    });
}
#[test]
fn model_start_replacement_contender() {
    run_paused(async || {
        for (choices, before) in [
            (&[0, 0, 0, 1, 1][..], true),
            (&[0, 0, 0, 1, 0, 1, 0][..], false),
        ] {
            for run in compare_replacement(false, 1, choices).await {
                assert!(adjacent_replacement_read(&run, before));
            }
        }
    });
}
#[test]
fn model_start_replacement_refused() {
    run_paused(async || {
        compare_replacement(false, 2, &[]).await;
    });
}
#[test]
fn model_signal_with_start_replacement_describe() {
    run_paused(async || {
        for (choices, before) in [
            (&[0, 0, 0, 1, 1][..], true),
            (&[0, 0, 0, 1, 0, 1][..], false),
        ] {
            for run in compare_replacement(true, 0, choices).await {
                assert!(adjacent_replacement_read(&run, before));
            }
        }
    });
}
#[test]
fn model_signal_with_start_replacement_contender() {
    run_paused(async || {
        for (choices, before) in [
            (&[0, 0, 0, 1, 1][..], true),
            (&[0, 0, 0, 1, 0, 1, 0, 0][..], false),
        ] {
            for run in compare_replacement(true, 1, choices).await {
                assert!(adjacent_replacement_read(&run, before));
            }
        }
    });
}
#[test]
fn model_signal_with_start_replacement_refused() {
    run_paused(async || {
        compare_replacement(true, 2, &[]).await;
    });
}

// Adjacency is checked against actual completed store operations, so a change
// to scheduling points cannot silently turn a retained vector into a serial case.
fn adjacent_replacement_read(run: &exploration::Run, before: bool) -> bool {
    let checked = run.witness.as_ref().unwrap();
    let owner = &checked.contracts[0].owner;
    let commit = checked
        .commits
        .iter()
        .find(|c| &c.owner == owner && c.receipt.applied_runs.len() == 2)
        .unwrap();
    let completions: Vec<_> = run
        .trace
        .iter()
        .enumerate()
        .filter_map(|(at, event)| match event {
            Event::Complete { call, .. } => Some((at, call)),
            _ => None,
        })
        .collect();
    let index = completions
        .iter()
        .position(|(at, _)| *at == commit.at)
        .unwrap();
    let neighbor = if before {
        index.checked_sub(1)
    } else {
        Some(index + 1)
    };
    neighbor
        .and_then(|n| completions.get(n))
        .is_some_and(|(_, call)| {
            matches!(call.method.as_str(), "load_run" | "load_run_with_stats")
                && call.origin != commit.call.origin
        })
}

// The bound walks every retained leaf even after finding both adjacent reads.
#[allow(clippy::print_stderr)]
async fn find_replacement_schedules(signalled: bool, competition: u8) {
    let began = std::time::Instant::now();
    let mut case = replacement_case(signalled, false, competition);
    let mut leaves = 0;
    let mut adjacent = [None, None];
    for _ in 0..1000 {
        let run = exploration::replay(&case).await.unwrap();
        assert!(
            run.witness.is_ok(),
            "choices {:?}: {:?}",
            run.case.choices,
            run.witness
        );
        assert!(run.result.is_ok(), "{:?}", run.result);
        leaves += 1;
        for (slot, before) in adjacent.iter_mut().zip([true, false]) {
            if slot.is_none() && adjacent_replacement_read(&run, before) {
                *slot = Some(run.case.choices.clone());
            }
        }
        let widths: Vec<_> = run
            .trace
            .iter()
            .filter_map(|e| match e {
                Event::Decision { runnable, .. } if runnable.len() > 1 => Some(runnable.len()),
                _ => None,
            })
            .collect();
        let mut next = run.case.choices;
        let Some(branch) = next
            .iter()
            .zip(&widths)
            .rposition(|(&choice, &width)| choice as usize + 1 < width)
        else {
            break;
        };
        next.truncate(branch + 1);
        next[branch] += 1;
        case.choices = next;
    }
    eprintln!(
        "signalled={signalled}; competition={competition}; leaves={leaves}; elapsed={:?}; before={:?}; after={:?}",
        began.elapsed(),
        adjacent[0],
        adjacent[1]
    );
    assert!(adjacent.iter().all(Option::is_some));
}

#[test]
#[ignore = "local bounded checks of start replacement and describe schedules"]
fn find_start_replacement_describe_schedules() {
    run_paused(async || {
        find_replacement_schedules(false, 0).await;
    });
}

#[test]
#[ignore = "local bounded checks of start replacement and contender schedules"]
fn find_start_replacement_contender_schedules() {
    run_paused(async || {
        find_replacement_schedules(false, 1).await;
    });
}

#[test]
#[ignore = "local bounded checks of signal-with-start replacement and describe schedules"]
fn find_signal_with_start_replacement_describe_schedules() {
    run_paused(async || {
        find_replacement_schedules(true, 0).await;
    });
}

#[test]
#[ignore = "local bounded checks of signal-with-start replacement and contender schedules"]
fn find_signal_with_start_replacement_contender_schedules() {
    run_paused(async || {
        find_replacement_schedules(true, 1).await;
    });
}

#[test]
fn model_reset_overlapping_reads_writes_and_faults() {
    run_paused(async || {
        for lineage in 0..4 {
            let mut case = reset_case(false);
            case.scenario.steps.pop();
            if lineage > 0 {
                case.scenario.steps[3] = respond("workflow", vec![close()]);
            }
            if lineage > 1 {
                case.scenario.steps.push(contender());
                if lineage == 3 {
                    case.scenario.steps.extend([
                        poll("current-task", TaskKind::Workflow),
                        settled("current-task"),
                        respond("current-task", vec![close()]),
                    ]);
                }
            }
            let Step::Call { mut call } = reset() else {
                unreachable!()
            };
            call.references.push(Reference {
                target: vec!["workflowExecution".into(), "runId".into()],
                source: ReferenceSource::Result {
                    handle: "start-run".into(),
                    field: ResultField::RunId,
                },
            });
            case.scenario.steps.push(Step::Overlap {
                actions: vec![Step::Call { call }, describe(), signal("run")],
            });
            case.choices = vec![0; if lineage > 1 { 19 } else { 16 }];
            let baseline = exploration::replay(&case).await.unwrap();
            assert!(baseline.witness.is_ok(), "{:?}", baseline.witness);
            for method in [
                "prepare_run_publication",
                "publish_prepared_run",
                "complete_run_preparation",
            ] {
                let key = baseline
                    .trace
                    .iter()
                    .find_map(|e| match e {
                        Event::Enter(call) if call.method == method => Some(call.key.clone()),
                        _ => None,
                    })
                    .unwrap();
                for fault in [
                    "serialization-conflict",
                    "timeout-before-apply",
                    "ambiguous-after-apply",
                ] {
                    let mut case = case.clone();
                    case.choices = baseline.case.choices.clone();
                    case.fault_choices = vec![FaultChoice {
                        operation: scheduler::faults::named("store", &key),
                        fault: fault.into(),
                    }];
                    let run = exploration::replay(&case).await.unwrap();
                    assert!(run.witness.is_ok(), "{method} {fault}: {:?}", run.witness);
                    assert!(run.result.is_ok(), "{method} {fault}: {:?}", run.result);
                    assert_eq!(run.faults.len(), 1);
                }
            }
        }
    });
}

fn split_publication(trace: &[Event]) -> (Vec<Event>, usize, usize) {
    let mut trace = trace.to_vec();
    let at = trace.iter().position(|e| matches!(e, Event::Complete { call, completion } if call.method == "publish_prepared_run" && completion.applied_runs.len() > 1)).unwrap();
    let Event::Complete {
        mut call,
        mut completion,
    } = trace[at].clone()
    else {
        unreachable!()
    };
    let entry = trace
        .iter()
        .position(|e| matches!(e, Event::Enter(c) if c.key == call.key))
        .unwrap();
    call.resources
        .retain(|k| !matches!(k, ResourceKey::Named { domain, .. } if domain == "preparation"));
    let mut second_call = call.clone();
    second_call.key.ordinal += 10000;
    let mut second = completion.clone();
    second.applied_runs = completion.applied_runs.split_off(1);
    second_call.declared_runs = second.applied_runs.iter().map(|r| r.run).collect();
    second.declared_runs = second_call.declared_runs.clone();
    second
        .run_images
        .retain(|i| second.declared_runs.contains(&i.applied.run));
    call.declared_runs = completion.applied_runs.iter().map(|r| r.run).collect();
    completion.declared_runs = call.declared_runs.clone();
    completion
        .run_images
        .retain(|i| completion.declared_runs.contains(&i.applied.run));
    trace[entry] = Event::Enter(call.clone());
    trace[at] = Event::Complete { call, completion };
    trace.insert(at + 1, Event::Enter(second_call.clone()));
    trace.insert(
        at + 2,
        Event::Complete {
            call: second_call,
            completion: second,
        },
    );
    (trace, at, at + 2)
}

fn rejects(trace: &[Event], rule: WitnessRule) {
    let error = witness::check(trace).unwrap_err();
    assert_eq!(error.witness_rule, Some(rule), "{error}");
}

#[test]
fn contract_accepts_invisible_split_and_rejects_observed_partial_or_unknown_split() {
    run_paused(async || {
        let run = exploration::replay(&reset_case(false)).await.unwrap();
        run.witness.unwrap();
        let (split, first, last) = split_publication(&run.trace);
        let accepted = witness::check(&split).unwrap();
        assert_eq!(accepted.contracts.len(), 1);
        assert_eq!(accepted.contracts[0].commits.len(), 2);
        let mut observed = split.clone();
        let Event::Complete {
            call: first_call,
            completion: first_receipt,
        } = &split[first]
        else {
            unreachable!()
        };
        let mut read = first_call.clone();
        read.key.ordinal += 20000;
        read.origin = Some(TaskKey::root("observer"));
        read.repository = "RunRepository".into();
        read.method = "load_run".into();
        read.access = StoreAccess::Read;
        read.declared_runs.clear();
        let mut receipt =
            tokeira_runtime::test_hooks::repository::completion(StoreOutcome::Applied);
        receipt.read_versions = first_receipt
            .applied_runs
            .iter()
            .map(|r| tokeira_runtime::test_hooks::ReadVersion {
                run: r.run,
                transition_seq: Some(r.transition_seq),
            })
            .collect();
        let task = read.origin.clone().unwrap();
        let Step::Call { call: request } = describe() else {
            unreachable!()
        };
        observed.splice(
            last..last,
            [
                Event::Invoke {
                    task: task.clone(),
                    request: Box::new(request.request),
                    metadata: Metadata::default(),
                },
                Event::Enter(read.clone()),
                Event::Complete {
                    call: read,
                    completion: receipt,
                },
                Event::CallCancelled(task),
            ],
        );
        rejects(&observed, WitnessRule::Contract);
        let mut unversioned = observed.clone();
        let Event::Complete { completion, .. } = &mut unversioned[last + 2] else {
            unreachable!()
        };
        completion.read_versions.clear();
        rejects(&unversioned, WitnessRule::Contract);

        let mut partial = split.clone();
        let Event::Complete { completion, .. } = &mut partial[last] else {
            unreachable!()
        };
        completion.applied_runs.clear();
        completion.run_images.clear();
        completion.outcome = StoreOutcome::Error;
        completion.returned_error = Some("timeout before apply".into());
        completion.fault = Some(StoreFault::TimeoutBeforeApply);
        let owner = &accepted.contracts[0].owner;
        let interval = accepted
            .intervals
            .iter()
            .find(|i| &i.owner == owner)
            .unwrap();
        let at = interval.returned.unwrap();
        let Event::Return { task, .. } = &partial[at] else {
            unreachable!()
        };
        let task = task.clone();
        partial.truncate(last + 1);
        partial.push(Event::Return {
            task,
            result: Ok(Reply::status(tonic::Status::unavailable("store timeout"))),
        });
        rejects(&partial, WitnessRule::Contract);

        let mut unknown = split;
        let Event::Invoke { request, .. } = &mut unknown[interval.invocation] else {
            unreachable!()
        };
        let Step::Call { call } = describe() else {
            unreachable!()
        };
        **request = call.request;
        rejects(&unknown, WitnessRule::Contract);
        assert!(
            accepted
                .observations
                .iter()
                .all(|o| !matches!(&o.point, Point::Cuts(c) if c.is_empty()))
        );
    });
}

#[test]
fn retried_start_binds_the_last_run_selected_before_replacement() {
    run_paused(async || {
        for signalled in [false, true] {
            let mut case = replacement_case(false, false, 2);
            let Step::Call { mut call } = replacement(signalled, false) else {
                unreachable!()
            };
            call.handle = "retry".into();
            match &mut call.request {
                RpcRequest::StartWorkflowExecution(r) => r.request_id = "retry".into(),
                RpcRequest::SignalWithStartWorkflowExecution(r) => r.request_id = "retry".into(),
                _ => unreachable!(),
            }
            case.scenario.steps.push(Step::Call { call });
            let run = exploration::replay(&case).await.unwrap();
            let expected = run.witness.unwrap();
            assert_eq!(expected.contracts.len(), 2);
            let mut trace = run.trace;
            let invoke = trace
                .iter()
                .rposition(|e| matches!(e, Event::Invoke { .. }))
                .unwrap();
            let retry = trace.remove(invoke);
            let Event::Invoke { task, .. } = &retry else {
                unreachable!()
            };
            // Start the last call early enough to observe the first run before
            // its replacement. Keep its real second lookup and write together.
            let (at, mut read, completion) = trace
                .iter()
                .enumerate()
                .find_map(|(at, event)| match event {
                    Event::Complete { call, completion }
                        if call.method == "resolve_execution"
                            && !completion.read_versions.is_empty() =>
                    {
                        Some((at, call.clone(), completion.clone()))
                    }
                    _ => None,
                })
                .unwrap();
            read.key.ordinal += 10000;
            read.origin = Some(task.clone());
            trace.splice(
                at..at,
                [
                    retry,
                    Event::Enter(read.clone()),
                    Event::Complete {
                        call: read,
                        completion,
                    },
                ],
            );
            let checked = witness::check(&trace).unwrap();
            assert_eq!(checked.contracts.len(), 2);
            assert_eq!(checked.contracts[1].roles, expected.contracts[1].roles);
        }
    });
}

#[test]
fn setup_calls_receive_the_same_public_contract() {
    run_paused(async || {
        let run = exploration::replay(&reset_case(false)).await.unwrap();
        let checked = run.witness.unwrap();
        let interval = checked
            .intervals
            .iter()
            .find(|i| i.owner == checked.contracts[0].owner)
            .unwrap();
        let Event::Invoke { task: original, .. } = &run.trace[interval.invocation] else {
            unreachable!()
        };
        let construction = checked
            .intervals
            .iter()
            .find_map(|i| match &i.owner {
                witness::Owner::Construction(task, _) => Some(task.clone()),
                _ => None,
            })
            .unwrap();
        let mut trace = run.trace.clone();
        for event in &mut trace {
            match event {
                Event::Invoke { task, .. } | Event::Return { task, .. } if task == original => {
                    *task = construction.clone()
                }
                Event::Enter(call) | Event::Complete { call, .. }
                    if call
                        .origin
                        .as_ref()
                        .is_some_and(|origin| origin.0.starts_with(&original.0)) =>
                {
                    call.origin = Some(construction.clone())
                }
                _ => {}
            }
        }
        let checked = witness::check(&trace).unwrap();
        assert_eq!(checked.contracts.len(), 1);
        assert!(matches!(
            checked.contracts[0].owner,
            witness::Owner::Construction(..)
        ));
    });
}

async fn incompatible_policy_comparison(signalled: bool, legacy: bool) {
    let mut case = replacement_case(signalled, false, 2);
    let Step::Call { call } = case.scenario.steps.last_mut().unwrap() else {
        unreachable!()
    };
    let reuse = if legacy { 4 } else { 3 };
    match &mut call.request {
        RpcRequest::StartWorkflowExecution(r) => r.workflow_id_reuse_policy = reuse,
        RpcRequest::SignalWithStartWorkflowExecution(r) => r.workflow_id_reuse_policy = reuse,
        _ => unreachable!(),
    }
    let run = exploration::replay(&case).await.unwrap();
    assert!(run.witness.is_ok(), "{:?}", run.witness);
    let checked = run.witness.unwrap();
    let interval = checked.intervals.last().unwrap();
    let Event::Return {
        result: Ok(reply), ..
    } = &run.trace[interval.returned.unwrap()]
    else {
        unreachable!()
    };
    let error = reply.outcome.as_ref().unwrap_err();
    assert_eq!(error.code, tonic::Code::InvalidArgument as i32);
    assert_eq!(
        error.message,
        if legacy {
            "Invalid WorkflowIDReusePolicy: WORKFLOW_ID_REUSE_POLICY_TERMINATE_IF_RUNNING cannot be used together with a WorkflowIDConflictPolicy"
        } else {
            "Invalid WorkflowIDReusePolicy: WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE cannot be used together with WorkflowIdConflictPolicy WORKFLOW_ID_CONFLICT_POLICY_TERMINATE_EXISTING"
        }
    );
    assert!(
        !checked
            .commits
            .iter()
            .any(|c| c.owner == interval.owner && !c.receipt.applied_runs.is_empty())
    );
}

#[test]
fn model_reject_duplicate_with_terminate_existing() {
    run_paused(async || {
        incompatible_policy_comparison(false, false).await;
    });
}

#[test]
fn model_signal_with_start_legacy_reuse_with_explicit_conflict() {
    run_paused(async || {
        incompatible_policy_comparison(true, true).await;
    });
}

#[test]
fn model_signal_with_start_reject_duplicate_with_terminate_existing() {
    run_paused(async || {
        incompatible_policy_comparison(true, false).await;
    });
}
