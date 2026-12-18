//! Completion-by-ID comparisons and trace mutations share the source-only model.

use super::*;
use crate::{cluster::witness, error::WitnessRule, replay::FaultChoice};
use tokeira_runtime::test_hooks::{
    ReadVersion, ResourceKey, StoreAccess, StoreFault, StoreOutcome,
};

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

fn complete() -> Step {
    call(
        "complete",
        RpcRequest::RespondActivityTaskCompletedById(
            api::RespondActivityTaskCompletedByIdRequest {
                namespace: "default".into(),
                workflow_id: "run".into(),
                activity_id: "activity".into(),
                identity: "scripted-worker".into(),
                ..Default::default()
            },
        ),
    )
}

fn fail() -> Step {
    call(
        "fail",
        RpcRequest::RespondActivityTaskFailedById(api::RespondActivityTaskFailedByIdRequest {
            namespace: "default".into(),
            workflow_id: "run".into(),
            activity_id: "activity".into(),
            identity: "scripted-worker".into(),
            ..Default::default()
        }),
    )
}

fn case(started: bool, competition: u8) -> ReplayCase {
    let mut scenario = scenario();
    scenario.steps = vec![
        start("run"),
        poll("workflow", TaskKind::Workflow),
        settled("workflow"),
        respond("workflow", vec![activity()]),
    ];
    if started {
        scenario
            .steps
            .extend([poll("activity", TaskKind::Activity), settled("activity")]);
    }
    scenario.steps.push(match competition {
        0 => Step::Overlap {
            actions: vec![complete(), describe()],
        },
        1 => Step::Overlap {
            actions: vec![complete(), fail()],
        },
        _ => complete(),
    });
    ReplayCase::new(scenario, 321)
}

async fn comparison(started: bool, competition: u8, choices: &[u32]) -> exploration::Run {
    let mut case = case(started, competition);
    case.choices = choices.to_vec();
    if competition == 2 {
        let baseline = exploration::replay(&case).await.unwrap();
        let checked = baseline.witness.unwrap();
        let contract = &checked.contracts[0];
        let commit = checked
            .commits
            .iter()
            .rev()
            .find(|c| c.owner == contract.owner && !c.receipt.applied_runs.is_empty())
            .unwrap();
        case.fault_choices.push(FaultChoice {
            operation: scheduler::faults::named("store", &commit.call.key),
            fault: "timeout-before-apply".into(),
        });
    }
    exploration::replay(&case).await.unwrap()
}

#[test]
fn model_activity_completion_by_id_describe() {
    run_paused(async || {
        // Describe reads the run just before or just after the completion commits.
        for (choices, before) in [
            (&[0, 0, 0, 0, 1, 1][..], true),
            (&[0, 0, 0, 0, 1, 0, 1][..], false),
        ] {
            let run = comparison(false, 0, choices).await;
            assert!(
                run.witness.is_ok(),
                "choices {:?}: {:?}",
                run.case.choices,
                run.witness
            );
            assert!(adjacent_read(&run, before));
        }
    });
}

#[test]
fn model_activity_completion_by_id_failure() {
    run_paused(async || {
        // The failure request reads the run just before or just after the completion commits.
        for (choices, before) in [
            (&[0, 0, 0, 0, 1, 1][..], true),
            (&[0, 0, 0, 0, 1, 0, 1][..], false),
        ] {
            let run = comparison(false, 1, choices).await;
            assert!(
                run.witness.is_ok(),
                "choices {:?}: {:?}",
                run.case.choices,
                run.witness
            );
            assert!(adjacent_read(&run, before));
        }
    });
}

#[test]
fn model_activity_completion_by_id_refused() {
    run_paused(async || {
        let run = comparison(false, 2, &[]).await;
        assert_eq!(run.faults.len(), 1);
        assert!(
            run.witness.is_ok(),
            "choices {:?}: {:?}",
            run.case.choices,
            run.witness
        );
    });
}

#[test]
fn model_activity_completion_by_id_started() {
    run_paused(async || {
        let run = comparison(true, 0, &[0, 0, 0, 0, 0, 0, 0]).await;
        assert!(
            run.witness.is_ok(),
            "choices {:?}: {:?}",
            run.case.choices,
            run.witness
        );
        assert!(run.result.is_ok(), "{:?}", run.result);
        assert!(run.witness.unwrap().contracts.is_empty());
    });
}

// Retain witnesses on either side of the atomic completion, so pinning checks
// an actual adjacent state read instead of a vector's now-obsolete ordinal.
fn adjacent_read(run: &exploration::Run, before: bool) -> bool {
    let checked = run.witness.as_ref().unwrap();
    let owner = &checked.contracts[0].owner;
    let commit = checked
        .commits
        .iter()
        .find(|c| &c.owner == owner && !c.receipt.applied_runs.is_empty())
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

#[test]
#[ignore = "local bounded checks of completion-by-ID schedules"]
// Local schedule discovery prints the retained witnesses and traversal count.
#[allow(clippy::print_stderr)]
fn find_activity_completion_schedules() {
    run_paused(async || {
        for competition in [0, 1] {
            let began = std::time::Instant::now();
            let mut case = case(false, competition);
            let mut leaves = 0;
            let mut adjacent = [None, None];
            for _ in 0..10000 {
                let run = exploration::replay(&case).await.unwrap();
                assert!(
                    run.witness.is_ok(),
                    "choices {:?}: {:?}",
                    run.case.choices,
                    run.witness
                );
                leaves += 1;
                for (slot, before) in adjacent.iter_mut().zip([true, false]) {
                    if slot.is_none() && adjacent_read(&run, before) {
                        *slot = Some(run.case.choices.clone());
                    }
                }
                let widths: Vec<_> = run
                    .trace
                    .iter()
                    .filter_map(|e| match e {
                        Event::Decision { runnable, .. } if runnable.len() > 1 => {
                            Some(runnable.len())
                        }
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
                "competition={competition}; leaves={leaves}; elapsed={:?}; before={:?}; after={:?}",
                began.elapsed(),
                adjacent[0],
                adjacent[1]
            );
            assert!(adjacent.iter().all(Option::is_some));
        }
    });
}

fn rejects(trace: &[Event]) {
    assert_eq!(
        witness::check(trace).unwrap_err().witness_rule,
        Some(WitnessRule::Contract)
    );
}

#[test]
fn completion_contract_accepts_invisible_split_and_rejects_partial_or_observed_effect() {
    run_paused(async || {
        let run = comparison(false, 3, &[]).await;
        let checked = run.witness.unwrap();
        assert_eq!(checked.contracts.len(), 1);
        let contract = &checked.contracts[0];
        let writes: Vec<_> = checked
            .commits
            .iter()
            .filter(|c| c.owner == contract.owner && !c.receipt.applied_runs.is_empty())
            .collect();
        // Construct the split from an accepted complete effect. After an atomic
        // implementation replaces the two writes, the same mutation still applies.
        let first = writes[0];
        let last = writes.last().unwrap();
        let mut trace = run.trace.clone();
        let (gap, end) = if writes.len() == 1 {
            let before = trace[..first.at]
                .iter()
                .rev()
                .find_map(|e| match e {
                    Event::Complete { completion, .. } => completion
                        .run_images
                        .iter()
                        .find(|i| i.applied.run == first.receipt.applied_runs[0].run),
                    _ => None,
                })
                .unwrap()
                .clone();
            let mut partial = first.receipt.clone();
            let mut image = before;
            image.applied = partial.applied_runs[0].clone();
            let state = image.activity.as_mut().unwrap();
            state.events += 1;
            state.pending.get_mut("activity").unwrap().started = Some(state.events);
            partial.run_images = vec![image];
            trace[first.at] = Event::Complete {
                call: first.call.clone(),
                completion: partial,
            };
            let mut second = first.call.clone();
            second.key.ordinal += 10000;
            second.resources.retain(
                |k| !matches!(k, ResourceKey::Named { domain, .. } if domain == "transition-request"),
            );
            let mut receipt = first.receipt.clone();
            receipt.applied_runs[0].transition_seq = receipt.applied_runs[0].transition_seq.next();
            receipt.run_images[0].applied = receipt.applied_runs[0].clone();
            trace.splice(
                first.at + 1..first.at + 1,
                [
                    Event::Enter(second.clone()),
                    Event::Complete {
                        call: second,
                        completion: receipt,
                    },
                ],
            );
            (first.at, first.at + 2)
        } else {
            (first.at, last.at)
        };
        witness::check(&trace).unwrap();
        let Event::Complete {
            call: write,
            completion,
        } = &trace[gap]
        else {
            unreachable!()
        };
        let mut read = write.clone();
        read.key.ordinal += 20000;
        read.origin = Some(TaskKey::root("observer"));
        read.method = "load_run".into();
        read.access = StoreAccess::Read;
        read.declared_runs.clear();
        let mut receipt =
            tokeira_runtime::test_hooks::repository::completion(StoreOutcome::Applied);
        receipt.read_versions = completion
            .applied_runs
            .iter()
            .map(|r| ReadVersion {
                run: r.run,
                transition_seq: Some(r.transition_seq),
            })
            .collect();
        let task = read.origin.clone().unwrap();
        let Step::Call { call } = describe() else {
            unreachable!()
        };
        let mut observed = trace.clone();
        observed.splice(
            gap + 1..gap + 1,
            [
                Event::Invoke {
                    task: task.clone(),
                    request: Box::new(call.request),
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
        rejects(&observed);
        let mut partial = trace;
        let Event::Complete { completion, .. } = &mut partial[end] else {
            unreachable!()
        };
        completion.applied_runs.clear();
        completion.run_images.clear();
        completion.outcome = StoreOutcome::Error;
        completion.returned_error = Some("timeout before apply".into());
        completion.fault = Some(StoreFault::TimeoutBeforeApply);
        let interval = checked
            .intervals
            .iter()
            .find(|i| i.owner == contract.owner)
            .unwrap();
        let Event::Return { task, .. } = &run.trace[interval.returned.unwrap()] else {
            unreachable!()
        };
        partial.truncate(end + 1);
        partial.push(Event::Return {
            task: task.clone(),
            result: Ok(Reply::status(tonic::Status::unavailable("store timeout"))),
        });
        rejects(&partial);
    });
}

#[test]
fn unstarted_activity_failure_and_cancellation_by_id_write_nothing() {
    run_paused(async || {
        for response in [
            fail(),
            call(
                "cancel",
                RpcRequest::RespondActivityTaskCanceledById(
                    api::RespondActivityTaskCanceledByIdRequest {
                        namespace: "default".into(),
                        workflow_id: "run".into(),
                        activity_id: "activity".into(),
                        ..Default::default()
                    },
                ),
            ),
        ] {
            let mut case = case(false, 3);
            *case.scenario.steps.last_mut().unwrap() = response;
            let run = exploration::replay(&case).await.unwrap();
            let checked = run.witness.unwrap();
            let interval = checked.intervals.last().unwrap();
            assert!(!interval.acknowledged);
            assert!(
                !checked
                    .commits
                    .iter()
                    .any(|c| c.owner == interval.owner && !c.receipt.applied_runs.is_empty())
            );
        }
    });
}

#[test]
fn completion_contract_binds_setup_and_rejects_missing_or_extra_state() {
    run_paused(async || {
        let run = comparison(false, 3, &[]).await;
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
        let setup = witness::check(&trace).unwrap();
        assert!(matches!(
            setup.contracts[0].owner,
            witness::Owner::Construction(..)
        ));
        let first = checked.contracts[0].commits[0];
        for missing in [false, true] {
            let mut broken = run.trace.clone();
            if missing {
                for event in &mut broken {
                    if let Event::Complete { completion, .. } = event {
                        for image in &mut completion.run_images {
                            image.activity = None;
                        }
                    }
                }
            } else {
                let Event::Complete { completion, .. } = &mut broken[first] else {
                    unreachable!()
                };
                completion.run_images[0].signal_count += 1;
            }
            rejects(&broken);
        }
    });
}

async fn compare_unstarted_status(canceled: bool) {
    let mut case = case(false, 3);
    *case.scenario.steps.last_mut().unwrap() = if canceled {
        call(
            "cancel",
            RpcRequest::RespondActivityTaskCanceledById(
                api::RespondActivityTaskCanceledByIdRequest {
                    namespace: "default".into(),
                    workflow_id: "run".into(),
                    activity_id: "activity".into(),
                    ..Default::default()
                },
            ),
        )
    } else {
        fail()
    };
    let run = exploration::replay(&case).await.unwrap();
    let checked = run.witness.unwrap();
    let interval = checked.intervals.last().unwrap();
    let Event::Return {
        result: Ok(reply), ..
    } = &run.trace[interval.returned.unwrap()]
    else {
        unreachable!()
    };
    // Both handlers pass nil to the unstarted-task check, which returns
    // ErrActivityTaskNotFound (service/history/api/respondactivitytaskfailed/api.go:83-85,
    // service/history/api/respondactivitytaskcanceled/api.go:81-83,
    // service/history/api/activity_util.go:58-67 and
    // service/history/consts/const.go:44-45 @ v1.31.0).
    assert_eq!(
        reply.outcome.as_ref().unwrap_err().code,
        tonic::Code::NotFound as i32
    );
    assert_eq!(
        reply.outcome.as_ref().unwrap_err().message,
        "invalid activityID or activity already timed out or invoking workflow is completed"
    );
    assert!(
        !checked
            .commits
            .iter()
            .any(|c| c.owner == interval.owner && !c.receipt.applied_runs.is_empty())
    );
}

#[test]
fn model_unstarted_activity_failure_by_id_status() {
    run_paused(async || {
        compare_unstarted_status(false).await;
    });
}

#[test]
fn model_unstarted_activity_cancellation_by_id_status() {
    run_paused(async || {
        compare_unstarted_status(true).await;
    });
}

#[test]
#[ignore = "local bounded check of started completion-by-ID schedules"]
// Local traversal reports its finite coverage.
#[allow(clippy::print_stderr)]
fn find_started_completion_schedules() {
    run_paused(async || {
        let began = std::time::Instant::now();
        let mut case = case(true, 0);
        case.schedule_bounds = Some(crate::replay::ScheduleBounds {
            max_choices: 128,
            max_runs: 32,
        });
        let explored = exploration::exhaustive(&case).await.unwrap();
        assert!(explored.runs.iter().all(|r| r.witness.is_ok()));
        eprintln!(
            "leaves={}; elapsed={:?}; bound={:?}",
            explored.runs.len(),
            began.elapsed(),
            explored.result
        );
    });
}
