//! Generated public overlaps validate receipts, uncertainty and rejection rules.

use super::*;
use crate::{
    cluster::witness::{self, Owner, Point},
    error::WitnessRule,
    replay::FaultChoice,
};
use proptest::test_runner::{Config, RngAlgorithm, TestRng, TestRunner};
use scheduler::faults::Effect;
use std::cell::{Cell, RefCell};
use tokeira_runtime::test_hooks::{
    OperationKey, ResourceKey, StoreAccess, StoreFault, StoreOutcome, TaskSegment,
};

const RULES: [WitnessRule; 10] = [
    WitnessRule::MutationOrder,
    WitnessRule::ObservationPoint,
    WitnessRule::ReadVersion,
    WitnessRule::Atomicity,
    WitnessRule::Retry,
    WitnessRule::PreApply,
    WitnessRule::AcknowledgedEffect,
    WitnessRule::RealTime,
    WitnessRule::Origin,
    WitnessRule::Contract,
];
const FAULTS: [&str; 4] = [
    "serialization-conflict",
    "timeout-before-apply",
    "ambiguous-after-apply",
    "late-landing",
];

fn read(id: &str, handle: &str, history: bool) -> Step {
    let execution = Some(common::WorkflowExecution {
        workflow_id: id.into(),
        run_id: String::new(),
    });
    call(
        handle,
        if history {
            RpcRequest::GetWorkflowExecutionHistory(api::GetWorkflowExecutionHistoryRequest {
                namespace: "default".into(),
                execution,
                ..Default::default()
            })
        } else {
            RpcRequest::DescribeWorkflowExecution(api::DescribeWorkflowExecutionRequest {
                namespace: "default".into(),
                execution,
            })
        },
    )
}

fn client(id: &str, handle: &str, opcode: u8, argument: u8) -> Step {
    let execution = Some(common::WorkflowExecution {
        workflow_id: id.into(),
        run_id: String::new(),
    });
    let request = match opcode % 9 {
        0 => {
            let Step::Call { mut call } = start(id) else {
                unreachable!()
            };
            call.handle = handle.into();
            let RpcRequest::StartWorkflowExecution(r) = &mut call.request else {
                unreachable!()
            };
            r.request_id = format!("request-{argument}");
            r.workflow_id_conflict_policy = i32::from(argument % 4);
            r.workflow_id_reuse_policy = i32::from(argument % 5);
            return Step::Call { call };
        }
        1 | 2 => RpcRequest::SignalWorkflowExecution(api::SignalWorkflowExecutionRequest {
            namespace: "default".into(),
            workflow_execution: execution,
            signal_name: "wake".into(),
            request_id: format!("repeat-{}", argument % 2),
            ..Default::default()
        }),
        3 => {
            let Step::Call { call } = start(id) else {
                unreachable!()
            };
            let RpcRequest::StartWorkflowExecution(r) = call.request else {
                unreachable!()
            };
            RpcRequest::SignalWithStartWorkflowExecution(
                api::SignalWithStartWorkflowExecutionRequest {
                    namespace: r.namespace,
                    workflow_id: r.workflow_id,
                    workflow_type: r.workflow_type,
                    task_queue: r.task_queue,
                    workflow_task_timeout: r.workflow_task_timeout,
                    workflow_id_conflict_policy: i32::from(argument % 4),
                    workflow_id_reuse_policy: i32::from(argument % 5),
                    request_id: format!("sws-{argument}"),
                    signal_name: "initial".into(),
                    ..Default::default()
                },
            )
        }
        4 => RpcRequest::TerminateWorkflowExecution(api::TerminateWorkflowExecutionRequest {
            namespace: "default".into(),
            workflow_execution: execution,
            ..Default::default()
        }),
        5 => {
            RpcRequest::RequestCancelWorkflowExecution(api::RequestCancelWorkflowExecutionRequest {
                namespace: "default".into(),
                workflow_execution: execution,
                request_id: format!("cancel-{argument}"),
                ..Default::default()
            })
        }
        6 | 7 => return read(id, handle, opcode % 9 == 7),
        _ => {
            return Step::Pass {
                pass: [
                    PassKind::Discovery,
                    PassKind::Timers,
                    PassKind::WorkflowTimeouts,
                    PassKind::WorkflowTaskTimeouts,
                    PassKind::ActivityTimeouts,
                    PassKind::Projection,
                ][argument as usize % 6],
            };
        }
    };
    let mut step = call(handle, request);
    if opcode % 9 == 2 {
        let Step::Call { call } = &mut step else {
            unreachable!()
        };
        call.references.push(Reference {
            target: vec!["workflowExecution".into(), "runId".into()],
            source: ReferenceSource::Result {
                handle: format!("start-{id}"),
                field: ResultField::RunId,
            },
        });
    }
    step
}

fn continuation() -> command::Command {
    command::Command {
        command_type: CommandType::ContinueAsNewWorkflowExecution as i32,
        attributes: Some(
            command::command::Attributes::ContinueAsNewWorkflowExecutionCommandAttributes(
                command::ContinueAsNewWorkflowExecutionCommandAttributes::default(),
            ),
        ),
        ..Default::default()
    }
}

fn activity_response(kind: u8) -> Step {
    match kind % 4 {
        0 | 1 => Step::Respond {
            task: "activity".into(),
            handle: "activity-result".into(),
            response: if kind.is_multiple_of(4) {
                RpcRequest::RespondActivityTaskCompleted(api::RespondActivityTaskCompletedRequest {
                    namespace: "default".into(),
                    identity: "scripted-worker".into(),
                    ..Default::default()
                })
            } else {
                RpcRequest::RespondActivityTaskFailed(api::RespondActivityTaskFailedRequest {
                    namespace: "default".into(),
                    identity: "scripted-worker".into(),
                    ..Default::default()
                })
            },
        },
        2 => call(
            "activity-result",
            RpcRequest::RespondActivityTaskCompletedById(
                api::RespondActivityTaskCompletedByIdRequest {
                    namespace: "default".into(),
                    workflow_id: "run".into(),
                    activity_id: "activity".into(),
                    ..Default::default()
                },
            ),
        ),
        _ => call(
            "activity-result",
            RpcRequest::RespondActivityTaskFailedById(api::RespondActivityTaskFailedByIdRequest {
                namespace: "default".into(),
                workflow_id: "run".into(),
                activity_id: "activity".into(),
                ..Default::default()
            }),
        ),
    }
}

fn generated_case(
    seed: u64,
    choices: Vec<u32>,
    recipe: u8,
    two: bool,
    groups: &[Vec<(u8, u8)>],
) -> ReplayCase {
    let mut scenario = scenario();
    let Step::Call { call: mut initial } = start("run") else {
        unreachable!()
    };
    let RpcRequest::StartWorkflowExecution(r) = &mut initial.request else {
        unreachable!()
    };
    r.request_id = "initial-run".into();
    // Every reuse policy is safe for this absent workflow ID, including legacy
    // terminate-if-running; later overlapping starts may encounter a running run.
    r.workflow_id_reuse_policy = (seed % 5) as i32;
    scenario.steps.push(Step::Call { call: initial });
    if recipe > 0 {
        scenario.steps.extend([
            Step::Overlap {
                actions: vec![
                    poll("workflow", TaskKind::Workflow),
                    read("run", "workflow-poll-observer", false),
                ],
            },
            settled("workflow"),
        ]);
    }
    if matches!(recipe, 4 | 5) {
        scenario.steps.push(respond(
            "workflow",
            if recipe == 4 {
                vec![activity()]
            } else {
                vec![]
            },
        ));
    }
    if two {
        scenario.steps.push(start("other"));
    }
    if recipe == 4 {
        // No pause rules or deployment transitions: a gated activity poll can
        // mutate one offer, suppress it and loop, which has no contract here.
        let by_id = groups[0][0].1 % 4 == 2;
        if !by_id || seed % 3 != 2 {
            scenario.steps.push(Step::Overlap {
                actions: vec![
                    poll("activity", TaskKind::Activity),
                    read("run", "poll-observer", false),
                ],
            });
            if !by_id || seed.is_multiple_of(3) {
                scenario.steps.push(settled("activity"));
            }
        }
    }
    let limit = if recipe == 4 {
        1
    } else if recipe > 0 {
        2
    } else {
        3
    };
    for (group, actions) in groups.iter().take(limit).enumerate() {
        let mut used_passes = BTreeSet::new();
        let mut overlap = Vec::new();
        for (index, &(opcode, argument)) in actions.iter().enumerate() {
            let id = if two && argument % 2 == 1 {
                "other"
            } else {
                "run"
            };
            let handle = format!("client-{group}-{index}");
            let mut action = client(id, &handle, opcode, argument);
            if let Step::Pass { pass } = &action
                && !used_passes.insert(*pass)
            {
                action = read(id, &handle, false);
            }
            overlap.push(action);
        }
        if group == 0 && recipe > 0 {
            overlap[0] = match recipe {
                1 => respond("workflow", vec![]),
                2 => respond("workflow", vec![close()]),
                3 => respond("workflow", vec![continuation()]),
                4 => activity_response(actions[0].1),
                5 => call(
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
                _ => respond("workflow", vec![activity()]),
            };
            // Keep the bound token's run alive until its single response. Other
            // groups still exercise closure and reuse after the response returns.
            overlap[1] = read("run", &format!("response-observer-{group}"), false);
            for (index, action) in overlap.iter_mut().enumerate().skip(2) {
                *action = read("run", &format!("response-read-{index}"), index % 2 == 0);
            }
        }
        overlap_with_retries(&mut scenario, overlap);
    }
    scenario.steps.push(read("run", "final-run", false));
    if two {
        scenario.steps.push(read("other", "final-other", false));
    }
    let mut case = ReplayCase::new(scenario, seed);
    case.choices = choices;
    case
}

fn completion_mut(
    trace: &mut [Event],
    at: usize,
) -> &mut tokeira_runtime::test_hooks::StoreCompletion {
    match &mut trace[at] {
        Event::Complete { completion, .. } | Event::LateComplete { completion, .. } => completion,
        _ => unreachable!(),
    }
}

fn rejected(trace: &[Event], index: usize, counts: &mut [usize; 10]) {
    let error = witness::check(trace).unwrap_err();
    assert_eq!(error.witness_rule, Some(RULES[index]), "{error}");
    counts[index] += 1;
}

fn mutate(run: &exploration::Run, counts: &mut [usize; 10]) {
    let checked = run.witness.as_ref().unwrap();
    let commits: Vec<_> = checked
        .commits
        .iter()
        .filter(|c| !c.receipt.applied_runs.is_empty())
        .collect();
    if let Some((a, b)) = commits.iter().enumerate().find_map(|(i, a)| {
        commits[i + 1..]
            .iter()
            .find(|b| {
                !a.late
                    && !b.late
                    && a.call.declared_runs.len() == 1
                    && a.call.declared_runs == b.call.declared_runs
                    && a.receipt.fault.is_none()
                    && b.receipt.fault.is_none()
            })
            .map(|b| (*a, *b))
    }) {
        let mut trace = run.trace.clone();
        *completion_mut(&mut trace, a.at) = b.receipt.clone();
        *completion_mut(&mut trace, b.at) = a.receipt.clone();
        rejected(&trace, 0, counts);
    }
    if let Some(read) = checked.observations.iter().rev().find(|r| {
        matches!(r.owner, Owner::Public(..))
            && matches!(
                r.point,
                Point::Recorded {
                    historical: false,
                    ..
                }
            )
    }) {
        let Point::Recorded { at, .. } = read.point else {
            unreachable!()
        };
        let mut trace = run.trace.clone();
        let event = trace.remove(at);
        trace.push(event);
        rejected(&trace, 1, counts);
        let mut trace = run.trace.clone();
        if let Some(version) = completion_mut(&mut trace, at)
            .read_versions
            .iter_mut()
            .find(|v| v.transition_seq.is_some_and(|seq| seq.0 > 0))
        {
            version.transition_seq = Some(tokeira_types::TransitionSeq(
                version.transition_seq.unwrap().0 - 1,
            ));
            rejected(&trace, 2, counts);
        }
    }
    if let Some(pair) = commits.iter().find(|c| c.receipt.applied_runs.len() > 1) {
        let mut trace = run.trace.clone();
        completion_mut(&mut trace, pair.at).applied_runs.pop();
        rejected(&trace, 3, counts);
    }
    if let Some(original) = commits.iter().find(|c| {
        c.call.resources.iter().any(
            |r| matches!(r, ResourceKey::Named { domain, .. } if domain == "transition-request"),
        )
    }) {
        let mut trace = run.trace.clone();
        let mut call = original.call.clone();
        call.key.ordinal += 10000;
        call.origin = Some(TaskKey::root("retry-mutation"));
        let mut receipt = original.receipt.clone();
        receipt.fault = None;
        receipt.returned_error = None;
        for applied in &mut receipt.applied_runs {
            applied.transition_seq = checked
                .commits
                .iter()
                .rev()
                .flat_map(|c| &c.receipt.applied_runs)
                .find(|r| r.run == applied.run)
                .unwrap()
                .transition_seq
                .next();
        }
        for image in &mut receipt.run_images {
            image.applied = receipt
                .applied_runs
                .iter()
                .find(|r| r.run == image.applied.run)
                .unwrap()
                .clone();
        }
        trace.extend([
            Event::Enter(call.clone()),
            Event::Complete {
                call,
                completion: receipt,
            },
        ]);
        rejected(&trace, 4, counts);
    }
    let prevented = run.trace.iter().position(|e| {
        let Event::Complete { completion, .. } = e else {
            return false;
        };
        matches!(
            completion.fault,
            Some(StoreFault::SerializationConflict | StoreFault::TimeoutBeforeApply)
        )
    });
    if let Some(at) = prevented
        && let Some(effect) = commits.first()
    {
        let mut trace = run.trace.clone();
        completion_mut(&mut trace, at).applied_runs = effect.receipt.applied_runs.clone();
        rejected(&trace, 5, counts);
    }
    if let Some(commit) = commits.iter().find(|c| {
        !c.late && c.receipt.outcome == StoreOutcome::Applied && c.receipt.fault.is_none()
    }) {
        let mut trace = run.trace.clone();
        completion_mut(&mut trace, commit.at).applied_runs.clear();
        rejected(&trace, 6, counts);
    }
    // Independent first commits retain their real invocation/return records in
    // a smaller accepted history. Moving the first after both returns must fail
    // real time before any same-run version constraint can obscure the defect.
    let starts: Vec<_> = commits
        .iter()
        .filter(|c| {
            !c.late
                && c.receipt.fault.is_none()
                && c.receipt.applied_runs.len() == 1
                && c.receipt.applied_runs[0].transition_seq.0 == 1
                && matches!(c.owner, Owner::Public(..))
        })
        .collect();
    if let Some((a, b)) = starts.iter().enumerate().find_map(|(i, a)| {
        starts[i + 1..]
            .iter()
            .find(|b| b.receipt.applied_runs[0].run != a.receipt.applied_runs[0].run)
            .map(|b| (**a, **b))
    }) {
        let mut trace = Vec::new();
        for c in [a, b] {
            let interval = checked
                .intervals
                .iter()
                .find(|i| i.owner == c.owner)
                .unwrap();
            trace.extend([
                run.trace[interval.invocation].clone(),
                Event::Enter(c.call.clone()),
                Event::Complete {
                    call: c.call.clone(),
                    completion: c.receipt.clone(),
                },
                run.trace[interval.returned.unwrap()].clone(),
            ]);
        }
        witness::check(&trace).unwrap();
        let first = trace.remove(2);
        trace.push(first);
        rejected(&trace, 7, counts);
    }
    if let Some(commit) = commits
        .iter()
        .find(|c| c.call.key.task.0.iter().any(|s| s.label.contains("lane")))
    {
        let mut trace = run.trace.clone();
        for event in &mut trace {
            match event {
                Event::Enter(call)
                | Event::Complete { call, .. }
                | Event::LateComplete { call, .. }
                | Event::LateHeld(call)
                    if call.key == commit.call.key =>
                {
                    call.origin = None
                }
                _ => {}
            }
        }
        rejected(&trace, 8, counts);
    }
    if let Some(contract) = checked
        .contracts
        .iter()
        .find(|c| c.contract.rule == "atomicity.reset")
        && let Some(commit) = commits
            .iter()
            .find(|c| c.owner == contract.owner && c.receipt.applied_runs.len() > 1)
    {
        let mut trace = run.trace[..=commit.at].to_vec();
        let mut first = commit.call.clone();
        first
            .resources
            .retain(|r| !matches!(r, ResourceKey::Named { domain, .. } if domain == "preparation"));
        let mut second = first.clone();
        second.key.ordinal += 10000;
        let mut left = commit.receipt.clone();
        let mut right = left.clone();
        right.applied_runs = left.applied_runs.split_off(1);
        first.declared_runs = left.applied_runs.iter().map(|r| r.run).collect();
        left.declared_runs = first.declared_runs.clone();
        left.run_images
            .retain(|i| left.declared_runs.contains(&i.applied.run));
        second.declared_runs = right.applied_runs.iter().map(|r| r.run).collect();
        right.declared_runs = second.declared_runs.clone();
        right
            .run_images
            .retain(|i| right.declared_runs.contains(&i.applied.run));
        trace[commit.entry] = Event::Enter(first.clone());
        trace[commit.at] = Event::Complete {
            call: first.clone(),
            completion: left.clone(),
        };
        trace.extend([
            Event::Enter(second.clone()),
            Event::Complete {
                call: second,
                completion: right,
            },
        ]);
        trace.extend_from_slice(&run.trace[commit.at + 1..]);
        witness::check(&trace).unwrap();
        let mut read = first;
        read.key.ordinal += 20000;
        read.origin = Some(TaskKey::root("contract-observer"));
        read.repository = "RunRepository".into();
        read.method = "load_run".into();
        read.access = StoreAccess::Read;
        read.declared_runs.clear();
        let mut receipt =
            tokeira_runtime::test_hooks::repository::completion(StoreOutcome::Applied);
        receipt.read_versions = left
            .applied_runs
            .iter()
            .map(|r| tokeira_runtime::test_hooks::ReadVersion {
                run: r.run,
                transition_seq: Some(r.transition_seq),
            })
            .collect();
        let task = read.origin.clone().unwrap();
        let Step::Call { call } = self::read("run", "observer", false) else {
            unreachable!()
        };
        trace.splice(
            commit.at + 1..commit.at + 1,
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
        rejected(&trace, 9, counts);
    }
}

fn check_faults(run: &exploration::Run) {
    let checked = run.witness.as_ref().unwrap();
    assert_eq!(run.faults.len(), run.case.fault_choices.len());
    for fault in &run.faults {
        assert!(!fault.effects.is_empty());
        if fault.effects.iter().any(|(_, effect)| {
            matches!(effect, Effect::ReplyLost | Effect::TimedOutWithAttemptHeld)
        }) {
            assert!(checked.ambiguities.iter().any(|ambiguity| {
                scheduler::faults::named("store", &ambiguity.operation) == fault.choice.operation
            }));
        }
        let chosen =
            |key: &OperationKey| scheduler::faults::named("store", key) == fault.choice.operation;
        for (at, effect) in &fault.effects {
            match (effect, &run.trace[*at]) {
                (Effect::Prevented(outcome), Event::Complete { call, completion }) => assert!(
                    chosen(&call.key)
                        && completion.outcome == *outcome
                        && completion.applied_runs.is_empty()
                ),
                (Effect::ReplyLost, Event::Complete { call, completion }) => assert!(
                    chosen(&call.key)
                        && completion.returned_error.is_some()
                        && !completion.applied_runs.is_empty()
                ),
                (Effect::TimedOutWithAttemptHeld, Event::Complete { call, completion }) => assert!(
                    chosen(&call.key)
                        && completion.fault == Some(StoreFault::LateLanding)
                        && completion.applied_runs.is_empty()
                ),
                (Effect::Landed(outcome), Event::LateComplete { call, completion }) => {
                    assert!(chosen(&call.key) && completion.outcome == *outcome)
                }
                (Effect::NeverLanded, Event::LateCancelled(key)) => assert!(chosen(key)),
                // Store-only generation never counts a hint, and each store effect
                // has exactly one event kind.
                (effect, _) => panic!("{effect:?} counted at an unexpected event"),
            }
        }
    }
    for ambiguity in &checked.ambiguities {
        let actual = checked
            .commits
            .iter()
            .find(|c| c.call.key == ambiguity.operation);
        assert!(if actual.is_some() {
            ambiguity.applied_possible
        } else {
            ambiguity.unapplied_possible
        });
        let observed = actual.is_some_and(|c| {
            checked.observations.iter().any(|o| {
                matches!(o.point, Point::Recorded { at, historical: false } if at > c.at)
                    && c.receipt.applied_runs.iter().all(|a| {
                        o.versions.iter().any(|v| {
                            v.run == a.run
                                && v.transition_seq.is_some_and(|s| s >= a.transition_seq)
                        })
                    })
            })
        });
        if observed {
            assert!(!ambiguity.unapplied_possible);
        }
        if ambiguity.resolved_at.is_some() {
            assert_ne!(ambiguity.applied_possible, ambiguity.unapplied_possible);
        }
    }
}

async fn replay_ok(case: &ReplayCase) -> exploration::Run {
    let run = exploration::replay(case).await.unwrap();
    assert!(
        run.result.is_ok(),
        "{}\n{:?}",
        run.case.to_text().unwrap(),
        run.result
    );
    run
}

// Faults target the generated overlaps, not the fixed setup before them.
fn overlap_parent(run: &exploration::Run) -> Vec<TaskSegment> {
    run.trace
        .iter()
        .rev()
        .find_map(|e| match e {
            Event::Invoke { task, .. } => task
                .0
                .iter()
                .position(|s| s.label == "overlap")
                .map(|at| task.0[..at].to_vec()),
            _ => None,
        })
        .unwrap()
}

fn fault_candidates(run: &exploration::Run, parent: &[TaskSegment]) -> Vec<OperationKey> {
    // A second intervention must follow the first effect. Changing an earlier
    // attempt could make an already claimed lost reply unreachable.
    let after = run
        .faults
        .iter()
        .flat_map(|f| &f.effects)
        .map(|(at, _)| *at)
        .max();
    let generated = |owner: &Owner| match owner {
        Owner::Public(task, _) => task.0.starts_with(parent),
        _ => false,
    };
    run.witness
        .as_ref()
        .unwrap()
        .commits
        .iter()
        .filter(|c| {
            !c.receipt.applied_runs.is_empty()
                && c.receipt.fault.is_none()
                && after.is_none_or(|at| c.entry > at)
                && matches!(
                    c.call.method.as_str(),
                    "commit_transition" | "commit_transition_for_bundle"
                )
                && generated(&c.owner)
        })
        .map(|c| c.call.key.clone())
        .collect()
}

// Feature: conformance-harness, Property 9
// Generated accepted histories admit only the observed effects and reject each
// applicable corruption.
#[test]
// Emit aggregate nonvacuity counts into the test runner's retained log.
#[allow(clippy::print_stderr)]
fn generated_overlap_witnesses_and_invalid_traces() {
    on_cluster_stack(|| {
        let began = std::time::Instant::now();
        let unstarted_completions = Cell::new(0usize);
        let replacements = RefCell::new([0usize; 2]);
        let refused_pairs = Cell::new(0usize);
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .start_paused(true)
            .build()
            .unwrap();
        let counts = RefCell::new([0usize; 10]);
        let faults = RefCell::new([0usize; 4]);
        let cases = Cell::new(0usize);
        let arities = RefCell::new([0usize; 3]);
        let mut runner = TestRunner::new_with_rng(
            Config {
                cases: 100,
                max_shrink_iters: 0,
                failure_persistence: None,
                ..Config::default()
            },
            TestRng::from_seed(RngAlgorithm::ChaCha, &[91; 32]),
        );
        let strategy = (
            any::<u64>(),
            prop::collection::vec(any::<u32>(), 0..48),
            0u8..7,
            any::<bool>(),
            prop::collection::vec(prop::collection::vec((0u8..9, 0u8..20), 2..5), 1..4),
            prop::collection::vec((0usize..4, any::<usize>()), 0..3),
        );
        runner
            .run(
                &strategy,
                |(seed, choices, recipe, two, groups, requested)| {
                    rt.block_on(Box::pin(async {
                        let mut case = generated_case(seed, choices, recipe, two, &groups);
                        let mut run = replay_ok(&case).await;
                        let parent = overlap_parent(&run);
                        for (kind, pick) in requested {
                            let candidates = fault_candidates(&run, &parent);
                            if candidates.is_empty() {
                                break;
                            }
                            let key = &candidates[pick % candidates.len()];
                            let operation = scheduler::faults::named("store", key);
                            if case.fault_choices.iter().any(|f| f.operation == operation) {
                                continue;
                            }
                            case.choices = run.case.choices.clone();
                            case.fault_choices.push(FaultChoice {
                                operation,
                                fault: FAULTS[kind].into(),
                            });
                            run = replay_ok(&case).await;
                            faults.borrow_mut()[kind] += 1;
                        }
                        arities.borrow_mut()[run.case.fault_choices.len()] += 1;
                        check_faults(&run);
                        let checked = run.witness.as_ref().unwrap();
                        unstarted_completions.set(
                            unstarted_completions.get()
                                + checked
                                    .contracts
                                    .iter()
                                    .filter(|contract| {
                                        contract.contract.rule
                                            == "atomicity.activity-completion-by-id"
                                            && checked.commits.iter().any(|c| {
                                                c.owner == contract.owner
                                                    && !c.receipt.applied_runs.is_empty()
                                            })
                                    })
                                    .count(),
                        );
                        for contract in &checked.contracts {
                            let kind = match contract.contract.rule.as_str() {
                                "atomicity.start-replacement" => Some(0),
                                "atomicity.signal-with-start-replacement" => Some(1),
                                _ => None,
                            };
                            if let Some(kind) = kind
                                && contract.applied
                                && checked.commits.iter().any(|c| {
                                    c.owner == contract.owner && c.receipt.applied_runs.len() == 2
                                })
                            {
                                replacements.borrow_mut()[kind] += 1;
                            }
                        }
                        for event in &run.trace {
                            let Event::Invoke { task, request, .. } = event else {
                                continue;
                            };
                            let (conflict, reuse) = match request.as_ref() {
                                RpcRequest::StartWorkflowExecution(r) => {
                                    (r.workflow_id_conflict_policy, r.workflow_id_reuse_policy)
                                }
                                RpcRequest::SignalWithStartWorkflowExecution(r) => {
                                    (r.workflow_id_conflict_policy, r.workflow_id_reuse_policy)
                                }
                                _ => continue,
                            };
                            if !(reuse == 4 && conflict != 0 || reuse == 3 && conflict == 3) {
                                continue;
                            }
                            let refused = run.trace.iter().any(|event| {
                                matches!(event,
                                Event::Return { task: returned, result: Ok(reply) }
                                    if returned == task && reply.outcome.as_ref().is_err_and(|error|
                                        error.code == tonic::Code::InvalidArgument as i32))
                            });
                            if refused {
                                assert!(
                                    !checked
                                        .commits
                                        .iter()
                                        .any(|c| c.call.origin.as_ref() == Some(task)
                                            && !c.receipt.applied_runs.is_empty())
                                );
                                refused_pairs.set(refused_pairs.get() + 1);
                            }
                        }
                        mutate(&run, &mut counts.borrow_mut());
                        cases.set(cases.get() + 1);
                    }));
                    Ok(())
                },
            )
            .unwrap();
        assert_eq!(cases.get(), 100);
        assert!(
            counts.borrow().iter().all(|n| *n > 0),
            "{RULES:?}: {:?}",
            counts.borrow()
        );
        assert!(
            faults.borrow().iter().all(|n| *n > 0),
            "{:?}",
            faults.borrow()
        );
        assert!(
            arities.borrow().iter().all(|n| *n > 0),
            "{:?}",
            arities.borrow()
        );
        assert!(unstarted_completions.get() > 0);
        assert!(replacements.borrow().iter().sum::<usize>() > 0);
        assert!(refused_pairs.get() > 0);
        eprintln!(
            "replacements_start_signal={:?} refused_policy_pairs={}",
            replacements.borrow(),
            refused_pairs.get()
        );
        // The fixed case count keeps a clean local run well under 30 seconds. The time
        // is logged rather than asserted: run alongside the rest of the suite, the
        // test can take several times as long.
        eprintln!(
            "unstarted_completions={} elapsed={:?}",
            unstarted_completions.get(),
            began.elapsed()
        );
        eprintln!(
            "cases={} mutation_counts={:?} fault_counts={:?} fault_arities={:?}",
            cases.get(),
            counts.borrow(),
            faults.borrow(),
            arities.borrow()
        );
    });
}

#[test]
fn model_legacy_reuse_with_explicit_conflict() {
    run_paused(async || {
        let mut case = generated_case(
            52360211609639395,
            vec![0; 29],
            5,
            true,
            &[
                vec![(1, 13), (5, 19), (6, 15), (3, 8)],
                vec![(0, 9), (0, 12)],
                vec![(8, 16), (7, 6), (4, 6), (5, 16)],
            ],
        );
        for step in &mut case.scenario.steps {
            if let Step::Overlap { actions } = step {
                for action in actions {
                    if let Step::Call { call } = action
                        && call.handle == "client-1-0"
                        && let RpcRequest::StartWorkflowExecution(request) = &mut call.request
                    {
                        request.workflow_id_reuse_policy = 4;
                    }
                }
            }
        }
        let run = exploration::replay(&case).await.unwrap();
        // Admission refuses this pair before persistence
        // (service/frontend/workflow_handler.go:6184-6197 @ v1.31.0).
        assert!(run.witness.is_ok(), "{:?}", run.witness);
        let legacy = run
            .trace
            .iter()
            .find_map(|e| match e {
                Event::Invoke { task, request, .. } => match request.as_ref() {
                    RpcRequest::StartWorkflowExecution(r) if r.workflow_id_reuse_policy == 4 => {
                        Some(task)
                    }
                    _ => None,
                },
                _ => None,
            })
            .unwrap();
        let reply = run
            .trace
            .iter()
            .find_map(|e| match e {
                Event::Return { task, result } if task == legacy => Some(result),
                _ => None,
            })
            .unwrap();
        assert_eq!(
            reply.as_ref().unwrap().outcome.as_ref().unwrap_err().code,
            tonic::Code::InvalidArgument as i32
        );
        assert_eq!(
            reply
                .as_ref()
                .unwrap()
                .outcome
                .as_ref()
                .unwrap_err()
                .message,
            "Invalid WorkflowIDReusePolicy: WORKFLOW_ID_REUSE_POLICY_TERMINATE_IF_RUNNING cannot be used together with a WorkflowIDConflictPolicy"
        );
        assert!(
            !run.witness
                .unwrap()
                .commits
                .iter()
                .any(|c| c.call.origin.as_ref() == Some(legacy)
                    && !c.receipt.applied_runs.is_empty())
        );
    });
}
