//! Mechanics tests do not supply expected Temporal behaviour or ledger evidence. The
//! exception is `contracts`, whose comparisons take their expectations from the model.
mod activity_contracts;
mod contracts;
mod faults;
mod hint_hooks;
mod property9;
mod records;
mod scheduling;
mod store_hooks;
mod witness;

use super::*;
use crate::{
    program::{
        ActivityAttempt, CancellationMode, CommandMode, Instruction, Program, ProgramCommand, Proto,
    },
    replay::ReplayCase,
};
use proptest::prelude::*;
use tokeira_proto::{
    enums::{CommandType, EventType},
    public::temporal::api::command::v1 as command,
};

const SECOND: u64 = 1_000_000_000;

/// The deepest cluster tests needed 2,064–2,320 KiB in debug builds on
/// macOS arm64, exceeding the default 2 MiB test stack. A 4 MiB thread
/// leaves room for differences in frame sizes across builds and platforms.
/// Release builds needed far less, just 608–656 KiB for the same tests.
pub(super) fn on_cluster_stack<T: Send + 'static>(body: impl FnOnce() -> T + Send + 'static) -> T {
    std::thread::Builder::new()
        .name(
            std::thread::current()
                .name()
                .unwrap_or("cluster")
                .to_owned(),
        )
        .stack_size(4 * 1024 * 1024)
        .spawn(body)
        .expect("failed to spawn cluster test thread")
        .join()
        .unwrap_or_else(|panic| std::panic::resume_unwind(panic))
}

/// Build the future on the cluster thread so even non-Send fixtures run
/// entirely on the paused clock of their own current-thread runtime.
pub(super) fn run_paused<T: Send + 'static>(body: impl AsyncFnOnce() -> T + Send + 'static) -> T {
    on_cluster_stack(move || {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .start_paused(true)
            .build()
            .expect("failed to build cluster test runtime")
            .block_on(body())
    })
}

fn scenario() -> Scenario {
    Scenario {
        version: Version,
        key: "mechanics".into(),
        area: "workflow-activities".into(),
        setup: Setup {
            namespaces: vec![],
            search_attributes: vec![],
            queues: vec![
                Queue {
                    namespace: "default".into(),
                    name: "work".into(),
                    kind: TaskKind::Workflow,
                },
                Queue {
                    namespace: "default".into(),
                    name: "work".into(),
                    kind: TaskKind::Activity,
                },
            ],
            mode: FeatureMode::default(),
            execution_timeout_ns: 300 * SECOND,
            identities: BTreeMap::from([("worker".into(), "scripted-worker".into())]),
        },
        programs: BTreeMap::new(),
        steps: vec![],
        feature_pairs: vec![],
        sometimes: vec![],
        rule_keys: vec![],
        drain: DrainPolicy {
            max_steps: 1000,
            horizon_ns: 1000 * SECOND,
            passes: vec![PassKind::Timers, PassKind::Discovery],
        },
    }
}
fn call(handle: &str, request: RpcRequest) -> Step {
    Step::Call {
        call: Call {
            handle: handle.into(),
            request,
            metadata: Metadata::default(),
            send_deadline: true,
            references: vec![],
            deadline_ns: 600 * SECOND,
            pending: false,
        },
    }
}
fn start(id: &str) -> Step {
    call(
        &format!("start-{id}"),
        RpcRequest::StartWorkflowExecution(api::StartWorkflowExecutionRequest {
            namespace: "default".into(),
            workflow_id: id.into(),
            workflow_type: Some(common::WorkflowType {
                name: "program".into(),
            }),
            task_queue: Some(taskqueue::TaskQueue {
                name: "work".into(),
                ..Default::default()
            }),
            workflow_task_timeout: Some(prost_types::Duration {
                seconds: 30,
                nanos: 0,
            }),
            ..Default::default()
        }),
    )
}
fn poll(task: &str, kind: TaskKind) -> Step {
    Step::Poll {
        task: task.into(),
        worker: "worker".into(),
        task_kind: kind,
        namespace: "default".into(),
        queue: "work".into(),
        deadline_ns: 600 * SECOND,
    }
}
fn settled(handle: &str) -> Step {
    Step::Quiesce {
        condition: Condition::Completed {
            handle: handle.into(),
        },
        passes: vec![PassKind::Discovery],
        max_iterations: 20,
        advance_ns: 0,
        horizon_ns: SECOND,
    }
}

// The scheduler never advances time implicitly. Let all runnable work in
// the overlap settle first, then advance only for calls parked on backoff.
// Seven waits of at most 200 ms cover all eight attempts, independently
// of jitter. A separate outstanding worker poll must not hold up this step.
fn overlap_with_retries(scenario: &mut Scenario, mut actions: Vec<Step>) {
    let mut waits = Vec::new();
    for action in &mut actions {
        if let Step::Call { call } = action
            && !call.pending
        {
            call.pending = true;
            waits.push(Step::Quiesce {
                condition: Condition::Completed {
                    handle: call.handle.clone(),
                },
                passes: vec![],
                max_iterations: 7,
                advance_ns: SECOND / 5,
                horizon_ns: 7 * (SECOND / 5),
            });
        }
    }
    scenario.steps.push(Step::Overlap { actions });
    scenario.steps.extend(waits);
}
fn respond(task: &str, commands: Vec<command::Command>) -> Step {
    Step::Respond {
        task: task.into(),
        handle: format!("response-{task}"),
        response: RpcRequest::RespondWorkflowTaskCompleted(
            api::RespondWorkflowTaskCompletedRequest {
                namespace: "default".into(),
                identity: "scripted-worker".into(),
                commands,
                ..Default::default()
            },
        ),
    }
}
fn close() -> command::Command {
    command::Command {
        command_type: CommandType::CompleteWorkflowExecution as i32,
        attributes: Some(
            command::command::Attributes::CompleteWorkflowExecutionCommandAttributes(
                command::CompleteWorkflowExecutionCommandAttributes::default(),
            ),
        ),
        ..Default::default()
    }
}
fn timer() -> command::Command {
    command::Command {
        command_type: CommandType::StartTimer as i32,
        attributes: Some(command::command::Attributes::StartTimerCommandAttributes(
            command::StartTimerCommandAttributes {
                timer_id: "timer".into(),
                start_to_fire_timeout: Some(prost_types::Duration {
                    seconds: 5,
                    nanos: 0,
                }),
            },
        )),
        ..Default::default()
    }
}
fn activity() -> command::Command {
    command::Command {
        command_type: CommandType::ScheduleActivityTask as i32,
        attributes: Some(
            command::command::Attributes::ScheduleActivityTaskCommandAttributes(
                command::ScheduleActivityTaskCommandAttributes {
                    activity_id: "activity".into(),
                    activity_type: Some(common::ActivityType {
                        name: "activity".into(),
                    }),
                    task_queue: Some(taskqueue::TaskQueue {
                        name: "work".into(),
                        ..Default::default()
                    }),
                    start_to_close_timeout: Some(prost_types::Duration {
                        seconds: 20,
                        nanos: 0,
                    }),
                    schedule_to_close_timeout: Some(prost_types::Duration {
                        seconds: 60,
                        nanos: 0,
                    }),
                    ..Default::default()
                },
            ),
        ),
        ..Default::default()
    }
}
fn signal(id: &str) -> Step {
    call(
        "signal",
        RpcRequest::SignalWorkflowExecution(api::SignalWorkflowExecutionRequest {
            namespace: "default".into(),
            workflow_execution: Some(common::WorkflowExecution {
                workflow_id: id.into(),
                run_id: String::new(),
            }),
            signal_name: "wake".into(),
            ..Default::default()
        }),
    )
}

fn examples() -> Vec<Scenario> {
    let mut activity_case = scenario();
    activity_case.key = "activity-completion".into();
    activity_case.steps = vec![
        start("run"),
        poll("workflow", TaskKind::Workflow),
        settled("workflow"),
        respond("workflow", vec![activity()]),
        poll("activity", TaskKind::Activity),
        settled("activity"),
        Step::Heartbeat {
            task: "activity".into(),
            handle: "heartbeat".into(),
            request: RpcRequest::RecordActivityTaskHeartbeat(
                api::RecordActivityTaskHeartbeatRequest {
                    namespace: "default".into(),
                    ..Default::default()
                },
            ),
            cancellation: HeartbeatCancellation::Retain,
        },
        Step::Respond {
            task: "activity".into(),
            handle: "activity-result".into(),
            response: RpcRequest::RespondActivityTaskCompleted(
                api::RespondActivityTaskCompletedRequest {
                    namespace: "default".into(),
                    identity: "scripted-worker".into(),
                    ..Default::default()
                },
            ),
        },
        poll("finish", TaskKind::Workflow),
        settled("finish"),
        respond("finish", vec![close()]),
    ];
    let mut timer_case = scenario();
    timer_case.key = "timer-explicit-time".into();
    timer_case.steps = vec![
        start("run"),
        poll("workflow", TaskKind::Workflow),
        settled("workflow"),
        respond("workflow", vec![timer()]),
        Step::Pass {
            pass: PassKind::Timers,
        },
        Step::Advance {
            by: Advance::Duration { nanos: 5 * SECOND },
        },
        Step::Pass {
            pass: PassKind::Timers,
        },
        poll("finish", TaskKind::Workflow),
        settled("finish"),
        respond("finish", vec![close()]),
    ];
    let mut signal_case = scenario();
    signal_case.key = "signal-held-task".into();
    signal_case.steps = vec![
        start("run"),
        poll("workflow", TaskKind::Workflow),
        settled("workflow"),
        signal("run"),
        respond("workflow", vec![]),
        poll("finish", TaskKind::Workflow),
        settled("finish"),
        respond("finish", vec![close()]),
    ];
    let mut overlap_case = scenario();
    overlap_case.key = "overlap-calls".into();
    overlap_case.steps = vec![Step::Overlap {
        actions: vec![start("run"), start("other")],
    }];
    let mut quiesce_case = scenario();
    quiesce_case.key = "quiesce-timeout".into();
    quiesce_case.setup.execution_timeout_ns = 2 * SECOND;
    quiesce_case.steps = vec![
        start("run"),
        Step::Quiesce {
            condition: Condition::History {
                namespace: "default".into(),
                workflow_id: "run".into(),
                run_id: String::new(),
                event_type: EventType::WorkflowExecutionTimedOut as i32,
                count: 1,
            },
            passes: vec![PassKind::WorkflowTimeouts],
            max_iterations: 4,
            advance_ns: SECOND,
            horizon_ns: 4 * SECOND,
        },
    ];
    let mut exhausted = quiesce_case.clone();
    exhausted.key = "quiesce-exhaustion".into();
    exhausted.steps[1] = Step::Quiesce {
        condition: Condition::History {
            namespace: "default".into(),
            workflow_id: "run".into(),
            run_id: String::new(),
            event_type: EventType::WorkflowExecutionCompleted as i32,
            count: 1,
        },
        passes: vec![PassKind::Timers],
        max_iterations: 2,
        advance_ns: SECOND,
        horizon_ns: 2 * SECOND,
    };
    vec![
        activity_case,
        timer_case,
        signal_case,
        overlap_case,
        quiesce_case,
        exhausted,
    ]
}

async fn run(
    case: &Scenario,
    seed: u64,
) -> (Vec<Observation>, Vec<HistoryEvent>, Option<HarnessError>) {
    let mut cluster = TestCluster::new(case, seed).await.unwrap();
    let observer = cluster.observer();
    let mut trace = vec![];
    let mut error = None;
    for step in case.steps.clone() {
        match cluster.step(step).await {
            Ok(value) => trace.push(value),
            Err(value) => {
                error = Some(value);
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
        vec![]
    };
    cluster.shutdown().await.unwrap();
    assert_eq!(observer.remaining_tasks(), 0);
    (trace, history, error)
}

#[test]
fn sequential_examples_repeat_exact_responses_histories_ids_and_times() {
    run_paused(async || {
        for case in examples() {
            let first = run(&case, 123).await;
            let second = run(&case, 123).await;
            assert_eq!(first, second, "{}", case.key);
            if case.key == "quiesce-exhaustion" {
                assert_eq!(first.2.unwrap().class, FailureClass::Incomplete);
            } else {
                assert!(first.2.is_none(), "{}: {:?}", case.key, first.2);
                assert!(!first.1.is_empty());
                let required = match case.key.as_str() {
                    "activity-completion" => vec![
                        EventType::ActivityTaskCompleted,
                        EventType::WorkflowExecutionCompleted,
                    ],
                    "timer-explicit-time" => {
                        vec![EventType::TimerFired, EventType::WorkflowExecutionCompleted]
                    }
                    "signal-held-task" => vec![
                        EventType::WorkflowExecutionSignaled,
                        EventType::WorkflowExecutionCompleted,
                    ],
                    "quiesce-timeout" => vec![EventType::WorkflowExecutionTimedOut],
                    _ => vec![EventType::WorkflowExecutionStarted],
                };
                for kind in required {
                    assert!(
                        first.1.iter().any(|event| event.event_type == kind as i32),
                        "{} did not exercise {kind:?}",
                        case.key
                    );
                }
                for observation in &first.0 {
                    if let Observation::Completed { reply, .. } = observation {
                        assert!(reply.outcome.is_ok(), "{}: {:?}", case.key, reply);
                    }
                }
            }
        }
    });
}

#[test]
fn timer_needs_both_advance_and_pass() {
    run_paused(async || {
        let mut cluster = TestCluster::new(&scenario(), 5).await.unwrap();
        for step in [
            start("run"),
            poll("task", TaskKind::Workflow),
            settled("task"),
            respond("task", vec![timer()]),
        ] {
            cluster.step(step).await.unwrap();
        }
        cluster
            .step(Step::Pass {
                pass: PassKind::Timers,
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
                .any(|e| e.event_type == EventType::TimerFired as i32)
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
                .any(|e| e.event_type == EventType::TimerFired as i32)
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
                .any(|e| e.event_type == EventType::TimerFired as i32)
        );
        cluster.shutdown().await.unwrap();
    });
}

#[test]
fn descriptor_methods_equal_typed_adapter_methods() {
    on_cluster_stack(|| {
        let pool = crate::rpc::descriptors();
        let expected: BTreeSet<_> = pool
            .services()
            .filter(|s| matches!(s.name(), "WorkflowService" | "OperatorService"))
            .flat_map(|s| {
                s.methods()
                    .map(|m| format!("{}/{}", s.full_name(), m.name()))
                    .collect::<Vec<_>>()
            })
            .collect();
        let methods: BTreeSet<_> = crate::rpc::METHODS
            .iter()
            .map(|s| (*s).to_owned())
            .collect();
        assert_eq!(methods.len(), crate::rpc::METHODS.len());
        assert_eq!(expected, methods);
    });
}

#[test]
fn scenario_program_and_replay_text_round_trip_and_fail_closed() {
    on_cluster_stack(|| {
        for mut case in examples() {
            case.programs.insert(
                "workflow".into(),
                Program {
                    instructions: vec![Instruction::Commands {
                        commands: vec![ProgramCommand {
                            key: "a".into(),
                            command: Proto(activity()),
                            mode: CommandMode::WaitCompletion,
                            cancellation: CancellationMode::TryCancel,
                            attempts: vec![ActivityAttempt::NeverAnswer {}],
                            nexus_handler: vec![],
                        }],
                    }],
                },
            );
            assert_eq!(Scenario::from_text(&case.to_text().unwrap()).unwrap(), case);
            let replay = ReplayCase::new(case.clone(), 99);
            assert_eq!(
                ReplayCase::from_text(&replay.to_text().unwrap()).unwrap(),
                replay
            );
            let mut json = serde_json::to_value(&case).unwrap();
            json["version"] = 2.into();
            assert!(Scenario::from_text(&json.to_string()).is_err());
            json["version"] = 1.into();
            json["unexpected"] = true.into();
            assert!(Scenario::from_text(&json.to_string()).is_err());
            let mut json = serde_json::to_value(&replay).unwrap();
            json["unexpected"] = true.into();
            assert!(ReplayCase::from_text(&json.to_string()).is_err());
        }
        let request =
            RpcRequest::StartWorkflowExecution(api::StartWorkflowExecutionRequest::default());
        let mut value = serde_json::to_value(request).unwrap();
        value["message"]["unknownField"] = true.into();
        assert!(serde_json::from_value::<RpcRequest>(value).is_err());
    });
}

// Feature: conformance-harness, Property 7
// Isolated stores and complete pagination survive every teardown path without live tasks.
proptest! {
    #![proptest_config(ProptestConfig { cases: 100, failure_persistence: None, ..ProptestConfig::default() })]
    #[test]
    fn fixture_isolation_and_teardown(seed in any::<u64>(), path in 0u8..4, signals in 1usize..6) {
        run_paused(async move || {
            let sockets = socket_fds();
            let case = scenario();
            let mut first = TestCluster::new(&case, seed).await.unwrap();
            let mut second = TestCluster::new(&case, seed.wrapping_add(1)).await.unwrap();
            let a = first.observer(); let b = second.observer();
            first.step(start("run")).await.unwrap();
            for index in 0..signals {
                let Step::Call { mut call } = signal("run") else { unreachable!() };
                call.handle = format!("signal-{index}");
                first.step(Step::Call { call }).await.unwrap();
            }
            let history = first.history("default", "run", "", 1).await.unwrap();
            let whole = first.history("default", "run", "", 100).await.unwrap();
            assert!(history.pages.len() > 1);
            assert_eq!(history.events, whole.events);
            let absent = second.history("default", "run", "", 1).await.unwrap();
            assert_eq!(absent.pages[0].outcome.as_ref().unwrap_err().code, tonic::Code::NotFound as i32);
            first.step(poll("parked", TaskKind::Activity)).await.unwrap();
            assert_eq!(first.elapsed_ns, 0);
            assert_eq!(socket_fds(), sockets, "direct fixtures opened a socket");
            match path {
                0 => { first.shutdown().await.unwrap(); drop(first); }
                1 => { let error = first.step(respond("missing", vec![])).await.unwrap_err(); assert_eq!(error.class, FailureClass::Input); drop(first); }
                2 => {
                    let task = tokio::spawn(async move {
                        let step = first.step(poll("panic-step", TaskKind::Activity));
                        tokio::pin!(step);
                        poll_fn(|cx| -> Poll<()> {
                            assert!(step.as_mut().poll(cx).is_pending());
                            panic!("step failed during unwind");
                        }).await;
                    });
                    assert!(task.await.unwrap_err().is_panic());
                }
                _ => drop(first),
            }
            drive(a.join()).await.unwrap();
            assert_eq!(a.remaining_tasks(), 0);
            assert!(b.remaining_tasks() > 0);
            let started = second.step(start("run")).await.unwrap();
            assert!(matches!(started, Observation::Completed { reply: Reply { outcome: Ok(_), .. }, .. }), "{started:?}");
            second.shutdown().await.unwrap();
            assert_eq!(b.remaining_tasks(), 0);
            assert_eq!(socket_fds(), sockets, "teardown retained a socket");
        });
    }
}

#[test]
fn passes_modes_and_time_guard_are_explicit() {
    run_paused(async || {
        for standalone in [false, true] {
            let mut case = scenario();
            case.setup.mode.standalone_activities = standalone;
            case.setup.mode.eager_activities = standalone;
            let mut cluster = TestCluster::new(&case, 9).await.unwrap();
            assert_eq!(
                cluster.passes.contains_key(&PassKind::ChasmSweep),
                standalone
            );
            let kinds: Vec<_> = cluster.passes.keys().copied().collect();
            for kind in kinds {
                let observation = cluster.step(Step::Pass { pass: kind }).await.unwrap();
                let Observation::Pass(pass) = observation else {
                    panic!("pass observation")
                };
                assert!(!pass.fallback.is_zero());
            }
            cluster
                .step(poll("waiting", TaskKind::Activity))
                .await
                .unwrap();
            for _ in 0..100 {
                tokio::task::yield_now().await;
            }
            assert_eq!(Instant::now(), cluster.origin);
            cluster
                .step(Step::Advance {
                    by: Advance::NextDeadline {},
                })
                .await
                .unwrap();
            assert!(cluster.slots["waiting"].reply.is_some());
            cluster.shutdown().await.unwrap();
        }
        let mut cluster = TestCluster::new(&scenario(), 10).await.unwrap();
        tokio::time::advance(Duration::from_nanos(1)).await;
        assert_eq!(
            cluster
                .step(Step::Pass {
                    pass: PassKind::Timers
                })
                .await
                .unwrap_err()
                .class,
            FailureClass::Fixture
        );
        assert_eq!(cluster.observer().remaining_tasks(), 0);
        let mut cluster = TestCluster::new(&scenario(), 10).await.unwrap();
        assert_eq!(
            cluster
                .step(Step::Pass {
                    pass: PassKind::ChasmSweep
                })
                .await
                .unwrap_err()
                .class,
            FailureClass::Input
        );
    });
}

#[test]
fn invalid_references_fail_before_dispatch_and_cancel_pending_work() {
    run_paused(async || {
        for bad in 0..6 {
            let mut cluster = TestCluster::new(&scenario(), 5).await.unwrap();
            cluster.step(start("run")).await.unwrap();
            cluster
                .step(poll("held", TaskKind::Workflow))
                .await
                .unwrap();
            cluster.step(settled("held")).await.unwrap();
            let step = match bad {
                0 => respond("missing", vec![]),
                1 => Step::Respond {
                    task: "held".into(),
                    handle: "wrong".into(),
                    response: RpcRequest::RespondActivityTaskCompleted(
                        api::RespondActivityTaskCompletedRequest::default(),
                    ),
                },
                2 => {
                    cluster.step(respond("held", vec![])).await.unwrap();
                    respond("held", vec![])
                }
                3 => start("run"),
                4 => {
                    cluster
                        .step(Step::Advance {
                            by: Advance::Duration {
                                nanos: 600 * SECOND,
                            },
                        })
                        .await
                        .unwrap();
                    respond("held", vec![])
                }
                _ => Step::Call {
                    call: Call {
                        handle: "wrong-token-reference".into(),
                        request: RpcRequest::RespondActivityTaskCompleted(
                            api::RespondActivityTaskCompletedRequest::default(),
                        ),
                        metadata: Metadata::default(),
                        send_deadline: true,
                        references: vec![Reference {
                            target: vec!["taskToken".into()],
                            source: ReferenceSource::Result {
                                handle: "held".into(),
                                field: ResultField::TaskToken,
                            },
                        }],
                        deadline_ns: SECOND,
                        pending: false,
                    },
                },
            };
            assert_eq!(
                cluster.step(step).await.unwrap_err().class,
                FailureClass::Input
            );
            assert_eq!(cluster.observer().remaining_tasks(), 0);
        }
    });
}

#[test]
fn logical_identity_and_run_references_preserve_seeded_results() {
    run_paused(async || {
        let mut cluster = TestCluster::new(&scenario(), 5).await.unwrap();
        cluster.step(start("run")).await.unwrap();
        let Step::Call { mut call } = signal("run") else {
            unreachable!()
        };
        call.references = vec![
            Reference {
                target: vec!["workflowExecution".into(), "runId".into()],
                source: ReferenceSource::Result {
                    handle: "start-run".into(),
                    field: ResultField::RunId,
                },
            },
            Reference {
                target: vec!["identity".into()],
                source: ReferenceSource::Identity {
                    name: "worker".into(),
                },
            },
        ];
        let observation = cluster.step(Step::Call { call }).await.unwrap();
        assert!(matches!(
            observation,
            Observation::Completed {
                reply: Reply { outcome: Ok(_), .. },
                ..
            }
        ));
        cluster.shutdown().await.unwrap();
    });
}

#[test]
fn query_tokens_and_query_ids_repeat_with_seed() {
    run_paused(async || {
        let mut observations = vec![];
        for _ in 0..2 {
            let mut cluster = TestCluster::new(&scenario(), 42).await.unwrap();
            for step in [
                start("run"),
                poll("task", TaskKind::Workflow),
                settled("task"),
                respond("task", vec![]),
            ] {
                cluster.step(step).await.unwrap();
            }
            let Step::Call { mut call } = call(
                "query",
                RpcRequest::QueryWorkflow(api::QueryWorkflowRequest {
                    namespace: "default".into(),
                    execution: Some(common::WorkflowExecution {
                        workflow_id: "run".into(),
                        run_id: String::new(),
                    }),
                    query: Some(
                        tokeira_proto::public::temporal::api::query::v1::WorkflowQuery {
                            query_type: "state".into(),
                            ..Default::default()
                        },
                    ),
                    ..Default::default()
                }),
            ) else {
                unreachable!()
            };
            call.pending = true;
            cluster.step(Step::Call { call }).await.unwrap();
            cluster
                .step(poll("query-task", TaskKind::Workflow))
                .await
                .unwrap();
            cluster.step(settled("query-task")).await.unwrap();
            observations.push(cluster.slots["query-task"].reply.clone());
            assert!(cluster.slots["query-task"].token.is_some());
            cluster.shutdown().await.unwrap();
        }
        assert_eq!(observations[0], observations[1]);
    });
}

#[test]
fn independent_runtime_clock_domains_do_not_advance_each_other() {
    on_cluster_stack(|| {
        let a = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .start_paused(true)
            .build()
            .unwrap();
        let b = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .start_paused(true)
            .build()
            .unwrap();
        let case = scenario();
        let mut first = a.block_on(TestCluster::new(&case, 1)).unwrap();
        let second = b.block_on(TestCluster::new(&case, 2)).unwrap();
        a.block_on(first.step(Step::Advance {
            by: Advance::Duration { nanos: SECOND },
        }))
        .unwrap();
        b.block_on(async {
            second.check_time().unwrap();
            assert_eq!(Instant::now(), second.origin);
        });
        a.block_on(first.shutdown()).unwrap();
        b.block_on(second.shutdown()).unwrap();
    });
}

#[cfg(target_os = "linux")]
fn socket_fds() -> BTreeSet<String> {
    std::fs::read_dir("/proc/self/fd")
        .unwrap()
        .filter_map(|entry| {
            let entry = entry.unwrap();
            let target = std::fs::read_link(entry.path()).ok()?;
            let target = target.to_string_lossy();
            target
                .starts_with("socket:")
                .then(|| format!("{}:{target}", entry.file_name().to_string_lossy()))
        })
        .collect()
}

#[cfg(target_os = "macos")]
fn socket_fds() -> BTreeSet<String> {
    let output = std::process::Command::new("/usr/sbin/lsof")
        .args(["-nP", "-a", "-p", &std::process::id().to_string(), "-Fft"])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "socket inspection: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let mut fd = "";
    let mut result = BTreeSet::new();
    let text = std::str::from_utf8(&output.stdout).unwrap();
    for line in text.lines() {
        if let Some(value) = line.strip_prefix('f') {
            fd = value;
        }
        if matches!(line, "tIPv4" | "tIPv6" | "tunix") {
            result.insert(format!("{fd}:{line}"));
        }
    }
    result
}

#[test]
fn overlap_validates_live_tasks_before_any_child_consumes_them() {
    run_paused(async || {
        for reverse in [false, true] {
            let mut case = examples().remove(0);
            let mut children: Vec<_> = case.steps.drain(6..8).collect();
            if reverse {
                children.reverse();
            }
            case.steps.insert(6, Step::Overlap { actions: children });
            let result = run(&case, 17).await;
            assert!(result.2.is_none(), "{:?}", result.2);
        }
    });
}

#[test]
fn negative_wire_values_round_trip_without_accepting_unknown_fields() {
    on_cluster_stack(|| {
        let request = RpcRequest::StartWorkflowExecution(api::StartWorkflowExecutionRequest {
            workflow_execution_timeout: Some(prost_types::Duration {
                seconds: 1,
                nanos: -1,
            }),
            ..Default::default()
        });
        let mut bound = request.clone();
        bound
            .bind(
                &["identity".into()],
                prost_reflect::Value::String("worker".into()),
            )
            .unwrap();
        assert!(
            bound
                .bind(
                    &["identity".into()],
                    prost_reflect::Value::Bytes(vec![1].into())
                )
                .is_err()
        );
        let RpcRequest::StartWorkflowExecution(value) = bound else {
            unreachable!()
        };
        assert_eq!(value.workflow_execution_timeout.unwrap().nanos, -1);
        assert_eq!(value.identity, "worker");
        let encoded = serde_json::to_value(&request).unwrap();
        assert!(encoded["message"].get("$protobuf").is_some());
        assert_eq!(
            serde_json::from_value::<RpcRequest>(encoded.clone()).unwrap(),
            request
        );
        let mut unknown = encoded;
        // An unknown root wire field must not disappear during typed decoding.
        let bytes = unknown["message"]["$protobuf"].as_array_mut().unwrap();
        bytes.extend([0xf8u8, 0x07, 0x01].map(serde_json::Value::from));
        assert!(serde_json::from_value::<RpcRequest>(unknown).is_err());
        let nested = serde_json::json!({"$protobuf": [0x32, 0x03, 0xf8, 0x07, 0x01]});
        assert!(
            crate::rpc::from_proto_json::<api::StartWorkflowExecutionRequest>(
                nested,
                "temporal.api.workflowservice.v1.StartWorkflowExecutionRequest"
            )
            .is_err()
        );
    });
}

#[test]
fn setup_registers_namespaces_attributes_and_queues_through_services() {
    run_paused(async || {
        let mut case = scenario();
        case.setup.namespaces.push(RpcRequest::RegisterNamespace(
            api::RegisterNamespaceRequest {
                namespace: "scenario".into(),
                workflow_execution_retention_period: Some(prost_types::Duration {
                    seconds: 604_800,
                    nanos: 0,
                }),
                ..Default::default()
            },
        ));
        case.setup
            .search_attributes
            .push(RpcRequest::AddSearchAttributes(
                tokeira_proto::operatorservice::AddSearchAttributesRequest {
                    namespace: "scenario".into(),
                    search_attributes: [(
                        "CaseKeyword".into(),
                        tokeira_proto::enums::IndexedValueType::Keyword as i32,
                    )]
                    .into_iter()
                    .collect(),
                },
            ));
        case.setup.queues.push(Queue {
            namespace: "scenario".into(),
            name: "custom".into(),
            kind: TaskKind::Workflow,
        });
        let first = TestCluster::new(&case, 1).await.unwrap();
        let second = TestCluster::new(&scenario(), 1).await.unwrap();
        let describe = RpcRequest::DescribeNamespace(api::DescribeNamespaceRequest {
            namespace: "scenario".into(),
            ..Default::default()
        });
        assert!(
            first
                .adapter
                .invoke(describe.clone(), Metadata::default(), None)
                .await
                .unwrap()
                .outcome
                .is_ok()
        );
        assert_eq!(
            second
                .adapter
                .invoke(describe, Metadata::default(), None)
                .await
                .unwrap()
                .outcome
                .unwrap_err()
                .code,
            tonic::Code::NotFound as i32
        );
        let reply = first
            .adapter
            .invoke(
                RpcRequest::ListSearchAttributes(
                    tokeira_proto::operatorservice::ListSearchAttributesRequest {
                        namespace: "scenario".into(),
                    },
                ),
                Metadata::default(),
                None,
            )
            .await
            .unwrap();
        let RpcResponse::ListSearchAttributes(attributes) = *reply.outcome.unwrap() else {
            panic!("operator response")
        };
        assert!(attributes.custom_attributes.contains_key("CaseKeyword"));
        first.shutdown().await.unwrap();
        second.shutdown().await.unwrap();
    });
}

#[test]
fn next_deadline_rejects_unknown_fields() {
    on_cluster_stack(|| {
        assert_eq!(
            serde_json::from_str::<Advance>(r#"{"kind":"NextDeadline"}"#).unwrap(),
            Advance::NextDeadline {}
        );
        assert!(
            serde_json::from_str::<Advance>(r#"{"kind":"NextDeadline","extra":true}"#).is_err()
        );
    });
}

#[test]
fn calls_settled_rejects_unknown_fields() {
    on_cluster_stack(|| {
        assert_eq!(
            serde_json::from_str::<Condition>(r#"{"kind":"CallsSettled"}"#).unwrap(),
            Condition::CallsSettled {}
        );
        assert!(
            serde_json::from_str::<Condition>(r#"{"kind":"CallsSettled","extra":true}"#).is_err()
        );
    });
}

#[test]
fn never_answer_rejects_unknown_fields() {
    on_cluster_stack(|| {
        assert_eq!(
            serde_json::from_str::<ActivityAttempt>(r#"{"kind":"NeverAnswer"}"#).unwrap(),
            ActivityAttempt::NeverAnswer {}
        );
        assert!(
            serde_json::from_str::<ActivityAttempt>(r#"{"kind":"NeverAnswer","extra":true}"#)
                .is_err()
        );
    });
}

fn with_deadline(mut step: Step, nanos: u64) -> Step {
    match &mut step {
        Step::Call { call } => call.deadline_ns = nanos,
        Step::Poll { deadline_ns, .. } => *deadline_ns = nanos,
        _ => panic!("call or poll required"),
    }
    step
}

#[test]
fn empty_poll_returns_on_the_edges_schedule_before_the_call_deadline() {
    run_paused(async || {
        for kind in [TaskKind::Workflow, TaskKind::Activity] {
            let mut cluster = TestCluster::new(&scenario(), 1).await.unwrap();
            cluster
                .step(with_deadline(poll("empty", kind), 5 * SECOND))
                .await
                .unwrap();
            cluster
                .step(Step::Advance {
                    by: Advance::Duration {
                        nanos: 4 * SECOND - 1_000_000,
                    },
                })
                .await
                .unwrap();
            assert!(cluster.slots["empty"].reply.is_none());
            cluster
                .step(Step::Advance {
                    by: Advance::Duration { nanos: 1_000_000 },
                })
                .await
                .unwrap();
            let reply = cluster.slots["empty"]
                .reply
                .as_ref()
                .expect("edge returned before caller deadline");
            assert_eq!(reply.source, adapter::ReplySource::Service);
            match reply.outcome.as_deref().unwrap() {
                RpcResponse::PollWorkflowTaskQueue(response) => {
                    assert!(response.task_token.is_empty())
                }
                RpcResponse::PollActivityTaskQueue(response) => {
                    assert!(response.task_token.is_empty())
                }
                other => panic!("unexpected poll response {other:?}"),
            }
            assert!(cluster.expected < cluster.slots["empty"].deadline);
            cluster.shutdown().await.unwrap();
        }
    });
}

fn empty_activity_poll() -> Call {
    let Step::Call { call } = call(
        "empty",
        RpcRequest::PollActivityTaskQueue(api::PollActivityTaskQueueRequest {
            namespace: "default".into(),
            task_queue: Some(taskqueue::TaskQueue {
                name: "work".into(),
                ..Default::default()
            }),
            ..Default::default()
        }),
    ) else {
        unreachable!()
    };
    call
}

#[test]
fn an_explicit_server_deadline_keeps_the_fixture_backstop() {
    run_paused(async || {
        let mut cluster = TestCluster::new(&scenario(), 2).await.unwrap();
        let mut call = empty_activity_poll();
        call.deadline_ns = 5 * SECOND;
        call.pending = true;
        call.metadata
            .entries
            .push(("grpc-timeout".into(), b"120S".to_vec()));
        cluster.step(Step::Call { call }).await.unwrap();
        cluster
            .step(Step::Advance {
                by: Advance::Duration { nanos: 4 * SECOND },
            })
            .await
            .unwrap();
        assert!(cluster.slots["empty"].reply.is_none());
        cluster
            .step(Step::Advance {
                by: Advance::NextDeadline {},
            })
            .await
            .unwrap();
        let reply = cluster.slots["empty"].reply.as_ref().unwrap();
        assert_eq!(reply.source, adapter::ReplySource::FixtureDeadline);
        assert_eq!(
            reply.outcome.as_ref().unwrap_err().code,
            tonic::Code::DeadlineExceeded as i32
        );
        assert_eq!(
            serde_json::from_str::<Reply>(&serde_json::to_string(reply).unwrap()).unwrap(),
            *reply
        );
        let service = Reply::status(tonic::Status::deadline_exceeded("server deadline"));
        assert_eq!(service.source, adapter::ReplySource::Service);
        cluster.shutdown().await.unwrap();
    });
}

// A task poll that sends no deadline is refused by the service at once, as v1.31.0
// refuses it (`ValidateLongPollContextTimeoutIsSet`, `common/util.go @ v1.31.0`), so the
// reply is the service's rather than the fixture's backstop.
#[test]
fn a_task_poll_without_a_server_deadline_gets_the_services_refusal() {
    run_paused(async || {
        let mut cluster = TestCluster::new(&scenario(), 2).await.unwrap();
        let mut call = empty_activity_poll();
        call.deadline_ns = 5 * SECOND;
        call.pending = true;
        call.send_deadline = false;
        cluster.step(Step::Call { call }).await.unwrap();
        cluster
            .step(Step::Advance {
                by: Advance::Duration { nanos: 1_000_000 },
            })
            .await
            .unwrap();
        let reply = cluster.slots["empty"].reply.as_ref().unwrap();
        assert_eq!(reply.source, adapter::ReplySource::Service);
        let status = reply.outcome.as_ref().unwrap_err();
        assert_eq!(status.code, tonic::Code::InvalidArgument as i32);
        assert_eq!(status.message, "Context timeout is not set.");
        cluster.shutdown().await.unwrap();
    });
}

#[test]
fn text_calls_default_to_sending_deadlines_and_can_omit_them() {
    on_cluster_stack(|| {
        let Step::Call { call } = start("run") else {
            unreachable!()
        };
        let mut json = serde_json::to_value(call).unwrap();
        json.as_object_mut().unwrap().remove("send_deadline");
        assert!(
            serde_json::from_value::<Call>(json.clone())
                .unwrap()
                .send_deadline
        );
        json["send_deadline"] = false.into();
        assert!(!serde_json::from_value::<Call>(json).unwrap().send_deadline);
    });
}

#[test]
fn every_client_start_gets_the_setup_timeout_without_replacing_explicit_values() {
    run_paused(async || {
        let mut case = scenario();
        case.setup.execution_timeout_ns += 123;
        let mut cluster = TestCluster::new(&case, 3).await.unwrap();
        for (index, explicit) in [
            None,
            Some(prost_types::Duration {
                seconds: 7,
                nanos: 0,
            }),
            Some(prost_types::Duration::default()),
        ]
        .into_iter()
        .enumerate()
        {
            let start = api::StartWorkflowExecutionRequest {
                workflow_execution_timeout: explicit,
                ..Default::default()
            };
            let requests = [
                RpcRequest::StartWorkflowExecution(start.clone()),
                RpcRequest::SignalWithStartWorkflowExecution(
                    api::SignalWithStartWorkflowExecutionRequest {
                        workflow_execution_timeout: explicit,
                        ..Default::default()
                    },
                ),
                RpcRequest::ExecuteMultiOperation(api::ExecuteMultiOperationRequest {
                    operations: vec![api::execute_multi_operation_request::Operation {
                        operation: Some(
                            api::execute_multi_operation_request::operation::Operation::StartWorkflow(
                                start,
                            ),
                        ),
                    }],
                    ..Default::default()
                }),
            ];
            for (kind, request) in requests.into_iter().enumerate() {
                let Step::Call { call } = call(&format!("start-{index}-{kind}"), request) else {
                    unreachable!()
                };
                let Prepared::Call(call) = cluster.reserve(call, None).unwrap() else {
                    unreachable!()
                };
                let actual = match call.request {
                    RpcRequest::StartWorkflowExecution(r) => r.workflow_execution_timeout,
                    RpcRequest::SignalWithStartWorkflowExecution(r) => r.workflow_execution_timeout,
                    RpcRequest::ExecuteMultiOperation(r) => {
                        let Some(
                            api::execute_multi_operation_request::operation::Operation::StartWorkflow(
                                start,
                            ),
                        ) = &r.operations[0].operation
                        else {
                            unreachable!()
                        };
                        start.workflow_execution_timeout
                    }
                    _ => unreachable!(),
                };
                assert_eq!(
                    actual,
                    Some(explicit.unwrap_or(prost_types::Duration {
                        seconds: 300,
                        nanos: 123
                    }))
                );
            }
        }
        cluster.shutdown().await.unwrap();
    });
}

#[test]
fn completed_run_results_survive_deadlines_but_pending_results_are_unreadable() {
    run_paused(async || {
        let mut cluster = TestCluster::new(&scenario(), 4).await.unwrap();
        cluster
            .step(with_deadline(start("run"), SECOND))
            .await
            .unwrap();
        cluster
            .step(poll("pending", TaskKind::Activity))
            .await
            .unwrap();
        let Step::Call { mut call } = signal("run") else {
            unreachable!()
        };
        call.references.push(Reference {
            target: vec!["workflowExecution".into(), "runId".into()],
            source: ReferenceSource::Result {
                handle: "pending".into(),
                field: ResultField::RunId,
            },
        });
        let error = cluster
            .resolve(call.request.clone(), &call.references)
            .unwrap_err();
        assert_eq!(error.class, FailureClass::Input);
        assert!(error.message.contains("still pending"));
        call.references[0].source = ReferenceSource::Result {
            handle: "start-run".into(),
            field: ResultField::RunId,
        };
        cluster
            .step(Step::Advance {
                by: Advance::Duration { nanos: 2 * SECOND },
            })
            .await
            .unwrap();
        let observed = cluster.step(Step::Call { call }).await.unwrap();
        assert!(
            matches!(
                observed,
                Observation::Completed {
                    reply: Reply { outcome: Ok(_), .. },
                    ..
                }
            ),
            "{observed:?}"
        );
        cluster.shutdown().await.unwrap();
    });
}

#[test]
fn next_deadline_uses_only_pending_calls_and_unconsumed_held_tasks() {
    run_paused(async || {
        let mut cluster = TestCluster::new(&scenario(), 5).await.unwrap();
        cluster
            .step(with_deadline(start("first"), SECOND))
            .await
            .unwrap();
        cluster
            .step(with_deadline(
                poll("consumed", TaskKind::Workflow),
                3 * SECOND,
            ))
            .await
            .unwrap();
        cluster.step(settled("consumed")).await.unwrap();
        cluster
            .step(respond("consumed", vec![close()]))
            .await
            .unwrap();
        cluster
            .step(with_deadline(start("second"), SECOND))
            .await
            .unwrap();
        cluster
            .step(with_deadline(poll("held", TaskKind::Workflow), 8 * SECOND))
            .await
            .unwrap();
        cluster.step(settled("held")).await.unwrap();
        cluster
            .step(with_deadline(
                poll("pending", TaskKind::Activity),
                10 * SECOND,
            ))
            .await
            .unwrap();
        assert_eq!(
            cluster
                .step(Step::Advance {
                    by: Advance::NextDeadline {}
                })
                .await
                .unwrap(),
            Observation::Advanced(8 * SECOND)
        );
        assert_eq!(
            cluster
                .step(Step::Advance {
                    by: Advance::NextDeadline {}
                })
                .await
                .unwrap(),
            Observation::Advanced(2 * SECOND)
        );
        let error = cluster
            .step(Step::Advance {
                by: Advance::NextDeadline {},
            })
            .await
            .unwrap_err();
        assert_eq!(error.class, FailureClass::Input);
        assert_eq!(error.message, "no live deadline");
    });
}
