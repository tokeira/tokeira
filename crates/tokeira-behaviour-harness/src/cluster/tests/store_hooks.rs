//! Per-stack repository instrumentation exercised through direct service calls.

use super::*;
use std::{pin::Pin, sync::Mutex as StdMutex};
use tokeira_runtime::test_hooks::{
    StoreAccess, StoreCall, StoreCompletion, StoreDecision, StoreFault, StoreOutcome,
};

#[derive(Debug, Default)]
struct Recorder {
    calls: StdMutex<Vec<StoreCall>>,
    completions: StdMutex<Vec<(StoreCall, StoreCompletion)>>,
    fault: StdMutex<Option<(String, StoreFault)>>,
    park: StdMutex<Option<Arc<Park>>>,
}

#[derive(Debug, Default)]
struct Park {
    entered: tokio::sync::Notify,
    release: tokio::sync::Notify,
}

impl Recorder {
    fn arm(&self, method: &str, fault: StoreFault) {
        *self.fault.lock().unwrap() = Some((method.into(), fault));
    }
    fn records(&self) -> Vec<(StoreCall, StoreCompletion)> {
        self.completions.lock().unwrap().clone()
    }
}

impl StoreHook for Recorder {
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
            self.calls.lock().unwrap().push(call.clone());
            let park = if call.method == "commit_transition_for_bundle" {
                self.park.lock().unwrap().take()
            } else {
                None
            };
            if let Some(park) = park {
                park.entered.notify_one();
                park.release.notified().await;
            }
            let mut fault = self.fault.lock().unwrap();
            if fault
                .as_ref()
                .is_some_and(|(method, _)| *method == call.method)
            {
                StoreDecision::Fault(fault.take().unwrap().1)
            } else {
                StoreDecision::Apply
            }
        })
    }
    fn after(&self, call: &StoreCall, completion: &StoreCompletion) {
        self.completions
            .lock()
            .unwrap()
            .push((call.clone(), completion.clone()));
    }
    fn synchronous(&self, call: &StoreCall, completion: &StoreCompletion) {
        self.calls.lock().unwrap().push(call.clone());
        self.after(call, completion);
    }
}

async fn recorded(
    case: &Scenario,
    seed: u64,
    hook: Arc<Recorder>,
) -> (Vec<Observation>, Vec<HistoryEvent>, Option<HarnessError>) {
    let mut cluster = TestCluster::with_store_hook(case, seed, Some(hook))
        .await
        .unwrap();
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

#[tokio::test(start_paused = true)]
async fn every_example_preserves_responses_and_records_repeatable_store_keys() {
    for case in examples() {
        let expected = run(&case, 123).await;
        let first = Arc::new(Recorder::default());
        let second = Arc::new(Recorder::default());
        assert_eq!(
            recorded(&case, 123, first.clone()).await,
            expected,
            "{}",
            case.key
        );
        assert_eq!(
            recorded(&case, 123, second.clone()).await,
            expected,
            "{}",
            case.key
        );
        let keys = |hook: &Recorder| {
            let mut calls = hook.calls.lock().unwrap().clone();
            assert!(!calls.is_empty());
            assert_eq!(calls.len(), hook.records().len());
            assert!(calls.iter().any(|c| c.method == "placement_ready"));
            for call in &calls {
                assert!(!call.key.task.0.is_empty());
                assert!(!call.resources.is_empty(), "{}", call.method);
                assert!(matches!(
                    call.repository.as_str(),
                    "RunRepository"
                        | "LeaseRepository"
                        | "ProjectionLog"
                        | "TaskQueueConfigRepository"
                        | "WorkerDeploymentRepository"
                        | "WorkerTaskProvenanceStore"
                        | "ChasmNodeRepository"
                        | "WorkerComputeRepository"
                ));
                if let StoreAccess::Write(domains) = &call.access {
                    assert!(!domains.is_empty());
                }
            }
            for (call, result) in hook.records() {
                assert!(
                    result.returned_error.is_none(),
                    "{}: {:?}",
                    call.method,
                    result
                );
                if matches!(
                    call.method.as_str(),
                    "commit_transition" | "commit_transition_for_bundle"
                ) && result.outcome == StoreOutcome::Applied
                {
                    assert_eq!(result.applied_runs.len(), 1);
                }
            }
            calls.sort_by(|a, b| (&a.key.task, a.key.ordinal).cmp(&(&b.key.task, b.key.ordinal)));
            assert!(calls.windows(2).all(|pair| pair[0].key != pair[1].key));
            calls
        };
        assert_eq!(keys(&first), keys(&second), "{}", case.key);
    }
}

const FAULTS: [StoreFault; 3] = [
    StoreFault::SerializationConflict,
    StoreFault::TimeoutBeforeApply,
    StoreFault::AmbiguousAfterApply,
];

fn reply(observation: Observation) -> Reply {
    let Observation::Completed { reply, .. } = observation else {
        panic!("call did not complete: {observation:?}")
    };
    reply
}

fn retryable_start(handle: &str) -> Step {
    let Step::Call { mut call } = start("run") else {
        unreachable!()
    };
    call.handle = handle.into();
    let RpcRequest::StartWorkflowExecution(request) = &mut call.request else {
        unreachable!()
    };
    request.request_id = "stable-start-request".into();
    Step::Call { call }
}

fn injected(hook: &Recorder) -> (StoreCall, StoreCompletion) {
    assert!(
        hook.fault.lock().unwrap().is_none(),
        "fault did not reach its method"
    );
    let records: Vec<_> = hook
        .records()
        .into_iter()
        .filter(|(_, result)| result.fault.is_some())
        .collect();
    assert_eq!(records.len(), 1);
    records.into_iter().next().unwrap()
}

#[tokio::test(start_paused = true)]
async fn ordinary_commit_faults_retry_or_return_error_without_duplicate_history() {
    for fault in FAULTS {
        let hook = Arc::new(Recorder::default());
        let mut cluster = TestCluster::with_store_hook(&scenario(), 91, Some(hook.clone()))
            .await
            .unwrap();
        hook.arm("commit_transition_for_bundle", fault);
        let result = reply(cluster.step(retryable_start("first")).await.unwrap());
        let (call, completion) = injected(&hook);
        if fault == StoreFault::SerializationConflict {
            assert!(result.outcome.is_ok(), "{result:?}");
            assert_eq!(completion.outcome, StoreOutcome::Conflict);
            assert!(completion.applied_runs.is_empty());
            let records = hook.records();
            let failed = records
                .iter()
                .position(|(_, result)| result.fault == Some(fault))
                .unwrap();
            let retried = records
                .iter()
                .enumerate()
                .skip(failed + 1)
                .find(|(_, (next, _))| next.method == call.method)
                .unwrap()
                .0;
            assert!(
                records[failed + 1..retried]
                    .iter()
                    .any(|(call, _)| call.method.starts_with("load_run"))
            );
        } else {
            assert_eq!(
                result.outcome.unwrap_err().code,
                tonic::Code::Internal as i32
            );
            if fault == StoreFault::TimeoutBeforeApply {
                assert!(completion.applied_runs.is_empty());
                let absent = cluster.history("default", "run", "", 2).await.unwrap();
                assert!(absent.events.is_empty());
                assert_eq!(
                    absent.pages[0].outcome.as_ref().unwrap_err().code,
                    tonic::Code::NotFound as i32
                );
            } else {
                assert_eq!(completion.outcome, StoreOutcome::Applied);
                assert_eq!(completion.applied_runs.len(), 1);
            }
            assert!(
                reply(cluster.step(retryable_start("retry")).await.unwrap())
                    .outcome
                    .is_ok()
            );
        }
        let events = cluster
            .history("default", "run", "", 2)
            .await
            .unwrap()
            .events;
        assert_eq!(
            events
                .iter()
                .filter(|e| e.event_type == EventType::WorkflowExecutionStarted as i32)
                .count(),
            1
        );
        let applied: Vec<_> = hook
            .records()
            .into_iter()
            .filter(|(c, r)| c.method == call.method && !r.applied_runs.is_empty())
            .collect();
        assert_eq!(applied.len(), 1);
        cluster.shutdown().await.unwrap();
    }
}

#[tokio::test(start_paused = true)]
async fn read_timeout_and_invalid_fault_return_errors_without_writes() {
    let hook = Arc::new(Recorder::default());
    let mut cluster = TestCluster::with_store_hook(&scenario(), 92, Some(hook.clone()))
        .await
        .unwrap();
    cluster.step(start("run")).await.unwrap();
    let before = cluster
        .history("default", "run", "", 2)
        .await
        .unwrap()
        .events;
    for fault in FAULTS {
        hook.arm("read_attributed_history", fault);
        let failed = cluster.history("default", "run", "", 2).await.unwrap();
        assert!(hook.fault.lock().unwrap().is_none());
        assert!(failed.events.is_empty());
        assert_eq!(
            failed.pages[0].outcome.as_ref().unwrap_err().code,
            tonic::Code::Internal as i32
        );
        let records = hook.records();
        let (_, completion) = records
            .iter()
            .rev()
            .find(|(call, _)| call.method == "read_attributed_history")
            .unwrap();
        assert!(completion.applied_runs.is_empty());
        if fault == StoreFault::TimeoutBeforeApply {
            assert_eq!(completion.fault, Some(fault));
        } else {
            assert_eq!(completion.outcome, StoreOutcome::Refused);
            assert!(
                completion
                    .returned_error
                    .as_ref()
                    .unwrap()
                    .contains("invalid store fault")
            );
        }
        assert_eq!(
            cluster
                .history("default", "run", "", 2)
                .await
                .unwrap()
                .events,
            before
        );
    }
    cluster.shutdown().await.unwrap();
}

fn continue_as_new() -> command::Command {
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

#[tokio::test(start_paused = true)]
async fn pair_faults_preserve_atomicity_and_lost_reply_applies_both_runs_once() {
    for fault in FAULTS {
        let hook = Arc::new(Recorder::default());
        let mut cluster = TestCluster::with_store_hook(&scenario(), 93, Some(hook.clone()))
            .await
            .unwrap();
        let started = reply(cluster.step(start("run")).await.unwrap());
        let Ok(RpcResponse::StartWorkflowExecution(started)) = started.outcome.as_deref() else {
            panic!("start failed")
        };
        let old_run = started.run_id.clone();
        cluster
            .step(poll("workflow", TaskKind::Workflow))
            .await
            .unwrap();
        cluster.step(settled("workflow")).await.unwrap();
        let token = cluster.slots["workflow"].token.clone().unwrap();
        let before = cluster
            .history("default", "run", &old_run, 2)
            .await
            .unwrap()
            .events;
        hook.arm("commit_transition_pair", fault);
        let result = reply(
            cluster
                .step(respond("workflow", vec![continue_as_new()]))
                .await
                .unwrap(),
        );
        let (_, completion) = injected(&hook);
        if fault == StoreFault::SerializationConflict {
            assert!(result.outcome.is_ok(), "{result:?}");
            assert_eq!(completion.outcome, StoreOutcome::Conflict);
            assert!(completion.applied_runs.is_empty());
        } else {
            assert_eq!(
                result.outcome.unwrap_err().code,
                tonic::Code::Internal as i32
            );
            if fault == StoreFault::TimeoutBeforeApply {
                assert!(completion.applied_runs.is_empty());
                assert_eq!(
                    cluster
                        .history("default", "run", &old_run, 2)
                        .await
                        .unwrap()
                        .events,
                    before
                );
            } else {
                assert_eq!(completion.applied_runs.len(), 2);
                assert_eq!(completion.outcome, StoreOutcome::Applied);
            }
            let retried = reply(
                cluster
                    .step(call(
                        "retry-completion",
                        RpcRequest::RespondWorkflowTaskCompleted(
                            api::RespondWorkflowTaskCompletedRequest {
                                namespace: "default".into(),
                                identity: "scripted-worker".into(),
                                task_token: token,
                                commands: vec![continue_as_new()],
                                ..Default::default()
                            },
                        ),
                    ))
                    .await
                    .unwrap(),
            );
            if fault == StoreFault::TimeoutBeforeApply {
                assert!(retried.outcome.is_ok(), "{retried:?}");
            } else {
                assert_eq!(
                    retried.outcome.unwrap_err().code,
                    tonic::Code::NotFound as i32
                );
            }
        }
        let old = cluster
            .history("default", "run", &old_run, 2)
            .await
            .unwrap()
            .events;
        assert_eq!(
            old.iter()
                .filter(|e| e.event_type == EventType::WorkflowExecutionContinuedAsNew as i32)
                .count(),
            1
        );
        let current = cluster
            .history("default", "run", "", 2)
            .await
            .unwrap()
            .events;
        assert_eq!(
            current
                .iter()
                .filter(|e| e.event_type == EventType::WorkflowExecutionStarted as i32)
                .count(),
            1
        );
        let applied: Vec<_> = hook
            .records()
            .into_iter()
            .filter(|(c, r)| c.method == "commit_transition_pair" && !r.applied_runs.is_empty())
            .collect();
        assert_eq!(applied.len(), 1);
        assert_eq!(applied[0].1.applied_runs.len(), 2);
        assert_ne!(
            applied[0].1.applied_runs[0].run,
            applied[0].1.applied_runs[1].run
        );
        cluster.shutdown().await.unwrap();
    }
}

#[tokio::test(start_paused = true)]
async fn parked_commit_does_not_block_another_run_or_another_stack() {
    let hook = Arc::new(Recorder::default());
    let other_hook = Arc::new(Recorder::default());
    let mut cluster = TestCluster::with_store_hook(&scenario(), 94, Some(hook.clone()))
        .await
        .unwrap();
    let mut other = TestCluster::with_store_hook(&scenario(), 94, Some(other_hook.clone()))
        .await
        .unwrap();
    let park = Arc::new(Park::default());
    *hook.park.lock().unwrap() = Some(park.clone());
    let Step::Call { mut call } = retryable_start("parked") else {
        unreachable!()
    };
    call.pending = true;
    cluster.step(Step::Call { call }).await.unwrap();
    drive(park.entered.notified()).await.unwrap();
    assert!(
        !cluster.slots["parked"]
            .pending
            .as_ref()
            .unwrap()
            .is_finished()
    );
    assert!(
        reply(cluster.step(start("other")).await.unwrap())
            .outcome
            .is_ok()
    );
    assert!(
        !cluster
            .history("default", "other", "", 2)
            .await
            .unwrap()
            .events
            .is_empty()
    );
    assert!(
        reply(other.step(start("run")).await.unwrap())
            .outcome
            .is_ok()
    );
    assert!(
        hook.records()
            .iter()
            .all(|(_, result)| result.applied_runs.iter().all(|written| {
                let parked = hook
                    .calls
                    .lock()
                    .unwrap()
                    .iter()
                    .find(|call| call.method == "commit_transition_for_bundle")
                    .unwrap()
                    .resources
                    .clone();
                !parked.contains(&tokeira_runtime::test_hooks::ResourceKey::Run(written.run))
            }))
    );
    park.release.notify_one();
    cluster.step(settled("parked")).await.unwrap();
    assert!(
        cluster.slots["parked"]
            .reply
            .as_ref()
            .unwrap()
            .outcome
            .is_ok()
    );
    assert!(
        !cluster
            .history("default", "run", "", 2)
            .await
            .unwrap()
            .events
            .is_empty()
    );
    cluster.shutdown().await.unwrap();
    other.shutdown().await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn unscoped_caller_is_reported_instead_of_receiving_an_invented_key() {
    let hook = Arc::new(Recorder::default());
    let cluster = TestCluster::with_store_hook(&scenario(), 95, Some(hook))
        .await
        .unwrap();
    let result = drive(cluster.adapter.invoke(
        RpcRequest::DescribeWorkflowExecution(api::DescribeWorkflowExecutionRequest {
            namespace: "default".into(),
            execution: Some(common::WorkflowExecution {
                workflow_id: "run".into(),
                run_id: String::new(),
            }),
        }),
        Metadata::default(),
        None,
    ))
    .await
    .unwrap()
    .unwrap();
    let error = result.outcome.unwrap_err();
    assert_eq!(error.code, tonic::Code::Internal as i32);
    assert!(
        error.message.contains("store hook requires a task scope"),
        "{error:?}"
    );
    cluster.shutdown().await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn history_notifier_still_wakes_long_poll_above_the_hook() {
    let hook = Arc::new(Recorder::default());
    let mut cluster = TestCluster::with_store_hook(&scenario(), 96, Some(hook.clone()))
        .await
        .unwrap();
    cluster.step(start("run")).await.unwrap();
    let mut request = api::GetWorkflowExecutionHistoryRequest {
        namespace: "default".into(),
        execution: Some(common::WorkflowExecution {
            workflow_id: "run".into(),
            run_id: String::new(),
        }),
        wait_new_event: true,
        maximum_page_size: 100,
        ..Default::default()
    };
    let first = reply(
        cluster
            .step(call(
                "history-page",
                RpcRequest::GetWorkflowExecutionHistory(request.clone()),
            ))
            .await
            .unwrap(),
    );
    let Ok(RpcResponse::GetWorkflowExecutionHistory(page)) = first.outcome.as_deref() else {
        panic!("history failed")
    };
    assert!(!page.next_page_token.is_empty());
    request.next_page_token = page.next_page_token.clone();
    let Step::Call { mut call } = call(
        "history-wait",
        RpcRequest::GetWorkflowExecutionHistory(request),
    ) else {
        unreachable!()
    };
    call.pending = true;
    cluster.step(Step::Call { call }).await.unwrap();
    assert!(cluster.slots["history-wait"].reply.is_none());
    cluster.step(signal("run")).await.unwrap();
    cluster.step(settled("history-wait")).await.unwrap();
    let result = cluster.slots["history-wait"].reply.as_ref().unwrap();
    let Ok(RpcResponse::GetWorkflowExecutionHistory(page)) = result.outcome.as_deref() else {
        panic!("history wait failed: {result:?}")
    };
    assert!(
        page.history
            .as_ref()
            .unwrap()
            .events
            .iter()
            .any(|event| event.event_type == EventType::WorkflowExecutionSignaled as i32)
    );
    assert_eq!(cluster.elapsed_ns, 0);
    assert!(hook.records().iter().any(|(call, result)| call.method
        == "commit_transition_for_bundle"
        && !result.applied_runs.is_empty()));
    cluster.shutdown().await.unwrap();
}
