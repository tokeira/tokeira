//! Scheduler mechanics use the real fixture without claiming model agreement.

use super::*;

#[derive(Debug, PartialEq)]
struct Execution {
    observations: Vec<Observation>,
    history: Vec<HistoryEvent>,
    error: Option<HarnessError>,
    trace: Vec<Event>,
    choices: Vec<u32>,
}

async fn replay(case: &ReplayCase) -> Execution {
    let mut cluster = TestCluster::replay(case).await.unwrap();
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
    Execution {
        observations,
        history,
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

#[tokio::test(start_paused = true)]
async fn canonical_schedule_repeats_complete_example_traces() {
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
}

#[tokio::test(start_paused = true)]
async fn overlapping_signals_can_commit_in_either_order() {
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
}

#[tokio::test(start_paused = true)]
async fn missing_modulo_and_unused_choices_are_canonical() {
    let mut case = ReplayCase::new(overlap(), 9);
    let missing = replay(&case).await;
    assert!(missing.choices.iter().all(|choice| *choice == 0));
    case.choices = vec![0; 1000];
    assert_eq!(missing, replay(&case).await);
    let widths: Vec<_> = missing
        .trace
        .iter()
        .filter_map(|event| match event {
            Event::Decision { runnable, .. } if runnable.len() > 1 => Some(runnable.len() as u32),
            _ => None,
        })
        .collect();
    assert_eq!(widths.len(), missing.choices.len());
    case.choices = widths.iter().map(|width| width * 100).collect();
    assert_eq!(missing, replay(&case).await);
}

#[tokio::test(start_paused = true)]
async fn schedulers_are_independent_and_decisions_contain_ordered_entry_keys() {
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
            assert!(runnable.windows(2).all(|pair|
                (&pair[0].task, pair[0].ordinal) < (&pair[1].task, pair[1].ordinal)));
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
}
