//! Causal receipts use submitter keys without renaming scheduler operations.

use super::*;

#[test]
fn public_and_pass_lane_commits_retain_their_submitter() {
    run_paused(async || {
        let scenario = examples()
            .into_iter()
            .find(|case| case.key == "timer-explicit-time")
            .unwrap();
        let run = exploration::replay(&ReplayCase::new(scenario, 123))
            .await
            .unwrap();
        assert!(run.result.is_ok(), "{:?}", run.result);
        let mut public = 0;
        let mut internal = 0;
        let mut reads = 0;
        for event in &run.trace {
            let Event::Complete { call, completion } = event else {
                continue;
            };
            let origin = call
                .origin
                .as_ref()
                .expect("every owned call has an origin");
            if call.method == "load_run" || call.method == "load_run_with_stats" {
                assert!(!completion.read_versions.is_empty(), "{call:?}");
                reads += 1;
            }
            if completion.applied_runs.is_empty() {
                continue;
            }
            assert!(completion.participants_known);
            for applied in &completion.applied_runs {
                assert!(completion.declared_runs.contains(&applied.run));
            }
            let invoked = run.trace.iter().any(|event| {
                matches!(event,
                Event::Invoke { task, .. } if origin.0.starts_with(&task.0))
            });
            let passed = run.trace.iter().any(|event| {
                matches!(event,
                Event::PassInvoke { task, .. } if origin.0.starts_with(&task.0))
            });
            assert_ne!(
                invoked, passed,
                "commit must have one causal owner: {call:?}"
            );
            assert_ne!(origin, &call.key.task, "lane key must remain distinct");
            public += usize::from(invoked);
            internal += usize::from(passed);
        }
        assert!(public > 0 && internal > 0 && reads > 0);
        let replay = exploration::replay(&run.case).await.unwrap();
        assert_eq!(run, replay);
    });
}

#[test]
fn non_lane_reads_keep_their_own_origin_and_legacy_replay_text() {
    run_paused(async || {
        let mut scenario = scenario();
        scenario.steps = vec![
            start("run"),
            call(
                "describe",
                RpcRequest::DescribeWorkflowExecution(api::DescribeWorkflowExecutionRequest {
                    namespace: "default".into(),
                    execution: Some(common::WorkflowExecution {
                        workflow_id: "run".into(),
                        run_id: String::new(),
                    }),
                }),
            ),
        ];
        let case = ReplayCase::new(scenario, 321);
        let mut old = serde_json::to_value(&case).unwrap();
        old.as_object_mut().unwrap().remove("schedule_bounds");
        let parsed = ReplayCase::from_text(&serde_json::to_string(&old).unwrap()).unwrap();
        assert_eq!(case, parsed);
        let run = exploration::replay(&parsed).await.unwrap();
        assert!(run.result.is_ok());
        let describe = run
            .trace
            .iter()
            .find_map(|event| match event {
                Event::Invoke { task, request, .. }
                    if matches!(request.as_ref(), RpcRequest::DescribeWorkflowExecution(_)) =>
                {
                    Some(task)
                }
                _ => None,
            })
            .unwrap();
        let reads: Vec<_> = run
            .trace
            .iter()
            .filter_map(|event| match event {
                Event::Complete { call, completion }
                    if call.key.task.0.starts_with(&describe.0)
                        && matches!(call.method.as_str(), "load_run" | "load_run_with_stats") =>
                {
                    Some((call, completion))
                }
                _ => None,
            })
            .collect();
        assert!(!reads.is_empty());
        for (call, receipt) in reads {
            assert_eq!(call.origin.as_ref(), Some(&call.key.task));
            assert_eq!(receipt.read_versions.len(), 1);
            assert!(receipt.read_versions[0].transition_seq.is_some());
        }
        assert_eq!(run, exploration::replay(&run.case).await.unwrap());
    });
}
