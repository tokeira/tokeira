//! Race standalone starts against the authoritative store and check the run a client
//! can read by activity ID, including after closure and reuse.

use super::*;
use crate::workflow_service::Outage;
use std::sync::atomic::AtomicUsize;
use tokeira_proto::enums::{ActivityIdConflictPolicy as Conflict, ActivityIdReusePolicy as Reuse};
use tokeira_storage::test_hooks::{
    StoreCall, StoreCompletion, StoreDecision, StoreHook, StoreOutcome, TaskKey, in_task,
    repository::HookedRepository,
};
use workflowservice::{DeleteActivityExecutionRequest, DescribeActivityExecutionRequest};

#[derive(Default, Debug)]
struct Race {
    conflicts: AtomicUsize,
}

#[async_trait]
impl StoreHook for Race {
    async fn before(&self, call: &StoreCall) -> StoreDecision {
        // In-memory reads and writes otherwise finish in a single poll. Let the
        // other start admit against the same pointer before either can commit.
        if call.method == "persist_new_execution" {
            tokio::task::yield_now().await;
        }
        StoreDecision::Apply
    }

    fn after(&self, call: &StoreCall, result: &StoreCompletion) {
        if call.method == "persist_new_execution" && result.outcome == StoreOutcome::Conflict {
            self.conflicts.fetch_add(1, Ordering::Relaxed);
        }
    }

    fn synchronous(&self, _: &StoreCall, _: &StoreCompletion) {}
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(128))]
    // Feature: v132-standalone-activities, Property 11: current run never tears
    // Only the winning start can publish a root and bare-ID reads must return its input.
    #[test]
    fn current_run_never_tears(
        prior in prop::sample::select(vec![None, Some(ActivityStatus::Scheduled),
            Some(ActivityStatus::Completed), Some(ActivityStatus::Terminated)]),
        reuse in prop::array::uniform2(prop::sample::select(vec![
            Reuse::Unspecified, Reuse::AllowDuplicate, Reuse::AllowDuplicateFailedOnly,
            Reuse::RejectDuplicate])),
        conflicts in prop::array::uniform2(prop::sample::select(vec![
            Conflict::Unspecified, Conflict::Fail, Conflict::UseExisting])),
        same_request in any::<bool>(),
    ) {
        tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap()
            .block_on(in_task(TaskKey::root("starts"), race_starts(prior, reuse, conflicts, same_request)));
    }
}

async fn race_starts(
    prior: Option<ActivityStatus>,
    reuse: [Reuse; 2],
    conflicts: [Conflict; 2],
    same_request: bool,
) {
    let race = Arc::new(Race::default());
    let h = Harness::with_runtime_store(
        ActivityConfig::default(),
        Arc::new(EmptyVisibilityApi),
        Arc::new(PollNoneRuntime),
        Arc::new(HookedRepository::new(
            Arc::new(InMemoryChasmNodeStore::new()),
            race.clone(),
        )),
    );
    let original = wire_start(vec![], vec![0]);
    let mut current = None;
    if let Some(status) = prior {
        let run = h
            .grpc
            .start_activity_execution(Request::new(original.clone()))
            .await
            .unwrap()
            .into_inner()
            .run_id;
        let key = ExecutionKey::new(&h.namespace, &original.activity_id, &run);
        if status == ActivityStatus::Completed {
            h.bridge
                .record_started(key.clone(), h.bridge.now(), "worker".into())
                .await
                .unwrap();
            h.bridge
                .record_completed(key, vec![], "worker".into())
                .await
                .unwrap();
        } else if status == ActivityStatus::Terminated {
            h.bridge
                .terminate(key, "stop".into(), "stop-id".into(), "operator".into())
                .await
                .unwrap();
        }
        current = Some((run, &original));
    }

    // Both contenders see the same initial run. Only eligible requests reach
    // the write fence. A loser there must recheck its request ID and live-run policy
    // (chasm/lib/activity/validator.go:233-242, service/history/consts/const.go:131-136,
    // service/history/chasm_engine.go:976-987,1005-1009,1024-1058,1073-1101 @ v1.32.0).
    let eligible = reuse.map(|policy| match prior {
        None => true,
        Some(ActivityStatus::Scheduled) => false,
        Some(status) => match policy {
            Reuse::Unspecified | Reuse::AllowDuplicate => true,
            Reuse::AllowDuplicateFailedOnly => status == ActivityStatus::Terminated,
            Reuse::RejectDuplicate => false,
        },
    });
    let requests = [0, 1].map(|i| {
        let mut request = wire_start(vec![], vec![i as u8 + 1]);
        request.request_id = format!("start-{}", if same_request { 0 } else { i });
        request.id_reuse_policy = reuse[i] as i32;
        request.id_conflict_policy = conflicts[i] as i32;
        request
    });
    let (left, right, observed) = tokio::join!(
        h.grpc
            .start_activity_execution(Request::new(requests[0].clone())),
        h.grpc
            .start_activity_execution(Request::new(requests[1].clone())),
        h.bridge.current_run(&h.namespace, &original.activity_id),
    );
    assert_eq!(
        observed.unwrap().as_ref(),
        current.as_ref().map(|(id, _)| id)
    );
    let replies = [left, right];
    let mut winners = 0;
    for (i, reply) in replies.iter().enumerate() {
        if let Ok(response) = reply
            && response.get_ref().started
        {
            assert!(eligible[i]);
            winners += 1;
            current = Some((response.get_ref().run_id.clone(), &requests[i]));
        }
    }
    assert_eq!(winners, usize::from(eligible.contains(&true)));
    assert_eq!(
        race.conflicts.load(Ordering::Relaxed),
        usize::from(eligible == [true, true])
    );
    let (run, winner) = current.unwrap();
    for (i, reply) in replies.into_iter().enumerate() {
        let returns_current = (eligible[i] && same_request)
            || ((eligible[i] || prior == Some(ActivityStatus::Scheduled))
                && conflicts[i] == Conflict::UseExisting);
        match reply {
            Ok(response) => {
                assert!(response.get_ref().started || returns_current);
                assert_eq!(response.get_ref().run_id, run);
            }
            Err(error) => {
                assert!(!returns_current);
                assert_eq!(error.code(), tonic::Code::AlreadyExists);
            }
        }
    }

    assert_eq!(
        h.store.scan_executions().await.unwrap().len(),
        usize::from(prior.is_some()) + winners
    );
    assert_eq!(
        h.bridge
            .current_run(&h.namespace, &winner.activity_id)
            .await
            .unwrap()
            .as_ref(),
        Some(&run)
    );
    let description = wire_description(&h, "").await;
    assert_eq!(description.run_id, run);
    assert_eq!(description.input, winner.input);
    let replay = h
        .grpc
        .start_activity_execution(Request::new(winner.clone()))
        .await
        .unwrap()
        .into_inner();
    assert!(!replay.started);
    assert_eq!(replay.run_id, run);
}

/// The store can go away between any two of its calls. The caller reads `UNAVAILABLE`,
/// which it can retry, and never that its activity is missing or that the server is broken.
#[tokio::test]
async fn a_store_that_does_not_answer_makes_each_call_unavailable() {
    let outage = Arc::new(Outage::default());
    let h = Harness::with_runtime_store(
        ActivityConfig::default(),
        Arc::new(EmptyVisibilityApi),
        Arc::new(PollNoneRuntime),
        Arc::new(HookedRepository::new(
            Arc::new(InMemoryChasmNodeStore::new()),
            outage.clone(),
        )),
    );
    let start = wire_start(vec![], vec![]);
    let (namespace, activity_id) = ("default".to_string(), start.activity_id.clone());
    let describe = DescribeActivityExecutionRequest {
        namespace: namespace.clone(),
        activity_id: activity_id.clone(),
        ..Default::default()
    };
    let terminate = workflowservice::TerminateActivityExecutionRequest {
        namespace: namespace.clone(),
        activity_id: activity_id.clone(),
        request_id: "terminate".into(),
        ..Default::default()
    };
    let delete = DeleteActivityExecutionRequest {
        namespace,
        activity_id,
        ..Default::default()
    };
    in_task(TaskKey::root("outage"), async {
        for method in ["current_run", "persist_new_execution"] {
            outage.only(method);
            let lost = h.grpc.start_activity_execution(Request::new(start.clone()));
            let status = lost.await.unwrap_err();
            assert_eq!(status.code(), tonic::Code::Unavailable, "{method}");
        }
        outage.only("nothing");
        h.grpc
            .start_activity_execution(Request::new(start.clone()))
            .await
            .unwrap();

        outage.only("load_execution");
        let lost = h.grpc.describe_activity_execution(Request::new(describe));
        assert_eq!(lost.await.unwrap_err().code(), tonic::Code::Unavailable);
        outage.only("persist_dirty");
        let lost = h
            .grpc
            .terminate_activity_execution(Request::new(terminate.clone()));
        assert_eq!(lost.await.unwrap_err().code(), tonic::Code::Unavailable);
        outage.only("nothing");
        h.grpc
            .terminate_activity_execution(Request::new(terminate))
            .await
            .unwrap();
        outage.only("delete_execution");
        let lost = h
            .grpc
            .delete_activity_execution(Request::new(delete.clone()));
        assert_eq!(lost.await.unwrap_err().code(), tonic::Code::Unavailable);
        outage.only("nothing");
        h.grpc
            .delete_activity_execution(Request::new(delete))
            .await
            .unwrap();
    })
    .await;
}

#[tokio::test]
async fn delete_without_run_id_removes_the_completed_run() {
    let h = Harness::new();
    let mut trace = Trace::default();
    let run = "00000000-0000-4000-8000-000000000015";
    h.start("delete", run, &mut trace).await;
    let token = h.poll(&mut trace, "pickup").await;
    token_action(&h.grpc, token, 0).await.unwrap();
    let request = DeleteActivityExecutionRequest {
        namespace: "default".into(),
        activity_id: "delete".into(),
        ..Default::default()
    };
    h.grpc
        .delete_activity_execution(Request::new(request.clone()))
        .await
        .unwrap();
    let missing = h
        .grpc
        .delete_activity_execution(Request::new(request))
        .await
        .unwrap_err();
    assert_eq!(missing.code(), tonic::Code::NotFound);
    assert_eq!(missing.message(), "activity not found for ID: delete");
    let exact = h
        .grpc
        .describe_activity_execution(Request::new(DescribeActivityExecutionRequest {
            namespace: "default".into(),
            activity_id: "delete".into(),
            run_id: run.into(),
            ..Default::default()
        }))
        .await
        .unwrap_err();
    assert_eq!(exact.code(), tonic::Code::NotFound);
}

#[tokio::test]
async fn describe_missing_activity_precedes_long_poll_token_mismatch() {
    let h = Harness::new();
    let run = h
        .grpc
        .start_activity_execution(Request::new(wire_start(vec![], vec![])))
        .await
        .unwrap()
        .into_inner()
        .run_id;
    let token = wire_description(&h, &run).await.long_poll_token;
    assert!(!token.is_empty());
    // PollComponent loads the requested execution before comparing the token
    // (chasm/lib/activity/handler.go:194-202,217-230 and
    // service/history/chasm_engine.go:708-714,757-769 @ v1.32.0).
    for (namespace, id, run_id, long_poll_token, message) in [
        (
            "missing",
            "generated",
            run.as_str(),
            vec![],
            "Namespace missing is not found.",
        ),
        (
            "default",
            "missing",
            &run,
            vec![],
            "activity not found for ID: missing",
        ),
        (
            "default",
            "missing",
            &run,
            token,
            "activity not found for ID: missing",
        ),
        (
            "default",
            "generated",
            "11111111-2222-3333-4444-555555555555",
            vec![],
            "activity not found for ID: generated",
        ),
    ] {
        let error = h
            .grpc
            .describe_activity_execution(Request::new(DescribeActivityExecutionRequest {
                namespace: namespace.into(),
                activity_id: id.into(),
                run_id: run_id.into(),
                long_poll_token,
                ..Default::default()
            }))
            .await
            .unwrap_err();
        assert_eq!(error.code(), tonic::Code::NotFound);
        assert_eq!(error.message(), message);
    }
}
