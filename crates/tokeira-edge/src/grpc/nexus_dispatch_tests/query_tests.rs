//! Direct workflow queries cross the same in-memory tonic connections as Nexus.
use super::*;
use tokeira_proto::{
    enums::{QueryResultType, TaskQueueKind},
    internal::runtime::{
        DispatchQueryTaskRequest, DispatchQueryTaskResponse,
        query_task_dispatch_server::{QueryTaskDispatch, QueryTaskDispatchServer},
    },
    taskqueue::StickyExecutionAttributes,
};
use tokeira_runtime::{BlackholedQuery, QueryResult};
use tokeira_storage::{DeploymentKey, WorkerDeploymentVersionStatus, codec};
use tokeira_types::{ExecutionRef, Payloads};

const WAIT: Duration = Duration::from_secs(10);

async fn poll(
    node: &Node,
    name: &str,
    cache: bool,
    build: Option<&str>,
) -> public::PollWorkflowTaskQueueResponse {
    poll_request(node, name, cache, build).await.unwrap()
}

async fn poll_request(
    node: &Node,
    name: &str,
    cache: bool,
    build: Option<&str>,
) -> Result<public::PollWorkflowTaskQueueResponse, Status> {
    poll_for(node, name, cache, build, WAIT).await
}

async fn poll_for(
    node: &Node,
    name: &str,
    cache: bool,
    build: Option<&str>,
    wait: Duration,
) -> Result<public::PollWorkflowTaskQueueResponse, Status> {
    let mut queue = queue(name).unwrap();
    if cache {
        queue.kind = TaskQueueKind::Sticky.into();
        queue.normal_name = start_request().task_queue.0;
    }
    let mut request = Request::new(public::PollWorkflowTaskQueueRequest {
        namespace: "default".into(),
        task_queue: Some(queue),
        identity: "worker".into(),
        deployment_options: build.map(options_of),
        ..Default::default()
    });
    request.set_timeout(wait);
    node.grpc
        .poll_workflow_task_queue(request)
        .await
        .map(Response::into_inner)
}

async fn idle(f: &mut Fleet, sticky: bool, build: Option<&str>) -> (ExecutionRef, String) {
    let (target, cache, _) = finish_first(f, sticky.then_some(5), build, false).await;
    (target, cache)
}

async fn finish_first(
    f: &mut Fleet,
    sticky_seconds: Option<i64>,
    build: Option<&str>,
    buffered: bool,
) -> (
    ExecutionRef,
    String,
    Option<JoinHandle<Result<QueryResult>>>,
) {
    let mut start = start_request();
    let cache = f.queue.clone();
    let normal = start.task_queue.0.clone();
    start.workflow_id = (0..)
        .map(|i| WorkflowId(format!("idle-{i}")))
        .find(|id| {
            let run = tokeira_types::execution_home_bundle(
                DEFAULT_NAMESPACE_ID.0.as_bytes(),
                id.0.as_bytes(),
                SHARDS,
            );
            ![bundle_of(&normal), f.home_bundle()].contains(&run)
        })
        .unwrap();
    start.run_key = RunKey::derive(start.namespace_id, &start.workflow_id, start.run_id);
    let target = ExecutionRef {
        namespace_id: start.namespace_id,
        workflow_id: start.workflow_id.clone(),
        run_id: Some(start.run_id),
    };
    f.queue = normal.clone();
    if let Some(build) = build {
        f.deploy_kind(build, DeploymentTaskQueueType::Workflow)
            .await;
        f.nodes[CALLER]
            .runtime
            .follow_new_routing(DEFAULT_NAMESPACE_ID)
            .await
            .unwrap();
    }
    let owner = &f.nodes[CALLER];
    owner.runtime.start_workflow(start).await.unwrap();
    let first = poll(owner, &normal, false, build).await;
    assert!(!first.task_token.is_empty());
    let caller = if buffered {
        let run = RunKey::derive(
            target.namespace_id,
            &target.workflow_id,
            target.run_id.unwrap(),
        );
        let query = ask(f, target.clone());
        eventually("buffered query", async || {
            owner
                .runtime
                .buffered_queries()
                .has_buffered(run)
                .then_some(())
        })
        .await;
        f.move_queue(CALLER, HOME).await;
        Some(query)
    } else {
        None
    };
    owner
        .grpc
        .respond_workflow_task_completed(Request::new(
            public::RespondWorkflowTaskCompletedRequest {
                namespace: "default".into(),
                identity: "worker".into(),
                task_token: first.task_token,
                sticky_attributes: sticky_seconds.map(|seconds| StickyExecutionAttributes {
                    worker_task_queue: queue(&cache),
                    schedule_to_start_timeout: Some(prost_types::Duration { seconds, nanos: 0 }),
                }),
                deployment_options: build.map(options_of),
                versioning_behavior: if f.caller_build.is_some() {
                    VersioningBehavior::Pinned.into()
                } else if build.is_some() {
                    VersioningBehavior::AutoUpgrade.into()
                } else {
                    0
                },
                ..Default::default()
            },
        ))
        .await
        .unwrap();
    if !buffered {
        f.move_queue(
            CALLER,
            if sticky_seconds.is_some() {
                OTHER
            } else {
                HOME
            },
        )
        .await;
    }
    (target, cache, caller)
}

fn ask(f: &Fleet, target: ExecutionRef) -> JoinHandle<Result<QueryResult>> {
    let owner = f.nodes[CALLER].runtime.clone();
    tokio::spawn(async move {
        owner
            .query_workflow(
                target,
                "state".into(),
                Payloads::default(),
                time::Duration::seconds(15),
            )
            .await
    })
}

async fn waiting(f: &Fleet, node: usize, count: usize) {
    eventually("query count", async || {
        (f.nodes[node].runtime.broker().waiting_query_count().await == count).then_some(())
    })
    .await
}

async fn answer(
    f: &Fleet,
    node: usize,
    task: public::PollWorkflowTaskQueueResponse,
    sticky: bool,
    caller: JoinHandle<Result<QueryResult>>,
) {
    assert_eq!(task.workflow_type.unwrap().name, "workflow");
    assert_eq!(task.query.unwrap().query_type, "state");
    assert_eq!(task.history.unwrap().events.is_empty(), sticky);
    f.nodes[node]
        .grpc
        .respond_query_task_completed(Request::new(public::RespondQueryTaskCompletedRequest {
            namespace: "default".into(),
            task_token: task.task_token,
            completed_type: QueryResultType::Answered.into(),
            ..Default::default()
        }))
        .await
        .unwrap();
    assert_eq!(
        caller.await.unwrap().unwrap(),
        QueryResult::Completed {
            result: Payloads::default()
        }
    );
}

#[tokio::test(start_paused = true)]
async fn an_idle_query_has_one_worker_and_accepts_a_reply_through_another_node() {
    let mut f = Fleet::new().await;
    let (target, _) = idle(&mut f, false, None).await;
    let mut caller = None;
    let (first, second, ()) = tokio::join!(
        poll(&f.nodes[HOME], &f.queue, false, None),
        poll(&f.nodes[HOME], &f.queue, false, None),
        async {
            pass(Duration::from_millis(10)).await;
            caller = Some(ask(&f, target));
        }
    );
    let caller = caller.unwrap();
    assert_ne!(first.query.is_some(), second.query.is_some());
    let task = if first.query.is_some() { first } else { second };
    waiting(&f, HOME, 0).await;
    answer(&f, OTHER, task, false, caller).await;
    assert!(f.nodes[HOME].queries.is_empty());
}

#[tokio::test(start_paused = true)]
async fn sticky_and_normal_attempts_reach_different_homes() {
    for cached in [true, false] {
        let mut f = Fleet::new().await;
        let (target, cache) = idle(&mut f, true, None).await;
        let start = Instant::now();
        let (task, caller) = if cached {
            let sticky = poll(&f.nodes[HOME], &cache, true, None);
            tokio::pin!(sticky);
            tokio::select! {
                task = &mut sticky => panic!("unexpected poll before the query {task:?}"),
                () = eventually("sticky poll", async || {
                    f.nodes[HOME].runtime.broker().queues_with_waiters().await.iter().any(|q| q.task_queue.0 == cache).then_some(())
                }) => {}
            }
            let caller = ask(&f, target);
            (sticky.await, caller)
        } else {
            let caller = ask(&f, target);
            (poll(&f.nodes[OTHER], &f.queue, false, None).await, caller)
        };
        assert!(start.elapsed() < SOON);
        answer(&f, CALLER, task, cached, caller).await;
    }
}

#[tokio::test(start_paused = true)]
async fn an_earlier_sticky_home_does_not_delay_the_normal_queue() {
    let mut f = Fleet::of([Release::Current, Release::Earlier, Release::Current]).await;
    let (target, _) = idle(&mut f, true, None).await;
    expect_immediate_fallback(&f, target).await;
}

#[tokio::test(start_paused = true)]
async fn a_sticky_queue_without_a_home_does_not_delay_the_normal_queue() {
    let mut f = Fleet::new().await;
    let (target, cache) = idle(&mut f, true, None).await;
    let normal = std::mem::replace(&mut f.queue, cache);
    f.leave_queue(HOME).await;
    f.queue = normal;
    expect_immediate_fallback(&f, target).await;
}

async fn expect_immediate_fallback(f: &Fleet, target: ExecutionRef) {
    let start = Instant::now();
    let caller = ask(f, target.clone());
    let task = poll(&f.nodes[OTHER], &f.queue, false, None).await;
    answer(f, CALLER, task, false, caller).await;
    assert!(has_cache(f, &target).await);
    assert!(start.elapsed() < SOON);
}

#[tokio::test(start_paused = true)]
async fn cancellation_withdraws_a_remote_offer_or_worker_token() {
    for claimed in [false, true] {
        let mut f = Fleet::new().await;
        let (target, _) = idle(&mut f, false, None).await;
        let caller = ask(&f, target);
        waiting(&f, HOME, 1).await;
        if claimed {
            let task = poll(&f.nodes[HOME], &f.queue, false, None).await;
            assert!(task.query.is_some());
            assert!(!f.nodes[HOME].queries.is_empty());
        }
        caller.abort();
        assert!(caller.await.unwrap_err().is_cancelled());
        waiting(&f, HOME, 0).await;
        eventually("token removal", async || {
            f.nodes[HOME].queries.is_empty().then_some(())
        })
        .await;
    }
}

#[tokio::test(start_paused = true)]
async fn a_relay_counts_one_departure_for_a_claimed_query() {
    let mut f = Fleet::new().await;
    let (target, _) = idle(&mut f, false, None).await;
    let home = &f.nodes[HOME];
    // Seventeen entries cost two departures at sixteen entries per caller.
    for token in 0..17 {
        let (tx, _rx) = tokio::sync::oneshot::channel();
        home.queries.insert(&[token], "query".into(), tx).await;
    }
    let caller = ask(&f, target);
    let task = poll(home, &f.queue, false, None).await;
    answer(&f, HOME, task, false, caller).await;
    assert!(!home.queries.is_empty());
    drop(home.queries.waiting_caller());
    assert!(home.queries.is_empty());
}

#[tokio::test(start_paused = true)]
async fn a_move_or_lost_connection_retries_before_and_after_claim() {
    for moving in [true, false] {
        for claimed in [true, false] {
            let mut f = Fleet::new().await;
            let (target, _) = idle(&mut f, false, None).await;
            let caller = ask(&f, target);
            waiting(&f, HOME, 1).await;
            if claimed {
                assert!(
                    poll(&f.nodes[HOME], &f.queue, false, None)
                        .await
                        .query
                        .is_some()
                );
            }
            let home = if moving {
                f.move_queue(HOME, OTHER).await;
                OTHER
            } else {
                f.break_connections(HOME).await;
                HOME
            };
            let task = poll(&f.nodes[home], &f.queue, false, None).await;
            answer(&f, CALLER, task, false, caller).await;
            waiting(&f, HOME, 0).await;
            assert!(f.nodes[HOME].queries.is_empty());
        }
    }
}

#[tokio::test(start_paused = true)]
async fn a_query_retries_an_old_home_until_the_queue_moves() {
    let mut f = Fleet::of([Release::Current, Release::Earlier, Release::Current]).await;
    let (target, _) = idle(&mut f, false, None).await;
    let caller = ask(&f, target);
    pass(Duration::from_secs(3)).await;
    assert!(!caller.is_finished());
    f.move_queue(HOME, OTHER).await;
    let task = poll(&f.nodes[OTHER], &f.queue, false, None).await;
    answer(&f, CALLER, task, false, caller).await;
}

#[tokio::test(start_paused = true)]
async fn the_remote_home_follows_current_while_a_query_waits() {
    let mut f = Fleet::new().await;
    let (target, _) = idle(&mut f, false, Some("blue")).await;
    let caller = ask(&f, target);
    waiting(&f, HOME, 1).await;
    f.deploy_kind("green", DeploymentTaskQueueType::Workflow)
        .await;
    f.nodes[HOME]
        .runtime
        .follow_new_routing(DEFAULT_NAMESPACE_ID)
        .await
        .unwrap();
    let task = poll(&f.nodes[HOME], &f.queue, false, Some("green")).await;
    answer(&f, OTHER, task, false, caller).await;
}

#[tokio::test(start_paused = true)]
async fn a_lone_home_serves_a_closed_run_without_calling_a_peer() {
    let mut f = Fleet::new().await;
    let (target, _) = idle(&mut f, false, None).await;
    f.move_queue(HOME, CALLER).await;
    f.silence(HOME);
    f.silence(OTHER);
    let run = RunKey::derive(
        target.namespace_id,
        &target.workflow_id,
        target.run_id.unwrap(),
    );
    f.terminate(run).await;
    let start = Instant::now();
    let caller = ask(&f, target);
    let task = poll(&f.nodes[CALLER], &f.queue, false, None).await;
    answer(&f, CALLER, task, false, caller).await;
    assert!(start.elapsed() < SOON);
}

#[tokio::test(start_paused = true)]
async fn a_remote_home_refuses_a_drained_pin() {
    let mut f = Fleet::new().await;
    f.caller_build = Some("blue");
    let (target, _) = idle(&mut f, false, Some("blue")).await;
    f.deploy_kind("green", DeploymentTaskQueueType::Workflow)
        .await;
    let key = DeploymentKey {
        namespace_id: DEFAULT_NAMESPACE_ID,
        deployment_name: DeploymentName(DEPLOYMENT.into()),
    };
    let mut deployment = f.store.load_deployment(&key).await.unwrap().unwrap();
    let expected = deployment.conflict_token;
    let version = deployment
        .versions
        .get_mut(&BuildId("blue".into()))
        .unwrap();
    version.status = WorkerDeploymentVersionStatus::Drained;
    version.drainage_info = None;
    f.store
        .put_deployment(deployment, Some(expected))
        .await
        .unwrap();
    let start = Instant::now();
    let err = ask(&f, target).await.unwrap().unwrap_err();
    assert_eq!(
        err.downcast_ref::<BlackholedQuery>()
            .expect("drained pin")
            .version,
        "blue"
    );
    assert!(start.elapsed() < SOON);
    waiting(&f, HOME, 0).await;
}

fn run_key(target: &ExecutionRef) -> RunKey {
    RunKey::derive(
        target.namespace_id,
        &target.workflow_id,
        target.run_id.unwrap(),
    )
}

async fn lagging_claim(state_behind: bool, node: usize) {
    let mut f = Fleet::new().await;
    let (target, _) = idle(&mut f, false, None).await;
    if node == CALLER {
        f.move_queue(HOME, CALLER).await;
    }
    let run = run_key(&target);
    let caller = ask(&f, target);
    waiting(&f, node, 1).await;
    let LoadedRun::Existing(mut state) = f.store.load_run(run).await.unwrap() else {
        panic!("missing run")
    };
    let original = codec::encode_workflow_state(&state).unwrap();
    let mut history = f.history(run).await;
    let full = codec::encode_history_events(&history).unwrap();
    if state_behind {
        state.last_event_id -= 1;
        f.store
            .replace_state_blob(run, codec::encode_workflow_state(&state).unwrap())
            .await;
    } else {
        // The store checks that every event has a principal slot. Keep
        // that alignment while making the last visible ID lag the barrier.
        history.last_mut().unwrap().event_id -= 1;
        f.store
            .replace_history_blob(run, codec::encode_history_events(&history).unwrap())
            .await;
    }
    let error = poll_request(&f.nodes[node], &f.queue, false, None)
        .await
        .unwrap_err();
    assert_eq!(error.code(), Code::Unavailable);
    assert!(f.nodes[node].queries.is_empty());
    f.store.replace_state_blob(run, original).await;
    f.store.replace_history_blob(run, full).await;
    let task = poll(&f.nodes[node], &f.queue, false, None).await;
    answer(&f, CALLER, task, false, caller).await;
}

#[tokio::test(start_paused = true)]
async fn a_claim_rechecks_the_state_barrier() {
    lagging_claim(true, HOME).await;
}

#[tokio::test(start_paused = true)]
async fn a_claim_rechecks_the_history_barrier() {
    lagging_claim(false, HOME).await;
}

async fn claim_sticky(
    f: &Fleet,
    target: ExecutionRef,
    cache: &str,
) -> (Vec<u8>, JoinHandle<Result<QueryResult>>) {
    let sticky = poll(&f.nodes[HOME], cache, true, None);
    tokio::pin!(sticky);
    tokio::select! {
        task = &mut sticky => panic!("unexpected poll before the query {task:?}"),
        () = eventually("sticky poll", async || {
            f.nodes[HOME].runtime.broker().queues_with_waiters().await.iter().any(|q| q.task_queue.0 == cache).then_some(())
        }) => {}
    }
    let caller = ask(f, target);
    let task = sticky.await;
    assert!(task.query.is_some());
    assert!(task.history.unwrap().events.is_empty());
    (task.task_token, caller)
}

#[tokio::test(start_paused = true)]
async fn an_unanswered_remote_sticky_claim_falls_back_at_the_window() {
    let mut f = Fleet::new().await;
    let (target, cache) = idle(&mut f, true, None).await;
    let start = Instant::now();
    let (_, caller) = claim_sticky(&f, target.clone(), &cache).await;
    let task = poll(&f.nodes[OTHER], &f.queue, false, None).await;
    assert!((Duration::from_secs(5)..Duration::from_secs(6)).contains(&start.elapsed()));
    answer(&f, CALLER, task, false, caller).await;
    expect_reset(&f, &target).await;
    let second = Instant::now();
    let caller = ask(&f, target);
    let task = poll(&f.nodes[OTHER], &f.queue, false, None).await;
    answer(&f, CALLER, task, false, caller).await;
    assert!(second.elapsed() < SOON);
    eventually("sticky token removal", async || {
        f.nodes[HOME].queries.is_empty().then_some(())
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn a_missing_sticky_worker_clears_affinity_without_an_event() {
    let mut f = Fleet::new().await;
    let (target, _) = idle(&mut f, true, None).await;
    let before = f.history(run_key(&target)).await;
    let caller = ask(&f, target.clone());
    let task = poll(&f.nodes[OTHER], &f.queue, false, None).await;
    answer(&f, CALLER, task, false, caller).await;
    expect_reset(&f, &target).await;
    assert_eq!(f.history(run_key(&target)).await, before);
}

async fn has_cache(f: &Fleet, target: &ExecutionRef) -> bool {
    let LoadedRun::Existing(state) = f.store.load_run(run_key(target)).await.unwrap() else {
        panic!("missing run")
    };
    state.sticky.is_some()
}

async fn expect_reset(f: &Fleet, target: &ExecutionRef) {
    eventually("reset affinity", async || {
        (!has_cache(f, target).await).then_some(())
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn a_stalled_reset_does_not_hold_up_a_normal_worker() {
    let mut f = Fleet::new().await;
    let (target, _) = idle(&mut f, true, None).await;
    f.store.stall_commits();
    let start = Instant::now();
    let caller = ask(&f, target.clone());
    let task = poll(&f.nodes[OTHER], &f.queue, false, None).await;
    answer(&f, CALLER, task, false, caller).await;
    assert!(start.elapsed() < SOON);
    assert!(has_cache(&f, &target).await);
    f.store.resume_commits();
    expect_reset(&f, &target).await;
}

#[tokio::test(start_paused = true)]
async fn a_run_closing_during_the_sticky_attempt_still_gets_a_normal_query() {
    let mut f = Fleet::new().await;
    let (target, cache) = idle(&mut f, true, None).await;
    let (_, caller) = claim_sticky(&f, target.clone(), &cache).await;
    f.terminate(run_key(&target)).await;
    let task = poll(&f.nodes[OTHER], &f.queue, false, None).await;
    answer(&f, CALLER, task, false, caller).await;
}

#[tokio::test(start_paused = true)]
async fn a_lagging_or_full_home_does_not_offer_a_query() {
    let mut f = Fleet::new().await;
    let (target, _) = idle(&mut f, false, None).await;
    let home = &f.nodes[HOME].runtime;
    let query = tokeira_runtime::RelayedQuery {
        namespace_id: DEFAULT_NAMESPACE_ID,
        task_queue: TaskQueueName(f.queue.clone()),
        sticky: false,
        run_key: RunKey::derive(
            target.namespace_id,
            &target.workflow_id,
            target.run_id.unwrap(),
        ),
        barrier: i64::MAX,
        query_type: "state".into(),
        query_args: Payloads::default(),
    };
    let hold = home
        .nexus_queue_hold(DEFAULT_NAMESPACE_ID, &query.task_queue)
        .unwrap();
    let send = |bytes| home.relay_query(query.clone(), hold.bundle, hold.epoch, WAIT, bytes);
    assert!(matches!(
        send(10).await,
        Some(tokeira_runtime::QueryCallEnd::Retry)
    ));
    assert!(send(usize::MAX).await.is_none());
    waiting(&f, HOME, 0).await;
}

#[tokio::test(start_paused = true)]
async fn a_silent_home_spends_only_the_callers_budget() {
    let mut f = Fleet::new().await;
    let (target, _) = idle(&mut f, false, None).await;
    f.silence(HOME);
    let start = Instant::now();
    let caller = ask(&f, target);
    assert!(
        caller
            .await
            .unwrap()
            .unwrap_err()
            .is::<tokeira_runtime::QueryTimedOut>()
    );
    assert!(start.elapsed() <= Duration::from_millis(15010));
}

#[tokio::test(start_paused = true)]
async fn a_commit_releases_its_query_to_the_new_queue_home() {
    let mut f = Fleet::new().await;
    let (_, _, caller) = finish_first(&mut f, None, None, true).await;
    let task = poll(&f.nodes[HOME], &f.queue, false, None).await;
    answer(&f, OTHER, task, false, caller.unwrap()).await;
}

#[tokio::test(start_paused = true)]
async fn query_arguments_and_answers_can_exceed_the_default_tonic_limit() {
    let mut f = Fleet::new().await;
    let (target, _) = idle(&mut f, false, None).await;
    let bytes = vec![0xA5; 5 * 1024 * 1024];
    let arguments = Payloads(vec![tokeira_types::Payload::new(bytes.clone())]);
    let query = f.nodes[CALLER].runtime.query_workflow(
        target,
        "large".into(),
        arguments,
        time::Duration::seconds(15),
    );
    let worker = async {
        let queue = tokeira_types::QueueKey {
            namespace_id: DEFAULT_NAMESPACE_ID,
            task_queue: TaskQueueName(f.queue.clone()),
            task_kind: tokeira_types::TaskKind::Workflow,
            deployment: None,
            build_id: None,
        };
        let task = f.nodes[HOME]
            .runtime
            .broker()
            .poll_query_task(
                &queue,
                &tokeira_types::WorkerIdentity("worker".into()),
                WAIT,
            )
            .await
            .unwrap();
        assert_eq!(task.query_args.0[0].data, bytes);
        task.response_tx
            .send(QueryResult::Completed {
                result: task.query_args,
            })
            .unwrap();
    };
    let (answer, ()) = tokio::join!(query, worker);
    let QueryResult::Completed { result } = answer.unwrap() else {
        panic!("worker answer")
    };
    assert_eq!(result.0[0].data, bytes);
}

#[tokio::test(start_paused = true)]
async fn a_local_claim_retries_after_a_lagging_read() {
    lagging_claim(true, CALLER).await;
}

fn wire_query(
    target: &ExecutionRef,
    after: Option<Duration>,
) -> Request<public::QueryWorkflowRequest> {
    let mut request = Request::new(public::QueryWorkflowRequest {
        namespace: "default".into(),
        execution: Some(tokeira_proto::common::WorkflowExecution {
            workflow_id: target.workflow_id.0.clone(),
            run_id: target.run_id.unwrap().0.to_string(),
            ..Default::default()
        }),
        query: Some(
            tokeira_proto::public::temporal::api::query::v1::WorkflowQuery {
                query_type: "state".into(),
                ..Default::default()
            },
        ),
        ..Default::default()
    });
    if let Some(after) = after {
        request.set_timeout(after);
    }
    request
}

#[tokio::test(start_paused = true)]
async fn full_query_handlers_leave_room_for_a_waiting_nexus_worker() {
    let f = Fleet::new().await;
    let _all = f
        .peer
        .dispatch_handlers(QUERY_PATH)
        .try_acquire_many(DISPATCHES_AT_ONCE as u32)
        .unwrap();
    let (worker, asked) = tokio::join!(biased;
        f.nodes[HOME].poll(&f.queue, SOON),
        Kind::Http.ask(&f),
    );
    let task = worker.expect("a waiting Nexus worker still receives the task");
    f.nodes[HOME]
        .answer(task.task_token, asked.answer())
        .await
        .unwrap();
    asked.answered(&f, Kind::Http).await;
}

#[tokio::test(start_paused = true)]
async fn full_nexus_handlers_leave_room_for_a_waiting_query_worker() {
    let mut f = Fleet::new().await;
    let (target, _) = idle(&mut f, false, None).await;
    let _all = f
        .peer
        .dispatch_handlers(PATH)
        .try_acquire_many(DISPATCHES_AT_ONCE as u32)
        .unwrap();
    let worker = poll(&f.nodes[HOME], &f.queue, false, None);
    tokio::pin!(worker);
    tokio::select! {
        task = &mut worker => panic!("unexpected poll before the query {task:?}"),
        () = eventually("waiting query worker", async || {
            f.nodes[HOME].runtime.broker().queues_with_waiters().await.iter().any(|q| q.task_queue.0 == f.queue).then_some(())
        }) => {}
    }
    let caller = ask(&f, target);
    answer(&f, HOME, worker.await, false, caller).await;
}

#[tokio::test(start_paused = true)]
async fn a_query_without_a_recent_poller_fails_one_second_early() {
    for (after, expected) in [(None, 29), (Some(2), 1), (Some(20), 19), (Some(90), 29)] {
        let mut f = Fleet::new().await;
        let (target, _) = idle(&mut f, false, None).await;
        let request = wire_query(&target, after.map(Duration::from_secs));
        let start = Instant::now();
        let error = f.nodes[CALLER]
            .grpc
            .query_workflow(request)
            .await
            .unwrap_err();
        assert_eq!(error.code(), Code::FailedPrecondition, "{error:?}");
        assert_eq!(
            error.message(),
            "no poller seen for task queue recently, worker may be down"
        );
        let expected = Duration::from_secs(expected);
        assert!(
            (expected..expected + Duration::from_millis(20)).contains(&start.elapsed()),
            "{after:?} elapsed {:?}",
            start.elapsed()
        );
        waiting(&f, HOME, 0).await;
    }
}

#[tokio::test(start_paused = true)]
async fn a_short_query_checks_for_a_poller_immediately() {
    let mut f = Fleet::new().await;
    let (target, _) = idle(&mut f, false, None).await;
    let short = || wire_query(&target, Some(Duration::from_millis(500)));
    let start = Instant::now();
    let error = f.nodes[CALLER]
        .grpc
        .query_workflow(short())
        .await
        .unwrap_err();
    assert_eq!(error.code(), Code::FailedPrecondition);
    assert!(start.elapsed() < Duration::from_millis(100));

    let (task, result) = tokio::join!(biased;
        poll(&f.nodes[HOME], &f.queue, false, None),
        f.nodes[CALLER].grpc.query_workflow(short()),
    );
    assert!(task.query.is_some());
    assert_eq!(result.unwrap_err().code(), Code::DeadlineExceeded);
    let start = Instant::now();
    let error = f.nodes[CALLER]
        .grpc
        .query_workflow(short())
        .await
        .unwrap_err();
    assert_eq!(error.code(), Code::DeadlineExceeded);
    assert!(start.elapsed() >= Duration::from_millis(500));
    pass(Duration::from_secs(20)).await;
    let error = f.nodes[CALLER]
        .grpc
        .query_workflow(short())
        .await
        .unwrap_err();
    assert_eq!(error.code(), Code::FailedPrecondition);
}

#[tokio::test(start_paused = true)]
async fn a_short_query_reaches_a_worker_already_waiting_for_25_seconds() {
    query_with_old_poll(false).await;
}

#[tokio::test(start_paused = true)]
async fn a_query_rerouted_in_its_last_second_reaches_a_waiting_worker() {
    query_with_old_poll(true).await;
}

async fn query_with_old_poll(reroute: bool) {
    let mut f = Fleet::new().await;
    let (target, _) = idle(&mut f, false, reroute.then_some("blue")).await;
    let home = &f.nodes[HOME];
    let worker = poll_for(
        home,
        &f.queue,
        false,
        reroute.then_some("green"),
        Duration::from_secs(45),
    );
    tokio::pin!(worker);
    tokio::select! {
        task = &mut worker => panic!("early poll {task:?}"),
        () = eventually("parked poll", async || {
            home.runtime.broker().queues_with_waiters().await.iter()
                .any(|q| q.task_queue.0 == f.queue).then_some(())
        }) => {}
    }
    pass(Duration::from_secs(25)).await;
    if reroute {
        let recent = poll(home, &f.queue, false, Some("blue")).await;
        assert!(recent.task_token.is_empty());
    }
    let short = || wire_query(&target, Some(Duration::from_millis(500)));
    let caller = f.nodes[CALLER].grpc.query_workflow(short());
    let claim = async {
        waiting(&f, HOME, 1).await;
        if reroute {
            f.deploy_kind("green", DeploymentTaskQueueType::Workflow)
                .await;
            home.runtime
                .follow_new_routing(DEFAULT_NAMESPACE_ID)
                .await
                .unwrap();
        }
        // Keep the woken poll off the executor through the no-poller check.
        pass(Duration::from_millis(10)).await;
        worker.await.unwrap()
    };
    tokio::pin!(caller);
    let task = tokio::select! {
        result = &mut caller => panic!("query ended before claim {result:?}"),
        task = claim => task,
    };
    assert!(task.query.is_some());
    home.grpc
        .respond_query_task_completed(Request::new(public::RespondQueryTaskCompletedRequest {
            namespace: "default".into(),
            task_token: task.task_token,
            completed_type: QueryResultType::Answered.into(),
            ..Default::default()
        }))
        .await
        .unwrap();
    caller.await.unwrap();
    let error = f.nodes[CALLER]
        .grpc
        .query_workflow(short())
        .await
        .unwrap_err();
    assert_eq!(error.code(), Code::FailedPrecondition);
    assert_eq!(
        error.message(),
        "no poller seen for task queue recently, worker may be down"
    );
}

#[tokio::test(start_paused = true)]
async fn a_query_at_an_older_home_still_uses_the_full_deadline() {
    let mut f = Fleet::of([Release::Current, Release::Earlier, Release::Current]).await;
    let (target, _) = idle(&mut f, false, None).await;
    let start = Instant::now();
    let error = f.nodes[CALLER]
        .grpc
        .query_workflow(wire_query(&target, Some(SOON)))
        .await
        .unwrap_err();
    assert_eq!(error.code(), Code::DeadlineExceeded);
    assert!((SOON..SOON + Duration::from_millis(20)).contains(&start.elapsed()));
}

async fn short_sticky(
    f: &Fleet,
    target: &ExecutionRef,
    cache: &str,
    node: usize,
) -> public::PollWorkflowTaskQueueResponse {
    let start = Instant::now();
    let sticky = poll(&f.nodes[node], cache, true, None);
    let caller = async {
        pass(Duration::from_millis(10)).await;
        f.nodes[CALLER]
            .grpc
            .query_workflow(wire_query(target, Some(Duration::from_secs(1))))
            .await
    };
    let (claim, answer) = tokio::join!(sticky, caller);
    assert!(claim.query.is_some());
    assert_eq!(answer.unwrap_err().code(), Code::DeadlineExceeded);
    assert!((Duration::from_secs(1)..Duration::from_millis(1100)).contains(&start.elapsed()));
    assert!(has_cache(f, target).await);
    claim
}

#[tokio::test(start_paused = true)]
async fn a_sticky_query_without_another_poll_checks_the_last_poll_start() {
    let mut f = Fleet::new().await;
    let (target, cache, _) = finish_first(&mut f, Some(15), None, false).await;
    let recent = poll(&f.nodes[HOME], &cache, true, None).await;
    assert!(recent.task_token.is_empty());
    let start = Instant::now();
    let error = f.nodes[CALLER]
        .grpc
        .query_workflow(wire_query(&target, None))
        .await
        .unwrap_err();
    assert_eq!(error.code(), Code::FailedPrecondition);
    assert!((Duration::from_secs(14)..Duration::from_millis(14_020)).contains(&start.elapsed()));
    assert!(has_cache(&f, &target).await);
}

#[tokio::test(start_paused = true)]
async fn a_claimed_sticky_query_has_the_matching_clients_minute_at_most() {
    let mut f = Fleet::new().await;
    let (target, cache, _) = finish_first(&mut f, Some(90), None, false).await;
    let start = Instant::now();
    short_sticky(&f, &target, &cache, HOME).await;
    pass(Duration::from_secs(58)).await;
    assert!(!f.nodes[HOME].queries.is_empty());
    pass(Duration::from_secs(2)).await;
    assert!(f.nodes[HOME].queries.is_empty());
    assert!(!has_cache(&f, &target).await);
    assert!((Duration::from_secs(60)..Duration::from_secs(62)).contains(&start.elapsed()));
}

#[tokio::test(start_paused = true)]
async fn a_local_sticky_timeout_collects_the_token_after_the_caller_left() {
    let mut f = Fleet::new().await;
    let (target, cache) = idle(&mut f, true, None).await;
    let normal = std::mem::replace(&mut f.queue, cache.clone());
    f.move_queue(HOME, CALLER).await;
    f.queue = normal;
    short_sticky(&f, &target, &cache, CALLER).await;
    assert!(!f.nodes[CALLER].queries.is_empty());
    expect_reset(&f, &target).await;
    assert!(f.nodes[CALLER].queries.is_empty());
    waiting(&f, OTHER, 0).await;
}

#[tokio::test(start_paused = true)]
async fn a_silent_sticky_address_exhausts_the_window_after_the_caller_leaves() {
    let mut f = Fleet::new().await;
    let (target, _) = idle(&mut f, true, None).await;
    f.silence(HOME);
    let start = Instant::now();
    let error = f.nodes[CALLER]
        .grpc
        .query_workflow(wire_query(&target, Some(SOON)))
        .await
        .unwrap_err();
    assert_eq!(error.code(), Code::DeadlineExceeded);
    assert!(has_cache(&f, &target).await);
    expect_reset(&f, &target).await;
    assert!((Duration::from_secs(5)..Duration::from_secs(6)).contains(&start.elapsed()));
    waiting(&f, OTHER, 0).await;
}

#[tokio::test(start_paused = true)]
async fn an_unanswered_sticky_attempt_outlives_a_short_caller() {
    let mut f = Fleet::new().await;
    let (target, cache) = idle(&mut f, true, None).await;
    let claim = short_sticky(&f, &target, &cache, HOME).await;
    pass(Duration::from_secs(3)).await;
    assert_eq!(
        f.peer.dispatch_handlers(QUERY_PATH).available_permits(),
        DISPATCHES_AT_ONCE - 1
    );
    assert!(!f.nodes[HOME].queries.is_empty());
    assert!(has_cache(&f, &target).await);
    expect_reset(&f, &target).await;
    assert_eq!(
        f.peer.dispatch_handlers(QUERY_PATH).available_permits(),
        DISPATCHES_AT_ONCE
    );
    assert!(f.nodes[HOME].queries.is_empty());
    let start = Instant::now();
    let caller = ask(&f, target);
    let task = poll(&f.nodes[OTHER], &f.queue, false, None).await;
    answer(&f, CALLER, task, false, caller).await;
    assert!(start.elapsed() < SOON);
    for node in [HOME, OTHER] {
        let error = f.nodes[node]
            .grpc
            .respond_query_task_completed(Request::new(public::RespondQueryTaskCompletedRequest {
                namespace: "default".into(),
                task_token: claim.task_token.clone(),
                completed_type: QueryResultType::Answered.into(),
                ..Default::default()
            }))
            .await
            .unwrap_err();
        assert_eq!(error.code(), Code::NotFound);
        assert_eq!(error.message(), "query task not found, or already expired");
    }
}

#[tokio::test(start_paused = true)]
async fn a_sticky_answer_after_the_caller_deadline_preserves_affinity() {
    let mut f = Fleet::new().await;
    let (target, cache) = idle(&mut f, true, None).await;
    let claim = short_sticky(&f, &target, &cache, HOME).await;
    pass(Duration::from_secs(1)).await;
    f.nodes[HOME]
        .grpc
        .respond_query_task_completed(Request::new(public::RespondQueryTaskCompletedRequest {
            namespace: "default".into(),
            task_token: claim.task_token,
            completed_type: QueryResultType::Answered.into(),
            ..Default::default()
        }))
        .await
        .unwrap();
    pass(Duration::from_secs(5)).await;
    assert!(has_cache(&f, &target).await);
    assert!(f.nodes[HOME].queries.is_empty());
}

#[tokio::test(start_paused = true)]
async fn stopping_the_owner_cancels_an_outstanding_sticky_attempt() {
    let mut f = Fleet::new().await;
    let (target, cache) = idle(&mut f, true, None).await;
    short_sticky(&f, &target, &cache, HOME).await;
    pass(Duration::from_millis(100)).await;
    assert!(!f.nodes[HOME].queries.is_empty());
    let start = Instant::now();
    f.nodes[CALLER].runtime.shutdown_handle().begin_shutdown();
    eventually("sticky token removal", async || {
        f.nodes[HOME].queries.is_empty().then_some(())
    })
    .await;
    assert!(start.elapsed() < Duration::from_millis(100));
    assert!(has_cache(&f, &target).await);
}

#[tokio::test(start_paused = true)]
async fn stopping_the_runtime_during_a_sticky_query_asks_the_caller_to_retry() {
    let mut f = Fleet::new().await;
    let (target, cache) = idle(&mut f, true, None).await;
    let owner = &f.nodes[CALLER];
    let caller = owner.grpc.query_workflow(wire_query(&target, None));
    let stop = async {
        let task = poll(&f.nodes[HOME], &cache, true, None).await;
        assert!(task.query.is_some());
        owner.runtime.shutdown_handle().begin_shutdown();
    };
    let (result, ()) = tokio::join!(caller, stop);
    let error = result.unwrap_err();
    assert_eq!(error.code(), Code::Unavailable, "{error:?}");
    assert_eq!(error.message(), "buffered query cleared, please retry");
}

async fn delete(f: &Fleet, target: &ExecutionRef) {
    f.nodes[CALLER]
        .runtime
        .delete_workflow(
            run_key(target),
            tokeira_runtime::DeleteWorkflowRequest {
                request: RequestContext {
                    request_id: RequestId("delete".into()),
                    caller_identity: None,
                    principal: None,
                    received_at: f.clock.now(),
                },
                now: f.clock.now(),
                purge_inline: true,
            },
        )
        .await
        .unwrap();
}

fn assert_missing_run(error: Status, target: &ExecutionRef) {
    assert_eq!(error.code(), Code::NotFound, "{error:?}");
    assert_eq!(
        error.message(),
        format!(
            "workflow execution not found for workflow ID \"{}\" and run ID \"{}\"",
            target.workflow_id.0,
            target.run_id.unwrap().0
        )
    );
    assert!(!error.metadata().contains_key("x-tokeira-query-refusal"));
}

#[tokio::test(start_paused = true)]
async fn a_deleted_run_ends_the_query_and_returns_an_empty_poll() {
    for node in [HOME, CALLER] {
        let mut f = Fleet::new().await;
        let (target, _) = idle(&mut f, false, None).await;
        if node == CALLER {
            f.move_queue(HOME, CALLER).await;
        }
        let caller = f.nodes[CALLER]
            .grpc
            .query_workflow(wire_query(&target, None));
        let worker = async {
            waiting(&f, node, 1).await;
            delete(&f, &target).await;
            assert_eq!(
                f.nodes[node].runtime.broker().waiting_query_count().await,
                1
            );
            poll_request(&f.nodes[node], &f.queue, false, None).await
        };
        let start = Instant::now();
        let (result, poll) = tokio::join!(caller, worker);
        assert_missing_run(result.unwrap_err(), &target);
        assert!(poll.unwrap().task_token.is_empty());
        assert!(start.elapsed() < Duration::from_secs(1));
    }
}

async fn permanent_failure_before_offer(deleted: bool) -> (Status, ExecutionRef) {
    let mut f = Fleet::new().await;
    let (target, _) = idle(&mut f, false, None).await;
    let mut request = wire_query(&target, None);
    request.get_mut().execution.as_mut().unwrap().run_id.clear();
    let caller = f.nodes[CALLER].grpc.query_workflow(request);
    let move_queue = async {
        waiting(&f, HOME, 1).await;
        f.leave_queue(HOME).await;
        if deleted {
            delete(&f, &target).await;
        } else {
            f.store
                .replace_state_blob(run_key(&target), vec![0xff])
                .await;
        }
        f.take_queue(OTHER).await;
        f.tell_routes();
    };
    let start = Instant::now();
    let (result, ()) = tokio::join!(caller, move_queue);
    let error = result.unwrap_err();
    assert!(start.elapsed() < SOON, "{error:?}");
    waiting(&f, OTHER, 0).await;
    (error, target)
}

#[tokio::test(start_paused = true)]
async fn a_deleted_run_ends_the_query_before_a_new_home_offers_it() {
    let (error, target) = permanent_failure_before_offer(true).await;
    assert_missing_run(error, &target);
}

#[tokio::test(start_paused = true)]
async fn unreadable_state_ends_the_query_before_a_new_home_offers_it() {
    let (error, _) = permanent_failure_before_offer(false).await;
    assert_eq!(error.code(), Code::Unavailable);
    assert_eq!(error.message(), "internal history service error");
    assert!(!error.metadata().contains_key("x-tokeira-query-refusal"));
}

#[tokio::test(start_paused = true)]
async fn a_sticky_claim_with_unreadable_state_does_not_start_a_normal_offer() {
    let mut f = Fleet::new().await;
    let (target, cache) = idle(&mut f, true, None).await;
    let recent = poll(&f.nodes[HOME], &cache, true, None).await;
    assert!(recent.task_token.is_empty());
    let caller = f.nodes[CALLER]
        .grpc
        .query_workflow(wire_query(&target, None));
    let worker = async {
        waiting(&f, HOME, 1).await;
        f.store
            .replace_state_blob(run_key(&target), vec![0xff])
            .await;
        poll_request(&f.nodes[HOME], &cache, true, None).await
    };
    let start = Instant::now();
    let (result, poll) = tokio::join!(caller, worker);
    let error = result.unwrap_err();
    assert_eq!(error.code(), Code::Unavailable);
    assert_eq!(error.message(), "internal history service error");
    assert!(!error.metadata().contains_key("x-tokeira-query-refusal"));
    assert!(poll.unwrap().task_token.is_empty());
    assert!(start.elapsed() < Duration::from_secs(1));
    waiting(&f, OTHER, 0).await;
}

#[tokio::test(start_paused = true)]
async fn unreadable_history_ends_a_query_on_the_first_claim() {
    for node in [HOME, CALLER] {
        let mut f = Fleet::new().await;
        let (target, _) = idle(&mut f, false, None).await;
        if node == CALLER {
            f.move_queue(HOME, CALLER).await;
        }
        let caller = f.nodes[CALLER]
            .grpc
            .query_workflow(wire_query(&target, None));
        let worker = async {
            waiting(&f, node, 1).await;
            f.store
                .replace_history_blob(run_key(&target), vec![0xff])
                .await;
            poll_request(&f.nodes[node], &f.queue, false, None).await
        };
        let start = Instant::now();
        let (result, poll) = tokio::join!(caller, worker);
        let error = result.unwrap_err();
        assert_eq!(error.code(), Code::Unavailable);
        assert_eq!(error.message(), "internal history service error");
        assert!(poll.unwrap().task_token.is_empty());
        assert!(start.elapsed() < Duration::from_secs(1));
        assert!(f.nodes[node].queries.is_empty());
    }
}

#[tokio::test(start_paused = true)]
async fn malformed_query_tokens_are_refused_before_looking_for_the_waiter() {
    let f = Fleet::new().await;
    let ns = DEFAULT_NAMESPACE_ID.0;
    for (token, message) in [
        (format!("query-task:{ns}"), "Invalid TaskToken."),
        (format!("query-task:{ns}:queue:"), "Invalid TaskToken."),
        (
            format!("query-task:{ns}::{}", Uuid::new_v4()),
            "Invalid TaskToken.",
        ),
        (
            format!("query-task:{ns}:queue:bad-id"),
            "Error deserializing task token.",
        ),
    ] {
        let error = f.nodes[CALLER]
            .grpc
            .respond_query_task_completed(Request::new(public::RespondQueryTaskCompletedRequest {
                namespace: "default".into(),
                task_token: token.as_bytes().to_vec(),
                completed_type: QueryResultType::Answered.into(),
                ..Default::default()
            }))
            .await
            .unwrap_err();
        assert_eq!(error.code(), Code::InvalidArgument, "{token}");
        assert_eq!(error.message(), message, "{token}");
    }
}

#[derive(Debug)]
struct Refusal(Code);

#[tonic::async_trait]
impl QueryTaskDispatch for Refusal {
    async fn dispatch_query_task(
        &self,
        _: Request<DispatchQueryTaskRequest>,
    ) -> Result<Response<DispatchQueryTaskResponse>, Status> {
        let mut status = Status::new(self.0, "cannot handle query");
        if self.0 == Code::Unavailable {
            status.metadata_mut().insert(
                "x-tokeira-query-refusal",
                tonic::metadata::MetadataValue::from_static("1"),
            );
        }
        Err(status)
    }
}

#[tokio::test(start_paused = true)]
async fn a_lasting_query_failure_reaches_the_caller_once() {
    for code in [
        Code::Internal,
        Code::InvalidArgument,
        Code::OutOfRange,
        Code::ResourceExhausted,
        Code::Unavailable,
    ] {
        let recorder = DebuggingRecorder::new();
        let _recording = metrics::set_default_local_recorder(&recorder);
        let mut f = Fleet::new().await;
        let (target, _) = idle(&mut f, false, None).await;
        f.replace(
            HOME,
            tonic::transport::Server::builder()
                .add_service(QueryTaskDispatchServer::new(Refusal(code))),
        );
        let start = Instant::now();
        let error = f.nodes[CALLER]
            .grpc
            .query_workflow(wire_query(&target, None))
            .await
            .unwrap_err();
        assert_eq!(
            (error.code(), error.message()),
            (code, "cannot handle query")
        );
        assert!(!error.metadata().contains_key("x-tokeira-query-refusal"));
        assert!(start.elapsed() < SOON);
        let calls: Vec<_> = recorder
            .snapshotter()
            .snapshot()
            .into_vec()
            .into_iter()
            .filter(|(key, ..)| {
                key.key().name() == tokeira_runtime::metrics::QUERY_DISPATCH_CALLS_TOTAL
            })
            .map(|(key, _, _, count)| {
                (key.key().labels().next().unwrap().value().to_owned(), count)
            })
            .collect();
        assert_eq!(calls, [("failed".to_owned(), DebugValue::Counter(1))]);
    }
}

#[tokio::test(start_paused = true)]
async fn a_released_query_keeps_the_home_error() {
    let mut f = Fleet::new().await;
    f.replace(
        HOME,
        tonic::transport::Server::builder()
            .add_service(QueryTaskDispatchServer::new(Refusal(Code::Internal))),
    );
    let (_, _, caller) = finish_first(&mut f, None, None, true).await;
    let error = caller
        .unwrap()
        .await
        .unwrap()
        .unwrap_err()
        .downcast::<Status>()
        .unwrap();
    assert_eq!(
        (error.code(), error.message()),
        (Code::Internal, "cannot handle query")
    );
}
