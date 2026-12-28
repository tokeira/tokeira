//! Each namespace has its own queue of a given name, and a poll reads the queue
//! of the namespace that it was admitted for.

use super::*;
use tokeira_storage::{ExpectedVersion, NodePersistOutcome, NodeWrite};

/// A namespace with work, and one whose worker polls a queue of the same name.
const PAIRS: [(&str, &str); 2] = [("default", "external"), ("external", "default")];

async fn namespace_id(namespace: &str) -> String {
    StaticNamespaceCache
        .get(namespace)
        .await
        .unwrap()
        .unwrap()
        .namespace_id
        .0
        .to_string()
}

async fn start(h: &Harness, namespace: &str, activity_id: &str) -> ExecutionKey {
    let started = h
        .grpc
        .start_activity_execution(Request::new(
            workflowservice::StartActivityExecutionRequest {
                namespace: namespace.into(),
                activity_id: activity_id.into(),
                request_id: format!("start-{activity_id}"),
                activity_type: Some(tokeira_proto::common::ActivityType {
                    name: "Activity".into(),
                }),
                task_queue: Some(tokeira_proto::taskqueue::TaskQueue {
                    name: QUEUE.into(),
                    ..Default::default()
                }),
                start_to_close_timeout: Some(prost_types::Duration {
                    seconds: 10,
                    nanos: 0,
                }),
                input: Some(payloads(namespace.as_bytes())),
                ..Default::default()
            },
        ))
        .await
        .unwrap()
        .into_inner();
    ExecutionKey::new(namespace_id(namespace).await, activity_id, started.run_id)
}

fn poll_in(namespace: &str) -> Request<workflowservice::PollActivityTaskQueueRequest> {
    let mut request = request();
    request.get_mut().namespace = namespace.into();
    request
}

async fn poll(h: &Harness, namespace: &str) -> workflowservice::PollActivityTaskQueueResponse {
    h.grpc
        .poll_activity_task_queue(poll_in(namespace))
        .await
        .unwrap()
        .into_inner()
}

async fn assert_served(h: &Harness, namespace: &str, activity_id: &str, attempt: i32) -> Vec<u8> {
    let task = poll(h, namespace).await;
    assert_eq!(
        (task.activity_id.as_str(), task.attempt),
        (activity_id, attempt)
    );
    assert_eq!(task.input, Some(payloads(namespace.as_bytes())));
    task.task_token
}

/// Write `data` in place of an activity's state and return what was there.
async fn replace_state(h: &Harness, key: &ExecutionKey, data: Vec<u8>) -> Vec<u8> {
    let (encoded_path, mut node) = h.store.load_execution(key).await.unwrap().remove(0);
    let expected = ExpectedVersion::Vt(node.metadata.versioned_transition);
    let before = node.data.replace(data).unwrap();
    let written = h
        .store
        .persist_dirty(
            key,
            vec![NodeWrite {
                encoded_path,
                node,
                expected,
            }],
        )
        .await
        .unwrap();
    assert_eq!(written, NodePersistOutcome::Applied);
    before
}

#[tokio::test(start_paused = true)]
async fn a_poll_serves_the_queue_of_its_namespace() {
    for (owner, other) in PAIRS {
        let h = fixture(Arc::new(SharedPollRuntime::default()));
        start(&h, owner, "first").await;
        assert!(poll(&h, other).await.task_token.is_empty());
        start(&h, other, "own").await;
        start(&h, owner, "second").await;
        for (namespace, activity_id) in [(other, "own"), (owner, "first"), (owner, "second")] {
            let task_token = assert_served(&h, namespace, activity_id, 1).await;
            h.grpc
                .respond_activity_task_completed(Request::new(
                    workflowservice::RespondActivityTaskCompletedRequest {
                        namespace: namespace.into(),
                        task_token,
                        ..Default::default()
                    },
                ))
                .await
                .unwrap();
        }
        assert!(poll(&h, other).await.task_token.is_empty());
    }
}

#[tokio::test(start_paused = true)]
async fn a_start_ends_only_a_wait_in_its_namespace() {
    for (owner, other) in PAIRS {
        let runtime = Arc::new(SharedPollRuntime::default());
        let h = fixture(runtime.clone());
        let waiting = h.grpc.poll_activity_task_queue(poll_in(other));
        tokio::pin!(waiting);
        assert!(pending(waiting.as_mut()).await);
        start(&h, owner, "work").await;
        assert!(pending(waiting.as_mut()).await);
        assert_served(&h, owner, "work", 1).await;
        start(&h, other, "own").await;
        assert_eq!(waiting.await.unwrap().into_inner().activity_id, "own");
        // Work that is already queued is served before the runtime is asked, so
        // the one call is the wait, and nothing broke it off and began it again.
        assert_eq!(runtime.polls.load(Ordering::SeqCst), 1);
    }
}

#[tokio::test(start_paused = true)]
async fn a_retry_is_served_in_its_namespace() {
    for (owner, other) in PAIRS {
        let runtime = Arc::new(SharedPollRuntime::default());
        let h = fixture(runtime.clone());
        start(&h, owner, "work").await;
        let task_token = assert_served(&h, owner, "work", 1).await;
        let entered = tokio::time::Instant::now();
        let waiting = h.grpc.poll_activity_task_queue(poll_in(other));
        tokio::pin!(waiting);
        assert!(pending(waiting.as_mut()).await);
        h.grpc
            .respond_activity_task_failed(Request::new(
                workflowservice::RespondActivityTaskFailedRequest {
                    namespace: owner.into(),
                    task_token,
                    failure: Some(tokeira_proto::failure::Failure {
                        message: "retry".into(),
                        failure_info: Some(
                            tokeira_proto::failure::failure::FailureInfo::ApplicationFailureInfo(
                                tokeira_proto::failure::ApplicationFailureInfo::default(),
                            ),
                        ),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
            ))
            .await
            .unwrap();
        assert!(pending(waiting.as_mut()).await);
        h.advance(SEC);
        tokio::time::advance(std::time::Duration::from_nanos(SEC as u64)).await;
        assert!(pending(waiting.as_mut()).await);
        assert_served(&h, owner, "work", 2).await;
        assert!(waiting.await.unwrap().into_inner().task_token.is_empty());
        assert_eq!(entered.elapsed(), crate::long_poll::TASK_POLL_TIMEOUT);
        assert_eq!(runtime.polls.load(Ordering::SeqCst), 1);
    }
}

#[tokio::test(start_paused = true)]
async fn a_failed_pickup_returns_to_the_queue_of_its_namespace() {
    for (owner, other) in PAIRS {
        let runtime = Arc::new(SharedPollRuntime::default());
        let h = fixture(runtime.clone());
        let key = start(&h, owner, "work").await;
        let waiting = h.grpc.poll_activity_task_queue(poll_in(other));
        tokio::pin!(waiting);
        assert!(pending(waiting.as_mut()).await);
        let state = replace_state(&h, &key, vec![0xff]).await;
        h.grpc
            .poll_activity_task_queue(poll_in(owner))
            .await
            .expect_err("the state can't be decoded");
        replace_state(&h, &key, state).await;
        assert!(pending(waiting.as_mut()).await);
        assert_served(&h, owner, "work", 1).await;
        assert!(waiting.await.unwrap().into_inner().task_token.is_empty());
        assert_eq!(runtime.polls.load(Ordering::SeqCst), 1);
    }
}

#[tokio::test(start_paused = true)]
async fn a_rebuild_queues_work_in_its_namespace() {
    for (owner, other) in PAIRS {
        let before = fixture(Arc::new(SharedPollRuntime::default()));
        start(&before, owner, "work").await;
        let runtime = Arc::new(SharedPollRuntime::default());
        let h = Harness::with_runtime_store(
            ActivityConfig {
                enable_standalone: true,
                ..Default::default()
            },
            Arc::new(EmptyVisibilityApi),
            runtime.clone(),
            before.store.clone(),
        );
        let waiting = h.grpc.poll_activity_task_queue(poll_in(other));
        tokio::pin!(waiting);
        assert!(pending(waiting.as_mut()).await);
        let rebuilt = tokeira_runtime::chasm::OutboxRebuildScanner::new(
            h.store.clone(),
            h.engine.clone(),
            h.mux.clone(),
        )
        .rebuild_once()
        .await
        .unwrap();
        assert_eq!(rebuilt.effects_dispatched, 1);
        assert!(pending(waiting.as_mut()).await);
        assert_served(&h, owner, "work", 1).await;
        assert!(waiting.await.unwrap().into_inner().task_token.is_empty());
        assert_eq!(runtime.polls.load(Ordering::SeqCst), 1);
    }
}

#[tokio::test(start_paused = true)]
async fn a_worker_version_is_served_within_its_namespace() {
    let runtime = Arc::new(SharedPollRuntime::default());
    let h = fixture(runtime.clone());
    let target = DeploymentVersionTarget {
        deployment_name: "deployment".into(),
        build_id: "build".into(),
    };
    let grpc = scoped_grpc_with_runtime(
        &h,
        &target,
        Arc::new(tokeira_storage::InMemoryStore::default()),
        runtime.clone(),
    );
    let mut req = request();
    req.get_mut().worker_instance_key = "instance".into();
    req.get_mut().deployment_options = Some(WorkerDeploymentOptions {
        worker_versioning_mode: WorkerVersioningMode::Versioned as i32,
        deployment_name: target.deployment_name.clone(),
        build_id: target.build_id.clone(),
    });
    let waiting = grpc.poll_activity_task_queue(req);
    tokio::pin!(waiting);
    assert!(pending(waiting.as_mut()).await);
    let mut elsewhere = h.start_request("elsewhere", "00000000-0000-4000-8000-000000000021");
    elsewhere.namespace_id = namespace_id("external").await;
    elsewhere.version_target = Some(target.clone());
    h.bridge.start(elsewhere).await.unwrap();
    assert!(pending(waiting.as_mut()).await);
    let mut own = h.start_request("own", "00000000-0000-4000-8000-000000000022");
    own.version_target = Some(target);
    h.bridge.start(own).await.unwrap();
    assert_eq!(waiting.await.unwrap().into_inner().activity_id, "own");
    assert_eq!(runtime.polls.load(Ordering::SeqCst), 1);
}
