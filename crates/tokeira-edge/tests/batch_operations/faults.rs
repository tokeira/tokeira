//! Writes to a batch's record that fail, or arrive although their answer doesn't.

use std::{
    collections::VecDeque,
    sync::{Arc, Mutex},
    time::Duration,
};

use async_trait::async_trait;
use tokeira_edge::{BatchHost, LocalOnlyRouter};
use tokeira_proto::public::temporal::api::enums::v1::BatchOperationState as State;
use tokeira_runtime::RuntimeShutdownHandle;
use tokeira_storage::test_hooks::{
    StoreCall, StoreCompletion, StoreDecision, StoreFault, StoreHook, TaskKey, in_task,
    repository::HookedRepository,
};
use tonic::Code;

use super::{
    cluster::{Cluster, Node, listed, signal},
    names,
    recording_runtime::RecordingRuntime,
};

/// Fails the first calls of one method.
#[derive(Debug)]
struct Faults {
    method: &'static str,
    left: Mutex<VecDeque<StoreFault>>,
}

#[async_trait]
impl StoreHook for Faults {
    async fn before(&self, call: &StoreCall) -> StoreDecision {
        if call.method != self.method {
            return StoreDecision::Apply;
        }
        let fault = self
            .left
            .lock()
            .expect("no test panics with this lock")
            .pop_front();
        fault.map_or(StoreDecision::Apply, StoreDecision::Fault)
    }

    fn after(&self, _: &StoreCall, _: &StoreCompletion) {}

    fn synchronous(&self, _: &StoreCall, _: &StoreCompletion) {}
}

async fn node(cluster: &Cluster, method: &'static str, faults: &[StoreFault]) -> Node {
    let hook = Arc::new(Faults {
        method,
        left: Mutex::new(faults.iter().copied().collect()),
    });
    let repository = Arc::new(HookedRepository::new(cluster.store.clone(), hook));
    // The boundary names the task of each call, which only this owner passes on.
    let tasks = RuntimeShutdownHandle::manual();
    let host = BatchHost::new(repository, "a", tasks.clone());
    cluster
        .node_of(
            host,
            tasks,
            RecordingRuntime::default(),
            Arc::new(LocalOnlyRouter),
        )
        .await
}

/// A page is counted once, and its targets are sent once, whether a write of its
/// result was lost before it arrived or after.
#[tokio::test(start_paused = true)]
async fn a_page_is_recorded_once_through_lost_writes() {
    let test = async {
        let faults = [
            StoreFault::TimeoutBeforeApply,
            StoreFault::AmbiguousAfterApply,
            StoreFault::TimeoutBeforeApply,
            StoreFault::AmbiguousAfterApply,
        ];
        let (cluster, targets) = Cluster::with_workflows(1_200).await;
        let a = node(&cluster, "commit_batch_operation", &faults).await;
        a.start(listed("job", signal(), targets))
            .await
            .expect("start");
        a.finish().await;
        assert_eq!(cluster.touched(&a.runtime), names(0..1_200));
        assert_eq!(a.progress("job").await, (State::Completed, 1_200, 1_200, 0));
    };
    in_task(TaskKey::root("test"), test).await;
}

/// A start whose answer was lost is refused as unavailable. If it was recorded, the
/// batch runs once its lease has lapsed.
#[tokio::test(start_paused = true)]
async fn a_start_without_an_answer_is_unavailable() {
    let test = async {
        let faults = [
            StoreFault::TimeoutBeforeApply,
            StoreFault::AmbiguousAfterApply,
        ];
        let (cluster, targets) = Cluster::with_workflows(2).await;
        let a = node(&cluster, "create_batch_operation", &faults).await;
        let request = listed("job", signal(), targets);
        for recorded in [false, true] {
            let refused = a.start(request.clone()).await.expect_err("no answer");
            assert_eq!(refused.code(), Code::Unavailable);
            assert_eq!(cluster.stored("job").await.is_some(), recorded);
        }
        let again = a.start(request).await.expect_err("recorded");
        assert_eq!(again.code(), Code::AlreadyExists);
        let b = cluster.node("b", RecordingRuntime::default()).await;
        b.sweep();
        tokio::time::sleep(Duration::from_secs(41)).await;
        b.finish().await;
        assert_eq!(b.progress("job").await, (State::Completed, 2, 2, 0));
        a.finish().await;
    };
    in_task(TaskKey::root("test"), test).await;
}
