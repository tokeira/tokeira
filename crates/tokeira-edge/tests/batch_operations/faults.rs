//! Calls to the batch store that fail, or arrive although their answer doesn't.

use std::{
    collections::VecDeque,
    sync::{Arc, Mutex, atomic::Ordering},
    time::Duration,
};

use async_trait::async_trait;
use tokeira_edge::{BatchHost, LocalOnlyRouter};
use tokeira_proto::public::temporal::api::enums::v1::BatchOperationState as State;
use tokeira_runtime::RuntimeShutdownHandle;
use tokeira_storage::{
    BatchOperationState,
    test_hooks::{
        StoreCall, StoreCompletion, StoreDecision, StoreFault, StoreHook, TaskKey, in_task,
        repository::HookedRepository,
    },
};
use tokeira_types::DEFAULT_NAMESPACE_ID;
use tonic::Code;
use tracing_subscriber::{layer::SubscriberExt as _, util::SubscriberInitExt as _};

use super::{
    cluster::{Cluster, Node, key, listed, queried, signal},
    left_behind, left_with_an_unreadable_request, names,
    peers::{Messages, Warnings},
    recording_runtime::RecordingRuntime,
};

/// What becomes of a call.
#[derive(Clone, Copy, Debug)]
enum Call {
    Pass,
    Fail(StoreFault),
    /// It never arrives, and no answer comes.
    Vanish,
}

/// Decides what becomes of the first calls of one method.
#[derive(Debug)]
struct Faults {
    method: &'static str,
    left: Mutex<VecDeque<Call>>,
}

#[async_trait]
impl StoreHook for Faults {
    async fn before(&self, call: &StoreCall) -> StoreDecision {
        if call.method != self.method {
            return StoreDecision::Apply;
        }
        let next = self
            .left
            .lock()
            .expect("no test panics with this lock")
            .pop_front();
        match next.unwrap_or(Call::Pass) {
            Call::Pass => StoreDecision::Apply,
            Call::Fail(fault) => StoreDecision::Fault(fault),
            Call::Vanish => std::future::pending().await,
        }
    }

    fn after(&self, _: &StoreCall, _: &StoreCompletion) {}

    fn synchronous(&self, _: &StoreCall, _: &StoreCompletion) {}
}

async fn node(cluster: &Cluster, method: &'static str, faults: &[StoreFault]) -> Node {
    node_that_meets(cluster, method, faults.iter().copied().map(Call::Fail)).await
}

async fn node_that_meets(
    cluster: &Cluster,
    method: &'static str,
    calls: impl IntoIterator<Item = Call>,
) -> Node {
    node_over(cluster, method, calls, RecordingRuntime::default()).await
}

async fn node_over(
    cluster: &Cluster,
    method: &'static str,
    calls: impl IntoIterator<Item = Call>,
    runtime: RecordingRuntime,
) -> Node {
    let hook = Arc::new(Faults {
        method,
        left: Mutex::new(calls.into_iter().collect()),
    });
    let repository = Arc::new(HookedRepository::new(cluster.store.clone(), hook));
    // The boundary names the task of each call, which only this owner passes on.
    let tasks = RuntimeShutdownHandle::manual();
    let host = BatchHost::new(repository, "a", tasks.clone());
    cluster
        .node_of(host, tasks, runtime, Arc::new(LocalOnlyRouter))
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

/// When a store fails and then answers again, the next look takes the batch over, however
/// long the store was away.
#[tokio::test(start_paused = true)]
async fn a_store_that_failed_delays_a_takeover_to_the_next_look() {
    let test = async {
        let (cluster, _) = Cluster::with_workflows(3).await;
        left_behind(&cluster, DEFAULT_NAMESPACE_ID, queried("job", signal())).await;
        // The looks from the 30th second on.
        let faults = [StoreFault::TimeoutBeforeApply; 20];
        let a = node(&cluster, "load_batch_request", &faults).await;
        a.sweep();
        tokio::time::sleep(Duration::from_secs(48)).await;
        assert_eq!(a.runtime.calls(), []);
        tokio::time::sleep(Duration::from_secs(5)).await;
        assert_eq!(cluster.touched(&a.runtime), names(0..3));
        a.finish().await;
        assert_eq!(a.progress("job").await, (State::Completed, 3, 3, 0));
    };
    in_task(TaskKey::root("test"), test).await;
}

/// How long after its node died a batch has ended, up to three minutes. Another node begins to
/// look for it at once, and meets `calls`.
async fn time_to_complete(method: &'static str, calls: &[Call]) -> Duration {
    let (cluster, _) = Cluster::with_workflows(3).await;
    left_behind(&cluster, DEFAULT_NAMESPACE_ID, queried("job", signal())).await;
    let a = node_that_meets(&cluster, method, calls.iter().copied()).await;
    let begun = tokio::time::Instant::now();
    a.sweep();
    let completed = async || {
        let row = cluster.stored("job").await.expect("the batch");
        row.record.state == BatchOperationState::Completed
    };
    while begun.elapsed() < Duration::from_secs(180) && !completed().await {
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let elapsed = begun.elapsed();
    assert_eq!(cluster.touched(&a.runtime), names(0..3));
    a.finish().await;
    elapsed
}

/// A connection falls silent during each call that a takeover or the work on a batch waits
/// for. The renewals of a held one go on, so no other node would take it over.
#[tokio::test(start_paused = true)]
async fn a_store_call_without_an_answer_holds_a_batch_up_for_seconds() {
    let test = async {
        let usual = time_to_complete("", &[]).await;
        for method in [
            "scan_unheld_batch_operations",
            "load_batch_request",
            "claim_batch_operation",
            "commit_batch_operation",
        ] {
            // The lease lapses after thirty seconds, and only the looks come before that.
            let before = if method.starts_with("scan") { 28 } else { 0 };
            let calls = std::iter::repeat_n(Call::Pass, before).chain([Call::Vanish]);
            let elapsed = time_to_complete(method, &calls.collect::<Vec<_>>()).await;
            assert!(
                elapsed <= usual + Duration::from_secs(8),
                "{method}: {elapsed:?} instead of {usual:?}"
            );
        }
    };
    in_task(TaskKey::root("test"), test).await;
}

/// A stop that reached another node ends the work here with the next look at the row.
#[tokio::test(start_paused = true)]
async fn a_look_without_an_answer_delays_a_stop_for_seconds() {
    let test = async {
        // Five calls at a time make this a hundred seconds of work. Those on their way end
        // before the batch does.
        let (cluster, targets) = Cluster::with_workflows(500).await;
        let runtime = RecordingRuntime::taking(Duration::from_secs(1));
        let looks = [Call::Vanish];
        let a = node_over(&cluster, "load_batch_operation", looks, runtime).await;
        a.start(listed("job", signal(), targets))
            .await
            .expect("start");
        let b = cluster.node("b", RecordingRuntime::default()).await;
        b.stop("job").await.expect("stop");
        let ended = tokio::time::timeout(Duration::from_secs(9), a.finish()).await;
        assert!(ended.is_ok());
        b.finish().await;
    };
    in_task(TaskKey::root("test"), test).await;
}

/// The row names the node that asked, so no look of any node finds the batch for as long as a
/// lease lasts.
#[tokio::test(start_paused = true)]
async fn a_take_over_whose_answer_is_lost_is_made_again_at_once() {
    let test = async {
        let usual = time_to_complete("", &[]).await;
        let lost = Call::Fail(StoreFault::AmbiguousAfterApply);
        let elapsed = time_to_complete("claim_batch_operation", &[lost]).await;
        assert_eq!(elapsed, usual);
    };
    in_task(TaskKey::root("test"), test).await;
}

/// A look that fails doesn't make the node forget which batches it can't read. It would
/// load the request of each again with the next look, and warn of it again.
#[tokio::test(start_paused = true)]
async fn a_failed_look_shortens_no_wait() {
    let test = async {
        let warnings = Warnings::default();
        let tries = Messages::of("a batch operation can");
        let _logs = tracing_subscriber::registry()
            .with(warnings.clone())
            .with(tries.clone())
            .set_default();
        let (cluster, _) = Cluster::with_workflows(0).await;
        left_with_an_unreadable_request(&cluster).await;
        cluster.store.lapse_batch_operation_lease(&key("bad")).await;
        let faults = [Call::Pass, Call::Fail(StoreFault::TimeoutBeforeApply)];
        let looks = faults.into_iter().cycle().take(60);
        let a = node_that_meets(&cluster, "scan_unheld_batch_operations", looks).await;
        a.sweep();
        tokio::time::sleep(Duration::from_millis(59_500)).await;
        // One for each look that failed, and one for the batch.
        assert_eq!(warnings.0.load(Ordering::Relaxed), 30 + 1);
        // At the seconds 2, 4, 8, 16 and 32. The first try was the warning.
        assert_eq!(tries.count(), 5);
        a.finish().await;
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
