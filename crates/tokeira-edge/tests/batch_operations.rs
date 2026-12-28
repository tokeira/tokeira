//! Whole batches, on one node and across nodes that share a store.
//!
//! Time is tokio's paused clock, for the store's leases too, so a minute passes at
//! once. Only the test that calls another node over a socket uses real time.

#[path = "batch_operations/cluster.rs"]
mod cluster;
#[cfg(feature = "test-support")]
#[path = "batch_operations/faults.rs"]
mod faults;
#[path = "batch_operations/peers.rs"]
mod peers;
#[path = "batch_operations/recording_runtime.rs"]
mod recording_runtime;

use std::{collections::BTreeSet, sync::atomic::Ordering, time::Duration};

use prost::Message as _;
use tokeira_edge::{ResolvedNamespace, batch_engine, operator_service::NamespaceDeletionApi as _};
use tokeira_kernel::{
    FieldChange, PostResetOptions, PriorityPatch, VersioningOverride, VersioningOverrideChange,
};
use tokeira_proto::{
    public::temporal::api::{
        batch::v1 as batch,
        common::v1::{Priority, ResetOptions, WorkflowExecution, reset_options::Target},
        enums::v1::{BatchOperationState as State, ResetReapplyExcludeType},
        workflow::v1 as workflow,
    },
    workflowservice::{StartBatchOperationRequest, start_batch_operation_request::Operation},
};
use tokeira_runtime::{BatchOperationState, ResetReapplyExclusions};
use tokeira_storage::{
    BatchCursor, BatchOperationCreate, BatchOperationKey, BatchOperationRecord,
    BatchOperationRepository as _, BatchOperationType, BatchStop, NewBatchOperation,
    StoredBatchOperation, StoredBatchRequest,
};
use tokeira_types::{DEFAULT_NAMESPACE_ID, NamespaceId};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;
use tonic::Code;
use tracing_subscriber::{layer::SubscriberExt as _, util::SubscriberInitExt as _};
use uuid::Uuid;

use cluster::{Cluster, Node, key, listed, queried, signal, signal_with};
use peers::{Messages, Warnings};
use recording_runtime::{RecordedCall, RecordingRuntime};

/// The workflows `wf-0000` and on that `range` covers.
fn names(range: std::ops::Range<usize>) -> Vec<String> {
    range.map(|index| format!("wf-{index:04}")).collect()
}

fn sorted(mut names: Vec<String>) -> Vec<String> {
    names.sort();
    names
}

fn cancel() -> Operation {
    Operation::CancellationOperation(batch::BatchOperationCancellation::default())
}

/// Run one batch on a node of its own, and return what it asked of the runtime with
/// its state, total, completed and failed targets.
async fn run(
    cluster: &Cluster,
    runtime: RecordingRuntime,
    request: StartBatchOperationRequest,
) -> (Vec<RecordedCall>, (State, i64, i64, i64)) {
    let node = cluster.node("node", runtime).await;
    let job_id = request.job_id.clone();
    node.start(request).await.expect("start");
    node.finish().await;
    (node.runtime.calls(), node.progress(&job_id).await)
}

/// A batch as a node that died right after the start left it.
async fn left_behind(
    cluster: &Cluster,
    namespace_id: NamespaceId,
    request: StartBatchOperationRequest,
) -> StoredBatchOperation {
    let now = cluster.now();
    let created = cluster
        .store
        .create_batch_operation(&NewBatchOperation {
            key: BatchOperationKey {
                namespace_id,
                job_id: request.job_id.clone(),
            },
            owner: "gone".to_owned(),
            request: StoredBatchRequest {
                start_request: request.encode_to_vec(),
                identity: "starter".to_owned(),
                principal: None,
            },
            record: BatchOperationRecord {
                incarnation: Uuid::new_v4(),
                operation_type: BatchOperationType::Signal,
                state: BatchOperationState::Running,
                start_time: now,
                close_time: None,
                total: None,
                completed: 0,
                failed: 0,
                cursor: BatchCursor::default(),
                stop: None,
            },
        })
        .await
        .expect("create");
    let BatchOperationCreate::Created(row) = created else {
        panic!("the job exists");
    };
    row
}

/// As [`left_behind`], but no node can read what the batch is to do.
async fn left_with_an_unreadable_request(cluster: &Cluster) {
    let mut row = left_behind(cluster, DEFAULT_NAMESPACE_ID, queried("bad", signal())).await;
    let deleted = cluster.store.delete_batch_operation(&row.version()).await;
    assert!(deleted.expect("delete").applied().is_some());
    row.record.incarnation = Uuid::new_v4();
    let bad = NewBatchOperation {
        key: row.key,
        owner: "gone".to_owned(),
        request: StoredBatchRequest {
            start_request: vec![u8::MAX],
            identity: String::new(),
            principal: None,
        },
        record: row.record,
    };
    let created = cluster.store.create_batch_operation(&bad).await;
    created.expect("create");
}

#[tokio::test(start_paused = true)]
async fn a_batch_is_visible_while_it_runs_and_its_job_id_is_taken() {
    let (cluster, targets) = Cluster::with_workflows(2).await;
    let node = cluster.node("a", RecordingRuntime::holding_after(0)).await;
    node.start(listed("job", cancel(), targets))
        .await
        .expect("start");
    node.runtime.arrived(1).await;

    let running = node.describe("job").await.expect("describe");
    assert_eq!(running.state(), State::Running);
    assert_eq!(running.reason, "cleanup after deploy");
    assert_eq!(running.identity, "root");
    assert_eq!(running.close_time, None);
    assert_eq!(running.total_operation_count, 2);

    let again = node.start(queried("job", signal())).await;
    assert_eq!(again.expect_err("taken").code(), Code::AlreadyExists);

    node.runtime.open();
    node.finish().await;
    assert_eq!(node.progress("job").await, (State::Completed, 2, 2, 0));
    assert!(
        node.describe("job")
            .await
            .expect("describe")
            .close_time
            .is_some()
    );
    let again = node.start(queried("job", signal())).await;
    assert_eq!(again.expect_err("taken").code(), Code::AlreadyExists);
}

/// A stop reaches the working node whichever node it was sent to, and every node then
/// shows the batch as failed, with the reason it was started for
/// (`service/frontend/workflow_handler.go:6036-6078, 6155-6199 @ v1.32.0`).
#[tokio::test(start_paused = true)]
async fn a_batch_is_stopped_from_any_node() {
    for same_node in [true, false] {
        let (cluster, targets) = Cluster::with_workflows(20).await;
        let a = cluster.node("a", RecordingRuntime::holding_after(0)).await;
        let b = cluster.node("b", RecordingRuntime::default()).await;
        a.start(listed("job", signal(), targets))
            .await
            .expect("start");
        a.runtime.arrived(5).await;
        if same_node {
            a.stop("job").await.expect("stop");
        } else {
            b.stop("job").await.expect("stop");
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
        for node in [&a, &b] {
            let stopped = node.describe("job").await.expect("describe");
            assert_eq!(stopped.state(), State::Failed);
            assert_eq!(stopped.reason, "cleanup after deploy");
            assert!(stopped.close_time.is_some());
            let list = node.list().await;
            assert_eq!(list.len(), 1);
            assert_eq!(
                (list[0].job_id.as_str(), list[0].state()),
                ("job", State::Failed)
            );
            let again = node.stop("job").await.expect_err("finished");
            assert_eq!(again.code(), Code::NotFound);
            assert_eq!(again.message(), "workflow execution already completed");
            let unknown = node.stop("other").await.expect_err("unknown");
            assert_eq!(unknown.code(), Code::NotFound);
            assert_eq!(unknown.message(), "workflow not found for ID: other");
        }
        a.runtime.open();
        a.finish().await;
        assert_eq!(a.runtime.calls().len(), 5, "same node: {same_node}");
        assert_eq!(a.progress("job").await, (State::Failed, 20, 0, 0));
    }
}

/// The job ID is a workflow ID in v1.32.0, with that limit
/// (`common/dynamicconfig/constants.go:494-496 @ v1.32.0`).
#[tokio::test(start_paused = true)]
async fn a_job_id_that_no_batch_can_have_is_refused() {
    let cluster = Cluster::new();
    let node = cluster.node("a", RecordingRuntime::default()).await;
    for (job_id, message) in [
        ("j".repeat(1001), "WorkflowId exceeds length limit."),
        ("a\0b".to_owned(), ""),
    ] {
        let refused = node.start(queried(&job_id, signal())).await;
        let refused = refused.expect_err("refused");
        assert_eq!(refused.code(), Code::InvalidArgument);
        assert!(refused.message().contains(message), "{refused}");
        let unknown = node.describe(&job_id).await.expect_err("unknown");
        assert_eq!(unknown.code(), Code::NotFound);
    }
    let longest = "j".repeat(1000);
    node.start(queried(&longest, signal()))
        .await
        .expect("start");
    node.finish().await;
    assert_eq!(node.progress(&longest).await, (State::Completed, 0, 0, 0));
}

/// A long list is worked a page of 1,000 at a time and in its order, at 50 targets a
/// second, by the node that started it alone.
#[tokio::test(start_paused = true)]
async fn a_long_list_is_worked_once_in_its_order() {
    let (cluster, targets) = Cluster::with_workflows(2_050).await;
    let a = cluster.node("a", RecordingRuntime::default()).await;
    let b = cluster.node("b", RecordingRuntime::default()).await;
    b.sweep();
    let began = Instant::now();
    a.start(listed("job", signal(), targets))
        .await
        .expect("start");
    a.runtime.arrived(1_001).await;
    let first_page = cluster.stored("job").await.expect("stored").record;
    assert_eq!(
        (first_page.completed, first_page.cursor.index),
        (1_000, 1_000)
    );
    a.finish().await;
    assert!(began.elapsed() >= Duration::from_millis(2_049 * 20));
    assert_eq!(cluster.touched(&a.runtime), names(0..2_050));
    assert_eq!(a.progress("job").await, (State::Completed, 2_050, 2_050, 0));
    b.finish().await;
    assert_eq!(b.runtime.calls(), []);
}

/// Nothing a page waits for holds up the lease.
#[tokio::test(start_paused = true)]
async fn a_page_that_outlasts_the_lease_stays_with_its_node() {
    let (cluster, targets) = Cluster::with_workflows(200).await;
    let slow = RecordingRuntime::taking(Duration::from_secs(2));
    let a = cluster.node("a", slow).await;
    let b = cluster.node("b", RecordingRuntime::default()).await;
    b.sweep();
    let began = Instant::now();
    a.start(listed("job", signal(), targets))
        .await
        .expect("start");
    a.finish().await;
    assert!(began.elapsed() >= Duration::from_secs(80));
    assert_eq!(a.progress("job").await, (State::Completed, 200, 200, 0));
    b.finish().await;
    assert_eq!(b.runtime.calls(), []);
}

/// A query batch reads each page only when it gets there, and sends what v1.32.0's
/// batcher sends (`service/worker/batcher/activities.go:157-228, 530-549 @ v1.32.0`).
#[tokio::test(start_paused = true)]
async fn a_query_is_read_page_by_page() {
    let (cluster, _) = Cluster::with_workflows(30).await;
    cluster.visibility.page.store(10, Ordering::Relaxed);
    let node = cluster.node("a", RecordingRuntime::holding_after(9)).await;
    node.start(queried("job", signal())).await.expect("start");
    node.runtime.arrived(10).await;
    assert_eq!(cluster.visibility.lists.lock().unwrap().len(), 1);
    node.runtime.open();
    node.finish().await;
    assert_eq!(cluster.touched(&node.runtime), names(0..30));
    assert_eq!(node.progress("job").await, (State::Completed, 30, 30, 0));
    let query = "(WorkflowType = 'test') AND \
                 (ExecutionStatus='Running' OR ExecutionStatus='Paused')";
    let tokens = [None, Some("wf-0009"), Some("wf-0019"), Some("wf-0029")];
    let expected = tokens.map(|token| (Some(query.to_owned()), token.map(str::to_owned)));
    assert_eq!(*cluster.visibility.lists.lock().unwrap(), expected);
}

/// The batch waits for visibility as v1.32.0's activity does, 10 s and then 17 s
/// (`service/worker/batcher/workflow.go:123-135 @ v1.32.0`).
#[tokio::test(start_paused = true)]
async fn a_batch_outwaits_visibility() {
    let (cluster, _) = Cluster::with_workflows(3).await;
    cluster.visibility.errors.lock().unwrap().extend([
        anyhow::anyhow!("visibility is away"),
        anyhow::anyhow!("visibility is away"),
    ]);
    let node = cluster.node("a", RecordingRuntime::default()).await;
    let began = Instant::now();
    node.start(queried("job", signal())).await.expect("start");
    tokio::time::sleep(Duration::from_secs(20)).await;
    assert_eq!(node.progress("job").await, (State::Running, 0, 0, 0));
    node.runtime.arrived(1).await;
    assert_eq!(began.elapsed(), Duration::from_secs(27));
    node.finish().await;
    assert_eq!(node.progress("job").await, (State::Completed, 3, 3, 0));
}

/// A query that visibility refuses would be refused again
/// (`service/worker/batcher/activities.go:187-199 @ v1.32.0`).
#[tokio::test(start_paused = true)]
async fn a_batch_fails_on_a_query_that_visibility_refuses() {
    let (cluster, _) = Cluster::with_workflows(3).await;
    let refusal = tokeira_projection::InvalidVisibilityQuery("no such attribute".to_owned());
    cluster
        .visibility
        .errors
        .lock()
        .unwrap()
        .push_back(refusal.into());
    let (calls, progress) = run(
        &cluster,
        RecordingRuntime::default(),
        queried("job", signal()),
    )
    .await;
    assert_eq!(calls, []);
    assert_eq!(progress, (State::Failed, 0, 0, 0));
}

/// A node that shuts down lets the calls on their way end, and leaves the batch free.
/// The next node goes on from the last finished page: it repeats no target of an
/// earlier one, and repeats those of the open page with the request IDs they had.
#[tokio::test(start_paused = true)]
async fn a_batch_goes_on_from_its_last_finished_page() {
    let (cluster, _) = Cluster::with_workflows(30).await;
    cluster.visibility.page.store(10, Ordering::Relaxed);
    let a = cluster.node("a", RecordingRuntime::holding_after(13)).await;
    a.start(queried("job", signal())).await.expect("start");
    a.runtime.arrived(18).await;
    let stopping = Instant::now();
    a.shut_down().await;
    assert_eq!(cluster.touched(&a.runtime), names(0..18));
    assert_eq!(a.progress("job").await, (State::Running, 30, 10, 0));

    let b = cluster.node("b", RecordingRuntime::default()).await;
    b.sweep();
    b.runtime.arrived(20).await;
    assert!(stopping.elapsed() < Duration::from_secs(1));
    b.finish().await;
    assert_eq!(cluster.touched(&b.runtime), names(10..30));
    assert_eq!(b.progress("job").await, (State::Completed, 30, 30, 0));
    let ids = |calls: Vec<(String, String)>| calls.into_iter().collect::<BTreeSet<_>>();
    let (first, second) = (
        ids(cluster.signalled(&a.runtime)),
        ids(cluster.signalled(&b.runtime)),
    );
    // 30 targets, 30 request IDs, however often each was sent.
    assert_eq!(first.union(&second).count(), 30);
}

/// The open page is read again, so what closed meanwhile isn't sent again and isn't
/// counted, as in v1.32.0 (`service/worker/batcher/activities.go:421-428 @ v1.32.0`).
#[tokio::test(start_paused = true)]
async fn a_target_that_closed_before_its_page_was_recorded_is_left_alone() {
    let (cluster, _) = Cluster::with_workflows(30).await;
    cluster.visibility.page.store(10, Ordering::Relaxed);
    let a = cluster.node("a", RecordingRuntime::holding_after(13)).await;
    a.start(queried("job", signal())).await.expect("start");
    a.runtime.arrived(18).await;
    a.shut_down().await;
    for workflow_id in names(10..13) {
        cluster.visibility.close(&workflow_id);
    }
    let b = cluster.node("b", RecordingRuntime::default()).await;
    b.sweep();
    b.runtime.arrived(17).await;
    b.finish().await;
    assert_eq!(cluster.touched(&b.runtime), names(13..30));
    assert_eq!(b.progress("job").await, (State::Completed, 27, 27, 0));
}

/// Another node takes a batch over within a second of the time its lease lapses, and not
/// before.
#[tokio::test(start_paused = true)]
async fn a_batch_whose_node_died_goes_on_elsewhere() {
    let (cluster, _) = Cluster::with_workflows(3).await;
    let began = Instant::now();
    left_behind(&cluster, DEFAULT_NAMESPACE_ID, queried("job", signal())).await;
    let nodes = [
        cluster.node("b", RecordingRuntime::default()).await,
        cluster.node("c", RecordingRuntime::default()).await,
    ];
    for node in &nodes {
        node.sweep();
    }
    tokio::select! {
        () = nodes[0].runtime.arrived(1) => {}
        () = nodes[1].runtime.arrived(1) => {}
    }
    let waited = began.elapsed();
    assert!(
        (Duration::from_secs(30)..=Duration::from_secs(31)).contains(&waited),
        "{waited:?}"
    );
    for node in &nodes {
        node.finish().await;
    }
    let touched = nodes.iter().flat_map(|node| cluster.touched(&node.runtime));
    assert_eq!(sorted(touched.collect()), names(0..3));
    assert_eq!(nodes[0].progress("job").await, (State::Completed, 3, 3, 0));
}

/// Finished batches are kept for days, and there may be thousands. A takeover reads none
/// of them, so they don't delay it.
#[tokio::test(start_paused = true)]
async fn finished_batches_delay_no_takeover() {
    let (cluster, _) = Cluster::with_workflows(3).await;
    for index in 0..5_000 {
        let request = queried(&format!("done-{index}"), signal());
        let row = left_behind(&cluster, DEFAULT_NAMESPACE_ID, request).await;
        let stop = BatchStop {
            reason: String::new(),
            identity: String::new(),
        };
        let stopped = cluster
            .store
            .stop_batch_operation(&row.version(), &stop, cluster.now())
            .await;
        stopped.expect("stop").applied().expect("it runs");
    }
    let began = Instant::now();
    left_behind(&cluster, DEFAULT_NAMESPACE_ID, queried("job", signal())).await;
    let node = cluster.node("b", RecordingRuntime::default()).await;
    // A look at all rows, a page a second, would pass the batch before its lease has
    // lapsed, and come back too late.
    tokio::time::sleep(Duration::from_secs(24)).await;
    node.sweep();
    node.runtime.arrived(1).await;
    let waited = began.elapsed();
    assert!(waited <= Duration::from_secs(31), "{waited:?}");
    node.finish().await;
    assert_eq!(cluster.touched(&node.runtime), names(0..3));
    assert_eq!(node.progress("job").await, (State::Completed, 3, 3, 0));
}

/// A record that this release can't read, such as one of a newer release, is logged and
/// left alone. Every batch behind it is still taken over.
#[tokio::test(start_paused = true)]
async fn an_unreadable_batch_delays_no_takeover() {
    let warnings = Warnings::default();
    let _logs = tracing_subscriber::registry()
        .with(warnings.clone())
        .set_default();
    let (cluster, _) = Cluster::with_workflows(3).await;
    left_behind(&cluster, DEFAULT_NAMESPACE_ID, queried("bad", signal())).await;
    cluster.store.damage_batch_operation(&key("bad")).await;
    let began = Instant::now();
    left_behind(&cluster, DEFAULT_NAMESPACE_ID, queried("job", signal())).await;
    let node = cluster.node("b", RecordingRuntime::default()).await;
    node.sweep();
    node.runtime.arrived(1).await;
    assert!(began.elapsed() <= Duration::from_secs(31));
    tokio::time::sleep(Duration::from_secs(60)).await;
    // The look for old batches met it at the start, and the look for abandoned ones once
    // its lease had lapsed. Nothing repeats that every second.
    assert_eq!(warnings.0.load(Ordering::Relaxed), 2);
    node.finish().await;
    assert_eq!(cluster.touched(&node.runtime), names(0..3));
    assert_eq!(node.progress("job").await, (State::Completed, 3, 3, 0));
}

/// A batch whose request can't be read is tried after waits that grow, because each try
/// loads the request. Only the first one is a warning, and no other batch waits.
#[tokio::test(start_paused = true)]
async fn a_batch_that_can_not_be_taken_over_is_tried_less_and_less_often() {
    let warnings = Warnings::default();
    let tries = Messages::of("a batch operation can");
    let _logs = tracing_subscriber::registry()
        .with(warnings.clone())
        .with(tries.clone())
        .set_default();
    let (cluster, _) = Cluster::with_workflows(3).await;
    let began = Instant::now();
    left_with_an_unreadable_request(&cluster).await;
    left_behind(&cluster, DEFAULT_NAMESPACE_ID, queried("job", signal())).await;
    let node = cluster.node("b", RecordingRuntime::default()).await;
    node.sweep();
    node.runtime.arrived(1).await;
    assert!(began.elapsed() <= Duration::from_secs(31));
    tokio::time::sleep(Duration::from_secs(5 * 60)).await;
    assert_eq!(warnings.0.load(Ordering::Relaxed), 1);
    // After 1, 2, 4, 8, 16 and 32 seconds, and then once a minute.
    let tries = 1 + tries.count();
    assert!((8..=12).contains(&tries), "{tries}");
    node.finish().await;
    assert_eq!(node.progress("job").await, (State::Completed, 3, 3, 0));
}

/// A node that lost its lease without knowing it, because its clock or its network
/// stood still, adds nothing to what the new owner does.
#[tokio::test(start_paused = true)]
async fn a_node_that_lost_a_batch_leaves_it_alone() {
    let (cluster, _) = Cluster::with_workflows(30).await;
    cluster.visibility.page.store(10, Ordering::Relaxed);
    let a = cluster.node("a", RecordingRuntime::holding_after(13)).await;
    a.start(queried("job", signal())).await.expect("start");
    a.runtime.arrived(18).await;
    cluster.store.lapse_batch_operation_lease(&key("job")).await;
    let b = cluster.node("b", RecordingRuntime::holding_after(5)).await;
    b.sweep();
    b.runtime.arrived(10).await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    a.runtime.open();
    a.finish().await;
    assert_eq!(a.runtime.calls().len(), 18);
    assert_eq!(b.progress("job").await, (State::Running, 30, 10, 0));
    b.runtime.open();
    b.finish().await;
    assert_eq!(cluster.touched(&b.runtime), names(10..30));
    assert_eq!(b.progress("job").await, (State::Completed, 30, 30, 0));
}

/// A job that is deleted and started again is another batch, which the node of the
/// first one doesn't touch.
#[tokio::test(start_paused = true)]
async fn a_node_leaves_a_later_batch_of_the_same_name_alone() {
    let (cluster, targets) = Cluster::with_workflows(30).await;
    let a = cluster.node("a", RecordingRuntime::holding_after(0)).await;
    a.start(queried("job", signal())).await.expect("start");
    a.runtime.arrived(5).await;
    let first = cluster.stored("job").await.expect("stored");
    cluster
        .store
        .delete_batch_operation(&first.version())
        .await
        .expect("delete")
        .applied()
        .expect("current");
    let b = cluster.node("b", RecordingRuntime::holding_after(0)).await;
    b.start(listed("job", signal(), targets[20..23].to_vec()))
        .await
        .expect("start");
    b.runtime.arrived(3).await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    a.runtime.open();
    a.finish().await;
    assert_eq!(a.runtime.calls().len(), 5);
    assert_eq!(b.progress("job").await, (State::Running, 3, 0, 0));
    b.runtime.open();
    b.finish().await;
    assert_eq!(b.progress("job").await, (State::Completed, 3, 3, 0));
}

/// A request larger than the store takes in one value outlives the node it was sent
/// to.
#[tokio::test(start_paused = true)]
async fn a_large_request_outlives_its_node() {
    let (cluster, targets) = Cluster::with_workflows(8).await;
    let size = 3 * 512 * 1024;
    let a = cluster.node("a", RecordingRuntime::holding_after(0)).await;
    a.start(listed("job", signal_with(vec![7; size]), targets))
        .await
        .expect("start");
    a.runtime.arrived(5).await;
    a.shut_down().await;
    let b = cluster.node("b", RecordingRuntime::default()).await;
    b.sweep();
    b.runtime.arrived(8).await;
    b.finish().await;
    for call in b.runtime.calls() {
        assert!(matches!(call, RecordedCall::Signal { input_bytes, .. } if input_bytes == size));
    }
    assert_eq!(b.progress("job").await, (State::Completed, 8, 8, 0));
}

/// A finished batch can be read for as long as its namespace keeps closed workflows,
/// and goes with all of its parts within ten minutes after that.
#[tokio::test(start_paused = true)]
async fn a_finished_batch_is_deleted_after_the_retention() {
    let (cluster, targets) = Cluster::with_workflows(1).await;
    let a = cluster.node("a", RecordingRuntime::default()).await;
    let big = signal_with(vec![7; 1024 * 1024]);
    a.start(listed("job", big, targets.clone()))
        .await
        .expect("start");
    a.finish().await;
    let stored = cluster.stored("job").await.expect("stored");
    let parts = || {
        cluster
            .store
            .batch_operation_part_count(stored.record.incarnation)
    };
    assert!(parts().await > 0);

    let b = cluster.node("b", RecordingRuntime::default()).await;
    b.sweep();
    let retention = ResolvedNamespace::default().retention.unsigned_abs();
    let tick = Duration::from_secs(10);
    tokio::time::advance(retention - 2 * tick).await;
    tokio::time::sleep(tick).await;
    assert_eq!(b.progress("job").await, (State::Completed, 1, 1, 0));
    tokio::time::sleep(Duration::from_secs(10 * 60) + 2 * tick).await;
    let gone = b.describe("job").await.expect_err("deleted");
    assert_eq!(gone.code(), Code::NotFound);
    assert_eq!(parts().await, 0);
    b.start(listed("job", signal(), targets))
        .await
        .expect("the job ID is free");
    b.finish().await;
}

/// A stop waits for the look for old batches, which can find a thousand of them. It
/// deletes no further one then, and leaves them to the next node.
#[tokio::test(start_paused = true)]
async fn a_node_that_stops_leaves_old_batches_to_the_next() {
    let (cluster, targets) = Cluster::with_workflows(1).await;
    let a = cluster.node("a", RecordingRuntime::default()).await;
    a.start(listed("job", signal(), targets))
        .await
        .expect("start");
    a.finish().await;
    tokio::time::advance(ResolvedNamespace::default().retention.unsigned_abs()).await;

    let b = cluster.node("b", RecordingRuntime::default()).await;
    b.tasks.begin_shutdown();
    let stopping = b.tasks.cancellation_token();
    b.batches.clone().sweep(b.service.clone(), stopping).await;
    assert!(cluster.stored("job").await.is_some());

    let c = cluster.node("c", RecordingRuntime::default()).await;
    c.sweep();
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(cluster.stored("job").await, None);
    c.finish().await;
}

/// A deleted namespace takes its batches with it, and the node that works one stops.
#[tokio::test(start_paused = true)]
async fn a_deleted_namespace_takes_its_batches_with_it() {
    let cluster = Cluster::new();
    // Both batches wait for visibility, so the namespace has no run to delete.
    let away = || anyhow::anyhow!("visibility is away");
    let errors = std::iter::repeat_with(away).take(100);
    cluster.visibility.errors.lock().unwrap().extend(errors);
    let a = cluster.node("a", RecordingRuntime::default()).await;
    let b = cluster.node("b", RecordingRuntime::default()).await;
    a.start(queried("one", signal())).await.expect("start");
    b.start(queried("two", signal())).await.expect("start");
    let began = Instant::now();
    b.service
        .reclaim_namespace_runs(DEFAULT_NAMESPACE_ID, &CancellationToken::new())
        .await
        .expect("reclaim");
    a.finish().await;
    b.finish().await;
    assert!(began.elapsed() <= Duration::from_secs(1));
    for job_id in ["one", "two"] {
        assert_eq!(cluster.stored(job_id).await, None);
    }
}

/// The stack ends while a namespace's first run is being deleted. That deletion
/// is finished, with its visibility record, and the second run is left.
#[tokio::test(start_paused = true)]
async fn a_stopped_reclaim_finishes_its_run_and_begins_no_other() {
    let (cluster, _) = Cluster::with_workflows(2).await;
    let node = cluster.node("a", RecordingRuntime::holding_after(0)).await;
    let stopping = CancellationToken::new();
    let reclaim = {
        let (service, stopping) = (node.service.clone(), stopping.clone());
        tokio::spawn(async move {
            let namespace = DEFAULT_NAMESPACE_ID;
            service.reclaim_namespace_runs(namespace, &stopping).await
        })
    };
    node.runtime.arrived(1).await;
    stopping.cancel();
    node.runtime.open();
    let ended = tokio::time::timeout(Duration::from_secs(1), reclaim).await;
    ended.expect("it ends").expect("no panic").expect("reclaim");
    assert_eq!(node.runtime.calls().len(), 1);
    assert_eq!(cluster.visibility.deleted.load(Ordering::Relaxed), 1);
}

/// A reclaim that begins as the stack ends leaves the namespace's batches alone.
#[tokio::test(start_paused = true)]
async fn a_reclaim_after_the_stop_deletes_no_batch() {
    let cluster = Cluster::new();
    left_behind(&cluster, DEFAULT_NAMESPACE_ID, queried("job", signal())).await;
    let node = cluster.node("a", RecordingRuntime::default()).await;
    let stopping = CancellationToken::new();
    stopping.cancel();
    let reclaimed = node
        .service
        .reclaim_namespace_runs(DEFAULT_NAMESPACE_ID, &stopping)
        .await;
    reclaimed.expect("reclaim");
    assert!(cluster.stored("job").await.is_some());
}

/// A batch that was started as its namespace went away is found and deleted.
#[tokio::test(start_paused = true)]
async fn a_batch_without_a_namespace_is_deleted() {
    let (cluster, _) = Cluster::with_workflows(1).await;
    let elsewhere = NamespaceId(Uuid::from_u128(99));
    let row = left_behind(&cluster, elsewhere, queried("job", signal())).await;
    let node = cluster.node("a", RecordingRuntime::default()).await;
    node.sweep();
    tokio::time::sleep(Duration::from_secs(41)).await;
    let found = cluster.store.load_batch_operation(&row.key).await;
    assert_eq!(found.expect("load"), None);
    node.finish().await;
    assert_eq!(node.runtime.calls(), []);
}

#[tokio::test(start_paused = true)]
async fn a_delete_batch_deletes_each_workflow() {
    let (cluster, targets) = Cluster::with_workflows(1).await;
    let delete = Operation::DeletionOperation(batch::BatchOperationDeletion::default());
    let (calls, progress) = run(
        &cluster,
        RecordingRuntime::default(),
        listed("job", delete, targets),
    )
    .await;
    assert!(
        matches!(&calls[..], [RecordedCall::Terminate { identity, .. }] if identity == "history-service")
    );
    assert_eq!(progress, (State::Completed, 1, 1, 0));
}

fn update_options(
    version_override: workflow::versioning_override::Override,
) -> workflow::PostResetOperation {
    let options = workflow::WorkflowExecutionOptions {
        versioning_override: Some(workflow::VersioningOverride {
            r#override: Some(version_override),
            ..Default::default()
        }),
        priority: Some(Priority {
            priority_key: 2,
            fairness_key: "tenant".to_owned(),
            fairness_weight: 1.5,
        }),
        ..Default::default()
    };
    workflow::PostResetOperation {
        variant: Some(
            workflow::post_reset_operation::Variant::UpdateWorkflowOptions(
                workflow::post_reset_operation::UpdateWorkflowOptions {
                    workflow_execution_options: Some(options),
                    update_mask: Some(prost_types::FieldMask {
                        paths: vec!["versioning_override".to_owned(), "priority".to_owned()],
                    }),
                },
            ),
        ),
    }
}

fn reset(operations: Vec<workflow::PostResetOperation>, exclude: Vec<i32>) -> Operation {
    Operation::ResetOperation(batch::BatchOperationReset {
        identity: "starter".to_owned(),
        options: Some(ResetOptions {
            target: Some(Target::FirstWorkflowTask(())),
            reset_reapply_exclude_types: exclude,
            ..Default::default()
        }),
        post_reset_operations: operations,
        ..Default::default()
    })
}

/// Each reset carries the batch's post-reset operations and reapply settings, and the
/// ID the batcher derives from the job and the listed execution. The same execution
/// twice is therefore the same request twice.
#[tokio::test(start_paused = true)]
async fn a_reset_batch_sends_its_options_and_one_id_for_each_target() {
    let cluster = Cluster::new();
    let target = cluster.seed("wf", 1, true).await.remove(0);
    let auto_upgrade = workflow::versioning_override::Override::AutoUpgrade(true);
    let excluded = [
        ResetReapplyExcludeType::Signal,
        ResetReapplyExcludeType::Nexus,
    ];
    let operation = reset(
        vec![update_options(auto_upgrade)],
        excluded.map(|kind| kind as i32).to_vec(),
    );
    let (calls, progress) = run(
        &cluster,
        RecordingRuntime::default(),
        listed("job", operation, vec![target.clone(); 2]),
    )
    .await;
    assert_eq!(progress, (State::Completed, 2, 2, 0));
    let parts = ["reset", &target.workflow_id, &target.run_id];
    let expected_id = batch_engine::deterministic_request_id("job", &parts);
    assert_eq!(calls.len(), 2);
    for call in calls {
        let RecordedCall::Reset {
            fork_event_id,
            reason,
            post_reset_options,
            request_id,
            reapply_exclusions,
            ..
        } = call
        else {
            panic!("expected a reset, got {call:?}");
        };
        assert!(fork_event_id > 0);
        assert_eq!(reason, "cleanup after deploy");
        assert_eq!(
            post_reset_options,
            [PostResetOptions {
                versioning_override: VersioningOverrideChange::Set(VersioningOverride::AutoUpgrade),
                priority: FieldChange::Set(PriorityPatch {
                    priority_key: Some(2),
                    fairness_key: Some("tenant".to_owned()),
                    fairness_weight: Some(1.5),
                }),
            }]
        );
        assert_eq!(request_id, expected_id);
        assert_eq!(
            reapply_exclusions,
            ResetReapplyExclusions {
                signal: true,
                nexus: true,
                ..Default::default()
            }
        );
    }
}

/// A reset to where the build `blue` began.
fn reset_to_build(current_run_only: bool) -> Operation {
    Operation::ResetOperation(batch::BatchOperationReset {
        options: Some(ResetOptions {
            target: Some(Target::BuildId("blue".to_owned())),
            current_run_only,
            ..Default::default()
        }),
        ..Default::default()
    })
}

fn unnamed(run: &WorkflowExecution) -> WorkflowExecution {
    WorkflowExecution {
        run_id: String::new(),
        ..run.clone()
    }
}

/// A reset by build ID finds the run of a target without a run ID once. If its answer is
/// lost, the next attempt repeats it for that run and under the same ID, although the
/// workflow has another current run by then
/// (`service/worker/batcher/activities.go:718-750, 1171-1183 @ v1.32.0`).
#[tokio::test(start_paused = true)]
async fn a_reset_by_build_id_stays_with_the_run_it_has_found() {
    let cluster = Cluster::new();
    let run = cluster.seed_build("blue").await;
    let node = cluster
        .node("node", RecordingRuntime::losing_a_reset())
        .await;
    node.start(listed("job", reset_to_build(false), vec![unnamed(&run)]))
        .await
        .expect("start");
    node.runtime.arrived(1).await;
    // What the call did before its answer was lost.
    cluster.reset(&run).await;
    node.runtime.open();
    node.finish().await;
    assert_one_reset_made_twice(&node, &run).await;
}

/// The batch `job` on `node` has reset `run` to `blue`, and the second call was the first
/// one again.
async fn assert_one_reset_made_twice(node: &Node, run: &WorkflowExecution) {
    assert_eq!(node.progress("job").await, (State::Completed, 1, 1, 0));
    let parts = ["reset", &run.workflow_id, &run.run_id];
    let expected_id = batch_engine::deterministic_request_id("job", &parts);
    let calls = node.runtime.calls();
    assert_eq!(calls.len(), 2);
    for call in calls {
        let RecordedCall::Reset {
            execution,
            fork_event_id,
            request_id,
            ..
        } = call
        else {
            panic!("expected a reset, got {call:?}");
        };
        let reset_run = execution.run_id.map(|run_id| run_id.0.to_string());
        assert_eq!(reset_run.as_deref(), Some(run.run_id.as_str()));
        assert_eq!(fork_event_id, cluster::FIRST_COMPLETION);
        assert_eq!(request_id, expected_id);
    }
}

/// With `current_run_only`, v1.32.0 compares the target's run ID with that of the reset
/// point, so a target that names no run fails, also for the current run
/// (`service/worker/batcher/activities.go:1178-1180 @ v1.32.0`).
#[tokio::test(start_paused = true)]
async fn a_reset_for_the_current_run_alone_needs_its_run_id() {
    let cluster = Cluster::new();
    let named = cluster.seed_build("blue").await;
    for (job_id, target, resets) in [("one", unnamed(&named), 0), ("two", named, 1)] {
        let request = listed(job_id, reset_to_build(true), vec![target]);
        let (calls, progress) = run(&cluster, RecordingRuntime::default(), request).await;
        assert_eq!(calls.len(), resets);
        let resets = resets as i64;
        assert_eq!(progress, (State::Completed, 1, resets, 1 - resets));
    }
}

/// A batch whose options every reset refuses still starts. Each workflow then fails
/// by them, and none is reset
/// (`service/worker/batcher/activities.go:739-750 @ v1.32.0`).
#[tokio::test(start_paused = true)]
async fn a_reset_batch_with_refused_options_fails_each_workflow() {
    let no_version = workflow::versioning_override::Override::Pinned(
        workflow::versioning_override::PinnedOverride {
            behavior: workflow::versioning_override::PinnedOverrideBehavior::Pinned as i32,
            version: None,
        },
    );
    let mut unknown_type = reset(Vec::new(), Vec::new());
    if let Operation::ResetOperation(reset) = &mut unknown_type {
        #[expect(deprecated, reason = "v1.32.0 still reads it")]
        let reapply = &mut reset.options.get_or_insert_default().reset_reapply_type;
        *reapply = 42;
    }
    for operation in [
        reset(vec![update_options(no_version)], Vec::new()),
        unknown_type,
    ] {
        let cluster = Cluster::new();
        let targets = cluster.seed("wf", 2, true).await;
        let (calls, progress) = run(
            &cluster,
            RecordingRuntime::default(),
            listed("job", operation, targets),
        )
        .await;
        assert_eq!(calls, []);
        assert_eq!(progress, (State::Completed, 2, 0, 2));
    }
}

/// A terminate batch sends its own reason to each workflow
/// (`service/worker/batcher/activities.go:680-684 @ v1.32.0`). A cancel batch sends
/// none, as the SDK's `CancelWorkflow` builds its request without one
/// (`service/worker/batcher/activities.go:687 @ v1.32.0`;
/// `internal/internal_workflow_client.go:2568-2582` at sdk v1.44.0).
#[tokio::test(start_paused = true)]
async fn a_terminate_batch_sends_its_reason_and_a_cancel_batch_none() {
    let (cluster, targets) = Cluster::with_workflows(1).await;
    let terminate = Operation::TerminationOperation(batch::BatchOperationTermination::default());
    let runtime = RecordingRuntime::default();
    let (calls, _) = run(&cluster, runtime, listed("one", terminate, targets.clone())).await;
    assert!(
        matches!(&calls[..], [RecordedCall::Terminate { reason, .. }] if reason == "cleanup after deploy")
    );
    let runtime = RecordingRuntime::default();
    let (calls, _) = run(&cluster, runtime, listed("two", cancel(), targets)).await;
    assert!(matches!(&calls[..], [RecordedCall::Cancel { reason, .. }] if reason.is_empty()));
}

/// A target that is gone needs nothing any more
/// (`service/worker/batcher/activities.go:972-975 @ v1.32.0`).
#[tokio::test(start_paused = true)]
async fn a_missing_workflow_counts_as_done() {
    let cluster = Cluster::new();
    let missing = WorkflowExecution {
        workflow_id: "none".to_owned(),
        run_id: String::new(),
    };
    let (calls, progress) = run(
        &cluster,
        RecordingRuntime::default(),
        listed("job", signal(), vec![missing]),
    )
    .await;
    assert_eq!(calls, []);
    assert_eq!(progress, (State::Completed, 1, 1, 0));
}

/// So does one whose run is deleted after the batch has found it, and it isn't tried
/// again (`service/worker/batcher/activities.go:962-984 @ v1.32.0`).
#[tokio::test(start_paused = true)]
async fn a_workflow_that_is_deleted_meanwhile_counts_as_done() {
    use batch::{
        batch_operation_reset_activities::Activity as Reset,
        batch_operation_unpause_activities::Activity as Unpause,
        batch_operation_update_activity_options::Activity as Update,
    };
    let clears_the_override = batch::BatchOperationUpdateWorkflowExecutionOptions {
        workflow_execution_options: Some(workflow::WorkflowExecutionOptions::default()),
        update_mask: Some(prost_types::FieldMask {
            paths: vec!["versioning_override".to_owned()],
        }),
        ..Default::default()
    };
    let operations = [
        Operation::TerminationOperation(batch::BatchOperationTermination::default()),
        cancel(),
        signal(),
        reset(vec![], vec![]),
        Operation::UpdateWorkflowOptionsOperation(clears_the_override),
        Operation::UnpauseActivitiesOperation(batch::BatchOperationUnpauseActivities {
            activity: Some(Unpause::MatchAll(true)),
            ..Default::default()
        }),
        Operation::ResetActivitiesOperation(batch::BatchOperationResetActivities {
            activity: Some(Reset::MatchAll(true)),
            restore_original_options: true,
            ..Default::default()
        }),
        Operation::UpdateActivityOptionsOperation(batch::BatchOperationUpdateActivityOptions {
            activity: Some(Update::MatchAll(true)),
            restore_original: true,
            ..Default::default()
        }),
    ];
    for operation in operations {
        let cluster = Cluster::new();
        let targets = cluster.seed("wf", 1, true).await;
        let request = listed("job", operation.clone(), targets);
        let (calls, progress) = run(&cluster, RecordingRuntime::deleting_runs(), request).await;
        assert_eq!(calls.len(), 1, "{operation:?}");
        assert_eq!(progress, (State::Completed, 1, 1, 0), "{operation:?}");
    }
}

/// A signal refused as busy is retried in place, every attempt with the job's one
/// request ID, and the target counts once
/// (`service/worker/batcher/activities.go:605-615, 886-930 @ v1.32.0`).
#[tokio::test(start_paused = true)]
async fn a_busy_signal_is_retried_with_the_same_request_id() {
    let (cluster, targets) = Cluster::with_workflows(1).await;
    let parts = ["signal", "wf-0000", &targets[0].run_id.clone(), "poke"];
    let node = cluster.node("a", RecordingRuntime::busy_for(3)).await;
    node.start(listed("job", signal(), targets))
        .await
        .expect("start");
    node.finish().await;
    assert_eq!(node.progress("job").await, (State::Completed, 1, 1, 0));
    let request_id = batch_engine::deterministic_request_id("job", &parts);
    let expected = vec![("wf-0000".to_owned(), request_id); 4];
    assert_eq!(cluster.signalled(&node.runtime), expected);
}

// The batcher's request id is the version 5 UUID of `job:part:...` in the
// nil namespace (service/worker/batcher/activities.go:605-615 @ v1.32.0).
// The expected ids are `uuid.uuid5(uuid.UUID(int=0), name)`, computed apart
// from this crate.
#[test]
fn deterministic_request_id_matches_the_batcher() {
    assert_eq!(
        batch_engine::deterministic_request_id("job", &["reset", "workflow-id", "run-id"]),
        "9e78d350-ac50-5576-9831-42d0410c5fe7"
    );
    assert_eq!(
        batch_engine::deterministic_request_id("job-reset", &["reset", "wf-reset", ""]),
        "929cb502-bde1-50d8-8c6e-d50611f62a2b"
    );
    // A name longer than one SHA-1 block.
    assert_eq!(
        batch_engine::deterministic_request_id(&"x".repeat(200), &[]),
        "bf1f4819-bdb3-5d7f-ab57-08f303afeb7c"
    );
    assert_ne!(
        batch_engine::deterministic_request_id("job-a", &["reset", "workflow-id", "run-id"]),
        batch_engine::deterministic_request_id("job-b", &["reset", "workflow-id", "run-id"])
    );
}
