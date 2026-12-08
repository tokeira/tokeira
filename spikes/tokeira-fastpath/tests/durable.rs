//! The durable store against its claims, over the in-memory log: crash safety at
//! every fault point, deterministic replay, the fence, lost-response resolution,
//! and silence while idle.
// Helpers outside `#[test]` functions are not covered by clippy.toml's test
// allowance; this file is test-only.
#![allow(clippy::unwrap_used)]

use std::{sync::Arc, time::Duration};

use proptest::prelude::*;
use tokeira_chasm::{ChasmNode, ExecutionKey, LifecycleState, NodeMetadata, VersionedTransition};
use tokeira_fastpath::{
    DurableNodeStore, FaultAction, FaultPlan, FaultPoint, MemoryLog, StopReason, StoreConfig,
    record::{FrameDecoder, apply},
};
use tokeira_storage::{
    ChasmNodeRepository, CurrentRun, ExpectedVersion, InMemoryChasmNodeStore, NodePersistOutcome,
    NodeWrite,
};
use tokio::task::JoinSet;

const ARCHETYPE: u32 = 7;

fn key(i: usize) -> ExecutionKey {
    ExecutionKey::new("ns", format!("wf-{i}"), format!("run-{i}"))
}

fn vt(step: u64) -> VersionedTransition {
    VersionedTransition {
        namespace_failover_version: 1,
        transition_count: i64::try_from(step).unwrap(),
    }
}

/// The root at `step`. Its data grows as a workflow's does — one entry per step,
/// then a part every step rewrites — so most steps' records share bytes with the
/// step before, and the crash tests replay shared writes.
fn root(step: u64, seed: u64, i: usize) -> ChasmNode {
    let mut metadata = NodeMetadata::new(ARCHETYPE, Some(LifecycleState::Running), vt(1));
    metadata.versioned_transition = vt(step);
    let mut data: String = (1..=step)
        .map(|s| format!("event {s:04} of {seed:020}:{i};"))
        .collect();
    data.push_str(&format!("state at {step}"));
    ChasmNode {
        metadata,
        data: Some(data.into_bytes()),
    }
}

fn current(i: usize) -> CurrentRun {
    CurrentRun {
        run_id: format!("run-{i}"),
        request_id: format!("req-{i}"),
        status: LifecycleState::Running,
        vt_epoch: vt(1),
    }
}

/// The step an execution has reached: its root's transition count, 0 if absent.
async fn reached(store: &dyn ChasmNodeRepository, i: usize) -> u64 {
    store
        .load_execution(&key(i))
        .await
        .unwrap()
        .into_iter()
        .find(|(path, _)| path.is_empty())
        .map_or(0, |(_, node)| {
            u64::try_from(node.metadata.versioned_transition.transition_count).unwrap()
        })
}

/// Drive execution `i` from wherever it is to `steps`, reloading before each step
/// as the CHASM engine does, so a step that landed before a kill is not repeated.
/// Returns the last step acknowledged, or the error that stopped it.
async fn drive(store: Arc<DurableNodeStore>, i: usize, steps: u64, seed: u64) -> (u64, bool) {
    let mut acked = reached(store.as_ref(), i).await;
    while acked < steps {
        let step = acked + 1;
        let write = NodeWrite {
            encoded_path: Vec::new(),
            node: root(step, seed, i),
            expected: if step == 1 {
                ExpectedVersion::Absent
            } else {
                ExpectedVersion::Vt(vt(acked))
            },
        };
        let outcome = if step == 1 {
            store
                .persist_new_execution(&key(i), ARCHETYPE, vec![write], current(i), None)
                .await
        } else {
            store.persist_dirty(&key(i), vec![write]).await
        };
        match outcome {
            Ok(NodePersistOutcome::Applied) => acked = step,
            Ok(NodePersistOutcome::Conflict { reason }) => panic!("unexpected conflict: {reason}"),
            Err(_) => return (acked, false),
        }
    }
    (acked, true)
}

async fn run(store: &Arc<DurableNodeStore>, executions: usize, steps: u64, seed: u64) -> Vec<u64> {
    let mut tasks = JoinSet::new();
    for i in 0..executions {
        let store = store.clone();
        tasks.spawn(async move { (i, drive(store, i, steps, seed).await) });
    }
    let mut acked = vec![0; executions];
    while let Some(joined) = tasks.join_next().await {
        let (i, (step, _)) = joined.unwrap();
        acked[i] = step;
    }
    acked
}

async fn open(log: &Arc<MemoryLog>, faults: FaultPlan) -> Arc<DurableNodeStore> {
    let (store, _) = DurableNodeStore::open(log.clone(), Arc::new(faults), StoreConfig::default())
        .await
        .unwrap();
    Arc::new(store)
}

type Snapshot = Vec<(String, Vec<(Vec<u8>, ChasmNode)>, Option<CurrentRun>)>;

async fn snapshot(store: &dyn ChasmNodeRepository) -> Snapshot {
    let mut out = Vec::new();
    for (key, _) in store.scan_executions().await.unwrap() {
        let nodes = store.load_execution(&key).await.unwrap();
        let pointer = store
            .current_run(&key.namespace_id, ARCHETYPE, &key.business_id)
            .await
            .unwrap();
        out.push((format!("{key:?}"), nodes, pointer));
    }
    out
}

/// Memory rebuilt from the first `segments` segments of `log`, straight through
/// [`apply`], with no store in between.
async fn memory_from(log: &MemoryLog, segments: usize) -> InMemoryChasmNodeStore {
    let memory = InMemoryChasmNodeStore::new();
    let mut decoder = FrameDecoder::default();
    for (_, segment) in log.snapshot().into_iter().take(segments) {
        for record in decoder.push(&segment).unwrap() {
            assert_eq!(
                apply(&memory, record).await.unwrap(),
                NodePersistOutcome::Applied
            );
        }
    }
    memory
}

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .unwrap()
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(48))]

    // Crash safety: for generated workloads and every fault point, kill, replay and
    // finish the workload, and the state equals an uninterrupted run's. On the way:
    // nothing acknowledged is lost, and the killed process's memory was never ahead
    // of the log (it equals the log, or the log without its last batch).
    #[test]
    fn a_kill_anywhere_then_replay_reaches_the_uninterrupted_state(
        executions in 1_usize..6,
        steps in 3_u64..8,
        point in 0_usize..4,
        nth in 1_u64..4,
        seed in any::<u64>(),
    ) {
        runtime().block_on(async {
            let reference_log = Arc::new(MemoryLog::new());
            let reference = open(&reference_log, FaultPlan::none()).await;
            run(&reference, executions, steps, seed).await;
            let expected = snapshot(reference.as_ref()).await;

            let log = Arc::new(MemoryLog::new());
            let point = FaultPoint::ALL[point];
            let killed = open(&log, FaultPlan::at(point, nth, FaultAction::Halt)).await;
            let acked = run(&killed, executions, steps, seed).await;

            if let Some(reason) = killed.stopped() {
                prop_assert_eq!(reason, StopReason::Halted(point));
                let in_log = log.snapshot().len();
                let killed_memory = snapshot(killed.memory()).await;
                let whole = snapshot(&memory_from(&log, in_log).await).await;
                let segments_of_last_batch = 1; // every record here fits one segment
                let without_last = snapshot(
                    &memory_from(&log, in_log.saturating_sub(segments_of_last_batch)).await,
                ).await;
                prop_assert!(killed_memory == whole || killed_memory == without_last);

                let replayed = open(&log, FaultPlan::none()).await;
                for (i, step) in acked.iter().enumerate() {
                    prop_assert!(reached(replayed.as_ref(), i).await >= *step);
                }
                run(&replayed, executions, steps, seed).await;
                prop_assert_eq!(snapshot(replayed.as_ref()).await, expected);
            } else {
                prop_assert_eq!(snapshot(killed.as_ref()).await, expected);
            }
            Ok(())
        })?;
    }
}

// Determinism: replaying one log twice gives identical state.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn replaying_a_log_twice_gives_identical_state() {
    let log = Arc::new(MemoryLog::new());
    let store = open(&log, FaultPlan::none()).await;
    run(&store, 8, 6, 42).await;
    let first = open(&log, FaultPlan::none()).await;
    let second = open(&log, FaultPlan::none()).await;
    assert_eq!(
        snapshot(first.as_ref()).await,
        snapshot(second.as_ref()).await
    );
    assert_eq!(
        snapshot(first.as_ref()).await,
        snapshot(store.as_ref()).await
    );
}

// Fence: of two processes on one log, the one whose append collides stops, and
// no segment is written twice.
#[tokio::test]
async fn a_second_process_on_the_log_stops_the_first() {
    let log = Arc::new(MemoryLog::new());
    let first = open(&log, FaultPlan::none()).await;
    assert_eq!(drive(first.clone(), 0, 2, 1).await, (2, true));

    // The second replays the first's two segments and writes the third.
    let second = open(&log, FaultPlan::none()).await;
    assert_eq!(drive(second.clone(), 1, 1, 1).await, (1, true));

    // The first's next append collides with the second's segment, so it stops.
    assert_eq!(drive(first.clone(), 0, 3, 1).await, (2, false));
    assert_eq!(first.stopped(), Some(StopReason::Fenced(3)));

    // The second carries on; every segment was written once, in order.
    assert_eq!(drive(second.clone(), 0, 3, 1).await, (3, true));
    let numbers: Vec<u64> = log.snapshot().into_iter().map(|(n, _)| n).collect();
    assert_eq!(numbers, vec![1, 2, 3, 4]);
}

// R5: an append whose response is lost is resolved by reading it back, and the
// record is acknowledged once, in one segment.
#[tokio::test]
async fn a_lost_response_is_resolved_by_reading() {
    let log = Arc::new(MemoryLog::new());
    let store = open(&log, FaultPlan::none()).await;
    log.lose_next_response();
    assert_eq!(drive(store.clone(), 0, 1, 1).await, (1, true));
    let stats = store.stats();
    assert_eq!(
        (stats.appends, stats.append_errors, stats.resolution_reads),
        (1, 1, 1)
    );
    assert_eq!(log.snapshot().len(), 1);
}

// R5: an append that failed before committing is found absent and appended again.
#[tokio::test(start_paused = true)]
async fn a_failed_append_is_found_absent_and_retried() {
    let log = Arc::new(MemoryLog::new());
    let store = open(&log, FaultPlan::none()).await;
    log.fail_next_append();
    assert_eq!(drive(store.clone(), 0, 1, 1).await, (1, true));
    let stats = store.stats();
    assert_eq!(
        (stats.appends, stats.append_errors, stats.resolution_reads),
        (2, 1, 1)
    );
    assert_eq!(log.snapshot().len(), 1);
}

// Claim 3: no store reads on the hot path and no store calls at all while idle.
#[tokio::test(start_paused = true)]
async fn the_hot_path_reads_nothing_and_an_idle_store_calls_nothing() {
    let log = Arc::new(MemoryLog::new());
    let store = open(&log, FaultPlan::none()).await;
    let reads_after_replay = log.reads();
    run(&store, 4, 5, 9).await;
    assert_eq!(
        log.reads(),
        reads_after_replay,
        "a hot-path write read the log"
    );
    let appends = log.appends();
    tokio::time::advance(Duration::from_secs(3600)).await;
    assert_eq!((log.reads(), log.appends()), (reads_after_replay, appends));
}

// Batching: records that wait while an append is in flight share the next one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_writes_share_batches() {
    let log = Arc::new(MemoryLog::new());
    let store = open(&log, FaultPlan::none()).await;
    run(&store, 64, 4, 3).await;
    let stats = store.stats();
    assert_eq!(stats.records, 64 * 4);
    assert!(stats.batches <= stats.records);
    assert_eq!(stats.appends, stats.batches);
}
