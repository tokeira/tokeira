//! The durable store against its claims, over in-memory logs: crash safety at
//! every fault point, with one log and with four; deterministic replay, in any
//! interleaving of the logs; the fence, and the claims that carry it across
//! logs; a store refusing a different number of logs; lost-response resolution;
//! and silence while idle.
// Helpers outside `#[test]` functions are not covered by clippy.toml's test
// allowance; this file is test-only.
#![allow(clippy::unwrap_used)]

use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

use async_trait::async_trait;
use proptest::prelude::*;
use tokeira_chasm::{ChasmNode, ExecutionKey, LifecycleState, NodeMetadata, VersionedTransition};
use tokeira_fastpath::{
    AppendError, DurableNodeStore, FaultAction, FaultPlan, FaultPoint, Log, MemoryLog, StopReason,
    StoreConfig,
    layout::{Claim, log_for, log_of},
    record::{FrameDecoder, Record, apply, encode_frame},
};
use tokeira_storage::{
    ChasmNodeRepository, CurrentRun, ExpectedVersion, InMemoryChasmNodeStore, NodePersistOutcome,
    NodeWrite,
};
use tokio::task::JoinSet;

const ARCHETYPE: u32 = 7;
const NAMESPACE: &str = "ns";

fn key(i: usize) -> ExecutionKey {
    ExecutionKey::new(NAMESPACE, format!("wf-{i}"), format!("run-{i}"))
}

/// The log, of `logs`, that execution `i`'s records go to.
fn log_of_execution(i: usize, logs: usize) -> usize {
    log_for(NAMESPACE, &format!("wf-{i}"), logs)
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

fn memory_logs(count: usize) -> Vec<Arc<MemoryLog>> {
    (0..count).map(|_| Arc::new(MemoryLog::new())).collect()
}

fn dyn_logs(logs: &[Arc<MemoryLog>]) -> Vec<Arc<dyn Log>> {
    logs.iter().map(|log| log.clone() as Arc<dyn Log>).collect()
}

async fn open(logs: &[Arc<MemoryLog>], faults: FaultPlan) -> Arc<DurableNodeStore> {
    let (store, _) =
        DurableNodeStore::open(dyn_logs(logs), Arc::new(faults), StoreConfig::default())
            .await
            .unwrap();
    Arc::new(store)
}

type Snapshot = Vec<(String, Vec<(Vec<u8>, ChasmNode)>, Option<CurrentRun>)>;

/// The executions `keep` accepts: their nodes and their pointers.
async fn snapshot_where(
    store: &dyn ChasmNodeRepository,
    keep: impl Fn(&ExecutionKey) -> bool,
) -> Snapshot {
    let mut out = Vec::new();
    for (key, _) in store.scan_executions().await.unwrap() {
        if !keep(&key) {
            continue;
        }
        let nodes = store.load_execution(&key).await.unwrap();
        let pointer = store
            .current_run(&key.namespace_id, ARCHETYPE, &key.business_id)
            .await
            .unwrap();
        out.push((format!("{key:?}"), nodes, pointer));
    }
    out
}

async fn snapshot(store: &dyn ChasmNodeRepository) -> Snapshot {
    snapshot_where(store, |_| true).await
}

/// The records in the first `segments` segments of `log`, its claims skipped.
fn records_of(log: &MemoryLog, segments: usize) -> Vec<Record> {
    let mut decoder = FrameDecoder::default();
    let mut records = Vec::new();
    for (_, segment) in log.snapshot().into_iter().take(segments) {
        if decoder.pending() == 0 && Claim::parse(&segment).is_some() {
            continue;
        }
        records.extend(decoder.push(&segment).unwrap());
    }
    assert_eq!(decoder.pending(), 0);
    records
}

/// Memory rebuilt from `records`, straight through [`apply`], with no store in
/// between.
async fn memory_from(records: impl IntoIterator<Item = Record>) -> InMemoryChasmNodeStore {
    let memory = InMemoryChasmNodeStore::new();
    for record in records {
        assert_eq!(
            apply(&memory, record).await.unwrap(),
            NodePersistOutcome::Applied
        );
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
    #![proptest_config(ProptestConfig::with_cases(64))]

    // Crash safety: for generated workloads over one log or four, and every fault
    // point, kill, replay and finish the workload, and the state equals an
    // uninterrupted run's. On the way: nothing acknowledged is lost, and the
    // killed process's memory was never ahead of any log (for each log's
    // executions it equals that log, or that log without its last batch, while
    // the next batch appended).
    #[test]
    fn a_kill_anywhere_then_replay_reaches_the_uninterrupted_state(
        logs in prop_oneof![Just(1_usize), Just(4)],
        executions in 1_usize..6,
        steps in 3_u64..8,
        point in 0_usize..4,
        nth in 1_u64..4,
        seed in any::<u64>(),
    ) {
        runtime().block_on(async {
            let reference = open(&memory_logs(logs), FaultPlan::none()).await;
            run(&reference, executions, steps, seed).await;
            let expected = snapshot(reference.as_ref()).await;

            let killed_logs = memory_logs(logs);
            let point = FaultPoint::ALL[point];
            let killed = open(&killed_logs, FaultPlan::at(point, nth, FaultAction::Halt)).await;
            let acked = run(&killed, executions, steps, seed).await;

            if let Some(reason) = killed.stopped() {
                prop_assert_eq!(reason, StopReason::Halted(point));
                for (index, log) in killed_logs.iter().enumerate() {
                    let on_log =
                        |key: &ExecutionKey| log_for(&key.namespace_id, &key.business_id, logs) == index;
                    let in_log = log.snapshot().len();
                    let killed_memory = snapshot_where(killed.memory(), on_log).await;
                    let whole = snapshot(&memory_from(records_of(log, in_log)).await).await;
                    // Every record here fits one segment, so a batch is one segment.
                    let without_last = snapshot(
                        &memory_from(records_of(log, in_log.saturating_sub(1))).await,
                    ).await;
                    prop_assert!(
                        killed_memory == whole || killed_memory == without_last,
                        "log {} of {} is not at its end or one batch short of it", index, logs
                    );
                }

                let replayed = open(&killed_logs, FaultPlan::none()).await;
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

// Determinism: replaying the same logs twice gives identical state.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn replaying_the_logs_twice_gives_identical_state() {
    for count in [1, 4] {
        let logs = memory_logs(count);
        let store = open(&logs, FaultPlan::none()).await;
        run(&store, 8, 6, 42).await;
        let first = open(&logs, FaultPlan::none()).await;
        let second = open(&logs, FaultPlan::none()).await;
        assert_eq!(
            snapshot(first.as_ref()).await,
            snapshot(second.as_ref()).await
        );
        assert_eq!(
            snapshot(first.as_ref()).await,
            snapshot(store.as_ref()).await
        );
    }
}

// The logs touch disjoint executions, so applying their records in any
// interleaving, one log after another in either order or a record from each in
// turn, builds the memory the store holds.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_logs_replay_the_same_in_any_interleaving() {
    let logs = memory_logs(4);
    let store = open(&logs, FaultPlan::none()).await;
    run(&store, 32, 5, 11).await;
    let expected = snapshot(store.as_ref()).await;

    let per_log: Vec<Vec<Record>> = logs.iter().map(|log| records_of(log, usize::MAX)).collect();
    assert!(per_log.iter().all(|records| !records.is_empty()));
    let forward = per_log.concat();
    let backward: Vec<Record> = per_log.iter().rev().flatten().cloned().collect();
    let mut turns = Vec::new();
    let mut cursors: Vec<_> = per_log.iter().map(|records| records.iter()).collect();
    loop {
        let before = turns.len();
        for cursor in &mut cursors {
            turns.extend(cursor.next().cloned());
        }
        if turns.len() == before {
            break;
        }
    }
    for order in [forward, backward, turns] {
        assert_eq!(snapshot(&memory_from(order).await).await, expected);
    }
}

// Every record is in the log its workflow id picks, each log starts with its
// claim, and every append is a batch or a claim.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn each_record_goes_to_its_workflows_log() {
    let logs = memory_logs(4);
    let store = open(&logs, FaultPlan::none()).await;
    run(&store, 32, 3, 5).await;
    for (index, log) in logs.iter().enumerate() {
        let first = log.snapshot().into_iter().next().unwrap().1;
        let claim = Claim::parse(&first).unwrap();
        assert_eq!((claim.log as usize, claim.logs), (index, 4));
        let records = records_of(log, usize::MAX);
        assert!(!records.is_empty(), "log {index} holds no record");
        assert!(records.iter().all(|record| log_of(record, 4) == index));
    }
    let stats = store.stats();
    assert_eq!((stats.claims, stats.records), (4, 32 * 3));
    assert_eq!(stats.appends, stats.batches + stats.claims);
}

// Fence: of two processes on one log, the one whose append collides stops, and
// no segment is written twice.
#[tokio::test]
async fn a_second_process_on_the_log_stops_the_first() {
    let log = memory_logs(1);
    let first = open(&log, FaultPlan::none()).await;
    assert_eq!(drive(first.clone(), 0, 2, 1).await, (2, true));

    // The second replays the first's two segments and writes the third.
    let second = open(&log, FaultPlan::none()).await;
    assert_eq!(drive(second.clone(), 1, 1, 1).await, (1, true));

    // The first's next append collides with the second's segment, so it stops.
    assert_eq!(drive(first.clone(), 0, 3, 1).await, (2, false));
    assert_eq!(
        first.stopped(),
        Some(StopReason::Fenced { log: 0, segment: 3 })
    );

    // The second carries on; every segment was written once, in order.
    assert_eq!(drive(second.clone(), 0, 3, 1).await, (3, true));
    let numbers: Vec<u64> = log[0].snapshot().into_iter().map(|(n, _)| n).collect();
    assert_eq!(numbers, vec![1, 2, 3, 4]);
}

// A newcomer claims every log as it opens, so the process before it is fenced
// at its next append to any log and stops on all of them, while the newcomer
// carries on with every execution.
#[tokio::test]
async fn a_newcomer_fences_the_old_process_on_every_log() {
    let logs = memory_logs(4);
    let home = log_of_execution(0, 4);
    let other = (1..).find(|i| log_of_execution(*i, 4) != home).unwrap();
    let first = open(&logs, FaultPlan::none()).await;
    assert_eq!(drive(first.clone(), 0, 2, 1).await, (2, true));
    assert_eq!(drive(first.clone(), other, 2, 1).await, (2, true));

    let second = open(&logs, FaultPlan::none()).await;
    assert_eq!(drive(first.clone(), 0, 3, 1).await, (2, false));
    assert!(
        matches!(first.stopped(), Some(StopReason::Fenced { log, .. }) if log == home),
        "{:?}",
        first.stopped()
    );
    // Stopped on every log, not only the one that refused it.
    assert_eq!(drive(first.clone(), other, 3, 1).await, (2, false));

    assert_eq!(drive(second.clone(), 0, 3, 1).await, (3, true));
    assert_eq!(drive(second.clone(), other, 3, 1).await, (3, true));
    assert_eq!(second.stopped(), None);
}

/// A log on which, just before the first append it is asked for, another
/// process appends `ahead` at the same number.
#[derive(Debug)]
struct Overtaken {
    inner: Arc<MemoryLog>,
    ahead: Mutex<Option<Vec<u8>>>,
}

#[async_trait]
impl Log for Overtaken {
    async fn append(&self, first: u64, segments: &[Vec<u8>]) -> Result<(), AppendError> {
        let ahead = self.ahead.lock().unwrap().take();
        if let Some(ahead) = ahead {
            self.inner.append(first, &[ahead]).await.unwrap();
        }
        self.inner.append(first, segments).await
    }

    async fn read(&self, from: u64, limit: usize) -> anyhow::Result<Vec<(u64, Vec<u8>)>> {
        self.inner.read(from, limit).await
    }
}

// A claim refused because the process holding the log appended first reads
// what that process appended, as replay would, and claims after it.
#[tokio::test]
async fn a_claim_overtaken_by_the_old_process_reads_on_and_claims_after_it() {
    let logs = memory_logs(4);
    drop(open(&logs, FaultPlan::none()).await);

    let meanwhile = encode_frame(&Record::SetBackfillMarker {
        name: "written-meanwhile".into(),
    })
    .unwrap();
    let mut overtaken = dyn_logs(&logs);
    overtaken[0] = Arc::new(Overtaken {
        inner: logs[0].clone(),
        ahead: Mutex::new(Some(meanwhile)),
    });
    let (store, report) = DurableNodeStore::open(
        overtaken,
        Arc::new(FaultPlan::none()),
        StoreConfig::default(),
    )
    .await
    .unwrap();
    assert!(
        store
            .backfill_marker_set("written-meanwhile")
            .await
            .unwrap()
    );
    // Log 0: the first claim, the marker, this claim. The others: two claims.
    assert_eq!(report.next_segments, vec![4, 3, 3, 3]);
    let stats = store.stats();
    assert_eq!(
        (stats.claims, stats.append_errors, stats.resolution_reads),
        (4, 1, 1)
    );
    let last = logs[0].snapshot().pop().unwrap();
    assert_eq!(last.0, 3);
    assert!(Claim::parse(&last.1).is_some());
}

// A store keeps the number of logs it was created with. Opened with fewer,
// more, or in another order, or a one-log store's log opened as one of several,
// it refuses to start rather than send workflows to the wrong log, and writes
// nothing.
#[tokio::test]
async fn a_store_opened_with_another_layout_refuses_to_start() {
    async fn refusal(logs: &[Arc<MemoryLog>]) -> String {
        DurableNodeStore::open(
            dyn_logs(logs),
            Arc::new(FaultPlan::none()),
            StoreConfig::default(),
        )
        .await
        .unwrap_err()
        .to_string()
    }

    let logs = memory_logs(4);
    run(&open(&logs, FaultPlan::none()).await, 8, 2, 3).await;
    let lengths = |logs: &[Arc<MemoryLog>]| -> Vec<usize> {
        logs.iter().map(|log| log.snapshot().len()).collect()
    };
    let before = lengths(&logs);

    assert!(
        refusal(&logs[..2])
            .await
            .contains("created as one of 4 logs")
    );
    assert!(
        refusal(&logs[..1])
            .await
            .contains("created as one of 4 logs")
    );
    let more: Vec<_> = logs.iter().cloned().chain(memory_logs(4)).collect();
    assert!(refusal(&more).await.contains("created as one of 4 logs"));
    let mut swapped = logs.clone();
    swapped.swap(0, 1);
    assert!(refusal(&swapped).await.contains("different order"));
    assert_eq!(lengths(&logs), before);

    let single = memory_logs(1);
    run(&open(&single, FaultPlan::none()).await, 2, 2, 3).await;
    let grown: Vec<_> = single.iter().cloned().chain(memory_logs(3)).collect();
    assert!(
        refusal(&grown)
            .await
            .contains("a store of one log wrote it")
    );
}

// R5: an append whose response is lost is resolved by reading it back, and the
// record is acknowledged once, in one segment.
#[tokio::test]
async fn a_lost_response_is_resolved_by_reading() {
    let log = memory_logs(1);
    let store = open(&log, FaultPlan::none()).await;
    log[0].lose_next_response();
    assert_eq!(drive(store.clone(), 0, 1, 1).await, (1, true));
    let stats = store.stats();
    assert_eq!(
        (stats.appends, stats.append_errors, stats.resolution_reads),
        (1, 1, 1)
    );
    assert_eq!(log[0].snapshot().len(), 1);
}

// R5 for a claim: a claim whose response is lost is read back and found
// committed, so the open goes ahead with it.
#[tokio::test]
async fn a_claim_whose_response_is_lost_is_resolved_by_reading() {
    let logs = memory_logs(4);
    logs[2].lose_next_response();
    let store = open(&logs, FaultPlan::none()).await;
    let stats = store.stats();
    assert_eq!(
        (
            stats.claims,
            stats.appends,
            stats.append_errors,
            stats.resolution_reads
        ),
        (4, 4, 1, 1)
    );
    assert!(logs.iter().all(|log| log.snapshot().len() == 1));
}

// R5: an append that failed before committing is found absent and appended again.
#[tokio::test(start_paused = true)]
async fn a_failed_append_is_found_absent_and_retried() {
    let log = memory_logs(1);
    let store = open(&log, FaultPlan::none()).await;
    log[0].fail_next_append();
    assert_eq!(drive(store.clone(), 0, 1, 1).await, (1, true));
    let stats = store.stats();
    assert_eq!(
        (stats.appends, stats.append_errors, stats.resolution_reads),
        (2, 1, 1)
    );
    assert_eq!(log[0].snapshot().len(), 1);
}

// Claim 3: no store reads on the hot path and no store calls at all while idle,
// over one log or four.
#[tokio::test(start_paused = true)]
async fn the_hot_path_reads_nothing_and_an_idle_store_calls_nothing() {
    for count in [1, 4] {
        let logs = memory_logs(count);
        let calls = |logs: &[Arc<MemoryLog>]| -> (u64, u64) {
            logs.iter()
                .fold((0, 0), |(r, a), log| (r + log.reads(), a + log.appends()))
        };
        let store = open(&logs, FaultPlan::none()).await;
        let (reads_after_replay, _) = calls(&logs);
        run(&store, 4, 5, 9).await;
        let (reads, appends) = calls(&logs);
        assert_eq!(reads, reads_after_replay, "a hot-path write read a log");
        tokio::time::advance(Duration::from_secs(3600)).await;
        assert_eq!(calls(&logs), (reads, appends));
    }
}

// Batching: records that wait while an append is in flight share the next one,
// on each log.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_writes_share_batches() {
    for count in [1, 4] {
        let logs = memory_logs(count);
        let store = open(&logs, FaultPlan::none()).await;
        run(&store, 64, 4, 3).await;
        let stats = store.stats();
        assert_eq!(stats.records, 64 * 4);
        assert!(stats.batches <= stats.records);
        assert_eq!(stats.appends, stats.batches + stats.claims);
    }
}
