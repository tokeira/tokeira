//! Exercise the positional version boundary across all live and retained runs.

use proptest::prelude::*;
use tokeira_kernel::{ChildReleaseState, ChildStartSeed, HistoryEventKind, OperationKind};
use tokeira_types::BuildId;
use uuid::Uuid;

use super::{
    tests::{released_snapshot_8, sample_state},
    *,
};
use crate::{
    activity_dispatch_tests::pending_activity,
    codec::{
        child_tests::{child, deadline_start, external_event, reason_event, rows},
        encode_history_events, encode_workflow_state,
    },
};

fn run_at_close(count: usize) -> WorkflowState {
    let mut run = sample_state(RunKey(Uuid::nil()));
    run.namespace_id = NamespaceId(Uuid::from_u128(1));
    run.run_id = RunId(Uuid::from_u128(2));
    run.pending_workflow_task = None;
    run.status = ExecutionStatus::Completed;
    run.closed_children_for_describe = Some(rows(count));
    run
}

fn previous_snapshot_header(bytes: &[u8]) -> Result<(), SnapshotError> {
    let (found, _) = postcard::take_from_bytes::<u32>(bytes).map_err(SnapshotError::Decode)?;
    match found {
        8 | 9 => Ok(()),
        _ => Err(SnapshotError::VersionMismatch {
            found,
            supported: 9,
        }),
    }
}

#[tokio::test]
async fn child_snapshot_frozen_bytes() {
    let run = run_at_close(2);
    let store = InMemoryStore::default();
    store
        .inner
        .lock()
        .await
        .runs
        .insert(run.run_key, Box::new(run));
    let bytes = store.snapshot().await.unwrap();
    let hex = bytes
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect::<String>();
    assert_eq!(
        hex,
        concat!(
            "0a00000000000000000110000000000000000000000000000000001000000000000000000000",
            "000000000000100000000000000000000000000000000108776f726b666c6f77100000000000",
            "0000000000000000000002027766057175657565000000000201000000000100000100000000",
            "0000000000001400000100000000000000000000000000000000000000000000000000ce1fbe",
            "02160d1400000000000000000000000000010201780110000000000000000000000000000000",
            "2006747970652d300a0201780006747970652d310c0200000000000000000000000000000000",
            "0000000000d8a6ada20501011c01100000000000000000000000000000000009d8aeada20501",
            "030100",
        )
    );
}

fn assert_protected(bytes: &[u8]) {
    assert_eq!(bytes[0], 10);
    for input in [bytes, &bytes[..1]] {
        assert!(matches!(
            previous_snapshot_header(input),
            Err(SnapshotError::VersionMismatch {
                found: 10,
                supported: 9
            })
        ));
    }
    let trailer = snapshot_trailer(bytes);
    assert!(!trailer.is_empty());
    assert!(InMemoryStore::from_snapshot(&bytes[..bytes.len() - trailer.len()]).is_err());
    for version in [8, 9] {
        let mut changed = bytes.to_vec();
        changed[0] = version;
        assert!(InMemoryStore::from_snapshot(&changed).is_err());
    }
}

async fn check_restore(store: &InMemoryStore, expected: u8) -> InMemoryStore {
    let bytes = store.snapshot().await.unwrap();
    assert_eq!(bytes[0], expected);
    if expected == 10 {
        assert_protected(&bytes);
    }
    let restored = InMemoryStore::from_snapshot(&bytes).unwrap();
    assert_eq!(bytes, restored.snapshot().await.unwrap());
    restored
}

async fn check_snapshot_cases(
    count: usize,
    audit: bool,
    stamp: bool,
    successor: bool,
    inherited: bool,
    corrupt: usize,
) {
    let key = RunKey(Uuid::from_u128(99));
    let store = InMemoryStore::from_snapshot(&released_snapshot_8(key, successor)).unwrap();
    {
        let mut inner = store.inner.lock().await;
        if stamp {
            let events = if audit {
                &mut inner.transition_audit.get_mut(&key).unwrap()[0].history_events
            } else {
                inner.history.get_mut(&key).unwrap()
            };
            let HistoryEventKind::WorkflowTaskStarted {
                target_revision_number,
                ..
            } = &mut events[0].kind
            else {
                unreachable!()
            };
            *target_revision_number = 9;
        }
        let live = inner
            .runs
            .entry(key)
            .or_insert_with(|| Box::new(sample_state(key)));
        if inherited {
            live.inherited_build_id = Some(BuildId("b".into()));
        }
        live.children.insert(5, child(5, "x"));
    }
    let legacy = if inherited || stamp || successor {
        9
    } else {
        8
    };
    check_restore(&store, legacy).await;
    let mut closed = run_at_close(count);
    let closed_key = closed.run_key;
    store
        .inner
        .lock()
        .await
        .runs
        .insert(closed_key, Box::new(closed.clone()));
    let restored = check_restore(&store, 10).await;
    assert_eq!(*restored.inner.lock().await.runs[&closed_key], closed);
    {
        let mut inner = store.inner.lock().await;
        inner.runs.remove(&closed_key);
        inner
            .retained_runs
            .insert(closed_key, encode_workflow_state(&closed).unwrap());
        inner.bulk_writes.insert(
            closed_key,
            RunBulkWrite {
                run_key: closed_key,
                shard_id: ShardId(0),
                phase: BulkWritePhase::Purging,
            },
        );
    }
    check_restore(&store, 10).await;
    {
        let mut inner = store.inner.lock().await;
        let mut bytes =
            postcard::to_allocvec(&(SNAPSHOT_V9, SnapshotDocV9::capture(&inner))).unwrap();
        bytes.extend(snapshot_extension(&inner, SNAPSHOT_V9).unwrap());
        assert!(InMemoryStore::from_snapshot(&bytes).is_err());
        inner
            .retained_runs
            .get_mut(&closed_key)
            .unwrap()
            .truncate(5);
        let mut bytes = postcard::to_allocvec(&(10u32, SnapshotDocV10::capture(&inner))).unwrap();
        bytes.extend(snapshot_extension(&inner, 10).unwrap());
        assert!(InMemoryStore::from_snapshot(&bytes).is_err());
        inner.retained_runs.clear();
        inner.bulk_writes.clear();
        closed.closed_children_for_describe = Some(rows(2));
        match corrupt {
            0 => closed.status = ExecutionStatus::Running,
            1 => {
                closed.children.insert(7, child(7, "x"));
            }
            2 => closed
                .closed_children_for_describe
                .as_mut()
                .unwrap()
                .reverse(),
            _ => closed.closed_children_for_describe.as_mut().unwrap()[0].initiated_event_id = 0,
        }
        let trailer = snapshot_extension(&inner, 10).unwrap();
        inner.runs.insert(closed_key, Box::new(closed));
        let mut bytes = postcard::to_allocvec(&(10u32, SnapshotDocV10::capture(&inner))).unwrap();
        bytes.extend(trailer);
        assert!(InMemoryStore::from_snapshot(&bytes).is_err());
    }
    assert!(store.snapshot().await.is_err());
}

async fn check_restored_operations(started: bool, buffered: bool, reverse: bool, seed: u64) {
    let store = InMemoryStore::default();
    let mut run = sample_state(RunKey::new());
    let key = run.run_key;
    let first = RunId(Uuid::from_u128(u128::from(seed) + 1));
    let mut pending = child(5, "x");
    let metadata = run.outbound.as_mut().unwrap();
    metadata.child_seeds.insert(
        5,
        ChildStartSeed {
            child_run_id: first,
            request_id: RequestId("start-5".into()),
            prepared_at: run.started_at,
            parent_namespace_name: None,
            root_workflow_id: None,
            root_run_id: None,
            effective_priority: None,
            versioning_info: None,
        },
    );
    if started {
        pending.child_run_id = Some(first);
        pending.started_event_id = Some(if buffered {
            tokeira_kernel::BUFFERED_EVENT_ID
        } else {
            8
        });
        metadata.child_releases.insert(
            5,
            ChildReleaseState {
                namespace_id: pending.namespace_id,
                workflow_id: pending.child_workflow_id.clone(),
                initiating_event: 5,
                child_run_id: first,
                parent_started_event_id: (!buffered).then_some(8),
                parent_close_policy: pending.parent_close_policy,
            },
        );
        if buffered {
            run.buffered_events.push(tokeira_kernel::BufferedEvent {
                admitted_at: run.started_at,
                principal: None,
                kind: HistoryEventKind::ChildWorkflowExecutionStarted {
                    child_workflow_id: pending.child_workflow_id.clone(),
                    child_run_id: first,
                    initiated_event_id: 5,
                    workflow_type: pending.workflow_type.clone(),
                    namespace_id: Some(pending.namespace_id),
                    namespace: None,
                    header: None,
                },
            });
        }
    }
    let mut entries = [(5, pending), (6, child(6, "x"))];
    if reverse {
        entries.reverse();
    }
    run.children.extend(entries);
    store
        .inner
        .lock()
        .await
        .runs
        .insert(key, Box::new(run.clone()));
    {
        let inner = store.inner.lock().await;
        let mut v8 = postcard::to_allocvec(&(8u32, SnapshotDocV8Write::capture(&inner))).unwrap();
        v8.extend(snapshot_extension(&inner, 8).unwrap());
        let mut v9 = postcard::to_allocvec(&(9u32, SnapshotDocV9::capture(&inner))).unwrap();
        v9.extend(snapshot_extension(&inner, 9).unwrap());
        for bytes in [v8, v9] {
            assert!(matches!(
                InMemoryStore::from_snapshot(&bytes),
                Err(SnapshotError::Extension(_))
            ));
        }
    }
    let restored = check_restore(&store, 10).await;
    let inner = restored.inner.lock().await;
    assert_eq!(*inner.runs[&key], run);
    let home = tokeira_types::execution_home_bundle(
        run.namespace_id.0.as_bytes(),
        run.workflow_id.0.as_bytes(),
        InMemoryStore::effective_shard_count(&inner),
    );
    let expected = crate::derive_operations(&run, home).unwrap();
    assert_eq!(inner.outbound_operations.len(), 2);
    for row in expected {
        let id = row.incarnation.key;
        assert_eq!(inner.outbound_operations[&id], row);
        assert_eq!(
            id.kind,
            if started && id.initiating_event == 5 {
                OperationKind::ChildRelease
            } else {
                OperationKind::ChildStart
            }
        );
    }
    drop(inner);
    run.children.remove(&6);
    store.inner.lock().await.runs.insert(key, Box::new(run));
    check_restore(&store, 8).await;
    let inner = store.inner.lock().await;
    let mut unnecessary = postcard::to_allocvec(&(10u32, SnapshotDocV10::capture(&inner))).unwrap();
    unnecessary.extend(snapshot_extension(&inner, 10).unwrap());
    assert!(matches!(
        InMemoryStore::from_snapshot(&unnecessary),
        Err(SnapshotError::Extension(_))
    ));
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(100))]
    // Feature: v132-child-workflow-ids, Property 4
    // The most demanding live or retained run controls both snapshot history layouts.
    #[test]
    fn child_snapshot_selects_the_least_version(
        count in 0usize..6, audit in any::<bool>(), stamp in any::<bool>(), successor in any::<bool>(),
        inherited in any::<bool>(), corrupt in 0usize..4,
    ) {
        tokio::runtime::Builder::new_current_thread().build().unwrap()
            .block_on(check_snapshot_cases(count, audit, stamp, successor, inherited, corrupt));
    }

    // Feature: v132-child-workflow-ids, Property 2
    // Restoring identical private seeds and release proofs reconstructs the same work per initiation.
    #[test]
    fn child_work_survives_restore(
        started in any::<bool>(), buffered in any::<bool>(), reverse in any::<bool>(), seed in any::<u64>(),
    ) {
        tokio::runtime::Builder::new_current_thread().build().unwrap()
            .block_on(check_restored_operations(started, buffered, reverse, seed));
    }
}

#[tokio::test]
async fn external_history_in_either_copy_selects_snapshot_nine() {
    let key = RunKey(Uuid::nil());
    for audit in [false, true] {
        for signal in [false, true] {
            for flag in [false, true] {
                let store = InMemoryStore::from_snapshot(&released_snapshot_8(key, false)).unwrap();
                let mut inner = store.inner.lock().await;
                let events = if audit {
                    &mut inner.transition_audit.get_mut(&key).unwrap()[0].history_events
                } else {
                    inner.history.get_mut(&key).unwrap()
                };
                events[0] = external_event(signal, flag);
                drop(inner);
                let restored = check_restore(&store, if flag { 9 } else { 8 }).await;
                let image = restored.inner.lock().await;
                let events = if audit {
                    &image.transition_audit[&key][0].history_events
                } else {
                    &image.history[&key]
                };
                assert_eq!(events[0], external_event(signal, flag));
            }
        }
    }
}

// A recorded deadline needs version 9 and repeated child IDs need version 10.
// With both, the higher version carries the same history layout as storage.
#[tokio::test]
async fn deadlines_and_repeated_children_share_one_snapshot() {
    let key = RunKey(Uuid::nil());
    for repeated in [false, true] {
        for audit in [false, true] {
            for external in [false, true] {
                let mut events = vec![deadline_start()];
                if external {
                    events.extend([
                        external_event(true, true),
                        external_event(false, true),
                        reason_event(false),
                    ]);
                }
                let mut run = sample_state(key);
                for (id, schedule, expiration) in [("a", 3, Some(run.started_at)), ("b", 4, None)] {
                    let mut activity = pending_activity(id, schedule);
                    activity.kept_retry_expiration = Some(expiration);
                    run.activities.insert(id.into(), activity);
                }
                run.children.insert(5, child(5, "x"));
                if repeated {
                    run.children.insert(6, child(6, "x"));
                }
                let store = InMemoryStore::from_snapshot(&released_snapshot_8(key, false)).unwrap();
                let mut inner = store.inner.lock().await;
                if audit {
                    inner.transition_audit.get_mut(&key).unwrap()[0].history_events =
                        events.clone();
                } else {
                    inner.history.insert(key, events.clone());
                }
                inner.runs.insert(key, Box::new(run.clone()));
                drop(inner);
                let bytes = store.snapshot().await.unwrap();
                let batch = encode_history_events(&events).unwrap();
                let (_, layout) = postcard::take_from_bytes::<u32>(&batch).unwrap();
                assert!(bytes.windows(layout.len()).any(|bytes| bytes == layout));
                let restored = check_restore(&store, if repeated { 10 } else { 9 }).await;
                let image = restored.inner.lock().await;
                let restored_events = if audit {
                    &image.transition_audit[&key][0].history_events
                } else {
                    &image.history[&key]
                };
                assert_eq!(restored_events, &events);
                assert_eq!(*image.runs[&key], run);
            }
        }
    }
}

#[tokio::test]
async fn child_only_snapshot_has_frozen_bytes() {
    let key = RunKey(Uuid::nil());
    let store = InMemoryStore::from_snapshot(&released_snapshot_8(key, false)).unwrap();
    let events = vec![external_event(true, true), external_event(false, true)];
    let mut inner = store.inner.lock().await;
    inner.history.insert(key, events.clone());
    inner.transition_audit.get_mut(&key).unwrap()[0].history_events = events;
    drop(inner);
    let bytes = store.snapshot().await.unwrap();
    assert_eq!(
        bytes
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>(),
        concat!(
            "0900000000000000000000000000000000011000000000000000000000000000000000020ae4",
            "1e01000000000000004708100000000000000000000000000000000000017800017300000163",
            "00000ce41e010000000000000048081000000000000000000000000000000000000178000163",
            "0000000001100000000000000000000000000000000001100000000000000000000000000000",
            "000001020ae41e01000000000000004708100000000000000000000000000000000000017800",
            "01730000016300000ce41e010000000000000048081000000000000000000000000000000000",
            "000178000163000000000000000000000000000001d8a6ada20500"
        )
    );
}

#[tokio::test]
async fn external_cancel_reason_selects_snapshot_nine() {
    let key = RunKey(Uuid::nil());
    let mut layouts = Vec::new();
    for audit in [false, true] {
        let store = InMemoryStore::from_snapshot(&released_snapshot_8(key, false)).unwrap();
        let mut inner = store.inner.lock().await;
        if audit {
            inner.transition_audit.get_mut(&key).unwrap()[0].history_events[0] =
                reason_event(false);
        } else {
            inner.history.get_mut(&key).unwrap()[0] = reason_event(false);
        }
        drop(inner);
        let bytes = store.snapshot().await.unwrap();
        layouts.push(bytes.iter().map(|b| format!("{b:02x}")).collect::<String>());
        let restored = check_restore(&store, 9).await;
        let image = restored.inner.lock().await;
        let events = if audit {
            &image.transition_audit[&key][0].history_events
        } else {
            &image.history[&key]
        };
        assert_eq!(events[0], reason_event(false));
    }
    assert_eq!(
        layouts,
        [
            concat!(
                "0900000000000000000000000000000000011000000000000000000000000000000000020ce4",
                "1e01000000000000004908100000000000000000000000000000000000017800016300087374",
                "6f7020e29c93000004e41e010000000000000029026f700e01650173016e0000000000011000",
                "000000000000000000000000000000011000000000000000000000000000000000010202e41e",
                "0100000000000000080102010000000000010100000000000004e41e01000000000000002902",
                "6f700e01650173016e00000000000000000000000000000001d8a6ada20500",
            ),
            concat!(
                "09000000000000000000000000000000000110000000000000000000000000000000000202e4",
                "1e0100000000000000080102010000000000010100000000000004e41e010000000000000029",
                "026f700e01650173016e00000000000110000000000000000000000000000000000110000000",
                "0000000000000000000000000001020ce41e0100000000000000490810000000000000000000",
                "00000000000000000178000163000873746f7020e29c93000004e41e01000000000000002902",
                "6f700e01650173016e00000000000000000000000000000001d8a6ada20500",
            ),
        ]
    );
}
