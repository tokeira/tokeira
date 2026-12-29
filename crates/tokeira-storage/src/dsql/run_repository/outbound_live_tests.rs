//! Disposable-cluster recovery checks through real DSQL transactions. The full
//! generated case counts run in memory; these exercise required envelopes,
//! interrupted staging, live fences and physical retention on DSQL itself.

use super::{bulk_write_tests::Fixture, *};
use crate::{
    DefinitiveOutcome, DeliveryGuard, ExecutionHomeFence, IntentKey, IntentKind, IntentRetirement,
    PublicationResult, RecoveryError, RunPreparation, ScanBound,
    bulk_write_tests::{Backend, OwnedRows},
    dsql::{schema_state_for_tests::fixture_statement, value_parts},
    memory::projection_accumulator_tests::{applied, fresh_transition},
};
use sqlx::PgPool;
use tokeira_kernel::{
    BasicKernel, Command, CurrentRunSeen, HistoryEventKind, Kernel, OperationKind,
    PendingExternalSignal, TerminateRequest,
};
use tokeira_types::{Payload, Payloads, RequestContext};

fn close(state: &WorkflowState) -> Transition {
    BasicKernel
        .apply(
            LoadedRun::Existing(state.clone()),
            Command::Terminate(TerminateRequest {
                first_execution_run_id: None,
                reason: "live fixture".into(),
                details: None,
                identity: "live-test".into(),
                links: Vec::new(),
                request: RequestContext::unattributed(state.started_at),
                now: state.started_at,
            }),
        )
        .expect("live fixture terminates an open run")
}

async fn delete_and_purge(repo: &dyn RunRepository, state: &WorkflowState) -> Result<()> {
    repo.delete_run_for_bundle(
        state.run_key,
        ShardId(0),
        DeleteRunRequest {
            expected_seq: state.transition_seq,
            deleted_at: state.started_at,
        },
        WriteFence::Unfenced,
    )
    .await?;
    repo.purge_run(state.run_key).await?;
    assert_eq!(repo.load_run(state.run_key).await?, LoadedRun::Absent);
    Ok(())
}

async fn insert_intent(pool: &PgPool, home: Uuid, key: IntentKey) -> Result<()> {
    fixture_statement(pool, async |db| {
        sqlx::query(
            "INSERT INTO run_intent (source_run_key, intent_id, source_home, close_seq, \
             kind, created_at, payload, payload_parts) \
             VALUES ($1, $2, $3, 1, $4, now(), $5, 1)",
        )
        .bind(key.source_run.0)
        .bind(key.storage_id())
        .bind(home)
        .bind(key.kind as i16)
        .bind(&[] as &[u8])
        .execute(db)
        .await
    })
    .await?;
    Ok(())
}

async fn delete_intents(pool: &PgPool, home: Uuid, first_run: RunKey) -> Result<()> {
    fixture_statement(pool, async |db| {
        sqlx::query("DELETE FROM run_intent WHERE source_home = $1 AND source_run_key >= $2")
            .bind(home)
            .bind(first_run.0)
            .execute(db)
            .await
    })
    .await?;
    Ok(())
}

/// The scripted server of `look_statement_tests` knows no indexes, and its snapshots are a
/// model. On DSQL, the same looks cost the same, and rows that are written between the two
/// statements of one are found.
///
/// The look's thread stands still while another one writes, so the runtime needs a thread
/// of its own for the connections.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires an ephemeral DSQL cluster selected by TOKEIRA_DSQL_TEST_DATABASE_URL"]
async fn outbound_live_looks_are_one_statement_and_miss_nothing() -> Result<()> {
    /// A shard that no other live test uses.
    const HOME: ShardId = ShardId(700_003);
    let fixture = Fixture::connect().await?;
    let fixture = fixture.context("TOKEIRA_DSQL_TEST_DATABASE_URL selects no cluster")?;
    let repo = fixture.store.run_repository();
    let home = DsqlRunRepository::shard_id_to_uuid(HOME);
    let clear = async || delete_intents(&fixture.pool, home, RunKey(Uuid::nil())).await;
    clear().await?;
    for (look, round_trips) in look_statement_tests::empty_looks(repo, HOME).await {
        assert_eq!(round_trips, look_statement_tests::one_statement(), "{look}");
    }

    let mut runs = [(); 4].map(|()| RunKey::new());
    runs.sort();
    let keys = runs.map(|source_run| IntentKey {
        source_run,
        close_seq: TransitionSeq(1),
        kind: IntentKind::ParentClose,
        ordinal: 0,
    });
    insert_intent(&fixture.pool, home, keys[0]).await?;
    insert_intent(&fixture.pool, home, keys[2]).await?;
    let (pool, runtime) = (fixture.pool.clone(), tokio::runtime::Handle::current());
    let change = move || {
        let writer = std::thread::spawn(move || {
            runtime.block_on(async {
                delete_intents(&pool, home, keys[2].source_run).await?;
                insert_intent(&pool, home, keys[1]).await?;
                insert_intent(&pool, home, keys[3]).await
            })
        });
        writer.join().unwrap().unwrap();
    };
    look_statement_tests::a_held_look_reads_what_is_there_by_its_page(repo, HOME, keys, change)
        .await;
    clear().await?;
    fixture.store.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn outbound_live_original_fences_and_retained_destination_proof() -> Result<()> {
    let Some(fixture) = Fixture::connect().await? else {
        return Ok(());
    };
    let repo = fixture.store.run_repository();
    for (source_epoch, target_epoch) in [(1, 2), (2, 1), (2, 2)] {
        let mut initial = fresh_transition(RunKey::new());
        let target_id = WorkflowId(format!("target-{}", initial.next_state.run_key.0));
        let initiation = initial.next_state.last_event_id + 1;
        initial.next_state.pending_external_signals.insert(
            initiation,
            PendingExternalSignal {
                initiated_event_id: initiation,
                target_namespace_id: initial.next_state.namespace_id,
                target_namespace: None,
                target_workflow_id: target_id.clone(),
                target_run_id: None,
                signal_name: "signal".into(),
            },
        );
        initial.history_events.push(HistoryEvent {
            event_group_markers: Vec::new(),
            user_metadata: None,
            event_id: initiation,
            happened_at: initial.next_state.started_at,
            kind: HistoryEventKind::SignalExternalWorkflowExecutionInitiated {
                workflow_task_completed_event_id: 0,
                namespace_id: initial.next_state.namespace_id,
                namespace: None,
                target_workflow_id: target_id.clone(),
                target_run_id: None,
                signal_name: "signal".into(),
                input: Payloads::default(),
                header: None,
                control: String::new(),
            },
        });
        initial.event_principals.push(None);
        initial.next_state.last_event_id = initiation;
        let source = applied(
            repo.commit_transition(initial.next_state.run_key, initial, WriteFence::Unfenced)
                .await?,
        );
        let row = crate::derive_operations(&source, ShardId(0))?.remove(0);
        assert_eq!(row.incarnation.key.kind, OperationKind::ExternalSignal);
        let mut target = fresh_transition(RunKey::new());
        target.next_state.namespace_id = source.namespace_id;
        target.next_state.workflow_id = target_id;
        let target = applied(
            repo.commit_transition(target.next_state.run_key, target, WriteFence::Unfenced)
                .await?,
        );
        sqlx::query("INSERT INTO shard_lease (shard_id,owner,epoch,lease_expiry,node_endpoint) VALUES ($1,'outbound-live',2,now()+interval '1 hour','http://localhost') ON CONFLICT (shard_id) DO UPDATE SET owner=EXCLUDED.owner,epoch=EXCLUDED.epoch,lease_expiry=EXCLUDED.lease_expiry")
            .bind(DsqlRunRepository::shard_id_to_uuid(ShardId(0))).execute(&fixture.pool).await?;
        let fence = |epoch| {
            WriteFence::Lease(ExecutionHomeFence {
                home: ShardId(0),
                owner: "outbound-live".into(),
                epoch: ShardEpoch(epoch),
            })
        };
        let request_id = RequestId(format!("signal-{}", source.run_key.0));
        let mut request = RequestContext::unattributed(target.started_at);
        request.request_id = request_id.clone();
        let signal = BasicKernel.apply(
            LoadedRun::Existing(target.clone()),
            Command::Signal(tokeira_kernel::SignalRequest {
                signal_name: "signal".into(),
                input: Payloads(vec![Payload::new(vec![9; 1100 * 1024])]),
                header: None,
                links: Vec::new(),
                request,
                now: target.started_at,
            }),
        )?;
        let guard = DeliveryGuard::Operation {
            incarnation: row.incarnation,
        };
        let before = repo.read_history(target.run_key, 0, 100).await?;
        let delivered = repo
            .commit_outbound_transition(
                target.run_key,
                signal,
                guard,
                fence(source_epoch),
                fence(target_epoch),
            )
            .await;
        if source_epoch == 1 || target_epoch == 1 {
            assert!(
                delivered
                    .unwrap_err()
                    .downcast_ref::<LeaseFenceLost>()
                    .is_some()
            );
            assert_eq!(
                repo.load_run(target.run_key).await?,
                LoadedRun::Existing(target.clone())
            );
            assert_eq!(repo.read_history(target.run_key, 0, 100).await?, before);
            applied(
                repo.commit_transition(source.run_key, close(&source), WriteFence::Unfenced)
                    .await?,
            );
        } else {
            let target = applied(delivered?);
            let target = applied(
                repo.commit_transition(target.run_key, close(&target), WriteFence::Unfenced)
                    .await?,
            );
            delete_and_purge(repo, &target).await?;
            let execution = ExecutionRef {
                namespace_id: target.namespace_id,
                workflow_id: target.workflow_id.clone(),
                run_id: Some(target.run_id),
            };
            assert_eq!(
                repo.lookup_request_dedupe(&execution, &request_id)
                    .await?
                    .unwrap()
                    .outbound_origin
                    .unwrap()
                    .incarnation,
                row.incarnation
            );
            let source = applied(
                repo.commit_transition(source.run_key, close(&source), WriteFence::Unfenced)
                    .await?,
            );
            repo.purge_run(target.run_key).await?;
            assert!(
                repo.lookup_request_dedupe(&execution, &request_id)
                    .await?
                    .is_none()
            );
            assert_eq!(
                repo.load_outbound_source(target.run_key).await?,
                LoadedRun::Absent
            );
            let error = repo
                .commit_outbound_transition(
                    target.run_key,
                    fresh_transition(target.run_key),
                    guard,
                    WriteFence::Unfenced,
                    WriteFence::Unfenced,
                )
                .await
                .unwrap_err();
            assert!(matches!(
                error.downcast_ref::<RecoveryError>(),
                Some(RecoveryError::Obsolete)
            ));
            assert!(!source.is_open());
        }
    }
    sqlx::query("DELETE FROM shard_lease WHERE shard_id=$1 AND owner='outbound-live'")
        .bind(DsqlRunRepository::shard_id_to_uuid(ShardId(0)))
        .execute(&fixture.pool)
        .await?;
    fixture.store.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn outbound_live_future_child_result_retains_deleted_parent() -> Result<()> {
    let Some(fixture) = Fixture::connect().await? else {
        return Ok(());
    };
    let repo = fixture.store.run_repository();
    let initial = fresh_transition(RunKey::new());
    let parent = applied(
        repo.commit_transition(initial.next_state.run_key, initial, WriteFence::Unfenced)
            .await?,
    );
    let mut child = fresh_transition(RunKey::new());
    child.next_state.parent_run_key = Some(parent.run_key);
    child.next_state.parent_namespace_id = Some(parent.namespace_id);
    child.next_state.parent_workflow_id = Some(parent.workflow_id.clone());
    child.next_state.parent_run_id = Some(parent.run_id);
    child.next_state.parent_initiated_event_id = 4;
    let child = applied(
        repo.commit_transition(child.next_state.run_key, child, WriteFence::Unfenced)
            .await?,
    );
    let parent = applied(
        repo.commit_transition(parent.run_key, close(&parent), WriteFence::Unfenced)
            .await?,
    );
    delete_and_purge(repo, &parent).await?;
    assert_eq!(
        repo.load_outbound_source(parent.run_key).await?,
        LoadedRun::Existing(parent.clone())
    );
    let child = applied(
        repo.commit_transition(child.run_key, close(&child), WriteFence::Unfenced)
            .await?,
    );
    repo.purge_run(parent.run_key).await?;
    assert_eq!(
        repo.load_outbound_source(parent.run_key).await?,
        LoadedRun::Existing(parent.clone())
    );
    let key = repo
        .read_intent_page(ShardId(0), ScanBound::Capture, None, 100)
        .await?
        .rows
        .into_iter()
        .find(|row| row.key.source_run == child.run_key && row.key.kind == IntentKind::ChildResult)
        .unwrap()
        .key;
    assert!(
        repo.retire_intent(
            IntentRetirement {
                key,
                outcome: DefinitiveOutcome::Absent
            },
            WriteFence::Unfenced
        )
        .await?
    );
    repo.purge_run(parent.run_key).await?;
    assert_eq!(
        repo.load_outbound_source(parent.run_key).await?,
        LoadedRun::Absent
    );
    fixture.store.shutdown().await?;
    Ok(())
}

// Feature: outbound-dispatch-recovery, Property 19: Retention cannot erase outstanding proof.
#[tokio::test]
async fn outbound_live_owed_release_survives_parent_deletion() -> Result<()> {
    let Some(fixture) = Fixture::connect().await? else {
        return Ok(());
    };
    let repo = fixture.store.run_repository();
    let mut initial = fresh_transition(RunKey::new());
    let release = tokeira_kernel::ChildReleaseState {
        namespace_id: initial.next_state.namespace_id,
        workflow_id: WorkflowId(format!("owed-child-{}", initial.next_state.run_key.0)),
        initiating_event: 4,
        child_run_id: RunId::new(),
        parent_started_event_id: Some(5),
        parent_close_policy: tokeira_kernel::ParentClosePolicy::Abandon,
    };
    initial
        .next_state
        .outbound
        .as_mut()
        .unwrap()
        .child_releases
        .insert(release.initiating_event, release.clone());
    let parent = applied(
        repo.commit_transition(initial.next_state.run_key, initial, WriteFence::Unfenced)
            .await?,
    );
    let parent = applied(
        repo.commit_transition(parent.run_key, close(&parent), WriteFence::Unfenced)
            .await?,
    );
    let intents: Vec<_> = repo
        .read_intent_page(ShardId(0), ScanBound::Capture, None, 100)
        .await?
        .rows
        .into_iter()
        .filter(|row| row.key.source_run == parent.run_key)
        .collect();
    assert_eq!(intents.len(), 1);
    let key = intents[0].key;
    assert_eq!(key.kind, IntentKind::ChildRelease);
    assert_eq!(
        repo.load_intent(key).await?.unwrap().payload,
        crate::IntentPayload::ChildRelease { release }
    );
    assert!(
        repo.read_operation_page(
            ShardId(0),
            OperationKind::ChildRelease,
            ScanBound::Capture,
            None,
            100
        )
        .await?
        .rows
        .iter()
        .all(|row| row.incarnation.key.source_run != parent.run_key)
    );
    delete_and_purge(repo, &parent).await?;
    assert_eq!(
        repo.load_outbound_source(parent.run_key).await?,
        LoadedRun::Existing(parent.clone())
    );
    assert!(
        repo.read_intent_page(ShardId(0), ScanBound::Capture, None, 100)
            .await?
            .rows
            .iter()
            .any(|row| row.key == key)
    );
    assert!(
        repo.retire_intent(
            IntentRetirement {
                key,
                outcome: DefinitiveOutcome::Absent,
            },
            WriteFence::Unfenced
        )
        .await?
    );
    repo.purge_run(parent.run_key).await?;
    assert_eq!(
        repo.load_outbound_source(parent.run_key).await?,
        LoadedRun::Absent
    );
    fixture.store.shutdown().await?;
    Ok(())
}

/// Returns the seek node so callers can also check whether it ran.
pub(super) fn assert_lookup_seek<'a>(plan: &'a [String], table: &str, condition: &str) -> &'a str {
    let index = format!("{table}_pkey");
    // A filter on a scan can mention the same key as a seek. Require the
    // condition on the primary index node itself, before its next child.
    let Some((_, probe)) = plan.iter().enumerate().find(|(i, line)| {
        line.contains(&index)
            && plan[i + 1..]
                .iter()
                .take_while(|detail| !detail.contains("->"))
                .any(|detail| detail.contains("Index Cond:") && detail.contains(condition))
    }) else {
        panic!("expected {index} seek on {condition}: {plan:#?}");
    };
    assert!(
        !plan.iter().any(|line| line.contains(table)
            && (line.contains("Full Scan") || line.contains("Seq Scan"))),
        "unexpected table scan of {table}: {plan:#?}"
    );
    probe
}

#[tokio::test]
async fn outbound_live_successor_reservation_and_interrupted_publication() -> Result<()> {
    let Some(fixture) = Fixture::connect().await? else {
        return Ok(());
    };
    let repo = fixture.store.run_repository();
    let mut initial = crate::atomic_successors_test_support::start();
    initial.next_state.run_key = RunKey::derive(
        initial.next_state.namespace_id,
        &initial.next_state.workflow_id,
        initial.next_state.run_id,
    );
    let source = applied(
        repo.commit_transition(initial.next_state.run_key, initial, WriteFence::Unfenced)
            .await?,
    );
    let (closing, mut successor) = crate::atomic_successors_test_support::pair(
        &source,
        0,
        Payloads::default(),
        Default::default(),
        None,
    );
    successor.next_state.run_key = RunKey::derive(
        source.namespace_id,
        &source.workflow_id,
        successor.next_state.run_id,
    );
    let request =
        crate::memory::successor_tests::start_request(&successor.next_state, &source, 1100 * 1024);
    let successor = BasicKernel.apply(LoadedRun::Absent, Command::Start(request.clone()))?;
    let closed = applied(
        repo.commit_successor_fallback(
            source.run_key,
            closing,
            Box::new(request.clone()),
            WriteFence::Unfenced,
        )
        .await?,
    );
    let key = repo
        .read_intent_page(ShardId(0), ScanBound::Capture, None, 100)
        .await?
        .rows
        .into_iter()
        .find(|row| row.key.source_run == source.run_key && row.key.kind == IntentKind::Successor)
        .unwrap()
        .key;
    assert!(
        repo.retire_intent(
            IntentRetirement {
                key,
                outcome: DefinitiveOutcome::Absent
            },
            WriteFence::Unfenced
        )
        .await
        .is_err()
    );
    let mut competing = request.clone();
    competing.run_id = RunId::new();
    competing.run_key = RunKey::derive(
        competing.namespace_id,
        &competing.workflow_id,
        competing.run_id,
    );
    // Whatever its caller saw, a start waits for the reserved successor.
    for seen in [
        None,
        Some(CurrentRunSeen::Absent),
        Some(CurrentRunSeen::Run(source.run_key)),
    ] {
        let mut transition =
            BasicKernel.apply(LoadedRun::Absent, Command::Start(competing.clone()))?;
        transition.current_run_seen = seen;
        let error = repo
            .commit_transition(competing.run_key, transition, WriteFence::Unfenced)
            .await
            .unwrap_err();
        assert!(matches!(
            error.downcast_ref::<RecoveryError>(),
            Some(RecoveryError::SuccessorReserved { .. })
        ));
    }
    let manifest = RunPreparation {
        request_key: key.storage_id(),
        expected_current: Some(source.run_key),
        participants: Vec::new(),
        new_run: Box::new(successor),
        successor_intent: Some(key),
    };
    let token = repo
        .prepare_run_publication(Box::new(manifest.clone()), WriteFence::Unfenced)
        .await?;
    assert_eq!(
        repo.find_latest_run(source.namespace_id, &source.workflow_id)
            .await?,
        Some(source.run_key)
    );
    for id in [None, Some(request.run_id)] {
        assert_eq!(
            repo.lookup_run(source.namespace_id, &source.workflow_id, id)
                .await?,
            Some(RunLookup {
                published: source.run_key,
                reserved: Some(request.run_key)
            })
        );
    }
    assert_eq!(
        repo.lookup_run(
            source.namespace_id,
            &source.workflow_id,
            Some(source.run_id)
        )
        .await?,
        Some(RunLookup {
            published: source.run_key,
            reserved: None
        })
    );
    assert_eq!(
        repo.lookup_run(
            source.namespace_id,
            &source.workflow_id,
            Some(competing.run_id)
        )
        .await?,
        None
    );
    for (sql, table, condition, reservation) in [
        (
            load::LOOKUP_CURRENT_RUN,
            "current_execution",
            "c.key = $1",
            "r.key = $1",
        ),
        (
            load::LOOKUP_NAMED_RUN,
            "workflow_hot",
            "workflow_hot.run_key = $1",
            "successor_reservation.key = $2",
        ),
    ] {
        let plan = crate::dsql::query_plan_for_tests::generic_plan(
            &mut *fixture.pool.acquire().await?,
            sql,
        )
        .await?;
        assert_lookup_seek(&plan, table, condition);
        assert_lookup_seek(&plan, "successor_reservation", reservation);
    }
    let workflow_key =
        DsqlRunRepository::current_execution_key(source.namespace_id, &source.workflow_id);
    for (run, published) in [(source.run_key, true), (request.run_key, false)] {
        let mut explain = sqlx::QueryBuilder::<sqlx::Postgres>::new("EXPLAIN (ANALYZE, VERBOSE) ");
        explain.push(load::LOOKUP_NAMED_RUN);
        let plan = explain
            .build_query_scalar::<String>()
            .bind(run.0)
            .bind(workflow_key)
            .fetch_all(&fixture.pool)
            .await?;
        assert_lookup_seek(&plan, "workflow_hot", "workflow_hot.run_key = ");
        let probe = assert_lookup_seek(
            &plan,
            "successor_reservation",
            "successor_reservation.key = ",
        );
        if published {
            assert!(
                probe.contains("(never executed)"),
                "a published run must skip the reservation probe: {plan:#?}"
            );
        } else {
            // The unpublished successor has one matching reservation. Ignore the
            // estimate and accept both DSQL's "actual rows=1" and PostgreSQL's
            // "actual time=... rows=1" on the scan itself.
            assert!(
                probe.split_once("actual ").is_some_and(|(_, stats)| {
                    stats.split_whitespace().any(|field| field == "rows=1")
                }),
                "the reservation probe must return the successor's row: {plan:#?}"
            );
        }
    }
    assert_eq!(repo.load_run(request.run_key).await?, LoadedRun::Absent);
    assert_eq!(
        repo.load_run(source.run_key).await?,
        LoadedRun::Existing(closed)
    );
    // Staging wrote the new run's history; the reads hide it until publication.
    let staged: i64 = sqlx::query_scalar("SELECT count(*) FROM history_batch WHERE run_key = $1")
        .bind(request.run_key.0)
        .fetch_one(&fixture.pool)
        .await?;
    assert!(staged > 0);
    assert!(repo.read_history(request.run_key, 0, 100).await?.is_empty());
    assert_eq!(repo.read_history_event(request.run_key, 1).await?, None);
    assert_eq!(
        repo.prepare_run_publication(Box::new(manifest), WriteFence::Unfenced)
            .await?,
        token
    );
    let (kind, value_key, part_no, data): (i16, i64, i32, Vec<u8>) = sqlx::query_as(
        "SELECT value_kind,value_key,part_no,data FROM run_value_part WHERE run_key=$1 AND value_kind=2 ORDER BY value_key,part_no LIMIT 1"
    ).bind(request.run_key.0).fetch_one(&fixture.pool).await?;
    assert!(data.len() <= value_parts::PART_BYTES);
    sqlx::query("DELETE FROM run_value_part WHERE run_key=$1 AND value_kind=$2 AND value_key=$3 AND part_no=$4")
        .bind(request.run_key.0).bind(kind).bind(value_key).bind(part_no).execute(&fixture.pool).await?;
    assert!(
        repo.publish_prepared_run(token.clone(), WriteFence::Unfenced)
            .await
            .is_err()
    );
    assert_eq!(repo.load_run(request.run_key).await?, LoadedRun::Absent);
    assert!(repo.load_intent(key).await?.is_some());
    sqlx::query("INSERT INTO run_value_part (run_key,value_kind,value_key,part_no,data) VALUES ($1,$2,$3,$4,$5)")
        .bind(request.run_key.0).bind(kind).bind(value_key).bind(part_no).bind(data).execute(&fixture.pool).await?;
    assert!(matches!(
        repo.publish_prepared_run(token.clone(), WriteFence::Unfenced)
            .await?,
        PublicationResult::Applied { .. }
    ));
    // The new run had no hot row, so publication read every kind of derived
    // row staging may have written, and recorded exactly what it left.
    super::derived_record_live_tests::assert_exact_record(&fixture, request.run_key).await?;
    assert!(matches!(
        repo.publish_prepared_run(token.clone(), WriteFence::Unfenced)
            .await?,
        PublicationResult::AlreadyPublished { .. }
    ));
    assert!(repo.load_intent(key).await?.is_none());
    for id in [None, Some(request.run_id)] {
        assert_eq!(
            repo.lookup_run(source.namespace_id, &source.workflow_id, id)
                .await?,
            Some(RunLookup {
                published: request.run_key,
                reserved: None
            })
        );
    }
    assert_eq!(
        repo.find_latest_run(source.namespace_id, &source.workflow_id)
            .await?,
        Some(request.run_key)
    );
    assert!(
        repo.complete_run_preparation(token.clone(), WriteFence::Unfenced)
            .await?
    );
    assert!(matches!(
        repo.publish_prepared_run(token, WriteFence::Unfenced)
            .await?,
        PublicationResult::AlreadyPublished { .. }
    ));
    fixture.store.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn outbound_live_reset_conflict_preserves_all_participants() -> Result<()> {
    let Some(fixture) = Fixture::connect().await? else {
        return Ok(());
    };
    let repo = fixture.store.run_repository();
    let mut initial = crate::atomic_successors_test_support::start();
    initial.next_state.run_key = RunKey::derive(
        initial.next_state.namespace_id,
        &initial.next_state.workflow_id,
        initial.next_state.run_id,
    );
    let source = applied(
        repo.commit_transition(initial.next_state.run_key, initial, WriteFence::Unfenced)
            .await?,
    );
    let (closing, mut successor) = crate::atomic_successors_test_support::pair(
        &source,
        0,
        Payloads(vec![Payload::new(vec![5; 1100 * 1024])]),
        Default::default(),
        None,
    );
    successor.next_state.run_key = RunKey::derive(
        source.namespace_id,
        &source.workflow_id,
        successor.next_state.run_id,
    );
    let target = successor.next_state.run_key;
    let token = repo
        .prepare_run_publication(
            Box::new(RunPreparation {
                request_key: format!("reset-{}", source.run_key.0),
                expected_current: Some(source.run_key),
                participants: vec![closing],
                new_run: Box::new(successor),
                successor_intent: None,
            }),
            WriteFence::Unfenced,
        )
        .await?;
    assert_eq!(repo.load_run(target).await?, LoadedRun::Absent);
    let signal = BasicKernel.apply(
        LoadedRun::Existing(source.clone()),
        Command::Signal(tokeira_kernel::SignalRequest {
            signal_name: "racing write".into(),
            input: Payloads::default(),
            header: None,
            links: Vec::new(),
            request: RequestContext::unattributed(source.started_at),
            now: source.started_at,
        }),
    )?;
    let changed = applied(
        repo.commit_transition(source.run_key, signal, WriteFence::Unfenced)
            .await?,
    );
    let before = repo.read_history(source.run_key, 0, 100).await?;
    assert!(matches!(
        repo.publish_prepared_run(token.clone(), WriteFence::Unfenced)
            .await?,
        PublicationResult::Conflict { .. }
    ));
    assert_eq!(
        repo.load_run(source.run_key).await?,
        LoadedRun::Existing(changed)
    );
    assert_eq!(repo.load_run(target).await?, LoadedRun::Absent);
    assert_eq!(repo.read_history(source.run_key, 0, 100).await?, before);
    assert_eq!(
        repo.find_latest_run(source.namespace_id, &source.workflow_id)
            .await?,
        Some(source.run_key)
    );
    // Publication stages one history header today. Extend the abandoned
    // fixture directly so cleanup must also handle keys across decimal widths.
    let mut tx = fixture.pool.begin().await?;
    for event_id in 3..=122 {
        let events = [tokeira_kernel::HistoryEvent {
            event_group_markers: Vec::new(),
            user_metadata: None,
            event_id,
            happened_at: source.started_at,
            kind: crate::bulk_write_tests::signal(event_id as usize, 16),
        }];
        sqlx::query("INSERT INTO history_batch (run_key,first_event_id,last_event_id,transition_seq,events_data,created_at) VALUES ($1,$2,$2,1,$3,now())")
            .bind(target.0).bind(event_id).bind(codec::encode_history_events(&events)?)
            .execute(&mut *tx).await?;
    }
    tx.commit().await?;
    let keys: Vec<i64> = sqlx::query_scalar(
        "SELECT first_event_id FROM history_batch WHERE run_key=$1 ORDER BY first_event_id",
    )
    .bind(target.0)
    .fetch_all(&fixture.pool)
    .await?;
    assert!(keys.contains(&9) && keys.contains(&10) && keys.contains(&99) && keys.contains(&100));
    assert!(
        repo.abandon_prepared_run(token, WriteFence::Unfenced)
            .await?
    );
    assert_eq!(fixture.owned_rows(target).await?, OwnedRows::default());
    let records: i64 = sqlx::query_scalar("SELECT count(*) FROM run_bulk_write WHERE run_key=$1")
        .bind(target.0)
        .fetch_one(&fixture.pool)
        .await?;
    assert_eq!(records, 0);
    fixture.store.shutdown().await?;
    Ok(())
}

/// What is wrong with a run, its row's state and part count, and its page if that is
/// stored anew.
type UnreadableRow<'a> = (&'static str, &'a [u8], Option<i32>, Option<&'a [u8]>);

#[tokio::test]
async fn outbound_live_recovery_pages_past_an_unreadable_run() -> Result<()> {
    let Some(fixture) = Fixture::connect().await? else {
        return Ok(());
    };
    let repo = fixture.store.run_repository();
    let first = RunKey::new().0.as_u128() & !1;
    let mut runs = Vec::new();
    for id in [first, first + 1] {
        let key = RunKey(Uuid::from_u128(id));
        let start = fresh_transition(key);
        runs.push(applied(
            repo.commit_transition_for_bundle(key, ShardId(0), start, WriteFence::Unfenced)
                .await?,
        ));
        fixture_statement(&fixture.pool, async |db| {
            sqlx::query("UPDATE workflow_hot SET recovery_needed = true WHERE run_key = $1")
                .bind(key.0)
                .execute(db)
                .await
        })
        .await?;
    }
    let before = RecoveryCursor {
        phase: RecoveryPhase::Flagged,
        after: Some(RunKey(Uuid::from_u128(first - 1))),
    };
    let replace = async |bytes: &[u8], parts: Option<i32>| {
        fixture_statement(&fixture.pool, async |db| {
            sqlx::query(
                "UPDATE workflow_hot SET state_data = $2, state_parts = $3 WHERE run_key = $1",
            )
            .bind(runs[0].run_key.0)
            .bind(bytes)
            .bind(parts)
            .execute(db)
            .await
        })
        .await
    };
    // The one page of a run that 0.9.1 converted.
    let state = codec::encode_workflow_state(&runs[0])?;
    let pointer = outbound_upgrade_parts::StatePointer::new(&state)?;
    let store_page = async |data: &[u8]| {
        fixture_statement(&fixture.pool, async |db| {
            sqlx::query(
                "INSERT INTO outbound_upgrade_state_part (run_key, generation, part_no, data) \
                 VALUES ($1, $2, 0, $3) \
                 ON CONFLICT (run_key, generation, part_no) DO UPDATE SET data = EXCLUDED.data",
            )
            .bind(runs[0].run_key.0)
            .bind(pointer.generation)
            .bind(data)
            .execute(db)
            .await
        })
        .await
    };
    let converted = pointer.encode()?;
    let mut altered = state.clone();
    *altered.last_mut().unwrap() ^= 1;
    let unreadable: [UnreadableRow<'_>; 8] = [
        ("a later pointer", b"TKUP\x02", None, None),
        ("half a pointer", b"TKUP\x01", None, None),
        ("nothing", &[], None, None),
        ("a missing part", &[], Some(2), None),
        ("a missing page", &converted, None, None),
        ("another page", &converted, None, Some(&altered)),
        ("a short page", &converted, None, Some(&state[1..])),
        ("a count too", &converted, Some(2), Some(&state)),
    ];
    for (what, bytes, parts, page) in unreadable {
        if let Some(page) = page {
            store_page(page).await?;
        }
        replace(bytes, parts).await?;
        let error = repo.load_run(runs[0].run_key).await.unwrap_err();
        assert!(codec::is_undecodable(&error), "{what}: {error:?}");
        let page = repo
            .list_recovery_candidates_for_shard(ShardId(0), Some(&before), 2)
            .await
            .context(what)?;
        assert_eq!(page.states.len(), 1, "{what}");
        assert_eq!(page.states[0].run_key, runs[1].run_key);
        assert_eq!(page.next.unwrap().after, Some(runs[1].run_key));
        let skipped = repo
            .list_recovery_candidates_for_shard(ShardId(0), Some(&before), 1)
            .await?;
        assert!(skipped.states.is_empty());
        assert_eq!(skipped.next.as_ref().unwrap().after, Some(runs[0].run_key));
        let next = repo
            .list_recovery_candidates_for_shard(ShardId(0), skipped.next.as_ref(), 1)
            .await?;
        assert_eq!(next.states, page.states);
    }
    // The last page was sound. Without the count, the same rows are the run again.
    replace(&converted, None).await?;
    let page = repo
        .list_recovery_candidates_for_shard(ShardId(0), Some(&before), 2)
        .await?;
    assert_eq!(page.states, runs);
    for run in &runs {
        let closed = applied(
            repo.commit_transition(run.run_key, close(run), WriteFence::Unfenced)
                .await?,
        );
        delete_and_purge(repo, &closed).await?;
    }
    fixture.store.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn outbound_live_old_state_pointer_loads_and_is_purged_with_its_run() -> Result<()> {
    let Some(fixture) = Fixture::connect().await? else {
        return Ok(());
    };
    let repo = fixture.store.run_repository();
    let start = fresh_transition(RunKey::new());
    let source = applied(
        repo.commit_transition(start.next_state.run_key, start, WriteFence::Unfenced)
            .await?,
    );
    let mut closed = applied(
        repo.commit_transition(source.run_key, close(&source), WriteFence::Unfenced)
            .await?,
    );
    closed.last_completion_result =
        Some(Payloads(vec![Payload::new(vec![7; 4 * 1024 * 1024 + 17])]));
    let bytes = codec::encode_workflow_state(&closed)?;
    let pointer = outbound_upgrade_parts::StatePointer::new(&bytes)?;
    for (index, data) in bytes.chunks(value_parts::PART_BYTES).enumerate() {
        sqlx::query("INSERT INTO outbound_upgrade_state_part (run_key, generation, part_no, data) VALUES ($1,$2,$3,$4)")
            .bind(closed.run_key.0).bind(pointer.generation).bind(i32::try_from(index)?).bind(data)
            .execute(&fixture.pool).await?;
    }
    sqlx::query("UPDATE workflow_hot SET state_data = $2, state_parts = NULL WHERE run_key = $1")
        .bind(closed.run_key.0)
        .bind(pointer.encode()?)
        .execute(&fixture.pool)
        .await?;
    let LoadedRun::Existing(loaded) = repo.load_run(closed.run_key).await? else {
        panic!("run behind a TKUP pointer is missing");
    };
    assert_eq!(loaded.last_completion_result, closed.last_completion_result);
    delete_and_purge(repo, &closed).await?;
    let remaining: i64 =
        sqlx::query_scalar("SELECT count(*) FROM outbound_upgrade_state_part WHERE run_key=$1")
            .bind(closed.run_key.0)
            .fetch_one(&fixture.pool)
            .await?;
    assert_eq!(remaining, 0);
    fixture.store.shutdown().await?;
    Ok(())
}

async fn pending_child_limit_parent(repo: &dyn RunRepository) -> Result<WorkflowState> {
    let mut initial = fresh_transition(RunKey::new());
    for i in 0..2_000 {
        let workflow_id = WorkflowId(format!("pending-{}-{i}", initial.next_state.run_key.0));
        initial.next_state.children.insert(
            i + 10,
            tokeira_kernel::ChildWorkflowState {
                child_workflow_id: workflow_id,
                namespace_id: initial.next_state.namespace_id,
                namespace: None,
                workflow_type: tokeira_types::WorkflowType("child".into()),
                header: None,
                child_run_id: None,
                initiated_event_id: i + 10,
                started_event_id: None,
                parent_close_policy: tokeira_kernel::ParentClosePolicy::Terminate,
            },
        );
    }
    let parent = applied(
        repo.commit_transition(initial.next_state.run_key, initial, WriteFence::Unfenced)
            .await?,
    );
    assert_eq!(crate::derive_operations(&parent, ShardId(0))?.len(), 2_000);
    Ok(parent)
}

async fn retire_pending_child_limit_intents(
    repo: &dyn RunRepository,
    parent: &WorkflowState,
) -> Result<()> {
    let mut bound = ScanBound::Capture;
    let mut after = None;
    loop {
        let page = repo.read_intent_page(ShardId(0), bound, after, 100).await?;
        let Some(through) = page.through else {
            break;
        };
        bound = ScanBound::Through(through);
        if page.rows.is_empty() {
            break;
        }
        for descriptor in page.rows {
            after = Some(descriptor.key);
            if descriptor.key.source_run != parent.run_key {
                continue;
            }
            // This fixture never creates a child, so all its obligations have a
            // definitive absent destination, including an unexpanded batch.
            repo.retire_intent(
                IntentRetirement {
                    key: descriptor.key,
                    outcome: DefinitiveOutcome::Absent,
                },
                WriteFence::Unfenced,
            )
            .await?;
        }
    }
    delete_and_purge(repo, parent).await
}

// Feature: outbound-dispatch-recovery, Property 21: A close's outbound writes stay within budget
#[tokio::test]
async fn outbound_live_close_at_pending_child_limit_commits() -> Result<()> {
    let Some(fixture) = Fixture::connect().await? else {
        return Ok(());
    };
    let repo = fixture.store.run_repository();
    let parent = pending_child_limit_parent(repo).await?;
    // Keep this regression on the baseline's APIs so it can demonstrate SQLSTATE
    // 54000 before the fix, with the same 2,000 ChildStart rows and close.
    let closed = applied(
        repo.commit_transition(parent.run_key, close(&parent), WriteFence::Unfenced)
            .await?,
    );
    assert!(!closed.is_open());
    retire_pending_child_limit_intents(repo, &closed).await?;
    fixture.store.shutdown().await?;
    Ok(())
}

// Feature: outbound-dispatch-recovery, Property 21: A close's outbound writes stay within budget
#[tokio::test]
async fn outbound_live_close_batch_expands_within_budget() -> Result<()> {
    let Some(fixture) = Fixture::connect().await? else {
        return Ok(());
    };
    let repo = fixture.store.run_repository();
    let parent = pending_child_limit_parent(repo).await?;
    let closing = close(&parent);
    let mut expected = crate::derive_close_intents(Some(&parent), &closing, ShardId(0))?;
    expected.sort_by_key(|row| row.key);
    let closed = applied(
        repo.commit_transition(parent.run_key, closing, WriteFence::Unfenced)
            .await?,
    );
    let count_operations = || async {
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM run_operation WHERE source_run_key=$1")
            .bind(parent.run_key.0)
            .fetch_one(&fixture.pool)
            .await
    };
    let mut prior = count_operations().await?;
    assert!(prior > 0);
    while prior > 0 {
        repo.reconcile_outbound_run(ShardId(0), parent.run_key, WriteFence::Unfenced)
            .await?;
        let left = count_operations().await?;
        assert!(left < prior);
        assert!(prior - left <= i64::try_from(crate::write_budget::WriteBudget::TRANSACTION.rows)?);
        prior = left;
    }
    let mut batch = crate::IntentKey {
        source_run: parent.run_key,
        close_seq: closed.transition_seq,
        kind: IntentKind::CloseBatch,
        ordinal: 0,
    };
    assert!(repo.load_intent(batch).await?.is_some());
    while repo.load_intent(batch).await?.is_some() {
        assert!(repo.expand_close_batch(batch, WriteFence::Unfenced).await?);
        assert!(!repo.expand_close_batch(batch, WriteFence::Unfenced).await?);
        batch.ordinal += 1;
    }
    let mut actual = Vec::new();
    let mut bound = ScanBound::Capture;
    let mut after = None;
    loop {
        let page = repo.read_intent_page(ShardId(0), bound, after, 100).await?;
        let Some(through) = page.through else {
            break;
        };
        bound = ScanBound::Through(through);
        if page.rows.is_empty() {
            break;
        }
        for descriptor in page.rows {
            after = Some(descriptor.key);
            if descriptor.key.source_run == parent.run_key {
                actual.push(
                    repo.load_intent(descriptor.key)
                        .await?
                        .expect("discovered intent"),
                );
            }
        }
    }
    assert_eq!(actual.len(), 2_000);
    assert!(actual.iter().all(|row| row.target.is_some()));
    assert_eq!(actual, expected);
    retire_pending_child_limit_intents(repo, &closed).await?;
    fixture.store.shutdown().await?;
    Ok(())
}

async fn child_start_after_parent_commit(closed: bool) -> Result<()> {
    let Some(fixture) = Fixture::connect().await? else {
        return Ok(());
    };
    let repo = fixture.store.run_repository();
    let mut initial = fresh_transition(RunKey::new());
    let mut child = fresh_transition(RunKey::new());
    child.next_state.namespace_id = initial.next_state.namespace_id;
    child.next_state.workflow_id =
        WorkflowId(format!("guarded-child-{}", child.next_state.run_key.0));
    let child_id = child.next_state.workflow_id.clone();
    let child_key = child.next_state.run_key;
    initial.next_state.children.insert(
        10,
        tokeira_kernel::ChildWorkflowState {
            child_workflow_id: child_id.clone(),
            namespace_id: initial.next_state.namespace_id,
            namespace: None,
            workflow_type: child.next_state.workflow_type.clone(),
            header: None,
            child_run_id: None,
            initiated_event_id: 10,
            started_event_id: None,
            parent_close_policy: tokeira_kernel::ParentClosePolicy::Abandon,
        },
    );
    let source = applied(
        repo.commit_transition(initial.next_state.run_key, initial, WriteFence::Unfenced)
            .await?,
    );
    let incarnation = crate::derive_operations(&source, ShardId(0))?
        .remove(0)
        .incarnation;
    let guard = DeliveryGuard::CurrentOperation {
        incarnation,
        expected_current: None,
    };
    let concurrent = if closed {
        close(&source)
    } else {
        BasicKernel.apply(
            LoadedRun::Existing(source.clone()),
            Command::Signal(tokeira_kernel::SignalRequest {
                signal_name: "unrelated".into(),
                input: Payloads::default(),
                header: None,
                links: Vec::new(),
                request: RequestContext {
                    request_id: RequestId(format!("unrelated-{}", source.run_key.0)),
                    ..RequestContext::unattributed(source.started_at)
                },
                now: source.started_at,
            }),
        )?
    };
    let source = applied(
        repo.commit_transition(source.run_key, concurrent, WriteFence::Unfenced)
            .await?,
    );
    let result = repo
        .commit_outbound_transition(
            child_key,
            child,
            guard,
            WriteFence::Unfenced,
            WriteFence::Unfenced,
        )
        .await;
    let child = if closed {
        assert!(matches!(
            result
                .expect_err("closed source must refuse child creation")
                .downcast_ref::<RecoveryError>(),
            Some(RecoveryError::Obsolete)
        ));
        assert_eq!(repo.load_run(child_key).await?, LoadedRun::Absent);
        assert!(repo.read_history(child_key, 0, 100).await?.is_empty());
        assert!(
            repo.find_latest_run(source.namespace_id, &child_id)
                .await?
                .is_none()
        );
        None
    } else {
        assert!(
            crate::derive_operations(&source, ShardId(0))?
                .iter()
                .any(|row| row.incarnation == incarnation)
        );
        let child = applied(result?);
        assert_eq!(
            repo.load_run(child_key).await?,
            LoadedRun::Existing(child.clone())
        );
        Some(child)
    };
    let source = if source.is_open() {
        applied(
            repo.commit_transition(source.run_key, close(&source), WriteFence::Unfenced)
                .await?,
        )
    } else {
        source
    };
    // Closing the source first releases the destination's retained delivery proof.
    if let Some(child) = child {
        let child = applied(
            repo.commit_transition(child_key, close(&child), WriteFence::Unfenced)
                .await?,
        );
        delete_and_purge(repo, &child).await?;
    }
    delete_and_purge(repo, &source).await?;
    fixture.store.shutdown().await
}

// Feature: outbound-dispatch-recovery, Property 22: A source's unrelated commits don't void its deliveries.
#[tokio::test]
async fn outbound_live_child_start_refused_after_parent_close() -> Result<()> {
    child_start_after_parent_commit(true).await
}

// Feature: outbound-dispatch-recovery, Property 22: A source's unrelated commits don't void its deliveries.
#[tokio::test]
async fn outbound_live_child_start_survives_unrelated_parent_commit() -> Result<()> {
    child_start_after_parent_commit(false).await
}

// Two distinct initiations of one ID stay apart both while open and at close,
// in the envelope that every release from 0.9.1 on reads.
#[tokio::test]
async fn outbound_live_repeated_children_and_close_copy_keep_their_envelope() -> Result<()> {
    let Some(fixture) = Fixture::connect().await? else {
        return Ok(());
    };
    let repo = fixture.store.run_repository();
    let key = RunKey::new();
    let mut initial = fresh_transition(key);
    for id in [5, 7] {
        let mut child = crate::codec::child_tests::child(id, "invoice");
        child.namespace_id = initial.next_state.namespace_id;
        child.workflow_type = tokeira_types::WorkflowType(format!("bill-{id}"));
        if id == 5 {
            child.child_run_id = Some(RunId::new());
            child.started_event_id = Some(6);
        }
        initial.next_state.children.insert(id, child);
    }
    let live = applied(
        repo.commit_transition(key, initial, WriteFence::Unfenced)
            .await?,
    );
    assert_eq!(live.children.len(), 2);
    for closed in [false, true] {
        if closed {
            applied(
                repo.commit_transition(key, close(&live), WriteFence::Unfenced)
                    .await?,
            );
        }
        let bytes: Vec<u8> =
            sqlx::query_scalar("SELECT state_data FROM workflow_hot WHERE run_key=$1")
                .bind(key.0)
                .fetch_one(&fixture.pool)
                .await?;
        assert_eq!(postcard::take_from_bytes::<u32>(&bytes)?.0, 0x544B_5734);
        let LoadedRun::Existing(state) = repo.load_run(key).await? else {
            panic!("parent missing");
        };
        assert_eq!(state.is_open(), !closed);
        if closed {
            let rows = state.closed_children_for_describe.expect("close copy");
            assert_eq!(rows.len(), 2);
            for (row, child) in rows.iter().zip(live.children.values()) {
                assert_eq!(row.initiated_event_id, child.initiated_event_id);
                assert_eq!(row.workflow_id, child.child_workflow_id);
                assert_eq!(row.run_id, child.child_run_id);
                assert_eq!(row.workflow_type, child.workflow_type);
                assert_eq!(row.parent_close_policy, child.parent_close_policy);
            }
        } else {
            assert_eq!(state.children, live.children);
            assert!(state.closed_children_for_describe.is_none());
        }
    }
    fixture.store.shutdown().await
}

// A pointer change alone must invalidate a staged unpinned signal or cancel at commit.
#[tokio::test]
async fn outbound_live_current_operation_serializes_external_delivery() -> Result<()> {
    let Some(fixture) = Fixture::connect().await? else {
        return Ok(());
    };
    let repo = fixture.store.run_repository();
    for signal in [true, false] {
        let mut initial = crate::atomic_successors_test_support::start();
        let mut target = crate::atomic_successors_test_support::start();
        target.next_state.namespace_id = initial.next_state.namespace_id;
        target.next_state.workflow_id =
            WorkflowId(format!("invoice-{}", target.next_state.run_id.0));
        let target = applied(
            repo.commit_transition(target.next_state.run_key, target, WriteFence::Unfenced)
                .await?,
        );
        let id = initial.next_state.last_event_id + 1;
        let request = RequestContext {
            request_id: RequestId(format!("external-{}", initial.next_state.run_id.0)),
            ..RequestContext::unattributed(target.started_at)
        };
        let request_id = request.request_id.clone();
        let command = if signal {
            initial.next_state.pending_external_signals.insert(
                id,
                PendingExternalSignal {
                    initiated_event_id: id,
                    target_namespace_id: target.namespace_id,
                    target_namespace: None,
                    target_workflow_id: target.workflow_id.clone(),
                    target_run_id: None,
                    signal_name: "invoice".into(),
                },
            );
            Command::Signal(tokeira_kernel::SignalRequest {
                signal_name: "invoice".into(),
                input: Payloads::default(),
                header: None,
                links: vec![],
                request,
                now: target.started_at,
            })
        } else {
            initial.next_state.pending_external_cancels.insert(
                id,
                tokeira_kernel::PendingExternalCancel {
                    initiated_event_id: id,
                    target_namespace_id: target.namespace_id,
                    target_namespace: None,
                    target_workflow_id: target.workflow_id.clone(),
                    target_run_id: None,
                },
            );
            Command::Cancel(tokeira_kernel::CancelRequest {
                first_execution_run_id: None,
                reason: "paid".into(),
                external_initiator: Some(tokeira_kernel::ExternalWorkflowExecution {
                    namespace_id: initial.next_state.namespace_id,
                    workflow_id: initial.next_state.workflow_id.clone(),
                    run_id: initial.next_state.run_id,
                }),
                external_initiated_event_id: id,
                links: vec![],
                request,
                now: target.started_at,
            })
        };
        let source = applied(
            repo.commit_transition(initial.next_state.run_key, initial, WriteFence::Unfenced)
                .await?,
        );
        let rows = crate::derive_operations(&source, ShardId(0))?;
        assert_eq!(rows.len(), 1);
        let guard = DeliveryGuard::CurrentOperation {
            incarnation: rows[0].incarnation,
            expected_current: Some(target.run_key),
        };
        let delivery = BasicKernel.apply(LoadedRun::Existing(target.clone()), command)?;
        assert!(!delivery.history_events.is_empty());
        assert_eq!(delivery.request_dedupe_ops[0].request_id, request_id);
        let before = repo.read_history(target.run_key, 0, 100).await?;
        assert!(!before.is_empty());
        let mut tx = fixture.pool.begin().await?;
        outbound::validate_guard(&mut tx, guard, &WriteFence::Unfenced, 1, &target).await?;
        let (seq, size, parts, kinds, stamp) =
            sqlx::query_as::<_, commit::LockedHot>(commit::LOCK_HOT_SQL)
                .bind(target.run_key.0)
                .fetch_one(&mut *tx)
                .await?;
        commit::write_transition(
            &mut tx,
            &mut Written::default(),
            target.run_key,
            ShardId(0),
            repo.projection_partition_count,
            &delivery,
            &mut delivery.next_state.clone(),
            size.unwrap_or(0),
            parts,
            derived_record::read_record(seq, kinds, stamp),
        )
        .await?;

        // Hold the transaction after its writes. A real close would also
        // change workflow_hot and mask a missing FOR UPDATE on current_execution.
        let pointer =
            DsqlRunRepository::current_execution_key(target.namespace_id, &target.workflow_id);
        let contender = RunKey::new();
        let moved =
            sqlx::query("UPDATE current_execution SET run_key=$3 WHERE key=$1 AND run_key=$2")
                .bind(pointer)
                .bind(target.run_key.0)
                .bind(contender.0)
                .execute(&fixture.pool)
                .await?;
        assert_eq!(moved.rows_affected(), 1);
        let error = tx.commit().await.expect_err("current execution moved");
        assert!(
            DsqlRunRepository::is_serialization_failure(&error),
            "{error}"
        );
        let error = repo
            .commit_outbound_transition(
                target.run_key,
                delivery,
                guard,
                WriteFence::Unfenced,
                WriteFence::Unfenced,
            )
            .await
            .expect_err("obsolete selection");
        assert!(matches!(
            error.downcast_ref::<RecoveryError>(),
            Some(RecoveryError::Obsolete)
        ));
        assert_eq!(
            repo.load_run(target.run_key).await?,
            LoadedRun::Existing(target.clone())
        );
        assert_eq!(repo.read_history(target.run_key, 0, 100).await?, before);
        let execution = ExecutionRef {
            namespace_id: target.namespace_id,
            workflow_id: target.workflow_id.clone(),
            run_id: None,
        };
        assert!(
            repo.lookup_request_dedupe(&execution, &request_id)
                .await?
                .is_none()
        );
        let restored =
            sqlx::query("UPDATE current_execution SET run_key=$3 WHERE key=$1 AND run_key=$2")
                .bind(pointer)
                .bind(contender.0)
                .bind(target.run_key.0)
                .execute(&fixture.pool)
                .await?;
        assert_eq!(restored.rows_affected(), 1);
    }
    fixture.store.shutdown().await
}
