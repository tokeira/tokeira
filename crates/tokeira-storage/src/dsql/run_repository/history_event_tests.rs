//! The shared history-event read contracts (`activity-inputs-from-history`)
//! against an operator-owned ephemeral Aurora DSQL cluster; the lookup's plan on
//! a run of thousands of batches, and the paged read's; and the dispatch rows and backlog entries an
//! earlier release wrote with an activity's input. No connection occurs unless
//! the dedicated test URL is provided.

use sqlx::QueryBuilder;
use tokeira_kernel::{ActivityOp, DispatchOp, HistoryEvent, HistoryEventKind};
use tokeira_types::{Payload, Payloads};

use super::{
    bulk_write_tests::Fixture,
    load::{
        READ_HISTORY_BATCHES_SQL, READ_HISTORY_EVENT_BATCH_SQL, READ_HISTORY_EVENT_SEQUENCE_SQL,
    },
    *,
};
use crate::{
    BacklogEntry, BacklogPayload, DeliveryOrder,
    bulk_write_tests::{commit, commit_base, materialize, noise, timer, with_events},
    codec::{
        PreviousBacklogPayload,
        child_tests::{external_event, reason_event},
        encode_backlog_payload_as_previous_release,
    },
    history_event_tests::{
        history_event_sequence_across_reset, read_events_with_details,
        read_from_a_reset_successors_copied_batches, read_from_batches_of_any_size,
        runs_behind_a_waiting_cancellation,
    },
    memory::projection_accumulator_tests::{
        activity_fixture, applied, following, fresh_transition,
    },
    previous_release,
};

#[tokio::test]
async fn dsql_history_event_read_from_batches_of_any_size() -> Result<()> {
    if let Some(fixture) = Fixture::connect().await? {
        read_from_batches_of_any_size(&fixture).await;
    }
    Ok(())
}

#[tokio::test]
async fn dsql_history_event_read_from_a_reset_successors_copied_batches() -> Result<()> {
    if let Some(fixture) = Fixture::connect().await? {
        read_from_a_reset_successors_copied_batches(&fixture).await;
    }
    Ok(())
}

#[tokio::test]
async fn dsql_history_event_sequence_across_reset() -> Result<()> {
    if let Some(fixture) = Fixture::connect().await? {
        history_event_sequence_across_reset(&fixture).await;
    }
    Ok(())
}

/// A history with everything that 0.9.1 has no place for, whole and in parts:
/// 0.9.1 finds every event of the run and of a reset's copy.
#[tokio::test]
async fn dsql_history_event_details_beside_their_events() -> Result<()> {
    let Some(fixture) = Fixture::connect().await? else {
        return Ok(());
    };
    for run_key in Box::pin(read_events_with_details(&fixture)).await {
        let mut tx = fixture.pool.begin().await?;
        let rows = sqlx::query_as::<_, run_value_parts::StoredBatchRow>(
            "SELECT first_event_id, last_event_id, transition_seq,
                    events_data, events_parts, principals_data, principals_parts
             FROM history_batch WHERE run_key = $1 ORDER BY first_event_id",
        )
        .bind(run_key.0)
        .fetch_all(&mut *tx)
        .await?;
        assert!(
            rows.iter().any(|(.., parts, _, _)| *parts == Some(3)),
            "the large batch is in three parts"
        );
        let last = rows.last().expect("a history").1;
        let mut ids = Vec::new();
        for batch in run_value_parts::join_batches(&mut tx, run_key, rows).await? {
            let older = previous_release::decode_history_events(run_key, &batch.events_data)?;
            ids.extend(older.iter().map(|event| event.event_id));
        }
        tx.commit().await?;
        assert!(ids.into_iter().eq(1..=last), "0.9.1 reads every event");
    }
    fixture.store.shutdown().await
}

/// A run that holds back an event of a new kind stops no node of 0.9.1: it finds
/// the activity of that run, and that of the run behind it in the queue.
#[tokio::test]
async fn dsql_runs_behind_a_waiting_cancellation() -> Result<()> {
    let Some(fixture) = Fixture::connect().await? else {
        return Ok(());
    };
    let runs = Box::pin(runs_behind_a_waiting_cancellation(&fixture)).await;
    let mut tx = fixture.pool.begin().await?;
    for run in runs {
        let keys: Vec<Uuid> =
            sqlx::query_scalar("SELECT key FROM activity_dispatch WHERE run_key = $1")
                .bind(run.run_key.0)
                .fetch_all(&mut *tx)
                .await?;
        // `READ_HOT_STATE`,
        // `crates/tokeira-storage/src/dsql/run_repository/load.rs @ v0.9.1`.
        let (first, _, count): (Vec<u8>, Option<i64>, Option<i32>) = sqlx::query_as(
            "SELECT state_data, history_size_bytes, state_parts FROM workflow_hot WHERE run_key = $1",
        )
        .bind(run.run_key.0)
        .fetch_one(&mut *tx)
        .await?;
        let bytes = run_value_parts::join_state(&mut tx, run.run_key, first, count).await?;
        let older = previous_release::decode_workflow_state(run.run_key, &bytes)?;
        assert_eq!(older.buffered_events.len(), run.buffered_events.len());
        let rows = previous_release::derive_activity_dispatch(&older, ShardId(0))?;
        assert_eq!(rows.into_keys().collect::<Vec<_>>(), keys);
    }
    tx.commit().await?;
    fixture.store.shutdown().await
}

/// Batches the plan's run holds, and events in each.
const PLAN_BATCHES: i64 = 5_000;
const PLAN_EVENTS_PER_BATCH: i64 = 3;
/// Batches in a page of the plan's paged read.
const PLAN_PAGE: i64 = 4;

/// On a run of 5,000 batches, both lookups read the batch that holds an event near
/// the end, and one near the start, with a backward scan of the primary key that
/// starts at the event's id: both key columns in its index condition, no sort,
/// and the limit pushed down to storage, which returns one row. The paged read's
/// limit reaches storage too, which returns one page.
#[tokio::test]
async fn dsql_history_event_lookup_plan() -> Result<()> {
    let Some(fixture) = Fixture::connect().await? else {
        return Ok(());
    };
    let run_key = RunKey::new();
    // The rows are written directly: the plan depends on the primary key alone.
    for page in 0..PLAN_BATCHES / 500 {
        let rows = (page * 500..(page + 1) * 500)
            .map(|batch| {
                let first = batch * PLAN_EVENTS_PER_BATCH + 1;
                let events = (first..first + PLAN_EVENTS_PER_BATCH)
                    .map(|event_id| HistoryEvent {
                        event_group_markers: Vec::new(),
                        user_metadata: None,
                        event_id,
                        happened_at: OffsetDateTime::UNIX_EPOCH,
                        kind: timer(usize::try_from(event_id).expect("positive")),
                    })
                    .collect::<Vec<_>>();
                Ok((first, codec::encode_history_events(&events)?))
            })
            .collect::<Result<Vec<_>>>()?;
        let mut insert = QueryBuilder::<sqlx::Postgres>::new(
            "INSERT INTO history_batch \
             (run_key, first_event_id, last_event_id, transition_seq, events_data) ",
        );
        insert.push_values(rows, |mut row, (first, events_data)| {
            row.push_bind(run_key.0)
                .push_bind(first)
                .push_bind(first + PLAN_EVENTS_PER_BATCH - 1)
                .push_bind(first)
                .push_bind(events_data);
        });
        insert.build().execute(&fixture.pool).await?;
    }
    sqlx::query("ANALYZE history_batch")
        .execute(&fixture.pool)
        .await?;

    let mut report = String::new();
    let repo = fixture.store.run_repository();
    for event_id in [PLAN_BATCHES * PLAN_EVENTS_PER_BATCH - 1, 5] {
        let event = repo
            .read_history_event(run_key, event_id)
            .await?
            .expect("the run holds the event");
        assert_eq!(event.event_id, event_id);

        let first = event_id - (event_id - 1) % PLAN_EVENTS_PER_BATCH;
        assert_eq!(
            repo.history_event_sequence(run_key, event_id).await?,
            Some(TransitionSeq(u64::try_from(first)?))
        );

        for (lookup, sql) in [
            ("batch", READ_HISTORY_EVENT_BATCH_SQL),
            ("sequence", READ_HISTORY_EVENT_SEQUENCE_SQL),
        ] {
            let mut explain = QueryBuilder::<sqlx::Postgres>::new("EXPLAIN ANALYZE ");
            explain.push(sql);
            let plan = explain
                .build_query_as::<(String,)>()
                .bind(run_key.0)
                .bind(event_id)
                .fetch_all(&fixture.pool)
                .await?;
            let lines = plan.iter().map(|(line,)| line.as_str()).collect::<Vec<_>>();
            assert!(
                lines
                    .iter()
                    .any(|line| line.contains("Scan Backward using history_batch_pkey")),
                "a backward scan of the primary key: {lines:#?}"
            );
            assert!(
                lines.iter().any(|line| line.contains("Index Cond:")
                    && line.contains("run_key =")
                    && line.contains("first_event_id <=")),
                "both key columns in the index condition: {lines:#?}"
            );
            assert!(
                !lines.iter().any(|line| line.contains("Sort")),
                "no sort: {lines:#?}"
            );
            assert!(
                lines.iter().any(|line| line.trim() == "Limit: 1"),
                "the limit pushed down to storage: {lines:#?}"
            );
            assert!(
                lines
                    .iter()
                    .any(|line| line.contains("Storage Scan") && line.contains("actual rows=1 ")),
                "storage returns one row: {lines:#?}"
            );
            report.push_str(&format!(
                "Event {event_id} {lookup} of a run of {PLAN_BATCHES} batches:\n"
            ));
            for line in lines {
                report.push_str(line);
                report.push('\n');
            }
        }
    }
    // A page from the run's first batch. The table holds this run alone, so a
    // cursor near its end makes a full scan and a sort look cheaper than the
    // primary key, and no limit passes a sort; that choice is the test's, not
    // the preparation check's.
    let mut explain = QueryBuilder::<sqlx::Postgres>::new("EXPLAIN ANALYZE ");
    explain.push(READ_HISTORY_BATCHES_SQL);
    let plan = explain
        .build_query_as::<(String,)>()
        .bind(run_key.0)
        .bind(0_i64)
        .bind(PLAN_PAGE)
        .fetch_all(&fixture.pool)
        .await?;
    let lines = plan.iter().map(|(line,)| line.as_str()).collect::<Vec<_>>();
    assert!(
        !lines.iter().any(|line| line.contains("Anti Join")),
        "the preparation check is no join: {lines:#?}"
    );
    assert!(
        lines
            .iter()
            .any(|line| line.trim() == format!("Limit: {PLAN_PAGE}")),
        "the limit pushed down to storage: {lines:#?}"
    );
    assert!(
        lines.iter().any(|line| line.contains("Storage Scan")
            && line.contains(&format!("actual rows={PLAN_PAGE} "))),
        "storage returns one page: {lines:#?}"
    );
    report.push_str(&format!(
        "The first page of {PLAN_PAGE} batches of a run of {PLAN_BATCHES} batches:\n"
    ));
    for line in lines {
        report.push_str(line);
        report.push('\n');
    }
    if let Some(path) = std::env::var_os("TOKEIRA_HISTORY_EVENT_PLAN_OUTPUT") {
        std::fs::write(path, report)?;
    }
    Ok(())
}

impl Fixture {
    /// The stored size of the run's activity dispatch rows' `input_data`.
    async fn input_data_lens(&self, run_key: RunKey) -> Result<Vec<i32>> {
        Ok(sqlx::query_scalar::<_, i32>(
            "SELECT octet_length(input_data) FROM activity_dispatch WHERE run_key = $1",
        )
        .bind(run_key.0)
        .fetch_all(&self.pool)
        .await?)
    }
}

/// A dispatch row and a backlog entry that an earlier release wrote with an
/// activity's input read without it, and the input is read from the activity's
/// scheduled event. This release writes a row's input empty, and clears an
/// earlier input when it rewrites the row.
///
/// The next commit that touches the run rewrites such a row even when its
/// activity is unchanged. Commits rewrite only rows that differ from the wanted
/// row, and the comparison leaves the input out. But every release that wrote an
/// input wrote no queue key: the column came later and is never backfilled. A row
/// with no queue key fails to decode, so it never compares equal. The test writes
/// the earlier row in that shape. A row with both a queue key and an input is one
/// no release writes, and an unchanged commit would leave it as it is.
#[tokio::test]
async fn dsql_previous_release_dispatch_rows_and_backlog_entries() -> Result<()> {
    let Some(fixture) = Fixture::connect().await? else {
        return Ok(());
    };
    let repo = fixture.store.run_repository();
    let input = Payloads(vec![Payload::new(noise(200_000, 7))]);

    // A run whose second commit schedules an activity: its scheduled event, its
    // state and its dispatch row.
    let state = applied(commit(&fixture, fresh_transition(RunKey::new())).await);
    let run_key = state.run_key;
    let first = state.last_event_id + 1;
    let mut activity = activity_fixture();
    activity.activity_id = "previous-release".to_owned();
    activity.schedule_event_id = first;
    let queue = QueueKey {
        namespace_id: state.namespace_id,
        task_queue: activity.task_queue.clone(),
        task_kind: TaskKind::Activity,
        deployment: None,
        build_id: None,
    };
    let mut schedule = with_events(
        following(&state),
        first,
        vec![HistoryEventKind::ActivityTaskScheduled {
            use_workflow_build_id: false,
            workflow_task_completed_event_id: first - 1,
            activity_id: activity.activity_id.clone(),
            activity_type: activity.activity_type.clone(),
            task_queue: activity.task_queue.clone(),
            input: input.clone(),
            header: None,
            retry_policy: None,
            schedule_to_close_timeout: activity.schedule_to_close_timeout,
            schedule_to_start_timeout: activity.schedule_to_start_timeout,
            start_to_close_timeout: activity.start_to_close_timeout,
            heartbeat_timeout: activity.heartbeat_timeout,
            priority: None,
        }],
    );
    schedule
        .next_state
        .activities
        .insert(activity.activity_id.clone(), activity.clone());
    schedule.dispatch_ops = vec![DispatchOp::EnqueueActivityTask {
        queue: queue.clone(),
        activity_id: activity.activity_id.clone(),
        schedule_event_id: first,
        attempt: activity.attempt,
        dispatch_revision: 0,
        stamp: activity.stamp,
        dispatch_at: OffsetDateTime::UNIX_EPOCH,
        schedule_to_close_timeout: activity.schedule_to_close_timeout,
        schedule_to_start_timeout: activity.schedule_to_start_timeout,
        start_to_close_timeout: activity.start_to_close_timeout,
        heartbeat_timeout: activity.heartbeat_timeout,
        priority: None,
    }]
    .into();
    let state = applied(commit(&fixture, schedule).await);
    assert_eq!(fixture.input_data_lens(run_key).await?, [1]);

    let scheduled_input = |event: Option<HistoryEvent>| match event {
        Some(HistoryEvent {
            kind: HistoryEventKind::ActivityTaskScheduled { input, .. },
            ..
        }) => input,
        other => panic!("not a scheduled event: {other:?}"),
    };

    // The row as an earlier release wrote it: an input, and no queue key.
    sqlx::query(
        "UPDATE activity_dispatch SET input_data = $2, queue_key = NULL WHERE run_key = $1",
    )
    .bind(run_key.0)
    .bind(codec::encode(&input)?)
    .execute(&fixture.pool)
    .await?;
    let rows = repo
        .list_all_dispatchable_activity_tasks(&queue, 10)
        .await?;
    assert_eq!(rows.len(), 1);
    assert_eq!(
        (rows[0].run_key, rows[0].schedule_event_id),
        (run_key, first)
    );
    assert_eq!(
        scheduled_input(repo.read_history_event(run_key, first).await?),
        input
    );
    // A commit that leaves the activity unchanged still rewrites the row, which
    // clears the earlier input.
    let mut update = following(&state);
    update.activity_ops = vec![ActivityOp::Upsert(activity.clone())].into();
    applied(commit(&fixture, update).await);
    assert_eq!(fixture.input_data_lens(run_key).await?, [1]);

    // A backlog entry as an earlier release wrote it, input and all.
    let entry = BacklogEntry {
        run_key,
        queue: queue.clone(),
        payload: BacklogPayload::Activity {
            activity_id: activity.activity_id.clone(),
            retired_input: Default::default(),
            schedule_event_id: first,
            attempt: activity.attempt,
            dispatch_revision: 0,
            stamp: activity.stamp,
        },
        priority: None,
        scheduled_at: OffsetDateTime::UNIX_EPOCH,
        order: DeliveryOrder {
            priority_key: 3,
            fair_pass: 0,
            insertion_tie: 0,
        },
    };
    repo.persist_to_backlog(vec![entry.clone()]).await?;
    sqlx::query("UPDATE dispatch_backlog SET payload_data = $2 WHERE run_key = $1")
        .bind(run_key.0)
        .bind(encode_backlog_payload_as_previous_release(
            PreviousBacklogPayload::Activity {
                activity_id: activity.activity_id.clone(),
                input: input.clone(),
                schedule_event_id: first,
                attempt: activity.attempt,
                dispatch_revision: 0,
                stamp: activity.stamp,
            },
            None,
        )?)
        .execute(&fixture.pool)
        .await?;
    let drained = repo.drain_backlog(&queue, 10).await?;
    assert_eq!(drained.len(), 1);
    assert_eq!(drained[0].payload, entry.payload);
    let BacklogPayload::Activity {
        schedule_event_id, ..
    } = drained[0].payload
    else {
        panic!("an activity entry");
    };
    assert_eq!(
        scheduled_input(repo.read_history_event(run_key, schedule_event_id).await?),
        input
    );
    Ok(())
}

// Reset may repack the prefix, but every external initiation keeps its tag and fields.
#[tokio::test]
async fn dsql_history_event_external_tags_survive_reset() -> Result<()> {
    let Some(fixture) = Fixture::connect().await? else {
        return Ok(());
    };
    let repo = fixture.store.run_repository();
    let kinds = vec![
        external_event(true, true).kind,
        external_event(false, true).kind,
        reason_event(false).kind,
        reason_event(true).kind,
    ];
    let (base, fork) = commit_base(&fixture, vec![kinds.clone()]).await;
    let run = RunId::new();
    materialize(&fixture, &base, fork, run, Some(base.run_key)).await?;
    let copy = RunKey::derive(base.namespace_id, &base.workflow_id, run);
    let prefix = repo
        .read_history(base.run_key, 0, usize::try_from(fork - 1)?)
        .await?;
    assert_eq!(prefix.len() as i64, fork - 1);
    assert_eq!(
        repo.read_history(copy, 0, usize::try_from(fork)?).await?,
        prefix
    );
    for key in [base.run_key, copy] {
        // The first task ends at event four. Inspect the kind that 0.9.1 finds, a
        // plain signal and three plain cancel requests, as well as the point read,
        // so a coordinated encoder/decoder change fails.
        for (offset, (kind, tag)) in kinds.iter().zip([0x1f, 0x22, 0x22, 0x22]).enumerate() {
            let id = 5 + offset as i64;
            let event = repo
                .read_history_event(key, id)
                .await?
                .expect("copied initiation");
            assert_eq!(event.event_id, id);
            assert_eq!(&event.kind, kind);
            let bytes: Vec<u8> = sqlx::query_scalar(
                "SELECT events_data FROM history_batch WHERE run_key=$1 AND first_event_id <= $2 AND last_event_id >= $2",
            ).bind(key.0).bind(id).fetch_one(&fixture.pool).await?;
            let older = previous_release::decode_history_events(key, &bytes)?;
            let older = older.into_iter().find(|event| event.event_id == id);
            let stored = postcard::to_allocvec(&older.expect("the event for 0.9.1").kind)?;
            assert_eq!(stored[0], tag);
        }
    }
    fixture.store.shutdown().await
}
