//! What the pages of the outbound scans read on a live cluster.
//!
//! A page goes on from the last row that was examined, and one that meets unreadable rows
//! goes on so several times. If DSQL took that place for a filter, each of these reads
//! would go over every earlier row of the shard again.
//!
//! Each scan has 4,000 rows in its table, of which 2,000 belong to the scan. Of these, 300
//! that stand together can't be decoded. The table of the published runs has 36,000 more
//! rows, of runs that are done with.

use std::{collections::BTreeSet, ops::Range};

use time::OffsetDateTime;

use super::*;
use crate::{
    OUTBOUND_PAGE_LIMIT,
    dsql::{look_plan_tests::check_pages, run_repository::bulk_write_tests::Fixture},
    memory::projection_accumulator_tests::{applied, fresh_transition},
};

/// Two shards that no other live test uses.
const HOME: ShardId = ShardId(700_001);
const OTHER: ShardId = ShardId(700_002);
const KIND: OperationKind = OperationKind::ExternalSignal;

const ROWS_OF_A_RUN: u32 = 1_000;
/// Which of the scan's rows can't be decoded.
const DAMAGED: Range<usize> = 1_500..1_800;

struct Stored {
    run: RunKey,
    home: ShardId,
    number: u32,
    damaged: bool,
}

/// The rows of four runs, in the order of their keys. The shard's own are those of the
/// second and the last run.
fn stored() -> Vec<Stored> {
    let runs: BTreeSet<_> = (0..4).map(|_| RunKey::new()).collect();
    let homes = [OTHER, HOME, OTHER, HOME];
    let mut rows = Vec::new();
    for (run, home) in runs.into_iter().zip(homes) {
        rows.extend((1..=ROWS_OF_A_RUN).map(|number| Stored {
            run,
            home,
            number,
            damaged: false,
        }));
    }
    let own = rows.iter_mut().filter(|row| row.home == HOME);
    for (at, row) in own.enumerate() {
        row.damaged = DAMAGED.contains(&at);
    }
    rows
}

/// Rows of runs that were published and reconciled, spread over 20 shards. They have the
/// number 0, and no scan reads them.
///
/// Such a row stays until its run is purged, so a store in use has many of them. If most
/// of a table is one shard's, DSQL can read a page through the primary key instead, and
/// leave out the few rows that aren't the scan's.
fn reconciled() -> Vec<Stored> {
    let row = |at: u32| Stored {
        run: RunKey::new(),
        home: ShardId(HOME.0 + at % 20),
        number: 0,
        damaged: false,
    };
    (0..36_000).map(row).collect()
}

/// The keys of the scan's rows.
fn own<K>(rows: &[Stored], key: impl Fn(&Stored) -> K) -> Vec<K> {
    let own = rows.iter().filter(|row| row.home == HOME);
    own.map(key).collect()
}

/// The places after which the checked pages begin. Only 100 rows follow the last one, so
/// a page from there that reads more has read rows from before its place.
fn places<K: Clone>(keys: &[K]) -> [(&'static str, Option<K>); 5] {
    [
        ("from the start", None),
        ("from the middle", Some(999)),
        ("before the damaged rows", Some(DAMAGED.start - 1)),
        ("behind the damaged rows", Some(DAMAGED.end - 1)),
        ("of the last rows", Some(1_899)),
    ]
    .map(|(name, at)| (name, at.map(|at| keys[at].clone())))
}

async fn connect() -> Result<Fixture> {
    let fixture = Fixture::connect().await?;
    fixture.context("TOKEIRA_DSQL_TEST_DATABASE_URL selects no cluster")
}

/// Write `rows` with `insert`, which ends before `VALUES`.
async fn write(
    fixture: &Fixture,
    rows: &[Stored],
    insert: &'static str,
    bind: impl Fn(sqlx::query_builder::Separated<'_, sqlx::Postgres, &'static str>, &Stored),
) -> Result<()> {
    for rows in rows.chunks(500) {
        let mut insert = sqlx::QueryBuilder::new(insert);
        insert.push_values(rows, &bind);
        insert.build().execute(&fixture.pool).await?;
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires an ephemeral DSQL cluster selected by TOKEIRA_DSQL_TEST_DATABASE_URL"]
async fn a_page_of_operations_reads_few_rows_wherever_it_begins() -> Result<()> {
    let fixture = connect().await?;
    let repo = fixture.store.run_repository();
    let rows = stored();
    // The scan leaves out the operations of a run that isn't there.
    for run in rows.iter().map(|row| row.run).collect::<BTreeSet<_>>() {
        let start = repo.commit_transition(run, fresh_transition(run), WriteFence::Unfenced);
        applied(start.await?);
    }
    write(
        &fixture,
        &rows,
        "INSERT INTO run_operation (source_run_key,kind,initiating_event_id,source_home,requested_event_id,attempt,due_at) ",
        |mut values, row| {
            values
                .push_bind(row.run.0)
                .push_bind(KIND as i16)
                .push_bind(i64::from(row.number))
                .push_bind(DsqlRunRepository::shard_id_to_uuid(row.home))
                .push_bind(i64::from(row.number))
                .push_bind(if row.damaged { -1_i64 } else { 0 })
                .push_bind(OffsetDateTime::UNIX_EPOCH);
        },
    )
    .await?;
    let keys = own(&rows, |row| OperationKey {
        source_run: row.run,
        kind: KIND,
        initiating_event: row.number.into(),
    });

    let (limit, before) = (OUTBOUND_PAGE_LIMIT, Some(keys[DAMAGED.start - 1]));
    let page = repo.read_operation_page(HOME, KIND, ScanBound::Capture, before, limit);
    let found: Vec<_> = (page.await?.rows.iter())
        .map(|row| row.incarnation.key)
        .collect();
    assert_eq!(found, keys[DAMAGED.end..][..limit]);

    let (end, rows) = (keys[keys.len() - 1], i64::try_from(limit)?);
    check_pages(&fixture.pool, "ANALYZE run_operation", limit, None, &|| {
        let page = |(name, after)| {
            let query = operation_page_query(HOME, KIND, after, end, rows);
            (name, query)
        };
        places(&keys).map(page).into()
    })
    .await
}

#[tokio::test]
#[ignore = "requires an ephemeral DSQL cluster selected by TOKEIRA_DSQL_TEST_DATABASE_URL"]
async fn a_page_of_intents_reads_few_rows_wherever_it_begins() -> Result<()> {
    let fixture = connect().await?;
    let rows = stored();
    let key = |row: &Stored| IntentKey {
        source_run: row.run,
        close_seq: TransitionSeq(row.number.into()),
        kind: IntentKind::ParentClose,
        ordinal: 0,
    };
    write(
        &fixture,
        &rows,
        "INSERT INTO run_intent (source_run_key,intent_id,source_home,close_seq,kind,created_at,payload,payload_parts) ",
        |mut values, row| {
            values
                .push_bind(row.run.0)
                .push_bind(key(row).storage_id())
                .push_bind(DsqlRunRepository::shard_id_to_uuid(row.home))
                .push_bind(i64::from(row.number))
                .push_bind(if row.damaged { 0 } else { IntentKind::ParentClose as i16 })
                .push_bind(OffsetDateTime::UNIX_EPOCH)
                .push_bind(Vec::<u8>::new())
                .push_bind(1_i32);
        },
    )
    .await?;
    let keys = own(&rows, key);

    let (limit, before) = (OUTBOUND_PAGE_LIMIT, Some(keys[DAMAGED.start - 1]));
    let repo = fixture.store.run_repository();
    let page = repo.read_intent_page(HOME, ScanBound::Capture, before, limit);
    let found: Vec<_> = page.await?.rows.iter().map(|row| row.key).collect();
    assert_eq!(found, keys[DAMAGED.end..][..limit]);

    let (end, rows) = (keys[keys.len() - 1], i64::try_from(limit)?);
    check_pages(&fixture.pool, "ANALYZE run_intent", limit, None, &|| {
        let page = |(name, after): (_, Option<IntentKey>)| {
            let after = after.map(|key| (key.source_run, key.storage_id()));
            (name, intent_page_query(HOME, after, end, rows))
        };
        places(&keys).map(page).into()
    })
    .await
}

#[tokio::test]
#[ignore = "requires an ephemeral DSQL cluster selected by TOKEIRA_DSQL_TEST_DATABASE_URL"]
async fn a_page_of_published_runs_reads_few_rows_wherever_it_begins() -> Result<()> {
    let fixture = connect().await?;
    let id = |row: &Stored| {
        let run = row.run.0.as_u128() >> 32 << 32;
        Uuid::from_u128(run | u128::from(row.number))
    };
    let published = stored();
    let keys = own(&published, id);
    let mut rows = reconciled();
    rows.extend(published);
    let started_at = postcard::to_allocvec(&OffsetDateTime::UNIX_EPOCH)?;
    write(
        &fixture,
        &rows,
        "INSERT INTO run_preparation (preparation_id,request_key,target_run_key,run_id,started_at_data,source_home,generation,phase,manifest_version,manifest_digest,manifest_data,manifest_parts) ",
        |mut values, row| {
            values
                .push_bind(id(row))
                .push_bind(id(row).to_string())
                .push_bind(id(row))
                .push_bind(id(row))
                .push_bind(started_at.clone())
                .push_bind(DsqlRunRepository::shard_id_to_uuid(row.home))
                .push_bind(id(row))
                .push_bind(if row.number == 0 { 5_i16 } else { 4 })
                .push_bind(1_i32)
                .push_bind(vec![0_u8; if row.damaged { 31 } else { 32 }])
                .push_bind(Vec::<u8>::new())
                .push_bind(1_i32);
        },
    )
    .await?;

    let (limit, before) = (OUTBOUND_PAGE_LIMIT, Some(keys[DAMAGED.start - 1]));
    let repo = fixture.store.run_repository();
    let page = repo.read_published_preparations(HOME, ScanBound::Capture, before, limit);
    let found: Vec<_> = page.await?.rows.iter().map(|token| token.id).collect();
    assert_eq!(found, keys[DAMAGED.end..][..limit]);

    let (end, rows) = (keys[keys.len() - 1], i64::try_from(limit)?);
    check_pages(
        &fixture.pool,
        "ANALYZE run_preparation",
        limit,
        None,
        &|| {
            let page = |(name, after)| {
                let query = DsqlRunRepository::published_page_query(HOME, after, end, rows);
                (name, query)
            };
            places(&keys).map(page).into()
        },
    )
    .await
}
