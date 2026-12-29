//! Snapshot retries share one control permit and start a fresh transaction. No read locks
//! participate in placement. Only a node's lease transaction awards a shard.

use std::{collections::BTreeSet, sync::Mutex};
use tokio::time::Instant;

use super::*;
#[cfg(all(test, feature = "dsql-integration"))]
use crate::dsql::run_repository::pause_point::{self, PauseKey};
use crate::{
    ClaimHolder, LastTake, SightingRow, TakeFailure, dsql::control_lease::ownership,
    upgrade_view::CONTACT_MARGIN_MS,
};

// Reconnects and concurrent DDL are brief. After three fresh snapshots,
// leave a persistent conflict to the next controller pass.
pub(super) const CONFLICT_RETRIES: u32 = 3;

pub(super) async fn retry<T, F: Future<Output = Result<T>>>(
    mut attempt: impl FnMut() -> F,
) -> Result<T> {
    retry_serialization!(CONFLICT_RETRIES, { attempt().await })
}

// Absolute values make an unknown commit safe to repeat. A delayed report
// cannot extend contact to the write time or move the heartbeat backwards.
// Even a change of stream preserves the start of uninterrupted contact.
// A missing start would otherwise fall back to each new heard_at on
// read, continually moving this owner behind later arrivals.
// Old nodes have no stream number. A close may race a reconnect, and
// a refresh from the first controller may outlive the second stream.
// Compare contacts in the upsert so neither can undo the later state.
const SIGHTING: &str = "INSERT INTO node_sighting
  (node_id, data_version, stream, endpoint, places_free, offers, last_take, heard_since, heard_at, stream_open)
VALUES ($1, $2, $3, $4, $5, $6, $7, now(), now() - ($8::BIGINT * INTERVAL '1 millisecond'), $9)
ON CONFLICT (node_id) DO UPDATE SET
  data_version = EXCLUDED.data_version, stream = EXCLUDED.stream, endpoint = EXCLUDED.endpoint,
  stream_open = CASE WHEN EXCLUDED.data_version < $10
                       AND node_sighting.heard_at > EXCLUDED.heard_at + ($11::BIGINT * INTERVAL '1 millisecond')
                     THEN node_sighting.stream_open ELSE EXCLUDED.stream_open END,
  places_free = EXCLUDED.places_free, offers = EXCLUDED.offers, last_take = EXCLUDED.last_take,
  heard_since = CASE WHEN node_sighting.heard_at < now() - INTERVAL '30 seconds'
                     THEN now() ELSE COALESCE(node_sighting.heard_since, now()) END,
  heard_at = CASE WHEN node_sighting.heard_at > EXCLUDED.heard_at
                  THEN node_sighting.heard_at ELSE EXCLUDED.heard_at END
WHERE COALESCE(node_sighting.stream, 0) <= EXCLUDED.stream
  AND (EXCLUDED.data_version >= $10 OR EXCLUDED.stream_open
       OR node_sighting.heard_at IS NULL
       OR node_sighting.heard_at <= EXCLUDED.heard_at + ($11::BIGINT * INTERVAL '1 millisecond'))";

const FAILURE: &str = "INSERT INTO take_failure (shard_id, node_id, failed_at, error) VALUES ($1, $2, now(), $3)
ON CONFLICT (shard_id, node_id) DO UPDATE SET failed_at = EXCLUDED.failed_at, error = EXCLUDED.error";

// A guarded upsert counts only rows it wrote (the_row_count_is_the_rows_written
// in tests/dsql_on_conflict_counts.rs). After a conflict or lost reply a
// retry sees the first time and cannot replace it, even for an initially open row.
const FINISH: &str = "INSERT INTO store_upgrade (data_version, finished_at) VALUES ($1, now())
ON CONFLICT (data_version) DO UPDATE SET finished_at = EXCLUDED.finished_at
WHERE store_upgrade.finished_at IS NULL";

const FINISHED: &str = "SELECT EXISTS (SELECT 1 FROM store_upgrade
               WHERE data_version >= $1 AND finished_at IS NOT NULL)";

pub(super) async fn finished(db: &mut PgConnection) -> Result<bool> {
    Ok(sqlx::query_scalar(FINISHED)
        .bind(sql_version())
        .fetch_one(db)
        .await?)
}

pub(super) async fn finish(db: &mut PgConnection) -> Result<FinishWrite> {
    let changed = sqlx::query(FINISH)
        .bind(sql_version())
        .execute(db)
        .await?
        .rows_affected();
    Ok(if changed == 1 {
        FinishWrite::Recorded
    } else {
        FinishWrite::AlreadyFinished
    })
}

pub(super) async fn record(
    db: &mut PgConnection,
    sighting: &NodeSighting,
    failures: &[FailedTake],
    entered: Instant,
) -> Result<SightingWrite> {
    // BEGIN fixes now() anew on every attempt, even for the same heartbeat.
    let age = sighting.age_millis(entered)?;
    let offers = sighting
        .offers
        .iter()
        .map(|shard| shard.0.to_string())
        .collect::<Vec<_>>()
        .join(",");
    let last = match sighting.last_take {
        LastTake::None => "none",
        LastTake::Served => "served",
        LastTake::Failed => "failed",
    };
    let changed = sqlx::query(SIGHTING)
        .bind(sighting.node_id.0)
        .bind(convert::i32_from_u32(
            sighting.data_version.0,
            "node_sighting.data_version",
        )?)
        .bind(convert::i64_from_u64(
            sighting.stream,
            "node_sighting.stream",
        )?)
        .bind(&sighting.endpoint)
        .bind(convert::i32_from_u32(
            sighting.places_free,
            "node_sighting.places_free",
        )?)
        .bind(offers)
        .bind(last)
        .bind(age)
        .bind(sighting.stream_open)
        .bind(sql_version())
        .bind(CONTACT_MARGIN_MS)
        .execute(&mut *db)
        .await?
        .rows_affected();
    // A late controller still knows the outcome of its offers. Never expose
    // returned capacity without the corresponding failure in this snapshot.
    for failure in failures {
        sqlx::query(FAILURE)
            .bind(convert::i32_from_u32(
                failure.shard.0,
                "take_failure.shard_id",
            )?)
            .bind(sighting.node_id.0)
            .bind(failure.stored_error())
            .execute(&mut *db)
            .await?;
    }
    Ok(if changed == 0 {
        SightingWrite::LaterStream
    } else {
        SightingWrite::Written
    })
}

pub(super) async fn clear(
    db: &mut PgConnection,
    shard: ShardId,
    owner: IncarnationId,
) -> Result<()> {
    // Reject service reports from earlier owners. An insert invisible to
    // this snapshot can commit after the delete, so the serving controller
    // must repeat it while its next view still shows a failure.
    sqlx::query(
        "DELETE FROM take_failure WHERE shard_id = $1
        AND EXISTS (SELECT 1 FROM shard_lease WHERE shard_id = $2 AND owner = $3)",
    )
    .bind(convert::i32_from_u32(shard.0, "take_failure.shard_id")?)
    .bind(DsqlRunRepository::shard_id_to_uuid(shard))
    .bind(owner.to_string())
    .execute(db)
    .await?;
    Ok(())
}

pub(super) async fn snapshot(
    repo: &DsqlRunRepository,
    permit: &mut crate::dsql::DsqlPermit,
) -> Result<UpgradeRows> {
    // A concurrent observer can see tables or recording that are still
    // absent in this snapshot. Neither cache may be sampled after BEGIN.
    let ready = repo.upgrade.tables_ready.load(Ordering::Relaxed);
    let complete = repo.upgrade.complete.load(Ordering::Acquire);
    let mut tx = permit.begin_read_only().await?;
    let mut rows = read_lease_snapshot(&mut tx, ready).await?;
    if rows.prepared {
        #[cfg(all(test, feature = "dsql-integration"))]
        pause_point::reached(PauseKey::UpgradeLeases).await;
        read_reports(&mut tx, &mut rows, &repo.upgrade.report_warnings, complete).await?;
    }
    // A standalone process renews its claim alone. Its shard leases
    // look abandoned even when the store has long since finished.
    rows.claim = placement_claim(&mut tx, rows.prepared).await?;
    tx.commit().await?;
    repo.upgrade.snapshot_committed(&rows);
    Ok(rows)
}

async fn read_lease_snapshot(db: &mut PgConnection, ready: bool) -> Result<UpgradeRows> {
    let now = sqlx::query_scalar("SELECT now()")
        .fetch_one(&mut *db)
        .await?;
    // DDL is additive and ordered. Fresh stores have the last table but
    // never needed a record of online preparation.
    let prepared = ready
        || sqlx::query_scalar::<_, bool>(
            "SELECT EXISTS (SELECT 1 FROM information_schema.tables
         WHERE table_schema = current_schema() AND table_name = 'take_failure')",
        )
        .fetch_one(&mut *db)
        .await?;
    let columns = prepared || has_lease_columns(db).await?;
    let mut leases = decode_leases(read_leases(db, columns).await?)?;
    leases.retain(|lease| lease.bundle_id != AUTOSCALER_LEASE_BUNDLE);
    leases.sort_by_key(|lease| lease.bundle_id);
    Ok(UpgradeRows {
        prepared,
        ..UpgradeRows::unprepared(now, leases)
    })
}

type Report = (
    Uuid,
    Option<i32>,
    Option<i64>,
    Option<String>,
    Option<i32>,
    Option<String>,
    Option<String>,
    Option<OffsetDateTime>,
    OffsetDateTime,
    Option<bool>,
);

type Failure = (i32, Uuid, Option<OffsetDateTime>, Option<String>);

/// A newer writer can change the text on every heartbeat. Retaining that
/// text would grow the set even for a single node and a single field.
#[derive(Debug, Default)]
pub(super) struct ReportWarnings(Mutex<BTreeSet<(Uuid, &'static str)>>);

impl ReportWarnings {
    fn first(&self, id: Uuid, field: &'static str) -> bool {
        self.0
            .lock()
            .expect("report warning set poisoned")
            .insert((id, field))
    }
}

fn decode_report(
    (id, version, stream, endpoint, places, raw_offers, last, heard_since, heard_at, stream_open): Report,
    warnings: &ReportWarnings,
) -> SightingRow {
    let offers = match raw_offers.as_deref() {
        Some("") => Some(vec![]),
        Some(text) => text
            .split(',')
            .map(|part| part.parse::<u32>().ok().map(ShardId))
            .collect(),
        None => None,
    };
    let last_take = match last.as_deref() {
        Some("none") => Some(LastTake::None),
        Some("served") => Some(LastTake::Served),
        Some("failed") => Some(LastTake::Failed),
        _ => None,
    };
    let invalid_offers = offers.is_none();
    let invalid_last_take = last_take.is_none();
    // Remember both fields even when the first one already warrants a
    // warning. The message describes this report, independent of history.
    let warn_offers = invalid_offers && warnings.first(id, "offers");
    let warn_last_take = invalid_last_take && warnings.first(id, "last_take");
    if warn_offers || warn_last_take {
        tracing::warn!(
            node_id = %id,
            invalid_offers,
            invalid_last_take,
            "ignoring unreadable node sighting fields until the next report"
        );
    }
    // Free places are the remainder after reservations. Losing the list
    // must never turn an outstanding reservation into another offer.
    let places_free = if invalid_offers {
        0
    } else {
        places
            .and_then(|n| u32::try_from(n).ok())
            .unwrap_or_default()
    };
    SightingRow {
        node_id: IncarnationId(id),
        // Keep an unrecognised writer in the old node count so a missing
        // version cannot let the upgrade finish early.
        data_version: DataVersion(
            version
                .and_then(|n| u32::try_from(n).ok())
                .unwrap_or_default(),
        ),
        stream: stream
            .and_then(|n| u64::try_from(n).ok())
            .unwrap_or_default(),
        // Only an explicit close shortens the wait for an older reader.
        stream_open: stream_open.unwrap_or(true),
        endpoint: endpoint.unwrap_or_default(),
        places_free,
        offers: offers.unwrap_or_default(),
        last_take: last_take.unwrap_or_default(),
        // Unknown contact history gives no priority over earlier owners.
        heard_since: heard_since.unwrap_or(heard_at),
        heard_at,
    }
}

fn decode_failure((shard, id, failed_at, error): Failure) -> Option<TakeFailure> {
    Some(TakeFailure {
        shard: ShardId(u32::try_from(shard).ok()?),
        node_id: IncarnationId(id),
        // Using snapshot time would restart the retry delay on every read.
        failed_at: failed_at.unwrap_or(OffsetDateTime::UNIX_EPOCH),
        error: error.unwrap_or_else(|| "no readable reason".into()),
    })
}

async fn migrations_recorded(
    rows: &UpgradeRows,
    complete: bool,
    lookup: impl Future<Output = Result<bool>>,
) -> Result<bool> {
    // An execution lease cannot be marked before recording. An earlier
    // data version's mark proves only that earlier release's migrations.
    Ok(complete
        || rows.finished
        || rows
            .leases
            .iter()
            .any(|lease| lease.data_version >= DATA_VERSION)
        || lookup.await?)
}

async fn read_reports(
    db: &mut PgConnection,
    rows: &mut UpgradeRows,
    warnings: &ReportWarnings,
    complete: bool,
) -> Result<()> {
    rows.sightings = sqlx::query_as::<_, Report>(
        "SELECT node_id, data_version, stream, endpoint, places_free, offers,
                last_take, heard_since, heard_at, stream_open
         FROM node_sighting WHERE heard_at >= now() - INTERVAL '5 minutes'
            OR (COALESCE(data_version, 0) < $1 AND COALESCE(stream_open, true)
                AND heard_at >= now() - INTERVAL '20 minutes')",
    )
    .bind(sql_version())
    .fetch_all(&mut *db)
    .await?
    .into_iter()
    .map(|report| decode_report(report, warnings))
    .collect();
    rows.sightings.sort_by_key(|row| row.node_id.0);
    rows.failures = sqlx::query_as::<_, Failure>(
        "SELECT shard_id, node_id, failed_at, error FROM take_failure",
    )
    .fetch_all(&mut *db)
    .await?
    .into_iter()
    .filter_map(decode_failure)
    .collect();
    rows.failures.sort_by_key(|f| (f.shard, f.node_id.0));
    rows.finished = finished(&mut *db).await?;
    rows.recorded = migrations_recorded(rows, complete, async {
        // The last migration commits with the entire prepared prefix and
        // both ownership marks. Every data version increase must include
        // a migration, or the preceding store would have the same last row.
        let target = MigrationRunner::compatibility_contract().target_version;
        Ok(
            sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM schema_version WHERE version = $1)")
                .bind(convert::i32_from_u32(target, "schema_version.version")?)
                .fetch_one(&mut *db)
                .await?,
        )
    })
    .await?;
    Ok(())
}

pub(super) async fn placement_claim(
    db: &mut PgConnection,
    prepared: bool,
) -> Result<Option<ClaimHolder>> {
    let (claims, now) = ownership::read_for_upgrade(db, prepared).await?;
    match now {
        Some(now) => blocking_claim(claims, now),
        None => Ok(None),
    }
}

fn blocking_claim(claims: ownership::Rows, now: OffsetDateTime) -> Result<Option<ClaimHolder>> {
    // A newer claim fences publication, but this reader has no reason
    // to wait for it. Keep the peer and its full transaction grace period.
    let relevant =
        claims.map(|claim| claim.filter(|row| row.version.is_none_or(|v| v <= sql_version())));
    match ownership::decide_marks(&relevant, None, now) {
        Ok(_) => Ok(None),
        Err(SchemaCompatibilityError::ClaimHeld {
            claim_name,
            owner_id,
            expires_at,
            wait_until,
            ..
        }) => Ok(Some(ClaimHolder {
            claim_name,
            owner_id,
            expires_at,
            wait_until,
        })),
        Err(error) => Err(error.into()),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::{
        MoveStage, StageSeen, UpgradeView,
        dsql::{ControlLeaseClusterIdentity, control_lease::tests::Conflict},
        stage,
    };

    #[tokio::test]
    async fn only_serialization_conflicts_receive_three_retries() {
        for conflicts in [0, 1, 3, 4] {
            let mut attempts = 0;
            let result = retry(|| {
                attempts += 1;
                std::future::ready(if attempts <= conflicts {
                    Err(sqlx::Error::Database(Box::new(Conflict)).into())
                } else {
                    Ok(())
                })
            })
            .await;
            assert_eq!(attempts, (conflicts + 1).min(4));
            assert_eq!(result.is_ok(), conflicts <= 3);
        }
        let mut attempts = 0;
        let result = retry(|| {
            attempts += 1;
            std::future::ready(Err::<(), _>(sqlx::Error::RowNotFound.into()))
        })
        .await;
        assert!(result.is_err());
        assert_eq!(attempts, 1);
    }

    #[tokio::test(start_paused = true)]
    async fn retry_serialization_macro_checks_only_the_wrapped_sqlstate() {
        let mut attempts = 0;
        let result = retry_serialization!(CONFLICT_RETRIES, {
            attempts += 1;
            let code = if attempts == 1 { "40001" } else { "XX000" };
            let source = sqlx::Error::Database(Box::new(
                crate::dsql::run_repository::tests::TestDatabaseError {
                    code: Some(code),
                    message: "system setting has changed (OC002)",
                },
            ));
            Err::<(), _>(SchemaCompatibilityError::Database(source).into())
        });
        assert_eq!(attempts, 2);
        let error = result.unwrap_err();
        assert!(error.is::<SchemaCompatibilityError>());
        assert!(error.to_string().contains("SQLSTATE XX000"));
    }

    const NOW: OffsetDateTime = time::macros::datetime!(2026-01-01 00:00 UTC);

    #[tokio::test]
    async fn the_recording_is_read_until_it_is_seen() -> Result<()> {
        let upgrade = LeaseUpgrade::default();
        let mut rows = UpgradeRows {
            prepared: true,
            ..UpgradeRows::unprepared(NOW, vec![])
        };
        let mut reads = 0;
        for (answer, expected) in [(false, 1), (false, 2), (true, 3), (true, 3)] {
            let complete = upgrade.complete.load(Ordering::Acquire);
            rows.recorded = migrations_recorded(&rows, complete, async {
                reads += 1;
                Ok(answer)
            })
            .await?;
            upgrade.snapshot_committed(&rows);
            assert_eq!(rows.recorded, answer);
            assert_eq!(reads, expected);
        }
        upgrade
            .prepare(async { panic!("recorded store should not need a connection") })
            .await?;
        Ok(())
    }

    #[tokio::test]
    async fn a_finished_store_or_a_mark_proves_recording_without_a_read() -> Result<()> {
        let mut rows = UpgradeRows {
            prepared: true,
            finished: true,
            ..UpgradeRows::unprepared(NOW, vec![])
        };
        let no_read = || async { panic!("unexpected schema_version read") };
        assert!(migrations_recorded(&rows, false, no_read()).await?);
        rows.finished = false;
        for version in [DATA_VERSION, DataVersion(DATA_VERSION.0 + 1)] {
            rows.leases = vec![BundleLease {
                bundle_id: ShardId(0),
                owner_node_id: None,
                epoch: ShardEpoch(1),
                node_endpoint: None,
                data_version: version,
                lease_until: FREE_SINCE,
            }];
            assert!(migrations_recorded(&rows, false, no_read()).await?);
        }
        Ok(())
    }

    fn report(node: u128, offers: Option<&str>, last: Option<&str>) -> Report {
        (
            Uuid::from_u128(node),
            Some(sql_version() + 1),
            Some(42),
            Some("new:9000".into()),
            Some(1),
            offers.map(str::to_owned),
            last.map(str::to_owned),
            Some(NOW - time::Duration::MINUTE),
            NOW,
            Some(true),
        )
    }

    #[test]
    fn an_unreadable_version_holds_the_finish_back() {
        let mut row = report(1, Some(""), Some("none"));
        row.1 = Some(-1);
        let rows = UpgradeRows {
            sightings: vec![decode_report(row, &ReportWarnings::default())],
            ..UpgradeRows::unprepared(NOW, vec![])
        };
        assert_eq!(
            crate::finish_wait(&UpgradeView::new(&rows, 0), NOW),
            Some(crate::FinishWait::OldNode { heard: NOW })
        );
    }

    #[test]
    fn an_open_row_is_closed_by_the_guarded_update() {
        assert!(FINISH.contains("DO UPDATE SET finished_at = EXCLUDED.finished_at"));
        assert!(FINISH.contains("WHERE store_upgrade.finished_at IS NULL"));
    }

    #[test]
    fn continuous_contact_repairs_a_missing_start_once() {
        let mut row = report(1, Some(""), Some("none"));
        row.7 = None;
        assert_eq!(
            decode_report(row, &ReportWarnings::default()).heard_since,
            NOW
        );
        assert!(SIGHTING.contains("ELSE COALESCE(node_sighting.heard_since, now()) END"));
    }

    #[test]
    fn each_missing_column_costs_one_row_and_not_the_read() {
        let warnings = ReportWarnings::default();
        let good = report(1, Some("1,3"), Some("served"));
        let expected = decode_report(good.clone(), &warnings);
        for invalid in [None, Some(-1)] {
            let mut row = good.clone();
            row.1 = invalid;
            assert_eq!(
                decode_report(row, &warnings),
                SightingRow {
                    data_version: DataVersion(0),
                    ..expected.clone()
                }
            );
            let mut row = good.clone();
            row.2 = invalid.map(i64::from);
            assert_eq!(
                decode_report(row, &warnings),
                SightingRow {
                    stream: 0,
                    ..expected.clone()
                }
            );
            let mut row = good.clone();
            row.4 = invalid;
            assert_eq!(
                decode_report(row, &warnings),
                SightingRow {
                    places_free: 0,
                    ..expected.clone()
                }
            );
        }
        let mut row = good.clone();
        row.3 = None;
        assert_eq!(
            decode_report(row, &warnings),
            SightingRow {
                endpoint: String::new(),
                ..expected.clone()
            }
        );
        let mut row = good;
        row.7 = None;
        assert_eq!(
            decode_report(row, &warnings),
            SightingRow {
                heard_since: NOW,
                ..expected.clone()
            }
        );
        for offers in [None, Some("1,4294967296")] {
            assert_eq!(
                decode_report(report(1, offers, Some("served")), &warnings),
                SightingRow {
                    places_free: 0,
                    offers: vec![],
                    ..expected.clone()
                }
            );
        }
        for last in [None, Some("unknown")] {
            assert_eq!(
                decode_report(report(1, Some("1,3"), last), &warnings),
                SightingRow {
                    last_take: LastTake::None,
                    ..expected.clone()
                }
            );
        }
        let id = expected.node_id.0;
        let failure = decode_failure((1, id, Some(NOW), None)).unwrap();
        assert_eq!(failure.error, "no readable reason");
        assert_eq!(failure.failed_at, NOW);
        assert!(decode_failure((-1, id, Some(NOW), Some("bad".into()))).is_none());
    }

    #[test]
    fn a_failure_without_a_time_is_tried_again() {
        let mut rows = UpgradeRows::unprepared(NOW, vec![]);
        rows.prepared = true;
        rows.failures
            .push(decode_failure((0, Uuid::nil(), None, Some("failed".into()))).unwrap());
        let view = UpgradeView::new(&rows, 1);
        let failure = &view.failing[0].failures[0];
        assert_eq!(failure.failed_at, OffsetDateTime::UNIX_EPOCH);
        assert!(rows.now - failure.failed_at > time::Duration::seconds(5));
        assert_eq!(failure.error, "failed");
    }

    #[derive(Clone, Default)]
    struct Log(Arc<Mutex<Vec<u8>>>);

    impl std::io::Write for Log {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(bytes);
            Ok(bytes.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    fn warning_log(run: impl FnOnce()) -> String {
        let log = Log::default();
        let observed = log.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_max_level(tracing::Level::WARN)
            .with_ansi(false)
            .with_writer(move || observed.clone())
            .finish();
        tracing::subscriber::with_default(subscriber, run);
        String::from_utf8(log.0.lock().unwrap().clone()).unwrap()
    }

    #[test]
    fn warnings_are_distinct_by_node_and_field() {
        let warnings = ReportWarnings::default();
        let log = warning_log(|| {
            for n in 0..10 {
                decode_report(
                    report(1, Some(&format!("bad-{n}")), Some("served")),
                    &warnings,
                );
            }
            decode_report(report(2, None, Some("served")), &warnings);
        });
        assert_eq!(log.lines().count(), 2);
    }

    #[test]
    fn the_warning_names_what_is_unreadable_now() {
        let warnings = ReportWarnings::default();
        let log = warning_log(|| {
            for last in [Some("served"), None, None] {
                decode_report(report(1, None, last), &warnings);
            }
        });
        assert_eq!(log.lines().count(), 2);
        let second = log.lines().nth(1).unwrap();
        assert!(
            second.contains("invalid_offers=true") && second.contains("invalid_last_take=true"),
            "{second}"
        );
    }

    #[test]
    fn a_partial_offer_list_is_never_a_reservation() {
        let warnings = ReportWarnings::default();
        let decode = |offers: &str, last: &str| {
            decode_report(report(1, Some(offers), Some(last)), &warnings)
        };
        let row = decode("1,wrong,3", "served");
        assert!(row.offers.is_empty());
        assert_eq!(row.places_free, 0);
        assert_eq!(row.last_take, LastTake::Served);
        let row = decode("1,3", "other");
        assert_eq!(row.offers, [ShardId(1), ShardId(3)]);
        assert_eq!(row.last_take, LastTake::None);
    }

    fn claim(owner: &str, expiry: OffsetDateTime, version: i32) -> ownership::Row {
        ownership::Row {
            cluster: ControlLeaseClusterIdentity {
                cluster_id: "id".into(),
                cluster_arn: "arn".into(),
            },
            owner: Some(owner.into()),
            holder_release: None,
            fence: 1,
            expires_at: FAR_EXPIRY,
            held_until: Some(expiry),
            version: Some(version),
        }
    }

    #[test]
    fn newer_claims_never_hide_an_older_peer() -> Result<()> {
        let held = NOW + time::Duration::MINUTE;
        let node = decode_report(
            report(1, Some(""), Some("served")),
            &ReportWarnings::default(),
        );
        for expiry in [FREE_SINCE, held] {
            let newer = claim("newer", expiry, sql_version() + 1);
            let claims = [Some(newer.clone()), Some(newer)];
            for finished in [false, true] {
                let rows = UpgradeRows {
                    prepared: true,
                    finished,
                    claim: blocking_claim(claims.clone(), NOW)?,
                    sightings: vec![node.clone()],
                    ..UpgradeRows::unprepared(NOW, vec![])
                };
                let view = UpgradeView::new(&rows, 1);
                assert_eq!(view.claim, None);
                assert_eq!(view.new_nodes, 1);
                assert_eq!(
                    stage(&view, &StageSeen::default(), NOW),
                    if finished {
                        MoveStage::Finished
                    } else {
                        MoveStage::Moving
                    }
                );
            }
            for slot in 0..2 {
                let mut pair = claims.clone();
                pair[slot] = Some(claim("current", held, sql_version()));
                let holder = blocking_claim(pair, NOW)?.unwrap();
                assert_eq!(holder.claim_name, ownership::NAMES[slot]);
                assert_eq!(holder.owner_id, "current");
            }
        }
        Ok(())
    }

    #[test]
    fn an_unmarked_claim_uses_its_own_expiry_beside_a_newer_claim() -> Result<()> {
        let newer = claim("newer", FAR_EXPIRY, sql_version() + 1);
        for slot in 0..2 {
            for age in [-1, 4, 6] {
                let expiry = NOW - time::Duration::minutes(age);
                let mut pair = [Some(newer.clone()), Some(newer.clone())];
                pair[slot] = Some(ownership::Row {
                    version: None,
                    held_until: None,
                    expires_at: expiry,
                    ..claim("previous", FAR_EXPIRY, sql_version())
                });
                let holder = blocking_claim(pair, NOW)?;
                assert_eq!(holder.is_some(), age < 5);
                if let Some(holder) = holder {
                    assert_eq!(holder.claim_name, ownership::NAMES[slot]);
                    assert_eq!(holder.owner_id, "previous");
                    assert_eq!(holder.expires_at, expiry);
                }
            }
        }
        Ok(())
    }

    #[test]
    fn expired_claims_block_for_the_transaction_lifetime() -> Result<()> {
        for age in [4, 5, 6] {
            let old = claim("old", NOW - time::Duration::minutes(age), sql_version());
            let holder = blocking_claim([None, Some(old)], NOW)?;
            let rows = UpgradeRows {
                claim: holder.clone(),
                ..UpgradeRows::unprepared(NOW, vec![])
            };
            assert_eq!(
                crate::finish_wait(&UpgradeView::new(&rows, 0), NOW),
                holder.clone().map(crate::FinishWait::Claim)
            );
            assert_eq!(
                holder.map(|h| h.owner_id),
                (age < 5).then(|| "old".to_owned())
            );
        }
        Ok(())
    }
}

#[cfg(all(test, feature = "dsql-integration"))]
mod live;
