//! Shard ownership and routing generation on DSQL. A marked lease uses a
//! separate expiry so an earlier node never sees a takeover opportunity.

use std::sync::{
    OnceLock,
    atomic::{AtomicBool, Ordering},
};

use anyhow::{Context, Result, anyhow, bail};
use async_trait::async_trait;
use sqlx::PgConnection;
use time::OffsetDateTime;
use tokeira_types::{
    GenerationCounter, IncarnationId, ShardEpoch, ShardId,
    data_version::{DATA_VERSION, DataVersion},
};
use tracing::instrument;
use uuid::Uuid;

use crate::{
    BundleLease, ControlRepository, DbClass, FailedTake, FinishWrite, GenerationAdvanceResult,
    LeaseOutcome, LeaseRepository, NodeSighting, SightingWrite, UpgradeRows,
};

use super::{DsqlRunRepository, epoch_from_sql, epoch_to_sql};
use crate::{
    dsql::{
        EMBEDDED_OWNER, MigrationRunner, OwnershipClaim, SchemaCompatibilityError, TOKEIRAD_OWNER,
        convert, in_operation,
    },
    lease::{
        AUTOSCALER_LEASE_BUNDLE, FAR_EXPIRY, FREE_SINCE, LeaseWarnings, RELEASED_OWNER,
        RenewalUnanswered, renewal_answer,
    },
};

mod upgrade;

// Only a change of ownership writes epoch, a key column through
// idx_shard_lease_epoch. Refresh and renewal must leave fenced writes alone.
// Older nodes see a far expiry and a non-null owner even after a release.
pub(super) const INSERT_LEASE: &str =
    "INSERT INTO shard_lease (shard_id, owner, epoch, lease_expiry, held_until, data_version, node_endpoint)
     VALUES ($1, $2, 1, $6, $3, $4, $5)
     ON CONFLICT (shard_id) DO NOTHING
     RETURNING epoch";

// The version predicate bounds the stored value, so assigning $4 cannot lower it.
pub(super) const REFRESH_LEASE: &str = "UPDATE shard_lease
     SET lease_expiry = $7, held_until = $3, data_version = $4, node_endpoint = $5
     WHERE shard_id = $1 AND owner = $2 AND COALESCE(data_version, 0) <= $4
       AND COALESCE(held_until, lease_expiry) > $6
     RETURNING epoch";

// The predicate also makes $4 the maximum on every successful takeover.
pub(super) const TAKE_OVER_LEASE: &str = "UPDATE shard_lease
     SET owner = $2, epoch = epoch + 1, lease_expiry = $7, held_until = $3, data_version = $4, node_endpoint = $5
     WHERE shard_id = $1 AND COALESCE(data_version, 0) <= $4
       AND (owner IS NULL OR COALESCE(held_until, lease_expiry) <= $6)
     RETURNING epoch";

pub(super) const RENEW_LEASE: &str = "UPDATE shard_lease
     SET held_until = $3, node_endpoint = $4
     WHERE shard_id = $1 AND owner = $2 AND epoch = $5";

// A standalone start can retire a previous release's lease by its recorded
// owner. Replace that name and stamp both dates even on an unmarked row.
// Otherwise its holder could refresh, or an older node could take it later.
pub(super) const RELEASE_LEASE: &str = "UPDATE shard_lease
     SET owner = $5, epoch = epoch + 1, lease_expiry = $6, held_until = $7,
         data_version = CASE WHEN COALESCE(data_version, 0) < $4 THEN $4 ELSE data_version END,
         node_endpoint = NULL
     WHERE shard_id = $1 AND owner = $2 AND epoch = $3
     RETURNING epoch";

// Whether that release raises the mark, for the same parameters. A lease that the release
// before has marked counts: with the higher mark its nodes can never take the shard again.
const RELEASE_RAISES_MARK: &str = "SELECT COALESCE(data_version, 0) < $4 FROM shard_lease
     WHERE shard_id = $1 AND owner = $2 AND epoch = $3";

// Either release can lead the autoscaler, including before schema preparation.
const AUTOSCALER_INSERT_LEASE: &str =
    "INSERT INTO shard_lease (shard_id, owner, epoch, lease_expiry, node_endpoint)
     VALUES ($1, $2, 1, $3, $4)
     ON CONFLICT (shard_id) DO NOTHING
     RETURNING epoch";

const AUTOSCALER_REFRESH_LEASE: &str = "UPDATE shard_lease
     SET lease_expiry = $3, node_endpoint = $4
     WHERE shard_id = $1 AND owner = $2 AND lease_expiry > $5
     RETURNING epoch";

const AUTOSCALER_TAKE_OVER_LEASE: &str = "UPDATE shard_lease
     SET owner = $2, epoch = epoch + 1, lease_expiry = $3, node_endpoint = $4
     WHERE shard_id = $1 AND (owner IS NULL OR lease_expiry <= $5)
     RETURNING epoch";

const AUTOSCALER_RENEW_LEASE: &str = "UPDATE shard_lease
     SET lease_expiry = $3, node_endpoint = $4
     WHERE shard_id = $1 AND owner = $2 AND epoch = $5";

const AUTOSCALER_RELEASE_LEASE: &str = "UPDATE shard_lease
     SET owner = NULL, epoch = epoch + 1, node_endpoint = NULL
     WHERE shard_id = $1 AND owner = $2 AND epoch = $3
     RETURNING epoch";

/// A controller can start before either column exists. The schema only grows,
/// so a positive answer lasts for the life of this repository.
pub(in crate::dsql) async fn has_lease_columns(
    connection: &mut PgConnection,
) -> Result<bool, sqlx::Error> {
    sqlx::query_scalar(
        "SELECT count(*) = 2 FROM information_schema.columns
        WHERE table_schema = current_schema() AND table_name = 'shard_lease'
          AND column_name IN ('held_until', 'data_version')",
    )
    .fetch_one(connection)
    .await
}

type LeaseRow = (
    Uuid,
    Option<String>,
    i64,
    OffsetDateTime,
    Option<String>,
    i32,
);

/// Startup probes also need the real expiry of rows whose shard encoding
/// the current router does not recognize.
pub(in crate::dsql) async fn read_leases(
    connection: &mut PgConnection,
    prepared: bool,
) -> Result<Vec<LeaseRow>, sqlx::Error> {
    let statement = if prepared {
        "SELECT shard_id, owner, epoch, COALESCE(held_until, lease_expiry), node_endpoint, COALESCE(data_version, 0) FROM shard_lease"
    } else {
        "SELECT shard_id, owner, epoch, lease_expiry, node_endpoint, 0 FROM shard_lease"
    };
    sqlx::query_as(statement).fetch_all(connection).await
}

fn decode_leases(rows: Vec<LeaseRow>) -> Result<Vec<BundleLease>> {
    let mut leases = Vec::with_capacity(rows.len());
    for (shard_uuid, owner, epoch, lease_until, endpoint, version) in rows {
        let bundle_id = match DsqlRunRepository::shard_id_from_uuid(shard_uuid) {
            Ok(id) => id,
            Err(_) => {
                // Row written by a previous code version with a different
                // UUID encoding. Skip it — try_acquire_bundle will overwrite
                // it via the ON CONFLICT + expiry-based UPDATE path.
                tracing::debug!(
                    %shard_uuid,
                    "skipping shard_lease row with unrecognized UUID encoding"
                );
                continue;
            }
        };
        leases.push(BundleLease {
            bundle_id,
            owner_node_id: owner,
            epoch: epoch_from_sql(epoch)?,
            lease_until,
            data_version: DataVersion(convert::u32_from_i32(version, "shard_lease.data_version")?),
            node_endpoint: endpoint,
        });
    }
    Ok(leases)
}

fn sql_version() -> i32 {
    i32::try_from(DATA_VERSION.0).expect("data version fits a DSQL integer")
}

/// An acquisition statement's failure, as a serialization conflict or with the
/// statement's own context.
fn acquire_error(err: sqlx::Error, failure: &'static str) -> anyhow::Error {
    if DsqlRunRepository::is_serialization_failure(&err) {
        anyhow!(err).context("DSQL serialization conflict during lease acquire")
    } else {
        anyhow::Error::from(err).context(failure)
    }
}

// A competing commit can win at any statement, including COMMIT. Each
// repeat needs a new snapshot to see the winner and fresh times to judge
// expiry. Keep the same control permit inside the node's one answer timeout.
trait LeaseTake {
    async fn acquire(
        &mut self,
        duration: time::Duration,
        mut now: impl FnMut() -> OffsetDateTime,
    ) -> Result<LeaseOutcome> {
        retry_serialization!(upgrade::CONFLICT_RETRIES, {
            let at = now();
            self.attempt(at, at + duration).await
        })
    }

    async fn attempt(
        &mut self,
        app_now: OffsetDateTime,
        new_expiry: OffsetDateTime,
    ) -> Result<LeaseOutcome>;
}

struct Take<'a> {
    repo: &'a DsqlRunRepository,
    permit: crate::dsql::connection::DsqlPermit,
    shard: ShardId,
    owner: String,
    node_endpoint: String,
}

impl LeaseTake for Take<'_> {
    async fn attempt(
        &mut self,
        app_now: OffsetDateTime,
        new_expiry: OffsetDateTime,
    ) -> Result<LeaseOutcome> {
        let shard = self.shard;
        let shard_uuid = DsqlRunRepository::shard_id_to_uuid(shard);
        let mut tx = self.permit.begin().await?;

        let autoscaler = shard == AUTOSCALER_LEASE_BUNDLE;
        if !autoscaler && let Err(error) = self.repo.upgrade.require_complete(&mut tx).await {
            tx.rollback().await?;
            return Err(error);
        }
        let statements = if autoscaler {
            [
                AUTOSCALER_INSERT_LEASE,
                AUTOSCALER_REFRESH_LEASE,
                AUTOSCALER_TAKE_OVER_LEASE,
            ]
        } else {
            [INSERT_LEASE, REFRESH_LEASE, TAKE_OVER_LEASE]
        };
        let mut acquired = None;
        let mut insert_rows_affected = 0;
        for (index, (statement, failure)) in statements
            .into_iter()
            .zip([
                "failed to insert shard lease",
                "failed to refresh shard lease",
                "failed to take over shard lease",
            ])
            .enumerate()
        {
            // An old offer can wait behind recoveries until a standalone
            // writer's lease looks abandoned. Only a takeover can displace
            // it. Read both claims without locking them in this snapshot.
            // Concurrent takes still contend on the shard's epoch.
            if statement == TAKE_OVER_LEASE && self.repo.upgrade.own.get().is_none() {
                match upgrade::placement_claim(&mut tx, true).await {
                    Ok(None) => {}
                    Ok(Some(_)) => break,
                    Err(error) => {
                        tx.rollback().await?;
                        return Err(error.context("failed to read who holds the store"));
                    }
                }
            }
            let mut query = sqlx::query_as::<_, (i64,)>(statement)
                .bind(shard_uuid)
                .bind(&self.owner)
                .bind(new_expiry);
            if !autoscaler {
                query = query.bind(sql_version());
            }
            query = query.bind(&self.node_endpoint);
            if index != 0 {
                query = query.bind(app_now);
            }
            if !autoscaler {
                query = query.bind(FAR_EXPIRY);
            }
            match query.fetch_optional(&mut *tx).await {
                Ok(None) => continue,
                Ok(row) => {
                    acquired = row;
                    insert_rows_affected = u64::from(index == 0);
                    break;
                }
                Err(err) => {
                    tx.rollback().await?;
                    return Err(acquire_error(err, failure));
                }
            }
        }

        let outcome = match acquired {
            Some((epoch,)) => interpret_acquire(
                insert_rows_affected,
                1 - insert_rows_affected,
                Some(epoch),
                None,
            )?,
            None => {
                let read = if autoscaler {
                    "SELECT owner, epoch, 0 FROM shard_lease WHERE shard_id = $1"
                } else {
                    "SELECT owner, epoch, COALESCE(data_version, 0) FROM shard_lease WHERE shard_id = $1"
                };
                let row = sqlx::query_as::<_, (Option<String>, i64, i32)>(read)
                    .bind(shard_uuid)
                    .fetch_optional(&mut *tx)
                    .await
                    .context("failed to read rejected shard lease holder")?;
                let rejected_row = row.map(|(owner, epoch, version)| {
                    if version > sql_version() {
                        self.repo
                            .upgrade
                            .warnings
                            .newer_version(shard, i64::from(version));
                    }
                    (owner.unwrap_or_default(), epoch)
                });
                interpret_acquire(0, 0, None, rejected_row)?
            }
        };

        #[cfg(all(test, feature = "dsql-integration"))]
        if matches!(outcome, LeaseOutcome::Acquired { .. }) {
            super::pause_point::reached(super::pause_point::PauseKey::Acquisition(shard)).await;
        }

        match outcome {
            LeaseOutcome::Acquired { .. } => match tx.commit().await {
                Ok(()) => Ok(outcome),
                Err(err) if DsqlRunRepository::is_serialization_failure(&err) => {
                    Err(anyhow!(err)).context("DSQL serialization conflict during lease acquire")
                }
                Err(err) => Err(err).context("failed to commit shard lease acquire"),
            },
            LeaseOutcome::Rejected { .. } => {
                tx.rollback().await?;
                Ok(outcome)
            }
            LeaseOutcome::Renewed { .. } => {
                tx.rollback().await?;
                bail!("acquire interpretation unexpectedly returned renewed outcome");
            }
        }
    }
}

/// The same repository serves all concurrent shard offers in a runtime.
#[derive(Debug, Default)]
pub(in crate::dsql) struct LeaseUpgrade {
    complete: AtomicBool,
    tables_ready: AtomicBool,
    recording: tokio::sync::Mutex<()>,
    own: OnceLock<OwnershipClaim>,
    warnings: LeaseWarnings,
    report_warnings: upgrade::ReportWarnings,
}

impl LeaseUpgrade {
    /// A committed migration never disappears. Share positive observations
    /// with the next take even when a different repository did the recording.
    fn snapshot_committed(&self, rows: &UpgradeRows) {
        if rows.prepared {
            self.tables_ready.store(true, Ordering::Relaxed);
        }
        if rows.recorded {
            self.complete.store(true, Ordering::Release);
        }
    }

    /// Defer even acquiring a control connection until this offer wins
    /// the right to record and the prefix still needs verification.
    pub(in crate::dsql) async fn prepare(
        &self,
        record: impl Future<Output = Result<()>>,
    ) -> Result<()> {
        if self.complete.load(Ordering::Acquire) {
            return Ok(());
        }
        // Concurrent offers share one recorder. Cancellation and refusals
        // leave the next offer free to retry with a fresh snapshot.
        let _only = self.recording.lock().await;
        if !self.complete.load(Ordering::Acquire) {
            record.await?;
            self.complete.store(true, Ordering::Release);
        }
        Ok(())
    }

    async fn require_complete(&self, tx: &mut PgConnection) -> Result<()> {
        if self.complete.load(Ordering::Acquire) {
            return Ok(());
        }
        // Startup verified the contiguous prefix and publication is atomic.
        // Only positive observations survive this transaction: the ledger
        // can grow while a failed take is waiting to be offered again.
        let version: Option<i32> =
            sqlx::query_scalar("SELECT version FROM schema_version ORDER BY version DESC LIMIT 1")
                .fetch_optional(tx)
                .await?;
        let current = convert::u32_from_i32(version.unwrap_or_default(), "schema_version.version")?;
        check_prefix(
            current,
            MigrationRunner::compatibility_contract().target_version,
        )?;
        self.complete.store(true, Ordering::Release);
        Ok(())
    }
}

/// Only a complete release prefix permits a mark of this release.
pub(in crate::dsql) fn check_prefix(
    current: u32,
    target: u32,
) -> Result<(), SchemaCompatibilityError> {
    if current < target {
        return Err(SchemaCompatibilityError::MigrationRequired { current, target });
    }
    Ok(())
}

impl DsqlRunRepository {
    /// Embedded visibility maintenance has its own connection budget. Refuse
    /// it alongside any live shard or standalone owner, even during handover.
    /// This observation cannot prevent another process starting afterwards.
    pub async fn live_writer_leases(&self) -> Result<u64> {
        in_operation(tracing::debug_span!("dsql.live_writer_leases"), async {
            let mut permit = self.director.acquire(DbClass::Read).await?;
            let mut tx = permit.begin_read_only().await?;
            let shards: i64 = sqlx::query_scalar(
                "SELECT count(*) FROM shard_lease WHERE owner IS NOT NULL AND COALESCE(held_until, lease_expiry) > now()",
            ).fetch_one(&mut *tx).await?;
            let claims: i64 = sqlx::query_scalar(
                "SELECT count(*) FROM tokeira_control_lease WHERE claim_name IN ($1,$2) AND owner_id IS NOT NULL AND COALESCE(held_until, expires_at) > now()",
            ).bind(TOKEIRAD_OWNER).bind(EMBEDDED_OWNER).fetch_one(&mut *tx).await?;
            tx.commit().await?;
            Ok(u64::try_from(shards)? + u64::try_from(claims)?)
        })
        .await
    }

    /// Install the serving process's fence once, after quiescence and
    /// before handing the repository to any runtime worker.
    pub fn set_ownership_claim(&self, claim: OwnershipClaim) -> Result<()> {
        self.upgrade
            .own
            .set(claim)
            .map_err(|_| anyhow!("DSQL ownership claim already installed"))
    }
}

#[async_trait]
impl LeaseRepository for DsqlRunRepository {
    async fn prepare_to_take(&self) -> Result<()> {
        self.upgrade
            .prepare(in_operation(
                tracing::debug_span!("dsql.record_prepared"),
                async {
                    record_dsql_operation!(self, "record_prepared", None, {
                        let mut permit = self.director.acquire(DbClass::Control).await?;
                        MigrationRunner::embedded()
                            .record_with(&mut permit, self.upgrade.own.get())
                            .await?;
                        Ok(())
                    })
                },
            ))
            .await
    }

    fn bundle_lease_duration(&self) -> Option<time::Duration> {
        Some(self.lease_duration)
    }

    #[instrument(name = "dsql.try_acquire_bundle", skip(self), fields(shard_id = bundle.0, owner = %owner))]
    async fn try_acquire_bundle(
        &self,
        bundle: ShardId,
        owner: String,
        node_endpoint: String,
    ) -> Result<LeaseOutcome> {
        record_scoped_dsql_operation!(self, "try_acquire_bundle", Some(bundle), {
            let permit = self.director.acquire(DbClass::Control).await?;
            Take {
                repo: self,
                permit,
                shard: bundle,
                owner,
                node_endpoint,
            }
            .acquire(self.lease_duration, OffsetDateTime::now_utc)
            .await
        })
    }

    #[instrument(name = "dsql.renew_bundle", skip(self), fields(shard_id = bundle.0, owner = %owner, epoch = epoch.0))]
    async fn renew_bundle(
        &self,
        bundle: ShardId,
        owner: String,
        epoch: ShardEpoch,
        node_endpoint: String,
        deadline: Option<tokio::time::Instant>,
    ) -> Result<LeaseOutcome> {
        record_scoped_dsql_operation!(self, "renew_bundle", Some(bundle), {
            let caller_epoch = epoch_to_sql(epoch)?;
            let shard_uuid = Self::shard_id_to_uuid(bundle);
            // Taken before the wait for a connection, which may be long: the
            // renewer counts its lease from the start of the renewal too, so
            // the lease never ends before the renewer thinks it does.
            let new_expiry = OffsetDateTime::now_utc() + self.lease_duration;

            let mut permit = match deadline {
                Some(deadline) => self.director.acquire_control(deadline).await?,
                None => self.director.acquire(DbClass::Control).await?,
            };
            // The store's time to answer begins here, with the connection in
            // hand, so a long line costs a renewal none of it.
            let answer = renewal_answer(deadline, async {
                let mut tx = permit.begin().await?;

                // One conditional update, which writes no key column and reads
                // nothing `FOR UPDATE`, so it aborts none of the owner's fenced
                // writes. A takeover updates the same row, so DSQL commits at
                // most one of the two (`bundle-lease-fence`).
                let statement = if bundle == AUTOSCALER_LEASE_BUNDLE {
                    AUTOSCALER_RENEW_LEASE
                } else {
                    RENEW_LEASE
                };
                let renewed = match sqlx::query(statement)
                    .bind(shard_uuid)
                    .bind(&owner)
                    .bind(new_expiry)
                    .bind(&node_endpoint)
                    .bind(caller_epoch)
                    .execute(&mut *tx)
                    .await
                {
                    Ok(result) => result.rows_affected(),
                    Err(err) if Self::is_serialization_failure(&err) => {
                        tx.rollback().await?;
                        return Err(anyhow!(err))
                            .context("DSQL serialization conflict during lease renewal");
                    }
                    Err(err) => {
                        tx.rollback().await?;
                        return Err(err).context("failed to update shard lease renewal");
                    }
                };
                if renewed == 1 {
                    return match tx.commit().await {
                        Ok(()) => Ok(LeaseOutcome::Renewed { epoch }),
                        Err(err) if Self::is_serialization_failure(&err) => Err(anyhow!(err))
                            .context("DSQL serialization conflict during lease renewal"),
                        Err(err) => Err(err).context("failed to commit shard lease renewal"),
                    };
                }

                let row = sqlx::query_as::<_, (Option<String>, i64)>(
                    "SELECT owner, epoch FROM shard_lease WHERE shard_id = $1",
                )
                .bind(shard_uuid)
                .fetch_optional(&mut *tx)
                .await
                .context("failed to read shard lease for renewal")?;
                tx.rollback().await?;
                match decide_renew(
                    row.as_ref()
                        .map(|(owner, epoch)| (owner.as_deref().unwrap_or(""), *epoch)),
                    &owner,
                    caller_epoch,
                )? {
                    RenewDecision::Reject {
                        current_owner,
                        current_epoch,
                    } => Ok(LeaseOutcome::Rejected {
                        current_owner,
                        current_epoch,
                    }),
                    RenewDecision::Renew => bail!(
                        "the renewal of {bundle:?} changed no row, yet the lease names its owner at its epoch"
                    ),
                }
            })
            .await;
            if answer
                .as_ref()
                .is_err_and(|error| error.is::<RenewalUnanswered>())
            {
                // The next renewal must not meet the same silence.
                permit.mark_bad();
            }
            answer
        })
    }

    #[instrument(name = "dsql.list_bundle_leases", skip(self))]
    async fn list_bundle_leases(&self) -> Result<Vec<BundleLease>> {
        record_scoped_dsql_operation!(self, "list_bundle_leases", None, {
            let mut permit = self.director.acquire(DbClass::Control).await?;
            // The probe, fallback and commit share a snapshot. A catalog
            // conflict invalidates that entire snapshot, even on a read.
            retry_serialization!(upgrade::CONFLICT_RETRIES, {
                let rows = if self.lease_columns_ready.load(Ordering::Relaxed) {
                    read_leases(permit.connection()?, true)
                        .await
                        .context("failed to list shard leases")?
                } else {
                    // A first mark between separate reads could expose the date in 2200.
                    let mut tx = permit.begin_read_only().await?;
                    let prepared = has_lease_columns(&mut tx).await?;
                    let rows = read_leases(&mut tx, prepared)
                        .await
                        .context("failed to list shard leases")?;
                    tx.commit().await?;
                    if prepared {
                        self.lease_columns_ready.store(true, Ordering::Relaxed);
                    }
                    rows
                };

                decode_leases(rows)
            })
        })
    }

    #[instrument(name = "dsql.relinquish_bundle", skip(self), fields(shard_id = bundle.0, owner = %owner, epoch = epoch.0))]
    async fn relinquish_bundle(
        &self,
        bundle: ShardId,
        owner: String,
        epoch: ShardEpoch,
    ) -> Result<LeaseOutcome> {
        record_scoped_dsql_operation!(self, "relinquish_bundle", Some(bundle), {
            let shard_uuid = Self::shard_id_to_uuid(bundle);
            let caller_epoch = epoch_to_sql(epoch)?;
            let mut permit = self.director.acquire(DbClass::Control).await?;
            let mut tx = permit.begin().await?;
            let autoscaler = bundle == AUTOSCALER_LEASE_BUNDLE;
            if !autoscaler && !self.upgrade.complete.load(Ordering::Acquire) {
                let raises: Option<bool> = sqlx::query_scalar(RELEASE_RAISES_MARK)
                    .bind(shard_uuid)
                    .bind(&owner)
                    .bind(caller_epoch)
                    .bind(sql_version())
                    .fetch_optional(&mut *tx)
                    .await?;
                if raises == Some(true)
                    && let Err(error) = self.upgrade.require_complete(&mut tx).await
                {
                    tx.rollback().await?;
                    return Err(error);
                }
            }
            let statement = if autoscaler {
                AUTOSCALER_RELEASE_LEASE
            } else {
                RELEASE_LEASE
            };
            let mut query = sqlx::query_as::<_, (i64,)>(statement)
                .bind(shard_uuid)
                .bind(&owner)
                .bind(caller_epoch);
            if !autoscaler {
                query = query
                    .bind(sql_version())
                    .bind(RELEASED_OWNER)
                    .bind(FAR_EXPIRY)
                    .bind(FREE_SINCE);
            }
            let row = query
                .fetch_optional(&mut *tx)
                .await
                .context("failed to relinquish shard lease")?;

            if let Some((new_epoch,)) = row {
                #[cfg(all(test, feature = "dsql-integration"))]
                super::pause_point::reached(super::pause_point::PauseKey::Release(bundle)).await;
                tx.commit().await?;
                return Ok(LeaseOutcome::Acquired {
                    epoch: epoch_from_sql(new_epoch)?,
                });
            }

            let current = sqlx::query_as::<_, (Option<String>, i64)>(
                "SELECT owner, epoch FROM shard_lease WHERE shard_id = $1",
            )
            .bind(shard_uuid)
            .fetch_optional(&mut *tx)
            .await
            .context("failed to read rejected shard lease holder after relinquish")?;
            tx.rollback().await?;
            let (current_owner, current_epoch) = current.unwrap_or((None, 0));
            Ok(LeaseOutcome::Rejected {
                current_owner: current_owner.unwrap_or_default(),
                current_epoch: epoch_from_sql(current_epoch)?,
            })
        })
    }
}

#[async_trait]
impl ControlRepository for DsqlRunRepository {
    #[instrument(level = "debug", name = "dsql.placement_claim", skip(self))]
    async fn placement_claim(&self) -> Result<Option<crate::ClaimHolder>> {
        record_scoped_dsql_operation!(self, "placement_claim", None, {
            let mut permit = self.director.acquire(DbClass::Control).await?;
            upgrade::placement_claim(permit.connection()?, true).await
        })
    }

    #[instrument(level = "debug", name = "dsql.upgrade_rows", skip(self))]
    async fn upgrade_rows(&self) -> Result<UpgradeRows> {
        record_scoped_dsql_operation!(self, "upgrade_rows", None, {
            let mut permit = self.director.acquire(DbClass::Control).await?;
            retry_serialization!(upgrade::CONFLICT_RETRIES, {
                upgrade::snapshot(self, &mut permit).await
            })
        })
    }

    #[instrument(level = "debug", name = "dsql.upgrade_finished", skip(self))]
    async fn upgrade_finished(&self) -> Result<bool> {
        record_scoped_dsql_operation!(self, "upgrade_finished", None, {
            let mut permit = self.director.acquire(DbClass::Control).await?;
            retry_serialization!(upgrade::CONFLICT_RETRIES, {
                upgrade::finished(permit.connection()?).await
            })
        })
    }

    async fn record_upgrade_finished(&self) -> Result<FinishWrite> {
        record_dsql_operation!(self, "record_upgrade_finished", None, {
            // A deadline may drop the statement before the reply. Track
            // each attempt so its checkout is settled before reuse.
            upgrade::retry(|| {
                in_operation(
                    tracing::debug_span!("dsql.record_upgrade_finished"),
                    async {
                        let mut permit = self.director.acquire(DbClass::Control).await?;
                        upgrade::finish(permit.connection()?).await
                    },
                )
            })
            .await
        })
    }

    async fn record_sighting(
        &self,
        sighting: &NodeSighting,
        failures: &[FailedTake],
    ) -> Result<SightingWrite> {
        let entered = tokio::time::Instant::now();
        record_dsql_operation!(self, "record_sighting", None, {
            // Each attempt takes a connection of its own, so each is an
            // operation of its own: a refused attempt's connection is settled
            // before anyone uses it again, the next attempt included.
            upgrade::retry(|| {
                in_operation(tracing::debug_span!("dsql.record_sighting"), async {
                    let mut permit = self.director.acquire(DbClass::Control).await?;
                    let mut tx = permit.begin().await?;
                    let result = upgrade::record(&mut tx, sighting, failures, entered).await?;
                    tx.commit().await?;
                    Ok(result)
                })
            })
            .await
        })
    }

    async fn clear_take_failures(&self, shard: ShardId, owner: IncarnationId) -> Result<()> {
        record_dsql_operation!(self, "clear_take_failures", Some(shard), {
            // One operation for each attempt, as in `record_sighting`.
            upgrade::retry(|| {
                in_operation(tracing::debug_span!("dsql.clear_take_failures"), async {
                    let mut permit = self.director.acquire(DbClass::Control).await?;
                    let mut tx = permit.begin().await?;
                    upgrade::clear(&mut tx, shard, owner).await?;
                    tx.commit().await?;
                    Ok(())
                })
            })
            .await
        })
    }

    #[instrument(level = "debug", name = "dsql.forget_old_sightings", skip(self))]
    async fn forget_old_sightings(&self) -> Result<()> {
        record_scoped_dsql_operation!(self, "forget_old_sightings", None, {
            // A competing sweep must never abort a reservation. The single
            // statement has its own transaction and can wait for the next sweep.
            let mut permit = self.director.acquire(DbClass::Control).await?;
            match sqlx::query("DELETE FROM node_sighting WHERE heard_at < now() - INTERVAL '1 day'")
                .execute(permit.connection()?)
                .await
            {
                Ok(_) => Ok(()),
                Err(err) if Self::is_serialization_failure(&err) => Ok(()),
                Err(err) => Err(err.into()),
            }
        })
    }

    #[instrument(name = "dsql.advance_generation", skip(self), fields(expected = expected.0))]
    async fn advance_generation(
        &self,
        expected: GenerationCounter,
    ) -> Result<GenerationAdvanceResult> {
        record_scoped_dsql_operation!(self, "advance_generation", None, {
            let expected = convert::i64_from_u64(expected.0, "routing_generation.generation")?;
            let mut permit = self.director.acquire(DbClass::Control).await?;
            let row = sqlx::query_as::<_, (i64,)>(
                "UPDATE routing_generation
             SET generation = generation + 1,
                 updated_at = now()
             WHERE id = 1 AND generation = $1
             RETURNING generation",
            )
            .bind(expected)
            .fetch_optional(permit.connection()?)
            .await
            .context("failed to advance routing generation")?;

            match row {
                Some((generation,)) => Ok(GenerationAdvanceResult::Advanced(GenerationCounter(
                    convert::u64_from_i64(generation, "routing_generation.generation")?,
                ))),
                // Read on the connection this operation holds: see
                // `read_generation`.
                None => Ok(GenerationAdvanceResult::Conflict(
                    read_generation(permit.connection()?).await?,
                )),
            }
        })
    }

    #[instrument(name = "dsql.current_generation", skip(self))]
    async fn current_generation(&self) -> Result<GenerationCounter> {
        record_scoped_dsql_operation!(self, "current_generation", None, {
            let mut permit = self.director.acquire(DbClass::Control).await?;
            read_generation(permit.connection()?).await
        })
    }
}

/// Read the routing generation on a connection the caller already holds.
///
/// A conditional update that loses its race reports the current value, and it
/// reads that value here, on its own connection. It must not take a second
/// connection for the read: once every connection is held by an operation that
/// waits for a second, none ever frees.
async fn read_generation(connection: &mut PgConnection) -> Result<GenerationCounter> {
    let (generation,) =
        sqlx::query_as::<_, (i64,)>("SELECT generation FROM routing_generation WHERE id = 1")
            .fetch_one(connection)
            .await
            .context("failed to read routing generation")?;
    Ok(GenerationCounter(convert::u64_from_i64(
        generation,
        "routing_generation.generation",
    )?))
}

#[derive(Debug, PartialEq, Eq)]
pub(super) enum RenewDecision {
    Renew,
    Reject {
        current_owner: String,
        current_epoch: ShardEpoch,
    },
}

pub(super) fn interpret_acquire(
    insert_rows_affected: u64,
    update_rows_affected: u64,
    acquired_epoch: Option<i64>,
    rejected_row: Option<(String, i64)>,
) -> Result<LeaseOutcome> {
    // The lease acquire SQL is split into INSERT and UPDATE for portability.
    // These row-count combinations are the contract that maps SQL effects back
    // into the storage trait's semantic outcome.
    match (insert_rows_affected, update_rows_affected) {
        (1, 0) => {
            let epoch = acquired_epoch
                .map(epoch_from_sql)
                .transpose()?
                .ok_or_else(|| anyhow!("acquired shard lease epoch was not returned"))?;
            if epoch != ShardEpoch(1) {
                bail!("new shard lease returned unexpected epoch {}", epoch.0);
            }
            Ok(LeaseOutcome::Acquired { epoch })
        }
        (0, 1) => {
            let epoch = acquired_epoch
                .map(epoch_from_sql)
                .transpose()?
                .ok_or_else(|| anyhow!("updated shard lease epoch was not returned"))?;
            Ok(LeaseOutcome::Acquired { epoch })
        }
        (0, 0) => {
            let (current_owner, current_epoch) =
                rejected_row.ok_or_else(|| anyhow!("rejected shard lease holder was not found"))?;
            Ok(LeaseOutcome::Rejected {
                current_owner,
                current_epoch: epoch_from_sql(current_epoch)?,
            })
        }
        _ => bail!(
            "invalid shard lease acquire row counts: insert={insert_rows_affected}, update={update_rows_affected}"
        ),
    }
}

pub(super) fn decide_renew(
    row: Option<(&str, i64)>,
    caller_owner: &str,
    caller_epoch: i64,
) -> Result<RenewDecision> {
    // Renewal is stricter than acquire: only the current owner at the exact
    // epoch can extend a lease. Expired-takeover behavior belongs to acquire.
    let Some((current_owner, current_epoch)) = row else {
        return Ok(RenewDecision::Reject {
            current_owner: String::new(),
            current_epoch: ShardEpoch::ZERO,
        });
    };
    if current_owner == caller_owner && current_epoch == caller_epoch {
        return Ok(RenewDecision::Renew);
    }
    Ok(RenewDecision::Reject {
        current_owner: current_owner.to_owned(),
        current_epoch: epoch_from_sql(current_epoch)?,
    })
}

#[cfg(test)]
mod tests {
    use super::{
        INSERT_LEASE, LeaseOutcome, LeaseTake, REFRESH_LEASE, RELEASE_LEASE, RELEASE_RAISES_MARK,
        RENEW_LEASE, ShardEpoch, TAKE_OVER_LEASE, acquire_error, interpret_acquire,
    };
    use crate::dsql::{control_lease::tests::Conflict, previous_release};

    #[tokio::test]
    async fn a_conflicting_take_reads_the_winner_on_a_fresh_attempt() {
        let first = time::OffsetDateTime::UNIX_EPOCH;
        let second = first + time::Duration::SECOND;
        let mut times = [first, second].into_iter();
        struct Attempts(Vec<(time::OffsetDateTime, time::OffsetDateTime)>);
        impl LeaseTake for Attempts {
            async fn attempt(
                &mut self,
                now: time::OffsetDateTime,
                expires: time::OffsetDateTime,
            ) -> anyhow::Result<LeaseOutcome> {
                self.0.push((now, expires));
                if self.0.len() == 1 {
                    return Err(acquire_error(
                        sqlx::Error::Database(Box::new(Conflict)),
                        "take",
                    ));
                }
                interpret_acquire(0, 0, None, Some(("winner".into(), 7)))
            }
        }
        let mut attempts = Attempts(Vec::new());
        let lease = time::Duration::seconds(30);
        let result = attempts
            .acquire(lease, || times.next().unwrap())
            .await
            .unwrap();
        assert_eq!(
            attempts.0,
            [(first, first + lease), (second, second + lease)]
        );
        assert_eq!(
            result,
            LeaseOutcome::Rejected {
                current_owner: "winner".into(),
                current_epoch: ShardEpoch(7)
            }
        );
    }

    #[test]
    fn autoscaler_statements_match_the_previous_release() {
        assert_eq!(
            super::AUTOSCALER_INSERT_LEASE,
            previous_release::INSERT_LEASE
        );
        assert_eq!(
            super::AUTOSCALER_REFRESH_LEASE,
            previous_release::REFRESH_LEASE
        );
        assert_eq!(
            super::AUTOSCALER_TAKE_OVER_LEASE,
            previous_release::TAKE_OVER_LEASE
        );
        assert_eq!(super::AUTOSCALER_RENEW_LEASE, previous_release::RENEW_LEASE);
        assert_eq!(
            super::AUTOSCALER_RELEASE_LEASE,
            previous_release::RELEASE_LEASE
        );
    }

    /// The columns an update's `SET` clause writes.
    fn set_clause(statement: &str) -> &str {
        let set = statement.find("SET").expect("an update has a SET clause");
        let condition = statement
            .find("WHERE")
            .expect("an update has a WHERE clause");
        &statement[set..condition]
    }

    // Feature: bundle-lease-fence, Property 5: Only a change of ownership writes the epoch
    #[test]
    fn only_a_change_of_ownership_writes_the_epoch() {
        for statement in [REFRESH_LEASE, RENEW_LEASE] {
            assert!(
                !set_clause(statement).contains("epoch"),
                "a refresh or a renewal writes the epoch: {statement}"
            );
        }
        for statement in [TAKE_OVER_LEASE, RELEASE_LEASE] {
            assert!(
                set_clause(statement).contains("epoch = epoch + 1"),
                "a change of ownership leaves the epoch: {statement}"
            );
        }
        assert!(INSERT_LEASE.contains(
            "(shard_id, owner, epoch, lease_expiry, held_until, data_version, node_endpoint)"
        ));
        assert!(INSERT_LEASE.contains("ON CONFLICT (shard_id) DO NOTHING"));
        assert!(INSERT_LEASE.contains("VALUES ($1, $2, 1, $6, $3, $4, $5)"));
        for sql in [REFRESH_LEASE, TAKE_OVER_LEASE] {
            assert!(sql.contains("COALESCE(data_version, 0) <= $4"));
            assert!(
                set_clause(sql).contains("lease_expiry = $7, held_until = $3, data_version = $4")
            );
        }
        assert!(REFRESH_LEASE.contains("owner = $2"));
        assert!(REFRESH_LEASE.contains("COALESCE(held_until, lease_expiry) > $6"));
        assert_eq!(
            set_clause(RENEW_LEASE).trim(),
            "SET held_until = $3, node_endpoint = $4"
        );
        assert!(RELEASE_LEASE.contains("owner = $2 AND epoch = $3"));
        assert!(
            set_clause(RELEASE_LEASE)
                .contains("owner = $5, epoch = epoch + 1, lease_expiry = $6, held_until = $7")
        );
        assert!(
            RELEASE_LEASE
                .contains("CASE WHEN COALESCE(data_version, 0) < $4 THEN $4 ELSE data_version END")
        );
        assert!(RELEASE_LEASE.contains("node_endpoint = NULL"));
        assert!(RELEASE_RAISES_MARK.contains("SELECT COALESCE(data_version, 0) < $4 "));
        let row = |sql: &'static str| sql.split_once("WHERE ").expect("it names a row").1;
        assert_eq!(
            row(RELEASE_LEASE).trim_end_matches("\n     RETURNING epoch"),
            row(RELEASE_RAISES_MARK)
        );
        assert!(
            TAKE_OVER_LEASE.contains("owner IS NULL OR COALESCE(held_until, lease_expiry) <= $6")
        );
        assert!(RENEW_LEASE.contains("owner = $2 AND epoch = $5"));
        for statement in [
            INSERT_LEASE,
            REFRESH_LEASE,
            TAKE_OVER_LEASE,
            RENEW_LEASE,
            RELEASE_LEASE,
        ] {
            assert!(
                !statement.contains("FOR UPDATE"),
                "a lease statement reads the row FOR UPDATE: {statement}"
            );
        }
    }
}
