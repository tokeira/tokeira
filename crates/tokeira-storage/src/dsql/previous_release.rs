//! Frozen statements from `crates/tokeira-storage/src/dsql/run_repository/leases.rs`
//! @ v0.9.1. Keep this independent of the statements used by current writers.

use time::OffsetDateTime;

use super::{
    ControlLeaseAcquireOutcome, ControlLeaseClusterIdentity, ControlLeaseError,
    control_lease::ownership::Row,
};

/// Acquisition's insert of a new lease, at epoch 1.
pub(super) const INSERT_LEASE: &str =
    "INSERT INTO shard_lease (shard_id, owner, epoch, lease_expiry, node_endpoint)
     VALUES ($1, $2, 1, $3, $4)
     ON CONFLICT (shard_id) DO NOTHING
     RETURNING epoch";

/// Acquisition by the owner of an unexpired lease, which keeps the epoch.
pub(super) const REFRESH_LEASE: &str = "UPDATE shard_lease
     SET lease_expiry = $3, node_endpoint = $4
     WHERE shard_id = $1 AND owner = $2 AND lease_expiry > $5
     RETURNING epoch";

/// Acquisition of a released or expired lease, the owner's own included, which
/// advances the epoch.
pub(super) const TAKE_OVER_LEASE: &str = "UPDATE shard_lease
     SET owner = $2, epoch = epoch + 1, lease_expiry = $3, node_endpoint = $4
     WHERE shard_id = $1 AND (owner IS NULL OR lease_expiry <= $5)
     RETURNING epoch";

/// The owner's renewal at its epoch.
pub(super) const RENEW_LEASE: &str = "UPDATE shard_lease
     SET lease_expiry = $3, node_endpoint = $4
     WHERE shard_id = $1 AND owner = $2 AND epoch = $5";

/// The owner's release, which clears the owner and advances the epoch.
pub(super) const RELEASE_LEASE: &str = "UPDATE shard_lease
     SET owner = NULL, epoch = epoch + 1, node_endpoint = NULL
     WHERE shard_id = $1 AND owner = $2 AND epoch = $3
     RETURNING epoch";

// crates/tokeira-storage/src/dsql/control_lease.rs @ v0.9.1. Keep the
// decision separate from current code, even when the SQL still matches.
pub(super) const INSERT_CLAIM_SQL: &str = "INSERT INTO tokeira_control_lease \
    (claim_name, cluster_id, cluster_arn, owner_id, fence_token, expires_at, updated_at) \
    VALUES ($1, $2, $3, NULL, 0, now(), now()) ON CONFLICT (claim_name) DO NOTHING";
pub(super) const LOCK_CLAIM_SQL: &str = "SELECT cluster_id, cluster_arn, owner_id, fence_token, \
    expires_at, now() FROM tokeira_control_lease WHERE claim_name = $1 FOR UPDATE";
pub(super) const ACQUIRE_CLAIM_SQL: &str = "UPDATE tokeira_control_lease SET owner_id = $2, \
    fence_token = $3, expires_at = now() + ($4::BIGINT * INTERVAL '1 millisecond'), \
    updated_at = now() WHERE claim_name = $1 AND fence_token = $5 RETURNING expires_at";
pub(super) const RENEW_CLAIM_SQL: &str = "UPDATE tokeira_control_lease SET expires_at = \
    now() + ($4::BIGINT * INTERVAL '1 millisecond'), updated_at = now() WHERE \
    claim_name = $1 AND owner_id = $2 AND fence_token = $3 AND expires_at > now() \
    RETURNING expires_at";
pub(super) const RELEASE_CLAIM_SQL: &str = "UPDATE tokeira_control_lease SET owner_id = NULL, \
    expires_at = now(), updated_at = now() WHERE claim_name = $1 AND owner_id = $2 \
    AND fence_token = $3";

pub(super) fn claim_outcome(
    row: &Row,
    cluster: &ControlLeaseClusterIdentity,
    now: OffsetDateTime,
) -> Result<ControlLeaseAcquireOutcome, ControlLeaseError> {
    acquisition_outcome(
        &LeaseSnapshot {
            cluster: row.cluster.clone(),
            owner_id: row.owner.clone(),
            expires_at: row.expires_at,
        },
        cluster,
        now,
    )
}

struct LeaseSnapshot {
    cluster: ControlLeaseClusterIdentity,
    owner_id: Option<String>,
    expires_at: OffsetDateTime,
}

fn acquisition_outcome(
    snapshot: &LeaseSnapshot,
    expected_cluster: &ControlLeaseClusterIdentity,
    database_now: OffsetDateTime,
) -> Result<ControlLeaseAcquireOutcome, ControlLeaseError> {
    if snapshot.cluster != *expected_cluster {
        return Err(ControlLeaseError::ClusterIdentityMismatch);
    }
    match &snapshot.owner_id {
        Some(owner_id) if snapshot.expires_at > database_now => Err(ControlLeaseError::Busy {
            owner_id: owner_id.clone(),
            expires_at: snapshot.expires_at,
        }),
        Some(_) => Ok(ControlLeaseAcquireOutcome::ExpiredTakeover),
        None => Ok(ControlLeaseAcquireOutcome::Clean),
    }
}
