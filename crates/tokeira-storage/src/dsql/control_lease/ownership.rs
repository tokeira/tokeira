//! Standalone owners share one exclusion boundary. The two names must
//! survive because each 0.9.1 executable checks only its own row.

use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use sqlx::PgConnection;
use time::OffsetDateTime;
use tokeira_types::data_version::DATA_VERSION;

use super::{
    ControlLeaseAcquireOutcome as Outcome, ControlLeaseClusterIdentity as Cluster,
    ControlLeaseError as Error, ControlLeaseGuard, EXPIRED_TAKEOVER_QUIESCENCE,
};
use crate::{
    dsql::SchemaCompatibilityError as RecordError,
    lease::{FAR_EXPIRY, FREE_SINCE},
};

/// A listener without a placement controller owns this row.
pub const TOKEIRAD_OWNER: &str = "tokeirad-owner";
/// An embedded engine owns this row and binds it to the resolved cluster.
pub const EMBEDDED_OWNER: &str = "embedded-owner";
/// A listener knows only a mutable endpoint. Its claim lives in the
/// cluster itself, so this stable value identifies both the id and ARN.
pub const TOKEIRAD_IDENTITY: &str = "tokeirad";

/// Stable lock order, including for the recorder.
pub(in crate::dsql) const NAMES: [&str; 2] = [TOKEIRAD_OWNER, EMBEDDED_OWNER];
const RELEASED: &str = "released";

/// Identifies one acquisition across renewals. Recording checks all three
/// fields and the current database expiry while locking both claims.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OwnershipClaim {
    pub(in crate::dsql) name: String,
    pub(in crate::dsql) owner: String,
    pub(in crate::dsql) fence: i64,
}

impl From<&ControlLeaseGuard> for OwnershipClaim {
    fn from(guard: &ControlLeaseGuard) -> Self {
        Self {
            name: guard.claim_name.clone(),
            owner: guard.owner_id.clone(),
            fence: guard.fence_token,
        }
    }
}

/// The counters of both claims as a listener's process last knew them, at its
/// last answered take or its last release. If one has moved since, another
/// process has held the store. Clones belong to the same process across builds.
/// A missing record cannot authorize a return: even the first successful
/// listener take has a positive counter.
#[derive(Clone, Debug, Default)]
pub struct HandoverFences(Arc<Mutex<[i64; 2]>>);

impl HandoverFences {
    pub(in crate::dsql) fn remember(&self, fences: [i64; 2]) {
        *self.0.lock().unwrap_or_else(PoisonError::into_inner) = fences;
    }

    pub(in crate::dsql) fn get(&self) -> [i64; 2] {
        *self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// The takes of a repository's process that no answer has confirmed.
///
/// A commit whose answer is lost may have given the process a claim that it
/// doesn't know of. The row then keeps every process out for a minute, and the
/// next holder waits another five minutes for the writes of a process that has
/// written nothing. So the next take of the same repository has its own row
/// again at once. That is safe:
///
/// - Nobody was handed a guard for these takes, so nothing ever ran under them.
///   A take that is answered ends the memory, and the row of a hold that was
///   handed out has an earlier fence than `first`.
/// - What such a take had found in the rows still counts. If it replaced an
///   expired holder, the next one waits that holder's writes out too.
/// - A commit that is still on its way conflicts with the next take, or loses
///   to its higher fence.
///
/// It is kept beside the takes and not in them, because the caller's time limit
/// drops a take that hangs.
#[derive(Clone, Debug, Default)]
pub(in crate::dsql) struct UnansweredTakes {
    pending: Arc<Mutex<Option<UnansweredTake>>>,
    /// The counters that a returning listener's take has to find.
    pub(super) after_release: Option<[i64; 2]>,
    /// Where a listener keeps the counters for its next return.
    pub(super) handover: Option<HandoverFences>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(in crate::dsql) struct UnansweredTake {
    /// The first of them that wasn't answered. Later ones have its fence or a
    /// higher one.
    pub(in crate::dsql) first: OwnershipClaim,
    /// What the last one found.
    pub(in crate::dsql) outcome: Outcome,
}

impl UnansweredTakes {
    /// The commit of `take` is about to be sent. Returns what was remembered
    /// before, for [`Self::refused`].
    pub(super) fn sent(&self, take: OwnershipClaim, outcome: Outcome) -> Option<UnansweredTake> {
        let mut unanswered = self.lock();
        let before = unanswered.clone();
        let first = match unanswered.take() {
            Some(earlier) if earlier.first.same_owner(&take) => earlier.first,
            _ => take,
        };
        *unanswered = Some(UnansweredTake { first, outcome });
        before
    }

    /// The store refused the last one with a conflict, so it left nothing. An
    /// earlier one can still have left its row, and `before` is what
    /// [`Self::sent`] returned.
    pub(super) fn refused(&self, before: Option<UnansweredTake>) {
        *self.lock() = before;
    }

    /// The last one was answered, and its caller gets the guard. `fences` are
    /// the counters that it left.
    ///
    /// They matter to a listener that took the store back and loses it again
    /// before it serves. Its next wait must not take this process's own hold for
    /// another one's, or nobody would serve any more. An unanswered take needs
    /// no such record: the same wait goes on and knows it by its owner id.
    pub(super) fn answered(&self, fences: [i64; 2]) {
        *self.lock() = None;
        if let Some(handover) = &self.handover {
            handover.remember(fences);
        }
    }

    /// The claim is about to be released, and `fences` are the counters under
    /// the locks of the release.
    ///
    /// Those of the take before it aren't enough. An embedded engine of 0.9.1
    /// looks only at its own claim, so until the recording marks both claims it
    /// can come and go beside this hold. That raises its claim's counter, and
    /// it isn't a successor. If the real one then died, a process that compared
    /// with its take would count that engine as the successor and stay idle,
    /// and nobody would serve.
    pub(super) fn released(&self, fences: [i64; 2]) {
        if let Some(handover) = &self.handover {
            handover.remember(fences);
        }
    }

    pub(super) fn get(&self) -> Option<UnansweredTake> {
        self.lock().clone()
    }

    fn lock(&self) -> MutexGuard<'_, Option<UnansweredTake>> {
        self.pending.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl OwnershipClaim {
    fn same_owner(&self, other: &Self) -> bool {
        (&self.name, &self.owner) == (&other.name, &other.owner)
    }
}

impl UnansweredTake {
    /// Whether `row` of the claim `name` is what one of these takes left.
    fn left(&self, name: &str, row: &Row) -> bool {
        self.first.name == name
            && row.holder() == Some(&self.first.owner)
            && row.fence >= self.first.fence
    }
}

// Renewal runs independently of recording. The stored version, read by
// the UPDATE itself, decides which date to change even on the first
// renewal or release after the recording transaction commits. Only the store
// compares times. The 15 second window lets requests lapse after a successor
// misses three five-second refreshes.
pub(super) const RENEW: &str = "UPDATE tokeira_control_lease SET
    expires_at = CASE WHEN data_version IS NULL THEN now() + ($4::BIGINT * INTERVAL '1 millisecond') ELSE expires_at END,
    held_until = CASE WHEN data_version IS NULL THEN NULL ELSE now() + ($4::BIGINT * INTERVAL '1 millisecond') END,
    updated_at = now()
    WHERE claim_name = $1 AND owner_id = $2 AND fence_token = $3
      AND COALESCE(held_until, expires_at) > now()
    RETURNING COALESCE(held_until, expires_at),
        CASE WHEN handover_requested_at >= now() - INTERVAL '15 seconds' THEN handover_requested_by END";
pub(super) const RELEASE: &str = "UPDATE tokeira_control_lease SET
    holder_release = NULL,
    owner_id = CASE WHEN data_version IS NULL THEN NULL ELSE 'released' END,
    expires_at = CASE WHEN data_version IS NULL THEN now() ELSE expires_at END,
    held_until = CASE WHEN data_version IS NULL THEN NULL ELSE $4::TIMESTAMPTZ END,
    updated_at = now()
    WHERE claim_name = $1 AND owner_id = $2 AND fence_token = $3";
// A take checks the claim's version and leaves it as it is. Only `mark` raises it,
// in the transaction that records the release's migrations. A process of a newer
// release takes its claim before it gets there. If it raised the version here and
// then stopped, the claim would refuse the release before it, although that one
// can still read everything in the store.
//
// So each new data version has to bring a migration. A recording that finds
// nothing to record ends before it gets to `mark`, and the claims would go on
// admitting the release before.
//
// Even a retake by the same owner must discard the previous request before
// the new hold can renew. Otherwise it would see a request for the old hold.
pub(super) const TAKE: &str = "UPDATE tokeira_control_lease SET owner_id = $2, fence_token = fence_token + 1,
    expires_at = CASE WHEN data_version IS NULL THEN now() + ($4::BIGINT * INTERVAL '1 millisecond') ELSE expires_at END,
    held_until = CASE WHEN data_version IS NULL THEN NULL ELSE now() + ($4::BIGINT * INTERVAL '1 millisecond') END,
    holder_release = $8, handover_requested_by = NULL, handover_requested_at = NULL,
    cluster_id = $6, cluster_arn = $7, updated_at = now()
    WHERE claim_name = $1 AND fence_token = $3 AND COALESCE(data_version, 0) <= $5
    RETURNING fence_token, COALESCE(held_until, expires_at)";

/// The successor's unlocked read can already be out of date. Test the
/// observed owner and real expiry in the write so a replacement is left alone.
/// A lost race is normal, and the successor schedules its own next request.
pub(in crate::dsql) async fn request_handover(
    connection: &mut PgConnection,
    name: &str,
    holder: &str,
    successor: &str,
) -> Result<bool, Error> {
    let result = sqlx::query(
        "UPDATE tokeira_control_lease SET handover_requested_by = $3, handover_requested_at = now()
         WHERE claim_name = $1 AND owner_id = $2 AND COALESCE(held_until, expires_at) > now()",
    )
    .bind(name)
    .bind(holder)
    .bind(successor)
    .execute(connection)
    .await?;
    Ok(result.rows_affected() != 0)
}

/// Preserve the raw legacy expiry so the same snapshot can be checked
/// against both readers. Ownership decisions always use the real expiry.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(in crate::dsql) struct Row {
    pub(in crate::dsql) cluster: Cluster,
    pub(in crate::dsql) owner: Option<String>,
    /// Only a prepared successor needs this hint. Exclusion never depends on it.
    pub(in crate::dsql) holder_release: Option<String>,
    pub(in crate::dsql) fence: i64,
    pub(in crate::dsql) expires_at: OffsetDateTime,
    pub(in crate::dsql) held_until: Option<OffsetDateTime>,
    pub(in crate::dsql) version: Option<i32>,
}

/// The slots follow the lock order in `NAMES`. A missing peer stays
/// missing until publication or its first attempted acquisition.
pub(in crate::dsql) type Rows = [Option<Row>; 2];

type ClaimRow<T> = (
    String,
    String,
    Option<String>,
    i64,
    OffsetDateTime,
    Option<OffsetDateTime>,
    Option<i32>,
    T,
);

fn decode<T>(
    (id, arn, owner, fence, expires_at, held_until, version, extra): ClaimRow<T>,
) -> (Row, T) {
    (
        Row {
            cluster: Cluster {
                cluster_id: id,
                cluster_arn: arn,
            },
            owner,
            holder_release: None,
            fence,
            expires_at,
            held_until,
            version,
        },
        extra,
    )
}

impl Row {
    /// An earlier reader continues to see the far date on a marked row.
    pub(in crate::dsql) fn expiry(&self) -> OffsetDateTime {
        self.held_until.unwrap_or(self.expires_at)
    }

    fn holder(&self) -> Option<&str> {
        self.owner
            .as_deref()
            .filter(|_| self.expiry() != FREE_SINCE)
    }

    /// Refuse a process of `cluster` that can't have this row, however long it
    /// waits.
    fn check_taker(&self, name: &'static str, cluster: &Cluster) -> Result<(), Error> {
        let unknown = name == EMBEDDED_OWNER
            && self.cluster.cluster_id.is_empty()
            && self.cluster.cluster_arn.is_empty();
        if !unknown && self.cluster != *cluster {
            return Err(Error::ClusterIdentityMismatch);
        }
        self.check_version(name)
    }

    fn check_version(&self, name: &'static str) -> Result<(), Error> {
        if let Some(version) = self.version
            && version > version_number()
        {
            return Err(Error::NewerDataVersion {
                claim_name: name,
                version,
            });
        }
        Ok(())
    }
}

/// The release data version must fit the signed DSQL column.
pub(in crate::dsql) fn version_number() -> i32 {
    i32::try_from(DATA_VERSION.0).expect("data version fits a DSQL integer")
}

// A standalone process can already hold the store before preparation.
// Return the same shape without naming columns that may not exist yet.
// Even after the marks are installed, holder_release can still be absent.
const READ_BEFORE_UPGRADE: &str = "SELECT cluster_id, cluster_arn, owner_id, fence_token,
    expires_at, NULL::TIMESTAMPTZ, NULL::INTEGER, now(), claim_name, NULL::TEXT
    FROM tokeira_control_lease WHERE claim_name IN ($1, $2)";
pub(super) const READ_FOR_UPGRADE: &str = "SELECT cluster_id, cluster_arn, owner_id, fence_token,
    expires_at, held_until, data_version, now(), claim_name, NULL::TEXT
    FROM tokeira_control_lease WHERE claim_name IN ($1, $2)";
pub(super) const LOOK: &str = "SELECT cluster_id, cluster_arn, owner_id, fence_token,
    expires_at, held_until, data_version, now(), claim_name, holder_release
    FROM tokeira_control_lease WHERE claim_name IN ($1, $2)";

/// The placement snapshot needs no locks, so it can read both claims
/// together. Restore the writer's order even when only one row exists.
pub(in crate::dsql) async fn read_for_upgrade(
    connection: &mut PgConnection,
    prepared: bool,
) -> Result<(Rows, Option<OffsetDateTime>), sqlx::Error> {
    read(
        connection,
        if prepared {
            READ_FOR_UPGRADE
        } else {
            READ_BEFORE_UPGRADE
        },
    )
    .await
}

/// Both claims in one statement without a lock, and the store's time if there
/// is a claim.
async fn read(
    connection: &mut PgConnection,
    statement: &'static str,
) -> Result<(Rows, Option<OffsetDateTime>), sqlx::Error> {
    type NamedRow = (
        String,
        String,
        Option<String>,
        i64,
        OffsetDateTime,
        Option<OffsetDateTime>,
        Option<i32>,
        OffsetDateTime,
        String,
        Option<String>,
    );
    let mut rows = [None, None];
    let mut now = None;
    for (id, arn, owner, fence, expires_at, held_until, version, timestamp, name, release) in
        sqlx::query_as::<_, NamedRow>(statement)
            .bind(NAMES[0])
            .bind(NAMES[1])
            .fetch_all(connection)
            .await?
    {
        let claim = (
            id, arn, owner, fence, expires_at, held_until, version, timestamp,
        );
        let (mut row, timestamp) = decode(claim);
        row.holder_release = release;
        rows[usize::from(name == EMBEDDED_OWNER)] = Some(row);
        now = Some(timestamp);
    }
    Ok((rows, now))
}

/// What a look at both claims says to a process that wants one of them.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ClaimsLook {
    /// An acquisition is worth a try. Only that one takes the locks, so
    /// somebody else can still be faster.
    Free,
    /// Somebody holds one of the claims.
    Held {
        /// The claim: [`TOKEIRAD_OWNER`] or [`EMBEDDED_OWNER`].
        claim_name: &'static str,
        /// Its holder's non-secret name.
        owner_id: String,
        /// The release reported at acquisition. An older writer can leave
        /// this empty or preserve a previous holder's value after a crash.
        holder_release: Option<String>,
        /// When the hold ends unless its holder renews it, by the store's
        /// clock.
        expires_at: OffsetDateTime,
    },
}

/// The caller must not count on the answer: it isn't locked.
pub(super) async fn look(
    connection: &mut PgConnection,
    name: &str,
    cluster: &Cluster,
    unanswered: &UnansweredTakes,
) -> Result<ClaimsLook, Error> {
    match read(connection, LOOK).await? {
        (rows, Some(now)) => decide_look(&rows, name, cluster, unanswered.get().as_ref(), now),
        // There is no claim, so there is no holder either.
        (_, None) => Ok(ClaimsLook::Free),
    }
}

/// The verdict of [`decide_take`] without its result. A claim that is missing
/// is free: an acquisition inserts it first.
pub(in crate::dsql) fn decide_look(
    rows: &Rows,
    name: &str,
    cluster: &Cluster,
    unanswered: Option<&UnansweredTake>,
    now: OffsetDateTime,
) -> Result<ClaimsLook, Error> {
    let index = usize::from(name == EMBEDDED_OWNER);
    let mut ours = None;
    if let Some(own) = &rows[index] {
        own.check_taker(NAMES[index], cluster)?;
        ours = unanswered.filter(|take| take.left(NAMES[index], own));
    }
    Ok(match live_holder(rows, ours.map(|_| index), now) {
        Some((claim_name, owner_id, row)) => ClaimsLook::Held {
            claim_name,
            owner_id: owner_id.to_owned(),
            holder_release: row.holder_release.clone(),
            expires_at: row.expiry(),
        },
        None => ClaimsLook::Free,
    })
}

/// Who holds either claim. An owner of one kind excludes those of the other. The
/// claim `ours` is one that this process took without an answer.
fn live_holder(
    rows: &Rows,
    ours: Option<usize>,
    now: OffsetDateTime,
) -> Option<(&'static str, &str, &Row)> {
    let mut claims = NAMES.into_iter().zip(rows).enumerate();
    claims.find_map(|(index, (name, row))| {
        let row = row.as_ref().filter(|_| ours != Some(index))?;
        let holder = row.holder()?;
        (row.expiry() > now).then_some((name, holder, row))
    })
}

// Each contender commits its own insert before reading the pair. Thus
// at least the later snapshot sees the other's row, and FOR UPDATE makes
// a concurrent change to it conflict. Never insert the peer here: an
// unknown embedded identity would bar a 0.9.1 restart after withdrawal.
pub(super) async fn lock(
    connection: &mut PgConnection,
) -> Result<(Rows, OffsetDateTime), sqlx::Error> {
    let mut rows = [None, None];
    let mut now = None;
    for (slot, name) in rows.iter_mut().zip(NAMES) {
        // DSQL requires one primary-key equality per FOR UPDATE.
        let locked = sqlx::query_as::<_, ClaimRow<OffsetDateTime>>(
            "SELECT cluster_id, cluster_arn, owner_id, fence_token,
                    expires_at, held_until, data_version, now()
             FROM tokeira_control_lease WHERE claim_name = $1 FOR UPDATE",
        )
        .bind(name)
        .fetch_optional(&mut *connection)
        .await?;
        if let Some((row, timestamp)) = locked.map(decode) {
            now = Some(timestamp);
            *slot = Some(row);
        }
    }
    let now = match now {
        Some(now) => now,
        None => {
            sqlx::query_scalar("SELECT now()")
                .fetch_one(connection)
                .await?
        }
    };
    Ok((rows, now))
}

/// Return the observed fence for a conditional take. Only the caller's
/// own row carries its cluster identity. A row that one of the caller's
/// `unanswered` takes left is no hold: see [`UnansweredTakes`].
pub(in crate::dsql) fn decide_take(
    rows: &Rows,
    name: &str,
    cluster: &Cluster,
    unanswered: Option<&UnansweredTake>,
    now: OffsetDateTime,
) -> Result<(Outcome, i64), Error> {
    let index = usize::from(name == EMBEDDED_OWNER);
    let own = rows[index].as_ref().ok_or(Error::Fenced)?;
    own.check_taker(NAMES[index], cluster)?;
    let ours = unanswered.filter(|take| take.left(NAMES[index], own));
    if let Some((_, holder, row)) = live_holder(rows, ours.map(|_| index), now) {
        return Err(Error::Busy {
            owner_id: holder.to_owned(),
            expires_at: row.expiry(),
        });
    }
    let mut outcome = ours.map_or(Outcome::Clean, |take| take.outcome);
    for (i, row) in rows.iter().enumerate() {
        let hold = |row: &&Row| row.holder().is_some() && !(i == index && ours.is_some());
        let Some(row) = row.as_ref().filter(hold) else {
            continue;
        };
        // An unclean peer may have admitted an unfenced write just before
        // expiry. After one transaction lifetime no such write can remain.
        if i == index || row.expiry() + EXPIRED_TAKEOVER_QUIESCENCE > now {
            outcome = Outcome::ExpiredTakeover;
        }
    }
    if own.fence == i64::MAX {
        return Err(Error::InvalidRequest("fence token exhausted".into()));
    }
    Ok((outcome, own.fence))
}

pub(in crate::dsql) fn fences(rows: &Rows) -> [i64; 2] {
    // The first insert has fence zero. Only a take changes the counter.
    rows.each_ref()
        .map(|row| row.as_ref().map_or(0, |row| row.fence))
}

pub(in crate::dsql) fn take_locked(
    rows: &Rows,
    name: &str,
    cluster: &Cluster,
    unanswered: Option<&UnansweredTake>,
    released: Option<[i64; 2]>,
    now: OffsetDateTime,
) -> Result<(Outcome, i64), Error> {
    let decided = decide_take(rows, name, cluster, unanswered, now)?;
    if let Some(mut expected) = released {
        // Only a commit sent by this very wait could have left an
        // unanswered take under our unique id. Its peer must still
        // match, even if both rows are free again by the next look.
        let index = usize::from(name == EMBEDDED_OWNER);
        if let Some(row) = &rows[index]
            && unanswered.is_some_and(|take| take.left(name, row))
        {
            expected[index] = row.fence;
        }
        unmoved(fences(rows), expected)?;
    }
    Ok(decided)
}

/// Refuses a return if `fences` aren't the counters it `expected`.
pub(super) fn unmoved(fences: [i64; 2], expected: [i64; 2]) -> Result<(), Error> {
    if fences != expected {
        return Err(Error::TakenSinceRelease);
    }
    Ok(())
}

/// The caller commits the initial insert separately and owns this transaction.
/// Beside the outcome, the claim's new counter and its expiry it gets both
/// claims' counters, for [`UnansweredTakes::answered`].
pub(in crate::dsql) async fn take(
    connection: &mut PgConnection,
    request: &super::ControlLeaseAcquireRequest,
    millis: i64,
    unanswered: &UnansweredTakes,
) -> Result<(Outcome, i64, OffsetDateTime, [i64; 2]), Error> {
    let (rows, now) = lock(connection).await?;
    let (outcome, fence) = take_locked(
        &rows,
        &request.claim_name,
        &request.cluster,
        unanswered.get().as_ref(),
        unanswered.after_release,
        now,
    )?;
    let (next, expiry) = sqlx::query_as(TAKE)
        .bind(&request.claim_name)
        .bind(&request.owner_id)
        .bind(fence)
        .bind(millis)
        .bind(version_number())
        .bind(&request.cluster.cluster_id)
        .bind(&request.cluster.cluster_arn)
        .bind(request.holder_release)
        .fetch_optional(connection)
        .await?
        .ok_or(Error::Fenced)?;
    let mut after = fences(&rows);
    after[usize::from(request.claim_name == EMBEDDED_OWNER)] = next;
    Ok((outcome, next, expiry, after))
}

/// Derive both replacements from one snapshot, or refuse before any writes.
pub(in crate::dsql) fn decide_marks(
    rows: &Rows,
    own: Option<&OwnershipClaim>,
    now: OffsetDateTime,
) -> Result<[Row; 2], RecordError> {
    if let Some(own) = own {
        let valid = NAMES.iter().zip(rows).any(|(name, row)| {
            *name == own.name
                && row.as_ref().is_some_and(|r| {
                    r.holder() == Some(&own.owner) && r.fence == own.fence && r.expiry() > now
                })
        });
        if !valid {
            return Err(RecordError::Fenced);
        }
    }
    let mark = |index: usize| -> Result<Row, RecordError> {
        let name = NAMES[index];
        let id = if name == TOKEIRAD_OWNER {
            TOKEIRAD_IDENTITY
        } else {
            ""
        };
        let mut row = rows[index].clone().unwrap_or_else(|| Row {
            cluster: Cluster {
                cluster_id: id.into(),
                cluster_arn: id.into(),
            },
            owner: None,
            holder_release: None,
            fence: 0,
            expires_at: now,
            held_until: None,
            version: None,
        });
        row.check_version(name).map_err(RecordError::ControlLease)?;
        if own.is_some_and(|c| c.name == name) {
            row.held_until = Some(row.expiry());
        } else {
            if let Some(holder) = row.holder() {
                let expires_at = row.expiry();
                let wait_until = if expires_at > now {
                    expires_at
                } else {
                    expires_at + EXPIRED_TAKEOVER_QUIESCENCE
                };
                if wait_until > now {
                    return Err(RecordError::ClaimHeld {
                        claim_name: name,
                        owner_id: holder.into(),
                        expires_at,
                        wait_until,
                        database_now: now,
                    });
                }
            }
            row.owner = Some(RELEASED.into());
            row.held_until = Some(FREE_SINCE);
        }
        row.expires_at = FAR_EXPIRY;
        row.version = Some(version_number());
        Ok(row)
    };
    Ok([mark(0)?, mark(1)?])
}

/// The recording transaction must retain both locks through publication.
pub(in crate::dsql) async fn mark(
    connection: &mut PgConnection,
    own: Option<&OwnershipClaim>,
) -> Result<(), RecordError> {
    let (rows, now) = lock(connection).await?;
    let marks = decide_marks(&rows, own, now)?;
    for ((name, existing), row) in NAMES.into_iter().zip(rows).zip(marks) {
        // Even a free row must be written. A waiter that passed 0.9.1's
        // schema check must conflict on the same key at commit.
        let query = if existing.is_some() {
            sqlx::query(
                "UPDATE tokeira_control_lease SET owner_id = $2, expires_at = $3,
                held_until = $4, data_version = $5, updated_at = now() WHERE claim_name = $1",
            )
        } else {
            sqlx::query("INSERT INTO tokeira_control_lease
                (claim_name, owner_id, expires_at, held_until, data_version, cluster_id, cluster_arn, fence_token, updated_at)
                VALUES ($1, $2, $3, $4, $5, $6, $7, 0, now())")
        };
        let mut query = query
            .bind(name)
            .bind(row.owner)
            .bind(row.expires_at)
            .bind(row.held_until)
            .bind(row.version);
        if existing.is_none() {
            query = query
                .bind(row.cluster.cluster_id)
                .bind(row.cluster.cluster_arn);
        }
        query.execute(&mut *connection).await?;
    }
    Ok(())
}
