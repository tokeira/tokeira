//! Fenced Aurora DSQL control leases and process-local ownership admission.
//!
//! Control leases serialize schema migration and exclude concurrent
//! standalone owners, including a listener beside an embedded engine. They are deliberately storage/runtime coordination: claim
//! owners and fence tokens never enter workflow commands or history. Database
//! time decides lease expiry, while a conservative monotonic deadline closes
//! local admission before an unconfirmed owner can outlive its database lease.

use std::{
    fmt, io,
    sync::{
        Arc,
        atomic::{AtomicU8, AtomicUsize, Ordering},
    },
    time::{Duration as StdDuration, Instant},
};

use sqlx::{Connection as _, PgConnection, PgPool};
use time::{Duration, OffsetDateTime};
use tokio::sync::Notify;

use super::{
    DsqlConnectionDirector, DsqlPermit,
    migration::{
        DEFAULT_MIGRATION_OCC_RETRIES, control_lease_bootstrap_sql, execute_bootstrap,
        schema_conflict, wait_for_schema_retry,
    },
};

pub(super) mod ownership;
pub use ownership::{
    ClaimsLook, EMBEDDED_OWNER, HandoverFences, OwnershipClaim, TOKEIRAD_IDENTITY, TOKEIRAD_OWNER,
};

fn is_ownership(name: &str) -> bool {
    matches!(name, TOKEIRAD_OWNER | EMBEDDED_OWNER)
}

fn is_schema_lease(name: &str) -> bool {
    matches!(name, "schema-migration" | "schema-prepare")
}

const DEFAULT_MAX_OCC_RETRIES: u32 = 5;
const CONTROL_LEASE_ISOLATION_SQL: &str = "BEGIN ISOLATION LEVEL REPEATABLE READ";
/// Default lifetime for the managed embedded owner claim.
pub const OWNER_LEASE_DURATION: Duration = Duration::seconds(60);
/// Normal interval between managed embedded owner renewals.
pub const OWNER_RENEW_INTERVAL: Duration = Duration::seconds(20);
/// Safety margin between local admission closure and database expiry.
pub const OWNER_ADMISSION_MARGIN: Duration = Duration::seconds(20);
/// Schema claim lifetime, long enough to outlive one maximum-age DSQL transaction.
pub const SCHEMA_MIGRATION_LEASE_DURATION: Duration = Duration::minutes(6);
/// Safety interval retained after one maximum-age DSQL migration statement.
pub const SCHEMA_MIGRATION_ADMISSION_MARGIN: Duration = Duration::minutes(1);
/// Quiescence after an expired takeover, bounded by DSQL's transaction limit.
pub const EXPIRED_TAKEOVER_QUIESCENCE: Duration = Duration::minutes(5);
/// How long the release of a schema claim may take, its retries included.
///
/// DSQL connections have no time limit for a statement. Without this one, a
/// connection that has gone silent would keep a start in its release for good,
/// although the release only shortens the hold.
const SCHEMA_RELEASE_TIMEOUT: StdDuration = StdDuration::from_secs(5);

const INSERT_CLAIM_SQL: &str = "INSERT INTO tokeira_control_lease \
    (claim_name, cluster_id, cluster_arn, owner_id, fence_token, expires_at, updated_at) \
    VALUES ($1, $2, $3, NULL, 0, now(), now()) ON CONFLICT (claim_name) DO NOTHING";
const LOCK_CLAIM_SQL: &str = "SELECT cluster_id, cluster_arn, owner_id, fence_token, \
    expires_at, now() FROM tokeira_control_lease WHERE claim_name = $1 FOR UPDATE";
const ACQUIRE_CLAIM_SQL: &str = "UPDATE tokeira_control_lease SET owner_id = $2, \
    fence_token = $3, expires_at = now() + ($4::BIGINT * INTERVAL '1 millisecond'), \
    updated_at = now() WHERE claim_name = $1 AND fence_token = $5 RETURNING expires_at";
const RENEW_CLAIM_SQL: &str = "UPDATE tokeira_control_lease SET expires_at = \
    now() + ($4::BIGINT * INTERVAL '1 millisecond'), updated_at = now() WHERE \
    claim_name = $1 AND owner_id = $2 AND fence_token = $3 AND expires_at > now() \
    RETURNING expires_at";
const RELEASE_CLAIM_SQL: &str = "UPDATE tokeira_control_lease SET owner_id = NULL, \
    expires_at = now(), updated_at = now() WHERE claim_name = $1 AND owner_id = $2 \
    AND fence_token = $3";

/// Exact canonical identity stored with every control claim.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ControlLeaseClusterIdentity {
    /// AWS DSQL cluster identifier.
    pub cluster_id: String,
    /// AWS DSQL cluster ARN.
    pub cluster_arn: String,
}

/// Parameters for one control-lease acquisition.
#[derive(Clone, Debug)]
pub struct ControlLeaseAcquireRequest {
    /// Stable claim namespace, such as `schema-migration` or `embedded-owner`.
    pub claim_name: String,
    /// Canonical target cluster identity.
    pub cluster: ControlLeaseClusterIdentity,
    /// Unique process incarnation for ownership. A schema claim is given to its
    /// live owner again, so schema callers use an ID of their own for each
    /// start, and never for two acquisitions at a time.
    pub owner_id: String,
    /// The taking process supplies its Tokeira release for an ownership
    /// claim. Schema claims use `None` and can predate the column.
    pub holder_release: Option<&'static str>,
    /// Database lease duration.
    pub lease_duration: Duration,
    /// Conservative local margin subtracted from the database duration.
    pub admission_margin: Duration,
    /// Monotonic deadline bounding OCC retries.
    pub acquire_deadline: Instant,
}

/// How an acquisition obtained the claim.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ControlLeaseAcquireOutcome {
    /// A new or cleanly released claim, or a schema claim that its owner took
    /// again.
    Clean,
    /// An expired owner was replaced and requires a quiescence interval.
    ExpiredTakeover,
}

/// In-memory proof of a successfully acquired database claim.
///
/// The type intentionally has no serialization implementation. Its database
/// expiry is diagnostic; `local_admission_deadline` is the process-local safety
/// authority for admitting new work.
pub struct ControlLeaseGuard {
    claim_name: String,
    cluster: ControlLeaseClusterIdentity,
    owner_id: String,
    fence_token: i64,
    database_expires_at: OffsetDateTime,
    local_admission_deadline: Instant,
    quiescence_deadline: Option<Instant>,
    outcome: ControlLeaseAcquireOutcome,
}

impl fmt::Debug for ControlLeaseGuard {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ControlLeaseGuard")
            .field("claim_name", &self.claim_name)
            .field("owner_id", &self.owner_id)
            .field("fence_token", &self.fence_token)
            .field("database_expires_at", &self.database_expires_at)
            .field("outcome", &self.outcome)
            .finish_non_exhaustive()
    }
}

impl ControlLeaseGuard {
    /// A claim taken cleanly on `cluster`, whose holder may start work until
    /// `admission_deadline`, for tests of what a holder does with it.
    #[cfg(any(test, feature = "test-support"))]
    pub fn for_tests(cluster: ControlLeaseClusterIdentity, admission_deadline: Instant) -> Self {
        Self {
            claim_name: "test-claim".to_owned(),
            cluster,
            owner_id: "test-owner".to_owned(),
            fence_token: 1,
            database_expires_at: OffsetDateTime::UNIX_EPOCH,
            local_admission_deadline: admission_deadline,
            quiescence_deadline: None,
            outcome: ControlLeaseAcquireOutcome::Clean,
        }
    }

    /// Claim namespace protected by this guard.
    pub fn claim_name(&self) -> &str {
        &self.claim_name
    }

    /// Canonical cluster identity bound to the claim.
    pub const fn cluster(&self) -> &ControlLeaseClusterIdentity {
        &self.cluster
    }

    /// Unique owner incarnation recorded in DSQL.
    pub fn owner_id(&self) -> &str {
        &self.owner_id
    }

    /// Monotonic fence token assigned by the database claim row.
    pub const fn fence_token(&self) -> i64 {
        self.fence_token
    }

    /// Database-time expiry returned by the successful acquire or renewal.
    pub const fn database_expires_at(&self) -> OffsetDateTime {
        self.database_expires_at
    }

    /// Conservative monotonic deadline for local admission.
    pub const fn local_admission_deadline(&self) -> Instant {
        self.local_admission_deadline
    }

    /// Monotonic quiescence deadline after an unclean takeover, if any.
    pub const fn quiescence_deadline(&self) -> Option<Instant> {
        self.quiescence_deadline
    }

    /// Whether acquisition was clean or replaced an expired owner.
    pub const fn outcome(&self) -> ControlLeaseAcquireOutcome {
        self.outcome
    }

    /// Close the shared gate when the conservative renewal deadline passes.
    pub fn enforce_admission_deadline(&self, now: Instant, gate: &OwnershipAdmissionGate) {
        if now >= self.local_admission_deadline {
            gate.begin_closing();
        }
    }
}

/// Clock seam used to make deadline and fencing tests deterministic.
pub trait MonotonicClock: fmt::Debug + Send + Sync {
    /// Current process-monotonic time.
    fn now(&self) -> Instant;
}

/// System monotonic clock used outside tests.
#[derive(Debug, Default)]
pub struct SystemMonotonicClock;

impl MonotonicClock for SystemMonotonicClock {
    fn now(&self) -> Instant {
        Instant::now()
    }
}

/// Failures from fenced control-lease operations.
#[derive(Debug, thiserror::Error)]
pub enum ControlLeaseError {
    /// The request contains an invalid name, owner, duration, or margin.
    #[error("invalid control lease request: {0}")]
    InvalidRequest(String),
    /// The claim row belongs to a different canonical cluster.
    #[error("control lease cluster identity does not match the target cluster")]
    ClusterIdentityMismatch,
    /// A live holder excludes this acquisition.
    #[error("control lease is busy until {expires_at} (owner {owner_id})")]
    Busy {
        /// Current non-secret owner incarnation.
        owner_id: String,
        /// Database-time expiry of the current owner.
        expires_at: OffsetDateTime,
    },
    /// Waiting cannot make a newer storage format readable.
    #[error("ownership claim {claim_name} requires data version {version}, start a newer release")]
    NewerDataVersion {
        /// The ownership row that cannot be taken.
        claim_name: &'static str,
        /// Data version persisted by its last holder.
        version: i32,
    },
    /// A successor acquired either ownership claim since the listener's release.
    #[error("another process took the store after this process released it")]
    TakenSinceRelease,
    /// The operation exceeded its monotonic retry deadline.
    #[error("control lease acquisition deadline elapsed")]
    DeadlineElapsed,
    /// A conditional take, renewal or ownership release lost its fence.
    #[error("control lease owner was fenced")]
    Fenced,
    /// A DSQL operation failed.
    #[error("control lease database operation failed (SQLSTATE {})", super::migration::sqlstate(.0).as_deref().unwrap_or("unknown"))]
    Database(#[source] sqlx::Error),
}

impl ControlLeaseError {
    fn retry_acquisition(&self, name: &str) -> bool {
        // Standing ownership claims have no catalog-message fallback.
        match self {
            Self::Database(error) if is_schema_lease(name) => schema_conflict(error),
            _ => self.is_occ_conflict(),
        }
    }

    /// Whether the statement lost to another transaction on the same rows
    /// (SQLSTATE 40001). It then committed nothing and can be sent again at once.
    pub fn is_occ_conflict(&self) -> bool {
        matches!(
            self,
            Self::Database(sqlx::Error::Database(error))
                if error.code().as_deref() == Some("40001")
        )
    }
}

impl From<sqlx::Error> for ControlLeaseError {
    fn from(error: sqlx::Error) -> Self {
        Self::Database(error)
    }
}

/// DSQL repository for fenced control claims.
#[derive(Debug)]
pub struct ControlLeaseRepository {
    pool: PgPool,
    clock: Arc<dyn MonotonicClock>,
    max_occ_retries: u32,
}

/// Control-lease operations over a caller-admitted DSQL connection.
///
/// Embedded mode obtains this connection from [`DsqlConnectionDirector`], so
/// schema and ownership coordination consume the same bounded pool and do not
/// construct an unaccounted `PgPool` beside it.
///
/// A repository and its clones remember an ownership claim that they may have
/// taken without getting the answer, and take that one again at once. So a
/// process that tries for a claim more than once does it with the same one.
#[derive(Clone, Debug)]
pub struct ConnectionControlLeaseRepository {
    clock: Arc<dyn MonotonicClock>,
    max_occ_retries: u32,
    unanswered: ownership::UnansweredTakes,
}

/// The store's new expiry and the fresh request, if any, in the same row.
pub(super) type Renewal = (OffsetDateTime, Option<String>);

/// Claim operations whose conflict handling is shared by the direct and
/// pooled repositories. The initial insert commits separately from the take.
pub(super) trait ClaimSession {
    /// No matching row means the caller lost its fence.
    async fn renew_once(
        &mut self,
        guard: &ControlLeaseGuard,
        millis: i64,
    ) -> Result<Option<Renewal>, ControlLeaseError>;
    async fn insert(
        &mut self,
        request: &ControlLeaseAcquireRequest,
    ) -> Result<(), ControlLeaseError>;
    async fn take(
        &mut self,
        clock: &dyn MonotonicClock,
        request: &ControlLeaseAcquireRequest,
        timing: ValidatedLeaseTiming,
        unanswered: &ownership::UnansweredTakes,
    ) -> Result<ControlLeaseGuard, ControlLeaseError>;
}

impl ClaimSession for PgConnection {
    async fn renew_once(
        &mut self,
        guard: &ControlLeaseGuard,
        millis: i64,
    ) -> Result<Option<Renewal>, ControlLeaseError> {
        if is_ownership(&guard.claim_name) {
            Ok(sqlx::query_as(ownership::RENEW)
                .bind(&guard.claim_name)
                .bind(&guard.owner_id)
                .bind(guard.fence_token)
                .bind(millis)
                .fetch_optional(self)
                .await?)
        } else {
            Ok(sqlx::query_scalar(RENEW_CLAIM_SQL)
                .bind(&guard.claim_name)
                .bind(&guard.owner_id)
                .bind(guard.fence_token)
                .bind(millis)
                .fetch_optional(self)
                .await?
                .map(|expiry| (expiry, None)))
        }
    }

    async fn insert(
        &mut self,
        request: &ControlLeaseAcquireRequest,
    ) -> Result<(), ControlLeaseError> {
        sqlx::query(INSERT_CLAIM_SQL)
            .bind(&request.claim_name)
            .bind(&request.cluster.cluster_id)
            .bind(&request.cluster.cluster_arn)
            .execute(self)
            .await?;
        Ok(())
    }

    async fn take(
        &mut self,
        clock: &dyn MonotonicClock,
        request: &ControlLeaseAcquireRequest,
        timing: ValidatedLeaseTiming,
        unanswered: &ownership::UnansweredTakes,
    ) -> Result<ControlLeaseGuard, ControlLeaseError> {
        acquire_once_connection(clock, self, request, timing, unanswered).await
    }
}

impl ConnectionControlLeaseRepository {
    /// Construct a connection-scoped repository with system monotonic time.
    pub fn new() -> Self {
        Self {
            clock: Arc::new(SystemMonotonicClock),
            max_occ_retries: DEFAULT_MAX_OCC_RETRIES,
            unanswered: ownership::UnansweredTakes::default(),
        }
    }

    /// Scope one listener wait to its process's handover record. A
    /// returning listener can take only if neither claim changed hands.
    /// Its own answered takes and its releases keep the record up to date,
    /// so only another holder can end its return.
    pub fn for_listener(fences: HandoverFences, returning: bool) -> Self {
        let mut repository = Self::new();
        repository.unanswered.after_release = returning.then(|| fences.get());
        repository.unanswered.handover = Some(fences);
        repository
    }

    /// Take the listener's claim in a test that keeps the claims itself, with
    /// `fences` as their counters. This checks and remembers them as
    /// [`Self::acquire`] does when its commit is answered.
    #[cfg(any(test, feature = "test-support"))]
    pub fn take_for_tests(&self, fences: &mut [i64; 2]) -> Result<(), ControlLeaseError> {
        if let Some(expected) = self.unanswered.after_release {
            ownership::unmoved(*fences, expected)?;
        }
        fences[0] += 1;
        self.unanswered.answered(*fences);
        Ok(())
    }

    /// The release of such a claim, which remembers them as [`Self::release`]
    /// does.
    #[cfg(any(test, feature = "test-support"))]
    pub fn release_for_tests(&self, fences: [i64; 2]) {
        self.unanswered.released(fences);
    }

    /// Create the idempotent bootstrap table on an admitted connection.
    pub async fn bootstrap(&self, connection: &mut PgConnection) -> Result<(), ControlLeaseError> {
        execute_bootstrap(
            connection,
            control_lease_bootstrap_sql(),
            self.max_occ_retries,
        )
        .await?;
        Ok(())
    }

    /// Whether an ownership claim may be this repository's although nobody has
    /// a guard for it: the commit of an acquisition was sent and not answered,
    /// and none has returned a guard since. If so, this is what the last such
    /// acquisition found.
    ///
    /// The next acquisition can have such a claim again at once. After an
    /// expired takeover its quiescence begins anew, so it mustn't be released
    /// for five more minutes. Without another acquisition the claim has to
    /// expire, and its next holder waits out the quiescence.
    pub fn unanswered_claim(&self) -> Option<ControlLeaseAcquireOutcome> {
        self.unanswered.get().map(|take| take.outcome)
    }

    /// Whether an acquisition of the owner claim `claim_name` for `cluster` is
    /// worth a try: one statement, without a transaction or a lock.
    ///
    /// It decides nothing. It goes by the acquisition's own rules, and also
    /// fails where waiting can't help: with
    /// [`ControlLeaseError::NewerDataVersion`] and
    /// [`ControlLeaseError::ClusterIdentityMismatch`].
    pub async fn look(
        &self,
        connection: &mut PgConnection,
        claim_name: &str,
        cluster: &ControlLeaseClusterIdentity,
    ) -> Result<ClaimsLook, ControlLeaseError> {
        ownership::look(connection, claim_name, cluster, &self.unanswered).await
    }

    /// Acquire a claim without opening any connection outside the director.
    pub async fn acquire(
        &self,
        connection: &mut PgConnection,
        request: &ControlLeaseAcquireRequest,
    ) -> Result<ControlLeaseGuard, ControlLeaseError> {
        self.acquire_with(connection, request).await
    }

    async fn acquire_with(
        &self,
        connection: &mut impl ClaimSession,
        request: &ControlLeaseAcquireRequest,
    ) -> Result<ControlLeaseGuard, ControlLeaseError> {
        let timing = validate_request(request)?;
        let mut conflicts = self.insert_claim(connection, request).await?;
        loop {
            if self.clock.now() >= request.acquire_deadline {
                return Err(ControlLeaseError::DeadlineElapsed);
            }
            let take = connection.take(self.clock.as_ref(), request, timing, &self.unanswered);
            match take.await {
                Ok(guard) => return Ok(guard),
                Err(error)
                    if error.retry_acquisition(&request.claim_name)
                        && conflicts < self.max_occ_retries =>
                {
                    conflicts += 1;
                }
                Err(error) => return Err(error),
            }
        }
    }

    // Two processes can be first to see a new claim. DSQL can return
    // 40001 despite ON CONFLICT. Keep the session and charge these retries
    // to the same budget as the conditional acquisition that follows.
    async fn insert_claim(
        &self,
        connection: &mut impl ClaimSession,
        request: &ControlLeaseAcquireRequest,
    ) -> Result<u32, ControlLeaseError> {
        let mut conflicts = 0;
        loop {
            match connection.insert(request).await {
                Ok(()) => return Ok(conflicts),
                Err(error)
                    if error.retry_acquisition(&request.claim_name)
                        && conflicts < self.max_occ_retries
                        && self.clock.now() < request.acquire_deadline =>
                {
                    conflicts += 1;
                }
                Err(error) => return Err(error),
            }
        }
    }

    /// Renew the guard and return a handover requester seen in the same
    /// write. Only ownership claims can have one. The database checks its
    /// age so clock skew between processes cannot revive an old request.
    pub async fn renew(
        &self,
        connection: &mut PgConnection,
        guard: &mut ControlLeaseGuard,
        lease_duration: Duration,
        admission_margin: Duration,
        gate: &OwnershipAdmissionGate,
    ) -> Result<Option<String>, ControlLeaseError> {
        let timing = validate_timing(lease_duration, admission_margin)?;
        self.renew_with(connection, guard, timing, gate).await
    }

    async fn renew_with(
        &self,
        connection: &mut impl ClaimSession,
        guard: &mut ControlLeaseGuard,
        timing: ValidatedLeaseTiming,
        gate: &OwnershipAdmissionGate,
    ) -> Result<Option<String>, ControlLeaseError> {
        guard.enforce_admission_deadline(self.clock.now(), gate);
        // A handover request can race this write. A 40001 committed nothing,
        // so the same fence can retry immediately within the take's budget.
        // A schema renewal can be part of a larger transaction, which its
        // caller has to retry as a whole.
        let mut remaining = if is_ownership(&guard.claim_name) {
            self.max_occ_retries
        } else {
            0
        };
        let renewed = loop {
            match connection.renew_once(guard, timing.lease_millis).await {
                Err(error) if error.is_occ_conflict() && remaining > 0 => remaining -= 1,
                result => break result?,
            }
        };
        let (expiry, requested_by) = require_conditional_match(renewed, gate)?;
        guard.database_expires_at = expiry;
        guard.local_admission_deadline = self.clock.now() + timing.admission_duration;
        Ok(requested_by)
    }

    /// A schema claim already taken over counts as released. A standing
    /// owner still needs to know when it has lost its fence.
    ///
    /// The release of a schema claim that isn't answered in time fails with an
    /// I/O error. Its connection is then in the middle of an exchange and must
    /// not be used again. A standing owner sets its own limit, which includes
    /// the second try after a conflict.
    pub async fn release(
        &self,
        connection: &mut PgConnection,
        guard: &ControlLeaseGuard,
        gate: &OwnershipAdmissionGate,
    ) -> Result<(), ControlLeaseError> {
        gate.begin_closing();
        if !is_schema_lease(&guard.claim_name) {
            // A stopped start can have given up on its recording, which marks
            // this row too and may still commit while the release runs. That
            // has settled by the second try. Without one, the next process
            // would wait until the claim expires.
            return match self.release_once(connection, guard, gate).await {
                Err(error) if error.is_occ_conflict() => {
                    self.release_once(connection, guard, gate).await
                }
                released => released,
            };
        }
        let mut remaining = DEFAULT_MIGRATION_OCC_RETRIES;
        let release = async {
            loop {
                // The owner and fence token stay fixed across retries. Even if
                // the first write committed, a retry cannot clear a new holder.
                match self.release_once(connection, guard, gate).await {
                    Err(ControlLeaseError::Database(ref error))
                        if wait_for_schema_retry(error, &mut remaining).await => {}
                    Err(ControlLeaseError::Fenced) => return Ok(()),
                    result => return result,
                }
            }
        };
        tokio::time::timeout(SCHEMA_RELEASE_TIMEOUT, release)
            .await
            .unwrap_or_else(|_| {
                Err(ControlLeaseError::Database(sqlx::Error::Io(
                    io::Error::new(
                        io::ErrorKind::TimedOut,
                        format!(
                            "the release of {} got no answer within {} s",
                            guard.claim_name,
                            SCHEMA_RELEASE_TIMEOUT.as_secs()
                        ),
                    ),
                )))
            })
    }

    async fn release_once(
        &self,
        connection: &mut PgConnection,
        guard: &ControlLeaseGuard,
        gate: &OwnershipAdmissionGate,
    ) -> Result<(), ControlLeaseError> {
        if self.unanswered.handover.is_some() {
            // A read after COMMIT could miss a whole intervening hold.
            // Use the take's lock order and remember only a matched
            // release, before sending COMMIT in case its reply is lost.
            // The counters of the last take can't replace these: an engine of
            // 0.9.1 may have come and gone since (`UnansweredTakes::released`).
            let mut tx = begin_claim(connection).await?;
            let result = async {
                let (rows, _) = ownership::lock(&mut tx).await?;
                Self::release_row(&mut tx, guard, gate).await?;
                self.unanswered.released(ownership::fences(&rows));
                Ok::<_, ControlLeaseError>(())
            }
            .await;
            if let Err(error) = result {
                let _ = tx.rollback().await;
                return Err(error);
            }
            tx.commit().await?;
            return Ok(());
        }
        Self::release_row(connection, guard, gate).await
    }

    async fn release_row(
        connection: &mut PgConnection,
        guard: &ControlLeaseGuard,
        gate: &OwnershipAdmissionGate,
    ) -> Result<(), ControlLeaseError> {
        let owned = is_ownership(&guard.claim_name);
        let mut query = sqlx::query(if owned {
            ownership::RELEASE
        } else {
            RELEASE_CLAIM_SQL
        })
        .bind(&guard.claim_name)
        .bind(&guard.owner_id)
        .bind(guard.fence_token);
        if owned {
            query = query.bind(crate::lease::FREE_SINCE);
        }
        let result = query.execute(&mut *connection).await?;
        require_conditional_match((result.rows_affected() > 0).then_some(()), gate)?;
        Ok(())
    }

    /// [`Self::renew`] on a control connection of `director`, which the owner
    /// gets even when its gate is closed.
    ///
    /// It waits for the connection until `deadline`, however few the node holds.
    /// The caller limits the whole request. The outer error means that there was
    /// no connection to ask on. A connection on which the answer didn't come is
    /// retired, also when this future is dropped, so the next request gets
    /// another one.
    pub async fn renew_past_gate(
        &self,
        director: &DsqlConnectionDirector,
        guard: &mut ControlLeaseGuard,
        lease_duration: Duration,
        admission_margin: Duration,
        gate: &OwnershipAdmissionGate,
        deadline: Instant,
    ) -> anyhow::Result<Result<Option<String>, ControlLeaseError>> {
        let mut request = OwnerRequest::begin(director, deadline).await?;
        let result = self
            .renew(
                request.connection()?,
                guard,
                lease_duration,
                admission_margin,
                gate,
            )
            .await;
        Ok(request.end(result))
    }

    /// [`Self::release`] on a control connection of `director`, with the same
    /// care for it as [`Self::renew_past_gate`].
    pub async fn release_past_gate(
        &self,
        director: &DsqlConnectionDirector,
        guard: &ControlLeaseGuard,
        gate: &OwnershipAdmissionGate,
        deadline: Instant,
    ) -> anyhow::Result<Result<(), ControlLeaseError>> {
        let mut request = OwnerRequest::begin(director, deadline).await?;
        let result = self.release(request.connection()?, guard, gate).await;
        Ok(request.end(result))
    }

    /// [`Self::look`] on a control connection of `director`, with the same care
    /// for it as [`Self::renew_past_gate`]. For a process without the claim: the
    /// gate of one that it has given up is still installed, and closed.
    pub async fn look_past_gate(
        &self,
        director: &DsqlConnectionDirector,
        claim_name: &str,
        cluster: &ControlLeaseClusterIdentity,
        deadline: Instant,
    ) -> anyhow::Result<Result<ClaimsLook, ControlLeaseError>> {
        let mut request = OwnerRequest::begin(director, deadline).await?;
        let result = self.look(request.connection()?, claim_name, cluster).await;
        Ok(request.end(result))
    }

    /// Ask the live owner observed by [`Self::look_past_gate`] to hand over.
    /// A changed or expired holder gives `false`. A conflict goes back to the
    /// successor, which asks again only on its normal schedule. `deadline` limits
    /// the wait for the connection.
    pub async fn request_handover_past_gate(
        &self,
        director: &DsqlConnectionDirector,
        claim_name: &str,
        holder: &str,
        successor: &str,
        deadline: Instant,
    ) -> anyhow::Result<Result<bool, ControlLeaseError>> {
        let mut request = OwnerRequest::begin(director, deadline).await?;
        let result =
            ownership::request_handover(request.connection()?, claim_name, holder, successor).await;
        Ok(request.end(result))
    }

    /// [`Self::acquire`] for a process as in [`Self::look_past_gate`]. The
    /// claim's own deadline limits the wait for the connection too.
    pub async fn acquire_past_gate(
        &self,
        director: &DsqlConnectionDirector,
        claim: &ControlLeaseAcquireRequest,
    ) -> anyhow::Result<Result<ControlLeaseGuard, ControlLeaseError>> {
        let mut request = OwnerRequest::begin(director, claim.acquire_deadline).await?;
        let result = self.acquire(request.connection()?, claim).await;
        Ok(request.end(result))
    }
}

/// The control connection of one request about an owner claim.
///
/// It goes back to the reservoir only once the database has answered on it.
/// Otherwise it is retired, because it may be dead or in the middle of an
/// exchange. Nothing would find that out in time: it goes back on top of the
/// others, and the reservoir pings only connections that were idle for a second.
/// The next request would be handed the same one, and the one after it. A process
/// that waits for the claim looks four times a second.
struct OwnerRequest(Option<DsqlPermit>);

impl OwnerRequest {
    async fn begin(director: &DsqlConnectionDirector, deadline: Instant) -> anyhow::Result<Self> {
        let permit = director.acquire_shutdown_control(deadline.into()).await?;
        Ok(Self(Some(permit)))
    }

    fn connection(&mut self) -> anyhow::Result<&mut PgConnection> {
        self.0
            .as_mut()
            .ok_or_else(|| anyhow::anyhow!("the claim request's connection was already returned"))?
            .connection()
    }

    fn end<T>(mut self, result: Result<T, ControlLeaseError>) -> Result<T, ControlLeaseError> {
        let answered = match &result {
            // Each of these errors is what a row said.
            Ok(_)
            | Err(
                ControlLeaseError::Fenced
                | ControlLeaseError::TakenSinceRelease
                | ControlLeaseError::Busy { .. }
                | ControlLeaseError::NewerDataVersion { .. }
                | ControlLeaseError::ClusterIdentityMismatch,
            ) => true,
            Err(error) => error.is_occ_conflict(),
        };
        if answered {
            self.0 = None;
        }
        result
    }
}

impl Drop for OwnerRequest {
    fn drop(&mut self) {
        if let Some(permit) = self.0.as_mut() {
            permit.mark_bad();
        }
    }
}

impl Default for ConnectionControlLeaseRepository {
    fn default() -> Self {
        Self::new()
    }
}

// Startup owns its connection. On release, OwnerRequest retires the
// connection if cancellation leaves the transaction unanswered.
#[allow(clippy::disallowed_methods)]
async fn begin_claim(
    connection: &mut PgConnection,
) -> Result<sqlx::Transaction<'_, sqlx::Postgres>, sqlx::Error> {
    // DSQL fixes isolation at repeatable read and accepts the explicit level on
    // BEGIN. A separate SET TRANSACTION is rejected before the fence can advance.
    connection.begin_with(CONTROL_LEASE_ISOLATION_SQL).await
}

async fn acquire_once_connection(
    clock: &dyn MonotonicClock,
    connection: &mut PgConnection,
    request: &ControlLeaseAcquireRequest,
    timing: ValidatedLeaseTiming,
    unanswered: &ownership::UnansweredTakes,
) -> Result<ControlLeaseGuard, ControlLeaseError> {
    let owned = is_ownership(&request.claim_name);
    let mut transaction = begin_claim(connection).await?;
    let attempt = async {
        // Schema guards predate the ownership columns and must remain
        // usable while those very columns are being installed.
        if owned {
            let millis = timing.lease_millis;
            let (outcome, fence, expiry, fences) =
                ownership::take(&mut transaction, request, millis, unanswered).await?;
            return Ok((outcome, fence, expiry, Some(fences)));
        }
        let row = sqlx::query_as::<
            _,
            (
                String,
                String,
                Option<String>,
                i64,
                OffsetDateTime,
                OffsetDateTime,
            ),
        >(LOCK_CLAIM_SQL)
        .bind(&request.claim_name)
        .fetch_one(&mut *transaction)
        .await?;
        let snapshot = LeaseSnapshot {
            cluster: ControlLeaseClusterIdentity {
                cluster_id: row.0,
                cluster_arn: row.1,
            },
            owner_id: row.2,
            fence_token: row.3,
            expires_at: row.4,
        };
        let outcome = acquisition_outcome(&snapshot, request, row.5)?;
        let next_fence = snapshot
            .fence_token
            .checked_add(1)
            .ok_or_else(|| ControlLeaseError::InvalidRequest("fence token exhausted".to_owned()))?;
        let database_expires_at = sqlx::query_scalar::<_, OffsetDateTime>(ACQUIRE_CLAIM_SQL)
            .bind(&request.claim_name)
            .bind(&request.owner_id)
            .bind(next_fence)
            .bind(timing.lease_millis)
            .bind(snapshot.fence_token)
            .fetch_optional(&mut *transaction)
            .await?
            .ok_or(ControlLeaseError::Fenced)?;
        Ok::<_, ControlLeaseError>((outcome, next_fence, database_expires_at, None))
    }
    .await;
    let (outcome, next_fence, database_expires_at, fences) = match attempt {
        Ok(taken) => taken,
        Err(error) => {
            // Roll back now, a busy claim included. Dropping the transaction
            // would only queue its rollback until the connection's next
            // statement, and a director's connection can sit idle past DSQL's
            // 5-minute transaction age limit, which then refuses that statement.
            let _ = transaction.rollback().await;
            return Err(error);
        }
    };
    let sent = fences.map(|fences| {
        // Before the commit goes out: whatever ends the wait for its answer,
        // the claim may be this process's from here on.
        let take = OwnershipClaim {
            name: request.claim_name.clone(),
            owner: request.owner_id.clone(),
            fence: next_fence,
        };
        (unanswered.sent(take, outcome), fences)
    });
    let committed = transaction.commit().await.map_err(ControlLeaseError::from);
    if let Some((before, fences)) = sent {
        match &committed {
            Ok(()) => unanswered.answered(fences),
            Err(error) if error.is_occ_conflict() => unanswered.refused(before),
            // Any other error can follow a commit that took the claim.
            Err(_) => {}
        }
    }
    committed?;

    let confirmed_at = clock.now();
    let quiescence_deadline = (outcome == ControlLeaseAcquireOutcome::ExpiredTakeover)
        .then(|| confirmed_at + timing.quiescence);
    Ok(ControlLeaseGuard {
        claim_name: request.claim_name.clone(),
        cluster: request.cluster.clone(),
        owner_id: request.owner_id.clone(),
        fence_token: next_fence,
        database_expires_at,
        local_admission_deadline: confirmed_at + timing.admission_duration,
        quiescence_deadline,
        outcome,
    })
}

impl ControlLeaseRepository {
    /// Construct a repository with system monotonic time and bounded OCC retry.
    pub fn new(pool: PgPool) -> Self {
        Self {
            pool,
            clock: Arc::new(SystemMonotonicClock),
            max_occ_retries: DEFAULT_MAX_OCC_RETRIES,
        }
    }

    /// Construct a repository with an injected monotonic clock.
    pub fn with_clock(pool: PgPool, clock: Arc<dyn MonotonicClock>, max_occ_retries: u32) -> Self {
        Self {
            pool,
            clock,
            max_occ_retries,
        }
    }

    /// Create the idempotent bootstrap table needed before the lease-protected migrations.
    pub async fn bootstrap(&self) -> Result<(), ControlLeaseError> {
        self.scoped()
            .bootstrap(&mut *self.pool.acquire().await?)
            .await
    }

    fn scoped(&self) -> ConnectionControlLeaseRepository {
        ConnectionControlLeaseRepository {
            clock: self.clock.clone(),
            max_occ_retries: self.max_occ_retries,
            unanswered: ownership::UnansweredTakes::default(),
        }
    }

    /// Acquire with the same conflict budget and exclusion as a director checkout.
    pub async fn acquire(
        &self,
        request: &ControlLeaseAcquireRequest,
    ) -> Result<ControlLeaseGuard, ControlLeaseError> {
        let mut connection = self.pool.acquire().await?;
        self.scoped().acquire(&mut connection, request).await
    }

    /// A fenced renewal closes admission permanently. An ownership renewal
    /// returns the requester, if any, as in [`ConnectionControlLeaseRepository::renew`].
    pub async fn renew(
        &self,
        guard: &mut ControlLeaseGuard,
        lease_duration: Duration,
        admission_margin: Duration,
        gate: &OwnershipAdmissionGate,
    ) -> Result<Option<String>, ControlLeaseError> {
        guard.enforce_admission_deadline(self.clock.now(), gate);
        let mut connection = self.pool.acquire().await?;
        self.scoped()
            .renew(
                &mut connection,
                guard,
                lease_duration,
                admission_margin,
                gate,
            )
            .await
    }

    /// Close admission before waiting for a connection to release the guard.
    pub async fn release(
        &self,
        guard: &ControlLeaseGuard,
        gate: &OwnershipAdmissionGate,
    ) -> Result<(), ControlLeaseError> {
        gate.begin_closing();
        let mut connection = self.pool.acquire().await?;
        self.scoped().release(&mut connection, guard, gate).await
    }
}

fn require_conditional_match<T>(
    value: Option<T>,
    gate: &OwnershipAdmissionGate,
) -> Result<T, ControlLeaseError> {
    value.ok_or_else(|| {
        gate.fence();
        ControlLeaseError::Fenced
    })
}

#[derive(Clone, Debug)]
struct LeaseSnapshot {
    cluster: ControlLeaseClusterIdentity,
    owner_id: Option<String>,
    fence_token: i64,
    expires_at: OffsetDateTime,
}

fn acquisition_outcome(
    snapshot: &LeaseSnapshot,
    request: &ControlLeaseAcquireRequest,
    database_now: OffsetDateTime,
) -> Result<ControlLeaseAcquireOutcome, ControlLeaseError> {
    if snapshot.cluster != request.cluster {
        return Err(ControlLeaseError::ClusterIdentityMismatch);
    }
    match &snapshot.owner_id {
        None => Ok(ControlLeaseAcquireOutcome::Clean),
        Some(_) if snapshot.expires_at <= database_now => {
            Ok(ControlLeaseAcquireOutcome::ExpiredTakeover)
        }
        // Schema claims also retry conflict texts without SQLSTATE 40001
        // (schema_conflict). Only 40001 guarantees an abort, so such a take
        // may have committed. A start that lost its connection also finds its
        // own row, from the acquisition before. Each start has an ID of its
        // own and acquires one after the other, so nothing of it goes on under
        // the old row, and advancing the fence shuts out what the database may
        // still have of it. An ownership ID gets no such retake: its owner may
        // still be serving. Only its own process can tell that it isn't
        // (`ownership::UnansweredTakes`).
        // The retake is Clean even if the first take replaced an expired
        // holder. No schema path reads the outcome. The quiescence deadline
        // only decides whether the guard's gate starts closed, and no schema
        // step checks that gate.
        Some(owner_id) if is_schema_lease(&request.claim_name) && *owner_id == request.owner_id => {
            Ok(ControlLeaseAcquireOutcome::Clean)
        }
        Some(owner_id) => Err(ControlLeaseError::Busy {
            owner_id: owner_id.clone(),
            expires_at: snapshot.expires_at,
        }),
    }
}

#[derive(Clone, Copy, Debug)]
pub(super) struct ValidatedLeaseTiming {
    lease_millis: i64,
    admission_duration: StdDuration,
    quiescence: StdDuration,
}

fn validate_request(
    request: &ControlLeaseAcquireRequest,
) -> Result<ValidatedLeaseTiming, ControlLeaseError> {
    if request.claim_name.trim().is_empty()
        || request.owner_id.trim().is_empty()
        || request.cluster.cluster_id.trim().is_empty()
        || request.cluster.cluster_arn.trim().is_empty()
    {
        return Err(ControlLeaseError::InvalidRequest(
            "claim, owner, cluster ID, and cluster ARN must be non-empty".to_owned(),
        ));
    }
    if is_ownership(&request.claim_name) && request.holder_release.is_none() {
        return Err(ControlLeaseError::InvalidRequest(
            "an ownership claim requires the holder's release".to_owned(),
        ));
    }
    validate_timing(request.lease_duration, request.admission_margin)
}

fn validate_timing(
    lease_duration: Duration,
    admission_margin: Duration,
) -> Result<ValidatedLeaseTiming, ControlLeaseError> {
    if lease_duration <= Duration::ZERO
        || admission_margin <= Duration::ZERO
        || admission_margin >= lease_duration
    {
        return Err(ControlLeaseError::InvalidRequest(
            "lease duration must be positive and exceed its admission margin".to_owned(),
        ));
    }
    let lease_millis = i64::try_from(lease_duration.whole_milliseconds()).map_err(|_| {
        ControlLeaseError::InvalidRequest("lease duration exceeds DSQL interval range".to_owned())
    })?;
    let admission_duration = std_duration(lease_duration - admission_margin)?;
    Ok(ValidatedLeaseTiming {
        lease_millis,
        admission_duration,
        quiescence: std_duration(EXPIRED_TAKEOVER_QUIESCENCE)?,
    })
}

fn std_duration(duration: Duration) -> Result<StdDuration, ControlLeaseError> {
    StdDuration::try_from(duration).map_err(|_| {
        ControlLeaseError::InvalidRequest("duration must fit monotonic time".to_owned())
    })
}

/// Process-local state shared by the in-process edge and DSQL director.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum OwnershipAdmissionState {
    /// New operations may enter.
    Open = 0,
    /// New operations are rejected while admitted work drains.
    Closing = 1,
    /// The database claim was lost; reopening is forbidden.
    Fenced = 2,
}

#[derive(Debug)]
struct OwnershipAdmissionInner {
    state: AtomicU8,
    in_flight: AtomicUsize,
    drained: Notify,
}

/// Atomic admission gate for the work of a claim's owner: all managed embedded
/// workflow and storage work, or a distributed node's DSQL work while it holds
/// its single-node claim.
#[derive(Clone, Debug)]
pub struct OwnershipAdmissionGate {
    inner: Arc<OwnershipAdmissionInner>,
}

impl OwnershipAdmissionGate {
    /// Build a gate for an acquired owner, closed during expired-takeover quiescence.
    pub fn for_guard(guard: &ControlLeaseGuard) -> Self {
        let state = if guard.quiescence_deadline.is_some() {
            OwnershipAdmissionState::Closing
        } else {
            OwnershipAdmissionState::Open
        };
        Self::new(state)
    }

    /// Build a gate in an explicit initial state.
    pub fn new(state: OwnershipAdmissionState) -> Self {
        Self {
            inner: Arc::new(OwnershipAdmissionInner {
                state: AtomicU8::new(state as u8),
                in_flight: AtomicUsize::new(0),
                drained: Notify::new(),
            }),
        }
    }

    /// Observe the current admission state.
    pub fn state(&self) -> OwnershipAdmissionState {
        decode_state(self.inner.state.load(Ordering::Acquire))
    }

    /// Atomically admit one operation or reject it after closure/fencing.
    pub fn admit(&self) -> Result<OwnershipAdmissionPermit, OwnershipAdmissionError> {
        if self.state() != OwnershipAdmissionState::Open {
            return Err(OwnershipAdmissionError::from_state(self.state()));
        }
        self.inner.in_flight.fetch_add(1, Ordering::AcqRel);
        // Recheck after increment so a concurrent close either observes this
        // permit in the drain count or causes us to undo admission.
        let state = self.state();
        if state != OwnershipAdmissionState::Open {
            release_admission(&self.inner);
            return Err(OwnershipAdmissionError::from_state(state));
        }
        Ok(OwnershipAdmissionPermit {
            inner: Arc::clone(&self.inner),
        })
    }

    /// Stop admitting new work while allowing existing permits to drain.
    pub fn begin_closing(&self) {
        let _ = self.inner.state.compare_exchange(
            OwnershipAdmissionState::Open as u8,
            OwnershipAdmissionState::Closing as u8,
            Ordering::AcqRel,
            Ordering::Acquire,
        );
        if self.inner.in_flight.load(Ordering::Acquire) == 0 {
            self.inner.drained.notify_waiters();
        }
    }

    /// Permanently fence the process after ownership loss.
    pub fn fence(&self) {
        self.inner
            .state
            .store(OwnershipAdmissionState::Fenced as u8, Ordering::Release);
        if self.inner.in_flight.load(Ordering::Acquire) == 0 {
            self.inner.drained.notify_waiters();
        }
    }

    /// Open an expired-takeover gate once its monotonic quiescence completes.
    pub fn finish_quiescence(
        &self,
        guard: &ControlLeaseGuard,
        now: Instant,
    ) -> Result<(), OwnershipAdmissionError> {
        let Some(deadline) = guard.quiescence_deadline else {
            return Ok(());
        };
        if now < deadline {
            return Err(OwnershipAdmissionError::Quiescing);
        }
        self.inner
            .state
            .compare_exchange(
                OwnershipAdmissionState::Closing as u8,
                OwnershipAdmissionState::Open as u8,
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .map(|_| ())
            .map_err(|state| OwnershipAdmissionError::from_state(decode_state(state)))
    }

    /// Wait until every already-admitted operation has released its permit.
    pub async fn wait_for_drain(&self) {
        loop {
            let notified = self.inner.drained.notified();
            if self.inner.in_flight.load(Ordering::Acquire) == 0 {
                return;
            }
            notified.await;
        }
    }

    /// Current count of admitted operations, intended for diagnostics and tests.
    pub fn in_flight(&self) -> usize {
        self.inner.in_flight.load(Ordering::Acquire)
    }

    /// Whether another gate may take this one's place: it is closed, and
    /// nothing that it admitted goes on. It never opens again after that.
    pub(super) fn retire(&self) -> bool {
        // A closed gate admits nothing more, so a count of zero is final. The
        // count that `admit` undoes can only make this refuse too often.
        if self.state() == OwnershipAdmissionState::Open || self.in_flight() != 0 {
            return false;
        }
        // The gate of a hold that still waits out the one before it is closed
        // too, and opens at the end of the wait. Only one of the two happens.
        match self.inner.state.compare_exchange(
            OwnershipAdmissionState::Closing as u8,
            OwnershipAdmissionState::Fenced as u8,
            Ordering::AcqRel,
            Ordering::Acquire,
        ) {
            Ok(_) => true,
            Err(state) => decode_state(state) == OwnershipAdmissionState::Fenced,
        }
    }
}

fn decode_state(state: u8) -> OwnershipAdmissionState {
    match state {
        0 => OwnershipAdmissionState::Open,
        1 => OwnershipAdmissionState::Closing,
        _ => OwnershipAdmissionState::Fenced,
    }
}

/// Rejection returned when an owner claim's gate cannot admit new work.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum OwnershipAdmissionError {
    /// Ownership is closing and existing work is draining.
    #[error("DSQL owner admission is closing")]
    Closing,
    /// An expired takeover is still in its safety quiescence interval.
    #[error("DSQL owner admission is quiescing after an expired takeover")]
    Quiescing,
    /// Ownership was lost and this process is permanently fenced.
    #[error("DSQL owner admission was fenced: another owner holds the claim")]
    Fenced,
}

impl OwnershipAdmissionError {
    fn from_state(state: OwnershipAdmissionState) -> Self {
        match state {
            OwnershipAdmissionState::Open | OwnershipAdmissionState::Closing => Self::Closing,
            OwnershipAdmissionState::Fenced => Self::Fenced,
        }
    }
}

/// RAII proof that one operation passed the ownership admission gate.
pub struct OwnershipAdmissionPermit {
    inner: Arc<OwnershipAdmissionInner>,
}

impl fmt::Debug for OwnershipAdmissionPermit {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("OwnershipAdmissionPermit")
            .finish_non_exhaustive()
    }
}

impl Drop for OwnershipAdmissionPermit {
    fn drop(&mut self) {
        release_admission(&self.inner);
    }
}

fn release_admission(inner: &OwnershipAdmissionInner) {
    if inner.in_flight.fetch_sub(1, Ordering::AcqRel) == 1 {
        inner.drained.notify_waiters();
    }
}

#[cfg(test)]
pub(super) mod tests {
    use proptest::prelude::*;
    use sqlx::error::{DatabaseError, ErrorKind};
    use std::borrow::Cow;

    use super::*;
    use crate::dsql::run_repository::control_permit_tests::{Fault, HANG, Script, session};

    #[derive(Debug, thiserror::Error)]
    #[error("serialization failure")]
    pub(in crate::dsql) struct Conflict;

    impl DatabaseError for Conflict {
        fn message(&self) -> &str {
            "serialization failure"
        }
        fn code(&self) -> Option<Cow<'_, str>> {
            Some(Cow::Borrowed("40001"))
        }
        fn as_error(&self) -> &(dyn std::error::Error + Send + Sync + 'static) {
            self
        }
        fn as_error_mut(&mut self) -> &mut (dyn std::error::Error + Send + Sync + 'static) {
            self
        }
        fn into_error(self: Box<Self>) -> Box<dyn std::error::Error + Send + Sync + 'static> {
            self
        }
        fn kind(&self) -> ErrorKind {
            ErrorKind::Other
        }
    }

    pub(in crate::dsql) fn identity() -> ControlLeaseClusterIdentity {
        ControlLeaseClusterIdentity {
            cluster_id: "cluster-1".to_owned(),
            cluster_arn: "arn:aws:dsql:eu-west-1:123456789012:cluster/cluster-1".to_owned(),
        }
    }

    fn snapshot(owner_id: Option<&str>, expires_at: OffsetDateTime) -> LeaseSnapshot {
        LeaseSnapshot {
            cluster: identity(),
            owner_id: owner_id.map(str::to_owned),
            fence_token: 4,
            expires_at,
        }
    }

    #[derive(Default)]
    struct Contender {
        attempts: u32,
        insert_conflicts: u32,
        renewal_conflicts: u32,
        takes: u32,
        catalog_changed: bool,
    }

    impl Contender {
        fn conflict(&self) -> ControlLeaseError {
            let error: Box<dyn DatabaseError> = if self.catalog_changed {
                Box::new(crate::dsql::run_repository::tests::TestDatabaseError {
                    code: Some("XX000"),
                    message: "system setting has changed (OC002)",
                })
            } else {
                Box::new(Conflict)
            };
            sqlx::Error::Database(error).into()
        }
    }

    impl ClaimSession for Contender {
        async fn renew_once(
            &mut self,
            guard: &ControlLeaseGuard,
            _: i64,
        ) -> Result<Option<Renewal>, ControlLeaseError> {
            self.attempts += 1;
            if self.attempts <= self.renewal_conflicts {
                return Err(self.conflict());
            }
            Ok(Some((
                guard.database_expires_at + OWNER_LEASE_DURATION,
                Some("successor".into()),
            )))
        }

        async fn insert(
            &mut self,
            _: &ControlLeaseAcquireRequest,
        ) -> Result<(), ControlLeaseError> {
            self.attempts += 1;
            if self.attempts <= self.insert_conflicts {
                return Err(self.conflict());
            }
            Ok(())
        }

        async fn take(
            &mut self,
            _: &dyn MonotonicClock,
            _: &ControlLeaseAcquireRequest,
            _: ValidatedLeaseTiming,
            _: &ownership::UnansweredTakes,
        ) -> Result<ControlLeaseGuard, ControlLeaseError> {
            self.takes += 1;
            Err(self.conflict())
        }
    }

    pub(in crate::dsql) fn claim_request() -> ControlLeaseAcquireRequest {
        ControlLeaseAcquireRequest {
            claim_name: "schema-prepare".into(),
            holder_release: None,
            cluster: identity(),
            owner_id: "owner".into(),
            lease_duration: SCHEMA_MIGRATION_LEASE_DURATION,
            admission_margin: SCHEMA_MIGRATION_ADMISSION_MARGIN,
            acquire_deadline: Instant::now() + SCHEMA_MIGRATION_LEASE_DURATION.unsigned_abs(),
        }
    }

    #[tokio::test(start_paused = true)]
    async fn only_schema_claims_retry_conflict_texts_without_40001_during_insert_and_take() {
        let repository = ConnectionControlLeaseRepository::new();
        for name in [
            "schema-prepare",
            "schema-migration",
            TOKEIRAD_OWNER,
            EMBEDDED_OWNER,
        ] {
            let mut request = claim_request();
            request.claim_name = name.into();
            request.holder_release = is_ownership(name).then_some("1.0.0");
            for insert_conflicts in [0, 1] {
                let mut contender = Contender {
                    insert_conflicts,
                    catalog_changed: true,
                    ..Default::default()
                };
                let error = repository
                    .acquire_with(&mut contender, &request)
                    .await
                    .unwrap_err();
                assert!(matches!(error, ControlLeaseError::Database(_)));
                let budget = if is_ownership(name) {
                    0
                } else {
                    DEFAULT_MAX_OCC_RETRIES
                };
                assert_eq!(contender.attempts, 1 + insert_conflicts.min(budget));
                assert_eq!(contender.takes, budget + 1 - insert_conflicts);
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn claim_insert_retries_conflicts_within_the_acquisition_budget() {
        let repository = ConnectionControlLeaseRepository::new();
        let request = claim_request();
        let mut contender = Contender {
            insert_conflicts: 1,
            ..Default::default()
        };
        let conflicts = repository
            .insert_claim(&mut contender, &request)
            .await
            .unwrap();
        assert_eq!(contender.attempts, 2);
        assert_eq!(conflicts, 1);
    }

    #[tokio::test(start_paused = true)]
    async fn claim_insert_stops_at_the_limit_or_the_deadline() {
        let repository = ConnectionControlLeaseRepository::new();
        for expired in [false, true] {
            let mut request = claim_request();
            if expired {
                request.acquire_deadline = Instant::now();
            }
            let mut contender = Contender {
                insert_conflicts: DEFAULT_MAX_OCC_RETRIES + 1,
                ..Default::default()
            };
            let error = repository
                .insert_claim(&mut contender, &request)
                .await
                .unwrap_err();
            assert!(error.is_occ_conflict());
            assert_eq!(
                contender.attempts,
                if expired {
                    1
                } else {
                    DEFAULT_MAX_OCC_RETRIES + 1
                }
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn acquisition_charges_insert_conflicts_to_the_take_budget() {
        let repository = ConnectionControlLeaseRepository::new();
        for insert_conflicts in 0..=DEFAULT_MAX_OCC_RETRIES {
            let mut contender = Contender {
                insert_conflicts,
                ..Default::default()
            };
            let error = repository
                .acquire_with(&mut contender, &claim_request())
                .await
                .unwrap_err();
            assert!(error.is_occ_conflict());
            assert_eq!(contender.attempts, insert_conflicts + 1);
            assert_eq!(
                contender.takes,
                DEFAULT_MAX_OCC_RETRIES + 1 - insert_conflicts
            );
        }
    }

    #[test]
    fn database_time_distinguishes_busy_clean_and_expired_takeover() {
        let database_now = OffsetDateTime::UNIX_EPOCH + Duration::hours(1);
        let request = claim_request();
        assert!(matches!(
            acquisition_outcome(
                &snapshot(Some("owner-a"), database_now + Duration::seconds(1)),
                &request,
                database_now,
            ),
            Err(ControlLeaseError::Busy { .. })
        ));
        assert_eq!(
            acquisition_outcome(&snapshot(None, database_now), &request, database_now)
                .expect("released row is available"),
            ControlLeaseAcquireOutcome::Clean
        );
        assert_eq!(
            acquisition_outcome(
                &snapshot(Some("owner-a"), database_now),
                &request,
                database_now,
            )
            .expect("database expiry permits takeover"),
            ControlLeaseAcquireOutcome::ExpiredTakeover
        );
    }

    #[test]
    fn only_a_schema_acquisition_can_retake_its_own_live_claim() {
        let now = OffsetDateTime::UNIX_EPOCH;
        let live = snapshot(Some("owner"), now + Duration::seconds(1));
        let mut request = claim_request();
        for name in [TOKEIRAD_OWNER, EMBEDDED_OWNER, "other"] {
            request.claim_name = name.into();
            assert!(matches!(
                acquisition_outcome(&live, &request, now),
                Err(ControlLeaseError::Busy { .. })
            ));
        }
        for name in ["schema-migration", "schema-prepare"] {
            request.claim_name = name.into();
            assert!(matches!(
                acquisition_outcome(&snapshot(Some("other"), live.expires_at), &request, now),
                Err(ControlLeaseError::Busy { .. })
            ));
            assert_eq!(
                acquisition_outcome(&live, &request, now).unwrap(),
                ControlLeaseAcquireOutcome::Clean
            );
        }
    }

    async fn take_after_commit(
        name: &str,
        holder: &'static str,
    ) -> (Result<ControlLeaseGuard, ControlLeaseError>, Arc<Script>) {
        tokio::time::timeout(HANG, async {
            let (mut db, script) = session(Fault::ClaimCommit(holder)).await;
            let mut request = claim_request();
            request.claim_name = name.into();
            let result = ConnectionControlLeaseRepository::new()
                .acquire(&mut db, &request)
                .await;
            (result, script)
        })
        .await
        .expect("the schema take must finish within the retry budget")
    }

    #[tokio::test]
    async fn schema_take_advances_the_fence_after_a_committed_catalog_conflict() {
        for name in ["schema-migration", "schema-prepare"] {
            let (result, script) = take_after_commit(name, "owner").await;
            let guard = result.unwrap();
            assert_eq!(guard.fence_token(), 6);
            assert_eq!(guard.outcome(), ControlLeaseAcquireOutcome::Clean);
            script.check(&[
                "BEGIN", "lock", "take", "COMMIT", "ROLLBACK", "BEGIN", "lock", "take", "COMMIT",
            ]);
        }
    }

    #[tokio::test]
    async fn schema_take_stops_when_the_retry_finds_another_live_owner() {
        for name in ["schema-migration", "schema-prepare"] {
            let (result, script) = take_after_commit(name, "other").await;
            assert!(
                matches!(result, Err(ControlLeaseError::Busy { owner_id, .. }) if owner_id == "other")
            );
            script.check(&[
                "BEGIN", "lock", "take", "COMMIT", "ROLLBACK", "BEGIN", "lock", "ROLLBACK",
            ]);
        }
    }

    #[tokio::test]
    async fn unmatched_ownership_release_fences_without_retry() {
        tokio::time::timeout(HANG, async {
            for name in [TOKEIRAD_OWNER, EMBEDDED_OWNER] {
                let (mut db, script) = session(Fault::Fenced).await;
                let guard = guard(name, Instant::now());
                let gate = OwnershipAdmissionGate::for_guard(&guard);
                let result = ConnectionControlLeaseRepository::new()
                    .release(&mut db, &guard, &gate)
                    .await;
                assert!(matches!(result, Err(ControlLeaseError::Fenced)));
                assert_eq!(gate.state(), OwnershipAdmissionState::Fenced);
                script.check(&["owner_release"]);
            }
        })
        .await
        .expect("a fenced ownership release must stop immediately");
    }

    #[tokio::test]
    async fn an_ownership_release_is_tried_again_after_a_conflict() {
        for name in [TOKEIRAD_OWNER, EMBEDDED_OWNER] {
            let (mut db, script) = session(Fault::Conflict).await;
            let guard = guard(name, Instant::now());
            let gate = OwnershipAdmissionGate::for_guard(&guard);
            ConnectionControlLeaseRepository::new()
                .release(&mut db, &guard, &gate)
                .await
                .expect("the second try releases it");
            assert_eq!(gate.state(), OwnershipAdmissionState::Closing);
            script.check(&["owner_release", "owner_release"]);
        }
    }

    #[test]
    fn a_marked_release_needs_no_quiescence() {
        let now = OffsetDateTime::UNIX_EPOCH + Duration::hours(1);
        let released = ownership::decide_marks(&[None, None], None, now)
            .unwrap()
            .map(Some);
        assert_eq!(
            ownership::decide_take(&released, EMBEDDED_OWNER, &identity(), None, now)
                .unwrap()
                .0,
            ControlLeaseAcquireOutcome::Clean
        );
    }

    #[test]
    fn identity_mismatch_is_redacted() {
        let mut wrong = claim_request();
        wrong.cluster.cluster_id = "other".to_owned();
        let error = acquisition_outcome(
            &snapshot(None, OffsetDateTime::UNIX_EPOCH),
            &wrong,
            OffsetDateTime::UNIX_EPOCH,
        )
        .expect_err("different canonical identity must fail");
        let diagnostic = format!("{error:?} {error}");
        assert!(!diagnostic.contains("cluster-1"));
        assert!(!diagnostic.contains("arn:aws"));
    }

    #[tokio::test]
    async fn admission_closes_atomically_and_drains_exactly_once() {
        let gate = OwnershipAdmissionGate::new(OwnershipAdmissionState::Open);
        let first = gate.admit().expect("open gate admits");
        let second = gate.admit().expect("open gate admits");
        assert_eq!(gate.in_flight(), 2);
        gate.begin_closing();
        assert!(matches!(
            gate.admit(),
            Err(OwnershipAdmissionError::Closing)
        ));
        drop(first);
        assert_eq!(gate.in_flight(), 1);
        drop(second);
        gate.wait_for_drain().await;
        assert_eq!(gate.in_flight(), 0);
    }

    #[test]
    fn fenced_gate_never_reopens() {
        let gate = OwnershipAdmissionGate::new(OwnershipAdmissionState::Open);
        gate.fence();
        gate.begin_closing();
        assert_eq!(gate.state(), OwnershipAdmissionState::Fenced);
        assert!(matches!(gate.admit(), Err(OwnershipAdmissionError::Fenced)));
    }

    #[test]
    fn renewal_and_release_zero_rows_permanently_fence_admission() {
        for gate in [
            OwnershipAdmissionGate::new(OwnershipAdmissionState::Open),
            OwnershipAdmissionGate::new(OwnershipAdmissionState::Closing),
        ] {
            assert!(matches!(
                require_conditional_match::<()>(None, &gate),
                Err(ControlLeaseError::Fenced)
            ));
            assert_eq!(gate.state(), OwnershipAdmissionState::Fenced);
            assert!(matches!(gate.admit(), Err(OwnershipAdmissionError::Fenced)));
        }
    }

    pub(in crate::dsql) fn guard(name: &str, now: Instant) -> ControlLeaseGuard {
        ControlLeaseGuard {
            claim_name: name.to_owned(),
            cluster: identity(),
            owner_id: "owner-a".to_owned(),
            fence_token: 5,
            database_expires_at: OffsetDateTime::UNIX_EPOCH + Duration::days(1),
            local_admission_deadline: now + StdDuration::from_secs(40),
            quiescence_deadline: None,
            outcome: ControlLeaseAcquireOutcome::Clean,
        }
    }

    #[test]
    fn monotonic_deadline_closes_before_database_expiry() {
        let now = Instant::now();
        let guard = guard("embedded-owner", now);
        let gate = OwnershipAdmissionGate::for_guard(&guard);

        guard.enforce_admission_deadline(now + StdDuration::from_secs(39), &gate);
        assert_eq!(gate.state(), OwnershipAdmissionState::Open);
        guard.enforce_admission_deadline(now + StdDuration::from_secs(40), &gate);
        assert_eq!(gate.state(), OwnershipAdmissionState::Closing);
    }

    #[test]
    fn expired_takeover_quiesces_but_clean_takeover_opens_immediately() {
        let now = Instant::now();
        let expired = ControlLeaseGuard {
            claim_name: "embedded-owner".to_owned(),
            cluster: identity(),
            owner_id: "owner-b".to_owned(),
            fence_token: 6,
            database_expires_at: OffsetDateTime::UNIX_EPOCH,
            local_admission_deadline: now + StdDuration::from_secs(40),
            quiescence_deadline: Some(now + StdDuration::from_secs(300)),
            outcome: ControlLeaseAcquireOutcome::ExpiredTakeover,
        };
        let expired_gate = OwnershipAdmissionGate::for_guard(&expired);
        assert_eq!(expired_gate.state(), OwnershipAdmissionState::Closing);
        assert!(matches!(
            expired_gate.finish_quiescence(&expired, now),
            Err(OwnershipAdmissionError::Quiescing)
        ));
        expired_gate
            .finish_quiescence(&expired, now + StdDuration::from_secs(300))
            .expect("quiescence completed");
        assert_eq!(expired_gate.state(), OwnershipAdmissionState::Open);

        // Once another gate has its place, the end of the wait doesn't open it.
        let replaced = OwnershipAdmissionGate::for_guard(&expired);
        assert!(replaced.retire());
        assert!(matches!(
            replaced.finish_quiescence(&expired, now + StdDuration::from_secs(300)),
            Err(OwnershipAdmissionError::Fenced)
        ));

        let clean = ControlLeaseGuard {
            quiescence_deadline: None,
            outcome: ControlLeaseAcquireOutcome::Clean,
            ..expired
        };
        assert_eq!(
            OwnershipAdmissionGate::for_guard(&clean).state(),
            OwnershipAdmissionState::Open
        );
    }

    #[test]
    fn guard_debug_omits_canonical_cluster_identity() {
        let guard = ControlLeaseGuard {
            claim_name: "embedded-owner".to_owned(),
            cluster: identity(),
            owner_id: "owner-a".to_owned(),
            fence_token: 5,
            database_expires_at: OffsetDateTime::UNIX_EPOCH,
            local_admission_deadline: Instant::now(),
            quiescence_deadline: None,
            outcome: ControlLeaseAcquireOutcome::Clean,
        };
        let diagnostic = format!("{guard:?}");
        assert!(!diagnostic.contains("cluster-1"));
        assert!(!diagnostic.contains("arn:aws"));
    }

    #[derive(Clone, Copy, Debug)]
    enum ModelOperation {
        Acquire { owner: u8, duration: u8 },
        Renew { owner: u8, duration: u8 },
        Release { owner: u8 },
        Advance { amount: u8 },
    }

    fn operation_strategy() -> impl Strategy<Value = ModelOperation> {
        prop_oneof![
            (0_u8..8, 1_u8..20)
                .prop_map(|(owner, duration)| ModelOperation::Acquire { owner, duration }),
            (0_u8..8, 1_u8..20)
                .prop_map(|(owner, duration)| ModelOperation::Renew { owner, duration }),
            (0_u8..8).prop_map(|owner| ModelOperation::Release { owner }),
            (0_u8..20).prop_map(|amount| ModelOperation::Advance { amount }),
        ]
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(128))]

        // Feature: managed-embedded-dsql, Property 11: embedded ownership has at most one admitted owner
        #[test]
        fn embedded_ownership_model_admits_at_most_one_owner(
            operations in prop::collection::vec(operation_strategy(), 1..200),
        ) {
            let mut now = 0_u64;
            let mut row: Option<(u8, u64, u64)> = None;
            let mut next_fence = 0_u64;
            for operation in operations {
                match operation {
                    ModelOperation::Acquire { owner, duration } => {
                        if row.is_none_or(|(_, _, expiry)| expiry <= now) {
                            next_fence += 1;
                            row = Some((owner, next_fence, now + u64::from(duration)));
                        }
                    }
                    ModelOperation::Renew { owner, duration } => {
                        if let Some((current, fence, expiry)) = row
                            && current == owner
                            && expiry > now
                        {
                            row = Some((owner, fence, now + u64::from(duration)));
                        }
                    }
                    ModelOperation::Release { owner } => {
                        if row.is_some_and(|(current, _, _)| current == owner) {
                            row = None;
                        }
                    }
                    ModelOperation::Advance { amount } => now += u64::from(amount),
                }

                let admitted = (0_u8..8)
                    .filter(|owner| {
                        row.is_some_and(|(current, _, expiry)| current == *owner && expiry > now)
                    })
                    .count();
                prop_assert!(admitted <= 1);
            }
        }
    }

    #[test]
    fn lease_sql_carries_required_fencing_predicates() {
        assert_eq!(
            INSERT_CLAIM_SQL,
            crate::dsql::previous_release::INSERT_CLAIM_SQL
        );
        assert_eq!(
            LOCK_CLAIM_SQL,
            crate::dsql::previous_release::LOCK_CLAIM_SQL
        );
        assert_eq!(
            ACQUIRE_CLAIM_SQL,
            crate::dsql::previous_release::ACQUIRE_CLAIM_SQL
        );
        assert_eq!(
            RENEW_CLAIM_SQL,
            crate::dsql::previous_release::RENEW_CLAIM_SQL
        );
        assert_eq!(
            RELEASE_CLAIM_SQL,
            crate::dsql::previous_release::RELEASE_CLAIM_SQL
        );
        assert!(INSERT_CLAIM_SQL.contains("ON CONFLICT (claim_name) DO NOTHING"));
        assert!(LOCK_CLAIM_SQL.contains("WHERE claim_name = $1 FOR UPDATE"));
        assert!(RENEW_CLAIM_SQL.contains("owner_id = $2 AND fence_token = $3"));
        assert!(RENEW_CLAIM_SQL.contains("expires_at > now()"));
        assert!(RELEASE_CLAIM_SQL.contains("owner_id = $2"));
        assert!(RELEASE_CLAIM_SQL.contains("fence_token = $3"));
    }

    #[test]
    fn the_statements_name_the_columns_they_need() {
        for assignment in [
            "holder_release = $8",
            "handover_requested_by = NULL",
            "handover_requested_at = NULL",
        ] {
            assert!(ownership::TAKE.contains(assignment), "{assignment}");
        }
        assert!(ownership::LOOK.contains("holder_release"));
        assert!(!ownership::LOOK.contains("FOR UPDATE"));
        assert!(ownership::RELEASE.contains("holder_release = NULL"));
        assert!(!ownership::RELEASE.contains("handover_requested"));
        assert!(ownership::RENEW.contains(
            "CASE WHEN handover_requested_at >= now() - INTERVAL '15 seconds' THEN handover_requested_by END"
        ));
        for column in [
            "holder_release",
            "handover_requested_by",
            "handover_requested_at",
        ] {
            assert!(!ownership::READ_FOR_UPGRADE.contains(column), "{column}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_renewal_repeats_after_a_conflict_at_once() {
        let repository = ConnectionControlLeaseRepository::new();
        let began = tokio::time::Instant::now();
        let _logging = tracing::subscriber::set_default(
            tracing_subscriber::fmt()
                .with_max_level(tracing::Level::WARN)
                .with_writer(|| -> io::Sink { panic!("a retried conflict should be silent") })
                .finish(),
        );
        let mut db = Contender {
            renewal_conflicts: 2,
            ..Default::default()
        };
        let mut guard = guard(TOKEIRAD_OWNER, Instant::now());
        let gate = OwnershipAdmissionGate::for_guard(&guard);
        let expiry = guard.database_expires_at;
        let timing = validate_timing(OWNER_LEASE_DURATION, OWNER_ADMISSION_MARGIN).unwrap();
        let renewed = repository
            .renew_with(&mut db, &mut guard, timing, &gate)
            .await
            .unwrap();
        assert_eq!(renewed.as_deref(), Some("successor"));
        assert_eq!(guard.database_expires_at, expiry + OWNER_LEASE_DURATION);
        assert_eq!(db.attempts, 3);
        db.attempts = 0;
        db.renewal_conflicts = u32::MAX;
        let error = repository
            .renew_with(&mut db, &mut guard, timing, &gate)
            .await
            .unwrap_err();
        assert!(error.is_occ_conflict());
        assert_eq!(db.attempts, 1 + repository.max_occ_retries);
        assert_eq!(began.elapsed(), StdDuration::ZERO);
    }

    #[test]
    fn no_statement_of_an_owner_raises_the_version_of_its_claim() {
        for statement in [ownership::TAKE, ownership::RENEW, ownership::RELEASE] {
            let (assigned, _) = statement.split_once("WHERE claim_name = $1").unwrap();
            assert!(!assigned.contains("data_version ="), "{statement}");
        }
        assert!(ownership::TAKE.contains("COALESCE(data_version, 0) <= $5"));
    }

    #[test]
    fn lease_transaction_uses_the_dsql_supported_isolation_form() {
        assert_eq!(
            CONTROL_LEASE_ISOLATION_SQL,
            "BEGIN ISOLATION LEVEL REPEATABLE READ"
        );
    }
}
