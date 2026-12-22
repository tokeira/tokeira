//! Durable batch operations: one record per job, worked by one node at a time.
//!
//! A job is a row and, when its request is large, some parts:
//!
//! - **The request** never changes. It is written with the row and read only by
//!   the node that works the job and by describe.
//! - **The record** is everything that does change: the state, the counts and
//!   how far the job has got. A page commit, a renewal and a stop rewrite the
//!   record and leave the request alone.
//! - **The lease** ([`crate::record_lease`]) says which node works the job.
//!
//! Every write names what it expects to find. A write by the working node names
//! its claim, and one that changes the record also names the version it read. A
//! job deleted and created again under the same ID starts at version 1 and
//! epoch 1, so each write names the job's *incarnation* too.
//!
//! The rules are methods of [`StoredBatchOperation`], and both backends apply
//! them to the row they read in the transaction that writes it.
//!
//! The in-memory store's snapshots leave batches out: a restored development
//! store has none.

use anyhow::{Context, Result, bail, ensure};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use time::OffsetDateTime;
use tokeira_types::{EventPrincipal, NamespaceId};
use uuid::Uuid;

use crate::{
    codec::{decode_document, decode_exact, encode_document},
    record_lease::{LeaseAfterWrite, LeaseClaim, LeaseHolder, RecordLease, RecordWrite},
    schema_contract::sha256_hex,
    value_parts::{PART_BYTES, join, join_parts},
};

/// The first byte of an encoded request. A new layout takes a new number.
const REQUEST_VERSION: u8 = 1;

/// The first byte of an encoded record.
const RECORD_VERSION: u8 = 1;

/// The largest stop reason and identity the record holds itself. Longer ones go
/// to the parts table, because v1.32.0 bounds them only by the size of a gRPC
/// message, and the record must stay small: every page commit rewrites it, and
/// a list reads it for every job.
const INLINE_STOP_BYTES: usize = 1024;

/// Names a job. The caller chose the job ID.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct BatchOperationKey {
    /// The namespace the job was started in.
    pub namespace_id: NamespaceId,
    /// The ID the caller gave it.
    pub job_id: String,
}

/// What the store finds a job by within its namespace, and the order of its lists and scans.
///
/// It is a digest, because a job ID may have 1,000 bytes and DSQL refuses a key as long as
/// that. No job has an empty ID, so the empty one stands for the start of a namespace.
pub(crate) fn job_key(job_id: &str) -> String {
    if job_id.is_empty() {
        String::new()
    } else {
        sha256_hex(job_id.as_bytes())
    }
}

/// Refuse `found`, the row under the [`job_key`] of `key`, if it is another job's. Every read
/// and write of one job goes through here. A second job with the same digest has never been
/// seen, but a caller that took one for the other could stop or delete the wrong work.
pub(crate) fn check_job(
    key: &BatchOperationKey,
    found: StoredBatchOperation,
) -> Result<StoredBatchOperation> {
    ensure!(
        found.key == *key,
        "the row for batch operation {:?} belongs to {:?}",
        key.job_id,
        found.key.job_id
    );
    Ok(found)
}

/// Names one life of a job.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct BatchOperationId {
    /// The job.
    pub key: BatchOperationKey,
    /// Drawn when the job was created.
    pub incarnation: Uuid,
}

/// Names one version of one life of a job, which is what a write that changes
/// the record expects to find.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct BatchOperationVersion {
    /// The job and its life.
    pub id: BatchOperationId,
    /// Rises by one with every change to the record. Claims and renewals leave
    /// it alone, so that they never make a stop start again.
    pub version: u64,
}

/// What a job does to each workflow.
///
/// Stored by position. Append new kinds, and never reorder these.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum BatchOperationType {
    /// Terminate it.
    Terminate,
    /// Request its cancellation.
    Cancel,
    /// Signal it.
    Signal,
    /// Delete it.
    Delete,
    /// Reset it.
    Reset,
    /// Change its execution options.
    UpdateWorkflowExecutionOptions,
    /// Unpause its matching pending activities.
    UnpauseActivity,
    /// Reset its matching pending activities.
    ResetActivity,
    /// Change the options of its matching pending activities.
    UpdateActivityOptions,
}

/// Where a job is in its life. Stored by position.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum BatchOperationState {
    /// Some node works it, or will.
    Running,
    /// Every page is done.
    Completed,
    /// It was stopped, or it could not go on.
    Failed,
}

impl BatchOperationState {
    /// The text the `state` column holds. `idx_batch_operation_running` names
    /// the first, and an operator can read them. Otherwise the record counts.
    pub(crate) const fn to_db(self) -> &'static str {
        match self {
            Self::Running => "running",
            Self::Completed => "completed",
            Self::Failed => "failed",
        }
    }
}

/// How far a job has got: the first target of the first page that isn't done.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct BatchCursor {
    /// The visibility page to read next, for a job that has a query.
    pub page_token: Vec<u8>,
    /// The target to work next, for a job that lists its targets.
    pub index: u64,
}

/// Why a job was stopped, and by whom.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BatchStop {
    /// The reason in the request.
    pub reason: String,
    /// The caller.
    pub identity: String,
}

/// Where a stopped job keeps its [`BatchStop`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum StoredBatchStop {
    /// In the record.
    Inline(BatchStop),
    /// In this many parts.
    InParts(u32),
}

/// Everything about a job that changes, and what a list shows.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BatchOperationRecord {
    /// Drawn when the job was created.
    pub incarnation: Uuid,
    /// What the job does.
    pub operation_type: BatchOperationType,
    /// Where it is in its life.
    pub state: BatchOperationState,
    /// When it was started.
    pub start_time: OffsetDateTime,
    /// When it completed or failed.
    pub close_time: Option<OffsetDateTime>,
    /// How many targets it had when it started. A query's is counted once, and
    /// is `None` until then.
    pub total: Option<u64>,
    /// The targets done, over the pages that are.
    pub completed: u64,
    /// The targets given up, over the pages that are done.
    pub failed: u64,
    /// Where to go on.
    pub cursor: BatchCursor,
    /// Set by a stop.
    pub stop: Option<StoredBatchStop>,
}

/// Everything about a job that never changes.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoredBatchRequest {
    /// The public `StartBatchOperationRequest`, encoded as protobuf. v1.32.0
    /// also keeps the request itself (`service/worker/batcher/workflow.go`,
    /// `BatchOperationInput`). It outlives any internal type, and the edge
    /// translates it again when a node takes the job up.
    pub start_request: Vec<u8>,
    /// Who started the job, as the edge resolved it.
    pub identity: String,
    /// Whom the start was admitted as, if callers are identified.
    pub principal: Option<EventPrincipal>,
}

/// A job to create, already claimed by the node that creates it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NewBatchOperation {
    /// The job.
    pub key: BatchOperationKey,
    /// The node that will work it.
    pub owner: String,
    /// What never changes.
    pub request: StoredBatchRequest,
    /// What does.
    pub record: BatchOperationRecord,
}

/// The answer to a create.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BatchOperationCreate {
    /// The job exists, at version 1 and epoch 1.
    Created(StoredBatchOperation),
    /// Another job, running or finished, has the ID.
    AlreadyExists,
}

/// A job as its row holds it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StoredBatchOperation {
    /// The job.
    pub key: BatchOperationKey,
    /// Rises by one with every change to the record.
    pub version: u64,
    /// Which node works it.
    pub lease: RecordLease,
    /// What changes about it.
    pub record: BatchOperationRecord,
    /// The store's time when the row was read or written. Compare the lease, and
    /// a finished job's age, with this and with no other clock.
    pub store_time: OffsetDateTime,
}

impl StoredBatchOperation {
    /// The job and its life.
    pub fn id(&self) -> BatchOperationId {
        BatchOperationId {
            key: self.key.clone(),
            incarnation: self.record.incarnation,
        }
    }

    /// The version a write that follows this read expects.
    pub fn version(&self) -> BatchOperationVersion {
        BatchOperationVersion {
            id: self.id(),
            version: self.version,
        }
    }

    pub(crate) fn matches(&self, expected: &BatchOperationVersion) -> bool {
        self.record.incarnation == expected.id.incarnation && self.version == expected.version
    }

    /// Claim the job for `owner`. A finished job has nothing to claim.
    pub(crate) fn claim(&mut self, incarnation: Uuid, owner: &str) -> bool {
        self.record.incarnation == incarnation
            && self.record.state == BatchOperationState::Running
            && self.lease.claim(owner, self.store_time).is_some()
    }

    pub(crate) fn renew(&mut self, incarnation: Uuid, claim: &LeaseClaim) -> bool {
        self.record.incarnation == incarnation && self.lease.renew(claim, self.store_time)
    }

    /// Replace the record under `claim`. A finished job has no lease.
    pub(crate) fn commit(
        &mut self,
        expected: &BatchOperationVersion,
        claim: &LeaseClaim,
        record: &BatchOperationRecord,
        lease: LeaseAfterWrite,
    ) -> bool {
        let allowed = self.matches(expected)
            && record.incarnation == expected.id.incarnation
            && self.lease.renew(claim, self.store_time);
        if allowed {
            self.version += 1;
            self.record = record.clone();
            if lease == LeaseAfterWrite::Release || record.state != BatchOperationState::Running {
                self.lease.release();
            }
        }
        allowed
    }

    /// Stop the job, whoever works it. The working node loses its lease in the
    /// same write, so nothing it commits later is accepted.
    pub(crate) fn stop(
        &mut self,
        expected: &BatchOperationVersion,
        stop: &StoredBatchStop,
        close_time: OffsetDateTime,
    ) -> bool {
        let allowed = self.matches(expected) && self.record.state == BatchOperationState::Running;
        if allowed {
            self.version += 1;
            self.record.state = BatchOperationState::Failed;
            self.record.close_time = Some(close_time);
            self.record.stop = Some(stop.clone());
            self.lease.release();
        }
        allowed
    }
}

/// The store has a job's request, but this release can't read it. A newer one may have
/// written it, or it is damaged. To load it again doesn't help, as it does after a failure of
/// the store, which is any other error.
#[derive(Clone, Copy, Debug, thiserror::Error)]
#[error("this release can't read the request of the batch operation")]
pub struct UnreadableBatchRequest;

/// One page of a scan over the jobs of every namespace.
///
/// A record can come from a newer release, or be damaged. A scan sets such a job aside,
/// because it looks for work: one job must not keep all those behind it from being found.
#[derive(Debug)]
pub struct BatchOperationPage<P = BatchOperationKey> {
    /// The jobs, in the order of the scan.
    pub jobs: Vec<StoredBatchOperation>,
    /// The jobs whose rows can't be read, and why.
    pub unreadable: Vec<(BatchOperationKey, anyhow::Error)>,
    /// What to go on after. `None` if this is the last page.
    pub next: Option<P>,
}

/// Where a scan of the running jobs that nobody holds goes on. The order of the fields is
/// that of the scan.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct UnheldPosition {
    pub(crate) free_since: OffsetDateTime,
    pub(crate) namespace_id: NamespaceId,
    pub(crate) job_key: String,
}

impl<P> BatchOperationPage<P> {
    pub(crate) fn new(
        rows: Vec<(BatchOperationKey, Result<StoredBatchOperation>)>,
        next: Option<P>,
    ) -> Self {
        let mut page = Self {
            jobs: Vec::new(),
            unreadable: Vec::new(),
            next,
        };
        for (key, row) in rows {
            match row {
                Ok(row) => page.jobs.push(row),
                Err(error) => page.unreadable.push((key, error)),
            }
        }
        page
    }
}

/// Where a scan goes on that asked for `limit` rows and got `rows`. Pass all that it got:
/// with one left out, a full page would look like the last.
pub(crate) fn behind<T, P>(rows: &[T], limit: usize, position: impl Fn(&T) -> P) -> Option<P> {
    rows.last().filter(|_| rows.len() == limit).map(position)
}

/// The store of batch operations.
///
/// A write that finds the row changed under it reads the row again and decides
/// again, a bounded number of times. [`RecordWrite::Conflict`] is therefore a
/// verdict on what the caller expected, and never a passing failure. An error
/// leaves open whether the write was made.
///
/// Nothing here waits for a lease, and no connection outlives one call.
#[async_trait]
pub trait BatchOperationRepository: std::fmt::Debug + Send + Sync + 'static {
    /// Store a new job and its request in one step, with the lease already
    /// `owner`'s, so that no other node takes it up first. If the answer to an
    /// earlier write of this same job was lost, that write is found and
    /// returned.
    async fn create_batch_operation(
        &self,
        batch: &NewBatchOperation,
    ) -> Result<BatchOperationCreate>;

    /// Read a job without its request.
    async fn load_batch_operation(
        &self,
        key: &BatchOperationKey,
    ) -> Result<Option<StoredBatchOperation>>;

    /// Read a job and its request in one step. Fails with [`UnreadableBatchRequest`] if the
    /// request is there but can't be read.
    async fn load_batch_request(
        &self,
        key: &BatchOperationKey,
    ) -> Result<Option<(StoredBatchOperation, StoredBatchRequest)>>;

    /// Read why a job was stopped. `None` if it is gone or was never stopped.
    async fn load_batch_stop(&self, key: &BatchOperationKey) -> Result<Option<BatchStop>>;

    /// Read up to `limit` jobs of a namespace after `after`. They have a fixed order,
    /// which says nothing about their IDs or times. Reads no request. A job that can't be
    /// read fails the call: its caller would take one that is left out for one that doesn't
    /// exist.
    async fn list_batch_operations(
        &self,
        namespace_id: NamespaceId,
        after: Option<&str>,
        limit: usize,
    ) -> Result<Vec<StoredBatchOperation>>;

    /// Read up to `limit` jobs of any namespace after `after`, one namespace after the
    /// other and each in the order of [`Self::list_batch_operations`]. Reads no request.
    async fn scan_batch_operations(
        &self,
        after: Option<&BatchOperationKey>,
        limit: usize,
    ) -> Result<BatchOperationPage>;

    /// Read up to `limit` running jobs of any namespace whose lease has lapsed or was
    /// released, after `after`, those that have been free the longest first. Reads no
    /// request, and no job that is held or finished, so its cost doesn't grow with how many
    /// of those there are.
    async fn scan_unheld_batch_operations(
        &self,
        after: Option<&UnheldPosition>,
        limit: usize,
    ) -> Result<BatchOperationPage<UnheldPosition>>;

    /// Take a running job's lease if it is free, has lapsed or is `owner`'s.
    async fn claim_batch_operation(
        &self,
        id: &BatchOperationId,
        owner: &str,
    ) -> Result<RecordWrite<StoredBatchOperation>>;

    /// Extend a lease that `claim` still holds. `Conflict` means that it doesn't.
    async fn renew_batch_operation(
        &self,
        id: &BatchOperationId,
        claim: &LeaseClaim,
    ) -> Result<RecordWrite<StoredBatchOperation>>;

    /// Replace the record while `claim` holds the lease. A record that is no
    /// longer running gives the lease up whatever `lease` says.
    async fn commit_batch_operation(
        &self,
        expected: &BatchOperationVersion,
        claim: &LeaseClaim,
        record: &BatchOperationRecord,
        lease: LeaseAfterWrite,
    ) -> Result<RecordWrite<StoredBatchOperation>>;

    /// Fail a running job at a caller's request, whichever node works it.
    async fn stop_batch_operation(
        &self,
        expected: &BatchOperationVersion,
        stop: &BatchStop,
        close_time: OffsetDateTime,
    ) -> Result<RecordWrite<StoredBatchOperation>>;

    /// Remove a job and every part of it in one step.
    async fn delete_batch_operation(
        &self,
        expected: &BatchOperationVersion,
    ) -> Result<RecordWrite<()>>;

    /// Remove up to `limit` jobs of a namespace, running or finished, each in one
    /// step. One whose record can't be read goes too. Returns how many; fewer than `limit`
    /// means that none is left.
    async fn delete_namespace_batch_operations(
        &self,
        namespace_id: NamespaceId,
        limit: usize,
    ) -> Result<usize>;
}

/// Which of a job's values a part belongs to, as the `value_kind` column of
/// `tokeira_batch_operation_part` stores it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) enum BatchPart {
    /// The request after its first part, which is in the row. Numbered from 1.
    Request,
    /// The whole of a long stop reason and identity. Numbered from 1.
    Stop,
}

impl BatchPart {
    #[cfg(any(feature = "dsql", test))]
    pub(crate) const fn to_db(self) -> i16 {
        match self {
            Self::Request => 1,
            Self::Stop => 2,
        }
    }
}

/// The columns of a job's row that change.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct BatchOperationColumns {
    pub(crate) version: i64,
    pub(crate) state: String,
    pub(crate) lease_owner: Option<String>,
    pub(crate) lease_epoch: i64,
    /// When any node may take the job, by which a scan finds it. If nobody holds a running
    /// job, this is the time of the write that released it. A finished one has none.
    pub(crate) lease_expires_at: Option<OffsetDateTime>,
    pub(crate) record_data: Vec<u8>,
}

impl BatchOperationColumns {
    pub(crate) fn encode(row: &StoredBatchOperation) -> Result<Self> {
        let holder = row.lease.holder.as_ref();
        let running = row.record.state == BatchOperationState::Running;
        Ok(Self {
            version: i64::try_from(row.version)?,
            state: row.record.state.to_db().to_owned(),
            lease_owner: holder.map(|holder| holder.owner.clone()),
            lease_epoch: i64::try_from(row.lease.epoch)?,
            lease_expires_at: holder
                .map(|holder| holder.expires_at)
                .or_else(|| running.then_some(row.store_time)),
            record_data: encode_document(RECORD_VERSION, &row.record)?,
        })
    }

    /// Whether any node may take the job at `now`. It can be told of a job whose record
    /// can't be read.
    pub(crate) fn is_unheld(&self, now: OffsetDateTime) -> bool {
        self.state == BatchOperationState::Running.to_db()
            && self.lease_expires_at.is_some_and(|free| free <= now)
    }

    pub(crate) fn decode(
        self,
        key: BatchOperationKey,
        store_time: OffsetDateTime,
    ) -> Result<StoredBatchOperation> {
        let name = format!("batch operation {:?}", key.job_id);
        let record: BatchOperationRecord =
            decode_document(RECORD_VERSION, &self.record_data).with_context(|| name.clone())?;
        ensure!(
            record.state.to_db() == self.state,
            "{name} is {:?} in its record and {:?} in its row",
            record.state.to_db(),
            self.state
        );
        let running = record.state == BatchOperationState::Running;
        let holder = match (self.lease_owner, self.lease_expires_at) {
            (Some(owner), Some(expires_at)) => Some(LeaseHolder { owner, expires_at }),
            // Without the time, no node would ever find a running one.
            (None, free_since) if free_since.is_some() == running => None,
            _ => bail!("{name} has half a lease"),
        };
        Ok(StoredBatchOperation {
            key,
            version: u64::try_from(self.version)?,
            lease: RecordLease {
                holder,
                epoch: u64::try_from(self.lease_epoch)?,
            },
            record,
            store_time,
        })
    }
}

/// The row a create writes, at `store_time`.
pub(crate) fn new_row(
    batch: &NewBatchOperation,
    store_time: OffsetDateTime,
) -> StoredBatchOperation {
    let mut lease = RecordLease::default();
    lease
        .claim(&batch.owner, store_time)
        .expect("a lease nobody has held is free");
    StoredBatchOperation {
        key: batch.key.clone(),
        version: 1,
        lease,
        record: batch.record.clone(),
        store_time,
    }
}

pub(crate) fn encode_request(request: &StoredBatchRequest) -> Result<Vec<u8>> {
    encode_document(REQUEST_VERSION, request)
}

fn decode_request(bytes: &[u8]) -> Result<StoredBatchRequest> {
    decode_document(REQUEST_VERSION, bytes)
}

/// Put the request of `key` back together from what its row and its parts hold.
pub(crate) fn join_request(
    key: &BatchOperationKey,
    first: Vec<u8>,
    count: Option<i32>,
    rest: Vec<(i32, Vec<u8>)>,
) -> Result<StoredBatchRequest> {
    let name = || format!("the request of batch operation {:?}", key.job_id);
    let read = || decode_request(&join(name, first, count, rest)?);
    read().context(UnreadableBatchRequest)
}

/// How a stop is stored: what the record holds, and the bytes to cut into parts,
/// which are empty when the record holds it all.
pub(crate) fn store_stop(stop: &BatchStop) -> Result<(StoredBatchStop, Vec<u8>)> {
    if stop.reason.len() + stop.identity.len() <= INLINE_STOP_BYTES {
        return Ok((StoredBatchStop::Inline(stop.clone()), Vec::new()));
    }
    let bytes = postcard::to_allocvec(stop)?;
    let parts = u32::try_from(bytes.len().div_ceil(PART_BYTES))?;
    Ok((StoredBatchStop::InParts(parts), bytes))
}

/// Put a stop back together from its parts in order.
pub(crate) fn join_stop(count: u32, parts: &[(i32, Vec<u8>)]) -> Result<BatchStop> {
    let name = || "a batch operation's stop reason".to_owned();
    decode_exact(&join_parts(name, count, parts)?)
        .context("a batch operation's stop reason is not readable")
}

#[cfg(test)]
mod tests;
