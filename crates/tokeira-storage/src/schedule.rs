//! Durable schedules: one row each, driven by one node at a time.
//!
//! - **Three documents** have different writers. The node that drives the schedule writes
//!   the record, any node writes the inbox, and a list reads only the listing. Their large
//!   values are stored once each, beside the row.
//! - **The lease** ([`crate::record_lease`]) says which node drives it.
//! - **The wake time** says when some node must look at it. A claim moves it to the end of
//!   the lease, so a schedule whose node dies comes due by itself. A request moves it to
//!   now, which is how the driving node learns of the request.
//!
//! Every write names what it expects to find: the schedule's key, which is new for each
//! create, and the version it read, or the lease it holds, or both. The rules are plain
//! functions from a row to a decision, and both backends apply that decision in the
//! transaction that read the row.
//!
//! A deleted schedule leaves a **marker** for [`DELETED_SCHEDULE_KEPT`]: its row with the
//! requests it accepted and nothing else. v1.32.0 compares a repeated request with those
//! of a closed scheduler workflow too (`service/history/api/signalworkflow/api.go:45-56`,
//! `service/history/api/startworkflow/api.go:338-359 @ v1.32.0`).
//!
//! The in-memory store's snapshots leave schedules out: a restored development store has
//! none.

use std::collections::BTreeSet;

use anyhow::{Context, Result, bail};
use async_trait::async_trait;
use sha2::{Digest, Sha256};
use time::{Duration, OffsetDateTime};
use tokeira_types::NamespaceId;
use uuid::Uuid;

use crate::{
    codec::{decode_document, encode_document},
    record_lease::{LeaseClaim, LeaseHolder, RecordLease, RecordWrite},
};

mod record;
mod values;

pub use record::*;
pub use values::{INLINE_VALUE_BYTES, LargeValue};
pub(crate) use values::{StoredValue, ValueChanges, ValueParts, fill_values};

/// How long the requests of a deleted schedule are still recognized. A client repeats a
/// request within seconds.
pub const DELETED_SCHEDULE_KEPT: Duration = Duration::minutes(10);

/// How many buckets the wake times are spread over. Stored rows depend on it, so it can
/// never change, and it has nothing to do with the number of shards.
pub const SCHEDULE_WAKE_BUCKETS: i16 = 16;

/// The most due schedules that one look finds in a bucket.
pub const SCHEDULE_DUE_PER_BUCKET: usize = 16;

/// The most schedules that one read of a list returns.
pub const SCHEDULE_LIST_LIMIT: usize = 50;

/// The first byte of each document. A new layout takes a new number.
const RECORD_LAYOUT: u8 = 1;
const INBOX_LAYOUT: u8 = 1;
const LISTING_LAYOUT: u8 = 1;

/// Names a schedule. The caller chose the schedule ID.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ScheduleName {
    /// Its namespace.
    pub namespace_id: NamespaceId,
    /// The ID the caller gave it.
    pub schedule_id: String,
}

/// Names one version of one life of a schedule.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct ScheduleVersion {
    /// The schedule.
    pub name: ScheduleName,
    /// Drawn when it was created.
    pub key: Uuid,
    /// Rises by one with every change to its documents. Claims and renewals leave it
    /// alone, so that they never make a request start again.
    pub version: u64,
}

/// What a schedule's row holds beside its documents.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScheduleHead {
    /// Drawn when the schedule was created.
    pub key: Uuid,
    /// Rises by one with every change to the documents.
    pub version: u64,
    /// The public token, as it will be once every accepted change is applied.
    pub conflict_token: i64,
    /// When some node must look at the schedule. `None` means never.
    pub wake_at: Option<OffsetDateTime>,
    /// Which node drives it.
    pub lease: RecordLease,
    /// The store's time when the row was read or written. Compare the lease and the
    /// schedule's times with this and with no other clock.
    pub store_time: OffsetDateTime,
}

/// A schedule as it is stored.
///
/// To change it, change the documents and the token and pass it back. The head says which
/// version the change is for.
#[derive(Clone, Debug, PartialEq)]
pub struct StoredSchedule {
    /// The schedule.
    pub name: ScheduleName,
    /// Its row.
    pub head: ScheduleHead,
    /// What a restart must keep.
    pub record: ScheduleRecord,
    /// What it has accepted and not applied.
    pub inbox: ScheduleInbox,
    /// What a list shows.
    pub listing: ScheduleListing,
}

impl StoredSchedule {
    /// The version that a write after this read expects.
    pub fn version(&self) -> ScheduleVersion {
        ScheduleVersion {
            name: self.name.clone(),
            key: self.head.key,
            version: self.head.version,
        }
    }
}

/// A schedule to create.
#[derive(Clone, Debug, PartialEq)]
pub struct NewSchedule {
    /// The schedule.
    pub name: ScheduleName,
    /// Drawn for this create, and the same when it is sent again.
    pub key: Uuid,
    /// Its first token.
    pub conflict_token: i64,
    /// Its record.
    pub record: ScheduleRecord,
    /// The create's own request ID, and its initial patch.
    pub inbox: ScheduleInbox,
    /// What a list shows of it.
    pub listing: ScheduleListing,
}

/// The answer to a create.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ScheduleCreate {
    /// The schedule exists, by this create or by an earlier write of the same one.
    Created {
        /// Its row.
        head: ScheduleHead,
        /// The lease, if the caller asked for it and has it. A repeat may find that another
        /// node has it.
        claim: Option<LeaseClaim>,
    },
    /// Another schedule has the ID, or this very create made one that has been deleted
    /// since.
    Exists {
        /// The requests it accepted. They tell a repeat from a second create.
        requests: AcceptedRequests,
        /// Its token.
        conflict_token: i64,
    },
}

/// The answer to a load.
#[derive(Clone, Debug, PartialEq)]
pub enum ScheduleLoad {
    /// The schedule.
    Found(Box<StoredSchedule>),
    /// It has been deleted, and these are the requests it accepted. To every other
    /// request it doesn't exist.
    Deleted(AcceptedRequests),
    /// There is none.
    NotFound,
}

/// An accepted request.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AcceptedChange {
    /// The row after it.
    pub head: ScheduleHead,
    /// The lease, if it was free and the caller asked for it.
    pub claim: Option<LeaseClaim>,
}

/// What a commit does with the lease.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ScheduleHandover {
    /// Extend it, as a renewal does. The schedule comes due when it ends.
    Keep,
    /// Give it up. The schedule comes due at `wake_at`, or never.
    Release {
        /// When some node must look at it next.
        wake_at: Option<OffsetDateTime>,
    },
}

/// A schedule as a list reads it.
#[derive(Clone, Debug, PartialEq)]
pub struct ListedSchedule {
    /// The schedule ID.
    pub schedule_id: String,
    /// What the list shows.
    pub listing: ScheduleListing,
}

/// The store of schedules.
///
/// A write that finds the row changed under it reads the row again and decides again, a
/// bounded number of times. [`RecordWrite::Conflict`] is therefore a verdict on what the
/// caller expected, and never a passing failure. An error leaves open whether the write
/// was made. To every method except a load and a create, a deleted schedule is not there.
///
/// Nothing here waits for a lease, and no connection outlives one call.
#[async_trait]
pub trait ScheduleRepository: std::fmt::Debug + Send + Sync + 'static {
    /// Store a new schedule in one step, leased to `owner` if one is named. If the answer
    /// to an earlier write of this same create was lost, that write is found and returned.
    /// The lease is then claimed as [`Self::claim_schedule`] claims it, unless another node
    /// holds it.
    async fn create_schedule(
        &self,
        schedule: &NewSchedule,
        owner: Option<&str>,
    ) -> Result<ScheduleCreate>;

    /// Read a schedule and its large values in one step.
    async fn load_schedule(&self, name: &ScheduleName) -> Result<ScheduleLoad>;

    /// Store the inbox, the listing and the token of `schedule`, and make it due. The
    /// record is not written: it is the leaseholder's. The large values that neither it nor
    /// the new documents name are removed. If `owner` is named and nobody holds the lease,
    /// not even `owner`, take it in the same write.
    async fn accept_schedule_change(
        &self,
        schedule: &StoredSchedule,
        owner: Option<&str>,
    ) -> Result<RecordWrite<AcceptedChange>>;

    /// Find schedules that are due and that no other node than `owner` holds: at most
    /// [`SCHEDULE_DUE_PER_BUCKET`] of each bucket, the longest due first. The buckets
    /// begin at one that depends on `owner`, so that nodes which look at the same moment
    /// don't all reach for the same rows.
    ///
    /// `left_out` has the keys of schedules that stay due although `owner` needs no look to
    /// find them. Enough of them would take every place in their bucket and hide the rest.
    /// There are two kinds:
    ///
    /// - Those that `owner` can't read. No document is read here, so they fail no look, but
    ///   they can't be claimed either.
    /// - Those that `owner` drives and that a request has made due. They stay due until
    ///   `owner` commits, which may be after a start that takes long.
    async fn due_schedules(&self, owner: &str, left_out: &[Uuid]) -> Result<Vec<ScheduleVersion>>;

    /// Take the lease if it is free, has lapsed or is `owner`'s, and read the schedule. A
    /// schedule that can't be read is not claimed. What is left of a deleted one is
    /// removed if its time has come.
    async fn claim_schedule(
        &self,
        name: &ScheduleName,
        owner: &str,
    ) -> Result<RecordWrite<StoredSchedule>>;

    /// Extend a lease that `claim` still holds. `Conflict` means that it doesn't.
    async fn renew_schedule(
        &self,
        name: &ScheduleName,
        key: Uuid,
        claim: &LeaseClaim,
    ) -> Result<RecordWrite<ScheduleHead>>;

    /// Store all of `schedule` while `claim` holds the lease.
    async fn commit_schedule(
        &self,
        schedule: &StoredSchedule,
        claim: &LeaseClaim,
        handover: ScheduleHandover,
    ) -> Result<RecordWrite<ScheduleHead>>;

    /// Delete a schedule, whichever node drives it, and keep the requests it accepted. If
    /// a version is named, delete only that one. A schedule that can't be read is deleted
    /// too, and then its requests are forgotten if they are what can't be read.
    async fn delete_schedule(
        &self,
        name: &ScheduleName,
        expected: Option<&ScheduleVersion>,
    ) -> Result<RecordWrite<()>>;

    /// Remove up to `limit` schedules of a namespace, each in one step, and keep nothing.
    /// Returns how many; fewer than `limit` means that none is left.
    async fn delete_namespace_schedules(
        &self,
        namespace_id: NamespaceId,
        limit: usize,
    ) -> Result<usize>;

    /// Read up to `limit` schedules of a namespace, and never more than
    /// [`SCHEDULE_LIST_LIMIT`], in the order of their IDs, after `after`. Values outside
    /// the rows are left out. A listing that can't be read fails the call: its caller
    /// would take one that is left out for one that doesn't exist.
    async fn list_schedules(
        &self,
        namespace_id: NamespaceId,
        after: Option<&str>,
        limit: usize,
    ) -> Result<Vec<ListedSchedule>>;

    /// Read the listings of these schedules with all their values, in one step. One that
    /// is gone is left out.
    async fn load_listed_schedules(
        &self,
        namespace_id: NamespaceId,
        schedule_ids: &[String],
    ) -> Result<Vec<ListedSchedule>>;
}

/// The bucket of a schedule's wake time. Stored rows depend on it.
pub(crate) fn wake_bucket(name: &ScheduleName) -> i16 {
    bucket(&[name.namespace_id.0.as_bytes(), name.schedule_id.as_bytes()])
}

/// A due schedule as a backend finds it.
pub(crate) struct DueSchedule {
    pub(crate) bucket: i16,
    pub(crate) wake_at: OffsetDateTime,
    pub(crate) version: ScheduleVersion,
}

/// Put due schedules in the order `owner` looks at them.
pub(crate) fn order_due(owner: &str, mut due: Vec<DueSchedule>) -> Vec<ScheduleVersion> {
    let first = bucket(&[owner.as_bytes()]);
    due.sort_by_key(|due| {
        let turn = (due.bucket - first).rem_euclid(SCHEDULE_WAKE_BUCKETS);
        (turn, due.wake_at)
    });
    due.into_iter().map(|due| due.version).collect()
}

fn bucket(parts: &[&[u8]]) -> i16 {
    let mut hash = Sha256::new();
    for part in parts {
        hash.update(part);
    }
    i16::from(hash.finalize()[0]) % SCHEDULE_WAKE_BUCKETS
}

/// A schedule's row without its documents, as its columns have it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ScheduleColumns {
    pub(crate) schedule_key: Uuid,
    pub(crate) version: i64,
    pub(crate) conflict_token: i64,
    pub(crate) wake_at: Option<OffsetDateTime>,
    pub(crate) lease_owner: Option<String>,
    pub(crate) lease_expires_at: Option<OffsetDateTime>,
    pub(crate) lease_epoch: i64,
}

impl ScheduleColumns {
    pub(crate) fn encode(head: &ScheduleHead) -> Result<Self> {
        let holder = head.lease.holder.as_ref();
        Ok(Self {
            schedule_key: head.key,
            version: i64::try_from(head.version)?,
            conflict_token: head.conflict_token,
            wake_at: head.wake_at,
            lease_owner: holder.map(|holder| holder.owner.clone()),
            lease_expires_at: holder.map(|holder| holder.expires_at),
            lease_epoch: i64::try_from(head.lease.epoch)?,
        })
    }

    pub(crate) fn decode(self, store_time: OffsetDateTime) -> Result<ScheduleHead> {
        let holder = match (self.lease_owner, self.lease_expires_at) {
            (Some(owner), Some(expires_at)) => Some(LeaseHolder { owner, expires_at }),
            (None, None) => None,
            _ => bail!("a schedule has half a lease"),
        };
        Ok(ScheduleHead {
            key: self.schedule_key,
            version: u64::try_from(self.version)?,
            conflict_token: self.conflict_token,
            wake_at: self.wake_at,
            lease: RecordLease {
                holder,
                epoch: u64::try_from(self.lease_epoch)?,
            },
            store_time,
        })
    }
}

/// The documents of a row. A marker's record and listing are empty.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct ScheduleDocuments {
    pub(crate) record: Vec<u8>,
    pub(crate) inbox: Vec<u8>,
    pub(crate) listing: Vec<u8>,
}

/// How much of a row a decision needs. A renewal is made every ten seconds and reads no
/// document.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RowRead {
    Head,
    Documents,
    Values,
}

/// A row as a backend read it.
#[derive(Clone, Debug)]
pub(crate) struct ScheduleRow {
    pub(crate) head: ScheduleHead,
    /// Whether it is what is left of a deleted schedule.
    pub(crate) deleted: bool,
    /// Empty if only the head was read.
    pub(crate) documents: ScheduleDocuments,
    /// Empty unless the values were read.
    pub(crate) values: ValueParts,
}

/// What a write does to the values stored beside the row.
enum ValueWrite<'a> {
    /// Nothing.
    Leave,
    /// Store those of `named` that are missing, and remove all others except `kept`. Every
    /// write that adds a value does this, so a schedule never has more of them than its
    /// documents can name, and removing them all fits one transaction.
    Replace {
        named: Vec<&'a dyn StoredValue>,
        /// Those that a document names which this write leaves as it is.
        kept: BTreeSet<Uuid>,
    },
}

impl<'a> ValueWrite<'a> {
    /// For a write of every document. `named` is all that they name.
    fn only(named: Vec<&'a dyn StoredValue>) -> Self {
        Self::Replace {
            named,
            kept: BTreeSet::new(),
        }
    }
}

/// A write of a row, and of the values its documents name.
pub(crate) struct RowWrite<'a> {
    pub(crate) head: ScheduleHead,
    /// `None` for a document that stays as it is.
    pub(crate) record: Option<Vec<u8>>,
    pub(crate) inbox: Option<Vec<u8>>,
    pub(crate) listing: Option<Vec<u8>>,
    values: ValueWrite<'a>,
}

impl RowWrite<'_> {
    fn head(head: ScheduleHead) -> Self {
        Self {
            head,
            record: None,
            inbox: None,
            listing: None,
            values: ValueWrite::Leave,
        }
    }

    /// Whether the write needs to know which values are stored.
    pub(crate) fn changes_values(&self) -> bool {
        !matches!(self.values, ValueWrite::Leave)
    }

    /// The values to add and to remove, when `stored` are there now.
    pub(crate) fn value_changes(&self, stored: &BTreeSet<Uuid>) -> Result<ValueChanges> {
        let ValueWrite::Replace { named, kept } = &self.values else {
            return Ok(ValueChanges::default());
        };
        let mut changes = ValueChanges::between(stored, named.iter().copied())?;
        changes.removed.retain(|id| !kept.contains(id));
        Ok(changes)
    }
}

/// What to do about a row, and what to answer once it is done.
pub(crate) enum Decision<'a, T> {
    /// Leave the row as it is.
    Leave(T),
    /// Write it, or insert it if there is none.
    Write(Box<RowWrite<'a>>, T),
    /// Remove it and its values.
    Remove(T),
}

impl<'a, T> Decision<'a, T> {
    fn write(write: RowWrite<'a>, answer: T) -> Self {
        Self::Write(Box::new(write), answer)
    }
}

impl ScheduleRow {
    /// Whether nothing is left of a deleted schedule, though its row is still there.
    fn forgotten(&self) -> bool {
        self.deleted
            && self
                .head
                .wake_at
                .is_none_or(|until| until <= self.head.store_time)
    }

    fn requests(&self) -> Result<AcceptedRequests> {
        let inbox: ScheduleInbox = decode_document(INBOX_LAYOUT, &self.documents.inbox)?;
        Ok(inbox.requests)
    }

    /// The values that the stored record names.
    fn record_values(&self) -> Result<BTreeSet<Uuid>> {
        let record: ScheduleRecord = decode_document(RECORD_LAYOUT, &self.documents.record)?;
        let values = record.values();
        Ok(values
            .filter_map(|value| Some(value.outside()?.id))
            .collect())
    }

    fn decode(self, name: &ScheduleName) -> Result<StoredSchedule> {
        let documents = &self.documents;
        let mut record: ScheduleRecord = decode_document(RECORD_LAYOUT, &documents.record)?;
        let mut inbox: ScheduleInbox = decode_document(INBOX_LAYOUT, &documents.inbox)?;
        let mut listing = decode_listing(&documents.listing)?;
        fill_values(record.values_mut(), &self.values)?;
        fill_values(inbox.values_mut(), &self.values)?;
        fill_values(listing.values_mut(), &self.values)?;
        Ok(StoredSchedule {
            name: name.clone(),
            head: self.head,
            record,
            inbox,
            listing,
        })
    }
}

/// Decode what a list reads. Values outside it are not at hand yet.
pub(crate) fn decode_listing(bytes: &[u8]) -> Result<ScheduleListing> {
    decode_document(LISTING_LAYOUT, bytes)
}

fn encode_inbox(inbox: &ScheduleInbox) -> Result<Vec<u8>> {
    encode_document(INBOX_LAYOUT, inbox)
}

/// Create a schedule where `row` is, if anything is there.
pub(crate) fn decide_create<'a>(
    new: &'a NewSchedule,
    owner: Option<&str>,
    row: Option<&ScheduleRow>,
    store_time: OffsetDateTime,
) -> Result<Decision<'a, ScheduleCreate>> {
    if let Some(row) = row.filter(|row| !row.forgotten()) {
        let same = row.head.key == new.key;
        if same && !row.deleted {
            return Ok(decide_repeated_create(owner, row));
        }
        let requests = row.requests()?;
        // Somebody deleted what this very request had created, and a repeat doesn't bring
        // it back. Any other create takes the marker's place.
        if !row.deleted || same || requests.created(new.inbox.requests.create_id()) {
            return Ok(Decision::Leave(ScheduleCreate::Exists {
                requests,
                conflict_token: row.head.conflict_token,
            }));
        }
    }
    let mut lease = RecordLease::default();
    let claim = owner.and_then(|owner| lease.claim(owner, store_time));
    let head = ScheduleHead {
        key: new.key,
        version: 1,
        conflict_token: new.conflict_token,
        wake_at: Some(lease_end(&lease).unwrap_or(store_time)),
        lease,
        store_time,
    };
    let write = RowWrite {
        head: head.clone(),
        record: Some(encode_document(RECORD_LAYOUT, &new.record)?),
        inbox: Some(encode_inbox(&new.inbox)?),
        listing: Some(encode_document(LISTING_LAYOUT, &new.listing)?),
        values: ValueWrite::only(all_values(&new.record, &new.inbox, &new.listing)),
    };
    let answer = ScheduleCreate::Created { head, claim };
    Ok(Decision::write(write, answer))
}

/// Answer a create that is stored already. Since then another node may have claimed the
/// schedule, or the lease may have lapsed, so what the first write did with it says nothing.
fn decide_repeated_create(
    owner: Option<&str>,
    row: &ScheduleRow,
) -> Decision<'static, ScheduleCreate> {
    let mut head = row.head.clone();
    let claim = owner.and_then(|owner| head.lease.claim(owner, head.store_time));
    if claim.is_none() {
        return Decision::Leave(ScheduleCreate::Created { head, claim });
    }
    head.wake_at = lease_end(&head.lease);
    let write = RowWrite::head(head.clone());
    Decision::write(write, ScheduleCreate::Created { head, claim })
}

/// Answer a load.
pub(crate) fn read_schedule(name: &ScheduleName, row: Option<ScheduleRow>) -> Result<ScheduleLoad> {
    let Some(row) = row.filter(|row| !row.forgotten()) else {
        return Ok(ScheduleLoad::NotFound);
    };
    let context = || format!("schedule {:?}", name.schedule_id);
    if row.deleted {
        return Ok(ScheduleLoad::Deleted(row.requests().with_context(context)?));
    }
    let schedule = row.decode(name).with_context(context)?;
    Ok(ScheduleLoad::Found(Box::new(schedule)))
}

/// Accept a request on the version that `schedule` was read at. The row must have been read
/// with its documents.
pub(crate) fn decide_accept<'a>(
    schedule: &'a StoredSchedule,
    owner: Option<&str>,
    row: Option<&ScheduleRow>,
) -> Result<Decision<'a, RecordWrite<AcceptedChange>>> {
    let Some(row) = present(row) else {
        return Ok(Decision::Leave(RecordWrite::NotFound));
    };
    let mut head = row.head.clone();
    if !head.is_at(schedule.head.key, schedule.head.version) {
        return Ok(Decision::Leave(RecordWrite::Conflict));
    }
    head.version += 1;
    head.conflict_token = schedule.head.conflict_token;
    let now = head.store_time;
    let claim = owner
        .filter(|_| !head.lease.is_held(now))
        .and_then(|owner| head.lease.claim(owner, now));
    // With the lease the caller goes on by itself. Without it, some node must look.
    let taken = claim.as_ref().and_then(|_| lease_end(&head.lease));
    head.wake_at = Some(taken.unwrap_or(now));
    let write = RowWrite {
        head: head.clone(),
        record: None,
        inbox: Some(encode_inbox(&schedule.inbox)?),
        listing: Some(encode_document(LISTING_LAYOUT, &schedule.listing)?),
        // An update that replaces another one leaves the values of that one unnamed. They
        // can't wait for the next commit: with nobody to drive the schedule none comes, and
        // in the end there would be more of them than one transaction can remove.
        //
        // The record isn't written here. What it names is read from the row and not from
        // `schedule`, because a caller that changed its own copy by mistake would otherwise
        // lose the input of every later run.
        values: ValueWrite::Replace {
            named: (schedule.inbox.values())
                .chain(schedule.listing.values())
                .collect(),
            kept: row.record_values()?,
        },
    };
    let answer = RecordWrite::Applied(AcceptedChange { head, claim });
    Ok(Decision::write(write, answer))
}

/// Claim a schedule. The row must have been read with its values.
pub(crate) fn decide_claim(
    name: &ScheduleName,
    owner: &str,
    row: Option<ScheduleRow>,
) -> Result<Decision<'static, RecordWrite<StoredSchedule>>> {
    let Some(mut row) = row else {
        return Ok(Decision::Leave(RecordWrite::NotFound));
    };
    if row.deleted {
        let answer = RecordWrite::NotFound;
        return Ok(if row.forgotten() {
            Decision::Remove(answer)
        } else {
            Decision::Leave(answer)
        });
    }
    let head = &mut row.head;
    if head.lease.claim(owner, head.store_time).is_none() {
        return Ok(Decision::Leave(RecordWrite::Conflict));
    }
    head.wake_at = lease_end(&head.lease);
    let context = || format!("schedule {:?}", name.schedule_id);
    // Decoded before the claim is written, so that a schedule this release can't read stays
    // free for a node that can.
    let schedule = row.decode(name).with_context(context)?;
    let write = RowWrite::head(schedule.head.clone());
    Ok(Decision::write(write, RecordWrite::Applied(schedule)))
}

/// Renew a lease.
pub(crate) fn decide_renew(
    key: Uuid,
    claim: &LeaseClaim,
    row: Option<&ScheduleRow>,
) -> Decision<'static, RecordWrite<ScheduleHead>> {
    let Some(row) = present(row) else {
        return Decision::Leave(RecordWrite::NotFound);
    };
    let mut head = row.head.clone();
    let before = lease_end(&head.lease);
    if head.key != key || !head.lease.renew(claim, head.store_time) {
        return Decision::Leave(RecordWrite::Conflict);
    }
    // A request has made the schedule due since the claim. If the renewal moved that time
    // too, the driving node would never find it.
    if head.wake_at == before {
        head.wake_at = lease_end(&head.lease);
    }
    Decision::write(RowWrite::head(head.clone()), RecordWrite::Applied(head))
}

/// Store everything under a lease.
pub(crate) fn decide_commit<'a>(
    schedule: &'a StoredSchedule,
    claim: &LeaseClaim,
    handover: ScheduleHandover,
    row: Option<&ScheduleRow>,
) -> Result<Decision<'a, RecordWrite<ScheduleHead>>> {
    let Some(row) = present(row) else {
        return Ok(Decision::Leave(RecordWrite::NotFound));
    };
    let mut head = row.head.clone();
    let expected = head.is_at(schedule.head.key, schedule.head.version);
    if !expected || !head.lease.renew(claim, head.store_time) {
        return Ok(Decision::Leave(RecordWrite::Conflict));
    }
    head.version += 1;
    head.conflict_token = schedule.head.conflict_token;
    head.wake_at = match handover {
        ScheduleHandover::Keep => lease_end(&head.lease),
        ScheduleHandover::Release { wake_at } => {
            head.lease.release();
            // Nobody would look for a change that is left behind.
            let left = !schedule.inbox.is_empty(&schedule.record.applied);
            if left { Some(head.store_time) } else { wake_at }
        }
    };
    let write = RowWrite {
        head: head.clone(),
        record: Some(encode_document(RECORD_LAYOUT, &schedule.record)?),
        inbox: Some(encode_inbox(&schedule.inbox)?),
        listing: Some(encode_document(LISTING_LAYOUT, &schedule.listing)?),
        values: ValueWrite::only(all_values(
            &schedule.record,
            &schedule.inbox,
            &schedule.listing,
        )),
    };
    Ok(Decision::write(write, RecordWrite::Applied(head)))
}

/// Turn a schedule's row into a marker. The row must have been read with its documents.
pub(crate) fn decide_delete(
    name: &ScheduleName,
    expected: Option<&ScheduleVersion>,
    row: Option<&ScheduleRow>,
) -> Result<Decision<'static, RecordWrite<()>>> {
    let Some(row) = present(row) else {
        return Ok(Decision::Leave(RecordWrite::NotFound));
    };
    let mut head = row.head.clone();
    if expected.is_some_and(|expected| !head.is_at(expected.key, expected.version)) {
        return Ok(Decision::Leave(RecordWrite::Conflict));
    }
    head.version += 1;
    head.lease.release();
    head.wake_at = Some(head.store_time + DELETED_SCHEDULE_KEPT);
    // Whoever deletes a schedule that can't be read wants to be rid of it, so that may not
    // fail for the same reason. Only a repeat of one of its requests is then a new request.
    let requests = row.requests().unwrap_or_else(|error| {
        tracing::warn!(
            %error,
            namespace_id = %name.namespace_id.0,
            schedule_id = %name.schedule_id,
            "the requests that a deleted schedule had accepted can't be read and are forgotten"
        );
        AcceptedRequests::default()
    });
    let inbox = ScheduleInbox::with_requests(requests);
    let write = RowWrite {
        head,
        record: Some(Vec::new()),
        inbox: Some(encode_inbox(&inbox)?),
        listing: Some(Vec::new()),
        values: ValueWrite::only(Vec::new()),
    };
    Ok(Decision::write(write, RecordWrite::Applied(())))
}

impl ScheduleHead {
    fn is_at(&self, key: Uuid, version: u64) -> bool {
        self.key == key && self.version == version
    }
}

fn present(row: Option<&ScheduleRow>) -> Option<&ScheduleRow> {
    row.filter(|row| !row.deleted)
}

fn lease_end(lease: &RecordLease) -> Option<OffsetDateTime> {
    lease.holder.as_ref().map(|holder| holder.expires_at)
}

fn all_values<'a>(
    record: &'a ScheduleRecord,
    inbox: &'a ScheduleInbox,
    listing: &'a ScheduleListing,
) -> Vec<&'a dyn StoredValue> {
    let values = record.values().chain(inbox.values());
    values.chain(listing.values()).collect()
}

#[cfg(test)]
mod tests;
