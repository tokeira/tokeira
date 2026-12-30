//! Schedules under the store's shared lock.
//!
//! Rows and values are kept encoded and cut exactly as DSQL keeps them, and the rules are
//! the ones DSQL applies, so only the statements differ between the backends.

use std::{
    collections::BTreeSet,
    ops::{Bound, RangeInclusive},
};

use anyhow::Result;
use async_trait::async_trait;
use time::OffsetDateTime;
use tokeira_types::NamespaceId;
use uuid::Uuid;

use super::StoreState;
use crate::{
    InMemoryStore,
    api::look_ahead,
    record_lease::{LeaseClaim, RecordWrite},
    schedule::{
        AcceptedChange, Decision, DueSchedule, DueSchedules, FoundSchedule, ListedSchedule,
        NewSchedule, RowRead, RowWrite, SCHEDULE_ASKED_LIMIT, SCHEDULE_DUE_PER_BUCKET,
        SCHEDULE_LIST_LIMIT, SCHEDULE_WAKE_BUCKETS, ScheduleColumns, ScheduleCreate,
        ScheduleDocuments, ScheduleHandover, ScheduleHead, ScheduleLoad, ScheduleName,
        ScheduleRepository, ScheduleRow, ScheduleVersion, StoredSchedule, ValueParts,
        decide_accept, decide_claim, decide_commit, decide_create, decide_delete, decide_release,
        decide_renew, decode_listing, fill_values, node_number, order_due, read_schedule,
        wake_bucket,
    },
    value_parts::numbered_parts,
    wakes::Written,
};

/// A schedule's row.
#[derive(Clone, Debug)]
pub(super) struct StoredRow {
    columns: ScheduleColumns,
    documents: ScheduleDocuments,
}

/// A part's key: its schedule's key, its value and its number.
pub(super) type SchedulePartKey = (Uuid, Uuid, i32);

fn all_parts(key: Uuid) -> RangeInclusive<SchedulePartKey> {
    (key, Uuid::nil(), 0)..=(key, Uuid::max(), i32::MAX)
}

impl StoreState {
    fn read_schedule(
        &self,
        name: &ScheduleName,
        read: RowRead,
        now: OffsetDateTime,
    ) -> Result<Option<ScheduleRow>> {
        let Some(row) = self.schedules.get(name) else {
            return Ok(None);
        };
        // What a decision didn't ask for is left out here too, or it would only be missed
        // on DSQL.
        Ok(Some(ScheduleRow {
            head: row.columns.clone().decode(now)?,
            deleted: row.documents.record.is_empty(),
            documents: match read {
                RowRead::Head => ScheduleDocuments::default(),
                RowRead::Documents | RowRead::Values => row.documents.clone(),
            },
            values: match read {
                RowRead::Head | RowRead::Documents => ValueParts::new(),
                RowRead::Values => self.schedule_parts(row.columns.schedule_key),
            },
        }))
    }

    fn schedule_parts(&self, key: Uuid) -> ValueParts {
        let mut values = ValueParts::new();
        for ((_, id, number), data) in self.schedule_values.range(all_parts(key)) {
            let parts = values.entry(*id).or_default();
            parts.push((*number, data.clone()));
        }
        values
    }

    fn write_schedule(
        &mut self,
        written: &mut Written,
        name: &ScheduleName,
        write: RowWrite<'_>,
    ) -> Result<()> {
        write.name_in(written);
        let columns = ScheduleColumns::encode(&write.head)?;
        let key = columns.schedule_key;
        let stored: BTreeSet<Uuid> = if write.changes_values() {
            self.schedule_parts(key).into_keys().collect()
        } else {
            BTreeSet::new()
        };
        let changes = write.value_changes(&stored)?;
        for (id, bytes) in &changes.added {
            for (number, data) in numbered_parts(bytes) {
                let part = (key, *id, number);
                self.schedule_values.insert(part, data.to_vec());
            }
        }
        for id in changes.removed {
            let parts = (key, id, 0)..=(key, id, i32::MAX);
            self.schedule_values
                .extract_if(parts, |_, _| true)
                .for_each(drop);
        }
        let row = self
            .schedules
            .entry(name.clone())
            .or_insert_with(|| StoredRow {
                columns: columns.clone(),
                documents: ScheduleDocuments::default(),
            });
        row.columns = columns;
        let documents = &mut row.documents;
        for (stored, written) in [
            (&mut documents.record, write.record),
            (&mut documents.inbox, write.inbox),
            (&mut documents.listing, write.listing),
        ] {
            if let Some(written) = written {
                *stored = written;
            }
        }
        Ok(())
    }

    fn remove_schedule(&mut self, name: &ScheduleName) {
        if let Some(row) = self.schedules.remove(name) {
            self.schedule_values
                .extract_if(all_parts(row.columns.schedule_key), |_, _| true)
                .for_each(drop);
        }
    }
}

impl InMemoryStore {
    /// How many parts one life of a schedule has beside its row, if that still exists or
    /// not.
    #[cfg(any(test, feature = "test-support"))]
    pub async fn schedule_part_count(&self, key: Uuid) -> usize {
        let store = self.inner.lock().await;
        let parts = store.schedule_values.keys();
        parts.filter(|(owner, _, _)| *owner == key).count()
    }

    /// Make a schedule's record and its inbox ones that a newer release wrote.
    #[cfg(any(test, feature = "test-support"))]
    pub async fn damage_schedule(&self, name: &ScheduleName) {
        if let Some(row) = self.inner.lock().await.schedules.get_mut(name) {
            row.documents.record[0] = u8::MAX;
            row.documents.inbox[0] = u8::MAX;
        }
    }

    /// Bring a schedule's wake time, and its lease's end if it has one, to this moment.
    #[cfg(any(test, feature = "test-support"))]
    pub async fn lapse_schedule(&self, name: &ScheduleName) {
        let now = self.clock.now();
        if let Some(row) = self.inner.lock().await.schedules.get_mut(name) {
            row.columns.wake_at = Some(now);
            if row.columns.lease_expires_at.is_some() {
                row.columns.lease_expires_at = Some(now);
            }
        }
    }

    #[cfg(test)]
    pub(super) async fn schedule_times(
        &self,
        namespace_id: NamespaceId,
    ) -> Vec<crate::wakes::contract::ScheduleTimes> {
        let store = self.inner.lock().await;
        let rows = store.schedules.iter();
        rows.filter(|(name, _)| name.namespace_id == namespace_id)
            .map(|(name, StoredRow { columns, .. })| {
                let times = (columns.wake_at, columns.asked_at);
                (name.schedule_id.clone(), columns.version, times.0, times.1)
            })
            .collect()
    }

    async fn change_schedule<'a, T>(
        &self,
        name: &ScheduleName,
        read: RowRead,
        decide: impl FnOnce(Option<ScheduleRow>, OffsetDateTime) -> Result<Decision<'a, T>> + Send,
    ) -> Result<T> {
        let mut store = self.inner.lock().await;
        // Read under the lock, so that a write that waited for it is judged when it is made.
        let now = self.clock.now();
        let row = store.read_schedule(name, read, now)?;
        Ok(match decide(row, now)? {
            Decision::Leave(answer) => answer,
            Decision::Write(write, answer) => {
                let mut written = Written::default();
                store.write_schedule(&mut written, name, *write)?;
                self.finish(store, written);
                answer
            }
            Decision::Remove(answer) => {
                store.remove_schedule(name);
                answer
            }
        })
    }
}

#[async_trait]
impl ScheduleRepository for InMemoryStore {
    async fn create_schedule(
        &self,
        schedule: &NewSchedule,
        owner: Option<&str>,
    ) -> Result<ScheduleCreate> {
        self.change_schedule(&schedule.name, RowRead::Documents, |row, now| {
            decide_create(schedule, owner, row.as_ref(), now)
        })
        .await
    }

    async fn load_schedule(&self, name: &ScheduleName) -> Result<ScheduleLoad> {
        let store = self.inner.lock().await;
        let row = store.read_schedule(name, RowRead::Values, self.clock.now())?;
        read_schedule(name, row)
    }

    async fn accept_schedule_change(
        &self,
        schedule: &StoredSchedule,
        owner: Option<&str>,
    ) -> Result<RecordWrite<AcceptedChange>> {
        self.change_schedule(&schedule.name, RowRead::Documents, |row, _| {
            decide_accept(schedule, owner, row.as_ref())
        })
        .await
    }

    async fn due_schedules(&self, owner: &str) -> Result<DueSchedules> {
        let store = self.inner.lock().await;
        let now = self.clock.now();
        let end = look_ahead(now);
        let node = Some(node_number(owner));
        let (mut asked, mut due) = (Vec::new(), Vec::new());
        let mut next: Option<OffsetDateTime> = None;
        // One pass for all three. It holds the lock that every other call waits for.
        for (name, row) in &store.schedules {
            let columns = &row.columns;
            let found = |due_since| FoundSchedule {
                name: name.clone(),
                key: columns.schedule_key,
                due_since,
            };
            if columns.asked_node == node {
                let own = columns.lease_owner.as_deref() == Some(owner);
                asked.push((columns.asked_at, own, found(None)));
            }
            // The wake time is the only condition, as it is on DSQL.
            match columns.wake_at {
                Some(wake_at) if wake_at <= now => due.push(DueSchedule {
                    bucket: wake_bucket(name),
                    found: found(columns.wake_at),
                }),
                Some(wake_at) if wake_at <= end => {
                    next = Some(next.map_or(wake_at, |next| next.min(wake_at)));
                }
                _ => {}
            }
        }
        asked.sort_by_key(|(asked_at, _, _)| *asked_at);
        asked.truncate(SCHEDULE_ASKED_LIMIT);
        let asked = asked.into_iter().filter(|(_, own, _)| *own);
        let asked = asked.map(|(_, _, found)| found).collect();
        due.sort_by_key(|due| due.found.due_since);
        let mut room = [SCHEDULE_DUE_PER_BUCKET; SCHEDULE_WAKE_BUCKETS as usize];
        due.retain(|due| {
            let room = &mut room[due.bucket as usize];
            let fits = *room > 0;
            *room -= usize::from(fits);
            fits
        });
        Ok(DueSchedules {
            found: order_due(owner, asked, due),
            next_in: next.map(|next| (next - now).unsigned_abs()),
        })
    }

    async fn claim_schedule(
        &self,
        name: &ScheduleName,
        owner: &str,
    ) -> Result<RecordWrite<StoredSchedule>> {
        self.change_schedule(name, RowRead::Values, |row, _| {
            Ok(decide_claim(name, owner, row))
        })
        .await?
    }

    async fn renew_schedule(
        &self,
        name: &ScheduleName,
        key: Uuid,
        claim: &LeaseClaim,
    ) -> Result<RecordWrite<ScheduleHead>> {
        // As `renew_bundle` waits: a stalled renewal is judged when it gets
        // through, not when it was sent.
        self.lease_faults
            .renewals_stalled
            .subscribe()
            .wait_for(|stalled| !*stalled)
            .await
            .expect("the handle keeps its renewal stall's sender");
        self.change_schedule(name, RowRead::Head, |row, _| {
            Ok(decide_renew(key, claim, row.as_ref()))
        })
        .await
    }

    async fn release_schedule(
        &self,
        name: &ScheduleName,
        key: Uuid,
        claim: &LeaseClaim,
    ) -> Result<RecordWrite<()>> {
        self.change_schedule(name, RowRead::Head, |row, _| {
            Ok(decide_release(key, claim, row.as_ref()))
        })
        .await
    }

    async fn commit_schedule(
        &self,
        schedule: &StoredSchedule,
        claim: &LeaseClaim,
        handover: ScheduleHandover,
    ) -> Result<RecordWrite<ScheduleHead>> {
        self.change_schedule(&schedule.name, RowRead::Head, |row, _| {
            decide_commit(schedule, claim, handover, row.as_ref())
        })
        .await
    }

    async fn delete_schedule(
        &self,
        name: &ScheduleName,
        expected: Option<&ScheduleVersion>,
    ) -> Result<RecordWrite<()>> {
        self.change_schedule(name, RowRead::Documents, |row, _| {
            decide_delete(name, expected, row.as_ref())
        })
        .await
    }

    async fn delete_namespace_schedules(
        &self,
        namespace_id: NamespaceId,
        limit: usize,
    ) -> Result<usize> {
        let mut store = self.inner.lock().await;
        let names: Vec<_> = store
            .schedules
            .keys()
            .filter(|name| name.namespace_id == namespace_id)
            .take(limit)
            .cloned()
            .collect();
        for name in &names {
            store.remove_schedule(name);
        }
        Ok(names.len())
    }

    async fn list_schedules(
        &self,
        namespace_id: NamespaceId,
        after: Option<&str>,
        limit: usize,
    ) -> Result<Vec<ListedSchedule>> {
        let name = |schedule_id: &str| ScheduleName {
            namespace_id,
            schedule_id: schedule_id.to_owned(),
        };
        let start = after.map_or_else(
            || Bound::Included(name("")),
            |after| Bound::Excluded(name(after)),
        );
        let store = self.inner.lock().await;
        let rows = store.schedules.range((start, Bound::Unbounded));
        rows.take_while(|(name, _)| name.namespace_id == namespace_id)
            .filter(|(_, row)| !row.documents.listing.is_empty())
            .take(limit.min(SCHEDULE_LIST_LIMIT))
            .map(|(name, row)| {
                let listing = decode_listing(&row.documents.listing)?;
                Ok(ListedSchedule {
                    schedule_id: name.schedule_id.clone(),
                    bytes: row.documents.listing.len() as u64 + listing.outside_bytes(),
                    listing,
                })
            })
            .collect()
    }

    async fn load_listed_schedules(
        &self,
        namespace_id: NamespaceId,
        schedule_ids: &[String],
    ) -> Result<Vec<ListedSchedule>> {
        let store = self.inner.lock().await;
        let mut listed = Vec::new();
        for schedule_id in schedule_ids.iter().collect::<BTreeSet<_>>() {
            let name = ScheduleName {
                namespace_id,
                schedule_id: schedule_id.clone(),
            };
            let row = store.schedules.get(&name);
            let Some(row) = row.filter(|row| !row.documents.listing.is_empty()) else {
                continue;
            };
            let mut listing = decode_listing(&row.documents.listing)?;
            let values = store.schedule_parts(row.columns.schedule_key);
            fill_values(listing.values_mut(), &values)?;
            listed.push(ListedSchedule {
                schedule_id: name.schedule_id,
                bytes: row.documents.listing.len() as u64 + listing.outside_bytes(),
                listing,
            });
        }
        Ok(listed)
    }
}
