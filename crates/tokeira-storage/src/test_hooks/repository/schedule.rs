//! Schedules at the boundary.
//!
//! The backend reads the row and judges a write again after SQLSTATE 40001
//! (dsql/schedule.rs, `write`), so callers meet that code only once its attempts run out,
//! as an error like any other. A conflict in the answer is always a verdict on what the
//! caller expected.

use std::sync::Arc;

use anyhow::Result;
use async_trait::async_trait;
use tokeira_types::NamespaceId;
use uuid::Uuid;

use super::{
    super::{ResourceKey, StoreAccess, StoreCompletion, StoreOutcome, WriteDomain},
    HookedRepository, faults, outcomes,
    resources::named,
};
use crate::{
    LeaseClaim, RecordWrite,
    schedule::{
        AcceptedChange, FoundSchedule, ListedSchedule, NewSchedule, ScheduleCreate,
        ScheduleHandover, ScheduleHead, ScheduleLoad, ScheduleName, ScheduleRepository,
        ScheduleVersion, StoredSchedule,
    },
};

#[async_trait]
impl<R: ScheduleRepository + ?Sized> ScheduleRepository for HookedRepository<Arc<R>> {
    async fn create_schedule(
        &self,
        schedule: &NewSchedule,
        owner: Option<&str>,
    ) -> Result<ScheduleCreate> {
        let call = self.call(
            "ScheduleRepository",
            "create_schedule",
            StoreAccess::Write(vec![WriteDomain::ControlPlane]),
            named_schedule(&schedule.name),
        )?;
        self.invoke(
            call,
            self.inner.create_schedule(schedule, owner),
            created,
            faults::raw,
        )
        .await
    }

    async fn load_schedule(&self, name: &ScheduleName) -> Result<ScheduleLoad> {
        let call = self.call(
            "ScheduleRepository",
            "load_schedule",
            StoreAccess::Read,
            named_schedule(name),
        )?;
        self.invoke(
            call,
            self.inner.load_schedule(name),
            outcomes::applied,
            faults::raw,
        )
        .await
    }

    async fn accept_schedule_change(
        &self,
        schedule: &StoredSchedule,
        owner: Option<&str>,
    ) -> Result<RecordWrite<AcceptedChange>> {
        let call = self.call(
            "ScheduleRepository",
            "accept_schedule_change",
            StoreAccess::Write(vec![WriteDomain::ControlPlane]),
            named_schedule(&schedule.name),
        )?;
        self.invoke(
            call,
            self.inner.accept_schedule_change(schedule, owner),
            written,
            faults::raw,
        )
        .await
    }

    async fn due_schedules(&self, owner: &str) -> Result<Vec<FoundSchedule>> {
        let call = self.call(
            "ScheduleRepository",
            "due_schedules",
            StoreAccess::Read,
            vec![named("schedule", "due".to_owned())],
        )?;
        self.invoke(
            call,
            self.inner.due_schedules(owner),
            outcomes::applied,
            faults::raw,
        )
        .await
    }

    async fn claim_schedule(
        &self,
        name: &ScheduleName,
        owner: &str,
    ) -> Result<RecordWrite<StoredSchedule>> {
        let call = self.call(
            "ScheduleRepository",
            "claim_schedule",
            StoreAccess::Write(vec![WriteDomain::ControlPlane]),
            named_schedule(name),
        )?;
        self.invoke(
            call,
            self.inner.claim_schedule(name, owner),
            written,
            faults::raw,
        )
        .await
    }

    async fn renew_schedule(
        &self,
        name: &ScheduleName,
        key: Uuid,
        claim: &LeaseClaim,
    ) -> Result<RecordWrite<ScheduleHead>> {
        let call = self.call(
            "ScheduleRepository",
            "renew_schedule",
            StoreAccess::Write(vec![WriteDomain::ControlPlane]),
            named_schedule(name),
        )?;
        self.invoke(
            call,
            self.inner.renew_schedule(name, key, claim),
            written,
            faults::raw,
        )
        .await
    }

    async fn release_schedule(
        &self,
        name: &ScheduleName,
        key: Uuid,
        claim: &LeaseClaim,
    ) -> Result<RecordWrite<()>> {
        let call = self.call(
            "ScheduleRepository",
            "release_schedule",
            StoreAccess::Write(vec![WriteDomain::ControlPlane]),
            named_schedule(name),
        )?;
        self.invoke(
            call,
            self.inner.release_schedule(name, key, claim),
            written,
            faults::raw,
        )
        .await
    }

    async fn commit_schedule(
        &self,
        schedule: &StoredSchedule,
        claim: &LeaseClaim,
        handover: ScheduleHandover,
    ) -> Result<RecordWrite<ScheduleHead>> {
        let call = self.call(
            "ScheduleRepository",
            "commit_schedule",
            StoreAccess::Write(vec![WriteDomain::ControlPlane]),
            named_schedule(&schedule.name),
        )?;
        self.invoke(
            call,
            self.inner.commit_schedule(schedule, claim, handover),
            written,
            faults::raw,
        )
        .await
    }

    async fn delete_schedule(
        &self,
        name: &ScheduleName,
        expected: Option<&ScheduleVersion>,
    ) -> Result<RecordWrite<()>> {
        let call = self.call(
            "ScheduleRepository",
            "delete_schedule",
            StoreAccess::Write(vec![WriteDomain::ControlPlane]),
            named_schedule(name),
        )?;
        self.invoke(
            call,
            self.inner.delete_schedule(name, expected),
            written,
            faults::raw,
        )
        .await
    }

    async fn delete_namespace_schedules(
        &self,
        namespace_id: NamespaceId,
        limit: usize,
    ) -> Result<usize> {
        let call = self.call(
            "ScheduleRepository",
            "delete_namespace_schedules",
            StoreAccess::Write(vec![WriteDomain::ControlPlane]),
            vec![ResourceKey::Namespace(namespace_id)],
        )?;
        self.invoke(
            call,
            self.inner.delete_namespace_schedules(namespace_id, limit),
            |count| outcomes::changed(&(*count > 0)),
            faults::raw,
        )
        .await
    }

    async fn list_schedules(
        &self,
        namespace_id: NamespaceId,
        after: Option<&str>,
        limit: usize,
    ) -> Result<Vec<ListedSchedule>> {
        let call = self.call(
            "ScheduleRepository",
            "list_schedules",
            StoreAccess::Read,
            vec![ResourceKey::Namespace(namespace_id)],
        )?;
        self.invoke(
            call,
            self.inner.list_schedules(namespace_id, after, limit),
            outcomes::applied,
            faults::raw,
        )
        .await
    }

    async fn load_listed_schedules(
        &self,
        namespace_id: NamespaceId,
        schedule_ids: &[String],
    ) -> Result<Vec<ListedSchedule>> {
        let call = self.call(
            "ScheduleRepository",
            "load_listed_schedules",
            StoreAccess::Read,
            vec![ResourceKey::Namespace(namespace_id)],
        )?;
        self.invoke(
            call,
            self.inner.load_listed_schedules(namespace_id, schedule_ids),
            outcomes::applied,
            faults::raw,
        )
        .await
    }
}

fn named_schedule(name: &ScheduleName) -> Vec<ResourceKey> {
    vec![
        ResourceKey::Namespace(name.namespace_id),
        named(
            "schedule",
            format!("{}/{}", name.namespace_id.0, name.schedule_id),
        ),
    ]
}

fn created(result: &ScheduleCreate) -> StoreCompletion {
    outcomes::completion(match result {
        ScheduleCreate::Created { .. } => StoreOutcome::Applied,
        ScheduleCreate::Exists { .. } => StoreOutcome::Conflict,
    })
}

fn written<T>(result: &RecordWrite<T>) -> StoreCompletion {
    outcomes::completion(match result {
        RecordWrite::Applied(_) => StoreOutcome::Applied,
        RecordWrite::Conflict => StoreOutcome::Conflict,
        RecordWrite::NotFound => StoreOutcome::Refused,
    })
}
