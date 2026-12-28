//! Batch operations at the boundary.
//!
//! The backend reads the row and judges a write again after SQLSTATE 40001
//! (dsql/batch_operation.rs, `rewrite`), so callers meet that code only once
//! its attempts run out, as an error like any other. A conflict in the answer
//! is always a verdict on what the caller expected.

use std::sync::Arc;

use anyhow::Result;
use async_trait::async_trait;
use time::OffsetDateTime;
use tokeira_types::NamespaceId;

use super::{
    super::{ResourceKey, StoreAccess, StoreCompletion, StoreOutcome, WriteDomain},
    HookedRepository, faults, outcomes,
    resources::named,
};
use crate::{
    BatchOperationCreate, BatchOperationId, BatchOperationKey, BatchOperationPage,
    BatchOperationRecord, BatchOperationRepository, BatchOperationVersion, BatchStop,
    LeaseAfterWrite, LeaseClaim, NewBatchOperation, RecordWrite, StoredBatchOperation,
    StoredBatchRequest, UnheldPosition,
};

#[async_trait]
impl<R: BatchOperationRepository + ?Sized> BatchOperationRepository for HookedRepository<Arc<R>> {
    async fn create_batch_operation(
        &self,
        batch: &NewBatchOperation,
    ) -> Result<BatchOperationCreate> {
        let call = self.call(
            "BatchOperationRepository",
            "create_batch_operation",
            StoreAccess::Write(vec![WriteDomain::ControlPlane]),
            job(&batch.key),
        )?;
        self.invoke(
            call,
            self.inner.create_batch_operation(batch),
            created,
            faults::raw,
        )
        .await
    }

    async fn load_batch_operation(
        &self,
        key: &BatchOperationKey,
    ) -> Result<Option<StoredBatchOperation>> {
        let call = self.call(
            "BatchOperationRepository",
            "load_batch_operation",
            StoreAccess::Read,
            job(key),
        )?;
        self.invoke(
            call,
            self.inner.load_batch_operation(key),
            outcomes::applied,
            faults::raw,
        )
        .await
    }

    async fn load_batch_request(
        &self,
        key: &BatchOperationKey,
    ) -> Result<Option<(StoredBatchOperation, StoredBatchRequest)>> {
        let call = self.call(
            "BatchOperationRepository",
            "load_batch_request",
            StoreAccess::Read,
            job(key),
        )?;
        self.invoke(
            call,
            self.inner.load_batch_request(key),
            outcomes::applied,
            faults::raw,
        )
        .await
    }

    async fn load_batch_stop(&self, key: &BatchOperationKey) -> Result<Option<BatchStop>> {
        let call = self.call(
            "BatchOperationRepository",
            "load_batch_stop",
            StoreAccess::Read,
            job(key),
        )?;
        self.invoke(
            call,
            self.inner.load_batch_stop(key),
            outcomes::applied,
            faults::raw,
        )
        .await
    }

    async fn list_batch_operations(
        &self,
        namespace_id: NamespaceId,
        after: Option<&str>,
        limit: usize,
    ) -> Result<Vec<StoredBatchOperation>> {
        let call = self.call(
            "BatchOperationRepository",
            "list_batch_operations",
            StoreAccess::Read,
            vec![ResourceKey::Namespace(namespace_id)],
        )?;
        self.invoke(
            call,
            self.inner.list_batch_operations(namespace_id, after, limit),
            outcomes::applied,
            faults::raw,
        )
        .await
    }

    async fn scan_batch_operations(
        &self,
        after: Option<&BatchOperationKey>,
        limit: usize,
    ) -> Result<BatchOperationPage> {
        let call = self.call(
            "BatchOperationRepository",
            "scan_batch_operations",
            StoreAccess::Read,
            vec![named("repository", "batch-operation")],
        )?;
        self.invoke(
            call,
            self.inner.scan_batch_operations(after, limit),
            outcomes::applied,
            faults::raw,
        )
        .await
    }

    async fn scan_unheld_batch_operations(
        &self,
        after: Option<&UnheldPosition>,
        limit: usize,
    ) -> Result<BatchOperationPage<UnheldPosition>> {
        let call = self.call(
            "BatchOperationRepository",
            "scan_unheld_batch_operations",
            StoreAccess::Read,
            vec![named("repository", "batch-operation")],
        )?;
        self.invoke(
            call,
            self.inner.scan_unheld_batch_operations(after, limit),
            outcomes::applied,
            faults::raw,
        )
        .await
    }

    async fn claim_batch_operation(
        &self,
        id: &BatchOperationId,
        owner: &str,
    ) -> Result<RecordWrite<StoredBatchOperation>> {
        let call = self.call(
            "BatchOperationRepository",
            "claim_batch_operation",
            StoreAccess::Write(vec![WriteDomain::ControlPlane]),
            job(&id.key),
        )?;
        self.invoke(
            call,
            self.inner.claim_batch_operation(id, owner),
            written,
            faults::raw,
        )
        .await
    }

    async fn renew_batch_operation(
        &self,
        id: &BatchOperationId,
        claim: &LeaseClaim,
    ) -> Result<RecordWrite<StoredBatchOperation>> {
        let call = self.call(
            "BatchOperationRepository",
            "renew_batch_operation",
            StoreAccess::Write(vec![WriteDomain::ControlPlane]),
            job(&id.key),
        )?;
        self.invoke(
            call,
            self.inner.renew_batch_operation(id, claim),
            written,
            faults::raw,
        )
        .await
    }

    async fn commit_batch_operation(
        &self,
        expected: &BatchOperationVersion,
        claim: &LeaseClaim,
        record: &BatchOperationRecord,
        lease: LeaseAfterWrite,
    ) -> Result<RecordWrite<StoredBatchOperation>> {
        let call = self.call(
            "BatchOperationRepository",
            "commit_batch_operation",
            StoreAccess::Write(vec![WriteDomain::ControlPlane]),
            job(&expected.id.key),
        )?;
        self.invoke(
            call,
            self.inner
                .commit_batch_operation(expected, claim, record, lease),
            written,
            faults::raw,
        )
        .await
    }

    async fn stop_batch_operation(
        &self,
        expected: &BatchOperationVersion,
        stop: &BatchStop,
        close_time: OffsetDateTime,
    ) -> Result<RecordWrite<StoredBatchOperation>> {
        let call = self.call(
            "BatchOperationRepository",
            "stop_batch_operation",
            StoreAccess::Write(vec![WriteDomain::ControlPlane]),
            job(&expected.id.key),
        )?;
        self.invoke(
            call,
            self.inner.stop_batch_operation(expected, stop, close_time),
            written,
            faults::raw,
        )
        .await
    }

    async fn delete_batch_operation(
        &self,
        expected: &BatchOperationVersion,
    ) -> Result<RecordWrite<()>> {
        let call = self.call(
            "BatchOperationRepository",
            "delete_batch_operation",
            StoreAccess::Write(vec![WriteDomain::ControlPlane]),
            job(&expected.id.key),
        )?;
        self.invoke(
            call,
            self.inner.delete_batch_operation(expected),
            written,
            faults::raw,
        )
        .await
    }

    async fn delete_namespace_batch_operations(
        &self,
        namespace_id: NamespaceId,
        limit: usize,
    ) -> Result<usize> {
        let call = self.call(
            "BatchOperationRepository",
            "delete_namespace_batch_operations",
            StoreAccess::Write(vec![WriteDomain::ControlPlane]),
            vec![ResourceKey::Namespace(namespace_id)],
        )?;
        self.invoke(
            call,
            self.inner
                .delete_namespace_batch_operations(namespace_id, limit),
            |count| outcomes::changed(&(*count > 0)),
            faults::raw,
        )
        .await
    }
}

fn job(key: &BatchOperationKey) -> Vec<ResourceKey> {
    vec![
        ResourceKey::Namespace(key.namespace_id),
        named(
            "batch-operation",
            format!("{}/{}", key.namespace_id.0, key.job_id),
        ),
    ]
}

fn created(result: &BatchOperationCreate) -> StoreCompletion {
    outcomes::completion(match result {
        BatchOperationCreate::Created(_) => StoreOutcome::Applied,
        BatchOperationCreate::AlreadyExists => StoreOutcome::Conflict,
    })
}

fn written<T>(result: &RecordWrite<T>) -> StoreCompletion {
    outcomes::completion(match result {
        RecordWrite::Applied(_) => StoreOutcome::Applied,
        RecordWrite::Conflict => StoreOutcome::Conflict,
        RecordWrite::NotFound => StoreOutcome::Refused,
    })
}
