//! Worker-compute decisions keep their controller/action fences at the boundary.
//!
//! An opaque success (queue samples and already-inactive controllers) does not
//! reveal whether a row changed. The hook preserves that result without a racy
//! extra read, just as it preserves the backend's internal multi-row transactions.
//! Ordinary writes propagate SQLx: dsql/worker_compute_repository.rs:575,689,
//! 912,1118,1128. Reads do too (490,941,1307–1308), accepting only timeout injection.
//! Claims, decision commits and finalization have distinct commit-conflict shapes.

use super::{
    super::{ResourceKey, StoreAccess, StoreOutcome, WriteDomain},
    HookedRepository, faults, outcomes,
    resources::named,
};
use crate::{
    ClaimedWorkerComputeController, ClaimedWorkerComputeProviderAction,
    WorkerComputeActionAttemptStart, WorkerComputeActionClaim, WorkerComputeActionFinalization,
    WorkerComputeActionFinalizeResult, WorkerComputeControllerAdmission,
    WorkerComputeControllerClaim, WorkerComputeControllerCommitResult,
    WorkerComputeControllerHealthView, WorkerComputeControllerRecord, WorkerComputeHealthFilter,
    WorkerComputeProviderAction, WorkerComputeProviderCheck, WorkerComputeQueueSample,
    WorkerComputeRepository,
};
use anyhow::Result;
use async_trait::async_trait;
use std::{collections::BTreeMap, sync::Arc};
use time::OffsetDateTime;
use tokeira_types::{ControllerInstanceKey, IncarnationId, NamespaceId};

#[async_trait]
impl<R: WorkerComputeRepository + ?Sized> WorkerComputeRepository for HookedRepository<Arc<R>> {
    async fn load_controller(
        &self,
        key: &ControllerInstanceKey,
    ) -> Result<Option<WorkerComputeControllerRecord>> {
        let call = self.call(
            "WorkerComputeRepository",
            "load_controller",
            StoreAccess::Read,
            controller_key(key),
        )?;
        self.invoke(
            call,
            self.inner.load_controller(key),
            outcomes::applied,
            faults::raw,
        )
        .await
    }

    async fn load_provider_checks(
        &self,
        deployment: &crate::DeploymentKey,
        build_ids: &[&str],
    ) -> Result<BTreeMap<String, WorkerComputeProviderCheck>> {
        let call = self.call(
            "WorkerComputeRepository",
            "load_provider_checks",
            StoreAccess::Read,
            vec![ResourceKey::Namespace(deployment.namespace_id)],
        )?;
        self.invoke(
            call,
            self.inner.load_provider_checks(deployment, build_ids),
            outcomes::applied,
            faults::raw,
        )
        .await
    }

    async fn record_provider_check(
        &self,
        key: &ControllerInstanceKey,
        namespace_name: &str,
        expected_revision: Option<u64>,
        check: WorkerComputeProviderCheck,
    ) -> Result<bool> {
        let call = self.call(
            "WorkerComputeRepository",
            "record_provider_check",
            StoreAccess::Write(vec![WriteDomain::ControlPlane]),
            controller_key(key),
        )?;
        self.invoke(
            call,
            self.inner
                .record_provider_check(key, namespace_name, expected_revision, check),
            |written| {
                outcomes::completion(if *written {
                    StoreOutcome::Applied
                } else {
                    StoreOutcome::Conflict
                })
            },
            |fault| {
                if fault == super::super::StoreFault::SerializationConflict {
                    Ok(false)
                } else {
                    faults::raw(fault)
                }
            },
        )
        .await
    }

    async fn list_controllers(
        &self,
        namespace_id: NamespaceId,
    ) -> Result<Vec<WorkerComputeControllerRecord>> {
        let call = self.call(
            "WorkerComputeRepository",
            "list_controllers",
            StoreAccess::Read,
            vec![ResourceKey::Namespace(namespace_id)],
        )?;
        self.invoke(
            call,
            self.inner.list_controllers(namespace_id),
            outcomes::applied,
            faults::raw,
        )
        .await
    }
    async fn inactivate_controller(
        &self,
        key: &ControllerInstanceKey,
        now: OffsetDateTime,
    ) -> Result<Option<WorkerComputeControllerRecord>> {
        let call = self.call(
            "WorkerComputeRepository",
            "inactivate_controller",
            StoreAccess::Write(vec![WriteDomain::ControlPlane]),
            controller_key(key),
        )?;
        self.invoke(
            call,
            self.inner.inactivate_controller(key, now),
            |value| {
                outcomes::completion(if value.is_some() {
                    StoreOutcome::Applied
                } else {
                    StoreOutcome::Refused
                })
            },
            faults::raw,
        )
        .await
    }
    async fn admit_controller(
        &self,
        candidate: WorkerComputeControllerRecord,
        namespace_limit: usize,
        now: OffsetDateTime,
    ) -> Result<WorkerComputeControllerAdmission> {
        let call = self.call(
            "WorkerComputeRepository",
            "admit_controller",
            StoreAccess::Write(vec![WriteDomain::ControlPlane]),
            controller_key(&candidate.key),
        )?;
        self.invoke(
            call,
            self.inner.admit_controller(candidate, namespace_limit, now),
            |value| {
                outcomes::completion(match value {
                    WorkerComputeControllerAdmission::Existing(_) => StoreOutcome::Duplicate,
                    _ => StoreOutcome::Applied,
                })
            },
            faults::raw,
        )
        .await
    }
    async fn claim_controller(
        &self,
        key: &ControllerInstanceKey,
        owner: IncarnationId,
        now: OffsetDateTime,
        lease_until: OffsetDateTime,
    ) -> Result<Option<ClaimedWorkerComputeController>> {
        let call = self.call(
            "WorkerComputeRepository",
            "claim_controller",
            StoreAccess::Write(vec![WriteDomain::ControlPlane]),
            controller_key(key),
        )?;
        self.invoke(
            call,
            self.inner.claim_controller(key, owner, now, lease_until),
            |value| {
                outcomes::completion(if value.is_some() {
                    StoreOutcome::Applied
                } else {
                    StoreOutcome::Refused
                })
            },
            faults::controller_claim,
        )
        .await
    }
    async fn commit_decision(
        &self,
        claim: &WorkerComputeControllerClaim,
        expected_revision: u64,
        next: WorkerComputeControllerRecord,
        action: Option<WorkerComputeProviderAction>,
    ) -> Result<WorkerComputeControllerCommitResult> {
        let call = self.call(
            "WorkerComputeRepository",
            "commit_decision",
            StoreAccess::Write(vec![WriteDomain::ControlPlane]),
            {
                let mut resources = controller_key(&claim.key);
                if let Some(action) = &action {
                    resources.push(named("worker-compute-action", action.action_id));
                }
                resources
            },
        )?;
        self.invoke(
            call,
            self.inner
                .commit_decision(claim, expected_revision, next, action),
            |value| {
                outcomes::completion(match value {
                    WorkerComputeControllerCommitResult::Applied => StoreOutcome::Applied,
                    WorkerComputeControllerCommitResult::Conflict => StoreOutcome::Conflict,
                    _ => StoreOutcome::Refused,
                })
            },
            faults::controller_commit,
        )
        .await
    }
    async fn put_queue_sample(&self, sample: WorkerComputeQueueSample) -> Result<()> {
        let call = self.call(
            "WorkerComputeRepository",
            "put_queue_sample",
            StoreAccess::Write(vec![WriteDomain::ControlPlane]),
            vec![
                ResourceKey::Namespace(sample.key.namespace_id),
                named("worker-compute-queue", format!("{:?}", sample.key)),
            ],
        )?;
        self.invoke(
            call,
            self.inner.put_queue_sample(sample),
            outcomes::applied,
            faults::raw,
        )
        .await
    }
    async fn list_queue_samples(
        &self,
        key: &ControllerInstanceKey,
        not_before: OffsetDateTime,
    ) -> Result<Vec<WorkerComputeQueueSample>> {
        let call = self.call(
            "WorkerComputeRepository",
            "list_queue_samples",
            StoreAccess::Read,
            controller_key(key),
        )?;
        self.invoke(
            call,
            self.inner.list_queue_samples(key, not_before),
            outcomes::applied,
            faults::raw,
        )
        .await
    }
    async fn claim_due_actions(
        &self,
        namespace_id: NamespaceId,
        owner: IncarnationId,
        now: OffsetDateTime,
        claim_until: OffsetDateTime,
        limit: usize,
    ) -> Result<Vec<ClaimedWorkerComputeProviderAction>> {
        let call = self.call(
            "WorkerComputeRepository",
            "claim_due_actions",
            StoreAccess::Write(vec![WriteDomain::ControlPlane]),
            vec![ResourceKey::Namespace(namespace_id)],
        )?;
        self.invoke(
            call,
            self.inner
                .claim_due_actions(namespace_id, owner, now, claim_until, limit),
            |value| outcomes::changed(&!value.is_empty()),
            faults::action_claim,
        )
        .await
    }
    async fn begin_action_attempt(
        &self,
        claim: &WorkerComputeActionClaim,
        now: OffsetDateTime,
    ) -> Result<WorkerComputeActionAttemptStart> {
        let call = self.call(
            "WorkerComputeRepository",
            "begin_action_attempt",
            StoreAccess::Write(vec![WriteDomain::ControlPlane]),
            vec![named("worker-compute-action", claim.action_id)],
        )?;
        self.invoke(
            call,
            self.inner.begin_action_attempt(claim, now),
            |value| {
                outcomes::completion(match value {
                    WorkerComputeActionAttemptStart::Started(_)
                    | WorkerComputeActionAttemptStart::Superseded => StoreOutcome::Applied,
                    _ => StoreOutcome::Refused,
                })
            },
            faults::raw,
        )
        .await
    }
    async fn finalize_action(
        &self,
        claim: &WorkerComputeActionClaim,
        result: WorkerComputeActionFinalization,
    ) -> Result<WorkerComputeActionFinalizeResult> {
        let call = self.call(
            "WorkerComputeRepository",
            "finalize_action",
            StoreAccess::Write(vec![WriteDomain::ControlPlane]),
            vec![named("worker-compute-action", claim.action_id)],
        )?;
        self.invoke(
            call,
            self.inner.finalize_action(claim, result),
            |value| {
                outcomes::completion(match value {
                    WorkerComputeActionFinalizeResult::Applied { .. } => StoreOutcome::Applied,
                    _ => StoreOutcome::Refused,
                })
            },
            faults::action_finalize,
        )
        .await
    }
    async fn list_health(
        &self,
        namespace_id: NamespaceId,
        filter: WorkerComputeHealthFilter,
    ) -> Result<Vec<WorkerComputeControllerHealthView>> {
        let call = self.call(
            "WorkerComputeRepository",
            "list_health",
            StoreAccess::Read,
            vec![ResourceKey::Namespace(namespace_id)],
        )?;
        self.invoke(
            call,
            self.inner.list_health(namespace_id, filter),
            outcomes::applied,
            faults::raw,
        )
        .await
    }
}

fn controller_key(key: &ControllerInstanceKey) -> Vec<ResourceKey> {
    vec![
        ResourceKey::Namespace(key.namespace_id),
        named(
            "worker-compute-controller",
            format!(
                "{:?}",
                (key.namespace_id, &key.deployment_name.0, &key.build_id.0)
            ),
        ),
    ]
}
