//! Lease faults retain SQLx causes and the acquire/renew context.

use super::{
    super::{ResourceKey, StoreAccess, WriteDomain},
    HookedRepository, faults, outcomes,
    resources::named,
};
use crate::{BundleLease, LeaseOutcome, LeaseRepository};
use anyhow::Result;
use async_trait::async_trait;
use tokeira_types::{ShardEpoch, ShardId};

#[async_trait]
impl<R: LeaseRepository> LeaseRepository for HookedRepository<R> {
    async fn prepare_to_take(&self) -> Result<()> {
        let call = self.call(
            "LeaseRepository",
            "prepare_to_take",
            StoreAccess::Write(vec![WriteDomain::Leases]),
            vec![named("repository", "leases")],
        )?;
        self.invoke(
            call,
            self.inner.prepare_to_take(),
            outcomes::applied,
            |fault| faults::lease(fault, "prepare_to_take"),
        )
        .await
    }

    fn bundle_lease_duration(&self) -> Option<time::Duration> {
        let call = self
            .call(
                "LeaseRepository",
                "bundle_lease_duration",
                StoreAccess::Read,
                vec![named("repository", "leases")],
            )
            .expect("synchronous store hook requires a task scope");
        self.synchronous(call, || self.inner.bundle_lease_duration())
    }

    async fn try_acquire_bundle(
        &self,
        bundle: ShardId,
        owner: String,
        node_endpoint: String,
    ) -> Result<LeaseOutcome> {
        let call = self.call(
            "LeaseRepository",
            "try_acquire_bundle",
            StoreAccess::Write(vec![WriteDomain::Leases]),
            vec![ResourceKey::Shard(bundle), named("lease-owner", &owner)],
        )?;
        self.invoke(
            call,
            self.inner.try_acquire_bundle(bundle, owner, node_endpoint),
            outcomes::lease,
            |fault| faults::lease(fault, "try_acquire_bundle"),
        )
        .await
    }

    async fn renew_bundle(
        &self,
        bundle: ShardId,
        owner: String,
        epoch: ShardEpoch,
        node_endpoint: String,
        deadline: Option<tokio::time::Instant>,
    ) -> Result<LeaseOutcome> {
        let call = self.call(
            "LeaseRepository",
            "renew_bundle",
            StoreAccess::Write(vec![WriteDomain::Leases]),
            vec![ResourceKey::Shard(bundle), named("lease-owner", &owner)],
        )?;
        self.invoke(
            call,
            self.inner
                .renew_bundle(bundle, owner, epoch, node_endpoint, deadline),
            outcomes::lease,
            |fault| faults::lease(fault, "renew_bundle"),
        )
        .await
    }

    async fn list_bundle_leases(&self) -> Result<Vec<BundleLease>> {
        let call = self.call(
            "LeaseRepository",
            "list_bundle_leases",
            StoreAccess::Read,
            vec![named("repository", "leases")],
        )?;
        self.invoke(
            call,
            self.inner.list_bundle_leases(),
            outcomes::applied,
            |fault| faults::lease(fault, "list_bundle_leases"),
        )
        .await
    }

    async fn relinquish_bundle(
        &self,
        bundle: ShardId,
        owner: String,
        epoch: ShardEpoch,
    ) -> Result<LeaseOutcome> {
        let call = self.call(
            "LeaseRepository",
            "relinquish_bundle",
            StoreAccess::Write(vec![WriteDomain::Leases]),
            vec![ResourceKey::Shard(bundle), named("lease-owner", &owner)],
        )?;
        self.invoke(
            call,
            self.inner.relinquish_bundle(bundle, owner, epoch),
            outcomes::lease,
            |fault| faults::lease(fault, "relinquish_bundle"),
        )
        .await
    }
}
