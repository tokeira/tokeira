//! A node of 0.9.1, as far as an upgrade meets one.
//!
//! Its membership client and its routing client are 0.9.1's own, copied, and its
//! lease statements do what 0.9.1's do. Around them stands what a node does on
//! its own: it renews its leases every second, and it writes to each of its
//! shards all the time, in place of the commits of running workflows. It has no
//! engine and serves no calls.

use std::{
    collections::BTreeSet,
    error::Error,
    sync::{
        Arc, PoisonError, RwLock,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use anyhow::{anyhow, bail};
use tokeira_engine::previous_release::{membership, routing};
use tokeira_runtime::{RuntimeDrain, RuntimeDrainState, ShardOwner};
use tokeira_storage::{
    BundleLease, ExecutionHomeFence, InMemoryStore, LeaseOutcome, LeaseRepository as _,
    RunRepository as _, WriteFence,
};
use tokeira_types::{IncarnationId, NodeEndpoint, PlacementConfig, RunKey, ShardEpoch, ShardId};
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;
use tonic::async_trait;
use uuid::Uuid;

use super::{Broken, cannot_start, dial};
use crate::{
    PORT, SimClock, Trace, elapsed,
    fleet::Fleet,
    observe,
    oracle::upgrade::Journal,
    releases::{Releases, runs_as},
    topology::controller_endpoint,
};

const RENEW_EVERY: Duration = Duration::from_secs(1);
/// So many renewals in a row may fail before the node gives a shard up
/// (`crates/tokeira-runtime/src/recovery.rs @ v0.9.1`).
const FAILED_RENEWALS: u32 = 3;
/// How often the node writes to each of its shards, and hears of the offers of a
/// controller of its own release.
const WRITE_EVERY: Duration = Duration::from_millis(250);

/// One start of an old node on its host.
#[derive(Clone, Debug)]
pub(super) struct OldNode {
    pub(super) host: &'static str,
    pub(super) id: IncarnationId,
    pub(super) releases: Releases,
    pub(super) store: InMemoryStore,
    pub(super) placement: PlacementConfig,
    pub(super) fleet: Fleet,
    pub(super) journal: Journal,
    pub(super) trace: Arc<std::sync::Mutex<Trace>>,
    pub(super) broken: Option<Broken>,
    pub(super) owner: Arc<RwLock<ShardOwner>>,
    /// Ends everything that the node does.
    pub(super) end: CancellationToken,
}

impl OldNode {
    /// Run until `stop`, then keep the host up with nothing on it.
    pub(super) async fn run(self, stop: Arc<Notify>) -> Result<(), Box<dyn Error>> {
        runs_as(self.releases.old);
        if cannot_start(&self.store, self.releases.old).await {
            observe(&self.trace, format!("{} can't start any more", self.host));
            self.fleet.goes_down(self.host, elapsed());
            return std::future::pending().await;
        }
        self.journal.old_node_starts(self.id, self.host);
        self.fleet.runs(self.host, self.id);
        // On its first start it holds the leases that were seeded for it. It
        // renews them in this order, so a fault of one renewal hits the same
        // shard on every run of a seed.
        let mut leases = self.store.list_bundle_leases().await?;
        leases.sort_by_key(|lease| lease.bundle_id);
        for lease in leases {
            if lease.owner_node_id == Some(self.id.to_string()) {
                self.serve(lease.bundle_id, lease.epoch);
            }
        }

        let work = tokio::spawn(self.clone().write());
        let membership = tokio::spawn(self.membership().run(self.end.clone()));
        let routes = Arc::new(routing::RoutingCache::new(self.placement));
        let routing = tokio::spawn(routing::run_routing_subscription(
            routes,
            routing::EdgeRoutingConfig {
                controller_endpoint: controller_endpoint(),
                max_retries: 2,
            },
            Some(dial(&self.fleet, self.host, None)),
            self.end.clone(),
        ));
        // A client of 0.9.1 that has returned never calls a controller again, and
        // the node with it is lost to the fleet until it is started again.
        let gave_up = tokio::select! {
            () = stop.notified() => None,
            ended = membership => Some(("membership", ended)),
            ended = routing => Some(("routing", ended)),
            ended = work => {
                ended??;
                None
            }
        };
        if let Some((client, ended)) = gave_up {
            self.journal.wrong(format!(
                "{}'s {client} client gave up for good: {ended:?}",
                self.host
            ));
        }
        // It ends without giving its leases back, so they lapse.
        self.end.cancel();
        observe(&self.trace, format!("{} has ended", self.host));
        std::future::pending().await
    }

    fn membership(&self) -> membership::MembershipClient {
        // The intervals are the defaults of 0.9.1.
        let config = membership::MembershipConfig {
            controller_endpoint: controller_endpoint(),
            heartbeat_interval: Duration::from_secs(5),
            reconnect_base_delay: Duration::from_secs(1),
            reconnect_max_delay: Duration::from_secs(30),
            node_id: self.id,
            node_endpoint: NodeEndpoint {
                host: self.host.to_owned(),
                port: PORT,
            },
            zone: None,
            version: "0.9.1".to_owned(),
            build_id: String::new(),
        };
        let drain = Arc::new(RuntimeDrain::default());
        let shards = Arc::new(Shards {
            node: self.clone(),
            refused: AtomicBool::new(false),
        });
        membership::MembershipClient::new(
            config,
            shards,
            Arc::clone(&self.owner),
            drain,
            Arc::new(NoBudget),
        )
        .with_controller_connection(dial(&self.fleet, self.host, None))
    }

    fn serve(&self, shard: ShardId, epoch: ShardEpoch) {
        {
            let mut owner = self.owner.write().unwrap_or_else(PoisonError::into_inner);
            let _recovery = owner.record_acquired(shard, epoch);
            owner.mark_active(shard);
        }
        tokio::spawn(self.clone().renew(shard, epoch));
    }

    fn drop_shard(&self, shard: ShardId) {
        self.owner
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(shard);
    }

    fn epoch_of(&self, shard: ShardId) -> Option<ShardEpoch> {
        self.owner
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .epoch_of(shard)
    }

    fn owned(&self) -> BTreeSet<ShardId> {
        self.owner
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .owned_shards()
            .collect()
    }

    /// Renew the lease of one shard for as long as the node has it at `epoch`.
    async fn renew(self, shard: ShardId, epoch: ShardEpoch) {
        let leases = self.store.previous_lease_repository();
        let endpoint = format!("{}:{PORT}", self.host);
        let mut failed = 0;
        loop {
            tokio::select! {
                () = self.end.cancelled() => return,
                () = tokio::time::sleep(RENEW_EVERY) => {}
            }
            if self.epoch_of(shard) != Some(epoch) {
                return;
            }
            let renewed = leases
                .renew_bundle(shard, self.id.to_string(), epoch, endpoint.clone(), None)
                .await;
            failed = match renewed {
                Ok(LeaseOutcome::Rejected { .. }) => FAILED_RENEWALS + 1,
                Ok(_) => 0,
                Err(_) => failed + 1,
            };
            if failed > FAILED_RENEWALS {
                if self.epoch_of(shard) == Some(epoch) {
                    self.drop_shard(shard);
                }
                return;
            }
        }
    }

    /// Write to every shard that the node believes it has, and take what a
    /// controller of its own release offers.
    async fn write(self) -> anyhow::Result<()> {
        let mut wrote = false;
        loop {
            tokio::select! {
                () = self.end.cancelled() => return Ok(()),
                () = tokio::time::sleep(WRITE_EVERY) => {}
            }
            for shard in self.owned() {
                let Some(epoch) = self.epoch_of(shard) else {
                    continue;
                };
                if self.write_to(shard, epoch).await? && !wrote {
                    wrote = true;
                    observe(&self.trace, format!("{} writes to its shards", self.host));
                }
            }
            for shard in self.fleet.take_strays(self.host) {
                let taken = self.take(shard).await;
                observe(
                    &self.trace,
                    match taken {
                        Ok(epoch) => {
                            format!("{} takes shard {} at {}", self.host, shard.0, epoch.0)
                        }
                        Err(error) => {
                            format!("{} can't take shard {}: {error}", self.host, shard.0)
                        }
                    },
                );
            }
        }
    }

    /// Commit something to `shard` under the fence that a commit of 0.9.1
    /// carries, and say whether the store took it.
    ///
    /// The write is the repair of a run that nobody has, so it changes nothing.
    async fn write_to(&self, shard: ShardId, epoch: ShardEpoch) -> anyhow::Result<bool> {
        // Before the write: a mark never goes away, so a write that is taken
        // after this look was taken on a marked shard.
        let marked = self
            .store
            .list_bundle_leases()
            .await?
            .iter()
            .any(|lease| lease.bundle_id == shard && lease.data_version >= self.releases.new);
        let fence = WriteFence::Lease(ExecutionHomeFence {
            home: shard,
            owner: self.id.to_string(),
            epoch,
        });
        let taken = self
            .store
            .reconcile_outbound_run(shard, RunKey(Uuid::nil()), fence)
            .await
            .is_ok();
        if taken && marked {
            self.journal.wrong(format!(
                "{}, a node of the release before, wrote to shard {}, which is marked",
                self.host, shard.0
            ));
        }
        Ok(taken)
    }

    async fn take(&self, shard: ShardId) -> anyhow::Result<ShardEpoch> {
        let leases = self.store.previous_lease_repository();
        let endpoint = format!("{}:{PORT}", self.host);
        let mut taken = leases
            .try_acquire_bundle(shard, self.id.to_string(), endpoint.clone())
            .await?;
        if self.broken == Some(Broken::OwnerCleared)
            && matches!(taken, LeaseOutcome::Rejected { .. })
        {
            taken = self.take_cleared(shard, endpoint).await?.unwrap_or(taken);
        }
        match taken {
            LeaseOutcome::Acquired { epoch } | LeaseOutcome::Renewed { epoch } => {
                if self.epoch_of(shard) != Some(epoch) {
                    self.serve(shard, epoch);
                }
                Ok(epoch)
            }
            LeaseOutcome::Rejected { .. } => bail!("somebody else has its lease"),
        }
    }

    /// What 0.9.1's statement would do to a marked lease that its last owner
    /// gave back by clearing the owner: take it, and leave the mark alone.
    async fn take_cleared(
        &self,
        shard: ShardId,
        endpoint: String,
    ) -> anyhow::Result<Option<LeaseOutcome>> {
        let free = self
            .store
            .list_bundle_leases()
            .await?
            .into_iter()
            .find(|lease| lease.bundle_id == shard && lease.is_marked() && lease.is_free());
        let Some(lease) = free else {
            return Ok(None);
        };
        let epoch = ShardEpoch(lease.epoch.0 + 1);
        let duration = self
            .store
            .bundle_lease_duration()
            .ok_or_else(|| anyhow!("the store grants leases for a duration"))?;
        self.store
            .seed_lease(BundleLease {
                owner_node_id: Some(self.id.to_string()),
                epoch,
                lease_until: tokeira_clock::Clock::now(&SimClock) + duration,
                node_endpoint: Some(endpoint),
                ..lease
            })
            .await;
        Ok(Some(LeaseOutcome::Acquired { epoch }))
    }
}

/// What the membership client drives.
#[derive(Debug)]
struct Shards {
    node: OldNode,
    /// Whether the node has said that it was refused a shard.
    refused: AtomicBool,
}

#[async_trait]
impl membership::MembershipShardLifecycle for Shards {
    async fn acquire_shard(&self, shard: ShardId) -> anyhow::Result<ShardEpoch> {
        let taken = self.node.take(shard).await;
        if taken.is_err() && !self.refused.swap(true, Ordering::Relaxed) {
            observe(
                &self.node.trace,
                format!("{} is refused shard {}", self.node.host, shard.0),
            );
        }
        taken
    }

    /// The release first and the local drop after it, as
    /// `crates/tokeira-runtime/src/runtime/membership.rs:395-412 @ v0.9.1`.
    async fn relinquish_shard(&self, shard: ShardId) -> anyhow::Result<()> {
        let Some(epoch) = self.node.epoch_of(shard) else {
            return Ok(());
        };
        let released = self
            .node
            .store
            .previous_lease_repository()
            .relinquish_bundle(shard, self.node.id.to_string(), epoch)
            .await?;
        if matches!(released, LeaseOutcome::Acquired { .. }) {
            self.node.drop_shard(shard);
        }
        Ok(())
    }

    fn heartbeat_inputs(&self, _: u32, _: f32) -> membership::HeartbeatInputs {
        membership::HeartbeatInputs::from_shard_owner(
            &self
                .node
                .owner
                .read()
                .unwrap_or_else(PoisonError::into_inner),
            RuntimeDrainState::Active,
        )
    }
}

/// The controller hands out no budget, and an in-memory store needs none.
#[derive(Debug)]
struct NoBudget;

#[async_trait]
impl membership::ConnectionBudgetApplier for NoBudget {
    async fn apply_budget(&self, _: f64, _: u64, _: u32) -> anyhow::Result<()> {
        Ok(())
    }

    fn available_connections(&self) -> u32 {
        10
    }
}
