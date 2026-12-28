//! Controller observations over the fleet's own store. Override a single
//! condition of a snapshot without changing the leases that the runtimes renew.

use anyhow::Result;
use tokeira_storage::{
    ClaimHolder, FailedTake, FinishWrite, GenerationAdvanceResult, NodeSighting, SightingWrite,
    TakeFailure, UpgradeRows,
};
use tokeira_types::GenerationCounter;
use tracing_subscriber::{Layer, layer::SubscriberExt as _};

use super::*;

#[derive(Default, Clone, Copy)]
pub(super) enum Block {
    #[default]
    None,
    Failing,
    Free,
    Claim,
}

#[derive(Default)]
pub(super) struct Control {
    pub(super) commits: Mutex<Vec<Instant>>,
    pub(super) block: Mutex<Block>,
    pub(super) lose_reply: Mutex<bool>,
}

struct Store {
    inner: InMemoryStore,
    control: Arc<Control>,
}

impl Control {
    pub(super) fn start(self: &Arc<Self>, fleet: &Fleet, address: &Address) -> Arc<Controller> {
        let inner = fleet.store.clone().with_own_lease_faults();
        let control = Arc::new(Store {
            inner: inner.clone(),
            control: self.clone(),
        });
        let controller = Controller::with_control(inner, SHARDS, PLACEMENT_INTERVAL, control);
        address.lead_to(&controller);
        controller
    }
}

#[async_trait]
impl ControlRepository for Store {
    async fn upgrade_rows(&self) -> Result<UpgradeRows> {
        let mut rows = self.inner.upgrade_rows().await?;
        match *lock(&self.control.block) {
            Block::None => {}
            Block::Failing => rows.failures.push(TakeFailure {
                shard: ShardId(0),
                node_id: rows.sightings[0].node_id,
                failed_at: rows.now,
                error: "failed recovery".into(),
            }),
            Block::Free => rows.leases[0].lease_until = rows.now,
            Block::Claim => {
                rows.claim = Some(ClaimHolder {
                    claim_name: "tokeirad-owner",
                    owner_id: "standalone".into(),
                    expires_at: rows.now + time::Duration::MINUTE,
                    wait_until: rows.now + time::Duration::MINUTE,
                })
            }
        }
        Ok(rows)
    }

    async fn record_upgrade_finished(&self) -> Result<FinishWrite> {
        let result = self.inner.record_upgrade_finished().await?;
        if result == FinishWrite::Recorded {
            lock(&self.control.commits).push(Instant::now());
            if std::mem::take(&mut *lock(&self.control.lose_reply)) {
                anyhow::bail!("the connection broke after commit");
            }
        }
        Ok(result)
    }

    async fn record_sighting(
        &self,
        report: &NodeSighting,
        failed: &[FailedTake],
    ) -> Result<SightingWrite> {
        self.inner.record_sighting(report, failed).await
    }

    async fn clear_take_failures(&self, shard: ShardId, owner: IncarnationId) -> Result<()> {
        self.inner.clear_take_failures(shard, owner).await
    }

    async fn forget_old_sightings(&self) -> Result<()> {
        self.inner.forget_old_sightings().await
    }

    async fn current_generation(&self) -> Result<GenerationCounter> {
        self.inner.current_generation().await
    }

    async fn advance_generation(
        &self,
        expected: GenerationCounter,
    ) -> Result<GenerationAdvanceResult> {
        self.inner.advance_generation(expected).await
    }
}

#[derive(Default, Clone)]
pub(super) struct Log(Arc<Mutex<Vec<String>>>);

impl Log {
    pub(super) fn start() -> (Self, tracing::subscriber::DefaultGuard) {
        let log = Self::default();
        let guard =
            tracing::subscriber::set_default(tracing_subscriber::registry().with(log.clone()));
        (log, guard)
    }

    pub(super) fn count(&self, text: &str) -> usize {
        lock(&self.0).iter().filter(|s| s.contains(text)).count()
    }
}

impl<S: tracing::Subscriber> Layer<S> for Log {
    fn on_event(&self, event: &tracing::Event<'_>, _: tracing_subscriber::layer::Context<'_, S>) {
        if event.metadata().target().starts_with("tokeira_controller") {
            event.record(
                &mut |field: &tracing::field::Field, value: &dyn std::fmt::Debug| {
                    if field.name() == "message" {
                        lock(&self.0).push(format!("{value:?}"));
                    }
                },
            );
        }
    }
}
