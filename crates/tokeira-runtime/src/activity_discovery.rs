//! Read-only activity discovery at queue homes, across every execution home.
//!
//! Every worker version shares a family cursor and fixed eligibility cutoff.
//! Skips advance that cursor; capacity and demand pauses preserve it. The common
//! discovery scheduler owns the node's query slots, rather than one pool per kind.

#[cfg(any(test, feature = "test-support"))]
use tokeira_storage::test_hooks::{HintGate, Rediscovery, ResourceKey};

use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    num::NonZeroU32,
    sync::{Arc, Mutex, RwLock},
};

use anyhow::Result;
use async_trait::async_trait;
use time::OffsetDateTime;
use tokeira_clock::Clock;
use tokeira_kernel::LoadedRun;
use tokeira_storage::{
    ActivityDiscoveryRange, ActivityDispatchPage, ActivityDispatchPosition, ActivityDispatchRow,
    DispatchableActivityTask, RunRepository, derive_activity_dispatch,
};
use tokeira_types::{
    NamespaceId, QueueKey, ShardEpoch, ShardId, TaskQueueName, execution_home_bundle,
};
use tokio::{sync::Notify, time::Instant};
use tokio_util::sync::CancellationToken;

use crate::{
    InMemoryActivityBroker,
    deployment_registry::DeploymentRegistry,
    discovery::{
        DISCOVERY_PERIOD, IDLE_CAPACITY, IDLE_GRACE, PAGE_SIZE, PASS_ADMISSIONS, QueueHome,
        SliceOutcome,
    },
    errors::NotShardOwner,
    runtime::workflow_task::route_activity_task_queue,
    shard::ShardOwner,
};

const ACTIVE_CAPACITY: usize = 4_096;

#[cfg(test)]
#[path = "activity_discovery/activity_queue_home_retirement_tests.rs"]
mod activity_queue_home_retirement_tests;
#[cfg(test)]
mod tests;

/// A queue home has no permit for another active activity family. Existing
/// polls remain registered; the edge maps this retryable refusal to RESOURCE_EXHAUSTED.
#[derive(Debug, thiserror::Error)]
#[error("activity queue-home demand capacity exhausted; retry poll")]
pub struct ActivityDemandCapacity;

pub(crate) struct ActivityDiscovery<R> {
    pub(crate) source: Arc<ActivitySource<R>>,
    pub(crate) registry: ActivityDiscoveryRegistry,
    pub(crate) broker: InMemoryActivityBroker,
    /// Judges activity dispatch deadlines; the runtime's clock.
    pub(crate) clock: Arc<dyn Clock>,
}

impl<R: RunRepository + 'static> ActivityDiscovery<R> {
    /// Admit at most one slice to the shared node scheduler. Rotating families
    /// there, and FIFO turns here, prevents either task kind monopolizing slots.
    pub(crate) fn try_spawn(
        &self,
        slices: &mut tokio::task::JoinSet<()>,
        cancel: &CancellationToken,
        now: Instant,
        shutdown: Option<&crate::RuntimeShutdownHandle>,
    ) -> bool {
        let Some((key, home, mut pass)) = self.registry.select(now, self.clock.now()) else {
            return false;
        };
        let source = self.source.clone();
        let registry = self.registry.clone();
        let broker = self.broker.clone();
        let cancel = cancel.clone();
        let retired = pass.cancel.clone();
        let clock = self.clock.clone();
        #[cfg(feature = "test-support")]
        let scheduled = shutdown.as_ref().is_some_and(|owner| owner.is_scheduled());
        let task = async move {
            let outcome = crate::scheduled_select::scheduled_select! { scheduled;
                _ = cancel.cancelled() => SliceOutcome::Cancelled,
                _ = retired.cancelled() => SliceOutcome::Cancelled,
                _ = home.cancel.cancelled() => SliceOutcome::Cancelled,
                result = run_slice_at(source.as_ref(), &registry, &broker, &key, &home, &mut pass, clock.as_ref()) => match result {
                    Ok(outcome) => outcome,
                    Err(error) => { tracing::warn!(?error, "activity discovery page failed; next pass starts at head"); SliceOutcome::Complete }
                }
            };
            registry.complete(&key, outcome, pass, Instant::now());
        };
        if let Some(shutdown) = shutdown {
            shutdown.spawn_in(slices, task);
        } else {
            slices.spawn(task);
        }
        true
    }
}

/// Narrow read-only seam also used by adversarial traversal fixtures.
#[async_trait]
pub(crate) trait ActivityDiscoverySource: Send + Sync {
    async fn page(
        &self,
        range: &ActivityDiscoveryRange,
        cutoff: OffsetDateTime,
        after: Option<ActivityDispatchPosition>,
        limit: NonZeroU32,
    ) -> Result<ActivityDispatchPage>;
    async fn resolve(&self, row: &ActivityDispatchRow) -> Result<Option<DispatchableActivityTask>>;
    async fn resolve_offer(
        &self,
        row: &ActivityDispatchRow,
        now: OffsetDateTime,
    ) -> Result<Option<crate::ActivityQueueOffer>> {
        Ok(self
            .resolve(row)
            .await?
            .map(|task| crate::ActivityQueueOffer {
                task,
                execution_home: row.execution_home,
                dispatch_at: row.dispatch_at,
                expires_at: tokeira_kernel::deadline_after(now, time::Duration::seconds(5)),
            }))
    }
}

pub(crate) struct ActivitySource<R> {
    pub(crate) repo: Arc<R>,
    pub(crate) registry: Arc<RwLock<Option<DeploymentRegistry>>>,
    pub(crate) owner: Arc<RwLock<ShardOwner>>,
}

#[async_trait]
impl<R: RunRepository + 'static> ActivityDiscoverySource for ActivitySource<R> {
    async fn page(
        &self,
        range: &ActivityDiscoveryRange,
        cutoff: OffsetDateTime,
        after: Option<ActivityDispatchPosition>,
        limit: NonZeroU32,
    ) -> Result<ActivityDispatchPage> {
        self.repo
            .list_activity_dispatch_page(range, cutoff, after, limit)
            .await
    }

    async fn resolve(&self, row: &ActivityDispatchRow) -> Result<Option<DispatchableActivityTask>> {
        Ok(self.resolved(row).await?.map(|(_, task)| task))
    }
    async fn resolve_offer(
        &self,
        row: &ActivityDispatchRow,
        now: OffsetDateTime,
    ) -> Result<Option<crate::ActivityQueueOffer>> {
        let Some((state, task)) = self.resolved(row).await? else {
            return Ok(None);
        };
        let Some(activity) = state.activities.get(&task.activity_id) else {
            return Ok(None);
        };
        Ok(
            crate::ActivityQueueOffer::from_state(&state, activity, row.execution_home, now).map(
                |mut offer| {
                    offer.task = task;
                    offer.dispatch_at = row.dispatch_at;
                    offer
                },
            ),
        )
    }
}
impl<R: RunRepository + 'static> ActivitySource<R> {
    async fn resolved(
        &self,
        row: &ActivityDispatchRow,
    ) -> Result<Option<(tokeira_kernel::WorkflowState, DispatchableActivityTask)>> {
        let LoadedRun::Existing(state) = tokeira_storage::read_probe::scope(
            "activity-discovery/resolve",
            self.repo.load_run(row.incarnation.run_key),
        )
        .await?
        else {
            return Ok(None);
        };
        let count = self
            .owner
            .read()
            .expect("shard owner lock poisoned")
            .shard_count();
        let home = execution_home_bundle(
            state.namespace_id.0.as_bytes(),
            state.workflow_id.0.as_bytes(),
            count,
        );
        let desired = derive_activity_dispatch(&state, home)?;
        if desired.get(&row.key) != Some(row) {
            return Ok(None);
        }
        let registry = self
            .registry
            .read()
            .expect("deployment registry lock poisoned")
            .clone();
        let (queue, dispatch_revision) = route_activity_task_queue(
            registry.as_ref(),
            &state,
            row.queue.clone(),
            row.dispatch_revision,
        )
        .await?;
        // Discovery never evaluates a mutating workflow rule. Even a newly
        // matching rule must reach the owner, whose fenced start applies it.
        let task = DispatchableActivityTask {
            queue,
            dispatch_revision,
            ..row.task()
        };
        Ok(Some((state, task)))
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) struct RangeKey {
    family: QueueKey,
    home: ShardId,
    generation: u64,
}

#[derive(Debug)]
pub(crate) struct ActivityPass {
    registration: u64,
    pub(crate) cancel: CancellationToken,
    cutoff: OffsetDateTime,
    after: Option<ActivityDispatchPosition>,
}

#[derive(Debug)]
struct Registration {
    id: u64,
    cancel: CancellationToken,
    demands: HashMap<QueueKey, usize>,
    home: QueueHome,
    last_used: Instant,
    next_slice: Instant,
    turn: u64,
    pass: Option<ActivityPass>,
    running: bool,
    capacity_blocked: bool,
}

#[derive(Debug, Default)]
struct RegistryState {
    acquisitions: BTreeMap<(ShardId, u64), QueueHome>,
    ranges: HashMap<RangeKey, Registration>,
    turn: u64,
}

#[derive(Clone, Debug, Default)]
pub(crate) struct ActivityDiscoveryRegistry {
    #[cfg(any(test, feature = "test-support"))]
    hint_gate: Option<Arc<dyn HintGate>>,
    #[cfg(test)]
    pub(crate) test_gate: Arc<crate::discovery::test_gate::TestPassGate>,
    state: Arc<Mutex<RegistryState>>,
    pub(crate) wake: Arc<Notify>,
    pub(crate) retirement_wake: Arc<Notify>,
}

#[derive(Debug)]
pub(crate) struct ActivityPollDemand {
    registry: ActivityDiscoveryRegistry,
    key: RangeKey,
    registration: u64,
    queue: QueueKey,
}

impl Drop for ActivityPollDemand {
    fn drop(&mut self) {
        let mut state = self
            .registry
            .state
            .lock()
            .expect("activity discovery lock poisoned");
        if let Some(entry) = state.ranges.get_mut(&self.key)
            && entry.id == self.registration
        {
            if let Some(count) = entry.demands.get_mut(&self.queue) {
                *count -= 1;
                if *count == 0 {
                    entry.demands.remove(&self.queue);
                }
            }
            entry.last_used = Instant::now();
        }
        // Enforce the idle bound on the drop itself, including a burst that
        // finishes before the scheduler next runs. Cancelling the registration
        // also invalidates its ready offers and outstanding page reservations.
        loop {
            let idle: Vec<_> = state
                .ranges
                .iter()
                .filter(|(key, entry)| {
                    key.home == self.key.home
                        && key.generation == self.key.generation
                        && entry.demands.is_empty()
                })
                .collect();
            if idle.len() <= IDLE_CAPACITY {
                break;
            }
            let oldest = idle
                .into_iter()
                .min_by_key(|(_, entry)| (entry.last_used, entry.turn))
                .map(|(key, _)| key.clone())
                .expect("overfull idle registry has an oldest entry");
            if let Some(entry) = state.ranges.remove(&oldest) {
                entry.cancel.cancel();
            }
        }
        drop(state);
        tokeira_storage::notify_hint!(
            self.registry.hint_gate.as_ref(),
            self.registry.wake,
            notify_one,
            "activity_discovery_demand",
            ResourceKey::Named {
                domain: "component".into(),
                key: "activity_discovery".into()
            },
            vec![ResourceKey::Queue(self.queue.clone())],
            Rediscovery::Pass("DiscoveryPass::run_once".into())
        );
    }
}

impl ActivityDiscoveryRegistry {
    /// Attach before cloning so child producers inherit only this stack's gate.
    #[cfg(feature = "test-support")]
    pub(crate) fn with_hint_gate(mut self, gate: Option<Arc<dyn HintGate>>) -> Self {
        self.hint_gate = gate;
        self
    }

    /// Include demand-only acquisitions even when no offer has been retained.
    pub(crate) fn acquisitions(&self) -> Vec<QueueHome> {
        self.state
            .lock()
            .expect("activity discovery lock poisoned")
            .acquisitions
            .values()
            .cloned()
            .collect()
    }

    /// Called under the broker lock so pages and offers lose admission together.
    /// Registry operations release their lock before awaiting the broker, keeping
    /// the broker-to-registry lock order free of a reverse dependency.
    pub(crate) fn retire_acquisition(&self, home: &QueueHome) -> bool {
        let mut state = self.state.lock().expect("activity discovery lock poisoned");
        let removed = state
            .acquisitions
            .remove(&(home.id, home.generation))
            .is_some();
        state.ranges.retain(|key, entry| {
            let remove = key.home == home.id && key.generation == home.generation;
            if remove {
                entry.cancel.cancel();
            }
            !remove
        });
        removed
    }

    /// Coalesce registration changes and failed matches with the existing pass.
    /// Never reset its cursor: repeated notifications must not starve its tail.
    pub(crate) fn wake_family(&self, queue: &QueueKey, now: Instant) {
        let mut state = self.state.lock().expect("activity discovery lock poisoned");
        for (key, entry) in &mut state.ranges {
            if key.family.namespace_id == queue.namespace_id
                && key.family.task_queue == queue.task_queue
                && !entry.running
                && !entry.capacity_blocked
            {
                entry.next_slice = now;
            }
        }
        drop(state);
        tokeira_storage::notify_hint!(
            self.hint_gate.as_ref(),
            self.wake,
            notify_one,
            "activity_discovery_demand",
            ResourceKey::Named {
                domain: "component".into(),
                key: "activity_discovery".into()
            },
            vec![ResourceKey::Queue(queue.clone())],
            Rediscovery::Pass("DiscoveryPass::run_once".into())
        );
    }

    /// The namespace's activity queues with a poll here, whatever its version.
    pub(crate) fn polled_task_queues(&self, namespace_id: NamespaceId) -> BTreeSet<TaskQueueName> {
        let state = self.state.lock().expect("activity discovery lock poisoned");
        state
            .ranges
            .iter()
            .filter(|(key, entry)| {
                key.family.namespace_id == namespace_id && !entry.demands.is_empty()
            })
            .map(|(key, _)| key.family.task_queue.clone())
            .collect()
    }

    pub(crate) fn register_poll(
        &self,
        queue: QueueKey,
        home: QueueHome,
        now: Instant,
    ) -> Result<ActivityPollDemand> {
        let family = QueueKey {
            deployment: None,
            build_id: None,
            ..queue.clone()
        };
        let key = RangeKey {
            family,
            home: home.id,
            generation: home.generation,
        };
        let mut state = self.state.lock().expect("activity discovery lock poisoned");
        // Retirement removes registrations under this mutex. Checking here keeps
        // a poll that waited through cleanup from reinstalling the ended scope.
        // The poll is refused as if it had found no home. The epoch isn't known here.
        if !home.valid() {
            return Err(NotShardOwner::local(home.id, ShardEpoch::ZERO).into());
        }
        let already_active = state
            .ranges
            .get(&key)
            .is_some_and(|entry| !entry.demands.is_empty());
        let active = state
            .ranges
            .values()
            .filter(|entry| {
                entry.home.id == home.id
                    && entry.home.generation == home.generation
                    && !entry.demands.is_empty()
            })
            .count();
        if !already_active && active >= ACTIVE_CAPACITY {
            return Err(ActivityDemandCapacity.into());
        }
        state
            .acquisitions
            .entry((home.id, home.generation))
            .or_insert_with(|| {
                tokeira_storage::notify_hint!(
                    self.hint_gate.as_ref(),
                    self.retirement_wake,
                    notify_one,
                    "activity_discovery_retirement",
                    ResourceKey::Shard(home.id),
                    vec![ResourceKey::Shard(home.id)],
                    Rediscovery::Pass("DiscoveryPass::run_once".into())
                );
                home.clone()
            });
        let turn = state.turn;
        state.turn = state
            .turn
            .checked_add(1)
            .expect("activity discovery turn space exhausted");
        let entry = state
            .ranges
            .entry(key.clone())
            .or_insert_with(|| Registration {
                id: turn,
                cancel: CancellationToken::new(),
                demands: HashMap::new(),
                home,
                last_used: now,
                next_slice: now,
                turn,
                pass: None,
                running: false,
                capacity_blocked: false,
            });
        if !entry.demands.contains_key(&queue) && !entry.running {
            // Renewal preserves a partial pass, but the first poll for a version
            // need not wait out the idle period of an exhausted pass: that pass
            // left this version's activities alone. A poll beside another for
            // the same version changes nothing that discovery would find.
            entry.next_slice = now;
        }
        *entry.demands.entry(queue.clone()).or_default() += 1;
        entry.last_used = now;
        let registration = entry.id;
        drop(state);
        tokeira_storage::notify_hint!(
            self.hint_gate.as_ref(),
            self.wake,
            notify_one,
            "activity_discovery_demand",
            ResourceKey::Named {
                domain: "component".into(),
                key: "activity_discovery".into()
            },
            vec![ResourceKey::Queue(queue.clone())],
            Rediscovery::Pass("DiscoveryPass::run_once".into())
        );
        Ok(ActivityPollDemand {
            registry: self.clone(),
            key,
            registration,
            queue,
        })
    }

    fn active(&self, key: &RangeKey, registration: u64) -> bool {
        self.state
            .lock()
            .expect("activity discovery lock poisoned")
            .ranges
            .get(key)
            .is_some_and(|entry| {
                entry.id == registration && !entry.demands.is_empty() && entry.home.valid()
            })
    }

    fn compatible(&self, key: &RangeKey, registration: u64, queue: &QueueKey) -> bool {
        self.state
            .lock()
            .expect("activity discovery lock poisoned")
            .ranges
            .get(key)
            .is_some_and(|entry| {
                entry.id == registration && entry.demands.contains_key(queue) && entry.home.valid()
            })
    }

    pub(crate) fn select(
        &self,
        now: Instant,
        cutoff: OffsetDateTime,
    ) -> Option<(RangeKey, QueueHome, ActivityPass)> {
        #[cfg(test)]
        if self.test_gate.is_held() {
            return None;
        }
        let mut state = self.state.lock().expect("activity discovery lock poisoned");
        let key = state
            .ranges
            .iter()
            .filter(|(_, entry)| {
                !entry.running
                    && !entry.demands.is_empty()
                    && entry.home.valid()
                    && now >= entry.next_slice
            })
            .min_by_key(|(_, entry)| entry.turn)
            .map(|(key, _)| key.clone())?;
        let turn = state.turn;
        state.turn = state
            .turn
            .checked_add(1)
            .expect("activity discovery turn space exhausted");
        let entry = state
            .ranges
            .get_mut(&key)
            .expect("selected activity range exists");
        entry.running = true;
        entry.turn = turn;
        let pass = entry.pass.take().unwrap_or_else(|| ActivityPass {
            registration: entry.id,
            cancel: entry.cancel.clone(),
            cutoff,
            after: None,
        });
        Some((key, entry.home.clone(), pass))
    }

    pub(crate) fn complete(
        &self,
        key: &RangeKey,
        outcome: SliceOutcome,
        pass: ActivityPass,
        now: Instant,
    ) {
        let mut state = self.state.lock().expect("activity discovery lock poisoned");
        if let Some(entry) = state.ranges.get_mut(key)
            && entry.id == pass.registration
        {
            entry.running = false;
            entry.capacity_blocked = outcome == SliceOutcome::Capacity;
            entry.pass = matches!(
                outcome,
                SliceOutcome::Yield | SliceOutcome::Idle | SliceOutcome::Capacity
            )
            .then_some(pass);
            entry.next_slice = if outcome == SliceOutcome::Yield || outcome == SliceOutcome::Idle {
                now
            } else {
                now + DISCOVERY_PERIOD
            };
        }
        #[cfg(test)]
        if outcome == SliceOutcome::Complete {
            self.test_gate.completed();
        }
    }

    pub(crate) fn capacity_returned(&self, now: Instant) {
        for entry in self
            .state
            .lock()
            .expect("activity discovery lock poisoned")
            .ranges
            .values_mut()
        {
            if entry.capacity_blocked {
                entry.next_slice = now;
            }
        }
    }

    pub(crate) fn retire(&self, now: Instant) -> Vec<(QueueHome, QueueKey)> {
        let mut state = self.state.lock().expect("activity discovery lock poisoned");
        let mut idle: HashMap<(ShardId, u64), Vec<(Instant, u64, RangeKey)>> = HashMap::new();
        for (key, entry) in &state.ranges {
            if entry.demands.is_empty() {
                idle.entry((key.home, key.generation)).or_default().push((
                    entry.last_used,
                    entry.turn,
                    key.clone(),
                ));
            }
        }
        let mut evict = std::collections::HashSet::new();
        for entries in idle.values_mut() {
            entries.sort_by_key(|(at, turn, _)| (*at, *turn));
            for (_, _, key) in entries
                .iter()
                .take(entries.len().saturating_sub(IDLE_CAPACITY))
            {
                evict.insert(key.clone());
            }
        }
        let mut gone: Vec<_> = state
            .ranges
            .extract_if(|key, entry| {
                !entry.home.valid()
                    || (entry.demands.is_empty()
                        && (now.duration_since(entry.last_used) >= IDLE_GRACE
                            || evict.contains(key)))
            })
            .collect();
        // In one order, as the workflow registry does it.
        gone.sort_by_key(|(_, entry)| entry.id);
        for (_, entry) in &gone {
            entry.cancel.cancel();
        }
        let mut retired: Vec<_> = gone
            .into_iter()
            .map(|(key, entry)| (entry.home, key.family))
            .collect();
        retired.sort_by(|(a, qa), (b, qb)| {
            (a.id, a.generation, qa.namespace_id, &qa.task_queue.0).cmp(&(
                b.id,
                b.generation,
                qb.namespace_id,
                &qb.task_queue.0,
            ))
        });
        retired
    }
}

pub(crate) async fn run_slice_at<S: ActivityDiscoverySource>(
    source: &S,
    registry: &ActivityDiscoveryRegistry,
    broker: &InMemoryActivityBroker,
    key: &RangeKey,
    home: &QueueHome,
    pass: &mut ActivityPass,
    clock: &dyn Clock,
) -> Result<SliceOutcome> {
    let mut reservation = broker
        .reserve_offers(home, &key.family, PASS_ADMISSIONS)
        .await;
    reservation.cancel = pass.cancel.clone();
    if reservation.remaining() == 0 {
        return Ok(SliceOutcome::Capacity);
    }
    let range = ActivityDiscoveryRange {
        namespace_id: key.family.namespace_id,
        queue_name: key.family.task_queue.clone(),
    };
    let page = source
        .page(
            &range,
            pass.cutoff,
            pass.after,
            NonZeroU32::new(PAGE_SIZE).expect("nonzero activity page"),
        )
        .await?;
    for candidate in page.candidates {
        if !home.valid() || pass.cancel.is_cancelled() {
            return Ok(SliceOutcome::Cancelled);
        }
        if !registry.active(key, pass.registration) {
            return Ok(SliceOutcome::Idle);
        }
        // Payload/hydration failures belong to this row. Its physical position
        // still advances, so an unreadable prefix cannot hide healthy later work.
        let resolved = match candidate.row {
            Ok(row) if range.matches(&row) => {
                if broker.contains_activity_task(&row.task()).await {
                    None
                } else {
                    match source.resolve_offer(&row, clock.now()).await {
                        Ok(task) => task,
                        Err(error) => {
                            tracing::warn!(?error, "activity discovery candidate failed");
                            None
                        }
                    }
                }
            }
            Ok(_) => None,
            Err(error) => {
                tracing::warn!(?error, "activity discovery row decode failed");
                None
            }
        };
        if !home.valid() || pass.cancel.is_cancelled() {
            return Ok(SliceOutcome::Cancelled);
        }
        if !registry.active(key, pass.registration) {
            return Ok(SliceOutcome::Idle);
        }
        if let Some(task) = resolved
            && registry.compatible(key, pass.registration, &task.task.queue)
        {
            match broker
                .admit_activity_offer(
                    task,
                    Some(home),
                    crate::workflow_offers::OfferSource::Discovered,
                    clock.now(),
                    Some(&mut reservation),
                )
                .await
            {
                crate::ActivityOfferOutcome::Full => return Ok(SliceOutcome::Capacity),
                crate::ActivityOfferOutcome::NotHome => return Ok(SliceOutcome::Cancelled),
                crate::ActivityOfferOutcome::Expired
                | crate::ActivityOfferOutcome::NotDue
                | crate::ActivityOfferOutcome::Admitted
                | crate::ActivityOfferOutcome::Known => {}
            }
        }
        pass.after = Some(candidate.position);
        if reservation.remaining() == 0 {
            return Ok(SliceOutcome::Yield);
        }
    }
    pass.after = page.last_examined.or(pass.after);
    Ok(if page.exhausted {
        SliceOutcome::Complete
    } else {
        SliceOutcome::Yield
    })
}

#[cfg(test)]
pub(crate) async fn run_slice<S: ActivityDiscoverySource>(
    source: &S,
    registry: &ActivityDiscoveryRegistry,
    broker: &InMemoryActivityBroker,
    key: &RangeKey,
    home: &QueueHome,
    pass: &mut ActivityPass,
) -> Result<SliceOutcome> {
    let clock = FixedClock(pass.cutoff);
    run_slice_at(source, registry, broker, key, home, pass, &clock).await
}

#[cfg(test)]
#[derive(Debug)]
struct FixedClock(OffsetDateTime);
#[cfg(test)]
impl Clock for FixedClock {
    fn now(&self) -> OffsetDateTime {
        self.0
    }
}
