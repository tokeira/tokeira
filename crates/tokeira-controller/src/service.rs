//! Shared placement-controller state and directive publication.
//!
//! Transport handling lives in `connect_service`; this module owns the stateful
//! operations used by both RPC handlers and the controller's periodic loops.
//! Keeping one served transport implementation prevents membership behavior
//! from diverging between a wired server and an unused protocol twin.

mod progress;
pub(crate) mod routes;

use std::{
    collections::{BTreeSet, HashMap},
    sync::{Arc, Mutex},
    time::Duration,
};

use tokeira_observability::{
    ControllerCasOutcomeLabel, ErrorBiasedSamplingReason, mark_error_biased_sample,
};
use tokeira_storage::{
    ControlRepository, FinishWait, FinishWrite, GenerationAdvanceResult, LeaseRepository,
    MoveStage, StageSeen, UpgradeRows, UpgradeView, finish_wait, stage,
};
use tokeira_types::{IncarnationId, PlacementConfig, ShardId, data_version::own_data_version};
use tokio::{
    sync::{Notify, mpsc, watch},
    task::JoinSet,
    time::Instant,
};
use tonic::Status;

use crate::{
    ControllerConfig, DrainCoordinator, GenerationManager, LiveMembership,
    membership::{ControllerDirective, NodeDrainState, RuntimeHeartbeat, RuntimeRegistration},
    metrics,
    placement::{LapseWatch, compute_desired_placement},
    plan::{self, Shards},
    sightings::Stream,
};

// A 0.9.1 controller drains open streams on shutdown (apps/tokeira-controller/src/main.rs:156-179
// @ v0.9.1). Allow the platform's 120-second stop timeout and another
// 30 seconds for nodes to reconnect before relying on silence here.
const STARTUP: Duration = Duration::from_secs(180);
// Match the store's allowance for two failed reconnects even if the
// last heartbeat never reached it. 0.9.1 keeps its backoff across streams
// (crates/tokeira-runtime/src/membership.rs:205-224 @ v0.9.1).
pub(crate) const OLD_NODE_SILENCE: Duration = Duration::from_secs(120);

// A stream replacement or a failed offer write can hide a recovery.
// Require a full minute of consecutive good observations before the
// irreversible write, even on a controller past its startup delay.
pub(crate) const SERVED_FOR: Duration = Duration::from_secs(60);

// Limit the gap between release and the next snapshot, even when
// the releasing node cannot send another heartbeat.
const MOVING_INTERVAL: Duration = Duration::from_millis(250);
// After eight fast passes the planned controller may have disappeared.
// Stop voluntary releases and let other controllers offer locally too.
const OFFER_LOCALLY_AFTER: Duration = Duration::from_secs(2);

// Faster placement intervals don't require more legacy counter writes.
const GENERATION_INTERVAL: Duration = Duration::from_secs(5);

// One normal placement interval gives the next pass or heartbeat
// a chance to make progress even if the previous call never answers.
pub(crate) const STORE_TIMEOUT: Duration = Duration::from_secs(5);

// Recent capacity expires in ten seconds. Bound the shutdown cost of removing
// it early across all streams, even if the store is down.
const FINAL_WRITES: Duration = Duration::from_secs(1);

/// A timeout takes the repository error path. A write may already have committed.
pub(crate) async fn store_call<T>(
    call: impl Future<Output = anyhow::Result<T>>,
) -> anyhow::Result<T> {
    tokio::time::timeout(STORE_TIMEOUT, call)
        .await
        .map_err(|_| anyhow::anyhow!("controller store call exceeded {STORE_TIMEOUT:?}"))?
}

#[derive(Debug)]
struct Work {
    /// When the head start began that the other controllers get before an
    /// ask. `None` if the next work has to give them a new one.
    since: Option<Instant>,
    last: Instant,
}

#[derive(Debug, Default)]
pub(crate) struct PlacementMemory {
    pub(crate) seen: StageSeen,
    at: Option<time::OffsetDateTime>,
    served_since: Option<Instant>,
    pub(crate) prepared: bool,
    pub(crate) claimed: bool,
    pub(crate) read_outage_deadline: Option<Instant>,
    failing: BTreeSet<ShardId>,
    watch: LapseWatch,
    next_routes: routes::NextOwners,
    progress: progress::Progress,
    offers: plan::OfferWatch,
    failures: plan::FailureWatch,
    refused: BTreeSet<ShardId>,
    free_since: HashMap<ShardId, Instant>,
    work: Option<Work>,
    pub(crate) last_plan: plan::Plan,
    unplaced: bool,
    generation_at: Option<Instant>,
    retry_at: Option<Instant>,
    /// A stream has ended since the last pass began to read the store.
    stream_ended: bool,
}

impl PlacementMemory {
    fn needs_fast_pass(&self, normal: Duration) -> bool {
        // The pass that runs now may have read the store before the node gave up its
        // shards, and may be the last of the fast ones.
        if self.stream_ended {
            return true;
        }
        self.seen.stage != MoveStage::Finished
            && self
                .work
                .as_ref()
                .is_some_and(|work| work.last.elapsed() < normal.saturating_mul(2))
    }

    /// Take the asks out of the plan until the other controllers have had
    /// time to see that there is work. Only a pass that has read the store
    /// gets here, so a call without work means that there is none.
    fn observe_work(&mut self, shards: &Shards, normal: Duration, now: Instant) {
        if self.seen.stage == MoveStage::Finished {
            self.work = None;
            return;
        }
        if self.last_plan.asks.is_empty()
            && self.free_since.is_empty()
            && self.failing.is_empty()
            && shards.pending.is_empty()
        {
            // The others may not have seen the work before this pause. A
            // shard that is free for half a second falls between two of
            // their normal passes. They are then still that slow, so the
            // next ask has to give them a whole head start.
            if let Some(work) = &mut self.work
                && now.duration_since(work.last) >= normal
            {
                work.since = None;
            }
            return;
        }
        let work = self.work.get_or_insert(Work {
            since: None,
            last: now,
        });
        // Reads that failed don't say whether the work was gone. While the
        // store is slow, the wait before a pass, a read that fails and a
        // slow one after it take almost this long together. If such a gap
        // began the head start again, it would never end, and no shard would
        // move. A shorter normal interval doesn't make those reads any faster.
        let two_slow_reads = normal.max(STORE_TIMEOUT).saturating_mul(2);
        if now.duration_since(work.last) >= two_slow_reads.saturating_add(MOVING_INTERVAL) {
            work.since = None;
        }
        work.last = now;
        // An ask alone takes an owner away. Give the other controllers
        // a whole normal interval to see the shared work and switch to
        // fast passes, plus a second for their reads. Keep that head
        // start across short gaps between batches of releases.
        let since = *work.since.get_or_insert(now);
        if now.duration_since(since) < normal.saturating_add(Duration::from_secs(1)) {
            self.last_plan.asks.clear();
        }
    }

    pub(crate) fn waiting_for_node(&self) -> bool {
        self.unplaced && self.seen.stage == tokeira_storage::MoveStage::Waiting
    }

    fn apply(
        &mut self,
        rows: &UpgradeRows,
        shards: u32,
        duration: Option<Duration>,
        membership: &LiveMembership,
        pass: Pass,
    ) -> Option<(Shards, BTreeSet<ShardId>, UpgradeView)> {
        // Registration and the loop can finish their reads in either order.
        // Replaying a pre-recording view could send a shard to an old node
        // and would also move the lapse watch back to an earlier lease.
        if self.at.is_some_and(|last| rows.now < last) {
            return None;
        }
        let view = UpgradeView::new(rows, shards);
        let from = self.seen.stage;
        self.seen = StageSeen {
            stage: stage(&view, &self.seen, rows.now),
            old_nodes: view.old_nodes,
        };
        self.at = Some(rows.now);
        self.prepared = rows.prepared;
        self.claimed = view.claim.is_some();
        self.failing = view.failing.iter().map(|failure| failure.shard).collect();
        let now = Instant::now();
        tokeira_storage::metrics::record_upgrade_view(&view);
        if matches!(
            finish_wait(&view, rows.now),
            Some(FinishWait::Shards | FinishWait::Recovering)
        ) {
            self.served_since = None;
        } else {
            self.served_since.get_or_insert(now);
        }
        self.progress.observe(
            &view,
            rows,
            membership,
            from,
            self.seen.stage,
            self.served_since,
        );
        let lapsed = self.watch.observe(&rows.leases, now, duration);
        let mut shards = Shards::new(&rows.leases, shards, &lapsed);
        self.offers.observe(rows, membership, &mut shards, now);
        self.failures.observe(rows, &mut shards, now);
        self.free_since.retain(|s, _| shards.free.contains_key(s));
        let mut overdue = BTreeSet::new();
        for &shard in shards.free.keys() {
            let since = *self.free_since.entry(shard).or_insert(now);
            if now.duration_since(since) >= OFFER_LOCALLY_AFTER {
                overdue.insert(shard);
            }
        }
        // Refusing two low-numbered shards must not make their wakes
        // alternate forever. Leave them out of both allocation passes
        // until a regular tick, without resetting the free-shard timer.
        if pass == Pass::Tick {
            self.refused.clear();
        }
        // Waiting still places free shards on older nodes, and a mark
        // permanently rules those nodes out. Preserve that stage and the
        // routes of serving owners, but give neither release work to take
        // or give up while a standalone writer can still commit.
        if self.claimed {
            shards.free.clear();
            self.last_plan = plan::Plan::default();
            self.retry_at = None;
            return Some((shards, overdue, view));
        }
        self.retry_at =
            plan::next_retry(&view, &shards, rows.now).and_then(|delay| now.checked_add(delay));
        let free = shards.free.len();
        shards.free.retain(|s, _| !self.refused.contains(s));
        let pause_asks = !overdue.is_empty() || shards.free.len() != free;
        self.last_plan = plan::compute(rows, &view, self.seen.stage, &shards, pause_asks);
        Some((shards, overdue, view))
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Pass {
    Registration,
    Wake,
    Tick,
}

#[derive(Default)]
pub(crate) struct Reservations {
    tasks: JoinSet<(IncarnationId, Option<Instant>)>,
    busy: HashMap<IncarnationId, tokio::task::AbortHandle>,
    failed: HashMap<IncarnationId, Instant>,
}

impl Reservations {
    fn reap(&mut self) {
        while let Some(result) = self.tasks.try_join_next() {
            match result {
                Ok((id, failure)) => {
                    self.busy.remove(&id);
                    if let Some(at) = failure {
                        self.failed.insert(id, at);
                    } else {
                        self.failed.remove(&id);
                    }
                }
                Err(error) => {
                    self.busy.retain(|_, task| task.id() != error.id());
                    tracing::warn!(%error, "reservation stopped unexpectedly");
                }
            }
        }
        // Give a blocked channel or row one offer interval to recover.
        // Keep it as a last resort if nobody else has a place.
        self.failed.retain(|_, at| at.elapsed() < plan::OFFER_LIMIT);
    }

    pub(crate) fn busy(&self, id: IncarnationId) -> bool {
        self.busy.contains_key(&id)
    }

    pub(crate) fn delayed(&self, id: IncarnationId) -> bool {
        self.failed.contains_key(&id)
    }
}

/// Shared controller state used by the served Connect/gRPC implementation and
/// its periodic placement loop.
///
/// The controller budgets no DSQL connections: the engine manages them itself,
/// so no connection-budget directive is ever queued on a membership stream.
#[derive(Clone)]
pub struct PlacementControllerState {
    pub config: ControllerConfig,
    pub leases: Arc<dyn LeaseRepository>,
    pub generation: GenerationManager,
    pub membership: Arc<tokio::sync::RwLock<LiveMembership>>,
    pub drain: Arc<tokio::sync::RwLock<DrainCoordinator>>,
    control: Arc<dyn ControlRepository>,
    memory: Arc<Mutex<PlacementMemory>>,
    returned: Arc<Notify>,
    routes: watch::Sender<Option<routes::Publication>>,
    writers: Arc<Mutex<JoinSet<()>>>,
    reservations: Arc<Mutex<Reservations>>,
    normal: Duration,
    started: Instant,
}

impl std::fmt::Debug for PlacementControllerState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PlacementControllerState")
            .field("config", &self.config)
            .finish_non_exhaustive()
    }
}

impl PlacementControllerState {
    /// Both repositories must describe the same store. Placement reads
    /// leases through the control snapshot and uses the lease repository
    /// for the duration that determines when an unchanged row has lapsed.
    pub fn new(
        config: ControllerConfig,
        leases: Arc<dyn LeaseRepository>,
        control: Arc<dyn ControlRepository>,
    ) -> Self {
        Self {
            config,
            leases,
            generation: GenerationManager::new(control.clone()),
            control,
            membership: Arc::new(tokio::sync::RwLock::new(LiveMembership::default())),
            drain: Arc::new(tokio::sync::RwLock::new(DrainCoordinator::default())),
            memory: Arc::default(),
            returned: Arc::default(),
            routes: watch::Sender::new(None),
            writers: Arc::default(),
            reservations: Arc::default(),
            normal: Duration::from_secs(5),
            started: Instant::now(),
        }
    }

    /// Use the process's regular placement interval for both polling and
    /// the wait before asking owners to release. Set before cloning the state.
    pub fn with_placement_interval(mut self, normal: Duration) -> Self {
        self.normal = normal;
        self
    }

    pub(crate) fn start_writer(&self, stream: Arc<Stream>) {
        let mut writers = self.writers.lock().expect("writer set poisoned");
        while let Some(result) = writers.try_join_next() {
            if let Err(error) = result {
                tracing::warn!(%error, "sighting writer stopped unexpectedly");
            }
        }
        writers.spawn(stream.run(
            self.control.clone(),
            self.memory.clone(),
            self.returned.clone(),
        ));
    }

    /// After admissions stop, withdraw capacity in parallel. A stalled
    /// writer cannot delay shutdown for more than the shared deadline.
    pub async fn finish_sightings(&self) {
        let mut writers = std::mem::take(&mut *self.writers.lock().expect("writer set poisoned"));
        let finish = async {
            {
                let membership = self.membership.read().await;
                let mut nodes = membership.nodes().collect::<Vec<_>>();
                nodes.sort_by_key(|node| node.node_id.0);
                for node in nodes {
                    // Shutdown must send UNAVAILABLE. Clean EOF would stop 0.9.1
                    // permanently (crates/tokeira-runtime/src/membership.rs:205-224,291-294 @ v0.9.1).
                    node.stream.end();
                }
            }
            while writers.join_next().await.is_some() {}
        };
        if tokio::time::timeout(FINAL_WRITES, finish).await.is_err() {
            tracing::warn!("timed out withdrawing node capacity on shutdown");
        }
    }

    pub(crate) async fn heartbeat(
        &self,
        node_id: IncarnationId,
        sender: &mpsc::Sender<ControllerDirective>,
        heartbeat: RuntimeHeartbeat,
    ) {
        {
            let mut drain = self.drain.write().await;
            let mut membership = self.membership.write().await;
            // A late frame from a replaced stream must not replenish the
            // replacement's capacity or update its silence deadline.
            if !membership
                .directive_sender(node_id)
                .is_some_and(|current| current.same_channel(sender))
            {
                return;
            }
            drain.record_progress(node_id, heartbeat.drain_state);
            let mut memory = self.memory.lock().expect("placement lock poisoned");
            let released = membership.get(node_id).is_some_and(|node| {
                let owned = &node.heartbeat.owned_bundles;
                if owned.is_empty() || *owned == heartbeat.owned_bundles {
                    return false;
                }
                let remaining = heartbeat.owned_bundles.iter().collect::<BTreeSet<_>>();
                owned.iter().any(|s| !remaining.contains(s))
            });
            // A next owner can already be in the table at the release
            // epoch. Its take must still wake a pass to restore routes
            // dropped by clients that called before recovery finished.
            let serving = {
                let table = self.routes.borrow();
                let unseen = |shard: &ShardId| {
                    memory.free_since.contains_key(shard)
                        || table
                            .as_ref()
                            .and_then(|p| p.table.bundles.get(shard))
                            .is_none_or(|o| o.node_id != node_id)
                };
                heartbeat.serving_bundles.iter().any(unseen)
                    || heartbeat.take_outcomes.iter().any(
                        |o| matches!(o, crate::membership::TakeOutcome::Serves(s) if unseen(s)),
                    )
            };
            let mut refused = false;
            for outcome in &heartbeat.take_outcomes {
                if let crate::membership::TakeOutcome::Refused(shard) = outcome {
                    memory.refused.insert(*shard);
                    refused = true;
                }
            }
            let returned =
                membership.update_heartbeat(node_id, heartbeat, memory.seen.stage, &memory.failing);
            if released
                || serving
                || (returned
                    && (memory.unplaced || refused || memory.seen.stage == MoveStage::Moving))
            {
                self.returned.notify_one();
            }
            metrics::set_membership_nodes_total(membership.nodes().count());
        }
        self.report_draining_nodes().await;
    }

    /// Have the placement loop look at the store now and not at its next regular
    /// tick, because a shard may have become free. The first wake starts a pass, and
    /// all that arrive until that has ended lead to one more.
    ///
    /// While the loop looks every 250 milliseconds, this only makes sure of the next
    /// such look. A pass right after the end of one stream could ask the older nodes
    /// for shards on behalf of a node whose stream ends next. Those would be silent
    /// until another node has places for them.
    pub(crate) fn wake_placement(&self) {
        let mut memory = self.memory.lock().expect("placement lock poisoned");
        if memory.needs_fast_pass(self.normal) {
            memory.stream_ended = true;
        } else {
            self.returned.notify_one();
        }
    }

    /// A single pending wake covers all capacity returned since the last
    /// pass. An idle fleet with no free shards needs only its regular ticks.
    pub async fn place_returned(&self) {
        let retry = self
            .memory
            .lock()
            .expect("placement lock poisoned")
            .retry_at;
        let Some(at) = retry else {
            return self.returned.notified().await;
        };
        tokio::select! {
            () = self.returned.notified() => {}
            () = tokio::time::sleep_until(at) => {
                // Consume the deadline even if the next read fails. Only a
                // new snapshot can schedule another retry without spinning.
                let mut memory = self.memory.lock().expect("placement lock poisoned");
                if memory.retry_at == Some(at) {
                    memory.retry_at = None;
                }
            }
        }
    }

    /// A wake can use a returned place for other shards. Refused shards wait for a tick.
    /// It never moves the generation deadline.
    pub async fn placement_after_wake(&self) -> Result<usize, Status> {
        self.publish(Pass::Wake).await
    }

    #[cfg(test)]
    pub(crate) fn reserving(&self, node: IncarnationId) -> bool {
        self.reservations
            .lock()
            .unwrap()
            .busy
            .get(&node)
            .is_some_and(|task| !task.is_finished())
    }

    #[cfg(test)]
    pub(crate) fn planned_owners(&self) -> std::collections::BTreeMap<ShardId, IncarnationId> {
        self.memory.lock().unwrap().last_plan.next.clone()
    }

    #[cfg(test)]
    pub(crate) fn stage(&self) -> tokeira_storage::MoveStage {
        self.memory
            .lock()
            .expect("placement lock poisoned")
            .seen
            .stage
    }

    /// Stay fast for two regular intervals after the last work so a
    /// short pause between batches cannot leave a released shard waiting.
    pub fn placement_interval(&self) -> Duration {
        let memory = self.memory.lock().expect("placement lock poisoned");
        if memory.needs_fast_pass(self.normal) {
            self.normal.min(MOVING_INTERVAL)
        } else {
            self.normal
        }
    }

    /// Run a regular pass immediately, including retries of failed takes.
    pub async fn placement_pass(&self) -> Result<usize, Status> {
        self.placement_tick(Instant::now()).await
    }

    /// Use the scheduled tick time so neither scheduler jitter nor store
    /// latency makes the next generation update miss its interval. Older
    /// controllers still advance this row and operators monitor its CAS.
    pub async fn placement_tick(&self, started: Instant) -> Result<usize, Status> {
        let delivered = self.publish_desired_placements().await?;
        self.update_generation(started).await;
        Ok(delivered)
    }

    /// Advance the compatibility counter at most once per normal interval.
    /// The process loop can run this independently of the next snapshot.
    pub async fn update_generation(&self, started: Instant) {
        {
            let mut memory = self.memory.lock().expect("placement lock poisoned");
            if memory
                .generation_at
                .is_some_and(|at| started.saturating_duration_since(at) < GENERATION_INTERVAL)
            {
                return;
            }
            memory.generation_at = Some(started);
        }
        let advance = async {
            let current = self
                .generation
                .current_generation()
                .await
                .map_err(|error| Status::internal(error.to_string()))?;
            self.advance_snapshot_generation(current).await
        };
        if let Err(error) = advance.await {
            mark_error_biased_sample(ErrorBiasedSamplingReason::ControllerPlacementError);
            tracing::warn!(%error, "generation update failed after placement");
        }
    }

    /// Suspect and lose the nodes that have gone silent by `now`, so that a
    /// placement decision is made only among nodes still heartbeating.
    fn expire_silent_nodes(&self, membership: &mut LiveMembership, now: Instant) {
        membership.expire_silent_nodes(now, self.config.suspect_after(), self.config.lost_after());
    }

    /// A competing controller can advance the counter first. Return the
    /// generation that won so callers never have to retry a conflict.
    pub async fn advance_snapshot_generation(
        &self,
        expected: tokeira_types::GenerationCounter,
    ) -> Result<tokeira_types::GenerationCounter, Status> {
        let result = match self.generation.advance_generation(expected).await {
            Ok(result) => result,
            Err(err) => {
                metrics::record_generation_cas(ControllerCasOutcomeLabel::Error);
                return Err(Status::internal(err.to_string()));
            }
        };
        match result {
            GenerationAdvanceResult::Advanced(generation) => {
                metrics::record_generation_cas(ControllerCasOutcomeLabel::Success);
                Ok(generation)
            }
            GenerationAdvanceResult::Conflict(generation) => {
                metrics::record_generation_cas(ControllerCasOutcomeLabel::Conflict);
                Ok(generation)
            }
        }
    }

    /// Compute desired placement from durable lease truth and publish one
    /// directive to every connected active runtime.
    ///
    /// This is the controller's periodic step, so it is also where silence is
    /// judged: nodes silent past their bounds leave the active set, and leases
    /// unrenewed for a lease duration are offered, before placement is
    /// computed. A dead node's bundles therefore move once their leases lapse,
    /// whether or not its connection has closed.
    ///
    /// Returns the number of synchronous deliveries. During a move, each
    /// batch of offers waits for its own commit outside the pass.
    pub async fn publish_desired_placements(&self) -> Result<usize, Status> {
        self.publish(Pass::Tick).await
    }

    async fn read_rows(&self) -> anyhow::Result<UpgradeRows> {
        let rows = store_call(self.control.upgrade_rows()).await;
        let mut memory = self.memory.lock().expect("placement lock poisoned");
        if rows.is_ok() {
            // An answer that the tables do not exist is still a good read.
            memory.read_outage_deadline = None;
        } else {
            // No observation can bridge a failed read, including one
            // made for a registration that overlaps the placement loop.
            memory.served_since = None;
            // Another controller can see a full minute of service while
            // this one cannot tell whether it should be writing rows yet.
            memory
                .read_outage_deadline
                .get_or_insert_with(|| Instant::now() + SERVED_FOR);
        }
        rows
    }

    async fn finish(&self, view: &UpgradeView, rows: &UpgradeRows) {
        let now = rows.now;
        if view.finished {
            return;
        }
        let reason = match finish_wait(view, now) {
            Some(FinishWait::Shards | FinishWait::Recovering) => Some(progress::Wait::Shards),
            _ if self.started.elapsed() < STARTUP => Some(progress::Wait::Starting),
            Some(FinishWait::Claim(holder)) => Some(progress::Wait::Claim(holder.owner_id)),
            Some(FinishWait::OldNode { heard }) => {
                let age = Duration::try_from(now - heard).unwrap_or_default();
                // A live node normally has an open stream. Only after the
                // last one falls silent is confirmation the missing step.
                if view.old_nodes == 0
                    && rows.sightings.iter().any(|row| {
                        row.data_version < own_data_version()
                            && row.stream_open
                            && row.heard_at == heard
                    })
                {
                    Some(progress::Wait::OpenNode(age))
                } else {
                    Some(progress::Wait::OldNode(age))
                }
            }
            // A heartbeat may have overtaken this pass or failed to reach the
            // store. Check the registry just before writing, even for lost nodes.
            None => self
                .membership
                .read()
                .await
                .last_old_contact
                .map(|at| at.elapsed())
                .filter(|age| *age < OLD_NODE_SILENCE)
                .map(progress::Wait::OldNode),
        };
        {
            let mut memory = self.memory.lock().expect("placement lock poisoned");
            // A registration can apply a newer view while this pass sends
            // directives. Never finish using the older observation.
            let Some(since) = memory.served_since else {
                return;
            };
            if memory.at != Some(now)
                || since.elapsed() < progress::CONFIRM_SERVICE
                || !memory.progress.ready(reason)
                || since.elapsed() < SERVED_FOR
            {
                return;
            }
        }
        // The first mark required recording the migrations that prevent
        // 0.9.1 from starting (crates/tokeira-storage/src/dsql/schema_compatibility.rs:205-221
        // @ v0.9.1). Concurrent controllers can safely race this one write.
        match store_call(self.control.record_upgrade_finished()).await {
            Ok(FinishWrite::Recorded) => tracing::info!("recorded the end of the upgrade"),
            Ok(FinishWrite::AlreadyFinished) => {}
            Err(error) => {
                tracing::warn!(%error, "could not record the end of the upgrade, will retry on the next placement pass")
            }
        }
    }

    async fn publish(&self, pass: Pass) -> Result<usize, Status> {
        // Before the listing, which can fail: a node that went away while it
        // drained sends no heartbeat, so only this step takes it out.
        self.report_draining_nodes().await;
        // Before the read: a stream that ends during it needs one more pass.
        self.memory
            .lock()
            .expect("placement lock poisoned")
            .stream_ended = false;
        let rows = self
            .read_rows()
            .await
            .map_err(|error| Status::internal(error.to_string()))?;
        let (outbound, view) = {
            let mut membership = self.membership.write().await;
            let Some((mut plan, view)) = self.plan(&mut membership, &rows, pass) else {
                // A registration applied a newer snapshot but sent only
                // its own baseline. The other streams still need this pass.
                self.returned.notify_one();
                return Ok(0);
            };
            membership.retry_drains();
            let mut outbound = Vec::new();
            for node_id in membership.active_node_ids_sorted() {
                let node = membership.get(node_id).expect("active node is registered");
                let desired = plan
                    .directives
                    .remove(&node_id)
                    .expect("each active node has a directive");
                outbound.push((
                    node_id,
                    node.directive_tx.clone(),
                    node.stream.clone(),
                    desired,
                ));
            }
            (outbound, view)
        };
        let delivered = {
            let mut delivered = 0;
            let mut reservations = self.reservations.lock().expect("reservation set poisoned");
            reservations.reap();
            for (id, sender, stream, mut desired) in outbound {
                if reservations.busy.contains_key(&id) {
                    continue;
                }
                // Even a short per-node wait adds up across the fleet. Reserve
                // immediately or let another pass try the unsent offers.
                let mut memory = self.memory.lock().expect("placement lock poisoned");
                // A registration may have seen a claim since this pass planned.
                if memory.claimed {
                    desired = Default::default();
                }
                if memory.seen.stage == MoveStage::Moving && !desired.acquire_bundles.is_empty() {
                    // Every batch uses at least one shard. Cap even obsolete
                    // work from replaced streams at the fleet's shard count.
                    if let Some(sender) = sender
                        && reservations.tasks.len() < self.config.bundle_count as usize
                    {
                        // The fallback must be able to use another node as
                        // soon as this shard is overdue, even if a previous
                        // heartbeat still holds the stream's writer lock.
                        let deadline = Instant::now() + OFFER_LOCALLY_AFTER;
                        let reserve = stream.reserve(
                            self.control.clone(),
                            self.memory.clone(),
                            self.returned.clone(),
                            sender,
                            desired,
                            deadline,
                        );
                        let task = reservations.tasks.spawn(async move {
                            let sent = reserve.await;
                            (id, (!sent).then(Instant::now))
                        });
                        reservations.busy.insert(id, task);
                    }
                    continue;
                }
                if let Some(permit) = sender.as_ref().and_then(|tx| tx.try_reserve().ok()) {
                    // A registration or heartbeat can overtake the plan.
                    let stage = memory.seen.stage;
                    delivered +=
                        usize::from(stream.deliver(permit, desired, stage, &mut memory.unplaced));
                } else {
                    memory.unplaced |= !desired.acquire_bundles.is_empty();
                }
            }
            delivered
        };
        self.finish(&view, &rows).await;
        Ok(delivered)
    }

    fn plan(
        &self,
        membership: &mut LiveMembership,
        rows: &UpgradeRows,
        pass: Pass,
    ) -> Option<(crate::placement::Directives, UpgradeView)> {
        let duration = self
            .leases
            .bundle_lease_duration()
            .and_then(|span| Duration::try_from(span).ok());
        // Publication takes these locks in the same order. A finished
        // reservation must affect the choice made on this very pass.
        let mut reservations = self.reservations.lock().expect("reservation set poisoned");
        reservations.reap();
        let mut memory = self.memory.lock().expect("placement lock poisoned");
        let fast = memory.needs_fast_pass(self.normal);
        let (shards, overdue, view) =
            memory.apply(rows, self.config.bundle_count, duration, membership, pass)?;
        let now = Instant::now();
        memory.observe_work(&shards, self.normal, now);
        // A registration can discover an upgrade while the loop is
        // waiting on the longer steady-state deadline.
        if pass == Pass::Registration && !fast && memory.needs_fast_pass(self.normal) {
            self.returned.notify_one();
        }
        // A claim or a refusal can hide a free shard from the allocator, so
        // judge the offers by the store's rows alone.
        let late_after = self.config.late_after();
        for node in membership.nodes() {
            node.stream
                .begin_older_pass(&memory.free_since, now, late_after);
        }
        self.expire_silent_nodes(membership, now);
        membership.forget_disconnected(now, self.config.lost_after(), rows);
        let plan = compute_desired_placement(
            membership,
            &shards,
            memory.seen.stage,
            &memory.failing,
            &memory.last_plan,
            &overdue,
            &reservations,
        );
        // Keep publication under the same lock that orders snapshots.
        // A registration can otherwise publish an older view after a tick.
        self.publish_routes(&mut memory, rows, membership, &plan);
        // A baseline only goes to the registering node. It cannot consume
        // the outstanding work that should wake the periodic loop.
        if pass != Pass::Registration {
            memory.unplaced = plan.unplaced;
        } else if memory.seen.stage == tokeira_storage::MoveStage::Waiting {
            memory.unplaced |= plan.unplaced;
        }
        Some((plan, view))
    }

    /// A baseline precedes the reader's first heartbeat. A new node may
    /// already have takes in flight on an earlier connection, so it has no
    /// places yet. A reconnect under drain always gets the drain again.
    pub(crate) async fn publish_initial_directives(
        &self,
        registration: RuntimeRegistration,
        sender: mpsc::Sender<ControllerDirective>,
    ) -> Result<Arc<Stream>, Status> {
        let heard = Instant::now();
        let node_id = registration.node_id;
        let rows = self.read_rows().await;
        let mut registration_written = false;
        if registration.data_version < own_data_version() {
            let snapshot = rows
                .as_ref()
                .map_err(|e| Status::unavailable(e.to_string()))?;
            if snapshot.prepared {
                Stream::admit_old(self.control.as_ref(), &registration, heard)
                    .await
                    .map_err(|error| {
                        Status::unavailable(format!(
                            "could not record membership, reconnect: {error}"
                        ))
                    })?;
                registration_written = true;
            }
        }
        let drain = self.drain.read().await;
        let draining = drain.is_draining(node_id);
        let rows = match rows {
            Ok(rows) => Some(rows),
            // A repeated drain needs no placement decision.
            Err(_) if draining => None,
            Err(error) => return Err(Status::internal(error.to_string())),
        };
        let mut membership = self.membership.write().await;
        // Another registration can overtake the snapshot read on this
        // controller just as it can on a different controller.
        if membership
            .get(node_id)
            .is_some_and(|node| node.registration.stream > registration.stream)
        {
            return Err(Status::unavailable("membership stream was replaced"));
        }
        let stream = membership.register_node(registration, heard, Some(sender.clone()));
        if registration_written {
            stream.mark_registration_written();
        }
        metrics::set_membership_nodes_total(membership.nodes().count());
        if draining {
            membership.mark_draining(node_id);
        }
        let plan = rows
            .as_ref()
            .and_then(|rows| self.plan(&mut membership, rows, Pass::Registration));
        let directive = if draining {
            ControllerDirective::Drain
        } else {
            let mut baseline = plan
                .and_then(|(mut plan, _)| plan.directives.remove(&node_id))
                .unwrap_or_default();
            // Only a full pass tracks and retries asks on this stream.
            baseline.relinquish_bundles.clear();
            stream.offer_in_baseline(&mut baseline.acquire_bundles);
            ControllerDirective::DesiredPlacement(baseline)
        };
        // A fresh channel has room. Publish the baseline before exposing
        // this stream to any periodic pass, without waiting on the channel.
        if sender.try_send(directive).is_err() {
            membership.mark_grace_period_for_stream(node_id, &sender);
            return Err(Status::unavailable("membership directive stream closed"));
        }
        Ok(stream)
    }

    /// Mark a node draining and deliver the drain directive on its membership
    /// stream. Returns `false` for a node this controller has never heard.
    ///
    /// A known node whose stream is down is still accepted: the intent is
    /// recorded in the coordinator and the directive is re-sent when the
    /// node's stream reopens (`publish_initial_directives`). A full channel defers
    /// delivery to the next pass without holding up the caller.
    pub async fn mark_node_draining(&self, node_id: IncarnationId) -> bool {
        {
            // Registration takes the same locks in this order. A retry
            // belongs to this stream only, reconnects get their own drain.
            let mut drain = self.drain.write().await;
            let mut membership = self.membership.write().await;
            if !membership.mark_draining(node_id) {
                return false;
            }
            drain.mark_draining(node_id);
            membership.send_drain(node_id);
        }
        self.report_draining_nodes().await;
        true
    }

    /// Drain progress for one node as this controller knows it: the latest
    /// heartbeat verdict for a node under drain, `Active` for a registered
    /// node that is not draining, `None` for a node never seen.
    pub async fn describe_node_drain(&self, node_id: IncarnationId) -> Option<NodeDrainState> {
        if let Some(state) = self.drain.read().await.drain_state(node_id) {
            return Some(state);
        }
        self.membership
            .read()
            .await
            .get(node_id)
            .map(|_| NodeDrainState::Active)
    }

    /// Set the gauge of the nodes that are draining now.
    ///
    /// A node that has been silent for as long as it takes to lose one has
    /// gone, and counts no longer although its record stays.
    pub(crate) async fn report_draining_nodes(&self) {
        let draining = self.drain.read().await.draining().collect::<Vec<_>>();
        let now = Instant::now();
        let membership = self.membership.read().await;
        let count = draining
            .into_iter()
            .filter(|node_id| membership.heard_within(*node_id, now, self.config.lost_after()))
            .count();
        metrics::set_drain_active_nodes(count);
    }

    pub(crate) fn placement_config_value(&self) -> PlacementConfig {
        PlacementConfig {
            shard_count: self.config.shard_count,
            bundle_count: self.config.bundle_count,
            partition_count: self.config.partition_count,
            hash_version: self.config.hash_version,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{sync::Arc, time::Duration as StdDuration};

    use metrics_util::debugging::{DebugValue, DebuggingRecorder};
    use tokeira_storage::{ControlRepository, InMemoryStore, LeaseRepository};
    use tokeira_types::{ShardId, data_version::DATA_VERSION};

    use super::*;
    use crate::membership::ControllerDirective;

    pub(super) fn state() -> PlacementControllerState {
        let store = Arc::new(InMemoryStore::default());
        PlacementControllerState::new(
            ControllerConfig {
                bundle_count: 4,
                partition_count: 16,
                shard_count: 4,
                ..ControllerConfig::default()
            },
            Arc::clone(&store) as Arc<dyn LeaseRepository>,
            store as Arc<dyn ControlRepository>,
        )
    }

    async fn register_with_directives(
        state: &PlacementControllerState,
        node_id: IncarnationId,
    ) -> tokio::sync::mpsc::Receiver<ControllerDirective> {
        let (tx, rx) = tokio::sync::mpsc::channel(8);
        state
            .publish_initial_directives(
                crate::RuntimeRegistration {
                    node_id,
                    host: "127.0.0.1".to_owned(),
                    port: 7233,
                    zone: None,
                    version: "v".to_owned(),
                    build_id: "b".to_owned(),
                    data_version: DATA_VERSION,
                    stream: 1,
                },
                tx,
            )
            .await
            .unwrap();
        rx
    }

    #[tokio::test(start_paused = true)]
    async fn a_queued_offer_cannot_outlive_its_stage() {
        let store =
            Arc::new(InMemoryStore::default().with_clock(tokeira_storage::tokio_store_clock()));
        store.make_previous_store().await;
        let state = PlacementControllerState::new(
            ControllerConfig::default(),
            store.clone(),
            store.clone(),
        );
        let (tx, mut rx) = mpsc::channel(1);
        let old = crate::RuntimeRegistration {
            node_id: IncarnationId::new(),
            host: "127.0.0.1".into(),
            port: 7233,
            zone: None,
            version: "old".into(),
            build_id: String::new(),
            data_version: Default::default(),
            stream: 0,
        };
        let stream = state
            .publish_initial_directives(old, tx.clone())
            .await
            .unwrap();
        let Some(ControllerDirective::DesiredPlacement(first)) = rx.recv().await else {
            panic!()
        };
        assert_eq!(first.acquire_bundles.len(), 1);
        let permit = tx.try_reserve().unwrap();
        store.prepare_to_take().await.unwrap();
        store
            .try_acquire_bundle(
                ShardId(0),
                IncarnationId::new().to_string(),
                "127.0.0.1:7233".into(),
            )
            .await
            .unwrap();
        let _new = register_with_directives(&state, IncarnationId::new()).await;
        assert_eq!(state.stage(), MoveStage::Moving);
        let mut unplaced = false;
        assert!(stream.deliver(permit, first, state.stage(), &mut unplaced));
        assert!(unplaced);
        let Some(ControllerDirective::DesiredPlacement(late)) = rx.recv().await else {
            panic!()
        };
        assert!(late.acquire_bundles.is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn a_changed_or_retired_stream_leaves_dropped_offers_unplaced() {
        let state = state();
        let id = IncarnationId::new();
        let mut rx = register_with_directives(&state, id).await;
        rx.try_recv().unwrap();
        let sender = state.membership.read().await.directive_sender(id).unwrap();
        let stream = state
            .membership
            .read()
            .await
            .get(id)
            .unwrap()
            .stream
            .clone();
        let desired = crate::DesiredPlacementDirective {
            acquire_bundles: vec![ShardId(0), ShardId(1)],
            ..Default::default()
        };
        state
            .heartbeat(
                id,
                &sender,
                RuntimeHeartbeat {
                    last_take: tokeira_storage::LastTake::Failed,
                    ..RuntimeHeartbeat::empty()
                },
            )
            .await;
        let mut unplaced = false;
        assert!(stream.deliver(
            sender.try_reserve().unwrap(),
            desired.clone(),
            state.stage(),
            &mut unplaced
        ));
        assert!(unplaced);
        let ControllerDirective::DesiredPlacement(delivered) = rx.try_recv().unwrap() else {
            panic!()
        };
        assert_eq!(delivered.acquire_bundles, [ShardId(0)]);
        stream.end();
        unplaced = false;
        assert!(!stream.deliver(
            sender.try_reserve().unwrap(),
            desired,
            state.stage(),
            &mut unplaced
        ));
        assert!(unplaced);
        assert!(rx.try_recv().is_err());
    }

    #[tokio::test(start_paused = true)]
    async fn a_full_channel_costs_no_place_or_time_on_another_stream() {
        let state = state();
        let mut ids = [IncarnationId::new(), IncarnationId::new()];
        ids.sort_by_key(|id| id.0);
        let [slow, live] = ids;
        let mut full = register_with_directives(&state, slow).await;
        let mut reading = register_with_directives(&state, live).await;
        reading.try_recv().unwrap();
        let sender = state
            .membership
            .read()
            .await
            .directive_sender(slow)
            .unwrap();
        while sender.capacity() > 0 {
            sender
                .try_send(ControllerDirective::DesiredPlacement(Default::default()))
                .unwrap();
        }
        for id in ids {
            let tx = state.membership.read().await.directive_sender(id).unwrap();
            state.heartbeat(id, &tx, RuntimeHeartbeat::empty()).await;
        }
        let mut pass = Box::pin(state.publish_desired_placements());
        assert_eq!(
            futures::poll!(&mut pass).map(Result::unwrap),
            std::task::Poll::Ready(1)
        );
        let ControllerDirective::DesiredPlacement(desired) = reading.try_recv().unwrap() else {
            panic!()
        };
        assert_eq!(desired.acquire_bundles, [ShardId(1), ShardId(3)]);
        assert!(state.memory.lock().unwrap().unplaced);
        while full.try_recv().is_ok() {}
        state.publish_desired_placements().await.unwrap();
        let ControllerDirective::DesiredPlacement(desired) = full.try_recv().unwrap() else {
            panic!()
        };
        assert_eq!(desired.acquire_bundles, [ShardId(0), ShardId(2)]);
    }

    #[tokio::test]
    async fn current_snapshot_returns_current_owner_with_epoch_and_endpoint() {
        let state = state();
        let node_id = IncarnationId::new();
        let epoch = match state
            .leases
            .try_acquire_bundle(ShardId(1), node_id.to_string(), "127.0.0.1:7233".to_owned())
            .await
            .unwrap()
        {
            tokeira_storage::LeaseOutcome::Acquired { epoch } => epoch,
            other => panic!("unexpected lease outcome: {other:?}"),
        };

        state.publish_desired_placements().await.unwrap();
        let snapshot = state.routes.borrow().clone().unwrap().table;

        assert_eq!(
            snapshot.bundles.get(&ShardId(1)).copied(),
            Some(tokeira_types::BundleOwner { node_id, epoch })
        );
        let endpoint = snapshot.nodes.get(&node_id);
        assert_eq!(endpoint, Some(&"127.0.0.1:7233".parse().unwrap()));
    }

    #[tokio::test]
    async fn stream_open_queues_placement_and_no_connection_budget() {
        let state = state();
        let node_id = IncarnationId::new();
        let mut rx = register_with_directives(&state, node_id).await;

        let ControllerDirective::DesiredPlacement(desired) = rx.recv().await.unwrap() else {
            panic!("placement must be the first stream directive");
        };
        assert!(desired.acquire_bundles.is_empty());
        // The baseline is placement alone.
        assert!(rx.try_recv().is_err());
    }

    #[tokio::test]
    async fn marking_a_node_draining_sends_the_directive_and_excludes_it_from_placement() {
        let state = state();
        let node_id = IncarnationId::new();
        let mut rx = register_with_directives(&state, node_id).await;

        assert!(matches!(
            rx.try_recv(),
            Ok(ControllerDirective::DesiredPlacement(_))
        ));
        assert!(!state.mark_node_draining(IncarnationId::new()).await);
        assert!(state.mark_node_draining(node_id).await);
        assert_eq!(rx.recv().await, Some(ControllerDirective::Drain));
        assert_eq!(
            state.describe_node_drain(node_id).await,
            Some(NodeDrainState::Draining)
        );
        assert_eq!(state.publish_desired_placements().await.unwrap(), 0);

        // A stream reopened by the draining incarnation gets the drain again,
        // never a placement baseline.
        let mut reopened = register_with_directives(&state, node_id).await;
        assert_eq!(reopened.recv().await, Some(ControllerDirective::Drain));
        assert_eq!(state.publish_desired_placements().await.unwrap(), 0);
    }

    /// Its record stays: an autoscaler asks for it, and a node that comes back
    /// is told to drain again.
    #[tokio::test(start_paused = true)]
    async fn a_node_that_went_away_in_its_drain_is_counted_no_longer() {
        let recorder = DebuggingRecorder::new();
        let _recording = ::metrics::set_default_local_recorder(&recorder);
        let counted = || {
            recorder
                .snapshotter()
                .snapshot()
                .into_vec()
                .into_iter()
                .find_map(|(key, _, _, value)| {
                    (key.key().name() == metrics::DRAIN_ACTIVE_NODES).then_some(value)
                })
        };
        let gauge = |count: f64| Some(DebugValue::Gauge(count.into()));
        let state = state();
        let (gone, stays) = (IncarnationId::new(), IncarnationId::new());
        let _directives = [
            register_with_directives(&state, gone).await,
            register_with_directives(&state, stays).await,
        ];
        assert!(state.mark_node_draining(gone).await);
        assert!(state.mark_node_draining(stays).await);
        assert_eq!(counted(), gauge(2.0));

        let last = StdDuration::from_millis(1);
        tokio::time::advance(state.config.lost_after() - last).await;
        state.publish_desired_placements().await.unwrap();
        assert_eq!(counted(), gauge(2.0));
        state.membership.write().await.update_heartbeat(
            stays,
            RuntimeHeartbeat::empty(),
            MoveStage::Finished,
            &BTreeSet::new(),
        );
        tokio::time::advance(last).await;
        state.publish_desired_placements().await.unwrap();
        assert_eq!(counted(), gauge(1.0));
        assert_eq!(
            state.describe_node_drain(gone).await,
            Some(NodeDrainState::Draining)
        );

        let mut returned = register_with_directives(&state, gone).await;
        assert_eq!(returned.recv().await, Some(ControllerDirective::Drain));
        state.publish_desired_placements().await.unwrap();
        assert_eq!(counted(), gauge(2.0));
    }

    #[tokio::test]
    async fn placement_loop_publishes_fresh_placement() {
        let state = state();
        let node_id = IncarnationId::new();
        let mut rx = register_with_directives(&state, node_id).await;

        assert!(matches!(
            rx.try_recv(),
            Ok(ControllerDirective::DesiredPlacement(_))
        ));
        state.membership.write().await.update_heartbeat(
            node_id,
            RuntimeHeartbeat::empty(),
            MoveStage::Finished,
            &BTreeSet::new(),
        );
        assert_eq!(state.publish_desired_placements().await.unwrap(), 1);
        let Some(ControllerDirective::DesiredPlacement(desired)) = rx.recv().await else {
            panic!("expected a placement");
        };
        assert_eq!(
            desired.acquire_bundles,
            [ShardId(0), ShardId(1), ShardId(2), ShardId(3)]
        );
    }
}

#[cfg(test)]
mod snapshot_tests {
    use super::*;
    use tokeira_storage::{InMemoryStore, LastTake, MoveStage, NodeSighting};
    use tokeira_types::data_version::DATA_VERSION;

    #[tokio::test(start_paused = true)]
    async fn an_older_snapshot_cannot_undo_recording() {
        let store = InMemoryStore::default().with_clock(tokeira_storage::tokio_store_clock());
        store.make_previous_store().await;
        for data_version in [DATA_VERSION, Default::default()] {
            store
                .record_sighting(
                    &NodeSighting {
                        stream_open: true,
                        node_id: IncarnationId::new(),
                        data_version,
                        stream: u64::from(data_version.0),
                        endpoint: "127.0.0.1:7233".into(),
                        places_free: 10,
                        offers: vec![],
                        last_take: LastTake::None,
                        heartbeat_age: Default::default(),
                    },
                    &[],
                )
                .await
                .unwrap();
        }
        let earlier = store.upgrade_rows().await.unwrap();
        store.prepare_to_take().await.unwrap();
        tokio::time::advance(std::time::Duration::from_secs(1)).await;
        let later = store.upgrade_rows().await.unwrap();
        let mut memory = PlacementMemory::default();
        assert!(
            memory
                .apply(&later, 1, None, &LiveMembership::default(), Pass::Tick)
                .is_some()
        );
        assert_eq!(memory.seen.stage, MoveStage::Moving);
        assert!(
            memory
                .apply(&earlier, 1, None, &LiveMembership::default(), Pass::Tick)
                .is_none()
        );
        assert_eq!(memory.seen.stage, MoveStage::Moving);
    }
}

#[cfg(test)]
pub(crate) mod reporting;
