//! A membership reader must be able to report contact while the store is
//! stalled. It changes one in-memory report and wakes that stream's writer.
//! Replacements can coalesce. Keep the latest failure per shard until commit.

use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    sync::{Arc, Mutex},
    time::Duration,
};

use futures::FutureExt;
use tokeira_storage::{ControlRepository, MoveStage, NodeSighting, SightingWrite};
use tokeira_types::{NodeEndpoint, ShardId, data_version::own_data_version};
use tokio::{
    sync::{Mutex as AsyncMutex, Notify, mpsc},
    time::{Instant, MissedTickBehavior, interval_at, timeout_at},
};

use crate::{
    membership::{
        ControllerDirective, NodeDrainState, RuntimeHeartbeat, RuntimeRegistration, TakeOutcome,
    },
    placement::{DesiredPlacementDirective, places_on_current_nodes},
    places::Places,
    service::{OLD_NODE_SILENCE, PlacementMemory, SERVED_FOR, store_call},
};

// A lost release can race a renewal. Allow a normal placement interval
// for the old owner to complete it before repeating on the same stream.
const ASK_AGAIN: Duration = Duration::from_secs(5);

// Refresh idle nodes at the age limit for capacity in UpgradeView.
const REFRESH: Duration = Duration::from_secs(10);

// Give transient failures the ordinary sighting window, leaving most of
// the twenty-minute open window for a reconnect to another controller.
const WRITE_OUTAGE: Duration = Duration::from_secs(5 * 60);

// Neither the next tick nor a stalled write may postpone retirement.
// An old stream without a visible row gets one minute. Even a visible
// one must reconnect after five minutes of failed writes.
async fn before_deadline<T>(
    read: Option<Instant>,
    write: Option<Instant>,
    work: impl Future<Output = T>,
) -> Option<T> {
    match read.into_iter().chain(write).min() {
        Some(at) => timeout_at(at, work).await.ok(),
        None => Some(work.await),
    }
}

#[derive(Debug)]
struct Report {
    stream_open: bool,
    registration_written: bool,
    heard: Instant,
    places: Places,
    clear: BTreeSet<ShardId>,
    retry: bool,
    // The writer takes the errors out of Places for the duration of the
    // upsert. Keep those shards ineligible locally until it returns.
    publishing: BTreeSet<ShardId>,
    // Pending writes count against capacity but cannot hold up a local
    // fallback. Only a directive that reached the channel starts a take.
    unsent: BTreeSet<ShardId>,
    asked: BTreeMap<ShardId, Instant>,
    older_offer: Option<OlderOffer>,
    unanswered: u64,
    /// Whether a 0.9.1 node had missed a heartbeat when the current pass began.
    late: bool,
}

/// The shard that an older node was offered on this stream and that nobody owned
/// when the store was last read.
#[derive(Debug)]
struct OlderOffer {
    shard: ShardId,
    heartbeats: u8,
}

impl Report {
    fn offer(&mut self, shard: ShardId) -> bool {
        !self.publishing.contains(&shard)
            && !self.places.failures.contains_key(&shard)
            && self.places.offer(shard)
    }

    /// Keep one shard at most, and none while another is still on offer.
    ///
    /// A 0.9.1 node takes the shards of a directive one after another in the
    /// loop that reads its stream, and every further directive waits. On DSQL
    /// it recovers a shard that it already has once more, and the shard answers
    /// nothing meanwhile, because the store accepts the owner's second take like
    /// its first (crates/tokeira-runtime/src/membership.rs:560-567,
    /// crates/tokeira-storage/src/dsql/run_repository/leases.rs:472-478 @ v0.9.1).
    /// So a repeated offer is no reminder, and one that is stuck in the queue
    /// can't be taken back.
    fn offer_to_older(&mut self, shards: &mut Vec<ShardId>) {
        shards.truncate(usize::from(self.older_offer.is_none()));
        if let Some(&shard) = shards.first() {
            self.older_offer = Some(OlderOffer {
                shard,
                heartbeats: 0,
            });
        }
    }
}

#[derive(Debug)]
pub(crate) struct Stream {
    registration: RuntimeRegistration,
    report: Mutex<Report>,
    changed: Notify,
    retired: Notify,
    // Independent of the reader's mutex. A queued write must take its
    // snapshot inside this lock or an old count could overwrite a new one.
    pub(crate) writer: AsyncMutex<()>,
}

impl Stream {
    pub(crate) fn new(registration: RuntimeRegistration, heard: Instant) -> Self {
        Self {
            registration,
            report: Mutex::new(Report {
                stream_open: true,
                registration_written: false,
                heard,
                places: Places::default(),
                clear: BTreeSet::new(),
                retry: false,
                publishing: BTreeSet::new(),
                unsent: BTreeSet::new(),
                asked: BTreeMap::new(),
                older_offer: None,
                unanswered: 0,
                late: false,
            }),
            changed: Notify::new(),
            retired: Notify::new(),
            writer: AsyncMutex::new(()),
        }
    }

    pub(crate) fn outstanding(&self) -> Vec<ShardId> {
        let report = self.report.lock().expect("stream lock poisoned");
        if report.places.ended {
            return vec![];
        }
        report
            .places
            .owed
            .difference(&report.unsent)
            .copied()
            .collect()
    }

    pub(crate) fn capacity(
        &self,
        stage: MoveStage,
        offers: &mut Vec<ShardId>,
        unpublished: &mut BTreeSet<ShardId>,
    ) -> usize {
        let report = self.report.lock().expect("stream lock poisoned");
        if report.places.ended {
            return 0;
        }
        offers.extend(report.places.owed.difference(&report.unsent));
        unpublished.extend(&report.publishing);
        unpublished.extend(report.places.failures.keys());
        // The overdue fallback uses local capacity, so apply the same
        // contact limit as UpgradeView before using that escape path.
        if stage == MoveStage::Moving && report.heard.elapsed() > REFRESH {
            return 0;
        }
        report.places.free()
    }

    /// Judge an older node by the rows of this pass, before it gets an offer.
    ///
    /// Forget its last offer once the store names an owner for the shard: this
    /// node recovers it now, or another one was faster. The next shard may then
    /// wait behind that recovery, so that a node with small shards gets several
    /// in a second. But 0.9.1 sends no heartbeat while it recovers a shard
    /// (crates/tokeira-runtime/src/membership.rs:276-299 @ v0.9.1). A node that has
    /// been silent for longer than `late_after`, its heartbeat interval, gets
    /// nothing. With one more recovery it could be silent for long enough to lose
    /// what waits there to another node.
    pub(crate) fn begin_older_pass(
        &self,
        free: &HashMap<ShardId, Instant>,
        now: Instant,
        late_after: Duration,
    ) {
        let mut report = self.report.lock().expect("stream lock poisoned");
        if let Some(offer) = &report.older_offer {
            if !free.contains_key(&offer.shard) {
                report.older_offer = None;
                report.unanswered = 0;
            } else if offer.heartbeats >= 2 {
                // 0.9.1 never confirms an offer. This pass read the shard as
                // free, but perhaps before the second heartbeat.
                report.older_offer = None;
                report.unanswered = report.unanswered.saturating_add(1);
            }
        }
        report.late = now.saturating_duration_since(report.heard) > late_after;
    }

    /// The shard on offer and, for an eligible stream, the number of consecutive
    /// offers that left a shard free.
    pub(crate) fn older_offer(&self) -> (Option<ShardId>, Option<u64>) {
        let report = self.report.lock().expect("stream lock poisoned");
        let shard = report.older_offer.as_ref().map(|offer| offer.shard);
        let ready = shard.is_none() && !report.places.closed() && !report.late;
        (shard, ready.then_some(report.unanswered))
    }

    /// The baseline doesn't go through `deliver`, but a 0.9.1 node takes the
    /// shard in it like any other.
    pub(crate) fn offer_in_baseline(&self, shards: &mut Vec<ShardId>) {
        if self.registration.data_version < own_data_version() {
            self.report
                .lock()
                .expect("stream lock poisoned")
                .offer_to_older(shards);
        }
    }

    /// Reserve channel space first so an unsent offer costs no place.
    /// Once charged, the send is synchronous with respect to heartbeats
    /// and retirement of this stream.
    pub(crate) fn deliver(
        &self,
        permit: mpsc::Permit<'_, ControllerDirective>,
        mut desired: DesiredPlacementDirective,
        stage: MoveStage,
        unplaced: &mut bool,
    ) -> bool {
        let mut report = self.report.lock().expect("stream lock poisoned");
        let planned = desired.acquire_bundles.len();
        if report.places.closed() {
            *unplaced |= planned > 0;
            return false;
        }
        let current = self.registration.data_version >= own_data_version();
        if current != places_on_current_nodes(stage) {
            desired.acquire_bundles.clear();
        } else if current {
            desired.acquire_bundles.retain(|shard| report.offer(*shard));
            if !desired.acquire_bundles.is_empty() {
                self.changed.notify_one();
            }
        } else {
            report.offer_to_older(&mut desired.acquire_bundles);
        }
        // A 0.9.1 controller can place a just-released unmarked shard
        // back on one of its nodes before the take. It serves there until
        // that controller stops or the node connects elsewhere. A marked
        // release keeps its all-zero owner, so that
        // controller skips it (crates/tokeira-controller/src/placement.rs:133-137
        // @ v0.9.1). An old owner that already released does nothing
        // (crates/tokeira-runtime/src/runtime/membership.rs:395-412 @ v0.9.1).
        let now = Instant::now();
        desired.relinquish_bundles.retain(|shard| {
            if stage != MoveStage::Moving
                || current
                || report
                    .asked
                    .get(shard)
                    .is_some_and(|&at| now.duration_since(at) < ASK_AGAIN)
            {
                return false;
            }
            report.asked.insert(*shard, now);
            true
        });
        *unplaced |= desired.acquire_bundles.len() < planned;
        permit.send(ControllerDirective::DesiredPlacement(desired));
        true
    }

    /// The same writer serializes reservations and heartbeats. A replacement
    /// closes this stream before exposing its successor, so neither side
    /// of the commit can deliver to a replacement channel.
    pub(crate) async fn reserve(
        self: Arc<Self>,
        store: Arc<dyn ControlRepository>,
        memory: Arc<Mutex<PlacementMemory>>,
        returned: Arc<Notify>,
        sender: mpsc::Sender<ControllerDirective>,
        mut desired: DesiredPlacementDirective,
        deadline: Instant,
    ) -> bool {
        let Ok(_writer) = timeout_at(deadline, self.writer.lock()).await else {
            // No charge to undo if the heartbeat still holds the writer.
            return false;
        };
        {
            let memory = memory.lock().expect("placement lock poisoned");
            let mut report = self.report.lock().expect("stream lock poisoned");
            if memory.claimed
                || memory.seen.stage != MoveStage::Moving
                || report.heard.elapsed() > REFRESH
                || sender.is_closed()
                || self.registration.data_version < own_data_version()
                || report.places.closed()
            {
                return false;
            }
            desired.acquire_bundles.retain(|&shard| report.offer(shard));
            if desired.acquire_bundles.is_empty() {
                return false;
            }
            report.unsent.extend(&desired.acquire_bundles);
        }
        // A reservation is a single replacement. Never make this offer
        // wait for another shard's failure cleanup.
        let result = self
            .publish(store.as_ref(), WriteKind::Reservation(deadline))
            .await;
        let memory = memory.lock().expect("placement lock poisoned");
        let mut report = self.report.lock().expect("stream lock poisoned");
        report.unsent.clear();
        if matches!(result, WriteResult::Published { failed: true, .. }) {
            returned.notify_one();
        }
        if matches!(result, WriteResult::Published { .. })
            && !report.places.closed()
            && !memory.claimed
            && places_on_current_nodes(memory.seen.stage)
            && let Ok(permit) = sender.try_reserve()
        {
            permit.send(ControllerDirective::DesiredPlacement(desired));
            return true;
        }
        for shard in desired.acquire_bundles {
            report.places.owed.remove(&shard);
        }
        // Even an error can mean the lower count committed. An absolute
        // rewrite repairs it without guessing which transaction won.
        if !report.places.ended {
            self.changed.notify_one();
        }
        false
    }

    pub(crate) fn drain(&self) {
        self.report
            .lock()
            .expect("stream lock poisoned")
            .places
            .drain();
        self.changed.notify_one();
    }

    // Only a peer close is evidence of departure. Controller retirement
    // (including shutdown) must leave the last open contact in the store.
    pub(crate) fn peer_left(&self) {
        self.report
            .lock()
            .expect("stream lock poisoned")
            .stream_open = false;
    }

    // Retirement wakes the reader, which drops the directive sender so
    // the response ends with UNAVAILABLE. A clean end would stop 0.9.1
    // permanently (crates/tokeira-runtime/src/membership.rs:205-224,291-294 @ v0.9.1).
    pub(crate) fn end(&self) {
        self.report
            .lock()
            .expect("stream lock poisoned")
            .places
            .end();
        self.retired.notify_one();
        self.changed.notify_one();
    }

    fn ended(&self) -> bool {
        self.report
            .lock()
            .expect("stream lock poisoned")
            .places
            .ended
    }

    pub(crate) async fn retired(&self) {
        self.retired.notified().await;
    }

    pub(crate) fn heartbeat(
        &self,
        heartbeat: &RuntimeHeartbeat,
        heard: Instant,
        stage: MoveStage,
        failing: &BTreeSet<ShardId>,
    ) -> bool {
        let mut report = self.report.lock().expect("stream lock poisoned");
        report.heard = heard;
        let before = report.places.free();
        // After a silent interval other controllers must see the resumed
        // stream without waiting for the next periodic refresh.
        let mut changed = !std::mem::replace(&mut report.stream_open, true);
        if self.registration.data_version >= own_data_version() {
            changed = report.places.heartbeat(heartbeat);
            for outcome in &heartbeat.take_outcomes {
                if let TakeOutcome::Serves(shard) = outcome {
                    report.clear.insert(*shard);
                }
            }
            // A slower controller can commit a failure after our first delete.
            report.clear.extend(
                heartbeat
                    .serving_bundles
                    .iter()
                    .filter(|id| failing.contains(id)),
            );
        } else {
            if heartbeat.drain_state != NodeDrainState::Active {
                // Fence an old-node directive already collected by a pass.
                report.places.drain();
            }
            if let Some(offer) = &mut report.older_offer {
                offer.heartbeats = offer.heartbeats.saturating_add(1);
            }
        }
        if changed
            || report.retry
            || !report.clear.is_empty()
            // Retries consult the same ten-second capacity window even
            // after the last shard has moved.
            || !failing.is_empty()
            || matches!(stage, MoveStage::Recording | MoveStage::Moving)
        {
            self.changed.notify_one();
        }
        // A failure can return the only place on a node before the writer
        // records it. Waking on that outcome can retry it in a tight loop
        // even with failures ordered last. Refusals can leave last_take
        // unchanged, so judge the outcomes that actually returned places.
        report.places.free() > before
            && (heartbeat.take_outcomes.is_empty()
                || heartbeat
                    .take_outcomes
                    .iter()
                    .any(|outcome| !matches!(outcome, TakeOutcome::Failed(..))))
    }

    /// Only a successful admission write counts. A concurrent pass can
    /// see the prepared tables before this stream has a row.
    pub(crate) fn mark_registration_written(&self) {
        self.report
            .lock()
            .expect("stream lock poisoned")
            .registration_written = true;
    }

    pub(crate) async fn run(
        self: Arc<Self>,
        store: Arc<dyn ControlRepository>,
        memory: Arc<Mutex<PlacementMemory>>,
        returned: Arc<Notify>,
    ) {
        // Schedule from contact even if the writer starts after a long
        // pause. Before preparation an old stream has no row to refresh.
        let (heard, mut published) = {
            let report = self.report.lock().expect("stream lock poisoned");
            (report.heard, report.registration_written)
        };
        let mut timer = interval_at(heard + REFRESH, REFRESH);
        timer.set_missed_tick_behavior(MissedTickBehavior::Skip);
        // Only new nodes need a zero-capacity registration here. An old
        // node's first refresh can create its row after preparation.
        let old = self.registration.data_version < own_data_version();
        let mut registration = !old;
        let mut write_deadline: Option<Instant> = None;
        let mut read_deadline = memory
            .lock()
            .expect("placement lock poisoned")
            .read_outage_deadline
            .filter(|_| old && !published);
        loop {
            let wake = async {
                tokio::select! {
                    biased;
                    _ = timer.tick() => true,
                    () = self.changed.notified() => false,
                }
            };
            let periodic = if registration {
                false
            } else {
                before_deadline(read_deadline, write_deadline, wake)
                    .await
                    .unwrap_or(false)
            };
            let prepared = {
                let memory = memory.lock().expect("placement lock poisoned");
                // A stream admitted before preparation has no open row to
                // protect it on other controllers until its first write.
                // Recheck after waking in case a read succeeded meanwhile.
                read_deadline = memory.read_outage_deadline.filter(|_| old && !published);
                if self.ended() {
                    read_deadline = None;
                    write_deadline = None;
                } else if read_deadline.is_some_and(|at| Instant::now() >= at)
                    || write_deadline.is_some_and(|at| Instant::now() >= at)
                {
                    self.end();
                    return;
                }
                memory.prepared
            };
            if prepared {
                let kind = if registration {
                    WriteKind::Registration
                } else {
                    WriteKind::Refresh
                };
                // The reader turns retirement into UNAVAILABLE. A clean
                // end stops 0.9.1 permanently instead of reconnecting
                // (crates/tokeira-runtime/src/membership.rs:205-224,291-294 @ v0.9.1).
                let attempted = Instant::now();
                let mut write = std::pin::pin!(async {
                    let _writer = self.writer.lock().await;
                    self.publish(store.as_ref(), kind).await
                });
                let result = match before_deadline(read_deadline, write_deadline, &mut write).await
                {
                    Some(result) => result,
                    // The peer can leave between the deadline check and
                    // publish taking its snapshot. Finish the same write
                    // under its own store limits. Dropping a close here
                    // could make a two-minute wait last twenty minutes.
                    None if self.ended() => write.await,
                    None => continue,
                };
                match result {
                    WriteResult::End => return,
                    WriteResult::Published {
                        failed,
                        ended,
                        clear,
                    } => {
                        {
                            let memory = memory.lock().expect("placement lock poisoned");
                            // The first heartbeat may have woken a pass before
                            // the registration committed. A failure must be
                            // visible before its returned place wakes a move.
                            if (!published
                                && self.registration.data_version >= own_data_version()
                                && memory.waiting_for_node())
                                || (failed && memory.seen.stage != MoveStage::Finished)
                            {
                                returned.notify_one();
                            }
                        }
                        published = true;
                        read_deadline = None;
                        write_deadline = None;
                        // The owner check makes cleanup independent of capacity.
                        // No reservation waits for another shard's delete.
                        self.clear_failures(store.as_ref(), clear).await;
                        if ended {
                            return;
                        }
                    }
                    WriteResult::Retry if old => {
                        // Until the first row, another controller can finish
                        // after one minute of service. Successful reads here
                        // do nothing to make this stream visible there.
                        let limit = if published { WRITE_OUTAGE } else { SERVED_FOR };
                        write_deadline.get_or_insert(attempted + limit);
                    }
                    WriteResult::Retry => {}
                }
                // Defer housekeeping while a write has a deadline.
                // A late sweep still conflicts with concurrent refreshes.
                if periodic
                    && read_deadline.is_none()
                    && write_deadline.is_none()
                    && let Err(error) = store_call(store.forget_old_sightings()).await
                {
                    tracing::warn!(%error, "could not retire old node sightings");
                }
            } else if self.ended() {
                return;
            }
            registration = false;
        }
    }

    // The first directive admits an old reader of shared data. Another
    // controller can finish from the store alone, so publish contact first.
    pub(crate) async fn admit_old(
        store: &dyn ControlRepository,
        node: &RuntimeRegistration,
        heard: Instant,
    ) -> anyhow::Result<()> {
        let row = NodeSighting {
            heartbeat_age: heard.elapsed(),
            ..Self::registration_row(node)
        };
        anyhow::ensure!(
            store_call(store.record_sighting(&row, &[])).await? == SightingWrite::Written,
            "a later membership stream is already registered"
        );
        Ok(())
    }

    fn registration_row(node: &RuntimeRegistration) -> NodeSighting {
        NodeSighting {
            node_id: node.node_id,
            data_version: node.data_version,
            stream: node.stream,
            stream_open: true,
            endpoint: NodeEndpoint {
                host: node.host.clone(),
                port: node.port,
            }
            .as_authority(),
            places_free: 0,
            offers: Vec::new(),
            last_take: Default::default(),
            heartbeat_age: Duration::ZERO,
        }
    }

    /// A newer stream takes precedence even over the
    /// final zero-capacity write of the stream it replaced.
    async fn publish(&self, store: &dyn ControlRepository, kind: WriteKind) -> WriteResult {
        let node = &self.registration;
        let (mut row, failures, clear, ended, heard) = {
            let mut report = self.report.lock().expect("stream lock poisoned");
            // A tick can be ready alongside several changes. This snapshot
            // covers them all. A heartbeat racing registration still needs
            // its own write since registration advertises zero capacity.
            if matches!(kind, WriteKind::Refresh) {
                let _ = self.changed.notified().now_or_never();
            }
            if !report.places.ended
                && node.data_version < own_data_version()
                && report.heard.elapsed() >= OLD_NODE_SILENCE
            {
                report.stream_open = false;
            }
            let places = &report.places;
            let row = NodeSighting {
                // Not closed because this controller has ended the stream: the
                // node looks for another one. This holds for a node of this
                // release too, though nothing here reads its flag. In the next
                // upgrade it is the old node, and a closed row lets that one
                // finish after 2 minutes, while the node may still run.
                stream_open: report.stream_open,
                places_free: if matches!(kind, WriteKind::Registration) {
                    0
                } else {
                    u32::try_from(places.free()).expect("recovery limit fits u32")
                },
                // The next stream reports any surviving takes in its
                // first heartbeat. A final write must retire this debt
                // even while this node's sighting still counts as live.
                offers: if places.ended {
                    Vec::new()
                } else {
                    places.owed.iter().copied().collect()
                },
                last_take: places.last_take,
                ..Self::registration_row(node)
            };
            let ended = places.ended;
            report.publishing = places.failures.keys().copied().collect();
            (
                row,
                std::mem::take(&mut report.places.failures)
                    .into_values()
                    .collect::<Vec<_>>(),
                // A reservation must not consume cleanup owed by the
                // heartbeat writer, including its last report on close.
                if matches!(kind, WriteKind::Reservation(_)) {
                    BTreeSet::new()
                } else {
                    std::mem::take(&mut report.clear)
                },
                ended,
                report.heard,
            )
        };
        // Storage counts only time after entry, including its own retries.
        row.heartbeat_age = heard.elapsed();
        // Repeating the absolute report cannot charge a place twice. A
        // higher stream fences a late write. Within one stream a refresh
        // reasserts the current offers after a lost reply. Both write the
        // same row, so the store's conflict check rejects a transaction
        // that tries to commit later from an older snapshot.
        // Bound the statement itself so a timeout still restores the
        // failures moved out of the report, just like a lost commit reply.
        let write = store.record_sighting(&row, &failures);
        let mut result = match kind {
            WriteKind::Reservation(deadline) => timeout_at(deadline, write)
                .await
                .unwrap_or_else(|_| Err(anyhow::anyhow!("reservation timed out"))),
            _ => store_call(write).await,
        };
        if ended && !row.stream_open && node.data_version < own_data_version() && result.is_err() {
            // There is no next refresh after departure. Give a transient
            // fault one reconnect interval (crates/tokeira-config/src/lib.rs:1597-1599
            // @ v0.9.1). Keep the original contact so a reconnect on another
            // controller still fences this close, even after a lost reply.
            tokio::time::sleep(Duration::from_secs(1)).await;
            row.heartbeat_age = heard.elapsed();
            result = store_call(store.record_sighting(&row, &failures)).await;
        }
        {
            let mut report = self.report.lock().expect("stream lock poisoned");
            report.publishing.clear();
            match result {
                Ok(written) => {
                    report.retry = false;
                    if written == SightingWrite::LaterStream {
                        // End with UNAVAILABLE even after replacement. A clean
                        // end stops 0.9.1 permanently (crates/tokeira-runtime/src/membership.rs:205-224,291-294 @ v0.9.1).
                        report.places.end();
                        self.retired.notify_one();
                        return WriteResult::End;
                    }
                }
                Err(error) => {
                    tracing::warn!(%error, node_id = %node.node_id, "could not record node sighting");
                    report.retry = true;
                    // An outcome received during the call supersedes the
                    // one we tried to write, even if the error text matches.
                    for failure in failures {
                        report
                            .places
                            .failures
                            .entry(failure.shard)
                            .or_insert(failure);
                    }
                    report.clear.extend(clear);
                    return if ended {
                        WriteResult::End
                    } else {
                        WriteResult::Retry
                    };
                }
            }
        }
        WriteResult::Published {
            failed: !failures.is_empty(),
            ended,
            clear,
        }
    }

    async fn clear_failures(&self, store: &dyn ControlRepository, clear: BTreeSet<ShardId>) {
        let node = &self.registration;
        for shard in clear {
            // Repeating the delete is harmless. The statement checks the
            // lease owner and can only delete failures in its snapshot.
            if let Err(error) = store_call(store.clear_take_failures(shard, node.node_id)).await {
                tracing::warn!(%error, shard = shard.0, "could not clear take failures");
                self.report
                    .lock()
                    .expect("stream lock poisoned")
                    .clear
                    .insert(shard);
            }
        }
    }
}

enum WriteKind {
    Registration,
    Refresh,
    Reservation(Instant),
}

enum WriteResult {
    Published {
        failed: bool,
        ended: bool,
        clear: BTreeSet<ShardId>,
    },
    Retry,
    End,
}
