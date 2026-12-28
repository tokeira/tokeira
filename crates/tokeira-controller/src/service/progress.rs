//! Each controller dates stalls from its own observations. A store timestamp
//! can jump relative to that clock, and a restart has no earlier observation.

use std::{collections::BTreeMap, time::Duration};

use tokeira_storage::{MoveStage, UpgradeRows, UpgradeView};
use tokeira_types::ShardId;
use tokio::time::Instant;
use tracing::{info, warn};

use crate::{LiveMembership, NodeMembershipState};

// A minute exceeds normal recovery and lease expiry.
const MINUTE: Duration = Duration::from_secs(60);

// Two normal passes give a replacement stream time to restore its
// outstanding offers before announcing service or clearing a warning.
pub(super) const CONFIRM_SERVICE: Duration = Duration::from_secs(10);

#[derive(Debug, Default)]
pub(super) struct Progress {
    waiting: Option<Wait>,
    recorded: bool,
    begun: bool,
    removable: bool,
    moved: Option<(u32, Instant)>,
    stalled: Vec<String>,
    silent: BTreeMap<ShardId, Silence>,
}

#[derive(Debug)]
struct Silence {
    since: Instant,
    reported: Option<String>,
    clear_since: Option<Instant>,
}

#[derive(Debug)]
pub(super) enum Wait {
    Shards,
    Starting,
    Claim(String),
    OldNode(Duration),
    OpenNode(Duration),
}

impl Progress {
    pub(super) fn ready(&mut self, reason: Option<Wait>) -> bool {
        // A new heartbeat changes the age, but the operator still needs
        // the same action. A different claim owner is worth naming again.
        let before = std::mem::replace(&mut self.waiting, reason);
        match (&self.waiting, before) {
            (None, _) => return true,
            (Some(Wait::Shards), _)
            | (Some(Wait::Starting), Some(Wait::Starting))
            | (Some(Wait::OldNode(_)), Some(Wait::OldNode(_)))
            | (Some(Wait::OpenNode(_)), Some(Wait::OpenNode(_))) => {}
            (Some(Wait::Starting), _) => info!(
                "no shard can go back to an older node; this controller must run for three minutes before recording the end of the upgrade"
            ),
            (Some(Wait::Claim(owner)), Some(Wait::Claim(previous))) if *owner == previous => {}
            (Some(Wait::Claim(owner)), _) => info!(
                "no shard can go back to an older node; the upgrade waits for the ownership claim of {owner} to clear"
            ),
            (Some(Wait::OpenNode(age)), _) => info!(
                "the upgrade waits for an older node whose controller has not confirmed its departure, last heard {} s ago",
                age.as_secs()
            ),
            (Some(Wait::OldNode(age)), _) => info!(
                "no shard can go back to an older node; the upgrade ends when no older node has been heard for two minutes, last heard {} s ago",
                age.as_secs()
            ),
        }
        false
    }

    pub(super) fn observe(
        &mut self,
        view: &UpgradeView,
        rows: &UpgradeRows,
        local: &LiveMembership,
        from: MoveStage,
        to: MoveStage,
        served_since: Option<Instant>,
    ) {
        let now = Instant::now();
        let (shards, moved) = (view.shards, view.moved);
        if from != to {
            info!(
                ?from,
                ?to,
                moved,
                shards,
                old_nodes = view.old_nodes,
                new_nodes = view.new_nodes,
                "upgrade stage changed"
            );
        }
        if view.recorded && !self.recorded {
            self.recorded = true;
            info!("migrations are recorded, only this release or later can start on the store");
        }
        if !self.begun && matches!(to, MoveStage::Moving | MoveStage::AllMoved) {
            self.begun = true;
            info!(shards, "the shard move has begun");
        }
        // The final mark can precede a failed recovery. Even without a
        // stage change, the next successful take may complete the move.
        if !self.removable
            && self.begun
            && served_since.is_some_and(|since| now.duration_since(since) >= CONFIRM_SERVICE)
        {
            self.removable = true;
            info!("no shard can go back to an older node; the older nodes can be removed");
        }
        if to == MoveStage::Finished {
            if from != to {
                info!("upgrade is finished");
                self.silent.clear();
                self.stalled.clear();
            }
            return;
        }

        self.report_silence(view, now);
        if to != MoveStage::Moving {
            self.moved = None;
            self.stalled.clear();
            return;
        }
        let (last, since) = self.moved.get_or_insert((moved, now));
        if moved > *last {
            *last = moved;
            *since = now;
            self.stalled.clear();
        }
        if now.duration_since(*since) < MINUTE {
            return;
        }
        // Sort by shard so a change in contact order alone is quiet.
        let mut left = BTreeMap::new();
        for waiting in &view.waiting {
            let owner = &waiting.owner;
            let who = if owner
                .parse()
                .ok()
                .and_then(|id| local.get(id))
                .is_some_and(|node| {
                    matches!(
                        node.membership_state,
                        NodeMembershipState::Active | NodeMembershipState::Draining
                    ) && now.duration_since(node.last_heartbeat) <= Duration::from_secs(30)
                }) {
                "this controller hears"
            } else if waiting.heard {
                "another controller hears"
            } else {
                "no controller of this release hears"
            };
            left.insert(
                waiting.shard,
                format!(
                    "shard {} stays on node {owner}, which {who}",
                    waiting.shard.0
                ),
            );
        }
        // Missing and lapsed unmarked leases have no live owner and
        // therefore don't appear in the list of owners we could ask.
        let marked = rows
            .leases
            .iter()
            .filter(|r| r.is_marked())
            .map(|r| r.bundle_id)
            .collect::<std::collections::BTreeSet<_>>();
        for shard in &view.free {
            if !marked.contains(shard) {
                left.insert(*shard, format!("shard {} has no live owner", shard.0));
            }
        }
        let left = left.into_values().collect::<Vec<_>>();
        if self.stalled != left {
            warn!(
                "stalled: {moved} of {shards} shards on this release; {}",
                left.join("; ")
            );
            self.stalled = left;
        }
    }

    fn report_silence(&mut self, view: &UpgradeView, now: Instant) {
        // A free shard can become a failing one without ever answering.
        // Repeated failures with the same node and error keep one warning.
        let mut silent = BTreeMap::new();
        for &shard in &view.free {
            silent.insert(shard, None);
        }
        for failure in &view.failing {
            silent.insert(
                failure.shard,
                failure
                    .failures
                    .iter()
                    .max_by_key(|f| (f.failed_at, f.node_id.0)),
            );
        }
        for &shard in view.recovering.keys() {
            silent.entry(shard).or_default();
        }
        // Missing offers between registration and the first heartbeat
        // don't prove that a silent shard has started answering.
        self.silent.retain(|s, entry| {
            if silent.contains_key(s) {
                entry.clear_since = None;
                true
            } else {
                now.duration_since(*entry.clear_since.get_or_insert(now)) < CONFIRM_SERVICE
            }
        });
        for (shard, failure) in silent {
            let entry = self.silent.entry(shard).or_insert(Silence {
                since: now,
                reported: None,
                clear_since: None,
            });
            if now.duration_since(entry.since) < MINUTE {
                continue;
            }
            let cause = match (view.recovering.get(&shard), failure) {
                (Some(node), _) => format!("node {node} is recovering it"),
                (None, Some(f)) => format!("node {} failed to take it: {}", f.node_id, f.error),
                (None, None) => "no take of it has failed".to_string(),
            };
            if entry.reported.as_ref() != Some(&cause) {
                warn!(
                    "moving: {} of {} shards on this release; shard {} answers nothing: {cause}",
                    view.moved, view.shards, shard.0
                );
                entry.reported = Some(cause);
            }
        }
    }
}
