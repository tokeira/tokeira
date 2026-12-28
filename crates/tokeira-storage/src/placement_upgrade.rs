//! The placement record from Tokeira 0.9.1. Postcard stores enum variants by
//! position, so reading the final phase still needs both earlier variants.

use serde::{Deserialize, Serialize};
use time::OffsetDateTime;
use tokeira_types::{RunKey, ShardId};
use uuid::Uuid;

/// Stable identity of this one-time placement algorithm.
pub const PLACEMENT_UPGRADE: &str = "execution-home-placement-v1";

/// Physical timer position. Ordering matches the DSQL primary key, including
/// the source shard so a copied destination cannot hide another source row.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct TimerPosition {
    /// Physical shard UUID, preserved even for an unrecognized legacy encoding.
    pub shard: Uuid,
    /// Existing timer deadline; relocation never restarts it.
    pub fire_at: OffsetDateTime,
    /// Run owning the timer.
    pub run_key: RunKey,
    /// Timer identity within its run.
    pub timer_id: String,
}

/// Durable phase and exclusive continuation of the startup migration.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum PlacementPhase {
    /// Inspect all hot rows, including rows omitted by the recovery index.
    Hot(Option<RunKey>),
    /// Inspect timers independently of hot-row placement.
    Timers(Option<TimerPosition>),
    /// No old page can write after the revision establishing this phase.
    Complete,
}

/// Committed totals and continuation, kept separate from workflow state.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlacementProgress {
    /// Current scan phase.
    pub phase: PlacementPhase,
    /// Hot rows examined, including unchanged rows.
    pub hot_examined: u64,
    /// Hot rows whose physical shard changed.
    pub hot_moved: u64,
    /// Timer keys examined; a moved destination may be encountered again.
    pub timers_examined: u64,
    /// Timer source rows removed after installing equivalent destinations.
    pub timers_moved: u64,
}

impl Default for PlacementProgress {
    fn default() -> Self {
        Self {
            phase: PlacementPhase::Hot(None),
            hot_examined: 0,
            hot_moved: 0,
            timers_examined: 0,
            timers_moved: 0,
        }
    }
}

impl PlacementProgress {
    /// Whether physical placement is ready for runtime construction.
    pub fn complete(&self) -> bool {
        matches!(self.phase, PlacementPhase::Complete)
    }
}

/// Reversible encoding already used by hot rows, leases and timers.
pub(crate) fn shard_uuid(shard: ShardId) -> Uuid {
    let mut bytes = *b"tokeira-shard-id";
    bytes[12..16].copy_from_slice(&shard.0.to_be_bytes());
    Uuid::from_bytes(bytes)
}
