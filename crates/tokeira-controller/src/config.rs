//! Placement controller configuration.

use std::time::Duration as StdDuration;

use serde::{Deserialize, Serialize};
use thiserror::Error;
use time::Duration;

/// Heartbeat intervals a node may miss before the controller suspects it.
///
/// One late heartbeat is ordinary jitter; three in a row on a stream that is
/// still open means the host has stopped (power loss, a hang, a partition that
/// left the connection open). A constant, not configuration: the bound scales
/// with `heartbeat_interval`, which is the setting an operator already owns.
pub const MISSED_HEARTBEATS_BEFORE_SUSPECT: u32 = 3;

/// Configuration for active-active placement controllers.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ControllerConfig {
    pub controller_addr: String,
    /// How often runtimes heartbeat on their membership streams. It must
    /// match the runtimes' own interval (`infrastructure.placement.heartbeat_interval_ms`):
    /// the controller suspects a node that misses
    /// [`MISSED_HEARTBEATS_BEFORE_SUSPECT`] of them in a row.
    pub heartbeat_interval: Duration,
    /// How long a node may stay silent, counted from its last heartbeat,
    /// before the controller declares it lost, whether its stream closed or
    /// its heartbeats stopped.
    pub grace_interval: Duration,
    pub snapshot_publish_interval: Duration,
    pub bundle_count: u32,
    pub partition_count: u32,
    pub shard_count: u32,
    pub hash_version: u32,
}

impl Default for ControllerConfig {
    fn default() -> Self {
        Self {
            controller_addr: "127.0.0.1:7240".to_owned(),
            heartbeat_interval: Duration::seconds(5),
            grace_interval: Duration::seconds(15),
            snapshot_publish_interval: Duration::seconds(1),
            bundle_count: 64,
            partition_count: 1024,
            shard_count: 64,
            hash_version: 1,
        }
    }
}

impl ControllerConfig {
    /// How long an active node may go without a heartbeat before the
    /// controller suspects it: [`MISSED_HEARTBEATS_BEFORE_SUSPECT`] heartbeat
    /// intervals. A non-positive interval, which [`validate`](Self::validate)
    /// refuses, suspects no node rather than every node.
    pub fn suspect_after(&self) -> StdDuration {
        self.late_after()
            .saturating_mul(MISSED_HEARTBEATS_BEFORE_SUSPECT)
    }

    /// How long a node can be silent before a heartbeat is overdue. With a
    /// non-positive interval, which [`validate`](Self::validate) refuses, none is.
    pub(crate) fn late_after(&self) -> StdDuration {
        positive(self.heartbeat_interval).unwrap_or(StdDuration::MAX)
    }

    /// How long a node may go without a heartbeat before the controller
    /// declares it lost: the grace interval, whether the grace began with the
    /// node's silence or with its stream closing. A non-positive interval,
    /// which [`validate`](Self::validate) refuses, loses no node.
    pub fn lost_after(&self) -> StdDuration {
        positive(self.grace_interval).unwrap_or(StdDuration::MAX)
    }

    pub fn validate(&self) -> Result<(), ControllerConfigError> {
        if self.bundle_count == 0 {
            return Err(ControllerConfigError::ZeroBundleCount);
        }
        if self.partition_count == 0 {
            return Err(ControllerConfigError::ZeroPartitionCount);
        }
        if self.shard_count == 0 {
            return Err(ControllerConfigError::ZeroShardCount);
        }
        // Nodes and durable state use one execution-home hash until an
        // explicit placement migration supports different cardinalities.
        if self.shard_count != self.bundle_count {
            return Err(ControllerConfigError::UnequalHomeCounts {
                shard_count: self.shard_count,
                bundle_count: self.bundle_count,
            });
        }
        if self.heartbeat_interval <= Duration::ZERO {
            return Err(ControllerConfigError::NonPositiveHeartbeatInterval);
        }
        if self.grace_interval < self.heartbeat_interval {
            return Err(ControllerConfigError::GraceShorterThanHeartbeat);
        }
        Ok(())
    }
}

fn positive(duration: Duration) -> Option<StdDuration> {
    StdDuration::try_from(duration)
        .ok()
        .filter(|duration| !duration.is_zero())
}

#[derive(Clone, Copy, Debug, Error, PartialEq, Eq)]
pub enum ControllerConfigError {
    #[error("bundle_count must be greater than zero")]
    ZeroBundleCount,
    #[error("partition_count must be greater than zero")]
    ZeroPartitionCount,
    #[error("shard_count must be greater than zero")]
    ZeroShardCount,
    /// Different execution-home cardinalities cannot be served without migration.
    #[error(
        "placement.shard_count ({shard_count}) must equal placement.bundle_count ({bundle_count}) for workflow dispatch; preserve the existing durable placement count; automatic repartitioning is not supported"
    )]
    UnequalHomeCounts {
        /// Cardinality already used by durable execution placement.
        shard_count: u32,
        /// Cardinality advertised for acquired placement bundles.
        bundle_count: u32,
    },
    #[error("heartbeat_interval must be positive")]
    NonPositiveHeartbeatInterval,
    #[error("grace_interval must be at least heartbeat_interval")]
    GraceShorterThanHeartbeat,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unequal_execution_home_counts_are_rejected() {
        for (shard_count, bundle_count) in [(8, 4), (4, 8)] {
            let config = ControllerConfig {
                shard_count,
                bundle_count,
                ..Default::default()
            };
            assert_eq!(
                config.validate(),
                Err(ControllerConfigError::UnequalHomeCounts {
                    shard_count,
                    bundle_count
                })
            );
            let message = config.validate().unwrap_err().to_string();
            assert!(message.contains(&format!("placement.shard_count ({shard_count})")));
            assert!(message.contains(&format!("placement.bundle_count ({bundle_count})")));
            assert!(message.contains("automatic repartitioning is not supported"));
        }
        ControllerConfig::default().validate().unwrap();
        ControllerConfig {
            shard_count: 8,
            bundle_count: 8,
            ..Default::default()
        }
        .validate()
        .unwrap();
    }
}
