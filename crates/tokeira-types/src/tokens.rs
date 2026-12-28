//! Opaque fencing tokens that tie a poll response to its completion.
//!
//! When the broker dispatches a task it embeds a token containing the run key,
//! sequence, attempt, and shard epoch. The worker echoes this token back on
//! completion. The run's stored state decides whether the token still names its
//! current, started task, so a completion delayed past a retry, a timeout or
//! another answer is refused.
//!
//! The shard epoch takes no part in that decision. The run's shard can move to
//! another node while a worker holds the task, and v1.32.0 accepts the reply
//! there. An epoch newer than the one a node holds its lease at only shows that
//! node that it no longer owns the shard, as the shard clock in v1.32.0's tokens
//! does (service/history/api/consistency_checker.go:201-226 @ v1.32.0). It then
//! asks the worker to send the reply again. 0.9.1 reads the field too: both
//! releases serve one store during an upgrade, and each gets the tokens the
//! other issued.

use serde::{Deserialize, Serialize};

use crate::{LogicalTaskSeq, RunKey, ShardEpoch};

/// Opaque token that binds a workflow task to a specific
/// run, sequence, started event, and attempt.
///
/// Workflow-task tokens carry enough information for the
/// server to reject stale completions after retries or
/// delayed network delivery. When a worker completes a
/// workflow task, or reports that it failed, it echoes this
/// token back; the reply is accepted only for the run's
/// started task of this sequence, started event, and attempt.
///
/// See `docs/architecture/010-history-as-authority.md` for
/// the fencing model that relies on these tokens.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkflowTaskToken {
    /// Durable row key identifying the run.
    pub run_key: RunKey,
    /// Logical task sequence at the time the task was started.
    /// Used to detect completions for an outdated task.
    pub logical_seq: LogicalTaskSeq,
    /// History event ID of the `WorkflowTaskStarted` event.
    /// Anchors the token to a specific point in the history.
    pub started_event_id: i64,
    /// One-based attempt counter for this task. Incremented
    /// on each retry of the same logical task.
    pub attempt: u32,
    /// Shard epoch at the time the task was dispatched. It never
    /// decides whether the token still names its task (see the
    /// module documentation).
    pub shard_epoch: ShardEpoch,
}

/// Opaque token that binds an activity task to a specific
/// run, activity, scheduled event, and attempt.
///
/// Analogous to [`WorkflowTaskToken`] but for activity tasks.
/// The runtime validates this token when an activity reports
/// completion, failure, or heartbeat.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ActivityTaskToken {
    /// Durable row key identifying the parent run.
    pub run_key: RunKey,
    /// Application-level activity identifier (unique within
    /// the run).
    pub activity_id: String,
    /// History event ID of the `ActivityTaskScheduled` event.
    pub schedule_event_id: i64,
    /// One-based attempt counter. Incremented on each retry.
    pub attempt: u32,
    /// Shard epoch at the time the task was dispatched. It never
    /// decides whether the token still names its task (see the
    /// module documentation).
    pub shard_epoch: ShardEpoch,
}

/// Unified task token enum covering both task kinds.
///
/// The edge layer deserialises the opaque token bytes into
/// this enum to determine which validation path to follow.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum TaskToken {
    /// Token for a workflow task.
    Workflow(WorkflowTaskToken),
    /// Token for an activity task.
    Activity(ActivityTaskToken),
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn activity_task_token_roundtrip_fidelity() {
        let token = ActivityTaskToken {
            run_key: RunKey::new(),
            activity_id: "activity-1".to_string(),
            schedule_event_id: 42,
            attempt: 3,
            shard_epoch: ShardEpoch::ZERO,
        };

        let cloned = token.clone();
        assert_eq!(cloned, token);
        assert_eq!(cloned.activity_id, "activity-1");
        assert_eq!(cloned.schedule_event_id, 42);
        assert_eq!(cloned.attempt, 3);
        assert_eq!(cloned.shard_epoch, ShardEpoch::ZERO);
    }
}
