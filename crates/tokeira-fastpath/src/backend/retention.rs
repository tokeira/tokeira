//! How long a workflow stays after it has closed.
//!
//! The time is decided with the close, from what the namespace says at that moment, and stays what
//! it is if the namespace changes that later. The workflow's row in the store has it, so what is to
//! be deleted can be found without a look at each run (`GenerateDeleteHistoryEventTask`,
//! `service/history/workflow/task_generator.go:339-365 @ v1.32.0`).

use std::time::Duration;

use anyhow::Result;
use async_trait::async_trait;
use time::OffsetDateTime;
use tokeira_types::{NamespaceId, RunKey};

use super::{FastPath, cross_run::found_in_time};
use crate::workflow::nanos;

/// How long it is if nobody knows the namespace (`defaultWorkflowRetention`,
/// `service/history/workflow/task_generator.go:107 @ v1.32.0`).
pub(super) const UNKNOWN: Duration = Duration::from_secs(24 * 60 * 60);

/// v1.32.0 adds a random time up to this, so that workflows that close together aren't all deleted
/// together (`history.retentionTimerJitterDuration`,
/// `common/dynamicconfig/constants.go:2216-2220 @ v1.32.0`).
pub(super) const SPREAD: Duration = Duration::from_secs(30 * 60);

/// Knows how long the namespaces keep their workflows.
#[async_trait]
pub trait NamespaceRetention: Send + Sync {
    /// How long `namespace_id` keeps a workflow that has closed. `None` if there is no such
    /// namespace. If this fails, the workflow doesn't close, and whoever wanted that tries again.
    async fn retention(&self, namespace_id: NamespaceId) -> Result<Option<Duration>>;
}

impl FastPath {
    /// When `run`, which closes at `closed_at`, may be deleted, in Unix nanoseconds.
    pub(super) async fn delete_at(
        &self,
        namespace_id: NamespaceId,
        run: RunKey,
        closed_at: OffsetDateTime,
    ) -> Result<i64> {
        let said = match &self.retention {
            Some(namespaces) => found_in_time(namespaces.retention(namespace_id)).await?,
            None => None,
        };
        // The keys of runs are random, so they are spread as well as random times are.
        let spread = run.0.as_u128() % SPREAD.as_nanos();
        // A time that these nanoseconds don't reach is as good as never.
        let stays = said.unwrap_or(UNKNOWN).as_nanos().saturating_add(spread);
        let stays = i64::try_from(stays).unwrap_or(i64::MAX);
        Ok(nanos(closed_at).saturating_add(stays))
    }
}
