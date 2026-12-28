//! Compatibility with completed outbound recovery. New stores write the
//! same empty marker and snapshots retain its positional field. A pending
//! child from an earlier release can still need its parentage verified.

use serde::{Deserialize, Serialize};
use tokeira_kernel::WorkflowState;
use tokeira_types::RunKey;

#[cfg(feature = "dsql")]
use crate::schema_contract::sha256_hex;

#[cfg(feature = "dsql")]
pub(crate) const OUTBOUND_UPGRADE: &str = "outbound-recovery-v1";

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct OutboundUpgradeProgress {
    /// Exclusive revision checked by every page and completion write.
    pub revision: u64,
    /// Original reviewed inventory digest, retained across interruption.
    pub plan_digest: String,
    /// Exact operator repair evidence used by this preparation.
    pub repairs_digest: String,
    /// Last fully prepared run in UUID order.
    pub after: Option<RunKey>,
    /// Number of source records committed by this preparation.
    pub examined: u64,
    /// Closed legacy records whose old deliveries cannot be established.
    pub historical_unknown: u64,
    /// Only this final marker permits runtime construction.
    pub complete: bool,
}

impl OutboundUpgradeProgress {
    /// The completed record of a store without a run to prepare. The digests say that
    /// nobody reviewed a plan or supplied a repair.
    #[cfg(feature = "dsql")]
    pub(crate) fn of_empty_store(revision: u64) -> Self {
        Self {
            revision,
            complete: true,
            plan_digest: sha256_hex(b"empty-outbound-recovery-v1"),
            repairs_digest: sha256_hex(b"no-repairs"),
            ..Self::default()
        }
    }
}

/// Matching every parent coordinate prevents an unrelated workflow-ID reuse from
/// being adopted. The original first run must exist; a later successor alone is
/// insufficient evidence of how the original child was created.
pub fn verified_legacy_child(
    parent: &WorkflowState,
    initiation: i64,
    child: &WorkflowState,
) -> bool {
    parent.children.get(&initiation).is_some_and(|pending| {
        pending.namespace_id == child.namespace_id && pending.child_workflow_id == child.workflow_id
    }) && child.parent_run_key == Some(parent.run_key)
        && child.parent_namespace_id == Some(parent.namespace_id)
        && child.parent_workflow_id.as_ref() == Some(&parent.workflow_id)
        && child.parent_run_id == Some(parent.run_id)
        && child.parent_initiated_event_id == initiation
        && child.first_execution_run_id.unwrap_or(child.run_id) == child.run_id
}
