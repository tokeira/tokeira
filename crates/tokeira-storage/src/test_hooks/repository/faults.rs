//! Backend-shaped failures preserve the error classes consumed by callers.

use std::{borrow::Cow, error::Error, io};

use anyhow::Result;
use sqlx::error::{DatabaseError, ErrorKind};

use super::super::StoreFault;
use crate::{CommitResult, DeleteRunResult, PairCommitResult, PlacementPage};

// SQLx does not expose construction of PgDatabaseError. Repository callers inspect the
// DatabaseError SQLSTATE, not the concrete driver type; keep that exact surface.
#[derive(Debug, thiserror::Error)]
#[error("serialization failure")]
struct SerializationFailure;

impl DatabaseError for SerializationFailure {
    fn message(&self) -> &str {
        "serialization failure"
    }
    fn code(&self) -> Option<Cow<'_, str>> {
        Some(Cow::Borrowed("40001"))
    }
    fn as_error(&self) -> &(dyn Error + Send + Sync + 'static) {
        self
    }
    fn as_error_mut(&mut self) -> &mut (dyn Error + Send + Sync + 'static) {
        self
    }
    fn into_error(self: Box<Self>) -> Box<dyn Error + Send + Sync + 'static> {
        self
    }
    fn kind(&self) -> ErrorKind {
        ErrorKind::Other
    }
}

pub(super) fn error(fault: StoreFault) -> anyhow::Error {
    match fault {
        StoreFault::SerializationConflict => {
            sqlx::Error::Database(Box::new(SerializationFailure)).into()
        }
        // dsql/run_repository/mod.rs:563–580 classifies the SQLx I/O cause;
        // commit.rs:235–253 preserves non-serialization commit errors.
        StoreFault::TimeoutBeforeApply | StoreFault::LateLanding => sqlx::Error::Io(
            io::Error::new(io::ErrorKind::TimedOut, "store operation timed out"),
        )
        .into(),
        StoreFault::AmbiguousAfterApply => sqlx::Error::Io(io::Error::new(
            io::ErrorKind::ConnectionReset,
            "store reply lost after application",
        ))
        .into(),
    }
}

/// Preserve the SQLx SQLSTATE or I/O cause returned by ordinary DSQL operations.
pub fn raw<T>(fault: StoreFault) -> Result<T> {
    Err(error(fault))
}

pub(super) fn activity_start_observation(fault: StoreFault) -> Result<bool> {
    // dsql/run_repository/mod.rs::validate_activity_start_observation treats a
    // changed transaction read set as an instruction to reread authority.
    if fault == StoreFault::SerializationConflict {
        Ok(false)
    } else {
        raw(fault)
    }
}

pub(super) fn commit(fault: StoreFault, reason: &str) -> Result<CommitResult> {
    // dsql/run_repository/commit.rs:126–133,235–253 and successor.rs:106–120
    // normalize 40001 but leave transport failures in the error chain.
    if fault == StoreFault::SerializationConflict {
        Ok(CommitResult::Conflict {
            reason: reason.into(),
        })
    } else {
        raw(fault)
    }
}

pub(super) fn pair(fault: StoreFault) -> Result<PairCommitResult> {
    // dsql/run_repository/pair.rs:40–61 classifies errors from the whole pair.
    if fault == StoreFault::SerializationConflict {
        Ok(PairCommitResult::Conflict {
            reason: "DSQL pair serialization conflict".into(),
        })
    } else {
        raw(fault)
    }
}

pub(super) fn delete(fault: StoreFault) -> Result<DeleteRunResult> {
    // dsql/run_repository/delete.rs:192–200 only normalizes the commit conflict.
    if fault == StoreFault::SerializationConflict {
        Ok(DeleteRunResult::Conflict {
            reason: "DSQL serialization conflict".into(),
        })
    } else {
        raw(fault)
    }
}

pub(super) fn placement(fault: StoreFault) -> Result<PlacementPage> {
    // dsql/run_repository/placement.rs:126–163 turns both 40001 and I/O failures
    // into a retry page, including a page whose commit reply was lost.
    Ok(PlacementPage::Retry {
        cause: format!("{:#}", error(fault)),
    })
}

pub(super) fn lease<T>(fault: StoreFault, operation: &str) -> Result<T> {
    // dsql/run_repository/leases.rs:157–162,217–221 keeps acquisition/renewal
    // context. Relinquish's commit (line 314) propagates SQLx unchanged.
    let context = match (operation, fault) {
        ("try_acquire_bundle", StoreFault::SerializationConflict) => {
            Some("DSQL serialization conflict during lease acquire")
        }
        ("renew_bundle", StoreFault::SerializationConflict) => {
            Some("DSQL serialization conflict during lease renewal")
        }
        ("try_acquire_bundle", _) => Some("failed to commit shard lease acquire"),
        ("renew_bundle", _) => Some("failed to commit shard lease renewal"),
        ("list_bundle_leases", _) => Some("failed to list shard leases"),
        _ => None,
    };
    Err(match context {
        Some(context) => error(fault).context(context),
        None => error(fault),
    })
}

pub(super) fn workflow_repair<T>(fault: StoreFault) -> Result<T> {
    // dsql/run_repository/mod.rs:1208–1219 preserves a retryable repair domain.
    if fault == StoreFault::SerializationConflict {
        Err(crate::WorkflowDispatchRepairConflict.into())
    } else {
        raw(fault)
    }
}

pub(super) fn activity_repair<T>(fault: StoreFault) -> Result<T> {
    // dsql/run_repository/mod.rs:1235–1246 uses the activity repair counterpart.
    if fault == StoreFault::SerializationConflict {
        Err(crate::ActivityDispatchRepairConflict.into())
    } else {
        raw(fault)
    }
}

pub(super) fn task_queue_config(fault: StoreFault) -> Result<crate::TaskQueueConfigCasResult> {
    // dsql/task_queue_config.rs:100–105,150–153 maps a failed serialization to
    // the same zero-row CAS result as a stale revision.
    if fault == StoreFault::SerializationConflict {
        Ok(crate::TaskQueueConfigCasResult::Conflict)
    } else {
        raw(fault)
    }
}

pub(super) fn deployment(fault: StoreFault) -> Result<crate::DeploymentCasResult> {
    // dsql/worker_deployment_repository.rs:174–186,239–251 normalizes write
    // and commit serialization failures; transport causes remain SQLx errors.
    if fault == StoreFault::SerializationConflict {
        Ok(crate::DeploymentCasResult::Conflict)
    } else {
        raw(fault)
    }
}

pub(super) fn provenance<T>(fault: StoreFault) -> Result<T> {
    // dsql/worker_task_provenance.rs:139,183,219,228–236 erases every backend
    // error into Unavailable, including 40001; DigestConflict is data validation.
    Err(crate::WorkerTaskProvenanceError::Unavailable {
        message: error(fault).to_string(),
    }
    .into())
}

pub(super) fn node(fault: StoreFault) -> Result<crate::NodePersistOutcome> {
    // dsql/chasm_node.rs:579–586,707–714 uses this commit conflict for both
    // dirty-node batches and atomic node/current-pointer creation.
    if fault == StoreFault::SerializationConflict {
        Ok(crate::NodePersistOutcome::Conflict {
            reason: "dsql serialization failure at commit".into(),
        })
    } else {
        raw(fault)
    }
}

pub(super) fn controller_claim(
    fault: StoreFault,
) -> Result<Option<crate::ClaimedWorkerComputeController>> {
    // dsql/worker_compute_repository.rs:765–776 makes a commit conflict an
    // unclaimed controller; it does not fabricate a successful claim.
    if fault == StoreFault::SerializationConflict {
        Ok(None)
    } else {
        raw(fault)
    }
}

pub(super) fn controller_commit(
    fault: StoreFault,
) -> Result<crate::WorkerComputeControllerCommitResult> {
    // dsql/worker_compute_repository.rs:858–863 preserves the decision CAS shape.
    if fault == StoreFault::SerializationConflict {
        Ok(crate::WorkerComputeControllerCommitResult::Conflict)
    } else {
        raw(fault)
    }
}

pub(super) fn action_claim(
    fault: StoreFault,
) -> Result<Vec<crate::ClaimedWorkerComputeProviderAction>> {
    // dsql/worker_compute_repository.rs:1061–1066 returns an empty claim page
    // when its commit loses serialization, so no provider work can start.
    if fault == StoreFault::SerializationConflict {
        Ok(Vec::new())
    } else {
        raw(fault)
    }
}

pub(super) fn action_finalize(
    fault: StoreFault,
) -> Result<crate::WorkerComputeActionFinalizeResult> {
    // dsql/worker_compute_repository.rs:1287–1292 treats a serialization loss
    // as a stale delivery claim, preserving the action's fence.
    if fault == StoreFault::SerializationConflict {
        Ok(crate::WorkerComputeActionFinalizeResult::StaleClaim)
    } else {
        raw(fault)
    }
}
