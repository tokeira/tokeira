//! How a write that depends on a row ends.
//!
//! Such a write reads the row, judges it and changes it in one transaction. If another
//! writer of the row commits first, DSQL refuses the transaction with SQLSTATE 40001. That
//! says nothing about whether the write still fits, so the caller reads the row again in a
//! new transaction and judges it again.

use std::sync::Arc;

use anyhow::Result;
use sqlx::{Postgres, Transaction};

use super::{DsqlRunRepository, commit_wakes::commit_and_tell};
use crate::wakes::{StoreWakes, Written};

/// What one attempt did before its transaction ends, with the answer for the caller.
#[derive(Debug)]
pub(super) enum Attempt<T> {
    /// It wrote nothing.
    Unchanged(T),
    /// What it wrote has to be committed.
    Written(T),
}

/// End the transaction of `attempt`. `None` means that another writer came first, and that
/// the row has to be judged again.
///
/// `written` is what the attempt wrote and whom to tell of it, for rows that a background
/// loop looks for.
pub(super) async fn finish<T>(
    tx: Transaction<'_, Postgres>,
    attempt: Result<Attempt<T>>,
    written: Option<(&Arc<StoreWakes>, Written)>,
) -> Result<Option<T>> {
    let error = match attempt {
        Ok(Attempt::Unchanged(answer)) => {
            tx.rollback().await?;
            return Ok(Some(answer));
        }
        Ok(Attempt::Written(answer)) => {
            let committed = match written {
                Some((wakes, written)) => commit_and_tell(tx, wakes, written).await,
                None => tx.commit().await,
            };
            match committed {
                Ok(()) => return Ok(Some(answer)),
                Err(error) => error.into(),
            }
        }
        Err(error) if came_second(&error) => {
            tx.rollback().await?;
            return Ok(None);
        }
        // The connection may be gone, and a rollback would then hide why.
        Err(error) => return Err(error),
    };
    if came_second(&error) {
        Ok(None)
    } else {
        Err(error)
    }
}

fn came_second(error: &anyhow::Error) -> bool {
    error.downcast_ref().is_some_and(lost_to_another)
}

/// Whether `error` says that another writer came first. DSQL can say so at any statement,
/// a read included, and at the commit. Two inserts of one key can also meet as a duplicate
/// key.
pub(super) fn lost_to_another(error: &sqlx::Error) -> bool {
    DsqlRunRepository::is_serialization_failure(error)
        || error
            .as_database_error()
            .is_some_and(|error| error.is_unique_violation())
}

#[cfg(all(test, feature = "test-support"))]
mod tests {
    use anyhow::Context;

    use super::*;
    use crate::test_hooks::{StoreFault, repository::backend_fault};

    #[test]
    fn a_refusal_for_another_writer_is_told_from_other_failures() {
        let error = |fault| backend_fault::<()>(fault).context("a read").unwrap_err();
        assert!(came_second(&error(StoreFault::SerializationConflict)));
        for fault in [
            StoreFault::TimeoutBeforeApply,
            StoreFault::AmbiguousAfterApply,
        ] {
            assert!(!came_second(&error(fault)));
        }
    }
}
