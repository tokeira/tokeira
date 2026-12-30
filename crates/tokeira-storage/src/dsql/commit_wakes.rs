//! How a commit on DSQL tells the background loops what it has written.
//!
//! Until `COMMIT` is sent, whatever ends the transaction ends it without a trace: an error, a
//! rollback, or a caller that goes away. From then on the server alone decides, and the rows
//! may be there however little the caller learns. So everything is told that a transaction
//! wrote for which `COMMIT` was sent, unless DSQL's answer is certain to be a refusal.
//!
//! A caller can go away while its `COMMIT` is under way, and nobody knows then how long the
//! server still takes. A wake-up at that moment would be spent on looks that find nothing, and
//! the look that finds the rows would come late. So what was written stays with the connection
//! ([`super::operation`]), and the loops are told when the reservoir is done with that: once
//! it has read what the server owed, or has closed the connection. DSQL may still apply a
//! commit whose connection was closed. The looks that follow a wake-up after one, two and four
//! seconds find those rows.

use std::sync::Arc;

use sqlx::{Postgres, Transaction};

use super::{
    operation::{ConnectionFlags, checked_out},
    record_write::lost_to_another,
    run_repository::pair::is_size_refusal,
};
use crate::wakes::{StoreWakes, Written};

/// What a transaction wrote for which `COMMIT` was sent. The loops are told when this is
/// dropped, so whoever has it last can't forget them.
#[derive(Debug)]
pub(super) struct UnderWay {
    wakes: Arc<StoreWakes>,
    written: Written,
}

impl Drop for UnderWay {
    fn drop(&mut self) {
        self.wakes.tell(std::mem::take(&mut self.written));
    }
}

/// Commit `tx` and tell the loops what it has written.
pub(super) async fn commit_and_tell(
    tx: Transaction<'_, Postgres>,
    wakes: &Arc<StoreWakes>,
    written: Written,
) -> sqlx::Result<()> {
    /// Leaves the commit with its connection if the caller goes away.
    struct Attended {
        commit: Option<UnderWay>,
        /// None if the connection isn't the reservoir's. Nobody would settle it, so the loops
        /// are told at once.
        connection: Option<ConnectionFlags>,
    }

    impl Drop for Attended {
        fn drop(&mut self) {
            if let Some(connection) = &self.connection
                && let Some(commit) = self.commit.take()
            {
                connection.leave_commit(commit);
            }
        }
    }

    let mut attended = Attended {
        commit: Some(UnderWay {
            wakes: Arc::clone(wakes),
            written,
        }),
        connection: checked_out(),
    };
    let result = tx.commit().await;
    if let Some(mut commit) = attended.commit.take()
        && result.as_ref().is_err_and(certainly_refused)
    {
        commit.written = Written::default();
    }
    result
}

/// Whether the answer to `COMMIT` says for certain that nothing was applied: another
/// transaction came first, or this one was too large. Any other answer counts as unknown. If
/// it was a refusal after all, that costs one look in vain.
fn certainly_refused(error: &sqlx::Error) -> bool {
    lost_to_another(error)
        || error
            .as_database_error()
            .is_some_and(|error| is_size_refusal(error.code().as_deref(), error.message()))
}
