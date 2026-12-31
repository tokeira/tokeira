//! How a commit on DSQL tells the background loops what it has written.
//!
//! Until `COMMIT` is sent, whatever ends the transaction ends it without a trace: an error, a
//! rollback, or a caller that goes away. From then on the server alone decides, and the rows
//! may be there however little the caller learns. So everything is told that a transaction
//! wrote for which `COMMIT` was sent, unless DSQL's answer is certain to be a refusal.
//!
//! While `COMMIT` is under way nobody knows how long the server still takes, nor whether it is
//! done and only its answer is missing. One wake-up could be spent on looks that find nothing,
//! and the look that finds the rows would come late. So the loops are told every tenth of a
//! second until the answer is there, and once more then. Meanwhile they keep the pace that they
//! have while there is work. DSQL answers within 10 to 40 ms as a rule, and then they are told
//! once.
//!
//! A caller can go away meanwhile. Then what was written stays with the connection
//! ([`super::operation`]). The loops are told when the caller goes, every tenth of a second
//! while the reservoir settles the connection, and once more when that is settled or closed.
//!
//! DSQL may apply a commit after its connection was closed. The looks that follow a wake-up
//! after one, two and four seconds find those rows, so they are found later than usual by
//! about as long as they were late. If the server refuses the commit after more than a tenth
//! of a second, or after its caller has gone, the loops look in vain.

use std::sync::Arc;

use sqlx::{Postgres, Transaction};

use super::{
    operation::{ConnectionFlags, checked_out},
    record_write::lost_to_another,
    run_repository::pair::is_size_refusal,
};
use crate::wakes::{Sent, StoreWakes, Written, telling_until};

/// What a transaction wrote for which `COMMIT` was sent. The loops are told when this is
/// dropped, so whoever has it last can't forget them.
#[derive(Debug)]
pub(super) struct UnderWay {
    wakes: Arc<StoreWakes>,
    written: Written,
    _sent: Option<Sent>,
}

impl UnderWay {
    /// `COMMIT` is sent now.
    fn new(wakes: &Arc<StoreWakes>, written: Written) -> Self {
        Self {
            _sent: wakes.sent(&written),
            wakes: Arc::clone(wakes),
            written,
        }
    }

    /// Tell the loops although it isn't over: the server may have applied it already.
    pub(super) fn tell(&self) {
        self.wakes.tell(self.written.clone());
    }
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
        commit: Some(UnderWay::new(wakes, written)),
        connection: checked_out(),
    };
    let result = telling_until(tx.commit(), || {
        if let Some(commit) = &attended.commit {
            commit.tell();
        }
    })
    .await;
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
