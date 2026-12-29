//! How a commit on DSQL tells the background loops what it has written.
//!
//! Until `COMMIT` is sent, whatever ends the transaction ends it without a trace: an error, a
//! rollback, or a caller that goes away. From then on the server alone decides, and the rows
//! may be there however little the caller learns. So everything is told that a transaction
//! wrote for which `COMMIT` was sent, unless DSQL answers that another transaction came first.
//!
//! A caller can go away while its `COMMIT` is under way. Its connection then stays with the
//! reservoir until the server has answered ([`super::operation`]), but nobody reads that
//! answer. The loops are told when the caller goes, which can be a moment before the rows are
//! there. A loop that looks in vain looks again after a second, so the work isn't late by more
//! than that.

use sqlx::{Postgres, Transaction};

use super::DsqlRunRepository;
use crate::wakes::{StoreWakes, Written};

/// Commit `tx` and tell the loops what it has written.
pub(super) async fn commit_and_tell(
    tx: Transaction<'_, Postgres>,
    wakes: &StoreWakes,
    written: Written,
) -> sqlx::Result<()> {
    /// Tells when it goes, so that a caller that goes away has told too.
    struct UnderWay<'a> {
        wakes: &'a StoreWakes,
        written: Written,
    }

    impl Drop for UnderWay<'_> {
        fn drop(&mut self) {
            self.wakes.tell(std::mem::take(&mut self.written));
        }
    }

    let mut under_way = UnderWay { wakes, written };
    let result = tx.commit().await;
    if let Err(error) = &result
        && DsqlRunRepository::is_serialization_failure(error)
    {
        under_way.written = Written::default();
    }
    result
}
