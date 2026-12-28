//! Which errors say that the database failed, and not that it refused the call.
//!
//! A caller can make such a call again, as it would after any lost answer. Everything that a
//! backend decides about a call has a type or a result of its own and isn't an outage.

#[cfg(any(feature = "dsql", feature = "test-support"))]
use sqlx::postgres::{PgDatabaseError, PgSeverity};

/// Whether `error` comes from a database that didn't answer, went away or asks for the
/// transaction again, so that the same call can succeed later.
///
/// v1.32.0 answers a failed database call with `UNAVAILABLE`
/// (`common/persistence/sql/common.go:52-80, 128-137 @ v1.32.0`). An error that names a fault
/// of the statement itself, such as a missing column, isn't counted here: no repetition
/// helps it.
#[cfg(any(feature = "dsql", feature = "test-support"))]
pub fn is_store_outage(error: &anyhow::Error) -> bool {
    breaks_connection(error)
        || sqlx_causes(error).any(|error| match error {
            sqlx::Error::PoolTimedOut | sqlx::Error::WorkerCrashed => true,
            // A serialization failure that no caller resolved, and SQLSTATE's class of
            // connection exceptions.
            sqlx::Error::Database(database) => database
                .code()
                .is_some_and(|code| code == "40001" || code.starts_with("08")),
            _ => false,
        })
}

/// A store without a database has no outages.
#[cfg(not(any(feature = "dsql", feature = "test-support")))]
pub fn is_store_outage(_error: &anyhow::Error) -> bool {
    false
}

/// Whether a cause of `error` leaves the connection it came from unusable
/// ([`ends_session`]).
#[cfg(any(feature = "dsql", feature = "test-support"))]
pub(crate) fn breaks_connection(error: &anyhow::Error) -> bool {
    sqlx_causes(error).any(ends_session)
}

/// Whether `error` leaves the connection it came from unusable.
///
/// An IO or TLS error means the stream is gone. A protocol error means sqlx
/// read a message it did not expect, so the stream's position is unknown. A
/// FATAL or PANIC error response is the server ending the session; PostgreSQL
/// closes the connection after sending one. Every other database error leaves
/// the session usable, and sqlx's rollback-on-drop cleans up any transaction.
#[cfg(any(feature = "dsql", feature = "test-support"))]
pub(crate) fn ends_session(error: &sqlx::Error) -> bool {
    match error {
        sqlx::Error::Io(_) | sqlx::Error::Tls(_) | sqlx::Error::Protocol(_) => true,
        sqlx::Error::Database(database) => database
            .try_downcast_ref::<PgDatabaseError>()
            .is_some_and(|database| {
                matches!(database.severity(), PgSeverity::Fatal | PgSeverity::Panic)
            }),
        _ => false,
    }
}

#[cfg(any(feature = "dsql", feature = "test-support"))]
fn sqlx_causes(error: &anyhow::Error) -> impl Iterator<Item = &sqlx::Error> {
    error
        .chain()
        .filter_map(|cause| cause.downcast_ref::<sqlx::Error>())
}

#[cfg(all(test, feature = "test-support"))]
mod tests {
    use super::*;
    use crate::test_hooks::{StoreFault, repository::backend_fault};

    #[test]
    fn an_outage_is_a_database_that_failed_and_not_one_that_refused() {
        for fault in [
            StoreFault::SerializationConflict,
            StoreFault::TimeoutBeforeApply,
            StoreFault::AmbiguousAfterApply,
        ] {
            let error = backend_fault::<()>(fault).unwrap_err();
            assert!(is_store_outage(&error), "{fault:?}");
            assert!(is_store_outage(&error.context("loading")), "{fault:?}");
        }
        assert!(is_store_outage(&sqlx::Error::PoolTimedOut.into()));
        assert!(!is_store_outage(&sqlx::Error::RowNotFound.into()));
        assert!(!is_store_outage(&anyhow::anyhow!("lease fence lost")));
    }
}
