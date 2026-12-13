//! The scope every DSQL storage operation runs in.
//!
//! [`in_operation`] does three things for an operation. It attaches the
//! operation's `dsql.<operation>` span, which statement accounting charges each
//! round trip to (`tokeira_observability::statement_accounting`). It makes sure
//! no connection the operation broke is handed to another caller. And it makes
//! sure a connection the operation left in the middle of an exchange is settled
//! before anyone uses it again.
//!
//! Every checkout inside an operation registers its connection's
//! `ConnectionFlags` in a task-local scope. How the operation ends decides
//! what happens to them:
//!
//! - **It broke a connection.** Its transport failed (an IO, TLS or protocol
//!   error) or the server ended the session with a FATAL error. Nothing on the
//!   connection says so afterwards: sqlx has no synchronous health check. So
//!   every registered connection is marked *broken*, and the reservoir retires
//!   it.
//! - **It failed in any other way, or its future was dropped before it
//!   finished.** A transaction may still be open: sqlx queues a `ROLLBACK` for a
//!   dropped transaction and sends it only with the connection's next
//!   statement, and a future dropped while waiting leaves replies owed. So every
//!   registered connection is marked *unsettled*, and the reservoir's settler
//!   reads what is owed and rolls back before the connection serves again. A
//!   caller giving up never costs a connection.
//! - **It succeeded.** Nothing is marked.
//!
//! The marks land after the operation's permit dropped, so the connection may
//! already be back in the ready stack; that is why checkout and the scanner
//! look at the flags, not only the return path. A caller that takes the
//! connection in that window is safe: sqlx flushes a queued `ROLLBACK` and
//! reads owed replies before its first statement, and the settler's own
//! `ROLLBACK` outside a transaction only warns. An operation that held more
//! than one connection marks all of them, the healthy ones included: such
//! failures are rare, and a spare settle or reconnect costs less than handing
//! the next caller a dead connection.
//!
//! The reservoir checks liveness itself: it pings a connection idle for a
//! second before handing it out, and pings idle connections every few minutes
//! (`reservoir`).

use std::{
    future::Future,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU8, Ordering},
    },
};

use sqlx::postgres::{PgDatabaseError, PgSeverity};
use tokeira_observability::statement_accounting;
use tracing::Span;

tokio::task_local! {
    /// The flags of every connection checked out in the current operation.
    /// Nested operations open their own scope.
    static OPERATION_CHECKOUTS: Checkouts;
}

/// The flags registered in one operation's scope, shared with the guard that
/// marks them if the operation is dropped before it finishes.
type Checkouts = Arc<Mutex<Vec<ConnectionFlags>>>;

const BROKEN: u8 = 1;
const UNSETTLED: u8 = 1 << 1;
const ROTATED: u8 = 1 << 2;

/// What is known about one physical connection beyond the connection itself.
///
/// Created with the connection and shared by every holder of it, so a mark set
/// by a finished operation reaches the reservoir that holds the connection now.
///
/// - *Broken*: it can no longer be used; it is retired wherever the reservoir
///   meets it.
/// - *Unsettled*: an exchange on it may be unfinished; the settler reads what
///   is owed and rolls back before it serves again.
/// - *Rotated*: its replacement is in service; it is retired wherever the
///   reservoir next meets it.
#[derive(Clone, Debug, Default)]
pub(crate) struct ConnectionFlags(Arc<AtomicU8>);

impl ConnectionFlags {
    pub(crate) fn mark_broken(&self) {
        self.0.fetch_or(BROKEN, Ordering::AcqRel);
    }

    pub(crate) fn is_broken(&self) -> bool {
        self.0.load(Ordering::Acquire) & BROKEN != 0
    }

    pub(crate) fn mark_unsettled(&self) {
        self.0.fetch_or(UNSETTLED, Ordering::AcqRel);
    }

    pub(crate) fn is_unsettled(&self) -> bool {
        self.0.load(Ordering::Acquire) & UNSETTLED != 0
    }

    /// Clear the unsettled mark once the settler has read every owed reply
    /// and rolled back.
    pub(crate) fn settled(&self) {
        self.0.fetch_and(!UNSETTLED, Ordering::AcqRel);
    }

    pub(crate) fn mark_rotated(&self) {
        self.0.fetch_or(ROTATED, Ordering::AcqRel);
    }

    pub(crate) fn is_rotated(&self) -> bool {
        self.0.load(Ordering::Acquire) & ROTATED != 0
    }
}

/// Marks every checkout of an operation unsettled if it is dropped while the
/// operation is unfinished: a future dropped mid-exchange.
#[derive(Debug)]
struct Unfinished {
    checkouts: Checkouts,
    armed: bool,
}

impl Unfinished {
    /// Mark the checkouts as the operation's outcome says, and disarm.
    fn finish(mut self, outcome: &impl OperationOutcome) {
        self.armed = false;
        if outcome.broke_connection() {
            mark_all(&self.checkouts, ConnectionFlags::mark_broken);
        } else if outcome.failed() {
            mark_all(&self.checkouts, ConnectionFlags::mark_unsettled);
        }
    }
}

impl Drop for Unfinished {
    fn drop(&mut self) {
        if self.armed {
            mark_all(&self.checkouts, ConnectionFlags::mark_unsettled);
        }
    }
}

fn mark_all(checkouts: &Checkouts, mark: fn(&ConnectionFlags)) {
    // A poisoned list still holds every flag registered before the panic.
    let checkouts = checkouts
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    for flags in checkouts.iter() {
        mark(flags);
    }
}

/// Run `future` as the storage operation named by `span`: its round trips are
/// charged to the span, a failure that breaks a connection retires every
/// connection the operation checked out, and any other failure, or the
/// future being dropped before it finishes, has them settled.
///
/// `span` must be named `dsql.<operation>`; see
/// [`statement_accounting::in_operation`], which boxes `future` so the
/// operation's state lives on the heap, not in each caller's future.
pub fn in_operation<F>(span: Span, future: F) -> impl Future<Output = F::Output> + Send
where
    F: Future + Send,
    F::Output: OperationOutcome,
{
    let operation = statement_accounting::in_operation(span, future);
    let checkouts = Checkouts::default();
    // Moved into the scope's future, so it drops with that future whether or
    // not the operation finished.
    let unfinished = Unfinished {
        checkouts: Arc::clone(&checkouts),
        armed: true,
    };
    OPERATION_CHECKOUTS.scope(checkouts, async move {
        let outcome = operation.await;
        unfinished.finish(&outcome);
        outcome
    })
}

/// Report `error` to the enclosing operation now, for an operation whose own
/// error type cannot carry the cause back to [`in_operation`]: if `error`
/// broke a connection, every connection the operation checked out retires.
pub(crate) fn note_failure(error: &anyhow::Error) {
    if breaks_connection(error) {
        // Outside any operation there is nothing registered to mark.
        let _ = OPERATION_CHECKOUTS
            .try_with(|checkouts| mark_all(checkouts, ConnectionFlags::mark_broken));
    }
}

/// Register a checked-out connection with the enclosing operation, if any.
/// A checkout outside [`in_operation`] is not tracked: its connection is
/// retired only when a later operation fails on it, and settled only when its
/// own permit saw a transaction start interrupted.
pub(crate) fn note_checkout(flags: &ConnectionFlags) {
    // `try_with` fails only outside a scope, which is the untracked case.
    let _ = OPERATION_CHECKOUTS.try_with(|checkouts| {
        checkouts
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(flags.clone());
    });
}

/// What an operation's result says about the connections it used.
pub trait OperationOutcome {
    /// Whether the operation failed in a way that leaves its connection
    /// unusable.
    fn broke_connection(&self) -> bool;

    /// Whether the operation failed at all. A failed operation may have left
    /// a transaction open, so its connections are settled before they serve
    /// again.
    fn failed(&self) -> bool;
}

impl<T> OperationOutcome for anyhow::Result<T> {
    fn broke_connection(&self) -> bool {
        self.as_ref().err().is_some_and(breaks_connection)
    }

    fn failed(&self) -> bool {
        self.is_err()
    }
}

/// Lookups that report absence instead of failure never break a connection.
impl<T> OperationOutcome for Option<T> {
    fn broke_connection(&self) -> bool {
        false
    }

    fn failed(&self) -> bool {
        false
    }
}

impl<T> OperationOutcome for Result<T, crate::BacklogPersistError> {
    fn broke_connection(&self) -> bool {
        self.as_ref()
            .err()
            .is_some_and(|error| breaks_connection(&error.source))
    }

    fn failed(&self) -> bool {
        self.is_err()
    }
}

/// The provenance store's errors keep only a message; its error mapping
/// reports a broken connection itself, through `note_failure`.
impl<T> OperationOutcome for Result<T, crate::WorkerTaskProvenanceError> {
    fn broke_connection(&self) -> bool {
        false
    }

    fn failed(&self) -> bool {
        self.is_err()
    }
}

/// Whether `error` leaves the connection it came from unusable.
///
/// An IO or TLS error means the stream is gone. A protocol error means sqlx
/// read a message it did not expect, so the stream's position is unknown. A
/// FATAL or PANIC error response is the server ending the session; PostgreSQL
/// closes the connection after sending one. Every other database error leaves
/// the session usable, and sqlx's rollback-on-drop cleans up any transaction.
pub(crate) fn breaks_connection(error: &anyhow::Error) -> bool {
    error
        .chain()
        .filter_map(|cause| cause.downcast_ref::<sqlx::Error>())
        .any(|error| match error {
            sqlx::Error::Io(_) | sqlx::Error::Tls(_) | sqlx::Error::Protocol(_) => true,
            sqlx::Error::Database(database) => database
                .try_downcast_ref::<PgDatabaseError>()
                .is_some_and(|database| {
                    matches!(database.severity(), PgSeverity::Fatal | PgSeverity::Panic)
                }),
            _ => false,
        })
}

#[cfg(test)]
mod tests {
    use std::io;

    use anyhow::Context as _;
    use tracing::debug_span;

    use super::*;

    fn io_failure() -> anyhow::Error {
        anyhow::Error::new(sqlx::Error::Io(io::Error::new(
            io::ErrorKind::ConnectionReset,
            "reset",
        )))
        .context("loading the run")
    }

    #[test]
    fn transport_failures_break_the_connection_and_sql_errors_do_not() {
        assert!(breaks_connection(&io_failure()));
        assert!(breaks_connection(&anyhow::Error::new(sqlx::Error::Tls(
            "handshake".into()
        ))));
        assert!(breaks_connection(&anyhow::Error::new(
            sqlx::Error::Protocol("unexpected message".to_owned())
        )));
        assert!(!breaks_connection(&anyhow::Error::new(
            sqlx::Error::RowNotFound
        )));
        assert!(!breaks_connection(&anyhow::anyhow!("lease fence lost")));
    }

    #[tokio::test]
    async fn a_broken_operation_flags_every_connection_it_checked_out() {
        let first = ConnectionFlags::default();
        let second = ConnectionFlags::default();
        let outcome: anyhow::Result<()> = in_operation(debug_span!("dsql.test"), async {
            note_checkout(&first);
            note_checkout(&second);
            Err(io_failure())
        })
        .await;
        assert!(outcome.is_err());
        assert!(first.is_broken() && second.is_broken());
    }

    #[tokio::test]
    async fn a_failed_operation_that_kept_its_connection_has_it_settled() {
        let flag = ConnectionFlags::default();
        let outcome: anyhow::Result<()> = in_operation(debug_span!("dsql.test"), async {
            note_checkout(&flag);
            Err(anyhow::Error::new(sqlx::Error::RowNotFound)).context("no such run")
        })
        .await;
        assert!(outcome.is_err());
        assert!(!flag.is_broken());
        assert!(flag.is_unsettled());
    }

    #[tokio::test]
    async fn a_nested_operation_flags_only_its_own_checkouts() {
        let outer = ConnectionFlags::default();
        let inner = ConnectionFlags::default();
        let outcome: anyhow::Result<()> = in_operation(debug_span!("dsql.outer"), async {
            note_checkout(&outer);
            let nested: anyhow::Result<()> = in_operation(debug_span!("dsql.inner"), async {
                note_checkout(&inner);
                Err(io_failure())
            })
            .await;
            assert!(nested.is_err());
            Ok(())
        })
        .await;
        assert!(outcome.is_ok());
        assert!(inner.is_broken());
        assert!(!outer.is_broken() && !outer.is_unsettled());
    }

    #[tokio::test]
    async fn a_successful_operation_marks_nothing() {
        let flags = ConnectionFlags::default();
        let outcome: anyhow::Result<()> = in_operation(debug_span!("dsql.test"), async {
            note_checkout(&flags);
            Ok(())
        })
        .await;
        assert!(outcome.is_ok());
        assert!(!flags.is_broken() && !flags.is_unsettled());
    }

    #[tokio::test]
    async fn an_operation_dropped_mid_exchange_has_its_connections_settled() {
        let flags = ConnectionFlags::default();
        let (registered_tx, registered_rx) = tokio::sync::oneshot::channel();
        let operation = in_operation(debug_span!("dsql.test"), {
            let flags = flags.clone();
            async move {
                note_checkout(&flags);
                let _ = registered_tx.send(());
                std::future::pending::<anyhow::Result<()>>().await
            }
        });
        let running = tokio::spawn(operation);
        registered_rx.await.unwrap();
        running.abort();
        assert!(running.await.unwrap_err().is_cancelled());
        assert!(flags.is_unsettled());
        assert!(!flags.is_broken());
        flags.settled();
        assert!(!flags.is_unsettled());
    }

    #[test]
    fn a_checkout_outside_any_operation_is_untracked() {
        note_checkout(&ConnectionFlags::default());
    }
}
