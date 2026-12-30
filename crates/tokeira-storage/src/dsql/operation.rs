//! The scope every DSQL storage operation runs in.
//!
//! [`in_operation`] does three things for an operation. It attaches the
//! operation's `dsql.<operation>` span, which statement accounting charges each
//! round trip to (`tokeira_observability::statement_accounting`). It makes sure
//! no connection the operation broke is handed to another caller. And it makes
//! sure a connection the operation left in the middle of an exchange is settled
//! before anyone uses it again. Only the steps of a start, the schema check of a
//! maintenance command and the owner claim take a connection outside the scope.
//! The claim retires the connection of each request that got no answer
//! (`control_lease`); a start or a command that loses its connection retires it
//! or ends.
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
//! - **It succeeded.** Nothing is marked. That includes a write that answers with
//!   a conflict because DSQL refused one of its statements: its connection goes
//!   back with the `ROLLBACK` queued, which goes out before its next statement.
//!
//! An operation that is dropped marks its connections before its permits drop.
//! The return path then sees the mark and gives the connection to the settler
//! together with its class admission, which is released once the connection is
//! settled. That matters because the server may still be busy with the
//! statement, and for longer than a checkout waits. Were the admission released
//! first, the next operation would be admitted on a connection that isn't there,
//! and refused although the pool is only busy. If the statement is a `COMMIT`,
//! what it wrote for the background loops stays with the connection too, and
//! they are told of it until that is settled or closed (`commit_wakes`).
//!
//! The marks of an operation that failed or panicked land after its permit
//! dropped, so the connection may already be back in the ready stack; that is
//! why checkout and the scanner look at the flags, not only the return path. An
//! operation awaits each of its statements, so the server is done with them by
//! then, and settling takes two round trips. A caller that takes the connection
//! in that window is safe: sqlx flushes a queued `ROLLBACK` and reads owed
//! replies before its first statement, and the settler's own `ROLLBACK` outside
//! a transaction only warns. An operation that held more than one connection
//! marks all of them, the healthy ones included: such failures are rare, and a
//! spare settle or reconnect costs less than handing the next caller a dead
//! connection.
//!
//! The reservoir checks liveness itself: it pings a connection idle for a
//! second before handing it out, and pings idle connections every few minutes
//! (`reservoir`).
//!
//! The scope also carries whether the operation has a connection's admission.
//! An operation that asked for a second while holding the first could wait on
//! itself: with every connection held that way, none would ever free. In
//! builds with debug assertions such an ask panics (`hold_admission`), so a
//! test that reaches it fails instead of passing on a pool with room to spare.

use std::{
    future::Future,
    sync::{
        Arc, Mutex, MutexGuard, PoisonError,
        atomic::{AtomicBool, AtomicU8, Ordering},
    },
};

use tokeira_observability::statement_accounting;
use tracing::Span;

use super::commit_wakes::UnderWay;
use crate::{
    ConflictsExhausted, PersistenceCapacityExhausted, StorageClosed, is_store_outage,
    outage::breaks_connection,
};

tokio::task_local! {
    /// The operation this task is in. Nested operations open their own scope.
    static OPERATION: Operation;
}

#[derive(Debug)]
struct Operation {
    /// The flags of every connection checked out in this operation.
    checkouts: Checkouts,
    /// Whether this operation or one around it has an admission, or waits for
    /// one. One flag for them all: a nested operation runs while the one
    /// around it still holds its connection.
    admission: Arc<AtomicBool>,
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
pub(crate) struct ConnectionFlags {
    marks: Arc<AtomicU8>,
    /// The commit that was under way when its caller went away. Nobody reads
    /// how it ends, so the background loops are told of it until the connection
    /// is settled or closed (`commit_wakes`).
    left: Arc<Mutex<Option<UnderWay>>>,
}

impl ConnectionFlags {
    pub(crate) fn mark_broken(&self) {
        self.marks.fetch_or(BROKEN, Ordering::AcqRel);
    }

    pub(crate) fn is_broken(&self) -> bool {
        self.marks.load(Ordering::Acquire) & BROKEN != 0
    }

    pub(crate) fn mark_unsettled(&self) {
        self.marks.fetch_or(UNSETTLED, Ordering::AcqRel);
    }

    pub(crate) fn is_unsettled(&self) -> bool {
        self.marks.load(Ordering::Acquire) & UNSETTLED != 0
    }

    /// Clear the unsettled mark once the settler has read every owed reply
    /// and rolled back.
    pub(crate) fn settled(&self) {
        self.marks.fetch_and(!UNSETTLED, Ordering::AcqRel);
        self.commit_over();
    }

    pub(crate) fn mark_rotated(&self) {
        self.marks.fetch_or(ROTATED, Ordering::AcqRel);
    }

    pub(crate) fn is_rotated(&self) -> bool {
        self.marks.load(Ordering::Acquire) & ROTATED != 0
    }

    /// Tell the loops of a commit whose caller went away, and keep it until it
    /// is over.
    pub(super) fn leave_commit(&self, commit: UnderWay) {
        // If the caller unwinds, its permit gives the connection back before
        // the operation marks it. Without this mark it could serve again, and
        // nobody would end the commit.
        self.mark_unsettled();
        commit.tell();
        // A connection has one transaction at a time, so this is the only one.
        *self.left() = Some(commit);
    }

    /// Tell the loops again of a commit that was left and isn't over.
    pub(crate) fn tell_of_left_commit(&self) {
        if let Some(commit) = &*self.left() {
            commit.tell();
        }
    }

    /// Whatever was under way on the connection is over: it is settled, or
    /// closed. Dropping the commit tells the loops.
    pub(crate) fn commit_over(&self) {
        let commit = self.left().take();
        drop(commit);
    }

    fn left(&self) -> MutexGuard<'_, Option<UnderWay>> {
        // Each critical section only reads, puts or takes the commit, so it is
        // whole.
        self.left.lock().unwrap_or_else(PoisonError::into_inner)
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
/// `span` must be named `dsql.<operation>`, or none, when the method's own span
/// already names the operation; see [`statement_accounting::in_operation`],
/// which boxes `future` so the operation's state lives on the heap, not in each
/// caller's future.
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
    async move {
        // Looked up when the operation first runs, not when it was made: a
        // future made in one operation may be spawned, and is then in none.
        let admission = OPERATION
            .try_with(|around| Arc::clone(&around.admission))
            .unwrap_or_default();
        let scope = Operation {
            checkouts,
            admission,
        };
        OPERATION
            .scope(scope, async move {
                // Locals drop in the reverse of this order. If this future is
                // dropped, the connections are marked before the operation's
                // permits give them back.
                let mut operation = operation;
                let unfinished = unfinished;
                let outcome = (&mut operation).await;
                unfinished.finish(&outcome);
                outcome
            })
            .await
    }
}

/// The current operation's admission, from the moment it asks for one until
/// its permit drops.
#[derive(Debug)]
pub(crate) struct HeldAdmission(Arc<AtomicBool>);

impl Drop for HeldAdmission {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

/// Note that the current operation asks for an admission. `None` outside any
/// operation, and in builds without debug assertions, where nothing is
/// checked.
///
/// # Panics
///
/// In builds with debug assertions, when the operation or one around it has an
/// admission already. It panics on asking, whether or not a connection is free
/// just then, so the fault shows on an idle pool too.
pub(crate) fn hold_admission() -> Option<HeldAdmission> {
    if !cfg!(debug_assertions) {
        return None;
    }
    let admission = OPERATION
        .try_with(|operation| Arc::clone(&operation.admission))
        .ok()?;
    assert!(
        !admission.swap(true, Ordering::AcqRel),
        "a DSQL storage operation asked for a second connection while it holds one, and could \
         wait on itself forever: run its statements on the connection it holds"
    );
    Some(HeldAdmission(admission))
}

/// Report `error` to the enclosing operation now, for an operation whose own
/// error type cannot carry the cause back to [`in_operation`]: if `error`
/// broke a connection, every connection the operation checked out retires.
pub(crate) fn note_failure(error: &anyhow::Error) {
    if breaks_connection(error) {
        // Outside any operation there is nothing registered to mark.
        let _ = OPERATION
            .try_with(|operation| mark_all(&operation.checkouts, ConnectionFlags::mark_broken));
    }
}

/// Register a checked-out connection with the enclosing operation, if any.
/// A checkout outside [`in_operation`] is not tracked: its connection is
/// retired only when a later operation fails on it, and settled only when its
/// own permit saw a transaction start interrupted.
pub(crate) fn note_checkout(flags: &ConnectionFlags) {
    // `try_with` fails only outside a scope, which is the untracked case.
    let _ = OPERATION.try_with(|operation| {
        operation
            .checkouts
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(flags.clone());
    });
}

/// The flags of the connection that the current operation holds: the last one
/// it checked out, because it holds one at a time. `None` if it has none of the
/// reservoir's.
pub(crate) fn checked_out() -> Option<ConnectionFlags> {
    // `try_with` fails only outside a scope, where nothing is registered.
    let last = OPERATION.try_with(|operation| {
        let checkouts = operation
            .checkouts
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        checkouts.last().cloned()
    });
    last.ok().flatten()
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

/// Whether `error` says only that the store couldn't be reached or was too busy,
/// so that the same request can succeed later: the database failed
/// ([`is_store_outage`]), no connection was free, this process's claim admitted
/// nothing, or every try lost to another transaction.
///
/// It names what it knows. Whoever waits for the store must not wait on an error
/// that no time changes, such as data of a later release, so anything it doesn't
/// know isn't one.
#[must_use]
pub fn is_store_fault(error: &anyhow::Error) -> bool {
    // `is` finds an error that was added as context, and the chain doesn't.
    error.is::<PersistenceCapacityExhausted>()
        || error.is::<StorageClosed>()
        || is_store_outage(error)
        || ConflictsExhausted::in_chain(error)
}

#[cfg(test)]
mod tests {
    use std::io;

    use anyhow::Context as _;
    use tracing::debug_span;

    use super::*;
    use crate::dsql::{ControlLeaseError, SchemaCompatibilityError, TOKEIRAD_OWNER};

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

    #[test]
    fn a_store_fault_is_known_below_the_context_of_outer_layers() {
        let closed = || anyhow::anyhow!("the gate is closed").context(StorageClosed);
        let conflicts = ConflictsExhausted { write: "a write" };
        let newer = ControlLeaseError::NewerDataVersion {
            claim_name: TOKEIRAD_OWNER,
            version: 9,
        };
        for (error, is_fault) in [
            (io_failure(), true),
            (closed(), true),
            (PersistenceCapacityExhausted.into(), true),
            (conflicts.into(), true),
            (
                SchemaCompatibilityError::Database(sqlx::Error::Protocol("half a row".into()))
                    .into(),
                true,
            ),
            (newer.into(), false),
            (SchemaCompatibilityError::Fenced.into(), false),
            (sqlx::Error::RowNotFound.into(), false),
            // Another program has a port of the node, which is no matter of the
            // store.
            (io::Error::from(io::ErrorKind::AddrInUse).into(), false),
            (anyhow::anyhow!("a wrong setting"), false),
        ] {
            let error = error.context("the namespaces").context("the build");
            assert_eq!(is_store_fault(&error), is_fault, "{error:#}");
        }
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

    /// Notes, as it is dropped, whether its connection was marked by then: the
    /// moment at which a permit gives its connection back.
    struct Permit(ConnectionFlags, std::sync::mpsc::Sender<bool>);

    impl Drop for Permit {
        fn drop(&mut self) {
            self.1.send(self.0.is_unsettled()).unwrap();
        }
    }

    #[tokio::test]
    async fn a_dropped_operation_marks_all_its_connections_before_it_gives_one_back() {
        let (given_back, marked) = std::sync::mpsc::channel();
        let mut operation = Box::pin(in_operation(debug_span!("dsql.test"), async move {
            let _permits = [(); 2].map(|()| {
                let flags = ConnectionFlags::default();
                note_checkout(&flags);
                Permit(flags, given_back.clone())
            });
            std::future::pending::<anyhow::Result<()>>().await
        }));
        let running = tokio::time::timeout(std::time::Duration::ZERO, &mut operation).await;
        assert!(running.is_err());
        drop(operation);
        assert_eq!(marked.iter().collect::<Vec<_>>(), [true, true]);
    }

    #[tokio::test]
    async fn a_caller_that_unwinds_in_its_commit_gives_a_marked_connection_back() {
        fn unwind() -> anyhow::Result<()> {
            panic!("the caller unwinds")
        }

        let (given_back, marked) = std::sync::mpsc::channel();
        let operation = in_operation(debug_span!("dsql.test"), async move {
            let flags = ConnectionFlags::default();
            note_checkout(&flags);
            let _permit = Permit(flags.clone(), given_back);
            flags.leave_commit(UnderWay::default());
            unwind()
        });
        assert!(tokio::spawn(operation).await.unwrap_err().is_panic());
        assert_eq!(marked.iter().collect::<Vec<_>>(), [true]);
    }

    #[test]
    fn a_checkout_outside_any_operation_is_untracked() {
        note_checkout(&ConnectionFlags::default());
        assert!(hold_admission().is_none());
    }

    #[cfg(debug_assertions)]
    #[tokio::test]
    async fn an_operation_may_take_one_admission_after_another() {
        let outcome: anyhow::Result<()> = in_operation(debug_span!("dsql.test"), async {
            for _ in 0..2 {
                assert!(hold_admission().is_some());
            }
            // A nested operation has the one its caller gave back.
            in_operation(debug_span!("dsql.inner"), async {
                assert!(hold_admission().is_some());
                anyhow::Ok(())
            })
            .await?;
            assert!(hold_admission().is_some());
            Ok(())
        })
        .await;
        assert!(outcome.is_ok());
    }

    #[cfg(debug_assertions)]
    #[tokio::test]
    #[should_panic(expected = "asked for a second connection while it holds one")]
    async fn an_operation_that_asks_for_a_second_admission_panics() {
        let _ = in_operation(debug_span!("dsql.test"), async {
            let _held = hold_admission();
            let _second = hold_admission();
            anyhow::Ok(())
        })
        .await;
    }

    #[cfg(debug_assertions)]
    #[tokio::test]
    #[should_panic(expected = "asked for a second connection while it holds one")]
    async fn an_operation_inside_one_that_holds_an_admission_panics() {
        let _ = in_operation(debug_span!("dsql.outer"), async {
            let _held = hold_admission();
            in_operation(debug_span!("dsql.inner"), async {
                let _second = hold_admission();
                anyhow::Ok(())
            })
            .await
        })
        .await;
    }

    #[cfg(debug_assertions)]
    #[tokio::test]
    async fn a_task_spawned_inside_an_operation_is_outside_it() {
        let outcome: anyhow::Result<()> = in_operation(debug_span!("dsql.outer"), async {
            let _held = hold_admission();
            // Made here and run elsewhere: it waits for no one here.
            let elsewhere = in_operation(debug_span!("dsql.elsewhere"), async {
                assert!(hold_admission().is_some());
                anyhow::Ok(())
            });
            tokio::spawn(elsewhere).await?
        })
        .await;
        assert!(outcome.is_ok());
    }
}
