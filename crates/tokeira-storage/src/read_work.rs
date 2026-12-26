//! What a read of the in-memory store costs, counted for tests.
//!
//! Every read of that store runs under its one lock, so a read that looks at
//! every waiting task holds up every commit. A count is the same on every
//! machine, which a time is not.
//!
//! The counts belong to the thread, so tests that run side by side don't mix.
//! A test has to drive the store from its own thread, as `#[tokio::test]` does.

use std::cell::Cell;

/// The rows looked at and the lookup digests computed since the last [`take`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct ReadWork {
    /// Rows the store looked at, whether or not it returned them.
    pub(crate) rows: usize,
    /// Lookup digests computed, those of the range that was asked for included.
    pub(crate) digests: usize,
}

thread_local! {
    static WORK: Cell<ReadWork> = const { Cell::new(ReadWork { rows: 0, digests: 0 }) };
}

/// Count one row that a read looks at.
pub(crate) fn row() {
    let work = WORK.get();
    WORK.set(ReadWork {
        rows: work.rows + 1,
        ..work
    });
}

/// Count one lookup digest.
pub(crate) fn digest() {
    let work = WORK.get();
    WORK.set(ReadWork {
        digests: work.digests + 1,
        ..work
    });
}

/// The work counted so far. Counting starts again at zero.
pub(crate) fn take() -> ReadWork {
    WORK.take()
}
