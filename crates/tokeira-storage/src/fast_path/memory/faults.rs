//! What a test can do to a call of the store in memory.
//!
//! The store gives a script its turn at each [`Step`] of each call. No lock is held then, so
//! the script may wait there for as long as it likes, and may call the store itself, also as
//! another owner. When it returns, the call goes on from where it was, with the snapshot that
//! it had. What the script returns decides how the call ends.

use std::fmt::Debug;

use async_trait::async_trait;
use tokeira_types::{NamespaceId, RunKey};
use uuid::Uuid;

use crate::fast_path::{Append, AppendError, IdHash};

/// Decides what happens to the calls of one handle of the store.
#[async_trait]
pub trait Faults: Send + Sync + Debug {
    /// `call` is at `step`. To let the call go on, return `None`.
    async fn at(&self, call: Call<'_>, step: Step) -> Option<Fault>;

    /// How many of the `rows` that would fit into it the page of `call` has. Whatever this says,
    /// it has at least one. A caller that takes a short page for the last one fails with a
    /// script that ends pages early.
    fn page(&self, _call: Call<'_>, rows: usize) -> usize {
        rows
    }
}

/// A call of [`FastPathStore`](crate::fast_path::FastPathStore), under the name of its method
/// and with the method's own arguments.
#[derive(Clone, Copy, Debug)]
pub enum Call<'a> {
    Logs,
    TakeOver {
        log: u8,
        owner: Uuid,
        previous: Option<Uuid>,
    },
    Claim {
        log: u8,
        owner: Uuid,
        number: u64,
    },
    Segments {
        log: u8,
        from: u64,
    },
    Append(Append<'a>),
    LastRuns(&'a [IdHash]),
    Run(RunKey),
    ActiveRuns {
        log: u8,
    },
    RunsToDelete {
        log: u8,
    },
    RunsOf(NamespaceId),
    NextDeletion,
}

/// A point in a call.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Step {
    /// The caller has sent it, and nothing has happened yet.
    Sent,
    /// It has its snapshot: it has read what it reads, and has decided what it writes. Nothing
    /// of that is durable, and nobody else sees it. What others make durable from here on it
    /// doesn't see. If they write one of its rows, the store refuses it.
    Read,
    /// What it wrote is durable, and the caller hasn't heard of it. Only calls that have written
    /// something come here.
    Written,
}

/// How a call fails.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum Fault {
    /// The caller gets no answer. At [`Step::Written`] the write is durable all the same, and
    /// before that nothing is written. The caller can't tell which.
    #[error("the connection to the store broke")]
    NoAnswer,
    /// The store refuses the content. That is possible until something is written.
    #[error("the store was told to refuse this")]
    Refused,
}

impl From<Fault> for AppendError {
    fn from(fault: Fault) -> Self {
        match fault {
            Fault::NoAnswer => Self::Unknown(fault.to_string()),
            Fault::Refused => Self::Refused(fault.to_string()),
        }
    }
}
