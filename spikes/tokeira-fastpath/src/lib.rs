//! Spike: a CHASM node store held in memory, made durable by one shared log.
//!
//! The fast path keeps every open run's CHASM nodes in memory and writes nothing
//! to Aurora DSQL but a log. Each mutating call on the node repository becomes a
//! [`Record`]; the [writer] gathers the records waiting at that moment
//! into one batch and inserts the batch's segments in one transaction; only then
//! are the records applied to memory and their callers answered. At start the
//! whole log is replayed into a fresh memory.
//!
//! The rules it holds, and where:
//!
//! - **R1** nothing leaves before its log position is durable — the writer
//!   answers a caller only after the batch commits ([`writer`]); the CHASM engine
//!   dispatches tasks and arms timers only after the repository call returns.
//! - **R2** only durable records are applied, in log order ([`writer`]).
//! - **R3** replay and normal operation share one apply path ([`record::apply`]).
//! - **R4** a record carries every input that could differ on replay — it is the
//!   engine's computed node set, so applying needs no clock or randomness
//!   ([`record`]).
//! - **R5** an unknown append outcome is resolved by reading the log ([`writer`]).
//! - **R6** no store reads on the hot path — reads are served from memory, and the
//!   log is read only by replay and by R5's resolution ([`store`], [`stats`]).
//!
//! The fence: segment numbers are a primary key, so a second process appending to
//! the same log is refused at its first colliding segment, and whichever process
//! is refused stops ([`log`]).

pub mod backend;
pub mod callback;
pub mod child;
mod failure;
pub mod fault;
pub mod log;
pub mod record;
pub mod route;
pub mod stats;
pub mod store;
pub mod successor;
pub mod update;
pub mod visibility;
pub mod workflow;
pub mod writer;

#[cfg(feature = "dsql")]
pub mod dsql;

pub use fault::{FaultAction, FaultPlan, FaultPoint};
pub use log::{AppendError, Log, MemoryLog};
pub use record::Record;
pub use stats::StatsSnapshot;
pub use store::{DurableNodeStore, ReplayReport, StoreConfig};
pub use writer::{StopReason, WriterConfig};
