//! Spike: a CHASM node store held in memory, made durable by shared logs.
//!
//! The fast path keeps every open run's CHASM nodes in memory and writes nothing
//! to Aurora DSQL but its logs. Each mutating call on the node repository becomes
//! a [`Record`], which goes to the log its workflow id picks ([`layout`]). Each
//! log's [writer] gathers the records waiting at that moment into one batch and
//! inserts the batch's segments in one transaction; only then are the records
//! applied to memory and their callers answered, while the next batch appends.
//! At start every log is replayed into one fresh memory.
//!
//! The rules it holds, and where:
//!
//! - **R1** nothing leaves before its log position is durable — the writer
//!   answers a caller only after the batch commits ([`writer`]); the CHASM engine
//!   dispatches tasks and arms timers only after the repository call returns.
//! - **R2** only durable records are applied, in each log's order ([`writer`]).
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
//! is refused stops all of its logs ([`log`]). In a store of several logs, a
//! process claims every log as it opens, so the process before it is refused at
//! its next append to any of them ([`layout`]).

pub mod backend;
pub mod callback;
pub mod child;
mod failure;
pub mod fault;
pub mod layout;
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
