//! The path for short-lived workflows.
//!
//! The normal engine writes each step of a workflow to rows of its own. That is right for a
//! workflow that waits for days, and it is most of the time and of the price of one that is
//! done in a second. This crate runs such workflows on one server, in memory, and makes each
//! change durable with an append to one of a few logs. Many changes share an append.
//!
//! It owns the logs' records, what is in memory, and who is answered when. The tables and
//! their statements belong to `tokeira-storage` ([`tokeira_storage::fast_path`]), and what a
//! workflow does belongs to `tokeira-kernel`.
//!
//! # What holds everywhere
//!
//! - **The log is the truth.** A change counts once its append is durable. Before that it can't
//!   be seen, not in memory either, and nobody is answered.
//! - **Memory follows the log.** The changes of a log are applied in the order in which the log
//!   has them, by the same code when they are made and when a restart reads them.
//! - **One server writes.** Each append checks in the store that the log still belongs to this
//!   server. The first one that finds another owner stops all logs.
//! - **A start reads what the logs still hold**, which has a bound ([`keeper`]). For the time being
//!   it also reads every workflow that hasn't finished, and that has none. So nothing may open the
//!   fast path for clients before those are loaded in the background.

pub mod backend;
mod callback;
mod child;
pub mod keeper;
mod matching;
pub mod metrics;
pub mod nodes;
mod pauses;
pub mod record;
pub mod residents;
pub mod serving;
pub mod stored;
pub mod successor;
#[cfg(test)]
mod testing;
mod updates;
pub mod workflow;
pub mod writer;
