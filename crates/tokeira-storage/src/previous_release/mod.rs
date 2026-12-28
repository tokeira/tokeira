//! Release 0.9.1's reading and writing of stored records, for tests.
//!
//! While a fleet is upgraded to 1.32, nodes of 0.9.1 still read what 1.32 has
//! written. The tests that show it read those bytes with this module.
//!
//! The types, the codecs and the row derivations are **copied from the tag
//! `v0.9.1` and are never edited to make a test pass**: a difference is what the
//! copy is for. Each keeps its fields, variants, order and derives. Comments
//! are left out, and so are the methods that nothing copied here calls. The
//! tests check the copies against bytes that 0.9.1 froze.
//!
//! A copy may hold a type of the current tree only when `translate` pins the
//! names and the types of its fields, so that a new or changed field stops the
//! build instead of moving the copy along. The pins don't see the order of the
//! fields or an attribute of `serde`. Only bytes that 0.9.1 wrote show those.
//! The tests have such bytes for each of these types but `RequestId`. The bytes
//! of `QueueKey` hold neither a deployment nor a build, so they don't show the
//! order of these two.
//!
//! [`forms`] is not 0.9.1's. It lists what 1.32 stores and 0.9.1 can't take.
//!
//! The module goes when 1.32 no longer upgrades from 0.9.x.

pub mod codec;
pub mod deadlines;
pub mod dispatch;
mod event;
pub mod forms;
mod records;
mod state;
mod translate;
mod types;

// Runtime takeover tests use the same 0.9.1 state generator. The
// additional constructors for storage-only examples have no runtime callers.
#[cfg_attr(not(test), allow(dead_code))]
pub(crate) mod tests;

pub use codec::{
    decode_history_events, decode_workflow_state, encode_history_events, encode_workflow_state,
};
pub use dispatch::{derive_activity_dispatch, derive_operations, derive_workflow_dispatch};
pub use event::*;
pub use records::*;
pub use state::*;
pub use types::*;
