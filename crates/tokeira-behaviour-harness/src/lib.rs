//! Behavioural evidence outside the production dependency graph.
//!
//! The ledger keeps executed decision comparisons separate from scenario and
//! corpus evidence. Passing comparisons cannot calibrate the reference model.

pub mod ledger;

pub mod error;
pub mod program;
pub mod replay;
pub mod rpc;
pub mod scenario;

#[cfg(test)]
mod cluster;
