//! Storage interfaces and a simple in-memory development store.
//!
//! The crate is organized around semantic persistence traits first, with
//! backends underneath them. Runtime code depends on `RunRepository`,
//! `LeaseRepository`, and `ProjectionLog`, not on any physical table layout.
//!
//! The in-memory store is useful for tests, examples, and Codex-driven feature
//! work. It now persists authoritative history, request-dedupe state, and a
//! transition audit log so semantic review can happen before DSQL lands.
//! It is *not* a concurrency or correctness reference for a real cluster.
//!
//! The optional `dsql` module contains the production-oriented Aurora DSQL
//! foundation: migrations, validation, connection management, and a DSQL
//! `RunRepository` implementation. It is feature-gated so most workspace tests
//! can run without SQLx/DSQL dependencies.

// Persistence entry points (commit, connection setup) thread many parameters by
// design (`too_many_arguments`); folding them into parameter structs is churn
// without a clarity win. The persistence-op enums carry one large variant whose
// boxing is a deliberate decision, not a style fix (`large_enum_variant`).
#![allow(clippy::too_many_arguments, clippy::large_enum_variant)]

pub mod activity_dispatch;
#[cfg(test)]
mod activity_dispatch_tests;
pub mod answer;
pub mod api;
#[cfg(test)]
mod atomic_successors_test_support;
pub mod batch_operation;
#[cfg(test)]
mod bug_condition_exploration_tests;
#[cfg(test)]
mod bulk_write_tests;
pub mod chasm;
pub mod codec;
#[cfg(test)]
mod contract_tests;
mod dispatch_key;
#[cfg(feature = "dsql")]
pub mod dsql;
pub mod fast_path;
mod growth;
#[cfg(test)]
mod history_event_tests;
#[cfg(test)]
mod large_value_tests;
pub mod lease;
#[cfg(test)]
mod lease_fence_tests;
#[cfg(test)]
mod lease_model;
pub mod memory;
pub mod metrics;
pub mod namespace;
pub mod nexus_endpoint;
mod outage;
pub mod outbound;
pub mod outbound_upgrade;
pub mod placement_upgrade;
#[cfg(test)]
mod preservation_property_tests;
#[cfg(any(test, feature = "test-support"))]
pub mod previous_release;
#[cfg(test)]
mod projection_accumulator_oracle;
pub mod read_probe;
#[cfg(test)]
mod read_work;
pub mod record_lease;
pub mod recovery_index;
pub mod reported_problems;
pub mod schedule;
pub mod schema_contract;
pub mod shared_forms;
pub mod signals;
#[cfg(any(test, feature = "test-support"))]
pub mod test_hooks;
pub mod upgrade_view;

mod hint;
#[cfg(test)]
mod key_size_tests;
#[cfg(test)]
mod update_refusals_tests;
pub mod value_parts;
pub mod wakes;
pub mod worker_compute;
pub mod workflow_dispatch;
#[cfg(test)]
mod workflow_dispatch_tests;
pub mod write_budget;

pub use activity_dispatch::*;
pub use api::*;
pub use batch_operation::*;
pub use chasm::*;
pub use growth::{CommitMeasures, check_commit};
pub use memory::*;
pub use metrics::*;
pub use namespace::*;
pub use nexus_endpoint::*;
pub use outage::is_store_outage;
pub use outbound::*;
pub use placement_upgrade::*;
pub use record_lease::*;
pub use recovery_index::*;
pub use shared_forms::*;
pub use signals::StorageSignals;
pub use upgrade_view::*;
pub use wakes::{DiscoveryRange, OutgoingStream, StoreWakes};
pub use worker_compute::*;
pub use workflow_dispatch::*;

mod legacy_workflow_backlog;
pub use legacy_workflow_backlog::{LEGACY_WORKFLOW_KEYS, WorkflowBacklogDisposal};

#[cfg(test)]
mod child_replacement_test_support;

// Test scenarios retain entire transitions and run images across awaits.
// Build the box in a separate frame so even debug builds release the
// constructor's temporary storage before polling the scenario.
#[cfg(test)]
fn pin_case<F: Future>(make: impl FnOnce() -> F) -> std::pin::Pin<Box<F>> {
    Box::pin(make())
}
