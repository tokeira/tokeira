//! Lane-based runtime orchestration.
//!
//! The runtime is where pure semantics meet scheduling and delivery. It should
//! stay much thinner than a full server process: its job is to serialize commands
//! for a run, persist transitions, and publish derived effects.
//!
//! The runtime deliberately does not assume that all runs are hot, that all work
//! is poll-driven, or that a lane owns a run forever.

// Advisory clippy lints accepted in the runtime: orchestration entry points thread
// many context handles (stores, registries, clocks, keys) by design
// (`too_many_arguments`); lane/publisher signatures are inherently nested
// (`type_complexity`); and the command/effect enums carry one large authoritative
// variant whose boxing is a deliberate hot-path perf decision, not a lint fix
// (`large_enum_variant`, `enum_variant_names`).
#![allow(
    clippy::too_many_arguments,
    clippy::type_complexity,
    clippy::large_enum_variant,
    clippy::enum_variant_names
)]

mod acquisition_tracking;
pub mod activity_timeout;
pub mod admission;
pub mod batch;
pub mod bounded;
pub mod broker;
pub mod buffered_queries;
#[cfg(test)]
mod bug_condition_exploration_tests;
pub mod chasm;
#[cfg(test)]
mod child_start;
mod circuit_breaker;
mod close_attempts;
#[cfg(feature = "conformance")]
pub mod conformance;
mod deadline_wake;
pub mod deployment_registry;
mod discovery;
pub mod dispatch_rate_limit;
pub mod drain;
pub mod errors;
pub mod fairness;
pub mod go_quote;
pub mod heartbeat;
pub mod lane;
pub mod membership;
pub mod metrics;
pub mod nexus;
pub mod nexus_http;
#[cfg(any(test, feature = "test-support"))]
pub mod nexus_store_hooks;
mod outbound;
pub use outbound::delivery::{
    DeliveryPhase, OutboundDeliveryOutcome, OutboundDeliveryReference, OutboundDeliveryTransport,
    OutboundTerminalCause, SystemNexusDelivery, SystemNexusFailure, UnmovedShards,
};
pub mod poller_scaling;
pub mod publisher;
mod purge;
pub mod query;
pub mod query_consistency_model;
pub mod record_lease;
pub mod recovery;
pub mod retry;
mod run_growth;
pub use run_growth::retained_activity_failure;
pub mod runtime;
pub use runtime::continue_as_new_advice_policy;
mod activity_delivery;
mod activity_discovery;
pub use activity_delivery::{
    ActivityOfferError, ActivityOfferOutcome, ActivityQueueOffer, RemoteActivityOfferSink,
};
mod activity_eligibility;
mod activity_offers;
pub mod construction;
/// Fixture-only store, notification, and task-identity contracts.
#[cfg(feature = "test-support")]
pub use tokeira_storage::test_hooks;
pub mod deadline;
mod denied_workers;
pub mod scanner;
pub mod schedule;
mod scheduled_select;
mod serving_gate;
pub mod shard;
pub mod shutdown;
mod signal_backlinks;
mod signal_limits;
pub mod speculative_timer;
mod task_event_window;
pub mod task_ordering;
pub mod task_queue_config;
#[cfg(feature = "test-support")]
pub use runtime::manual;
#[cfg(any(test, feature = "test-support"))]
pub mod test_clock;
pub mod timeout;
pub mod update;
pub mod wft_timeout;
pub mod worker_compute;
pub mod worker_registry;
mod workflow_delivery;
pub use workflow_delivery::{
    RemoteWorkflowOfferSink, StickyUnavailableReason, WorkflowOffer, WorkflowOfferDirective,
    WorkflowOfferError, WorkflowOfferOutcome,
};
mod workflow_offers;
mod workflow_rules;

pub use activity_discovery::ActivityDemandCapacity;
pub use activity_timeout::*;
pub use admission::{StartLimit, StartRefusedForLoad};
pub use batch::*;
pub use broker::*;
pub use buffered_queries::*;
pub use deployment_registry::*;
pub use dispatch_rate_limit::*;
pub use drain::*;
pub use errors::*;
pub use fairness::*;
pub use heartbeat::*;
pub use lane::*;
pub use membership::*;
pub use metrics::*;
pub use nexus::*;
pub use nexus_http::*;
pub use poller_scaling::{MatchBacklog, PollMatch, ReadyBacklog, TaskSource, scope_poll_match};
pub use publisher::*;
pub use query::*;
pub use recovery::*;
pub use retry::*;
pub use runtime::*;
pub use scanner::*;
pub use schedule::*;
pub use shard::*;
pub use shutdown::*;
pub use task_ordering::*;
pub use task_queue_config::*;
pub use timeout::*;
pub use update::*;
pub use wft_timeout::*;
pub use worker_compute::*;
pub use worker_registry::*;

#[cfg(test)]
mod projection_accumulator_tests;

mod legacy_workflow_backlog;

mod worker_stamp;
pub use worker_stamp::{scope_worker_stamp, worker_stamp};

mod workflow_task_start;
pub use workflow_task_start::{
    RetryableWorkflowTaskStart, WorkflowOfferMoved, WorkflowOfferRejected, WorkflowTaskStarter,
};

mod activity_task_start;
pub use activity_task_start::{
    ActivityStartOutcome, ActivityStartResponsePreflight, ActivityStartTooLarge,
    ActivityTaskStartRequest, ActivityTaskStarter, InvalidActivityStart,
    RetryableActivityTaskStart, scope_activity_start_response,
};

mod successor;
