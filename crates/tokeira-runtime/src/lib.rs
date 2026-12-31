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
pub mod circuit_breaker;
mod close_attempts;
mod completion_failure;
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
#[cfg(test)]
mod loop_counts;
mod lost_answers;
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
#[cfg(test)]
mod wake_gate;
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

/// Decisions about a workflow run that don't depend on where the run is stored.
///
/// What they go by is passed to them: the run's state, its events and the time. There are
/// two exceptions:
///
/// - [`decisions::poll_stamp`] also reads what the current request's worker reported.
/// - With the feature `conformance`, the limits also read what a test run has overridden,
///   each time that they are asked for. That goes for [`decisions::run_growth_limits`] and
///   [`decisions::workflow_task_completion_limits`], and for
///   [`decisions::successor_start_after`], which gives the next run the thresholds at which
///   it is advised to continue as new. In every other build they are v1.32.0's values.
///
/// An engine that keeps its runs in a store of its own asks here, so that a rule of the
/// public API is written once and both engines answer alike.
pub mod decisions {
    use tokeira_kernel::{ActivityState, NexusOperationResolvedRequest, RetryState, WorkflowState};

    use crate::{
        nexus,
        retry::{ActivityFailure, RetryExhaustedReason},
        runtime::activity,
    };

    pub use crate::{
        completion_failure::CompletionFailure,
        run_growth::{
            completes_workflow_task, run_growth_limits, terminate_command, terminating_breach,
        },
        runtime::{
            activity::{ActivityRetryBackoff, ActivityRetryDecision},
            lifecycle::{prepare_start_request, recorded_request, retry_closing_update},
            query::{
                recorded_update, refuse_update, rejects_query, requested_stage, update_attachment,
                update_refusal,
            },
            workflow_task::{
                refuse_continue_as_new, refuses_the_commands, resolve_continue_as_new_timeouts,
                server_failure_payload, validate_completion_task, validate_completion_version,
                workflow_retry, workflow_run_timeout_failure, workflow_task_completion_limits,
            },
        },
        successor::{
            SuccessorCause, SuccessorPlan, SuccessorStartedEvent, SuccessorTiming,
            started_event_inputs, successor_start_after,
        },
        worker_stamp::poll_stamp,
    };

    /// Whether an activity attempt that failed or timed out is tried again, and if not,
    /// why. `activity` is the state before the failure is recorded.
    ///
    /// This and [`exhausted_retry_state`] stand apart from the functions they call
    /// because the behaviour harness keeps its results by a function's whole text, its
    /// visibility included.
    pub fn activity_retry(
        activity: &ActivityState,
        failure: &ActivityFailure,
        now: time::OffsetDateTime,
    ) -> ActivityRetryDecision {
        activity::activity_retry_decision(activity, failure, now)
    }

    /// The retry state that an activity's last event carries when its retries end for
    /// `reason`.
    pub fn exhausted_retry_state(reason: RetryExhaustedReason) -> RetryState {
        activity::exhausted_reason_to_retry_state(reason)
    }

    /// Make the callback of an asynchronous Nexus operation ready for the run it is
    /// for, or refuse it. Any other resolution is left as it is.
    ///
    /// `state` must be the state that `request` is applied to. A callback for another
    /// workflow is refused as [`KernelRejected`](crate::KernelRejected), a failure
    /// that can't be read as [`InvalidNexusCompletion`](crate::InvalidNexusCompletion).
    pub fn prepare_nexus_completion(
        state: &WorkflowState,
        request: &mut NexusOperationResolvedRequest,
    ) -> anyhow::Result<()> {
        nexus::prepare_callback(state, request)
    }
}
