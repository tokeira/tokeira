//! Runtime metric definitions and recording helpers.

use metrics::{counter, gauge, histogram};
use tokeira_kernel::{NexusCompletionOutcome, NexusResolution};
use tokeira_observability::{
    NotShardOwnerOperationLabel, OutcomeLabel, QueryBufferOutcomeLabel, QueryDispatchOutcomeLabel,
    QueryDispatchPathLabel, RetryOutcomeLabel,
};
#[cfg(test)]
use tokeira_types::validate_metric_name;
use tokeira_types::{
    MetricType, NamespaceId, QueueKey, TaskKind, WorkerComputeHealth, WorkerComputeInvokeReason,
    WorkerComputeTaskType, WorkerInstanceKey,
};

use crate::worker_compute::{ObserveResult, ScalerSuppression, WorkerComputeProviderTargetKind};

/// Successful writes rebuilding deliveries that a deployment with routing history has lost. The
/// first write after an upgrade adds them to a record that never had any, and doesn't count.
pub const QUEUE_ROUTING_RESEEDS_TOTAL: &str = "tokeira_runtime_queue_routing_reseeds_total";

/// Workflow hint admission attempts by bounded source and outcome labels.
pub const WORKFLOW_OFFER_ADMISSIONS_TOTAL: &str = "tokeira_runtime_workflow_offer_admissions_total";
/// Workflow hints refused, or given up for a more urgent one, by count or aggregate
/// serialized-byte bound.
pub const WORKFLOW_OFFER_SATURATION_TOTAL: &str = "tokeira_runtime_workflow_offer_saturation_total";
/// Queue-home acquisition cleanup by cancellation, deadline or shutdown.
pub const WORKFLOW_OFFER_RETIREMENTS_TOTAL: &str =
    "tokeira_runtime_workflow_offer_retirements_total";
/// Disposable activity hint delivery, labelled only by source and finite outcome.
pub const ACTIVITY_OFFER_DELIVERY_TOTAL: &str = "tokeira_runtime_activity_offer_delivery_total";

/// Activity acquisition cleanup, labelled only by cancellation, deadline or shutdown.
pub const ACTIVITY_OFFER_RETIREMENTS_TOTAL: &str =
    "tokeira_runtime_activity_offer_retirements_total";

/// Activity hint capacity refusals, with a finite bound label.
pub const ACTIVITY_OFFER_SATURATION_TOTAL: &str = "tokeira_runtime_activity_offer_saturation_total";

pub(crate) fn record_activity_offer_saturation(bound: &'static str) {
    counter!(ACTIVITY_OFFER_SATURATION_TOTAL, "bound" => bound).increment(1);
}

/// Post-commit workflow delivery outcomes, with finite source and outcome labels.
pub const WORKFLOW_OFFER_DELIVERY_TOTAL: &str = "tokeira_runtime_workflow_offer_delivery_total";
/// Sticky semantic fallback decisions, labelled only by the supported reason.
pub const WORKFLOW_OFFER_STICKY_FALLBACK_TOTAL: &str =
    "tokeira_runtime_workflow_offer_sticky_fallback_total";
/// Sender refusal by entries or retained bytes.
pub const WORKFLOW_OFFER_SENDER_SATURATION_TOTAL: &str =
    "tokeira_runtime_workflow_offer_sender_saturation_total";
/// Sticky candidates examined, including stale or refused rows.
pub const WORKFLOW_OFFER_SWEEP_EXAMINED_TOTAL: &str =
    "tokeira_runtime_workflow_offer_sweep_examined_total";
/// Sticky recovery offers retained locally or queued/coalesced by the sender.
pub const WORKFLOW_OFFER_SWEEP_ENQUEUED_TOTAL: &str =
    "tokeira_runtime_workflow_offer_sweep_enqueued_total";
/// Sticky recovery skips and incomplete pages, by bounded reason only.
pub const WORKFLOW_OFFER_SWEEP_SKIPPED_TOTAL: &str =
    "tokeira_runtime_workflow_offer_sweep_skipped_total";
/// Candidate rows returned by workflow discovery pages.
pub const WORKFLOW_DISPATCH_READS_TOTAL: &str = "tokeira_runtime_workflow_dispatch_reads_total";
/// Examined workflow candidates skipped, labelled only by a bounded reason.
pub const WORKFLOW_DISPATCH_SKIPS_TOTAL: &str = "tokeira_runtime_workflow_dispatch_skips_total";
/// Runs that a task queue's statistics left out, so that they read low, labelled only
/// by a bounded reason.
pub const QUEUE_STATS_SKIPS_TOTAL: &str = "tokeira_runtime_queue_stats_skips_total";
/// Workflow offers admitted by durable discovery.
pub const WORKFLOW_DISPATCH_ADMISSIONS_TOTAL: &str =
    "tokeira_runtime_workflow_dispatch_admissions_total";
/// Workflow discovery passes continued in another scheduler slice.
pub const WORKFLOW_DISPATCH_SLICE_YIELDS_TOTAL: &str =
    "tokeira_runtime_workflow_dispatch_slice_yields_total";
/// Workflow discovery slices stopped by offer capacity.
pub const WORKFLOW_DISPATCH_CAPACITY_BLOCKS_TOTAL: &str =
    "tokeira_runtime_workflow_dispatch_capacity_blocks_total";
/// Workflow discovery slices cancelled as their registration or home retires.
pub const WORKFLOW_DISPATCH_OWNERSHIP_LOSS_TOTAL: &str =
    "tokeira_runtime_workflow_dispatch_ownership_loss_total";
/// Elapsed duration of a completed or retired discovery pass.
pub const WORKFLOW_DISPATCH_PASS_DURATION_SECONDS: &str =
    "tokeira_runtime_workflow_dispatch_pass_duration_seconds";
/// Successful acquisition reconciliation calls, including already-correct rows.
/// Failed attempts and retries are excluded.
pub const WORKFLOW_DISPATCH_REPAIRS_TOTAL: &str = "tokeira_runtime_workflow_dispatch_repairs_total";

pub const BROKER_PUBLISH_TOTAL: &str = "tokeira_runtime_broker_publish_total";
pub const BROKER_SYNC_MATCH_TOTAL: &str = "tokeira_runtime_broker_sync_match_total";
pub const BROKER_NON_SYNC_MATCH_TOTAL: &str = "tokeira_runtime_broker_non_sync_match_total";
pub const BROKER_POLL_TIMEOUT_TOTAL: &str = "tokeira_runtime_broker_poll_timeout_total";
pub const BROKER_QUEUE_DEPTH: &str = "tokeira_runtime_broker_queue_depth";
pub const LANE_SUBMIT_DURATION_SECONDS: &str = "tokeira_runtime_lane_submit_duration_seconds";
pub const LANE_QUEUE_WAIT_SECONDS: &str = "tokeira_runtime_lane_queue_wait_seconds";
pub const LANE_PROCESSING_DURATION_SECONDS: &str =
    "tokeira_runtime_lane_processing_duration_seconds";
/// Commands a lane has accepted and not yet started, summed over its runs,
/// per lane. Sampled whenever one of the lane's activations starts or ends,
/// so an idle lane reads zero.
pub const LANE_QUEUE_DEPTH: &str = "tokeira_runtime_lane_queue_depth";
/// Activations in flight on a lane, per lane. Different runs on one lane run
/// concurrently, up to the node's shared activation slots.
pub const LANE_ACTIVE_ACTIVATIONS: &str = "tokeira_runtime_lane_active_activations";
/// Submits a lane refused at once, per lane and refusal kind: `busy_workflow`
/// for a run past its share, `overloaded` for a lane past its budget.
pub const LANE_REFUSALS_TOTAL: &str = "tokeira_runtime_lane_refusals_total";
pub const NOT_SHARD_OWNER_TOTAL: &str = "tokeira_runtime_not_shard_owner_total";
/// Attempts to take a direct query to another node, by outcome.
pub const QUERY_DISPATCH_CALLS_TOTAL: &str = "tokeira_runtime_query_dispatch_calls_total";
pub const QUERY_DISPATCH_TOTAL: &str = "tokeira_runtime_query_dispatch_total";
pub const QUERY_BUFFER_WAIT_SECONDS: &str = "tokeira_runtime_query_buffer_wait_seconds";
pub const WORKFLOW_TASK_STARTED_TOTAL: &str = "tokeira_runtime_workflow_task_started_total";
/// Workflow-task completion calls, one per call, by `outcome`:
/// `success` when the completion committed; `rejected` when the call was
/// refused and its own transition committed nothing (a stale token or task, a
/// version or page check, an invalid command, a heartbeat timeout; a failed or
/// timed-out task may be recorded in its place); `failure` when storage failed
/// or the commit lost a conflict. Refusals the edge makes before the runtime
/// sees the call, and a forwarded call that got no answer from its owner, are
/// counted by the edge's request metrics instead.
pub const WORKFLOW_TASK_COMPLETED_TOTAL: &str = "tokeira_runtime_workflow_task_completed_total";
pub const WORKFLOW_TASK_TIMED_OUT_TOTAL: &str = "tokeira_runtime_workflow_task_timed_out_total";
/// Workflow-task starts whose recorded Advice suggested continue-as-new, one
/// increment per reason (`WorkflowSuggestContinueAsNewCount`,
/// `workflow_task_state_machine.go:551-560 @ v1.32.0`).
pub const WORKFLOW_SUGGEST_CONTINUE_AS_NEW_TOTAL: &str =
    "tokeira_runtime_workflow_suggest_continue_as_new_total";
/// Speculative workflow task that MATERIALIZED into history (worker returned
/// commands, heartbeat, interleaved events, or an update acceptance) — the
/// bridge renames this to Temporal's `speculative_workflow_task_commits`
/// (metric_defs.go:998 @ v1.32.0; spec speculative-wft M.1).
pub const SPECULATIVE_WFT_COMMITS_TOTAL: &str =
    "tokeira_runtime_speculative_workflow_task_commits_total";
/// Speculative workflow task that was DISCARDED without a trace (rejection-only
/// completion in the drop window) — renamed to Temporal's
/// `speculative_workflow_task_rollbacks` (metric_defs.go:999 @ v1.32.0).
pub const SPECULATIVE_WFT_ROLLBACKS_TOTAL: &str =
    "tokeira_runtime_speculative_workflow_task_rollbacks_total";
/// One in-memory speculative-WFT timer task processed — renamed to Temporal's
/// generic `task_requests`, tagged `operation=TimerActiveTaskSpeculative
/// WorkflowTaskTimeout` (queues/metrics.go:93-97 @ v1.32.0).
pub const SPECULATIVE_TIMER_TASK_REQUESTS_TOTAL: &str =
    "tokeira_runtime_speculative_timer_task_requests_total";
/// A speculative workflow task that timed out on its START-to-close deadline —
/// renamed to Temporal's `start_to_close_timeout`, same operation tag
/// (metric_defs.go:1023 + timer_queue_active_task_executor.go:429-442 @ v1.32.0).
pub const SPECULATIVE_START_TO_CLOSE_TIMEOUT_TOTAL: &str =
    "tokeira_runtime_speculative_start_to_close_timeout_total";
pub const ACTIVITY_TASK_STARTED_TOTAL: &str = "tokeira_runtime_activity_task_started_total";
pub const ACTIVITY_TASK_COMPLETED_TOTAL: &str = "tokeira_runtime_activity_task_completed_total";
pub const ACTIVITY_TASK_FAILED_TOTAL: &str = "tokeira_runtime_activity_task_failed_total";
pub const ACTIVITY_TASK_RETRY_TOTAL: &str = "tokeira_runtime_activity_task_retry_total";
pub const ACTIVITY_TASK_TIMED_OUT_TOTAL: &str = "tokeira_runtime_activity_task_timed_out_total";
pub const SCANNER_TICK_TOTAL: &str = "tokeira_runtime_scanner_tick_total";
pub const SCANNER_DISPATCHED_TOTAL: &str = "tokeira_runtime_scanner_dispatched_total";
/// Due rows a scanner deleted because their run had closed or no longer
/// existed, by shard. Rows left by an earlier release drain this way; a
/// steady rate means something still leaves rows behind.
pub const SCANNER_STALE_DELETED_TOTAL: &str = "tokeira_runtime_scanner_stale_deleted_total";
pub const OCC_RETRY_TOTAL: &str = "tokeira_runtime_occ_retry_total";
pub const KERNEL_TRANSITION_COMMITTED_TOTAL: &str = "tokeira_kernel_transition_committed_total";
pub const KERNEL_EVENTS_EMITTED_TOTAL: &str = "tokeira_kernel_events_emitted_total";
pub const KERNEL_COMMANDS_PROCESSED_TOTAL: &str = "tokeira_kernel_commands_processed_total";
pub const WORKER_HEARTBEATS_ACCEPTED_TOTAL: &str = "tokeira_worker_heartbeats_accepted_total";
pub const WORKER_HEARTBEATS_REJECTED_TOTAL: &str = "tokeira_worker_heartbeats_rejected_total";
pub const WORKERS_OBSERVED: &str = "tokeira_worker_heartbeat_entries_observed";
pub const WORKERS_TOTAL: &str = "tokeira_worker_heartbeat_entries_total";
pub const WORKER_HEARTBEAT_ACTIVE: &str = "tokeira_worker_heartbeat_active_state";
pub const WORKER_LAST_HEARTBEAT_AGE_SECONDS: &str = "tokeira_worker_last_heartbeat_age_seconds";
/// Best-effort worker-compute observations by bounded channel outcome.
pub const WORKER_COMPUTE_OBSERVATIONS_TOTAL: &str =
    "tokeira_runtime_worker_compute_observations_total";
/// Worker-compute scaler actions by task family and bounded reason.
pub const WORKER_COMPUTE_DECISIONS_TOTAL: &str = "tokeira_runtime_worker_compute_decisions_total";
/// Worker-compute scaler suppressions by task family and bounded policy reason.
pub const WORKER_COMPUTE_SUPPRESSIONS_TOTAL: &str =
    "tokeira_runtime_worker_compute_suppressions_total";
/// Durable provider-attempt finalizations by Nexus target kind and outcome.
pub const WORKER_COMPUTE_ACTIONS_TOTAL: &str = "tokeira_runtime_worker_compute_actions_total";
/// Wall-clock duration of a provider attempt through the selected Nexus target.
pub const WORKER_COMPUTE_ACTION_LATENCY_SECONDS: &str =
    "tokeira_runtime_worker_compute_action_latency_seconds";
/// Current durable scaling-group count by bounded health category.
pub const WORKER_COMPUTE_HEALTH: &str = "tokeira_runtime_worker_compute_health";

/// Canonical bounded labels for the worker-compute metric family.
pub const WORKER_COMPUTE_METRIC_LABEL_KEYS: &[(&str, &[&str])] = &[
    (WORKER_COMPUTE_OBSERVATIONS_TOTAL, &["task_type", "outcome"]),
    (WORKER_COMPUTE_DECISIONS_TOTAL, &["task_type", "reason"]),
    (WORKER_COMPUTE_SUPPRESSIONS_TOTAL, &["task_type", "reason"]),
    (WORKER_COMPUTE_ACTIONS_TOTAL, &["target_kind", "outcome"]),
    (
        WORKER_COMPUTE_ACTION_LATENCY_SECONDS,
        &["target_kind", "outcome"],
    ),
    (WORKER_COMPUTE_HEALTH, &["health"]),
];

// Outbound Nexus requests the runtime (history-service analogue) makes on a caller's
// behalf. v1.32.0 records these in the history service (`OutboundRequestCounter`,
// `components/nexusoperations/executors.go:318-329 @ v1.32.0`); tokeira observes them at two
// sites that both record this one metric — the External-endpoint HTTP `start_operation` in
// the publisher, and the worker-endpoint StartOperation resolved by a worker's
// `RespondNexusTask{Completed,Failed}` at the edge (which calls these helpers across the
// edge→runtime dependency). The conformance metrics bridge renames them to Temporal's
// `nexus_outbound_requests` / `nexus_outbound_latency`.
pub const NEXUS_OUTBOUND_REQUESTS_TOTAL: &str = "tokeira_runtime_nexus_outbound_requests_total";
pub const NEXUS_OUTBOUND_LATENCY_SECONDS: &str = "tokeira_runtime_nexus_outbound_latency_seconds";
/// Deliveries stopped after repeated conversion failures, by namespace and
/// method. A stop leaves the operation pending, so it has no terminal outcome.
pub const NEXUS_OUTBOUND_DELIVERY_STOPS_TOTAL: &str =
    "tokeira_runtime_nexus_outbound_delivery_stops_total";
/// Calls that took a Nexus task to its queue's home at another node, by outcome.
pub const NEXUS_DISPATCH_CALLS_TOTAL: &str = "tokeira_runtime_nexus_dispatch_calls_total";
/// Deliveries put off because their endpoint had its full number of open calls.
pub const NEXUS_WAITS_FOR_PLACE_TOTAL: &str = "tokeira_runtime_nexus_waits_for_place_total";
/// Times to answer a Nexus task that ended while no node had the task, or after its
/// queue's home had failed with it, by reason.
pub const NEXUS_UNSENT_TASKS_TOTAL: &str = "tokeira_runtime_nexus_unsent_tasks_total";

/// Workflow operations that returned a result.
pub const NEXUS_OPERATION_SUCCESS_TOTAL: &str = "tokeira_runtime_nexus_operation_success_total";
/// Terminal failures, excluding failures that will be retried.
pub const NEXUS_OPERATION_FAIL_TOTAL: &str = "tokeira_runtime_nexus_operation_fail_total";
/// Canceled operations, independent of cancellation delivery attempts.
pub const NEXUS_OPERATION_CANCEL_TOTAL: &str = "tokeira_runtime_nexus_operation_cancel_total";
/// Expired operations by the deadline that fired.
pub const NEXUS_OPERATION_TIMEOUT_TOTAL: &str = "tokeira_runtime_nexus_operation_timeout_total";
/// Caller latency including all attempts, measured from the original schedule.
pub const NEXUS_OPERATION_SCHEDULE_TO_CLOSE_LATENCY_SECONDS: &str =
    "tokeira_runtime_nexus_operation_schedule_to_close_latency_seconds";

/// Delay until an async start, or until close if no start was recorded.
pub const NEXUS_OPERATION_SCHEDULE_TO_START_LATENCY_SECONDS: &str =
    "tokeira_runtime_nexus_operation_schedule_to_start_latency_seconds";
/// Time spent running asynchronously, by terminal outcome.
pub const NEXUS_OPERATION_START_TO_CLOSE_LATENCY_SECONDS: &str =
    "tokeira_runtime_nexus_operation_start_to_close_latency_seconds";

/// Time from the dispatch of this attempt until accepted pickup.
pub const TASK_SCHEDULE_TO_START_LATENCY_SECONDS: &str =
    "tokeira_runtime_task_schedule_to_start_latency_seconds";
/// Time from the initial schedule until a terminal timeout, including retries.
pub const ACTIVITY_SCHEDULE_TO_CLOSE_LATENCY_SECONDS: &str =
    "tokeira_runtime_activity_schedule_to_close_latency_seconds";
/// Fired activity deadlines, including retried attempts.
pub const ACTIVITY_TASK_TIMEOUT_TOTAL: &str = "tokeira_runtime_activity_task_timeout_total";
/// Timeouts that close the activity.
pub const ACTIVITY_TIMEOUT_TOTAL: &str = "tokeira_runtime_activity_timeout_total";
/// Standalone terminations, excluding repeated requests.
pub const ACTIVITY_TERMINATE_TOTAL: &str = "tokeira_runtime_activity_terminate_total";
/// Accepted heartbeats, including failure checkpoints.
pub const ACTIVITY_HEARTBEAT_COUNT_TOTAL: &str = "tokeira_runtime_activity_heartbeat_count_total";
/// Encoded activity payload bytes, counted only for nonempty payloads.
pub const ACTIVITY_PAYLOAD_SIZE_TOTAL: &str = "tokeira_runtime_activity_payload_size_total";

/// Discovery observations, including repeated observations of unresolved work.
pub const OUTBOUND_PENDING_OBSERVATIONS_TOTAL: &str =
    "tokeira_runtime_outbound_pending_observations_total";
/// Attempt outcomes: advanced, retrying, waiting, blocked_by_data or obsolete only.
/// "waiting" means that the endpoint had no place, so no attempt was made.
pub const OUTBOUND_ATTEMPTS_TOTAL: &str = "tokeira_runtime_outbound_attempts_total";
/// Delivery refusals, with no caller-controlled destination labels. The `task`
/// is nexus_start, nexus_cancel or callback for a destination that is down, and
/// nexus_endpoint for a call that waits for its endpoint to be created.
pub const OUTBOUND_CIRCUIT_BREAKER_BLOCKED_TOTAL: &str =
    "tokeira_runtime_outbound_circuit_breaker_blocked_total";

/// Each start-admission signal's value, labelled by `signal`: seconds for a
/// latency, a ratio for `commit_failures`. NaN while the signal has too few
/// samples in its window to measure, so a dashboard shows a gap rather than the
/// last measured value.
pub const ADMISSION_SIGNAL_VALUE: &str = "tokeira_runtime_admission_signal_value";
/// Each start-admission signal's target, labelled by `signal`, in the value's
/// unit. `scheduling_delay` has none: it is reported and decides nothing.
pub const ADMISSION_SIGNAL_TARGET: &str = "tokeira_runtime_admission_signal_target";
/// The start limit in new-run starts a second; 0 while it is open.
pub const ADMISSION_START_LIMIT: &str = "tokeira_runtime_admission_start_limit";
/// 1 while the engine is overloaded, with or without a start limit; otherwise
/// 0. At 1 with the limit at 0, work other than starts overloads the engine.
pub const ADMISSION_OVERLOADED: &str = "tokeira_runtime_admission_engine_overloaded";
/// One per tick, labelled by `decision`: open, confirm, few_starts, set, cut,
/// hold, raise or reopen.
pub const ADMISSION_DECISIONS_TOTAL: &str = "tokeira_runtime_admission_decisions_total";
/// New-run starts refused for load, labelled by `call`.
pub const ADMISSION_STARTS_REFUSED_TOTAL: &str = "tokeira_runtime_admission_starts_refused_total";
/// New-run starts a shadow limit would have refused, labelled by `call`.
pub const ADMISSION_STARTS_WOULD_REFUSE_TOTAL: &str =
    "tokeira_runtime_admission_starts_would_refuse_total";

pub(crate) fn set_admission_signal(signal: &'static str, value: Option<f64>, target: Option<f64>) {
    gauge!(ADMISSION_SIGNAL_VALUE, "signal" => signal).set(value.unwrap_or(f64::NAN));
    if let Some(target) = target {
        gauge!(ADMISSION_SIGNAL_TARGET, "signal" => signal).set(target);
    }
}

pub(crate) fn set_admission_start_limit(limit: Option<f64>) {
    gauge!(ADMISSION_START_LIMIT).set(limit.unwrap_or(0.0));
}

pub(crate) fn set_admission_overloaded(overloaded: bool) {
    gauge!(ADMISSION_OVERLOADED).set(f64::from(u8::from(overloaded)));
}

pub(crate) fn record_admission_decision(decision: crate::admission::Decision) {
    counter!(ADMISSION_DECISIONS_TOTAL, "decision" => decision.as_str()).increment(1);
}

pub(crate) fn record_admission_start_refused(call: crate::admission::StartCall) {
    counter!(ADMISSION_STARTS_REFUSED_TOTAL, "call" => call.as_str()).increment(1);
}

pub(crate) fn record_admission_start_would_refuse(call: crate::admission::StartCall) {
    counter!(ADMISSION_STARTS_WOULD_REFUSE_TOTAL, "call" => call.as_str()).increment(1);
}

pub const METRIC_NAMES: &[(&str, MetricType)] = &[
    (ADMISSION_SIGNAL_VALUE, MetricType::Gauge),
    (ADMISSION_SIGNAL_TARGET, MetricType::Gauge),
    (ADMISSION_START_LIMIT, MetricType::Gauge),
    (ADMISSION_OVERLOADED, MetricType::Gauge),
    (ADMISSION_DECISIONS_TOTAL, MetricType::Counter),
    (ADMISSION_STARTS_REFUSED_TOTAL, MetricType::Counter),
    (ADMISSION_STARTS_WOULD_REFUSE_TOTAL, MetricType::Counter),
    (OUTBOUND_PENDING_OBSERVATIONS_TOTAL, MetricType::Counter),
    (OUTBOUND_ATTEMPTS_TOTAL, MetricType::Counter),
    (QUEUE_ROUTING_RESEEDS_TOTAL, MetricType::Counter),
    (WORKFLOW_OFFER_ADMISSIONS_TOTAL, MetricType::Counter),
    (WORKFLOW_OFFER_SWEEP_EXAMINED_TOTAL, MetricType::Counter),
    (WORKFLOW_OFFER_SWEEP_ENQUEUED_TOTAL, MetricType::Counter),
    (WORKFLOW_OFFER_SWEEP_SKIPPED_TOTAL, MetricType::Counter),
    (WORKFLOW_OFFER_DELIVERY_TOTAL, MetricType::Counter),
    (WORKFLOW_OFFER_STICKY_FALLBACK_TOTAL, MetricType::Counter),
    (WORKFLOW_OFFER_SENDER_SATURATION_TOTAL, MetricType::Counter),
    (WORKFLOW_OFFER_SATURATION_TOTAL, MetricType::Counter),
    (WORKFLOW_OFFER_RETIREMENTS_TOTAL, MetricType::Counter),
    (ACTIVITY_OFFER_DELIVERY_TOTAL, MetricType::Counter),
    (ACTIVITY_OFFER_SATURATION_TOTAL, MetricType::Counter),
    (ACTIVITY_OFFER_RETIREMENTS_TOTAL, MetricType::Counter),
    (WORKFLOW_DISPATCH_READS_TOTAL, MetricType::Counter),
    (WORKFLOW_DISPATCH_SKIPS_TOTAL, MetricType::Counter),
    (QUEUE_STATS_SKIPS_TOTAL, MetricType::Counter),
    (WORKFLOW_DISPATCH_ADMISSIONS_TOTAL, MetricType::Counter),
    (WORKFLOW_DISPATCH_SLICE_YIELDS_TOTAL, MetricType::Counter),
    (WORKFLOW_DISPATCH_CAPACITY_BLOCKS_TOTAL, MetricType::Counter),
    (WORKFLOW_DISPATCH_OWNERSHIP_LOSS_TOTAL, MetricType::Counter),
    (
        WORKFLOW_DISPATCH_PASS_DURATION_SECONDS,
        MetricType::DurationHistogram,
    ),
    (WORKFLOW_DISPATCH_REPAIRS_TOTAL, MetricType::Counter),
    (BROKER_PUBLISH_TOTAL, MetricType::Counter),
    (BROKER_SYNC_MATCH_TOTAL, MetricType::Counter),
    (BROKER_NON_SYNC_MATCH_TOTAL, MetricType::Counter),
    (BROKER_POLL_TIMEOUT_TOTAL, MetricType::Counter),
    (BROKER_QUEUE_DEPTH, MetricType::Gauge),
    (LANE_SUBMIT_DURATION_SECONDS, MetricType::DurationHistogram),
    (LANE_QUEUE_WAIT_SECONDS, MetricType::DurationHistogram),
    (
        LANE_PROCESSING_DURATION_SECONDS,
        MetricType::DurationHistogram,
    ),
    (LANE_QUEUE_DEPTH, MetricType::Gauge),
    (LANE_ACTIVE_ACTIVATIONS, MetricType::Gauge),
    (LANE_REFUSALS_TOTAL, MetricType::Counter),
    (NOT_SHARD_OWNER_TOTAL, MetricType::Counter),
    (QUERY_DISPATCH_CALLS_TOTAL, MetricType::Counter),
    (QUERY_DISPATCH_TOTAL, MetricType::Counter),
    (QUERY_BUFFER_WAIT_SECONDS, MetricType::DurationHistogram),
    (WORKFLOW_TASK_STARTED_TOTAL, MetricType::Counter),
    (WORKFLOW_SUGGEST_CONTINUE_AS_NEW_TOTAL, MetricType::Counter),
    (WORKFLOW_TASK_COMPLETED_TOTAL, MetricType::Counter),
    (WORKFLOW_TASK_TIMED_OUT_TOTAL, MetricType::Counter),
    (SPECULATIVE_WFT_COMMITS_TOTAL, MetricType::Counter),
    (SPECULATIVE_WFT_ROLLBACKS_TOTAL, MetricType::Counter),
    (SPECULATIVE_TIMER_TASK_REQUESTS_TOTAL, MetricType::Counter),
    (
        SPECULATIVE_START_TO_CLOSE_TIMEOUT_TOTAL,
        MetricType::Counter,
    ),
    (ACTIVITY_TASK_STARTED_TOTAL, MetricType::Counter),
    (ACTIVITY_TASK_COMPLETED_TOTAL, MetricType::Counter),
    (ACTIVITY_TASK_FAILED_TOTAL, MetricType::Counter),
    (ACTIVITY_TASK_RETRY_TOTAL, MetricType::Counter),
    (ACTIVITY_TASK_TIMED_OUT_TOTAL, MetricType::Counter),
    (SCANNER_TICK_TOTAL, MetricType::Counter),
    (SCANNER_DISPATCHED_TOTAL, MetricType::Counter),
    (SCANNER_STALE_DELETED_TOTAL, MetricType::Counter),
    (OCC_RETRY_TOTAL, MetricType::Counter),
    (KERNEL_TRANSITION_COMMITTED_TOTAL, MetricType::Counter),
    (KERNEL_EVENTS_EMITTED_TOTAL, MetricType::Counter),
    (KERNEL_COMMANDS_PROCESSED_TOTAL, MetricType::Counter),
    (WORKER_HEARTBEATS_ACCEPTED_TOTAL, MetricType::Counter),
    (WORKER_HEARTBEATS_REJECTED_TOTAL, MetricType::Counter),
    (WORKERS_OBSERVED, MetricType::Gauge),
    (WORKERS_TOTAL, MetricType::Gauge),
    (WORKER_HEARTBEAT_ACTIVE, MetricType::Gauge),
    (
        WORKER_LAST_HEARTBEAT_AGE_SECONDS,
        MetricType::DurationHistogram,
    ),
    (WORKER_COMPUTE_OBSERVATIONS_TOTAL, MetricType::Counter),
    (WORKER_COMPUTE_DECISIONS_TOTAL, MetricType::Counter),
    (WORKER_COMPUTE_SUPPRESSIONS_TOTAL, MetricType::Counter),
    (WORKER_COMPUTE_ACTIONS_TOTAL, MetricType::Counter),
    (
        WORKER_COMPUTE_ACTION_LATENCY_SECONDS,
        MetricType::DurationHistogram,
    ),
    (WORKER_COMPUTE_HEALTH, MetricType::Gauge),
    (
        TASK_SCHEDULE_TO_START_LATENCY_SECONDS,
        MetricType::DurationHistogram,
    ),
    (
        ACTIVITY_SCHEDULE_TO_CLOSE_LATENCY_SECONDS,
        MetricType::DurationHistogram,
    ),
    (ACTIVITY_TASK_TIMEOUT_TOTAL, MetricType::Counter),
    (ACTIVITY_TIMEOUT_TOTAL, MetricType::Counter),
    (ACTIVITY_TERMINATE_TOTAL, MetricType::Counter),
    (ACTIVITY_HEARTBEAT_COUNT_TOTAL, MetricType::Counter),
    (ACTIVITY_PAYLOAD_SIZE_TOTAL, MetricType::Counter),
    (NEXUS_OPERATION_SUCCESS_TOTAL, MetricType::Counter),
    (NEXUS_OPERATION_FAIL_TOTAL, MetricType::Counter),
    (NEXUS_OPERATION_CANCEL_TOTAL, MetricType::Counter),
    (NEXUS_OPERATION_TIMEOUT_TOTAL, MetricType::Counter),
    (
        NEXUS_OPERATION_SCHEDULE_TO_CLOSE_LATENCY_SECONDS,
        MetricType::Histogram,
    ),
    (
        NEXUS_OPERATION_SCHEDULE_TO_START_LATENCY_SECONDS,
        MetricType::Histogram,
    ),
    (
        NEXUS_OPERATION_START_TO_CLOSE_LATENCY_SECONDS,
        MetricType::Histogram,
    ),
    (NEXUS_OUTBOUND_REQUESTS_TOTAL, MetricType::Counter),
    (NEXUS_OUTBOUND_DELIVERY_STOPS_TOTAL, MetricType::Counter),
    (NEXUS_DISPATCH_CALLS_TOTAL, MetricType::Counter),
    (NEXUS_WAITS_FOR_PLACE_TOTAL, MetricType::Counter),
    (NEXUS_UNSENT_TASKS_TOTAL, MetricType::Counter),
    (
        NEXUS_OUTBOUND_LATENCY_SECONDS,
        MetricType::DurationHistogram,
    ),
];

/// Record one bounded worker-compute observation attempt.
pub fn record_worker_compute_observation(task_type: WorkerComputeTaskType, result: ObserveResult) {
    let outcome = match result {
        ObserveResult::Accepted => "accepted",
        ObserveResult::Full => "full",
        ObserveResult::Closed => "closed",
        ObserveResult::Disabled => "disabled",
    };
    counter!(
        WORKER_COMPUTE_OBSERVATIONS_TOTAL,
        "task_type" => worker_compute_task_type_label(task_type),
        "outcome" => outcome,
    )
    .increment(1);
}

/// Record one scaler decision for each task family governed by the group.
pub fn record_worker_compute_decision(
    task_types: impl IntoIterator<Item = WorkerComputeTaskType>,
    reason: WorkerComputeInvokeReason,
) {
    for task_type in task_types {
        counter!(
            WORKER_COMPUTE_DECISIONS_TOTAL,
            "task_type" => worker_compute_task_type_label(task_type),
            "reason" => worker_compute_reason_label(reason),
        )
        .increment(1);
    }
}

/// Record one deliberate policy suppression.
pub fn record_worker_compute_suppression(
    task_type: WorkerComputeTaskType,
    suppression: ScalerSuppression,
) {
    let reason = match suppression {
        ScalerSuppression::Cooloff => "cooloff",
        ScalerSuppression::Epsilon => "epsilon",
    };
    counter!(
        WORKER_COMPUTE_SUPPRESSIONS_TOTAL,
        "task_type" => worker_compute_task_type_label(task_type),
        "reason" => reason,
    )
    .increment(1);
}

/// Record one finalized provider attempt without identity-sized labels.
pub fn record_worker_compute_action(
    target_kind: WorkerComputeProviderTargetKind,
    outcome: &'static str,
    duration: std::time::Duration,
) {
    let target_kind = match target_kind {
        WorkerComputeProviderTargetKind::Unresolved => "unresolved",
        WorkerComputeProviderTargetKind::External => "external",
        WorkerComputeProviderTargetKind::Worker => "worker",
    };
    counter!(
        WORKER_COMPUTE_ACTIONS_TOTAL,
        "target_kind" => target_kind,
        "outcome" => outcome,
    )
    .increment(1);
    histogram!(
        WORKER_COMPUTE_ACTION_LATENCY_SECONDS,
        "target_kind" => target_kind,
        "outcome" => outcome,
    )
    .record(duration.as_secs_f64());
}

/// Publish the current durable group count for every bounded health category.
pub fn record_worker_compute_health(values: impl IntoIterator<Item = WorkerComputeHealth>) {
    let mut counts = [0_u64; 11];
    for value in values {
        counts[worker_compute_health_index(value)] =
            counts[worker_compute_health_index(value)].saturating_add(1);
    }
    for (index, health) in WORKER_COMPUTE_HEALTH_LABELS.iter().enumerate() {
        gauge!(WORKER_COMPUTE_HEALTH, "health" => *health).set(counts[index] as f64);
    }
}

const WORKER_COMPUTE_HEALTH_LABELS: [&str; 11] = [
    "active",
    "disabled",
    "unsupported_provider",
    "unsupported_scaler",
    "invalid_configuration",
    "provider_request_too_large",
    "misconfigured_endpoint",
    "capacity_limited",
    "delivery_retrying",
    "delivery_terminal_failure",
    "inactive",
];

const fn worker_compute_health_index(health: WorkerComputeHealth) -> usize {
    match health {
        WorkerComputeHealth::Active => 0,
        WorkerComputeHealth::Disabled => 1,
        WorkerComputeHealth::UnsupportedProvider => 2,
        WorkerComputeHealth::UnsupportedScaler => 3,
        WorkerComputeHealth::InvalidConfiguration => 4,
        WorkerComputeHealth::ProviderRequestTooLarge => 5,
        WorkerComputeHealth::MisconfiguredEndpoint => 6,
        WorkerComputeHealth::CapacityLimited => 7,
        WorkerComputeHealth::DeliveryRetrying => 8,
        WorkerComputeHealth::DeliveryTerminalFailure => 9,
        WorkerComputeHealth::Inactive => 10,
    }
}

const fn worker_compute_task_type_label(task_type: WorkerComputeTaskType) -> &'static str {
    match task_type {
        WorkerComputeTaskType::Workflow => "workflow",
        WorkerComputeTaskType::Activity => "activity",
        WorkerComputeTaskType::Nexus => "nexus",
    }
}

const fn worker_compute_reason_label(reason: WorkerComputeInvokeReason) -> &'static str {
    match reason {
        WorkerComputeInvokeReason::ConfigurationActivation => "configuration_activation",
        WorkerComputeInvokeReason::NoSyncMatch => "no_sync_match",
        WorkerComputeInvokeReason::Backlog => "backlog",
        WorkerComputeInvokeReason::WorkerRefresh => "worker_refresh",
    }
}

fn task_type_name(kind: TaskKind) -> &'static str {
    match kind {
        TaskKind::Workflow => "workflow",
        TaskKind::Activity => "activity",
    }
}

/// Record a task publication to the broker.
pub fn record_broker_publish(queue: &QueueKey) {
    counter!(
        BROKER_PUBLISH_TOTAL,
        "namespace" => queue.namespace_id.0.to_string(),
        "task_queue" => queue.task_queue.0.clone(),
        "task_type" => task_type_name(queue.task_kind),
    )
    .increment(1);
}

// The namespace and queue remain in the same scope when breakdown is off.
// Only the queue value changes (common/metrics/task_queues.go:13-26,64-79
// and common/dynamicconfig/constants.go:1361-1366 @ v1.32.0).
fn activity_queue_label(queue: &str) -> String {
    #[cfg(feature = "conformance")]
    if crate::conformance::reads().get_bool("metrics.breakdownByTaskQueue") == Some(false) {
        return "__omitted__".into();
    }
    queue.to_owned()
}

/// Record only a new worker pickup. Backoff and start delay precede dispatch
/// (chasm/lib/activity/activity.go:291-317,362-380 and
/// service/history/api/recordactivitytaskstarted/api.go:261-282 @ v1.32.0).
pub fn record_activity_pickup(namespace: &str, queue: &str, wait: std::time::Duration) {
    histogram!(TASK_SCHEDULE_TO_START_LATENCY_SECONDS,
        "namespace" => namespace.to_owned(), "operation" => "RecordActivityTaskStarted",
        "partition" => "__normal__", "service_name" => "history",
        "task_type" => "Activity", "taskqueue" => activity_queue_label(queue)
    )
    .record(wait.as_secs_f64());
}

/// A present, empty checkpoint counts as a heartbeat with no payload bytes
/// (chasm/lib/activity/activity.go:2123-2138 and
/// service/history/workflow/mutable_state_impl.go:2117-2127 @ v1.32.0).
pub fn record_activity_heartbeat(namespace: &str, bytes: usize) {
    counter!(ACTIVITY_HEARTBEAT_COUNT_TOTAL,
        "namespace" => namespace.to_owned(), "service_name" => "history",
        "operation" => "RecordActivityTaskHeartbeat", "has_details" => (bytes > 0).to_string()
    )
    .increment(1);
    if bytes > 0 {
        counter!(ACTIVITY_PAYLOAD_SIZE_TOTAL,
            "namespace" => namespace.to_owned(), "service_name" => "history",
            "operation" => "RecordActivityTaskHeartbeat"
        )
        .increment(bytes as u64);
    }
}

/// History's activity dimensions, independent of the attempt that closed
/// (common/metrics/activity.go:9-29 @ v1.32.0).
#[derive(Debug)]
pub struct ActivityMetrics<'a> {
    namespace: &'a str,
    queue: &'a str,
    activity: &'a str,
    workflow: &'a str,
    behavior: &'static str,
}

impl<'a> ActivityMetrics<'a> {
    /// A standalone execution has no owning workflow or workflow version
    /// (chasm/lib/activity/activity.go:71,2085-2104 @ v1.32.0).
    pub fn standalone(namespace: &'a str, queue: &'a str, activity: &'a str) -> Self {
        Self {
            namespace,
            queue,
            activity,
            workflow: "__temporal_standalone_activity__",
            behavior: "Unspecified",
        }
    }

    pub(crate) fn workflow(
        namespace: &'a str,
        state: &'a tokeira_kernel::WorkflowState,
        activity: &'a tokeira_kernel::ActivityState,
    ) -> Self {
        let behavior = match state.effective_behavior() {
            tokeira_kernel::VersioningBehavior::Unspecified => "Unspecified",
            tokeira_kernel::VersioningBehavior::Pinned => "Pinned",
            tokeira_kernel::VersioningBehavior::AutoUpgrade => "AutoUpgrade",
        };
        Self {
            namespace,
            queue: &activity.task_queue.0,
            activity: &activity.activity_type,
            workflow: &state.workflow_type.0,
            behavior,
        }
    }

    fn labels(&self, operation: &'static str) -> Vec<metrics::Label> {
        vec![
            metrics::Label::new("namespace", self.namespace.to_owned()),
            metrics::Label::new("service_name", "history"),
            metrics::Label::new("operation", operation),
            metrics::Label::new("taskqueue", activity_queue_label(self.queue)),
            metrics::Label::new("activityType", self.activity.to_owned()),
            metrics::Label::new("workflowType", self.workflow.to_owned()),
            metrics::Label::new("versioning_behavior", self.behavior),
        ]
    }

    /// Termination bypasses completion latency (chasm/lib/activity/activity.go:2182-2188 @ v1.32.0).
    pub fn terminated(&self) {
        counter!(ACTIVITY_TERMINATE_TOTAL, self.labels("ActivityTerminated")).increment(1);
    }

    /// Preserve the fired timer even when the final failure reports a different
    /// timeout. Supply elapsed time only for a terminal timeout
    /// (service/history/timer_queue_active_task_executor.go:312-337,
    /// service/history/workflow/metrics.go:203-217,229-233 and
    /// chasm/lib/activity/activity.go:2107-2110,2211-2220 @ v1.32.0).
    pub fn timed_out(&self, kind: &'static str, terminal_age: Option<std::time::Duration>) {
        let mut labels = self.labels("TimerActiveTaskActivityTimeout");
        if let Some(elapsed) = terminal_age {
            histogram!(ACTIVITY_SCHEDULE_TO_CLOSE_LATENCY_SECONDS, labels.clone())
                .record(elapsed.as_secs_f64());
        }
        labels.push(metrics::Label::new("timeout_type", kind));
        counter!(ACTIVITY_TASK_TIMEOUT_TOTAL, labels.clone()).increment(1);
        if terminal_age.is_some() {
            counter!(ACTIVITY_TIMEOUT_TOTAL, labels).increment(1);
        }
    }
}

/// The resolving transition removes its operation, so capture the schedule
/// and endpoint from the exact image being fenced. Nothing is emitted until
/// the store confirms that attempt committed.
#[derive(Debug)]
pub(crate) struct NexusOperationMetric {
    endpoint: String,
    schedule_to_start: Option<time::Duration>,
    close: Option<NexusOperationClose>,
}

#[derive(Debug)]
struct NexusOperationClose {
    schedule_to_close: time::Duration,
    start_to_close: Option<time::Duration>,
    counter: &'static str,
    outcome: &'static str,
    timeout_type: Option<&'static str>,
}

impl NexusOperationMetric {
    pub(crate) fn for_attempt(
        loaded: &tokeira_kernel::LoadedRun,
        command: &tokeira_kernel::Command,
    ) -> Option<Self> {
        let (
            tokeira_kernel::LoadedRun::Existing(state),
            tokeira_kernel::Command::NexusOperationResolved(req),
        ) = (loaded, command)
        else {
            return None;
        };
        let op = state.pending_nexus_operations.get(&req.operation_id)?;
        Self::for_resolution(
            &req.resolution,
            &op.endpoint,
            op.scheduled_at,
            op.started_at,
            req.now,
        )
    }

    // A callback can supply the missing start and close in one transaction.
    // With a prior start, its timestamp wins and schedule-to-start was already
    // counted (components/nexusoperations/completion.go:138-163,207-213,261-281,
    // components/nexusoperations/executors.go:511-518 @ v1.32.0).
    fn for_resolution(
        resolution: &NexusResolution,
        endpoint: &str,
        scheduled: time::OffsetDateTime,
        started: Option<time::OffsetDateTime>,
        now: time::OffsetDateTime,
    ) -> Option<Self> {
        let (counter, outcome, timeout_type) = match resolution {
            NexusResolution::AttemptFailed { .. } => return None,
            NexusResolution::Started { .. } => {
                return Some(Self {
                    endpoint: endpoint.to_owned(),
                    schedule_to_start: Some(now - scheduled),
                    close: None,
                });
            }
            NexusResolution::Completed { .. }
            | NexusResolution::CompletionReceived {
                outcome: NexusCompletionOutcome::Succeeded { .. },
                ..
            } => (NEXUS_OPERATION_SUCCESS_TOTAL, "succeeded", None),
            NexusResolution::Failed { .. }
            | NexusResolution::CompletionReceived {
                outcome: NexusCompletionOutcome::Failed { .. },
                ..
            } => (NEXUS_OPERATION_FAIL_TOTAL, "failed", None),
            NexusResolution::Canceled
            | NexusResolution::CanceledWithFailure { .. }
            | NexusResolution::CompletionReceived {
                outcome: NexusCompletionOutcome::Canceled { .. },
                ..
            } => (NEXUS_OPERATION_CANCEL_TOTAL, "canceled", None),
            NexusResolution::TimedOut { timeout_type } => (
                NEXUS_OPERATION_TIMEOUT_TOTAL,
                "timedout",
                Some(crate::nexus::nexus_timeout_name(*timeout_type)),
            ),
        };
        let async_start = started.or_else(|| match resolution {
            NexusResolution::CompletionReceived { start_time, .. } => {
                Some(start_time.unwrap_or(now))
            }
            _ => None,
        });
        Some(Self {
            endpoint: endpoint.to_owned(),
            schedule_to_start: started
                .is_none()
                .then(|| async_start.unwrap_or(now) - scheduled),
            close: Some(NexusOperationClose {
                schedule_to_close: now - scheduled,
                start_to_close: async_start.map(|start| now - start),
                counter,
                outcome,
                timeout_type,
            }),
        })
    }

    // Only timers ending at close carry outcome, and only the timeout
    // counter carries timeout_type (components/nexusoperations/metrics.go:22-39,62-63,80-115,
    // chasm/lib/nexusoperation/gen/nexusoperationpb/v1/operation.pb.go:99-106 @ v1.32.0).
    pub(crate) fn record(&self, namespace: &str, workflow_type: &str) {
        let mut labels = vec![
            metrics::Label::new("service_name", "history"),
            metrics::Label::new("namespace", namespace.to_owned()),
            metrics::Label::new("nexus_endpoint", self.endpoint.clone()),
            metrics::Label::new("workflowType", workflow_type.to_owned()),
        ];
        if let Some(elapsed) = self.schedule_to_start {
            histogram!(
                NEXUS_OPERATION_SCHEDULE_TO_START_LATENCY_SECONDS,
                labels.clone()
            )
            .record(elapsed.as_seconds_f64());
        }
        let Some(close) = &self.close else { return };
        let mut counter_labels = labels.clone();
        if let Some(timeout) = close.timeout_type {
            counter_labels.push(metrics::Label::new("timeout_type", timeout));
        }
        counter!(close.counter, counter_labels).increment(1);
        labels.push(metrics::Label::new("outcome", close.outcome));
        if let Some(elapsed) = close.start_to_close {
            histogram!(
                NEXUS_OPERATION_START_TO_CLOSE_LATENCY_SECONDS,
                labels.clone()
            )
            .record(elapsed.as_seconds_f64());
        }
        histogram!(NEXUS_OPERATION_SCHEDULE_TO_CLOSE_LATENCY_SECONDS, labels)
            .record(close.schedule_to_close.as_seconds_f64());
    }
}

/// Record one outbound Nexus request, tagged by the originator `namespace` (name), the
/// Nexus `method` (`StartOperation` / `CancelOperation`), the `failure_source` (`worker`
/// when the worker reported the failure, else `_unknown_`), and the `outcome`
/// (`startCallOutcomeTag` taxonomy: `successful` / `pending` / `operation-unsuccessful:<state>`
/// / `handler-error:<TYPE>` / `operation-timeout` / `unknown-error`). A call
/// below the minimum counts even without transport I/O
/// (`components/nexusoperations/executors.go:326-329,784-787,962-968,998-1006 @ v1.32.0`).
pub fn record_nexus_outbound_request(
    namespace: &str,
    method: &str,
    failure_source: &str,
    outcome: &str,
) {
    counter!(
        NEXUS_OUTBOUND_REQUESTS_TOTAL,
        "namespace" => namespace.to_string(),
        "method" => method.to_string(),
        "failure_source" => failure_source.to_string(),
        "outcome" => outcome.to_string(),
    )
    .increment(1);
}

/// Count an operation whose calls have stopped, because its answers can't be written
/// to history ([`MAX_CONVERSION_FAILURES`](crate::nexus::MAX_CONVERSION_FAILURES)).
pub fn record_nexus_delivery_stop(namespace: &str, method: &'static str) {
    counter!(
        NEXUS_OUTBOUND_DELIVERY_STOPS_TOTAL,
        "namespace" => namespace.to_owned(),
        "method" => method,
    )
    .increment(1);
}

/// Count a query relay separately from admission and from Nexus traffic.
pub fn record_query_dispatch_call(outcome: &'static str) {
    counter!(QUERY_DISPATCH_CALLS_TOTAL, "outcome" => outcome).increment(1);
}

/// Count one call with a Nexus task to the node of its workers. A task whose home can't
/// be reached makes one each second.
pub fn record_nexus_dispatch_call(outcome: &'static str) {
    counter!(NEXUS_DISPATCH_CALLS_TOTAL, "outcome" => outcome).increment(1);
}

/// Count a delivery that found its endpoint's places taken. The driver then passes over the
/// operation until a place is free, which counts nothing.
pub fn record_nexus_wait_for_place(method: &'static str) {
    counter!(NEXUS_WAITS_FOR_PLACE_TOTAL, "method" => method).increment(1);
}

/// Count a Nexus task whose time to answer ended while no node had it, or after the home
/// of its queue had failed with it (`failed`).
pub fn record_nexus_unsent_task(reason: &'static str) {
    counter!(NEXUS_UNSENT_TASKS_TOTAL, "reason" => reason).increment(1);
}

/// Record the wall-clock latency of one outbound Nexus request (`OutboundRequestLatency`,
/// `executors.go:329 @ v1.32.0`).
pub fn record_nexus_outbound_latency(namespace: &str, method: &str, duration: std::time::Duration) {
    histogram!(
        NEXUS_OUTBOUND_LATENCY_SECONDS,
        "namespace" => namespace.to_string(),
        "method" => method.to_string(),
    )
    .record(duration.as_secs_f64());
}

/// Record a sync-match delivery where a waiter was already present.
pub fn record_sync_match(queue: &QueueKey) {
    counter!(
        BROKER_SYNC_MATCH_TOTAL,
        "namespace" => queue.namespace_id.0.to_string(),
        "task_queue" => queue.task_queue.0.clone(),
        "task_type" => task_type_name(queue.task_kind),
    )
    .increment(1);
}

/// Record a non-sync-match publication where work was queued.
pub fn record_non_sync_match(queue: &QueueKey) {
    counter!(
        BROKER_NON_SYNC_MATCH_TOTAL,
        "namespace" => queue.namespace_id.0.to_string(),
        "task_queue" => queue.task_queue.0.clone(),
        "task_type" => task_type_name(queue.task_kind),
    )
    .increment(1);
}

/// Record a long poll timing out without receiving work.
pub fn record_poll_timeout(queue: &QueueKey) {
    counter!(
        BROKER_POLL_TIMEOUT_TOTAL,
        "namespace" => queue.namespace_id.0.to_string(),
        "task_queue" => queue.task_queue.0.clone(),
        "task_type" => task_type_name(queue.task_kind),
    )
    .increment(1);
}

/// Record the current number of ready tasks for a queue/tier.
pub fn set_queue_depth(queue: &QueueKey, tier: &'static str, depth: usize) {
    gauge!(
        BROKER_QUEUE_DEPTH,
        "namespace" => queue.namespace_id.0.to_string(),
        "task_queue" => queue.task_queue.0.clone(),
        "task_type" => task_type_name(queue.task_kind),
        "tier" => tier,
    )
    .set(depth as f64);
}

/// Record how long a lane submission took end-to-end.
pub fn record_lane_submit_duration(lane_id: usize, duration: std::time::Duration) {
    histogram!(LANE_SUBMIT_DURATION_SECONDS, "lane_id" => lane_id.to_string())
        .record(duration.as_secs_f64());
}

/// Record how long a message waited in the lane channel before processing began.
pub fn record_lane_queue_wait(duration: std::time::Duration) {
    histogram!(LANE_QUEUE_WAIT_SECONDS).record(duration.as_secs_f64());
}

/// Record how long the lane spent processing a single command (load + kernel + commit).
pub fn record_lane_processing_duration(command_type: &'static str, duration: std::time::Duration) {
    histogram!(LANE_PROCESSING_DURATION_SECONDS, "command_type" => command_type)
        .record(duration.as_secs_f64());
}

/// Record how many commands a lane has accepted and not yet started.
pub fn set_lane_queue_depth(lane_id: usize, depth: usize) {
    gauge!(LANE_QUEUE_DEPTH, "lane_id" => lane_id.to_string()).set(depth as f64);
}

/// Record how many activations a lane has in flight.
pub fn set_lane_active_activations(lane_id: usize, active: usize) {
    gauge!(LANE_ACTIVE_ACTIVATIONS, "lane_id" => lane_id.to_string()).set(active as f64);
}

/// Record a submit a lane refused, by refusal kind.
pub fn record_lane_refusal(lane_id: usize, kind: &'static str) {
    counter!(LANE_REFUSALS_TOTAL, "lane_id" => lane_id.to_string(), "kind" => kind).increment(1);
}

/// Record a runtime ownership rejection.
pub fn record_not_shard_owner(operation: NotShardOwnerOperationLabel) {
    counter!(NOT_SHARD_OWNER_TOTAL, "operation" => operation.as_str()).increment(1);
}

/// Record a query delivery decision without exposing query/workflow identity.
pub fn record_query_dispatch(path: QueryDispatchPathLabel, outcome: QueryDispatchOutcomeLabel) {
    counter!(QUERY_DISPATCH_TOTAL, "path" => path.as_str(), "outcome" => outcome.as_str())
        .increment(1);
}

/// Record how long a query waited behind a workflow-task consistency barrier.
pub fn record_query_buffer_wait(duration: std::time::Duration, outcome: QueryBufferOutcomeLabel) {
    histogram!(QUERY_BUFFER_WAIT_SECONDS, "outcome" => outcome.as_str())
        .record(duration.as_secs_f64());
}

pub fn record_workflow_task_started(outcome: OutcomeLabel) {
    counter!(WORKFLOW_TASK_STARTED_TOTAL, "outcome" => outcome.as_str()).increment(1);
}

/// Record one reason behind a start whose Advice suggested continue-as-new.
///
/// `reason` is one of the three fixed enum labels, so the cardinality is
/// bounded by construction.
pub fn record_workflow_suggest_continue_as_new(reason: &'static str) {
    counter!(WORKFLOW_SUGGEST_CONTINUE_AS_NEW_TOTAL, "reason" => reason).increment(1);
}

pub fn record_workflow_task_completed(outcome: OutcomeLabel) {
    counter!(WORKFLOW_TASK_COMPLETED_TOTAL, "outcome" => outcome.as_str()).increment(1);
}

pub fn record_workflow_task_timed_out(outcome: OutcomeLabel) {
    counter!(WORKFLOW_TASK_TIMED_OUT_TOTAL, "outcome" => outcome.as_str()).increment(1);
}

/// v1.32.0's `metrics.TaskTypeTimerActiveTaskSpeculativeWorkflowTaskTimeout`
/// operation tag (metric_defs.go:608 @ v1.32.0), the value the corpus filters
/// the timer-task metrics on.
const SPECULATIVE_TIMER_OPERATION: &str = "TimerActiveTaskSpeculativeWorkflowTaskTimeout";

/// Record a speculative workflow task's commit-vs-rollback outcome at
/// completion (spec speculative-wft M.1): a materialized task commits, a
/// dropped (discarded) task rolls back. Count-only — v1.32.0's reason tags are
/// not asserted by the corpus (F4). `namespace` is the namespace NAME, which
/// the fork's metric bridge filters on.
pub fn record_speculative_workflow_task_outcome(namespace: &str, committed: bool) {
    if committed {
        counter!(SPECULATIVE_WFT_COMMITS_TOTAL, "namespace" => namespace.to_owned()).increment(1);
    } else {
        counter!(SPECULATIVE_WFT_ROLLBACKS_TOTAL, "namespace" => namespace.to_owned()).increment(1);
    }
}

/// Record that an in-memory speculative-WFT timer fired and applied its timeout
/// (spec speculative-wft M.1). Every firing counts a timer-task request; a
/// start-to-close firing also counts the start-to-close timeout. Both carry the
/// namespace label and the `TimerActiveTaskSpeculativeWorkflowTaskTimeout`
/// operation tag the corpus filters on.
pub fn record_speculative_timer_fired(namespace: &str, start_to_close: bool) {
    counter!(
        SPECULATIVE_TIMER_TASK_REQUESTS_TOTAL,
        "namespace" => namespace.to_owned(),
        "operation" => SPECULATIVE_TIMER_OPERATION,
    )
    .increment(1);
    if start_to_close {
        counter!(
            SPECULATIVE_START_TO_CLOSE_TIMEOUT_TOTAL,
            "namespace" => namespace.to_owned(),
            "operation" => SPECULATIVE_TIMER_OPERATION,
        )
        .increment(1);
    }
}

pub fn record_activity_task_started(outcome: OutcomeLabel) {
    counter!(ACTIVITY_TASK_STARTED_TOTAL, "outcome" => outcome.as_str()).increment(1);
}

pub fn record_activity_task_completed(outcome: OutcomeLabel) {
    counter!(ACTIVITY_TASK_COMPLETED_TOTAL, "outcome" => outcome.as_str()).increment(1);
}

pub fn record_activity_task_failed(outcome: OutcomeLabel) {
    counter!(ACTIVITY_TASK_FAILED_TOTAL, "outcome" => outcome.as_str()).increment(1);
}

pub fn record_activity_task_retry(outcome: OutcomeLabel) {
    counter!(ACTIVITY_TASK_RETRY_TOTAL, "outcome" => outcome.as_str()).increment(1);
}

pub fn record_activity_task_timed_out(outcome: OutcomeLabel) {
    counter!(ACTIVITY_TASK_TIMED_OUT_TOTAL, "outcome" => outcome.as_str()).increment(1);
}

/// Record a scanner tick for one shard.
pub fn record_scanner_tick(scanner_type: &'static str, shard_id: u32) {
    counter!(
        SCANNER_TICK_TOTAL,
        "scanner_type" => scanner_type,
        "shard_id" => shard_id.to_string(),
    )
    .increment(1);
}

/// Record that a scanner found work to dispatch.
pub fn record_scanner_dispatched(scanner_type: &'static str, shard_id: u32) {
    counter!(
        SCANNER_DISPATCHED_TOTAL,
        "scanner_type" => scanner_type,
        "shard_id" => shard_id.to_string(),
    )
    .increment(1);
}

/// Record due rows a scanner deleted because their run was gone.
pub fn record_scanner_stale_deleted(scanner_type: &'static str, shard_id: u32, deleted: usize) {
    counter!(
        SCANNER_STALE_DELETED_TOTAL,
        "scanner_type" => scanner_type,
        "shard_id" => shard_id.to_string(),
    )
    .increment(deleted as u64);
}

/// Record an OCC retry outcome.
pub fn record_occ_retry(outcome: RetryOutcomeLabel) {
    counter!(OCC_RETRY_TOTAL, "outcome" => outcome.as_str()).increment(1);
}

/// Record a committed kernel transition observed by the runtime.
pub fn record_transition_committed(namespace: &str, command_type: &'static str) {
    counter!(
        KERNEL_TRANSITION_COMMITTED_TOTAL,
        "namespace" => namespace.to_owned(),
        "command_type" => command_type,
    )
    .increment(1);
}

/// Record emitted history events by event type.
pub fn record_events_emitted(event_type: &'static str, count: usize) {
    counter!(KERNEL_EVENTS_EMITTED_TOTAL, "event_type" => event_type).increment(count as u64);
}

/// Record processed commands by command type.
pub fn record_commands_processed(command_type: &'static str) {
    counter!(KERNEL_COMMANDS_PROCESSED_TOTAL, "command_type" => command_type).increment(1);
}

pub fn record_worker_heartbeat_accepted(namespace: NamespaceId, key: &WorkerInstanceKey) {
    counter!(
        WORKER_HEARTBEATS_ACCEPTED_TOTAL,
        "namespace" => namespace.0.to_string(),
        "worker_instance_key" => key.0.clone(),
    )
    .increment(1);
}

pub fn record_worker_heartbeat_rejected(namespace: &str, reason: &'static str) {
    counter!(
        WORKER_HEARTBEATS_REJECTED_TOTAL,
        "namespace" => namespace.to_string(),
        "reason" => reason,
    )
    .increment(1);
}

pub fn record_worker_heartbeat_active(
    namespace: NamespaceId,
    key: &WorkerInstanceKey,
    active: bool,
) {
    gauge!(
        WORKER_HEARTBEAT_ACTIVE,
        "namespace" => namespace.0.to_string(),
        "worker_instance_key" => key.0.clone(),
    )
    .set(if active { 1.0 } else { 0.0 });
}

pub fn record_worker_last_heartbeat_age(namespace: NamespaceId, age: time::Duration) {
    histogram!(
        WORKER_LAST_HEARTBEAT_AGE_SECONDS,
        "namespace" => namespace.0.to_string(),
    )
    .record(age.as_seconds_f64().max(0.0));
}

pub fn set_workers_observed(namespace: NamespaceId, count: usize) {
    gauge!(WORKERS_OBSERVED, "namespace" => namespace.0.to_string()).set(count as f64);
}

pub fn set_workers_total(count: usize) {
    gauge!(WORKERS_TOTAL).set(count as f64);
}

/// Count pending descriptors without putting run identities or transport errors in labels.
pub(crate) fn record_outbound_pending(count: usize) {
    counter!(OUTBOUND_PENDING_OBSERVATIONS_TOTAL).increment(count as u64);
}

pub(crate) fn record_breaker_blocked(task: &'static str) {
    counter!(OUTBOUND_CIRCUIT_BREAKER_BLOCKED_TOTAL, "task" => task).increment(1);
}

/// The driver supplies one of its five fixed outcome labels.
pub(crate) fn record_outbound_attempt(outcome: &'static str) {
    counter!(OUTBOUND_ATTEMPTS_TOTAL, "outcome" => outcome).increment(1);
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::*;
    use metrics::with_local_recorder;
    use metrics_util::debugging::{DebugValue, DebuggingRecorder};
    use proptest::prelude::*;
    use tokeira_kernel::NexusTimeoutType;
    use tokeira_storage::WorkerComputeControllerHealthView;
    use tokeira_types::{
        BuildId, ConfigurationFingerprint, ControllerInstanceKey, DeploymentId, NamespaceId,
        ScalingGroupId, TaskQueueName, WorkerComputeFailureCategory,
    };
    use uuid::Uuid;

    fn snapshot_map(
        recorder: &DebuggingRecorder,
    ) -> HashMap<String, (HashMap<String, String>, DebugValue)> {
        recorder
            .snapshotter()
            .snapshot()
            .into_vec()
            .into_iter()
            .map(|(key, _, _, value)| {
                let labels = key
                    .key()
                    .labels()
                    .map(|label| (label.key().to_string(), label.value().to_string()))
                    .collect::<HashMap<_, _>>();
                (key.key().name().to_string(), (labels, value))
            })
            .collect()
    }

    #[test]
    fn manifest_uses_valid_metric_names() {
        for (name, kind) in METRIC_NAMES {
            validate_metric_name(name, *kind).unwrap();
        }
    }

    #[test]
    fn activity_metric_scopes_preserve_counts_bytes_and_terminal_latency() {
        let recorder = DebuggingRecorder::new();
        with_local_recorder(&recorder, || {
            let tags = ActivityMetrics::standalone("ns", "queue", "ship");
            tags.timed_out("StartToClose", None);
            tags.timed_out("StartToClose", Some(std::time::Duration::from_secs(7)));
            tags.terminated();
            record_activity_heartbeat("ns", 23);
            record_activity_pickup("ns", "queue", std::time::Duration::from_secs(1));
            record_activity_pickup("ns", "queue", std::time::Duration::from_secs(2));
        });
        let snapshot = snapshot_map(&recorder);
        let (labels, value) = &snapshot[TASK_SCHEDULE_TO_START_LATENCY_SECONDS];
        assert_eq!(
            labels,
            &HashMap::from([
                ("namespace".into(), "ns".into()),
                ("operation".into(), "RecordActivityTaskStarted".into()),
                ("service_name".into(), "history".into()),
                ("partition".into(), "__normal__".into()),
                ("task_type".into(), "Activity".into()),
                ("taskqueue".into(), "queue".into()),
            ])
        );
        assert!(matches!(value, DebugValue::Histogram(values) if values.len()==2));
        for (name, count) in [
            (ACTIVITY_TASK_TIMEOUT_TOTAL, 2),
            (ACTIVITY_TIMEOUT_TOTAL, 1),
        ] {
            let (labels, value) = &snapshot[name];
            assert_eq!(value, &DebugValue::Counter(count));
            assert_eq!(labels.len(), 8);
            assert_eq!(labels["timeout_type"], "StartToClose");
            assert_eq!(labels["operation"], "TimerActiveTaskActivityTimeout");
            assert_eq!(labels["activityType"], "ship");
            assert_eq!(labels["versioning_behavior"], "Unspecified");
            assert_eq!(labels["workflowType"], "__temporal_standalone_activity__");
        }
        let (labels, value) = &snapshot[ACTIVITY_SCHEDULE_TO_CLOSE_LATENCY_SECONDS];
        assert_eq!(labels.len(), 7);
        assert!(!labels.contains_key("timeout_type"));
        assert!(
            matches!(value, DebugValue::Histogram(values) if values.len()==1 && values[0].into_inner()==7.0)
        );
        assert_eq!(
            snapshot[ACTIVITY_TERMINATE_TOTAL].0["operation"],
            "ActivityTerminated"
        );
        assert_eq!(snapshot[ACTIVITY_TERMINATE_TOTAL].1, DebugValue::Counter(1));
        assert_eq!(
            snapshot[ACTIVITY_HEARTBEAT_COUNT_TOTAL].0["has_details"],
            "true"
        );
        assert_eq!(
            snapshot[ACTIVITY_PAYLOAD_SIZE_TOTAL].1,
            DebugValue::Counter(23)
        );
        assert!(
            !snapshot[ACTIVITY_PAYLOAD_SIZE_TOTAL]
                .0
                .contains_key("has_details")
        );
    }

    #[test]
    fn empty_activity_heartbeat_has_no_payload_sample() {
        let recorder = DebuggingRecorder::new();
        with_local_recorder(&recorder, || record_activity_heartbeat("ns", 0));
        let snapshot = snapshot_map(&recorder);
        assert_eq!(
            snapshot[ACTIVITY_HEARTBEAT_COUNT_TOTAL].0["has_details"],
            "false"
        );
        assert_eq!(
            snapshot[ACTIVITY_HEARTBEAT_COUNT_TOTAL].1,
            DebugValue::Counter(1)
        );
        assert!(!snapshot.contains_key(ACTIVITY_PAYLOAD_SIZE_TOTAL));
    }

    #[cfg(feature = "conformance")]
    #[test]
    fn activity_metrics_queue_override_is_live_for_pickup_and_timeout() {
        crate::conformance::install_registry_reads();
        let overrides = tokeira_conformance::overrides();
        let key = "metrics.breakdownByTaskQueue";
        for (enabled, expected) in [(false, "__omitted__"), (true, "queue")] {
            overrides
                .set(key, tokeira_conformance::OverrideValue::Bool(enabled))
                .unwrap();
            let recorder = DebuggingRecorder::new();
            with_local_recorder(&recorder, || {
                record_activity_pickup("ns", "queue", std::time::Duration::ZERO);
                ActivityMetrics::standalone("ns", "queue", "ship").timed_out("Heartbeat", None);
            });
            let snapshot = snapshot_map(&recorder);
            assert_eq!(
                snapshot[TASK_SCHEDULE_TO_START_LATENCY_SECONDS].0["taskqueue"],
                expected
            );
            assert_eq!(
                snapshot[ACTIVITY_TASK_TIMEOUT_TOTAL].0["taskqueue"],
                expected
            );
            assert!(!snapshot.contains_key(ACTIVITY_TIMEOUT_TOTAL));
            assert!(!snapshot.contains_key(ACTIVITY_SCHEDULE_TO_CLOSE_LATENCY_SECONDS));
        }
        overrides.clear(key);
        assert_eq!(activity_queue_label("queue"), "queue");
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(48))]
        // Feature: v132-nexus, Property 10: caller latency by start kind and outcome
        // Each start contributes one untagged delay and only async closes have a running time.
        #[test]
        fn nexus_operation_metrics_distinguish_terminal_outcomes(
            wait in 1i64..20_000, active in 1i64..20_000,
        ) {
            check_caller_metrics(wait, active)?;
        }
    }

    fn check_caller_metrics(wait: i64, active: i64) -> Result<(), TestCaseError> {
        let scheduled = time::OffsetDateTime::UNIX_EPOCH;
        let start = scheduled + time::Duration::milliseconds(wait);
        let close = start + time::Duration::milliseconds(active);
        let started = NexusResolution::Started {
            operation_token: "token".into(),
            links: vec![],
        };
        let retry = NexusResolution::AttemptFailed {
            completed_at: start,
            failure: tokeira_types::Payload::new(vec![]),
            next_attempt_at: start,
        };
        prop_assert!(
            NexusOperationMetric::for_resolution(&retry, "payments", scheduled, None, start)
                .is_none()
        );
        let record = |resolution: &NexusResolution, since, now| {
            let recorder = DebuggingRecorder::new();
            with_local_recorder(&recorder, || {
                NexusOperationMetric::for_resolution(resolution, "payments", scheduled, since, now)
                    .unwrap()
                    .record("tenant", "Purchase");
            });
            snapshot_map(&recorder)
        };
        let delayed = NEXUS_OPERATION_SCHEDULE_TO_START_LATENCY_SECONDS;
        let running = NEXUS_OPERATION_START_TO_CLOSE_LATENCY_SECONDS;
        let total = NEXUS_OPERATION_SCHEDULE_TO_CLOSE_LATENCY_SECONDS;
        let start_samples = record(&started, None, start);
        prop_assert_eq!(start_samples.len(), 1);
        assert_nexus_timer(&start_samples[delayed], None, start - scheduled);
        for (resolution, name, outcome, timeout) in [
            (
                NexusResolution::Completed {
                    result: Default::default(),
                    links: Vec::new(),
                },
                NEXUS_OPERATION_SUCCESS_TOTAL,
                "succeeded",
                None,
            ),
            (
                NexusResolution::Failed {
                    failure: tokeira_types::Payload::new(vec![]),
                },
                NEXUS_OPERATION_FAIL_TOTAL,
                "failed",
                None,
            ),
            (
                NexusResolution::Canceled,
                NEXUS_OPERATION_CANCEL_TOTAL,
                "canceled",
                None,
            ),
            (
                NexusResolution::TimedOut {
                    timeout_type: NexusTimeoutType::ScheduleToClose,
                },
                NEXUS_OPERATION_TIMEOUT_TOTAL,
                "timedout",
                Some("ScheduleToClose"),
            ),
            (
                NexusResolution::TimedOut {
                    timeout_type: NexusTimeoutType::StartToClose,
                },
                NEXUS_OPERATION_TIMEOUT_TOTAL,
                "timedout",
                Some("StartToClose"),
            ),
            (
                NexusResolution::TimedOut {
                    timeout_type: NexusTimeoutType::ScheduleToStart,
                },
                NEXUS_OPERATION_TIMEOUT_TOTAL,
                "timedout",
                Some("ScheduleToStart"),
            ),
        ] {
            for since in [None, Some(start)] {
                let samples = record(&resolution, since, close);
                prop_assert_eq!(samples.len(), 3);
                let (labels, count) = &samples[name];
                prop_assert_eq!(count, &DebugValue::Counter(1));
                prop_assert_eq!(labels.len(), 4 + usize::from(timeout.is_some()));
                prop_assert_eq!(labels.get("timeout_type").map(String::as_str), timeout);
                assert_nexus_labels(labels);
                assert_nexus_timer(&samples[total], Some(outcome), close - scheduled);
                if since.is_some() {
                    assert_nexus_timer(&samples[running], Some(outcome), close - start);
                } else {
                    assert_nexus_timer(&samples[delayed], None, close - scheduled);
                }
            }
            let callback = match resolution {
                NexusResolution::Completed { result, .. } => {
                    NexusCompletionOutcome::Succeeded { result }
                }
                NexusResolution::Failed { failure } => NexusCompletionOutcome::Failed { failure },
                NexusResolution::Canceled => NexusCompletionOutcome::Canceled {
                    failure: tokeira_types::Payload::new(Vec::new()),
                },
                _ => continue,
            };
            for supplied in [Some(start), None] {
                let reply = NexusResolution::CompletionReceived {
                    namespace_id: None,
                    workflow_id: None,
                    operation_token: "token".into(),
                    start_links: vec![],
                    start_time: supplied,
                    outcome: callback.clone(),
                };
                for since in [None, Some(start)] {
                    let samples = record(&reply, since, close);
                    prop_assert_eq!(samples.len(), 3 + usize::from(since.is_none()));
                    prop_assert_eq!(&samples[name].1, &DebugValue::Counter(1));
                    assert_nexus_labels(&samples[name].0);
                    let effective = since.or(supplied).unwrap_or(close);
                    assert_nexus_timer(&samples[total], Some(outcome), close - scheduled);
                    assert_nexus_timer(&samples[running], Some(outcome), close - effective);
                    if since.is_none() {
                        assert_nexus_timer(&samples[delayed], None, effective - scheduled);
                    }
                }
            }
        }
        Ok(())
    }

    fn assert_nexus_labels(tags: &HashMap<String, String>) {
        assert_eq!(tags["namespace"], "tenant");
        assert_eq!(tags["service_name"], "history");
        assert_eq!(tags["nexus_endpoint"], "payments");
        assert_eq!(tags["workflowType"], "Purchase");
    }

    fn assert_nexus_timer(
        (labels, value): &(HashMap<String, String>, DebugValue),
        outcome: Option<&str>,
        elapsed: time::Duration,
    ) {
        assert_nexus_labels(labels);
        assert_eq!(labels.len(), 4 + usize::from(outcome.is_some()));
        assert_eq!(labels.get("outcome").map(String::as_str), outcome);
        assert!(
            matches!(value, DebugValue::Histogram(samples) if samples.len() == 1 && samples[0].into_inner() == elapsed.as_seconds_f64())
        );
    }

    #[test]
    fn nexus_outbound_helpers_emit_expected_metrics_and_labels() {
        let recorder = DebuggingRecorder::new();

        with_local_recorder(&recorder, || {
            record_nexus_outbound_request(
                "default",
                "StartOperation",
                "_unknown_",
                "handler-error:BAD_REQUEST",
            );
            record_nexus_outbound_latency(
                "default",
                "StartOperation",
                std::time::Duration::from_millis(4),
            );
        });

        let snapshot = snapshot_map(&recorder);

        let (labels, value) = snapshot.get(NEXUS_OUTBOUND_REQUESTS_TOTAL).unwrap();
        assert_eq!(labels.get("namespace"), Some(&"default".to_string()));
        assert_eq!(labels.get("method"), Some(&"StartOperation".to_string()));
        assert_eq!(labels.get("failure_source"), Some(&"_unknown_".to_string()));
        assert_eq!(
            labels.get("outcome"),
            Some(&"handler-error:BAD_REQUEST".to_string())
        );
        assert!(!labels.contains_key("workflow_id"));
        assert!(!labels.contains_key("run_id"));
        assert_eq!(value, &DebugValue::Counter(1));

        assert!(snapshot.contains_key(NEXUS_OUTBOUND_LATENCY_SECONDS));
    }

    #[test]
    fn nexus_dispatch_helpers_name_no_run_and_no_queue() {
        let recorder = DebuggingRecorder::new();
        with_local_recorder(&recorder, || {
            record_nexus_dispatch_call("moved");
            record_nexus_wait_for_place("StartOperation");
            record_nexus_unsent_task("unreachable");
        });
        let snapshot = snapshot_map(&recorder);
        for (metric, label, value) in [
            (NEXUS_DISPATCH_CALLS_TOTAL, "outcome", "moved"),
            (NEXUS_WAITS_FOR_PLACE_TOTAL, "method", "StartOperation"),
            (NEXUS_UNSENT_TASKS_TOTAL, "reason", "unreachable"),
        ] {
            let (labels, count) = snapshot.get(metric).expect(metric);
            assert_eq!(labels.len(), 1, "{metric}");
            assert_eq!(labels.get(label), Some(&value.to_owned()), "{metric}");
            assert_eq!(count, &DebugValue::Counter(1), "{metric}");
        }
    }

    #[test]
    fn worker_compute_helpers_emit_only_bounded_labels() {
        let recorder = DebuggingRecorder::new();
        with_local_recorder(&recorder, || {
            record_worker_compute_observation(
                WorkerComputeTaskType::Workflow,
                ObserveResult::Accepted,
            );
            record_worker_compute_decision(
                [WorkerComputeTaskType::Activity],
                WorkerComputeInvokeReason::Backlog,
            );
            record_worker_compute_suppression(
                WorkerComputeTaskType::Nexus,
                ScalerSuppression::Epsilon,
            );
            record_worker_compute_action(
                WorkerComputeProviderTargetKind::External,
                "retrying",
                std::time::Duration::from_millis(5),
            );
            record_worker_compute_health([WorkerComputeHealth::DeliveryRetrying]);
        });
        let snapshot = snapshot_map(&recorder);
        for (metric, allowed) in WORKER_COMPUTE_METRIC_LABEL_KEYS {
            let (labels, _) = snapshot.get(*metric).expect("worker-compute metric");
            assert!(labels.keys().all(|label| allowed.contains(&label.as_str())));
        }
    }

    #[test]
    fn helpers_emit_expected_metrics_and_labels() {
        let recorder = DebuggingRecorder::new();
        let queue = QueueKey {
            namespace_id: NamespaceId(uuid::Uuid::nil()),
            task_queue: TaskQueueName("queue-a".into()),
            task_kind: TaskKind::Workflow,
            deployment: None,
            build_id: None,
        };

        with_local_recorder(&recorder, || {
            record_broker_publish(&queue);
            record_sync_match(&queue);
            record_non_sync_match(&queue);
            record_poll_timeout(&queue);
            set_queue_depth(&queue, "ready", 7);
            record_lane_submit_duration(3, std::time::Duration::from_millis(25));
            record_lane_processing_duration(
                "WorkflowTaskCompleted",
                std::time::Duration::from_millis(19),
            );
            set_lane_queue_depth(3, 5);
            set_lane_active_activations(3, 2);
            record_lane_refusal(3, "busy_workflow");
            record_not_shard_owner(NotShardOwnerOperationLabel::Submit);
            record_query_dispatch(
                QueryDispatchPathLabel::Direct,
                QueryDispatchOutcomeLabel::Published,
            );
            record_query_buffer_wait(
                std::time::Duration::from_millis(13),
                QueryBufferOutcomeLabel::Released,
            );
            record_workflow_task_started(OutcomeLabel::Success);
            record_workflow_task_completed(OutcomeLabel::Failure);
            record_workflow_task_timed_out(OutcomeLabel::Success);
            record_activity_task_started(OutcomeLabel::Success);
            record_activity_task_completed(OutcomeLabel::Success);
            record_activity_task_failed(OutcomeLabel::Failure);
            record_activity_task_retry(OutcomeLabel::Success);
            record_activity_task_timed_out(OutcomeLabel::Failure);
            record_scanner_tick("timer", 4);
            record_scanner_dispatched("timer", 4);
            record_scanner_stale_deleted("timer", 4, 2);
            record_occ_retry(RetryOutcomeLabel::Retry);
            record_transition_committed("default", "Start");
            record_events_emitted("WorkflowExecutionStarted", 2);
            record_commands_processed("Start");
        });

        let snapshot = snapshot_map(&recorder);

        let (labels, value) = snapshot.get(BROKER_PUBLISH_TOTAL).unwrap();
        assert_eq!(
            labels.get("namespace"),
            Some(&uuid::Uuid::nil().to_string())
        );
        assert_eq!(labels.get("task_queue"), Some(&"queue-a".to_string()));
        assert_eq!(labels.get("task_type"), Some(&"workflow".to_string()));
        assert_eq!(value, &DebugValue::Counter(1));

        assert_eq!(
            snapshot.get(BROKER_SYNC_MATCH_TOTAL).unwrap().1,
            DebugValue::Counter(1)
        );
        assert_eq!(
            snapshot.get(BROKER_NON_SYNC_MATCH_TOTAL).unwrap().1,
            DebugValue::Counter(1)
        );
        assert_eq!(
            snapshot.get(BROKER_POLL_TIMEOUT_TOTAL).unwrap().1,
            DebugValue::Counter(1)
        );
        assert_eq!(
            snapshot.get(BROKER_QUEUE_DEPTH).unwrap().1,
            DebugValue::Gauge(7.0.into())
        );

        let (labels, value) = snapshot.get(LANE_SUBMIT_DURATION_SECONDS).unwrap();
        assert_eq!(labels.get("lane_id"), Some(&"3".to_string()));
        match value {
            DebugValue::Histogram(values) => {
                assert_eq!(values.len(), 1);
                assert_eq!(values[0].into_inner(), 0.025f64);
            }
            other => panic!("expected histogram, got {other:?}"),
        }

        let (labels, value) = snapshot.get(LANE_PROCESSING_DURATION_SECONDS).unwrap();
        assert_eq!(
            labels.get("command_type"),
            Some(&"WorkflowTaskCompleted".to_string())
        );
        match value {
            DebugValue::Histogram(values) => {
                assert_eq!(values.len(), 1);
                assert_eq!(values[0].into_inner(), 0.019f64);
            }
            other => panic!("expected histogram, got {other:?}"),
        }

        let (labels, value) = snapshot.get(LANE_QUEUE_DEPTH).unwrap();
        assert_eq!(labels.get("lane_id"), Some(&"3".to_string()));
        assert_eq!(value, &DebugValue::Gauge(5.0.into()));

        let (labels, value) = snapshot.get(LANE_ACTIVE_ACTIVATIONS).unwrap();
        assert_eq!(labels.get("lane_id"), Some(&"3".to_string()));
        assert_eq!(value, &DebugValue::Gauge(2.0.into()));

        let (labels, value) = snapshot.get(LANE_REFUSALS_TOTAL).unwrap();
        assert_eq!(labels.get("lane_id"), Some(&"3".to_string()));
        assert_eq!(labels.get("kind"), Some(&"busy_workflow".to_string()));
        assert_eq!(value, &DebugValue::Counter(1));
        assert!(!snapshot.contains_key("tokeira_runtime_lane_carry_overs_total"));

        let (labels, value) = snapshot.get(NOT_SHARD_OWNER_TOTAL).unwrap();
        assert_eq!(labels.get("operation"), Some(&"submit".to_string()));
        assert_eq!(value, &DebugValue::Counter(1));
        assert!(!labels.contains_key("workflow_id"));
        assert!(!labels.contains_key("run_id"));

        let (labels, value) = snapshot.get(QUERY_DISPATCH_TOTAL).unwrap();
        assert_eq!(labels.get("path"), Some(&"direct".to_string()));
        assert_eq!(labels.get("outcome"), Some(&"published".to_string()));
        assert_eq!(value, &DebugValue::Counter(1));
        assert!(!labels.contains_key("query_id"));
        assert!(!labels.contains_key("workflow_id"));
        assert!(!labels.contains_key("run_id"));

        let (labels, value) = snapshot.get(QUERY_BUFFER_WAIT_SECONDS).unwrap();
        assert_eq!(labels.get("outcome"), Some(&"released".to_string()));
        match value {
            DebugValue::Histogram(values) => {
                assert_eq!(values.len(), 1);
                assert_eq!(values[0].into_inner(), 0.013f64);
            }
            other => panic!("expected histogram, got {other:?}"),
        }

        let (labels, value) = snapshot.get(WORKFLOW_TASK_STARTED_TOTAL).unwrap();
        assert_eq!(labels.get("outcome"), Some(&"success".to_string()));
        assert_eq!(value, &DebugValue::Counter(1));

        let (labels, value) = snapshot.get(WORKFLOW_TASK_COMPLETED_TOTAL).unwrap();
        assert_eq!(labels.get("outcome"), Some(&"failure".to_string()));
        assert_eq!(value, &DebugValue::Counter(1));

        let (labels, value) = snapshot.get(WORKFLOW_TASK_TIMED_OUT_TOTAL).unwrap();
        assert_eq!(labels.get("outcome"), Some(&"success".to_string()));
        assert_eq!(value, &DebugValue::Counter(1));

        let (labels, value) = snapshot.get(ACTIVITY_TASK_STARTED_TOTAL).unwrap();
        assert_eq!(labels.get("outcome"), Some(&"success".to_string()));
        assert_eq!(value, &DebugValue::Counter(1));

        let (labels, value) = snapshot.get(ACTIVITY_TASK_COMPLETED_TOTAL).unwrap();
        assert_eq!(labels.get("outcome"), Some(&"success".to_string()));
        assert_eq!(value, &DebugValue::Counter(1));

        let (labels, value) = snapshot.get(ACTIVITY_TASK_FAILED_TOTAL).unwrap();
        assert_eq!(labels.get("outcome"), Some(&"failure".to_string()));
        assert_eq!(value, &DebugValue::Counter(1));

        let (labels, value) = snapshot.get(ACTIVITY_TASK_RETRY_TOTAL).unwrap();
        assert_eq!(labels.get("outcome"), Some(&"success".to_string()));
        assert_eq!(value, &DebugValue::Counter(1));

        let (labels, value) = snapshot.get(ACTIVITY_TASK_TIMED_OUT_TOTAL).unwrap();
        assert_eq!(labels.get("outcome"), Some(&"failure".to_string()));
        assert_eq!(value, &DebugValue::Counter(1));

        let (labels, value) = snapshot.get(SCANNER_TICK_TOTAL).unwrap();
        assert_eq!(labels.get("scanner_type"), Some(&"timer".to_string()));
        assert_eq!(labels.get("shard_id"), Some(&"4".to_string()));
        assert_eq!(value, &DebugValue::Counter(1));

        let (labels, value) = snapshot.get(SCANNER_DISPATCHED_TOTAL).unwrap();
        assert_eq!(labels.get("scanner_type"), Some(&"timer".to_string()));
        assert_eq!(labels.get("shard_id"), Some(&"4".to_string()));
        assert_eq!(value, &DebugValue::Counter(1));

        let (labels, value) = snapshot.get(SCANNER_STALE_DELETED_TOTAL).unwrap();
        assert_eq!(labels.get("scanner_type"), Some(&"timer".to_string()));
        assert_eq!(labels.get("shard_id"), Some(&"4".to_string()));
        assert_eq!(value, &DebugValue::Counter(2));

        let (labels, value) = snapshot.get(OCC_RETRY_TOTAL).unwrap();
        assert_eq!(labels.get("outcome"), Some(&"retry".to_string()));
        assert_eq!(value, &DebugValue::Counter(1));

        let (labels, value) = snapshot.get(KERNEL_TRANSITION_COMMITTED_TOTAL).unwrap();
        assert_eq!(labels.get("namespace"), Some(&"default".to_string()));
        assert_eq!(labels.get("command_type"), Some(&"Start".to_string()));
        assert_eq!(value, &DebugValue::Counter(1));

        let (labels, value) = snapshot.get(KERNEL_EVENTS_EMITTED_TOTAL).unwrap();
        assert_eq!(
            labels.get("event_type"),
            Some(&"WorkflowExecutionStarted".to_string())
        );
        assert_eq!(value, &DebugValue::Counter(2));

        let (labels, value) = snapshot.get(KERNEL_COMMANDS_PROCESSED_TOTAL).unwrap();
        assert_eq!(labels.get("command_type"), Some(&"Start".to_string()));
        assert_eq!(value, &DebugValue::Counter(1));
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(100))]

        // Feature: worker-compute-controller, Property 16: diagnostics and telemetry remain bounded and truthful
        #[test]
        fn property_worker_compute_diagnostics_and_telemetry_are_bounded(
            seed in any::<u128>(),
            health_index in 0_usize..11,
            failure_index in proptest::option::of(0_usize..11),
        ) {
            let health = [
                WorkerComputeHealth::Active,
                WorkerComputeHealth::Disabled,
                WorkerComputeHealth::UnsupportedProvider,
                WorkerComputeHealth::UnsupportedScaler,
                WorkerComputeHealth::InvalidConfiguration,
                WorkerComputeHealth::ProviderRequestTooLarge,
                WorkerComputeHealth::MisconfiguredEndpoint,
                WorkerComputeHealth::CapacityLimited,
                WorkerComputeHealth::DeliveryRetrying,
                WorkerComputeHealth::DeliveryTerminalFailure,
                WorkerComputeHealth::Inactive,
            ][health_index];
            let failures = [
                WorkerComputeFailureCategory::NamespaceUnresolved,
                WorkerComputeFailureCategory::EndpointNotFound,
                WorkerComputeFailureCategory::Transport,
                WorkerComputeFailureCategory::RetryableHandler,
                WorkerComputeFailureCategory::NonRetryableHandler,
                WorkerComputeFailureCategory::OperationUnsuccessful,
                WorkerComputeFailureCategory::AsyncResponse,
                WorkerComputeFailureCategory::RequestTooLarge,
                WorkerComputeFailureCategory::InvalidResponsePayload,
                WorkerComputeFailureCategory::ResponseIdMismatch,
                WorkerComputeFailureCategory::Storage,
            ];
            let failure = failure_index.map(|index| failures[index]);
            let namespace_id = NamespaceId(Uuid::from_u128(seed));
            let view = WorkerComputeControllerHealthView {
                namespace_name: format!("namespace-{seed}"),
                controller_key: ControllerInstanceKey {
                    namespace_id,
                    deployment_name: DeploymentId(format!("deployment-{seed}")),
                    build_id: BuildId(format!("build-{seed}")),
                },
                scaling_group: ScalingGroupId(format!("group-{seed}")),
                fingerprint: ConfigurationFingerprint::from_canonical_bytes(
                    &seed.to_be_bytes(),
                ),
                health,
                last_action_id: Some(Uuid::from_u128(seed.rotate_left(1))),
                last_failure_category: failure,
                next_metrics_poll_at: None,
            };
            let first = serde_json::to_string(&view).expect("diagnostic JSON");
            let second = serde_json::to_string(&view).expect("diagnostic JSON");
            prop_assert_eq!(&first, &second);
            prop_assert_eq!(view.health, health);
            prop_assert_eq!(view.last_failure_category, failure);
            prop_assert!(!first.contains("provider_details"));
            prop_assert!(!first.contains("credential"));

            let forbidden = [
                "task_queue",
                "action_id",
                "deployment",
                "build_id",
                "scaling_group",
            ];
            for (_, labels) in WORKER_COMPUTE_METRIC_LABEL_KEYS {
                prop_assert!(labels.iter().all(|label| !forbidden.contains(label)));
            }
        }
    }
}
