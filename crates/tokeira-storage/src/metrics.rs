//! Storage metric definitions and recording helpers.
//!
//! Metric names live in one manifest so naming validation can cover the whole
//! crate. Callers should use the small recording helpers instead of constructing
//! ad hoc metrics, which keeps label sets stable for dashboards and alerts.

use metrics::{counter, gauge, histogram};
use tokeira_observability::{DbClassLabel, OutcomeLabel, RetryOutcomeLabel, StorageOperationLabel};
use tokeira_types::MetricType;
#[cfg(test)]
use tokeira_types::validate_metric_name;

pub const COMMIT_TRANSITION_DURATION_SECONDS: &str =
    "tokeira_storage_commit_transition_duration_seconds";
/// Count discarded Describe observations once per affected run load.
/// Run identifiers belong on the accompanying warning to bound cardinality.
pub const WORKER_OBSERVATIONS_DROPPED_TOTAL: &str =
    "tokeira_storage_worker_observations_dropped_total";
pub const LOAD_RUN_DURATION_SECONDS: &str = "tokeira_storage_load_run_duration_seconds";
pub const READ_HISTORY_DURATION_SECONDS: &str = "tokeira_storage_read_history_duration_seconds";
pub const READ_HISTORY_EVENTS: &str = "tokeira_storage_read_history_events";
pub const OPERATION_TOTAL: &str = "tokeira_storage_repository_operation_total";
pub const DSQL_COMMITS_IN_FLIGHT: &str = "tokeira_dsql_commits_in_flight";
pub const DSQL_POOL_CONNECTIONS_TOTAL: &str = "tokeira_dsql_pool_connections_total";
pub const DSQL_POOL_CHECKOUT_DURATION_SECONDS: &str = "tokeira_dsql_pool_checkout_duration_seconds";
pub const DSQL_POOL_EMPTY_RESERVOIR_TOTAL: &str = "tokeira_dsql_pool_empty_reservoir_total";
pub const DSQL_POOL_CONNECTIONS_CREATED_TOTAL: &str = "tokeira_dsql_pool_connections_created_total";
pub const DSQL_POOL_CONNECTIONS_RETIRED_TOTAL: &str = "tokeira_dsql_pool_connections_retired_total";
pub const DSQL_POOL_CONNECTIONS_RETURNED_TOTAL: &str =
    "tokeira_dsql_pool_connections_returned_total";
pub const DSQL_POOL_RATE_LIMITER_TOKENS: &str = "tokeira_dsql_pool_rate_limiter_tokens";
pub const DSQL_POOL_RATE_LIMITER_RATE: &str = "tokeira_dsql_pool_rate_limiter_rate";
pub const DSQL_POOL_RATE_LIMITER_FALLBACK: &str = "tokeira_dsql_pool_rate_limiter_fallback";
pub const DSQL_POOL_CLASS_BUDGET_TOTAL: &str = "tokeira_dsql_pool_class_budget_total";
pub const DSQL_POOL_CLASS_IN_USE: &str = "tokeira_dsql_pool_class_in_use";
pub const DSQL_POOL_CLASS_WAITERS: &str = "tokeira_dsql_pool_class_waiters";
pub const DSQL_CLASS_PERMIT_WAIT_DURATION_SECONDS: &str =
    "tokeira_dsql_class_permit_wait_duration_seconds";
pub const DSQL_POOL_WAITING: &str = "tokeira_dsql_pool_waiting_requests";
pub const DSQL_OPERATION_DURATION_SECONDS: &str = "tokeira_storage_dsql_operation_duration_seconds";
pub const DSQL_STATEMENT_DURATION_SECONDS: &str = "tokeira_storage_dsql_statement_duration_seconds";
pub const DSQL_OCC_CONFLICT_TOTAL: &str = "tokeira_storage_dsql_occ_conflict_total";
pub const DSQL_RETRY_TOTAL: &str = "tokeira_storage_dsql_retry_total";
pub const DSQL_OPERATION_TOTAL: &str = "tokeira_storage_dsql_operation_total";
pub const DSQL_RESERVOIR_READY_CONNECTIONS: &str = "tokeira_dsql_reservoir_ready_connections";
pub const DSQL_RESERVOIR_IN_FLIGHT: &str = "tokeira_dsql_reservoir_in_flight";
pub const DSQL_RESERVOIR_TARGET_CONNECTIONS: &str = "tokeira_dsql_reservoir_target_connections";
pub const DSQL_RESERVOIR_LIVE_CONNECTIONS: &str = "tokeira_dsql_reservoir_live_connections";
pub const DSQL_RESERVOIR_REFILL_ERRORS_TOTAL: &str = "tokeira_dsql_reservoir_refill_errors_total";
pub const DSQL_RESERVOIR_REFILL_DURATION_SECONDS: &str =
    "tokeira_dsql_reservoir_refill_duration_seconds";
pub const DSQL_PROJECTION_READ_DURATION_SECONDS: &str =
    "tokeira_storage_dsql_projection_read_duration_seconds";
pub const DSQL_PROJECTION_BATCH_SIZE: &str = "tokeira_storage_dsql_projection_batch_size";
pub const DSQL_RESERVOIR_CONNECTION_CREATE_DURATION_SECONDS: &str =
    "tokeira_dsql_reservoir_connection_create_duration_seconds";
pub const DSQL_RESERVOIR_CONNECTION_VALIDATE_DURATION_SECONDS: &str =
    "tokeira_dsql_reservoir_connection_validate_duration_seconds";
pub const DSQL_RESERVOIR_CONNECTION_AGE_SECONDS: &str =
    "tokeira_dsql_reservoir_connection_age_seconds";
pub const DSQL_RATE_LIMITER_TOKENS_REMAINING: &str = "tokeira_dsql_rate_limiter_tokens_remaining";
pub const DSQL_RATE_LIMITER_THROTTLED_TOTAL: &str = "tokeira_dsql_rate_limiter_throttled_total";
pub const DSQL_RATE_LIMITER_THROTTLE_DURATION_SECONDS: &str =
    "tokeira_dsql_rate_limiter_throttle_duration_seconds";
pub const DSQL_QUERY_DURATION_SECONDS: &str = "tokeira_storage_dsql_query_duration_seconds";
pub const DSQL_ROWS_READ: &str = "tokeira_storage_dsql_rows_read";
pub const DSQL_ROWS_WRITTEN: &str = "tokeira_storage_dsql_rows_written";
pub const DSQL_COMMIT_RETRIES: &str = "tokeira_storage_dsql_commit_retries";
pub const DSQL_RESERVOIR_UTILIZATION_RATIO: &str = "tokeira_dsql_reservoir_utilization_ratio";
pub const DSQL_SHARD_OPERATION_TOTAL: &str = "tokeira_storage_dsql_shard_operation_total";
pub const DSQL_SHARD_CONFLICT_TOTAL: &str = "tokeira_storage_dsql_shard_conflict_total";
pub const DSQL_SHARD_DURATION_SECONDS: &str = "tokeira_storage_dsql_shard_duration_seconds";
pub const DSQL_CONNECTION_ERROR_TOTAL: &str = "tokeira_dsql_connection_error_total";
pub const DSQL_ERROR_CODE_TOTAL: &str = "tokeira_dsql_error_code_total";
pub const DSQL_CONNECTION_LEAK_DETECTED_TOTAL: &str = "tokeira_dsql_connection_leak_detected_total";
pub const DSQL_CONNECTION_LEAK_SUSPECTS: &str = "tokeira_dsql_connection_leak_suspects";
pub const DSQL_CONNECTION_CHECKOUT_OVERDUE_SECONDS: &str =
    "tokeira_dsql_connection_checkout_overdue_seconds";
pub const MIGRATION_APPLIED_TOTAL: &str = "tokeira_storage_migration_applied_total";
pub const MIGRATION_DURATION_SECONDS: &str = "tokeira_storage_migration_duration_seconds";

pub const DSQL_CLUSTER_CONNECTION_LIMIT: &str = "tokeira_dsql_cluster_connection_limit";
pub const DSQL_FLEET_CONNECTION_CEILING: &str = "tokeira_dsql_fleet_connection_ceiling";
pub const DSQL_FLEET_CONNECTIONS_HELD: &str = "tokeira_dsql_fleet_connections_held";
pub const DSQL_CONNECTION_LEARNED_RATE: &str = "tokeira_dsql_connection_learned_rate";
pub const DSQL_CONNECTION_LEARNED_BURST: &str = "tokeira_dsql_connection_learned_burst";
pub const DSQL_CONNECTION_LEDGER_UNREACHABLE: &str = "tokeira_dsql_connection_ledger_unreachable";
pub const DSQL_CONNECTION_ADMISSIONS_TOTAL: &str = "tokeira_dsql_connection_admissions_total";
pub const DSQL_CONNECTION_REFUSALS_TOTAL: &str = "tokeira_dsql_connection_refusals_total";
pub const DSQL_CONNECTION_PAUSES_TOTAL: &str = "tokeira_dsql_connection_pauses_total";
pub const DSQL_CONNECTION_PROBES_TOTAL: &str = "tokeira_dsql_connection_probes_total";
// One node's connections, named beside the fleet's (`DSQL_FLEET_*`).
pub const DSQL_CONNECTIONS_FAIR_SHARE: &str = "tokeira_dsql_node_connection_fair_share";
pub const DSQL_CONNECTIONS_ALLOCATION: &str = "tokeira_dsql_node_connection_allocation";
pub const DSQL_CONNECTIONS_HELD: &str = "tokeira_dsql_node_connections_held";
pub const DSQL_CONNECTIONS_IN_USE: &str = "tokeira_dsql_node_connections_in_use";

const UPGRADE_SHARDS: &str = "tokeira_store_upgrade_shard_count";
const UPGRADE_MOVED: &str = "tokeira_store_upgrade_moved_shard_count";
const UPGRADE_FINISHED: &str = "tokeira_store_upgrade_is_finished";

/// Each observer reports the same store totals. Summing across observers
/// would count the same shards more than once.
pub fn record_upgrade_view(view: &crate::UpgradeView) {
    gauge!(UPGRADE_SHARDS).set(f64::from(view.shards));
    gauge!(UPGRADE_MOVED).set(f64::from(view.moved));
    gauge!(UPGRADE_FINISHED).set(f64::from(view.finished));
}

pub const METRIC_NAMES: &[(&str, MetricType)] = &[
    (UPGRADE_SHARDS, MetricType::Gauge),
    (UPGRADE_MOVED, MetricType::Gauge),
    (UPGRADE_FINISHED, MetricType::Gauge),
    (
        COMMIT_TRANSITION_DURATION_SECONDS,
        MetricType::DurationHistogram,
    ),
    (LOAD_RUN_DURATION_SECONDS, MetricType::DurationHistogram),
    (READ_HISTORY_DURATION_SECONDS, MetricType::DurationHistogram),
    (READ_HISTORY_EVENTS, MetricType::Histogram),
    (OPERATION_TOTAL, MetricType::Counter),
    (WORKER_OBSERVATIONS_DROPPED_TOTAL, MetricType::Counter),
    (DSQL_COMMITS_IN_FLIGHT, MetricType::Gauge),
    (DSQL_POOL_CONNECTIONS_TOTAL, MetricType::Gauge),
    (
        DSQL_POOL_CHECKOUT_DURATION_SECONDS,
        MetricType::DurationHistogram,
    ),
    (DSQL_POOL_EMPTY_RESERVOIR_TOTAL, MetricType::Counter),
    (DSQL_POOL_CONNECTIONS_CREATED_TOTAL, MetricType::Counter),
    (DSQL_POOL_CONNECTIONS_RETIRED_TOTAL, MetricType::Counter),
    (DSQL_POOL_CONNECTIONS_RETURNED_TOTAL, MetricType::Counter),
    (DSQL_POOL_RATE_LIMITER_TOKENS, MetricType::Gauge),
    (DSQL_POOL_RATE_LIMITER_RATE, MetricType::Gauge),
    (DSQL_POOL_RATE_LIMITER_FALLBACK, MetricType::Gauge),
    (DSQL_CLUSTER_CONNECTION_LIMIT, MetricType::Gauge),
    (DSQL_FLEET_CONNECTION_CEILING, MetricType::Gauge),
    (DSQL_FLEET_CONNECTIONS_HELD, MetricType::Gauge),
    (DSQL_CONNECTION_LEARNED_RATE, MetricType::Gauge),
    (DSQL_CONNECTION_LEARNED_BURST, MetricType::Gauge),
    (DSQL_CONNECTION_LEDGER_UNREACHABLE, MetricType::Gauge),
    (DSQL_CONNECTION_ADMISSIONS_TOTAL, MetricType::Counter),
    (DSQL_CONNECTION_REFUSALS_TOTAL, MetricType::Counter),
    (DSQL_CONNECTION_PAUSES_TOTAL, MetricType::Counter),
    (DSQL_CONNECTION_PROBES_TOTAL, MetricType::Counter),
    (DSQL_CONNECTIONS_FAIR_SHARE, MetricType::Gauge),
    (DSQL_CONNECTIONS_ALLOCATION, MetricType::Gauge),
    (DSQL_CONNECTIONS_HELD, MetricType::Gauge),
    (DSQL_CONNECTIONS_IN_USE, MetricType::Gauge),
    (DSQL_POOL_CLASS_BUDGET_TOTAL, MetricType::Gauge),
    (DSQL_POOL_CLASS_IN_USE, MetricType::Gauge),
    (DSQL_POOL_CLASS_WAITERS, MetricType::Gauge),
    (
        DSQL_CLASS_PERMIT_WAIT_DURATION_SECONDS,
        MetricType::DurationHistogram,
    ),
    (DSQL_POOL_WAITING, MetricType::Gauge),
    (
        DSQL_OPERATION_DURATION_SECONDS,
        MetricType::DurationHistogram,
    ),
    (
        DSQL_STATEMENT_DURATION_SECONDS,
        MetricType::DurationHistogram,
    ),
    (DSQL_OCC_CONFLICT_TOTAL, MetricType::Counter),
    (DSQL_RETRY_TOTAL, MetricType::Counter),
    (DSQL_OPERATION_TOTAL, MetricType::Counter),
    (DSQL_RESERVOIR_READY_CONNECTIONS, MetricType::Gauge),
    (DSQL_RESERVOIR_IN_FLIGHT, MetricType::Gauge),
    (DSQL_RESERVOIR_TARGET_CONNECTIONS, MetricType::Gauge),
    (DSQL_RESERVOIR_LIVE_CONNECTIONS, MetricType::Gauge),
    (DSQL_RESERVOIR_REFILL_ERRORS_TOTAL, MetricType::Counter),
    (
        DSQL_RESERVOIR_REFILL_DURATION_SECONDS,
        MetricType::DurationHistogram,
    ),
    (
        DSQL_PROJECTION_READ_DURATION_SECONDS,
        MetricType::DurationHistogram,
    ),
    (DSQL_PROJECTION_BATCH_SIZE, MetricType::Histogram),
    (
        DSQL_RESERVOIR_CONNECTION_CREATE_DURATION_SECONDS,
        MetricType::DurationHistogram,
    ),
    (
        DSQL_RESERVOIR_CONNECTION_VALIDATE_DURATION_SECONDS,
        MetricType::DurationHistogram,
    ),
    (
        DSQL_RESERVOIR_CONNECTION_AGE_SECONDS,
        MetricType::DurationHistogram,
    ),
    (DSQL_RATE_LIMITER_TOKENS_REMAINING, MetricType::Gauge),
    (DSQL_RATE_LIMITER_THROTTLED_TOTAL, MetricType::Counter),
    (
        DSQL_RATE_LIMITER_THROTTLE_DURATION_SECONDS,
        MetricType::DurationHistogram,
    ),
    (DSQL_QUERY_DURATION_SECONDS, MetricType::DurationHistogram),
    (DSQL_ROWS_READ, MetricType::Histogram),
    (DSQL_ROWS_WRITTEN, MetricType::Histogram),
    (DSQL_COMMIT_RETRIES, MetricType::Histogram),
    (DSQL_RESERVOIR_UTILIZATION_RATIO, MetricType::Gauge),
    (DSQL_SHARD_OPERATION_TOTAL, MetricType::Counter),
    (DSQL_SHARD_CONFLICT_TOTAL, MetricType::Counter),
    (DSQL_SHARD_DURATION_SECONDS, MetricType::DurationHistogram),
    (DSQL_CONNECTION_ERROR_TOTAL, MetricType::Counter),
    (DSQL_ERROR_CODE_TOTAL, MetricType::Counter),
    (DSQL_CONNECTION_LEAK_DETECTED_TOTAL, MetricType::Counter),
    (DSQL_CONNECTION_LEAK_SUSPECTS, MetricType::Gauge),
    (
        DSQL_CONNECTION_CHECKOUT_OVERDUE_SECONDS,
        MetricType::DurationHistogram,
    ),
    (MIGRATION_APPLIED_TOTAL, MetricType::Counter),
    (MIGRATION_DURATION_SECONDS, MetricType::DurationHistogram),
];

pub fn record_commit_transition_duration(
    namespace: Option<String>,
    outcome: &'static str,
    duration: std::time::Duration,
) {
    // Unknown is explicit rather than omitted so dashboard aggregations do not
    // silently split on missing labels.
    let namespace = namespace.unwrap_or_else(|| "unknown".to_string());
    histogram!(
        COMMIT_TRANSITION_DURATION_SECONDS,
        "namespace" => namespace,
        "outcome" => outcome,
    )
    .record(duration.as_secs_f64());
}

/// Record one discard regardless of the number of affected activities.
pub(crate) fn record_worker_observations_dropped() {
    counter!(WORKER_OBSERVATIONS_DROPPED_TOTAL).increment(1);
}

pub fn record_load_run_duration(duration: std::time::Duration) {
    histogram!(LOAD_RUN_DURATION_SECONDS).record(duration.as_secs_f64());
}

pub fn record_read_history_duration(duration: std::time::Duration) {
    histogram!(READ_HISTORY_DURATION_SECONDS).record(duration.as_secs_f64());
}

pub fn record_read_history_events(count: usize) {
    histogram!(READ_HISTORY_EVENTS).record(count as f64);
}

pub fn record_storage_operation(operation: &'static str, outcome: &'static str) {
    counter!(OPERATION_TOTAL, "operation" => operation, "outcome" => outcome).increment(1);
}

pub fn increment_dsql_commits_in_flight() {
    gauge!(DSQL_COMMITS_IN_FLIGHT).increment(1.0);
}

pub fn decrement_dsql_commits_in_flight() {
    gauge!(DSQL_COMMITS_IN_FLIGHT).decrement(1.0);
}

pub fn record_dsql_pool_connections_total(count: usize) {
    gauge!(DSQL_POOL_CONNECTIONS_TOTAL).set(count as f64);
}

pub fn record_dsql_pool_checkout_duration(class: DbClassLabel, duration: std::time::Duration) {
    histogram!(DSQL_POOL_CHECKOUT_DURATION_SECONDS, "class" => class.as_str())
        .record(duration.as_secs_f64());
}

pub fn record_dsql_pool_empty_reservoir() {
    counter!(DSQL_POOL_EMPTY_RESERVOIR_TOTAL).increment(1);
}

pub fn record_dsql_pool_connection_created() {
    counter!(DSQL_POOL_CONNECTIONS_CREATED_TOTAL).increment(1);
}

pub fn record_dsql_pool_connection_retired(reason: &'static str) {
    counter!(DSQL_POOL_CONNECTIONS_RETIRED_TOTAL, "reason" => reason).increment(1);
}

pub fn record_dsql_pool_connection_returned() {
    counter!(DSQL_POOL_CONNECTIONS_RETURNED_TOTAL).increment(1);
}

pub fn record_dsql_pool_rate_limiter(tokens: f64, rate: f64) {
    gauge!(DSQL_POOL_RATE_LIMITER_TOKENS).set(tokens);
    gauge!(DSQL_POOL_RATE_LIMITER_RATE).set(rate);
}

/// One while connection creations are admitted by the process-local fallback
/// limiter because DynamoDB failed, zero once DynamoDB answers again.
pub fn set_dsql_pool_rate_limiter_fallback(active: bool) {
    gauge!(DSQL_POOL_RATE_LIMITER_FALLBACK).set(if active { 1.0 } else { 0.0 });
}

/// The connection ledger's view of the fleet for one DSQL endpoint, as one
/// node last saw it.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct DsqlLedgerGauges<'a> {
    pub endpoint: &'a str,
    pub limit: u32,
    /// Where the limit came from: `cluster`, `account` or `default`.
    pub limit_source: &'static str,
    pub ceiling: u32,
    pub fleet_held: u32,
    pub learned_rate: f64,
    pub learned_burst: u32,
    pub reachable: bool,
}

/// Every source the cluster connection limit can come from. The series of
/// the sources not in use read zero, so a dashboard can sum the three.
const DSQL_LIMIT_SOURCES: [&str; 3] = ["cluster", "account", "default"];

pub fn record_dsql_connection_ledger(gauges: DsqlLedgerGauges<'_>) {
    let endpoint = gauges.endpoint.to_owned();
    for source in DSQL_LIMIT_SOURCES {
        let value = if source == gauges.limit_source {
            f64::from(gauges.limit)
        } else {
            0.0
        };
        gauge!(DSQL_CLUSTER_CONNECTION_LIMIT, "endpoint" => endpoint.clone(), "source" => source)
            .set(value);
    }
    gauge!(DSQL_FLEET_CONNECTION_CEILING, "endpoint" => endpoint.clone())
        .set(f64::from(gauges.ceiling));
    gauge!(DSQL_FLEET_CONNECTIONS_HELD, "endpoint" => endpoint.clone())
        .set(f64::from(gauges.fleet_held));
    gauge!(DSQL_CONNECTION_LEARNED_RATE, "endpoint" => endpoint.clone()).set(gauges.learned_rate);
    gauge!(DSQL_CONNECTION_LEARNED_BURST, "endpoint" => endpoint.clone())
        .set(f64::from(gauges.learned_burst));
    gauge!(DSQL_CONNECTION_LEDGER_UNREACHABLE, "endpoint" => endpoint).set(if gauges.reachable {
        0.0
    } else {
        1.0
    });
}

/// What one node holds of the fleet's connections to one DSQL endpoint.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DsqlNodeGauges<'a> {
    pub endpoint: &'a str,
    pub fair_share: u32,
    pub allocation: u32,
    pub held: usize,
    pub in_use: usize,
    /// The process limit that bounds what the node may hold, `open_files` or
    /// `memory`, or `none`.
    pub limited_by: &'static str,
}

/// Every value of the held gauge's `limited_by` label. The series of the
/// limits not binding read zero, so the node's held count is their sum.
const DSQL_HELD_LIMITS: [&str; 3] = ["open_files", "memory", "none"];

pub fn record_dsql_node_connections(gauges: DsqlNodeGauges<'_>) {
    let endpoint = gauges.endpoint.to_owned();
    gauge!(DSQL_CONNECTIONS_FAIR_SHARE, "endpoint" => endpoint.clone())
        .set(f64::from(gauges.fair_share));
    gauge!(DSQL_CONNECTIONS_ALLOCATION, "endpoint" => endpoint.clone())
        .set(f64::from(gauges.allocation));
    for limit in DSQL_HELD_LIMITS {
        let value = if limit == gauges.limited_by {
            gauges.held as f64
        } else {
            0.0
        };
        gauge!(DSQL_CONNECTIONS_HELD, "endpoint" => endpoint.clone(), "limited_by" => limit)
            .set(value);
    }
    gauge!(DSQL_CONNECTIONS_IN_USE, "endpoint" => endpoint).set(gauges.in_use as f64);
}

/// One new connection the ledger admitted, by why it was asked for.
pub fn record_dsql_connection_admission(endpoint: &str, priority: &'static str) {
    counter!(DSQL_CONNECTION_ADMISSIONS_TOTAL, "endpoint" => endpoint.to_owned(), "priority" => priority)
        .increment(1);
}

/// One connect DSQL refused for its limits, by SQLSTATE.
pub fn record_dsql_connection_refusal(endpoint: &str, sqlstate: &'static str) {
    counter!(DSQL_CONNECTION_REFUSALS_TOTAL, "endpoint" => endpoint.to_owned(), "sqlstate" => sqlstate)
        .increment(1);
}

/// One pause of every node's new connections, begun by a refusal.
pub fn record_dsql_connection_pause(endpoint: &str) {
    counter!(DSQL_CONNECTION_PAUSES_TOTAL, "endpoint" => endpoint.to_owned()).increment(1);
}

/// One probe's end: `connected`, `refused` or `unanswered`.
pub fn record_dsql_connection_probe(endpoint: &str, outcome: &'static str) {
    counter!(DSQL_CONNECTION_PROBES_TOTAL, "endpoint" => endpoint.to_owned(), "outcome" => outcome)
        .increment(1);
}

/// One class's admission: the connections it may use, those it has in use, and
/// its callers waiting, recorded together on one label set.
///
/// A class may use every connection the node holds, so `held` is the same for
/// each class. It keeps the gauge name `tokeira_dsql_pool_class_budget_total`,
/// which dashboards already read. A class's use divided by it stays low while
/// several classes share a full pool, so only `waiters` says that a class
/// waits.
pub fn record_dsql_pool_class_admission(
    class: DbClassLabel,
    held: usize,
    in_use: usize,
    waiters: usize,
) {
    gauge!(DSQL_POOL_CLASS_BUDGET_TOTAL, "class" => class.as_str()).set(held as f64);
    gauge!(DSQL_POOL_CLASS_IN_USE, "class" => class.as_str()).set(in_use as f64);
    gauge!(DSQL_POOL_CLASS_WAITERS, "class" => class.as_str()).set(waiters as f64);
}

pub fn increment_dsql_pool_waiting(class: DbClassLabel) {
    gauge!(DSQL_POOL_WAITING, "class" => class.as_str()).increment(1.0);
}

pub fn decrement_dsql_pool_waiting(class: DbClassLabel) {
    gauge!(DSQL_POOL_WAITING, "class" => class.as_str()).decrement(1.0);
}

pub fn record_dsql_class_permit_wait_duration(class: DbClassLabel, duration: std::time::Duration) {
    histogram!(DSQL_CLASS_PERMIT_WAIT_DURATION_SECONDS, "class" => class.as_str())
        .record(duration.as_secs_f64());
}

pub fn record_dsql_operation_duration(
    operation: &'static str,
    outcome: &'static str,
    duration: std::time::Duration,
) {
    histogram!(DSQL_OPERATION_DURATION_SECONDS, "operation" => operation, "outcome" => outcome)
        .record(duration.as_secs_f64());
}

pub fn record_dsql_statement_duration(
    operation: &'static str,
    statement: &'static str,
    duration: std::time::Duration,
) {
    histogram!(DSQL_STATEMENT_DURATION_SECONDS, "operation" => operation, "statement" => statement)
        .record(duration.as_secs_f64());
}

pub fn record_dsql_occ_conflict(operation: StorageOperationLabel) {
    counter!(DSQL_OCC_CONFLICT_TOTAL, "operation" => operation.as_str()).increment(1);
}

pub fn record_dsql_retry(operation: StorageOperationLabel, outcome: RetryOutcomeLabel) {
    counter!(DSQL_RETRY_TOTAL, "operation" => operation.as_str(), "outcome" => outcome.as_str())
        .increment(1);
}

pub fn record_dsql_operation_total(operation: &'static str, outcome: &'static str) {
    counter!(DSQL_OPERATION_TOTAL, "operation" => operation, "outcome" => outcome).increment(1);
}

pub fn set_dsql_reservoir_in_flight(count: usize) {
    gauge!(DSQL_RESERVOIR_IN_FLIGHT).set(count as f64);
}

pub fn set_dsql_reservoir_ready_connections(count: usize) {
    gauge!(DSQL_RESERVOIR_READY_CONNECTIONS).set(count as f64);
}

pub fn set_dsql_reservoir_target_connections(count: usize) {
    gauge!(DSQL_RESERVOIR_TARGET_CONNECTIONS).set(count as f64);
}

/// Connections the reservoir holds: ready, checked out and being created.
pub fn set_dsql_reservoir_live_connections(count: usize) {
    gauge!(DSQL_RESERVOIR_LIVE_CONNECTIONS).set(count as f64);
}

pub fn record_dsql_reservoir_refill_error(reason: &'static str) {
    counter!(DSQL_RESERVOIR_REFILL_ERRORS_TOTAL, "reason" => reason).increment(1);
}

pub fn record_dsql_reservoir_refill_duration(outcome: OutcomeLabel, duration: std::time::Duration) {
    histogram!(DSQL_RESERVOIR_REFILL_DURATION_SECONDS, "outcome" => outcome.as_str())
        .record(duration.as_secs_f64());
}

pub fn record_dsql_projection_read_duration(partition_id: u32, duration: std::time::Duration) {
    histogram!(DSQL_PROJECTION_READ_DURATION_SECONDS, "partition_id" => partition_id.to_string())
        .record(duration.as_secs_f64());
}

pub fn record_dsql_projection_batch_size(partition_id: u32, batch_size: usize) {
    histogram!(DSQL_PROJECTION_BATCH_SIZE, "partition_id" => partition_id.to_string())
        .record(batch_size as f64);
}

pub fn record_dsql_reservoir_connection_create_duration(duration: std::time::Duration) {
    histogram!(DSQL_RESERVOIR_CONNECTION_CREATE_DURATION_SECONDS).record(duration.as_secs_f64());
}

pub fn record_dsql_reservoir_connection_validate_duration(duration: std::time::Duration) {
    histogram!(DSQL_RESERVOIR_CONNECTION_VALIDATE_DURATION_SECONDS).record(duration.as_secs_f64());
}

pub fn record_dsql_reservoir_connection_age(reason: &'static str, age: std::time::Duration) {
    histogram!(DSQL_RESERVOIR_CONNECTION_AGE_SECONDS, "retirement_reason" => reason)
        .record(age.as_secs_f64());
}

pub fn set_dsql_rate_limiter_tokens_remaining(tokens: f64) {
    gauge!(DSQL_RATE_LIMITER_TOKENS_REMAINING).set(tokens);
}

pub fn record_dsql_rate_limiter_throttled() {
    counter!(DSQL_RATE_LIMITER_THROTTLED_TOTAL).increment(1);
}

pub fn record_dsql_rate_limiter_throttle_duration(duration: std::time::Duration) {
    histogram!(DSQL_RATE_LIMITER_THROTTLE_DURATION_SECONDS).record(duration.as_secs_f64());
}

pub fn record_dsql_query_duration(
    operation: &'static str,
    outcome: &'static str,
    duration: std::time::Duration,
) {
    histogram!(DSQL_QUERY_DURATION_SECONDS, "operation" => operation, "outcome" => outcome)
        .record(duration.as_secs_f64());
}

pub fn record_dsql_rows_read(operation: &'static str, count: usize) {
    histogram!(DSQL_ROWS_READ, "operation" => operation).record(count as f64);
}

pub fn record_dsql_rows_written(operation: &'static str, count: u64) {
    histogram!(DSQL_ROWS_WRITTEN, "operation" => operation).record(count as f64);
}

pub fn record_dsql_commit_retries(retries: u32) {
    histogram!(DSQL_COMMIT_RETRIES).record(f64::from(retries));
}

pub fn set_dsql_reservoir_utilization_ratio(in_flight: usize, ready: usize) {
    let total = in_flight + ready;
    let ratio = if total == 0 {
        0.0
    } else {
        in_flight as f64 / total as f64
    };
    gauge!(DSQL_RESERVOIR_UTILIZATION_RATIO).set(ratio);
}

pub fn record_dsql_shard_operation(shard_id: u32, operation: &'static str) {
    counter!(DSQL_SHARD_OPERATION_TOTAL, "shard_id" => shard_id.to_string(), "operation" => operation)
        .increment(1);
}

pub fn record_dsql_shard_conflict(shard_id: u32) {
    counter!(DSQL_SHARD_CONFLICT_TOTAL, "shard_id" => shard_id.to_string()).increment(1);
}

pub fn record_dsql_shard_duration(shard_id: u32, duration: std::time::Duration) {
    histogram!(DSQL_SHARD_DURATION_SECONDS, "shard_id" => shard_id.to_string())
        .record(duration.as_secs_f64());
}

pub fn record_dsql_connection_error(error_kind: &'static str) {
    counter!(DSQL_CONNECTION_ERROR_TOTAL, "error_kind" => error_kind).increment(1);
}

pub fn record_dsql_error_code(sqlstate: &str) {
    counter!(DSQL_ERROR_CODE_TOTAL, "sqlstate" => sqlstate.to_owned()).increment(1);
}

pub fn record_dsql_connection_leak_detected(class: DbClassLabel, call_site: &'static str) {
    counter!(
        DSQL_CONNECTION_LEAK_DETECTED_TOTAL,
        "class" => class.as_str(),
        "call_site" => call_site,
    )
    .increment(1);
    gauge!(
        DSQL_CONNECTION_LEAK_SUSPECTS,
        "class" => class.as_str(),
        "call_site" => call_site,
    )
    .increment(1.0);
}

pub fn resolve_dsql_connection_leak_suspect(
    class: DbClassLabel,
    call_site: &'static str,
    overdue: std::time::Duration,
) {
    gauge!(
        DSQL_CONNECTION_LEAK_SUSPECTS,
        "class" => class.as_str(),
        "call_site" => call_site,
    )
    .decrement(1.0);
    histogram!(
        DSQL_CONNECTION_CHECKOUT_OVERDUE_SECONDS,
        "class" => class.as_str(),
        "call_site" => call_site,
    )
    .record(overdue.as_secs_f64());
}

pub fn record_migration_applied(status: OutcomeLabel) {
    counter!(MIGRATION_APPLIED_TOTAL, "status" => status.as_str()).increment(1);
}

pub fn record_migration_duration(status: OutcomeLabel, duration: std::time::Duration) {
    histogram!(MIGRATION_DURATION_SECONDS, "status" => status.as_str())
        .record(duration.as_secs_f64());
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::*;
    use metrics::{counter, with_local_recorder};
    use metrics_util::debugging::{DebugValue, DebuggingRecorder};
    use proptest::prelude::*;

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
    fn upgrade_gauges_report_snapshot_totals_and_completion() {
        let rows = crate::UpgradeRows::unprepared(time::OffsetDateTime::UNIX_EPOCH, vec![]);
        let mut view = crate::UpgradeView::new(&rows, 4);
        for finished in [false, true] {
            let recorder = DebuggingRecorder::new();
            view.moved = if finished { 4 } else { 2 };
            view.finished = finished;
            with_local_recorder(&recorder, || record_upgrade_view(&view));
            let snapshot = snapshot_map(&recorder);
            for (name, value) in [
                (UPGRADE_SHARDS, 4.0),
                (UPGRADE_MOVED, f64::from(view.moved)),
                (UPGRADE_FINISHED, if finished { 1.0 } else { 0.0 }),
            ] {
                assert!(METRIC_NAMES.contains(&(name, MetricType::Gauge)));
                assert_eq!(snapshot[name].1, DebugValue::Gauge(value.into()));
            }
        }
    }

    #[test]
    fn helpers_emit_expected_metrics_and_labels() {
        let recorder = DebuggingRecorder::new();

        with_local_recorder(&recorder, || {
            record_commit_transition_duration(
                Some("default".to_string()),
                "success",
                std::time::Duration::from_millis(18),
            );
            record_load_run_duration(std::time::Duration::from_millis(7));
            record_read_history_duration(std::time::Duration::from_millis(9));
            record_storage_operation("load_run", "success");
            record_dsql_pool_connections_total(2);
            record_dsql_pool_checkout_duration(
                DbClassLabel::Commit,
                std::time::Duration::from_millis(11),
            );
            record_dsql_pool_empty_reservoir();
            record_dsql_pool_connection_created();
            record_dsql_pool_connection_retired("expired");
            record_dsql_pool_connection_returned();
            record_dsql_pool_rate_limiter(4.0, 100.0);
            record_dsql_pool_class_admission(DbClassLabel::Commit, 5, 1, 0);
            increment_dsql_pool_waiting(DbClassLabel::Commit);
            decrement_dsql_pool_waiting(DbClassLabel::Commit);
            record_dsql_class_permit_wait_duration(
                DbClassLabel::Commit,
                std::time::Duration::from_millis(3),
            );
        });

        let snapshot = snapshot_map(&recorder);

        let (labels, value) = snapshot.get(COMMIT_TRANSITION_DURATION_SECONDS).unwrap();
        assert_eq!(labels.get("namespace"), Some(&"default".to_string()));
        assert_eq!(labels.get("outcome"), Some(&"success".to_string()));
        match value {
            DebugValue::Histogram(values) => {
                assert_eq!(values.len(), 1);
                assert_eq!(values[0].into_inner(), 0.018f64);
            }
            other => panic!("expected histogram, got {other:?}"),
        }

        match &snapshot.get(LOAD_RUN_DURATION_SECONDS).unwrap().1 {
            DebugValue::Histogram(values) => {
                assert_eq!(values.len(), 1);
                assert_eq!(values[0].into_inner(), 0.007f64);
            }
            other => panic!("expected histogram, got {other:?}"),
        }

        match &snapshot.get(READ_HISTORY_DURATION_SECONDS).unwrap().1 {
            DebugValue::Histogram(values) => {
                assert_eq!(values.len(), 1);
                assert_eq!(values[0].into_inner(), 0.009f64);
            }
            other => panic!("expected histogram, got {other:?}"),
        }

        let (labels, value) = snapshot.get(OPERATION_TOTAL).unwrap();
        assert_eq!(labels.get("operation"), Some(&"load_run".to_string()));
        assert_eq!(labels.get("outcome"), Some(&"success".to_string()));
        assert_eq!(value, &DebugValue::Counter(1));

        assert!(snapshot.contains_key(DSQL_POOL_CONNECTIONS_TOTAL));
        assert!(snapshot.contains_key(DSQL_POOL_CHECKOUT_DURATION_SECONDS));
        assert!(snapshot.contains_key(DSQL_POOL_EMPTY_RESERVOIR_TOTAL));
        assert!(snapshot.contains_key(DSQL_POOL_CONNECTIONS_CREATED_TOTAL));
        assert!(snapshot.contains_key(DSQL_POOL_CONNECTIONS_RETIRED_TOTAL));
        assert!(snapshot.contains_key(DSQL_POOL_CONNECTIONS_RETURNED_TOTAL));
        assert!(snapshot.contains_key(DSQL_POOL_RATE_LIMITER_TOKENS));
        assert!(snapshot.contains_key(DSQL_POOL_RATE_LIMITER_RATE));
        assert!(snapshot.contains_key(DSQL_POOL_CLASS_BUDGET_TOTAL));
        assert!(snapshot.contains_key(DSQL_POOL_CLASS_IN_USE));
        assert!(snapshot.contains_key(DSQL_POOL_CLASS_WAITERS));
        assert!(snapshot.contains_key(DSQL_POOL_WAITING));
        assert!(snapshot.contains_key(DSQL_CLASS_PERMIT_WAIT_DURATION_SECONDS));
    }

    #[test]
    fn dsql_deep_helpers_emit_expected_metrics_and_labels() {
        let recorder = DebuggingRecorder::new();

        with_local_recorder(&recorder, || {
            record_dsql_operation_duration(
                "load_run",
                "success",
                std::time::Duration::from_millis(12),
            );
            record_dsql_statement_duration(
                "commit_transition",
                "load_hot",
                std::time::Duration::from_millis(5),
            );
            record_dsql_occ_conflict(StorageOperationLabel::CommitTransition);
            record_dsql_retry(
                StorageOperationLabel::CommitTransitionForBundle,
                RetryOutcomeLabel::Success,
            );
            record_dsql_operation_total("load_run", "success");
            set_dsql_reservoir_ready_connections(4);
            set_dsql_reservoir_in_flight(3);
            set_dsql_reservoir_target_connections(50);
            record_dsql_reservoir_refill_error("factory");
            record_dsql_reservoir_refill_duration(
                OutcomeLabel::Failure,
                std::time::Duration::from_millis(44),
            );
            record_dsql_projection_read_duration(7, std::time::Duration::from_millis(21));
            record_dsql_projection_batch_size(7, 42);
            record_dsql_reservoir_connection_create_duration(std::time::Duration::from_millis(31));
            record_dsql_reservoir_connection_validate_duration(std::time::Duration::from_millis(4));
            record_dsql_reservoir_connection_age("expired", std::time::Duration::from_secs(120));
            set_dsql_rate_limiter_tokens_remaining(5.5);
            record_dsql_rate_limiter_throttled();
            record_dsql_rate_limiter_throttle_duration(std::time::Duration::from_millis(8));
            record_dsql_query_duration("load_run", "success", std::time::Duration::from_millis(10));
            record_dsql_rows_read("read_history", 9);
            record_dsql_rows_written("persist_to_backlog", 2);
            record_dsql_commit_retries(1);
            set_dsql_reservoir_utilization_ratio(2, 6);
            record_dsql_shard_operation(4, "load_run");
            record_dsql_shard_conflict(4);
            record_dsql_shard_duration(4, std::time::Duration::from_millis(16));
            record_dsql_connection_error("timeout");
            record_dsql_error_code("40001");
            set_dsql_reservoir_live_connections(5);
            set_dsql_pool_rate_limiter_fallback(true);
            record_dsql_connection_ledger(DsqlLedgerGauges {
                endpoint: "cluster.dsql.example.on.aws",
                limit: 10_000,
                limit_source: "account",
                ceiling: 9_000,
                fleet_held: 120,
                learned_rate: 90.0,
                learned_burst: 900,
                reachable: true,
            });
            record_dsql_node_connections(DsqlNodeGauges {
                endpoint: "cluster.dsql.example.on.aws",
                fair_share: 90,
                allocation: 90,
                held: 89,
                in_use: 12,
                limited_by: "none",
            });
            record_dsql_connection_admission("cluster.dsql.example.on.aws", "needed");
            record_dsql_connection_refusal("cluster.dsql.example.on.aws", "53400");
            record_dsql_connection_pause("cluster.dsql.example.on.aws");
            record_dsql_connection_probe("cluster.dsql.example.on.aws", "connected");
            record_dsql_connection_leak_detected(DbClassLabel::Commit, "commit_transition");
            resolve_dsql_connection_leak_suspect(
                DbClassLabel::Commit,
                "commit_transition",
                std::time::Duration::from_secs(70),
            );
            record_migration_applied(OutcomeLabel::Success);
            record_migration_duration(OutcomeLabel::Success, std::time::Duration::from_millis(14));
        });

        let snapshot = snapshot_map(&recorder);
        assert!(snapshot.contains_key(DSQL_OPERATION_DURATION_SECONDS));
        assert!(snapshot.contains_key(DSQL_STATEMENT_DURATION_SECONDS));
        assert!(snapshot.contains_key(DSQL_OCC_CONFLICT_TOTAL));
        assert!(snapshot.contains_key(DSQL_RETRY_TOTAL));
        assert!(snapshot.contains_key(DSQL_OPERATION_TOTAL));
        assert!(snapshot.contains_key(DSQL_RESERVOIR_READY_CONNECTIONS));
        assert!(snapshot.contains_key(DSQL_RESERVOIR_IN_FLIGHT));
        assert!(snapshot.contains_key(DSQL_RESERVOIR_TARGET_CONNECTIONS));
        assert!(snapshot.contains_key(DSQL_RESERVOIR_REFILL_ERRORS_TOTAL));
        assert!(snapshot.contains_key(DSQL_RESERVOIR_REFILL_DURATION_SECONDS));
        assert!(snapshot.contains_key(DSQL_PROJECTION_READ_DURATION_SECONDS));
        assert!(snapshot.contains_key(DSQL_PROJECTION_BATCH_SIZE));
        assert!(snapshot.contains_key(DSQL_RESERVOIR_CONNECTION_CREATE_DURATION_SECONDS));
        assert!(snapshot.contains_key(DSQL_RESERVOIR_CONNECTION_VALIDATE_DURATION_SECONDS));
        assert!(snapshot.contains_key(DSQL_RESERVOIR_CONNECTION_AGE_SECONDS));
        assert!(snapshot.contains_key(DSQL_RATE_LIMITER_TOKENS_REMAINING));
        assert!(snapshot.contains_key(DSQL_RATE_LIMITER_THROTTLED_TOTAL));
        assert!(snapshot.contains_key(DSQL_RATE_LIMITER_THROTTLE_DURATION_SECONDS));
        assert!(snapshot.contains_key(DSQL_QUERY_DURATION_SECONDS));
        assert!(snapshot.contains_key(DSQL_ROWS_READ));
        assert!(snapshot.contains_key(DSQL_ROWS_WRITTEN));
        assert!(snapshot.contains_key(DSQL_COMMIT_RETRIES));
        assert!(snapshot.contains_key(DSQL_RESERVOIR_UTILIZATION_RATIO));
        assert!(snapshot.contains_key(DSQL_SHARD_OPERATION_TOTAL));
        assert!(snapshot.contains_key(DSQL_SHARD_CONFLICT_TOTAL));
        assert!(snapshot.contains_key(DSQL_SHARD_DURATION_SECONDS));
        assert!(snapshot.contains_key(DSQL_CONNECTION_ERROR_TOTAL));
        assert!(snapshot.contains_key(DSQL_ERROR_CODE_TOTAL));
        assert!(snapshot.contains_key(DSQL_RESERVOIR_LIVE_CONNECTIONS));
        assert!(snapshot.contains_key(DSQL_POOL_RATE_LIMITER_FALLBACK));
        for name in [
            DSQL_CLUSTER_CONNECTION_LIMIT,
            DSQL_FLEET_CONNECTION_CEILING,
            DSQL_FLEET_CONNECTIONS_HELD,
            DSQL_CONNECTION_LEARNED_RATE,
            DSQL_CONNECTION_LEARNED_BURST,
            DSQL_CONNECTION_LEDGER_UNREACHABLE,
            DSQL_CONNECTION_ADMISSIONS_TOTAL,
            DSQL_CONNECTION_REFUSALS_TOTAL,
            DSQL_CONNECTION_PAUSES_TOTAL,
            DSQL_CONNECTION_PROBES_TOTAL,
            DSQL_CONNECTIONS_FAIR_SHARE,
            DSQL_CONNECTIONS_ALLOCATION,
            DSQL_CONNECTIONS_HELD,
            DSQL_CONNECTIONS_IN_USE,
        ] {
            assert!(snapshot.contains_key(name), "{name} recorded");
        }
        assert!(snapshot.contains_key(DSQL_CONNECTION_LEAK_DETECTED_TOTAL));
        assert!(snapshot.contains_key(DSQL_CONNECTION_LEAK_SUSPECTS));
        assert!(snapshot.contains_key(DSQL_CONNECTION_CHECKOUT_OVERDUE_SECONDS));
        assert!(snapshot.contains_key(MIGRATION_APPLIED_TOTAL));
        assert!(snapshot.contains_key(MIGRATION_DURATION_SECONDS));

        let (labels, value) = snapshot.get(DSQL_RETRY_TOTAL).unwrap();
        assert_eq!(
            labels.get("operation"),
            Some(&"commit_transition_for_bundle".to_string())
        );
        assert_eq!(labels.get("outcome"), Some(&"success".to_string()));
        assert_eq!(value, &DebugValue::Counter(1));

        let (labels, value) = snapshot.get(DSQL_OCC_CONFLICT_TOTAL).unwrap();
        assert_eq!(
            labels.get("operation"),
            Some(&"commit_transition".to_string())
        );
        assert_eq!(value, &DebugValue::Counter(1));

        let (_, value) = snapshot.get(DSQL_RESERVOIR_UTILIZATION_RATIO).unwrap();
        assert_eq!(value, &DebugValue::Gauge(0.25.into()));

        let (labels, value) = snapshot.get(MIGRATION_APPLIED_TOTAL).unwrap();
        assert_eq!(labels.get("status"), Some(&"success".to_string()));
        assert_eq!(value, &DebugValue::Counter(1));
    }

    #[test]
    fn dsql_occ_and_retry_helpers_use_bounded_operation_labels() {
        let recorder = DebuggingRecorder::new();

        with_local_recorder(&recorder, || {
            record_dsql_occ_conflict(StorageOperationLabel::CommitTransitionForBundle);
            record_dsql_retry(
                StorageOperationLabel::CommitTransitionForBundle,
                RetryOutcomeLabel::Exhausted,
            );
        });

        let snapshot = snapshot_map(&recorder);
        for metric in [DSQL_OCC_CONFLICT_TOTAL, DSQL_RETRY_TOTAL] {
            let (labels, _) = snapshot.get(metric).unwrap();
            assert_eq!(
                labels.get("operation"),
                Some(&"commit_transition_for_bundle".to_string())
            );
            assert!(!labels.contains_key("sql"));
            assert!(!labels.contains_key("error"));
            assert!(!labels.contains_key("workflow_id"));
            assert!(!labels.contains_key("run_id"));
        }

        let (labels, value) = snapshot.get(DSQL_RETRY_TOTAL).unwrap();
        assert_eq!(labels.get("outcome"), Some(&"exhausted".to_string()));
        assert_eq!(value, &DebugValue::Counter(1));
    }

    proptest! {
        #[test]
        fn counter_helpers_accumulate(count in 0u64..10_000) {
            let recorder = DebuggingRecorder::new();
            with_local_recorder(&recorder, || {
                counter!(DSQL_RETRY_TOTAL, "operation" => "commit_transition", "outcome" => "success").increment(count);
            });
            let snapshot = snapshot_map(&recorder);
            let (_, value) = snapshot.get(DSQL_RETRY_TOTAL).unwrap();
            prop_assert_eq!(value, &DebugValue::Counter(count));
        }

        #[test]
        fn histogram_helpers_record_each_observation(values in prop::collection::vec(0u64..10_000, 1..32)) {
            let recorder = DebuggingRecorder::new();
            with_local_recorder(&recorder, || {
                for value in &values {
                    record_dsql_rows_read("read_history", *value as usize);
                }
            });
            let snapshot = snapshot_map(&recorder);
            let (_, value) = snapshot.get(DSQL_ROWS_READ).unwrap();
            match value {
                DebugValue::Histogram(observations) => {
                    prop_assert_eq!(observations.len(), values.len());
                }
                _ => prop_assert!(false, "expected histogram"),
            }
        }

        #[test]
        fn read_history_event_histogram_records_each_observation(values in prop::collection::vec(0usize..10_000, 1..32)) {
            let recorder = DebuggingRecorder::new();
            with_local_recorder(&recorder, || {
                for value in &values {
                    record_read_history_events(*value);
                }
            });
            let snapshot = snapshot_map(&recorder);
            let (_, value) = snapshot.get(READ_HISTORY_EVENTS).unwrap();
            match value {
                DebugValue::Histogram(observations) => {
                    prop_assert_eq!(observations.len(), values.len());
                    for (observation, expected) in observations.iter().zip(values.iter()) {
                        prop_assert_eq!(observation.into_inner(), *expected as f64);
                    }
                }
                _ => prop_assert!(false, "expected histogram"),
            }
        }

        #[test]
        fn gauge_helpers_are_last_write_wins(values in prop::collection::vec(0usize..10_000, 1..32)) {
            let recorder = DebuggingRecorder::new();
            with_local_recorder(&recorder, || {
                for value in &values {
                    set_dsql_reservoir_in_flight(*value);
                }
            });
            let snapshot = snapshot_map(&recorder);
            let (_, value) = snapshot.get(DSQL_RESERVOIR_IN_FLIGHT).unwrap();
            prop_assert_eq!(value, &DebugValue::Gauge((*values.last().unwrap() as f64).into()));
        }

        #[test]
        fn dsql_commit_in_flight_gauge_balances_increments_and_decrements(
            increments in 1usize..128,
            decrements in 0usize..128,
        ) {
            let decrements = decrements.min(increments);
            let recorder = DebuggingRecorder::new();
            with_local_recorder(&recorder, || {
                for _ in 0..increments {
                    increment_dsql_commits_in_flight();
                }
                for _ in 0..decrements {
                    decrement_dsql_commits_in_flight();
                }
            });
            let snapshot = snapshot_map(&recorder);
            let (_, value) = snapshot.get(DSQL_COMMITS_IN_FLIGHT).unwrap();
            prop_assert_eq!(
                value,
                &DebugValue::Gauge(((increments - decrements) as f64).into()),
            );
        }

        #[test]
        fn utilization_ratio_matches_inputs(in_flight in 0usize..10_000, ready in 0usize..10_000) {
            let recorder = DebuggingRecorder::new();
            with_local_recorder(&recorder, || {
                set_dsql_reservoir_utilization_ratio(in_flight, ready);
            });
            let snapshot = snapshot_map(&recorder);
            let (_, value) = snapshot.get(DSQL_RESERVOIR_UTILIZATION_RATIO).unwrap();
            let total = in_flight + ready;
            let expected = if total == 0 {
                0.0
            } else {
                in_flight as f64 / total as f64
            };
            prop_assert_eq!(value, &DebugValue::Gauge(expected.into()));
        }
    }
}
