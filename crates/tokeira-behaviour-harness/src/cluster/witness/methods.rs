//! Repository methods, rather than the presence of versions, identify snapshots.
//! Retained outbound sources may survive logical deletion; projection pages
//! contain immutable older images and visibility may lag authority. History and
//! audit reads contain old events but their receipts describe the current run.

use tokeira_runtime::test_hooks::StoreCall;

/// Unknown methods fail closed instead of silently acquiring snapshot semantics.
pub(super) fn historical(call: &StoreCall) -> Option<bool> {
    match (call.repository.as_str(), call.method.as_str()) {
        ("ProjectionLog", "read_page") => Some(true),
        ("RunRepository", "load_outbound_source") => Some(true),
        ("ChasmNodeRepository", "backfill_marker_set") => Some(false),
        ("ChasmNodeRepository", "current_run") => Some(false),
        ("ChasmNodeRepository", "distinct_archetypes") => Some(false),
        ("ChasmNodeRepository", "load_execution") => Some(false),
        ("ChasmNodeRepository", "load_subtree") => Some(false),
        ("ChasmNodeRepository", "scan_current_executions") => Some(false),
        ("ChasmNodeRepository", "scan_executions") => Some(false),
        ("LeaseRepository", "bundle_lease_duration") => Some(false),
        ("LeaseRepository", "list_bundle_leases") => Some(false),
        ("RunRepository", "backlog_stats_by_priority") => Some(false),
        ("RunRepository", "commit_concurrency_ceiling") => Some(false),
        // A reservation can change the returned key, but the receipt observes
        // the published run's live version under the same store lock.
        ("RunRepository", "lookup_run") => Some(false),
        ("RunRepository", "find_latest_run") => Some(false),
        ("RunRepository", "find_run_preparation") => Some(false),
        ("RunRepository", "get_workflow_rule") => Some(false),
        ("RunRepository", "has_deployment_task_queue_pressure") => Some(false),
        ("RunRepository", "has_open_pinned_workflows") => Some(false),
        ("RunRepository", "list_activity_dispatch_home_page") => Some(false),
        ("RunRepository", "list_activity_dispatch_page") => Some(false),
        ("RunRepository", "list_all_dispatchable_activity_tasks") => Some(false),
        ("RunRepository", "list_dispatchable_workflow_tasks") => Some(false),
        ("RunRepository", "list_due_dispatchable_activity_tasks") => Some(false),
        ("RunRepository", "list_due_dispatchable_activity_tasks_for_shard") => Some(false),
        ("RunRepository", "list_due_timers") => Some(false),
        ("RunRepository", "list_due_timers_for_shard") => Some(false),
        ("RunRepository", "list_recovery_candidates_for_shard") => Some(false),
        ("RunRepository", "list_run_bulk_writes") => Some(false),
        ("RunRepository", "list_runs_for_namespace") => Some(false),
        ("RunRepository", "list_sticky_workflow_dispatch") => Some(false),
        ("RunRepository", "list_versioned_backlog_queue_keys") => Some(false),
        ("RunRepository", "list_workflow_dispatch_for_home") => Some(false),
        ("RunRepository", "list_workflow_dispatch_page") => Some(false),
        ("RunRepository", "list_workflow_rules") => Some(false),
        ("RunRepository", "load_intent") => Some(false),
        ("RunRepository", "load_run") => Some(false),
        ("RunRepository", "load_run_with_stats") => Some(false),
        ("RunRepository", "lookup_request_dedupe") => Some(false),
        ("RunRepository", "outbound_ready") => Some(false),
        ("RunRepository", "outbound_upgrade_status") => Some(false),
        ("RunRepository", "placement_ready") => Some(false),
        ("RunRepository", "read_attributed_history") => Some(false),
        ("RunRepository", "read_attributed_history_to_end") => Some(false),
        ("RunRepository", "read_history") => Some(false),
        ("RunRepository", "read_history_event") => Some(false),
        ("RunRepository", "read_history_batch") => Some(false),
        ("RunRepository", "history_event_sequence") => Some(false),
        ("RunRepository", "read_history_to_end") => Some(false),
        ("RunRepository", "read_intent_page") => Some(false),
        ("RunRepository", "read_operation_page") => Some(false),
        ("RunRepository", "read_outbound_upgrade_run") => Some(false),
        ("RunRepository", "read_published_preparations") => Some(false),
        ("RunRepository", "read_transition_audit") => Some(false),
        ("RunRepository", "recovery_is_empty") => Some(false),
        ("RunRepository", "resolve_execution") => Some(false),
        ("RunRepository", "validate_activity_start_observation") => Some(false),
        ("TaskQueueConfigRepository", "list_all_task_queue_configs") => Some(false),
        ("TaskQueueConfigRepository", "load_task_queue_config") => Some(false),
        ("WorkerComputeRepository", "list_controllers") => Some(false),
        ("WorkerComputeRepository", "list_health") => Some(false),
        ("WorkerComputeRepository", "list_queue_samples") => Some(false),
        ("WorkerDeploymentRepository", "count_deployments") => Some(false),
        ("WorkerDeploymentRepository", "list_all_for_namespace") => Some(false),
        ("WorkerDeploymentRepository", "list_deployments") => Some(false),
        ("WorkerDeploymentRepository", "load_deployment") => Some(false),
        ("WorkerTaskProvenanceStore", "get") => Some(false),
        ("BatchOperationRepository", "load_batch_operation") => Some(false),
        ("BatchOperationRepository", "load_batch_request") => Some(false),
        ("BatchOperationRepository", "load_batch_stop") => Some(false),
        ("BatchOperationRepository", "list_batch_operations") => Some(false),
        ("BatchOperationRepository", "scan_batch_operations") => Some(false),
        ("BatchOperationRepository", "scan_unheld_batch_operations") => Some(false),
        ("ScheduleRepository", "load_schedule") => Some(false),
        ("ScheduleRepository", "due_schedules") => Some(false),
        ("ScheduleRepository", "list_schedules") => Some(false),
        ("ScheduleRepository", "load_listed_schedules") => Some(false),
        ("NexusEndpointStore", "get") => Some(false),
        ("NexusEndpointStore", "list") => Some(false),
        ("NexusEndpointStore", "find_by_name") => Some(false),
        ("NexusEndpointStore", "resolve_by_name") => Some(false),
        ("NamespaceRepository", "load_namespace") => Some(false),
        ("NamespaceRepository", "load_namespace_by_id") => Some(false),
        ("NamespaceRepository", "list_namespaces") => Some(false),
        ("OperatorApi", "cluster_info") => Some(false),
        ("OperatorApi", "list_search_attributes") => Some(false),
        ("VisibilityStore", "list_executions") => Some(true),
        ("VisibilityStore", "list_component_executions") => Some(true),
        ("VisibilityStore", "count_executions") => Some(true),
        ("VisibilityStore", "count_from_rollup") => Some(true),
        ("VisibilityStore", "resolve_attr") => Some(false),
        ("VisibilityStore", "get_row") => Some(true),
        _ => None,
    }
}

/// These methods owe a run receipt when they acknowledge a nonempty declaration.
pub(super) fn transition(call: &StoreCall) -> bool {
    call.repository == "RunRepository"
        && matches!(
            call.method.as_str(),
            "commit_transition"
                | "commit_transition_for_bundle"
                | "commit_transition_pair"
                | "commit_outbound_transition"
                | "commit_outbound_transition_pair"
                | "commit_successor_fallback"
                | "publish_prepared_run"
                | "delete_run_for_bundle"
                | "materialize_reset_successor"
                | "commit_outbound_upgrade_page"
        )
}

/// Logical deletion removes current authority while preserving its sequence fence.
pub(super) fn removal(call: &StoreCall) -> bool {
    call.repository == "RunRepository" && call.method == "delete_run_for_bundle"
}
