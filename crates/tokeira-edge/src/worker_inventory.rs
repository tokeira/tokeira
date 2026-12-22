//! Worker-inventory filtering and pagination at the compatibility edge.
//!
//! List and count share the same selection over a namespace snapshot. Only
//! list applies a cursor. A malformed query fails the read, but an evaluation
//! failure excludes just that worker.

mod query;

use query::Filter;
use serde::{Deserialize, Serialize};
use time::OffsetDateTime;
use tokeira_proto::{
    enums::WorkerStatus,
    public::temporal::api::worker::v1::{WorkerHeartbeat, WorkerListInfo},
};
use tonic::Status;

#[derive(Clone, Debug, PartialEq)]
enum Predicate {
    Failed,
    Compare {
        field: Field,
        op: CompareOp,
        value: Value,
    },
    StartsWith {
        field: Field,
        prefix: String,
        negated: bool,
    },
    Between {
        field: Field,
        low: OffsetDateTime,
        high: OffsetDateTime,
        negated: bool,
    },
    IsNull {
        field: Field,
        negated: bool,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum Field {
    Unknown(String),
    WorkerInstanceKey,
    WorkerIdentity,
    HostName,
    TaskQueue,
    DeploymentName,
    BuildId,
    SdkName,
    SdkVersion,
    StartTime,
    HeartbeatTime,
    WorkerStatus,
}

impl Field {
    fn parse(name: &str) -> Self {
        match name {
            "WorkerInstanceKey" => Self::WorkerInstanceKey,
            "WorkerIdentity" => Self::WorkerIdentity,
            "HostName" => Self::HostName,
            "TaskQueue" => Self::TaskQueue,
            "DeploymentName" => Self::DeploymentName,
            "BuildId" => Self::BuildId,
            "SdkName" => Self::SdkName,
            "SdkVersion" => Self::SdkVersion,
            "StartTime" => Self::StartTime,
            "HeartbeatTime" => Self::HeartbeatTime,
            // The SQL tokenizer lowercases unquoted keywords such as Status
            // (service/matching/workers/worker_query_engine.go:25-28,134-139 @ v1.32.0).
            "WorkerStatus" | "status" => Self::WorkerStatus,
            other => Self::Unknown(other.to_owned()),
        }
    }

    const fn is_time(&self) -> bool {
        matches!(self, Self::StartTime | Self::HeartbeatTime)
    }

    fn string_value(&self, heartbeat: &WorkerHeartbeat) -> Option<String> {
        Some(match self {
            Self::WorkerInstanceKey => heartbeat.worker_instance_key.clone(),
            Self::WorkerIdentity => heartbeat.worker_identity.clone(),
            Self::HostName => heartbeat
                .host_info
                .as_ref()
                .map(|host| host.host_name.clone())
                .unwrap_or_default(),
            Self::TaskQueue => heartbeat.task_queue.clone(),
            Self::DeploymentName => heartbeat
                .deployment_version
                .as_ref()
                .map(|version| version.deployment_name.clone())
                .unwrap_or_default(),
            Self::BuildId => heartbeat
                .deployment_version
                .as_ref()
                .map(|version| version.build_id.clone())
                .unwrap_or_default(),
            Self::SdkName => heartbeat.sdk_name.clone(),
            Self::SdkVersion => heartbeat.sdk_version.clone(),
            Self::WorkerStatus => worker_status_name(heartbeat.status),
            Self::StartTime | Self::HeartbeatTime | Self::Unknown(_) => return None,
        })
    }

    fn time_value(&self, heartbeat: &WorkerHeartbeat) -> Option<OffsetDateTime> {
        let timestamp = match self {
            Self::StartTime => heartbeat.start_time.as_ref(),
            Self::HeartbeatTime => heartbeat.heartbeat_time.as_ref(),
            _ => None,
        }?;
        OffsetDateTime::from_unix_timestamp_nanos(
            i128::from(timestamp.seconds) * 1_000_000_000 + i128::from(timestamp.nanos),
        )
        .ok()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum CompareOp {
    Eq,
    Ne,
    Gt,
    Ge,
    Lt,
    Le,
}

#[derive(Clone, Debug, PartialEq)]
enum Value {
    String(String),
    Time(OffsetDateTime),
}

impl Predicate {
    fn matches(&self, heartbeat: &WorkerHeartbeat) -> Option<bool> {
        Some(match self {
            Self::Failed => return None,
            Self::Compare { field, op, value } => match value {
                Value::String(expected) => {
                    let actual = field.string_value(heartbeat)?;
                    match op {
                        CompareOp::Eq => actual == *expected,
                        CompareOp::Ne => actual != *expected,
                        _ => return None,
                    }
                }
                Value::Time(expected) => {
                    // Direct comparisons use Timestamp.AsTime(), which treats
                    // absence as the epoch. Range and null tests check presence
                    // (service/matching/workers/worker_query_engine.go:325-342,367-375,411-428 @ v1.32.0).
                    let actual = field
                        .time_value(heartbeat)
                        .unwrap_or(OffsetDateTime::UNIX_EPOCH);
                    compare_time(actual, *expected, *op)
                }
            },
            Self::StartsWith {
                field,
                prefix,
                negated,
            } => field.string_value(heartbeat)?.starts_with(prefix) != *negated,
            Self::Between {
                field,
                low,
                high,
                negated,
            } => field
                .time_value(heartbeat)
                .is_some_and(|actual| (actual >= *low && actual <= *high) != *negated),
            Self::IsNull { field, negated } => {
                let is_null = if field.is_time() {
                    field.time_value(heartbeat).is_none()
                } else {
                    field.string_value(heartbeat)?.is_empty()
                };
                is_null != *negated
            }
        })
    }
}

/// Validate the query even for an empty namespace. Skip excluded workers
/// before inspecting their images, and apply paging only after selection
/// (service/matching/workers/registry_impl.go:145-167,413-444 @ v1.32.0).
pub(crate) fn select_workers(
    heartbeats: Vec<tokeira_types::WorkerHeartbeat>,
    query: &str,
    include_system: bool,
) -> Result<Vec<WorkerHeartbeat>, Status> {
    let filter = if query.is_empty() {
        None
    } else {
        Some(Filter::parse(query)?)
    };
    let mut selected = Vec::new();
    for observation in heartbeats {
        if observation.system_worker && !include_system {
            continue;
        }
        let heartbeat = crate::translate::worker_heartbeat::worker_heartbeat_to_proto(&observation)
            .map_err(|error| {
                Status::internal(format!("stored worker heartbeat is invalid: {error}"))
            })?;
        if filter
            .as_ref()
            .is_none_or(|filter| filter.matches(&heartbeat) == Some(true))
        {
            selected.push(heartbeat);
        }
    }
    Ok(selected)
}

#[derive(Debug, Deserialize, Serialize)]
struct PageToken {
    l: String,
}

/// Cursor-paginate workers by instance key.
pub(crate) fn paginate_workers(
    mut workers: Vec<WorkerHeartbeat>,
    page_size: i32,
    next_page_token: &[u8],
) -> Result<(Vec<WorkerHeartbeat>, Vec<u8>), Status> {
    if workers.is_empty() {
        return Ok((workers, Vec::new()));
    }
    if page_size == 0 && next_page_token.is_empty() {
        return Ok((workers, Vec::new()));
    }

    workers.sort_by(|left, right| left.worker_instance_key.cmp(&right.worker_instance_key));
    let cursor = if next_page_token.is_empty() {
        String::new()
    } else {
        serde_json::from_slice::<PageToken>(next_page_token)
            .map_err(|_| Status::invalid_argument("invalid next_page_token"))?
            .l
    };
    let start = workers.partition_point(|worker| worker.worker_instance_key <= cursor);
    if start >= workers.len() {
        return Ok((Vec::new(), Vec::new()));
    }
    let end = if page_size > 0 {
        start.saturating_add(page_size as usize).min(workers.len())
    } else {
        workers.len()
    };
    let page = workers[start..end].to_vec();
    let token = if end < workers.len() {
        serde_json::to_vec(&PageToken {
            l: page
                .last()
                .map(|worker| worker.worker_instance_key.clone())
                .unwrap_or_default(),
        })
        .map_err(|error| Status::internal(format!("failed to encode worker page token: {error}")))?
    } else {
        Vec::new()
    };
    Ok((page, token))
}

/// Project the limited list shape from a complete heartbeat.
pub(crate) fn worker_list_info(heartbeat: &WorkerHeartbeat) -> WorkerListInfo {
    let host = heartbeat.host_info.as_ref();
    WorkerListInfo {
        worker_instance_key: heartbeat.worker_instance_key.clone(),
        worker_identity: heartbeat.worker_identity.clone(),
        task_queue: heartbeat.task_queue.clone(),
        deployment_version: heartbeat.deployment_version.clone(),
        sdk_name: heartbeat.sdk_name.clone(),
        sdk_version: heartbeat.sdk_version.clone(),
        status: heartbeat.status,
        start_time: heartbeat.start_time,
        host_name: host
            .map(|value| value.host_name.clone())
            .unwrap_or_default(),
        worker_grouping_key: host
            .map(|value| value.worker_grouping_key.clone())
            .unwrap_or_default(),
        process_id: host
            .map(|value| value.process_id.clone())
            .unwrap_or_default(),
        plugins: heartbeat.plugins.clone(),
        drivers: heartbeat.drivers.clone(),
    }
}

fn compare_time(actual: OffsetDateTime, expected: OffsetDateTime, op: CompareOp) -> bool {
    match op {
        CompareOp::Eq => actual == expected,
        CompareOp::Ne => actual != expected,
        CompareOp::Gt => actual > expected,
        CompareOp::Ge => actual >= expected,
        CompareOp::Lt => actual < expected,
        CompareOp::Le => actual <= expected,
    }
}

fn worker_status_name(status: i32) -> String {
    // Queries see Go's short names (service/matching/workers/worker_query_engine.go:134-139
    // @ v1.32.0 and enums/v1/common.pb.go:635-646 @ API v1.63.5).
    match WorkerStatus::try_from(status) {
        Ok(WorkerStatus::Unspecified) => "Unspecified".to_owned(),
        Ok(WorkerStatus::Running) => "Running".to_owned(),
        Ok(WorkerStatus::ShuttingDown) => "ShuttingDown".to_owned(),
        Ok(WorkerStatus::Shutdown) => "Shutdown".to_owned(),
        Err(_) => status.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;
    use prost_types::Timestamp;
    use tokeira_proto::public::temporal::api::{
        deployment::v1::WorkerDeploymentVersion,
        worker::v1::{WorkerHostInfo, WorkerInfo},
    };

    fn filter_workers(
        workers: Vec<WorkerHeartbeat>,
        query: &str,
    ) -> Result<Vec<WorkerHeartbeat>, Status> {
        let heartbeats = workers
            .into_iter()
            .map(|worker| {
                crate::translate::worker_heartbeat::worker_heartbeat_from_proto(
                    tokeira_types::DEFAULT_NAMESPACE_ID,
                    worker,
                    OffsetDateTime::UNIX_EPOCH,
                    None,
                )
            })
            .collect();
        select_workers(heartbeats, query, false)
    }

    fn heartbeat(key: &str, queue: &str) -> WorkerHeartbeat {
        WorkerHeartbeat {
            worker_instance_key: key.to_owned(),
            worker_identity: format!("identity-{key}"),
            host_info: Some(WorkerHostInfo {
                host_name: format!("host-{key}"),
                worker_grouping_key: format!("group-{key}"),
                process_id: format!("process-{key}"),
                current_host_cpu_usage: 0.25,
                current_host_mem_usage: 0.5,
            }),
            task_queue: queue.to_owned(),
            deployment_version: Some(WorkerDeploymentVersion {
                deployment_name: "deployment".to_owned(),
                build_id: "build".to_owned(),
            }),
            sdk_name: "sdk".to_owned(),
            sdk_version: "1.0".to_owned(),
            status: 1,
            start_time: Some(Timestamp {
                seconds: 1_700_000_000,
                nanos: 0,
            }),
            heartbeat_time: Some(Timestamp {
                seconds: 1_700_000_100,
                nanos: 0,
            }),
            ..Default::default()
        }
    }

    #[test]
    fn worker_query_depth_counts_the_statement_and_column_qualifier() {
        let worker = heartbeat("a", "q");
        for (op, queue, expected) in [("AND", "q", true), ("OR", "other", false)] {
            let comparison = format!("TaskQueue='{queue}'");
            let term = format!("{comparison} {op} ");
            let accepted = term.repeat(994) + &comparison;
            let filter = Filter::parse(&accepted).unwrap();
            assert_eq!(filter.matches(&worker), Some(expected));
            for refused in [term + &accepted, format!("({accepted})")] {
                let error = Filter::parse(&refused).unwrap_err();
                assert_eq!(error.code(), tonic::Code::InvalidArgument);
                assert_eq!(error.message(), "malformed query: max ast depth reached");
            }
        }
        let two_branches = "TaskQueue='q' AND ".repeat(993) + "TaskQueue='q'";
        let balanced = format!("{two_branches} OR {two_branches}");
        assert_eq!(
            Filter::parse(&balanced).unwrap().matches(&worker),
            Some(true)
        );
    }

    #[test]
    fn very_long_worker_filter_is_refused_without_exhausting_the_stack() {
        let query = "TaskQueue='a' OR ".repeat(20_000) + "TaskQueue='b'";
        let error = select_workers(Vec::new(), &query, false).unwrap_err();
        assert_eq!(error.code(), tonic::Code::InvalidArgument);
        assert_eq!(error.message(), "malformed query: max ast depth reached");
    }

    #[test]
    fn worker_query_nesting_counts_parentheses_and_prefix_not() {
        let nested = |n| format!("{}TaskQueue='q'{}", "(".repeat(n), ")".repeat(n));
        let filter = Filter::parse(&nested(199)).unwrap();
        assert_eq!(filter.matches(&heartbeat("a", "q")), Some(true));
        for (query, suffix) in [
            (nested(200), "228"),
            (format!("{}X", "NOT ".repeat(200)), "827 near 'not'"),
            (format!("NOT {}", nested(199)), "231"),
            (format!("{}not X", "(".repeat(199)), "230 near 'not'"),
            (format!("{}X IN ('a')", "(".repeat(199)), "233"),
        ] {
            let error = Filter::parse(&query).unwrap_err();
            assert_eq!(error.code(), tonic::Code::InvalidArgument);
            assert_eq!(
                error.message(),
                format!("malformed query: max nesting level reached at position {suffix}")
            );
        }
    }

    #[test]
    fn worker_query_syntax_errors_name_the_position_and_token() {
        for (query, suffix) in [
            ("   ", "1"),
            ("TaskQueue =", "39"),
            ("TaskQueue IS wrong", "46 near 'wrong'"),
            ("TaskQueue='oops", "43 near 'oops'"),
            ("X BETWEEN 1 OR 2", "42 near 'or'"),
            ("a = )", "33"),
            ("(a", "30"),
            ("a b", "31 near 'b'"),
            ("X NOT foo", "37 near 'foo'"),
            ("TaskQueue='q' ORDER BY", "50"),
            ("TaskQueue='q' ORDER bad", "51 near 'bad'"),
            ("X IN ()", "35"),
            ("TaskQueue=1 AND", "43"),
        ] {
            let error = select_workers(Vec::new(), query, false).unwrap_err();
            assert_eq!(error.code(), tonic::Code::InvalidArgument);
            assert_eq!(
                error.message(),
                format!("malformed query: syntax error at position {suffix}"),
                "{query}"
            );
        }
    }

    #[test]
    fn worker_query_skips_line_comments() {
        let worker = heartbeat("a", "q");
        assert_eq!(
            Filter::parse("TaskQueue = 'q' -- note")
                .unwrap()
                .matches(&worker),
            Some(true)
        );
    }

    #[test]
    fn worker_query_skips_block_comments() {
        let worker = heartbeat("a", "q");
        for query in ["TaskQueue = 'q' /* c */", "TaskQueue/* OR */=/* AND */'q'"] {
            assert_eq!(Filter::parse(query).unwrap().matches(&worker), Some(true));
        }
    }

    fn assert_worker_short_circuit(operand: &str) {
        let workers = vec![heartbeat("a", "q"), heartbeat("b", "other")];
        let query = format!("TaskQueue = 'q' OR {operand}");
        assert_eq!(
            filter_workers(workers.clone(), &query).unwrap(),
            [workers[0].clone()]
        );
        let query = format!("(TaskQueue = 'q' AND ({operand})) OR TaskQueue = 'other'");
        let filter = Filter::parse(&query).unwrap();
        assert_eq!(filter.matches(&workers[0]), None);
        assert_eq!(filter.matches(&workers[1]), Some(true));
    }

    #[test]
    fn worker_query_short_circuits_function() {
        assert_worker_short_circuit("LENGTH(HostName) = 1");
    }

    #[test]
    fn worker_query_short_circuits_arithmetic() {
        assert_worker_short_circuit("HostName = 'a' + 'b'");
    }

    #[test]
    fn worker_query_short_circuits_between() {
        assert_worker_short_circuit("StartTime BETWEEN 0 + 1 AND 2");
    }

    #[test]
    fn worker_query_short_circuits_case() {
        assert_worker_short_circuit(
            "CASE WHEN HostName IS NULL OR TaskQueue = 'q' THEN 1 ELSE 0 END = 1",
        );
    }

    #[test]
    fn worker_query_compares_the_printed_sql_literal() {
        for (query, unescaped, printed) in [
            ("TaskQueue='it''s'", "it's", r"it\'s"),
            (r"TaskQueue='a\'b'", "a'b", r"a\'b"),
            (r"TaskQueue='a\' OR b'", "a' OR b", r"a\' OR b"),
            (r"TaskQueue='a\\b'", r"a\b", r"a\\b"),
            ("TaskQueue='a\nb'", "a\nb", r"a\nb"),
            (r#"TaskQueue="a""b""#, "a\"b", r#"a\"b"#),
        ] {
            let workers = vec![heartbeat("raw", unescaped), heartbeat("printed", printed)];
            assert_eq!(
                filter_workers(workers, query).unwrap(),
                [heartbeat("printed", printed)],
                "{query}"
            );
        }
        assert!(Filter::parse(r"TaskQueue='missing\'").is_err());
    }

    #[test]
    fn worker_query_whitespace_and_order_by_do_not_change_selection() {
        let workers = vec![heartbeat("b", "a b"), heartbeat("a", "a b")];
        let query = "TaskQueue\t=\n'a b'\nAND\tHostName IS\r\n NOT \tNULL \
            AND StartTime BETWEEN\t0\nAND 1800000000000000000 \
            ORDER\nBY\tWorkerInstanceKey ASC, InvalidField DESC";
        assert_eq!(filter_workers(workers.clone(), query).unwrap(), workers);
        for invalid in [
            " \t\n",
            "TaskQueue='a b' ORDER BY",
            "TaskQueue='a b' ORDER BY HostName,",
        ] {
            let error = Filter::parse(invalid).unwrap_err();
            assert_eq!(error.code(), tonic::Code::InvalidArgument);
            assert!(error.message().starts_with("malformed query: "));
        }
        let limit = Filter::parse("TaskQueue='q' ORDER BY HostName LIMIT\t1").unwrap_err();
        assert_eq!(
            limit.message(),
            "operation is not supported: 'limit' clause"
        );
    }

    #[test]
    fn and_binds_more_tightly_than_or_in_worker_queries() {
        let workers = vec![heartbeat("a", "q1"), heartbeat("b", "q2")];
        let query = "TaskQueue='q1' OR TaskQueue='q2' AND WorkerInstanceKey='missing'";
        assert_eq!(
            filter_workers(workers, query).unwrap(),
            [heartbeat("a", "q1")]
        );
    }

    #[test]
    fn compound_query_matches_all_supported_value_kinds() {
        let workers = vec![
            heartbeat("worker-a", "queue-a"),
            heartbeat("worker-b", "queue-b"),
        ];
        let result = filter_workers(
            workers,
            "(WorkerInstanceKey STARTS_WITH 'worker-' AND TaskQueue = 'queue-a') OR WorkerStatus = 'Shutdown'",
        )
        .unwrap();
        assert_eq!(result.len(), 1);
        assert_eq!(result[0].worker_instance_key, "worker-a");
    }

    #[test]
    fn time_range_and_null_queries_follow_worker_fields() {
        let mut missing = heartbeat("missing", "queue");
        missing.heartbeat_time = None;
        let workers = vec![heartbeat("present", "queue"), missing];
        let ranged = filter_workers(
            workers.clone(),
            "HeartbeatTime BETWEEN '2023-11-14T22:15:00Z' AND '2023-11-14T22:16:00Z'",
        )
        .unwrap();
        assert_eq!(ranged.len(), 1);
        assert_eq!(ranged[0].worker_instance_key, "present");
        let null = filter_workers(workers, "HeartbeatTime IS NULL").unwrap();
        assert_eq!(null.len(), 1);
        assert_eq!(null[0].worker_instance_key, "missing");
    }

    #[test]
    fn evaluation_errors_stop_only_the_worker_that_reaches_them() {
        for condition in [
            "Unknown IS NULL",
            "Unknown",
            "NOT (TaskQueue='q1')",
            "TaskQueue IS TRUE",
            "TaskQueue <=> 'q2'",
            "TaskQueue LIKE 'q%'",
            "TaskQueue NOT REGEXP 'q'",
            "TaskQueue IN ('q1', 'q2')",
            "Unknown IS NOT NULL",
            "Unknown != 'x'",
            "Unknown NOT STARTS_WITH 'x'",
            "Unknown NOT BETWEEN 1 AND 2",
            "TaskQueue > 'x'",
            "TaskQueue = 1",
            "TaskQueue != ''",
            "TaskQueue BETWEEN 'a' AND 'z'",
            "StartTime NOT STARTS_WITH 'x'",
            "HeartbeatTime = 'not a timestamp'",
        ] {
            let workers = vec![heartbeat("a", "q1"), heartbeat("b", "q2")];
            let query = format!("TaskQueue='q1' OR {condition} OR TaskQueue='q2'");
            assert_eq!(
                filter_workers(workers, &query).unwrap(),
                [heartbeat("a", "q1")],
                "{query}"
            );
        }
    }

    #[test]
    fn worker_fields_keep_their_public_values() {
        let worker = heartbeat("a", "q");
        for (query, expected) in [
            ("WorkerStatus='WORKER_STATUS_RUNNING'", false),
            ("TaskQueue <> 'other'", true),
            ("StartTime <> 1700000000000000000", false),
            ("StartTime = 1700000000000000000", true),
        ] {
            assert_eq!(
                Filter::parse(query).unwrap().matches(&worker),
                Some(expected)
            );
        }
        let query = "WorkerInstanceKey='a' AND WorkerIdentity='identity-a' AND HostName='host-a' \
            AND TaskQueue='q' AND DeploymentName='deployment' AND BuildId='build' \
            AND SdkName='sdk' AND SdkVersion='1.0' AND StartTime=1700000000000000000 \
            AND HeartbeatTime > '2023-11-14T22:13:20Z' AND WorkerStatus='Running' \
            AND status='Running' AND STATUS='Running'";
        assert_eq!(
            filter_workers(vec![heartbeat("a", "q")], query)
                .unwrap()
                .len(),
            1
        );
    }

    #[test]
    fn deleted_cursor_resumes_at_first_greater_key() {
        let token = serde_json::to_vec(&PageToken {
            l: "worker-b".to_owned(),
        })
        .unwrap();
        let workers = vec![heartbeat("worker-a", "q"), heartbeat("worker-c", "q")];
        let (page, next) = paginate_workers(workers, 2, &token).unwrap();
        assert_eq!(page.len(), 1);
        assert_eq!(page[0].worker_instance_key, "worker-c");
        assert!(next.is_empty());
    }

    #[test]
    fn list_projection_copies_v131_summary_fields() {
        let source = heartbeat("worker", "queue");
        let summary = worker_list_info(&source);
        assert_eq!(summary.worker_instance_key, source.worker_instance_key);
        assert_eq!(
            summary.host_name,
            source.host_info.as_ref().unwrap().host_name
        );
        assert_eq!(
            WorkerInfo {
                worker_heartbeat: Some(source.clone()),
            }
            .worker_heartbeat,
            Some(source)
        );
    }

    #[derive(Debug, Clone, Copy)]
    enum Outcome {
        True,
        False,
        Failed,
    }

    fn query_and_outcomes() -> impl Strategy<Value = (String, [Outcome; 2])> {
        prop_oneof![
            Just(("TaskQueue='q1'".to_owned(), [Outcome::True, Outcome::False])),
            Just((
                "WorkerInstanceKey='b'".to_owned(),
                [Outcome::False, Outcome::True]
            )),
            "Missing[a-z]{1,8}".prop_map(|name| (format!("{name}='foo'"), [Outcome::Failed; 2])),
        ]
        .prop_recursive(4, 32, 2, |inner| {
            (inner.clone(), any::<bool>(), inner).prop_map(|((left, lhs), and, (right, rhs))| {
                let op = if and { "AND" } else { "OR" };
                let outcomes = std::array::from_fn(|i| match (lhs[i], and) {
                    (Outcome::Failed, _) => Outcome::Failed,
                    (Outcome::False, true) => Outcome::False,
                    (Outcome::True, false) => Outcome::True,
                    _ => rhs[i],
                });
                (format!("({left} {op} {right})"), outcomes)
            })
        })
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(128))]

        // Feature: v132-batch-operations-and-workers, Property 7: unknown fields end a worker's evaluation, never the call
        // Only a true result selects the worker, even inside nested expressions.
        #[test]
        fn property_unknown_fields_end_only_the_workers_evaluation(
            (query, outcomes) in query_and_outcomes(),
        ) {
            let workers = vec![heartbeat("a", "q1"), heartbeat("b", "q2")];
            let actual = filter_workers(workers.clone(), &query).unwrap();
            let expected: Vec<_> = workers.into_iter().zip(outcomes)
                .filter_map(|(worker, outcome)| matches!(outcome, Outcome::True).then_some(worker))
                .collect();
            prop_assert_eq!(actual, expected);
        }
    }

    proptest! {
        #[test]
        fn pagination_is_ordered_and_duplicate_free(count in 1usize..80, page_size in 1i32..12) {
            // Feature: worker-heartbeat-observability, Property 11: cursor pagination.
            let all: Vec<_> = (0..count)
                .rev()
                .map(|index| heartbeat(&format!("worker-{index:03}"), "queue"))
                .collect();
            let mut token = Vec::new();
            let mut observed = Vec::new();
            loop {
                let (page, next) = paginate_workers(all.clone(), page_size, &token).unwrap();
                observed.extend(page.into_iter().map(|worker| worker.worker_instance_key));
                if next.is_empty() {
                    break;
                }
                token = next;
            }
            let expected: Vec<_> = (0..count).map(|index| format!("worker-{index:03}")).collect();
            prop_assert_eq!(observed, expected);
        }

        #[test]
        fn string_equality_filter_agrees_with_reference(
            actual in "[a-z]{1,12}",
            expected in "[a-z]{1,12}",
        ) {
            // Feature: worker-heartbeat-observability, Property 12: query agreement.
            let workers = vec![heartbeat("worker", &actual)];
            let query = format!("TaskQueue = '{expected}'");
            let matches = filter_workers(workers, &query).unwrap();
            prop_assert_eq!(!matches.is_empty(), actual == expected);
        }
    }
}
