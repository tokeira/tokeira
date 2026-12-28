//! Direct service tests for explicit progress, stack isolation and teardown.

mod child_ids;
mod run_ids;
mod workflow_retry;

use super::*;
use prost::Message;
use std::{
    sync::atomic::{AtomicU64, Ordering},
    time::Duration,
};
use tokeira_config::ConfigStorageKind;
use tokeira_edge::{ClusterInfo, OperatorApi as _, grpc::translate::cluster_info_to_proto};
use tokeira_proto::{
    common,
    enums::{CommandType, EventType, IndexedValueType},
    history::history_event::Attributes as EventAttributes,
    operatorservice::{self as operator, operator_service_server::OperatorService as _},
    public::temporal::api::command::v1 as command,
    taskqueue,
    workflowservice::{self as api, workflow_service_server::WorkflowService as _},
};
use tokeira_runtime::{task_queue_config::TaskQueueConfigStore, test_clock::TestClock};
use tokeira_types::{RandomIdentities, SeededIdentities};
use tonic::Request;

mod attributes;
#[cfg(feature = "dsql-integration")]
mod dsql;

#[tokio::test]
async fn list_clusters_uses_the_running_engines_configuration() {
    let mut config = crate::TokeiraConfig::default();
    config.infrastructure.cluster_name = "north".into();
    config.infrastructure.placement.shard_count = 8;
    config.infrastructure.placement.bundle_count = 8;
    let engine = crate::Engine::start_with_config(config).await.unwrap();
    let list = |token| crate::InProcessGrpcRequest {
        service: "temporal.api.operatorservice.v1.OperatorService".into(),
        rpc: "ListClusters".into(),
        headers: Default::default(),
        proto: operator::ListClustersRequest {
            page_size: 1,
            next_page_token: token,
        }
        .encode_to_vec()
        .into(),
    };
    let first = engine.endpoint().call(list(Vec::new())).await.unwrap();
    let page = operator::ListClustersResponse::decode(first.proto.as_slice()).unwrap();
    assert_eq!(
        page.clusters,
        [operator::ClusterMetadata {
            cluster_name: "north".into(),
            cluster_id: "north".into(),
            address: String::new(),
            http_address: String::new(),
            history_shard_count: 8,
            initial_failover_version: 1,
            is_replication_enabled: false,
            is_connection_enabled: true,
        }]
    );
    assert!(!page.next_page_token.is_empty());
    let info = engine
        .endpoint()
        .call(crate::InProcessGrpcRequest {
            service: "temporal.api.workflowservice.v1.WorkflowService".into(),
            rpc: "GetClusterInfo".into(),
            headers: Default::default(),
            proto: api::GetClusterInfoRequest::default().encode_to_vec().into(),
        })
        .await
        .unwrap();
    assert_eq!(
        api::GetClusterInfoResponse::decode(info.proto.as_slice()).unwrap(),
        cluster_info_to_proto(ClusterInfo {
            cluster_name: "north".into(),
            address: String::new(),
            version: tokeira_build_info::SERVER_VERSION.into(),
            shard_count: 8,
            store: "in-memory".into(),
        })
    );
    let last = engine
        .endpoint()
        .call(list(page.next_page_token))
        .await
        .unwrap();
    assert_eq!(
        operator::ListClustersResponse::decode(last.proto.as_slice()).unwrap(),
        Default::default()
    );
    engine.shutdown().await.unwrap();
}

#[tokio::test]
async fn cluster_information_follows_the_configuration() {
    for (storage, store) in [
        (ConfigStorageKind::InMemory, "in-memory"),
        (ConfigStorageKind::Dsql, "dsql"),
    ] {
        let mut config = crate::TokeiraConfig::default();
        config.infrastructure.storage = storage;
        config.infrastructure.cluster_name = "north".into();
        config.infrastructure.placement.shard_count = 8;
        let catalog = crate::operator_catalog(&config, "127.0.0.1:7233".parse().unwrap()).unwrap();
        assert_eq!(
            catalog.cluster_info().await.unwrap(),
            ClusterInfo {
                cluster_name: "north".into(),
                address: "127.0.0.1:7233".into(),
                version: tokeira_build_info::SERVER_VERSION.into(),
                shard_count: 8,
                store: store.into(),
            }
        );
    }
}

#[test]
fn cluster_address_requires_a_concrete_frontend() {
    for (addr, expected) in [
        ("0.0.0.0:7233", ""),
        ("[::]:7233", ""),
        ("127.0.0.1:0", ""),
        ("127.0.0.1:7233", "127.0.0.1:7233"),
    ] {
        assert_eq!(crate::frontend_address(addr.parse().unwrap()), expected);
    }
}

#[tokio::test(start_paused = true)]
async fn remove_search_attributes_controls_queries_and_returned_values() {
    let mut stack = stack(9).await;
    let add = |name: &str, kind: IndexedValueType| {
        stack
            .operator
            .add_search_attributes(Request::new(operator::AddSearchAttributesRequest {
                namespace: "default".into(),
                search_attributes: [(name.to_owned(), kind as i32)].into_iter().collect(),
            }))
    };
    let remove = || {
        stack.operator.remove_search_attributes(Request::new(
            operator::RemoveSearchAttributesRequest {
                namespace: "default".into(),
                search_attributes: vec!["Paid".into()],
            },
        ))
    };
    let list = || {
        stack
            .operator
            .list_search_attributes(Request::new(operator::ListSearchAttributesRequest {
                namespace: "default".into(),
            }))
    };
    let query = |q: &str| {
        stack
            .workflow
            .list_workflow_executions(Request::new(api::ListWorkflowExecutionsRequest {
                namespace: "default".into(),
                query: q.to_owned(),
                page_size: 10,
                ..Default::default()
            }))
    };
    let describe = || {
        stack.workflow.describe_workflow_execution(Request::new(
            api::DescribeWorkflowExecutionRequest {
                namespace: "default".into(),
                execution: Some(common::WorkflowExecution {
                    workflow_id: "sale".into(),
                    run_id: String::new(),
                }),
            },
        ))
    };
    let fields = |info: tokeira_proto::workflow::WorkflowExecutionInfo| {
        info.search_attributes.unwrap_or_default().indexed_fields
    };
    add("Paid", IndexedValueType::Bool).await.unwrap();
    stack
        .workflow
        .start_workflow_execution(Request::new(api::StartWorkflowExecutionRequest {
            namespace: "default".into(),
            workflow_id: "sale".into(),
            request_id: "sale-1".into(),
            workflow_type: Some(common::WorkflowType {
                name: "sale".into(),
            }),
            task_queue: Some(taskqueue::TaskQueue {
                name: "sales".into(),
                ..Default::default()
            }),
            search_attributes: Some(common::SearchAttributes {
                indexed_fields: [(
                    "Paid".into(),
                    common::Payload {
                        metadata: [("encoding".into(), b"json/plain".to_vec())]
                            .into_iter()
                            .collect(),
                        data: b"true".to_vec(),
                        ..Default::default()
                    },
                )]
                .into_iter()
                .collect(),
            }),
            ..Default::default()
        }))
        .await
        .unwrap();
    stack.passes.projection.run_once().await;
    for _ in 0..2 {
        assert_eq!(
            list().await.unwrap().into_inner().custom_attributes["Paid"],
            IndexedValueType::Bool as i32
        );
        let row = query("Paid = true")
            .await
            .unwrap()
            .into_inner()
            .executions
            .remove(0);
        assert_eq!(fields(row)["Paid"].data, b"true");
        assert_eq!(
            fields(
                describe()
                    .await
                    .unwrap()
                    .into_inner()
                    .workflow_execution_info
                    .unwrap()
            )["Paid"]
                .data,
            b"true"
        );
        remove().await.unwrap();
        remove().await.unwrap();
        assert!(
            !list()
                .await
                .unwrap()
                .into_inner()
                .custom_attributes
                .contains_key("Paid")
        );
        let err = query("Paid = true").await.unwrap_err();
        assert_eq!(err.code(), tonic::Code::InvalidArgument);
        assert_eq!(
            err.message(),
            "invalid query: invalid search attribute: Paid"
        );
        assert!(fields(query("").await.unwrap().into_inner().executions.remove(0)).is_empty());
        assert!(
            fields(
                describe()
                    .await
                    .unwrap()
                    .into_inner()
                    .workflow_execution_info
                    .unwrap()
            )
            .is_empty()
        );
        add("Paid", IndexedValueType::Bool).await.unwrap();
    }
    remove().await.unwrap();
    add("Archived", IndexedValueType::Bool).await.unwrap();
    assert!(
        query("Archived = true")
            .await
            .unwrap()
            .into_inner()
            .executions
            .is_empty()
    );
    add("Paid", IndexedValueType::Keyword).await.unwrap();
    assert!(
        query("Paid IS NOT NULL")
            .await
            .unwrap()
            .into_inner()
            .executions
            .is_empty()
    );
    assert!(
        fields(
            query("Paid IS NULL")
                .await
                .unwrap()
                .into_inner()
                .executions
                .remove(0)
        )
        .is_empty()
    );
    let described = fields(
        describe()
            .await
            .unwrap()
            .into_inner()
            .workflow_execution_info
            .unwrap(),
    );
    assert_eq!(described["Paid"].data, b"true");
    assert_eq!(described["Paid"].metadata["type"], b"Keyword");
    assert!(!described.contains_key("Archived"));
    stack.tasks.cancel_and_join().await;
}

#[tokio::test(start_paused = true)]
async fn child_and_delayed_successor_keep_registered_types() {
    let stack = stack(12).await;
    stack
        .operator
        .add_search_attributes(Request::new(operator::AddSearchAttributesRequest {
            namespace: "default".into(),
            search_attributes: [
                ("Amount".into(), IndexedValueType::Double as i32),
                ("Note".into(), IndexedValueType::Text as i32),
            ]
            .into(),
        }))
        .await
        .unwrap();
    let payload = |json: &str| common::Payload {
        metadata: [("encoding".into(), b"json/plain".to_vec())].into(),
        data: json.as_bytes().to_vec(),
        ..Default::default()
    };
    let values = common::SearchAttributes {
        indexed_fields: [
            ("Amount".into(), payload("3")),
            ("Note".into(), payload(r#""order""#)),
        ]
        .into(),
    };
    let run_id = start(&stack, "parent", 1000).await;
    let task = poll(&stack, "parent").await;
    complete(
        &stack,
        task,
        vec![
            command::Command {
                command_type: CommandType::StartChildWorkflowExecution as i32,
                attributes: Some(
                    command::command::Attributes::StartChildWorkflowExecutionCommandAttributes(
                        command::StartChildWorkflowExecutionCommandAttributes {
                            workflow_id: "child".into(),
                            workflow_type: Some(common::WorkflowType {
                                name: "child".into(),
                            }),
                            search_attributes: Some(values.clone()),
                            ..Default::default()
                        },
                    ),
                ),
                ..Default::default()
            },
            command::Command {
                command_type: CommandType::ContinueAsNewWorkflowExecution as i32,
                attributes: Some(
                    command::command::Attributes::ContinueAsNewWorkflowExecutionCommandAttributes(
                        command::ContinueAsNewWorkflowExecutionCommandAttributes {
                            backoff_start_interval: Some(prost_types::Duration {
                                seconds: 5,
                                nanos: 0,
                            }),
                            search_attributes: Some(values),
                            ..Default::default()
                        },
                    ),
                ),
                ..Default::default()
            },
        ],
    )
    .await;
    let events = stack
        .workflow
        .get_workflow_execution_history(Request::new(api::GetWorkflowExecutionHistoryRequest {
            namespace: "default".into(),
            execution: Some(common::WorkflowExecution {
                workflow_id: "parent".into(),
                run_id,
            }),
            ..Default::default()
        }))
        .await
        .unwrap()
        .into_inner()
        .history
        .unwrap()
        .events;
    let fields: Vec<_> = events
        .into_iter()
        .filter_map(|event| match event.attributes? {
            EventAttributes::StartChildWorkflowExecutionInitiatedEventAttributes(attrs) => {
                attrs.search_attributes
            }
            EventAttributes::WorkflowExecutionContinuedAsNewEventAttributes(attrs) => {
                attrs.search_attributes
            }
            _ => None,
        })
        .collect();
    assert_eq!(fields.len(), 2);
    for attrs in fields {
        assert_eq!(attrs.indexed_fields["Amount"].metadata["type"], b"Double");
        assert_eq!(attrs.indexed_fields["Note"].metadata["type"], b"Text");
    }
    stack.tasks.cancel_and_join().await;
}

#[tokio::test(start_paused = true)]
async fn untyped_text_upsert_is_queryable_and_returned() {
    check_untyped_upsert(&mut stack(10).await, IndexedValueType::Text).await;
}

#[tokio::test(start_paused = true)]
async fn untyped_datetime_upsert_is_queryable_and_returned() {
    check_untyped_upsert(&mut stack(11).await, IndexedValueType::Datetime).await;
}

async fn check_untyped_upsert(stack: &mut ManualStack, kind: IndexedValueType) {
    let (name, type_name, value, query) = match kind {
        IndexedValueType::Text => (
            "CustomTextField",
            "Text",
            r#""another string""#,
            "CustomTextField = 'another'",
        ),
        IndexedValueType::Datetime => (
            "CustomDatetimeField",
            "Datetime",
            r#""2024-03-01T12:34:56Z""#,
            "CustomDatetimeField = '2024-03-01T12:34:56Z'",
        ),
        _ => unreachable!(),
    };
    stack
        .operator
        .add_search_attributes(Request::new(operator::AddSearchAttributesRequest {
            namespace: "default".into(),
            search_attributes: [
                (name.to_owned(), kind as i32),
                ("Retired".into(), IndexedValueType::Keyword as i32),
            ]
            .into(),
        }))
        .await
        .unwrap();
    start(stack, name, 1000).await;
    let task = poll(stack, name).await;
    let payload = common::Payload {
        metadata: [("encoding".into(), b"json/plain".to_vec())].into(),
        data: value.as_bytes().to_vec(),
        ..Default::default()
    };
    let attrs = command::UpsertWorkflowSearchAttributesCommandAttributes {
        search_attributes: Some(common::SearchAttributes {
            indexed_fields: [
                (name.to_owned(), payload.clone()),
                ("Retired".into(), payload),
            ]
            .into(),
        }),
    };
    complete(
        stack,
        task,
        vec![command::Command {
            command_type: CommandType::UpsertWorkflowSearchAttributes as i32,
            attributes: Some(
                command::command::Attributes::UpsertWorkflowSearchAttributesCommandAttributes(
                    attrs,
                ),
            ),
            ..Default::default()
        }],
    )
    .await;
    stack.passes.projection.run_once().await;
    stack
        .operator
        .remove_search_attributes(Request::new(operator::RemoveSearchAttributesRequest {
            namespace: "default".into(),
            search_attributes: vec!["Retired".into()],
        }))
        .await
        .unwrap();
    let check = |info: tokeira_proto::workflow::WorkflowExecutionInfo| {
        assert_eq!(info.execution.unwrap().workflow_id, name);
        let attrs = info.search_attributes.unwrap();
        assert!(!attrs.indexed_fields.contains_key("Retired"));
        let field = &attrs.indexed_fields[name];
        assert_eq!(field.data, value.as_bytes());
        assert_eq!(field.metadata["type"], type_name.as_bytes());
    };
    let mut rows = stack
        .workflow
        .list_workflow_executions(Request::new(api::ListWorkflowExecutionsRequest {
            namespace: "default".into(),
            query: query.into(),
            page_size: 10,
            ..Default::default()
        }))
        .await
        .unwrap()
        .into_inner()
        .executions;
    assert_eq!(rows.len(), 1);
    check(rows.remove(0));
    check(
        stack
            .workflow
            .describe_workflow_execution(Request::new(api::DescribeWorkflowExecutionRequest {
                namespace: "default".into(),
                execution: Some(common::WorkflowExecution {
                    workflow_id: name.into(),
                    run_id: String::new(),
                }),
            }))
            .await
            .unwrap()
            .into_inner()
            .workflow_execution_info
            .unwrap(),
    );
    stack.tasks.cancel_and_join().await;
}

#[test]
fn manual_stacks_load_native_roots_once_across_runtimes() {
    for seed in 0..4 {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .start_paused(true)
            .build()
            .expect("test runtime");
        runtime.block_on(async {
            let stack = stack(seed).await;
            assert_eq!(
                tokeira_runtime::nexus_http::manual_http_client_build_count(),
                1
            );
            stack.tasks.cancel_and_join().await;
        });
    }
}

async fn stack(seed: u64) -> ManualStack {
    build_manual_stack(
        Arc::new(TestClock::new()),
        Arc::new(SeededIdentities::new(seed)),
    )
    .await
    .expect("manual stack")
}

async fn start(stack: &ManualStack, id: &str, timeout: i64) -> String {
    stack
        .workflow
        .start_workflow_execution(Request::new(api::StartWorkflowExecutionRequest {
            namespace: "default".into(),
            workflow_id: id.into(),
            request_id: format!("start-{id}"),
            workflow_type: Some(common::WorkflowType {
                name: "manual".into(),
            }),
            task_queue: Some(taskqueue::TaskQueue {
                name: id.into(),
                ..Default::default()
            }),
            workflow_execution_timeout: Some(prost_types::Duration {
                seconds: timeout,
                nanos: 0,
            }),
            workflow_task_timeout: Some(prost_types::Duration {
                seconds: 3,
                nanos: 0,
            }),
            ..Default::default()
        }))
        .await
        .expect("start workflow")
        .into_inner()
        .run_id
}

async fn history(stack: &ManualStack, id: &str) -> Vec<tokeira_proto::history::HistoryEvent> {
    stack
        .workflow
        .get_workflow_execution_history(Request::new(api::GetWorkflowExecutionHistoryRequest {
            namespace: "default".into(),
            execution: Some(common::WorkflowExecution {
                workflow_id: id.into(),
                run_id: String::new(),
            }),
            ..Default::default()
        }))
        .await
        .expect("history")
        .into_inner()
        .history
        .expect("history events")
        .events
}

/// A worker's poll, with the 70-second deadline Temporal's Go SDK gives one: the edge
/// refuses a task poll without a deadline.
fn worker_poll<T>(message: T) -> Request<T> {
    let mut request = Request::new(message);
    request.set_timeout(Duration::from_secs(70));
    request
}

async fn poll(stack: &ManualStack, id: &str) -> api::PollWorkflowTaskQueueResponse {
    stack
        .workflow
        .poll_workflow_task_queue(worker_poll(api::PollWorkflowTaskQueueRequest {
            namespace: "default".into(),
            identity: "worker".into(),
            task_queue: Some(taskqueue::TaskQueue {
                name: id.into(),
                ..Default::default()
            }),
            ..Default::default()
        }))
        .await
        .expect("poll workflow")
        .into_inner()
}

async fn complete(
    stack: &ManualStack,
    task: api::PollWorkflowTaskQueueResponse,
    commands: Vec<command::Command>,
) {
    stack
        .workflow
        .respond_workflow_task_completed(Request::new(api::RespondWorkflowTaskCompletedRequest {
            namespace: "default".into(),
            identity: "worker".into(),
            task_token: task.task_token,
            commands,
            ..Default::default()
        }))
        .await
        .expect("complete workflow task");
}

fn count(events: &[tokeira_proto::history::HistoryEvent], kind: EventType) -> usize {
    events
        .iter()
        .filter(|e| e.event_type == kind as i32)
        .count()
}

struct FailingSink(Arc<AtomicU64>);

#[async_trait]
impl ProjectionSink for FailingSink {
    async fn apply(
        &self,
        _: &tokeira_storage::ProjectionRecord,
        _: u32,
    ) -> anyhow::Result<tokeira_projection::ApplyOutcome> {
        self.0.fetch_add(1, Ordering::Relaxed);
        anyhow::bail!("offline")
    }
}

#[tokio::test(start_paused = true)]
async fn manual_projection_retains_deadlines_until_the_home_changes() {
    let log = InMemoryStore::default();
    let stack = build_manual_stack_with_options(
        Arc::new(TestClock::new()),
        Arc::new(SeededIdentities::new(7)),
        ManualOptions {
            store: Some(log.clone()),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    start(&stack, "poison", 120).await;
    let calls = Arc::new(AtomicU64::new(0));
    let generation = Arc::new(AtomicU64::new(1));
    let mut driver = ProjectionPass {
        supervisor: ProjectorSupervisor {
            log,
            sink: {
                let calls = calls.clone();
                move || FailingSink(calls.clone())
            },
            partitions: 16,
            fanout: 1,
            page_size: tokeira_projection::PAGE_SIZE,
            homes: {
                let generation = generation.clone();
                move |_| {
                    Some(ProjectorHome {
                        generation: generation.load(Ordering::Relaxed),
                        cancel: CancellationToken::new(),
                    })
                }
            },
        },
        running: BTreeMap::new(),
        cancel: CancellationToken::new(),
    };
    for _ in 0..11 {
        driver.run_once().await;
    }
    assert_eq!(calls.load(Ordering::Relaxed), 10);
    tokio::time::advance(Duration::from_secs(3)).await;
    driver.run_once().await;
    assert_eq!(calls.load(Ordering::Relaxed), 11);
    generation.store(2, Ordering::Relaxed);
    driver.run_once().await;
    assert_eq!(calls.load(Ordering::Relaxed), 12);
    stack.tasks.cancel_and_join().await;
}

#[tokio::test(start_paused = true)]
async fn idle_time_does_not_run_workflow_timeout_or_projection() {
    let mut stack = stack(7).await;
    let observer = stack.tasks.observer();
    // Only the configured request lanes are alive after startup has completed.
    assert_eq!(
        observer.remaining_tasks(),
        tokeira_runtime::RuntimeConfig::default().lane_count
    );
    start(&stack, "expiration", 2).await;
    tokio::time::advance(Duration::from_secs(120)).await;
    assert_eq!(
        count(
            &history(&stack, "expiration").await,
            EventType::WorkflowExecutionTimedOut
        ),
        0
    );
    let list = || {
        Request::new(api::ListWorkflowExecutionsRequest {
            namespace: "default".into(),
            page_size: 10,
            ..Default::default()
        })
    };
    assert!(
        stack
            .workflow
            .list_workflow_executions(list())
            .await
            .unwrap()
            .into_inner()
            .executions
            .is_empty()
    );
    stack.passes.workflow_timeouts.run_once().await;
    assert_eq!(
        count(
            &history(&stack, "expiration").await,
            EventType::WorkflowExecutionTimedOut
        ),
        1
    );
    stack.passes.workflow_timeouts.run_once().await;
    assert_eq!(
        count(
            &history(&stack, "expiration").await,
            EventType::WorkflowExecutionTimedOut
        ),
        1
    );
    stack.passes.projection.run_once().await;
    assert_eq!(
        stack
            .workflow
            .list_workflow_executions(list())
            .await
            .unwrap()
            .into_inner()
            .executions
            .len(),
        1
    );
    stack.tasks.cancel_and_join().await;
    assert_eq!(observer.remaining_tasks(), 0);
}

#[tokio::test(start_paused = true)]
async fn timer_and_activity_timeout_require_their_own_pass() {
    let mut stack = stack(8).await;
    start(&stack, "work", 1000).await;
    let task = poll(&stack, "work").await;
    complete(
        &stack,
        task,
        vec![
            command::Command {
                command_type: CommandType::StartTimer as i32,
                attributes: Some(command::command::Attributes::StartTimerCommandAttributes(
                    command::StartTimerCommandAttributes {
                        timer_id: "timer".into(),
                        start_to_fire_timeout: Some(prost_types::Duration {
                            seconds: 4,
                            nanos: 0,
                        }),
                    },
                )),
                ..Default::default()
            },
            command::Command {
                command_type: CommandType::ScheduleActivityTask as i32,
                attributes: Some(
                    command::command::Attributes::ScheduleActivityTaskCommandAttributes(
                        command::ScheduleActivityTaskCommandAttributes {
                            activity_id: "activity".into(),
                            activity_type: Some(common::ActivityType {
                                name: "activity".into(),
                            }),
                            task_queue: Some(taskqueue::TaskQueue {
                                name: "activity".into(),
                                ..Default::default()
                            }),
                            schedule_to_close_timeout: Some(prost_types::Duration {
                                seconds: 5,
                                nanos: 0,
                            }),
                            start_to_close_timeout: Some(prost_types::Duration {
                                seconds: 2,
                                nanos: 0,
                            }),
                            ..Default::default()
                        },
                    ),
                ),
                ..Default::default()
            },
        ],
    )
    .await;
    tokio::time::advance(Duration::from_secs(60)).await;
    let before = history(&stack, "work").await;
    assert_eq!(count(&before, EventType::TimerFired), 0);
    assert_eq!(count(&before, EventType::ActivityTaskTimedOut), 0);
    stack.passes.timers.run_once().await;
    let timer = history(&stack, "work").await;
    assert_eq!(count(&timer, EventType::TimerFired), 1);
    assert_eq!(count(&timer, EventType::ActivityTaskTimedOut), 0);
    stack.passes.activity_timeouts.run_once().await;
    assert_eq!(
        count(
            &history(&stack, "work").await,
            EventType::ActivityTaskTimedOut
        ),
        1
    );
    stack.passes.timers.run_once().await;
    stack.passes.activity_timeouts.run_once().await;
    let after = history(&stack, "work").await;
    assert_eq!(count(&after, EventType::TimerFired), 1);
    assert_eq!(count(&after, EventType::ActivityTaskTimedOut), 1);
    stack.tasks.cancel_and_join().await;
}

#[tokio::test(start_paused = true)]
async fn workflow_task_deadline_requires_its_pass() {
    let mut stack = stack(9).await;
    start(&stack, "held", 1000).await;
    let task = poll(&stack, "held").await;
    assert!(!task.task_token.is_empty());
    tokio::time::advance(Duration::from_secs(60)).await;
    assert_eq!(
        count(
            &history(&stack, "held").await,
            EventType::WorkflowTaskTimedOut
        ),
        0
    );
    stack.passes.workflow_task_timeouts.run_once().await;
    assert_eq!(
        count(
            &history(&stack, "held").await,
            EventType::WorkflowTaskTimedOut
        ),
        1
    );
    stack.tasks.cancel_and_join().await;
}

#[tokio::test(start_paused = true)]
async fn outbound_signal_is_owned_and_needs_explicit_admission() {
    let mut stack = stack(10).await;
    start(&stack, "source", 1000).await;
    start(&stack, "target", 1000).await;
    let task = poll(&stack, "source").await;
    complete(
        &stack,
        task,
        vec![command::Command {
            command_type: CommandType::SignalExternalWorkflowExecution as i32,
            attributes: Some(
                command::command::Attributes::SignalExternalWorkflowExecutionCommandAttributes(
                    command::SignalExternalWorkflowExecutionCommandAttributes {
                        execution: Some(common::WorkflowExecution {
                            workflow_id: "target".into(),
                            run_id: String::new(),
                        }),
                        signal_name: "wake".into(),
                        ..Default::default()
                    },
                ),
            ),
            ..Default::default()
        }],
    )
    .await;
    tokio::time::advance(Duration::from_secs(60)).await;
    assert_eq!(
        count(
            &history(&stack, "target").await,
            EventType::WorkflowExecutionSignaled
        ),
        0
    );
    stack.passes.outbound.run_once().await;
    stack.passes.outbound.join_in_flight().await;
    assert_eq!(
        count(
            &history(&stack, "target").await,
            EventType::WorkflowExecutionSignaled
        ),
        1
    );
    stack.tasks.cancel_and_join().await;
}

#[tokio::test(start_paused = true)]
async fn independent_seeded_stacks_reproduce_run_ids_histories_and_task_tokens() {
    let first = stack(12).await;
    let second = stack(12).await;
    let different = stack(13).await;
    let a = start(&first, "same", 1000).await;
    let b = start(&second, "same", 1000).await;
    let c = start(&different, "same", 1000).await;
    assert_eq!(a, b);
    assert_ne!(a, c);
    let a = poll(&first, "same").await;
    let b = poll(&second, "same").await;
    assert_eq!(a.task_token, b.task_token);
    assert_eq!(
        a.history.unwrap().encode_to_vec(),
        b.history.unwrap().encode_to_vec()
    );
    first.tasks.cancel_and_join().await;
    assert!(second.tasks.observer().remaining_tasks() > 0);
    second.tasks.cancel_and_join().await;
    different.tasks.cancel_and_join().await;
    let a = build_manual_stack(Arc::new(TestClock::new()), Arc::new(RandomIdentities))
        .await
        .unwrap();
    let b = build_manual_stack(Arc::new(TestClock::new()), Arc::new(RandomIdentities))
        .await
        .unwrap();
    assert_ne!(
        start(&a, "random", 1000).await,
        start(&b, "random", 1000).await
    );
    a.tasks.cancel_and_join().await;
    b.tasks.cancel_and_join().await;
}

#[tokio::test(start_paused = true)]
async fn dropping_stack_cancels_lanes_and_observer_joins_them() {
    let stack = stack(14).await;
    let observer = stack.tasks.observer();
    start(&stack, "drop", 1000).await;
    drop(stack);
    observer.join().await;
    assert_eq!(observer.remaining_tasks(), 0);
}

#[tokio::test(start_paused = true)]
async fn panic_in_owned_task_cancels_the_entire_stack() {
    let stack = stack(15).await;
    let observer = stack.tasks.observer();
    let panic = observer.spawn(async {
        panic!("owned failure");
    });
    assert!(panic.await.unwrap_err().is_panic());
    observer.join().await;
    assert_eq!(observer.remaining_tasks(), 0);
}

#[tokio::test(start_paused = true)]
async fn policy_refresh_publishes_only_when_its_pass_runs() {
    let repository = Arc::new(InMemoryStore::default());
    let writer = RepositoryBackedTaskQueueConfigStore::new(repository.clone());
    let reader = Arc::new(RepositoryBackedTaskQueueConfigStore::new(repository));
    writer.hydrate().await.unwrap();
    reader.hydrate().await.unwrap();
    let key = tokeira_runtime::task_queue_config::TaskQueueConfigKey {
        namespace_id: tokeira_types::NamespaceId(uuid::Uuid::from_u128(1)),
        task_queue: tokeira_types::TaskQueueName("policy".into()),
        kind: tokeira_runtime::task_queue_config::TaskQueueConfigKind::Activity,
    };
    let expected = writer
        .apply(
            key.clone(),
            tokeira_runtime::task_queue_config::TaskQueueConfigPatch {
                set_fairness_weight_overrides: BTreeMap::from([("tenant".into(), 2.0)]),
                ..Default::default()
            },
            1000,
        )
        .await
        .unwrap();
    tokio::time::advance(Duration::from_secs(120)).await;
    assert_eq!(reader.get(&key).await.unwrap(), None);
    let mut pass = PolicyPass(reader.clone());
    pass.run_once().await;
    assert_eq!(reader.get(&key).await.unwrap(), Some(expected));
}

#[tokio::test(start_paused = true)]
async fn ordinary_builder_still_starts_timeout_and_projection_drivers() {
    let built = crate::build_in_memory_stack(
        crate::StackTransport::Embedded,
        Arc::new(crate::TokeiraConfig::default()),
        InMemoryStore::default(),
        false,
        crate::ChasmExtensions::default(),
        None,
        Arc::new(TestClock::new()),
    )
    .await
    .unwrap();
    let crate::ConstructedStack::Embedded(stack) = built else {
        panic!("embedded transport");
    };
    assert!(stack.manual.is_none());
    assert!(stack.runtime_tasks.remaining_tasks() > 0);
    assert!(stack.engine_tasks.remaining_tasks() > 0);
    let request = |rpc: &str, proto: Vec<u8>| tokeira_edge::InProcessGrpcRequest {
        service: "temporal.api.workflowservice.v1.WorkflowService".into(),
        rpc: rpc.into(),
        headers: Default::default(),
        proto: proto.into(),
    };
    stack
        .service
        .call(request(
            "StartWorkflowExecution",
            api::StartWorkflowExecutionRequest {
                namespace: "default".into(),
                workflow_id: "automatic".into(),
                request_id: "automatic".into(),
                workflow_type: Some(common::WorkflowType {
                    name: "automatic".into(),
                }),
                task_queue: Some(taskqueue::TaskQueue {
                    name: "automatic".into(),
                    ..Default::default()
                }),
                workflow_execution_timeout: Some(prost_types::Duration {
                    seconds: 2,
                    nanos: 0,
                }),
                ..Default::default()
            }
            .encode_to_vec(),
        ))
        .await
        .unwrap();
    tokio::time::advance(Duration::from_secs(3)).await;
    let mut expired = false;
    for _ in 0..100 {
        let reply = stack
            .service
            .call(request(
                "GetWorkflowExecutionHistory",
                api::GetWorkflowExecutionHistoryRequest {
                    namespace: "default".into(),
                    execution: Some(common::WorkflowExecution {
                        workflow_id: "automatic".into(),
                        run_id: String::new(),
                    }),
                    ..Default::default()
                }
                .encode_to_vec(),
            ))
            .await
            .unwrap();
        let history = api::GetWorkflowExecutionHistoryResponse::decode(reply.proto.as_slice())
            .unwrap()
            .history
            .unwrap();
        if count(&history.events, EventType::WorkflowExecutionTimedOut) == 1 {
            expired = true;
            break;
        }
        tokio::task::yield_now().await;
    }
    assert!(
        expired,
        "production timeout driver made progress without a pass call"
    );
    tokio::time::advance(Duration::from_secs(2)).await;
    let mut projected = false;
    for _ in 0..100 {
        let reply = stack
            .service
            .call(request(
                "ListWorkflowExecutions",
                api::ListWorkflowExecutionsRequest {
                    namespace: "default".into(),
                    page_size: 10,
                    ..Default::default()
                }
                .encode_to_vec(),
            ))
            .await
            .unwrap();
        if !api::ListWorkflowExecutionsResponse::decode(reply.proto.as_slice())
            .unwrap()
            .executions
            .is_empty()
        {
            projected = true;
            break;
        }
        tokio::task::yield_now().await;
    }
    assert!(
        projected,
        "production projector made progress without a pass call"
    );
    stack.engine_tasks.begin_shutdown();
    stack.runtime_tasks.begin_shutdown();
    stack.engine_tasks.join().await;
    stack.runtime_tasks.join().await;
}
