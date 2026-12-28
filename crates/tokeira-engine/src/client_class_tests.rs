//! What a client's calls take from a DSQL node's connections: `read` and
//! `commit`, never `projection` or `maintenance`.
//!
//! One script makes every kind of call that uses the visibility store or ends a
//! run's preparation, and the calls for Nexus endpoints. In memory it shows that
//! the calls themselves work. On an operator-supplied cluster
//! (`docs/testing/dsql-live-suites.md`) it records the class of every connection
//! each call takes, on a node that runs no projector and no scan. The renewals of
//! the node's leases, in `control`, are then all that it takes for itself. Which
//! form of the visibility store each user gets is checked without a cluster too.

use std::{sync::Arc, time::Duration};

use tokeira_projection::{CompiledFilter, DsqlVisibilityStore, VisibilityStore as _};
use tokeira_proto::{
    common,
    enums::{CommandType, IndexedValueType},
    operatorservice::{self, operator_service_server::OperatorService as _},
    public::temporal::api::{
        command::v1 as command, failure::v1 as failure, nexus::v1 as nexus, update::v1 as update,
    },
    taskqueue,
    workflowservice::{
        self as api,
        execute_multi_operation_request::{Operation, operation},
        workflow_service_server::WorkflowService as _,
    },
};
use tokeira_storage::{DbClass, dsql::DsqlConnectionDirector};
use tokeira_types::NamespaceId;
use tonic::{Request, Response, Status};

use crate::{
    manual::{ManualOptions, ManualStack, build_manual_stack_with_options},
    visibility_forms,
};

/// The custom search attribute that the calls set and query.
const CUSTOMER: &str = "CustomerId";

fn duration(seconds: i64) -> Option<prost_types::Duration> {
    Some(prost_types::Duration { seconds, nanos: 0 })
}

fn queue(name: &str) -> Option<taskqueue::TaskQueue> {
    Some(taskqueue::TaskQueue {
        name: name.to_owned(),
        ..Default::default()
    })
}

fn execution(workflow_id: &str) -> Option<common::WorkflowExecution> {
    Some(common::WorkflowExecution {
        workflow_id: workflow_id.to_owned(),
        run_id: String::new(),
    })
}

fn customer() -> Option<common::SearchAttributes> {
    let value = common::Payload {
        metadata: [
            ("encoding".to_owned(), b"json/plain".to_vec()),
            ("type".to_owned(), b"Keyword".to_vec()),
        ]
        .into(),
        data: br#""c-1""#.to_vec(),
        ..Default::default()
    };
    Some(common::SearchAttributes {
        indexed_fields: [(CUSTOMER.to_owned(), value)].into(),
    })
}

/// A worker's poll, with the 70-second deadline Temporal's Go SDK gives one:
/// the edge refuses a task poll without a deadline.
fn worker_poll<T>(message: T) -> Request<T> {
    let mut request = Request::new(message);
    request.set_timeout(Duration::from_secs(70));
    request
}

fn answer<T>(call: &str, result: Result<Response<T>, Status>) -> T {
    match result {
        Ok(response) => response.into_inner(),
        Err(status) => panic!("{call}: {status}"),
    }
}

/// A client of `stack`, and a worker, in a namespace of their own.
struct Script<'a> {
    stack: &'a ManualStack,
    namespace: String,
}

impl Script<'_> {
    /// Make every call, and name each to `ended` as it ends.
    async fn run(&self, mut ended: impl FnMut(&str)) {
        self.register(&mut ended).await;
        self.administer_an_endpoint(&mut ended).await;
        self.start_workflows(&mut ended).await;
        self.run_activities(&mut ended).await;
        self.query(&mut ended).await;
        self.reset_and_delete(&mut ended).await;
    }

    async fn register(&self, ended: &mut impl FnMut(&str)) {
        let request = api::RegisterNamespaceRequest {
            namespace: self.namespace.clone(),
            workflow_execution_retention_period: duration(86_400),
            ..Default::default()
        };
        let result = self
            .stack
            .workflow
            .register_namespace(Request::new(request))
            .await;
        answer("RegisterNamespace", result);
        ended("RegisterNamespace");

        let request = operatorservice::AddSearchAttributesRequest {
            search_attributes: [(CUSTOMER.to_owned(), IndexedValueType::Keyword as i32)].into(),
            namespace: self.namespace.clone(),
        };
        let result = self
            .stack
            .operator
            .add_search_attributes(Request::new(request))
            .await;
        answer("AddSearchAttributes", result);
        ended("AddSearchAttributes");
    }

    async fn administer_an_endpoint(&self, ended: &mut impl FnMut(&str)) {
        let operator = &self.stack.operator;
        // The cluster has one set of endpoint names for all namespaces.
        let name = format!("classes-{}", self.namespace);
        let target = nexus::endpoint_target::Variant::External(nexus::endpoint_target::External {
            url: "https://payments.test".to_owned(),
        });
        let spec = Some(nexus::EndpointSpec {
            name: name.clone(),
            description: None,
            target: Some(nexus::EndpointTarget {
                variant: Some(target),
            }),
        });
        let request = operatorservice::CreateNexusEndpointRequest { spec: spec.clone() };
        let result = operator.create_nexus_endpoint(Request::new(request)).await;
        let made = answer("CreateNexusEndpoint", result).endpoint;
        let made = made.expect("the new endpoint");
        ended("CreateNexusEndpoint");

        let request = operatorservice::UpdateNexusEndpointRequest {
            id: made.id.clone(),
            version: made.version,
            spec,
        };
        let result = operator.update_nexus_endpoint(Request::new(request)).await;
        let updated = answer("UpdateNexusEndpoint", result).endpoint;
        ended("UpdateNexusEndpoint");

        let request = operatorservice::GetNexusEndpointRequest {
            id: made.id.clone(),
        };
        let result = operator.get_nexus_endpoint(Request::new(request)).await;
        assert_eq!(answer("GetNexusEndpoint", result).endpoint, updated);
        ended("GetNexusEndpoint");

        let request = operatorservice::ListNexusEndpointsRequest {
            name,
            ..Default::default()
        };
        let result = operator.list_nexus_endpoints(Request::new(request)).await;
        let listed = answer("ListNexusEndpoints, by name", result).endpoints;
        assert_eq!(listed, Vec::from_iter(updated));
        ended("ListNexusEndpoints, by name");
        let request = operatorservice::ListNexusEndpointsRequest::default();
        let result = operator.list_nexus_endpoints(Request::new(request)).await;
        answer("ListNexusEndpoints", result);
        ended("ListNexusEndpoints");

        let request = operatorservice::DeleteNexusEndpointRequest {
            id: made.id,
            version: made.version + 1,
        };
        let result = operator.delete_nexus_endpoint(Request::new(request)).await;
        answer("DeleteNexusEndpoint", result);
        ended("DeleteNexusEndpoint");
    }

    fn start_request(&self, workflow_id: &str) -> api::StartWorkflowExecutionRequest {
        api::StartWorkflowExecutionRequest {
            namespace: self.namespace.clone(),
            workflow_id: workflow_id.to_owned(),
            request_id: format!("start-{workflow_id}"),
            workflow_type: Some(common::WorkflowType {
                name: "classes".to_owned(),
            }),
            task_queue: queue(workflow_id),
            search_attributes: customer(),
            ..Default::default()
        }
    }

    /// Poll `workflow_id`'s task and complete it with `commands`.
    async fn work(
        &self,
        workflow_id: &str,
        commands: Vec<command::Command>,
        ended: &mut impl FnMut(&str),
    ) {
        let request = api::PollWorkflowTaskQueueRequest {
            namespace: self.namespace.clone(),
            identity: "worker".to_owned(),
            task_queue: queue(workflow_id),
            ..Default::default()
        };
        let result = self
            .stack
            .workflow
            .poll_workflow_task_queue(worker_poll(request))
            .await;
        let task = answer("PollWorkflowTaskQueue", result);
        assert!(!task.task_token.is_empty(), "{workflow_id} has a task");
        ended("PollWorkflowTaskQueue");

        let request = api::RespondWorkflowTaskCompletedRequest {
            namespace: self.namespace.clone(),
            identity: "worker".to_owned(),
            task_token: task.task_token,
            commands,
            ..Default::default()
        };
        let result = self
            .stack
            .workflow
            .respond_workflow_task_completed(Request::new(request))
            .await;
        answer("RespondWorkflowTaskCompleted", result);
        ended("RespondWorkflowTaskCompleted");
    }

    async fn start_workflows(&self, ended: &mut impl FnMut(&str)) {
        let workflow = &self.stack.workflow;
        let result = workflow
            .start_workflow_execution(Request::new(self.start_request("started")))
            .await;
        answer("StartWorkflowExecution", result);
        ended("StartWorkflowExecution");
        self.work("started", vec![upsert(), complete()], ended)
            .await;

        let start = self.start_request("signalled");
        let request = api::SignalWithStartWorkflowExecutionRequest {
            namespace: start.namespace,
            workflow_id: start.workflow_id,
            request_id: start.request_id,
            workflow_type: start.workflow_type,
            task_queue: start.task_queue,
            search_attributes: start.search_attributes,
            signal_name: "wake".to_owned(),
            ..Default::default()
        };
        let result = workflow
            .signal_with_start_workflow_execution(Request::new(request))
            .await;
        answer("SignalWithStartWorkflowExecution", result);
        ended("SignalWithStartWorkflowExecution");

        let request = api::ExecuteMultiOperationRequest {
            namespace: self.namespace.clone(),
            operations: vec![
                Operation {
                    operation: Some(operation::Operation::StartWorkflow(
                        self.start_request("updated"),
                    )),
                },
                Operation {
                    operation: Some(operation::Operation::UpdateWorkflow(
                        api::UpdateWorkflowExecutionRequest {
                            namespace: self.namespace.clone(),
                            workflow_execution: execution("updated"),
                            request: Some(update::Request {
                                meta: Some(update::Meta {
                                    update_id: "update".to_owned(),
                                    identity: "client".to_owned(),
                                }),
                                input: Some(update::Input {
                                    name: "update".to_owned(),
                                    ..Default::default()
                                }),
                                ..Default::default()
                            }),
                            ..Default::default()
                        },
                    )),
                },
            ],
            ..Default::default()
        };
        // The worker ends the workflow instead of answering its update, so the
        // start succeeds and the update's own outcome doesn't matter here.
        let mut worked = Vec::new();
        let mut note = |call: &str| worked.push(call.to_owned());
        let _update_was_not_answered = tokio::join!(
            workflow.execute_multi_operation(Request::new(request)),
            self.work("updated", vec![complete()], &mut note),
        );
        ended("ExecuteMultiOperation, and its worker's calls");
    }

    async fn start_activity(&self, activity_id: &str, ended: &mut impl FnMut(&str)) {
        let request = api::StartActivityExecutionRequest {
            namespace: self.namespace.clone(),
            activity_id: activity_id.to_owned(),
            request_id: format!("start-{activity_id}"),
            activity_type: Some(common::ActivityType {
                name: "classes".to_owned(),
            }),
            task_queue: queue(activity_id),
            start_to_close_timeout: duration(60),
            search_attributes: customer(),
            ..Default::default()
        };
        let result = self
            .stack
            .workflow
            .start_activity_execution(Request::new(request))
            .await;
        answer("StartActivityExecution", result);
        ended("StartActivityExecution");
    }

    /// Hand `activity_id` to a worker, and return its task token.
    async fn poll_activity(&self, activity_id: &str, ended: &mut impl FnMut(&str)) -> Vec<u8> {
        let request = api::PollActivityTaskQueueRequest {
            namespace: self.namespace.clone(),
            identity: "worker".to_owned(),
            task_queue: queue(activity_id),
            ..Default::default()
        };
        let result = self
            .stack
            .workflow
            .poll_activity_task_queue(worker_poll(request))
            .await;
        let task = answer("PollActivityTaskQueue", result);
        assert!(!task.task_token.is_empty(), "{activity_id} has a task");
        ended("PollActivityTaskQueue");
        task.task_token
    }

    async fn run_activities(&self, ended: &mut impl FnMut(&str)) {
        let workflow = &self.stack.workflow;
        self.start_activity("completed", ended).await;
        let task_token = self.poll_activity("completed", ended).await;
        let request = api::RecordActivityTaskHeartbeatRequest {
            namespace: self.namespace.clone(),
            identity: "worker".to_owned(),
            task_token: task_token.clone(),
            ..Default::default()
        };
        let result = workflow
            .record_activity_task_heartbeat(Request::new(request))
            .await;
        answer("RecordActivityTaskHeartbeat", result);
        ended("RecordActivityTaskHeartbeat");
        let request = api::RespondActivityTaskCompletedRequest {
            namespace: self.namespace.clone(),
            identity: "worker".to_owned(),
            task_token,
            ..Default::default()
        };
        let result = workflow
            .respond_activity_task_completed(Request::new(request))
            .await;
        answer("RespondActivityTaskCompleted", result);
        ended("RespondActivityTaskCompleted");

        self.start_activity("failed", ended).await;
        let request = api::RespondActivityTaskFailedRequest {
            namespace: self.namespace.clone(),
            identity: "worker".to_owned(),
            task_token: self.poll_activity("failed", ended).await,
            failure: Some(failure::Failure {
                message: "failed by the test".to_owned(),
                failure_info: Some(failure::failure::FailureInfo::ApplicationFailureInfo(
                    failure::ApplicationFailureInfo {
                        non_retryable: true,
                        ..Default::default()
                    },
                )),
                ..Default::default()
            }),
            ..Default::default()
        };
        let result = workflow
            .respond_activity_task_failed(Request::new(request))
            .await;
        answer("RespondActivityTaskFailed", result);
        ended("RespondActivityTaskFailed");

        self.start_activity("cancelled", ended).await;
        let request = api::RequestCancelActivityExecutionRequest {
            namespace: self.namespace.clone(),
            activity_id: "cancelled".to_owned(),
            request_id: "cancel".to_owned(),
            ..Default::default()
        };
        let result = workflow
            .request_cancel_activity_execution(Request::new(request))
            .await;
        answer("RequestCancelActivityExecution", result);
        ended("RequestCancelActivityExecution");

        self.start_activity("terminated", ended).await;
        let request = api::TerminateActivityExecutionRequest {
            namespace: self.namespace.clone(),
            activity_id: "terminated".to_owned(),
            request_id: "terminate".to_owned(),
            ..Default::default()
        };
        let result = workflow
            .terminate_activity_execution(Request::new(request))
            .await;
        answer("TerminateActivityExecution", result);
        ended("TerminateActivityExecution");
    }

    async fn query(&self, ended: &mut impl FnMut(&str)) {
        let workflow = &self.stack.workflow;
        let query = format!("{CUSTOMER} = 'c-1'");
        // No projector runs here, so no workflow is listed. An activity's row is
        // written by the call that changed it.
        let request = api::ListWorkflowExecutionsRequest {
            namespace: self.namespace.clone(),
            page_size: 10,
            query: query.clone(),
            ..Default::default()
        };
        let result = workflow
            .list_workflow_executions(Request::new(request))
            .await;
        answer("ListWorkflowExecutions", result);
        ended("ListWorkflowExecutions");
        for query in [query.clone(), "GROUP BY ExecutionStatus".to_owned()] {
            let request = api::CountWorkflowExecutionsRequest {
                namespace: self.namespace.clone(),
                query,
            };
            let result = workflow
                .count_workflow_executions(Request::new(request))
                .await;
            answer("CountWorkflowExecutions", result);
            ended("CountWorkflowExecutions");
        }

        let request = api::ListActivityExecutionsRequest {
            namespace: self.namespace.clone(),
            page_size: 10,
            query: query.clone(),
            ..Default::default()
        };
        let result = workflow
            .list_activity_executions(Request::new(request))
            .await;
        let listed = answer("ListActivityExecutions", result);
        assert_eq!(listed.executions.len(), 4, "every activity's row is there");
        ended("ListActivityExecutions");
        let request = api::CountActivityExecutionsRequest {
            namespace: self.namespace.clone(),
            query,
        };
        let result = workflow
            .count_activity_executions(Request::new(request))
            .await;
        answer("CountActivityExecutions", result);
        ended("CountActivityExecutions");
    }

    async fn reset_and_delete(&self, ended: &mut impl FnMut(&str)) {
        let workflow = &self.stack.workflow;
        let request = api::ResetWorkflowExecutionRequest {
            namespace: self.namespace.clone(),
            workflow_execution: execution("started"),
            reason: "the test asks".to_owned(),
            // The start, then its task scheduled, started and completed.
            workflow_task_finish_event_id: 4,
            request_id: "reset".to_owned(),
            ..Default::default()
        };
        let result = workflow
            .reset_workflow_execution(Request::new(request))
            .await;
        answer("ResetWorkflowExecution", result);
        ended("ResetWorkflowExecution");

        let request = api::DeleteWorkflowExecutionRequest {
            namespace: self.namespace.clone(),
            workflow_execution: execution("signalled"),
        };
        let result = workflow
            .delete_workflow_execution(Request::new(request))
            .await;
        answer("DeleteWorkflowExecution", result);
        ended("DeleteWorkflowExecution");
    }
}

fn upsert() -> command::Command {
    command::Command {
        command_type: CommandType::UpsertWorkflowSearchAttributes as i32,
        attributes: Some(
            command::command::Attributes::UpsertWorkflowSearchAttributesCommandAttributes(
                command::UpsertWorkflowSearchAttributesCommandAttributes {
                    search_attributes: customer(),
                },
            ),
        ),
        ..Default::default()
    }
}

fn complete() -> command::Command {
    command::Command {
        command_type: CommandType::CompleteWorkflowExecution as i32,
        attributes: Some(
            command::command::Attributes::CompleteWorkflowExecutionCommandAttributes(
                Default::default(),
            ),
        ),
        ..Default::default()
    }
}

#[tokio::test]
async fn the_scripts_calls_are_answered() {
    let stack = build_manual_stack_with_options(
        crate::system_clock(),
        Arc::new(tokeira_types::RandomIdentities),
        ManualOptions {
            standalone_activities: true,
            ..ManualOptions::default()
        },
    )
    .await
    .expect("a manual stack");
    let script = Script {
        stack: &stack,
        namespace: "client-classes".to_owned(),
    };
    let mut calls = 0;
    script.run(|_| calls += 1).await;
    assert!(calls > 0);
    stack.tasks.cancel_and_join().await;
}

#[tokio::test]
async fn only_the_projectors_and_the_scan_get_the_background_store() {
    let director = DsqlConnectionDirector::unconnected_for_tests();
    let clients = DsqlVisibilityStore::new(Arc::clone(&director));
    let (queries, projection_sink, client_sink) = visibility_forms(clients);
    for (store, class) in [
        (queries, DbClass::Read),
        (projection_sink(), DbClass::Projection),
        (Arc::unwrap_or_clone(client_sink), DbClass::Read),
    ] {
        let looking = tokio::spawn(async move {
            let namespace = NamespaceId::new();
            store
                .count_executions(namespace, &CompiledFilter::default(), None)
                .await
        });
        tokio::time::timeout(Duration::from_secs(30), async {
            while director.waiting_for_tests(class) == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("nothing asked for a {class:?} connection"));
        // It leaves the line, which is then empty for the next.
        looking.abort();
        assert!(looking.await.unwrap_err().is_cancelled());
    }
}

#[cfg(feature = "dsql-integration")]
mod live {
    use std::{collections::BTreeSet, path::Path, time::Instant};

    use metrics_util::debugging::{DebugValue, DebuggingRecorder, Snapshotter};
    use tokeira_config::ConfigStorageKind;
    use tokeira_runtime::{RuntimeShutdownHandle, construction::RuntimeConstruction};
    use tokeira_storage::{
        dsql::{DsqlPoolConfig, DsqlStore, MigrationConfig},
        metrics::DSQL_CLASS_PERMIT_WAIT_DURATION_SECONDS,
    };

    use tokio_util::sync::CancellationToken;

    use super::*;
    use crate::{
        ChasmExtensions, ConstructedStack, StackTransport, TokeiraConfig, alone::AloneStart,
        build_dsql_stack,
    };

    /// The classes of the connections taken since the last look. Every admission
    /// records how long it waited, under its class, whether it waited or not.
    fn classes_taken(snapshotter: &Snapshotter) -> BTreeSet<String> {
        snapshotter
            .snapshot()
            .into_vec()
            .into_iter()
            .filter(|(key, _, _, value)| {
                key.key().name() == DSQL_CLASS_PERMIT_WAIT_DURATION_SECONDS
                    && matches!(value, DebugValue::Histogram(waits) if !waits.is_empty())
            })
            .flat_map(|(key, ..)| {
                key.key()
                    .labels()
                    .filter(|label| label.key() == "class")
                    .map(|label| label.value().to_owned())
                    .collect::<Vec<_>>()
            })
            .collect()
    }

    #[tokio::test]
    async fn dsql_a_clients_calls_take_only_read_and_commit_connections() -> anyhow::Result<()> {
        let Ok(url) = std::env::var("TOKEIRA_DSQL_TEST_DATABASE_URL") else {
            return Ok(());
        };
        // DSQL's own placement, which the child fan-out measurement prepares too, so both
        // can run on one database.
        let mut config = TokeiraConfig::default();
        config.infrastructure.storage = ConfigStorageKind::Dsql;
        config.apply_storage_defaults();
        config.policy.compatibility.enable_standalone_activities = true;
        let placement = &config.infrastructure.placement;
        let store = DsqlStore::from_database_url_for_tests(
            url.clone(),
            DsqlPoolConfig {
                // nextest starts this test in its crate directory, not the workspace root.
                migration: MigrationConfig {
                    migrations_dir: Path::new(env!("CARGO_MANIFEST_DIR"))
                        .join("../tokeira-storage/migrations"),
                },
                shard_count: placement.shard_count,
                projection_partition_count: placement.partition_count,
                ..DsqlPoolConfig::default()
            },
        )
        .await?;
        let pool = sqlx::PgPool::connect(&url).await?;
        store
            .migration_runner()
            .apply(&pool, placement.shard_count)
            .await?;
        pool.close().await;
        let director = store.connection_director_arc();

        // This runtime has one thread, so all the node does records to `recorder`.
        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        let _recorder = metrics::set_default_local_recorder(&recorder);
        let construction = RuntimeConstruction::manual(
            Arc::new(tokeira_types::RandomIdentities),
            RuntimeShutdownHandle::manual(),
        );
        let ConstructedStack::Embedded(mut stack) = build_dsql_stack(
            StackTransport::Embedded,
            Arc::new(config),
            store,
            true,
            "the test's cluster".to_owned(),
            ChasmExtensions::default(),
            None,
            construction,
            CancellationToken::new(),
            AloneStart::default(),
        )
        .await?
        else {
            anyhow::bail!("the embedded transport builds an embedded stack");
        };
        let manual = stack.manual.take().expect("a manual stack");
        let taken_at_startup = classes_taken(&snapshotter);
        assert!(
            taken_at_startup.contains("control"),
            "a start takes its shards, so the record works: {taken_at_startup:?}"
        );

        let script = Script {
            stack: &manual,
            namespace: format!("client-classes-{}", uuid::Uuid::new_v4()),
        };
        let mut wrong = Vec::new();
        let mut taken = BTreeSet::new();
        script
            .run(|call| {
                let mut classes = classes_taken(&snapshotter);
                // The node renews the leases of its shards every second,
                // whatever its clients do.
                classes.remove("control");
                if classes
                    .iter()
                    .any(|class| !["read", "commit"].contains(&class.as_str()))
                {
                    wrong.push(format!("{call} took {classes:?}"));
                }
                taken.extend(classes);
            })
            .await;

        let deadline = Instant::now() + Duration::from_secs(30);
        if let Some(release_shards) = stack.shard_cleanup.take() {
            release_shards(deadline).await?;
        }
        manual.tasks.cancel_and_join().await;
        director.shutdown_with_deadline(deadline).await?;
        assert_eq!(wrong, Vec::<String>::new());
        assert_eq!(
            taken,
            BTreeSet::from(["commit".to_owned(), "read".to_owned()])
        );
        Ok(())
    }
}
