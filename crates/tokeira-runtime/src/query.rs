//! Query dispatch types for the runtime's read-only query path.
//!
//! Defines the in-flight [`QueryTask`] handed to a worker and the
//! [`QueryResult`] it returns. These are the wire between the edge's
//! `QueryWorkflow` call and the worker that evaluates the query against its
//! cached workflow state.
//!
//! The defining invariant of this path is that **a query must not advance
//! history**. A query reads workflow state; it is not a state-changing request,
//! so it produces no transition, no event, and no change to the run's
//! `transition_seq`/`last_event_id`. Queries are therefore carried on transient,
//! non-durable channels (the [`oneshot`] in [`QueryTask::response_tx`]) and never
//! enter the authoritative transition log. A timed-out or dropped query simply
//! abandons its channel — there is nothing durable to roll back. This is why the
//! query path can run concurrently with, and independently of, the run's
//! workflow-task lane without coordinating on history.

use tokeira_types::{Payloads, QueueKey, RunKey, TaskQueueName, WorkerIdentity, WorkerTaskOrigin};
use tokio::sync::oneshot;

/// A transient read-only query task delivered to a worker.
#[derive(Debug)]
pub struct QueryTask {
    /// Workflow priority at dispatch. Sticky retries retain this key for
    /// matching statistics (service/history/api/queryworkflow/api.go:145,354-360,401-407 @ v1.32.0).
    pub priority_key: i32,
    /// Durable storage key for the target run.
    pub run_key: RunKey,
    /// Query handler name.
    pub query_type: String,
    /// Serialized query arguments.
    pub query_args: Payloads,
    /// Versioned workflow queue to route the query to.
    pub queue: QueueKey,
    /// Sticky worker hint when one is currently active.
    pub sticky_preferred: Option<WorkerIdentity>,
    /// Sticky task-queue name that may claim this query before fallback.
    ///
    /// The task remains indexed by its normal queue so a normal poll can take
    /// it after `sticky_deadline`; this name lets a poll on the SDK-generated
    /// sticky queue find the same transient task without duplicating it.
    pub sticky_queue: Option<TaskQueueName>,
    /// Deadline after which a sticky-only query becomes live-deliverable.
    ///
    /// Temporal v1.31.0 first attempts a direct query on the sticky task queue
    /// using `StickyTaskQueueScheduleToStartTimeout`, then falls back to the
    /// normal task queue when that sticky attempt times out
    /// (`service/history/api/queryworkflow/api.go:350-410 @ v1.31.0`). The
    /// broker stores the concrete deadline so the timeout decision stays local
    /// to transient delivery and never becomes workflow correctness state.
    pub sticky_deadline: Option<time::OffsetDateTime>,
    /// Caller-facing query deadline; scoped token provenance cannot outlive it.
    pub deadline: time::OffsetDateTime,
    /// One-shot response channel back to the caller.
    pub response_tx: oneshot::Sender<QueryResult>,
    /// Exact final server-authored delivery origin.
    pub origin: WorkerTaskOrigin,
}

/// The one-shot channel a query's result travels back to its caller on.
///
/// The runtime creates it, so the type names the runtime's tokio. A crate that
/// stores or forwards it (the edge's pending-query store) spells it through this
/// alias rather than through its own tokio, which may be a different crate: the
/// edge's `shuttle` feature resolves its `tokio` to `shuttle-tokio`'s
/// Shuttle-backed primitives while this channel stays real tokio.
pub type QueryResponseSender = oneshot::Sender<QueryResult>;

/// Result returned by a worker query handler.
#[derive(Clone, Debug, PartialEq)]
pub enum QueryResult {
    /// Query completed successfully.
    Completed { result: Payloads },
    /// Query evaluation failed at the worker. `failure` is the worker's
    /// structured failure, propagated to the caller inside the typed
    /// `QueryFailed` serviceerror's `QueryFailedFailure` detail
    /// (`serviceerror/query_failed.go @ go.temporal.io/api v1.62`).
    Failed {
        message: String,
        failure: Option<tokeira_types::Payload>,
    },
    /// Query was rejected without dispatch because the workflow's current
    /// status does not permit queries (for example, a paused workflow).
    Rejected {
        status: tokeira_types::ExecutionStatus,
    },
    /// The worker's answer was over the blob size limit; the caller gets
    /// `InvalidArgument` (`handleBufferedQueries`,
    /// respondworkflowtaskcompleted/api.go:956-991 @ v1.31.0).
    ResultTooLarge,
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;
    use std::sync::Arc;
    use time::{Duration, OffsetDateTime};
    use tokeira_kernel::{LoadedRun, StartRequest, WorkflowTaskCompletedRequest};
    use tokeira_storage::{CommitResult, InMemoryStore, RunRepository};
    use tokeira_types::{
        ExecutionRef, Memo, NamespaceId, QueueKey, RequestContext, RequestId, RunId, RunKey,
        SearchAttributes, TaskKind, TaskQueueName, WorkerIdentity, WorkflowId, WorkflowType,
    };
    use tokio::sync::oneshot;

    use crate::{
        InMemoryBroker, LaneConfig, TimerScannerConfig, TokeiraRuntime,
        WorkflowTimeoutScannerConfig,
    };

    fn make_runtime(store: Arc<InMemoryStore>) -> TokeiraRuntime<InMemoryStore> {
        TokeiraRuntime::new(
            store,
            1,
            LaneConfig::default(),
            TimerScannerConfig::default(),
            WorkflowTimeoutScannerConfig::default(),
        )
    }

    fn start_request(ns: NamespaceId, wf_id: &str) -> StartRequest {
        let run_id = RunId::new();
        StartRequest {
            advice_policy: tokeira_kernel::ContinueAsNewAdvicePolicy::V1_31_0,
            initiator: None,
            run_key: RunKey::new(),
            namespace_id: ns,
            workflow_id: WorkflowId(wf_id.into()),
            run_id,
            workflow_type: WorkflowType("wf".into()),
            task_queue: TaskQueueName("q".into()),
            deployment: None,
            build_id: None,
            versioning_override: None,
            workflow_start_delay: None,
            client_cron_schedule: None,
            completion_callbacks: Vec::new(),
            user_metadata: None,
            links: Vec::new(),
            on_conflict_options: None,
            priority: None,
            input: Payloads::default(),
            header: None,
            memo: Memo::default(),
            search_attributes: SearchAttributes::default(),
            workflow_execution_timeout: None,
            workflow_run_timeout: None,
            workflow_task_timeout: Duration::seconds(10),
            retry_policy: None,
            conflict_policy: tokeira_kernel::WorkflowIdConflictPolicy::Fail,
            reuse_policy: tokeira_kernel::WorkflowIdReusePolicy::AllowDuplicate,
            attempt: 1,
            continued_execution_run_id: None,
            first_execution_run_id: None,
            parent_run_key: None,
            parent_workflow_id: None,
            parent_run_id: None,
            parent_namespace_id: None,
            parent_namespace_name: None,
            parent_initiated_event_id: 0,
            root_workflow_id: None,
            root_run_id: None,
            original_execution_run_id: Some(run_id),
            continued_failure: None,
            last_completion_result: None,
            first_run_started_at: None,
            request: RequestContext {
                request_id: RequestId(format!("req-{wf_id}")),
                caller_identity: None,
                principal: None,
                received_at: OffsetDateTime::now_utc(),
            },
            now: OffsetDateTime::now_utc(),
            cron_schedule: None,
            eager_execution_accepted: false,
            reserved_poller_identity: None,
            inherited_versioning_info: None,
        }
    }

    fn exec_ref(ns: NamespaceId, wf_id: &str) -> ExecutionRef {
        ExecutionRef {
            namespace_id: ns,
            workflow_id: WorkflowId(wf_id.into()),
            run_id: None,
        }
    }

    fn queue_for(ns: NamespaceId) -> QueueKey {
        QueueKey {
            namespace_id: ns,
            task_queue: TaskQueueName("q".into()),
            task_kind: TaskKind::Workflow,
            deployment: None,
            build_id: None,
        }
    }

    // ── Property 1: Query dispatch produces no transitions
    // Feature: runtime-query-dispatch
    // Validates: Requirements 1.4, 1.5, 5.3, 7.1
    #[tokio::test]
    async fn property_query_produces_no_transitions() {
        let store = Arc::new(InMemoryStore::default());
        let runtime = make_runtime(store.clone());
        let ns = NamespaceId::new();
        let req = start_request(ns, "p1");
        let run_key = match runtime.start_workflow(req).await.unwrap() {
            CommitResult::Applied { new_state } => new_state.run_key,
            other => panic!("unexpected: {other:?}"),
        };

        quiesce_workflow(&runtime, ns).await;

        let before = match store.load_run(run_key).await.unwrap() {
            LoadedRun::Existing(s) => s,
            _ => panic!("missing"),
        };

        // Dispatch query — answer it immediately so it
        // doesn't timeout.
        let broker = runtime.broker();
        let q = queue_for(ns);
        let worker = tokio::spawn(async move {
            let task = broker
                .poll_query_task(
                    &q,
                    &WorkerIdentity("w".into()),
                    std::time::Duration::from_millis(50),
                )
                .await
                .unwrap();
            let _ = task.response_tx.send(QueryResult::Completed {
                result: Payloads::default(),
            });
        });

        let _ = runtime
            .query_workflow(
                exec_ref(ns, "p1"),
                "check".into(),
                Payloads::default(),
                Duration::milliseconds(100),
            )
            .await
            .unwrap();
        worker.await.unwrap();

        let after = match store.load_run(run_key).await.unwrap() {
            LoadedRun::Existing(s) => s,
            _ => panic!("missing"),
        };

        assert_eq!(before.transition_seq, after.transition_seq);
        assert_eq!(before.last_event_id, after.last_event_id);
    }

    // ── Property 4: Query result round-trip
    // Feature: runtime-query-dispatch
    // Validates: Requirements 4.3, 4.4, 4.5
    proptest! {
        #![proptest_config(ProptestConfig::with_cases(100))]

        #[test]
        fn property_query_result_round_trip(
            is_completed in any::<bool>(),
            data in "[a-z]{1,8}",
        ) {
            let rt = tokio::runtime::Runtime::new().unwrap();
            rt.block_on(async move {
                let (tx, rx) = oneshot::channel();
                let sent = if is_completed {
                    QueryResult::Completed {
                        result: Payloads(vec![
                            tokeira_types::Payload {
                                data: data.as_bytes().to_vec(),
                                metadata: Default::default(),
                                external_payloads: Vec::new(),
                            },
                        ]),
                    }
                } else {
                    QueryResult::Failed {
                        message: data.clone(),
                        failure: None,
                    }
                };
                tx.send(sent.clone()).unwrap();
                let received = rx.await.unwrap();
                prop_assert_eq!(received, sent);
                Ok::<(), proptest::test_runner::TestCaseError>(())
            })?;
        }
    }

    // ── Property 2: QueryTask carries correct metadata
    // Feature: runtime-query-dispatch
    // Validates: Requirements 2.1, 2.2
    #[tokio::test]
    async fn property_query_task_carries_correct_metadata() {
        let store = Arc::new(InMemoryStore::default());
        let runtime = make_runtime(store.clone());
        let ns = NamespaceId::new();
        let req = start_request(ns, "p2");
        let run_key = match runtime.start_workflow(req).await.unwrap() {
            CommitResult::Applied { new_state } => new_state.run_key,
            other => panic!("unexpected: {other:?}"),
        };
        quiesce_workflow(&runtime, ns).await;

        let broker = runtime.broker();
        let q = queue_for(ns);
        let worker = tokio::spawn(async move {
            let task = broker
                .poll_query_task(
                    &q,
                    &WorkerIdentity("w".into()),
                    std::time::Duration::from_millis(50),
                )
                .await
                .unwrap();
            assert_eq!(task.run_key, run_key);
            assert_eq!(task.query_type, "my-query");
            assert_eq!(task.queue.namespace_id, ns);
            assert_eq!(task.queue.task_kind, TaskKind::Workflow);
            let _ = task.response_tx.send(QueryResult::Completed {
                result: Payloads::default(),
            });
        });

        let _ = runtime
            .query_workflow(
                exec_ref(ns, "p2"),
                "my-query".into(),
                Payloads::default(),
                Duration::milliseconds(100),
            )
            .await
            .unwrap();
        worker.await.unwrap();
    }

    #[tokio::test]
    async fn quiescent_query_is_delivered_by_workflow_task_poll() {
        let store = Arc::new(InMemoryStore::default());
        let runtime = Arc::new(make_runtime(store.clone()));
        let ns = NamespaceId::new();
        let req = start_request(ns, "poll-query");
        let run_key = match runtime.start_workflow(req).await.unwrap() {
            CommitResult::Applied { new_state } => new_state.run_key,
            other => panic!("unexpected: {other:?}"),
        };
        quiesce_workflow(runtime.as_ref(), ns).await;

        let worker_runtime = runtime.clone();
        let queue = queue_for(ns);
        let worker = tokio::spawn(async move {
            match worker_runtime
                .poll_workflow_activation(
                    queue,
                    None,
                    WorkerIdentity("w".into()),
                    std::time::Duration::from_millis(100),
                )
                .await
                .unwrap()
                .expect("workflow poll should deliver the query")
            {
                crate::WorkflowActivation::QueryTask(task) => {
                    assert_eq!(task.run_key, run_key);
                    assert_eq!(task.query_type, "direct-query");
                    let _ = task.response_tx.send(QueryResult::Completed {
                        result: Payloads::default(),
                    });
                }
                other => panic!("unexpected activation: {other:?}"),
            }
        });

        let result = runtime
            .query_workflow(
                exec_ref(ns, "poll-query"),
                "direct-query".into(),
                Payloads::default(),
                Duration::milliseconds(200),
            )
            .await
            .unwrap();
        worker.await.unwrap();

        assert!(matches!(result, QueryResult::Completed { .. }));
    }

    // ── Property 3: Sticky affinity correctly reflected
    // Feature: runtime-query-dispatch
    // Validates: Requirements 3.1, 3.2, 3.3
    #[tokio::test]
    async fn property_sticky_affinity_reflected_on_query() {
        let store = Arc::new(InMemoryStore::default());
        let runtime = make_runtime(store.clone());
        let ns = NamespaceId::new();
        let req = start_request(ns, "p3");
        let _ = runtime.start_workflow(req).await.unwrap();
        quiesce_workflow(&runtime, ns).await;

        // Completing with sticky attrs keeps worker "w" as the query affinity target.
        // The query should carry that sticky hint.
        let broker = runtime.broker();
        let q = QueueKey {
            task_queue: TaskQueueName("sticky-q".into()),
            ..queue_for(ns)
        };
        assert!(
            broker
                .poll_workflow_activation(
                    &q,
                    None,
                    &WorkerIdentity("w".into()),
                    std::time::Duration::ZERO,
                )
                .await
                .unwrap()
                .is_none()
        );
        let b1 = broker.clone();
        let q1 = q.clone();
        let worker = tokio::spawn(async move {
            let activation = b1
                .poll_workflow_activation(
                    &q1,
                    None,
                    &WorkerIdentity("w".into()),
                    std::time::Duration::from_millis(50),
                )
                .await
                .unwrap()
                .expect("sticky poll should receive the query");
            let crate::WorkflowPollResult::Query(task) = activation else {
                panic!("expected a query activation");
            };
            assert_eq!(task.sticky_preferred, Some(WorkerIdentity("w".into())));
            let _ = task.response_tx.send(QueryResult::Completed {
                result: Payloads::default(),
            });
        });

        let _ = runtime
            .query_workflow(
                exec_ref(ns, "p3"),
                "check".into(),
                Payloads::default(),
                Duration::milliseconds(100),
            )
            .await
            .unwrap();
        worker.await.unwrap();
    }

    // ── Property 5: Timeout enforcement
    // Feature: runtime-query-dispatch
    // Validates: Requirements 5.1, 5.2, 8.2
    #[tokio::test]
    async fn property_query_timeout_enforcement() {
        let store = Arc::new(InMemoryStore::default());
        let runtime = make_runtime(store.clone());
        let ns = NamespaceId::new();
        let req = start_request(ns, "p5");
        let _ = runtime.start_workflow(req).await.unwrap();
        quiesce_workflow(&runtime, ns).await;

        let err = runtime
            .query_workflow(
                exec_ref(ns, "p5"),
                "slow".into(),
                Payloads::default(),
                Duration::milliseconds(10),
            )
            .await
            .expect_err("should timeout");
        assert!(err.to_string().contains("timed out"));
    }

    // ── Property 6: Concurrent queries independent
    // Feature: runtime-query-dispatch
    // Validates: Requirements 6.1, 6.2, 6.3
    #[tokio::test]
    async fn property_concurrent_queries_independent() {
        let store = Arc::new(InMemoryStore::default());
        let runtime = Arc::new(make_runtime(store.clone()));
        let ns = NamespaceId::new();
        let req = start_request(ns, "p6");
        let _ = runtime.start_workflow(req).await.unwrap();
        quiesce_workflow(runtime.as_ref(), ns).await;

        let broker = runtime.broker();
        let q = queue_for(ns);

        // Spawn a worker that answers 2 queries.
        let worker = tokio::spawn(async move {
            for _ in 0..2 {
                let task = broker
                    .poll_query_task(
                        &q,
                        &WorkerIdentity("w".into()),
                        std::time::Duration::from_millis(100),
                    )
                    .await
                    .unwrap();
                let _ = task.response_tx.send(QueryResult::Completed {
                    result: Payloads::default(),
                });
            }
        });

        let r1 = runtime.clone();
        let h1 = tokio::spawn(async move {
            r1.query_workflow(
                exec_ref(ns, "p6"),
                "q1".into(),
                Payloads::default(),
                Duration::milliseconds(200),
            )
            .await
        });

        let r2 = runtime.clone();
        let h2 = tokio::spawn(async move {
            r2.query_workflow(
                exec_ref(ns, "p6"),
                "q2".into(),
                Payloads::default(),
                Duration::milliseconds(200),
            )
            .await
        });

        let res1 = h1.await.unwrap().unwrap();
        let res2 = h2.await.unwrap().unwrap();
        worker.await.unwrap();

        assert!(matches!(res1, QueryResult::Completed { .. }));
        assert!(matches!(res2, QueryResult::Completed { .. }));
    }

    // ── Property 7: Query tasks bypass dedup
    // Feature: runtime-query-dispatch
    // Validates: Requirements 6.4, 7.2
    proptest! {
        #![proptest_config(ProptestConfig::with_cases(100))]

        #[test]
        fn property_query_tasks_bypass_dedup(
            n in 2usize..6,
        ) {
            let rt = tokio::runtime::Runtime::new().unwrap();
            rt.block_on(async move {
                let broker = InMemoryBroker::default();
                let queue = queue_for(NamespaceId::new());
                let run_key = RunKey::new();

                for i in 0..n {
                    let (tx, _rx) = oneshot::channel();
                    broker
                        .publish_query_task(QueryTask {
                            priority_key: 0,
                            run_key,
                            query_type: format!("q{i}"),
                            query_args: Payloads::default(),
                            queue: queue.clone(),
                            origin: WorkerTaskOrigin::from_queue_key(
                                &queue,
                                queue.task_queue.clone(),
                                tokeira_types::WorkerTaskClass::Query,
                            ),
                            sticky_preferred: None,
                            sticky_queue: None,
                            sticky_deadline: None,
                            deadline: OffsetDateTime::now_utc() + Duration::minutes(1),
                            response_tx: tx,
                        })
                        .await;
                }

                let mut delivered = 0;
                for _ in 0..n {
                    if broker
                        .poll_query_task(
                            &queue,
                            &WorkerIdentity("w".into()),
                            std::time::Duration::from_millis(5),
                        )
                        .await
                        .is_some()
                    {
                        delivered += 1;
                    }
                }
                prop_assert_eq!(delivered, n);
                Ok::<(), proptest::test_runner::TestCaseError>(())
            })?;
        }
    }

    // ── Property 8: Queries to closed executions not
    //    rejected at dispatch
    // Feature: runtime-query-dispatch
    // Validates: Requirements 8.1, 8.3, 8.4
    #[tokio::test]
    async fn property_closed_execution_query_dispatches() {
        let store = Arc::new(InMemoryStore::default());
        let runtime = Arc::new(make_runtime(store.clone()));
        let ns = NamespaceId::new();
        let req = start_request(ns, "p8");
        let run_key = match runtime.start_workflow(req).await.unwrap() {
            CommitResult::Applied { new_state } => new_state.run_key,
            other => panic!("unexpected: {other:?}"),
        };
        quiesce_workflow(runtime.as_ref(), ns).await;

        let run_id = match store.load_run(run_key).await.unwrap() {
            LoadedRun::Existing(s) => s.run_id,
            _ => panic!("missing"),
        };

        // Terminate the workflow.
        let _ = runtime
            .terminate_workflow(
                ExecutionRef {
                    namespace_id: ns,
                    workflow_id: WorkflowId("p8".into()),
                    run_id: Some(run_id),
                },
                tokeira_kernel::TerminateRequest {
                    first_execution_run_id: None,
                    reason: "done".into(),
                    details: None,
                    identity: "test".into(),
                    links: Vec::new(),
                    request: RequestContext {
                        request_id: RequestId("term".into()),
                        caller_identity: None,
                        principal: None,
                        received_at: OffsetDateTime::now_utc(),
                    },
                    now: OffsetDateTime::now_utc(),
                },
            )
            .await
            .unwrap();

        // Query with explicit run_id should still dispatch.
        let broker = runtime.broker();
        let q = queue_for(ns);
        let worker = tokio::spawn(async move {
            let task = broker
                .poll_query_task(
                    &q,
                    &WorkerIdentity("w".into()),
                    std::time::Duration::from_millis(50),
                )
                .await
                .unwrap();
            let _ = task.response_tx.send(QueryResult::Failed {
                message: "closed".into(),
                failure: None,
            });
        });

        let result = runtime
            .query_workflow(
                ExecutionRef {
                    namespace_id: ns,
                    workflow_id: WorkflowId("p8".into()),
                    run_id: Some(run_id),
                },
                "check".into(),
                Payloads::default(),
                Duration::milliseconds(100),
            )
            .await
            .unwrap();
        worker.await.unwrap();

        assert_eq!(
            result,
            QueryResult::Failed {
                message: "closed".into(),
                failure: None,
            }
        );
    }

    async fn quiesce_workflow(runtime: &TokeiraRuntime<InMemoryStore>, ns: NamespaceId) {
        let started = runtime
            .poll_workflow_task(
                queue_for(ns),
                WorkerIdentity("w".into()),
                std::time::Duration::from_millis(50),
            )
            .await
            .unwrap()
            .expect("initial workflow task should be available");
        let _ = runtime
            .complete_workflow_task(WorkflowTaskCompletedRequest {
                client_discards_speculative_with_events: false,
                token: started.token,
                identity: WorkerIdentity("w".into()),
                sdk_metadata: None,
                metering_metadata: None,
                worker_version: None,
                versioning_behavior: tokeira_kernel::VersioningBehavior::Unspecified,
                deployment_version: None,
                worker_deployment_name: None,
                sticky: Some(tokeira_kernel::StickySpec {
                    legacy_deployment: false,
                    queue: tokeira_types::TaskQueueName("sticky-q".into()),
                    schedule_to_start_timeout: time::Duration::seconds(30),
                }),
                commands: Vec::new(),
                eager_activities: Default::default(),
                inline_workflow_task: None,
                heartbeat: Default::default(),
                force_new_workflow_task: false,
                limits: Default::default(),
                delivered_update_ids: Vec::new(),
                request: tokeira_types::RequestContext::unattributed(
                    time::OffsetDateTime::UNIX_EPOCH,
                ),
                now: OffsetDateTime::now_utc(),
                command_annotations: Default::default(),
                command_sizes: Vec::new(),
            })
            .await
            .unwrap();
    }
}
