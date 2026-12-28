//! A query that waited for a workflow task goes to the workers that serve the run, when
//! the task ends and none follows it.
//!
//! The run belongs to a worker deployment here, whose workers poll the queue of their
//! version. The run's own `deployment` and `build_id` are empty, so they don't name that
//! queue. v1.32.0 routes such a query as it routes any other
//! (`service/history/api/queryworkflow/api.go:242-260,338-348 @ v1.32.0`).

use super::{
    completion_inline_tests::completion,
    discovery_tests,
    start_routing_tests::{Fixture, run_by},
    workflow_task::prepared_tests::GatedDeployments,
    *,
};
use std::sync::atomic::Ordering;
use tokeira_storage::{DeploymentTaskQueueType, InMemoryStore};

const VERSION: Option<&str> = Some("blue");

/// A node over `store`.
fn node(store: &Arc<InMemoryStore>) -> Fixture {
    Fixture::over(store.clone(), store.clone(), system_clock())
}

/// A node whose queue sends its workflow tasks to the current version, and a run whose
/// first task that version has completed.
async fn run_on_the_current_version(
    store: &Arc<InMemoryStore>,
    another_task: bool,
) -> (Fixture, WorkflowState) {
    let f = node(store);
    f.serve(DeploymentTaskQueueType::Workflow).await;
    f.set_current(VERSION).await;
    let run_key = f.start(f.request("queried")).await;
    let first = f.poll_now(VERSION).await.expect("the first workflow task");
    let mut completed = completion(&first, false);
    run_by(&mut completed, "blue");
    completed.force_new_workflow_task = another_task;
    f.runtime.complete_workflow_task(completed).await.unwrap();
    let state = f.state(run_key).await;
    assert_eq!(state.pending_workflow_task.is_some(), another_task);
    (f, state)
}

fn execution(state: &WorkflowState) -> ExecutionRef {
    ExecutionRef {
        namespace_id: state.namespace_id,
        workflow_id: state.workflow_id.clone(),
        run_id: Some(state.run_id),
    }
}

/// Ask the run a query. Once it waits, `end_the_task`, and let a worker of the run's
/// version answer it.
async fn ask_and_answer(
    f: &Fixture,
    state: &WorkflowState,
    end_the_task: impl Future<Output = ()>,
) {
    let answered = QueryResult::Completed {
        result: Payloads(vec![Payload::new(b"state".to_vec())]),
    };
    let query = f.runtime.query_workflow(
        execution(state),
        "state".into(),
        Payloads::default(),
        Duration::seconds(5),
    );
    let worker = async {
        while !f.runtime.buffered_queries().has_buffered(state.run_key) {
            tokio::task::yield_now().await;
        }
        end_the_task.await;
        let query = f
            .runtime
            .broker()
            .poll_query_task(
                &f.of(VERSION),
                &WorkerIdentity("worker".into()),
                std::time::Duration::from_secs(1),
            )
            .await
            .expect("the query reaches a worker of the run's version");
        query.response_tx.send(answered.clone()).unwrap();
    };
    let (answer, ()) = tokio::join!(query, worker);
    assert_eq!(answer.unwrap(), answered);
}

async fn close(f: &Fixture, state: &WorkflowState) {
    let now = f.runtime.clock.now();
    let terminate = TerminateRequest {
        first_execution_run_id: None,
        identity: "operator".into(),
        reason: "close".into(),
        details: None,
        links: Vec::new(),
        request: RequestContext::unattributed(now),
        now,
    };
    f.runtime
        .terminate_workflow(execution(state), terminate)
        .await
        .unwrap();
}

#[tokio::test(start_paused = true)]
async fn a_close_sends_a_waiting_query_to_the_runs_version() {
    let store = Arc::new(InMemoryStore::with_shard_count(8));
    let (f, state) = run_on_the_current_version(&store, true).await;
    ask_and_answer(&f, &state, close(&f, &state)).await;
    discovery_tests::stop(&f.runtime).await;
}

/// A node that has just restarted can't send a query on until it has read which version
/// serves the run. If the read fails, the query's caller is told to ask again. So it is
/// if the node stops meanwhile. Neither the worker whose reply ended the task nor the
/// stop waits for that read.
#[tokio::test(start_paused = true)]
async fn a_waiting_query_without_a_route_is_to_be_asked_again() {
    for stops in [false, true] {
        let store = Arc::new(InMemoryStore::with_shard_count(8));
        let (before, state) = run_on_the_current_version(&store, true).await;
        let task = before.poll_now(VERSION).await.expect("the second task");
        discovery_tests::stop(&before.runtime).await;

        let deployments = GatedDeployments::open(store.clone());
        deployments.closed.store(true, Ordering::SeqCst);
        let after =
            Fixture::with_deployments(store.clone(), store.clone(), system_clock(), deployments);
        let query = after.runtime.query_workflow(
            execution(&state),
            "state".into(),
            Payloads::default(),
            // Longer than the node tries to read the route.
            Duration::minutes(5),
        );
        let end = async {
            while !after.runtime.buffered_queries().has_buffered(state.run_key) {
                tokio::task::yield_now().await;
            }
            let mut completed = completion(&task, false);
            run_by(&mut completed, "blue");
            let replied = tokio::time::Instant::now();
            after
                .runtime
                .complete_workflow_task(completed)
                .await
                .unwrap();
            assert!(replied.elapsed() < std::time::Duration::from_secs(1));
            let ended = tokio::time::Instant::now();
            if stops {
                for _ in 0..100 {
                    tokio::task::yield_now().await;
                }
                discovery_tests::stop(&after.runtime).await;
            }
            ended
        };
        let (answer, ended) = tokio::join!(query, end);
        let error = answer.unwrap_err();
        if stops {
            assert!(error.is::<crate::BufferedQueryCleared>(), "{error:#}");
        } else {
            assert!(
                matches!(
                    error.downcast_ref::<crate::RegistryError>(),
                    Some(
                        crate::RegistryError::RoutingUnavailable
                            | crate::RegistryError::RoutingTimedOut
                    )
                ),
                "{error:#}"
            );
        }
        assert_eq!(ended.elapsed().is_zero(), stops);
        discovery_tests::stop(&after.runtime).await;
    }
}

/// Admit an update, which gets a speculative workflow task.
async fn admit(f: &Fixture, state: &WorkflowState, update_id: &str) {
    f.runtime
        .update_workflow(
            execution(state),
            tokeira_kernel::AdmittedUpdateRequest::new(update_id, "handler", Payloads::default()),
            RequestContext::unattributed(f.runtime.clock.now()),
            Duration::seconds(1),
            UpdateWaitPolicy::Admitted,
            0,
            false,
        )
        .await
        .unwrap();
}

/// Only the run's owner knows which updates it holds. Another node doesn't take a task
/// for a lost one because it holds no request for the task's update.
#[tokio::test(start_paused = true)]
async fn a_node_without_the_run_doesnt_take_its_task_for_a_lost_one() {
    let store = Arc::new(InMemoryStore::with_shard_count(8));
    let (owner, state) = run_on_the_current_version(&store, false).await;
    admit(&owner, &state, "held").await;

    let other = node(&store);
    let home = other.runtime.execution_home(&state);
    other.runtime.shard_owner.write().unwrap().remove(home);
    let query = other.runtime.query_workflow(
        execution(&state),
        "state".into(),
        Payloads::default(),
        Duration::seconds(1),
    );
    let poll = async {
        other
            .runtime
            .broker()
            .poll_query_task(
                &other.of(VERSION),
                &WorkerIdentity("worker".into()),
                std::time::Duration::from_millis(500),
            )
            .await
    };
    let (answer, polled) = tokio::join!(query, poll);
    assert!(polled.is_none(), "the query waits for the update's task");
    assert!(answer.is_err());
    discovery_tests::stop(&other.runtime).await;
    discovery_tests::stop(&owner.runtime).await;
}

#[tokio::test(start_paused = true)]
async fn a_forgotten_task_sends_a_waiting_query_to_the_runs_version() {
    let store = Arc::new(InMemoryStore::with_shard_count(8));
    let (before, state) = run_on_the_current_version(&store, false).await;
    admit(&before, &state, "lost").await;
    let task = before.poll_now(VERSION).await.expect("the update's task");
    discovery_tests::stop(&before.runtime).await;

    let after = node(&store);
    ask_and_answer(&after, &state, async {
        let mut refused = completion(&task, false);
        run_by(&mut refused, "blue");
        refused.commands = vec![WorkflowCommand::CancelTimer {
            timer_id: "unknown".into(),
        }];
        let error = after
            .runtime
            .complete_workflow_task(refused)
            .await
            .unwrap_err();
        assert!(
            matches!(
                error.downcast_ref(),
                Some(crate::KernelRejected(
                    tokeira_kernel::Reject::NoPendingWorkflowTask
                ))
            ),
            "{error:#}"
        );
    })
    .await;
    discovery_tests::stop(&after.runtime).await;
}
