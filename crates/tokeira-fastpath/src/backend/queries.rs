//! Queries: what a client asks a workflow's code.
//!
//! A query changes nothing that is stored, and what it needs of the run is in memory. So it takes
//! no lock, and it is answered also while the store can't be reached. Only a worker that has the
//! run in its cache and stays silent costs the run its stickiness.
//!
//! If no worker has a workflow task of the run, the query goes to a worker at once. Otherwise it
//! waits in a buffer, because events may have come before it. A worker then answers it together
//! with the task, or it goes to a worker after that
//! (`service/history/api/queryworkflow/api.go @ v1.32.0`).

use std::{
    ops::ControlFlow,
    sync::Weak,
    time::{Duration, Instant as StdInstant},
};

use anyhow::{Result, anyhow};
use time::OffsetDateTime;
use tokeira_chasm::ExecutionKey;
use tokeira_kernel::{Reject, WORKFLOW_START_DELAY_TIMER_ID, WorkflowState};
use tokeira_proto::enums::QueryRejectCondition;
use tokeira_runtime::{
    BufferedQuery, BufferedQueryCleared, BufferedQueryRegistry, ConsistentQueryBufferExceeded,
    KernelRejected, NoRecentQueryPoller, QueryAnswers, QueryResult, QueryTask, QueryTimedOut,
    WorkflowNotReady, decisions::rejects_query,
};
use tokeira_types::{
    ExecutionStatus, Payloads, QueueKey, RunKey, StickyAffinity, TaskKind, Uuid, WorkerTaskClass,
    WorkerTaskOrigin,
};
use tokio::{
    sync::oneshot,
    time::{Instant, timeout_at},
};

use super::{Arc, FastPath, polls::sticky_of};
use crate::matching::queue_id;

/// From this attempt of a workflow task on, queries of its run fail at once
/// (`failQueryWorkflowTaskAttemptCount`, `queryworkflow/api.go:31 @ v1.32.0`).
const FAILING_ATTEMPT: u32 = 3;

/// Matching says so long before a query's end that no worker has polled for a while
/// (`returnEmptyTaskTimeBudget`, `physical_task_queue_manager.go:41 @ v1.32.0`).
const LAST_CALL: Duration = Duration::from_secs(1);

/// A query on its way to a worker, with the run as it was when the query went out.
#[derive(Debug)]
struct DirectQuery {
    run_key: RunKey,
    /// Only a run that was running loses its stickiness to a silent worker.
    running: bool,
    /// The run's normal queue.
    queue: QueueKey,
    /// The worker that has the run in its cache. It gets the query first.
    sticky: Option<StickyAffinity>,
    priority_key: i32,
    /// The event that the worker must have seen.
    barrier: i64,
    query_type: String,
    query_args: Payloads,
    /// The caller's deadline.
    deadline: OffsetDateTime,
}

/// How the offer of a query to one queue has ended.
enum Offer {
    Answered(QueryResult),
    /// There was no answer in time, or the queue was unloaded.
    Unanswered,
    /// Nobody has taken it, and no worker has polled the queue lately.
    NoPoller,
}

/// A run that a query may ask, and whether the query has to wait there for a workflow task.
struct Queried {
    state: WorkflowState,
    waits: bool,
}

/// The place of a query in the buffer of its run. The query leaves it when its call ends, however
/// that is. The buffer is small, so a query whose client has gone would block the next one.
struct BufferSlot<'a> {
    queries: &'a BufferedQueryRegistry,
    run_key: RunKey,
    query_id: &'a str,
}

impl Drop for BufferSlot<'_> {
    fn drop(&mut self) {
        self.queries.remove(self.run_key, self.query_id);
    }
}

/// Wait for the answer to a query. If its sender is gone, nobody will answer it any more, and the
/// client can ask again.
async fn answered_by(
    ends: Instant,
    answer: oneshot::Receiver<Result<QueryResult>>,
) -> Result<QueryResult> {
    match timeout_at(ends, answer).await {
        Ok(Ok(answer)) => answer,
        Ok(Err(_)) => Err(BufferedQueryCleared.into()),
        Err(_) => Err(QueryTimedOut.into()),
    }
}

impl FastPath {
    /// Ask a workflow's code, and wait for `timeout` at most.
    pub async fn query(
        self: &Arc<Self>,
        run_key: RunKey,
        query_type: String,
        query_args: Payloads,
        condition: QueryRejectCondition,
        timeout: Duration,
    ) -> Result<QueryResult> {
        let ends = Instant::now() + timeout;
        let key = timeout_at(ends, self.key_of(run_key)).await;
        let key = key.map_err(|_| QueryTimedOut)??;
        let deadline = time::Duration::try_from(timeout)
            .ok()
            .and_then(|timeout| self.now().checked_add(timeout))
            .ok_or_else(|| anyhow!("a query can't wait for {timeout:?}"))?;
        let Queried { state, waits } = match self.queried(&key, deadline, condition).await? {
            ControlFlow::Break(rejected) => return Ok(rejected),
            ControlFlow::Continue(run) => run,
        };
        let (response_tx, response_rx) = oneshot::channel();
        let query_id = Uuid::new_v4().to_string();
        let query = BufferedQuery {
            query_id: query_id.clone(),
            query_type,
            query_args,
            required_barrier: state.last_event_id,
            enqueued_at: StdInstant::now(),
            deadline,
            response_tx,
        };
        if !waits {
            self.dispatch_query(&state, query);
            return answered_by(ends, response_rx).await;
        }
        self.queries
            .buffer(run_key, query)
            .map_err(|_| ConsistentQueryBufferExceeded)?;
        let _slot = BufferSlot {
            queries: &self.queries,
            run_key,
            query_id: &query_id,
        };
        // The task may have ended before the query was in the buffer, and then nobody has seen it
        // there. So the run is read again. If the query needn't wait any more, it is treated as one
        // that comes now. It isn't rejected for a close that it has met only here
        // (`queryworkflow/api.go:211-260 @ v1.32.0`).
        let again = self
            .queried(&key, deadline, QueryRejectCondition::None)
            .await;
        if !matches!(&again, Ok(ControlFlow::Continue(run)) if run.waits)
            // If it isn't there now, the change that ended the task has sent it on its way.
            && let Some(query) = self.queries.remove(run_key, &query_id)
        {
            match again? {
                ControlFlow::Break(rejected) => return Ok(rejected),
                ControlFlow::Continue(run) => self.dispatch_query(&run.state, query),
            }
        }
        answered_by(ends, response_rx).await
    }

    /// The run `key` as a query meets it, or the query's rejection, in the order in which v1.32.0
    /// looks (`queryworkflow/api.go:88-183 @ v1.32.0`).
    async fn queried(
        &self,
        key: &ExecutionKey,
        deadline: OffsetDateTime,
        condition: QueryRejectCondition,
    ) -> Result<ControlFlow<QueryResult, Queried>> {
        let state = self.state(key).await?;
        if rejects_query(state.status, condition) {
            return Ok(ControlFlow::Break(QueryResult::Rejected {
                status: state.status,
            }));
        }
        let not_ready = |message| Err(WorkflowNotReady { message }.into());
        let seen_by_a_worker = state.previous_started_event_id > 0;
        if !seen_by_a_worker {
            if !state.is_open() {
                return not_ready("Workflow execution closed before WorkflowTaskStarted event");
            }
            let starts_too_late = state.pending_workflow_task.is_none()
                && state
                    .timers
                    .get(WORKFLOW_START_DELAY_TIMER_ID)
                    .is_some_and(|delay| deadline < delay.fire_at);
            if starts_too_late {
                return not_ready("Workflow task is not scheduled yet.");
            }
        }
        if state.workflow_task_attempt >= FAILING_ATTEMPT {
            return not_ready("Unable to query workflow due to Workflow Task in failed state.");
        }
        let waits = !seen_by_a_worker || (state.is_open() && state.pending_workflow_task.is_some());
        Ok(ControlFlow::Continue(Queried { state, waits }))
    }

    /// Go on with the buffered queries of a run that has come to be in `state`
    /// ([`BufferedQueryRegistry::settle`]). `answers` are a worker's. If the run has no workflow
    /// task any more, the other queries go to a worker without one.
    pub(super) fn settle_queries(
        self: &Arc<Self>,
        state: &WorkflowState,
        answers: Option<&QueryAnswers>,
    ) {
        for query in self.queries.settle(state, answers) {
            self.dispatch_query(state, query);
        }
    }

    /// Have a worker answer `query`. This doesn't wait for it.
    fn dispatch_query(self: &Arc<Self>, state: &WorkflowState, query: BufferedQuery) {
        let direct = DirectQuery {
            run_key: state.run_key,
            running: state.status == ExecutionStatus::Running,
            queue: QueueKey {
                namespace_id: state.namespace_id,
                task_queue: state.task_queue.clone(),
                task_kind: TaskKind::Workflow,
                deployment: state.deployment.clone(),
                build_id: state.build_id.clone(),
            },
            sticky: sticky_of(state).cloned(),
            priority_key: state.priority.as_ref().map_or(0, |it| it.priority_key),
            barrier: query.required_barrier,
            query_type: query.query_type,
            query_args: query.query_args,
            deadline: query.deadline,
        };
        let mut response_tx = query.response_tx;
        // A query can last longer than the fast path, and must not keep it alive.
        let fast = Arc::downgrade(self);
        tokio::spawn(async move {
            // The offer to the workers ends with the client that has asked.
            let answer = tokio::select! {
                answer = ask_workers(&fast, direct) => answer,
                () = response_tx.closed() => None,
            };
            if let Some(answer) = answer {
                let _ = response_tx.send(answer);
            }
        });
    }
}

/// Ask the workers of a run, the sticky one first (`queryDirectlyThroughMatching`,
/// `queryworkflow/api.go:315-416 @ v1.32.0`). `None` if nobody is left to answer.
///
/// The sticky worker has the run in its cache, so it gets no history with the query. It has its
/// usual time to take a task, and not the caller's, so that a silent worker is found out even if
/// the caller has little time. Then the run stops being sticky, and the query goes to the normal
/// queue. If the worker says that the query has failed, that is an answer.
async fn ask_workers(fast: &Weak<FastPath>, query: DirectQuery) -> Option<Result<QueryResult>> {
    if let Some(sticky) = &query.sticky {
        let window = sticky.schedule_to_start_timeout;
        match offer(fast, &query, Some(sticky), window).await? {
            Offer::Answered(result) => return Some(Ok(result)),
            Offer::NoPoller => return Some(Err(NoRecentQueryPoller.into())),
            Offer::Unanswered => {}
        }
        if query.running
            && let Err(error) = fast.upgrade()?.reset_sticky_task_queue(query.run_key).await
            // A run that has closed has no stickiness.
            && !matches!(error.downcast_ref(), Some(KernelRejected(Reject::RunClosed(_))))
        {
            return Some(Err(error));
        }
    }
    let left = query.deadline - fast.upgrade()?.now();
    match offer(fast, &query, None, left).await? {
        Offer::Answered(result) => Some(Ok(result)),
        Offer::NoPoller => Some(Err(NoRecentQueryPoller.into())),
        Offer::Unanswered if query.deadline <= fast.upgrade()?.now() => {
            Some(Err(QueryTimedOut.into()))
        }
        // The edge had it for a worker, and couldn't read the run.
        Offer::Unanswered => None,
    }
}

/// Offer `query` to one queue for `window`: to that of the `sticky` worker, or else to the run's
/// normal one. A sticky queue without a worker isn't asked at all.
///
/// If a worker neither has the query nor has polled lately, that is known a second before the end
/// (`syncOfferTask`, `pri_matcher.go:452-479 @ v1.32.0`).
async fn offer(
    fast: &Weak<FastPath>,
    query: &DirectQuery,
    sticky: Option<&StickyAffinity>,
    window: time::Duration,
) -> Option<Offer> {
    let mut id = queue_id(&query.queue);
    if let Some(sticky) = sticky {
        id.1.clone_from(&sticky.sticky_queue.0);
    }
    let ends = Instant::now() + Duration::try_from(window).unwrap_or_default();
    let (response_tx, mut response_rx) = oneshot::channel();
    let offered = {
        let fast = fast.upgrade()?;
        if sticky.is_some() && !fast.matching.has_poller(&id) {
            return Some(Offer::Unanswered);
        }
        let task = QueryTask {
            priority_key: query.priority_key,
            run_key: query.run_key,
            required_barrier: query.barrier,
            query_type: query.query_type.clone(),
            query_args: query.query_args.clone(),
            origin: WorkerTaskOrigin::from_queue_key(
                &query.queue,
                query.queue.task_queue.clone(),
                WorkerTaskClass::Query,
            ),
            queue: query.queue.clone(),
            sticky_preferred: sticky.map(|sticky| sticky.worker_identity.clone()),
            sticky_queue: sticky.map(|sticky| sticky.sticky_queue.clone()),
            deadline: fast.now() + window,
            // The edge reads the run from the memory that the query was decided by. So there is
            // nothing to report but the answer.
            claim: None,
            response_tx,
        };
        fast.matching.push_query(&id, task)
    };
    let last_call = ends.checked_sub(LAST_CALL).unwrap_or(ends);
    match timeout_at(last_call, &mut response_rx).await {
        Ok(Ok(result)) => return Some(Offer::Answered(result)),
        Ok(Err(_)) => return Some(Offer::Unanswered),
        Err(_) => {}
    }
    if !offered.is_taken() && fast.upgrade()?.matching.unpolled(&id) {
        return Some(Offer::NoPoller);
    }
    Some(match timeout_at(ends, &mut response_rx).await {
        Ok(Ok(result)) => Offer::Answered(result),
        Ok(Err(_)) | Err(_) => Offer::Unanswered,
    })
}
