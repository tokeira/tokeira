//! Run-local buffering for consistent queries.
//!
//! Query correctness is enforced here, not in the broker. A query is attached
//! to a run-local barrier representing the last write the caller must observe;
//! it only becomes eligible for delivery once the runtime can prove that the
//! run has advanced far enough. This avoids the older transport-level failure
//! mode where queries could sit beside workflow tasks and observe stale state.
//!
//! A query stays here until its caller is answered or gone. A workflow task
//! carries a copy of it, so a lost task or a lost reply takes no query along.
//! The run's lane settles the run's queries after each commit
//! (`BufferedQueryRegistry::settle`). No caller of the runtime does, since a
//! caller can leave while the commit is still being written.
//!
//! The barrier-release condition: a buffered query with `required_barrier = B`
//! is released by a commit that leaves the run without a workflow task and its
//! `last_event_id` at `B` or later.

use std::{
    collections::{HashMap, VecDeque},
    sync::{Arc, Mutex},
    time::Instant,
};

use tokeira_kernel::WorkflowState;
use tokeira_types::{Payloads, RunId, RunKey};
use tokio::sync::oneshot;

use crate::QueryResult;
use tokeira_observability::QueryBufferOutcomeLabel;

/// Per-run consistent-query buffer capacity — v1.31.0's
/// `history.MaxBufferedQueryCount` default of **1**
/// (`len(queryReg.GetBufferedIDs()) >= MaxBufferedQueryCount()` →
/// `ErrConsistentQueryBufferExceeded`, queryworkflow/api.go:191-194 +
/// constants.go:2477-2480 @ v1.31.0). The corpus overflows a two-query race and
/// asserts exactly one gets the buffer-full ResourceExhausted
/// (`TestSpeculativeWorkflowTask_QueryFailureClearsWFContext`).
const MAX_BUFFERED_QUERIES_PER_RUN: usize = 1;

/// A worker's answers to the queries that its workflow task carried, by query ID.
pub type QueryAnswers = HashMap<String, QueryResult>;

/// Buffered query plus the consistency barrier it must observe before a worker
/// is allowed to evaluate it.
#[derive(Debug)]
pub struct BufferedQuery {
    pub query_id: String,
    pub query_type: String,
    pub query_args: Payloads,
    pub required_barrier: i64,
    pub enqueued_at: Instant,
    /// Caller-facing deadline preserved if the query is later unblocked.
    pub deadline: time::OffsetDateTime,
    /// A released query can encounter a peer refusal. Its caller must
    /// receive that status just as it would before buffering.
    pub response_tx: oneshot::Sender<anyhow::Result<QueryResult>>,
}

/// Immutable query transport; the sender stays buffered until a worker answers.
#[derive(Clone, Debug)]
pub struct BufferedQueryTransport {
    /// Stable query identity, shared across task delivery attempts.
    pub query_id: String,
    /// Worker query handler name.
    pub query_type: String,
    /// Original query arguments.
    pub query_args: Payloads,
    /// Minimum history boundary the worker must observe.
    pub required_barrier: i64,
}

#[derive(Clone, Debug)]
pub struct BufferedQueryRegistry {
    clock: Arc<dyn tokeira_clock::Clock>,
    inner: Arc<Mutex<HashMap<RunKey, VecDeque<BufferedQuery>>>>,
}

impl Default for BufferedQueryRegistry {
    fn default() -> Self {
        Self::new(tokeira_clock::system_clock())
    }
}

impl BufferedQueryRegistry {
    pub(crate) fn new(clock: Arc<dyn tokeira_clock::Clock>) -> Self {
        Self {
            clock,
            inner: Default::default(),
        }
    }
    /// Buffer a query behind its required barrier.
    ///
    /// Capacity is per run so one hot execution cannot consume unbounded memory
    /// and starve unrelated workflows.
    pub fn buffer(&self, run_key: RunKey, query: BufferedQuery) -> Result<(), BufferedQuery> {
        let mut inner = self.inner.lock().expect("buffered query registry poisoned");
        let queries = inner.entry(run_key).or_default();
        if queries.len() >= MAX_BUFFERED_QUERIES_PER_RUN {
            return Err(query);
        }
        queries.push_back(query);
        Ok(())
    }

    /// Buffer without the capacity gate — test-only, to exercise the
    /// multi-entry drain semantics that a raised `MaxBufferedQueryCount`
    /// (dynamic config in v1.31.0) would reach in production.
    #[cfg(test)]
    fn buffer_unchecked(&self, run_key: RunKey, query: BufferedQuery) {
        self.inner
            .lock()
            .expect("buffered query registry poisoned")
            .entry(run_key)
            .or_default()
            .push_back(query);
    }

    /// Snapshot queries without moving their waiters. Lost responses and failed
    /// starts leave them available to the next delivery attempt (Temporal
    /// recordworkflowtaskstarted/api.go, GetBufferedIDs @ v1.31.0).
    pub fn snapshot(&self, run_key: RunKey) -> Vec<BufferedQueryTransport> {
        self.inner
            .lock()
            .expect("buffered query registry poisoned")
            .get(&run_key)
            .into_iter()
            .flatten()
            .filter(|query| !query.response_tx.is_closed() && query.deadline > self.clock.now())
            .map(|query| BufferedQueryTransport {
                query_id: query.query_id.clone(),
                query_type: query.query_type.clone(),
                query_args: query.query_args.clone(),
                required_barrier: query.required_barrier,
            })
            .collect()
    }

    /// Settle the run's queries after a commit, and return those that a worker is
    /// to get without a workflow task.
    ///
    /// `answers` are the worker's, if the commit ended its task. They go to their
    /// callers first. If no task follows, the other queries wait for nothing any
    /// more (`handleBufferedQueries`,
    /// service/history/api/respondworkflowtaskcompleted/api.go:768,1018-1112
    /// @ v1.32.0). v1.32.0 does this only when a worker completes its task. Here
    /// every commit counts, because a timeout, a termination or a reset can also
    /// leave the run without a task.
    ///
    /// No worker can answer before the run has completed a workflow task
    /// (service/history/api/queryworkflow/api.go:153-183 @ v1.32.0). Until then an
    /// open run's queries wait for its first task. A run that closed before gets no
    /// task any more, so its queries are dropped. That tells their callers to ask
    /// again, and the run's state then answers them.
    pub(crate) fn settle(
        &self,
        committed: &WorkflowState,
        answers: Option<&QueryAnswers>,
    ) -> Vec<BufferedQuery> {
        let run_key = committed.run_key;
        for (query_id, answer) in answers.into_iter().flatten() {
            if let Some(query) = self.remove(run_key, query_id) {
                let _ = query.response_tx.send(Ok(answer.clone()));
            }
        }
        if committed.pending_workflow_task.is_some() {
            return Vec::new();
        }
        if committed.previous_started_event_id > 0 {
            return self.drain_satisfied(run_key, committed.last_event_id);
        }
        if !committed.is_open() {
            self.drain_all(run_key);
        }
        Vec::new()
    }

    pub fn drain_satisfied(&self, run_key: RunKey, observable_barrier: i64) -> Vec<BufferedQuery> {
        let mut inner = self.inner.lock().expect("buffered query registry poisoned");
        let Some(queries) = inner.get_mut(&run_key) else {
            return Vec::new();
        };

        let mut drained = Vec::new();
        let mut remaining = VecDeque::with_capacity(queries.len());
        while let Some(query) = queries.pop_front() {
            if query.required_barrier <= observable_barrier {
                crate::metrics::record_query_buffer_wait(
                    query.enqueued_at.elapsed(),
                    QueryBufferOutcomeLabel::Released,
                );
                drained.push(query);
            } else {
                remaining.push_back(query);
            }
        }

        if remaining.is_empty() {
            inner.remove(&run_key);
        } else {
            *queries = remaining;
        }
        drained
    }

    pub fn drain_all(&self, run_key: RunKey) -> Vec<BufferedQuery> {
        self.inner
            .lock()
            .expect("buffered query registry poisoned")
            .remove(&run_key)
            .map(|queries| queries.into_iter().collect())
            .unwrap_or_default()
    }

    pub fn remove(&self, run_key: RunKey, query_id: &str) -> Option<BufferedQuery> {
        let mut inner = self.inner.lock().expect("buffered query registry poisoned");
        let queries = inner.get_mut(&run_key)?;
        let idx = queries
            .iter()
            .position(|query| query.query_id == query_id)?;
        let removed = queries.remove(idx);
        if queries.is_empty() {
            inner.remove(&run_key);
        }
        removed
    }

    pub fn has_buffered(&self, run_key: RunKey) -> bool {
        self.inner
            .lock()
            .expect("buffered query registry poisoned")
            .get(&run_key)
            .is_some_and(|queries| !queries.is_empty())
    }

    /// History retries a cleared query with the run ID it resolved before
    /// buffering. After deletion that read finds no run. Return its answer
    /// directly so a successor cannot receive this query
    /// (service/history/api/queryworkflow/api.go:52-73,261-270,
    /// service/history/api/retry_util.go:12-18, service/history/fx.go:264-269,
    /// service/history/deletemanager/delete_manager.go:184-203 @ v1.32.0).
    pub(crate) fn clear_run(&self, run_key: RunKey, run_id: RunId) {
        for query in self.drain_all(run_key) {
            crate::metrics::record_query_buffer_wait(
                query.enqueued_at.elapsed(),
                QueryBufferOutcomeLabel::Failed,
            );
            let _ = query
                .response_tx
                .send(Err(crate::QueriedRunNotFound(run_id).into()));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn query(id: usize, barrier: i64) -> BufferedQuery {
        let (tx, _rx) = oneshot::channel();
        BufferedQuery {
            query_id: format!("q-{id}"),
            query_type: "query".to_string(),
            query_args: Payloads::default(),
            required_barrier: barrier,
            enqueued_at: Instant::now(),
            deadline: time::OffsetDateTime::now_utc() + time::Duration::minutes(1),
            response_tx: tx,
        }
    }

    #[test]
    fn a_task_omits_an_expired_query_even_before_caller_cleanup() {
        let registry = BufferedQueryRegistry::default();
        let run_key = RunKey::new();
        let (tx, _rx) = oneshot::channel();
        let mut waiting = query(1, 1);
        waiting.response_tx = tx;
        waiting.deadline = time::OffsetDateTime::UNIX_EPOCH;
        registry.buffer(run_key, waiting).unwrap();
        assert!(registry.snapshot(run_key).is_empty());
    }

    #[test]
    fn drain_satisfied_only_returns_queries_at_or_below_barrier() {
        let registry = BufferedQueryRegistry::default();
        let run_key = RunKey::new();
        registry.buffer_unchecked(run_key, query(1, 1));
        registry.buffer_unchecked(run_key, query(2, 3));
        registry.buffer_unchecked(run_key, query(3, 2));

        let drained = registry.drain_satisfied(run_key, 2);
        let ids: Vec<_> = drained.into_iter().map(|query| query.query_id).collect();
        assert_eq!(ids, vec!["q-1".to_string(), "q-3".to_string()]);
        assert!(registry.has_buffered(run_key));

        let remaining = registry.drain_satisfied(run_key, 10);
        assert_eq!(remaining.len(), 1);
        assert!(!registry.has_buffered(run_key));
    }

    #[test]
    fn rejects_queries_over_per_run_limit() {
        let registry = BufferedQueryRegistry::default();
        let run_key = RunKey::new();
        for id in 0..MAX_BUFFERED_QUERIES_PER_RUN {
            registry.buffer(run_key, query(id, 0)).unwrap();
        }
        assert!(
            registry
                .buffer(run_key, query(MAX_BUFFERED_QUERIES_PER_RUN, 0))
                .is_err()
        );
    }
}
