//! Poll-to-completion bridge for in-flight query channels.
//!
//! Bind `(task_token, query_id)` to the original caller so workflow and legacy
//! query replies reach the correct waiter. Direct queries park their sender
//! here. Forwarded buffered queries retain their sender and payload in
//! [`BufferedQueryRegistry`] until answered, so a lost start reply cannot
//! consume the only copy. A replacement attempt retires the old token binding.
//! The registry decides barrier eligibility; this store binds an eligible
//! selection to the task that may answer it.
//!
//! A workflow task is bound by the task it names, not by its exact bytes. The
//! owner binds the query to the bytes it encodes, but a forwarded start's
//! response bytes are encoded on the polling node, and nodes of two releases
//! encode the same task differently: only the newer one writes the workflow
//! and run IDs. Keying on the decoded namespace and token keeps every encoding
//! of one task on one waiter, so a reply always finds its query instead of
//! leaving the caller waiting for its deadline. Bytes that are no workflow
//! task token, such as a legacy query task's, are keyed as they are.
//!
//! No reply comes for many queries: the worker dies, or the caller gives up
//! first. So an entry must go with its caller, as v1.32.0's waiting caller
//! removes its own on every way out
//! (`service/history/api/queryworkflow/api.go:196` and
//! `service/matching/matching_engine.go:1139-1140 @ v1.32.0`). A caller here
//! can't name its entry, whose key is made when a worker takes the query. It
//! holds a `WaitingCaller` instead, whose end removes the entries that no
//! caller waits on any more.

use std::{
    collections::HashMap,
    sync::{Arc, Mutex, MutexGuard},
};

use tokeira_runtime::{BufferedQueryRegistry, QueryResponseSender};
use tokeira_types::{RunKey, WorkflowTaskToken};

pub const LEGACY_QUERY_ID: &str = "__legacy__";

/// How many tasks a caller pays to look at when it leaves, on average.
const TASKS_PER_LEAVING_CALLER: usize = 16;

#[derive(Clone, Default, Debug)]
pub struct PendingQueryStore {
    // A caller's end is seen in `Drop`, which can't wait for an async lock.
    // Nothing awaits while it holds this one.
    inner: Arc<Mutex<PendingQueries>>,
}

#[derive(Debug, Default)]
struct PendingQueries {
    tasks: HashMap<Vec<u8>, HashMap<String, QueryWaiter>>,
    bindings: HashMap<(RunKey, String), Vec<u8>>,
    /// Callers that have left since the last [`Self::sweep`].
    left: usize,
}

impl PendingQueries {
    /// Remove every entry that no caller waits on.
    fn sweep(&mut self) {
        self.left = 0;
        self.tasks.retain(|_, queries| {
            queries.retain(|_, waiter| waiter.is_waiting());
            !queries.is_empty()
        });
        let tasks = &self.tasks;
        self.bindings.retain(|(_, query_id), key| {
            tasks
                .get(key)
                .is_some_and(|queries| queries.contains_key(query_id))
        });
    }
}

/// One caller's wait for the answer to a query. Drop it only after the wait has
/// ended, and with it the receiving end of the answer's channel.
#[derive(Debug)]
pub(crate) struct WaitingCaller {
    store: PendingQueryStore,
}

impl Drop for WaitingCaller {
    fn drop(&mut self) {
        let mut inner = self.store.lock();
        inner.left += 1;
        // A sweep looks at every task, so it waits until enough callers have
        // left to share it. A caller leaves behind two entries at most: its
        // query's, and one that the query had before it left the buffer. So
        // once no caller waits, the last one to leave empties the store.
        if inner.left * TASKS_PER_LEAVING_CALLER >= inner.tasks.len() {
            inner.sweep();
        }
    }
}

#[derive(Debug)]
enum QueryWaiter {
    Direct(QueryResponseSender),
    Buffered {
        registry: BufferedQueryRegistry,
        run: RunKey,
        id: String,
    },
}

impl QueryWaiter {
    /// Whether an answer given to this entry can still reach a caller. A query
    /// that has left the buffer is answered through another entry.
    fn is_waiting(&self) -> bool {
        match self {
            Self::Direct(sender) => !sender.is_closed(),
            Self::Buffered { registry, run, id } => registry.is_waiting(*run, id),
        }
    }

    fn take(self) -> Option<QueryResponseSender> {
        match self {
            Self::Direct(sender) => Some(sender),
            Self::Buffered { registry, run, id } => {
                registry.remove(run, &id).map(|query| query.response_tx)
            }
        }
    }
}

/// The task a token's bytes name, the same for every encoding of it.
///
/// Decision: keying on the decoded task is smaller than making a forwarded
/// start return the owner's bytes. That would need a new field between nodes,
/// which a node of the earlier release neither sends nor reads, so a mixed
/// cluster would still miss. Two encodings of one task always decode alike.
fn waiter_key(token: &[u8]) -> Vec<u8> {
    crate::task_token::decode::<WorkflowTaskToken>(token)
        .ok()
        .and_then(|(task, namespace)| serde_json::to_vec(&(namespace, task)).ok())
        .unwrap_or_else(|| token.to_vec())
}

impl PendingQueryStore {
    pub fn new() -> Self {
        Self::default()
    }

    fn lock(&self) -> MutexGuard<'_, PendingQueries> {
        self.inner.lock().expect("pending query store poisoned")
    }

    #[cfg(test)]
    pub(crate) fn is_empty(&self) -> bool {
        let inner = self.lock();
        inner.tasks.is_empty() && inner.bindings.is_empty()
    }

    /// Note that a caller starts to wait for a query's answer.
    pub(crate) fn waiting_caller(&self) -> WaitingCaller {
        WaitingCaller {
            store: self.clone(),
        }
    }

    pub async fn insert(&self, token: &[u8], query_id: String, tx: QueryResponseSender) {
        let mut inner = self.lock();
        // The caller may have left since the worker took the query. Its sweep
        // is over then, so nothing would remove this entry.
        if tx.is_closed() {
            return;
        }
        inner
            .tasks
            .entry(waiter_key(token))
            .or_default()
            .insert(query_id, QueryWaiter::Direct(tx));
    }

    /// Bind an attempt to a buffered query without consuming its payload or
    /// waiter. A lost task reply can then be retried with the same query ID.
    pub async fn insert_buffered(
        &self,
        token: &[u8],
        query_id: String,
        registry: BufferedQueryRegistry,
        run: RunKey,
    ) {
        let key = waiter_key(token);
        let mut inner = self.lock();
        // As in `insert`: the query's caller may have left already.
        if !registry.is_waiting(run, &query_id) {
            return;
        }
        // Only the current attempt needs a token binding. A late reply for a
        // retired attempt must not consume the current buffered waiter.
        if let Some(old) = inner.bindings.insert((run, query_id.clone()), key.clone())
            && let Some(queries) = inner.tasks.get_mut(&old)
        {
            queries.remove(&query_id);
            if queries.is_empty() {
                inner.tasks.remove(&old);
            }
        }
        inner.tasks.entry(key).or_default().insert(
            query_id.clone(),
            QueryWaiter::Buffered {
                registry,
                run,
                id: query_id,
            },
        );
    }

    pub async fn take(&self, token: &[u8], query_id: &str) -> Option<QueryResponseSender> {
        let key = waiter_key(token);
        let mut inner = self.lock();
        let queries = inner.tasks.get_mut(&key)?;
        let sender = queries.remove(query_id);
        if queries.is_empty() {
            inner.tasks.remove(&key);
        }
        if let Some(QueryWaiter::Buffered { run, id, .. }) = &sender {
            inner.bindings.remove(&(*run, id.clone()));
        }
        sender.and_then(QueryWaiter::take)
    }

    pub async fn drain(&self, token: &[u8]) -> Vec<(String, QueryResponseSender)> {
        let key = waiter_key(token);
        let mut inner = self.lock();
        let queries = inner.tasks.remove(&key).unwrap_or_default();
        queries
            .into_iter()
            .filter_map(|(id, waiter)| {
                if let QueryWaiter::Buffered { run, id, .. } = &waiter {
                    inner.bindings.remove(&(*run, id.clone()));
                }
                waiter.take().map(|sender| (id, sender))
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;
    use tokeira_runtime::{BufferedQuery, QueryResult};
    use tokeira_types::Payloads;
    use tokio::sync::oneshot;

    fn buffered_query(response_tx: QueryResponseSender) -> BufferedQuery {
        BufferedQuery {
            query_id: "query".into(),
            query_type: "read".into(),
            query_args: Payloads::default(),
            required_barrier: 4,
            enqueued_at: std::time::Instant::now(),
            deadline: time::OffsetDateTime::now_utc() + time::Duration::minutes(1),
            response_tx,
        }
    }

    #[tokio::test]
    async fn lost_reply_retains_query_and_replacement_attempt_retires_old_binding() {
        let store = PendingQueryStore::new();
        let registry = BufferedQueryRegistry::default();
        let run = RunKey::new();
        let (tx, rx) = oneshot::channel();
        registry.buffer(run, buffered_query(tx)).unwrap();
        store
            .insert_buffered(b"lost", "query".into(), registry.clone(), run)
            .await;
        assert_eq!(registry.snapshot(run).len(), 1);
        store
            .insert_buffered(b"replacement", "query".into(), registry.clone(), run)
            .await;
        assert!(store.take(b"lost", "query").await.is_none());
        let sender = store.take(b"replacement", "query").await.unwrap();
        assert!(!registry.has_buffered(run));
        sender
            .send(QueryResult::Failed {
                message: "worker result".into(),
                failure: None,
            })
            .unwrap();
        assert!(
            matches!(rx.await.unwrap(), QueryResult::Failed { message, .. } if message == "worker result")
        );
        assert!(store.lock().bindings.is_empty());
    }

    /// How one caller's query fares before the caller gives up.
    #[derive(Clone, Copy, Debug)]
    enum Fate {
        /// A worker holds it as a query task.
        Direct,
        /// A worker holds it with a workflow task.
        WithTask,
        /// Its workflow task ended without an answer, and it went out again as
        /// a query task.
        DirectAfterTask,
        /// Its caller leaves just before a worker's task is bound to it.
        BoundTooLate,
        /// A worker answers it.
        Answered,
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(64))]

        // An entry goes with its caller. While others wait, at most the share of
        // one sweep is left behind, no live caller loses its entry, and nothing
        // is left once the last caller has gone.
        #[test]
        fn no_entry_outlives_the_callers(
            fates in prop::collection::vec(
                prop_oneof![
                    Just(Fate::Direct),
                    Just(Fate::WithTask),
                    Just(Fate::DirectAfterTask),
                    Just(Fate::BoundTooLate),
                    Just(Fate::Answered),
                ],
                1..80,
            ),
            staying in 0usize..40,
        ) {
            let rt = tokio::runtime::Builder::new_current_thread().build().unwrap();
            rt.block_on(async {
                let store = PendingQueryStore::new();
                let registry = BufferedQueryRegistry::default();
                let mut live = Vec::new();
                for index in 0..staying {
                    let (tx, rx) = oneshot::channel();
                    let token = format!("live-{index}").into_bytes();
                    store.insert(&token, "query".into(), tx).await;
                    live.push((token, rx, store.waiting_caller()));
                }
                for (index, fate) in fates.into_iter().enumerate() {
                    let caller = store.waiting_caller();
                    let run = RunKey::new();
                    let token = format!("task-{index}").into_bytes();
                    let (tx, rx) = oneshot::channel();
                    let buffered = matches!(
                        fate,
                        Fate::WithTask | Fate::DirectAfterTask | Fate::BoundTooLate
                    );
                    if buffered {
                        registry.buffer(run, buffered_query(tx)).unwrap();
                        if !matches!(fate, Fate::BoundTooLate) {
                            store
                                .insert_buffered(&token, "query".into(), registry.clone(), run)
                                .await;
                        }
                        if matches!(fate, Fate::DirectAfterTask) {
                            let query = registry.drain_all(run).pop().unwrap();
                            let token = format!("direct-{index}").into_bytes();
                            store
                                .insert(&token, LEGACY_QUERY_ID.into(), query.response_tx)
                                .await;
                        }
                    } else {
                        store.insert(&token, "query".into(), tx).await;
                    }
                    if matches!(fate, Fate::Answered) {
                        let sender = store.take(&token, "query").await.unwrap();
                        sender.send(QueryResult::ResultTooLarge).unwrap();
                    }
                    // The runtime's side of the wait ends before the caller's.
                    registry.drain_all(run);
                    drop(rx);
                    drop(caller);
                    if matches!(fate, Fate::BoundTooLate) {
                        store
                            .insert_buffered(&token, "query".into(), registry.clone(), run)
                            .await;
                    }
                    let tasks = store.lock().tasks.len();
                    prop_assert!(
                        tasks <= live.len() + 2 * (tasks / TASKS_PER_LEAVING_CALLER + 1),
                        "{tasks} tasks for {} callers",
                        live.len()
                    );
                }
                for (token, rx, caller) in live {
                    let sender = store.take(&token, "query").await;
                    prop_assert!(sender.is_some_and(|sender| !sender.is_closed()));
                    drop(rx);
                    drop(caller);
                }
                let inner = store.lock();
                prop_assert!(inner.tasks.is_empty(), "{:?}", inner.tasks);
                prop_assert!(inner.bindings.is_empty(), "{:?}", inner.bindings);
                Ok(())
            })?;
        }
    }

    // A worker takes a query whose caller has left in the meantime.
    #[tokio::test]
    async fn a_query_without_its_caller_is_not_bound() {
        let store = PendingQueryStore::new();
        let caller = store.waiting_caller();
        let (tx, rx) = oneshot::channel();
        drop(rx);
        drop(caller);
        store.insert(b"task", "query".into(), tx).await;
        assert!(store.lock().tasks.is_empty());
    }

    // A forwarded start binds the query on the owner while another node,
    // possibly of the earlier release, encodes the bytes the worker returns.
    #[tokio::test]
    async fn either_encoding_of_a_task_answers_its_query() {
        let namespace = tokeira_types::NamespaceId(uuid::Uuid::new_v4());
        let task = WorkflowTaskToken {
            run_key: RunKey::new(),
            logical_seq: tokeira_types::LogicalTaskSeq(3),
            started_event_id: 7,
            attempt: 1,
            shard_epoch: tokeira_types::ShardEpoch::ZERO,
        };
        let with_ids =
            crate::task_token::encode_workflow(task.clone(), namespace, "wf", "run").unwrap();
        let without_ids = crate::task_token::encode(task.clone(), namespace).unwrap();
        assert_ne!(with_ids, without_ids);
        for (bound, replied) in [(&with_ids, &without_ids), (&without_ids, &with_ids)] {
            let store = PendingQueryStore::new();
            let (tx, rx) = oneshot::channel();
            store.insert(bound, "query".into(), tx).await;
            store
                .take(replied, "query")
                .await
                .expect("the same task")
                .send(QueryResult::Failed {
                    message: "answered".into(),
                    failure: None,
                })
                .unwrap();
            assert!(rx.await.is_ok());
        }
        // Another attempt of the same run is another task.
        let store = PendingQueryStore::new();
        let (tx, _rx) = oneshot::channel();
        store.insert(&with_ids, "query".into(), tx).await;
        let next =
            crate::task_token::encode(WorkflowTaskToken { attempt: 2, ..task }, namespace).unwrap();
        assert!(store.take(&next, "query").await.is_none());
        assert!(store.take(b"query-task:raw", "query").await.is_none());
    }
}
