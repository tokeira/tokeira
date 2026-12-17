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

use std::{collections::HashMap, sync::Arc};

use tokeira_runtime::{BufferedQueryRegistry, QueryResponseSender};
use tokeira_types::{RunKey, WorkflowTaskToken};
use tokio::sync::Mutex;

pub const LEGACY_QUERY_ID: &str = "__legacy__";

#[derive(Clone, Default, Debug)]
pub struct PendingQueryStore {
    inner: Arc<Mutex<PendingQueries>>,
}

#[derive(Debug, Default)]
struct PendingQueries {
    tasks: HashMap<Vec<u8>, HashMap<String, QueryWaiter>>,
    bindings: HashMap<(RunKey, String), Vec<u8>>,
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

    pub async fn insert(&self, token: &[u8], query_id: String, tx: QueryResponseSender) {
        self.inner
            .lock()
            .await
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
        let mut inner = self.inner.lock().await;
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
        let mut inner = self.inner.lock().await;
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
        let mut inner = self.inner.lock().await;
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
    use tokeira_runtime::{BufferedQuery, QueryResult};
    use tokeira_types::Payloads;
    use tokio::sync::oneshot;

    #[tokio::test]
    async fn lost_reply_retains_query_and_replacement_attempt_retires_old_binding() {
        let store = PendingQueryStore::new();
        let registry = BufferedQueryRegistry::default();
        let run = RunKey::new();
        let (tx, rx) = oneshot::channel();
        registry
            .buffer(
                run,
                BufferedQuery {
                    query_id: "query".into(),
                    query_type: "read".into(),
                    query_args: Payloads::default(),
                    required_barrier: 4,
                    enqueued_at: std::time::Instant::now(),
                    deadline: time::OffsetDateTime::now_utc() + time::Duration::minutes(1),
                    response_tx: tx,
                },
            )
            .unwrap();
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
        assert!(store.inner.lock().await.bindings.is_empty());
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
