//! Poll-to-completion bridge for the queries that a worker holds as query tasks.
//!
//! A query task has no workflow task behind it. Its token names only the entry
//! here, which holds the way back to the caller. The queries that a workflow task
//! carries are not here. They stay in the runtime's
//! [`BufferedQueryRegistry`](tokeira_runtime::BufferedQueryRegistry), and the run's
//! lane gives the worker's answers out, so a lost reply takes no query along.
//!
//! A matching attempt can outlive the public call when the worker has
//! its own sticky deadline (service/history/api/queryworkflow/api.go:362-398
//! @ v1.32.0). Its `WaitingCaller` guard releases abandoned tokens after the
//! reply channel closes. This keeps the lifetime of the matching waiter
//! (service/matching/matching_engine.go:1137-1140 @ v1.32.0) without making
//! the runtime interpret tokens created by the edge.

use std::{
    collections::HashMap,
    sync::{Arc, Mutex, MutexGuard},
};

use tokeira_runtime::QueryResponseSender;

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
    tasks: HashMap<Vec<u8>, HashMap<String, QueryResponseSender>>,
    /// Callers that have left since the last [`Self::sweep`].
    left: usize,
}

impl PendingQueries {
    /// Remove every entry that no caller waits on.
    fn sweep(&mut self) {
        self.left = 0;
        self.tasks.retain(|_, queries| {
            queries.retain(|_, sender| !sender.is_closed());
            !queries.is_empty()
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
        // left to share it. A caller leaves behind one entry at most, so once
        // no caller waits, the last one to leave empties the store.
        if inner.left * TASKS_PER_LEAVING_CALLER >= inner.tasks.len() {
            inner.sweep();
        }
    }
}

impl PendingQueryStore {
    pub fn new() -> Self {
        Self::default()
    }

    fn lock(&self) -> MutexGuard<'_, PendingQueries> {
        self.inner.lock().expect("pending query store poisoned")
    }

    pub(crate) fn contains(&self, token: &[u8]) -> bool {
        self.lock().tasks.contains_key(token)
    }

    #[cfg(test)]
    pub(crate) fn is_empty(&self) -> bool {
        self.lock().tasks.is_empty()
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
            .entry(token.to_vec())
            .or_default()
            .insert(query_id, tx);
    }

    pub async fn take(&self, token: &[u8], query_id: &str) -> Option<QueryResponseSender> {
        let mut inner = self.lock();
        let queries = inner.tasks.get_mut(token)?;
        let sender = queries.remove(query_id);
        if queries.is_empty() {
            inner.tasks.remove(token);
        }
        sender
    }

    pub async fn drain(&self, token: &[u8]) -> Vec<(String, QueryResponseSender)> {
        let queries = self.lock().tasks.remove(token).unwrap_or_default();
        queries.into_iter().collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;
    use tokeira_runtime::QueryResult;
    use tokio::sync::oneshot;

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(64))]

        // An entry goes with its caller. While others wait, at most the share of
        // one sweep is left behind, no live caller loses its entry, and nothing
        // is left once the last caller has gone.
        #[test]
        fn no_entry_outlives_the_callers(
            answered in prop::collection::vec(any::<bool>(), 1..80),
            staying in 0usize..40,
        ) {
            let rt = tokio::runtime::Builder::new_current_thread().build().unwrap();
            rt.block_on(async {
                let store = PendingQueryStore::new();
                let mut live = Vec::new();
                for index in 0..staying {
                    let (tx, rx) = oneshot::channel();
                    let token = format!("live-{index}").into_bytes();
                    store.insert(&token, "query".into(), tx).await;
                    live.push((token, rx, store.waiting_caller()));
                }
                for (index, answered) in answered.into_iter().enumerate() {
                    let caller = store.waiting_caller();
                    let token = format!("task-{index}").into_bytes();
                    let (tx, rx) = oneshot::channel();
                    store.insert(&token, "query".into(), tx).await;
                    if answered {
                        let sender = store.take(&token, "query").await.unwrap();
                        sender.send(QueryResult::ResultTooLarge).unwrap();
                    }
                    drop(rx);
                    drop(caller);
                    let tasks = store.lock().tasks.len();
                    prop_assert!(
                        tasks <= live.len() + tasks / TASKS_PER_LEAVING_CALLER + 1,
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
                prop_assert!(store.is_empty(), "{:?}", store.lock().tasks);
                Ok(())
            })?;
        }
    }

    // A worker takes a query whose caller has left in the meantime.
    #[tokio::test]
    async fn a_query_without_its_caller_is_not_held() {
        let store = PendingQueryStore::new();
        let caller = store.waiting_caller();
        let (tx, rx) = oneshot::channel();
        drop(rx);
        drop(caller);
        store.insert(b"task", "query".into(), tx).await;
        assert!(store.is_empty());
    }
}
