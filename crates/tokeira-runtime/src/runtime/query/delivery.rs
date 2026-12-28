//! Owner and home halves of direct query delivery. An attempt has exactly
//! one home, and only the owner may retry or fall back to the normal queue.

use std::time::Duration as Wait;

use tokio::time::{Instant, timeout, timeout_at};

use super::*;
use crate::{BlackholedQuery, NexusQueueHold, QueryTimedOut};

impl DirectQueries {
    pub(super) async fn dispatch(
        &self,
        state: Arc<WorkflowState>,
        query_type: String,
        query_args: Payloads,
        deadline: OffsetDateTime,
    ) -> Result<QueryResult> {
        let now = self.clock.now();
        let began = Instant::now();
        let ends = began + Wait::try_from(deadline - now).map_err(|_| QueryTimedOut)?;
        let mut query = RelayedQuery {
            namespace_id: state.namespace_id,
            task_queue: state.task_queue.clone(),
            sticky: false,
            run_key: state.run_key,
            barrier: state.last_event_id,
            query_type,
            query_args,
        };
        if let Some(cache) = state
            .sticky
            .as_ref()
            .filter(|a| !a.sticky_queue.0.is_empty())
            && let Some((_, shutdown)) = &self.reset
        {
            // The caller may leave before the worker's window ends
            // (service/history/api/queryworkflow/api.go:362-398,
            // common/rpc/context.go:35-38 @ v1.32.0). The tracked attempt
            // owns the call and its permits until then. Only a live caller
            // can take the arguments back and start a normal offer.
            // The raw matching client caps even a longer sticky timeout
            // (common/resource/fx.go:336-341, client/client_bean.go:242,
            // client/matching/client.go:31,326-329,457-459 @ v1.32.0).
            let sticky_end =
                query_sticky_deadline(now, cache.schedule_to_start_timeout.min(Duration::MINUTE));
            let window = Wait::try_from(sticky_end - now).unwrap_or_default();
            query.sticky = true;
            query.task_queue = cache.sticky_queue.clone();
            let direct = self.clone();
            let snapshot = state.clone();
            let (send, receive) = oneshot::channel();
            shutdown.spawn_until_shutdown(async move {
                let until = began + window;
                let remaining = until.saturating_duration_since(Instant::now());
                let result = timeout_at(
                    until,
                    direct.attempt(&snapshot, &query, remaining, sticky_end),
                )
                .await;
                let outcome = match result {
                    Ok(Ok(QueryCallEnd::Answered(answer))) => Some(Ok(answer)),
                    Ok(Ok(QueryCallEnd::MatchingFailed(error))) => Some(Err(error)),
                    Ok(Ok(QueryCallEnd::MissingRun)) => {
                        Some(Err(crate::QueriedRunNotFound(snapshot.run_id).into()))
                    }
                    // A refused connection, absent home or older release
                    // says nothing about the cache. A silent address can
                    // still exhaust the worker's entire window.
                    result => {
                        if matches!(result, Ok(Ok(QueryCallEnd::StickyUnavailable)))
                            || Instant::now() >= until
                        {
                            direct.clear_cache(&snapshot);
                        }
                        None
                    }
                };
                let _ = send.send((query, outcome));
            });
            // Shutdown can cancel the tracked attempt before the public
            // call drains. Its lost waiter has the same retryable outcome
            // as a query cleared with its workflow context.
            let (attempt, outcome) = receive.await.map_err(|_| crate::BufferedQueryCleared)?;
            if let Some(result) = outcome {
                return result;
            }
            query = attempt;
            query.sticky = false;
            query.task_queue = state.task_queue.clone();
        }
        timeout_at(ends, async {
            loop {
                let remaining = ends.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    return Err(QueryTimedOut.into());
                }
                match self.attempt(&state, &query, remaining, deadline).await? {
                    QueryCallEnd::Answered(answer) => return Ok(answer),
                    QueryCallEnd::Failed(error) | QueryCallEnd::MatchingFailed(error) => {
                        return Err(error);
                    }
                    QueryCallEnd::MissingRun => {
                        return Err(crate::QueriedRunNotFound(state.run_id).into());
                    }
                    QueryCallEnd::Drained(version) => {
                        return Err(BlackholedQuery { version }.into());
                    }
                    QueryCallEnd::Retry | QueryCallEnd::StickyUnavailable => {
                        tokio::time::sleep(crate::nexus::SEND_AGAIN).await
                    }
                }
            }
        })
        .await
        .map_err(|_| QueryTimedOut)?
    }

    fn clear_cache(&self, state: &WorkflowState) {
        let Some(cache) = &state.sticky else {
            return;
        };
        let Some((lane, shutdown)) = &self.reset else {
            return;
        };
        if state.status != ExecutionStatus::Running {
            return;
        }
        let run = state.run_key;
        let lane = lane.clone();
        let command = super::super::lifecycle::reset_sticky_task_queue(self.clock.now());
        let check = crate::lane::WorkflowCheck::ResetQuerySticky {
            previous_started_event_id: state.previous_started_event_id,
            affinity: cache.clone(),
        };
        // Reset has its own five seconds (service/history/api/queryworkflow/api.go:380-393
        // @ v1.32.0). A blocked store must not spend the normal worker's time.
        // Once admitted, only the fenced lane can finish the write. Its check
        // also protects a closed run or a later recorded task after this wait.
        drop(shutdown.spawn(async move {
            let reset = lane.submit_with_workflow_check(run, command, None, Some(check));
            match timeout(Wait::from_secs(5), reset).await {
                Ok(Ok(_)) => {}
                Ok(Err(error))
                    if matches!(
                        error.downcast_ref::<crate::KernelRejected>(),
                        Some(crate::KernelRejected(
                            tokeira_kernel::Reject::WorkflowTaskTokenMismatch
                        ))
                    ) => {}
                Ok(Err(error)) => report_reset_failure(run, error),
                Err(_) => tracing::warn!(?run, "sticky query reset did not finish in five seconds"),
            }
        }));
    }

    async fn attempt(
        &self,
        state: &WorkflowState,
        query: &RelayedQuery,
        remaining: Wait,
        deadline: OffsetDateTime,
    ) -> Result<QueryCallEnd> {
        let Some(fleet) = &self.fleet else {
            return self.dispatch_local(state, query, deadline, None).await;
        };
        let (bundle, local) = fleet
            .homes
            .nexus_home(query.namespace_id, &query.task_queue);
        if let Some(hold) = local {
            self.held(state, query, deadline, &hold).await
        } else if let Some(home) = fleet.peers.home(bundle) {
            Ok(fleet.peers.dispatch_query(home, query, remaining).await)
        } else {
            Ok(QueryCallEnd::Retry)
        }
    }

    async fn held(
        &self,
        state: &WorkflowState,
        query: &RelayedQuery,
        deadline: OffsetDateTime,
        hold: &NexusQueueHold,
    ) -> Result<QueryCallEnd> {
        tokio::select! {
            biased;
            () = hold.lost() => Ok(QueryCallEnd::Retry),
            result = async {
                // The normal home sees workers that the owner may never have
                // seen. Give a live sticky worker the first opportunity.
                if !query.sticky && state.effective_behavior() == tokeira_kernel::VersioningBehavior::Pinned
                    && let Some(version) = state.effective_deployment()
                    && let Some(registry) = &self.registry
                    && registry.pinned_query_is_blackholed(state.namespace_id, &state.task_queue, &version.deployment_name, &version.build_id).await?
                {
                    return Ok(QueryCallEnd::Drained(version.build_id.clone()));
                }
                self.dispatch_local(state, query, deadline, Some(hold)).await
            } => result,
        }
    }
}

impl<R: RunRepository + 'static> TokeiraRuntime<R> {
    /// Accept one authenticated peer attempt. A full home returns `None`.
    /// A lagging read or store outage permits retry. Absence and decode
    /// failures have the same finality here as at the worker's claim.
    /// Dropping this future also withdraws the offer, even after a move.
    pub async fn relay_query(
        &self,
        query: RelayedQuery,
        bundle: ShardId,
        epoch: ShardEpoch,
        remaining: Wait,
        encoded_bytes: usize,
    ) -> Option<QueryCallEnd> {
        let Some(hold) = self
            .nexus_queue_hold(query.namespace_id, &query.task_queue)
            .filter(|h| h.bundle == bundle && h.epoch == epoch)
        else {
            return Some(QueryCallEnd::Retry);
        };
        let _permits = self.nexus_task_broker.query_permits(encoded_bytes)?;
        let deadline = self
            .clock
            .now()
            .checked_add(Duration::try_from(remaining).ok()?)?;
        let handle = async {
            // Matching propagates a failed state read to the query
            // (service/matching/matching_engine.go:734-742,1150-1156 @ v1.32.0).
            // This home also needs the state to choose a queue before claim.
            // A different snapshot can repair lag, but not a deleted run.
            let state = match self.repo.load_run(query.run_key).await {
                Ok(LoadedRun::Existing(state)) => state,
                Ok(LoadedRun::Absent) => return QueryCallEnd::MissingRun,
                Err(error) if tokeira_storage::codec::is_undecodable(&error) => {
                    return QueryCallEnd::MatchingFailed(error);
                }
                Err(_) => return QueryCallEnd::Retry,
            };
            if state.namespace_id != query.namespace_id
                || state.run_key != query.run_key
                || state.last_event_id < query.barrier
            {
                return QueryCallEnd::Retry;
            }
            if !query.sticky && state.task_queue != query.task_queue {
                return QueryCallEnd::Retry;
            }
            // No fleet on the receiving half. A stale route can cause a
            // refusal here, never another hop.
            let direct = DirectQueries::new(
                None,
                self.broker.clone(),
                self.deployment_registry(),
                self.clock.clone(),
                None,
            );
            direct
                .held(&state, &query, deadline, &hold)
                .await
                .unwrap_or_else(QueryCallEnd::Failed)
        };
        Some(tokio::select! {
            biased;
            () = hold.lost() => QueryCallEnd::Retry,
            result = timeout(remaining, handle) => result.unwrap_or(QueryCallEnd::Retry),
        })
    }
}

fn report_reset_failure(run: RunKey, error: anyhow::Error) {
    if error.is::<NotShardOwner>() {
        tracing::debug!(?error, ?run, "sticky query reset lost shard ownership");
    } else {
        tracing::warn!(?error, ?run, "sticky query reset failed");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;
    use tracing::Level;
    use tracing_subscriber::{Layer, layer::SubscriberExt};

    #[derive(Clone, Default)]
    struct Levels(Arc<Mutex<Vec<Level>>>);

    impl<S: tracing::Subscriber> Layer<S> for Levels {
        fn on_event(
            &self,
            event: &tracing::Event<'_>,
            _: tracing_subscriber::layer::Context<'_, S>,
        ) {
            self.0.lock().unwrap().push(*event.metadata().level());
        }
    }

    #[test]
    fn a_query_reset_after_a_shard_move_is_debug_only() {
        let levels = Levels::default();
        let _logs =
            tracing::subscriber::set_default(tracing_subscriber::registry().with(levels.clone()));
        let run = RunKey::new();
        report_reset_failure(
            run,
            NotShardOwner::local(ShardId(1), ShardEpoch::ZERO).into(),
        );
        report_reset_failure(run, anyhow!("write failed"));
        assert_eq!(*levels.0.lock().unwrap(), [Level::DEBUG, Level::WARN]);
    }
}
