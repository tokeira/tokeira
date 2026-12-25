//! Which maps of the store move their entries when they grow.
//!
//! A full `HashMap` moves all its entries to a bigger table within one insert,
//! here under the store's lock, so every request waits for it. Of the maps that
//! get an entry for every run, only the two that each purge walks may be one.
//! The waiting activities are kept in a hash map too.

use tokeira_kernel::RequestDedupeOp;

use super::{
    projection_accumulator_tests::{applied, commit, following, fresh_transition},
    *,
};

/// How many entries the next insert into a map may have to move.
pub(super) trait MovedAtOnce {
    fn moved_at_once(&self) -> usize;
}

impl<K, V> MovedAtOnce for HashMap<K, V> {
    fn moved_at_once(&self) -> usize {
        self.len()
    }
}

impl<K, V> MovedAtOnce for BTreeMap<K, V> {
    /// None beyond a few nodes of 11, however many entries there are.
    fn moved_at_once(&self) -> usize {
        0
    }
}

/// The maps whose next insert may move entries, with their number. It names
/// every field of the store, so that a new map can't be forgotten.
macro_rules! maps_that_move {
    ($state:expr, maps: [$($map:ident)+], others: [$($other:ident)+]) => {{
        let StoreState { $($map,)+ $($other: _,)+ } = $state;
        [$((stringify!($map), $map.moved_at_once())),+]
            .into_iter()
            .filter(|(_, entries)| *entries > 0)
            .collect::<Vec<_>>()
    }};
}

async fn maps_that_move(store: &InMemoryStore) -> Vec<(&'static str, usize)> {
    let store = store.inner.lock().await;
    maps_that_move!(
        &*store,
        maps: [
            current_open current_execution execution_index runs retained_runs
            workflow_dispatch outbound_operations outbound_intents preparations
            successor_reservations history_size worker_deployments workflow_rules
            namespaces task_queue_configs worker_task_provenance
            deployment_token_hwm history history_principals request_dedupe
            transition_audit projection_log latest_projection_keys bundle_leases
            bundle_lease_expiries activity_dispatch conflict_injections
            timer_bucket placement_columns run_shard_map bulk_writes
        ],
        others: [
            outbound_upgrade projection_image_lookups routing_generation
            budget_version dispatch_backlog conflict_policy placement_progress
            shard_count bulk_write_failure history_event_read_failures
            pair_failure modeled_transactions outbound_budget
            modeled_outbound_transactions
        ]
    )
}

#[tokio::test]
async fn a_run_adds_to_no_hash_map_but_the_two_that_a_purge_walks() {
    let store = InMemoryStore::default();
    let mut start = fresh_transition(RunKey::new());
    start.request_dedupe_ops.push(RequestDedupeOp {
        request_id: RequestId("request".into()),
    });
    let started = applied(
        commit(&store, start, false, WriteFence::Unfenced)
            .await
            .unwrap(),
    );
    assert_eq!(
        maps_that_move(&store).await,
        [("runs", 1), ("request_dedupe", 1)]
    );

    let mut close = following(&started);
    close.next_state.status = ExecutionStatus::Completed;
    close.next_state.closed_at = Some(OffsetDateTime::UNIX_EPOCH);
    let closed = applied(
        commit(&store, close, false, WriteFence::Unfenced)
            .await
            .unwrap(),
    );
    let deleted = store
        .delete_run_for_bundle(
            closed.run_key,
            ShardId(0),
            DeleteRunRequest {
                expected_seq: closed.transition_seq,
                deleted_at: closed.started_at,
            },
            WriteFence::Unfenced,
        )
        .await
        .unwrap();
    assert!(matches!(deleted, DeleteRunResult::Deleted { .. }));
    // The deleted run's state waits for its purge, in a sorted map.
    assert_eq!(maps_that_move(&store).await, [("request_dedupe", 1)]);
}

/// A growing map moves its entries, so a run's entry must hold a pointer to
/// the state and not the state itself.
#[test]
fn a_growing_run_map_moves_no_run_state() {
    fn entry<K, V>(_: &HashMap<K, V>) -> usize {
        size_of::<(K, V)>()
    }
    assert_eq!(
        entry(&StoreState::default().runs),
        size_of::<(RunKey, usize)>()
    );
}
