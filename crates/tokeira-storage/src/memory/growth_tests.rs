//! Which maps of the store move their entries when they grow, and what a
//! deleted run leaves in them.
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

pub(super) trait Entries {
    fn entries(&self) -> usize;

    /// How many entries the next insert may have to move.
    fn moved_at_once(&self) -> usize;
}

impl<K, V> Entries for HashMap<K, V> {
    fn entries(&self) -> usize {
        self.len()
    }

    fn moved_at_once(&self) -> usize {
        self.len()
    }
}

impl<K, V> Entries for BTreeMap<K, V> {
    fn entries(&self) -> usize {
        self.len()
    }

    /// None beyond a few nodes of 11, however many entries there are.
    fn moved_at_once(&self) -> usize {
        0
    }
}

/// Each map with a number of its entries, where that is not zero. It names
/// every field of the store, so that a new map can't be forgotten. The three
/// that it names itself are for tests of other crates.
macro_rules! maps_with {
    ($state:expr, $number:ident, maps: [$($map:ident)+], others: [$($other:ident)+]) => {{
        let StoreState {
            $($map,)+
            $($other: _,)+
            #[cfg(feature = "test-support")]
            refuse_next_pair: _,
            #[cfg(feature = "test-support")]
            state_blobs: _,
            #[cfg(feature = "test-support")]
            reported: _,
            #[cfg(feature = "test-support")]
            history_blobs: _,
        } = $state;
        [$((stringify!($map), $number($map))),+]
            .into_iter()
            .filter(|(_, entries)| *entries > 0)
            .collect::<Vec<_>>()
    }};
}

async fn maps_with(
    store: &InMemoryStore,
    number: fn(&dyn Entries) -> usize,
) -> Vec<(&'static str, usize)> {
    let store = store.inner.lock().await;
    maps_with!(
        &*store,
        number,
        maps: [
            current_open current_execution execution_index runs retained_runs
            workflow_dispatch outbound_operations outbound_intents preparations
            successor_reservations history_size worker_deployments workflow_rules
            namespaces nexus_endpoints batch_operations batch_operation_parts
            schedules schedule_values task_queue_configs worker_task_provenance
            deployment_token_hwm history history_principals request_dedupe
            transition_audit history_sequences projection_log
            latest_projection_keys bundle_leases bundle_lease_expiries
            bundle_lease_versions activity_dispatch conflict_injections
            timer_bucket run_shard_map bulk_writes
        ],
        others: [
            outbound_upgrade projection_image_lookups upgrade routing_generation
            budget_version dispatch_backlog conflict_policy shard_count
            bulk_write_failure history_event_read_failures pair_failure
            modeled_transactions outbound_budget modeled_outbound_transactions
        ]
    )
}

async fn maps_that_move(store: &InMemoryStore) -> Vec<(&'static str, usize)> {
    maps_with(store, |map| map.moved_at_once()).await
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

    store.purge_run(closed.run_key).await.unwrap();
    // The projector has not taken the run's records yet: a start, a close and
    // a deletion.
    assert_eq!(
        maps_with(&store, |map| map.entries()).await,
        [("projection_log", 3), ("latest_projection_keys", 1)]
    );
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
