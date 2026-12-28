//! The work rows of a run that release 0.9.1 left, after the sweep of the
//! shard's new owner.

use std::collections::BTreeMap;

#[cfg(test)]
use proptest::prelude::*;
use time::Duration;

use super::*;
use crate::{
    ActivityDispatchRow, OperationRow,
    previous_release::{
        self as then,
        tests::values::{plain, run_key, state_with_work_then, upgraded},
    },
};

const HOME: ShardId = ShardId(0);

/// The three kinds of rows that a run's state implies.
#[derive(Clone, Debug, PartialEq)]
pub struct Rows {
    workflow: Option<WorkflowDispatchRow>,
    operations: BTreeMap<tokeira_kernel::OperationKey, OperationRow>,
    activities: BTreeMap<uuid::Uuid, ActivityDispatchRow>,
}

impl Rows {
    fn then(state: &then::WorkflowState) -> Self {
        Self {
            workflow: then::derive_workflow_dispatch(state, HOME),
            operations: by_key(
                then::derive_operations(state, HOME)
                    .expect("generated operations have distinct initiating events"),
            ),
            activities: then::derive_activity_dispatch(state, HOME)
                .expect("generated activities have distinct schedule events"),
        }
    }

    fn now(state: &WorkflowState) -> Self {
        Self {
            workflow: derive_workflow_dispatch(state, HOME),
            operations: by_key(
                crate::derive_operations(state, HOME)
                    .expect("generated operations have distinct initiating events"),
            ),
            activities: crate::derive_activity_dispatch(state, HOME)
                .expect("generated activities have distinct schedule events"),
        }
    }
}

fn by_key(rows: Vec<OperationRow>) -> BTreeMap<tokeira_kernel::OperationKey, OperationRow> {
    rows.into_iter()
        .map(|row| (row.incarnation.key, row))
        .collect()
}

/// Leave the rows as a crash can: 1 loses a row, 2 leaves that of another
/// attempt, and anything else leaves it alone. `gone` adds a row of
/// each kind for work that the state doesn't have. Some runs keep only
/// the stale activity, so the workflow home walk cannot hide a missed repair.
fn damage(rows: &mut Rows, state: &then::WorkflowState, each: &[u8], gone: bool) {
    let mut each = each.iter().copied();
    let mut next = || each.next().unwrap_or(0);
    match (next(), &mut rows.workflow) {
        (1, row) => *row = None,
        (2, Some(row)) => {
            row.incarnation.logical_seq.0 += 1;
            row.queue_name.0.push_str("-before");
        }
        _ => {}
    }
    rows.operations.retain(|_, row| {
        let change = next();
        if change == 2 {
            row.incarnation.attempt += 1;
            row.due_at -= Duration::minutes(1);
        }
        change != 1
    });
    rows.activities.retain(|_, row| {
        let change = next();
        if change == 2 {
            row.incarnation.stamp += 1;
            row.dispatch_revision += 1;
        }
        change != 1
    });
    if !gone {
        return;
    }
    // Derived like any other row, from a run that has the work.
    let mut other = state.clone();
    other.status = then::ExecutionStatus::Running;
    other.pending_workflow_task = Some(then::PendingWorkflowTask {
        logical_seq: tokeira_types::LogicalTaskSeq(99),
        ..plain()
    });
    let activity = then::ActivityState {
        activity_id: "gone".into(),
        schedule_event_id: 99,
        attempt: 1,
        current_attempt_scheduled_at: Some(state.started_at),
        ..plain()
    };
    other.activities = [("gone".to_owned(), activity)].into();
    let cancel = then::PendingExternalCancel {
        initiated_event_id: 99,
        ..plain()
    };
    other.pending_external_cancels = [(99, cancel)].into();
    let other = Rows::then(&other);
    rows.activities.extend(other.activities);
    if next() == 3 {
        return;
    }
    rows.workflow = rows.workflow.take().or(other.workflow);
    rows.operations.extend(
        other
            .operations
            .into_iter()
            .filter(|(key, _)| key.initiating_event == 99),
    );
}

/// A store that holds the run as its last owner left it.
async fn store_with(state: &WorkflowState, rows: Rows) -> InMemoryStore {
    let store = InMemoryStore::default();
    let mut inner = store.inner.lock().await;
    inner.runs.insert(state.run_key, Box::new(state.clone()));
    inner.run_shard_map.insert(state.run_key, HOME);
    inner.workflow_dispatch = rows.workflow.into_iter().collect();
    inner.outbound_operations = rows.operations;
    let gone = plain();
    inner.activity_dispatch = rows
        .activities
        .into_values()
        .map(|row| {
            let id = row.incarnation.activity_id.clone();
            let activity = state.activities.get(&id).unwrap_or(&gone);
            let entry = ActivityDispatchEntry::from_row(&row, activity);
            ((state.run_key, id), entry)
        })
        .collect();
    drop(inner);
    store
}

/// Seed the old owner’s state through its encoder. Keep the expected rows
/// separate from the store so only a real acquisition can repair the damage.
pub async fn previous_owner(
    shape: &[u8],
    work: &[u8],
    each: &[u8],
    gone: bool,
) -> (InMemoryStore, Rows) {
    let left = state_with_work_then(shape, work);
    let loaded = upgraded(&left);
    let mut rows = Rows::then(&left);
    damage(&mut rows, &left, each, gone);
    let store = store_with(&loaded, rows).await;
    store
        .seed_lease(BundleLease {
            bundle_id: HOME,
            owner_node_id: Some(uuid::Uuid::from_u128(42).to_string()),
            epoch: ShardEpoch(7),
            lease_until: OffsetDateTime::UNIX_EPOCH,
            data_version: DataVersion::default(),
            node_endpoint: None,
        })
        .await;
    (store, Rows::now(&loaded))
}

/// Every row of the store, whichever run it names.
pub async fn rows_of(store: &InMemoryStore) -> Rows {
    let inner = store.inner.lock().await;
    assert!(
        inner
            .workflow_dispatch
            .values()
            .all(|row| row.incarnation.run_key == run_key())
    );
    Rows {
        workflow: inner.workflow_dispatch.values().next().cloned(),
        operations: inner.outbound_operations.clone(),
        activities: inner
            .activity_dispatch
            .values()
            .map(|entry| {
                (
                    entry.key,
                    entry
                        .row()
                        .expect("the stored activity has a complete dispatch row"),
                )
            })
            .collect(),
    }
}

#[cfg(test)]
fn bytes(most: usize) -> impl Strategy<Value = Vec<u8>> {
    prop::collection::vec(any::<u8>(), 0..most)
}

#[cfg(test)]
proptest! {
    #![proptest_config(ProptestConfig::with_cases(400))]

    /// So a sweep repairs damage only. For the state of a run that 0.9.1 can
    /// write, both releases derive the same rows.
    #[test]
    fn the_previous_release_derives_the_same_rows(shape in bytes(900), work in bytes(60)) {
        let left = state_with_work_then(&shape, &work);
        prop_assert_eq!(Rows::then(&left), Rows::now(&upgraded(&left)));
    }
}
