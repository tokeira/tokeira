//! Five reads of the in-memory store: the waiting workflow tasks of a queue,
//! those of an execution home, its sticky ones, a shard's due timers, and its
//! runs that need recovery. Each answers as a walk over every row would. It
//! looks only at the rows it returns, the timer read also at the first one that
//! isn't due, whose time it returns, and the recovery read also at the runs it
//! passes over.
//!
//! The reads of waiting activities still walk every row.

use std::num::NonZeroU32;

use proptest::prelude::*;
use time::Duration;
use tokeira_kernel::{Priority, TimerState};
use tokeira_types::{BuildId, DeploymentId, StickyAffinity, TaskQueueName, WorkerIdentity};

use super::{
    projection_accumulator_tests::{applied, commit, following, fresh_transition},
    *,
};
use crate::{
    StickyWorkflowDispatchPage, WorkflowDispatchRouting,
    read_work::{self, ReadWork},
};

const SHARDS: u32 = 4;
const RUNS: usize = 8;
const QUEUES: [&str; 2] = ["orders", "invoices"];
const ROUTINGS: usize = 4;

/// The rows one counted read returns.
const PAGE: NonZeroU32 = NonZeroU32::new(4).unwrap();

fn namespace(index: usize) -> NamespaceId {
    NamespaceId(uuid::Uuid::from_u128(1 + index as u128))
}

fn queue(index: usize) -> TaskQueueName {
    TaskQueueName(QUEUES[index].into())
}

/// An absent build and an empty one are different destinations.
fn routing(index: usize) -> WorkflowDispatchRouting {
    let exact = |deployment: &str, build_id: Option<&str>| WorkflowDispatchRouting::Exact {
        deployment: DeploymentId(deployment.into()),
        build_id: build_id.map(|build| BuildId(build.into())),
    };
    match index {
        0 => WorkflowDispatchRouting::Live,
        1 => exact("blue", None),
        2 => exact("blue", Some("")),
        _ => exact("green", Some("7")),
    }
}

fn home(state: &WorkflowState) -> ShardId {
    tokeira_types::execution_home_bundle(
        state.namespace_id.0.as_bytes(),
        state.workflow_id.0.as_bytes(),
        SHARDS,
    )
}

/// Where a run's task waits. Few values, so that runs share queues and times.
#[derive(Clone, Debug)]
struct Waiting {
    queue: usize,
    routing: usize,
    priority: i32,
    scheduled: i64,
    sticky: bool,
}

fn waiting() -> impl Strategy<Value = Waiting> {
    (
        0..QUEUES.len(),
        0..ROUTINGS,
        0i32..6,
        0i64..4,
        prop::bool::weighted(0.3),
    )
        .prop_map(|(queue, routing, priority, scheduled, sticky)| Waiting {
            queue,
            routing,
            priority,
            scheduled,
            sticky,
        })
}

#[derive(Clone, Debug)]
enum Change {
    /// The run's task waits here now, wherever it waited before.
    Waits(Waiting),
    /// A worker has the task.
    Started,
    /// The run closes and is deleted; the same workflow may start again.
    Deleted,
    /// The row is lost, and repaired from the run.
    Repaired,
    /// The server starts again from a snapshot.
    Restarted,
}

fn change() -> impl Strategy<Value = Change> {
    prop_oneof![
        8 => waiting().prop_map(Change::Waits),
        2 => Just(Change::Started),
        1 => Just(Change::Deleted),
        1 => Just(Change::Repaired),
        1 => Just(Change::Restarted),
    ]
}

/// One read of each kind. The position need not belong to a row that waits.
#[derive(Clone, Debug)]
struct Look {
    namespace: usize,
    queue: usize,
    routing: usize,
    home: u32,
    after: Option<(i16, i64, u128)>,
    limit: u32,
}

fn look() -> impl Strategy<Value = Look> {
    (
        0usize..2,
        0..QUEUES.len(),
        0..ROUTINGS,
        0..SHARDS,
        prop::option::of((1i16..6, 0i64..4, 0u128..RUN_KEYS)),
        1u32..6,
    )
        .prop_map(|(namespace, queue, routing, home, after, limit)| Look {
            namespace,
            queue,
            routing,
            home,
            after,
            limit,
        })
}

/// A prime, so that the steps below visit each key once and out of order: a
/// later run may sort before an earlier one.
const RUN_KEYS: u128 = 401;

fn run_key(created: u128) -> RunKey {
    RunKey(uuid::Uuid::from_u128(created * 37 % RUN_KEYS))
}

/// The queue read as a walk over every waiting task.
fn queue_page_by_walk(
    rows: &[WorkflowDispatchRow],
    range: &WorkflowDiscoveryRange,
    after: Option<WorkflowDispatchPosition>,
    limit: NonZeroU32,
) -> WorkflowDispatchPage {
    let keys = range.lookup_keys();
    let mode = range.routing.coordinates().0;
    let mut rows: Vec<_> = rows
        .iter()
        .filter(|row| {
            !row.sticky
                && row.namespace_id == range.namespace_id
                && row.routing.coordinates().0 == mode
                && row.lookup_keys() == keys
                && after.is_none_or(|position| row.position() > position)
        })
        .cloned()
        .collect();
    rows.sort_by_key(WorkflowDispatchRow::position);
    rows.truncate(limit.get() as usize);
    WorkflowDispatchPage {
        last_examined: rows.last().map(WorkflowDispatchRow::position),
        exhausted: rows.len() < limit.get() as usize,
        candidates: rows,
    }
}

/// Both reads by execution home, as a walk over every waiting task.
fn home_page_by_walk(
    rows: &[WorkflowDispatchRow],
    home: ShardId,
    sticky_only: bool,
    after: Option<RunKey>,
    limit: NonZeroU32,
) -> Vec<WorkflowDispatchRow> {
    let mut rows: Vec<_> = rows
        .iter()
        .filter(|row| {
            row.execution_home == home
                && (row.sticky || !sticky_only)
                && after.is_none_or(|after| row.incarnation.run_key > after)
        })
        .cloned()
        .collect();
    rows.sort_by_key(|row| row.incarnation.run_key);
    rows.truncate(limit.get() as usize);
    rows
}

async fn rows(store: &InMemoryStore) -> Vec<WorkflowDispatchRow> {
    let store = store.inner.lock().await;
    store.workflow_dispatch.values().cloned().collect()
}

async fn compare(store: &InMemoryStore, look: &Look) -> std::result::Result<(), TestCaseError> {
    let rows = rows(store).await;
    let limit = NonZeroU32::new(look.limit).unwrap();
    let range = WorkflowDiscoveryRange {
        namespace_id: namespace(look.namespace),
        queue_name: queue(look.queue),
        routing: routing(look.routing),
    };
    let after = look
        .after
        .map(|(priority_key, scheduled, key)| WorkflowDispatchPosition {
            priority_key,
            scheduled_at: OffsetDateTime::UNIX_EPOCH + Duration::seconds(scheduled),
            run_key: RunKey(uuid::Uuid::from_u128(key)),
        });
    prop_assert_eq!(
        store
            .list_workflow_dispatch_page(&range, after, limit)
            .await
            .unwrap(),
        queue_page_by_walk(&rows, &range, after, limit)
    );
    let home = ShardId(look.home);
    let after = after.map(|position| position.run_key);
    prop_assert_eq!(
        store
            .list_workflow_dispatch_for_home(home, after, limit)
            .await
            .unwrap(),
        home_page_by_walk(&rows, home, false, after, limit)
            .iter()
            .map(|row| row.incarnation.run_key)
            .collect::<Vec<_>>()
    );
    let sticky = home_page_by_walk(&rows, home, true, after, limit);
    prop_assert_eq!(
        store
            .list_sticky_workflow_dispatch(home, after, limit)
            .await
            .unwrap(),
        StickyWorkflowDispatchPage {
            last_examined: sticky.last().map(|row| row.incarnation.run_key),
            exhausted: sticky.len() < limit.get() as usize,
            candidates: sticky,
        }
    );
    Ok(())
}

fn place(state: &mut WorkflowState, waiting: &Waiting) {
    state.task_queue = queue(waiting.queue);
    (state.deployment, state.build_id) = match routing(waiting.routing) {
        WorkflowDispatchRouting::Live => (None, None),
        WorkflowDispatchRouting::Exact {
            deployment,
            build_id,
        } => (Some(deployment), build_id),
    };
    state.priority = Some(Priority {
        priority_key: waiting.priority,
        fairness_key: String::new(),
        fairness_weight: 1.0,
    });
    state.sticky = waiting.sticky.then(|| StickyAffinity {
        worker_identity: WorkerIdentity("worker".into()),
        sticky_queue: TaskQueueName("worker-cache".into()),
        schedule_to_start_timeout: Duration::seconds(30),
    });
    let pending = state.pending_workflow_task.as_mut().unwrap();
    pending.started_event_id = None;
    pending.scheduled_at = OffsetDateTime::UNIX_EPOCH + Duration::seconds(waiting.scheduled);
    pending.schedule_to_start_deadline = Some(pending.scheduled_at + Duration::seconds(30));
}

async fn write(store: &InMemoryStore, transition: Transition) -> WorkflowState {
    applied(
        commit(store, transition, false, WriteFence::Unfenced)
            .await
            .unwrap(),
    )
}

/// The runs as the store last returned them, and how many there have been.
#[derive(Default)]
struct Runs {
    states: [Option<WorkflowState>; RUNS],
    created: u128,
}

impl Runs {
    async fn apply(&mut self, store: &mut InMemoryStore, run: usize, change: &Change) {
        match (change, self.states[run].take()) {
            (Change::Waits(waiting), state) => {
                let mut transition = if let Some(state) = state {
                    following(&state)
                } else {
                    self.created += 1;
                    let mut transition = fresh_transition(run_key(self.created));
                    transition.next_state.namespace_id = namespace(run % 2);
                    transition.next_state.workflow_id.0 = format!("run-{run}");
                    transition
                };
                place(&mut transition.next_state, waiting);
                self.states[run] = Some(write(store, transition).await);
            }
            (Change::Restarted, state) => {
                self.states[run] = state;
                *store = InMemoryStore::from_snapshot(&store.snapshot().await.unwrap()).unwrap();
            }
            (_, None) => {}
            (Change::Started, Some(state)) => {
                let mut transition = following(&state);
                let pending = transition.next_state.pending_workflow_task.as_mut();
                pending.unwrap().started_event_id = Some(3);
                self.states[run] = Some(write(store, transition).await);
            }
            (Change::Deleted, Some(state)) => {
                let mut transition = following(&state);
                transition.next_state.status = ExecutionStatus::Completed;
                transition.next_state.closed_at = Some(OffsetDateTime::UNIX_EPOCH);
                let closed = write(store, transition).await;
                let deleted = store
                    .delete_run_for_bundle(
                        closed.run_key,
                        home(&closed),
                        DeleteRunRequest {
                            expected_seq: closed.transition_seq,
                            deleted_at: closed.started_at,
                        },
                        WriteFence::Unfenced,
                    )
                    .await
                    .unwrap();
                assert!(matches!(deleted, DeleteRunResult::Deleted { .. }));
            }
            (Change::Repaired, Some(state)) => {
                let key = state.run_key;
                store.inner.lock().await.workflow_dispatch.remove(&key);
                store
                    .reconcile_workflow_dispatch_run(home(&state), key, WriteFence::Unfenced)
                    .await
                    .unwrap();
                self.states[run] = Some(state);
            }
        }
    }

    /// What must wait now, worked out from the runs alone.
    fn waiting(&self) -> BTreeMap<RunKey, WorkflowDispatchRow> {
        self.states
            .iter()
            .flatten()
            .filter_map(|state| derive_workflow_dispatch(state, home(state)))
            .map(|row| (row.incarnation.run_key, row))
            .collect()
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(100))]

    // Whatever is written, moved, removed, repaired or read back from a
    // snapshot, each page holds what a walk over every waiting task finds, in
    // the same order.
    #[test]
    fn pages_answer_as_a_walk_over_every_waiting_task(
        steps in prop::collection::vec((0..RUNS, change(), look()), 1..50),
    ) {
        tokio::runtime::Runtime::new().unwrap().block_on(async {
            let mut store = InMemoryStore::with_shard_count(SHARDS);
            let mut runs = Runs::default();
            for (run, change, look) in &steps {
                runs.apply(&mut store, *run, change).await;
                let stored: BTreeMap<_, _> = rows(&store)
                    .await
                    .into_iter()
                    .map(|row| (row.incarnation.run_key, row))
                    .collect();
                prop_assert_eq!(stored, runs.waiting());
                compare(&store, look).await?;
            }
            let restored = InMemoryStore::from_snapshot(&store.snapshot().await.unwrap()).unwrap();
            // Equal in all it holds: a task that moved or left has left nothing behind.
            prop_assert!(
                store.inner.lock().await.workflow_dispatch
                    == restored.inner.lock().await.workflow_dispatch
            );
            Ok(())
        })?;
    }

    // The timer read returns the timers a walk over all of them finds due, and the time of the
    // first one that it finds within the two minutes after that.
    #[test]
    fn due_timers_are_those_a_walk_over_every_timer_finds(
        timers in prop::collection::vec(
            (0u32..3, 0u128..4, "[ab]", prop_oneof![2 => 0i64..5, 1 => 119i64..128]),
            0..40,
        ),
        shard in 0u32..3,
        now in 0i64..6,
        after in prop::option::of((0u128..4, "[ab]", 0i64..5)),
        limit in 0usize..6,
    ) {
        let at = |seconds| OffsetDateTime::UNIX_EPOCH + Duration::seconds(seconds);
        let due = |run: u128, timer_id: &str, fire_at| DueTimer {
            run_key: RunKey(uuid::Uuid::from_u128(run)),
            timer_id: timer_id.into(),
            fire_at: at(fire_at),
        };
        let after = after.map(|(run, id, fire_at)| due(run, &id, fire_at));
        let key = |timer: &DueTimer| (timer.fire_at, timer.run_key, timer.timer_id.clone());
        let mut expected: Vec<_> = timers
            .iter()
            .filter(|(home, _, _, fire_at)| *home == shard && at(*fire_at) <= at(now))
            .map(|(_, run, id, fire_at)| due(*run, id, *fire_at))
            .filter(|timer| after.as_ref().is_none_or(|after| key(timer) > key(after)))
            .collect();
        expected.sort_by_key(key);
        expected.dedup();
        expected.truncate(limit);
        let own = timers.iter().filter(|(home, _, _, _)| *home == shard);
        let later = own.map(|(_, _, _, fire_at)| *fire_at);
        let next = later.filter(|fire_at| (now + 1..=now + 120).contains(fire_at)).min().map(at);
        let expected = DueTimers {
            found: expected,
            next: next.filter(|_| after.is_none() && limit > 0),
        };
        tokio::runtime::Runtime::new().unwrap().block_on(async {
            let store = InMemoryStore::with_shard_count(3);
            for (home, run, id, fire_at) in &timers {
                seed_timer(&store, ShardId(*home), *run, id, at(*fire_at)).await;
            }
            let read = store
                .list_due_timers_for_shard(ShardId(shard), at(now), after.as_ref(), limit)
                .await
                .unwrap();
            prop_assert_eq!(read, expected);
            Ok(())
        })?;
    }
}

async fn seed_timer(
    store: &InMemoryStore,
    shard: ShardId,
    run: u128,
    timer_id: &str,
    fire_at: OffsetDateTime,
) {
    let timer = TimerState {
        started_event_id: 1,
        timer_id: timer_id.into(),
        fire_at,
    };
    let position = timer_position(RunKey(uuid::Uuid::from_u128(run)), shard, &timer);
    let mut store = store.inner.lock().await;
    store.timer_bucket.insert(position, timer);
}

/// A store in which `count` tasks wait, every second one for a worker that has
/// its run in memory, and `count` timers are due.
async fn store_with(count: u32) -> (InMemoryStore, WorkflowDiscoveryRange) {
    let store = InMemoryStore::default();
    let state = fresh_transition(RunKey::new()).next_state;
    let template = derive_workflow_dispatch(&state, ShardId(0)).unwrap();
    for index in 0..count {
        let mut row = template.clone();
        row.incarnation.run_key = RunKey(uuid::Uuid::from_u128(u128::from(index) + 1));
        row.scheduled_at += Duration::seconds(i64::from(index % 7));
        if index % 2 == 1 {
            row.sticky = true;
            row.sticky_worker = Some(WorkerIdentity("worker".into()));
            row.queue_name = TaskQueueName("worker-cache".into());
        }
        let due = OffsetDateTime::UNIX_EPOCH + Duration::seconds(i64::from(index % 7));
        seed_timer(&store, ShardId(0), u128::from(index), "timer", due).await;
        let mut store = store.inner.lock().await;
        store.workflow_dispatch.insert(row);
    }
    let range = WorkflowDiscoveryRange {
        namespace_id: template.namespace_id,
        queue_name: template.queue_name,
        routing: template.routing,
    };
    (store, range)
}

const FEW: u32 = 10;
const MANY: u32 = 10_000;

#[tokio::test]
async fn a_queue_page_costs_what_it_returns() {
    for count in [FEW, MANY] {
        let (store, range) = store_with(count).await;
        read_work::take();
        let page = store
            .list_workflow_dispatch_page(&range, None, PAGE)
            .await
            .unwrap();
        assert_eq!(page.candidates.len(), 4);
        // The digests are those of the range that was asked for.
        let expected = ReadWork {
            rows: 4,
            digests: 3,
        };
        assert_eq!(read_work::take(), expected, "{count} tasks wait");
        let one = NonZeroU32::new(1).unwrap();
        let next = store
            .list_workflow_dispatch_page(&range, page.last_examined, one)
            .await
            .unwrap();
        assert_eq!(next.candidates.len(), 1);
        let expected = ReadWork {
            rows: 1,
            digests: 3,
        };
        assert_eq!(read_work::take(), expected, "{count} tasks wait");
    }
}

/// A signal, for one, commits a run whose task waits already.
#[tokio::test]
async fn a_task_that_stays_in_its_queue_is_not_digested_again() {
    let store = InMemoryStore::default();
    let state = write(&store, fresh_transition(RunKey::new())).await;
    assert_eq!(read_work::take().digests, 3);
    let state = write(&store, following(&state)).await;
    assert_eq!(read_work::take().digests, 0);
    let mut moved = following(&state);
    moved.next_state.task_queue = queue(0);
    write(&store, moved).await;
    assert_eq!(read_work::take().digests, 3);
}

#[tokio::test]
async fn a_home_page_costs_what_it_returns() {
    for count in [FEW, MANY] {
        let (store, _) = store_with(count).await;
        read_work::take();
        let keys = store
            .list_workflow_dispatch_for_home(ShardId(0), None, PAGE)
            .await
            .unwrap();
        assert_eq!(keys.len(), 4);
        let expected = ReadWork {
            rows: 4,
            digests: 0,
        };
        assert_eq!(read_work::take(), expected, "{count} tasks wait");
    }
}

#[tokio::test]
async fn a_sticky_page_costs_what_it_returns() {
    for count in [FEW, MANY] {
        let (store, _) = store_with(count).await;
        read_work::take();
        let page = store
            .list_sticky_workflow_dispatch(ShardId(0), None, PAGE)
            .await
            .unwrap();
        assert_eq!(page.candidates.len(), 4);
        let expected = ReadWork {
            rows: 4,
            digests: 0,
        };
        assert_eq!(read_work::take(), expected, "{count} tasks wait");
    }
}

#[tokio::test]
async fn a_timer_page_costs_what_it_returns() {
    for count in [FEW, MANY] {
        let (store, _) = store_with(count).await;
        read_work::take();
        let now = OffsetDateTime::UNIX_EPOCH + Duration::seconds(3);
        let page = PAGE.get() as usize;
        let due = store
            .list_due_timers_for_shard(ShardId(0), now, None, page)
            .await
            .unwrap();
        assert_eq!(due.found.len(), 4);
        assert_eq!(due.next, Some(now + Duration::SECOND));
        // Those of the page, and the first that isn't due.
        let expected = ReadWork {
            rows: 5,
            digests: 0,
        };
        assert_eq!(read_work::take(), expected, "{count} timers wait");
        let after = due.found.last();
        let due = store
            .list_due_timers_for_shard(ShardId(0), now, after, page - 2)
            .await
            .unwrap();
        assert_eq!((due.found.len(), due.next), (2, None));
        let expected = ReadWork {
            rows: 2,
            digests: 0,
        };
        assert_eq!(read_work::take(), expected, "{count} timers wait");
    }
}

/// A shard reads its runs in such pages when it takes over.
#[tokio::test]
async fn a_recovery_page_costs_what_it_returns() {
    let state = fresh_transition(RunKey::new()).next_state;
    for count in [FEW, MANY] {
        let store = InMemoryStore::default();
        for index in 0..count {
            let key = RunKey(uuid::Uuid::from_u128(u128::from(index) + 1));
            let mut run = state.clone();
            run.run_key = key;
            let mut store = store.inner.lock().await;
            store.runs.insert(key, Box::new(run));
            store.run_shard_map.insert(key, ShardId(0));
        }
        read_work::take();
        let page = store
            .list_recovery_candidates_for_shard(ShardId(0), None, PAGE.get() as usize)
            .await
            .unwrap();
        assert_eq!(page.states.len(), 4);
        let expected = ReadWork {
            rows: 4,
            digests: 0,
        };
        assert_eq!(read_work::take(), expected, "{count} runs need recovery");
    }
}

/// Most scans are of this kind: timers wait, and none is due.
#[tokio::test]
async fn a_timer_scan_stops_at_the_first_timer_that_is_not_due() {
    for count in [FEW, MANY] {
        let (store, _) = store_with(count).await;
        read_work::take();
        let now = OffsetDateTime::UNIX_EPOCH - Duration::seconds(1);
        let due = store
            .list_due_timers_for_shard(ShardId(0), now, None, PAGE.get() as usize)
            .await
            .unwrap();
        let nothing = DueTimers {
            found: vec![],
            next: Some(OffsetDateTime::UNIX_EPOCH),
        };
        assert_eq!(due, nothing);
        // It is looked at once for the end of the due ones, and once for its time.
        let expected = ReadWork {
            rows: 2,
            digests: 0,
        };
        assert_eq!(read_work::take(), expected, "{count} timers wait");
    }
}
