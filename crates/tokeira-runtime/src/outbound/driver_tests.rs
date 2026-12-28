//! Discovery properties drive the actual bounded worker against committed rows.

use super::*;
use crate::{
    nexus::{STOP_ERROR_BYTES, STOP_ERROR_MARKER},
    runtime::repair_tests::{OutboundRead, Repo},
    test_clock::TestClock,
};
use metrics_util::debugging::{DebugValue, DebuggingRecorder};
use proptest::prelude::*;
use std::{
    future::{Future, poll_fn},
    sync::{
        Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    task::Poll,
};
use tokeira_kernel::{
    BasicKernel, Command, Kernel, LoadedRun, PendingExternalCancel, PendingExternalSignal,
    Transition,
};
use tokeira_storage::{CommitResult, InMemoryStore};
use tokeira_types::{RunKey, ShardEpoch, WorkflowId};

#[path = "announced_tests.rs"]
mod announced;
#[path = "driver_release_tests.rs"]
mod release;
#[path = "waiting_rows_tests.rs"]
mod waiting_rows;

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .start_paused(true)
        .build()
        .unwrap()
}

fn owner() -> Arc<RwLock<ShardOwner>> {
    let mut owner = ShardOwner::new(1);
    owner.record_acquired(ShardId(0), ShardEpoch(1));
    owner.mark_active(ShardId(0));
    Arc::new(RwLock::new(owner))
}

fn insert(state: &mut tokeira_kernel::WorkflowState, id: i64) {
    let target = WorkflowId(format!("target-{id}"));
    state.pending_external_signals.insert(
        id,
        PendingExternalSignal {
            initiated_event_id: id,
            target_namespace_id: state.namespace_id,
            target_namespace: None,
            target_workflow_id: target.clone(),
            target_run_id: None,
            signal_name: "test".into(),
        },
    );
    state.pending_external_cancels.insert(
        id,
        PendingExternalCancel {
            initiated_event_id: id,
            target_namespace_id: state.namespace_id,
            target_namespace: None,
            target_workflow_id: target,
            target_run_id: None,
        },
    );
}

async fn fixture(
    count: i64,
    clock: Arc<dyn Clock>,
) -> (Arc<InMemoryStore>, tokeira_kernel::WorkflowState) {
    let repo = Arc::new(InMemoryStore::default().with_clock(clock.clone()));
    let mut start = crate::runtime::tests::sample_start_request(None, None);
    start.now = clock.now();
    start.request.received_at = start.now;
    start.run_key = RunKey::derive(start.namespace_id, &start.workflow_id, start.run_id);
    let mut transition = BasicKernel
        .apply(LoadedRun::Absent, Command::Start(start))
        .unwrap();
    for event in 100..100 + count {
        insert(&mut transition.next_state, event);
    }
    let CommitResult::Applied { new_state } = repo
        .commit_transition(
            transition.next_state.run_key,
            transition,
            WriteFence::Unfenced,
        )
        .await
        .unwrap()
    else {
        panic!("source commit");
    };
    (repo, new_state)
}

struct RecordingExecutor {
    seen: Mutex<BTreeSet<(OperationKind, i64)>>,
    active: AtomicUsize,
    homes: Mutex<BTreeSet<ShardId>>,
    peak: AtomicUsize,
    hold: bool,
    reached: tokio::sync::Notify,
    release: tokio::sync::Notify,
}

impl RecordingExecutor {
    fn new(hold: bool) -> Self {
        Self {
            seen: Mutex::default(),
            active: AtomicUsize::new(0),
            homes: Mutex::default(),
            peak: AtomicUsize::new(0),
            hold,
            reached: tokio::sync::Notify::new(),
            release: tokio::sync::Notify::new(),
        }
    }
}

struct Active<'a>(&'a AtomicUsize);
impl Drop for Active<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

#[async_trait]
impl Executor for RecordingExecutor {
    fn operation_kinds(&self) -> &'static [OperationKind] {
        &[OperationKind::ExternalSignal, OperationKind::ExternalCancel]
    }
    fn accepts_intent(&self, _: IntentKind) -> bool {
        false
    }
    async fn deliver(&self, work: Work, _: Attempt) -> Result<()> {
        let Work::Operation(row) = work else {
            panic!("fixture has operations only");
        };
        let active = self.active.fetch_add(1, Ordering::SeqCst) + 1;
        let _active = Active(&self.active);
        self.peak.fetch_max(active, Ordering::SeqCst);
        self.homes.lock().unwrap().insert(row.source_home);
        if active.is_multiple_of(MAX_PER_HOME) {
            self.reached.notify_one();
        }
        if self.hold {
            self.release.notified().await;
        }
        self.seen.lock().unwrap().insert((
            row.incarnation.key.kind,
            row.incarnation.key.initiating_event,
        ));
        // The first row keeps failing; cursor advancement must not depend on its
        // success or on retiring anything from the authoritative pending map.
        if row.incarnation.key.initiating_event == 100 {
            anyhow::bail!("injected first-row transport failure");
        }
        Ok(())
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(100))]

    // Ordered home visits bound waiting and give every kind a turn at first admission.
    // Feature: outbound-dispatch-recovery, Property 23: Discovery rotates each home's starting kind.
    #[test]
    fn discovery_rotates_each_homes_starting_kind(
        homes in 1usize..=64,
        kinds in 2usize..=8,
        rounds in prop::collection::vec(1usize..=16, 1..100),
    ) {
        let all_kinds = [
            OperationKind::ChildStart,
            OperationKind::ChildRelease,
            OperationKind::ExternalSignal,
            OperationKind::ExternalCancel,
            OperationKind::NexusStart,
            OperationKind::NexusCancel,
        ];
        let operation_kinds = &all_kinds[..kinds - 2];
        let mut ownership = ShardOwner::new(u32::try_from(homes).unwrap());
        for home in (0..homes).map(|home| ShardId(u32::try_from(home).unwrap())) {
            ownership.record_acquired(home, ShardEpoch(1));
            ownership.mark_active(home);
        }
        let owner = Arc::new(RwLock::new(ownership));
        let ordered: Vec<_> = (0..homes)
            .flat_map(|home| operation_kinds.iter().copied()
                .map(StreamKind::Operation)
                .chain([StreamKind::Intent, StreamKind::Publication])
                .map(move |kind| (ShardId(u32::try_from(home).unwrap()), kind)))
            .collect();
        let count = ordered.len();
        let mut discovery = Discovery::default();
        discovery.refresh(&owner, operation_kinds);
        let mut last_read = vec![None; count];
        let mut leaders = vec![Vec::new(); homes];
        let mut reads = 0;
        for budget in rounds.iter().cycle() {
            discovery.refresh(&owner, operation_kinds);
            let mut visited = BTreeSet::new();
            for _ in 0..(*budget).min(discovery.visit_budget()) {
                let stream = discovery.next().unwrap();
                prop_assert!(visited.insert(stream), "a stream was visited twice in a pass");
                let index = ordered.binary_search(&stream).unwrap();
                let home = index / kinds;
                let kind = index % kinds;
                let cycle = reads / count;
                let position = reads % kinds;
                prop_assert_eq!(home, (reads % count) / kinds, "homes stay in key order");
                if position == 0 {
                    let visits = &mut leaders[home];
                    if let Some(&previous) = visits.last() {
                        prop_assert_eq!(kind, (previous + 1) % kinds, "offset advances once per home visit");
                    }
                    visits.push(kind);
                    if visits.len() >= kinds {
                        let firsts: BTreeSet<_> = visits[visits.len() - kinds..].iter().collect();
                        prop_assert_eq!(firsts.len(), kinds, "each kind reads first in every K visits");
                    }
                }
                prop_assert_eq!(kind, (cycle + position) % kinds, "kinds wrap in key order from the offset");
                if let Some(last) = last_read[index] {
                    prop_assert!(reads - last - 1 <= count + kinds - 2, "stream exceeded N + K - 2 intervening reads");
                }
                last_read[index] = Some(reads);
                for last in last_read.iter().flatten() {
                    prop_assert!(reads - last <= count + kinds - 2, "waiting stream exceeded N + K - 2 reads");
                }
                reads += 1;
            }
            if reads >= count * (2 * kinds + 1) { break; }
        }
        prop_assert!(last_read.iter().all(Option::is_some));
        prop_assert!(leaders.iter().all(|visits| visits.len() >= 2 * kinds));
    }

    // Feature: outbound-dispatch-recovery, Property 3: Bounded discovery makes progress after volatile loss
    #[test]
    fn finite_rounds_find_lower_insertions_and_pass_failing_first_rows(count in 33i64..70, lower in 1i64..12) {
        runtime().block_on(async {
            let clock: Arc<dyn Clock> = Arc::new(TestClock::new());
            let (repo, mut state) = fixture(count, clock.clone()).await;
            let mut cursor = Cursor::new(StreamKind::Operation(OperationKind::ExternalSignal));
            let stream = (ShardId(0), StreamKind::Operation(OperationKind::ExternalSignal));
            let first = cursor.page(repo.as_ref(), stream, 7).await.unwrap();
            prop_assert_eq!(first.len(), 7);
            let expected = state.transition_seq;
            state.transition_seq = expected.next();
            for id in 1..=lower { insert(&mut state, id); }
            let transition = Transition { expected_seq: expected, next_state: state.clone(), history_events: Default::default(), event_principals: Default::default(), request_dedupe_ops: Default::default(), activity_ops: Default::default(), timer_ops: Default::default(), dispatch_ops: Default::default(), events_numbered_at_close: 0, workflow_task_heartbeat_timed_out: false, growth_limits: None, current_run_seen: None };
            repo.commit_transition(state.run_key, transition, WriteFence::Unfenced).await.unwrap();
            let mut remaining = Vec::new();
            loop {
                let rows = cursor.page(repo.as_ref(), stream, 7).await.unwrap();
                if rows.is_empty() { break; }
                remaining.extend(rows);
            }
            prop_assert_eq!(remaining.len(), usize::try_from(count).unwrap() - 7);
            let next = cursor.page(repo.as_ref(), stream, 100).await.unwrap();
            prop_assert!(matches!(next.first(), Some(Work::Operation(row)) if row.incarnation.key.initiating_event == 1));

            let executor = Arc::new(RecordingExecutor::new(false));
            let cancel = CancellationToken::new();
            let worker = tokio::spawn(run(repo, executor.clone(), owner(), cancel.clone(), clock.clone()));
            for _ in 0..40 {
                tokio::time::advance(Duration::from_millis(200)).await;
                for _ in 0..16 { tokio::task::yield_now().await; }
            }
            cancel.cancel(); worker.await.unwrap();
            prop_assert_eq!(executor.seen.lock().unwrap().len(), usize::try_from(2 * (count + lower)).unwrap());
            prop_assert!(executor.peak.load(Ordering::SeqCst) <= MAX_IN_FLIGHT);
            prop_assert_eq!(executor.active.load(Ordering::SeqCst), 0);
            Ok(())
        })?;
    }

    // Feature: outbound-dispatch-recovery, Property 4: Ownership changes cannot authorize stale commits
    #[test]
    fn attempt_cannot_borrow_a_replacement_acquisition(same_epoch in any::<bool>(), epoch in 1u64..100) {
        let owner = owner();
        let original = Attempt::capture(&owner, ShardId(0)).unwrap();
        owner.write().unwrap().record_acquired(ShardId(0), if same_epoch { original.acquisition.epoch } else { ShardEpoch(epoch + 1) });
        owner.write().unwrap().mark_active(ShardId(0));
        prop_assert!(original.validate(&owner).is_err());
        prop_assert!(original.acquisition.cancel.is_cancelled());
        prop_assert!(Attempt::capture(&owner, ShardId(0)).unwrap().validate(&owner).is_ok());
    }
}

#[test]
fn refresh_preserves_partial_visits_and_forgets_inactive_offsets() {
    let owner = Arc::new(RwLock::new(ShardOwner::new(5)));
    for home in [ShardId(0), ShardId(2), ShardId(4)] {
        owner.write().unwrap().record_acquired(home, ShardEpoch(1));
        owner.write().unwrap().mark_active(home);
    }
    let mut discovery = Discovery::default();
    discovery.refresh(&owner, &[]);
    assert_eq!(discovery.next(), Some((ShardId(0), StreamKind::Intent)));
    discovery.refresh(&owner, &[]);
    assert_eq!(
        discovery.next(),
        Some((ShardId(0), StreamKind::Publication))
    );
    assert_eq!(discovery.next(), Some((ShardId(2), StreamKind::Intent)));
    {
        let mut owner = owner.write().unwrap();
        owner.mark_draining(ShardId(2));
        owner.record_acquired(ShardId(3), ShardEpoch(1));
        owner.mark_active(ShardId(3));
    }
    discovery.refresh(&owner, &[]);
    assert_eq!(discovery.offsets.get(&ShardId(0)), Some(&1));
    assert!(!discovery.offsets.contains_key(&ShardId(2)));
    assert_eq!(discovery.offsets.get(&ShardId(3)), Some(&0));
    assert_eq!(discovery.next(), Some((ShardId(3), StreamKind::Intent)));
    discovery.refresh(&owner, &[]);
    assert_eq!(
        discovery.next(),
        Some((ShardId(3), StreamKind::Publication))
    );
    for home in [ShardId(0), ShardId(3), ShardId(4)] {
        owner.write().unwrap().mark_draining(home);
    }
    discovery.refresh(&owner, &[]);
    assert!(discovery.next().is_none());
    assert!(discovery.offsets.is_empty());
    owner
        .write()
        .unwrap()
        .record_acquired(ShardId(0), ShardEpoch(2));
    owner.write().unwrap().mark_active(ShardId(0));
    discovery.refresh(&owner, &[]);
    assert_eq!(discovery.next(), Some((ShardId(0), StreamKind::Intent)));
}

#[tokio::test(start_paused = true)]
async fn admission_is_bounded_and_shutdown_drops_blocked_attempts() {
    let clock: Arc<dyn Clock> = Arc::new(TestClock::new());
    let (repo, _) = fixture(100, clock.clone()).await;
    let executor = Arc::new(RecordingExecutor::new(true));
    let cancel = CancellationToken::new();
    let worker = tokio::spawn(run(
        repo,
        executor.clone(),
        owner(),
        cancel.clone(),
        clock.clone(),
    ));
    tokio::time::timeout(Duration::from_secs(10), executor.reached.notified())
        .await
        .unwrap();
    assert_eq!(executor.active.load(Ordering::SeqCst), MAX_PER_HOME);
    cancel.cancel();
    worker.await.unwrap();
    assert_eq!(executor.peak.load(Ordering::SeqCst), MAX_PER_HOME);
    assert_eq!(executor.active.load(Ordering::SeqCst), 0);
}

fn start_on_home(home: ShardId, homes: u32, now: OffsetDateTime) -> Transition {
    let mut start = crate::runtime::tests::sample_start_request(None, None);
    start.now = now;
    start.request.received_at = start.now;
    start.workflow_id = (0..10_000)
        .map(|n| WorkflowId(format!("home-{n}")))
        .find(|id| {
            tokeira_types::execution_home_bundle(
                start.namespace_id.0.as_bytes(),
                id.0.as_bytes(),
                homes,
            ) == home
        })
        .unwrap();
    start.run_key = RunKey::derive(start.namespace_id, &start.workflow_id, start.run_id);
    BasicKernel
        .apply(LoadedRun::Absent, Command::Start(start))
        .unwrap()
}

#[tokio::test(start_paused = true)]
async fn blocked_home_cannot_take_another_homes_admission() {
    let clock: Arc<dyn Clock> = Arc::new(TestClock::new());
    let repo = Arc::new(InMemoryStore::with_shard_count(2).with_clock(clock.clone()));
    let mut ownership = ShardOwner::new(2);
    for home in [ShardId(0), ShardId(1)] {
        let mut transition = start_on_home(home, 2, clock.now());
        for event in 100..200 {
            insert(&mut transition.next_state, event);
        }
        repo.commit_transition(
            transition.next_state.run_key,
            transition,
            WriteFence::Unfenced,
        )
        .await
        .unwrap();
        ownership.record_acquired(home, ShardEpoch(1));
        ownership.mark_active(home);
    }
    let executor = Arc::new(RecordingExecutor::new(true));
    let cancel = CancellationToken::new();
    let worker = tokio::spawn(run(
        repo,
        executor.clone(),
        Arc::new(RwLock::new(ownership)),
        cancel.clone(),
        clock.clone(),
    ));
    tokio::time::timeout(Duration::from_secs(10), async {
        while executor.active.load(Ordering::SeqCst) < 2 * MAX_PER_HOME {
            executor.reached.notified().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        *executor.homes.lock().unwrap(),
        BTreeSet::from([ShardId(0), ShardId(1)])
    );
    assert_eq!(executor.active.load(Ordering::SeqCst), 2 * MAX_PER_HOME);
    cancel.cancel();
    worker.await.unwrap();
    assert_eq!(executor.peak.load(Ordering::SeqCst), 2 * MAX_PER_HOME);
}

#[derive(Default)]
struct ManyHomesExecutor {
    round_started: tokio::sync::Notify,
    delivered: tokio::sync::Notify,
}

#[async_trait]
impl Executor for ManyHomesExecutor {
    fn operation_kinds(&self) -> &'static [OperationKind] {
        // The driver asks for kinds once per round during stream refresh, so this marks a round.
        self.round_started.notify_one();
        &[
            OperationKind::ChildStart,
            OperationKind::ChildRelease,
            OperationKind::ExternalSignal,
            OperationKind::ExternalCancel,
            OperationKind::NexusStart,
            OperationKind::NexusCancel,
        ]
    }

    fn accepts_intent(&self, _: IntentKind) -> bool {
        false
    }

    async fn deliver(&self, work: Work, _: Attempt) -> Result<()> {
        let Work::Operation(row) = work else {
            panic!("fixture has one operation");
        };
        assert_eq!(row.source_home, ShardId(31));
        assert_eq!(row.incarnation.key.kind, OperationKind::ExternalSignal);
        self.delivered.notify_one();
        Ok(())
    }
}

#[tokio::test(start_paused = true)]
async fn many_homes_discover_new_row_within_one_cycle() {
    let clock: Arc<dyn Clock> = Arc::new(TestClock::new());
    let repo = Arc::new(InMemoryStore::with_shard_count(32).with_clock(clock.clone()));
    let mut ownership = ShardOwner::new(32);
    for home in (0..32).map(ShardId) {
        ownership.record_acquired(home, ShardEpoch(1));
        ownership.mark_active(home);
    }
    let executor = Arc::new(ManyHomesExecutor::default());
    let cancel = CancellationToken::new();
    let worker = tokio::spawn(run(
        repo.clone(),
        executor.clone(),
        Arc::new(RwLock::new(ownership)),
        cancel.clone(),
        clock.clone(),
    ));
    for _ in 0..17 {
        executor.round_started.notified().await;
    }

    let mut start = crate::runtime::tests::sample_start_request(None, None);
    start.now = clock.now();
    start.request.received_at = start.now;
    start.workflow_id = (0..10_000)
        .map(|n| WorkflowId(format!("home-{n}")))
        .find(|id| {
            tokeira_types::execution_home_bundle(
                start.namespace_id.0.as_bytes(),
                id.0.as_bytes(),
                32,
            ) == ShardId(31)
        })
        .unwrap();
    start.run_key = RunKey::derive(start.namespace_id, &start.workflow_id, start.run_id);
    let mut transition = BasicKernel
        .apply(LoadedRun::Absent, Command::Start(start))
        .unwrap();
    insert(&mut transition.next_state, 101);
    transition.next_state.pending_external_cancels.clear();
    assert!(matches!(
        repo.commit_transition(
            transition.next_state.run_key,
            transition,
            WriteFence::Unfenced,
        )
        .await
        .unwrap(),
        CommitResult::Applied { .. }
    ));

    // N + K - 2 = 262 other reads can intervene. Include the delivery read
    // and allow 16 visits per discovery pass (tick or wake). This executor
    // only runs on ticks, even across an offset wrap.
    let deadline_rounds = (256u32 + 8 - 2 + 1).div_ceil(16);
    let delivered =
        tokio::time::timeout(TICK * deadline_rounds, executor.delivered.notified()).await;
    cancel.cancel();
    worker.await.unwrap();
    assert!(delivered.is_ok(), "row was not discovered within 17 ticks");
}

#[derive(Default)]
struct StarvationExecutor {
    delivered: tokio::sync::Notify,
    first_kind_attempts: AtomicUsize,
}

#[async_trait]
impl Executor for StarvationExecutor {
    fn operation_kinds(&self) -> &'static [OperationKind] {
        &[OperationKind::ExternalSignal, OperationKind::ExternalCancel]
    }

    fn accepts_intent(&self, _: IntentKind) -> bool {
        false
    }

    async fn deliver(&self, work: Work, _: Attempt) -> Result<()> {
        let Work::Operation(row) = work else {
            panic!("fixture has operations only");
        };
        assert_eq!(row.source_home, ShardId(0));
        match row.incarnation.key.kind {
            OperationKind::ExternalSignal => {
                self.first_kind_attempts.fetch_add(1, Ordering::SeqCst);
            }
            OperationKind::ExternalCancel => self.delivered.notify_one(),
            kind => panic!("unexpected kind: {kind:?}"),
        }
        Ok(())
    }
}

#[tokio::test(start_paused = true)]
async fn backlogged_first_kind_cannot_starve_another_kind() {
    let clock: Arc<dyn Clock> = Arc::new(TestClock::new());
    const HOMES: u32 = 32;
    const KINDS: u32 = 4;
    let repo = Arc::new(InMemoryStore::with_shard_count(HOMES).with_clock(clock.clone()));
    let mut ownership = ShardOwner::new(HOMES);
    for home in (0..HOMES).map(ShardId) {
        ownership.record_acquired(home, ShardEpoch(1));
        ownership.mark_active(home);
    }
    let mut start = crate::runtime::tests::sample_start_request(None, None);
    start.now = clock.now();
    start.request.received_at = start.now;
    start.workflow_id = (0..10_000)
        .map(|n| WorkflowId(format!("home-{n}")))
        .find(|id| {
            tokeira_types::execution_home_bundle(
                start.namespace_id.0.as_bytes(),
                id.0.as_bytes(),
                HOMES,
            ) == ShardId(0)
        })
        .unwrap();
    start.run_key = RunKey::derive(start.namespace_id, &start.workflow_id, start.run_id);
    let mut transition = BasicKernel
        .apply(LoadedRun::Absent, Command::Start(start))
        .unwrap();
    // Sixteen visits worth of first-kind rows outlast the four-visit deadline.
    // A walk that always starts a home at its first kind lets those rows take
    // all eight of the home's slots on every visit.
    for event in 100..100 + i64::try_from(MAX_PER_HOME * 16).unwrap() {
        insert(&mut transition.next_state, event);
    }
    transition
        .next_state
        .pending_external_cancels
        .retain(|&event, _| event == 101);
    repo.commit_transition(
        transition.next_state.run_key,
        transition,
        WriteFence::Unfenced,
    )
    .await
    .unwrap();
    let executor = Arc::new(StarvationExecutor::default());
    let cancel = CancellationToken::new();
    let worker = tokio::spawn(run(
        repo,
        executor.clone(),
        Arc::new(RwLock::new(ownership)),
        cancel.clone(),
        clock.clone(),
    ));
    // Home zero is visited in rounds 1, 9, 17 and 25. Stop after that fourth
    // visit, before round 33 could give a broken walk a fifth opportunity.
    let cycle_rounds = (HOMES * KINDS).div_ceil(u32::try_from(VISITS_PER_PASS).unwrap());
    let delivered = tokio::time::timeout(
        TICK * ((KINDS - 1) * cycle_rounds + 1),
        executor.delivered.notified(),
    )
    .await;
    cancel.cancel();
    worker.await.unwrap();
    assert!(executor.first_kind_attempts.load(Ordering::SeqCst) >= MAX_PER_HOME);
    assert!(
        delivered.is_ok(),
        "other kind was not delivered within K home visits"
    );
}

struct DeadlineExecutor(
    tokio::sync::mpsc::UnboundedSender<(OperationKey, OffsetDateTime)>,
    bool,
    Arc<dyn Clock>,
);

#[async_trait]
impl Executor for DeadlineExecutor {
    fn operation_kinds(&self) -> &'static [OperationKind] {
        &[OperationKind::NexusStart, OperationKind::NexusCancel]
    }
    fn accepts_intent(&self, _: IntentKind) -> bool {
        false
    }
    async fn deliver(&self, work: Work, _: Attempt) -> Result<()> {
        let Work::Operation(row) = work else {
            panic!("operation");
        };
        self.0.send((row.incarnation.key, self.2.now())).unwrap();
        if self.1 {
            anyhow::bail!("volatile retry");
        }
        Ok(())
    }
}

fn deadline_operation(due: OffsetDateTime) -> tokeira_kernel::PendingNexusOperation {
    tokeira_kernel::PendingNexusOperation {
        delivery_stopped: false,
        operation_id: "retry".into(),
        scheduled_event_id: 100,
        endpoint: "endpoint".into(),
        service: "service".into(),
        operation: "operation".into(),
        schedule_to_close_timeout: None,
        schedule_to_start_timeout: None,
        start_to_close_timeout: None,
        scheduled_at: due - time::Duration::seconds(1),
        started: false,
        started_at: None,
        attempt: 1,
        last_attempt_complete_time: None,
        last_attempt_failure: None,
        next_attempt_at: Some(due),
        operation_token: String::new(),
        input: Default::default(),
        cancellation: None,
    }
}

async fn commit_starts(
    repo: &Repo,
    home: ShardId,
    homes: u32,
    now: OffsetDateTime,
    due: usize,
    future: usize,
) -> RunKey {
    let mut start = start_on_home(home, homes, now);
    for event in 0..due + future {
        let mut op = deadline_operation(if event < due {
            now
        } else {
            now + time::Duration::hours(1)
        });
        op.scheduled_event_id += event as i64;
        op.operation_id = event.to_string();
        start
            .next_state
            .pending_nexus_operations
            .insert(op.operation_id.clone(), op);
    }
    let run = start.next_state.run_key;
    assert!(matches!(
        repo.commit_transition(run, start, WriteFence::Unfenced)
            .await
            .unwrap(),
        CommitResult::Applied { .. }
    ));
    run
}

fn take_limits(repo: &Repo, kind: OperationKind) -> Vec<usize> {
    std::mem::take(&mut *repo.outbound_reads.lock().unwrap())
        .into_iter()
        .filter_map(|read| match read {
            OutboundRead::Operation {
                kind: observed,
                limit,
                ..
            } if kind == observed => Some(limit),
            _ => None,
        })
        .collect()
}

struct CountingStarts {
    breakers: crate::circuit_breaker::Breakers,
    repo: Arc<Repo>,
    delivered: Mutex<Vec<i64>>,
}

#[async_trait]
impl Executor for CountingStarts {
    fn breakers(&self) -> Option<&crate::circuit_breaker::Breakers> {
        Some(&self.breakers)
    }
    fn operation_kinds(&self) -> &'static [OperationKind] {
        &[OperationKind::NexusStart]
    }
    fn accepts_intent(&self, _: IntentKind) -> bool {
        false
    }
    async fn deliver(&self, work: Work, attempt: Attempt) -> Result<()> {
        let Work::Operation(row) = work else {
            unreachable!()
        };
        let key = row.incarnation.key;
        let LoadedRun::Existing(state) = self.repo.load_run(key.source_run).await? else {
            panic!("missing run")
        };
        assert!(tokeira_storage::derive_operations(&state, row.source_home)?.contains(&row));
        let permit = match attempt.take_reservation() {
            Some(permit) => permit,
            None => {
                let operation = state
                    .pending_nexus_operations
                    .values()
                    .find(|op| op.scheduled_event_id == key.initiating_event)
                    .unwrap();
                self.breakers.after_load(
                    &row,
                    crate::circuit_breaker::Destination::nexus(
                        state.namespace_id,
                        &operation.endpoint,
                        false,
                    ),
                    row.due_at,
                )?
            }
        };
        self.repo.read_history(key.source_run, 0, 1).await?;
        self.delivered.lock().unwrap().push(key.initiating_event);
        permit.finish(false, row.due_at);
        Ok(())
    }
}

#[tokio::test(start_paused = true)]
async fn breaker_overflow_never_blocks_a_healthy_start_found_by_scan() {
    let clock = Arc::new(TestClock::new());
    let repo = Arc::new(Repo::with_inner(
        InMemoryStore::default().with_clock(clock.clone()),
    ));
    let executor = Arc::new(CountingStarts {
        breakers: Default::default(),
        repo: repo.clone(),
        delivered: Default::default(),
    });
    let pool = &executor.breakers;
    let mut pass = OutboundPass::new(
        repo.clone(),
        executor.clone(),
        owner(),
        CancellationToken::new(),
        clock.clone(),
        None,
    );
    let stream = (ShardId(0), StreamKind::Operation(OperationKind::NexusStart));
    pass.discovery
        .refresh(&pass.owner, executor.operation_kinds());
    let mut start = start_on_home(ShardId(0), 1, clock.now());
    let mut op = deadline_operation(clock.now());
    op.endpoint = "orders".into();
    op.scheduled_at = clock.now();
    op.next_attempt_at = None;
    op.scheduled_event_id = 2 * RETRY_SLOTS as i64 + 1;
    start
        .next_state
        .pending_nexus_operations
        .insert(op.operation_id.clone(), op);
    let CommitResult::Applied { new_state } = repo
        .commit_transition(start.next_state.run_key, start, WriteFence::Unfenced)
        .await
        .unwrap()
    else {
        panic!("source commit")
    };
    let mut row = tokeira_storage::derive_operations(&new_state, ShardId(0))
        .unwrap()
        .pop()
        .unwrap();
    let healthy = row.incarnation.key.initiating_event;
    let down =
        crate::circuit_breaker::Destination::nexus(new_state.namespace_id, "payments", false);
    for _ in 0..6 {
        pool.admit(down.clone(), clock.now())
            .unwrap()
            .finish(true, clock.now());
    }
    for event in 1..=RETRY_SLOTS {
        row.incarnation.key.initiating_event = event as i64;
        assert!(pool.after_load(&row, down.clone(), clock.now()).is_err());
    }
    // These events share the low bits of the old XOR bucket. Rediscover
    // the refused one first on every pass, including after each failed probe.
    row.incarnation.key.initiating_event = healthy - RETRY_SLOTS as i64;
    for cycle in 1..=3 {
        let now = clock.now();
        assert!(pool.before_load(row.incarnation, now).unwrap().is_none());
        assert!(pool.after_load(&row, down.clone(), now).is_err());
        pass.read_page(stream, PageRead::Discovery).await;
        assert_eq!(pass.tasks.len(), 1, "discovery pass {cycle}");
        let result = pass.tasks.join_next_with_id().await.unwrap();
        pass.complete(result);
        assert_eq!(*executor.delivered.lock().unwrap(), vec![healthy; cycle]);
        // The empty page closes this scan. The counting transport leaves
        // the descriptor committed so the next pass has the same order.
        pass.read_page(stream, PageRead::Discovery).await;
        assert!(pass.tasks.is_empty());
        tokio::time::advance(Duration::from_secs(61)).await;
        pool.admit(down.clone(), clock.now())
            .unwrap()
            .finish(true, clock.now());
    }
}

#[tokio::test(start_paused = true)]
async fn breaker_held_starts_cost_only_the_same_pages_as_future_retries() {
    for held in [false, true] {
        let clock = Arc::new(TestClock::new());
        let now = clock.now();
        let repo = Arc::new(Repo::with_inner(
            InMemoryStore::default().with_clock(clock.clone()),
        ));
        let executor = Arc::new(CountingStarts {
            breakers: Default::default(),
            repo: repo.clone(),
            delivered: Default::default(),
        });
        let pool = &executor.breakers;
        let mut start = start_on_home(ShardId(0), 1, now);
        let ns = start.next_state.namespace_id;
        let down = crate::circuit_breaker::Destination::nexus(ns, "endpoint", false);
        for _ in 0..6 {
            pool.admit(down.clone(), now).unwrap().finish(true, now);
        }
        for i in 0..1000 {
            let mut op = deadline_operation(now + time::Duration::hours(1));
            op.scheduled_at = now;
            if held {
                op.next_attempt_at = None;
            }
            op.scheduled_event_id += i;
            op.operation_id = i.to_string();
            start
                .next_state
                .pending_nexus_operations
                .insert(op.operation_id.clone(), op);
        }
        let run = start.next_state.run_key;
        let CommitResult::Applied { new_state } = repo
            .commit_transition(run, start, WriteFence::Unfenced)
            .await
            .unwrap()
        else {
            panic!("source")
        };
        let rows = tokeira_storage::derive_operations(&new_state, ShardId(0)).unwrap();
        assert_eq!(rows.len(), 1000);
        if held {
            for row in &rows {
                assert!(pool.after_load(row, down.clone(), now).is_err());
            }
        }
        let mut pass = OutboundPass::new(
            repo.clone(),
            executor.clone(),
            owner(),
            CancellationToken::new(),
            clock,
            None,
        );
        let stream = (ShardId(0), StreamKind::Operation(OperationKind::NexusStart));
        pass.discovery
            .refresh(&pass.owner, executor.operation_kinds());
        *repo.observed_loads.lock().unwrap() = Some(Vec::new());
        let recorder = DebuggingRecorder::new();
        let _metrics = metrics::set_default_local_recorder(&recorder);
        for _ in 0..=125 {
            pass.read_page(stream, PageRead::Discovery).await;
            assert!(pass.tasks.is_empty());
        }
        assert_eq!(take_limits(&repo, OperationKind::NexusStart), [8; 126]);
        assert!(matches!(
            pass.discovery.streams[&stream].1.start(),
            PageStart::Operation(None)
        ));
        assert!(
            repo.observed_loads
                .lock()
                .unwrap()
                .as_ref()
                .unwrap()
                .is_empty()
        );
        assert_eq!(repo.history_reads.load(Ordering::SeqCst), 0);
        if held {
            let mut request = crate::runtime::tests::sample_start_request(None, None);
            request.namespace_id = ns;
            request.now = now;
            request.request.received_at = now;
            let fresh_run = RunKey::derive(ns, &request.workflow_id, request.run_id);
            request.run_key = fresh_run;
            let mut fresh = BasicKernel
                .apply(LoadedRun::Absent, Command::Start(request))
                .unwrap();
            let mut op = deadline_operation(now);
            op.scheduled_at = now;
            op.endpoint = "healthy".into();
            op.next_attempt_at = None;
            op.attempt = 0;
            op.scheduled_event_id = 2000;
            let dispatch = tokeira_kernel::DispatchOp::ScheduleNexusOperation {
                operation_id: op.operation_id.clone(),
                endpoint: op.endpoint.clone(),
                service: op.service.clone(),
                operation: op.operation.clone(),
                input: op.input.clone(),
                schedule_to_close_timeout: None,
                schedule_to_start_timeout: None,
                start_to_close_timeout: None,
                originator_run_key: fresh_run,
                scheduled_event_id: op.scheduled_event_id,
                scheduled_at: now,
            };
            fresh
                .next_state
                .pending_nexus_operations
                .insert(op.operation_id.clone(), op);
            let CommitResult::Applied { new_state } = repo
                .commit_transition(fresh_run, fresh, WriteFence::Unfenced)
                .await
                .unwrap()
            else {
                panic!("fresh start")
            };
            pool.publish_committed(&new_state, ShardId(0), &[dispatch], now)
                .unwrap();
            pass.deliver_ready().await;
            assert_eq!(pass.tasks.len(), 1);
            let result = pass.tasks.join_next_with_id().await.unwrap();
            pass.complete(result);
            assert_eq!(*executor.delivered.lock().unwrap(), [2000]);
            assert!(take_limits(&repo, OperationKind::NexusStart).is_empty());
            tokio::time::advance(Duration::from_secs(61)).await;
            pass.deliver_ready().await;
            assert_eq!(pass.tasks.len(), 1);
            let result = pass.tasks.join_next_with_id().await.unwrap();
            pass.complete(result);
            pass.deliver_ready().await;
            assert_eq!(pass.tasks.len(), MAX_PER_HOME);
        }
        let pending = recorder
            .snapshotter()
            .snapshot()
            .into_vec()
            .into_iter()
            .find(|(key, _, _, _)| {
                key.key().name() == crate::metrics::OUTBOUND_PENDING_OBSERVATIONS_TOTAL
            })
            .expect("pending observations")
            .3;
        assert_eq!(pending, DebugValue::Counter(1000));
    }
}

struct HoldStarts(Arc<tokio::sync::Notify>);

#[async_trait]
impl Executor for HoldStarts {
    fn wakeup(&self) -> Option<Arc<tokio::sync::Notify>> {
        Some(self.0.clone())
    }
    fn operation_kinds(&self) -> &'static [OperationKind] {
        &[OperationKind::NexusStart]
    }
    fn accepts_intent(&self, _: IntentKind) -> bool {
        false
    }
    async fn deliver(&self, _: Work, _: Attempt) -> Result<()> {
        std::future::pending().await
    }
}

#[tokio::test(start_paused = true)]
async fn alternating_ticks_and_wakes_share_unspent_follow_on_reads() {
    let clock: Arc<dyn Clock> = Arc::new(TestClock::new());
    let repo = Arc::new(Repo::with_inner(
        InMemoryStore::with_shard_count(16).with_clock(clock.clone()),
    ));
    let mut pass = OutboundPass::new(
        repo.clone(),
        Arc::new(ManyHomesExecutor::default()),
        Arc::new(RwLock::new(ShardOwner::new(16))),
        CancellationToken::new(),
        clock.clone(),
        None,
    );
    for home in (0..16).map(ShardId) {
        commit_starts(&repo, home, 16, clock.now(), 0, 2 * ROWS_PER_VISIT).await;
        let mut owner = pass.owner.write().unwrap();
        owner.record_acquired(home, ShardEpoch(1));
        owner.mark_active(home);
        pass.home_in_flight.insert(home, MAX_PER_HOME - 1);
    }
    for _ in 0..2 {
        for _ in 0..4 {
            pass.discover(DiscoveryPass::Tick).await;
            pass.discover(DiscoveryPass::Wake).await;
            tokio::time::advance(TICK).await;
        }
        let reads = std::mem::take(&mut *repo.outbound_reads.lock().unwrap());
        for home in (0..16).map(ShardId) {
            let limits: Vec<_> = reads
                .iter()
                .filter_map(|read| match read {
                    OutboundRead::Operation {
                        home: h,
                        kind: OperationKind::NexusStart,
                        limit,
                        ..
                    } if *h == home => Some(*limit),
                    _ => None,
                })
                .collect();
            assert_eq!(limits, [1, 7], "home {home:?}");
        }
    }
}

#[tokio::test(start_paused = true)]
async fn wake_bursts_share_one_follow_on_allowance_between_ticks() {
    let clock: Arc<dyn Clock> = Arc::new(TestClock::new());
    let repo = Arc::new(Repo::with_inner(
        InMemoryStore::default().with_clock(clock.clone()),
    ));
    let bursts = 10;
    commit_starts(
        &repo,
        ShardId(0),
        1,
        clock.now(),
        MAX_PER_HOME - 1,
        (2 * bursts + 2) * ROWS_PER_VISIT,
    )
    .await;
    let wake = Arc::new(tokio::sync::Notify::new());
    let cancel = CancellationToken::new();
    let worker = tokio::spawn(run(
        repo.clone(),
        Arc::new(HoldStarts(wake.clone())),
        owner(),
        cancel.clone(),
        clock,
    ));
    let started = Instant::now();
    for round in 0..=bursts {
        if round != 0 {
            for _ in 0..32 {
                wake.notify_one();
            }
        }
        // Notify wakes the registered waiter and retains one permit
        // from the rest of the burst. Each pass visits three streams.
        let first_pages = if round == 0 { 3 } else { 6 };
        while repo.outbound_reads.lock().unwrap().len() < first_pages {
            repo.outbound_read.notified().await;
        }
        tokio::task::yield_now().await;
        let limits = take_limits(&repo, OperationKind::NexusStart);
        match round {
            0 => assert_eq!(limits, [8]),
            1..=8 => assert_eq!(limits, [1, 7, 1, 7]),
            _ => assert_eq!(limits, [1, 1]),
        }
    }
    assert!(started.elapsed() < TICK);
    tokio::time::advance(TICK).await;
    while repo.outbound_reads.lock().unwrap().len() < 3 {
        repo.outbound_read.notified().await;
    }
    cancel.cancel();
    worker.await.unwrap();
    assert_eq!(take_limits(&repo, OperationKind::NexusStart), [1, 7]);
}

#[test]
fn resume_preserves_the_captured_intent_and_publication_bounds() {
    let last = IntentKey {
        source_run: RunKey::new(),
        close_seq: tokeira_types::TransitionSeq(2),
        kind: IntentKind::ChildResult,
        ordinal: 9,
    };
    let preceding = IntentKey { ordinal: 3, ..last };
    let mut intent = Cursor::Intent {
        bound: ScanBound::Through(last),
        after: Some(last),
    };
    intent.resume(PageStart::Intent(Some(preceding)));
    assert!(
        matches!(intent, Cursor::Intent { bound: ScanBound::Through(b), after: Some(a) }
        if b == last && a == preceding)
    );
    let last = uuid::Uuid::from_u128(9);
    let mut publication = Cursor::Publication {
        bound: ScanBound::Through(last),
        after: Some(last),
    };
    publication.resume(PageStart::Publication(None));
    assert!(
        matches!(publication, Cursor::Publication { bound: ScanBound::Through(b), after: None }
        if b == last)
    );
}

#[tokio::test(start_paused = true)]
async fn a_full_home_leaves_its_follow_on_allowance_for_the_next_wake() {
    let clock: Arc<dyn Clock> = Arc::new(TestClock::new());
    let repo = Arc::new(Repo::with_inner(
        InMemoryStore::default().with_clock(clock.clone()),
    ));
    let home = ShardId(0);
    let mut start = start_on_home(home, 1, clock.now());
    let run = start.next_state.run_key;
    for event in 100..=103 {
        insert(&mut start.next_state, event);
    }
    start
        .next_state
        .pending_external_cancels
        .retain(|&id, _| id == 102);
    assert!(matches!(
        repo.commit_transition(run, start, WriteFence::Unfenced)
            .await
            .unwrap(),
        CommitResult::Applied { .. }
    ));
    let mut pass = OutboundPass::new(
        repo.clone(),
        Arc::new(RecordingExecutor::new(false)),
        owner(),
        CancellationToken::new(),
        clock,
        None,
    );
    pass.home_in_flight.insert(home, MAX_PER_HOME - 1);
    for initiating_event in [100, 101] {
        pass.busy.insert(Key::Operation(
            OperationKey {
                source_run: run,
                kind: OperationKind::ExternalSignal,
                initiating_event,
            },
            0,
            0,
        ));
    }

    // The first signal is busy. The cancel takes the last slot before
    // the signal stream gets its second page.
    pass.discover(DiscoveryPass::Tick).await;
    assert_eq!(take_limits(&repo, OperationKind::ExternalSignal), [1]);
    assert_eq!(pass.discovery.follow_on_remaining, FOLLOW_ON_ALLOWANCE);
    let result = pass.tasks.join_next_with_id().await.unwrap();
    pass.complete(result);

    pass.discover(DiscoveryPass::Wake).await;
    assert_eq!(
        take_limits(&repo, OperationKind::ExternalSignal),
        [1, ROWS_PER_VISIT - 1]
    );
    // The short page returns two signals even though only one fits.
    assert_eq!(pass.discovery.follow_on_remaining, FOLLOW_ON_ALLOWANCE - 2);
    let result = pass.tasks.join_next_with_id().await.unwrap();
    pass.complete(result);
    assert!(
        pass.executor
            .seen
            .lock()
            .unwrap()
            .contains(&(OperationKind::ExternalSignal, 102))
    );
}

#[tokio::test(start_paused = true)]
async fn an_empty_follow_on_spends_one_read_and_wakes_cannot_refill_it() {
    let clock: Arc<dyn Clock> = Arc::new(TestClock::new());
    let repo = Arc::new(Repo::with_inner(
        InMemoryStore::default().with_clock(clock.clone()),
    ));
    let home = ShardId(0);
    commit_starts(&repo, home, 1, clock.now(), 0, 1).await;
    let mut pass = OutboundPass::new(
        repo.clone(),
        Arc::new(HoldStarts(Default::default())),
        owner(),
        CancellationToken::new(),
        clock,
        None,
    );
    pass.home_in_flight.insert(home, MAX_PER_HOME - 1);
    pass.discovery.follow_on_remaining = 1;
    pass.discover(DiscoveryPass::Wake).await;
    assert_eq!(take_limits(&repo, OperationKind::NexusStart), [1, 1]);
    assert_eq!(pass.discovery.follow_on_remaining, 0);
    pass.discover(DiscoveryPass::Wake).await;
    assert_eq!(take_limits(&repo, OperationKind::NexusStart), [1]);
    assert!(pass.tasks.is_empty());
}

#[tokio::test(start_paused = true)]
async fn cooldown_follow_on_preserves_the_next_signal_and_admission_limit() {
    let clock: Arc<dyn Clock> = Arc::new(TestClock::new());
    let repo = Arc::new(Repo::with_inner(
        InMemoryStore::default().with_clock(clock.clone()),
    ));
    let home = ShardId(0);
    let mut start = start_on_home(home, 1, clock.now());
    for event in 100..110 {
        insert(&mut start.next_state, event);
    }
    start.next_state.pending_external_cancels.clear();
    assert!(matches!(
        repo.commit_transition(start.next_state.run_key, start, WriteFence::Unfenced)
            .await
            .unwrap(),
        CommitResult::Applied { .. }
    ));
    let mut pass = OutboundPass::new(
        repo.clone(),
        Arc::new(RecordingExecutor::new(false)),
        owner(),
        CancellationToken::new(),
        clock,
        None,
    );
    pass.home_in_flight.insert(home, MAX_PER_HOME - 1);
    let stream = (home, StreamKind::Operation(OperationKind::ExternalSignal));
    for event in 100..=102 {
        if event == 101 {
            pass.discovery.streams.get_mut(&stream).unwrap().1 = Cursor::new(stream.1);
        }
        pass.discover(DiscoveryPass::Tick).await;
        let limits = take_limits(&repo, OperationKind::ExternalSignal);
        if event == 101 {
            assert_eq!(limits, [1, 7]);
        } else {
            assert_eq!(limits, [1]);
        }
        assert_eq!(pass.tasks.len(), 1);
        let result = pass.tasks.join_next_with_id().await.unwrap();
        pass.complete(result);
        assert!(
            pass.executor
                .seen
                .lock()
                .unwrap()
                .contains(&(OperationKind::ExternalSignal, event))
        );
    }
}

#[tokio::test(start_paused = true)]
async fn partial_home_resumes_without_visiting_a_stream_twice() {
    let repo = Arc::new(Repo::default());
    let clock: Arc<dyn Clock> = Arc::new(TestClock::new());
    let (tx, _rx) = tokio::sync::mpsc::unbounded_channel();
    let mut pass = OutboundPass::new(
        repo.clone(),
        Arc::new(DeadlineExecutor(tx, false, clock.clone())),
        owner(),
        CancellationToken::new(),
        clock,
        None,
    );
    pass.discovery
        .refresh(&pass.owner, pass.executor.operation_kinds());
    assert_eq!(
        pass.discovery.next(),
        Some((ShardId(0), StreamKind::Operation(OperationKind::NexusStart)))
    );
    pass.discover(DiscoveryPass::Tick).await;
    assert!(matches!(
        &repo.outbound_reads.lock().unwrap()[..],
        [
            OutboundRead::Operation {
                kind: OperationKind::NexusCancel,
                ..
            },
            OutboundRead::Intent,
            OutboundRead::Publication
        ]
    ));
    assert_eq!(
        pass.discovery.next(),
        Some((
            ShardId(0),
            StreamKind::Operation(OperationKind::NexusCancel)
        ))
    );
}

#[tokio::test(start_paused = true)]
async fn seventeen_nexus_streams_read_at_most_sixteen_full_visits_per_pass() {
    let clock: Arc<dyn Clock> = Arc::new(TestClock::new());
    let repo = Arc::new(Repo::with_inner(
        InMemoryStore::with_shard_count(32).with_clock(clock.clone()),
    ));
    let mut pass = OutboundPass::new(
        repo.clone(),
        Arc::new(HoldStarts(Arc::default())),
        Arc::new(RwLock::new(ShardOwner::new(32))),
        CancellationToken::new(),
        clock.clone(),
        None,
    );
    for home in (0..17).map(ShardId) {
        commit_starts(&repo, home, 32, clock.now(), 0, 8).await;
        let mut owner = pass.owner.write().unwrap();
        owner.record_acquired(home, ShardEpoch(1));
        owner.mark_active(home);
        pass.home_in_flight.insert(home, 1);
    }
    pass.discovery
        .refresh(&pass.owner, pass.executor.operation_kinds());
    pass.discovery
        .streams
        .retain(|(_, kind), _| matches!(kind, StreamKind::Operation(OperationKind::NexusStart)));
    assert_eq!(pass.discovery.streams.len(), 17);
    pass.visit_streams(DiscoveryPass::Tick).await;
    let reads = std::mem::take(&mut *repo.outbound_reads.lock().unwrap());
    assert_eq!(reads.len(), 32);
    for (index, home) in (0..16).map(ShardId).enumerate() {
        assert!(
            matches!(reads[index], OutboundRead::Operation { home: h, limit: 7, after: None, .. } if h == home)
        );
        assert!(
            matches!(reads[16 + index], OutboundRead::Operation { home: h, limit: 1, after: Some(key), .. } if h == home && key.initiating_event == 106)
        );
        let stream = (home, StreamKind::Operation(OperationKind::NexusStart));
        assert!(matches!(pass.discovery.streams[&stream].1.start(),
            PageStart::Operation(Some(key)) if key.initiating_event == 107));
    }
    assert_eq!(pass.discovery.next().unwrap().0, ShardId(16));
}

struct WorkerReplies {
    wake: Arc<tokio::sync::Notify>,
    issued: tokio::sync::mpsc::UnboundedSender<crate::NexusDeliveryAuthority>,
}

#[async_trait]
impl Executor for WorkerReplies {
    fn wakeup(&self) -> Option<Arc<tokio::sync::Notify>> {
        Some(self.wake.clone())
    }
    fn operation_kinds(&self) -> &'static [OperationKind] {
        &[OperationKind::NexusStart]
    }
    fn accepts_intent(&self, _: IntentKind) -> bool {
        false
    }
    async fn deliver(&self, work: Work, attempt: Attempt) -> Result<()> {
        let Work::Operation(row) = work else { panic!() };
        self.issued
            .send(crate::NexusDeliveryAuthority::new(
                row,
                attempt,
                OffsetDateTime::UNIX_EPOCH,
                Duration::from_secs(10),
            ))
            .unwrap();
        Ok(())
    }
}

impl Admitted {
    /// The first attempt at the first row of its stream.
    fn first(key: Key, stream: Stream) -> Self {
        Self {
            key,
            stream,
            after: PageStart::Operation(None),
            prior_failures: 0,
            waited_for: None,
            began: Instant::now(),
            announced: false,
        }
    }
}

fn fill_cooldowns(retry: &mut Cooldowns) {
    for id in 0..RETRY_SLOTS {
        retry.insert(
            Key::Publication(uuid::Uuid::from_u128(id as u128)),
            Retry {
                failures: 0,
                stream: (ShardId(0), StreamKind::Publication),
                due: Instant::now() + Duration::from_secs(1),
                after: PageStart::Publication(None),
                pending: false,
                waits_for: None,
            },
        );
    }
    assert_eq!(retry.entries.len(), RETRY_SLOTS);
    assert_eq!(
        retry.eviction.len() + retry.pending.values().map(BTreeSet::len).sum::<usize>(),
        RETRY_SLOTS
    );
}

#[tokio::test(start_paused = true)]
async fn stopped_starts_cost_no_reads_before_another_namespaces_first_delivery() {
    let clock: Arc<dyn Clock> = Arc::new(TestClock::new());
    let repo = Arc::new(Repo::with_inner(
        InMemoryStore::default().with_clock(clock.clone()),
    ));
    // Keep more stops than retry slots, spread across small runs so
    // committing each stop does not repeatedly copy one enormous state.
    let mut starts: Vec<_> = (0..RETRY_SLOTS / MAX_PER_HOME + 2)
        .map(|_| start_on_home(ShardId(0), 1, clock.now()))
        .collect();
    starts.sort_by_key(|start| start.next_state.run_key);
    let mut later = starts.pop().unwrap();
    let fresh = later.next_state.run_key;
    let mut op = deadline_operation(clock.now());
    op.next_attempt_at = None;
    later
        .next_state
        .pending_nexus_operations
        .insert(op.operation_id.clone(), op.clone());
    for mut start in starts {
        assert_ne!(start.next_state.namespace_id, later.next_state.namespace_id);
        let run = start.next_state.run_key;
        for event in 0..MAX_PER_HOME {
            let mut pending = op.clone();
            pending.operation_id = event.to_string();
            pending.scheduled_event_id += event as i64;
            start
                .next_state
                .pending_nexus_operations
                .insert(pending.operation_id.clone(), pending);
        }
        let CommitResult::Applied {
            new_state: mut state,
        } = repo
            .commit_transition(run, start, WriteFence::Unfenced)
            .await
            .unwrap()
        else {
            panic!("start commit")
        };
        let rows = tokeira_storage::derive_operations(&state, ShardId(0)).unwrap();
        assert_eq!(rows.len(), MAX_PER_HOME);
        for (event, row) in rows.into_iter().enumerate() {
            let stop = BasicKernel
                .apply(
                    LoadedRun::Existing(state),
                    Command::NexusDeliveryStopped {
                        operation_id: event.to_string(),
                        incarnation: row.incarnation,
                        now: clock.now(),
                    },
                )
                .unwrap();
            let CommitResult::Applied { new_state } = repo
                .commit_transition(run, stop, WriteFence::Unfenced)
                .await
                .unwrap()
            else {
                panic!("stop commit")
            };
            state = new_state;
        }
    }

    let (issued, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let mut pass = OutboundPass::new(
        repo,
        Arc::new(WorkerReplies {
            wake: Default::default(),
            issued,
        }),
        owner(),
        CancellationToken::new(),
        clock,
        None,
    );
    let stream = (ShardId(0), StreamKind::Operation(OperationKind::NexusStart));
    let scan = || {
        pass.repo.read_operation_page(
            stream.0,
            OperationKind::NexusStart,
            ScanBound::Capture,
            None,
            ROWS_PER_VISIT,
        )
    };
    assert!(scan().await.unwrap().rows.is_empty());
    assert!(matches!(
        pass.repo
            .commit_transition(fresh, later, WriteFence::Unfenced)
            .await
            .unwrap(),
        CommitResult::Applied { .. }
    ));
    let rows = scan().await.unwrap().rows;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].incarnation.key.source_run, fresh);
    take_limits(&pass.repo, OperationKind::NexusStart);
    pass.home_in_flight.insert(stream.0, MAX_PER_HOME - 1);
    pass.discover(DiscoveryPass::Wake).await;
    assert_eq!(take_limits(&pass.repo, OperationKind::NexusStart), [1]);
    let result = pass.tasks.join_next_with_id().await.unwrap();
    pass.complete(result);
    let delivery = rx.try_recv().unwrap();
    assert_eq!(delivery.row.incarnation.key.source_run, fresh);
    assert_eq!(pass.nexus[&stream].state().gates.len(), 1);
}

#[tokio::test(start_paused = true)]
async fn held_reply_resumes_at_first_eligible_start_without_a_slot() {
    let clock: Arc<dyn Clock> = Arc::new(TestClock::new());
    let repo = Arc::new(Repo::with_inner(
        InMemoryStore::default().with_clock(clock.clone()),
    ));
    let run = commit_starts(&repo, ShardId(0), 1, clock.now(), 10, 0).await;
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let mut pass = OutboundPass::new(
        repo.clone(),
        Arc::new(DeadlineExecutor(tx, false, clock.clone())),
        owner(),
        CancellationToken::new(),
        clock,
        None,
    );
    let stream = (ShardId(0), StreamKind::Operation(OperationKind::NexusStart));
    let key = Key::Operation(
        OperationKey {
            source_run: run,
            kind: OperationKind::NexusStart,
            initiating_event: 100,
        },
        0,
        1,
    );
    {
        let mut retries = pass.nexus.entry(stream).or_default().state();
        retries.admit(key, PageStart::Operation(None));
        retries.gates.get_mut(&key).unwrap().due = Some(Instant::now() + Duration::from_secs(9));
    }
    pass.home_in_flight.insert(stream.0, MAX_PER_HOME - 1);
    for event in 101..=103 {
        pass.discover(DiscoveryPass::Tick).await;
        let limits = take_limits(&repo, OperationKind::NexusStart);
        if event == 101 {
            assert_eq!(limits, [1, 7]);
        } else {
            assert_eq!(limits, [1]);
        }
        assert_eq!(pass.tasks.len(), 1);
        let result = pass.tasks.join_next_with_id().await.unwrap();
        pass.complete(result);
        assert_eq!(rx.try_recv().unwrap().0.initiating_event, event);
    }
}

struct SignalAndNexus;

#[async_trait]
impl Executor for SignalAndNexus {
    fn operation_kinds(&self) -> &'static [OperationKind] {
        &[OperationKind::ExternalSignal, OperationKind::NexusStart]
    }
    fn accepts_intent(&self, _: IntentKind) -> bool {
        false
    }
    async fn deliver(&self, work: Work, _: Attempt) -> Result<()> {
        let Work::Operation(row) = work else { panic!() };
        assert_eq!(row.incarnation.key.kind, OperationKind::ExternalSignal);
        anyhow::bail!("retry the signal")
    }
}

#[tokio::test(start_paused = true)]
async fn held_and_future_starts_share_the_pass_with_signal_discovery_and_retry() {
    let clock: Arc<dyn Clock> = Arc::new(TestClock::new());
    let repo = Arc::new(Repo::with_inner(
        InMemoryStore::with_shard_count(4).with_clock(clock.clone()),
    ));
    let mut pass = OutboundPass::new(
        repo.clone(),
        Arc::new(SignalAndNexus),
        Arc::new(RwLock::new(ShardOwner::new(4))),
        CancellationToken::new(),
        clock.clone(),
        None,
    );
    let signal_home = ShardId(3);
    for home in (0..4).map(ShardId) {
        let mut start = start_on_home(home, 4, clock.now());
        let state = &mut start.next_state;
        {
            let mut owner = pass.owner.write().unwrap();
            owner.record_acquired(home, ShardEpoch(1));
            owner.mark_active(home);
        }
        if home == signal_home {
            insert(state, 100);
            state.pending_external_cancels.clear();
        } else {
            pass.home_in_flight.insert(home, MAX_PER_HOME - 1);
            let stream = (home, StreamKind::Operation(OperationKind::NexusStart));
            for event in 0..3 * ROWS_PER_VISIT {
                let mut op = deadline_operation(clock.now());
                op.operation_id = event.to_string();
                op.scheduled_event_id += event as i64;
                let key = Key::Operation(
                    OperationKey {
                        source_run: state.run_key,
                        kind: OperationKind::NexusStart,
                        initiating_event: op.scheduled_event_id,
                    },
                    0,
                    op.attempt,
                );
                if home == ShardId(0) {
                    op.next_attempt_at = Some(clock.now() + time::Duration::hours(1));
                } else {
                    let mut retries = pass.nexus.entry(stream).or_default().state();
                    retries.admit(key, PageStart::Operation(None));
                    retries.gates.get_mut(&key).unwrap().due =
                        Some(Instant::now() + Duration::from_secs(9));
                }
                state
                    .pending_nexus_operations
                    .insert(op.operation_id.clone(), op);
            }
        }
        assert!(matches!(
            repo.commit_transition(state.run_key, start, WriteFence::Unfenced)
                .await
                .unwrap(),
            CommitResult::Applied { .. }
        ));
    }

    pass.discover(DiscoveryPass::Tick).await;
    let reads = std::mem::take(&mut *repo.outbound_reads.lock().unwrap());
    let requested: usize = reads
        .iter()
        .map(|read| match read {
            OutboundRead::Operation { limit, .. } => *limit,
            OutboundRead::Intent | OutboundRead::Publication => MAX_PER_HOME,
        })
        .sum();
    assert!(requested <= 128);
    assert_eq!(reads.len(), VISITS_PER_PASS + 3);
    assert!(matches!(
        reads[VISITS_PER_PASS],
        OutboundRead::Operation {
            home: ShardId(0),
            kind: OperationKind::NexusStart,
            limit: 7,
            ..
        }
    ));
    assert!(reads[..VISITS_PER_PASS].iter().any(|read| matches!(read,
        OutboundRead::Operation { home, kind: OperationKind::ExternalSignal, .. } if *home == signal_home)));
    for home in (0..3).map(ShardId) {
        let limits: Vec<_> = reads
            .iter()
            .filter_map(|read| match read {
                OutboundRead::Operation {
                    home: h,
                    kind: OperationKind::NexusStart,
                    limit,
                    ..
                } if *h == home => Some(*limit),
                _ => None,
            })
            .collect();
        assert_eq!(limits, [1, 7]);
    }
    assert_eq!(pass.tasks.len(), 1);
    let result = pass.tasks.join_next_with_id().await.unwrap();
    assert!(result.as_ref().unwrap().1.is_err());
    pass.complete(result);
    let (due, source) = pass.deadline().unwrap();
    assert!(matches!(
        source,
        DeadlineSource::Retry(Key::Operation(
            OperationKey {
                kind: OperationKind::ExternalSignal,
                ..
            },
            _,
            _
        ))
    ));
    tokio::time::advance(due - Instant::now()).await;
    pass.discover(DiscoveryPass::Tick).await;
    assert_eq!(repo.outbound_reads.lock().unwrap().len(), VISITS_PER_PASS);
    assert_eq!(pass.deadline(), Some((due, source)));
    repo.outbound_reads.lock().unwrap().clear();
    pass.read_deadline(source).await;
    assert!(matches!(&repo.outbound_reads.lock().unwrap()[..],
        [OutboundRead::Operation { home, kind: OperationKind::ExternalSignal, .. }] if *home == signal_home));
    assert_eq!(pass.tasks.len(), 1);
    pass.tasks.join_next().await.unwrap().unwrap().unwrap_err();
}

#[tokio::test(start_paused = true)]
async fn cooldown_deadlines_skip_full_homes_and_keep_eviction_order() {
    let mut cooldowns = Cooldowns::default();
    let now = Instant::now();
    let key = |id| Key::Publication(uuid::Uuid::from_u128(id as u128));
    let retry = |id: usize| Retry {
        failures: 1,
        stream: (
            ShardId(u32::from(id >= RETRY_SLOTS - 1)),
            StreamKind::Publication,
        ),
        due: now + Duration::from_millis(id as u64),
        after: PageStart::Publication(None),
        pending: true,
        waits_for: None,
    };
    for id in 0..RETRY_SLOTS {
        cooldowns.insert(key(id), retry(id));
    }
    let visited = std::cell::Cell::new(0);
    let last = RETRY_SLOTS - 1;
    assert_eq!(
        cooldowns.deadline(|home| {
            visited.set(visited.get() + 1);
            home != ShardId(0)
        }),
        Some((retry(last).due, DeadlineSource::Retry(key(last))))
    );
    assert_eq!(visited.get(), 2);
    cooldowns.consume(key(0)).unwrap();
    assert_eq!(
        cooldowns.deadline(|_| true),
        Some((retry(1).due, DeadlineSource::Retry(key(1))))
    );
    cooldowns.insert(key(RETRY_SLOTS), retry(RETRY_SLOTS));
    assert!(!cooldowns.entries.contains_key(&key(0)));
    cooldowns.consume(key(last)).unwrap();
    cooldowns.insert(key(RETRY_SLOTS + 1), retry(RETRY_SLOTS + 1));
    assert!(!cooldowns.entries.contains_key(&key(1)));
    assert!(cooldowns.entries.contains_key(&key(last)));
    assert_eq!(
        cooldowns.deadline(|_| true),
        Some((retry(2).due, DeadlineSource::Retry(key(2))))
    );
}

#[tokio::test(start_paused = true)]
async fn deadline_selection_uses_published_timers_without_the_nexus_lock() {
    let clock: Arc<dyn Clock> = Arc::new(TestClock::new());
    let repo = pending_nexus_start(clock.clone()).await;
    let (issued, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let mut pass = OutboundPass::new(
        repo,
        Arc::new(WorkerReplies {
            wake: Default::default(),
            issued,
        }),
        owner(),
        CancellationToken::new(),
        clock,
        None,
    );
    pass.discover(DiscoveryPass::Tick).await;
    let delivery = rx.recv().await.unwrap();
    let stream = (ShardId(0), StreamKind::Operation(OperationKind::NexusStart));
    let key = Work::Operation(delivery.row.clone()).key();
    delivery
        .attempt
        .retry_nexus_conversion(&tokeira_types::RandomIdentities, &"bad reply");
    pass.refresh_timers();
    assert!(pass.deadline().is_none(), "the delivery is still busy");
    let (id, result) = pass.tasks.join_next_with_id().await.unwrap().unwrap();
    result.unwrap();
    pass.complete(Ok((id, Err(anyhow::anyhow!("conversion error")))));
    pass.refresh_timers();
    assert!(!pass.retry.entries[&key].pending);
    let other = Key::Publication(uuid::Uuid::nil());
    let due = Instant::now() + Duration::from_secs(1);
    pass.retry.insert(
        other,
        Retry {
            failures: 1,
            stream,
            due,
            after: PageStart::Operation(None),
            pending: true,
            waits_for: None,
        },
    );
    {
        let _guard = pass.nexus[&stream].state();
        assert_eq!(
            pass.deadline(),
            Some((Instant::now(), DeadlineSource::Conversion(stream, key)))
        );
    }
    delivery.attempt.hold_nexus_reply(due);
    pass.refresh_timers();
    let _guard = pass.nexus[&stream].state();
    assert_eq!(pass.deadline(), Some((due, DeadlineSource::Retry(other))));
}

#[tokio::test(start_paused = true)]
async fn ordinary_failures_keep_backoff_when_cooldowns_are_full() {
    let clock: Arc<dyn Clock> = Arc::new(TestClock::new());
    let (repo, state) = fixture(1, clock.clone()).await;
    let mut pass = OutboundPass::new(
        repo,
        Arc::new(RecordingExecutor::new(false)),
        owner(),
        CancellationToken::new(),
        clock,
        None,
    );
    let keys = tokeira_storage::derive_operations(&state, ShardId(0))
        .unwrap()
        .into_iter()
        .map(|row| Work::Operation(row).key())
        .collect::<Vec<_>>();
    fill_cooldowns(&mut pass.retry);
    for failures in [1, 2, 3, 4, 5, 6, 6] {
        pass.discover(DiscoveryPass::Tick).await;
        assert_eq!(pass.tasks.len(), keys.len());
        fill_cooldowns(&mut pass.retry);
        while let Some(result) = pass.tasks.join_next_with_id().await {
            pass.complete(result);
        }
        fill_cooldowns(&mut pass.retry);
        let delay = Duration::from_secs(1 << failures);
        for key in &keys {
            let retry = &pass.retry.entries[key];
            assert!(retry.pending);
            assert_eq!(retry.failures, failures);
            assert_eq!(retry.due, Instant::now() + delay);
        }
        // Finish the captured range, scan the still-cooling rows and
        // return to the beginning for the next attempt.
        for _ in 0..3 {
            pass.discover(DiscoveryPass::Tick).await;
            assert!(pass.tasks.is_empty());
        }
        tokio::time::advance(delay).await;
    }
}

#[tokio::test(start_paused = true)]
async fn settled_deliveries_preserve_nexus_conversion_and_reply_gates() {
    let clock: Arc<dyn Clock> = Arc::new(TestClock::new());
    let (repo, state) = fixture(0, clock.clone()).await;
    let (tx, _rx) = tokio::sync::mpsc::unbounded_channel();
    let mut pass = OutboundPass::new(
        repo,
        Arc::new(DeadlineExecutor(tx, false, clock.clone())),
        owner(),
        CancellationToken::new(),
        clock,
        None,
    );
    let stream = (ShardId(0), StreamKind::Operation(OperationKind::NexusStart));
    let key = |initiating_event| {
        Key::Operation(
            OperationKey {
                source_run: state.run_key,
                kind: OperationKind::NexusStart,
                initiating_event,
            },
            0,
            0,
        )
    };
    let due = Instant::now() + Duration::from_secs(9);
    let mut outstanding = None;
    for event in 1..=RETRY_SLOTS as i64 + 5 {
        let mut attempt = Attempt::capture(&pass.owner, stream.0).unwrap();
        let nexus = pass.nexus.entry(stream).or_default();
        nexus.state().admit(key(event), PageStart::Operation(None));
        attempt.nexus_retry = Some(NexusRetry {
            key: key(event),
            reserved: None,
            wake: None,
            retries: Arc::downgrade(&nexus.retries),
            stream,
            changed: pass.changed.clone(),
        });
        match event {
            1 | 2 => {
                nexus.state().gates.get_mut(&key(event)).unwrap().failures = if event == 1 {
                    MAX_CONVERSION_FAILURES - 1
                } else {
                    9
                };
                attempt.retry_nexus_conversion(&tokeira_types::RandomIdentities, &"bad reply");
            }
            3 => attempt.hold_nexus_reply(due),
            4 => outstanding = Some(attempt),
            _ => {}
        }
        let task = pass.tasks.spawn(async { Ok(()) });
        pass.task_keys
            .insert(task.id(), Admitted::first(key(event), stream));
        pass.home_in_flight.insert(stream.0, 1);
        pass.busy.insert(key(event));
        let result = pass.tasks.join_next_with_id().await.unwrap();
        pass.complete(result);
    }
    assert_eq!(pass.retry.entries.len(), RETRY_SLOTS);
    outstanding.unwrap().hold_nexus_reply(due);
    {
        let state = pass.nexus[&stream].state();
        assert_eq!(state.gates[&key(1)].failures, MAX_CONVERSION_FAILURES);
        assert_eq!(state.gates[&key(2)].failures, 10);
        assert_eq!(state.deadlines.len(), 1);
        assert!(
            state
                .deadlines
                .contains(&(state.gates[&key(2)].due.unwrap(), key(2)))
        );
        assert_eq!(state.gates[&key(3)].due, Some(due));
        assert_eq!(state.gates[&key(4)].due, Some(due));
    }
    pass.discover(DiscoveryPass::Tick).await;
    assert!(pass.nexus[&stream].state().gates.contains_key(&key(2)));
    assert_eq!(
        pass.nexus[&stream].state().gates[&key(1)]
            .stop_error
            .as_deref(),
        Some("bad reply")
    );
    pass.discover(DiscoveryPass::Tick).await;
    assert!(pass.nexus[&stream].state().gates.is_empty());
    assert!(pass.deadline().is_none());
}

async fn pending_nexus_start(clock: Arc<dyn Clock>) -> Arc<InMemoryStore> {
    let (repo, mut state) = fixture(0, clock.clone()).await;
    let mut op = deadline_operation(clock.now());
    op.next_attempt_at = None;
    op.attempt = 0;
    state.pending_nexus_operations.insert("retry".into(), op);
    let expected_seq = state.transition_seq;
    state.transition_seq = expected_seq.next();
    repo.commit_transition(
        state.run_key,
        Transition {
            expected_seq,
            next_state: state,
            history_events: Default::default(),
            event_principals: Default::default(),
            request_dedupe_ops: Default::default(),
            activity_ops: Default::default(),
            timer_ops: Default::default(),
            dispatch_ops: Default::default(),
            events_numbered_at_close: 0,
            workflow_task_heartbeat_timed_out: false,
            growth_limits: None,
            current_run_seen: None,
        },
        WriteFence::Unfenced,
    )
    .await
    .unwrap();
    repo
}

#[tokio::test(start_paused = true)]
async fn lease_renewal_retries_an_interrupted_stop_write() {
    let clock: Arc<dyn Clock> = Arc::new(TestClock::new());
    let repo = pending_nexus_start(clock.clone()).await;
    let (issued, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let mut pass = OutboundPass::new(
        repo,
        Arc::new(WorkerReplies {
            wake: Default::default(),
            issued,
        }),
        owner(),
        CancellationToken::new(),
        clock,
        None,
    );
    pass.discover(DiscoveryPass::Tick).await;
    let result = pass.tasks.join_next_with_id().await.unwrap();
    pass.complete(result);
    let delivery = rx.try_recv().unwrap();
    let stream = (ShardId(0), StreamKind::Operation(OperationKind::NexusStart));
    let key = Work::Operation(delivery.row.clone()).key();
    pass.nexus[&stream]
        .state()
        .gates
        .get_mut(&key)
        .unwrap()
        .failures = MAX_CONVERSION_FAILURES - 1;
    let prefix = "x".repeat(STOP_ERROR_BYTES - STOP_ERROR_MARKER.len() - 1);
    delivery.attempt.retry_nexus_conversion(
        &tokeira_types::RandomIdentities,
        &format!("{prefix}界 followed by more handler text"),
    );
    let acquisition = &delivery.attempt.acquisition;
    *acquisition.deadline.lock().unwrap() = Some(Instant::now());
    tokio::time::advance(Duration::from_secs(2)).await;
    pass.discover(DiscoveryPass::Tick).await;
    assert!(!pass.discovery.streams.contains_key(&stream));
    assert!(pass.tasks.is_empty());
    *acquisition.deadline.lock().unwrap() = Some(Instant::now() + Duration::from_secs(10));
    pass.discover(DiscoveryPass::Tick).await;
    assert!(pass.discovery.streams.contains_key(&stream));
    let result = pass.tasks.join_next_with_id().await.unwrap();
    pass.complete(result);
    let retry = rx.try_recv().unwrap();
    assert_eq!(retry.row.incarnation, delivery.row.incarnation);
    assert_eq!(
        retry.attempt.nexus_stop(),
        Some((
            MAX_CONVERSION_FAILURES,
            Some(format!("{prefix}{STOP_ERROR_MARKER}").into())
        ))
    );
    pass.nexus[&stream]
        .state()
        .gates
        .get_mut(&key)
        .unwrap()
        .stop_error = None;
    assert_eq!(
        retry.attempt.nexus_stop(),
        Some((MAX_CONVERSION_FAILURES, None))
    );
    assert!(retry.attempt.nexus_reply_pending());
}

#[tokio::test(start_paused = true)]
async fn conversion_during_lease_lapse_counts_and_rearms_only_on_renewal() {
    let clock: Arc<dyn Clock> = Arc::new(TestClock::new());
    let repo = pending_nexus_start(clock.clone()).await;
    let (issued, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let mut pass = OutboundPass::new(
        repo,
        Arc::new(WorkerReplies {
            wake: Default::default(),
            issued,
        }),
        owner(),
        CancellationToken::new(),
        clock,
        None,
    );
    pass.discover(DiscoveryPass::Tick).await;
    let result = pass.tasks.join_next_with_id().await.unwrap();
    pass.complete(result);
    let delivery = rx.try_recv().unwrap();
    let stream = (ShardId(0), StreamKind::Operation(OperationKind::NexusStart));
    let key = Work::Operation(delivery.row.clone()).key();
    pass.nexus[&stream]
        .state()
        .gates
        .get_mut(&key)
        .unwrap()
        .failures = 9;
    let hold = Instant::now() + delivery.latency();
    delivery.attempt.hold_nexus_reply(hold);
    let lease = &delivery.attempt.acquisition.deadline;
    *lease.lock().unwrap() = Some(Instant::now());
    pass.discover(DiscoveryPass::Tick).await;
    assert!(!pass.retry.entries.contains_key(&key));
    delivery
        .attempt
        .retry_nexus_conversion(&tokeira_types::RandomIdentities, &"bad reply");
    pass.refresh_timers();
    assert!(pass.deadline().is_none());
    let due = {
        let state = pass.nexus[&stream].state();
        assert_eq!(state.gates[&key].failures, 10);
        let due = state.gates[&key].due.unwrap();
        assert!(due > Instant::now() && due < hold);
        due
    };
    let source = DeadlineSource::Conversion(stream, key);
    *lease.lock().unwrap() = Some(due);
    pass.discover(DiscoveryPass::Tick).await;
    assert!(pass.tasks.is_empty());
    assert_eq!(pass.deadline(), Some((due, source)));

    tokio::time::advance(due - Instant::now()).await;
    pass.read_deadline(source).await;
    assert!(pass.tasks.is_empty());
    assert!(pass.deadline().is_none());
    assert!(pass.nexus[&stream].state().deadlines.contains(&(due, key)));
    pass.discover(DiscoveryPass::Tick).await;
    assert!(pass.deadline().is_none());
    *lease.lock().unwrap() = Some(due + Duration::from_secs(10));
    pass.discover(DiscoveryPass::Tick).await;
    pass.refresh_timers();
    assert_eq!(pass.tasks.len(), 1);
    assert!(pass.deadline().is_none());
    let result = pass.tasks.join_next_with_id().await.unwrap();
    pass.complete(result);
    assert_eq!(
        rx.try_recv().unwrap().row.incarnation,
        delivery.row.incarnation
    );
    assert_eq!(pass.nexus[&stream].state().gates[&key].failures, 10);
}

#[tokio::test(start_paused = true)]
async fn reacquisition_keeps_the_cooldown_and_detaches_old_worker_replies() {
    let clock: Arc<dyn Clock> = Arc::new(TestClock::new());
    let repo = pending_nexus_start(clock.clone()).await;
    let (issued, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let mut pass = OutboundPass::new(
        repo,
        Arc::new(WorkerReplies {
            wake: Default::default(),
            issued,
        }),
        owner(),
        CancellationToken::new(),
        clock,
        None,
    );
    fill_cooldowns(&mut pass.retry);
    pass.discover(DiscoveryPass::Tick).await;
    assert_eq!(pass.retry.entries.len(), RETRY_SLOTS);
    let result = pass.tasks.join_next_with_id().await.unwrap();
    pass.complete(result);
    let first = rx.try_recv().unwrap();
    first
        .attempt
        .retry_nexus_conversion(&tokeira_types::RandomIdentities, &"bad reply");
    pass.refresh_timers();
    assert_eq!(pass.deadline().unwrap().0, Instant::now());
    {
        let mut owner = pass.owner.write().unwrap();
        owner.record_acquired(ShardId(0), ShardEpoch(2));
        owner.mark_active(ShardId(0));
    }
    assert!(pass.deadline().is_none());
    pass.discover(DiscoveryPass::Tick).await;
    assert!(pass.tasks.is_empty());
    tokio::time::advance(Duration::from_secs(1)).await;
    pass.discover(DiscoveryPass::Tick).await;
    pass.discover(DiscoveryPass::Tick).await;
    let result = pass.tasks.join_next_with_id().await.unwrap();
    pass.complete(result);
    let second = rx.try_recv().unwrap();
    assert_eq!(second.row.incarnation, first.row.incarnation);
    fill_cooldowns(&mut pass.retry);
    first
        .attempt
        .hold_nexus_reply(Instant::now() + Duration::from_secs(9));
    assert!(!second.attempt.nexus_reply_pending());
    second
        .attempt
        .hold_nexus_reply(Instant::now() + Duration::from_secs(9));
    assert!(second.attempt.nexus_reply_pending());
    pass.discover(DiscoveryPass::Tick).await;
    pass.discover(DiscoveryPass::Tick).await;
    assert!(pass.tasks.is_empty());
}

#[tokio::test(start_paused = true)]
async fn unconvertible_worker_reply_retries_the_same_task_until_the_stop() {
    let clock: Arc<dyn Clock> = Arc::new(TestClock::new());
    let repo = pending_nexus_start(clock.clone()).await;
    let (issued, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let cancel = CancellationToken::new();
    let worker = tokio::spawn(run_with_interval(
        repo,
        Arc::new(WorkerReplies {
            wake: Default::default(),
            issued,
        }),
        owner(),
        cancel.clone(),
        clock,
        Duration::from_secs(3600),
    ));
    let body = crate::NexusHttpFailureBody::from_completion(
        br#"{"metadata":{"type":"nexus.HandlerError"},"details":{"encodedAttributes":"!"}}"#,
    )
    .unwrap();
    let mut last = Instant::now();
    for failures in 0..70 {
        let delivery = tokio::time::timeout(Duration::from_secs(181), rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(delivery.row.incarnation.attempt, 0);
        let elapsed = last.elapsed();
        if failures < 10 {
            assert_eq!(elapsed, Duration::ZERO);
        } else {
            let cap = 1.1_f64.powi(failures).min(180.0);
            assert!(
                elapsed.as_secs_f64() >= 0.8 * cap - 1e-9 && elapsed.as_secs_f64() < cap + 0.002,
                "{failures} {elapsed:?}"
            );
        }
        last = Instant::now();
        assert!(crate::nexus_failure_to_temporal(&body).is_err());
        let stop = delivery
            .attempt
            .retry_nexus_conversion(&tokeira_types::RandomIdentities, &"bad reply");
        assert_eq!(stop, failures == 69);
    }
    cancel.cancel();
    worker.await.unwrap();
}

async fn nexus_driver_deadline(cancellation: bool, volatile_retry: bool, pages: bool) {
    let clock: Arc<dyn Clock> = Arc::new(TestClock::new());
    let (repo, mut state) = fixture(0, clock.clone()).await;
    let due = clock.now() + time::Duration::milliseconds(200);
    state
        .pending_nexus_operations
        .insert("retry".into(), deadline_operation(due));
    if cancellation {
        let op = state.pending_nexus_operations.get_mut("retry").unwrap();
        op.started = true;
        op.started_at = Some(due - time::Duration::seconds(1));
        op.operation_token = "token".into();
        op.next_attempt_at = None;
        op.cancellation = Some(tokeira_kernel::NexusOperationCancellation {
            requested_event_id: 101,
            requested_time: Some(due - time::Duration::seconds(1)),
            state: tokeira_kernel::NexusOperationCancellationState::BackingOff,
            attempt: 1,
            last_attempt_complete_time: None,
            last_attempt_failure: None,
            next_attempt_at: Some(due),
        });
    }
    if pages {
        for id in 1..8 {
            let mut op = state.pending_nexus_operations["retry"].clone();
            op.operation_id = format!("retry-{id}");
            op.scheduled_event_id += id;
            op.next_attempt_at =
                Some(due + time::Duration::milliseconds(if id >= 6 { 200 } else { 0 }));
            state
                .pending_nexus_operations
                .insert(op.operation_id.clone(), op);
        }
    }
    let expected_seq = state.transition_seq;
    state.transition_seq = expected_seq.next();
    let transition = Transition {
        expected_seq,
        next_state: state.clone(),
        history_events: Default::default(),
        event_principals: Default::default(),
        request_dedupe_ops: Default::default(),
        activity_ops: Default::default(),
        timer_ops: Default::default(),
        dispatch_ops: Default::default(),
        events_numbered_at_close: 0,
        workflow_task_heartbeat_timed_out: false,
        growth_limits: None,
        current_run_seen: None,
    };
    repo.commit_transition(state.run_key, transition, WriteFence::Unfenced)
        .await
        .unwrap();
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let cancel = CancellationToken::new();
    let worker = tokio::spawn(run_with_interval(
        repo,
        Arc::new(DeadlineExecutor(tx, volatile_retry, clock.clone())),
        owner(),
        cancel.clone(),
        clock.clone(),
        Duration::from_secs(3600),
    ));
    let submitted = tokio::time::timeout(Duration::from_secs(3), rx.recv()).await;
    if pages && let Ok(Some((key, _))) = submitted.as_ref() {
        let mut seen = BTreeSet::from([*key]);
        tokio::time::timeout(Duration::from_secs(3), async {
            while seen.len() < 8 {
                let (key, at) = rx.recv().await.expect("all pages delivered");
                assert!(
                    at < due + time::Duration::milliseconds(700),
                    "later row delayed: {key:?} at {at:?}, due {due:?}"
                );
                seen.insert(key);
            }
        })
        .await
        .expect("later deadlines in the targeted page stay armed");
    }
    if volatile_retry && submitted.is_ok() {
        let second = tokio::time::timeout(Duration::from_secs(5), rx.recv()).await;
        assert!(
            second.expect("volatile delay must wake driver").unwrap().1
                >= due + time::Duration::seconds(2)
        );
    }
    cancel.cancel();
    worker.await.unwrap();
    assert!(
        submitted
            .expect("backoff deadline must wake driver")
            .unwrap()
            .1
            >= due
    );
}

#[tokio::test]
async fn nexus_backoff_wakes_driver_before_one_hour_tick() {
    nexus_driver_deadline(false, false, false).await;
}

#[tokio::test]
async fn nexus_cancel_backoff_wakes_driver_before_one_hour_tick() {
    nexus_driver_deadline(true, false, false).await;
}

#[tokio::test]
async fn volatile_retry_delay_wakes_driver_before_one_hour_tick() {
    nexus_driver_deadline(false, true, false).await;
}

#[tokio::test]
async fn later_deadline_in_targeted_page_stays_armed() {
    nexus_driver_deadline(false, false, true).await;
}

struct WakingDeadlineExecutor {
    inner: DeadlineExecutor,
    wake: Arc<tokio::sync::Notify>,
}

#[async_trait]
impl Executor for WakingDeadlineExecutor {
    fn wakeup(&self) -> Option<Arc<tokio::sync::Notify>> {
        Some(self.wake.clone())
    }
    fn operation_kinds(&self) -> &'static [OperationKind] {
        self.inner.operation_kinds()
    }
    fn accepts_intent(&self, kind: IntentKind) -> bool {
        self.inner.accepts_intent(kind)
    }
    async fn deliver(&self, work: Work, attempt: Attempt) -> Result<()> {
        self.inner.deliver(work, attempt).await
    }
}

async fn targeted_page_read(target: i64, volatile: bool) {
    let clock: Arc<dyn Clock> = Arc::new(TestClock::new());
    let (store, mut state) = fixture(0, clock.clone()).await;
    let repo = Arc::new(Repo::with_inner(Arc::try_unwrap(store).unwrap()));
    let due = clock.now() + time::Duration::milliseconds(500);
    for id in 100..100 + 5 * MAX_PER_HOME as i64 {
        let mut op = deadline_operation(if id == target {
            due
        } else {
            due + time::Duration::hours(1)
        });
        op.scheduled_event_id = id;
        op.operation_id = id.to_string();
        state
            .pending_nexus_operations
            .insert(op.operation_id.clone(), op);
    }
    let expected_seq = state.transition_seq;
    state.transition_seq = expected_seq.next();
    repo.commit_transition(
        state.run_key,
        Transition {
            expected_seq,
            next_state: state,
            history_events: Default::default(),
            event_principals: Default::default(),
            request_dedupe_ops: Default::default(),
            activity_ops: Default::default(),
            timer_ops: Default::default(),
            dispatch_ops: Default::default(),
            events_numbered_at_close: 0,
            workflow_task_heartbeat_timed_out: false,
            growth_limits: None,
            current_run_seen: None,
        },
        WriteFence::Unfenced,
    )
    .await
    .unwrap();
    let wake = Arc::new(tokio::sync::Notify::new());
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let cancel = CancellationToken::new();
    let worker = tokio::spawn(run_with_interval(
        repo.clone(),
        Arc::new(WakingDeadlineExecutor {
            inner: DeadlineExecutor(tx, volatile, clock.clone()),
            wake: wake.clone(),
        }),
        owner(),
        cancel.clone(),
        clock.clone(),
        Duration::from_secs(3600),
    ));
    tokio::time::timeout(Duration::from_secs(3), async {
        for round in 1..=4 {
            loop {
                let read = repo.outbound_read.notified();
                if repo.outbound_reads.lock().unwrap().len() >= round * 4 {
                    break;
                }
                read.await;
            }
            if round != 4 {
                wake.notify_one();
            }
        }
    })
    .await
    .unwrap();
    let before = std::mem::take(&mut *repo.outbound_reads.lock().unwrap());
    assert!(before.iter().any(|read| matches!(read,
        OutboundRead::Operation { kind: OperationKind::NexusStart, after: Some(key), .. }
        if key.initiating_event > target)));
    let (key, at) = tokio::time::timeout(Duration::from_secs(3), rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(key.initiating_event, target);
    assert!(at >= due);
    let expected = OutboundRead::Operation {
        home: ShardId(0),
        kind: OperationKind::NexusStart,
        after: Some(OperationKey {
            initiating_event: target - 1,
            ..key
        }),
        fresh_bound: true,
        limit: MAX_PER_HOME,
    };
    assert_eq!(*repo.outbound_reads.lock().unwrap(), vec![expected.clone()]);
    if volatile {
        repo.outbound_reads.lock().unwrap().clear();
        let (retried, retried_at) = tokio::time::timeout(Duration::from_secs(5), rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(retried, key);
        assert!(retried_at >= at + time::Duration::seconds(2));
        assert_eq!(*repo.outbound_reads.lock().unwrap(), vec![expected]);
    }
    repo.outbound_reads.lock().unwrap().clear();
    wake.notify_one();
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let read = repo.outbound_read.notified();
            if repo.outbound_reads.lock().unwrap().len() >= 4 {
                break;
            }
            read.await;
        }
    })
    .await
    .unwrap();
    assert!(repo.outbound_reads.lock().unwrap().iter().any(|read| matches!(read,
        OutboundRead::Operation { kind: OperationKind::NexusStart, after: Some(key), fresh_bound: false, .. }
        if key.initiating_event == 99 + 4 * MAX_PER_HOME as i64)));
    cancel.cancel();
    worker.await.unwrap();
}

#[tokio::test]
async fn deadline_reads_one_page_behind_cursor_without_other_streams() {
    targeted_page_read(103, false).await;
    targeted_page_read(108, false).await;
}

#[tokio::test]
async fn volatile_retry_reads_one_page_from_saved_predecessor() {
    targeted_page_read(103, true).await;
}

#[tokio::test(start_paused = true)]
async fn advanced_attempt_settle_delay_does_not_read_a_page() {
    let clock: Arc<dyn Clock> = Arc::new(TestClock::new());
    let (store, mut state) = fixture(0, clock.clone()).await;
    let repo = Arc::new(Repo::with_inner(Arc::try_unwrap(store).unwrap()));
    state.pending_nexus_operations.insert(
        "retry".into(),
        deadline_operation(clock.now() - time::Duration::seconds(1)),
    );
    let expected_seq = state.transition_seq;
    state.transition_seq = expected_seq.next();
    repo.commit_transition(
        state.run_key,
        Transition {
            expected_seq,
            next_state: state,
            history_events: Default::default(),
            event_principals: Default::default(),
            request_dedupe_ops: Default::default(),
            activity_ops: Default::default(),
            timer_ops: Default::default(),
            dispatch_ops: Default::default(),
            events_numbered_at_close: 0,
            workflow_task_heartbeat_timed_out: false,
            growth_limits: None,
            current_run_seen: None,
        },
        WriteFence::Unfenced,
    )
    .await
    .unwrap();
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let cancel = CancellationToken::new();
    let driver = run_with_interval(
        repo.clone(),
        Arc::new(DeadlineExecutor(tx, false, clock.clone())),
        owner(),
        cancel.clone(),
        clock.clone(),
        Duration::from_secs(3600),
    );
    tokio::pin!(driver);
    assert!(
        poll_fn(|cx| Poll::Ready(driver.as_mut().poll(cx)))
            .await
            .is_pending()
    );
    rx.recv().await.unwrap();
    assert!(
        poll_fn(|cx| Poll::Ready(driver.as_mut().poll(cx)))
            .await
            .is_pending()
    );
    repo.outbound_reads.lock().unwrap().clear();

    tokio::time::advance(Duration::from_secs(2)).await;
    assert!(
        poll_fn(|cx| Poll::Ready(driver.as_mut().poll(cx)))
            .await
            .is_pending()
    );
    assert!(
        repo.outbound_reads.lock().unwrap().is_empty(),
        "an advanced attempt must leave its settle-delay recheck to the tick"
    );
    cancel.cancel();
    driver.await;
}

/// Feed a real delivery refusal through completion, including its backoff state.
pub(crate) async fn assert_retrying(error: anyhow::Error) {
    let clock: Arc<dyn Clock> = Arc::new(TestClock::new());
    let (repo, source) = fixture(1, clock.clone()).await;
    let row = tokeira_storage::derive_operations(&source, ShardId(0))
        .unwrap()
        .remove(0);
    let key = Work::Operation(row).key();
    let stream = (
        ShardId(0),
        StreamKind::Operation(OperationKind::ExternalSignal),
    );
    let mut pass = OutboundPass::new(
        repo,
        Arc::new(RecordingExecutor::new(false)),
        owner(),
        CancellationToken::new(),
        clock,
        None,
    );
    let task = pass.tasks.spawn(async move { Err(error) });
    pass.task_keys
        .insert(task.id(), Admitted::first(key, stream));
    pass.home_in_flight.insert(ShardId(0), 1);
    pass.busy.insert(key);
    let now = Instant::now();
    let result = pass.tasks.join_next_with_id().await.unwrap();
    pass.complete(result);
    let retry = &pass.retry.entries[&key];
    assert!(retry.pending);
    assert_eq!(retry.failures, 1);
    assert_eq!(retry.due, now + Duration::from_secs(2));
}
