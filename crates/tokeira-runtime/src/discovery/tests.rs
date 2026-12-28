//! Generated demand and traversal contracts with an independent queue oracle.

use super::*;
use crate::workflow_offers::{HOME_CAPACITY, OfferAdmissionInput, OfferKey, QUEUE_CAPACITY};
use metrics_util::debugging::{DebugValue, DebuggingRecorder};
use proptest::prelude::*;
use time::OffsetDateTime;
use tokeira_kernel::{
    BasicKernel, Command, Kernel, Priority, Transition, VersioningBehavior,
    WorkerDeploymentVersionRef, WorkflowVersioningInfo,
};
use tokeira_storage::{CommitResult, InMemoryStore, WriteFence, codec};
use tokeira_types::{
    BuildId, DeploymentId, NamespaceId, RunKey, TaskKind, TaskQueueName, WorkerIdentity,
};
use tracing_subscriber::layer::SubscriberExt as _;

#[derive(Debug)]
pub(crate) struct Homes(pub(crate) Mutex<QueueHome>);

impl QueueHomeProvider for Homes {
    fn local_home(&self, _: &QueueKey) -> Option<QueueHome> {
        let home = self.0.lock().unwrap().clone();
        (!home.cancel.is_cancelled()).then_some(home)
    }
}

pub(crate) fn home(id: u32) -> QueueHome {
    QueueHome {
        id: ShardId(id),
        generation: 1,
        cancel: CancellationToken::new(),
        deadline: Default::default(),
    }
}

impl DiscoveryRegistry {
    /// The next range to read while no task is offered yet.
    fn next(&self, now: Instant) -> Option<(RangeKey, QueueHome, WorkflowPass)> {
        self.select(now, &WorkflowOffers::default())
    }
}

/// Where the tasks come from that [`offer_tasks`] offers.
const STORAGE: bool = true;
const PUSHED: bool = false;

/// Offer `count` tasks on `queue`, and return what a poll takes them by.
fn offer_tasks(
    offers: &mut WorkflowOffers,
    home: &QueueHome,
    queue: &QueueKey,
    count: usize,
    from: bool,
) -> Vec<(OfferKey, Instant)> {
    let now = Instant::now();
    let mut offered = Vec::new();
    for _ in 0..count {
        let key = (RunKey::new(), tokeira_types::LogicalTaskSeq(1));
        let (result, revision, _) = offers.admit(OfferAdmissionInput {
            key,
            queue: queue.clone(),
            home,
            now,
            reserved: from == STORAGE,
            bytes: 1,
            deadline: None,
            retarget: false,
        });
        assert_eq!(result, OfferAdmission::Admitted);
        offered.push((key, revision));
    }
    offered
}

fn queue() -> QueueKey {
    QueueKey {
        namespace_id: NamespaceId::new(),
        task_queue: TaskQueueName("discovery".into()),
        task_kind: TaskKind::Workflow,
        deployment: None,
        build_id: None,
    }
}

#[test]
fn placement_queue_homes_share_activity_and_workflow_home() {
    let partitions = 16;
    let bundles = 8;
    let owner = Arc::new(RwLock::new(crate::shard::ShardOwner::new(bundles)));
    let homes = PlacementQueueHomes {
        owner: owner.clone(),
        counts: RwLock::new((partitions, bundles)),
    };
    let workflow = queue();
    let activity = QueueKey {
        task_kind: TaskKind::Activity,
        ..workflow.clone()
    };
    let id = tokeira_types::bundle_for_partition(
        tokeira_types::workflow_queue_partition(
            workflow.namespace_id,
            &workflow.task_queue.0,
            partitions,
        ),
        bundles,
    );
    owner
        .write()
        .unwrap()
        .record_acquired(id, tokeira_types::ShardEpoch(3));
    owner.write().unwrap().mark_active(id);

    let workflow_home = homes.local_home(&workflow).unwrap();
    let activity_home = homes.local_home(&activity).unwrap();
    assert_eq!(activity_home.id, id);
    assert_eq!(activity_home.id, workflow_home.id);
    assert_eq!(activity_home.generation, workflow_home.generation);
    assert!(!activity_home.cancel.is_cancelled());
    assert!(!workflow_home.cancel.is_cancelled());

    owner.write().unwrap().mark_draining(id);
    assert!(activity_home.cancel.is_cancelled());
    assert!(workflow_home.cancel.is_cancelled());
    assert!(homes.local_home(&activity).is_none());
    assert!(homes.local_home(&workflow).is_none());
}

/// Stored state in an envelope that no release has written yet.
pub(crate) fn unreadable_state() -> Vec<u8> {
    codec::encode(&0x544B_57FF_u32).unwrap()
}

pub(crate) fn transition(queue: &QueueKey, index: usize) -> Transition {
    let mut request = crate::runtime::tests::sample_start_request(None, None);
    request.namespace_id = queue.namespace_id;
    request.task_queue = queue.task_queue.clone();
    request.workflow_id.0 = format!("discovery-{index}");
    request.deployment = queue.deployment.clone();
    request.build_id = queue.build_id.clone();
    request.now = OffsetDateTime::UNIX_EPOCH;
    BasicKernel
        .apply(LoadedRun::Absent, Command::Start(request))
        .unwrap()
}

fn offer(transition: &Transition) -> DispatchableWorkflowTask {
    let state = &transition.next_state;
    DispatchableWorkflowTask {
        run_key: state.run_key,
        queue: QueueKey {
            namespace_id: state.namespace_id,
            task_queue: state.task_queue.clone(),
            task_kind: TaskKind::Workflow,
            deployment: state.deployment.clone(),
            build_id: state.build_id.clone(),
        },
        logical_seq: state.pending_workflow_task.as_ref().unwrap().logical_seq,
        sticky_preferred: None,
        normal_queue: None,
        sticky_deadline: None,
        priority: state.priority.clone(),
        order: None,
    }
}

async fn commit(store: &InMemoryStore, transition: Transition) {
    assert!(matches!(
        store
            .commit_transition(
                transition.next_state.run_key,
                transition,
                WriteFence::Unfenced
            )
            .await
            .unwrap(),
        CommitResult::Applied { .. }
    ));
}

#[derive(Debug)]
struct FrozenClock(OffsetDateTime);

impl tokeira_clock::Clock for FrozenClock {
    fn now(&self) -> OffsetDateTime {
        self.0
    }
}

#[tokio::test(start_paused = true)]
async fn expired_row_preserves_reservation_for_following_rows() {
    let store = Arc::new(InMemoryStore::with_shard_count(8));
    let queue = queue();
    let home = home(3);
    let now = OffsetDateTime::UNIX_EPOCH + time::Duration::seconds(60);
    let broker = InMemoryBroker::with_discovery(Arc::new(Homes(Mutex::new(home.clone()))))
        .with_clock(Arc::new(FrozenClock(now)));
    let registry = DiscoveryRegistry::default();
    // One for each task that isn't expired.
    let _guards =
        [(); 3].map(|()| registry.register_poll(queue.clone(), home.clone(), Instant::now()));
    let source = WorkflowSource {
        repo: store.clone(),
        registry: Arc::new(RwLock::new(None)),
    };
    let mut expired = transition(&queue, 0);
    expired
        .next_state
        .pending_workflow_task
        .as_mut()
        .unwrap()
        .schedule_to_start_deadline = Some(now - time::Duration::seconds(1));
    expired.next_state.priority = Some(Priority {
        priority_key: 1,
        fairness_key: String::new(),
        fairness_weight: 1.0,
    });
    assert!(expired.next_state.sticky.is_none());
    let expired_key = expired.next_state.run_key;
    commit(&store, expired).await;
    let mut following = Vec::new();
    for index in 1..4 {
        let item = transition(&queue, index);
        following.push(item.next_state.run_key);
        commit(&store, item).await;
    }
    let (key, _, mut pass) = registry.next(Instant::now()).unwrap();
    let page = source
        .page(&key.range(), None, NonZeroU32::new(PAGE_SIZE).unwrap())
        .await
        .unwrap();
    assert_eq!(page.candidates[0].incarnation.run_key, expired_key);
    assert_eq!(
        run_slice(&source, &registry, &broker, &key, &home, &mut pass)
            .await
            .unwrap(),
        SliceOutcome::Complete,
        "an expired row exhausted the page reservation"
    );
    assert_eq!(pass.pages, 1);
    assert_eq!(pass.examined, 4);
    assert_eq!(pass.admissions, following.len());
    assert!(
        broker
            .try_claim_workflow_task(&queue, expired_key)
            .await
            .is_none()
    );
    for run_key in following {
        assert!(
            broker
                .try_claim_workflow_task(&queue, run_key)
                .await
                .is_some()
        );
    }
}

// Behind a row that no poll here can have, the pass keeps its place. A row that is
// offered already says nothing of the kind: the next pass begins at the head, where a
// more urgent task may have arrived whose push was lost.
#[tokio::test]
async fn only_a_row_that_no_poll_can_have_keeps_the_pass_from_the_head() {
    for refused in [false, true] {
        let store = Arc::new(InMemoryStore::with_shard_count(8));
        let (queue, home) = (queue(), home(3));
        let broker = InMemoryBroker::with_discovery(Arc::new(Homes(Mutex::new(home.clone()))));
        let registry = DiscoveryRegistry::default();
        let source = WorkflowSource {
            repo: store.clone(),
            registry: Arc::new(RwLock::new(None)),
        };
        let mut tasks = Vec::new();
        for index in 0..2 {
            let item = transition(&queue, index);
            tasks.push(offer(&item));
            commit(&store, item).await;
        }
        tasks.sort_by_key(|task| task.run_key);
        let first = &tasks[0];
        if refused {
            let key = (first.run_key, first.logical_seq);
            broker.refuse_offer(key, queue.clone()).await;
        } else {
            // Another poll starts it.
            broker.publish_workflow_task(first.clone(), None).await;
            broker
                .try_claim_workflow_task(&queue, first.run_key)
                .await
                .unwrap();
        }
        let _poll = registry.register_poll(queue.clone(), home.clone(), Instant::now());
        let (key, _, mut pass) = registry.next(Instant::now()).unwrap();
        run_slice(&source, &registry, &broker, &key, &home, &mut pass)
            .await
            .unwrap();
        assert_eq!((pass.examined, pass.admissions), (2, 1));
        assert_eq!(pass.passed_over, refused);
    }
}

/// An operator who sees unreadable runs must not take them for ordinary leftovers.
#[test]
fn an_unreadable_run_is_counted_apart_from_a_row_out_of_date() {
    let recorder = DebuggingRecorder::new();
    metrics::with_local_recorder(&recorder, || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            let store = Arc::new(InMemoryStore::with_shard_count(8));
            let queue = queue();
            let home = home(3);
            let broker = InMemoryBroker::with_discovery(Arc::new(Homes(Mutex::new(home.clone()))));
            let registry = DiscoveryRegistry::default();
            // More than there are tasks, so that the pass looks at every row.
            let _guards = [(); 4]
                .map(|()| registry.register_poll(queue.clone(), home.clone(), Instant::now()));
            let source = WorkflowSource {
                repo: store.clone(),
                registry: Arc::new(RwLock::new(None)),
            };
            for index in 0..4 {
                let item = transition(&queue, index);
                let mut state = item.next_state.clone();
                commit(&store, item).await;
                match index {
                    0 => store.replace_state_blob(state.run_key, Vec::new()).await,
                    1 => {
                        store
                            .replace_state_blob(state.run_key, unreadable_state())
                            .await;
                    }
                    // The run's task is gone and its row is still there.
                    2 => {
                        state.pending_workflow_task = None;
                        let moved_on = codec::encode_workflow_state(&state).unwrap();
                        store.replace_state_blob(state.run_key, moved_on).await;
                    }
                    _ => {}
                }
            }
            let (key, _, mut pass) = registry.next(Instant::now()).unwrap();
            run_slice(&source, &registry, &broker, &key, &home, &mut pass)
                .await
                .unwrap();
            assert_eq!((pass.examined, pass.admissions), (4, 1));
        });
    });
    let mut skips: Vec<_> = recorder
        .snapshotter()
        .snapshot()
        .into_vec()
        .into_iter()
        .filter(|(key, ..)| key.key().name() == crate::metrics::WORKFLOW_DISPATCH_SKIPS_TOTAL)
        .map(|(key, _, _, value)| {
            let reason = key.key().labels().next().unwrap().value().to_owned();
            let DebugValue::Counter(count) = value else {
                panic!("the skips are a counter")
            };
            (reason, count)
        })
        .collect();
    skips.sort();
    assert_eq!(
        skips,
        [("stale".to_owned(), 1), ("unreadable".to_owned(), 2)]
    );
}

/// The runs that warnings and errors name.
#[derive(Clone, Default)]
pub(crate) struct Reported(pub(crate) Arc<Mutex<Vec<String>>>);

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for Reported {
    fn on_event(&self, event: &tracing::Event<'_>, _: tracing_subscriber::layer::Context<'_, S>) {
        if *event.metadata().level() <= tracing::Level::WARN {
            event.record(&mut |field: &tracing::field::Field, value: &dyn Debug| {
                if field.name() == "run_key" {
                    self.0.lock().unwrap().push(format!("{value:?}"));
                }
            });
        }
    }
}

/// While a poll waits, a pass meets the run again each second.
#[tokio::test]
async fn an_unreadable_run_is_logged_once_in_each_acquisition() {
    let reported = Reported::default();
    let _logging =
        tracing::subscriber::set_default(tracing_subscriber::registry().with(reported.clone()));
    let store = Arc::new(InMemoryStore::with_shard_count(8));
    let queue = queue();
    let mut runs = Vec::new();
    for (index, bytes) in [(0, Vec::new()), (1, unreadable_state())] {
        let item = transition(&queue, index);
        let run = item.next_state.run_key;
        commit(&store, item).await;
        store.replace_state_blob(run, bytes).await;
        runs.push(format!("{run:?}"));
    }
    runs.sort();
    let source = WorkflowSource {
        repo: store,
        registry: Arc::new(RwLock::new(None)),
    };
    let registry = DiscoveryRegistry::default();
    let mut now = Instant::now();
    for generation in 1..=2_u64 {
        let home = QueueHome {
            generation,
            ..home(3)
        };
        let broker = InMemoryBroker::with_discovery(Arc::new(Homes(Mutex::new(home.clone()))));
        let _poll = registry.register_poll(queue.clone(), home.clone(), now);
        for _ in 0..3 {
            let (key, _, mut pass) = registry.next(now).unwrap();
            let outcome = run_slice(&source, &registry, &broker, &key, &home, &mut pass)
                .await
                .unwrap();
            assert_eq!(pass.examined, 2);
            registry.complete(&key, outcome, pass, now);
            now += DISCOVERY_PERIOD;
        }
        registry.retire_acquisition(&home);
        let mut reported = reported.0.lock().unwrap().split_off(0);
        reported.sort();
        assert_eq!(reported, runs);
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(100))]
    // Feature: workflow-dispatch, Property 4: Bounded slices without prefix starvation
    // Held and incompatible prefixes consume examinations, never the admission budget.
    #[test]
    fn long_prefix_yields_without_restarting(prefix in 129usize..270, held_every in 2usize..7) {
        let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        runtime.block_on(async {
            let store = Arc::new(InMemoryStore::with_shard_count(8));
            let queue = queue();
            let home = home(3);
            let broker = InMemoryBroker::with_discovery(Arc::new(Homes(Mutex::new(home.clone()))));
            let registry = DiscoveryRegistry::default();
            // The second poll gets nothing, so the pass goes on to the end.
            let _guards = [(); 2].map(|()| registry.register_poll(queue.clone(), home.clone(), Instant::now()));
            let deployment_registry = DeploymentRegistry::with_repositories(store.clone(), store.clone(), crate::WorkerRegistry::default());
            let source = WorkflowSource { repo: store.clone(), registry: Arc::new(RwLock::new(Some(deployment_registry))) };
            let mut target = RunKey::new();
            let mut execution_homes = std::collections::BTreeSet::new();
            for index in 0..=prefix {
                let mut item = transition(&queue, index);
                item.next_state.priority = Some(Priority { priority_key: if index < prefix { 1 } else { 5 }, fairness_key: String::new(), fairness_weight: 1.0 });
                if index < prefix && index % held_every != 0 {
                    item.next_state.versioning_info = Some(WorkflowVersioningInfo {
                        behavior: VersioningBehavior::Pinned,
                        deployment_version: Some(WorkerDeploymentVersionRef { deployment_name: "other".into(), build_id: "v1".into() }),
                        ..Default::default()
                    });
                }
                execution_homes.insert(tokeira_types::execution_home_bundle(queue.namespace_id.0.as_bytes(), item.next_state.workflow_id.0.as_bytes(), 8));
                if index == prefix { target = item.next_state.run_key; }
                if index < prefix && index % held_every == 0 {
                    // Other polls are starting these.
                    let task = offer(&item);
                    broker.publish_workflow_task(task.clone(), None).await;
                    assert!(broker.try_claim_workflow_task(&task.queue, task.run_key).await.is_some());
                }
                commit(&store, item).await;
            }
            assert!(execution_homes.len() > 1 && execution_homes.iter().any(|id| *id != home.id));
            let (key, _, mut pass) = registry.next(Instant::now()).unwrap();
            loop {
                let before = pass.examined;
                let pages = pass.pages;
                let outcome = run_slice(&source, &registry, &broker, &key, &home, &mut pass).await.unwrap();
                assert!(pass.examined - before <= 64);
                assert_eq!(pass.pages, pages + 1);
                if outcome != SliceOutcome::Yield { assert_eq!(outcome, SliceOutcome::Complete); break; }
            }
            assert_eq!(pass.examined, prefix + 1);
            assert_eq!(pass.admissions, 1);
            assert!(broker.knows_offer((target, tokeira_types::LogicalTaskSeq(1))).await);
        });
    }

    // Feature: workflow-dispatch, Property 5: Demand registration and home independence
    // Poll guards reference-count each physical target while sharing one family Live pass.
    #[test]
    fn demand_guards_match_reference_counts(versions in prop::collection::vec(0u8..4, 1..60), actions in prop::collection::vec(0u8..4, 1..120)) {
        let registry = DiscoveryRegistry::default();
        let queue = queue();
        let home = home(7);
        let now = Instant::now();
        let mut guards = Vec::new();
        for version in versions {
            let mut target = queue.clone();
            if version > 0 { target.deployment = Some(DeploymentId("deployment".into())); target.build_id = Some(BuildId(version.to_string())); }
            guards.push(Some((registry.register_poll(target.clone(), home.clone(), now), target, true)));
        }
        for (index, action) in actions.into_iter().enumerate() {
            let slot = index % guards.len();
            match (action, &mut guards[slot]) {
                (0, guard) => drop(guard.take()),
                (1, Some((guard, _, waits))) => { guard.has_task(); *waits = false; }
                (2, Some((guard, _, waits))) => { guard.waits(); *waits = true; }
                _ => {}
            }
        }
        let mut expected = HashMap::<QueueKey, Polls>::new();
        for (_, target, waits) in guards.iter().flatten() {
            let polls = expected.entry(target.clone()).or_default();
            polls.open += 1;
            polls.waiting += usize::from(*waits);
        }
        let state = registry.state.lock().unwrap();
        let live: Vec<_> = state.ranges.iter().filter(|(key, _)| key.live).collect();
        prop_assert_eq!(live.len(), 1);
        prop_assert_eq!(&live[0].1.demands, &expected);
        drop(state);
        drop(guards);
        registry.retire(now + IDLE_GRACE + Duration::from_secs(1));
        prop_assert!(registry.state.lock().unwrap().ranges.is_empty());
    }

    // Feature: workflow-dispatch, Property 4: Bounded slices without prefix starvation
    // Capacity stops discard continuation; each competing range gets a fresh head turn after release.
    #[test]
    fn capacity_return_restarts_fair_competing_ranges(count in 2usize..20, rounds in 1usize..6) {
        let registry = DiscoveryRegistry::default();
        let now = Instant::now();
        let guards: Vec<_> = (0..count).map(|_| registry.register_poll(queue(), home(2), now)).collect();
        let mut offers = WorkflowOffers::default();
        for _ in 0..rounds {
            let mut selected = std::collections::HashSet::new();
            for _ in 0..count {
                let (key, _, mut pass) = registry.next(now).unwrap();
                prop_assert!(selected.insert(key.clone()));
                prop_assert!(pass.after.is_none());
                pass.after = Some(WorkflowDispatchPosition { priority_key: 3, scheduled_at: OffsetDateTime::UNIX_EPOCH, run_key: RunKey::new() });
                pass.rest = Some(Rest::default());
                registry.complete(&key, SliceOutcome::Capacity, pass, now);
            }
            // The home has room again, and a place short of a page.
            let held = offers.reserve(&home(2), HOME_CAPACITY - PASS_ADMISSIONS + 1);
            prop_assert!(registry.select(now, &offers).is_none());
            drop(held);
            prop_assert_eq!(offers.available(ShardId(2)), HOME_CAPACITY);
        }
        drop(guards);
    }

    // Feature: workflow-dispatch, Property 5: Demand registration and home independence
    // Retiring one generation cannot evict its replacement or another overlapping home.
    #[test]
    fn home_replacement_and_restart_preserve_only_current_demand(count in 1usize..30, renewals in 1usize..5) {
        let mut registry = DiscoveryRegistry::default();
        let queue = queue();
        let now = Instant::now();
        let mut current = home(2);
        let overlap = home(5);
        let mut guards: Vec<_> = (0..count).map(|_| registry.register_poll(queue.clone(), current.clone(), now)).collect();
        let overlapping = registry.register_poll(queue.clone(), overlap, now);
        for _ in 0..renewals {
            current.cancel.cancel();
            current = QueueHome { generation: current.generation + 1, ..home(2) };
            let replacement = registry.register_poll(queue.clone(), current.clone(), now);
            registry.retire(now);
            guards.clear();
            guards.push(replacement);
            prop_assert_eq!(registry.registered_ranges(), 2);
            let (first, _, pass) = registry.next(now).unwrap();
            registry.complete(&first, SliceOutcome::Complete, pass, now);
            let (second, _, pass) = registry.next(now).unwrap();
            prop_assert_ne!(first.home, second.home);
            registry.complete(&second, SliceOutcome::Complete, pass, now);
            // Make both ranges eligible for the next simulated renewal.
            for entry in registry.state.lock().unwrap().ranges.values_mut() { entry.next_pass = now; }
        }
        drop(guards);
        drop(overlapping);
        registry = DiscoveryRegistry::default();
        prop_assert_eq!(registry.registered_ranges(), 0);
        let _renewed = registry.register_poll(queue, current, now);
        prop_assert_eq!(registry.registered_ranges(), 1);
    }
}

#[tokio::test]
async fn idle_renewal_resumes_cursor_and_active_ranges_receive_fair_turns() {
    assert_eq!(
        (
            PAGE_SIZE,
            SLICE_PAGES,
            PASS_ADMISSIONS,
            CONCURRENT_QUERIES,
            IDLE_CAPACITY
        ),
        (64, 1, 64, 8, 4096)
    );
    assert_eq!((DRAIN_QUERIES, LOOKUPS.get()), (4, 8));
    assert_eq!(
        (DISCOVERY_PERIOD, IDLE_GRACE),
        (Duration::from_secs(1), Duration::from_secs(30))
    );
    let registry = DiscoveryRegistry::default();
    let first = queue();
    let second = queue();
    let now = Instant::now();
    let guard = registry.register_poll(first.clone(), home(1), now);
    let _second_guard = registry.register_poll(second.clone(), home(1), now);
    let (key, _, mut pass) = registry.next(now).unwrap();
    pass.after = Some(WorkflowDispatchPosition {
        priority_key: 2,
        scheduled_at: OffsetDateTime::UNIX_EPOCH,
        run_key: RunKey::new(),
    });
    registry.complete(&key, SliceOutcome::Yield, pass.clone(), now);
    let (other, _, _) = registry.next(now).unwrap();
    assert_eq!(other.queue.namespace_id, second.namespace_id);
    drop(guard);
    assert!(registry.next(now).is_none());
    let _renewed = registry.register_poll(first, home(1), now + Duration::from_secs(1));
    let (resumed, _, resumed_pass) = registry.next(now + Duration::from_secs(1)).unwrap();
    assert_eq!(resumed, key);
    assert_eq!(resumed_pass.after, pass.after);
}

/// End the pass of `key` as one that served its polls and left tasks behind.
fn serve(registry: &DiscoveryRegistry, key: &RangeKey, mut pass: WorkflowPass, now: Instant) {
    pass.rest = Some(Rest::default());
    registry.complete(key, SliceOutcome::Idle, pass, now);
}

#[test]
fn the_ranges_are_looked_at_again_once_one_is_due() {
    let registry = DiscoveryRegistry::default();
    let start = Instant::now();
    assert_eq!(registry.next_look(start), start + DISCOVERY_PERIOD);
    let poll = registry.register_poll(queue(), home(1), start);
    let (key, _, pass) = registry.next(start).unwrap();
    registry.complete(&key, SliceOutcome::Complete, pass, start);
    let due = start + DISCOVERY_PERIOD;
    let tenth = DISCOVERY_PERIOD / 10;
    for (looked, next) in [
        (due - tenth * 3, due),
        (due - tenth / 2, due + tenth / 2),
        (due, due + DISCOVERY_PERIOD),
    ] {
        assert_eq!(registry.next_look(looked), next);
    }
    drop(poll);
    let soon = start + tenth;
    assert_eq!(registry.next_look(soon), soon + DISCOVERY_PERIOD);
}

// Queues that drain ask for a page again as soon as they have had one. However many
// they are, a quiet queue finds a place, and among themselves they take turns.
#[test]
fn a_quiet_range_finds_a_place_beside_those_that_drain() {
    let registry = DiscoveryRegistry::default();
    let start = Instant::now();
    let _draining: Vec<_> = (0..12)
        .map(|_| registry.register_poll(queue(), home(1), start))
        .collect();
    let mut order = Vec::new();
    for _ in 0..12 {
        let (key, _, pass) = registry.next(start).unwrap();
        serve(&registry, &key, pass, start);
        order.push(key);
    }

    let soon = start + DISCOVERY_PERIOD / 10;
    let mut running = Vec::new();
    while let Some((key, _, pass)) = registry.next(soon) {
        running.push((key, pass));
    }
    let keys: Vec<_> = running.iter().map(|(key, _)| key.clone()).collect();
    assert_eq!(keys, order[..DRAIN_QUERIES], "half of the places, in turn");

    // Those that got none are due after a second, and keep to their half all the same.
    let later = start + DISCOVERY_PERIOD * 2;
    let quiet = queue();
    let _poll = registry.register_poll(quiet.clone(), home(1), soon);
    let (key, ..) = registry.next(later).unwrap();
    assert_eq!(key.queue, quiet);
    assert!(registry.next(later).is_none());

    // A page is all that a turn has, whether or not the pass has come to its end.
    let (first, mut pass) = running.remove(0);
    pass.pages += 1;
    registry.complete(&first, SliceOutcome::Yield, pass, later);
    let (key, ..) = registry.next(later).unwrap();
    assert_eq!(key, order[DRAIN_QUERIES]);
    let (second, pass) = running.remove(0);
    serve(&registry, &second, pass, later);
    let (key, ..) = registry.next(later).unwrap();
    assert_eq!(key, order[DRAIN_QUERIES + 1]);
    assert!(registry.next(later).is_none());
}

#[test]
fn a_range_is_read_only_while_a_poll_waits_without_an_offer() {
    let registry = DiscoveryRegistry::default();
    let (queue, home) = (queue(), home(1));
    let start = Instant::now();
    let mut polls = [(); 2].map(|()| registry.register_poll(queue.clone(), home.clone(), start));
    let mut offers = WorkflowOffers::default();
    let offered = offer_tasks(&mut offers, &home, &queue, 2, STORAGE);
    let later = start + DISCOVERY_PERIOD * 5;
    assert!(registry.select(start, &offers).is_none());
    assert!(registry.select(later, &offers).is_none());

    // A poll that takes its offer leaves the other one served.
    let (task, revision) = offered[0];
    offers.take(task, revision, Instant::now()).unwrap();
    polls[0].has_task();
    assert!(registry.select(later, &offers).is_none());
    // Its start fails for want of the run's owner. The offer keeps the task back from
    // the others for a while and is of no use to them.
    polls[0].waits();
    let (key, _, pass) = registry.select(later, &offers).unwrap();
    assert_eq!(
        registry.need(&key, pass.registration, &offers),
        Need::Tasks(1)
    );

    // Nor are the offers of another queue.
    offer_tasks(&mut offers, &home, &self::queue(), 5, STORAGE);
    assert_eq!(
        registry.need(&key, pass.registration, &offers),
        Need::Tasks(1)
    );
}

// New tasks are pushed as they are committed. When they come faster than the workers are
// done, each poll finds one, and none waits for a task from storage.
#[test]
fn a_page_of_older_tasks_goes_beside_new_ones() {
    let registry = DiscoveryRegistry::default();
    let (queue, home) = (queue(), home(1));
    let now = Instant::now();
    let _poll = registry.register_poll(queue.clone(), home.clone(), now);
    let mut offers = WorkflowOffers::default();
    offer_tasks(&mut offers, &home, &queue, 5, PUSHED);
    let (key, _, pass) = registry.select(now, &offers).unwrap();
    let need = |offers: &WorkflowOffers| registry.need(&key, pass.registration, offers);
    assert_eq!(need(&offers), Need::Tasks(PASS_ADMISSIONS));
    let older = offer_tasks(&mut offers, &home, &queue, PASS_ADMISSIONS, STORAGE);
    assert_eq!(need(&offers), Need::Nothing);
    serve(&registry, &key, pass.clone(), now);

    // The next page follows when these have gone, without the second.
    for (task, revision) in older {
        assert!(
            registry
                .select(now + DISCOVERY_PERIOD * 5, &offers)
                .is_none()
        );
        offers.take(task, revision, Instant::now()).unwrap();
    }
    assert!(registry.select(now, &offers).is_some());
}

/// The queue of `build`, one version of `queue`.
fn version(queue: &QueueKey, build: &str) -> QueueKey {
    QueueKey {
        deployment: Some(DeploymentId("deployment".into())),
        build_id: Some(BuildId(build.into())),
        ..queue.clone()
    }
}

// All versions of a queue share one range, and each has its own workers. What one of
// them has ready is of no use to the others.
#[test]
fn each_version_of_a_queue_has_its_page_of_older_tasks() {
    let registry = DiscoveryRegistry::default();
    let (queue, home) = (queue(), home(1));
    let now = Instant::now();
    let [blue, green] = ["blue", "green"].map(|build| version(&queue, build));
    let _polls =
        [&blue, &green].map(|queue| registry.register_poll(queue.clone(), home.clone(), now));
    let shared = RangeKey {
        queue,
        live: true,
        home: home.id,
        generation: home.generation,
    };
    let registration = registry.state.lock().unwrap().ranges[&shared].id;
    let mut offers = WorkflowOffers::default();
    let need = |offers: &WorkflowOffers| registry.need(&shared, registration, offers);
    offer_tasks(&mut offers, &home, &blue, PASS_ADMISSIONS, STORAGE);
    offer_tasks(&mut offers, &home, &green, 5, PUSHED);
    let wanted = |offers: &WorkflowOffers| {
        registry.state.lock().unwrap().ranges[&shared].is_wanted(now, offers)
    };
    assert!(wanted(&offers), "green has new tasks only");
    assert_eq!(need(&offers), Need::Tasks(PASS_ADMISSIONS));
    offer_tasks(&mut offers, &home, &green, 24, STORAGE);
    assert!(!wanted(&offers));
    assert_eq!(need(&offers), Need::Tasks(PASS_ADMISSIONS - 24));
    offer_tasks(&mut offers, &home, &green, PASS_ADMISSIONS - 24, STORAGE);
    assert_eq!(need(&offers), Need::Nothing);
}

// A poll that is slow to go belongs to the registration that it was counted in, and not
// to the one that took its place when the range was given up and polled again.
#[test]
fn a_late_poll_leaves_the_next_registration_alone() {
    let registry = DiscoveryRegistry::default();
    let (queue, home) = (queue(), home(1));
    let now = Instant::now();
    let mut late = registry.register_poll(queue.clone(), home.clone(), now);
    registry.retire_acquisition(&home);
    let _poll = registry.register_poll(queue.clone(), home, now);
    let polls = || {
        let state = registry.state.lock().unwrap();
        let entry = state.ranges.values().next().unwrap();
        entry.demands.get(&queue).copied()
    };
    let one = Some(Polls {
        open: 1,
        waiting: 1,
    });
    late.has_task();
    assert_eq!(polls(), one);
    late.waits();
    assert_eq!(polls(), one);
    drop(late);
    assert_eq!(polls(), one);
}

#[test]
fn a_full_queue_is_read_again_when_a_page_has_room() {
    let registry = DiscoveryRegistry::default();
    let (queue, home) = (queue(), home(1));
    let start = Instant::now();
    let _poll = registry.register_poll(queue.clone(), home.clone(), start);
    let mut offers = WorkflowOffers::default();
    let mut offered = offer_tasks(&mut offers, &home, &queue, QUEUE_CAPACITY, STORAGE);
    for (task, revision) in &offered {
        offers.take(*task, *revision, Instant::now()).unwrap();
    }
    let (key, _, mut pass) = registry.select(start, &offers).unwrap();
    let need = registry.need(&key, pass.registration, &offers);
    assert_eq!(need, Need::Room(queue));
    let outcome = pass.tasks_to_find(need).unwrap_err();
    assert_eq!(outcome, SliceOutcome::Capacity);
    registry.complete(&key, outcome, pass, start);
    for room in 1..=PASS_ADMISSIONS {
        assert!(registry.select(start, &offers).is_none(), "{room}");
        let (task, revision) = offered.pop().unwrap();
        assert!(offers.finish(task, revision));
    }
    assert!(registry.select(start, &offers).is_some());
}

// What lies ready beyond the polls was taken within a second before, so twice as much
// is taken within two, and an offer lasts five.
#[test]
fn a_range_reads_ahead_as_far_as_its_workers_keep_up() {
    let registry = DiscoveryRegistry::default();
    let offers = WorkflowOffers::default();
    let mut now = Instant::now();
    let _poll = registry.register_poll(queue(), home(1), now);
    let mut look = |after: Duration| {
        now += after;
        let (key, _, pass) = registry.next(now).unwrap();
        let need = registry.need(&key, pass.registration, &offers);
        serve(&registry, &key, pass, now);
        need
    };
    assert_eq!(look(Duration::ZERO), Need::Tasks(1));
    for ahead in [1, 2, 4, 8, 16, 32, 64, 64] {
        assert_eq!(
            look(DISCOVERY_PERIOD - Duration::from_millis(1)),
            Need::Tasks(1 + ahead)
        );
    }
    assert_eq!(look(DISCOVERY_PERIOD), Need::Tasks(1));
}

// Whoever refuses a start, the task can be offered again at once. Without a limit the
// poll and the page would take turns as fast as storage answers.
#[tokio::test(start_paused = true)]
async fn tasks_that_nobody_can_start_are_tried_at_the_old_pace() {
    let registry = DiscoveryRegistry::default();
    let mut poll = registry.register_poll(queue(), home(1), Instant::now());
    for _ in 0..2 {
        let now = Instant::now();
        for _ in 0..PASS_ADMISSIONS {
            let (key, _, pass) = registry.next(now).unwrap();
            serve(&registry, &key, pass, now);
            poll.has_task();
            assert!(registry.next(now).is_none());
            poll.waits();
        }
        assert!(registry.next(now).is_none(), "the second stays");
        tokio::time::advance(DISCOVERY_PERIOD).await;
    }
    assert!(registry.next(Instant::now()).is_some());
}

// Of the many starts of a long drain a few fail now and then. They never add up to a
// pause, however long it lasts.
#[tokio::test(start_paused = true)]
async fn failed_starts_that_lie_apart_hold_nothing_up() {
    let registry = DiscoveryRegistry::default();
    let mut poll = registry.register_poll(queue(), home(1), Instant::now());
    for failure in 0..PASS_ADMISSIONS * 4 {
        let now = Instant::now();
        let Some((key, _, pass)) = registry.next(now) else {
            panic!("the drain stands still after {failure} failures");
        };
        serve(&registry, &key, pass, now);
        poll.has_task();
        poll.waits();
        tokio::time::advance(DISCOVERY_PERIOD / 50).await;
    }
}

#[tokio::test]
async fn idle_pressure_never_evicts_active_registrations() {
    let registry = DiscoveryRegistry::default();
    let now = Instant::now();
    let active_queue = queue();
    let _active = registry.register_poll(active_queue.clone(), home(0), now);
    for index in 0..IDLE_CAPACITY + 10 {
        let mut idle_queue = active_queue.clone();
        idle_queue.task_queue.0 = index.to_string();
        drop(registry.register_poll(idle_queue, home(0), now));
    }
    registry.retire(Instant::now());
    let state = registry.state.lock().unwrap();
    assert_eq!(state.ranges.len(), IDLE_CAPACITY + 1);
    assert!(
        state
            .ranges
            .values()
            .any(|entry| entry.demands.contains_key(&active_queue))
    );
}

#[test]
fn evicted_query_cannot_complete_into_a_recreated_registration() {
    let registry = DiscoveryRegistry::default();
    let queue = queue();
    let now = Instant::now();
    let guard = registry.register_poll(queue.clone(), home(3), now);
    let (old_key, _, mut old_pass) = registry.next(now).unwrap();
    old_pass.after = Some(WorkflowDispatchPosition {
        priority_key: 3,
        scheduled_at: OffsetDateTime::UNIX_EPOCH,
        run_key: RunKey::new(),
    });
    drop(guard);
    let later = now + IDLE_GRACE + Duration::from_secs(1);
    registry.retire(later);
    assert!(old_pass.cancel.is_cancelled());
    let _replacement = registry.register_poll(queue, home(3), later);
    let (new_key, _, new_pass) = registry.next(later).unwrap();
    assert_eq!(old_key, new_key);
    assert_ne!(old_pass.registration, new_pass.registration);
    registry.complete(&old_key, SliceOutcome::Yield, old_pass, later);
    assert!(registry.next(later).is_none());
    assert!(new_pass.after.is_none());
    registry.complete(&new_key, SliceOutcome::Complete, new_pass, later);
}

/// Queues of one namespace, in another order than their names.
pub(crate) fn queues_out_of_order(like: &QueueKey) -> Vec<QueueKey> {
    (0..12)
        .map(|index| QueueKey {
            task_queue: TaskQueueName(format!("queue-{:02}", index * 7 % 12)),
            ..like.clone()
        })
        .collect()
}

/// Cancel what `retire` retires while a page of every range is under way, and
/// return the registrations in the order in which their pages end.
pub(crate) async fn ends_in_order(
    pages: Vec<(u64, CancellationToken)>,
    retire: impl FnOnce(),
) -> Vec<u64> {
    let (ended, mut order) = tokio::sync::mpsc::unbounded_channel();
    for (registration, cancel) in pages {
        let ended = ended.clone();
        tokio::spawn(async move {
            cancel.cancelled().await;
            ended.send(registration).expect("the test listens");
        });
    }
    drop(ended);
    // Every page waits before anything is retired.
    tokio::task::yield_now().await;
    retire();
    let mut registrations = Vec::new();
    while let Some(registration) = order.recv().await {
        registrations.push(registration);
    }
    registrations
}

// Invariant: ranges end in the order in which they were registered, and their
// queues are handed back in the order of their names, whatever order the map has.
#[tokio::test]
async fn ranges_are_retired_in_one_order() {
    let registry = DiscoveryRegistry::default();
    let now = Instant::now();
    let home = home(3);
    let _demands: Vec<_> = queues_out_of_order(&queue())
        .into_iter()
        .map(|queue| registry.register_poll(queue, home.clone(), now))
        .collect();
    let mut pages = Vec::new();
    while let Some((_, _, pass)) = registry.next(now) {
        pages.push((pass.registration, pass.cancel));
    }
    let ranges = registry.registered_ranges();
    let mut retired = Vec::new();
    let ended = ends_in_order(pages, || {
        home.cancel.cancel();
        retired = registry.retire(now);
    })
    .await;
    assert_eq!(ended.len(), ranges);
    assert!(ended.is_sorted(), "{ended:?}");
    let names: Vec<_> = retired
        .iter()
        .map(|(_, queue)| &queue.task_queue.0)
        .collect();
    assert_eq!(names.len(), ranges);
    assert!(names.is_sorted(), "{names:?}");
}

#[tokio::test]
async fn broker_retains_taken_identity_and_keeps_speculative_delivery_separate() {
    let broker = InMemoryBroker::with_discovery(Arc::new(Homes(Mutex::new(home(0)))));
    let queue = queue();
    let item = transition(&queue, 0);
    let task = offer(&item);
    let key = (task.run_key, task.logical_seq);
    broker.publish_workflow_task(task.clone(), None).await;
    let (_, entered) = broker
        .try_claim_workflow_task(&queue, task.run_key)
        .await
        .unwrap();
    broker.publish_workflow_task(task.clone(), None).await;
    assert!(
        broker
            .try_claim_workflow_task(&queue, task.run_key)
            .await
            .is_none()
    );
    broker.finish_offer(key, entered).await;
    broker.publish_workflow_task(task.clone(), None).await;
    assert!(
        broker
            .try_claim_workflow_task(&queue, task.run_key)
            .await
            .is_some()
    );
    broker.finish_offer(key, entered).await;
    broker
        .expire_offers(Instant::now() + Duration::from_secs(6))
        .await;
    broker
        .publish_speculative_workflow_task(task.clone(), TaskSource::Default, None)
        .await;
    broker
        .expire_offers(Instant::now() + Duration::from_secs(60))
        .await;
    assert!(
        broker
            .poll_workflow_task(&queue, &WorkerIdentity("worker".into()), Duration::ZERO)
            .await
            .unwrap()
            .is_some()
    );
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(100))]
    // Feature: workflow-dispatch, Property 5: Ownership-scoped bounded offers
    // Placement retirement cancels demand and offers before a replacement can serve.
    #[test]
    fn placement_provider_retires_every_old_generation(partitions in 1u32..65, bundles in 1u32..17) {
        tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(async {
            let owner = Arc::new(RwLock::new(crate::shard::ShardOwner::new(bundles)));
            let homes = Arc::new(PlacementQueueHomes { owner: owner.clone(), counts: RwLock::new((partitions, bundles)) });
            let queue = queue();
            let id = tokeira_types::bundle_for_partition(tokeira_types::workflow_queue_partition(queue.namespace_id, &queue.task_queue.0, partitions), bundles);
            assert!(homes.local_home(&queue).is_none());
            owner.write().unwrap().record_acquired(id, tokeira_types::ShardEpoch(3));
            assert!(homes.local_home(&queue).is_none());
            owner.write().unwrap().mark_active(id);
            let old = homes.local_home(&queue).unwrap();
            let broker = InMemoryBroker::with_discovery(homes.clone());
            let task = offer(&transition(&queue, 0));
            let key = (task.run_key, task.logical_seq);
            broker.publish_workflow_task(task.clone(), None).await;
            assert!(broker.knows_offer(key).await);
            let registry = DiscoveryRegistry::default();
            let _demand = registry.register_poll(queue.clone(), old.clone(), Instant::now());
            owner.write().unwrap().record_acquired(id, tokeira_types::ShardEpoch(3));
            assert!(old.cancel.is_cancelled());
            assert!(homes.local_home(&queue).is_none());
            for (retired, queue) in registry.retire(Instant::now()) {
                broker.retire_offers(&retired, &queue).await;
            }
            assert_eq!(registry.registered_ranges(), 0);
            assert!(!broker.knows_offer(key).await);
            owner.write().unwrap().mark_active(id);
            let replacement = homes.local_home(&queue).unwrap();
            assert!(replacement.generation > old.generation);
            broker.publish_workflow_task(task, None).await;
            assert!(broker.knows_offer(key).await);
        });
    }
}

#[cfg(feature = "test-support")]
#[tokio::test(start_paused = true)]
async fn manual_discovery_waits_for_admission_and_joins_its_slice() {
    let store = Arc::new(InMemoryStore::default());
    let queue = queue();
    let home = home(0);
    let homes = Arc::new(Homes(Mutex::new(home.clone())));
    let broker = InMemoryBroker::with_discovery(homes.clone());
    let registry = DiscoveryRegistry::default();
    let _guard = registry.register_poll(queue.clone(), home, Instant::now());
    let item = transition(&queue, 0);
    let key = item.next_state.run_key;
    commit(&store, item).await;
    let owner = Arc::new(RwLock::new(crate::shard::ShardOwner::new(1)));
    let shutdown = crate::RuntimeShutdownHandle::manual();
    let mut pass = DiscoveryPass::new(
        WorkflowSource {
            repo: store.clone(),
            registry: Arc::new(RwLock::new(None)),
        },
        registry,
        broker.clone(),
        crate::activity_discovery::ActivityDiscovery {
            source: Arc::new(crate::activity_discovery::ActivitySource {
                repo: store,
                registry: Arc::new(RwLock::new(None)),
                owner,
            }),
            registry: crate::activity_discovery::ActivityDiscoveryRegistry::default(),
            broker: crate::InMemoryActivityBroker::with_discovery(homes),
            clock: Arc::new(crate::test_clock::TestClock::new()),
        },
        shutdown.cancellation_token(),
        Some(shutdown.clone()),
    );
    tokio::time::advance(std::time::Duration::from_secs(60)).await;
    assert!(broker.try_claim_workflow_task(&queue, key).await.is_none());
    pass.advance().await;
    pass.join().await;
    assert!(broker.try_claim_workflow_task(&queue, key).await.is_some());
    shutdown.begin_shutdown();
    shutdown.join().await;
    assert_eq!(shutdown.remaining_tasks(), 0);
}
