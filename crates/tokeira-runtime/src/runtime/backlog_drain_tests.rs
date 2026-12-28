//! A pile of waiting workflow tasks reaches its workers as fast as they take it.
//!
//! Every pile is committed without a word to the node, as it stands after a restart
//! or once its offers have expired, so only discovery finds it. Time is paused, and
//! each read takes 5 ms of it. The cases compare that time and count what the node
//! reads; they say nothing about the machine that runs them.

use super::{
    discovery_tests,
    repair_tests::Repo,
    start_routing_tests::{DEPLOYMENT, Fixture, settle},
    *,
};
use crate::{
    discovery::{DISCOVERY_PERIOD, LOOKUPS, tests::transition},
    workflow_offers::{OFFER_LEASE, OfferSource},
};
use std::collections::HashSet;
use tokeira_kernel::{
    Priority, VersioningBehavior, WorkerDeploymentVersionRef, WorkflowVersioningInfo,
};
use tokeira_storage::{DeploymentTaskQueueType, InMemoryStore, WriteFence, read_probe::ReadProbe};
use tokio::{sync::watch, task::JoinSet, time::Instant};

const READ: std::time::Duration = std::time::Duration::from_millis(5);
const NO_WORK: std::time::Duration = std::time::Duration::ZERO;
/// Longer than any case needs, so that a drain that stands still ends the case.
const PATIENCE: std::time::Duration = std::time::Duration::from_secs(600);

struct Node {
    repo: Arc<Repo>,
    fixture: Fixture<Repo>,
    probes: Vec<ReadProbe>,
}

/// The workers of one queue, and what they have taken, in order.
struct Workers {
    polls: JoinSet<()>,
    taken: watch::Receiver<Vec<(RunKey, Instant)>>,
}

impl Workers {
    async fn have_taken(&mut self, count: usize) {
        let waiting = self.taken.wait_for(|taken| taken.len() >= count);
        let reached = matches!(tokio::time::timeout(PATIENCE, waiting).await, Ok(Ok(_)));
        let taken = self.taken.borrow().len();
        assert!(reached, "the workers took {taken} of {count} tasks");
    }

    fn runs(&self) -> Vec<RunKey> {
        self.taken.borrow().iter().map(|(run, _)| *run).collect()
    }

    /// Each of `runs` once and nothing else.
    fn took_each_once(&self, runs: &[RunKey]) {
        let mut taken = self.runs();
        taken.sort_unstable();
        let mut runs = runs.to_vec();
        runs.sort_unstable();
        assert_eq!(taken.len(), runs.len());
        assert_eq!(taken, runs);
    }

    async fn leave(mut self) {
        self.polls.shutdown().await;
    }
}

impl Node {
    /// A node over `store` that starts up to 256 tasks side by side.
    fn over(store: &InMemoryStore) -> Self {
        let repo = Arc::new(Repo::with_inner(store.clone()));
        *repo.reads_take.lock().unwrap() = READ;
        *repo.commits_take.lock().unwrap() = READ;
        let clock = tokeira_clock::system_clock();
        let fixture = Fixture::over(Arc::new(store.clone()), repo.clone(), clock);
        Self {
            repo,
            fixture,
            probes: Vec::new(),
        }
    }

    fn new() -> Self {
        Self::over(&store())
    }

    /// Have `count` workers take the queue's tasks, each for `work`.
    fn work(&self, queue: &QueueKey, count: usize, work: std::time::Duration) -> Workers {
        let (told, taken) = watch::channel(Vec::new());
        let told = Arc::new(told);
        let mut polls = JoinSet::new();
        for _ in 0..count {
            let (runtime, queue) = (self.fixture.runtime.clone(), queue.clone());
            let told = told.clone();
            polls.spawn(async move {
                loop {
                    let polled = runtime
                        .poll_workflow_activation(
                            queue.clone(),
                            None,
                            WorkerIdentity("worker".into()),
                            std::time::Duration::from_secs(60),
                        )
                        .await
                        .unwrap();
                    if let Some(WorkflowActivation::WorkflowTask(task)) = polled {
                        told.send_modify(|taken| taken.push((task.run_key, Instant::now())));
                        tokio::time::sleep(work).await;
                    }
                }
            });
        }
        Workers { polls, taken }
    }

    /// Count from now on how often each of `runs` is loaded.
    fn watch(&mut self, runs: &[RunKey]) {
        let probe = |run: &RunKey| ReadProbe::start(*run, "drain");
        self.probes.extend(runs.iter().map(probe));
    }

    /// How often discovery has loaded each run that is watched, to find its task's
    /// queue. The start of a task loads its run too, which doesn't count.
    fn loads(&self) -> usize {
        let discovered = ("normal-discovery", "logical");
        self.probes
            .iter()
            .filter_map(|probe| probe.report().counts.get(&discovered).copied())
            .sum()
    }

    /// Hardly a run that is watched was loaded twice. A start that ends while a page is
    /// being read leaves a row there whose offer has gone, and its run is looked at.
    fn loaded_each_once(&self) {
        let (loads, runs) = (self.loads(), self.probes.len());
        assert!(
            (runs..=runs + runs / 20).contains(&loads),
            "{loads} loads of {runs} runs"
        );
    }

    fn pages(&self) -> usize {
        self.repo.dispatch_pages.lock().unwrap().len()
    }

    async fn stop(self, workers: impl IntoIterator<Item = Workers>) {
        for workers in workers {
            workers.leave().await;
        }
        discovery_tests::stop(&self.fixture.runtime).await;
    }
}

fn store() -> InMemoryStore {
    InMemoryStore::with_shard_count(8).with_commit_concurrency_ceiling(256)
}

/// A queue in a namespace of its own.
fn queue() -> QueueKey {
    QueueKey {
        namespace_id: NamespaceId::new(),
        task_queue: TaskQueueName("pile".into()),
        task_kind: TaskKind::Workflow,
        deployment: None,
        build_id: None,
    }
}

/// Store the run `index` of `queue`, whose first task waits, and tell no node.
async fn leave_waiting(
    store: &InMemoryStore,
    queue: &QueueKey,
    index: usize,
    change: impl FnOnce(&mut WorkflowState),
) -> RunKey {
    let mut item = transition(queue, index);
    // No case starts a task anew because its worker took too long.
    item.next_state.workflow_task_timeout = Duration::hours(1);
    change(&mut item.next_state);
    let run_key = item.next_state.run_key;
    let stored = store
        .commit_transition(run_key, item, WriteFence::Unfenced)
        .await
        .unwrap();
    assert!(matches!(stored, CommitResult::Applied { .. }));
    run_key
}

async fn pile(store: &InMemoryStore, queue: &QueueKey, count: usize) -> Vec<RunKey> {
    let mut runs = Vec::new();
    for index in 0..count {
        runs.push(leave_waiting(store, queue, index, |_| ()).await);
    }
    runs
}

fn urgent(state: &mut WorkflowState) {
    state.priority = Some(Priority {
        priority_key: 1,
        fairness_key: String::new(),
        fairness_weight: 1.0,
    });
}

#[tokio::test(start_paused = true)]
async fn a_pile_drains_as_fast_as_its_workers_take_it() {
    let node = Node::new();
    let queue = queue();
    let runs = pile(&node.fixture.store, &queue, 1_000).await;
    let from = Instant::now();
    let mut workers = node.work(&queue, 100, NO_WORK);
    workers.have_taken(runs.len()).await;
    let took = from.elapsed();
    // A pause of a second after each 64 tasks would make it fifteen.
    let slowest = std::time::Duration::from_secs(2);
    // Each run is loaded once. The node loads no more of them side by side than this.
    let quickest = READ * u32::try_from(runs.len() / LOOKUPS).unwrap();
    assert!((quickest..slowest).contains(&took), "{took:?}");
    workers.took_each_once(&runs);
    node.stop([workers]).await;
}

// What waits is offered from the most urgent task on. A task that arrives while its
// queue drains is read from the head of the queue by the next pass, and stands
// before all that was offered earlier.
#[tokio::test(start_paused = true)]
async fn an_urgent_task_overtakes_the_pile_that_is_draining() {
    let node = Node::new();
    let queue = queue();
    let store = &node.fixture.store;
    let mut runs = pile(store, &queue, 1_000).await;
    let work = std::time::Duration::from_millis(100);
    let mut workers = node.work(&queue, 20, work);
    for (index, taken) in [(1_000, 300), (1_001, 420)] {
        workers.have_taken(taken).await;
        let before = workers.runs().len();
        let run = leave_waiting(store, &queue, index, urgent).await;
        runs.push(run);
        workers.have_taken(before + 100).await;
        let place = workers.runs().iter().position(|taken| *taken == run);
        // The tasks in hand and those offered already, which are one page at most.
        assert!(
            place.is_some_and(|place| place <= before + 64 + 20),
            "the urgent task went {place:?}, and {before} had gone before it came"
        );
    }
    workers.have_taken(runs.len()).await;
    workers.took_each_once(&runs);
    node.stop([workers]).await;
}

/// Have the run's first task scheduled after those of every pile, in the order of `index`.
fn schedule_later(state: &mut WorkflowState, index: usize) {
    let pending = state.pending_workflow_task.as_mut().unwrap();
    pending.scheduled_at += Duration::seconds(index.try_into().unwrap());
}

/// Store a run whose first task was scheduled after those of every pile, and offer the
/// task on `queue` as the node does that commits it.
async fn push(
    node: &Node,
    queue: &QueueKey,
    index: usize,
    change: impl FnOnce(&mut WorkflowState),
) -> RunKey {
    let unversioned = QueueKey {
        deployment: None,
        build_id: None,
        ..queue.clone()
    };
    let mut committed = None;
    let run_key = leave_waiting(&node.fixture.store, &unversioned, index, |state| {
        change(state);
        schedule_later(state, index);
        let pending = state.pending_workflow_task.as_ref().unwrap();
        committed = Some((
            pending.logical_seq,
            pending.scheduled_at,
            state.priority.clone(),
        ));
    })
    .await;
    let (logical_seq, scheduled_at, priority) = committed.unwrap();
    let task = DispatchableWorkflowTask {
        run_key,
        logical_seq,
        queue: queue.clone(),
        sticky_preferred: None,
        normal_queue: None,
        sticky_deadline: None,
        priority,
        order: None,
    };
    let broker = node.fixture.runtime.broker();
    broker
        .admit_workflow_offer(task, OfferSource::Local, Some(scheduled_at), None, true)
        .await;
    run_key
}

// New tasks have come faster than the workers are done, so the queue keeps its last
// places for the older ones and turns the next new ones away. An urgent one has a place
// all the same, and the next worker that is done takes it.
#[tokio::test(start_paused = true)]
async fn an_urgent_task_goes_next_while_new_ones_are_turned_away() {
    const WORKERS: usize = 10;
    let node = Node::new();
    let queue = queue();
    let mut runs = pile(&node.fixture.store, &queue, 100).await;
    for index in 100..400 {
        runs.push(push(&node, &queue, index, |_| ()).await);
    }
    let mut workers = node.work(&queue, WORKERS, std::time::Duration::from_secs(1));
    workers.have_taken(2 * WORKERS).await;
    let before = workers.runs().len();
    let run = push(&node, &queue, 400, urgent).await;
    runs.push(run);
    workers.have_taken(before + WORKERS).await;
    let place = workers.runs().iter().position(|taken| *taken == run);
    assert!(
        place.is_some_and(|place| place < before + WORKERS),
        "the urgent task went {place:?}, and {before} had gone before it came"
    );
    workers.have_taken(runs.len()).await;
    workers.took_each_once(&runs);
    node.stop([workers]).await;
}

// New tasks come faster than the workers are done, and each is offered as it is
// committed, so no poll ever waits for a task from storage. The older ones go first all
// the same.
#[tokio::test(start_paused = true)]
async fn a_pile_drains_before_the_new_tasks_that_keep_every_worker_busy() {
    let node = Node::new();
    let queue = queue();
    let runs = pile(&node.fixture.store, &queue, 600).await;
    let mut new = runs.len()..;
    for index in new.by_ref().take(300) {
        push(&node, &queue, index, |_| ()).await;
    }
    let work = std::time::Duration::from_millis(100);
    let workers = node.work(&queue, 20, work);
    let from = Instant::now();
    let mut left: HashSet<_> = runs.iter().copied().collect();
    let mut seen = 0;
    while !left.is_empty() {
        tokio::time::sleep(work / 10).await;
        for index in new.by_ref().take(3) {
            push(&node, &queue, index, |_| ()).await;
        }
        let taken = workers.runs();
        for run in &taken[seen..] {
            left.remove(run);
        }
        seen = taken.len();
        // The workers take 200 tasks a second, so the pile alone keeps them for three.
        let took = from.elapsed();
        assert!(
            took < std::time::Duration::from_secs(6),
            "{} of {} older tasks wait still, and {seen} tasks have gone",
            left.len(),
            runs.len()
        );
    }
    node.stop([workers]).await;
}

/// Have the run's tasks go to `build`, whichever version is current.
fn pin(state: &mut WorkflowState, build: &str) {
    state.versioning_info = Some(WorkflowVersioningInfo {
        behavior: VersioningBehavior::Pinned,
        deployment_version: Some(WorkerDeploymentVersionRef {
            deployment_name: DEPLOYMENT.into(),
            build_id: build.into(),
        }),
        ..Default::default()
    });
}

// One pass reads the tasks of two versions. Both always have starts under way and offers
// that lie ready. Blue's are from its pile, which is the oldest, and green's are new
// tasks, which come faster than they are done. Green has older ones too, behind blue's
// pile. That blue has its page doesn't make up for them.
#[tokio::test(start_paused = true)]
async fn a_pile_of_one_version_leaves_the_other_its_older_tasks() {
    const BLUE: usize = 200;
    const GREEN: usize = 100;
    let store = store();
    let node = Node::over(&store);
    let f = &node.fixture;
    f.serve(DeploymentTaskQueueType::Workflow).await;
    f.set_current(Some("green")).await;
    // The starts take their time and end apart, so that each version always has a poll.
    let millis = std::time::Duration::from_millis;
    *node.repo.commits_take.lock().unwrap() = millis(100);
    *node.repo.commits_apart.lock().unwrap() = millis(1);
    for index in 0..BLUE {
        leave_waiting(&store, &f.queue, index, |state| pin(state, "blue")).await;
    }
    let mut left = HashSet::new();
    for index in BLUE..BLUE + GREEN {
        let older = leave_waiting(&store, &f.queue, index, |state| {
            schedule_later(state, index);
        });
        left.insert(older.await);
    }
    let green = f.of(Some("green"));
    let mut new = BLUE + GREEN..;
    for index in new.by_ref().take(GREEN) {
        push(&node, &green, index, |_| ()).await;
    }
    let blue_workers = node.work(&f.of(Some("blue")), 6, NO_WORK);
    let workers = node.work(&green, 20, NO_WORK);
    let mut seen = 0;
    while !left.is_empty() {
        tokio::time::sleep(millis(10)).await;
        for index in new.by_ref().take(2) {
            push(&node, &green, index, |_| ()).await;
        }
        let taken = workers.runs();
        for run in &taken[seen..] {
            left.remove(run);
        }
        seen = taken.len();
        let of_blue = blue_workers.runs().len();
        assert!(
            of_blue < BLUE / 2,
            "blue has had {of_blue} of its tasks and green {seen}, and {} of {GREEN} older \
             ones wait still",
            left.len()
        );
    }
    node.stop([blue_workers, workers]).await;
}

#[tokio::test(start_paused = true)]
async fn full_queues_share_the_node_and_leave_a_quiet_one_its_turn() {
    const TASKS: usize = 600;
    for full in [2, 12] {
        let node = Node::new();
        let store = &node.fixture.store;
        let mut drains = Vec::new();
        for _ in 0..full {
            let queue = queue();
            let runs = pile(store, &queue, TASKS).await;
            drains.push((runs, node.work(&queue, 40, NO_WORK)));
        }
        let from = Instant::now();
        let quiet = queue();
        let mut waiting = node.work(&quiet, 1, NO_WORK);
        drains[0].1.have_taken(TASKS / 4).await;
        // The quiet queue's push is lost while the others drain.
        let committed = Instant::now();
        let run = leave_waiting(store, &quiet, 0, |_| ()).await;
        waiting.have_taken(1).await;
        assert_eq!(waiting.runs(), [run]);
        // A pass starts within a tenth of a second after its second is over. It has a page
        // to read, and then the loads of the four queues that drain at that moment stand
        // before its own.
        let found = node.repo.first_loads.lock().unwrap()[&run] - committed;
        let latest = DISCOVERY_PERIOD + DISCOVERY_PERIOD / 10 + READ * 10;
        assert!(found <= latest, "after {found:?}");

        drains[0].1.have_taken(TASKS).await;
        for (runs, workers) in &mut drains {
            let taken = workers.runs().len();
            assert!(taken >= TASKS / 2, "a queue had {taken} of {TASKS} turns");
            workers.have_taken(TASKS).await;
            workers.took_each_once(runs);
        }
        let took = from.elapsed();
        // However many drain, the node loads no more runs side by side than for one.
        let quickest = READ * u32::try_from(full * TASKS / LOOKUPS).unwrap();
        let slowest = std::time::Duration::from_secs(9);
        assert!((quickest..slowest).contains(&took), "{took:?}");
        let workers = drains.into_iter().map(|(_, workers)| workers);
        node.stop(workers.chain([waiting])).await;
    }
}

// Workers that are slower than the reads set the pace. The node reads ahead of
// them no more than they take before an offer expires, so it loads no run twice.
#[tokio::test(start_paused = true)]
async fn slow_workers_cost_no_repeated_reads() {
    let seconds = std::time::Duration::from_secs;
    // The workers, how long each works on a task, and the tasks.
    for (count, work, tasks) in [
        (1, seconds(3), 40),
        (4, seconds(1), 120),
        (8, seconds(1) / 4, 640),
        (60, seconds(2), 600),
    ] {
        let mut node = Node::new();
        let queue = queue();
        let runs = pile(&node.fixture.store, &queue, tasks).await;
        node.watch(&runs);
        let from = Instant::now();
        let mut workers = node.work(&queue, count, work);
        workers.have_taken(tasks).await;
        workers.took_each_once(&runs);
        let took = from.elapsed();
        let read = node.pages();
        node.loaded_each_once();
        // What is offered ahead doubles from one within two seconds, a page for each time.
        assert!(
            read as f64 <= took.as_secs_f64() * 4.0,
            "{count} workers of {work:?}: {read} pages in {took:?}"
        );
        node.stop([workers]).await;
    }
}

// More tasks are being started than a queue may have offered at once. The starts end
// one by one, and each makes room for one task. A look at the pile for each would read
// the 256 offered rows again for one new one.
#[tokio::test(start_paused = true)]
async fn a_queue_at_its_limit_waits_for_a_page_of_room() {
    let mut node = Node::new();
    *node.repo.commits_take.lock().unwrap() = std::time::Duration::from_millis(500);
    // Longer than a page takes to read. The last of them ends well within the lease of
    // its offer.
    *node.repo.commits_apart.lock().unwrap() = std::time::Duration::from_millis(8);
    let queue = queue();
    let runs = pile(&node.fixture.store, &queue, 1_280).await;
    node.watch(&runs);
    let mut workers = node.work(&queue, 400, NO_WORK);
    workers.have_taken(runs.len()).await;
    workers.took_each_once(&runs);
    let pages = node.pages();
    // For each 64 tasks, four pages of offered rows, one of new ones, and a few to spare.
    // A look for each place that comes back would read more than 700 in all.
    assert!(pages <= runs.len() / 64 * 8, "{pages} pages");
    node.loaded_each_once();
    node.stop([workers]).await;
}

#[tokio::test(start_paused = true)]
async fn a_pile_is_left_alone_while_nobody_polls() {
    let mut node = Node::new();
    let queue = queue();
    let runs = pile(&node.fixture.store, &queue, 1_000).await;
    node.watch(&runs);
    let mut workers = node.work(&queue, 20, NO_WORK);
    workers.have_taken(300).await;
    let taken = workers.taken.clone();
    workers.leave().await;
    tokio::time::sleep(DISCOVERY_PERIOD).await;
    let read = (node.pages(), node.loads());
    tokio::time::sleep(DISCOVERY_PERIOD * 10).await;
    assert_eq!((node.pages(), node.loads()), read);
    assert!(taken.borrow().len() < runs.len());

    // The rest waits as it did, for the next poll.
    let left = runs.len() - taken.borrow().len();
    let mut workers = node.work(&queue, 20, NO_WORK);
    // A poll that left with its task in hand counts among neither.
    workers.have_taken(left - 20).await;
    node.stop([workers]).await;
}

// Polls wait, and all that waits is for a version that nobody runs. Reading such a
// pile gives nobody a task, so it goes on at one run after the other, and once it has been
// read to its end the next pass comes a second later.
#[tokio::test(start_paused = true)]
async fn a_pile_for_another_version_is_read_no_faster_for_waiting_polls() {
    const TASKS: usize = 500;
    let mut node = Node::new();
    let queue = queue();
    let mut runs = Vec::new();
    for index in 0..TASKS {
        let pinned = leave_waiting(&node.fixture.store, &queue, index, |state| {
            pin(state, "gone");
        });
        runs.push(pinned.await);
    }
    node.watch(&runs);
    let workers = node.work(&queue, 30, NO_WORK);
    tokio::time::sleep(std::time::Duration::from_secs(20)).await;
    assert!(workers.runs().is_empty());
    // One load after the other makes 2.5 s of 500, and each pass rests a second, so six
    // passes begin in this time.
    let loads = node.loads();
    assert!((3 * TASKS..=7 * TASKS).contains(&loads), "{loads} loads");
    node.stop([workers]).await;
}

// The routing changes on another node, whose notice is lost, while tasks stand
// offered to the old version's queue. A pass doesn't load a run whose task is offered where
// it belongs. These no longer are, so they go to the new version's workers without
// waiting for their offers to expire.
#[tokio::test(start_paused = true)]
async fn offers_follow_a_version_change_during_the_drain() {
    let store = store();
    let mut node = Node::over(&store);
    let other = Node::over(&store);
    let f = &node.fixture;
    f.serve(DeploymentTaskQueueType::Workflow).await;
    f.set_current(Some("blue")).await;
    let runs = pile(&store, &f.queue, 400).await;
    node.watch(&runs);
    let f = &node.fixture;
    let work = std::time::Duration::from_millis(50);
    let mut green = node.work(&f.of(Some("green")), 20, NO_WORK);
    let mut blue = node.work(&f.of(Some("blue")), 10, work);
    blue.have_taken(200).await;
    let taken = blue.taken.clone();
    blue.leave().await;
    let left_blue = node.loads() - taken.borrow().len();
    assert!(left_blue > 10, "{left_blue} offers wait on blue's queue");

    other.fixture.set_current(Some("green")).await;
    let changed = Instant::now();
    // A poll of blue that left may have held a task that it then lost.
    green
        .have_taken(runs.len() - taken.borrow().len() - 10)
        .await;
    let took = changed.elapsed();
    // The node reads the routing anew within a second, and looks within another.
    assert!(took < std::time::Duration::from_secs(3), "{took:?}");
    settle().await;
    node.stop([green]).await;
    other.stop([]).await;
}

// Many workers go at once, most of them while their starts wait for a turn. Their tasks go
// to the workers that are left before any offer's time is over, although the starts of
// those who went stand in line before theirs. Only a task whose start was being committed
// at that moment belongs to nobody until it times out.
#[tokio::test(start_paused = true)]
async fn the_tasks_of_workers_that_go_at_once_are_taken_by_those_left() {
    const TASKS: usize = 200;
    const SIDE_BY_SIDE: usize = 4;
    let millis = std::time::Duration::from_millis;
    let store = InMemoryStore::with_shard_count(8);
    let store = store.with_commit_concurrency_ceiling(SIDE_BY_SIDE);
    let node = Node::over(&store);
    *node.repo.commits_take.lock().unwrap() = millis(20);
    let (mut runs, mut leaving, mut left) = (Vec::new(), Vec::new(), Vec::new());
    for queue in [queue(), queue()] {
        for index in 0..TASKS {
            runs.push(push(&node, &queue, index, |_| ()).await);
        }
        // Each worker takes one task and keeps it.
        leaving.push(node.work(&queue, TASKS, PATIENCE));
        settle().await;
        left.push(node.work(&queue, TASKS, PATIENCE));
    }
    tokio::time::sleep(millis(50)).await;
    let mut taken: Vec<_> = leaving.iter().flat_map(Workers::runs).collect();
    assert!(!taken.is_empty(), "no start has ended");
    let gone = Instant::now();
    for workers in leaving {
        workers.leave().await;
    }

    let others = || {
        left.iter()
            .map(|workers| workers.runs().len())
            .sum::<usize>()
    };
    while others() + taken.len() < runs.len() - SIDE_BY_SIDE {
        let waited = gone.elapsed();
        assert!(waited < OFFER_LEASE, "{} tasks after {waited:?}", others());
        tokio::time::sleep(millis(10)).await;
    }
    tokio::time::sleep(OFFER_LEASE * 2).await;
    taken.extend(left.iter().flat_map(Workers::runs));
    let for_nobody = runs.len() - taken.len();
    assert!((1..=SIDE_BY_SIDE).contains(&for_nobody), "{for_nobody}");
    taken.sort_unstable();
    taken.dedup();
    assert_eq!(taken.len(), runs.len() - for_nobody, "a task went twice");
    for run in runs {
        let LoadedRun::Existing(state) = store.load_run(run).await.unwrap() else {
            panic!("run missing");
        };
        let task = state.pending_workflow_task.unwrap();
        assert!(task.started_event_id.is_some());
    }
    node.stop(left).await;
}

#[tokio::test(start_paused = true)]
async fn a_restart_with_ten_thousand_waiting_tasks_drains_in_seconds() {
    let store = store();
    let queue = queue();
    let runs = pile(&store, &queue, 10_000).await;
    let node = Node::over(&store);
    let from = Instant::now();
    let mut workers = node.work(&queue, 200, NO_WORK);
    workers.have_taken(runs.len()).await;
    let took = from.elapsed();
    assert!(took < std::time::Duration::from_secs(15), "{took:?}");
    workers.took_each_once(&runs);
    node.stop([workers]).await;
}
