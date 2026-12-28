//! Several nodes over one repository: which of them drives a schedule, what a request on
//! any of them does and shows, and what a crash, a stall or a wrong clock can't change.
//!
//! Each node has its own driver and its own hook on the repository. They share the workflow
//! runtime, because where a run lives has nothing to do with who drives its schedule. In
//! [`homes`] another node owns the workflows' homes.

mod homes;
mod zones;

use std::collections::VecDeque;

use async_trait::async_trait;
use time::macros::datetime;
use tokeira_clock::Clock;
use tokeira_kernel::{WorkflowCommand, WorkflowState};
use tokeira_storage::{
    LeaseClaim, RecordWrite,
    schedule::{
        DELETED_SCHEDULE_KEPT, NewSchedule, SCHEDULE_DUE_PER_BUCKET, ScheduleCreate,
        ScheduleHandover, ScheduleInbox, ScheduleLoad, ScheduleRepository, StoredSchedule,
    },
    test_hooks::{
        StoreCall, StoreCompletion, StoreDecision, StoreFault, StoreHook, TaskKey, in_task,
        repository::HookedRepository,
    },
};
use tokio::{sync::Notify, task::JoinHandle, time::advance};

use super::*;
use crate::{
    RuntimeShutdownHandle,
    outbound::test_repository::{
        Repository,
        RequestFault::{self, LoseReply, Refuse},
    },
    schedule::{
        driver::WORK_AT_ONCE,
        store::{ScheduleStore as Schedules, name_of},
        stored::token_of,
    },
    test_clock::TestClock,
};

const NIGHT: OffsetDateTime = datetime!(2026-01-05 00:59:50 UTC);

const POLICIES: [OverlapPolicy; 6] = [
    OverlapPolicy::Skip,
    OverlapPolicy::BufferOne,
    OverlapPolicy::BufferAll,
    OverlapPolicy::CancelOther,
    OverlapPolicy::TerminateOther,
    OverlapPolicy::AllowAll,
];

/// A clock that follows the test's from a time of its own.
#[derive(Debug)]
struct ClockAt(TestClock, std::sync::Mutex<OffsetDateTime>);

impl ClockAt {
    fn new(start: OffsetDateTime) -> Self {
        Self(TestClock::new(), std::sync::Mutex::new(start))
    }

    fn set_back(&self, by: Duration) {
        *self.1.lock().unwrap() -= by;
    }
}

impl Clock for ClockAt {
    fn now(&self) -> OffsetDateTime {
        let start = *self.1.lock().unwrap();
        start + (self.0.now() - OffsetDateTime::from_unix_timestamp(1_700_000_000).unwrap())
    }
}

/// What a node's repository does with the next calls of one method.
#[derive(Clone, Copy, Debug)]
enum Call {
    Pass,
    /// Wait until the test lets it go on.
    Hold,
    /// Never arrive, and never answer.
    Vanish,
    Fail(StoreFault),
}

#[derive(Debug, Default)]
struct Hook {
    script: std::sync::Mutex<HashMap<&'static str, VecDeque<Call>>>,
    calls: std::sync::Mutex<HashMap<String, usize>>,
    arrived: Notify,
    go_on: Notify,
    /// Whether the node hears nothing from the store.
    cut_off: tokio::sync::watch::Sender<bool>,
    /// Whose schedules hear of a request after the next commit, before its answer comes.
    asked_after_commit: std::sync::Mutex<Option<Arc<Schedules>>>,
}

impl Hook {
    fn script(&self, method: &'static str, calls: impl IntoIterator<Item = Call>) {
        let calls = calls.into_iter().collect();
        self.script.lock().unwrap().insert(method, calls);
    }

    /// Hold the `nth` call of `method` from now.
    fn hold(&self, method: &'static str, nth: usize) {
        let before = std::iter::repeat_n(Call::Pass, nth - 1);
        self.script(method, before.chain([Call::Hold]));
    }

    fn count(&self, method: &str) -> usize {
        self.calls.lock().unwrap().get(method).copied().unwrap_or(0)
    }

    fn total(&self) -> usize {
        self.calls.lock().unwrap().values().sum()
    }
}

#[async_trait]
impl StoreHook for Hook {
    async fn before(&self, call: &StoreCall) -> StoreDecision {
        *(self.calls.lock().unwrap())
            .entry(call.method.clone())
            .or_default() += 1;
        let mut cut_off = self.cut_off.subscribe();
        let _ = cut_off.wait_for(|cut_off| !cut_off).await;
        let next = (self.script.lock().unwrap())
            .get_mut(call.method.as_str())
            .and_then(VecDeque::pop_front);
        match next.unwrap_or(Call::Pass) {
            Call::Pass => {}
            Call::Hold => {
                self.arrived.notify_one();
                self.go_on.notified().await;
            }
            Call::Vanish => std::future::pending().await,
            Call::Fail(fault) => return StoreDecision::Fault(fault),
        }
        StoreDecision::Apply
    }

    fn after(&self, call: &StoreCall, _: &StoreCompletion) {
        if call.method != "commit_schedule" {
            return;
        }
        let asked = self.asked_after_commit.lock().unwrap().take();
        if let Some(store) = asked {
            for held in store.held.lock().unwrap().values() {
                held.tell(&store);
            }
        }
    }

    fn synchronous(&self, _: &StoreCall, _: &StoreCompletion) {}
}

struct Node {
    schedules: Arc<Schedules>,
    hook: Arc<Hook>,
    tasks: RuntimeShutdownHandle,
    cancel: CancellationToken,
    driver: Option<JoinHandle<()>>,
}

impl Node {
    fn drive(&mut self, cluster: &Cluster) {
        self.drive_with(&cluster.runtime);
    }

    fn drive_with(&mut self, runtime: &Arc<TokeiraRuntime<Repository>>) {
        self.driver = Some(crate::schedule::run_schedule_engine(
            self.schedules.clone(),
            runtime.clone(),
            ScheduleEngineConfig::default(),
            self.cancel.clone(),
        ));
    }

    /// End the node as a deployment does.
    async fn stop(mut self) {
        self.cancel.cancel();
        self.driver.take().expect("a driver").await.expect("driver");
        assert!(self.schedules.held.lock().unwrap().is_empty());
        self.crash().await;
    }

    /// End every task of the node wherever it is.
    async fn crash(self) {
        self.tasks.begin_shutdown();
        self.tasks.join().await;
    }

    fn holds(&self) -> usize {
        self.schedules.held.lock().unwrap().len()
    }
}

struct Cluster {
    repository: Arc<InMemoryStore>,
    runtime: Arc<TokeiraRuntime<Repository>>,
    clock: Arc<ClockAt>,
    key: ScheduleKey,
    /// A node with `background` off. It serves requests and drives nothing.
    front: Arc<Schedules>,
}

impl Cluster {
    async fn new(start: OffsetDateTime, edit: impl FnOnce(&mut ScheduleEntry)) -> Self {
        Self::with_node_clock(start, Duration::ZERO, edit).await
    }

    /// The clocks of the nodes differ from the store's by `ahead`.
    async fn with_node_clock(
        start: OffsetDateTime,
        ahead: Duration,
        edit: impl FnOnce(&mut ScheduleEntry),
    ) -> Self {
        let clock = Arc::new(ClockAt::new(start));
        let repository = Arc::new(InMemoryStore::default().with_clock(clock.clone()));
        let node_clock = Arc::new(ClockAt::new(start + ahead));
        let runs = Repository::over((*repository).clone());
        let runtime = runtime_over(Arc::new(runs), node_clock);
        let tasks = RuntimeShutdownHandle::new();
        let front = Arc::new(Schedules::new(repository.clone(), "front", false, tasks));
        let mut entry = sample_entry("nodes");
        entry.spec.intervals[0].interval = Duration::HOUR;
        edit(&mut entry);
        let key = keys(&entry);
        front.create(entry).await.expect("create");
        Self {
            repository,
            runtime,
            clock,
            key,
            front,
        }
    }

    fn idle_node(&self, name: &str) -> Node {
        let hook = Arc::new(Hook::default());
        let repository = HookedRepository::new(self.repository.clone(), hook.clone());
        // The hook needs the task of each call, which only this owner passes on.
        let tasks = RuntimeShutdownHandle::manual();
        let schedules = Schedules::new(Arc::new(repository), name, true, tasks.clone());
        Node {
            schedules: Arc::new(schedules),
            hook,
            tasks,
            cancel: CancellationToken::new(),
            driver: None,
        }
    }

    fn node(&self, name: &str) -> Node {
        let mut node = self.idle_node(name);
        node.drive(self);
        node
    }

    /// Let the drivers of `nodes` look once a second.
    async fn pass(&self, seconds: u64, nodes: &[&Node]) {
        for _ in 0..seconds {
            advance(StdDuration::from_secs(1)).await;
            for _ in 0..20 {
                tokio::task::yield_now().await;
            }
            for node in nodes {
                node.schedules.settle().await;
            }
        }
    }

    /// How long it takes until the schedule has counted `actions`, up to a minute. This only
    /// sleeps, so a node that hangs can't stop it, and no time passes during a search.
    async fn time_to_count(&self, actions: i64) -> StdDuration {
        let begun = tokio::time::Instant::now();
        while begun.elapsed() < StdDuration::from_secs(60)
            && self.stored().await.record.counts.actions < actions
        {
            tokio::time::sleep(StdDuration::from_millis(100)).await;
        }
        begun.elapsed()
    }

    async fn stored(&self) -> StoredSchedule {
        let name = name_of(self.key.0, &self.key.1);
        let ScheduleLoad::Found(schedule) = self.repository.load_schedule(&name).await.unwrap()
        else {
            panic!("no schedule");
        };
        *schedule
    }

    async fn describe(&self) -> ScheduleEntry {
        let described = self.front.describe(self.key.0, &self.key.1).await;
        described.expect("describe")
    }

    async fn change(
        &self,
        on: &Arc<Schedules>,
        change: ScheduleChange,
        request_id: &str,
    ) -> Result<(), ScheduleError> {
        let (namespace, id) = &self.key;
        on.submit_change(&self.runtime, *namespace, id, change, request_id)
            .await
    }

    async fn trigger(&self, request_id: &str) {
        let accepted = self.change(&self.front, trigger(), request_id).await;
        accepted.expect("trigger");
    }

    async fn runs(&self) -> Vec<WorkflowState> {
        let repo = self.runtime.repo();
        let mut runs = Vec::new();
        for key in repo.list_runs_for_namespace(self.key.0).await.unwrap() {
            let LoadedRun::Existing(state) = repo.load_run(key).await.unwrap() else {
                panic!("listed run")
            };
            runs.push(state);
        }
        runs.sort_by(|a, b| a.workflow_id.0.cmp(&b.workflow_id.0));
        runs
    }

    /// What is left once the schedule has nothing in flight.
    async fn outcome(&self) -> Outcome {
        let stored = self.stored().await;
        assert!(stored.record.starting.is_empty() && stored.record.stopping.is_none());
        assert!(stored.inbox.is_empty(&stored.record.applied));
        let entry = self.describe().await;
        let info = &entry.info;
        let action = |action: &ScheduleActionResult| {
            let run = action.start_workflow_result.as_ref().expect("a run");
            (action.schedule_time, run.workflow_id.0.clone())
        };
        let run = |run: WorkflowState| (run.workflow_id.0, run.status, run.cancel_requested);
        Outcome {
            runs: self.runs().await.into_iter().map(run).collect(),
            actions: info.recent_actions.iter().map(action).collect(),
            counts: [
                info.action_count,
                info.overlap_skipped,
                info.buffer_dropped,
                info.missed_catchup_window,
                info.buffer_size,
            ],
            token: entry.conflict_token.clone(),
        }
    }

    fn fault(&self, faults: impl IntoIterator<Item = RequestFault>) {
        let faults = faults.into_iter().map(Some).collect();
        *self.runtime.repo().request_faults.lock().unwrap() = faults;
    }

    /// When each start, cancel and terminate reached the store.
    fn sent(&self) -> Vec<tokio::time::Instant> {
        let repo = self.runtime.repo();
        let requests = repo.requests.lock().unwrap();
        requests.iter().map(|(_, at)| *at).collect()
    }

    /// Wait until one more has.
    async fn sends(&self) {
        let before = self.sent().len();
        while self.sent().len() == before {
            tokio::task::yield_now().await;
        }
    }

    async fn close_next_run(&self) {
        let queue = TaskQueueName("q".into());
        complete_next_task(&self.runtime, self.key.0, &queue, |_| {
            WorkflowCommand::CompleteWorkflow {
                result: Payloads::default(),
            }
        })
        .await;
    }

    async fn stop(mut self) {
        let runtime = Arc::get_mut(&mut self.runtime).expect("nothing uses the runtime");
        shutdown(runtime).await;
    }
}

fn patch(patch: SchedulePatch) -> ScheduleChange {
    ScheduleChange::Patch(patch)
}

fn trigger() -> ScheduleChange {
    patch(SchedulePatch {
        trigger_immediately: Some(TriggerImmediately {
            overlap_policy: None,
            scheduled_time: None,
        }),
        ..Default::default()
    })
}

fn pause(note: &str) -> ScheduleChange {
    patch(SchedulePatch {
        pause: Some(note.into()),
        ..Default::default()
    })
}

fn update(entry: &ScheduleEntry, notes: &str) -> ScheduleChange {
    let mut replacement = Box::new(entry.clone());
    replacement.state.notes = notes.into();
    ScheduleChange::Update {
        replacement,
        replace_attributes: false,
    }
}

/// Run a test whose calls the hooks can tell apart.
async fn hooked<T>(test: impl Future<Output = T>) -> T {
    in_task(TaskKey::root("test"), test).await
}

/// Run a test on a stack of its own. Without optimization the future of a whole cluster
/// doesn't fit the one that a test's thread has.
fn with_room<F: Future<Output = ()>>(test: impl FnOnce() -> F + Send + 'static) {
    let run = || {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .start_paused(true)
            .build()
            .expect("a runtime")
            .block_on(hooked(test()));
    };
    let thread = std::thread::Builder::new().stack_size(64 << 20).spawn(run);
    if let Err(panic) = thread.expect("a thread").join() {
        std::panic::resume_unwind(panic);
    }
}

/// Where a node stops for good, or what goes wrong on it.
#[derive(Clone, Copy, Debug)]
enum Trouble {
    BeforeClaim,
    /// The claim is made, and nothing is stored of what was decided.
    AfterClaim,
    /// The decision is stored, and what it sends first never arrives.
    AfterDecision,
    /// What it sends first is done, and the answer never arrives.
    AfterSend,
    /// Everything is sent, and the outcomes aren't stored.
    BeforeOutcome,
    /// The outcomes are stored.
    AfterOutcome,
    /// The node lives on, but its `nth` commit fails.
    Commit(usize, StoreFault),
}

const TROUBLES: [Trouble; 10] = [
    Trouble::BeforeClaim,
    Trouble::AfterClaim,
    Trouble::AfterDecision,
    Trouble::AfterSend,
    Trouble::BeforeOutcome,
    Trouble::AfterOutcome,
    Trouble::Commit(1, StoreFault::TimeoutBeforeApply),
    Trouble::Commit(1, StoreFault::AmbiguousAfterApply),
    Trouble::Commit(2, StoreFault::TimeoutBeforeApply),
    Trouble::Commit(2, StoreFault::AmbiguousAfterApply),
];

/// What clients and workflows can see in the end.
#[derive(Debug, PartialEq)]
struct Outcome {
    runs: Vec<(String, ExecutionStatus, bool)>,
    actions: Vec<(OffsetDateTime, String)>,
    /// Actions, skipped, dropped, missed, still waiting.
    counts: [i64; 5],
    token: Vec<u8>,
}

/// One run is open when an action comes that meets it. The nodes after that suffer
/// `troubles`, one after the other, and a last one has none.
async fn outcome(policy: OverlapPolicy, manual: bool, troubles: &[Trouble]) -> Outcome {
    let cluster = Cluster::new(NIGHT, |entry| {
        entry.policies.overlap_policy = policy;
        entry.state.limited_actions = true;
        entry.state.remaining_actions = 20;
    })
    .await;
    let first = cluster.node("first");
    cluster.pass(12, &[&first]).await;
    first.stop().await;
    assert_eq!(cluster.runs().await.len(), 1);
    if manual {
        // Without a time of its own it would get that of the pass that takes it, and so tell
        // a fault by the clock (service/worker/scheduler/workflow.go:468-477 @ v1.32.0).
        let trigger = patch(SchedulePatch {
            trigger_immediately: Some(TriggerImmediately {
                overlap_policy: None,
                scheduled_time: Some(cluster.clock.now()),
            }),
            ..Default::default()
        });
        let accepted = cluster.change(&cluster.front, trigger, "trigger").await;
        accepted.expect("trigger");
    } else {
        advance(StdDuration::from_secs(3_600)).await;
    }

    for (at, trouble) in troubles.iter().enumerate() {
        let mut node = cluster.idle_node(&format!("node-{at}"));
        match *trouble {
            Trouble::BeforeClaim => node.hook.hold("claim_schedule", 1),
            Trouble::AfterClaim => node.hook.hold("commit_schedule", 1),
            Trouble::AfterDecision => cluster.fault([Refuse]),
            Trouble::AfterSend => cluster.fault([LoseReply]),
            Trouble::BeforeOutcome => node.hook.hold("commit_schedule", 2),
            Trouble::AfterOutcome => node.hook.hold("commit_schedule", 3),
            Trouble::Commit(nth, fault) => {
                let before = std::iter::repeat_n(Call::Pass, nth - 1);
                let calls = before.chain([Call::Fail(fault)]);
                node.hook.script("commit_schedule", calls);
            }
        }
        node.drive(&cluster);
        let sends = matches!(trouble, Trouble::AfterDecision | Trouble::AfterSend);
        let nodes = [&node];
        // Some of these a node never reaches, because it has nothing to send. It then ends
        // while it has nothing left to do.
        tokio::select! {
            biased;
            () = node.hook.arrived.notified() => {}
            () = cluster.sends(), if sends => {}
            () = cluster.pass(35, &nodes) => {}
        }
        node.crash().await;
        cluster.fault([]);
    }

    let last = cluster.node("last");
    cluster.pass(35, &[&last]).await;
    if cluster.runs().await[0].is_open() {
        cluster.close_next_run().await;
    }
    cluster.pass(5, &[&last]).await;
    last.stop().await;
    let outcome = cluster.outcome().await;
    cluster.stop().await;
    outcome
}

async fn check_troubles(troubles: Vec<Vec<Trouble>>) {
    for policy in POLICIES {
        for manual in [false, true] {
            let expected = outcome(policy, manual, &[]).await;
            let skipped = policy == OverlapPolicy::Skip;
            assert_eq!(expected.runs.len(), if skipped { 1 } else { 2 });
            assert_eq!(expected.counts[1], i64::from(skipped));
            assert_eq!(expected.counts[4], 0);
            for troubles in &troubles {
                let found = outcome(policy, manual, troubles).await;
                assert_eq!(
                    found, expected,
                    "{policy:?}, manual: {manual}, {troubles:?}"
                );
            }
        }
    }
}

// Feature: v132-lifecycle-fidelity, Property 48
// Wherever a node stops, the next one leaves what one node without a fault would.
#[test]
fn a_node_that_stops_anywhere_changes_no_outcome() {
    let troubles = TROUBLES.iter().map(|trouble| vec![*trouble]);
    with_room(|| check_troubles(troubles.collect()));
}

#[test]
fn two_nodes_that_stop_one_after_the_other_change_no_outcome() {
    let pairs = TROUBLES
        .iter()
        .flat_map(|first| TROUBLES.iter().map(move |second| vec![*first, *second]));
    with_room(|| check_troubles(pairs.collect()));
}

/// How long after `end` has ended the first node the second one claims the schedule.
async fn time_to_follow(end: impl AsyncFnOnce(Node)) -> StdDuration {
    let cluster = Cluster::new(NIGHT, |_| {}).await;
    // Every attempt fails, so the start keeps the first node busy for a minute.
    cluster.fault([Refuse; 20]);
    cluster.trigger("trigger").await;
    let (first, second) = (cluster.node("first"), cluster.node("second"));
    cluster.sends().await;
    // In steps, so that the renewal at ten seconds is made then.
    cluster.pass(12, &[]).await;
    advance(StdDuration::from_millis(500)).await;
    let (first, second) = if first.holds() == 1 {
        (first, second)
    } else {
        (second, first)
    };
    assert_eq!((first.holds(), second.holds()), (1, 0));
    end(first).await;
    cluster.fault([]);
    let ended = tokio::time::Instant::now();
    // It can be done with the schedule before the test looks, so what it held doesn't tell.
    let epoch = cluster.stored().await.head.lease.epoch;
    while cluster.stored().await.head.lease.epoch == epoch {
        advance(StdDuration::from_millis(100)).await;
        for _ in 0..20 {
            tokio::task::yield_now().await;
        }
    }
    let after = ended.elapsed();
    cluster.pass(2, &[&second]).await;
    assert_eq!(cluster.runs().await.len(), 1);
    second.stop().await;
    cluster.stop().await;
    after
}

#[tokio::test(start_paused = true)]
async fn another_node_follows_a_crash_when_the_lease_has_lapsed_and_a_stop_at_once() {
    hooked(async {
        let crash = time_to_follow(async |node| node.crash().await).await;
        // The last renewal was made 2.5 seconds before.
        assert!(crash > StdDuration::from_secs(26), "{crash:?}");
        assert!(crash <= StdDuration::from_secs(31), "{crash:?}");
        let stop = time_to_follow(async |node| node.stop().await).await;
        assert!(stop <= StdDuration::from_millis(1_100), "{stop:?}");
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn an_owner_that_can_not_renew_stops_sending_before_another_begins() {
    for (lost, followed) in [(1, false), (100, true)] {
        hooked(async {
            let cluster = Cluster::new(NIGHT - Duration::minutes(10), |_| {}).await;
            cluster.fault([Refuse; 20]);
            cluster.trigger("trigger").await;
            let mut first = cluster.idle_node("first");
            first
                .hook
                .script("renew_schedule", vec![Call::Vanish; lost]);
            // Nor can it take the lease again, or it would be the one that follows.
            let refused = Call::Fail(StoreFault::TimeoutBeforeApply);
            let claims = [Call::Pass].into_iter().chain([refused; 100]);
            first.hook.script("claim_schedule", claims);
            let (started, release) = first.schedules.hold_next_start();
            first.drive(&cluster);
            started.notified().await;
            let begun = tokio::time::Instant::now();
            let second = cluster.node("second");
            let mut release = Some(release);
            while begun.elapsed() < StdDuration::from_secs(36) {
                // The attempts then come 8, 9, 11, 15, 23 and 39 seconds after the claim.
                if begun.elapsed() >= StdDuration::from_secs(8)
                    && let Some(release) = release.take()
                {
                    release.notify_one();
                }
                advance(StdDuration::from_millis(100)).await;
                for _ in 0..20 {
                    tokio::task::yield_now().await;
                }
                // Never both: the store's lease is the longer one.
                assert!(first.holds() + second.holds() <= 1);
            }
            let sent = cluster.sent();
            let sent: Vec<_> = sent.iter().map(|at| (*at - begun).as_secs()).collect();
            let silent = |range: std::ops::Range<u64>| !sent.iter().any(|at| range.contains(at));
            assert_eq!(silent(20..30), followed, "{sent:?}");
            assert_eq!(silent(30..36), !followed, "{sent:?}");
            assert_eq!(second.holds(), usize::from(followed));
            // A claim that nobody made is no epoch.
            let epoch = cluster.stored().await.head.lease.epoch;
            assert_eq!(epoch, if followed { 2 } else { 1 });
            cluster.fault([]);
            cluster.pass(35, &[&first, &second]).await;
            assert_eq!(cluster.runs().await.len(), 1);
            assert_eq!(cluster.describe().await.info.action_count, 1);
            first.stop().await;
            second.stop().await;
            cluster.stop().await;
        })
        .await;
    }
}

/// The first node loses the store with its start sent and nothing stored of it.
#[tokio::test(start_paused = true)]
async fn an_owner_that_comes_back_too_late_stores_nothing() {
    hooked(async {
        let cluster = Cluster::new(NIGHT, |_| {}).await;
        cluster.trigger("trigger").await;
        let mut first = cluster.idle_node("first");
        first.hook.hold("commit_schedule", 2);
        first.drive(&cluster);
        first.hook.arrived.notified().await;
        first.hook.cut_off.send_replace(true);
        assert_eq!(cluster.runs().await.len(), 1);
        let decided = cluster.stored().await;
        let second = cluster.node("second");
        cluster.pass(32, &[&second]).await;
        assert_eq!(first.holds(), 0);
        assert_eq!(second.hook.count("claim_schedule"), 1);
        let stored = cluster.stored().await;
        assert_eq!(stored.record.counts.actions, 1);
        assert_eq!(stored.head.lease.epoch, 2);
        first.hook.cut_off.send_replace(false);
        cluster.pass(2, &[&first, &second]).await;
        assert_eq!(cluster.stored().await.record, stored.record);
        assert_eq!(cluster.runs().await.len(), 1);
        // Even what it had sent before, and what the network delivers only now.
        let claim = LeaseClaim {
            owner: "first".into(),
            epoch: 1,
        };
        let late = cluster
            .repository
            .commit_schedule(&decided, &claim, ScheduleHandover::Keep);
        assert_eq!(late.await.unwrap(), RecordWrite::Conflict);
        first.stop().await;
        second.stop().await;
        cluster.stop().await;
    })
    .await;
}

/// A cluster whose schedule waits in the middle of a start on another node.
async fn in_a_start() -> (Cluster, Node, Arc<Notify>) {
    let cluster = Cluster::new(NIGHT, |_| {}).await;
    cluster.trigger("trigger").await;
    let mut owner = cluster.idle_node("owner");
    let (started, release) = owner.schedules.hold_next_start();
    owner.drive(&cluster);
    started.notified().await;
    (cluster, owner, release)
}

#[tokio::test(start_paused = true)]
async fn every_node_shows_what_was_accepted_while_the_owner_is_in_a_start() {
    hooked(async {
        let (cluster, owner, release) = in_a_start().await;
        let (namespace, id) = cluster.key.clone();
        let other = cluster.idle_node("other");
        let before = cluster.describe().await;
        let paused = cluster
            .change(&other.schedules, pause("hold"), "pause")
            .await;
        paused.expect("pause");
        let with_pause = cluster.describe().await;
        assert!(with_pause.state.paused);
        assert_eq!(with_pause.state.notes, "hold");
        for on in [&owner, &other] {
            let seen = on.schedules.describe(namespace, &id).await;
            assert_eq!(seen.expect("describe"), with_pause);
            let page = on.schedules.list_page(namespace, 10, &[], None).await;
            assert!(page.expect("list").0[0].paused);
        }

        // The pause has moved the token, so the one from before no longer holds.
        let update_on = async |entry: &ScheduleEntry, notes: &str| {
            let update = update(entry, notes);
            cluster.change(&other.schedules, update, notes).await
        };
        let refused = update_on(&before, "too late").await;
        assert_eq!(refused, Err(ScheduleError::StaleConflictToken));
        assert_eq!(cluster.describe().await, with_pause);
        assert_eq!(update_on(&with_pause, "updated").await, Ok(()));
        let updated = cluster.describe().await;
        assert_eq!(updated.state.notes, "updated");
        assert_ne!(updated.conflict_token, with_pause.conflict_token);
        // The start has no outcome, and a trigger is no part of a description.
        assert_eq!(updated.info.action_count, 0);

        release.notify_one();
        cluster.pass(2, &[&owner]).await;
        assert!(
            cluster
                .stored()
                .await
                .inbox
                .is_empty(&cluster.stored().await.record.applied)
        );
        let applied = cluster.describe().await;
        assert_eq!(applied.state, updated.state);
        assert_eq!(applied.conflict_token, updated.conflict_token);
        assert_eq!(applied.info.action_count, 1);
        owner.stop().await;
        other.crash().await;
        cluster.stop().await;
    })
    .await;
}

/// An update brings a state of its own, and what a client asks for after it still holds.
#[tokio::test(start_paused = true)]
async fn a_pause_or_an_unpause_after_a_waiting_update_holds() {
    for paused in [true, false] {
        hooked(async {
            let (cluster, owner, release) = in_a_start().await;
            let (namespace, id) = cluster.key.clone();
            let other = cluster.idle_node("other");
            let mut replacement = cluster.describe().await;
            replacement.state.paused = !paused;
            start_of_mut(&mut replacement).workflow_type = WorkflowType("new".into());
            let updated = cluster
                .change(&other.schedules, update(&replacement, "updated"), "update")
                .await;
            updated.expect("update");
            assert_eq!(cluster.describe().await.state.paused, !paused);
            let last = patch(SchedulePatch {
                pause: paused.then(|| "last".into()),
                unpause: (!paused).then(|| "last".into()),
                ..Default::default()
            });
            let accepted = cluster.change(&other.schedules, last, "last").await;
            accepted.expect("the pause or the unpause");

            let waiting = cluster.describe().await;
            let moved = token_of(&waiting.conflict_token) - token_of(&replacement.conflict_token);
            assert_eq!(moved, 2);
            let holds = async |on: &Node| {
                let seen = on.schedules.describe(namespace, &id).await;
                let seen = seen.expect("describe");
                assert_eq!(seen.state.paused, paused);
                assert_eq!(seen.state.notes, "last");
                assert_eq!(start_of(&seen).workflow_type.0, "new");
                assert_eq!(seen.conflict_token, waiting.conflict_token);
                let page = on.schedules.list_page(namespace, 10, &[], None).await;
                assert_eq!(page.expect("list").0[0].paused, paused);
            };
            holds(&owner).await;
            holds(&other).await;
            release.notify_one();
            cluster.pass(2, &[&owner]).await;
            let stored = cluster.stored().await;
            assert!(stored.inbox.is_empty(&stored.record.applied));
            holds(&owner).await;
            holds(&other).await;
            // A time comes while the run of the trigger is still open.
            cluster.pass(12, &[&owner]).await;
            let info = cluster.describe().await.info;
            assert_eq!(info.overlap_skipped, i64::from(!paused));
            owner.stop().await;
            other.crash().await;
            cluster.stop().await;
        })
        .await;
    }
}

/// A client that has seen the attributes of the first update leaves them out of the second,
/// which means that they stay.
#[tokio::test(start_paused = true)]
async fn an_update_without_attributes_keeps_those_of_one_that_waits() {
    hooked(async {
        let (cluster, owner, release) = in_a_start().await;
        let mut replacement = cluster.describe().await;
        let attribute = SearchAttrValue::Keyword("a".into());
        let attributes = SearchAttributes([("Team".to_owned(), attribute)].into());
        replacement.search_attributes = attributes.clone();
        let first = ScheduleChange::Update {
            replacement: Box::new(replacement),
            replace_attributes: true,
        };
        let accepted = cluster.change(&cluster.front, first, "first").await;
        accepted.expect("the first update");
        let seen = cluster.describe().await;
        assert_eq!(seen.search_attributes, attributes);
        let mut second = seen.clone();
        // The edge leaves these empty when the request has none.
        second.search_attributes = SearchAttributes::default();
        let accepted = cluster
            .change(&cluster.front, update(&second, "second"), "second")
            .await;
        accepted.expect("the second update");
        let waiting = cluster.describe().await;
        assert_eq!(waiting.state.notes, "second");
        assert_eq!(waiting.search_attributes, attributes);
        release.notify_one();
        cluster.pass(2, &[&owner]).await;
        let applied = cluster.stored().await;
        assert!(applied.inbox.is_empty(&applied.record.applied));
        assert_eq!(applied.record.search_attributes, attributes);
        assert_eq!(applied.listing.search_attributes, attributes);
        owner.stop().await;
        cluster.stop().await;
    })
    .await;
}

/// A connection falls silent during each call that the driver waits for. The renewals go
/// on, so no other node would take the schedule over.
#[tokio::test(start_paused = true)]
async fn a_store_call_without_an_answer_holds_a_schedule_up_for_seconds() {
    type Silent = &'static [(&'static str, &'static [Call])];
    // Five seconds for each call, and one more before a pass begins again. The next look and
    // the second claim follow at once.
    let cases: [(Silent, u64); 6] = [
        (&[("due_schedules", &[Call::Vanish])], 5),
        (&[("claim_schedule", &[Call::Vanish])], 5),
        (&[("claim_schedule", &[Call::Vanish, Call::Vanish])], 10),
        (&[("commit_schedule", &[Call::Vanish])], 6),
        // The start is made and its outcome isn't stored.
        (&[("commit_schedule", &[Call::Pass, Call::Vanish])], 6),
        (
            &[
                ("commit_schedule", &[Call::Vanish]),
                ("load_schedule", &[Call::Vanish]),
            ],
            12,
        ),
    ];
    for (silent, seconds) in cases {
        hooked(async {
            // No time of the schedule's own comes while the test runs.
            let cluster = Cluster::new(NIGHT - Duration::minutes(10), |_| {}).await;
            cluster.trigger("trigger").await;
            let mut node = cluster.idle_node("node");
            for (method, calls) in silent {
                node.hook.script(method, calls.iter().copied());
            }
            node.drive(&cluster);
            let waited = cluster.time_to_count(1).await;
            assert_eq!(waited.as_secs(), seconds, "{silent:?}");
            assert_eq!(cluster.runs().await.len(), 1);
            node.stop().await;
            cluster.stop().await;
        })
        .await;
    }
}

#[tokio::test(start_paused = true)]
async fn a_removal_without_an_answer_is_made_again() {
    hooked(async {
        // Its only time is long past.
        let cluster = Cluster::new(NIGHT, |entry| {
            entry.spec.end_time = Some(NIGHT - Duration::DAY);
        })
        .await;
        advance(SCHEDULE_RETENTION.unsigned_abs() + StdDuration::from_secs(1)).await;
        let mut node = cluster.idle_node("node");
        node.hook.script("delete_schedule", [Call::Vanish]);
        node.drive(&cluster);
        tokio::time::sleep(StdDuration::from_secs(8)).await;
        assert_eq!(node.hook.count("delete_schedule"), 2);
        let (namespace, id) = &cluster.key;
        let gone = cluster.front.describe(*namespace, id).await;
        assert_eq!(gone, Err(ScheduleError::NotFound));
        node.stop().await;
        cluster.stop().await;
    })
    .await;
}

/// The owner looks once a second whether the run is closed, and one look gets no answer.
#[test]
fn a_look_at_a_run_without_an_answer_is_made_again() {
    with_room(|| async {
        let (cluster, owner) = waiting_for_a_run().await;
        let silent = &cluster.runtime.repo().silent_lookups;
        silent.store(1, std::sync::atomic::Ordering::SeqCst);
        tokio::time::sleep(StdDuration::from_millis(1_500)).await;
        assert_eq!(silent.load(std::sync::atomic::Ordering::SeqCst), 0);
        cluster.close_next_run().await;
        let waited = cluster.time_to_count(2).await;
        assert!(waited <= StdDuration::from_secs(6), "{waited:?}");
        owner.stop().await;
        cluster.stop().await;
    });
}

/// The row names the node that asked, so no look of any node finds the schedule for as long
/// as a lease lasts.
#[tokio::test(start_paused = true)]
async fn a_claim_whose_answer_is_lost_is_made_again_at_once() {
    let lost = Call::Fail(StoreFault::AmbiguousAfterApply);
    for method in [
        "claim_schedule",
        "accept_schedule_change",
        "create_schedule",
    ] {
        hooked(async {
            let start = NIGHT - Duration::minutes(10);
            let mut cluster = Cluster::new(start, |_| {}).await;
            // Some time before the driver's first look, or that would find the schedule too.
            let mut node = cluster.idle_node("node");
            node.hook.script(method, [lost]);
            match method {
                "claim_schedule" => {
                    cluster.trigger("trigger").await;
                    node.drive(&cluster);
                }
                "accept_schedule_change" => {
                    let asked = cluster.change(&node.schedules, trigger(), "trigger").await;
                    assert!(matches!(asked, Err(ScheduleError::Unavailable(_))));
                    // The client's next try has nothing left to do.
                    let again = cluster.change(&node.schedules, trigger(), "trigger").await;
                    assert_eq!(again, Ok(()));
                }
                _ => {
                    let mut entry = cluster.describe().await;
                    entry.schedule_id = ScheduleId("created".into());
                    cluster.key = keys(&entry);
                    let ScheduleChange::Patch(trigger) = trigger() else {
                        panic!("a trigger is a patch");
                    };
                    let created = node
                        .schedules
                        .submit_create(&cluster.runtime, entry, Some(trigger), "create")
                        .await;
                    assert!(matches!(created, Err(ScheduleError::Unavailable(_))));
                }
            }
            cluster.pass(1, &[&node]).await;
            assert_eq!(cluster.stored().await.head.lease.epoch, 2, "{method}");
            assert_eq!(cluster.describe().await.info.action_count, 1, "{method}");
            assert_eq!(cluster.runs().await.len(), 1);
            if node.driver.is_none() {
                node.drive(&cluster);
            }
            node.stop().await;
            cluster.stop().await;
        })
        .await;
    }
}

/// Another claim would end the node's own hold, and with it what it is sending.
#[tokio::test(start_paused = true)]
async fn an_owner_that_loses_the_answer_to_a_request_keeps_its_hold() {
    hooked(async {
        let (cluster, owner) = waiting_for_a_run().await;
        let lost = Call::Fail(StoreFault::AmbiguousAfterApply);
        owner.hook.script("accept_schedule_change", [lost]);
        // So that no look tells it of the request.
        let refused = Call::Fail(StoreFault::TimeoutBeforeApply);
        owner.hook.script("due_schedules", [refused; 100]);
        let paused = cluster.change(&owner.schedules, pause("hold"), "pause");
        assert!(matches!(paused.await, Err(ScheduleError::Unavailable(_))));
        cluster.pass(1, &[&owner]).await;
        let stored = cluster.stored().await;
        assert!(stored.inbox.is_empty(&stored.record.applied));
        assert_eq!(stored.head.lease.epoch, 1);
        owner.stop().await;
        cluster.stop().await;
    })
    .await;
}

/// The store fails every request of a node for a while. What each may have left behind is
/// not worth a queue.
#[tokio::test(start_paused = true)]
async fn failing_requests_wait_for_no_claim() {
    hooked(async {
        let cluster = Cluster::new(NIGHT, |_| {}).await;
        let mut entry = cluster.describe().await;
        let node = cluster.idle_node("node");
        let refused = Call::Fail(StoreFault::TimeoutBeforeApply);
        node.hook
            .script("accept_schedule_change", [refused; WORK_AT_ONCE * 2]);
        node.hook
            .script("claim_schedule", [Call::Vanish; WORK_AT_ONCE * 2]);
        for number in 0..WORK_AT_ONCE * 2 {
            entry.schedule_id = ScheduleId(format!("asked-{number}"));
            cluster.front.create(entry.clone()).await.expect("create");
            let (namespace, id) = keys(&entry);
            let schedules = &node.schedules;
            let asked = schedules.submit_change(&cluster.runtime, namespace, &id, trigger(), "");
            assert!(matches!(asked.await, Err(ScheduleError::Unavailable(_))));
        }
        cluster.pass(3, &[]).await;
        assert_eq!(node.hook.count("claim_schedule"), WORK_AT_ONCE);
        assert_eq!(node.schedules.tasks.len(), WORK_AT_ONCE);
        node.crash().await;
        cluster.stop().await;
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn a_request_repeated_on_another_node_is_done_once() {
    hooked(async {
        let cluster = Cluster::new(NIGHT, |_| {}).await;
        let (one, two) = (cluster.node("one"), cluster.node("two"));
        cluster.pass(1, &[&one, &two]).await;
        for on in [&one, &two, &one] {
            let accepted = cluster.change(&on.schedules, trigger(), "same").await;
            assert_eq!(accepted, Ok(()));
            cluster.pass(1, &[&one, &two]).await;
        }
        assert_eq!(cluster.describe().await.info.action_count, 1);

        let mut entry = cluster.describe().await;
        entry.schedule_id = ScheduleId("created".into());
        let create = async |on: &Node, request_id: &str| {
            on.schedules
                .submit_create(&cluster.runtime, entry.clone(), None, request_id)
                .await
        };
        let token = create(&one, "create").await.expect("create");
        assert_eq!(create(&two, "create").await, Ok(token));
        let again = create(&two, "another").await;
        assert_eq!(again, Err(ScheduleError::AlreadyExists));
        cluster.pass(1, &[&one, &two]).await;
        one.stop().await;
        two.stop().await;
        cluster.stop().await;
    })
    .await;
}

/// The decision was made before the update came, so its start is the old one.
#[tokio::test(start_paused = true)]
async fn an_update_that_comes_between_a_decision_and_its_commit_follows_it() {
    hooked(async {
        let cluster = Cluster::new(NIGHT, |_| {}).await;
        cluster.trigger("trigger").await;
        let mut owner = cluster.idle_node("owner");
        owner.hook.hold("commit_schedule", 1);
        owner.drive(&cluster);
        owner.hook.arrived.notified().await;
        let mut replacement = cluster.describe().await;
        start_of_mut(&mut replacement).workflow_type = WorkflowType("new".into());
        let accepted = cluster
            .change(&cluster.front, update(&replacement, "new"), "update")
            .await;
        accepted.expect("update");
        let updated = cluster.describe().await;
        owner.hook.go_on.notify_one();
        cluster.pass(2, &[&owner]).await;
        let runs = cluster.runs().await;
        assert_eq!(runs.len(), 1);
        assert_eq!(runs[0].workflow_type.0, "type");
        let entry = cluster.describe().await;
        assert_eq!(start_of(&entry).workflow_type.0, "new");
        assert_eq!(entry.state.notes, "new");
        assert_eq!(entry.conflict_token, updated.conflict_token);
        assert_eq!(entry.info.action_count, 1);
        owner.stop().await;
        cluster.stop().await;
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn a_schedule_created_again_during_a_start_knows_nothing_of_it() {
    hooked(async {
        let (cluster, owner, release) = in_a_start().await;
        let (namespace, id) = cluster.key.clone();
        let mut again = cluster.describe().await;
        again.info = ScheduleInfo::new(cluster.clock.now());
        let before = cluster.stored().await.head;
        cluster.front.delete(namespace, &id).await.expect("delete");
        cluster.front.create(again).await.expect("create");
        // The new one looks the same to all who don't compare the key.
        let created = cluster.stored().await.head;
        assert_ne!(created.key, before.key);
        release.notify_one();
        cluster.pass(3, &[&owner]).await;
        let info = cluster.describe().await.info;
        assert_eq!(info.action_count, 0);
        assert!(info.recent_actions.is_empty() && info.running_workflows.is_empty());
        cluster.pass(10, &[&owner]).await;
        assert_eq!(cluster.describe().await.info.action_count, 1);
        owner.stop().await;
        cluster.stop().await;
    })
    .await;
}

/// The repository's own tests show that its reads are bounded. This shows how few a node
/// makes.
#[tokio::test(start_paused = true)]
async fn ten_thousand_waiting_schedules_cost_one_read_a_second() {
    hooked(async {
        let cluster = Cluster::new(NIGHT, |_| {}).await;
        let model = cluster.stored().await;
        let far = Some(NIGHT + Duration::days(300));
        for number in 0..10_000 {
            let name = name_of(cluster.key.0, &ScheduleId(format!("waiting-{number}")));
            let new = NewSchedule {
                name: name.clone(),
                key: Uuid::from_u128(number),
                conflict_token: 1,
                record: model.record.clone(),
                inbox: ScheduleInbox::new(""),
                listing: model.listing.clone(),
            };
            let created = cluster.repository.create_schedule(&new, Some("setup"));
            let ScheduleCreate::Created {
                head,
                claim: Some(claim),
            } = created.await.unwrap()
            else {
                panic!("not created");
            };
            let schedule = StoredSchedule {
                name,
                head,
                record: new.record,
                inbox: new.inbox,
                listing: new.listing,
            };
            let release = ScheduleHandover::Release { wake_at: far };
            let released = cluster
                .repository
                .commit_schedule(&schedule, &claim, release)
                .await
                .unwrap();
            assert!(matches!(released, RecordWrite::Applied(_)));
        }
        let node = cluster.node("node");
        cluster.pass(3, &[&node]).await;
        let before = node.hook.total();
        cluster.pass(5, &[&node]).await;
        assert_eq!(node.hook.total() - before, 5);
        // The first due time comes in two seconds, and only its schedule is touched.
        cluster.pass(4, &[&node]).await;
        assert_eq!(cluster.runs().await.len(), 1);
        assert_eq!(node.hook.count("claim_schedule"), 2);
        assert!(node.hook.count("commit_schedule") <= 5);
        assert_eq!(node.hook.count("load_schedule"), 0);
        assert_eq!(node.hook.count("list_schedules"), 0);
        node.stop().await;
        cluster.stop().await;
    })
    .await;
}

/// More schedules are due in one second than one read returns.
#[tokio::test(start_paused = true)]
async fn one_look_takes_all_that_is_due() {
    hooked(async {
        let cluster = Cluster::new(NIGHT, |_| {}).await;
        let mut entry = cluster.describe().await;
        let count = SCHEDULE_DUE_PER_BUCKET * 40;
        for number in 0..count {
            entry.schedule_id = ScheduleId(format!("due-{number}"));
            cluster.front.create(entry.clone()).await.expect("create");
        }
        let mut node = cluster.idle_node("node");
        node.hook.hold("claim_schedule", count + 1);
        let began = tokio::time::Instant::now();
        node.drive(&cluster);
        node.hook.arrived.notified().await;
        // The next look would have come a second later.
        assert!(began.elapsed() < StdDuration::from_secs(1));
        node.hook.go_on.notify_one();
        cluster.pass(2, &[&node]).await;
        assert_eq!(node.hook.count("claim_schedule"), count + 1);
        node.stop().await;
        cluster.stop().await;
    })
    .await;
}

/// What is left of each comes due ten minutes later, like a schedule.
#[tokio::test(start_paused = true)]
async fn many_deleted_schedules_hold_no_other_up() {
    hooked(async {
        let cluster = Cluster::new(NIGHT, |_| {}).await;
        let entry = cluster.describe().await;
        // No single read of the due ones reaches past these.
        let count = SCHEDULE_DUE_PER_BUCKET * 100;
        for number in 0..count {
            let mut deleted = entry.clone();
            deleted.schedule_id = ScheduleId(format!("deleted-{number}"));
            let (namespace, id) = keys(&deleted);
            cluster.front.create(deleted).await.expect("create");
            cluster.front.delete(namespace, &id).await.expect("delete");
        }
        let (namespace, id) = &cluster.key;
        cluster.front.delete(*namespace, id).await.expect("delete");
        // A second more, or all of them would be due at the same moment, in any order.
        advance(DELETED_SCHEDULE_KEPT.unsigned_abs() + StdDuration::from_secs(1)).await;
        let mut behind = entry.clone();
        behind.schedule_id = ScheduleId("behind".into());
        cluster.front.create(behind).await.expect("create");

        let mut node = cluster.idle_node("node");
        node.hook.hold("commit_schedule", 1);
        let began = tokio::time::Instant::now();
        node.drive(&cluster);
        node.hook.arrived.notified().await;
        // So it was the first look that found the one behind them.
        assert!(began.elapsed() < StdDuration::from_secs(1));
        node.hook.go_on.notify_one();
        node.stop().await;
        cluster.stop().await;
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn a_trigger_that_comes_before_the_removal_saves_the_schedule() {
    hooked(async {
        // Its only time is long past.
        let cluster = Cluster::new(NIGHT, |entry| {
            entry.spec.end_time = Some(NIGHT - Duration::DAY);
        })
        .await;
        let first = cluster.node("first");
        cluster.pass(2, &[&first]).await;
        first.stop().await;
        let wake_at = cluster.stored().await.head.wake_at.expect("a removal");
        assert_eq!(wake_at - NIGHT, SCHEDULE_RETENTION);
        advance((wake_at - cluster.clock.now()).unsigned_abs()).await;

        let mut owner = cluster.idle_node("owner");
        owner.hook.hold("delete_schedule", 1);
        owner.drive(&cluster);
        owner.hook.arrived.notified().await;
        cluster.trigger("trigger").await;
        owner.hook.go_on.notify_one();
        cluster.pass(2, &[&owner]).await;
        let entry = cluster.describe().await;
        assert_eq!(entry.info.action_count, 1);
        assert_eq!(cluster.runs().await.len(), 1);

        // Now nothing comes, and it goes after another week.
        advance(SCHEDULE_RETENTION.unsigned_abs()).await;
        cluster.pass(3, &[&owner]).await;
        let gone = cluster.change(&cluster.front, trigger(), "late").await;
        assert_eq!(gone, Err(ScheduleError::NotFound));
        owner.stop().await;
        cluster.stop().await;
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn a_deleted_namespace_leaves_no_schedule_and_no_driver() {
    hooked(async {
        let (cluster, owner, release) = in_a_start().await;
        let mut entry = cluster.describe().await;
        entry.info = ScheduleInfo::new(NIGHT);
        for number in 0..120 {
            entry.schedule_id = ScheduleId(format!("more-{number}"));
            cluster.front.create(entry.clone()).await.expect("create");
        }
        entry.namespace_id = NamespaceId::new();
        cluster.front.create(entry.clone()).await.expect("create");
        let (kept, deleted) = (entry.namespace_id, cluster.key.0);
        cluster.pass(1, &[]).await;
        let other = cluster.idle_node("other");
        // A process that stops begins none of it, and whoever goes on finds all of them.
        let stopping = CancellationToken::new();
        stopping.cancel();
        let none = other.schedules.delete_namespace(deleted, &stopping).await;
        assert_eq!(none.expect("nothing to do"), 0);
        assert_eq!(cluster.front.count(deleted, None).await, Ok(121));
        let stopping = CancellationToken::new();
        let done = other.schedules.delete_namespace(deleted, &stopping).await;
        done.expect("delete the namespace");
        assert_eq!(cluster.front.count(deleted, None).await, Ok(0));
        assert_eq!(cluster.front.count(kept, None).await, Ok(1));
        // The owner finds out with its next write.
        release.notify_one();
        cluster.pass(2, &[&owner]).await;
        assert_eq!(owner.holds(), 0);
        assert_eq!(cluster.front.count(deleted, None).await, Ok(0));
        owner.stop().await;
        other.crash().await;
        cluster.stop().await;
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn a_node_without_background_work_accepts_everything_and_drives_nothing() {
    hooked(async {
        // No time of the schedule's own comes while the test runs.
        let cluster = Cluster::new(NIGHT - Duration::minutes(10), |_| {}).await;
        cluster.trigger("trigger").await;
        advance(StdDuration::from_secs(60)).await;
        for _ in 0..20 {
            tokio::task::yield_now().await;
        }
        let stored = cluster.stored().await;
        assert_eq!(stored.head.lease.epoch, 0);
        assert!(!stored.inbox.is_empty(&stored.record.applied));
        assert!(cluster.runs().await.is_empty());
        let paused = cluster.change(&cluster.front, pause("hold"), "pause").await;
        paused.expect("pause");
        assert!(cluster.describe().await.state.paused);
        let node = cluster.node("node");
        cluster.pass(1, &[&node]).await;
        // A pause doesn't hold a trigger back.
        assert_eq!(cluster.describe().await.info.action_count, 1);
        node.stop().await;
        cluster.stop().await;
    })
    .await;
}

/// Quarter hours in London, with a restart before and after each of them. The store and
/// the calendar decide which run, never how long a node has been up.
#[tokio::test(start_paused = true)]
async fn london_quarters_run_once_each_through_restarts_on_the_nights_the_clocks_change() {
    let quarters = |from: OffsetDateTime, count: i32| {
        (0..count).map(move |n| from + Duration::minutes(15) * n)
    };
    // At 01:00 UTC on 25 October the clocks go back from two to one. The hour before had
    // each of the local times that come again. On 28 March they skip an hour, and what was
    // set for it runs an hour later on the clock, together with the times shown then.
    let autumn = quarters(datetime!(2026-10-24 23:45 UTC), 5)
        .chain(quarters(datetime!(2026-10-25 02:00 UTC), 3));
    let spring = quarters(datetime!(2027-03-27 23:45 UTC), 12);
    for expected in [autumn.collect::<Vec<_>>(), spring.collect()] {
        hooked(async {
            let begin = expected[0] - Duration::minutes(5);
            let cluster = Cluster::new(begin, |entry| {
                let range = |start, end, step| vec![Range { start, end, step }];
                entry.spec = ScheduleSpec {
                    structured_calendars: vec![StructuredCalendarSpec {
                        second: range(0, 0, 1),
                        minute: range(0, 59, 15),
                        hour: range(0, 23, 1),
                        day_of_month: range(1, 31, 1),
                        month: range(1, 12, 1),
                        day_of_week: range(0, 6, 1),
                        year: Vec::new(),
                        comment: String::new(),
                    }],
                    timezone_name: "Europe/London".into(),
                    ..Default::default()
                };
                entry.policies.overlap_policy = OverlapPolicy::AllowAll;
            })
            .await;
            // Every quarter of the night, also those at which nothing may run.
            for quarter in quarters(expected[0], 12) {
                advance((quarter - Duration::seconds(3) - cluster.clock.now()).unsigned_abs())
                    .await;
                for name in ["before", "during", "after"] {
                    let node = cluster.node(name);
                    cluster.pass(2, &[&node]).await;
                    node.stop().await;
                }
            }
            let last = *expected.last().unwrap();
            let runs = cluster.runs().await;
            let runs = runs.into_iter().map(|run| run.workflow_id);
            let expected = expected.iter().filter(|time| **time <= last);
            let ids = expected.map(|time| schedule_workflow_id(&WorkflowId("wf".into()), *time));
            assert_eq!(runs.collect::<Vec<_>>(), ids.collect::<Vec<_>>());
            cluster.stop().await;
        })
        .await;
    }
}

/// Only the store's clock says when a time has come.
#[tokio::test(start_paused = true)]
async fn a_node_whose_clock_is_wrong_starts_everything_on_time() {
    for ahead in [Duration::seconds(-30), Duration::seconds(30)] {
        hooked(async {
            let cluster = Cluster::with_node_clock(NIGHT, ahead, |entry| {
                entry.spec.intervals[0].interval = Duration::seconds(20);
                entry.policies.overlap_policy = OverlapPolicy::AllowAll;
                entry.policies.catchup_window = Duration::seconds(10);
            })
            .await;
            let begun = tokio::time::Instant::now();
            let node = cluster.node("node");
            cluster.pass(75, &[&node]).await;
            let sent = cluster.sent();
            let sent: Vec<_> = sent.iter().map(|at| (*at - begun).as_secs()).collect();
            assert_eq!(sent, [10, 30, 50, 70]);
            let entry = cluster.describe().await;
            assert_eq!(entry.info.action_count, 4);
            assert_eq!(entry.info.missed_catchup_window, 0);
            node.stop().await;
            cluster.stop().await;
        })
        .await;
    }
}

/// Even an update, which starts afresh, begins where the schedule was.
#[tokio::test(start_paused = true)]
async fn a_store_clock_that_is_set_back_repeats_no_time() {
    hooked(async {
        let cluster = Cluster::new(NIGHT, |entry| {
            entry.spec.intervals[0].interval = Duration::seconds(10);
            entry.policies.overlap_policy = OverlapPolicy::AllowAll;
        })
        .await;
        let node = cluster.node("node");
        cluster.pass(31, &[&node]).await;
        let before = cluster.stored().await.record;
        assert_eq!(before.counts.actions, 3);
        cluster.clock.set_back(Duration::seconds(25));
        let entry = cluster.describe().await;
        let accepted = cluster.change(&cluster.front, update(&entry, "back"), "update");
        accepted.await.expect("update");
        cluster.pass(2, &[&node]).await;
        let after = cluster.stored().await.record;
        assert_eq!(cluster.describe().await.state.notes, "back");
        let walked = after.search.expect("a search").last_tick;
        assert!(walked.is_some_and(|walked| walked >= before.last_processed));
        // On to three seconds after the next time.
        cluster.pass(35, &[&node]).await;
        let entry = cluster.describe().await;
        assert_eq!(cluster.runs().await.len(), 4);
        let times = entry.info.recent_actions.iter();
        let times: Vec<_> = times.map(|action| action.schedule_time).collect();
        let expected = (1..=4).map(|number| NIGHT + Duration::seconds(10 * number));
        assert_eq!(times, expected.collect::<Vec<_>>());
        node.stop().await;
        cluster.stop().await;
    })
    .await;
}

/// The pause moves the token in the store, and the action moves it in the decision.
#[tokio::test(start_paused = true)]
async fn a_pause_beside_a_decision_leaves_both_steps_in_the_token() {
    hooked(async {
        let cluster = Cluster::new(NIGHT, |entry| {
            entry.state.limited_actions = true;
            entry.state.remaining_actions = 20;
        })
        .await;
        let before = cluster.stored().await.head.conflict_token;
        let mut owner = cluster.idle_node("owner");
        // The first one gives the schedule up until its time comes.
        owner.hook.hold("commit_schedule", 2);
        owner.drive(&cluster);
        owner.hook.arrived.notified().await;
        let paused = cluster.change(&cluster.front, pause("hold"), "pause").await;
        paused.expect("pause");
        owner.hook.go_on.notify_one();
        cluster.pass(2, &[&owner]).await;
        let entry = cluster.describe().await;
        assert_eq!(entry.info.action_count, 1);
        assert_eq!(entry.state.remaining_actions, 19);
        assert!(entry.state.paused);
        let after = cluster.stored().await.head.conflict_token;
        assert_eq!(after, before + 2);
        owner.stop().await;
        cluster.stop().await;
    })
    .await;
}

fn trigger_at(time: OffsetDateTime) -> ScheduleChange {
    patch(SchedulePatch {
        trigger_immediately: Some(TriggerImmediately {
            overlap_policy: None,
            scheduled_time: Some(time),
        }),
        ..Default::default()
    })
}

/// The first of them is part of the decision, and the store still has it when the second
/// one comes.
#[tokio::test(start_paused = true)]
async fn a_trigger_that_comes_during_a_commit_repeats_none_before_it() {
    hooked(async {
        let cluster = Cluster::new(NIGHT, |entry| {
            entry.policies.overlap_policy = OverlapPolicy::BufferAll;
        })
        .await;
        let ask = async |second: i64| {
            let trigger = trigger_at(NIGHT + Duration::seconds(second));
            let id = second.to_string();
            let accepted = cluster.change(&cluster.front, trigger, &id).await;
            accepted.expect("trigger");
        };
        ask(1).await;
        let mut owner = cluster.idle_node("owner");
        owner.hook.hold("commit_schedule", 1);
        owner.drive(&cluster);
        owner.hook.arrived.notified().await;
        ask(2).await;
        owner.hook.go_on.notify_one();
        cluster.pass(2, &[&owner]).await;
        let info = cluster.describe().await.info;
        assert_eq!((info.action_count, info.buffer_size), (1, 1));
        owner.stop().await;
        cluster.stop().await;
    })
    .await;
}

/// A node that waits for a run, so that a start can follow it. It keeps the lease.
async fn waiting_for_a_run() -> (Cluster, Node) {
    let cluster = Cluster::new(NIGHT, |entry| {
        entry.policies.overlap_policy = OverlapPolicy::BufferOne;
        entry.spec.end_time = Some(NIGHT);
    })
    .await;
    for second in [1, 2] {
        let trigger = trigger_at(NIGHT + Duration::seconds(second));
        let id = second.to_string();
        let accepted = cluster.change(&cluster.front, trigger, &id).await;
        accepted.expect("trigger");
    }
    let owner = cluster.node("owner");
    cluster.pass(2, &[&owner]).await;
    let info = cluster.describe().await.info;
    assert_eq!((info.action_count, info.buffer_size), (1, 1));
    assert_eq!(owner.holds(), 1);
    (cluster, owner)
}

/// Each way finds the request without the other.
#[tokio::test(start_paused = true)]
async fn an_owner_hears_of_a_request_by_its_look_and_by_its_renewal() {
    // A renewal follows ten seconds after the one before.
    for (broken, within) in [(None, 1), (Some("due_schedules"), 11)] {
        hooked(async {
            let (cluster, owner) = waiting_for_a_run().await;
            if let Some(broken) = broken {
                let fault = Call::Fail(StoreFault::TimeoutBeforeApply);
                owner.hook.script(broken, [fault; 100]);
            }
            let paused = cluster.change(&cluster.front, pause("hold"), "pause").await;
            paused.expect("pause");
            let waits = async || {
                let stored = cluster.stored().await;
                !stored.inbox.is_empty(&stored.record.applied)
            };
            assert!(waits().await);
            cluster.pass(within, &[&owner]).await;
            assert!(!waits().await, "{broken:?}");
            owner.stop().await;
            cluster.stop().await;
        })
        .await;
    }
}

/// Between the write and its answer, a request that isn't in it can already be known. The
/// search that follows the commit may be long, and the request doesn't wait for it.
#[tokio::test(start_paused = true)]
async fn an_owner_that_is_asked_during_its_commit_looks_again_at_once() {
    hooked(async {
        let cluster = Cluster::new(NIGHT, |_| {}).await;
        cluster.trigger("trigger").await;
        let gate = Arc::new(SearchGate::closed());
        let mut owner = cluster.idle_node("owner");
        let schedules = Arc::get_mut(&mut owner.schedules).expect("a node at rest");
        schedules.search_gate = gate.clone();
        *owner.hook.asked_after_commit.lock().unwrap() = Some(owner.schedules.clone());
        owner.drive(&cluster);
        let arrived = gate.clone();
        tokio::task::spawn_blocking(move || arrived.wait_for_arrivals(1))
            .await
            .expect("wait for the search");
        for _ in 0..20 {
            tokio::task::yield_now().await;
        }
        assert_eq!(owner.hook.count("load_schedule"), 1);
        gate.open();
        owner.stop().await;
        cluster.stop().await;
    })
    .await;
}

/// The owner dies with the first ten of a range decided. Nothing else is due for an hour.
#[tokio::test(start_paused = true)]
async fn a_new_owner_goes_on_with_a_range_that_was_being_sent() {
    hooked(async {
        let cluster = Cluster::new(NIGHT, |_| {}).await;
        let first = cluster.node("first");
        cluster.pass(12, &[&first]).await;
        first.stop().await;
        assert_eq!(cluster.runs().await.len(), 1);
        let range = patch(SchedulePatch {
            backfill_request: vec![BackfillRequest {
                start_time: NIGHT - Duration::hours(30),
                end_time: NIGHT,
                overlap_policy: Some(OverlapPolicy::AllowAll),
            }],
            ..Default::default()
        });
        let accepted = cluster.change(&cluster.front, range, "range").await;
        accepted.expect("range");
        let mut second = cluster.idle_node("second");
        second.hook.hold("commit_schedule", 2);
        second.drive(&cluster);
        second.hook.arrived.notified().await;
        second.crash().await;
        let third = cluster.node("third");
        cluster.pass(40, &[&third]).await;
        assert_eq!(cluster.runs().await.len(), 31);
        assert_eq!(cluster.describe().await.info.action_count, 31);
        third.stop().await;
        cluster.stop().await;
    })
    .await;
}

/// The time has had its run already, by a trigger that asked for the same second.
#[test]
fn a_refused_start_leaves_its_place_to_the_one_behind_it() {
    with_room(|| async {
        let cluster = Cluster::new(NIGHT, |entry| {
            entry.policies.overlap_policy = OverlapPolicy::BufferAll;
        })
        .await;
        let time = NIGHT + Duration::seconds(10);
        let accepted = cluster.change(&cluster.front, trigger_at(time), "early");
        accepted.await.expect("trigger");
        let first = cluster.node("first");
        cluster.pass(2, &[&first]).await;
        cluster.close_next_run().await;
        first.stop().await;
        advance(StdDuration::from_secs(10)).await;
        cluster.trigger("behind").await;
        let second = cluster.node("second");
        cluster.pass(2, &[&second]).await;
        let info = cluster.describe().await.info;
        assert_eq!((info.action_count, info.buffer_size), (2, 0));
        assert_eq!(cluster.runs().await.len(), 2);
        second.stop().await;
        cluster.stop().await;
    });
}

/// A node takes over as many starts as it works schedules at once, and each of them fails
/// and is tried again for a minute.
#[tokio::test(start_paused = true)]
async fn starts_taken_over_keep_no_other_schedule_from_being_worked() {
    hooked(async {
        let cluster = Cluster::new(NIGHT, |entry| entry.state.paused = true).await;
        cluster.fault([Refuse; 1_000]);
        let mut entry = cluster.describe().await;
        for number in 0..WORK_AT_ONCE {
            entry.schedule_id = ScheduleId(format!("waits-{number}"));
            cluster.front.create(entry.clone()).await.expect("create");
            let (namespace, id) = keys(&entry);
            let front = &cluster.front;
            let asked = front.submit_change(&cluster.runtime, namespace, &id, trigger(), "ask");
            asked.await.expect("trigger");
        }
        let first = cluster.node("first");
        // These starts don't come to rest, so nothing here waits for that.
        cluster.pass(2, &[]).await;
        assert_eq!(first.holds(), WORK_AT_ONCE);
        first.crash().await;
        let second = cluster.node("second");
        cluster.pass(33, &[]).await;
        assert_eq!(second.holds(), WORK_AT_ONCE);
        let paused = cluster.change(&cluster.front, pause("again"), "pause");
        paused.await.expect("pause");
        cluster.pass(2, &[]).await;
        let stored = cluster.stored().await;
        assert!(stored.inbox.is_empty(&stored.record.applied));
        second.stop().await;
        cluster.stop().await;
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn a_node_claims_no_more_schedules_than_it_works_at_once() {
    hooked(async {
        let cluster = Cluster::new(NIGHT, |_| {}).await;
        let mut entry = cluster.describe().await;
        for number in 0..WORK_AT_ONCE * 3 {
            entry.schedule_id = ScheduleId(format!("due-{number}"));
            cluster.front.create(entry.clone()).await.expect("create");
        }
        let mut node = cluster.idle_node("node");
        let claims = [Call::Vanish; WORK_AT_ONCE * 4];
        node.hook.script("claim_schedule", claims);
        node.drive(&cluster);
        cluster.pass(3, &[]).await;
        assert_eq!(node.hook.count("claim_schedule"), WORK_AT_ONCE);
        node.crash().await;
        cluster.stop().await;
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn a_namespace_with_many_starts_delays_no_other() {
    let node = ScheduleStore::new();
    let (busy, other) = (NamespaceId::new(), NamespaceId::new());
    let began = tokio::time::Instant::now();
    for _ in 0..60 {
        node.acquire_start_permit(busy).await;
    }
    let waited = began.elapsed();
    assert!(waited > StdDuration::from_secs(1));
    node.acquire_start_permit(other).await;
    assert_eq!(began.elapsed(), waited);
}

/// A node that gave the schedule up instead couldn't tell the store so, and nobody would go
/// on before the lease lapses.
#[tokio::test(start_paused = true)]
async fn an_owner_goes_on_as_soon_as_the_store_answers_again() {
    hooked(async {
        let (cluster, owner) = waiting_for_a_run().await;
        let fault = Call::Fail(StoreFault::TimeoutBeforeApply);
        for method in ["load_schedule", "release_schedule"] {
            owner.hook.script(method, [fault; 3]);
        }
        let paused = cluster.change(&cluster.front, pause("hold"), "pause").await;
        paused.expect("pause");
        cluster.pass(5, &[]).await;
        let stored = cluster.stored().await;
        assert!(stored.inbox.is_empty(&stored.record.applied));
        assert!(owner.hook.count("load_schedule") > 3);
        owner.stop().await;
        cluster.stop().await;
    })
    .await;
}

/// A manual start may take a closed run's workflow ID, so the new owner has to find the run
/// before it sends anything.
#[test]
fn a_new_owner_finds_the_run_of_a_start_although_it_has_closed() {
    with_room(|| async {
        // It has no times of its own.
        let cluster = Cluster::new(NIGHT, |entry| entry.spec.end_time = Some(NIGHT)).await;
        cluster.trigger("trigger").await;
        let mut first = cluster.idle_node("first");
        first.hook.hold("commit_schedule", 2);
        first.drive(&cluster);
        first.hook.arrived.notified().await;
        first.crash().await;
        cluster.close_next_run().await;
        let sent = cluster.sent().len();
        let second = cluster.node("second");
        cluster.pass(35, &[&second]).await;
        assert_eq!(cluster.sent().len(), sent);
        assert_eq!(cluster.runs().await.len(), 1);
        assert_eq!(cluster.describe().await.info.action_count, 1);
        second.stop().await;
        cluster.stop().await;
    });
}

/// A record that a newer release wrote, or a damaged one.
#[tokio::test(start_paused = true)]
async fn a_schedule_that_a_node_can_not_read_is_left_alone_for_a_minute() {
    hooked(async {
        let cluster = Cluster::new(NIGHT, |_| {}).await;
        let mut other = cluster.describe().await;
        other.schedule_id = ScheduleId("fine".into());
        cluster.front.create(other).await.expect("create");
        let name = name_of(cluster.key.0, &cluster.key.1);
        cluster.repository.damage_schedule(&name).await;
        let node = cluster.node("node");
        cluster.pass(50, &[&node]).await;
        // The one that can be read is claimed at the start and at its time.
        assert_eq!(node.hook.count("claim_schedule"), 3);
        assert_eq!(cluster.runs().await.len(), 1);
        cluster.pass(15, &[&node]).await;
        assert_eq!(node.hook.count("claim_schedule"), 4);
        // It can still be deleted.
        let (namespace, id) = &cluster.key;
        cluster.front.delete(*namespace, id).await.expect("delete");
        node.stop().await;
        cluster.stop().await;
    })
    .await;
}
