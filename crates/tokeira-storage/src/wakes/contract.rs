//! What a write tells, compared with what the loops' own looks find before and after it.
//!
//! Both stores have to pass. The looks are the store's public reads, so the comparison knows
//! nothing of how a write finds out what to tell.

use std::{
    collections::{BTreeMap, BTreeSet},
    num::NonZeroU32,
    pin::pin,
    sync::Arc,
    task::{Context, Poll, Waker},
};

use anyhow::Result;
use async_trait::async_trait;
use proptest::prelude::*;
use time::{Duration, OffsetDateTime};
use tokeira_kernel::{
    BasicKernel, ChildWorkflowState, Command, Kernel, LoadedRun, OperationKind, ParentClosePolicy,
    PendingExternalCancel, PendingExternalSignal, PendingWorkflowTask, TerminateRequest,
    Transition, WorkflowState,
};
use tokeira_types::{
    BuildId, DeploymentId, NamespaceId, RequestContext, RunId, RunKey, ShardId, StickyAffinity,
    TaskQueueName, WorkerIdentity, WorkflowId, WorkflowType,
};
use uuid::Uuid;

use super::{DiscoveryRange, OutgoingStream, StoreWakes};
use crate::{
    ActivityDiscoveryRange, CommitResult, DeleteRunRequest, DeleteRunResult, LeaseOutcome,
    LeaseRepository, PairCommitResult, ProjectionLog, PublicationResult, RunPreparation, ScanBound,
    WorkflowDiscoveryRange, WorkflowDispatchRouting, WriteFence,
    activity_dispatch_tests::{pending_activity, scheduled_activity_events},
    atomic_successors_test_support::{pair, start},
    bulk_write_tests,
    memory::{
        projection_accumulator_tests::{applied, following},
        successor_tests::start_request,
    },
    record_lease::LeaseClaim,
    schedule::{
        ScheduleHandover, ScheduleLoad, ScheduleName, ScheduleRepository,
        tests::contract::new as new_schedule,
    },
};

/// A store, and what a test does to it behind its back.
#[async_trait]
pub(crate) trait Backend: bulk_write_tests::Backend {
    fn log(&self) -> &dyn ProjectionLog;
    fn leases(&self) -> &dyn LeaseRepository;
    fn schedules(&self) -> &dyn ScheduleRepository;
    fn wakes(&self) -> Arc<StoreWakes>;
    /// How many partitions the visibility records have.
    fn partitions(&self) -> u32;
    /// The schedules of a namespace, those included that are deleted.
    async fn schedule_times(&self, namespace_id: NamespaceId) -> Result<Vec<ScheduleTimes>>;
    /// Take away the tasks and operations of a run, which its repairs then put back.
    async fn lose_derived_rows(&self, run: RunKey) -> Result<()>;
}

/// A schedule's ID and version, when it is due, and since when its holder is asked to look.
pub(crate) type ScheduleTimes = (String, i64, Option<OffsetDateTime>, Option<OffsetDateTime>);

/// A part of a loop's work, in words that a failed test shows.
pub(crate) type Part = String;

const SCHEDULES: &str = "schedules";

fn images(partition: u32) -> Part {
    format!("images/{partition}")
}

fn sticky(home: ShardId) -> Part {
    format!("sticky/{}", home.0)
}

fn outgoing(home: ShardId, stream: OutgoingStream) -> Part {
    format!("outgoing/{}/{stream:?}", home.0)
}

fn tasks(range: &DiscoveryRange) -> Part {
    match range {
        DiscoveryRange::Workflow(range) => format!("workflow/{range:?}"),
        DiscoveryRange::Activity(range) => format!("activity/{range:?}"),
    }
}

/// What kind of part it is, without saying which one.
fn kind(part: &str) -> &str {
    match part.strip_prefix("outgoing/") {
        Some(stream) => stream.split_once('/').expect("a shard and a stream").1,
        None => part.split('/').next().expect("a part has a name"),
    }
}

/// The background loops, as far as the store can tell: each part is waited for.
pub(crate) struct Ears {
    wakes: Arc<StoreWakes>,
    partitions: u32,
    homes: u32,
}

impl Ears {
    pub(crate) fn new(wakes: Arc<StoreWakes>, partitions: u32, homes: u32) -> Self {
        let ears = Self {
            wakes,
            partitions,
            homes,
        };
        // Nothing is noted for a loop that hasn't waited yet.
        ears.told();
        ears
    }

    /// What was told since the last call, and from when each part has something to find.
    pub(crate) fn told(&self) -> BTreeMap<Part, OffsetDateTime> {
        let mut told = BTreeMap::new();
        let at_once = OffsetDateTime::UNIX_EPOCH;
        for partition in 0..self.partitions {
            if now(self.wakes.image(partition)).is_some() {
                told.insert(images(partition), at_once);
            }
        }
        for home in (0..self.homes).map(ShardId) {
            if let Some(scheduled_at) = now(self.wakes.sticky(home)) {
                told.insert(sticky(home), scheduled_at);
            }
        }
        if now(self.wakes.schedule()).is_some() {
            told.insert(SCHEDULES.into(), at_once);
        }
        for (home, stream) in now(self.wakes.outgoing()).into_iter().flatten() {
            told.insert(outgoing(home, stream), at_once);
        }
        for (range, from) in now(self.wakes.queues()).into_iter().flatten() {
            told.insert(tasks(&range), from);
        }
        told
    }

    /// The kinds of the parts that were told since the last call.
    pub(crate) fn kinds(&self) -> BTreeSet<String> {
        self.told().keys().map(|part| kind(part).into()).collect()
    }
}

/// What `wait` returns if it doesn't have to wait.
pub(crate) fn now<F: Future>(wait: F) -> Option<F::Output> {
    // Without a budget of its own, a long test would be told to yield instead.
    let wait = pin!(tokio::task::unconstrained(wait));
    match wait.poll(&mut Context::from_waker(Waker::noop())) {
        Poll::Ready(value) => Some(value),
        Poll::Pending => None,
    }
}

/// A row as the loop that works on it finds it.
#[derive(Clone, Debug, PartialEq)]
struct Row {
    part: Part,
    key: String,
    /// The first moment at which a look returns it. A look at a shard's sticky tasks returns
    /// all of them, and there it is when the task was scheduled.
    from: OffsetDateTime,
    content: String,
    /// The run of a waiting workflow task. A commit or a repair of that run writes the row
    /// again, and the property lets it name its queue then, whether or not it changed.
    rewritten_with: Option<RunKey>,
}

impl Row {
    fn new(part: Part, key: impl std::fmt::Debug, content: impl std::fmt::Debug) -> Self {
        Self {
            part,
            key: format!("{key:?}"),
            from: OffsetDateTime::UNIX_EPOCH,
            content: format!("{content:?}"),
            rewritten_with: None,
        }
    }
}

const PAGE: usize = 100;
/// The queues of the start fixture and of the activities of a reset.
const QUEUES: [&str; 2] = ["queue", "activity-contract"];

/// When an activity can be due: long ago, or in either of two later hours.
fn due_time(choice: u8) -> OffsetDateTime {
    let seconds = [1_700_000_000, 4_000_000_000, 4_000_003_600];
    OffsetDateTime::UNIX_EPOCH + Duration::seconds(seconds[usize::from(choice)])
}

fn routing(exact: bool) -> WorkflowDispatchRouting {
    if exact {
        WorkflowDispatchRouting::Exact {
            deployment: DeploymentId("deployment".into()),
            build_id: Some(BuildId("build".into())),
        }
    } else {
        WorkflowDispatchRouting::Live
    }
}

/// How a run's workflow task waits.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Task {
    Normal,
    Sticky,
}

/// What a commit leaves of a run for the loops.
#[derive(Clone, Debug, Default)]
pub(crate) struct Shape {
    task: Option<Task>,
    /// The second queue in place of the first.
    other_queue: bool,
    /// For one version of the workers only.
    exact: bool,
    /// By number: whether it is on the second queue, and when it is due.
    activities: BTreeMap<u8, (bool, u8)>,
    signals: u8,
    cancels: u8,
    children: u8,
}

fn shape() -> impl Strategy<Value = Shape> {
    let task = prop_oneof![
        1 => Just(None),
        2 => Just(Some(Task::Normal)),
        1 => Just(Some(Task::Sticky)),
    ];
    let activity = (any::<bool>(), 0u8..3);
    let activities = prop::collection::btree_map(0u8..4, activity, 0..4);
    let counts = (0u8..3, 0u8..3, 0u8..3);
    (task, any::<bool>(), any::<bool>(), activities, counts).prop_map(
        |(task, other_queue, exact, activities, (signals, cancels, children))| Shape {
            task,
            other_queue,
            exact,
            activities,
            signals,
            cancels,
            children,
        },
    )
}

impl Shape {
    fn give(&self, state: &mut WorkflowState, task: &PendingWorkflowTask) {
        let queue = |other: bool| TaskQueueName(QUEUES[usize::from(other)].into());
        state.task_queue = queue(self.other_queue);
        (state.deployment, state.build_id) = match routing(self.exact) {
            WorkflowDispatchRouting::Exact {
                deployment,
                build_id,
            } => (Some(deployment), build_id),
            WorkflowDispatchRouting::Live => (None, None),
        };
        let affinity = StickyAffinity {
            worker_identity: WorkerIdentity("worker".into()),
            sticky_queue: TaskQueueName("sticky".into()),
            schedule_to_start_timeout: Duration::seconds(5),
        };
        state.sticky = (self.task == Some(Task::Sticky)).then_some(affinity);
        state.pending_workflow_task = self.task.map(|kind| PendingWorkflowTask {
            schedule_to_start_deadline: (kind == Task::Sticky)
                .then(|| task.scheduled_at + Duration::seconds(5)),
            ..task.clone()
        });
        state.activities = self
            .activities
            .iter()
            .map(|(number, (other, due))| {
                let mut activity = pending_activity(&number.to_string(), i64::from(*number) + 3);
                activity.task_queue = queue(*other);
                activity.current_attempt_scheduled_at = Some(due_time(*due));
                (activity.activity_id.clone(), activity)
            })
            .collect();
        let namespace_id = state.namespace_id;
        let target = |event: i64| WorkflowId(format!("target-{event}"));
        let events = |first: i64, count: u8| first..first + i64::from(count);
        state.pending_external_signals = events(100, self.signals)
            .map(|event| {
                let signal = PendingExternalSignal {
                    initiated_event_id: event,
                    target_namespace_id: namespace_id,
                    target_namespace: None,
                    target_workflow_id: target(event),
                    target_run_id: None,
                    signal_name: "signal".into(),
                };
                (event, signal)
            })
            .collect();
        state.pending_external_cancels = events(200, self.cancels)
            .map(|event| {
                let cancel = PendingExternalCancel {
                    initiated_event_id: event,
                    target_namespace_id: namespace_id,
                    target_namespace: None,
                    target_workflow_id: target(event),
                    target_run_id: None,
                };
                (event, cancel)
            })
            .collect();
        state.children = events(300, self.children)
            .map(|event| {
                let child = ChildWorkflowState {
                    child_workflow_id: target(event),
                    namespace_id,
                    namespace: None,
                    workflow_type: WorkflowType("child".into()),
                    header: None,
                    child_run_id: None,
                    initiated_event_id: event,
                    started_event_id: None,
                    parent_close_policy: ParentClosePolicy::Terminate,
                };
                (event, child)
            })
            .collect();
    }
}

/// One write, most of them of the run at one of the test's places. A step that the store
/// isn't ready for does nothing.
#[derive(Clone, Debug)]
pub(crate) enum Step {
    /// The run is changed. If there is none that is open, a new one starts.
    Commit(usize, Shape),
    /// The same, but another commit has come first.
    Overtaken(usize, Shape),
    /// The three repairs, after the run has lost what they repair or not.
    Repair(usize, bool),
    Terminate(usize),
    /// The run goes on as another one, in one commit.
    Continue(usize),
    /// The same, but written in parts and published at the end.
    Publish(usize),
    /// The run ends, and the start of the next one is left for later.
    Postpone(usize),
    Delete(usize),
    /// Take a shard and renew its lease.
    Renew,
    Schedule(ScheduleStep),
}

/// One write of the test's one schedule.
#[derive(Clone, Copy, Debug)]
pub(crate) enum ScheduleStep {
    Create,
    /// Take a request in.
    Accept,
    Claim,
    Renew,
    /// Commit and keep the lease.
    Keep,
    /// Commit and give the lease up, to come due once more or never.
    GiveUp(bool),
    Release,
    Delete,
}

pub(crate) fn step() -> impl Strategy<Value = Step> {
    let run = || 0..RUNS;
    let schedule = prop::sample::select(vec![
        ScheduleStep::Create,
        ScheduleStep::Accept,
        ScheduleStep::Claim,
        ScheduleStep::Renew,
        ScheduleStep::Keep,
        ScheduleStep::GiveUp(true),
        ScheduleStep::GiveUp(false),
        ScheduleStep::Release,
        ScheduleStep::Delete,
    ]);
    prop_oneof![
        8 => (run(), shape()).prop_map(|(run, shape)| Step::Commit(run, shape)),
        1 => (run(), shape()).prop_map(|(run, shape)| Step::Overtaken(run, shape)),
        1 => (run(), any::<bool>()).prop_map(|(run, lost)| Step::Repair(run, lost)),
        1 => run().prop_map(Step::Terminate),
        1 => run().prop_map(Step::Continue),
        1 => run().prop_map(Step::Publish),
        1 => run().prop_map(Step::Postpone),
        1 => run().prop_map(Step::Delete),
        1 => Just(Step::Renew),
        4 => schedule.prop_map(Step::Schedule),
    ]
}

/// How many runs a test has at a time.
const RUNS: usize = 3;
const OWNER: &str = "node";
const UNFENCED: WriteFence = WriteFence::Unfenced;

/// A store with a namespace of the test's own, and all that its loops found last.
pub(crate) struct World<'a, B> {
    backend: &'a B,
    ears: Ears,
    namespace_id: NamespaceId,
    /// Each run waits with this one.
    task: PendingWorkflowTask,
    runs: [Option<WorkflowState>; RUNS],
    started: usize,
    claim: Option<LeaseClaim>,
    rows: Vec<Row>,
}

impl<'a, B: Backend> World<'a, B> {
    pub(crate) async fn new(backend: &'a B) -> Result<Self> {
        let task = start().next_state.pending_workflow_task;
        let mut world = Self {
            backend,
            ears: Ears::new(backend.wakes(), backend.partitions(), backend.shard_count()),
            namespace_id: NamespaceId::new(),
            task: task.expect("the fixture has a workflow task"),
            runs: Default::default(),
            started: 0,
            claim: None,
            rows: Vec::new(),
        };
        world.rows = world.look().await?;
        Ok(world)
    }

    /// Look at everything as the loops do, and also at what is due only later.
    async fn look(&self) -> Result<Vec<Row>> {
        let (backend, runs) = (self.backend, self.backend.repo());
        let mut rows = Vec::new();
        for partition in 0..backend.partitions() {
            let page = backend.log().read_page(partition, 1, None, 1_000);
            for image in page.await?.images {
                rows.push(Row::new(images(partition), image.key(), ()));
            }
        }
        for home in (0..backend.shard_count()).map(ShardId) {
            for operation in [
                OperationKind::ChildStart,
                OperationKind::ChildRelease,
                OperationKind::ExternalSignal,
                OperationKind::ExternalCancel,
                OperationKind::NexusStart,
                OperationKind::NexusCancel,
            ] {
                let page =
                    runs.read_operation_page(home, operation, ScanBound::Capture, None, PAGE);
                let part = outgoing(home, OutgoingStream::Operation(operation));
                for row in page.await?.rows {
                    rows.push(Row::new(part.clone(), row.incarnation.key, &row));
                }
            }
            let page = runs.read_intent_page(home, ScanBound::Capture, None, PAGE);
            for row in page.await?.rows {
                let part = outgoing(home, OutgoingStream::Intent);
                rows.push(Row::new(part, row.key, row));
            }
            let page = runs.read_published_preparations(home, ScanBound::Capture, None, PAGE);
            for row in page.await?.rows {
                let part = outgoing(home, OutgoingStream::Publication);
                rows.push(Row::new(part, row.id, &row));
            }
            let limit = NonZeroU32::new(crate::STICKY_WORKFLOW_PAGE_LIMIT).expect("not zero");
            let page = runs.list_sticky_workflow_dispatch(home, None, limit);
            for row in page.await?.candidates {
                let run = row.incarnation.run_key;
                rows.push(Row {
                    from: row.scheduled_at,
                    rewritten_with: Some(run),
                    ..Row::new(sticky(home), run, &row)
                });
            }
        }
        let limit = NonZeroU32::new(64).expect("not zero");
        for name in QUEUES {
            for exact in [false, true] {
                let range = WorkflowDiscoveryRange {
                    namespace_id: self.namespace_id,
                    queue_name: TaskQueueName(name.into()),
                    routing: routing(exact),
                };
                let page = runs
                    .list_workflow_dispatch_page(&range, None, limit)
                    .await?;
                let part = tasks(&DiscoveryRange::Workflow(range.clone()));
                for row in page.candidates.iter().filter(|row| range.matches(row)) {
                    let run = row.incarnation.run_key;
                    rows.push(Row {
                        rewritten_with: Some(run),
                        ..Row::new(part.clone(), run, row)
                    });
                }
            }
            let range = ActivityDiscoveryRange {
                namespace_id: self.namespace_id,
                queue_name: TaskQueueName(name.into()),
            };
            let page = runs.list_activity_dispatch_page(&range, due_time(2), None, limit);
            let part = tasks(&DiscoveryRange::Activity(range.clone()));
            for candidate in page.await?.candidates {
                let row = candidate.row?;
                if range.matches(&row) {
                    rows.push(Row {
                        from: row.dispatch_at,
                        ..Row::new(part.clone(), row.key, &row)
                    });
                }
            }
        }
        for schedule in backend.schedule_times(self.namespace_id).await? {
            let (name, _, due, asked) = &schedule;
            rows.push(Row {
                // One that is never due counts as one that is due at the end of all time.
                from: due.unwrap_or(due_time(2)),
                ..Row::new(SCHEDULES.into(), name, &schedule)
            });
            if asked.is_some() {
                rows.push(Row::new(SCHEDULES.into(), (name, "asked"), &schedule));
            }
        }
        Ok(rows)
    }

    /// Make a write, and check that it tells of all that the loops can find after it and not
    /// before it, and of nothing else. `runs` are those that it writes. The kinds of the parts
    /// come with the answer.
    async fn check<T>(
        &mut self,
        case: &str,
        runs: &[RunKey],
        write: impl Future<Output = Result<T>>,
    ) -> Result<(T, BTreeSet<String>)> {
        let answer = Box::pin(write).await?;
        let told = self.ears.told();
        let after = self.look().await?;
        for row in &after {
            let place = |row: &Row| (row.part.clone(), row.key.clone(), row.from);
            let found_before = self.rows.iter().any(|seen| place(seen) == place(row));
            let told_in_time = told
                .get(&row.part)
                .is_some_and(|from| *from <= row.from + Duration::seconds(1));
            assert!(
                found_before || told_in_time,
                "{case}: a loop can find {row:#?} and was told {told:#?}"
            );
        }
        for (part, from) in &told {
            let written = after.iter().filter(|row| {
                let rewritten = row.rewritten_with.is_some_and(|run| runs.contains(&run));
                row.part == *part && (rewritten || !self.rows.contains(row))
            });
            let first = written.map(|row| row.from).min();
            assert!(first.is_some(), "{case}: nothing was written into {part}");
            // The others are told without a time.
            if ["workflow", "activity", "sticky"].contains(&kind(part)) {
                assert_eq!(first, Some(*from), "{case}: {part}");
            }
        }
        self.rows = after;
        Ok((answer, told.keys().map(|part| kind(part).into()).collect()))
    }

    /// The next commit of the run at `place`, or the first one of a new run.
    fn commit(&mut self, place: usize, shape: &Shape) -> Transition {
        let mut transition = match &self.runs[place] {
            Some(state) if state.is_open() => following(state),
            _ => self.start(),
        };
        shape.give(&mut transition.next_state, &self.task);
        transition
    }

    /// The first commit of a new workflow.
    fn start(&mut self) -> Transition {
        self.started += 1;
        let mut transition = start();
        let state = &mut transition.next_state;
        state.namespace_id = self.namespace_id;
        state.workflow_id = WorkflowId(format!("workflow-{}", self.started));
        state.run_key = RunKey::derive(state.namespace_id, &state.workflow_id, state.run_id);
        transition
    }

    /// Take the run at `place` away, if it is open. The step puts back what becomes of it.
    fn take_open(&mut self, place: usize) -> Option<WorkflowState> {
        self.runs[place].take_if(|state| state.is_open())
    }

    fn home(&self, state: &WorkflowState) -> ShardId {
        tokeira_types::execution_home_bundle(
            state.namespace_id.0.as_bytes(),
            state.workflow_id.0.as_bytes(),
            self.backend.shard_count(),
        )
    }

    /// Make one step and check it. The answer has the kinds of the parts that it told of, or
    /// is none if the store wasn't ready for it.
    pub(crate) async fn step(&mut self, step: &Step) -> Result<Option<BTreeSet<String>>> {
        let case = format!("{step:?}");
        let repo = self.backend.repo();
        let kinds = match step {
            Step::Commit(place, shape) => {
                let transition = self.commit(*place, shape);
                let run = transition.next_state.run_key;
                let write = repo.commit_transition(run, transition, UNFENCED);
                let (result, kinds) = self.check(&case, &[run], write).await?;
                self.runs[*place] = Some(applied(result));
                kinds
            }
            Step::Overtaken(place, shape) => {
                let mut transition = self.commit(*place, shape);
                transition.expected_seq = transition.expected_seq.next();
                transition.next_state.transition_seq = transition.expected_seq.next();
                let run = transition.next_state.run_key;
                let write = repo.commit_transition(run, transition, UNFENCED);
                let (result, kinds) = self.check(&case, &[], write).await?;
                assert!(matches!(result, CommitResult::Conflict { .. }), "{case}");
                kinds
            }
            Step::Repair(place, lost) => {
                let Some(state) = self.runs[*place].clone() else {
                    return Ok(None);
                };
                let (home, run) = (self.home(&state), state.run_key);
                if *lost {
                    self.backend.lose_derived_rows(run).await?;
                    self.rows = self.look().await?;
                }
                let write = async {
                    let repaired = repo.reconcile_workflow_dispatch_run(home, run, UNFENCED);
                    repaired.await?;
                    let page = repo.reconcile_activity_dispatch_page(home, run, None, UNFENCED);
                    page.await?;
                    repo.reconcile_outbound_run(home, run, UNFENCED).await
                };
                self.check(&case, &[run], write).await?.1
            }
            Step::Terminate(place) => {
                let Some(state) = self.take_open(*place) else {
                    return Ok(None);
                };
                let write = repo.commit_transition(state.run_key, close(&state), UNFENCED);
                let (result, kinds) = self.check(&case, &[state.run_key], write).await?;
                self.runs[*place] = Some(applied(result));
                kinds
            }
            Step::Continue(place) => {
                let Some(state) = self.take_open(*place) else {
                    return Ok(None);
                };
                let (closing, next) = continued(&state);
                let runs = [state.run_key, next.next_state.run_key];
                let write = repo.commit_transition_pair(runs[0], closing, runs[1], next, UNFENCED);
                let (result, kinds) = self.check(&case, &runs, write).await?;
                let PairCommitResult::Applied {
                    successor_state, ..
                } = result
                else {
                    panic!("{case}: {result:?}");
                };
                self.runs[*place] = Some(successor_state);
                kinds
            }
            Step::Publish(place) => {
                let Some(state) = self.take_open(*place) else {
                    return Ok(None);
                };
                let (closing, next) = continued(&state);
                let runs = [state.run_key, next.next_state.run_key];
                let preparation = RunPreparation {
                    request_key: format!("{:?}", state.run_key),
                    expected_current: Some(state.run_key),
                    participants: vec![closing],
                    new_run: Box::new(next),
                    successor_intent: None,
                };
                let write = async {
                    let token = repo.prepare_run_publication(Box::new(preparation), UNFENCED);
                    let token = token.await?;
                    let result = repo.publish_prepared_run(token.clone(), UNFENCED).await?;
                    assert!(
                        matches!(result, PublicationResult::Applied { .. }),
                        "{case}"
                    );
                    anyhow::Ok(token)
                };
                let (token, kinds) = self.check(&case, &runs, write).await?;
                // The end of it takes a row away and makes no work.
                let write = repo.complete_run_preparation(token, UNFENCED);
                self.check("the end of a publication", &[], write).await?;
                let LoadedRun::Existing(state) = repo.load_run(runs[1]).await? else {
                    panic!("{case}: the next run is not there");
                };
                self.runs[*place] = Some(state);
                kinds
            }
            Step::Postpone(place) => {
                let Some(state) = self.take_open(*place) else {
                    return Ok(None);
                };
                let (closing, next) = continued(&state);
                let run = state.run_key;
                let start = Box::new(start_request(&next.next_state, &state, 10));
                let write = repo.commit_successor_fallback(run, closing, start, UNFENCED);
                let (result, kinds) = self.check(&case, &[run], write).await?;
                // The next run has the workflow's name already, so nothing else is done to it.
                applied(result);
                kinds
            }
            Step::Delete(place) => {
                let Some(state) = self.runs[*place].take_if(|state| !state.is_open()) else {
                    return Ok(None);
                };
                let request = DeleteRunRequest {
                    expected_seq: state.transition_seq,
                    deleted_at: state.started_at,
                };
                let home = self.home(&state);
                let write = repo.delete_run_for_bundle(state.run_key, home, request, UNFENCED);
                let (result, kinds) = self.check(&case, &[], write).await?;
                assert!(matches!(result, DeleteRunResult::Deleted { .. }), "{case}");
                kinds
            }
            Step::Renew => {
                let leases = self.backend.leases();
                let (home, node) = (ShardId(0), || OWNER.to_owned());
                let write = async {
                    let taken = leases.try_acquire_bundle(home, node(), node()).await?;
                    let LeaseOutcome::Acquired { epoch } = taken else {
                        panic!("nobody else has the shard: {taken:?}");
                    };
                    let renewed = leases.renew_bundle(home, node(), epoch, node(), None);
                    renewed.await
                };
                let (renewed, kinds) = self.check(&case, &[], write).await?;
                assert!(matches!(renewed, LeaseOutcome::Renewed { .. }), "{case}");
                kinds
            }
            Step::Schedule(step) => return self.schedule_step(&case, *step).await,
        };
        Ok(Some(kinds))
    }

    async fn schedule_step(
        &mut self,
        case: &str,
        step: ScheduleStep,
    ) -> Result<Option<BTreeSet<String>>> {
        let schedules = self.backend.schedules();
        let name = ScheduleName {
            namespace_id: self.namespace_id,
            schedule_id: "schedule".into(),
        };
        let loaded = schedules.load_schedule(&name).await?;
        let stored = match loaded {
            ScheduleLoad::Found(schedule) => Some(schedule),
            _ => None,
        };
        let kinds = match (step, stored, self.claim.clone()) {
            (ScheduleStep::Create, _, _) => {
                let new = new_schedule(&name, &Uuid::new_v4().to_string(), 10, 10);
                let write = schedules.create_schedule(&new, None);
                self.check(case, &[], write).await?.1
            }
            (ScheduleStep::Accept, Some(stored), _) => {
                let write = schedules.accept_schedule_change(&stored, None);
                let (accepted, kinds) = self.check(case, &[], write).await?;
                assert!(accepted.applied().is_some(), "{case}");
                kinds
            }
            (ScheduleStep::Claim, Some(_), _) => {
                let write = schedules.claim_schedule(&name, OWNER);
                let (claimed, kinds) = self.check(case, &[], write).await?;
                if let Some(schedule) = claimed.applied() {
                    self.claim = Some(LeaseClaim {
                        owner: OWNER.into(),
                        epoch: schedule.head.lease.epoch,
                    });
                }
                kinds
            }
            (ScheduleStep::Renew, Some(stored), Some(claim)) => {
                let renewed = schedules.renew_schedule(&name, stored.head.key, &claim);
                assert!(renewed.await?.applied().is_some(), "{case}");
                // It puts off the time when the lease lapses, which is no work for a loop. So
                // it tells nothing, although it writes when the schedule is due.
                let kinds = self.ears.kinds();
                assert!(kinds.is_empty(), "{case}: {kinds:?}");
                self.rows = self.look().await?;
                kinds
            }
            (ScheduleStep::Keep | ScheduleStep::GiveUp(_), Some(stored), Some(claim)) => {
                let handover = match step {
                    ScheduleStep::GiveUp(again) => ScheduleHandover::Release {
                        wake_at: again.then(|| due_time(1)),
                    },
                    _ => ScheduleHandover::Keep,
                };
                if handover != ScheduleHandover::Keep {
                    self.claim = None;
                }
                let write = schedules.commit_schedule(&stored, &claim, handover);
                let (committed, kinds) = self.check(case, &[], write).await?;
                assert!(committed.applied().is_some(), "{case}");
                kinds
            }
            (ScheduleStep::Release, Some(stored), Some(claim)) => {
                self.claim = None;
                let write = schedules.release_schedule(&name, stored.head.key, &claim);
                let (released, kinds) = self.check(case, &[], write).await?;
                assert!(released.applied().is_some(), "{case}");
                kinds
            }
            (ScheduleStep::Delete, Some(_), _) => {
                self.claim = None;
                let write = schedules.delete_schedule(&name, None);
                let (deleted, kinds) = self.check(case, &[], write).await?;
                assert!(deleted.applied().is_some(), "{case}");
                kinds
            }
            _ => return Ok(None),
        };
        Ok(Some(kinds))
    }
}

/// The end of `state` and the start of the run that goes on from it.
fn continued(state: &WorkflowState) -> (Transition, Transition) {
    let (closing, mut next) = pair(state, 0, Default::default(), Default::default(), None);
    let state = &mut next.next_state;
    state.run_key = RunKey::derive(state.namespace_id, &state.workflow_id, state.run_id);
    (closing, next)
}

fn close(state: &WorkflowState) -> Transition {
    let request = TerminateRequest {
        first_execution_run_id: None,
        reason: "the test ends it".into(),
        details: None,
        identity: "test".into(),
        links: Vec::new(),
        request: RequestContext::unattributed(state.started_at),
        now: state.started_at,
    };
    BasicKernel
        .apply(
            LoadedRun::Existing(state.clone()),
            Command::Terminate(request),
        )
        .expect("an open run can be terminated")
}

/// Each place that writes a row for a loop, one after the other, with the kinds of parts that
/// it has to tell of. Those that write none come too.
pub(crate) async fn each_write(backend: &impl Backend) -> Result<()> {
    let full = Shape {
        task: Some(Task::Normal),
        activities: BTreeMap::from([(0, (false, 0)), (1, (true, 1))]),
        signals: 1,
        cancels: 1,
        children: 1,
        ..Shape::default()
    };
    let with_task = |task| Shape {
        task,
        ..full.clone()
    };
    let alone = |task| Shape {
        task: Some(task),
        ..Shape::default()
    };
    const DERIVED: [&str; 5] = [
        "workflow",
        "activity",
        "Operation(ChildStart)",
        "Operation(ExternalSignal)",
        "Operation(ExternalCancel)",
    ];
    let everything = [&["images"][..], &DERIVED].concat();
    let steps: Vec<(Step, &[&str])> = vec![
        (Step::Commit(0, full.clone()), &everything),
        // The worker has started the task, and nothing else changes.
        (Step::Commit(0, with_task(None)), &["images"]),
        (Step::Commit(0, full.clone()), &["images", "workflow"]),
        (Step::Overtaken(0, full.clone()), &[]),
        (Step::Repair(0, false), &["workflow"]),
        (Step::Repair(0, true), &DERIVED),
        (
            Step::Commit(1, alone(Task::Sticky)),
            &["images", "sticky"][..],
        ),
        (Step::Continue(1), &["images", "workflow"]),
        (Step::Publish(1), &["images", "workflow", "Publication"]),
        (Step::Postpone(1), &["images", "Intent"]),
        (Step::Terminate(0), &["images", "Intent"]),
        (Step::Delete(0), &["images"]),
        (Step::Renew, &[]),
        (Step::Schedule(ScheduleStep::Create), &[SCHEDULES]),
        // It is there already.
        (Step::Schedule(ScheduleStep::Create), &[]),
        (Step::Schedule(ScheduleStep::Accept), &[SCHEDULES]),
        (Step::Schedule(ScheduleStep::Claim), &[SCHEDULES]),
        (Step::Schedule(ScheduleStep::Renew), &[]),
        // The node that holds it is asked to look.
        (Step::Schedule(ScheduleStep::Accept), &[SCHEDULES]),
        (Step::Schedule(ScheduleStep::Keep), &[SCHEDULES]),
        (Step::Schedule(ScheduleStep::GiveUp(true)), &[SCHEDULES]),
        (Step::Schedule(ScheduleStep::Claim), &[SCHEDULES]),
        (Step::Schedule(ScheduleStep::Release), &[SCHEDULES]),
        (Step::Schedule(ScheduleStep::Delete), &[SCHEDULES]),
    ];
    let mut world = World::new(backend).await?;
    for (step, expected) in &steps {
        let told = Box::pin(world.step(step)).await?;
        let expected = expected.iter().map(|kind| (*kind).to_owned()).collect();
        assert_eq!(told, Some(expected), "{step:?}");
    }

    // A reset, whose new run is written in parts and has an activity that waits. Its history
    // has to be a whole one.
    let base = world.start();
    let history = vec![scheduled_activity_events(1)];
    let base = bulk_write_tests::commit_base_from(backend, base, history);
    let (base, fork) = Box::pin(base).await;
    world.ears.told();
    world.rows = world.look().await?;
    let next = RunId::new();
    let run = RunKey::derive(base.namespace_id, &base.workflow_id, next);
    let (repo, current) = (backend.repo(), Some(base.run_key));
    let write = repo.materialize_reset_successor(base.run_key, fork, next, current, UNFENCED);
    let ((), told) = world.check("a reset", &[run], write).await?;
    assert_eq!(told, BTreeSet::from(["activity".to_owned()]));
    Ok(())
}
