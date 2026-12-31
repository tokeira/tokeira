//! Errands for the loops that rest, with long breaks between them.
//!
//! A loop looks ever more seldom while a shard gives it nothing to do. An [`Errand`] makes
//! work for one of the three loops that rest in every process: a timer for the timer
//! scanner, a child for the outbound driver, or a task in a sticky queue for the sticky
//! sweep. Each has workflows and a task queue of its own, so that errands can overlap.
//!
//! [`draw`] makes up a list from a seed, and [`run`] carries it out on the worker host.
//! [`waits`] then reads from the histories how long each piece of work had to wait, by the
//! times that the nodes stamped. When a loop found it is in the record of the
//! [`looks`](crate::looks). How long is too long is for the scenario to say.
//!
//! The answer to the commit that makes the work can be lost. The node then hands nothing on,
//! because it doesn't know whether there is anything, and only the loop finds the work. A
//! sticky task reaches its worker without the sweep otherwise, so its answer is always lost.
//! The answer can also be held back while the work is in the store already ([`draw_held`]).
//! The loop has to find it meanwhile.

use std::{
    collections::BTreeSet,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use anyhow::{Context as _, bail, ensure};
use tokeira_kernel::OperationKind;
use tokeira_proto::{
    common::WorkflowExecution,
    enums::{CommandType, EventType, TaskQueueKind},
    public::temporal::api::command::v1::{
        Command, StartTimerCommandAttributes, command::Attributes,
    },
    taskqueue::{StickyExecutionAttributes, TaskQueue},
    workflowservice::{
        PollWorkflowTaskQueueRequest, PollWorkflowTaskQueueResponse,
        RespondWorkflowTaskCompletedRequest, SignalWorkflowExecutionRequest,
    },
};
use tokeira_storage::{CallFault, InMemoryStore, LeaseCall, LookedFor, PlannedFault};
use tokeira_types::{
    DEFAULT_NAMESPACE_ID, ShardId, WorkflowId, bundle_for_partition, execution_home_bundle,
    workflow_queue_partition,
};
use tokio::task::JoinSet;
use tonic::{Code, Response};

use super::{
    QueuePlacement, Worker, complete_workflow, describe_placement, pick_queue, proto_duration,
    settled_placement, start_child, task_queue,
};
use crate::{
    IDENTITY, NAMESPACE, Trace,
    faults::{Action, Aftermath, Draw, Fault},
    topology::{NODE, NODES, PARTITIONS},
};

/// The names of the errands of a run. The first step that contains one is recorded just
/// before the commit that makes the errand's work, so that a fault can be planned for it.
const NAMES: [&str; 7] = [
    "errand A", "errand B", "errand C", "errand D", "errand E", "errand F", "errand G",
];
/// Longer than any run, so that a task stays in its sticky queue until somebody takes it.
pub const FOR_EVER: Duration = Duration::from_secs(24 * 60 * 60);
/// The shortest that a loop that never rests can always meet: it offers a task up to two
/// seconds after it was scheduled, and on two nodes the messages come on top.
const SHORT_WINDOW: Duration = Duration::from_secs(3);
/// How old a sticky task has to be before the sweep offers it.
const LEFT_ALONE: Duration = Duration::from_secs(1);

/// What an errand needs a loop for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    /// A timer that runs for whole seconds.
    Timer(Duration),
    /// A child workflow and its result.
    Child,
    /// The same, but the commit that counts is the one that ends the child. The parent's lane
    /// is free then, so its history shows when the driver found the result. A start shows
    /// less: the driver first commits the child's run id to the parent, and that waits until
    /// the commit before it is answered, however early the driver found the row.
    ChildResult,
    /// A signal for a workflow whose worker waits on a sticky queue. The task moves to the
    /// normal queue if nobody has taken it after this time.
    StickyTask(Duration),
}

/// One workflow that needs one of the loops.
#[derive(Clone, Copy, Debug)]
pub struct Errand {
    /// What the trace calls it.
    pub name: &'static str,
    /// What it needs a loop for.
    pub kind: Kind,
    /// When it begins, after the worker has found the nodes ready.
    pub at: Duration,
    /// What goes wrong with the commit that makes its work, or rather with its answer.
    pub fault: Option<CallFault>,
}

impl Errand {
    /// A list with one errand for each of `kinds`. All of them begin at `at`.
    pub fn at_once(at: Duration, kinds: &[Kind]) -> Vec<Self> {
        NAMES
            .into_iter()
            .zip(kinds)
            .map(|(name, &kind)| Self {
                name,
                kind,
                at,
                fault: matches!(kind, Kind::StickyTask(_)).then_some(CallFault::LostAnswer),
            })
            .collect()
    }

    /// Its fault, for a run whose nodes are `hosts`.
    pub fn planned(&self, hosts: &'static [&'static str]) -> Option<Fault> {
        let commits = match self.kind {
            Kind::ChildResult => self.child(),
            _ => self.workflow(),
        };
        self.fault.map(|fault| {
            Fault::when_seen(
                self.name,
                Action::FailCall {
                    hosts,
                    fault: PlannedFault::next(LeaseCall::Commit, fault)
                        .for_workflow(WorkflowId(commits)),
                    then: Aftermath::Nothing,
                },
            )
        })
    }

    /// How long after the commit is sent its work is in the store.
    fn visible_after(&self) -> Duration {
        match self.fault {
            Some(CallFault::HeldBack { applied, .. }) => applied,
            _ => Duration::ZERO,
        }
    }

    /// The id of its workflow.
    fn workflow(&self) -> String {
        // Not the name, which has to wait for the step that a fault is planned for.
        self.name.to_lowercase().replace(' ', "-")
    }

    fn child(&self) -> String {
        format!("{}-child", self.workflow())
    }

    fn sticky_queue(&self) -> String {
        format!("{}-sticky", self.workflow())
    }
}

/// Seven errands. The first four are of any kind, some close together and some after breaks of
/// up to a minute. The last three are one of each kind, each after a break that is long
/// enough for every loop to rest, and with its answer lost. So every seed asks each loop to
/// find work that nobody hands to it.
pub fn draw(seed: u64) -> Vec<Errand> {
    draw_with(seed, |draw, any| {
        if any && draw.coin() {
            draw.seconds(0, 3)
        } else {
            draw.seconds(35, 65)
        }
    })
}

/// As [`draw`], but with a break before each errand that is long enough for all nodes to end
/// and for the shards to find other owners.
pub fn draw_apart(seed: u64) -> Vec<Errand> {
    draw_with(seed, |draw, _| draw.seconds(45, 70))
}

/// How many errands at the beginning of a drawn list are of any kind.
const ANY: usize = 4;

/// `break_before` draws the break before an errand, and is told whether it is of any kind.
fn draw_with(seed: u64, break_before: impl Fn(&mut Draw, bool) -> Duration) -> Vec<Errand> {
    let mut draw = Draw::new(seed);
    let first_of_each = draw.below(3);
    let mut at = Duration::ZERO;
    let mut errands = Vec::new();
    for (place, name) in (0..).zip(NAMES) {
        let any = errands.len() < ANY;
        at += break_before(&mut draw, any);
        let kind = if any {
            draw.below(3)
        } else {
            (first_of_each + place) % 3
        };
        let kind = match kind {
            0 => Kind::Timer(Duration::from_secs(u64::from(draw.within(1, 15)))),
            1 => Kind::Child,
            _ => Kind::StickyTask(FOR_EVER),
        };
        let lost = !any || matches!(kind, Kind::StickyTask(_)) || draw.coin();
        errands.push(Errand {
            name,
            kind,
            at,
            fault: lost.then_some(CallFault::LostAnswer),
        });
    }
    errands
}

/// One errand for each loop, each after a break that is long enough for every loop to rest. The
/// work is in the store up to 300 milliseconds after its commit was sent. The answer comes two
/// to three and a half seconds after that, or the connection breaks then. So a loop that hears
/// of its work only with the answer is always too late. The timer runs for half a second only,
/// and the sticky queue keeps its task for three.
pub fn draw_held(seed: u64) -> Vec<Errand> {
    let mut draw = Draw::new(seed);
    let first = draw.below(3);
    let mut at = Duration::ZERO;
    let mut errands = Vec::new();
    for (place, name) in (0..3).zip(NAMES) {
        at += draw.seconds(35, 65);
        let applied = draw.up_to(Duration::from_millis(300));
        let answered = applied + Duration::from_secs(2) + draw.up_to(Duration::from_millis(1_500));
        errands.push(Errand {
            name,
            kind: match (first + place) % 3 {
                0 => Kind::Timer(Duration::from_millis(500)),
                1 => Kind::ChildResult,
                _ => Kind::StickyTask(SHORT_WINDOW),
            },
            at,
            fault: Some(CallFault::HeldBack {
                applied,
                answered,
                lost: draw.coin(),
            }),
        });
    }
    errands
}

/// What the trace says when the work of each of the last three errands of a drawn list is
/// committed and the answer to that commit is lost.
const COMMITTED: [&str; 3] = [
    "'s commit of workflow errand-e",
    "'s commit of workflow errand-f",
    "'s commit of workflow errand-g",
];

/// Nodes that end in each errand of [`draw_apart`], and that start again before the next one
/// begins.
///
/// In the errands of any kind one of `hosts` ends after the errand has asked for its work:
/// about half of the time within a second and a half, and otherwise within twenty seconds,
/// while a timer runs or a loop rests. In the last three errands all of `hosts` end within a
/// tenth of a second after the work is committed, so that it gets another owner before a loop
/// is likely to look. Some nodes crash, some are told to end, and with a controller (`drains`)
/// some of those that end alone are drained.
pub fn a_node_ends_in_each(
    seed: u64,
    errands: &[Errand],
    hosts: &'static [&'static str],
    drains: bool,
) -> Vec<Fault> {
    const AT_ONCE: Duration = Duration::from_millis(100);
    const SOON: Duration = Duration::from_millis(1_500);
    const LATER: Duration = Duration::from_secs(20);
    let mut draw = Draw::new(seed);
    let mut faults = Vec::new();
    let commits = [None; ANY].into_iter().chain(COMMITTED.map(Some));
    for (errand, committed) in errands.iter().zip(commits) {
        let alone = [draw.one_of(hosts)];
        let (since, ending, ways, within) = if let Some(committed) = committed {
            (committed, hosts, 2, AT_ONCE)
        } else {
            let within = if draw.coin() { SOON } else { LATER };
            let ways = if drains { 3 } else { 2 };
            (errand.name, &alone[..], ways, within)
        };
        for &host in ending {
            let ends = match draw.below(ways) {
                0 => Action::Crash(host),
                1 => Action::Stop(host),
                _ => Action::Drain(host),
            };
            let after = draw.up_to(within);
            let back = after + draw.seconds(1, 15);
            faults.push(Fault::after_seen(since, after, ends));
            faults.push(Fault::after_seen(since, back, Action::Bounce(host)));
        }
    }
    faults
}

/// Carry the errands out on [`NODE`].
pub async fn run(trace: Arc<Mutex<Trace>>, errands: Vec<Errand>) -> anyhow::Result<()> {
    let worker = Worker::new(&[NODE], trace)?;
    let queues = errands.iter().map(|it| format!("{}-queue", it.workflow()));
    let queues = queues.collect();
    carry_out(worker, errands, queues).await
}

/// Carry the errands out on [`NODES`], once every bundle has an owner. `store` is the
/// cluster's.
pub async fn run_on_cluster(
    trace: Arc<Mutex<Trace>>,
    store: InMemoryStore,
    errands: Vec<Errand>,
) -> anyhow::Result<()> {
    let worker = Worker::new(&NODES, trace)?;
    let routing = settled_placement(&store).await?;
    let snapshot = routing.snapshot();
    worker.observe(describe_placement(&snapshot));
    let (queue, _, _) = pick_queue(&routing, &snapshot, QueuePlacement::Any, "").await?;
    let queues = errands
        .iter()
        .map(|it| format!("{queue}-{}", it.workflow()));
    let queues = queues.collect();
    carry_out(worker, errands, queues).await
}

async fn carry_out(
    worker: Worker,
    errands: Vec<Errand>,
    queues: Vec<String>,
) -> anyhow::Result<()> {
    let worker = Arc::new(worker);
    let mut under_way = JoinSet::new();
    for (errand, queue) in errands.into_iter().zip(queues) {
        let worker = Arc::clone(&worker);
        under_way.spawn(async move {
            tokio::time::sleep(errand.at).await;
            worker
                .run_errand(&errand, &queue)
                .await
                .with_context(|| format!("{errand:?}"))
        });
    }
    while let Some(ended) = under_way.join_next().await {
        ended??;
    }
    Ok(())
}

impl Worker {
    /// Start the errand's workflow, answer its tasks until it has completed, and record its
    /// history under the errand's name.
    async fn run_errand(self: &Arc<Self>, errand: &Errand, queue: &str) -> anyhow::Result<()> {
        let id = errand.workflow();
        let kind = match errand.kind {
            Kind::Timer(_) => "timed",
            Kind::Child | Kind::ChildResult => "parent",
            Kind::StickyTask(_) => "signaled",
        };
        ensure!(self.start(&id, kind, queue).await, "nobody starts it");
        let sticky_queue = errand.sticky_queue();
        let mut signal = None;
        loop {
            let task = if signal.is_some() {
                self.poll_everywhere(&sticky_queue, queue).await
            } else {
                self.poll_errand(task_queue(queue)).await
            };
            let task = task.context("none of its tasks comes")?;
            let kind = task.workflow_type.as_ref().map(|kind| kind.name.as_str());
            let seen = events(&task);
            let has = |kind: EventType| seen.contains(&(kind as i32));
            let mut request = RespondWorkflowTaskCompletedRequest {
                namespace: NAMESPACE.to_owned(),
                identity: IDENTITY.to_owned(),
                ..Default::default()
            };
            // Whether this answer, or the signal after it, makes the errand's work.
            let mut asks = false;
            let mut signals = false;
            let mut done = false;
            match kind {
                Some("child") => {
                    request.commands = vec![complete_workflow("finished")];
                    asks = errand.kind == Kind::ChildResult;
                }
                _ if has(EventType::TimerFired)
                    || has(EventType::ChildWorkflowExecutionCompleted)
                    || has(EventType::WorkflowExecutionSignaled) =>
                {
                    request.commands = vec![complete_workflow("finished")];
                    done = true;
                }
                Some("timed") if !has(EventType::TimerStarted) => {
                    let Kind::Timer(length) = errand.kind else {
                        bail!("a timed workflow has a timer");
                    };
                    request.commands = vec![start_timer(length)];
                    asks = true;
                }
                Some("parent") if !has(EventType::StartChildWorkflowExecutionInitiated) => {
                    request.commands = vec![start_child(&errand.child(), queue)];
                    asks = errand.kind == Kind::Child;
                }
                Some("signaled") => {
                    let Kind::StickyTask(window) = errand.kind else {
                        bail!("a signaled workflow has a sticky queue");
                    };
                    request.sticky_attributes = Some(StickyExecutionAttributes {
                        worker_task_queue: sticky(&sticky_queue, queue),
                        schedule_to_start_timeout: Some(proto_duration(window)),
                    });
                    signals = true;
                }
                Some("timed" | "parent") => {}
                other => bail!("a task of {other:?} arrived"),
            }
            let asks_for = format!("{} asks for its work", errand.name);
            if asks {
                self.observe(asks_for.clone());
            }
            request.task_token = task.task_token;
            let accepted = self.answer_errand(request).await;
            let accepted = accepted.context("nobody takes an answer")?;
            if signals {
                self.observe(asks_for);
                // Beside the polls: whoever signals can wait for a node that is gone while the
                // worker has long taken the task from another one.
                let (worker, id) = (Arc::clone(self), id.clone());
                signal = Some(tokio::spawn(async move { worker.signal(&id).await }));
            }
            if done && (accepted || self.has_completed(&id).await?) {
                break;
            }
        }
        if let Some(signal) = signal {
            ensure!(signal.await?, "nobody takes the signal");
        }
        ensure!(self.record_history(errand.name, &id).await, "no history");
        if let Kind::Child | Kind::ChildResult = errand.kind {
            let role = child_role(errand);
            ensure!(self.record_history(&role, &errand.child()).await);
        }
        Ok(())
    }

    async fn poll_errand(
        &self,
        task_queue: Option<TaskQueue>,
    ) -> Option<PollWorkflowTaskQueueResponse> {
        let request = PollWorkflowTaskQueueRequest {
            namespace: NAMESPACE.to_owned(),
            task_queue,
            identity: IDENTITY.to_owned(),
            ..Default::default()
        };
        self.call(
            "PollWorkflowTaskQueue",
            |task: &PollWorkflowTaskQueueResponse| !task.task_token.is_empty(),
            |mut client| {
                let request = self.poll_request(request.clone());
                async move { client.poll_workflow_task_queue(request).await }
            },
        )
        .await
    }

    /// Wait for a task on every node at once, as many workers do, so that a node that is gone
    /// keeps nobody from the task that another one offers. They wait in the sticky queue and
    /// in the normal one: a task that was handed out and never arrived times out, and its next
    /// attempt is in the normal queue.
    async fn poll_everywhere(
        &self,
        sticky_queue: &str,
        queue: &str,
    ) -> Option<PollWorkflowTaskQueueResponse> {
        let mut polls = JoinSet::new();
        for node in &self.nodes {
            for task_queue in [sticky(sticky_queue, queue), task_queue(queue)] {
                let worker = Self {
                    nodes: vec![node.clone()],
                    silent: Mutex::default(),
                    trace: Arc::clone(&self.trace),
                };
                polls.spawn(async move { worker.poll_errand(task_queue).await });
            }
        }
        while let Some(polled) = polls.join_next().await {
            if let Some(task) = polled.expect("no poll panics") {
                return Some(task);
            }
        }
        None
    }

    /// Answer a workflow task, and say whether a node has accepted the answer. One that knows
    /// no such task has either applied the answer before, when its own answer was lost, or has
    /// given the task up. In the second case the workflow gets another task. Returns `None` if
    /// no node served the call.
    async fn answer_errand(&self, request: RespondWorkflowTaskCompletedRequest) -> Option<bool> {
        let accepted = AtomicBool::new(true);
        let answered = self.call(
            "RespondWorkflowTaskCompleted",
            |_| true,
            |mut client| {
                let (request, accepted) = (request.clone(), &accepted);
                async move {
                    match client.respond_workflow_task_completed(request).await {
                        Err(status) if status.code() == Code::NotFound => {
                            accepted.store(false, Ordering::Relaxed);
                            Ok(Response::new(Default::default()))
                        }
                        answer => answer,
                    }
                }
            },
        );
        answered.await?;
        Some(accepted.into_inner())
    }

    /// Whether a workflow has completed.
    async fn has_completed(&self, workflow_id: &str) -> anyhow::Result<bool> {
        let events = self.history(workflow_id).await?;
        Ok(events
            .iter()
            .any(|event| event.event_type() == EventType::WorkflowExecutionCompleted))
    }

    /// Signal a workflow, once however often a node is asked.
    async fn signal(&self, workflow_id: &str) -> bool {
        let request = SignalWorkflowExecutionRequest {
            namespace: NAMESPACE.to_owned(),
            workflow_execution: Some(WorkflowExecution {
                workflow_id: workflow_id.to_owned(),
                run_id: String::new(),
            }),
            signal_name: "go on".to_owned(),
            request_id: format!("{workflow_id}-signal"),
            identity: IDENTITY.to_owned(),
            ..Default::default()
        };
        let signaled = self.call(
            "SignalWorkflowExecution",
            |_| true,
            |mut client| {
                let request = request.clone();
                async move { client.signal_workflow_execution(request).await }
            },
        );
        signaled.await.is_some()
    }
}

fn events(task: &PollWorkflowTaskQueueResponse) -> BTreeSet<i32> {
    let history = task.history.iter().flat_map(|history| &history.events);
    history.map(|event| event.event_type).collect()
}

fn sticky(name: &str, normal: &str) -> Option<TaskQueue> {
    Some(TaskQueue {
        name: name.to_owned(),
        kind: TaskQueueKind::Sticky as i32,
        normal_name: normal.to_owned(),
    })
}

fn start_timer(length: Duration) -> Command {
    Command {
        command_type: CommandType::StartTimer as i32,
        user_metadata: None,
        event_group_markers: Vec::new(),
        attributes: Some(Attributes::StartTimerCommandAttributes(
            StartTimerCommandAttributes {
                timer_id: "wait".to_owned(),
                start_to_fire_timeout: Some(proto_duration(length)),
            },
        )),
    }
}

fn child_role(errand: &Errand) -> String {
    format!("the child of {}", errand.name)
}

/// What a loop had to find.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Work {
    /// A timer that was due.
    Timer,
    /// A child that its parent had asked for.
    ChildStart,
    /// The first task of a child whose start its parent had recorded.
    ChildRelease,
    /// The result of a child that had completed.
    ChildResult,
    /// A task in a sticky queue.
    StickyTask,
}

impl Work {
    /// What the loop looks for that has to find it.
    pub fn looked_for(self) -> LookedFor {
        match self {
            Self::Timer => LookedFor::DueTimers,
            Self::ChildStart => LookedFor::Operations(OperationKind::ChildStart),
            Self::ChildRelease => LookedFor::Operations(OperationKind::ChildRelease),
            Self::ChildResult => LookedFor::Intents,
            Self::StickyTask => LookedFor::StickyTasks,
        }
    }
}

/// How long a piece of work waited, by the times that the nodes stamped.
#[derive(Clone, Debug)]
pub struct Wait {
    /// The errand that it belongs to.
    pub errand: &'static str,
    /// What waited.
    pub work: Work,
    /// The workflow that it belongs to, by which a look shows that it met it.
    pub workflow: String,
    /// The shard whose owner had to find it, and the one that it was handed to. Without an
    /// owner of both it can't be done.
    pub shards: [ShardId; 2],
    /// When it was in the store, since the start of the run.
    pub made: Duration,
    /// When it could have been done, since the start of the run: once it was in the store, and
    /// a timer was due or a sticky task old enough for the sweep.
    pub from: Duration,
    /// When it was done.
    pub until: Duration,
}

impl Wait {
    /// How long it took.
    pub fn time(&self) -> Duration {
        self.until.saturating_sub(self.from)
    }
}

/// How long each piece of the errands' work waited, in a run with `shards` shards.
///
/// # Errors
///
/// When a history lacks what the errand waited for, or has it twice.
pub fn waits(trace: &Trace, errands: &[Errand], shards: u32) -> anyhow::Result<Vec<Wait>> {
    let mut waits = Vec::new();
    for errand in errands {
        let own = Times(trace, errand.name);
        let child_name = child_role(errand);
        let child = Times(trace, &child_name);
        let mut wait = |work, shards, sent, until| {
            let visible = match (work, errand.kind) {
                // Of a child's three commits only one can have a fault.
                (Work::ChildStart | Work::ChildRelease, Kind::ChildResult)
                | (Work::ChildRelease | Work::ChildResult, Kind::Child) => Duration::ZERO,
                _ => errand.visible_after(),
            };
            let ready = match (work, errand.kind) {
                (Work::Timer, Kind::Timer(length)) => length.max(visible),
                (Work::StickyTask, _) => LEFT_ALONE.max(visible),
                _ => visible,
            };
            waits.push(Wait {
                errand: errand.name,
                work,
                workflow: match work {
                    Work::ChildResult => errand.child(),
                    _ => errand.workflow(),
                },
                shards,
                made: sent + visible,
                from: sent + ready,
                until,
            });
        };
        let home = home(&errand.workflow(), shards);
        let child_home = self::home(&errand.child(), shards);
        match errand.kind {
            Kind::Timer(_) => wait(
                Work::Timer,
                [home, home],
                own.of(EventType::TimerStarted)?,
                own.of(EventType::TimerFired)?,
            ),
            Kind::Child | Kind::ChildResult => {
                wait(
                    Work::ChildStart,
                    [home, child_home],
                    own.of(EventType::StartChildWorkflowExecutionInitiated)?,
                    child.of(EventType::WorkflowExecutionStarted)?,
                );
                // The child waits in its shard until the parent's history has its start. Then
                // the driver has to find a second row, and only that one gives the child a task.
                let released = child.next(EventType::WorkflowTaskScheduled, Duration::ZERO);
                wait(
                    Work::ChildRelease,
                    [home, child_home],
                    own.of(EventType::ChildWorkflowExecutionStarted)?,
                    released.context("the child never got a task")?,
                );
                wait(
                    Work::ChildResult,
                    [child_home, home],
                    child.of(EventType::WorkflowExecutionCompleted)?,
                    own.of(EventType::ChildWorkflowExecutionCompleted)?,
                );
            }
            Kind::StickyTask(_) => {
                let signaled = own.of(EventType::WorkflowExecutionSignaled)?;
                let taken = own.next(EventType::WorkflowTaskStarted, signaled);
                let taken = taken.context("nobody took the task after the signal")?;
                let queue = queue_home(&errand.sticky_queue(), shards);
                wait(Work::StickyTask, [home, queue], signaled, taken);
            }
        }
        own.of(EventType::WorkflowExecutionCompleted)?;
    }
    for wait in &waits {
        // `Wait::time` can't tell early from in time.
        let early = wait.work == Work::Timer && wait.until < wait.from;
        ensure!(!early, "a timer fired before it was due: {wait:?}");
        // For reading a passing run, as `Run::drive` does with the trace.
        tracing::debug!(
            target: "turmoil_sim::waits",
            "{} waited {} ms for {:?} from {} ms on",
            wait.errand,
            wait.time().as_millis(),
            wait.work,
            wait.from.as_millis()
        );
    }
    Ok(waits)
}

/// The shard that a workflow is at home on.
fn home(workflow_id: &str, shards: u32) -> ShardId {
    execution_home_bundle(
        DEFAULT_NAMESPACE_ID.0.as_bytes(),
        workflow_id.as_bytes(),
        shards,
    )
}

/// The shard whose owner hands out the workflow tasks of a queue.
fn queue_home(queue: &str, shards: u32) -> ShardId {
    let partition = workflow_queue_partition(DEFAULT_NAMESPACE_ID, queue, PARTITIONS);
    bundle_for_partition(partition, shards)
}

/// The times in the history that is recorded under a name.
struct Times<'a>(&'a Trace, &'a str);

impl Times<'_> {
    /// When the one event of this kind was stamped.
    fn of(&self, kind: EventType) -> anyhow::Result<Duration> {
        let Self(trace, role) = self;
        crate::oracle::exactly_once(trace.history(role), kind)
            .with_context(|| (*role).to_owned())?;
        self.next(kind, Duration::ZERO)
            .with_context(|| format!("{role} was stamped before the run began"))
    }

    /// When the first event of this kind was stamped that isn't from before `from`.
    fn next(&self, kind: EventType, from: Duration) -> Option<Duration> {
        let events = self.0.history(self.1).iter();
        events
            .filter(|event| event.kind == kind)
            .filter_map(|event| u64::try_from(event.stamped_ms).ok())
            .map(Duration::from_millis)
            .find(|at| *at >= from)
    }
}
