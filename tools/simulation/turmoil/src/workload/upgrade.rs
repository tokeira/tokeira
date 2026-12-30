//! The workflows that an upgrade finds, and what has to become of them.
//!
//! [`leave_work`] starts them before the upgrade, on a node of this release. On
//! every shard it leaves a workflow whose first task nobody has taken and one
//! that waits for a timer, which fires while the shards move. On some it leaves a
//! parent whose child is at home on another shard: one parent that has yet to
//! start its child, and one that waits for it.
//!
//! [`finish_work`] is the worker of the upgrade. It answers every task from the
//! start of the run. Once nothing goes wrong any more it stops the nodes of the
//! release before, as whoever upgrades a fleet does, and then looks at what
//! has to be true: each shard is on a new node and answers, each workflow has
//! completed once, each child has started once and its result has arrived once,
//! and the end of the upgrade is recorded.

use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
    time::Duration,
};

use anyhow::{Context as _, bail, ensure};
use tokeira_clock::Clock as _;
use tokeira_proto::{
    common::WorkflowExecution,
    enums::{CommandType, EventType},
    history::{HistoryEvent, history_event::Attributes as Happened},
    public::temporal::api::command::v1::{
        Command, StartTimerCommandAttributes, command::Attributes,
    },
    workflowservice::{
        GetWorkflowExecutionHistoryRequest, PollWorkflowTaskQueueResponse,
        RespondWorkflowTaskCompletedRequest,
    },
};
use tokeira_storage::{ControlRepository as _, InMemoryStore, LeaseRepository as _};
use tokeira_types::{DEFAULT_NAMESPACE_ID, ShardId, execution_home_bundle};
use tonic::Code;

use super::{
    CALL_PATIENCE, CALL_TIMEOUT, RETRY_DELAY, Worker, complete_workflow, proto_duration,
    start_child,
};
use crate::{
    IDENTITY, NAMESPACE, SimClock, Trace, elapsed,
    faults::Hosts,
    oracle::upgrade::Journal,
    releases::{Releases, runs_as},
    topology::upgrade::{NEW_NODES, OLD_NODES, SHARDS},
};

/// How many task queues the workflows share that no parent starts.
const QUEUES: u32 = 4;
const QUEUE_OF_CHILDREN: &str = "upgrade-queue-of-children";
/// The shards with a parent, and how far away its child is at home.
const PARENTS: [u32; 3] = [1, 6, 11];
const CHILD_IS_AWAY_BY: u32 = 3;
/// When the first timer fires, since the start of the upgrade, and how long after
/// it each other one does. The move begins half a minute after the nodes have
/// started, and takes about a minute.
const FIRST_TIMER: Duration = Duration::from_secs(60);
const NEXT_TIMER: Duration = Duration::from_secs(6);

/// The longest that a schedule of faults may last.
const FAULTS_END_WITHIN: Duration = Duration::from_secs(15 * 60);
/// How long a fleet with nothing wrong with it may take to move every shard, and
/// to finish every workflow after that.
const DONE_WITHIN: Duration = Duration::from_secs(10 * 60);
/// How long the end of the upgrade may take after that. A node that is gone
/// without anybody having seen it go holds it back for twenty minutes.
const FINISHED_WITHIN: Duration = Duration::from_secs(25 * 60);
const LOOK_EVERY: Duration = Duration::from_secs(1);

/// One workflow, and what its worker does with it.
#[derive(Clone, Debug)]
struct Workflow {
    id: String,
    queue: String,
    does: Does,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum Does {
    /// Completes with its first task.
    Nothing,
    /// Waits for a timer.
    Waits,
    /// Starts the child with this id and waits for its result.
    HasChild(String),
    /// Is started by its parent, and then completes with its first task.
    IsChild,
}

impl Workflow {
    fn kind(&self) -> &'static str {
        match self.does {
            Does::Nothing => "plain",
            Does::Waits => "timed",
            Does::HasChild(_) => "parent",
            Does::IsChild => "child",
        }
    }

    /// What the worker answers to a task of the workflow, whose history is
    /// `history`.
    fn answer(&self, queue_of_child: &str, history: &[HistoryEvent]) -> Vec<Command> {
        let has = |kind| count(history, kind) > 0;
        match &self.does {
            Does::Nothing | Does::IsChild => vec![complete_workflow("finished")],
            Does::Waits if has(EventType::TimerFired) => vec![complete_workflow("finished")],
            Does::HasChild(_) if has(EventType::ChildWorkflowExecutionCompleted) => {
                vec![complete_workflow("finished")]
            }
            Does::HasChild(child) if !has(EventType::StartChildWorkflowExecutionInitiated) => {
                vec![start_child(child, queue_of_child)]
            }
            Does::Waits | Does::HasChild(_) => Vec::new(),
        }
    }
}

/// Every workflow of an upgrade.
#[derive(Clone, Debug)]
pub(crate) struct Work {
    workflows: BTreeMap<String, Workflow>,
    /// Workflows to start when the shards have moved, one for each.
    last: Vec<Workflow>,
}

impl Work {
    /// Choose ids so that every shard is at home to as many workflows as the
    /// module's docs say.
    pub(crate) fn choose(shards: u32) -> anyhow::Result<Self> {
        let mut workflows = BTreeMap::new();
        let mut add = |shard: u32, name: &str, does: Does| {
            let workflow = at_home_on(shard % shards, shards, name, does)?;
            let id = workflow.id.clone();
            workflows.insert(id.clone(), workflow);
            anyhow::Ok(id)
        };
        for shard in 0..shards {
            add(shard, "fresh", Does::Nothing)?;
            add(shard, "timed", Does::Waits)?;
        }
        for shard in PARENTS {
            for name in ["waiting", "starting"] {
                let child = add(
                    shard + CHILD_IS_AWAY_BY,
                    &format!("child-of-{name}"),
                    Does::IsChild,
                )?;
                add(shard, name, Does::HasChild(child))?;
            }
        }
        let last = (0..shards)
            .map(|shard| at_home_on(shard, shards, "last", Does::Nothing))
            .collect::<anyhow::Result<_>>()?;
        Ok(Self { workflows, last })
    }

    /// The workflows whose id begins with `name`.
    fn called<'a>(&'a self, name: &'a str) -> impl Iterator<Item = &'a Workflow> + 'a {
        self.workflows
            .values()
            .filter(move |workflow| workflow.id.starts_with(name))
    }

    fn answer(&self, task: &PollWorkflowTaskQueueResponse) -> anyhow::Result<Vec<Command>> {
        let id = &task
            .workflow_execution
            .as_ref()
            .context("a workflow task names no workflow")?
            .workflow_id;
        let workflow = self
            .workflows
            .get(id)
            .or_else(|| self.last.iter().find(|workflow| workflow.id == *id))
            .with_context(|| format!("a task arrived for {id}, which nobody started"))?;
        let history = task
            .history
            .as_ref()
            .map_or(&[][..], |history| &history.events);
        Ok(workflow.answer(self.queue_of_child(workflow), history))
    }

    /// Where the child of `workflow` gets its tasks from. Empty without a child.
    fn queue_of_child(&self, workflow: &Workflow) -> &str {
        match &workflow.does {
            Does::HasChild(child) => &self.workflows[child].queue,
            Does::Nothing | Does::Waits | Does::IsChild => "",
        }
    }
}

/// A workflow called `name` whose home is `shard`.
fn at_home_on(shard: u32, shards: u32, name: &str, does: Does) -> anyhow::Result<Workflow> {
    let id = (0..10_000)
        .map(|index| format!("{name}-{shard}-{index}"))
        .find(|id| {
            let home =
                execution_home_bundle(DEFAULT_NAMESPACE_ID.0.as_bytes(), id.as_bytes(), shards);
            home == ShardId(shard)
        })
        .with_context(|| format!("no id is at home on shard {shard}"))?;
    // A child's first task waits for the upgrade, so it may not stand in the way of
    // a task that `leave_work` waits for.
    let queue = match does {
        Does::IsChild => QUEUE_OF_CHILDREN.to_owned(),
        Does::Nothing | Does::Waits | Does::HasChild(_) => queue(shard % QUEUES),
    };
    Ok(Workflow { id, queue, does })
}

fn queue(number: u32) -> String {
    format!("upgrade-queue-{number}")
}

/// Run the workflows on `node` up to the point at which the upgrade finds them.
/// It begins `later` than this run.
pub(crate) async fn leave_work(
    trace: Arc<Mutex<Trace>>,
    node: &'static str,
    work: Work,
    later: Duration,
) -> anyhow::Result<()> {
    let worker = Worker::new(&[node], trace)?;
    for (index, workflow) in (0_u32..).zip(work.called("timed")) {
        start(&worker, workflow).await?;
        let fires_at = later + FIRST_TIMER + NEXT_TIMER * index;
        let timer = start_timer(fires_at.saturating_sub(elapsed()));
        answer_next(&worker, workflow, vec![timer]).await?;
    }
    for workflow in work.called("waiting") {
        start(&worker, workflow).await?;
        let starts_child = workflow.answer(work.queue_of_child(workflow), &[]);
        answer_next(&worker, workflow, starts_child).await?;
        // It has a task again once its child has started.
        answer_next(&worker, workflow, Vec::new()).await?;
    }
    // Last, because a queue hands out whatever is in it.
    for workflow in work.called("fresh").chain(work.called("starting")) {
        start(&worker, workflow).await?;
    }
    Ok(())
}

async fn start(worker: &Worker, workflow: &Workflow) -> anyhow::Result<()> {
    let started = worker
        .start(&workflow.id, workflow.kind(), &workflow.queue)
        .await;
    ensure!(started, "no node starts {}", workflow.id);
    Ok(())
}

/// Take the next task of `workflow`, whose queue holds no other one, and answer
/// it with `commands`.
async fn answer_next(
    worker: &Worker,
    workflow: &Workflow,
    commands: Vec<Command>,
) -> anyhow::Result<()> {
    let id = &workflow.id;
    let task = worker
        .poll_workflow_task(&workflow.queue)
        .await
        .with_context(|| format!("no task came for {id}"))?;
    let of = task.workflow_execution.unwrap_or_default().workflow_id;
    ensure!(of == *id, "a task came for {of} instead of {id}");
    let answered = worker
        .complete_workflow_task(task.task_token, commands)
        .await;
    ensure!(answered, "no node takes the answer to a task of {id}");
    Ok(())
}

/// Answer the tasks of `work` while the fleet is upgraded, and see the upgrade to
/// its end.
///
/// # Errors
///
/// When something that has to be true at the end isn't, or takes too long.
pub(crate) async fn finish_work(
    trace: Arc<Mutex<Trace>>,
    store: InMemoryStore,
    hosts: Hosts,
    journal: Journal,
    work: Work,
    releases: Releases,
) -> anyhow::Result<()> {
    runs_as(releases.new);
    // One worker for each queue, and each prefers another node, so that nodes of
    // both releases are asked while shards move.
    let mut nodes = NEW_NODES.to_vec();
    if !releases.begin_at_0_9_1() {
        nodes = OLD_NODES
            .into_iter()
            .zip(NEW_NODES)
            .flat_map(<[_; 2]>::from)
            .collect();
    }
    let worker = Arc::new(Worker::new(&nodes, Arc::clone(&trace))?);
    let work = Arc::new(work);
    for queue in (0..QUEUES).map(queue).chain([QUEUE_OF_CHILDREN.to_owned()]) {
        let of_queue = if releases.begin_at_0_9_1() {
            Arc::clone(&worker)
        } else {
            nodes.rotate_left(1);
            Arc::new(Worker::new(&nodes, Arc::clone(&trace))?)
        };
        tokio::spawn(answer_tasks(
            of_queue,
            queue,
            Arc::clone(&work),
            journal.clone(),
        ));
    }

    within(FAULTS_END_WITHIN, "the last fault", async || {
        Ok(hosts.fleet.calm_since())
    })
    .await?;
    // Without a mark the shards stay where they are until there are as many new
    // nodes as old ones. Then whoever upgrades the fleet stops an old one next.
    let marked = store
        .list_bundle_leases()
        .await?
        .iter()
        .any(|lease| lease.data_version >= releases.new);
    let up = |nodes: [&'static str; 3]| {
        let up = nodes.into_iter().filter(|host| hosts.fleet.stays(host));
        up.count()
    };
    if marked || up(NEW_NODES) >= up(OLD_NODES) {
        every_shard_moves(&store, &journal, &hosts).await?;
        stop_old_nodes(&worker, &hosts).await;
    } else {
        stop_old_nodes(&worker, &hosts).await;
        every_shard_moves(&store, &journal, &hosts).await?;
    }
    worker.observe("every shard is on a new node");

    for workflow in &work.last {
        start(&worker, workflow).await?;
    }
    let mut histories = BTreeMap::new();
    for workflow in work.workflows.values().chain(&work.last) {
        let what = format!("{} to complete", workflow.id);
        let history = within(DONE_WITHIN, &what, async || {
            let history = worker.history(&workflow.id).await?;
            Ok(is_complete(&history).then_some(history))
        })
        .await;
        match history {
            Ok(history) => histories.insert(workflow.id.as_str(), history),
            Err(error) => return Err(error.context(what_is_open(&worker, &work).await?)),
        };
    }
    for workflow in work.workflows.values().chain(&work.last) {
        happened_once(workflow, &histories)
            .with_context(|| format!("the history of {} is wrong", workflow.id))?;
    }
    worker.observe(format!("all {} workflows completed once", histories.len()));

    within(FINISHED_WITHIN, "the end of the upgrade", async || {
        Ok(store.upgrade_rows().await?.finished.then_some(()))
    })
    .await
}

/// Answer whatever tasks `queue` has, for as long as the run lasts.
async fn answer_tasks(worker: Arc<Worker>, queue: String, work: Arc<Work>, journal: Journal) {
    loop {
        // Without a task the call has waited for two minutes already.
        let Some(task) = worker.poll_workflow_task(&queue).await else {
            continue;
        };
        match work.answer(&task) {
            Ok(commands) => {
                let of = task.workflow_execution.unwrap_or_default().workflow_id;
                worker.observe(format!(
                    "a task of {of} came, {} commands answer it",
                    commands.len()
                ));
                worker.answer(task.task_token, commands).await;
            }
            Err(error) => journal.wrong(format!("the worker can't answer a task: {error:#}")),
        }
    }
}

/// Stop the nodes of the release before, one after the other.
async fn stop_old_nodes(worker: &Worker, hosts: &Hosts) {
    for host in OLD_NODES {
        if !hosts.fleet.is_down(host) {
            worker.observe(format!("{host} is told to end"));
            hosts.stop(host, elapsed());
            tokio::time::sleep(LOOK_EVERY).await;
        }
    }
}

/// Wait until every shard has an owner of the next release that still runs.
async fn every_shard_moves(
    store: &InMemoryStore,
    journal: &Journal,
    hosts: &Hosts,
) -> anyhow::Result<()> {
    let mut left = Vec::new();
    let moved = within(DONE_WITHIN, "every shard to move", async || {
        let leases = store.list_bundle_leases().await?;
        left = (0..SHARDS)
            .map(ShardId)
            .filter_map(|shard| {
                let Some(lease) = leases.iter().find(|lease| lease.bundle_id == shard) else {
                    return Some(format!("shard {} has no lease", shard.0));
                };
                let owner = lease
                    .owner_node_id
                    .as_ref()
                    .filter(|_| !lease.is_free() && lease.lease_until > SimClock.now())
                    .and_then(|owner| journal.owner(owner));
                match owner {
                    Some((host, false))
                        if NEW_NODES
                            .into_iter()
                            .any(|new| new == host && !hosts.fleet.is_down(new)) =>
                    {
                        None
                    }
                    Some((host, _)) => Some(format!("shard {} is {host}'s", shard.0)),
                    None => Some(format!("shard {} has no live owner", shard.0)),
                }
            })
            .collect();
        Ok(left.is_empty().then_some(()))
    })
    .await;
    moved.with_context(|| left.join(", "))
}

fn is_complete(history: &[HistoryEvent]) -> bool {
    history
        .last()
        .is_some_and(|event| event.event_type() == EventType::WorkflowExecutionCompleted)
}

/// Each workflow that hasn't completed, with the kinds of its events.
async fn what_is_open(worker: &Worker, work: &Work) -> anyhow::Result<String> {
    let mut lines = vec!["these workflows are open:".to_owned()];
    for workflow in work.workflows.values().chain(&work.last) {
        let history = worker.history(&workflow.id).await?;
        if !is_complete(&history) {
            let kinds: Vec<_> = history
                .iter()
                .map(|event| {
                    let kind = event.event_type().as_str_name();
                    kind.strip_prefix("EVENT_TYPE_").unwrap_or(kind)
                })
                .collect();
            lines.push(format!("  {}: {}", workflow.id, kinds.join(", ")));
        }
    }
    Ok(lines.join("\n"))
}

/// Whether what had to happen in `workflow` happened once, going by the histories
/// of all.
fn happened_once(
    workflow: &Workflow,
    histories: &BTreeMap<&str, Vec<HistoryEvent>>,
) -> anyhow::Result<()> {
    let history = &histories[workflow.id.as_str()];
    let once = |kind: EventType| {
        let times = count(history, kind);
        ensure!(times == 1, "{} is in it {times} times", kind.as_str_name());
        Ok(())
    };
    once(EventType::WorkflowExecutionStarted)?;
    once(EventType::WorkflowExecutionCompleted)?;
    match &workflow.does {
        Does::Nothing | Does::IsChild => {}
        Does::Waits => {
            once(EventType::TimerStarted)?;
            once(EventType::TimerFired)?;
        }
        Does::HasChild(child) => {
            once(EventType::StartChildWorkflowExecutionInitiated)?;
            once(EventType::ChildWorkflowExecutionStarted)?;
            once(EventType::ChildWorkflowExecutionCompleted)?;
            let started = history.iter().find_map(|event| match &event.attributes {
                Some(Happened::ChildWorkflowExecutionStartedEventAttributes(started)) => {
                    Some(started.workflow_execution.as_ref()?.run_id.clone())
                }
                _ => None,
            });
            let runs = histories[child.as_str()]
                .iter()
                .find_map(|event| match &event.attributes {
                    Some(Happened::WorkflowExecutionStartedEventAttributes(started)) => {
                        Some(started.original_execution_run_id.clone())
                    }
                    _ => None,
                });
            ensure!(
                started.is_some() && started == runs,
                "it started the run {started:?} of its child, and {runs:?} ran"
            );
        }
    }
    Ok(())
}

fn count(history: &[HistoryEvent], kind: EventType) -> usize {
    history
        .iter()
        .filter(|event| event.event_type() == kind)
        .count()
}

/// Look every second for what `look` returns, and give up after `limit`.
async fn within<T>(
    limit: Duration,
    what: &str,
    mut look: impl AsyncFnMut() -> anyhow::Result<Option<T>>,
) -> anyhow::Result<T> {
    let give_up_at = elapsed() + limit;
    loop {
        if let Some(found) = look().await? {
            return Ok(found);
        }
        if elapsed() >= give_up_at {
            bail!("waited {} s for {what}", limit.as_secs());
        }
        tokio::time::sleep(LOOK_EVERY).await;
    }
}

fn start_timer(fires_in: Duration) -> Command {
    Command {
        command_type: CommandType::StartTimer as i32,
        user_metadata: None,
        event_group_markers: Vec::new(),
        attributes: Some(Attributes::StartTimerCommandAttributes(
            StartTimerCommandAttributes {
                timer_id: "wait".to_owned(),
                start_to_fire_timeout: Some(proto_duration(fires_in)),
            },
        )),
    }
}

impl Worker {
    /// The newest run's history of a workflow, and nothing of one that hasn't
    /// started: a child may wait for its shard to move. An error when no node
    /// answers for as long as [`Worker::call`] asks.
    pub(super) async fn history(&self, workflow_id: &str) -> anyhow::Result<Vec<HistoryEvent>> {
        let request = GetWorkflowExecutionHistoryRequest {
            namespace: NAMESPACE.to_owned(),
            execution: Some(WorkflowExecution {
                workflow_id: workflow_id.to_owned(),
                run_id: String::new(),
            }),
            ..Default::default()
        };
        let answer = self
            .call(
                "GetWorkflowExecutionHistory",
                |_| true,
                |mut client| {
                    let request = request.clone();
                    async move {
                        match client.get_workflow_execution_history(request).await {
                            Err(status) if status.code() == Code::NotFound => {
                                Ok(tonic::Response::new(Default::default()))
                            }
                            answer => answer,
                        }
                    }
                },
            )
            .await
            .with_context(|| format!("no node reads the history of {workflow_id}"))?;
        Ok(answer.history.unwrap_or_default().events)
    }

    /// Answer a workflow task until a node takes the answer or says that the task
    /// is over: a shard that has moved hands its tasks out again.
    async fn answer(&self, task_token: Vec<u8>, commands: Vec<Command>) {
        let request = RespondWorkflowTaskCompletedRequest {
            namespace: NAMESPACE.to_owned(),
            task_token,
            commands,
            identity: IDENTITY.to_owned(),
            ..Default::default()
        };
        let give_up_at = elapsed() + CALL_PATIENCE;
        while elapsed() < give_up_at {
            for (host, mut client) in self.in_order() {
                let call = client.respond_workflow_task_completed(request.clone());
                let reply = tokio::time::timeout(CALL_TIMEOUT, call).await;
                self.note_answer(host, reply.is_ok());
                match reply {
                    Ok(Ok(_)) => return,
                    Ok(Err(status))
                        if matches!(status.code(), Code::NotFound | Code::InvalidArgument) =>
                    {
                        self.observe(format!(
                            "{host} doesn't take an answer: {}",
                            status.message()
                        ));
                        return;
                    }
                    Ok(Err(_)) | Err(_) => {}
                }
            }
            tokio::time::sleep(RETRY_DELAY).await;
        }
    }
}
