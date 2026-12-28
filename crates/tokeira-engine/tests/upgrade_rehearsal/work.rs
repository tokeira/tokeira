//! What the runs of a rehearsal do, and the worker that does it.
//!
//! A run carries its plan in its input, and [`decide`] works out the next step
//! from the plan and the history alone. So any worker of the kit can take any
//! task at any time: one that a stage before it, or a node of another release,
//! left behind too. The worker holds what an SDK wouldn't send: a workflow
//! task that nobody answers, an activity that stays running.

use std::{collections::BTreeMap, sync::Arc, time::Duration};

use anyhow::{Context, Result, bail};
use prost::Message as _;
use serde::{Deserialize, Serialize};
use serde_json::json;
use tokeira_proto::public::temporal::api::{
    command::v1::{
        Command, CompleteWorkflowExecutionCommandAttributes,
        ContinueAsNewWorkflowExecutionCommandAttributes, ProtocolMessageCommandAttributes,
        RequestCancelExternalWorkflowExecutionCommandAttributes,
        ScheduleActivityTaskCommandAttributes, ScheduleNexusOperationCommandAttributes,
        SignalExternalWorkflowExecutionCommandAttributes,
        StartChildWorkflowExecutionCommandAttributes, StartTimerCommandAttributes,
        command::Attributes,
    },
    common::v1::{
        ActivityType, Callback, Payload, Payloads, RetryPolicy, WorkflowExecution, WorkflowType,
        callback,
    },
    deployment::v1::WorkerDeploymentOptions,
    enums::v1::{
        CommandType, ParentClosePolicy, TaskQueueKind, VersioningBehavior, WorkerVersioningMode,
        WorkflowIdConflictPolicy, WorkflowIdReusePolicy,
    },
    failure::v1::{ApplicationFailureInfo, Failure, failure::FailureInfo},
    history::v1::{HistoryEvent, history_event::Attributes as Event},
    nexus::v1::{Response, StartOperationResponse, request, response, start_operation_response},
    protocol::v1::{Message, message::SequencingId},
    taskqueue::v1::{StickyExecutionAttributes, TaskQueue},
    update::v1::{Acceptance, Meta, Outcome, Response as UpdateResponse, outcome},
    workflowservice::v1::{
        GetWorkflowExecutionHistoryRequest, PollActivityTaskQueueRequest,
        PollActivityTaskQueueResponse, PollNexusTaskQueueRequest, PollNexusTaskQueueResponse,
        PollWorkflowTaskQueueRequest, PollWorkflowTaskQueueResponse,
        RespondActivityTaskCompletedRequest, RespondActivityTaskFailedRequest,
        RespondNexusTaskCompletedRequest, RespondWorkflowTaskCompletedRequest,
        StartWorkflowExecutionRequest,
    },
};
use tokio::task::JoinSet;
use tonic::Code;

use crate::{front::Front, record::Recorder};

/// The queue of every run but the versioned ones.
pub(crate) const QUEUE: &str = "rehearsal";
/// The queue that a run with a sticky worker names for its next task.
pub(crate) const STICKY: &str = "rehearsal-sticky";
/// The queue whose workers belong to [`DEPLOYMENT`].
pub(crate) const VERSIONED: &str = "rehearsal-versioned";
pub(crate) const DEPLOYMENT: &str = "rehearsal";
/// The deployment's builds: the one that is current, and the one it ramps to.
pub(crate) const BUILDS: [&str; 2] = ["one", "two"];
/// The Nexus service of the kit's own handler.
const SERVICE: &str = "rehearsal";
/// The fewest polls for the Nexus tasks of a queue. A node of 0.9.1 gives such
/// a task only to a poll that it holds itself, so there have to be polls on
/// every node at any time.
const NEXUS_POLLERS: usize = 8;
const IDENTITY: &str = "rehearsal-worker";

/// The signal that lets a waiting run complete.
pub(crate) const FINISH: &str = "finish";
/// The signal after which the worker leaves a workflow task unanswered, so
/// that the next signal is buffered.
pub(crate) const HOLD: &str = "hold";
/// The signal that is sent while the task is held.
pub(crate) const BUFFERED: &str = "buffered";
/// The signal of a run of the load.
pub(crate) const GO: &str = "go";
/// The signal that one run sends to another.
pub(crate) const PASSED_ON: &str = "passed-on";

/// How long everything that stays open waits, where it has a limit. It has to
/// outlast a rehearsal with every pause in it: a store can be filled some days
/// before the release that upgrades it is ready.
pub(crate) const DAYS: i64 = 10 * 86_400;

/// What a run does, from its start to its end.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "kebab-case")]
pub(crate) enum Plan {
    /// Completes in its first workflow task.
    Closed,
    /// Waits for a timer some days ahead, or for [`FINISH`].
    Waiting {
        timer: bool,
    },
    /// Two activities, a child and an update, then two runs more.
    RichClosed {
        generation: u32,
        child: String,
    },
    /// Everything that can be under way at once. It completes after
    /// [`FINISH`], once each part has come to its end.
    RichOpen {
        due_seconds: i64,
        child: String,
        sticky: bool,
    },
    Child {
        waits: bool,
    },
    /// One activity and one signal: a run of the load.
    Load,
    /// Calls a Nexus operation, which starts the run `handler`.
    NexusCaller {
        endpoint: String,
        handler: String,
        waits: bool,
    },
    NexusHandler {
        waits: bool,
    },
    /// Waits for [`FINISH`] on the versioned queue.
    Versioned {
        pinned: bool,
    },
    /// Starts `each` children, and signals and cancels as many receivers, all
    /// in its first task. It completes once it knows what came of each.
    Sender {
        unit: String,
        each: usize,
    },
    /// Is signalled and cancelled by a sender. It takes no notice of the
    /// cancellation and waits for [`FINISH`], so it is there for a delivery
    /// that comes a second time.
    Receiver,
}

/// The IDs of the runs that a sender works with.
pub(crate) fn child_of(unit: &str, index: usize) -> String {
    format!("{unit}-child-{index}")
}
pub(crate) fn receiver_of(unit: &str, index: usize) -> String {
    format!("{unit}-receiver-{index}")
}

/// The input of the kit's Nexus operation.
#[derive(Clone, Debug, Serialize, Deserialize)]
struct Operation {
    handler: String,
    waits: bool,
}

/// The type of an activity that completes at once.
pub(crate) const QUICK: &str = "quick";
/// The type of one that stays running: its first attempt is taken and never
/// answered.
pub(crate) const HELD: &str = "held";
/// The type of one that fails once and then waits for its retry.
const RETRIED: &str = "retried";

pub(crate) fn payload(value: &impl Serialize) -> Payload {
    Payload {
        metadata: BTreeMap::from([("encoding".to_owned(), b"json/plain".to_vec())]),
        data: serde_json::to_vec(value).expect("the kit's own values have a JSON form"),
        ..Default::default()
    }
}

pub(crate) fn payloads(value: &impl Serialize) -> Payloads {
    Payloads {
        payloads: vec![payload(value)],
    }
}

fn read<'a, T: Deserialize<'a>>(payload: Option<&'a Payload>) -> Result<T> {
    let payload = payload.context("no input")?;
    serde_json::from_slice(&payload.data).context("read the input")
}

pub(crate) fn seconds(seconds: i64) -> Option<prost_types::Duration> {
    Some(prost_types::Duration { seconds, nanos: 0 })
}

/// The queue of a namespace's standalone activities. Its name tells a reader of
/// the logs which namespace a poll or a task belongs to.
pub(crate) fn standalone_queue(namespace: &str) -> String {
    format!("{QUEUE}-standalone-{namespace}")
}

pub(crate) fn queue(name: &str) -> Option<TaskQueue> {
    Some(TaskQueue {
        name: name.to_owned(),
        ..Default::default()
    })
}

pub(crate) fn execution(workflow_id: &str) -> Option<WorkflowExecution> {
    Some(WorkflowExecution {
        workflow_id: workflow_id.to_owned(),
        run_id: String::new(),
    })
}

/// The options with which a worker, or a run on it, names its version.
fn version(build: &str) -> WorkerDeploymentOptions {
    WorkerDeploymentOptions {
        deployment_name: DEPLOYMENT.to_owned(),
        build_id: build.to_owned(),
        worker_versioning_mode: WorkerVersioningMode::Versioned as i32,
    }
}

impl Plan {
    /// The start of a run with this plan. A second start of the same ID is
    /// refused whether the run is open or closed, which is how a stage that
    /// is repeated finds the runs it has already.
    pub(crate) fn start(
        &self,
        namespace: &str,
        workflow_id: &str,
        workflow_type: &str,
    ) -> StartWorkflowExecutionRequest {
        StartWorkflowExecutionRequest {
            namespace: namespace.to_owned(),
            workflow_id: workflow_id.to_owned(),
            workflow_type: Some(WorkflowType {
                name: workflow_type.to_owned(),
            }),
            task_queue: queue(match self {
                Self::Versioned { .. } => VERSIONED,
                _ => QUEUE,
            }),
            input: Some(payloads(self)),
            // The most a server takes. The task that a run holds, and with it
            // the signal in its buffer, lasts no longer.
            workflow_task_timeout: match self {
                Self::RichOpen { sticky: false, .. } => seconds(120),
                _ => None,
            },
            identity: IDENTITY.to_owned(),
            request_id: uuid::Uuid::new_v4().to_string(),
            workflow_id_reuse_policy: WorkflowIdReusePolicy::RejectDuplicate as i32,
            workflow_id_conflict_policy: WorkflowIdConflictPolicy::Fail as i32,
            ..Default::default()
        }
    }

    fn first_step(&self) -> Vec<Command> {
        match self {
            Self::Closed
            | Self::Waiting { timer: false }
            | Self::Child { .. }
            | Self::NexusHandler { .. }
            | Self::Receiver
            | Self::Versioned { .. } => Vec::new(),
            Self::Sender { unit, each } => (0..*each)
                .flat_map(|index| {
                    [
                        start_child(&child_of(unit, index), "sent-child", false),
                        signal(&receiver_of(unit, index)),
                        cancel(&receiver_of(unit, index)),
                    ]
                })
                .collect(),
            Self::Waiting { timer: true } => vec![timer("days", DAYS)],
            Self::Load => vec![schedule("work", QUICK, None)],
            Self::RichClosed {
                generation: 0,
                child,
            } => vec![
                schedule("first", QUICK, None),
                schedule("second", QUICK, None),
                start_child(child, "child", false),
            ],
            Self::RichClosed { .. } => Vec::new(),
            Self::RichOpen {
                due_seconds, child, ..
            } => vec![
                schedule("held", HELD, None),
                schedule("retried", RETRIED, Some(*due_seconds)),
                start_child(child, "child", true),
                timer("due", *due_seconds),
            ],
            Self::NexusCaller {
                endpoint,
                handler,
                waits,
            } => vec![command(
                CommandType::ScheduleNexusOperation,
                Attributes::ScheduleNexusOperationCommandAttributes(
                    ScheduleNexusOperationCommandAttributes {
                        endpoint: endpoint.clone(),
                        service: SERVICE.to_owned(),
                        operation: "start".to_owned(),
                        input: Some(payload(&Operation {
                            handler: handler.clone(),
                            waits: *waits,
                        })),
                        ..Default::default()
                    },
                ),
            )],
        }
    }

    /// The run's last command, once everything the plan names has happened.
    fn last_step(&self, seen: &Seen) -> Option<Command> {
        let finished = seen.signals.contains_key(FINISH);
        let over = match self {
            Self::Closed => true,
            Self::Waiting { timer } => finished || (*timer && seen.timers == 1),
            Self::Child { waits } | Self::NexusHandler { waits } => !waits || finished,
            Self::Versioned { .. } | Self::Receiver => finished,
            Self::Sender { each, .. } => {
                // A child that couldn't be started has no result. One answer
                // too many is a finding, and no reason to wait for ever.
                seen.outcomes >= each * 3 && seen.children + seen.refused >= *each
            }
            Self::Load => seen.activities == 1 && seen.signals.contains_key(GO),
            Self::NexusCaller { .. } => seen.operations == 1,
            Self::RichOpen { .. } => {
                finished && seen.activities == 2 && seen.children == 1 && seen.timers == 1
            }
            Self::RichClosed {
                generation: 0,
                child,
            } => {
                let over = seen.activities == 2 && seen.children == 1 && seen.updates == 1;
                return over.then(|| continue_as_new(1, child));
            }
            Self::RichClosed {
                generation: 1,
                child,
            } => return Some(continue_as_new(2, child)),
            Self::RichClosed { .. } => true,
        };
        over.then(|| {
            command(
                CommandType::CompleteWorkflowExecution,
                Attributes::CompleteWorkflowExecutionCommandAttributes(
                    CompleteWorkflowExecutionCommandAttributes {
                        result: Some(payloads(&"done")),
                    },
                ),
            )
        })
    }
}

fn command(kind: CommandType, attributes: Attributes) -> Command {
    Command {
        command_type: kind as i32,
        attributes: Some(attributes),
        ..Default::default()
    }
}

fn timer(id: &str, after: i64) -> Command {
    command(
        CommandType::StartTimer,
        Attributes::StartTimerCommandAttributes(StartTimerCommandAttributes {
            timer_id: id.to_owned(),
            start_to_fire_timeout: seconds(after),
        }),
    )
}

/// `again` is the pause before a second attempt.
fn schedule(id: &str, kind: &str, again: Option<i64>) -> Command {
    command(
        CommandType::ScheduleActivityTask,
        Attributes::ScheduleActivityTaskCommandAttributes(ScheduleActivityTaskCommandAttributes {
            activity_id: id.to_owned(),
            activity_type: Some(ActivityType {
                name: kind.to_owned(),
            }),
            task_queue: queue(QUEUE),
            start_to_close_timeout: seconds(DAYS),
            retry_policy: again.map(|again| RetryPolicy {
                initial_interval: seconds(again),
                backoff_coefficient: 1.0,
                maximum_interval: seconds(again),
                ..Default::default()
            }),
            ..Default::default()
        }),
    )
}

fn signal(id: &str) -> Command {
    command(
        CommandType::SignalExternalWorkflowExecution,
        Attributes::SignalExternalWorkflowExecutionCommandAttributes(
            SignalExternalWorkflowExecutionCommandAttributes {
                execution: execution(id),
                signal_name: PASSED_ON.to_owned(),
                ..Default::default()
            },
        ),
    )
}

fn cancel(id: &str) -> Command {
    command(
        CommandType::RequestCancelExternalWorkflowExecution,
        Attributes::RequestCancelExternalWorkflowExecutionCommandAttributes(
            RequestCancelExternalWorkflowExecutionCommandAttributes {
                workflow_id: id.to_owned(),
                ..Default::default()
            },
        ),
    )
}

fn start_child(id: &str, kind: &str, waits: bool) -> Command {
    command(
        CommandType::StartChildWorkflowExecution,
        Attributes::StartChildWorkflowExecutionCommandAttributes(
            StartChildWorkflowExecutionCommandAttributes {
                workflow_id: id.to_owned(),
                workflow_type: Some(WorkflowType {
                    name: kind.to_owned(),
                }),
                task_queue: queue(QUEUE),
                input: Some(payloads(&Plan::Child { waits })),
                parent_close_policy: ParentClosePolicy::Abandon as i32,
                workflow_id_reuse_policy: WorkflowIdReusePolicy::RejectDuplicate as i32,
                ..Default::default()
            },
        ),
    )
}

fn continue_as_new(generation: u32, child: &str) -> Command {
    let plan = Plan::RichClosed {
        generation,
        child: child.to_owned(),
    };
    command(
        CommandType::ContinueAsNewWorkflowExecution,
        Attributes::ContinueAsNewWorkflowExecutionCommandAttributes(
            ContinueAsNewWorkflowExecutionCommandAttributes {
                workflow_type: Some(WorkflowType {
                    name: "rich-closed".to_owned(),
                }),
                task_queue: queue(QUEUE),
                input: Some(payloads(&plan)),
                ..Default::default()
            },
        ),
    )
}

/// What a history says has happened to a run.
#[derive(Debug, Default)]
struct Seen {
    answered: usize,
    activities: usize,
    timers: usize,
    children: usize,
    updates: usize,
    operations: usize,
    /// What a sender knows of its starts, signals and cancellations: each came
    /// to its end, well or not.
    outcomes: usize,
    /// The children that couldn't be started.
    refused: usize,
    /// How often each signal came.
    signals: BTreeMap<String, usize>,
    /// The signals since the last answered workflow task.
    fresh: Vec<String>,
}

impl Seen {
    fn read(events: &[HistoryEvent]) -> Self {
        let mut seen = Self::default();
        for event in events {
            match &event.attributes {
                Some(Event::WorkflowTaskCompletedEventAttributes(_)) => {
                    seen.answered += 1;
                    seen.fresh.clear();
                }
                Some(Event::ActivityTaskCompletedEventAttributes(_)) => seen.activities += 1,
                Some(Event::TimerFiredEventAttributes(_)) => seen.timers += 1,
                Some(Event::ChildWorkflowExecutionCompletedEventAttributes(_)) => {
                    seen.children += 1;
                }
                Some(Event::WorkflowExecutionUpdateCompletedEventAttributes(_)) => {
                    seen.updates += 1;
                }
                Some(Event::NexusOperationCompletedEventAttributes(_)) => seen.operations += 1,
                Some(Event::StartChildWorkflowExecutionFailedEventAttributes(_)) => {
                    seen.outcomes += 1;
                    seen.refused += 1;
                }
                Some(
                    Event::ChildWorkflowExecutionStartedEventAttributes(_)
                    | Event::ExternalWorkflowExecutionSignaledEventAttributes(_)
                    | Event::SignalExternalWorkflowExecutionFailedEventAttributes(_)
                    | Event::ExternalWorkflowExecutionCancelRequestedEventAttributes(_)
                    | Event::RequestCancelExternalWorkflowExecutionFailedEventAttributes(_),
                ) => seen.outcomes += 1,
                Some(Event::WorkflowExecutionSignaledEventAttributes(signal)) => {
                    *seen.signals.entry(signal.signal_name.clone()).or_default() += 1;
                    seen.fresh.push(signal.signal_name.clone());
                }
                _ => {}
            }
        }
        seen
    }
}

/// The answer to a workflow task.
#[derive(Debug)]
struct Step {
    plan: Plan,
    commands: Vec<Command>,
    messages: Vec<Message>,
}

/// Works out what to answer, or `None` for a task that has to stay unanswered.
fn decide(events: &[HistoryEvent], updates: &[Message], attempt: i32) -> Result<Option<Step>> {
    let input = match events.first().map(|event| &event.attributes) {
        Some(Some(Event::WorkflowExecutionStartedEventAttributes(started))) => &started.input,
        _ => bail!("the history doesn't begin with the run's start"),
    };
    let plan: Plan = read(input.as_ref().and_then(|input| input.payloads.first()))?;
    let mut seen = Seen::read(events);
    // Only the first attempt is held. When the server gives the task out
    // again, what was buffered stands in the history, and the run goes on.
    let came = |name: &str| seen.fresh.iter().any(|signal| signal == name);
    if attempt <= 1 && came(HOLD) && !came(BUFFERED) {
        return Ok(None);
    }
    let mut commands = Vec::new();
    let mut messages = Vec::new();
    for update in updates {
        for (part, message) in answer_update(update)? {
            commands.push(command(
                CommandType::ProtocolMessage,
                Attributes::ProtocolMessageCommandAttributes(ProtocolMessageCommandAttributes {
                    message_id: part,
                }),
            ));
            messages.push(message);
        }
        seen.updates += 1;
    }
    if seen.answered == 0 {
        commands.extend(plan.first_step());
    }
    // A run that is over in its first task has its first and last step in one.
    commands.extend(plan.last_step(&seen));
    Ok(Some(Step {
        plan,
        commands,
        messages,
    }))
}

/// The two messages that accept an update and complete it.
fn answer_update(update: &Message) -> Result<[(String, Message); 2]> {
    let id = &update.protocol_instance_id;
    let body = |name: &str, value: Vec<u8>| prost_types::Any {
        type_url: format!("type.googleapis.com/temporal.api.update.v1.{name}"),
        value,
    };
    let accepted = Acceptance {
        accepted_request_message_id: update.id.clone(),
        // v1.32.0 refuses an acceptance without the event the server named.
        accepted_request_sequencing_event_id: match update.sequencing_id {
            Some(SequencingId::EventId(event)) => event,
            _ => bail!("update {id} names no event"),
        },
        accepted_request: None,
    };
    let completed = UpdateResponse {
        meta: Some(Meta {
            update_id: id.clone(),
            identity: IDENTITY.to_owned(),
        }),
        outcome: Some(Outcome {
            value: Some(outcome::Value::Success(payloads(&"updated"))),
        }),
    };
    let message = |part: &str, body| {
        let part = format!("{id}/{part}");
        let message = Message {
            id: part.clone(),
            protocol_instance_id: id.clone(),
            body: Some(body),
            sequencing_id: None,
        };
        (part, message)
    };
    Ok([
        message("accepted", body("Acceptance", accepted.encode_to_vec())),
        message("completed", body("Response", completed.encode_to_vec())),
    ])
}

/// The events of a run, all pages of them.
pub(crate) async fn history(
    front: &Front,
    namespace: &str,
    execution: Option<WorkflowExecution>,
) -> Result<Vec<HistoryEvent>> {
    let mut events = Vec::new();
    let mut next_page_token = Vec::new();
    loop {
        let page = front
            .call(GetWorkflowExecutionHistoryRequest {
                namespace: namespace.to_owned(),
                execution: execution.clone(),
                next_page_token,
                ..Default::default()
            })
            .await?;
        events.extend(page.history.unwrap_or_default().events);
        next_page_token = page.next_page_token;
        if next_page_token.is_empty() {
            return Ok(events);
        }
    }
}

/// Workers for a run's namespaces. They stop when this value goes.
#[derive(Debug)]
pub(crate) struct Workers {
    tasks: JoinSet<()>,
}

impl Workers {
    /// Starts `pollers` pollers for workflow tasks in each namespace, half as
    /// many for activities, and a few for the rarer queues. The first
    /// namespace has the versioned workers.
    pub(crate) fn start(
        front: &Arc<Front>,
        recorder: &Arc<Recorder>,
        namespaces: &[String],
        pollers: usize,
    ) -> Self {
        let mut tasks = JoinSet::new();
        for (index, namespace) in namespaces.iter().enumerate() {
            let worker = Worker {
                front: Arc::clone(front),
                recorder: Arc::clone(recorder),
                namespace: namespace.clone(),
            };
            let normal = queue(QUEUE).expect("a queue has a name");
            let sticky = TaskQueue {
                name: STICKY.to_owned(),
                kind: TaskQueueKind::Sticky as i32,
                normal_name: QUEUE.to_owned(),
            };
            for _ in 0..pollers.max(1) {
                tasks.spawn(worker.clone().workflow_tasks(normal.clone(), None));
            }
            for _ in 0..(pollers / 4).max(1) {
                tasks.spawn(worker.clone().workflow_tasks(sticky.clone(), None));
            }
            for _ in 0..(pollers / 2).max(2) {
                tasks.spawn(worker.clone().activity_tasks(QUEUE.to_owned()));
            }
            for _ in 0..(pollers / 4).max(1) {
                tasks.spawn(worker.clone().activity_tasks(standalone_queue(namespace)));
            }
            for _ in 0..(pollers / 2).max(NEXUS_POLLERS) {
                tasks.spawn(worker.clone().nexus_tasks(QUEUE, "nexus-handler"));
            }
            if index == 0 {
                for build in BUILDS {
                    let versioned = queue(VERSIONED).expect("a queue has a name");
                    tasks.spawn(worker.clone().workflow_tasks(versioned, Some(build)));
                }
            }
        }
        Self { tasks }
    }

    /// Takes the Nexus tasks of one more queue of a namespace, which no other
    /// worker asks for. `kind` is the type of the runs behind its operations.
    pub(crate) fn also_take(
        &mut self,
        front: &Arc<Front>,
        recorder: &Arc<Recorder>,
        namespace: &str,
        queue: &'static str,
        kind: &'static str,
    ) {
        let worker = Worker {
            front: Arc::clone(front),
            recorder: Arc::clone(recorder),
            namespace: namespace.to_owned(),
        };
        for _ in 0..NEXUS_POLLERS {
            self.tasks.spawn(worker.clone().nexus_tasks(queue, kind));
        }
    }
}

#[derive(Clone, Debug)]
struct Worker {
    front: Arc<Front>,
    recorder: Arc<Recorder>,
    namespace: String,
}

impl Worker {
    /// Notes what went wrong with a task and goes on: the server gives the
    /// task out again, and the other runs need their worker.
    fn check(&self, what: &str, result: Result<()>) {
        if let Err(error) = result {
            self.recorder.note(
                "task_failed",
                json!({ "namespace": self.namespace, "task": what, "error": format!("{error:#}") }),
            );
        }
    }

    async fn workflow_tasks(self, queue: TaskQueue, build: Option<&'static str>) {
        loop {
            let task = self
                .front
                .poll(PollWorkflowTaskQueueRequest {
                    namespace: self.namespace.clone(),
                    task_queue: Some(queue.clone()),
                    identity: IDENTITY.to_owned(),
                    deployment_options: build.map(version),
                    ..Default::default()
                })
                .await;
            // An empty answer: no task came in the minute.
            if !task.task_token.is_empty() {
                self.check("workflow", self.workflow_task(task, build).await);
            }
        }
    }

    async fn workflow_task(
        &self,
        task: PollWorkflowTaskQueueResponse,
        build: Option<&str>,
    ) -> Result<()> {
        let mut events = task.history.unwrap_or_default().events;
        // A sticky task brings only what is new, and a long history comes in
        // pages. The worker keeps nothing between tasks, so it reads the rest.
        let whole = events.first().is_some_and(|event| event.event_id == 1);
        if !whole || !task.next_page_token.is_empty() {
            events = history(&self.front, &self.namespace, task.workflow_execution).await?;
        }
        let Some(step) = decide(&events, &task.messages, task.attempt)? else {
            return Ok(());
        };
        let sticky = matches!(step.plan, Plan::RichOpen { sticky: true, .. });
        let answer = RespondWorkflowTaskCompletedRequest {
            task_token: task.task_token,
            commands: step.commands,
            messages: step.messages,
            identity: IDENTITY.to_owned(),
            namespace: self.namespace.clone(),
            sticky_attributes: sticky.then(|| StickyExecutionAttributes {
                worker_task_queue: Some(TaskQueue {
                    name: STICKY.to_owned(),
                    kind: TaskQueueKind::Sticky as i32,
                    normal_name: QUEUE.to_owned(),
                }),
                schedule_to_start_timeout: seconds(10),
            }),
            versioning_behavior: match step.plan {
                Plan::Versioned { pinned: true } => VersioningBehavior::Pinned,
                Plan::Versioned { pinned: false } => VersioningBehavior::AutoUpgrade,
                _ => VersioningBehavior::Unspecified,
            } as i32,
            deployment_options: build.map(version),
            ..Default::default()
        };
        self.accepted(self.front.call(answer).await)
    }

    /// Takes NOT_FOUND for an answer that was lost: the attempt before it was
    /// taken, or the task timed out and is given out again.
    fn accepted<T>(&self, result: Result<T, crate::front::Failed>) -> Result<()> {
        match result {
            Err(failed) if failed.status.code() != Code::NotFound => Err(failed.into()),
            _ => Ok(()),
        }
    }

    async fn activity_tasks(self, name: String) {
        loop {
            let task = self
                .front
                .poll(PollActivityTaskQueueRequest {
                    namespace: self.namespace.clone(),
                    task_queue: queue(&name),
                    identity: IDENTITY.to_owned(),
                    ..Default::default()
                })
                .await;
            if !task.task_token.is_empty() {
                self.check("activity", self.activity_task(task).await);
            }
        }
    }

    async fn activity_task(&self, task: PollActivityTaskQueueResponse) -> Result<()> {
        let kind = task.activity_type.unwrap_or_default().name;
        match (kind.as_str(), task.attempt) {
            (HELD, ..=1) => Ok(()),
            (RETRIED, ..=1) => self.accepted(
                self.front
                    .call(RespondActivityTaskFailedRequest {
                        task_token: task.task_token,
                        namespace: self.namespace.clone(),
                        identity: IDENTITY.to_owned(),
                        failure: Some(Failure {
                            message: "the first attempt fails".to_owned(),
                            failure_info: Some(FailureInfo::ApplicationFailureInfo(
                                ApplicationFailureInfo {
                                    r#type: "rehearsal".to_owned(),
                                    ..Default::default()
                                },
                            )),
                            ..Default::default()
                        }),
                        ..Default::default()
                    })
                    .await,
            ),
            _ => self.accepted(
                self.front
                    .call(RespondActivityTaskCompletedRequest {
                        task_token: task.task_token,
                        namespace: self.namespace.clone(),
                        identity: IDENTITY.to_owned(),
                        result: Some(payloads(&task.attempt)),
                        ..Default::default()
                    })
                    .await,
            ),
        }
    }

    async fn nexus_tasks(self, name: &'static str, kind: &'static str) {
        loop {
            let task = self
                .front
                .poll(PollNexusTaskQueueRequest {
                    namespace: self.namespace.clone(),
                    task_queue: queue(name),
                    identity: IDENTITY.to_owned(),
                    ..Default::default()
                })
                .await;
            if !task.task_token.is_empty() {
                self.check("nexus", self.nexus_task(task, kind).await);
            }
        }
    }

    /// Starts the run behind an operation. The operation completes when that
    /// run does, through the callback the caller's server gave.
    async fn nexus_task(&self, task: PollNexusTaskQueueResponse, kind: &str) -> Result<()> {
        let Some(request::Variant::StartOperation(operation)) =
            task.request.and_then(|request| request.variant)
        else {
            bail!("the kit's runs only start operations");
        };
        let Operation { handler, waits } = read(operation.payload.as_ref())?;
        let plan = Plan::NexusHandler { waits };
        let start = StartWorkflowExecutionRequest {
            // The operation's own ID: a task that is given out twice starts
            // its run once.
            request_id: operation.request_id,
            completion_callbacks: vec![Callback {
                variant: Some(callback::Variant::Nexus(callback::Nexus {
                    url: operation.callback,
                    header: operation.callback_header,
                })),
                ..Default::default()
            }],
            ..plan.start(&self.namespace, &handler, kind)
        };
        match self.front.call(start).await {
            Ok(_) => {}
            Err(failed) if failed.status.code() == Code::AlreadyExists => {}
            Err(failed) => return Err(failed.into()),
        }
        let started = start_operation_response::Async {
            operation_token: handler,
            ..Default::default()
        };
        self.accepted(
            self.front
                .call(RespondNexusTaskCompletedRequest {
                    namespace: self.namespace.clone(),
                    identity: IDENTITY.to_owned(),
                    task_token: task.task_token,
                    response: Some(Response {
                        variant: Some(response::Variant::StartOperation(StartOperationResponse {
                            variant: Some(start_operation_response::Variant::AsyncSuccess(started)),
                        })),
                    }),
                    ..Default::default()
                })
                .await,
        )
    }
}

/// The longest a held workflow task lasts, and a buffered signal with it.
pub(crate) const HELD_FOR: Duration = Duration::from_secs(120);
