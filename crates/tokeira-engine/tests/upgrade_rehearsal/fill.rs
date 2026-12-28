//! Fills a store with every kind of work that an upgrade has to carry over.
//!
//! Workflow IDs come from a counter, and a start of an ID that exists is
//! refused, so a fill that broke off is simply run again. A run counts as
//! filled once the server describes it at rest: closed, or waiting for exactly
//! what its kind waits for.

use std::{
    collections::{BTreeMap, BTreeSet},
    fmt::Write as _,
    path::Path,
    sync::Arc,
    time::Duration,
};

use anyhow::{Context, Result, bail, ensure};
use serde_json::json;
use tokeira_proto::public::temporal::api::{
    activity::v1::ActivityExecutionInfo,
    batch::v1::BatchOperationSignal,
    common::v1::{
        ActivityType, Header, Memo, Payload, SearchAttributes, WorkflowExecution, WorkflowType,
    },
    enums::v1::{
        ActivityExecutionStatus, ActivityIdConflictPolicy, ActivityIdReusePolicy, IndexedValueType,
        PendingActivityState, PendingWorkflowTaskState, UpdateWorkflowExecutionLifecycleStage,
        WorkflowExecutionStatus, WorkflowIdReusePolicy,
    },
    history::v1::history_event::Attributes as Event,
    nexus::v1::{EndpointSpec, EndpointTarget, endpoint_target},
    operatorservice::v1::{
        AddSearchAttributesRequest, CreateNexusEndpointRequest, ListSearchAttributesRequest,
    },
    schedule::v1::{
        IntervalSpec, Schedule, ScheduleAction, ScheduleSpec, ScheduleState, schedule_action,
    },
    update::v1::{Input, Meta, Request as UpdateRequest, WaitPolicy},
    workflow::v1::NewWorkflowExecutionInfo,
    workflowservice::v1::{
        CreateScheduleRequest, DescribeActivityExecutionRequest, DescribeNamespaceRequest,
        DescribeWorkerDeploymentRequest, DescribeWorkflowExecutionRequest,
        DescribeWorkflowExecutionResponse, RegisterNamespaceRequest,
        SetWorkerDeploymentCurrentVersionRequest, SetWorkerDeploymentRampingVersionRequest,
        SignalWorkflowExecutionRequest, StartActivityExecutionRequest, StartBatchOperationRequest,
        StartWorkflowExecutionRequest, TerminateWorkflowExecutionRequest,
        UpdateWorkflowExecutionRequest, start_batch_operation_request::Operation,
    },
};
use tokeira_types::execution_home_bundle;
use tokio::{sync::Semaphore, task::JoinSet};
use tonic::Code;
use uuid::Uuid;

use crate::{
    front::{Failed, Front, Node, Rpc},
    record::{Answers, Recorder, replace},
    settings::Dsql,
    store, summary,
    wait::{until, within},
    work::{
        BUFFERED, BUILDS, DAYS, DEPLOYMENT, HELD, HELD_FOR, HOLD, Plan, QUEUE, QUICK, execution,
        history, payload, payloads, queue, seconds, standalone_queue,
    },
};

/// The namespaces of every stage. They stay from the first stage to the last.
pub(crate) const NAMESPACES: [&str; 4] =
    ["rehearsal-0", "rehearsal-1", "rehearsal-2", "rehearsal-3"];
/// The IDs that a fill made, one a line.
pub(crate) const IDS: &str = "ids.tsv";
/// The event that says which run's Text value was deleted, at which version.
pub(crate) const DAMAGED: &str = "damaged";
/// Why a fill ends a run and starts another one in its place.
pub(crate) const GIVEN_UP: &str = "its operation failed";

pub(crate) const TEXT: &str = "RehearsalText";
pub(crate) const KEYWORD: &str = "RehearsalKeyword";
pub(crate) const NUMBER: &str = "RehearsalNumber";

/// How long one run may take to come to rest.
const REST: Duration = Duration::from_secs(180);
const LOOK: Duration = Duration::from_millis(250);

/// A namespace, with the ID from which a run's shard is worked out.
#[derive(Clone, Debug)]
pub(crate) struct Namespace {
    pub(crate) name: String,
    pub(crate) id: Uuid,
}

impl Namespace {
    pub(crate) fn shard(&self, workflow_id: &str, shards: u32) -> u32 {
        execution_home_bundle(self.id.as_bytes(), workflow_id.as_bytes(), shards).0
    }
}

pub(crate) fn names(namespaces: &[Namespace]) -> Vec<String> {
    namespaces.iter().map(|space| space.name.clone()).collect()
}

/// Takes the refusal of something that exists for success.
pub(crate) fn exists_or<T>(result: Result<T, Failed>) -> Result<bool> {
    match result {
        Ok(_) => Ok(false),
        Err(failed) if failed.status.code() == Code::AlreadyExists => Ok(true),
        Err(failed) => Err(failed.into()),
    }
}

/// Makes the namespaces with their search attributes and Nexus endpoints where
/// they don't exist, and waits until every node that is up knows them: a node
/// learns of a namespace that another one made only after a while.
pub(crate) async fn namespaces(front: &Front) -> Result<Vec<Namespace>> {
    let nodes = front.up().await?;
    let mut ready = Vec::new();
    for name in NAMESPACES {
        let register = RegisterNamespaceRequest {
            namespace: name.to_owned(),
            // Longer than a run of all stages, so that nothing is deleted
            // while it is still to be compared.
            workflow_execution_retention_period: seconds(30 * 86_400),
            ..Default::default()
        };
        exists_or(front.call(register).await).with_context(|| format!("register {name}"))?;
        let describe = || DescribeNamespaceRequest {
            namespace: name.to_owned(),
            ..Default::default()
        };
        let what = format!("namespace {name}");
        let id = on_every_node(&nodes, &what, describe, |answer| {
            answer.namespace_info.map(|info| info.id)
        })
        .await?;
        let id = Uuid::parse_str(&id).context("read the namespace's ID")?;
        attributes(&nodes, name).await?;
        nexus_endpoint(&nodes, &endpoint(name), name, QUEUE).await?;
        ready.push(Namespace {
            name: name.to_owned(),
            id,
        });
    }
    Ok(ready)
}

fn endpoint(namespace: &str) -> String {
    format!("{namespace}-endpoint")
}

/// Makes the endpoint of each namespace of the kit on each of these nodes. It
/// asks nothing else of them, so it also works while a node isn't ready yet.
pub(crate) async fn nexus_endpoints(nodes: &[Arc<Node>]) -> Result<Vec<String>> {
    let mut made = Vec::new();
    for namespace in NAMESPACES {
        let name = endpoint(namespace);
        nexus_endpoint(nodes, &name, namespace, QUEUE).await?;
        made.push(name);
    }
    Ok(made)
}

/// Makes a Nexus endpoint for the workers of a queue, on each node by itself. A
/// node of 0.9.1 has only the endpoints that it was asked to make, in its memory
/// (`build_nexus_endpoint_store` in `crates/tokeira-engine/src/lib.rs @ v0.9.1`).
/// One that a node has already stays as it is.
pub(crate) async fn nexus_endpoint(
    nodes: &[Arc<Node>],
    name: &str,
    namespace: &str,
    task_queue: &str,
) -> Result<()> {
    let request = CreateNexusEndpointRequest {
        spec: Some(EndpointSpec {
            name: name.to_owned(),
            target: Some(EndpointTarget {
                variant: Some(endpoint_target::Variant::Worker(endpoint_target::Worker {
                    namespace: namespace.to_owned(),
                    task_queue: task_queue.to_owned(),
                })),
            }),
            ..Default::default()
        }),
    };
    for node in nodes {
        let what = format!("the Nexus endpoint {name} on {}", node.address);
        until(Duration::from_secs(120), LOOK, what, || async {
            let answer = node.ask(request.clone(), Duration::from_secs(10)).await;
            Ok(match answer {
                Ok(_) => Ok(()),
                Err(status) if status.code() == Code::AlreadyExists => Ok(()),
                Err(status) => Err(status.to_string()),
            })
        })
        .await?;
    }
    Ok(())
}

/// Adds the attributes on each node by itself. A node of 0.9.1 lists only those
/// that it was asked to add, and only until it ends (`InMemoryOperatorApi` in
/// `crates/tokeira-edge/src/operator_service.rs @ v0.9.1`). Its searches go by
/// the store, which has them all.
async fn attributes(nodes: &[Arc<Node>], namespace: &str) -> Result<()> {
    let wanted = [
        (TEXT, IndexedValueType::Text),
        (KEYWORD, IndexedValueType::Keyword),
        (NUMBER, IndexedValueType::Int),
    ];
    let limit = Duration::from_secs(10);
    for node in nodes {
        let what = format!("search attributes of {namespace} on {}", node.address);
        until(Duration::from_secs(120), LOOK, what, || async {
            let list = ListSearchAttributesRequest {
                namespace: namespace.to_owned(),
            };
            let known = match node.ask(list, limit).await {
                Ok(answer) => answer.custom_attributes,
                Err(status) => return Ok(Err(status.to_string())),
            };
            let missing: BTreeMap<_, _> = wanted
                .iter()
                .filter(|(name, _)| !known.contains_key(*name))
                .map(|(name, kind)| ((*name).to_owned(), *kind as i32))
                .collect();
            if missing.is_empty() {
                return Ok(Ok(()));
            }
            let add = AddSearchAttributesRequest {
                search_attributes: missing,
                namespace: namespace.to_owned(),
            };
            // The next look says whether the node has them.
            Ok(Err(match node.ask(add, limit).await {
                Ok(_) => "just added".to_owned(),
                Err(status) => status.to_string(),
            }))
        })
        .await?;
    }
    Ok(())
}

/// Asks each node by itself until all have an answer that `found` takes, and
/// returns the last one's.
async fn on_every_node<R: Rpc, T>(
    nodes: &[Arc<Node>],
    what: &str,
    request: impl Fn() -> R,
    found: impl Fn(R::Answer) -> Option<T>,
) -> Result<T> {
    let mut last = None;
    for node in nodes {
        let what = format!("{what} on {}", node.address);
        let answer = until(Duration::from_secs(120), LOOK, what, || async {
            Ok(match node.ask(request(), Duration::from_secs(10)).await {
                Ok(answer) => found(answer).ok_or_else(|| "it isn't there".to_owned()),
                Err(status) => Err(status.to_string()),
            })
        })
        .await?;
        last = Some(answer);
    }
    last.context("a run needs one address at least")
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Kind {
    Closed,
    Waiting,
    RichClosed,
    RichOpen,
}

impl Kind {
    pub(crate) const ALL: [Self; 4] = [
        Self::Closed,
        Self::Waiting,
        Self::RichClosed,
        Self::RichOpen,
    ];

    /// The kind's name: the workflow type, the first part of the IDs, and the
    /// kind in the file of IDs.
    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::Closed => "closed",
            Self::Waiting => "waiting",
            Self::RichClosed => "rich-closed",
            Self::RichOpen => "rich-open",
        }
    }
}

/// How many runs of each kind.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Counts(pub(crate) BTreeMap<Kind, usize>);

impl Counts {
    /// Shares a total out: 64 of 100 closed, 27 waiting, 6 rich and closed,
    /// 3 rich and open.
    pub(crate) fn of(total: usize) -> Self {
        let share = |percent| total * percent / 100;
        let (waiting, rich_closed, rich_open) = (share(27), share(6), share(3));
        Self(BTreeMap::from([
            (Kind::Closed, total - waiting - rich_closed - rich_open),
            (Kind::Waiting, waiting),
            (Kind::RichClosed, rich_closed),
            (Kind::RichOpen, rich_open),
        ]))
    }

    /// Reads a total, or a count for each kind: `closed:70000,waiting:30000`.
    /// A kind that isn't named has none.
    pub(crate) fn read(text: &str) -> Result<Self> {
        if let Ok(total) = text.parse() {
            return Ok(Self::of(total));
        }
        let mut counts = BTreeMap::from(Kind::ALL.map(|kind| (kind, 0)));
        for part in text.split(',') {
            let (name, count) = part
                .split_once(':')
                .with_context(|| format!("{part}: write <kind>:<count>"))?;
            let kind = Kind::ALL
                .into_iter()
                .find(|kind| kind.name() == name)
                .with_context(|| format!("{name} is no kind of run"))?;
            let count = count.parse().with_context(|| format!("{part}: no count"))?;
            counts.insert(kind, count);
        }
        Ok(Self(counts))
    }

    pub(crate) fn total(&self) -> usize {
        self.0.values().sum()
    }
}

/// A line of the file of IDs.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct Id {
    pub(crate) kind: String,
    pub(crate) namespace: String,
    pub(crate) id: String,
    /// The shard of a run; other things have none.
    pub(crate) shard: Option<u32>,
}

/// One run to make.
#[derive(Clone, Debug)]
struct Item {
    kind: Kind,
    index: usize,
    namespace: Namespace,
    id: String,
    plan: Plan,
}

impl Item {
    /// Every other rich open run holds a workflow task. The rest have a sticky
    /// queue instead: a run whose task times out loses its queue, so one run
    /// can't show both.
    fn holds(&self) -> bool {
        matches!(self.plan, Plan::RichOpen { sticky: false, .. })
    }

    fn request(&self) -> StartWorkflowExecutionRequest {
        let mut request = self
            .plan
            .start(&self.namespace.name, &self.id, self.kind.name());
        let keyword = format!("{}-{}", self.kind.name(), self.index % 10);
        request.search_attributes = Some(search_attributes(&keyword, Some(self.index)));
        match self.kind {
            Kind::Closed => {
                let note = format!("run {}", self.index);
                let mut fields = BTreeMap::from([("note".to_owned(), payload(&note))]);
                if self.index == 0 {
                    fields.insert("odd".to_owned(), not_utf8());
                }
                request.memo = Some(Memo { fields });
            }
            Kind::Waiting if self.index == 0 => {
                request.header = Some(Header {
                    fields: BTreeMap::from([("odd".to_owned(), not_utf8())]),
                });
            }
            _ => {}
        }
        request
    }
}

/// A payload whose metadata isn't UTF-8. The API carries metadata as bytes, so
/// a release that keeps it as text would lose this one.
fn not_utf8() -> Payload {
    Payload {
        metadata: BTreeMap::from([
            ("encoding".to_owned(), b"binary/plain".to_vec()),
            ("odd".to_owned(), vec![0xff, 0xfe, 0x00, 0x80]),
        ]),
        data: vec![0x00, 0xff],
        ..Default::default()
    }
}

/// The keyword that a run is found by, and for a run of the fill a number and
/// a text as well.
pub(crate) fn search_attributes(keyword: &str, index: Option<usize>) -> SearchAttributes {
    let typed = |kind: &str, mut payload: Payload| {
        payload
            .metadata
            .insert("type".to_owned(), kind.as_bytes().to_vec());
        payload
    };
    let mut fields = BTreeMap::from([(KEYWORD.to_owned(), typed("Keyword", payload(&keyword)))]);
    if let Some(index) = index {
        fields.insert(NUMBER.to_owned(), typed("Int", payload(&index)));
        let text = format!("run {index} of the rehearsal");
        fields.insert(TEXT.to_owned(), typed("Text", payload(&text)));
    }
    SearchAttributes {
        indexed_fields: fields,
    }
}

/// An ID for a child whose shard isn't its parent's.
fn child_elsewhere(namespace: &Namespace, parent: &str, shards: u32) -> String {
    let home = namespace.shard(parent, shards);
    (0..)
        .map(|index| format!("{parent}-child-{index}"))
        // A store with one shard has no other.
        .find(|child| shards == 1 || namespace.shard(child, shards) != home)
        .expect("the IDs never run out")
}

/// What a fill has done.
#[derive(Clone, Debug, Default)]
pub(crate) struct Filled {
    /// Runs that this fill started, and runs that were there before it.
    pub(crate) started: usize,
    pub(crate) existed: usize,
    pub(crate) ids: Vec<Id>,
}

/// A fill of one store.
#[derive(Clone, Debug)]
pub(crate) struct Fill {
    pub(crate) front: Arc<Front>,
    pub(crate) recorder: Arc<Recorder>,
    pub(crate) answers: Arc<Answers>,
    pub(crate) namespaces: Vec<Namespace>,
    pub(crate) shards: u32,
    pub(crate) counts: Counts,
    /// When the timer and the retry of a rich open run come due.
    pub(crate) due: Duration,
    /// How many runs are made side by side.
    pub(crate) at_once: usize,
    /// The database, for the damage; without one nothing is damaged.
    pub(crate) store: Option<Dsql>,
}

impl Fill {
    fn items(&self) -> Result<Vec<Item>> {
        let due_seconds = i64::try_from(self.due.as_secs())?;
        let mut items = Vec::with_capacity(self.counts.total());
        for (&kind, &count) in &self.counts.0 {
            for index in 0..count {
                let namespace = self.namespaces[index % self.namespaces.len()].clone();
                // Alternates within each namespace and not between them.
                let even = (index / self.namespaces.len()).is_multiple_of(2);
                let id = format!("{}-{index:06}", kind.name());
                let child = || child_elsewhere(&namespace, &id, self.shards);
                let plan = match kind {
                    Kind::Closed => Plan::Closed,
                    Kind::Waiting => Plan::Waiting { timer: even },
                    Kind::RichClosed => Plan::RichClosed {
                        generation: 0,
                        child: child(),
                    },
                    Kind::RichOpen => Plan::RichOpen {
                        due_seconds,
                        child: child(),
                        // Not by `even`: a small fill has a run or two of this
                        // kind, and should still have one of each.
                        sticky: index % 2 == 0,
                    },
                };
                items.push(Item {
                    kind,
                    index,
                    namespace,
                    id,
                    plan,
                });
            }
        }
        Ok(items)
    }

    /// Makes what is missing, and writes the file of IDs. Its workers have to
    /// be running.
    pub(crate) async fn run(&self, folder: &Path) -> Result<Filled> {
        let items = self.items()?;
        let mut filled = Filled::default();
        let places = Arc::new(Semaphore::new(self.at_once.max(1)));
        let mut making = JoinSet::new();
        for item in items.clone() {
            let fill = self.clone();
            let place = Arc::clone(&places);
            making.spawn(async move {
                let _place = place.acquire_owned().await?;
                fill.make(&item)
                    .await
                    .with_context(|| format!("{} in {}", item.id, item.namespace.name))
            });
        }
        while let Some(made) = making.join_next().await {
            // The first failure ends the fill: with one run that never comes
            // to rest, what follows would be measured on another store.
            match made.context("a run's task panicked")?? {
                true => filled.existed += 1,
                false => filled.started += 1,
            }
            let done = filled.existed + filled.started;
            if done.is_multiple_of(1_000) {
                self.recorder.note("fill_progress", json!({ "runs": done }));
            }
        }
        for item in &items {
            let mut add = |kind: &str, id: &str| {
                filled.ids.push(Id {
                    kind: kind.to_owned(),
                    namespace: item.namespace.name.clone(),
                    id: id.to_owned(),
                    shard: Some(item.namespace.shard(id, self.shards)),
                });
            };
            add(item.kind.name(), &item.id);
            if let Plan::RichClosed { child, .. } | Plan::RichOpen { child, .. } = &item.plan {
                add("child", child);
            }
        }
        filled
            .ids
            .extend(self.beside_the_runs(folder, &items).await?);
        filled.ids.sort();
        let mut text = String::from("# kind\tnamespace\tid\tshard\n");
        for Id {
            kind,
            namespace,
            id,
            shard,
        } in &filled.ids
        {
            let shard = shard.map_or_else(|| "-".to_owned(), |shard| shard.to_string());
            writeln!(text, "{kind}\t{namespace}\t{id}\t{shard}")?;
        }
        replace(&folder.join(IDS), &text)?;
        let shards: BTreeSet<_> = filled.ids.iter().filter_map(|id| id.shard).collect();
        let mut kinds = BTreeMap::<&str, usize>::new();
        for id in &filled.ids {
            *kinds.entry(&id.kind).or_default() += 1;
        }
        self.recorder.note(
            "filled",
            json!({
                "started": filled.started,
                "existed": filled.existed,
                "kinds": kinds,
                "shards": shards.len(),
                "calls": self.front.report(),
            }),
        );
        Ok(filled)
    }

    /// Makes one run and brings it to rest. It returns whether the run was
    /// there before; such a run is still brought to rest, because the fill
    /// that started it may have broken off in the middle.
    async fn make(&self, item: &Item) -> Result<bool> {
        let existed = exists_or(self.front.call(item.request()).await)?;
        if item.kind == Kind::RichClosed && self.open(item).await? {
            self.update(item).await?;
        }
        self.at_rest(item).await?;
        if item.holds() && self.open(item).await? && !self.was_held(item).await? {
            self.hold(item).await?;
        }
        Ok(existed)
    }

    async fn describe(&self, item: &Item) -> Result<DescribeWorkflowExecutionResponse> {
        Ok(self
            .front
            .call(DescribeWorkflowExecutionRequest {
                namespace: item.namespace.name.clone(),
                execution: execution(&item.id),
            })
            .await?)
    }

    async fn open(&self, item: &Item) -> Result<bool> {
        Ok(status(&self.describe(item).await?) == WorkflowExecutionStatus::Running)
    }

    async fn at_rest(&self, item: &Item) -> Result<()> {
        until(REST, LOOK, "the run to come to rest", || async {
            Ok(rests(item, &self.describe(item).await?))
        })
        .await
    }

    /// Sends the update and waits for its result. The update has one ID for
    /// each run, so a repeated fill gets the first result again.
    async fn update(&self, item: &Item) -> Result<()> {
        let completed = UpdateWorkflowExecutionLifecycleStage::Completed;
        let request = UpdateWorkflowExecutionRequest {
            namespace: item.namespace.name.clone(),
            workflow_execution: execution(&item.id),
            wait_policy: Some(WaitPolicy {
                lifecycle_stage: completed as i32,
            }),
            request: Some(UpdateRequest {
                meta: Some(Meta {
                    update_id: "update".to_owned(),
                    ..Default::default()
                }),
                input: Some(Input {
                    name: "update".to_owned(),
                    args: Some(payloads(&item.index)),
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..Default::default()
        };
        until(REST, LOOK, "the update's result", || async {
            match self.front.call(request.clone()).await {
                Ok(answer) if answer.stage == completed as i32 => Ok(Ok(())),
                // The server ends its wait before the worker was done.
                Ok(answer) => Ok(Err(format!("stage {}", answer.stage))),
                // The run went on without this answer; whether it came to rest
                // is asked next.
                Err(failed) if failed.status.code() == Code::NotFound => Ok(Ok(())),
                Err(failed) => Err(failed.into()),
            }
        })
        .await
    }

    async fn was_held(&self, item: &Item) -> Result<bool> {
        let events = history(&self.front, &item.namespace.name, execution(&item.id)).await?;
        Ok(events.iter().any(|event| match &event.attributes {
            Some(Event::WorkflowExecutionSignaledEventAttributes(signal)) => {
                signal.signal_name == HOLD
            }
            _ => false,
        }))
    }

    /// Leaves the run with a workflow task that is running and a signal in the
    /// buffer behind it. The server ends such a task after two minutes at
    /// most, so this has to be done again right before an upgrade.
    async fn hold(&self, item: &Item) -> Result<()> {
        let signal = |name: &str, number: u64| SignalWorkflowExecutionRequest {
            namespace: item.namespace.name.clone(),
            workflow_execution: execution(&item.id),
            signal_name: name.to_owned(),
            input: Some(payloads(&number)),
            request_id: Uuid::new_v4().to_string(),
            ..Default::default()
        };
        // The number is the time, so that each hold of a run has its own.
        let number = u64::try_from(time::OffsetDateTime::now_utc().unix_timestamp())?;
        self.front.call(signal(HOLD, number)).await?;
        self.note_answer(item, HOLD, number);
        until(REST, LOOK, "the held task to start", || async {
            let task = self.describe(item).await?.pending_workflow_task;
            let state = task.map_or(0, |task| task.state);
            Ok(if state == PendingWorkflowTaskState::Started as i32 {
                Ok(())
            } else {
                Err(format!("the task's state is {state}"))
            })
        })
        .await?;
        self.front.call(signal(BUFFERED, number)).await?;
        self.note_answer(item, BUFFERED, number);
        Ok(())
    }

    fn note_answer(&self, item: &Item, signal: &str, number: u64) {
        self.answers
            .note(&item.namespace.name, &item.id, signal, number);
    }

    /// Holds the workflow task of each run that can, again. Its workers have
    /// to be running. Returns how many are held.
    pub(crate) async fn hold_again(&self) -> Result<usize> {
        let mut holding = JoinSet::new();
        // All at once they would each ask four times a second whether the task
        // has started, and a large fill has more than a thousand.
        let places = Arc::new(Semaphore::new(self.at_once.max(1)));
        for item in self.items()?.into_iter().filter(Item::holds) {
            let (fill, places) = (self.clone(), Arc::clone(&places));
            holding.spawn(async move {
                let _place = places.acquire_owned().await?;
                fill.hold(&item).await.context(item.id)
            });
        }
        let mut held = 0;
        let all = async {
            while let Some(done) = holding.join_next().await {
                done.context("a run's task panicked")??;
                held += 1;
            }
            Ok::<_, anyhow::Error>(())
        };
        // Later than this the first one held is free again.
        within(HELD_FOR, "all runs to hold a task at the same time", all).await?;
        Ok(held)
    }

    /// Makes what isn't a run of the four kinds. All of it can be repeated.
    async fn beside_the_runs(&self, folder: &Path, items: &[Item]) -> Result<Vec<Id>> {
        let mut ids = Vec::new();
        for (index, namespace) in self.namespaces.iter().enumerate() {
            let add = |kind: &str, id: String, shard| Id {
                kind: kind.to_owned(),
                namespace: namespace.name.clone(),
                id,
                shard,
            };
            for kind in [QUICK, HELD] {
                let id = format!("activity-{kind}");
                self.standalone_activity(namespace, &id, kind)
                    .await
                    .with_context(|| format!("the activity {id} in {}", namespace.name))?;
                ids.push(add("activity", id, None));
            }
            // Every other operation is still running when the fill ends, so
            // its result arrives after the upgrade.
            let waits = index % 2 == 1;
            let (caller, handler) = ("nexus-caller".to_owned(), "nexus-handler".to_owned());
            self.nexus_operation(namespace, &caller, &handler, waits)
                .await
                .with_context(|| format!("the Nexus operation in {}", namespace.name))?;
            for (kind, id) in [("nexus-caller", caller), ("nexus-handler", handler)] {
                let shard = namespace.shard(&id, self.shards);
                ids.push(add(kind, id, Some(shard)));
            }
        }
        let first = self.namespaces.first().context("no namespace")?;
        for id in self.deployment(first).await.context("the deployment")? {
            let shard = Some(first.shard(&id, self.shards));
            ids.push(Id {
                kind: "versioned".to_owned(),
                namespace: first.name.clone(),
                id,
                shard,
            });
        }
        for (kind, id) in self.held_by_each_node(first, items).await? {
            ids.push(Id {
                kind: kind.to_owned(),
                namespace: first.name.clone(),
                id,
                shard: None,
            });
        }
        if let Some(damaged) = self.damage(folder, items).await? {
            ids.push(damaged);
        }
        Ok(ids)
    }

    async fn standalone_activity(&self, namespace: &Namespace, id: &str, kind: &str) -> Result<()> {
        let request = StartActivityExecutionRequest {
            namespace: namespace.name.clone(),
            activity_id: id.to_owned(),
            request_id: Uuid::new_v4().to_string(),
            activity_type: Some(ActivityType {
                name: kind.to_owned(),
            }),
            task_queue: queue(&standalone_queue(&namespace.name)),
            start_to_close_timeout: seconds(DAYS),
            id_reuse_policy: ActivityIdReusePolicy::RejectDuplicate as i32,
            id_conflict_policy: ActivityIdConflictPolicy::Fail as i32,
            ..Default::default()
        };
        exists_or(self.front.call(request).await)?;
        until(REST, LOOK, "the activity to come to rest", || async {
            let request = DescribeActivityExecutionRequest {
                namespace: namespace.name.clone(),
                activity_id: id.to_owned(),
                ..Default::default()
            };
            let info = self.front.call(request).await?.info.unwrap_or_default();
            let ActivityExecutionInfo {
                status, run_state, ..
            } = info;
            let rests = status == ActivityExecutionStatus::Completed as i32
                || (kind == HELD && run_state == PendingActivityState::Started as i32);
            Ok(if rests {
                Ok(())
            } else {
                Err(format!("status {status}, state {run_state}"))
            })
        })
        .await
    }

    async fn nexus_operation(
        &self,
        namespace: &Namespace,
        caller: &str,
        handler: &str,
        waits: bool,
    ) -> Result<()> {
        let plan = Plan::NexusCaller {
            endpoint: endpoint(&namespace.name),
            handler: handler.to_owned(),
            waits,
        };
        let start = || plan.start(&namespace.name, caller, "nexus-caller");
        let failed = || self.failed_operation(namespace, caller);
        let exists = exists_or(self.front.call(start()).await)?;
        // The caller of an operation that failed waits for ever, so a fill
        // that is repeated begins with a new one.
        if exists && failed().await?.is_some() {
            let end = TerminateWorkflowExecutionRequest {
                namespace: namespace.name.clone(),
                workflow_execution: execution(caller),
                reason: GIVEN_UP.to_owned(),
                ..Default::default()
            };
            match self.front.call(end).await {
                Ok(_) => {}
                // An earlier fill ended it, and came no further.
                Err(failed) if failed.status.code() == Code::NotFound => {}
                Err(failed) => return Err(failed.into()),
            }
            let again = StartWorkflowExecutionRequest {
                workflow_id_reuse_policy: WorkflowIdReusePolicy::AllowDuplicate as i32,
                ..start()
            };
            self.front.call(again).await?;
        }
        until(REST, LOOK, "the caller to come to rest", || async {
            let run = self
                .front
                .call(DescribeWorkflowExecutionRequest {
                    namespace: namespace.name.clone(),
                    execution: execution(caller),
                })
                .await?;
            // An operation is started once it has a token.
            let started = run
                .pending_nexus_operations
                .iter()
                .any(|operation| !operation.operation_token.is_empty());
            Ok(
                if status(&run) != WorkflowExecutionStatus::Running || (waits && started) {
                    Ok(())
                } else if let Some(failure) = failed().await? {
                    bail!("the operation failed: {failure}")
                } else {
                    Err(format!("operations {:?}", run.pending_nexus_operations))
                },
            )
        })
        .await
    }

    /// Why the caller's operation failed, if it did.
    async fn failed_operation(
        &self,
        namespace: &Namespace,
        caller: &str,
    ) -> Result<Option<String>> {
        let events = history(&self.front, &namespace.name, execution(caller)).await?;
        Ok(events.into_iter().find_map(|event| match event.attributes {
            Some(Event::NexusOperationFailedEventAttributes(end)) => {
                Some(format!("{:?}", end.failure))
            }
            _ => None,
        }))
    }

    /// Makes a deployment with a version that is current and one that takes a
    /// quarter of the new runs, and two runs of each versioning behaviour.
    async fn deployment(&self, namespace: &Namespace) -> Result<Vec<String>> {
        let [current, ramping] = BUILDS;
        let describe = || DescribeWorkerDeploymentRequest {
            namespace: namespace.name.clone(),
            deployment_name: DEPLOYMENT.to_owned(),
        };
        // A version exists once its first worker has polled.
        until(REST, LOOK, "the versions of the deployment", || async {
            Ok(match self.front.call(describe()).await {
                Ok(answer) => {
                    let info = answer.worker_deployment_info.unwrap_or_default();
                    let builds: BTreeSet<_> = info
                        .version_summaries
                        .into_iter()
                        .filter_map(|version| version.deployment_version)
                        .map(|version| version.build_id)
                        .collect();
                    if BUILDS.iter().all(|build| builds.contains(*build)) {
                        Ok(())
                    } else {
                        Err(format!("{builds:?}"))
                    }
                }
                Err(failed) if failed.status.code() == Code::NotFound => {
                    Err("no deployment".to_owned())
                }
                Err(failed) => return Err(failed.into()),
            })
        })
        .await?;
        self.front
            .call(SetWorkerDeploymentCurrentVersionRequest {
                namespace: namespace.name.clone(),
                deployment_name: DEPLOYMENT.to_owned(),
                build_id: current.to_owned(),
                ignore_missing_task_queues: true,
                ..Default::default()
            })
            .await?;
        self.front
            .call(SetWorkerDeploymentRampingVersionRequest {
                namespace: namespace.name.clone(),
                deployment_name: DEPLOYMENT.to_owned(),
                build_id: ramping.to_owned(),
                percentage: 25.0,
                ignore_missing_task_queues: true,
                ..Default::default()
            })
            .await?;
        let mut ids = Vec::new();
        for index in 0..4 {
            let id = format!("versioned-{index}");
            let plan = Plan::Versioned {
                pinned: index % 2 == 0,
            };
            exists_or(
                self.front
                    .call(plan.start(&namespace.name, &id, "versioned"))
                    .await,
            )?;
            until(REST, LOOK, format!("{id} to have a version"), || async {
                let run = self
                    .front
                    .call(DescribeWorkflowExecutionRequest {
                        namespace: namespace.name.clone(),
                        execution: execution(&id),
                    })
                    .await?;
                let info = run.workflow_execution_info.unwrap_or_default();
                Ok(match info.versioning_info {
                    Some(info) if info.behavior != 0 => Ok(()),
                    other => Err(format!("{other:?}")),
                })
            })
            .await?;
            ids.push(id);
        }
        Ok(ids)
    }

    /// Makes two schedules and a batch operation at each node. 0.9.1 keeps
    /// both in the memory of the node that took the call, so each node is
    /// asked by itself.
    async fn held_by_each_node(
        &self,
        namespace: &Namespace,
        items: &[Item],
    ) -> Result<Vec<(&'static str, String)>> {
        let mut made = Vec::new();
        let waiting: Vec<_> = items
            .iter()
            .filter(|item| {
                item.namespace.name == namespace.name
                    && matches!(item.plan, Plan::Waiting { timer: false })
            })
            .take(20)
            .map(|item| WorkflowExecution {
                workflow_id: item.id.clone(),
                run_id: String::new(),
            })
            .collect();
        for (index, node) in self.front.up().await?.into_iter().enumerate() {
            // The first one starts a run every minute, and the second one is
            // paused, so only its definition can be lost. No stage looks at
            // either again: 0.9.1 loses both with their node.
            for paused in [false, true] {
                let id = format!(
                    "schedule-{index}-{}",
                    if paused { "paused" } else { "minute" }
                );
                let request = CreateScheduleRequest {
                    namespace: namespace.name.clone(),
                    schedule_id: id.clone(),
                    request_id: Uuid::new_v4().to_string(),
                    schedule: Some(Schedule {
                        spec: Some(ScheduleSpec {
                            interval: vec![IntervalSpec {
                                interval: seconds(60),
                                phase: None,
                            }],
                            ..Default::default()
                        }),
                        action: Some(ScheduleAction {
                            action: Some(schedule_action::Action::StartWorkflow(
                                NewWorkflowExecutionInfo {
                                    workflow_id: format!("{id}-run"),
                                    workflow_type: Some(WorkflowType {
                                        name: "scheduled".to_owned(),
                                    }),
                                    task_queue: queue(QUEUE),
                                    input: Some(payloads(&Plan::Closed)),
                                    ..Default::default()
                                },
                            )),
                        }),
                        state: Some(ScheduleState {
                            paused,
                            ..Default::default()
                        }),
                        ..Default::default()
                    }),
                    ..Default::default()
                };
                self.at_node(&node, &id, request).await?;
                made.push(("schedule", id));
            }
            if waiting.is_empty() {
                continue;
            }
            let id = format!("batch-{index}");
            // 0.9.1 doesn't know the field that replaces `executions`.
            #[allow(deprecated)]
            let request = StartBatchOperationRequest {
                namespace: namespace.name.clone(),
                job_id: id.clone(),
                reason: "rehearsal".to_owned(),
                executions: waiting.clone(),
                // Slow, so that it is still running when its node stops.
                max_operations_per_second: 0.01,
                operation: Some(Operation::SignalOperation(BatchOperationSignal {
                    signal: "batch".to_owned(),
                    input: Some(payloads(&index)),
                    ..Default::default()
                })),
                ..Default::default()
            };
            self.at_node(&node, &id, request).await?;
            made.push(("batch", id));
        }
        Ok(made)
    }

    /// Asks one node until it takes the call or has the thing already.
    async fn at_node<R: Rpc>(&self, node: &Node, what: &str, request: R) -> Result<()> {
        let what = format!("{what} at {}", node.address);
        until(Duration::from_secs(60), LOOK, what.clone(), || async {
            match node.ask(request.clone(), Duration::from_secs(10)).await {
                Ok(_) => Ok(Ok(())),
                Err(status) => match status.code() {
                    Code::AlreadyExists => Ok(Ok(())),
                    Code::Unavailable | Code::Aborted | Code::ResourceExhausted => {
                        Ok(Err(status.to_string()))
                    }
                    _ => bail!("{what}: {status}"),
                },
            }
        })
        .await
    }

    /// Deletes the row that holds the Text value of one run, and names it.
    ///
    /// Every change of a run writes its values again, so this has to be one
    /// that nothing changes: it waits for the signal of the stage `finish`,
    /// which looks at the row before it sends it. It has no timer, and isn't
    /// in the first namespace, whose runs get a batch's signals.
    async fn damage(&self, folder: &Path, items: &[Item]) -> Result<Option<Id>> {
        let Some(store) = &self.store else {
            return Ok(None);
        };
        let first = self.namespaces.first().context("no namespace")?;
        let item = items
            .iter()
            .find(|item| {
                matches!(item.plan, Plan::Waiting { timer: false })
                    && item.namespace.name != first.name
            })
            .context("the damage needs a run that only `finish` ends: fill 6 waiting ones")?;
        // A fill that is repeated leaves the damage alone. After an upgrade it
        // would else undo what the upgrade healed.
        let done = summary::events(folder)?
            .iter()
            .any(|event| event["event"] == DAMAGED && event["workflow_id"] == json!(item.id));
        if !done {
            let (published, rows) =
                store::delete_text_value(store, item.namespace.id, &item.id).await?;
            ensure!(rows == 1, "{rows} rows held the Text value of {}", item.id);
            self.recorder.note(
                DAMAGED,
                json!({
                    "namespace": item.namespace.name,
                    "workflow_id": item.id,
                    "table": store::VALUES,
                    "attribute": TEXT,
                    "published": published,
                }),
            );
        }
        Ok(Some(Id {
            kind: "damaged".to_owned(),
            namespace: item.namespace.name.clone(),
            id: item.id.clone(),
            shard: Some(item.namespace.shard(&item.id, self.shards)),
        }))
    }
}

pub(crate) fn status(run: &DescribeWorkflowExecutionResponse) -> WorkflowExecutionStatus {
    run.workflow_execution_info
        .as_ref()
        .map_or(WorkflowExecutionStatus::Unspecified, |info| info.status())
}

/// Whether a run waits for what its kind waits for, or else what it is at.
fn rests(item: &Item, run: &DescribeWorkflowExecutionResponse) -> Result<(), String> {
    let status = status(run);
    if status != WorkflowExecutionStatus::Running {
        return match status {
            // An open kind has gone on since the fill that made it.
            WorkflowExecutionStatus::Completed => Ok(()),
            other => Err(format!("status {other:?}")),
        };
    }
    let task = run.pending_workflow_task.is_some();
    let events = run
        .workflow_execution_info
        .as_ref()
        .map_or(0, |info| info.history_length);
    let at = |id: &str, state: PendingActivityState, attempt: i32| {
        run.pending_activities.iter().any(|activity| {
            activity.activity_id == id
                && activity.state == state as i32
                && activity.attempt == attempt
        })
    };
    let rests = match &item.plan {
        // The start, one workflow task, and the timer's start.
        Plan::Waiting { timer } => !task && events >= if *timer { 5 } else { 4 },
        Plan::RichOpen { .. } => {
            // A run that is held again has a task under way, which is where a
            // fill before this one left it. Once its retry was due, the second
            // activity has completed and is gone. It can't be missing before
            // it was scheduled: one answer schedules both.
            let retried = run
                .pending_activities
                .iter()
                .any(|activity| activity.activity_id == "retried");
            at("held", PendingActivityState::Started, 1)
                && (!retried || at("retried", PendingActivityState::Scheduled, 2))
                && run
                    .pending_children
                    .iter()
                    .any(|child| !child.run_id.is_empty())
        }
        _ => false,
    };
    if rests {
        Ok(())
    } else {
        Err(format!(
            "{events} events, a workflow task: {task}, activities: {:?}, children: {}",
            run.pending_activities
                .iter()
                .map(|activity| (&activity.activity_id, activity.state, activity.attempt))
                .collect::<Vec<_>>(),
            run.pending_children.len()
        ))
    }
}

#[test]
fn counts_are_shared_out_and_read() -> Result<()> {
    let counts = |closed, waiting, rich_closed, rich_open| {
        Counts(BTreeMap::from([
            (Kind::Closed, closed),
            (Kind::Waiting, waiting),
            (Kind::RichClosed, rich_closed),
            (Kind::RichOpen, rich_open),
        ]))
    };
    assert_eq!(Counts::read("100")?, counts(64, 27, 6, 3));
    assert_eq!(Counts::read("closed:7,rich-open:2")?, counts(7, 0, 0, 2));
    // No run is lost to rounding.
    assert_eq!(Counts::of(1_001).total(), 1_001);
    assert!(Counts::read("closed").is_err());
    assert!(Counts::read("closing:3").is_err());
    Ok(())
}
