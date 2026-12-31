//! Signals, cancels, child starts and child results between shards while the
//! shards move from nodes of 0.9.1 to nodes of this release.
//!
//! **The older nodes here run this branch's code with limits of 0.9.1 put on.**
//! They can't read what the test says that they can't, they decline the phases
//! that 0.9.1 doesn't know, and nobody tells them which shards have moved. Their
//! code for receiving work is today's. So this shows that this release's fences
//! and retries carry work across the move. It doesn't show what 0.9.1 itself
//! does. That takes a rehearsal in which its own nodes run.
//!
//! All nodes share one store and one paused clock, and each runs its own driver.
//! The network between them is a double that can lose a request or an answer.

use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    sync::{Arc, Mutex, Weak, atomic::Ordering},
    time::Duration,
};

use anyhow::{Context as _, Result, bail, ensure};
use proptest::{
    prelude::*,
    sample::Index,
    test_runner::{TestError, TestRunner},
};
use tokeira_clock::Clock;
use tokeira_kernel::{
    Command, HistoryEvent, HistoryEventKind, OperationKey, OperationKind, ParentClosePolicy,
    StartRequest, StartWorkflowTaskRequest, TerminateRequest, VersioningOverride, WorkflowCommand,
    WorkflowIdReusePolicy, WorkflowState, WorkflowTaskCompletedRequest,
};
use tokeira_storage::{
    CommitResult, DeliveryGuard, ExecutionHomeFence, InMemoryStore, IntentKey, IntentPayload,
    LeaseOutcome, LeaseRepository, RunRepository, ScanBound, WriteFence, codec, previous_release,
    tokio_store_clock,
};
use tokeira_types::{
    Memo, NamespaceId, Payloads, RequestContext, RequestId, RunId, RunKey, SearchAttributes,
    SeededIdentities, ShardEpoch, ShardId, WorkerIdentity, WorkflowId, WorkflowTaskToken,
    execution_home_bundle,
};
use tokio::time::{Instant, sleep, sleep_until, timeout};
use tokio_util::task::TaskTracker;

use super::test_repository::{OlderReader, ReadableUpTo, TestRepository};
use crate::{
    LaneConfig, NoopNexusHttpClient, OutboundDeliveryOutcome, OutboundDeliveryReference,
    OutboundDeliveryTransport, TokeiraRuntime,
    construction::RuntimeConstruction,
    nexus::{NexusCompletionDeps, NexusEndpointRegistry},
    runtime::{RuntimeConfig, tests::sample_start_request},
};

type Node = TokeiraRuntime<TestRepository<InMemoryStore>>;

const SHARDS: u32 = 4;

/// The peer transport waits no longer for an answer.
const ANSWER_WITHIN: Duration = Duration::from_secs(5);

/// How soon work must be tried once both of its shards have moved.
const TRIED_WITHIN: Duration = Duration::from_secs(5);

/// The wait after an attempt that began before a move and failed after it, and
/// the driver's own steps.
const AGAIN_WITHIN: Duration = Duration::from_millis(1_300);

const STEP: Duration = Duration::from_millis(100);

/// One graph of runs, one order of moves, and what goes wrong on the way.
#[derive(Clone, Debug)]
struct Case {
    runs: Vec<Run>,
    /// By shard.
    moves: Vec<Move>,
    /// What meets the first requests for each piece of work, by the order in
    /// which the pieces are first sent.
    faults: Vec<Vec<Fault>>,
}

#[derive(Clone, Debug, Default)]
struct Run {
    home: u32,
    /// The run that starts this one as its child.
    parent: Option<usize>,
    /// The parent overrides the child's version. 0.9.1 would drop that, so the
    /// start waits for a node of this release.
    overridden: bool,
    /// When its worker does all its work, in its first workflow task.
    works_at: Duration,
    signals: Vec<usize>,
    /// The target, and whether the request gives a reason.
    cancel: Option<(usize, bool)>,
    ends: Option<End>,
    unreadable: Unreadable,
}

#[derive(Clone, Copy, Debug)]
enum End {
    Completes,
    Terminated,
}

/// What 0.9.1 can't read of what this release writes to a run.
#[derive(Clone, Copy, Debug, Default)]
struct Unreadable {
    state: bool,
    history: bool,
}

#[derive(Clone, Copy, Debug, Default)]
struct Move {
    from: usize,
    to: usize,
    at: Duration,
    /// Nobody has the shard for so long.
    gap: Duration,
    /// Its new owner has it, and refuses work for so long.
    recovers: Duration,
    /// The drivers of the new nodes learn of the move so long after it.
    seen: Duration,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Fault {
    None,
    /// The request never arrives, and the sender learns it at once.
    LostRequest,
    /// The owner does the work, and its answer is lost.
    LostAnswer,
    NotOwner,
    /// Neither the request nor an answer arrives.
    Silent,
    /// The request arrives late, often after the sender has given up.
    Late(Duration),
}

impl Case {
    fn commands(&self, index: usize, starts: &[StartRequest]) -> Vec<WorkflowCommand> {
        let run = &self.runs[index];
        let mut commands = Vec::new();
        for (child, start) in self.runs.iter().zip(starts) {
            if child.parent == Some(index) {
                commands.push(start_child(start, child.overridden));
            }
        }
        for (nth, &target) in run.signals.iter().enumerate() {
            commands.push(WorkflowCommand::SignalExternalWorkflowExecution {
                child_workflow_only: false,
                target_namespace_id: starts[target].namespace_id,
                target_namespace: None,
                target_workflow_id: starts[target].workflow_id.clone(),
                target_run_id: None,
                signal_name: signal_name(index, nth),
                input: Payloads::default(),
                header: None,
                control: String::new(),
            });
        }
        if let Some((target, reason)) = run.cancel {
            commands.push(WorkflowCommand::RequestCancelExternalWorkflowExecution {
                reason: if reason {
                    "order withdrawn".into()
                } else {
                    String::new()
                },
                child_workflow_only: false,
                target_namespace_id: starts[target].namespace_id,
                target_namespace: None,
                target_workflow_id: starts[target].workflow_id.clone(),
                target_run_id: None,
                control: String::new(),
            });
        }
        if matches!(run.ends, Some(End::Completes)) {
            commands.push(WorkflowCommand::CompleteWorkflow {
                result: Payloads::default(),
            });
        }
        commands
    }
}

fn signal_name(sender: usize, nth: usize) -> String {
    format!("signal-{sender}-{nth}")
}

fn start_child(start: &StartRequest, overridden: bool) -> WorkflowCommand {
    WorkflowCommand::StartChildWorkflow {
        inherit_build_id: false,
        versioning_override: overridden.then_some(Ok(VersioningOverride::AutoUpgrade)),
        child_workflow_id: start.workflow_id.clone(),
        namespace_id: start.namespace_id,
        namespace: None,
        workflow_type: start.workflow_type.clone(),
        task_queue: start.task_queue.clone(),
        input: Payloads::default(),
        header: None,
        memo: Memo::default(),
        search_attributes: SearchAttributes::default(),
        workflow_execution_timeout: None,
        workflow_run_timeout: None,
        workflow_task_timeout: start.workflow_task_timeout,
        retry_policy: None,
        cron_schedule: None,
        parent_close_policy: ParentClosePolicy::Abandon,
        reuse_policy: WorkflowIdReusePolicy::RejectDuplicate,
        priority: None,
    }
}

/// One stored piece of work, whatever attempt or phase delivers it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Key {
    Operation(OperationKey),
    Intent(IntentKey),
}

impl From<DeliveryGuard> for Key {
    fn from(authority: DeliveryGuard) -> Self {
        match authority {
            DeliveryGuard::Operation { incarnation }
            | DeliveryGuard::CurrentOperation { incarnation, .. } => {
                Self::Operation(incarnation.key)
            }
            DeliveryGuard::Intent(key) | DeliveryGuard::CurrentIntent { key, .. } => {
                Self::Intent(key)
            }
        }
    }
}

/// One request between two nodes.
#[derive(Clone, Debug)]
struct Try {
    key: Key,
    sender: usize,
    to: ShardId,
    fault: Fault,
    began: Instant,
    ended: Option<Instant>,
    /// The node that got it, and whether it served the shard then.
    receiver: Option<(usize, bool)>,
    outcome: Option<OutboundDeliveryOutcome>,
    /// It asked to release a child. When it was answered, an operator had ended the
    /// child, which nobody had released, and its parent had recorded that end.
    ended_unreleased: bool,
}

#[derive(Debug, Default)]
struct Faults {
    unused: VecDeque<VecDeque<Fault>>,
    left: BTreeMap<Key, VecDeque<Fault>>,
}

impl Faults {
    fn next(&mut self, key: Key) -> Fault {
        let unused = &mut self.unused;
        let left = self.left.entry(key);
        let left = left.or_insert_with(|| unused.pop_front().unwrap_or_default());
        left.pop_front().unwrap_or(Fault::None)
    }
}

#[derive(Debug, Default)]
struct Moved {
    taken: BTreeMap<ShardId, Instant>,
    serves: BTreeMap<ShardId, Instant>,
}

struct World {
    case: Case,
    starts: Vec<StartRequest>,
    store: InMemoryStore,
    clock: Arc<dyn Clock>,
    began: Instant,
    /// The older nodes, and then the newer ones.
    nodes: Vec<Node>,
    older: usize,
    owners: Mutex<BTreeMap<ShardId, usize>>,
    moved: Mutex<Moved>,
    faults: Mutex<Faults>,
    tries: Mutex<Vec<Try>>,
    /// Each lease that was given up, and how much each node had written by then.
    given_up: Mutex<Vec<(WriteFence, Vec<usize>)>>,
    /// Everything that is under way beside the nodes' own tasks.
    tasks: TaskTracker,
    /// What went wrong in one of them.
    wrongs: Mutex<Vec<String>>,
}

/// A node's way to the others.
#[derive(Debug)]
struct Wire {
    sender: usize,
    world: Weak<World>,
}

#[async_trait::async_trait]
impl OutboundDeliveryTransport for Wire {
    async fn deliver(
        &self,
        mut reference: OutboundDeliveryReference,
        _: Option<Duration>,
    ) -> Result<OutboundDeliveryOutcome> {
        let world = self.world.upgrade().context("the test has ended")?;
        // 0.9.1 knows no other numbers for its phases than the ordinary ones.
        reference.exact &= self.sender >= world.older;
        let key = reference.authority.into();
        let fault = world.faults.lock().unwrap().next(key);
        let number = {
            let mut tries = world.tries.lock().unwrap();
            tries.push(Try {
                key,
                sender: self.sender,
                to: reference.destination_home,
                fault,
                began: Instant::now(),
                ended: None,
                receiver: None,
                outcome: None,
                ended_unreleased: false,
            });
            tries.len() - 1
        };
        // A task of its own, because the owner goes on when the sender has given
        // up or has lost its shard.
        let arrives = world.clone().arrives(number, reference, fault);
        let answer = timeout(ANSWER_WITHIN, world.tasks.spawn(arrives)).await;
        world.tries.lock().unwrap()[number].ended = Some(Instant::now());
        match answer {
            Ok(Ok(answer)) => answer,
            Ok(Err(panic)) => {
                world.wrongs.lock().unwrap().push(panic.to_string());
                Err(panic.into())
            }
            Err(_) => bail!("no answer in time"),
        }
    }
}

// `RuntimeConstruction` has private fields with `test-support`, so the
// initializer that the lint asks for doesn't compile there.
#[allow(clippy::field_reassign_with_default)]
fn node(
    store: &InMemoryStore,
    clock: &Arc<dyn Clock>,
    name: String,
    seed: usize,
    reader: OlderReader,
) -> Node {
    let repo = TestRepository {
        older_reader: Mutex::new(reader),
        // A process hears of its own commits only.
        ..TestRepository::held(store.clone().with_own_wakes())
    };
    repo.hold_discovery.store(false, Ordering::SeqCst);
    let mut construction = RuntimeConstruction::default();
    construction.identities = Arc::new(SeededIdentities::new(seed as u64));
    let config = RuntimeConfig::default();
    TokeiraRuntime::new_with_construction(
        Arc::new(repo),
        1,
        LaneConfig {
            controller_managed_placement: true,
            ..config.lane
        },
        config.timer_scanner,
        config.workflow_timeout_scanner,
        config.activity_timeout_scanner,
        config.nexus_timeout_scanner,
        NexusEndpointRegistry::default(),
        Arc::new(NoopNexusHttpClient),
        NexusCompletionDeps::default(),
        SHARDS,
        name,
        "node:1".into(),
        false,
        None,
        clock.clone(),
        construction,
    )
}

fn home_of(namespace: NamespaceId, workflow: &WorkflowId) -> ShardId {
    execution_home_bundle(namespace.0.as_bytes(), workflow.0.as_bytes(), SHARDS)
}

impl World {
    async fn begin(case: Case) -> Arc<Self> {
        Self::begin_with(case, || OlderReader::UpTo(BTreeMap::new())).await
    }

    /// Four shards on the older nodes, and all runs started that are no child.
    async fn begin_with(case: Case, reader: fn() -> OlderReader) -> Arc<Self> {
        let clock = tokio_store_clock();
        let store = InMemoryStore::with_shard_count(SHARDS).with_clock(clock.clone());
        store.make_previous_store().await;
        let older = 1 + case.moves.iter().map(|m| m.from).max().unwrap();
        let newer = 1 + case.moves.iter().map(|m| m.to).max().unwrap();
        let nodes = (0..older + newer)
            .map(|number| {
                let (name, reader) = match number.checked_sub(older) {
                    None => (format!("older-{number}"), reader()),
                    Some(newer) => (format!("newer-{newer}"), OlderReader::Everything),
                };
                node(&store, &clock, name, number, reader)
            })
            .collect::<Vec<_>>();
        let namespace = NamespaceId(uuid::Uuid::from_u128(1));
        let starts = case.runs.iter().enumerate();
        let starts = starts
            .map(|(index, run)| {
                let mut start = sample_start_request(None, None);
                start.namespace_id = namespace;
                start.workflow_id = (0..)
                    .map(|nth| WorkflowId(format!("run-{index}-{nth}")))
                    .find(|id| home_of(namespace, id) == ShardId(run.home))
                    .unwrap();
                start.run_id = RunId(uuid::Uuid::from_u128(100 + index as u128));
                start.original_execution_run_id = Some(start.run_id);
                start.run_key = RunKey::derive(namespace, &start.workflow_id, start.run_id);
                start.request.request_id = RequestId(format!("start-{index}"));
                start.now = clock.now();
                start.request.received_at = start.now;
                // A task can stay started while its shard moves.
                start.workflow_task_timeout = time::Duration::minutes(10);
                start
            })
            .collect();
        let world = Arc::new(Self {
            faults: Mutex::new(Faults {
                unused: case.faults.iter().cloned().map(Into::into).collect(),
                left: BTreeMap::new(),
            }),
            case,
            starts,
            store,
            clock,
            began: Instant::now(),
            nodes,
            older,
            owners: Mutex::default(),
            moved: Mutex::default(),
            tries: Mutex::default(),
            given_up: Mutex::default(),
            tasks: TaskTracker::new(),
            wrongs: Mutex::default(),
        });
        for (sender, node) in world.nodes.iter().enumerate() {
            node.set_outbound_delivery_transport(Arc::new(Wire {
                sender,
                world: Arc::downgrade(&world),
            }));
        }
        let previous = world.store.previous_lease_repository();
        for shard in (0..SHARDS).map(ShardId) {
            let owner = world.case.moves[shard.0 as usize].from;
            let name = world.nodes[owner].owner_identity().to_owned();
            let taken = previous.try_acquire_bundle(shard, name, "node:1".into());
            world.takes(shard, owner, taken.await.unwrap());
            world.serves(shard, owner);
        }
        for node in &world.nodes[world.older..] {
            let shards = (0..SHARDS).map(ShardId).collect();
            node.unmoved_shards().set(Some(shards));
        }
        for (index, run) in world.case.runs.iter().enumerate() {
            if run.parent.is_none() {
                let start = Command::Start(world.starts[index].clone());
                assert!(
                    world
                        .submit(index, world.starts[index].run_key, start)
                        .await
                );
            }
        }
        for shard in 0..SHARDS {
            world.tasks.spawn(world.clone().moves(ShardId(shard)));
        }
        for index in 0..world.case.runs.len() {
            let commands = world.case.commands(index, &world.starts);
            if !commands.is_empty() || world.case.runs[index].ends.is_some() {
                world.tasks.spawn(world.clone().works(index, commands));
            }
        }
        world
    }

    fn takes(&self, shard: ShardId, node: usize, lease: LeaseOutcome) {
        let LeaseOutcome::Acquired { epoch } = lease else {
            panic!("the shard must be free")
        };
        let shards = self.nodes[node].shard_ownership();
        shards.write().unwrap().record_acquired(shard, epoch);
        self.owners.lock().unwrap().insert(shard, node);
    }

    fn serves(&self, shard: ShardId, node: usize) {
        let shards = self.nodes[node].shard_ownership();
        shards.write().unwrap().mark_active(shard);
    }

    /// Submit to the run's owner. Without one, or if it refuses, nothing happens.
    async fn submit(&self, index: usize, run: RunKey, command: Command) -> bool {
        let home = ShardId(self.case.runs[index].home);
        let owner = self.owners.lock().unwrap().get(&home).copied();
        let Some(owner) = owner else { return false };
        let done = self.nodes[owner].submit(run, command).await;
        matches!(done, Ok(CommitResult::Applied { .. }))
    }

    /// One shard goes from its older node to a newer one.
    async fn moves(self: Arc<Self>, shard: ShardId) {
        let step = self.case.moves[shard.0 as usize];
        sleep_until(self.began + step.at).await;
        let from = &self.nodes[step.from];
        let epoch = {
            let shards = from.shard_ownership();
            let mut shards = shards.write().unwrap();
            let epoch = shards.epoch_of(shard).unwrap();
            shards.remove(shard);
            epoch
        };
        let owner = from.owner_identity().to_owned();
        let previous = self.store.previous_lease_repository();
        previous
            .relinquish_bundle(shard, owner.clone(), epoch)
            .await
            .unwrap();
        self.owners.lock().unwrap().remove(&shard);
        // No node may write under this lease from here on, neither to a run of
        // the shard nor for one.
        let lease = WriteFence::Lease(ExecutionHomeFence {
            home: shard,
            owner,
            epoch,
        });
        let written = self.nodes.iter();
        let written = written.map(|node| node.repo().writes.lock().unwrap().len());
        self.given_up
            .lock()
            .unwrap()
            .push((lease, written.collect()));
        self.hide(shard).await;
        sleep(step.gap).await;

        let to = self.older + step.to;
        let owner = self.nodes[to].owner_identity().to_owned();
        self.store.prepare_to_take().await.unwrap();
        let lease = self
            .store
            .try_acquire_bundle(shard, owner, "node:1".into())
            .await;
        self.takes(shard, to, lease.unwrap());
        self.reaches(shard, false).await;
        let looks = async {
            sleep(step.seen).await;
            for node in &self.nodes[self.older..] {
                let unmoved = node.unmoved_shards();
                let mut left = unmoved.get().unwrap();
                left.remove(&shard);
                unmoved.set((!left.is_empty()).then_some(left));
            }
        };
        let recovers = async {
            sleep(step.recovers).await;
            self.serves(shard, to);
            self.reaches(shard, true).await;
        };
        tokio::join!(looks, recovers);
    }

    /// What is written to the shard's runs from now on is of this release.
    async fn hide(&self, shard: ShardId) {
        for (index, run) in self.case.runs.iter().enumerate() {
            if run.home != shard.0 {
                continue;
            }
            let state = self.state(index).await;
            let (seq, event) = state.map_or_else(Default::default, |state| {
                (state.transition_seq.0, state.last_event_id)
            });
            let limit = ReadableUpTo {
                state: run
                    .unreadable
                    .state
                    .then_some(tokeira_types::TransitionSeq(seq)),
                event: run.unreadable.history.then_some(event),
            };
            for node in &self.nodes[..self.older] {
                if let OlderReader::UpTo(limits) = &mut *node.repo().older_reader.lock().unwrap() {
                    limits.insert(self.starts[index].workflow_id.clone(), limit);
                }
            }
        }
    }

    /// A shard has its new owner, or is served by it. From then on some pairs of
    /// shards have both moved, and the work between them is due.
    async fn reaches(self: &Arc<Self>, shard: ShardId, serves: bool) {
        let now = Instant::now();
        let pairs: Vec<_> = {
            let mut moved = self.moved.lock().unwrap();
            if serves {
                moved.serves.insert(shard, now);
                moved.taken.keys().map(|&to| (shard, to)).collect()
            } else {
                moved.taken.insert(shard, now);
                moved.serves.keys().map(|&from| (from, shard)).collect()
            }
        };
        for (from, to) in pairs {
            let owed = self.owed(from).await;
            let owed = owed.into_iter().filter(|&(_, target)| target == Some(to));
            let owed: Vec<_> = owed.map(|(key, _)| key).collect();
            if !owed.is_empty() {
                let looks = self.clone().tried_in_time(owed, from, to, now);
                self.tasks.spawn(looks);
            }
        }
    }

    async fn tried_in_time(
        self: Arc<Self>,
        owed: Vec<Key>,
        from: ShardId,
        to: ShardId,
        since: Instant,
    ) {
        sleep_until(since + TRIED_WITHIN).await;
        for key in owed {
            let sender = self.owners.lock().unwrap()[&from];
            let own = |attempt: &&Try| attempt.key == key && attempt.sender == sender;
            // One that was under way then holds the next one up.
            let hung = {
                let tries = self.tries.lock().unwrap();
                let under_way = tries.iter().filter(own).filter(|t| t.began < since);
                under_way.filter_map(|t| t.ended).max()
            };
            if let Some(ended) = hung.filter(|ended| *ended > since) {
                sleep_until(ended + AGAIN_WITHIN).await;
            }
            let tried = {
                let tries = self.tries.lock().unwrap();
                tries.iter().filter(own).any(|t| t.began >= since)
            };
            if !tried && self.owed(from).await.iter().any(|(left, _)| *left == key) {
                self.wrong(format!(
                    "{key:?} from {from:?} to {to:?} wasn't tried: both had moved at {:?}",
                    since - self.began
                ));
            }
        }
    }

    fn wrong(&self, what: String) {
        self.wrongs.lock().unwrap().push(what);
    }

    /// The run's worker does its work, or an operator ends the run.
    async fn works(self: Arc<Self>, index: usize, commands: Vec<WorkflowCommand>) {
        let run = &self.case.runs[index];
        sleep_until(self.began + run.works_at).await;
        loop {
            if let Some(state) = self.state(index).await {
                let terminated = matches!(run.ends, Some(End::Terminated));
                let done = if terminated {
                    !state.is_open()
                } else {
                    self.count(index, |event| {
                        matches!(event, HistoryEventKind::WorkflowTaskCompleted { .. })
                    })
                    .await
                        > 0
                };
                if done {
                    return;
                }
                let next = if terminated {
                    Some(self.terminate())
                } else {
                    self.next_step(&state, &commands)
                };
                if let Some(command) = next
                    && self.submit(index, state.run_key, command).await
                {
                    continue;
                }
            }
            sleep(STEP).await;
        }
    }

    fn terminate(&self) -> Command {
        Command::Terminate(TerminateRequest {
            first_execution_run_id: None,
            reason: "ended by the test".into(),
            details: None,
            identity: "test".into(),
            links: Vec::new(),
            request: RequestContext::unattributed(self.clock.now()),
            now: self.clock.now(),
        })
    }

    /// Start the workflow task that the run offers, or complete it.
    fn next_step(&self, state: &WorkflowState, commands: &[WorkflowCommand]) -> Option<Command> {
        let gate = state.outbound.as_ref()?.child_gate.as_ref();
        if gate.is_some_and(|gate| !gate.released) {
            return None;
        }
        let task = state.pending_workflow_task.as_ref()?;
        let now = self.clock.now();
        let identity = WorkerIdentity("worker".into());
        let Some(started_event_id) = task.started_event_id else {
            return Some(Command::WorkflowTaskStarted(StartWorkflowTaskRequest {
                worker_version: None,
                logical_seq: task.logical_seq,
                worker_identity: identity,
                request_id: format!("task-{}", task.logical_seq.0),
                history_size_bytes: 0,
                advice_policy: tokeira_kernel::ContinueAsNewAdvicePolicy::V1_31_0,
                deployment_transition: None,
                deployment_transition_revision_number: None,
                polled_task_queue: state.task_queue.clone(),
                now,
                target_version_changed_enabled: false,
                target_revision_number: 0,
                target_deployment_version: None,
            }));
        };
        Some(Command::WorkflowTaskCompleted(
            WorkflowTaskCompletedRequest {
                client_discards_speculative_with_events: false,
                token: WorkflowTaskToken {
                    run_key: state.run_key,
                    logical_seq: task.logical_seq,
                    started_event_id,
                    attempt: task.attempt,
                    shard_epoch: ShardEpoch::ZERO,
                },
                identity,
                sdk_metadata: None,
                metering_metadata: None,
                worker_version: None,
                versioning_behavior: Default::default(),
                deployment_version: None,
                worker_deployment_name: None,
                sticky: None,
                commands: commands.to_vec(),
                eager_activities: Default::default(),
                inline_workflow_task: None,
                heartbeat: Default::default(),
                force_new_workflow_task: false,
                limits: Default::default(),
                delivered_update_ids: Vec::new(),
                request: RequestContext::unattributed(now),
                now,
                command_annotations: Default::default(),
                command_sizes: Vec::new(),
            },
        ))
    }

    /// What a request meets when it arrives, and what the sender hears of it.
    async fn arrives(
        self: Arc<Self>,
        number: usize,
        reference: OutboundDeliveryReference,
        fault: Fault,
    ) -> Result<OutboundDeliveryOutcome> {
        match fault {
            Fault::None | Fault::LostAnswer => {}
            Fault::LostRequest => bail!("the connection was refused"),
            Fault::NotOwner => return Ok(OutboundDeliveryOutcome::NotOwner),
            Fault::Silent => {
                sleep(ANSWER_WITHIN).await;
                bail!("no answer")
            }
            Fault::Late(by) => sleep(by).await,
        }
        let home = reference.destination_home;
        let key = reference.authority.into();
        let owner = self.owners.lock().unwrap().get(&home).copied();
        let owner = owner.context("the shard has no owner")?;
        let node = &self.nodes[owner];
        let serves = node.shard_ownership().read().unwrap().is_active(home);
        let outcome = if reference.exact && owner < self.older {
            // The transport concludes this from 0.9.1's refusal of a phase
            // number that it doesn't know.
            OutboundDeliveryOutcome::OlderReceiver
        } else {
            node.deliver_outbound_reference(reference).await
        };
        let ended_unreleased = self.ended_unreleased(key).await;
        {
            let attempt = &mut self.tries.lock().unwrap()[number];
            attempt.receiver = Some((owner, serves));
            attempt.outcome = Some(outcome.clone());
            attempt.ended_unreleased = ended_unreleased;
        }
        ensure!(fault != Fault::LostAnswer, "the connection broke");
        Ok(outcome)
    }

    /// Whether the work is the release of a child that an operator had ended before
    /// anyone released it, and whose end its parent has recorded.
    async fn ended_unreleased(&self, key: Key) -> bool {
        let Key::Operation(OperationKey {
            source_run,
            kind: OperationKind::ChildRelease,
            initiating_event,
        }) = key
        else {
            return false;
        };
        let parent = self.store.read_history_to_end(source_run, 0).await;
        let parent = parent.unwrap();
        let child = parent.iter().find_map(|event| match &event.kind {
            HistoryEventKind::ChildWorkflowExecutionTerminated {
                child_workflow_id,
                initiated_event_id,
                ..
            }
            | HistoryEventKind::ChildWorkflowExecutionTerminatedV2 {
                child_workflow_id,
                initiated_event_id,
                ..
            } if *initiated_event_id == initiating_event => Some(child_workflow_id),
            _ => None,
        });
        let Some(child) = child else { return false };
        let mut starts = self.starts.iter();
        let index = starts.position(|start| start.workflow_id == *child);
        let child = self.state(index.expect("a run of the case")).await.unwrap();
        let gate = child.outbound.as_ref().and_then(|o| o.child_gate.as_ref());
        !child.is_open() && gate.is_some_and(|gate| !gate.released)
    }

    async fn run_key(&self, index: usize) -> Option<RunKey> {
        let start = &self.starts[index];
        self.store
            .find_latest_run(start.namespace_id, &start.workflow_id)
            .await
            .unwrap()
    }

    async fn state(&self, index: usize) -> Option<WorkflowState> {
        let run = self.run_key(index).await?;
        match self.store.load_run(run).await.unwrap() {
            tokeira_kernel::LoadedRun::Existing(state) => Some(state),
            tokeira_kernel::LoadedRun::Absent => None,
        }
    }

    async fn history(&self, index: usize) -> Vec<HistoryEvent> {
        match self.run_key(index).await {
            Some(run) => self.store.read_history_to_end(run, 0).await.unwrap(),
            None => Vec::new(),
        }
    }

    async fn count(&self, index: usize, is: impl Fn(&HistoryEventKind) -> bool) -> usize {
        let history = self.history(index).await;
        history.iter().filter(|event| is(&event.kind)).count()
    }

    /// The stored work of one shard's runs, with the shard that each piece is for.
    async fn owed(&self, from: ShardId) -> Vec<(Key, Option<ShardId>)> {
        let mut owed = Vec::new();
        for kind in [
            OperationKind::ChildStart,
            OperationKind::ChildRelease,
            OperationKind::ExternalSignal,
            OperationKind::ExternalCancel,
        ] {
            let page = self
                .store
                .read_operation_page(from, kind, ScanBound::Capture, None, 100)
                .await
                .unwrap();
            owed.extend(page.rows.into_iter().map(|row| {
                let target = row.target.map(|(space, id)| home_of(space, &id));
                (Key::Operation(row.incarnation.key), target)
            }));
        }
        let page = self
            .store
            .read_intent_page(from, ScanBound::Capture, None, 100)
            .await
            .unwrap();
        for row in page.rows {
            let intent = self.store.load_intent(row.key).await.unwrap();
            let target = intent.and_then(|intent| {
                assert!(!matches!(intent.payload, IntentPayload::Successor { .. }));
                intent.target.map(|(space, id)| home_of(space, &id))
            });
            owed.push((Key::Intent(row.key), target));
        }
        owed
    }

    async fn at(&self, moment: Duration) {
        sleep_until(self.began + moment).await;
    }

    /// Let everything come to its end, and compare what is stored with the case.
    async fn finish(self: &Arc<Self>) -> Result<Report> {
        self.tasks.close();
        let settles = async {
            // Every shard has moved and every worker is done once these are. The
            // requests that are under way are among them.
            self.tasks.wait().await;
            *self.faults.lock().unwrap() = Faults::default();
            loop {
                let mut owed = Vec::new();
                for shard in 0..SHARDS {
                    owed.extend(self.owed(ShardId(shard)).await);
                }
                if owed.is_empty() {
                    return;
                }
                sleep(STEP).await;
            }
        };
        // A child's work waits for its start, and each can meet some faults and
        // the doubling waits after them.
        let settled = timeout(Duration::from_secs(1_200), settles).await;
        {
            let wrongs = self.wrongs.lock().unwrap();
            ensure!(wrongs.is_empty(), "{}", wrongs.join("\n"));
        }
        ensure!(settled.is_ok(), "work is left in the outbox");
        // Work that is done twice would be done again by now.
        sleep(ANSWER_WITHIN).await;
        self.tasks.wait().await;
        self.arrived_once().await?;
        self.wrote_only_as_owners()?;
        self.asked_no_more_once_answered()?;
        let tries = self.tries.lock().unwrap();
        let mut report = Report {
            tries: tries.len(),
            ..Report::default()
        };
        let mut done = BTreeSet::new();
        for attempt in &*tries {
            let (Some((receiver, _)), Some(outcome)) = (attempt.receiver, &attempt.outcome) else {
                continue;
            };
            report.repeated += usize::from(done.contains(&attempt.key));
            match outcome {
                OutboundDeliveryOutcome::Retryable if receiver < self.older => report.unread += 1,
                OutboundDeliveryOutcome::NotOwner => report.refused += 1,
                OutboundDeliveryOutcome::Applied { .. } => {
                    done.insert(attempt.key);
                }
                _ => {}
            }
        }
        Ok(report)
    }

    /// Each piece of work of the case is once in the history of its receiver,
    /// and its outcome once in that of its sender.
    async fn arrived_once(&self) -> Result<()> {
        use HistoryEventKind as Kind;
        let runs = self
            .store
            .list_runs_for_namespace(self.starts[0].namespace_id)
            .await?;
        ensure!(runs.len() == self.case.runs.len(), "runs: {runs:?}");
        for (index, run) in self.case.runs.iter().enumerate() {
            let history = self.history(index).await;
            let state = self.state(index).await.context("the run is stored")?;
            let outbound = state.outbound.as_ref();
            let gate = outbound.and_then(|outbound| outbound.child_gate.as_ref());
            // Its worker gets no task before that, so this child would wait for
            // ever. A child without work of its own shows it nowhere else.
            ensure!(
                !state.is_open() || gate.is_none_or(|gate| gate.released),
                "run {index} was never released"
            );
            let once = |what: &str, is: &dyn Fn(&Kind) -> bool| {
                let times = history.iter().filter(|event| is(&event.kind)).count();
                ensure!(times == 1, "run {index} has {times} times: {what}");
                anyhow::Ok(())
            };
            once("its start", &|event| {
                matches!(
                    event,
                    Kind::WorkflowExecutionStarted { .. }
                        | Kind::WorkflowExecutionStartedV2 { .. }
                        | Kind::WorkflowExecutionStartedV3 { .. }
                )
            })?;
            for (child, start) in self.starts.iter().enumerate() {
                if self.case.runs[child].parent != Some(index) {
                    continue;
                }
                let id = &start.workflow_id;
                once(&format!("child {child} started"), &|event| {
                    matches!(event, Kind::ChildWorkflowExecutionStarted { child_workflow_id, .. }
                        if child_workflow_id == id)
                })?;
                match self.case.runs[child].ends {
                    None => {}
                    Some(End::Completes) => once(&format!("child {child} completed"), &|event| {
                        matches!(event, Kind::ChildWorkflowExecutionCompleted { child_workflow_id, .. }
                            if child_workflow_id == id)
                    })?,
                    Some(End::Terminated) => once(&format!("child {child} ended"), &|event| {
                        matches!(event,
                            Kind::ChildWorkflowExecutionTerminated { child_workflow_id, .. }
                            | Kind::ChildWorkflowExecutionTerminatedV2 { child_workflow_id, .. }
                            if child_workflow_id == id)
                    })?,
                }
            }
            for (nth, &target) in run.signals.iter().enumerate() {
                let name = signal_name(index, nth);
                let sent = history.iter().find_map(|event| match &event.kind {
                    Kind::SignalExternalWorkflowExecutionInitiated { signal_name, .. }
                        if *signal_name == name =>
                    {
                        Some(event.event_id)
                    }
                    _ => None,
                });
                let sent = sent.with_context(|| format!("run {index} never sent {name}"))?;
                once(&format!("{name} delivered"), &|event| {
                    matches!(event,
                        Kind::ExternalWorkflowExecutionSignaled { initiated_event_id, .. }
                        | Kind::ExternalWorkflowExecutionSignaledV2 { initiated_event_id, .. }
                        if *initiated_event_id == sent)
                })?;
                let arrived = self
                    .count(target, |event| {
                        matches!(event, Kind::WorkflowExecutionSignaled { signal_name, .. }
                            if *signal_name == name)
                    })
                    .await;
                ensure!(arrived == 1, "run {target} got {name} {arrived} times");
            }
            if let Some((target, _)) = run.cancel {
                once("its cancel delivered", &|event| {
                    matches!(event, Kind::ExternalWorkflowExecutionCancelRequested { .. })
                })?;
                let arrived = self.count(target, asks_to_cancel).await;
                ensure!(arrived == 1, "run {target} was cancelled {arrived} times");
            }
            let refused = history.iter().find(|event| {
                matches!(
                    event.kind,
                    Kind::StartChildWorkflowExecutionFailed { .. }
                        | Kind::SignalExternalWorkflowExecutionFailed { .. }
                        | Kind::SignalExternalWorkflowExecutionFailedV2 { .. }
                        | Kind::RequestCancelExternalWorkflowExecutionFailed { .. }
                        | Kind::RequestCancelExternalWorkflowExecutionFailedV2 { .. }
                )
            });
            ensure!(refused.is_none(), "run {index} was refused: {refused:?}");
        }
        Ok(())
    }

    /// Nothing was written under a lease after it had been given up.
    fn wrote_only_as_owners(&self) -> Result<()> {
        for (lease, written) in &*self.given_up.lock().unwrap() {
            for (node, before) in self.nodes.iter().zip(written) {
                let repo = node.repo();
                let writes = repo.writes.lock().unwrap();
                let late = writes[*before..]
                    .iter()
                    .find(|(_, leases)| leases.contains(lease));
                ensure!(
                    late.is_none(),
                    "{} wrote {late:?} under {lease:?}",
                    node.owner_identity()
                );
            }
        }
        Ok(())
    }

    /// The first request from a node of this release that nothing disturbed, to
    /// a node of this release that served the shard, settled the work.
    ///
    /// Settled means applied, with one exception. An operator can end a child
    /// before its parent has released it. Once the parent has recorded that end, it
    /// owes no release any more, and the owner refuses one that is still on its
    /// way as obsolete. The exception holds for no other work and no other answer,
    /// and not for a child that is still open or whose end its parent doesn't know.
    fn asked_no_more_once_answered(&self) -> Result<()> {
        let tries = self.tries.lock().unwrap();
        let applied = |attempt: &Try| {
            matches!(
                attempt.outcome,
                Some(OutboundDeliveryOutcome::Applied { .. })
            )
        };
        let mut settled = BTreeSet::new();
        for attempt in &*tries {
            ensure!(
                !settled.contains(&attempt.key),
                "asked again for settled work: {attempt:?}"
            );
            let newer = attempt.sender >= self.older
                && attempt
                    .receiver
                    .is_some_and(|(node, serves)| serves && node >= self.older);
            if newer && attempt.fault == Fault::None {
                // If an earlier request came late and did the work, the owner
                // refuses this one, and the sender finds what was done.
                let done_before = || {
                    let mut earlier = tries.iter().filter(|t| t.began < attempt.began);
                    earlier.any(|t| t.key == attempt.key && applied(t))
                };
                let nothing_to_release = attempt.ended_unreleased
                    && matches!(attempt.outcome, Some(OutboundDeliveryOutcome::Obsolete));
                ensure!(
                    applied(attempt) || done_before() || nothing_to_release,
                    "a serving node refused {attempt:?}"
                );
                settled.insert(attempt.key);
            }
        }
        Ok(())
    }

    /// When work for the shard was first applied by its newer owner.
    fn first_applied(&self, shard: ShardId) -> Duration {
        let tries = self.tries.lock().unwrap();
        let first = tries.iter().find(|attempt| {
            attempt.to == shard
                && attempt.receiver.is_some_and(|(node, _)| node >= self.older)
                && matches!(
                    attempt.outcome,
                    Some(OutboundDeliveryOutcome::Applied { .. })
                )
        });
        first.expect("the work was applied").began - self.began
    }
}

fn asks_to_cancel(event: &HistoryEventKind) -> bool {
    matches!(
        event,
        HistoryEventKind::WorkflowExecutionCancelRequested { .. }
    )
}

/// How much happened in a case.
#[derive(Clone, Copy, Debug, Default)]
struct Report {
    tries: usize,
    /// Answers of an owner that couldn't read what the sender had stored.
    unread: usize,
    /// Answers of a node that didn't serve the shard yet.
    refused: usize,
    /// Requests for work that had been done before.
    repeated: usize,
}

fn paused() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .start_paused(true)
        .build()
        .unwrap()
}

fn tenths(tenths: std::ops::RangeInclusive<u64>) -> impl Strategy<Value = Duration> {
    tenths.prop_map(|tenths| STEP * u32::try_from(tenths).unwrap())
}

prop_compose! {
    /// Early or late, so that most cases have shards on both releases for a
    /// while.
    fn moves()(
        from in 0..2usize,
        to in 0..2usize,
        at in prop_oneof![tenths(0..=50), tenths(100..=200)],
        gap in tenths(0..=30),
        recovers in tenths(0..=200),
        // The next look can be two seconds away, and take two more.
        seen in tenths(0..=40),
    ) -> Move {
        Move { from, to, at, gap, recovers, seen }
    }
}

fn faults() -> impl Strategy<Value = Fault> {
    prop_oneof![
        3 => Just(Fault::None),
        1 => Just(Fault::LostRequest),
        3 => Just(Fault::LostAnswer),
        1 => Just(Fault::NotOwner),
        1 => Just(Fault::Silent),
        2 => tenths(1..=50).prop_map(Fault::Late),
        4 => tenths(50..=100).prop_map(Fault::Late),
    ]
}

prop_compose! {
    /// A run and the runs that it names, still as places in the list of those
    /// that it may name.
    fn runs()(
        home in 0..SHARDS,
        parent in proptest::option::of(any::<Index>()),
        overridden in proptest::bool::weighted(0.3),
        works_at in prop_oneof![3 => tenths(0..=100), 1 => tenths(100..=250)],
        signals in proptest::collection::vec(any::<Index>(), 0..=2),
        cancel in proptest::option::of((any::<Index>(), any::<bool>())),
        ends in proptest::option::weighted(
            0.8,
            prop_oneof![Just(End::Completes), Just(End::Terminated)],
        ),
        state in proptest::bool::weighted(0.6),
        history in proptest::bool::weighted(0.6),
    ) -> (Run, Option<Index>, Vec<Index>, Option<(Index, bool)>) {
        let unreadable = Unreadable { state, history };
        let run = Run { home, overridden, works_at, ends, unreadable, ..Run::default() };
        (run, parent, signals, cancel)
    }
}

/// Signals and cancels go to runs that no other run starts, because those are
/// there from the beginning. A node sends eight pieces of a shard at once, so a
/// case has no more: a ninth would wait for a request that hangs.
fn cases() -> impl Strategy<Value = Case> {
    const PIECES: usize = 8;
    let runs = proptest::collection::vec(runs(), 2..=6);
    let moves = proptest::collection::vec(moves(), SHARDS as usize);
    let faults = proptest::collection::vec(faults(), 0..=4);
    let faults = proptest::collection::vec(faults, 0..=2 * PIECES);
    (runs, moves, faults).prop_map(|(drawn, moves, faults)| {
        let mut runs: Vec<Run> = drawn.iter().map(|(run, ..)| run.clone()).collect();
        let mut pieces = 0;
        for (index, (_, parent, ..)) in drawn.iter().enumerate().skip(1) {
            runs[index].parent = parent.map(|parent| parent.index(index));
            pieces += usize::from(runs[index].parent.is_some());
        }
        let there: Vec<_> = (0..runs.len())
            .filter(|&index| runs[index].parent.is_none())
            .collect();
        let mut cancelled = BTreeSet::new();
        for (index, (_, _, signals, cancel)) in drawn.iter().enumerate() {
            let target = |place: &Index| Some(*place.get(&there)).filter(|to| *to != index);
            let room = PIECES - pieces;
            runs[index].signals = signals.iter().filter_map(target).take(room).collect();
            pieces += runs[index].signals.len();
            let cancel = cancel.and_then(|(place, reason)| Some((target(&place)?, reason)));
            runs[index].cancel = cancel.filter(|(to, _)| pieces < PIECES && cancelled.insert(*to));
            pieces += usize::from(runs[index].cancel.is_some());
        }
        for index in 0..runs.len() {
            let works = runs.iter().any(|run| run.parent == Some(index))
                || !runs[index].signals.is_empty()
                || runs[index].cancel.is_some();
            if works || runs[index].parent.is_none() {
                runs[index].ends = None;
            }
        }
        Case {
            runs,
            moves,
            faults,
        }
    })
}

// Feature: online-upgrades, Property 7: Work between shards is late, and never lost or doubled
#[test]
fn work_between_shards_is_late_and_never_lost_or_doubled() {
    let reports = Mutex::new(Vec::new());
    let mut runner = TestRunner::new(ProptestConfig {
        max_shrink_iters: 600,
        source_file: Some(file!()),
        ..ProptestConfig::with_cases(256)
    });
    let ran = runner.run(&cases(), |case| {
        let report = paused().block_on(async {
            let world = World::begin(case).await;
            world.finish().await
        });
        let report = report.map_err(|wrong| TestCaseError::fail(format!("{wrong:#}")))?;
        reports.lock().unwrap().push(report);
        Ok(())
    });
    if let Err(TestError::Fail(wrong, case)) = ran {
        panic!("{wrong}\n{case:#?}");
    }
    ran.unwrap();
    let reports = reports.into_inner().unwrap();
    let sum = |count: fn(&Report) -> usize| reports.iter().map(count).sum::<usize>();
    let met = [
        sum(|report| report.tries),
        sum(|report| report.unread),
        sum(|report| report.refused),
        sum(|report| report.repeated),
    ];
    // The cases must meet what they are about.
    assert!(met.iter().all(|&count| count > 0), "{met:?}");
}

const SENDER: ShardId = ShardId(0);
const RECEIVER: ShardId = ShardId(1);

fn seconds(seconds: u64) -> Duration {
    Duration::from_secs(seconds)
}

/// The two shards of the named cases, which go to two nodes. Each new owner
/// serves at once, and is seen two seconds after its move.
fn moves_at(sender: u64, receiver: u64) -> Vec<Move> {
    let at = |to, at| Move {
        to,
        at: seconds(at),
        seen: seconds(2),
        ..Move::default()
    };
    vec![at(0, sender), at(1, receiver), at(0, 0), at(0, 0)]
}

#[tokio::test(start_paused = true)]
async fn an_old_sender_that_cannot_read_the_answer_starts_one_child() {
    let parent = Run {
        home: SENDER.0,
        works_at: seconds(10),
        ..Run::default()
    };
    let child = Run {
        home: RECEIVER.0,
        parent: Some(0),
        unreadable: Unreadable {
            state: true,
            history: true,
        },
        ..Run::default()
    };
    let case = Case {
        runs: vec![parent, child],
        moves: moves_at(40, 1),
        faults: Vec::new(),
    };
    let world = World::begin(case).await;
    let started = |event: &HistoryEventKind| {
        matches!(
            event,
            HistoryEventKind::ChildWorkflowExecutionStarted { .. }
        )
    };
    world.at(seconds(11)).await;
    let child = world.run_key(1).await.expect("the child has started");
    assert_eq!(world.count(0, started).await, 0);
    world.at(seconds(39)).await;
    assert_eq!(world.count(0, started).await, 0);
    world.at(seconds(41)).await;
    assert_eq!(world.count(0, started).await, 1);
    world.finish().await.unwrap();
    assert_eq!(world.run_key(1).await, Some(child));
}

/// One signal from a run of this release to one on an older node.
fn unread_signal(moves: Vec<Move>) -> Case {
    let sender = Run {
        home: SENDER.0,
        works_at: seconds(10),
        signals: vec![1],
        unreadable: Unreadable {
            state: true,
            history: true,
        },
        ..Run::default()
    };
    let receiver = Run {
        home: RECEIVER.0,
        ..Run::default()
    };
    Case {
        runs: vec![sender, receiver],
        moves,
        faults: Vec::new(),
    }
}

fn is_signal(event: &HistoryEventKind) -> bool {
    matches!(event, HistoryEventKind::WorkflowExecutionSignaled { .. })
}

#[tokio::test(start_paused = true)]
async fn an_old_receiver_that_cannot_read_the_sender_waits_for_the_move() {
    let world = World::begin(unread_signal(moves_at(1, 50))).await;
    world.at(seconds(49)).await;
    assert_eq!(world.count(1, is_signal).await, 0);
    let report = world.finish().await.unwrap();
    assert!(report.unread > 3, "{report:?}");
    let applied = world.first_applied(RECEIVER);
    assert!(
        applied > seconds(50) && applied <= seconds(55),
        "{applied:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn a_shard_that_recovers_for_twenty_seconds_gets_its_work_once() {
    let mut moves = moves_at(1, 50);
    moves[RECEIVER.0 as usize].recovers = seconds(20);
    let world = World::begin(unread_signal(moves)).await;
    world.at(seconds(69)).await;
    assert_eq!(world.count(1, is_signal).await, 0);
    let report = world.finish().await.unwrap();
    assert!(report.refused > 2, "{report:?}");
    // The waits double from the first try after the move, so the work waits
    // about as long again as the recovery took.
    let applied = world.first_applied(RECEIVER);
    assert!(
        applied >= seconds(70) && applied <= seconds(95),
        "{applied:?}"
    );
}

/// The request to release the child is on its way when an operator ends the
/// child. The parent records that end first, so the request finds nothing that is
/// owed. The child must end once, without a task for its worker, and nothing may
/// stay behind.
#[tokio::test(start_paused = true)]
async fn a_child_that_an_operator_ends_before_its_release_ends_once() {
    let parent = Run {
        home: SENDER.0,
        works_at: seconds(10),
        ..Run::default()
    };
    let child = Run {
        home: RECEIVER.0,
        parent: Some(0),
        works_at: seconds(11),
        ends: Some(End::Terminated),
        ..Run::default()
    };
    let case = Case {
        runs: vec![parent, child],
        moves: moves_at(1, 2),
        // The start meets nothing, and the release comes three seconds late.
        faults: vec![Vec::new(), vec![Fault::Late(seconds(3))]],
    };
    let world = World::begin(case).await;
    world.finish().await.unwrap();
    let tries = world.tries.lock().unwrap().clone();
    let releases: Vec<_> = tries
        .iter()
        .filter(|attempt| {
            matches!(attempt.key, Key::Operation(key) if key.kind == OperationKind::ChildRelease)
        })
        .collect();
    assert!(
        matches!(
            releases[..],
            [Try {
                outcome: Some(OutboundDeliveryOutcome::Obsolete),
                ended_unreleased: true,
                ..
            }]
        ),
        "{releases:?}"
    );
    let offered = world.count(1, |event| {
        matches!(event, HistoryEventKind::WorkflowTaskScheduled { .. })
    });
    assert_eq!(offered.await, 0);
}

/// The first request arrives when the sender has given it up and has sent
/// another, so the receiver gets both while the sender still waits.
#[tokio::test(start_paused = true)]
async fn a_signal_that_arrives_twice_is_taken_once() {
    let mut case = unread_signal(moves_at(1, 2));
    case.faults = vec![vec![Fault::Late(seconds(7)), Fault::Late(seconds(3))]];
    let world = World::begin(case).await;
    world.at(seconds(16)).await;
    assert_eq!(world.count(1, is_signal).await, 0);
    let report = world.finish().await.unwrap();
    assert_eq!((report.tries, report.repeated), (2, 1), "{report:?}");
}

/// 0.9.1's own decoders say here whether the older receiver can read the
/// request. In a form that it can read, the cancel arrives at once.
#[tokio::test(start_paused = true)]
async fn a_cancel_with_a_reason_reaches_an_old_receiver_once() {
    let mut case = unread_signal(moves_at(1, 50));
    case.runs[0].signals.clear();
    case.runs[0].cancel = Some((1, true));
    let world = World::begin_with(case, || OlderReader::Decoders).await;
    world.at(seconds(49)).await;
    let sender = world.run_key(0).await.unwrap();
    let history = world.history(0).await;
    let sent = history.iter().find(|event| {
        matches!(
            event.kind,
            HistoryEventKind::RequestCancelExternalWorkflowExecutionInitiatedWithReason { .. }
        )
    });
    let sent = sent.expect("the request is stored").event_id;
    let batch = world.store.read_history_batch(sender, sent).await.unwrap();
    let stored = codec::encode_history_events(&batch).unwrap();
    let readable = previous_release::decode_history_events(sender, &stored).is_ok();
    assert_eq!(
        world.count(1, asks_to_cancel).await,
        usize::from(readable),
        "0.9.1 reads the request: {readable}"
    );
    world.finish().await.unwrap();
}
