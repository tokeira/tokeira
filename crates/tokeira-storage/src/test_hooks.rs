//! Per-fixture observation contracts for storage and disposable work hints.
//!
//! Hook implementations own their decisions and records. These contracts expose
//! no way to manufacture a successful store result or edit a transition. Task
//! identity belongs to a scoped future; neither hooks nor counters are installed
//! globally, so independent stacks may share an executor thread.

use std::{
    fmt,
    future::Future,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};

#[cfg(feature = "test-support")]
use std::pin::Pin;

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use tokeira_types::{NamespaceId, QueueKey, RunKey, ShardId, TransitionSeq};

#[cfg(feature = "test-support")]
pub mod activity;
#[cfg(feature = "test-support")]
pub mod repository;

/// One child allocation in a task's ancestry, independent of executor task IDs.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct TaskSegment {
    /// Meaning assigned by the spawning component, such as a lane or a pass.
    pub label: String,
    /// Allocation order within the parent, starting at zero.
    pub ordinal: u64,
}

/// Stable ancestry of a fixture task. Labels must not contain random identifiers.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct TaskKey(pub Vec<TaskSegment>);

impl TaskKey {
    /// Start a separately owned task tree with a caller-chosen logical name.
    pub fn root(label: impl Into<String>) -> Self {
        Self(vec![TaskSegment {
            label: label.into(),
            ordinal: 0,
        }])
    }
}

/// Allocation state shared only by scopes belonging to one logical task.
#[derive(Clone, Debug)]
pub struct TaskIdentity {
    inner: Arc<TaskIdentityInner>,
    // An explicit missing submitter must survive the lane hop: falling back to
    // the lane's construction key would turn missing evidence into internal work.
    origin: Option<Option<TaskKey>>,
    reads: Option<Arc<std::sync::Mutex<Vec<ReadVersion>>>>,
}

#[derive(Debug)]
struct TaskIdentityInner {
    key: TaskKey,
    tree: Arc<()>,
    children: AtomicU64,
    operations: AtomicU64,
    hints: AtomicU64,
}

tokio::task_local! {
    // Tokio stores the value in the scoped future and restores the previous
    // scope after each poll. This key carries identity, never a hook instance.
    static TASK_IDENTITY: TaskIdentity;
}

fn next(counter: &AtomicU64) -> u64 {
    counter
        .try_update(Ordering::Relaxed, Ordering::Relaxed, |value| {
            value.checked_add(1)
        })
        .expect("fixture identity counter exhausted")
}

impl TaskIdentity {
    /// Begin allocation for an explicit task key, without process-wide state.
    pub fn new(key: TaskKey) -> Self {
        Self {
            inner: Arc::new(TaskIdentityInner {
                key,
                tree: Arc::new(()),
                children: AtomicU64::new(0),
                operations: AtomicU64::new(0),
                hints: AtomicU64::new(0),
            }),
            origin: None,
            reads: None,
        }
    }

    /// Identity exposed in operation and hint observations.
    pub fn key(&self) -> &TaskKey {
        &self.inner.key
    }

    /// Start an explicitly named scope belonging to this allocation tree.
    /// Ownership identity is never serialized or used to derive the visible key.
    pub fn with_key(&self, key: TaskKey) -> Self {
        Self {
            inner: Arc::new(TaskIdentityInner {
                key,
                tree: self.inner.tree.clone(),
                children: AtomicU64::new(0),
                operations: AtomicU64::new(0),
                hints: AtomicU64::new(0),
            }),
            origin: self.origin.clone(),
            reads: self.reads.clone(),
        }
    }

    /// Equal visible keys in independent fixtures do not share allocation state.
    pub fn shares_tree(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.inner.tree, &other.inner.tree)
    }

    /// Allocate before spawning. Callers traversing unordered collections must
    /// first establish a stable order; executor polling never allocates keys.
    /// A child owns its work and reads, even when spawned from a lane command.
    pub fn child(&self, label: impl Into<String>) -> Self {
        let mut key = self.inner.key.clone();
        key.0.push(TaskSegment {
            label: label.into(),
            ordinal: next(&self.inner.children),
        });
        let mut child = self.with_key(key);
        // A lane's submitter and a repository's read collector describe only
        // the enclosing operation. Background work has a separate lifetime.
        child.origin = None;
        child.reads = None;
        child
    }

    /// Causal submitter of a lane command, or this task outside a command.
    /// `None` means a lane command arrived without an owned submitter.
    pub fn origin(&self) -> Option<&TaskKey> {
        self.origin
            .as_ref()
            .map_or(Some(self.key()), Option::as_ref)
    }

    /// Reuse this task's counters while attributing work to a lane submitter.
    pub fn with_origin(&self, origin: Option<TaskKey>) -> Self {
        Self {
            inner: self.inner.clone(),
            origin: Some(origin),
            reads: self.reads.clone(),
        }
    }

    /// Allocate a call occurrence within this task, before entering a hook.
    pub fn operation(&self) -> OperationKey {
        OperationKey {
            task: self.inner.key.clone(),
            ordinal: next(&self.inner.operations),
        }
    }

    /// Allocate a hint occurrence without creating gaps in store-call ordinals.
    pub fn hint(&self) -> OperationKey {
        OperationKey {
            task: self.inner.key.clone(),
            ordinal: next(&self.inner.hints),
        }
    }

    /// Poll a future under this identity, preserving identity across migration
    /// between executor threads and restoring an enclosing scope on return.
    pub async fn scope<F: Future>(&self, future: F) -> F::Output {
        TASK_IDENTITY.scope(self.clone(), future).await
    }
}

/// Scope a caller-owned future under an explicit identity chosen by a fixture.
pub async fn in_task<F: Future>(key: TaskKey, future: F) -> F::Output {
    TaskIdentity::new(key).scope(future).await
}

/// The current future's identity, or `None` outside an explicitly owned scope.
/// Store calls reject missing identity; hints report it and still deliver inline.
pub fn current_task() -> Option<TaskIdentity> {
    TASK_IDENTITY.try_with(Clone::clone).ok()
}

/// Poll lane work under its submitter's origin without allocating a task or call.
/// Uninstrumented stacks remain unscoped; their execution needs no task identity.
pub async fn with_origin<F: Future>(origin: Option<TaskKey>, future: F) -> F::Output {
    match current_task() {
        Some(task) => task.with_origin(origin).scope(future).await,
        None => future.await,
    }
}

/// Observe versions inside the backend's existing lock, with one collector per
/// operation. Nested calls restore their enclosing collector after each poll.
#[cfg(feature = "test-support")]
pub(crate) async fn observe_reads<F: Future>(future: F) -> (F::Output, Vec<ReadVersion>) {
    let Some(mut task) = current_task() else {
        return (future.await, Vec::new());
    };
    let reads = Arc::new(std::sync::Mutex::new(Vec::new()));
    task.reads = Some(reads.clone());
    let result = task.scope(future).await;
    let mut versions = reads.lock().expect("read observation lock").clone();
    versions.sort_by_key(|version| (version.run, version.transition_seq));
    versions.dedup();
    (result, versions)
}

/// Capture a run image at the same lock boundary as the backend read. `None`
/// denotes absence, never an unknown version. No collector means no allocation.
#[cfg(feature = "test-support")]
pub(crate) fn record_read(run: RunKey, transition_seq: Option<TransitionSeq>) {
    if let Some(task) = current_task()
        && let Some(reads) = task.reads
    {
        let version = ReadVersion {
            run,
            transition_seq,
        };
        let mut reads = reads.lock().expect("read observation lock");
        if !reads.contains(&version) {
            reads.push(version);
        }
    }
}

/// A call occurrence is local to its task, so unrelated work cannot rename it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct OperationKey {
    /// Calling task's stable ancestry.
    pub task: TaskKey,
    /// Call order within that task, starting at zero.
    pub ordinal: u64,
}

/// Shared names for store arguments and the work announced by a hint.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ResourceKey {
    /// Authoritative workflow run.
    Run(RunKey),
    /// Exact physical task queue, including version routing.
    Queue(QueueKey),
    /// Namespace authority or namespace-scoped scan.
    Namespace(NamespaceId),
    /// Execution or queue home.
    Shard(ShardId),
    /// A row or component whose identity has no common typed key.
    Named {
        /// Stable resource domain, shared by the producer and consumer.
        domain: String,
        /// Canonical key within that domain, excluding mutable payloads.
        key: String,
    },
}

/// Durable authority affected by a write; one operation may affect several.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum WriteDomain {
    /// Workflow or CHASM state, history, and their derived rows.
    RunState,
    /// Ownership leases and fencing metadata.
    Leases,
    /// Projection images, visibility rows, and rollups.
    Projections,
    /// Namespace, routing, worker, or other control-plane state.
    ControlPlane,
}

/// Store access classification independent of the method's return type.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum StoreAccess {
    /// Observation without durable mutation.
    Read,
    /// Write attempt against the listed authority domains.
    Write(Vec<WriteDomain>),
}

/// Entry observation captured before the wrapped store can acquire a lock.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoreCall {
    /// Repository trait, not its implementation type.
    pub repository: String,
    /// Exact trait method.
    pub method: String,
    /// Stable calling identity and occurrence.
    pub key: OperationKey,
    /// Causal task, independent of the task that performs the operation.
    /// Missing lane submitters remain missing, rather than becoming internal work.
    #[serde(default)]
    pub origin: Option<TaskKey>,
    /// Runs this operation intends to write, excluding guards that only read.
    #[serde(default)]
    pub declared_runs: Vec<RunKey>,
    /// False when a backend cannot resolve an opaque write target. A checker
    /// must reject this missing evidence instead of treating it as an empty set.
    #[serde(default)]
    pub participants_known: bool,
    /// Reads and write domains remain visible even when a fault prevents entry.
    pub access: StoreAccess,
    /// Resources named by the arguments; scans name their scope.
    pub resources: Vec<ResourceKey>,
}

impl StoreCall {
    /// Override the run write set when argument resources also include guards.
    pub fn writing(mut self, runs: impl IntoIterator<Item = RunKey>) -> Self {
        self.participants_known = true;
        self.declared_runs = runs.into_iter().collect();
        self.declared_runs.sort();
        self.declared_runs.dedup();
        self
    }
}

/// Opaque write arguments whose participant identities require immutable metadata.
#[cfg(feature = "test-support")]
#[derive(Clone, Debug)]
pub enum RunWriteTarget {
    /// Publication uses the selected manifest, including its original participants.
    Publication(crate::PreparationToken),
    /// Reset writes a successor derived from the base execution's identity.
    Reset {
        /// Read-only base whose namespace and workflow name identify the successor.
        base: RunKey,
        /// Successor's chosen public run ID.
        successor: tokeira_types::RunId,
    },
}

/// A version observed under the same lock as the returned data.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReadVersion {
    /// Run whose state or derived rows were read.
    pub run: RunKey,
    /// Version of the observed image, or absence at that read boundary.
    /// The method distinguishes a current run from a historical projection image.
    pub transition_seq: Option<TransitionSeq>,
}

/// Faults that preserve a successful transition's contents.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum StoreFault {
    /// Refuse before applying, using the backend's serialization-failure result.
    SerializationConflict,
    /// Refuse before applying, using the backend's timeout error.
    TimeoutBeforeApply,
    /// Apply once, then replace the successful reply with a transport error.
    AmbiguousAfterApply,
    /// Return a timeout now, retaining an owned optimistic attempt for later.
    LateLanding,
}

/// A hook may select a fault, but never a replacement successful result.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum StoreDecision {
    /// Call the wrapped store unchanged.
    Apply,
    /// The wrapper validates whether this fault can occur for the method.
    Fault(StoreFault),
}

/// The actual effect, independent of whether the caller received its reply.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum StoreOutcome {
    /// The operation succeeded; reads have no applied runs.
    Applied,
    /// An optimistic or serialization check refused the operation.
    Conflict,
    /// Previously applied work was recognized without applying again.
    Duplicate,
    /// Admission or identity validation refused the operation.
    Refused,
    /// The operation returned an error without a known successful application.
    Error,
}

/// One participant actually written by a successful commit.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AppliedRun {
    /// Authoritative run identity.
    pub run: RunKey,
    /// Sequence committed by this operation, not a later observation.
    pub transition_seq: TransitionSeq,
}

/// Durable request identity returned by a dedupe lookup, rather than inferred
/// from a successful public reply that might refer to a different command.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DedupeReceipt {
    /// Caller-supplied identity persisted with the original transition.
    pub request: String,
    /// Original application, independent of the run's current read version.
    pub applied: AppliedRun,
}

/// Pending activity identity and start state at the returned run version.
#[cfg(feature = "test-support")]
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ActivityImage {
    /// Schedule identity distinguishes reuse of the same public activity ID.
    pub scheduled: i64,
    /// Includes the buffered-start sentinel while a workflow task is running.
    pub started: Option<i64>,
}

/// Activity and workflow-task projections of a returned state, without a history read.
#[cfg(feature = "test-support")]
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ActivityRunImage {
    /// Pending activities ordered by public ID, independent of host iteration.
    pub pending: std::collections::BTreeMap<String, ActivityImage>,
    /// Assigned plus buffered events; buffering must not hide a partial effect.
    pub events: i64,
    /// Pending workflow task's schedule identity, if one exists.
    pub workflow_task: Option<i64>,
}

/// Public fields from the exact returned image, used to bind transaction roles.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunImage {
    /// Identity and version of this image.
    pub applied: AppliedRun,
    /// Namespace scoping the workflow name.
    pub namespace: NamespaceId,
    /// Public workflow name, independent of a particular execution.
    pub workflow: String,
    /// Public execution identifier.
    pub run_id: tokeira_types::RunId,
    /// Status at this version, never a later load.
    pub status: tokeira_types::ExecutionStatus,
    /// Reset successor recorded on the base execution.
    pub reset_run_id: Option<tokeira_types::RunId>,
    /// Accepted signals, including signal-with-start's initial signal.
    pub signal_count: u64,
    /// Absent in older traces; a contract needing this evidence must fail closed.
    #[cfg(feature = "test-support")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub activity: Option<ActivityRunImage>,
}

/// Completion recorded before control returns to the caller.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoreCompletion {
    /// Actual effect, including an application whose reply was lost.
    pub outcome: StoreOutcome,
    /// Every applied participant of an atomic multi-run operation.
    pub applied_runs: Vec<AppliedRun>,
    /// Public role metadata captured from returned states; no additional read.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub run_images: Vec<RunImage>,
    /// Intended participants, independent of refusal, deduplication or partial effects.
    #[serde(default)]
    pub declared_runs: Vec<RunKey>,
    /// False when a backend cannot resolve an opaque write target. A checker
    /// must reject this missing evidence instead of treating it as an empty set.
    #[serde(default)]
    pub participants_known: bool,
    /// Versions observed by reads; these never come from a follow-up load.
    #[serde(default)]
    pub read_versions: Vec<ReadVersion>,
    /// Previously applied requests actually found by a lookup.
    #[serde(default)]
    pub deduplicated: Vec<DedupeReceipt>,
    /// Injected fault, if the requested fault was valid for the operation.
    pub fault: Option<StoreFault>,
    /// Error returned to the caller; may accompany an applied effect.
    pub returned_error: Option<String>,
}

/// An unpolled, owned attempt. It contains no backend lock or borrowed caller data.
/// Dropping it before polling guarantees that the timed-out write never lands.
#[cfg(feature = "test-support")]
pub struct HeldAttempt(Pin<Box<dyn Future<Output = StoreCompletion> + Send + 'static>>);

#[cfg(feature = "test-support")]
impl fmt::Debug for HeldAttempt {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HeldAttempt").finish_non_exhaustive()
    }
}

#[cfg(feature = "test-support")]
impl HeldAttempt {
    /// Own a backend attempt whose effect is fixed by arguments and an OCC check.
    pub fn new(future: impl Future<Output = StoreCompletion> + Send + 'static) -> Self {
        Self(Box::pin(future))
    }

    /// Poll once selected by the scheduler, inside the fixture's task ownership.
    pub async fn run(self) -> StoreCompletion {
        self.0.await
    }
}

/// Per-stack storage intervention. Entry may park; completion must not park.
#[async_trait]
pub trait StoreHook: Send + Sync + fmt::Debug {
    /// Accept ownership of a validated late attempt without polling it. Returning
    /// false refuses the fault as invalid input. Existing hooks retain no work.
    #[cfg(feature = "test-support")]
    fn hold(&self, _call: &StoreCall, _attempt: HeldAttempt) -> bool {
        false
    }

    /// Optional poll/wake accounting shared with the manual task owner. Merely
    /// recording calls does not change how the executor polls fixture work.
    #[cfg(feature = "test-support")]
    fn activity(&self) -> Option<activity::TaskActivity> {
        None
    }

    /// Runs before touching the store. Implementations must not retain a store
    /// lock while waiting for a selection or another task's progress.
    async fn before(&self, call: &StoreCall) -> StoreDecision;

    /// Observe the actual result before the calling task continues.
    fn after(&self, call: &StoreCall, completion: &StoreCompletion);

    /// Observe an inherently synchronous method. It cannot park or take a fault.
    fn synchronous(&self, call: &StoreCall, completion: &StoreCompletion);
}

/// How a consumer re-discovers work when a notification is lost.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Rediscovery {
    /// A steady-state pass consults durable authority again.
    Pass(String),
    /// A bounded wait or its next poll rechecks independently of the hint.
    /// The name must say "next poll" when timeout returns without rechecking;
    /// that recovery depends on the caller polling again.
    Recheck(String),
    /// Recovery exists, but only on acquisition rather than in a steady stack.
    AcquisitionOnly(String),
}

/// A disposable notification and the durable work it announces.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Hint {
    /// Stable semantic kind, independent of the Tokio channel implementation.
    pub kind: String,
    /// Component, queue, run, or home receiving the notification.
    pub recipient: ResourceKey,
    /// Durable rows or deadline keys known at the sending site.
    pub work: Vec<ResourceKey>,
    /// Task making the original send, retained even for delayed delivery.
    pub task: Option<TaskKey>,
    /// Send order within the task, independent of store-call occurrences.
    /// Missing together with `task` when the sender has no scoped identity.
    pub occurrence: Option<u64>,
    /// Recovery obligation exposed to a fixture's progress checks.
    pub rediscovery: Rediscovery,
}

impl Hint {
    /// Describe a send in the current task without inventing identity when a
    /// caller has not installed a scope. The send seam preserves such sends.
    pub fn new(
        kind: impl Into<String>,
        recipient: ResourceKey,
        work: Vec<ResourceKey>,
        rediscovery: Rediscovery,
    ) -> Self {
        let key = current_task().map(|task| task.hint());
        Self {
            kind: kind.into(),
            recipient,
            work,
            task: key.as_ref().map(|key| key.task.clone()),
            occurrence: key.map(|key| key.ordinal),
            rediscovery,
        }
    }
}

/// An owned, single-use original send. Dropping it discards only the hint.
pub struct HintDelivery(Box<dyn FnOnce() + Send + 'static>);

impl fmt::Debug for HintDelivery {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HintDelivery").finish_non_exhaustive()
    }
}

impl HintDelivery {
    /// Capture only the original send and its owned arguments. A delayed
    /// delivery must not retain the sender's enclosing lock guard.
    pub fn new(send: impl FnOnce() + Send + 'static) -> Self {
        Self(Box::new(send))
    }

    /// Perform the original send now. Ownership prevents duplicate delivery.
    pub fn deliver(self) {
        (self.0)();
    }
}

/// Per-stack, nonblocking delivery decision. Sending sites may hold locks.
pub trait HintGate: Send + Sync + fmt::Debug {
    /// Deliver inline, retain for later release, or drop `delivery`. Never wait
    /// for another task: only storage entry points may park their callers.
    /// An unkeyed hint has already been sent inline, and its delivery is inert,
    /// unless the gate takes those too.
    fn send(&self, hint: Hint, delivery: HintDelivery);

    /// Whether the gate decides about unkeyed hints too. Only a stack that is
    /// built by hand gives its tasks keys. A gate for any other one, which has
    /// to delay or drop hints there, answers `true`. It can't tell two hints of
    /// one kind apart by who sent them.
    fn takes_unkeyed(&self) -> bool {
        false
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Mutex, atomic::AtomicBool};

    #[derive(Debug, Default)]
    struct RetainingGate(Mutex<Vec<(Hint, HintDelivery)>>);

    impl HintGate for RetainingGate {
        fn send(&self, hint: Hint, delivery: HintDelivery) {
            self.0.lock().unwrap().push((hint, delivery));
        }
    }

    fn hint() -> Hint {
        Hint {
            kind: "history".into(),
            recipient: ResourceKey::Named {
                domain: "component".into(),
                key: "history waiters".into(),
            },
            work: Vec::new(),
            task: Some(TaskKey::root("request")),
            occurrence: Some(0),
            rediscovery: Rediscovery::Recheck("history poll".into()),
        }
    }

    #[tokio::test]
    async fn send_seam_preserves_unkeyed_delivery_and_separate_occurrences() {
        let gate = RetainingGate::default();
        let sent = Arc::new(AtomicU64::new(0));
        let describe = || {
            Hint::new(
                "test",
                ResourceKey::Named {
                    domain: "test".into(),
                    key: "queue".into(),
                },
                vec![],
                Rediscovery::Recheck("poll".into()),
            )
        };
        crate::send_hint!(
            Some(&gate),
            describe(),
            {
                let sent = sent.clone();
                move || {
                    sent.fetch_add(1, Ordering::Relaxed);
                }
            },
            {
                sent.fetch_add(1, Ordering::Relaxed);
            }
        );
        assert_eq!(sent.load(Ordering::Relaxed), 1);
        let (hint, delivery) = gate.0.lock().unwrap().pop().unwrap();
        assert_eq!((hint.task, hint.occurrence), (None, None));
        delivery.deliver();
        assert_eq!(sent.load(Ordering::Relaxed), 1);

        in_task(TaskKey::root("caller"), async {
            let task = current_task().unwrap();
            assert_eq!(task.operation().ordinal, 0);
            for occurrence in 0..2 {
                crate::send_hint!(
                    Some(&gate),
                    describe(),
                    {
                        let sent = sent.clone();
                        move || {
                            sent.fetch_add(1, Ordering::Relaxed);
                        }
                    },
                    {
                        sent.fetch_add(1, Ordering::Relaxed);
                    }
                );
                let (hint, delivery) = gate.0.lock().unwrap().pop().unwrap();
                assert_eq!(hint.task.as_ref(), Some(task.key()));
                assert_eq!(hint.occurrence, Some(occurrence));
                if occurrence == 0 {
                    delivery.deliver();
                }
            }
            assert_eq!(task.operation().ordinal, 1);
        })
        .await;
        assert_eq!(sent.load(Ordering::Relaxed), 2);
    }

    #[test]
    fn a_gate_that_takes_unkeyed_hints_decides_about_them() {
        #[derive(Debug, Default)]
        struct TakesAll(RetainingGate);

        impl HintGate for TakesAll {
            fn send(&self, hint: Hint, delivery: HintDelivery) {
                self.0.send(hint, delivery);
            }

            fn takes_unkeyed(&self) -> bool {
                true
            }
        }

        let gate = TakesAll::default();
        let sent = Arc::new(AtomicU64::new(0));
        let deliver = {
            let sent = Arc::clone(&sent);
            move || {
                sent.fetch_add(1, Ordering::Relaxed);
            }
        };
        let unkeyed = Hint {
            task: None,
            occurrence: None,
            ..hint()
        };
        crate::send_hint!(Some(&gate), unkeyed, deliver, {
            sent.fetch_add(1, Ordering::Relaxed);
        });
        assert_eq!(sent.load(Ordering::Relaxed), 0);
        let (_, delivery) = gate.0.0.lock().unwrap().pop().unwrap();
        delivery.deliver();
        assert_eq!(sent.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn absent_gate_does_not_build_description_or_callback() {
        let gate: Option<&dyn HintGate> = None;
        let sent = AtomicBool::new(false);
        let evaluated = AtomicBool::new(false);
        crate::send_hint!(
            gate,
            {
                evaluated.store(true, Ordering::Relaxed);
                hint()
            },
            {
                evaluated.store(true, Ordering::Relaxed);
                || {}
            },
            sent.store(true, Ordering::Relaxed)
        );
        assert!(sent.load(Ordering::Relaxed));
    }
    #[tokio::test]
    async fn task_scopes_restore_parents_and_allocate_independent_children() {
        let first = TaskIdentity::new(TaskKey::root("fixture"));
        let second = TaskIdentity::new(TaskKey::root("fixture"));
        assert_eq!(first.child("lane").key(), second.child("lane").key());
        assert!(current_task().is_none());
        first
            .scope(async {
                let child = first.child("pass");
                child
                    .scope(async {
                        assert_eq!(current_task().unwrap().key(), child.key());
                        assert_eq!(child.operation().ordinal, 0);
                        assert_eq!(child.operation().ordinal, 1);
                    })
                    .await;
                assert_eq!(current_task().unwrap().key(), first.key());
                assert_eq!(first.operation().ordinal, 0);
            })
            .await;
        assert!(current_task().is_none());
    }

    #[test]
    fn retained_delivery_runs_once_on_release_and_dropped_delivery_never_runs() {
        let gate = RetainingGate::default();
        let delivered = Arc::new(AtomicBool::new(false));
        let observed = delivered.clone();
        gate.send(
            hint(),
            HintDelivery::new(move || observed.store(true, Ordering::Relaxed)),
        );
        assert!(!delivered.load(Ordering::Relaxed));
        let (recorded, delivery) = gate.0.lock().unwrap().pop().unwrap();
        assert_eq!(recorded, hint());
        delivery.deliver();
        assert!(delivered.load(Ordering::Relaxed));

        let dropped = Arc::new(AtomicBool::new(false));
        let observed = dropped.clone();
        gate.send(
            hint(),
            HintDelivery::new(move || observed.store(true, Ordering::Relaxed)),
        );
        drop(gate.0.lock().unwrap().pop().unwrap());
        assert!(!dropped.load(Ordering::Relaxed));
    }
}
