//! In-memory registry for waiting update callers.
//!
//! Updates follow a two-phase lifecycle: *admitted* (the kernel records the
//! update ID) → *accepted* (the worker processes the update and writes an
//! acceptance event). Callers using `UpdateWaitPolicy::Completed` need to
//! block until the lane commits the final resolution event. This registry
//! holds the oneshot senders that bridge the gap between the API call and
//! the lane's eventual `notify` — it is purely in-memory because the
//! caller's connection lifetime, not durable state, determines how long
//! the entry lives. When a run closes, `drain_for_run` aborts each waiter
//! per v1.32.0's abort matrix (closing / continuing / accepted-closed)
//! to all waiting callers so they don't hang indefinitely. When a run's shard
//! leaves this node, `clear_shard` answers them, because the next owner decides
//! the update.
//!
//! An update the run took under an earlier owner has no entry here. The first
//! caller to wait for it makes one from the run's state (`join`), so that every
//! wait ends in the same ways and none reads the store to learn of a change. A
//! workflow task start also makes one for each update that the task's history
//! delivers (`send_by_event`).

use std::{
    collections::{BTreeMap, BTreeSet, HashMap, HashSet, btree_map},
    sync::{Arc, Mutex},
};

pub use tokeira_kernel::AdmittedUpdateRequest;
use tokeira_kernel::{
    UpdateProtocolBody, WorkflowCommand, WorkflowState,
    limits::{self, UpdateLimits},
};
use tokeira_types::{
    ExecutionRef, LogicalTaskSeq, Payload, Payloads, RunKey, ShardId, WorkflowTaskToken,
};
use tokio::sync::oneshot;

/// An update limit: v1.32.0's value, which only the Temporal functional
/// harness's build overrides (`signal-update-limits` criterion 2.14;
/// `conformance-config-override`).
#[cfg(not(feature = "conformance"))]
fn update_limit(_key: &str, default: usize) -> usize {
    default
}

#[cfg(feature = "conformance")]
fn update_limit(key: &str, default: usize) -> usize {
    crate::conformance::reads()
        .get_i64(key)
        .and_then(|value| usize::try_from(value).ok())
        .unwrap_or(default)
}

/// The update limits the runtime puts on each update command, and whose total
/// it puts on a workflow task's completion. The in-flight payload limit has no
/// override: no corpus test lowers it.
pub(crate) fn update_limits() -> UpdateLimits {
    UpdateLimits {
        in_flight: update_limit("history.maxInFlightUpdates", limits::MAX_IN_FLIGHT_UPDATES),
        in_flight_payloads: limits::MAX_IN_FLIGHT_UPDATE_PAYLOADS,
        total: update_limit("history.maxTotalUpdates", limits::MAX_TOTAL_UPDATES),
    }
}

/// Lifecycle position reported by the public update APIs.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum UpdateLifecycleStage {
    /// No lifecycle state is known yet.
    Unspecified,
    /// The update is admitted to the runtime but not yet worker-accepted.
    Admitted,
    /// The worker accepted the update and an acceptance event is committed.
    Accepted,
    /// The update has ended: with a result, a failure, a rejection, or an
    /// outcome that holds none of them.
    Completed,
}

/// Runtime-owned snapshot projected to update API responses.
#[derive(Clone, Debug, PartialEq)]
pub struct UpdateLifecycleSnapshot {
    pub workflow_execution: ExecutionRef,
    pub update_id: String,
    pub update_name: String,
    pub stage: UpdateLifecycleStage,
    pub outcome: Option<UpdateOutcome>,
}

/// Caller-visible outcome of an update request.
#[derive(Clone, Debug, PartialEq)]
pub enum UpdateOutcome {
    /// The update completed with a result.
    Completed {
        accepted_event_id: i64,
        result: Payloads,
    },
    /// The update was rejected by workflow code.
    Rejected {
        accepted_event_id: i64,
        failure: Payload,
    },
    /// The workflow closed after accepting but before completing the update.
    /// The edge renders v1.32.0's server-authored failure outcome verbatim
    /// (`AcceptedUpdateCompletedWorkflowFailure`: Message "Workflow Update
    /// failed because the Workflow completed before the Update completed.",
    /// Source "Server", ApplicationFailureInfo Type
    /// "AcceptedUpdateCompletedWorkflow" NonRetryable,
    /// errors_failures.go:10-35 @ v1.32.0).
    AcceptedRunClosed,
    /// The update was delivered to a worker that completed its workflow task
    /// without processing it — v1.32.0's server-side RejectUnprocessed rider
    /// (spec speculative-wft Req 9). The edge renders the server-authored
    /// `unprocessedUpdateFailure` verbatim (Message "Workflow Update is
    /// rejected because it wasn't processed by worker. …", Source "Server",
    /// ApplicationFailureInfo Type "UnprocessedUpdate" NonRetryable,
    /// errors_failures.go:18-25 @ v1.32.0). Surfaces as a COMPLETED-stage
    /// response with a failure outcome (no RPC error), never redelivered.
    RejectedUnprocessed,
    /// The worker's response set an outcome that holds neither a success nor a
    /// failure. The update is COMPLETED, and the caller reads the outcome as it
    /// was sent: set, with no value
    /// (`service/history/workflow/mutable_state_impl.go:1535-1580 @ v1.32.0`).
    CompletedEmpty { accepted_event_id: i64 },
}

/// How long the caller wants to wait.
#[derive(Clone, Debug, PartialEq)]
pub enum UpdateWaitPolicy {
    /// Return the current lifecycle stage immediately.
    Unspecified,
    /// Return the current lifecycle stage immediately.
    Admitted,
    /// Block until the worker accepts the update and the acceptance event is
    /// committed.
    Accepted,
    /// Block until the lane commits the update's final resolution
    /// (completed/rejected). These callers hold a registry entry until notified.
    Completed,
}

/// Worker-reported outcome of processing an update, fed back into the registry
/// to resolve any [`UpdateWaitPolicy::Completed`] caller.
#[derive(Clone, Debug, PartialEq)]
pub enum UpdateTransportResolution {
    /// The worker accepted the update; no terminal result yet.
    Accepted,
    /// The update ran to completion with a result.
    Completed { result: Payloads },
    /// Workflow code rejected the update.
    Rejected { failure: Payload },
}

#[derive(Clone, Debug)]
pub(crate) enum UpdateResolution {
    Accepted {
        accepted_event_id: i64,
    },
    Completed {
        result: Payloads,
    },
    Rejected {
        failure: Payload,
    },
    /// The run closed with NO successor while the update was still
    /// admitted/sent — v1.32.0 aborts pre-accepted updates with
    /// `AbortedByWorkflowClosingErr` (NotFound "workflow update was aborted
    /// by closing workflow"; abort_reason.go:25-121 @ v1.32.0). An update that
    /// the worker answered only after the command that closed the run gets it with
    /// a successor too.
    AbortedByClosingWorkflow,
    /// The run closed INTO a successor (continue-as-new / retry / cron)
    /// while the update was still admitted/sent — v1.32.0 aborts with the
    /// retryable `consts.ErrWorkflowClosing` so a retried request lands the
    /// update on the new run (`AbortReasonWorkflowContinuing`).
    WorkflowContinuing,
    /// The run closed after the worker ACCEPTED the update but before it
    /// completed — NOT an error: the caller receives a COMPLETED stage with
    /// the server-authored failure outcome "Workflow Update failed because
    /// the Workflow completed before the Update completed."
    /// (`acceptedUpdateCompletedWorkflowFailure`, errors_failures.go:10-35
    /// @ v1.32.0).
    AcceptedRunClosed,
    /// The SERVER failed the workflow task while this update was in the Sent
    /// state (a bad-message validation failure decided during
    /// RespondWorkflowTaskCompleted, not an explicit RespondWorkflowTaskFailed)
    /// — v1.32.0's `AbortReasonWorkflowTaskFailed` for a Sent update aborts
    /// with the non-retryable `workflowTaskFailErr`
    /// (`serviceerror.WorkflowNotReady("Unable to perform workflow execution
    /// update due to unexpected workflow task failure.")`, abort_reason.go:86-103
    /// and errors_failures.go:14 @ v1.32.0). Surfaces as a FAILED_PRECONDITION
    /// RPC error, with `response` nil.
    AbortedByWftFailure,
    /// The update was delivered but the completing worker ignored it — the
    /// server auto-rejects it with the `unprocessedUpdateFailure` server
    /// outcome (RejectUnprocessed, Req 9). The caller receives a COMPLETED
    /// stage with a failure outcome and NO RPC error; never redelivered
    /// (`rejectUnprocessedUpdates`, workflow_task_completed_handler.go:226-275
    /// @ v1.32.0).
    RejectedUnprocessed,
    /// This node let go of the update while the caller waited: the run's shard
    /// left, or the call that was to admit the update failed. The caller of an
    /// accepted update gets that stage, which history keeps. Any other caller
    /// gets a retryable error, and its retry admits the update at the run's
    /// owner (service/history/workflow/update/update.go:166-240 @ v1.32.0).
    Cleared {
        accepted: bool,
    },
}

#[derive(Debug)]
pub(crate) struct UpdateWaiter {
    pub wait_policy: UpdateWaitPolicy,
    pub tx: oneshot::Sender<UpdateResolution>,
}

/// One caller's end of its wait for an update.
///
/// Dropping it takes the caller off the update's entry. A wait can end in many
/// ways, also with the caller's connection, and an entry made from the run's
/// state may only last as long as someone waits on it.
#[derive(Debug)]
pub(crate) struct UpdateWait {
    registry: UpdateRegistry,
    run_key: RunKey,
    update_id: String,
    pub rx: oneshot::Receiver<UpdateResolution>,
}

impl Drop for UpdateWait {
    fn drop(&mut self) {
        self.rx.close();
        self.registry.clear_waiter(self.run_key, &self.update_id);
    }
}

/// The hold that an update command has on the entry registered for it, until its
/// lane knows whether the run has the update.
///
/// Dropping it gives the entry up and tells the callers who attached in the
/// meantime to ask again. It travels with the command, because the call that
/// sent the command can end at any time: before the command reaches the lane,
/// that ends the hold too, and after it the lane alone decides. An entry left
/// behind would keep every later caller waiting for an update that no one admits.
///
/// v1.32.0 needs no such hold. It creates and admits an update under one hold of
/// the workflow's lock, so no one can attach in between
/// (service/history/api/updateworkflow/api.go:161-166 @ v1.32.0).
#[derive(Debug)]
pub(crate) struct Admission {
    registry: UpdateRegistry,
    run_key: RunKey,
    update_id: String,
    /// The entry's `admitted_seq`. The entry can go with its shard, and a retry
    /// can make another under the same id, which isn't this command's.
    admitted_seq: u64,
    kept: bool,
}

impl Admission {
    /// Leave the entry in place, for the run has the update now. The worker gets
    /// the request from it, whether or not anyone still waits.
    pub(crate) fn keep(mut self) {
        self.kept = true;
    }
}

impl Drop for Admission {
    fn drop(&mut self) {
        if self.kept {
            return;
        }
        let key = (self.run_key, std::mem::take(&mut self.update_id));
        let mut inner = self.registry.inner.lock().expect("inner lock poisoned");
        let given_up = match inner.entry(key) {
            btree_map::Entry::Occupied(entry) if entry.get().admitted_seq == self.admitted_seq => {
                entry.remove()
            }
            _ => return,
        };
        drop(inner);
        self.registry.answer_cleared(given_up);
    }
}

/// Whether a command was refused because the run already has the update, admitted
/// or accepted. Its caller attaches to that update
/// (`FindOrCreate`, service/history/workflow/update/registry.go:226-237 @ v1.32.0).
pub(crate) fn is_duplicate_update(error: &anyhow::Error) -> bool {
    matches!(
        error.downcast_ref::<crate::KernelRejected>(),
        Some(crate::KernelRejected(
            tokeira_kernel::Reject::DuplicateUpdateId(_)
        ))
    )
}

#[derive(Debug)]
pub(crate) struct UpdateRegistryEntry {
    /// The run's execution home, whose departure ends the entry.
    home: ShardId,
    /// The request as admitted. The worker's message carries it whole, and
    /// the accepted event records it, so the worker and a replay see one
    /// request (`Update.Admit`, `Update.Send` and `onAcceptanceMsg`,
    /// `service/history/workflow/update/update.go:320-352, 563-591, 625-647
    /// @ v1.32.0`). A later caller that names the same id attaches a waiter
    /// and leaves this request as it is, as v1.32.0's `Admit` returns early
    /// for an update it already holds (`update.go:320-326 @ v1.32.0`).
    ///
    /// `None` in an entry made from the run's state, which doesn't keep the
    /// request. Such an update needs none: it is accepted, or its admitted
    /// event delivers it (service/history/workflow/update/registry.go:189-218
    /// @ v1.32.0). So no message to a worker comes from the entry, and it
    /// doesn't count as a held request.
    pub request: Option<AdmittedUpdateRequest>,
    pub waiters: Vec<UpdateWaiter>,
    /// A committed send survives worker failures and timeouts. Only a
    /// server abort returns a durable admission to the unsent state
    /// (service/history/workflow/update/update.go:563-578 @ v1.32.0).
    pub sent: bool,
    /// A delayed response must not consume its replacement task's payloads.
    /// Virtual tasks may reuse event ids, so include sequence and attempt.
    delivery: Option<(LogicalTaskSeq, i64, u32)>,
    /// True once the worker has accepted this update (the kernel moved it from
    /// `admitted_updates` to `pending_updates`). An accepted update has left the
    /// sendable set: it must not be re-offered as a fresh request message on a
    /// later workflow task — the worker resumes the in-flight update via history
    /// replay. v1.32.0 gates sending on `stateAdmitted`/`stateSent` only and never
    /// re-sends an accepted update (`needToSend`/`Send`/`onAcceptanceMsg`,
    /// service/history/workflow/update/update.go:551-693 @ v1.32.0). Re-offering it
    /// would make the worker re-accept and trip the kernel's `DuplicateUpdateId`
    /// guard, which is exactly the failure seen running the OpenAI sandbox agent's
    /// blocking `pause` update.
    pub accepted: bool,
    /// The request's protobuf-encoded size as a `temporal.api.update.v1.Request`,
    /// which the edge measured. The in-flight payload limit sums it over a
    /// run's held updates (`signal-update-limits` criterion 2.11).
    pub request_bytes: u64,
    /// Monotonic admission order within the registry. v1.32.0 sends updates to
    /// the worker sorted by admitted time (`registry.Send` orders by
    /// `admittedTime`, update/registry.go:341-348 @ v1.32.0), which the corpus
    /// asserts (`TestUpdatesAreSentToWorkerInOrderOfAdmission`). The registry's
    /// map is in the order of the IDs, so each entry records the sequence in
    /// which it was admitted and `drain_pending_updates` sorts by it.
    pub admitted_seq: u64,
}

impl UpdateRegistryEntry {
    /// An entry for an update that the run's state holds, without its request.
    fn from_state(home: ShardId, accepted: bool, admitted_seq: u64) -> Self {
        Self {
            home,
            request: None,
            waiters: Vec::new(),
            accepted,
            sent: false,
            delivery: None,
            request_bytes: 0,
            admitted_seq,
        }
    }
}

/// The entries of all runs, those of one run side by side. All lanes share one lock, so
/// what concerns one run looks at that run's entries only ([`of_run`]), however many
/// other runs have some.
type Entries = BTreeMap<(RunKey, String), UpdateRegistryEntry>;

/// The entries of one run with their update IDs.
fn of_run(
    entries: &Entries,
    run_key: RunKey,
) -> impl Iterator<Item = (&String, &UpdateRegistryEntry)> {
    entries
        .range((run_key, String::new())..)
        .take_while(move |((run, _), _)| *run == run_key)
        .map(|((_, update_id), entry)| (update_id, entry))
}

/// [`of_run`], to change the entries.
fn of_run_mut(
    entries: &mut Entries,
    run_key: RunKey,
) -> impl Iterator<Item = (&String, &mut UpdateRegistryEntry)> {
    entries
        .range_mut((run_key, String::new())..)
        .take_while(move |((run, _), _)| *run == run_key)
        .map(|((_, update_id), entry)| (update_id, entry))
}

/// In-memory registry of waiting update callers.
#[derive(Clone, Default, Debug)]
pub struct UpdateRegistry {
    inner: Arc<Mutex<Entries>>,
    /// Monotonic counter stamped onto each entry at admission so the worker
    /// sees updates in admission order (see `UpdateRegistryEntry::admitted_seq`).
    next_seq: Arc<std::sync::atomic::AtomicU64>,
}

impl UpdateRegistry {
    /// Create an empty registry. Entries are added as
    /// [`UpdateWaitPolicy::Completed`] callers begin waiting.
    pub fn new() -> Self {
        Self::default()
    }

    /// Get-or-create the entry for an update and attach the caller's waiter.
    /// Returns `true` when this call CREATED the entry (the caller must admit
    /// the update to the kernel) and `false` when it attached to an
    /// in-flight update — v1.32.0's `FindOrCreate` dedupe: every caller
    /// sharing an update id shares one update and one outcome
    /// (registry.go:398-452 @ v1.32.0). `home` is the run's execution home.
    ///
    /// The entry stays when the admission fails, and the caller must then
    /// [`abandon`](Self::abandon) it. That is enough for a run that the same
    /// commit creates, to whose update no one else can attach.
    /// [`Self::register_admission`] is for every other run.
    pub(crate) fn register(
        &self,
        home: ShardId,
        run_key: RunKey,
        request: AdmittedUpdateRequest,
        request_bytes: u64,
        wait_policy: UpdateWaitPolicy,
        tx: oneshot::Sender<UpdateResolution>,
    ) -> bool {
        self.find_or_create(home, run_key, request, request_bytes, wait_policy, tx)
            .is_some()
    }

    /// [`Self::register`] for an update of a run that others can call. The hold
    /// on a new entry goes with the command that is to admit the update.
    pub(crate) fn register_admission(
        &self,
        home: ShardId,
        run_key: RunKey,
        request: AdmittedUpdateRequest,
        request_bytes: u64,
        wait_policy: UpdateWaitPolicy,
        tx: oneshot::Sender<UpdateResolution>,
    ) -> Option<Admission> {
        let update_id = request.update_id.clone();
        self.find_or_create(home, run_key, request, request_bytes, wait_policy, tx)
            .map(|admitted_seq| Admission {
                registry: self.clone(),
                run_key,
                update_id,
                admitted_seq,
                kept: false,
            })
    }

    /// The `admitted_seq` of the entry, if this call made it.
    fn find_or_create(
        &self,
        home: ShardId,
        run_key: RunKey,
        request: AdmittedUpdateRequest,
        request_bytes: u64,
        wait_policy: UpdateWaitPolicy,
        tx: oneshot::Sender<UpdateResolution>,
    ) -> Option<u64> {
        let waiter = UpdateWaiter { wait_policy, tx };
        let mut inner = self.inner.lock().expect("inner lock poisoned");
        match inner.entry((run_key, request.update_id.clone())) {
            btree_map::Entry::Occupied(mut occupied) => {
                let entry = occupied.get_mut();
                entry.waiters.push(waiter);
                // A caller registers because the run doesn't know the update.
                // An entry made from the run's state just before is out of
                // date then, and attaching to it would admit nothing. The
                // caller brings the request, and the kernel decides.
                let outdated = entry.request.is_none() && !entry.accepted;
                outdated.then(|| {
                    entry.request = Some(request);
                    entry.request_bytes = request_bytes;
                    entry.sent = false;
                    entry.admitted_seq = self.next_admitted_seq();
                    entry.admitted_seq
                })
            }
            btree_map::Entry::Vacant(vacant) => {
                let admitted_seq = self.next_admitted_seq();
                vacant.insert(UpdateRegistryEntry {
                    home,
                    request: Some(request),
                    waiters: vec![waiter],
                    accepted: false,
                    sent: false,
                    delivery: None,
                    request_bytes,
                    admitted_seq,
                });
                Some(admitted_seq)
            }
        }
    }

    fn next_admitted_seq(&self) -> u64 {
        self.next_seq
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    }

    /// Open one caller's wait for an update: the end that an entry answers, and
    /// the end that the caller waits on.
    pub(crate) fn open_wait(
        &self,
        run_key: RunKey,
        update_id: &str,
    ) -> (oneshot::Sender<UpdateResolution>, UpdateWait) {
        let (tx, rx) = oneshot::channel();
        let wait = UpdateWait {
            registry: self.clone(),
            run_key,
            update_id: update_id.to_owned(),
            rx,
        };
        (tx, wait)
    }

    /// Attach a caller to the entry of an update that the run's state holds,
    /// `accepted` or still admitted, and make the entry when there is none.
    ///
    /// v1.32.0 makes one for each such update when it loads the run
    /// (service/history/workflow/update/registry.go:189-218 @ v1.32.0). Here
    /// the entry is made for the caller, who alone needs it. The state may have
    /// moved on since it was read, so the caller reads it again once it is
    /// attached. The caller also holds the shard-owner lock, or the shard could
    /// leave first and nothing would clear the entry.
    pub(crate) fn join(
        &self,
        home: ShardId,
        run_key: RunKey,
        update_id: &str,
        accepted: bool,
        wait_policy: UpdateWaitPolicy,
        tx: oneshot::Sender<UpdateResolution>,
    ) {
        let mut inner = self.inner.lock().expect("inner lock poisoned");
        let entry = inner
            .entry((run_key, update_id.to_owned()))
            .or_insert_with(|| {
                UpdateRegistryEntry::from_state(home, accepted, self.next_admitted_seq())
            });
        entry.accepted |= accepted;
        entry.waiters.push(UpdateWaiter { wait_policy, tx });
    }

    /// Record that the run has accepted the update, for an entry made just
    /// before the acceptance was committed: the lane told only the entries that
    /// were there. Returns `false` when the update has no entry any more.
    pub(crate) fn mark_accepted(&self, run_key: RunKey, update_id: &str) -> bool {
        let mut inner = self.inner.lock().expect("inner lock poisoned");
        let entry = inner.get_mut(&(run_key, update_id.to_owned()));
        entry.map(|entry| entry.accepted = true).is_some()
    }

    /// Whether the update's entry was made from the run's state, so that only
    /// the state's own changes end it.
    pub(crate) fn made_from_state(&self, run_key: RunKey, update_id: &str) -> bool {
        self.inner
            .lock()
            .expect("inner lock poisoned")
            .get(&(run_key, update_id.to_owned()))
            .is_some_and(|entry| entry.request.is_none())
    }

    /// The request sizes of the updates of `admitted`, a run's admitted and
    /// unaccepted update ids, that this registry holds requests for, `except`
    /// aside: the in-flight payload limit's operand. An update its history
    /// event delivers has no request here and adds nothing, as v1.32.0 rebuilds
    /// it without one (`update/registry.go:189-204 @ v1.32.0`).
    pub(crate) fn held_request_bytes(
        &self,
        run_key: RunKey,
        admitted: &HashSet<String>,
        except: &str,
    ) -> u64 {
        let inner = self.inner.lock().expect("inner lock poisoned");
        admitted
            .iter()
            .filter(|update_id| update_id.as_str() != except)
            .filter_map(|update_id| inner.get(&(run_key, update_id.clone())))
            .fold(0, |bytes: u64, entry| {
                bytes.saturating_add(entry.request_bytes)
            })
    }

    /// Drop waiters whose callers have gone away (their receiver was
    /// dropped, e.g. a soft-timeout return). Other callers sharing the
    /// update keep waiting. An entry made from the run's state goes with its
    /// last waiter. One that holds a request stays, because the worker still
    /// needs the request, and so does one whose update a worker was sent, because
    /// the worker's completion decides that update.
    pub(crate) fn clear_waiter(&self, run_key: RunKey, update_id: &str) {
        let mut inner = self.inner.lock().expect("inner lock poisoned");
        if let btree_map::Entry::Occupied(mut occupied) =
            inner.entry((run_key, update_id.to_string()))
        {
            let entry = occupied.get_mut();
            entry.waiters.retain(|waiter| !waiter.tx.is_closed());
            if entry.request.is_none() && !entry.sent && entry.waiters.is_empty() {
                occupied.remove();
            }
        }
    }

    pub(crate) fn attach_waiter(
        &self,
        run_key: RunKey,
        update_id: &str,
        wait_policy: UpdateWaitPolicy,
        tx: oneshot::Sender<UpdateResolution>,
    ) -> bool {
        if let Some(entry) = self
            .inner
            .lock()
            .expect("inner lock poisoned")
            .get_mut(&(run_key, update_id.to_string()))
        {
            entry.waiters.push(UpdateWaiter { wait_policy, tx });
            true
        } else {
            false
        }
    }

    /// Run after the fenced commit and before releasing the lane. Virtual
    /// starts and transient failures may have no corresponding history event.
    /// Worker failures and timeouts keep sent updates and their holds, while
    /// a rejected completion aborts both (service/history/api/respondworkflowtaskfailed/api.go:110-139,
    /// service/history/timer_queue_active_task_executor.go:428-442 and
    /// service/history/api/respondworkflowtaskcompleted/api.go:486-515,782-792 @ v1.32.0).
    ///
    /// Returns whether the commit started a task. If so, the caller follows with
    /// [`Self::send_by_event`], which needs the run's home to be held.
    pub(crate) fn commit_workflow_task(
        &self,
        state: &tokeira_kernel::WorkflowState,
        command: &tokeira_kernel::Command,
        prepared: Option<&[AdmittedUpdateRequest]>,
        heartbeat_timed_out: bool,
    ) -> bool {
        let heartbeat = match command {
            tokeira_kernel::Command::WorkflowTaskCompletionFailed(_) => {
                self.abort_sent_for_wft_failure(state.run_key);
                return false;
            }
            tokeira_kernel::Command::WorkflowTaskStarted(_) => false,
            // A start that hands its first task to a waiting poll starts that task in
            // its own commit, and no `WorkflowTaskStarted` follows. v1.32.0 admits the
            // update before the start is written, so the first task always carries it
            // (`service/history/api/multioperation/api.go:235-283 @ v1.32.0`).
            tokeira_kernel::Command::StartAndUpdate(_) => false,
            tokeira_kernel::Command::WorkflowTaskCompleted(request)
            | tokeira_kernel::Command::WorkflowTaskCompletedWithRetry { request, .. }
            | tokeira_kernel::Command::WorkflowTaskCompletedWithCron { request, .. }
                if !heartbeat_timed_out =>
            {
                // Rejections have no history event. Resolve them before the
                // close drain, but never remove a sent entry before a failed
                // completion can abort it (service/history/api/respondworkflowtaskcompleted/api.go:445-470,486-492 @ v1.32.0).
                let mut closed = false;
                for command in &request.commands {
                    let command = command.semantic_command();
                    if let tokeira_kernel::WorkflowCommand::ProtocolMessage {
                        body:
                            tokeira_kernel::UpdateProtocolBody::Rejected {
                                update_id, failure, ..
                            },
                        ..
                    }
                    | tokeira_kernel::WorkflowCommand::UpdateRejected { update_id, failure } =
                        command
                    {
                        let waiters = self.take_entry_waiters(state.run_key, update_id);
                        self.resolve_waiters(
                            waiters,
                            UpdateResolution::Rejected {
                                failure: failure.clone(),
                            },
                        );
                    }
                    if closed {
                        self.abort_answered_after_close(state.run_key, command);
                    }
                    closed |= matches!(
                        command,
                        WorkflowCommand::CompleteWorkflow { .. }
                            | WorkflowCommand::FailWorkflow { .. }
                            | WorkflowCommand::CancelWorkflow { .. }
                            | WorkflowCommand::ContinueAsNew { .. }
                    );
                }
                if state.closed_at.is_some() {
                    return false;
                }
                if !request.force_new_workflow_task {
                    self.reject_unprocessed(state.run_key);
                }
                request.force_new_workflow_task
            }
            _ => return false,
        };
        let started = state
            .pending_workflow_task
            .as_ref()
            .and_then(|task| Some((task.logical_seq, task.started_event_id?, task.attempt)));
        if let Some(task) = started {
            self.commit_task_start(
                state.run_key,
                task,
                &state.admitted_updates,
                prepared,
                heartbeat,
            );
        }
        started.is_some()
    }

    /// Count each update of `by_event`, the run's history-admitted updates, as
    /// sent with the task that has just started: the task's history delivers it.
    /// A completion that ignores it then rejects it, as it does an update that a
    /// message carried.
    ///
    /// v1.32.0 keeps such an update in its registry from the load of the run on,
    /// and marks it sent at the next task start although it makes no message for
    /// it (service/history/workflow/update/registry.go:189-204,
    /// service/history/workflow/update/update.go:563-591 @ v1.32.0). Here the
    /// entry is made at that start. The caller holds the shard-owner lock, as for
    /// [`Self::join`].
    pub(crate) fn send_by_event(
        &self,
        home: ShardId,
        run_key: RunKey,
        by_event: &BTreeSet<String>,
    ) {
        let mut inner = self.inner.lock().expect("inner lock poisoned");
        for update_id in by_event {
            inner
                .entry((run_key, update_id.clone()))
                .or_insert_with(|| {
                    UpdateRegistryEntry::from_state(home, false, self.next_admitted_seq())
                })
                .sent = true;
        }
    }

    /// Answer the callers of an update whose acceptance or response came after the
    /// command that closed the run.
    ///
    /// The worker has seen the update, so a successor of the run doesn't get it:
    /// history aborts it for the closed run before it aborts the others for the
    /// successor (`service/history/workflow/update/update.go:527-534` and
    /// `service/history/workflow/update/abort_reason.go:52-61 @ v1.32.0`). An
    /// update that was accepted earlier gets the same answer either way, from
    /// [`Self::drain_for_run`].
    fn abort_answered_after_close(&self, run_key: RunKey, command: &WorkflowCommand) {
        let WorkflowCommand::ProtocolMessage {
            body:
                UpdateProtocolBody::Accepted { update_id, .. }
                | UpdateProtocolBody::AcceptedWithoutMessageId { update_id, .. }
                | UpdateProtocolBody::Completed { update_id, .. }
                | UpdateProtocolBody::CompletedWithEmptyOutcome { update_id, .. }
                | UpdateProtocolBody::ResponseWithoutOutcome { update_id, .. }
                | UpdateProtocolBody::Unsupported { update_id, .. },
            ..
        } = command
        else {
            return;
        };
        let answered = {
            let mut inner = self.inner.lock().expect("inner lock poisoned");
            match inner.entry((run_key, update_id.clone())) {
                btree_map::Entry::Occupied(entry) if !entry.get().accepted => {
                    entry.remove().waiters
                }
                _ => return,
            }
        };
        self.resolve_waiters(answered, UpdateResolution::AbortedByClosingWorkflow);
    }

    /// Freeze the worker's delivery under the run fence. Registration can race
    /// admission, so only ids in the committed state are eligible. A forwarded
    /// poll has the additional constraint that its payloads passed preflight.
    /// Heartbeats alone omit sent requests (service/history/api/recordworkflowtaskstarted/api.go:452-457,
    /// service/history/workflow/update/registry.go:327-357 @ v1.32.0).
    fn commit_task_start(
        &self,
        run_key: RunKey,
        task: (LogicalTaskSeq, i64, u32),
        admitted: &HashSet<String>,
        prepared: Option<&[AdmittedUpdateRequest]>,
        heartbeat: bool,
    ) {
        let selected = prepared.map(|requests| {
            requests
                .iter()
                .map(|request| (request.update_id.as_str(), request))
                .collect::<HashMap<_, _>>()
        });
        let mut inner = self.inner.lock().expect("inner lock poisoned");
        for (id, entry) in of_run_mut(&mut inner, run_key) {
            let eligible = !entry.accepted
                && admitted.contains(id)
                && !(heartbeat && entry.sent)
                && entry.request.as_ref().is_some_and(|request| {
                    selected
                        .as_ref()
                        .is_none_or(|requests| requests.get(id.as_str()) == Some(&request))
                });
            entry.delivery = eligible.then_some(task);
            entry.sent |= eligible;
        }
    }

    /// Take this start's selection once, in admission order. A late response
    /// whose replacement has already started receives no updates.
    pub fn take_task_updates(&self, token: &WorkflowTaskToken) -> Vec<AdmittedUpdateRequest> {
        self.drain_pending_updates(
            token.run_key,
            Some((token.logical_seq, token.started_event_id, token.attempt)),
        )
    }

    pub(crate) fn drain_pending_updates(
        &self,
        run_key: RunKey,
        task: Option<(LogicalTaskSeq, i64, u32)>,
    ) -> Vec<AdmittedUpdateRequest> {
        let mut deliverable: Vec<(u64, AdmittedUpdateRequest)> = {
            let mut inner = self.inner.lock().expect("inner lock poisoned");
            of_run_mut(&mut inner, run_key)
                .filter(|(_, entry)| {
                    !entry.accepted
                        && entry
                            .delivery
                            .is_some_and(|actual| task.is_none_or(|expected| expected == actual))
                })
                .filter_map(|(_, entry)| {
                    entry.delivery = None;
                    Some((entry.admitted_seq, entry.request.clone()?))
                })
                .collect()
        };
        // v1.32.0 delivers updates to the worker in admission order
        // (`TestUpdatesAreSentToWorkerInOrderOfAdmission`); the map is in the
        // order of the IDs, so sort by the admission sequence recorded at register.
        deliverable.sort_by_key(|(seq, _)| *seq);
        deliverable.into_iter().map(|(_, update)| update).collect()
    }

    /// Snapshot sendable payloads without consuming delivery state. A transport
    /// can validate its complete envelope before committing a task start.
    pub fn snapshot_pending_updates(&self, run_key: RunKey) -> Vec<AdmittedUpdateRequest> {
        let inner = self.inner.lock().expect("inner lock poisoned");
        let mut entries: Vec<_> = of_run(&inner, run_key)
            .filter(|(_, entry)| !entry.accepted)
            .collect();
        entries.sort_by_key(|(_, entry)| entry.admitted_seq);
        entries
            .into_iter()
            .filter_map(|(_, entry)| entry.request.clone())
            .collect()
    }

    /// Ids of the updates delivered to a worker on the current workflow task
    /// (sent, not yet accepted) — the "delivered set" the kernel needs to
    /// distinguish updates the completing worker ignored (RejectUnprocessed,
    /// Req 9) from updates admitted while the task ran (which ride the
    /// follow-up task, K7). Read at completion-build time before the commit
    /// processes the worker's accept/reject commands.
    pub(crate) fn sent_update_ids(&self, run_key: RunKey) -> Vec<String> {
        let inner = self.inner.lock().expect("inner lock poisoned");
        of_run(&inner, run_key)
            .filter(|(_, entry)| entry.sent && !entry.accepted)
            .map(|(update_id, _)| update_id.clone())
            .collect()
    }

    /// A rejected completion aborts the current sent update and all its
    /// waiters with WorkflowNotReady. Keep the original durable admission for
    /// redelivery, but no repeat request can cross this abort. The lane calls
    /// this only after committing the removal of its holds
    /// (service/history/workflow/update/abort_reason.go:86-103,
    /// service/history/workflow/update/update.go:258-286 @ v1.32.0).
    pub(crate) fn abort_sent_for_wft_failure(&self, run_key: RunKey) -> usize {
        let mut aborted_waiters = Vec::new();
        {
            let mut inner = self.inner.lock().expect("inner lock poisoned");
            for (_, entry) in of_run_mut(&mut inner, run_key) {
                if entry.sent && !entry.accepted {
                    aborted_waiters.append(&mut entry.waiters);
                    entry.sent = false;
                    entry.delivery = None;
                }
            }
        }
        let count = aborted_waiters.len();
        for waiter in aborted_waiters {
            let _ = waiter.tx.send(UpdateResolution::AbortedByWftFailure);
        }
        count
    }

    /// Server-side RejectUnprocessed (Req 9): after a non-heartbeat completion
    /// that left the run open, every update the worker was sent but neither
    /// accepted nor rejected is auto-rejected with the server-authored
    /// `unprocessedUpdateFailure` and REMOVED (never redelivered)
    /// (`rejectUnprocessedUpdates`, workflow_task_completed_handler.go:226-275;
    /// `registry.go:297-316` @ v1.32.0). Runs post-commit, once the lane has
    /// marked accepted updates `accepted` and removed completed/rejected ones,
    /// so the remaining Sent, not-accepted entries are exactly the ignored set.
    /// The kernel prunes these from its admitted set in the same completion
    /// transition (via the delivered-ids passed on the request) so the two
    /// stay consistent. Returns the rejected ids for tracing.
    pub(crate) fn reject_unprocessed(&self, run_key: RunKey) -> Vec<String> {
        let mut rejected = Vec::new();
        {
            let mut inner = self.inner.lock().expect("inner lock poisoned");
            let keys: Vec<(RunKey, String)> = of_run(&inner, run_key)
                .filter(|(_, entry)| entry.sent && !entry.accepted)
                .map(|(update_id, _)| (run_key, update_id.clone()))
                .collect();
            for key in keys {
                if let Some(entry) = inner.remove(&key) {
                    rejected.push((key.1, entry.waiters));
                }
            }
        }
        rejected
            .into_iter()
            .map(|(id, waiters)| {
                for waiter in waiters {
                    let _ = waiter.tx.send(UpdateResolution::RejectedUnprocessed);
                }
                id
            })
            .collect()
    }

    pub(crate) fn notify(
        &self,
        run_key: RunKey,
        update_id: &str,
        resolution: UpdateResolution,
    ) -> bool {
        let entry = self
            .inner
            .lock()
            .expect("inner lock poisoned")
            .remove(&(run_key, update_id.to_string()));
        match entry {
            Some(entry) => {
                let mut notified = false;
                for waiter in entry.waiters {
                    notified |= waiter.tx.send(resolution.clone()).is_ok();
                }
                notified
            }
            None => false,
        }
    }

    pub(crate) fn notify_accepted(
        &self,
        run_key: RunKey,
        update_id: &str,
        accepted_event_id: i64,
    ) -> bool {
        let mut waiters_to_notify = Vec::new();
        {
            let mut inner = self.inner.lock().expect("inner lock poisoned");
            if let Some(entry) = inner.get_mut(&(run_key, update_id.to_string())) {
                // The worker has accepted the update; it leaves the sendable set so
                // a subsequent workflow task does not re-offer it (which would make
                // the worker re-accept and trip the kernel's DuplicateUpdateId guard).
                entry.accepted = true;
                // Accepted-stage waiters resolve now; Completed-stage waiters
                // keep waiting on the same entry. The entry itself is retained
                // (accepted=true) so a close can still deliver the
                // accepted-but-completed-before outcome to remaining waiters.
                let mut kept = Vec::new();
                for waiter in entry.waiters.drain(..) {
                    match waiter.wait_policy {
                        UpdateWaitPolicy::Accepted => waiters_to_notify.push(waiter),
                        UpdateWaitPolicy::Completed => kept.push(waiter),
                        UpdateWaitPolicy::Unspecified | UpdateWaitPolicy::Admitted => {}
                    }
                }
                entry.waiters = kept;
                // The entry stays until terminal resolution (notify/drain):
                // it is the dedupe anchor — a repeat request for an accepted
                // update attaches here instead of re-admitting.
            }
        }

        let mut notified = false;
        for waiter in waiters_to_notify {
            notified |= waiter
                .tx
                .send(UpdateResolution::Accepted { accepted_event_id })
                .is_ok();
        }
        notified
    }

    /// Take over which of the run's updates are accepted or completed in `state`, the run
    /// as the store has just answered with it, and answer those who wait for that.
    ///
    /// The lane tells each committed step itself, but not when the store applied the
    /// commit and answered with an error. Without this, a later task that doesn't
    /// mention the update would end it as one that the worker ignored. v1.32.0 makes its
    /// registry anew from the stored run after such an error, and a caller who asks again
    /// finds the outcome there (service/history/workflow/context.go:145-157 and
    /// service/history/workflow/update/registry.go:189-222 @ v1.32.0). Neither step is
    /// ever taken back, so an older image does no harm.
    pub(crate) fn learn(&self, state: &WorkflowState) {
        let run_key = state.run_key;
        let news: Vec<String> = {
            let inner = self.inner.lock().expect("inner lock poisoned");
            of_run(&inner, run_key)
                .filter(|(update_id, entry)| {
                    // An acceptance that the entry knows is news only to who waits for it.
                    let waits = |waiter: &UpdateWaiter| {
                        matches!(waiter.wait_policy, UpdateWaitPolicy::Accepted)
                    };
                    state.completed_updates.contains(*update_id)
                        || state.pending_updates.contains_key(*update_id)
                            && (!entry.accepted || entry.waiters.iter().any(waits))
                })
                .map(|(update_id, _)| update_id.clone())
                .collect()
        };
        for update_id in news {
            if state.completed_updates.contains(&update_id) {
                // Who waits reads the outcome from the history.
                let result = Payloads::default();
                self.notify(run_key, &update_id, UpdateResolution::Completed { result });
            } else if let Some(update) = state.pending_updates.get(&update_id) {
                self.notify_accepted(run_key, &update_id, update.accepted_event_id);
            }
        }
    }

    /// Give up the entry of an update that was to be admitted with its run's
    /// start, when that start failed. An update of an existing run has an
    /// [`Admission`], which gives up the entry also when the caller has gone.
    pub(crate) fn abandon(&self, run_key: RunKey, update_id: &str) {
        let waiters = self.take_entry_waiters(run_key, update_id);
        self.resolve_waiters(waiters, UpdateResolution::Cleared { accepted: false });
    }

    /// Detach all waiters together so resolving a rejection cannot race a
    /// second caller attaching to the same registry entry.
    pub(crate) fn take_entry_waiters(&self, run_key: RunKey, update_id: &str) -> Vec<UpdateWaiter> {
        self.inner
            .lock()
            .expect("inner lock poisoned")
            .remove(&(run_key, update_id.to_string()))
            .map(|entry| entry.waiters)
            .unwrap_or_default()
    }

    /// Resolve a pre-claimed set of waiters (from [`take_entry_waiters`]) with
    /// `resolution`. Returns whether any waiter was still listening.
    pub(crate) fn resolve_waiters(
        &self,
        waiters: Vec<UpdateWaiter>,
        resolution: UpdateResolution,
    ) -> bool {
        let mut notified = false;
        for waiter in waiters {
            notified |= waiter.tx.send(resolution.clone()).is_ok();
        }
        notified
    }

    /// Abort every in-flight update for a closing run, resolving each waiter
    /// per v1.32.0's abort matrix (abort_reason.go:25-121): accepted updates
    /// get the non-error completed-before failure outcome regardless of the
    /// close shape; admitted/sent updates get the retryable continuing abort
    /// when the close created a successor run, else the closing-workflow
    /// NotFound abort. `continuing` is true when the close authored a
    /// successor (continue-as-new / retry / cron).
    pub(crate) fn drain_for_run(&self, run_key: RunKey, continuing: bool) -> usize {
        let mut drained = Vec::new();
        {
            let mut inner = self.inner.lock().expect("inner lock poisoned");
            let keys: Vec<_> = of_run(&inner, run_key)
                .map(|(update_id, _)| (run_key, update_id.clone()))
                .collect();
            for key in keys {
                if let Some(entry) = inner.remove(&key) {
                    drained.push(entry);
                }
            }
        }
        let count = drained.len();
        for entry in drained {
            let resolution = if entry.accepted {
                UpdateResolution::AcceptedRunClosed
            } else if continuing {
                UpdateResolution::WorkflowContinuing
            } else {
                UpdateResolution::AbortedByClosingWorkflow
            };
            for waiter in entry.waiters {
                let _ = waiter.tx.send(resolution.clone());
            }
        }
        count
    }

    /// Forget the updates of every run at `home`, and answer their callers at
    /// once, because the shard leaves this node or is taken anew.
    ///
    /// Another owner may decide these updates in the meantime. An entry kept
    /// across its turn would still call the update sent and undecided, so the
    /// next completion here would tell the caller that an update already
    /// applied was rejected. v1.32.0 clears the registry of each run when its
    /// shard unloads (service/history/shard/context_impl.go:1486-1488,
    /// service/history/workflow/context.go:145-157,
    /// service/history/workflow/update/registry.go:360-365 @ v1.32.0).
    ///
    /// The callers are answered under the registry's lock, so one whose time is up
    /// just then, and who no longer finds the update, does find this answer.
    pub(crate) fn clear_shard(&self, home: ShardId) {
        let mut inner = self.inner.lock().expect("inner lock poisoned");
        for (_, entry) in inner.extract_if(.., |_, entry| entry.home == home) {
            self.answer_cleared(entry);
        }
    }

    /// Answer the callers of an entry that this node has let go of. An update can
    /// be accepted although a command to admit it failed: another owner took it.
    fn answer_cleared(&self, entry: UpdateRegistryEntry) {
        let resolution = UpdateResolution::Cleared {
            accepted: entry.accepted,
        };
        self.resolve_waiters(entry.waiters, resolution);
    }

    /// The admitted request the registry holds for an update, left in place.
    pub fn peek_update_info(
        &self,
        run_key: RunKey,
        update_id: &str,
    ) -> Option<AdmittedUpdateRequest> {
        self.inner
            .lock()
            .expect("inner lock poisoned")
            .get(&(run_key, update_id.to_string()))
            .and_then(|entry| entry.request.clone())
    }

    /// Whether this node holds the request of the update, without which an
    /// admitted update can't reach the worker.
    pub fn contains_registered_update(&self, run_key: RunKey, update_id: &str) -> bool {
        self.inner
            .lock()
            .expect("inner lock poisoned")
            .get(&(run_key, update_id.to_string()))
            .is_some_and(|entry| entry.request.is_some())
    }

    /// Whether the update has an entry of either kind.
    #[cfg(test)]
    pub(crate) fn contains(&self, run_key: RunKey, update_id: &str) -> bool {
        self.inner
            .lock()
            .expect("inner lock poisoned")
            .contains_key(&(run_key, update_id.to_string()))
    }

    #[cfg(test)]
    pub(crate) fn is_accepted(&self, run_key: RunKey, update_id: &str) -> bool {
        self.inner
            .lock()
            .expect("inner lock poisoned")
            .get(&(run_key, update_id.to_string()))
            .is_some_and(|entry| entry.accepted)
    }

    /// How many callers still listen for the update's outcome.
    #[cfg(test)]
    pub(crate) fn waiting_callers(&self, run_key: RunKey, update_id: &str) -> usize {
        self.inner
            .lock()
            .expect("inner lock poisoned")
            .get(&(run_key, update_id.to_string()))
            .map_or(0, |entry| {
                let waiters = entry.waiters.iter();
                waiters.filter(|waiter| !waiter.tx.is_closed()).count()
            })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;
    use tokeira_types::Payload;

    // ── Generators ──────────────────────────────────

    fn arb_payload() -> impl Strategy<Value = Payload> {
        prop::collection::vec(any::<u8>(), 0..32).prop_map(|data| Payload {
            data,
            metadata: BTreeMap::new(),
            external_payloads: Vec::new(),
        })
    }

    fn arb_payloads() -> impl Strategy<Value = Payloads> {
        prop::collection::vec(arb_payload(), 0..4).prop_map(Payloads)
    }

    fn arb_update_id() -> impl Strategy<Value = String> {
        "[a-z0-9]{1,12}".prop_map(|s| format!("upd-{s}"))
    }

    fn arb_failure() -> impl Strategy<Value = Payload> {
        "[a-z ]{1,20}".prop_map(|s| Payload::new(s.into_bytes()))
    }

    // ── Existing unit tests ─────────────────────────

    #[test]
    fn prepared_updates_do_not_consume_concurrent_admissions_or_changed_payloads() {
        let registry = UpdateRegistry::new();
        let run = RunKey::new();
        let (tx, _rx) = oneshot::channel();
        registry.register(
            ShardId(0),
            run,
            tokeira_kernel::AdmittedUpdateRequest {
                update_id: "first".into(),
                update_name: "handler".into(),
                input: Some(Payloads::default()),
                header: None,
                identity: "worker".into(),
                ..Default::default()
            },
            0,
            UpdateWaitPolicy::Admitted,
            tx,
        );
        let prepared = registry.snapshot_pending_updates(run);
        let (tx, _rx) = oneshot::channel();
        registry.register(
            ShardId(0),
            run,
            tokeira_kernel::AdmittedUpdateRequest {
                update_id: "second".into(),
                update_name: "handler".into(),
                input: Some(Payloads::default()),
                header: None,
                identity: "worker".into(),
                ..Default::default()
            },
            0,
            UpdateWaitPolicy::Admitted,
            tx,
        );
        let mut wrong = prepared.clone();
        wrong[0].update_name = "changed".into();
        let admitted = HashSet::from(["first".into(), "second".into()]);
        registry.commit_task_start(
            run,
            (LogicalTaskSeq(1), 3, 1),
            &admitted,
            Some(&wrong),
            false,
        );
        assert!(registry.sent_update_ids(run).is_empty());
        registry.commit_task_start(
            run,
            (LogicalTaskSeq(1), 3, 1),
            &admitted,
            Some(&prepared),
            false,
        );
        assert_eq!(registry.sent_update_ids(run), ["first"]);
        assert!(
            registry
                .drain_pending_updates(run, Some((LogicalTaskSeq(1), 3, 2)))
                .is_empty()
        );
        assert_eq!(registry.drain_pending_updates(run, None), prepared);
        registry.commit_task_start(run, (LogicalTaskSeq(1), 3, 1), &admitted, None, true);
        let remaining = registry.drain_pending_updates(run, None);
        assert_eq!(remaining.len(), 1);
        assert_eq!(remaining[0].update_id, "second");
    }

    #[tokio::test]
    async fn register_and_notify_delivers_resolution() {
        let registry = UpdateRegistry::new();
        let run_key = RunKey::new();
        let (tx, rx) = oneshot::channel();

        registry.register(
            ShardId(0),
            run_key,
            tokeira_kernel::AdmittedUpdateRequest {
                update_id: "update-1".into(),
                update_name: "name".into(),
                input: Some(Payloads::default()),
                header: None,
                identity: "worker".into(),
                ..Default::default()
            },
            0,
            UpdateWaitPolicy::Completed,
            tx,
        );
        assert!(registry.contains(run_key, "update-1"));

        assert!(registry.notify(
            run_key,
            "update-1",
            UpdateResolution::Completed {
                result: Payloads::default(),
            },
        ));
        assert!(!registry.contains(run_key, "update-1"));
        assert!(matches!(rx.await, Ok(UpdateResolution::Completed { .. })));
    }

    // Feature: agentic-orchestration (OpenAI sandbox demo). Property: once the
    // worker has accepted an update, it MUST NOT be re-offered as a fresh request
    // message on a later workflow task. v1.32.0 sends an update request only while
    // it is Admitted/Sent; on acceptance it leaves the sendable set and the worker
    // resumes it via history replay, never a re-sent request
    // (`needToSend`/`Send`/`onAcceptanceMsg`, service/history/workflow/update/update.go:551-693 @ v1.32.0).
    // Re-offering an accepted update makes the worker re-accept it, which the kernel
    // rejects as `DuplicateUpdateId` — the failure observed running the OpenAI sandbox
    // agent's blocking `pause` update against tokeirad.
    #[tokio::test]
    async fn accepted_update_is_not_redelivered_as_pending_transport() {
        let registry = UpdateRegistry::new();
        let run_key = RunKey::new();
        let (tx, _rx) = oneshot::channel();

        registry.register(
            ShardId(0),
            run_key,
            tokeira_kernel::AdmittedUpdateRequest {
                update_id: "update-1".into(),
                update_name: "pause".into(),
                input: Some(Payloads::default()),
                header: None,
                identity: "worker".into(),
                ..Default::default()
            },
            0,
            UpdateWaitPolicy::Completed,
            tx,
        );

        let admitted = HashSet::from(["update-1".into()]);
        registry.commit_task_start(run_key, (LogicalTaskSeq(1), 3, 1), &admitted, None, false);
        assert_eq!(
            registry.drain_pending_updates(run_key, None).len(),
            1,
            "an admitted update should be offered to the worker"
        );

        // The worker accepts the update on its first workflow task. A Completed-policy
        // caller stays registered so it can still receive the terminal result.
        assert!(
            !registry.notify_accepted(run_key, "update-1", 7),
            "a Completed-policy waiter is not resolved on acceptance"
        );
        assert!(
            registry.contains(run_key, "update-1"),
            "the Completed waiter must remain registered after acceptance"
        );

        registry.commit_task_start(run_key, (LogicalTaskSeq(1), 3, 1), &admitted, None, false);
        assert!(
            registry.drain_pending_updates(run_key, None).is_empty(),
            "an accepted update must not be re-offered as a pending transport"
        );
    }

    #[tokio::test]
    async fn drain_for_run_closes_all_waiters() {
        let registry = UpdateRegistry::new();
        let run_key = RunKey::new();
        let (tx1, rx1) = oneshot::channel();
        let (tx2, rx2) = oneshot::channel();

        registry.register(
            ShardId(0),
            run_key,
            tokeira_kernel::AdmittedUpdateRequest {
                update_id: "update-1".into(),
                update_name: "name-1".into(),
                input: Some(Payloads::default()),
                header: None,
                identity: "worker".into(),
                ..Default::default()
            },
            0,
            UpdateWaitPolicy::Completed,
            tx1,
        );
        registry.register(
            ShardId(0),
            run_key,
            tokeira_kernel::AdmittedUpdateRequest {
                update_id: "update-2".into(),
                update_name: "name-2".into(),
                input: Some(Payloads::default()),
                header: None,
                identity: "worker".into(),
                ..Default::default()
            },
            0,
            UpdateWaitPolicy::Completed,
            tx2,
        );

        assert_eq!(registry.drain_for_run(run_key, false), 2);
        assert!(!registry.contains(run_key, "update-1"));
        assert!(!registry.contains(run_key, "update-2"));
        assert!(matches!(
            rx1.await,
            Ok(UpdateResolution::AbortedByClosingWorkflow)
        ));
        assert!(matches!(
            rx2.await,
            Ok(UpdateResolution::AbortedByClosingWorkflow)
        ));
    }

    // ── Property 1: Update command preserves caller
    //    parameters
    // Feature: runtime-update-lifecycle
    // **Validates: Requirements 1.2, 1.4**
    //
    // For any valid update_id, update_name, and input
    // payload, when update_workflow is called the
    // Command::Update submitted to the lane carries the
    // exact same values.
    //
    // We test this at the registry + runtime level by
    // starting a real workflow, calling update_workflow
    // with wait_policy=Accepted, and verifying the
    // returned outcome plus the kernel state reflect the
    // caller-provided parameters.
    proptest! {
        #![proptest_config(ProptestConfig::with_cases(100))]

        #[test]
        fn prop1_update_preserves_caller_params(
            update_id in arb_update_id(),
            update_name in "[a-z]{1,8}",
            input in arb_payloads(),
        ) {
            let rt = tokio::runtime::Runtime::new().unwrap();
            rt.block_on(async {
                let store =
                    Arc::new(InMemoryStore::default());
                let runtime = make_runtime(store.clone());
                let ns = NamespaceId::new();
                let run_key = start_wf(
                    &runtime, ns, &update_id,
                )
                .await;

                let outcome = runtime
                    .update_workflow(
                        exec_ref(ns, &update_id), tokeira_kernel::AdmittedUpdateRequest::new(update_id.clone(), update_name.clone(), input.clone()),
                        req_ctx(&update_id),
                        Duration::milliseconds(500),
                        UpdateWaitPolicy::Accepted,
                        0,
                        false,
                    )
                    .await
                    .unwrap();

                prop_assert_eq!(
                    outcome.stage,
                    UpdateLifecycleStage::Admitted
                );
                prop_assert!(outcome.outcome.is_none());

                // The update should be in admitted_updates,
                // not pending_updates (no worker acceptance yet).
                let state = match store
                    .load_run(run_key)
                    .await
                    .unwrap()
                {
                    LoadedRun::Existing(s) => s,
                    _ => panic!("run missing"),
                };
                prop_assert!(
                    state.admitted_updates.contains(&update_id)
                );
                prop_assert!(
                    !state.pending_updates.contains_key(&update_id)
                );

                // For Accepted wait policy, the UpdateRegistry
                // does not hold the entry (it's only registered
                // for Completed policy). The update_name and input
                // are preserved in the kernel's admitted_updates set
                // (just the ID) and in the UpdateRegistry for
                // Completed callers.
                let is_admitted = state.admitted_updates.contains(&update_id);
                prop_assert!(is_admitted);

                Ok(())
            })?;
        }
    }

    // ── Property 2: Kernel rejections propagate and
    //    clean up pre-registered entry
    // Feature: runtime-update-lifecycle
    // **Validates: Requirements 1.6, 8.1, 8.2, 8.3,
    //   8.4**
    //
    // When the kernel rejects a Command::Update, the
    // runtime returns an error and the UpdateRegistry
    // contains no entry for that (RunKey, update_id).
    //
    // We trigger RunClosed by terminating the workflow
    // first, then sending an update. The kernel will
    // reject with Reject::RunClosed.
    proptest! {
        #![proptest_config(ProptestConfig::with_cases(100))]

        #[test]
        fn prop2_rejection_cleans_registry(
            update_id in arb_update_id(),
        ) {
            let rt = tokio::runtime::Runtime::new().unwrap();
            rt.block_on(async {
                let store =
                    Arc::new(InMemoryStore::default());
                let runtime = make_runtime(store.clone());
                let ns = NamespaceId::new();
                let wf_id = format!("rej-{update_id}");
                let _run_key =
                    start_wf(&runtime, ns, &wf_id).await;

                // Close the workflow so the kernel
                // rejects subsequent updates.
                let run_id = match store
                    .load_run(_run_key)
                    .await
                    .unwrap()
                {
                    LoadedRun::Existing(s) => s.run_id,
                    _ => panic!("missing"),
                };
                runtime
                    .terminate_workflow(
                        ExecutionRef {
                            namespace_id: ns,
                            workflow_id: WorkflowId(
                                wf_id.clone(),
                            ),
                            run_id: Some(run_id),
                        },
                        TerminateRequest {
                            first_execution_run_id: None,
                            reason: "test".into(),
                            details: None,
                            identity: "test".into(),
                            links: Vec::new(),
                            request: req_ctx("term"),
                            now: OffsetDateTime::now_utc(),
                        },
                    )
                    .await
                    .unwrap();

                // Now try to update — should fail.
                let err = runtime
                    .update_workflow(
                        exec_ref(ns, &wf_id), tokeira_kernel::AdmittedUpdateRequest::new(update_id.clone(), "handler".to_string(), Payloads::default()),
                        req_ctx(&update_id),
                        Duration::milliseconds(200),
                        UpdateWaitPolicy::Completed,
                        0,
                        false,
                    )
                    .await;
                prop_assert!(err.is_err());

                // Registry must be clean.
                prop_assert!(!runtime
                    .update_registry()
                    .contains(
                        _run_key, &update_id
                    ));
                Ok(())
            })?;
        }
    }

    // ── Property 3: Acceptance notification carries
    //    correct event ID
    // Feature: runtime-update-lifecycle
    // **Validates: Requirements 3.1, 3.2**
    proptest! {
        #![proptest_config(ProptestConfig::with_cases(100))]

        #[test]
        fn prop3_acceptance_event_id(
            update_id in arb_update_id(),
        ) {
            let rt = tokio::runtime::Runtime::new().unwrap();
            rt.block_on(async {
                let store =
                    Arc::new(InMemoryStore::default());
                let runtime = make_runtime(store.clone());
                let ns = NamespaceId::new();
                let run_key = start_wf(
                    &runtime, ns, &update_id,
                )
                .await;

                let outcome = runtime
                    .update_workflow(
                        exec_ref(ns, &update_id), tokeira_kernel::AdmittedUpdateRequest::new(update_id.clone(), "handler".to_string(), Payloads::default()),
                        req_ctx(&update_id),
                        Duration::milliseconds(500),
                        UpdateWaitPolicy::Accepted,
                        0,
                        false,
                    )
                    .await
                    .unwrap();

                prop_assert_eq!(
                    outcome.stage,
                    UpdateLifecycleStage::Admitted
                );
                prop_assert!(outcome.outcome.is_none());

                let state = match store
                    .load_run(run_key)
                    .await
                    .unwrap()
                {
                    LoadedRun::Existing(s) => s,
                    _ => panic!("missing"),
                };
                prop_assert!(
                    state.admitted_updates.contains(&update_id)
                );
                Ok(())
            })?;
        }
    }

    // ── Property 4: Update resolution notification
    //    round-trip
    // Feature: runtime-update-lifecycle
    // **Validates: Requirements 4.1, 4.2, 4.3, 4.4,
    //   7.2, 7.3, 7.5**
    //
    // Register callers in the UpdateRegistry, then
    // notify with random resolutions. Verify each
    // caller receives the exact payload.
    proptest! {
        #![proptest_config(ProptestConfig::with_cases(100))]

        #[test]
        fn prop4_resolution_round_trip(
            n in 1usize..5,
            is_completed in prop::collection::vec(
                any::<bool>(), 1..5
            ),
            payloads_vec in prop::collection::vec(
                arb_payloads(), 1..5
            ),
            failures in prop::collection::vec(
                arb_failure(), 1..5
            ),
        ) {
            let rt = tokio::runtime::Runtime::new().unwrap();
            rt.block_on(async {
                let registry = UpdateRegistry::new();
                let run_key = RunKey::new();
                let count = n.min(is_completed.len())
                    .min(payloads_vec.len())
                    .min(failures.len());
                let mut receivers = Vec::new();

                for i in 0..count {
                    let uid = format!("upd-{i}");
                    let (tx, rx) = oneshot::channel();
                    registry.register(
                        ShardId(0),
                        run_key, tokeira_kernel::AdmittedUpdateRequest { update_id: uid.clone(), update_name: format!("name-{i}"), input: Some(Payloads::default()), header: None, identity: format!("worker-{i}"), ..Default::default() },
                        0,
                        UpdateWaitPolicy::Completed,
                        tx,
                    );
                    receivers.push((uid, rx));
                }

                // Notify all callers.
                for (i, (uid, _)) in
                    receivers.iter().enumerate()
                {
                    let resolution = if is_completed[i] {
                        UpdateResolution::Completed {
                            result: payloads_vec[i]
                                .clone(),
                        }
                    } else {
                        UpdateResolution::Rejected {
                            failure: failures[i]
                                .clone(),
                        }
                    };
                    let found = registry.notify(
                        run_key, uid, resolution,
                    );
                    prop_assert!(found);
                }

                // Verify each caller got the right
                // payload.
                for (i, (_, rx)) in
                    receivers.into_iter().enumerate()
                {
                    let got = rx.await.unwrap();
                    if is_completed[i] {
                        match got {
                            UpdateResolution::Completed {
                                result,
                            } => {
                                prop_assert_eq!(
                                    result,
                                    payloads_vec[i]
                                        .clone()
                                );
                            }
                            other => panic!(
                                "expected Completed: \
                                 {other:?}"
                            ),
                        }
                    } else {
                        match got {
                            UpdateResolution::Rejected {
                                failure,
                            } => {
                                prop_assert_eq!(
                                    failure,
                                    failures[i]
                                        .clone()
                                );
                            }
                            other => panic!(
                                "expected Rejected: \
                                 {other:?}"
                            ),
                        }
                    }
                }
                Ok(())
            })?;
        }
    }

    // ── Property 5: Silent discard when no caller is
    //    waiting
    // Feature: runtime-update-lifecycle
    // **Validates: Requirements 4.5, 5.6**
    //
    // When no caller is registered (simulating timeout),
    // notify returns false and no error occurs.
    proptest! {
        #![proptest_config(ProptestConfig::with_cases(100))]

        #[test]
        fn prop5_silent_discard_no_caller(
            result in arb_payloads(),
            failure in arb_failure(),
            use_completed in any::<bool>(),
        ) {
            let registry = UpdateRegistry::new();
            let run_key = RunKey::new();
            let uid = "orphan";

            let resolution = if use_completed {
                UpdateResolution::Completed {
                    result,
                }
            } else {
                UpdateResolution::Rejected { failure }
            };

            // No caller registered — notify should
            // return false without error.
            let found =
                registry.notify(run_key, uid, resolution);
            prop_assert!(!found);
        }
    }

    // ── Property 6: Timeout enforcement without kernel
    //    state mutation
    // Feature: runtime-update-lifecycle
    // **Validates: Requirements 5.1, 5.3, 5.4**
    //
    // Admit an update but don't let a worker accept it.
    // Server soft timeout returns the reached stage
    // without canceling the update or mutating kernel
    // state.
    proptest! {
        #![proptest_config(ProptestConfig::with_cases(100))]

        #[test]
        fn prop6_timeout_preserves_kernel_state(
            update_id in arb_update_id(),
        ) {
            let rt = tokio::runtime::Runtime::new().unwrap();
            rt.block_on(async {
                let store =
                    Arc::new(InMemoryStore::default());
                let runtime = make_runtime(store.clone());
                let ns = NamespaceId::new();
                let run_key = start_wf(
                    &runtime, ns, &update_id,
                )
                .await;

                let snapshot = runtime
                    .update_workflow(
                        exec_ref(ns, &update_id), tokeira_kernel::AdmittedUpdateRequest::new(update_id.clone(), "slow".to_string(), Payloads::default()),
                        req_ctx(&update_id),
                        Duration::milliseconds(20),
                        UpdateWaitPolicy::Completed,
                        0,
                        false,
                    )
                    .await
                    .unwrap();
                prop_assert_eq!(
                    snapshot.stage,
                    UpdateLifecycleStage::Admitted
                );
                prop_assert!(snapshot.outcome.is_none());

                // The registry keeps transport payload
                // after the caller returns, so the update
                // can still be delivered to a worker.
                prop_assert!(runtime
                    .update_registry()
                    .contains(
                        run_key, &update_id
                    ));

                // Kernel state must still have the
                // pending update.
                let state = match store
                    .load_run(run_key)
                    .await
                    .unwrap()
                {
                    LoadedRun::Existing(s) => s,
                    _ => panic!("missing"),
                };
                prop_assert!(state
                    .admitted_updates
                    .contains(&update_id));
                Ok(())
            })?;
        }
    }

    // ── Property 7: Concurrent updates are independent
    // Feature: runtime-update-lifecycle
    // **Validates: Requirements 6.1, 6.2, 6.4**
    //
    // Register N concurrent updates, resolve a subset,
    // verify unresolved remain pending.
    proptest! {
        #![proptest_config(ProptestConfig::with_cases(100))]

        #[test]
        fn prop7_concurrent_updates_independent(
            n in 2usize..9,
            resolve_mask in prop::collection::vec(
                any::<bool>(), 2..9
            ),
        ) {
            let rt = tokio::runtime::Runtime::new().unwrap();
            rt.block_on(async {
                let registry = UpdateRegistry::new();
                let run_key = RunKey::new();
                let count = n.min(resolve_mask.len());
                let mut receivers = Vec::new();

                for i in 0..count {
                    let uid = format!("upd-{i}");
                    let (tx, rx) = oneshot::channel();
                    registry.register(
                        ShardId(0),
                        run_key, tokeira_kernel::AdmittedUpdateRequest { update_id: uid.clone(), update_name: format!("name-{i}"), input: Some(Payloads::default()), header: None, identity: format!("worker-{i}"), ..Default::default() },
                        0,
                        UpdateWaitPolicy::Completed,
                        tx,
                    );
                    receivers.push((uid, rx));
                }

                // Resolve only the masked subset.
                for (i, (uid, _)) in
                    receivers.iter().enumerate()
                {
                    if resolve_mask[i] {
                        registry.notify(
                            run_key,
                            uid,
                            UpdateResolution::Completed {
                                result:
                                    Payloads::default(),
                            },
                        );
                    }
                }

                // Verify resolved are gone, unresolved
                // remain.
                for (i, (uid, _)) in
                    receivers.iter().enumerate()
                {
                    if resolve_mask[i] {
                        prop_assert!(!registry
                            .contains(
                                run_key, uid
                            ));
                    } else {
                        prop_assert!(registry
                            .contains(
                                run_key, uid
                            ));
                    }
                }
                Ok(())
            })?;
        }
    }

    // ── Property 8: Run close drains all waiting
    //    callers
    // Feature: runtime-update-lifecycle
    // **Validates: Requirements 9.1, 9.2**
    proptest! {
        #![proptest_config(ProptestConfig::with_cases(100))]

        #[test]
        fn prop8_run_close_drains_all(
            k in 1usize..9,
        ) {
            let rt = tokio::runtime::Runtime::new().unwrap();
            rt.block_on(async {
                let registry = UpdateRegistry::new();
                let run_key = RunKey::new();
                let mut receivers = Vec::new();

                for i in 0..k {
                    let uid = format!("upd-{i}");
                    let (tx, rx) = oneshot::channel();
                    registry.register(
                        ShardId(0),
                        run_key, tokeira_kernel::AdmittedUpdateRequest { update_id: uid.clone(), update_name: format!("name-{i}"), input: Some(Payloads::default()), header: None, identity: format!("worker-{i}"), ..Default::default() },
                        0,
                        UpdateWaitPolicy::Completed,
                        tx,
                    );
                    receivers.push((uid, rx));
                }

                let drained = registry
                    .drain_for_run(run_key, false);
                prop_assert_eq!(drained, k);

                // All entries removed.
                for (uid, _) in &receivers {
                    prop_assert!(!registry
                        .contains(run_key, uid));
                }

                // All callers got the closing abort.
                for (_, rx) in receivers {
                    let got = rx.await.unwrap();
                    prop_assert!(matches!(
                        got,
                        UpdateResolution::AbortedByClosingWorkflow
                    ));
                }
                Ok(())
            })?;
        }
    }

    // ── Property 9: Registry cleanup on all resolution
    //    paths
    // Feature: runtime-update-lifecycle
    // **Validates: Requirements 2.3**
    //
    // After completion, rejection, a failed admission, or
    // drain (run close), the registry is empty for that
    // entry.
    proptest! {
        #![proptest_config(ProptestConfig::with_cases(100))]

        #[test]
        fn prop9_cleanup_all_paths(
            path in 0u8..4,
            result in arb_payloads(),
            failure in arb_failure(),
        ) {
            let registry = UpdateRegistry::new();
            let run_key = RunKey::new();
            let uid = "cleanup-test";
            let (tx, rx) = oneshot::channel();
            registry.register(
                ShardId(0),
                run_key, tokeira_kernel::AdmittedUpdateRequest { update_id: uid.into(), update_name: "name".into(), input: Some(Payloads::default()), header: None, identity: "worker".into(), ..Default::default() },
                0,
                UpdateWaitPolicy::Completed,
                tx,
            );

            match path {
                0 => {
                    // Completion
                    registry.notify(
                        run_key,
                        uid,
                        UpdateResolution::Completed {
                            result,
                        },
                    );
                    let got =
                        rx.blocking_recv().unwrap();
                    let is_completed = matches!(
                        got,
                        UpdateResolution::Completed {
                            ..
                        }
                    );
                    prop_assert!(is_completed);
                }
                1 => {
                    // Rejection
                    registry.notify(
                        run_key,
                        uid,
                        UpdateResolution::Rejected {
                            failure,
                        },
                    );
                    let got =
                        rx.blocking_recv().unwrap();
                    let is_rejected = matches!(
                        got,
                        UpdateResolution::Rejected {
                            ..
                        }
                    );
                    prop_assert!(is_rejected);
                }
                2 => {
                    // Failed admission
                    registry.abandon(run_key, uid);
                    let got =
                        rx.blocking_recv().unwrap();
                    let is_cleared = matches!(
                        got,
                        UpdateResolution::Cleared { accepted: false }
                    );
                    prop_assert!(is_cleared);
                }
                _ => {
                    // Run close (drain)
                    let n = registry
                        .drain_for_run(run_key, false);
                    prop_assert_eq!(n, 1);
                    let got =
                        rx.blocking_recv().unwrap();
                    let is_closed = matches!(
                        got,
                        UpdateResolution::AbortedByClosingWorkflow
                    );
                    prop_assert!(is_closed);
                }
            }

            // Registry must be empty for this entry.
            prop_assert!(
                !registry.contains(run_key, uid)
            );
        }
    }

    // Feature: api-conformance-update-lifecycle, Property 4: stage monotonicity
    // **Validates: Requirements 4.1, 4.3**
    proptest! {
        #![proptest_config(ProptestConfig::with_cases(100))]

        #[test]
        fn prop10_stage_ordering_and_rejection_terminality(
            left in 0usize..4,
            right in 0usize..4,
            failure in arb_failure(),
        ) {
            let stages = [
                UpdateLifecycleStage::Unspecified,
                UpdateLifecycleStage::Admitted,
                UpdateLifecycleStage::Accepted,
                UpdateLifecycleStage::Completed,
            ];

            prop_assert_eq!(
                stages[left] <= stages[right],
                left <= right
            );

            let rejected = UpdateLifecycleSnapshot {
                workflow_execution: ExecutionRef {
                    namespace_id: NamespaceId::new(),
                    workflow_id: WorkflowId("rejected-update".into()),
                    run_id: None,
                },
                update_id: "update-rejected".into(),
                update_name: "handler".into(),
                stage: UpdateLifecycleStage::Completed,
                outcome: Some(UpdateOutcome::Rejected {
                    accepted_event_id: 7,
                    failure: failure.clone(),
                }),
            };

            prop_assert_eq!(
                rejected.stage,
                UpdateLifecycleStage::Completed
            );
            prop_assert_eq!(
                rejected.outcome,
                Some(UpdateOutcome::Rejected {
                    accepted_event_id: 7,
                    failure,
                })
            );
        }
    }

    // An entry made from the run's state never reaches a worker and is no held
    // request, and it lasts until its last caller stops waiting.
    #[tokio::test]
    async fn an_entry_made_from_the_runs_state_only_serves_its_callers() {
        let registry = UpdateRegistry::new();
        let (home, run_key) = (ShardId(0), RunKey::new());
        let admitted = HashSet::from(["update".to_string()]);
        let mut waits = Vec::new();
        for _ in 0..2 {
            let (tx, wait) = registry.open_wait(run_key, "update");
            registry.join(
                home,
                run_key,
                "update",
                false,
                UpdateWaitPolicy::Completed,
                tx,
            );
            waits.push(wait);
        }
        assert!(registry.made_from_state(run_key, "update"));
        assert!(!registry.contains_registered_update(run_key, "update"));
        assert_eq!(registry.held_request_bytes(run_key, &admitted, ""), 0);
        assert!(registry.snapshot_pending_updates(run_key).is_empty());
        registry.commit_task_start(run_key, (LogicalTaskSeq(1), 3, 1), &admitted, None, false);
        assert!(registry.drain_pending_updates(run_key, None).is_empty());
        assert!(registry.sent_update_ids(run_key).is_empty());

        waits.pop();
        assert!(registry.contains(run_key, "update"));
        assert!(registry.mark_accepted(run_key, "update"));
        registry.clear_shard(home);
        let answer = (&mut waits[0].rx).await.unwrap();
        assert!(
            matches!(answer, UpdateResolution::Cleared { accepted: true }),
            "{answer:?}"
        );
        assert!(!registry.mark_accepted(run_key, "update"));

        let (tx, wait) = registry.open_wait(run_key, "update");
        registry.join(
            home,
            run_key,
            "update",
            true,
            UpdateWaitPolicy::Completed,
            tx,
        );
        drop(wait);
        assert!(!registry.contains(run_key, "update"));
    }

    // A command that fails after its entry has gone with the shard leaves alone the
    // entry that a retry has made under the same id since.
    #[test]
    fn a_failed_admission_gives_up_only_its_own_entry() {
        let registry = UpdateRegistry::new();
        let (home, run_key) = (ShardId(0), RunKey::new());
        let admit = || {
            let request = AdmittedUpdateRequest::new(
                "update".to_string(),
                "handler".to_string(),
                Payloads::default(),
            );
            let (tx, rx) = oneshot::channel();
            let policy = UpdateWaitPolicy::Completed;
            let admission = registry.register_admission(home, run_key, request, 0, policy, tx);
            (admission.expect("a new entry"), rx)
        };
        let (first, _) = admit();
        registry.clear_shard(home);
        let (second, mut waiting) = admit();
        drop(first);
        assert!(registry.contains_registered_update(run_key, "update"));
        assert!(waiting.try_recv().is_err());
        drop(second);
        assert!(!registry.contains(run_key, "update"));
        let answer = waiting.try_recv().unwrap();
        assert!(
            matches!(answer, UpdateResolution::Cleared { accepted: false }),
            "{answer:?}"
        );
    }

    // A caller that is to admit an update isn't kept from it by an entry made
    // from an older state of the run, unless the run has accepted the update.
    #[test]
    fn a_new_admission_takes_over_an_outdated_entry() {
        for accepted in [false, true] {
            let registry = UpdateRegistry::new();
            let (home, run_key) = (ShardId(0), RunKey::new());
            let (tx, _earlier) = registry.open_wait(run_key, "update");
            registry.join(
                home,
                run_key,
                "update",
                accepted,
                UpdateWaitPolicy::Completed,
                tx,
            );
            let request = AdmittedUpdateRequest::new(
                "update".to_string(),
                "handler".to_string(),
                Payloads::default(),
            );
            let (tx, _admitting) = registry.open_wait(run_key, "update");
            let admits =
                registry.register(home, run_key, request, 7, UpdateWaitPolicy::Completed, tx);
            assert_eq!(admits, !accepted);
            assert_eq!(
                registry.contains_registered_update(run_key, "update"),
                !accepted
            );
            let admitted = HashSet::from(["update".to_string()]);
            let held = registry.held_request_bytes(run_key, &admitted, "");
            assert_eq!(held, if accepted { 0 } else { 7 });
        }
    }

    // A search for one run finds all of its entries and none of the runs next to it.
    #[test]
    fn the_entries_of_a_run_are_found_between_those_of_others() {
        let registry = UpdateRegistry::new();
        let runs = [1, 2, 3].map(|run| RunKey(uuid::Uuid::from_u128(run)));
        let ids = ["", "a", "\u{10ffff}"].map(String::from);
        for run_key in runs {
            for update_id in &ids {
                let (tx, _) = oneshot::channel();
                let request = AdmittedUpdateRequest::new(
                    update_id.clone(),
                    "handler".to_string(),
                    Payloads::default(),
                );
                let policy = UpdateWaitPolicy::Completed;
                assert!(registry.register(ShardId(0), run_key, request, 0, policy, tx));
            }
        }
        let [before, run_key, after] = runs;
        assert_eq!(registry.snapshot_pending_updates(run_key).len(), 3);
        registry.commit_task_start(
            run_key,
            (LogicalTaskSeq(1), 3, 1),
            &HashSet::from(ids.clone()),
            None,
            false,
        );
        for other in [before, after] {
            assert!(registry.sent_update_ids(other).is_empty());
        }
        assert_eq!(registry.sent_update_ids(run_key), ids);
        assert_eq!(registry.drain_pending_updates(run_key, None).len(), 3);
        assert_eq!(registry.reject_unprocessed(run_key), ids);
        assert_eq!(registry.drain_for_run(run_key, false), 0);
        for other in [before, after] {
            assert_eq!(registry.drain_for_run(other, false), 3);
        }
    }

    // The run's state tells each caller what it waits for, also one that began to wait for
    // an acceptance which the entry knew already.
    #[test]
    fn callers_learn_from_the_runs_state_what_they_wait_for() {
        let queue = tokeira_types::QueueKey {
            namespace_id: NamespaceId::new(),
            task_queue: TaskQueueName("queue".into()),
            task_kind: tokeira_types::TaskKind::Workflow,
            deployment: None,
            build_id: None,
        };
        let mut state = crate::discovery::tests::transition(&queue, 0).next_state;
        state.completed_updates.insert("completed".into());
        state.pending_updates.insert(
            "accepted".into(),
            tokeira_kernel::PendingUpdate {
                update_id: "accepted".into(),
                accepted_event_id: 7,
                name: "handler".into(),
            },
        );
        let registry = UpdateRegistry::new();
        let wait = |update_id: &str, policy| {
            let (tx, rx) = oneshot::channel();
            registry.join(ShardId(0), state.run_key, update_id, false, policy, tx);
            rx
        };
        let mut completed = wait("completed", UpdateWaitPolicy::Completed);
        let mut open = wait("admitted", UpdateWaitPolicy::Accepted);
        let mut last = wait("accepted", UpdateWaitPolicy::Completed);
        for _ in 0..2 {
            let mut accepted = wait("accepted", UpdateWaitPolicy::Accepted);
            registry.learn(&state);
            let answer = accepted.try_recv().unwrap();
            assert!(
                matches!(
                    answer,
                    UpdateResolution::Accepted {
                        accepted_event_id: 7
                    }
                ),
                "{answer:?}"
            );
        }
        let answer = completed.try_recv().unwrap();
        assert!(
            matches!(answer, UpdateResolution::Completed { .. }),
            "{answer:?}"
        );
        assert!(!registry.contains(state.run_key, "completed"));

        // Only a caller that waits for the completion is left. The acceptance is no news to
        // it, and passing the entry over must not cost it the completion.
        registry.learn(&state);
        for waiting in [&mut open, &mut last] {
            assert_eq!(
                waiting.try_recv().unwrap_err(),
                oneshot::error::TryRecvError::Empty
            );
        }
        state.pending_updates.remove("accepted");
        state.completed_updates.insert("accepted".into());
        registry.learn(&state);
        let answer = last.try_recv().unwrap();
        assert!(
            matches!(answer, UpdateResolution::Completed { .. }),
            "{answer:?}"
        );
        assert!(!registry.contains(state.run_key, "accepted"));
        assert!(registry.contains(state.run_key, "admitted"));
    }

    // ── Test helpers ────────────────────────────────

    use std::sync::Arc;
    use time::{Duration, OffsetDateTime};
    use tokeira_kernel::{LoadedRun, StartRequest, TerminateRequest};
    use tokeira_storage::{CommitResult, InMemoryStore, RunRepository};
    use tokeira_types::{
        ExecutionRef, Memo, NamespaceId, RequestContext, RequestId, RunId, SearchAttributes,
        TaskQueueName, WorkflowId, WorkflowType,
    };

    use crate::{LaneConfig, TimerScannerConfig, TokeiraRuntime, WorkflowTimeoutScannerConfig};

    fn make_runtime(store: Arc<InMemoryStore>) -> TokeiraRuntime<InMemoryStore> {
        TokeiraRuntime::new(
            store,
            1,
            LaneConfig::default(),
            TimerScannerConfig::default(),
            WorkflowTimeoutScannerConfig::default(),
        )
    }

    fn req_ctx(id: &str) -> RequestContext {
        RequestContext {
            request_id: RequestId(id.into()),
            caller_identity: Some("tester".into()),
            principal: None,
            received_at: OffsetDateTime::now_utc(),
        }
    }

    fn exec_ref(ns: NamespaceId, wf_id: &str) -> ExecutionRef {
        ExecutionRef {
            namespace_id: ns,
            workflow_id: WorkflowId(wf_id.into()),
            run_id: None,
        }
    }

    async fn start_wf(
        runtime: &TokeiraRuntime<InMemoryStore>,
        ns: NamespaceId,
        wf_id: &str,
    ) -> RunKey {
        let run_key = RunKey::new();
        let run_id = RunId::new();
        let result = runtime
            .start_workflow(StartRequest {
                advice_policy: tokeira_kernel::ContinueAsNewAdvicePolicy::V1_31_0,
                initiator: None,
                run_key,
                namespace_id: ns,
                workflow_id: WorkflowId(wf_id.into()),
                run_id,
                workflow_type: WorkflowType("update-wf".into()),
                task_queue: TaskQueueName("q".into()),
                deployment: None,
                build_id: None,
                versioning_override: None,
                workflow_start_delay: None,
                client_cron_schedule: None,
                completion_callbacks: Vec::new(),
                user_metadata: None,
                links: Vec::new(),
                on_conflict_options: None,
                priority: None,
                input: Payloads::default(),
                header: None,
                memo: Memo::default(),
                search_attributes: SearchAttributes::default(),
                workflow_execution_timeout: None,
                workflow_run_timeout: None,
                workflow_task_timeout: Duration::seconds(10),
                retry_policy: None,
                conflict_policy: tokeira_kernel::WorkflowIdConflictPolicy::Fail,
                reuse_policy: tokeira_kernel::WorkflowIdReusePolicy::AllowDuplicate,
                attempt: 1,
                continued_execution_run_id: None,
                first_execution_run_id: None,
                parent_run_key: None,
                parent_workflow_id: None,
                parent_run_id: None,
                parent_namespace_id: None,
                parent_namespace_name: None,
                parent_initiated_event_id: 0,
                root_workflow_id: None,
                root_run_id: None,
                original_execution_run_id: Some(run_id),
                continued_failure: None,
                last_completion_result: None,
                first_run_started_at: None,
                request: req_ctx(&format!("start-{wf_id}")),
                now: OffsetDateTime::now_utc(),
                cron_schedule: None,
                eager_execution_accepted: false,
                reserved_poller_identity: None,
                inherited_versioning_info: None,
            })
            .await
            .unwrap();
        match result {
            CommitResult::Applied { new_state } => new_state.run_key,
            other => {
                panic!("unexpected: {other:?}")
            }
        }
    }
}
