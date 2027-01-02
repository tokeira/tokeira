//! Fault seams for crash exploration; every ordinary operation reaches the supplied store.

use anyhow::{Result, bail};
use async_trait::async_trait;
use std::{
    collections::{BTreeMap, VecDeque},
    ops::Deref,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU8, AtomicUsize, Ordering},
    },
    time::Duration,
};
use time::OffsetDateTime;
use tokeira_kernel::{HistoryEvent, HistoryEventKind, LoadedRun, Transition};
use tokeira_observability::BackgroundLoopLabel;
use tokeira_storage::{
    ActivityDispatchIdentity, BacklogEntry, BacklogPersistError, CommitResult, DeleteRunRequest,
    DeleteRunResult, DispatchableActivityTask, DispatchableWorkflowTask, DueActivityDispatch,
    DueTimer, InMemoryStore, PairCommitResult, RecoveryCursor, RecoveryPage, RequestRecord,
    RunBulkWrite, RunHistoryStats, RunRepository, StaleTimer, TransitionAuditRecord,
    WorkflowDiscoveryRange, WorkflowDispatchPage, WorkflowDispatchPosition, WriteFence,
    codec::{self, BlobFormatError},
    previous_release::codec as previous_codec,
};
use tokeira_types::{
    ExecutionRef, NamespaceId, QueueKey, RequestId, RunId, RunKey, ShardId, TransitionSeq,
    WorkflowId,
};
use tokio::{
    sync::{Barrier, mpsc},
    time::timeout,
};

/// The next call for this run that waits twice once it has its result: until the test knows, and
/// until the test lets it go on.
type HeldCall = Mutex<Option<(RunKey, Arc<Barrier>)>>;

/// Meet the other side of a held call, or say after a minute what nobody came for.
pub(crate) async fn meets(other: &Barrier, what: &str) {
    let met = timeout(Duration::from_secs(60), other.wait()).await;
    assert!(met.is_ok(), "nobody came within a minute: {what}");
}

async fn waits_if_held(next: &HeldCall, run: RunKey, call: &str) {
    let test = next.lock().unwrap().take_if(|(key, _)| *key == run);
    if let Some((_, test)) = test {
        meets(&test, &format!("{call} has its result")).await;
        meets(&test, &format!("{call} may go on")).await;
    }
}

/// What becomes of one commit that carries a request ID.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RequestFault {
    /// The store fails before it writes anything.
    Refuse,
    /// The store commits, and the caller sees an error.
    LoseReply,
    /// The home's lease was lost before the write.
    NotOwner,
}

/// What becomes of a commit that gets no answer. The caller sees an error in either case.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Unanswered {
    /// The store has applied it.
    Applied,
    /// The store can still apply it. The test does so with what it finds in
    /// [`TestRepository::late`], or it never happens.
    Late,
}

pub(crate) type Repository = TestRepository<InMemoryStore>;

#[derive(Debug, Default)]
pub(crate) struct TestRepository<R> {
    pub(crate) inner: R,
    #[cfg(feature = "dsql-integration")]
    pub(crate) destination_gate: Mutex<Option<DestinationGate>>,
    #[cfg(feature = "dsql-integration")]
    pub(crate) point_reads: Mutex<Vec<(RunKey, i64)>>,
    pub(super) refuse_pair: AtomicBool,
    pub(super) single_event_reads: AtomicUsize,
    pub(super) child_pair_calls: AtomicUsize,
    pub(super) hold_child_pair: AtomicBool,
    pub(super) child_pair_entered: tokio::sync::Notify,
    pub(super) child_pair_release: tokio::sync::Notify,
    pub(super) contender_pair: Mutex<Option<(Transition, Transition)>>,
    pub(super) fail_reset: AtomicBool,
    pub(super) lose_publication_reply: AtomicBool,
    pub(super) lose_outbound_reply: AtomicU8,
    pub(crate) fail_outbound_before: AtomicU8,
    pub(super) lose_child_seed_reply: AtomicBool,
    pub(super) lose_retirement: AtomicU8,
    pub(super) lose_expansion: AtomicU8,
    pub(super) missed_probe: Mutex<Option<RunKey>>,
    pub(crate) hold_discovery: AtomicBool,
    pub(super) hold_child_releases: AtomicBool,
    pub(super) reconcile_calls: AtomicUsize,
    pub(super) source_transition_before_outcome: Mutex<Option<Transition>>,
    pub(super) outbound_committed: Arc<tokio::sync::Notify>,
    pub(super) metadata_before_commit: Mutex<VecDeque<Transition>>,
    pub(super) metadata_commit_calls: AtomicUsize,
    pub(super) transition_before_destination: Mutex<Option<Transition>>,
    /// The next load of this run finds nothing.
    pub(crate) missed_load: Mutex<Option<RunKey>>,
    /// These commit right after the next load of this run.
    pub(crate) after_load: Mutex<Option<(RunKey, Vec<Transition>)>>,
    /// Holds the next load of a run.
    pub(crate) held_load: HeldCall,
    /// Holds the next commit that closes a run and starts the one after it.
    pub(crate) held_pair: HeldCall,
    /// Holds the next commit to a run that comes from another one.
    pub(crate) held_outbound: HeldCall,
    /// The next commit of a lane to this run gets no answer, alone or with the run that
    /// follows it.
    pub(crate) unanswered: Mutex<Option<(RunKey, Unanswered)>>,
    /// The commit that the store hasn't applied yet.
    pub(crate) late: Mutex<Option<Transition>>,
    /// The state of this run is damaged, for the reads that outbound work makes.
    pub(super) damaged: Mutex<Option<RunKey>>,
    /// What this node can't read, as one of 0.9.1.
    pub(crate) older_reader: Mutex<OlderReader>,
    /// Each write that this node has made to a run, with the lease that admitted
    /// it. Work that another run sent has the lease of its sender besides.
    pub(crate) writes: Mutex<Vec<(RunKey, Vec<WriteFence>)>>,
    /// Applied in order to the next commits that carry a request ID.
    /// `None` lets one through.
    pub(crate) request_faults: Mutex<VecDeque<Option<RequestFault>>>,
    /// Every request ID that reached a commit, and when it did.
    pub(crate) requests: Mutex<Vec<(RequestId, tokio::time::Instant)>>,
    /// How many of the next lookups of a run get no answer.
    pub(crate) silent_lookups: AtomicUsize,
    /// Gets the loop and the home of each look for timers and for outgoing work, once it has
    /// read.
    pub(super) looks: Mutex<Option<mpsc::UnboundedSender<(BackgroundLoopLabel, ShardId)>>>,
}

/// How a node of 0.9.1 meets what this release has written.
#[derive(Debug, Default)]
pub(crate) enum OlderReader {
    /// It reads everything.
    #[default]
    Everything,
    /// It reads these workflows only as far as they are given here.
    UpTo(BTreeMap<WorkflowId, ReadableUpTo>),
    /// 0.9.1's own decoders say what it reads, and what an event says to it.
    Decoders,
}

/// The last transition whose state, and the last event, that 0.9.1 can read of
/// a run. `None` stands for all.
#[derive(Clone, Copy, Debug)]
pub(crate) struct ReadableUpTo {
    pub(crate) state: Option<TransitionSeq>,
    pub(crate) event: Option<i64>,
}

/// The error of 0.9.1's decoder for an envelope that it doesn't know.
fn unknown_to_0_9_1(kind: &'static str, run_key: RunKey, observed: u32) -> anyhow::Error {
    BlobFormatError {
        kind,
        run_key,
        observed,
    }
    .into()
}

impl<R: RunRepository + 'static> TestRepository<R> {
    /// A run's state as this node's release reads it.
    fn readable_state(&self, loaded: LoadedRun) -> Result<LoadedRun> {
        let LoadedRun::Existing(state) = &loaded else {
            return Ok(loaded);
        };
        match &*self.older_reader.lock().unwrap() {
            OlderReader::Everything => {}
            OlderReader::UpTo(limits) => {
                let limit = limits.get(&state.workflow_id).and_then(|limit| limit.state);
                if limit.is_some_and(|limit| state.transition_seq > limit) {
                    // The next envelope after the one that 0.9.1 writes.
                    let observed = previous_codec::WORKFLOW_STATE_ENVELOPE_VERSION + 1;
                    let kind = "workflow_hot.state_data";
                    return Err(unknown_to_0_9_1(kind, state.run_key, observed));
                }
            }
            OlderReader::Decoders => {
                let stored = codec::encode_workflow_state(state)?;
                previous_codec::decode_workflow_state(state.run_key, &stored)?;
            }
        }
        Ok(loaded)
    }

    /// Events of a run as this node's release reads them.
    async fn readable_events(
        &self,
        run: RunKey,
        events: Vec<HistoryEvent>,
    ) -> Result<Vec<HistoryEvent>> {
        if matches!(*self.older_reader.lock().unwrap(), OlderReader::Everything) {
            return Ok(events);
        }
        let identity = self.inner.load_run_identity(run).await?;
        if let OlderReader::UpTo(limits) = &*self.older_reader.lock().unwrap() {
            let limit = identity.and_then(|(_, workflow)| limits.get(&workflow)?.event);
            if limit.is_some_and(|limit| events.iter().any(|event| event.event_id > limit)) {
                let observed = previous_codec::HISTORY_BATCH_ENVELOPE_VERSION + 1;
                return Err(unknown_to_0_9_1("history_batch.events_data", run, observed));
            }
            return Ok(events);
        }
        let mut read = Vec::new();
        for event in events {
            // A batch is stored as one value, so one event can hide its
            // neighbours.
            let batch = self.inner.read_history_batch(run, event.event_id).await?;
            let stored = codec::encode_history_events(&batch)?;
            let older = previous_codec::decode_history_events(run, &stored)?;
            let bytes = previous_codec::encode_history_events(&older)?;
            let seen = codec::decode_history_events(run, &bytes)?;
            read.extend(
                seen.into_iter()
                    .filter(|seen| seen.event_id == event.event_id),
            );
        }
        Ok(read)
    }

    fn wrote(&self, run: RunKey, leases: Vec<WriteFence>) {
        self.writes.lock().unwrap().push((run, leases));
    }
}

impl Repository {
    pub(crate) fn over(inner: InMemoryStore) -> Self {
        Self {
            inner,
            ..Self::default()
        }
    }
}

impl<R> TestRepository<R> {
    fn take_request_fault(&self, transition: &Transition) -> Option<RequestFault> {
        let recorded = transition.request_dedupe_ops.first();
        // A cancel keeps no request record: the ID is only in the event that it writes.
        let cancelled = || {
            transition
                .history_events
                .iter()
                .find_map(|event| match &event.kind {
                    HistoryEventKind::WorkflowExecutionCancelRequested { request_id, .. } => {
                        Some(RequestId(request_id.clone()))
                    }
                    _ => None,
                })
        };
        let request = recorded
            .map(|op| op.request_id.clone())
            .or_else(cancelled)?;
        self.requests
            .lock()
            .unwrap()
            .push((request, tokio::time::Instant::now()));
        self.request_faults.lock().unwrap().pop_front().flatten()
    }
}

#[cfg(feature = "dsql-integration")]
#[derive(Debug)]
pub(crate) struct DestinationGate {
    pub(crate) entered: tokio::sync::oneshot::Sender<tokeira_storage::DeliveryGuard>,
    pub(crate) resume: tokio::sync::oneshot::Receiver<()>,
}

impl<R> TestRepository<R> {
    /// A repository whose pending rows only an explicit drive can take.
    pub(crate) fn held(inner: R) -> Self {
        Self {
            inner,
            hold_discovery: AtomicBool::new(true),
            #[cfg(feature = "dsql-integration")]
            destination_gate: Default::default(),
            #[cfg(feature = "dsql-integration")]
            point_reads: Default::default(),
            refuse_pair: Default::default(),
            single_event_reads: Default::default(),
            child_pair_calls: Default::default(),
            hold_child_pair: Default::default(),
            child_pair_entered: Default::default(),
            child_pair_release: Default::default(),
            contender_pair: Default::default(),
            fail_reset: Default::default(),
            lose_publication_reply: Default::default(),
            lose_outbound_reply: Default::default(),
            fail_outbound_before: Default::default(),
            lose_child_seed_reply: Default::default(),
            lose_retirement: Default::default(),
            lose_expansion: Default::default(),
            missed_probe: Default::default(),
            hold_child_releases: Default::default(),
            reconcile_calls: Default::default(),
            source_transition_before_outcome: Default::default(),
            outbound_committed: Default::default(),
            metadata_before_commit: Default::default(),
            metadata_commit_calls: Default::default(),
            transition_before_destination: Default::default(),
            missed_load: Default::default(),
            after_load: Default::default(),
            held_load: Default::default(),
            held_pair: Default::default(),
            held_outbound: Default::default(),
            unanswered: Default::default(),
            late: Default::default(),
            damaged: Default::default(),
            older_reader: Default::default(),
            writes: Default::default(),
            request_faults: Default::default(),
            requests: Default::default(),
            silent_lookups: Default::default(),
            looks: Default::default(),
        }
    }

    fn takes_unanswered(&self, run: RunKey) -> Option<Unanswered> {
        let planned = self
            .unanswered
            .lock()
            .unwrap()
            .take_if(|(key, _)| *key == run);
        planned.map(|(_, what)| what)
    }

    /// Tell the test that a look has read.
    fn looked(&self, background_loop: BackgroundLoopLabel, home: ShardId) {
        if let Some(looks) = &*self.looks.lock().unwrap() {
            // The test that listens may be over.
            let _ = looks.send((background_loop, home));
        }
    }
}

impl<R> Deref for TestRepository<R> {
    type Target = R;
    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}

#[async_trait]
impl<R: RunRepository + 'static> RunRepository for TestRepository<R> {
    fn wakes(&self) -> std::sync::Arc<tokeira_storage::StoreWakes> {
        self.inner.wakes()
    }

    async fn read_published_preparations(
        &self,
        home: tokeira_types::ShardId,
        bound: tokeira_storage::ScanBound<uuid::Uuid>,
        after: Option<uuid::Uuid>,
        limit: usize,
    ) -> anyhow::Result<tokeira_storage::OutboundPage<uuid::Uuid, tokeira_storage::PreparationToken>>
    {
        let page = self
            .inner
            .read_published_preparations(home, bound, after, limit);
        let page = page.await;
        self.looked(BackgroundLoopLabel::Outgoing, home);
        page
    }

    async fn complete_run_preparation(
        &self,
        token: tokeira_storage::PreparationToken,
        fence: tokeira_storage::WriteFence,
    ) -> anyhow::Result<bool> {
        self.inner.complete_run_preparation(token, fence).await
    }

    async fn commit_successor_fallback(
        &self,
        run: tokeira_types::RunKey,
        closing: tokeira_kernel::Transition,
        start: Box<tokeira_kernel::StartRequest>,
        fence: tokeira_storage::WriteFence,
    ) -> anyhow::Result<tokeira_storage::CommitResult> {
        self.inner
            .commit_successor_fallback(run, closing, start, fence)
            .await
    }

    async fn find_run_preparation(
        &self,
        request_key: &str,
    ) -> anyhow::Result<Option<tokeira_storage::PreparationToken>> {
        self.inner.find_run_preparation(request_key).await
    }

    async fn prepare_run_publication(
        &self,
        preparation: Box<tokeira_storage::RunPreparation>,
        fence: tokeira_storage::WriteFence,
    ) -> anyhow::Result<tokeira_storage::PreparationToken> {
        if self.fail_reset.load(Ordering::SeqCst) && preparation.successor_intent.is_none() {
            bail!("injected reset preparation failure");
        }
        self.inner.prepare_run_publication(preparation, fence).await
    }

    async fn publish_prepared_run(
        &self,
        token: tokeira_storage::PreparationToken,
        fence: tokeira_storage::WriteFence,
    ) -> anyhow::Result<tokeira_storage::PublicationResult> {
        let result = self.inner.publish_prepared_run(token, fence).await?;
        if self.lose_publication_reply.swap(false, Ordering::SeqCst) {
            bail!("injected lost publication reply after commit");
        }
        Ok(result)
    }

    async fn abandon_prepared_run(
        &self,
        token: tokeira_storage::PreparationToken,
        fence: tokeira_storage::WriteFence,
    ) -> anyhow::Result<bool> {
        self.inner.abandon_prepared_run(token, fence).await
    }

    async fn read_operation_page(
        &self,
        home: tokeira_types::ShardId,
        kind: tokeira_kernel::OperationKind,
        bound: tokeira_storage::ScanBound<tokeira_kernel::OperationKey>,
        after: Option<tokeira_kernel::OperationKey>,
        limit: usize,
    ) -> anyhow::Result<
        tokeira_storage::OutboundPage<tokeira_kernel::OperationKey, tokeira_storage::OperationRow>,
    > {
        if self.hold_discovery.load(Ordering::SeqCst) {
            bail!("discovery held by test");
        }
        let page = self
            .inner
            .read_operation_page(home, kind, bound, after, limit);
        let page = page.await;
        self.looked(BackgroundLoopLabel::Outgoing, home);
        page
    }
    async fn read_intent_page(
        &self,
        home: tokeira_types::ShardId,
        bound: tokeira_storage::ScanBound<tokeira_storage::IntentKey>,
        after: Option<tokeira_storage::IntentKey>,
        limit: usize,
    ) -> anyhow::Result<
        tokeira_storage::OutboundPage<
            tokeira_storage::IntentKey,
            tokeira_storage::IntentDescriptor,
        >,
    > {
        if self.hold_discovery.load(Ordering::SeqCst) {
            bail!("discovery held by test");
        }
        let page = self.inner.read_intent_page(home, bound, after, limit).await;
        self.looked(BackgroundLoopLabel::Outgoing, home);
        page
    }
    async fn load_intent(
        &self,
        key: tokeira_storage::IntentKey,
    ) -> anyhow::Result<Option<tokeira_storage::IntentRow>> {
        self.inner.load_intent(key).await
    }
    async fn reconcile_outbound_run(
        &self,
        home: tokeira_types::ShardId,
        run: tokeira_types::RunKey,
        fence: tokeira_storage::WriteFence,
    ) -> anyhow::Result<()> {
        self.reconcile_calls.fetch_add(1, Ordering::SeqCst);
        self.inner.reconcile_outbound_run(home, run, fence).await
    }
    async fn expand_close_batch(
        &self,
        key: tokeira_storage::IntentKey,
        fence: tokeira_storage::WriteFence,
    ) -> anyhow::Result<bool> {
        if self.lose_expansion.fetch_and(!1, Ordering::SeqCst) & 1 != 0 {
            bail!("injected interruption before batch expansion");
        }
        let result = self.inner.expand_close_batch(key, fence).await?;
        if self.lose_expansion.fetch_and(!2, Ordering::SeqCst) & 2 != 0 {
            bail!("injected lost batch expansion reply");
        }
        Ok(result)
    }
    async fn retire_intent(
        &self,
        proof: tokeira_storage::IntentRetirement,
        fence: tokeira_storage::WriteFence,
    ) -> anyhow::Result<bool> {
        if self.lose_retirement.fetch_and(!1, Ordering::SeqCst) & 1 != 0 {
            bail!("injected interruption before intent retirement");
        }
        let result = self.inner.retire_intent(proof, fence).await?;
        if self.lose_retirement.fetch_and(!2, Ordering::SeqCst) & 2 != 0 {
            bail!("injected lost intent retirement reply");
        }
        Ok(result)
    }
    async fn load_outbound_source(
        &self,
        run: tokeira_types::RunKey,
    ) -> anyhow::Result<tokeira_kernel::LoadedRun> {
        if self
            .missed_probe
            .lock()
            .unwrap()
            .take_if(|key| *key == run)
            .is_some()
        {
            return Ok(LoadedRun::Absent);
        }
        if *self.damaged.lock().unwrap() == Some(run) {
            return codec::decode_workflow_state(run, &[]).map(LoadedRun::Existing);
        }
        self.readable_state(self.inner.load_outbound_source(run).await?)
    }

    async fn commit_outbound_transition(
        &self,
        run: tokeira_types::RunKey,
        transition: tokeira_kernel::Transition,
        guard: tokeira_storage::DeliveryGuard,
        source_fence: tokeira_storage::WriteFence,
        fence: tokeira_storage::WriteFence,
    ) -> anyhow::Result<tokeira_storage::CommitResult> {
        let release = guard.operation().is_some_and(|operation| {
            operation.key.kind == tokeira_kernel::OperationKind::ChildRelease
        }) || matches!(guard, tokeira_storage::DeliveryGuard::Intent(key)
            if key.kind == tokeira_storage::IntentKind::ChildRelease);
        if release && self.hold_child_releases.load(Ordering::SeqCst) {
            bail!("injected held child release before parent deletion");
        }
        let bit = match guard.operation() {
            Some(incarnation) => match (incarnation.key.kind, run == incarnation.key.source_run) {
                (tokeira_kernel::OperationKind::ChildStart, false) => 1,
                (tokeira_kernel::OperationKind::ChildStart, true) => 2,
                (tokeira_kernel::OperationKind::ChildRelease, false) => 4,
                (
                    tokeira_kernel::OperationKind::ExternalSignal
                    | tokeira_kernel::OperationKind::ExternalCancel,
                    false,
                ) => 8,
                (
                    tokeira_kernel::OperationKind::ExternalSignal
                    | tokeira_kernel::OperationKind::ExternalCancel,
                    true,
                ) => 32,
                (tokeira_kernel::OperationKind::NexusStart, true) => 64,
                (tokeira_kernel::OperationKind::NexusCancel, true) => 128,
                _ => 0,
            },
            None => 16,
        };
        if bit != 0 && self.fail_outbound_before.fetch_and(!bit, Ordering::SeqCst) & bit != 0 {
            bail!("injected interruption before outbound commit");
        }
        if guard.operation().is_some_and(|op| op.key.source_run == run) {
            let concurrent = self.source_transition_before_outcome.lock().unwrap().take();
            if let Some(concurrent) = concurrent {
                assert!(matches!(
                    self.inner
                        .commit_transition(run, concurrent, source_fence.clone())
                        .await?,
                    CommitResult::Applied { .. }
                ));
            }
        }
        if guard.operation().is_some_and(|op| op.key.source_run != run) {
            #[cfg(feature = "dsql-integration")]
            {
                let gate = self.destination_gate.lock().unwrap().take();
                if let Some(gate) = gate {
                    gate.entered.send(guard).unwrap();
                    gate.resume.await?;
                }
            }
            let concurrent = self.transition_before_destination.lock().unwrap().take();
            if let Some(concurrent) = concurrent {
                assert!(matches!(
                    self.inner
                        .commit_transition(concurrent.next_state.run_key, concurrent, fence.clone())
                        .await?,
                    CommitResult::Applied { .. }
                ));
            }
        }
        let leases = vec![fence.clone(), source_fence.clone()];
        let result = self
            .inner
            .commit_outbound_transition(run, transition, guard, source_fence, fence)
            .await?;
        if matches!(result, CommitResult::Applied { .. }) {
            self.wrote(run, leases);
        }
        self.outbound_committed.notify_one();
        if bit != 0 && self.lose_outbound_reply.fetch_and(!bit, Ordering::SeqCst) & bit != 0 {
            bail!("injected lost outbound commit reply");
        }
        waits_if_held(&self.held_outbound, run, "the commit from another run").await;
        Ok(result)
    }

    async fn commit_outbound_transition_pair(
        &self,
        run_key: RunKey,
        closing: Transition,
        successor_run_key: RunKey,
        successor: Transition,
        guard: tokeira_storage::DeliveryGuard,
        source_fence: WriteFence,
        fence: WriteFence,
    ) -> Result<PairCommitResult> {
        self.child_pair_calls.fetch_add(1, Ordering::SeqCst);
        if self.hold_child_pair.swap(false, Ordering::SeqCst) {
            self.child_pair_entered.notify_one();
            self.child_pair_release.notified().await;
        }
        if self.refuse_pair.load(Ordering::SeqCst) {
            return Ok(PairCommitResult::SizeRefused);
        }
        if self.fail_outbound_before.fetch_and(!1, Ordering::SeqCst) & 1 != 0 {
            bail!("injected interruption before outbound pair commit");
        }
        let contender = self.contender_pair.lock().unwrap().take();
        if let Some((close, start)) = contender {
            assert!(matches!(
                self.inner
                    .commit_transition_pair(
                        close.next_state.run_key,
                        close,
                        start.next_state.run_key,
                        start,
                        fence.clone()
                    )
                    .await?,
                PairCommitResult::Applied { .. }
            ));
        }
        let result = self
            .inner
            .commit_outbound_transition_pair(
                run_key,
                closing,
                successor_run_key,
                successor,
                guard,
                source_fence,
                fence,
            )
            .await?;
        if self.lose_outbound_reply.fetch_and(!1, Ordering::SeqCst) & 1 != 0 {
            bail!("injected lost outbound pair reply");
        }
        Ok(result)
    }

    async fn commit_transition_pair(
        &self,
        run_key: RunKey,
        closing: Transition,
        successor_run_key: RunKey,
        successor: Transition,
        fence: WriteFence,
    ) -> Result<PairCommitResult> {
        if self.refuse_pair.load(Ordering::SeqCst) {
            return Ok(PairCommitResult::SizeRefused);
        }
        let unanswered = self.takes_unanswered(run_key);
        assert_ne!(unanswered, Some(Unanswered::Late), "`late` has one run");
        let result = self
            .inner
            .commit_transition_pair(run_key, closing, successor_run_key, successor, fence)
            .await?;
        if unanswered.is_some() {
            assert!(matches!(result, PairCommitResult::Applied { .. }));
            bail!("injected lost pair commit reply");
        }
        waits_if_held(&self.held_pair, run_key, "the commit of both runs").await;
        Ok(result)
    }

    async fn commit_transition_for_bundle(
        &self,
        run_key: RunKey,
        home: ShardId,
        transition: Transition,
        fence: WriteFence,
    ) -> Result<CommitResult> {
        let leases = vec![fence.clone()];
        let fault = self.take_request_fault(&transition);
        match fault {
            Some(RequestFault::Refuse) => bail!("injected storage failure"),
            Some(RequestFault::NotOwner) => {
                return Err(
                    crate::NotShardOwner::local(home, tokeira_types::ShardEpoch::ZERO).into(),
                );
            }
            Some(RequestFault::LoseReply) | None => {}
        }
        let unanswered = self.takes_unanswered(run_key);
        if unanswered == Some(Unanswered::Late) {
            *self.late.lock().unwrap() = Some(transition);
            bail!("injected broken connection before the commit is applied");
        }
        let result = self
            .inner
            .commit_transition_for_bundle(run_key, home, transition, fence)
            .await?;
        if matches!(result, CommitResult::Applied { .. }) {
            self.wrote(run_key, leases);
        }
        if unanswered.is_some() || fault == Some(RequestFault::LoseReply) {
            bail!("injected lost commit reply");
        }
        Ok(result)
    }

    fn recovery_is_empty(&self) -> bool {
        self.inner.recovery_is_empty()
    }

    async fn resolve_execution(&self, execution: &ExecutionRef) -> Result<Option<RunKey>> {
        self.inner.resolve_execution(execution).await
    }

    async fn find_latest_run(
        &self,
        namespace_id: NamespaceId,
        workflow_id: &WorkflowId,
    ) -> Result<Option<RunKey>> {
        self.inner.find_latest_run(namespace_id, workflow_id).await
    }

    async fn lookup_run(
        &self,
        namespace_id: NamespaceId,
        workflow_id: &WorkflowId,
        run_id: Option<RunId>,
    ) -> Result<Option<tokeira_storage::RunLookup>> {
        let left = |left: usize| left.checked_sub(1);
        let silent = &self.silent_lookups;
        if (silent.try_update(Ordering::SeqCst, Ordering::SeqCst, left)).is_ok() {
            std::future::pending::<()>().await;
        }
        self.inner
            .lookup_run(namespace_id, workflow_id, run_id)
            .await
    }

    async fn list_runs_for_namespace(&self, namespace_id: NamespaceId) -> Result<Vec<RunKey>> {
        self.inner.list_runs_for_namespace(namespace_id).await
    }

    async fn load_run(&self, run_key: RunKey) -> Result<LoadedRun> {
        if self
            .missed_load
            .lock()
            .unwrap()
            .take_if(|key| *key == run_key)
            .is_some()
        {
            return Ok(LoadedRun::Absent);
        }
        let loaded = self.readable_state(self.inner.load_run(run_key).await?)?;
        let later = self
            .after_load
            .lock()
            .unwrap()
            .take_if(|(key, _)| *key == run_key);
        for transition in later.into_iter().flat_map(|(_, transitions)| transitions) {
            let run = transition.next_state.run_key;
            let result = self
                .inner
                .commit_transition(run, transition, WriteFence::Unfenced)
                .await?;
            assert!(matches!(result, CommitResult::Applied { .. }));
        }
        waits_if_held(&self.held_load, run_key, "the load").await;
        Ok(loaded)
    }

    async fn load_run_identity(
        &self,
        run_key: RunKey,
    ) -> Result<Option<(NamespaceId, WorkflowId)>> {
        self.inner.load_run_identity(run_key).await
    }

    async fn load_run_with_stats(&self, run_key: RunKey) -> Result<(LoadedRun, RunHistoryStats)> {
        let (loaded, stats) = self.inner.load_run_with_stats(run_key).await?;
        Ok((self.readable_state(loaded)?, stats))
    }

    async fn read_history(
        &self,
        run_key: RunKey,
        after_event_id: i64,
        limit: usize,
    ) -> Result<Vec<HistoryEvent>> {
        if limit == 1 {
            self.single_event_reads.fetch_add(1, Ordering::SeqCst);
        }
        let events = self
            .inner
            .read_history(run_key, after_event_id, limit)
            .await?;
        self.readable_events(run_key, events).await
    }

    async fn history_event_sequence(
        &self,
        run_key: RunKey,
        event_id: i64,
    ) -> Result<Option<tokeira_types::TransitionSeq>> {
        self.inner.history_event_sequence(run_key, event_id).await
    }

    async fn read_history_event(
        &self,
        run_key: RunKey,
        event_id: i64,
    ) -> Result<Option<HistoryEvent>> {
        self.single_event_reads.fetch_add(1, Ordering::SeqCst);
        #[cfg(feature = "dsql-integration")]
        self.point_reads.lock().unwrap().push((run_key, event_id));
        let event = self.inner.read_history_event(run_key, event_id).await?;
        let mut read = self
            .readable_events(run_key, event.into_iter().collect())
            .await?;
        Ok(read.pop())
    }

    async fn read_history_batch(
        &self,
        run_key: RunKey,
        event_id: i64,
    ) -> Result<Vec<HistoryEvent>> {
        self.inner.read_history_batch(run_key, event_id).await
    }

    async fn lookup_request_dedupe(
        &self,
        execution: &ExecutionRef,
        request_id: &RequestId,
    ) -> Result<Option<RequestRecord>> {
        self.inner
            .lookup_request_dedupe(execution, request_id)
            .await
    }

    async fn read_transition_audit(&self, run_key: RunKey) -> Result<Vec<TransitionAuditRecord>> {
        self.inner.read_transition_audit(run_key).await
    }

    async fn commit_transition(
        &self,
        run_key: RunKey,
        transition: Transition,
        fence: WriteFence,
    ) -> Result<CommitResult> {
        let seed_write = transition.history_events.is_empty()
            && transition
                .next_state
                .outbound
                .as_ref()
                .is_some_and(|outbound| !outbound.child_seeds.is_empty());
        if transition.history_events.is_empty() {
            self.metadata_commit_calls.fetch_add(1, Ordering::SeqCst);
            let concurrent = self.metadata_before_commit.lock().unwrap().pop_front();
            if let Some(concurrent) = concurrent {
                assert!(matches!(
                    self.inner
                        .commit_transition(run_key, concurrent, fence.clone())
                        .await?,
                    CommitResult::Applied { .. }
                ));
            }
        }
        let leases = vec![fence.clone()];
        let result = self
            .inner
            .commit_transition(run_key, transition, fence)
            .await?;
        if matches!(result, CommitResult::Applied { .. }) {
            self.wrote(run_key, leases);
        }
        if seed_write && self.lose_child_seed_reply.swap(false, Ordering::SeqCst) {
            bail!("injected lost child seed commit reply");
        }
        Ok(result)
    }

    async fn delete_run_for_bundle(
        &self,
        run_key: RunKey,
        execution_home_bundle: ShardId,
        request: DeleteRunRequest,
        fence: WriteFence,
    ) -> Result<DeleteRunResult> {
        self.inner
            .delete_run_for_bundle(run_key, execution_home_bundle, request, fence)
            .await
    }

    async fn materialize_reset_successor(
        &self,
        base_run_key: RunKey,
        fork_event_id: i64,
        successor_run_id: RunId,
        expected_current: Option<RunKey>,
        fence: WriteFence,
    ) -> Result<()> {
        if self.fail_reset.load(Ordering::SeqCst) {
            bail!("injected reset preparation failure");
        }
        self.inner
            .materialize_reset_successor(
                base_run_key,
                fork_event_id,
                successor_run_id,
                expected_current,
                fence,
            )
            .await
    }

    async fn abandon_materialization(&self, run_key: RunKey, fence: WriteFence) -> Result<()> {
        self.inner.abandon_materialization(run_key, fence).await
    }

    async fn purge_run(&self, run_key: RunKey) -> Result<()> {
        self.inner.purge_run(run_key).await
    }

    async fn list_run_bulk_writes(
        &self,
        shard_id: ShardId,
        after: Option<RunKey>,
        limit: usize,
    ) -> Result<Vec<RunBulkWrite>> {
        self.inner
            .list_run_bulk_writes(shard_id, after, limit)
            .await
    }

    /// Read one fixed-cutoff queue-family page without claiming or mutating work.
    /// Per-row payload errors retain their position; SQL/key errors fail the page.
    async fn list_activity_dispatch_page(
        &self,
        range: &tokeira_storage::ActivityDiscoveryRange,
        cutoff: time::OffsetDateTime,
        after: Option<tokeira_storage::ActivityDispatchPosition>,
        limit: std::num::NonZeroU32,
    ) -> Result<tokeira_storage::ActivityDispatchPage> {
        self.inner
            .list_activity_dispatch_page(range, cutoff, after, limit)
            .await
    }

    /// Enumerate every physical activity slot for a home, including legacy/orphan rows.
    async fn list_activity_dispatch_home_page(
        &self,
        home: tokeira_types::ShardId,
        after: Option<tokeira_storage::ActivityHomePosition>,
        limit: std::num::NonZeroU32,
    ) -> Result<tokeira_storage::ActivityHomePage> {
        self.inner
            .list_activity_dispatch_home_page(home, after, limit)
            .await
    }

    async fn list_workflow_dispatch_page(
        &self,
        range: &WorkflowDiscoveryRange,
        after: Option<WorkflowDispatchPosition>,
        limit: std::num::NonZeroU32,
    ) -> Result<WorkflowDispatchPage> {
        self.inner
            .list_workflow_dispatch_page(range, after, limit)
            .await
    }

    async fn list_workflow_dispatch_for_home(
        &self,
        home: ShardId,
        after: Option<RunKey>,
        limit: std::num::NonZeroU32,
    ) -> Result<Vec<RunKey>> {
        self.inner
            .list_workflow_dispatch_for_home(home, after, limit)
            .await
    }

    async fn validate_activity_start_observation(
        &self,
        observed: &tokeira_kernel::WorkflowState,
        activity_id: &str,
        home: tokeira_types::ShardId,
        fence: tokeira_storage::WriteFence,
    ) -> anyhow::Result<bool> {
        self.inner
            .validate_activity_start_observation(observed, activity_id, home, fence)
            .await
    }

    async fn reconcile_activity_dispatch_page(
        &self,
        home: ShardId,
        run_key: RunKey,
        after: Option<tokeira_storage::ActivityRepairCursor>,
        fence: WriteFence,
    ) -> Result<tokeira_storage::ActivityRepairPage> {
        self.inner
            .reconcile_activity_dispatch_page(home, run_key, after, fence)
            .await
    }

    async fn reconcile_workflow_dispatch_run(
        &self,
        home: ShardId,
        run_key: RunKey,
        fence: WriteFence,
    ) -> Result<()> {
        self.inner
            .reconcile_workflow_dispatch_run(home, run_key, fence)
            .await
    }

    async fn list_dispatchable_workflow_tasks(
        &self,
        queue: &QueueKey,
        limit: usize,
    ) -> Result<Vec<DispatchableWorkflowTask>> {
        self.inner
            .list_dispatchable_workflow_tasks(queue, limit)
            .await
    }

    async fn list_due_dispatchable_activity_tasks(
        &self,
        queue: &QueueKey,
        now: OffsetDateTime,
        limit: usize,
    ) -> Result<Vec<DispatchableActivityTask>> {
        self.inner
            .list_due_dispatchable_activity_tasks(queue, now, limit)
            .await
    }

    async fn list_all_dispatchable_activity_tasks(
        &self,
        queue: &QueueKey,
        limit: usize,
    ) -> Result<Vec<DispatchableActivityTask>> {
        self.inner
            .list_all_dispatchable_activity_tasks(queue, limit)
            .await
    }

    async fn persist_to_backlog(
        &self,
        entries: Vec<BacklogEntry>,
    ) -> std::result::Result<(), BacklogPersistError> {
        self.inner.persist_to_backlog(entries).await
    }

    async fn drain_backlog(&self, queue: &QueueKey, limit: usize) -> Result<Vec<BacklogEntry>> {
        self.inner.drain_backlog(queue, limit).await
    }

    async fn list_due_timers(&self, now: OffsetDateTime, limit: usize) -> Result<Vec<DueTimer>> {
        self.inner.list_due_timers(now, limit).await
    }

    async fn list_recovery_candidates_for_shard(
        &self,
        shard_id: ShardId,
        cursor: Option<&RecoveryCursor>,
        limit: usize,
    ) -> Result<RecoveryPage> {
        self.inner
            .list_recovery_candidates_for_shard(shard_id, cursor, limit)
            .await
    }

    async fn list_due_dispatchable_activity_tasks_for_shard(
        &self,
        shard_id: ShardId,
        now: OffsetDateTime,
        after: Option<&DueActivityDispatch>,
        limit: usize,
    ) -> Result<Vec<DueActivityDispatch>> {
        self.inner
            .list_due_dispatchable_activity_tasks_for_shard(shard_id, now, after, limit)
            .await
    }

    async fn delete_activity_dispatch_if_matches(
        &self,
        candidate: &ActivityDispatchIdentity,
    ) -> Result<bool> {
        self.inner
            .delete_activity_dispatch_if_matches(candidate)
            .await
    }

    async fn list_due_timers_for_shard(
        &self,
        shard_id: ShardId,
        now: OffsetDateTime,
        after: Option<&DueTimer>,
        limit: usize,
    ) -> Result<tokeira_storage::DueTimers> {
        let timers = self
            .inner
            .list_due_timers_for_shard(shard_id, now, after, limit);
        let timers = timers.await;
        self.looked(BackgroundLoopLabel::Timers, shard_id);
        timers
    }

    async fn delete_due_timer_if_matches(
        &self,
        timer: &DueTimer,
        reason: StaleTimer,
    ) -> Result<bool> {
        self.inner.delete_due_timer_if_matches(timer, reason).await
    }
}
