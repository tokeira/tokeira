//! Repository barriers preserve real memory/DSQL transactions while controlling recovery and commit races.

use anyhow::Result;
use async_trait::async_trait;
use std::{
    collections::BTreeMap,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
};
use time::OffsetDateTime;
use tokeira_edge::{HistoryNotifyingRepository, HistoryWaitRegistry};
use tokeira_kernel::{HistoryEvent, LoadedRun, Transition, WorkflowState};
use tokeira_storage::{
    test_hooks::{
        StoreCall, StoreCompletion, StoreDecision, StoreHook,
        repository::{HookedRepository, StoreHookError},
    },
    *,
};
use tokeira_types::{
    ExecutionRef, NamespaceId, QueueKey, RequestId, RunId, RunKey, ShardEpoch, ShardId, WorkflowId,
    WorkflowRuleRecord,
};
use tokio::sync::{oneshot, watch};
use uuid::Uuid;

tokio::task_local! { pub(in crate::peer) static START_READS: (); }

#[derive(Debug)]
pub(in crate::peer) struct Gate {
    open: watch::Sender<bool>,
    pub(in crate::peer) reads: AtomicUsize,
}
impl Gate {
    fn new() -> Self {
        Self {
            open: watch::channel(false).0,
            reads: AtomicUsize::new(0),
        }
    }
    pub(in crate::peer) fn release(&self) {
        self.open.send_replace(true);
    }
    async fn pass(&self) {
        self.open.subscribe().wait_for(|open| *open).await.unwrap();
        self.reads.fetch_add(1, Ordering::SeqCst);
    }
}

#[derive(Debug)]
struct CommitPause {
    run: RunKey,
    entered: oneshot::Sender<()>,
    resume: oneshot::Receiver<()>,
}

#[derive(Debug)]
struct PreparationPause {
    entered: Option<oneshot::Sender<()>>,
    /// Shared, because an attempt can be given up while it is held.
    resume: Arc<tokio::sync::Mutex<oneshot::Receiver<()>>>,
}

/// A call that a node makes while it takes one shard.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum TakeCall {
    Release,
    Acquire,
    /// The first page of a recovery.
    Recover,
}

/// Which calls of takes are to go wrong, and which there have been. The store
/// itself can fail one that has to do with a lease.
#[derive(Debug, Default)]
struct TakeScript {
    /// How many of the next recoveries fail.
    failing_recoveries: BTreeMap<ShardId, usize>,
    held: BTreeMap<(TakeCall, ShardId), watch::Sender<bool>>,
    made: Vec<(TakeCall, ShardId, tokio::time::Instant)>,
    released: Vec<(ShardId, String, ShardEpoch)>,
}

#[derive(Debug)]
pub(crate) struct Repository<R: ?Sized> {
    pub(crate) inner: Arc<R>,
    takes: Mutex<TakeScript>,
    pub(in crate::peer) normal: Gate,
    pub(in crate::peer) sticky: Gate,
    pub(in crate::peer) activity: Gate,
    pub(in crate::peer) conflicts: AtomicUsize,
    pub(in crate::peer) rejected: AtomicUsize,
    pub(in crate::peer) observations: AtomicUsize,
    pub(in crate::peer) history_reads: AtomicUsize,
    pub(in crate::peer) commits: AtomicUsize,
    pub(in crate::peer) applied_starts: AtomicUsize,
    pub(in crate::peer) fenced_starts: AtomicUsize,
    renewal: tokio::sync::RwLock<()>,
    pub(in crate::peer) lease_seconds: AtomicUsize,
    pub(in crate::peer) loads: AtomicUsize,
    pub(in crate::peer) start_loads: AtomicUsize,
    commit: Mutex<Option<CommitPause>>,
    pub(crate) preparations: AtomicUsize,
    preparation: Mutex<Option<PreparationPause>>,
    /// See [`Self::refuse_as_held_by`].
    refusal: Mutex<Option<anyhow::Error>>,
    awaited_load: Mutex<Option<(RunKey, oneshot::Sender<()>)>>,
    /// How often others get to run before a run is read or committed, and after
    /// its commit, so that a test can step something in between.
    pub(crate) turns: AtomicUsize,
    /// Refuse every read and commit of a run, as a node does that has closed its
    /// store.
    pub(crate) closed: AtomicBool,
}
impl<R> Repository<R> {
    pub(crate) fn new(inner: Arc<R>) -> Self {
        Self {
            inner,
            takes: Mutex::default(),
            normal: Gate::new(),
            sticky: Gate::new(),
            activity: Gate::new(),
            conflicts: AtomicUsize::new(0),
            rejected: AtomicUsize::new(0),
            observations: AtomicUsize::new(0),
            history_reads: AtomicUsize::new(0),
            commits: AtomicUsize::new(0),
            applied_starts: AtomicUsize::new(0),
            fenced_starts: AtomicUsize::new(0),
            renewal: tokio::sync::RwLock::new(()),
            lease_seconds: AtomicUsize::new(0),
            loads: AtomicUsize::new(0),
            start_loads: AtomicUsize::new(0),
            commit: Mutex::new(None),
            preparations: AtomicUsize::new(0),
            preparation: Mutex::new(None),
            refusal: Mutex::new(None),
            awaited_load: Mutex::new(None),
            turns: AtomicUsize::new(0),
            closed: AtomicBool::new(false),
        }
    }
    pub(crate) fn pause_commit(&self, run: RunKey) -> (oneshot::Receiver<()>, oneshot::Sender<()>) {
        let (entered, arrived) = oneshot::channel();
        let (resume, wait) = oneshot::channel();
        *self.commit.lock().unwrap() = Some(CommitPause {
            run,
            entered,
            resume: wait,
        });
        (arrived, resume)
    }

    /// Hold the next `prepare_to_take`: the first half tells when it has been
    /// asked for, and it goes on once the second is used. If it is given up
    /// before that, the one after it is held.
    pub(crate) fn pause_preparation(&self) -> (oneshot::Receiver<()>, oneshot::Sender<()>) {
        let (entered, arrived) = oneshot::channel();
        let (resume, wait) = oneshot::channel();
        *self.preparation.lock().unwrap() = Some(PreparationPause {
            entered: Some(entered),
            resume: Arc::new(tokio::sync::Mutex::new(wait)),
        });
        (arrived, resume)
    }

    /// Refuse the next `prepare_to_take`, because `engine` holds the claim of the
    /// embedded engines.
    pub(crate) fn refuse_as_held_by(&self, engine: &str) {
        let now = OffsetDateTime::now_utc();
        let held = dsql::SchemaCompatibilityError::ClaimHeld {
            claim_name: dsql::EMBEDDED_OWNER,
            owner_id: engine.to_owned(),
            expires_at: now + time::Duration::MINUTE,
            wait_until: now + time::Duration::MINUTE,
            database_now: now,
        };
        *self.refusal.lock().unwrap() = Some(held.into());
    }

    /// Fail the next `times` recoveries of `shard`.
    pub(crate) fn fail_recoveries(&self, shard: ShardId, times: usize) {
        let mut takes = self.takes.lock().unwrap();
        takes.failing_recoveries.insert(shard, times);
    }

    /// Hold every such call for `shard` until the answer is sent `true`.
    pub(crate) fn hold_takes(&self, call: TakeCall, shard: ShardId) -> watch::Sender<bool> {
        let open = watch::Sender::new(false);
        let mut takes = self.takes.lock().unwrap();
        takes.held.insert((call, shard), open.clone());
        open
    }

    /// The shards for which there has been such a call, with the time of each.
    pub(crate) fn takes(&self, call: TakeCall) -> Vec<(ShardId, tokio::time::Instant)> {
        let takes = self.takes.lock().unwrap();
        let made = takes.made.iter().filter(|(made, ..)| *made == call);
        made.map(|(_, shard, at)| (*shard, *at)).collect()
    }

    /// Whose lease of `shard` each release was to end, and at which epoch.
    pub(crate) fn released(&self, shard: ShardId) -> Vec<(String, ShardEpoch)> {
        let takes = self.takes.lock().unwrap();
        let released = takes.released.iter().filter(|(of, ..)| *of == shard);
        released
            .map(|(_, owner, epoch)| (owner.clone(), *epoch))
            .collect()
    }

    /// Tells when `run` has next been read.
    pub(crate) fn next_load(&self, run: RunKey) -> oneshot::Receiver<()> {
        let (loaded, arrived) = oneshot::channel();
        *self.awaited_load.lock().unwrap() = Some((run, loaded));
        arrived
    }

    // Drain an in-flight renewal before moving the durable lease. Holding this
    // guard delays loss observation, never the store's epoch check on writes.
    pub(in crate::peer) async fn pause_renewals(&self) -> tokio::sync::RwLockWriteGuard<'_, ()> {
        self.renewal.write().await
    }
}
impl<R: ?Sized> Repository<R> {
    async fn take_call(&self, call: TakeCall, shard: ShardId) {
        let held = {
            let mut takes = self.takes.lock().unwrap();
            let now = tokio::time::Instant::now();
            takes.made.push((call, shard, now));
            takes.held.get(&(call, shard)).cloned()
        };
        if let Some(open) = held {
            open.subscribe().wait_for(|open| *open).await.unwrap();
        }
    }

    fn recovery_fails(&self, shard: ShardId) -> bool {
        let mut takes = self.takes.lock().unwrap();
        match takes.failing_recoveries.get_mut(&shard) {
            Some(times) if *times > 0 => {
                *times -= 1;
                true
            }
            _ => false,
        }
    }

    async fn let_others_run(&self) {
        for _ in 0..self.turns.load(Ordering::SeqCst) {
            tokio::task::yield_now().await;
        }
    }

    async fn reach_store(&self) -> Result<()> {
        self.let_others_run().await;
        if self.closed.load(Ordering::SeqCst) {
            return Err(StorageClosed.into());
        }
        Ok(())
    }

    async fn before_commit(&self, run: RunKey) -> Result<()> {
        self.reach_store().await?;
        let pause = {
            let mut slot = self.commit.lock().unwrap();
            if slot.as_ref().is_some_and(|pause| pause.run == run) {
                slot.take()
            } else {
                None
            }
        };
        if let Some(pause) = pause {
            pause.entered.send(()).unwrap();
            pause.resume.await.unwrap();
        }
        Ok(())
    }
}

#[async_trait]
impl<T> RunRepository for Repository<T>
where
    T: RunRepository + ?Sized,
{
    fn commit_concurrency_ceiling(&self) -> Option<usize> {
        self.inner.commit_concurrency_ceiling()
    }

    fn wakes(&self) -> Arc<tokeira_storage::StoreWakes> {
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
        self.inner
            .read_published_preparations(home, bound, after, limit)
            .await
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
    ) -> Result<Option<tokeira_storage::PreparationToken>> {
        self.inner.find_run_preparation(request_key).await
    }

    async fn prepare_run_publication(
        &self,
        preparation: Box<tokeira_storage::RunPreparation>,
        fence: WriteFence,
    ) -> Result<tokeira_storage::PreparationToken> {
        self.inner.prepare_run_publication(preparation, fence).await
    }

    async fn publish_prepared_run(
        &self,
        token: tokeira_storage::PreparationToken,
        fence: WriteFence,
    ) -> Result<tokeira_storage::PublicationResult> {
        self.inner.publish_prepared_run(token, fence).await
    }

    async fn abandon_prepared_run(
        &self,
        token: tokeira_storage::PreparationToken,
        fence: WriteFence,
    ) -> Result<bool> {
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
        self.inner
            .read_operation_page(home, kind, bound, after, limit)
            .await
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
        self.inner.read_intent_page(home, bound, after, limit).await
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
        self.inner.reconcile_outbound_run(home, run, fence).await
    }
    async fn expand_close_batch(
        &self,
        key: tokeira_storage::IntentKey,
        fence: tokeira_storage::WriteFence,
    ) -> anyhow::Result<bool> {
        self.inner.expand_close_batch(key, fence).await
    }
    async fn retire_intent(
        &self,
        proof: tokeira_storage::IntentRetirement,
        fence: tokeira_storage::WriteFence,
    ) -> anyhow::Result<bool> {
        self.inner.retire_intent(proof, fence).await
    }
    async fn load_outbound_source(
        &self,
        run: tokeira_types::RunKey,
    ) -> anyhow::Result<tokeira_kernel::LoadedRun> {
        self.inner.load_outbound_source(run).await
    }

    async fn commit_outbound_transition(
        &self,
        run: tokeira_types::RunKey,
        transition: tokeira_kernel::Transition,
        guard: tokeira_storage::DeliveryGuard,
        source_fence: tokeira_storage::WriteFence,
        fence: tokeira_storage::WriteFence,
    ) -> anyhow::Result<tokeira_storage::CommitResult> {
        self.inner
            .commit_outbound_transition(run, transition, guard, source_fence, fence)
            .await
    }

    async fn commit_transition_pair(
        &self,
        run_key: RunKey,
        closing: Transition,
        successor_run_key: RunKey,
        successor: Transition,
        fence: WriteFence,
    ) -> Result<PairCommitResult> {
        self.inner
            .commit_transition_pair(run_key, closing, successor_run_key, successor, fence)
            .await
    }
    fn recovery_is_empty(&self) -> bool {
        self.inner.recovery_is_empty()
    }

    async fn resolve_execution(&self, execution: &ExecutionRef) -> Result<Option<RunKey>> {
        self.reach_store().await?;
        self.inner.resolve_execution(execution).await
    }

    async fn find_latest_run(
        &self,
        namespace_id: NamespaceId,
        workflow_id: &WorkflowId,
    ) -> Result<Option<RunKey>> {
        self.reach_store().await?;
        self.inner.find_latest_run(namespace_id, workflow_id).await
    }

    async fn lookup_run(
        &self,
        namespace_id: NamespaceId,
        workflow_id: &WorkflowId,
        run_id: Option<RunId>,
    ) -> Result<Option<tokeira_storage::RunLookup>> {
        self.reach_store().await?;
        self.inner
            .lookup_run(namespace_id, workflow_id, run_id)
            .await
    }

    async fn list_runs_for_namespace(&self, namespace_id: NamespaceId) -> Result<Vec<RunKey>> {
        self.inner.list_runs_for_namespace(namespace_id).await
    }

    async fn load_run(&self, run_key: RunKey) -> Result<LoadedRun> {
        self.loads.fetch_add(1, Ordering::SeqCst);
        if START_READS.try_with(|()| ()).is_ok() {
            self.start_loads.fetch_add(1, Ordering::SeqCst);
        }
        self.reach_store().await?;
        let run = self.inner.load_run(run_key).await;
        let mut awaited = self.awaited_load.lock().unwrap();
        if awaited.as_ref().is_some_and(|(run, _)| *run == run_key)
            && let Some((_, loaded)) = awaited.take()
        {
            // The test may have stopped waiting.
            let _ = loaded.send(());
        }
        run
    }

    async fn load_run_identity(
        &self,
        run_key: RunKey,
    ) -> Result<Option<(NamespaceId, WorkflowId)>> {
        self.inner.load_run_identity(run_key).await
    }

    async fn validate_activity_start_observation(
        &self,
        observed: &WorkflowState,
        activity_id: &str,
        home: ShardId,
        fence: WriteFence,
    ) -> Result<bool> {
        self.observations.fetch_add(1, Ordering::SeqCst);
        self.inner
            .validate_activity_start_observation(observed, activity_id, home, fence)
            .await
    }

    async fn load_run_with_stats(&self, run_key: RunKey) -> Result<(LoadedRun, RunHistoryStats)> {
        self.loads.fetch_add(1, Ordering::SeqCst);
        if START_READS.try_with(|()| ()).is_ok() {
            self.start_loads.fetch_add(1, Ordering::SeqCst);
        }
        self.reach_store().await?;
        self.inner.load_run_with_stats(run_key).await
    }

    async fn read_history(
        &self,
        run_key: RunKey,
        after_event_id: i64,
        limit: usize,
    ) -> Result<Vec<HistoryEvent>> {
        self.reach_store().await?;
        self.inner
            .read_history(run_key, after_event_id, limit)
            .await
    }

    async fn history_event_sequence(
        &self,
        run_key: RunKey,
        event_id: i64,
    ) -> Result<Option<tokeira_types::TransitionSeq>> {
        self.history_reads.fetch_add(1, Ordering::SeqCst);
        self.inner.history_event_sequence(run_key, event_id).await
    }

    async fn read_history_event(
        &self,
        run_key: RunKey,
        event_id: i64,
    ) -> Result<Option<HistoryEvent>> {
        self.history_reads.fetch_add(1, Ordering::SeqCst);
        self.inner.read_history_event(run_key, event_id).await
    }

    async fn read_history_batch(
        &self,
        run_key: RunKey,
        event_id: i64,
    ) -> Result<Vec<HistoryEvent>> {
        self.history_reads.fetch_add(1, Ordering::SeqCst);
        self.inner.read_history_batch(run_key, event_id).await
    }

    async fn read_attributed_history(
        &self,
        run_key: RunKey,
        after_event_id: i64,
        limit: usize,
    ) -> Result<Vec<AttributedHistoryEvent>> {
        self.inner
            .read_attributed_history(run_key, after_event_id, limit)
            .await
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

    async fn has_open_pinned_workflows(
        &self,
        namespace_id: NamespaceId,
        version: &WorkerDeploymentVersionKey,
    ) -> Result<bool> {
        self.inner
            .has_open_pinned_workflows(namespace_id, version)
            .await
    }

    async fn create_workflow_rule(
        &self,
        namespace_id: NamespaceId,
        rule: WorkflowRuleRecord,
        max_rules: usize,
    ) -> Result<WorkflowRuleCreateResult> {
        self.inner
            .create_workflow_rule(namespace_id, rule, max_rules)
            .await
    }

    async fn get_workflow_rule(
        &self,
        namespace_id: NamespaceId,
        rule_id: &str,
    ) -> Result<Option<WorkflowRuleRecord>> {
        self.inner.get_workflow_rule(namespace_id, rule_id).await
    }

    async fn delete_workflow_rule(
        &self,
        namespace_id: NamespaceId,
        rule_id: &str,
    ) -> Result<WorkflowRuleDeleteResult> {
        self.inner.delete_workflow_rule(namespace_id, rule_id).await
    }

    async fn list_workflow_rules(
        &self,
        namespace_id: NamespaceId,
    ) -> Result<Vec<WorkflowRuleRecord>> {
        self.inner.list_workflow_rules(namespace_id).await
    }

    async fn commit_transition(
        &self,
        run_key: RunKey,
        transition: Transition,
        fence: WriteFence,
    ) -> Result<CommitResult> {
        self.before_commit(run_key).await?;
        if self
            .conflicts
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |left| {
                left.checked_sub(1)
            })
            .is_ok()
        {
            self.rejected.fetch_add(1, Ordering::SeqCst);
            return Ok(CommitResult::Conflict {
                reason: "injected OCC conflict".into(),
            });
        }
        self.commits.fetch_add(1, Ordering::SeqCst);
        let result = self
            .inner
            .commit_transition(run_key, transition, fence)
            .await;
        self.let_others_run().await;
        if START_READS.try_with(|()| ()).is_ok()
            && result
                .as_ref()
                .is_err_and(|error| error.is::<LeaseFenceLost>())
        {
            self.fenced_starts.fetch_add(1, Ordering::SeqCst);
        }
        if START_READS.try_with(|()| ()).is_ok()
            && matches!(&result, Ok(CommitResult::Applied { .. }))
        {
            self.applied_starts.fetch_add(1, Ordering::SeqCst);
        }
        result
    }

    async fn commit_transition_for_bundle(
        &self,
        run_key: RunKey,
        execution_home_bundle: ShardId,
        transition: Transition,
        fence: WriteFence,
    ) -> Result<CommitResult> {
        self.before_commit(run_key).await?;
        if self
            .conflicts
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |left| {
                left.checked_sub(1)
            })
            .is_ok()
        {
            self.rejected.fetch_add(1, Ordering::SeqCst);
            return Ok(CommitResult::Conflict {
                reason: "injected OCC conflict".into(),
            });
        }
        self.commits.fetch_add(1, Ordering::SeqCst);
        let result = self
            .inner
            .commit_transition_for_bundle(run_key, execution_home_bundle, transition, fence)
            .await;
        self.let_others_run().await;
        if START_READS.try_with(|()| ()).is_ok()
            && result
                .as_ref()
                .is_err_and(|error| error.is::<LeaseFenceLost>())
        {
            self.fenced_starts.fetch_add(1, Ordering::SeqCst);
        }
        if START_READS.try_with(|()| ()).is_ok()
            && matches!(&result, Ok(CommitResult::Applied { .. }))
        {
            self.applied_starts.fetch_add(1, Ordering::SeqCst);
        }
        result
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

    async fn list_dispatchable_workflow_tasks(
        &self,
        queue: &QueueKey,
        limit: usize,
    ) -> Result<Vec<DispatchableWorkflowTask>> {
        self.inner
            .list_dispatchable_workflow_tasks(queue, limit)
            .await
    }

    async fn reconcile_workflow_dispatch_run(
        &self,
        home: ShardId,
        run_key: RunKey,
        fence: WriteFence,
    ) -> Result<()> {
        self.inner
            .as_ref()
            .reconcile_workflow_dispatch_run(home, run_key, fence)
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
            .as_ref()
            .reconcile_activity_dispatch_page(home, run_key, after, fence)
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
        self.activity.pass().await;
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
        self.normal.pass().await;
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

    async fn list_sticky_workflow_dispatch(
        &self,
        home: ShardId,
        after: Option<RunKey>,
        limit: std::num::NonZeroU32,
    ) -> Result<tokeira_storage::StickyWorkflowDispatchPage> {
        self.sticky.pass().await;
        self.inner
            .list_sticky_workflow_dispatch(home, after, limit)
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

    async fn delete_activity_dispatch_if_matches(
        &self,
        candidate: &ActivityDispatchIdentity,
    ) -> Result<bool> {
        self.inner
            .delete_activity_dispatch_if_matches(candidate)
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

    async fn dispose_workflow_backlog_page(
        &self,
        after: Option<Uuid>,
    ) -> Result<tokeira_storage::WorkflowBacklogDisposal> {
        self.inner.dispose_workflow_backlog_page(after).await
    }

    async fn backlog_stats_by_priority(
        &self,
        queue: &QueueKey,
    ) -> Result<BTreeMap<i16, BacklogBandStats>> {
        self.inner.backlog_stats_by_priority(queue).await
    }

    async fn list_versioned_backlog_queue_keys(&self) -> Result<Vec<QueueKey>> {
        self.inner.list_versioned_backlog_queue_keys().await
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
        if cursor.is_none() {
            self.take_call(TakeCall::Recover, shard_id).await;
            anyhow::ensure!(!self.recovery_fails(shard_id), "the runs can't be read");
        }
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

    async fn list_due_timers_for_shard(
        &self,
        shard_id: ShardId,
        now: OffsetDateTime,
        after: Option<&DueTimer>,
        limit: usize,
    ) -> Result<tokeira_storage::DueTimers> {
        self.inner
            .list_due_timers_for_shard(shard_id, now, after, limit)
            .await
    }

    async fn delete_due_timer_if_matches(
        &self,
        timer: &DueTimer,
        reason: StaleTimer,
    ) -> Result<bool> {
        self.inner.delete_due_timer_if_matches(timer, reason).await
    }
}

#[async_trait]
impl<T> LeaseRepository for Repository<T>
where
    T: LeaseRepository + ?Sized,
{
    async fn prepare_to_take(&self) -> Result<()> {
        self.preparations.fetch_add(1, Ordering::SeqCst);
        let pause = {
            let mut slot = self.preparation.lock().unwrap();
            slot.as_mut()
                .map(|pause| (pause.entered.take(), Arc::clone(&pause.resume)))
        };
        if let Some((entered, resume)) = pause {
            if let Some(entered) = entered {
                entered.send(()).unwrap();
            }
            let mut resume = resume.lock().await;
            (&mut *resume).await.unwrap();
            self.preparation.lock().unwrap().take();
        }
        if let Some(refusal) = self.refusal.lock().unwrap().take() {
            return Err(refusal);
        }
        self.inner.prepare_to_take().await
    }

    fn bundle_lease_duration(&self) -> Option<time::Duration> {
        match self.lease_seconds.load(Ordering::SeqCst) {
            0 => self.inner.bundle_lease_duration(),
            seconds => Some(time::Duration::seconds(seconds as i64)),
        }
    }

    async fn try_acquire_bundle(
        &self,
        bundle: ShardId,
        owner: String,
        node_endpoint: String,
    ) -> Result<LeaseOutcome> {
        self.take_call(TakeCall::Acquire, bundle).await;
        self.inner
            .try_acquire_bundle(bundle, owner, node_endpoint)
            .await
    }

    async fn renew_bundle(
        &self,
        bundle: ShardId,
        owner: String,
        epoch: ShardEpoch,
        node_endpoint: String,
        deadline: Option<tokio::time::Instant>,
    ) -> Result<LeaseOutcome> {
        let _renewal = self.renewal.read().await;
        self.inner
            .renew_bundle(bundle, owner, epoch, node_endpoint, deadline)
            .await
    }

    async fn list_bundle_leases(&self) -> Result<Vec<BundleLease>> {
        self.inner.list_bundle_leases().await
    }

    async fn relinquish_bundle(
        &self,
        bundle: ShardId,
        owner: String,
        epoch: ShardEpoch,
    ) -> Result<LeaseOutcome> {
        let released = (bundle, owner.clone(), epoch);
        self.takes.lock().unwrap().released.push(released);
        self.take_call(TakeCall::Release, bundle).await;
        self.inner.relinquish_bundle(bundle, owner, epoch).await
    }
}

#[derive(Debug)]
struct RequireTask;

#[async_trait]
impl StoreHook for RequireTask {
    async fn before(&self, _: &StoreCall) -> StoreDecision {
        unreachable!()
    }
    fn after(&self, _: &StoreCall, _: &StoreCompletion) {
        unreachable!()
    }
    fn synchronous(&self, _: &StoreCall, _: &StoreCompletion) {
        unreachable!()
    }
}

#[tokio::test]
async fn prepare_to_take_reaches_the_inner_repository_through_every_wrapper() {
    let inner = HookedRepository::new(InMemoryStore::default(), Arc::new(RequireTask));
    let notifier = HistoryNotifyingRepository::new(Arc::new(inner), HistoryWaitRegistry::default());
    let repo = Arc::new(Repository::new(Arc::new(notifier)));
    let error = LeaseRepository::prepare_to_take(&repo).await.unwrap_err();
    assert!(matches!(
        error.downcast_ref::<StoreHookError>(),
        Some(StoreHookError::MissingTask {
            method: "prepare_to_take",
            ..
        })
    ));
}
