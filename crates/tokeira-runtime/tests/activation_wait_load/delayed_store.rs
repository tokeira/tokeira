//! The in-memory store with a fixed delay added to every commit of a run.
//!
//! The in-memory store commits at once, so no run ever waits for an activation
//! slot on it. Held for as long as a DSQL commit takes, its commits keep the
//! slots busy as DSQL's do. Everything else is forwarded unchanged. The methods
//! left to their defaults are ones that no start and no scanner of an engine
//! without workers reaches.

use std::{num::NonZeroU32, time::Duration};

use anyhow::Result;
use async_trait::async_trait;
use time::OffsetDateTime;
use tokeira_kernel::{
    HistoryEvent, LoadedRun, OperationKey, OperationKind, StartRequest, Transition, WorkflowState,
};
use tokeira_storage::{
    ActivityDiscoveryRange, ActivityDispatchIdentity, ActivityDispatchPage,
    ActivityDispatchPosition, ActivityHomePage, ActivityHomePosition, ActivityRepairCursor,
    ActivityRepairPage, BacklogEntry, BacklogPersistError, CommitResult, DeleteRunRequest,
    DeleteRunResult, DeliveryGuard, DispatchableActivityTask, DispatchableWorkflowTask,
    DueActivityDispatch, DueTimer, InMemoryStore, IntentDescriptor, IntentKey, IntentRetirement,
    IntentRow, OperationRow, OutboundPage, PairCommitResult, PlacementPage, PreparationToken,
    RecoveryCursor, RecoveryPage, RequestRecord, RunBulkWrite, RunHistoryStats, RunLookup,
    RunRepository, ScanBound, StaleTimer, StickyWorkflowDispatchPage, TransitionAuditRecord,
    WorkflowBacklogDisposal, WorkflowDiscoveryRange, WorkflowDispatchPage,
    WorkflowDispatchPosition, WriteFence,
};
use tokeira_types::{
    ExecutionRef, NamespaceId, QueueKey, RequestId, RunId, RunKey, ShardId, WorkflowId,
};
use uuid::Uuid;

/// An in-memory store whose commits each take `commit_time`.
#[derive(Clone, Debug)]
pub(crate) struct DelayedStore {
    inner: InMemoryStore,
    commit_time: Duration,
}

impl DelayedStore {
    /// A store that reports `slots` as its commit concurrency ceiling, which a
    /// runtime with no more lanes than that takes as its activation slots.
    pub(crate) fn new(slots: usize, commit_time: Duration) -> Self {
        Self {
            inner: InMemoryStore::default().with_commit_concurrency_ceiling(slots),
            commit_time,
        }
    }

    async fn commit_takes_its_time(&self) {
        tokio::time::sleep(self.commit_time).await;
    }
}

#[async_trait]
impl RunRepository for DelayedStore {
    fn commit_concurrency_ceiling(&self) -> Option<usize> {
        self.inner.commit_concurrency_ceiling()
    }

    async fn commit_transition(
        &self,
        run_key: RunKey,
        transition: Transition,
        fence: WriteFence,
    ) -> Result<CommitResult> {
        self.commit_takes_its_time().await;
        self.inner
            .commit_transition(run_key, transition, fence)
            .await
    }

    async fn commit_transition_for_bundle(
        &self,
        run_key: RunKey,
        execution_home_bundle: ShardId,
        transition: Transition,
        fence: WriteFence,
    ) -> Result<CommitResult> {
        self.commit_takes_its_time().await;
        self.inner
            .commit_transition_for_bundle(run_key, execution_home_bundle, transition, fence)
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
        self.commit_takes_its_time().await;
        self.inner
            .commit_transition_pair(run_key, closing, successor_run_key, successor, fence)
            .await
    }

    async fn commit_successor_fallback(
        &self,
        run: RunKey,
        closing: Transition,
        start: Box<StartRequest>,
        fence: WriteFence,
    ) -> Result<CommitResult> {
        self.commit_takes_its_time().await;
        self.inner
            .commit_successor_fallback(run, closing, start, fence)
            .await
    }

    async fn commit_outbound_transition(
        &self,
        run: RunKey,
        transition: Transition,
        guard: DeliveryGuard,
        source_fence: WriteFence,
        fence: WriteFence,
    ) -> Result<CommitResult> {
        self.commit_takes_its_time().await;
        self.inner
            .commit_outbound_transition(run, transition, guard, source_fence, fence)
            .await
    }

    fn placement_ready(&self) -> bool {
        self.inner.placement_ready()
    }

    fn outbound_ready(&self) -> bool {
        self.inner.outbound_ready()
    }

    fn recovery_is_empty(&self) -> bool {
        self.inner.recovery_is_empty()
    }

    async fn prepare_placement_page(&self) -> Result<PlacementPage> {
        self.inner.prepare_placement_page().await
    }

    async fn ensure_outbound_prepared(&self) -> Result<()> {
        self.inner.ensure_outbound_prepared().await
    }

    async fn read_published_preparations(
        &self,
        home: ShardId,
        bound: ScanBound<Uuid>,
        after: Option<Uuid>,
        limit: usize,
    ) -> Result<OutboundPage<Uuid, PreparationToken>> {
        self.inner
            .read_published_preparations(home, bound, after, limit)
            .await
    }

    async fn read_operation_page(
        &self,
        home: ShardId,
        kind: OperationKind,
        bound: ScanBound<OperationKey>,
        after: Option<OperationKey>,
        limit: usize,
    ) -> Result<OutboundPage<OperationKey, OperationRow>> {
        self.inner
            .read_operation_page(home, kind, bound, after, limit)
            .await
    }

    async fn read_intent_page(
        &self,
        home: ShardId,
        bound: ScanBound<IntentKey>,
        after: Option<IntentKey>,
        limit: usize,
    ) -> Result<OutboundPage<IntentKey, IntentDescriptor>> {
        self.inner.read_intent_page(home, bound, after, limit).await
    }

    async fn load_intent(&self, key: IntentKey) -> Result<Option<IntentRow>> {
        self.inner.load_intent(key).await
    }

    async fn load_outbound_source(&self, run: RunKey) -> Result<LoadedRun> {
        self.inner.load_outbound_source(run).await
    }

    async fn reconcile_outbound_run(
        &self,
        home: ShardId,
        run: RunKey,
        fence: WriteFence,
    ) -> Result<()> {
        self.inner.reconcile_outbound_run(home, run, fence).await
    }

    async fn expand_close_batch(&self, key: IntentKey, fence: WriteFence) -> Result<bool> {
        self.inner.expand_close_batch(key, fence).await
    }

    async fn retire_intent(&self, proof: IntentRetirement, fence: WriteFence) -> Result<bool> {
        self.inner.retire_intent(proof, fence).await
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
    ) -> Result<Option<RunLookup>> {
        self.inner
            .lookup_run(namespace_id, workflow_id, run_id)
            .await
    }

    async fn list_runs_for_namespace(&self, namespace_id: NamespaceId) -> Result<Vec<RunKey>> {
        self.inner.list_runs_for_namespace(namespace_id).await
    }

    async fn load_run(&self, run_key: RunKey) -> Result<LoadedRun> {
        self.inner.load_run(run_key).await
    }

    async fn load_run_with_stats(&self, run_key: RunKey) -> Result<(LoadedRun, RunHistoryStats)> {
        self.inner.load_run_with_stats(run_key).await
    }

    async fn validate_activity_start_observation(
        &self,
        observed: &WorkflowState,
        activity_id: &str,
        home: ShardId,
        fence: WriteFence,
    ) -> Result<bool> {
        self.inner
            .validate_activity_start_observation(observed, activity_id, home, fence)
            .await
    }

    async fn read_history(
        &self,
        run_key: RunKey,
        after_event_id: i64,
        limit: usize,
    ) -> Result<Vec<HistoryEvent>> {
        self.inner
            .read_history(run_key, after_event_id, limit)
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

    async fn list_activity_dispatch_page(
        &self,
        range: &ActivityDiscoveryRange,
        cutoff: OffsetDateTime,
        after: Option<ActivityDispatchPosition>,
        limit: NonZeroU32,
    ) -> Result<ActivityDispatchPage> {
        self.inner
            .list_activity_dispatch_page(range, cutoff, after, limit)
            .await
    }

    async fn list_activity_dispatch_home_page(
        &self,
        home: ShardId,
        after: Option<ActivityHomePosition>,
        limit: NonZeroU32,
    ) -> Result<ActivityHomePage> {
        self.inner
            .list_activity_dispatch_home_page(home, after, limit)
            .await
    }

    async fn list_workflow_dispatch_page(
        &self,
        range: &WorkflowDiscoveryRange,
        after: Option<WorkflowDispatchPosition>,
        limit: NonZeroU32,
    ) -> Result<WorkflowDispatchPage> {
        self.inner
            .list_workflow_dispatch_page(range, after, limit)
            .await
    }

    async fn list_sticky_workflow_dispatch(
        &self,
        home: ShardId,
        after: Option<RunKey>,
        limit: NonZeroU32,
    ) -> Result<StickyWorkflowDispatchPage> {
        self.inner
            .list_sticky_workflow_dispatch(home, after, limit)
            .await
    }

    async fn list_workflow_dispatch_for_home(
        &self,
        home: ShardId,
        after: Option<RunKey>,
        limit: NonZeroU32,
    ) -> Result<Vec<RunKey>> {
        self.inner
            .list_workflow_dispatch_for_home(home, after, limit)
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

    async fn reconcile_activity_dispatch_page(
        &self,
        home: ShardId,
        run_key: RunKey,
        after: Option<ActivityRepairCursor>,
        fence: WriteFence,
    ) -> Result<ActivityRepairPage> {
        self.inner
            .reconcile_activity_dispatch_page(home, run_key, after, fence)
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

    async fn dispose_workflow_backlog_page(
        &self,
        after: Option<Uuid>,
    ) -> Result<WorkflowBacklogDisposal> {
        self.inner.dispose_workflow_backlog_page(after).await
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
    ) -> Result<Vec<DueTimer>> {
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
