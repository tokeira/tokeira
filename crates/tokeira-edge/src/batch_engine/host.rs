//! A node's part in batch operations: starting them, taking over those of a node
//! that stopped, and applying targets for the node that works a batch.
//!
//! The store holds everything that has to survive. What is here can be lost at any
//! time: another node then continues each batch from its last finished page.

use std::{
    collections::{HashMap, VecDeque},
    fmt,
    sync::{Arc, Mutex, MutexGuard},
    time::Duration,
};

use anyhow::{Context, Result};
use async_trait::async_trait;
use prost::Message as _;
use time::OffsetDateTime;
use tokeira_proto::workflowservice;
use tokeira_runtime::{
    BatchOperationInfo, BatchOperationSnapshot, JobId, RuntimeShutdownHandle, StartLimit,
    WorkflowExecutionRef, record_lease::HeldLease,
};
use tokeira_storage::{
    BatchOperationCreate, BatchOperationId, BatchOperationKey, BatchOperationRepository,
    BatchOperationState, BatchStop, InMemoryStore, LeaseClaim, NewBatchOperation, RecordWrite,
    StoredBatchOperation, StoredBatchRequest,
};
use tokeira_types::{EventPrincipal, NamespaceId};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::{
    apply_operation,
    job::{BatchJob, OldNodes, guard},
    pace::{BatchPace, NodePace},
    target_request_id,
};
use crate::{
    errors::{EdgeError, EdgeResult},
    translate::batch::{StartBatchOperationRequest, start_batch_request_to_edge},
    workflow_service::{BatchDispatchContext, WorkflowService},
};

/// How often a node looks for batches that nobody works and finished ones whose
/// time is up. A batch whose node died goes on within this time after its lease
/// has lapsed.
const SWEEP_INTERVAL: Duration = Duration::from_secs(10);
/// The pause before the next page, when one tick's page was full.
const SWEEP_NEXT_PAGE: Duration = Duration::from_secs(1);
/// The rows one tick reads, so its work does not grow with the number of batches.
const SWEEP_ROWS: usize = 1000;
/// How many batches of other nodes a node keeps the requests of. A request can hold
/// 2 MiB, and the working node sends up to 50 targets of it a second.
const LOADED_REQUESTS: usize = 16;
/// How often a stop is tried against a batch that keeps moving on. A page takes a
/// batch longer than all of them.
const STOP_TRIES: usize = 5;
/// The batches of a deleted namespace that one call removes.
const DELETED_AT_ONCE: usize = 100;

/// One target of a batch that another node works, on its way to the node that owns
/// the target's workflow.
///
/// It names the batch and carries none of its content. The receiver reads the batch
/// from the store, so a caller can't have it do anything that no client asked for.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ForwardedBatchTarget {
    /// The batch, with the incarnation that a deleted and re-created job lacks.
    pub batch: BatchOperationId,
    /// The epoch of the sender's lease. A later owner's batch refuses it.
    pub epoch: u64,
    /// The execution to apply the batch's operation to.
    pub target: WorkflowExecutionRef,
}

/// Why a call for a target brought no success.
#[derive(Debug, thiserror::Error)]
pub enum BatchTargetError {
    /// The operation's own error, or `RemoteRouteUnsupported` when no node answered as
    /// the workflow's owner: the batch then looks the owner up again.
    #[error(transparent)]
    Failed(#[from] EdgeError),
    /// The node there doesn't have this call, as one of the previous release. That says
    /// nothing about the target.
    #[error("the node doesn't know how to apply a batch target")]
    UnknownCall,
}

/// Sends one attempt at a target to the node that owns the target's workflow.
#[async_trait]
pub trait BatchTargetForwarder: fmt::Debug + Send + Sync + 'static {
    /// Apply `target` on the node at `owner`, within `limit`.
    async fn apply(
        &self,
        owner: &str,
        target: &ForwardedBatchTarget,
        limit: Duration,
    ) -> Result<(), BatchTargetError>;
}

/// A batch's request, ready to be applied.
#[derive(Debug)]
pub(crate) struct LoadedBatch {
    pub(crate) request: StartBatchOperationRequest,
    identity: String,
    principal: Option<EventPrincipal>,
}

impl LoadedBatch {
    pub(crate) fn new(
        request: StartBatchOperationRequest,
        identity: String,
        starter: Option<&EventPrincipal>,
    ) -> Self {
        Self {
            request,
            identity,
            // v1.32.0's batcher calls through the internal frontend, whose claims name
            // the server itself, so the events of a batch carry that name and not its
            // starter's (`common/authorization/claim_mapper.go:73`,
            // `common/authorization/principal.go:7-8`,
            // `service/history/workflow/mutable_state_impl.go:7694-7711 @ v1.32.0`).
            // Events carry principals only where the start did.
            principal: starter.map(|_| EventPrincipal {
                principal_type: "temporal".to_owned(),
                name: "internal".to_owned(),
            }),
        }
    }

    /// Read a stored request. It was checked when the batch started.
    fn decode(stored: &StoredBatchRequest) -> Result<Self> {
        let request =
            workflowservice::StartBatchOperationRequest::decode(stored.start_request.as_slice())
                .context("a stored batch request is not readable")?;
        let request =
            start_batch_request_to_edge(request).context("a stored batch request is refused")?;
        Ok(Self::new(
            request,
            stored.identity.clone(),
            stored.principal.as_ref(),
        ))
    }

    /// Whose call each attempt at `target` is, with the request id that all of them
    /// share.
    pub(super) fn context(
        &self,
        namespace_id: NamespaceId,
        incarnation: Uuid,
        target: &WorkflowExecutionRef,
    ) -> BatchDispatchContext {
        BatchDispatchContext {
            namespace_id,
            namespace_name: self.request.namespace.clone(),
            identity: self.identity.clone(),
            principal: self.principal.clone(),
            request_id: target_request_id(&self.request, incarnation, target),
        }
    }
}

/// What a stop came to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum BatchStopOutcome {
    Stopped,
    /// The batch had already ended.
    Finished,
    NotFound,
}

/// What this node works batches with, shared by every handle of its service.
pub struct BatchHost {
    repository: Arc<dyn BatchOperationRepository>,
    /// This process, as the owner of leases. A restarted node has another name, so
    /// it waits for its earlier leases like any other node.
    node: String,
    /// Owns the tasks that work batches, so a shutdown waits for them.
    tasks: RuntimeShutdownHandle,
    pace: Arc<NodePace>,
    /// `None` on a node that owns every workflow.
    forwarder: Option<Arc<dyn BatchTargetForwarder>>,
    /// The batches being worked here. A stop that arrives here ends one at once; one
    /// that arrives elsewhere is seen within a second.
    jobs: Mutex<HashMap<BatchOperationId, HeldLease>>,
    /// The requests of batches that other nodes work, newest last.
    loaded: Mutex<VecDeque<(BatchOperationId, Arc<LoadedBatch>)>>,
}

impl fmt::Debug for BatchHost {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BatchHost")
            .field("node", &self.node)
            .finish_non_exhaustive()
    }
}

impl Default for BatchHost {
    /// Batches in this process's memory, for a service with no store of its own.
    fn default() -> Self {
        Self::new(
            Arc::new(InMemoryStore::default()),
            "local",
            RuntimeShutdownHandle::new(),
        )
    }
}

impl BatchHost {
    /// Work the batches in `repository` as `node`, in tasks that `tasks` owns.
    pub fn new(
        repository: Arc<dyn BatchOperationRepository>,
        node: impl Into<String>,
        tasks: RuntimeShutdownHandle,
    ) -> Self {
        Self {
            repository,
            node: node.into(),
            tasks,
            pace: Arc::new(NodePace::new(None)),
            forwarder: None,
            jobs: Mutex::default(),
            loaded: Mutex::default(),
        }
    }

    /// Have the batches of this node share one pace while `limit` is set.
    pub fn with_start_limit(mut self, limit: Option<Arc<StartLimit>>) -> Self {
        self.pace = Arc::new(NodePace::new(limit));
        self
    }

    /// Send the targets that other nodes own through `forwarder`.
    pub fn with_forwarder(mut self, forwarder: Arc<dyn BatchTargetForwarder>) -> Self {
        self.forwarder = Some(forwarder);
        self
    }

    /// The store of the batches.
    pub fn repository(&self) -> &Arc<dyn BatchOperationRepository> {
        &self.repository
    }

    pub(super) fn forwarder(&self) -> Option<&Arc<dyn BatchTargetForwarder>> {
        self.forwarder.as_ref()
    }

    /// The name this node takes leases in.
    pub(crate) fn node(&self) -> &str {
        &self.node
    }

    /// Record a new batch and begin to work it. `false` if the job already exists.
    pub(crate) async fn start(
        self: &Arc<Self>,
        service: &WorkflowService,
        new: &NewBatchOperation,
        batch: LoadedBatch,
    ) -> Result<bool> {
        let sent = Instant::now();
        match self.repository.create_batch_operation(new).await? {
            BatchOperationCreate::Created(row) => {
                self.work(service, row, sent, Arc::new(batch));
                Ok(true)
            }
            BatchOperationCreate::AlreadyExists => Ok(false),
        }
    }

    /// Stop a running batch, whichever node works it.
    ///
    /// A batch that is ending may move on between the read and the write, so a lost
    /// race is tried again, a few times.
    pub(crate) async fn stop(
        &self,
        key: &BatchOperationKey,
        stop: &BatchStop,
        now: OffsetDateTime,
    ) -> EdgeResult<BatchStopOutcome> {
        if !can_exist(key) {
            return Ok(BatchStopOutcome::NotFound);
        }
        for _ in 0..STOP_TRIES {
            let found = self.repository.load_batch_operation(key).await;
            let Some(row) = found.map_err(store_error)? else {
                return Ok(BatchStopOutcome::NotFound);
            };
            if row.record.state != BatchOperationState::Running {
                return Ok(BatchStopOutcome::Finished);
            }
            let close_time = now.max(row.record.start_time);
            let stopped = self
                .repository
                .stop_batch_operation(&row.version(), stop, close_time)
                .await;
            match stopped.map_err(store_error)? {
                RecordWrite::Applied(row) => {
                    self.let_go(&row.id());
                    return Ok(BatchStopOutcome::Stopped);
                }
                RecordWrite::NotFound => return Ok(BatchStopOutcome::NotFound),
                RecordWrite::Conflict => {}
            }
        }
        Err(EdgeError::ServiceUnavailable(
            "the batch operation changed while it was being stopped".to_owned(),
        ))
    }

    /// What a caller sees of a batch, or `None` if there is no such job.
    ///
    /// The reason is the one the batch was started with, also once it is stopped. A
    /// completed batch reports as its total what it did, and any other batch what was
    /// counted when it began, with the progress last recorded
    /// (`service/frontend/workflow_handler.go:6112-6199 @ v1.32.0`).
    pub(crate) async fn describe(
        &self,
        key: &BatchOperationKey,
    ) -> EdgeResult<Option<BatchOperationSnapshot>> {
        if !can_exist(key) {
            return Ok(None);
        }
        let found = self.repository.load_batch_request(key).await;
        let Some((row, stored)) = found.map_err(store_error)? else {
            return Ok(None);
        };
        let request = LoadedBatch::decode(&stored)?.request;
        let record = row.record;
        let (total, completed, failed) = match record.state {
            BatchOperationState::Completed => (
                record.completed + record.failed,
                record.completed,
                record.failed,
            ),
            // The counts of a batch that failed by itself went with its activity.
            BatchOperationState::Failed if record.stop.is_none() => (0, 0, 0),
            BatchOperationState::Running | BatchOperationState::Failed => (
                record.total.unwrap_or_default(),
                record.completed,
                record.failed,
            ),
        };
        Ok(Some(BatchOperationSnapshot {
            job_id: JobId(row.key.job_id),
            namespace_id: row.key.namespace_id,
            operation_type: record.operation_type,
            state: record.state,
            start_time: record.start_time,
            close_time: record.close_time,
            total_operation_count: total,
            complete_operation_count: completed,
            failure_operation_count: failed,
            identity: stored.identity,
            reason: request.reason,
            visibility_query: request.visibility_query,
            executions: request.executions,
        }))
    }

    /// One page of a namespace's batches, and the token of the next.
    pub(crate) async fn list(
        &self,
        namespace_id: NamespaceId,
        page_size: usize,
        token: &[u8],
    ) -> EdgeResult<(Vec<BatchOperationInfo>, Option<Vec<u8>>)> {
        super::list::list(self.repository.as_ref(), namespace_id, page_size, token).await
    }

    /// Delete every batch of a namespace that is going away. The nodes that work them
    /// see it within a second.
    pub(crate) async fn delete_namespace(&self, namespace_id: NamespaceId) -> Result<()> {
        while self
            .repository
            .delete_namespace_batch_operations(namespace_id, DELETED_AT_ONCE)
            .await?
            == DELETED_AT_ONCE
        {}
        Ok(())
    }

    /// Let go of a batch that was stopped, if this node works it.
    fn let_go(&self, id: &BatchOperationId) {
        if let Some(lease) = self.jobs().get(id) {
            lease.end();
        }
    }

    /// Work `row`, whose lease this node took with a write sent at `sent`.
    fn work(
        self: &Arc<Self>,
        service: &WorkflowService,
        row: StoredBatchOperation,
        sent: Instant,
        batch: Arc<LoadedBatch>,
    ) {
        let claim = LeaseClaim {
            owner: self.node.clone(),
            epoch: row.lease.epoch,
        };
        let lease = HeldLease::new(claim, sent);
        let ended = self.tasks.cancellation_token().child_token();
        let id = row.id();
        self.jobs().insert(id.clone(), lease.clone());
        let _guard = self.tasks.spawn(guard(
            self.repository.clone(),
            id.clone(),
            lease.clone(),
            ended.clone(),
        ));
        let job = BatchJob {
            service: service.clone(),
            host: self.clone(),
            batch,
            id: id.clone(),
            pace: BatchPace::new(self.pace.clone(), lease.clone(), ended),
            lease,
            old_nodes: OldNodes::default(),
        };
        let host = self.clone();
        let _job = self.tasks.spawn(async move {
            job.run(row).await;
            host.jobs().remove(&id);
        });
    }

    fn jobs(&self) -> MutexGuard<'_, HashMap<BatchOperationId, HeldLease>> {
        self.jobs
            .lock()
            .expect("nothing can panic while the map of batches is read or written")
    }

    /// Take over abandoned batches and delete old ones, until `shutdown`.
    pub async fn sweep(self: Arc<Self>, service: WorkflowService, shutdown: CancellationToken) {
        let mut after = None;
        loop {
            match self.sweep_page(&service, after.as_ref()).await {
                Ok(next) => after = next,
                Err(error) => tracing::warn!(%error, "the sweep of batch operations failed"),
            }
            let pause = if after.is_some() {
                SWEEP_NEXT_PAGE
            } else {
                SWEEP_INTERVAL
            };
            tokio::select! {
                biased;
                () = shutdown.cancelled() => return,
                () = tokio::time::sleep(pause) => {}
            }
        }
    }

    /// Sweep one page after `after`, and return where the next one begins. `None` is
    /// the start of the next round.
    pub(crate) async fn sweep_page(
        self: &Arc<Self>,
        service: &WorkflowService,
        after: Option<&BatchOperationKey>,
    ) -> Result<Option<BatchOperationKey>> {
        let rows = self
            .repository
            .scan_batch_operations(after, SWEEP_ROWS)
            .await?;
        let next = (rows.len() == SWEEP_ROWS)
            .then(|| rows.last().map(|row| row.key.clone()))
            .flatten();
        let mut retentions = HashMap::new();
        for row in rows {
            if self.tasks.cancellation_token().is_cancelled() {
                break;
            }
            let key = row.key.clone();
            // One bad row must not keep the others from their turn.
            if let Err(error) = self.sweep_row(service, row, &mut retentions).await {
                tracing::warn!(%error, ?key, "a batch operation could not be swept");
            }
        }
        Ok(next)
    }

    async fn sweep_row(
        self: &Arc<Self>,
        service: &WorkflowService,
        row: StoredBatchOperation,
        retentions: &mut HashMap<NamespaceId, Option<time::Duration>>,
    ) -> Result<()> {
        let running = row.record.state == BatchOperationState::Running;
        if running && (row.lease.is_held(row.store_time) || self.jobs().contains_key(&row.id())) {
            return Ok(());
        }
        let namespace_id = row.key.namespace_id;
        let retention = match retentions.get(&namespace_id) {
            Some(retention) => *retention,
            None => {
                let retention = service.batch_retention(namespace_id).await?;
                retentions.insert(namespace_id, retention);
                retention
            }
        };
        let over = match retention {
            // A batch that was started while its namespace went away.
            None => true,
            Some(retention) => row
                .record
                .close_time
                .is_some_and(|closed| row.store_time >= closed.saturating_add(retention)),
        };
        if over {
            // A conflict means that somebody else was here first.
            let _ = self
                .repository
                .delete_batch_operation(&row.version())
                .await?;
            return Ok(());
        }
        if !running {
            return Ok(());
        }
        // Before the claim, so that a request this node can't read is left for one that
        // can.
        let Some(batch) = self.read_request(&row.id()).await? else {
            return Ok(());
        };
        let sent = Instant::now();
        let claimed = self
            .repository
            .claim_batch_operation(&row.id(), &self.node)
            .await?;
        let RecordWrite::Applied(row) = claimed else {
            return Ok(());
        };
        tracing::info!(job_id = %row.key.job_id, epoch = row.lease.epoch, "took over a batch operation");
        self.work(service, row, sent, Arc::new(batch));
        Ok(())
    }

    /// Apply one attempt at a target for the node that works its batch. `None` if that
    /// node doesn't work it any more.
    pub(crate) async fn apply_forwarded(
        &self,
        service: &WorkflowService,
        forwarded: &ForwardedBatchTarget,
    ) -> EdgeResult<Option<EdgeResult<()>>> {
        let id = &forwarded.batch;
        let row = self
            .repository
            .load_batch_operation(&id.key)
            .await
            .map_err(store_error)?;
        let current = row.is_some_and(|row| {
            row.record.incarnation == id.incarnation
                && row.record.state == BatchOperationState::Running
                && row.lease.epoch == forwarded.epoch
                && row.lease.is_held(row.store_time)
        });
        if !current {
            return Ok(None);
        }
        let Some(batch) = self.load(id).await.map_err(store_error)? else {
            return Ok(None);
        };
        let context = batch.context(id.key.namespace_id, id.incarnation, &forwarded.target);
        let applied = apply_operation(service, &context, &batch.request, &forwarded.target).await;
        // The answer to a target that is already gone is a success, and only here is it
        // known that the target, and nothing else, was not found.
        Ok(Some(
            match super::classify(&applied, &batch.request.operation_params) {
                super::AttemptVerdict::Complete => Ok(()),
                _ => applied,
            },
        ))
    }

    /// The request of `id`, or `None` if that life of the job is over.
    async fn read_request(&self, id: &BatchOperationId) -> Result<Option<LoadedBatch>> {
        match self.repository.load_batch_request(&id.key).await? {
            Some((row, stored)) if row.record.incarnation == id.incarnation => {
                LoadedBatch::decode(&stored).map(Some)
            }
            _ => Ok(None),
        }
    }

    /// [`Self::read_request`], for the many targets of a batch that another node works.
    async fn load(&self, id: &BatchOperationId) -> Result<Option<Arc<LoadedBatch>>> {
        let found = self
            .loaded()
            .iter()
            .find(|(loaded, _)| loaded == id)
            .map(|(_, batch)| batch.clone());
        if found.is_some() {
            return Ok(found);
        }
        let Some(batch) = self.read_request(id).await?.map(Arc::new) else {
            return Ok(None);
        };
        let mut loaded = self.loaded();
        if loaded.len() == LOADED_REQUESTS {
            loaded.pop_front();
        }
        loaded.push_back((id.clone(), batch.clone()));
        Ok(Some(batch))
    }

    fn loaded(&self) -> MutexGuard<'_, VecDeque<(BatchOperationId, Arc<LoadedBatch>)>> {
        self.loaded
            .lock()
            .expect("nothing can panic while the loaded requests are read or written")
    }
}

/// Whether a job may have this ID. None was ever started with a NUL, which the store
/// can't even be asked about.
fn can_exist(key: &BatchOperationKey) -> bool {
    !key.job_id.contains('\0')
}

/// A store that can't answer makes the call `UNAVAILABLE`, which clients retry.
pub(crate) fn store_error(error: anyhow::Error) -> EdgeError {
    match EdgeError::from(error) {
        EdgeError::Internal(message) => EdgeError::ServiceUnavailable(message),
        classified => classified,
    }
}
