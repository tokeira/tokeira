//! Working one batch, from the page after its last finished one to its end.
//!
//! A page is up to 1,000 targets (`service/worker/batcher/activities.go:40
//! @ v1.32.0`). The record moves on only when every target of a page has ended, in
//! one write with the counts, so a batch that another node takes over continues at a
//! page's start. Targets of that page that were already done are sent again, with the
//! request ID they had before. That is how v1.32.0's batcher resumes from its
//! heartbeat (`activities.go:146-154, 421-428 @ v1.32.0`).
//!
//! One page is worked at a time and none is held longer, so a batch of any size
//! costs the memory of a page.

use std::{
    collections::{HashMap, VecDeque},
    pin::Pin,
    sync::{Arc, Mutex, Once, OnceLock},
    time::Duration,
};

use tokeira_runtime::{
    BatchOperationParams, BatchResetTarget, WorkflowExecutionRef,
    record_lease::{HeldLease, answer},
};
use tokeira_storage::{
    BatchCursor, BatchOperationId, BatchOperationRecord, BatchOperationRepository,
    BatchOperationState, LeaseAfterWrite, RecordWrite, StoredBatchOperation,
};
use tokio::time::{Instant, sleep, sleep_until};
use tokio_util::sync::CancellationToken;

use super::{
    ItemOutcome, apply_operation,
    host::{BatchHost, BatchTargetError, ForwardedBatchTarget, LoadedBatch},
    pace::BatchPace,
    run_item, target_query,
};
use crate::{
    errors::{EdgeError, EdgeResult},
    routing::RouteTarget,
    workflow_service::{BatchDispatchContext, WorkflowService},
};

/// The targets of one page (`service/worker/batcher/activities.go:40 @ v1.32.0`).
pub(super) const PAGE_SIZE: usize = 1000;

/// The waits after a list or a count that failed: those of the activity v1.32.0's
/// batcher runs in, which is retried without end
/// (`service/worker/batcher/workflow.go:123-135 @ v1.32.0`).
const LOOKUP_RETRY_FIRST: Duration = Duration::from_secs(10);
const LOOKUP_RETRY_FACTOR: f64 = 1.7;
const LOOKUP_RETRY_LONGEST: Duration = Duration::from_secs(5 * 60);

/// The pause after a write to the record that got no answer.
const COMMIT_RETRY: Duration = Duration::from_secs(1);

/// How often the working node looks whether the batch is still its own. A stop that
/// reached another node ends the work here within this time.
const WATCH_INTERVAL: Duration = Duration::from_secs(1);

/// How long a target whose owner doesn't know the call waits before it is looked at
/// again, in case its shard has moved.
const LOOK_AGAIN: Duration = Duration::from_secs(1);

/// How long a node that doesn't know the call is left alone. After that one target
/// asks it again.
const ASK_AGAIN: Duration = Duration::from_secs(5);

/// Keep the lease of `id`, and watch for a stop, until this node has to let go of the
/// batch or is done with it. Then cancel `ended`.
///
/// This runs beside the work, so that nothing the work waits for can hold up a
/// renewal.
pub(super) async fn guard(
    repository: Arc<dyn BatchOperationRepository>,
    id: BatchOperationId,
    lease: HeldLease,
    ended: CancellationToken,
) {
    let claim = lease.claim().clone();
    let renewals = lease.keep(|| repository.renew_batch_operation(&id, &claim));
    let watch = async {
        loop {
            sleep(WATCH_INTERVAL).await;
            match answer(repository.load_batch_operation(&id.key)).await {
                Ok(Some(row))
                    if row.record.incarnation == id.incarnation
                        && row.record.state == BatchOperationState::Running
                        && row.lease.epoch == claim.epoch => {}
                Ok(_) => return,
                // The lease settles how long this node may go on without the store.
                Err(error) => tracing::debug!(%error, ?id, "a batch could not be looked up"),
            }
        }
    };
    tokio::select! {
        biased;
        // A shutdown keeps the lease, so that the job can pass it on.
        () = ended.cancelled() => return,
        () = renewals => {}
        () = watch => lease.end(),
    }
    ended.cancel();
}

/// One batch that this node works. Every method that returns an `Option` answers
/// `None` once this node has to let go of the batch.
pub(super) struct BatchJob {
    pub(super) service: WorkflowService,
    pub(super) host: Arc<BatchHost>,
    pub(super) batch: Arc<LoadedBatch>,
    pub(super) id: BatchOperationId,
    pub(super) lease: HeldLease,
    pub(super) pace: BatchPace,
    /// Whether the log has said that a node refuses this node's credential. Every target
    /// there meets the same refusal.
    pub(super) credential_refused: Once,
}

/// Some targets, and where the next page begins. No cursor means that this is the
/// last page.
struct Page {
    targets: Vec<WorkflowExecutionRef>,
    next: Option<BatchCursor>,
}

/// One target of a page, and what this node has learned of it. It is the same item until
/// the target ends, also after a wait for another node.
#[derive(Clone)]
struct Item {
    target: WorkflowExecutionRef,
    /// The run that a reset by build ID has found for a target without a run ID, with the
    /// context of a call for that run ([`BatchJob::send`]).
    found: Arc<OnceLock<(WorkflowExecutionRef, BatchDispatchContext)>>,
}

impl From<WorkflowExecutionRef> for Item {
    fn from(target: WorkflowExecutionRef) -> Self {
        Self {
            target,
            found: Arc::default(),
        }
    }
}

impl BatchJob {
    /// Work the batch from `row` until it ends or this node lets go of it.
    pub(super) async fn run(self, mut row: StoredBatchOperation) {
        if self.work(&mut row).await.is_none() {
            self.pass_on(&row).await;
        }
        self.lease.end();
    }

    async fn work(&self, row: &mut StoredBatchOperation) -> Option<()> {
        let namespace_id = self.id.key.namespace_id;
        let query = target_query(&self.batch.request);
        if row.record.total.is_none() {
            let count = || {
                self.service
                    .count_workflows_batch_internal(namespace_id, query.clone())
            };
            let mut record = row.record.clone();
            match self.look_up(count).await? {
                Ok(total) => record.total = Some(total),
                Err(error) => return self.give_up(row, &error).await,
            }
            self.commit(row, record).await?;
        }
        while row.record.state == BatchOperationState::Running {
            let page = match &self.batch.request.executions {
                Some(targets) => listed_page(targets, &row.record.cursor),
                None => {
                    let token = row.record.cursor.page_token.clone();
                    let read = || {
                        self.service.list_workflows_batch_internal(
                            namespace_id,
                            query.clone(),
                            &token,
                            PAGE_SIZE,
                        )
                    };
                    match self.look_up(read).await? {
                        Ok((targets, next)) => Page {
                            targets,
                            next: next.map(|page_token| BatchCursor {
                                page_token,
                                index: 0,
                            }),
                        },
                        Err(error) => return self.give_up(row, &error).await,
                    }
                }
            };
            let items = page.targets.into_iter().map(Item::from).collect();
            let run = |item, retries| self.run_target(item, retries);
            let counts = apply_page(&self.pace, items, run).await?;
            let mut record = row.record.clone();
            record.completed += counts.completed;
            record.failed += counts.failed;
            match page.next {
                Some(cursor) => record.cursor = cursor,
                None => self.close(&mut record, BatchOperationState::Completed),
            }
            self.commit(row, record).await?;
        }
        Some(())
    }

    /// Fail the batch for an error that no retry would mend.
    async fn give_up(&self, row: &mut StoredBatchOperation, error: &EdgeError) -> Option<()> {
        tracing::warn!(%error, id = ?self.id, "a batch operation can't find its targets");
        let mut record = row.record.clone();
        self.close(&mut record, BatchOperationState::Failed);
        self.commit(row, record).await
    }

    fn close(&self, record: &mut BatchOperationRecord, state: BatchOperationState) {
        record.state = state;
        // Another node may have started the batch, by a clock that is ahead.
        record.close_time = Some(self.service.clock().now().max(record.start_time));
    }

    /// Read from visibility until it answers. A read it refuses as invalid is refused
    /// for good (`service/worker/batcher/activities.go:187-199, 475-484 @ v1.32.0`).
    /// The batch keeps its lease through the waits.
    async fn look_up<T, F>(&self, mut read: impl FnMut() -> F) -> Option<EdgeResult<T>>
    where
        F: Future<Output = EdgeResult<T>>,
    {
        let mut wait = LOOKUP_RETRY_FIRST;
        loop {
            match self.pace.unless_ended(read()).await? {
                Err(error) if !matches!(error, EdgeError::BadRequest(_)) => {
                    tracing::warn!(%error, id = ?self.id, "a batch operation waits for visibility");
                }
                answer => return Some(answer),
            }
            self.pace.unless_ended(sleep(wait)).await?;
            wait = wait.mul_f64(LOOKUP_RETRY_FACTOR).min(LOOKUP_RETRY_LONGEST);
        }
    }

    /// Write `record` over `row`'s, and take the answer as the new `row`.
    ///
    /// The lease alone decides whether this may still be written. A page that was
    /// finished as the node began to shut down is therefore not done twice.
    async fn commit(
        &self,
        row: &mut StoredBatchOperation,
        record: BatchOperationRecord,
    ) -> Option<()> {
        let repository = self.host.repository();
        while self.lease.wait_to_send().await {
            let sent = Instant::now();
            let version = row.version();
            let written = repository.commit_batch_operation(
                &version,
                self.lease.claim(),
                &record,
                LeaseAfterWrite::Keep,
            );
            let found = match answer(written).await {
                Ok(RecordWrite::Applied(after)) => {
                    self.lease.confirm(sent);
                    *row = after;
                    return Some(());
                }
                Ok(RecordWrite::NotFound) => return None,
                // Either the batch is no longer this node's, or an earlier try of this
                // very write arrived and its answer was lost.
                Ok(RecordWrite::Conflict) => {
                    answer(repository.load_batch_operation(&self.id.key)).await
                }
                Err(error) => Err(error),
            };
            match found {
                Ok(Some(after))
                    if after.version == row.version + 1
                        && after.lease.epoch == row.lease.epoch
                        && after.record == record =>
                {
                    *row = after;
                    return Some(());
                }
                Ok(_) => return None,
                Err(error) => {
                    tracing::warn!(%error, id = ?self.id, "a batch's progress got no answer");
                }
            }
            sleep(COMMIT_RETRY).await;
        }
        None
    }

    /// Free the lease if it is still held, which it is when the node shuts down.
    /// Another node then goes on without waiting for it to lapse.
    async fn pass_on(&self, row: &StoredBatchOperation) {
        if !self.lease.may_send() {
            return;
        }
        let version = row.version();
        let release = self.host.repository().commit_batch_operation(
            &version,
            self.lease.claim(),
            &row.record,
            LeaseAfterWrite::Release,
        );
        if let Err(error) = answer(release).await {
            // Nothing is lost by it: the lease lapses by itself.
            tracing::debug!(%error, id = ?self.id, "a batch's lease was not released");
        }
    }

    fn context_for(&self, target: &WorkflowExecutionRef) -> BatchDispatchContext {
        self.batch
            .context(self.id.key.namespace_id, self.id.incarnation, target)
    }

    /// Bring one target to its end, or find that it has to wait for another node.
    async fn run_target(&self, item: Item, retries: u32) -> Option<ItemOutcome> {
        let context = self.context_for(&item.target);
        // Hundreds of targets may wait for one node. Looking at them comes before the
        // pace, so that it takes no attempt from the others.
        let route = self.service.route_batch_target(&context, &item.target);
        if let Ok(RouteTarget::Remote { target: owner }) = self.pace.unless_ended(route).await?
            && !self.host.old_nodes.may_ask(&owner)
        {
            return Some(ItemOutcome::Waits { retries });
        }
        run_item(
            &self.batch.request.operation_params,
            &self.pace,
            retries,
            |deadline| self.send(&item, &context, deadline),
        )
        .await
    }

    /// The run that a reset by build ID is for, if `target` names none, with the context
    /// of a call for that run.
    async fn find_reset_run(
        &self,
        target: &WorkflowExecutionRef,
        context: &BatchDispatchContext,
    ) -> EdgeResult<Option<(WorkflowExecutionRef, BatchDispatchContext)>> {
        let BatchOperationParams::Reset {
            target:
                BatchResetTarget::BuildId {
                    build_id,
                    current_run_only: false,
                },
            ..
        } = &self.batch.request.operation_params
        else {
            return Ok(None);
        };
        if target.run_id.is_some() {
            return Ok(None);
        }
        let run_id = self
            .service
            .find_reset_run_batch_internal(context, &target.workflow_id, build_id)
            .await?;
        let run = WorkflowExecutionRef {
            run_id: Some(run_id.0.to_string()),
            ..target.clone()
        };
        let context = self.context_for(&run);
        Ok(Some((run, context)))
    }

    /// Make one call for `item`, on the node that owns its workflow at this moment.
    /// Ownership may move while a target is retried, so each call looks it up. `None` if
    /// this node may not send any more, or not now.
    ///
    /// The item keeps the run that a reset by build ID has found, for every later call that
    /// this node makes: v1.32.0's batcher writes it into the target, and derives the request
    /// ID from it (`service/worker/batcher/activities.go:718-750, 1171-1183 @ v1.32.0`). If
    /// the answer to a reset is lost, the next call then repeats that reset, and doesn't
    /// look at the run it made.
    async fn send(
        &self,
        item: &Item,
        context: &BatchDispatchContext,
        deadline: Instant,
    ) -> Option<Result<(), BatchTargetError>> {
        let Item { target, found } = item;
        if found.get().is_none() {
            match self.find_reset_run(target, context).await {
                Ok(Some(run)) => {
                    found.get_or_init(|| run);
                }
                Ok(None) => {}
                Err(error) => return Some(Err(error.into())),
            }
        }
        let (target, context) = found
            .get()
            .map_or((target, context), |(target, context)| (target, context));
        let route = match self.service.route_batch_target(context, target).await {
            Ok(route) => route,
            Err(error) => return Some(Err(error.into())),
        };
        // The look-up may have taken until after the lease's last safe moment. Another
        // node could then have the batch when this call arrives.
        if !self.lease.may_send() {
            return None;
        }
        Some(match (route, self.host.forwarder()) {
            (RouteTarget::Local, _) => {
                apply_operation(&self.service, context, &self.batch.request, target)
                    .await
                    .map_err(BatchTargetError::Failed)
            }
            (RouteTarget::Remote { target: owner }, Some(forwarder)) => {
                let forwarded = ForwardedBatchTarget {
                    batch: self.id.clone(),
                    epoch: self.lease.claim().epoch,
                    target: target.clone(),
                };
                let left = deadline.saturating_duration_since(Instant::now());
                // The other node applies the target whether or not its answer is
                // awaited, so a batch that ends here doesn't wait for a silent peer.
                let answer = forwarder.apply(&owner, &forwarded, left);
                let answer = self.pace.unless_ended(answer).await?;
                self.note(&owner, answer)
            }
            (RouteTarget::Remote { target }, None) => {
                Err(EdgeError::RemoteRouteUnsupported { target }.into())
            }
        })
    }

    /// Remember what `answer` says of the node at `owner`, and log what an operator has
    /// to know. Every target there gets the same answer, so once is enough.
    fn note(
        &self,
        owner: &str,
        answer: Result<(), BatchTargetError>,
    ) -> Result<(), BatchTargetError> {
        match answer {
            Err(BatchTargetError::UnknownCall) => {
                // A node of the previous release and one without peer credentials answer
                // alike. The second is waited for without end, so this has to be seen.
                if self.host.old_nodes.put_off(owner) {
                    tracing::warn!(
                        owner,
                        id = ?self.id,
                        "a node can't apply batch targets, and those it owns wait: upgrade it if \
                         it runs an earlier release, or else configure its peer credentials"
                    );
                }
                answer
            }
            Err(error @ BatchTargetError::CredentialRefused(_)) => {
                // It knows the call, so no target has to wait for its upgrade.
                self.host.old_nodes.forget(owner);
                self.credential_refused.call_once(|| {
                    tracing::warn!(
                        %error,
                        owner,
                        id = ?self.id,
                        "a batch's targets fail on a node that refuses this node's credential: \
                         check the peer keys of both"
                    );
                });
                // Counted against the target like a node that is too busy, which both
                // clients of `BatchClient` ask again.
                Err(EdgeError::ServiceUnavailable(error.to_string()).into())
            }
            // Nothing answered there, so nothing is known of the node.
            Err(BatchTargetError::Failed(EdgeError::RemoteRouteUnsupported { .. })) => answer,
            _ => {
                self.host.old_nodes.forget(owner);
                answer
            }
        }
    }
}

/// The nodes that don't know the call, each with the time when it may be asked again.
///
/// While the cluster is being upgraded, a node of the previous release can own
/// hundreds of the targets of several batches. One of them at a time finds out whether the
/// node has been replaced, and the rest wait for that without calling.
#[derive(Debug, Default)]
pub(super) struct OldNodes(Mutex<HashMap<String, Instant>>);

impl OldNodes {
    /// Whether to call `owner` now. Once its time has come, only the first to ask here
    /// may, and the time moves on for the others.
    fn may_ask(&self, owner: &str) -> bool {
        let now = Instant::now();
        match self.lock().get_mut(owner) {
            Some(again) if *again > now => false,
            Some(again) => {
                *again = now + ASK_AGAIN;
                true
            }
            None => true,
        }
    }

    /// Leave `owner` alone for a while. Whether this is news.
    fn put_off(&self, owner: &str) -> bool {
        let again = Instant::now() + ASK_AGAIN;
        self.lock().insert(owner.to_owned(), again).is_none()
    }

    /// `owner` knows the call.
    fn forget(&self, owner: &str) {
        self.lock().remove(owner);
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<String, Instant>> {
        self.0
            .lock()
            .expect("nothing can panic while a node is looked up or noted")
    }
}

/// The page of `targets` that begins at `cursor`.
fn listed_page(targets: &[WorkflowExecutionRef], cursor: &BatchCursor) -> Page {
    let rest = usize::try_from(cursor.index)
        .ok()
        .and_then(|index| targets.get(index..))
        .unwrap_or_default();
    let page = &rest[..rest.len().min(PAGE_SIZE)];
    Page {
        targets: page.to_vec(),
        next: (page.len() < rest.len()).then(|| BatchCursor {
            page_token: Vec::new(),
            index: cursor.index + page.len() as u64,
        }),
    }
}

/// How the targets of a page ended.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct PageCounts {
    pub(super) completed: u64,
    pub(super) failed: u64,
}

/// The targets of a page that hold no place.
struct Queue<T> {
    fresh: std::vec::IntoIter<T>,
    /// Those that wait for another node, each with the time when it is looked at again
    /// and the retries it has used. The next one is at the front.
    waiting: VecDeque<(Instant, T, u32)>,
}

impl<T> Queue<T> {
    /// The target that takes a free place: one whose time has come, else a new one,
    /// else the one whose time comes next. The place is then free anyway.
    fn next(&mut self) -> Option<(Option<Instant>, T, u32)> {
        let now = Instant::now();
        let due = self
            .waiting
            .front()
            .is_some_and(|(again, ..)| *again <= now);
        if !due && let Some(target) = self.fresh.next() {
            return Some((None, target, 0));
        }
        let (again, target, retries) = self.waiting.pop_front()?;
        Some(((!due).then_some(again), target, retries))
    }
}

/// Run every target of a page, five at a time in the page's order
/// (`BatcherConcurrency`, `common/dynamicconfig/constants.go:3443-3447 @ v1.32.0`).
/// `run` gets a target and the retries it has used. One that has to wait gives its place
/// to the next, and comes back after [`LOOK_AGAIN`], as often as it takes. `None` if the
/// batch ended here first: such a page counts for nothing.
pub(super) async fn apply_page<T, F>(
    pace: &BatchPace,
    targets: Vec<T>,
    run: impl Fn(T, u32) -> F,
) -> Option<PageCounts>
where
    T: Clone,
    F: Future<Output = Option<ItemOutcome>>,
{
    let queue = Mutex::new(Queue {
        fresh: targets.into_iter(),
        waiting: VecDeque::new(),
    });
    let queue = || {
        queue
            .lock()
            .expect("nothing can panic while a target is taken or put back")
    };
    let worker = || async {
        let mut counts = PageCounts::default();
        loop {
            // A place that finds nothing stays free. A target that waits after that is
            // looked after by the place it held.
            let Some((again, target, retries)) = queue().next() else {
                return Some(counts);
            };
            if let Some(again) = again {
                pace.unless_ended(sleep_until(again)).await?;
            }
            match run(target.clone(), retries).await? {
                ItemOutcome::Complete => counts.completed += 1,
                ItemOutcome::Failed => counts.failed += 1,
                ItemOutcome::Waits { retries } => {
                    let again = Instant::now() + LOOK_AGAIN;
                    queue().waiting.push_back((again, target, retries));
                }
            }
        }
    };
    let workers: [Pin<Box<_>>; 5] = std::array::from_fn(|_| Box::pin(worker()));
    let [a, b, c, d, e] = workers;
    let ended: [Option<PageCounts>; 5] = tokio::join!(a, b, c, d, e).into();
    ended
        .into_iter()
        .try_fold(PageCounts::default(), |sum, counts| {
            let counts = counts?;
            Some(PageCounts {
                completed: sum.completed + counts.completed,
                failed: sum.failed + counts.failed,
            })
        })
}
