//! Commit-path helpers of [`TokeiraRuntime`]: shard-ownership gating and
//! lane submission.
//!
//! This `impl` continuation is the chokepoint every state-changing command
//! passes through on its way to a lane. Its job is to enforce, before any
//! command reaches the kernel, that this node may act on the run's shard —
//! and to expose the shard-epoch lookups that token minting and worker replies
//! depend on.
//!
//! The ownership model here is layered and deliberately distinct:
//! - [`submit`](TokeiraRuntime::submit) is the external entry point. It refuses
//!   externally-routed work while draining and refuses any run whose shard is
//!   not `Active`, so a node that is shedding or has lost a shard stops
//!   admitting new commands.
//! - [`submit_for_owned_shard`](TokeiraRuntime::submit_for_owned_shard) is the
//!   internal entry point for task-completion follow-ups. It accepts a shard in
//!   recorded ownership at the facade, then takes the lane's Active-acquisition
//!   permit before applying a transition. It cannot write across recovery.
//!
//! These runtime-local admission checks reject work whose execution home is
//! unavailable and produce `NotShardOwner` for the edge. Authoritative storage
//! writes additionally consume the transaction-local lease fence. Integrating that
//! fence into acquisition repair remains separate from runtime admission.
use super::*;
use crate::successor::SuccessorPlan;
use tokeira_observability::{
    ErrorBiasedSamplingReason, NotShardOwnerOperationLabel, mark_error_biased_sample,
};
use tokeira_types::WorkflowId;

/// A deletion can repeat admission without the caller that holds the runtime.
/// It must still observe the same drain and ownership checks as any submission.
pub(super) fn check_admission(
    shard_owner: &RwLock<ShardOwner>,
    drain: &RuntimeDrain,
    shard_id: ShardId,
    command: &Command,
) -> Result<()> {
    // Drain check precedes the active check on purpose: a draining shard is
    // still Active, so without this an external request would slip through
    // and reopen work the drain is trying to quiesce.
    if drain.is_draining() && is_externally_routed_command(command) {
        let current_epoch = shard_owner
            .read()
            .expect("shard_owner lock poisoned")
            .epoch_of(shard_id)
            .unwrap_or(ShardEpoch::ZERO);
        runtime_metrics::record_not_shard_owner(NotShardOwnerOperationLabel::SubmitDrain);
        mark_error_biased_sample(ErrorBiasedSamplingReason::NotShardOwner);
        return Err(NotShardOwner::local(shard_id, current_epoch).into());
    }
    {
        let owner = shard_owner.read().expect("shard_owner lock poisoned");
        if !owner.is_active(shard_id) {
            let current_epoch = owner.epoch_of(shard_id).unwrap_or(ShardEpoch::ZERO);
            runtime_metrics::record_not_shard_owner(NotShardOwnerOperationLabel::SubmitInactive);
            mark_error_biased_sample(ErrorBiasedSamplingReason::NotShardOwner);
            return Err(NotShardOwner::local(shard_id, current_epoch).into());
        }
    }
    Ok(())
}

impl<R> TokeiraRuntime<R>
where
    R: RunRepository + 'static,
{
    /// Admit an externally-originated command and submit it to its run's lane.
    ///
    /// Applies two ownership gates before touching a lane, in this order:
    /// 1. If the node is draining and the command is externally-routed (a new
    ///    client request, not in-flight machinery), reject it so the shard can
    ///    reach a clean handoff. In-flight commands are *not* rejected here, by
    ///    design — see `is_externally_routed_command`.
    /// 2. If the run's shard is not `Active`, reject regardless of origin.
    ///
    /// Both produce a [`NotShardOwner`] carrying the current local epoch, which
    /// the edge maps to the retryable not-owner status. Routing is by run key,
    /// so the same run always serializes on the same lane.
    pub async fn submit(&self, run_key: RunKey, command: Command) -> Result<CommitResult> {
        self.submit_admitted(run_key, command, false, None, None, None, None)
            .await
    }

    /// Claim room for one command for `run_key` on its lane, or refuse at once
    /// with [`WorkflowBusy`](crate::WorkflowBusy) or
    /// [`LaneOverloaded`](crate::LaneOverloaded).
    ///
    /// This is a pure in-memory check, so a caller that takes it before its
    /// run-state reads pays for none of them when the lane is at its bounds.
    /// Dropping the reservation unspent gives the claim back.
    pub fn reserve_submit(&self, run_key: RunKey) -> Result<SubmitReservation> {
        Ok(self.pick_lane(run_key).reserve(run_key)?)
    }

    /// Submit as [`submit`](Self::submit) does, spending a reservation already
    /// taken for `run_key` instead of taking a new one. `check` goes with the
    /// command into every lane attempt.
    pub(super) async fn submit_reserved(
        &self,
        run_key: RunKey,
        command: Command,
        reservation: SubmitReservation,
        check: Option<crate::lane::WorkflowCheck>,
        outbound: Option<crate::lane::OutboundSubmission>,
    ) -> Result<CommitResult> {
        self.submit_admitted(
            run_key,
            command,
            false,
            Some(reservation),
            check,
            None,
            outbound,
        )
        .await
    }

    /// Submit a workflow start as [`submit`](Self::submit) does. With
    /// `reserve_poller`, the start's lane reserves a poll parked at the start's
    /// queue when it takes the start, and hands it the first workflow task
    /// once the start has committed (`reserved-poll-handoff`).
    ///
    /// `seen` is the run that the caller applied the request's ID and policies
    /// to. The commit is refused with
    /// [`CommitResult::CurrentExecutionConflict`] when another run is current by
    /// then, even a closed one. A caller that looked at no run passes `None`,
    /// and only an open run refuses its start.
    pub(super) async fn submit_start(
        &self,
        run_key: RunKey,
        command: Command,
        seen: Option<CurrentRunSeen>,
        reserve_poller: bool,
        outbound: Option<crate::lane::OutboundSubmission>,
    ) -> Result<CommitResult> {
        self.submit_admitted(
            run_key,
            command,
            reserve_poller,
            None,
            seen.map(crate::lane::WorkflowCheck::Create),
            None,
            outbound,
        )
        .await
    }

    /// Submit an update as [`submit`](Self::submit) does, with the hold on its
    /// registry entry. Whatever ends this call, the entry stays only if the run
    /// has the update.
    pub(super) async fn submit_update(
        &self,
        run_key: RunKey,
        update: tokeira_kernel::UpdateRequest,
        admission: crate::update::Admission,
    ) -> Result<CommitResult> {
        self.submit_admitted(
            run_key,
            Command::Update(update),
            false,
            None,
            Some(crate::lane::WorkflowCheck::Admission(admission)),
            None,
            None,
        )
        .await
    }

    /// Preserve admission/cache lookup and carry owner validation into every lane attempt.
    pub(super) async fn submit_workflow_task_start(
        &self,
        run_key: RunKey,
        command: Command,
        check: Option<super::workflow_task::WorkflowStartCheck>,
    ) -> Result<CommitResult> {
        self.submit_admitted(
            run_key,
            command,
            false,
            None,
            check.map(Box::new).map(crate::lane::WorkflowCheck::Start),
            None,
            None,
        )
        .await
    }

    /// A replacement uses ordinary admission on the incumbent's lane.
    /// The guard covers both the incumbent close and the new execution.
    pub(super) async fn submit_replacement(
        &self,
        run_key: RunKey,
        terminate: Command,
        start: Command,
        reserve_poller: bool,
        outbound: Option<crate::lane::OutboundSubmission>,
    ) -> Result<CommitResult> {
        self.submit_admitted(
            run_key,
            terminate,
            reserve_poller,
            None,
            None,
            Some(start),
            outbound,
        )
        .await
    }

    // All admission variants share the same ownership and post-commit boundary.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn submit_admitted(
        &self,
        run_key: RunKey,
        command: Command,
        reserve_poller: bool,
        reservation: Option<SubmitReservation>,
        check: Option<crate::lane::WorkflowCheck>,
        replacement: Option<Command>,
        outbound: Option<crate::lane::OutboundSubmission>,
    ) -> impl std::future::Future<Output = Result<CommitResult>> + '_ {
        // Keep two-run admission's owned commands and reply images out of each
        // caller's future, including callers that only submit a single run.
        Box::pin(async move {
            self.ready().await?;
            let shard_id = self.command_home(run_key, &command).await?;
            check_admission(&self.shard_owner, &self.runtime_drain, shard_id, &command)?;
            let reservation = match reservation {
                Some(reservation) => reservation,
                None => self.pick_lane(run_key).reserve(run_key)?,
            };
            debug_assert_eq!(reservation.run_key(), run_key);
            let lane_id = lane_index_for_run_key(run_key, self.lanes.len());
            let started = std::time::Instant::now();
            let replacing = replacement.is_some();
            let (result, successor) = match replacement {
                Some(start) => {
                    reservation
                        .submit_replacement(command, start, reserve_poller, outbound)
                        .await?
                }
                None => (
                    reservation
                        .submit_checked(command, reserve_poller, check, outbound)
                        .await?,
                    None,
                ),
            };
            runtime_metrics::record_lane_submit_duration(lane_id, started.elapsed());
            self.handle_post_commit(run_key, &result);
            if replacing && matches!(result, CommitResult::Applied { .. }) {
                match successor {
                    Some(new_state) => {
                        let result = CommitResult::Applied {
                            new_state: *new_state,
                        };
                        if let CommitResult::Applied { new_state } = &result {
                            self.handle_post_commit(new_state.run_key, &result);
                        }
                        Ok(result)
                    }
                    None => Err(super::lifecycle::ReplacementSizeFallback.into()),
                }
            } else {
                Ok(result)
            }
        })
    }

    /// Submit a follow-up command for a shard this node owns, bypassing the
    /// drain and `Active`-state gates that [`submit`](Self::submit) applies.
    ///
    /// This is the path for work generated *by* in-flight execution — activity
    /// resolutions, Nexus resolutions, workflow-task completions. It admits the
    /// command only while ownership is recorded; the lane rechecks Active
    /// acquisition under its serving permit. It cannot write through a sweep.
    /// New external work must go through `submit` instead.
    pub(super) async fn submit_for_owned_shard(
        &self,
        run_key: RunKey,
        command: Command,
    ) -> Result<CommitResult> {
        self.submit_for_owned_shard_with_successor(run_key, command, None, None)
            .await
    }

    /// Submit a workflow-task reply under owned-home admission, with the check its
    /// lane makes and the runtime-only inputs of a close's successor.
    pub(super) async fn submit_for_owned_shard_with_successor(
        &self,
        run_key: RunKey,
        command: Command,
        successor_plan: Option<SuccessorPlan>,
        check: Option<crate::lane::WorkflowCheck>,
    ) -> Result<CommitResult> {
        let shard_id = self.command_home(run_key, &command).await?;
        self.submit_for_owned_home_with_successor(run_key, shard_id, command, successor_plan, check)
            .await
    }

    /// Submit using identity already validated from the run's state. The lane
    /// still validates ownership and the durable fence; avoiding an identity
    /// request prevents a second wait behind an unrelated lane activation.
    pub(super) async fn submit_for_owned_home(
        &self,
        run_key: RunKey,
        shard_id: ShardId,
        command: Command,
    ) -> Result<CommitResult> {
        self.submit_for_owned_home_with_successor(run_key, shard_id, command, None, None)
            .await
    }

    async fn submit_for_owned_home_with_successor(
        &self,
        run_key: RunKey,
        shard_id: ShardId,
        command: Command,
        successor_plan: Option<SuccessorPlan>,
        check: Option<crate::lane::WorkflowCheck>,
    ) -> Result<CommitResult> {
        self.ensure_home_recorded(shard_id)?;
        let lane = self.pick_lane(run_key);
        let lane_id = lane_index_for_run_key(run_key, self.lanes.len());
        let started = std::time::Instant::now();
        let result = lane
            .submit_with_workflow_check(run_key, command, successor_plan, check)
            .await?;
        runtime_metrics::record_lane_submit_duration(lane_id, started.elapsed());
        self.handle_post_commit(run_key, &result);
        Ok(result)
    }

    /// Submit a worker's activity response under owned-home admission. The
    /// lane applies it only while the token's attempt is the activity's
    /// current, started attempt in the state the response changes.
    pub(super) async fn submit_activity_response(
        &self,
        token: &tokeira_types::ActivityTaskToken,
        shard_id: ShardId,
        request: tokeira_kernel::ActivityResolvedRequest,
    ) -> Result<CommitResult> {
        self.ensure_home_recorded(shard_id)?;
        let run_key = token.run_key;
        let lane = self.pick_lane(run_key);
        let lane_id = lane_index_for_run_key(run_key, self.lanes.len());
        let started = std::time::Instant::now();
        let result = lane
            .submit_activity_response(
                run_key,
                request,
                super::activity::ActivityResponseCheck::new(token),
            )
            .await?;
        runtime_metrics::record_lane_submit_duration(lane_id, started.elapsed());
        self.handle_post_commit(run_key, &result);
        Ok(result)
    }

    /// Refuse a submission for a home this node has no recorded ownership of.
    fn ensure_home_recorded(&self, shard_id: ShardId) -> Result<()> {
        let owner = self.shard_owner.read().expect("shard_owner lock poisoned");
        if owner.epoch_of(shard_id).is_none() {
            runtime_metrics::record_not_shard_owner(
                NotShardOwnerOperationLabel::SubmitForOwnedShard,
            );
            mark_error_biased_sample(ErrorBiasedSamplingReason::NotShardOwner);
            return Err(NotShardOwner::local(shard_id, ShardEpoch::ZERO).into());
        }
        Ok(())
    }

    /// Reconcile runtime-local tracking state after a successful commit.
    ///
    /// Two cleanups, both keyed on the committed `new_state`:
    /// - If the run no longer has a *started* WFT pending, drop its WFT-timeout
    ///   entry so the scanner stops watching a deadline that no longer applies.
    /// - If the run just closed, drop its WFT-timeout entry.
    ///
    /// This runs in the submitting call, which can end before the commit does, so
    /// nothing that another caller waits for belongs here. The lane settles the queries
    /// that waited for the run's task
    /// ([`settle_queries`](crate::lane::DispatchPublisher::settle_queries)).
    ///
    /// Only `Applied` results carry a new state; `Duplicate`/`Conflict` leave
    /// tracking untouched because no transition landed.
    pub(super) fn handle_post_commit(&self, run_key: RunKey, result: &CommitResult) {
        if let CommitResult::Applied { new_state } = result {
            let pending = new_state.pending_workflow_task.as_ref();
            let started = pending.and_then(|pending| pending.started_at).is_some();
            // A sticky-dispatched UNSTARTED task is still being watched — for
            // its schedule-to-start deadline (sticky raise S2/S3; the lane's
            // post-commit hook owns that entry). Only an unstarted task with
            // no such deadline has nothing to time out.
            let s2s_armed = pending
                .map(|pending| {
                    pending.started_at.is_none() && pending.schedule_to_start_deadline.is_some()
                })
                .unwrap_or(false);
            if !started && !s2s_armed {
                self.wft_timeout_tracking.remove(run_key);
            }
            if new_state.closed_at.is_some() {
                self.wft_timeout_tracking.remove(run_key);
            }
        }
    }

    /// The epoch of the loaded state's execution home, requiring it to be
    /// `Active`.
    ///
    /// Used when minting task tokens for *newly started* work: a token must
    /// carry an epoch only while the shard is fully active, so it cannot be
    /// handed out mid-sweep or mid-drain. Errors with [`NotShardOwner`] when the
    /// shard is not actively owned. Contrast
    /// [`shard_epoch_for_completion`](Self::shard_epoch_for_completion), which
    /// is laxer because it serves replies to *already-issued* tokens.
    pub(super) async fn current_shard_epoch(&self, state: &WorkflowState) -> Result<ShardEpoch> {
        let shard_id = self.execution_home(state);
        let owner = self.shard_owner.read().expect("shard_owner lock poisoned");
        owner.owns(shard_id).ok_or_else(|| {
            runtime_metrics::record_not_shard_owner(NotShardOwnerOperationLabel::CurrentShardEpoch);
            mark_error_biased_sample(ErrorBiasedSamplingReason::NotShardOwner);
            NotShardOwner::local(
                shard_id,
                owner.epoch_of(shard_id).unwrap_or(ShardEpoch::ZERO),
            )
            .into()
        })
    }

    /// The epoch of the loaded state's execution home, which this node must hold
    /// and may still be recovering.
    ///
    /// Used before a reply to work that was already started, which needs only the
    /// answer ([`Self::ensure_home_answers`] also reads the reply's token); the
    /// lane and the direct commits require `Active` themselves. Errors with
    /// [`NotShardOwner`] when the home is another node's, and also when this
    /// node's lease was withdrawn or has run out by its own clock: the entry
    /// can outlive the lease until its cleanup, and by then another node may
    /// answer for the home.
    pub(super) async fn shard_epoch_for_completion(
        &self,
        state: &WorkflowState,
    ) -> Result<ShardEpoch> {
        self.epoch_for_completion_home(self.execution_home(state))
    }

    /// The epoch of an already-resolved home, without loading the run again.
    pub(super) fn epoch_for_completion_home(&self, shard_id: ShardId) -> Result<ShardEpoch> {
        let owner = self.shard_owner.read().expect("shard_owner lock poisoned");
        let acquisition = owner.acquisition(shard_id);
        match acquisition {
            Some(acquisition) if acquisition.valid() => Ok(acquisition.epoch),
            lost => {
                runtime_metrics::record_not_shard_owner(
                    NotShardOwnerOperationLabel::ShardEpochForCompletion,
                );
                mark_error_biased_sample(ErrorBiasedSamplingReason::NotShardOwner);
                let epoch = lost.map_or(ShardEpoch::ZERO, |acquisition| acquisition.epoch);
                Err(NotShardOwner::local(shard_id, epoch).into())
            }
        }
    }

    /// Refuse a reply as [`NotShardOwner`] unless this node answers for its home:
    /// it holds the home, and the epoch in the reply's token isn't newer than
    /// the one it holds.
    ///
    /// A home's epoch only grows, so a newer one was given out by a later owner,
    /// and this node has lost the home without noticing. A fenced write would
    /// find that out, but some refusals write nothing. An older epoch says
    /// nothing about the reply, because the home may have moved here since the
    /// task started.
    ///
    /// v1.32.0 compares the token's shard clock for this, and unloads its shard
    /// (service/history/api/consistency_checker.go:201-226 @ v1.32.0). A token
    /// comes from a client, so this node only refuses the reply; its lease
    /// renewal ends the hold. A node that assigns itself its homes is the only
    /// owner. It doesn't fence its writes with its leases, so a newer epoch
    /// can't point to a later owner, and it compares none.
    pub(super) fn ensure_home_answers(
        &self,
        shard_id: ShardId,
        token_epoch: ShardEpoch,
    ) -> Result<()> {
        let held = self.epoch_for_completion_home(shard_id)?;
        if self.config.controller_managed_placement && token_epoch.0 > held.0 {
            runtime_metrics::record_not_shard_owner(
                NotShardOwnerOperationLabel::ShardEpochForCompletion,
            );
            mark_error_biased_sample(ErrorBiasedSamplingReason::NotShardOwner);
            return Err(NotShardOwner::local(shard_id, held).into());
        }
        Ok(())
    }

    /// Stable execution identity, never the run hash used for local lane choice.
    pub(super) fn execution_home(&self, state: &WorkflowState) -> ShardId {
        self.home_for_identity(state.namespace_id, &state.workflow_id)
    }

    /// Whether this node serves `home` now.
    pub(crate) fn owns_home(&self, home: ShardId) -> bool {
        let owner = self.shard_owner.read().expect("shard_owner lock poisoned");
        owner.is_active(home)
    }

    /// Serve `home` from now on, as after a move from another node.
    #[cfg(all(test, feature = "test-support"))]
    pub(crate) fn take_home(&self, home: ShardId) {
        let mut owner = self.shard_owner.write().expect("shard_owner lock poisoned");
        let _ = owner.record_acquired(home, ShardEpoch::ZERO);
        owner.mark_active(home);
    }

    /// [`Self::execution_home`] of a run that isn't loaded, whichever node has
    /// it.
    pub(crate) fn home_for_identity(
        &self,
        namespace_id: NamespaceId,
        workflow_id: &WorkflowId,
    ) -> ShardId {
        tokeira_types::execution_home_bundle(
            namespace_id.0.as_bytes(),
            workflow_id.0.as_bytes(),
            self.shard_owner
                .read()
                .expect("shard_owner lock poisoned")
                .shard_count(),
        )
    }

    async fn command_home(&self, run_key: RunKey, command: &Command) -> Result<ShardId> {
        // New executions have no stored identity. Every other command takes it
        // from the lane's cache or, on a cold one, as `shard_id_for` says.
        match command {
            Command::Start(start) => {
                Ok(self.home_for_identity(start.namespace_id, &start.workflow_id))
            }
            Command::StartAndUpdate(request) => {
                Ok(self.home_for_identity(request.start.namespace_id, &request.start.workflow_id))
            }
            Command::SignalWithStart(request) => {
                Ok(self.home_for_identity(request.namespace_id, &request.workflow_id))
            }
            _ => self.shard_id_for(run_key).await,
        }
    }

    /// The run's home, from the lane's cache or by the cold load that the command
    /// after it shares. In a fleet, a run that another node holds is refused
    /// before that load.
    pub(super) async fn shard_id_for(&self, run_key: RunKey) -> Result<ShardId> {
        self.refuse_run_elsewhere(run_key).await?;
        let (namespace, workflow) = self
            .pick_lane(run_key)
            .execution_identity(run_key, self.repo.as_ref())
            .await?;
        Ok(self.home_for_identity(namespace, &workflow))
    }

    /// Refuse a run whose home this node doesn't hold, before anything loads
    /// the run.
    ///
    /// While shards move between releases, a newer one may have written the run
    /// in a form that this node can't decode. Its owner can, so the caller must
    /// hear that the shard is elsewhere, not that the run is broken. The cost is
    /// one primary-key read when the lane doesn't have the run cached, and
    /// nothing in a process that holds every home.
    ///
    /// A pass proves nothing, since the shard can move straight after it: the
    /// lane's admission and the storage fence stay the authority for a write.
    pub(super) async fn refuse_run_elsewhere(&self, run_key: RunKey) -> Result<()> {
        if !self
            .shard_owner
            .read()
            .expect("shard_owner lock poisoned")
            .shares_homes()
        {
            return Ok(());
        }
        let identity = match self.pick_lane(run_key).cached_identity(run_key) {
            Some(identity) => Some(identity),
            None => {
                tokeira_storage::read_probe::scope(
                    "execution-owner/admission-cache",
                    self.repo.load_run_identity(run_key),
                )
                .await?
            }
        };
        // An unknown run has no home. The caller's own load reports it missing.
        let Some((namespace, workflow)) = identity else {
            return Ok(());
        };
        self.epoch_for_completion_home(self.home_for_identity(namespace, &workflow))
            .map(drop)
    }
}
