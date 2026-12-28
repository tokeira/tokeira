//! Membership and shard-handoff methods of [`TokeiraRuntime`].
//!
//! This `impl` continuation wires the runtime into placement: acquiring and
//! relinquishing shard leases, spawning the lease renewer that detects fencing,
//! and starting the membership client that streams to the placement controller.
//! It is the bridge between durable lease ownership (the authority) and the
//! node-local [`ShardOwner`] view that admission and token minting consult.
//!
//! The ordering in [`acquire_shard`](TokeiraRuntime::acquire_shard) is the
//! correctness-critical part and is enforced deliberately: a freshly acquired
//! shard is recorded in `Sweeping`, its volatile delivery state is rebuilt by
//! `sweep_shard_inner`, and only *then* is it marked `Active`. This guarantees no
//! command is admitted against a shard whose in-memory dispatch/timeout state
//! has not yet been reconstructed from durable history.
//!
//! The controller's offers go through a take
//! ([`MembershipShardLifecycle::take_shard`]), which wraps the same steps so
//! that every way out but activation gives the lease back at once. Otherwise a
//! shard whose recovery failed would answer nowhere until its lease lapsed.
//!
//! A process without a controller takes its shards itself
//! ([`TokeiraRuntime::take_self_assigned_shard`]), with the same limits for its
//! lease calls.
use anyhow::Context as _;
use tokeira_storage::BundleLease;
use tokeira_types::data_version::own_data_version;

use super::*;

/// How often a take or a relinquishment asks for the release of a lease before
/// it counts as failed.
///
/// A renewal that is on its way when the release is sent writes the same row,
/// and the database lets only one of the two commit. Losing that race once
/// would leave the shard silent for a whole lease, so the release is asked for
/// again at once. The renewer has been told to end by then, or renews once a
/// second, so a second try meets no renewal; the third covers a connection
/// that was lost in between. Asking again is safe, because a release names its
/// epoch and raises it: a repeat of one that did commit finds nothing to
/// release.
const RELEASE_ATTEMPTS: u32 = 3;

/// How long the first of these waits for its answer. Each further one waits
/// twice as long as the one before.
///
/// Begins short, because the shard is silent meanwhile and asking again costs
/// nothing, and grows for a store that is slow rather than gone.
const RELEASE_ANSWER: std::time::Duration = std::time::Duration::from_secs(1);

/// How long a take waits for each of its two answers from the store: that the
/// migrations are recorded, and that the lease is this node's.
///
/// A connection can fall silent without an error, and the statement then has no
/// end of its own. As long as the take lasts, an offer of its shard adds
/// nothing, so a take that waited for ever would keep the shard from this node
/// for ever. Shorter than the five seconds after which the controller gives up
/// an offer without an answer (`OFFER_LIMIT` in `tokeira-controller`), so that
/// its next one begins a new take instead of being lost on this one. Only if
/// both of a take's answers are slow is one offer lost, and the next one counts.
const TAKE_ANSWER: std::time::Duration = std::time::Duration::from_secs(4);

/// What `call` answers, or an error once the store has been silent for `limit`.
///
/// The call is dropped then. Whether it has taken effect, or still will, is
/// unknown, as for a call whose answer was lost with its connection, and the
/// caller has to be safe either way.
async fn answered_within<T>(
    limit: std::time::Duration,
    call: impl Future<Output = Result<T>>,
) -> Result<T> {
    tokio::time::timeout(limit, call)
        .await
        .unwrap_or_else(|_| Err(anyhow!("the store didn't answer within {limit:?}")))
}

/// How often a process that runs alone makes a lease call before it counts as
/// failed.
const LEASE_ATTEMPTS: u32 = 3;

/// What a lease call of a process that runs alone answers. One that fails is
/// made again at once, all within one [`TAKE_ANSWER`].
///
/// After a change of the schema DSQL refuses the next statement of every other
/// open connection once. Such a process takes its shards right after its own
/// changes, on many connections, and without the repeat each shard that met
/// one would be silent for the five seconds until its next take.
///
/// Repeating is safe whatever has failed. A release names its epoch and raises
/// it, so the repeat of one that did commit finds nothing to release. A take
/// that did commit finds the lease with its own owner, and answers its epoch.
async fn lease_answer<T, F>(mut call: impl FnMut() -> F) -> Result<T>
where
    F: Future<Output = Result<T>>,
{
    answered_within(TAKE_ANSWER, async {
        for attempt in 1..LEASE_ATTEMPTS {
            match call().await {
                Ok(answer) => return Ok(answer),
                Err(error) => {
                    tracing::debug!(attempt, error = %format!("{error:#}"), "a lease call failed; trying again");
                }
            }
        }
        call().await
    })
    .await
}

impl<R> TokeiraRuntime<R>
where
    R: RunRepository + 'static,
{
    /// Bring a shard whose lease this node took itself into service: record it
    /// `Sweeping`, rebuild its volatile state with the recovery sweep, and only
    /// then mark it `Active`.
    ///
    /// For deployments without a placement controller, which take every
    /// shard's lease at boot. With no other node to fence, no lease renewer
    /// runs. The sweep still must: the previous process's offered workflow
    /// tasks and timeout tracking ended with it, and Temporal likewise rebuilds
    /// a shard's pending work from its persisted task queues whenever the shard
    /// loads (`newQueueBase`, `service/history/queues/queue_base.go:105-133 @
    /// v1.32.0`; runtime-sweeper-recovery Requirement 11.6).
    ///
    /// If the sweep fails, or the shard's earlier writers haven't ended after 30
    /// seconds, the shard is dropped locally, so it admits nothing, and the error
    /// is returned. Releasing the durable lease is the caller's job, because the
    /// caller holds the lease's owner and epoch.
    pub async fn recover_self_assigned_shard(
        &self,
        shard_id: ShardId,
        epoch: ShardEpoch,
    ) -> Result<SweepResult> {
        let mut recovery = self.begin_acquisition(shard_id, epoch);
        let tracking = self
            .wft_timeout_tracking
            .for_acquisition(recovery.acquisition.clone());
        let workflow_tracking = self
            .workflow_timeout_tracking
            .for_acquisition(recovery.acquisition.clone());
        let activity_tracking = self
            .activity_tracking
            .for_acquisition(recovery.acquisition.clone());
        let nexus_tracking = self
            .nexus_timeout_tracking
            .for_acquisition(recovery.acquisition.clone());
        let callback_tracking = self
            .completion_callback_tracking
            .for_acquisition(recovery.acquisition.clone());
        let fence = self
            .shard_owner
            .read()
            .expect("shard owner lock poisoned")
            .fence_at(shard_id, epoch);
        let repair = crate::recovery::RepairAcquisition {
            owner: self.shard_owner.clone(),
            acquisition: recovery.acquisition.clone(),
            max_retries: self.config.max_occ_retries,
            fence: fence.clone(),
        };
        let shutdown = self.runtime_shutdown.cancellation_token();
        // A writer admitted under an earlier acquisition can wait for its commit
        // for ever. The limit is that of a node with a controller. After it the
        // caller can take another shard in this one's place, and this one again
        // later. No fence stops such a writer in a process that runs alone, but
        // its permit outlasts the acquisition: the next take waits for it as
        // well, so the shard never serves beside it.
        let _exclusive = tokio::select! {
            biased;
            _ = shutdown.cancelled() => return Err(anyhow!("runtime stopped while draining recovery writers")),
            result = crate::recovery::recovery_answer(crate::serving_gate::quiesce(
                &self.shard_owner, &recovery.acquisition,
            )) => result.context("waiting for earlier shard writers")?,
        };
        let shutdown = self.runtime_shutdown.cancellation_token();
        let result = tokio::select! {
            biased;
            _ = shutdown.cancelled() => return Err(anyhow!("runtime stopped during shard recovery")),
            _ = recovery.acquisition.cancel.cancelled() => return Err(anyhow!("shard recovery acquisition cancelled")),
            result = async {
                let swept = crate::recovery::sweep_shard_inner(shard_id, self.repo.as_ref(), &self.broker,
                    &workflow_tracking, &tracking,
                    &activity_tracking,
                    &nexus_tracking,
                    &callback_tracking, &repair, self.clock.as_ref()).await?;
                // Before activation, finish the
                // materializations recorded on the shard and hand its records
                // to the purger, checking the acquisition as the repair does.
                crate::purge::recover_bulk_writes(shard_id, self.repo.as_ref(), &self.purger,
                    Some(&repair), &fence).await?;
                anyhow::Ok(swept)
            } => result?,
        };
        let result = Self::settle_self_assigned_recovery(&mut recovery, Ok(result))?;
        self.workflow_delivery
            .start_sticky_sweep(recovery.acquisition.clone());
        self.disposal_wake.notify_one();
        Ok(result)
    }

    /// The lease of every shard that has one, for the takes of a process that
    /// runs alone ([`Self::take_self_assigned_shard`]).
    pub async fn read_leases(&self) -> Result<Vec<BundleLease>>
    where
        R: LeaseRepository,
    {
        answered_within(TAKE_ANSWER, self.repo.list_bundle_leases()).await
    }

    /// Take a shard for a process that runs alone, and bring it into service.
    ///
    /// `lease` is a lease that this frees before the take, as the process last
    /// read it. With `None` the take fails for as long as somebody else's lease
    /// lasts. The cluster's claim doesn't prove that a lease's owner has stopped:
    /// a node of a fleet can hold the lease beside it. The caller passes only a
    /// lease that nobody uses any more, such as one that its own failed take has
    /// left. The release names the owner and the epoch that were read, so it
    /// never undoes a take that has happened since. The take then fails, and
    /// the caller has to read the lease again before the next one. A renewal
    /// keeps the epoch, so the release can't notice that the owner still lives.
    ///
    /// Each lease call has the limit of a take in a fleet, and one that fails is
    /// repeated at once within it. After a failure of the take the shard admits
    /// nothing. The lease can still name this process then, at an epoch that the
    /// error doesn't tell: the release after a failed recovery can fail too, and
    /// a take without an answer may still commit.
    pub async fn take_self_assigned_shard(
        &self,
        shard_id: ShardId,
        lease: Option<&BundleLease>,
    ) -> Result<SweepResult>
    where
        R: LeaseRepository,
    {
        // The store would refuse the take and name only the lease's owner.
        if let Some(lease) = lease
            && lease.data_version > own_data_version()
        {
            return Err(anyhow!(
                "its lease has data version {}, which only a newer release can take",
                lease.data_version.0
            ));
        }
        if let Some(lease) = lease.filter(|lease| !lease.is_free())
            && let Some(owner) = &lease.owner_node_id
        {
            let free = || {
                self.repo
                    .relinquish_bundle(shard_id, owner.clone(), lease.epoch)
            };
            // A lease that has changed since the read is refused by the take.
            lease_answer(free)
                .await
                .context("failed to free the lease of its last owner")?;
        }
        let taken = lease_answer(|| self.request_lease(shard_id))
            .await
            .context("failed to take its lease")?;
        let epoch = match taken {
            LeaseOutcome::Acquired { epoch } | LeaseOutcome::Renewed { epoch } => epoch,
            LeaseOutcome::Rejected {
                current_owner,
                current_epoch,
            } => {
                return Err(anyhow!(
                    "its lease is held by {current_owner} at epoch {}",
                    current_epoch.0
                ));
            }
        };
        let recovered = self.recover_self_assigned_shard(shard_id, epoch).await;
        if recovered.is_err()
            && let Err(error) = self.release_lease(shard_id, epoch).await
        {
            tracing::debug!(shard = shard_id.0, %error, "the lease of a shard that wasn't recovered could not be released; its next take frees it");
        }
        recovered.context("failed to recover it")
    }

    /// Stop serving, and give back every lease that would keep the next process
    /// from a shard. For a process that runs alone and is ending: its takes and
    /// its work in the shards must be over, because this cuts off what is left
    /// of them, in the middle of a commit if need be.
    ///
    /// See [`Self::release_self_assigned_leases`] for what an error means.
    pub async fn release_self_assigned_shards(&self) -> Result<()>
    where
        R: LeaseRepository,
    {
        for shard_id in self.active_shards() {
            self.relinquish_shard(shard_id).await;
        }
        let leases = self.unexpired_self_assigned_leases().await?;
        self.release_self_assigned_leases(leases).await
    }

    /// The leases that keep the next process from a shard, for a process that
    /// runs alone and is ending. One read tells.
    ///
    /// The store says what this process holds. The process knows only the
    /// shards it serves, and a take without an answer can have left it another
    /// lease. A take that is still under way can add one afterwards.
    ///
    /// The process never renews a lease, so 30 seconds after its last take it
    /// has only expired ones, which the next process takes at once unless its
    /// clock is behind. They aren't among these.
    pub async fn unexpired_self_assigned_leases(&self) -> Result<Vec<(ShardId, ShardEpoch)>>
    where
        R: LeaseRepository,
    {
        let leases = lease_answer(|| self.repo.list_bundle_leases())
            .await
            .context("failed to read which shards this process holds")?;
        let now = self.clock.now();
        // Those of a store in memory may have to be released to end at all.
        let expire = self.repo.bundle_lease_duration().is_some();
        let own = leases.into_iter().filter(|lease| {
            lease.owner_node_id.as_ref() == Some(&self.owner_identity)
                && !lease.is_free()
                && !(expire && lease.lease_until <= now)
        });
        Ok(own.map(|lease| (lease.bundle_id, lease.epoch)).collect())
    }

    /// Give back `leases`, which [`Self::unexpired_self_assigned_leases`] found.
    ///
    /// Every one of them is tried. An error names the first that stays held.
    /// The next process takes that shard only once the lease has expired, up to
    /// about 35 seconds later: its 30 seconds, and 5 until the next try. A lease
    /// that somebody else has taken since is left alone.
    ///
    /// This process may still work in the shards as long as its claim on the
    /// store keeps the next one away. Its writes don't read the lease.
    pub async fn release_self_assigned_leases(
        &self,
        leases: Vec<(ShardId, ShardEpoch)>,
    ) -> Result<()>
    where
        R: LeaseRepository,
    {
        // A failure is a result here, because an error would keep the leases
        // after it from being tried.
        let released = crate::bounded::run_bounded(
            leases,
            crate::SHARDS_RECOVERED_AT_ONCE,
            |(shard_id, epoch)| async move {
                let released = self.release_lease(shard_id, epoch).await;
                Ok::<_, std::convert::Infallible>(released.with_context(|| {
                    format!("failed to release the lease of shard {}", shard_id.0)
                }))
            },
        )
        .await;
        for Ok(released) in released {
            released?;
        }
        Ok(())
    }

    /// Reconstruct a populated self-assigned repository without allowing its
    /// synchronous constructor to activate before the two repair walks finish.
    pub(super) fn start_seeded_recovery(
        &self,
        completed: tokio::sync::watch::Sender<Option<Result<(), String>>>,
    ) {
        let mut recovery = self.begin_acquisition(ShardId(0), ShardEpoch::ZERO);
        let fence = self
            .shard_owner
            .read()
            .expect("shard owner lock poisoned")
            .fence_at(ShardId(0), ShardEpoch::ZERO);
        let repair = crate::recovery::RepairAcquisition {
            owner: self.shard_owner.clone(),
            acquisition: recovery.acquisition.clone(),
            max_retries: self.config.max_occ_retries,
            fence: fence.clone(),
        };
        let repo = self.repo.clone();
        let broker = self.broker.clone();
        let workflow = self
            .workflow_timeout_tracking
            .for_acquisition(recovery.acquisition.clone());
        let wft = self
            .wft_timeout_tracking
            .for_acquisition(recovery.acquisition.clone());
        let activity = self
            .activity_tracking
            .for_acquisition(recovery.acquisition.clone());
        let nexus = self
            .nexus_timeout_tracking
            .for_acquisition(recovery.acquisition.clone());
        let callbacks = self
            .completion_callback_tracking
            .for_acquisition(recovery.acquisition.clone());
        let purger = self.purger.clone();
        let shutdown = self.runtime_shutdown.cancellation_token();
        let wake = self.disposal_wake.clone();
        let cancel = recovery.acquisition.cancel.clone();
        let clock = self.clock.clone();
        let delivery = self.workflow_delivery.clone();
        let _startup = self.runtime_shutdown.spawn(async move {
            let result = tokio::select! {
                biased;
                _ = shutdown.cancelled() => Err(anyhow!("runtime stopped during seeded recovery")),
                _ = cancel.cancelled() => Err(anyhow!("seeded recovery superseded")),
                result = async {
                    let _exclusive = crate::serving_gate::quiesce(&repair.owner, &repair.acquisition).await?;
                    crate::recovery::sweep_shard_inner(ShardId(0), repo.as_ref(), &broker,
                        &workflow, &wft, &activity, &nexus, &callbacks, &repair, clock.as_ref()).await?;
                    crate::purge::recover_bulk_writes(ShardId(0), repo.as_ref(), &purger, Some(&repair), &fence).await?;
                    recovery.activate()?;
                    delivery.start_sticky_sweep(recovery.acquisition.clone());
                    recovery.disarm();
                    wake.notify_one();
                    anyhow::Ok(())
                } => result,
            };
            if let Err(error) = &result {
                tracing::error!(?error, "seeded workflow recovery failed; home remains non-serving");
            }
            let _ = completed.send(Some(result.map_err(|error| format!("{error:#}"))));
        });
    }

    fn settle_self_assigned_recovery(
        recovery: &mut AcquisitionCleanup,
        swept: Result<SweepResult>,
    ) -> Result<SweepResult> {
        let result = swept?;
        recovery.activate()?;
        recovery.disarm();
        Ok(result)
    }

    fn begin_acquisition(&self, shard_id: ShardId, epoch: ShardEpoch) -> AcquisitionCleanup {
        let acquisition = {
            let mut owner = self.shard_owner.write().expect("shard owner lock poisoned");
            owner.record_acquired(shard_id, epoch);
            // Cancellation and clearing share the owner lock with scoped installs.
            // A superseded sweep cannot repopulate these entries after this clear,
            // and runs no longer eligible for recovery cannot leak old generations.
            self.workflow_timeout_tracking
                .remove_all_for_shard(shard_id);
            self.wft_timeout_tracking.remove_all_for_shard(shard_id);
            self.activity_tracking.remove_all_for_shard(shard_id);
            self.nexus_timeout_tracking.remove_all_for_shard(shard_id);
            self.completion_callback_tracking
                .remove_all_for_shard(shard_id);
            // A lease lost and won back before its cleanup ran is cleaned up
            // only here: that cleanup leaves the new acquisition alone.
            self.update_registry.clear_shard(shard_id);
            self.close_attempt_tracking.clear_shard(shard_id);
            owner
                .acquisition(shard_id)
                .expect("just recorded acquisition")
        };
        AcquisitionCleanup {
            acquisition,
            owner: self.shard_owner.clone(),
            workflow: self.workflow_timeout_tracking.clone(),
            wft: self.wft_timeout_tracking.clone(),
            activity: self.activity_tracking.clone(),
            nexus: self.nexus_timeout_tracking.clone(),
            callbacks: self.completion_callback_tracking.clone(),
            updates: self.update_registry.clone(),
            close_attempts: self.close_attempt_tracking.clone(),
            armed: true,
        }
    }

    /// Acquire a durable lease on `shard_id`, reconstruct its volatile state,
    /// and bring it into service.
    ///
    /// The sequence is ordered for correctness:
    /// 1. Take the durable lease (`try_acquire_bundle`); a `Rejected` outcome
    ///    means another node owns it, surfaced as an error.
    /// 2. Record the shard locally in `Sweeping` and spawn the lease renewer,
    ///    which signals `lost_rx` if the lease is ever fenced.
    /// 3. Run `sweep_shard_inner` to rebuild in-memory dispatch and timeout state
    ///    from durable history.
    /// 4. Only then `mark_active`, so admission begins against fully
    ///    reconstructed state.
    ///
    /// On lease loss the spawned watcher transitions the shard to `Draining`
    /// and purges all per-shard tracking, so a fenced node stops scanning
    /// timeouts for runs it no longer owns.
    pub async fn acquire_shard(&self, shard_id: ShardId) -> Result<ShardEpoch>
    where
        R: LeaseRepository,
    {
        let lease_request_started = tokio::time::Instant::now();
        let (epoch, renewed) = match self.request_lease(shard_id).await? {
            LeaseOutcome::Acquired { epoch } => (epoch, false),
            LeaseOutcome::Rejected { .. } => {
                return Err(lease_rejected_error(shard_id));
            }
            LeaseOutcome::Renewed { epoch } => (epoch, true),
        };

        // Placement is level-triggered, so reconnects and periodic controller
        // loops can repeat a directive already enacted by this runtime. Renew
        // against durable truth first, then leave the existing recovery state
        // and renewer alone when this exact epoch is already Active.
        if renewed
            && self
                .shard_owner
                .read()
                .expect("shard_owner lock poisoned")
                .owns(shard_id)
                == Some(epoch)
        {
            return Ok(epoch);
        }

        self.recover_leased_shard(shard_id, epoch, lease_request_started)
            .await?;
        Ok(epoch)
    }

    /// Ask the store for the shard's lease.
    ///
    /// The future should be awaited to its end: a statement that is dropped on
    /// its way may still commit, and the row then names this node at an epoch
    /// that the node doesn't know and so can't release. Nobody serves the shard
    /// until that lease lapses, so give the statement up only when waiting on
    /// would be worse.
    async fn request_lease(&self, shard_id: ShardId) -> Result<LeaseOutcome>
    where
        R: LeaseRepository,
    {
        self.repo
            .try_acquire_bundle(
                shard_id,
                self.owner_identity.clone(),
                self.node_endpoint.clone(),
            )
            .await
    }

    /// Release the lease that this node got at `epoch`, and no other: the shard
    /// may have been lost and taken by another node since.
    ///
    /// Succeeds as soon as the row no longer names this node at that epoch,
    /// whether this call released it or it had been taken over before. A
    /// release without an answer counts as failed. It may still commit: then
    /// the next one finds nothing to release, and a shard that goes on serving
    /// because all have failed is lost with its next renewal.
    async fn release_lease(&self, shard_id: ShardId, epoch: ShardEpoch) -> Result<()>
    where
        R: LeaseRepository,
    {
        let mut attempt = 1;
        let mut limit = RELEASE_ANSWER;
        loop {
            let release = self
                .repo
                .relinquish_bundle(shard_id, self.owner_identity.clone(), epoch);
            match answered_within(limit, release).await {
                Ok(_) => return Ok(()),
                Err(error) if attempt < RELEASE_ATTEMPTS => {
                    tracing::debug!(shard = shard_id.0, attempt, %error, "releasing a shard lease failed; trying again");
                    attempt += 1;
                    limit *= 2;
                }
                Err(error) => return Err(error),
            }
        }
    }

    /// Take a shard that the controller offered, and say how that ended. See
    /// [`MembershipShardLifecycle::take_shard`] for the contract.
    async fn take(&self, shard_id: ShardId, end: CancellationToken) -> TakeEnd
    where
        R: LeaseRepository,
    {
        // Placement is level-triggered, so the controller offers a shard again
        // that this node already serves. Taking the lease again would answer
        // with the same epoch and start the recovery over, during which the
        // shard is silent. The renewer checks the lease every second, so a
        // shard that is active here needs no statement.
        if self
            .shard_owner
            .read()
            .expect("shard_owner lock poisoned")
            .is_active(shard_id)
        {
            return TakeEnd::Serves;
        }
        if end.is_cancelled() {
            return TakeEnd::Refused;
        }
        // Unless a node has recorded this release's migrations already, as one
        // does before the first shard of an older node moves, this take records
        // them. It fails while a process of an earlier release that runs alone
        // may still write. Takes that come meanwhile wait for the one that
        // records. Raced against `end`, unlike the lease statement below:
        // nothing here names this node as an owner, so a take that is dropped
        // leaves nothing to undo in the lease or the record of migrations. The
        // recording is one transaction, and if it commits although nobody waits
        // for it, the next take finds it done. If it is dropped open, the
        // store's permit settles its connection before anybody else gets it. For
        // the same reasons it has a limit: a recording that never answers would
        // hold up every take of this node.
        let prepared = tokio::select! {
            biased;
            _ = end.cancelled() => return TakeEnd::Refused,
            prepared = answered_within(TAKE_ANSWER, self.repo.prepare_to_take()) => prepared,
        };
        if let Err(error) = prepared {
            return TakeEnd::Failed(error);
        }
        // From here, not from before the preparation, which may take long: the
        // local lease deadline runs from this moment.
        let lease_request_started = tokio::time::Instant::now();
        // Not raced against `end`: only the answer says whether this node
        // holds the shard. If the answer itself is lost, or doesn't come within
        // the limit, the node may hold a lease that it doesn't know. The row
        // then lapses by itself, or the node's next take of the shard refreshes
        // it.
        let epoch = match answered_within(TAKE_ANSWER, self.request_lease(shard_id)).await {
            Ok(LeaseOutcome::Acquired { epoch } | LeaseOutcome::Renewed { epoch }) => epoch,
            Ok(LeaseOutcome::Rejected { .. }) => return TakeEnd::Refused,
            Err(error) => return TakeEnd::Failed(error),
        };
        let shutdown = self.runtime_shutdown.cancellation_token();
        let recovered = tokio::select! {
            biased;
            _ = end.cancelled() => None,
            _ = shutdown.cancelled() => None,
            recovered = self.recover_leased_shard(shard_id, epoch, lease_request_started) => Some(recovered),
        };
        let ended = match recovered {
            Some(Ok(())) => return TakeEnd::Serves,
            Some(Err(error)) => TakeEnd::Failed(error),
            None => TakeEnd::Refused,
        };
        // The recovery's guard is gone by now, dropped with its future, so the
        // node no longer lists the shard and has told its renewer to end. A
        // renewal still on its way can't bring the lease back: the release
        // raises the epoch, and the renewal names the old one.
        if let Err(error) = self.release_lease(shard_id, epoch).await {
            tracing::warn!(shard = shard_id.0, %error, "the lease of a shard whose take ended could not be released; it lapses by itself");
        }
        ended
    }

    /// Recover a shard whose lease this node got at `epoch`, and bring it into
    /// service: steps 2 to 4 of [`acquire_shard`](Self::acquire_shard).
    ///
    /// `lease_request_started` is when the lease was asked for, from which the
    /// local lease deadline runs. On an error, or when the future is dropped,
    /// the local state is cleared and the lease stays: releasing it is the
    /// caller's job.
    async fn recover_leased_shard(
        &self,
        shard_id: ShardId,
        epoch: ShardEpoch,
        lease_request_started: tokio::time::Instant,
    ) -> Result<()>
    where
        R: LeaseRepository,
    {
        let recovery = self.begin_acquisition(shard_id, epoch);
        // Stop admitting writes when the local lease deadline expires so a
        // takeover cannot be starved by fenced writes that keep landing first
        // (`bundle-lease-fence`).
        let fence = self
            .shard_owner
            .read()
            .expect("shard owner lock poisoned")
            .fence_at(shard_id, epoch);
        if let Some(duration) = self.repo.bundle_lease_duration() {
            *recovery
                .acquisition
                .deadline
                .lock()
                .expect("acquisition deadline lock poisoned") =
                Some(lease_request_started + std::time::Duration::try_from(duration)?);
        }
        let cancel = recovery.acquisition.cancel.clone();
        let (lost_tx, mut lost_rx) = oneshot::channel();
        let _renewer = self
            .runtime_shutdown
            .spawn(crate::recovery::run_lease_renewer_scoped(
                self.repo.clone(),
                shard_id,
                self.owner_identity.clone(),
                self.node_endpoint.clone(),
                epoch,
                tokio::time::Duration::from_secs(1),
                3,
                cancel.clone(),
                lost_tx,
                Some(recovery.acquisition.clone()),
            ));
        let tracking = self
            .wft_timeout_tracking
            .for_acquisition(recovery.acquisition.clone());
        let workflow_tracking = self
            .workflow_timeout_tracking
            .for_acquisition(recovery.acquisition.clone());
        let activity_tracking = self
            .activity_tracking
            .for_acquisition(recovery.acquisition.clone());
        let nexus_tracking = self
            .nexus_timeout_tracking
            .for_acquisition(recovery.acquisition.clone());
        let callback_tracking = self
            .completion_callback_tracking
            .for_acquisition(recovery.acquisition.clone());
        let repair = crate::recovery::RepairAcquisition {
            owner: self.shard_owner.clone(),
            acquisition: recovery.acquisition.clone(),
            max_retries: self.config.max_occ_retries,
            fence: fence.clone(),
        };
        let shutdown = self.runtime_shutdown.cancellation_token();
        // A writer admitted under the previous acquisition can be waiting
        // for its commit indefinitely. Bound that wait like a repair read.
        // Failing the take releases the lease and advances its epoch, so a
        // late commit cannot pass the writer's original fence.
        let _exclusive = tokio::select! {
            biased;
            _ = shutdown.cancelled() => return Err(anyhow!("runtime stopped while draining recovery writers")),
            result = crate::recovery::recovery_answer(crate::serving_gate::quiesce(
                &self.shard_owner, &recovery.acquisition,
            )) => result.context("waiting for earlier shard writers")?,
        };
        let shutdown = self.runtime_shutdown.cancellation_token();
        tokio::select! {
            biased;
            _ = shutdown.cancelled() => return Err(anyhow!("runtime stopped during shard recovery")),
            _ = cancel.cancelled() => return Err(anyhow!("shard acquisition cancelled during recovery")),
            _ = &mut lost_rx => return Err(anyhow!("shard lease lost during recovery")),
            result = async {
                crate::recovery::sweep_shard_inner(shard_id, self.repo.as_ref(), &self.broker,
                    &workflow_tracking, &tracking,
                    &activity_tracking,
                    &nexus_tracking,
                    &callback_tracking, &repair, self.clock.as_ref()).await?;
                // Before activation, finish the
                // materializations recorded on the shard and hand its records
                // to the purger, checking the acquisition as the repair does.
                crate::purge::recover_bulk_writes(shard_id, self.repo.as_ref(), &self.purger,
                    Some(&repair), &fence).await?;
                anyhow::Ok(())
            } => { result?; }
        }
        // No await between final loss inspection and activation. Generation and
        // cancellation are checked under the same owner lock as replacement.
        if !matches!(
            lost_rx.try_recv(),
            Err(tokio::sync::oneshot::error::TryRecvError::Empty)
        ) {
            return Err(anyhow!("shard lease lost before activation"));
        }
        recovery.activate()?;
        self.workflow_delivery
            .start_sticky_sweep(recovery.acquisition.clone());
        self.disposal_wake.notify_one();
        let _watcher = self.runtime_shutdown.spawn(async move {
            tokio::select! {
                _ = shutdown.cancelled() => {},
                _ = cancel.cancelled() => {},
                _ = lost_rx => {},
            }
            // Cleanup owns this acquisition, not the shard's future occupant.
            drop(recovery);
        });

        Ok(())
    }

    /// Voluntarily give up a shard: stop accepting work, purge its tracking,
    /// answer the callers that wait for its updates and buffered queries, and
    /// drop ownership.
    ///
    /// Marks the shard `Draining` first (which cancels its shard-scoped tasks
    /// and buffered queries, and halts new admission), clears every per-shard
    /// tracking map, the shard's updates and its runs' marks of an attempted
    /// close, then removes it from the ownership view. This is the graceful counterpart to
    /// lease-loss handling in [`acquire_shard`](Self::acquire_shard); the
    /// durable lease is expected to be released by the caller / controller flow.
    pub async fn relinquish_shard(&self, shard_id: ShardId) {
        // Hold ownership through cleanup: a replacement acquisition cannot
        // install entries between draining and removal of the old tracking.
        let mut owner = self.shard_owner.write().expect("shard owner lock poisoned");
        owner.mark_draining(shard_id);
        self.workflow_timeout_tracking
            .remove_all_for_shard(shard_id);
        self.wft_timeout_tracking.remove_all_for_shard(shard_id);
        self.activity_tracking.remove_all_for_shard(shard_id);
        self.nexus_timeout_tracking.remove_all_for_shard(shard_id);
        self.completion_callback_tracking
            .remove_all_for_shard(shard_id);
        self.update_registry.clear_shard(shard_id);
        self.close_attempt_tracking.clear_shard(shard_id);
        owner.remove(shard_id);
    }
}

#[async_trait::async_trait]
impl<R> MembershipShardLifecycle for TokeiraRuntime<R>
where
    R: RunRepository + LeaseRepository + 'static,
{
    async fn take_shard(&self, shard_id: ShardId, end: CancellationToken) -> TakeEnd {
        self.take(shard_id, end).await
    }

    async fn relinquish_shard(&self, shard_id: ShardId) -> Result<()> {
        let epoch = self
            .shard_owner
            .read()
            .expect("shard_owner lock poisoned")
            .epoch_of(shard_id)
            .unwrap_or(ShardEpoch::ZERO);
        if epoch == ShardEpoch::ZERO {
            return Ok(());
        }
        // The shard answers until its lease is released. If the release fails,
        // it goes on answering, and the caller may ask again.
        self.release_lease(shard_id, epoch).await?;
        TokeiraRuntime::relinquish_shard(self, shard_id).await;
        Ok(())
    }

    fn heartbeat_inputs(
        &self,
        available_connections: u32,
        connection_rate_headroom: f32,
    ) -> HeartbeatInputs {
        TokeiraRuntime::heartbeat_inputs(self, available_connections, connection_rate_headroom)
    }
}

impl<R> TokeiraRuntime<R>
where
    R: RunRepository + LeaseRepository + 'static,
{
    /// Spawn the placement-controller membership client and return its task
    /// handle.
    ///
    /// The client streams registration and heartbeats to the controller and
    /// applies the directives it receives (placement, drain). Placement
    /// delegates back to this runtime so acquisition includes lease renewal,
    /// durable recovery, and activation; `headroom` supplies the connection
    /// count the heartbeat reports. Cancelling `stop` makes the client give up
    /// every shard and return; cancelling `shutdown` ends it at once, with the
    /// node's leases left to lapse. The task returns which of the two it was.
    /// Available only when the repository is also a
    /// [`LeaseRepository`], since acting on placement directives requires lease
    /// operations. `controller_connection` is `None` in production; see
    /// [`crate::ControllerConnection`].
    pub fn spawn_membership_client(
        self: &Arc<Self>,
        config: MembershipConfig,
        headroom: Arc<dyn ConnectionHeadroom>,
        controller_connection: Option<crate::ControllerConnection>,
        stop: CancellationToken,
        shutdown: CancellationToken,
    ) -> tokio::task::JoinHandle<MembershipEnd> {
        let mut client = self
            .membership_client(config, headroom)
            .with_stop_signal(stop);
        if let Some(connection) = controller_connection {
            client = client.with_controller_connection(connection);
        }
        tokio::spawn(client.run(shutdown))
    }

    /// The membership client of this runtime, which acts on it and knows when
    /// it shuts down.
    fn membership_client(
        self: &Arc<Self>,
        config: MembershipConfig,
        headroom: Arc<dyn ConnectionHeadroom>,
    ) -> MembershipClient {
        MembershipClient::new(
            config,
            Arc::clone(self) as Arc<dyn MembershipShardLifecycle>,
            self.shard_owner.clone(),
            self.runtime_drain.clone(),
            headroom,
        )
        .with_controller_release(self.controller_release.clone())
        .with_runtime_shutdown(self.runtime_shutdown.cancellation_token())
    }
}

#[cfg(test)]
impl<R: RunRepository + 'static> TokeiraRuntime<R> {
    /// This runtime's ownership map, for tests outside its module.
    pub(crate) fn shard_ownership(&self) -> Arc<RwLock<ShardOwner>> {
        Arc::clone(&self.shard_owner)
    }
}

/// Synchronous cancellation cleanup also covers a caller dropping acquisition
/// mid-sweep. The owner lock serializes cleanup with replacement installation.
struct AcquisitionCleanup {
    acquisition: crate::shard::ShardAcquisition,
    owner: Arc<RwLock<ShardOwner>>,
    workflow: WorkflowTimeoutTrackingState,
    wft: WftTimeoutTrackingState,
    activity: ActivityTrackingState,
    nexus: NexusTimeoutTrackingState,
    callbacks: CompletionCallbackTrackingState,
    updates: crate::update::UpdateRegistry,
    close_attempts: CloseAttempts,
    armed: bool,
}

impl AcquisitionCleanup {
    fn activate(&self) -> Result<()> {
        if !self
            .owner
            .write()
            .expect("shard owner lock poisoned")
            .activate_acquisition(&self.acquisition)
        {
            return Err(anyhow!("shard acquisition superseded before activation"));
        }
        self.activity.eligibility.activated();
        Ok(())
    }

    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for AcquisitionCleanup {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        self.acquisition.cancel.cancel();
        let mut owner = self.owner.write().expect("shard owner lock poisoned");
        if !owner.matches_acquisition(&self.acquisition) {
            return;
        }
        let shard_id = self.acquisition.shard_id;
        owner.mark_draining(shard_id);
        self.workflow.remove_all_for_shard(shard_id);
        self.wft.remove_all_for_shard(shard_id);
        self.activity.remove_all_for_shard(shard_id);
        self.nexus.remove_all_for_shard(shard_id);
        self.callbacks.remove_all_for_shard(shard_id);
        self.updates.clear_shard(shard_id);
        self.close_attempts.clear_shard(shard_id);
        owner.remove(shard_id);
    }
}

#[cfg(test)]
mod tests {
    use proptest::{
        prelude::*,
        test_runner::{RngSeed, TestRunner},
    };
    use tokeira_proto::connect::tokeira::internal::controller::v1 as pb;
    use tokeira_storage::{
        InMemoryStore, WriteFence,
        memory::previous_release_rows_tests::{previous_owner, rows_of},
    };
    use tokeira_types::{
        Memo, NodeEndpoint, RequestId, SearchAttributes, WorkflowId, WorkflowType,
    };

    use super::*;
    use crate::membership::test_stream::{TestController, settle};

    #[derive(Debug)]
    struct NoHeadroom;

    impl ConnectionHeadroom for NoHeadroom {
        fn available_connections(&self) -> u32 {
            0
        }
    }

    fn runtime_with_membership_client(
        store: Arc<InMemoryStore>,
    ) -> (Arc<TokeiraRuntime<InMemoryStore>>, MembershipClient) {
        runtime_with_shards_and_membership_client(store, 1)
    }

    fn runtime_with_shards_and_membership_client(
        store: Arc<InMemoryStore>,
        shard_count: u32,
    ) -> (Arc<TokeiraRuntime<InMemoryStore>>, MembershipClient) {
        let node_id = IncarnationId::new();
        let endpoint = NodeEndpoint {
            host: "127.0.0.1".to_owned(),
            port: 7233,
        };
        let runtime = Arc::new(TokeiraRuntime::new_with_nexus_and_shards_and_endpoint(
            store,
            1,
            LaneConfig::default(),
            TimerScannerConfig::default(),
            WorkflowTimeoutScannerConfig::default(),
            ActivityTimeoutScannerConfig::default(),
            NexusTimeoutScannerConfig::default(),
            NexusEndpointRegistry::default(),
            Arc::new(NoopNexusHttpClient),
            NexusCompletionDeps::default(),
            shard_count,
            node_id.to_string(),
            endpoint.as_authority(),
            false,
            None,
            tokeira_clock::system_clock(),
        ));
        let client = runtime.membership_client(
            MembershipConfig {
                controller_endpoint: "http://127.0.0.1:7240".to_owned(),
                heartbeat_interval: std::time::Duration::from_secs(5),
                reconnect_base_delay: std::time::Duration::from_secs(1),
                reconnect_max_delay: std::time::Duration::from_secs(30),
                node_id,
                node_endpoint: endpoint,
                zone: None,
                version: "test".to_owned(),
                build_id: "test".to_owned(),
            },
            Arc::new(NoHeadroom),
        );
        (runtime, client)
    }

    #[tokio::test]
    async fn directive_takeover_activates_shard_and_passes_commit_fence() -> Result<()> {
        let store = Arc::new(InMemoryStore::default());
        let (runtime, client) = runtime_with_membership_client(Arc::clone(&store));
        let mut controller = TestController::start(client);
        let mut stream = controller.stream().await;

        stream.place(&[0], &[]);
        stream.outcomes(1).await;

        let epoch = runtime
            .shard_owner
            .read()
            .expect("shard_owner lock poisoned")
            .owns(ShardId(0))
            .expect("directive takeover must finish in Active");
        let request = start_request();
        let result = runtime.start_workflow(request).await?;
        assert!(matches!(result, CommitResult::Applied { .. }));
        let CommitResult::Applied { new_state } = result else {
            unreachable!()
        };
        assert_eq!(runtime.current_shard_epoch(&new_state).await?, epoch);
        Ok(())
    }

    /// A runtime that shuts down drops its shards and leaves their leases. The
    /// client then finds nothing to give up, and must not say that it did.
    #[tokio::test(start_paused = true)]
    async fn a_node_whose_runtime_shut_down_first_has_not_given_up_its_shards() -> Result<()> {
        for runtime_first in [true, false] {
            let store = Arc::new(InMemoryStore::default());
            let (runtime, client) =
                runtime_with_shards_and_membership_client(Arc::clone(&store), 2);
            let mut controller = TestController::start(client);
            let mut stream = controller.stream().await;
            stream.place(&[0, 1], &[]);
            stream.outcomes(2).await;

            if runtime_first {
                runtime.runtime_shutdown.begin_shutdown();
                settle().await;
                let owner = runtime
                    .shard_owner
                    .read()
                    .expect("shard_owner lock poisoned");
                assert_eq!(owner.owned_shards().count(), 0);
            }
            controller.stop.cancel();
            let (end, leases_left) = if runtime_first {
                (MembershipEnd::CutOff, 2)
            } else {
                (MembershipEnd::GaveUp, 0)
            };
            assert_eq!(controller.run.await?, end);
            let leases = store.list_bundle_leases().await?;
            let left = leases.iter().filter(|lease| !lease.is_free()).count();
            assert_eq!(left, leases_left);
            runtime.runtime_shutdown.begin_shutdown();
        }
        Ok(())
    }

    #[tokio::test]
    async fn directive_takeover_of_more_shards_than_recovered_at_once_activates_every_shard()
    -> Result<()> {
        let store = Arc::new(InMemoryStore::default());
        let shard_count = u32::try_from(crate::SHARDS_RECOVERED_AT_ONCE.get() * 2 + 3)?;
        let (runtime, client) =
            runtime_with_shards_and_membership_client(Arc::clone(&store), shard_count);
        let mut controller = TestController::start(client);
        let mut stream = controller.stream().await;

        stream.place(&(0..shard_count).collect::<Vec<_>>(), &[]);
        stream.outcomes(usize::try_from(shard_count)?).await;

        {
            let owner = runtime
                .shard_owner
                .read()
                .expect("shard_owner lock poisoned");
            for shard in 0..shard_count {
                assert!(owner.is_active(ShardId(shard)), "shard {shard} is active");
            }
        }
        let leases = store.list_bundle_leases().await?;
        assert_eq!(
            leases
                .iter()
                .filter(
                    |lease| lease.owner_node_id.as_deref() == Some(runtime.owner_identity.as_str())
                )
                .count(),
            usize::try_from(shard_count)?
        );
        Ok(())
    }

    #[tokio::test]
    async fn drain_directive_relinquishes_shards_and_next_heartbeat_reports_safe() -> Result<()> {
        let store = Arc::new(InMemoryStore::default());
        let (runtime, client) = runtime_with_membership_client(Arc::clone(&store));
        let mut controller = TestController::start(client);
        let mut stream = controller.stream().await;
        stream.place(&[0], &[]);
        stream.outcomes(1).await;
        let epoch = runtime
            .shard_owner
            .read()
            .expect("shard_owner lock poisoned")
            .owns(ShardId(0))
            .expect("takeover must finish in Active");

        stream.drain();
        let heartbeat = stream
            .drain_state(pb::NodeDrainState::NODE_DRAIN_STATE_SAFE_TO_TERMINATE)
            .await;
        assert_eq!(heartbeat.owned_bundle_count, 0);

        // Ownership left this node through the epoch-checked relinquish: the
        // durable lease row is unowned, so a successor can acquire at a higher
        // epoch, and the local owner view no longer admits shard 0.
        let lease = store
            .list_bundle_leases()
            .await?
            .into_iter()
            .find(|lease| lease.bundle_id == ShardId(0))
            .expect("lease row for shard 0");
        assert!(lease.is_free());
        assert!(lease.epoch.0 >= epoch.0);
        assert_eq!(
            runtime
                .shard_owner
                .read()
                .expect("shard_owner lock poisoned")
                .owned_shards()
                .count(),
            0
        );

        // Work routed here after the drain is refused rather than committed
        // under an epoch this node no longer holds.
        let refused = runtime.start_workflow(start_request()).await;
        assert!(refused.is_err(), "start after relinquish must be refused");
        Ok(())
    }

    // Feature: online-upgrades, Property 17
    // A real take repairs missing, stale and surplus rows before admitting commands.
    #[tokio::test(start_paused = true)]
    async fn a_take_leaves_the_rows_of_this_release() -> Result<()> {
        let mut runner = TestRunner::new(ProptestConfig {
            rng_seed: RngSeed::Fixed(9132),
            ..Default::default()
        });
        let cases = (
            prop::collection::vec(any::<u8>(), 0..900),
            prop::collection::vec(any::<u8>(), 0..60),
            prop::collection::vec(0_u8..4, 0..16),
            any::<bool>(),
        );
        for case in 0..512 {
            let (shape, work, each, gone) =
                proptest::strategy::ValueTree::current(&cases.new_tree(&mut runner).unwrap());
            let (store, expected) = previous_owner(&shape, &work, &each, gone).await;
            let store = Arc::new(store);
            let (node, _) = runtime_with_membership_client(store.clone());
            let old = node.read_leases().await?.pop().unwrap();
            assert!(!old.is_marked());
            node.take_self_assigned_shard(ShardId(0), Some(&old))
                .await
                .with_context(|| format!("take in case {case}"))?;
            assert_eq!(node.active_shards(), [ShardId(0)]);
            let lease = node.read_leases().await?.pop().unwrap();
            assert!(lease.is_marked() && lease.epoch.0 > old.epoch.0);
            assert_eq!(rows_of(&store).await, expected, "case {case}");
            node.release_self_assigned_shards().await?;
        }
        Ok(())
    }

    /// The write was admitted before the shard is taken again, and doesn't end.
    #[tokio::test(start_paused = true)]
    async fn a_process_alone_gives_up_a_shard_that_an_earlier_write_holds() -> Result<()> {
        let store = Arc::new(InMemoryStore::with_shard_count(2));
        let (node, _) = runtime_with_shards_and_membership_client(store, 2);
        let (held, other) = (ShardId(0), ShardId(1));
        for shard in [held, other] {
            node.take_self_assigned_shard(shard, None).await?;
        }
        let write = crate::serving_gate::admit(&node.shard_owner, held).await?;
        node.relinquish_shard(held).await;
        let lease = async || -> Result<Option<BundleLease>> {
            let leases = node.read_leases().await?;
            Ok(leases.into_iter().find(|lease| lease.bundle_id == held))
        };

        // Each try ends, and none recovers the shard beside that write.
        let limit = std::time::Duration::from_secs(30);
        for _ in 0..2 {
            let read = lease().await?;
            let began = tokio::time::Instant::now();
            let taken = node.take_self_assigned_shard(held, read.as_ref());
            let taken = tokio::time::timeout(2 * limit, taken).await;
            let error = taken.expect("the take has an end").unwrap_err();
            assert_eq!(began.elapsed().as_secs(), limit.as_secs());
            let error = format!("{error:#}");
            assert!(error.contains("earlier shard writers"), "{error}");
            assert_eq!(node.active_shards(), [other]);
            assert!(lease().await?.is_some_and(|lease| lease.is_free()));
        }

        drop(write);
        let read = lease().await?;
        node.take_self_assigned_shard(held, read.as_ref()).await?;
        assert_eq!(node.active_shards(), [held, other]);
        Ok(())
    }

    #[tokio::test]
    async fn self_assigned_recovery_sweeps_before_activating_the_shard() -> Result<()> {
        let store = Arc::new(InMemoryStore::default());
        // The previous process left a pending first workflow task.
        let (previous, _) = runtime_with_membership_client(Arc::clone(&store));
        previous
            .recover_self_assigned_shard(ShardId(0), ShardEpoch::ZERO)
            .await?;
        let request = start_request();
        let run_key = request.run_key;
        let queue = QueueKey {
            namespace_id: request.namespace_id,
            task_queue: request.task_queue.clone(),
            task_kind: TaskKind::Workflow,
            deployment: None,
            build_id: None,
        };
        assert!(matches!(
            previous.start_workflow(request).await?,
            CommitResult::Applied { .. }
        ));

        // A restarted process admits nothing until it has recovered the
        // shard, and the recovery offers the task again.
        let (restarted, _) = runtime_with_membership_client(store);
        assert!(restarted.active_shards().is_empty());
        let swept = restarted
            .recover_self_assigned_shard(ShardId(0), ShardEpoch::ZERO)
            .await?;
        assert_eq!(swept.workflow_tasks_republished, 0);
        assert_eq!(restarted.active_shards(), vec![ShardId(0)]);
        let task = restarted
            .poll_workflow_task(
                queue,
                WorkerIdentity("worker".to_owned()),
                tokio::time::Duration::from_secs(1),
            )
            .await?
            .expect("the recovered workflow task is offered");
        assert_eq!(task.run_key, run_key);
        Ok(())
    }

    #[tokio::test]
    async fn failed_self_assigned_recovery_relinquishes_the_shard() -> Result<()> {
        use crate::activity_timeout::ActivityTrackingEntry;

        let (runtime, _) = runtime_with_membership_client(Arc::new(InMemoryStore::default()));
        let mut recovery = runtime.begin_acquisition(ShardId(0), ShardEpoch(3));
        // Tracking the failed sweep had already rebuilt.
        let now = OffsetDateTime::now_utc();
        runtime.activity_tracking.insert(ActivityTrackingEntry {
            timeouts: None,
            run_key: RunKey::new(),
            shard_id: ShardId(0),
            activity_id: "activity-1".to_owned(),
            original_scheduled_at: now,
            last_dispatched_at: now,
            started_at: Some(now),
            last_heartbeat_at: None,
            cancel_requested: false,
        });

        let error = TokeiraRuntime::<InMemoryStore>::settle_self_assigned_recovery(
            &mut recovery,
            Err(anyhow!("candidate listing failed")),
        )
        .expect_err("the sweep's error is returned");
        drop(recovery);

        assert!(error.to_string().contains("candidate listing failed"));
        assert!(runtime.active_shards().is_empty());
        assert_eq!(
            runtime
                .shard_owner
                .read()
                .expect("shard_owner lock poisoned")
                .epoch_of(ShardId(0)),
            None
        );
        assert!(runtime.activity_tracking.snapshot().is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn interrupted_recovery_cannot_activate_or_clear_a_replacement_acquisition() {
        for managed in [false, true] {
            for interruption in 0..4 {
                let store = Arc::new(InMemoryStore::default());
                let mut item = tokeira_kernel::Kernel::apply(
                    &BasicKernel,
                    LoadedRun::Absent,
                    Command::Start(start_request()),
                )
                .unwrap();
                let run_key = item.next_state.run_key;
                let deadline = OffsetDateTime::now_utc() - time::Duration::seconds(1);
                item.next_state
                    .pending_workflow_task
                    .as_mut()
                    .unwrap()
                    .schedule_to_start_deadline = Some(deadline);
                store
                    .commit_transition(run_key, item, WriteFence::Unfenced)
                    .await
                    .unwrap();
                let (runtime, _) = runtime_with_membership_client(store);
                let (installed, resume) = runtime.wft_timeout_tracking.pause_next_recovery();
                let acquiring = runtime.clone();
                let task = tokio::spawn(async move {
                    if managed {
                        acquiring.acquire_shard(ShardId(0)).await.map(|_| ())
                    } else {
                        acquiring
                            .recover_self_assigned_shard(ShardId(0), ShardEpoch::ZERO)
                            .await
                            .map(|_| ())
                    }
                });
                installed.await.unwrap();
                assert!(runtime.active_shards().is_empty());
                let entries = runtime.wft_timeout_tracking.snapshot();
                assert_eq!(entries.len(), 1);
                assert_eq!(
                    entries[0].started_at + entries[0].workflow_task_timeout,
                    deadline
                );
                match interruption {
                    0 => {
                        drop(resume);
                        assert!(task.await.unwrap().is_err());
                    }
                    1 => {
                        task.abort();
                        assert!(task.await.unwrap_err().is_cancelled());
                        drop(resume);
                    }
                    2 => {
                        runtime.relinquish_shard(ShardId(0)).await;
                        assert!(task.await.unwrap().is_err());
                        drop(resume);
                    }
                    _ => {
                        let epoch = runtime
                            .shard_owner
                            .read()
                            .unwrap()
                            .epoch_of(ShardId(0))
                            .unwrap();
                        runtime
                            .recover_self_assigned_shard(ShardId(0), epoch)
                            .await
                            .unwrap();
                        let _ = resume.send(());
                        assert!(task.await.unwrap().is_err());
                        assert_eq!(runtime.active_shards(), vec![ShardId(0)]);
                        assert_eq!(runtime.wft_timeout_tracking.snapshot(), entries);
                    }
                }
                if interruption < 3 {
                    assert!(runtime.active_shards().is_empty());
                    assert!(runtime.wft_timeout_tracking.snapshot().is_empty());
                    assert!(
                        runtime
                            .shard_owner
                            .read()
                            .unwrap()
                            .epoch_of(ShardId(0))
                            .is_none()
                    );
                }
                runtime.runtime_shutdown.begin_shutdown();
                runtime
                    .runtime_shutdown
                    .wait(std::time::Instant::now() + std::time::Duration::from_secs(10))
                    .await
                    .unwrap();
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_writer_that_never_returns_cannot_hold_a_recovery_open() -> Result<()> {
        let store = Arc::new(InMemoryStore::default());
        let (runtime, _) = runtime_with_membership_client(store.clone());
        let shard = ShardId(0);
        runtime
            .shard_owner
            .write()
            .unwrap()
            .fence_writes(runtime.owner_identity.clone());
        let epoch = runtime.acquire_shard(shard).await?;
        let writer = crate::serving_gate::admit(&runtime.shard_owner, shard)
            .await?
            .unwrap();
        let fence = runtime.shard_owner.read().unwrap().fence_at(shard, epoch);
        let run = tokeira_kernel::Kernel::apply(
            &BasicKernel,
            LoadedRun::Absent,
            Command::Start(start_request()),
        )
        .unwrap();
        runtime.relinquish_shard(shard).await;
        let start = tokio::time::Instant::now();
        let outcome = tokio::time::timeout(
            std::time::Duration::from_secs(31),
            runtime.take(shard, CancellationToken::new()),
        )
        .await
        .expect("the take must give back the lease after 30 seconds");
        assert!(matches!(outcome, TakeEnd::Failed(_)), "{outcome:?}");
        assert_eq!(start.elapsed(), std::time::Duration::from_secs(30));
        let leases = store.list_bundle_leases().await?;
        assert!(leases[0].is_free());
        assert!(leases[0].epoch.0 > epoch.0);
        assert_eq!(runtime.shard_owner.read().unwrap().epoch_of(shard), None);
        let error = store
            .commit_transition(run.next_state.run_key, run, fence)
            .await
            .unwrap_err();
        assert!(error.is::<tokeira_storage::LeaseFenceLost>(), "{error:#}");
        drop(writer);
        assert!(matches!(
            runtime.take(shard, CancellationToken::new()).await,
            TakeEnd::Serves
        ));
        Ok(())
    }

    /// Otherwise the shard would answer nowhere until its lease lapsed.
    #[tokio::test]
    async fn a_take_whose_sweep_fails_leaves_the_lease_without_an_owner() {
        let store = Arc::new(InMemoryStore::default());
        // A sweep of an empty shard has nothing to pause at.
        let run = tokeira_kernel::Kernel::apply(
            &BasicKernel,
            LoadedRun::Absent,
            Command::Start(start_request()),
        )
        .unwrap();
        store
            .commit_transition(run.next_state.run_key, run, WriteFence::Unfenced)
            .await
            .unwrap();
        let (runtime, _) = runtime_with_membership_client(store.clone());
        let (sweeping, resume) = runtime.wft_timeout_tracking.pause_next_recovery();
        let taking = runtime.clone();
        let take = tokio::spawn(async move {
            taking
                .take_shard(ShardId(0), CancellationToken::new())
                .await
        });
        sweeping.await.unwrap();
        let held = store.list_bundle_leases().await.unwrap();
        assert_eq!(
            held[0].owner_node_id.as_deref(),
            Some(runtime.owner_identity.as_str())
        );

        drop(resume);
        let TakeEnd::Failed(error) = take.await.unwrap() else {
            panic!("a failed sweep must fail the take");
        };
        assert!(
            error.to_string().contains("candidate listing failed"),
            "{error:#}"
        );
        let left = store.list_bundle_leases().await.unwrap();
        assert!(left[0].is_free());
        assert!(left[0].epoch.0 > held[0].epoch.0);
        assert_eq!(
            runtime.shard_owner.read().unwrap().epoch_of(ShardId(0)),
            None
        );

        // The next take isn't held up by the failed one.
        let taken = runtime
            .take_shard(ShardId(0), CancellationToken::new())
            .await;
        assert!(matches!(taken, TakeEnd::Serves), "{taken:?}");
    }

    fn start_request() -> StartRequest {
        let run_id = tokeira_types::RunId::new();
        StartRequest {
            advice_policy: tokeira_kernel::ContinueAsNewAdvicePolicy::V1_31_0,
            initiator: None,
            run_key: RunKey::new(),
            namespace_id: NamespaceId::new(),
            workflow_id: WorkflowId("directive-takeover".to_owned()),
            run_id,
            workflow_type: WorkflowType("test".to_owned()),
            task_queue: TaskQueueName("test".to_owned()),
            input: Payloads::default(),
            header: None,
            memo: Memo::default(),
            search_attributes: SearchAttributes::default(),
            workflow_execution_timeout: None,
            workflow_run_timeout: None,
            workflow_task_timeout: Duration::seconds(10),
            retry_policy: None,
            conflict_policy: WorkflowIdConflictPolicy::Fail,
            reuse_policy: WorkflowIdReusePolicy::AllowDuplicate,
            deployment: None,
            build_id: None,
            versioning_override: None,
            workflow_start_delay: None,
            completion_callbacks: Vec::new(),
            user_metadata: None,
            links: Vec::new(),
            on_conflict_options: None,
            priority: None,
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
            request: RequestContext {
                request_id: RequestId("directive-takeover".to_owned()),
                caller_identity: None,
                principal: None,
                received_at: OffsetDateTime::now_utc(),
            },
            now: OffsetDateTime::now_utc(),
            client_cron_schedule: None,
            cron_schedule: None,
            eager_execution_accepted: false,
            reserved_poller_identity: None,
            inherited_versioning_info: None,
        }
    }
}
