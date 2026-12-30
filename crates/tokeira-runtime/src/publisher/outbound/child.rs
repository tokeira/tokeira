//! Persisted child creation, confirmation and first-task release. The frozen seed
//! selects identity/inheritance once; only actual target creation chooses a clock.
//! Every ambiguous reply is checked against the exact relationship before advancing.

use std::{
    collections::BTreeSet,
    pin::Pin,
    sync::{Arc, RwLock},
};

use anyhow::{Result, ensure};
use time::OffsetDateTime;
use tokeira_kernel::{
    ChildStartConfirmedRequest, ChildStartResult, ChildStartSeed, Command, ContinueAsNewInitiator,
    HistoryEventKind, LoadedRun, StartRequest, VersioningOverride, WorkerDeploymentVersionRef,
    WorkflowIdConflictPolicy, WorkflowIdReusePolicy, WorkflowState, WorkflowVersioningInfo,
};
use tokeira_storage::{
    CommitResult, OperationRow, RecoveryError, RunRepository,
    codec::{holds_binary_metadata, skip_unreadable_run},
};
use tokeira_types::{
    BuildId, ExecutionRef, ExecutionStatus, RequestContext, RequestId, RunId, RunKey,
};

use super::{RuntimeDispatchPublisher, authority, metadata_transition, require_applied};
use crate::{outbound::driver::Attempt, shard::ShardOwner, successor::LegacyInheritance};

impl<R: RunRepository + 'static> RuntimeDispatchPublisher<R> {
    pub(super) async fn drive_child_start(
        &self,
        row: OperationRow,
        attempt: Attempt,
        owner: &Arc<RwLock<ShardOwner>>,
    ) -> Result<()> {
        let mut source = self.operation_source(&row, &attempt, owner).await?;
        let initiating_event = row.incarnation.key.initiating_event;
        let event = self
            .delivery_event(source.run_key, initiating_event)
            .await?;
        let reuse_policy = event.kind.child_reuse_policy().or_else(|| {
            source.outbound.as_ref().and_then(|outbound| {
                outbound
                    .legacy_child_policies
                    .get(&initiating_event)
                    .copied()
            })
        });
        let (child_workflow_id, namespace_id, workflow_type, task_queue, priority) =
            match &event.kind {
                HistoryEventKind::StartChildWorkflowExecutionInitiatedV2 {
                    child_workflow_id,
                    namespace_id,
                    workflow_type,
                    task_queue,
                    priority,
                    ..
                }
                | HistoryEventKind::StartChildWorkflowExecutionInitiated {
                    child_workflow_id,
                    namespace_id,
                    workflow_type,
                    task_queue,
                    priority,
                    ..
                } => (
                    child_workflow_id,
                    *namespace_id,
                    workflow_type,
                    task_queue,
                    priority,
                ),
                _ => {
                    return Err(RecoveryError::InvalidIdentity {
                        run: source.run_key,
                        detail: "child initiation event kind mismatch",
                    }
                    .into());
                }
            };
        check_initiation(&source, initiating_event, namespace_id, child_workflow_id)?;
        let copied = self.copied_initiation(&source, initiating_event).await?;
        if let Some(first) = source
            .outbound
            .as_ref()
            .and_then(|metadata| metadata.legacy_adopted_children.get(&initiating_event))
            .copied()
        {
            let key = RunKey::derive(namespace_id, child_workflow_id, first);
            let LoadedRun::Existing(child) = self.repo.load_outbound_source(key).await? else {
                anyhow::bail!(
                    "verified legacy child is temporarily unavailable; adoption cannot create a replacement"
                );
            };
            ensure!(
                tokeira_storage::outbound_upgrade::verified_legacy_child(
                    &source,
                    initiating_event,
                    &child
                ),
                "verified legacy child relationship changed"
            );
            // Stopped-cluster repair records verified lineage, not a fabricated
            // request receipt. It grants only adoption of this existing run.
            return self
                .confirm_child(
                    &row,
                    &attempt,
                    owner,
                    child_workflow_id.clone(),
                    ChildStartResult::Started {
                        child_run_id: first,
                        workflow_type: workflow_type.clone(),
                    },
                )
                .await;
        }
        let lane = self.pick_lane(source.run_key)?;
        let mut retries = 0;
        let explicit = event.kind.child_versioning_override();
        let registry = self.deployment_registry();
        let (seed, reactivation, reuse_policy, observed) = loop {
            attempt.validate(owner)?;
            let committed = source
                .outbound
                .as_ref()
                .and_then(|outbound| outbound.child_seeds.get(&initiating_event));
            if let Some(seed) = committed {
                // A seed reserves identity, not membership. A verified
                // destination, however, owes only confirmation and first-task
                // release. Reporting failure after a lost reply would orphan
                // that child. Every actual start attempt below checks again
                // (service/history/api/startworkflow/api.go:138-142 @ v1.32.0).
                let target = RunKey::derive(namespace_id, child_workflow_id, seed.child_run_id);
                if let LoadedRun::Existing(child) = self.repo.load_outbound_source(target).await? {
                    self.verify_child_start(&source, initiating_event, seed, &child, &row)
                        .await?;
                    return self
                        .confirm_child(
                            &row,
                            &attempt,
                            owner,
                            child_workflow_id.clone(),
                            ChildStartResult::Started {
                                child_run_id: seed.child_run_id,
                                workflow_type: workflow_type.clone(),
                            },
                        )
                        .await;
                }
            }
            // A committed creation wins over reconnection after a lost
            // reply. Otherwise a sibling could replace it before this retry
            // and leave the original child waiting at its first task.
            let observed = if copied {
                self.repo
                    .find_latest_run(namespace_id, child_workflow_id)
                    .await?
            } else {
                None
            };
            if let Some(target) = observed {
                let LoadedRun::Existing(child) = self.repo.load_outbound_source(target).await?
                else {
                    anyhow::bail!("current reset child is temporarily unavailable");
                };
                if self.can_reconnect(&source, &child).await? {
                    let first = self.chain_start(&child).await?;
                    let release = owes_release(&child, initiating_event, first)
                        && self
                            .child_belongs_to(&source, &child, initiating_event)
                            .await?;
                    return self
                        .confirm_child(
                            &row,
                            &attempt,
                            owner,
                            child_workflow_id.clone(),
                            ChildStartResult::Reconnected {
                                child_run_id: first,
                                release,
                            },
                        )
                        .await;
                }
            }
            let reuse_policy = reuse_policy.ok_or(RecoveryError::InvalidIdentity {
                run: source.run_key,
                detail: "child initiation reuse policy requires verified repair",
            })?;
            // A missing namespace wins over a membership refusal
            // (service/history/transfer_queue_active_task_executor.go:933-956 @ v1.32.0).
            attempt.validate(owner)?;
            if let Some(resolver) = &self.namespace_resolver
                && resolver.name_for_id(namespace_id).await?.is_none()
            {
                return self
                    .confirm_child(
                        &row,
                        &attempt,
                        owner,
                        child_workflow_id.clone(),
                        ChildStartResult::Failed {
                            cause: "NAMESPACE_NOT_FOUND".into(),
                        },
                    )
                    .await;
            }
            // The initiated event already uses v0.32 pins, even for deprecated
            // input. An unknown pin behavior needs membership but has no target
            // (common/worker_versioning/worker_versioning.go:654-689,821-829 @ v1.32.0).
            let reactivation =
                if let Some(version) = explicit.and_then(VersioningOverride::membership_version) {
                    // Unlike a direct request on an unversioned service,
                    // recovery can run before the production engine installs
                    // the registry. The same empty slot on a bare runtime
                    // keeps the child pending too. Bypassing membership here
                    // could permanently admit an invalid child during startup.
                    let registry = registry.as_ref().ok_or_else(|| {
                        anyhow::anyhow!(
                            "child version membership awaiting deployment registry installation"
                        )
                    })?;
                    let member = registry
                        .child_membership(namespace_id, task_queue, version)
                        .await?;
                    if !member.present {
                        // Only a membership miss is terminal. A lookup failure must
                        // leave the operation live for redelivery
                        // (service/history/transfer_queue_active_task_executor.go:1113-1123 @ v1.32.0).
                        return self
                            .confirm_child(
                                &row,
                                &attempt,
                                owner,
                                child_workflow_id.clone(),
                                ChildStartResult::Failed {
                                    cause: "INVALID_VERSIONING_OVERRIDE".into(),
                                },
                            )
                            .await;
                    };
                    member.reactivation
                } else {
                    crate::VersionReactivation::Unchecked
                };
            if let Some(seed) = committed {
                break (seed.clone(), reactivation, reuse_policy, observed);
            }
            // Registry observations are selected against this exact source
            // sequence. An OCC loser never sends its uncommitted candidate.
            let candidate = ChildStartSeed {
                child_run_id: RunId(self.identities.next_uuid()),
                request_id: RequestId(format!(
                    "child-start:{}:{initiating_event}",
                    source.run_key.0
                )),
                prepared_at: self.clock.now(),
                parent_namespace_name: match &self.namespace_resolver {
                    Some(resolver) => {
                        Some(resolver.name_for_id(source.namespace_id).await?.ok_or(
                            RecoveryError::InvalidIdentity {
                                run: source.run_key,
                                detail: "child parent namespace no longer resolves",
                            },
                        )?)
                    }
                    None => None,
                },
                root_workflow_id: Some(
                    source
                        .root_workflow_id
                        .clone()
                        .unwrap_or_else(|| source.workflow_id.clone()),
                ),
                root_run_id: Some(source.root_run_id.unwrap_or(source.run_id)),
                effective_priority: tokeira_kernel::merge_priority(
                    source.priority.as_ref(),
                    priority.as_ref(),
                ),
                // No inherited source, build or override survives an explicit
                // choice, including auto-upgrade
                // (service/history/transfer_queue_active_task_executor.go:965-1023,1692-1717 @ v1.32.0).
                versioning_info: if explicit.is_some() {
                    None
                } else if let Some(legacy) = legacy_child_seed(&source, &event.kind) {
                    Some(legacy)
                } else {
                    self.child_versioning_from_state(&source, namespace_id, task_queue)
                        .await?
                },
            };
            source
                .outbound
                .as_mut()
                .ok_or(RecoveryError::LegacyState(source.run_key))?
                .child_seeds
                .insert(initiating_event, candidate.clone());
            match lane
                .commit_outbound_metadata(Box::new(metadata_transition(source)), attempt.clone())
                .await?
            {
                CommitResult::Conflict { .. } if retries < lane.max_occ_retries => {
                    retries += 1;
                    // Re-select registry-dependent inheritance against the new
                    // sequence, or adopt the seed another attempt committed.
                    source = self.operation_source(&row, &attempt, owner).await?;
                }
                result => {
                    source = require_applied(result)?;
                    break (candidate, reactivation, reuse_policy, observed);
                }
            }
        };
        attempt.validate(owner)?;
        let target = RunKey::derive(namespace_id, child_workflow_id, seed.child_run_id);
        // First confirm the verified creation on the parent. Neither its
        // started record nor first-task release waits on the registry
        // (service/history/transfer_queue_active_task_executor.go:1157-1173 and
        // service/history/api/worker_versioning_util.go:56-61 @ v1.32.0).
        let confirm_started = async {
            let result = self
                .confirm_child(
                    &row,
                    &attempt,
                    owner,
                    child_workflow_id.clone(),
                    ChildStartResult::Started {
                        child_run_id: seed.child_run_id,
                        workflow_type: workflow_type.clone(),
                    },
                )
                .await;
            if let Some(registry) = &registry {
                let value = explicit
                    .or_else(|| seed.versioning_info.as_ref()?.versioning_override.as_ref());
                registry.reactivate_override(namespace_id, value, reactivation);
            }
            result
        };
        // Reuse depends on the current execution at delivery. The destination
        // fences this choice at commit even if the parent has another pending
        // start for the same ID (service/history/api/workflow_id_dedup.go:48-76,123-138
        // and service/history/consts/const.go:129-136 @ v1.32.0).
        let expected_current = self
            .repo
            .find_latest_run(namespace_id, child_workflow_id)
            .await?;
        // The ordinary decision must concern the same chain that failed
        // reconnection. A sibling may have created a related child while
        // this attempt was committing its seed. Rediscover in that case.
        ensure!(
            !copied || observed == expected_current,
            "reset child current execution changed"
        );
        if let Some(current) = expected_current {
            let LoadedRun::Existing(existing) = self.repo.load_outbound_source(current).await?
            else {
                anyhow::bail!("current child execution is temporarily unavailable");
            };
            // Concurrent retries share a seed. A commit between our first
            // probe and this pointer read is our own success, even under
            // REJECT_DUPLICATE or TERMINATE_IF_RUNNING.
            if current == target {
                self.verify_child_start(&source, initiating_event, &seed, &existing, &row)
                    .await?;
                return confirm_started.await;
            }
            if existing.is_open() && reuse_policy == WorkflowIdReusePolicy::TerminateIfRunning {
                // A child replacing its own parent would contend for the lock
                // held by the start task. Return the attempt to the driver so
                // parent close can retire the start without terminating itself
                // (service/history/transfer_queue_active_task_executor.go:824-830,866-886,1095-1123
                // and service/history/workflow/cache/cache.go:333-355 @ v1.32.0).
                anyhow::ensure!(
                    current != source.run_key,
                    "child start is waiting for its parent"
                );
                self.destination(
                    current,
                    (namespace_id, child_workflow_id),
                    crate::DeliveryPhase::ChildReplace,
                    authority(&row),
                    &attempt,
                    owner,
                    // An owner that runs 0.9.1 ends the running child at once
                    // and leaves the start to a second delivery. If it then
                    // declined that start, nothing would run until the shard
                    // has moved. So both ask the same question.
                    async { start_loses_in_0_9_1(&event.kind, &seed) },
                )
                .await?;
                if let LoadedRun::Existing(child) = self.repo.load_outbound_source(target).await? {
                    self.verify_child_start(&source, initiating_event, &seed, &child, &row)
                        .await?;
                    return confirm_started.await;
                }
                // Only a size refusal leaves the terminate without a child. A
                // fresh discovery also resumes this state after a release cutover.
                return Ok(());
            }
            let denied = existing.is_open()
                || match reuse_policy {
                    WorkflowIdReusePolicy::RejectDuplicate => true,
                    WorkflowIdReusePolicy::AllowDuplicateFailedOnly => !matches!(
                        existing.status,
                        ExecutionStatus::Failed
                            | ExecutionStatus::Cancelled
                            | ExecutionStatus::Terminated
                            | ExecutionStatus::TimedOut
                    ),
                    _ => false,
                };
            if denied {
                return self
                    .confirm_child(
                        &row,
                        &attempt,
                        owner,
                        child_workflow_id.clone(),
                        ChildStartResult::Failed {
                            cause: "WORKFLOW_ALREADY_EXISTS".into(),
                        },
                    )
                    .await;
            }
        }
        let result = self
            .destination(
                target,
                (namespace_id, child_workflow_id),
                crate::DeliveryPhase::ChildStart,
                tokeira_storage::DeliveryGuard::CurrentOperation {
                    incarnation: row.incarnation,
                    expected_current,
                },
                &attempt,
                owner,
                async { start_loses_in_0_9_1(&event.kind, &seed) },
            )
            .await;
        // Verify even Applied/Duplicate: a request-ID collision or lost transport
        // reply is not evidence that this parent's chosen child was created.
        if let LoadedRun::Existing(child) = self.repo.load_outbound_source(target).await? {
            self.verify_child_start(&source, initiating_event, &seed, &child, &row)
                .await?;
            confirm_started.await
        } else {
            match result? {
                CommitResult::CurrentExecutionConflict { .. } => Ok(()),
                _ => anyhow::bail!("child start remains unverified"),
            }
        }
    }

    async fn confirm_child(
        &self,
        row: &OperationRow,
        attempt: &Attempt,
        owner: &Arc<RwLock<ShardOwner>>,
        child_workflow_id: tokeira_types::WorkflowId,
        result: ChildStartResult,
    ) -> Result<()> {
        require_applied(
            self.source_outcome(
                row,
                Command::ChildStartConfirmed(ChildStartConfirmedRequest {
                    child_workflow_id,
                    initiated_event_id: row.incarnation.key.initiating_event,
                    result,
                    now: self.clock.now(),
                }),
                attempt,
                owner,
            )
            .await?,
        )?;
        Ok(())
    }

    async fn verify_child_start(
        &self,
        source: &WorkflowState,
        initiation: i64,
        seed: &ChildStartSeed,
        child: &WorkflowState,
        row: &OperationRow,
    ) -> Result<()> {
        ensure!(
            child.run_id == seed.child_run_id
                && child.first_run() == seed.child_run_id
                && source
                    .children
                    .get(&initiation)
                    .is_some_and(|pending| pending.namespace_id == child.namespace_id
                        && pending.child_workflow_id == child.workflow_id)
                && child.parent_run_key == Some(source.run_key)
                && child.parent_initiated_event_id == initiation
                && child.parent_namespace_id == Some(source.namespace_id)
                && child.parent_run_id == Some(source.run_id)
                && child.parent_workflow_id.as_ref() == Some(&source.workflow_id),
            RecoveryError::InvalidIdentity {
                run: source.run_key,
                detail: "chosen child relationship mismatch"
            }
        );
        let record = self
            .repo
            .lookup_request_dedupe(
                &ExecutionRef {
                    namespace_id: child.namespace_id,
                    workflow_id: child.workflow_id.clone(),
                    run_id: Some(child.run_id),
                },
                &seed.request_id,
            )
            .await?;
        ensure!(
            record.is_some_and(|record| record.run_key == child.run_key
                && record
                    .outbound_origin
                    .is_some_and(|origin| origin.incarnation == row.incarnation)),
            RecoveryError::InvalidIdentity {
                run: source.run_key,
                detail: "chosen child start provenance mismatch"
            }
        );
        Ok(())
    }

    // A reset creates its copied prefix and suffix in one transition.
    // Reapply adds no initiations, so event 1 identifies every batch of
    // the prefix even when the fork has no WorkflowTaskFailed marker.
    async fn copied_initiation(&self, parent: &WorkflowState, id: i64) -> Result<bool> {
        if !parent
            .outbound
            .as_ref()
            .is_some_and(|o| o.reset_request_id.is_some())
            || id > parent.last_event_id
        {
            return Ok(false);
        }
        let (creation, initiation) = tokio::try_join!(
            self.repo.history_event_sequence(parent.run_key, 1),
            self.repo.history_event_sequence(parent.run_key, id)
        )?;
        match (creation, initiation) {
            (Some(first), Some(seq)) => Ok(first == seq),
            _ => Err(RecoveryError::InvalidIdentity {
                run: parent.run_key,
                detail: "reset child origin history missing",
            }
            .into()),
        }
    }

    // Reconnection compares the parent workflow and reset family, even
    // for a closed chain or a different initiation. It grants no gate
    // or result authority (service/history/transfer_queue_active_task_executor.go:1045-1063,1179-1245 @ v1.32.0).
    async fn can_reconnect(&self, source: &WorkflowState, child: &WorkflowState) -> Result<bool> {
        if child.parent_namespace_id != Some(source.namespace_id)
            || child.parent_workflow_id.as_ref() != Some(&source.workflow_id)
        {
            return Ok(false);
        }
        let (Some(parent_key), Some(parent_id)) = (child.parent_run_key, child.parent_run_id)
        else {
            return Ok(false);
        };
        if parent_key != RunKey::derive(source.namespace_id, &source.workflow_id, parent_id) {
            return Ok(false);
        }
        let original = source.original_execution_run_id.unwrap_or(source.run_id);
        if parent_id == original || parent_id == source.run_id {
            return Ok(true);
        }
        let LoadedRun::Existing(parent) = self.repo.load_outbound_source(parent_key).await? else {
            anyhow::bail!("reset child parent lineage is temporarily unavailable");
        };
        Ok(parent.namespace_id == source.namespace_id
            && parent.workflow_id == source.workflow_id
            && parent.run_id == parent_id
            && parent.original_execution_run_id.unwrap_or(parent.run_id) == original)
    }

    /// Event numbers can be reused after any fork, including an intermediate
    /// reset whose new initiation is then copied again. Follow only committed
    /// links from the child's actual parent. Stop at the named parent for
    /// close/release work, or at the first open parent for a result.
    pub(super) async fn child_parent(
        &self,
        child: &WorkflowState,
        stop: Option<RunKey>,
    ) -> Result<Option<WorkflowState>> {
        let Some(mut key) = child.parent_run_key else {
            return Ok(None);
        };
        let mut seen = BTreeSet::new();
        // Keep the existing result redirect bound, also used by reset's
        // history walk, so a damaged lineage cannot monopolize discovery.
        for _ in 0..100 {
            ensure!(seen.insert(key), "child parent reset redirect cycle");
            let LoadedRun::Existing(parent) = self.repo.load_outbound_source(key).await? else {
                return Ok(None);
            };
            if seen.len() == 1 {
                if child.parent_namespace_id != Some(parent.namespace_id)
                    || child.parent_workflow_id.as_ref() != Some(&parent.workflow_id)
                    || child.parent_run_id != Some(parent.run_id)
                {
                    return Ok(None);
                }
            } else if !self
                .copied_initiation(&parent, child.parent_initiated_event_id)
                .await?
            {
                return Ok(None);
            }
            if stop == Some(key) || parent.is_open() {
                return Ok(Some(parent));
            }
            let Some(reset) = parent.reset_run_id else {
                return Ok(None);
            };
            key = RunKey::derive(parent.namespace_id, &parent.workflow_id, reset);
        }
        anyhow::bail!("child parent reset redirect limit exceeded")
    }

    /// A confirmed sibling may have reconnected to the same first run.
    /// Only the original initiation or its uninterrupted copy can act on it.
    pub(super) async fn child_belongs_to(
        &self,
        source: &WorkflowState,
        child: &WorkflowState,
        initiation: i64,
    ) -> Result<bool> {
        if child.parent_initiated_event_id != initiation
            || child.parent_namespace_id != Some(source.namespace_id)
            || child.parent_workflow_id.as_ref() != Some(&source.workflow_id)
        {
            return Ok(false);
        }
        if child.parent_run_key == Some(source.run_key) {
            return Ok(child.parent_run_id == Some(source.run_id));
        }
        if !source
            .outbound
            .as_ref()
            .is_some_and(|o| o.reset_request_id.is_some())
        {
            return Ok(false);
        }
        Ok(self
            .child_parent(child, Some(source.run_key))
            .await?
            .is_some_and(|parent| parent.run_key == source.run_key))
    }

    /// Whether `known`, the run that a parent knows a child by, began `child`'s chain.
    ///
    /// 0.9.1 took a run that it had reset from a child for the first of a chain. The
    /// next run of that chain names it so, and so does a parent that was reset and
    /// found it. The rows of the named runs settle these cases while the store has
    /// them. The child's own original run and the run that it continues are always
    /// runs of its chain, in both releases, so they serve after retention too. A
    /// name that matches in none of these ways belongs to another chain.
    ///
    /// A row that can't be read is an error here, because a "no" settles the work
    /// for good.
    pub(super) async fn began_chain(&self, known: RunId, child: &WorkflowState) -> Result<bool> {
        let first = child.first_run();
        if known == first
            || child.original_execution_run_id == Some(known)
            || self.chain_of(known, child).await? == self.chain_of(first, child).await?
        {
            return Ok(true);
        }
        let start = self.delivery_event(child.run_key, 1).await?;
        Ok(start.kind.continued_run() == Some(known))
    }

    /// The run to record as the first of `child`'s chain where the parent has no name
    /// for the child yet.
    ///
    /// If the row of that run can't be read, the name in the child's own row has to do.
    /// Every later run of the chain has the same name, and a damaged run may not hold
    /// up a parent and a child that are sound.
    pub(super) async fn chain_start(&self, child: &WorkflowState) -> Result<RunId> {
        let first = child.first_run();
        let key = RunKey::derive(child.namespace_id, &child.workflow_id, first);
        match self.chain_of(first, child).await {
            Err(error) if skip_unreadable_run(key, "child chain", &error) => Ok(first),
            start => start,
        }
    }

    /// The first run of the chain in which `run` stands, a run of `child`'s workflow
    /// ID. A run that is gone from the store can only stand for itself.
    ///
    /// Few deliveries need this read. Its future is boxed here, so that the state it
    /// loads doesn't make every delivery's future larger. A build without optimization
    /// copies those futures on the stack at each level.
    pub(super) fn chain_of(
        &self,
        run: RunId,
        child: &WorkflowState,
    ) -> Pin<Box<dyn Future<Output = Result<RunId>> + Send + '_>> {
        let key = RunKey::derive(child.namespace_id, &child.workflow_id, run);
        Box::pin(async move {
            Ok(match self.repo.load_outbound_source(key).await? {
                LoadedRun::Existing(state) => state.first_run(),
                LoadedRun::Absent => run,
            })
        })
    }

    /// Restore release obligations omitted by history replay only after checking
    /// the real child. The original gate remains the authority on the child run.
    pub(crate) async fn prepare_reset_child_releases(
        &self,
        state: &mut WorkflowState,
    ) -> Result<()> {
        let children = state.children.values().cloned().collect::<Vec<_>>();
        for child in children {
            let (Some(first), Some(started)) = (child.child_run_id, child.started_event_id) else {
                continue;
            };
            let key = RunKey::derive(child.namespace_id, &child.child_workflow_id, first);
            let LoadedRun::Existing(target) = self.repo.load_outbound_source(key).await? else {
                anyhow::bail!("reset confirmed child is temporarily unavailable");
            };
            // The fork is still unpublished. Only the actual gate can
            // require work. Delivery verifies every committed redirect
            // before opening it, off the reset request path.
            if owes_release(&target, child.initiated_event_id, first)
                && self.can_reconnect(state, &target).await?
            {
                state
                    .outbound
                    .as_mut()
                    .ok_or(RecoveryError::LegacyState(state.run_key))?
                    .child_releases
                    .insert(
                        child.initiated_event_id,
                        tokeira_kernel::ChildReleaseState {
                            namespace_id: child.namespace_id,
                            workflow_id: child.child_workflow_id,
                            initiating_event: child.initiated_event_id,
                            child_run_id: first,
                            parent_started_event_id: Some(started),
                            parent_close_policy: child.parent_close_policy,
                        },
                    );
            }
        }
        Ok(())
    }

    /// Check retained confirmation and child identity before releasing or retiring
    /// a close intent. A reset may owe release to the original parent's gate.
    pub(super) async fn child_release_matches(
        &self,
        source: &WorkflowState,
        child: &WorkflowState,
        release: &tokeira_kernel::ChildReleaseState,
    ) -> Result<bool> {
        let started = release.parent_started_event_id.filter(|id| *id > 0).ok_or(
            RecoveryError::InvalidIdentity {
                run: source.run_key,
                detail: "child release has no committed Started event",
            },
        )?;
        let event = self.delivery_event(source.run_key, started).await?;
        ensure!(
            matches!(&event.kind,
                HistoryEventKind::ChildWorkflowExecutionStarted {
                    child_workflow_id, child_run_id, initiated_event_id, ..
                } if child_workflow_id == &release.workflow_id
                    && *child_run_id == release.child_run_id
                    && *initiated_event_id == release.initiating_event),
            RecoveryError::InvalidIdentity {
                run: source.run_key,
                detail: "child release confirmation history mismatch",
            }
        );
        if child.run_key
            != RunKey::derive(
                release.namespace_id,
                &release.workflow_id,
                release.child_run_id,
            )
            || child.namespace_id != release.namespace_id
            || child.workflow_id != release.workflow_id
            || child.run_id != release.child_run_id
            || child.first_run() != release.child_run_id
            || !self
                .child_belongs_to(source, child, release.initiating_event)
                .await?
        {
            return Ok(false);
        }
        Ok(child
            .outbound
            .as_ref()
            .and_then(|outbound| outbound.child_gate.as_ref())
            .is_some_and(|gate| {
                Some(gate.parent_run_key) == child.parent_run_key
                    && gate.initiating_event == release.initiating_event
                    && gate.first_child_run_id == release.child_run_id
            }))
    }

    pub(super) async fn drive_child_release(
        &self,
        row: OperationRow,
        attempt: Attempt,
        owner: &Arc<RwLock<ShardOwner>>,
    ) -> Result<()> {
        let source = self.operation_source(&row, &attempt, owner).await?;
        let initiation = row.incarnation.key.initiating_event;
        let release = source
            .outbound
            .as_ref()
            .and_then(|outbound| outbound.child_releases.get(&initiation))
            .ok_or(RecoveryError::Obsolete)?
            .clone();
        // The row is there from the start's confirmation on. While the parent's workflow
        // task runs, the Started event waits for the task's end, and until then nothing
        // proves the start. That is no failure: the commit that writes the event names
        // the release again, and a wait set here would only hold it back.
        if release.parent_started_event_id.is_none() {
            return Ok(());
        }
        let target = RunKey::derive(
            release.namespace_id,
            &release.workflow_id,
            release.child_run_id,
        );
        let LoadedRun::Existing(before) = self.repo.load_outbound_source(target).await? else {
            anyhow::bail!("confirmed child is temporarily unavailable");
        };
        ensure!(
            self.child_release_matches(&source, &before, &release)
                .await?,
            RecoveryError::Obsolete
        );
        let parent_run_key = before.parent_run_key.ok_or(RecoveryError::Obsolete)?;
        attempt.validate(owner)?;
        if before.is_open() {
            self.destination(
                target,
                (release.namespace_id, &release.workflow_id),
                crate::DeliveryPhase::ChildRelease,
                authority(&row),
                &attempt,
                owner,
                // A release holds only identifiers.
                async { Ok(false) },
            )
            .await?;
        }
        let LoadedRun::Existing(child) = self.repo.load_outbound_source(target).await? else {
            anyhow::bail!("released child is temporarily unavailable");
        };
        ensure!(
            !child.is_open()
                || child
                    .outbound
                    .as_ref()
                    .and_then(|outbound| outbound.child_gate.as_ref())
                    .is_some_and(|gate| gate.released
                        && gate.parent_run_key == parent_run_key
                        && gate.initiating_event == initiation
                        && gate.first_child_run_id == release.child_run_id),
            "child release remains unverified"
        );
        let lane = self.pick_lane(row.incarnation.key.source_run)?;
        let mut retries = 0;
        loop {
            attempt.validate(owner)?;
            // Re-derive on every OCC retry: a close or resolved operation must
            // reconcile as obsolete instead of overwriting its replacement.
            let mut source = self.operation_source(&row, &attempt, owner).await?;
            if source
                .outbound
                .as_mut()
                .ok_or(RecoveryError::LegacyState(source.run_key))?
                .child_releases
                .remove(&initiation)
                .is_none()
            {
                break;
            }
            match lane
                .commit_outbound_metadata(Box::new(metadata_transition(source)), attempt.clone())
                .await?
            {
                CommitResult::Conflict { .. } if retries < lane.max_occ_retries => {
                    retries += 1;
                }
                result => {
                    require_applied(result)?;
                    break;
                }
            }
        }
        Ok(())
    }
}

fn owes_release(child: &WorkflowState, initiation: i64, first: RunId) -> bool {
    child.is_open()
        && child.run_id == first
        && child.first_run() == first
        && child.parent_initiated_event_id == initiation
        && child
            .outbound
            .as_ref()
            .and_then(|o| o.child_gate.as_ref())
            .is_some_and(|gate| {
                !gate.released
                    && Some(gate.parent_run_key) == child.parent_run_key
                    && gate.initiating_event == initiation
                    && gate.first_child_run_id == first
            })
}

// A history recipe for a different target cannot spend this initiation's
// committed seed, even if a remote caller supplied a valid operation key.
fn check_initiation(
    source: &WorkflowState,
    id: i64,
    namespace: tokeira_types::NamespaceId,
    workflow: &tokeira_types::WorkflowId,
) -> Result<()> {
    ensure!(
        source
            .children
            .get(&id)
            .is_some_and(|c| c.namespace_id == namespace
                && &c.child_workflow_id == workflow
                && c.child_run_id.is_none()),
        RecoveryError::InvalidIdentity {
            run: source.run_key,
            detail: "child initiation target mismatch"
        }
    );
    Ok(())
}

// Freeze the transfer-time decision in the existing seed. As on a
// pending workflow task, an empty deployment name denotes a bare build.
// Unpack it before authoring the start so it cannot become a deployment
// or be reselected after the parent's next completion
// (service/history/transfer_queue_active_task_executor.go:965-979,1740-1744 @ v1.32.0).
fn legacy_child_seed(
    source: &WorkflowState,
    event: &HistoryEventKind,
) -> Option<WorkflowVersioningInfo> {
    let legacy = LegacyInheritance::command(source, event.inherit_build_id());
    if legacy.build.is_none() && legacy.stamp.is_none() {
        return None;
    }
    Some(WorkflowVersioningInfo {
        deployment_version: legacy.build.map(|id| WorkerDeploymentVersionRef {
            deployment_name: String::new(),
            build_id: id.0,
        }),
        most_recent_worker_version_stamp: legacy.stamp,
        ..Default::default()
    })
}

/// The parent's assigned build in a seed, which [`legacy_child_seed`] stores as
/// a version without a deployment name.
fn bare_build(seed: &ChildStartSeed) -> Option<BuildId> {
    seed.versioning_info
        .as_ref()?
        .deployment_version
        .as_ref()
        .filter(|v| v.deployment_name.is_empty() && !v.build_id.is_empty())
        .map(|v| BuildId(v.build_id.clone()))
}

/// Whether an owner that runs 0.9.1 would start this child with a loss that
/// stays. It starts a child without the override that the parent chose, and it
/// takes a bare build for a deployment without a name. Either way the child
/// stays on the wrong version for good. And it copies the input, the header and
/// the memo into the child as it reads them, with altered text in the place of
/// metadata that isn't UTF-8. The child's worker could never decode them.
///
/// The flag `inherit_build_id` alone isn't a reason. The Go SDK sets it on each
/// child that uses its parent's task queue, and without an assigned build it
/// changes nothing, so nearly every child would wait for nothing. A worker's
/// stamp isn't a reason either. The child's state keeps it, and only its start
/// event lacks it. Nor are the summary and details that the parent set, because
/// they are only shown, and the parent's own event keeps them. An inherited
/// one-time override needs no look: 0.9.1 doesn't see a seed that holds one, so
/// it doesn't start the child.
fn start_loses_in_0_9_1(event: &HistoryEventKind, seed: &ChildStartSeed) -> Result<bool> {
    Ok(event.child_versioning_override().is_some()
        || bare_build(seed).is_some()
        || holds_binary_metadata(event)?)
}

/// The start of the child that `source` initiated at `event`, for the run that its seed in
/// `source` has chosen (`startWorkflow`,
/// `service/history/transfer_queue_active_task_executor.go:1674-1761 @ v1.32.0`).
///
/// `now` is when the child starts, and its timeouts and its cron schedule count from then.
/// A child that would replace a running workflow is started as if it was free to use the
/// ID, so whoever starts it ends that workflow first or refuses such a child. An event that
/// initiates no child, or a child that has started or has no seed, is an error.
pub fn child_start_request(
    source: &WorkflowState,
    event: &tokeira_kernel::HistoryEvent,
    now: OffsetDateTime,
) -> Result<StartRequest> {
    let initiating_event = event.event_id;
    let reuse_policy = event
        .kind
        .child_reuse_policy()
        .or_else(|| {
            source.outbound.as_ref().and_then(|outbound| {
                outbound
                    .legacy_child_policies
                    .get(&initiating_event)
                    .copied()
            })
        })
        .ok_or(RecoveryError::InvalidIdentity {
            run: source.run_key,
            detail: "child initiation reuse policy requires verified repair",
        })?;
    let (
        child_workflow_id,
        namespace_id,
        workflow_type,
        task_queue,
        input,
        header,
        memo,
        search_attributes,
        workflow_execution_timeout,
        workflow_run_timeout,
        workflow_task_timeout,
        retry_policy,
        cron_schedule,
        _priority,
    ) = match &event.kind {
        HistoryEventKind::StartChildWorkflowExecutionInitiatedV2 {
            child_workflow_id,
            namespace_id,
            workflow_type,
            task_queue,
            input,
            header,
            memo,
            search_attributes,
            workflow_execution_timeout,
            workflow_run_timeout,
            workflow_task_timeout,
            retry_policy,
            cron_schedule,
            priority,
            ..
        }
        | HistoryEventKind::StartChildWorkflowExecutionInitiated {
            child_workflow_id,
            namespace_id,
            workflow_type,
            task_queue,
            input,
            header,
            memo,
            search_attributes,
            workflow_execution_timeout,
            workflow_run_timeout,
            workflow_task_timeout,
            retry_policy,
            cron_schedule,
            priority,
            ..
        } => (
            child_workflow_id,
            *namespace_id,
            workflow_type,
            task_queue,
            input,
            header,
            memo,
            search_attributes,
            *workflow_execution_timeout,
            *workflow_run_timeout,
            *workflow_task_timeout,
            retry_policy,
            cron_schedule,
            priority,
        ),
        _ => {
            return Err(RecoveryError::InvalidIdentity {
                run: source.run_key,
                detail: "child initiation event kind mismatch",
            }
            .into());
        }
    };
    check_initiation(source, initiating_event, namespace_id, child_workflow_id)?;
    let seed = source
        .outbound
        .as_ref()
        .and_then(|metadata| metadata.child_seeds.get(&initiating_event))
        .ok_or(RecoveryError::InvalidIdentity {
            run: source.run_key,
            detail: "child seed is not committed",
        })?;
    let target = RunKey::derive(namespace_id, child_workflow_id, seed.child_run_id);
    let build_id = bare_build(seed);
    Ok(StartRequest {
        advice_policy: crate::runtime::continue_as_new_advice_policy(),
        run_key: target,
        namespace_id,
        workflow_id: child_workflow_id.clone(),
        run_id: seed.child_run_id,
        workflow_type: workflow_type.clone(),
        task_queue: task_queue.clone(),
        deployment: None,
        inherited_versioning_info: seed.versioning_info.clone().filter(|_| build_id.is_none()),
        build_id,
        versioning_override: event.kind.child_versioning_override().cloned(),
        // The child command has already been admitted. An unreachable
        // next occurrence at delivery means no delay (service/history/
        // transfer_queue_active_task_executor.go:1722, common/util.go:576,
        // common/backoff/cron.go:66-72 @ v1.32.0).
        workflow_start_delay: cron_schedule
            .as_ref()
            .filter(|schedule| !schedule.is_empty())
            .and_then(|schedule| {
                crate::schedule::cron_backoff_for_next_schedule(schedule, now, now)
            }),
        completion_callbacks: Vec::new(),
        // The summary and details that the parent's command set for this child
        // (startWorkflow in service/history/transfer_queue_active_task_executor.go
        // @ v1.32.0).
        user_metadata: event.user_metadata.clone(),
        links: Vec::new(),
        on_conflict_options: None,
        priority: seed.effective_priority.clone(),
        input: input.clone(),
        header: header.clone(),
        memo: memo.clone(),
        search_attributes: search_attributes.clone(),
        workflow_execution_timeout,
        workflow_run_timeout,
        workflow_task_timeout,
        retry_policy: retry_policy.clone(),
        conflict_policy: WorkflowIdConflictPolicy::Fail,
        reuse_policy: if reuse_policy == WorkflowIdReusePolicy::TerminateIfRunning {
            WorkflowIdReusePolicy::AllowDuplicate
        } else {
            reuse_policy
        },
        // Every start with a schedule names it as what began the run
        // (common/util.go:591-593 @ v1.32.0).
        initiator: cron_schedule
            .as_ref()
            .filter(|schedule| !schedule.is_empty())
            .map(|_| ContinueAsNewInitiator::CronSchedule),
        attempt: 1,
        continued_execution_run_id: None,
        // Every start but a successor's begins its own chain
        // (service/history/workflow/mutable_state_impl.go:2893-2904 @ v1.32.0).
        // A reset copies this event, so the parent knows the new run as this
        // child only if the event names it.
        first_execution_run_id: Some(seed.child_run_id),
        parent_run_key: Some(source.run_key),
        parent_workflow_id: Some(source.workflow_id.clone()),
        parent_run_id: Some(source.run_id),
        parent_namespace_id: Some(source.namespace_id),
        parent_namespace_name: seed.parent_namespace_name.clone(),
        parent_initiated_event_id: initiating_event,
        root_workflow_id: seed.root_workflow_id.clone(),
        root_run_id: seed.root_run_id,
        original_execution_run_id: None,
        continued_failure: None,
        last_completion_result: None,
        first_run_started_at: None,
        request: RequestContext {
            request_id: seed.request_id.clone(),
            // The server starts a child for its parent, so the started event names no
            // client (startWorkflow in
            // service/history/transfer_queue_active_task_executor.go:1697-1720 @ v1.32.0).
            caller_identity: None,
            principal: None,
            received_at: now,
        },
        now,
        client_cron_schedule: None,
        cron_schedule: cron_schedule.clone(),
        eager_execution_accepted: false,
        reserved_poller_identity: None,
    })
}
