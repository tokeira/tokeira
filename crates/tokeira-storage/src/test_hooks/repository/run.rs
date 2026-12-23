//! Run calls retain one outer boundary, including trait defaults and bulk operations.

use super::{
    super::{HeldAttempt, ResourceKey, StoreAccess, StoreFault, WriteDomain},
    HookedRepository, faults, outcomes,
    resources::{self, named},
};
use crate::{
    api::*,
    recovery_index::{RecoveryCursor, RecoveryPage},
    workflow_dispatch::{WorkflowDiscoveryRange, WorkflowDispatchPage, WorkflowDispatchPosition},
};
use anyhow::Result;
use async_trait::async_trait;
use std::collections::BTreeMap;
use time::OffsetDateTime;
use tokeira_kernel::{HistoryEvent, LoadedRun, Transition, WorkflowState};
use tokeira_types::{
    ExecutionRef, NamespaceId, QueueKey, RequestId, RunId, RunKey, ShardId, WorkflowId,
    WorkflowRuleRecord,
};
use uuid::Uuid;

#[async_trait]
impl<R: RunRepository + 'static> RunRepository for HookedRepository<R> {
    async fn witness_participants(
        &self,
        target: &super::super::RunWriteTarget,
    ) -> Option<Vec<RunKey>> {
        self.inner.witness_participants(target).await
    }

    async fn read_history_to_end(
        &self,
        run_key: RunKey,
        after_event_id: i64,
    ) -> Result<Vec<HistoryEvent>> {
        let call = self.call(
            "RunRepository",
            "read_history_to_end",
            StoreAccess::Read,
            vec![ResourceKey::Run(run_key)],
        )?;
        self.invoke(
            call,
            self.inner.read_history_to_end(run_key, after_event_id),
            outcomes::applied,
            faults::raw,
        )
        .await
    }

    async fn read_attributed_history_to_end(
        &self,
        run_key: RunKey,
        after_event_id: i64,
    ) -> Result<Vec<AttributedHistoryEvent>> {
        let call = self.call(
            "RunRepository",
            "read_attributed_history_to_end",
            StoreAccess::Read,
            vec![ResourceKey::Run(run_key)],
        )?;
        self.invoke(
            call,
            self.inner
                .read_attributed_history_to_end(run_key, after_event_id),
            outcomes::applied,
            faults::raw,
        )
        .await
    }

    async fn has_deployment_task_queue_pressure(
        &self,
        namespace_id: NamespaceId,
        version: &WorkerDeploymentVersionKey,
        task_queue: &VersionTaskQueue,
        rate_window_start: OffsetDateTime,
    ) -> Result<bool> {
        let call = self.call(
            "RunRepository",
            "has_deployment_task_queue_pressure",
            StoreAccess::Read,
            vec![
                ResourceKey::Namespace(namespace_id),
                named("worker-deployment-version", format!("{:?}", version)),
                named("version-task-queue", format!("{:?}", task_queue)),
            ],
        )?;
        self.invoke(
            call,
            self.inner.has_deployment_task_queue_pressure(
                namespace_id,
                version,
                task_queue,
                rate_window_start,
            ),
            outcomes::applied,
            faults::raw,
        )
        .await
    }

    fn commit_concurrency_ceiling(&self) -> Option<usize> {
        let call = self
            .call(
                "RunRepository",
                "commit_concurrency_ceiling",
                StoreAccess::Read,
                vec![named("repository", "runs")],
            )
            .expect("synchronous store hook requires a task scope");
        self.synchronous(call, || self.inner.commit_concurrency_ceiling())
    }

    async fn read_published_preparations(
        &self,
        home: tokeira_types::ShardId,
        bound: crate::ScanBound<uuid::Uuid>,
        after: Option<uuid::Uuid>,
        limit: usize,
    ) -> anyhow::Result<crate::OutboundPage<uuid::Uuid, crate::PreparationToken>> {
        let call = self.call(
            "RunRepository",
            "read_published_preparations",
            StoreAccess::Read,
            vec![ResourceKey::Shard(home)],
        )?;
        self.invoke(
            call,
            self.inner
                .read_published_preparations(home, bound, after, limit),
            outcomes::applied,
            faults::raw,
        )
        .await
    }

    async fn complete_run_preparation(
        &self,
        token: crate::PreparationToken,
        fence: crate::WriteFence,
    ) -> anyhow::Result<bool> {
        let call = self.call(
            "RunRepository",
            "complete_run_preparation",
            StoreAccess::Write(vec![WriteDomain::RunState]),
            resources::fenced(resources::token(&token), &fence),
        )?;
        self.invoke(
            call,
            self.inner.complete_run_preparation(token, fence),
            outcomes::validated,
            faults::raw,
        )
        .await
    }

    async fn commit_successor_fallback(
        &self,
        run: tokeira_types::RunKey,
        closing: tokeira_kernel::Transition,
        start: Box<tokeira_kernel::StartRequest>,
        fence: crate::WriteFence,
    ) -> anyhow::Result<crate::CommitResult> {
        let noop = closing.is_noop();
        let call = self.call(
            "RunRepository",
            "commit_successor_fallback",
            StoreAccess::Write(vec![WriteDomain::RunState, WriteDomain::Projections]),
            resources::fenced(
                {
                    let mut keys = vec![ResourceKey::Run(run)];
                    keys.extend(resources::transition(&closing));
                    keys.push(ResourceKey::Run(RunKey::derive(
                        start.namespace_id,
                        &start.workflow_id,
                        start.run_id,
                    )));
                    keys
                },
                &fence,
            ),
        )?;
        let call = call.writing(std::iter::once(run).filter(|_| !noop));
        self.invoke(
            call,
            self.inner
                .commit_successor_fallback(run, closing, start, fence),
            |result| outcomes::commit(result, noop),
            |fault| faults::commit(fault, "DSQL successor fallback serialization conflict"),
        )
        .await
    }

    async fn find_run_preparation(
        &self,
        request_key: &str,
    ) -> Result<Option<crate::PreparationToken>> {
        let call = self.call(
            "RunRepository",
            "find_run_preparation",
            StoreAccess::Read,
            vec![named("preparation-request", request_key)],
        )?;
        self.invoke(
            call,
            self.inner.find_run_preparation(request_key),
            outcomes::applied,
            faults::raw,
        )
        .await
    }

    async fn prepare_run_publication(
        &self,
        preparation: Box<crate::RunPreparation>,
        fence: WriteFence,
    ) -> Result<crate::PreparationToken> {
        let call = self.call(
            "RunRepository",
            "prepare_run_publication",
            StoreAccess::Write(vec![WriteDomain::RunState]),
            resources::fenced(resources::preparation(&preparation), &fence),
        )?;
        let call = call.writing([preparation.new_run.next_state.run_key]);
        self.invoke(
            call,
            self.inner.prepare_run_publication(preparation, fence),
            outcomes::applied,
            faults::raw,
        )
        .await
    }

    async fn publish_prepared_run(
        &self,
        token: crate::PreparationToken,
        fence: WriteFence,
    ) -> Result<crate::PublicationResult> {
        // dsql/run_repository/preparation/publish.rs:127 propagates SQLx errors;
        // its typed conflicts describe validation, not SQLSTATE 40001.
        let call = self.call(
            "RunRepository",
            "publish_prepared_run",
            StoreAccess::Write(vec![WriteDomain::RunState, WriteDomain::Projections]),
            resources::fenced(resources::token(&token), &fence),
        )?;
        // Resolve only identity metadata before parking. The backend still validates
        // the original token/base when selected; this read grants no authority.
        let participants = self
            .inner
            .witness_participants(&super::super::RunWriteTarget::Publication(token.clone()))
            .await;
        let known = participants.is_some();
        let mut call = call.writing(participants.unwrap_or_default());
        call.participants_known = known;
        self.invoke(
            call,
            self.inner.publish_prepared_run(token, fence),
            outcomes::publication,
            faults::raw,
        )
        .await
    }

    async fn abandon_prepared_run(
        &self,
        token: crate::PreparationToken,
        fence: WriteFence,
    ) -> Result<bool> {
        let call = self.call(
            "RunRepository",
            "abandon_prepared_run",
            StoreAccess::Write(vec![WriteDomain::RunState]),
            resources::fenced(resources::token(&token), &fence),
        )?;
        self.invoke(
            call,
            self.inner.abandon_prepared_run(token, fence),
            outcomes::validated,
            faults::raw,
        )
        .await
    }

    async fn read_operation_page(
        &self,
        home: tokeira_types::ShardId,
        kind: tokeira_kernel::OperationKind,
        bound: crate::ScanBound<tokeira_kernel::OperationKey>,
        after: Option<tokeira_kernel::OperationKey>,
        limit: usize,
    ) -> anyhow::Result<crate::OutboundPage<tokeira_kernel::OperationKey, crate::OperationRow>>
    {
        let call = self.call(
            "RunRepository",
            "read_operation_page",
            StoreAccess::Read,
            vec![ResourceKey::Shard(home)],
        )?;
        self.invoke(
            call,
            self.inner
                .read_operation_page(home, kind, bound, after, limit),
            outcomes::applied,
            faults::raw,
        )
        .await
    }

    async fn read_intent_page(
        &self,
        home: tokeira_types::ShardId,
        bound: crate::ScanBound<crate::IntentKey>,
        after: Option<crate::IntentKey>,
        limit: usize,
    ) -> anyhow::Result<crate::OutboundPage<crate::IntentKey, crate::IntentDescriptor>> {
        let call = self.call(
            "RunRepository",
            "read_intent_page",
            StoreAccess::Read,
            vec![ResourceKey::Shard(home)],
        )?;
        self.invoke(
            call,
            self.inner.read_intent_page(home, bound, after, limit),
            outcomes::applied,
            faults::raw,
        )
        .await
    }

    async fn load_intent(&self, key: crate::IntentKey) -> anyhow::Result<Option<crate::IntentRow>> {
        let call = self.call(
            "RunRepository",
            "load_intent",
            StoreAccess::Read,
            resources::intent(key),
        )?;
        self.invoke(
            call,
            self.inner.load_intent(key),
            outcomes::applied,
            faults::raw,
        )
        .await
    }

    async fn reconcile_outbound_run(
        &self,
        home: tokeira_types::ShardId,
        run: tokeira_types::RunKey,
        fence: crate::WriteFence,
    ) -> anyhow::Result<()> {
        let call = self.call(
            "RunRepository",
            "reconcile_outbound_run",
            StoreAccess::Write(vec![WriteDomain::RunState]),
            resources::fenced(
                {
                    let mut keys = vec![ResourceKey::Run(run)];
                    keys.push(ResourceKey::Shard(home));
                    keys
                },
                &fence,
            ),
        )?;
        self.invoke(
            call,
            self.inner.reconcile_outbound_run(home, run, fence),
            outcomes::applied,
            faults::raw,
        )
        .await
    }

    async fn expand_close_batch(
        &self,
        key: crate::IntentKey,
        fence: crate::WriteFence,
    ) -> anyhow::Result<bool> {
        let call = self.call(
            "RunRepository",
            "expand_close_batch",
            StoreAccess::Write(vec![WriteDomain::RunState]),
            resources::fenced(resources::intent(key), &fence),
        )?;
        self.invoke(
            call,
            self.inner.expand_close_batch(key, fence),
            outcomes::changed,
            faults::raw,
        )
        .await
    }

    async fn retire_intent(
        &self,
        proof: crate::IntentRetirement,
        fence: crate::WriteFence,
    ) -> anyhow::Result<bool> {
        let call = self.call(
            "RunRepository",
            "retire_intent",
            StoreAccess::Write(vec![WriteDomain::RunState]),
            resources::fenced(resources::intent(proof.key), &fence),
        )?;
        self.invoke(
            call,
            self.inner.retire_intent(proof, fence),
            outcomes::changed,
            faults::raw,
        )
        .await
    }

    async fn load_outbound_source(
        &self,
        run: tokeira_types::RunKey,
    ) -> anyhow::Result<tokeira_kernel::LoadedRun> {
        let call = self.call(
            "RunRepository",
            "load_outbound_source",
            StoreAccess::Read,
            vec![ResourceKey::Run(run)],
        )?;
        self.invoke(
            call,
            self.inner.load_outbound_source(run),
            |loaded| outcomes::loaded(loaded, run),
            faults::raw,
        )
        .await
    }

    async fn commit_outbound_transition(
        &self,
        run: tokeira_types::RunKey,
        transition: tokeira_kernel::Transition,
        guard: crate::DeliveryGuard,
        source_fence: crate::WriteFence,
        fence: crate::WriteFence,
    ) -> anyhow::Result<crate::CommitResult> {
        let noop = transition.is_noop();
        let call = self.call(
            "RunRepository",
            "commit_outbound_transition",
            StoreAccess::Write(vec![WriteDomain::RunState, WriteDomain::Projections]),
            resources::fenced(
                {
                    let mut keys = vec![ResourceKey::Run(run)];
                    keys.extend(resources::transition(&transition));
                    keys.extend(resources::guard(guard));
                    resources::fenced(keys, &source_fence)
                },
                &fence,
            ),
        )?;
        let call = call.writing(std::iter::once(run).filter(|_| !noop));
        self.invoke(
            call,
            self.inner
                .commit_outbound_transition(run, transition, guard, source_fence, fence),
            |result| outcomes::commit(result, noop),
            |fault| {
                faults::commit(
                    fault,
                    if noop {
                        "DSQL serialization conflict validating outbound observation"
                    } else {
                        "DSQL serialization conflict"
                    },
                )
            },
        )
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
        let call = self.call(
            "RunRepository",
            "commit_transition_pair",
            StoreAccess::Write(vec![WriteDomain::RunState, WriteDomain::Projections]),
            resources::fenced(
                {
                    let mut keys = vec![
                        ResourceKey::Run(run_key),
                        ResourceKey::Run(successor_run_key),
                    ];
                    keys.extend(resources::transition(&closing));
                    keys.extend(resources::transition(&successor));
                    keys
                },
                &fence,
            ),
        )?;
        let call = call.writing([run_key, successor_run_key]);
        self.invoke(
            call,
            self.inner.commit_transition_pair(
                run_key,
                closing,
                successor_run_key,
                successor,
                fence,
            ),
            outcomes::pair,
            faults::pair,
        )
        .await
    }

    async fn commit_outbound_transition_pair(
        &self,
        run_key: RunKey,
        closing: Transition,
        successor_run_key: RunKey,
        successor: Transition,
        guard: crate::DeliveryGuard,
        source_fence: WriteFence,
        fence: WriteFence,
    ) -> Result<PairCommitResult> {
        let call = self.call(
            "RunRepository",
            "commit_outbound_transition_pair",
            StoreAccess::Write(vec![WriteDomain::RunState, WriteDomain::Projections]),
            resources::fenced(
                {
                    let mut keys = vec![
                        ResourceKey::Run(run_key),
                        ResourceKey::Run(successor_run_key),
                    ];
                    keys.extend(resources::transition(&closing));
                    keys.extend(resources::transition(&successor));
                    keys.extend(resources::guard(guard));
                    resources::fenced(keys, &source_fence)
                },
                &fence,
            ),
        )?;
        let call = call.writing([run_key, successor_run_key]);
        self.invoke(
            call,
            self.inner.commit_outbound_transition_pair(
                run_key,
                closing,
                successor_run_key,
                successor,
                guard,
                source_fence,
                fence,
            ),
            outcomes::pair,
            faults::pair,
        )
        .await
    }

    fn placement_ready(&self) -> bool {
        let call = self
            .call(
                "RunRepository",
                "placement_ready",
                StoreAccess::Read,
                vec![named("repository", "runs")],
            )
            .expect("synchronous store hook requires a task scope");
        self.synchronous(call, || self.inner.placement_ready())
    }

    fn recovery_is_empty(&self) -> bool {
        let call = self
            .call(
                "RunRepository",
                "recovery_is_empty",
                StoreAccess::Read,
                vec![named("repository", "runs")],
            )
            .expect("synchronous store hook requires a task scope");
        self.synchronous(call, || self.inner.recovery_is_empty())
    }

    fn outbound_ready(&self) -> bool {
        let call = self
            .call(
                "RunRepository",
                "outbound_ready",
                StoreAccess::Read,
                vec![named("repository", "runs")],
            )
            .expect("synchronous store hook requires a task scope");
        self.synchronous(call, || self.inner.outbound_ready())
    }

    async fn ensure_outbound_prepared(&self) -> Result<()> {
        let call = self.call(
            "RunRepository",
            "ensure_outbound_prepared",
            StoreAccess::Write(vec![WriteDomain::RunState]),
            vec![named("repository", "runs")],
        )?;
        self.invoke(
            call,
            self.inner.ensure_outbound_prepared(),
            outcomes::applied,
            faults::raw,
        )
        .await
    }

    async fn outbound_upgrade_status(
        &self,
    ) -> Result<crate::outbound_upgrade::OutboundUpgradeStatus> {
        let call = self.call(
            "RunRepository",
            "outbound_upgrade_status",
            StoreAccess::Read,
            vec![named("repository", "runs")],
        )?;
        self.invoke(
            call,
            self.inner.outbound_upgrade_status(),
            outcomes::applied,
            faults::raw,
        )
        .await
    }

    async fn read_outbound_upgrade_run(
        &self,
        after: Option<RunKey>,
    ) -> Result<Option<WorkflowState>> {
        let call = self.call(
            "RunRepository",
            "read_outbound_upgrade_run",
            StoreAccess::Read,
            vec![named("repository", "runs")],
        )?;
        self.invoke(
            call,
            self.inner.read_outbound_upgrade_run(after),
            outcomes::applied,
            faults::raw,
        )
        .await
    }

    async fn commit_outbound_upgrade_page(
        &self,
        expected: Option<crate::outbound_upgrade::OutboundUpgradeProgress>,
        next: crate::outbound_upgrade::OutboundUpgradeProgress,
        write: Option<crate::outbound_upgrade::OutboundUpgradeWrite>,
    ) -> Result<()> {
        // validate_write (outbound_upgrade.rs:257–284) permits a changed
        // state only for the legacy-to-current sequence advance. Derive that
        // receipt from the submitted image; a follow-up load could see a later
        // page. Encoding errors still belong to the actual backend call.
        let applied_run = write.as_ref().and_then(|write| {
            crate::outbound_upgrade::outbound_source_digest(&write.state)
                .ok()
                .filter(|digest| digest != &write.expected_digest)
                .map(|_| super::super::AppliedRun {
                    run: write.state.run_key,
                    transition_seq: write.state.transition_seq,
                })
        });
        let call = self.call(
            "RunRepository",
            "commit_outbound_upgrade_page",
            StoreAccess::Write(vec![WriteDomain::RunState]),
            {
                let mut keys = vec![named("repository", "runs")];
                if let Some(write) = &write {
                    keys.extend(resources::state(&write.state));
                }
                keys
            },
        )?;
        let call = call.writing(applied_run.as_ref().map(|run| run.run));
        self.invoke(
            call,
            self.inner
                .commit_outbound_upgrade_page(expected, next, write),
            |result| {
                let mut completion = outcomes::applied(result);
                completion.applied_runs.extend(applied_run);
                completion
            },
            faults::raw,
        )
        .await
    }

    async fn prepare_placement_page(&self) -> Result<crate::PlacementPage> {
        let call = self.call(
            "RunRepository",
            "prepare_placement_page",
            StoreAccess::Write(vec![WriteDomain::RunState]),
            vec![named("repository", "runs")],
        )?;
        self.invoke(
            call,
            self.inner.prepare_placement_page(),
            outcomes::placement,
            faults::placement,
        )
        .await
    }

    async fn resolve_execution(&self, execution: &ExecutionRef) -> Result<Option<RunKey>> {
        let call = self.call(
            "RunRepository",
            "resolve_execution",
            StoreAccess::Read,
            resources::execution(execution),
        )?;
        self.invoke(
            call,
            self.inner.resolve_execution(execution),
            outcomes::applied,
            faults::raw,
        )
        .await
    }

    async fn find_latest_run(
        &self,
        namespace_id: NamespaceId,
        workflow_id: &WorkflowId,
    ) -> Result<Option<RunKey>> {
        let call = self.call(
            "RunRepository",
            "find_latest_run",
            StoreAccess::Read,
            resources::workflow(namespace_id, workflow_id),
        )?;
        self.invoke(
            call,
            self.inner.find_latest_run(namespace_id, workflow_id),
            outcomes::applied,
            faults::raw,
        )
        .await
    }

    async fn lookup_run(
        &self,
        namespace_id: NamespaceId,
        workflow_id: &WorkflowId,
        run_id: Option<RunId>,
    ) -> Result<Option<RunLookup>> {
        let call = self.call(
            "RunRepository",
            "lookup_run",
            StoreAccess::Read,
            resources::execution(&ExecutionRef {
                namespace_id,
                workflow_id: workflow_id.clone(),
                run_id,
            }),
        )?;
        self.invoke(
            call,
            self.inner.lookup_run(namespace_id, workflow_id, run_id),
            outcomes::applied,
            faults::raw,
        )
        .await
    }

    async fn list_runs_for_namespace(&self, namespace_id: NamespaceId) -> Result<Vec<RunKey>> {
        let call = self.call(
            "RunRepository",
            "list_runs_for_namespace",
            StoreAccess::Read,
            vec![ResourceKey::Namespace(namespace_id)],
        )?;
        self.invoke(
            call,
            self.inner.list_runs_for_namespace(namespace_id),
            outcomes::applied,
            faults::raw,
        )
        .await
    }

    async fn load_run(&self, run_key: RunKey) -> Result<LoadedRun> {
        let call = self.call(
            "RunRepository",
            "load_run",
            StoreAccess::Read,
            vec![ResourceKey::Run(run_key)],
        )?;
        self.invoke(
            call,
            self.inner.load_run(run_key),
            |loaded| outcomes::loaded(loaded, run_key),
            faults::raw,
        )
        .await
    }

    async fn validate_activity_start_observation(
        &self,
        observed: &WorkflowState,
        activity_id: &str,
        home: ShardId,
        fence: WriteFence,
    ) -> Result<bool> {
        let call = self.call(
            "RunRepository",
            "validate_activity_start_observation",
            StoreAccess::Read,
            resources::fenced(
                vec![
                    ResourceKey::Run(observed.run_key),
                    ResourceKey::Shard(home),
                    named("activity", activity_id),
                ],
                &fence,
            ),
        )?;
        self.invoke(
            call,
            self.inner
                .validate_activity_start_observation(observed, activity_id, home, fence),
            outcomes::validated,
            faults::activity_start_observation,
        )
        .await
    }

    async fn load_run_with_stats(&self, run_key: RunKey) -> Result<(LoadedRun, RunHistoryStats)> {
        let call = self.call(
            "RunRepository",
            "load_run_with_stats",
            StoreAccess::Read,
            vec![ResourceKey::Run(run_key)],
        )?;
        self.invoke(
            call,
            self.inner.load_run_with_stats(run_key),
            |(loaded, _)| outcomes::loaded(loaded, run_key),
            faults::raw,
        )
        .await
    }

    async fn read_history(
        &self,
        run_key: RunKey,
        after_event_id: i64,
        limit: usize,
    ) -> Result<Vec<HistoryEvent>> {
        let call = self.call(
            "RunRepository",
            "read_history",
            StoreAccess::Read,
            vec![ResourceKey::Run(run_key)],
        )?;
        self.invoke(
            call,
            self.inner.read_history(run_key, after_event_id, limit),
            outcomes::applied,
            faults::raw,
        )
        .await
    }

    async fn history_event_sequence(
        &self,
        run_key: RunKey,
        event_id: i64,
    ) -> Result<Option<tokeira_types::TransitionSeq>> {
        let call = self.call(
            "RunRepository",
            "history_event_sequence",
            StoreAccess::Read,
            vec![ResourceKey::Run(run_key)],
        )?;
        self.invoke(
            call,
            self.inner.history_event_sequence(run_key, event_id),
            outcomes::applied,
            faults::raw,
        )
        .await
    }

    async fn read_history_event(
        &self,
        run_key: RunKey,
        event_id: i64,
    ) -> Result<Option<HistoryEvent>> {
        let call = self.call(
            "RunRepository",
            "read_history_event",
            StoreAccess::Read,
            vec![ResourceKey::Run(run_key)],
        )?;
        self.invoke(
            call,
            self.inner.read_history_event(run_key, event_id),
            outcomes::applied,
            faults::raw,
        )
        .await
    }

    async fn read_history_batch(
        &self,
        run_key: RunKey,
        event_id: i64,
    ) -> Result<Vec<HistoryEvent>> {
        let call = self.call(
            "RunRepository",
            "read_history_batch",
            StoreAccess::Read,
            vec![ResourceKey::Run(run_key)],
        )?;
        self.invoke(
            call,
            self.inner.read_history_batch(run_key, event_id),
            outcomes::applied,
            faults::raw,
        )
        .await
    }

    async fn read_attributed_history(
        &self,
        run_key: RunKey,
        after_event_id: i64,
        limit: usize,
    ) -> Result<Vec<AttributedHistoryEvent>> {
        let call = self.call(
            "RunRepository",
            "read_attributed_history",
            StoreAccess::Read,
            vec![ResourceKey::Run(run_key)],
        )?;
        self.invoke(
            call,
            self.inner
                .read_attributed_history(run_key, after_event_id, limit),
            outcomes::applied,
            faults::raw,
        )
        .await
    }

    async fn lookup_request_dedupe(
        &self,
        execution: &ExecutionRef,
        request_id: &RequestId,
    ) -> Result<Option<RequestRecord>> {
        let call = self.call(
            "RunRepository",
            "lookup_request_dedupe",
            StoreAccess::Read,
            resources::execution(execution),
        )?;
        self.invoke(
            call,
            self.inner.lookup_request_dedupe(execution, request_id),
            outcomes::dedupe,
            faults::raw,
        )
        .await
    }

    async fn read_transition_audit(&self, run_key: RunKey) -> Result<Vec<TransitionAuditRecord>> {
        let call = self.call(
            "RunRepository",
            "read_transition_audit",
            StoreAccess::Read,
            vec![ResourceKey::Run(run_key)],
        )?;
        self.invoke(
            call,
            self.inner.read_transition_audit(run_key),
            outcomes::applied,
            faults::raw,
        )
        .await
    }

    async fn has_open_pinned_workflows(
        &self,
        namespace_id: NamespaceId,
        version: &WorkerDeploymentVersionKey,
    ) -> Result<bool> {
        let call = self.call(
            "RunRepository",
            "has_open_pinned_workflows",
            StoreAccess::Read,
            vec![
                ResourceKey::Namespace(namespace_id),
                named("worker-deployment-version", format!("{:?}", version)),
            ],
        )?;
        self.invoke(
            call,
            self.inner.has_open_pinned_workflows(namespace_id, version),
            outcomes::applied,
            faults::raw,
        )
        .await
    }

    async fn create_workflow_rule(
        &self,
        namespace_id: NamespaceId,
        rule: WorkflowRuleRecord,
        max_rules: usize,
    ) -> Result<WorkflowRuleCreateResult> {
        let call = self.call(
            "RunRepository",
            "create_workflow_rule",
            StoreAccess::Write(vec![WriteDomain::ControlPlane]),
            vec![
                ResourceKey::Namespace(namespace_id),
                named("workflow-rule", &rule.id),
            ],
        )?;
        self.invoke(
            call,
            self.inner
                .create_workflow_rule(namespace_id, rule, max_rules),
            outcomes::create_rule,
            faults::raw,
        )
        .await
    }

    async fn get_workflow_rule(
        &self,
        namespace_id: NamespaceId,
        rule_id: &str,
    ) -> Result<Option<WorkflowRuleRecord>> {
        let call = self.call(
            "RunRepository",
            "get_workflow_rule",
            StoreAccess::Read,
            vec![
                ResourceKey::Namespace(namespace_id),
                named("workflow-rule", rule_id),
            ],
        )?;
        self.invoke(
            call,
            self.inner.get_workflow_rule(namespace_id, rule_id),
            outcomes::applied,
            faults::raw,
        )
        .await
    }

    async fn delete_workflow_rule(
        &self,
        namespace_id: NamespaceId,
        rule_id: &str,
    ) -> Result<WorkflowRuleDeleteResult> {
        let call = self.call(
            "RunRepository",
            "delete_workflow_rule",
            StoreAccess::Write(vec![WriteDomain::ControlPlane]),
            vec![
                ResourceKey::Namespace(namespace_id),
                named("workflow-rule", rule_id),
            ],
        )?;
        self.invoke(
            call,
            self.inner.delete_workflow_rule(namespace_id, rule_id),
            outcomes::delete_rule,
            faults::raw,
        )
        .await
    }

    async fn list_workflow_rules(
        &self,
        namespace_id: NamespaceId,
    ) -> Result<Vec<WorkflowRuleRecord>> {
        let call = self.call(
            "RunRepository",
            "list_workflow_rules",
            StoreAccess::Read,
            vec![ResourceKey::Namespace(namespace_id)],
        )?;
        self.invoke(
            call,
            self.inner.list_workflow_rules(namespace_id),
            outcomes::applied,
            faults::raw,
        )
        .await
    }

    async fn commit_transition(
        &self,
        run_key: RunKey,
        transition: Transition,
        fence: WriteFence,
    ) -> Result<CommitResult> {
        let noop = transition.is_noop();
        let inner = self.inner.clone();
        let held_transition = transition.clone();
        let held_fence = fence.clone();
        let held = HeldAttempt::new(async move {
            let result = inner
                .commit_transition(run_key, held_transition, held_fence)
                .await;
            let mut completion = match &result {
                Ok(result) => outcomes::commit(result, noop),
                Err(error) => outcomes::error(error),
            };
            completion.fault = Some(StoreFault::LateLanding);
            completion.returned_error = result.err().map(|error| format!("{error:#}"));
            completion
        });
        let call = self.call(
            "RunRepository",
            "commit_transition",
            StoreAccess::Write(vec![WriteDomain::RunState, WriteDomain::Projections]),
            resources::fenced(
                {
                    let mut keys = vec![ResourceKey::Run(run_key)];
                    keys.extend(resources::transition(&transition));
                    keys
                },
                &fence,
            ),
        )?;
        let call = call.writing(std::iter::once(run_key).filter(|_| !noop));
        self.invoke_optimistic(
            call,
            self.inner.commit_transition(run_key, transition, fence),
            |result| outcomes::commit(result, noop),
            |fault| {
                faults::commit(
                    fault,
                    if noop {
                        "DSQL serialization conflict validating outbound observation"
                    } else {
                        "DSQL serialization conflict"
                    },
                )
            },
            held,
        )
        .await
    }

    async fn commit_transition_for_bundle(
        &self,
        run_key: RunKey,
        execution_home_bundle: ShardId,
        transition: Transition,
        fence: WriteFence,
    ) -> Result<CommitResult> {
        let noop = transition.is_noop();
        let inner = self.inner.clone();
        let held_transition = transition.clone();
        let held_fence = fence.clone();
        let held = HeldAttempt::new(async move {
            let result = inner
                .commit_transition_for_bundle(
                    run_key,
                    execution_home_bundle,
                    held_transition,
                    held_fence,
                )
                .await;
            let mut completion = match &result {
                Ok(result) => outcomes::commit(result, noop),
                Err(error) => outcomes::error(error),
            };
            completion.fault = Some(StoreFault::LateLanding);
            completion.returned_error = result.err().map(|error| format!("{error:#}"));
            completion
        });
        let call = self.call(
            "RunRepository",
            "commit_transition_for_bundle",
            StoreAccess::Write(vec![WriteDomain::RunState, WriteDomain::Projections]),
            resources::fenced(
                {
                    let mut keys = vec![ResourceKey::Run(run_key)];
                    keys.extend(resources::transition(&transition));
                    keys.push(ResourceKey::Shard(execution_home_bundle));
                    keys
                },
                &fence,
            ),
        )?;
        let call = call.writing(std::iter::once(run_key).filter(|_| !noop));
        self.invoke_optimistic(
            call,
            self.inner.commit_transition_for_bundle(
                run_key,
                execution_home_bundle,
                transition,
                fence,
            ),
            |result| outcomes::commit(result, noop),
            |fault| {
                faults::commit(
                    fault,
                    if noop {
                        "DSQL serialization conflict validating outbound observation"
                    } else {
                        "DSQL serialization conflict"
                    },
                )
            },
            held,
        )
        .await
    }

    async fn delete_run_for_bundle(
        &self,
        run_key: RunKey,
        execution_home_bundle: ShardId,
        request: DeleteRunRequest,
        fence: WriteFence,
    ) -> Result<DeleteRunResult> {
        let call = self.call(
            "RunRepository",
            "delete_run_for_bundle",
            StoreAccess::Write(vec![WriteDomain::RunState, WriteDomain::Projections]),
            resources::fenced(
                {
                    let mut keys = vec![ResourceKey::Run(run_key)];
                    keys.push(ResourceKey::Shard(execution_home_bundle));
                    keys
                },
                &fence,
            ),
        )?;
        self.invoke(
            call,
            self.inner
                .delete_run_for_bundle(run_key, execution_home_bundle, request, fence),
            outcomes::delete,
            faults::delete,
        )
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
        let call = self.call(
            "RunRepository",
            "materialize_reset_successor",
            StoreAccess::Write(vec![WriteDomain::RunState, WriteDomain::Projections]),
            resources::fenced(
                {
                    let mut keys = vec![
                        ResourceKey::Run(base_run_key),
                        named("successor-run-id", successor_run_id.0),
                    ];
                    keys.extend(expected_current.map(ResourceKey::Run));
                    keys
                },
                &fence,
            ),
        )?;
        // Resolve only identity metadata before parking. The backend still validates
        // the original token/base when selected; this read grants no authority.
        let participants = self
            .inner
            .witness_participants(&super::super::RunWriteTarget::Reset {
                base: base_run_key,
                successor: successor_run_id,
            })
            .await;
        let known = participants.is_some();
        let mut call = call.writing(participants.unwrap_or_default());
        call.participants_known = known;
        self.invoke(
            call,
            async {
                let (result, images) =
                    super::super::observe_reads(self.inner.materialize_reset_successor(
                        base_run_key,
                        fork_event_id,
                        successor_run_id,
                        expected_current,
                        fence,
                    ))
                    .await;
                result.map(|()| images)
            },
            |images| {
                let mut receipt = outcomes::applied(images);
                receipt.applied_runs = images
                    .iter()
                    .filter_map(|image| {
                        image
                            .transition_seq
                            .map(|transition_seq| super::super::AppliedRun {
                                run: image.run,
                                transition_seq,
                            })
                    })
                    .collect();
                receipt
            },
            faults::raw,
        )
        .await
        .map(|_| ())
    }

    async fn abandon_materialization(&self, run_key: RunKey, fence: WriteFence) -> Result<()> {
        let call = self.call(
            "RunRepository",
            "abandon_materialization",
            StoreAccess::Write(vec![WriteDomain::RunState]),
            resources::fenced(vec![ResourceKey::Run(run_key)], &fence),
        )?;
        self.invoke(
            call,
            self.inner.abandon_materialization(run_key, fence),
            outcomes::applied,
            faults::raw,
        )
        .await
    }

    async fn purge_run(&self, run_key: RunKey) -> Result<()> {
        let call = self.call(
            "RunRepository",
            "purge_run",
            StoreAccess::Write(vec![WriteDomain::RunState]),
            vec![ResourceKey::Run(run_key)],
        )?;
        self.invoke(
            call,
            self.inner.purge_run(run_key),
            outcomes::applied,
            faults::raw,
        )
        .await
    }

    async fn list_run_bulk_writes(
        &self,
        shard_id: ShardId,
        after: Option<RunKey>,
        limit: usize,
    ) -> Result<Vec<RunBulkWrite>> {
        let call = self.call(
            "RunRepository",
            "list_run_bulk_writes",
            StoreAccess::Read,
            vec![ResourceKey::Shard(shard_id)],
        )?;
        self.invoke(
            call,
            self.inner.list_run_bulk_writes(shard_id, after, limit),
            outcomes::applied,
            faults::raw,
        )
        .await
    }

    async fn list_dispatchable_workflow_tasks(
        &self,
        queue: &QueueKey,
        limit: usize,
    ) -> Result<Vec<DispatchableWorkflowTask>> {
        let call = self.call(
            "RunRepository",
            "list_dispatchable_workflow_tasks",
            StoreAccess::Read,
            vec![ResourceKey::Queue(queue.clone())],
        )?;
        self.invoke(
            call,
            self.inner.list_dispatchable_workflow_tasks(queue, limit),
            outcomes::applied,
            faults::raw,
        )
        .await
    }

    async fn reconcile_workflow_dispatch_run(
        &self,
        home: ShardId,
        run_key: RunKey,
        fence: WriteFence,
    ) -> Result<()> {
        let call = self.call(
            "RunRepository",
            "reconcile_workflow_dispatch_run",
            StoreAccess::Write(vec![WriteDomain::RunState]),
            resources::fenced(
                {
                    let mut keys = vec![ResourceKey::Run(run_key)];
                    keys.push(ResourceKey::Shard(home));
                    keys
                },
                &fence,
            ),
        )?;
        self.invoke(
            call,
            self.inner
                .reconcile_workflow_dispatch_run(home, run_key, fence),
            outcomes::applied,
            faults::workflow_repair,
        )
        .await
    }

    async fn reconcile_activity_dispatch_page(
        &self,
        home: ShardId,
        run_key: RunKey,
        after: Option<crate::ActivityRepairCursor>,
        fence: WriteFence,
    ) -> Result<crate::ActivityRepairPage> {
        let call = self.call(
            "RunRepository",
            "reconcile_activity_dispatch_page",
            StoreAccess::Write(vec![WriteDomain::RunState]),
            resources::fenced(
                {
                    let mut keys = vec![ResourceKey::Run(run_key)];
                    keys.push(ResourceKey::Shard(home));
                    keys
                },
                &fence,
            ),
        )?;
        self.invoke(
            call,
            self.inner
                .reconcile_activity_dispatch_page(home, run_key, after, fence),
            outcomes::applied,
            faults::activity_repair,
        )
        .await
    }

    async fn list_activity_dispatch_page(
        &self,
        range: &crate::ActivityDiscoveryRange,
        cutoff: time::OffsetDateTime,
        after: Option<crate::ActivityDispatchPosition>,
        limit: std::num::NonZeroU32,
    ) -> Result<crate::ActivityDispatchPage> {
        let call = self.call(
            "RunRepository",
            "list_activity_dispatch_page",
            StoreAccess::Read,
            vec![
                ResourceKey::Namespace(range.namespace_id),
                named("queue-family", &range.queue_name.0),
            ],
        )?;
        self.invoke(
            call,
            self.inner
                .list_activity_dispatch_page(range, cutoff, after, limit),
            outcomes::applied,
            faults::raw,
        )
        .await
    }

    async fn list_activity_dispatch_home_page(
        &self,
        home: tokeira_types::ShardId,
        after: Option<crate::ActivityHomePosition>,
        limit: std::num::NonZeroU32,
    ) -> Result<crate::ActivityHomePage> {
        let call = self.call(
            "RunRepository",
            "list_activity_dispatch_home_page",
            StoreAccess::Read,
            vec![ResourceKey::Shard(home)],
        )?;
        self.invoke(
            call,
            self.inner
                .list_activity_dispatch_home_page(home, after, limit),
            outcomes::applied,
            faults::raw,
        )
        .await
    }

    async fn list_workflow_dispatch_page(
        &self,
        range: &WorkflowDiscoveryRange,
        after: Option<WorkflowDispatchPosition>,
        limit: std::num::NonZeroU32,
    ) -> Result<WorkflowDispatchPage> {
        let call = self.call(
            "RunRepository",
            "list_workflow_dispatch_page",
            StoreAccess::Read,
            vec![
                ResourceKey::Namespace(range.namespace_id),
                named("queue-family", &range.queue_name.0),
            ],
        )?;
        self.invoke(
            call,
            self.inner.list_workflow_dispatch_page(range, after, limit),
            outcomes::applied,
            faults::raw,
        )
        .await
    }

    async fn list_workflow_dispatch_for_home(
        &self,
        home: ShardId,
        after: Option<RunKey>,
        limit: std::num::NonZeroU32,
    ) -> Result<Vec<RunKey>> {
        let call = self.call(
            "RunRepository",
            "list_workflow_dispatch_for_home",
            StoreAccess::Read,
            vec![ResourceKey::Shard(home)],
        )?;
        self.invoke(
            call,
            self.inner
                .list_workflow_dispatch_for_home(home, after, limit),
            outcomes::applied,
            faults::raw,
        )
        .await
    }

    async fn list_sticky_workflow_dispatch(
        &self,
        home: ShardId,
        after: Option<RunKey>,
        limit: std::num::NonZeroU32,
    ) -> Result<crate::StickyWorkflowDispatchPage> {
        let call = self.call(
            "RunRepository",
            "list_sticky_workflow_dispatch",
            StoreAccess::Read,
            vec![ResourceKey::Shard(home)],
        )?;
        self.invoke(
            call,
            self.inner.list_sticky_workflow_dispatch(home, after, limit),
            outcomes::applied,
            faults::raw,
        )
        .await
    }

    async fn list_due_dispatchable_activity_tasks(
        &self,
        queue: &QueueKey,
        now: OffsetDateTime,
        limit: usize,
    ) -> Result<Vec<DispatchableActivityTask>> {
        let call = self.call(
            "RunRepository",
            "list_due_dispatchable_activity_tasks",
            StoreAccess::Read,
            vec![ResourceKey::Queue(queue.clone())],
        )?;
        self.invoke(
            call,
            self.inner
                .list_due_dispatchable_activity_tasks(queue, now, limit),
            outcomes::applied,
            faults::raw,
        )
        .await
    }

    async fn list_all_dispatchable_activity_tasks(
        &self,
        queue: &QueueKey,
        limit: usize,
    ) -> Result<Vec<DispatchableActivityTask>> {
        let call = self.call(
            "RunRepository",
            "list_all_dispatchable_activity_tasks",
            StoreAccess::Read,
            vec![ResourceKey::Queue(queue.clone())],
        )?;
        self.invoke(
            call,
            self.inner
                .list_all_dispatchable_activity_tasks(queue, limit),
            outcomes::applied,
            faults::raw,
        )
        .await
    }

    async fn delete_activity_dispatch_if_matches(
        &self,
        candidate: &ActivityDispatchIdentity,
    ) -> Result<bool> {
        let call = self.call(
            "RunRepository",
            "delete_activity_dispatch_if_matches",
            StoreAccess::Write(vec![WriteDomain::RunState]),
            vec![
                ResourceKey::Run(candidate.run_key),
                named("activity", &candidate.activity_id),
            ],
        )?;
        self.invoke(
            call,
            self.inner.delete_activity_dispatch_if_matches(candidate),
            outcomes::validated,
            faults::raw,
        )
        .await
    }

    async fn persist_to_backlog(
        &self,
        entries: Vec<BacklogEntry>,
    ) -> std::result::Result<(), BacklogPersistError> {
        let call = self
            .call(
                "RunRepository",
                "persist_to_backlog",
                StoreAccess::Write(vec![WriteDomain::RunState]),
                entries
                    .iter()
                    .flat_map(|entry| {
                        [
                            ResourceKey::Run(entry.run_key),
                            ResourceKey::Queue(entry.queue.clone()),
                        ]
                    })
                    .collect(),
            )
            .map_err(|source| BacklogPersistError {
                persisted: 0,
                source,
            })?;
        // dsql/run_repository/dispatch.rs:353–361 exposes only acknowledged
        // pages. An injected failure acknowledges none, even when apply won.
        self.invoke(
            call,
            async {
                self.inner
                    .persist_to_backlog(entries)
                    .await
                    .map_err(anyhow::Error::new)
            },
            outcomes::applied,
            |fault| {
                Err(anyhow::Error::new(BacklogPersistError {
                    persisted: 0,
                    source: faults::error(fault),
                }))
            },
        )
        .await
        .map_err(|error| match error.downcast::<BacklogPersistError>() {
            Ok(error) => error,
            Err(source) => BacklogPersistError {
                persisted: 0,
                source,
            },
        })
    }

    async fn drain_backlog(&self, queue: &QueueKey, limit: usize) -> Result<Vec<BacklogEntry>> {
        let call = self.call(
            "RunRepository",
            "drain_backlog",
            StoreAccess::Write(vec![WriteDomain::RunState]),
            vec![ResourceKey::Queue(queue.clone())],
        )?;
        self.invoke(
            call,
            self.inner.drain_backlog(queue, limit),
            outcomes::applied,
            faults::raw,
        )
        .await
    }

    async fn dispose_workflow_backlog_page(
        &self,
        after: Option<Uuid>,
    ) -> Result<crate::WorkflowBacklogDisposal> {
        let call = self.call(
            "RunRepository",
            "dispose_workflow_backlog_page",
            StoreAccess::Write(vec![WriteDomain::RunState]),
            vec![named("repository", "backlog")],
        )?;
        self.invoke(
            call,
            self.inner.dispose_workflow_backlog_page(after),
            outcomes::applied,
            faults::raw,
        )
        .await
    }

    async fn backlog_stats_by_priority(
        &self,
        queue: &QueueKey,
    ) -> Result<BTreeMap<i16, BacklogBandStats>> {
        let call = self.call(
            "RunRepository",
            "backlog_stats_by_priority",
            StoreAccess::Read,
            vec![ResourceKey::Queue(queue.clone())],
        )?;
        self.invoke(
            call,
            self.inner.backlog_stats_by_priority(queue),
            outcomes::applied,
            faults::raw,
        )
        .await
    }

    async fn list_versioned_backlog_queue_keys(&self) -> Result<Vec<QueueKey>> {
        let call = self.call(
            "RunRepository",
            "list_versioned_backlog_queue_keys",
            StoreAccess::Read,
            vec![named("repository", "backlog")],
        )?;
        self.invoke(
            call,
            self.inner.list_versioned_backlog_queue_keys(),
            outcomes::applied,
            faults::raw,
        )
        .await
    }

    async fn list_due_timers(&self, now: OffsetDateTime, limit: usize) -> Result<Vec<DueTimer>> {
        let call = self.call(
            "RunRepository",
            "list_due_timers",
            StoreAccess::Read,
            vec![named("repository", "timers")],
        )?;
        self.invoke(
            call,
            self.inner.list_due_timers(now, limit),
            outcomes::applied,
            faults::raw,
        )
        .await
    }

    async fn list_recovery_candidates_for_shard(
        &self,
        shard_id: ShardId,
        cursor: Option<&RecoveryCursor>,
        limit: usize,
    ) -> Result<RecoveryPage> {
        let call = self.call(
            "RunRepository",
            "list_recovery_candidates_for_shard",
            StoreAccess::Read,
            vec![ResourceKey::Shard(shard_id)],
        )?;
        self.invoke(
            call,
            self.inner
                .list_recovery_candidates_for_shard(shard_id, cursor, limit),
            outcomes::applied,
            faults::raw,
        )
        .await
    }

    async fn list_due_dispatchable_activity_tasks_for_shard(
        &self,
        shard_id: ShardId,
        now: OffsetDateTime,
        after: Option<&DueActivityDispatch>,
        limit: usize,
    ) -> Result<Vec<DueActivityDispatch>> {
        let call = self.call(
            "RunRepository",
            "list_due_dispatchable_activity_tasks_for_shard",
            StoreAccess::Read,
            vec![ResourceKey::Shard(shard_id)],
        )?;
        self.invoke(
            call,
            self.inner
                .list_due_dispatchable_activity_tasks_for_shard(shard_id, now, after, limit),
            outcomes::applied,
            faults::raw,
        )
        .await
    }

    async fn list_due_timers_for_shard(
        &self,
        shard_id: ShardId,
        now: OffsetDateTime,
        after: Option<&DueTimer>,
        limit: usize,
    ) -> Result<Vec<DueTimer>> {
        let call = self.call(
            "RunRepository",
            "list_due_timers_for_shard",
            StoreAccess::Read,
            vec![ResourceKey::Shard(shard_id)],
        )?;
        self.invoke(
            call,
            self.inner
                .list_due_timers_for_shard(shard_id, now, after, limit),
            outcomes::applied,
            faults::raw,
        )
        .await
    }

    async fn delete_due_timer_if_matches(
        &self,
        timer: &DueTimer,
        reason: StaleTimer,
    ) -> Result<bool> {
        let call = self.call(
            "RunRepository",
            "delete_due_timer_if_matches",
            StoreAccess::Write(vec![WriteDomain::RunState]),
            vec![
                ResourceKey::Run(timer.run_key),
                named("timer", &timer.timer_id),
            ],
        )?;
        self.invoke(
            call,
            self.inner.delete_due_timer_if_matches(timer, reason),
            outcomes::validated,
            faults::raw,
        )
        .await
    }
}
