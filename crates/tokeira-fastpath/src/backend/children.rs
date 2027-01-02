//! What a workflow does with its children, and a child with its parent.
//!
//! Each of the four is the work of a run on another one ([`cross_run`](super::cross_run)):
//!
//! 1. **Start.** The parent asks for a child, the child's run begins, and the parent records
//!    `ChildWorkflowExecutionStarted`, or why there is none.
//! 2. **Release.** The child's first task waits until the parent has recorded the start. So a
//!    parent knows of its child before the child has done anything.
//! 3. **Result.** The last run of a child tells the parent how the child has ended.
//! 4. **Close policy.** A parent that closes terminates its children, asks them to cancel, or
//!    lets them go on.
//!
//! **A crash can come between the start of a child and its record.** Then the next server finds the
//! child and records it. If the parent closes before that, it never says that the child has
//! started. But the child gets the close policy like any other, because the parent's close writes
//! that down for each child without a start as well. Without a crash the parent doesn't close in
//! between.

use anyhow::{Context as _, Result, bail};
use time::OffsetDateTime;
use tokeira_chasm::ExecutionKey;
use tokeira_kernel::{
    ChildOutcomeIdentity, ChildStartConfirmedRequest, ChildStartResult, Command, HistoryEvent,
    HistoryEventKind, ParentChildStartRecordedRequest, ParentClosePolicy, Transition,
    WorkflowState,
};
use tokeira_runtime::{
    StartWorkflowResult, chasm::TransitionContext, child_result_command, parent_close_command,
};
use tokeira_types::RunId;

use super::{
    Arc, FastPath, IdGuard, Step, WorkflowRun,
    clients::{cancel_answered, prepare_start},
    cross_run::policy_of_the_parent,
    decided, execution_key, id_of, is_missing, log_of, state_of, take_state,
    timers::namespace_of,
    unless_missing,
};
use crate::{
    child::{child_run, start_request},
    workflow::CrossRunEffect,
};

impl FastPath {
    /// Start the child that the run `parent` has asked for with its event `initiated`, and record
    /// there how it went (`processStartChildExecution`,
    /// `transfer_queue_active_task_executor.go:817-1177 @ v1.32.0`). A run that has closed starts
    /// no child any more, whatever its close policy.
    pub(super) async fn start_child(
        self: &Arc<Self>,
        parent: &ExecutionKey,
        effect: &CrossRunEffect,
        initiated: i64,
    ) -> Result<()> {
        // A child runs in its parent's namespace. A command for another one is refused.
        let namespace = self.namespace(namespace_of(parent)?).await?;
        let stays_open = self.logs.residents().calling(id_of(parent)).await;
        let look = |run: &mut WorkflowRun| Ok((take_state(run)?, run.event(initiated)?));
        let Some((state, event)) = self.owed(parent, effect, look).await? else {
            return Ok(());
        };
        let event = event.with_context(|| format!("there is no event {initiated}"))?;
        let HistoryEventKind::StartChildWorkflowExecutionInitiatedV2 {
            child_workflow_id, ..
        } = &event.kind
        else {
            bail!("event {initiated} asks for no child");
        };
        let child_workflow_id = child_workflow_id.clone();
        let log = log_of(state.namespace_id, &child_workflow_id);
        let begun = self.begin_child(state, &event, namespace);
        let result = self.logs.call(&stays_open, log, begun).await?;
        let outcome = |now| {
            Command::ChildStartConfirmed(ChildStartConfirmedRequest {
                child_workflow_id: child_workflow_id.clone(),
                initiated_event_id: initiated,
                result: result.clone(),
                now,
            })
        };
        self.record_a_call(&stays_open, parent, outcome).await
    }

    /// Begin the child that `parent` has asked for with `event`, unless an earlier attempt has
    /// done so. The namespace of both has this name, or is `gone`.
    async fn begin_child(
        self: &Arc<Self>,
        parent: WorkflowState,
        event: &HistoryEvent,
        (namespace, gone): (Option<String>, bool),
    ) -> Result<ChildStartResult> {
        let child = child_run(parent.run_key, event.event_id);
        let failed = |cause: &str| {
            Ok(ChildStartResult::Failed {
                cause: cause.to_owned(),
            })
        };
        if gone {
            return failed("NAMESPACE_NOT_FOUND");
        }
        let mut start = start_request(parent, event, namespace, self.now())?;
        let key = prepare_start(&mut start, true)?;
        let started = ChildStartResult::Started {
            child_run_id: child,
            workflow_type: start.workflow_type.clone(),
        };
        let guard = self.lock(&key).await?;
        let last = self.last_run(start.namespace_id, &start.workflow_id, &guard);
        let last = last.await?;
        // An earlier attempt can have begun the child, and the child can have gone on in another run
        // by now. Then its start would find that one, so the child's own run is looked for as well.
        // Nearly all children have a workflow ID that no run had before. For those one look is
        // enough.
        if last.is_some() && unless_missing(self.in_memory(&key).await)?.is_some() {
            return Ok(started);
        }
        let begun = self.start_after(last, guard, key, start, None, None);
        match begun.await? {
            StartWorkflowResult::Started { .. } => Ok(started),
            // Another attempt has been faster.
            StartWorkflowResult::Rejected {
                first_execution_run_id,
                ..
            } if first_execution_run_id == child => Ok(started),
            StartWorkflowResult::Rejected { .. } => failed("WORKFLOW_ALREADY_EXISTS"),
            StartWorkflowResult::UsedExisting { .. } | StartWorkflowResult::Deduped { .. } => {
                bail!("the start of a child has found another workflow and taken it")
            }
        }
    }

    /// Let the first task of a child go to its workers, now that `parent` has recorded the start
    /// (`createFirstWorkflowTask`,
    /// `transfer_queue_active_task_executor.go:890-917,1165-1177 @ v1.32.0`).
    pub(super) async fn release_child(
        self: &Arc<Self>,
        parent: &ExecutionKey,
        effect: &CrossRunEffect,
        initiated: i64,
    ) -> Result<()> {
        let look = |run: &mut WorkflowRun| {
            let state = take_state(run)?;
            let releases = state.outbound.as_ref().map(|it| &it.child_releases);
            let release = releases.and_then(|all| all.get(&initiated)).cloned();
            Ok((state, release))
        };
        let Some((parent, Some(release))) = self.owed(parent, effect, look).await? else {
            return Ok(());
        };
        let recorded = release
            .parent_started_event_id
            .context("the parent hasn't recorded the start of this child")?;
        let child = execution_key(
            release.namespace_id,
            &release.workflow_id,
            release.child_run_id,
        );
        let guard = self.lock(&child).await?;
        let release = release_of(
            &parent,
            initiated,
            release.child_run_id,
            recorded,
            self.now(),
        );
        self.open_gate(guard, &child, release).await
    }

    /// Give `child` what lets its first task go, unless it has closed or has that already. A
    /// request to cancel it gives it as well.
    async fn open_gate(
        self: &Arc<Self>,
        guard: IdGuard,
        child: &ExecutionKey,
        release: Command,
    ) -> Result<()> {
        let goes_on = |run: &WorkflowRun| {
            let state = state_of(run)?;
            let gate = state
                .outbound
                .as_ref()
                .and_then(|it| it.child_gate.as_ref());
            let waits = state.is_open() && gate.is_some_and(|gate| !gate.released);
            Ok((!waits).then(|| state.clone()))
        };
        let released = self.apply_locked(guard, child, release, goes_on).await;
        unless_missing(released).map(drop)
    }

    /// Tell the parent how the run `child` has ended. If the parent has closed, or doesn't wait
    /// for this child, it doesn't matter to it (`processCloseExecution`,
    /// `transfer_queue_active_task_executor.go:374-509`, and
    /// `recordchildworkflowcompleted/api.go:84-175 @ v1.32.0`).
    pub(super) async fn report_to_parent(
        self: &Arc<Self>,
        child: &ExecutionKey,
        effect: &CrossRunEffect,
    ) -> Result<()> {
        let look = |run: &mut WorkflowRun| Ok((take_state(run)?, run.close_event()?));
        let Some((state, Some(close))) = self.owed(child, effect, look).await? else {
            return Ok(());
        };
        let (Some(workflow_id), Some(run_id)) = (&state.parent_workflow_id, state.parent_run_id)
        else {
            return Ok(());
        };
        let parent = execution_key(state.namespace_id, workflow_id, run_id);
        let identity = ChildOutcomeIdentity {
            parent_initiated_event: state.parent_initiated_event_id,
            child_first_run: state.first_run(),
            child_final_run: state.run_id,
        };
        let command = child_result_command(&state, identity, &close, self.now())?;
        self.record(&parent, command).await
    }

    /// Apply the close policy of the run `parent` to a child (`applyParentClosePolicy`,
    /// `transfer_queue_active_task_executor.go:1928-1999 @ v1.32.0`). It is for the last run of
    /// the child's chain. A later workflow with the child's ID is left alone.
    pub(super) async fn close_child(
        self: &Arc<Self>,
        parent: &ExecutionKey,
        effect: &CrossRunEffect,
    ) -> Result<()> {
        let CrossRunEffect::ParentClose {
            namespace_id,
            child_workflow_id,
            child_run_id,
            policy,
        } = effect
        else {
            bail!("{effect:?} is no close policy");
        };
        let Some(parent) = self.owed(parent, effect, take_state).await? else {
            return Ok(());
        };
        let locked = self.lock_target(*namespace_id, child_workflow_id, None);
        let (guard, key) = match locked.await {
            Err(error) if is_missing(&error) => return Ok(()),
            locked => locked?,
        };
        let child = self.state(&key).await?;
        let is_its_child =
            child.parent_run_key == Some(parent.run_key) && child.first_run() == *child_run_id;
        if !child.is_open() || !is_its_child {
            return Ok(());
        }
        let now = self.now();
        let request_id = format!(
            "parent-close:{}:{}",
            parent.run_key.0, child.parent_initiated_event_id
        );
        let Some(command) = parent_close_command(&parent, *policy, request_id, now) else {
            // The parent has closed without a record of the start, so what it asked for stands
            // for that.
            let initiated = child.parent_initiated_event_id;
            let release = release_of(&parent, initiated, *child_run_id, initiated, now);
            return self.open_gate(guard, &key, release).await;
        };
        if *policy == ParentClosePolicy::Terminate {
            // The chain of the child ends with this, and shows it. If the child has to wait for its
            // own calls to others first, it can close by itself meanwhile, and go on in another
            // run. Then this is refused, and the next attempt finds that one.
            return self
                .apply_locked(guard, &key, command, |_| Ok(None))
                .await
                .map(drop);
        }
        // The child can answer the request with a next run, which doesn't show it. So it leaves a
        // note, also if somebody else has asked the child already and nothing else changes.
        let ask = |run: &mut WorkflowRun, ctx: &mut TransitionContext| {
            let policy = policy_of_the_parent(run).context("a child has no parent")?;
            if run.taken()?.contains(&policy) {
                return Ok(Step::Keep(()));
            }
            let asked = match cancel_answered(run, "")? {
                Some(_) => None,
                None => Some(decided(run, command, ctx)?),
            };
            self.note(run, policy)?;
            Ok(Step::Commit(asked))
        };
        let tell = |fast: Arc<Self>, asked: Option<Box<Transition>>| async move {
            if let Some(asked) = asked {
                fast.tell(&asked).await;
            }
        };
        self.change_locked(guard, &key, ask, tell).await
    }
}

/// What tells the child `child` that `parent` has recorded its start with the event `recorded`.
fn release_of(
    parent: &WorkflowState,
    initiated: i64,
    child: RunId,
    recorded: i64,
    now: OffsetDateTime,
) -> Command {
    Command::ParentChildStartRecorded(ParentChildStartRecordedRequest {
        parent_run_key: parent.run_key,
        initiating_event: initiated,
        first_child_run_id: child,
        parent_started_event_id: recorded,
        now,
    })
}
