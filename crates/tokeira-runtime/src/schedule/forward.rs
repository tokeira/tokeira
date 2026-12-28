//! Starts, cancels and terminates whose workflow's home is on another node.
//!
//! Only the owner of a home can write its workflows, and each firing has a workflow ID and
//! so a home of its own. The node that drives the schedule keeps the decision, the retries
//! and the outcome. It names one thing that the schedule has in flight, and the owner of
//! the home does it: it reads the schedule from the store and builds the request with the
//! code that it uses for the schedules it drives itself.
//!
//! The owner writes nothing to the schedule. Its answer can be lost, and the lease can move
//! to another node meanwhile. Whoever drives the schedule then sends the same request ID
//! and the same run ID, so one run exists.

use std::{fmt, sync::Arc, time::Duration as StdDuration};

use anyhow::{Context as _, Result, anyhow, ensure};
use async_trait::async_trait;
use tokeira_storage::{RunRepository, schedule::ScheduleLoad};
use tokeira_types::{NamespaceId, RequestId, RunId, ShardId, WorkflowId};
use uuid::Uuid;

use super::{
    ScheduleEntry, ScheduleId, ScheduleStore,
    in_flight::{Refused, recorded_run, retryable, start_here, stop_here},
    search::Known,
    store::name_of,
    stored::entry_of,
};
use crate::{TokeiraRuntime, record_lease::answer};

/// One thing that a schedule has in flight, for the owner of the workflow's home.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScheduleActionRef {
    /// The namespace of the schedule and of its workflows.
    pub namespace_id: NamespaceId,
    /// The schedule.
    pub schedule_id: ScheduleId,
    /// Its key. A schedule that was deleted and created again has another.
    pub key: Uuid,
    /// The request ID of the start or the stop.
    pub request_id: RequestId,
    /// The home that the caller takes the receiver for the owner of.
    pub home: ShardId,
    /// Which running workflow a stop is meant for. `None` for a start.
    pub target_run: Option<RunId>,
}

/// What the owner of a home answers.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ScheduleActionOutcome {
    /// It is done, by this call or by an earlier one with the same request ID. A start has
    /// a run.
    Done(Option<RunId>),
    /// Another attempt would be refused too.
    Refused(String),
    /// Another attempt can succeed, maybe on another node.
    Retry(String),
    /// The schedule no longer has this in flight, or it no longer exists.
    Gone,
}

/// Where an attempt went.
#[derive(Debug)]
pub(super) enum Sent {
    /// Nowhere: this node owns the home, and has to do it itself.
    Here,
    /// The owner did it. A start has a run.
    Done(Option<RunId>),
    /// The owner found that the store no longer has it.
    Gone,
}

/// Reaches the owners of the homes that this node doesn't have.
#[async_trait]
pub trait ScheduleActionForwarder: fmt::Debug + Send + Sync {
    /// Have the owner of `action.home` do it, and wait for its answer no longer than
    /// `limit`. Look the owner up for each call, because homes move. An error means that
    /// nothing is known: the call may have been made.
    async fn send(
        &self,
        action: &ScheduleActionRef,
        limit: StdDuration,
    ) -> Result<ScheduleActionOutcome>;
}

impl ScheduleStore {
    /// Send what belongs to other nodes through `forwarder`. Without one it is tried again
    /// until this node owns the home or the time for it is over. The first one stays.
    pub fn set_forwarder(&self, forwarder: Arc<dyn ScheduleActionForwarder>) {
        let _ = self.forwarder.set(forwarder);
    }

    /// Do what `action` names if this node owns the home. It is never passed on, so that
    /// two nodes that take each other for the owner can't send it round in circles.
    pub async fn apply_forwarded<R: RunRepository + 'static>(
        &self,
        runtime: &TokeiraRuntime<R>,
        action: &ScheduleActionRef,
    ) -> ScheduleActionOutcome {
        match self.try_forwarded(runtime, action).await {
            Ok(outcome) => outcome,
            Err(error) if retryable(&error) => ScheduleActionOutcome::Retry(format!("{error:#}")),
            Err(error) => ScheduleActionOutcome::Refused(format!("{error:#}")),
        }
    }

    async fn try_forwarded<R: RunRepository + 'static>(
        &self,
        runtime: &TokeiraRuntime<R>,
        action: &ScheduleActionRef,
    ) -> Result<ScheduleActionOutcome> {
        // Before any read, so that a caller with an old view of the cluster costs little.
        // The write checks the owner of the workflow's home again.
        ensure!(
            runtime.owns_home(action.home),
            "this node doesn't own the home"
        );
        let name = name_of(action.namespace_id, &action.schedule_id);
        let load = answer(self.repository.load_schedule(&name)).await?;
        let ScheduleLoad::Found(schedule) = load else {
            return Ok(ScheduleActionOutcome::Gone);
        };
        if schedule.head.key != action.key {
            return Ok(ScheduleActionOutcome::Gone);
        }
        // Nothing is searched here, so what this node knows of the definition is no help.
        let entry = entry_of(&schedule, Known::default());
        if let Some(target) = action.target_run {
            let stop = entry.info.stopping.as_ref();
            let stop = stop.filter(|stop| stop.request_id == action.request_id);
            let mut running = entry.info.running_workflows.iter();
            let target = running.find(|run| run.run_id == target);
            let (Some(stop), Some(target)) = (stop, target) else {
                return Ok(ScheduleActionOutcome::Gone);
            };
            stop_here(runtime, &entry, stop, target).await?;
            return Ok(ScheduleActionOutcome::Done(None));
        }
        let mut starting = entry.info.starting.iter();
        let Some(start) = starting.find(|start| start.request_id == action.request_id) else {
            return Ok(ScheduleActionOutcome::Gone);
        };
        // Whether an earlier attempt reached any node, only the store knows.
        let run = match recorded_run(runtime, &entry, start).await? {
            Some(run) => run,
            None => start_here(runtime, &entry, start).await?,
        };
        Ok(ScheduleActionOutcome::Done(Some(run.run_id)))
    }

    /// Have the owner of the home of `workflow` do what `request_id` names, unless this
    /// node is the owner.
    pub(super) async fn send_elsewhere<R: RunRepository + 'static>(
        &self,
        runtime: &TokeiraRuntime<R>,
        schedule: &ScheduleEntry,
        request_id: &RequestId,
        workflow: &WorkflowId,
        target_run: Option<RunId>,
        limit: StdDuration,
    ) -> Result<Sent> {
        let home = runtime.home_for_identity(schedule.namespace_id, workflow);
        if runtime.owns_home(home) {
            return Ok(Sent::Here);
        }
        let forwarder = (self.forwarder.get())
            .context("this node doesn't own the workflow's home, and can't reach other nodes")?;
        let action = ScheduleActionRef {
            namespace_id: schedule.namespace_id,
            schedule_id: schedule.schedule_id.clone(),
            key: schedule.info.key,
            request_id: request_id.clone(),
            home,
            target_run,
        };
        match forwarder.send(&action, limit).await? {
            ScheduleActionOutcome::Done(run) => Ok(Sent::Done(run)),
            ScheduleActionOutcome::Gone => Ok(Sent::Gone),
            ScheduleActionOutcome::Refused(reason) => Err(Refused(reason).into()),
            ScheduleActionOutcome::Retry(reason) => Err(anyhow!(reason)),
        }
    }
}
