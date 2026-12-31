//! What workers say of the activities that they have: heartbeats, results, failures and
//! cancellations.

use anyhow::Result;
use tokeira_kernel::{
    ActivityCompletedByIdRequest, ActivityResolution, ActivityResolvedRequest, ActivityState,
    Command, WorkflowState,
};
use tokeira_runtime::{
    ActivityHeartbeatOutcome, ActivityTaskNotFound, ActivityTaskNotFoundCause,
    ActivityTokenResolutionError, retry::ActivityFailure,
};
use tokeira_types::{ActivityTaskToken, Payload, Payloads, RequestContext, RunKey, WorkerIdentity};

use super::{
    Arc, FastPath, Step, WorkflowRun, decided, is_missing, open_state, rejection, take_state,
};
use crate::workflow::FailOutcome;

/// Which attempt of an activity a worker speaks of. It has to have started.
#[derive(Clone, Debug)]
pub enum Attempt {
    /// The one that the worker has got a token for.
    Token(ActivityTaskToken),
    /// The one that the activity is in now. A call by an activity's ID names no attempt, so
    /// v1.32.0 takes whichever it finds under the workflow's lock
    /// (`service/history/api/activity_util.go:58-80 @ v1.32.0`).
    Current {
        /// The run.
        run_key: RunKey,
        /// The activity's ID.
        activity_id: String,
    },
}

impl Attempt {
    fn run_key(&self) -> RunKey {
        match self {
            Self::Token(token) => token.run_key,
            Self::Current { run_key, .. } => *run_key,
        }
    }

    fn activity_id(&self) -> &str {
        match self {
            Self::Token(token) => &token.activity_id,
            Self::Current { activity_id, .. } => activity_id,
        }
    }

    /// The activity in `run`, if the attempt is one that a worker has.
    ///
    /// Each of these calls looks first whether the run is open, and only then for the activity
    /// (`recordactivitytaskheartbeat/api.go:51-75`, `respondactivitytaskcompleted/api.go:60-86`,
    /// `respondactivitytaskfailed/api.go:61-85`,
    /// `respondactivitytaskcanceled/api.go:59-88 @ v1.32.0`).
    fn find(&self, run: &WorkflowRun) -> Result<ActivityState> {
        let state = open_state(run)?;
        let run_key = state.run_key;
        let activity = state.activities.get(self.activity_id()).cloned();
        match self {
            Self::Token(token) => {
                let activity = activity.ok_or_else(|| not_found("activity not found"))?;
                let moved_on = |reason| ActivityTaskNotFound {
                    reason,
                    cause: ActivityTaskNotFoundCause::AttemptChanged,
                };
                if activity.schedule_event_id != token.schedule_event_id {
                    return Err(moved_on("schedule event id mismatch").into());
                }
                if activity.attempt != token.attempt {
                    return Err(moved_on("attempt mismatch").into());
                }
                if activity.started_at.is_none() {
                    return Err(not_found("activity not started").into());
                }
                Ok(activity)
            }
            Self::Current { activity_id, .. } => {
                let activity_id = activity_id.clone();
                let activity =
                    activity.ok_or_else(|| ActivityTokenResolutionError::ActivityNotFound {
                        run_key,
                        activity_id: activity_id.clone(),
                    })?;
                if activity.started_event_id.is_none() {
                    return Err(ActivityTokenResolutionError::ActivityNotStarted {
                        run_key,
                        activity_id,
                    }
                    .into());
                }
                Ok(activity)
            }
        }
    }
}

/// No other attempt would change this answer.
fn not_found(reason: &'static str) -> ActivityTaskNotFound {
    ActivityTaskNotFound {
        reason,
        cause: ActivityTaskNotFoundCause::Other,
    }
}

impl FastPath {
    /// Complete an attempt of an activity.
    ///
    /// By the activity's ID that works also if no worker has started the attempt. Then the start
    /// is written with the completion, in the name of the one who completes it
    /// (`respondactivitytaskcompleted/api.go:88-114 @ v1.32.0`). None of the other calls does
    /// that.
    pub async fn complete_activity(
        self: &Arc<Self>,
        attempt: Attempt,
        result: Payloads,
        worker_identity: Option<WorkerIdentity>,
        request: RequestContext,
    ) -> Result<WorkflowState> {
        let key = self.key_of(attempt.run_key()).await?;
        self.change(
            &key,
            |run, ctx| {
                let now = self.now();
                let not_started = |error: &anyhow::Error| {
                    matches!(
                        error.downcast_ref(),
                        Some(ActivityTokenResolutionError::ActivityNotStarted { .. })
                    )
                };
                let command = match attempt.find(run) {
                    Ok(activity) => Command::ActivityResolved(ActivityResolvedRequest {
                        worker_version: tokeira_runtime::worker_stamp(),
                        activity_id: activity.activity_id,
                        resolution: ActivityResolution::Completed { result },
                        worker_identity,
                        request,
                        now,
                    }),
                    Err(error) if not_started(&error) => {
                        Command::ActivityCompletedById(ActivityCompletedByIdRequest {
                            activity_id: attempt.activity_id().to_owned(),
                            result,
                            worker_identity,
                            request,
                            now,
                        })
                    }
                    Err(error) => return Err(error),
                };
                Ok(Step::Commit(decided(run, command, ctx)?))
            },
            |fast, transition| async move {
                fast.tell(&transition).await;
                transition.next_state
            },
        )
        .await
    }

    /// Cancel an attempt of an activity, as its worker answers to the workflow's request. If there
    /// was none, the kernel refuses that (`respondactivitytaskcanceled/api.go:59-88 @ v1.32.0`).
    pub async fn cancel_activity(
        self: &Arc<Self>,
        attempt: Attempt,
        details: Option<Payloads>,
        worker_identity: Option<WorkerIdentity>,
        request: RequestContext,
    ) -> Result<WorkflowState> {
        let key = self.key_of(attempt.run_key()).await?;
        self.change(
            &key,
            |run, ctx| {
                let command = Command::ActivityResolved(ActivityResolvedRequest {
                    // v1.32.0 writes none into this event
                    // (`respondactivitytaskcanceled/api.go:90-95 @ v1.32.0`).
                    worker_version: None,
                    activity_id: attempt.find(run)?.activity_id,
                    resolution: ActivityResolution::Canceled { details },
                    worker_identity,
                    request,
                    now: self.now(),
                });
                Ok(Step::Commit(decided(run, command, ctx)?))
            },
            |fast, transition| async move {
                fast.tell(&transition).await;
                transition.next_state
            },
        )
        .await
    }

    /// Fail an attempt of an activity. If its policy allows, it is tried again, and otherwise the
    /// activity has failed. `last_heartbeat_details` is the progress that the worker sends with
    /// the failure ([`WorkflowRun::fail_activity`]).
    #[allow(
        clippy::too_many_arguments,
        reason = "these are the parts of the worker's request"
    )]
    pub async fn fail_activity(
        self: &Arc<Self>,
        attempt: Attempt,
        failure: Payload,
        classification: ActivityFailure,
        last_heartbeat_details: Option<Payloads>,
        worker_identity: Option<WorkerIdentity>,
        request: RequestContext,
    ) -> Result<FailOutcome> {
        let key = self.key_of(attempt.run_key()).await?;
        self.change(
            &key,
            |run, ctx| {
                let activity = attempt.find(run)?;
                let outcome = run.fail_activity(
                    &activity.activity_id,
                    failure,
                    &classification,
                    last_heartbeat_details,
                    worker_identity,
                    request,
                    ctx,
                );
                let outcome = outcome.map_err(rejection)?;
                Ok(Step::Commit((outcome, take_state(run)?)))
            },
            |fast, (outcome, state)| async move {
                // None of its events is about an update, and it doesn't close the run.
                fast.tell_events(&state, &[], None).await;
                outcome
            },
        )
        .await
    }

    /// Take a heartbeat of an attempt ([`WorkflowRun::record_heartbeat`]). Nothing of it is in
    /// history, so there is nobody to tell. If it keeps a speculative workflow task, that is seen
    /// where every change is submitted.
    pub async fn record_heartbeat(
        self: &Arc<Self>,
        attempt: Attempt,
        details: Option<Payloads>,
        worker_identity: Option<WorkerIdentity>,
    ) -> Result<ActivityHeartbeatOutcome> {
        let key = self.key_of(attempt.run_key()).await.map_err(|error| {
            if is_missing(&error) {
                return not_found("run not found for activity heartbeat").into();
            }
            error
        })?;
        self.change(
            &key,
            |run, ctx| {
                let activity_id = attempt.find(run)?.activity_id;
                let outcome = run.record_heartbeat(&activity_id, details, worker_identity, ctx);
                Ok(Step::Commit(outcome.map_err(rejection)?))
            },
            |_, outcome| async move { outcome },
        )
        .await
    }
}
