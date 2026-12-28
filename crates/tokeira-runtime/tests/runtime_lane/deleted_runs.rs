//! A run that is deleted while a call to it is being handled.
//!
//! v1.32.0 loads the run once, under the workflow's lock, so a call finds the run or
//! answers NOT_FOUND. A call here can read the store several times, and the deletion
//! can come before any of them.

use std::sync::atomic::AtomicUsize;

use super::{
    lost_creates::commit,
    reused_ids::schedule_activity,
    signal_ids::{Held, context, setup},
    *,
};
use tokeira_kernel::{
    ActivityControlTarget, ActivityPriorityPatch, AdmittedUpdateRequest, CancelRequest, Command,
    FieldChange, PauseActivityRequest, PauseWorkflowRequest, SignalWithStartRequest,
    TerminateRequest, UnpauseWorkflowRequest, UpdateExecutionOptionsRequest, VersioningOverride,
    VersioningOverrideChange, WorkerDeploymentVersionRef,
};
use tokeira_proto::public::temporal::api::workflow::v1::versioning_override::PinnedOverrideBehavior;
use tokeira_runtime::{
    DeleteWorkflowRequest, ImpliedPin, KernelRejected, QueriedRunNotFound, QueryTimedOut,
    ResetActivitiesRequest, UnpauseActivitiesRequest, UpdateActivitiesOptionsRequest,
    UpdateLifecycleError, UpdateWaitPolicy, VersionReactivation,
};

/// A call that answers NOT_FOUND for a run that isn't there.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Call {
    ResetSticky,
    Signal,
    Terminate,
    Cancel,
    Pause,
    Unpause,
    /// With a pin whose version comes from the run, or with a version of its own.
    Options {
        implied: bool,
    },
    PauseActivities,
    UnpauseActivities,
    /// Back to the options in the history, or to new ones.
    ActivityOptions {
        restore: bool,
    },
    ResetActivities {
        restore: bool,
    },
    /// An update that the run has accepted, or a new one.
    Update {
        known: bool,
    },
    /// For the stage that the update has reached, or for its outcome. The second waits,
    /// and reads the run again before and after.
    PollUpdate {
        outcome: bool,
    },
    Query,
}

const CALLS: [Call; 19] = [
    Call::ResetSticky,
    Call::Signal,
    Call::Terminate,
    Call::Cancel,
    Call::Pause,
    Call::Unpause,
    Call::Options { implied: false },
    Call::Options { implied: true },
    Call::PauseActivities,
    Call::UnpauseActivities,
    Call::ActivityOptions { restore: false },
    Call::ActivityOptions { restore: true },
    Call::ResetActivities { restore: false },
    Call::ResetActivities { restore: true },
    Call::Update { known: false },
    Call::Update { known: true },
    Call::PollUpdate { outcome: false },
    Call::PollUpdate { outcome: true },
    Call::Query,
];

fn pinned() -> VersioningOverrideChange {
    VersioningOverrideChange::Set(VersioningOverride::Pinned {
        version: WorkerDeploymentVersionRef {
            deployment_name: "deployment".into(),
            build_id: "build".into(),
        },
    })
}

fn pause(now: OffsetDateTime) -> PauseWorkflowRequest {
    PauseWorkflowRequest {
        identity: "client".into(),
        reason: "hold".into(),
        request: context("pause", now),
        now,
    }
}

/// A run that carries `call` out.
async fn run_for(
    call: Call,
) -> Result<(
    Arc<ExplorationRepo>,
    InMemoryStore,
    SignalWithStartRequest,
    RunKey,
)> {
    let held = match call {
        Call::Update { known: true } | Call::PollUpdate { .. } => Held::Update,
        _ => Held::Nothing,
    };
    let (repo, store, start, key) = setup(held).await?;
    let now = start.now;
    match call {
        Call::Unpause => {
            let run = store.load_run(key).await?;
            commit(&store, run, Command::PauseWorkflow(pause(now))).await?;
        }
        Call::Options { implied: true } => {
            let run = store.load_run(key).await?;
            let options = Command::UpdateExecutionOptions(UpdateExecutionOptionsRequest {
                priority: FieldChange::Unchanged,
                versioning_override: pinned(),
                completion_callbacks: FieldChange::Unchanged,
                attached_completion_callbacks: Vec::new(),
                attached_links: Vec::new(),
                attached_request_id: None,
                completion_callback_limit: None,
                request: context("pin", now),
                now,
            });
            commit(&store, run, options).await?;
        }
        Call::PauseActivities
        | Call::UnpauseActivities
        | Call::ActivityOptions { .. }
        | Call::ResetActivities { .. } => schedule_activity(&store, key, now).await?,
        _ => {}
    }
    Ok((repo, store, start, key))
}

async fn make(
    caller: &TokeiraRuntime<ExplorationRepo>,
    call: Call,
    execution: ExecutionRef,
    key: RunKey,
    now: OffsetDateTime,
) -> Result<()> {
    let request = context("call", now);
    let target = ActivityControlTarget::Id("activity".into());
    let identity = "client".to_owned();
    match call {
        Call::ResetSticky => {
            caller.reset_sticky_task_queue(execution).await?;
        }
        Call::Signal => {
            let mut signal = super::super::signal_request("signal");
            signal.now = now;
            Box::pin(caller.signal_workflow(execution, signal)).await?;
        }
        Call::Terminate => {
            let terminate = TerminateRequest {
                first_execution_run_id: None,
                reason: "stop".into(),
                details: None,
                identity,
                links: Vec::new(),
                request,
                now,
            };
            caller.terminate_workflow(execution, terminate).await?;
        }
        Call::Cancel => {
            let cancel = CancelRequest {
                first_execution_run_id: None,
                reason: "stop".into(),
                external_initiator: None,
                external_initiated_event_id: 0,
                links: Vec::new(),
                request,
                now,
            };
            caller.cancel_workflow(execution, cancel).await?;
        }
        Call::Pause => {
            caller.pause_workflow(execution, pause(now)).await?;
        }
        Call::Unpause => {
            let unpause = UnpauseWorkflowRequest {
                identity,
                reason: "go on".into(),
                request,
                now,
            };
            caller.unpause_workflow(execution, unpause).await?;
        }
        Call::Options { implied } => {
            let (change, pin) = if implied {
                let pin = ImpliedPin {
                    behavior: PinnedOverrideBehavior::Pinned as i32,
                    merge_fault: None,
                };
                (VersioningOverrideChange::SetImpliedPinned, Some(pin))
            } else {
                (pinned(), None)
            };
            caller
                .update_workflow_execution_options(
                    execution,
                    change,
                    FieldChange::Unchanged,
                    request,
                    pin,
                    VersionReactivation::Skip,
                )
                .await?;
        }
        Call::PauseActivities => {
            let pause = PauseActivityRequest {
                pause_request_id: "pause".into(),
                target,
                identity,
                reason: "hold".into(),
                rule_id: None,
                request,
                now,
            };
            caller.pause_activities(key, pause).await?;
        }
        Call::UnpauseActivities => {
            let unpause = UnpauseActivitiesRequest {
                target,
                reset_attempts: false,
                reset_heartbeat: false,
                jitter: None,
                request,
                now,
            };
            caller.unpause_activities(key, unpause).await?;
        }
        Call::ActivityOptions { restore } => {
            let options = UpdateActivitiesOptionsRequest {
                target,
                task_queue: FieldChange::Unchanged,
                schedule_to_close_timeout: FieldChange::Unchanged,
                schedule_to_start_timeout: FieldChange::Unchanged,
                start_to_close_timeout: if restore {
                    FieldChange::Unchanged
                } else {
                    FieldChange::Set(Some(Duration::minutes(1)))
                },
                heartbeat_timeout: FieldChange::Unchanged,
                retry_policy: Default::default(),
                priority: ActivityPriorityPatch::Unchanged,
                restore_original_options: restore,
                request,
                now,
            };
            caller.update_activity_options(key, options).await?;
        }
        Call::ResetActivities { restore } => {
            let reset = ResetActivitiesRequest {
                target,
                reset_heartbeat: false,
                keep_paused: false,
                jitter: None,
                restore_original_options: restore,
                request,
                now,
            };
            caller.reset_activities(key, reset).await?;
        }
        Call::Update { known } => {
            let id = if known { "update" } else { "new-update" };
            let update = AdmittedUpdateRequest::new(id, "handler", Payloads::default());
            caller
                .update_workflow(
                    execution,
                    update,
                    request,
                    Duration::seconds(1),
                    UpdateWaitPolicy::Admitted,
                    100,
                    false,
                )
                .await?;
        }
        Call::PollUpdate { outcome } => {
            let stage = if outcome {
                UpdateWaitPolicy::Completed
            } else {
                UpdateWaitPolicy::Accepted
            };
            caller
                .poll_workflow_update(execution, "update".into(), stage, Duration::seconds(1))
                .await?;
        }
        Call::Query => {
            let (name, arguments) = ("query".into(), Payloads::default());
            let answer = caller
                .query_workflow(execution, name, arguments, Duration::seconds(1))
                .await;
            // No worker serves the run, so a query that finds it waits its time out.
            if let Err(error) = answer
                && !error.is::<QueryTimedOut>()
            {
                return Err(error);
            }
        }
    }
    Ok(())
}

/// Whether the edge answers `error` with NOT_FOUND.
fn is_not_found(error: &anyhow::Error, call: Call, run_id: RunId) -> bool {
    // Once admitted, a query names the run it first read, even if the
    // deletion wins the recheck on another node
    // (service/history/api/queryworkflow/api.go:52-73,
    // common/persistence/execution_manager.go:474-481 @ v1.32.0).
    if let Some(missing) = error.downcast_ref::<QueriedRunNotFound>() {
        return call == Call::Query && missing.0 == run_id;
    }
    matches!(
        error.downcast_ref::<KernelRejected>(),
        Some(KernelRejected(tokeira_kernel::Reject::MissingRun))
    ) || matches!(
        error.downcast_ref::<UpdateLifecycleError>(),
        Some(UpdateLifecycleError::UpdateNotFound { .. })
    )
}

// Feature: v132-lifecycle-fidelity, Property 42: a call answers NOT_FOUND before whichever of its reads the run is deleted
#[tokio::test(start_paused = true)]
async fn run_deleted_before_any_read_of_a_call_is_not_found() -> Result<()> {
    // More reads than any of the calls makes.
    const MOST_READS: usize = 40;
    for call in CALLS {
        for purge_inline in [false, true] {
            let mut deleted = 0;
            loop {
                let case = format!("{call:?} purge={purge_inline} after {deleted} reads");
                assert!(deleted < MOST_READS, "{case}: the call doesn't end");
                let (repo, store, start, key) = run_for(call).await?;
                let now = start.now;
                let calls_before = Arc::new(AtomicUsize::new(0));
                let (hook, before) = (repo.clone(), calls_before.clone());
                repo.race_any_read(deleted, async move {
                    // The last call is the read that waits for the deletion.
                    let calls = hook.calls.lock().expect("call log lock poisoned").len();
                    before.store(calls - 1, Ordering::SeqCst);
                    let other = runtime(Arc::new(ExplorationRepo {
                        inner: hook.inner.clone(),
                        ..Default::default()
                    }));
                    other.ready().await?;
                    let request = DeleteWorkflowRequest {
                        request: context("delete", now),
                        now,
                        purge_inline,
                    };
                    Box::pin(other.delete_workflow(key, request)).await?;
                    Ok(())
                });
                let run_id = existing(&store, key).await?.run_id;
                let execution = ExecutionRef {
                    namespace_id: start.namespace_id,
                    workflow_id: start.workflow_id.clone(),
                    run_id: Some(run_id),
                };
                let caller = runtime(repo.clone());
                let answer = Box::pin(make(&caller, call, execution, key, now)).await;
                if repo.read_race.lock().expect("poisoned").take().is_some() {
                    answer.unwrap_or_else(|error| panic!("{case}: {error:#}"));
                    break;
                }
                match answer {
                    // Only a call that was carried out before the deletion succeeds: it
                    // had committed, or it only reads and had read the run's state for
                    // the last time.
                    Ok(()) => {
                        let calls = repo.calls.lock().expect("call log lock poisoned");
                        let (before, after) = calls.split_at(calls_before.load(Ordering::SeqCst));
                        let only_reads = matches!(
                            call,
                            Call::Update { known: true } | Call::PollUpdate { .. } | Call::Query
                        );
                        assert!(
                            before.contains(&"commit")
                                || only_reads && !after.contains(&"load_run"),
                            "{case}: {before:?} then {after:?}"
                        );
                    }
                    Err(error) => assert!(is_not_found(&error, call, run_id), "{case}: {error:#}"),
                }
                deleted += 1;
            }
            assert!(deleted > 0, "{call:?} read nothing");
        }
    }
    Ok(())
}
