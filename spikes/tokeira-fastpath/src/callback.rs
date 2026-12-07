//! Completion callbacks of closed fast-path runs, and the execution that
//! delivers them.
//!
//! A workflow a Nexus handler starts carries completion callbacks. When it
//! closes, each is delivered to its URL, retried with backoff until it succeeds
//! or fails for good, and every attempt is recorded where
//! `DescribeWorkflowExecution` shows it (`components/callbacks/statemachine.go`
//! @ v1.31.0). The engine accepts no transition on a closed root, so the
//! attempts cannot be recorded on the run. The close instead leaves
//! [`CrossRunEffect::DeliverCallbacks`](crate::workflow::CrossRunEffect) owed,
//! which creates one [`CallbackDelivery`] for the run: a CHASM root of its own
//! archetype, keyed by the run id, holding the run's state as it closed and the
//! completion every callback carries. The callbacks advance there, through the
//! kernel's `CompletionCallbackAttempted`, and the backend shows them in place
//! of the closed run's (`FastPath::load_run`). It closes once every callback
//! has succeeded or failed.
//!
//! | Event | Task |
//! |---|---|
//! | creation, for each scheduled callback | side-effect [`CallbackAttempt`] |
//! | an attempt failed retryably | pure [`CallbackRetryDue`] at the backoff's end, which stages the next [`CallbackAttempt`] |
//!
//! The existing runtime records the attempts on the closed run itself and
//! re-fires backing-off callbacks from a scanner (`tokeira-runtime`,
//! `publisher.rs`, `deliver_completion_callback`); what is delivered and what
//! Describe shows are the same.
//!
//! **Idempotency.** An attempt is owed while its callback is still at that
//! attempt count and neither succeeded nor failed; recording one moves the
//! count on, so a duplicate delivery of the same task records nothing. The
//! execution is created with a request id derived from the run, so every
//! repeat of the close's effect finds the one already made, open or closed.

use serde::{Deserialize, Serialize};
use tokeira_chasm::{
    ChasmError, Context, ContextMetadata, EngineComponent, Field, Lifecycle, LifecycleState,
    MutableContext, PureTaskHandler, RootComponent, SearchAttributeProvider, SearchAttributes,
    SideEffectTaskHandler, Task, TaskKind, TaskOutcome, TaskValidity, TerminateReason,
    VisibilityContributor, VisibilitySnapshot, task_type_id_for_fqn,
};
use tokeira_chasm_derive::Component;
use tokeira_kernel::{
    BasicKernel, CallbackAttemptOutcome, CallbackCompletionOutcome, CallbackState, Command,
    CompletionCallback, CompletionCallbackAttemptedRequest, Kernel as _, LoadedRun, WorkflowState,
};
use tokeira_storage::codec::{decode_workflow_state, encode_workflow_state};
use tokeira_types::RunKey;

use crate::workflow::{at, internal, nanos, postcard_task, stage, validity};

/// The business id prefix of a run's delivery execution; the run id follows.
/// A workflow id that matched it would also need its own run's id, which the
/// server picks, so it cannot collide with a run's key.
const BUSINESS_ID_PREFIX: &str = "__tokeira_callbacks/";

/// The persisted data of a [`CallbackDelivery`].
#[derive(Clone, PartialEq, prost::Message)]
pub struct CallbackData {
    /// The closed run's key, postcard encoded; the state codec needs it.
    #[prost(bytes = "vec", tag = "1")]
    pub run_key: Vec<u8>,
    /// The closed run's state, in the storage codec's encoding. Only its
    /// callbacks change here.
    #[prost(bytes = "vec", tag = "2")]
    pub state: Vec<u8>,
    /// The completion every callback delivers, postcard encoded: what the
    /// run's close event makes of it (`callback_completion_outcome`).
    #[prost(bytes = "vec", tag = "3")]
    pub outcome: Vec<u8>,
    /// The CHASM lifecycle: 0 while a callback is still to be delivered, 1
    /// once each has succeeded or failed.
    #[prost(int32, tag = "4")]
    pub lifecycle: i32,
}

/// The delivery of one closed run's completion callbacks (archetype
/// `"fastpath.callbacks"`).
#[derive(Component)]
#[chasm(fqn = "fastpath.callbacks")]
#[derive(Debug)]
pub struct CallbackDelivery {
    #[chasm(data)]
    data: Field<CallbackData>,
    #[chasm(transient)]
    meta: ContextMetadata,
}

impl CallbackDelivery {
    /// The business id of the delivery execution of run `run_id`.
    pub fn business_id(run_id: &str) -> String {
        format!("{BUSINESS_ID_PREFIX}{run_id}")
    }

    /// The initial data for the delivery of `state`'s callbacks, each carrying
    /// `outcome`.
    pub fn initial(
        state: &WorkflowState,
        outcome: &CallbackCompletionOutcome,
    ) -> Result<CallbackData, ChasmError> {
        Ok(CallbackData {
            run_key: postcard::to_allocvec(&state.run_key)
                .map_err(|e| ChasmError::Internal(format!("encode run key: {e}")))?,
            state: encode_workflow_state(state).map_err(internal("encode workflow state"))?,
            outcome: postcard::to_allocvec(outcome)
                .map_err(|e| ChasmError::Internal(format!("encode completion: {e}")))?,
            lifecycle: 0,
        })
    }

    fn data(&self) -> Result<&CallbackData, ChasmError> {
        self.data
            .value()
            .ok_or_else(|| ChasmError::Internal("callback data not materialized".into()))
    }

    fn data_mut(&mut self) -> Result<&mut CallbackData, ChasmError> {
        self.data
            .value_mut()
            .ok_or_else(|| ChasmError::Internal("callback data not materialized".into()))
    }

    /// The closed run's state, with its callbacks as they stand.
    pub fn state(&self) -> Result<WorkflowState, ChasmError> {
        let data = self.data()?;
        let run_key: RunKey = postcard::from_bytes(&data.run_key)
            .map_err(|e| ChasmError::Internal(format!("decode run key: {e}")))?;
        decode_workflow_state(run_key, &data.state).map_err(internal("decode workflow state"))
    }

    /// The callbacks as they stand.
    pub fn callbacks(&self) -> Result<Vec<CompletionCallback>, ChasmError> {
        Ok(self.state()?.completion_callbacks)
    }

    /// The completion every callback delivers.
    pub fn outcome(&self) -> Result<CallbackCompletionOutcome, ChasmError> {
        postcard::from_bytes(&self.data()?.outcome)
            .map_err(|e| ChasmError::Internal(format!("decode completion: {e}")))
    }

    /// Stage the first attempt of each callback the close scheduled. A close
    /// that scheduled none leaves nothing to do, and the execution closes.
    pub fn schedule(&mut self, ctx: &mut dyn MutableContext) -> Result<(), ChasmError> {
        let state = self.state()?;
        for (index, callback) in state.completion_callbacks.iter().enumerate() {
            if callback.state == CallbackState::Scheduled {
                stage(
                    ctx,
                    &CallbackAttempt {
                        index,
                        attempt: callback.attempt,
                    },
                )?;
            }
        }
        self.close_if_done(&state)?;
        ctx.mark_dirty()
    }

    /// Whether attempt `attempt` of callback `index` is still to be made: the
    /// callback has made that many and has neither succeeded nor failed.
    pub fn owes(&self, index: usize, attempt: u32) -> bool {
        self.callbacks().is_ok_and(|callbacks| {
            callbacks
                .get(index)
                .is_some_and(|callback| callback.attempt == attempt && pending(callback))
        })
    }

    /// Record attempt `attempt` of callback `index`, and arm the next one if
    /// it failed retryably. `false` when that attempt is no longer owed (a
    /// duplicate delivery): nothing changes.
    pub fn record(
        &mut self,
        index: usize,
        attempt: u32,
        outcome: CallbackAttemptOutcome,
        ctx: &mut dyn MutableContext,
    ) -> Result<bool, ChasmError> {
        if !self.owes(index, attempt) {
            return Ok(false);
        }
        let command = Command::CompletionCallbackAttempted(CompletionCallbackAttemptedRequest {
            callback_index: index,
            outcome,
            now: at(ctx.now_unix_nanos()),
        });
        let transition = BasicKernel
            .apply(LoadedRun::Existing(self.state()?), command)
            .map_err(|reject| {
                ChasmError::Internal(format!(
                    "the kernel refused an owed callback attempt: {reject:?}"
                ))
            })?;
        let next = transition.next_state;
        if let Some(callback) = next.completion_callbacks.get(index)
            && callback.state == CallbackState::BackingOff
            && let Some(due) = callback.next_attempt_at
        {
            stage(
                ctx,
                &CallbackRetryDue {
                    index,
                    attempt: callback.attempt,
                    fire_at_nanos: nanos(due),
                },
            )?;
        }
        self.data_mut()?.state =
            encode_workflow_state(&next).map_err(internal("encode workflow state"))?;
        self.close_if_done(&next)?;
        ctx.mark_dirty()?;
        Ok(true)
    }

    fn close_if_done(&mut self, state: &WorkflowState) -> Result<(), ChasmError> {
        if !state.completion_callbacks.iter().any(pending) {
            self.data_mut()?.lifecycle = 1;
        }
        Ok(())
    }
}

/// A callback still to be delivered: scheduled, or backing off before a retry.
fn pending(callback: &CompletionCallback) -> bool {
    matches!(
        callback.state,
        CallbackState::Scheduled | CallbackState::BackingOff
    )
}

impl Lifecycle for CallbackDelivery {
    fn lifecycle_state(&self, _ctx: &dyn Context) -> LifecycleState {
        match self.data.value().map_or(0, |d| d.lifecycle) {
            0 => LifecycleState::Running,
            _ => LifecycleState::Completed,
        }
    }
}

impl EngineComponent for CallbackDelivery {
    fn from_data(data: CallbackData) -> Self {
        Self {
            data: Field::with_value(data),
            meta: ContextMetadata::default(),
        }
    }

    fn into_data(self) -> CallbackData {
        self.data.into_value().unwrap_or_default()
    }
}

impl RootComponent for CallbackDelivery {
    // Nothing terminates a delivery: it ends when its callbacks do.
    fn terminate(
        &mut self,
        _ctx: &mut dyn MutableContext,
        _reason: &TerminateReason,
    ) -> Result<(), ChasmError> {
        Err(ChasmError::Unsupported(
            "a callback delivery ends when its callbacks do".into(),
        ))
    }

    fn context_metadata(&self) -> &ContextMetadata {
        &self.meta
    }
}

// Not a workflow: nothing to list or count.
impl SearchAttributeProvider for CallbackDelivery {
    fn search_attributes(&self) -> SearchAttributes {
        Vec::new()
    }
}

impl VisibilityContributor for CallbackDelivery {
    fn visibility_snapshot(&self) -> Option<VisibilitySnapshot> {
        None
    }
}

/// Deliver attempt `attempt` of callback `index` and record its outcome.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CallbackAttempt {
    /// The callback's index on the run.
    pub index: usize,
    /// The attempts it has made before this one.
    pub attempt: u32,
}
postcard_task!(
    CallbackAttempt,
    TaskKind::SideEffect,
    "fastpath.callback_attempt",
    |_| None
);

/// The end of a callback's backoff: its next attempt is due.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CallbackRetryDue {
    /// The callback's index on the run.
    pub index: usize,
    /// The attempts it had made when the backoff began.
    pub attempt: u32,
    /// When the next attempt is due.
    pub fire_at_nanos: i64,
}
postcard_task!(
    CallbackRetryDue,
    TaskKind::Pure,
    "fastpath.callback_retry_due",
    |t| Some(t.fire_at_nanos)
);

/// Keeps a [`CallbackAttempt`] while it is owed. Its outcome is recorded by
/// [`CallbackDelivery::record`], from the backend's delivery.
#[derive(Debug, Clone, Copy, Default)]
pub struct CallbackAttemptHandler;

impl SideEffectTaskHandler for CallbackAttemptHandler {
    type Component = CallbackDelivery;
    type Task = CallbackAttempt;

    fn validate(&self, c: &CallbackDelivery, t: &CallbackAttempt, _: &dyn Context) -> TaskValidity {
        validity(c.owes(t.index, t.attempt))
    }

    fn on_outcome(
        &self,
        _: &mut CallbackDelivery,
        _: &CallbackAttempt,
        _: &TaskOutcome,
        _: &mut dyn MutableContext,
    ) -> Result<(), ChasmError> {
        Err(ChasmError::Unsupported(
            "a callback attempt's outcome is recorded through the kernel".into(),
        ))
    }
}

/// Stages a backing-off callback's next attempt once its backoff ends.
#[derive(Debug, Clone, Copy, Default)]
pub struct CallbackRetryDueHandler;

impl PureTaskHandler for CallbackRetryDueHandler {
    type Component = CallbackDelivery;
    type Task = CallbackRetryDue;

    fn validate(
        &self,
        c: &CallbackDelivery,
        t: &CallbackRetryDue,
        _: &dyn Context,
    ) -> TaskValidity {
        validity(c.owes(t.index, t.attempt))
    }

    fn execute(
        &self,
        _: &mut CallbackDelivery,
        t: &CallbackRetryDue,
        ctx: &mut dyn MutableContext,
    ) -> Result<(), ChasmError> {
        stage(
            ctx,
            &CallbackAttempt {
                index: t.index,
                attempt: t.attempt,
            },
        )?;
        ctx.mark_dirty()
    }
}

/// The task type id the engine's dispatch sink sees for a callback attempt.
pub fn callback_attempt_type() -> u32 {
    task_type_id_for_fqn(CallbackAttempt::FQN)
}
