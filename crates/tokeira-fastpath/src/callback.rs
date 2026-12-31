//! How far the completion callbacks of a run that has closed are.
//!
//! A workflow that a Nexus handler has started carries callbacks. When it closes, each of them is
//! told how it ended, and is told again until it takes that or refuses it for good
//! (`chasm/lib/callback/statemachine.go @ v1.32.0`). A describe of the workflow shows each
//! attempt.
//!
//! **They are an execution of their own.** The CHASM engine takes no change of an execution that
//! has closed, so the attempts can't be recorded in the run. They are recorded beside it, in a
//! [`CallbackDelivery`]. That has the run's workflow ID, so it is in the same log, and its own run
//! ID follows from the run ([`delivery_key`]), so whoever knows the one finds the other. The first
//! attempt that is recorded creates it.
//!
//! **It holds only what an attempt changes.** What is sent, and where to, is in the run. The run
//! therefore stays for as long as it owes a callback, and both are deleted together. So an attempt
//! writes a few dozen bytes, however large the result is that it has delivered.
//!
//! **A workflow ID can have several.** The next run of a workflow can close while a callback of
//! the one before still waits for its next attempt. So a delivery never keeps another one from
//! starting ([`Lifecycle::lifecycle_for_start`]).

use anyhow::{Context as _, Result, bail};
use tokeira_chasm::{
    ChasmError, Component, Context, ContextMetadata, EngineComponent, ExecutionKey, Field,
    Lifecycle, LifecycleState, MutableContext, RootComponent, SearchAttributeProvider,
    SearchAttributes, TerminateReason, VisibilityContributor, VisibilitySnapshot,
    archetype_id_for_fqn,
};
use tokeira_chasm_derive::Component;
use tokeira_kernel::{
    BasicKernel, CallbackState, Command, CompletionCallback, CompletionCallbackAttemptedRequest,
    Kernel as _, LoadedRun, WorkflowState,
};
use tokeira_proto::conversions::common::payload_to_failure;
use tokeira_runtime::attempt_failure_payload;
use tokeira_types::{RunId, dsql_spread_uuid};

use crate::workflow::{at, nanos};

/// What a delivery stores: how far each callback of the run is, in the run's order.
#[derive(Clone, PartialEq, prost::Message)]
pub(crate) struct CallbackData {
    /// One entry for each callback.
    #[prost(message, repeated, tag = "1")]
    pub callbacks: Vec<Progress>,
}

/// How far a callback is.
#[derive(Clone, PartialEq, prost::Message)]
pub(crate) struct Progress {
    /// What is to happen with it, as a number of its own ([`state_code`]).
    #[prost(uint32, tag = "1")]
    pub state: u32,
    /// How many attempts it has had.
    #[prost(uint32, tag = "2")]
    pub attempts: u32,
    /// When the last attempt ended, in Unix nanoseconds.
    #[prost(int64, optional, tag = "3")]
    pub attempted_at: Option<i64>,
    /// Why the last attempt failed, if it did.
    #[prost(string, optional, tag = "4")]
    pub failure: Option<String>,
    /// When the next attempt is due, in Unix nanoseconds, if there is to be one.
    #[prost(int64, optional, tag = "5")]
    pub next_attempt_at: Option<i64>,
}

/// The number of a callback's state in the store. It never changes its meaning.
fn state_code(state: &CallbackState) -> u32 {
    match state {
        CallbackState::Standby => 0,
        CallbackState::Scheduled => 1,
        CallbackState::BackingOff => 2,
        CallbackState::Failed => 3,
        CallbackState::Succeeded => 4,
        CallbackState::Blocked => 5,
    }
}

fn state_from_code(code: u32) -> Result<CallbackState> {
    Ok(match code {
        0 => CallbackState::Standby,
        1 => CallbackState::Scheduled,
        2 => CallbackState::BackingOff,
        3 => CallbackState::Failed,
        4 => CallbackState::Succeeded,
        5 => CallbackState::Blocked,
        _ => bail!("a callback has a state with the unknown number {code}"),
    })
}

/// Whether another attempt at `callback` is to be made, now or later.
pub(crate) fn is_owed(callback: &CompletionCallback) -> bool {
    matches!(
        callback.state,
        CallbackState::Scheduled | CallbackState::BackingOff
    )
}

impl Progress {
    fn of(callback: &CompletionCallback) -> Self {
        Self {
            state: state_code(&callback.state),
            attempts: callback.attempt,
            attempted_at: callback.last_attempt_complete_time.map(nanos),
            failure: callback
                .last_attempt_failure
                .as_ref()
                .map(|failure| payload_to_failure(failure).message),
            next_attempt_at: callback.next_attempt_at.map(nanos),
        }
    }

    fn show(&self, callback: &mut CompletionCallback) -> Result<()> {
        callback.state = state_from_code(self.state)?;
        callback.attempt = self.attempts;
        callback.last_attempt_complete_time = self.attempted_at.map(at);
        callback.next_attempt_at = self.next_attempt_at.map(at);
        let over = callback.state == CallbackState::Failed;
        callback.last_attempt_failure = self
            .failure
            .as_ref()
            .map(|failure| attempt_failure_payload(failure, over));
        Ok(())
    }
}

/// The deliveries of the callbacks of one run that has closed (archetype `"fastpath.callbacks"`).
#[derive(Component)]
#[chasm(fqn = "fastpath.callbacks")]
#[derive(Debug)]
pub(crate) struct CallbackDelivery {
    #[chasm(data)]
    data: Field<CallbackData>,
    #[chasm(transient)]
    meta: ContextMetadata,
}

/// The kind of execution that a [`CallbackDelivery`] is.
pub(crate) fn delivery_archetype() -> u32 {
    archetype_id_for_fqn(CallbackDelivery::FQN)
}

/// Where the callbacks of `run` are, which has closed.
#[must_use]
pub(crate) fn delivery_key(run: &WorkflowState) -> ExecutionKey {
    let own = RunId(dsql_spread_uuid(&[
        b"fast-path-callbacks",
        run.run_key.0.as_bytes(),
    ]));
    ExecutionKey::new(
        run.namespace_id.0.to_string(),
        run.workflow_id.0.clone(),
        own.0.to_string(),
    )
}

impl CallbackDelivery {
    /// The callbacks of `run` as its close has left them.
    pub(crate) fn initial(run: &WorkflowState) -> CallbackData {
        CallbackData {
            callbacks: run.completion_callbacks.iter().map(Progress::of).collect(),
        }
    }

    fn progress(&self) -> &[Progress] {
        self.data.value().map_or(&[], |data| &data.callbacks)
    }

    /// Bring the callbacks of `run` to where they are.
    ///
    /// # Errors
    ///
    /// If they aren't those of the run, or a later release has given one a state that this one
    /// doesn't know.
    pub(crate) fn show(&self, run: &mut WorkflowState) -> Result<()> {
        let (own, callbacks) = (self.progress(), &mut run.completion_callbacks);
        if own.len() != callbacks.len() {
            bail!(
                "a run with {} callbacks has deliveries for {}",
                callbacks.len(),
                own.len()
            );
        }
        for (progress, callback) in own.iter().zip(callbacks) {
            progress.show(callback)?;
        }
        Ok(())
    }

    /// Record an attempt at one of the callbacks of `run`, and give the callback as it is then.
    /// `attempts` is how many it had before that. If it has had others by now, nothing changes,
    /// and the answer is `None`.
    ///
    /// # Errors
    ///
    /// As [`Self::show`].
    pub(crate) fn record(
        &mut self,
        mut run: WorkflowState,
        attempts: u32,
        attempted: CompletionCallbackAttemptedRequest,
    ) -> Result<Option<CompletionCallback>> {
        self.show(&mut run)?;
        let index = attempted.callback_index;
        let owed = run.completion_callbacks.get(index).is_some_and(is_owed);
        if !owed || run.completion_callbacks[index].attempt != attempts {
            return Ok(None);
        }
        let mut next = BasicKernel
            .apply(
                LoadedRun::Existing(run),
                Command::CompletionCallbackAttempted(attempted),
            )
            .map_err(|reject| anyhow::anyhow!("the kernel refuses a callback: {reject:?}"))?
            .next_state;
        let callback = next.completion_callbacks.swap_remove(index);
        let data = self.data.value_mut().context("a delivery without data")?;
        data.callbacks[index] = Progress::of(&callback);
        Ok(Some(callback))
    }
}

impl Lifecycle for CallbackDelivery {
    fn lifecycle_state(&self, _: &dyn Context) -> LifecycleState {
        let goes_on = [&CallbackState::Scheduled, &CallbackState::BackingOff].map(state_code);
        match self.progress().iter().any(|it| goes_on.contains(&it.state)) {
            true => LifecycleState::Running,
            false => LifecycleState::Completed,
        }
    }

    // The deliveries of the workflow's next run don't wait for these.
    fn lifecycle_for_start(&self, _: &dyn Context) -> LifecycleState {
        LifecycleState::Completed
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
    fn terminate(
        &mut self,
        _: &mut dyn MutableContext,
        _: &TerminateReason,
    ) -> Result<(), ChasmError> {
        Err(ChasmError::Unsupported(
            "deliveries end when their callbacks do".into(),
        ))
    }

    fn context_metadata(&self) -> &ContextMetadata {
        &self.meta
    }
}

// It is no workflow, so nobody lists or counts it.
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

#[cfg(test)]
mod tests {
    use time::Duration;
    use tokeira_kernel::{CallbackAttemptOutcome, CallbackSpec};
    use tokeira_runtime::chasm::TransitionContext;

    use super::*;
    use crate::testing::workflows::{callback, closed_with_callbacks};

    fn delivery(run: &WorkflowState) -> CallbackDelivery {
        CallbackDelivery::from_data(CallbackDelivery::initial(run))
    }

    fn attempted(index: usize, failure: Option<(&str, i64)>) -> CompletionCallbackAttemptedRequest {
        let now = at(1_000);
        let outcome = match failure {
            None => CallbackAttemptOutcome::Succeeded,
            Some((why, 0)) => CallbackAttemptOutcome::NonRetryableFailure {
                failure: attempt_failure_payload(why, true),
            },
            Some((why, pause)) => CallbackAttemptOutcome::RetryableFailure {
                failure: attempt_failure_payload(why, false),
                next_attempt_at: now + Duration::nanoseconds(pause),
            },
        };
        CompletionCallbackAttemptedRequest {
            callback_index: index,
            outcome,
            now,
        }
    }

    // A describe shows the same after a restart as before it, so what is stored has to give back
    // each field that an attempt changes.
    #[test]
    fn what_is_stored_shows_the_callback_as_the_kernel_has_left_it() {
        let run = closed_with_callbacks(vec![callback("http://a"), callback("http://b")]);
        for (index, failure) in [
            (0, None),
            (1, Some(("busy", 500))),
            (0, Some(("no such operation", 0))),
        ] {
            let mut delivery = delivery(&run);
            let recorded = delivery.record(run.clone(), 0, attempted(index, failure));
            let recorded = recorded.unwrap().expect("the attempt was owed");
            let mut shown = run.clone();
            CallbackDelivery::from_data(delivery.into_data())
                .show(&mut shown)
                .unwrap();
            assert_eq!(shown.completion_callbacks[index], recorded);
            let other = 1 - index;
            assert_eq!(
                shown.completion_callbacks[other],
                run.completion_callbacks[other]
            );
        }
    }

    #[test]
    fn an_attempt_counts_once() {
        let run = closed_with_callbacks(vec![callback("http://a")]);
        let mut delivery = delivery(&run);
        let mut record = |attempts, failure| {
            let attempted = attempted(0, failure);
            let recorded = delivery.record(run.clone(), attempts, attempted).unwrap();
            recorded.map(|callback| (callback.attempt, callback.state))
        };
        let busy = Some(("busy", 500));
        assert_eq!(record(0, busy), Some((1, CallbackState::BackingOff)));
        assert_eq!(record(0, busy), None);
        assert_eq!(record(1, None), Some((2, CallbackState::Succeeded)));
        assert_eq!(record(2, busy), None);
    }

    #[test]
    fn a_delivery_goes_on_until_each_callback_is_done_and_keeps_no_other_one_from_starting() {
        let run = closed_with_callbacks(vec![callback("http://a"), callback("http://b")]);
        let mut delivery = delivery(&run);
        let ctx = TransitionContext::new(delivery_key(&run), Default::default(), 0);
        for (index, state) in [(0, LifecycleState::Running), (1, LifecycleState::Completed)] {
            assert_eq!(delivery.lifecycle_state(&ctx), LifecycleState::Running);
            assert_eq!(
                delivery.lifecycle_for_start(&ctx),
                LifecycleState::Completed
            );
            delivery
                .record(run.clone(), 0, attempted(index, None))
                .unwrap();
            assert_eq!(delivery.lifecycle_state(&ctx), state);
        }
    }

    // The bytes of an attempt don't grow with what is delivered.
    #[test]
    fn a_delivery_stores_neither_the_address_nor_the_result() {
        let mut run = closed_with_callbacks(vec![callback("http://a")]);
        let CallbackSpec::Nexus { url, .. } = &mut run.completion_callbacks[0].spec;
        *url = "http://caller.test/".to_owned() + &"x".repeat(10_000);
        let mut delivery = delivery(&run);
        delivery
            .record(run, 0, attempted(0, Some(("busy", 500))))
            .unwrap();
        assert!(prost::Message::encoded_len(&delivery.into_data()) < 60);
    }

    #[test]
    fn a_state_of_a_later_release_is_an_error() {
        let mut run = closed_with_callbacks(vec![callback("http://a")]);
        let mut data = CallbackDelivery::initial(&run);
        data.callbacks[0].state = 77;
        let error = CallbackDelivery::from_data(data)
            .show(&mut run)
            .unwrap_err();
        assert!(error.to_string().contains("77"), "{error}");
    }
}
