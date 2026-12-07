//! Delivery of closed fast-path runs' completion callbacks: the creation of a
//! run's [`CallbackDelivery`] when its close leaves
//! [`CrossRunEffect::DeliverCallbacks`] owed, and each [`CallbackAttempt`] it
//! stages.
//!
//! An attempt follows the existing runtime's `deliver_completion_callback`
//! (`tokeira-runtime`, `publisher.rs`), which follows v1.31.0's callback
//! invocation (`components/callbacks/nexus_invocation.go` @ v1.31.0): the
//! completion is built from the run's close, posted to the callback's URL
//! (a `temporal://system` URL goes to the engine's own listener), and the
//! attempt's outcome is recorded with the kernel's backoff decision. The
//! request is given 60 seconds, as there.

use std::{
    collections::HashMap,
    sync::{Arc, OnceLock, Weak},
};

use anyhow::{Result, anyhow};
use async_trait::async_trait;
use time::OffsetDateTime;
use tokeira_chasm::{
    BusinessIdPolicy, ChasmError, Component, ComponentRef, ExecutionKey, ScheduledTask, Task,
    archetype_id_for_fqn,
};
use tokeira_kernel::{
    CallbackAttemptOutcome, CallbackCompletionOutcome, CallbackSpec, CallbackState,
    CompletionCallback, WorkflowState, callback_completion_outcome, deadline_after,
};
use tokeira_runtime::{
    CompletionDeliveryOutcome, NexusCompletion, NexusCompletionFailureBody,
    NexusCompletionRuntimeConfig, chasm::SideEffectExecutor, invoke_nexus_callback,
    nexus_completion_backoff,
};
use tokeira_types::{Payload, Payloads, RunKey};

use super::{
    FastPath,
    cross_run::{FIRST_BACKOFF, MAX_BACKOFF},
};
use crate::{
    callback::{CallbackAttempt, CallbackDelivery, callback_attempt_type},
    failure,
    workflow::CrossRunEffect,
};

/// How long one delivery may take (`deliver_completion_callback`).
const DELIVERY_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(60);

/// Hands each committed [`CallbackAttempt`] to a delivery loop, as the
/// cross-run executor does with its effects.
#[derive(Debug, Default)]
pub(super) struct CallbackExecutor {
    pub(super) fast: Arc<OnceLock<Weak<FastPath>>>,
}

#[async_trait]
impl SideEffectExecutor for CallbackExecutor {
    fn task_type_id(&self) -> u32 {
        callback_attempt_type()
    }

    async fn execute(&self, key: &ExecutionKey, task: &ScheduledTask) -> Result<()> {
        let attempt = CallbackAttempt::decode(&task.payload)?;
        let weak = self
            .fast
            .get()
            .cloned()
            .ok_or_else(|| anyhow!("a callback attempt arrived before the fast path opened"))?;
        tokio::spawn(FastPath::deliver_callback(weak, key.clone(), attempt));
        Ok(())
    }
}

impl FastPath {
    /// Create the delivery of the closed run at `source`'s callbacks, unless
    /// it exists. Its request id is derived from the run, so a repeat (the
    /// close's own delivery racing the recovery at open) finds the one made.
    pub(super) async fn create_callback_delivery(&self, source: &ExecutionKey) -> Result<()> {
        let owed = self
            .read(source, |c| {
                if !c.owes(&CrossRunEffect::DeliverCallbacks) {
                    return Ok(None);
                }
                let Some(state) = c.state()? else {
                    return Ok(None);
                };
                // The close event is the run's last: nothing is appended to a
                // closed run.
                let outcome = c
                    .history()?
                    .last()
                    .and_then(|(event, _)| callback_completion_outcome(&event.kind));
                Ok(outcome.map(|outcome| (state, outcome)))
            })
            .await?;
        let Some((state, outcome)) = owed else {
            return Ok(());
        };
        let data = CallbackDelivery::initial(&state, &outcome)
            .map_err(|e| anyhow!("the callback delivery of {source:?}: {e:?}"))?;
        self.callbacks
            .start_with(
                delivery_key(&state),
                data,
                Some(format!("callbacks-{}", state.run_id.0)),
                BusinessIdPolicy::default(),
                |c, ctx| c.schedule(ctx),
            )
            .await
            .map_err(|e| anyhow!("create the callback delivery of {source:?}: {e:?}"))?;
        Ok(())
    }

    /// `state`'s callbacks as their delivery has left them, if it exists.
    pub(super) async fn delivered_callbacks(
        &self,
        state: &WorkflowState,
    ) -> Result<Option<Vec<CompletionCallback>>> {
        match self
            .callbacks
            .read(&delivery_ref(&delivery_key(state)), |c, _| c.callbacks())
            .await
        {
            Ok(callbacks) => Ok(Some(callbacks)),
            Err(ChasmError::ExecutionNotFound) => Ok(None),
            Err(error) => Err(anyhow!(
                "read the callbacks of {:?}: {error:?}",
                state.run_key
            )),
        }
    }

    /// Make `task`'s attempt, retrying with backoff while it cannot be made
    /// or recorded, until it is recorded or no longer owed.
    async fn deliver_callback(this: Weak<Self>, key: ExecutionKey, task: CallbackAttempt) {
        let mut backoff = FIRST_BACKOFF;
        loop {
            let Some(fast) = this.upgrade() else {
                return;
            };
            let outcome = fast.attempt_callback(&key, &task).await;
            let cancel = fast.cancel.clone();
            drop(fast);
            match outcome {
                Ok(()) => return,
                Err(error) => {
                    tracing::warn!(?error, ?key, ?task, "callback attempt failed; retrying");
                }
            }
            tokio::select! {
                () = cancel.cancelled() => return,
                () = tokio::time::sleep(backoff) => {}
            }
            backoff = (backoff * 2).min(MAX_BACKOFF);
        }
    }

    async fn attempt_callback(&self, key: &ExecutionKey, task: &CallbackAttempt) -> Result<()> {
        let reference = delivery_ref(key);
        let owed = self
            .callbacks
            .read(&reference, |c, _| {
                if !c.owes(task.index, task.attempt) {
                    return Ok(None);
                }
                let state = c.state()?;
                let Some(callback) = state.completion_callbacks.get(task.index).cloned() else {
                    return Ok(None);
                };
                Ok(Some((state.run_key, callback, c.outcome()?)))
            })
            .await
            .map_err(|e| anyhow!("read the callback delivery {key:?}: {e:?}"))?;
        let Some((run_key, callback, outcome)) = owed else {
            return Ok(());
        };
        let CallbackSpec::Nexus { url, header } = &callback.spec;
        let headers: HashMap<String, String> = header
            .iter()
            .map(|(name, value)| (name.clone(), value.clone()))
            .collect();
        let delivery = tokio::select! {
            biased;
            // Stopping: the attempt stays owed, and the next open delivers it.
            () = self.cancel.cancelled() => return Ok(()),
            result = tokio::time::timeout(
                DELIVERY_TIMEOUT,
                invoke_nexus_callback(
                    self.nexus.completions.as_ref(),
                    &self.nexus.completion_config,
                    url,
                    &headers,
                    completion(&outcome),
                    &callback.links,
                ),
            ) => result.unwrap_or_else(|_| Err(anyhow!("callback delivery timed out"))),
        };
        let recorded = attempt_outcome(
            &self.nexus.completion_config,
            run_key,
            task.index,
            &callback,
            delivery,
            OffsetDateTime::now_utc(),
        );
        match self
            .callbacks
            .update(&reference, |c, ctx| {
                c.record(task.index, task.attempt, recorded.clone(), ctx)
            })
            .await
        {
            // A delivery that closed since cannot owe this attempt.
            Ok(_) | Err(ChasmError::ExecutionClosed) => Ok(()),
            Err(error) => Err(anyhow!("record a callback attempt on {key:?}: {error:?}")),
        }
    }
}

/// The key of the delivery execution of `state`'s callbacks: the run's own
/// namespace and run id, under [`CallbackDelivery::business_id`].
fn delivery_key(state: &WorkflowState) -> ExecutionKey {
    let run_id = state.run_id.0.to_string();
    ExecutionKey::new(
        state.namespace_id.0.to_string(),
        CallbackDelivery::business_id(&run_id),
        run_id,
    )
}

fn delivery_ref(key: &ExecutionKey) -> ComponentRef {
    ComponentRef::new(
        key.clone(),
        archetype_id_for_fqn(CallbackDelivery::FQN),
        Default::default(),
        Vec::new(),
        Default::default(),
    )
}

/// The completion a callback delivers for the run's close, with the failure
/// v1.31.0 builds for each kind of close (`GetNexusCompletion`,
/// `service/history/workflow/mutable_state_impl.go` @ v1.31.0), as the
/// existing runtime builds it (`publisher.rs`, `synth_*_failure`).
fn completion(outcome: &CallbackCompletionOutcome) -> NexusCompletion {
    let body = |message: &str, failure: Payload| {
        NexusCompletionFailureBody {
            message: message.to_owned(),
            failure,
        }
        .encode()
    };
    match outcome {
        CallbackCompletionOutcome::Success { result } => {
            NexusCompletion::Succeeded(Payloads(result.iter().cloned().collect()))
        }
        CallbackCompletionOutcome::Failed { failure } => {
            NexusCompletion::Failed(body("operation failed", failure.clone()))
        }
        CallbackCompletionOutcome::Canceled { details } => NexusCompletion::Canceled(body(
            "operation canceled",
            failure::payload(&failure::canceled(
                "operation canceled".to_owned(),
                details.as_ref(),
            )),
        )),
        CallbackCompletionOutcome::Terminated => NexusCompletion::Failed(body(
            "operation terminated",
            failure::payload(&failure::terminated("operation terminated".to_owned())),
        )),
        // v1.31.0 leaves the timeout type out: "it's not particularly
        // interesting to a Nexus caller" (`mutable_state_impl.go:124-133`).
        CallbackCompletionOutcome::TimedOut => NexusCompletion::Failed(body(
            "operation timed out",
            failure::payload(&failure::untyped_timeout(
                "operation exceeded internal timeout".to_owned(),
            )),
        )),
        // The kernel fires no callback on a continue-as-new (the successor
        // carries the callbacks), so this is unreachable from a close; it is
        // mapped as the existing runtime maps it.
        CallbackCompletionOutcome::ContinuedAsNew => NexusCompletion::Failed(body(
            "operation continued as new",
            failure::payload(&failure::application(
                "operation completed by continue-as-new".to_owned(),
                "NexusOperationContinuedAsNew",
                true,
                None,
            )),
        )),
    }
}

/// What an attempt's delivery result records: success, a failure that ends
/// the callback, or one retried after the configured backoff, unless that
/// would pass the configured attempt limit. The jitter seed is the existing
/// runtime's, so retries of distinct callbacks spread out alike.
fn attempt_outcome(
    config: &NexusCompletionRuntimeConfig,
    run_key: RunKey,
    index: usize,
    callback: &CompletionCallback,
    delivery: Result<CompletionDeliveryOutcome>,
    now: OffsetDateTime,
) -> CallbackAttemptOutcome {
    let failure = |detail: &str| {
        failure::payload(&failure::application(
            detail.to_owned(),
            "NexusCompletionDeliveryFailure",
            false,
            None,
        ))
    };
    let detail = match delivery {
        Ok(CompletionDeliveryOutcome::Delivered) => return CallbackAttemptOutcome::Succeeded,
        Ok(CompletionDeliveryOutcome::NonRetryableError { detail }) => {
            return CallbackAttemptOutcome::NonRetryableFailure {
                failure: failure(&detail),
            };
        }
        Ok(CompletionDeliveryOutcome::RetryableError { detail }) => detail,
        Err(error) => format!("nexus completion delivery error: {error}"),
    };
    let next_attempt = callback.attempt + 1;
    if config.retry_max_attempts != 0 && next_attempt >= config.retry_max_attempts {
        return CallbackAttemptOutcome::NonRetryableFailure {
            failure: failure(&detail),
        };
    }
    let jitter_seed = (run_key.0.as_u128() as u64) ^ (index as u64).rotate_left(1);
    CallbackAttemptOutcome::RetryableFailure {
        failure: failure(&detail),
        next_attempt_at: deadline_after(
            now,
            nexus_completion_backoff(config, next_attempt, jitter_seed),
        ),
    }
}

/// Whether `state` closed with callbacks its delivery holds: the close
/// schedules each, so any not in standby has moved there.
pub(super) fn delivers_callbacks(state: &WorkflowState) -> bool {
    !state.is_open()
        && state
            .completion_callbacks
            .iter()
            .any(|callback| callback.state != CallbackState::Standby)
}
