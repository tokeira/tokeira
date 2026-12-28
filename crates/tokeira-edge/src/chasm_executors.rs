//! Post-commit activity effects: matching dispatch, staged starts, and completion
//! delivery. Executors hold weak engine handles to avoid engine–sink ownership
//! cycles; durable outboxes remain the authority across retries and restarts.

#[cfg(test)]
mod tests;

use std::{
    hash::{DefaultHasher, Hash, Hasher},
    sync::{Arc, Weak},
};

use async_trait::async_trait;
use prost::Message as _;
use tokeira_chasm::{
    BusinessIdPolicy, ChasmError, Component as _, ComponentRef, ExecutionKey, ScheduledTask,
    StartActivityTask, Task, TaskId, TaskOutcome, VersionedTransition, archetype_id_for_fqn,
    task_type_id_for_fqn,
};
use tokeira_chasm_activity::{
    ActivityCallback, ActivityConfig, ActivityExecution, ActivityState, ActivityStatus,
    CallbackSpec, CallbackTarget, DELIVER_CALLBACK_TASK_ID, DISPATCH_TASK_ID, DeliverCallback,
    DispatchTask, NexusTarget, activity_callback,
    callbacks::{decode_task_id, encode_task_id},
    non_retryable_delivery_failure, retryable_delivery_failure,
    statemachine::terminal_outcome,
};
use tokeira_projection::SearchAttributeLookup;
use tokeira_proto::{
    common::SearchAttributes,
    conversions::common::{failure_to_payload, payload_to_domain},
    enums::CallbackState,
    failure::{ApplicationFailureInfo, Failure, failure::FailureInfo},
    public::temporal::api::sdk::v1::UserMetadata,
};
use tokeira_runtime::{
    CompletionCallbackTrackingState, CompletionContext, CompletionDeliveryOutcome, NexusCompletion,
    NexusCompletionClient, NexusCompletionRuntimeConfig,
    chasm::{
        CallbackAttempt, CallbackSender, ChasmEngine, Engine, OutcomeApplied, SideEffectExecutor,
    },
    completion_failure_body, invoke_nexus_callback, nexus_completion_backoff,
};
use tokio::sync::Notify;

use crate::{
    chasm_activity::{
        ActivityDispatchQueue, DispatchEntry, StartActivity, defaulted_retry_policy,
        retry_policy_fields, start_activity,
    },
    errors::EdgeError,
    grpc::payload_limits,
    namespace_cache::NamespaceCache,
    search_attribute_admission,
    workflow_service::VisibilityApi,
};

/// Advertises committed activity attempts to matching. The root supplies the
/// version target because adding it to the persisted postcard dispatch payload
/// would break decoding of outboxes created before this release.
#[derive(Debug)]
pub struct ActivityDispatchExecutor {
    engine: Weak<ChasmEngine>,
    queue: Arc<ActivityDispatchQueue>,
    #[cfg(test)]
    component_reads: std::sync::atomic::AtomicUsize,
}

/// Delivers task type 6 through either Nexus or an Internal return address. Both
/// arms record their attempt through the held activity task's generic outcome fence.
///
/// Executing a task only hands it to the [`CallbackSender`], which runs the attempt in
/// the background. A clone is what each attempt works with.
#[derive(Clone)]
pub struct DeliverCallbackExecutor {
    engine: Weak<ChasmEngine>,
    client: Arc<dyn NexusCompletionClient>,
    config: NexusCompletionRuntimeConfig,
    namespaces: Arc<dyn NamespaceCache>,
    sender: CallbackSender,
    own: Option<(CompletionCallbackTrackingState, Arc<Notify>)>,
}

/// The address of v1.32.0's deliveries within the server
/// (`chasm/nexus_completion.go:13 @ v1.32.0`). They share their places like those to
/// any other address.
const INTERNAL_ADDRESS: &str = "temporal://internal";

/// How long an attempt waits for its receiver, whatever the client.
///
/// A callback request has ten seconds (`callback.request.timeout`,
/// `chasm/lib/callback/config.go:23-27 @ v1.32.0`). The HTTP client keeps them itself,
/// and the second on top lets its error arrive, which says more than this limit's. The
/// client of an embedded engine calls the engine and has no limit of its own.
const LONGEST_DELIVERY: std::time::Duration = std::time::Duration::from_secs(11);

impl std::fmt::Debug for DeliverCallbackExecutor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DeliverCallbackExecutor")
            .field("config", &self.config)
            .finish_non_exhaustive()
    }
}

impl DeliverCallbackExecutor {
    /// Use the workflow plane's client, retry policy and edge namespace cache.
    pub fn new(
        engine: Weak<ChasmEngine>,
        client: Arc<dyn NexusCompletionClient>,
        config: NexusCompletionRuntimeConfig,
        namespaces: Arc<dyn NamespaceCache>,
        sender: CallbackSender,
    ) -> Self {
        Self {
            engine,
            client,
            config,
            namespaces,
            sender,
            own: None,
        }
    }

    /// Hold back the node's callbacks to itself for as long as `workflows` does it
    /// ([`CompletionCallbackTrackingState::holds`]).
    ///
    /// An attempt would wait for the shard, and in the end count as a failed one. The
    /// task of a callback held back stays pending. `held_back` is notified each time,
    /// and the caller then has to rebuild the outboxes a little later.
    #[must_use]
    pub fn hold_own_like(
        mut self,
        workflows: CompletionCallbackTrackingState,
        held_back: Arc<Notify>,
    ) -> Self {
        self.own = Some((workflows, held_back));
        self
    }

    fn holds(&self, target: &NexusTarget) -> bool {
        let Some((workflows, held_back)) = &self.own else {
            return false;
        };
        let holds = workflows.holds(&target.url, &target.header);
        if holds {
            held_back.notify_one();
        }
        holds
    }

    fn retry_failure(
        &self,
        engine: &ChasmEngine,
        key: &ExecutionKey,
        callback: &ActivityCallback,
        detail: &str,
    ) -> TaskOutcome {
        let attempt = u32::try_from(callback.attempt)
            .unwrap_or_default()
            .saturating_add(1);
        if self.config.retry_max_attempts != 0 && attempt >= self.config.retry_max_attempts {
            non_retryable_delivery_failure(application_failure(detail, true))
        } else {
            let delay =
                nexus_completion_backoff(&self.config, attempt, callback_seed(key, &callback.id));
            let deadline = i128::from(engine.now())
                .saturating_add(delay.whole_nanoseconds())
                .clamp(i128::from(i64::MIN), i128::from(i64::MAX))
                as i64;
            retryable_delivery_failure(application_failure(detail, false), deadline)
        }
    }

    /// Make one attempt from the read of the activity to the commit of its outcome.
    ///
    /// Whenever this ends without an outcome, the task stays pending and the outbox
    /// scan hands it over again.
    async fn deliver(
        &self,
        key: &ExecutionKey,
        id: TaskId,
        wanted: &DeliverCallback,
        mut attempt: CallbackAttempt,
    ) -> anyhow::Result<()> {
        // A stop drops what only waits. What writes to the store runs to its end: the
        // database can still commit a write that nobody waits for any more, and by
        // then the store may have its next owner.
        let stop = attempt.stopping();
        let Some(ready) = stop
            .run_until_cancelled(self.ready(key, wanted, &mut attempt))
            .await
        else {
            return Ok(());
        };
        let Some((state, callback)) = ready? else {
            return Ok(());
        };
        let outcome = match &callback.target {
            Some(activity_callback::Target::Nexus(target)) => {
                let delivery = self.nexus_delivery(key, state, target, &mut attempt);
                let Some(delivery) = stop.run_until_cancelled(delivery).await else {
                    return Ok(());
                };
                self.nexus_outcome(key, &callback, delivery)
            }
            Some(activity_callback::Target::Internal(target)) => {
                let Some(engine) = self.engine.upgrade() else {
                    return Ok(());
                };
                let result = self.internal_delivery(&engine, target, &state).await;
                Some(self.internal_outcome(&engine, key, &callback, result))
            }
            None => Some(non_retryable_delivery_failure(application_failure(
                "callback target is missing",
                true,
            ))),
        };
        let _turn = attempt.turn().await;
        let (Some(outcome), Some(engine)) = (outcome, self.engine.upgrade()) else {
            tracing::debug!(?key, "callback delivery engine has stopped");
            return Ok(());
        };
        match engine
            .apply_side_effect_outcome(key, DELIVER_CALLBACK_TASK_ID, id, outcome)
            .await?
        {
            OutcomeApplied::Applied(_) => {}
            OutcomeApplied::NotHeld | OutcomeApplied::ExecutionMissing => {
                tracing::debug!(?key, task_id = ?id, "callback attempt is no longer held")
            }
        }
        Ok(())
    }

    /// The activity and its callback once the attempt may begin, or `None` if it may
    /// not begin now or is no longer due.
    async fn ready(
        &self,
        key: &ExecutionKey,
        wanted: &DeliverCallback,
        attempt: &mut CallbackAttempt,
    ) -> anyhow::Result<Option<(ActivityState, ActivityCallback)>> {
        let Some((state, callback)) = attempt.read(self.scheduled(key, wanted)).await? else {
            return Ok(None);
        };
        let address = match &callback.target {
            Some(activity_callback::Target::Nexus(target)) if self.holds(target) => {
                return Ok(None);
            }
            Some(activity_callback::Target::Nexus(target)) => target.url.clone(),
            Some(activity_callback::Target::Internal(_)) | None => INTERNAL_ADDRESS.to_owned(),
        };
        // The state holds the activity's result, which is too much to keep for all that
        // wait. By the end of a wait it may be old too.
        let mut read = Some((state, callback));
        if !attempt.place(&address, || read = None).await {
            return Ok(None);
        }
        match read {
            Some(read) => Ok(Some(read)),
            None => attempt.read(self.scheduled(key, wanted)).await,
        }
    }

    /// The activity and the callback that `wanted` names, if that attempt is due.
    async fn scheduled(
        &self,
        key: &ExecutionKey,
        wanted: &DeliverCallback,
    ) -> anyhow::Result<Option<(ActivityState, ActivityCallback)>> {
        let Some(engine) = self.engine.upgrade() else {
            tracing::debug!(?key, "callback delivery engine has stopped");
            return Ok(None);
        };
        let snapshot = match engine.read_component(key).await {
            Ok(snapshot) => snapshot,
            Err(ChasmError::ExecutionNotFound) => {
                tracing::debug!(?key, "callback activity is gone");
                return Ok(None);
            }
            Err(error) => return Err(error.into()),
        };
        let state = ActivityState::decode(
            snapshot
                .data
                .as_deref()
                .ok_or_else(|| anyhow::anyhow!("activity root has no data"))?,
        )?;
        let callback = state.callbacks.iter().find(|callback| {
            callback.id == wanted.callback_id
                && callback.state() == CallbackState::Scheduled
                && callback.attempt == wanted.stamp
        });
        Ok(callback.cloned().map(|callback| (state, callback)))
    }

    /// Ask the receiver, for [`LONGEST_DELIVERY`] at most, and tell `attempt` how it
    /// answered.
    async fn nexus_delivery(
        &self,
        key: &ExecutionKey,
        state: ActivityState,
        target: &NexusTarget,
        attempt: &mut CallbackAttempt,
    ) -> anyhow::Result<CompletionDeliveryOutcome> {
        // Retries preserve the original schedule time
        // (chasm/lib/activity/activity.go:532-543 @ v1.32.0).
        let time = |nanos| time::OffsetDateTime::from_unix_timestamp_nanos(i128::from(nanos));
        let start_time = Some(time(state.scheduled_time_nanos)?);
        let close_time = Some(time(state.close_time_nanos)?);
        let upgrade_unfinished = self
            .own
            .as_ref()
            .is_some_and(|(callbacks, _)| callbacks.upgrade_unfinished());
        let completion = activity_completion(&state, &target.url, upgrade_unfinished)?;
        // Up to 500 attempts wait for their receivers at once. Each keeps what it sends,
        // not the activity's input and heartbeat details as well.
        drop(state);
        let mut links = Vec::new();
        match self.namespaces.get_by_id(&key.namespace_id).await? {
            Some(namespace) if !namespace.is_deleted() => {
                links.push(tokeira_kernel::Link::Activity {
                    namespace: namespace.name,
                    activity_id: key.business_id.clone(),
                    run_id: key.run_id.clone(),
                })
            }
            // Links are best-effort headers, not completion-resolution authority.
            // A missing/tombstoned namespace must not prevent delivering the result.
            _ => tracing::debug!(
                ?key,
                "activity completion omits unavailable namespace back-link"
            ),
        }
        // The completion identifies the activity itself. Registration links
        // describe the callback and do not belong on the caller's start event.
        let context = CompletionContext {
            header: &target.header,
            links: &links,
            start_time,
            close_time,
        };
        let delivery = tokio::time::timeout(
            LONGEST_DELIVERY,
            invoke_nexus_callback(
                self.client.as_ref(),
                &self.config,
                &target.url,
                completion,
                &context,
            ),
        )
        .await
        .unwrap_or_else(|_| Err(anyhow::anyhow!("callback delivery timed out")));
        // Only what may do better later speaks against the address
        // (chasm/lib/callback/invocable_outbound.go:31-36 @ v1.32.0).
        attempt.answered(matches!(
            delivery,
            Err(_) | Ok(CompletionDeliveryOutcome::RetryableError { .. })
        ));
        delivery
    }

    /// What `delivery` means for the callback, or `None` if the engine is gone.
    fn nexus_outcome(
        &self,
        key: &ExecutionKey,
        callback: &ActivityCallback,
        delivery: anyhow::Result<CompletionDeliveryOutcome>,
    ) -> Option<TaskOutcome> {
        let detail = match delivery {
            Ok(CompletionDeliveryOutcome::Delivered) => {
                return Some(TaskOutcome::Completed {
                    payload: Vec::new(),
                });
            }
            Ok(CompletionDeliveryOutcome::NonRetryableError { detail }) => {
                return Some(non_retryable_delivery_failure(application_failure(
                    &detail, true,
                )));
            }
            Ok(CompletionDeliveryOutcome::RetryableError { detail }) => detail,
            Err(error) => format!("nexus completion delivery error: {error}"),
        };
        let engine = self.engine.upgrade()?;
        Some(self.retry_failure(&engine, key, callback, &detail))
    }

    async fn internal_delivery(
        &self,
        engine: &ChasmEngine,
        target: &tokeira_chasm_activity::InternalTarget,
        state: &ActivityState,
    ) -> Result<OutcomeApplied, ChasmError> {
        let reference = ComponentRef::decode(&target.component_ref)?;
        let task = decode_task_id(&target.task_id)?;
        let outcome = terminal_outcome(state).ok_or_else(|| {
            ChasmError::Validation("activity callback has no terminal outcome".into())
        })?;
        let result = engine
            .apply_side_effect_outcome(&reference.execution_key, target.task_type_id, task, outcome)
            .await?;
        if matches!(result, OutcomeApplied::ExecutionMissing) {
            return Err(ChasmError::Validation(format!(
                "callback target execution is missing: {:?}",
                reference.execution_key
            )));
        }
        Ok(result)
    }

    fn internal_outcome(
        &self,
        engine: &ChasmEngine,
        key: &ExecutionKey,
        callback: &ActivityCallback,
        result: Result<OutcomeApplied, ChasmError>,
    ) -> TaskOutcome {
        match result {
            // NotHeld includes the crash window after the parent commit and
            // before this activity's attempt commit: replay completes locally.
            Ok(OutcomeApplied::Applied(_) | OutcomeApplied::NotHeld) => TaskOutcome::Completed {
                payload: Vec::new(),
            },
            // A store that failed says nothing about the target. Giving up here would lose
            // the completion for good, so it is delivered again, as v1.32.0 does for
            // `UNAVAILABLE` and `RESOURCE_EXHAUSTED`
            // (chasm/lib/callback/invocable_internal.go:105-131 @ v1.32.0).
            Err(
                error @ (ChasmError::RetriesExhausted { .. }
                | ChasmError::StoreConflict(_)
                | ChasmError::StoreUnavailable(_)
                | ChasmError::StoreAtCapacity
                | ChasmError::Unavailable(_)),
            ) => self.retry_failure(engine, key, callback, &error.to_string()),
            Err(error) => {
                non_retryable_delivery_failure(application_failure(&error.to_string(), true))
            }
            Ok(OutcomeApplied::ExecutionMissing) => {
                unreachable!("internal delivery names missing targets in its error")
            }
        }
    }
}

fn callback_seed(key: &ExecutionKey, callback_id: &str) -> u64 {
    let mut seed = DefaultHasher::new();
    key.hash(&mut seed);
    callback_id.hash(&mut seed);
    seed.finish()
}

/// How the activity ended, for the callback address `url`.
/// See [`completion_failure_body`] for `upgrade_unfinished`.
fn activity_completion(
    state: &ActivityState,
    url: &str,
    upgrade_unfinished: bool,
) -> anyhow::Result<NexusCompletion> {
    if state.status() == ActivityStatus::Completed {
        // Nexus activity completion carries only the first result payload
        // (`chasm/lib/activity/activity.go:549–556 @ v1.32.0`); the workflow
        // publisher deliberately forwards its entire result collection.
        let payloads = tokeira_proto::common::Payloads::decode(state.result.as_slice())?;
        return Ok(NexusCompletion::Succeeded(tokeira_types::Payloads(
            payloads
                .payloads
                .first()
                .map(payload_to_domain)
                .into_iter()
                .collect(),
        )));
    }
    anyhow::ensure!(
        state.status().is_terminal(),
        "activity callback has no terminal outcome"
    );
    let mut failure = if state.outcome_failure().is_empty() {
        Failure {
            message: state.failure.clone(),
            ..Default::default()
        }
    } else {
        Failure::decode(state.outcome_failure())?
    };
    let canceled = state.status() == ActivityStatus::Canceled;
    // The close stores the parts of these two failures, not their encoded form
    // (chasm/lib/activity/statemachine.go:301-313,363-376 @ v1.32.0).
    if canceled {
        failure.failure_info = Some(FailureInfo::CanceledFailureInfo(
            tokeira_proto::failure::CanceledFailureInfo {
                identity: state.cancel_identity.clone(),
                details: if state.canceled_details.is_empty() {
                    None
                } else {
                    Some(tokeira_proto::common::Payloads::decode(
                        state.canceled_details.as_slice(),
                    )?)
                },
            },
        ));
    } else if state.status() == ActivityStatus::Terminated {
        failure.failure_info = Some(FailureInfo::TerminatedFailureInfo(
            tokeira_proto::failure::TerminatedFailureInfo {
                identity: state.terminate_identity.clone(),
            },
        ));
    }
    let failure = failure_to_payload(&failure);
    let body = |message| completion_failure_body(message, &failure, url, upgrade_unfinished);
    Ok(if canceled {
        NexusCompletion::Canceled(body("operation canceled"))
    } else {
        NexusCompletion::Failed(body("operation failed"))
    })
}

#[async_trait]
impl SideEffectExecutor for DeliverCallbackExecutor {
    fn task_type_id(&self) -> u32 {
        DELIVER_CALLBACK_TASK_ID
    }

    async fn execute(&self, key: &ExecutionKey, task: &ScheduledTask) -> anyhow::Result<()> {
        let wanted = DeliverCallback::decode(&task.payload)?;
        let (callbacks, id) = (self.clone(), task.id);
        self.sender.hand_over(key, id, |attempt| {
            let key = key.clone();
            async move {
                if let Err(error) = callbacks.deliver(&key, id, &wanted, attempt).await {
                    tracing::warn!(?error, ?key, task_id = ?id,
                        "callback attempt failed; the committed task remains pending");
                }
            }
        });
        Ok(())
    }
}

impl ActivityDispatchExecutor {
    /// Bind matching to an engine without keeping that engine alive.
    pub fn new(engine: Weak<ChasmEngine>, queue: Arc<ActivityDispatchQueue>) -> Self {
        Self {
            engine,
            queue,
            #[cfg(test)]
            component_reads: Default::default(),
        }
    }

    /// Matching queue shared with the activity bridge.
    pub fn queue(&self) -> &Arc<ActivityDispatchQueue> {
        &self.queue
    }
}

#[async_trait]
impl SideEffectExecutor for ActivityDispatchExecutor {
    fn task_type_id(&self) -> u32 {
        DISPATCH_TASK_ID
    }

    async fn execute(&self, key: &ExecutionKey, task: &ScheduledTask) -> anyhow::Result<()> {
        let Some(engine) = self.engine.upgrade() else {
            tracing::debug!(?key, "activity dispatch engine has stopped");
            return Ok(());
        };
        let dispatch = DispatchTask::decode(&task.payload)?;
        // Periodic rebuild revisits delayed attempts until pickup. A known
        // stamp already has its version target, and forget releases the stamp
        // when the execution closes or disappears.
        if self.queue.contains_attempt(key, dispatch.stamp) {
            return Ok(());
        }
        #[cfg(test)]
        self.component_reads
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let snapshot = match engine.read_component(key).await {
            Ok(snapshot) => snapshot,
            Err(ChasmError::ExecutionNotFound) => {
                tracing::debug!(?key, "activity dispatch execution is gone");
                return Ok(());
            }
            Err(error) => return Err(error.into()),
        };
        let state = ActivityState::decode(
            snapshot
                .data
                .as_deref()
                .ok_or_else(|| anyhow::anyhow!("activity root has no data"))?,
        )?;
        // The queue retains (execution, stamp) after pickup, so rebuilds cannot
        // serve an unchanged attempt twice. A terminal/deleted run is forgotten.
        self.queue.enqueue(
            dispatch.task_queue,
            DispatchEntry {
                key: key.clone(),
                stamp: dispatch.stamp,
                fire_at: task.fire_at_unix_nanos,
                target: state.version_target,
            },
        );
        Ok(())
    }
}

/// Starts activities staged by any registered component. The return address
/// names the parent's held task, making completion independent of process lifetime.
pub struct StartActivityExecutor {
    identities: Arc<dyn tokeira_types::IdentitySource>,
    engine: Weak<ChasmEngine>,
    config: ActivityConfig,
    max_id_length: usize,
    visibility: Option<Arc<dyn VisibilityApi>>,
    namespaces: Option<Arc<dyn NamespaceCache>>,
}

impl std::fmt::Debug for StartActivityExecutor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StartActivityExecutor")
            .field("engine", &self.engine)
            .field("config", &self.config)
            .field("max_id_length", &self.max_id_length)
            .finish_non_exhaustive()
    }
}

impl StartActivityExecutor {
    /// Bind the shared start path and its validation limits.
    pub fn new(engine: Weak<ChasmEngine>, config: ActivityConfig, max_id_length: usize) -> Self {
        Self {
            identities: Arc::new(tokeira_types::RandomIdentities),
            engine,
            config,
            max_id_length,
            visibility: None,
            namespaces: None,
        }
    }

    /// Resolve the namespace's name for the unregistered-key refusal, which
    /// names the namespace as the public start does
    /// (`common/searchattribute/mapper.go:173-207 @ v1.31.0`). Without a
    /// handle the refusal carries the namespace's ID.
    pub fn with_namespaces(mut self, namespaces: Arc<dyn NamespaceCache>) -> Self {
        self.namespaces = Some(namespaces);
        self
    }

    /// Use the public start's namespace registry for search-attribute admission.
    /// Without a handle, registered-key checks are permissive; decoding and size
    /// limits still apply. Registry read failures leave the staged task pending.
    pub fn with_visibility(mut self, visibility: Arc<dyn VisibilityApi>) -> Self {
        self.visibility = Some(visibility);
        self
    }

    /// Use the same source as direct starts for component-created run IDs.
    pub fn with_identity_source(
        mut self,
        identities: Arc<dyn tokeira_types::IdentitySource>,
    ) -> Self {
        self.identities = identities;
        self
    }

    /// Whether this task's activity runs already. A parent holds its start until
    /// the child reports back, and every rebuild runs the start again. Release
    /// 0.9.1 started children without a limit on their user metadata, so refusing
    /// such a repeat would tell the parent that its running child failed.
    async fn already_started(
        &self,
        engine: &ChasmEngine,
        key: &ExecutionKey,
        task_id: TaskId,
        request: &StartActivityTask,
    ) -> Result<bool, EdgeError> {
        let archetype = archetype_id_for_fqn(ActivityExecution::FQN);
        let current = engine
            .current_run(&key.namespace_id, archetype, &request.activity_id)
            .await
            .map_err(|error| EdgeError::Internal(error.to_string()))?;
        Ok(current.is_some_and(|run| run.request_id == start_request_id(key, task_id)))
    }

    async fn validate_metadata(
        &self,
        engine: &ChasmEngine,
        key: &ExecutionKey,
        task_id: TaskId,
        request: &StartActivityTask,
    ) -> Result<(), EdgeError> {
        for (field, value) in [
            ("ActivityId", &request.activity_id),
            ("ActivityType", &request.activity_type),
            ("TaskQueue", &request.task_queue),
        ] {
            crate::text_admission::check_text(field, value).map_err(EdgeError::BadRequest)?;
        }
        if let Some(target) = &request.version_target {
            crate::text_admission::check_version(&target.deployment_name, &target.build_id)
                .map_err(EdgeError::BadRequest)?;
        }
        let attributes = if request.search_attributes.is_empty() {
            None
        } else {
            Some(
                SearchAttributes::decode(request.search_attributes.as_slice()).map_err(
                    |error| EdgeError::BadRequest(format!("invalid search attributes: {error}")),
                )?,
            )
        };
        // Staged starts bypass the public standalone-activity gate, so admission
        // always runs, in the public start's order: the user metadata's sizes, then
        // the search attributes (`crate::search_attribute_admission`).
        if !request.user_metadata.is_empty() {
            let metadata =
                UserMetadata::decode(request.user_metadata.as_slice()).map_err(|error| {
                    EdgeError::BadRequest(format!("invalid user metadata: {error}"))
                })?;
            if let Err(reason) = payload_limits::check_activity_user_metadata(&metadata)
                && !self.already_started(engine, key, task_id, request).await?
            {
                return Err(EdgeError::BadRequest(reason));
            }
        }
        let Some(attributes) = attributes else {
            return Ok(());
        };
        let keys = search_attribute_admission::registry_keys(&attributes);
        let lookup = match &self.visibility {
            _ if let Some(name) = search_attribute_admission::unmappable_name(&attributes) => {
                SearchAttributeLookup::Unknown(name.to_owned())
            }
            Some(visibility) if !keys.is_empty() => {
                // A key's namespace id never changes, so one the registry cannot
                // read is a permanent rejection rather than a task left pending
                // forever.
                let namespace_id = key
                    .namespace_id
                    .parse()
                    .map(tokeira_types::NamespaceId)
                    .map_err(|error| {
                        EdgeError::BadRequest(format!(
                            "namespace id {} is not a UUID: {error}",
                            key.namespace_id
                        ))
                    })?;
                visibility
                    .search_attribute_types(namespace_id, &keys)
                    .await
                    .map_err(|error| EdgeError::Internal(error.to_string()))?
            }
            Some(_) => SearchAttributeLookup::Registered(Vec::new()),
            None => SearchAttributeLookup::Unavailable,
        };
        // A staged start carries its namespace's ID and not its name. Only the
        // unregistered-key refusal names the namespace, so the name is read
        // for that refusal alone; a read failure leaves the task pending.
        let namespace = match (&lookup, &self.namespaces) {
            (SearchAttributeLookup::Unknown(_), Some(namespaces)) => namespaces
                .get_by_id(&key.namespace_id)
                .await
                .map_err(|error| EdgeError::Internal(error.to_string()))?
                .map(|namespace| namespace.name),
            _ => None,
        };
        search_attribute_admission::validate(
            namespace.as_deref().unwrap_or(&key.namespace_id),
            &attributes,
            &lookup,
        )
        .map_err(EdgeError::BadRequest)
    }
}

// TaskId is unique within a node, not across parents. Include the complete
// execution identity with length prefixes, avoiding ambiguous separators and
// preserving the key across toolchain upgrades (unlike a Debug/hash rendering).
fn start_request_id(key: &ExecutionKey, id: TaskId) -> String {
    format!(
        "chasm.start_activity:{}:{}:{}:{}:{}:{}:{}:{}:{}",
        id.versioned_transition.namespace_failover_version,
        id.versioned_transition.transition_count,
        id.offset,
        key.namespace_id.len(),
        key.namespace_id,
        key.business_id.len(),
        key.business_id,
        key.run_id.len(),
        key.run_id
    )
}

fn application_failure(detail: &str, non_retryable: bool) -> Vec<u8> {
    Failure {
        message: detail.to_owned(),
        failure_info: Some(FailureInfo::ApplicationFailureInfo(
            ApplicationFailureInfo {
                non_retryable,
                ..Default::default()
            },
        )),
        ..Default::default()
    }
    .encode_to_vec()
}

fn start_rejection(activity_id: &str, error: &EdgeError) -> Option<TaskOutcome> {
    let detail = match error {
        EdgeError::ActivityExecutionAlreadyStarted {
            message, run_id, ..
        } => format!("activity {activity_id} already has run {run_id}: {message}"),
        EdgeError::AlreadyExists(reason) | EdgeError::BadRequest(reason) => {
            format!("cannot start activity {activity_id}: {reason}")
        }
        _ => return None,
    };
    Some(TaskOutcome::Failed {
        failure: application_failure(&detail, true),
        retryable: false,
    })
}

#[async_trait]
impl SideEffectExecutor for StartActivityExecutor {
    fn task_type_id(&self) -> u32 {
        task_type_id_for_fqn(StartActivityTask::FQN)
    }

    async fn execute(&self, key: &ExecutionKey, task: &ScheduledTask) -> anyhow::Result<()> {
        let Some(engine) = self.engine.upgrade() else {
            tracing::debug!(?key, "activity start engine has stopped");
            return Ok(());
        };
        let request = <StartActivityTask as Task>::decode(&task.payload)?;
        let Some(root) = engine.root_node(key).await? else {
            tracing::debug!(?key, "activity start parent is gone");
            return Ok(());
        };
        let parent = ComponentRef::new(
            key.clone(),
            root.metadata.component_type_id,
            VersionedTransition::default(),
            Vec::new(),
            VersionedTransition::default(),
        )
        .encode()?;
        let retry = if request.retry_policy.is_empty() {
            None
        } else {
            Some(tokeira_proto::common::RetryPolicy::decode(
                request.retry_policy.as_slice(),
            )?)
        };
        let normalized = defaulted_retry_policy(retry.as_ref());
        let (initial, coefficient, maximum, attempts) = retry_policy_fields(&normalized);
        let activity_id = request.activity_id.clone();
        let task_id = encode_task_id(task.id)?;
        let result = async {
            self.validate_metadata(&engine, key, task.id, &request)
                .await?;
            // A staged task is the engine's own start: it never asks the
            // start limit (`load-driven-admission`).
            start_activity(
                &engine,
                &self.config,
                self.max_id_length,
                None,
                // The strictest answer fits: this start asks for no delay.
                tokeira_storage::SharedForms::Previous,
                StartActivity {
                    links: Vec::new(),
                    attach_links: false,
                    attach_callbacks: false,
                    start_delay_nanos: None,
                    namespace_id: key.namespace_id.clone(),
                    activity_id: request.activity_id,
                    run_id: self.identities.next_uuid().to_string(),
                    activity_type: request.activity_type,
                    task_queue: request.task_queue,
                    input: request.input,
                    header: request.header,
                    schedule_to_start_nanos: request.schedule_to_start_nanos,
                    schedule_to_close_nanos: request.schedule_to_close_nanos,
                    start_to_close_nanos: request.start_to_close_nanos,
                    heartbeat_nanos: request.heartbeat_nanos,
                    run_timeout_nanos: 0,
                    request_id: Some(start_request_id(key, task.id)),
                    policy: BusinessIdPolicy::default(),
                    retry_policy: request.retry_policy,
                    retry_initial_interval_nanos: initial,
                    retry_backoff_coefficient: coefficient,
                    retry_maximum_interval_nanos: maximum,
                    maximum_attempts: attempts,
                    priority: Vec::new(),
                    search_attributes: request.search_attributes,
                    user_metadata: request.user_metadata,
                    version_target: request.version_target,
                    callbacks: vec![CallbackSpec {
                        target: CallbackTarget::Internal {
                            component_ref: parent,
                            task_type_id: task.task_type_id,
                            task_id,
                        },
                        links: Vec::new(),
                    }],
                },
            )
            .await
        }
        .await;
        match result {
            Ok(_) => Ok(()), // The child's Internal callback eventually resolves the parent task.
            Err(error) => match start_rejection(&activity_id, &error) {
                Some(outcome) => {
                    engine
                        .apply_side_effect_outcome(key, task.task_type_id, task.id, outcome)
                        .await?;
                    Ok(())
                }
                None => Err(error.into()), // Rebuild retries transient failures from the held outbox.
            },
        }
    }
}
