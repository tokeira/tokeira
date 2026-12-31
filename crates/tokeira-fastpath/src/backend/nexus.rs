//! The calls of workflows over Nexus. They start operations and cancel them, and their outcomes
//! come back to the run.
//!
//! A run owes a call for each attempt anew ([`CrossRunEffect::NexusStart`],
//! [`CrossRunEffect::NexusCancel`]). v1.32.0 makes it from its outbound queue
//! (`executeInvocationTask`, `executeCancelationTask`,
//! `components/nexusoperations/executors.go:162,680 @ v1.32.0`). What a call may take, what its
//! headers say and what its answer means are rules of `tokeira-runtime`, which the normal engine
//! has as well.
//!
//! - **An external endpoint** gets an HTTP request, and its answer is recorded at once.
//! - **The workers of an endpoint** get a task from the server's own queue, and their answer comes
//!   through the edge ([`FastPath::resolve_nexus_operation`],
//!   [`FastPath::record_nexus_cancellation_attempt`]). If none comes in time, the attempt has
//!   failed ([`WorkerCall`]).
//! - **An endpoint that doesn't exist** fails the operation for good, or its cancellation.
//!
//! **A call can be made twice.** That happens after a crash, and if an answer got lost before it
//! was recorded. Both calls have the same request ID, so the handler can tell, as in v1.32.0. The
//! run takes one of the answers, because each names its attempt.
//!
//! **The run watches the time.** It has timers for the deadlines of an operation and for the
//! pauses between its attempts (`workflow.rs`). A call that would have too little time isn't made
//! (`operationTimeoutBelowMinError`, `components/nexusoperations/executors.go:271-273 @ v1.32.0`).

use std::{collections::BTreeMap, fmt, sync::Arc, time::Duration};

use anyhow::{Context as _, Result, bail};
use async_trait::async_trait;
use time::OffsetDateTime;
use tokeira_chasm::{Context as _, ExecutionKey};
use tokeira_kernel::{
    Command, HistoryEvent, HistoryEventKind, Link, LinkWorkflowEventReference,
    NexusCancellationAttemptOutcome, NexusCancellationAttemptedRequest,
    NexusOperationResolvedRequest, NexusResolution, NexusTimeoutType, OperationIncarnation,
    OperationKey, OperationKind, PendingNexusOperation, Transition, WorkflowState,
};
use tokeira_proto::{conversions::common::failure_to_payload, enums::EventType, failure::Failure};
use tokeira_runtime::{
    EndpointTarget, KernelRejected, NexusCancelResult, NexusCompletionClient,
    NexusCompletionRuntimeConfig, NexusCompletionToken, NexusEndpointConfig, NexusEndpointRegistry,
    NexusHttpClient, NexusRequestOptions, NexusStartCallback, NexusTaskBroker, NexusTaskRequest,
    NexusTransportError, NexusWorkflowAttempt, NoopNexusCompletionClient, NoopNexusHttpClient,
    SYSTEM_CALLBACK_URL, call_error_failure, callback_template, cancel_request_timeout,
    cancellation_failure_outcome,
    chasm::TransitionContext,
    decisions::prepare_nexus_completion,
    external_handler_failure, handler_failure, metrics,
    nexus::{
        MAX_CONVERSION_FAILURES, NexusWindowEnd, conversion_retry_delay, nexus_backoff_at,
        nexus_timeout_name,
    },
    nexus_conversion_diagnostic,
    nexus_http::{
        cancel_headers, http_headers, post_error, start_headers, validate_worker_content,
    },
    render_callback, set_operation_timeout, start_outcome, start_request_timeout, start_resolution,
    terminal_nexus_failure, transport_outcome,
};
use tokeira_types::{NamespaceId, RandomIdentities, RunKey, TaskQueueName};
use tokio::time::Instant;

use super::{
    FastPath, Step, WorkflowRun,
    cross_run::found_in_time,
    debts::{Next, Work},
    decided, refusal, rejection, state_of, take_state,
    timers::namespace_of,
};
use crate::{
    workflow::{CrossRunEffect, at, pending_nexus},
    writer::PATIENCE,
};

/// Who is to blame for a failed call that no worker's answer has ended
/// (`failure_source`, `components/nexusoperations/executors.go:318-330 @ v1.32.0`).
const UNKNOWN: &str = "_unknown_";

/// The server's ways out over Nexus. The normal engine has the same.
#[derive(Clone)]
pub struct NexusDeps {
    /// The endpoints that operators have created.
    pub endpoints: NexusEndpointRegistry,
    /// Calls external endpoints.
    pub http: Arc<dyn NexusHttpClient>,
    /// The queue from which the workers of an endpoint get their tasks.
    pub tasks: NexusTaskBroker,
    /// Tells completion callbacks how a workflow has ended.
    pub completions: Arc<dyn NexusCompletionClient>,
    /// How that is done and how often it is tried, and where an external handler calls back.
    pub completion_config: NexusCompletionRuntimeConfig,
}

impl Default for NexusDeps {
    /// There are no endpoints, and nobody is called.
    fn default() -> Self {
        Self {
            endpoints: NexusEndpointRegistry::default(),
            http: Arc::new(NoopNexusHttpClient),
            tasks: NexusTaskBroker::default(),
            completions: Arc::new(NoopNexusCompletionClient),
            completion_config: NexusCompletionRuntimeConfig::default(),
        }
    }
}

impl fmt::Debug for NexusDeps {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("NexusDeps")
            .field("completion_config", &self.completion_config)
            .finish_non_exhaustive()
    }
}

/// Which attempt a call is, and of what.
#[derive(Clone, Copy, Debug)]
struct Attempt {
    /// The event that has scheduled the operation.
    scheduled: i64,
    /// The event that has asked to cancel it, if the call is for that.
    requested: Option<i64>,
    /// How many attempts there were before.
    before: u32,
}

impl Attempt {
    /// The method's name in metrics.
    fn method(self) -> &'static str {
        match self.requested {
            None => "StartOperation",
            Some(_) => "CancelOperation",
        }
    }
}

/// One attempt at a call that a run owes.
pub(super) struct NexusCall {
    source: ExecutionKey,
    effect: CrossRunEffect,
    attempt: Attempt,
    /// What the run's namespace is called, if it has a name. It is looked up before each call, so
    /// that nothing has to wait for it after one.
    namespace: Option<String>,
    /// The workers have it.
    with_workers: Option<WorkerCall>,
    /// The call is over, and this couldn't be recorded. Then only that is tried again.
    unrecorded: Option<Outcome>,
    /// How many answers history couldn't take.
    unwritable: u32,
}

/// A call that workers have until `ends` to answer.
struct WorkerCall {
    tasks: NexusTaskBroker,
    task_id: String,
    began: Instant,
    ends: Instant,
}

/// What a call has come to.
#[derive(Clone)]
enum Outcome {
    /// For the operation.
    Operation(NexusResolution),
    /// For its cancellation.
    Cancellation(NexusCancellationAttemptOutcome),
    /// Too many answers couldn't be written to history, for this reason. Nobody is called any
    /// more, and the operation waits for its callback or its deadline.
    Stopped(Arc<str>),
}

/// What there is right after a call.
enum Reply {
    /// The workers have it now.
    Workers(WorkerCall),
    /// It is over.
    Over(Outcome),
    /// History can't take the answer.
    Unwritable(anyhow::Error),
}

/// Where a call goes, and the headers that the workflow has given its operation.
struct Target {
    endpoint: NexusEndpointConfig,
    headers: BTreeMap<String, String>,
}

impl NexusCall {
    /// The call that `source` owes with `effect`. `None` if that is no call.
    pub(super) fn new(source: &ExecutionKey, effect: &CrossRunEffect) -> Option<Self> {
        let attempt = match *effect {
            CrossRunEffect::NexusStart {
                scheduled_event_id,
                attempt,
            } => Attempt {
                scheduled: scheduled_event_id,
                requested: None,
                before: attempt,
            },
            CrossRunEffect::NexusCancel {
                scheduled_event_id,
                requested_event_id,
                attempt,
            } => Attempt {
                scheduled: scheduled_event_id,
                requested: Some(requested_event_id),
                before: attempt,
            },
            _ => return None,
        };
        Some(Self {
            source: source.clone(),
            effect: effect.clone(),
            attempt,
            namespace: None,
            with_workers: None,
            unrecorded: None,
            unwritable: 0,
        })
    }

    /// What no answer in time means. v1.32.0's frontend answers the call then, whether or not a
    /// worker had the task, and history tries it again
    /// (`service/matching/matching_engine.go:2713-2717`,
    /// `service/frontend/nexus_handler.go:483-486,702-705 @ v1.32.0`).
    fn unanswered(&self, op: &PendingNexusOperation, now: OffsetDateTime) -> Outcome {
        let (error_type, message) = unanswered();
        let failure = handler_failure(error_type, message);
        match self.attempt.requested {
            None => Outcome::Operation(NexusResolution::AttemptFailed {
                failure: failure_to_payload(&failure),
                completed_at: now,
                next_attempt_at: nexus_backoff_at(&RandomIdentities, self.attempt.before, now),
            }),
            Some(_) => Outcome::Cancellation(cancellation_failure_outcome(
                &RandomIdentities,
                op,
                failure,
                true,
                now,
            )),
        }
    }

    /// Make the call for `op` of the run in `state`. There is no `target` if the endpoint doesn't
    /// exist.
    ///
    /// The time that the call may take is computed now, so nothing may wait before it goes out.
    async fn call(
        &self,
        fast: &FastPath,
        state: &WorkflowState,
        op: &PendingNexusOperation,
        target: Option<Target>,
    ) -> Result<Reply> {
        let Some(target) = target else {
            // The endpoint was deleted since the workflow asked for the operation. That fails the
            // operation as its own failure, and a cancellation as the handler's
            // (`components/nexusoperations/executors.go:178-190,694-709,864-871 @ v1.32.0`).
            let failure = handler_failure("NOT_FOUND", "endpoint not registered");
            return Ok(Reply::Over(match self.attempt.requested {
                None => Outcome::Operation(terminal_nexus_failure(op, failure)),
                Some(_) => {
                    Outcome::Cancellation(NexusCancellationAttemptOutcome::NonRetryableFailure {
                        failure: failure_to_payload(&failure),
                    })
                }
            }));
        };
        match self.attempt.requested {
            None => fast.start_operation(self, state, op, target).await,
            Some(_) => fast.cancel_operation(self, state, op, target).await,
        }
    }

    /// Whether the run still waits for this attempt, and this server may say so
    /// ([`FastPath::may_call`]).
    fn may_go_out(&self, fast: &FastPath) -> Result<()> {
        fast.may_call(|| fast.owes(&self.source, &self.effect))
    }
}

#[async_trait]
impl Work for NexusCall {
    async fn attempt(&mut self, fast: &Arc<FastPath>) -> Result<Next> {
        let mut unanswered_now = false;
        if let Some(call) = self.with_workers.take() {
            if !call.take_back().await {
                // A worker has answered, and the edge has the answer. If it was the last moment,
                // it can still be on its way to the log. If the run waits for one after that, the
                // answer got lost, and the call is made again.
                return Ok(Next::After(PATIENCE));
            }
            unanswered_now = true;
            let (error_type, _) = unanswered();
            // It is the workers' fault, also if there are none
            // (`service/frontend/nexus_handler.go:450-455,483-486 @ v1.32.0`).
            count_call(
                self.namespace.as_deref(),
                self.attempt,
                "worker",
                &format!("handler-error:{error_type}"),
                call.began.elapsed(),
            );
        }
        // The names come first, because the look for them can take a while. The time of the
        // operation runs meanwhile, and the run can close
        // (`components/nexusoperations/executors.go:162-190 @ v1.32.0`).
        let mut target = None;
        if self.unrecorded.is_none() && !unanswered_now {
            let scheduled = fast.owed(&self.source, &self.effect, |run| {
                Ok(run.event(self.attempt.scheduled)?)
            });
            let Some(scheduled) = scheduled.await? else {
                return Ok(Next::Done);
            };
            (self.namespace, _) = fast.namespace(namespace_of(&self.source)?).await?;
            target = fast.nexus_target(scheduled).await?;
        }
        let owed = fast.owed(&self.source, &self.effect, |run| {
            let state = take_state(run)?;
            let op = pending_nexus(&state, self.attempt.scheduled).cloned();
            Ok((state, op.context("an operation that is owed isn't there")?))
        });
        let Some((state, op)) = owed.await? else {
            return Ok(Next::Done);
        };
        if unanswered_now {
            self.unrecorded = Some(self.unanswered(&op, fast.now()));
        }
        let outcome = match &self.unrecorded {
            Some(outcome) => outcome.clone(),
            None => {
                let outcome = match self.call(fast, &state, &op, target).await? {
                    Reply::Over(outcome) => outcome,
                    Reply::Workers(call) => {
                        let left = call.ends - Instant::now();
                        self.with_workers = Some(call);
                        return Ok(Next::After(left));
                    }
                    Reply::Unwritable(error) => {
                        self.unwritable += 1;
                        if self.unwritable < MAX_CONVERSION_FAILURES {
                            let pause = conversion_retry_delay(&RandomIdentities, self.unwritable);
                            return Ok(Next::After(pause));
                        }
                        Outcome::Stopped(nexus_conversion_diagnostic(&error).into())
                    }
                };
                self.unrecorded.insert(outcome).clone()
            }
        };
        let namespace = self.namespace.as_deref();
        fast.record_call(&state, &op, self.attempt, outcome, namespace)
            .await?;
        Ok(Next::Done)
    }

    fn name(&self) -> String {
        format!("{:?} of {:?}", self.effect, self.source)
    }

    async fn stop(&mut self) {
        if let Some(call) = self.with_workers.take() {
            call.take_back().await;
        }
    }
}

impl WorkerCall {
    /// From now on no answer is taken. Gives `false` if somebody has answered before.
    async fn take_back(&self) -> bool {
        self.tasks.withdraw_call(&self.task_id).await
    }
}

/// The handler error that a call without an answer gets, and its message.
fn unanswered() -> (&'static str, &'static str) {
    NexusWindowEnd::Unanswered
        .handler_error()
        .expect("a call without an answer counts as an attempt")
}

impl FastPath {
    /// Record how the operation that the event `scheduled_event_id` of the run `run_key` has
    /// scheduled goes on: the answer to a call, or the callback of an operation that has gone on by
    /// itself. The answer to a call names its attempt in `expected_attempt`.
    ///
    /// Gives `false` if the run doesn't wait for that, or not any more. For a sender this is as
    /// good as recorded, as in the normal engine.
    ///
    /// # Errors
    ///
    /// Among others [`tokeira_runtime::InvalidNexusCompletion`], if a callback has a failure that
    /// can't be read. Nothing is recorded then
    /// (`service/frontend/nexus_completion_http_handler.go:236-249 @ v1.32.0`).
    pub async fn resolve_nexus_operation(
        self: &Arc<Self>,
        run_key: RunKey,
        operation_id: String,
        scheduled_event_id: i64,
        expected_attempt: Option<u32>,
        resolution: NexusResolution,
    ) -> Result<bool> {
        self.record_nexus(run_key, |run, ctx| {
            let mut request = NexusOperationResolvedRequest {
                expected_attempt,
                operation_id,
                scheduled_event_id,
                resolution,
                now: at(ctx.now_unix_nanos()),
            };
            // A callback brings its failure as the handler has sent it. History has it as the
            // cause of a failure that names the operation, and only the run knows that
            // (`handleOperationError`, `components/nexusoperations/completion.go:46-120 @
            // v1.32.0`).
            if matches!(
                request.resolution,
                NexusResolution::CompletionReceived { .. }
            ) {
                prepare_nexus_completion(state_of(run)?, &mut request)?;
            }
            run.resolve_nexus(request, ctx)
                .map(Box::new)
                .map_err(rejection)
        })
        .await
    }

    /// Record an attempt to deliver the cancellation that the event `requested_event_id` has asked
    /// for. The rest is as in [`Self::resolve_nexus_operation`].
    ///
    /// # Errors
    ///
    /// If the change can't be made durable now.
    pub async fn record_nexus_cancellation_attempt(
        self: &Arc<Self>,
        run_key: RunKey,
        operation_id: String,
        scheduled_event_id: i64,
        requested_event_id: i64,
        expected_attempt: u32,
        outcome: NexusCancellationAttemptOutcome,
    ) -> Result<bool> {
        self.record_nexus(run_key, |run, ctx| {
            let request = NexusCancellationAttemptedRequest {
                expected_attempt,
                operation_id,
                scheduled_event_id,
                requested_event_id,
                outcome,
                now: at(ctx.now_unix_nanos()),
            };
            run.record_nexus_cancellation(request, ctx)
                .map(Box::new)
                .map_err(rejection)
        })
        .await
    }

    async fn record_nexus(
        self: &Arc<Self>,
        run_key: RunKey,
        decide: impl FnOnce(&mut WorkflowRun, &mut TransitionContext) -> Result<Box<Transition>> + Clone,
    ) -> Result<bool> {
        let recorded = async {
            let key = self.key_of(run_key).await?;
            self.change(
                &key,
                |run, ctx| decide(run, ctx).map(Step::Commit),
                |fast, transition| async move { fast.tell(&transition).await },
            )
            .await
        };
        match recorded.await {
            Ok(()) => Ok(true),
            Err(error) if error.is::<KernelRejected>() => Ok(false),
            Err(error) => Err(error),
        }
    }

    /// Record what `attempt` for `op` of the run in `state` has come to. If the run doesn't wait
    /// for it any more, that is fine too. `namespace` is the name of the run's namespace.
    async fn record_call(
        self: &Arc<Self>,
        state: &WorkflowState,
        op: &PendingNexusOperation,
        attempt: Attempt,
        outcome: Outcome,
        namespace: Option<&str>,
    ) -> Result<()> {
        let id = op.operation_id.clone();
        match outcome {
            Outcome::Operation(resolution) => {
                self.resolve_nexus_operation(
                    state.run_key,
                    id,
                    attempt.scheduled,
                    Some(attempt.before),
                    resolution,
                )
                .await?;
            }
            Outcome::Cancellation(outcome) => {
                let requested = attempt
                    .requested
                    .context("the call wasn't for a cancellation")?;
                self.record_nexus_cancellation_attempt(
                    state.run_key,
                    id,
                    attempt.scheduled,
                    requested,
                    attempt.before,
                    outcome,
                )
                .await?;
            }
            Outcome::Stopped(error) => {
                self.stop_calls(state, op, attempt, &error, namespace)
                    .await?;
            }
        }
        Ok(())
    }

    /// Record that nobody is called any more for `op`, because history can't take the answers.
    /// v1.32.0 sets the task aside then (`service/history/queues/executable.go:367-384,402-421 @
    /// v1.32.0`).
    async fn stop_calls(
        self: &Arc<Self>,
        state: &WorkflowState,
        op: &PendingNexusOperation,
        attempt: Attempt,
        error: &str,
        namespace: Option<&str>,
    ) -> Result<()> {
        let kind = match attempt.requested {
            None => OperationKind::NexusStart,
            Some(_) => OperationKind::NexusCancel,
        };
        let incarnation = OperationIncarnation {
            key: OperationKey {
                source_run: state.run_key,
                kind,
                initiating_event: attempt.scheduled,
            },
            requested_event: attempt.requested.unwrap_or_default(),
            attempt: attempt.before,
        };
        let recorded = self.record_nexus(state.run_key, |run, ctx| {
            let command = Command::NexusDeliveryStopped {
                operation_id: op.operation_id.clone(),
                incarnation,
                now: at(ctx.now_unix_nanos()),
            };
            decided(run, command, ctx)
        });
        if recorded.await? {
            let namespace = namespace.unwrap_or(UNKNOWN);
            tracing::error!(
                namespace,
                workflow_id = %state.workflow_id.0,
                run_id = %state.run_id.0,
                operation_id = %op.operation_id,
                method = attempt.method(),
                attempt = attempt.before,
                error,
                "a Nexus handler has given answers that history can't take, and isn't called any \
                 more. The operation waits for its callback, its deadline or its cancellation"
            );
            metrics::record_nexus_delivery_stop(namespace, attempt.method());
        }
        Ok(())
    }

    /// Where a call goes for the operation that the event `scheduled` has asked for. `None` if the
    /// endpoint doesn't exist.
    ///
    /// It is the one with the ID that the event has, or else the one that has the name now
    /// (`lookupEndpoint`, `components/nexusoperations/executors.go:929-942 @ v1.32.0`). The name is
    /// looked up first: nearly always it gives that endpoint, and those looks are shared by all
    /// who call it.
    async fn nexus_target(&self, scheduled: Option<HistoryEvent>) -> Result<Option<Target>> {
        let Some(HistoryEventKind::NexusOperationScheduled {
            endpoint: name,
            endpoint_id,
            nexus_header,
            ..
        }) = scheduled.map(|event| event.kind)
        else {
            bail!("the event of a call schedules no operation");
        };
        let endpoints = &self.nexus.endpoints;
        let look = async {
            match endpoints.resolve(&name).await? {
                Some(endpoint) if endpoint.id == endpoint_id => Ok(Some(endpoint)),
                named => Ok(endpoints.resolve_id(&endpoint_id).await?.or(named)),
            }
        };
        let endpoint = found_in_time(look).await?;
        Ok(endpoint.map(|endpoint| Target {
            endpoint,
            headers: nexus_header,
        }))
    }

    /// Make `call` at `target` to start `op`.
    async fn start_operation(
        &self,
        call: &NexusCall,
        state: &WorkflowState,
        op: &PendingNexusOperation,
        target: Target,
    ) -> Result<Reply> {
        let (attempt, namespace) = (call.attempt, call.namespace.as_deref());
        let Target {
            endpoint,
            mut headers,
        } = target;
        let now = self.now();
        let request = match start_request_timeout(op, now) {
            Ok(request) => request,
            Err(timeout_type) => {
                count_no_call(namespace, attempt);
                return Ok(Reply::Over(Outcome::Operation(NexusResolution::TimedOut {
                    timeout_type,
                })));
            }
        };
        let link = namespace.map(|namespace| Link::WorkflowEvent {
            namespace: namespace.to_owned(),
            workflow_id: state.workflow_id.0.clone(),
            run_id: state.run_id.0.to_string(),
            reference: Some(LinkWorkflowEventReference::Event {
                event_id: op.scheduled_event_id,
                event_type: EventType::NexusOperationScheduled as i32,
            }),
        });
        let token = NexusCompletionToken {
            namespace_id: Some(state.namespace_id),
            workflow_id: Some(state.workflow_id.clone()),
            originator_run_key: state.run_key,
            operation_id: op.operation_id.clone(),
            scheduled_event_id: op.scheduled_event_id,
            // The callback shows with it that it is about this operation.
            request_id: op.operation_id.clone(),
            endpoint: op.endpoint.clone(),
            service: op.service.clone(),
            operation: op.operation.clone(),
        }
        .encode()?;
        set_operation_timeout(op, now, &mut headers);
        match &endpoint.target {
            EndpointTarget::External { address } => {
                // Without a template v1.32.0 fails the task before the call, and tries it again
                // (`components/nexusoperations/executors.go:143-146,194-197 @ v1.32.0`).
                let template = self
                    .nexus
                    .completion_config
                    .callback_url_template
                    .as_deref();
                let template = callback_template(template).context(
                    "the start of an external Nexus operation waits, because \
                     policy.nexus_completion.callback_url_template isn't set. Set it to an \
                     address of the frontend that the handler can reach",
                )?;
                let (Some(name), Some(link)) = (namespace, link) else {
                    bail!("the namespace of a caller over Nexus has no name");
                };
                let callback = NexusStartCallback {
                    url: render_callback(&template, name, &state.namespace_id.0.to_string())?,
                    token,
                    link,
                };
                let options = NexusRequestOptions { request, headers };
                let http = &self.nexus.http;
                call.may_go_out(self)?;
                let began = Instant::now();
                let result = self
                    .unless_stopped(http.start_with_callback(address, op, &callback, options, &[]))
                    .await?;
                let outcome = start_outcome(&result);
                count_call(namespace, attempt, UNKNOWN, &outcome, began.elapsed());
                Ok(
                    match start_resolution(&RandomIdentities, op, result, self.now()) {
                        Ok(resolution) => Reply::Over(Outcome::Operation(resolution)),
                        Err(error) => Reply::Unwritable(error),
                    },
                )
            }
            EndpointTarget::Worker {
                namespace_id,
                task_queue,
            } => {
                start_headers(&mut headers, &op.operation_id, link.as_ref());
                // v1.32.0 calls its workers over HTTP as well. What HTTP can't carry fails here as
                // it does there.
                if let Err(error) =
                    http_headers(&headers).and_then(|_| validate_worker_content(&op.input))
                {
                    let error = self.no_request(op, &endpoint, attempt, error);
                    let outcome = "unknown-error";
                    count_call(namespace, attempt, UNKNOWN, outcome, Duration::ZERO);
                    let failed =
                        start_resolution(&RandomIdentities, op, Err(error.into()), self.now())?;
                    return Ok(Reply::Over(Outcome::Operation(failed)));
                }
                let task = NexusTaskRequest::StartOperation {
                    endpoint: endpoint.name.clone(),
                    service: op.service.clone(),
                    operation: op.operation.clone(),
                    request_id: op.operation_id.clone(),
                    payload: op.input.0.first().cloned(),
                    scheduled_time: Some(op.scheduled_at),
                    // The end of the operation comes back to this server, and it knows its own
                    // address (`components/nexusoperations/executors.go:124-141 @ v1.32.0`).
                    callback_url: Some(SYSTEM_CALLBACK_URL.to_owned()),
                    callback_token: Some(token),
                };
                let queue = (*namespace_id, task_queue.clone());
                self.ask_workers(call, state, op, queue, task, headers, request)
                    .await
            }
        }
    }

    /// Make `call` at `target` to cancel `op`.
    async fn cancel_operation(
        &self,
        call: &NexusCall,
        state: &WorkflowState,
        op: &PendingNexusOperation,
        target: Target,
    ) -> Result<Reply> {
        let (attempt, namespace) = (call.attempt, call.namespace.as_deref());
        let Target {
            endpoint,
            mut headers,
        } = target;
        let request = match cancel_request_timeout(op, self.now()) {
            Ok(request) => request,
            // The operation goes on. Its callback or its deadline ends it
            // (`components/nexusoperations/executors.go:45-47,784-792,858-889 @ v1.32.0`).
            Err(timeout_type) => {
                count_no_call(namespace, attempt);
                return Ok(Reply::Over(Outcome::Cancellation(no_time(timeout_type))));
            }
        };
        match &endpoint.target {
            EndpointTarget::External { address } => {
                let options = NexusRequestOptions { request, headers };
                let http = &self.nexus.http;
                call.may_go_out(self)?;
                let began = Instant::now();
                let result = self
                    .unless_stopped(http.cancel_operation(
                        address,
                        &op.service,
                        &op.operation,
                        &op.operation_token,
                        options,
                        &[],
                    ))
                    .await?;
                let outcome = match &result {
                    Ok(NexusCancelResult::Succeeded) => "successful".to_owned(),
                    Ok(NexusCancelResult::HandlerError { error_type, .. }) => {
                        format!("handler-error:{error_type}")
                    }
                    Ok(NexusCancelResult::UnexpectedResponse { .. }) => "unknown-error".to_owned(),
                    Err(error) => transport_outcome(error).to_owned(),
                };
                count_call(namespace, attempt, UNKNOWN, &outcome, began.elapsed());
                Ok(match cancel_outcome(op, result, self.now()) {
                    Ok(outcome) => Reply::Over(Outcome::Cancellation(outcome)),
                    Err(error) => Reply::Unwritable(error),
                })
            }
            EndpointTarget::Worker {
                namespace_id,
                task_queue,
            } => {
                cancel_headers(&mut headers, &op.operation_token);
                if let Err(error) = http_headers(&headers) {
                    let error = self.no_request(op, &endpoint, attempt, error);
                    let outcome = "unknown-error";
                    count_call(namespace, attempt, UNKNOWN, outcome, Duration::ZERO);
                    let failed = cancel_outcome(op, Err(error.into()), self.now())?;
                    return Ok(Reply::Over(Outcome::Cancellation(failed)));
                }
                let task = NexusTaskRequest::CancelOperation {
                    endpoint: endpoint.name.clone(),
                    service: op.service.clone(),
                    operation_id: op.operation_id.clone(),
                    operation: op.operation.clone(),
                    operation_token: op.operation_token.clone(),
                };
                let queue = (*namespace_id, task_queue.clone());
                self.ask_workers(call, state, op, queue, task, headers, request)
                    .await
            }
        }
    }

    /// Make `call` at the workers of `queue`, who get `task` and have `budget` for it.
    ///
    /// The queue may have to look up where its tasks go. A look that got lost ends as in
    /// [`found_in_time`], and nobody has the task then.
    #[expect(
        clippy::too_many_arguments,
        reason = "a start and a cancel differ only in these"
    )]
    async fn ask_workers(
        &self,
        call: &NexusCall,
        state: &WorkflowState,
        op: &PendingNexusOperation,
        queue: (NamespaceId, TaskQueueName),
        task: NexusTaskRequest,
        headers: BTreeMap<String, String>,
        budget: Duration,
    ) -> Result<Reply> {
        let tasks = self.nexus.tasks.clone();
        let began = Instant::now();
        let publish = tasks.publish_call(
            queue.0,
            queue.1,
            state.run_key,
            op.operation_id.clone(),
            op.scheduled_event_id,
            NexusWorkflowAttempt {
                generation: call.attempt.before,
                requested_event_id: call.attempt.requested,
            },
            task,
            headers,
            budget,
            || call.may_go_out(self),
        );
        let (task_id, ends) = self.unless_stopped(found_in_time(publish)).await??;
        Ok(Reply::Workers(WorkerCall {
            tasks,
            task_id,
            began,
            ends,
        }))
    }

    /// What `call` comes to, unless the fast path stops before that.
    async fn unless_stopped<T>(&self, call: impl Future<Output = T>) -> Result<T> {
        tokio::select! {
            biased;
            stopped = self.logs.until_stopped() => Err(refusal(stopped.into())),
            answer = call => Ok(answer),
        }
    }

    /// Why a call never got to the workers, as v1.32.0 says it. There it would have been a request
    /// to the server's own address (`common/nexus/routes.go:18-22 @ v1.32.0`).
    fn no_request(
        &self,
        op: &PendingNexusOperation,
        endpoint: &NexusEndpointConfig,
        attempt: Attempt,
        error: NexusTransportError,
    ) -> NexusTransportError {
        let mut segments = vec![
            "nexus",
            "endpoints",
            &endpoint.id,
            "services",
            &op.service,
            &op.operation,
        ];
        let start = attempt.requested.is_none();
        if !start {
            segments.push("cancel");
        }
        post_error(
            &self.nexus.completion_config.system_callback_url,
            &segments,
            start.then_some(SYSTEM_CALLBACK_URL),
            error,
        )
    }
}

/// Count a call of a run in `namespace`, as v1.32.0's history service does
/// (`OutboundRequestCounter`, `OutboundRequestLatency`,
/// `components/nexusoperations/executors.go:318-330 @ v1.32.0`). The edge counts the answers of
/// workers. A call whose namespace has no name isn't counted, rather than under a wrong one.
fn count_call(
    namespace: Option<&str>,
    attempt: Attempt,
    failure_source: &str,
    outcome: &str,
    latency: Duration,
) {
    if let Some(name) = namespace {
        let method = attempt.method();
        metrics::record_nexus_outbound_request(name, method, failure_source, outcome);
        metrics::record_nexus_outbound_latency(name, method, latency);
    }
}

/// Count a call that wasn't made because the operation has too little time left for it
/// (`components/nexusoperations/executors.go:271-278,318-337 @ v1.32.0`).
fn count_no_call(namespace: Option<&str>, attempt: Attempt) {
    let outcome = "operation-timeout";
    count_call(namespace, attempt, UNKNOWN, outcome, Duration::ZERO);
}

/// What becomes of a cancellation whose operation has too little time left for a call
/// (`components/nexusoperations/executors.go:45-47,858-889 @ v1.32.0`).
fn no_time(timeout_type: NexusTimeoutType) -> NexusCancellationAttemptOutcome {
    let name = nexus_timeout_name(timeout_type);
    NexusCancellationAttemptOutcome::NonRetryableFailure {
        failure: failure_to_payload(&call_error_failure(
            format!("not enough time to execute another request before {name} timeout"),
            true,
        )),
    }
}

/// What the answer to a cancel call means for the cancellation. A handler says itself whether its
/// error may be tried again, and a call without an answer that can be used is
/// (`components/nexusoperations/executors.go:858-895 @ v1.32.0`). An error means that history can't
/// take the answer.
fn cancel_outcome(
    op: &PendingNexusOperation,
    result: Result<NexusCancelResult>,
    now: OffsetDateTime,
) -> Result<NexusCancellationAttemptOutcome> {
    let failed = |failure: Failure, retryable| {
        cancellation_failure_outcome(&RandomIdentities, op, failure, retryable, now)
    };
    Ok(match result {
        Ok(NexusCancelResult::Succeeded) => NexusCancellationAttemptOutcome::Succeeded,
        Ok(NexusCancelResult::HandlerError {
            error_type,
            failure,
            retryable,
        }) => failed(
            external_handler_failure(&error_type, failure.as_ref())?,
            retryable,
        ),
        Ok(NexusCancelResult::UnexpectedResponse { message }) => {
            failed(call_error_failure(message, false), true)
        }
        Err(error) => failed(call_error_failure(error.to_string(), false), true),
    })
}
