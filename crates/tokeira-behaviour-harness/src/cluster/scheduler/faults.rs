//! Explicit interventions and their observed effects, indexed into the ordered trace.
//!
//! A selected choice is not evidence that a fault occurred: an ambiguous reply
//! requires an applied result, and a missing operation leaves an unmet claim.

use super::*;
use crate::replay::FaultChoice;
use tokeira_runtime::test_hooks::{ResourceKey, StoreOutcome};

/// A recorded policy for one owned send; acquisition-only recovery forbids Drop.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(in crate::cluster) enum HintChoice {
    /// Preserve inline delivery, even when explicitly named in the case.
    Deliver,
    /// Retain until a subsequent quiescent decision selects this hint.
    Delay,
    /// Discard only the notification; durable work remains discoverable.
    Drop,
}

/// Parsing separates delivery policies from backend failures before any execution.
#[derive(Clone, Copy, Debug)]
pub(super) enum Choice {
    /// The repository wrapper still decides whether its method permits this fault.
    Store(StoreFault),
    /// Unkeyed sends cannot match a recorded policy.
    Hint(HintChoice),
}

/// Domain prefixes separate the two independent occurrence counters. JSON keeps
/// arbitrary task labels unambiguous; joining labels with punctuation would not.
pub(in crate::cluster) fn named(domain: &str, key: &OperationKey) -> String {
    format!(
        "{domain}:{}",
        serde_json::to_string(key).expect("operation key serializes")
    )
}

/// Missing identity preserves inline delivery; no synthetic sender is invented.
pub(super) fn hint_key(hint: &Hint) -> Option<OperationKey> {
    Some(OperationKey {
        task: hint.task.clone()?,
        ordinal: hint.occurrence?,
    })
}

/// Reserved roots cannot alias any stack-created task. The origin remains in
/// full, including its occurrence; executor IDs and release order never enter it.
pub(super) fn runnable_key(domain: &str, origin: &OperationKey) -> OperationKey {
    let mut task = TaskKey::root(format!("@{domain}"));
    task.0.extend(origin.task.0.clone());
    OperationKey {
        task,
        ordinal: origin.ordinal,
    }
}

/// Actual outcomes, kept separate from requested interventions and later recovery.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(in crate::cluster) enum Effect {
    /// A valid pre-apply failure returned without an applied participant.
    Prevented(StoreOutcome),
    /// Application succeeded but its caller received the injected error.
    ReplyLost,
    /// The caller received its timeout before the owned attempt was polled.
    TimedOutWithAttemptHeld,
    /// The original optimistic check ran at this later trace position.
    Landed(StoreOutcome),
    /// Teardown disposed of the still-unpolled attempt.
    NeverLanded,
    /// A keyed send entered the runnable set without executing its callback.
    Delayed,
    /// A droppable keyed send lost its callback.
    Dropped,
    /// The original single-use callback ran at this trace position.
    Delivered,
    /// Teardown disposed of a retained callback.
    NeverDelivered,
}

/// One counted effect with the exact chronological evidence, including decisions.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(in crate::cluster) struct FaultCount {
    /// The exact claim from the replay input, including its domain.
    pub choice: FaultChoice,
    /// Trace indices make a count auditable without another store observation.
    pub effects: Vec<(usize, Effect)>,
    /// Later evidence is counted separately; selection alone proves no recovery.
    pub followups: Vec<(usize, Followup)>,
}

/// Follow-up observations require shared explicit identity, never just proximity.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(in crate::cluster) enum Followup {
    /// An attempt carrying the same explicit request-deduplication identity.
    RetryAttempt(StoreOutcome),
    /// The identical idempotent public request returned again. No transition in
    /// its interval after a lost reply is evidence of an acknowledged duplicate.
    RetryCall { acknowledged: bool, commits: usize },
    /// Writes between the timeout and late check, including those to its own run.
    LateOrder {
        intervening_commits: usize,
        same_run_commits: usize,
    },
    /// The named pass reconstructed the same advertised work and announced it.
    Rediscovered { pass: PassKind, step: u64 },
}

impl Scheduler {
    /// Install strict, nonduplicated claims before construction can enter a store.
    pub(in crate::cluster) fn with_faults(
        self,
        choices: &[FaultChoice],
    ) -> Result<Self, HarnessError> {
        {
            let mut state = self.state.lock().expect("scheduler lock poisoned");
            state.claims = choices.to_vec();
            for choice in choices {
                let (domain, encoded) = choice
                    .operation
                    .split_once(':')
                    .ok_or_else(|| input("fault operation requires a store: or hint: key"))?;
                let key: OperationKey =
                    serde_json::from_str(encoded).map_err(|e| input(e.to_string()))?;
                if key.task.0.is_empty()
                    || matches!(key.task.0[0].label.as_str(), "@hint" | "@late")
                    || named(domain, &key) != choice.operation
                {
                    return Err(input("fault operation is not a canonical scoped identity"));
                }
                let parsed = match (domain, choice.fault.as_str()) {
                    ("store", "serialization-conflict") => {
                        Choice::Store(StoreFault::SerializationConflict)
                    }
                    ("store", "timeout-before-apply") => {
                        Choice::Store(StoreFault::TimeoutBeforeApply)
                    }
                    ("store", "ambiguous-after-apply") => {
                        Choice::Store(StoreFault::AmbiguousAfterApply)
                    }
                    ("store", "late-landing") => Choice::Store(StoreFault::LateLanding),
                    ("hint", "deliver") => Choice::Hint(HintChoice::Deliver),
                    ("hint", "delay") => Choice::Hint(HintChoice::Delay),
                    ("hint", "drop") => Choice::Hint(HintChoice::Drop),
                    _ => return Err(input(format!("unknown fault choice: {choice:?}"))),
                };
                if state
                    .faults
                    .insert(choice.operation.clone(), parsed)
                    .is_some()
                {
                    return Err(input(format!(
                        "duplicate fault choice: {}",
                        choice.operation
                    )));
                }
            }
        }
        Ok(self)
    }

    /// The completed manual builder supplies the cancellation and accounting owner.
    pub(in crate::cluster) fn bind_owner(&self, owner: RuntimeShutdownHandle) {
        self.state.lock().expect("scheduler lock poisoned").owner = Some(owner);
    }

    /// Teardown is unsuccessful when any claimed intervention lacks an effect.
    pub(in crate::cluster) fn check_faults(&self) -> Result<(), HarnessError> {
        let claims = self
            .state
            .lock()
            .expect("scheduler lock poisoned")
            .claims
            .clone();
        self.fault_counts(&claims).map(|_| ())
    }

    /// Dispose of retained callbacks before cancellation joins the task owner.
    /// No teardown path drives the scheduler, so unchosen writes cannot land.
    pub(in crate::cluster) fn cancel_retained(&self) {
        let mut state = self.state.lock().expect("scheduler lock poisoned");
        let held = std::mem::take(&mut state.held);
        for (_, (call, _)) in held {
            state.trace.push(Event::LateCancelled(call.key));
        }
        let hints = std::mem::take(&mut state.hints);
        for (_, (hint, _)) in hints {
            state.trace.push(Event::HintCancelled(hint));
        }
    }

    /// Require a concrete effect for every claim. A refused ambiguous write has
    /// no reply to lose; merely selecting that fault cannot satisfy the claim.
    pub(in crate::cluster) fn fault_counts(
        &self,
        choices: &[FaultChoice],
    ) -> Result<Vec<FaultCount>, HarnessError> {
        let state = self.state.lock().expect("scheduler lock poisoned");
        if let Some(error) = &state.error {
            return Err(error.clone());
        }
        choices
            .iter()
            .map(|choice| {
                let mut effects = Vec::new();
                for (index, event) in state.trace.iter().enumerate() {
                    let effect = match event {
                        Event::Complete { call, completion }
                            if named("store", &call.key) == choice.operation =>
                        {
                            match completion.fault {
                                Some(
                                    StoreFault::SerializationConflict
                                    | StoreFault::TimeoutBeforeApply,
                                ) if completion.applied_runs.is_empty() => {
                                    Some(Effect::Prevented(completion.outcome))
                                }
                                Some(StoreFault::AmbiguousAfterApply)
                                    if completion.outcome == StoreOutcome::Applied
                                        && completion.returned_error.is_some() =>
                                {
                                    Some(Effect::ReplyLost)
                                }
                                Some(StoreFault::LateLanding)
                                    if completion.applied_runs.is_empty()
                                        && completion.returned_error.is_some() =>
                                {
                                    Some(Effect::TimedOutWithAttemptHeld)
                                }
                                _ => None,
                            }
                        }
                        Event::LateComplete { call, completion }
                            if named("store", &call.key) == choice.operation =>
                        {
                            Some(Effect::Landed(completion.outcome))
                        }
                        Event::LateCancelled(key) if named("store", key) == choice.operation => {
                            Some(Effect::NeverLanded)
                        }
                        Event::HintChoice {
                            hint,
                            choice: delivery,
                        } if matches_hint(hint, choice) => match delivery {
                            HintChoice::Delay => Some(Effect::Delayed),
                            HintChoice::Drop => Some(Effect::Dropped),
                            HintChoice::Deliver => None,
                        },
                        Event::HintDeliver(hint) if matches_hint(hint, choice) => {
                            Some(Effect::Delivered)
                        }
                        Event::HintCancelled(hint) if matches_hint(hint, choice) => {
                            Some(Effect::NeverDelivered)
                        }
                        _ => None,
                    };
                    if let Some(effect) = effect {
                        effects.push((index, effect));
                    }
                }
                if effects.is_empty() {
                    return Err(incomplete(format!(
                        "claimed fault never took effect: {choice:?}"
                    )));
                }
                let followups = followups(&state.trace, effects[0].0);
                Ok(FaultCount {
                    choice: choice.clone(),
                    effects,
                    followups,
                })
            })
            .collect()
    }
}

fn followups(trace: &[Event], effect_at: usize) -> Vec<(usize, Followup)> {
    let mut followups = Vec::new();
    match &trace[effect_at] {
        Event::Complete { call, .. } => {
            for (index, event) in trace.iter().enumerate().skip(effect_at + 1) {
                if let Event::LateComplete { call: late, .. } = event
                    && late.key == call.key
                {
                    let writes: Vec<_> = trace[effect_at + 1..index]
                        .iter()
                        .filter_map(|event| match event {
                            Event::Complete { completion, .. }
                            | Event::LateComplete { completion, .. }
                                if !completion.applied_runs.is_empty() =>
                            {
                                Some(completion)
                            }
                            _ => None,
                        })
                        .collect();
                    let same_run_commits = writes
                        .iter()
                        .filter(|write| applied_to(&call.resources, write))
                        .count();
                    followups.push((
                        index,
                        Followup::LateOrder {
                            intervening_commits: writes.len(),
                            same_run_commits,
                        },
                    ));
                }
                if let Event::Complete { call: retry, completion } = event
                    && call.repository == retry.repository && call.method == retry.method
                    && call.resources.iter().any(|key| matches!(key, ResourceKey::Named { domain, .. } if domain == "transition-request") && retry.resources.contains(key))
                {
                    followups.push((index, Followup::RetryAttempt(completion.outcome)));
                }
            }
            // Lanes belong to construction, not the caller's task ancestry.
            // Only an explicit request ID with one unambiguous active request
            // can link these counters. This is not a general call witness.
            if let Some(request) = retry_origin(trace, effect_at, call) {
                for (invoked, event) in trace.iter().enumerate().skip(effect_at + 1) {
                    if let Event::Invoke {
                        task,
                        request: retry,
                        ..
                    } = event
                        && retry.as_ref() == request
                        && let Some((returned, result)) =
                            trace.iter().enumerate().skip(invoked + 1).find_map(
                                |(index, e)| match e {
                                    Event::Return { task: done, result } if done == task => {
                                        Some((index, result))
                                    }
                                    _ => None,
                                },
                            )
                    {
                        let commits = trace[invoked..returned].iter().filter(|e| matches!(e,
                            Event::Complete { completion, .. } | Event::LateComplete { completion, .. }
                            if applied_to(&call.resources, completion)
                        )).count();
                        followups.push((
                            returned,
                            Followup::RetryCall {
                                acknowledged: result
                                    .as_ref()
                                    .is_ok_and(|reply| reply.outcome.is_ok()),
                                commits,
                            },
                        ));
                    }
                }
            }
        }
        Event::HintChoice {
            hint,
            choice: HintChoice::Drop,
        } if hint.rediscovery == Rediscovery::Pass("DiscoveryPass::run_once".into()) => {
            for (index, event) in trace.iter().enumerate().skip(effect_at + 1) {
                if let Event::HintSend(found) = event
                    && found.kind == hint.kind
                    && found.recipient == hint.recipient
                    && found.work == hint.work
                    && let Some(task) = &found.task
                    && let Some(pass_task) = trace[..index].iter().rev().find_map(|e| match e {
                        Event::PassInvoke {
                            task: pass,
                            kind: PassKind::Discovery,
                        } if task.0.starts_with(&pass.0) => Some(pass),
                        _ => None,
                    })
                    && !trace[..index]
                        .iter()
                        .any(|e| matches!(e, Event::PassReturn { task, .. } if task == pass_task))
                {
                    let step = pass_task
                        .0
                        .iter()
                        .find(|part| part.label == "step")
                        .expect("pass has step identity")
                        .ordinal;
                    followups.push((
                        index,
                        Followup::Rediscovered {
                            pass: PassKind::Discovery,
                            step,
                        },
                    ));
                }
            }
        }
        _ => {}
    }
    followups.sort_by_key(|(index, _)| *index);
    followups
}

fn matches_hint(hint: &Hint, choice: &FaultChoice) -> bool {
    hint_key(hint).is_some_and(|key| named("hint", &key) == choice.operation)
}

fn applied_to(resources: &[ResourceKey], completion: &StoreCompletion) -> bool {
    // A guarded write also names runs it only read. Only the backend receipt
    // identifies which runs advanced; argument overlap cannot prove a mutation.
    completion
        .applied_runs
        .iter()
        .any(|applied| resources.contains(&ResourceKey::Run(applied.run)))
}

fn request_identity(request: &RpcRequest) -> Option<(&str, &str, &str)> {
    let (namespace, workflow, request_id) = match request {
        RpcRequest::StartWorkflowExecution(request) => (
            request.namespace.as_str(),
            request.workflow_id.as_str(),
            request.request_id.as_str(),
        ),
        RpcRequest::SignalWorkflowExecution(request) => (
            request.namespace.as_str(),
            request.workflow_execution.as_ref()?.workflow_id.as_str(),
            request.request_id.as_str(),
        ),
        _ => return None,
    };
    (!request_id.is_empty()).then_some((namespace, workflow, request_id))
}

fn retry_origin<'a>(trace: &'a [Event], before: usize, call: &StoreCall) -> Option<&'a RpcRequest> {
    let candidates: Vec<_> = trace[..before]
        .iter()
        .filter_map(|event| {
            let Event::Invoke { task, request, .. } = event else {
                return None;
            };
            let (namespace, workflow, id) = request_identity(request)?;
            let matches = |domain: &str, value: &str| {
                call.resources.iter().any(|resource| {
                    matches!(resource, ResourceKey::Named { domain: actual, key }
                if actual == domain && key.split_once('/').is_some_and(|(_, tail)| tail == value))
                })
            };
            (matches("workflow", workflow) && matches("transition-request", id))
                .then_some((task, request, namespace))
        })
        .collect();
    // Namespace names are public while store resources contain namespace UUIDs.
    // Cross-namespace reuse cannot be resolved here and must remain uncounted.
    let namespace = candidates.first()?.2;
    if candidates.iter().any(|candidate| candidate.2 != namespace) {
        return None;
    }
    let mut active = candidates.into_iter().filter(|(task, _, _)| {
        !trace[..before]
            .iter()
            .any(|event| matches!(event, Event::Return { task: done, .. } if done == *task))
    });
    let (_, request, _) = active.next()?;
    active.next().is_none().then_some(request.as_ref())
}
