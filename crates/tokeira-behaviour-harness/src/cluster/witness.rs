//! Pure validation of chronological receipts, without scheduling or mutation search.
//!
//! Commit positions are fixed by the trace. Only unversioned observations admit
//! several cuts. Source-derived public contracts constrain those cuts and the
//! recorded multi-commit calls without rebuilding or reordering this witness.

mod contracts;
mod methods;

use super::{Event, HarnessError, TaskKey, adapter::ReplySource};
use crate::error::{FailureClass, WitnessRule};
use std::collections::{BTreeMap, BTreeSet};
use tokeira_runtime::test_hooks::{
    OperationKey, ReadVersion, ResourceKey, StoreAccess, StoreCall, StoreCompletion, StoreFault,
    StoreOutcome,
};
use tokeira_types::{RunKey, TransitionSeq};

/// Causal attribution is independent of the lane's executor identity.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum Owner {
    /// Scenario invocation, distinguished even if its task is reused sequentially.
    Public(TaskKey, usize),
    /// Explicit pass invocation, including its causally submitted lane work.
    Pass(TaskKey, usize),
    /// Setup RPC on the builder task; previously spawned descendants are internal.
    Construction(TaskKey, usize),
    /// Background or construction work with no public or pass ancestor.
    Internal(TaskKey),
}

/// Cancellation is distinct from returning a service reply.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Interval {
    /// Attribution reused by every owned receipt and observation.
    pub(super) owner: Owner,
    /// Position of the original request or pass invocation in the retained trace.
    pub(super) invocation: usize,
    /// Real return boundary, including service and fixture-deadline errors.
    pub(super) returned: Option<usize>,
    /// Drop boundary when teardown prevented a return.
    pub(super) cancelled: Option<usize>,
    /// True only for an OK service response, never for local cancellation.
    pub(super) acknowledged: bool,
}

/// One backend application, including opaque auxiliary writes with no run sequence.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Commit {
    /// Actual completion position; late effects keep their late position.
    pub(super) at: usize,
    /// Entry position associates delayed effects with their original call.
    pub(super) entry: usize,
    /// Original declaration and stable operation identity.
    pub(super) call: StoreCall,
    /// Backend application independent of the caller's reply status.
    pub(super) receipt: StoreCompletion,
    /// Submitter attribution, rather than the lane executing the commit.
    pub(super) owner: Owner,
    /// The only exception to a returned public call's upper time bound.
    pub(super) late: bool,
}

/// A cut counts recorded write receipts strictly before an observation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum Point {
    /// A versioned observation is pinned to its actual completion.
    Recorded { at: usize, historical: bool },
    /// All admissible prefixes; public contracts may further restrict this set.
    Cuts(Vec<usize>),
}

/// Reads and nonmutating calls retain their evidence for later public contracts.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Observation {
    /// Public, pass, or internal work responsible for the observation.
    pub(super) owner: Owner,
    /// Absent for a call-level no-op without its own store boundary.
    pub(super) operation: Option<OperationKey>,
    /// Exact versions or absence, with no reconstructed follow-up read.
    pub(super) versions: Vec<ReadVersion>,
    /// Fixed completion or the remaining admissible commit prefixes.
    pub(super) point: Point,
}

/// A failed reply alone cannot decide whether its command took effect.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Ambiguity {
    /// The failed attempt, not a later retry's distinct operation key.
    pub(super) operation: OperationKey,
    /// Reply boundary at which both outcomes were still possible to the caller.
    pub(super) at: usize,
    /// Whether later observations still admit this attempt applying.
    pub(super) applied_possible: bool,
    /// Whether later observations still admit this attempt applying nothing.
    pub(super) unapplied_possible: bool,
    /// A later current read, retry receipt, or cancellation can settle the doubt.
    pub(super) resolved_at: Option<usize>,
}

/// Chronological mechanical and public-contract evidence from one retained trace.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Witness {
    /// Matched invocations and returns or explicit cancellations.
    pub(super) intervals: Vec<Interval>,
    /// Fixed chronological applications; opaque writes retain empty run receipts.
    pub(super) commits: Vec<Commit>,
    /// Reads and unversioned decisions, without invented versions.
    pub(super) observations: Vec<Observation>,
    /// What later observations establish about ambiguous attempt outcomes.
    pub(super) ambiguities: Vec<Ambiguity>,
    /// Calls with multiple successful write receipts, including auxiliary writes.
    /// Their public atomicity is deliberately not inferred from these receipts.
    pub(super) multi_commit_calls: Vec<(TaskKey, Vec<usize>)>,
    /// Source-derived public transactions and their bound execution roles.
    pub(super) contracts: Vec<contracts::ContractResult>,
}

type Key = (TaskKey, u64);

fn key(operation: &OperationKey) -> Key {
    (operation.task.clone(), operation.ordinal)
}

fn reject(rule: WitnessRule, at: usize, detail: impl std::fmt::Debug) -> HarnessError {
    let mut error = HarnessError::new(
        FailureClass::Witness,
        format!("{rule:?} at trace position {at}: {detail:?}"),
    );
    error.witness_rule = Some(rule);
    error
}

fn owner(call: &StoreCall, intervals: &[Interval], entry: usize) -> Result<Owner, HarnessError> {
    let origin = call
        .origin
        .as_ref()
        .ok_or_else(|| reject(WitnessRule::Origin, entry, &call.key))?;
    // Construction calls reuse the builder task. Its runtime descendants were
    // spawned before those calls and cannot be attributed to a setup RPC merely
    // because that RPC shares their ancestor. Scenario calls have dedicated tasks.
    for public in [true, false] {
        if let Some(interval) = intervals
            .iter()
            .filter(|interval| match &interval.owner {
                Owner::Public(task, _) if public => origin.0.starts_with(&task.0),
                Owner::Pass(task, _) if !public => origin.0.starts_with(&task.0),
                _ => false,
            })
            .max_by_key(|interval| {
                let depth = match &interval.owner {
                    Owner::Public(task, _) | Owner::Pass(task, _) => task.0.len(),
                    _ => 0,
                };
                (
                    depth,
                    interval.invocation <= entry,
                    if interval.invocation <= entry {
                        interval.invocation
                    } else {
                        usize::MAX - interval.invocation
                    },
                )
            })
        {
            return Ok(interval.owner.clone());
        }
    }
    if let Some(interval) = intervals.iter().find(|interval| {
        matches!(&interval.owner, Owner::Construction(task, _) if task == origin)
            && interval.invocation <= entry
            && interval.returned.is_none_or(|end| entry <= end)
    }) {
        return Ok(interval.owner.clone());
    }
    Ok(Owner::Internal(origin.clone()))
}

fn intervals(trace: &[Event]) -> Result<Vec<Interval>, HarnessError> {
    let mut result = Vec::<Interval>::new();
    for (at, event) in trace.iter().enumerate() {
        let (task, public, returning, acknowledged) = match event {
            Event::Invoke { task, .. } => (task, true, false, false),
            Event::PassInvoke { task, .. } => (task, false, false, false),
            Event::CallCancelled(task) => (task, true, true, false),
            Event::PassCancelled(task) => (task, false, true, false),
            Event::Return { task, result } => (
                task,
                true,
                true,
                result.as_ref().is_ok_and(|reply| {
                    reply.source == ReplySource::Service && reply.outcome.is_ok()
                }),
            ),
            Event::PassReturn { task, .. } => (task, false, true, false),
            _ => continue,
        };
        let owner = if public
            && task
                .0
                .get(1)
                .is_some_and(|segment| segment.label == "construction")
        {
            Owner::Construction(task.clone(), at)
        } else if public {
            Owner::Public(task.clone(), at)
        } else {
            Owner::Pass(task.clone(), at)
        };
        let previous = result.iter_mut().rev().find(|interval| {
            interval.returned.is_none()
                && interval.cancelled.is_none()
                && match &interval.owner {
                    Owner::Public(key, _) | Owner::Construction(key, _) if public => key == task,
                    Owner::Pass(key, _) if !public => key == task,
                    _ => false,
                }
        });
        if returning {
            let interval = previous.ok_or_else(|| reject(WitnessRule::Records, at, task))?;
            if matches!(event, Event::CallCancelled(_) | Event::PassCancelled(_)) {
                interval.cancelled = Some(at);
            } else {
                interval.returned = Some(at);
            }
            interval.acknowledged = acknowledged;
        } else {
            if previous.is_some() {
                return Err(reject(WitnessRule::Records, at, task));
            }
            result.push(Interval {
                owner,
                invocation: at,
                returned: None,
                cancelled: None,
                acknowledged,
            });
        }
    }
    if result
        .iter()
        .any(|interval| interval.returned.is_none() && interval.cancelled.is_none())
    {
        return Err(reject(
            WitnessRule::Records,
            trace.len(),
            "invocation without return or cancellation",
        ));
    }
    Ok(result)
}

/// Build and check a complete trace or a prefix ending in recorded cancellation.
pub(super) fn check(trace: &[Event]) -> Result<Witness, HarnessError> {
    let mut witness = Witness {
        intervals: intervals(trace)?,
        commits: Vec::new(),
        observations: Vec::new(),
        ambiguities: Vec::new(),
        multi_commit_calls: Vec::new(),
        contracts: Vec::new(),
    };
    let mut entries = BTreeMap::<Key, (usize, &StoreCall)>::new();
    let mut completed = BTreeSet::new();
    let mut held = BTreeMap::<Key, &StoreCall>::new();
    let mut settled = BTreeSet::new();
    let mut versions = BTreeMap::<RunKey, TransitionSeq>::new();
    let mut present = BTreeSet::<RunKey>::new();
    let mut requests = BTreeMap::<String, usize>::new();
    let mut receipts = Vec::new();
    for (at, event) in trace.iter().enumerate() {
        match event {
            Event::Enter(call) => {
                owner(call, &witness.intervals, at)?;
                if entries.insert(key(&call.key), (at, call)).is_some() {
                    return Err(reject(WitnessRule::Records, at, &call.key));
                }
            }
            Event::Cancelled(operation) => {
                if !entries.contains_key(&key(operation)) || !completed.insert(key(operation)) {
                    return Err(reject(WitnessRule::Records, at, operation));
                }
            }
            Event::LateHeld(call) => {
                if !entries
                    .get(&key(&call.key))
                    .is_some_and(|(_, entry)| *entry == call)
                    || held.insert(key(&call.key), call).is_some()
                {
                    return Err(reject(WitnessRule::Records, at, &call.key));
                }
            }
            Event::LateCancelled(operation) => {
                if !held.contains_key(&key(operation)) || !settled.insert(key(operation)) {
                    return Err(reject(WitnessRule::Records, at, operation));
                }
            }
            Event::Complete { call, completion } | Event::LateComplete { call, completion } => {
                let late = matches!(event, Event::LateComplete { .. });
                let (entry, entered) = entries
                    .get(&key(&call.key))
                    .ok_or_else(|| reject(WitnessRule::Records, at, &call.key))?;
                if *entered != call
                    || if late {
                        !held.contains_key(&key(&call.key))
                            || !completed.contains(&key(&call.key))
                            || !settled.insert(key(&call.key))
                            || completion.fault != Some(StoreFault::LateLanding)
                    } else {
                        !completed.insert(key(&call.key))
                    }
                {
                    return Err(reject(WitnessRule::Records, at, &call.key));
                }
                let owner = owner(call, &witness.intervals, *entry)?;
                let receipt = Receipt {
                    at,
                    entry: *entry,
                    call,
                    completion,
                    owner,
                    late,
                };
                check_receipt(
                    &receipt,
                    &mut witness,
                    &mut versions,
                    &mut present,
                    &mut requests,
                )?;
                receipts.push(receipt);
            }
            _ => {}
        }
    }
    if entries.len() != completed.len() || held.len() != settled.len() {
        return Err(reject(
            WitnessRule::Records,
            trace.len(),
            "unfinished store attempt",
        ));
    }
    for receipt in &receipts {
        if !receipt.late
            && receipt.completion.fault == Some(StoreFault::LateLanding)
            && !held.contains_key(&key(&receipt.call.key))
        {
            return Err(reject(
                WitnessRule::Records,
                receipt.at,
                "timeout without a held attempt",
            ));
        }
    }
    for (operation, _) in held {
        if !receipts.iter().any(|receipt| {
            key(&receipt.call.key) == operation
                && !receipt.late
                && receipt.completion.fault == Some(StoreFault::LateLanding)
        }) {
            return Err(reject(
                WitnessRule::Records,
                trace.len(),
                "held without timeout",
            ));
        }
    }
    check_acknowledged(&witness, &receipts)?;
    finish_observations(trace, &receipts, &mut witness)?;
    finish_ambiguities(trace, &receipts, &mut witness);
    contracts::check(trace, &receipts, &mut witness)?;
    for interval in &witness.intervals {
        if let Owner::Public(task, _) = &interval.owner {
            let commits: Vec<_> = witness
                .commits
                .iter()
                .filter(|commit| commit.owner == interval.owner)
                .map(|commit| commit.at)
                .collect();
            if commits.len() > 1 {
                witness.multi_commit_calls.push((task.clone(), commits));
            }
        }
    }
    Ok(witness)
}

struct Receipt<'a> {
    at: usize,
    entry: usize,
    call: &'a StoreCall,
    completion: &'a StoreCompletion,
    owner: Owner,
    late: bool,
}

fn pre_apply(receipt: &Receipt<'_>) -> bool {
    matches!(
        receipt.completion.fault,
        Some(StoreFault::SerializationConflict | StoreFault::TimeoutBeforeApply)
    ) || (!receipt.late && receipt.completion.fault == Some(StoreFault::LateLanding))
}

fn certainly_empty(receipt: &Receipt<'_>) -> bool {
    pre_apply(receipt)
        || matches!(
            receipt.completion.outcome,
            StoreOutcome::Conflict | StoreOutcome::Duplicate | StoreOutcome::Refused
        )
}

fn request_key(run: RunKey, request: &str) -> String {
    format!("{}/{request}", run.0)
}

fn effect_keys(call: &StoreCall) -> BTreeSet<String> {
    // Temporal stores signal IDs on the run's mutable state, not on the
    // workflow name (service/history/api/signalworkflow/api.go @ v1.31.0).
    // A new run may therefore reuse an ID. Equal OCC versions on one run,
    // in contrast, can name competing requests and cannot identify retries.
    call.resources
        .iter()
        .filter_map(|resource| match resource {
            ResourceKey::Named { domain, key } if domain == "transition-request" => {
                Some(key.clone())
            }
            // A prepared manifest is immutable for its token and generation. Its
            // publication is one effect even when its caller retries that token.
            ResourceKey::Named { domain, key }
                if domain == "preparation" && call.method == "publish_prepared_run" =>
            {
                Some(format!("publication/{key}"))
            }
            _ => None,
        })
        .collect()
}

fn check_receipt(
    receipt: &Receipt<'_>,
    witness: &mut Witness,
    versions: &mut BTreeMap<RunKey, TransitionSeq>,
    present: &mut BTreeSet<RunKey>,
    requests: &mut BTreeMap<String, usize>,
) -> Result<(), HarnessError> {
    let Receipt {
        at,
        call,
        completion,
        owner,
        late,
        ..
    } = receipt;
    let write = matches!(call.access, StoreAccess::Write(_));
    let effect = !completion.applied_runs.is_empty();
    let commit = write
        && (effect || completion.outcome == StoreOutcome::Applied && !methods::transition(call));
    if effect && certainly_empty(receipt) {
        return Err(reject(WitnessRule::PreApply, *at, &call.key));
    }
    if write
        && !certainly_empty(receipt)
        && (!call.participants_known || !completion.participants_known)
    {
        return Err(reject(WitnessRule::Participants, *at, &call.key));
    }
    if call.declared_runs != completion.declared_runs
        || call.participants_known != completion.participants_known
    {
        return Err(reject(
            WitnessRule::Records,
            *at,
            "declaration changed after entry",
        ));
    }
    let declared: BTreeSet<_> = call.declared_runs.iter().copied().collect();
    let applied: BTreeSet<_> = completion.applied_runs.iter().map(|run| run.run).collect();
    if effect && (declared != applied || applied.len() != completion.applied_runs.len() || !write) {
        return Err(reject(WitnessRule::Atomicity, *at, &call.key));
    }
    if write && methods::transition(call) && completion.outcome == StoreOutcome::Duplicate {
        let keys = effect_keys(call);
        if !keys.is_empty() && !keys.iter().all(|request| requests.contains_key(request)) {
            return Err(reject(
                WitnessRule::AcknowledgedEffect,
                *at,
                "duplicate without its original effect",
            ));
        }
    }
    if write
        && methods::transition(call)
        && completion.outcome == StoreOutcome::Applied
        && !declared.is_empty()
        && !effect
    {
        return Err(reject(WitnessRule::AcknowledgedEffect, *at, &call.key));
    }
    let interval = witness
        .intervals
        .iter()
        .find(|interval| interval.owner == *owner);
    if let Some(interval) = interval {
        if commit
            && !late
            && matches!(owner, Owner::Public(_, _))
            && (*at < interval.invocation || interval.returned.is_some_and(|end| *at > end))
        {
            return Err(reject(WitnessRule::RealTime, *at, &call.key));
        }
        if !write
            && !completion.read_versions.is_empty()
            && (*at < interval.invocation || interval.returned.is_some_and(|end| *at > end))
        {
            return Err(reject(WitnessRule::ObservationPoint, *at, &call.key));
        }
    }
    if effect {
        for request in effect_keys(call) {
            if requests.insert(request, *at).is_some() {
                return Err(reject(WitnessRule::Retry, *at, &call.key));
            }
        }
        for applied in &completion.applied_runs {
            // Reset publishes a reconstructed sequence-zero image; ordinary
            // starts publish their first transition at one. Both then advance by one.
            let initial = u64::from(call.method != "materialize_reset_successor");
            let expected = versions
                .get(&applied.run)
                .map_or(Some(initial), |seq| seq.0.checked_add(1));
            if Some(applied.transition_seq.0) != expected {
                return Err(reject(WitnessRule::MutationOrder, *at, applied));
            }
            versions.insert(applied.run, applied.transition_seq);
            if methods::removal(call) {
                present.remove(&applied.run);
            } else {
                present.insert(applied.run);
            }
        }
    }
    if commit {
        witness.commits.push(Commit {
            at: *at,
            entry: receipt.entry,
            call: (*call).clone(),
            receipt: (*completion).clone(),
            owner: owner.clone(),
            late: *late,
        });
    }
    for dedupe in &completion.deduplicated {
        let request = request_key(dedupe.applied.run, &dedupe.request);
        let original = witness
            .commits
            .iter()
            .find(|commit| {
                commit.receipt.applied_runs.contains(&dedupe.applied)
                    && (effect_keys(&commit.call).contains(&request)
                        || commit.call.method == "publish_prepared_run")
            })
            .ok_or_else(|| reject(WitnessRule::AcknowledgedEffect, *at, dedupe))?;
        // A publication token does not expose its manifest's request IDs. The
        // dedupe row supplies that association, including the original sequence.
        if requests
            .insert(request, original.at)
            .is_some_and(|previous| previous != original.at)
        {
            return Err(reject(WitnessRule::Retry, *at, dedupe));
        }
        if completion.read_versions.is_empty() {
            return Err(reject(
                WitnessRule::Metadata,
                *at,
                "dedupe lookup without a current version",
            ));
        }
    }
    if !write {
        let historical =
            methods::historical(call).ok_or_else(|| reject(WitnessRule::Metadata, *at, call))?;
        if !historical {
            for read in &completion.read_versions {
                let expected = present.contains(&read.run).then(|| versions[&read.run]);
                if read.transition_seq != expected {
                    return Err(reject(WitnessRule::ReadVersion, *at, read));
                }
            }
        }
        if !completion.read_versions.is_empty() {
            witness.observations.push(Observation {
                owner: owner.clone(),
                operation: Some(call.key.clone()),
                versions: completion.read_versions.clone(),
                point: Point::Recorded {
                    at: *at,
                    historical,
                },
            });
        }
    }
    Ok(())
}

fn check_acknowledged(witness: &Witness, receipts: &[Receipt<'_>]) -> Result<(), HarnessError> {
    for interval in witness
        .intervals
        .iter()
        .filter(|interval| interval.acknowledged)
    {
        let end = interval.returned.expect("acknowledgement has a return");
        for failed in receipts.iter().filter(|receipt| {
            receipt.owner == interval.owner
                && !receipt.late
                && matches!(receipt.call.access, StoreAccess::Write(_))
                && receipt.completion.returned_error.is_some()
        }) {
            let keys = effect_keys(failed.call);
            // A success on an unrelated command in the same public call is not
            // evidence of recovery. Only this attempt or its request identities count.
            let recovered = receipts.iter().any(|receipt| {
                receipt.at <= end
                    && (receipt.call.key == failed.call.key
                        || (!keys.is_empty() && keys == effect_keys(receipt.call)))
                    && (receipt.completion.outcome == StoreOutcome::Applied && !pre_apply(receipt)
                        || receipt.completion.outcome == StoreOutcome::Duplicate
                            && witness.commits.iter().any(|commit| {
                                commit.at <= receipt.at
                                    && !keys.is_empty()
                                    && keys.is_subset(&effect_keys(&commit.call))
                            }))
            });
            let recovered = recovered
                || (!keys.is_empty()
                    && receipts.iter().any(|receipt| {
                        receipt.owner == interval.owner
                            && receipt.at > failed.at
                            && receipt.at <= end
                            && keys.iter().all(|key| {
                                receipt.completion.deduplicated.iter().any(|dedupe| {
                                    *key == request_key(dedupe.applied.run, &dedupe.request)
                                })
                            })
                    }));
            if !recovered {
                return Err(reject(
                    WitnessRule::AcknowledgedEffect,
                    end,
                    &failed.call.key,
                ));
            }
        }
    }
    Ok(())
}

fn cuts(witness: &Witness, start: usize, end: usize) -> Result<Vec<usize>, HarnessError> {
    if start > end {
        return Err(reject(WitnessRule::ObservationPoint, end, "empty interval"));
    }
    let commits = &witness.commits;
    // The interval intersects every cut from its starting prefix through its
    // ending prefix. No permutation of the actual mutations is ever considered.
    let first = commits.partition_point(|commit| commit.at < start);
    let last = commits.partition_point(|commit| commit.at <= end);
    Ok((first..=last).collect())
}

fn finish_observations(
    trace: &[Event],
    receipts: &[Receipt<'_>],
    witness: &mut Witness,
) -> Result<(), HarnessError> {
    for receipt in receipts.iter().filter(|receipt| {
        receipt.completion.applied_runs.is_empty()
            && receipt.completion.read_versions.is_empty()
            && !receipt.late
    }) {
        let interval = witness
            .intervals
            .iter()
            .find(|interval| interval.owner == receipt.owner);
        let start = interval.map_or(receipt.entry, |interval| {
            interval.invocation.max(receipt.entry)
        });
        let end = interval
            .and_then(|interval| interval.returned.or(interval.cancelled))
            .unwrap_or(receipt.at)
            .min(receipt.at);
        let point = Point::Cuts(cuts(witness, start, end)?);
        witness.observations.push(Observation {
            owner: receipt.owner.clone(),
            operation: Some(receipt.call.key.clone()),
            versions: Vec::new(),
            point,
        });
    }
    for interval in &witness.intervals {
        if !witness
            .commits
            .iter()
            .any(|commit| commit.owner == interval.owner && !commit.receipt.applied_runs.is_empty())
        {
            // A resolving read need not be the cached lane decision's image.
            // Only a found dedupe record fixes that decision to the lookup.
            let dedupe = receipts.iter().find(|receipt| {
                receipt.owner == interval.owner && !receipt.completion.deduplicated.is_empty()
            });
            let point = match dedupe {
                Some(receipt) => Point::Recorded {
                    at: receipt.at,
                    historical: false,
                },
                None => Point::Cuts(cuts(
                    witness,
                    interval.invocation,
                    interval
                        .returned
                        .or(interval.cancelled)
                        .unwrap_or(trace.len()),
                )?),
            };
            witness.observations.push(Observation {
                owner: interval.owner.clone(),
                operation: None,
                versions: dedupe
                    .map_or_else(Vec::new, |receipt| receipt.completion.read_versions.clone()),
                point,
            });
        }
    }
    Ok(())
}

fn finish_ambiguities(trace: &[Event], receipts: &[Receipt<'_>], witness: &mut Witness) {
    for receipt in receipts.iter().filter(|receipt| {
        !receipt.late
            && matches!(
                receipt.completion.fault,
                Some(StoreFault::AmbiguousAfterApply | StoreFault::LateLanding)
            )
            && receipt.completion.returned_error.is_some()
    }) {
        let actual = witness
            .commits
            .iter()
            .find(|commit| commit.call.key == receipt.call.key);
        let resolved = actual.and_then(|commit| {
            witness
                .observations
                .iter()
                .filter_map(|observation| {
                    let Point::Recorded {
                        at,
                        historical: false,
                    } = observation.point
                    else {
                        return None;
                    };
                    (at > commit.at
                        && !commit.receipt.applied_runs.is_empty()
                        && commit.receipt.applied_runs.iter().all(|applied| {
                            observation.versions.iter().any(|read| {
                                read.run == applied.run
                                    && read
                                        .transition_seq
                                        .is_some_and(|seq| seq >= applied.transition_seq)
                            })
                        }))
                    .then_some(at)
                })
                .min()
        });
        let deduplicated = actual.and_then(|commit| {
            receipts
                .iter()
                .find(|later| {
                    later.at > receipt.at
                        && later.completion.deduplicated.iter().any(|dedupe| {
                            commit.receipt.applied_runs.contains(&dedupe.applied)
                                && effect_keys(&commit.call)
                                    .contains(&request_key(dedupe.applied.run, &dedupe.request))
                        })
                })
                .map(|later| later.at)
        });
        let resolved = resolved.into_iter().chain(deduplicated).min();
        let cancelled = trace.iter().enumerate().find_map(|(at, event)| {
            matches!(event, Event::LateCancelled(key) if *key == receipt.call.key).then_some(at)
        });
        let refused = receipts
            .iter()
            .find(|later| {
                later.late && later.call.key == receipt.call.key && certainly_empty(later)
            })
            .map(|later| later.at);
        let negative = cancelled.or(refused);
        witness.ambiguities.push(Ambiguity {
            operation: receipt.call.key.clone(),
            at: receipt.at,
            applied_possible: negative.is_none(),
            unapplied_possible: resolved.is_none(),
            resolved_at: resolved.or(negative),
        });
    }
}
