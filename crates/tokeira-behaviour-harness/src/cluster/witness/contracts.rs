//! Bind source-derived transaction roles to receipts and constrain public cuts.
//!
//! Private preparation writes remain in chronological commit accounting, but do
//! not become public effects. No schedule or effect is synthesized here. A split
//! is legal precisely when its complete effect can still occupy a single point.

use super::*;
use crate::rpc::RpcRequest;
use tokeira_behaviour_model::atomicity::{self, Change, Contract, Method, Role};
use tokeira_proto::enums::{
    WorkflowExecutionStatus, WorkflowIdConflictPolicy, WorkflowIdReusePolicy,
};
use tokeira_runtime::test_hooks::RunImage;
use tokeira_types::ExecutionStatus;

/// Bound roles and the public outcome retained beside the mechanical witness.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(in crate::cluster) struct ContractResult {
    /// Public interval selected from the trace, including construction calls.
    pub(in crate::cluster) owner: Owner,
    /// Model rule and required public changes.
    pub(in crate::cluster) contract: Contract,
    /// Run identities observed for the model's execution roles.
    pub(in crate::cluster) roles: BTreeMap<Role, RunKey>,
    /// The completed trace establishes the complete effect rather than none.
    pub(in crate::cluster) applied: bool,
    /// Run-changing receipts only; preparation remains in `multi_commit_calls`.
    pub(in crate::cluster) commits: Vec<usize>,
}

fn image_before<'a>(receipts: &'a [Receipt<'_>], run: RunKey, at: usize) -> Option<&'a RunImage> {
    receipts.iter().rev().filter(|r| r.at < at).find_map(|r| {
        r.completion
            .run_images
            .iter()
            .find(|image| image.applied.run == run)
    })
}

fn resolved(receipts: &[&Receipt<'_>], method: &str, at: usize) -> Option<RunKey> {
    receipts
        .iter()
        .filter(|r| r.at < at && r.call.method == method)
        .find_map(|r| {
            r.completion
                .read_versions
                .iter()
                .find(|v| v.transition_seq.is_some())
                .map(|v| v.run)
        })
}

fn status(image: &RunImage) -> WorkflowExecutionStatus {
    match image.status {
        ExecutionStatus::Running | ExecutionStatus::Paused => WorkflowExecutionStatus::Running,
        ExecutionStatus::Completed => WorkflowExecutionStatus::Completed,
        ExecutionStatus::Failed => WorkflowExecutionStatus::Failed,
        ExecutionStatus::Cancelled => WorkflowExecutionStatus::Canceled,
        ExecutionStatus::Terminated => WorkflowExecutionStatus::Terminated,
        ExecutionStatus::ContinuedAsNew => WorkflowExecutionStatus::ContinuedAsNew,
        ExecutionStatus::TimedOut => WorkflowExecutionStatus::TimedOut,
    }
}

fn request(request: &RpcRequest) -> Option<(Method, i32, i32)> {
    match request {
        RpcRequest::StartWorkflowExecution(r) => Some((
            Method::Start,
            r.workflow_id_conflict_policy,
            r.workflow_id_reuse_policy,
        )),
        RpcRequest::SignalWithStartWorkflowExecution(r) => Some((
            Method::SignalWithStart,
            r.workflow_id_conflict_policy,
            r.workflow_id_reuse_policy,
        )),
        RpcRequest::ResetWorkflowExecution(_) => Some((Method::Reset, 0, 0)),
        _ => None,
    }
}

fn public(owner: &Owner) -> bool {
    matches!(
        owner,
        Owner::Public(..) | Owner::Construction(..) | Owner::Pass(..)
    )
}

fn workflow_request(request: &RpcRequest) -> Option<(&str, &str)> {
    match request {
        RpcRequest::StartWorkflowExecution(r) => Some((&r.namespace, &r.workflow_id)),
        RpcRequest::SignalWithStartWorkflowExecution(r) => Some((&r.namespace, &r.workflow_id)),
        RpcRequest::DescribeWorkflowExecution(r) => {
            Some((&r.namespace, &r.execution.as_ref()?.workflow_id))
        }
        RpcRequest::GetWorkflowExecutionHistory(r) => {
            Some((&r.namespace, &r.execution.as_ref()?.workflow_id))
        }
        RpcRequest::ResetWorkflowExecution(r) => {
            Some((&r.namespace, &r.workflow_execution.as_ref()?.workflow_id))
        }
        RpcRequest::SignalWorkflowExecution(r) => {
            Some((&r.namespace, &r.workflow_execution.as_ref()?.workflow_id))
        }
        RpcRequest::TerminateWorkflowExecution(r) => {
            Some((&r.namespace, &r.workflow_execution.as_ref()?.workflow_id))
        }
        RpcRequest::RequestCancelWorkflowExecution(r) => {
            Some((&r.namespace, &r.workflow_execution.as_ref()?.workflow_id))
        }
        _ => None,
    }
}

fn affects(call: &StoreCall, runs: &BTreeSet<RunKey>, workflow: &str) -> bool {
    call.resources.iter().any(|key| match key {
        ResourceKey::Run(run) => runs.contains(run),
        ResourceKey::Named { domain, key } => domain == "workflow" && key == workflow,
        _ => false,
    })
}

/// Refuse unknown multi-write public effects before considering admissible cuts.
pub(super) fn check(
    trace: &[Event],
    receipts: &[Receipt<'_>],
    witness: &mut Witness,
) -> Result<(), HarnessError> {
    for interval in witness
        .intervals
        .clone()
        .iter()
        .filter(|i| matches!(i.owner, Owner::Public(..) | Owner::Construction(..)))
    {
        let owned: Vec<_> = receipts
            .iter()
            .filter(|r| r.owner == interval.owner)
            .collect();
        let writes: Vec<_> = witness
            .commits
            .iter()
            .filter(|c| c.owner == interval.owner && !c.receipt.applied_runs.is_empty())
            .cloned()
            .collect();
        // Refused attempts contribute no public effect. An error without a known
        // pre-apply refusal remains potentially effective, even without a receipt.
        let potential: BTreeSet<_> = owned
            .iter()
            .filter(|r| {
                methods::transition(r.call)
                    && !certainly_empty(r)
                    && !r.call.declared_runs.is_empty()
            })
            .map(|r| key(&r.call.key))
            .collect();
        let Event::Invoke { request: input, .. } = &trace[interval.invocation] else {
            continue;
        };
        let selection = request(input);
        let first = writes.first().map_or(usize::MAX, |c| c.at);
        let selected = selection.and_then(|(method, conflict, reuse)| {
            let base = resolved(&owned, "resolve_execution", first);
            let current = if method == Method::Reset {
                resolved(&owned, "find_latest_run", first)
            } else {
                base.or_else(|| resolved(&owned, "find_latest_run", first))
            }?;
            let image = image_before(receipts, current, first)?;
            let contract = atomicity::select(
                method,
                WorkflowIdConflictPolicy::try_from(conflict).ok()?,
                WorkflowIdReusePolicy::try_from(reuse).ok()?,
                Some(status(image)),
                base == Some(current),
            )?;
            Some((contract, current, base, image.clone()))
        });
        let Some((contract, current, base, before)) = selected else {
            if potential.len() > 1 || writes.len() > 1 {
                return Err(reject(
                    WitnessRule::Contract,
                    interval.invocation,
                    "multi-write public effect without a contract",
                ));
            }
            continue;
        };
        // Deduplicated requests and admission failures have no new transaction.
        if potential.is_empty() && writes.is_empty() {
            continue;
        }
        let mut roles = BTreeMap::from([(Role::Current, current)]);
        if let Some(base) = base.filter(|base| *base != current) {
            roles.insert(Role::Base, base);
        }
        let existing: BTreeSet<_> = roles.values().copied().collect();
        let mut after = BTreeMap::new();
        for commit in &writes {
            for applied in &commit.receipt.applied_runs {
                let image = commit
                    .receipt
                    .run_images
                    .iter()
                    .find(|image| image.applied == *applied)
                    .ok_or_else(|| {
                        reject(WitnessRule::Contract, commit.at, "missing public run image")
                    })?;
                if image.namespace != before.namespace || image.workflow != before.workflow {
                    return Err(reject(
                        WitnessRule::Contract,
                        commit.at,
                        "effect belongs to another workflow",
                    ));
                }
                if !existing.contains(&applied.run) {
                    if roles
                        .insert(Role::New, applied.run)
                        .is_some_and(|previous| previous != applied.run)
                    {
                        return Err(reject(
                            WitnessRule::Contract,
                            commit.at,
                            "more than one created execution",
                        ));
                    }
                    if image_before(receipts, applied.run, first).is_some() {
                        return Err(reject(
                            WitnessRule::Contract,
                            commit.at,
                            "created role already existed",
                        ));
                    }
                }
                after.insert(applied.run, image.clone());
            }
        }
        let changed: BTreeSet<_> = after.keys().copied().collect();
        let mut required = BTreeSet::new();
        let successor = roles.get(&Role::New).and_then(|key| after.get(key));
        let mut complete = true;
        for (role, change) in &contract.changes {
            let Some(run) = roles.get(role) else {
                complete = false;
                continue;
            };
            required.insert(*run);
            let Some(image) = after.get(run) else {
                complete = false;
                continue;
            };
            complete &= match change {
                Change::Terminate => image.status == ExecutionStatus::Terminated,
                Change::LinkReset { terminate } => {
                    successor.is_some_and(|new| image.reset_run_id == Some(new.run_id))
                        && (!terminate || image.status == ExecutionStatus::Terminated)
                }
                Change::Create { signalled } => {
                    image.status.is_open() && (!signalled || image.signal_count > 0)
                }
            };
        }
        // A closed, distinct current reset participant carries a new persistence
        // version but no public change (service/history/ndc/workflow_resetter.go:391-428 @ v1.31.0).
        let unchanged_current = !required.contains(&current)
            && after.get(&current).is_some_and(|image| {
                image.status == before.status
                    && image.reset_run_id == before.reset_run_id
                    && image.signal_count == before.signal_count
            });
        let mut public_changes = changed.clone();
        if unchanged_current {
            public_changes.remove(&current);
        }
        complete &= public_changes == required;
        if !writes.is_empty() && !complete || interval.acknowledged && !complete {
            return Err(reject(
                WitnessRule::Contract,
                interval.returned.unwrap_or(trace.len()),
                "partial public transaction at end of trace",
            ));
        }
        if let Some(end) = interval.returned {
            let before_return: BTreeSet<_> = writes
                .iter()
                .filter(|c| c.at <= end)
                .flat_map(|c| c.receipt.applied_runs.iter().map(|r| r.run))
                .collect();
            if !before_return.is_empty()
                && !changed.is_subset(&before_return)
                && !owned.iter().any(|r| {
                    r.at <= end
                        && r.completion.returned_error.is_some()
                        && matches!(
                            r.completion.fault,
                            Some(StoreFault::LateLanding | StoreFault::AmbiguousAfterApply)
                        )
                })
            {
                return Err(reject(
                    WitnessRule::Contract,
                    end,
                    "partial public transaction at return",
                ));
            }
        }
        if let (Some(first), Some(last)) = (writes.first(), writes.last())
            && first.at != last.at
        {
            let workflow = format!("{}/{}", before.namespace.0, before.workflow);
            for other in &witness.commits {
                if other.owner != interval.owner
                    && public(&other.owner)
                    && first.at < other.at
                    && other.at < last.at
                    && (!other.receipt.applied_runs.is_empty()
                        && (other
                            .receipt
                            .applied_runs
                            .iter()
                            .any(|r| changed.contains(&r.run))
                            || other.receipt.run_images.iter().any(|image| {
                                image.namespace == before.namespace
                                    && image.workflow == before.workflow
                            })
                            || affects(&other.call, &changed, &workflow)))
                {
                    return Err(reject(
                        WitnessRule::Contract,
                        other.at,
                        "another public effect acted in the transaction gap",
                    ));
                }
            }
            let low = witness.commits.partition_point(|c| c.at < first.at);
            let high = witness.commits.partition_point(|c| c.at < last.at);
            for observation in &mut witness.observations {
                if observation.owner == interval.owner || !public(&observation.owner) {
                    continue;
                }
                let related = observation
                    .versions
                    .iter()
                    .any(|r| changed.contains(&r.run))
                    || observation.operation.as_ref().is_some_and(|op| {
                        receipts
                            .iter()
                            .any(|r| r.call.key == *op && affects(r.call, &changed, &workflow))
                    })
                    || observation.operation.is_none()
                        && match &observation.owner {
                            Owner::Public(_, invocation) | Owner::Construction(_, invocation) => {
                                match &trace[*invocation] {
                                    Event::Invoke { request, .. } => {
                                        workflow_request(request).is_some()
                                            && workflow_request(request) == workflow_request(input)
                                    }
                                    _ => false,
                                }
                            }
                            _ => false,
                        };
                if !related {
                    continue;
                }
                match &mut observation.point {
                    Point::Recorded {
                        at,
                        historical: false,
                    } if first.at < *at && *at < last.at => {
                        return Err(reject(
                            WitnessRule::Contract,
                            *at,
                            "current read observed the transaction gap",
                        ));
                    }
                    Point::Cuts(cuts) => {
                        cuts.retain(|cut| *cut <= low || *cut > high);
                        if cuts.is_empty() {
                            return Err(reject(
                                WitnessRule::Contract,
                                first.at,
                                "observation has no cut outside the transaction gap",
                            ));
                        }
                    }
                    _ => {}
                }
            }
        }
        witness.contracts.push(ContractResult {
            owner: interval.owner.clone(),
            contract,
            roles,
            applied: complete && !writes.is_empty(),
            commits: writes.iter().map(|c| c.at).collect(),
        });
    }
    Ok(())
}
