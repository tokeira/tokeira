//! Resource identities come only from arguments, without an extra backend read.

use super::super::ResourceKey;
use crate::{DeliveryGuard, IntentKey, PreparationToken, RunPreparation, WriteFence};
use tokeira_kernel::{Transition, WorkflowState};
use tokeira_types::{ExecutionRef, NamespaceId, RunKey, WorkflowId};

pub(super) fn named(domain: &str, key: impl ToString) -> ResourceKey {
    ResourceKey::Named {
        domain: domain.into(),
        key: key.to_string(),
    }
}
pub(super) fn workflow(namespace: NamespaceId, workflow: &WorkflowId) -> Vec<ResourceKey> {
    vec![
        ResourceKey::Namespace(namespace),
        named("workflow", format!("{}/{}", namespace.0, workflow.0)),
    ]
}
pub(super) fn execution(execution: &ExecutionRef) -> Vec<ResourceKey> {
    let mut resources = workflow(execution.namespace_id, &execution.workflow_id);
    if let Some(run) = execution.run_id {
        resources.push(ResourceKey::Run(RunKey::derive(
            execution.namespace_id,
            &execution.workflow_id,
            run,
        )));
    }
    resources
}
pub(super) fn state(state: &WorkflowState) -> Vec<ResourceKey> {
    let mut resources = workflow(state.namespace_id, &state.workflow_id);
    resources.push(ResourceKey::Run(state.run_key));
    resources
}

// Request IDs identify effects across OCC recomputation; an expected sequence
// alone also names competing writes and therefore cannot identify a retry.
pub(super) fn transition(transition: &Transition) -> Vec<ResourceKey> {
    let mut keys = state(&transition.next_state);
    keys.extend(transition.request_dedupe_ops.iter().map(|op| {
        named(
            "transition-request",
            format!("{}/{}", transition.next_state.run_key.0, op.request_id.0),
        )
    }));
    keys
}
pub(super) fn fenced(mut resources: Vec<ResourceKey>, fence: &WriteFence) -> Vec<ResourceKey> {
    if let WriteFence::Lease(fence) = fence {
        resources.push(ResourceKey::Shard(fence.home));
    }
    unique(resources)
}
pub(super) fn unique(resources: Vec<ResourceKey>) -> Vec<ResourceKey> {
    let mut result = Vec::new();
    for resource in resources {
        if !result.contains(&resource) {
            result.push(resource);
        }
    }
    result
}
pub(super) fn intent(key: IntentKey) -> Vec<ResourceKey> {
    vec![
        ResourceKey::Run(key.source_run),
        named("outbound-intent", format!("{key:?}")),
    ]
}
pub(super) fn guard(guard: DeliveryGuard) -> Vec<ResourceKey> {
    match guard {
        DeliveryGuard::CurrentOperation {
            incarnation,
            expected_current,
        } => {
            let mut resources = vec![
                ResourceKey::Run(incarnation.key.source_run),
                named("outbound-operation", format!("{:?}", incarnation.key)),
            ];
            resources.extend(expected_current.map(ResourceKey::Run));
            resources
        }
        DeliveryGuard::Operation { incarnation } => vec![
            ResourceKey::Run(incarnation.key.source_run),
            named("outbound-operation", format!("{:?}", incarnation.key)),
        ],
        DeliveryGuard::Intent(key) => intent(key),
        DeliveryGuard::CurrentIntent {
            key,
            expected_current,
        } => {
            let mut resources = intent(key);
            resources.extend(expected_current.map(ResourceKey::Run));
            resources
        }
    }
}
pub(super) fn token(token: &PreparationToken) -> Vec<ResourceKey> {
    vec![
        ResourceKey::Run(token.target_run),
        ResourceKey::Shard(token.home),
        named("preparation", format!("{}/{}", token.id, token.generation)),
    ]
}
pub(super) fn preparation(preparation: &RunPreparation) -> Vec<ResourceKey> {
    let mut resources = state(&preparation.new_run.next_state);
    resources.extend(preparation.expected_current.map(ResourceKey::Run));
    resources.extend(
        preparation
            .participants
            .iter()
            .map(|participant| ResourceKey::Run(participant.next_state.run_key)),
    );
    if let Some(key) = preparation.successor_intent {
        resources.extend(intent(key));
    }
    resources.push(named("preparation-request", &preparation.request_key));
    unique(resources)
}
