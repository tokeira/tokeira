//! While a fleet is upgraded, a node of 0.9.1 can be home to a task queue whose
//! runs a node of 1.32 owns. It routes their workflow tasks by what it reads of
//! them, so both releases must send a task to the same version.

use proptest::prelude::*;
use tokeira_kernel::{
    ContinueAsNewVersioningBehavior, VersioningBehavior, VersioningOverride,
    WorkerDeploymentVersionRef, WorkflowVersioningInfo,
};
use tokeira_storage::{
    BuildId, DeploymentName, StoredRoutingConfig, WorkerDeploymentVersionKey,
    codec::encode_workflow_state, previous_release as then,
};
use tokeira_types::DeploymentId;

use super::workflow_task::{
    resolve_workflow_task_target_version,
    tests::{open_state, owner_refuses_offer},
};
use crate::workflow_delivery::normal_queue;

/// 0.9.1's choice, copied from `runtime/workflow_task.rs` at the tag `v0.9.1`
/// and never edited to make a test pass. The ramp's arithmetic is the current
/// one: it hasn't changed since the tag, and `ramp_tests` pins it.
mod at_0_9_1 {
    use tokeira_storage::previous_release::{
        ContinueAsNewVersioningBehavior, StoredRoutingConfig, VersioningBehavior,
        VersioningOverride, WorkerDeploymentVersionKey, WorkerDeploymentVersionRef, WorkflowState,
    };
    use tokeira_types::WorkflowId;

    use super::super::ramp;

    #[derive(Debug)]
    pub(super) struct ResolvedWorkflowTaskTarget {
        pub(super) deployment_version: Option<WorkerDeploymentVersionRef>,
        pub(super) revision_number: i64,
        pub(super) pinned: bool,
    }

    pub(super) fn resolve_workflow_task_target_version(
        routing_config: &StoredRoutingConfig,
        state: &WorkflowState,
    ) -> ResolvedWorkflowTaskTarget {
        let Some(info) = state.versioning_info.as_ref() else {
            let (deployment_version, revision_number) =
                routing_config_target_with_revision(routing_config, &state.workflow_id);
            return ResolvedWorkflowTaskTarget {
                deployment_version,
                revision_number,
                pinned: false,
            };
        };

        if let Some(transition) = &info.version_transition {
            return ResolvedWorkflowTaskTarget {
                deployment_version: Some(transition.clone()),
                revision_number: info.revision_number,
                pinned: false,
            };
        }

        if info.versioning_override.is_none()
            && let Some(initial_target) = inherited_auto_upgrade_target(routing_config, state)
        {
            return initial_target;
        }

        match &info.versioning_override {
            Some(VersioningOverride::Pinned { version }) => ResolvedWorkflowTaskTarget {
                deployment_version: Some(version.clone()),
                revision_number: info.revision_number,
                pinned: true,
            },
            Some(VersioningOverride::AutoUpgrade) => {
                let (deployment_version, revision_number) =
                    routing_config_target_with_revision(routing_config, &state.workflow_id);
                ResolvedWorkflowTaskTarget {
                    deployment_version,
                    revision_number,
                    pinned: false,
                }
            }
            None if info.behavior == VersioningBehavior::Pinned => ResolvedWorkflowTaskTarget {
                deployment_version: info.deployment_version.clone(),
                revision_number: info.revision_number,
                pinned: true,
            },
            None => {
                let (deployment_version, revision_number) =
                    routing_config_target_with_revision(routing_config, &state.workflow_id);
                ResolvedWorkflowTaskTarget {
                    deployment_version,
                    revision_number,
                    pinned: false,
                }
            }
        }
    }

    fn routing_config_target_with_revision(
        routing_config: &StoredRoutingConfig,
        workflow_id: &WorkflowId,
    ) -> (Option<WorkerDeploymentVersionRef>, i64) {
        let ramping_is_configured =
            routing_config.ramping_version.is_some() || routing_config.ramping_to_unversioned;
        if ramping_is_configured
            && ramp::selects_ramping(&workflow_id.0, routing_config.ramping_version_percentage)
        {
            return (
                routing_config
                    .ramping_version
                    .as_ref()
                    .map(version_key_to_ref),
                routing_target_revision(
                    routing_config.ramping_version_revision_number,
                    routing_config.revision_number,
                ),
            );
        }
        (
            routing_config
                .current_version
                .as_ref()
                .map(version_key_to_ref),
            routing_target_revision(
                routing_config.current_version_revision_number,
                routing_config.revision_number,
            ),
        )
    }

    fn routing_target_revision(target_revision: i64, aggregate_revision: i64) -> i64 {
        if target_revision == 0 {
            aggregate_revision
        } else {
            target_revision
        }
    }

    fn inherited_auto_upgrade_target(
        routing_config: &StoredRoutingConfig,
        state: &WorkflowState,
    ) -> Option<ResolvedWorkflowTaskTarget> {
        let info = state.versioning_info.as_ref()?;
        if state.previous_started_event_id != 0 || info.behavior != VersioningBehavior::AutoUpgrade
        {
            return None;
        }
        if info.continue_as_new_initial_versioning_behavior
            == ContinueAsNewVersioningBehavior::UseRampingVersion
        {
            let (target, revision_number) = if routing_config.ramping_version.is_some()
                || routing_config.ramping_to_unversioned
            {
                (
                    routing_config
                        .ramping_version
                        .as_ref()
                        .map(version_key_to_ref),
                    routing_target_revision(
                        routing_config.ramping_version_revision_number,
                        routing_config.revision_number,
                    ),
                )
            } else {
                (
                    routing_config
                        .current_version
                        .as_ref()
                        .map(version_key_to_ref),
                    routing_target_revision(
                        routing_config.current_version_revision_number,
                        routing_config.revision_number,
                    ),
                )
            };
            return Some(ResolvedWorkflowTaskTarget {
                deployment_version: target,
                revision_number,
                pinned: false,
            });
        }

        let (routing_target, routing_revision) =
            routing_config_target_with_revision(routing_config, &state.workflow_id);
        let Some(routing_target) = routing_target else {
            return Some(ResolvedWorkflowTaskTarget {
                deployment_version: None,
                revision_number: routing_revision,
                pinned: false,
            });
        };
        let source = info.deployment_version.clone();
        let routing_target_wins = source.as_ref().is_none_or(|source| {
            routing_target.deployment_name != source.deployment_name
                || routing_revision >= info.revision_number
        });
        if routing_target_wins {
            Some(ResolvedWorkflowTaskTarget {
                deployment_version: Some(routing_target),
                revision_number: routing_revision,
                pinned: false,
            })
        } else {
            Some(ResolvedWorkflowTaskTarget {
                deployment_version: source,
                revision_number: info.revision_number,
                pinned: false,
            })
        }
    }

    fn version_key_to_ref(version: &WorkerDeploymentVersionKey) -> WorkerDeploymentVersionRef {
        WorkerDeploymentVersionRef {
            deployment_name: version.deployment_name.0.clone(),
            build_id: version.build_id.0.clone(),
        }
    }
}

/// The routing record as 0.9.1 has it. The two releases store the same one.
fn routing_then(config: &StoredRoutingConfig) -> then::StoredRoutingConfig {
    let key = |version: &WorkerDeploymentVersionKey| then::WorkerDeploymentVersionKey {
        deployment_name: version.deployment_name.clone(),
        build_id: version.build_id.clone(),
    };
    then::StoredRoutingConfig {
        current_version: config.current_version.as_ref().map(key),
        ramping_version: config.ramping_version.as_ref().map(key),
        ramping_version_percentage: config.ramping_version_percentage,
        ramping_to_unversioned: config.ramping_to_unversioned,
        current_version_changed_time: config.current_version_changed_time,
        ramping_version_changed_time: config.ramping_version_changed_time,
        ramping_version_percentage_changed_time: config.ramping_version_percentage_changed_time,
        revision_number: config.revision_number,
        current_version_revision_number: config.current_version_revision_number,
        ramping_version_revision_number: config.ramping_version_revision_number,
    }
}

fn version() -> impl Strategy<Value = WorkerDeploymentVersionRef> {
    ("[de]", "[ab]").prop_map(|(deployment_name, build_id)| WorkerDeploymentVersionRef {
        deployment_name,
        build_id,
    })
}

fn version_key() -> impl Strategy<Value = Option<WorkerDeploymentVersionKey>> {
    prop::option::of(version().prop_map(|version| WorkerDeploymentVersionKey {
        deployment_name: DeploymentName(version.deployment_name),
        build_id: BuildId(version.build_id),
    }))
}

prop_compose! {
    fn routing_config()(
        current_version in version_key(),
        ramping_version in version_key(),
        ramping_to_unversioned in any::<bool>(),
        ramping_version_percentage in prop_oneof![Just(0.0_f32), Just(100.0), 0.0..100.0_f32],
        // A record from before the two revisions has none for its versions.
        current_version_revision_number in 0..6_i64,
        ramping_version_revision_number in 0..6_i64,
    ) -> StoredRoutingConfig {
        StoredRoutingConfig {
            current_version,
            ramping_to_unversioned: ramping_to_unversioned && ramping_version.is_none(),
            ramping_version,
            ramping_version_percentage,
            revision_number: 6,
            current_version_revision_number,
            ramping_version_revision_number,
            ..Default::default()
        }
    }
}

fn versioning_override() -> impl Strategy<Value = VersioningOverride> {
    prop_oneof![
        Just(VersioningOverride::AutoUpgrade),
        version().prop_map(|version| VersioningOverride::Pinned { version }),
        version().prop_map(|target| VersioningOverride::OneTime { target }),
        version().prop_map(|version| VersioningOverride::PinnedUnrecognised {
            version,
            behavior: 7,
        }),
    ]
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(512))]

    // Feature: online-upgrades, Property 5
    // An override leads to the same version in both releases. A pin of an
    // unknown kind on a run without a version is the exception: it leaves 0.9.1
    // nothing to hold the task by, so the task goes where the configuration
    // says, and the run's owner refuses the start if that is a version.
    #[test]
    fn an_override_routes_to_the_same_version_in_both_releases(
        config in routing_config(),
        value in versioning_override(),
        behavior in prop::sample::select(vec![
            VersioningBehavior::Unspecified,
            VersioningBehavior::Pinned,
            VersioningBehavior::AutoUpgrade,
        ]),
        use_ramp in any::<bool>(),
        deployment_version in prop::option::of(version()),
        revision_number in 0..8_i64,
        previous_started_event_id in prop::sample::select(vec![0_i64, 3]),
        workflow_id in "[a-z]{1,8}",
    ) {
        let pin_without_a_version = deployment_version.is_none()
            && behavior != VersioningBehavior::Pinned
            && matches!(value, VersioningOverride::PinnedUnrecognised { .. });
        let mut state = open_state(
            workflow_id.clone(),
            Some(WorkflowVersioningInfo {
                behavior,
                deployment_version,
                versioning_override: Some(value),
                revision_number,
                continue_as_new_initial_versioning_behavior: if use_ramp {
                    ContinueAsNewVersioningBehavior::UseRampingVersion
                } else {
                    ContinueAsNewVersioningBehavior::Unspecified
                },
                ..Default::default()
            }),
        );
        state.previous_started_event_id = previous_started_event_id;
        let bytes = encode_workflow_state(&state).unwrap();
        let read = then::decode_workflow_state(state.run_key, &bytes).unwrap();
        let config_then = routing_then(&config);

        let ours = resolve_workflow_task_target_version(&config, &state);
        let theirs = at_0_9_1::resolve_workflow_task_target_version(&config_then, &read);
        if pin_without_a_version {
            prop_assert_eq!(ours.deployment_version, None);
            prop_assert!(ours.pinned && !theirs.pinned);
            let mut queue = normal_queue(&state);
            let to_a_version = theirs.deployment_version.is_some();
            if let Some(version) = theirs.deployment_version {
                queue.deployment = Some(DeploymentId(version.deployment_name));
                queue.build_id = Some(tokeira_types::BuildId(version.build_id));
            }
            prop_assert_eq!(owner_refuses_offer(&state, queue, &config), to_a_version);
            return Ok(());
        }
        let version = theirs.deployment_version.map(|version| WorkerDeploymentVersionRef {
            deployment_name: version.deployment_name,
            build_id: version.build_id,
        });
        prop_assert_eq!(ours.deployment_version, version);
        prop_assert_eq!(ours.pinned, theirs.pinned);
        // 0.9.1 gives a version without a revision the one of the whole record,
        // and 1.32 leaves it at zero. That is so for every run, whatever the
        // bytes of its state.
        if ours.pinned || ours.revision_number != 0 {
            prop_assert_eq!(ours.revision_number, theirs.revision_number);
        }
    }
}
