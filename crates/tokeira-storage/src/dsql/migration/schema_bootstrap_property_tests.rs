//! Model-based properties for managed embedded DSQL schema bootstrap ordering.

use std::collections::BTreeSet;

use proptest::prelude::*;

use super::{
    CONTROL_LEASE_BOOTSTRAP_SQL, MigrationRunner, SCHEMA_COMPATIBILITY_BOOTSTRAP_SQL,
    SCHEMA_VERSION_BOOTSTRAP_SQL, bootstrap_statements_for_decision,
    post_claim_bootstrap_statements,
};
use crate::{
    dsql::{
        AppliedMigration, DdlValidator, MINIMUM_SERVED_VERSION, SchemaCompatibilityRecord,
        SchemaDecision, SchemaMigrationPolicy, SchemaObservation, assess_schema_compatibility,
    },
    schema_contract::{MigrationIdentity, migration_set_digest},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ModelOperation {
    AcquireFence,
    CheckFence,
    Bootstrap {
        migration_version: u32,
    },
    Execute {
        migration_version: u32,
    },
    /// Every version up to this one that isn't recorded yet, in one transaction.
    Record {
        migration_version: u32,
    },
    PersistCompatibility {
        schema_version: u32,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct ApplicationModelState {
    applied_prefix: u32,
    finished_upgrade: bool,
    physically_completed: BTreeSet<u32>,
    compatibility_table_available: bool,
    compatibility_version: Option<u32>,
    compatibility_digest: Option<String>,
    fence_owned: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ModelFailure {
    Fenced,
    InvalidOrdering,
    MissingCompatibilityTable,
}

fn bootstrap_version(statement: &str) -> u32 {
    if statement == SCHEMA_VERSION_BOOTSTRAP_SQL {
        1
    } else if statement == SCHEMA_COMPATIBILITY_BOOTSTRAP_SQL {
        66
    } else if statement == CONTROL_LEASE_BOOTSTRAP_SQL {
        67
    } else {
        panic!("post-claim bootstrap must use a recognized embedded migration")
    }
}

fn automatic_application_plan(applied_prefix: u32, target: u32) -> Vec<ModelOperation> {
    let mut operations = vec![ModelOperation::AcquireFence];
    for statement in post_claim_bootstrap_statements() {
        operations.push(ModelOperation::CheckFence);
        operations.push(ModelOperation::Bootstrap {
            migration_version: bootstrap_version(statement),
        });
    }
    operations.push(ModelOperation::CheckFence);
    for migration_version in (applied_prefix + 1)..=target {
        operations.push(ModelOperation::CheckFence);
        operations.push(ModelOperation::Execute { migration_version });
        if migration_version > MINIMUM_SERVED_VERSION && migration_version < target {
            continue;
        }
        operations.push(ModelOperation::CheckFence);
        operations.push(ModelOperation::Record { migration_version });
        operations.push(ModelOperation::CheckFence);
        operations.push(ModelOperation::PersistCompatibility {
            schema_version: migration_version,
        });
    }
    operations
}

fn legacy_backfill_plan(schema_version: u32) -> Vec<ModelOperation> {
    vec![
        ModelOperation::AcquireFence,
        ModelOperation::CheckFence,
        ModelOperation::Bootstrap {
            migration_version: 66,
        },
        ModelOperation::CheckFence,
        ModelOperation::PersistCompatibility { schema_version },
    ]
}

fn prefix_digest(version: u32) -> String {
    MigrationRunner::embedded_prefix_digests()
        .iter()
        .find(|prefix| prefix.version == version)
        .map(|prefix| prefix.digest.to_owned())
        .expect("generated version is a recognized migration prefix")
}

fn starting_state(applied_prefix: u32, metadata_seed: u32) -> ApplicationModelState {
    let compatibility_version = if applied_prefix == 0 {
        None
    } else {
        let selected = metadata_seed % (applied_prefix + 1);
        (selected > 0).then_some(selected)
    };
    let compatibility_table_available = applied_prefix >= 66 || compatibility_version.is_some();
    let mut physically_completed = (1..=applied_prefix).collect::<BTreeSet<_>>();
    if compatibility_table_available {
        physically_completed.insert(66);
    }
    ApplicationModelState {
        applied_prefix,
        finished_upgrade: applied_prefix
            == MigrationRunner::embedded_schema_contract().target_version,
        physically_completed,
        compatibility_table_available,
        compatibility_version,
        compatibility_digest: compatibility_version.map(prefix_digest),
        fence_owned: false,
    }
}

fn apply_operation(
    state: &mut ApplicationModelState,
    operation: ModelOperation,
) -> Result<(), ModelFailure> {
    match operation {
        ModelOperation::AcquireFence => state.fence_owned = true,
        ModelOperation::CheckFence => {
            if !state.fence_owned {
                return Err(ModelFailure::Fenced);
            }
        }
        ModelOperation::Bootstrap { migration_version } => {
            if !state.fence_owned {
                return Err(ModelFailure::Fenced);
            }
            state.physically_completed.insert(migration_version);
            if migration_version == 66 {
                state.compatibility_table_available = true;
            }
        }
        ModelOperation::Execute { migration_version } => {
            if !state.fence_owned {
                return Err(ModelFailure::Fenced);
            }
            state.physically_completed.insert(migration_version);
            if migration_version == 66 {
                state.compatibility_table_available = true;
            }
        }
        ModelOperation::Record { migration_version } => {
            if !state.fence_owned {
                return Err(ModelFailure::Fenced);
            }
            let mut recorded = state.applied_prefix + 1..=migration_version;
            if recorded.is_empty()
                || !recorded.all(|version| state.physically_completed.contains(&version))
            {
                return Err(ModelFailure::InvalidOrdering);
            }
            state.applied_prefix = migration_version;
            state.finished_upgrade =
                migration_version == MigrationRunner::embedded_schema_contract().target_version;
        }
        ModelOperation::PersistCompatibility { schema_version } => {
            if !state.fence_owned {
                return Err(ModelFailure::Fenced);
            }
            if !state.compatibility_table_available {
                return Err(ModelFailure::MissingCompatibilityTable);
            }
            if schema_version > state.applied_prefix {
                return Err(ModelFailure::InvalidOrdering);
            }
            state.compatibility_version = Some(schema_version);
            state.compatibility_digest = Some(prefix_digest(schema_version));
        }
    }
    Ok(())
}

fn apply_operations(
    state: &mut ApplicationModelState,
    operations: &[ModelOperation],
) -> Result<(), ModelFailure> {
    for operation in operations {
        apply_operation(state, *operation)?;
    }
    Ok(())
}

fn recovery_plan(state: &ApplicationModelState, target: u32) -> Vec<ModelOperation> {
    if state.applied_prefix < target {
        automatic_application_plan(state.applied_prefix, target)
    } else if state.compatibility_version != Some(target) {
        legacy_backfill_plan(target)
    } else {
        Vec::new()
    }
}

fn recognized_migrations() -> Vec<MigrationIdentity> {
    MigrationRunner::embedded()
        .dry_run()
        .expect("embedded migrations are valid")
        .into_iter()
        .map(|migration| MigrationIdentity {
            version: migration.version,
            name: migration.name,
            checksum: migration.checksum,
        })
        .collect()
}

fn observation(
    recognized: &[MigrationIdentity],
    current: u32,
    metadata_version: Option<u32>,
) -> SchemaObservation {
    SchemaObservation {
        applied_migrations: recognized
            .iter()
            .take(usize::try_from(current).expect("test version fits usize"))
            .map(|migration| AppliedMigration {
                version: migration.version,
                name: migration.name.clone(),
                checksum: migration.checksum.clone(),
            })
            .collect(),
        compatibility: metadata_version.map(|schema_version| SchemaCompatibilityRecord {
            schema_version,
            tokeira_release: "previous".to_owned(),
            migration_set_digest: migration_set_digest(recognized, schema_version)
                .expect("metadata version is a recognized prefix"),
        }),
        ..Default::default()
    }
}

fn selected_metadata_version(current: u32, seed: u32) -> Option<u32> {
    if current == 0 {
        None
    } else {
        let selected = seed % (current + 1);
        (selected > 0).then_some(selected)
    }
}

#[test]
fn startup_schema_contract_migrates_and_accepts_required_tables() {
    let recognized = recognized_migrations();
    let contract = MigrationRunner::compatibility_contract();
    // Default-gate startup reads CHASM pointers and the placement progress marker,
    // and fenced writes need the lease's epoch index (`bundle-lease-fence`). The
    // target also drops `activity_state` (`activity-state-drop`), adds the
    // parts of a run's values over the part size (`large-value-parts`), adds
    // the versioned visibility attribute cells and values and their copy's
    // progress (`bounded-visibility-apply`), and adds the parts of CHASM nodes'
    // data, worker invocation requests, visibility images and memos (`large-value-parts`). A
    // self-consistent digest of an older prefix cannot make that schema usable.
    for (version, name) in [
        (69, "chasm_current_execution"),
        (70, "idx_chasm_current_execution_status"),
        (71, "chasm_backfill_marker"),
        (81, "workflow_placement_upgrade"),
        (82, "idx_shard_lease_epoch"),
        (83, "drop_activity_state"),
        (84, "run_value_part"),
        (85, "workflow_hot_state_parts"),
        (86, "history_batch_events_parts"),
        (87, "history_batch_principals_parts"),
        (88, "execution_visibility_attr_cell"),
        (89, "idx_execution_visibility_attr_cell_lookup"),
        (90, "execution_visibility_attr_value"),
        (91, "execution_visibility_attr_copy"),
        (92, "chasm_node_part"),
        (93, "chasm_node_data_parts"),
        (94, "worker_compute_action_part"),
        (95, "worker_compute_action_request_parts"),
        (96, "workflow_dispatch_sticky_home_index"),
        (97, "projection_image_part"),
        (98, "projection_log_context_parts"),
        (99, "visibility_memo_part"),
        (100, "execution_visibility_memo_parts"),
        (101, "run_operation"),
        (103, "run_intent"),
        (107, "run_preparation"),
        (110, "outbound_recovery_upgrade"),
        (120, "outbound_retained_run"),
        (127, "outbound_upgrade_state_part"),
        (128, "activity_dispatch_queue_key"),
        (129, "activity_dispatch_queue_due"),
        (130, "activity_dispatch_home_key"),
        (133, "workflow_hot_derived_kinds"),
        (134, "workflow_hot_derived_kinds_seq"),
        (135, "namespace"),
        (136, "namespace_name"),
        (137, "batch_operation"),
        (138, "batch_operation_part"),
        (139, "idx_batch_operation_running"),
        (140, "schedule"),
        (141, "idx_schedule_wake"),
        (142, "schedule_value"),
        (143, "idx_schedule_asked"),
        (144, "store_upgrade"),
        (145, "shard_lease_held_until"),
        (146, "shard_lease_data_version"),
        (147, "tokeira_control_lease_held_until"),
        (148, "tokeira_control_lease_data_version"),
        (149, "node_sighting"),
        (150, "take_failure"),
        (151, "visibility_unresolved"),
        (152, "tokeira_control_lease_holder_release"),
        (153, "tokeira_control_lease_handover_requested_by"),
        (154, "tokeira_control_lease_handover_requested_at"),
        (155, "nexus_endpoint"),
        (156, "fast_path_log"),
        (157, "fast_path_segment"),
        (158, "fast_path_active_run"),
        (159, "idx_fast_path_active_run_due"),
        (160, "idx_fast_path_active_run_namespace"),
        (161, "fast_path_finished_run"),
        (162, "idx_fast_path_finished_run_delete"),
        (163, "idx_fast_path_finished_run_namespace"),
        (164, "fast_path_run_part"),
        (165, "fast_path_last_run"),
    ] {
        assert!(
            recognized
                .iter()
                .any(|migration| { migration.version == version && migration.name == name })
        );
    }
    for current in [
        0, 68, 69, 70, 71, 72, 73, 74, 75, 76, 77, 78, 79, 80, 81, 82, 83, 84, 85, 86, 87, 88, 89,
        90, 91, 92, 93, 94, 95, 96, 97, 98, 99, 100, 101, 110, 119, 120, 126, 127, 128, 129, 130,
        131, 132, 133, 134, 135, 136, 137, 138, 139, 140, 141, 142, 143, 144, 145, 146, 147, 148,
        149, 150, 151, 152, 153, 154, 155, 156, 157, 158, 159, 160, 161, 162, 163, 164, 165,
    ] {
        let observed = observation(&recognized, current, (current > 0).then_some(current));
        for policy in [
            SchemaMigrationPolicy::Automatic,
            SchemaMigrationPolicy::ValidateOnly,
        ] {
            let expected = match (current, policy) {
                (165, _) => SchemaDecision::Compatible {
                    current: 165,
                    legacy_backfill: false,
                },
                (0, SchemaMigrationPolicy::Automatic) => SchemaDecision::Initialize { target: 165 },
                (_, SchemaMigrationPolicy::Automatic) => SchemaDecision::Migrate {
                    from: current,
                    to: 165,
                },
                (_, SchemaMigrationPolicy::ValidateOnly) => SchemaDecision::MigrationRequired {
                    current,
                    target: 165,
                },
            };
            assert_eq!(
                assess_schema_compatibility(&contract, &recognized, &observed, policy),
                expected,
                "Unconditional startup requires V165: current={current}, policy={policy:?}",
            );
        }
    }
}

// Feature: managed-embedded-dsql-schema-bootstrap, Property 1: bug condition is eliminated
proptest! {
    #![proptest_config(ProptestConfig::with_cases(100))]

    #[test]
    fn property_bug_condition_is_eliminated(
        applied_prefix in 0_u32..MigrationRunner::embedded_schema_contract().target_version,
    ) {
        let target = MigrationRunner::embedded_schema_contract().target_version;
        let operations = automatic_application_plan(applied_prefix, target);
        let first_persistence = operations
            .iter()
            .position(|operation| {
                matches!(operation, ModelOperation::PersistCompatibility { .. })
            })
            .expect("every prefix below target has a compatibility persistence");
        let compatibility_bootstrap = operations
            .iter()
            .position(|operation| {
                matches!(
                    operation,
                    ModelOperation::Bootstrap {
                        migration_version: 66
                    }
                )
            });

        prop_assert!(
            compatibility_bootstrap.is_some_and(|position| position < first_persistence),
            "automatic prefix V{} persisted compatibility before the exact V066 bootstrap: {:?}",
            applied_prefix,
            operations,
        );
        let compatibility_bootstrap = compatibility_bootstrap.expect("asserted present");
        prop_assert_eq!(
            operations.get(compatibility_bootstrap - 1),
            Some(&ModelOperation::CheckFence)
        );
        prop_assert_eq!(
            operations.get(compatibility_bootstrap + 1),
            Some(&ModelOperation::CheckFence)
        );
    }
}

// Feature: managed-embedded-dsql-schema-bootstrap, Property 2: every valid prefix converges
proptest! {
    #![proptest_config(ProptestConfig::with_cases(100))]

    #[test]
    fn property_every_valid_prefix_converges(
        applied_prefix in 0_u32..MigrationRunner::embedded_schema_contract().target_version,
        metadata_seed in any::<u32>(),
    ) {
        let contract = MigrationRunner::embedded_schema_contract();
        let mut state = starting_state(applied_prefix, metadata_seed);
        let operations = automatic_application_plan(applied_prefix, contract.target_version);

        prop_assert_eq!(apply_operations(&mut state, &operations), Ok(()));
        prop_assert_eq!(state.applied_prefix, contract.target_version);
        prop_assert!(state.finished_upgrade);
        prop_assert_eq!(
            state.physically_completed,
            (1..=contract.target_version).collect::<BTreeSet<_>>()
        );
        prop_assert_eq!(state.compatibility_version, Some(contract.target_version));
        prop_assert_eq!(
            state.compatibility_digest.as_deref(),
            Some(contract.migration_set_digest.as_str())
        );
    }
}

// Feature: managed-embedded-dsql-schema-bootstrap, Property 3: every crash boundary recovers
proptest! {
    #![proptest_config(ProptestConfig::with_cases(100))]

    #[test]
    fn property_every_crash_boundary_recovers(
        applied_prefix in 0_u32..MigrationRunner::embedded_schema_contract().target_version,
        metadata_seed in any::<u32>(),
        crash_seed in any::<usize>(),
    ) {
        let contract = MigrationRunner::embedded_schema_contract();
        let mut state = starting_state(applied_prefix, metadata_seed);
        let operations = automatic_application_plan(applied_prefix, contract.target_version);
        let crash_boundary = crash_seed % (operations.len() + 1);

        prop_assert_eq!(
            apply_operations(&mut state, &operations[..crash_boundary]),
            Ok(())
        );
        prop_assert_eq!(state.finished_upgrade, state.applied_prefix == contract.target_version);
        prop_assert!(
            state.applied_prefix == applied_prefix
                || state.applied_prefix <= MINIMUM_SERVED_VERSION
                || state.finished_upgrade
        );
        let recovery = recovery_plan(&state, contract.target_version);
        prop_assert_eq!(apply_operations(&mut state, &recovery), Ok(()));
        prop_assert_eq!(state.applied_prefix, contract.target_version);
        prop_assert!(state.finished_upgrade);
        prop_assert_eq!(state.compatibility_version, Some(contract.target_version));
        prop_assert_eq!(
            state.compatibility_digest.as_deref(),
            Some(contract.migration_set_digest.as_str())
        );
        let all_versions_physical = (1..=contract.target_version)
            .all(|version| state.physically_completed.contains(&version));
        prop_assert!(all_versions_physical);
    }
}

// Feature: managed-embedded-dsql-schema-bootstrap, Property 4: fence loss stops mutation
proptest! {
    #![proptest_config(ProptestConfig::with_cases(100))]

    #[test]
    fn property_fence_loss_stops_mutation(
        applied_prefix in 0_u32..MigrationRunner::embedded_schema_contract().target_version,
        metadata_seed in any::<u32>(),
        boundary_seed in any::<usize>(),
    ) {
        let target = MigrationRunner::embedded_schema_contract().target_version;
        let operations = automatic_application_plan(applied_prefix, target);
        let check_positions = operations
            .iter()
            .enumerate()
            .filter_map(|(position, operation)| {
                (*operation == ModelOperation::CheckFence).then_some(position)
            })
            .collect::<Vec<_>>();
        let selected = check_positions[boundary_seed % check_positions.len()];
        let mut state = starting_state(applied_prefix, metadata_seed);

        prop_assert_eq!(apply_operations(&mut state, &operations[..selected]), Ok(()));
        state.fence_owned = false;
        let fenced_state = state.clone();
        prop_assert_eq!(
            apply_operations(&mut state, &operations[selected..]),
            Err(ModelFailure::Fenced)
        );
        prop_assert_eq!(state, fenced_state);
    }
}

// Feature: managed-embedded-dsql-schema-bootstrap, Property 5: decisions outside the bug condition are preserved
proptest! {
    #![proptest_config(ProptestConfig::with_cases(100))]

    #[test]
    fn property_decisions_outside_bug_condition_are_preserved(
        current_seed in any::<u32>(),
        metadata_seed in any::<u32>(),
        automatic in any::<bool>(),
    ) {
        let contract = MigrationRunner::compatibility_contract();
        let current = current_seed % (contract.target_version + 1);
        let metadata_version = selected_metadata_version(current, metadata_seed);
        let recognized = recognized_migrations();
        let observed = observation(&recognized, current, metadata_version);
        let policy = if automatic {
            SchemaMigrationPolicy::Automatic
        } else {
            SchemaMigrationPolicy::ValidateOnly
        };
        let decision = assess_schema_compatibility(&contract, &recognized, &observed, policy);

        match decision {
            SchemaDecision::Initialize { .. } | SchemaDecision::Migrate { .. } => {
                prop_assert!(automatic);
                prop_assert_eq!(
                    bootstrap_statements_for_decision(&decision)
                        .expect("automatic decisions bootstrap coordination"),
                    &[SCHEMA_VERSION_BOOTSTRAP_SQL, CONTROL_LEASE_BOOTSTRAP_SQL]
                );
            }
            SchemaDecision::MigrationRequired { .. } => {
                prop_assert!(!automatic);
                prop_assert!(bootstrap_statements_for_decision(&decision).is_err());
            }
            SchemaDecision::Compatible {
                current,
                legacy_backfill,
            } => {
                prop_assert!(
                    bootstrap_statements_for_decision(&decision)
                        .expect("compatible decisions have no pre-claim bootstrap")
                        .is_empty()
                );
                let expected_backfill = automatic && metadata_version != Some(current);
                prop_assert_eq!(legacy_backfill, expected_backfill);
                if legacy_backfill {
                    let bootstraps_compatibility =
                        legacy_backfill_plan(current).iter().any(|operation| {
                            matches!(
                            operation,
                            ModelOperation::Bootstrap {
                                migration_version: 66
                            }
                        )
                        });
                    prop_assert!(bootstraps_compatibility);
                }
            }
            SchemaDecision::Prepare { .. } | SchemaDecision::Prepared { .. } => {
                prop_assert!(false, "an empty store cannot be prepared");
            }
            SchemaDecision::Reject(incompatibility) => {
                prop_assert!(false, "valid generated observation rejected: {incompatibility:?}");
            }
        }
    }
}

// Feature: managed-embedded-dsql-schema-bootstrap, Property 6: bootstrap sources and schema contract are preserved
proptest! {
    #![proptest_config(ProptestConfig::with_cases(100))]

    #[test]
    fn property_bootstrap_sources_and_v68_prefix_are_preserved(
        pre_claim in any::<bool>(),
        statement_seed in any::<usize>(),
    ) {
        let contract = MigrationRunner::embedded_schema_contract();
        let initialize = SchemaDecision::Initialize { target: contract.target_version };
        let statements = if pre_claim {
            bootstrap_statements_for_decision(&initialize)
                .expect("initialize has a coordination bootstrap")
        } else {
            post_claim_bootstrap_statements()
        };
        let expected: &[&str] = if pre_claim {
            &[SCHEMA_VERSION_BOOTSTRAP_SQL, CONTROL_LEASE_BOOTSTRAP_SQL]
        } else {
            &[
                SCHEMA_VERSION_BOOTSTRAP_SQL,
                CONTROL_LEASE_BOOTSTRAP_SQL,
                SCHEMA_COMPATIBILITY_BOOTSTRAP_SQL,
            ]
        };
        let selected = statement_seed % statements.len();

        prop_assert_eq!(statements, expected);
        prop_assert_eq!(statements[selected], expected[selected]);
        prop_assert_eq!(statements[selected].matches(';').count(), 1);
        prop_assert!(DdlValidator::validate(statements[selected], "bootstrap").is_empty());

        // Extending the release target must preserve the already-published prefix
        // and bootstrap SQL; pinning the target itself hid required CHASM migrations.
        prop_assert!(contract.immutable_through_version >= 68);
        prop_assert_eq!(
            prefix_digest(68),
            "sha256:270ceac8abf12e8926d1039b9a8e71ae1ff8656f29873e2397f9a7a7513d8953"
        );
        prop_assert_eq!(
            prefix_digest(contract.maximum_readable_version),
            contract.migration_set_digest.as_str()
        );
    }
}
