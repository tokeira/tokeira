//! Offline storage review and apply without a runtime, node claim or listener.
//! Fleet commands close their DSQL connections even on refusal. The embedded
//! opener refuses to open the store while a writer lease is live. On success
//! the host receives an open store and must shut it down. The lease check is
//! a read, never a lock, so writers must stay stopped throughout maintenance.

use anyhow::{Context, Result, ensure};
use async_trait::async_trait;
use std::{
    path::Path,
    sync::{Arc, OnceLock},
    time::{Duration, Instant},
};
use tokeira_chasm::{Component, ExecutionKey, VisibilitySnapshot, archetype_id_for_fqn};
use tokeira_chasm_activity::{ActivityExecution, rebuild_visibility_snapshot};
use tokeira_config::{
    ConfigStorageKind, EmbeddedEngineConfig, EmbeddedStorageConfig, OutboundRecoveryCommand,
    StorageCommand, TokeiraConfig,
};
use tokeira_managed_dsql::{
    CanonicalClusterIdentity, ClusterDescriptorState, ClusterDescriptorStore,
    LocalClusterDescriptorStore,
};
use tokeira_projection::{
    ActivityTextSource, ApplyOutcome, DsqlVisibilityStore, ProjectionSink, VisibilityUpgradePlan,
};
use tokeira_runtime::chasm::{ProjectionVisibilitySink, VisibilitySink};
use tokeira_storage::{
    ChasmNodeRepository, ProjectionRecord,
    dsql::{
        DsqlChasmNodeRepository, DsqlStore, EmbeddedDsqlPoolConfig, MigrationRunner,
        SchemaDecision, WarmupDeadline,
    },
    outbound_upgrade::{
        OutboundPreparationError, OutboundRepair, apply_outbound_recovery, plan_outbound_recovery,
    },
};
use tokeira_types::{NamespaceId, RunKey};

use super::{EmbeddedStartupPhase, startup_phase_failure};

// Compile the actual operator examples so a host can follow them using only
// engine exports. The database calls are never run by the documentation tests.
// The runbooks live outside the published crate, so these doctests build
// only from the workspace.
#[cfg(doctest)]
#[doc = include_str!("../../../docs/operations/visibility-upgrade.md")]
#[doc = include_str!("../../../docs/operations/outbound-recovery-cutover.md")]
struct MaintenanceExamples;

/// Open the stopped embedded engine's DSQL store for maintenance without
/// DynamoDB. Checks the schema without migrating it or claiming ownership.
///
/// Stop every writer first and run only one maintenance process. Its connection
/// ledger is local, so it cannot coordinate with another process. Use the same
/// config as startup, including the ready descriptor for a managed cluster.
///
/// Schema refusals downcast to [`crate::EmbeddedEngineStartError`] as at startup.
/// Connection, schema read and lease read failures downcast to
/// [`crate::EmbeddedEngineStartError::Phase`] without a database error chain.
/// A live writer lease refuses even a plan with [`OutboundPreparationError::LiveLeases`].
/// Wait for leases to expire before retrying. The check takes no lock, so keep
/// writers stopped until maintenance finishes.
/// Call `store.shutdown().await` even if planning or applying fails.
pub async fn embedded_maintenance_store(config: &EmbeddedEngineConfig) -> Result<DsqlStore> {
    config.validate()?;
    let mut server = config.server.clone();
    let dsql = &mut server.infrastructure.dsql;
    match &config.storage {
        EmbeddedStorageConfig::InMemory => {
            anyhow::bail!("maintenance requires embedded DSQL storage")
        }
        EmbeddedStorageConfig::ExistingDsql(existing) => {
            CanonicalClusterIdentity::new(
                &existing.region,
                &existing.cluster_id,
                &existing.cluster_arn,
            )?;
            // The configured endpoint may be a private network locator.
            dsql.endpoint = Some(existing.endpoint.clone());
            dsql.region = Some(existing.region.clone());
        }
        EmbeddedStorageConfig::ManagedDsql(managed) => {
            // Maintenance must never create a replacement for a missing or
            // unfinished cluster, even when the operator only asks for a plan.
            let descriptor = LocalClusterDescriptorStore::new(&managed.descriptor_path)
                .load()
                .await?
                .context("maintenance requires the existing cluster descriptor")?
                .into_v1();
            ensure!(
                descriptor.region == managed.region,
                "maintenance cluster region mismatch"
            );
            let ClusterDescriptorState::Ready { endpoint, .. } = descriptor.state else {
                anyhow::bail!("maintenance requires a ready cluster descriptor");
            };
            dsql.endpoint = Some(endpoint);
            dsql.region = Some(descriptor.region);
        }
    }
    let pool = EmbeddedDsqlPoolConfig {
        shard_count: server.infrastructure.placement.shard_count,
        projection_partition_count: server.infrastructure.placement.partition_count,
        ..EmbeddedDsqlPoolConfig::default()
    };
    // The embedded startup budget already bounds connection warmup, including
    // waking an idle cluster. A reviewed copy can run longer than that budget.
    let deadline = Instant::now() + Duration::from_millis(config.startup_timeout_ms);
    checked_maintenance_store(DsqlStore::connect_embedded(
        super::dsql_auth_config(&server)?,
        pool,
        WarmupDeadline::new(deadline),
    ))
    .await
}

async fn checked_maintenance_store(
    connection: impl Future<Output = Result<DsqlStore>>,
) -> Result<DsqlStore> {
    let store = connection
        .await
        .map_err(|error| startup_phase_failure(EmbeddedStartupPhase::ConnectionWarmup, error))?;
    let contract = MigrationRunner::compatibility_contract();
    if let Err(refusal) = admit_embedded_maintenance(
        super::assess_read_only_schema(&store, &contract),
        store.run_repository().live_writer_leases(),
    )
    .await
    {
        // Hosts need the typed refusal to decide whether to migrate or wait.
        if let Err(error) = store.shutdown().await {
            tracing::warn!(cause = %super::redact_message(&error.to_string()),
                "failed to shut down the embedded store after maintenance refusal");
        }
        return Err(refusal);
    }
    Ok(store)
}

async fn admit_embedded_maintenance(
    schema: impl Future<Output = Result<SchemaDecision>>,
    live_leases: impl Future<Output = Result<u64>>,
) -> Result<()> {
    // Older schemas can lack the lease tables. Reading them before admission
    // would hide the actionable migration refusal behind a database error.
    // Redact only the database reads. The decisions below must remain
    // downcastable, including LiveLeases as a standalone preparation error.
    let decision = schema
        .await
        .map_err(|error| startup_phase_failure(EmbeddedStartupPhase::Schema, error))?;
    super::embedded_schema_outcome(&decision)?;
    let count = live_leases
        .await
        .map_err(|error| startup_phase_failure(EmbeddedStartupPhase::Ownership, error))?;
    ensure!(count == 0, OutboundPreparationError::LiveLeases);
    Ok(())
}

async fn read_repairs(path: Option<&Path>) -> Result<Vec<OutboundRepair>> {
    let Some(path) = path else {
        return Ok(Vec::new());
    };
    ensure!(
        tokio::fs::metadata(path).await?.len() <= 1024 * 1024,
        "repair evidence exceeds 1 MiB"
    );
    let bytes = tokio::fs::read(path)
        .await
        .context("cannot read repair evidence")?;
    ensure!(bytes.len() <= 1024 * 1024, "repair evidence exceeds 1 MiB");
    serde_json::from_slice(&bytes).context("invalid outbound repair JSON")
}

/// CLI JSON is a reviewed, payload-free storage report, not a workflow dump.
#[allow(clippy::print_stdout)] // Operator command output is the review artifact.
pub(super) async fn run(command: StorageCommand) -> Result<()> {
    let StorageCommand::OutboundRecovery { config, command } = command;
    let (config, _) = TokeiraConfig::resolve(config.as_deref())?;
    ensure!(
        matches!(config.infrastructure.storage, ConfigStorageKind::Dsql),
        "outbound storage maintenance requires an explicit DSQL configuration"
    );
    let repairs = match &command {
        OutboundRecoveryCommand::Plan { repairs }
        | OutboundRecoveryCommand::Apply { repairs, .. } => {
            read_repairs(repairs.as_deref()).await?
        }
    };
    let auth = super::dsql_auth_config(&config)?;
    let (pool, client) = super::dsql_pool_config(&config, &auth).await?;
    let store = DsqlStore::connect(auth, pool, client).await?;
    let result = async {
        super::check_distributed_schema(&store).await?;
        let repo = store.run_repository();
        match command {
            OutboundRecoveryCommand::Plan { .. } => {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&plan_outbound_recovery(repo, &repairs).await?)?
                );
            }
            OutboundRecoveryCommand::Apply {
                plan_digest,
                confirm_stopped_writers,
                ..
            } => {
                println!(
                    "{}",
                    serde_json::to_string_pretty(
                        &apply_outbound_recovery(
                            repo,
                            &plan_digest,
                            confirm_stopped_writers,
                            &repairs
                        )
                        .await?
                    )?
                );
            }
        }
        Ok::<_, anyhow::Error>(())
    }
    .await;
    let shutdown = store.shutdown().await;
    result?;
    shutdown.context("storage maintenance finished but connection shutdown failed")
}

/// Review or apply visibility maintenance using the fleet's DynamoDB ledger.
/// Embedded hosts use [`embedded_maintenance_store`] and [`visibility_maintenance`].
#[allow(clippy::print_stdout)] // The JSON is the command's review artifact.
pub async fn run_visibility_upgrade(locator: &str, approval: Option<(String, bool)>) -> Result<()> {
    let (config, _) = TokeiraConfig::resolve(Some(locator))?;
    ensure!(
        matches!(config.infrastructure.storage, ConfigStorageKind::Dsql),
        "visibility maintenance requires an explicit DSQL configuration"
    );
    let auth = super::dsql_auth_config(&config)?;
    let (pool, client) = super::dsql_pool_config(&config, &auth).await?;
    let store = DsqlStore::connect(auth, pool, client).await?;
    let result = async {
        super::check_distributed_schema(&store).await?;
        let report =
            visibility_maintenance(&store, approval.as_ref().map(|(d, c)| (d.as_str(), *c)))
                .await?;
        println!("{}", serde_json::to_string_pretty(&report)?);
        Ok::<_, anyhow::Error>(())
    }
    .await;
    let shutdown = store.shutdown().await;
    result?;
    shutdown.context("visibility maintenance finished but connection shutdown failed")
}

/// Run against an already checked, stopped store. Tests use this same path
/// with the integration director, without opening a second pool.
pub async fn visibility_maintenance(
    store: &DsqlStore,
    approval: Option<(&str, bool)>,
) -> Result<VisibilityUpgradePlan> {
    // No client waits for this work, so it takes the writer's connections.
    let visibility = DsqlVisibilityStore::new(store.connection_director_arc()).writer();
    let activities = Activities(store.chasm_node_repository());
    let repo = store.run_repository();
    match approval {
        None => visibility.plan_visibility_upgrade(repo, &activities).await,
        Some((digest, confirmed)) => {
            visibility
                .apply_visibility_upgrade(repo, &activities, digest, confirmed)
                .await
        }
    }
}

struct Activities(DsqlChasmNodeRepository);

// The repair scanner's record builder is private to the runtime. Ask its
// public adapter to project into a single read-only preview so plan and apply
// review the very same image, without publishing anything during plan.
#[derive(Default)]
struct Preview(OnceLock<ProjectionRecord>);

#[async_trait]
impl ProjectionSink for Preview {
    async fn apply(&self, record: &ProjectionRecord, _: u32) -> Result<ApplyOutcome> {
        ensure!(
            self.0.set(record.clone()).is_ok(),
            "multiple activity images"
        );
        Ok(ApplyOutcome::Advanced)
    }
}

#[async_trait]
impl ActivityTextSource for Activities {
    fn activity_archetype(&self) -> u32 {
        archetype_id_for_fqn(ActivityExecution::FQN)
    }

    async fn read_activity(
        &self,
        namespace: NamespaceId,
        business: &str,
        run: RunKey,
    ) -> Result<Option<ProjectionRecord>> {
        let archetype = self.activity_archetype();
        let key = ExecutionKey::new(namespace.0.to_string(), business, run.0.to_string());
        let Some((_, root)) = self
            .0
            .load_execution(&key)
            .await?
            .into_iter()
            .find(|(path, _)| path.is_empty())
        else {
            return Ok(None);
        };
        ensure!(
            root.metadata.component_type_id == archetype,
            "activity root identity mismatch"
        );
        let data = root.data.context("activity root has no data")?;
        let snapshot = activity_snapshot(&data, business)?;
        let version = root.metadata.versioned_transition;
        ensure!(
            version.transition_count >= 0,
            "negative activity transition count"
        );
        let preview = Arc::new(Preview::default());
        // Direct publications have no worker. One partition keeps the metric
        // label deterministic without depending on a running deployment.
        ProjectionVisibilitySink::new(preview.clone(), 1)
            .record(&key, archetype, version, snapshot)
            .await?;
        let record = Arc::into_inner(preview)
            .and_then(|p| p.0.into_inner())
            .context("activity adapter produced no image")?;
        Ok(Some(record))
    }
}

// The component's rebuild adapter deliberately turns a malformed search
// envelope into an empty map. A cutover cannot use that as evidence of
// absence. Inspect the two length-delimited fields of the already validated
// ActivityState (tokeira-chasm-activity/src/state.rs, tags 5 and 22).
fn activity_snapshot(data: &[u8], business: &str) -> Result<VisibilitySnapshot> {
    let snapshot = rebuild_visibility_snapshot(data).context("undecodable activity root")?;
    let mut bytes = data;
    let mut id = None;
    let mut attributes = None;
    while !bytes.is_empty() {
        let key = varint(&mut bytes)?;
        let len = match key & 7 {
            0 => {
                varint(&mut bytes)?;
                continue;
            }
            1 => 8,
            2 => usize::try_from(varint(&mut bytes)?)?,
            5 => 4,
            _ => anyhow::bail!("unsupported activity field encoding"),
        };
        let (field, rest) = bytes
            .split_at_checked(len)
            .context("short activity field")?;
        bytes = rest;
        match key >> 3 {
            5 => ensure!(id.replace(field).is_none(), "duplicate activity identity"),
            22 => ensure!(
                attributes.replace(field).is_none(),
                "duplicate activity search attributes"
            ),
            _ => {}
        }
    }
    ensure!(
        id == Some(business.as_bytes()),
        "activity identity mismatch"
    );
    ensure!(
        attributes.is_none_or(<[u8]>::is_empty) || !snapshot.search_attributes.0.is_empty(),
        "nonempty activity attributes decoded as empty"
    );
    Ok(snapshot)
}

fn varint(bytes: &mut &[u8]) -> Result<u64> {
    let mut value = 0u64;
    for shift in (0..64).step_by(7) {
        let (&byte, rest) = bytes.split_first().context("short activity varint")?;
        *bytes = rest;
        ensure!(shift < 63 || byte <= 1, "activity varint overflow");
        value |= u64::from(byte & 127) << shift;
        if byte < 128 {
            return Ok(value);
        }
    }
    anyhow::bail!("activity varint overflow")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::EmbeddedEngineStartError;
    use prost::Message;
    use tokeira_chasm_activity::ActivityState;
    use tokeira_proto::conversions::common::search_attributes_from_domain;
    use tokeira_types::{SearchAttrValue, SearchAttributes};

    async fn compatible_schema() -> Result<SchemaDecision> {
        Ok(SchemaDecision::Compatible {
            current: 9,
            legacy_backfill: false,
        })
    }

    #[tokio::test]
    async fn maintenance_redacts_connection_and_probe_failures() {
        let failure = || anyhow::anyhow!("private.dsql.example").context("database call failed");
        let check = |error: anyhow::Error, expected| {
            assert!(matches!(
                error.downcast_ref::<EmbeddedEngineStartError>(),
                Some(EmbeddedEngineStartError::Phase { phase }) if *phase == expected
            ));
            assert_eq!(error.chain().count(), 1);
            for detail in ["database call failed", "private.dsql.example"] {
                assert!(!format!("{error:#}").contains(detail));
                assert!(!format!("{error:?}").contains(detail));
            }
        };
        let connection = checked_maintenance_store(async { Err(failure()) }).await;
        check(
            connection.unwrap_err(),
            EmbeddedStartupPhase::ConnectionWarmup,
        );
        let schema = admit_embedded_maintenance(async { Err(failure()) }, async {
            panic!("queried leases after the schema read failed")
        })
        .await;
        check(schema.unwrap_err(), EmbeddedStartupPhase::Schema);
        let leases =
            admit_embedded_maintenance(compatible_schema(), async { Err(failure()) }).await;
        check(leases.unwrap_err(), EmbeddedStartupPhase::Ownership);
    }

    #[tokio::test]
    async fn maintenance_checks_schema_before_leases_and_refuses_live_writers() {
        let behind = SchemaDecision::MigrationRequired {
            current: 3,
            target: 9,
        };
        let refusal = admit_embedded_maintenance(async { Ok(behind) }, async {
            panic!("queried leases on an unprepared schema")
        })
        .await
        .unwrap_err();
        assert!(matches!(
            refusal.downcast_ref::<EmbeddedEngineStartError>(),
            Some(EmbeddedEngineStartError::SchemaMigrationRequired {
                current_version: 3,
                target_version: 9
            })
        ));

        let refusal = admit_embedded_maintenance(compatible_schema(), async { Ok(1) })
            .await
            .unwrap_err();
        assert!(matches!(
            refusal.downcast_ref::<OutboundPreparationError>(),
            Some(OutboundPreparationError::LiveLeases)
        ));
        assert!(refusal.to_string().contains("Stop every engine"));
        admit_embedded_maintenance(compatible_schema(), async { Ok(0) })
            .await
            .unwrap();
    }

    #[test]
    fn activity_recovery_checks_identity_and_never_defaults_corruption_to_absence() {
        let attrs =
            SearchAttributes([("Notes".into(), SearchAttrValue::Text("東京".into()))].into());
        let mut state = ActivityState {
            activity_id: "a".into(),
            attempt: 1,
            search_attributes: search_attributes_from_domain(&attrs).encode_to_vec(),
            ..Default::default()
        };
        assert_eq!(
            activity_snapshot(&state.encode_to_vec(), "a")
                .unwrap()
                .search_attributes,
            attrs
        );
        assert!(activity_snapshot(&state.encode_to_vec(), "other").is_err());
        state.search_attributes = vec![255];
        assert!(activity_snapshot(&state.encode_to_vec(), "a").is_err());
        assert!(activity_snapshot(&[255], "a").is_err());
        state.search_attributes.clear();
        assert!(
            activity_snapshot(&state.encode_to_vec(), "a")
                .unwrap()
                .search_attributes
                .0
                .is_empty()
        );
    }
}
