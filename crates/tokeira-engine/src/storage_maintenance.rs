//! Inspect and repair visibility without starting a runtime or taking ownership.
//!
//! Fleet commands close their DSQL connections even on refusal. The embedded
//! opener refuses to open the store while a writer lease is live, because its own
//! count of connections can't include another process's. On success the host receives
//! an open store and must shut it down. The lease check is a read, never a lock.

use anyhow::{Context, Result, ensure};
use async_trait::async_trait;
use std::{
    future::Future,
    path::{Path, PathBuf},
    sync::{Arc, OnceLock},
    time::{Duration, Instant},
};
use tokeira_chasm::{ChasmNode, Component, ExecutionKey, VisibilitySnapshot, archetype_id_for_fqn};
use tokeira_chasm_activity::{ActivityExecution, rebuild_visibility_snapshot};
use tokeira_config::{
    ConfigStorageKind, EmbeddedEngineConfig, EmbeddedStorageConfig, TokeiraConfig,
};
use tokeira_managed_dsql::{
    CanonicalClusterIdentity, ClusterDescriptorState, ClusterDescriptorStore,
    LocalClusterDescriptorStore,
};
use tokeira_projection::{
    ActivityTextSource, ApplyOutcome, DsqlVisibilityStore, ProjectionSink, UndecodableActivity,
    UnresolvedRun, VisibilityPass, VisibilityPassReport, VisibilityRepair, VisibilityStatus,
};
use tokeira_runtime::chasm::{ProjectionVisibilitySink, VisibilitySink};
use tokeira_storage::{
    DbClass, ProjectionRecord,
    dsql::{
        DsqlChasmNodeRepository, DsqlConnectionDirector, DsqlRunRepository, DsqlStore,
        EmbeddedDsqlPoolConfig, MigrationRunner, SchemaDecision, WarmupDeadline,
    },
};
use tokeira_types::{NamespaceId, RunKey};
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;

use super::{EmbeddedStartupPhase, startup_phase_failure};

// Compile the actual operator examples so a host can follow them using only
// engine exports. The database calls are never run by the documentation tests.
// The runbooks live outside the published crate, so these doctests build
// only from the workspace.
#[cfg(doctest)]
#[doc = include_str!("../../../docs/operations/visibility-upgrade.md")]
struct MaintenanceExamples;

/// An embedded maintenance connection budget cannot cover another writer.
#[derive(Debug)]
pub struct LiveWriterLeases;

impl std::fmt::Display for LiveWriterLeases {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("live writer leases prevent embedded storage maintenance. Stop every engine and wait for lease expiry before retrying")
    }
}

impl std::error::Error for LiveWriterLeases {}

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
/// A live writer lease refuses even a plan with [`LiveWriterLeases`].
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
    // waking an idle cluster. A visibility repair can run longer than that budget.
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
    // downcastable, including a refusal due to live writers.
    let decision = schema
        .await
        .map_err(|error| startup_phase_failure(EmbeddedStartupPhase::Schema, error))?;
    super::embedded_schema_outcome(&decision)?;
    let count = live_leases
        .await
        .map_err(|error| startup_phase_failure(EmbeddedStartupPhase::Ownership, error))?;
    ensure!(count == 0, LiveWriterLeases);
    Ok(())
}

/// The largest repair file. A mistaken path must not fill the process's memory.
const REPAIR_FILE_BYTES: u64 = 1024 * 1024;

async fn read_repair_file(path: &Path) -> Result<Vec<u8>> {
    let too_large = || format!("repair file {} exceeds 1 MiB", path.display());
    let length = tokio::fs::metadata(path)
        .await
        .with_context(|| format!("cannot read repair file {}", path.display()))?
        .len();
    ensure!(length <= REPAIR_FILE_BYTES, too_large());
    let bytes = tokio::fs::read(path)
        .await
        .with_context(|| format!("cannot read repair file {}", path.display()))?;
    // The file can have grown since its length was read.
    ensure!(bytes.len() as u64 <= REPAIR_FILE_BYTES, too_large());
    Ok(bytes)
}

async fn read_unresolved_runs(path: &Path) -> Result<Vec<UnresolvedRun>> {
    let runs: Vec<UnresolvedRun> = serde_json::from_slice(&read_repair_file(path).await?)
        .context("expected a JSON array of runs as `visibility-upgrade status` prints them")?;
    ensure!(!runs.is_empty(), "the repair file names no run");
    Ok(runs)
}

/// What `tokeirad storage visibility-upgrade` was asked for.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum VisibilityCommand {
    /// Print whether the background pass is complete, and the runs it couldn't restore.
    Status,
    /// Print what a repair of the runs in this file would do.
    PlanRepair { runs: PathBuf },
    /// Do the repair that was planned with this digest.
    ApplyRepair { runs: PathBuf, plan_digest: String },
}

/// Print the state of the visibility upgrade, or plan or apply a repair, using the
/// fleet's DynamoDB ledger of connections. Nodes may go on serving.
/// Embedded hosts use [`embedded_maintenance_store`] with [`visibility_status`] and
/// [`visibility_repair`].
#[allow(clippy::print_stdout)] // The JSON is the command's result.
pub async fn run_visibility_upgrade(locator: &str, command: VisibilityCommand) -> Result<()> {
    // Refuse a bad file before anything is opened.
    let repair = match &command {
        VisibilityCommand::Status => None,
        VisibilityCommand::PlanRepair { runs } => Some((read_unresolved_runs(runs).await?, None)),
        VisibilityCommand::ApplyRepair { runs, plan_digest } => Some((
            read_unresolved_runs(runs).await?,
            Some(plan_digest.as_str()),
        )),
    };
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
        let report = match repair {
            None => serde_json::to_string_pretty(&visibility_status(&store).await?)?,
            Some((runs, digest)) => {
                serde_json::to_string_pretty(&visibility_repair(&store, &runs, digest).await?)?
            }
        };
        println!("{report}");
        Ok::<_, anyhow::Error>(())
    }
    .await;
    let shutdown = store.shutdown().await;
    result?;
    shutdown.context("visibility maintenance finished but connection shutdown failed")
}

/// Whether the background visibility pass is complete, and every run whose Text values
/// it couldn't restore. It only reads, and nodes may go on serving.
pub async fn visibility_status(store: &DsqlStore) -> Result<VisibilityStatus> {
    visibility_pass(store).status().await
}

/// Plan the repair of runs that [`visibility_status`] gave, or apply the plan with
/// `plan_digest`, once their data has been restored. Nodes may go on serving.
///
/// A plan writes nothing. An apply reports for each run that it was repaired, that it
/// has been published again meanwhile, or the reason that is left. A repair takes its
/// values from the run's own data and never sets one that isn't there.
///
/// # Errors
///
/// Fails, having written nothing, if a run has no record, if its record differs from the
/// given one, if a read fails, or if the plan has changed since `plan_digest`.
pub async fn visibility_repair(
    store: &DsqlStore,
    runs: &[UnresolvedRun],
    plan_digest: Option<&str>,
) -> Result<VisibilityRepair> {
    visibility_pass(store).repair(runs, plan_digest).await
}

/// The background visibility pass over an open store. An engine that serves runs its
/// own once the upgrade is finished; this one is for the commands and the live tests.
#[doc(hidden)]
pub fn visibility_pass(store: &DsqlStore) -> VisibilityPass<'_> {
    let director = store.connection_director_arc();
    visibility_pass_over(
        DsqlVisibilityStore::new(director.clone()).writer(),
        director,
        store.run_repository(),
    )
}

fn visibility_pass_over(
    visibility: DsqlVisibilityStore,
    director: Arc<DsqlConnectionDirector>,
    runs: &DsqlRunRepository,
) -> VisibilityPass<'_> {
    let activities = Activities(DsqlChasmNodeRepository::new(director));
    VisibilityPass::new(visibility, runs, Box::new(activities))
}

/// What the visibility pass of a serving engine works on: the parts of its store.
#[derive(Debug)]
pub(super) struct ServingPass {
    /// The projectors' own form of the store, whose stripes' locks keep an image that
    /// the pass publishes from failing one of theirs with a write conflict.
    pub(super) visibility: DsqlVisibilityStore,
    pub(super) director: Arc<DsqlConnectionDirector>,
    pub(super) runs: Arc<DsqlRunRepository>,
}

impl ServingPass {
    /// One run of the pass, for a task of its own.
    pub(super) fn run(
        &self,
        stop: CancellationToken,
        pages: watch::Sender<u64>,
    ) -> impl Future<Output = VisibilityPassReport> + Send + use<> {
        let (visibility, director, runs) = (
            self.visibility.clone(),
            self.director.clone(),
            self.runs.clone(),
        );
        async move {
            visibility_pass_over(visibility, director, &runs)
                .run(&stop, &pages)
                .await
        }
    }
}

#[derive(Debug)]
struct Activities(DsqlChasmNodeRepository);

// The record builder is private to the runtime. Ask its public adapter to project into
// a single preview, so that the image is the one an activity publishes, without
// publishing it.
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
        let key = ExecutionKey::new(namespace.0.to_string(), business, run.0.to_string());
        let Some(root) = self.0.load_root(&key, DbClass::Projection).await? else {
            return Ok(None);
        };
        // Everything after the read judges the root itself, so its errors are about
        // the data and never about the store.
        activity_image(&key, self.activity_archetype(), root)
            .await
            .map(Some)
            .context(UndecodableActivity)
    }
}

/// The image that an activity's `root` publishes.
async fn activity_image(
    key: &ExecutionKey,
    archetype: u32,
    root: ChasmNode,
) -> Result<ProjectionRecord> {
    ensure!(
        root.metadata.component_type_id == archetype,
        "activity root identity mismatch"
    );
    let data = root.data.context("activity root has no data")?;
    let snapshot = activity_snapshot(&data, &key.business_id)?;
    let version = root.metadata.versioned_transition;
    ensure!(
        version.transition_count >= 0,
        "negative activity transition count"
    );
    let preview = Arc::new(Preview::default());
    // Direct publications have no worker. One partition keeps the metric
    // label deterministic without depending on a running deployment.
    ProjectionVisibilitySink::new(preview.clone(), 1)
        .record(key, archetype, version, snapshot)
        .await?;
    Arc::into_inner(preview)
        .and_then(|preview| preview.0.into_inner())
        .context("activity adapter produced no image")
}

// The component's rebuild adapter deliberately turns a malformed search
// envelope into an empty map. The pass cannot use that as evidence of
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

        assert_eq!(
            refusal.to_string(),
            "schema migration required from V3 to V9. The check left the schema unchanged. \
             Start the engine once with automatic migration (the default for managed DSQL, \
             migration_policy = \"automatic\" for existing DSQL), or run `tkr schema setup` with this release."
        );

        let refusal = admit_embedded_maintenance(compatible_schema(), async { Ok(1) })
            .await
            .unwrap_err();
        assert!(matches!(
            refusal.downcast_ref::<LiveWriterLeases>(),
            Some(LiveWriterLeases)
        ));
        assert!(refusal.to_string().contains("Stop every engine"));
        admit_embedded_maintenance(compatible_schema(), async { Ok(0) })
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn a_repair_file_holds_the_runs_as_the_status_prints_them() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("runs.json");
        let run = UnresolvedRun {
            namespace_id: uuid::Uuid::from_u128(1),
            run_key: uuid::Uuid::from_u128(2),
            archetype_id: 0,
            workflow_id: "order-7".into(),
            run_id: uuid::Uuid::from_u128(3),
            authority_epoch: 0,
            source_transition_seq: 7,
            reason: "undecodable_state".into(),
        };
        let status = serde_json::to_value(VisibilityStatus {
            complete: false,
            unresolved_count: 1,
            unresolved: vec![run.clone()],
        })
        .unwrap();
        tokio::fs::write(&path, status["unresolved"].to_string())
            .await
            .unwrap();
        assert_eq!(read_unresolved_runs(&path).await.unwrap(), [run]);

        let mut misspelt = status["unresolved"].clone();
        misspelt[0]["workflowId"] = "order-7".into();
        for refused in [
            "[]".to_owned(),
            status.to_string(),
            misspelt.to_string(),
            " ".repeat(usize::try_from(REPAIR_FILE_BYTES).unwrap() + 1),
        ] {
            tokio::fs::write(&path, &refused).await.unwrap();
            read_unresolved_runs(&path).await.unwrap_err();
        }
        read_unresolved_runs(&directory.path().join("absent.json"))
            .await
            .unwrap_err();
    }

    #[tokio::test]
    async fn an_activity_image_comes_only_from_a_root_of_its_own() {
        let archetype = archetype_id_for_fqn(ActivityExecution::FQN);
        let key = ExecutionKey::new(
            uuid::Uuid::from_u128(1).to_string(),
            "a",
            uuid::Uuid::from_u128(2).to_string(),
        );
        let data = ActivityState {
            activity_id: "a".into(),
            attempt: 1,
            ..Default::default()
        }
        .encode_to_vec();
        let root = |archetype, data: Option<Vec<u8>>, transitions| ChasmNode {
            metadata: tokeira_chasm::NodeMetadata::new(
                archetype,
                Some(tokeira_chasm::LifecycleState::Running),
                tokeira_chasm::VersionedTransition::new(3, transitions),
            ),
            data,
        };
        let image = activity_image(&key, archetype, root(archetype, Some(data.clone()), 7))
            .await
            .unwrap();
        assert_eq!(
            (image.context.authority_epoch, image.transition_seq.0),
            (3, 7)
        );
        assert_eq!(image.run_key, RunKey(uuid::Uuid::from_u128(2)));
        for unusable in [
            root(archetype + 1, Some(data.clone()), 7),
            root(archetype, None, 7),
            root(archetype, Some(vec![255]), 7),
            root(archetype, Some(data), -1),
        ] {
            activity_image(&key, archetype, unusable).await.unwrap_err();
        }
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
