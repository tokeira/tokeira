//! `tkr schema` — DSQL schema lifecycle.
//!
//! Schema commands operate from the selected deployment's `tokeirad.toml`
//! because infra writeback makes it the authoritative source of the storage
//! the server uses at runtime and of its DSQL endpoint.

use anyhow::{Context, Result, bail};
use sqlx::PgConnection;
use tokeira_config::ConfigStorageKind;
use tokeira_storage::dsql::{
    ConnectionFactory, ControlLeaseError, DsqlAuthConfig, MigrationReport, MigrationRunner,
    SchemaCompatibilityError, SchemaDecision, SchemaIncompatibilityCategory, SchemaMigrationPolicy,
    THEN_THE_RELEASE_BEFORE, check_store_upgrade,
};

use crate::{
    cli::SchemaAction,
    deployment_dir::{DeploymentRecordContext, TOKEIRAD_TOML},
};

pub(crate) async fn run(action: SchemaAction, ctx: DeploymentRecordContext) -> Result<()> {
    // The deployment's `tokeirad.toml` decides, as it decides for tokeirad
    // itself. Its metadata can't: every Compose and ECS deployment's metadata
    // records in-memory storage, and an infrastructure apply then selects DSQL
    // in this file alone.
    let server_config_path = ctx.path.join(TOKEIRAD_TOML);
    let server_config = crate::commands::infra::read_tokeirad_config(&server_config_path)
        .with_context(|| format!("failed to read {}", server_config_path.display()))?;
    if server_config.infrastructure.storage != ConfigStorageKind::Dsql {
        bail!(
            "schema commands require dsql storage, and {} doesn't select \
             infrastructure.storage = \"dsql\"",
            server_config_path.display()
        );
    }
    match action {
        SchemaAction::Setup { yes } => {
            super::require_confirmation(yes, "schema setup")?;
            let auth = dsql_auth_config(&server_config_path, &server_config)?;
            let mut connection = connect_admin(&auth).await?;
            let runner = migration_runner();
            let decision = runner
                .assess_connection(
                    &mut connection,
                    &MigrationRunner::compatibility_contract(),
                    SchemaMigrationPolicy::Automatic,
                )
                .await?;
            check_served(&decision, async |version| {
                let shards = served_shard_count(&server_config)?;
                Ok(check_store_upgrade(&mut connection, version, shards).await??)
            })
            .await?;
            let message = match decision {
                SchemaDecision::Initialize { .. } | SchemaDecision::Migrate { .. } => {
                    let report = runner
                        .apply_connection(&mut connection, served_shard_count(&server_config)?)
                        .await?;
                    creation_message(&report)
                }
                SchemaDecision::Prepare { .. } => {
                    let prepared = runner
                        .prepare(&mut connection)
                        .await
                        .map_err(preparation_error)?;
                    setup_message(
                        prepared.added.len(),
                        (prepared.current
                            < MigrationRunner::compatibility_contract().target_version)
                            .then_some(prepared.current),
                    )
                }
                SchemaDecision::Prepared { current } => setup_message(0, Some(current)),
                SchemaDecision::Compatible { .. } => setup_message(0, None),
                SchemaDecision::Reject(reason)
                    if reason.category == SchemaIncompatibilityCategory::BelowMinimum =>
                {
                    bail!(older_store_message())
                }
                SchemaDecision::Reject(reason) => {
                    return Err(SchemaCompatibilityError::Incompatible(reason).into());
                }
                SchemaDecision::MigrationRequired { .. } => unreachable!("automatic assessment"),
            };
            println!("{message}");
        }
        SchemaAction::Status => {
            let auth = dsql_auth_config(&server_config_path, &server_config)?;
            let mut connection = connect_admin(&auth).await?;
            let status = migration_runner()
                .status_connection(&mut connection)
                .await?;
            match status.current_version {
                Some(version) => {
                    println!(
                        "Schema version: V{version:03} (checked at {})",
                        status.checked_at
                    );
                    if let Some(line) = prepared_status(status.prepared) {
                        println!("{line}");
                    }
                }
                None => {
                    println!("Schema not initialized (no schema_version table)");
                }
            }
        }
        SchemaAction::Validate => {
            let issues = migration_runner().validate()?;
            if issues.is_empty() {
                println!("All migrations valid");
            } else {
                for issue in issues {
                    println!(
                        "{}:{}: {:?}: {}",
                        issue.file, issue.line, issue.kind, issue.message
                    );
                }
                bail!("schema validation found issues");
            }
        }
    }
    Ok(())
}

/// Ask `check` about the earlier upgrades of a store that an earlier release has served, with the
/// version that its schema has.
///
/// No server of this release takes the store before they are finished. So migrations for it, or
/// the word that all of them are prepared, would lead the operator nowhere.
async fn check_served(
    decision: &SchemaDecision,
    check: impl AsyncFnOnce(u32) -> Result<()>,
) -> Result<()> {
    match decision {
        SchemaDecision::Prepare { current, .. } | SchemaDecision::Prepared { current } => {
            check(*current).await
        }
        _ => Ok(()),
    }
}

/// The shard count that this deployment's servers route by. A new store keeps it, so it
/// must come from the file the way tokeirad reads it, with the defaults DSQL gets.
fn served_shard_count(server_config: &tokeira_config::TokeiraConfig) -> Result<u32> {
    let mut served = server_config.clone();
    served.apply_storage_defaults();
    served
        .validate()
        .context("tokeirad would refuse this configuration, so no store was created for it")?;
    Ok(served.infrastructure.placement.shard_count)
}

fn older_store_message() -> String {
    format!("Serve the store once with Tokeira 0.9.1 first, {THEN_THE_RELEASE_BEFORE}")
}

fn creation_message(report: &MigrationReport) -> String {
    let applied = setup_message(report.applied, None);
    match report.prepared_at {
        Some(current) => {
            let left = MigrationRunner::compatibility_contract().target_version - current;
            let prepared = setup_message(left as usize, Some(current));
            format!("{applied}. A node began to serve the store meanwhile. {prepared}")
        }
        None => applied,
    }
}

fn setup_message(added: usize, prepared_at: Option<u32>) -> String {
    match prepared_at {
        Some(current) => format!(
            "Prepared {added} DSQL schema migration(s). The ledger stays at V{current:03}. A new node records the prepared migrations before the first shard moves."
        ),
        None => format!("Applied {added} DSQL schema migration(s)"),
    }
}

fn prepared_status(count: usize) -> Option<String> {
    (count != 0)
        .then(|| format!("{count} prepared migration(s) waiting for a new node to record them."))
}

fn preparation_error(error: SchemaCompatibilityError) -> anyhow::Error {
    match error {
        SchemaCompatibilityError::ControlLease(ControlLeaseError::Busy { owner_id, .. }) => {
            anyhow::anyhow!(
                "Schema preparation is held by {owner_id}. Retry after the holder finishes or its lease expires."
            )
        }
        error => error.into(),
    }
}

fn dsql_auth_config(
    server_config_path: &std::path::Path,
    server_config: &tokeira_config::TokeiraConfig,
) -> Result<DsqlAuthConfig> {
    let dsql = &server_config.infrastructure.dsql;
    let endpoint = dsql
        .endpoint
        .clone()
        .filter(|endpoint| !endpoint.trim().is_empty())
        .ok_or_else(|| {
            anyhow::anyhow!(
                "dsql endpoint is not configured in {}; run `tkr infra apply --module dsql` first",
                server_config_path.display()
            )
        })?;
    Ok(DsqlAuthConfig {
        endpoint,
        region: dsql.region.clone(),
        admin_role_arn: dsql.admin_role_arn.clone(),
        runtime_role_arn: dsql.runtime_role_arn.clone(),
        readonly_role_arn: dsql.readonly_role_arn.clone(),
    })
}

async fn connect_admin(auth: &DsqlAuthConfig) -> Result<PgConnection> {
    let region = auth.resolved_region().ok_or_else(|| {
        anyhow::anyhow!("dsql region must be configured or derivable from endpoint")
    })?;
    ConnectionFactory::new(&auth.endpoint, &region)?
        .create_connection()
        .await
        .context("failed to connect to DSQL for schema command")
}

fn migration_runner() -> MigrationRunner {
    MigrationRunner::embedded()
}

#[cfg(test)]
mod tests {
    use std::fs;

    use tokeira_orchestrator::{PlatformId, StorageKind};
    use tokeira_storage::dsql::StoreUpgradeRefusal;

    use super::*;
    use crate::{
        commands::infra::read_tokeirad_config,
        deployment_dir::{DeploymentResolver, load_record_context},
    };

    #[test]
    fn setup_distinguishes_creation_and_preparation_even_on_repeat() {
        assert_eq!(setup_message(3, None), "Applied 3 DSQL schema migration(s)");
        for added in [0, 2] {
            let message = setup_message(added, Some(9));
            assert!(message.contains(&format!("Prepared {added}")));
            assert!(message.contains("ledger stays at V009"));
            assert!(
                message.contains("A new node records the prepared migrations before the first")
            );
        }
        let target = MigrationRunner::compatibility_contract().target_version;
        let mut report = MigrationReport {
            applied: 3,
            prepared_at: None,
        };
        assert_eq!(creation_message(&report), setup_message(3, None));
        report.prepared_at = Some(target - 1);
        let message = creation_message(&report);
        assert!(message.contains("Applied 3 "));
        assert!(message.contains("Prepared 1 "));
        assert!(message.contains(&format!("ledger stays at V{:03}", target - 1)));
        assert_eq!(prepared_status(0), None);
        assert_eq!(
            prepared_status(2).unwrap(),
            "2 prepared migration(s) waiting for a new node to record them."
        );
        let busy = preparation_error(SchemaCompatibilityError::ControlLease(
            ControlLeaseError::Busy {
                owner_id: "setup-owner".into(),
                expires_at: std::time::SystemTime::UNIX_EPOCH.into(),
            },
        ));
        assert!(busy.to_string().contains("setup-owner"));
    }

    #[test]
    fn an_older_store_is_served_by_each_release_in_turn() {
        assert_eq!(
            older_store_message(),
            "Serve the store once with Tokeira 0.9.1 first, then serve it with Tokeira 0.10.0 \
             until that upgrade is finished, and only then start this release"
        );
    }

    #[tokio::test]
    async fn setup_checks_the_earlier_upgrades_of_a_served_store() {
        let unfinished = StoreUpgradeRefusal::Unfinished(1);
        for (decision, asked) in [
            (
                SchemaDecision::Prepare {
                    current: 136,
                    target: 165,
                },
                Some(136),
            ),
            // An earlier setup has prepared everything.
            (SchemaDecision::Prepared { current: 155 }, Some(155)),
            (SchemaDecision::Initialize { target: 165 }, None),
            (SchemaDecision::Migrate { from: 2, to: 165 }, None),
            (
                SchemaDecision::Compatible {
                    current: 165,
                    legacy_backfill: false,
                },
                None,
            ),
        ] {
            let mut version = None;
            let result = check_served(&decision, async |current| {
                version = Some(current);
                Err(unfinished.into())
            })
            .await;
            assert_eq!(version, asked, "{decision:?}");
            let said = result.err().map(|error| error.to_string());
            assert_eq!(said, asked.map(|_| unfinished.to_string()), "{decision:?}");
        }
    }

    #[test]
    fn a_new_store_gets_the_shard_count_its_servers_will_route_by() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join(TOKEIRAD_TOML);
        let counts = |placement: &str| {
            fs::write(
                &path,
                format!(
                    "[infrastructure]\nstorage = \"dsql\"\n\
                     [infrastructure.dsql]\nendpoint = \"cluster.dsql.eu-west-1.on.aws\"\n\
                     [infrastructure.placement]\n{placement}\n"
                ),
            )
            .unwrap();
            let created = served_shard_count(&read_tokeirad_config(&path).unwrap());
            let served = tokeira_config::TokeiraConfig::load(&path)
                .map(|config| config.infrastructure.placement.shard_count);
            (created, served)
        };
        for (placement, count) in [
            ("", 32),
            ("shard_count = 8\nbundle_count = 8", 8),
            ("shard_count = 256\nbundle_count = 256", 256),
        ] {
            let (created, served) = counts(placement);
            assert_eq!((created.unwrap(), served.unwrap()), (count, count));
        }
        let (created, served) = counts("shard_count = 8");
        assert!(format!("{:#}", created.unwrap_err()).contains("must equal bundle_count"));
        assert!(served.is_err());
    }

    /// A deployment whose metadata records `metadata_storage` and whose
    /// `tokeirad.toml` selects `server_storage`, with no DSQL endpoint.
    fn deployment(
        metadata_storage: StorageKind,
        server_storage: &str,
    ) -> (tempfile::TempDir, DeploymentRecordContext) {
        let root = tempfile::tempdir().unwrap();
        let deployments = DeploymentResolver::with_root(root.path().to_path_buf());
        deployments
            .create(
                "schema-gate",
                PlatformId::new("local").unwrap(),
                metadata_storage,
                None,
            )
            .unwrap();
        let ctx = load_record_context(&deployments, Some("schema-gate")).unwrap();
        fs::write(
            ctx.path.join(TOKEIRAD_TOML),
            format!("[infrastructure]\nstorage = \"{server_storage}\"\n"),
        )
        .unwrap();
        (root, ctx)
    }

    /// A Compose or ECS deployment's metadata records in-memory storage while
    /// its `tokeirad.toml` selects DSQL: `tkr schema` follows the file, so it
    /// goes on to look for the endpoint.
    #[tokio::test]
    async fn schema_setup_follows_the_server_configuration_over_the_metadata() {
        let (_root, ctx) = deployment(StorageKind::InMemory, "dsql");
        let error = run(SchemaAction::Setup { yes: true }, ctx)
            .await
            .expect_err("no endpoint is configured");
        assert!(
            format!("{error:#}").contains("dsql endpoint is not configured"),
            "{error:#}"
        );
    }

    // Feature: distributed-schema-startup-check, Property 4: `tkr schema`
    // follows the server configuration
    #[tokio::test]
    async fn property_schema_commands_follow_the_server_configuration() {
        for metadata_storage in [StorageKind::InMemory, StorageKind::Dsql] {
            for server_storage in ["in-memory", "dsql"] {
                for (name, action) in [
                    ("setup", SchemaAction::Setup { yes: true }),
                    ("status", SchemaAction::Status),
                    ("validate", SchemaAction::Validate),
                ] {
                    let label = format!(
                        "{metadata_storage:?} metadata, {server_storage} server config, schema {name}"
                    );
                    let (_root, ctx) = deployment(metadata_storage, server_storage);
                    let outcome = run(action, ctx).await;
                    let refused = matches!(
                        &outcome,
                        Err(error) if format!("{error:#}").contains("schema commands require dsql storage")
                    );
                    assert_eq!(refused, server_storage != "dsql", "{label}: {outcome:?}");
                }
            }
        }
    }
}
