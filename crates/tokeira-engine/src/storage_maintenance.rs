//! Offline storage review/apply entry point. It never constructs a runtime,
//! takes a node claim, or opens a listener. Even a refused plan closes the normal
//! DSQL director so its connection-slot allocation is released.

use anyhow::{Context, Result, ensure};
use async_trait::async_trait;
use std::path::Path;
use tokeira_chasm::{Component, ExecutionKey, archetype_id_for_fqn};
use tokeira_chasm_activity::{ActivityExecution, rebuild_visibility_snapshot};
use tokeira_config::{ConfigStorageKind, OutboundRecoveryCommand, StorageCommand, TokeiraConfig};
use tokeira_projection::{ActivityTextSource, DsqlVisibilityStore, VisibilityUpgradePlan};
use tokeira_storage::{
    ChasmNodeRepository,
    dsql::{DsqlChasmNodeRepository, DsqlStore},
    outbound_upgrade::{OutboundRepair, apply_outbound_recovery, plan_outbound_recovery},
};
use tokeira_types::{NamespaceId, RunKey, SearchAttributes};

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

/// Review or apply visibility maintenance with the same director and schema
/// admission as outbound recovery. No engine or ownership claim is started.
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
    let visibility = DsqlVisibilityStore::new(store.connection_director_arc());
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

#[async_trait]
impl ActivityTextSource for Activities {
    async fn read_activity(
        &self,
        namespace: NamespaceId,
        archetype: u32,
        business: &str,
        run: RunKey,
    ) -> Result<Option<(i64, i64, SearchAttributes)>> {
        ensure!(
            archetype == archetype_id_for_fqn(ActivityExecution::FQN),
            "unknown component archetype"
        );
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
        let attrs = activity_attributes(&data, business)?;
        let version = root.metadata.versioned_transition;
        Ok(Some((
            version.namespace_failover_version,
            version.transition_count,
            attrs,
        )))
    }
}

// The component's rebuild adapter deliberately turns a malformed search
// envelope into an empty map. A cutover cannot use that as evidence of
// absence. Inspect the two length-delimited fields of the already validated
// ActivityState (tokeira-chasm-activity/src/state.rs, tags 5 and 22).
fn activity_attributes(data: &[u8], business: &str) -> Result<SearchAttributes> {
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
    Ok(snapshot.search_attributes)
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
    use prost::Message;
    use tokeira_chasm_activity::ActivityState;
    use tokeira_proto::conversions::common::search_attributes_from_domain;
    use tokeira_types::SearchAttrValue;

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
            activity_attributes(&state.encode_to_vec(), "a").unwrap(),
            attrs
        );
        assert!(activity_attributes(&state.encode_to_vec(), "other").is_err());
        state.search_attributes = vec![255];
        assert!(activity_attributes(&state.encode_to_vec(), "a").is_err());
        assert!(activity_attributes(&[255], "a").is_err());
        state.search_attributes.clear();
        assert!(
            activity_attributes(&state.encode_to_vec(), "a")
                .unwrap()
                .0
                .is_empty()
        );
    }
}
