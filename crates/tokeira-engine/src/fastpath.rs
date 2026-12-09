//! Spike: the fast-path backend switch.
//!
//! With the `fastpath` feature built in and `TOKEIRA_FASTPATH_NAMESPACES` set, the
//! named namespaces' workflows run on `tokeira-fastpath` — CHASM components held in
//! memory, made durable by shared logs — and every other namespace runs on the
//! existing runtime exactly as before. The edge does not change: it is handed a
//! routing [`WorkflowRuntimeApi`] and a routing [`RunRepository`] in place of the
//! ones it would otherwise get, and both send a call to the fast path only when the
//! call names a fast-path namespace or run. The runtime itself is never handed the
//! routing repository, so nothing it does can reach a fast-path run.
//!
//! The switch is environment variables because this is a spike; a production
//! switch would be a config field.
//!
//! | Variable | Meaning |
//! |---|---|
//! | `TOKEIRA_FASTPATH_NAMESPACES` | Comma-separated namespace names, or `*` for every namespace but `temporal-system` (for a conformance corpus run, whose namespaces are registered as it goes). Unset or empty: the fast path is off. |
//! | `TOKEIRA_FASTPATH_LOG` | `memory` (default) or `dsql`. |
//! | `TOKEIRA_FASTPATH_DSQL_ENDPOINT` | The log's cluster; defaults to the engine's own DSQL endpoint. |
//! | `TOKEIRA_FASTPATH_DSQL_REGION` | The cluster's region; defaults to `AWS_REGION`. |
//! | `TOKEIRA_FASTPATH_LOGS` | How many logs the store holds; defaults to 4. Fixed when the store's logs are first written: a store opened with another count refuses to start (`tokeira_fastpath::layout`). |
//! | `TOKEIRA_FASTPATH_LOG_ID` | The store's name within the table; defaults to `tokeirad`. Its logs are `<name>.0` to `<name>.<n-1>`. |
//! | `TOKEIRA_FASTPATH_FAULT` | A fault point, `<point>:<n>` (see `tokeira_fastpath::fault`). |
//! | `TOKEIRA_FASTPATH_VISIBILITY` | `on` (default), `single` or `off`. On, a pass's small images share DSQL transactions; `single` applies each in its own, as the projector does. Off, fast-path runs never reach list, count or scan. `single` and `off` exist only so a measurement can compare the same engine's writes. |

use std::sync::Arc;

use anyhow::{Context as _, Result, bail};
use tokeira_edge::{
    HistoryWaitRegistry, NamespaceCache, ResolvedNamespace,
    workflow_service::{WorkerDeploymentRuntimeApi, WorkflowRuntimeApi},
};
use tokeira_fastpath::{
    FaultPlan, Log, MemoryLog,
    backend::{FastPath, FastPathConfig, NamespaceSelection, NexusDeps},
    route::{FastPathRuntime, RoutedRunRepository, RoutedRuntime, RoutedWorkerDeployments},
    visibility::VisibilityConfig,
};
use tokeira_projection::VisibilityStore;
use tokeira_runtime::{BufferedQueryRegistry, NexusNamespaceResolver};
use tokeira_storage::RunRepository;

const NAMESPACES: &str = "TOKEIRA_FASTPATH_NAMESPACES";
const LOG: &str = "TOKEIRA_FASTPATH_LOG";
const DSQL_ENDPOINT: &str = "TOKEIRA_FASTPATH_DSQL_ENDPOINT";
const DSQL_REGION: &str = "TOKEIRA_FASTPATH_DSQL_REGION";
const LOG_ID: &str = "TOKEIRA_FASTPATH_LOG_ID";
const LOGS: &str = "TOKEIRA_FASTPATH_LOGS";
/// Four logs: each has one append in flight, and the spike's README (*Several
/// logs*) gives the reasons for four.
const DEFAULT_LOGS: usize = 4;
const VISIBILITY: &str = "TOKEIRA_FASTPATH_VISIBILITY";
/// `TOKEIRA_FASTPATH_NAMESPACES`'s value for every namespace but the system one.
const EVERY_NAMESPACE: &str = "*";
/// The system namespace, whose workflows stay on the existing path. `*` excludes
/// it by the ID it is registered with when the fast path opens; one registered
/// later is not excluded.
const SYSTEM_NAMESPACE: &str = "temporal-system";
/// When set, every 15 seconds the engine logs where open fast-path runs wait.
const STALL_REPORT: &str = "TOKEIRA_FASTPATH_STALL_REPORT";

/// The edge-facing handles the switch hands the edge when the fast path is on.
pub(crate) struct FastPathEdge {
    pub(crate) runtime: Arc<dyn WorkflowRuntimeApi>,
    pub(crate) repo: Arc<RoutedRunRepository>,
    pub(crate) deployments: Arc<dyn WorkerDeploymentRuntimeApi>,
}

/// Open the fast path if `TOKEIRA_FASTPATH_NAMESPACES` names any namespace, and
/// wrap `runtime` and `repo` so calls for those namespaces reach it. `deployments`
/// is wrapped too, to refuse a versioned worker's poll in those namespaces
/// (`RoutedWorkerDeployments`): the fast path does not route tasks by version.
///
/// Each named namespace is registered in `namespaces` if it is not there yet, so
/// a worker can use it without a `RegisterNamespace` call first. `waits` is the
/// edge's history long-poll registry; the fast path notifies it after every
/// transition, as the existing runtime's notifying repository does.
/// `buffered_queries` is the edge's registry of queries held behind a workflow
/// task; the edge attaches them to the task's poll response, so both sides must
/// hold the same one. `namespace_names` is the registry the runtime's publisher
/// names namespaces with, for the same events. `nexus` is what the runtime's
/// Nexus calls go through: its endpoints, clients, worker task broker and
/// callback listener, so a fast-path run's operations reach the same places.
/// `visibility` is the engine's projection sink and partition count: runs'
/// records go through it to the store the edge's one query service reads, so
/// list, count and scan find fast-path runs beside the existing path's.
/// `visibility_store` is that store, for the named namespaces' predefined
/// search attributes.
#[allow(clippy::too_many_arguments)] // spike wiring: each is an engine handle
pub(crate) async fn open(
    runtime: Arc<dyn WorkflowRuntimeApi>,
    repo: Arc<dyn RunRepository>,
    deployments: Arc<dyn WorkerDeploymentRuntimeApi>,
    namespaces: &dyn NamespaceCache,
    waits: HistoryWaitRegistry,
    buffered_queries: BufferedQueryRegistry,
    namespace_names: Arc<dyn NexusNamespaceResolver>,
    nexus: NexusDeps,
    visibility: VisibilityConfig,
    visibility_store: &dyn VisibilityStore,
    engine_dsql_endpoint: Option<&str>,
) -> Result<Option<FastPathEdge>> {
    let names: Vec<String> = std::env::var(NAMESPACES)
        .unwrap_or_default()
        .split(',')
        .map(str::trim)
        .filter(|name| !name.is_empty())
        .map(str::to_owned)
        .collect();
    if names.is_empty() {
        return Ok(None);
    }
    // A namespace's ID comes from its registry record, allocated when it is
    // registered (`service/frontend/namespace_handler.go:185 @ v1.31.0`), so the
    // selection holds the IDs the records carry, read back after registering.
    let selection = if names == [EVERY_NAMESPACE] {
        let system = namespaces
            .get(SYSTEM_NAMESPACE)
            .await?
            .map(|namespace| namespace.namespace_id);
        NamespaceSelection::AllBut(system.into_iter().collect())
    } else {
        let mut selected = Vec::with_capacity(names.len());
        for name in &names {
            if namespaces.get(name).await?.is_none() {
                namespaces
                    .insert(ResolvedNamespace::active(name.clone()))
                    .await?;
            }
            let namespace_id = namespaces
                .get(name)
                .await?
                .with_context(|| format!("namespace {name} is missing after its registration"))?
                .namespace_id;
            // `RegisterNamespace` gives a namespace the predefined search
            // attributes; one registered here by name gets them the same way.
            // The sink refuses an image with an attribute the namespace does not
            // know, so without them a run's first upsert of one would never
            // become visible. Seeding is an idempotent upsert.
            tokeira_projection::seed_predefined_search_attributes(visibility_store, namespace_id)
                .await
                .with_context(|| format!("seed the predefined search attributes of {name}"))?;
            selected.push(namespace_id);
        }
        NamespaceSelection::Only(selected)
    };
    let logs = open_logs(engine_dsql_endpoint).await?;
    let faults = Arc::new(FaultPlan::from_env().context("parse TOKEIRA_FASTPATH_FAULT")?);
    let mut config = FastPathConfig::new(Vec::new());
    config.namespaces = selection;
    config.buffered_queries = buffered_queries;
    config.namespace_names = Some(namespace_names);
    config.nexus = nexus;
    config.visibility = visibility_mode(visibility)?;
    let (fast, report) = FastPath::open(logs, faults, config, waits).await?;
    tracing::info!(
        namespaces = ?names,
        logs = report.logs,
        replayed_segments = report.segments,
        replayed_claims = report.claims,
        replayed_records = report.records,
        replay_millis = report.millis,
        "fast path open"
    );
    tokio::spawn(export_stats(fast.clone()));
    Ok(Some(FastPathEdge {
        runtime: Arc::new(RoutedRuntime::new(
            runtime,
            Arc::new(FastPathRuntime::new(fast.clone())),
        )),
        repo: Arc::new(RoutedRunRepository::new(repo, fast.clone())),
        deployments: Arc::new(RoutedWorkerDeployments::new(deployments, fast)),
    }))
}

/// Publish the store's cumulative counters, the run count and the component's
/// staleness disagreements to the engine's Prometheus exporter once a second, for
/// the lifetime of the process. The latency histograms are recorded where they
/// happen (`tokeira_fastpath::stats`); these are counts already kept elsewhere,
/// copied rather than re-counted.
async fn export_stats(fast: Arc<FastPath>) {
    let mut tick = tokio::time::interval(std::time::Duration::from_secs(1));
    let stall_report = std::env::var_os(STALL_REPORT).is_some();
    let mut ticks: u64 = 0;
    loop {
        tick.tick().await;
        ticks += 1;
        if stall_report && ticks.is_multiple_of(15) {
            let report = fast.stall_report().await;
            tracing::info!(%report, "fast-path stall report");
        }
        let stats = fast.store().stats();
        for (name, value) in [
            ("tokeira_fastpath_appends_total", stats.appends),
            ("tokeira_fastpath_append_errors_total", stats.append_errors),
            (
                "tokeira_fastpath_resolution_reads_total",
                stats.resolution_reads,
            ),
            ("tokeira_fastpath_replay_reads_total", stats.replay_reads),
            ("tokeira_fastpath_batches_total", stats.batches),
            ("tokeira_fastpath_records_total", stats.records),
            ("tokeira_fastpath_segments_total", stats.segments),
            ("tokeira_fastpath_bytes_total", stats.bytes),
            (
                "tokeira_fastpath_staleness_disagreements_total",
                tokeira_fastpath::workflow::staleness_disagreements(),
            ),
        ] {
            metrics::counter!(name).absolute(value);
        }
        #[allow(clippy::cast_precision_loss)]
        metrics::gauge!("tokeira_fastpath_runs").set(fast.run_count() as f64);
        if let Some(reason) = fast.store().stopped() {
            tracing::error!(?reason, "the fast-path store stopped");
        }
    }
}

/// How the fast path writes its runs' visibility, or `None` when it doesn't. Off
/// breaks list, count and scan for fast-path runs (a v1.31.0 deviation); off and
/// `single` are measurement controls, so an unknown value fails the open rather than
/// silently picking one.
fn visibility_mode(mut visibility: VisibilityConfig) -> Result<Option<VisibilityConfig>> {
    match std::env::var(VISIBILITY).as_deref() {
        Err(_) | Ok("") | Ok("on") => Ok(Some(visibility)),
        Ok("single") => {
            visibility.shared = false;
            Ok(Some(visibility))
        }
        Ok("off") => {
            tracing::warn!(
                "{VISIBILITY}=off: fast-path runs will not appear in list, count or scan"
            );
            Ok(None)
        }
        Ok(other) => bail!("{VISIBILITY}={other}: expected `on`, `single` or `off`"),
    }
}

/// The store's logs, in their fixed order: `TOKEIRA_FASTPATH_LOGS` of them, in
/// memory or on DSQL.
async fn open_logs(engine_dsql_endpoint: Option<&str>) -> Result<Vec<Arc<dyn Log>>> {
    let count = match std::env::var(LOGS).as_deref() {
        Err(_) | Ok("") => DEFAULT_LOGS,
        Ok(value) => match value.parse::<usize>() {
            Ok(count) if count > 0 => count,
            _ => bail!("{LOGS}={value}: expected a whole number of logs, 1 or more"),
        },
    };
    match std::env::var(LOG).as_deref() {
        Err(_) | Ok("") | Ok("memory") => Ok((0..count)
            .map(|_| Arc::new(MemoryLog::new()) as Arc<dyn Log>)
            .collect()),
        Ok("dsql") => {
            let endpoint = match std::env::var(DSQL_ENDPOINT) {
                Ok(endpoint) => endpoint,
                Err(_) => engine_dsql_endpoint.map(str::to_owned).with_context(|| {
                    format!("{LOG}=dsql needs {DSQL_ENDPOINT} or a DSQL engine")
                })?,
            };
            let region = std::env::var(DSQL_REGION)
                .or_else(|_| std::env::var("AWS_REGION"))
                .with_context(|| format!("{LOG}=dsql needs {DSQL_REGION} or AWS_REGION"))?;
            let name = std::env::var(LOG_ID).unwrap_or_else(|_| "tokeirad".to_owned());
            // Every count names its logs the same way, so a store opened with a
            // different count finds its old logs and refuses them, rather than
            // starting empty beside them.
            let mut logs: Vec<Arc<dyn Log>> = Vec::with_capacity(count);
            for index in 0..count {
                let log = tokeira_fastpath::dsql::DsqlLog::new(
                    &endpoint,
                    &region,
                    &format!("{name}.{index}"),
                )?;
                if index == 0 {
                    log.create_table().await?;
                }
                logs.push(Arc::new(log));
            }
            Ok(logs)
        }
        Ok(other) => bail!("{LOG}={other}: expected `memory` or `dsql`"),
    }
}
