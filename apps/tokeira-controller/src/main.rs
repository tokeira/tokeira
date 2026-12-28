//! Tokeira placement controller binary.
//!
//! Active-active controller that orchestrates bundle placement and routing
//! snapshot publication across runtime nodes. Multiple controller instances
//! race on CAS operations — no leader election required. It does not budget
//! DSQL connections: the engine manages them itself.

mod config;

use std::{net::SocketAddr, path::PathBuf, sync::Arc, time::Duration};

use anyhow::{Context, Result, anyhow};
use config::ControllerProcessConfig;
use connectrpc::{Router, server::Server};
use tokeira_controller::{
    ConnectPlacementController, PlacementControllerState, metrics as controller_metrics,
};
use tokeira_observability::{
    ErrorBiasedSamplingReason, LogFormat, MetricManifest, ObservabilityRuntime, OtlpMetricsConfig,
    PROCESS_METRIC_MANIFEST, ProcessObservabilityConfig, ReadinessHandle, ReadinessRegistry,
    ReadinessStatus, ServiceName, TraceExportConfig, install_observability,
    mark_error_biased_sample,
};
use tokeira_proto::connect::tokeira::internal::controller::v1::PlacementControllerExt;
use tokeira_storage::{
    ControlRepository, LeaseRepository,
    dsql::{DsqlAuthConfig, DsqlCoordinationConfig, DsqlPoolConfig, DsqlStore},
};
use tokio::{
    signal,
    sync::watch,
    task::JoinSet,
    time::{Instant, sleep_until},
};
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};

static PROCESS_MANIFESTS: &[&MetricManifest] = &[&PROCESS_METRIC_MANIFEST];

#[derive(Clone, Debug)]
struct ControllerReadiness {
    registry: ReadinessRegistry,
    storage: ReadinessHandle,
    placement: ReadinessHandle,
    membership: ReadinessHandle,
}

impl ControllerReadiness {
    fn new() -> Self {
        let storage = readiness_handle("storage");
        let placement = readiness_handle("placement_state");
        let membership = readiness_handle("membership_streams");
        let registry = ReadinessRegistry::from_handles(vec![
            storage.clone(),
            placement.clone(),
            membership.clone(),
        ]);
        Self {
            registry,
            storage,
            placement,
            membership,
        }
    }
}

fn readiness_handle(name: &'static str) -> ReadinessHandle {
    let (_, handle) = ReadinessRegistry::mutable(
        name,
        ReadinessStatus::NotReady,
        Some("component is still starting".to_string()),
    );
    handle
}

#[tokio::main]
async fn main() -> Result<()> {
    let (config_source, config_label) = config_source_from_args()?;
    let config: ControllerProcessConfig =
        tokeira_config::load_config_from_source(&config_source, None)
            .with_context(|| format!("failed to load controller config from {config_label}"))?;
    config.validate()?;

    let readiness = ControllerReadiness::new();
    let _observability = install_process_observability(&config, readiness.registry.clone()).await?;
    log_build_info("tokeira-controller");
    // Once per load, and only now: the configuration loaded before the
    // subscriber existed, so a warning raised while parsing would be lost.
    tokeira_config::warn_retired_settings(&config.retired_settings());
    let controller_config = config.to_controller_config();

    info!(
        cluster = %config.cluster_name,
        grpc_addr = %config.grpc_listen_addr,
        metrics_addr = %config.metrics_addr,
        placement_interval_s = config.placement_interval_secs,
        "starting tokeira-controller"
    );

    let cancel = CancellationToken::new();

    // Graceful shutdown on SIGTERM or ctrl-c.
    let cancel_on_signal = cancel.clone();
    tokio::spawn(async move {
        let ctrl_c = signal::ctrl_c();
        #[cfg(unix)]
        let mut sigterm =
            signal::unix::signal(signal::unix::SignalKind::terminate()).expect("SIGTERM handler");
        #[cfg(unix)]
        tokio::select! {
            _ = ctrl_c => {}
            _ = sigterm.recv() => {}
        }
        #[cfg(not(unix))]
        let _ = ctrl_c.await;
        info!("shutdown signal received");
        cancel_on_signal.cancel();
    });

    // DSQL storage backend — required for production operation.
    let (lease_repo, control_repo) = build_repositories(&config).await?;
    readiness.storage.ready();

    // Library components wired from the shared repositories.
    let placement_interval = Duration::from_secs(config.placement_interval_secs.max(1));
    let state = PlacementControllerState::new(
        controller_config,
        Arc::clone(&lease_repo),
        Arc::clone(&control_repo),
    )
    .with_placement_interval(placement_interval);
    readiness.placement.ready();

    let placement_state = state.clone();
    let placement_cancel = cancel.clone();
    let placement_handle = tokio::spawn(async move {
        run_placement_loop(placement_state, placement_interval, placement_cancel).await;
    });

    // gRPC server with the PlacementController service via connect-rust.
    // Serves Connect, gRPC, and gRPC-Web on the same handlers.
    let grpc_addr: SocketAddr = config
        .grpc_listen_addr
        .parse()
        .context("invalid grpc_listen_addr")?;
    let grpc_cancel = cancel.clone();

    let connect_service = Arc::new(
        ConnectPlacementController::new(state.clone())
            .with_stop_signal(stop_signal(cancel.clone())),
    );
    let connect_router = connect_service.register(Router::new());
    readiness.membership.ready();

    let grpc_handle = tokio::spawn(async move {
        info!(%grpc_addr, "gRPC server listening (connect-rust)");
        let listener = tokio::net::TcpListener::bind(grpc_addr)
            .await
            .expect("failed to bind gRPC listener");
        serve_membership(
            listener,
            connect_router,
            MEMBERSHIP_KEEPALIVE_INTERVAL,
            MEMBERSHIP_KEEPALIVE_TIMEOUT,
            grpc_cancel.cancelled_owned(),
        )
        .await
    });

    // Await shutdown — cancel token propagates to all loops.
    cancel.cancelled().await;
    info!("cancellation propagated, draining loops");

    // Allow the placement loop to finish its current iteration.
    let _ = placement_handle.await;
    // gRPC server drains in-flight RPCs after shutdown signal.
    let _ = grpc_handle.await;
    state.finish_sightings().await;

    info!("tokeira-controller shut down cleanly");
    Ok(())
}

fn log_build_info(process: &'static str) {
    let info = tokeira_build_info::summary();
    info!(
        process,
        tokeira_version = info.tokeira_version,
        tokeira_git_sha = info.tokeira_git_sha,
        temporal_proto_version = info.temporal_proto_version,
        temporal_server_compat = info.temporal_server_compat,
        rust_toolchain = info.rust_toolchain,
        source_tree_hash = info.source_tree_hash,
        feature_matrix_digest = info.feature_matrix_digest,
        sdk_matrix_digest = info.sdk_matrix_digest,
        build_mode = info.build_mode,
        "tokeira build provenance"
    );
}

/// How often the controller pings each runtime's connection when it has
/// nothing else to send.
///
/// A runtime whose host stops (power loss, a hang, a partition) leaves its
/// membership stream open: nothing closes the TCP connection, and the stream
/// would hold its task and socket until the operating system's TCP timeout,
/// which is hours. Pinging finds the dead peer and closes the stream, which
/// starts the node's grace period as any closed stream does. The peer's HTTP/2
/// connection task answers a ping, not the runtime's membership loop, so a
/// runtime busy applying a directive still answers it.
///
/// Only an HTTP/2 connection has a ping. A runtime of version 0.9.1 opens its
/// membership stream over HTTP/1.1, so the controller finds a silent one by its
/// missing heartbeats alone.
const MEMBERSHIP_KEEPALIVE_INTERVAL: Duration = Duration::from_secs(5);

/// How long a ping may go unanswered before the controller closes the
/// connection. With [`MEMBERSHIP_KEEPALIVE_INTERVAL`], a dead peer's stream
/// closes within 15 s, about when the default heartbeat bound suspects it.
const MEMBERSHIP_KEEPALIVE_TIMEOUT: Duration = Duration::from_secs(10);

/// `cancel` as the signal that [`ConnectPlacementController`] takes, which
/// becomes true once `cancel` is cancelled.
fn stop_signal(cancel: CancellationToken) -> watch::Receiver<bool> {
    let (stop, stopping) = watch::channel(false);
    tokio::spawn(async move {
        cancel.cancelled().await;
        stop.send_replace(true);
    });
    stopping
}

/// Serve `router` on `listener` until `shutdown` resolves and the RPCs in
/// flight have finished, pinging a connection after `keepalive_interval`
/// without traffic and closing it when a ping goes unanswered for
/// `keepalive_timeout`.
async fn serve_membership(
    listener: tokio::net::TcpListener,
    router: Router,
    keepalive_interval: Duration,
    keepalive_timeout: Duration,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> Result<()> {
    Server::from_listener(listener)
        .with_http2_keepalive_interval(keepalive_interval)
        .with_http2_keepalive_timeout(keepalive_timeout)
        .serve_with_graceful_shutdown(router, shutdown)
        .await
        .map_err(|err| anyhow!(err))
        .context("gRPC server failed")
}

async fn publish_pass<T>(
    tick: bool,
    regular: impl Future<Output = T>,
    wake: impl Future<Output = T>,
) -> T {
    // A refusal can make a different shard runnable immediately. Polling a
    // regular pass here would also retry the refusal on its own wake.
    if tick { regular.await } else { wake.await }
}

// A failed read can leave the previous fast schedule in force.
// Report a continuing outage at the normal cadence.
fn placement_warning_due(next: &mut Instant, now: Instant, interval: Duration) -> bool {
    if now < *next {
        return false;
    }
    *next = now + interval;
    true
}

/// Keep the regular tick for liveness and wake sooner when a recovery
/// frees a place for a shard that the last pass could not offer.
async fn run_placement_loop(
    state: PlacementControllerState,
    interval: tokio::time::Duration,
    cancel: CancellationToken,
) {
    let mut next = Instant::now();
    let mut warn_after = next;
    let mut generation = JoinSet::new();
    loop {
        let tick = tokio::select! {
            biased;
            _ = cancel.cancelled() => break,
            () = sleep_until(next) => true,
            () = state.place_returned() => false,
        };

        let loop_started = std::time::Instant::now();
        let started = Instant::now();
        let result = publish_pass(
            tick,
            state.publish_desired_placements(),
            state.placement_after_wake(),
        )
        .await;
        let deadline = started + state.placement_interval();
        if tick {
            // A slow generation row must never delay the next snapshot.
            // At most one CAS can be in flight from this controller.
            if let Some(Err(error)) = generation.try_join_next() {
                warn!(%error, "generation update stopped unexpectedly");
            }
            if result.is_ok() && generation.is_empty() {
                let controller = state.clone();
                generation.spawn(async move { controller.update_generation(next).await });
            }
            next = deadline;
        } else {
            // A heartbeat can start a move, but cannot postpone a tick.
            next = next.min(deadline);
        }
        match result {
            Ok(delivered) => tracing::debug!(delivered, "placement loop: directives published"),
            Err(err) => {
                mark_error_biased_sample(ErrorBiasedSamplingReason::ControllerPlacementError);
                if placement_warning_due(&mut warn_after, started, interval) {
                    warn!(%err, "placement loop: directive publication failed");
                }
            }
        }
        controller_metrics::record_placement_loop_duration(loop_started.elapsed());
    }

    info!("placement loop exited");
}

/// Build DSQL-backed lease and control repositories.
///
/// The controller requires DSQL — there is no in-memory fallback. If the
/// endpoint is misconfigured, we fail fast during startup.
async fn build_repositories(
    config: &ControllerProcessConfig,
) -> Result<(Arc<dyn LeaseRepository>, Arc<dyn ControlRepository>)> {
    let region = if config.dsql_region.is_empty() {
        // Derive region from endpoint (e.g., "cluster.dsql.us-east-1.on.aws").
        config.dsql_endpoint.split('.').nth(2).map(|s| s.to_owned())
    } else {
        Some(config.dsql_region.clone())
    };

    let auth = DsqlAuthConfig {
        endpoint: config.dsql_endpoint.clone(),
        region,
        ..DsqlAuthConfig::default()
    };

    let resolved_region = auth
        .resolved_region()
        .ok_or_else(|| anyhow::anyhow!("cannot derive DSQL region from endpoint"))?;

    let sdk_config = aws_config::defaults(aws_config::BehaviorVersion::latest())
        .region(aws_config::Region::new(resolved_region))
        .load()
        .await;

    let ddb_client = aws_sdk_dynamodb::Client::new(&sdk_config);

    let pool_config = DsqlPoolConfig {
        coordination: DsqlCoordinationConfig {
            rate_limiter_table: format!("{}-dsql-rate-limiter", config.cluster_name),
        },
        ..DsqlPoolConfig::default()
    };

    let dsql_store = DsqlStore::connect(auth, pool_config, ddb_client)
        .await
        .context("failed to connect DSQL storage backend")?;

    let (_director, run_repository, _projection_log, _worker_deployments, _migration_runner) =
        dsql_store.into_parts();

    // DsqlRunRepository implements both LeaseRepository and ControlRepository.
    let repo = Arc::new(run_repository);
    Ok((
        Arc::clone(&repo) as Arc<dyn LeaseRepository>,
        repo as Arc<dyn ControlRepository>,
    ))
}

async fn install_process_observability(
    config: &ControllerProcessConfig,
    readiness: ReadinessRegistry,
) -> Result<ObservabilityRuntime> {
    install_observability(
        process_observability_config(config)?,
        PROCESS_MANIFESTS,
        readiness,
    )
    .await
    .context("failed to install controller observability")
}

fn process_observability_config(
    config: &ControllerProcessConfig,
) -> Result<ProcessObservabilityConfig> {
    let metrics_addr: SocketAddr = config
        .metrics_addr
        .parse()
        .context("invalid metrics_addr for observability endpoint")?;
    Ok(ProcessObservabilityConfig {
        service_name: ServiceName::Controller,
        cluster_name: config.cluster_name.clone(),
        deployment_name: config.cluster_name.clone(),
        node_id: None,
        task_id: None,
        metrics_enabled: true,
        metrics_addr,
        log_format: LogFormat::Text,
        log_filter: std::env::var("RUST_LOG").unwrap_or_else(|_| "info".to_string()),
        otlp_metrics: OtlpMetricsConfig::default(),
        tracing: TraceExportConfig::default(),
        shutdown_flush_timeout: std::time::Duration::from_secs(5),
        redacted_config: None,
    })
}

fn config_source_from_args() -> Result<(tokeira_config::ConfigSource, String)> {
    let mut args = std::env::args().skip(1);
    let flag = match args.next() {
        None => None,
        Some(first) if first == "--config" => {
            Some(args.next().context("--config requires a locator")?)
        }
        Some(first) => Some(first),
    };
    // Flag, then TOKEIRA_CONFIG, then the conventional file name — the same
    // precedence every Tokeira binary uses; the locator forms (a path,
    // `file:<path>`, `env:<VAR>`) are shared too.
    match tokeira_config::ConfigSource::from_cli_env(flag.as_deref())? {
        Some(resolved) => Ok(resolved),
        None => Ok((
            tokeira_config::ConfigSource::File(PathBuf::from("controller.toml")),
            "default controller.toml".to_string(),
        )),
    }
}

#[cfg(test)]
mod tests {
    use connectrpc::{
        ErrorCode,
        client::{ClientConfig, Http2Connection},
    };
    use tokeira_controller::ControllerConfig;
    use tokeira_proto::connect::tokeira::internal::controller::v1::{
        PlacementControllerClient, RuntimeMembershipRequest, RuntimeRegistration,
        runtime_membership_request::Request,
    };
    use tokeira_storage::InMemoryStore;
    use tokeira_types::IncarnationId;
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::{TcpListener, TcpStream},
    };

    use super::*;

    #[test]
    fn repeated_read_failures_warn_once_per_regular_interval() {
        let start = Instant::now();
        let mut next = start;
        let warnings = (0..60)
            .filter(|&i| {
                placement_warning_due(
                    &mut next,
                    start + Duration::from_millis(250) * i,
                    Duration::from_secs(7),
                )
            })
            .collect::<Vec<_>>();
        assert_eq!(warnings, [0, 28, 56]);
    }

    #[tokio::test]
    async fn only_a_regular_tick_retries_refusals() {
        for tick in [true, false] {
            let regular = async {
                assert!(tick);
                true
            };
            let wake = async {
                assert!(!tick);
                false
            };
            assert_eq!(publish_pass(tick, regular, wake).await, tick);
        }
    }

    fn controller_config() -> ControllerProcessConfig {
        ControllerProcessConfig {
            dsql_endpoint: "cluster.dsql.eu-west-2.on.aws".to_string(),
            dsql_region: "eu-west-2".to_string(),
            grpc_listen_addr: "127.0.0.1:0".to_string(),
            metrics_addr: "127.0.0.1:0".to_string(),
            placement_interval_secs: 5,
            budget_interval_secs: None,
            cluster_name: "test-cluster".to_string(),
            dsql_connection_rate_budget: None,
            dsql_connection_capacity_budget: None,
            placement: config::PlacementTable::default(),
            membership: config::MembershipTable::default(),
        }
    }

    #[test]
    fn controller_process_observability_config_validates() {
        let observability = process_observability_config(&controller_config()).unwrap();

        observability.validate().unwrap();
        assert_eq!(observability.service_name.as_str(), "tokeira-controller");
        assert_eq!(observability.cluster_name, "test-cluster");
    }

    #[test]
    fn controller_process_manifest_validates() {
        tokeira_observability::validate_manifests(&[&PROCESS_METRIC_MANIFEST]).unwrap();
    }

    #[tokio::test]
    async fn controller_readiness_handles_track_startup_state() {
        let readiness = ControllerReadiness::new();

        assert!(
            readiness
                .registry
                .check_all()
                .await
                .iter()
                .all(|check| check.status == ReadinessStatus::NotReady)
        );

        readiness.storage.ready();
        readiness.placement.ready();
        readiness.membership.ready();

        assert!(
            readiness
                .registry
                .check_all()
                .await
                .iter()
                .all(|check| check.status == ReadinessStatus::Ready)
        );
    }

    /// A membership stream has no end of its own, and a stopping server waits
    /// for its open calls.
    #[tokio::test]
    async fn a_connected_node_does_not_hold_up_the_controllers_stop() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let cancel = CancellationToken::new();
        let store = Arc::new(InMemoryStore::default());
        let state = PlacementControllerState::new(
            ControllerConfig::default(),
            Arc::clone(&store) as Arc<dyn LeaseRepository>,
            store as Arc<dyn ControlRepository>,
        );
        let service = Arc::new(
            ConnectPlacementController::new(state).with_stop_signal(stop_signal(cancel.clone())),
        );
        let server = tokio::spawn(serve_membership(
            listener,
            service.register(Router::new()),
            MEMBERSHIP_KEEPALIVE_INTERVAL,
            MEMBERSHIP_KEEPALIVE_TIMEOUT,
            cancel.clone().cancelled_owned(),
        ));

        let client = PlacementControllerClient::new(
            Http2Connection::lazy_plaintext(endpoint.parse().unwrap()).shared(1),
            ClientConfig::new(endpoint.parse().unwrap()),
        );
        let (mut requests, mut directives) =
            client.runtime_membership().await.unwrap().into_split();
        requests
            .send(RuntimeMembershipRequest {
                request: Some(Request::Registration(
                    RuntimeRegistration {
                        node_id: IncarnationId::new().to_string(),
                        host: "127.0.0.1".to_owned(),
                        port: 7233,
                        ..Default::default()
                    }
                    .into(),
                )),
                ..Default::default()
            })
            .await
            .unwrap();
        assert!(directives.message().await.unwrap().is_some());

        cancel.cancel();
        let ended = directives.message().await.map(|_| ()).unwrap_err();
        assert_eq!(ended.code, ErrorCode::Unavailable);
        // The node still holds its half of the stream.
        tokio::time::timeout(Duration::from_secs(30), server)
            .await
            .expect("the server ends with its streams")
            .unwrap()
            .unwrap();
        drop(requests);
    }

    /// HTTP/2 frame type of a PING.
    const PING: u8 = 6;

    /// A peer that opens an HTTP/2 connection and then never answers is
    /// disconnected once a ping goes unanswered for the keepalive timeout.
    ///
    /// Real time, with short bounds: the server's timers race a real socket,
    /// and paused time can jump past an accept that the runtime has not yet
    /// been told of.
    #[tokio::test]
    async fn a_peer_that_stops_answering_pings_is_disconnected() {
        let (interval, timeout) = (Duration::from_millis(50), Duration::from_millis(100));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let shutdown = CancellationToken::new();
        let server = tokio::spawn(serve_membership(
            listener,
            Router::new(),
            interval,
            timeout,
            shutdown.clone().cancelled_owned(),
        ));

        let connected = std::time::Instant::now();
        let mut peer = TcpStream::connect(addr).await.unwrap();
        peer.write_all(b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n")
            .await
            .unwrap();
        // An empty SETTINGS frame: length 0, type 4, no flags, stream 0.
        peer.write_all(&[0, 0, 0, 4, 0, 0, 0, 0, 0]).await.unwrap();

        let read_until_closed = async {
            let mut pinged = false;
            loop {
                let mut header = [0u8; 9];
                if peer.read_exact(&mut header).await.is_err() {
                    return pinged;
                }
                let length = usize::from(header[0]) << 16
                    | usize::from(header[1]) << 8
                    | usize::from(header[2]);
                let mut payload = vec![0u8; length];
                if peer.read_exact(&mut payload).await.is_err() {
                    return pinged;
                }
                pinged |= header[3] == PING;
            }
        };
        let pinged = tokio::time::timeout(Duration::from_secs(30), read_until_closed)
            .await
            .expect("the server closes a connection whose peer never answers a ping");

        assert!(pinged, "the server pings an idle connection");
        let silent_for = connected.elapsed();
        assert!(
            silent_for >= interval + timeout,
            "disconnected after only {silent_for:?} of silence"
        );
        shutdown.cancel();
        server.await.unwrap().unwrap();
    }
}
