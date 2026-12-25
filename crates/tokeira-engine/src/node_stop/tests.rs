//! A stop with a real claim and a real director. No connection opens here but
//! the one a test lends, whose server never answers.

use std::time::{Duration as StdDuration, Instant};

use tokeira_storage::{
    DbClass,
    dsql::{ConnectionControlLeaseRepository, ControlLeaseGuard},
};
use tokio::time::Instant as TokioInstant;

use super::*;
use crate::node_claim::{AcquiredClaim, cluster_identity, deadline_tests::connection};

/// Longer than anything here takes, and shorter than any wait a stop must end.
const PATIENCE: StdDuration = StdDuration::from_secs(60);

async fn soon<T>(future: impl Future<Output = T>) -> T {
    tokio::time::timeout(PATIENCE, future)
        .await
        .expect("it never came")
}

/// The claim of a node that may admit work until `holds_until`.
fn claim(holds_until: Instant) -> AcquiredClaim {
    let guard = ControlLeaseGuard::for_tests(cluster_identity(), holds_until);
    AcquiredClaim::for_guard(ConnectionControlLeaseRepository::new(), guard)
}

/// An operation that may wait for a connection for ten times as long as a
/// test does.
async fn operation(director: Arc<DsqlConnectionDirector>) -> Result<()> {
    let deadline = TokioInstant::now() + 10 * PATIENCE;
    director.acquire_control(deadline).await.map(drop)
}

/// Spawn an [`operation`], and wait until it is in line.
async fn waiting(director: &Arc<DsqlConnectionDirector>) -> JoinHandle<Result<()>> {
    let waiting = tokio::spawn(operation(Arc::clone(director)));
    in_line(director).await;
    waiting
}

async fn in_line(director: &DsqlConnectionDirector) {
    soon(async {
        while director.waiting_for_tests(DbClass::Control) == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await;
}

/// The node's connections are shut down: `waiting` has ended without one, and
/// nobody else gets in line.
async fn assert_shut(director: Arc<DsqlConnectionDirector>, waiting: JoinHandle<Result<()>>) {
    let stopped = TokioInstant::now();
    soon(waiting).await.unwrap().unwrap_err();
    soon(operation(director)).await.unwrap_err();
    assert_eq!(stopped.elapsed(), StdDuration::ZERO);
}

#[tokio::test]
async fn each_part_stops_after_those_that_need_it() {
    let director = DsqlConnectionDirector::unconnected_for_tests();
    let claim = claim(Instant::now() + 10 * PATIENCE);
    let gate = claim.gate();
    let background = CancellationToken::new();
    let (shutdown_tx, told_to_stop) = oneshot::channel();
    // The last request the server admitted still waits for a connection.
    let server = tokio::spawn({
        let director = Arc::clone(&director);
        async move {
            told_to_stop.await?;
            operation(director).await
        }
    });
    let stopping = tokio::spawn(serve_until_stopped(
        server,
        shutdown_tx,
        background.clone(),
        Some(NodeStorage {
            director: Arc::clone(&director),
            claim: Some(claim.start(Arc::clone(&director))),
        }),
        async { Ok("a signal") },
    ));

    in_line(&director).await;
    assert!(!background.is_cancelled());
    assert!(gate.admit().is_ok());

    // It gets the connection, and the claim's release has it next.
    let (asked_tx, asked) = oneshot::channel();
    let (connection, _server) = connection(async {
        let _ = asked_tx.send(());
        std::future::pending().await
    })
    .await;
    director.lend_for_tests(connection);
    soon(asked).await.expect("the claim's release sends it");
    assert!(background.is_cancelled());
    assert!(gate.admit().is_err());
    let waiting = waiting(&director).await;

    // The release gives up, and then the connections are shut down. No more
    // goes over the wire, so the time it takes needn't pass.
    tokio::time::pause();
    let (served, stored) = soon(stopping).await.unwrap();
    served.unwrap();
    stored.unwrap();
    assert_shut(director, waiting).await;
}

#[tokio::test(start_paused = true)]
async fn a_node_without_a_claim_shuts_its_connections_down_too() {
    let director = DsqlConnectionDirector::unconnected_for_tests();
    let waiting = waiting(&director).await;
    let (shutdown_tx, told_to_stop) = oneshot::channel();
    let (served, stored) = soon(serve_until_stopped(
        tokio::spawn(async { Ok(told_to_stop.await?) }),
        shutdown_tx,
        CancellationToken::new(),
        Some(NodeStorage {
            director: Arc::clone(&director),
            claim: None,
        }),
        async { Ok("a signal") },
    ))
    .await;
    served.unwrap();
    stored.unwrap();
    assert_shut(director, waiting).await;
}

#[tokio::test(start_paused = true)]
async fn a_node_that_lost_its_claim_shuts_its_connections_down_too() {
    let director = DsqlConnectionDirector::unconnected_for_tests();
    let waiting = waiting(&director).await;
    let claim = claim(Instant::now()).start(Arc::clone(&director));
    let background = CancellationToken::new();
    claim.drain_on_loss(background.clone());
    let (shutdown_tx, _never_told) = oneshot::channel();
    let (served, stored) = soon(serve_until_stopped(
        // The loss stops the server through the background work's token.
        tokio::spawn({
            let background = background.clone();
            async move {
                background.cancelled().await;
                Ok(())
            }
        }),
        shutdown_tx,
        background,
        Some(NodeStorage {
            director: Arc::clone(&director),
            claim: Some(claim),
        }),
        std::future::pending(),
    ))
    .await;
    served.unwrap();
    let error = stored.unwrap_err().to_string();
    assert!(error.contains("lost its single-node claim"), "{error}");
    assert_shut(director, waiting).await;
}

#[tokio::test(start_paused = true)]
async fn a_server_that_ends_by_itself_leaves_nothing_behind() {
    for (server, error) in [
        (tokio::spawn(async { Ok(()) }), None),
        (
            tokio::spawn(async { Err(anyhow::anyhow!("the listener failed")) }),
            Some("tokeirad server task returned an error: the listener failed"),
        ),
        (
            tokio::spawn(async { panic!("a panic this test means") }),
            Some("tokeirad server task panicked"),
        ),
    ] {
        let director = DsqlConnectionDirector::unconnected_for_tests();
        let waiting = waiting(&director).await;
        let background = CancellationToken::new();
        let (shutdown_tx, _never_told) = oneshot::channel();
        let (served, stored) = soon(serve_until_stopped(
            server,
            shutdown_tx,
            background.clone(),
            Some(NodeStorage {
                director: Arc::clone(&director),
                claim: None,
            }),
            std::future::pending(),
        ))
        .await;
        match error {
            None => served.unwrap(),
            Some(error) => {
                let told = format!("{:#}", served.unwrap_err());
                assert!(told.starts_with(error), "{told}");
            }
        }
        stored.unwrap();
        assert!(background.is_cancelled());
        assert_shut(director, waiting).await;
    }
}
