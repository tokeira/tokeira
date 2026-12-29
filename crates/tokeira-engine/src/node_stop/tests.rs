//! A stop with a real claim and a real director. No connection opens here but
//! the one a test lends, whose server never answers.

use std::time::{Duration as StdDuration, Instant};

use tokeira_storage::{
    DbClass,
    dsql::{ConnectionControlLeaseRepository, ControlLeaseGuard},
};
use tokio::{sync::oneshot, task::JoinHandle, time::Instant as TokioInstant};
use tokio_util::sync::CancellationToken;

use super::*;
use crate::{
    membership_stop::MembershipStop,
    node_claim::{AcquiredClaim, BootInstant, cluster_identity, deadline_tests::connection},
    server_stop::{ServerStop, Stopped},
};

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
    let repository = ConnectionControlLeaseRepository::new();
    AcquiredClaim::for_guard(repository, guard, BootInstant::now())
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

/// Stop a node with this server and storage.
async fn stop(
    server: JoinHandle<Result<()>>,
    storage: NodeStorage,
    background: &CancellationToken,
) -> Stopped {
    let stop = ServerStop::without_calls(CancellationToken::new());
    let membership = MembershipStop::default();
    soon(stop.run(server, membership, Some(storage), background)).await
}

#[tokio::test]
async fn each_part_stops_after_those_that_need_it() {
    let director = DsqlConnectionDirector::unconnected_for_tests();
    // The stop tries to release the claim until then.
    let claim = claim(Instant::now() + PATIENCE / 2);
    let gate = claim.gate();
    let background = CancellationToken::new();
    let accepting = CancellationToken::new();
    let (asked_tx, asked) = oneshot::channel();
    let (connection, _server) = connection(async {
        let _ = asked_tx.send(());
        std::future::pending().await
    })
    .await;
    // The last request the server admitted still waits for a connection.
    let server = tokio::spawn({
        let (director, accepting) = (Arc::clone(&director), accepting.clone());
        async move {
            accepting.cancelled().await;
            operation(director).await
        }
    });
    let stopping = tokio::spawn({
        let background = background.clone();
        let storage = NodeStorage {
            director: Arc::clone(&director),
            claim: Some(claim.start(Arc::clone(&director))),
        };
        async move {
            ServerStop::without_calls(accepting)
                .run(
                    server,
                    MembershipStop::default(),
                    Some(storage),
                    &background,
                )
                .await
        }
    });

    in_line(&director).await;
    assert!(!background.is_cancelled());
    assert!(gate.admit().is_ok());

    // It gets the connection, and the claim's release has it next.
    director.lend_for_tests(connection);
    soon(asked).await.expect("the claim's release sends it");
    assert!(gate.admit().is_err());
    assert!(!background.is_cancelled());
    let waiting = waiting(&director).await;

    // The release gives up, and then the connections are shut down. No more
    // goes over the wire, so the time it takes needn't pass.
    tokio::time::pause();
    let stopped = soon(stopping).await.unwrap();
    stopped.server.unwrap();
    assert!(stopped.claim.unwrap_err().is::<Loss>());
    assert!(background.is_cancelled());
    assert_shut(director, waiting).await;
}

#[tokio::test(start_paused = true)]
async fn a_node_without_a_claim_shuts_its_connections_down_too() {
    let director = DsqlConnectionDirector::unconnected_for_tests();
    let waiting = waiting(&director).await;
    let storage = NodeStorage {
        director: Arc::clone(&director),
        claim: None,
    };
    let server = tokio::spawn(async { Ok(()) });
    let stopped = stop(server, storage, &CancellationToken::new()).await;
    stopped.server.unwrap();
    stopped.claim.unwrap();
    assert_shut(director, waiting).await;
}

#[tokio::test(start_paused = true)]
async fn a_node_that_lost_its_claim_shuts_its_connections_down_too() {
    let director = DsqlConnectionDirector::unconnected_for_tests();
    let waiting = waiting(&director).await;
    let claim = claim(Instant::now()).start(Arc::clone(&director));
    let background = CancellationToken::new();
    claim.drain_on_loss(background.clone());
    soon(background.cancelled()).await;
    let storage = NodeStorage {
        director: Arc::clone(&director),
        claim: Some(claim),
    };
    let server = tokio::spawn(async { Ok(()) });
    let stopped = stop(server, storage, &background).await;
    stopped.server.unwrap();
    let error = stopped.claim.unwrap_err().to_string();
    assert!(error.contains("lost its hold on the store"), "{error}");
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
        // A client that has gone silent keeps its connection, and with it the
        // server. That is no failure.
        (tokio::spawn(std::future::pending()), None),
    ] {
        let director = DsqlConnectionDirector::unconnected_for_tests();
        let waiting = waiting(&director).await;
        let background = CancellationToken::new();
        let storage = NodeStorage {
            director: Arc::clone(&director),
            claim: None,
        };
        let stopped = stop(server, storage, &background).await;
        match error {
            None => stopped.server.unwrap(),
            Some(error) => {
                let told = format!("{:#}", stopped.server.unwrap_err());
                assert!(told.starts_with(error), "{told}");
            }
        }
        stopped.claim.unwrap();
        assert!(background.is_cancelled());
        assert_shut(director, waiting).await;
    }
}
