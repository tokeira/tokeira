//! Shards keep their leases while every DSQL connection is in use.
//!
//! The production renewer renews against a repository whose renewals wait in
//! the production class admission, beside a flood of every other class. The
//! clock is paused, so every wait and every hold is virtual.

use std::{
    io,
    sync::{Arc, Mutex},
    time::Duration,
};

use anyhow::Result;
use async_trait::async_trait;
use proptest::prelude::*;
use tokeira_storage::{BundleLease, DbClass, LeaseOutcome, LeaseRepository, dsql::TestConnections};
use tokeira_types::{ShardEpoch, ShardId};
use tokio::{sync::oneshot, task::JoinSet, time::Instant};
use tokio_util::sync::CancellationToken;

use super::run_lease_renewer_scoped;
use crate::shard::ShardAcquisition;

const LEASE: Duration = Duration::from_secs(30);
/// A renewal's own statements, once it has its connection.
const RENEWAL: Duration = Duration::from_millis(100);
/// As the runtime runs its renewers.
const INTERVAL: Duration = Duration::from_secs(1);
const MAX_RETRIES: u32 = 3;

const OTHER_CLASSES: [DbClass; 4] = [
    DbClass::Commit,
    DbClass::Read,
    DbClass::Projection,
    DbClass::Maintenance,
];

/// Leases renewed over a node's connections, as DSQL's are.
#[derive(Debug)]
struct Leases {
    connections: TestConnections,
}

impl Leases {
    fn on(connections: usize) -> Arc<Self> {
        Arc::new(Self {
            connections: TestConnections::holding(connections),
        })
    }
}

#[async_trait]
impl LeaseRepository for Leases {
    async fn prepare_to_take(&self) -> Result<()> {
        unreachable!("a renewer takes nothing")
    }

    fn bundle_lease_duration(&self) -> Option<time::Duration> {
        Some(LEASE.try_into().expect("a lease's length fits"))
    }

    async fn try_acquire_bundle(
        &self,
        _bundle: ShardId,
        _owner: String,
        _node_endpoint: String,
    ) -> Result<LeaseOutcome> {
        unreachable!("a renewer acquires nothing")
    }

    async fn renew_bundle(
        &self,
        _bundle: ShardId,
        _owner: String,
        epoch: ShardEpoch,
        _node_endpoint: String,
        deadline: Option<Instant>,
    ) -> Result<LeaseOutcome> {
        let _permit = self
            .connections
            .admission()
            .acquire(DbClass::Control, deadline)
            .await?;
        tokio::time::sleep(RENEWAL).await;
        Ok(LeaseOutcome::Renewed { epoch })
    }

    async fn list_bundle_leases(&self) -> Result<Vec<BundleLease>> {
        unreachable!("a renewer lists nothing")
    }

    async fn relinquish_bundle(
        &self,
        _bundle: ShardId,
        _owner: String,
        _epoch: ShardEpoch,
    ) -> Result<LeaseOutcome> {
        unreachable!("a renewer releases nothing")
    }
}

/// A shard given up.
#[derive(Debug)]
struct Loss {
    shard: u32,
    at: Instant,
    /// When the lease it held ended.
    lease_ended: Instant,
}

/// The renewer of `shard`, whose lease begins now. Ends with the loss, or
/// with `None` once `cancel` stops it.
async fn renew(leases: Arc<Leases>, shard: u32, cancel: CancellationToken) -> Option<Loss> {
    let deadline = Arc::new(Mutex::new(Some(Instant::now() + LEASE)));
    let acquisition = ShardAcquisition {
        shard_id: ShardId(shard),
        epoch: ShardEpoch(1),
        generation: 0,
        cancel: cancel.child_token(),
        deadline: Arc::clone(&deadline),
    };
    let (on_lost, mut lost) = oneshot::channel();
    run_lease_renewer_scoped(
        leases,
        acquisition.shard_id,
        "node".to_owned(),
        "127.0.0.1:7233".to_owned(),
        acquisition.epoch,
        INTERVAL,
        MAX_RETRIES,
        acquisition.cancel.clone(),
        on_lost,
        Some(acquisition.clone()),
    )
    .await;
    let at = Instant::now();
    lost.try_recv().ok().map(|()| Loss {
        shard,
        at,
        lease_ended: deadline
            .lock()
            .expect("deadline lock poisoned")
            .expect("the lease has an end"),
    })
}

/// What a node does at once: it renews `renewers` shards while each other
/// class always has work waiting, whose operations hold a connection for
/// `shortest` and `longest` in turn.
#[derive(Clone, Copy, Debug)]
struct Load {
    connections: usize,
    renewers: u32,
    shortest: Duration,
    longest: Duration,
}

impl Load {
    /// The shards given up in `time`, counted from acquiring all of them.
    async fn losses_in(self, time: Duration) -> Vec<Loss> {
        let leases = Leases::on(self.connections);
        let mut flood = JoinSet::new();
        for class in OTHER_CLASSES {
            // One more than there are connections, so that one always waits.
            for index in 0..=self.connections {
                let leases = Arc::clone(&leases);
                flood.spawn(async move {
                    let holds = [self.shortest, self.longest];
                    for hold in holds.into_iter().cycle().skip(index % 2) {
                        // A node with few connections refuses this work after
                        // a second, and its callers ask again.
                        let admission = leases.connections.admission();
                        if let Ok(_permit) = admission.acquire(class, None).await {
                            tokio::time::sleep(hold).await;
                        }
                    }
                });
            }
        }
        let stop = CancellationToken::new();
        let mut renewers = JoinSet::new();
        for shard in 0..self.renewers {
            renewers.spawn(renew(Arc::clone(&leases), shard, stop.clone()));
        }
        tokio::time::sleep(time).await;
        stop.cancel();
        let ended = renewers.join_all().await;
        ended.into_iter().flatten().collect()
    }
}

/// How long the last of `renewers` can wait for a connection, when all of
/// them ask at once: until four and a half times as many connections have
/// freed, and each of `connections` frees at least once in the longest hold.
fn longest_wait(renewers: u32, connections: usize, longest: Duration) -> Duration {
    let freed = 4 * renewers + renewers.div_ceil(2);
    let connections = u32::try_from(connections).expect("a small number of connections");
    // The runtime's timers round a hold up to the next millisecond.
    freed.div_ceil(connections) * (longest + Duration::from_millis(1))
}

/// Whether two such waits, both renewals and the pause between them end
/// within one lease.
fn two_renewals_fit(renewers: u32, connections: usize, longest: Duration) -> bool {
    2 * (longest_wait(renewers, connections, longest) + RENEWAL) + INTERVAL < LEASE
}

fn load() -> impl Strategy<Value = Load> {
    (1_usize..=12)
        .prop_flat_map(|connections| {
            let most = (1..=64)
                .take_while(|renewers| two_renewals_fit(*renewers, connections, RENEWAL))
                .last()
                .expect("one renewer always fits");
            (Just(connections), 1..=most)
        })
        .prop_flat_map(|(connections, renewers)| {
            let longest = (100..=3_000)
                .take_while(|longest| {
                    two_renewals_fit(renewers, connections, Duration::from_millis(*longest))
                })
                .last()
                .expect("the shortest hold fits");
            // Half the cases sit at the longest hold that still fits.
            let longest = prop_oneof![Just(longest), 100..=longest];
            (Just(connections), Just(renewers), longest, 1_u64..=4)
        })
        .prop_map(|(connections, renewers, longest, spread)| Load {
            connections,
            renewers,
            shortest: Duration::from_millis(longest / spread),
            longest: Duration::from_millis(longest),
        })
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(48))]

    // Feature: dsql-healthy-connections, Property 27: Leases are kept
    #[test]
    fn leases_are_kept_whenever_two_waits_fit_in_one(load in load()) {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .start_paused(true)
            .build()
            .unwrap();
        let losses = runtime.block_on(load.losses_in(5 * LEASE));
        prop_assert!(losses.is_empty(), "{losses:?}");
    }
}

#[tokio::test(start_paused = true)]
async fn ten_connections_keep_32_shards_or_64_by_how_long_work_holds_them() {
    for (renewers, mean) in [(32, 900), (64, 450)] {
        let load = Load {
            connections: 10,
            renewers,
            shortest: Duration::from_millis(mean * 2 / 3),
            longest: Duration::from_millis(mean * 4 / 3),
        };
        let losses = load.losses_in(10 * LEASE).await;
        assert!(losses.is_empty(), "{load:?}: {losses:?}");
    }
}

/// The lines logged, for the warnings a renewer writes.
#[derive(Clone, Debug, Default)]
struct Logged(Arc<Mutex<Vec<u8>>>);

impl io::Write for Logged {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl Logged {
    /// Collect what this thread logs until the guard drops.
    fn collect(&self) -> tracing::dispatcher::DefaultGuard {
        let writer = self.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_writer(move || writer.clone())
            .without_time()
            .with_ansi(false)
            .finish();
        tracing::dispatcher::set_default(&tracing::Dispatch::new(subscriber))
    }

    fn warnings(&self) -> Vec<String> {
        String::from_utf8(self.0.lock().unwrap().clone())
            .unwrap()
            .lines()
            .filter(|line| line.contains(" WARN "))
            .map(str::to_owned)
            .collect()
    }
}

#[tokio::test(start_paused = true)]
async fn a_node_without_a_connection_keeps_its_shards_until_their_leases_end() {
    let logged = Logged::default();
    let _logging = logged.collect();
    let started = Instant::now();
    let load = Load {
        connections: 0,
        renewers: 5,
        shortest: RENEWAL,
        longest: RENEWAL,
    };
    let mut losses = load.losses_in(3 * LEASE).await;
    losses.sort_by_key(|loss| loss.shard);
    assert_eq!(losses.len(), 5);
    let warnings = logged.warnings();
    assert_eq!(warnings.len(), 5, "{warnings:?}");
    for loss in losses {
        assert_eq!(loss.lease_ended, started + LEASE);
        let late = loss.at - loss.lease_ended;
        assert!(late <= Duration::from_millis(1), "{late:?}");
        let named = format!("shard_id=ShardId({})", loss.shard);
        assert_eq!(
            warnings.iter().filter(|line| line.contains(&named)).count(),
            1,
            "{warnings:?}"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn a_node_down_to_a_few_connections_keeps_the_shards_they_can_renew() {
    for connections in 1..=4 {
        let renewers = 10 * u32::try_from(connections).unwrap();
        let longest = Duration::from_millis(300);
        assert!(two_renewals_fit(renewers, connections, longest));
        let load = Load {
            connections,
            renewers,
            shortest: longest,
            longest,
        };
        let losses = load.losses_in(10 * LEASE).await;
        assert!(losses.is_empty(), "{load:?}: {losses:?}");
    }
}

#[tokio::test(start_paused = true)]
async fn a_node_with_too_many_shards_gives_up_only_leases_that_ended() {
    let logged = Logged::default();
    let _logging = logged.collect();
    let load = Load {
        connections: 10,
        renewers: 96,
        shortest: Duration::from_millis(600),
        longest: Duration::from_millis(1_200),
    };
    let started = Instant::now();
    let losses = load.losses_in(20 * LEASE).await;
    assert!(!losses.is_empty());
    assert!(losses.len() < 96, "it keeps what it can renew");
    assert_eq!(logged.warnings().len(), losses.len());
    for loss in losses {
        assert!(loss.at >= loss.lease_ended, "{loss:?}");
        assert!(
            loss.at < started + 10 * LEASE,
            "the rest fit once the line is shorter: {loss:?}"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn a_renewal_takes_a_connection_that_opens_before_its_lease_ends() {
    let leases = Leases::on(0);
    let stop = CancellationToken::new();
    let renewer = tokio::spawn(renew(Arc::clone(&leases), 7, stop.clone()));
    tokio::time::sleep(LEASE - Duration::from_secs(1)).await;
    assert_eq!(
        leases.connections.admission().waiting(DbClass::Control),
        1,
        "one renewal waits, however long the node has had no connection"
    );
    leases.connections.open(1);
    tokio::time::sleep(5 * LEASE).await;
    stop.cancel();
    assert!(renewer.await.unwrap().is_none());
}

#[tokio::test(start_paused = true)]
async fn a_release_or_a_stop_ends_a_renewals_wait_at_once() {
    let logged = Logged::default();
    let _logging = logged.collect();
    let leases = Leases::on(0);
    let stop = CancellationToken::new();
    let renewer = tokio::spawn(renew(Arc::clone(&leases), 7, stop.clone()));
    tokio::time::sleep(10 * INTERVAL).await;
    let admission = leases.connections.admission();
    assert_eq!(admission.waiting(DbClass::Control), 1);
    let stopped = Instant::now();
    stop.cancel();
    assert!(renewer.await.unwrap().is_none(), "no shard was lost");
    assert_eq!(Instant::now(), stopped);
    assert_eq!(admission.waiting(DbClass::Control), 0);
    assert!(logged.warnings().is_empty());
}
