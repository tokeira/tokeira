//! A node of a fleet finds out that a run's home is another node's before it
//! loads the run, and pays for that only while its lane doesn't have the run.

use tokeira_storage::{InMemoryStore, LeaseRepository, read_probe::ReadProbe};
use tokeira_types::execution_home_bundle;

use super::{
    lease_fence_tests::{NODE_A, NODE_B, signal, start_request},
    *,
};

const HOMES: u32 = 4;

type Node = TokeiraRuntime<InMemoryStore>;

/// A node of a fleet, which holds no home yet, or a process on its own.
fn node(store: &Arc<InMemoryStore>, owner: &str, fleet: bool) -> Node {
    TokeiraRuntime::new_with_nexus_and_shards(
        store.clone(),
        1,
        LaneConfig {
            controller_managed_placement: fleet,
            ..Default::default()
        },
        TimerScannerConfig::default(),
        WorkflowTimeoutScannerConfig::default(),
        ActivityTimeoutScannerConfig::default(),
        NexusTimeoutScannerConfig::default(),
        NexusEndpointRegistry::default(),
        Arc::new(NoopNexusHttpClient),
        NexusCompletionDeps::default(),
        HOMES,
        owner.to_owned(),
        !fleet,
    )
}

/// How often the call read the run's identity and how often it loaded the run.
async fn reads<T>(run: RunKey, call: impl Future<Output = T>) -> (T, usize, usize) {
    let probe = ReadProbe::start(run, "run-home");
    let answer = call.await;
    let counts = probe.report().counts;
    let count = |wanted| {
        counts
            .iter()
            .filter(|((_, kind), _)| *kind == wanted)
            .map(|(_, count)| count)
            .sum()
    };
    (answer, count("identity"), count("logical"))
}

/// A run in a store with a fleet's first node, which holds every home.
async fn started() -> (Arc<InMemoryStore>, Node, RunKey, ShardId, ShardEpoch) {
    let store = Arc::new(InMemoryStore::with_shard_count(HOMES));
    let first = node(&store, NODE_A, true);
    let request = start_request();
    let run = request.run_key;
    let home = execution_home_bundle(
        request.namespace_id.0.as_bytes(),
        request.workflow_id.0.as_bytes(),
        HOMES,
    );
    let epoch = first.acquire_shard(home).await.unwrap();
    first.start_workflow(request).await.unwrap();
    (store, first, run, home, epoch)
}

#[tokio::test]
async fn a_run_elsewhere_is_refused_unread() {
    let (store, _first, run, home, epoch) = started().await;
    let other = node(&store, NODE_B, true);
    let token = ActivityTaskToken {
        run_key: run,
        activity_id: "activity".into(),
        schedule_event_id: 5,
        attempt: 1,
        shard_epoch: epoch,
    };
    let request = || RequestContext::unattributed(OffsetDateTime::now_utc());
    let results = [
        reads(run, async { other.submit(run, signal(0)).await.map(drop) }).await,
        reads(run, async {
            other
                .record_activity_heartbeat(token.clone(), None, None)
                .await
                .map(drop)
        })
        .await,
        reads(run, async {
            other
                .complete_activity_task(token.clone(), Payloads::default(), None, request())
                .await
                .map(drop)
        })
        .await,
        reads(run, async {
            match other.resolve_activity_token(run, "activity").await {
                Err(ActivityTokenResolutionError::Runtime(error)) => Err(error),
                other => panic!("{other:?}"),
            }
        })
        .await,
    ];
    for (index, (result, identity, loads)) in results.into_iter().enumerate() {
        let error = result.unwrap_err();
        let refused = error
            .downcast_ref::<NotShardOwner>()
            .unwrap_or_else(|| panic!("{index}: {error:?}"));
        assert_eq!(refused.bundle_id, home, "{index}");
        assert_eq!((identity, loads), (1, 0), "{index}");
    }
}

#[tokio::test]
async fn a_run_here_costs_one_narrow_read_until_the_lane_has_it() {
    let (store, first, run, home, epoch) = started().await;
    first.relinquish_shard(home).await;
    store
        .relinquish_bundle(home, NODE_A.to_owned(), epoch)
        .await
        .unwrap();
    let other = node(&store, NODE_B, true);
    other.acquire_shard(home).await.unwrap();

    let (cold, identity, loads) = reads(run, other.submit(run, signal(0))).await;
    assert!(matches!(cold, Ok(CommitResult::Applied { .. })), "{cold:?}");
    assert_eq!((identity, loads), (1, 1));
    let (warm, identity, loads) = reads(run, other.submit(run, signal(1))).await;
    assert!(matches!(warm, Ok(CommitResult::Applied { .. })), "{warm:?}");
    assert_eq!((identity, loads), (0, 0));

    // What the lane has cached doesn't make the node an owner.
    other.relinquish_shard(home).await;
    let (lost, _, loads) = reads(run, other.submit(run, signal(2))).await;
    assert!(lost.unwrap_err().is::<NotShardOwner>());
    assert_eq!(loads, 0);
}

#[tokio::test]
async fn a_process_on_its_own_makes_no_narrow_read() {
    let (store, first, run, home, epoch) = started().await;
    first.relinquish_shard(home).await;
    store
        .relinquish_bundle(home, NODE_A.to_owned(), epoch)
        .await
        .unwrap();
    let alone = node(&store, NODE_B, false);
    // It recovers home 0 when it starts. Taking that home meanwhile would end the
    // recovery, and the process would then refuse every call.
    alone.ready().await.unwrap();
    alone.acquire_shard(home).await.unwrap();
    let (cold, identity, loads) = reads(run, alone.submit(run, signal(0))).await;
    assert!(matches!(cold, Ok(CommitResult::Applied { .. })), "{cold:?}");
    assert_eq!((identity, loads), (0, 1));
}
