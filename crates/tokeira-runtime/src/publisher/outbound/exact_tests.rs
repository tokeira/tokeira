//! When the sender asks whether a delivery needs an owner of this release, and
//! what becomes of the work that an older owner declines.

use std::sync::{
    Mutex,
    atomic::{AtomicUsize, Ordering},
};

use tokeira_kernel::{OperationIncarnation, OperationKey};
use tokeira_storage::InMemoryStore;
use tokeira_types::{RunId, ShardEpoch, ShardId};

use super::*;
use crate::{DeliveryPhase, OutboundDeliveryOutcome, OutboundDeliveryReference};

/// Stands for the owner of another shard, which answers each reference in one
/// way.
#[derive(Debug)]
struct Peer {
    got: Mutex<Vec<bool>>,
    answer: fn() -> Result<OutboundDeliveryOutcome>,
}

#[async_trait::async_trait]
impl crate::OutboundDeliveryTransport for Peer {
    async fn deliver(
        &self,
        reference: OutboundDeliveryReference,
        _: Option<std::time::Duration>,
    ) -> Result<OutboundDeliveryOutcome> {
        self.got.lock().unwrap().push(reference.exact);
        (self.answer)()
    }
}

/// Send one reference from shard 0 to `home`, with every shard in `owned` on
/// this node. The peer runs 0.9.1 and is only sent exact work. Returns how often
/// the sender asked, what the peer got, and the failure.
async fn send(home: ShardId, owned: &[ShardId]) -> (usize, Vec<bool>, anyhow::Error) {
    let peer = Arc::new(Peer {
        got: Mutex::default(),
        answer: || Ok(OutboundDeliveryOutcome::OlderReceiver),
    });
    let (asked, error) = send_through(Some(peer.clone()), home, owned).await;
    let got = peer.got.lock().unwrap().clone();
    (asked, got, error)
}

async fn send_through(
    peer: Option<Arc<Peer>>,
    home: ShardId,
    owned: &[ShardId],
) -> (usize, anyhow::Error) {
    let publisher = RuntimeDispatchPublisher::new(
        crate::InMemoryBroker::default(),
        crate::InMemoryActivityBroker::default(),
        Arc::new(InMemoryStore::default()),
        Arc::new(Mutex::new(Vec::new())),
        1,
        Arc::new(crate::nexus::NoopNexusHttpClient),
        Arc::new(crate::nexus::NoopNexusCompletionClient),
        Default::default(),
        Default::default(),
        Default::default(),
        Default::default(),
        Default::default(),
        Default::default(),
        crate::fairness::DeliveryMetrics::new(),
    );
    if let Some(peer) = peer {
        *publisher.outbound_transport.write().unwrap() = Some(peer);
    }
    let mut owner = ShardOwner::new(8);
    for home in owned {
        owner.record_acquired(*home, ShardEpoch(1));
        owner.mark_active(*home);
    }
    let owner = Arc::new(RwLock::new(owner));
    let namespace = NamespaceId::new();
    let workflow = (0..)
        .map(|i| WorkflowId(format!("child-{i}")))
        .find(|id| execution_home_bundle(namespace.0.as_bytes(), id.0.as_bytes(), 8) == home)
        .unwrap();
    let asked = AtomicUsize::new(0);
    let error = publisher
        .destination(
            RunKey::derive(namespace, &workflow, RunId::new()),
            (namespace, &workflow),
            DeliveryPhase::ChildStart,
            DeliveryGuard::Operation {
                incarnation: OperationIncarnation {
                    key: OperationKey {
                        source_run: RunKey::new(),
                        kind: OperationKind::ChildStart,
                        initiating_event: 5,
                    },
                    requested_event: 0,
                    attempt: 0,
                },
            },
            &Attempt::capture(&owner, ShardId(0)).unwrap(),
            &owner,
            async {
                asked.fetch_add(1, Ordering::SeqCst);
                Ok(true)
            },
        )
        .await
        .unwrap_err();
    (asked.into_inner(), error)
}

#[tokio::test]
async fn a_local_delivery_looks_into_no_payload() {
    let both = [ShardId(0), ShardId(1)];
    for home in both {
        let (asked, got, error) = send(home, &both).await;
        assert_eq!((asked, got), (0, Vec::new()));
        assert!(!error.is::<WaitsForShard>(), "no move can help here");
        // The receiver on this node took it, and found no such work.
        assert!(
            matches!(
                error.downcast_ref::<RecoveryError>(),
                Some(RecoveryError::Obsolete)
            ),
            "{error:#}"
        );
    }
}

// A refusal here would end the work for good, although the shard still moves.
#[tokio::test(start_paused = true)]
async fn work_that_an_older_owner_declines_is_tried_again() {
    let (asked, got, error) = send(ShardId(1), &[ShardId(0)]).await;
    assert_eq!((asked, got), (1, vec![true]));
    assert_eq!(
        error.downcast_ref::<ReceiverIsOlder>(),
        Some(&ReceiverIsOlder(ShardId(1)))
    );
    assert!(!error.is::<crate::KernelRejected>());
    crate::outbound::driver::tests::assert_retrying(error).await;
}

/// Whoever asks an error for its own type finds it under the shard that the work
/// waits for. An answer that settles the work waits for no shard.
#[tokio::test]
async fn the_waiting_shard_hides_no_other_error() {
    let home = ShardId(1);
    let send = async |answer: Option<fn() -> Result<OutboundDeliveryOutcome>>| {
        let peer = answer.map(|answer| {
            Arc::new(Peer {
                got: Mutex::default(),
                answer,
            })
        });
        let (_, error) = send_through(peer, home, &[ShardId(0)]).await;
        (error.downcast_ref::<WaitsForShard>().copied(), error)
    };
    let waits = Some(WaitsForShard(home));

    let (shard, no_way_there) = send(None).await;
    assert_eq!(shard, waits);
    assert!(no_way_there.is::<crate::NotShardOwner>());
    let (shard, broken) = send(Some(|| {
        Err(std::io::Error::other("the peer has gone").into())
    }))
    .await;
    assert_eq!(shard, waits);
    let cause = broken.downcast_ref::<std::io::Error>().unwrap();
    assert_eq!(cause.to_string(), "the peer has gone");
    assert_eq!(
        format!("{broken:#}"),
        "the delivery to shard 1 failed: the peer has gone"
    );
    let (shard, moved) = send(Some(|| Ok(OutboundDeliveryOutcome::NotOwner))).await;
    assert_eq!(shard, waits);
    assert!(moved.is::<crate::NotShardOwner>());
    let (shard, _) = send(Some(|| Ok(OutboundDeliveryOutcome::Retryable))).await;
    assert_eq!(shard, waits);
    let (shard, older) = send(Some(|| Ok(OutboundDeliveryOutcome::OlderReceiver))).await;
    assert_eq!(shard, waits);
    assert!(older.is::<ReceiverIsOlder>());

    let (shard, terminal) = send(Some(|| {
        Ok(OutboundDeliveryOutcome::Terminal(
            crate::OutboundTerminalCause::MissingExecution,
        ))
    }))
    .await;
    assert_eq!(shard, None);
    assert!(terminal.is::<crate::KernelRejected>());
    let (shard, obsolete) = send(Some(|| Ok(OutboundDeliveryOutcome::Obsolete))).await;
    assert_eq!(shard, None);
    assert!(obsolete.is::<RecoveryError>());
    // The owner has done it. Only this node can't see it yet.
    let (shard, _) = send(Some(|| {
        Ok(OutboundDeliveryOutcome::Applied {
            run_id: RunId::new(),
            seq: tokeira_types::TransitionSeq(1),
        })
    }))
    .await;
    assert_eq!(shard, None);
}
