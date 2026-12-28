//! Exercise the embedded host's wait and cancellation with the real claim task,
//! a controlled row and the embedded service stack over an in-memory repository.

use std::{
    cell::Cell,
    future::{pending, ready},
    sync::{Arc, atomic::Ordering},
};

use time::OffsetDateTime;
use tokeira_proto::workflowservice::workflow_service_client::WorkflowServiceClient;
use tokeira_storage::{
    InMemoryStore, LeaseRepository,
    dsql::{
        ControlLeaseAcquireOutcome, ControlLeaseClusterIdentity, EMBEDDED_OWNER,
        OwnershipAdmissionGate, OwnershipAdmissionState,
    },
};
use tokeira_types::ShardId;
use tokio::sync::oneshot;
use tokio_util::sync::CancellationToken;

use super::*;
use crate::{
    ConstructedStack, EmbeddedOwnership, Engine, EngineStartupReport,
    alone::{Part, ShardTake, ShardTakes, tests::Log},
    deadline_after_quiescence, embedded_engine, finish_embedded_start,
    membership_stop_tests::SHARDS,
    node_claim::test_row::TestRow,
    peer::delivery_harness::{Repository, TakeCall},
    run_take_over,
    start_order_tests::{
        self, Node, Stores, standalone_config, start_workflow_in, until_answering,
    },
};

fn successor() -> AloneStart {
    AloneStart::embedded_successor(
        CancellationToken::new(),
        ControlLeaseClusterIdentity {
            cluster_id: "cluster".into(),
            cluster_arn: "arn".into(),
        },
    )
}

fn hold(row: &TestRow, start: &AloneStart) -> EmbeddedOwnership {
    let gate = OwnershipAdmissionGate::new(OwnershipAdmissionState::Open);
    let claim = row.for_start(&gate, Some(start), None);
    EmbeddedOwnership { claim, gate }
}

#[tokio::test(start_paused = true)]
async fn a_take_over_waits_for_the_old_engine() {
    let start = successor();
    start.enter(Part::Claim);
    let release = Instant::now() + Duration::from_secs(3600);
    let mut first = true;
    let claim = until_free(
        &start,
        |_, _| ready(Ok(false)),
        || {
            ready(if std::mem::take(&mut first) {
                Err(anyhow!("failed look"))
            } else if Instant::now() < release {
                Ok(ClaimsLook::Held {
                    claim_name: EMBEDDED_OWNER,
                    owner_id: "old".into(),
                    holder_release: None,
                    expires_at: OffsetDateTime::UNIX_EPOCH,
                })
            } else {
                Ok(ClaimsLook::Free)
            })
        },
        |_| {
            assert!(Instant::now() >= release);
            ready(Ok((
                Attempt::Acquired {
                    quiescence_deadline: None,
                },
                Some("new"),
            )))
        },
        |_| ready(()),
    )
    .await
    .unwrap();
    assert_eq!(claim, Some("new"));
    assert!(release.elapsed() < SUCCESSOR_LOOK_INTERVAL);
}

/// How an embedded wait for a free claim ends if its attempts are answered so,
/// after one look, and the claims that it gave back. `sent` says whether an
/// attempt that fails had sent its commit.
async fn answered<const N: usize>(
    stopped_during_the_first: bool,
    sent: bool,
    answers: [Result<&'static str>; N],
) -> (Result<Option<&'static str>>, Vec<&'static str>) {
    let start = successor();
    let mut answers = answers.into_iter();
    let mut looks = 0;
    let mut given_back = Vec::new();
    let ended = until_free(
        &start,
        |_, _| ready(Ok(false)),
        || {
            looks += 1;
            assert_eq!(looks, 1, "another look would let the claim expire first");
            ready(Ok(ClaimsLook::Free))
        },
        |_| {
            if stopped_during_the_first {
                start.stop().cancel();
            }
            let taken = answers.next().expect("one attempt too many");
            let unanswered = sent && taken.is_err();
            start.attempted(unanswered.then_some(ControlLeaseAcquireOutcome::Clean));
            let attempt = Attempt::Acquired {
                quiescence_deadline: None,
            };
            ready(taken.map(|claim| (attempt, Some(claim))))
        },
        |claim| {
            given_back.push(claim);
            ready(())
        },
    )
    .await;
    assert!(answers.next().is_none(), "one attempt too few");
    (ended, given_back)
}

/// The first may have taken the claim, which nobody would then hold.
#[tokio::test(start_paused = true)]
async fn an_embedded_take_without_an_answer_is_tried_once_more() {
    let lost = || Err(anyhow!("no answer"));

    // A waiting host gets a second one also if the first had no connection.
    for sent in [false, true] {
        let (ended, given_back) = answered(false, sent, [lost(), Ok("claim")]).await;
        assert_eq!((ended.unwrap(), given_back.len()), (Some("claim"), 0));
    }

    let (ended, given_back) = answered(true, true, [lost(), Ok("claim")]).await;
    assert_eq!((ended.unwrap(), given_back), (None, vec!["claim"]));

    let (ended, _) = answered(false, true, [lost(), Err(anyhow!("none again"))]).await;
    assert_eq!(ended.unwrap_err().to_string(), "none again");

    let (ended, _) = answered(true, true, [lost(), lost()]).await;
    assert_eq!(ended.unwrap(), None);
}

/// A second take could only make a claim that nobody wants. If its release were
/// lost too, the next engine would wait six minutes for it.
#[tokio::test(start_paused = true)]
async fn a_stopped_take_over_takes_nothing_new() {
    let (ended, _) = answered(true, false, [Err(anyhow!("no connection"))]).await;
    assert_eq!(ended.unwrap(), None);
}

#[tokio::test(start_paused = true)]
async fn an_embedded_take_that_can_never_succeed_is_not_tried_again() {
    let mismatch = ControlLeaseError::ClusterIdentityMismatch;
    let (ended, _) = answered(false, true, [Err(mismatch.into())]).await;
    assert!(is_final(&ended.unwrap_err()));
}

/// Each with its reason, and none with the database's own words. The host hears
/// only of the second, and of neither once it has stopped waiting.
#[tokio::test(start_paused = true)]
async fn the_log_has_both_failures_of_an_embedded_take() {
    let secret = "password=fake-password-canary";
    let lost = |step: &'static str| {
        let error = ControlLeaseError::Database(sqlx::Error::Protocol(secret.to_owned()));
        Err(anyhow::Error::new(error).context(step))
    };
    for (stopped, sent) in [(false, false), (false, true), (true, true)] {
        let log = Log::start();
        let _ = answered(stopped, sent, [lost("the first"), lost("the second")]).await;
        let told = log.lines_with(" WARN ");
        assert_eq!(told.len(), 2, "{told:?}");
        for (line, step) in told.iter().zip(["the first", "the second"]) {
            let reason = "control lease database operation failed (SQLSTATE unknown)";
            assert!(line.contains(&format!("{step}: {reason}")), "{line}");
            assert!(!line.contains("canary"), "{line}");
        }
        assert_eq!(told[1].contains("has to expire"), sent, "{}", told[1]);
    }
    let log = Log::start();
    let _ = answered(true, false, [lost("the only one")]).await;
    assert_eq!(log.lines_with("the only one: ").len(), 1);
}

/// The old server can take its claim back while the first take hangs.
#[tokio::test(start_paused = true)]
async fn an_embedded_take_that_finds_a_new_holder_goes_on_waiting() {
    let start = successor();
    let released = Instant::now() + Duration::from_secs(3600);
    let back = Cell::new(false);
    let mut attempts = 0;
    let claim = until_free(
        &start,
        |_, _| ready(Ok(false)),
        || {
            ready(Ok(if back.get() && Instant::now() < released {
                ClaimsLook::Held {
                    claim_name: EMBEDDED_OWNER,
                    owner_id: "old".into(),
                    holder_release: None,
                    expires_at: OffsetDateTime::UNIX_EPOCH,
                }
            } else {
                ClaimsLook::Free
            }))
        },
        |_| {
            attempts += 1;
            ready(match attempts {
                1 => {
                    start.attempted(Some(ControlLeaseAcquireOutcome::Clean));
                    Err(anyhow!("no answer"))
                }
                2 => {
                    back.set(true);
                    let holder = Attempt::Busy {
                        owner_id: "old".into(),
                        expires_at: OffsetDateTime::UNIX_EPOCH,
                    };
                    Ok((holder, None))
                }
                _ => {
                    assert!(Instant::now() >= released);
                    let taken = Attempt::Acquired {
                        quiescence_deadline: None,
                    };
                    Ok((taken, Some("new")))
                }
            })
        },
        |_| ready(()),
    )
    .await;
    assert_eq!((claim.unwrap(), attempts), (Some("new"), 3));
    assert!(released.elapsed() < SUCCESSOR_LOOK_INTERVAL);
}

/// Without a confirmed release the claim that a further wait would find held
/// could be this engine's own, and last six minutes.
#[tokio::test(start_paused = true)]
async fn an_unconfirmed_release_ends_the_call_although_a_server_has_the_cluster() {
    let start = successor();
    let row = TestRow::unreachable();
    let mut taken = false;
    let result = build_in_turn(
        Some(&start),
        || ready(Ok(())),
        || {
            assert!(!std::mem::replace(&mut taken, true), "back to the wait");
            let gate = OwnershipAdmissionGate::new(OwnershipAdmissionState::Open);
            ready(Ok((row.claim(&gate), ())))
        },
        |claim, ()| {
            let held = EmbeddedEngineStartError::OwnerLeaseHeld {
                owner_id: "server".to_owned(),
                expires_at: OffsetDateTime::UNIX_EPOCH.into(),
            };
            ready((claim, Err::<(), _>(anyhow::Error::new(held))))
        },
    )
    .await;
    assert_eq!(other_holder(&result.unwrap_err()), Some("server"));
    assert!(row.events().is_empty());
}

/// Recording may have been the step under way, so only the host can say
/// whether the earlier release may start again.
#[tokio::test(start_paused = true)]
async fn a_lost_claim_ends_the_call() {
    let start = successor();
    let row = TestRow::default();
    let mut taken = false;
    let result = build_in_turn(
        Some(&start),
        || ready(Ok(())),
        || {
            assert!(!std::mem::replace(&mut taken, true), "back to the wait");
            let gate = OwnershipAdmissionGate::new(OwnershipAdmissionState::Open);
            let claim = row.claim(&gate);
            row.give_away();
            ready(Ok((claim, ())))
        },
        |mut claim, ()| {
            let stop = start.stop().clone();
            async move {
                let result = crate::start_stop::build_under_claim(&mut claim, &stop, |_| {
                    pending::<Result<()>>()
                })
                .await;
                (claim, result)
            }
        },
    )
    .await;
    assert_eq!(result.unwrap_err().downcast_ref(), Some(&Loss::Fenced));
}

const QUIESCENCE: Duration = Duration::from_secs(300);

#[tokio::test(start_paused = true)]
async fn the_hosts_limit_begins_after_the_five_minutes() {
    let start = successor();
    let row = TestRow::default();
    let gate = OwnershipAdmissionGate::new(OwnershipAdmissionState::Open);
    let quiet = Instant::now() + QUIESCENCE;
    let mut claim = row.for_start(&gate, Some(&start), Some(quiet.into_std()));
    let budget = Duration::from_secs(60);
    let deadline = deadline_after_quiescence(&mut claim, start.stop(), budget)
        .await
        .unwrap();
    assert!(deadline >= (quiet + budget).into_std());
    assert!(deadline < (quiet + budget + Duration::from_secs(1)).into_std());
    claim.shut_down().await.unwrap();
    assert_eq!(row.events(), ["release"]);
}

/// A release would let the next engine serve while a statement of the owner
/// before this one can still commit.
#[tokio::test(start_paused = true)]
async fn a_call_dropped_during_the_five_minutes_leaves_its_claim_to_expire() {
    let start = successor();
    let row = TestRow::default();
    let began = Instant::now();
    let (closed, done) = oneshot::channel();
    let work = {
        let (row, start) = (row.clone(), start.clone());
        async move {
            let quiet = Some((began + QUIESCENCE).into_std());
            let gate = OwnershipAdmissionGate::new(OwnershipAdmissionState::Open);
            let built = build_in_turn(
                Some(&start),
                || ready(Ok(())),
                || ready(Ok((row.for_start(&gate, Some(&start), quiet), ()))),
                |mut claim, ()| {
                    let stop = start.stop().clone();
                    async move {
                        let waited =
                            deadline_after_quiescence(&mut claim, &stop, Duration::from_secs(60))
                                .await;
                        (claim, waited)
                    }
                },
            )
            .await;
            let error = built.unwrap_err();
            closed.send(error.is::<StoppedDuringStart>()).unwrap();
            Err(EmbeddedEngineStartError::Phase {
                phase: crate::EmbeddedStartupPhase::Ownership,
            })
        }
    };
    let mut waiting = Box::pin(run_take_over(start.clone(), work));
    let minute = tokio::time::timeout(Duration::from_secs(60), &mut waiting);
    assert!(minute.await.is_err(), "still waiting for the last owner");
    drop(waiting);
    assert!(done.await.unwrap(), "the wait ends with the call");
    assert!(began.elapsed() < Duration::from_secs(61));
    assert!(row.events().is_empty());
    assert!(row.attempts_since(began).is_empty());
}

#[tokio::test(start_paused = true)]
async fn a_failure_before_the_recording_leaves_the_way_back() {
    let row = TestRow::default();
    let start = successor();
    let repo = start_order_tests::repository();
    let addr = "127.0.0.1:0".parse().unwrap();
    let result = build_in_turn(
        Some(&start),
        || ready(Ok(())),
        || {
            ready(Ok((
                row.claim(&OwnershipAdmissionGate::new(OwnershipAdmissionState::Open)),
                (),
            )))
        },
        |claim, ()| {
            let repo = repo.clone();
            async move {
                let result = start_order_tests::start(
                    Node::Embedded,
                    addr,
                    standalone_config(addr),
                    repo,
                    start_order_tests::unserviceable().await,
                )
                .await;
                (claim, result)
            }
        },
    )
    .await;
    assert!(format!("{:#}", result.unwrap_err()).contains("root component data is missing"));
    assert_eq!(row.events(), ["release"]);
    assert_eq!(repo.preparations.load(Ordering::SeqCst), 0);
    assert!(repo.list_bundle_leases().await.unwrap().is_empty());
}

#[tokio::test(start_paused = true)]
async fn only_another_claim_at_recording_sends_the_host_back_to_wait() {
    let start = successor();
    let first = TestRow::default();
    let second = TestRow::default();
    let mut rows = [&first, &second].into_iter().enumerate();
    let result = build_in_turn(
        Some(&start),
        || ready(Ok(())),
        || {
            let (attempt, row) = rows.next().expect("a store failure must reach the host");
            if attempt == 1 {
                assert_eq!(first.events(), ["release"]);
            }
            ready(Ok((
                row.claim(&OwnershipAdmissionGate::new(OwnershipAdmissionState::Open)),
                attempt,
            )))
        },
        |claim, attempt| {
            let error = if attempt == 0 {
                EmbeddedEngineStartError::OwnerLeaseHeld {
                    owner_id: "other".to_owned(),
                    expires_at: OffsetDateTime::UNIX_EPOCH.into(),
                }
                .into()
            } else {
                anyhow::Error::new(tokeira_storage::StorageClosed)
            };
            ready((claim, Err::<(), _>(error)))
        },
    )
    .await;
    assert!(result.unwrap_err().is::<tokeira_storage::StorageClosed>());
    assert_eq!(second.events(), ["release"]);
}

#[tokio::test(start_paused = true)]
async fn a_host_learns_of_a_request_once_it_counts() {
    let log = Log::start();
    let row = TestRow::default();
    let start = successor();
    start.recorded(1);
    let mut engine = Engine::start().await.unwrap();
    engine.shutdown_coordinator.as_mut().unwrap().ownership = Some(hold(&row, &start));
    row.request(Some("early"));
    assert!(
        tokio::time::timeout(Duration::from_secs(25), engine.handover_requested())
            .await
            .is_err()
    );
    let mut takes = ShardTakes::all_waiting(1);
    takes.set(ShardId(0), ShardTake::Recovered);
    start.publish(takes);
    row.request(Some("next"));
    assert_eq!(engine.handover_requested().await, "next");
    tokio::time::advance(Duration::from_secs(21)).await;
    tokio::task::yield_now().await;
    assert_eq!(log.lines_with("asks this engine to hand over").len(), 1);
    row.request(Some("another"));
    tokio::time::advance(Duration::from_secs(21)).await;
    tokio::task::yield_now().await;
    assert_eq!(
        log.lines_with("another asks this engine to hand over; call shutdown to let it")
            .len(),
        1
    );
    assert_eq!(engine.handover_requested().await, "another");
    assert!(!engine.endpoint().is_shutdown());
    engine.shutdown().await.unwrap();
    assert_eq!(row.events(), ["release"]);
}

#[tokio::test(start_paused = true)]
async fn every_listener_gets_a_request_and_a_cancelled_one_takes_none_away() {
    let row = TestRow::default();
    let start = successor();
    start.recorded(1);
    let mut takes = ShardTakes::all_waiting(1);
    takes.set(ShardId(0), ShardTake::Recovered);
    start.publish(takes);
    let mut engine = Engine::start().await.unwrap();
    engine.shutdown_coordinator.as_mut().unwrap().ownership = Some(hold(&row, &start));

    // One that has begun to listen, and is dropped once the request is there.
    let mut cancelled = Box::pin(engine.handover_requested());
    std::future::poll_fn(|cx| {
        assert!(cancelled.as_mut().poll(cx).is_pending());
        std::task::Poll::Ready(())
    })
    .await;
    row.request(Some("next"));
    let both = async { tokio::join!(engine.handover_requested(), engine.handover_requested()) };
    let both = tokio::time::timeout(Duration::from_secs(60), both).await;
    let (one, other) = both.expect("by the next renewal");
    assert_eq!([one, other], ["next", "next"]);
    drop(cancelled);

    // Until something else happens, whoever asks again gets it at once.
    let again = tokio::time::timeout(Duration::from_millis(1), engine.handover_requested());
    assert_eq!(again.await.expect("without a wait"), "next");
    engine.shutdown().await.unwrap();
}

async fn build(
    start: &AloneStart,
    row: &TestRow,
    repo: Arc<Repository<InMemoryStore>>,
) -> Result<Engine, EmbeddedEngineStartError> {
    let addr = "127.0.0.1:0".parse().unwrap();
    let gate = OwnershipAdmissionGate::new(OwnershipAdmissionState::Open);
    let (claim, stack) = build_in_turn(
        Some(start),
        || ready(Ok(())),
        || ready(Ok((row.for_start(&gate, Some(start), None), ()))),
        |claim, ()| {
            let repo = repo.clone();
            async move {
                let built = start_order_tests::build_with(
                    Node::Embedded,
                    addr,
                    standalone_config(addr),
                    repo,
                    Stores::default(),
                    start.clone(),
                )
                .await
                .unwrap();
                let ConstructedStack::Embedded(mut stack) = built else {
                    panic!("embedded stack")
                };
                let result = finish_embedded_start(
                    &mut stack,
                    &claim,
                    StdInstant::now() + Duration::from_secs(60),
                )
                .await;
                (claim, result.map(|()| stack).map_err(anyhow::Error::new))
            }
        },
    )
    .await
    .map_err(crate::chasm_extensions::embedded_stack_error)?;
    Ok(embedded_engine(
        stack,
        EmbeddedOwnership { claim, gate },
        None,
        EngineStartupReport::in_memory(),
    ))
}

#[tokio::test]
async fn a_take_over_returns_before_its_shards_answer() {
    let start = successor();
    let row = TestRow::default();
    let repo = start_order_tests::repository();
    let shard = ShardId(3);
    let resume = repo.hold_takes(TakeCall::Recover, shard);
    let engine = tokio::time::timeout(Duration::from_secs(10), build(&start, &row, repo.clone()))
        .await
        .expect("no wait for the held shard")
        .unwrap();
    assert_eq!(repo.preparations.load(Ordering::SeqCst), 1);
    let mut client = WorkflowServiceClient::new(engine.endpoint().service.routes().await);
    let status = start_workflow_in(&mut client, shard, SHARDS)
        .await
        .unwrap_err();
    assert_eq!(status.code(), tonic::Code::Unavailable);
    resume.send_replace(true);
    until_answering(&start, SHARDS).await;
    start_workflow_in(&mut client, shard, SHARDS).await.unwrap();
    engine.shutdown().await.unwrap();
    assert_eq!(row.events(), ["release"]);
}

#[tokio::test]
async fn a_dropped_take_over_releases_what_it_took() {
    for at in ["look", "take", "build", "record", "delivery"] {
        let start = successor();
        let row = TestRow::default();
        let repo = start_order_tests::repository();
        let (entered, reached) = oneshot::channel();
        let (resume, paused) = oneshot::channel();
        let recording = (at == "record").then(|| repo.pause_preparation());
        let work = {
            let (row, start, repo) = (row.clone(), start.clone(), repo.clone());
            async move {
                if matches!(at, "look" | "take") {
                    let mut entered = Some(entered);
                    let mut looking = (at == "look").then(|| entered.take().unwrap());
                    let mut paused = Some(paused);
                    let taken = until_free(
                        &start,
                        |_, _| ready(Ok(false)),
                        || {
                            let entered = looking.take();
                            async move {
                                if let Some(entered) = entered {
                                    entered.send(()).unwrap();
                                    pending::<()>().await;
                                }
                                Ok(ClaimsLook::Free)
                            }
                        },
                        |_| {
                            let (entered, paused) =
                                (entered.take().unwrap(), paused.take().unwrap());
                            let row = row.clone();
                            async move {
                                entered.send(()).unwrap();
                                paused.await.unwrap();
                                let gate =
                                    OwnershipAdmissionGate::new(OwnershipAdmissionState::Open);
                                Ok((
                                    Attempt::Acquired {
                                        quiescence_deadline: None,
                                    },
                                    Some(row.claim(&gate)),
                                ))
                            }
                        },
                        |claim| async move {
                            claim.shut_down().await.unwrap();
                        },
                    )
                    .await
                    .unwrap();
                    assert!(taken.is_none());
                    row.note("closed");
                    return Err(EmbeddedEngineStartError::Phase {
                        phase: crate::EmbeddedStartupPhase::Ownership,
                    });
                }
                if at == "build" {
                    let gate = OwnershipAdmissionGate::new(OwnershipAdmissionState::Open);
                    let mut claim = row.claim(&gate);
                    let result =
                        crate::start_stop::build_under_claim(&mut claim, start.stop(), |_| async {
                            entered.send(()).unwrap();
                            pending::<Result<()>>().await
                        })
                        .await;
                    assert!(result.is_err());
                    row.note("closed");
                    return Err(EmbeddedEngineStartError::Phase {
                        phase: crate::EmbeddedStartupPhase::RuntimeRestore,
                    });
                }
                let engine = build(&start, &row, repo).await?;
                if at == "delivery" {
                    entered.send(()).unwrap();
                }
                Ok(engine)
            }
        };
        let mut waiting = Box::pin(run_take_over(start.clone(), work));
        // Poll once. Even when the task has finished and woken its host
        // the handle still owns the result until the next poll.
        std::future::poll_fn(|cx| {
            assert!(waiting.as_mut().poll(cx).is_pending());
            std::task::Poll::Ready(())
        })
        .await;
        let resume_record = if let Some((asked, go_on)) = recording {
            asked.await.unwrap();
            Some(go_on)
        } else {
            reached.await.unwrap();
            None
        };
        drop(waiting);
        assert!(start.stop().is_cancelled());
        if at == "take" {
            resume.send(()).unwrap();
        }
        if let Some(go_on) = resume_record {
            assert!(row.events().is_empty());
            go_on.send(()).expect("recording still owned by the start");
        }
        let expected = match at {
            "look" => vec!["closed"],
            "take" | "build" => vec!["release", "closed"],
            _ => vec!["release"],
        };
        tokio::time::timeout(Duration::from_secs(10), async {
            while row.events().len() < expected.len() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("drop at {at}: {:?}", row.events()));
        assert_eq!(row.events(), expected, "{at}");
        assert!(
            repo.list_bundle_leases()
                .await
                .unwrap()
                .iter()
                .all(|lease| lease.is_free())
        );
    }
}
