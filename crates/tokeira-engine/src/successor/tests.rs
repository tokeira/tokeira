//! A successor's wait on a paused clock. The test answers its looks and attempts.

use std::{
    cell::{Cell, RefCell},
    future::ready,
    sync::{Arc, Mutex},
};

use time::OffsetDateTime;
use tokeira_edge::SHARD_UNAVAILABLE;
use tokeira_observability::ReadinessStatus;
use tokeira_proto::workflowservice::workflow_service_client::WorkflowServiceClient;
use tokeira_runtime::RuntimeShutdownHandle;
use tokeira_storage::{
    StorageClosed,
    dsql::{
        ControlLeaseAcquireOutcome, DsqlConnectionDirector, EMBEDDED_OWNER, OwnershipAdmissionGate,
        OwnershipAdmissionState, TOKEIRAD_OWNER,
    },
};
use tokeira_types::ShardId;
use tokio::sync::{Notify, watch};
use tokio_util::sync::CancellationToken;
use tonic::Code;

use super::*;
use crate::{
    ConstructedStack,
    alone::{Part, Stage, tests::Log},
    membership_stop_tests::SHARDS,
    node_claim::{Phase, test_row::TestRow},
    node_stop::NodeStorage,
    observability::TokeiradReadiness,
    server_stop::REQUEST_DRAIN_TIMEOUT,
    stand_in::tests::{call_until_answered, system_info},
    start_order_tests::{
        self, Node, Stores, WaitingWorkers, standalone_config, start_with, start_workflow_in,
        until_answering,
    },
};

const DAY: Duration = Duration::from_secs(24 * 60 * 60);
const EXPIRY: OffsetDateTime = time::macros::datetime!(2030-01-02 03:04:05 UTC);

type Attempted = Result<(Attempt, Option<&'static str>)>;

async fn never_ask(_: &'static str, owner: String) -> Result<bool> {
    panic!("unexpected request to {owner}")
}

fn held(owner: &str) -> Result<ClaimsLook> {
    held_by(owner, None)
}

fn held_by(owner: &str, release: Option<&str>) -> Result<ClaimsLook> {
    Ok(ClaimsLook::Held {
        claim_name: TOKEIRAD_OWNER,
        owner_id: owner.to_owned(),
        holder_release: release.map(str::to_owned),
        expires_at: EXPIRY,
    })
}

fn took() -> Attempted {
    let quiescence_deadline = None;
    Ok((
        Attempt::Acquired {
            quiescence_deadline,
        },
        Some("the claim"),
    ))
}

fn busy() -> Attempted {
    let holder = Attempt::Busy {
        owner_id: "tokeirad-quicker".to_owned(),
        expires_at: EXPIRY,
    };
    Ok((holder, None))
}

async fn nothing_to_give_back(claim: &'static str) {
    unreachable!("{claim} was given back");
}

/// What the wait has logged, without the time and the module.
fn told(log: &Log) -> Vec<String> {
    let module = " tokeira_engine::successor: ";
    log.lines_with(module)
        .iter()
        .map(|line| line.split_once(module).expect("the module").1.to_owned())
        .collect()
}

#[test]
fn release_numbers_compare_as_numbers() {
    assert!(older_release("1.9.0", "1.10.0"));
    assert!(older_release("1.99.99", "2.0.0"));
    assert!(older_release("1.0.9", "1.0.10"));
    assert!(!older_release("1.10.0", "1.9.0"));
    assert!(!older_release("1.32.0", "1.32.0"));
    for bad in ["", "1.32", "1.32.0-dev", "1.2.3.4", "1..3", "+1.2.3"] {
        assert!(!older_release(bad, "2.0.0"));
        assert!(!older_release("0.1.0", bad));
    }
}

const OLDER: Option<&str> = Some("0.0.0");

#[tokio::test(start_paused = true)]
async fn a_second_wait_asks_its_own_first_holder() {
    let start = AloneStart::default();
    let requests = RefCell::new(Vec::new());
    let steps = Steps::default();
    let turns = Cell::new(0);
    let take = || async {
        let turn = turns.get() + 1;
        turns.set(turn);
        let first = if turn == 1 { "first" } else { "next" };
        let holder = || {
            let mut look = held_by(first, OLDER)?;
            if turn == 2
                && let ClaimsLook::Held { claim_name, .. } = &mut look
            {
                *claim_name = EMBEDDED_OWNER;
            }
            Ok(look)
        };
        let mut looks = [
            holder(),
            held_by("replacement", OLDER),
            holder(),
            Ok(ClaimsLook::Free),
        ]
        .into_iter();
        until_free(
            &start,
            |name, owner| {
                requests.borrow_mut().push((name, owner));
                ready(Ok(true))
            },
            || ready(looks.next().unwrap()),
            |_| ready(took()),
            nothing_to_give_back,
        )
        .await?;
        let phase = if turn == 1 {
            Phase::Lost(Loss::Fenced)
        } else {
            Phase::Serving
        };
        Ok((claim_in(&steps, turn, phase), turn))
    };
    build_in_turn(
        Some(&start),
        || ready(Ok(())),
        take,
        |claim, turn| {
            let built = if turn == 1 {
                Err(Loss::Fenced.into())
            } else {
                Ok(())
            };
            ready((claim, built))
        },
    )
    .await
    .unwrap();
    assert_eq!(
        *requests.borrow(),
        [
            (TOKEIRAD_OWNER, "first"),
            (TOKEIRAD_OWNER, "first"),
            (EMBEDDED_OWNER, "next"),
            (EMBEDDED_OWNER, "next")
        ]
        .map(|(claim, owner)| (claim, owner.to_owned()))
    );
}

#[tokio::test(start_paused = true)]
async fn a_successor_asks_only_the_older_holder_it_found() {
    let start = AloneStart::default();
    for initial in [
        held_by("equal", Some(tokeira_build_info::TOKEIRA_VERSION)),
        held_by("newer", Some("99.0.0")),
        held_by("unknown", None),
        held_by("invalid", Some("0.0")),
        held_by(start.owner(), OLDER),
        Ok(ClaimsLook::Free),
    ] {
        let lost_race = Cell::new(matches!(initial, Ok(ClaimsLook::Free)));
        let mut looks = [initial, held_by("another", OLDER), Ok(ClaimsLook::Free)].into_iter();
        until_free(
            &start,
            never_ask,
            || ready(looks.next().unwrap()),
            |_| {
                ready(if lost_race.replace(false) {
                    busy()
                } else {
                    took()
                })
            },
            nothing_to_give_back,
        )
        .await
        .unwrap();
    }
}

#[tokio::test(start_paused = true)]
async fn a_request_is_repeated_every_five_seconds() {
    let log = Log::start();
    let start = AloneStart::default();
    let began = Instant::now();
    let mut requests = Vec::new();
    let mut looks = 0;
    until_free(
        &start,
        |_, _| {
            requests.push(began.elapsed());
            ready(Ok(true))
        },
        || {
            looks += 1;
            ready(if began.elapsed() <= Duration::from_secs(60) {
                held_by("first", OLDER)
            } else {
                Ok(ClaimsLook::Free)
            })
        },
        |_| ready(took()),
        nothing_to_give_back,
    )
    .await
    .unwrap();
    assert_eq!(
        requests,
        (0..=12)
            .map(|n| Duration::from_secs(n * 5))
            .collect::<Vec<_>>()
    );
    assert_eq!(looks, 242);
    assert!(
        told(&log)
            .iter()
            .any(|line| line.contains("asked first of release 0.0.0 to hand over"))
    );
}

#[tokio::test(start_paused = true)]
async fn a_slow_request_keeps_running_during_the_next_look() {
    let log = Log::start();
    let start = AloneStart::default();
    let looking = Notify::new();
    let written = Notify::new();
    let looks = Cell::new(0);
    let began = Instant::now();
    until_free(
        &start,
        |_, _| async {
            looking.notified().await;
            written.notify_one();
            Ok(true)
        },
        || async {
            looks.set(looks.get() + 1);
            match looks.get() {
                1 => held_by("first", OLDER),
                2 => {
                    looking.notify_one();
                    written.notified().await;
                    held_by("first", OLDER)
                }
                _ => Ok(ClaimsLook::Free),
            }
        },
        |_| ready(took()),
        nothing_to_give_back,
    )
    .await
    .unwrap();
    assert_eq!(began.elapsed(), 2 * SUCCESSOR_LOOK_INTERVAL);
    assert!(
        told(&log)
            .iter()
            .any(|line| line.contains("asked first of release 0.0.0 to hand over"))
    );
}

#[tokio::test(start_paused = true)]
async fn a_request_begins_only_when_the_successor_is_prepared() {
    let start = AloneStart::default();
    let preparing = Notify::new();
    let prepared = Notify::new();
    let asked = Cell::new(false);
    let steps = Steps::default();
    let building = build_in_turn(
        Some(&start),
        || async {
            preparing.notify_one();
            prepared.notified().await;
            Ok(())
        },
        || async {
            let mut looks = [held_by("first", OLDER), Ok(ClaimsLook::Free)].into_iter();
            until_free(
                &start,
                |_, _| {
                    asked.set(true);
                    ready(Ok(true))
                },
                || ready(looks.next().unwrap()),
                |_| ready(took()),
                nothing_to_give_back,
            )
            .await?;
            Ok((claim(&steps, 1), ()))
        },
        |claim, ()| ready((claim, Ok(()))),
    );
    let finish = async {
        preparing.notified().await;
        assert!(!asked.get());
        prepared.notify_one();
    };
    tokio::join!(building, finish).0.unwrap();
    assert!(asked.get());
}

#[tokio::test(start_paused = true)]
async fn a_successor_waits_for_a_day() {
    let start = AloneStart::default();
    start.enter(Part::Claim);
    let released = Instant::now() + DAY + Duration::from_millis(1);
    let attempts = Cell::new(0);
    let claim = until_free(
        &start,
        never_ask,
        || {
            let free = Instant::now() >= released;
            ready(if free {
                Ok(ClaimsLook::Free)
            } else {
                held("tokeirad-old")
            })
        },
        |_| {
            attempts.set(attempts.get() + 1);
            ready(took())
        },
        nothing_to_give_back,
    )
    .await
    .expect("nothing failed");
    assert_eq!(claim, Some("the claim"));
    assert_eq!(attempts.get(), 1);
    assert!(released.elapsed() < SUCCESSOR_LOOK_INTERVAL);
    assert_eq!(start.noticed_ms(), Some(250));
    assert_eq!(
        *start.watch().borrow(),
        Stage::WaitsForHolder {
            claim: TOKEIRAD_OWNER,
            owner: "tokeirad-old".to_owned(),
        }
    );
}

#[tokio::test(start_paused = true)]
async fn a_successor_logs_the_holder_every_ten_seconds() {
    let log = Log::start();
    let start = AloneStart::default();
    let began = Instant::now();
    let changed = Cell::new(None);
    let waiting = until_free(
        &start,
        never_ask,
        || {
            ready(if began.elapsed() <= Duration::from_secs(60) {
                held("tokeirad-first")
            } else {
                if changed.replace(Some(Instant::now())).is_none() {
                    assert_eq!(told(&log).len(), 7);
                }
                held("tokeirad-second")
            })
        },
        |_| async { unreachable!("the claim is held") },
        nothing_to_give_back,
    );
    let stopping = async {
        tokio::time::sleep(Duration::from_millis(60_300)).await;
        start.stop().cancel();
    };
    let (claim, ()) = tokio::join!(waiting, stopping);
    assert_eq!(claim.expect("a stop is no error"), None);
    let line = |owner: &str| {
        format!("waiting for {owner} to stop claim=\"tokeirad-owner\" expires_at={EXPIRY}")
    };
    let mut expected = vec![line("tokeirad-first"); 7];
    expected.push(line("tokeirad-second"));
    assert_eq!(told(&log), expected);
}

#[tokio::test(start_paused = true)]
async fn a_store_that_fails_doesnt_end_the_wait() {
    let log = Log::start();
    let start = AloneStart::default();
    let began = Instant::now();
    let looks = Cell::new(0);
    let attempts = Cell::new(0);
    let away = |error: &str| Stage::StoreAway {
        error: error.to_owned(),
    };
    let claim = until_free(
        &start,
        never_ask,
        || {
            looks.set(looks.get() + 1);
            if looks.get() == 3 {
                assert_eq!(*start.watch().borrow(), away("connection refused"));
            }
            let look = match looks.get() {
                50 => None,
                n if began.elapsed() < Duration::from_secs(600) => {
                    let cause = ["connection refused", "the token has expired"][n % 2];
                    Some(Err(anyhow!(cause)))
                }
                _ => Some(Ok(ClaimsLook::Free)),
            };
            async move {
                match look {
                    Some(look) => look,
                    None => std::future::pending().await,
                }
            }
        },
        |_| {
            attempts.set(attempts.get() + 1);
            ready(if attempts.get() < 3 {
                Err(anyhow!("an attempt timed out"))
            } else {
                took()
            })
        },
        nothing_to_give_back,
    )
    .await
    .expect("the store came back");
    assert_eq!(claim, Some("the claim"));
    assert_eq!(attempts.get(), 3);
    assert!(began.elapsed() < Duration::from_secs(602));
    // It never saw a holder, so nothing says when that one stopped.
    assert_eq!(start.noticed_ms(), None);
    assert_eq!(*start.watch().borrow(), away("an attempt timed out"));
    start.took(TOKEIRAD_OWNER, None);
    assert_eq!(*start.watch().borrow(), Stage::Working);
    let warned = told(&log);
    for cause in [
        "connection refused",
        "the token has expired",
        "the store didn't answer within 5s",
        "an attempt timed out",
    ] {
        let named = warned.iter().filter(|line| line.contains(cause)).count();
        assert!(named > 0, "{cause}: {warned:#?}");
    }
    // Each of these at once, and one a minute between the third and the last.
    assert_eq!(warned.len(), 4 + 9, "{warned:#?}");
}

#[tokio::test(start_paused = true)]
async fn a_newer_release_ends_the_wait() {
    let start = AloneStart::default();
    let newer = || ControlLeaseError::NewerDataVersion {
        claim_name: TOKEIRAD_OWNER,
        version: 9,
    };
    for (error, says) in [
        (
            newer(),
            "ownership claim tokeirad-owner requires data version 9",
        ),
        (
            ControlLeaseError::ClusterIdentityMismatch,
            "cluster identity does not match",
        ),
    ] {
        let seen = RefCell::new(Some(error));
        let ended = until_free(
            &start,
            never_ask,
            || {
                let error = seen.borrow_mut().take().expect("one look");
                ready(Err(
                    anyhow::Error::new(error).context("failed to look at the claims")
                ))
            },
            |_| async { unreachable!("nothing is worth an attempt") },
            nothing_to_give_back,
        );
        let error = format!("{:#}", ended.await.expect_err("waiting changes nothing"));
        assert!(error.contains(says), "{error}");
    }
    // The other release can record its migrations between the look and the take.
    let ended = until_free(
        &start,
        never_ask,
        || ready(Ok(ClaimsLook::Free)),
        |_| ready(Attempted::Err(newer().into())),
        nothing_to_give_back,
    );
    ended.await.expect_err("waiting changes nothing");
}

#[tokio::test(start_paused = true)]
async fn a_lost_race_goes_on_waiting() {
    let start = AloneStart::default();
    let attempts = RefCell::new(Vec::new());
    let began = Instant::now();
    let claim = until_free(
        &start,
        never_ask,
        || ready(Ok(ClaimsLook::Free)),
        |_| {
            attempts.borrow_mut().push(began.elapsed());
            ready(if attempts.borrow().len() < 3 {
                busy()
            } else {
                took()
            })
        },
        nothing_to_give_back,
    );
    assert_eq!(claim.await.expect("nothing failed"), Some("the claim"));
    assert_eq!(*attempts.borrow(), [0, 250, 500].map(Duration::from_millis));
}

#[tokio::test(start_paused = true)]
async fn a_stop_drops_a_look_and_waits_for_an_attempt() {
    let start = AloneStart::default();
    let began = Instant::now();
    let waiting = until_free(
        &start,
        never_ask,
        std::future::pending::<Result<ClaimsLook>>,
        |_| ready(took()),
        nothing_to_give_back,
    );
    let stopping = async {
        tokio::time::sleep(Duration::from_secs(1)).await;
        start.stop().cancel();
    };
    let (claim, ()) = tokio::join!(waiting, stopping);
    assert_eq!(claim.expect("a stop is no error"), None);
    assert_eq!(began.elapsed(), Duration::from_secs(1));

    let start = AloneStart::default();
    let returned = Cell::new(None);
    let waiting = until_free(
        &start,
        never_ask,
        || ready(Ok(ClaimsLook::Free)),
        |_| async {
            start.stop().cancel();
            tokio::time::sleep(Duration::from_secs(20)).await;
            took()
        },
        |claim| {
            returned.set(Some(claim));
            ready(())
        },
    );
    assert_eq!(waiting.await.expect("a stop is no error"), None);
    assert_eq!(returned.get(), Some("the claim"));
}

/// How the wait of `start` ends if its first take gets no answer: with which
/// claim, which one it gave back, and what it did after that take. The process
/// is told to stop during the step `stopped`: the take, the look after it or the
/// next take. `sent` says whether the first take had sent its commit.
async fn after_a_lost_answer(
    start: &AloneStart,
    stopped: Option<&str>,
    sent: bool,
    second: Attempted,
) -> (
    Option<&'static str>,
    Option<&'static str>,
    Vec<&'static str>,
) {
    let steps = RefCell::new(Vec::new());
    let given_back = Cell::new(None);
    let mut answers = [Err(anyhow!("no answer")), second].into_iter();
    let ended = wait_for_claim(
        start,
        never_ask,
        || {
            let took = steps.borrow().contains(&"take");
            steps.borrow_mut().push("look");
            async move {
                if took && stopped == Some("look") {
                    start.stop().cancel();
                    std::future::pending::<()>().await;
                }
                Ok(ClaimsLook::Free)
            }
        },
        |_| {
            let next = steps.borrow().contains(&"take");
            steps.borrow_mut().push("take");
            if stopped == Some(if next { "next take" } else { "take" }) {
                start.stop().cancel();
            }
            let taken = answers.next().expect("one attempt too many");
            // Another holder's claim says nothing about the take before it.
            if !matches!(taken, Ok((_, None))) {
                let unanswered = sent && taken.is_err();
                start.attempted(unanswered.then_some(ControlLeaseAcquireOutcome::Clean));
            }
            ready(taken)
        },
        |claim| {
            given_back.set(Some(claim));
            ready(())
        },
        || ready(Ok(())),
    )
    .await
    .expect("a stop is no error");
    let mut steps = steps.into_inner();
    let first = steps.iter().position(|step| *step == "take").unwrap();
    (ended, given_back.get(), steps.split_off(first + 1))
}

/// The claim would have to expire, and the next process would wait five more
/// minutes for the writes of one that has written nothing.
#[tokio::test(start_paused = true)]
async fn a_stopped_successor_gives_back_a_claim_taken_without_an_answer() {
    for start in [AloneStart::default as fn() -> AloneStart, returning] {
        for (stopped, looks) in [("take", vec![]), ("look", vec!["look"])] {
            let stopped = Some(stopped);
            let mut takes = looks.clone();
            takes.push("take");
            let ended = after_a_lost_answer(&start(), stopped, true, took()).await;
            assert_eq!(ended, (None, Some("the claim"), takes.clone()));

            let log = Log::start();
            let lost = Err(anyhow!("none again").context("the further take"));
            let ended = after_a_lost_answer(&start(), stopped, true, lost).await;
            assert_eq!(ended, (None, None, takes));
            let last = log.lines_with(" WARN ").pop().expect("it was logged");
            assert!(last.contains("the claim has to expire"), "{last}");
            assert!(last.contains("none again"), "{last}");

            // Without a commit nothing was left, and nobody wants a new claim.
            let ended = after_a_lost_answer(&start(), stopped, false, took()).await;
            assert_eq!(ended, (None, None, looks));
        }

        let ended = after_a_lost_answer(&start(), None, true, took()).await;
        assert_eq!(ended, (Some("the claim"), None, vec!["look", "take"]));
    }
}

/// An embedded engine of 0.9.1 looks only at its own claim, and can come in
/// beside the one that the take left. While it holds the store, that one can't
/// be taken again and released.
#[tokio::test(start_paused = true)]
async fn a_claim_left_beside_another_holder_is_in_the_log() {
    for (stopped, steps) in [
        ("take", vec!["take"]),
        ("look", vec!["look", "take"]),
        ("next take", vec!["look", "take"]),
    ] {
        let log = Log::start();
        let start = AloneStart::default();
        let ended = after_a_lost_answer(&start, Some(stopped), true, busy()).await;
        assert_eq!(ended, (None, None, steps));
        let last = log.lines_with(" WARN ").pop().expect("it was logged");
        assert!(last.contains("the claim has to expire"), "{last}");
    }
}

/// It can have lost its claim in an earlier turn, or got no answer when it gave
/// it up. An operator who is told to stop that holder would stop this process.
#[tokio::test(start_paused = true)]
async fn a_successor_doesnt_ask_for_its_own_stop() {
    let log = Log::start();
    let start = AloneStart::default();
    let looks = Cell::new(0);
    let claim = until_free(
        &start,
        never_ask,
        || {
            looks.set(looks.get() + 1);
            ready(match looks.get() {
                1 => held("tokeirad-old"),
                2 | 3 => held(start.owner()),
                _ => Ok(ClaimsLook::Free),
            })
        },
        |_| ready(took()),
        nothing_to_give_back,
    );
    assert_eq!(claim.await.expect("nothing failed"), Some("the claim"));
    // It doesn't count its own hold as the old process's time.
    assert_eq!(start.noticed_ms(), None);
    let until = EXPIRY + EXPIRED_TAKEOVER_QUIESCENCE;
    let told = told(&log);
    assert_eq!(told.len(), 2, "{told:#?}");
    assert_eq!(
        told[1],
        format!(
            "this process's own last hold ended without a release; waiting until its last \
             transactions must have ended claim=\"tokeirad-owner\" until={until}"
        )
    );

    // Nor does it name another holder while it has the claim and waits it out.
    let claim = TOKEIRAD_OWNER;
    let own = Stage::WaitsOutOwn { claim, until };
    assert_eq!(*start.watch().borrow(), own);
    start.took(claim, Some(until));
    assert_eq!(*start.watch().borrow(), own);
    start.took(claim, None);
    assert_eq!(*start.watch().borrow(), Stage::Working);
    start.released();
    start.took(claim, Some(until));
    assert_eq!(*start.watch().borrow(), Stage::WaitsOut { claim, until });
}

/// A store that is away for more than a minute outlasts the hold. The first look
/// that it answers then finds no holder, and the take only learns that somebody
/// ended without a release.
#[tokio::test(start_paused = true)]
async fn a_successor_knows_its_own_hold_after_it_has_ended() {
    let lost = Phase::Lost(Loss::Unconfirmed);
    // How its first hold ends, whose claim a look finds held after that, and
    // whether the next take has to wait for the process itself.
    for (ended, found, own) in [
        (lost, None, true),
        (Phase::Abandoned, None, true),
        (Phase::Released, None, false),
        (lost, Some(TOKEIRAD_OWNER), false),
        // An embedded engine doesn't touch the other claim.
        (lost, Some(EMBEDDED_OWNER), true),
    ] {
        let start = AloneStart::default();
        let (steps, takes) = (Steps::default(), Cell::new(0));
        let built = build_in_turn(
            Some(&start),
            || ready(Ok(())),
            || async {
                takes.set(takes.get() + 1);
                let again = takes.get() == 2;
                let refused = again.then(|| Err(anyhow!("connection refused")));
                let found = found.filter(|_| again).map(|claim_name| {
                    Ok(ClaimsLook::Held {
                        claim_name,
                        owner_id: "another".to_owned(),
                        holder_release: None,
                        expires_at: EXPIRY,
                    })
                });
                let mut looks = refused
                    .into_iter()
                    .chain(found)
                    .chain([Ok(ClaimsLook::Free)]);
                start.enter(Part::Claim);
                let look = || ready(looks.next().expect("a free claim is taken"));
                let taken = until_free(
                    &start,
                    never_ask,
                    look,
                    |_| ready(took()),
                    nothing_to_give_back,
                );
                assert_eq!(taken.await?, Some("the claim"));
                start.took(TOKEIRAD_OWNER, again.then_some(EXPIRY));
                Ok((claim_in(&steps, takes.get(), ended), ()))
            },
            |claim, ()| {
                let stage = start.watch().borrow().clone();
                let built = match takes.get() {
                    1 => Err(StorageClosed.into()),
                    _ => Ok(stage),
                };
                ready((claim, built))
            },
        );
        let (_claim, stage) = built.await.expect("the second build serves");
        let (claim, until) = (TOKEIRAD_OWNER, EXPIRY);
        let expected = if own {
            Stage::WaitsOutOwn { claim, until }
        } else {
            Stage::WaitsOut { claim, until }
        };
        assert_eq!(stage, expected, "{ended:?}, then {found:?}");
    }
}

type Steps = Arc<Mutex<Vec<String>>>;

fn note(steps: &Steps, step: String) {
    steps.lock().expect("no panic").push(step);
}

/// A claim whose release is noted.
fn claim(steps: &Steps, take: usize) -> NodeClaim {
    claim_in(steps, take, Phase::Serving)
}

/// A claim that is in `phase`, and whose end is noted.
fn claim_in(steps: &Steps, take: usize, phase: Phase) -> NodeClaim {
    let stop = CancellationToken::new();
    let task = tokio::spawn({
        let (stop, steps) = (stop.clone(), steps.clone());
        async move {
            stop.cancelled().await;
            note(&steps, format!("release {take}"));
            match phase {
                Phase::Lost(_) | Phase::Abandoned => phase,
                _ => Phase::Released,
            }
        }
    });
    let gate = OwnershipAdmissionGate::new(OwnershipAdmissionState::Open);
    let (_, phase) = watch::channel(phase);
    NodeClaim::kept_by(task, gate, stop, phase)
}

fn embedded_engine_holds() -> anyhow::Error {
    anyhow::Error::new(EmbeddedEngineStartError::OwnerLeaseHeld {
        owner_id: "embedded-engine".to_owned(),
        expires_at: EXPIRY.into(),
    })
}

/// How a turn of the build ends.
enum Turn {
    /// The claim isn't taken, or is lost before the build begins.
    NotTaken(anyhow::Error),
    /// The process has its claim, and the build ends so.
    Built(Result<&'static str>),
    /// The process has lost its claim, and the build ends so.
    WithoutClaim(anyhow::Error),
}

/// Build in turn, and let each turn end as `turns` says.
async fn build_with(successor: bool, turns: Vec<Turn>) -> (Result<&'static str>, Vec<String>) {
    let start = AloneStart::default();
    let steps = Steps::default();
    let mut turns = (1..).zip(turns);
    let built = build_in_turn(
        successor.then_some(&start),
        || {
            note(&steps, "listen".to_owned());
            ready(Ok(()))
        },
        || {
            let (take, turn) = turns.next().expect("no further turn");
            note(&steps, format!("take {take}"));
            let (phase, built) = match turn {
                Turn::NotTaken(error) => return ready(Err(error)),
                Turn::Built(built) => (Phase::Serving, built),
                Turn::WithoutClaim(error) => (Phase::Lost(Loss::Fenced), Err(error)),
            };
            ready(Ok((claim_in(&steps, take, phase), (take, built))))
        },
        |claim, (take, built): (usize, Result<&'static str>)| {
            note(&steps, format!("build {take}"));
            ready((claim, built))
        },
    )
    .await
    .map(|(_claim, built)| built);
    let steps = steps.lock().expect("no panic").clone();
    (built, steps)
}

#[tokio::test(start_paused = true)]
async fn the_other_claim_sends_a_successor_back_to_waiting() {
    let builds = || {
        vec![
            Turn::Built(Err(embedded_engine_holds().context("the build"))),
            Turn::Built(Err(embedded_engine_holds())),
            Turn::Built(Ok("serving")),
        ]
    };
    let (built, steps) = build_with(true, builds()).await;
    assert_eq!(built.expect("the third build serves"), "serving");
    assert_eq!(
        steps,
        [
            "listen",
            "take 1",
            "build 1",
            "release 1",
            "take 2",
            "build 2",
            "release 2",
            "take 3",
            "build 3"
        ]
    );

    let (built, steps) = build_with(false, builds()).await;
    let error = format!("{:#}", built.expect_err("only a successor waits again"));
    assert!(error.contains("embedded-engine"), "{error}");
    assert_eq!(steps, ["take 1", "build 1", "release 1"]);

    let broken = vec![Turn::Built(Err(anyhow!("a broken build")))];
    let (built, steps) = build_with(true, broken).await;
    built.expect_err("another build would fail as well");
    assert_eq!(steps, ["listen", "take 1", "build 1", "release 1"]);
}

/// The old process has stopped by the time a successor has the claim. If the
/// successor ended as well, nothing would serve the cluster once the store is
/// back.
#[tokio::test(start_paused = true)]
async fn a_lost_claim_or_store_sends_a_successor_back() {
    fn below_context(error: impl Into<anyhow::Error>) -> anyhow::Error {
        error.into().context("a step of the start")
    }
    let turns: [(fn() -> Turn, bool); 6] = [
        (|| Turn::NotTaken(below_context(Loss::Unconfirmed)), false),
        (|| Turn::NotTaken(below_context(StorageClosed)), false),
        (|| Turn::Built(Err(below_context(Loss::Fenced))), true),
        (
            || Turn::Built(Err(below_context(SchemaCompatibilityError::Fenced))),
            true,
        ),
        (|| Turn::Built(Err(below_context(StorageClosed))), true),
        // Without a claim it doesn't matter how the build says so.
        (|| Turn::WithoutClaim(anyhow!("a broken build")), true),
    ];
    for (turn, builds) in turns {
        let log = Log::start();
        let began = Instant::now();
        let again = vec![turn(), turn(), Turn::Built(Ok("serving"))];
        let (built, steps) = build_with(true, again).await;
        assert_eq!(built.expect("the third build serves"), "serving");
        assert_eq!(began.elapsed(), SUCCESSOR_LOOK_INTERVAL * 2);
        let wanted: &[_] = if builds {
            &[
                "listen",
                "take 1",
                "build 1",
                "release 1",
                "take 2",
                "build 2",
                "release 2",
                "take 3",
                "build 3",
            ]
        } else {
            &["listen", "take 1", "take 2", "take 3", "build 3"]
        };
        assert_eq!(steps, wanted);
        // The same cause twice is told once.
        let told = told(&log);
        assert_eq!(told.len(), 1, "{told:#?}");
        assert!(told[0].starts_with("this process lost its claim or the store"));

        let (built, _) = build_with(false, vec![turn()]).await;
        built.expect_err("only a successor begins again");
    }
}

#[tokio::test(start_paused = true)]
async fn a_stop_ends_the_turns_of_a_successor() {
    let start = AloneStart::default();
    let steps = Steps::default();
    let built = build_in_turn(
        Some(&start),
        || ready(Ok(())),
        || ready(Ok((claim(&steps, 1), ()))),
        |claim, ()| {
            start.stop().cancel();
            ready((claim, Err::<(), _>(Loss::Fenced.into())))
        },
    );
    let error = built.await.expect_err("it doesn't take the claim again");
    assert!(error.is::<StoppedDuringStart>(), "{error:#}");
    assert_eq!(*steps.lock().expect("no panic"), ["release 1"]);

    // A claim that is lost while the process stops is no news.
    let log = Log::start();
    let start = AloneStart::default();
    let step = "a step of the build";
    let lost = Phase::Lost(Loss::Unconfirmed);
    let built = build_in_turn(
        Some(&start),
        || ready(Ok(())),
        || ready(Ok((claim_in(&steps, 2, lost), ()))),
        |claim, ()| {
            start.stop().cancel();
            ready((claim, Err::<(), _>(StoppedDuringStart { step }.into())))
        },
    );
    let error = built.await.expect_err("it has been stopped");
    let stopped = error.downcast_ref::<StoppedDuringStart>();
    assert_eq!(stopped, Some(&StoppedDuringStart { step }));
    assert!(told(&log).is_empty(), "{:#?}", told(&log));
}

/// Nobody serves then. An operator has to know what stops this process, and that
/// it goes on trying.
#[tokio::test(start_paused = true)]
async fn a_successor_says_between_its_turns_that_the_store_is_away() {
    let serving = Phase::Serving;
    let turns: [(Phase, anyhow::Error, bool); 6] = [
        (serving, StorageClosed.into(), true),
        (serving, Loss::Unconfirmed.into(), true),
        (
            Phase::Lost(Loss::Unconfirmed),
            anyhow!("a broken build"),
            true,
        ),
        // These are answers of the store: another process has a claim.
        (Phase::Lost(Loss::Fenced), StorageClosed.into(), false),
        (serving, SchemaCompatibilityError::Fenced.into(), false),
        (serving, embedded_engine_holds(), false),
    ];
    for (phase, error, away) in turns {
        let start = AloneStart::default();
        let (steps, seen) = (Steps::default(), RefCell::new(Vec::new()));
        let between = if away {
            Stage::StoreAway {
                error: format!("{error:#}"),
            }
        } else {
            Stage::Working
        };
        let mut error = Some(error);
        let built = build_in_turn(
            Some(&start),
            || ready(Ok(())),
            || {
                start.enter(Part::Claim);
                seen.borrow_mut().push(start.watch().borrow().clone());
                let take = seen.borrow().len();
                let phase = if take == 1 { phase } else { serving };
                ready(Ok((claim_in(&steps, take, phase), ())))
            },
            |claim, ()| {
                start.enter(Part::Build);
                ready((claim, error.take().map_or(Ok(()), Err)))
            },
        );
        built.await.expect("the second build serves");
        assert_eq!(*seen.borrow(), [Stage::Working, between]);
    }
}

/// The next build uses the same connections. What the last one left running
/// would write under the next claim, or beside the next holder. A process that takes
/// its claim back doesn't build again after this failure. But it says that it has been
/// replaced, and closes its connections, only once all of that is over.
#[tokio::test(start_paused = true)]
async fn the_tasks_of_a_build_end_before_its_claim() {
    for (returns, needed, ends) in [
        (false, 20, true),
        (false, 1_000, false),
        (true, 20, true),
        (true, 1_000, false),
    ] {
        let log = Log::start();
        let start = if returns {
            returning()
        } else {
            AloneStart::default()
        };
        let steps = Steps::default();
        let takes = Cell::new(0);
        let built = build_in_turn(
            Some(&start),
            || ready(Ok(())),
            || {
                takes.set(takes.get() + 1);
                ready(Ok((claim(&steps, takes.get()), ())))
            },
            |claim, ()| {
                if takes.get() == 2 {
                    return ready((claim, Ok(())));
                }
                let tasks = [RuntimeShutdownHandle::new(), RuntimeShutdownHandle::new()];
                for tasks in &tasks {
                    let (ending, steps) = (tasks.cancellation_token(), steps.clone());
                    drop(tasks.spawn(async move {
                        ending.cancelled().await;
                        tokio::time::sleep(Duration::from_secs(needed)).await;
                        note(&steps, "a task ends".to_owned());
                        info!("a task ends");
                    }));
                }
                start.builds(tasks);
                ready((claim, Err(embedded_engine_holds())))
            },
        );
        let built = built.await;
        let steps = steps.lock().expect("no panic").clone();
        if ends {
            assert_eq!(steps, ["a task ends", "a task ends", "release 1"]);
            if returns {
                let error = built.expect_err("the engine has the store");
                let holder = error.downcast_ref::<TakenOver>().expect("its name");
                assert_eq!(holder.0, "embedded-engine");
                assert_eq!(takes.get(), 1);
                continue;
            }
            built.expect("the second build serves");
            // The process can be stopped while it waits for them.
            let told = log.lines_with(" tokeira_engine::successor");
            let cause = "an embedded engine took the cluster";
            assert!(told[0].contains(cause), "{told:#?}");
        } else {
            let error = format!("{:#}", built.expect_err("a task is still running"));
            assert!(error.contains("didn't end within 30s"), "{error}");
            assert!(error.contains("embedded-engine"), "{error}");
            assert_eq!(steps, ["release 1"]);
        }
    }
}

/// The old process may be stopped only once this one is ready.
#[tokio::test]
async fn the_successor_listens_before_it_looks_at_the_claim() {
    let start = AloneStart::default();
    let readiness = TokeiradReadiness::new();
    let _telling = readiness.follow_start(&start);
    let (steps, looks) = (Steps::default(), Cell::new(0));
    let look = || async {
        let addr = start.stand_in().expect("it listens").addr();
        let refusal = system_info(addr).await.expect_err("no server yet");
        assert_eq!(refusal.code(), Code::Unavailable);
        assert_eq!(refusal.message(), SHARD_UNAVAILABLE);
        looks.set(looks.get() + 1);
        if looks.get() == 1 {
            return held("tokeirad-old");
        }
        let checks = readiness.registry.check_all().await;
        assert!(checks.iter().all(|c| c.status == ReadinessStatus::Ready));
        let upgrade = checks.iter().find(|check| check.name == "upgrade");
        assert_eq!(
            upgrade.expect("the check").message.as_deref(),
            Some("waiting for the process that holds tokeirad-owner to stop: tokeirad-old")
        );
        Ok(ClaimsLook::Free)
    };
    let any = "127.0.0.1:0".parse().expect("an address");
    let built = build_in_turn(
        Some(&start),
        || start.listen(any, 32),
        || async {
            let taken = until_free(
                &start,
                never_ask,
                &look,
                |_| ready(took()),
                nothing_to_give_back,
            );
            assert_eq!(taken.await?, Some("the claim"));
            Ok((claim(&steps, 1), ()))
        },
        |claim, ()| ready((claim, Ok(()))),
    );
    built.await.expect("nobody holds the claim any more");
    assert_eq!(looks.get(), 2);
}

/// Workers wait at the old process for tasks when it is told to stop. They get an
/// answer at once, so it gives its claim back long before their polls would end,
/// and the successor serves a moment later. Its own callers get an answer all the
/// while. It builds twice, because an engine holds the other claim when it first
/// wants to record. Giving a build up ends that build's work, but not the process,
/// so the successor says that it is stopping only once it does.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_successor_takes_over_from_a_process_whose_workers_wait() {
    let any = "127.0.0.1:0".parse().expect("an address");
    let repository = start_order_tests::repository();
    let build = |start: &AloneStart, successor| {
        let mut config = standalone_config(any);
        config.runtime.successor = successor;
        let (repository, stores) = (Arc::clone(&repository), Stores::default());
        start_with(
            Node::Listener,
            any,
            config,
            repository,
            stores,
            start.clone(),
        )
    };
    let take =
        |row: &TestRow| row.claim(&OwnershipAdmissionGate::new(OwnershipAdmissionState::Open));

    let old = AloneStart::default();
    let stack = build(&old, false).await.expect("the old process starts");
    until_answering(&old, SHARDS).await;
    let ConstructedStack::Network((server, old, stop, background, _, _, membership, _)) = stack
    else {
        panic!("a process with a listener");
    };
    let row = TestRow::default();
    let old_claim = take(&row);
    let workers = WaitingWorkers::at(old, 10).await;

    let start = AloneStart::default();
    let readiness = TokeiradReadiness::new();
    let _telling = readiness.follow_start(&start);
    start.listen(any, SHARDS).await.expect("a loopback port");
    let addr = start.stand_in().expect("it listens").addr();
    repository.refuse_as_held_by("an-engine");
    let builds = Cell::new(0);
    let taking_over = build_in_turn(
        Some(&start),
        || ready(Ok(())),
        || async {
            let look = || {
                let released = !row.events().is_empty();
                ready(if released {
                    Ok(ClaimsLook::Free)
                } else {
                    held("tokeirad-old")
                })
            };
            let attempt = |_| {
                let acquired = Attempt::Acquired {
                    quiescence_deadline: None,
                };
                ready(Ok((acquired, Some(take(&TestRow::default())))))
            };
            let taken = until_free(&start, never_ask, look, attempt, |_| ready(())).await?;
            Ok((taken.expect("nobody stops it"), ()))
        },
        |claim, ()| {
            builds.set(builds.get() + 1);
            let building = build(&start, true);
            async move { (claim, building.await) }
        },
    );
    let refused = Arc::new(Notify::new());
    let often = Duration::from_millis(10);
    let callers = call_until_answered(addr, often, Arc::clone(&refused));
    let old_storage = NodeStorage {
        director: DsqlConnectionDirector::unconnected_for_tests(),
        claim: Some(old_claim),
    };
    let stopping = async {
        refused.notified().await;
        let began = Instant::now();
        let stopped = stop
            .run(server, membership, Some(old_storage), &background)
            .await;
        stopped.server.expect("the old server stops cleanly");
        stopped.claim.expect("the old process gives its claim back");
        began
    };
    let (taken_over, calls, began) = tokio::join!(taking_over, callers, stopping);
    let took = began.elapsed();
    let (claim, stack) = taken_over.expect("the successor serves");
    // What the stop would wait for the polls if nobody answered them.
    assert!(took < REQUEST_DRAIN_TIMEOUT, "{took:?}");
    assert!(calls.refused > 0, "{calls:?}");
    assert_eq!(builds.get(), 2);
    workers.are_answered().await;
    for check in readiness.registry.check_all().await {
        assert_eq!(check.status, ReadinessStatus::Ready, "{:?}", check.message);
    }

    until_answering(&start, SHARDS).await;
    let mut client = WorkflowServiceClient::connect(format!("http://{addr}"))
        .await
        .expect("the successor accepts");
    let started = start_workflow_in(&mut client, ShardId(1), SHARDS).await;
    started.expect("the old process has left the shard");
    drop(client);

    // From here on as the process does it, until somebody stops this one too.
    let ConstructedStack::Network((server, _, stop, background, _, _, membership, upgrade)) = stack
    else {
        panic!("a process with a listener");
    };
    readiness.mark_started(upgrade, background.clone());
    let following = readiness.follow_stop(&membership, background.clone());
    let stopping = async || {
        let checks = readiness.registry.check_all().await;
        checks.iter().any(|check| {
            check.status == ReadinessStatus::NotReady
                && check.message.as_deref() == Some("this node is stopping")
        })
    };
    assert!(!stopping().await);
    let storage = NodeStorage {
        director: DsqlConnectionDirector::unconnected_for_tests(),
        claim: Some(claim),
    };
    let stopped = stop
        .run(server, membership, Some(storage), &background)
        .await;
    stopped.server.expect("its server stops cleanly");
    stopped.claim.expect("it gives its claim back");
    following.await.expect("no panic");
    assert!(stopping().await);
}

#[tokio::test]
async fn an_address_in_use_ends_the_start_before_the_claim() {
    let old = std::net::TcpListener::bind("127.0.0.1:0").expect("a loopback port");
    let addr = old.local_addr().expect("its address");
    let start = AloneStart::default();
    let built = build_in_turn(
        Some(&start),
        || start.listen(addr, 32),
        || async { unreachable!("nothing is taken") },
        |claim: NodeClaim, (): ()| ready((claim, Ok(()))),
    );
    let error = format!("{:#}", built.await.expect_err("the old process has it"));
    assert!(error.contains(&addr.to_string()), "{error}");
    assert!(start.stand_in().is_none());
    assert_eq!(start.listening().get(), None);
}

fn returning() -> AloneStart {
    AloneStart::default().after_handover(Instant::now(), "127.0.0.1:7233".parse().unwrap(), 32)
}

#[tokio::test(start_paused = true)]
async fn a_claim_nobody_took_is_taken_back() {
    let old = AloneStart::default();
    let released = Instant::now();
    let next = old.after_handover(released, "127.0.0.1:7233".parse().unwrap(), 32);
    let listening = Cell::new(false);
    let looks = Cell::new(0);
    let attempts = Cell::new(0);
    let acquired = wait_for_claim(
        &next,
        never_ask,
        || {
            looks.set(looks.get() + 1);
            ready(Ok(ClaimsLook::Free))
        },
        |_| {
            assert!(listening.get());
            assert_eq!(next.owner(), old.owner());
            attempts.set(attempts.get() + 1);
            ready(if attempts.get() == 1 {
                Err(anyhow!("reply lost"))
            } else {
                took()
            })
        },
        nothing_to_give_back,
        || {
            assert!(!listening.replace(true));
            assert_eq!(released.elapsed(), Duration::from_secs(10));
            ready(Ok(()))
        },
    )
    .await
    .unwrap();
    assert_eq!(looks.get(), 42);
    assert_eq!(acquired, Some("the claim"));
    assert_eq!(released.elapsed(), Duration::from_millis(10250));
}

#[tokio::test(start_paused = true)]
async fn a_changed_counter_retires_the_holder_even_when_every_look_was_free() {
    let log = Log::start();
    let start = returning();
    let attempted = Cell::new(false);
    let taken = wait_for_claim(
        &start,
        never_ask,
        || ready(Ok(ClaimsLook::Free)),
        |_| {
            assert!(!attempted.replace(true));
            ready(Err(ControlLeaseError::TakenSinceRelease.into()))
        },
        nothing_to_give_back,
        || ready(Ok(())),
    )
    .await
    .unwrap_err();
    assert_eq!(
        taken.downcast_ref::<TakenOver>().unwrap().0,
        "another process"
    );
    assert!(told(&log).iter().any(|line| line.contains("between looks")));
}

#[tokio::test(start_paused = true)]
async fn a_faster_successor_wins_the_take_back() {
    let start = returning();
    let attempts = Cell::new(0);
    let taken = wait_for_claim(
        &start,
        never_ask,
        || ready(Ok(ClaimsLook::Free)),
        |_| {
            assert_eq!(attempts.replace(1), 0);
            ready(busy())
        },
        nothing_to_give_back,
        || ready(Ok(())),
    )
    .await
    .unwrap_err();
    assert_eq!(
        taken.downcast_ref::<TakenOver>().unwrap().0,
        "tokeirad-quicker"
    );
}

/// An attempt can also meet a hold of the process itself. Nobody has taken over then,
/// and if it stood by, nobody would serve.
#[tokio::test(start_paused = true)]
async fn its_own_hold_doesnt_retire_a_process() {
    let start = returning();
    let attempts = Cell::new(0);
    let claim = wait_for_claim(
        &start,
        never_ask,
        || ready(Ok(ClaimsLook::Free)),
        |_| {
            attempts.set(attempts.get() + 1);
            ready(if attempts.get() == 1 {
                let itself = Attempt::Busy {
                    owner_id: start.owner().to_owned(),
                    expires_at: EXPIRY,
                };
                Ok((itself, None))
            } else {
                took()
            })
        },
        nothing_to_give_back,
        || ready(Ok(())),
    )
    .await
    .unwrap();
    assert_eq!(claim, Some("the claim"));
    assert_eq!(attempts.get(), 2);
}

/// An operator may remove a process that has handed over. Not this one while it takes
/// the store back: without it nobody would serve.
#[tokio::test]
async fn a_process_says_that_nobody_took_over() {
    let readiness = TokeiradReadiness::new();
    readiness.mark_started(None, CancellationToken::new());
    readiness.handed_over("new");
    let start = returning();
    let telling = readiness.follow_start(&start);
    let says = async |name: &str| {
        for _ in 0..100 {
            tokio::task::yield_now().await;
        }
        let checks = readiness.registry.check_all().await;
        let check = checks.into_iter().find(|check| check.name == name);
        check.expect("the check").message
    };
    assert_eq!(says("runtime").await.as_deref(), Some("handed over to new"));

    let any = "127.0.0.1:0".parse().expect("an address");
    start.listen(any, 32).await.expect("a loopback port");
    let runtime = says("runtime").await;
    assert_eq!(
        runtime.as_deref(),
        Some("nobody took over; taking the store back")
    );
    let upgrade = says("upgrade").await;
    assert_eq!(upgrade.as_deref(), Some("taking shards: 0 of 32 answer"));
    let (status, _) = crate::upgrade_readiness::tests::readyz(&readiness).await;
    assert_eq!(status, http::StatusCode::SERVICE_UNAVAILABLE);

    // Another process is quicker after all.
    telling.abort();
    readiness.handed_over("quicker");
    let runtime = says("runtime").await;
    assert_eq!(runtime.as_deref(), Some("handed over to quicker"));
    assert_eq!(says("upgrade").await, None);
}

#[tokio::test(start_paused = true)]
async fn an_address_in_use_delays_the_take_back() {
    let start = returning();
    let released = Instant::now();
    let binds = Cell::new(0);
    let looks = Cell::new(0);
    let claim = wait_for_claim(
        &start,
        never_ask,
        || {
            looks.set(looks.get() + 1);
            ready(Ok(ClaimsLook::Free))
        },
        |_| {
            assert_eq!(released.elapsed(), Duration::from_secs(15));
            ready(took())
        },
        nothing_to_give_back,
        || {
            binds.set(binds.get() + 1);
            ready(if released.elapsed() < Duration::from_secs(15) {
                Err(std::io::Error::from(std::io::ErrorKind::AddrInUse).into())
            } else {
                Ok(())
            })
        },
    )
    .await
    .unwrap();
    assert_eq!(claim, Some("the claim"));
    assert_eq!(looks.get(), 61);
    assert_eq!(binds.get(), 21);
}

#[tokio::test(start_paused = true)]
async fn a_signal_ends_an_idle_process_at_once() {
    for step in ["looking", "waiting", "binding", "taking"] {
        let start = returning();
        let stop = start.stop();
        let began = Instant::now();
        let given_back = Cell::new(false);
        let waiting = wait_for_claim(
            &start,
            never_ask,
            || async {
                if step == "looking" {
                    stop.cancel();
                    std::future::pending::<()>().await;
                }
                if step == "waiting" {
                    stop.cancel();
                }
                Ok(ClaimsLook::Free)
            },
            |_| {
                assert_eq!(step, "taking");
                stop.cancel();
                ready(took())
            },
            |_| {
                given_back.set(true);
                ready(())
            },
            || async {
                if step == "binding" {
                    stop.cancel();
                    std::future::pending::<()>().await;
                }
                Ok(())
            },
        );
        assert!(
            tokio::time::timeout(Duration::from_secs(11), waiting)
                .await
                .unwrap()
                .unwrap()
                .is_none()
        );
        assert_eq!(given_back.get(), step == "taking");
        let seconds = if matches!(step, "binding" | "taking") {
            10
        } else {
            0
        };
        assert_eq!(began.elapsed(), Duration::from_secs(seconds));
    }
}

async fn after_release(start: &AloneStart, holds_for: Duration) -> usize {
    let released = Instant::now();
    let looks = Cell::new(0);
    let ended = wait_for_claim(
        start,
        never_ask,
        || {
            looks.set(looks.get() + 1);
            let elapsed = released.elapsed();
            ready(if (Duration::from_secs(3)..holds_for).contains(&elapsed) {
                held_by("new", Some("0.0.1"))
            } else {
                Ok(ClaimsLook::Free)
            })
        },
        |_| -> std::future::Ready<Attempted> { panic!("another process takes the claim first") },
        nothing_to_give_back,
        || ready(Err(anyhow!("another process takes the address"))),
    )
    .await
    .unwrap_err();
    let holder = ended.downcast_ref::<TakenOver>().unwrap();
    assert_eq!(holder.0, "new");
    assert_eq!(released.elapsed(), Duration::from_secs(3));
    let idle = holder.idle(start.stop());
    tokio::pin!(idle);
    assert!(tokio::time::timeout(DAY, &mut idle).await.is_err());
    let signalled = Instant::now();
    start.stop().cancel();
    idle.await;
    assert_eq!(signalled.elapsed(), Duration::ZERO);
    looks.get()
}

#[tokio::test(start_paused = true)]
async fn an_idle_process_never_steps_in_again() {
    assert_eq!(
        after_release(&returning(), Duration::from_secs(3600)).await,
        13
    );
}

#[tokio::test(start_paused = true)]
async fn a_process_stays_after_its_handover() {
    let start = returning();
    let readiness = TokeiradReadiness::new();
    readiness.mark_started(None, CancellationToken::new());
    let background = CancellationToken::new();
    let following = readiness.follow_stop(&crate::MembershipStop::default(), background.clone());
    readiness.handed_over("new");
    background.cancel();
    following.await.unwrap();
    let idle = after_release(&start, 2 * DAY);
    tokio::pin!(idle);
    assert!(tokio::time::timeout(DAY, &mut idle).await.is_err());
    assert_eq!(
        crate::upgrade_readiness::tests::readyz(&readiness).await.0,
        http::StatusCode::SERVICE_UNAVAILABLE
    );
    assert!(
        readiness
            .registry
            .check_all()
            .await
            .iter()
            .any(|check| check.message.as_deref() == Some("handed over to new"))
    );
    assert_eq!(idle.await, 13);
}

#[tokio::test(start_paused = true)]
async fn a_late_stop_cannot_undo_a_handover_or_a_return() {
    let readiness = TokeiradReadiness::new();
    let old = CancellationToken::new();
    readiness.mark_started(None, old.clone());
    let following = readiness.follow_stop(&crate::MembershipStop::default(), old.clone());
    readiness.handed_over("new");
    old.cancel();
    readiness.mark_started(None, CancellationToken::new());
    following.await.unwrap();
    let runtime = async || {
        readiness
            .registry
            .check_all()
            .await
            .into_iter()
            .find(|check| check.name == "runtime")
            .unwrap()
            .message
    };
    assert_eq!(runtime().await, None);
    readiness.mark_stopping();
    readiness.handed_over("late");
    readiness.mark_started(None, CancellationToken::new());
    assert_eq!(runtime().await.as_deref(), Some("this node is stopping"));
}

#[tokio::test(start_paused = true)]
async fn a_newer_recording_also_ends_the_returning_holders_wait() {
    let error = until_free(
        &returning(),
        never_ask,
        || {
            ready(Err(ControlLeaseError::NewerDataVersion {
                claim_name: TOKEIRAD_OWNER,
                version: 9,
            }
            .into()))
        },
        |_| async { unreachable!("the store has moved on") },
        nothing_to_give_back,
    )
    .await
    .unwrap_err();
    assert!(error.is::<TakenOver>());
}
