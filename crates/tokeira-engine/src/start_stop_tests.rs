//! A start that is stopped, or that loses its claim, ends when it may.
//!
//! Most of these tests hold a claim without a database. Its task does what the
//! real one does with a stop: it admits no further statement, waits for those
//! under way, and only then gives the claim back.

use std::{
    cell::{Cell, RefCell},
    future::{pending, ready},
    rc::Rc,
    sync::Arc,
    time::Duration,
};

use anyhow::{Result, anyhow};
use time::OffsetDateTime;
#[cfg(unix)]
use tokeira_config::{Cli, SnapshotPolicyConfig, TokeiraConfig};
use tokeira_storage::{
    ConnectionDirector, DbClass, StorageClosed,
    dsql::{
        DsqlConnectionDirector, DsqlStore, EMBEDDED_OWNER, OwnershipAdmissionGate,
        OwnershipAdmissionState, SchemaCompatibilityError,
    },
};
use tokio::{
    sync::{oneshot, watch},
    time::{Instant, sleep, timeout},
};
use tokio_util::sync::CancellationToken;

use super::{
    alone::AloneStart,
    membership_stop_tests::Log,
    node_claim::{Loss, NodeClaim, Phase, RELEASE_DRAIN_TIMEOUT},
    observability::TokeiradReadiness,
    prepare_self_assignment,
    start_stop::{
        CONNECT_END_TIMEOUT, StoppedDuringStart, build_under_claim, connect_store, end_at_stop,
        telling_a_stop,
    },
};

/// When the stop comes, or the loss.
const LATER: Duration = Duration::from_secs(60);

/// A held claim, and what becomes of it.
struct Held {
    claim: NodeClaim,
    gate: OwnershipAdmissionGate,
    phase: Arc<watch::Sender<Phase>>,
}

impl Held {
    fn new() -> Self {
        let gate = OwnershipAdmissionGate::new(OwnershipAdmissionState::Open);
        let phase = Arc::new(watch::channel(Phase::Serving).0);
        let stop = CancellationToken::new();
        let task = {
            let (gate, phase, stop) = (gate.clone(), Arc::clone(&phase), stop.clone());
            tokio::spawn(async move {
                stop.cancelled().await;
                gate.begin_closing();
                gate.wait_for_drain().await;
                let held = *phase.borrow() == Phase::Serving;
                if held {
                    phase.send_replace(Phase::Released);
                }
                *phase.borrow()
            })
        };
        let claim = NodeClaim::kept_by(task, gate.clone(), stop, phase.subscribe());
        Self { claim, gate, phase }
    }
}

/// The step at which a stop ended the start, if `error` says that one did.
fn stopped_while(error: &anyhow::Error) -> Option<&'static str> {
    let stopped = error.downcast_ref::<StoppedDuringStart>();
    stopped.map(|stopped| stopped.step)
}

/// The other claim ends in so many minutes. With none left its holder is gone,
/// and its last transactions may run for five more.
fn other_claim(minutes_left: i64) -> anyhow::Error {
    let now = OffsetDateTime::UNIX_EPOCH;
    let expires_at = now + time::Duration::minutes(minutes_left);
    SchemaCompatibilityError::ClaimHeld {
        claim_name: EMBEDDED_OWNER,
        owner_id: "engine-holder".into(),
        expires_at,
        wait_until: expires_at + time::Duration::minutes(5),
        database_now: now,
    }
    .into()
}

/// Run a start that waits for the other claim, and `end` beside it. Returns
/// its error, and how long it took. It must not have tried again.
async fn end_while_waiting(
    held: &mut Held,
    stop: &CancellationToken,
    end: impl Future<Output = ()>,
) -> (anyhow::Error, Duration) {
    let attempted = &Cell::new(false);
    let began = Instant::now();
    let starting = async {
        let started = build_under_claim(&mut held.claim, stop, |ending| async move {
            prepare_self_assignment(Some(&AloneStart::default()), &ending, || {
                assert!(!attempted.replace(true), "it tried again");
                ready(Err(other_claim(0)))
            })
            .await
        });
        (started.await, began.elapsed())
    };
    let ((started, waited), ()) = tokio::join!(starting, end);
    (started.expect_err("the start ends"), waited)
}

#[tokio::test(start_paused = true)]
async fn a_lost_claim_ends_the_wait_for_the_other_one() {
    let mut held = Held::new();
    let phase = Arc::clone(&held.phase);
    let loss = async {
        sleep(LATER).await;
        phase.send_replace(Phase::Lost(Loss::Fenced));
    };
    let never = CancellationToken::new();
    let (error, waited) = end_while_waiting(&mut held, &never, loss).await;
    assert_eq!(error.downcast_ref(), Some(&Loss::Fenced), "{error:#}");
    assert_eq!(waited, LATER);
}

#[tokio::test(start_paused = true)]
async fn a_stop_ends_the_wait_for_the_other_claim() {
    let mut held = Held::new();
    let stop = CancellationToken::new();
    let stopping = async {
        sleep(LATER).await;
        stop.cancel();
    };
    let (error, waited) = end_while_waiting(&mut held, &stop, stopping).await;
    let step = "waiting for the other claim on the cluster";
    assert_eq!(stopped_while(&error), Some(step), "{error:#}");
    assert_eq!(waited, LATER);
    assert_eq!(held.claim.phase(), Phase::Released);
}

#[tokio::test(start_paused = true)]
async fn a_stop_during_the_recording_lets_it_end() {
    let mut held = Held::new();
    let (gate, phase) = (held.gate.clone(), Arc::clone(&held.phase));
    let stop = CancellationToken::new();
    let (asked_tx, asked) = oneshot::channel();
    let (mut record, recorded) = oneshot::channel::<()>();
    let mut attempt = Some((asked_tx, recorded));
    let went_on = &Cell::new(false);
    let starting = build_under_claim(&mut held.claim, &stop, |ending| async move {
        prepare_self_assignment(Some(&AloneStart::default()), &ending, || {
            let (asked, recorded) = attempt.take().expect("one attempt");
            let statement = gate.admit().expect("the claim is held");
            async move {
                asked.send(()).expect("the test waits");
                recorded.await.expect("the recording isn't dropped");
                drop(statement);
                Ok(())
            }
        })
        .await?;
        went_on.set(true);
        Ok(())
    });
    let recording = async {
        asked.await.expect("the start records the schema");
        stop.cancel();
        let dropped = timeout(Duration::from_secs(20), record.closed()).await;
        assert!(dropped.is_err(), "the recording was dropped");
        assert_eq!(*phase.borrow(), Phase::Serving, "released too early");
        record.send(()).expect("the recording goes on");
    };
    let (started, ()) = tokio::join!(starting, recording);
    let error = started.expect_err("the start ends");
    let step = "recording the DSQL schema";
    assert_eq!(stopped_while(&error), Some(step), "{error:#}");
    assert!(!went_on.get(), "it takes no shard after the stop");
    assert_eq!(held.claim.phase(), Phase::Released);
}

/// A connection can go silent without an error. The silence takes nothing from
/// the time that another claim's holder gets, which is 80 seconds.
#[tokio::test(start_paused = true)]
async fn a_recording_without_an_answer_is_tried_again() {
    let (alone, never) = (AloneStart::default(), CancellationToken::new());
    for refusals in [0, 16] {
        let mut answers = std::iter::once(None)
            .chain((0..refusals).map(|_| Some(Err(other_claim(1)))))
            .chain([Some(Ok(()))]);
        let began = Instant::now();
        let recording = prepare_self_assignment(Some(&alone), &never, || {
            let answer = answers.next().expect("it is recorded by now");
            async move {
                match answer {
                    Some(answer) => answer,
                    None => pending().await,
                }
            }
        });
        let recorded = timeout(LATER * 10, recording).await.expect("it ends");
        recorded.expect("the migrations are recorded");
        assert_eq!(began.elapsed(), Duration::from_secs(30 + 5 * refusals));
    }
}

/// The commit of a recording can go through and its answer be lost. A process
/// that ended then could leave a store that no earlier release may serve. Nor do
/// these tries take anything from the time of another claim's holder.
#[tokio::test(start_paused = true)]
async fn a_recording_that_fails_is_tried_again() {
    let (alone, never) = (AloneStart::default(), CancellationToken::new());
    let mut tries = 0;
    let began = Instant::now();
    let recording = prepare_self_assignment(Some(&alone), &never, || {
        tries += 1;
        ready(match tries {
            1..=100 => Err(anyhow!("connection reset by peer")),
            101..=116 => Err(other_claim(1)),
            _ => Ok(()),
        })
    });
    recording.await.expect("the migrations are recorded");
    assert_eq!(began.elapsed(), Duration::from_secs(100 + 16 * 5));
}

/// A store that stays away confirms no renewal of the claim either.
#[tokio::test(start_paused = true)]
async fn a_lost_claim_ends_a_recording_that_keeps_failing() {
    let mut held = Held::new();
    let phase = Arc::clone(&held.phase);
    let never = CancellationToken::new();
    let began = Instant::now();
    let starting = build_under_claim(&mut held.claim, &never, |ending| async move {
        prepare_self_assignment(Some(&AloneStart::default()), &ending, || {
            ready(Err(anyhow!("connection refused")))
        })
        .await
    });
    let loss = async {
        sleep(LATER).await;
        phase.send_replace(Phase::Lost(Loss::Unconfirmed));
    };
    let ending = async { tokio::join!(starting, loss) };
    let (started, ()) = timeout(LATER * 2, ending).await.expect("it ends");
    let error = started.expect_err("the claim is lost");
    assert_eq!(error.downcast_ref(), Some(&Loss::Unconfirmed), "{error:#}");
    assert_eq!(began.elapsed(), LATER);
}

#[tokio::test(start_paused = true)]
async fn a_stop_waits_for_a_silent_recording_only_until_its_limit() {
    let mut held = Held::new();
    let gate = held.gate.clone();
    let stop = CancellationToken::new();
    let starting = build_under_claim(&mut held.claim, &stop, |ending| async move {
        prepare_self_assignment(Some(&AloneStart::default()), &ending, || {
            let statement = gate.admit().expect("the claim is held");
            async move {
                let _statement = statement;
                pending().await
            }
        })
        .await
    });
    let began = Instant::now();
    let stopping = async {
        sleep(Duration::from_secs(10)).await;
        stop.cancel();
    };
    let ending = async { tokio::join!(starting, stopping) };
    let (started, ()) = timeout(LATER, ending).await.expect("it ends");
    let error = started.expect_err("the start ends");
    let step = "recording the DSQL schema";
    assert_eq!(stopped_while(&error), Some(step), "{error:#}");
    assert_eq!(began.elapsed(), Duration::from_secs(30));
    assert_eq!(held.claim.phase(), Phase::Released);
}

/// Notes the claim's phase at the moment it is dropped.
struct PhaseAtDrop {
    phase: Arc<watch::Sender<Phase>>,
    noted: Rc<RefCell<Vec<Phase>>>,
}

impl Drop for PhaseAtDrop {
    fn drop(&mut self) {
        self.noted.borrow_mut().push(*self.phase.borrow());
    }
}

/// Dropping a statement's future gives its place in the claim's gate back, and
/// the database may still commit it.
#[tokio::test(start_paused = true)]
async fn a_build_is_dropped_only_after_the_claim_has_ended() {
    let mut held = Held::new();
    let stop = CancellationToken::new();
    let noted = Rc::default();
    let build = PhaseAtDrop {
        phase: Arc::clone(&held.phase),
        noted: Rc::clone(&noted),
    };
    let gate = held.gate.clone();
    let starting = build_under_claim(&mut held.claim, &stop, |_ending| async move {
        let _build = build;
        let statement = gate.admit().expect("the claim is held");
        sleep(Duration::from_secs(10)).await;
        drop(statement);
        pending::<Result<()>>().await
    });
    let began = Instant::now();
    let stopping = async {
        sleep(Duration::from_secs(3)).await;
        stop.cancel();
    };
    let (started, ()) = tokio::join!(starting, stopping);
    let error = started.expect_err("the start ends");
    assert!(stopped_while(&error).is_some(), "{error:#}");
    assert_eq!(began.elapsed(), Duration::from_secs(10));
    assert_eq!(*noted.borrow(), [Phase::Released]);
}

/// Work that somebody waits for is not dropped at a stop, but it may not keep
/// the process for good either.
#[tokio::test(start_paused = true)]
async fn a_stopped_start_waits_for_what_others_wait_for_within_a_limit() {
    let quick = Duration::from_secs(3);
    for (takes, finished) in [(quick, true), (RELEASE_DRAIN_TIMEOUT * 2, false)] {
        let stop = &CancellationToken::new();
        let given_back = &Cell::new(false);
        let began = Instant::now();
        let work = async move {
            stop.cancelled().await;
            sleep(takes).await;
            given_back.set(true);
            Ok(())
        };
        let starting = async move {
            let ended = end_at_stop(stop, "holding something", work).await;
            (ended, began.elapsed())
        };
        let stopping = async {
            sleep(LATER).await;
            stop.cancel();
        };
        let ((ended, waited), ()) = tokio::join!(starting, stopping);
        let error = ended.expect_err("the stop ends the start");
        assert_eq!(stopped_while(&error), Some("holding something"));
        assert_eq!(given_back.get(), finished);
        assert_eq!(waited, LATER + takes.min(RELEASE_DRAIN_TIMEOUT));
    }
}

/// Stop a start that connects to its store with `connecting`. Returns how long
/// the start went on after that, and what it logged.
async fn stop_while_connecting(
    stop: &CancellationToken,
    connecting: impl Future<Output = Result<DsqlStore>>,
) -> (Duration, Vec<String>) {
    let log = Log::start();
    let began = Instant::now();
    let starting = async {
        let connected = connect_store(stop, connecting).await;
        (connected, began.elapsed())
    };
    let stopping = async {
        sleep(LATER).await;
        stop.cancel();
    };
    let ((connected, waited), ()) = tokio::join!(starting, stopping);
    let error = connected.expect_err("the stop ends the start");
    assert_eq!(
        stopped_while(&error),
        Some("connecting to DSQL"),
        "{error:#}"
    );
    (waited - LATER, log.of("tokeira_engine::start_stop:"))
}

/// Closing the store is what takes the node's entry out of the connection
/// ledger, so a store that comes after the stop must be closed, not dropped.
#[tokio::test(start_paused = true)]
async fn a_store_that_connects_after_the_stop_is_closed() {
    let director = DsqlConnectionDirector::unconnected_for_tests();
    let store = DsqlStore::over_for_tests(Arc::clone(&director))
        .await
        .expect("a store without a connection");
    let takes = Duration::from_secs(2);
    let stop = CancellationToken::new();
    let (waited, log) = stop_while_connecting(&stop, async {
        stop.cancelled().await;
        sleep(takes).await;
        Ok(store)
    })
    .await;
    assert_eq!(waited, takes);
    assert!(log.is_empty(), "{log:?}");
    let refused = director.acquire(DbClass::Read).await;
    let error = refused.expect_err("no connection of a closed store");
    assert!(error.is::<StorageClosed>(), "{error:#}");
}

/// The table that has the ledger may never answer. Whoever reads the log must
/// learn that the entry can still be there.
#[tokio::test(start_paused = true)]
async fn a_connect_without_an_end_is_given_up_after_a_limit() {
    let stop = CancellationToken::new();
    let (waited, log) = stop_while_connecting(&stop, pending()).await;
    assert_eq!(waited, CONNECT_END_TIMEOUT);
    let [line] = &log[..] else {
        panic!("one line: {log:?}");
    };
    assert!(line.contains("WARN"), "{line}");
    assert!(line.contains("stays until it lapses"), "{line}");
}

#[tokio::test(start_paused = true)]
async fn a_connect_that_fails_after_the_stop_says_why() {
    let stop = CancellationToken::new();
    let (waited, log) = stop_while_connecting(&stop, async {
        stop.cancelled().await;
        Err(anyhow!("no such table").context("the ledger"))
    })
    .await;
    assert_eq!(waited, Duration::ZERO);
    let [line] = &log[..] else {
        panic!("one line: {log:?}");
    };
    assert!(line.contains("INFO"), "{line}");
    assert!(line.contains("the ledger: no such table"), "{line}");
}

/// Giving the claim back can keep a stopped start going for 80 seconds.
#[tokio::test]
async fn a_start_that_is_stopped_says_so_while_it_ends() {
    let readiness = TokeiradReadiness::new();
    let stop = CancellationToken::new();
    let (end, ended) = oneshot::channel();
    let starting = telling_a_stop(&readiness, &stop, async {
        ended.await.expect("the start isn't dropped")
    });
    let stopping = async {
        let told = async || {
            let checks = readiness.registry.check_all().await;
            let messages = checks.into_iter().filter_map(|check| check.message);
            messages.filter(|it| it == "this node is stopping").count()
        };
        assert_eq!(told().await, 0);
        stop.cancel();
        // The start gets its turn, and with it the news of the stop.
        for _ in 0..100 {
            tokio::task::yield_now().await;
        }
        assert_eq!(told().await, 1);
        end.send("ended").expect("the start goes on");
    };
    let (started, ()) = tokio::join!(starting, stopping);
    assert_eq!(started, "ended");
}

/// A named pipe stands for a snapshot on a slow disk: reading it lasts until
/// its writer closes it.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn an_in_memory_start_obeys_a_stop() {
    let run = |program: &str, arguments: [&str; 2]| {
        let status = std::process::Command::new(program).args(arguments).status();
        assert!(status.expect(program).success(), "{program}");
    };
    let directory = tempfile::tempdir().expect("a directory");
    let snapshot = directory.path().join("snapshot");
    run("mkfifo", ["-m600", &snapshot.display().to_string()]);

    let mut config = TokeiraConfig::default();
    config.infrastructure.network.grpc_addr = "127.0.0.1:0".to_owned();
    // Other daemon tests can already own the default metrics port.
    config.infrastructure.network.metrics_addr = "127.0.0.1:0".to_owned();
    config.policy.nexus_completion.http_addr = "127.0.0.1:0".to_owned();
    config.policy.nexus_completion.system_callback_url = "http://127.0.0.1:0".to_owned();
    config.policy.snapshot = Some(SnapshotPolicyConfig {
        location: snapshot.clone(),
        interval_ms: 3_600_000,
    });
    let path = directory.path().join("tokeirad.toml");
    std::fs::write(&path, config.to_toml().expect("a valid configuration")).expect("it is written");

    let (listening_tx, listening) = oneshot::channel();
    let daemon = tokio::spawn(super::serve_from_cli(
        Cli {
            command: None,
            config: Some(path.display().to_string()),
            dump_config: false,
            version: false,
            verbose: false,
            json: false,
        },
        super::ChasmExtensions::default(),
        Some(listening_tx),
    ));
    // The pipe opens once the other end does, so the start is reading it.
    let opening = tokio::task::spawn_blocking(move || {
        let mut options = std::fs::OpenOptions::new();
        options.write(true).open(snapshot)
    });
    let limit = Duration::from_secs(20);
    let writer = timeout(limit, opening).await.expect("the start reads it");
    let writer = writer.expect("no panic").expect("the pipe opens");

    run("kill", ["-TERM", &std::process::id().to_string()]);
    let ended = timeout(limit, daemon).await.expect("the stop ends it");
    ended.expect("no panic").expect("a stop is no failure");
    assert!(listening.await.is_err(), "it never served");
    drop(writer);
}
