//! Repository calls that end in the middle of a statement: who gets their
//! connection next, and what is left of what they were writing.
//!
//! Each test runs one call of the run repository on a pool of one connection,
//! whose server holds the call's statement until the test says how it ends. The
//! clock is paused only while a caller, the settler or a background loop waits
//! for its time.

use std::collections::BTreeSet;

use tokeira_clock::look_times::LookTimes;
use tokeira_types::{
    GenerationCounter, IncarnationId, Memo, Payloads, RunKey, ShardEpoch, ShardId,
    data_version::DATA_VERSION,
};
use tokio::task::JoinHandle;

use super::{
    fake_server::{Column, FakeServer, Wire},
    liveness_tests::holding,
    *,
};
use crate::{
    ConnectionDirector, ControlRepository, CurrentExecutionConflictPolicy, DbClass, LastTake,
    LeaseRepository, NodeSighting, OutgoingStream, PairCommitResult, RunRepository, WriteFence,
    atomic_successors_test_support::{pair, start},
    dsql::{
        DsqlConnectionDirector, DsqlPermit, DsqlRunRepository, MigrationRunner,
        commit_wakes::commit_and_tell,
        operation::{checked_out, in_operation},
    },
    wakes::{Written, contract::Ears},
};

/// A run repository on a pool of one connection.
struct Store {
    director: Arc<DsqlConnectionDirector>,
    repository: Arc<DsqlRunRepository>,
    wire: Arc<Wire>,
}

impl Store {
    async fn start() -> Self {
        let server = FakeServer::start().await;
        let (reservoir, wires) = holding(&server, &[(StdDuration::ZERO, StdDuration::ZERO)]).await;
        let director = Arc::new(DsqlConnectionDirector::start(reservoir).unwrap());
        let repository = DsqlRunRepository::new(
            Arc::clone(&director),
            1,
            1,
            CurrentExecutionConflictPolicy::Reject,
            time::Duration::seconds(30),
        )
        .unwrap();
        let wire = Arc::clone(&wires[0].1);
        // A take asks first whether this release's migrations are recorded, and a
        // list of the leases whether their newer columns are there.
        let recorded = MigrationRunner::compatibility_contract().target_version;
        wire.answer(
            "SELECT version FROM schema_version",
            vec![Column::Int4(i32::try_from(recorded).unwrap())],
        );
        wire.answer("information_schema.columns", vec![Column::Bool(true)]);
        Self {
            director,
            repository: Arc::new(repository),
            wire,
        }
    }

    /// The background loops of the server that writes here.
    fn ears(&self) -> Ears {
        Ears::new(self.director.wakes(), 1, 1)
    }

    async fn acquire(&self) -> anyhow::Result<DsqlPermit> {
        ConnectionDirector::acquire(&*self.director, DbClass::Read).await
    }

    /// Run `call` until the server has its statement `text`, and hasn't run it.
    async fn run_to<T: std::fmt::Debug>(
        &self,
        text: &'static str,
        call: Call<T>,
    ) -> JoinHandle<anyhow::Result<T>> {
        self.wire.hold_at_statement(text);
        let mut call = call(Arc::clone(&self.repository));
        tokio::select! {
            () = self.wire.reply_held() => call,
            ended = &mut call => panic!("ended without its statement {text}: {ended:?}"),
        }
    }

    /// Drop `call` once the server has its statement `text` and hasn't run it.
    async fn drop_at<T: std::fmt::Debug>(&self, text: &'static str, call: Call<T>) {
        let call = self.run_to(text, call).await;
        call.abort();
        assert!(call.await.unwrap_err().is_cancelled());
    }

    /// No caller gets the connection while the server is busy with the dropped
    /// statement. The next one gets it once the server has answered and the
    /// transaction is over.
    async fn assert_free_only_once_settled(&self, case: &str) {
        self.assert_not_handed_out(case).await;
        self.assert_settles(case).await;
    }

    async fn assert_not_handed_out(&self, case: &str) {
        tokio::time::pause();
        let early = self.acquire().await;
        tokio::time::resume();
        assert!(early.is_err(), "{case}: handed out in mid-statement");
    }

    async fn assert_settles(&self, case: &str) {
        self.wire.release();
        let next = self.acquire().await;
        assert!(next.is_ok(), "{case}: {:?}", next.err());
        assert!(!self.wire.in_transaction(), "{case}");
        assert!(self.wire.rollbacks() >= 1, "{case}");
    }

    /// The settler closes the connection at its limit, because the server is still busy with
    /// the dropped statement.
    async fn assert_closed_at_the_limit(&self, case: &str) {
        tokio::time::pause();
        let closed = tokio::time::timeout(SETTLE_TIMEOUT * 2, self.closed()).await;
        tokio::time::resume();
        assert!(closed.is_ok(), "{case}: the connection was never closed");
    }

    /// Wait until the reservoir has closed its connection.
    async fn closed(&self) {
        let live = self.director.reservoir_for_tests().live();
        while live.count() > 0 {
            let changed = live.held_changed();
            tokio::pin!(changed);
            changed.as_mut().enable();
            if live.count() > 0 {
                changed.await;
            }
        }
    }

    /// Nobody gets the connection any more, and its place is free.
    async fn assert_retired(&self, case: &str) {
        tokio::time::pause();
        let next = self.acquire().await;
        tokio::time::resume();
        assert!(next.is_err(), "{case}: handed out broken");
        assert_eq!(self.director.reservoir_for_tests().live_count(), 0);
    }
}

type Call<T> = Box<dyn FnOnce(Arc<DsqlRunRepository>) -> JoinHandle<anyhow::Result<T>>>;

/// The lease and routing calls: the name, the statement each is held at, and
/// the call.
fn lease_calls() -> Vec<(&'static str, &'static str, Call<()>)> {
    let node = || "node".to_owned();
    vec![
        (
            "try_acquire_bundle",
            "INSERT INTO shard_lease",
            Box::new(move |repository| {
                tokio::spawn(async move {
                    let call = repository.try_acquire_bundle(ShardId(0), node(), node());
                    call.await.map(drop)
                })
            }),
        ),
        (
            "renew_bundle",
            "UPDATE shard_lease",
            Box::new(move |repository| {
                tokio::spawn(async move {
                    let call =
                        repository.renew_bundle(ShardId(0), node(), ShardEpoch(1), node(), None);
                    call.await.map(drop)
                })
            }),
        ),
        (
            "list_bundle_leases",
            "SELECT shard_id",
            Box::new(|repository| {
                tokio::spawn(async move { repository.list_bundle_leases().await.map(drop) })
            }),
        ),
        (
            "relinquish_bundle",
            "UPDATE shard_lease",
            Box::new(move |repository| {
                tokio::spawn(async move {
                    let call = repository.relinquish_bundle(ShardId(0), node(), ShardEpoch(1));
                    call.await.map(drop)
                })
            }),
        ),
        (
            "advance_generation",
            "UPDATE routing_generation",
            Box::new(|repository| {
                tokio::spawn(async move {
                    let call = repository.advance_generation(GenerationCounter(1));
                    call.await.map(drop)
                })
            }),
        ),
        (
            "current_generation",
            "SELECT generation",
            Box::new(|repository| {
                tokio::spawn(async move { repository.current_generation().await.map(drop) })
            }),
        ),
    ]
}

fn call<T, F>(run: impl FnOnce(Arc<DsqlRunRepository>) -> F + 'static) -> Call<()>
where
    F: Future<Output = anyhow::Result<T>> + Send + 'static,
{
    Box::new(|repository| {
        let run = run(repository);
        tokio::spawn(async move { run.await.map(drop) })
    })
}

/// The calls that follow an upgrade of the store and complete its rows, as in
/// [`lease_calls`].
fn upgrade_calls() -> Vec<(&'static str, &'static str, Call<()>)> {
    vec![
        (
            "placement_claim",
            "SELECT cluster_id",
            call(|repository| async move { repository.placement_claim().await }),
        ),
        (
            "upgrade_rows",
            "SELECT now()",
            call(|repository| async move { repository.upgrade_rows().await }),
        ),
        (
            "upgrade_finished",
            "SELECT EXISTS (SELECT 1 FROM store_upgrade",
            call(|repository| async move { repository.upgrade_finished().await }),
        ),
        (
            "record_upgrade_finished",
            "INSERT INTO store_upgrade",
            call(|repository| async move { repository.record_upgrade_finished().await }),
        ),
        (
            "record_sighting",
            "INSERT INTO node_sighting",
            call(|repository| async move {
                let sighting = NodeSighting {
                    node_id: IncarnationId::new(),
                    data_version: DATA_VERSION,
                    stream: 1,
                    stream_open: true,
                    endpoint: "node".to_owned(),
                    places_free: 1,
                    offers: vec![],
                    last_take: LastTake::None,
                    heartbeat_age: StdDuration::ZERO,
                };
                repository.record_sighting(&sighting, &[]).await
            }),
        ),
        (
            "clear_take_failures",
            "DELETE FROM take_failure",
            call(|repository| async move {
                let owner = IncarnationId::new();
                repository.clear_take_failures(ShardId(0), owner).await
            }),
        ),
        (
            "forget_old_sightings",
            "DELETE FROM node_sighting",
            call(|repository| async move { repository.forget_old_sightings().await }),
        ),
        (
            "live_writer_leases",
            "SELECT count(*) FROM shard_lease",
            call(|repository| async move { repository.live_writer_leases().await }),
        ),
        (
            "workflow_visibility_image",
            "SELECT state_data",
            call(|repository| async move {
                let run = RunKey::new();
                let class = DbClass::Projection;
                repository.workflow_visibility_image(run, class).await
            }),
        ),
        (
            "pending_visibility_image",
            "SELECT partition_id, fanout",
            call(|repository| async move {
                let run = RunKey::new();
                let class = DbClass::Projection;
                repository.pending_visibility_image(run, class, false).await
            }),
        ),
    ]
}

#[tokio::test]
async fn a_call_dropped_in_its_statement_keeps_its_connection_until_it_is_settled() {
    for (name, statement, call) in lease_calls().into_iter().chain(upgrade_calls()) {
        let store = Store::start().await;
        store.drop_at(statement, call).await;
        store.assert_free_only_once_settled(name).await;
    }
}

#[tokio::test]
async fn a_call_whose_connection_breaks_hands_it_to_nobody() {
    for (name, statement, call) in lease_calls().into_iter().chain(upgrade_calls()) {
        let store = Store::start().await;
        let call = store.run_to(statement, call).await;
        store.wire.close();
        assert!(call.await.unwrap().is_err(), "{name}");
        store.assert_retired(name).await;
    }
}

/// A continued run and its successor, with the two runs, on a store whose
/// server knows the first.
fn continued_run(store: &Store) -> ([uuid::Uuid; 2], Call<PairCommitResult>) {
    let state = start().next_state;
    let (closing, successor) = pair(&state, 0, Payloads::default(), Memo::default(), None);
    let (run, next) = (state.run_key, successor.next_state.run_key);
    let mut hot_row = vec![Column::Null; 5];
    hot_row[0] = Column::Int8(i64::try_from(closing.expected_seq.0).unwrap());
    let wire = &store.wire;
    wire.answer("SELECT transition_seq, history_size_bytes", hot_row);
    let claim = "SELECT generation FROM run_creation_claim";
    wire.answer(claim, vec![Column::Uuid(next.0)]);
    let pointer = "SELECT run_key FROM current_execution";
    wire.answer(pointer, vec![Column::Uuid(run.0)]);
    let commit: Call<_> = Box::new(move |repository| {
        tokio::spawn(async move {
            let fence = WriteFence::Unfenced;
            let commit = repository.commit_transition_pair(run, closing, next, successor, fence);
            commit.await
        })
    });
    ([run.0, next.0], commit)
}

#[tokio::test]
async fn a_pair_dropped_between_its_two_runs_leaves_neither() {
    let store = Store::start().await;
    let ears = store.ears();
    let (_, commit) = continued_run(&store);
    store.drop_at("INSERT INTO workflow_hot", commit).await;
    store.assert_free_only_once_settled("mid-write").await;
    assert!(store.wire.committed_runs().is_empty());
    assert_eq!(ears.kinds(), BTreeSet::new());
}

/// What a pair tells the loops of its server: that there are visibility records and a
/// workflow task.
fn told_of_a_pair() -> BTreeSet<String> {
    ["images", "workflow"].map(String::from).into()
}

/// A loop hears of a commit unless it is certain that it wrote nothing.
#[tokio::test]
async fn a_commit_tells_the_loops_unless_the_server_refused_it() {
    let commit = async |end: &dyn Fn(&Wire)| {
        let store = Store::start().await;
        let ears = store.ears();
        let (runs, commit) = continued_run(&store);
        let commit = store.run_to("COMMIT", commit).await;
        assert_eq!(ears.kinds(), BTreeSet::new(), "before the server has it");
        end(&store.wire);
        let result = commit.await.unwrap();
        let committed = store.wire.committed_runs();
        assert!(committed.is_empty() || committed == runs);
        (result, committed.len(), ears.kinds())
    };

    let (result, committed, told) = commit(&Wire::release).await;
    assert!(matches!(result, Ok(PairCommitResult::Applied { .. })));
    assert_eq!((committed, told), (2, told_of_a_pair()));

    let (result, _, told) = commit(&Wire::close).await;
    assert!(result.is_err());
    assert_eq!(told, told_of_a_pair());

    for (code, message, certain) in [
        ("40001", "change conflicts with another transaction", true),
        ("23505", "duplicate key value violates a constraint", true),
        ("54000", "transaction row limit exceeded", true),
        ("54000", "transaction age limit of 300s exceeded", false),
        ("XX000", "internal error", false),
    ] {
        let refuse = |wire: &Wire| {
            wire.refuse_commits(code, message);
            wire.release();
        };
        let (result, committed, told) = commit(&refuse).await;
        assert_eq!(committed, 0, "{message}");
        assert!(!matches!(result, Ok(PairCommitResult::Applied { .. })));
        let expected = if certain {
            BTreeSet::new()
        } else {
            told_of_a_pair()
        };
        assert_eq!(told, expected, "{message}");
    }
}

/// How a `COMMIT` ends whose caller is gone.
#[derive(Clone, Copy, Debug)]
enum Ending {
    /// The server runs it and answers.
    Answered,
    /// The server answers that another transaction came first.
    Refused,
    /// The server closes the connection without running it.
    NeverRun,
    /// The settler closes the connection at its limit; the server runs the
    /// `COMMIT` later.
    RunTooLate,
}

/// Nobody learns the outcome of such a `COMMIT`, so the server alone decides
/// it, for both runs at once. Settling must not change it.
#[tokio::test]
async fn a_pair_dropped_in_its_commit_leaves_both_runs_or_neither() {
    for ending in [
        Ending::Answered,
        Ending::Refused,
        Ending::NeverRun,
        Ending::RunTooLate,
    ] {
        let store = Store::start().await;
        let ears = store.ears();
        let (runs, commit) = continued_run(&store);
        store.drop_at("COMMIT", commit).await;
        let case = format!("{ending:?}");
        assert_eq!(ears.kinds(), told_of_a_pair(), "{case}: the caller went");
        let expected = match ending {
            Ending::Answered => {
                store.assert_not_handed_out(&case).await;
                ears.kinds();
                store.assert_settles(&case).await;
                runs.to_vec()
            }
            Ending::Refused => {
                store
                    .wire
                    .refuse_commits("40001", "change conflicts with another transaction");
                store.wire.release();
                store.closed().await;
                Vec::new()
            }
            Ending::NeverRun => {
                store.wire.close();
                store.wire.ended().await;
                store.assert_retired(&case).await;
                Vec::new()
            }
            Ending::RunTooLate => {
                store.assert_closed_at_the_limit(&case).await;
                store.wire.release();
                store.wire.ended().await;
                runs.to_vec()
            }
        };
        assert_eq!(store.wire.committed_runs(), expected, "{case}");
        assert_eq!(ears.kinds(), told_of_a_pair(), "{case}: nobody knows it");
    }
}

/// Tells, as it is dropped, whether its connection was marked by then.
struct Noted(ConnectionFlags, std::sync::mpsc::Sender<bool>);

impl Drop for Noted {
    fn drop(&mut self) {
        self.1.send(self.0.is_unsettled()).unwrap();
    }
}

/// A caller that unwinds gives its connection back before its operation can mark it. So the
/// commit marks it, or it could serve again and nobody would end the commit.
#[tokio::test]
async fn a_caller_that_unwinds_in_its_commit_gives_a_marked_connection_back() {
    let store = Store::start().await;
    let ears = store.ears();
    let told = BTreeSet::from(["images".to_owned()]);
    store.wire.hold_at_statement("COMMIT");
    let (noted, marked) = std::sync::mpsc::channel();
    let (director, wire) = (Arc::clone(&store.director), Arc::clone(&store.wire));
    let caller = in_operation(tracing::Span::none(), async move {
        let wakes = director.wakes();
        let mut permit = ConnectionDirector::acquire(&*director, DbClass::Commit).await?;
        // It is dropped just before the permit.
        let _noted = Noted(checked_out().unwrap(), noted);
        let mut written = Written::default();
        written.image(0);
        let commit = commit_and_tell(permit.begin().await?, &wakes, written);
        let unwinds = async {
            wire.reply_held().await;
            panic!("the caller unwinds");
        };
        let (result, ()) = tokio::join!(commit, unwinds);
        anyhow::Ok(result?)
    });
    assert!(tokio::spawn(caller).await.unwrap_err().is_panic());
    assert_eq!(marked.recv(), Ok(true));
    assert_eq!(ears.kinds(), told, "the caller went");
    store.assert_free_only_once_settled("unwound").await;
    assert_eq!(ears.kinds(), told, "it is over");
}

/// While its caller waits, and after that while its connection settles, a commit of outgoing
/// work is one that waits long for its answer.
#[tokio::test]
async fn a_commit_without_an_answer_is_late_until_its_connection_is_settled() {
    let store = Store::start().await;
    // From now on the wake-ups are kept for the loop.
    store.ears();
    let wakes = store.director.wakes();
    store.wire.hold_at_statement("COMMIT");
    let (director, wire) = (Arc::clone(&store.director), Arc::clone(&store.wire));
    let commit = tokio::spawn(in_operation(tracing::Span::none(), async move {
        let mut permit = ConnectionDirector::acquire(&*director, DbClass::Commit).await?;
        let mut written = Written::default();
        written.publication(ShardId(0));
        commit_and_tell(permit.begin().await?, &director.wakes(), written).await?;
        anyhow::Ok(())
    }));
    wire.reply_held().await;
    let stream = (ShardId(0), OutgoingStream::Publication);
    tokio::time::pause();
    tokio::time::advance(StdDuration::from_millis(50)).await;
    tokio::time::resume();
    assert_eq!(wakes.late_outgoing(), [stream].into(), "its caller waits");
    commit.abort();
    assert!(commit.await.unwrap_err().is_cancelled());
    assert_eq!(wakes.late_outgoing(), [stream].into(), "its caller went");
    store.assert_free_only_once_settled("late").await;
    assert!(wakes.late_outgoing().is_empty(), "it is over");
}

/// Look for committed runs as a loop does that has found none for so long that its looks are a
/// minute apart. If it never rested, they would be a `pace` apart. Returns when it finds them.
async fn found_by_a_resting_loop(store: &Store, pace: StdDuration) -> tokio::time::Instant {
    let wakes = store.director.wakes();
    let now = tokio::time::Instant::now();
    let mut looks = LookTimes::new(pace, pace, now);
    for _ in 0..8 {
        looks.begin(now);
        looks.nothing(now, None);
    }
    assert_eq!(looks.next(), now + looks.longest_wait());
    loop {
        tokio::select! {
            () = wakes.image(0) => looks.wake(tokio::time::Instant::now()),
            () = tokio::time::sleep_until(looks.next()) => {
                let now = tokio::time::Instant::now();
                looks.begin(now);
                if !store.wire.committed_runs().is_empty() {
                    return now;
                }
                looks.nothing(now, None);
            }
        }
    }
}

/// The answer never comes. The caller goes away at once, or it waits for five seconds first.
/// While it waits and while the connection settles, the runs are found as early as by a loop
/// that never rests. If they are committed after its closing, they are found a second later
/// than that and by as much as they were late, at most.
#[tokio::test]
async fn a_resting_loop_finds_a_commit_whose_answer_is_lost() {
    let gone_at_once = [130, 900, 2_130, 4_900, 5_100, 6_100, 12_100].map(|applied| (applied, 0));
    let gone_later = [130, 2_130, 4_900, 5_130, 9_900, 11_100].map(|applied| (applied, 5_000));
    // The outgoing work has the shortest pace of the loops that can rest, and the sticky tasks
    // have the longest.
    let cases = [100, 1_000].map(|pace| {
        let endings = gone_at_once.into_iter().chain(gone_later);
        endings.map(move |(applied, gone)| (applied, gone, pace))
    });
    for (applied, gone, pace) in cases.into_iter().flatten() {
        let case =
            format!("applied after {applied} ms, the caller gone after {gone} ms, pace {pace} ms");
        let [applied, gone, pace] = [applied, gone, pace].map(StdDuration::from_millis);
        let store = Store::start().await;
        // From now on the loop's wake-ups are kept for it.
        store.ears();
        let (runs, commit) = continued_run(&store);
        let commit = store.run_to("COMMIT", commit).await;

        // From here the server, the caller, the settler and the loop have one clock.
        tokio::time::pause();
        let sent = tokio::time::Instant::now();
        let applies = async {
            tokio::time::sleep(applied).await;
            store.wire.release_without_answer();
        };
        let closes = async {
            tokio::time::sleep(gone).await;
            commit.abort();
            store.closed().await;
            sent.elapsed()
        };
        let looks = found_by_a_resting_loop(&store, pace);
        let (found, closed, ()) = tokio::join!(looks, closes, applies);
        tokio::time::resume();

        let limit = gone + SETTLE_TIMEOUT;
        assert_eq!(store.wire.committed_runs(), runs, "{case}");
        assert_eq!(closed.as_secs(), limit.as_secs(), "{case}");
        let (found, late) = (found - sent, applied.saturating_sub(limit));
        let later = if late.is_zero() {
            pace
        } else {
            late + StdDuration::from_secs(1)
        };
        assert!(found <= applied + later, "{case}: found {found:?}");
        // A silent server would wait for this until the runtime ends.
        store.wire.close();
        store.wire.ended().await;
    }
}

/// A refusal within a tenth of a second tells the loops nothing. Before a later one they were
/// told ten times a second, and it adds nothing.
#[tokio::test]
async fn a_refusal_tells_the_loops_nothing_more() {
    for (refused, told) in [(50, BTreeSet::new()), (150, told_of_a_pair())] {
        let store = Store::start().await;
        let ears = store.ears();
        let (_, commit) = continued_run(&store);
        let commit = store.run_to("COMMIT", commit).await;
        tokio::time::pause();
        tokio::time::sleep(StdDuration::from_millis(refused)).await;
        assert_eq!(ears.kinds(), told, "{refused} ms, before the refusal");

        // The answer needs a moment to arrive, and the clock may not pass over that. A paused
        // clock stands still while a blocking task runs.
        let (arrived, arrives) = std::sync::mpsc::channel::<()>();
        let stands_still = tokio::task::spawn_blocking(move || arrives.recv());
        let message = "change conflicts with another transaction";
        store.wire.refuse_commits("40001", message);
        store.wire.release();
        let result = commit.await.unwrap();
        assert!(!matches!(result, Ok(PairCommitResult::Applied { .. })));
        assert_eq!(ears.kinds(), BTreeSet::new(), "{refused} ms");
        drop(arrived);
        assert!(stands_still.await.unwrap().is_err());
        tokio::time::resume();
    }
}
