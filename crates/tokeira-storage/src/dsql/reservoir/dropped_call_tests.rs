//! Repository calls that end in the middle of a statement: who gets their
//! connection next, and what is left of what they were writing.
//!
//! Each test runs one call of the run repository on a pool of one connection,
//! whose server holds the call's statement until the test says how it ends. The
//! clock is paused only while a caller or the settler waits for its limit.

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
    LeaseRepository, NodeSighting, PairCommitResult, RunRepository, WriteFence,
    atomic_successors_test_support::{pair, start},
    dsql::{DsqlConnectionDirector, DsqlPermit, DsqlRunRepository, MigrationRunner},
    wakes::contract::Ears,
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
        tokio::time::pause();
        let early = self.acquire().await;
        tokio::time::resume();
        assert!(early.is_err(), "{case}: handed out in mid-statement");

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
        let live = self.director.reservoir_for_tests().live();
        let closed = async {
            while live.count() > 0 {
                let changed = live.held_changed();
                tokio::pin!(changed);
                changed.as_mut().enable();
                if live.count() > 0 {
                    changed.await;
                }
            }
        };
        let closed = tokio::time::timeout(SETTLE_TIMEOUT * 2, closed).await;
        tokio::time::resume();
        assert!(closed.is_ok(), "{case}: the connection was never closed");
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
    for ending in [Ending::Answered, Ending::NeverRun, Ending::RunTooLate] {
        let store = Store::start().await;
        let ears = store.ears();
        let (runs, commit) = continued_run(&store);
        store.drop_at("COMMIT", commit).await;
        let case = format!("{ending:?}");
        assert_eq!(ears.kinds(), BTreeSet::new(), "{case}: before it is over");
        let expected = match ending {
            Ending::Answered => {
                store.assert_free_only_once_settled(&case).await;
                runs.to_vec()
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

/// A wake-up at the moment when the caller goes would be spent on looks that find nothing,
/// and the look that finds the runs would come late.
#[tokio::test]
async fn a_loop_hears_of_a_commit_without_a_caller_once_its_connection_is_done() {
    const SECOND: StdDuration = StdDuration::from_secs(1);
    for (settles, over, in_vain) in [
        (true, 2 * SECOND, vec![0, 1]),
        (false, SETTLE_TIMEOUT, vec![0, 1, 3]),
    ] {
        let store = Store::start().await;
        let ears = store.ears();
        let (_, commit) = continued_run(&store);
        store.drop_at("COMMIT", commit).await;

        // The times of the loop count from here.
        let mut looks = LookTimes::new(SECOND, SECOND, StdDuration::ZERO);
        let look = |looks: &mut LookTimes<StdDuration>| {
            let at = looks.next();
            looks.begin(at);
            let found = !store.wire.committed_runs().is_empty();
            looks.nothing(at, None);
            (at.as_secs(), found)
        };
        for at in in_vain {
            assert_eq!(look(&mut looks), (at, false));
            assert_eq!(ears.kinds(), BTreeSet::new(), "at {at} s");
        }
        assert!(looks.next() > over);

        if settles {
            store.assert_free_only_once_settled("at 2 s").await;
        } else {
            store.assert_closed_at_the_limit("at 5 s").await;
        }
        assert_eq!(ears.kinds(), told_of_a_pair(), "settles: {settles}");
        looks.wake(over);
        assert_eq!(look(&mut looks), (over.as_secs(), settles));
        if !settles {
            // The server runs it although the connection is closed.
            store.wire.release();
            store.wire.ended().await;
            assert_eq!(look(&mut looks), (over.as_secs() + 1, true));
        }
    }
}
