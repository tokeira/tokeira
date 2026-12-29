//! Exercise repository operations on real permits against a scripted PostgreSQL
//! server. The server sees transaction boundaries even when a borrower drops
//! the future before SQLx learns that BEGIN succeeded.
//!
//! Without a script, a conditional update of the routing generation changes no
//! row, so it loses its race and reports the current value. That is where a
//! second connection would never come: the operation would wait for the one it
//! holds itself. So it runs over a store whose connections are all in use but
//! one.

use std::{
    collections::HashMap,
    sync::{Arc, Mutex, OnceLock},
    time::{Duration, Instant},
};

use sqlx::{Connection, PgConnection};
use tokeira_types::{GenerationCounter, ShardEpoch, ShardId};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::Notify,
};

use crate::{
    ConnectionDirector, ControlRepository, CurrentExecutionConflictPolicy, DbClass,
    GenerationAdvanceResult, LeaseOutcome, LeaseRepository,
    answer::answer_within,
    dsql::{
        ClaimsLook, ConnectionControlLeaseRepository, ControlLeaseAcquireOutcome,
        ControlLeaseAcquireRequest, ControlLeaseError, DsqlConnectionAcquirer,
        DsqlConnectionDirector, DsqlPermit, DsqlPoolConfig, DsqlRunRepository, DsqlStore,
        HandoverFences, MIN_TARGET, MINIMUM_SERVED_VERSION, MigrationRunner,
        OWNER_ADMISSION_MARGIN, OWNER_LEASE_DURATION, OwnershipAdmissionGate, Reservoir,
        TOKEIRAD_OWNER,
        control_lease::tests::{claim_request, guard, identity},
        operation::ConnectionFlags,
    },
    lease::{FREE_SINCE, RENEWAL_ANSWER, RenewalUnanswered},
};

const CURRENT_GENERATION: i64 = 7;
const CLAIM_EXPIRY_MICROS: i64 = 360_000_000;
const CATALOG_ERROR: &[u8] = b"SERROR\0CXX000\0Msystem setting has changed (OC002)\0\0";
const SCHEMA_CONFLICT: &[u8] = b"SERROR\0C40001\0Mschema has been updated by another transaction, \
    please retry: (OC001)\0\0";

/// The lease that the server's fence read answers with.
pub(super) const HOME_OWNER: &str = "node";
pub(super) const HOME_EPOCH: i64 = 5;
/// How a commit's lock read and a deletion's begin.
const RUN_LOCK: &str = "SELECT transition_seq, history_size_bytes, state_";
/// How a read of a reset's preparation begins, and the count of a namespace's
/// workflow rules.
const PREPARATION_READ: &str = "SELECT preparation_id,request_key,";
const RULE_COUNT: &str = "SELECT COUNT(*) AS rule_count";
/// How the renewal of a server's claim ends, and no other statement.
const OWNER_RENEWED: &str = "THEN handover_requested_by END";
/// How the take of a server's claim ends.
const OWNER_TOOK: &str = "RETURNING fence_token, COALESCE(held_until, expires_at)";
/// Only the read of both claims, as a look makes it, asks for their names.
const CLAIMS_LOOK: &str = "now(), claim_name, holder_release";
/// How the read begins that a deletion of a CHASM execution makes of its root.
const NODE_ROOT: &str = "SELECT failover_version, transition_count\n";

// PostgreSQL's built-in type ids.
pub(super) const BYTEA: i32 = 17;
pub(super) const INT8: i32 = 20;
pub(super) const INT2: i32 = 21;
pub(super) const INT4: i32 = 23;
pub(super) const TEXT: i32 = 25;
pub(super) const BOOL: i32 = 16;
pub(super) const TIMESTAMPTZ: i32 = 1184;
pub(super) const UUID: i32 = 2950;

/// Far longer than the exchange takes; reached only if an operation waits on
/// itself.
pub(in crate::dsql) const HANG: Duration = Duration::from_secs(30);

/// A store whose connections are all taken by reads but one: an operation
/// finds one connection, and one that asked for a second while holding the
/// first would wait on itself.
async fn store_with_one_free_connection() -> (DsqlStore, Vec<DsqlPermit>) {
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        while let Ok((socket, _)) = listener.accept().await {
            tokio::spawn(serve(socket, Arc::default()));
        }
    });
    let store = DsqlStore::from_database_url_holding_for_tests(
        format!("postgres://tokeira@127.0.0.1:{port}/postgres?sslmode=disable"),
        DsqlPoolConfig::default(),
        MIN_TARGET,
    )
    .await
    .unwrap();
    let mut reads = Vec::new();
    for _ in 0..MIN_TARGET - 1 {
        reads.push(
            ConnectionDirector::acquire(store.connection_director(), DbClass::Read)
                .await
                .unwrap(),
        );
    }
    (store, reads)
}

#[tokio::test]
async fn a_lost_generation_advance_reads_the_current_generation_on_its_own_connection() {
    let (store, _reads) = store_with_one_free_connection().await;
    let outcome = tokio::time::timeout(
        HANG,
        store
            .run_repository()
            .advance_generation(GenerationCounter(1)),
    )
    .await
    .expect("a lost advance must not wait for a second connection")
    .unwrap();
    assert_eq!(
        outcome,
        GenerationAdvanceResult::Conflict(GenerationCounter(
            u64::try_from(CURRENT_GENERATION).unwrap()
        ))
    );
    store.shutdown().await.unwrap();
}

#[derive(Default)]
pub(in crate::dsql) enum Fault {
    #[default]
    None,
    Conflict,
    /// The named statement conflicts once, as after another session's schema
    /// change. The home has a new owner afterwards, which ends a retry, and a
    /// CHASM execution's root has moved on by one transition.
    SchemaConflict(&'static str),
    /// Every session refuses its first statements, whatever they are, so many
    /// of them: one for each schema change that the session hasn't met yet.
    SchemaChanges(u32),
    Catalog(&'static str),
    /// The first take of a claim commits and is answered with an error. The
    /// claim has this holder afterwards.
    ClaimCommit(&'static str),
    /// The take of a claim gets no answer to its commit.
    SilentCommit,
    /// This holder has taken the claim already.
    Taken(&'static str),
    /// The first take finds the claim released, and its commit conflicts. The
    /// claim has this holder afterwards.
    RefusedTake(&'static str),
    /// Nobody holds the server's claim or the embedded engine's. These are their
    /// counters, and a take raises the first.
    Free(Mutex<[i64; 2]>),
    Fenced,
    Takeover,
    Disconnect,
    HoldBegin,
    /// The connection stays open, but this operation never gets an answer.
    Silent(&'static str),
    /// This release's migrations are recorded.
    Recorded,
    /// None of this release's migrations is prepared yet, and this owner holds
    /// the lease on their preparation.
    HeldPreparation(String),
    /// The store holds one preparation of a reset, with these columns and no
    /// rows of its run. The second transaction that reads the home's fence
    /// conflicts once.
    PurgeConflict(Box<[Vec<u8>; 12]>),
    /// The store holds the rows of these answers and no others. Every write
    /// succeeds, and changes none of them. Only a DELETE with an answer of its
    /// own removes as many rows as that has. The test itself changes them with
    /// [`Script::commit_elsewhere`].
    Answers(Vec<Answer>),
}

/// The columns of a row in PostgreSQL's binary format.
pub(super) type StoredRow = Vec<Option<Vec<u8>>>;

/// The answer to every statement that contains a text. The script records such a
/// statement under that text.
pub(in crate::dsql) struct Answer {
    pub(super) statement: &'static str,
    /// The name and the type id of each column.
    pub(super) columns: &'static [(&'static str, i32)],
    /// The rows, or `None` for a read that fails.
    pub(super) rows: Option<Vec<StoredRow>>,
}

#[derive(Default)]
pub(in crate::dsql) struct Script {
    fault: Fault,
    committed_elsewhere: OnceLock<Vec<Answer>>,
    events: Mutex<Vec<&'static str>>,
    deletes: Mutex<Vec<Bound>>,
    began: Notify,
    resume: Notify,
}

/// A statement and its parameters in PostgreSQL's binary format.
pub(super) type Bound = (String, Vec<Vec<u8>>);

impl Script {
    fn event(&self, event: &'static str) {
        self.events.lock().unwrap().push(event);
    }

    /// Every DELETE that [`Fault::Answers`] has answered, on all sessions.
    pub(super) fn deletes(&self) -> Vec<Bound> {
        self.deletes.lock().unwrap().clone()
    }

    /// How often `event` has happened, on all sessions.
    pub(super) fn count(&self, event: &str) -> usize {
        let events = self.events.lock().unwrap();
        events.iter().filter(|happened| **happened == event).count()
    }

    pub(in crate::dsql) fn check(&self, expected: &[&str]) {
        assert_eq!(*self.events.lock().unwrap(), expected);
    }

    /// As [`check`](Self::check), for transactions that an error ended. SQLx
    /// queues the rollback and sends it with the connection's next use or ping,
    /// so it can arrive after another connection's BEGIN, or not at all.
    pub(super) fn check_failed_transactions(&self, expected: &[&str]) {
        let mut events = self.events.lock().unwrap().clone();
        events.retain(|event| *event != "ROLLBACK");
        assert_eq!(events, expected);
    }

    /// The holder, fence and expiry of the claim that a fault is about, before
    /// and after its take.
    fn claim(&self, taken: bool) -> Option<(&'static str, i64, i64)> {
        let released = |fence| {
            let since = FREE_SINCE - time::macros::datetime!(2000-01-01 0:00 UTC);
            ("released", fence, since.whole_seconds() * 1_000_000)
        };
        let holder = match &self.fault {
            Fault::ClaimCommit(holder) | Fault::Taken(holder) | Fault::RefusedTake(holder) => {
                *holder
            }
            Fault::SilentCommit => "nobody asks",
            Fault::Free(fences) => return Some(released(fences.lock().unwrap()[0])),
            _ => return None,
        };
        Some(if taken {
            (holder, 5, CLAIM_EXPIRY_MICROS)
        } else if matches!(self.fault, Fault::RefusedTake(_)) {
            released(4)
        } else {
            ("previous", 4, 0)
        })
    }

    /// Put `answers` in the place of [`Fault::Answers`], once, as a commit on
    /// another connection does: a transaction that has begun doesn't see it.
    pub(super) fn commit_elsewhere(&self, answers: Vec<Answer>) {
        assert!(self.committed_elsewhere.set(answers).is_ok());
    }

    /// What a statement or a transaction reads that begins now.
    fn stored(&self) -> &[Answer] {
        match (&self.fault, self.committed_elsewhere.get()) {
            (_, Some(answers)) | (Fault::Answers(answers), None) => answers,
            _ => &[],
        }
    }

    /// The statements refused by [`Fault::SchemaChanges`], on all sessions.
    pub(super) fn refused(&self) -> usize {
        let events = self.events.lock().unwrap();
        events.iter().filter(|event| **event == "refused").count()
    }
}

/// A store whose connections all lead to one script. It has a few of them, so
/// that one which is retired or being settled keeps no later operation waiting.
pub(super) async fn scripted_store(fault: Fault) -> (DsqlStore, Arc<Script>) {
    const CONNECTIONS: usize = 4;
    let script = Arc::new(Script {
        fault,
        ..Default::default()
    });
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = script.clone();
    tokio::spawn(async move {
        while let Ok((socket, _)) = listener.accept().await {
            tokio::spawn(serve(socket, server.clone()));
        }
    });
    let reservoir = Reservoir::idle_for_tests(Default::default());
    for _ in 0..CONNECTIONS {
        let connection = PgConnection::connect(&format!(
            "postgres://tokeira@{addr}/postgres?sslmode=disable"
        ))
        .await
        .unwrap();
        reservoir.add_ready_for_tests(connection);
    }
    let store = DsqlStore::from_director(
        DsqlConnectionDirector::start(reservoir).unwrap(),
        DsqlPoolConfig::default().into(),
    )
    .await
    .unwrap();
    (store, script)
}

pub(in crate::dsql) async fn session(fault: Fault) -> (PgConnection, Arc<Script>) {
    let script = Arc::new(Script {
        fault,
        ..Default::default()
    });
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = script.clone();
    tokio::spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        serve(socket, server).await;
    });
    let connection = PgConnection::connect(&format!(
        "postgres://tokeira@{addr}/postgres?sslmode=disable"
    ))
    .await
    .unwrap();
    (connection, script)
}

async fn startup(fault: Fault) -> (DsqlStore, Arc<Script>, ConnectionFlags) {
    startup_beside(Fault::None, fault).await
}

async fn startup_beside(other: Fault, fault: Fault) -> (DsqlStore, Arc<Script>, ConnectionFlags) {
    let reservoir = Reservoir::idle_for_tests(Default::default());
    // The top connection gets the fault. The other supplies the control
    // replacement after a disconnect.
    reservoir.add_ready_for_tests(session(other).await.0);
    let (connection, script) = session(fault).await;
    let flags = reservoir.add_ready_for_tests(connection);
    let store = DsqlStore::from_director(
        DsqlConnectionDirector::start(reservoir).unwrap(),
        DsqlPoolConfig::default().into(),
    )
    .await
    .unwrap();
    (store, script, flags)
}

#[tokio::test]
async fn prepare_to_take_rechecks_the_prefix_after_a_recording_conflict() {
    let (store, script, _) = startup(Fault::Conflict).await;
    store.run_repository().prepare_to_take().await.unwrap();
    script.check(&[
        "BEGIN", "prefix", "record", "ROLLBACK", "BEGIN", "prefix", "COMMIT",
    ]);
}

#[tokio::test]
async fn prepare_to_take_retires_a_socket_lost_while_recording() {
    let (store, script, flags) = startup(Fault::Disconnect).await;
    let error = store.run_repository().prepare_to_take().await.unwrap_err();
    assert!(crate::outage::breaks_connection(&error), "{error:#}");
    script.check(&["BEGIN", "prefix", "record"]);
    assert!(flags.is_broken());
    assert_eq!(
        store.run_repository().current_generation().await.unwrap(),
        GenerationCounter(7)
    );
    assert_eq!(store.connection_director().ready_connections(), 1);
}

// Supply a real permit checked out before the operation. Its own BEGIN
// guard must protect it even without the operation's later cancellation mark.
#[derive(Debug)]
struct CheckedOut(Mutex<Option<DsqlPermit>>);

#[async_trait::async_trait]
impl DsqlConnectionAcquirer for CheckedOut {
    async fn acquire(&self, class: DbClass) -> anyhow::Result<DsqlPermit> {
        assert_eq!(class, DbClass::Control);
        Ok(self.0.lock().unwrap().take().unwrap())
    }
}

#[tokio::test]
async fn prepare_to_take_cancelled_during_begin_settles_before_reuse() {
    let (store, script, _) = startup(Fault::HoldBegin).await;
    let director = store.connection_director();
    let permit = ConnectionDirector::acquire(director, DbClass::Control)
        .await
        .unwrap();
    // The other connection is in use, so the next borrower can only get the
    // interrupted session.
    let _other = ConnectionDirector::acquire(director, DbClass::Read)
        .await
        .unwrap();
    let repo = DsqlRunRepository::new_with_acquirer(
        Arc::new(CheckedOut(Mutex::new(Some(permit)))),
        1,
        1,
        CurrentExecutionConflictPolicy::Reject,
        time::Duration::seconds(30),
    )
    .unwrap();
    tokio::time::timeout(HANG, async {
        tokio::select! {
            () = script.began.notified() => {},
            result = repo.prepare_to_take() => panic!("BEGIN was unanswered: {result:?}"),
        }
        assert_eq!(
            director.ready_connections(),
            0,
            "the interrupted session returned before settlement"
        );
        let next = ConnectionDirector::acquire(director, DbClass::Control);
        tokio::pin!(next);
        tokio::select! {
            biased;
            result = &mut next => panic!("control admission returned during BEGIN: {result:?}"),
            () = std::future::ready(()) => {}
        }
        script.resume.notify_one();
        let mut borrower = next.await.unwrap();
        script.check(&["BEGIN", "ROLLBACK"]);
        borrower.connection().unwrap().ping().await.unwrap();
    })
    .await
    .expect("the interrupted session must settle");
}

/// The abandoned connection came back last and lies on top of the ready ones,
/// so the next attempt meets it first. The other one shows that the abandoned
/// attempt committed after all.
#[tokio::test]
async fn an_unanswered_recording_is_repeated_on_another_connection() {
    let (store, script, _) = startup_beside(Fault::Recorded, Fault::Silent("record")).await;
    let repo = store.run_repository();
    tokio::time::timeout(HANG, async {
        tokio::select! {
            () = script.began.notified() => {},
            result = repo.prepare_to_take() => panic!("nothing answered it: {result:?}"),
        }
        repo.prepare_to_take().await
    })
    .await
    .expect("the next attempt must not use the silent connection")
    .unwrap();
    script.check(&["BEGIN", "prefix", "record"]);
}

/// The renewal of the script's lease, which ends in half a minute.
async fn renew_lease(store: &DsqlStore) -> anyhow::Result<LeaseOutcome> {
    store
        .run_repository()
        .renew_bundle(
            ShardId(1),
            HOME_OWNER.into(),
            ShardEpoch(HOME_EPOCH as u64),
            "node:1".into(),
            Some(tokio::time::Instant::now() + HANG),
        )
        .await
}

const RENEWED: LeaseOutcome = LeaseOutcome::Renewed {
    epoch: ShardEpoch(HOME_EPOCH as u64),
};

#[tokio::test]
async fn an_unanswered_renewal_gives_way_to_one_on_another_connection() {
    let (store, script, _) = startup(Fault::Silent("lease_renew")).await;
    let renewal = renew_lease(&store);
    tokio::pin!(renewal);
    tokio::select! {
        () = script.began.notified() => {},
        result = &mut renewal => panic!("nothing answered it: {result:?}"),
    }
    // Only the time to answer is left to pass.
    tokio::time::pause();
    let asked = tokio::time::Instant::now();
    let error = renewal.await.unwrap_err();
    assert!(error.is::<RenewalUnanswered>(), "{error:#}");
    // A timer fires at the next whole millisecond.
    assert!(asked.elapsed() <= RENEWAL_ANSWER + Duration::from_millis(1));
    tokio::time::resume();
    let ready = store.connection_director().ready_connections();
    assert_eq!(ready, 1, "the silent connection was given back");
    assert_eq!(renew_lease(&store).await.unwrap(), RENEWED);
}

#[tokio::test]
async fn a_renewal_waits_for_its_connection_longer_than_for_its_answer() {
    let (store, ..) = startup(Fault::None).await;
    let director = store.connection_director();
    let first = ConnectionDirector::acquire(director, DbClass::Read)
        .await
        .unwrap();
    let _second = ConnectionDirector::acquire(director, DbClass::Read)
        .await
        .unwrap();
    let renewal = renew_lease(&store);
    tokio::pin!(renewal);
    tokio::time::pause();
    let waited = tokio::time::timeout(3 * RENEWAL_ANSWER, &mut renewal).await;
    assert!(waited.is_err(), "it gave up its place: {waited:?}");
    tokio::time::resume();
    drop(first);
    assert_eq!(renewal.await.unwrap(), RENEWED);
}

/// The store holds as many connections as a node starts with, so a wait for one
/// has no end of its own.
#[tokio::test]
async fn the_limit_for_an_answer_leaves_out_the_wait_for_a_connection() {
    const LIMIT: Duration = Duration::from_secs(30);
    let reservoir = Reservoir::idle_for_tests(Default::default());
    for _ in 1..MIN_TARGET {
        reservoir.add_ready_for_tests(session(Fault::None).await.0);
    }
    let (silent, script) = session(Fault::Silent("record")).await;
    reservoir.add_ready_for_tests(silent);
    let director = Arc::new(DsqlConnectionDirector::start(reservoir).unwrap());
    let store = DsqlStore::over_for_tests(director).await.unwrap();
    let mut held = Vec::new();
    for _ in 0..MIN_TARGET {
        let permit = ConnectionDirector::acquire(store.connection_director(), DbClass::Read).await;
        held.push(permit.unwrap());
    }

    let repo = store.run_repository();
    let call = answer_within(LIMIT, repo.prepare_to_take());
    tokio::pin!(call);
    tokio::time::pause();
    let waited = tokio::time::timeout(2 * LIMIT, &mut call).await;
    assert!(waited.is_err(), "it gave up its place: {waited:?}");
    tokio::time::resume();
    // The silent connection lay on top, so it was taken first.
    drop(held.swap_remove(0));
    tokio::select! {
        () = script.began.notified() => {},
        answer = &mut call => panic!("nothing answered it: {answer:?}"),
    }
    // Only the time to answer is left to pass.
    tokio::time::pause();
    let asked = tokio::time::Instant::now();
    assert!(call.await.is_none());
    assert!(asked.elapsed() <= LIMIT);
}

/// What a server that runs alone asks about the claim.
#[derive(Clone, Copy, Debug)]
enum Request {
    Renew,
    Release,
    /// While another process has it.
    Look,
}

/// Each with its name in the script.
const REQUESTS: [(Request, &str); 3] = [
    (Request::Renew, "owner_renew"),
    (Request::Release, "owner_release"),
    (Request::Look, "owner_look"),
];

async fn ask_about_the_claim(store: &DsqlStore, request: Request) -> Result<(), ControlLeaseError> {
    let repository = ConnectionControlLeaseRepository::new();
    let director = store.connection_director();
    let mut guard = guard(TOKEIRAD_OWNER, Instant::now());
    let gate = OwnershipAdmissionGate::for_guard(&guard);
    let (lease, margin) = (OWNER_LEASE_DURATION, OWNER_ADMISSION_MARGIN);
    let deadline = Instant::now() + HANG;
    let asked = match request {
        Request::Renew => repository
            .renew_past_gate(director, &mut guard, lease, margin, &gate, deadline)
            .await
            .map(|renewed| renewed.map(drop)),
        Request::Release => {
            repository
                .release_past_gate(director, &guard, &gate, deadline)
                .await
        }
        Request::Look => repository
            .look_past_gate(director, TOKEIRAD_OWNER, &identity(), deadline)
            .await
            .map(|looked| looked.map(drop)),
    };
    asked.expect("a connection is ready")
}

/// The dead connection lies on top of the ready ones and served a moment ago, so
/// nobody pings it before the next try gets it.
#[tokio::test]
async fn a_request_about_the_claim_meets_a_dead_connection_only_once() {
    for (request, operation) in REQUESTS {
        let (store, script, _) = startup(Fault::Disconnect).await;
        let error = ask_about_the_claim(&store, request).await.unwrap_err();
        assert!(matches!(error, ControlLeaseError::Database(_)), "{error}");
        let ready = store.connection_director().ready_connections();
        assert_eq!(ready, 1, "the dead connection was given back");
        ask_about_the_claim(&store, request)
            .await
            .expect("the other connection answers");
        script.check(&[operation]);
    }
}

#[tokio::test]
async fn a_request_about_the_claim_keeps_a_connection_that_answered() {
    for fault in [|| Fault::None, || Fault::Fenced, || Fault::Conflict] {
        for (request, _) in REQUESTS {
            let (store, ..) = startup(fault()).await;
            // Whatever the answer was.
            let _ = ask_about_the_claim(&store, request).await;
            assert_eq!(store.connection_director().ready_connections(), 2);
        }
    }
}

fn claim_of_a_server() -> ControlLeaseAcquireRequest {
    ControlLeaseAcquireRequest {
        claim_name: TOKEIRAD_OWNER.into(),
        holder_release: Some("1.0.0"),
        owner_id: "node".into(),
        ..claim_request()
    }
}

/// An attempt that has used up its time is dropped, also while its commit waits
/// for the answer. The other connection shows that the commit took the claim.
#[tokio::test]
async fn a_claim_taken_without_an_answer_is_taken_again_at_once() {
    let claim = claim_of_a_server();
    for (holder, own) in [("node", true), ("other", false)] {
        let (store, script, _) = startup_beside(Fault::Taken(holder), Fault::SilentCommit).await;
        let director = store.connection_director();
        // A server that comes back after it had the store under counter 4.
        let fences = HandoverFences::default();
        fences.remember([4, 0]);
        let leases = ConnectionControlLeaseRepository::for_listener(fences.clone(), true);
        let look = async |leases: &ConnectionControlLeaseRepository| {
            let deadline = claim.acquire_deadline;
            let look = leases.look_past_gate(director, TOKEIRAD_OWNER, &claim.cluster, deadline);
            look.await.expect("a connection").expect("an answer")
        };
        let held = |look: &ClaimsLook| matches!(look, ClaimsLook::Held { owner_id, .. } if owner_id == holder);
        assert_eq!(leases.unanswered_claim(), None, "nothing was sent");
        tokio::time::timeout(HANG, async {
            tokio::select! {
                () = script.began.notified() => {},
                result = leases.acquire_past_gate(director, &claim) => {
                    panic!("nothing answered it: {result:?}")
                }
            }
            let expired = Some(ControlLeaseAcquireOutcome::ExpiredTakeover);
            assert_eq!(leases.unanswered_claim(), expired);
            assert_eq!(fences.get(), [4, 0]);
            // Another start doesn't know that nothing runs under that claim.
            assert!(held(&look(&ConnectionControlLeaseRepository::new()).await));
            let seen = look(&leases).await;
            let taken = leases.acquire_past_gate(director, &claim).await;
            let taken = taken.expect("a connection");
            if !own {
                assert!(held(&seen), "{seen:?}");
                assert!(
                    matches!(&taken, Err(ControlLeaseError::Busy { owner_id, .. }) if owner_id == holder),
                    "{taken:?}"
                );
                return;
            }
            assert_eq!(seen, ClaimsLook::Free);
            let guard = taken.expect("it is its own");
            assert_eq!(guard.fence_token(), 6);
            assert_eq!(fences.get(), [6, 0], "its next wait knows this one");
            assert_eq!(leases.unanswered_claim(), None, "it was answered");
            // The writes of the holder before it are still to be waited out.
            assert!(guard.quiescence_deadline().is_some());
            // From here on something may run under it.
            assert!(held(&look(&leases).await));
        })
        .await
        .expect("the other connection answers");
        script.check(&["BEGIN", "lock", "lock", "take", "COMMIT"]);
    }
}

/// A conflict proves that the commit left nothing. So it is no take without an
/// answer, and one before it is remembered as it was.
#[tokio::test]
async fn a_refused_take_changes_nothing_in_what_is_remembered() {
    let claim = claim_of_a_server();
    // Any other error can follow a commit that took the claim.
    for (fault, may_hold) in [
        (Fault::RefusedTake("other"), false),
        (Fault::ClaimCommit("node"), true),
    ] {
        let (store, script, _) = startup(fault).await;
        let leases = ConnectionControlLeaseRepository::new();
        let taking = leases.acquire_past_gate(store.connection_director(), &claim);
        let taken = tokio::time::timeout(HANG, taking).await;
        let taken = taken.expect("an answer").expect("a connection");
        let error = taken.expect_err("another has it, or nobody knows");
        assert_eq!(script.count("take"), 1, "{error:?}");
        assert_eq!(leases.unanswered_claim().is_some(), may_hold, "{error:?}");
    }

    let (store, script, _) = startup_beside(Fault::RefusedTake("node"), Fault::SilentCommit).await;
    let director = store.connection_director();
    let leases = ConnectionControlLeaseRepository::new();
    let guard = tokio::time::timeout(HANG, async {
        tokio::select! {
            () = script.began.notified() => {},
            result = leases.acquire_past_gate(director, &claim) => {
                panic!("nothing answered it: {result:?}")
            }
        }
        leases.acquire_past_gate(director, &claim).await
    })
    .await
    .expect("the other connection answers")
    .expect("a connection")
    .expect("the first one had taken it");
    assert_eq!(guard.fence_token(), 6);
    // Only the first one had found an expired holder, whose writes are still to
    // be waited out.
    assert!(guard.quiescence_deadline().is_some());
}

/// From the first take over the release and one wait after the other, as a
/// process goes that hands over, takes the store back and loses it before it
/// serves.
#[tokio::test]
async fn only_another_holder_ends_a_return() {
    let claim = claim_of_a_server();
    // The counter that another holder moves: the server's or the engine's.
    for other in [0, 1] {
        let (store, script) = scripted_store(Fault::Free(Mutex::new([5, 2]))).await;
        let Fault::Free(counters) = &script.fault else {
            unreachable!("the script given above")
        };
        let director = store.connection_director();
        let fences = HandoverFences::default();
        let leases = ConnectionControlLeaseRepository::for_listener(fences.clone(), false);
        let held = leases
            .acquire_past_gate(director, &claim)
            .await
            .expect("a connection")
            .expect("it was free");
        // An engine of 0.9.1 came and went before the recording.
        counters.lock().unwrap()[1] += 1;
        leases
            .release_past_gate(
                director,
                &held,
                &OwnershipAdmissionGate::for_guard(&held),
                Instant::now() + HANG,
            )
            .await
            .expect("a connection")
            .expect("it was held");
        let returns = async || {
            ConnectionControlLeaseRepository::for_listener(fences.clone(), true)
                .acquire_past_gate(director, &claim)
                .await
                .expect("a connection")
        };
        for own in [7, 8] {
            assert_eq!(returns().await.expect("its own").fence_token(), own);
        }
        counters.lock().unwrap()[other] += 1;
        let refused = returns().await.expect_err("another process had it");
        assert!(
            matches!(refused, ControlLeaseError::TakenSinceRelease),
            "{refused:?}"
        );
    }
}

/// A prepared statement: its text and the parameter types its `Parse` named.
struct Statement {
    query: String,
    parameter_types: Vec<u8>,
}

async fn serve(mut socket: TcpStream, script: Arc<Script>) {
    let Ok(length) = socket.read_i32().await else {
        return;
    };
    let mut startup = vec![0; usize::try_from(length - 4).unwrap()];
    if socket.read_exact(&mut startup).await.is_err() {
        return;
    }
    let mut reply = Vec::new();
    message(&mut reply, b'R', &0_i32.to_be_bytes());
    message(
        &mut reply,
        b'K',
        &[1_i32.to_be_bytes(), 2_i32.to_be_bytes()].concat(),
    );
    message(&mut reply, b'Z', b"I");
    if socket.write_all(&reply).await.is_err() {
        return;
    }

    let mut statements: HashMap<Vec<u8>, Statement> = HashMap::new();
    let mut portal = String::new();
    let mut parameters = Vec::new();
    let mut status = b'I';
    let mut injected = matches!(script.fault, Fault::Recorded | Fault::Taken(_));
    let mut refused = 0;
    let mut skip_to_sync = false;
    // What the open transaction reads. DSQL has no weaker isolation than this.
    let mut snapshot: Option<&[Answer]> = None;
    loop {
        let Ok(tag) = socket.read_u8().await else {
            return;
        };
        let Ok(length) = socket.read_i32().await else {
            return;
        };
        let mut body = vec![0; usize::try_from(length - 4).unwrap()];
        if socket.read_exact(&mut body).await.is_err() {
            return;
        }
        let mut reply = Vec::new();
        if skip_to_sync && tag != b'S' {
            continue;
        }
        let stored = snapshot.unwrap_or_else(|| script.stored());
        match tag {
            b'Q' => {
                let query = std::str::from_utf8(cstring(&body).0)
                    .unwrap()
                    .trim_end_matches(';');
                match query {
                    "BEGIN"
                        if !injected && matches!(script.fault, Fault::SchemaConflict("BEGIN")) =>
                    {
                        script.event("refused");
                        injected = true;
                        message(&mut reply, b'E', SCHEMA_CONFLICT);
                        message(&mut reply, b'Z', &[status]);
                        if socket.write_all(&reply).await.is_err() {
                            return;
                        }
                        continue;
                    }
                    "BEGIN"
                    | "BEGIN ISOLATION LEVEL REPEATABLE READ"
                    | "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY" => {
                        script.event("BEGIN");
                        status = b'T';
                        snapshot = Some(script.stored());
                        if matches!(script.fault, Fault::HoldBegin) {
                            script.began.notify_one();
                            script.resume.notified().await;
                        }
                    }
                    "ROLLBACK" => {
                        script.event("ROLLBACK");
                        status = b'I';
                        snapshot = None;
                    }
                    "COMMIT"
                        if !injected
                            && matches!(
                                script.fault,
                                Fault::SchemaConflict("COMMIT") | Fault::RefusedTake(_)
                            ) =>
                    {
                        // A refused commit ends the transaction.
                        script.event("refused");
                        injected = true;
                        status = b'I';
                        message(&mut reply, b'E', SCHEMA_CONFLICT);
                        message(&mut reply, b'Z', &[status]);
                        if socket.write_all(&reply).await.is_err() {
                            return;
                        }
                        continue;
                    }
                    "COMMIT" => {
                        assert_eq!(status, b'T');
                        script.event("COMMIT");
                        status = b'I';
                        snapshot = None;
                        if matches!(script.fault, Fault::SilentCommit) {
                            script.began.notify_one();
                            std::future::pending::<()>().await;
                        }
                    }
                    _ => panic!("unexpected simple query {query}"),
                }
                if query == "COMMIT" && !injected && matches!(script.fault, Fault::ClaimCommit(_)) {
                    // The transaction ended. SQLx will queue a rollback on
                    // the error, but it cannot undo this committed take.
                    injected = true;
                    message(&mut reply, b'E', CATALOG_ERROR);
                } else {
                    message(&mut reply, b'C', &body);
                }
                message(&mut reply, b'Z', &[status]);
            }
            // Parse: statement name, query, parameter count, parameter types.
            b'P' => {
                let (name, rest) = cstring(&body);
                let (query, rest) = cstring(rest);
                statements.insert(
                    name.to_vec(),
                    Statement {
                        query: String::from_utf8(query.to_vec()).unwrap(),
                        parameter_types: rest.to_vec(),
                    },
                );
                message(&mut reply, b'1', &[]);
            }
            b'D' => {
                let (name, _) = cstring(&body[1..]);
                let statement = &statements[name];
                message(&mut reply, b't', &statement.parameter_types);
                match answer_to(stored, &statement.query) {
                    Some(answer) => describe_columns(&mut reply, answer.columns),
                    None => describe(&mut reply, &statement.query),
                }
            }
            // Bind the unnamed portal to a statement.
            b'B' => {
                let (_portal, rest) = cstring(&body);
                let (name, rest) = cstring(rest);
                portal.clone_from(&statements[name].query);
                parameters = bound_parameters(rest);
                message(&mut reply, b'2', &[]);
            }
            b'E' if matches!(script.fault, Fault::SchemaChanges(changes) if refused < changes) => {
                refused += 1;
                script.event("refused");
                skip_to_sync = true;
                if status == b'T' {
                    status = b'E';
                }
                message(&mut reply, b'E', SCHEMA_CONFLICT);
            }
            b'E' if answer_to(stored, &portal).is_some_and(|answer| answer.rows.is_none()) => {
                skip_to_sync = true;
                if status == b'T' {
                    status = b'E';
                }
                message(&mut reply, b'E', CATALOG_ERROR);
            }
            b'E' => {
                let operation = if portal.starts_with("INSERT INTO schema_version") {
                    Some("record")
                } else if portal.contains("CREATE TABLE IF NOT EXISTS schema_version") {
                    Some("schema_version")
                } else if portal.starts_with("CREATE TABLE IF NOT EXISTS schema_compatibility") {
                    Some("schema_compatibility")
                } else if portal.starts_with("CREATE TABLE IF NOT EXISTS tokeira_control_lease") {
                    Some("tokeira_control_lease")
                } else if portal.starts_with("CREATE TABLE IF NOT EXISTS prepared_migration") {
                    Some("prepared_migration")
                } else if portal.starts_with("UPDATE tokeira_control_lease SET expires_at") {
                    Some("renew")
                } else if portal.starts_with("UPDATE tokeira_control_lease SET owner_id = NULL") {
                    Some("release")
                } else if portal.starts_with("UPDATE tokeira_control_lease SET owner_id = $2") {
                    Some("take")
                } else if portal.ends_with(OWNER_RENEWED) {
                    Some("owner_renew")
                } else if portal.starts_with("UPDATE tokeira_control_lease SET")
                    && portal.contains("owner_id = CASE")
                {
                    Some("owner_release")
                } else if portal.contains(CLAIMS_LOOK) {
                    Some("owner_look")
                } else if portal == super::FENCE_READ {
                    Some("home_fence")
                } else if portal == super::leases::RENEW_LEASE {
                    Some("lease_renew")
                } else if portal.starts_with(RUN_LOCK) {
                    Some("run_lock")
                } else if portal.starts_with(NODE_ROOT) {
                    Some("node_root")
                } else {
                    None
                };
                if let Some(operation) = operation {
                    script.event(operation);
                    if !injected && matches!(script.fault, Fault::Disconnect) {
                        return;
                    }
                    if matches!(script.fault, Fault::Silent(target) if target == operation) {
                        script.began.notify_one();
                        std::future::pending::<()>().await;
                    }
                    let conflict = match script.fault {
                        Fault::Conflict => true,
                        Fault::Catalog(target) | Fault::SchemaConflict(target) => {
                            target == operation
                        }
                        Fault::Takeover => matches!(operation, "renew" | "release"),
                        Fault::PurgeConflict(_) => {
                            operation == "home_fence" && script.count(operation) == 2
                        }
                        _ => false,
                    };
                    if !injected && conflict {
                        injected = true;
                        skip_to_sync = true;
                        if status == b'T' {
                            status = b'E';
                        }
                        let error: &[u8] = match script.fault {
                            Fault::Conflict => b"SERROR\0C40001\0Mserialization failure\0\0",
                            Fault::SchemaConflict(_) | Fault::PurgeConflict(_) => SCHEMA_CONFLICT,
                            _ => CATALOG_ERROR,
                        };
                        message(&mut reply, b'E', error);
                    } else if matches!(
                        operation,
                        "home_fence" | "run_lock" | "node_root" | "owner_look"
                    ) {
                        answer(&mut reply, &portal, &parameters, &script, stored, injected);
                    } else if matches!(
                        operation,
                        "renew"
                            | "owner_renew"
                            | "lease_renew"
                            | "release"
                            | "owner_release"
                            | "take"
                    ) {
                        if matches!(script.fault, Fault::Takeover | Fault::Fenced) {
                            message(&mut reply, b'C', b"UPDATE 0\0");
                        } else {
                            let expiry = CLAIM_EXPIRY_MICROS.to_be_bytes();
                            if portal.ends_with(OWNER_TOOK) {
                                let fence = match &script.fault {
                                    Fault::Free(fences) => {
                                        let mut fences = fences.lock().unwrap();
                                        fences[0] += 1;
                                        fences[0]
                                    }
                                    _ => i64::from(injected) + 5,
                                };
                                row(&mut reply, &[&fence.to_be_bytes(), &expiry]);
                            } else if operation == "owner_renew" {
                                row(&mut reply, &[&expiry, b"successor"]);
                            } else if matches!(operation, "renew" | "take") {
                                row(&mut reply, &[&expiry]);
                            }
                            message(&mut reply, b'C', b"UPDATE 1\0");
                        }
                    } else if portal.contains("CREATE TABLE") {
                        message(&mut reply, b'C', b"CREATE TABLE\0");
                    } else {
                        message(&mut reply, b'C', b"INSERT 0 1\0");
                    }
                } else {
                    if let Some(answer) = answer_to(stored, &portal) {
                        script.event(answer.statement);
                    }
                    answer(&mut reply, &portal, &parameters, &script, stored, injected);
                }
            }
            b'C' => message(&mut reply, b'3', &[]),
            b'S' => {
                skip_to_sync = false;
                message(&mut reply, b'Z', &[status]);
            }
            _ => return,
        }
        if socket.write_all(&reply).await.is_err() {
            return;
        }
    }
}

fn message(buffer: &mut Vec<u8>, tag: u8, body: &[u8]) {
    buffer.push(tag);
    buffer.extend(i32::try_from(body.len() + 4).unwrap().to_be_bytes());
    buffer.extend(body);
}

fn cstring(bytes: &[u8]) -> (&[u8], &[u8]) {
    let end = bytes.iter().position(|byte| *byte == 0).unwrap();
    (&bytes[..end], &bytes[end + 1..])
}

fn describe(reply: &mut Vec<u8>, sql: &str) {
    let types: &[i32] = if sql.contains("routing_generation") || sql.starts_with(RULE_COUNT) {
        &[INT8]
    } else if sql.starts_with(PREPARATION_READ) {
        &[
            UUID, TEXT, UUID, UUID, BYTEA, UUID, UUID, INT2, INT4, BYTEA, BYTEA, INT4,
        ]
    } else if sql == super::FENCE_READ {
        &[TEXT, INT8]
    } else if sql.starts_with(NODE_ROOT) {
        &[INT8, INT8]
    } else if sql == super::commit::LOCK_HOT_SQL {
        &[INT8, INT8, INT4, INT2, INT8]
    } else if sql.starts_with(RUN_LOCK) {
        // A deletion reads the state under the same lock.
        &[INT8, INT8, BYTEA, INT4]
    } else if sql.starts_with("SELECT version,") || sql.starts_with("SELECT schema_version,") {
        &[INT4, TEXT, TEXT]
    } else if sql.starts_with("SELECT EXISTS") {
        &[BOOL]
    } else if sql.starts_with("SELECT now()") || sql.ends_with("RETURNING expires_at") {
        &[TIMESTAMPTZ]
    } else if sql.ends_with(OWNER_RENEWED) {
        &[TIMESTAMPTZ, TEXT]
    } else if sql.ends_with(OWNER_TOOK) {
        &[INT8, TIMESTAMPTZ]
    } else if sql.starts_with("SELECT cluster_id") && !sql.contains("held_until") {
        &[TEXT, TEXT, TEXT, INT8, TIMESTAMPTZ, TIMESTAMPTZ]
    } else if sql.contains(CLAIMS_LOOK) {
        &[
            TEXT,
            TEXT,
            TEXT,
            INT8,
            TIMESTAMPTZ,
            TIMESTAMPTZ,
            INT4,
            TIMESTAMPTZ,
            TEXT,
            TEXT,
        ]
    } else if sql.starts_with("SELECT cluster_id") {
        &[
            TEXT,
            TEXT,
            TEXT,
            INT8,
            TIMESTAMPTZ,
            TIMESTAMPTZ,
            INT4,
            TIMESTAMPTZ,
        ]
    } else {
        message(reply, b'n', &[]);
        return;
    };
    // The one count that its caller reads by name.
    let name = if sql.starts_with(RULE_COUNT) {
        "rule_count"
    } else {
        "column"
    };
    let columns: Vec<_> = types.iter().map(|oid| (name, *oid)).collect();
    describe_columns(reply, &columns);
}

fn describe_columns(reply: &mut Vec<u8>, columns: &[(&str, i32)]) {
    let mut body = i16::try_from(columns.len()).unwrap().to_be_bytes().to_vec();
    for (name, oid) in columns {
        body.extend(name.as_bytes());
        body.push(0);
        body.extend(0_i32.to_be_bytes());
        body.extend(0_i16.to_be_bytes());
        body.extend(oid.to_be_bytes());
        body.extend((-1_i16).to_be_bytes());
        body.extend((-1_i32).to_be_bytes());
        body.extend(0_i16.to_be_bytes());
    }
    message(reply, b'T', &body);
}

fn row(reply: &mut Vec<u8>, fields: &[&[u8]]) {
    let mut body = i16::try_from(fields.len()).unwrap().to_be_bytes().to_vec();
    for field in fields {
        body.extend(i32::try_from(field.len()).unwrap().to_be_bytes());
        body.extend(*field);
    }
    message(reply, b'D', &body);
}

/// The parameters in a `Bind` after its statement: their format codes, all binary, and
/// then each with its length. The columns wanted follow.
fn bound_parameters(body: &[u8]) -> Vec<Vec<u8>> {
    let int2 = |at: usize| usize::from(u16::from_be_bytes([body[at], body[at + 1]]));
    let mut at = 2 + 2 * int2(0);
    let count = int2(at);
    at += 2;
    let mut parameters = Vec::with_capacity(count);
    for _ in 0..count {
        let length = i32::from_be_bytes(body[at..at + 4].try_into().unwrap());
        at += 4;
        // NULL has the length -1.
        let length = usize::try_from(length).unwrap_or(0);
        parameters.push(body[at..at + length].to_vec());
        at += length;
    }
    parameters
}

/// The rows that a page of an outbound scan asks for. Any other statement gets every row.
///
/// A page reads one range of rows or unites several, and each has its order and its limit.
/// A condition with a parameter must compare one column with it, as DSQL takes any other
/// for a filter. A condition without one isn't tested.
///
/// Columns are compared as they are encoded, which is right for UUIDs, text, and numbers of
/// one width that aren't negative.
fn page_of<'a>(answer: &'a Answer, sql: &str, parameters: &[Vec<u8>]) -> Vec<&'a StoredRow> {
    let rows: Vec<_> = answer.rows.iter().flatten().collect();
    if !(sql.contains("source_home=$1") && sql.contains(" LIMIT $")) {
        return rows;
    }
    let column = |row: &'a StoredRow, name: &str| {
        let at = answer
            .columns
            .iter()
            .position(|(column, _)| *column == name);
        let at = at.unwrap_or_else(|| panic!("{name} is no column in {sql}"));
        row[at].as_deref().unwrap()
    };
    let parameter = |number: &str| parameters[number.parse::<usize>().unwrap() - 1].as_slice();
    let holds = |row: &'a StoredRow, condition: &str| {
        let (left, number) = condition.split_once('$').unwrap();
        let name = left.trim_end_matches(['<', '>', '=']);
        let order = column(row, name).cmp(parameter(number));
        match &left[name.len()..] {
            "=" => order.is_eq(),
            "<" => order.is_lt(),
            "<=" => order.is_le(),
            ">" => order.is_gt(),
            other => panic!("{other} in {sql}"),
        }
    };
    // `order` is what follows ` ORDER BY `: the columns, and the number of the limit.
    let first_of = |mut rows: Vec<&'a StoredRow>, order: &str| {
        let (columns, limit) = order.split_once(" LIMIT $").unwrap();
        let place = |row: &'a StoredRow| -> Vec<_> {
            columns.split(',').map(|name| column(row, name)).collect()
        };
        rows.sort_by_key(|row| place(row));
        let number = limit.split(')').next().unwrap();
        let limit = i64::from_be_bytes(parameter(number).try_into().unwrap());
        rows.truncate(usize::try_from(limit).unwrap());
        rows
    };
    let (ranges, united) = match sql.split_once(") AS ranges ORDER BY ") {
        Some((ranges, order)) => (ranges, Some(order)),
        None => (sql, None),
    };
    let mut found = Vec::new();
    for range in ranges.split(" UNION ALL ") {
        let (_, range) = range.split_once(" WHERE ").unwrap();
        let (conditions, order) = range.split_once(" ORDER BY ").unwrap();
        let bounds: Vec<_> = conditions
            .split(" AND ")
            .filter(|condition| condition.contains('$'))
            .collect();
        let mut rows = rows.clone();
        rows.retain(|row| bounds.iter().all(|condition| holds(row, condition)));
        found.extend(first_of(rows, order));
    }
    let Some(order) = united else {
        return found;
    };
    // The whole rows are looked up after that, so they need the order once more.
    let (columns, _) = order.split_once(" LIMIT $").unwrap();
    assert!(sql.ends_with(&format!(" ORDER BY {columns}")), "{sql}");
    first_of(found, order)
}

/// The first of the stored answers that is for this statement.
fn answer_to<'a>(stored: &'a [Answer], sql: &str) -> Option<&'a Answer> {
    stored.iter().find(|answer| sql.contains(answer.statement))
}

/// The rows that are stored for a statement, or the count of a write.
fn stored_rows(
    reply: &mut Vec<u8>,
    sql: &str,
    parameters: &[Vec<u8>],
    script: &Script,
    stored: &[Answer],
) {
    let answer = answer_to(stored, sql);
    let rows = answer
        .map(|answer| page_of(answer, sql, parameters))
        .unwrap_or_default();
    // The text of an answer to a read can be part of a DELETE too.
    let removes = answer
        .filter(|answer| answer.statement.starts_with("DELETE"))
        .map_or(1, |_| rows.len());
    for fields in rows {
        let mut body = i16::try_from(fields.len()).unwrap().to_be_bytes().to_vec();
        for field in fields {
            let length = field
                .as_ref()
                .map_or(-1, |field| i32::try_from(field.len()).unwrap());
            body.extend(length.to_be_bytes());
            body.extend(field.as_deref().unwrap_or_default());
        }
        message(reply, b'D', &body);
    }
    let removed = format!("DELETE {removes}\0");
    let tag = match sql.split_whitespace().next().unwrap() {
        "SELECT" => "SELECT 1\0",
        "INSERT" => "INSERT 0 1\0",
        "DELETE" => {
            let bound = (sql.to_owned(), parameters.to_vec());
            script.deletes.lock().unwrap().push(bound);
            removed.as_str()
        }
        _ => "UPDATE 1\0",
    };
    message(reply, b'C', tag.as_bytes());
}

fn answer(
    reply: &mut Vec<u8>,
    sql: &str,
    parameters: &[Vec<u8>],
    script: &Script,
    stored: &[Answer],
    injected: bool,
) {
    if matches!(script.fault, Fault::Answers(_)) {
        return stored_rows(reply, sql, parameters, script, stored);
    }
    if let Fault::PurgeConflict(record) = &script.fault {
        if sql == super::FENCE_READ {
            row(reply, &[HOME_OWNER.as_bytes(), &HOME_EPOCH.to_be_bytes()]);
        } else if sql.starts_with(PREPARATION_READ) {
            row(reply, &record.each_ref().map(Vec::as_slice));
        }
        // No other table has a row.
        message(reply, b'C', b"SELECT 0\0");
        return;
    }
    if matches!(script.fault, Fault::SchemaChanges(_)) {
        if sql.starts_with("INSERT") {
            message(reply, b'C', b"INSERT 0 1\0");
            return;
        }
        if sql.starts_with(RULE_COUNT) {
            row(reply, &[&0_i64.to_be_bytes()]);
            message(reply, b'C', b"SELECT 1\0");
            return;
        }
    }
    if sql.starts_with("UPDATE routing_generation") {
        message(reply, b'C', b"UPDATE 0\0");
        return;
    }
    if sql.starts_with("INSERT INTO tokeira_control_lease") {
        message(reply, b'C', b"INSERT 0 1\0");
        return;
    }
    if sql.starts_with(RUN_LOCK) {
        message(reply, b'C', b"SELECT 0\0");
        return;
    }
    if sql.starts_with("DELETE FROM chasm_") {
        message(reply, b'C', b"DELETE 1\0");
        return;
    }
    if sql.starts_with(NODE_ROOT) {
        let transition = i64::from(injected) + 1;
        row(reply, &[&1_i64.to_be_bytes(), &transition.to_be_bytes()]);
        message(reply, b'C', b"SELECT 1\0");
        return;
    }
    if sql == super::FENCE_READ {
        let moved = injected || matches!(script.fault, Fault::Fenced);
        let (owner, epoch) = if moved {
            ("successor", HOME_EPOCH + 1)
        } else {
            (HOME_OWNER, HOME_EPOCH)
        };
        row(reply, &[owner.as_bytes(), &epoch.to_be_bytes()]);
    } else if sql.starts_with("SELECT generation") {
        row(reply, &[&CURRENT_GENERATION.to_be_bytes()]);
    } else if sql.starts_with("SELECT cluster_id")
        && let Some((owner, mut fence, expiry)) = script.claim(injected)
    {
        let look = sql.contains(CLAIMS_LOOK);
        let of_a_server = sql.contains("held_until");
        if !look {
            script.event("lock");
            // A server's take locks both claims, the other kind's second. Few
            // scripts have a row for that one.
            if of_a_server && script.count("lock").is_multiple_of(2) {
                let Fault::Free(fences) = &script.fault else {
                    message(reply, b'C', b"SELECT 0\0");
                    return;
                };
                fence = fences.lock().unwrap()[1];
            }
        }
        let cluster = identity();
        let (fence, expiry) = (fence.to_be_bytes(), expiry.to_be_bytes());
        let (version, now) = (0_i32.to_be_bytes(), 0_i64.to_be_bytes());
        let mut fields: Vec<&[u8]> = vec![
            cluster.cluster_id.as_bytes(),
            cluster.cluster_arn.as_bytes(),
            owner.as_bytes(),
            &fence,
            &expiry,
        ];
        if of_a_server {
            fields.extend([&expiry[..], &version[..]]);
        }
        fields.push(&now);
        if look {
            fields.push(TOKEIRAD_OWNER.as_bytes());
            fields.push(b"1.0.0");
        }
        row(reply, &fields);
    } else if sql.starts_with("SELECT cluster_id")
        && let Fault::HeldPreparation(owner) = &script.fault
    {
        script.event("lock");
        let (fence, expiry, now) = (4_i64, CLAIM_EXPIRY_MICROS, 0_i64);
        row(
            reply,
            &[
                b"schema-prepare",
                b"schema-prepare",
                owner.as_bytes(),
                &fence.to_be_bytes(),
                &expiry.to_be_bytes(),
                &now.to_be_bytes(),
            ],
        );
    } else if sql.starts_with("SELECT version,") {
        // A competing recorder published the whole prefix before our retry.
        let prepared = sql.contains("FROM prepared_migration");
        if !prepared {
            script.event("prefix");
        }
        let unprepared = matches!(script.fault, Fault::HeldPreparation(_));
        for file in MigrationRunner::embedded().dry_run().unwrap() {
            let new = file.version > MINIMUM_SERVED_VERSION;
            if (new && !injected) == prepared && !(new && unprepared) {
                row(
                    reply,
                    &[
                        &file.version.to_be_bytes(),
                        file.name.as_bytes(),
                        file.checksum.as_bytes(),
                    ],
                );
            }
        }
    } else if sql.starts_with("SELECT EXISTS(SELECT 1 FROM tokeira_control_lease") {
        script.event("fence");
        // Stop apply_decision at the fence after the last bootstrap DDL.
        let lost = injected && matches!(script.fault, Fault::Catalog("schema_compatibility"));
        row(reply, &[&[u8::from(!lost)]]);
    } else if sql.starts_with("SELECT EXISTS") {
        row(reply, &[&[1]]);
    } else if sql.starts_with("SELECT now()") {
        row(reply, &[&0_i64.to_be_bytes()]);
    } else {
        // Any read may run into a schema change. It finds an empty table then.
        assert!(
            matches!(script.fault, Fault::SchemaChanges(_))
                || sql.starts_with("SELECT schema_version,")
                || sql.starts_with("SELECT cluster_id"),
            "{sql}"
        );
        message(reply, b'C', b"SELECT 0\0");
        return;
    }
    message(reply, b'C', b"SELECT 1\0");
}
