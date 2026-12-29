//! Several processes share one claim and a paused clock. Only the store,
//! listener and work durations are scripted. The real wait, build, renewal
//! and drain tasks compete for the row. The two-row races belong to storage,
//! and the separate Sim exercises different clocks and asymmetric delays.
//!
//! Times in schedules and traces are milliseconds from the same origin.
//! Tokio jumps to each timer (including every 250 ms look), so no rounding
//! to a simulation step can decide a race at the ten-second boundary.

use std::{
    future::ready,
    io,
    ops::Range,
    sync::{MutexGuard, OnceLock},
};

use proptest::prelude::*;
use tokeira_storage::{
    StorageClosed,
    dsql::{EXPIRED_TAKEOVER_QUIESCENCE, OwnershipAdmissionState, SchemaCompatibilityError},
    lease::{FAR_EXPIRY, FREE_SINCE},
};
use tokeira_types::{
    ShardId,
    data_version::{DATA_VERSION, DataVersion},
};
use tokio::{
    runtime::Builder,
    task::{AbortHandle, JoinSet},
    time::Instant as Clock,
};

use super::*;
use crate::{
    alone::{ShardTake, ShardTakes},
    membership_stop::MembershipStop,
    node_stop::NodeStorage,
    server_stop::ServerStop,
    start_stop::{StoppedDuringStart, before_stop, build_under_claim},
    successor::{TakenOver, build_in_turn, wait_for_claim},
};

const OLD: &str = "0.9.1";
const CURRENT: &str = "0.10.0";
const NEXT: &str = "0.11.0";
const SHARDS: u32 = 3;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    Ordinary,
    Successor,
    Embedded,
}

#[derive(Debug, Clone, Copy)]
enum End {
    Stay,
    Stop(u64),
    Kill(u64),
}

#[derive(Debug, Clone)]
struct Plan {
    kind: Kind,
    release: &'static str,
    start: u64,
    end: End,
    cut: Range<u64>,
    prepare: u64,
    build: u64,
    record: u64,
    recover: u64,
    drain: u64,
    host_delay: Option<u64>,
    first_attempt_after: u64,
    // How long the statement runs that is sent as the gate opens.
    first_statement: u64,
    address_busy_until: u64,
    lose_release_reply: bool,
    // When two unlocked looks saw a free row, order the locked attempts.
    wins_race: Option<bool>,
}

impl Plan {
    fn ordinary(release: &'static str, start: u64) -> Self {
        Self {
            kind: Kind::Ordinary,
            release,
            start,
            end: End::Stay,
            cut: 0..0,
            prepare: 0,
            build: 0,
            record: 0,
            recover: 1_000,
            drain: 0,
            host_delay: None,
            first_attempt_after: 0,
            first_statement: 10_000,
            address_busy_until: 0,
            lose_release_reply: false,
            wins_race: None,
        }
    }

    fn successor(release: &'static str, start: u64) -> Self {
        Self {
            kind: Kind::Successor,
            ..Self::ordinary(release, start)
        }
    }

    fn last_event(&self) -> u64 {
        let end = match self.end {
            End::Stay => self.start,
            End::Stop(at) | End::Kill(at) => at,
        };
        end.max(self.cut.end)
            .max(self.address_busy_until)
            .max(self.first_attempt_after)
    }
}

#[derive(Debug)]
struct Row {
    name: &'static str,
    owner: Option<String>,
    fence: u64,
    engine_fence: i64,
    expires_at: OffsetDateTime,
    held_until: Option<OffsetDateTime>,
    data_version: Option<DataVersion>,
    holder_release: Option<&'static str>,
    request: Option<(usize, OffsetDateTime)>,
}

impl Row {
    // LOCK_CLAIM_SQL and acquisition_outcome in dsql/control_lease.rs @ v0.9.1
    // cannot see the real expiry hidden by decide_marks in control_lease/ownership.rs.
    fn expiry(&self, legacy: bool) -> OffsetDateTime {
        if legacy {
            self.expires_at
        } else {
            self.held_until.unwrap_or(self.expires_at)
        }
    }

    // This row stands for both claims, so its counter moves with a take of
    // either. The other one moves only for an engine that looks at no claim
    // but its own.
    fn fences(&self) -> [i64; 2] {
        [self.fence.try_into().unwrap(), self.engine_fence]
    }

    // TAKE and RENEW in control_lease/ownership.rs select the column at
    // statement time. A recording can fall between the take and renewal.
    fn extend(&mut self, legacy: bool, at: OffsetDateTime) {
        let expiry = at + OWNER_LEASE_DURATION;
        if !legacy && self.data_version.is_some() {
            self.held_until = Some(expiry);
        } else {
            self.expires_at = expiry;
        }
    }
}

#[derive(Debug, Default)]
struct Trace {
    owner: String,
    listening: bool,
    looks: usize,
    looked_at: u64,
    busy: Vec<u64>,
    asked: Vec<(u64, String)>,
    notified: Vec<u64>,
    eligible: Option<(String, u64)>,
    joining_build: bool,
    binds: Vec<u64>,
    took: Vec<u64>,
    opened: Vec<u64>,
    landed: Vec<u64>,
    recorded: Vec<u64>,
    release_attempts: Vec<u64>,
    released: Vec<u64>,
    idle: bool,
    failed: bool,
    refused_schema: bool,
    gate: Option<OwnershipAdmissionGate>,
    renewal: Option<AbortHandle>,
    recovery: Option<watch::Receiver<Stage>>,
    may_release: bool,
}

impl Trace {
    fn open(&self) -> bool {
        self.gate
            .as_ref()
            .is_some_and(|gate| gate.state() == OwnershipAdmissionState::Open)
    }
}

struct Store {
    row: Row,
    recorded: bool,
    traces: Vec<Trace>,
    // Claim acquisition may precede old commits. Taking a shard may not.
    first_shard_fence: u64,
    contenders: [CancellationToken; 2],
}

#[derive(Clone)]
struct Process {
    id: usize,
    plan: Plan,
    origin: Instant,
    store: Arc<Mutex<Store>>,
}

fn ms(n: u64) -> StdDuration {
    StdDuration::from_millis(n)
}

fn deadline() -> Instant {
    now() + StdDuration::try_from(OWNER_LEASE_DURATION - OWNER_ADMISSION_MARGIN).unwrap()
}

impl Process {
    fn db(&self) -> MutexGuard<'_, Store> {
        self.store.lock().unwrap()
    }

    fn time(&self) -> u64 {
        (now() - self.origin).as_millis().try_into().unwrap()
    }

    fn date(&self) -> OffsetDateTime {
        time::macros::datetime!(2030-01-01 0:00 UTC) + (now() - self.origin)
    }

    fn disconnected(&self) -> bool {
        self.plan.cut.contains(&self.time())
    }

    fn legacy(&self) -> bool {
        self.plan.release == OLD
    }

    fn name(&self) -> &'static str {
        if self.plan.kind == Kind::Embedded {
            EMBEDDED_OWNER
        } else {
            TOKEIRAD_OWNER
        }
    }

    // decide_look and live_holder in control_lease/ownership.rs. A look
    // takes no lock across the attempt, even on an apparently free row.
    fn look(&self, start: &AloneStart) -> Result<ClaimsLook> {
        let mut db = self.db();
        if start.returning.is_none() {
            assert!(db.traces[self.id].listening, "look before preparation");
        }
        db.traces[self.id].looks += 1;
        db.traces[self.id].looked_at = self.time();
        if self.disconnected() {
            return Err(StorageClosed.into());
        }
        let row = &db.row;
        let expires_at = row.expiry(false);
        Ok(match &row.owner {
            Some(owner) if expires_at > self.date() => ClaimsLook::Held {
                claim_name: row.name,
                owner_id: owner.clone(),
                holder_release: row.holder_release.map(str::to_owned),
                expires_at,
            },
            _ => ClaimsLook::Free,
        })
    }

    fn ask(&self, owner: String) -> Result<bool> {
        let mut db = self.db();
        db.traces[self.id].asked.push((self.time(), owner.clone()));
        if self.disconnected() {
            return Err(StorageClosed.into());
        }
        // request_handover in control_lease/ownership.rs compares the owner
        // again. A delayed request cannot follow a changed owner.
        if db.row.owner.as_ref() != Some(&owner) || db.row.expiry(false) <= self.date() {
            return Ok(false);
        }
        db.row.request = Some((self.id, self.date()));
        Ok(true)
    }

    async fn attempt(
        &self,
        start: &AloneStart,
        repository: &ConnectionControlLeaseRepository,
    ) -> Result<(Attempt, Option<NodeClaim>)> {
        until(Some(self.origin + ms(self.plan.first_attempt_after))).await;
        let race = self
            .plan
            .wins_race
            .filter(|_| start.returning.is_some() || self.plan.kind == Kind::Successor);
        let [both, settled] = self.db().contenders.clone();
        match race {
            Some(true) => both.cancelled().await,
            Some(false) => {
                both.cancel();
                settled.cancelled().await;
            }
            None => {}
        }
        let result = self.locked_take(start, repository);
        if race == Some(true) {
            settled.cancel();
        }
        result
    }

    fn locked_take(
        &self,
        start: &AloneStart,
        repository: &ConnectionControlLeaseRepository,
    ) -> Result<(Attempt, Option<NodeClaim>)> {
        if self.disconnected() {
            return Err(StorageClosed.into());
        }
        let mut db = self.db();
        if self.plan.kind == Kind::Successor || start.returning.is_some() {
            assert!(db.traces[self.id].listening, "attempt before binding");
        }
        let row = &mut db.row;
        let expires_at = row.expiry(self.legacy());
        if let Some(owner) = &row.owner
            && expires_at > self.date()
        {
            let owner_id = owner.clone();
            db.traces[self.id].busy.push(self.time());
            return Ok((
                Attempt::Busy {
                    owner_id,
                    expires_at,
                },
                None,
            ));
        }
        // decide_take and TAKE in control_lease/ownership.rs, and
        // ACQUIRE_CLAIM_SQL in dsql/control_lease.rs @ v0.9.1. A legacy
        // writer touches neither the release number nor a pending request.
        let expired = row.owner.is_some() && expires_at != FREE_SINCE;
        if self.legacy() {
            row.fence += 1;
        } else {
            assert!(row.data_version.unwrap_or_default() <= DATA_VERSION);
            // The real repository compares the counters, and remembers them.
            let mut fences = row.fences();
            repository.take_for_tests(&mut fences)?;
            row.fence = fences[0].try_into().unwrap();
            row.holder_release = Some(start.release);
            row.request = None;
        }
        row.owner = Some(start.owner().to_owned());
        row.name = self.name();
        row.extend(self.legacy(), self.date());
        let fence = row.fence;
        let quiescence_deadline =
            expired.then(|| now() + StdDuration::try_from(EXPIRED_TAKEOVER_QUIESCENCE).unwrap());
        let trace = &mut db.traces[self.id];
        assert_eq!(trace.owner, start.owner(), "a return changed the owner");
        trace.took.push(self.time());
        trace.may_release = false;
        trace.recovery = Some(start.watch());
        drop(db);
        start.took(
            self.name(),
            expired.then(|| self.date() + EXPIRED_TAKEOVER_QUIESCENCE),
        );
        let claim = self.renewing(start, repository, fence, quiescence_deadline);
        Ok((
            Attempt::Acquired {
                quiescence_deadline,
            },
            Some(claim),
        ))
    }

    fn renewing(
        &self,
        start: &AloneStart,
        repository: &ConnectionControlLeaseRepository,
        fence: u64,
        quiescence: Option<Instant>,
    ) -> NodeClaim {
        let hold = Hold::acquired(deadline(), quiescence);
        let (phase_tx, phase) = watch::channel(hold.phase());
        let (handover_tx, handover) = watch::channel(None);
        let stop = CancellationToken::new();
        let drain_on_loss = Arc::new(Mutex::new(None));
        // Only storage can construct an expired ControlLeaseGuard. Keep the
        // gate private until run_claim calls ClaimRow::open, the point at
        // which StoredClaim would call finish_quiescence on that guard.
        let gate = OwnershipAdmissionGate::new(OwnershipAdmissionState::Open);
        let row = Held {
            process: self.clone(),
            repository: repository.clone(),
            fence,
            stop: start.stop().clone(),
            quiescence,
        };
        if quiescence.is_none() {
            row.open(&gate, now());
        }
        let confirmed = ConfirmedClaim::acquired(BootInstant::now());
        let task = tokio::spawn(run_claim(
            ClaimTask {
                row,
                gate: gate.clone(),
                hold,
                confirmed: Arc::clone(&confirmed),
                stop: stop.clone(),
                phase: phase_tx,
                handover: handover_tx,
                drain_on_loss: drain_on_loss.clone(),
            },
            Some(start.watch()),
        ));
        self.db().traces[self.id].renewal = Some(task.abort_handle());
        NodeClaim {
            gate,
            confirmed,
            phase,
            handover,
            stop,
            drain_on_loss,
            task: Some(task),
        }
    }

    fn statement(&self, gate: &OwnershipAdmissionGate, length: u64) {
        let permit = gate.admit().unwrap();
        let process = self.clone();
        let fence = self.db().row.fence;
        let lands = now() + ms(length);
        // This task belongs to the store. Killing the client cannot drop
        // its permit or cancel a commit already on the way.
        tokio::spawn(async move {
            until(Some(lands)).await;
            let mut db = process.db();
            assert!(
                db.first_shard_fence <= fence,
                "late commit from {}",
                process.id
            );
            db.traces[process.id].landed.push(process.time());
            drop(permit);
        });
    }
}

struct Held {
    process: Process,
    repository: ConnectionControlLeaseRepository,
    fence: u64,
    stop: CancellationToken,
    quiescence: Option<Instant>,
}

impl Held {
    fn owns(&self, db: &Store) -> bool {
        db.row.fence == self.fence
            && db.row.owner.as_ref() == Some(&db.traces[self.process.id].owner)
    }
}

impl ClaimRow for Held {
    fn claim_name(&self) -> &str {
        self.process.name()
    }

    fn open(&self, gate: &OwnershipAdmissionGate, _: Instant) -> bool {
        let p = &self.process;
        let mut db = p.db();
        // Closing and fencing only remove admissions. Checking each edge
        // that can add one catches even an overlap within one clock tick.
        assert!(db.traces.iter().all(|t| !t.open()), "two gates open");
        assert!(!p.legacy() || !db.recorded, "legacy gate after recording");
        assert!(self.owns(&db));
        let trace = &mut db.traces[p.id];
        if self.quiescence.is_some() {
            assert!(
                p.time() >= trace.took.last().unwrap() + 300_000,
                "early admission"
            );
        }
        trace.gate = Some(gate.clone());
        trace.opened.push(p.time());
        drop(db);
        p.statement(gate, p.plan.first_statement);
        true
    }

    async fn renew(
        &mut self,
        _: &OwnershipAdmissionGate,
        _: Instant,
    ) -> Result<(Instant, Option<String>), RequestFailure> {
        let p = &self.process;
        if p.disconnected() {
            return Err(RequestFailure::Other(StorageClosed.into()));
        }
        let mut db = p.db();
        // RENEW_CLAIM_SQL in dsql/control_lease.rs @ v0.9.1 checks only
        // expires_at. RENEW in control_lease/ownership.rs also returns the
        // recent writer using the same store timestamp as the renewal.
        if !self.owns(&db) || db.row.expiry(p.legacy()) <= p.date() {
            return Err(RequestFailure::Fenced);
        }
        db.row.extend(p.legacy(), p.date());
        let request = db
            .row
            .request
            .filter(|&(_, at)| !p.legacy() && at >= p.date() - time::Duration::seconds(15));
        let writer = request.map(|(id, _)| db.traces[id].owner.clone());
        let trace = &mut db.traces[p.id];
        let tried = matches!(&*trace.recovery.as_ref().unwrap().borrow(), Stage::Taking(t) if t.each_tried());
        trace.eligible = writer.clone().filter(|_| tried).map(|who| (who, p.time()));
        Ok((deadline(), writer))
    }

    async fn release(
        &mut self,
        gate: &OwnershipAdmissionGate,
        _: Instant,
    ) -> Result<(), RequestFailure> {
        let p = &self.process;
        let mut db = p.db();
        let trace = &mut db.traces[p.id];
        trace.release_attempts.push(p.time());
        assert!(
            self.stop.is_cancelled() || trace.may_release,
            "unsolicited release"
        );
        assert!(!trace.open());
        assert_eq!(gate.in_flight(), 0, "released before the final statement");
        assert!(!trace.joining_build, "a failed build outlived its claim");
        if p.disconnected() {
            // run_claim @ v0.9.1 ends after its single failed release.
            // A terminal answer here leaves the same row to expire.
            return Err(if p.legacy() {
                RequestFailure::Fenced
            } else {
                RequestFailure::Other(StorageClosed.into())
            });
        }
        if !self.owns(&db) {
            return Err(RequestFailure::Fenced);
        }
        // RELEASE_CLAIM_SQL in dsql/control_lease.rs @ v0.9.1 and RELEASE
        // in control_lease/ownership.rs. A marked row keeps its far expiry.
        if !p.legacy() {
            self.repository.release_for_tests(db.row.fences());
            db.row.holder_release = None;
        }
        if !p.legacy() && db.row.data_version.is_some() {
            db.row.owner = Some("released".into());
            db.row.held_until = Some(FREE_SINCE);
        } else {
            db.row.owner = None;
            db.row.expires_at = p.date();
        }
        db.traces[p.id].released.push(p.time());
        if p.plan.lose_release_reply {
            return Err(RequestFailure::Other(anyhow!("reply lost")));
        }
        Ok(())
    }
}

impl Process {
    async fn take(&self, start: &AloneStart, waiting: bool) -> Result<(NodeClaim, ())> {
        start.enter(Part::Claim);
        let repository = &repository_of_a_wait(start);
        let attempt = |_| self.attempt(start, repository);
        let give_back = |claim: NodeClaim| async move {
            let _ = claim.shut_down().await;
        };
        let claim = if waiting {
            let target = OnceLock::new();
            let look = || async {
                let answer = self.look(start)?;
                // Check the writer against the first successful observation
                // of this turn, independently of later changes to the row.
                target.get_or_init(|| match &answer {
                    ClaimsLook::Held {
                        claim_name,
                        owner_id,
                        holder_release: Some(release),
                        ..
                    } if start.returning.is_none()
                        && owner_id != start.owner()
                        && release == CURRENT
                        && start.release == NEXT =>
                    {
                        Some((*claim_name, owner_id.clone()))
                    }
                    _ => None,
                });
                if let Some(back) = start.returning
                    && back.released.elapsed() == ms(9_750)
                {
                    // The free answer crosses the deadline. It cannot
                    // authorize either a bind or a take at its new time.
                    until(Some(now() + ms(250))).await;
                }
                Ok(answer)
            };
            let ask = |claim, owner: String| {
                assert_eq!(target.get(), Some(&Some((claim, owner.clone()))));
                ready(self.ask(owner))
            };
            let listen = || {
                let after = start.returning.unwrap().released.into_std() - self.origin;
                let mut db = self.db();
                let looked_at = db.traces[self.id].looked_at;
                assert!(ms(looked_at) >= after + ms(10_000), "old look");
                let binds = &mut db.traces[self.id].binds;
                if let Some(&last) = binds.last() {
                    assert!(looked_at >= last + 250, "no fresh look before rebinding");
                }
                binds.push(self.time());
                ready(if self.time() < self.plan.address_busy_until {
                    Err(io::Error::from(io::ErrorKind::AddrInUse).into())
                } else {
                    db.traces[self.id].listening = true;
                    Ok(())
                })
            };
            wait_for_claim(start, ask, look, attempt, give_back, listen).await?
        } else {
            // after_attempt in node_claim.rs @ v0.9.1 uses the same five
            // second retries through the eightieth second.
            until_acquired(start, attempt, give_back).await?
        };
        let mut claim = claim.ok_or(StoppedDuringStart {
            step: "taking the claim",
        })?;
        if let Err(error) =
            before_stop(start.stop(), "quiescence", claim.wait_until_serving()).await
        {
            crate::release_node_claim_after_failed_start(Some(claim)).await;
            return Err(error);
        }
        start.enter(Part::Build);
        Ok((claim, ()))
    }

    async fn record(&self, start: &AloneStart, gate: &OwnershipAdmissionGate) -> Result<()> {
        // A stop can cancel preparation. Once sent, a recording still
        // holds a permit and the stop has to wait for the answer.
        let _permit = gate.admit()?;
        until(Some(now() + ms(self.plan.record))).await;
        if self.disconnected() {
            return Err(StorageClosed.into());
        }
        let mut db = self.db();
        if db.row.owner.as_deref() != Some(start.owner()) || db.row.expiry(false) <= self.date() {
            return Err(SchemaCompatibilityError::Fenced.into());
        }
        // decide_marks and mark in control_lease/ownership.rs.
        // The schema check and the mark change in one commit.
        if !db.recorded {
            db.row.held_until = Some(db.row.expires_at);
            db.row.expires_at = FAR_EXPIRY;
            db.row.data_version = Some(DATA_VERSION);
            db.recorded = true;
        }
        db.traces[self.id].recorded.push(self.time());
        Ok(())
    }

    async fn build(&self, start: &AloneStart, mut claim: NodeClaim) -> (NodeClaim, Result<()>) {
        let gate = claim.gate.clone();
        let result = build_under_claim(&mut claim, start.stop(), |ending| async move {
            before_stop(&ending, "building", async {
                until(Some(now() + ms(self.plan.build))).await;
                Ok(())
            })
            .await?;
            if self.disconnected() {
                return Err(StorageClosed.into());
            }
            if !self.legacy() {
                start.enter(Part::Record);
                let waits = self.plan.kind == Kind::Ordinary && start.returning.is_none();
                crate::prepare_self_assignment(waits.then_some(start), &ending, || {
                    self.record(start, &gate)
                })
                .await?;
            }
            let mut db = self.db();
            db.first_shard_fence = db.row.fence;
            start.recorded(SHARDS);
            Ok(())
        })
        .await;
        if let Err(error) = &result {
            self.db().traces[self.id].may_release = true;
            if error.is::<StorageClosed>()
                && (self.plan.kind == Kind::Successor || start.returning.is_some())
            {
                let tasks = [
                    crate::RuntimeShutdownHandle::new(),
                    crate::RuntimeShutdownHandle::new(),
                ];
                let ending = tasks[0].cancellation_token();
                let p = self.clone();
                p.db().traces[p.id].joining_build = true;
                drop(tasks[0].spawn(async move {
                    ending.cancelled().await;
                    p.db().traces[p.id].joining_build = false;
                }));
                start.builds(tasks);
            }
        }
        (claim, result)
    }

    async fn recover(&self, start: &AloneStart) {
        let begun = now();
        let mut takes = ShardTakes::all_waiting(SHARDS);
        for shard in 0..2 {
            until(Some(begun + ms(self.plan.recover * (shard + 1) / 2))).await;
            takes.set(ShardId(shard as u32), ShardTake::Recovered);
            start.publish(takes.clone());
        }
        takes.set(
            ShardId(2),
            ShardTake::Failed {
                since: Clock::now(),
                error: "permanent failure".into(),
            },
        );
        start.publish(takes);
        std::future::pending().await
    }

    async fn handover(&self, start: &AloneStart, claim: &NodeClaim) {
        let writer = claim.requested().await;
        {
            let mut db = self.db();
            let trace = &mut db.traces[self.id];
            assert_eq!(
                trace.eligible,
                Some((writer, self.time())),
                "ineligible request"
            );
            trace.notified.push(self.time());
        }
        if self.plan.kind == Kind::Embedded {
            until(self.plan.host_delay.map(|delay| now() + ms(delay))).await;
            start.stop().cancel();
        }
    }

    async fn serve(&self, start: &AloneStart, claim: NodeClaim) -> Result<Option<Clock>> {
        let lost = CancellationToken::new();
        claim.drain_on_loss(lost.clone());
        let requested = tokio::select! {
            biased;
            () = start.stop().cancelled() => false,
            () = lost.cancelled() => false,
            () = self.handover(start, &claim) => true,
            () = self.recover(start) => unreachable!(),
        };
        self.db().traces[self.id].listening = false;
        self.db().traces[self.id].may_release = requested;
        if claim.gate.state() == OwnershipAdmissionState::Open && self.plan.drain != 0 {
            self.statement(&claim.gate, self.plan.drain);
        }
        let mut storage = NodeStorage {
            director: DsqlConnectionDirector::unconnected_for_tests(),
            claim: Some(claim),
        };
        let (stopped, released) = ServerStop::without_calls(CancellationToken::new())
            .drain(
                tokio::spawn(async { Ok(()) }),
                MembershipStop::default(),
                Some(&mut storage),
                &CancellationToken::new(),
            )
            .await;
        stopped.server?;
        stopped.claim?;
        if requested && !start.stop().is_cancelled() {
            start.end_build().await?;
            return Ok(Some(released));
        }
        Ok(None)
    }

    async fn run(&self, mut start: AloneStart) -> Result<()> {
        before_stop(start.stop(), "preparing", async {
            until(Some(now() + ms(self.plan.prepare))).await;
            Ok(())
        })
        .await?;
        // UnknownMigration in dsql/migration.rs @ v0.9.1 runs only once.
        // A process already waiting on a busy row never checks it again.
        if self.legacy() && self.db().recorded {
            self.db().traces[self.id].refused_schema = true;
            return Ok(());
        }
        loop {
            let waiting = self.plan.kind == Kind::Successor || start.returning.is_some();
            let built = build_in_turn(
                waiting.then_some(&start),
                || {
                    self.db().traces[self.id].listening = true;
                    ready(Ok(()))
                },
                || self.take(&start, waiting),
                |claim, ()| self.build(&start, claim),
            )
            .await;
            let claim = match built {
                Ok((claim, ())) => claim,
                Err(error) => {
                    if let Some(holder) = error.downcast_ref::<TakenOver>() {
                        self.db().traces[self.id].idle = true;
                        holder.idle(start.stop()).await;
                        return Ok(());
                    }
                    return Err(error);
                }
            };
            let Some(released) = self.serve(&start, claim).await? else {
                return Ok(());
            };
            start = start.after_handover(released, ([127, 0, 0, 1], 7233).into(), SHARDS);
        }
    }

    fn kill(&self) {
        let gate = {
            let db = self.db();
            let trace = &db.traces[self.id];
            if let Some(task) = &trace.renewal {
                task.abort();
            }
            trace.gate.clone()
        };
        if let Some(gate) = gate {
            if gate.state() == OwnershipAdmissionState::Open {
                // A transaction sent just before death can live for the
                // entire store limit, well past the expiry of the claim.
                self.statement(&gate, 300_000);
            }
            gate.fence();
        }
    }

    async fn scripted(self) {
        until(Some(self.origin + ms(self.plan.start))).await;
        if self.legacy() && self.plan.kind == Kind::Embedded {
            // acquire_embedded_ownership in lib.rs @ v0.9.1 looks only at its
            // own claim. Until the recording marks that one too, such an engine
            // can take and release it beside a server, here in one instant.
            let mut db = self.db();
            assert!(!db.recorded, "its claim is marked");
            db.row.engine_fence += 1;
            return;
        }
        let stop = CancellationToken::new();
        let mut start = if self.plan.kind == Kind::Embedded {
            AloneStart::embedded_successor(stop.clone(), cluster_identity())
        } else {
            AloneStart::new(stop.clone())
        };
        start.release = self.plan.release;
        self.db().traces[self.id].owner = start.owner().to_owned();
        let end = match self.plan.end {
            End::Stay => None,
            End::Stop(at) | End::Kill(at) => Some(self.origin + ms(at)),
        };
        let running = self.run(start);
        tokio::pin!(running);
        let result = tokio::select! {
            biased;
            () = until(end) => {
                if matches!(self.plan.end, End::Kill(_)) {
                    self.kill();
                    return;
                }
                stop.cancel();
                running.await
            }
            result = &mut running => result,
        };
        if let Err(error) = result
            && !error.is::<StoppedDuringStart>()
        {
            self.db().traces[self.id].failed = true;
            assert!(
                self.plan.kind != Kind::Successor || error.is::<Loss>(),
                "successor gave up: {error:#}"
            );
        }
    }
}

fn simulate(plans: Vec<Plan>) -> Vec<Trace> {
    Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .build()
        .unwrap()
        .block_on(async {
            let origin = now();
            let last_event = plans.iter().map(Plan::last_event).max().unwrap();
            let finish = origin + ms(last_event + 900_000);
            let store = Arc::new(Mutex::new(Store {
                row: Row {
                    name: TOKEIRAD_OWNER,
                    owner: None,
                    fence: 0,
                    engine_fence: 0,
                    expires_at: FREE_SINCE,
                    held_until: None,
                    data_version: None,
                    holder_release: None,
                    request: None,
                },
                recorded: false,
                traces: plans.iter().map(|_| Trace::default()).collect(),
                first_shard_fence: 0,
                contenders: Default::default(),
            }));
            let mut processes = JoinSet::new();
            for (id, plan) in plans.into_iter().enumerate() {
                let p = Process {
                    id,
                    plan,
                    origin,
                    store: store.clone(),
                };
                processes.spawn(p.scripted());
            }
            // Do not stop the clock at the first answer. Even an idle process
            // has fifteen more minutes in which to get in the way.
            tokio::select! {
                () = until(Some(finish)) => {}
                () = async {
                    while let Some(result) = processes.join_next().await {
                        if let Err(error) = result {
                            std::panic::resume_unwind(error.into_panic());
                        }
                    }
                    std::future::pending().await
                } => unreachable!(),
            }
            let mut db = store.lock().unwrap();
            let looks: usize = db.traces.iter().map(|t| t.looks).sum();
            // One initial look per process plus four per second. A new turn
            // after a failed build also waits one interval.
            assert!(looks <= db.traces.len() * (1 + (last_event + 900_000) as usize / 250));
            for trace in db.traces.iter().filter(|t| t.open()) {
                assert!(!trace.idle && !trace.failed);
                assert_eq!(db.row.owner.as_ref(), Some(&trace.owner));
                let stage = trace.recovery.as_ref().unwrap().borrow();
                let Stage::Taking(takes) = &*stage else {
                    panic!("never reached recovery: {stage:?}")
                };
                assert!(takes.each_tried());
                assert_eq!(takes.silent(), [ShardId(2)]);
            }
            std::mem::take(&mut db.traces)
        })
}

fn serving(traces: &[Trace]) -> usize {
    let open: Vec<_> = traces
        .iter()
        .enumerate()
        .filter(|(_, t)| t.open())
        .map(|(id, _)| id)
        .collect();
    assert_eq!(open.len(), 1, "expected one serving process: {traces:#?}");
    open[0]
}

fn participant() -> impl Strategy<Value = Plan> {
    (
        0..5u8,
        0..60_000u64,
        0..3u8,
        prop_oneof![0..5_000u64, 5_000..80_000u64, 80_000..400_000u64],
        0..120_000u64,
        0..70_000u64,
        0..4_000u64,
        0..12_000u64,
        0..3_000u64,
        (
            0..35_000u64,
            0..=30_000u64,
            proptest::option::of(0..40_000u64),
            any::<bool>(),
        ),
    )
        .prop_map(
            |(
                kind,
                start,
                end,
                lifetime,
                cut,
                length,
                prepare,
                build,
                record,
                (recover, drain, host_delay, lose_reply),
            )| {
                let mut p = match kind {
                    0 => Plan::ordinary(OLD, start),
                    1 => Plan::ordinary(CURRENT, start),
                    2 => Plan {
                        kind: Kind::Embedded,
                        ..Plan::ordinary(CURRENT, start)
                    },
                    3 => Plan::successor(CURRENT, start),
                    _ => Plan::successor(NEXT, start),
                };
                p.end = match end {
                    0 => End::Kill(start + lifetime),
                    1 => End::Stop(start + lifetime),
                    _ => End::Stay,
                };
                p.cut = start + cut..start + cut + length;
                p.prepare = prepare;
                p.build = build;
                p.record = record;
                p.recover = recover;
                p.drain = drain;
                p.host_delay = host_delay;
                p.lose_release_reply = p.release != OLD && lose_reply;
                p.address_busy_until = start + cut;
                p
            },
        )
}

fn schedule() -> impl Strategy<Value = Vec<Plan>> {
    (
        proptest::collection::vec(participant(), 1..=3),
        0..160_000u64,
        0..4_000u64,
        0..12_000u64,
        0..35_000u64,
    )
        .prop_map(|(mut processes, at, prepare, build, recover)| {
            // Leave a live successor of the highest release, even if a process
            // that took over dies. No requester can retire this last waiter.
            processes.push(Plan {
                prepare,
                build,
                recover,
                ..Plan::successor(NEXT, at)
            });
            processes
        })
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(100))]

    // Feature: online-upgrades, Property 15: One process admits work at a time
    // Every admission and landing is checked, and a surviving waiter must make progress.
    #[test]
    fn one_process_admits_work_at_a_time(processes in schedule()) {
        serving(&simulate(processes));
    }
}

// Fixed schedules in seconds. Times of the locked attempts are absolute.
//
// case                 holder                       contenders
// old waiter           stop 11                      old 1.5, successor 2..24, old 26
// supervisor           hand over 20                 successor 1, duplicate 22, restart 23
// dies before          renew 20                     ask 1, 5 or 9, die five seconds later
// dies after           release 20, take back 30     ask 1, die 21 before taking
// slow                 release 20 and 50            ask 1, first attempt 32
// lost reply           stop 12, retry 12.25         waiting from 1.1
// competing takes      release 20, attempt 30       ask 1, attempt 30
// withdrawn            die 2 before recording       old 5..375, successor 65
// killed               die 7, expires 60            waiting from 3, first work 360

#[test]
fn an_old_waiter_never_serves_after_the_recording() {
    let t = simulate(vec![
        Plan {
            end: End::Stop(11_000),
            ..Plan::ordinary(OLD, 0)
        },
        Plan::ordinary(OLD, 1_500),
        Plan {
            end: End::Stop(24_000),
            ..Plan::successor(CURRENT, 2_000)
        },
        Plan::ordinary(OLD, 26_000),
    ]);
    assert_eq!(
        t[1].busy,
        (0..=16).map(|i| 1_500 + 5_000 * i).collect::<Vec<_>>()
    );
    assert!(t[1].failed && !t[1].refused_schema && t[1].opened.is_empty());
    assert_eq!(t[2].recorded.len(), 1);
    assert_eq!(t[2].released, [24_000]);
    assert!(t[3].refused_schema && t[3].busy.is_empty());
}

#[test]
fn a_supervisor_starts_the_old_process_again() {
    let t = simulate(vec![
        Plan::ordinary(CURRENT, 0),
        Plan::successor(NEXT, 1_000),
        Plan::successor(NEXT, 22_000),
        Plan::successor(CURRENT, 23_000),
    ]);
    assert_eq!(serving(&t), 1);
    assert!(t[0].idle);
    for waiter in &t[2..] {
        assert!(waiter.asked.is_empty() && waiter.took.is_empty());
        assert!(waiter.looks >= 3_600);
    }
}

#[test]
fn a_successor_dies_after_it_has_asked_before_the_release() {
    for at in [1_000, 5_000, 9_000] {
        let t = simulate(vec![
            Plan::ordinary(CURRENT, 0),
            Plan {
                end: End::Kill(at + 5_000),
                ..Plan::successor(NEXT, at)
            },
        ]);
        assert_eq!(t[1].asked, [(at, t[0].owner.clone())]);
        assert_eq!(serving(&t), 0);
        if at == 1_000 {
            assert!(t[0].released.is_empty());
        } else {
            assert_eq!(t[0].released, [20_000]);
            assert_eq!(t[0].took, [0, 30_000]);
        }
    }
}

#[test]
fn a_successor_dies_after_it_has_asked_after_the_release() {
    let t = simulate(vec![
        Plan::ordinary(CURRENT, 0),
        Plan {
            end: End::Kill(21_000),
            first_attempt_after: 22_000,
            ..Plan::successor(NEXT, 1_000)
        },
    ]);
    assert_eq!(serving(&t), 0);
    assert_eq!(t[0].released, [20_000]);
    assert_eq!(t[0].binds, [30_000]);
    assert_eq!(t[0].took, [0, 30_000]);
    assert!(t[1].took.is_empty());
}

#[test]
fn a_slow_successor_asks_the_same_process_again() {
    let t = simulate(vec![
        Plan::ordinary(CURRENT, 0),
        Plan {
            first_attempt_after: 32_000,
            ..Plan::successor(NEXT, 1_000)
        },
    ]);
    assert_eq!(serving(&t), 1);
    assert_eq!(t[0].took, [0, 30_000]);
    assert_eq!(t[0].released, [20_000, 50_000]);
    assert!(t[0].idle);
    assert_eq!(t[1].busy, [32_000]);
    assert!(
        t[1].asked
            .iter()
            .any(|(at, _)| (32_000..=35_000).contains(at))
    );
    assert!(t[1].asked.iter().all(|(_, owner)| owner == &t[0].owner));
}

#[test]
fn a_release_whose_answer_is_lost() {
    let t = simulate(vec![
        Plan {
            end: End::Stop(12_000),
            lose_release_reply: true,
            ..Plan::ordinary(CURRENT, 0)
        },
        Plan::successor(CURRENT, 1_100),
    ]);
    assert_eq!(serving(&t), 1);
    assert_eq!(t[0].release_attempts, [12_000, 12_250]);
    assert_eq!(t[0].released, [12_000]);
    assert!(!t[0].failed && !t[0].idle);
    assert_eq!(t[0].opened, [0]);
    assert_eq!(t[1].took, [12_100]);
}

#[test]
fn a_take_back_meets_a_take() {
    for old_first in [true, false] {
        let t = simulate(vec![
            Plan {
                wins_race: Some(old_first),
                ..Plan::ordinary(CURRENT, 0)
            },
            Plan {
                wins_race: Some(!old_first),
                first_attempt_after: 30_000,
                ..Plan::successor(NEXT, 1_000)
            },
        ]);
        assert_eq!(serving(&t), 1);
        assert!(t[0].idle);
        let loser = usize::from(old_first);
        assert_eq!(t[loser].busy, [30_000]);
        assert_eq!(t[0].took.len(), 1 + usize::from(old_first));
        if old_first {
            // At 50 s the next look and the second release are both
            // runnable. A look that runs first costs one more interval.
            assert_eq!(t[0].released, [20_000, 50_000]);
            assert!(matches!(t[1].took.as_slice(), [50_000 | 50_250]));
        } else {
            assert_eq!(t[1].took, [30_000]);
        }
    }
}

#[test]
fn an_old_process_takes_a_withdrawn_store() {
    for release in [CURRENT, NEXT] {
        let t = simulate(vec![
            Plan {
                build: 4_000,
                end: End::Kill(2_000),
                ..Plan::ordinary(CURRENT, 0)
            },
            Plan {
                end: End::Stop(375_000),
                ..Plan::ordinary(OLD, 5_000)
            },
            Plan::successor(release, 65_000),
        ]);
        assert_eq!(serving(&t), 2);
        assert!(t[0].recorded.is_empty());
        assert_eq!(t[1].opened, [360_000]);
        assert!(t[1].notified.is_empty());
        assert_eq!(t[1].released, [375_000]);
        assert_eq!(t[2].asked.is_empty(), release == CURRENT);
        assert!(t[2].asked.iter().all(|(_, owner)| owner == &t[1].owner));
    }
}

#[test]
fn a_killed_holder_costs_its_five_minutes() {
    let t = simulate(vec![
        Plan {
            end: End::Kill(7_000),
            ..Plan::ordinary(CURRENT, 0)
        },
        Plan::successor(NEXT, 3_000),
    ]);
    assert_eq!(serving(&t), 1);
    assert_eq!(t[0].landed.last(), Some(&307_000));
    assert_eq!(t[1].looks, 229);
    assert_eq!(t[1].took, [60_000]);
    assert_eq!(t[1].opened, [360_000]);
    assert_eq!(t[1].recorded, [360_000]);
}

// case                 holder                       contenders
// stopped start        killed 7, expires 60         stop at 8, 30, 100, 362, 365 or 369
// failed build         cut 3..45 or 50            release on reconnect or wait out the hold
// cut release          hand over 20, cut 21..90    renewal and release fail after drain
// busy address         busy until 30.5              requester dies 21
// embedded             host waits 12 or forever    ask 1, ignored until recovery ends 25
// another start        successor dies 25           supervisor starts one at 40
// came and went        release 20, bind 30          ask 1.1, take 20.1, stop 20.2
// lost return          take back 30, cut 32..95     ask 1, die 21 before taking
// replaced return      the same, cut 32..500        another waits from 40, stop 420
// engine beside        record 5, release 20         0.9.1 engine at 2, ask 1, die 21

#[test]
fn a_stop_at_each_step_leaves_the_next_start_safe() {
    for stop in [8_000, 30_000, 100_000, 362_000, 365_000, 369_000] {
        let t = simulate(vec![
            Plan {
                end: End::Kill(7_000),
                ..Plan::ordinary(OLD, 0)
            },
            Plan {
                end: End::Stop(stop),
                prepare: 5_000,
                build: 4_000,
                record: 4_000,
                recover: 4_000,
                ..Plan::successor(CURRENT, 4_000)
            },
            Plan::successor(NEXT, stop + 1_000),
        ]);
        assert_eq!(serving(&t), 2);
        assert_eq!(t[1].took.is_empty(), stop < 60_000);
        assert_eq!(t[1].released.is_empty(), stop < 360_000);
        assert_eq!(t[1].recorded.is_empty(), stop < 364_000);
        if stop == 365_000 {
            assert_eq!(t[1].recorded, [368_000]);
            assert!(t[1].released[0] >= 368_000);
        }
        if stop == 100_000 {
            assert_eq!(t[2].opened[0], t[2].took[0] + 300_000);
        }
    }
}

#[test]
fn a_successor_can_still_release_a_failed_build_after_admissions_end() {
    let t = simulate(vec![Plan {
        cut: 3_000..45_000,
        build: 5_000,
        ..Plan::successor(NEXT, 0)
    }]);
    assert_eq!(serving(&t), 0);
    assert_eq!(t[0].released, [45_000]);
    assert_eq!(t[0].took, [0, 45_250]);
    assert_eq!(t[0].opened, [0, 45_250]);
}

#[test]
fn a_successor_waits_out_its_own_unreleased_build() {
    let t = simulate(vec![
        Plan {
            // The opening statement drains at 10 s. At 50 s even
            // the last retry window has closed.
            cut: 3_000..50_000,
            build: 5_000,
            ..Plan::successor(NEXT, 0)
        },
        Plan::ordinary(OLD, 370_000),
    ]);
    assert_eq!(serving(&t), 0);
    assert_eq!(t[0].took, [0, 60_000]);
    assert_eq!(t[0].opened, [0, 360_000]);
    assert_eq!(t[0].release_attempts.first(), Some(&10_000));
    assert_eq!(t[0].release_attempts.last(), Some(&49_750));
    assert!(t[0].released.is_empty());
    assert_eq!(t[0].recorded, [365_000]);
    assert!(t[1].refused_schema);
}

#[test]
fn an_unreleased_handover_neither_idles_nor_returns() {
    let t = simulate(vec![
        Plan {
            cut: 21_000..90_000,
            drain: 3_000,
            ..Plan::ordinary(CURRENT, 0)
        },
        Plan::successor(NEXT, 1_000),
    ]);
    assert_eq!(serving(&t), 1);
    assert!(t[0].failed && !t[0].idle && t[0].binds.is_empty());
    assert!(t[0].release_attempts.len() > 1 && t[0].released.is_empty());
    assert_eq!(t[1].opened, [380_000]);
}

#[test]
fn a_returning_holder_checks_again_between_binds() {
    let t = simulate(vec![
        Plan {
            address_busy_until: 30_500,
            ..Plan::ordinary(CURRENT, 0)
        },
        Plan {
            first_attempt_after: 22_000,
            end: End::Kill(21_000),
            ..Plan::successor(NEXT, 1_000)
        },
    ]);
    assert_eq!(serving(&t), 0);
    assert_eq!(t[0].binds, [30_000, 30_250, 30_500]);
    assert_eq!(t[0].took, [0, 30_500]);
}

#[test]
fn a_successor_that_came_and_went_between_two_looks_ends_the_return() {
    let t = simulate(vec![
        Plan::ordinary(CURRENT, 0),
        Plan {
            build: 5_000,
            first_statement: 50,
            end: End::Stop(20_200),
            ..Plan::successor(NEXT, 1_100)
        },
    ]);
    assert_eq!(t[0].released, [20_000]);
    // The old process looks at 20 s and at 20.25 s, and finds nobody.
    assert_eq!(t[1].took, [20_100]);
    assert_eq!(t[1].released, [20_200]);
    assert_eq!(t[0].binds, [30_000]);
    assert_eq!(t[0].took, [0]);
    assert!(t[0].idle);
}

/// The counters at the release count, not those at the take before it. The
/// engine's visit had been over for long, and nobody but the old process is
/// left to serve.
#[test]
fn an_engine_that_left_before_the_recording_doesnt_end_the_return() {
    let t = simulate(vec![
        Plan {
            build: 5_000,
            ..Plan::ordinary(CURRENT, 0)
        },
        Plan {
            kind: Kind::Embedded,
            ..Plan::ordinary(OLD, 2_000)
        },
        Plan {
            first_attempt_after: 22_000,
            end: End::Kill(21_000),
            ..Plan::successor(NEXT, 1_000)
        },
    ]);
    assert_eq!(serving(&t), 0);
    assert_eq!(t[0].recorded, [5_000, 35_000]);
    assert_eq!(t[0].released, [20_000]);
    assert_eq!(t[0].took, [0, 30_000]);
    assert!(t[2].took.is_empty());
}

/// A process that took the store back and lost it before it served goes on by
/// itself, unless another one has had the store meanwhile.
#[test]
fn a_returned_process_loses_the_store_during_its_build() {
    for replaced in [false, true] {
        let answers_again = if replaced { 500_000 } else { 95_000 };
        let mut plans = vec![
            Plan {
                build: 5_000,
                cut: 32_000..answers_again,
                ..Plan::ordinary(CURRENT, 0)
            },
            Plan {
                first_attempt_after: 22_000,
                end: End::Kill(21_000),
                ..Plan::successor(NEXT, 1_000)
            },
        ];
        if replaced {
            plans.push(Plan {
                end: End::Stop(420_000),
                ..Plan::successor(NEXT, 40_000)
            });
        }
        let t = simulate(plans);
        assert_eq!(t[0].released, [20_000]);
        assert_eq!(t[0].idle, replaced);
        if replaced {
            assert_eq!(t[2].took, [90_000]);
            assert_eq!(t[2].released, [420_000]);
            assert_eq!(t[0].took, [0, 30_000]);
        } else {
            assert_eq!(serving(&t), 0);
            assert_eq!(t[0].took, [0, 30_000, 95_000]);
            // It waits out the statements of its own hold, which it couldn't
            // release.
            assert_eq!(t[0].opened, [0, 30_000, 395_000]);
        }
    }
}

#[test]
fn only_the_host_stops_an_embedded_holder() {
    for host_delay in [Some(12_000), None] {
        let t = simulate(vec![
            Plan {
                kind: Kind::Embedded,
                host_delay,
                recover: 25_000,
                ..Plan::ordinary(CURRENT, 0)
            },
            Plan::successor(NEXT, 1_000),
        ]);
        assert_eq!(t[0].notified, [40_000]);
        assert_eq!(t[0].took, [0]);
        assert_eq!(serving(&t), usize::from(host_delay.is_some()));
        if host_delay.is_some() {
            assert_eq!(t[0].released, [52_000]);
        } else {
            assert!(t[0].released.is_empty());
        }
    }
}

#[test]
fn a_dead_replacement_needs_another_start() {
    let t = simulate(vec![
        Plan::ordinary(CURRENT, 0),
        Plan {
            end: End::Kill(25_000),
            ..Plan::successor(NEXT, 1_000)
        },
        Plan::successor(NEXT, 40_000),
    ]);
    assert!(t[0].idle);
    assert_eq!(t[0].took, [0]);
    assert_eq!(t[1].opened.len(), 1);
    assert_eq!(serving(&t), 2);
}
