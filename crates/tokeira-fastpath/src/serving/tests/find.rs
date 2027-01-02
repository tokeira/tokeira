//! Runs and workflow IDs that only the store has, and what those hear who ask for them.

use tokio::{sync::watch, task::JoinHandle};

use super::*;
use crate::{
    keeper::Keeper,
    record::Record,
    residents::Pinned,
    serving::find::LookupError,
    testing::{Lines, paused_runtime, replace_row},
};

/// What comes of a read. The store has looked by then.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum How {
    Answers,
    /// It is under way until this changes.
    Waits,
    Fails,
    /// It is under way until the test lets the next one go, and this is the oldest.
    InTurn,
}

/// What is read.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Row {
    Run,
    WorkflowId,
}

const ROWS: [Row; 2] = [Row::Run, Row::WorkflowId];

/// What [`Logs::find`] says.
type Found = Result<Option<(u8, Pinned)>, LookupError>;

/// A server that stores each run at once, and whose memory keeps none that it can do without.
struct Bench {
    logs: Arc<Logs>,
    store: InMemoryFastPathStore,
    world: Mutex<World>,
    /// What comes of the reads of each kind.
    how: [watch::Sender<How>; 2],
    /// Lets the next of those go that wait for their turn.
    next: Arc<Semaphore>,
    /// How often the store was asked for each kind.
    asked: Arc<[watch::Sender<usize>; 2]>,
}

impl Bench {
    async fn new() -> Self {
        let mut world = World::default();
        world.owes = false;
        Self::on(InMemoryFastPathStore::default(), Mutex::new(world)).await
    }

    async fn on(store: InMemoryFastPathStore, world: Mutex<World>) -> Self {
        let how = ROWS.map(|_| watch::Sender::new(How::Answers));
        let hears = [how[0].subscribe(), how[1].subscribe()];
        let next = Arc::new(Semaphore::new(0));
        let turn = next.clone();
        let asked = Arc::<[watch::Sender<usize>; 2]>::default();
        let counts = asked.clone();
        let faults = Script(move |call: Call<'_>, step| {
            let row = match call {
                Call::Run(_) => Row::Run,
                Call::LastRuns(_) => Row::WorkflowId,
                _ => return now(None),
            };
            if step == At::Sent {
                counts[row as usize].send_modify(|asked| *asked += 1);
                return now(None);
            }
            let (mut how, turn) = (hears[row as usize].clone(), turn.clone());
            Box::pin(async move {
                let how = *how.wait_for(|how| *how != How::Waits).await.unwrap();
                match how {
                    How::Fails => return Some(Fault::NoAnswer),
                    How::InTurn => turn.acquire().await.unwrap().forget(),
                    How::Answers | How::Waits => {}
                }
                None
            })
        });
        let logs = Logs::new(
            Arc::new(store.with_faults(Arc::new(faults))),
            Arc::new(Keeper::with_bound(0, 0)),
            Residents::with_bound(0),
            || true,
        );
        logs.open();
        logs.ready().await.unwrap();
        Self {
            logs,
            store,
            world,
            how,
            next,
            asked,
        }
    }

    /// The server stops, somebody writes `body` in place of the row of `run`, and the next server
    /// comes.
    async fn with_row(self, run: RunKey, body: Vec<u8>) -> Self {
        self.logs.shut_down().await;
        replace_row(&self.store, run, body).await;
        Self::on(self.store, self.world).await
    }

    fn reads(&self, row: Row, how: How) {
        self.how[row as usize].send_replace(how);
    }

    fn asked(&self, row: Row) -> usize {
        *self.asked[row as usize].borrow()
    }

    /// A run of `workflow_id` begins and ends, and then only the store has it.
    async fn has_run(&self, workflow_id: &str) -> RunKey {
        let start = Act::Start(SMALL);
        let (frame, begun) = act(&self.logs, &self.world, workflow_id, start)
            .await
            .unwrap();
        assert_eq!(begun, Ok(()));
        let Record::Create(start) = Record::read(&frame).unwrap() else {
            panic!("a start is the first of a run");
        };
        done(&self.logs, &self.world, workflow_id, Act::Change(LAST)).await;
        self.logs.rests().await;
        // This store answers at once, so its copy was there before the caller had left the run.
        let log = log_for(NAMESPACE, workflow_id);
        self.logs.residents().let_go(log).await;
        assert!(!self.has_in_memory(start.run));
        start.run
    }

    fn has_in_memory(&self, run: RunKey) -> bool {
        let tables = self.logs.residents();
        (0..LOGS).any(|log| tables.table(log).get(run).is_some())
    }

    /// Somebody asks for `run`.
    fn asks(&self, run: RunKey) -> JoinHandle<Found> {
        let logs = self.logs.clone();
        tokio::spawn(async move { logs.find(None, run).await })
    }

    /// The last run of `workflow_id`, for somebody who has its lock.
    async fn last_run(&self, workflow_id: &str) -> Result<Option<RunKey>, LookupError> {
        let (log, id) = place_of(workflow_id);
        let guard = self.logs.lock(log, &[id]).await.unwrap();
        let last = self.logs.last_run(log, id, Some(&guard)).await?;
        Ok(last.map(|(run, _)| run))
    }

    /// Nothing is left of any read. Memory can do without nothing that it hasn't noted.
    fn is_quiet(&self) {
        assert_eq!(self.logs.reads.count(), 0);
        for log in 0..LOGS {
            let table = self.logs.residents().table(log);
            assert_eq!(table.reading(), 0);
            assert!(table.has_idle());
        }
    }
}

fn place_of(workflow_id: &str) -> (u8, IdHash) {
    let log = log_for(NAMESPACE, workflow_id);
    (log, id_hash(NAMESPACE, ARCHETYPE, workflow_id))
}

/// Two workflow IDs of the same log.
fn neighbours() -> [&'static str; 2] {
    let log = |id: &str| log_for(NAMESPACE, id);
    let other = IDS[1..].iter().find(|id| log(id) == log(IDS[0]));
    [IDS[0], other.unwrap()]
}

#[tokio::test(start_paused = true)]
async fn one_read_serves_all_who_ask_meanwhile() {
    let bench = Bench::new().await;
    let run = bench.has_run("a").await;
    bench.reads(Row::Run, How::Waits);
    let callers: Vec<_> = (0..10).map(|_| bench.asks(run)).collect();
    turns().await;
    bench.reads(Row::Run, How::Answers);
    let mut found = Vec::new();
    for caller in callers {
        found.push(caller.await.unwrap().unwrap().unwrap());
    }
    bench.is_quiet();
    // It stays for as long as one of them has it, and nobody reads it again meanwhile.
    while let Some((log, share)) = found.pop() {
        bench.logs.find(None, run).await.unwrap().unwrap();
        bench.logs.find(Some(log), run).await.unwrap().unwrap();
        drop(share);
        bench.logs.residents().let_go(log).await;
        assert_eq!(bench.has_in_memory(run), !found.is_empty());
    }
    assert_eq!(bench.asked(Row::Run), 1);
    bench.logs.find(None, run).await.unwrap().unwrap();
    assert_eq!(bench.asked(Row::Run), 2);
}

#[tokio::test(start_paused = true)]
async fn a_caller_who_gives_up_takes_the_read_from_nobody() {
    for one_stays in [true, false] {
        let bench = Bench::new().await;
        let run = bench.has_run("a").await;
        bench.reads(Row::Run, How::Waits);
        let [first, second] = [bench.asks(run), bench.asks(run)];
        turns().await;
        first.abort();
        if !one_stays {
            second.abort();
        }
        turns().await;
        bench.reads(Row::Run, How::Answers);
        match second.await {
            Ok(found) => assert!(one_stays && found.unwrap().is_some()),
            Err(gone) => assert!(!one_stays && gone.is_cancelled()),
        }
        assert!(first.await.unwrap_err().is_cancelled());
        turns().await;
        // If nobody has waited for it, the read has ended all the same, and memory has no room for
        // a run that nobody uses.
        assert!(one_stays || !bench.has_in_memory(run));
        assert_eq!(bench.asked(Row::Run), 1);
        bench.is_quiet();
    }
}

// The server and the caller have a runtime each, and the caller's ends while he waits.
#[test]
fn a_read_outlives_the_runtime_of_the_one_who_began_it() {
    for row in ROWS {
        let [serves, calls] = [(); 2].map(|()| paused_runtime());
        let bench = serves.block_on(Bench::new());
        let run = serves.block_on(bench.has_run("a"));
        let before = bench.asked(row);
        bench.reads(row, How::Waits);
        let asks = || {
            let logs = bench.logs.clone();
            async move {
                let (log, id) = place_of("a");
                match row {
                    Row::Run => logs.find(None, run).await.unwrap().is_some(),
                    Row::WorkflowId => logs.last_run(log, id, None).await.unwrap().is_some(),
                }
            }
        };
        let gone = calls.spawn(asks());
        calls.block_on(turns());
        let stays = serves.spawn(asks());
        serves.block_on(turns());
        assert_eq!(bench.asked(row) - before, 1);
        drop(calls);
        assert!(serves.block_on(gone).unwrap_err().is_cancelled());
        bench.reads(row, How::Answers);
        assert!(serves.block_on(stays).unwrap());
        // Those who ask for a run wait for the read that is under way, and for an ID for the next.
        let reads = 1 + usize::from(row == Row::WorkflowId);
        assert_eq!(bench.asked(row) - before, reads);
        bench.is_quiet();
    }
}

// Nothing but the end of the server does that.
#[test]
fn a_read_that_ends_with_its_runtime_leaves_nothing_behind() {
    for begins in [false, true] {
        let [serves, ends] = [(); 2].map(|()| paused_runtime());
        let bench = serves.block_on(Bench::new());
        let run = serves.block_on(bench.has_run("a"));
        bench.reads(Row::Run, How::Waits);
        let callers = [(); 2].map(|()| {
            let (reads, ends) = (bench.logs.reads.clone(), ends.handle().clone());
            serves.spawn(async move { reads.find(&ends, None, run).await })
        });
        serves.block_on(turns());
        if begins {
            ends.block_on(turns());
        }
        assert_eq!(bench.asked(Row::Run), usize::from(begins));
        assert_eq!(bench.logs.reads.count(), 1);
        drop(ends);
        bench.is_quiet();
        for caller in callers {
            let error = serves.block_on(caller).unwrap().unwrap_err();
            assert!(matches!(error, LookupError::Store(_)), "{error:?}");
        }
        bench.reads(Row::Run, How::Answers);
        let found = serves.block_on(bench.logs.find(None, run));
        assert!(found.unwrap().is_some());
    }
}

#[tokio::test(start_paused = true)]
async fn a_read_without_an_answer_is_given_up() {
    let bench = Bench::new().await;
    let run = bench.has_run("a").await;
    for (how, waited) in [(How::Waits, PATIENCE), (How::Fails, Duration::ZERO)] {
        bench.reads(Row::Run, how);
        let began = Instant::now();
        let [first, second] = [bench.asks(run), bench.asks(run)];
        for caller in [first, second] {
            let error = caller.await.unwrap().unwrap_err();
            assert!(matches!(error, LookupError::Store(_)), "{error:?}");
        }
        assert_eq!(began.elapsed(), waited);
        bench.is_quiet();
        // The next one reads again.
        bench.reads(Row::Run, How::Answers);
        bench.logs.find(None, run).await.unwrap().unwrap();
        bench.logs.residents().let_go(place_of("a").0).await;
        assert!(!bench.has_in_memory(run));
    }
}

// What a read needs to know of the runs that leave meanwhile goes with the read. If it went only
// once there is no read at all, it would never go here.
#[tokio::test(start_paused = true)]
async fn reads_that_always_overlap_leave_nothing_behind() {
    let bench = Bench::new().await;
    let mut runs = Vec::new();
    for workflow_id in IDS {
        runs.push(bench.has_run(workflow_id).await);
    }
    bench.reads(Row::Run, How::InTurn);
    let ends = async |read: JoinHandle<Found>| {
        bench.next.add_permits(1);
        let (log, share) = read.await.unwrap().unwrap().unwrap();
        drop(share);
        bench.logs.residents().let_go(log).await;
    };
    let mut asked = bench.asked[Row::Run as usize].subscribe();
    let mut before = None;
    for (count, run) in (1..=100).zip(runs.iter().cycle()) {
        let read = bench.asks(*run);
        asked.wait_for(|asked| *asked == count).await.unwrap();
        if let Some(before) = before.replace(read) {
            assert_eq!(bench.logs.reads.count(), 2);
            ends(before).await;
        }
        assert_eq!(bench.logs.reads.count(), 1);
        for log in 0..LOGS {
            assert_eq!(bench.logs.residents().table(log).reading(), 1);
        }
    }
    ends(before.unwrap()).await;
    bench.is_quiet();
    assert!(runs.iter().all(|run| !bench.has_in_memory(*run)));
}

// The store has said that there is no such run. That is still on its way when the run begins, ends
// and leaves memory.
#[tokio::test(start_paused = true)]
async fn an_answer_from_before_a_run_has_left_memory_doesnt_count() {
    let run = Bench::new().await.has_run("a").await;
    let bench = Bench::new().await;
    bench.reads(Row::Run, How::Waits);
    let asked = bench.asks(run);
    turns().await;
    assert_eq!(bench.has_run("a").await, run);
    bench.reads(Row::Run, How::Answers);
    assert!(asked.await.unwrap().unwrap().is_some());
    assert_eq!(bench.asked(Row::Run), 2);
    bench.is_quiet();
}

// Somebody always has the ID, and somebody else reads what its earlier runs did, one after the
// other.
#[tokio::test(start_paused = true)]
async fn a_workflow_id_in_use_keeps_none_of_its_earlier_runs_in_memory() {
    let bench = Bench::new().await;
    let mut runs = Vec::new();
    for _ in 0..10 {
        runs.push(bench.has_run("a").await);
    }
    let (log, id) = place_of("a");
    let _in_use = bench.logs.lock(log, &[id]).await.unwrap();
    for run in &runs {
        drop(bench.logs.find(None, *run).await.unwrap().unwrap());
        turns().await;
        // A reader still has his run when its read ends, so it goes with the next one.
        let others = runs.iter().filter(|it| *it != run);
        assert_eq!(others.filter(|it| bench.has_in_memory(**it)).count(), 0);
    }
    bench.is_quiet();
}

// The row of the workflow ID can't be read, or it names a run that can't be.
#[tokio::test(start_paused = true)]
async fn a_workflow_id_that_nobody_can_look_up_is_not_free() {
    let [id, other] = neighbours();
    let log = place_of(id).0;
    for row in ROWS {
        for (how, waited) in [(How::Waits, PATIENCE), (How::Fails, Duration::ZERO)] {
            let bench = Bench::new().await;
            let first = bench.has_run(id).await;
            done(&bench.logs, &bench.world, other, Act::Start(SMALL)).await;
            bench.reads(row, how);
            let (logs, world) = (&bench.logs, &bench.world);
            let began = Instant::now();
            let starts = act(logs, world, id, Act::Start(SMALL));
            let changes = async {
                turns().await;
                // It holds up nothing of what is in memory.
                done(logs, world, other, Act::Change(SMALL)).await;
                assert_eq!(began.elapsed(), Duration::ZERO);
            };
            let (started, ()) = tokio::join!(starts, changes);
            assert!(started.is_none(), "it begins beside the one that is there");
            assert_eq!(began.elapsed(), waited);
            let error = bench.last_run(id).await.unwrap_err();
            assert!(matches!(error, LookupError::Store(_)), "{error:?}");
            assert_eq!(logs.residents().table(log).last_run(id_of(id)), None);

            bench.reads(row, How::Answers);
            assert_eq!(bench.last_run(id).await.unwrap(), Some(first));
            let second = bench.has_run(id).await;
            assert_ne!(first, second);
            // Its row takes the place of the first one's.
            let rows = bench.store.last_runs(&[id_of(id)]).await.unwrap();
            assert_eq!(rows[0].as_ref().map(|row| row.run), Some(second));
        }
    }
}

fn id_of(workflow_id: &str) -> IdHash {
    place_of(workflow_id).1
}

// Nothing of it is in memory, because then each such run would stay there for ever. So the row is
// read each time that somebody asks, and it may be repaired at any time.
#[tokio::test(start_paused = true)]
async fn a_finished_run_that_nobody_can_read_keeps_its_workflow_id() {
    let lines = Lines::default();
    let _listens = tracing::subscriber::set_default(lines.clone());
    let bench = Bench::new().await;
    let (run, other) = (bench.has_run("a").await, bench.has_run("b").await);
    let whole = bench.store.run(run).await.unwrap().unwrap().body;
    let of_another = bench.store.run(other).await.unwrap().unwrap().body;
    // It is no run at all, and then it is one, but not this one. If nobody saw that, it would
    // stand for the other workflow.
    let mut bench = bench;
    for body in [vec![0xff], of_another] {
        bench = bench.with_row(run, body).await;
        for reads in 1..4 {
            let error = bench.logs.find(None, run).await.unwrap_err();
            assert!(
                matches!(&error, LookupError::SetAside { run: it, .. } if *it == run),
                "{error:?}"
            );
            assert!(error.to_string().contains(&run.0.to_string()));
            assert_eq!(bench.last_run("a").await.unwrap_err(), error);
            let started = act(&bench.logs, &bench.world, "a", Act::Start(SMALL)).await;
            assert!(started.is_none(), "it begins beside the one that is there");
            assert_eq!(bench.asked(Row::Run), 3 * reads);
            assert!(!bench.has_in_memory(run));
        }
        bench.logs.find(None, other).await.unwrap().unwrap();
        bench.is_quiet();
    }
    // Each server names it once.
    assert_eq!(lines.with(&run.0.to_string()).len(), 2);

    let bench = bench.with_row(run, whole).await;
    bench.logs.find(None, run).await.unwrap().unwrap();
    assert_ne!(bench.has_run("a").await, run);
}
