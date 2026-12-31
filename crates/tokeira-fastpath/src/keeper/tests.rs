//! What the keeper has stored and when, with a server, its writers and a store in memory.

use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
    time::Duration,
};

use bytes::Bytes;
use tokeira_storage::fast_path::{
    Append, Begins, Call, FastPathStore, Fault, InMemoryFastPathStore, Segment, Step as At,
    StoreRun, VALUE_BYTES,
};
use tokio::{join, task::yield_now, time::sleep};

use super::*;
use crate::{
    record::{Frame, Record, log_for},
    residents::id_hash,
    serving::Logs,
    testing::{
        Kept, Lines, NAMESPACE, Script, State, Step, World, found_again, frames_of, namespace, now,
        only, running, segments_of, states_of, takes,
    },
    workflow::workflow_archetype,
    writer::Entry,
};

/// Everything here is in this log.
const LOG: u8 = 1;
const KIB: u64 = 1024;
const SMALL: Step = Step {
    bytes: 40,
    closes: false,
};
const LAST: Step = Step {
    bytes: 40,
    closes: true,
};
/// No tail here gets over this.
const NONE: (u64, u64) = (1 << 40, 1 << 40);
/// How many bytes the records of the copies in one append take at most.
const RECORDS: u64 = 3 * KIB;

/// What an append had that the store took.
#[derive(Debug)]
struct Appended {
    segments: Vec<Segment>,
    stored: Vec<StoreRun>,
    /// How many parts.
    parts: usize,
}

/// A server over a store in memory.
struct Bench {
    world: World,
    store: InMemoryFastPathStore,
    kept: Kept,
    appends: Arc<Mutex<Vec<Appended>>>,
    /// The runs whose rows the store refuses, and how often it has.
    bad: Arc<Mutex<(HashSet<RunKey>, usize)>>,
    /// How long an append takes.
    needs: Duration,
    logs: Arc<Logs>,
}

impl Bench {
    /// A server for tails that have room for so many bytes and segments.
    async fn new(bound: (u64, u64)) -> Self {
        let world = World::of_workflows(false);
        Self::after(
            world,
            InMemoryFastPathStore::default(),
            bound,
            Duration::ZERO,
        )
        .await
    }

    async fn after(
        world: World,
        store: InMemoryFastPathStore,
        (bytes, segments): (u64, u64),
        needs: Duration,
    ) -> Self {
        let (kept, appends) = (Kept::default(), Arc::<Mutex<Vec<Appended>>>::default());
        let bad = Arc::<Mutex<(HashSet<RunKey>, usize)>>::default();
        let (noted, refuses) = (appends.clone(), bad.clone());
        let script = Script(move |call: Call<'_>, at| {
            let Call::Append(append) = call else {
                return now(None);
            };
            match at {
                At::Sent if needs.is_zero() => now(None),
                At::Sent => takes(needs),
                At::Read => now(refused(&append, &mut refuses.lock().unwrap())),
                At::Written => {
                    noted.lock().unwrap().push(Appended {
                        segments: append.segments.to_vec(),
                        stored: append.stored.to_vec(),
                        parts: append.parts.len(),
                    });
                    now(None)
                }
            }
        });
        let faulty = store.with_faults(kept.beside(&store, Arc::new(script)));
        let keeper = Keeper::with_bound(bytes, segments);
        let logs = Logs::new(Arc::new(faulty), Arc::new(keeper), || true);
        logs.open();
        logs.ready().await.unwrap();
        Self {
            world,
            store,
            kept,
            appends,
            bad,
            needs,
            logs,
        }
    }

    /// The server stops, and the next one has a keeper with this bound.
    async fn next(self, bound: (u64, u64)) -> Self {
        self.logs.shut_down().await;
        let next = Self::after(self.world, self.store, bound, self.needs).await;
        next.kept.goes_on_after(&self.kept);
        next
    }

    fn table(&self) -> MutexGuard<'_, Table> {
        self.logs.residents().table(LOG)
    }

    fn now(&self, run: RunKey) -> State {
        states_of(&self.table()).remove(&run).unwrap()
    }

    async fn write(&self, frame: Frame) {
        let entry = Entry::change(frame, None);
        assert_eq!(self.logs.write(LOG, entry).await, Ok(()));
    }

    async fn start(&mut self, workflow_id: &str) -> RunKey {
        let (run, frame) = self.world.create(workflow_id, SMALL, None);
        self.write(frame).await;
        run
    }

    async fn change(&mut self, run: RunKey, step: Step) {
        let frame = self.world.change(run, &self.now(run), step);
        self.write(frame).await;
    }

    /// A workflow that is done after three changes.
    async fn workflow(&mut self, workflow_id: &str) -> RunKey {
        let run = self.start(workflow_id).await;
        self.change(run, SMALL).await;
        self.change(run, LAST).await;
        run
    }

    /// The same, and its visibility record is written before anything else happens.
    async fn short(&mut self, workflow_id: &str) -> RunKey {
        let run = self.workflow(workflow_id).await;
        self.table().visibility_written(run);
        run
    }

    /// One append with one change of something else.
    async fn change_somewhere(&mut self, ids: &mut impl Iterator<Item = String>) {
        self.start(&ids.next().unwrap()).await;
    }

    async fn delete(&mut self, run: RunKey) {
        self.world.deleted(run, None);
        let entry = Entry::workflow_deletion(only(run), namespace(), None);
        assert_eq!(self.logs.write(LOG, entry).await, Ok(()));
    }

    /// Let everything happen that happens by itself.
    async fn rests(&self) {
        // The clock goes on only once nobody has anything left to do.
        sleep(Duration::from_secs(600)).await;
    }

    fn appends(&self) -> usize {
        self.appends.lock().unwrap().len()
    }

    /// The rows of runs that the store got, in this order.
    fn stored(&self) -> Vec<StoreRun> {
        let appends = self.appends.lock().unwrap();
        appends.iter().flat_map(|it| it.stored.clone()).collect()
    }

    /// How many parts it got.
    fn parts(&self) -> usize {
        let appends = self.appends.lock().unwrap();
        appends.iter().map(|it| it.parts).sum()
    }

    async fn place(&self, run: RunKey) -> Option<Place> {
        let row = self.store.run(run).await.unwrap();
        row.map(|row| row.place)
    }

    /// Everything can be found again, in memory and in the store, and the log's row says how many
    /// workflows ran where the log begins now.
    async fn agrees(&self) {
        let all = self.kept.segments(&self.store, LOG).await;
        let expected = self.world.after(frames_of(&all));
        let again = found_again(&self.store, LOG).await;
        assert!(states_of(&again) == expected);

        let table = self.table().clone();
        assert_eq!(table.tail.says(), again.tail.says());
        for (run, state) in states_of(&table) {
            assert!(expected.get(&run) == Some(&state));
        }
        let rows = self.store.logs().await.unwrap();
        let row = rows.iter().find(|row| row.log == LOG).unwrap();
        let before = all.iter().filter(|it| it.number < row.first_segment);
        let before: Vec<Segment> = before.cloned().collect();
        let ran = running(self.world.after(frames_of(&before)).values());
        assert_eq!((row.running, row.running_bytes), ran);
    }

    /// For each append how many bytes of changes it has, and how many of earlier ones its copies
    /// cover.
    async fn paces(&self) -> Vec<(usize, usize)> {
        let mut sizes = HashMap::<RunKey, Vec<(u64, usize)>>::new();
        for frame in frames_of(&self.kept.segments(&self.store, LOG).await) {
            if let Some((run, version)) = changed(&frame) {
                sizes.entry(run).or_default().push((version, frame.len()));
            }
        }
        let mut paces = Vec::new();
        for append in &*self.appends.lock().unwrap() {
            let frames = frames_of(&append.segments);
            let changes = frames.iter().filter(|frame| changed(frame).is_some());
            let mut covered = 0;
            for row in &append.stored {
                let left = sizes.entry(row.run).or_default();
                left.retain(|(version, bytes)| {
                    let is_covered = *version <= row.version;
                    covered += if is_covered { *bytes } else { 0 };
                    !is_covered
                });
            }
            paces.push((changes.map(Bytes::len).sum(), covered));
        }
        paces
    }
}

/// The run that a frame changes, and the version that it gets.
fn changed(frame: &Bytes) -> Option<(RunKey, u64)> {
    match Record::read(frame).unwrap() {
        Record::Create(create) => Some((create.run, 1)),
        Record::Change(change) => Some((change.run, change.version)),
        _ => None,
    }
}

fn refused(append: &Append<'_>, (bad, times): &mut (HashSet<RunKey>, usize)) -> Option<Fault> {
    let mut rows = append.stored.iter().map(|row| row.run);
    let is_bad = rows.any(|run| bad.contains(&run));
    *times += usize::from(is_bad);
    is_bad.then_some(Fault::Refused)
}

/// Workflow IDs that belong to the log.
fn ids() -> impl Iterator<Item = String> {
    let ids = (0..).map(|number| format!("order-{number}"));
    ids.filter(|id| log_for(NAMESPACE, id) == LOG)
}

/// The normal case: a workflow is written once, among the finished runs, with a change of another
/// one that goes into the log anyway.
#[tokio::test(start_paused = true)]
async fn a_short_workflow_is_stored_once_when_it_has_finished() {
    for bound in [(8 * KIB, 1_000), (1_000 * KIB, 40)] {
        let mut bench = Bench::new(bound).await;
        let mut runs = Vec::new();
        for workflow_id in ids().take(100) {
            runs.push(bench.short(&workflow_id).await);
            let tail = bench.table().tail.clone();
            assert!(tail.bytes() <= bound.0, "{} bytes", tail.bytes());
            assert!(tail.segments() <= bound.1, "{} segments", tail.segments());
        }
        assert_eq!(bench.appends(), 3 * runs.len());

        let stored = bench.stored();
        let times = |run: &&RunKey| stored.iter().filter(|row| row.run == **run).count();
        assert!(runs.iter().all(|run| times(&run) <= 1));
        // Those that are missing have begun in what the log still has.
        let copied = runs.iter().filter(|run| times(run) == 1).count();
        assert_eq!(copied, stored.len());
        assert!(copied > 70, "{copied} are stored");
        for row in stored {
            assert!(matches!(row.place, Place::Finished { .. }), "{row:?}");
            assert_eq!(row.replaces, None);
        }
        bench.agrees().await;
        bench.rests().await;
        assert_eq!(bench.appends(), 3 * runs.len());
    }
}

#[tokio::test(start_paused = true)]
async fn nothing_is_stored_while_the_tail_is_within_its_bound() {
    let mut bench = Bench::new((1_000 * KIB, 1_000)).await;
    for workflow_id in ids().take(50) {
        bench.workflow(&workflow_id).await;
        bench.logs.wake(LOG);
    }
    bench.rests().await;
    assert_eq!(bench.stored(), []);
    assert_eq!(bench.appends(), 150);
    bench.agrees().await;
}

/// Nobody has to change anything for that, and once the log is short nothing happens any more.
#[tokio::test(start_paused = true)]
async fn a_server_that_finds_a_long_log_makes_it_short() {
    let mut bench = Bench::new(NONE).await;
    for workflow_id in ids().take(200) {
        bench.workflow(&workflow_id).await;
    }
    let before = bench.table().tail.bytes();
    assert!(before > 64 * KIB);

    let bound = (16 * KIB, 1_000);
    let bench = bench.next(bound).await;
    bench.rests().await;
    let tail = bench.table().tail.clone();
    assert!(tail.bytes() <= bound.0, "{} bytes", tail.bytes());
    // Each of these appends has the least that one is worth. The last one can have fewer.
    let appends = bench.appends();
    let rows: Vec<usize> = bench
        .appends
        .lock()
        .unwrap()
        .iter()
        .map(|it| it.stored.len())
        .collect();
    assert!(
        rows[..appends - 1].iter().all(|rows| *rows == LEAST.0),
        "{rows:?}"
    );
    bench.agrees().await;

    bench.rests().await;
    bench.logs.wake(LOG);
    bench.rests().await;
    assert_eq!(bench.appends(), appends);
}

/// A workflow that waits for a long time is stored again only when it has changed since, however
/// much the others do.
#[tokio::test(start_paused = true)]
async fn a_run_that_waits_is_stored_once_and_holds_nothing_up() {
    let bound = (8 * KIB, 1_000);
    let mut bench = Bench::new(bound).await;
    let mut ids = ids();
    let waits = bench.start(&ids.next().unwrap()).await;
    let copies = |bench: &Bench| {
        let of_it = |row: &StoreRun| row.run == waits;
        bench.stored().into_iter().filter(of_it).collect::<Vec<_>>()
    };
    for turn in 1..=3 {
        for workflow_id in ids.by_ref().take(40) {
            bench.short(&workflow_id).await;
        }
        let copies = copies(&bench);
        assert_eq!(copies.len(), turn);
        let last = copies.last().unwrap();
        assert!(matches!(last.place, Place::Active { .. }));
        assert_eq!(last.version, turn as u64);
        assert!(bench.table().tail.bytes() <= bound.0);
        bench.agrees().await;
        bench.change(waits, SMALL).await;
    }
}

/// A run that owes something to another one stays among those that are read at a start, and moves
/// once that is done. Nobody writes an append only for that.
#[tokio::test(start_paused = true)]
async fn a_run_that_owes_something_moves_when_it_has_paid() {
    let mut bench = Bench::new((8 * KIB, 1_000)).await;
    let mut ids = ids();
    bench.world.owes = true;
    let run = bench.workflow(&ids.next().unwrap()).await;
    bench.world.owes = false;
    for workflow_id in ids.by_ref().take(40) {
        bench.short(&workflow_id).await;
    }
    let overdue = Place::Active {
        due_at: OffsetDateTime::UNIX_EPOCH,
    };
    assert_eq!(bench.place(run).await, Some(overdue));

    // Each of the two debts alone keeps it there.
    bench.table().settle(run);
    bench.change_somewhere(&mut ids).await;
    assert_eq!(bench.place(run).await, Some(overdue));
    bench.table().visibility_written(run);
    let appends = bench.appends();
    bench.logs.wake(LOG);
    bench.rests().await;
    assert_eq!(bench.appends(), appends);
    bench.change_somewhere(&mut ids).await;
    assert_eq!(bench.appends(), appends + 1);
    let place = bench.place(run).await;
    assert!(matches!(place, Some(Place::Finished { .. })), "{place:?}");
    bench.agrees().await;
}

/// The records that say that a visibility record is owed stay in the log, at its end if their turn
/// comes. They get a quarter of it, and the runs beyond that go where a debt has its place in the
/// table.
#[tokio::test(start_paused = true)]
async fn visibility_records_that_are_owed_get_a_quarter_of_the_log() {
    let bound = (16 * KIB, 10_000);
    let mut bench = Bench::new(bound).await;
    let mut ids = ids();
    let mut runs = Vec::new();
    for workflow_id in ids.by_ref().take(400) {
        runs.push(bench.workflow(&workflow_id).await);
        let table = bench.table();
        assert!(table.tail.bytes() <= bound.0);
        assert!(table.visibility_owed() as u64 <= bound.0 / 4 + RECORDS);
    }
    let (mut finished, mut active) = (Vec::new(), Vec::new());
    for run in &runs {
        match bench.place(*run).await {
            Some(Place::Finished { .. }) => finished.push(*run),
            Some(Place::Active { .. }) => active.push(*run),
            None => {}
        }
    }
    assert!(finished.len() > 20, "{} are finished", finished.len());
    assert!(active.len() > 200, "{} are active", active.len());
    bench.agrees().await;

    // Whoever comes after a restart learns of each of them what it owes.
    let mut bench = bench.next(bound).await;
    for run in &runs {
        let table = bench.table();
        assert!(table.get(*run).unwrap().owes_visibility(), "{run:?}");
    }
    // They are all written now, and with the next changes everything goes to its place.
    for run in &runs {
        bench.table().visibility_written(*run);
    }
    let appends = bench.appends();
    bench.rests().await;
    assert_eq!(bench.appends(), appends);
    while bench.table().to_move().next().is_some() {
        bench.change_somewhere(&mut ids).await;
        assert!(bench.appends() < appends + runs.len());
    }
    for run in active.iter().chain(&finished) {
        let place = bench.place(*run).await;
        assert!(matches!(place, Some(Place::Finished { .. })), "{place:?}");
    }
    assert_eq!(bench.table().visibility_owed(), 0);
    bench.agrees().await;
}

/// A large run goes into the store in parts, with as many appends as that takes. It can change
/// meanwhile. The next copy brings only the parts that are new.
#[tokio::test(start_paused = true)]
async fn a_large_run_is_stored_in_parts_and_goes_on_meanwhile() {
    let mut bench = Bench::new(NONE).await;
    let run = bench.start(&ids().next().unwrap()).await;
    let step = |bytes| Step {
        bytes,
        closes: false,
    };
    bench.change(run, step(20 * 1024 * 1024)).await;
    let parts = (20 * 1024 * 1024_usize).div_ceil(VALUE_BYTES);

    bench.needs = Duration::from_millis(20);
    // Over its bound, but not so far that changes have to wait.
    let bound = (16 * KIB * KIB, 1_000);
    let mut bench = bench.next(bound).await;
    // The first append with parts is on its way.
    bench.change(run, SMALL).await;
    let loose = bench.table().get(run).unwrap().loose_parts().len();
    assert!((1..parts).contains(&loose), "{loose} parts of {parts}");
    assert_eq!(bench.place(run).await, None);
    bench.rests().await;
    assert!(bench.table().tail.bytes() <= bound.0);
    let resident = bench.table().get(run).unwrap().clone();
    assert_eq!(resident.loose_parts(), []);
    let copy = resident.copy().unwrap();
    assert!(copy.parts.len() >= parts);
    assert!(
        copy.version < resident.version(),
        "it has changed meanwhile"
    );
    bench.agrees().await;

    let mut bench = bench.next((64 * KIB, 1_000)).await;
    for _ in 0..30 {
        bench.change(run, step(50_000)).await;
    }
    let (copies, parts) = (bench.stored().len(), bench.parts());
    assert!(copies > 5, "{copies} copies");
    // The last part has the end of the history and the state, and one more can begin.
    assert!(parts <= 2 * copies, "{parts} for {copies} copies");
    bench.agrees().await;
}

/// The store refuses the rows of one run. The log has that run as a whole then, and everything else
/// goes on as before: the others are stored, the log stays short, and nothing waits.
#[tokio::test(start_paused = true)]
async fn a_run_whose_rows_are_refused_is_the_only_one_that_stays_in_the_log() {
    let bound = (16 * KIB, 10_000);
    let mut bench = Bench::new(bound).await;
    let mut ids = ids();
    let run = bench.start(&ids.next().unwrap()).await;
    let step = Step {
        bytes: 40 * 1024,
        closes: false,
    };
    let lines = Lines::default();
    let guard = tracing::subscriber::set_default(lines.clone());
    // With this change the log is too long, and the run is the first to be stored.
    bench.bad.lock().unwrap().0.insert(run);
    bench.change(run, step).await;
    let mut others = Vec::new();
    for workflow_id in ids.by_ref().take(200) {
        others.push(bench.short(&workflow_id).await);
        let (all, whole) = {
            let table = bench.table();
            table.tail.since(table.tail.first())
        };
        assert!(
            all <= bound.0 + whole + RECORDS,
            "{all} bytes, {whole} of the run"
        );
        let pressure =
            |residents: &Residents| Keeper::with_bound(bound.0, bound.1).pressure(LOG, residents);
        assert_eq!(pressure(bench.logs.residents()), Pressure::None);
    }
    drop(guard);
    let reports = lines.with("Please report this").len();
    assert!(reports >= 1, "nobody has heard of it");
    let refusals = bench.bad.lock().unwrap().1;
    // Up to 16 copies go together, so four more appends find the one, and that is once in each
    // turn of the log.
    assert!(
        refusals <= 5 * (reports + 1),
        "{refusals} refusals for {reports} reports"
    );
    assert_eq!(bench.place(run).await, None);
    let (_, whole) = bench.table().tail.since(0);
    assert!(whole > 40 * KIB, "the log has it as a whole");
    let mut stored = 0;
    for other in &others {
        stored += usize::from(bench.place(*other).await.is_some());
    }
    assert!(stored > 150, "{stored} of the others are stored");
    bench.agrees().await;

    // A release that has no such defect has nothing else to do than any other.
    bench.bad.lock().unwrap().0.clear();
    for workflow_id in ids.by_ref().take(200) {
        bench.short(&workflow_id).await;
    }
    assert!(matches!(bench.place(run).await, Some(Place::Active { .. })));
    assert_eq!(bench.table().tail.since(0).1, 0);
    assert!(bench.table().tail.bytes() <= bound.0);
    bench.agrees().await;
}

/// While the log is far too long, each append takes no more changes than its copies cover. Nobody
/// waits for ever, nobody is refused, and all go in the order in which they came.
#[tokio::test(start_paused = true)]
async fn changes_wait_for_the_copies_while_the_log_is_far_too_long() {
    let bound = (16 * KIB, 10_000);
    let mut bench = Bench::new(NONE).await;
    let mut ids = ids();
    let mut waiting = Vec::new();
    for workflow_id in ids.by_ref().take(20) {
        waiting.push(bench.start(&workflow_id).await);
    }
    for workflow_id in ids.by_ref().take(150) {
        bench.workflow(&workflow_id).await;
    }
    bench.needs = Duration::from_millis(20);
    let mut bench = bench.next(bound).await;
    let step = Step {
        bytes: 20_000,
        closes: false,
    };
    let mut sent = Vec::new();
    let mut frames = Vec::new();
    for run in &waiting {
        let frame = bench.world.change(*run, &bench.now(*run), step);
        frames.push(Bytes::clone(&frame));
        let logs = bench.logs.clone();
        let entry = Entry::change(frame, None);
        sent.push(tokio::spawn(async move { logs.write(LOG, entry).await }));
        // The queue has them in this order.
        yield_now().await;
    }
    for sent in sent {
        assert_eq!(sent.await.unwrap(), Ok(()));
    }
    let all = frames_of(&bench.kept.segments(&bench.store, LOG).await);
    let places = frames
        .iter()
        .map(|frame| all.iter().position(|it| it == frame).unwrap());
    assert!(places.is_sorted());

    let paces = bench.paces().await;
    let changes = all.iter().filter(|frame| changed(frame).is_some());
    let changes: usize = changes.map(Bytes::len).sum();
    let added: usize = paces.iter().map(|(adds, _)| adds).sum();
    // The changes that no copy covers.
    let mut left = changes - added;
    let mut waited = 0;
    for (adds, covers) in &paces {
        if 2 * left as u64 > 3 * bound.0 {
            assert!(adds <= covers, "{adds} bytes of changes, {covers} covered");
            waited += 1;
        }
        left = left + adds - covers;
    }
    assert!(waited > 3, "{waited} appends were under the brake");
    bench.rests().await;
    assert!(bench.table().tail.bytes() <= bound.0);
    bench.agrees().await;
}

/// The more an append adds, the more its copies cover, and not much more than that.
#[tokio::test(start_paused = true)]
async fn the_copies_cover_a_little_more_than_an_append_adds() {
    let bound = (512 * KIB, 100_000);
    let mut bench = Bench::new(bound).await;
    let step = Step {
        bytes: 10_000,
        closes: false,
    };
    // Each append has the changes of forty runs, some 400 KiB.
    let mut paces = Vec::new();
    let mut ids = ids();
    for _ in 0..6 {
        let mut sent = Vec::new();
        for workflow_id in ids.by_ref().take(40) {
            let (_, frame) = bench.world.create(&workflow_id, step, None);
            let (logs, entry) = (bench.logs.clone(), Entry::change(frame, None));
            sent.push(tokio::spawn(async move { logs.write(LOG, entry).await }));
        }
        for sent in sent {
            assert_eq!(sent.await.unwrap(), Ok(()));
        }
        paces = bench.paces().await;
    }
    let covering: Vec<_> = paces
        .iter()
        .filter(|(adds, covers)| adds * covers > 0)
        .collect();
    assert!(covering.len() > 3, "{paces:?}");
    for (adds, covers) in covering {
        // One run more than it takes, at most.
        assert!(
            4 * covers <= 5 * adds + 4 * 11_000,
            "{adds} added, {covers} covered"
        );
    }
    assert!(bench.table().tail.bytes() <= bound.0);
    bench.agrees().await;
}

/// A server that has just started doesn't know the last run of a workflow ID if that is stored and
/// owes nothing. The store says so when the next run of the ID is stored.
#[tokio::test(start_paused = true)]
async fn the_next_run_of_an_id_that_only_the_store_knows_takes_its_row() {
    let bound = (8 * KIB, 1_000);
    let mut bench = Bench::new(bound).await;
    let mut ids = ids();
    let workflow_id = ids.next().unwrap();
    let id = id_hash(NAMESPACE, workflow_archetype(), &workflow_id);
    let first = bench.short(&workflow_id).await;
    for workflow_id in ids.by_ref().take(40) {
        bench.short(&workflow_id).await;
    }
    let mut bench = bench.next(bound).await;
    assert_eq!(bench.table().get(first), None);
    assert_eq!(bench.table().last_run(id), None);

    let second = bench.short(&workflow_id).await;
    for workflow_id in ids.by_ref().take(40) {
        bench.short(&workflow_id).await;
    }
    let rows = bench.store.last_runs(&[id]).await.unwrap();
    assert_eq!(rows[0].as_ref().map(|row| row.run), Some(second));
    let row = bench.stored().into_iter().find(|row| row.run == second);
    assert!(row.unwrap().last_run.unwrap().replaces);
    bench.agrees().await;
}

/// What a deleted run needed goes with the append that deletes it.
#[tokio::test(start_paused = true)]
async fn a_deletion_takes_the_run_out_of_the_log() {
    let mut bench = Bench::new(NONE).await;
    let mut ids = ids();
    let first = bench.short(&ids.next().unwrap()).await;
    let second = bench.start(&ids.next().unwrap()).await;
    let from = bench.table().get(second).unwrap().needed_from().unwrap();
    bench.delete(first).await;
    assert_eq!(bench.table().tail.first(), from);
    assert_eq!(segments_of(&bench.store, LOG).await[0].number, from);
    assert_eq!(bench.stored(), []);
    bench.agrees().await;
}

/// While the log is far too long, an append takes its copies first and then the changes. If one of
/// these deletes a run, a copy of it in the same append would stay in the store for ever.
#[tokio::test(start_paused = true)]
async fn a_run_whose_deletion_waits_is_not_stored_any_more() {
    let mut bench = Bench::new((0, 0)).await;
    bench.needs = Duration::from_millis(20);
    let mut bench = bench.next((0, 0)).await;
    let mut ids = ids();
    let (gone, frame) = bench.world.create(&ids.next().unwrap(), LAST, None);
    bench.world.deleted(gone, None);
    let deletes = async {
        // The run is on its way to the log then.
        sleep(bench.needs / 2).await;
        let entry = Entry::workflow_deletion(only(gone), namespace(), None);
        bench.logs.write(LOG, entry).await
    };
    let ((), deleted) = join!(bench.write(frame), deletes);
    assert_eq!(deleted, Ok(()));
    assert_eq!(bench.place(gone).await, None);
    assert_eq!(bench.stored(), []);
    bench.agrees().await;
}

/// The brake looks at how much is still needed, and not at what the log happens to hold.
#[test]
fn the_brake_goes_on_and_off_by_the_bytes_that_are_needed() {
    let mut world = World::of_workflows(false);
    let residents = Residents::default();
    let step = Step {
        bytes: 1_000,
        closes: false,
    };
    let mut bytes = 0;
    for (number, workflow_id) in (1..).zip(ids().take(100)) {
        let (_, frame) = world.create(&workflow_id, step, None);
        let mut table = residents.table(LOG);
        bytes += frame.len() as u64;
        table.tail.grows(&Segment {
            number,
            begins: Begins::Frame,
            body: frame.to_vec(),
        });
        table.apply(number, &frame).unwrap();
    }
    let pressure = |bound| Keeper::with_bound(bound, 1).pressure(LOG, &residents);
    assert_eq!(pressure(bytes), Pressure::None);
    assert_eq!(pressure(bytes * 4 / 5 + 1), Pressure::None);
    assert_eq!(pressure(bytes * 4 / 5 - 1), Pressure::Large);
    assert_eq!(pressure(bytes * 2 / 3 + 1), Pressure::Large);
    assert_eq!(pressure(bytes * 2 / 3 - 1), Pressure::All);
    assert_eq!(
        Keeper::with_bound(1, 1).pressure(LOG, &Residents::default()),
        Pressure::None
    );
}

#[test]
fn a_small_server_and_a_large_one_have_tails_of_16_to_32_mebibytes() {
    let mib = |of: u64| of * KIB * KIB;
    for (memory, bound) in [(1, 16), (4 * 1024, 16), (6 * 1024, 24), (64 * 1024, 32)] {
        let keeper = Keeper::new(mib(memory));
        assert_eq!(keeper.bound, (mib(bound), SEGMENTS), "{memory} MiB");
    }
}
