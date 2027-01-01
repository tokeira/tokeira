//! Copies and deletions of runs, in each order. The store in memory fails if an append takes a
//! row for new that exists, or changes or deletes one that doesn't.

use std::{
    collections::{BTreeMap, BTreeSet},
    mem,
    sync::{OnceLock, atomic::AtomicBool},
};

use proptest::prelude::*;
use time::OffsetDateTime;
use tokeira_storage::fast_path::{Place, StoredRunRow};

use super::*;
use crate::{
    record::{StoredCopy, Whole},
    residents::{Stage, id_hash},
    testing::{ARCHETYPE, NAMESPACE, nodes_of, on_a_paused_clock},
};

mod trims;

const LAST: Step = Step {
    bytes: 40,
    closes: true,
};

/// The row of a run that fits into it.
pub(super) const ROW: What = What::Row {
    parts: 0,
    finished: true,
    visibility_owed: false,
};

/// What a test wants to have in the store of a run.
#[derive(Clone, Copy, Debug)]
pub(super) enum What {
    /// The first so many parts of a copy.
    Parts(u16),
    /// The copy, with so many parts in all.
    Row {
        parts: u16,
        /// Where it goes if the run has finished.
        finished: bool,
        visibility_owed: bool,
    },
    Whole,
}

/// Gives the copies that a test has asked for, once each.
#[derive(Debug, Default)]
pub(super) struct Wants {
    wanted: Mutex<Vec<(RunKey, What)>>,
    /// These as they are, whatever memory has.
    given: Mutex<Vec<RunCopy>>,
    /// A run that is cut when the writer asks. Somebody has loaded it before the copies are
    /// taken in.
    loaded: Mutex<Option<StoredRunRow>>,
    pub(super) refused: Mutex<Vec<(Vec<RunKey>, AppendError)>>,
    /// Memory, if the source is to look into it when it is told of a refusal.
    residents: OnceLock<Arc<Residents>>,
    /// How often the writer has asked.
    asked: AtomicU64,
    /// What it had room for each time.
    pub(super) rooms: Mutex<Vec<Room>>,
}

impl Wants {
    /// Have `what` of `run` go with the next append.
    pub(super) fn want(&self, run: RunKey, what: What) {
        self.wanted.lock().unwrap().push((run, what));
    }
}

impl CopySource for Wants {
    fn copies(&self, log: u8, residents: &Residents, room: Room) -> Vec<RunCopy> {
        self.asked.fetch_add(1, Ordering::Relaxed);
        self.rooms.lock().unwrap().push(room);
        let mut copies = mem::take(&mut *self.given.lock().unwrap());
        let mut table = residents.table(log);
        for (run, what) in mem::take(&mut *self.wanted.lock().unwrap()) {
            copies.push(copy_of(&table, run, what));
        }
        if let Some(row) = self.loaded.lock().unwrap().take() {
            assert!(!table.has_whole(row.run));
            load(&mut table, &row);
        }
        copies
    }

    fn refused(&self, log: u8, runs: &[RunKey], why: &AppendError) {
        // A source that looks for another copy at once would wait for ever.
        if let Some(residents) = self.residents.get() {
            assert!(residents.is_free(log), "the writer still has the table");
        }
        let refused = (runs.to_vec(), why.clone());
        self.refused.lock().unwrap().push(refused);
    }
}

/// A copy as the keeper would make it. It goes on using all parts of the copy before but the
/// last one, and sends no part that is there.
pub(super) fn copy_of(table: &Table, run: RunKey, what: What) -> RunCopy {
    let Some(resident) = table.get(run).filter(|run| run.key().is_some()) else {
        let parts = vec![(0, Vec::new())];
        return RunCopy::Parts {
            run,
            version: 1,
            parts,
        };
    };
    let version = resident.version();
    let kept = resident.copy().map_or(&[][..], |copy| &copy.parts);
    let kept = &kept[..kept.len().saturating_sub(1)];
    let there: BTreeSet<PartKey> = resident.stored_parts().collect();
    let versions = |parts: u16| -> Vec<u64> {
        let versions = (0..parts).map(|part| kept.get(usize::from(part)).copied());
        versions.map(|kept| kept.unwrap_or(version)).collect()
    };
    let new = |versions: &[u64]| {
        let keys = (0..).zip(versions);
        let new = keys.filter(|(part, version)| {
            let (part, version) = (*part, **version);
            !there.contains(&PartKey { part, version })
        });
        new.map(|(part, _)| (part, vec![7])).collect()
    };
    match what {
        What::Parts(parts) => RunCopy::Parts {
            run,
            version,
            parts: new(&versions(parts)),
        },
        What::Row {
            parts,
            finished,
            visibility_owed,
        } => {
            let all_parts = versions(parts);
            let closed = resident.stage() != &Stage::Running;
            let finished = finished && closed;
            let at = OffsetDateTime::UNIX_EPOCH;
            // The nodes are in the row, so that a restart has them, and the parts hold nothing.
            let nodes = resident.nodes().iter();
            let body = Record::Whole(Whole {
                run,
                key: std::borrow::Cow::Borrowed(resident.key().unwrap()),
                version,
                last_run_row: None,
                copy: Some(StoredCopy {
                    version,
                    finished,
                    parts: all_parts.clone(),
                }),
                loose_parts: Vec::new(),
                nodes: nodes
                    .map(|(path, node)| NodeChange::whole(path, node))
                    .collect(),
            });
            RunCopy::Row {
                run,
                version,
                namespace: namespace(),
                place: if finished {
                    Place::Finished { delete_at: at }
                } else {
                    Place::Active { due_at: at }
                },
                body: body.frame().unwrap().to_vec(),
                parts: new(&all_parts),
                all_parts,
                last_run: b"what a start decides by".to_vec(),
                visibility_owed: visibility_owed && closed,
            }
        }
        What::Whole => RunCopy::Whole { run },
    }
}

/// The same row, but it names the parts of `versions` and brings those with the numbers `new`.
fn with_parts(row: &RunCopy, versions: &[u64], new: &[u16]) -> RunCopy {
    let mut copy = row.clone();
    let RunCopy::Row {
        all_parts, parts, ..
    } = &mut copy
    else {
        panic!("it is a row");
    };
    *all_parts = versions.to_vec();
    *parts = new.iter().map(|part| (*part, vec![7])).collect();
    copy
}

fn id(workflow_id: &str) -> IdHash {
    id_hash(NAMESPACE, ARCHETYPE, workflow_id)
}

/// Bring a run into memory from its row.
fn load(table: &mut Table, row: &StoredRunRow) {
    let Record::Whole(whole) = Record::read(&row.body).unwrap() else {
        panic!("a row has the whole run");
    };
    let copy = whole.copy.unwrap();
    assert_eq!(copy.version, row.version);
    let (key, nodes) = (whole.key.into_owned(), nodes_of(whole.nodes));
    table.load(row.run, key, copy, nodes).unwrap();
}

/// A writer whose appends the test holds up, and who asks the test for copies.
struct Copying {
    bench: Bench,
    wants: Arc<Wants>,
    appends: Appends,
    /// Whether appends may go on.
    open: watch::Sender<bool>,
    /// Whether the store refuses copies.
    refuses: Arc<AtomicBool>,
    /// Whether the answer to the next append gets lost.
    loses: Arc<AtomicBool>,
    /// Whether the next append gets lost itself, and nobody hears of that.
    misses: Arc<AtomicBool>,
    /// The last run of each workflow ID, if there is one.
    last: BTreeMap<String, RunKey>,
}

impl Copying {
    async fn new() -> Self {
        let store = InMemoryFastPathStore::default();
        Self::over(store, Table::default()).await
    }

    async fn over(store: InMemoryFastPathStore, table: Table) -> Self {
        let (wants, appends) = (Arc::<Wants>::default(), Appends::default());
        let [refuses, loses, misses] = [(); 3].map(|()| Arc::<AtomicBool>::default());
        let open = watch::Sender::new(true);
        let (noted, goes) = (appends.clone(), open.subscribe());
        let (refuse, lose, miss) = (refuses.clone(), loses.clone(), misses.clone());
        let script = Script(move |call: Call<'_>, at| {
            let Call::Append(append) = call else {
                return now(None);
            };
            match at {
                At::Sent => {
                    noted.note(append);
                    let mut goes = goes.clone();
                    Box::pin(async move {
                        goes.wait_for(|open| *open).await.unwrap();
                        None
                    })
                }
                At::Read if miss.swap(false, Ordering::Relaxed) => now(Some(Fault::NoAnswer)),
                At::Read => {
                    let has_copies = !append.stored.is_empty() || !append.parts.is_empty();
                    let refused = has_copies && refuse.load(Ordering::Relaxed);
                    now(refused.then_some(Fault::Refused))
                }
                At::Written => {
                    let lost = lose.swap(false, Ordering::Relaxed);
                    now(lost.then_some(Fault::NoAnswer))
                }
            }
        });
        let bench = Bench::copying(store, Arc::new(script), wants.clone(), table).await;
        wants.residents.set(bench.residents.clone()).unwrap();
        Self {
            bench,
            wants,
            appends,
            open,
            refuses,
            loses,
            misses,
            last: BTreeMap::new(),
        }
    }

    fn table(&self) -> std::sync::MutexGuard<'_, Table> {
        self.bench.residents.table(LOG)
    }

    fn want(&self, run: RunKey, what: What) {
        self.wants.want(run, what);
    }

    /// Have the next append held up, and come back when a change of nobody's interest is on its
    /// way. What comes after it goes together. `wants` go with that change.
    async fn hold(&mut self, wants: &[(RunKey, What)]) -> Sent {
        self.open.send_replace(false);
        for (run, what) in wants {
            self.want(*run, *what);
        }
        self.bench.create("something else", LAST).await.1
    }

    /// Let everything go on until nothing is left to do.
    async fn finish(&self, sent: impl IntoIterator<Item = Sent>) {
        self.open.send_replace(true);
        for sent in sent {
            assert_eq!(sent.await.unwrap(), Ok(()));
        }
        self.bench.queue.wake();
        turns().await;
    }

    /// Have `what` of `run` in the store.
    async fn copied(&self, run: RunKey, what: What) {
        self.want(run, what);
        self.finish([]).await;
    }

    /// Start a run, by what its caller finds out now.
    async fn start(&mut self, workflow_id: &str, step: Step) -> (RunKey, Sent) {
        let known = self.table().last_run(id(workflow_id));
        let row = match known {
            Some(last) => last.row,
            None => self.row_of(workflow_id).await,
        };
        let (run, frame) = self.bench.world.create(workflow_id, step, row);
        self.last.insert(workflow_id.to_owned(), run);
        (run, self.bench.send(entry(frame)).await)
    }

    async fn started(&mut self, workflow_id: &str, step: Step) -> RunKey {
        let (run, sent) = self.start(workflow_id, step).await;
        self.finish([sent]).await;
        run
    }

    async fn change(&mut self, run: RunKey, step: Step) -> Sent {
        let before = self.bench.now(run).unwrap();
        let frame = self.bench.world.change(run, &before, step);
        self.bench.send(entry(frame)).await
    }

    /// End a run and start the next one of its chain.
    async fn chain(&mut self, workflow_id: &str, run: RunKey) -> (RunKey, Sent) {
        let before = self.bench.now(run).unwrap();
        let row = self.table().last_run(id(workflow_id)).unwrap().row;
        let (next, frame) = self.bench.world.close_and_start(run, &before, row);
        self.last.insert(workflow_id.to_owned(), next);
        (next, self.bench.send(entry(frame)).await)
    }

    /// Delete a run with what its caller finds in the store now, if memory doesn't have all of
    /// it.
    async fn delete(&mut self, workflow_id: &str, run: RunKey) -> Sent {
        let mut deletes = only(run);
        let known = self.table().has_whole(run);
        if !known {
            let rows = self.bench.store.runs_of(namespace(), usize::MAX);
            let rows = rows.await.unwrap();
            let row = rows.into_iter().find(|row| row.run == run).unwrap();
            deletes.copy = Some(row.place.table());
            deletes.parts = row.parts;
            deletes.last_run = Some((id(workflow_id), run));
        }
        if self.last.get(workflow_id) == Some(&run) {
            self.last.remove(workflow_id);
        }
        self.bench.world.deleted(run, None);
        let entry = Entry::workflow_deletion(deletes, namespace(), None);
        self.bench.send(entry).await
    }

    async fn row_of(&self, workflow_id: &str) -> Option<RunKey> {
        let rows = self.bench.store.last_runs(&[id(workflow_id)]).await;
        rows.unwrap().remove(0).map(|row| row.run)
    }

    /// What a restart makes of the log from the oldest segment on that memory says is needed,
    /// before it has loaded anything. The next append takes away what is before that.
    async fn tail(&self) -> Table {
        let needed = self.table().oldest_needed();
        let (mut table, mut reader) = (Table::default(), FrameReader::default());
        for segment in self.bench.segments().await {
            if needed.is_none_or(|(from, _)| segment.number < from) {
                continue;
            }
            for (from, frame) in reader.read(segment).unwrap() {
                table.apply(from, &frame).unwrap();
            }
        }
        table
    }

    /// The same with the copies of the runs that are cut.
    async fn rebuilt(&self) -> Table {
        self.loaded(self.tail().await).await
    }

    async fn loaded(&self, mut table: Table) -> Table {
        let cut = table.runs().filter(|(_, run)| run.key().is_none());
        let cut: Vec<_> = cut.map(|(run, _)| run).collect();
        for run in cut {
            let row = self.bench.store.run(run).await.unwrap();
            load(&mut table, &row.expect("the rest of it is stored"));
        }
        table
    }

    /// Stop, and go on with what a restart has. Nothing may be under way.
    async fn restart(self) -> Self {
        let table = self.rebuilt().await;
        let next = self.restart_with(table).await;
        next.agrees().await;
        next
    }

    async fn restart_with(self, table: Table) -> Self {
        self.bench.state.stop(StopReason::ShuttingDown);
        self.bench.task.await.unwrap();
        let mut next = Self::over(self.bench.store, table).await;
        next.bench.world = self.bench.world;
        next.bench.kept.goes_on_after(&self.bench.kept);
        next.last = self.last;
        next
    }

    /// Memory, a restart and the store say the same of every run and every workflow ID, and the
    /// store has nothing that nobody knows of.
    async fn agrees(&self) {
        self.bench.tail_agrees().await;
        // What the log has, and what it has once an append has taken away all that can go.
        let there = read_again(&self.bench.store, LOG).await;
        for rebuilt in [self.loaded(there).await, self.rebuilt().await] {
            self.agrees_with(rebuilt).await;
        }
    }

    async fn agrees_with(&self, rebuilt: Table) {
        let table = self.table().clone();
        let frames = self.bench.frames().await;
        let expected = self.bench.world.after(frames.clone());
        assert_eq!(counted(frames), running(expected.values()));
        let rows = self.bench.store.runs_of(namespace(), usize::MAX);
        let rows = rows.await.unwrap();
        let mut stored = Table::default();
        for row in &rows {
            let row = self.bench.store.run(row.run).await.unwrap().unwrap();
            load(&mut stored, &row);
        }
        for (run, _) in table.runs().chain(stored.runs()) {
            assert!(expected.contains_key(&run), "{run:?} is gone");
        }
        for (run, state) in &expected {
            let of = |table: &Table| states_of(table).remove(run);
            let stored = of(&stored);
            for table in [&table, &rebuilt] {
                let found = of(table).or_else(|| stored.clone());
                assert_eq!(found.as_ref(), Some(state));
            }
        }
        for (run, resident) in table.runs() {
            let copy = stored.get(run).and_then(|run| run.copy());
            assert_eq!(resident.copy(), copy, "{run:?}");
            let Some(after) = rebuilt.get(run) else {
                assert_eq!(resident.needed_from(), None);
                assert_eq!(resident.loose_parts(), []);
                continue;
            };
            assert_eq!(after.copy(), copy);
            // Only memory knows what was paid since, and a restart looks at all of it again if the
            // copy isn't among the finished runs.
            let is_paid = resident.stage() == &Stage::Settled;
            if is_paid && copy.is_some_and(|copy| !copy.finished) {
                assert_ne!(after.stage(), &Stage::Running);
            } else {
                assert_eq!(after.stage(), resident.stage());
            }
            assert_eq!(after.loose_parts(), resident.loose_parts());
            // Only memory knows that a visibility record is written, and it is written once more
            // after a restart if the log still says that it was owed.
            if resident.owes_visibility() || !after.owes_visibility() {
                assert_eq!(after.needed_from(), resident.needed_from());
            }
            assert_eq!(after.uncovered_bytes(), resident.uncovered_bytes());
        }
        for (run, after) in rebuilt.runs() {
            // The log can still have it although nobody needs it there. At most it says that a
            // visibility record is owed that is written by now.
            assert!(table.get(run).is_some() || after.uncovered_bytes() == 0);
        }

        let mut parts = BTreeSet::new();
        for (run, resident) in stored.runs().chain(table.runs()) {
            parts.extend(resident.stored_parts().map(|part| (run, part)));
        }
        let found = self.bench.store.part_keys();
        assert_eq!(BTreeSet::from_iter(found), parts);

        for workflow_id in ["a", "b", "c"] {
            let row = self.row_of(workflow_id).await;
            for table in [&table, &rebuilt] {
                let known = table.last_run(id(workflow_id));
                if let Some(known) = known {
                    assert_eq!(known.row, row, "the row of {workflow_id}");
                }
                let found = known.map(|last| last.run).or(row);
                assert_eq!(found.as_ref(), self.last.get(workflow_id));
            }
        }
    }

    fn refused(&self) -> Vec<(Vec<RunKey>, AppendError)> {
        mem::take(&mut *self.wants.refused.lock().unwrap())
    }
}

/// Every kind of copy, on its way before the deletion of its run, together with it, or after.
#[tokio::test(start_paused = true)]
async fn a_deletion_leaves_nothing_of_a_copy_whichever_comes_first() {
    let copies = [
        What::Parts(2),
        ROW,
        What::Row {
            parts: 3,
            finished: false,
            visibility_owed: true,
        },
        What::Whole,
    ];
    let cases = copies.into_iter().flat_map(|copy| {
        let before = [None, Some(What::Parts(1)), Some(copies[2])];
        before.map(|before| (copy, before))
    });
    for (copy, before) in cases {
        for order in ["the copy", "both", "the deletion"] {
            let mut it = Copying::new().await;
            let run = it.started("a", SMALL).await;
            if let Some(before) = before {
                it.copied(run, before).await;
            }
            let change = it.change(run, LAST).await;
            it.finish([change]).await;
            let first = if order == "the copy" {
                it.hold(&[(run, copy)]).await
            } else {
                it.hold(&[]).await
            };
            // Its caller sees nothing of a copy that is on its way.
            let deletion = it.delete("a", run).await;
            if order == "both" {
                it.want(run, copy);
            }
            it.finish([first, deletion]).await;
            if order == "the deletion" {
                it.copied(run, copy).await;
            }
            assert_eq!(it.table().get(run), None, "{copy:?} after {before:?}");
            assert_eq!(it.refused(), []);
            it.agrees().await;
            it.restart().await;
        }
    }
}

/// The row that A has left names A, and then B has the ID. What A takes with it is missing when
/// B is stored.
#[tokio::test(start_paused = true)]
async fn an_id_is_not_free_while_its_last_run_exists() {
    for in_one_append in [false, true] {
        let mut it = Copying::new().await;
        let first = it.started("a", LAST).await;
        it.copied(first, ROW).await;
        let second = it.started("a", SMALL).await;
        let held = it.hold(&[]).await;
        let deletion = it.delete("a", first).await;
        if in_one_append {
            it.want(second, ROW);
        }
        it.finish([held, deletion]).await;
        let row = it.row_of("a").await;
        assert_eq!(row, in_one_append.then_some(second));
        assert_eq!(it.refused(), []);
        it.copied(second, ROW).await;
        assert_eq!(it.row_of("a").await, Some(second));
        it.agrees().await;
        let it = it.restart().await;
        // Nothing of it is in the tail any more, so only the store can say so.
        assert_eq!(it.table().last_run(id("a")), None);
        assert_eq!(it.row_of("a").await, Some(second));
    }
}

/// B was never stored, so the row still names A. The ID is free all the same once B is deleted,
/// and A is still there (`DeleteWorkflowExecution`, `service/history/shard/context_impl.go @
/// v1.32.0`).
#[tokio::test(start_paused = true)]
async fn an_id_is_free_once_its_last_run_is_deleted() {
    // The first run is copied before the caller of the second one looks at the ID, or only
    // after that.
    for copied_late in [false, true] {
        let mut it = Copying::new().await;
        let first = it.started("a", LAST).await;
        if copied_late {
            let held = it.hold(&[(first, ROW)]).await;
            let (_, sent) = it.start("a", LAST).await;
            it.finish([held, sent]).await;
        } else {
            it.copied(first, ROW).await;
            it.started("a", LAST).await;
        }
        assert_eq!(it.row_of("a").await, Some(first));
        it.agrees().await;
        let mut it = it.restart().await;
        let second = it.last["a"];
        let deletion = it.delete("a", second).await;
        it.finish([deletion]).await;
        assert_eq!(it.row_of("a").await, None);
        it.agrees().await;
        let mut it = it.restart().await;
        assert!(it.bench.store.run(first).await.unwrap().is_some());
        // The next one finds an ID without a row.
        let third = it.started("a", SMALL).await;
        it.copied(third, ROW).await;
        assert_eq!(it.row_of("a").await, Some(third));
        it.agrees().await;
        it.restart().await;
    }
}

/// A is copied while it runs, in parts, and the row comes only once B has the ID. B is gone
/// before it was ever stored. All that is left of B in the tail is that A isn't the last run.
#[tokio::test(start_paused = true)]
async fn an_old_copy_does_not_make_its_run_the_last_one_again() {
    for chains in [true, false] {
        // Whether the tail still has the record of the copy when A is loaded, or only the end
        // of A.
        for copy_first in [false, true] {
            let mut it = Copying::new().await;
            let first = it.started("a", SMALL).await;
            it.copied(first, What::Parts(1)).await;
            let what = What::Row {
                parts: 1,
                finished: false,
                visibility_owed: false,
            };
            let old_copy = copy_of(&it.table(), first, what);
            if copy_first {
                it.wants.given.lock().unwrap().push(old_copy.clone());
                it.finish([]).await;
                assert_eq!(it.row_of("a").await, Some(first));
            }
            let (second, sent) = if chains {
                it.chain("a", first).await
            } else {
                let end = it.change(first, LAST).await;
                it.finish([end]).await;
                it.start("a", SMALL).await
            };
            it.finish([sent]).await;
            if !copy_first {
                it.wants.given.lock().unwrap().push(old_copy);
                it.finish([]).await;
                assert_eq!(it.row_of("a").await, None);
            }
            let end = it.change(second, LAST).await;
            it.finish([end]).await;
            let deletion = it.delete("a", second).await;
            it.finish([deletion]).await;
            assert_eq!(it.refused(), []);
            assert_eq!(it.row_of("a").await, None);
            it.agrees().await;

            let tail = it.tail().await;
            assert_eq!(tail.get(first).unwrap().key(), None, "it is cut");
            let mut it = it.restart().await;
            assert_eq!(it.table().last_run(id("a")), None);
            // It is still there for whoever knows its key.
            let known = it.table().get(first).map(|run| run.stage().clone());
            assert_eq!(known, Some(Stage::Owing));
            assert!(it.bench.store.run(first).await.unwrap().is_some());
            let third = it.started("a", SMALL).await;
            it.copied(third, ROW).await;
            assert_eq!(it.row_of("a").await, Some(third));
            it.agrees().await;
            it.restart().await;
        }
    }
}

/// The tail has only the end of the run, so memory knows neither its copy nor its workflow ID.
#[tokio::test(start_paused = true)]
async fn a_run_that_is_cut_is_not_deleted_by_its_key_alone() {
    let mut it = Copying::new().await;
    let run = it.started("a", SMALL).await;
    it.copied(run, ROW).await;
    let end = it.change(run, LAST).await;
    it.finish([end]).await;
    let tail = it.tail().await;
    let mut it = it.restart_with(tail).await;
    let gone = RunKey(Uuid::from_u128(77));
    let as_change = |run, guard| {
        let record = Record::Deleted {
            run,
            ran: None,
            visibility_in: Some(namespace()),
        };
        Entry::change(record.frame().unwrap(), guard)
    };
    for (run, is_known) in [(run, true), (gone, false)] {
        assert_eq!(it.table().get(run).is_some(), is_known);
        for is_change in [false, true] {
            let guard = Some(it.bench.residents.lock(LOG, &[id("a")]).await);
            let deletion = if is_change {
                as_change(run, guard)
            } else {
                Entry::workflow_deletion(only(run), namespace(), guard)
            };
            let (appends, before) = (it.appends.count(), it.table().clone());
            let refused = it.bench.send(deletion).await.await.unwrap();
            assert_eq!(refused, Err(WriteError::CopyUnread(run)), "{is_change}");
            assert_eq!(it.appends.count(), appends);
            assert_eq!(*it.table(), before);
            let free = timeout(ms(100), it.bench.residents.lock(LOG, &[id("a")])).await;
            assert!(free.is_ok());
        }
    }
    assert_eq!(
        WriteError::CopyUnread(gone).to_string(),
        "run 00000000-0000-0000-0000-00000000004d can't be deleted by its key alone, because it \
         isn't loaded. Read its copy in the store first, and name what is there"
    );
    assert_eq!(it.row_of("a").await, Some(run));

    // Others that wait with it aren't harmed.
    let held = it.hold(&[]).await;
    let refused = it.bench.send(as_change(run, None)).await;
    let (_, other) = it.start("b", SMALL).await;
    it.finish([held, other]).await;
    assert_eq!(refused.await.unwrap(), Err(WriteError::CopyUnread(run)));

    let deletion = it.delete("a", run).await;
    it.finish([deletion]).await;
    assert_eq!(it.row_of("a").await, None);
    assert_eq!(it.bench.store.run(run).await.unwrap(), None);
    it.agrees().await;
    it.restart().await;
}

/// The store takes the parts of each copy and never its row, while the run goes on.
#[tokio::test(start_paused = true)]
async fn copies_that_are_never_finished_leave_no_more_than_one_of_them() {
    let mut it = Copying::new().await;
    let run = it.started("a", SMALL).await;
    let in_parts = What::Row {
        parts: 3,
        finished: true,
        visibility_owed: false,
    };
    it.copied(run, in_parts).await;
    for turn in 0..12_u16 {
        let step = if turn == 11 { LAST } else { SMALL };
        let change = it.change(run, step).await;
        it.finish([change]).await;
        // The third part is new each time, and those after it are.
        it.copied(run, What::Parts(3 + turn % 3)).await;
        it.refuses.store(true, Ordering::Relaxed);
        it.copied(run, in_parts).await;
        assert_eq!(it.refused().len(), 1);
        it.refuses.store(false, Ordering::Relaxed);
        if turn % 4 == 1 {
            it.copied(run, What::Whole).await;
        }
        let versions = |it: &Copying| {
            let table = it.table();
            let run = table.get(run).unwrap();
            let loose = run.loose_parts().iter().map(|(version, _)| *version);
            (run.version(), loose.collect::<BTreeSet<_>>())
        };
        let (version, of) = versions(&it);
        assert_eq!(of, BTreeSet::from([version]));
        let loose = usize::from(1 + turn % 3);
        assert_eq!(it.bench.store.part_keys().len(), 3 + loose);
        it.agrees().await;
        if turn % 3 == 1 {
            it = it.restart().await;
            assert_eq!(versions(&it).1, of);
        }
    }
    let deletion = it.delete("a", run).await;
    it.finish([deletion]).await;
    assert_eq!(it.bench.store.part_keys(), []);
    assert_eq!(it.bench.store.run(run).await.unwrap(), None);
    assert_eq!(it.row_of("a").await, None);
    it.agrees().await;
}

/// The copy that writes the row goes with the very append that begins the next run.
#[tokio::test(start_paused = true)]
async fn the_start_of_a_run_says_which_run_the_row_names_then() {
    for chains in [false, true] {
        let mut it = Copying::new().await;
        let first = it.started("a", if chains { SMALL } else { LAST }).await;
        let held = it.hold(&[]).await;
        let (second, sent) = if chains {
            it.chain("a", first).await
        } else {
            it.start("a", SMALL).await
        };
        it.want(first, ROW);
        it.finish([held, sent]).await;
        assert_eq!(it.appends.count(), 3);
        let last = it.table().last_run(id("a")).unwrap();
        assert_eq!((last.run, last.row), (second, Some(first)));
        it.agrees().await;
        // The copy of the second run finds the row there, also after a restart.
        let it = it.restart().await;
        it.copied(second, ROW).await;
        assert_eq!(it.refused(), []);
        it.agrees().await;
    }
}

#[tokio::test(start_paused = true)]
async fn only_the_last_run_of_a_chain_writes_the_row_of_its_id() {
    // Which of the three are copied together, and which go with them.
    for case in 0..64_u8 {
        let mut it = Copying::new().await;
        let first = it.started("a", SMALL).await;
        let (second, sent) = it.chain("a", first).await;
        it.finish([sent]).await;
        let (third, sent) = it.chain("a", second).await;
        it.finish([sent]).await;
        let change = it.change(third, LAST).await;
        it.finish([change]).await;
        let runs = [first, second, third];
        let mut sent = vec![it.hold(&[]).await];
        for (index, run) in runs.into_iter().enumerate() {
            if case & 1 << index > 0 {
                it.want(run, ROW);
            }
            if case & 8 << index > 0 {
                sent.push(it.delete("a", run).await);
            }
        }
        it.finish(sent).await;
        let writes = case & 4 > 0 && case & 32 == 0;
        assert_eq!(it.row_of("a").await, writes.then_some(third));
        assert_eq!(it.refused(), []);
        it.agrees().await;
        it.restart().await;
    }
}

#[tokio::test(start_paused = true)]
async fn a_whole_run_in_the_log_says_which_parts_are_loose() {
    let mut it = Copying::new().await;
    let run = it.started("a", SMALL).await;
    let in_parts = What::Row {
        parts: 3,
        finished: false,
        visibility_owed: false,
    };
    it.copied(run, in_parts).await;
    let change = it.change(run, SMALL).await;
    it.finish([change]).await;
    it.copied(run, What::Parts(3)).await;
    let loose = [(2, 2)];
    assert_eq!(it.table().get(run).unwrap().loose_parts(), loose);
    it.copied(run, What::Whole).await;
    it.agrees().await;
    let whole = it.table().get(run).unwrap().needed_from();
    assert_eq!(whole, it.table().oldest_needed().map(|(from, _)| from));
    // The records of the parts are gone, and what they said isn't.
    let mut it = it.restart().await;
    assert_eq!(it.table().get(run).unwrap().loose_parts(), loose);
    let change = it.change(run, SMALL).await;
    it.finish([change]).await;
    it.copied(run, in_parts).await;
    assert_eq!(it.table().get(run).unwrap().loose_parts(), []);
    it.agrees().await;
}

/// The store refuses an append for its copies. The changes in it don't wait, and the source is
/// told.
#[tokio::test(start_paused = true)]
async fn copies_that_the_store_refuses_hold_up_no_change() {
    let mut it = Copying::new().await;
    let (first, second) = (it.started("a", SMALL).await, it.started("b", SMALL).await);
    it.refuses.store(true, Ordering::Relaxed);
    let held = it.hold(&[]).await;
    let (_, sent) = it.start("c", SMALL).await;
    let change = it.change(first, SMALL).await;
    it.want(first, ROW);
    it.want(second, What::Parts(1));
    let before = it.appends.count();
    it.finish([held, sent, change]).await;
    // One with the copies and one without them, which has both changes.
    assert_eq!(it.appends.count(), before + 2);
    let refused = AppendError::Refused("the store was told to refuse this".into());
    assert_eq!(it.refused(), [(vec![first, second], refused.clone())]);
    it.agrees().await;
    // Without any change beside it.
    it.copied(second, ROW).await;
    assert_eq!(it.refused(), [(vec![second], refused)]);
    it.refuses.store(false, Ordering::Relaxed);
    it.copied(second, ROW).await;
    assert!(it.bench.store.run(second).await.unwrap().is_some());
    it.agrees().await;
}

#[tokio::test(start_paused = true)]
async fn a_part_that_exists_already_holds_up_no_change() {
    let mut it = Copying::new().await;
    let run = it.started("a", SMALL).await;
    it.copied(run, What::Parts(1)).await;
    let held = it.hold(&[]).await;
    let (_, sent) = it.start("b", SMALL).await;
    it.wants.given.lock().unwrap().push(RunCopy::Parts {
        run,
        version: 1,
        parts: vec![(0, vec![7])],
    });
    it.finish([held, sent]).await;
    assert_eq!(it.refused(), [(vec![run], AppendError::RowExists)]);
    it.agrees().await;
}

/// The parts of version 2 have taken away those of version 1. If a row named one of these,
/// nobody could read the run any more once the log is trimmed.
#[tokio::test(start_paused = true)]
async fn a_copy_with_a_part_that_a_later_one_took_away_is_not_sent() {
    let mut it = Copying::new().await;
    let run = it.started("a", SMALL).await;
    let in_one_part = What::Row {
        parts: 1,
        finished: true,
        visibility_owed: false,
    };
    it.copied(run, What::Parts(1)).await;
    let late = copy_of(&it.table(), run, in_one_part);
    let change = it.change(run, SMALL).await;
    it.finish([change]).await;
    it.copied(run, What::Parts(1)).await;

    let why = "a copy of version 1 names part 0 of version 1, which the store doesn't have";
    let told = [(vec![run], AppendError::Refused(why.into()))];
    let (appends, before) = (it.appends.count(), it.table().clone());
    let asked = it.wants.asked.load(Ordering::Relaxed);
    it.wants.given.lock().unwrap().push(late.clone());
    it.finish([]).await;
    assert_eq!(it.refused(), told);
    assert_eq!(it.appends.count(), appends);
    assert_eq!(*it.table(), before);
    // The source may have another copy, now that it knows.
    assert_eq!(it.wants.asked.load(Ordering::Relaxed), asked + 2);

    // A change beside it goes on.
    let held = it.hold(&[]).await;
    let (_, sent) = it.start("b", SMALL).await;
    it.wants.given.lock().unwrap().push(late);
    it.finish([held, sent]).await;
    assert_eq!(it.refused(), told);
    assert_eq!(it.appends.count(), appends + 2);

    it.copied(run, in_one_part).await;
    assert!(it.bench.store.run(run).await.unwrap().is_some());
    it.agrees().await;
    it.restart().await;
}

/// The log has let go of the changes between the two. If the older copy took the place of the
/// newer one, nothing would have them any more.
#[tokio::test(start_paused = true)]
async fn a_copy_that_is_older_than_the_one_in_the_store_is_not_sent() {
    let mut it = Copying::new().await;
    let run = it.started("a", SMALL).await;
    let late = copy_of(&it.table(), run, ROW);
    let change = it.change(run, SMALL).await;
    it.finish([change]).await;
    it.copied(run, ROW).await;
    // The same version may be stored once more.
    it.copied(run, ROW).await;
    assert_eq!(it.refused(), []);
    let change = it.change(run, SMALL).await;
    it.finish([change]).await;

    let (appends, before) = (it.appends.count(), it.table().clone());
    it.wants.given.lock().unwrap().push(late);
    it.finish([]).await;
    let why = "a copy of version 1 is older than the store's, which has version 2";
    let told = [(vec![run], AppendError::Refused(why.into()))];
    assert_eq!(it.refused(), told);
    assert_eq!(it.appends.count(), appends);
    assert_eq!(*it.table(), before, "it needs the log for version 3");
    let row = it.bench.store.run(run).await.unwrap().unwrap();
    assert_eq!(row.version, 2);
    it.agrees().await;
    it.restart().await;
}

/// Nobody can say of a run that is cut whether a copy is older than the store's. If the run is
/// loaded before the copy goes, memory can, and the older one doesn't pass.
#[tokio::test(start_paused = true)]
async fn an_older_copy_of_a_run_that_is_loaded_meanwhile_is_not_sent() {
    let mut it = Copying::new().await;
    let run = it.started("a", SMALL).await;
    let late = copy_of(&it.table(), run, ROW);
    let change = it.change(run, SMALL).await;
    it.finish([change]).await;
    it.copied(run, ROW).await;
    let change = it.change(run, SMALL).await;
    it.finish([change]).await;
    let tail = it.tail().await;
    let it = it.restart_with(tail).await;

    let (appends, cut) = (it.appends.count(), it.table().clone());
    it.wants.given.lock().unwrap().push(late.clone());
    it.finish([]).await;
    assert_eq!(it.refused(), []);
    assert_eq!(*it.table(), cut, "it is passed over");

    let row = it.bench.store.run(run).await.unwrap();
    *it.wants.loaded.lock().unwrap() = row;
    it.wants.given.lock().unwrap().push(late);
    it.finish([]).await;
    let why = "a copy of version 1 is older than the store's, which has version 2";
    let told = [(vec![run], AppendError::Refused(why.into()))];
    assert_eq!(it.refused(), told);
    assert_eq!(it.appends.count(), appends);
    let row = it.bench.store.run(run).await.unwrap().unwrap();
    assert_eq!(row.version, 2);
    assert_eq!(it.table().get(run).unwrap().version(), 3);
    it.agrees().await;
    it.restart().await;
}

/// Each part of a copy comes with it, or came before for the same version, or is at the same
/// place in the last complete copy.
#[tokio::test(start_paused = true)]
async fn a_copy_that_names_a_part_that_nobody_brought_is_not_sent() {
    let mut it = Copying::new().await;
    let run = it.started("a", SMALL).await;
    let in_parts = What::Row {
        parts: 2,
        finished: true,
        visibility_owed: false,
    };
    it.copied(run, in_parts).await;
    let change = it.change(run, SMALL).await;
    it.finish([change]).await;
    let good = copy_of(&it.table(), run, in_parts);
    let with = |versions, new| with_parts(&good, versions, new);
    assert_eq!(good, with(&[1, 2], &[1]));
    for (versions, new, part, version) in [
        (&[1, 2][..], &[][..], 1, 2),
        (&[2, 2], &[1], 0, 2),
        (&[1, 1, 1], &[], 2, 1),
        (&[1, 3], &[], 1, 3),
    ] {
        let (appends, before) = (it.appends.count(), it.table().clone());
        it.wants.given.lock().unwrap().push(with(versions, new));
        it.finish([]).await;
        let why = format!(
            "a copy of version 2 names part {part} of version {version}, which the store doesn't \
             have"
        );
        assert_eq!(it.refused(), [(vec![run], AppendError::Refused(why))]);
        assert_eq!(it.appends.count(), appends);
        assert_eq!(*it.table(), before);
    }
    it.wants.given.lock().unwrap().push(good);
    it.finish([]).await;
    assert_eq!(it.refused(), []);
    it.agrees().await;
    it.restart().await;
}

/// A deletion goes by the parts that the copy names. If the store had others, they would outlive
/// the run.
#[tokio::test(start_paused = true)]
async fn a_copy_that_brings_a_part_that_it_does_not_name_is_not_sent() {
    let mut it = Copying::new().await;
    let run = it.started("a", SMALL).await;
    // Because of the visibility record, memory keeps the run once it is stored.
    let in_parts = What::Row {
        parts: 2,
        finished: true,
        visibility_owed: true,
    };
    it.copied(run, in_parts).await;
    let end = it.change(run, LAST).await;
    it.finish([end]).await;
    let good = copy_of(&it.table(), run, in_parts);
    assert_eq!(good, with_parts(&good, &[1, 2], &[1]));
    for (versions, new, part) in [
        (&[][..], &[0][..], 0),
        (&[1, 2], &[1, 2], 2),
        // It goes on using part 0 of the copy before, and brings another one.
        (&[1, 2], &[0, 1], 0),
    ] {
        let (appends, before) = (it.appends.count(), it.table().clone());
        let parts = it.bench.store.part_keys();
        let bad = with_parts(&good, versions, new);
        it.wants.given.lock().unwrap().push(bad);
        it.finish([]).await;
        let why = format!(
            "a copy of version 2 brings part {part} of that version, but doesn't name it, so it \
             would never be deleted"
        );
        assert_eq!(it.refused(), [(vec![run], AppendError::Refused(why))]);
        assert_eq!(it.appends.count(), appends);
        assert_eq!(*it.table(), before);
        assert_eq!(it.bench.store.part_keys(), parts);
    }
    it.wants.given.lock().unwrap().push(good);
    it.finish([]).await;
    assert_eq!(it.refused(), []);
    assert_eq!(it.bench.store.part_keys().len(), 2);
    assert!(it.table().has_whole(run));
    let gone = it.delete("a", run).await;
    it.finish([gone]).await;
    assert_eq!(it.bench.store.part_keys(), []);
    assert_eq!(it.bench.store.run(run).await.unwrap(), None);
    it.agrees().await;
    it.restart().await;
}

/// One change is to blame, and a copy was with it. The source hears nothing of that.
#[tokio::test(start_paused = true)]
async fn copies_are_not_blamed_for_a_change() {
    let (bad, wants) = (Arc::new(Mutex::new(Vec::new())), Arc::<Wants>::default());
    let script = Arc::new(Script(refusing(bad.clone())));
    let store = InMemoryFastPathStore::default();
    let mut bench = Bench::copying(store, script, wants.clone(), Table::default()).await;
    let (run, sent) = bench.create("a", SMALL).await;
    assert_eq!(sent.await.unwrap(), Ok(()));
    let frame = bench.world.create("b", SMALL, None).1;
    bad.lock().unwrap().push(Bytes::clone(&frame));
    wants.wanted.lock().unwrap().push((run, ROW));
    let sent = bench.send(entry(frame)).await;
    let answer = sent.await.unwrap();
    assert!(matches!(answer, Err(WriteError::ChangeRefused(_))));
    assert!(wants.refused.lock().unwrap().is_empty());
    bench.agrees().await;
}

/// A run that is larger than an append never fits beside changes, and they come without a
/// pause. So it goes before them, alone.
#[tokio::test(start_paused = true)]
async fn a_large_run_goes_into_the_log_before_the_changes_that_wait() {
    let mut it = Copying::new().await;
    let run = it.started("a", LARGE).await;
    let held = it.hold(&[]).await;
    let mut sent = vec![held];
    for workflow_id in ["b", "c"] {
        sent.push(it.start(workflow_id, SMALL).await.1);
    }
    it.want(run, What::Whole);
    let before = it.appends.count();
    it.finish(sent).await;
    assert_eq!(it.appends.count(), before + 3 + 1);
    let needed = it.table().get(run).unwrap().needed_from().unwrap();
    let after = it.table().get(it.last["b"]).unwrap().needed_from().unwrap();
    assert!(needed < after);
    it.agrees().await;
    it.restart().await;
}

#[tokio::test(start_paused = true)]
async fn copies_need_no_change_to_go_with() {
    let mut it = Copying::new().await;
    turns().await;
    let asked = |it: &Copying| it.wants.asked.swap(0, Ordering::Relaxed);
    assert_eq!(asked(&it), 1, "a writer asks when it begins");
    let run = it.started("a", SMALL).await;
    asked(&it);
    turns().await;
    assert_eq!(asked(&it), 0, "nobody has a reason to ask");
    let appends = it.appends.count();
    it.copied(run, ROW).await;
    assert_eq!(it.appends.count(), appends + 1);
    assert_eq!(asked(&it), 2, "once more after the copy");
    assert!(it.bench.store.run(run).await.unwrap().is_some());
}

/// What clients and the source of the copies do at about the same time.
#[derive(Clone, Debug)]
struct Round {
    /// For each of some workflow IDs what is asked for. The first is on its way alone, and the
    /// others then go together.
    acts: BTreeMap<usize, Act>,
    /// What is to be copied: of which workflow ID, which of its runs, and whether it goes with
    /// the first change or with the others.
    wants: Vec<(usize, usize, What, bool)>,
    trouble: Trouble,
    restarts: bool,
}

#[derive(Clone, Copy, Debug)]
enum Act {
    /// The next run, whether or not there is one that runs.
    Begin,
    /// A change of the run, if it runs.
    Change(Step),
    /// The end of one of the runs that have finished.
    Delete(usize),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Trouble {
    None,
    RefusedCopies,
    LostAnswer,
}

fn rounds() -> impl Strategy<Value = Vec<Round>> {
    let act = prop_oneof![
        3 => Just(Act::Begin),
        2 => Just(Act::Change(SMALL)),
        2 => Just(Act::Change(LAST)),
        4 => (0..4_usize).prop_map(Act::Delete),
    ];
    let what = prop_oneof![
        2 => (0..4_u16).prop_map(What::Parts),
        6 => (0..4_u16, any::<bool>(), any::<bool>()).prop_map(
            |(parts, finished, visibility_owed)| What::Row { parts, finished, visibility_owed },
        ),
        1 => Just(What::Whole),
    ];
    let trouble = prop_oneof![
        6 => Just(Trouble::None),
        1 => Just(Trouble::RefusedCopies),
        1 => Just(Trouble::LostAnswer),
    ];
    let round = (
        prop::collection::btree_map(0..3_usize, act, 0..=3),
        prop::collection::vec((0..3_usize, 0..4_usize, what, any::<bool>()), 0..5),
        trouble,
        prop::bool::weighted(0.2),
    );
    let round = round.prop_map(|(acts, wants, trouble, restarts)| Round {
        acts,
        wants,
        trouble,
        restarts,
    });
    prop::collection::vec(round, 1..20)
}

/// The runs of each workflow ID that aren't deleted, the oldest first.
type Runs = [Vec<RunKey>; 3];

impl Copying {
    /// Whether `run` still runs. If it does and isn't in memory, it is loaded, because whoever
    /// changes it needs it there.
    async fn runs(&self, run: RunKey) -> bool {
        let is_running = |table: &Table| {
            let run = table.get(run)?;
            Some(run.stage() == &Stage::Running)
        };
        let known = is_running(&self.table());
        if let Some(runs) = known {
            return runs;
        }
        let row = self.bench.store.run(run).await.unwrap().unwrap();
        let mut stored = Table::default();
        load(&mut stored, &row);
        let runs = is_running(&stored).unwrap();
        if runs {
            load(&mut self.table(), &row);
        }
        runs
    }

    /// Do as a client asks, as far as that is possible.
    async fn act(&mut self, runs: &mut Vec<RunKey>, workflow_id: &str, act: Act) -> Option<Sent> {
        let last = self.last.get(workflow_id).copied();
        let runs_now = match last {
            Some(run) => self.runs(run).await,
            None => false,
        };
        match (act, last) {
            (Act::Begin, Some(run)) if runs_now => {
                let (next, sent) = self.chain(workflow_id, run).await;
                runs.push(next);
                Some(sent)
            }
            (Act::Begin, _) => {
                let (run, sent) = self.start(workflow_id, LAST).await;
                runs.push(run);
                Some(sent)
            }
            (Act::Change(step), Some(run)) if runs_now => Some(self.change(run, step).await),
            (Act::Change(step), _) => {
                let (run, sent) = self.start(workflow_id, step).await;
                runs.push(run);
                Some(sent)
            }
            (Act::Delete(which), _) => {
                let finished = runs.len() - usize::from(runs_now);
                let run = runs.remove(which.checked_rem(finished)?);
                Some(self.delete(workflow_id, run).await)
            }
        }
    }

    async fn round(&mut self, runs: &mut Runs, round: &Round) {
        self.open.send_replace(false);
        let refuses = round.trouble == Trouble::RefusedCopies;
        self.refuses.store(refuses, Ordering::Relaxed);
        let loses = round.trouble == Trouble::LostAnswer;
        self.loses.store(loses, Ordering::Relaxed);
        let wants = |it: &Self, runs: &Runs, early| {
            for (of, which, what, goes_early) in &round.wants {
                let runs = &runs[*of];
                if *goes_early == early
                    && let Some(which) = which.checked_rem(runs.len())
                {
                    it.want(runs[which], *what);
                }
            }
        };
        wants(self, runs, true);
        let mut sent = Vec::new();
        for (index, act) in &round.acts {
            let workflow_id = ["a", "b", "c"][*index];
            sent.extend(self.act(&mut runs[*index], workflow_id, *act).await);
            if sent.len() == 1 {
                wants(self, runs, false);
            }
        }
        self.finish(sent).await;
        let refused = self.refused();
        assert!(refuses || refused.is_empty(), "{refused:?}");
        self.refuses.store(false, Ordering::Relaxed);
        self.agrees().await;
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(200))]

    // Feature: fast-path, Property 3
    // A restart from the oldest segment that is needed has every run, every row and every
    // workflow ID as memory has them, after each step of any history of changes, copies and
    // deletions.
    #[test]
    fn a_restart_from_the_oldest_needed_segment_finds_everything(rounds in rounds()) {
        on_a_paused_clock(async {
            let (mut it, mut runs) = (Copying::new().await, Runs::default());
            for round in &rounds {
                it.round(&mut runs, round).await;
                if round.restarts {
                    it = it.restart().await;
                }
            }
        });
    }
}
