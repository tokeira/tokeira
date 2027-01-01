use std::{borrow::Cow, collections::BTreeMap, slice, time::Duration};

use tokeira_chasm::{ChasmNode, LifecycleState, NodeMetadata, VersionedTransition};
use tokeira_storage::{
    ExpectedVersion, NodeWrite,
    fast_path::{RunTable, Trim},
};
use tokio::{sync::oneshot, time::timeout};
use uuid::Uuid;

use super::*;
use crate::{
    record::Frame,
    testing::{self, ARCHETYPE, NAMESPACE, State, Step, World, counted, counted_on, running},
};

const SMALL: Step = Step {
    bytes: 40,
    closes: false,
};
const LAST: Step = Step {
    bytes: 40,
    closes: true,
};

impl Residents {
    /// Whether nobody has the table of `log`. It is here because only this module can ask
    /// without waiting.
    pub(crate) fn is_free(&self, log: u8) -> bool {
        self.tables[usize::from(log)].try_lock().is_ok()
    }
}

impl Tail {
    /// All that a trim or the keeper can learn from this, wherever they look.
    pub(crate) fn says(&self) -> Vec<(u64, (u64, u64), Option<Trim>)> {
        let numbers = self.first()..=self.first() + self.segments();
        let says = numbers.map(|from| (from, self.since(from), self.trim(from, u64::MAX)));
        says.collect()
    }
}

impl Table {
    /// Forget who has made what of this, and what of it is handed out. A server that has only just
    /// read its logs has the same runs as the one before it, and differs in this.
    pub(crate) fn is_as_found(&mut self) {
        self.found = Found::default();
        for resident in self.runs.values_mut() {
            resident.is_found();
        }
    }

    /// Check that the orders that were kept while the log was read say what a look at every run
    /// says. No run may have changed since then.
    pub(crate) fn has_found_all_that_is_owed(&self) {
        let mut all = Found::default();
        for (run, resident) in &self.runs {
            let places = resident.places(true);
            all.tasks.extend(places.tasks.map(|place| (place, *run)));
            all.deadlines
                .extend(places.deadline.map(|deadline| (deadline, *run)));
        }
        assert_eq!(self.found, all);
    }
}

fn copy(version: u64) -> StoredCopy {
    StoredCopy {
        version,
        finished: false,
        parts: Vec::new(),
    }
}

fn stored(run: RunKey, copy: StoredCopy, last_run: bool, visibility_owed: bool) -> Frame {
    let record = Record::Stored {
        run,
        copy,
        last_run,
        visibility_owed,
    };
    record.frame().unwrap()
}

fn parts(run: RunKey, version: u64, parts: Vec<u16>) -> Frame {
    let record = Record::StoredPart {
        run,
        version,
        parts,
    };
    record.frame().unwrap()
}

/// A table that has taken in `frames`, each in a segment of its own, from `first` on.
fn table(first: u64, frames: &[Frame]) -> Table {
    let mut table = Table::default();
    for (number, frame) in (first..).zip(frames) {
        table.apply(number, frame).unwrap();
    }
    table
}

/// Without how many runs have ended. The log's row says how many of them had begun before a tail
/// that is cut.
fn without_tail(mut table: Table) -> Table {
    table.tail = Default::default();
    table
}

fn id(workflow_id: &str) -> IdHash {
    id_hash(NAMESPACE, ARCHETYPE, workflow_id)
}

fn data_of(nodes: &Nodes) -> usize {
    let data = nodes.values().filter_map(|node| node.data.as_ref());
    data.map(Vec::len).sum()
}

fn bytes_of(frames: &[Frame]) -> usize {
    frames.iter().map(|frame| frame.len()).sum()
}

/// A run of six versions, the last one closed, with its frames and its states.
fn story(world: &mut World) -> (RunKey, Vec<Frame>, Vec<State>) {
    let (run, frame) = world.create("order", SMALL, None);
    let mut frames = vec![frame];
    let mut states = Vec::new();
    for version in 1..=6 {
        let now = world.after(frames.clone()).remove(&run).unwrap();
        if version < 6 {
            let step = if version == 5 { LAST } else { SMALL };
            frames.push(world.change(run, &now, step));
        }
        states.push(now);
    }
    (run, frames, states)
}

#[test]
fn a_run_is_what_its_changes_make_it() {
    let mut world = World::default();
    let (run, frames, states) = story(&mut world);
    let mut table = Table::default();
    for (index, frame) in frames.iter().enumerate() {
        table.apply(10 + index as u64, frame).unwrap();
        let resident = table.get(run).unwrap();
        assert_eq!(resident.nodes(), &states[index].nodes);
        assert_eq!(resident.version(), states[index].version);
        let data = data_of(resident.nodes());
        assert_eq!(resident.bytes(), RUN_BYTES + data);
        assert_eq!(resident.key(), Some(world.key(run)));
        let stage = if index == 5 {
            Stage::Owing
        } else {
            Stage::Running
        };
        assert_eq!(resident.stage(), &stage);
    }
    let resident = table.get(run).unwrap();
    assert_eq!(resident.needed_from(), Some(10));
    assert_eq!(resident.uncovered_bytes(), bytes_of(&frames));
    assert_eq!(table.oldest_needed(), Some((10, run)));
}

// A task has waited since the change that has brought it, however often its run has changed since.
#[test]
fn a_run_has_its_place_by_the_change_that_brought_its_oldest_task() {
    let mut world = World::default();
    let (run, frames, _) = story(&mut world);
    let mut table = table(10, &frames);
    for places in [[10, 11, 12, 13, 14, 15], [0, 0, 0, 13, 14, 15]] {
        let resident = table.runs.get_mut(&run).unwrap();
        for (version, place) in (1..).zip(places) {
            let root = resident.nodes.get_mut(ROOT).unwrap();
            let task = &mut root.metadata.outbox.side_effect_tasks[0];
            task.id.versioned_transition.transition_count = version;
            assert_eq!(resident.places(true).tasks, Some(place));
        }
        // It covers the first three changes, so they are older than all that the log is needed for.
        table
            .apply(16, &stored(run, copy(3), false, false))
            .unwrap();
    }
}

#[test]
fn a_copy_covers_the_changes_up_to_its_version_and_no_others() {
    let mut world = World::default();
    let (run, frames, _) = story(&mut world);
    for version in 1..=6 {
        let mut table = table(10, &frames);
        table
            .apply(16, &stored(run, copy(version), false, false))
            .unwrap();
        let resident = table.get(run).unwrap();
        let from = (version < 6).then_some(10 + version);
        assert_eq!(resident.needed_from(), from);
        assert_eq!(table.oldest_needed(), from.map(|from| (from, run)));
        let left = &frames[usize::try_from(version).unwrap()..];
        assert_eq!(resident.uncovered_bytes(), bytes_of(left));
        assert_eq!(resident.copy(), Some(&copy(version)));
        assert_eq!(resident.version(), 6);
    }
}

#[test]
fn the_run_whose_change_is_oldest_holds_the_log() {
    let mut world = World::default();
    let (first, create) = world.create("a", SMALL, None);
    let (second, other) = world.create("b", SMALL, None);
    let now = world.after([create.clone()]).remove(&first).unwrap();
    let change = world.change(first, &now, SMALL);
    let now = world.after([create.clone(), change.clone()]).remove(&first);
    let mut table = table(1, &[create, other, change]);
    assert_eq!(table.oldest_needed(), Some((1, first)));
    table
        .apply(4, &stored(first, copy(1), false, false))
        .unwrap();
    assert_eq!(table.oldest_needed(), Some((2, second)));
    table
        .apply(5, &stored(second, copy(1), false, false))
        .unwrap();
    assert_eq!(table.oldest_needed(), Some((3, first)));
    table.apply(6, &world.deleted(first, now.as_ref())).unwrap();
    assert_eq!(table.oldest_needed(), None);
}

#[test]
fn the_log_keeps_what_says_that_visibility_is_owed() {
    let mut world = World::default();
    let (run, mut frames, _) = story(&mut world);
    frames.push(stored(run, copy(6), false, true));
    let mut whole = table(10, &frames);
    // The same from a tail that begins with this record, because nothing before it is needed.
    let mut tail = table(16, &frames[6..]);
    for table in [&mut whole, &mut tail] {
        assert_eq!(table.oldest_needed(), Some((16, run)));
        table.visibility_written(run);
        assert_eq!(table.oldest_needed(), None);
    }
}

/// Two tails that differ in nothing but the bytes that a run had when it ended, behind the same
/// count of what ran before them. Nobody loads the run, and what it had is gone in the end.
#[test]
fn the_runs_are_counted_rightly_before_one_of_them_is_loaded() {
    let root = |state, fill, bytes| ChasmNode {
        metadata: NodeMetadata::new(ARCHETYPE, Some(state), VersionedTransition::default()),
        data: Some(vec![fill; bytes]),
    };
    let write = |path: &[u8], node| NodeWrite {
        encoded_path: path.to_vec(),
        node,
        expected: ExpectedVersion::Absent,
    };
    let (began, ended) = (
        root(LifecycleState::Running, 1, 100),
        write(ROOT, root(LifecycleState::Completed, 2, 100)),
    );
    // Its root has another length than before, so it adds nothing only because the run has ended.
    let ended_again = write(ROOT, root(LifecycleState::Completed, 3, 170));
    let runs = [1, 2].map(|number| RunKey(Uuid::from_u128(number)));
    let key = ExecutionKey::new(NAMESPACE, "a", "r");
    let change = |version, closes, before, node| {
        Record::Change(Change {
            run: runs[0],
            version,
            closes,
            nodes: vec![NodeChange::new(node, Some(before)).unwrap()],
        })
    };

    let sum = |(runs, bytes), record: &Record<'_>| {
        let adds = record.adds();
        (runs + adds.0, bytes + adds.1)
    };
    let mut suffixes = Vec::new();
    for (children, left) in [([900, 100], 200), ([100, 900], 1_000)] {
        let nodes = children.map(|bytes| {
            let mut child = root(LifecycleState::Running, 1, bytes);
            child.metadata.lifecycle_state = None;
            [write(ROOT, began.clone()), write(b"child", child)]
        });
        let trimmed = [0, 1].map(|of: usize| {
            Record::Create(Create {
                run: runs[of],
                key: Cow::Borrowed(&key),
                last_run_row: None,
                nodes: nodes[of]
                    .iter()
                    .map(|write| NodeChange::new(write, None).unwrap())
                    .collect(),
            })
        });
        let row = trimmed.iter().fold((0, 0), sum);
        assert_eq!(row, (2, 1_200));
        let had = 100 + children[0] as u64;
        let tail = [
            change(2, Some(had), &began, &ended),
            // It can change once more after its end, which takes nothing away again.
            change(3, None, &ended.node, &ended_again),
            Record::Deleted {
                run: runs[0],
                ran: None,
                visibility_in: Some(testing::namespace()),
            },
        ];
        assert_eq!(tail.iter().fold(row, sum), (1, left));

        // Memory finds the same, however little of the run it has.
        for from in [0, 2] {
            let all = trimmed.iter().chain(&tail);
            let frames: Vec<_> = all
                .skip(from)
                .map(|record| record.frame().unwrap())
                .collect();
            table(1, &frames);
        }
        suffixes.push([
            change(2, None, &began, &ended),
            change(3, None, &ended.node, &ended_again),
        ]);
    }
    assert_eq!(suffixes[0], suffixes[1]);
}

/// The callback deliveries of a run go with it although one of them still waits for its next
/// attempt. Nothing of them is counted then, wherever the tail begins.
#[test]
fn deliveries_that_still_wait_are_not_counted_once_they_are_deleted() {
    let mut world = World::default();
    let (run, create) = world.create("a", SMALL, None);
    let ran = world.after([create.clone()]).remove(&run).unwrap();
    let end = world.change(run, &ran, LAST);
    let (deliveries, begin) = world.create("the deliveries of a", SMALL, None);
    let wait = world.after([begin.clone()]).remove(&deliveries).unwrap();
    let attempt = world.change(deliveries, &wait, SMALL);
    let mut log = vec![create, end, begin, attempt];
    let wait = world.after(log.clone()).remove(&deliveries);
    assert_eq!(counted(log.clone()), running(&wait));
    log.push(world.deleted(deliveries, wait.as_ref()));
    log.push(world.deleted(run, None));
    assert_eq!(counted(log.clone()), (0, 0));
    // A trim takes away the beginning of the run, its end, or all but the deletions. The log's
    // row then says what ran before that.
    for trimmed in 0..=log.len() {
        let (before, tail) = log.split_at(trimmed);
        assert_eq!(without_tail(table(1, tail)), Table::default());
        let row = running(world.after(before.to_vec()).values());
        let tail = tail.to_vec();
        assert_eq!(counted_on(row, tail), (0, 0), "without the first {trimmed}");
    }
}

/// What a deletion says of its run is held against memory, if memory has all of the run.
#[test]
fn a_deletion_that_is_wrong_about_its_run_is_refused() {
    let mut world = World::default();
    let (run, frames, states) = story(&mut world);
    let had = data_of(&states[4].nodes) as u64;
    for (version, right, wrong) in [
        (5, Some(had), [None, Some(had - 1)]),
        (6, None, [Some(had), Some(0)]),
    ] {
        for says in [right, wrong[0], wrong[1]] {
            let deleted = Record::Deleted {
                run,
                ran: says,
                visibility_in: None,
            };
            let frame = deleted.frame().unwrap();
            let found = right;
            let expected = if says == right {
                Ok(())
            } else {
                Err(Mismatch::End { run, says, found })
            };
            let there = table(1, &frames[..version]).apply(9, &frame);
            assert_eq!(there, expected, "{says:?} at version {version}");
            // Nobody can tell of a run that memory has in part or not at all.
            for from in [version - 1, version] {
                let mut cut = table(9, &frames[from..version]);
                assert_eq!(cut.apply(9, &frame), Ok(()));
                assert_eq!(without_tail(cut), Table::default());
            }
        }
    }
}

/// What a change says of the end of its run is held against what memory has, at once or when the
/// run is loaded.
#[test]
fn a_change_that_is_wrong_about_the_end_of_its_run_is_refused() {
    let mut world = World::default();
    let (run, mut frames, mut states) = story(&mut world);
    frames.push(world.change(run, &states[5], LAST));
    states.push(world.after(frames.clone()).remove(&run).unwrap());
    let had = |version: usize| data_of(&states[version - 1].nodes) as u64;
    for (version, right, wrong) in [
        (5, None, [Some(had(4)), Some(0)]),
        (6, Some(had(5)), [None, Some(had(5) + 1)]),
        // It has ended already.
        (7, None, [Some(had(6)), Some(had(5))]),
    ] {
        let before = &frames[..version - 1];
        for says in [right, wrong[0], wrong[1]] {
            let Record::Change(mut change) = Record::read(&frames[version - 1]).unwrap() else {
                panic!("the story goes on with changes");
            };
            change.closes = says;
            let frame = Record::Change(change).frame().unwrap();
            let found = right;
            let expected = if says == right {
                Ok(())
            } else {
                Err(Mismatch::End { run, says, found })
            };
            let there = table(1, before).apply(9, &frame);
            assert_eq!(there, expected, "{says:?} at version {version}");
            // Nobody can tell before the copy is there.
            let mut cut = table(9, &[frame]);
            let nodes = states[version - 2].nodes.clone();
            let loaded = cut.load(run, world.key(run).clone(), copy(version as u64 - 1), nodes);
            assert_eq!(loaded, expected, "{says:?} at version {version}");
        }
    }
    let wrong = Mismatch::End {
        run,
        says: None,
        found: Some(3),
    };
    let expected = format!(
        "a record says of run {} that it doesn't end, but here it ends and had 3 bytes of data",
        run.0
    );
    assert_eq!(wrong.to_string(), expected);
}

/// Every place where a tail can begin, with every copy that such a tail can have.
#[test]
fn a_run_that_was_cut_is_the_same_once_its_copy_is_loaded() {
    let mut world = World::default();
    let (run, frames, states) = story(&mut world);
    for begins in 2..=6_u64 {
        let tail = &frames[usize::try_from(begins).unwrap() - 1..];
        for version in begins - 1..=6 {
            let mut cut = table(begins, tail);
            let resident = cut.get(run).unwrap();
            let changes = tail.iter().cloned().map(Bytes::from).collect();
            assert_eq!(resident.stage(), &Stage::Cut { changes });
            assert_eq!(resident.version(), 6);
            assert_eq!(resident.needed_from(), Some(begins));
            assert_eq!(resident.bytes(), RUN_BYTES + bytes_of(tail));

            let copied = &states[usize::try_from(version).unwrap() - 1];
            let (key, nodes) = (world.key(run).clone(), copied.nodes.clone());
            cut.load(run, key, copy(version), nodes).unwrap();
            let mut whole = table(1, &frames);
            whole
                .apply(7, &stored(run, copy(version), true, false))
                .unwrap();
            assert!(cut.get(run).unwrap().inherited());
            whole.is_as_found();
            assert_eq!(cut.runs, whole.runs);
            assert_eq!(cut.needed, whole.needed);
        }
    }
}

#[test]
fn a_tail_with_a_gap_before_it_is_refused_and_the_run_stays_cut() {
    let mut world = World::default();
    let (run, frames, states) = story(&mut world);
    let mut cut = table(4, &frames[3..]);
    let before = cut.clone();
    let key = world.key(run).clone();
    let loaded = cut.load(run, key, copy(2), states[1].nodes.clone());
    let too_old = Mismatch::Version {
        run,
        version: 2,
        found: 6,
    };
    assert_eq!(loaded, Err(too_old));
    assert_eq!(cut, before);
}

#[test]
fn a_run_without_a_trace_in_the_tail_is_loaded_as_its_copy_says() {
    let mut world = World::default();
    let (run, _, states) = story(&mut world);
    let mut table = Table::default();
    let key = world.key(run).clone();
    let load = |table: &mut Table, state: &State| {
        table.load(run, key.clone(), copy(state.version), state.nodes.clone())
    };
    load(&mut table, &states[5]).unwrap();
    let resident = table.get(run).unwrap();
    assert_eq!(resident.nodes(), &states[5].nodes);
    assert_eq!(resident.stage(), &Stage::Owing);
    assert_eq!(resident.needed_from(), None);
    // Whoever comes second with an older copy changes nothing.
    let before = table.clone();
    load(&mut table, &states[2]).unwrap();
    assert_eq!(table, before);
}

#[test]
fn a_tail_can_begin_with_the_parts_of_an_older_copy() {
    let mut world = World::default();
    let (run, frames, _) = story(&mut world);
    // The change to version 5 lies before the tail, and the copy at the end covers it.
    let tail = [
        parts(run, 4, vec![0, 1]),
        frames[5].clone(),
        stored(run, copy(5), false, false),
    ];
    let table = table(5, &tail);
    let resident = table.get(run).unwrap();
    assert_eq!(resident.version(), 6);
    assert_eq!(resident.needed_from(), Some(6));
    assert_eq!(resident.loose_parts(), [], "they went when the copy came");
}

#[test]
fn the_parts_of_a_newer_copy_take_the_place_of_those_left_over() {
    let mut world = World::default();
    let (run, frames, _) = story(&mut world);
    let mut table = table(1, &frames);
    let mut loose = |version, numbers: &[u16]| {
        let record = parts(run, version, numbers.to_vec());
        table.apply(7, &record).unwrap();
        table.get(run).unwrap().loose_parts().to_vec()
    };
    assert_eq!(loose(3, &[0, 1]), [(3, 0), (3, 1)]);
    assert_eq!(loose(3, &[2]), [(3, 0), (3, 1), (3, 2)]);
    assert_eq!(loose(5, &[1]), [(5, 1)]);
}

#[test]
fn a_run_that_is_in_its_copy_needs_no_memory() {
    let mut world = World::default();
    let (run, frames, _) = story(&mut world);
    let copied = stored(run, copy(6), true, false);
    let tails = [
        vec![copied.clone()],
        vec![frames[5].clone(), copied.clone()],
        vec![parts(run, 6, vec![0]), copied],
    ];
    for tail in tails {
        assert_eq!(without_tail(table(6, &tail)), Table::default());
    }
}

/// `deleted` as it is written once more, because the log is to be trimmed past it: the same,
/// but the first one has taken the run off the count.
fn anew(deleted: &Frame) -> Frame {
    let mut record = Record::read(deleted).unwrap();
    let Record::Deleted { ran, .. } = &mut record else {
        panic!("it is a deletion");
    };
    *ran = None;
    record.frame().unwrap()
}

#[test]
fn a_run_can_begin_again_after_its_deletion() {
    // Callback deliveries of which one still waits, and a workflow, which has ended by then.
    for is_workflow in [false, true] {
        let mut world = World::default();
        let (run, create) = world.create("a", SMALL, None);
        let mut now = world.after([create.clone()]).remove(&run).unwrap();
        let mut life = vec![create];
        if is_workflow {
            life.push(world.change(run, &now, LAST));
            now = world.after(life.clone()).remove(&run).unwrap();
        }
        let deleted = world.deleted(run, Some(&now));
        let mut log = [&life[..], slice::from_ref(&deleted), &life[..]].concat();
        let mut table = table(1, &log);
        let again = life.len() as u64 + 2;
        assert_eq!(table.get(run).unwrap().needed_from(), Some(again));
        assert_eq!(table.oldest_needed(), Some((again, run)));
        // The last one belongs to a run that the tail doesn't have any more.
        let anew = anew(&deleted);
        for deletion in [deleted, anew] {
            log.push(deletion.clone());
            table.apply(log.len() as u64, &deletion).unwrap();
            assert_eq!(table, Table::default());
        }
        assert_eq!(counted(log.clone()), (0, 0));
        // Whoever removes the visibility record finds it by the last one, too.
        let last = Record::Deleted {
            run,
            ran: None,
            visibility_in: is_workflow.then(testing::namespace),
        };
        assert_eq!(Record::read(log.last().unwrap()), Ok(last));
    }
}

#[test]
fn a_chain_counts_each_byte_of_its_frame_once() {
    let mut world = World::default();
    let (first, create) = world.create("a", SMALL, None);
    let now = world.after([create.clone()]).remove(&first).unwrap();
    let (second, chain) = world.close_and_start(first, &now, None);
    let states = world.after([create.clone(), chain.clone()]);
    let table = table(1, &[create.clone(), chain.clone()]);
    let (closed, started) = (table.get(first).unwrap(), table.get(second).unwrap());
    assert_eq!(closed.stage(), &Stage::Owing);
    assert_eq!(started.stage(), &Stage::Running);
    assert_eq!(closed.nodes(), &states[&first].nodes);
    assert_eq!(started.nodes(), &states[&second].nodes);
    assert_eq!(started.needed_from(), Some(2));
    let uncovered = closed.uncovered_bytes() + started.uncovered_bytes();
    assert_eq!(uncovered, create.len() + chain.len());
    assert_eq!(table.last_run(id("a")).unwrap().run, second);
}

#[test]
fn the_last_run_of_an_id_is_the_one_that_was_started_last() {
    let mut world = World::default();
    let (first, create) = world.create("a", LAST, None);
    let (second, again) = world.create("a", LAST, Some(first));
    let (third, once_more) = world.create("a", SMALL, Some(first));
    let third_now = world.after([once_more.clone()]).remove(&third);
    let mut table = table(1, &[create]);
    let last = |table: &Table| table.last_run(id("a")).map(|last| (last.run, last.row));
    assert_eq!(last(&table), Some((first, None)));
    assert_eq!(table.last_run(id("b")), None);
    let mut takes = |from, record: Frame| {
        table.apply(from, &record).unwrap();
        last(&table)
    };
    let row_of = |run| stored(run, copy(1), true, false);
    assert_eq!(takes(2, row_of(first)), Some((first, Some(first))));
    assert_eq!(takes(3, again), Some((second, Some(first))));
    assert_eq!(takes(4, once_more), Some((third, Some(first))));
    // The end of a run that isn't the last takes the row with it only if the row names it.
    let end_of_second = world.deleted(second, None);
    assert_eq!(takes(5, end_of_second), Some((third, Some(first))));
    let end_of_first = world.deleted(first, None);
    assert_eq!(takes(6, end_of_first), Some((third, None)));
    assert_eq!(takes(7, row_of(third)), Some((third, Some(third))));
    let end_of_third = world.deleted(third, third_now.as_ref());
    assert_eq!(takes(8, end_of_third), None);
    assert_eq!(table, Table::default());
}

/// A run that runs is the last one of its ID. Nobody else has to look that up.
#[test]
fn a_run_that_ran_when_it_was_copied_is_known_as_the_last_one() {
    let mut world = World::default();
    let (run, frames, states) = story(&mut world);
    let (next, begins) = world.create("order", SMALL, Some(run));
    let key = world.key(run).clone();
    let loaded = |tail: &[Frame], version: u64| {
        let mut table = table(6, tail);
        let nodes = states[usize::try_from(version).unwrap() - 1].nodes.clone();
        table.load(run, key.clone(), copy(version), nodes).unwrap();
        table.last_run(id("order")).map(|last| (last.run, last.row))
    };
    let its_row = Some((run, Some(run)));
    assert_eq!(loaded(&[], 3), its_row);
    // It closes in the tail.
    assert_eq!(loaded(&frames[5..], 5), its_row);
    // A later one can have come and gone.
    let next_now = world.after([begins.clone()]).remove(&next);
    let gone = world.deleted(next, next_now.as_ref());
    let with_next = [frames[5].clone(), begins, gone];
    assert_eq!(loaded(&with_next[..2], 5), Some((next, Some(run))));
    assert_eq!(loaded(&with_next, 5), None);
    // Of one that had finished only the store knows.
    assert_eq!(loaded(&[], 6), None);
    assert_eq!(loaded(&frames[5..], 6), None);
}

/// The copy is of a time when the run still ran, and nothing says any more which run came next.
/// That there was one is in the end of a chain, or in the record of a copy that came late.
#[test]
fn a_run_that_was_followed_is_not_the_last_one_whatever_its_copy_says() {
    let mut world = World::default();
    let (first, create) = world.create("a", SMALL, None);
    let ran = world.after([create.clone()]).remove(&first).unwrap();
    let end = world.change(first, &ran, LAST);
    let (second, begins) = world.create("a", LAST, None);
    let (third, chain) = world.close_and_start(first, &ran, None);
    let late = stored(first, copy(1), false, false);
    let third_now = world.after([chain.clone()]).remove(&third);
    let tails = [
        vec![chain, world.deleted(third, third_now.as_ref())],
        vec![end, begins, late, world.deleted(second, None)],
    ];
    for tail in tails {
        let mut table = table(2, &tail);
        let key = world.key(first).clone();
        table.load(first, key, copy(1), ran.nodes.clone()).unwrap();
        assert_eq!(table.get(first).unwrap().stage(), &Stage::Owing);
        assert_eq!(table.last_run(id("a")), None);
    }
}

#[test]
fn a_run_that_was_written_again_as_a_whole_is_needed_from_there() {
    let mut world = World::default();
    let (run, mut frames, states) = story(&mut world);
    let again = world.whole(run, &states[5], None, Some(copy(3)), &[(5, 1)]);
    frames.push(again.clone());
    let residents = Arc::new(Residents::default());
    *residents.table(2) = table(1, &frames[..6]);
    let _pinned = residents.pin(2, run).unwrap();
    residents.table(2).apply(7, &again).unwrap();
    let table = residents.table(2);
    let resident = table.get(run).unwrap();
    assert_eq!(resident.needed_from(), Some(7));
    // The bound of the log grows by the record, so a copy that covers it makes no room for others.
    assert_eq!(resident.uncovered_bytes(), 0);
    assert_eq!(resident.nodes(), &states[5].nodes);
    assert_eq!(resident.copy(), Some(&copy(3)));
    assert_eq!(Arc::strong_count(&resident.pins), 2, "it is still pinned");
    // It names no last run, because a later one has the ID.
    let alone = self::table(7, &[again]);
    assert_eq!(alone.last_run(id("order")), None);
    let rebuilt = alone.get(run).unwrap();
    assert_eq!(rebuilt.nodes(), resident.nodes());
    // The record that said so before can be trimmed.
    assert_eq!(rebuilt.loose_parts(), [(5, 1)]);
}

/// What goes with a run, and what only the caller can know of it.
#[test]
fn a_deletion_takes_what_the_store_has_of_a_run() {
    let mut world = World::default();
    let (run, mut frames, states) = story(&mut world);
    let id = id("order");
    let key = |part, version| PartKey { part, version };
    let read = DeleteRun {
        run,
        copy: Some(RunTable::Active),
        parts: vec![key(0, 1), key(1, 1)],
        last_run: Some((id, run)),
    };
    // Memory has nothing of it, or not its copy.
    assert_eq!(Table::default().rows_of(&read), read);
    assert_eq!(table(6, &frames[5..]).rows_of(&read), read);
    let mut tail = vec![frames[5].clone(), parts(run, 6, vec![1])];
    let with_loose = |parts: &[PartKey]| [parts, &[key(1, 6)]].concat();
    let mut expected = DeleteRun {
        parts: with_loose(&read.parts),
        ..read.clone()
    };
    assert_eq!(table(6, &tail).rows_of(&read), expected);
    // It is there as a whole. What the caller has read is of no interest any more.
    let copied = StoredCopy {
        parts: vec![1, 5],
        ..copy(5)
    };
    frames.push(stored(run, copied.clone(), true, false));
    frames.push(parts(run, 6, vec![1]));
    expected.parts = with_loose(&[key(0, 1), key(1, 5)]);
    let nothing = testing::only(run);
    assert_eq!(table(1, &frames).rows_of(&nothing), expected);
    // The tail says which copy it is, although it has no more of the run.
    tail.insert(1, stored(run, copied.clone(), true, false));
    assert_eq!(table(6, &tail).rows_of(&read), expected);
    let mut loaded = table(6, &tail);
    let nodes = states[4].nodes.clone();
    loaded
        .load(run, world.key(run).clone(), copied, nodes)
        .unwrap();
    assert_eq!(loaded.rows_of(&nothing), expected);
    // Nothing was stored.
    assert_eq!(table(1, &frames[..6]).rows_of(&read), nothing);
}

/// The row of a workflow ID goes with the last run, whichever it names, and with an earlier run
/// only if it names that.
#[test]
fn a_deletion_takes_the_row_of_an_id_that_would_have_no_run() {
    let mut world = World::default();
    let (first, create) = world.create("a", LAST, None);
    let (second, again) = world.create("a", LAST, Some(first));
    let named = |table: &Table, run| {
        let rows = table.rows_of(&testing::only(run));
        rows.last_run.map(|(row, run)| {
            assert_eq!(row, id("a"));
            run
        })
    };
    let row_of = |run| stored(run, copy(1), true, false);
    let mut table = table(1, &[create, row_of(first), again]);
    assert_eq!(named(&table, first), Some(first));
    assert_eq!(named(&table, second), Some(first), "the ID is free then");
    table.apply(4, &row_of(second)).unwrap();
    assert_eq!(named(&table, first), None);
    assert_eq!(named(&table, second), Some(second));
    // Once the last one is gone, nobody knows what a deletion of the other finds.
    table.apply(5, &world.deleted(second, None)).unwrap();
    assert_eq!(named(&table, first), Some(first));
}

#[test]
fn a_record_that_does_not_fit_is_refused() {
    let mut world = World::default();
    let (run, frames, states) = story(&mut world);
    let refused = |frames: &[Frame], next: &Frame| table(1, frames).apply(9, next).unwrap_err();
    let other = |version, found| Mismatch::Version {
        run,
        version,
        found,
    };
    // A change that is missing, the same one twice, and a second beginning.
    assert_eq!(refused(&frames[..2], &frames[3]), other(4, 2));
    assert_eq!(refused(&frames[..2], &frames[1]), other(2, 2));
    assert_eq!(refused(&frames[..2], &frames[0]), other(1, 2));
    // The same for a run that is cut.
    assert_eq!(refused(&frames[2..4], &frames[2]), other(3, 4));
    assert_eq!(refused(&frames[2..3], &frames[4]), other(5, 3));
    // Copies of what never was.
    let early = stored(run, copy(4), false, false);
    assert_eq!(refused(&frames[..2], &early), other(4, 2));
    let whole = world.whole(run, &states[3], None, None, &[]);
    assert_eq!(refused(&frames[..2], &whole), other(4, 2));
    assert_eq!(refused(&frames[..5], &whole), other(4, 5));
    assert_eq!(
        other(4, 5).to_string(),
        format!(
            "a record is about version 4 of run {}, which has 5 here",
            run.0
        )
    );
}

#[test]
fn a_run_without_a_root_is_refused() {
    let run = RunKey(Uuid::from_u128(1));
    let key = ExecutionKey::new(NAMESPACE, "a", "r");
    let child: Nodes = BTreeMap::<Vec<u8>, ChasmNode>::new();
    let loaded = Table::default().load(run, key, copy(1), child);
    assert_eq!(loaded, Err(Mismatch::NoRoot(run)));
}

#[test]
fn a_finished_run_may_leave_once_nobody_needs_it() {
    let mut world = World::default();
    let (run, frames, _) = story(&mut world);
    let residents = Arc::new(Residents::default());
    *residents.table(1) = table(1, &frames);
    let may_leave = || residents.table(1).get(run).unwrap().may_leave();
    let finished = StoredCopy {
        finished: true,
        ..copy(6)
    };
    residents
        .table(1)
        .apply(7, &stored(run, copy(6), false, false))
        .unwrap();
    assert!(!may_leave(), "something may still be owed");
    residents.table(1).settle(run);
    assert!(!may_leave(), "its copy is still among the active runs");
    residents
        .table(1)
        .apply(8, &stored(run, finished, false, false))
        .unwrap();
    assert!(may_leave());
    let pinned = residents.pin(1, run).unwrap();
    assert!(!may_leave(), "somebody uses it");
    drop(pinned);
    assert!(may_leave());
}

#[test]
fn a_pin_outlives_its_run() {
    let mut world = World::default();
    let (run, frames, _) = story(&mut world);
    let residents = Arc::new(Residents::default());
    *residents.table(0) = table(1, &frames);
    let pinned = residents.pin(0, run).unwrap();
    residents
        .table(0)
        .apply(7, &world.deleted(run, None))
        .unwrap();
    assert!(residents.pin(0, run).is_none());
    // The same key again. What was pinned before isn't this run.
    *residents.table(0) = table(8, &frames);
    let shares = || Arc::strong_count(&residents.table(0).get(run).unwrap().pins) - 1;
    assert_eq!(shares(), 0);
    let again = residents.pin(0, run).unwrap();
    drop(pinned);
    assert_eq!(shares(), 1);
    drop(again);
    assert_eq!(shares(), 0);
}

/// Memory lets no run go that somebody uses, and somebody can let go while memory is looked
/// at.
#[test]
fn a_pin_needs_no_lock_to_be_dropped() {
    let mut world = World::default();
    let (run, frames, _) = story(&mut world);
    let residents = Residents::default();
    *residents.table(0) = table(1, &frames);
    let pinned = residents.pin(0, run).unwrap();
    let table = residents.table(0);
    drop(pinned);
    assert_eq!(Arc::strong_count(&table.get(run).unwrap().pins), 1);
}

#[test]
fn a_run_with_an_unreadable_copy_is_set_aside() {
    let mut world = World::default();
    let (run, frames, _) = story(&mut world);
    let mut table = table(4, &frames[3..]);
    table.set_aside(run, "unknown form");
    let resident = table.get(run).unwrap();
    assert_eq!(resident.stage(), &Stage::Aside("unknown form".into()));
    // The log still has what may help to repair it.
    assert_eq!(resident.needed_from(), Some(4));
}

/// Rows in the store have this key, so it can never change.
#[test]
fn the_key_of_a_workflow_id_stays_the_same() {
    let expected = "2436a0c4-7061-8cc9-996c-6e32226fc4d4";
    assert_eq!(id("order").0.to_string(), expected);
    assert_ne!(id("order"), id_hash(NAMESPACE, ARCHETYPE + 1, "order"));
    assert_ne!(id("order"), id_hash("other", ARCHETYPE, "order"));
}

/// Two workflow IDs that have different locks, and one that shares the first one's.
fn places() -> [IdHash; 3] {
    let low = |low| IdHash(Uuid::from_u64_pair(low, low));
    [low(5), low(9), low(5 + LOCKS as u64)]
}

#[tokio::test(start_paused = true)]
async fn only_one_has_a_workflow_id() {
    let residents = Arc::new(Residents::default());
    let [one, other, shares] = places();
    let guard = residents.lock(1, &[one]).await;
    // Nobody waits for another one.
    let patience = Duration::from_secs(60);
    let waits = async |log, ids: &[IdHash]| timeout(patience, residents.lock(log, ids)).await;
    assert!(waits(1, &[other]).await.is_ok());
    assert!(waits(1, &[other, one]).await.is_err());
    assert!(waits(1, &[shares]).await.is_err());
    // An append of one log that is in doubt holds up nobody in another one.
    assert!(waits(0, &[one, shares]).await.is_ok());
    drop(guard);
    // One caller that needs two IDs with one lock doesn't wait for itself.
    assert!(waits(1, &[one, shares]).await.is_ok());
}

#[tokio::test(start_paused = true)]
async fn two_that_want_the_same_ids_in_another_order_both_get_them() {
    let residents = Arc::new(Residents::default());
    let [one, other, _] = places();
    for (first, second) in [([one, other], [other, one]), ([other, one], [one, other])] {
        let held = residents.lock(1, &[one]).await;
        let (tell, told) = oneshot::channel();
        let theirs = residents.clone();
        let task = tokio::spawn(async move {
            tell.send(()).unwrap();
            drop(theirs.lock(1, &first).await);
        });
        told.await.unwrap();
        drop(held);
        let both = timeout(Duration::from_secs(60), residents.lock(1, &second)).await;
        drop(both.unwrap());
        task.await.unwrap();
    }
}
