use std::{collections::BTreeMap, time::Duration};

use tokeira_chasm::ChasmNode;
use tokio::{sync::oneshot, time::timeout};
use uuid::Uuid;

use super::*;
use crate::testing::{ARCHETYPE, NAMESPACE, State, Step, World};

const SMALL: Step = Step {
    bytes: 40,
    closes: false,
};
const LAST: Step = Step {
    bytes: 40,
    closes: true,
};

fn copy(version: u64) -> StoredCopy {
    StoredCopy {
        version,
        finished: false,
        parts: 0,
    }
}

fn stored(run: RunKey, copy: StoredCopy, last_run: bool, visibility_owed: bool) -> Bytes {
    let record = Record::Stored {
        run,
        copy,
        last_run,
        visibility_owed,
    };
    record.frame().unwrap()
}

fn parts(run: RunKey, version: u64, parts: Vec<u16>) -> Bytes {
    let record = Record::StoredPart {
        run,
        version,
        parts,
    };
    record.frame().unwrap()
}

/// A table that has taken in `frames`, each in a segment of its own, from `first` on.
fn table(first: u64, frames: &[Bytes]) -> Table {
    let mut table = Table::default();
    for (number, frame) in (first..).zip(frames) {
        table.apply(number, frame).unwrap();
    }
    table
}

fn id(workflow_id: &str) -> IdHash {
    id_hash(NAMESPACE, ARCHETYPE, workflow_id)
}

fn data_of(nodes: &Nodes) -> usize {
    let data = nodes.values().filter_map(|node| node.data.as_ref());
    data.map(Vec::len).sum()
}

/// A run of six versions, the last one closed, with its frames and its states.
fn story(world: &mut World) -> (RunKey, Vec<Bytes>, Vec<State>) {
    let (run, frame) = world.create("order", SMALL, false);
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
        assert_eq!(resident.bytes(), data_of(resident.nodes()));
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
    let bytes: usize = frames.iter().map(Bytes::len).sum();
    assert_eq!(resident.uncovered_bytes(), bytes);
    assert_eq!(table.oldest_needed(), Some((10, run)));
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
        let bytes: usize = left.iter().map(Bytes::len).sum();
        assert_eq!(resident.uncovered_bytes(), bytes);
        assert_eq!(resident.copy(), Some(copy(version)));
        assert_eq!(resident.version(), 6);
    }
}

#[test]
fn the_run_whose_change_is_oldest_holds_the_log() {
    let mut world = World::default();
    let (first, create) = world.create("a", SMALL, false);
    let (second, other) = world.create("b", SMALL, false);
    let now = world.after([create.clone()]).remove(&first).unwrap();
    let change = world.change(first, &now, SMALL);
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
    table.apply(6, &world.deleted(first)).unwrap();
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
            assert!(matches!(resident.stage(), Stage::Cut { changes } if changes == tail));
            assert_eq!(resident.version(), 6);
            assert_eq!(resident.needed_from(), Some(begins));
            assert_eq!(resident.bytes(), tail.iter().map(Bytes::len).sum::<usize>());

            let copied = &states[usize::try_from(version).unwrap() - 1];
            let (key, nodes) = (world.key(run).clone(), copied.nodes.clone());
            cut.load(run, key, copy(version), nodes).unwrap();
            let mut whole = table(1, &frames);
            whole
                .apply(7, &stored(run, copy(version), false, false))
                .unwrap();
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
    assert_eq!(resident.loose_parts(), [(4, 0), (4, 1)]);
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
        assert_eq!(table(6, &tail), Table::default());
    }
}

#[test]
fn a_run_can_begin_again_after_its_deletion() {
    let mut world = World::default();
    let (run, create) = world.create("a", SMALL, false);
    let deleted = world.deleted(run);
    let mut table = table(1, &[create.clone(), deleted.clone(), create.clone()]);
    assert_eq!(table.get(run).unwrap().needed_from(), Some(3));
    assert_eq!(table.oldest_needed(), Some((3, run)));
    table.apply(4, &deleted).unwrap();
    // The second one belongs to a run that the tail doesn't have any more.
    table.apply(5, &deleted).unwrap();
    assert_eq!(table, Table::default());
}

#[test]
fn a_chain_counts_each_byte_of_its_frame_once() {
    let mut world = World::default();
    let (first, create) = world.create("a", SMALL, false);
    let now = world.after([create.clone()]).remove(&first).unwrap();
    let (second, chain) = world.close_and_start(first, &now, false);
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
    let (first, create) = world.create("a", LAST, false);
    let (second, again) = world.create("a", SMALL, false);
    let mut table = table(1, &[create]);
    let last = |table: &Table| table.last_run(id("a")).map(|last| (last.run, last.has_row));
    assert_eq!(last(&table), Some((first, false)));
    assert_eq!(table.last_run(id("b")), None);
    // Its row is written while the start of the next run is on its way.
    table
        .apply(2, &stored(first, copy(1), true, false))
        .unwrap();
    assert_eq!(last(&table), Some((first, true)));
    table.apply(3, &again).unwrap();
    assert_eq!(last(&table), Some((second, true)));
    // The one before isn't the last any more, so its end changes nothing.
    table.apply(4, &world.deleted(first)).unwrap();
    assert_eq!(last(&table), Some((second, true)));
    table.apply(5, &world.deleted(second)).unwrap();
    assert_eq!(last(&table), None);
}

#[test]
fn a_run_that_was_written_again_as_a_whole_is_needed_from_there() {
    let mut world = World::default();
    let (run, mut frames, states) = story(&mut world);
    let again = world.whole(run, &states[5], None, Some(copy(3)));
    frames.push(again.clone());
    let residents = Arc::new(Residents::default());
    *residents.table(2) = table(1, &frames[..6]);
    let _pinned = residents.pin(2, run).unwrap();
    residents.table(2).apply(7, &again).unwrap();
    let table = residents.table(2);
    let resident = table.get(run).unwrap();
    assert_eq!(resident.needed_from(), Some(7));
    assert_eq!(resident.uncovered_bytes(), again.len());
    assert_eq!(resident.nodes(), &states[5].nodes);
    assert_eq!(resident.copy(), Some(copy(3)));
    assert_eq!(resident.pins, 1);
    // It names no last run, because a later one has the ID.
    let alone = self::table(7, &[again]);
    assert_eq!(alone.last_run(id("order")), None);
    assert_eq!(alone.get(run).unwrap().nodes(), resident.nodes());
}

#[test]
fn a_record_that_does_not_fit_is_refused() {
    let mut world = World::default();
    let (run, frames, states) = story(&mut world);
    let refused = |frames: &[Bytes], next: &Bytes| table(1, frames).apply(9, next).unwrap_err();
    let other = |version, found| Mismatch::Version {
        run,
        version,
        found,
    };
    // A change that is missing, the same one twice, and a second beginning.
    assert_eq!(refused(&frames[..2], &frames[3]), other(3, 2));
    assert_eq!(refused(&frames[..2], &frames[1]), other(2, 2));
    assert_eq!(refused(&frames[..2], &frames[0]), other(1, 2));
    // The same for a run that is cut.
    assert_eq!(refused(&frames[2..4], &frames[2]), other(3, 4));
    assert_eq!(refused(&frames[2..3], &frames[4]), other(4, 3));
    // Copies of what never was.
    let early = stored(run, copy(4), false, false);
    assert_eq!(refused(&frames[..2], &early), other(4, 2));
    let whole = world.whole(run, &states[3], None, None);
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
    let settled = |version| {
        let at = OffsetDateTime::UNIX_EPOCH;
        residents.table(1).settle(run, version, at);
    };
    let finished = StoredCopy {
        finished: true,
        ..copy(6)
    };
    residents
        .table(1)
        .apply(7, &stored(run, copy(6), false, false))
        .unwrap();
    assert!(!may_leave(), "something may still be owed");
    settled(5);
    assert!(!may_leave(), "what the caller knows is older than the run");
    settled(6);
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
    residents.table(0).apply(7, &world.deleted(run)).unwrap();
    assert!(residents.pin(0, run).is_none());
    drop(pinned);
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
    let guard = residents.lock(&[one]).await;
    // Nobody waits for another one.
    drop(residents.lock(&[other]).await);
    let patience = Duration::from_secs(60);
    assert!(
        timeout(patience, residents.lock(&[other, one]))
            .await
            .is_err()
    );
    assert!(timeout(patience, residents.lock(&[shares])).await.is_err());
    drop(guard);
    // One caller that needs two IDs with one lock doesn't wait for itself.
    let both = timeout(patience, residents.lock(&[one, shares])).await;
    assert!(both.is_ok());
}

#[tokio::test(start_paused = true)]
async fn two_that_want_the_same_ids_in_another_order_both_get_them() {
    let residents = Arc::new(Residents::default());
    let [one, other, _] = places();
    for (first, second) in [([one, other], [other, one]), ([other, one], [one, other])] {
        let held = residents.lock(&[one]).await;
        let (tell, told) = oneshot::channel();
        let theirs = residents.clone();
        let task = tokio::spawn(async move {
            tell.send(()).unwrap();
            drop(theirs.lock(&first).await);
        });
        told.await.unwrap();
        drop(held);
        let both = timeout(Duration::from_secs(60), residents.lock(&second)).await;
        drop(both.unwrap());
        task.await.unwrap();
    }
}
