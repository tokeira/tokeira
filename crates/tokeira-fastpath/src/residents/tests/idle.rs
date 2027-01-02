//! Which runs leave memory, and what a read of one that has left can count on.

use super::*;

/// The copy of a run that has finished, as the store has it.
fn finished(version: u64) -> StoredCopy {
    StoredCopy {
        finished: true,
        ..copy(version)
    }
}

/// Workflows that are done, one for each of these IDs, and a table that knows that the store has
/// them.
fn done<const N: usize>(world: &mut World, workflow_ids: [&str; N]) -> ([RunKey; N], Table) {
    let mut frames = Vec::new();
    let runs = workflow_ids.map(|workflow_id| {
        let (run, frame) = world.create(workflow_id, LAST, None);
        frames.extend([frame, stored(run, finished(1), true, false)]);
        run
    });
    (runs, table(1, &frames))
}

#[tokio::test]
async fn a_run_leaves_once_the_store_says_all_of_it_and_nobody_uses_it() {
    let mut world = World::default();
    let (run, mut frames, _) = story(&mut world);
    let (other, frame) = world.create("other", LAST, None);
    frames.push(frame);
    let residents = Arc::new(Residents::with_bound(0));
    *residents.table(1) = table(1, &frames);
    let is_there = async |run| {
        residents.let_go(1).await;
        let table = residents.table(1);
        assert!(table.has_idle());
        table.get(run).is_some()
    };
    let apply = |record: &Frame| residents.table(1).apply(8, record).unwrap();

    // Each time nothing else is missing.
    apply(&stored(run, copy(6), true, false));
    assert!(is_there(run).await, "something may still be owed");
    residents.table(1).settle(run);
    assert!(is_there(run).await, "its copy is among the active runs");
    apply(&stored(run, finished(6), true, true));
    assert!(is_there(run).await, "its visibility record is owed");
    residents.table(1).visibility_written(run);
    let pinned = residents.table(1).pin(run).unwrap();
    let share = pinned.clone();
    drop(pinned);
    assert!(is_there(run).await, "somebody uses it");
    drop(share);
    let guard = residents.lock(1, &[id("order")]).await;
    assert!(is_there(run).await, "somebody decides by it");
    drop(guard);
    assert!(!is_there(run).await);
    assert_eq!(residents.table(1).last_run(id("order")), None);

    residents.table(1).settle(other);
    assert!(is_there(other).await, "only the log has it");
    apply(&stored(other, finished(1), false, false));
    assert!(
        is_there(other).await,
        "its ID would look as if it were free"
    );
    apply(&stored(other, finished(1), true, false));
    assert!(!is_there(other).await);
    assert_eq!(residents.table(1).idle_bytes(), 0);
}

#[tokio::test]
async fn those_leave_first_that_nobody_has_used_for_the_longest_time() {
    let mut world = World::default();
    let (runs, table) = done(&mut world, ["a", "b", "c", "d"]);
    let each = table.idle_bytes() / 4;
    let residents = Residents::with_bound(2 * each + each / 2);
    *residents.table(0) = table;
    drop(residents.table(0).pin(runs[0]));
    let there = || runs.map(|run| residents.table(0).get(run).is_some());
    // The others are enough, so the last two stay however often somebody looks.
    for _ in 0..2 {
        residents.let_go(0).await;
        assert_eq!(there(), [true, false, false, true]);
    }
    // One that is in use is passed over, and the next one goes.
    let _pinned = residents.table(0).pin(runs[3]);
    drop(residents.table(0).pin(runs[0]));
    let (next, frame) = world.create("e", LAST, None);
    for record in [frame, stored(next, finished(1), true, false)] {
        residents.table(0).apply(20, &record).unwrap();
    }
    residents.let_go(0).await;
    assert_eq!(there(), [false, false, false, true]);
    assert!(residents.table(0).get(next).is_some());
}

#[tokio::test]
async fn a_run_in_use_holds_up_no_other() {
    let mut world = World::default();
    let (runs, table) = done(&mut world, ["a", "b", "c"]);
    let residents = Residents::with_bound(0);
    *residents.table(3) = table;
    let pinned = residents.table(3).pin(runs[0]);
    residents.let_go(3).await;
    let there = || runs.map(|run| residents.table(3).get(run).is_some());
    assert_eq!(there(), [true, false, false]);
    drop(pinned);
    assert_eq!(there(), [true, false, false], "to let it go takes no lock");
    residents.let_go(3).await;
    assert_eq!(there(), [false; 3]);
}

// While an ID is in use, its lock can go from one caller to the next without a pause.
#[tokio::test]
async fn earlier_runs_of_an_id_leave_while_somebody_has_its_lock() {
    let mut world = World::default();
    let (mut frames, mut row) = (Vec::new(), None);
    let runs = [(); 3].map(|()| {
        let (run, frame) = world.create("a", LAST, row);
        frames.extend([frame, stored(run, finished(1), true, false)]);
        row = Some(run);
        run
    });
    let residents = Residents::with_bound(0);
    *residents.table(2) = table(1, &frames);
    let there = || runs.map(|run| residents.table(2).get(run).is_some());
    let pinned = residents.table(2).pin(runs[0]);
    let guard = residents.lock(2, &[id("a")]).await;
    residents.let_go(2).await;
    assert_eq!(there(), [true, false, true]);
    drop(pinned);
    residents.let_go(2).await;
    assert_eq!(there(), [false, false, true], "the ID goes with the last");
    drop(guard);
    residents.let_go(2).await;
    assert_eq!(there(), [false; 3]);
}

/// What the store says can be of the time before the run has left.
#[test]
fn a_read_hears_that_its_run_has_left_meanwhile() {
    let mut world = World::default();
    let ([run, other], mut table) = done(&mut world, ["a", "b"]);
    table.read_begins(run);
    table.read_begins(other);
    assert!(!table.read_ends(run), "it was here all the time");
    table.read_begins(run);
    assert!(table.leave(run).is_some());
    assert!(!table.read_ends(other), "another one has left");
    assert!(table.read_ends(run));
    // The same if memory didn't have it when it was deleted.
    table.read_begins(run);
    table.apply(9, &world.deleted(run, None)).unwrap();
    assert!(table.read_ends(run));
    assert_eq!(table.reading(), 0);
}

#[test]
fn a_pin_outlives_its_run() {
    let mut world = World::default();
    let (run, frames, _) = story(&mut world);
    let mut table = table(1, &frames);
    let pinned = table.pin(run).unwrap();
    table.apply(7, &world.deleted(run, None)).unwrap();
    assert!(table.pin(run).is_none());
    // The same key again. What was pinned before isn't this run.
    let mut table = self::table(8, &frames);
    let shares = |table: &Table| Arc::strong_count(&table.get(run).unwrap().pins) - 1;
    assert_eq!(shares(&table), 0);
    let again = table.pin(run).unwrap();
    drop(pinned);
    assert_eq!(shares(&table), 1);
    drop(again);
    assert_eq!(shares(&table), 0);
}

/// Memory lets no run go that somebody uses, and somebody can let go while memory is looked
/// at.
#[test]
fn a_pin_needs_no_lock_to_be_dropped() {
    let mut world = World::default();
    let (run, frames, _) = story(&mut world);
    let residents = Residents::default();
    *residents.table(0) = table(1, &frames);
    let mut table = residents.table(0);
    let pinned = table.pin(run).unwrap();
    drop(pinned);
    assert_eq!(Arc::strong_count(&table.get(run).unwrap().pins), 1);
}
