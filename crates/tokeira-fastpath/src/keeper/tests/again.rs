//! What is done once more, and when: a record that goes to the end of the log, a copy that the store
//! has refused, and a question that it hasn't answered. None of that goes on for ever, and no
//! change waits for it.

use tokio::time::Instant;

use super::*;

/// A server that can't read the copy of a run which goes on, and what else it has. The log has a
/// change of that run and then sixty workflows. Each of these owes its visibility record.
async fn after_a_damaged_run(
    bound: (u64, u64),
) -> (Bench, Vec<RunKey>, impl Iterator<Item = String>) {
    let mut bench = Bench::new((8 * KIB, 1_000)).await;
    let mut ids = ids();
    let damaged = bench.start(&ids.next().unwrap()).await;
    for workflow_id in ids.by_ref().take(40) {
        bench.short(&workflow_id).await;
    }
    let place = bench.place(damaged).await;
    assert!(matches!(place, Some(Place::Active { .. })), "{place:?}");
    let mut bench = bench.next(NONE).await;
    bench.change(damaged, SMALL).await;
    let mut others = Vec::new();
    for workflow_id in ids.by_ref().take(60) {
        others.push(bench.workflow(&workflow_id).await);
    }
    let bench = bench.next_without(damaged, bound).await;
    assert_eq!(bench.table().get(damaged).unwrap().key(), None);
    (bench, others, ids)
}

/// The log can't lose what lies behind the change of a run that memory can't copy. Others are
/// stored nevertheless, as if it began with the first of them, and then the writer has nothing to
/// do. To write once more what they owe would shorten nothing.
#[tokio::test(start_paused = true)]
async fn a_log_that_can_not_get_shorter_is_left_alone() {
    for bound in [(8 * KIB, 1_000), (1_000 * KIB, 20)] {
        let (bench, others, _) = after_a_damaged_run(bound).await;
        bench.rests().await;
        assert!(bench.place(others[0]).await.is_some());
        {
            let table = bench.table();
            let (from, ..) = table.next_needed(None).unwrap();
            assert!(table.tail.bytes() > bound.0 || table.tail.segments() > bound.1);
            assert!(table.tail.since(from).0 <= bound.0);
            assert!(table.tail.segments_since(from) <= bound.1);
        }
        let appends = bench.appends();
        assert!(appends < 20, "{appends} appends");
        for _ in 0..3 {
            bench.logs.wake(LOG);
            bench.rests().await;
        }
        assert_eq!(bench.appends(), appends);
        assert!(bench.table().visibility_owed() > 0);
    }
}

/// Changes wait for copies only as long as there are changes that a copy can cover.
#[tokio::test(start_paused = true)]
async fn a_change_does_not_wait_for_a_log_that_can_not_get_shorter() {
    let bound = (8 * KIB, 1_000);
    let (mut bench, _, mut ids) = after_a_damaged_run(bound).await;
    bench.rests().await;
    let (from, _) = bench.table().oldest_needed().unwrap();
    let (needed, _) = bench.table().tail.since(from);
    assert!(needed > 2 * bound.0, "{needed} bytes");
    for workflow_id in ids.by_ref().take(100) {
        bench.short(&workflow_id).await;
    }
    // And the others go on as if the log began behind that run.
    let (all, stored) = (bench.appends(), bench.stored().len());
    assert!(all < 340, "{all} appends");
    assert!(stored < 180, "{stored} copies");
}

/// What is owed for visibility records can be more than the log should have, if the next server has
/// less memory. To write that once more makes no room, so no change waits for it, and none is held
/// up by it that needs appends of its own.
#[tokio::test(start_paused = true)]
async fn a_change_does_not_wait_for_what_is_only_written_once_more() {
    let mut bench = Bench::new((8 * KIB, 1_000)).await;
    let mut ids = ids();
    let mut runs = Vec::new();
    for workflow_id in ids.by_ref().take(40) {
        runs.push(bench.workflow(&workflow_id).await);
    }
    while bench.place(runs[39]).await.is_none() {
        assert!(bench.appends() < 1_000);
        bench.short(&ids.next().unwrap()).await;
    }
    let mut bench = bench.next((100, 1_000)).await;
    bench.rests().await;
    let owed = bench.table().visibility_owed();
    assert!(owed > 1_000, "{owed} bytes");
    for bytes in [10, 9 * 1024 * 1024] {
        let run = bench.start(&ids.next().unwrap()).await;
        let step = Step {
            bytes,
            closes: false,
        };
        let appends = bench.appends();
        bench.change(run, step).await;
        assert!(bench.appends() < appends + 10);
    }
    bench.rests().await;
    for run in runs {
        let place = bench.place(run).await;
        assert!(matches!(place, Some(Place::Finished { .. })), "{place:?}");
    }
    bench.agrees().await;
}

/// What the store refuses may work later. Until then the refused ones cost next to nothing: nobody
/// looks through all of them, and a few are tried again each time the log has made a turn.
#[tokio::test(start_paused = true)]
async fn a_move_that_was_refused_is_tried_again_after_a_turn_of_the_log() {
    const RUNS: usize = 40;
    let mut bench = Bench::new((16 * KIB, 1_000)).await;
    let mut ids = ids();
    bench.world.owes = true;
    let mut runs = Vec::new();
    for workflow_id in ids.by_ref().take(RUNS) {
        runs.push(bench.workflow(&workflow_id).await);
    }
    bench.world.owes = false;
    for workflow_id in ids.by_ref().take(RUNS) {
        bench.short(&workflow_id).await;
    }
    let bad = bench.bad.clone();
    bad.lock().unwrap().extend(runs.iter().map(|run| (*run, 0)));
    for run in &runs {
        bench.table().settle(*run);
        bench.table().visibility_written(*run);
    }
    let tried = || bad.lock().unwrap().values().sum::<usize>();
    // Three changes take all of them along. Each is refused with others first and then alone.
    let (mut before, mut end) = (0, 0);
    for _ in 0..5 {
        bench.change_somewhere(&mut ids).await;
        bench.rests().await;
        if tried() > before {
            let tail = bench.table().tail.clone();
            (before, end) = (tried(), tail.first() + tail.segments());
        }
    }
    assert!(bad.lock().unwrap().values().all(|times| *times > 1));
    while bench.table().tail.first() < end {
        assert_eq!(tried(), before);
        bench.change_somewhere(&mut ids).await;
        bench.rests().await;
    }
    // Sixteen of them are, together and then by halves, and the others wait for these.
    let earlier = bad.lock().unwrap().clone();
    for _ in 0..2 {
        bench.change_somewhere(&mut ids).await;
        bench.rests().await;
        let now = bad.lock().unwrap().clone();
        let times = now.iter().map(|(run, times)| times - earlier[run]);
        let times: Vec<_> = times.filter(|times| *times > 0).collect();
        assert_eq!(times.len(), 16);
        assert!(times.iter().all(|times| *times <= 6), "{times:?}");
    }

    // Nothing is left of what goes.
    let gone = runs.pop().unwrap();
    bad.lock().unwrap().clear();
    bench.delete(gone).await;
    let appends = bench.appends();
    for run in &runs {
        while !matches!(bench.place(*run).await, Some(Place::Finished { .. })) {
            assert!(bench.appends() < appends + 500, "they never move");
            bench.change_somewhere(&mut ids).await;
        }
    }
    assert_eq!(bench.table().to_move().next(), None);
    bench.agrees().await;
}

/// The store doesn't say which run has the row of a workflow ID. The copy of the ID's next run waits
/// for that, and nothing else does.
#[tokio::test(start_paused = true)]
async fn a_question_without_an_answer_holds_up_no_change() {
    let bound = (8 * KIB, 1_000);
    let mut bench = Bench::new(bound).await;
    let mut ids = ids();
    let workflow_id = ids.next().unwrap();
    bench.short(&workflow_id).await;
    for workflow_id in ids.by_ref().take(40) {
        bench.short(&workflow_id).await;
    }
    let mut bench = bench.next(bound).await;
    bench.is_silent.store(true, Ordering::Relaxed);
    let second = bench.short(&workflow_id).await;
    let begun = Instant::now();
    let mut others = Vec::new();
    // Each of these changes is answered well.
    for workflow_id in ids.by_ref().take(40) {
        others.push(bench.short(&workflow_id).await);
    }
    assert!(
        begun.elapsed() < Duration::from_secs(60),
        "{:?}",
        begun.elapsed()
    );
    assert_eq!(bench.place(second).await, None);
    assert!(bench.place(others[0]).await.is_some());
    assert!(bench.table().tail.bytes() < 2 * bound.0);

    bench.is_silent.store(false, Ordering::Relaxed);
    for workflow_id in ids.by_ref().take(40) {
        bench.short(&workflow_id).await;
    }
    let place = bench.place(second).await;
    assert!(matches!(place, Some(Place::Finished { .. })), "{place:?}");
    let id = id_hash(NAMESPACE, workflow_archetype(), &workflow_id);
    let rows = bench.store.last_runs(&[id]).await.unwrap();
    assert_eq!(rows[0].as_ref().map(|row| row.run), Some(second));
    bench.agrees().await;
}

/// The log has a large run as a whole, and the store has a copy of it as it is. The next row uses the
/// parts of that one. If it brought them again, the store would refuse them each time.
#[tokio::test(start_paused = true)]
async fn a_large_run_in_the_log_needs_no_new_parts_for_the_copy_that_is_there() {
    let bound = (64 * KIB, 1_000);
    let mut bench = Bench::new(NONE).await;
    let mut ids = ids();
    let run = bench.start(&ids.next().unwrap()).await;
    let step = Step {
        bytes: 3 * 1024 * 1024,
        closes: true,
    };
    bench.change(run, step).await;
    let mut bench = bench.next(bound).await;
    bench.rests().await;
    let parts = bench.parts();
    assert!(parts > 3, "{parts} parts");
    let place = bench.place(run).await;
    assert!(matches!(place, Some(Place::Finished { .. })), "{place:?}");

    bench.bad.lock().unwrap().insert(run, 0);
    let whole = |bench: &Bench| bench.table().tail.since(0).1;
    while whole(&bench) == 0 {
        assert!(bench.appends() < 1_000);
        bench.short(&ids.next().unwrap()).await;
    }
    bench.bad.lock().unwrap().clear();
    let appends = bench.appends();
    while whole(&bench) > 0 {
        assert!(bench.appends() < appends + 1_000, "the log never loses it");
        bench.short(&ids.next().unwrap()).await;
    }
    assert_eq!(bench.parts(), parts);
    bench.agrees().await;
}
