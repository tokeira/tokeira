//! What an append takes away from the beginning of the log. It counts on the copies that it has
//! itself, and only on those, and all of it happens or nothing.

use tokeira_storage::fast_path::VALUE_BYTES;

use super::*;

impl Copying {
    /// Where the log begins, in memory and in the store.
    async fn begins_at(&self) -> u64 {
        let known = self.table().tail.first();
        assert_eq!(segments_of(&self.bench.store, LOG).await[0].number, known);
        known
    }

    /// From where on the log is needed for a run.
    fn needed(&self, run: RunKey) -> u64 {
        self.table().get(run).unwrap().needed_from().unwrap()
    }

    /// Three runs, one after the other in the log.
    async fn three(&mut self) -> [RunKey; 3] {
        let mut runs = [RunKey(Uuid::nil()); 3];
        for (run, workflow_id) in runs.iter_mut().zip(["a", "b", "c"]) {
            *run = self.started(workflow_id, SMALL).await;
        }
        runs
    }

    /// One append with a change of the third run, for which the source gives `copies`.
    async fn change_with(&mut self, run: RunKey, copies: Vec<RunCopy>) {
        *self.wants.given.lock().unwrap() = copies;
        let change = self.change(run, SMALL).await;
        self.finish([change]).await;
    }
}

/// A row with so many parts, each as large as one can be.
fn large(table: &Table, run: RunKey, parts: u16) -> RunCopy {
    let what = What::Row {
        parts,
        finished: true,
        visibility_owed: false,
    };
    let mut copy = copy_of(table, run, what);
    if let RunCopy::Row { parts, .. } = &mut copy {
        for (_, body) in parts {
            *body = vec![7; VALUE_BYTES];
        }
    }
    copy
}

#[tokio::test(start_paused = true)]
async fn an_append_takes_away_what_its_own_copies_cover() {
    let mut it = Copying::new().await;
    let [first, second, third] = it.three().await;
    assert_eq!(it.begins_at().await, it.needed(first));
    let (after_first, after_second) = (it.needed(second), it.needed(third));
    let appends = it.appends.count();
    it.copied(first, ROW).await;
    assert_eq!(it.appends.count(), appends + 1);
    assert_eq!(it.begins_at().await, after_first);

    let copy = copy_of(&it.table(), second, ROW);
    it.change_with(third, vec![copy]).await;
    assert_eq!(it.begins_at().await, after_second);
    it.agrees().await;
    it.restart().await;
}

/// The source has given two copies, and the writer has room for one. The log keeps what the other
/// one would have covered.
#[tokio::test(start_paused = true)]
async fn a_copy_that_does_not_fit_frees_nothing() {
    let mut it = Copying::new().await;
    let [first, second, third] = it.three().await;
    let after_first = it.needed(second);
    let copies = [first, second].map(|run| large(&it.table(), run, 5));
    it.change_with(third, copies.to_vec()).await;
    assert_eq!(it.begins_at().await, after_first);
    assert_eq!(it.needed(second), after_first);
    assert!(it.bench.store.run(first).await.unwrap().is_some());
    assert!(it.bench.store.run(second).await.unwrap().is_none());
    it.agrees().await;
    it.restart().await;
}

/// It names a part that the store doesn't have, so the writer doesn't send it.
#[tokio::test(start_paused = true)]
async fn a_copy_that_is_not_sent_frees_nothing() {
    let mut it = Copying::new().await;
    let [first, _, third] = it.three().await;
    let begins = it.begins_at().await;
    let row = with_parts(&copy_of(&it.table(), first, ROW), &[1], &[]);
    it.change_with(third, vec![row]).await;
    assert_eq!(it.refused().len(), 1);
    assert_eq!(it.begins_at().await, begins);
    it.agrees().await;
    it.restart().await;
}

/// If the store doesn't take one of the copies, nothing of that append happens. The changes go
/// without the copies, and then the log keeps everything that these would have covered.
#[tokio::test(start_paused = true)]
async fn an_append_that_is_refused_trims_nothing() {
    let mut it = Copying::new().await;
    let [first, second, third] = it.three().await;
    let (begins, after_first) = (it.begins_at().await, it.needed(second));
    let copy = copy_of(&it.table(), first, ROW);
    it.refuses.store(true, Ordering::Relaxed);
    let before = it.appends.count();
    it.change_with(third, vec![copy.clone()]).await;
    assert_eq!(it.appends.count(), before + 2, "with the copy and without");
    assert_eq!(it.refused().len(), 1);
    assert_eq!(it.begins_at().await, begins);
    it.agrees().await;

    it.refuses.store(false, Ordering::Relaxed);
    it.change_with(third, vec![copy]).await;
    assert_eq!(it.begins_at().await, after_first);
    it.agrees().await;
    it.restart().await;
}

/// The writer hears nothing of an append that trims. Whether the store has it or not, the log and
/// memory say the same in the end, and nothing is taken away twice.
#[tokio::test(start_paused = true)]
async fn an_append_whose_answer_is_lost_trims_once() {
    for is_there in [true, false] {
        let mut it = Copying::new().await;
        let [first, second, third] = it.three().await;
        let after_first = it.needed(second);
        let copy = copy_of(&it.table(), first, ROW);
        let before = it.appends.count();
        let lost = if is_there { &it.loses } else { &it.misses };
        lost.store(true, Ordering::Relaxed);
        it.change_with(third, vec![copy]).await;
        assert!(!it.loses.load(Ordering::Relaxed) && !it.misses.load(Ordering::Relaxed));
        // The writer finds it in the log, or sends it once more.
        let sent = if is_there { 1 } else { 2 };
        assert_eq!(it.appends.count(), before + sent, "is there: {is_there}");
        assert_eq!(it.begins_at().await, after_first);
        assert_eq!(it.refused(), []);
        it.agrees().await;
        it.restart().await;
    }
}

/// The record that says that a visibility record is owed can go to the end of the log, without
/// anything for the store. Then the log is free of it where it was, and a restart still knows it.
#[tokio::test(start_paused = true)]
async fn a_record_of_a_copy_can_move_to_the_end_of_the_log() {
    let mut it = Copying::new().await;
    let first = it.started("a", LAST).await;
    let owed = What::Row {
        parts: 1,
        finished: true,
        visibility_owed: true,
    };
    it.copied(first, owed).await;
    let second = it.started("b", SMALL).await;
    let (owed_at, after) = (it.needed(first), it.needed(second));
    assert_eq!(it.begins_at().await, owed_at);
    let copy = it.table().get(first).unwrap().copy().cloned();

    it.change_with(second, vec![RunCopy::Owed { run: first }])
        .await;
    assert_eq!(it.begins_at().await, after);
    assert!(it.needed(first) > after);
    assert_eq!(it.table().get(first).unwrap().copy(), copy.as_ref());
    it.agrees().await;
    let mut it = it.restart().await;
    assert!(it.needed(first) > after);

    // Once it is written, the source can still ask for the record, and gets none.
    it.table().visibility_written(first);
    let appends = it.appends.count();
    it.change_with(second, vec![RunCopy::Owed { run: first }])
        .await;
    assert_eq!(it.appends.count(), appends + 1);
    let resident = it.table().get(first).cloned();
    assert_eq!(resident.unwrap().needed_from(), None);
}
