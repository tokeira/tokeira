use std::sync::{
    Mutex,
    atomic::{AtomicU64, Ordering},
};

use metrics_util::debugging::{DebugValue, DebuggingRecorder};
use time::OffsetDateTime;
use tokeira_storage::fast_path::{
    Call, Fault, IdHash, InMemoryFastPathStore, Place, RunTable, Step as At,
};
use tokeira_types::NamespaceId;
use tokio::sync::Semaphore;

use super::*;
use crate::{
    record::{FrameReader, Record, StoredCopy},
    residents::Table,
    serving::Serving,
    testing::{Script, State as RunState, Step, Turn, World, frames_of, now},
};

const LOG: u8 = 2;
const OWNER: Uuid = Uuid::from_u128(0xA);
const OTHER: Uuid = Uuid::from_u128(0xB);
const SMALL: Step = Step {
    bytes: 40,
    closes: false,
};
const LARGE: Step = Step {
    bytes: 20 * 1024 * 1024,
    closes: false,
};

/// A writer over a store in memory, with a test's script between them.
struct Bench {
    world: World,
    /// The same store without the script.
    store: InMemoryFastPathStore,
    residents: Arc<Residents>,
    state: Arc<State>,
    queue: Queue,
    task: JoinHandle<()>,
}

impl Bench {
    async fn new<F>(script: F) -> Self
    where
        F: Fn(Call<'_>, At) -> Turn + Send + Sync + 'static,
    {
        let store = InMemoryFastPathStore::default();
        Self::with(store.clone(), store.with_faults(Arc::new(Script(script)))).await
    }

    async fn with(store: InMemoryFastPathStore, faulty: InMemoryFastPathStore) -> Self {
        let (_, next) = store.take_over(LOG, OWNER, None).await.unwrap();
        store.claim(LOG, OWNER, next, b"claim").await.unwrap();
        let residents = Arc::new(Residents::default());
        let state = Arc::new(State::new(Serving::Serving));
        let writer = Writer {
            store: Arc::new(faulty),
            residents: residents.clone(),
            state: state.clone(),
            log: LOG,
            owner: OWNER,
            next: next + 1,
        };
        let (queue, task) = writer.start();
        Self {
            world: World::default(),
            store,
            residents,
            state,
            queue,
            task,
        }
    }

    /// Hand an entry over, and come back once the writer has had its turn.
    async fn send(&self, entry: Entry) -> JoinHandle<Result<(), WriteError>> {
        let queue = self.queue.clone();
        let task = tokio::spawn(async move { queue.write(entry).await });
        turns().await;
        task
    }

    async fn create(&mut self, workflow_id: &str, step: Step) -> (RunKey, Sent) {
        let (run, frame) = self.world.create(workflow_id, step, false);
        (run, self.send(entry(frame)).await)
    }

    async fn segments(&self) -> Vec<Segment> {
        let mut segments: Vec<Segment> = Vec::new();
        loop {
            let from = segments.last().map_or(0, |segment| segment.number + 1);
            let page = self.store.segments(LOG, from, usize::MAX).await.unwrap();
            if page.is_empty() {
                return segments;
            }
            segments.extend(page);
        }
    }

    /// The frames that the log has as a whole.
    async fn frames(&self) -> Vec<Bytes> {
        frames_of(&self.segments().await)
    }

    fn now(&self, run: RunKey) -> Option<RunState> {
        let table = self.residents.table(LOG);
        table.get(run).map(|resident| RunState {
            version: resident.version(),
            nodes: resident.nodes().clone(),
        })
    }

    /// Memory is what the log says, by the test's own reckoning and by what a restart makes of
    /// it.
    async fn agrees(&self) {
        let segments = self.segments().await;
        let first = segments[0].number;
        for (number, segment) in (first..).zip(&segments) {
            assert_eq!(segment.number, number, "the log has a gap");
        }
        let expected = self.world.after(frames_of(&segments));
        let mut reader = FrameReader::default();
        let mut rebuilt = Table::default();
        for segment in segments {
            for (from, frame) in reader.read(segment).unwrap() {
                rebuilt.apply(from, &frame).unwrap();
            }
        }
        let mut table = self.residents.table(LOG).clone();
        let runs = table.runs().map(|(run, resident)| {
            let (version, nodes) = (resident.version(), resident.nodes().clone());
            (run, RunState { version, nodes })
        });
        assert_eq!(runs.collect::<std::collections::BTreeMap<_, _>>(), expected);
        table.tail = Tail::default();
        assert_eq!(table, rebuilt);
    }
}

type Sent = JoinHandle<Result<(), WriteError>>;

fn entry(frame: Bytes) -> Entry {
    Entry {
        frame,
        rows: Rows::None,
        guard: None,
    }
}

/// Let every task go on as far as it can without time passing.
async fn turns() {
    for _ in 0..50 {
        yield_now().await;
    }
}

/// What a script notes about the appends: when each was sent, and with how many bytes in its
/// segments.
#[derive(Clone, Default)]
struct Appends(Arc<Mutex<Vec<(Instant, usize)>>>);

impl Appends {
    /// Note an append that is being sent, and say how many there were before it.
    fn note(&self, append: Append<'_>) -> usize {
        let mut appends = self.0.lock().unwrap();
        let bytes = append.segments.iter().map(|segment| segment.body.len());
        appends.push((Instant::now(), bytes.sum()));
        appends.len() - 1
    }

    fn count(&self) -> usize {
        self.0.lock().unwrap().len()
    }

    /// The pauses between them.
    fn pauses(&self) -> Vec<Duration> {
        let appends = self.0.lock().unwrap();
        let times = appends.iter().map(|(at, _)| *at);
        times
            .clone()
            .zip(times.skip(1))
            .map(|(a, b)| b - a)
            .collect()
    }
}

/// A script that does `fault` at `step` of each of the first `times` appends.
fn failing(
    times: usize,
    step: At,
    fault: Fault,
) -> (Appends, impl Fn(Call<'_>, At) -> Turn + Send + Sync) {
    let appends = Appends::default();
    let noted = appends.clone();
    let script = move |call: Call<'_>, at| {
        let Call::Append(append) = call else {
            return now(None);
        };
        if at == At::Sent {
            noted.note(append);
        }
        now((at == step && noted.count() <= times).then_some(fault))
    };
    (appends, script)
}

/// A script that lets an append go on at `At::Sent` only with a permit.
fn gated() -> (
    Appends,
    Arc<Semaphore>,
    impl Fn(Call<'_>, At) -> Turn + Send + Sync,
) {
    let (appends, gate) = (Appends::default(), Arc::new(Semaphore::new(0)));
    let (noted, goes) = (appends.clone(), gate.clone());
    let script = move |call: Call<'_>, at| {
        let (Call::Append(append), At::Sent) = (call, at) else {
            return now(None);
        };
        noted.note(append);
        let goes = goes.clone();
        let turn: Turn = Box::pin(async move {
            goes.acquire().await.unwrap().forget();
            None
        });
        turn
    };
    (appends, gate, script)
}

fn ms(millis: u64) -> Duration {
    Duration::from_millis(millis)
}

#[tokio::test(start_paused = true)]
async fn a_change_waits_for_no_company_and_those_that_come_meanwhile_go_together() {
    let (appends, gate, script) = gated();
    let mut bench = Bench::new(script).await;
    let (_, first) = bench.create("a", SMALL).await;
    assert_eq!(appends.count(), 1);
    let mut later = Vec::new();
    for workflow_id in ["b", "c", "d"] {
        later.push(bench.create(workflow_id, SMALL).await.1);
    }
    assert_eq!(appends.count(), 1, "one append at a time");
    gate.add_permits(2);
    assert_eq!(first.await.unwrap(), Ok(()));
    for sent in later {
        assert_eq!(sent.await.unwrap(), Ok(()));
    }
    assert_eq!(appends.count(), 2);
    let segments = bench.segments().await;
    assert_eq!(segments.len(), 3, "the claim and two appends");
    assert_eq!(bench.frames().await.len(), 4);
    let tail = bench.residents.table(LOG).tail;
    let bytes = segments[1].body.len() + segments[2].body.len();
    assert_eq!((tail.segments, tail.bytes), (2, bytes as u64));
    bench.agrees().await;
}

#[tokio::test(start_paused = true)]
async fn a_change_is_seen_only_once_its_append_is_durable() {
    let residents = Arc::new(Mutex::new(None::<Arc<Residents>>));
    let (seen, steps) = (residents.clone(), Arc::new(AtomicU64::new(0)));
    let passed = steps.clone();
    let mut bench = Bench::new(move |call, _| {
        if let Call::Append(_) = call {
            // Also when it is durable and the writer doesn't know yet.
            let seen = seen.lock().unwrap();
            assert_eq!(seen.as_ref().unwrap().table(LOG).runs().count(), 0);
            passed.fetch_add(1, Ordering::Relaxed);
        }
        now(None)
    })
    .await;
    *residents.lock().unwrap() = Some(bench.residents.clone());
    let (run, sent) = bench.create("a", SMALL).await;
    assert_eq!(sent.await.unwrap(), Ok(()));
    assert_eq!(steps.load(Ordering::Relaxed), 3);
    assert!(bench.now(run).is_some());
}

#[tokio::test(start_paused = true)]
async fn the_workflow_id_is_free_once_the_change_is_applied_even_if_the_caller_is_gone() {
    let (_, gate, script) = gated();
    let mut bench = Bench::new(script).await;
    let id = IdHash(Uuid::from_u128(5));
    let (run, frame) = bench.world.create("a", SMALL, false);
    let mut entry = entry(frame);
    entry.guard = Some(bench.residents.lock(&[id]).await);
    let sent = bench.send(entry).await;
    sent.abort();
    turns().await;
    let wait = timeout(ms(100), bench.residents.lock(&[id])).await;
    assert!(wait.is_err(), "the change is still on its way");
    gate.add_permits(1);
    drop(bench.residents.lock(&[id]).await);
    assert!(bench.now(run).is_some());
    bench.agrees().await;
}

#[tokio::test(start_paused = true)]
async fn an_append_whose_answer_was_lost_is_found_in_the_log() {
    let (appends, script) = failing(1, At::Written, Fault::NoAnswer);
    let mut bench = Bench::new(script).await;
    let begun = Instant::now();
    let (_, sent) = bench.create("a", SMALL).await;
    assert_eq!(sent.await.unwrap(), Ok(()));
    assert_eq!(appends.count(), 1);
    assert_eq!(begun.elapsed(), Duration::ZERO);
    bench.agrees().await;
}

#[tokio::test(start_paused = true)]
async fn an_append_that_failed_is_sent_again_after_pauses_that_grow_up_to_five_seconds() {
    let (appends, script) = failing(10, At::Read, Fault::NoAnswer);
    let mut bench = Bench::new(script).await;
    let (_, sent) = bench.create("a", SMALL).await;
    assert_eq!(sent.await.unwrap(), Ok(()));
    let expected = [50, 100, 200, 400, 800, 1_600, 3_200, 5_000, 5_000, 5_000];
    assert_eq!(appends.pauses(), expected.map(ms));
    assert_eq!(bench.frames().await.len(), 1);
    // The next one that fails begins with a short pause again.
    bench.agrees().await;
}

#[tokio::test(start_paused = true)]
async fn an_append_that_the_log_can_not_be_asked_about_is_sent_again() {
    let appends = Appends::default();
    let (noted, reads) = (appends.clone(), AtomicU64::new(0));
    let script = move |call: Call<'_>, at| match (call, at) {
        (Call::Append(append), At::Sent) => {
            noted.note(append);
            now(None)
        }
        // Durable, and its answer is lost.
        (Call::Append(_), At::Written) => now(Some(Fault::NoAnswer)),
        (Call::Segments { .. }, At::Sent) => {
            let fails = reads.fetch_add(1, Ordering::Relaxed) == 0;
            now(fails.then_some(Fault::NoAnswer))
        }
        _ => now(None),
    };
    let mut bench = Bench::new(script).await;
    let (_, sent) = bench.create("a", SMALL).await;
    assert_eq!(sent.await.unwrap(), Ok(()));
    // The second attempt finds the number taken, by the first.
    assert_eq!(appends.pauses(), [ms(50)]);
    bench.agrees().await;
}

/// An attempt that got no answer arrives while the writer waits, and in the other round after
/// the attempt that followed it.
#[tokio::test(start_paused = true)]
async fn an_attempt_that_arrives_late_changes_nothing() {
    for arrives_after in [ms(5_020), ms(6_000)] {
        let store = InMemoryFastPathStore::default();
        let appends = Appends::default();
        let (noted, clean) = (appends.clone(), store.clone());
        let late = Arc::new(Mutex::new(None::<JoinHandle<Result<(), AppendError>>>));
        let arrival = late.clone();
        let script = move |call: Call<'_>, at| {
            let (Call::Append(append), At::Sent) = (call, at) else {
                return now(None);
            };
            if noted.note(append) > 0 {
                return now(None);
            }
            let (clean, first) = (clean.clone(), append.first);
            let segments = append.segments.to_vec();
            *arrival.lock().unwrap() = Some(tokio::spawn(async move {
                sleep(arrives_after).await;
                let append = Append {
                    log: LOG,
                    owner: OWNER,
                    first,
                    segments: &segments,
                    stored: &[],
                    parts: &[],
                    deleted: &[],
                    trim: None,
                };
                clean.append(append).await
            }));
            Box::pin(std::future::pending())
        };
        let faulty = store.with_faults(Arc::new(Script(script)));
        let mut bench = Bench::with(store, faulty).await;
        let (_, sent) = bench.create("a", SMALL).await;
        assert_eq!(sent.await.unwrap(), Ok(()));
        assert_eq!(appends.pauses(), [ms(5_050)]);
        let late = late.lock().unwrap().take().unwrap();
        let late = late.await.unwrap();
        let arrived_first = arrives_after < ms(5_050);
        assert_eq!(late.is_ok(), arrived_first);
        bench.agrees().await;
        let (_, sent) = bench.create("b", SMALL).await;
        assert_eq!(sent.await.unwrap(), Ok(()));
        bench.agrees().await;
    }
}

#[tokio::test(start_paused = true)]
async fn others_are_refused_after_five_seconds_until_an_append_works() {
    let (appends, script) = failing(8, At::Read, Fault::NoAnswer);
    let mut bench = Bench::new(script).await;
    let begun = Instant::now();
    let (_, in_doubt) = bench.create("a", SMALL).await;
    let (waited, waits) = bench.create("b", SMALL).await;
    let refusing = bench.queue.refusing().await;
    assert_eq!(begun.elapsed(), PATIENCE);
    let expected = WriteError::AppendsFailing("the connection to the store broke".into());
    assert_eq!(refusing, expected);
    assert_eq!(waits.await.unwrap(), Err(expected.clone()));
    let (_, comes_later) = bench.create("c", SMALL).await;
    assert_eq!(comes_later.await.unwrap(), Err(expected));
    assert_eq!(begun.elapsed(), PATIENCE);
    assert!(!in_doubt.is_finished(), "nobody knows yet what to tell it");
    assert_eq!(in_doubt.await.unwrap(), Ok(()));
    assert_eq!(appends.count(), 9);
    // The first append that works ends it.
    let (_, sent) = bench.create("d", SMALL).await;
    assert_eq!(sent.await.unwrap(), Ok(()));
    assert!(bench.now(waited).is_none());
    let refusing = timeout(PATIENCE, bench.queue.refusing()).await;
    assert!(refusing.is_err());
    bench.agrees().await;
}

#[tokio::test(start_paused = true)]
async fn an_append_that_is_refused_after_an_outage_ends_it_too() {
    let (appends, script) = failing(8, At::Read, Fault::NoAnswer);
    let mut bench = Bench::new(move |call: Call<'_>, at| {
        if let (Call::Append(_), At::Read, 9) = (call, at, appends.count()) {
            return now(Some(Fault::Refused));
        }
        script(call, at)
    })
    .await;
    let (_, in_doubt) = bench.create("a", SMALL).await;
    let refused = WriteError::ChangeRefused("the store was told to refuse this".into());
    assert_eq!(in_doubt.await.unwrap(), Err(refused));
    let refusing = timeout(PATIENCE, bench.queue.refusing()).await;
    assert!(refusing.is_err());
    let (_, sent) = bench.create("b", SMALL).await;
    assert_eq!(sent.await.unwrap(), Ok(()));
    bench.agrees().await;
}

#[tokio::test(start_paused = true)]
async fn a_store_that_does_not_answer_at_all_counts_as_failing_too() {
    let mut bench = Bench::new(|call, _| match call {
        Call::Append(_) => Box::pin(std::future::pending()),
        _ => now(None),
    })
    .await;
    let begun = Instant::now();
    let (_, in_doubt) = bench.create("a", SMALL).await;
    let (_, waits) = bench.create("b", SMALL).await;
    let refused = waits.await.unwrap().unwrap_err();
    assert_eq!(begun.elapsed(), PATIENCE);
    assert_eq!(
        refused.to_string(),
        "the store has taken no changes for 5 seconds, so new ones are refused until it does: \
         no answer after 5s"
    );
    assert!(!in_doubt.is_finished());
}

/// A script that refuses each append that has `bad` in it.
fn refusing(bad: Arc<Mutex<Vec<Bytes>>>) -> impl Fn(Call<'_>, At) -> Turn + Send + Sync {
    move |call, at| {
        let (Call::Append(append), At::Read) = (call, at) else {
            return now(None);
        };
        let bodies = append.segments.iter().flat_map(|segment| &segment.body);
        let bodies: Vec<u8> = bodies.copied().collect();
        let bad = bad.lock().unwrap();
        let has = |frame: &Bytes| bodies.windows(frame.len()).any(|bytes| bytes == frame);
        now(bad.iter().any(has).then_some(Fault::Refused))
    }
}

#[tokio::test(start_paused = true)]
async fn a_change_that_the_store_refuses_harms_no_other() {
    let bad = Arc::new(Mutex::new(Vec::new()));
    let mut bench = Bench::new(refusing(bad.clone())).await;
    // The first append takes the first change alone, so all others go together.
    let mut sent = Vec::new();
    let mut runs = Vec::new();
    for (index, workflow_id) in ["a", "b", "c", "d", "e"].into_iter().enumerate() {
        let (run, frame) = bench.world.create(workflow_id, SMALL, false);
        if index == 2 {
            bad.lock().unwrap().push(frame.clone());
        }
        let queue = bench.queue.clone();
        sent.push(tokio::spawn(async move { queue.write(entry(frame)).await }));
        runs.push(run);
    }
    let refused = WriteError::ChangeRefused("the store was told to refuse this".into());
    for (index, sent) in sent.into_iter().enumerate() {
        let expected = if index == 2 {
            Err(refused.clone())
        } else {
            Ok(())
        };
        assert_eq!(sent.await.unwrap(), expected);
        assert_eq!(bench.now(runs[index]).is_some(), index != 2);
    }
    assert_eq!(bench.frames().await.len(), 4);
    bench.agrees().await;
}

/// A copy of `run`, for an `Entry` with the record that says so.
fn copy_of(run: RunKey, version: u64) -> Entry {
    let record = Record::Stored {
        run,
        copy: StoredCopy {
            version,
            finished: false,
            parts: 0,
        },
        last_run: false,
        visibility_owed: false,
    };
    let row = StoreRun {
        run,
        namespace: NamespaceId::new(),
        version,
        place: Place::Active {
            due_at: OffsetDateTime::UNIX_EPOCH,
        },
        parts: 0,
        body: vec![7; 100],
        replaces: None,
        last_run: None,
    };
    Entry {
        frame: record.frame().unwrap(),
        rows: Rows::Copy {
            run,
            row: Some(row),
            parts: Vec::new(),
            old_parts: Vec::new(),
        },
        guard: None,
    }
}

#[tokio::test(start_paused = true)]
async fn a_copy_that_the_store_refuses_holds_up_no_change() {
    let (appends, gate, script) = gated();
    let store = InMemoryFastPathStore::default();
    let script = move |call: Call<'_>, at| match (call, at) {
        (Call::Append(append), At::Read) if !append.stored.is_empty() => now(Some(Fault::Refused)),
        _ => script(call, at),
    };
    let faulty = store.with_faults(Arc::new(Script(script)));
    let mut bench = Bench::with(store, faulty).await;
    let (run, first) = bench.create("a", SMALL).await;
    gate.add_permits(1);
    assert_eq!(first.await.unwrap(), Ok(()));
    let (_, before) = bench.create("b", SMALL).await;
    let copy = bench.send(copy_of(run, 1)).await;
    let (_, after) = bench.create("c", SMALL).await;
    let (_, last) = bench.create("d", SMALL).await;
    gate.add_permits(10);
    let refused = WriteError::CopyRefused("the store was told to refuse this".into());
    assert_eq!(copy.await.unwrap(), Err(refused));
    for change in [before, after, last] {
        assert_eq!(change.await.unwrap(), Ok(()));
    }
    // Both changes that were with the copy go together again.
    assert_eq!(appends.count(), 4);
    assert_eq!(bench.residents.table(LOG).get(run).unwrap().copy(), None);
    assert_eq!(bench.store.run(run).await.unwrap(), None);
    bench.agrees().await;
}

#[tokio::test(start_paused = true)]
async fn a_copy_that_exists_already_holds_up_no_change() {
    let (_, gate, script) = gated();
    let mut bench = Bench::new(script).await;
    let (run, first) = bench.create("a", SMALL).await;
    let copy = bench.send(copy_of(run, 1)).await;
    gate.add_permits(2);
    assert_eq!(first.await.unwrap(), Ok(()));
    // The copy came when the run wasn't there yet.
    assert_eq!(copy.await.unwrap(), Ok(()));
    let (_, before) = bench.create("b", SMALL).await;
    let again = bench.send(copy_of(run, 1)).await;
    let (_, with_it) = bench.create("c", SMALL).await;
    gate.add_permits(10);
    assert_eq!(again.await.unwrap(), Err(WriteError::CopyExists));
    assert_eq!(before.await.unwrap(), Ok(()));
    assert_eq!(with_it.await.unwrap(), Ok(()));
    bench.agrees().await;
}

#[tokio::test(start_paused = true)]
async fn the_copy_of_a_deleted_run_stays_out() {
    let (appends, gate, script) = gated();
    let mut bench = Bench::new(script).await;
    let (run, first) = bench.create("a", SMALL).await;
    gate.add_permits(1);
    assert_eq!(first.await.unwrap(), Ok(()));
    let (_, busy) = bench.create("b", SMALL).await;
    // Both wait for the same append.
    let copy = bench.send(copy_of(run, 1)).await;
    let mut deletion = entry(bench.world.deleted(run));
    deletion.rows = Rows::Deletion(DeleteRun {
        run,
        copy: None,
        parts: Vec::new(),
        last_run: None,
    });
    let deletion = bench.send(deletion).await;
    gate.add_permits(10);
    assert_eq!(busy.await.unwrap(), Ok(()));
    assert_eq!(copy.await.unwrap(), Err(WriteError::RunDeleted));
    assert_eq!(deletion.await.unwrap(), Ok(()));
    // This one comes when the run is gone.
    let copy = bench.send(copy_of(run, 1)).await;
    assert_eq!(copy.await.unwrap(), Err(WriteError::RunDeleted));
    assert_eq!(appends.count(), 3);
    assert_eq!(bench.store.run(run).await.unwrap(), None);
    bench.agrees().await;
}

#[tokio::test(start_paused = true)]
async fn a_deletion_takes_the_rows_of_the_run_with_it() {
    let mut bench = Bench::new(|_, _| now(None)).await;
    let (run, sent) = bench.create("a", SMALL).await;
    assert_eq!(sent.await.unwrap(), Ok(()));
    let copy = bench.send(copy_of(run, 1)).await;
    assert_eq!(copy.await.unwrap(), Ok(()));
    assert!(bench.store.run(run).await.unwrap().is_some());
    let mut deletion = entry(bench.world.deleted(run));
    deletion.rows = Rows::Deletion(DeleteRun {
        run,
        copy: Some(RunTable::Active),
        parts: Vec::new(),
        last_run: None,
    });
    let deletion = bench.send(deletion).await;
    assert_eq!(deletion.await.unwrap(), Ok(()));
    assert_eq!(bench.store.run(run).await.unwrap(), None);
    bench.agrees().await;
}

/// A script that lets another server take the log at `step` of the append with this index, and
/// then does `fault`.
fn taken_over(
    store: InMemoryFastPathStore,
    index: usize,
    step: At,
    fault: Option<Fault>,
) -> impl Fn(Call<'_>, At) -> Turn + Send + Sync {
    let appends = Appends::default();
    move |call, at| {
        let Call::Append(append) = call else {
            return now(None);
        };
        if at == At::Sent {
            appends.note(append);
        }
        if appends.count() != index + 1 || at != step {
            return now(None);
        }
        let store = store.clone();
        Box::pin(async move {
            let (_, next) = store.take_over(LOG, OTHER, Some(OWNER)).await.unwrap();
            store.claim(LOG, OTHER, next, b"other").await.unwrap();
            fault
        })
    }
}

#[tokio::test(start_paused = true)]
async fn a_server_that_was_replaced_stops_and_tells_everybody() {
    // Before the append has its snapshot, after it, and after it was durable. In the last case
    // the change counts, and the next append finds out.
    for (step, fault, counts) in [
        (At::Sent, None, false),
        (At::Read, None, false),
        (At::Read, Some(Fault::NoAnswer), false),
        (At::Written, None, true),
        (At::Written, Some(Fault::NoAnswer), true),
    ] {
        let store = InMemoryFastPathStore::default();
        let script = taken_over(store.clone(), 0, step, fault);
        let faulty = store.with_faults(Arc::new(Script(script)));
        let mut bench = Bench::with(store, faulty).await;
        let (run, frame) = bench.world.create("a", SMALL, false);
        let (_, other) = bench.world.create("b", SMALL, false);
        let queue = bench.queue.clone();
        let first = tokio::spawn(async move { queue.write(entry(frame)).await });
        yield_now().await;
        let second = bench.send(entry(other)).await;

        let reason = StopReason::Replaced {
            log: LOG,
            by: Some(OTHER),
        };
        let stopped = Err(WriteError::Stopped(reason.clone()));
        let expected = if counts { Ok(()) } else { stopped.clone() };
        assert_eq!(first.await.unwrap(), expected, "{step:?} {fault:?}");
        assert_eq!(second.await.unwrap(), stopped);
        assert_eq!(bench.now(run).is_some(), counts);
        assert_eq!(bench.state.stopped(), Some(reason));
        assert_eq!(bench.queue.refusing().await, stopped.clone().unwrap_err());
        // Whoever comes later hears the same, and the writer has ended.
        let (_, late) = bench.create("c", SMALL).await;
        assert_eq!(late.await.unwrap(), stopped);
        bench.task.await.unwrap();
    }
}

#[tokio::test(start_paused = true)]
async fn a_change_of_twenty_mib_counts_from_its_last_byte_on() {
    let (appends, gate, script) = gated();
    let mut bench = Bench::new(script).await;
    let (run, large) = bench.create("a", LARGE).await;
    let (_, small) = bench.create("b", SMALL).await;
    for sent in 1..=3 {
        assert_eq!(appends.count(), sent);
        assert!(bench.now(run).is_none());
        assert!(!large.is_finished());
        assert!(!small.is_finished());
        gate.add_permits(1);
        turns().await;
    }
    assert_eq!(large.await.unwrap(), Ok(()));
    let resident = bench.residents.table(LOG).get(run).unwrap().clone();
    assert_eq!(resident.needed_from(), Some(2));
    assert_eq!(appends.count(), 4, "nothing else goes in between");
    gate.add_permits(1);
    assert_eq!(small.await.unwrap(), Ok(()));
    let sizes: Vec<_> = appends
        .0
        .lock()
        .unwrap()
        .iter()
        .map(|(_, size)| *size)
        .collect();
    assert_eq!(sizes[..2], [APPEND_BYTES, APPEND_BYTES]);
    bench.agrees().await;
}

#[tokio::test(start_paused = true)]
async fn a_large_change_that_was_cut_off_is_no_change() {
    // The store refuses its second append, or the server stops before it.
    for stops in [false, true] {
        let state = Arc::new(Mutex::new(None::<Arc<State>>));
        let (stopping, appends) = (state.clone(), Appends::default());
        let mut bench = Bench::new(move |call, at| {
            let Call::Append(append) = call else {
                return now(None);
            };
            if at == At::Sent {
                appends.note(append);
            }
            match (appends.count(), at) {
                (1, At::Written) if stops => {
                    let state = stopping.lock().unwrap().clone().unwrap();
                    state.stop(StopReason::ShuttingDown);
                    now(None)
                }
                (2, At::Read) => now(Some(Fault::Refused)),
                _ => now(None),
            }
        })
        .await;
        *state.lock().unwrap() = Some(bench.state.clone());
        let (run, large) = bench.create("a", LARGE).await;
        let expected = if stops {
            WriteError::Stopped(StopReason::ShuttingDown)
        } else {
            WriteError::ChangeRefused("the store was told to refuse this".into())
        };
        assert_eq!(large.await.unwrap(), Err(expected));
        assert!(bench.now(run).is_none());
        assert_eq!(bench.segments().await.len(), 1 + 9);
        if !stops {
            let (_, next) = bench.create("b", SMALL).await;
            assert_eq!(next.await.unwrap(), Ok(()));
            assert_eq!(bench.frames().await.len(), 1);
        }
        bench.agrees().await;
    }
}

#[tokio::test(start_paused = true)]
async fn memory_that_does_not_fit_the_log_stops_the_server() {
    let mut bench = Bench::new(|_, _| now(None)).await;
    let (run, sent) = bench.create("a", SMALL).await;
    assert_eq!(sent.await.unwrap(), Ok(()));
    let mut ahead = bench.now(run).unwrap();
    ahead.version = 4;
    let change = bench.world.change(run, &ahead, SMALL);
    let sent = bench.send(entry(change)).await;
    let why = format!(
        "a record is about version 5 of run {}, which has 1 here",
        run.0
    );
    let reason = StopReason::Diverged { log: LOG, why };
    assert_eq!(sent.await.unwrap(), Err(WriteError::Stopped(reason)));
    assert_eq!(bench.now(run).unwrap().version, 1);
    bench.task.await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn a_server_that_stops_finishes_the_append_under_way() {
    let (appends, gate, script) = gated();
    let mut bench = Bench::new(script).await;
    let (run, under_way) = bench.create("a", SMALL).await;
    let (waited, waits) = bench.create("b", SMALL).await;
    bench.state.stop(StopReason::ShuttingDown);
    turns().await;
    assert!(!under_way.is_finished());
    gate.add_permits(10);
    assert_eq!(under_way.await.unwrap(), Ok(()));
    assert!(bench.now(run).is_some());
    let stopped = Err(WriteError::Stopped(StopReason::ShuttingDown));
    assert_eq!(waits.await.unwrap(), stopped);
    let (_, late) = bench.create("c", SMALL).await;
    assert_eq!(late.await.unwrap(), stopped);
    (&mut bench.task).await.unwrap();
    assert_eq!(appends.count(), 1);
    assert!(bench.now(waited).is_none());
    bench.agrees().await;
}

#[tokio::test(start_paused = true)]
async fn a_server_that_stops_does_not_wait_for_a_store_that_is_gone() {
    let (appends, script) = failing(usize::MAX, At::Sent, Fault::NoAnswer);
    let mut bench = Bench::new(script).await;
    let (_, in_doubt) = bench.create("a", SMALL).await;
    sleep(ms(20_000)).await;
    let stopped_at = Instant::now();
    bench.state.stop(StopReason::ShuttingDown);
    let stopped = Err(WriteError::Stopped(StopReason::ShuttingDown));
    assert_eq!(in_doubt.await.unwrap(), stopped);
    bench.task.await.unwrap();
    assert_eq!(stopped_at.elapsed(), Duration::ZERO);
    assert_eq!(appends.count(), 10);
}

/// The writer of `Bench` before it has started, with its queue full of `entries`.
fn waiting(entries: Vec<Entry>) -> Task {
    let writer = Writer {
        store: Arc::new(InMemoryFastPathStore::default()),
        residents: Arc::default(),
        state: Arc::new(State::new(Serving::Serving)),
        log: LOG,
        owner: OWNER,
        next: 1,
    };
    let (_, mut task) = writer.task();
    task.waiting = entries
        .into_iter()
        .map(|entry| Waiting {
            entry,
            answer: oneshot::channel().0,
        })
        .collect();
    task
}

#[test]
fn an_append_has_no_more_than_the_store_takes() {
    let frame = |mib: usize| entry(Bytes::from(vec![0; mib * 1024 * 1024]));
    let with_parts = |parts: u16| {
        let key = |part| PartKey { part, version: 1 };
        Entry {
            rows: Rows::Deletion(DeleteRun {
                run: RunKey(OWNER),
                copy: Some(RunTable::Finished),
                parts: (0..parts).map(key).collect(),
                last_run: None,
            }),
            ..entry(Bytes::from_static(b"frame"))
        }
    };
    let with_body = |mib: usize| {
        let mut copy = copy_of(RunKey(OWNER), 1);
        if let Rows::Copy { row: Some(row), .. } = &mut copy.rows {
            row.body = vec![0; mib * 1024 * 1024];
        }
        copy
    };
    let batches = |entries| {
        let mut task = waiting(entries);
        let sizes = std::iter::from_fn(|| Some(task.batch().len()).filter(|size| *size > 0));
        sizes.collect::<Vec<_>>()
    };
    assert_eq!(
        batches(vec![frame(3), frame(3), frame(2), frame(1)]),
        [3, 1]
    );
    assert_eq!(batches(vec![frame(1), frame(20), frame(1)]), [1, 1, 1]);
    assert_eq!(batches(vec![frame(4), with_body(4), frame(1)]), [1, 2]);
    let many = |parts| (0..3).map(|_| with_parts(parts)).collect::<Vec<_>>();
    assert_eq!(batches(many(1_300)), [1, 1, 1]);
    assert_eq!(batches(many(1_243)), [2, 1]);
    assert_eq!(2 * (1_243 + 2) + 9, APPEND_ROWS - 1);
}

#[tokio::test(start_paused = true)]
async fn appends_and_failures_are_counted_for_each_log() {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let _guard = metrics::set_default_local_recorder(&recorder);
    let (_, script) = failing(2, At::Read, Fault::NoAnswer);
    let mut bench = Bench::new(script).await;
    let (_, sent) = bench.create("a", SMALL).await;
    assert_eq!(sent.await.unwrap(), Ok(()));
    let bytes = bench.segments().await[1].body.len() as f64;
    let mut found = Vec::new();
    for (key, _, _, value) in snapshotter.snapshot().into_vec() {
        let labels = key.key().labels();
        let labels: Vec<_> = labels
            .map(|l| format!("{}={}", l.key(), l.value()))
            .collect();
        found.push((key.key().name().to_owned(), labels.join(","), value));
    }
    found.sort_by(|a, b| a.0.cmp(&b.0));
    let one = |value: f64| DebugValue::Histogram(vec![value.into()]);
    let expected = [
        ("append_bytes", "log=2", one(bytes)),
        ("append_changes", "log=2", one(1.0)),
        (
            "append_failures_total",
            "log=2,kind=unknown",
            DebugValue::Counter(2),
        ),
        ("append_seconds", "log=2", one(0.15)),
        ("tail_bytes", "log=2", DebugValue::Gauge(bytes.into())),
        ("tail_segments", "log=2", DebugValue::Gauge(1.0.into())),
    ];
    let expected = expected.map(|(name, labels, value)| {
        (format!("tokeira_fastpath_{name}"), labels.to_owned(), value)
    });
    assert_eq!(found, expected);
}

#[test]
fn a_reason_to_stop_says_what_to_do() {
    let texts = [
        StopReason::Replaced {
            log: 1,
            by: Some(OTHER),
        },
        StopReason::Replaced { log: 1, by: None },
        StopReason::UnknownFormat {
            log: 1,
            format: 7,
            logs: 4,
        },
    ]
    .map(|reason| reason.to_string());
    let expected = [
        "another server has taken over log 1 of the fast path as owner \
         00000000-0000-0000-0000-00000000000b. Only one server can use a store. If it should be \
         this one, stop the other one and restart this one",
        "another server has taken over log 1 of the fast path. Only one server can use a store. \
         If it should be this one, stop the other one and restart this one",
        "log 1 of the fast path has format 7 and is one of 4. This release knows formats up to 1 \
         and stores with 4 logs. Run the release that ran on this store last, or a later one",
    ];
    assert_eq!(texts, expected);
}
