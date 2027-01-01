use std::{
    collections::BTreeMap,
    sync::{
        Mutex,
        atomic::{AtomicU64, AtomicUsize, Ordering},
    },
};

use metrics_util::debugging::{DebugValue, DebuggingRecorder};
use tokeira_chasm::{ChasmNode, NodeMetadata, VersionedTransition};
use tokeira_storage::fast_path::{
    Call, Fault, Faults, IdHash, InMemoryFastPathStore, PartKey, RunTable, Step as At, StoreRun,
};
use tokio::{sync::Semaphore, task::JoinHandle};

use super::*;
use crate::{
    record::{Change, FrameReader, NodeChange, Record},
    residents::Table,
    serving::Serving,
    testing::{
        Attempt, Kept, Lines, NoCopies, Script, State as RunState, Step, Turn, World, counted,
        frames_of, namespace, never, now, only, read_again, running, segments_of, states_of, taken,
        turns,
    },
};

mod copies;
mod properties;
mod slow;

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
    kept: Kept,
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
        Self::with(InMemoryFastPathStore::default(), Arc::new(Script(script))).await
    }

    async fn with(store: InMemoryFastPathStore, faults: Arc<dyn Faults>) -> Self {
        Self::copying(store, faults, Arc::new(NoCopies), Table::default()).await
    }

    /// The same with a source of copies, and with what memory has at the beginning.
    async fn copying(
        store: InMemoryFastPathStore,
        faults: Arc<dyn Faults>,
        copies: Arc<dyn CopySource>,
        mut table: Table,
    ) -> Self {
        let next = taken(&store, LOG, OWNER).await;
        let kept = Kept::default();
        let faulty = store.with_faults(kept.beside(&store, faults));
        let residents = Arc::new(Residents::default());
        table.tail = read_again(&store, LOG).await.tail;
        *residents.table(LOG) = table;
        let state = Arc::new(State::new(Serving::Serving));
        let writer = Writer {
            store: Arc::new(faulty),
            copies,
            residents: residents.clone(),
            state: state.clone(),
            log: LOG,
            owner: OWNER,
            next,
        };
        let (queue, work) = writer.start();
        Self {
            world: World::default(),
            store,
            kept,
            residents,
            state,
            queue,
            task: tokio::spawn(work),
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
        let (run, frame) = self.world.create(workflow_id, step, None);
        (run, self.send(entry(frame)).await)
    }

    /// Every segment that the log has ever had.
    async fn segments(&self) -> Vec<Segment> {
        self.kept.segments(&self.store, LOG).await
    }

    /// The frames that it has had as a whole.
    async fn frames(&self) -> Vec<Bytes> {
        frames_of(&self.segments().await)
    }

    fn now(&self, run: RunKey) -> Option<RunState> {
        states_of(&self.residents.table(LOG)).remove(&run)
    }

    /// Memory is what the log says, by the test's own reckoning and by what a restart makes of
    /// it.
    async fn agrees(&self) {
        self.runs_agree().await;
        self.tail_agrees().await;
    }

    async fn runs_agree(&self) {
        let segments = self.segments().await;
        let first = segments[0].number;
        for (number, segment) in (first..).zip(&segments) {
            assert_eq!(segment.number, number, "the log has a gap");
        }
        let expected = self.world.after(frames_of(&segments));
        assert_eq!(counted(frames_of(&segments)), running(expected.values()));
        let mut reader = FrameReader::default();
        let mut rebuilt = Table::default();
        for segment in segments {
            for (from, frame) in reader.read(segment).unwrap() {
                rebuilt.apply(from, &frame).unwrap();
            }
        }
        let mut table = self.residents.table(LOG).clone();
        assert_eq!(states_of(&table), expected);
        table.tail = rebuilt.tail.clone();
        assert_eq!(table, rebuilt);
    }

    /// Memory knows how much there is in the log, and the log's row what is before that.
    async fn tail_agrees(&self) {
        let again = read_again(&self.store, LOG).await.tail;
        let known = self.residents.table(LOG).tail.clone();
        assert_eq!(known.says(), again.says());
        let counted = counted(self.frames().await);
        assert_eq!((known.running(), known.running_bytes()), counted);
    }
}

type Sent = JoinHandle<Result<(), WriteError>>;

fn entry(frame: Frame) -> Entry {
    Entry::change(frame, None)
}

/// What a script notes about the appends: when each was sent, and with how many bytes in its
/// segments.
#[derive(Clone, Default)]
struct Appends(Arc<watch::Sender<Vec<(Instant, usize)>>>);

impl Appends {
    /// Note an append that is being sent, and say how many there were before it.
    fn note(&self, append: Append<'_>) -> usize {
        let sent = (Instant::now(), bytes_of(append.segments));
        self.0.send_modify(|appends| appends.push(sent));
        self.count() - 1
    }

    fn count(&self) -> usize {
        self.0.borrow().len()
    }

    /// Wait until so many have been sent.
    async fn reach(&self, count: usize) {
        let mut appends = self.0.subscribe();
        let reached = appends.wait_for(|appends| appends.len() >= count).await;
        assert!(reached.is_ok());
    }

    /// The pauses between them.
    fn pauses(&self) -> Vec<Duration> {
        let appends = self.0.borrow();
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
    // The claim has gone with the first append.
    let tail = bench.residents.table(LOG).tail.clone();
    let bytes = segments[1].body.len() + segments[2].body.len();
    assert_eq!((tail.segments(), tail.bytes()), (2, bytes as u64));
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
    let (run, frame) = bench.world.create("a", SMALL, None);
    let guard = bench.residents.lock(LOG, &[id]).await;
    let sent = bench.send(Entry::change(frame, Some(guard))).await;
    sent.abort();
    turns().await;
    let wait = timeout(ms(100), bench.residents.lock(LOG, &[id])).await;
    assert!(wait.is_err(), "the change is still on its way");
    gate.add_permits(1);
    drop(bench.residents.lock(LOG, &[id]).await);
    assert!(bench.now(run).is_some());
    bench.agrees().await;
}

#[tokio::test(start_paused = true)]
async fn a_change_that_nobody_waits_for_any_more_goes_with_its_lock() {
    let (appends, gate, script) = gated();
    let mut bench = Bench::new(script).await;
    let (_, under_way) = bench.create("a", SMALL).await;
    let id = IdHash(Uuid::from_u128(5));
    let (run, frame) = bench.world.create("b", SMALL, None);
    let guard = bench.residents.lock(LOG, &[id]).await;
    let given_up = bench.send(Entry::change(frame, Some(guard))).await;
    let (_, waits) = bench.create("c", SMALL).await;
    given_up.abort();
    turns().await;
    gate.add_permits(1);
    assert_eq!(under_way.await.unwrap(), Ok(()));
    // The next append is put together without it, and still waits at the gate.
    turns().await;
    assert_eq!(appends.count(), 2);
    let free = timeout(ms(100), bench.residents.lock(LOG, &[id])).await;
    assert!(free.is_ok());
    gate.add_permits(1);
    assert_eq!(waits.await.unwrap(), Ok(()));
    assert_eq!(bench.now(run), None);
    assert_eq!(bench.frames().await.len(), 2);
    bench.agrees().await;
}

/// After a refusal the first of those that wait go one by one, whether or not somebody waits for
/// them. An append has had them. Of the others, only those with a caller go, and together.
#[test]
fn only_changes_that_were_refused_together_go_one_by_one() {
    for (gone, expected) in [
        (&[5, 3, 1][..], &[1, 1, 1, 1][..]),
        (&[4, 1], &[1, 1, 1, 2]),
        (&[2, 1, 0], &[1, 1, 1, 3]),
        (&[5, 4, 3], &[1, 1, 1]),
    ] {
        let (mut task, mut callers) = waiting((0..6).map(|_| entry(sized(100))).collect());
        task.one_by_one = 3;
        for gone in gone {
            drop(callers.remove(*gone));
        }
        let sizes = std::iter::from_fn(|| {
            let size = task.batch().changes.len();
            (size > 0).then_some(size)
        });
        assert_eq!(sizes.collect::<Vec<_>>(), expected, "without {gone:?}");
    }
}

/// Two changes are in one append when the caller of the good one goes. The store then refuses
/// the append for the other one.
#[tokio::test(start_paused = true)]
async fn a_change_that_an_append_has_had_is_carried_out_although_nobody_waits() {
    let bad = Arc::new(Mutex::new(Vec::new()));
    let (appends, gate, waits_at_the_gate) = gated();
    let refuses = refusing(bad.clone());
    let mut bench = Bench::new(move |call: Call<'_>, at| match at {
        At::Sent => waits_at_the_gate(call, at),
        _ => refuses(call, at),
    })
    .await;
    let (_, first) = bench.create("first", SMALL).await;
    let id = IdHash(Uuid::from_u128(5));
    let (good, frame) = bench.world.create("good", SMALL, None);
    let good_frame = Bytes::clone(&frame);
    let guard = bench.residents.lock(LOG, &[id]).await;
    let given_up = bench.send(Entry::change(frame, Some(guard))).await;
    let (refused, frame) = bench.world.create("refused", SMALL, None);
    bad.lock().unwrap().push(Bytes::clone(&frame));
    let waits = bench.send(entry(frame)).await;
    gate.add_permits(1);
    assert_eq!(first.await.unwrap(), Ok(()));
    turns().await;
    assert_eq!(appends.count(), 2, "both of them are in this append");

    given_up.abort();
    turns().await;
    gate.add_permits(1);
    turns().await;
    // The store has refused them together, and now the good one is on its way alone.
    assert_eq!(appends.count(), 3);
    let wait = timeout(ms(100), bench.residents.lock(LOG, &[id])).await;
    assert!(wait.is_err(), "its lock is held until it is applied");
    assert_eq!(bench.now(good), None);
    gate.add_permits(1);
    drop(bench.residents.lock(LOG, &[id]).await);
    assert!(bench.now(good).is_some());
    gate.add_permits(1);
    let why = "the store was told to refuse this".into();
    assert_eq!(waits.await.unwrap(), Err(WriteError::ChangeRefused(why)));
    assert_eq!(bench.now(refused), None);
    let frames = bench.frames().await;
    assert_eq!(frames.len(), 2);
    assert_eq!(
        frames.iter().filter(|frame| **frame == good_frame).count(),
        1
    );
    assert_eq!(appends.count(), 4);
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

/// The store takes writes but no reads. As long as it doesn't say that nothing is there, nothing
/// is sent again, and after five seconds the others hear of it.
#[tokio::test(start_paused = true)]
async fn an_append_in_doubt_is_not_sent_again_before_the_log_has_answered() {
    for durable in [true, false] {
        let appends = Appends::default();
        let (noted, reads) = (appends.clone(), AtomicU64::new(0));
        let script = move |call: Call<'_>, at| match (call, at) {
            (Call::Append(append), At::Sent) => {
                noted.note(append);
                now(None)
            }
            (Call::Append(_), At::Read | At::Written) if noted.count() == 1 => {
                let fails = (at == At::Written) == durable;
                now(fails.then_some(Fault::NoAnswer))
            }
            (Call::Segments { .. }, At::Sent) => match reads.fetch_add(1, Ordering::Relaxed) {
                1 => never(),
                0 | 2 => now(Some(Fault::NoAnswer)),
                _ => now(None),
            },
            _ => now(None),
        };
        let mut bench = Bench::new(script).await;
        let begun = Instant::now();
        let (_, in_doubt) = bench.create("a", SMALL).await;
        let (_, waits) = bench.create("b", SMALL).await;
        let refused = waits.await.unwrap();
        assert!(matches!(refused, Err(WriteError::AppendsFailing(_))));
        assert_eq!(begun.elapsed(), PATIENCE);
        assert_eq!(in_doubt.await.unwrap(), Ok(()));
        // The second of the reads took five seconds.
        let answered = ms(50 + 5_000 + 100 + 200);
        if durable {
            assert_eq!(appends.count(), 1);
            assert_eq!(begun.elapsed(), answered);
        } else {
            // The pauses go on growing.
            assert_eq!(appends.pauses(), [answered + ms(400)]);
        }
        bench.agrees().await;
    }
}

/// An attempt that got no answer arrives while the writer waits, and in the other round after
/// the attempt that followed it.
#[tokio::test(start_paused = true)]
async fn an_attempt_that_arrives_late_changes_nothing() {
    for arrives in [At::Sent, At::Written] {
        let store = InMemoryFastPathStore::default();
        let appends = Appends::default();
        let (noted, clean) = (appends.clone(), store.clone());
        let (first, landed) = (Mutex::new(None), Arc::new(Mutex::new(None)));
        let result = landed.clone();
        let script = move |call: Call<'_>, at| {
            let Call::Append(append) = call else {
                return now(None);
            };
            if at == At::Sent && noted.note(append) == 0 {
                *first.lock().unwrap() = Some(Attempt::of(append));
                return never();
            }
            if at != arrives {
                return now(None);
            }
            let (clean, result) = (clean.clone(), result.clone());
            let late = first.lock().unwrap().take();
            Box::pin(async move {
                if let Some(late) = late {
                    let landed = late.arrive(&clean).await;
                    *result.lock().unwrap() = Some(landed.is_ok());
                }
                None
            })
        };
        let mut bench = Bench::with(store, Arc::new(Script(script))).await;
        let (_, sent) = bench.create("a", SMALL).await;
        assert_eq!(sent.await.unwrap(), Ok(()));
        assert_eq!(appends.pauses(), [ms(5_050)]);
        assert_eq!(*landed.lock().unwrap(), Some(arrives == At::Sent));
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
        Call::Append(_) => never(),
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
        let (run, frame) = bench.world.create(workflow_id, SMALL, None);
        if index == 2 {
            bad.lock().unwrap().push(Bytes::clone(&frame));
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
            taken(&store, LOG, OTHER).await;
            fault
        })
    }
}

#[tokio::test(start_paused = true)]
async fn a_server_that_was_replaced_stops_and_tells_everybody() {
    // Before the append has its snapshot, after it, and after it was durable. In the last case
    // the change counts, and the next append finds out. Who has the log is known only if the
    // writer finds the claim where its own append was to go.
    for (step, fault, counts, by) in [
        (At::Sent, None, false, None),
        (At::Read, None, false, Some(OTHER)),
        (At::Read, Some(Fault::NoAnswer), false, Some(OTHER)),
        (At::Written, None, true, None),
        (At::Written, Some(Fault::NoAnswer), true, None),
    ] {
        let lines = Lines::default();
        let _until_then = tracing::subscriber::set_default(lines.clone());
        let store = InMemoryFastPathStore::default();
        let script = taken_over(store.clone(), 0, step, fault);
        let mut bench = Bench::with(store, Arc::new(Script(script))).await;
        let (run, frame) = bench.world.create("a", SMALL, None);
        let (_, other) = bench.world.create("b", SMALL, None);
        let queue = bench.queue.clone();
        let first = tokio::spawn(async move { queue.write(entry(frame)).await });
        yield_now().await;
        let second = bench.send(entry(other)).await;

        let reason = StopReason::Replaced { log: LOG, by };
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
        // The log output has the new owner in each case, once.
        assert_eq!(lines.with(&OTHER.to_string()).len(), 1);
    }
}

/// The bytes that the writer finds under its number aren't its own, and still the row of the log
/// names this server. Nobody else can have written them.
#[tokio::test(start_paused = true)]
async fn a_server_that_seems_to_be_replaced_by_itself_says_so() {
    let lines = Lines::default();
    let _until_then = tracing::subscriber::set_default(lines.clone());
    let store = InMemoryFastPathStore::default();
    let clean = store.clone();
    let script = Script(move |call: Call<'_>, at| {
        let (Call::Append(append), At::Sent) = (call, at) else {
            return now(None);
        };
        let mut unknown = Attempt::of(append);
        unknown.segments[0].body.push(0);
        let clean = clean.clone();
        Box::pin(async move {
            unknown.arrive(&clean).await.unwrap();
            None
        })
    });
    let mut bench = Bench::with(store, Arc::new(script)).await;
    let (_, sent) = bench.create("a", SMALL).await;
    let reason = StopReason::Replaced { log: LOG, by: None };
    assert_eq!(sent.await.unwrap(), Err(WriteError::Stopped(reason)));
    bench.task.await.unwrap();
    let line = lines.with("but the log is still its own");
    assert_eq!(line.len(), 1);
    assert!(line[0].contains("the log has other bytes where this server writes"));
}

#[tokio::test(start_paused = true)]
async fn a_change_of_twenty_mib_counts_from_its_last_byte_on() {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let _guard = metrics::set_default_local_recorder(&recorder);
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
    bench.agrees().await;
    // The writer waits for the next one, which is no pause between two appends.
    let (_, later) = bench.create("c", SMALL).await;
    gate.add_permits(1);
    assert_eq!(later.await.unwrap(), Ok(()));

    let sizes: Vec<_> = appends.0.borrow().iter().map(|(_, size)| *size).collect();
    assert_eq!(sizes[..2], [APPEND_BYTES, APPEND_BYTES]);
    let mut samples = BTreeMap::new();
    for (key, _, _, value) in snapshotter.snapshot().into_vec() {
        if let DebugValue::Histogram(values) = value {
            let values: Vec<_> = values.into_iter().map(|value| value.into_inner()).collect();
            samples.insert(key.key().name().to_owned(), values);
        }
    }
    let sizes: Vec<_> = sizes.into_iter().map(|size| size as f64).collect();
    assert_eq!(samples[LOG_APPEND_BYTES], sizes);
    assert_eq!(samples[LOG_APPEND_CHANGES], [0.0, 0.0, 1.0, 1.0, 1.0]);
    assert_eq!(samples[LOG_APPEND_SECONDS].len(), 5);
    assert_eq!(samples[LOG_APPEND_PAUSE_SECONDS].len(), 3);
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
    let id = IdHash(Uuid::from_u128(5));
    let (waited, frame) = bench.world.create("b", SMALL, None);
    let guard = bench.residents.lock(LOG, &[id]).await;
    let waits = bench.send(Entry::change(frame, Some(guard))).await;
    bench.state.stop(StopReason::ShuttingDown);
    // The queue is still open, because the writer is at its append.
    let (_, late) = bench.create("c", SMALL).await;
    assert!(!under_way.is_finished());
    gate.add_permits(10);
    assert_eq!(under_way.await.unwrap(), Ok(()));
    assert!(bench.now(run).is_some());
    let stopped = Err(WriteError::Stopped(StopReason::ShuttingDown));
    assert_eq!(waits.await.unwrap(), stopped);
    assert_eq!(late.await.unwrap(), stopped);
    let free = timeout(ms(100), bench.residents.lock(LOG, &[id])).await;
    assert!(free.is_ok());
    let (_, later) = bench.create("d", SMALL).await;
    assert_eq!(later.await.unwrap(), stopped);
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
    // By then the pauses are five seconds long.
    appends.reach(10).await;
    turns().await;
    let stopped_at = Instant::now();
    bench.state.stop(StopReason::ShuttingDown);
    let stopped = Err(WriteError::Stopped(StopReason::ShuttingDown));
    assert_eq!(in_doubt.await.unwrap(), stopped);
    bench.task.await.unwrap();
    assert_eq!(stopped_at.elapsed(), Duration::ZERO);
    assert_eq!(appends.count(), 10);
}

type Caller = oneshot::Receiver<Result<(), WriteError>>;

/// The writer of `Bench` before it has started, with its queue full of `entries`, and those who
/// wait for them.
fn waiting(entries: Vec<Entry>) -> (Task, Vec<Caller>) {
    let writer = Writer {
        store: Arc::new(InMemoryFastPathStore::default()),
        copies: Arc::new(NoCopies),
        residents: Arc::default(),
        state: Arc::new(State::new(Serving::Serving)),
        log: LOG,
        owner: OWNER,
        next: 1,
    };
    let (_, mut task) = writer.task();
    let mut callers = Vec::new();
    for entry in entries {
        let (answer, answered) = oneshot::channel();
        task.waiting.push_back(Waiting { entry, answer });
        callers.push(answered);
    }
    (task, callers)
}

/// The record of a change whose frame has exactly this many bytes.
fn sized(bytes: usize) -> Frame {
    let node = ChasmNode {
        metadata: NodeMetadata::new(1, None, VersionedTransition::default()),
        data: None,
    };
    let data = vec![0; bytes];
    let with = |bytes| {
        let mut node = NodeChange::whole(b"", &node);
        node.rest = Some(&data[..bytes]);
        let change = Change {
            run: RunKey(OWNER),
            version: 2,
            closes: None,
            nodes: vec![node],
        };
        Record::Change(change).frame().unwrap()
    };
    // What says how long the data is can itself be a byte shorter for less of it.
    let most = bytes + bytes - with(bytes).len();
    let mut found = (most..=most + 1).map(with);
    found.find(|frame| frame.len() == bytes).unwrap()
}

/// The log says of a deleted workflow where its visibility record is, and of deliveries whether
/// one of them still ran.
#[test]
fn a_deletion_says_what_is_left_to_be_done() {
    let run = RunKey(OWNER);
    for (entry, ran, visibility_in) in [
        (
            Entry::workflow_deletion(only(run), namespace(), None),
            None,
            Some(namespace()),
        ),
        (
            Entry::deliveries_deletion(only(run), Some(300), None),
            Some(300),
            None,
        ),
        (
            Entry::deliveries_deletion(only(run), None, None),
            None,
            None,
        ),
    ] {
        let says = Record::Deleted {
            run,
            ran,
            visibility_in,
        };
        assert_eq!(Record::read(&entry.frame), Ok(says));
        assert_eq!(entry.deletes, Some(only(run)));
    }
}

#[test]
fn an_append_has_no_more_than_the_store_takes() {
    const MIB: usize = 1024 * 1024;
    let frame = |mib: usize| entry(sized(mib * MIB));
    let with_parts = |parts: u16| {
        let key = |part| PartKey { part, version: 1 };
        let read = DeleteRun {
            copy: Some(RunTable::Finished),
            parts: (0..parts).map(key).collect(),
            ..only(RunKey(OWNER))
        };
        Entry::workflow_deletion(read, namespace(), None)
    };
    let batches = |entries| {
        let (mut task, _callers) = waiting(entries);
        let size = |batch: Batch| batch.changes.len();
        let sizes = std::iter::from_fn(|| Some(size(task.batch())).filter(|size| *size > 0));
        sizes.collect::<Vec<_>>()
    };
    // Several together take a few bytes more than each alone.
    let last = |spare| entry(sized(2 * MIB - spare));
    for (spare, expected) in [(5, vec![3, 1]), (4, vec![2, 2])] {
        let entries = vec![frame(3), frame(3), last(spare), frame(1)];
        assert_eq!(batches(entries), expected);
    }
    assert_eq!(batches(vec![frame(1), frame(20), frame(1)]), [1, 1, 1]);
    assert_eq!(batches(vec![frame(8), frame(1)]), [1, 1]);
    // The writer can make the start of a run longer than it is.
    let start = World::default().create("a", SMALL, None).1;
    let beside = |spare| {
        let bytes = APPEND_BYTES - 5 - start.len() - spare;
        batches(vec![entry(start.clone()), entry(sized(bytes))])
    };
    assert_eq!(beside(16), [1, 1]);
    assert_eq!(beside(17), [2]);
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
        let name = format!("tokeira_fastpath_log_{name}");
        (name, labels.to_owned(), value)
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
