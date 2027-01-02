use std::{
    collections::HashSet,
    mem,
    sync::{
        Mutex,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    },
    time::Duration,
};

use anyhow::Result;
use async_trait::async_trait;
use bytes::Bytes;
use metrics_util::debugging::{DebugValue, DebuggingRecorder};
use proptest::prelude::*;
use time::OffsetDateTime;
use tokeira_storage::{
    codec::UnknownStoredForm,
    fast_path::{
        ActiveCursor, Append, AppendError, Begins, Call, Fault, Faults, FinishedRow,
        InMemoryFastPathStore, LastRunRow, LogRow, Segment, Step as At, StoredRunRow, Trim,
    },
};
use tokeira_types::{NamespaceId, RunKey};
use tokio::{
    sync::Semaphore,
    time::{Instant, timeout},
};

use super::*;
use crate::{
    record::{Claim, log_for},
    residents::{Table, id_hash},
    testing::{
        ARCHETYPE, NAMESPACE, NoCopies, Script, State as RunState, Step, Turn, World, frames_of,
        namespace, never, now, on_a_paused_clock, only, read_again, running, segments_of,
        states_of, taken, takes, turns,
    },
};

mod find;
mod history;
mod stopping;

const SMALL: Step = Step {
    bytes: 40,
    closes: false,
};
/// Takes three appends.
const LARGE: Step = Step {
    bytes: 20 * 1024 * 1024,
    closes: false,
};
const LAST: Step = Step {
    bytes: 40,
    closes: true,
};

/// What a client asks for.
#[derive(Clone, Copy, Debug)]
enum Act {
    /// A run, if the workflow ID has none that runs.
    Start(Step),
    /// A change of the run, if it runs.
    Change(Step),
    /// The end of the run and the beginning of the next, if it runs.
    Chain,
    /// The end of what there is of a run that has finished.
    Delete,
}

/// Do as a client asks, with what `logs` say about the workflow ID. Gives the frame and what
/// became of it. `None` if there is nothing to do, or if the fast path refused the call before
/// that.
async fn act(
    logs: &Logs,
    world: &Mutex<World>,
    workflow_id: &str,
    act: Act,
) -> Option<(Bytes, Result<(), WriteError>)> {
    let log = log_for(NAMESPACE, workflow_id);
    let archetype = world.lock().unwrap().archetype;
    let id = id_hash(NAMESPACE, archetype, workflow_id);
    let guard = logs.lock(log, &[id]).await.ok()?;
    // The run stays in memory until the change is durable.
    let last = logs.last_run(log, id, Some(&guard)).await.ok()?;
    let mut deletes = None;
    let frame = {
        let table = logs.residents().table(log);
        let row = table.last_run(id).and_then(|last| last.row);
        let last = last.as_ref().map(|(run, _)| {
            let resident = table.get(*run).expect("it is pinned");
            let (version, nodes) = (resident.version(), resident.nodes().clone());
            (*run, RunState { version, nodes })
        });
        let runs = |state: &RunState| {
            let root = state.nodes[b"".as_slice()].metadata.lifecycle_state;
            !root.unwrap().is_closed()
        };
        let mut world = world.lock().unwrap();
        match (act, last) {
            (Act::Start(_), Some((_, state))) if runs(&state) => return None,
            (Act::Start(step), _) => world.create(workflow_id, step, row).1,
            (Act::Change(step), Some((run, state))) if runs(&state) => {
                world.change(run, &state, step)
            }
            (Act::Chain, Some((run, state))) if runs(&state) => {
                world.close_and_start(run, &state, row).1
            }
            (Act::Delete, Some((run, state))) if !runs(&state) => {
                deletes = Some(only(run));
                world.deleted(run, None)
            }
            _ => return None,
        }
    };
    let bytes = Bytes::clone(&frame);
    let entry = match deletes {
        Some(read) => Entry::workflow_deletion(read, namespace(), Some(guard)),
        None => Entry::change(frame, Some(guard)),
    };
    Some((bytes, logs.write(log, entry).await))
}

/// Workflow IDs of which each log has some.
const IDS: [&str; 12] = ["a", "b", "c", "d", "e", "f", "g", "h", "i", "j", "k", "l"];

fn served(store: InMemoryFastPathStore) -> Arc<Logs> {
    let logs = logs_of(Arc::new(store), || true);
    logs.open();
    logs
}

fn logs_of(
    store: Arc<dyn FastPathStore>,
    holds: impl Fn() -> bool + Send + Sync + 'static,
) -> Arc<Logs> {
    Logs::new(store, Arc::new(NoCopies), Residents::default(), holds)
}

/// Do as a client asks. It has to work.
async fn done(logs: &Logs, world: &Mutex<World>, workflow_id: &str, what: Act) {
    let (_, answer) = act(logs, world, workflow_id, what).await.unwrap();
    assert_eq!(answer, Ok(()));
}

/// Start a run for each workflow ID and change it once.
async fn fill(logs: &Logs, world: &Mutex<World>) {
    for workflow_id in IDS {
        done(logs, world, workflow_id, Act::Start(SMALL)).await;
    }
    change_all(logs, world).await;
}

async fn change_all(logs: &Logs, world: &Mutex<World>) {
    for workflow_id in IDS {
        done(logs, world, workflow_id, Act::Change(SMALL)).await;
    }
}

/// The server does nothing more from here on.
fn crash(logs: &Logs) {
    // The writers go with the task that has them.
    logs.task.get().unwrap().abort();
}

/// The tables of `logs`, without how much of the logs they come from and who made it.
fn tables(logs: &Logs) -> Vec<Table> {
    let table = |log| {
        let mut table = logs.residents().table(log).clone();
        table.tail = Default::default();
        table.is_as_found();
        table
    };
    (0..LOGS).map(table).collect()
}

/// Memory is what the store says, by the test's own reckoning.
async fn agrees(logs: &Logs, store: &InMemoryFastPathStore, world: &Mutex<World>) {
    for log in 0..LOGS {
        let segments = segments_of(store, log).await;
        let first = segments[0].number;
        for (number, segment) in (first..).zip(&segments) {
            assert_eq!(segment.number, number, "log {log} has a gap");
        }
        let expected = world.lock().unwrap().after(frames_of(&segments));
        let table = logs.residents().table(log).clone();
        assert_eq!(states_of(&table), expected);
        let runs = (table.tail.running(), table.tail.running_bytes());
        assert_eq!(runs, running(expected.values()));
        let bytes: usize = segments.iter().map(|segment| segment.body.len()).sum();
        assert_eq!(table.tail.segments(), segments.len() as u64);
        assert_eq!(table.tail.bytes(), bytes as u64);
        let again = read_again(store, log).await;
        assert_eq!(table.tail.says(), again.tail.says());
    }
}

#[test]
fn each_log_has_some_of_the_workflow_ids() {
    let logs: HashSet<_> = IDS.iter().map(|id| log_for(NAMESPACE, id)).collect();
    assert_eq!(logs.len(), usize::from(LOGS));
}

#[tokio::test(start_paused = true)]
async fn a_restart_finds_what_was_there() {
    let store = InMemoryFastPathStore::default();
    let world = Mutex::default();
    let first = served(store.clone());
    fill(&first, &world).await;
    done(&first, &world, "a", Act::Chain).await;
    done(&first, &world, "b", Act::Change(LAST)).await;
    done(&first, &world, "b", Act::Delete).await;
    agrees(&first, &store, &world).await;
    first.shut_down().await;
    assert_eq!(first.serving(), Serving::Stopped(StopReason::ShuttingDown));

    let second = served(store.clone());
    second.ready().await.unwrap();
    assert_eq!(tables(&second), tables(&first));
    agrees(&second, &store, &world).await;
    let runs: usize = tables(&second)
        .iter()
        .map(|table| table.runs().count())
        .sum();
    assert_eq!(runs, IDS.len());
    // It goes on where the first one ended.
    done(&second, &world, "c", Act::Change(SMALL)).await;
    agrees(&second, &store, &world).await;
}

#[tokio::test(start_paused = true)]
async fn nothing_is_touched_until_a_namespace_asks() {
    let store = InMemoryFastPathStore::default();
    let logs = logs_of(Arc::new(store.clone()), || true);
    turns().await;
    assert_eq!(logs.serving(), Serving::Closed);
    assert_eq!(store.logs().await.unwrap(), []);
    // The one who asks is heard once, however often it is said.
    logs.open();
    logs.open();
    assert_eq!(logs.serving(), Serving::Opening);
    logs.ready().await.unwrap();
    logs.open();
    assert_eq!(logs.serving(), Serving::Serving);
    for log in 0..LOGS {
        assert_eq!(segments_of(&store, log).await.len(), 1);
    }
}

#[tokio::test(start_paused = true)]
async fn a_start_goes_on_for_as_long_as_the_store_is_gone_and_calls_wait_for_five_seconds() {
    let store = InMemoryFastPathStore::default();
    let back = Instant::now() + Duration::from_secs(60);
    let tries = Arc::new(AtomicUsize::new(0));
    let seen = tries.clone();
    let faulty = store.with_faults(Arc::new(Script(move |_: Call<'_>, _| {
        if Instant::now() < back {
            seen.fetch_add(1, Ordering::Relaxed);
            return now(Some(Fault::NoAnswer));
        }
        now(None)
    })));
    let logs = served(faulty);
    let begun = Instant::now();
    assert_eq!(logs.ready().await, Err(WriteError::Opening));
    assert_eq!(begun.elapsed(), PATIENCE);
    assert!(matches!(
        logs.lock(0, &[]).await.map(drop),
        Err(WriteError::Opening)
    ));
    // Whoever asks again and again is served once the store is back.
    while let Err(error) = logs.ready().await {
        assert_eq!(error, WriteError::Opening);
    }
    assert!(Instant::now() >= back);
    // After 6.35 seconds of growing pauses there is one attempt each five seconds.
    assert_eq!(tries.load(Ordering::Relaxed), 7 + 11);
}

#[tokio::test(start_paused = true)]
async fn only_the_server_with_the_claim_of_the_node_takes_the_logs() {
    let store = InMemoryFastPathStore::default();
    let world = Mutex::default();
    let first = served(store.clone());
    fill(&first, &world).await;
    let before = store.logs().await.unwrap();

    // It loses the claim while it reads the rows.
    let claim = Arc::new(AtomicBool::new(true));
    let (lost, holds) = (claim.clone(), claim.clone());
    let faulty = store.with_faults(Arc::new(Script(move |call: Call<'_>, at| {
        if let (Call::Logs, At::Read) = (call, at) {
            lost.store(false, Ordering::Relaxed);
        }
        now(None)
    })));
    let second = logs_of(Arc::new(faulty), move || holds.load(Ordering::Relaxed));
    second.open();
    assert_eq!(second.ready().await, Err(WriteError::Opening));
    assert_eq!(store.logs().await.unwrap(), before);
    done(&first, &world, "a", Act::Change(SMALL)).await;
    second.shut_down().await;
}

/// A script that does `turn` at the step with this number of whatever the server does, and
/// counts the steps.
fn at_step(
    number: usize,
    turn: impl Fn(Call<'_>, At) -> Turn + Send + Sync,
) -> (
    Arc<AtomicUsize>,
    impl Fn(Call<'_>, At) -> Turn + Send + Sync,
) {
    let steps = Arc::new(AtomicUsize::new(0));
    let counted = steps.clone();
    let script = move |call: Call<'_>, at| {
        if counted.fetch_add(1, Ordering::Relaxed) == number {
            return turn(call, at);
        }
        now(None)
    };
    (steps, script)
}

/// Another server appends one segment to a log that it has. If `begins` says so, the log begins
/// there afterwards.
async fn append(
    store: &InMemoryFastPathStore,
    owner: Uuid,
    log: u8,
    segment: Segment,
    begins: Option<u64>,
) {
    let from = store.logs().await.unwrap()[usize::from(log)].first_segment;
    let append = Append {
        log,
        owner,
        first: segment.number,
        segments: &[segment],
        stored: &[],
        parts: &[],
        deleted: &[],
        trim: begins.map(|first_segment| Trim {
            from,
            first_segment,
            running: 0,
            running_bytes: 0,
        }),
    };
    store.append(append).await.unwrap();
}

fn frame_at(number: u64, frame: &[u8]) -> Segment {
    Segment {
        number,
        begins: Begins::Frame,
        body: frame.to_vec(),
    }
}

/// What a start gives for `store` while `holds` says whether it holds the claim of the node.
async fn opened(
    store: impl FastPathStore + 'static,
    holds: impl Fn() -> bool + Send + Sync + 'static,
) -> Result<start::Opened, start::Failed> {
    let store: Arc<dyn FastPathStore> = Arc::new(store);
    let holds: Arc<Holds> = Arc::new(holds);
    start::open(&store, &holds).await
}

/// While a start sleeps at one of its steps, another server takes the logs over and writes, and
/// may trim them as well. Then the pages that the start still reads lack something, or have more
/// than was there. It either comes to nothing or has everything up to its claims.
#[tokio::test(start_paused = true)]
async fn a_start_has_all_that_is_before_its_claims_or_comes_to_nothing() {
    let owner = Uuid::from_u128(9);
    let cases = (0..8).map(|case| (case & 1 > 0, case & 2 > 0, case & 4 > 0));
    for (trims, short_pages, notices) in cases {
        let (mut number, mut ended) = (0, 0);
        loop {
            let store = InMemoryFastPathStore::default();
            let world = Mutex::<World>::default();
            let before = served(store.clone());
            fill(&before, &world).await;
            before.shut_down().await;
            let frame = world.lock().unwrap().create("another", LAST, None).1;

            let holds = Arc::new(AtomicBool::new(true));
            let (clean, lost) = (store.clone(), holds.clone());
            let (steps, script) = at_step(number, move |_, _| {
                // Without this the start has to find out from the logs alone.
                lost.store(!notices, Ordering::Relaxed);
                let (clean, frame) = (clean.clone(), frame.clone());
                Box::pin(async move {
                    for log in 0..LOGS {
                        let next = taken(&clean, log, owner).await;
                        let begins = trims.then_some(next);
                        append(&clean, owner, log, frame_at(next, &frame), begins).await;
                    }
                    None
                })
            });
            let slow = store.with_faults(faults(short_pages, script));
            let result = opened(slow, move || holds.load(Ordering::Relaxed)).await;
            if steps.load(Ordering::Relaxed) <= number {
                assert_eq!(ended > 0, !notices);
                break;
            }
            match result {
                Ok(opened) => {
                    assert!(!notices, "step {number}");
                    for (log, opened) in (0..).zip(opened.logs) {
                        // The other server came before the start had read the logs' rows, or
                        // after its last claim.
                        let expected = if number < 2 {
                            let segments = segments_of(&store, log).await;
                            world.lock().unwrap().after(frames_of(&segments))
                        } else {
                            states_of(&before.residents().table(log))
                        };
                        assert_eq!(states_of(&opened.table), expected, "step {number}");
                    }
                    ended += 1;
                }
                Err(start::Failed::Again(_)) => {}
                Err(start::Failed::Stop(reason)) => panic!("step {number}: {reason}"),
            }
            number += 1;
        }
    }
}

/// An append of the owner before was under way when a start took the log over. It lands at one of
/// the start's steps, or never.
#[tokio::test(start_paused = true)]
async fn an_append_that_was_under_way_is_read_or_never_lands() {
    let log = log_for(NAMESPACE, "a");
    for short_pages in [false, true] {
        let (mut number, mut landed) = (0, Vec::new());
        loop {
            let store = InMemoryFastPathStore::default();
            let world = Arc::new(Mutex::default());
            let is_last = Arc::new(AtomicBool::new(false));
            let gate = Arc::new(Semaphore::new(0));
            let (waits, goes) = (is_last.clone(), gate.clone());
            let before = served(
                store.with_faults(Arc::new(Script(move |call: Call<'_>, at| {
                    let is_append = matches!((call, at), (Call::Append(_), At::Read));
                    if !is_append || !waits.load(Ordering::Relaxed) {
                        return now(None);
                    }
                    let goes = goes.clone();
                    Box::pin(async move {
                        goes.acquire().await.unwrap().forget();
                        None
                    })
                }))),
            );
            fill(&before, &world).await;
            is_last.store(true, Ordering::Relaxed);
            let (theirs, made) = (before.clone(), world.clone());
            let asked =
                tokio::spawn(async move { act(&theirs, &made, "a", Act::Change(SMALL)).await });
            turns().await;

            let (steps, script) = at_step(number, move |_, _| {
                gate.add_permits(1);
                Box::pin(async {
                    turns().await;
                    None
                })
            });
            let logs = served(store.with_faults(faults(short_pages, script)));
            logs.ready().await.unwrap();
            if steps.load(Ordering::Relaxed) <= number {
                break;
            }
            agrees(&logs, &store, &world).await;
            let (frame, answer) = asked.await.unwrap().unwrap();
            let there = frames_of(&segments_of(&store, log).await).contains(&frame);
            match answer {
                Ok(()) => assert!(there, "step {number}"),
                Err(WriteError::Stopped(StopReason::Replaced { .. })) => {
                    assert!(!there, "step {number}");
                }
                Err(error) => panic!("step {number}: {error}"),
            }
            landed.push(there);
            number += 1;
        }
        // Before the start has begun it lands, and when all claims are there it doesn't.
        assert!(landed[0] && !landed[number - 1]);
    }
}

/// Another server writes each time that a start reads. The start would never come to the end.
#[tokio::test(start_paused = true)]
async fn a_start_does_not_follow_a_busy_server_for_ever() {
    let store = InMemoryFastPathStore::default();
    let owner = Uuid::from_u128(9);
    let world = Mutex::<World>::default();
    let next = Arc::new(AtomicU64::new(0));
    let clean = store.clone();
    let busy = store.with_faults(Arc::new(Script(move |call: Call<'_>, at| {
        let (Call::Segments { log: 0, .. }, At::Sent) = (call, at) else {
            return now(None);
        };
        let frame = world.lock().unwrap().create("a", LAST, None).1;
        let (clean, next) = (clean.clone(), next.clone());
        Box::pin(async move {
            let mut number = next.load(Ordering::Relaxed);
            if number == 0 {
                number = taken(&clean, 0, owner).await;
            }
            assert!(number < 100, "it doesn't look at the claim of the node");
            append(&clean, owner, 0, frame_at(number, &frame), None).await;
            next.store(number + 1, Ordering::Relaxed);
            None
        })
    })));
    let looks = AtomicUsize::new(0);
    let result = opened(busy, move || looks.fetch_add(1, Ordering::Relaxed) < 30).await;
    let Err(start::Failed::Again(why)) = result else {
        panic!("it has log 0");
    };
    assert_eq!(why, "this server doesn't hold the claim of the node");
}

/// Between any two steps of a start another server can come, take the logs and write. The first
/// one then never writes a change.
#[tokio::test(start_paused = true)]
async fn a_server_that_comes_in_between_two_steps_has_the_logs() {
    let mut number = 0;
    loop {
        let store = InMemoryFastPathStore::default();
        let world = Arc::new(Mutex::default());
        let before = served(store.clone());
        fill(&before, &world).await;
        before.shut_down().await;

        let holds = Arc::new(AtomicBool::new(true));
        let other = logs_of(Arc::new(store.clone()), || true);
        let (comes, theirs) = (other.clone(), world.clone());
        let lost = holds.clone();
        let (steps, script) = at_step(number, move |_, _| {
            // The other one can start only because this one has lost the claim of the node.
            lost.store(false, Ordering::Relaxed);
            let (comes, theirs) = (comes.clone(), theirs.clone());
            Box::pin(async move {
                comes.open();
                comes.ready().await.unwrap();
                change_all(&comes, &theirs).await;
                None
            })
        });
        let faulty = store.with_faults(Arc::new(Script(script)));
        let slow = logs_of(Arc::new(faulty), move || holds.load(Ordering::Relaxed));
        slow.open();
        let _ = slow.ready().await;
        if steps.load(Ordering::Relaxed) <= number {
            break;
        }

        for id in IDS {
            // It may have been told before that it can't have the logs.
            if let Some((_, answer)) = act(&slow, &world, id, Act::Change(SMALL)).await {
                let Err(WriteError::Stopped(StopReason::Replaced { .. })) = answer else {
                    panic!("step {number}: {answer:?}");
                };
            }
        }
        assert_ne!(slow.serving(), Serving::Serving, "step {number}");
        change_all(&other, &world).await;
        agrees(&other, &store, &world).await;
        slow.shut_down().await;
        number += 1;
    }
    assert_eq!(number, STEPS);
}

/// The steps of a start on a tail that fits into a page. There are two for the rows, and for
/// each log three to take it over, two for the page, two for the empty page after it, three for
/// the claim and two for the active runs, of which there are none.
const STEPS: usize = 2 + 4 * 12;

/// Whatever answer of the store is lost, a start comes to its end. Each name that it uses is in
/// a log once.
#[tokio::test(start_paused = true)]
async fn a_start_gets_over_each_answer_that_it_does_not_get() {
    for fault in [Some(Fault::NoAnswer), None] {
        for number in 0..STEPS {
            let store = InMemoryFastPathStore::default();
            let world = Mutex::default();
            let before = served(store.clone());
            fill(&before, &world).await;
            before.shut_down().await;
            let (_, script) = at_step(number, move |_, _| {
                fault.map_or_else(never, |fault| now(Some(fault)))
            });
            let logs = served(store.with_faults(Arc::new(Script(script))));
            // A call that never ends is given up after five seconds.
            let _ = logs.ready().await;
            logs.ready().await.unwrap();
            assert_eq!(tables(&logs), tables(&before));
            agrees(&logs, &store, &world).await;
            for log in 0..LOGS {
                let segments = segments_of(&store, log).await;
                let claims = segments
                    .iter()
                    .filter(|segment| segment.begins == Begins::Claim);
                // That of the server before has gone with the first change.
                assert_eq!(claims.count(), 1, "step {number}");
            }
        }
    }
}

/// A claim that got no answer arrives when the start has gone on.
#[tokio::test(start_paused = true)]
async fn a_claim_that_arrives_late_changes_nothing() {
    let store = InMemoryFastPathStore::default();
    let world = Mutex::default();
    let before = served(store.clone());
    fill(&before, &world).await;
    before.shut_down().await;
    // For each log its first claim, until that arrives.
    let first = Mutex::new([None; LOGS as usize]);
    let landed = Arc::new(Mutex::new(Vec::new()));
    let (clean, results) = (store.clone(), landed.clone());
    let faulty = store.with_faults(Arc::new(Script(move |call: Call<'_>, at| {
        let Call::Claim { log, owner, number } = call else {
            return now(None);
        };
        let mut first = first.lock().unwrap();
        let late = &mut first[usize::from(log)];
        if let (None, At::Sent) = (&late, at) {
            *late = Some(Some((owner, number)));
            return never();
        }
        // Log 0's arrives before the second attempt, and the others after it.
        let arrives = if log == 0 { At::Sent } else { At::Written };
        let Some((owner, number)) = late
            .as_mut()
            .filter(|_| at == arrives)
            .and_then(Option::take)
        else {
            return now(None);
        };
        let (clean, results) = (clean.clone(), results.clone());
        Box::pin(async move {
            let body = Claim::new(owner).body();
            let landed = clean.claim(log, owner, number, &body).await.is_ok();
            results.lock().unwrap().push((log, landed));
            None
        })
    })));
    let logs = served(faulty);
    let _ = logs.ready().await;
    logs.ready().await.unwrap();
    let mut landed = mem::take(&mut *landed.lock().unwrap());
    landed.sort_unstable();
    assert_eq!(landed, [(0, true), (1, false), (2, false), (3, false)]);
    agrees(&logs, &store, &world).await;
    for log in 0..LOGS {
        let segments = segments_of(&store, log).await;
        let claims = segments
            .iter()
            .filter(|segment| segment.begins == Begins::Claim);
        assert_eq!(claims.count(), 1);
    }
    change_all(&logs, &world).await;
    agrees(&logs, &store, &world).await;
}

/// A script with pages that end after their first row.
#[derive(Debug)]
struct ShortPages(Arc<dyn Faults>);

#[async_trait]
impl Faults for ShortPages {
    async fn at(&self, call: Call<'_>, step: At) -> Option<Fault> {
        self.0.at(call, step).await
    }

    fn page(&self, _: Call<'_>, _: usize) -> usize {
        1
    }
}

fn faults(
    short_pages: bool,
    script: impl Fn(Call<'_>, At) -> Turn + Send + Sync + 'static,
) -> Arc<dyn Faults> {
    let script = Arc::new(Script(script));
    if short_pages {
        Arc::new(ShortPages(script))
    } else {
        script
    }
}

#[tokio::test(start_paused = true)]
async fn a_tail_can_have_many_pages() {
    let store = InMemoryFastPathStore::default();
    let world = Mutex::default();
    let first = served(store.clone());
    fill(&first, &world).await;
    done(&first, &world, "a", Act::Change(LARGE)).await;
    done(&first, &world, "a", Act::Change(SMALL)).await;
    first.shut_down().await;
    for short_pages in [false, true] {
        let second = served(store.with_faults(faults(short_pages, |_, _| now(None))));
        second.ready().await.unwrap();
        assert_eq!(tables(&second), tables(&first));
        agrees(&second, &store, &world).await;
        second.shut_down().await;
    }
}

/// The server is gone while a large change is only partly in the log.
#[tokio::test(start_paused = true)]
async fn a_change_that_was_cut_is_gone_after_a_restart() {
    let store = InMemoryFastPathStore::default();
    let world = Arc::new(Mutex::default());
    let appends = Arc::new(AtomicUsize::new(0));
    let sent = appends.clone();
    // The start of the run is an append, and so is each part of the change. The last one never
    // comes.
    let faulty = store.with_faults(Arc::new(Script(move |call: Call<'_>, at| {
        let is_append = matches!((call, at), (Call::Append(_), At::Sent));
        if is_append && sent.fetch_add(1, Ordering::Relaxed) == 3 {
            return never();
        }
        now(None)
    })));
    let first = served(faulty);
    done(&first, &world, "a", Act::Start(SMALL)).await;
    let before = tables(&first);
    let (theirs, made) = (first.clone(), world.clone());
    let cut = tokio::spawn(async move { act(&theirs, &made, "a", Act::Change(LARGE)).await });
    turns().await;
    assert_eq!(appends.load(Ordering::Relaxed), 4);
    crash(&first);
    let answer = cut.await.unwrap().unwrap().1;
    assert!(matches!(answer, Err(WriteError::Stopped(_))), "{answer:?}");

    let log = log_for(NAMESPACE, "a");
    let rests = segments_of(&store, log).await.into_iter();
    assert!(rests.filter(|part| part.begins == Begins::Rest).count() > 10);
    let second = served(store.clone());
    second.ready().await.unwrap();
    assert_eq!(tables(&second), before);
    done(&second, &world, "a", Act::Change(SMALL)).await;
    agrees(&second, &store, &world).await;
    second.shut_down().await;
    // The part that goes nowhere stays in the log until the log is trimmed.
    let third = served(store.clone());
    third.ready().await.unwrap();
    assert_eq!(tables(&third), tables(&second));
}

/// Another server has the log for a moment, and trims it, while a start reads.
#[tokio::test(start_paused = true)]
async fn a_start_that_loses_a_log_while_it_reads_begins_again() {
    let store = InMemoryFastPathStore::default();
    let world = Arc::new(Mutex::<World>::default());
    let before = served(store.clone());
    fill(&before, &world).await;
    // So nobody needs anything of log 0 any more.
    let ids: Vec<_> = IDS
        .into_iter()
        .filter(|id| log_for(NAMESPACE, id) == 0)
        .collect();
    for id in &ids {
        done(&before, &world, id, Act::Change(LAST)).await;
        done(&before, &world, id, Act::Delete).await;
    }
    before.shut_down().await;
    let frame = world.lock().unwrap().create(ids[0], LAST, None).1;
    let theirs = frame.clone();
    let came = Arc::new(AtomicBool::new(false));
    let (clean, comes) = (store.clone(), came.clone());
    let faulty = store.with_faults(Arc::new(Script(move |call: Call<'_>, at| {
        let reads = matches!((call, at), (Call::Segments { log: 0, .. }, At::Sent));
        if !reads || comes.swap(true, Ordering::Relaxed) {
            return now(None);
        }
        let (clean, frame) = (clean.clone(), frame.clone());
        Box::pin(async move {
            let owner = Uuid::from_u128(9);
            let next = taken(&clean, 0, owner).await;
            append(&clean, owner, 0, frame_at(next, &frame), Some(next)).await;
            None
        })
    })));
    let logs = served(faulty);
    logs.ready().await.unwrap();
    assert!(came.load(Ordering::Relaxed));
    assert_eq!(segments_of(&store, 0).await[0].body, **theirs);
    agrees(&logs, &store, &world).await;
}

#[tokio::test(start_paused = true)]
async fn a_log_with_a_gap_stops_the_fast_path() {
    let store = InMemoryFastPathStore::default();
    let first = served(store.clone());
    fill(&first, &Mutex::default()).await;
    first.shut_down().await;
    // Also the one before the last, where the claim would go if the reading ended there.
    let segments = segments_of(&store, 1).await;
    let numbers = segments[..segments.len() - 1].iter();
    let numbers = numbers.map(|segment| segment.number);
    for (number, short_pages) in numbers.flat_map(|number| [(number, false), (number, true)]) {
        let foreign = Foreign {
            breaks: Some((1, number, Break::Missing)),
            ..Foreign::new(store.with_faults(faults(short_pages, |_, _| now(None))))
        };
        let second = logs_of(Arc::new(foreign), || true);
        second.open();
        let why = format!("segment {number} is missing");
        let diverged = WriteError::Stopped(StopReason::Diverged { log: 1, why });
        assert_eq!(second.ready().await, Err(diverged));
    }
}

/// The store itself can't make sense of a row. Asking again would never end.
#[tokio::test(start_paused = true)]
async fn a_segment_in_an_unknown_form_stops_the_fast_path() {
    let store = InMemoryFastPathStore::default();
    let first = served(store.clone());
    fill(&first, &Mutex::default()).await;
    first.shut_down().await;
    let foreign = Foreign {
        breaks: Some((2, 2, Break::UnknownForm)),
        ..Foreign::new(store)
    };
    let second = logs_of(Arc::new(foreign), || true);
    second.open();
    let begun = Instant::now();
    let answer = second.ready().await;
    assert_eq!(begun.elapsed(), Duration::ZERO);
    let Err(WriteError::Stopped(StopReason::Diverged { log: 2, why })) = answer else {
        panic!("{answer:?}");
    };
    assert!(
        why.starts_with("segment 2: a beginning has form 0x9, "),
        "{why}"
    );
}

/// Nobody can say what a log holds whose own row makes no sense. It wouldn't make more of it
/// the next time.
#[tokio::test(start_paused = true)]
async fn a_log_whose_row_can_not_be_read_stops_the_fast_path() {
    let impossible: fn() -> anyhow::Error = || {
        let error = u16::try_from(-1_i16).unwrap_err();
        anyhow::Error::from(error).context("format is -1 in a row of the fast path")
    };
    let unknown: fn() -> anyhow::Error = || {
        let (kind, found) = ("the row of a log", 9);
        UnknownStoredForm { kind, found }.into()
    };
    for (row, says) in [
        (impossible, "log 2: format is -1 in a row of the fast path"),
        (unknown, "log 2: the row of a log has form 0x9, "),
    ] {
        let store = InMemoryFastPathStore::default();
        let first = served(store.clone());
        fill(&first, &Mutex::default()).await;
        first.shut_down().await;
        let before = contents(&store).await;
        let foreign = Arc::new(Foreign {
            unreadable: Some(row),
            ..Foreign::new(store.clone())
        });
        let second = logs_of(foreign.clone(), || true);
        second.open();
        let begun = Instant::now();
        let answer = second.ready().await;
        assert_eq!(begun.elapsed(), Duration::ZERO);
        let Err(WriteError::Stopped(StopReason::UnreadableRow(why))) = answer else {
            panic!("{answer:?}");
        };
        assert!(why.starts_with(says), "{why}");
        turns().await;
        assert_eq!(foreign.writes.load(Ordering::Relaxed), 0);
        assert_eq!(contents(&store).await, before);
    }
}

/// The row of its log says nothing of the kind, but nobody can know what else is in this log.
#[tokio::test(start_paused = true)]
async fn a_claim_of_an_unknown_release_stops_the_fast_path() {
    for (format, of) in [(FORMAT + 1, u16::from(LOGS)), (FORMAT, 8)] {
        let store = InMemoryFastPathStore::default();
        for log in 0..LOGS {
            taken(&store, log, Uuid::from_u128(9)).await;
        }
        let owner = Uuid::from_u128(10);
        let next = taken(&store, 1, owner).await;
        let claim = Claim {
            owner,
            format,
            logs: of,
        };
        store.claim(1, owner, next, &claim.body()).await.unwrap();
        let logs = served(store);
        let reason = StopReason::UnknownFormat {
            log: 1,
            format,
            logs: of,
        };
        assert_eq!(logs.ready().await, Err(WriteError::Stopped(reason)));
    }
}

/// A server of a later release has the number that an append in doubt has, with a segment that
/// this release can't read. It isn't this server's, so the store needs to be asked only once.
#[tokio::test(start_paused = true)]
async fn a_segment_in_an_unknown_form_is_another_servers() {
    let store = InMemoryFastPathStore::default();
    let world = Mutex::default();
    let log = log_for(NAMESPACE, "a");
    let lost = store.with_faults(Arc::new(Script(|call: Call<'_>, at| {
        let is_append = matches!((call, at), (Call::Append(_), At::Written));
        now(is_append.then_some(Fault::NoAnswer))
    })));
    // The first segment of a new log is the claim.
    let foreign = Foreign {
        breaks: Some((log, 2, Break::UnknownForm)),
        ..Foreign::new(lost)
    };
    let logs = logs_of(Arc::new(foreign), || true);
    logs.open();
    logs.ready().await.unwrap();
    let answer = act(&logs, &world, "a", Act::Start(SMALL));
    let answer = timeout(PATIENCE, answer).await.expect("asked for ever");
    let reason = StopReason::Replaced { log, by: None };
    assert_eq!(answer.unwrap().1, Err(WriteError::Stopped(reason)));
}

const MIB: usize = 1024 * 1024;

/// The store takes so long for a page of 8 MiB that no attempt would ever end.
#[tokio::test(start_paused = true)]
async fn a_tail_is_read_over_a_slow_connection() {
    let store = InMemoryFastPathStore::default();
    let world = Mutex::default();
    let first = served(store.clone());
    done(&first, &world, "a", Act::Start(LARGE)).await;
    first.shut_down().await;
    let log = log_for(NAMESPACE, "a");
    // The slowest one takes 15 seconds for a single full segment, the next one 3.75 seconds, and
    // the last one that for four. Half a MiB is less than such a segment, so then only more time
    // helps: 20 seconds in the end.
    for (speed, expected) in [
        (MIB / 16, &[16, 8, 4, 2, 1, 1, 1][..]),
        (MIB / 4, &[16, 8, 4, 2, 2, 2]),
        (MIB, &[16, 8, 8, 8, 8, 8]),
    ] {
        let foreign = Arc::new(Foreign {
            speed,
            ..Foreign::new(store.clone())
        });
        let second = logs_of(foreign.clone(), || true);
        second.open();
        let opened = async { while second.ready().await == Err(WriteError::Opening) {} };
        let opened = timeout(Duration::from_secs(3_600), opened).await;
        opened.expect("read for ever");
        agrees(&second, &store, &world).await;
        let pages = foreign.pages_of(log).into_iter();
        let halves: Vec<usize> = pages.map(|bytes| bytes / (MIB / 2)).collect();
        assert_eq!(&halves[..expected.len()], expected);
        second.shut_down().await;
    }
}

/// Small pages are for a slow connection, and not for one that was gone for a moment.
#[tokio::test(start_paused = true)]
async fn pages_grow_again_when_they_come_quickly() {
    let store = InMemoryFastPathStore::default();
    let world = Mutex::default();
    let first = served(store.clone());
    done(&first, &world, "a", Act::Start(LARGE)).await;
    first.shut_down().await;
    let log = log_for(NAMESPACE, "a");
    let attempts = AtomicUsize::new(0);
    let faulty = store.with_faults(Arc::new(Script(move |call: Call<'_>, at| {
        let reads = matches!((call, at), (Call::Segments { log: of, .. }, At::Sent) if of == log);
        if reads && attempts.fetch_add(1, Ordering::Relaxed) < 3 {
            return never();
        }
        now(None)
    })));
    let foreign = Arc::new(Foreign::new(faulty));
    let second = logs_of(foreign.clone(), || true);
    second.open();
    while second.ready().await == Err(WriteError::Opening) {}
    agrees(&second, &store, &world).await;
    let expected = [8, 4, 2, 1, 2, 4, 8];
    assert_eq!(foreign.pages_of(log)[..7], expected.map(|size| size * MIB));
}

#[tokio::test(start_paused = true)]
async fn the_logs_are_opened_side_by_side() {
    let store = InMemoryFastPathStore::default();
    let world = Mutex::default();
    let first = served(store.clone());
    fill(&first, &world).await;
    first.shut_down().await;
    let gate = Arc::new(Semaphore::new(0));
    let waits = Arc::new(AtomicUsize::new(0));
    let (goes, waiting) = (gate.clone(), waits.clone());
    let faulty = store.with_faults(Arc::new(Script(move |call: Call<'_>, at| {
        if at != At::Sent || matches!(call, Call::Logs) {
            return now(None);
        }
        waiting.fetch_add(1, Ordering::Relaxed);
        let goes = goes.clone();
        Box::pin(async move {
            goes.acquire().await.unwrap().forget();
            None
        })
    })));
    let second = served(faulty);
    // Taking over, a page, the empty one after it, the claim and the active runs, each for all
    // four at the same time.
    for step in 1..=5 {
        turns().await;
        assert_eq!(waits.load(Ordering::Relaxed), 4 * step);
        gate.add_permits(4);
    }
    second.ready().await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn a_log_that_can_not_be_read_stops_the_fast_path_and_says_where() {
    let owner = Uuid::from_u128(9);
    let segment = |begins, body: &[u8]| Segment {
        number: 2,
        begins,
        body: body.to_vec(),
    };
    for (segment, why) in [
        (
            segment(Begins::Frame, &[1, 0, 0, 0, 99]),
            "segment 2: a record has form 99, and this release knows the forms up to 1",
        ),
        (segment(Begins::Frame, &[0, 0, 0, 0]), "segment 2: "),
        (
            segment(Begins::Claim, &[0; 19]),
            "segment 2: a claim has 19 bytes",
        ),
    ] {
        let store = InMemoryFastPathStore::default();
        for log in 0..LOGS {
            taken(&store, log, owner).await;
        }
        append(&store, owner, 3, segment, None).await;
        let logs = served(store);
        let Err(WriteError::Stopped(StopReason::Diverged { log: 3, why: said })) =
            logs.ready().await
        else {
            panic!("{:?}", logs.serving());
        };
        assert!(said.starts_with(why), "{said}");
    }
}

#[tokio::test(start_paused = true)]
async fn a_server_that_stops_does_not_wait_for_a_start_that_can_not_end() {
    let store = InMemoryFastPathStore::default();
    let logs = served(store.with_faults(Arc::new(Script(|_: Call<'_>, _| never()))));
    turns().await;
    let begun = Instant::now();
    logs.shut_down().await;
    assert_eq!(begun.elapsed(), Duration::ZERO);
    let stopped = WriteError::Stopped(StopReason::ShuttingDown);
    assert_eq!(logs.ready().await, Err(stopped));
    logs.open();
    assert_eq!(logs.serving(), Serving::Stopped(StopReason::ShuttingDown));
}

#[tokio::test(start_paused = true)]
async fn who_waits_for_a_workflow_id_is_refused_with_all_others() {
    let store = InMemoryFastPathStore::default();
    let down = Arc::new(AtomicBool::new(false));
    let is_down = down.clone();
    // The row of the ID can be read, so the start gets as far as its append.
    let faulty = store.with_faults(Arc::new(Script(move |call: Call<'_>, _| {
        let is_down = is_down.load(Ordering::Relaxed) && !matches!(call, Call::LastRuns(_));
        now(is_down.then_some(Fault::NoAnswer))
    })));
    let logs = served(faulty);
    logs.ready().await.unwrap();
    let log = log_for(NAMESPACE, "a");
    let id = id_hash(NAMESPACE, ARCHETYPE, "a");
    let before = logs.takes_again(log);
    down.store(true, Ordering::Relaxed);
    let world = Arc::new(Mutex::default());
    let (theirs, made) = (logs.clone(), world.clone());
    let in_doubt = tokio::spawn(async move { act(&theirs, &made, "a", Act::Start(SMALL)).await });
    turns().await;
    let begun = Instant::now();
    let waits = timeout(2 * PATIENCE, logs.lock(log, &[id])).await;
    let refused = waits.expect("nobody waits for ever").unwrap_err();
    assert!(matches!(refused, WriteError::AppendsFailing(_)));
    assert_eq!(begun.elapsed(), PATIENCE);
    // One that is free can be had, because a call may only want to look.
    let free = id_hash(NAMESPACE, ARCHETYPE, "another");
    logs.lock(log, &[free]).await.unwrap();
    let during = logs.takes_again(log);
    down.store(false, Ordering::Relaxed);
    assert_eq!(in_doubt.await.unwrap().unwrap().1, Ok(()));
    logs.lock(log, &[id]).await.unwrap();
    // Nobody has looked at the two so far. Whoever was refused goes on at once, and whatever comes
    // after that has nothing to go by.
    let begun = Instant::now();
    logs.pause(PATIENCE, before).await.unwrap();
    logs.pause(PATIENCE, during).await.unwrap();
    assert_eq!(begun.elapsed(), Duration::ZERO);
    let pause = logs.pause(PATIENCE, logs.takes_again(log));
    let (paused, changed) = tokio::join!(pause, act(&logs, &world, "a", Act::Change(SMALL)));
    assert_eq!((paused, changed.unwrap().1), (Ok(()), Ok(())));
    assert_eq!(begun.elapsed(), PATIENCE);
}

#[tokio::test(start_paused = true)]
async fn a_start_says_how_long_it_took_and_how_much_the_logs_hold() {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let _guard = metrics::set_default_local_recorder(&recorder);
    let store = InMemoryFastPathStore::default();
    let slow = store.with_faults(Arc::new(Script(|call: Call<'_>, at| {
        let millis = match (call, at) {
            (Call::TakeOver { .. }, At::Sent) => 30,
            (Call::Segments { log, .. }, At::Sent) => 100 * u64::from(log),
            _ => return now(None),
        };
        takes(Duration::from_millis(millis))
    })));
    served(slow).ready().await.unwrap();
    let mut found = Vec::new();
    for (key, _, _, value) in snapshotter.snapshot().into_vec() {
        let label = key.key().labels().next().unwrap();
        found.push((key.key().name().to_owned(), label.value().to_owned(), value));
    }
    found.sort_by(|a, b| (&a.0, &a.1).cmp(&(&b.0, &b.1)));
    let gauge = |name: &str, label: &str, value: f64| {
        let name = format!("tokeira_fastpath_{name}");
        (name, label.to_owned(), DebugValue::Gauge(value.into()))
    };
    let mut expected = vec![
        gauge("start_phase_seconds", "read_tails", 0.3),
        gauge("start_phase_seconds", "take_over", 0.03),
    ];
    let logs = ["0", "1", "2", "3"];
    expected.extend(logs.map(|log| gauge("log_tail_bytes", log, 20.0)));
    expected.extend(logs.map(|log| gauge("log_tail_segments", log, 1.0)));
    expected.sort_by(|a, b| (&a.0, &a.1).cmp(&(&b.0, &b.1)));
    assert_eq!(found, expected);
}

/// What is wrong with a segment.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Break {
    /// It isn't there.
    Missing,
    /// The store can't read its row.
    UnknownForm,
}

/// A store that isn't as this release leaves one, or that is far away. It counts what would
/// change something.
#[derive(Debug)]
struct Foreign {
    store: InMemoryFastPathStore,
    /// The version and the number of logs that each row has.
    says: [(u16, u16); LOGS as usize],
    /// Why the row of log 2 can't be read.
    unreadable: Option<fn() -> anyhow::Error>,
    /// A log, a segment of it and what is wrong with that.
    breaks: Option<(u8, u64, Break)>,
    /// How many bytes a second come from a log.
    speed: usize,
    /// Of which log each page was asked for, and how large it was to be.
    pages: Mutex<Vec<(u8, usize)>>,
    writes: AtomicU64,
}

impl Foreign {
    fn new(store: InMemoryFastPathStore) -> Self {
        Self {
            store,
            says: [(FORMAT, LOGS.into()); LOGS as usize],
            unreadable: None,
            breaks: None,
            speed: usize::MAX,
            pages: Mutex::default(),
            writes: AtomicU64::new(0),
        }
    }

    /// How large each page of `log` was to be.
    fn pages_of(&self, log: u8) -> Vec<usize> {
        let pages = self.pages.lock().unwrap();
        let pages = pages.iter().filter(|(of, _)| *of == log);
        pages.map(|(_, bytes)| *bytes).collect()
    }
}

#[async_trait]
impl FastPathStore for Foreign {
    async fn logs(&self) -> Result<Vec<LogRow>> {
        if let Some(why) = self.unreadable {
            return Err(why().context("log 2"));
        }
        let mut rows = self.store.logs().await?;
        for row in &mut rows {
            (row.format, row.logs) = self.says[usize::from(row.log)];
        }
        Ok(rows)
    }

    async fn take_over(&self, log: u8, owner: Uuid, previous: Option<Uuid>) -> Result<LogRow> {
        self.writes.fetch_add(1, Ordering::Relaxed);
        self.store.take_over(log, owner, previous).await
    }

    async fn claim(
        &self,
        log: u8,
        owner: Uuid,
        number: u64,
        claim: &[u8],
    ) -> Result<(), AppendError> {
        self.writes.fetch_add(1, Ordering::Relaxed);
        self.store.claim(log, owner, number, claim).await
    }

    async fn segments(&self, log: u8, mut from: u64, bytes: usize) -> Result<Vec<Segment>> {
        self.pages.lock().unwrap().push((log, bytes));
        let breaks = |number, what| self.breaks == Some((log, number, what));
        if breaks(from, Break::Missing) {
            from += 1;
        }
        let mut page = self.store.segments(log, from, bytes).await?;
        page.retain(|segment| !breaks(segment.number, Break::Missing));
        for Segment { number, .. } in &page {
            if breaks(*number, Break::UnknownForm) {
                let (kind, found) = ("a beginning", 9);
                let error = anyhow::Error::from(UnknownStoredForm { kind, found });
                return Err(error.context(format!("segment {number}")));
            }
        }
        let bytes: usize = page.iter().map(|segment| segment.body.len()).sum();
        takes(Duration::from_secs_f64(bytes as f64 / self.speed as f64)).await;
        Ok(page)
    }

    async fn append(&self, append: Append<'_>) -> Result<(), AppendError> {
        self.writes.fetch_add(1, Ordering::Relaxed);
        self.store.append(append).await
    }

    async fn last_runs(&self, ids: &[IdHash]) -> Result<Vec<Option<LastRunRow>>> {
        self.store.last_runs(ids).await
    }

    async fn run(&self, run: RunKey) -> Result<Option<StoredRunRow>> {
        self.store.run(run).await
    }

    async fn active_runs(
        &self,
        log: u8,
        after: Option<ActiveCursor>,
        limit: usize,
    ) -> Result<Vec<StoredRunRow>> {
        self.store.active_runs(log, after, limit).await
    }

    async fn runs_to_delete(
        &self,
        log: u8,
        until: OffsetDateTime,
        limit: usize,
    ) -> Result<Vec<FinishedRow>> {
        self.store.runs_to_delete(log, until, limit).await
    }

    async fn runs_of(&self, namespace: NamespaceId, limit: usize) -> Result<Vec<FinishedRow>> {
        self.store.runs_of(namespace, limit).await
    }

    async fn next_deletion(&self) -> Result<Option<OffsetDateTime>> {
        self.store.next_deletion().await
    }
}

/// Everything that the logs of a store say.
async fn contents(store: &InMemoryFastPathStore) -> (Vec<LogRow>, Vec<Vec<Segment>>) {
    let mut segments = Vec::new();
    for log in 0..LOGS {
        segments.push(segments_of(store, log).await);
    }
    (store.logs().await.unwrap(), segments)
}

proptest! {
    // Feature: fast-path, Property 21
    // For any version and number of logs in a store, the fast path serves it and reads all of
    // it, or changes nothing in it.
    #[test]
    fn a_store_is_served_as_a_whole_or_left_alone(
        says in prop::array::uniform4((
            prop_oneof![4 => Just(FORMAT), 1 => 0..=FORMAT + 2],
            prop_oneof![6 => Just(u16::from(LOGS)), 1 => 0..9_u16],
        )),
    ) {
        on_a_paused_clock(async {
            let store = InMemoryFastPathStore::default();
            let world = Mutex::default();
            let first = served(store.clone());
            fill(&first, &world).await;
            first.shut_down().await;
            let before = contents(&store).await;

            let foreign = Arc::new(Foreign { says, ..Foreign::new(store.clone()) });
            let second = logs_of(foreign.clone(), || true);
            second.open();
            let known = |(format, logs)| format <= FORMAT && logs == u16::from(LOGS);
            if says.into_iter().all(known) {
                second.ready().await.unwrap();
                assert_eq!(tables(&second), tables(&first));
                return;
            }
            let Err(WriteError::Stopped(reason)) = second.ready().await else {
                panic!("a store of another release is served");
            };
            let StopReason::UnknownFormat { log, format, logs } = reason else {
                panic!("{reason}");
            };
            assert_eq!(says[usize::from(log)], (format, logs));
            assert!(!known((format, logs)));
            turns().await;
            assert_eq!(foreign.writes.load(Ordering::Relaxed), 0);
            assert_eq!(contents(&store).await, before);
        });
    }
}
