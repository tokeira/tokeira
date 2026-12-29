use std::{
    collections::HashSet,
    sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    time::Duration,
};

use anyhow::Result;
use async_trait::async_trait;
use bytes::Bytes;
use metrics_util::debugging::{DebugValue, DebuggingRecorder};
use proptest::prelude::*;
use time::OffsetDateTime;
use tokeira_storage::fast_path::{
    ActiveCursor, Append, AppendError, Begins, Call, Fault, Faults, FinishedRow,
    InMemoryFastPathStore, LastRunRow, LogRow, Segment, Step as At, StoredRunRow, Trim,
};
use tokeira_types::{NamespaceId, RunKey};
use tokio::{sync::Semaphore, time::Instant};

use super::*;
use crate::{
    record::{Claim, log_for},
    residents::{Table, id_hash},
    testing::{
        ARCHETYPE, NAMESPACE, Script, State as RunState, Step, Turn, World, frames_of, never, now,
        segments_of, states_of, turns,
    },
    writer::Rows,
};

mod history;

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
    let id = id_hash(NAMESPACE, ARCHETYPE, workflow_id);
    let guard = logs.lock(log, &[id]).await.ok()?;
    let frame = {
        let table = logs.residents().table(log);
        let last = table.last_run(id);
        let state = last.and_then(|last| states_of(&table).remove(&last.run));
        let last = last.map(|last| (last.run, state.unwrap()));
        let runs = |state: &RunState| {
            let root = state.nodes[b"".as_slice()].metadata.lifecycle_state;
            !root.unwrap().is_closed()
        };
        let mut world = world.lock().unwrap();
        match (act, last) {
            (Act::Start(_), Some((_, state))) if runs(&state) => return None,
            (Act::Start(step), _) => world.create(workflow_id, step, false).1,
            (Act::Change(step), Some((run, state))) if runs(&state) => {
                world.change(run, &state, step)
            }
            (Act::Chain, Some((run, state))) if runs(&state) => {
                world.close_and_start(run, &state, false).1
            }
            (Act::Delete, Some((run, state))) if !runs(&state) => world.deleted(run),
            _ => return None,
        }
    };
    let entry = Entry {
        frame: frame.clone(),
        rows: Rows::None,
        guard: Some(guard),
    };
    Some((frame, logs.write(log, entry).await))
}

/// Workflow IDs of which each log has some.
const IDS: [&str; 12] = ["a", "b", "c", "d", "e", "f", "g", "h", "i", "j", "k", "l"];

fn served(store: InMemoryFastPathStore) -> Arc<Logs> {
    let logs = Logs::new(Arc::new(store), || true);
    logs.open();
    logs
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
    for task in &*logs.tasks() {
        task.abort();
    }
}

/// The tables of `logs`, without how much of the logs they come from.
fn tables(logs: &Logs) -> Vec<Table> {
    let table = |log| {
        let mut table = logs.residents().table(log).clone();
        table.tail = Default::default();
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
        assert_eq!(states_of(&logs.residents().table(log)), expected);
        let tail = logs.residents().table(log).tail;
        let bytes: usize = segments.iter().map(|segment| segment.body.len()).sum();
        assert_eq!(tail.segments, segments.len() as u64);
        assert_eq!(tail.bytes, bytes as u64);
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
    let logs = Logs::new(Arc::new(store.clone()), || true);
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
    tokio::time::sleep_until(back + PATIENCE).await;
    logs.ready().await.unwrap();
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
    let second = Logs::new(Arc::new(faulty), move || holds.load(Ordering::Relaxed));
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
        let other = Logs::new(Arc::new(store.clone()), || true);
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
        let slow = Logs::new(Arc::new(faulty), move || holds.load(Ordering::Relaxed));
        slow.open();
        let _ = slow.ready().await;
        if steps.load(Ordering::Relaxed) <= number {
            break;
        }

        for id in IDS {
            // It may have been told before that it can't have the logs.
            if let Some((_, answer)) = act(&slow, &world, id, Act::Change(SMALL)).await {
                let Err(WriteError::Stopped(StopReason::Replaced { by: Some(_), .. })) = answer
                else {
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
    // Two for the rows, and for each log three to take it over, three for the claim and two
    // for the page.
    assert_eq!(number, 2 + 4 * 8);
}

/// Whatever answer of the store is lost, a start comes to its end. Each name that it uses is in
/// a log once.
#[tokio::test(start_paused = true)]
async fn a_start_gets_over_each_answer_that_it_does_not_get() {
    for fault in [Some(Fault::NoAnswer), None] {
        for number in 0..34 {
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
                let owners: Vec<_> = claims
                    .map(|claim| Claim::read(&claim.body).unwrap())
                    .collect();
                assert_eq!(owners.len(), 2, "step {number}");
                assert_ne!(owners[0].owner, owners[1].owner);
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
    let late = Arc::new(Mutex::new(Vec::new()));
    let (clean, arrivals) = (store.clone(), late.clone());
    let faulty = store.with_faults(Arc::new(Script(move |call: Call<'_>, at| {
        let (Call::Claim { log, owner, number }, At::Sent) = (call, at) else {
            return now(None);
        };
        let mut arrivals = arrivals.lock().unwrap();
        if arrivals.len() == usize::from(LOGS) {
            return now(None);
        }
        // Log 0's arrives before the second attempt, and the others after it.
        let after = Duration::from_millis(5_010 + 100 * u64::from(log));
        let clean = clean.clone();
        arrivals.push(tokio::spawn(async move {
            sleep(after).await;
            let body = Claim::new(owner).body();
            (log, clean.claim(log, owner, number, &body).await)
        }));
        never()
    })));
    let logs = served(faulty);
    let _ = logs.ready().await;
    logs.ready().await.unwrap();
    let arrivals = mem::take(&mut *late.lock().unwrap());
    for arrival in arrivals {
        let (log, answer) = arrival.await.unwrap();
        assert_eq!(answer.is_ok(), log == 0);
    }
    agrees(&logs, &store, &world).await;
    for log in 0..LOGS {
        let segments = segments_of(&store, log).await;
        let claims = segments
            .iter()
            .filter(|segment| segment.begins == Begins::Claim);
        assert_eq!(claims.count(), 2);
    }
    change_all(&logs, &world).await;
    agrees(&logs, &store, &world).await;
}

/// Pages that end after their first row.
#[derive(Debug)]
struct ShortPages;

#[async_trait]
impl Faults for ShortPages {
    async fn at(&self, _: Call<'_>, _: At) -> Option<Fault> {
        None
    }

    fn page(&self, _: Call<'_>, _: usize) -> usize {
        1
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
    for second in [store.clone(), store.with_faults(Arc::new(ShortPages))] {
        let second = served(second);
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
    before.shut_down().await;
    let id = IDS.into_iter().find(|id| log_for(NAMESPACE, id) == 0);
    let frame = world.lock().unwrap().create(id.unwrap(), LAST, true).1;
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
            let previous = clean.logs().await.unwrap()[0].owner;
            let (_, next) = clean.take_over(0, owner, Some(previous)).await.unwrap();
            let segments = [Segment {
                number: next,
                begins: Begins::Frame,
                body: frame.to_vec(),
            }];
            // The log begins with the claim of the very first server.
            let trim = Trim {
                from: 1,
                first_segment: 2,
                running: 0,
                running_bytes: 0,
            };
            let append = Append {
                log: 0,
                owner,
                first: next,
                segments: &segments,
                stored: &[],
                parts: &[],
                deleted: &[],
                trim: Some(trim),
            };
            clean.append(append).await.unwrap();
            None
        })
    })));
    let logs = served(faulty);
    logs.ready().await.unwrap();
    assert!(came.load(Ordering::Relaxed));
    assert_eq!(segments_of(&store, 0).await[0].number, 2);
    agrees(&logs, &store, &world).await;
}

#[tokio::test(start_paused = true)]
async fn a_log_with_a_gap_stops_the_fast_path() {
    let store = InMemoryFastPathStore::default();
    let first = served(store.clone());
    fill(&first, &Mutex::default()).await;
    first.shut_down().await;
    let foreign = Foreign {
        hides: Some((1, 3)),
        ..Foreign::new(store)
    };
    let second = Logs::new(Arc::new(foreign), || true);
    second.open();
    let why = "segment 3 is missing".to_owned();
    let diverged = WriteError::Stopped(StopReason::Diverged { log: 1, why });
    assert_eq!(second.ready().await, Err(diverged));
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
    // Taking over, claiming and reading, each for all four at the same time.
    for step in 1..=3 {
        turns().await;
        assert_eq!(waits.load(Ordering::Relaxed), 4 * step);
        gate.add_permits(4);
    }
    second.ready().await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn a_log_that_can_not_be_read_stops_the_fast_path_and_says_where() {
    let owner = Uuid::from_u128(9);
    for (body, why) in [
        (
            vec![1, 0, 0, 0, 99],
            "segment 2: a record has form 99, and this release knows the forms up to 1",
        ),
        (vec![0, 0, 0, 0], "segment 2: "),
    ] {
        let store = InMemoryFastPathStore::default();
        let (_, first) = store.take_over(3, owner, None).await.unwrap();
        let claim = Claim::new(owner).body();
        store.claim(3, owner, first, &claim).await.unwrap();
        let segments = [Segment {
            number: first + 1,
            begins: Begins::Frame,
            body,
        }];
        let append = Append {
            log: 3,
            owner,
            first: first + 1,
            segments: &segments,
            stored: &[],
            parts: &[],
            deleted: &[],
            trim: None,
        };
        store.append(append).await.unwrap();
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
    let faulty = store.with_faults(Arc::new(Script(move |_: Call<'_>, _| {
        now(is_down.load(Ordering::Relaxed).then_some(Fault::NoAnswer))
    })));
    let logs = served(faulty);
    logs.ready().await.unwrap();
    let log = log_for(NAMESPACE, "a");
    let id = id_hash(NAMESPACE, ARCHETYPE, "a");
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
    down.store(false, Ordering::Relaxed);
    assert_eq!(in_doubt.await.unwrap().unwrap().1, Ok(()));
    logs.lock(log, &[id]).await.unwrap();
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
        Box::pin(async move {
            sleep(Duration::from_millis(millis)).await;
            None
        }) as Turn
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
        gauge("start_seconds", "read_tails", 0.3),
        gauge("start_seconds", "take_over", 0.03),
    ];
    let logs = ["0", "1", "2", "3"];
    expected.extend(logs.map(|log| gauge("tail_bytes", log, 20.0)));
    expected.extend(logs.map(|log| gauge("tail_segments", log, 1.0)));
    assert_eq!(found, expected);
}

/// A store that isn't as this release leaves one. It counts what would change something.
#[derive(Debug)]
struct Foreign {
    store: InMemoryFastPathStore,
    /// The version and the number of logs that each row has.
    says: [(u16, u16); LOGS as usize],
    /// A log, and a segment of it that isn't there.
    hides: Option<(u8, u64)>,
    writes: AtomicU64,
}

impl Foreign {
    fn new(store: InMemoryFastPathStore) -> Self {
        Self {
            store,
            says: [(FORMAT, LOGS.into()); LOGS as usize],
            hides: None,
            writes: AtomicU64::new(0),
        }
    }
}

#[async_trait]
impl FastPathStore for Foreign {
    async fn logs(&self) -> Result<Vec<LogRow>> {
        let mut rows = self.store.logs().await?;
        for row in &mut rows {
            (row.format, row.logs) = self.says[usize::from(row.log)];
        }
        Ok(rows)
    }

    async fn take_over(
        &self,
        log: u8,
        owner: Uuid,
        previous: Option<Uuid>,
    ) -> Result<(LogRow, u64)> {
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

    async fn segments(&self, log: u8, from: u64, bytes: usize) -> Result<Vec<Segment>> {
        let mut page = self.store.segments(log, from, bytes).await?;
        page.retain(|segment| self.hides != Some((log, segment.number)));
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

/// Run `test` on a paused clock.
fn on_a_paused_clock<T>(test: impl Future<Output = T>) -> T {
    let mut runtime = tokio::runtime::Builder::new_current_thread();
    let runtime = runtime.enable_time().start_paused(true).build().unwrap();
    runtime.block_on(test)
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
            let second = Logs::new(foreign.clone(), || true);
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
