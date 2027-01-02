//! Random histories of a store: clients change runs, the store fails, and one server follows
//! another.

use std::{
    collections::{BTreeSet, HashMap, HashSet, VecDeque},
    sync::{
        Arc, Mutex, OnceLock, Weak,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use bytes::Bytes;
use proptest::prelude::*;
use tokeira_storage::fast_path::{
    APPEND_BYTES, Call, FastPathStore, Fault, InMemoryFastPathStore, LOGS, Step as At,
};
use tokeira_types::RunKey;
use tokio::{task::JoinHandle, time::Instant};

use super::{
    Act, IDS, LAST, Logs, SMALL, Serving, StopReason, WriteError, act, agrees, crash, logs_of,
    served, tables,
};
use crate::{
    keeper::Keeper,
    record::log_for,
    residents::{LastRun, Resident, Residents, Stage, Table, id_hash},
    testing::{
        Kept, NAMESPACE, Script, Step, Turn, World, bare, found_again, frames_of, namespace, never,
        on_a_paused_clock, pass, running, segments_of, states_of, turns,
    },
};

/// What happens next.
#[derive(Clone, Copy, Debug)]
enum Event {
    /// A client asks for something for one of the workflow IDs, or starts a run if that isn't
    /// possible. Nobody waits for the answer.
    Ask(usize, Act),
    /// Everybody gets an answer.
    Answers,
    /// So many milliseconds go by.
    Pause(u64),
    /// The store gives no answers for so many milliseconds.
    Outage(u64),
    /// The server ends in this way, and another one starts.
    Next(End),
    /// Everything is done that the runs of the server have left behind which have ended.
    Paid,
    /// So are their visibility records.
    Visible,
}

#[derive(Clone, Copy, Debug)]
enum End {
    /// It is told to stop.
    ShutDown,
    /// It is gone from one moment to the next.
    Crash,
    /// It still runs when the next one starts, and doesn't know of it.
    Overlap,
}

/// What a step of a call of the store comes to.
#[derive(Clone, Copy, Debug)]
enum Trouble {
    None,
    NoAnswer,
    Refused,
    /// The call never ends.
    Hangs,
}

/// This takes more than one append, and so does a copy of the run after it.
const LARGE: Step = Step {
    bytes: APPEND_BYTES + 1,
    closes: false,
};

fn event() -> impl Strategy<Value = Event> {
    let act = prop_oneof![
        60 => Just(Act::Change(SMALL)),
        1 => Just(Act::Change(LARGE)),
        10 => Just(Act::Change(LAST)),
        10 => Just(Act::Chain),
        10 => Just(Act::Delete),
    ];
    let end = prop_oneof![Just(End::ShutDown), Just(End::Crash), Just(End::Overlap)];
    prop_oneof![
        20 => (0..6_usize, act).prop_map(|(id, act)| Event::Ask(id, act)),
        3 => Just(Event::Answers),
        3 => (0..7_000_u64).prop_map(Event::Pause),
        1 => (0..20_000_u64).prop_map(Event::Outage),
        2 => end.prop_map(Event::Next),
    ]
}

/// What happens to runs that somebody copies and that can owe something when they have ended.
fn events_of_workflows() -> impl Strategy<Value = Vec<Event>> {
    // The copy that the first of these brings about is still on its way when the next one comes.
    let grows = (0..6_usize).prop_map(|id| {
        let steps = [LARGE, LARGE, SMALL, SMALL];
        steps.map(|step| Event::Ask(id, Act::Change(step))).to_vec()
    });
    // This one goes when its turn to be copied comes.
    let goes = (0..6_usize).prop_map(|id| {
        let acts = [Act::Change(LAST), Act::Delete, Act::Start(SMALL)];
        acts.map(|act| Event::Ask(id, act)).to_vec()
    });
    let events = prop_oneof![
        80 => event().prop_map(|event| vec![event]),
        8 => Just(vec![Event::Paid]),
        8 => Just(vec![Event::Visible]),
        // So many bytes take long.
        1 => grows,
        8 => goes,
    ];
    prop::collection::vec(events, 1..80).prop_map(|events| events.concat())
}

fn troubles() -> impl Strategy<Value = Vec<Trouble>> {
    let trouble = prop_oneof![
        12 => Just(Trouble::None),
        3 => Just(Trouble::NoAnswer),
        1 => Just(Trouble::Refused),
        1 => Just(Trouble::Hangs),
    ];
    // A start alone has some fifty steps.
    prop::collection::vec(trouble, 0..500)
}

type Asked = JoinHandle<Option<(Bytes, Result<(), WriteError>)>>;

struct History {
    store: InMemoryFastPathStore,
    kept: Kept,
    world: Arc<Mutex<World>>,
    /// The number of the newest server. It has the claim of the node, and no other has.
    newest: Arc<AtomicUsize>,
    /// What is still to come, for all servers together. After that the store works.
    troubles: Arc<Mutex<VecDeque<Trouble>>>,
    /// Until when the store gives no answers.
    down_until: Arc<Mutex<Instant>>,
    /// Whoever saw something in memory that the log didn't have. The one who sees it is in a
    /// task of the server, where a panic would only end the writer.
    seen_early: Arc<Mutex<Vec<String>>>,
    asked: Vec<Asked>,
    answers: Vec<(Bytes, Result<(), WriteError>)>,
    /// For how many bytes and segments a tail has room. `None` if nobody copies any run, and then
    /// nothing is trimmed that a run is in.
    bound: Option<(u64, u64)>,
    /// How many bytes the runs of a log may take that memory can do without.
    idle: usize,
    /// The runs that have left nothing to do, and those whose visibility records are written.
    paid: HashSet<RunKey>,
    visible: HashSet<RunKey>,
}

impl History {
    fn new(troubles: Vec<Trouble>) -> Self {
        Self {
            store: InMemoryFastPathStore::default(),
            kept: Kept::default(),
            world: Arc::default(),
            newest: Arc::default(),
            troubles: Arc::new(Mutex::new(troubles.into())),
            down_until: Arc::new(Mutex::new(Instant::now())),
            seen_early: Arc::default(),
            asked: Vec::new(),
            answers: Vec::new(),
            bound: None,
            idle: usize::MAX,
            paid: HashSet::new(),
            visible: HashSet::new(),
        }
    }

    /// One of workflows, with a keeper for tails that have room for so much. The runs of a log that
    /// memory can do without may take `idle` bytes.
    fn kept_short(troubles: Vec<Trouble>, bound: (u64, u64), idle: usize) -> Self {
        Self {
            world: Arc::new(Mutex::new(World::of_workflows(true))),
            bound: Some(bound),
            idle,
            ..Self::new(troubles)
        }
    }

    /// Start a server. At each step of each of its appends, its memory is looked at.
    fn server(&self) -> Arc<Logs> {
        let own = Arc::new(OnceLock::<Weak<Logs>>::new());
        let logs = own.clone();
        let (store, world) = (self.store.clone(), self.world.clone());
        let (troubles, seen_early) = (self.troubles.clone(), self.seen_early.clone());
        let kept = self.kept.clone();
        let down_until = self.down_until.clone();
        let script = Script(move |call: Call<'_>, at| {
            let place = match call {
                Call::Append(append) => Some((append.log, append.first)),
                _ => None,
            };
            let trouble = if Instant::now() < *down_until.lock().unwrap() {
                Some(Trouble::NoAnswer)
            } else {
                troubles.lock().unwrap().pop_front()
            };
            let logs = logs.get().and_then(Weak::upgrade);
            let (store, world, kept) = (store.clone(), world.clone(), kept.clone());
            let seen_early = seen_early.clone();
            Box::pin(async move {
                if place.is_some() && at == At::Sent {
                    // The answer never comes at once, and clients go on meanwhile.
                    turns().await;
                }
                if let Some(((log, _), logs)) = place.zip(logs)
                    && !is_durable(&logs, log, (&store, &kept), &world).await
                {
                    let seen = format!("log {log} while an append is at {at:?}");
                    seen_early.lock().unwrap().push(seen);
                }
                match trouble.unwrap_or(Trouble::None) {
                    Trouble::None => None,
                    Trouble::NoAnswer => Some(Fault::NoAnswer),
                    Trouble::Hangs => never().await,
                    Trouble::Refused => {
                        // A refusal is about the bytes. The store never refuses what it has
                        // written, however often that is sent.
                        let written = match place {
                            Some((log, first)) => {
                                let there = store.segments(log, first, 1).await.unwrap();
                                there.first().is_some_and(|there| there.number == first)
                            }
                            None => at == At::Written,
                        };
                        (!written).then_some(Fault::Refused)
                    }
                }
            }) as Turn
        });
        let number = self.newest.fetch_add(1, Ordering::Relaxed) + 1;
        let newest = self.newest.clone();
        let holds = move || newest.load(Ordering::Relaxed) == number;
        let faults = self.kept.beside(&self.store, Arc::new(script));
        let store = Arc::new(self.store.with_faults(faults));
        let server = match self.bound {
            None => logs_of(store, holds),
            Some((bytes, segments)) => {
                let keeper = Keeper::with_bound(bytes, segments);
                let residents = Residents::with_bound(self.idle);
                Logs::new(store, Arc::new(keeper), residents, holds)
            }
        };
        own.set(Arc::downgrade(&server)).unwrap();
        server.open();
        server
    }

    fn ask(&mut self, logs: &Arc<Logs>, id: usize, what: Act) {
        let (logs, world) = (logs.clone(), self.world.clone());
        let asked = async move {
            let answer = act(&logs, &world, IDS[id], what).await;
            if answer.is_some() {
                return answer;
            }
            act(&logs, &world, IDS[id], Act::Start(SMALL)).await
        };
        self.asked.push(tokio::spawn(asked));
    }

    async fn answers(&mut self) {
        for asked in self.asked.drain(..) {
            self.answers.extend(asked.await.unwrap());
        }
    }

    /// Give a server the time that it needs, and see that it has what the store has.
    async fn opened(&self, logs: &Logs) {
        while let Err(error) = logs.ready().await {
            assert_eq!(error, WriteError::Opening);
        }
        if self.bound.is_none() {
            agrees(logs, &self.store, &self.world).await;
            return;
        }
        // It may have begun to copy.
        self.rests(logs).await;
        let mut parts = BTreeSet::new();
        for log in 0..LOGS {
            let again = self.finds_everything(logs, log).await;
            for (run, resident) in again.runs() {
                parts.extend(resident.stored_parts().map(|part| (run, part)));
            }
        }
        assert_eq!(BTreeSet::from_iter(self.store.part_keys()), parts);
    }

    /// Wait until nothing of `logs` is on its way.
    async fn rests(&self, logs: &Logs) {
        logs.rests().await;
        for row in self.store.logs().await.unwrap() {
            let segments = segments_of(&self.store, row.log).await;
            let tail = logs.residents().table(row.log).tail.clone();
            let there = (row.first_segment, segments.len() as u64);
            assert_eq!((tail.first(), tail.segments()), there);
        }
    }

    /// Nothing of `log` is lost although its beginning is gone: every run is what a log would say
    /// that was never trimmed, in memory or in what a restart finds. Gives what it finds.
    async fn finds_everything(&self, logs: &Logs, log: u8) -> Table {
        let all = self.kept.segments(&self.store, log).await;
        for (number, segment) in (1..).zip(&all) {
            assert_eq!(segment.number, number, "log {log} had a gap");
        }
        let expected = self.world.lock().unwrap().after(frames_of(&all));
        let again = found_again(&self.store, log).await;
        let table = logs.residents().table(log).clone();
        assert!(table.has_idle());
        assert_eq!(table.reading(), 0, "a read has left its mark behind");
        for server in [&table, &again] {
            self.names_the_last_runs(server, log, &frames_of(&all))
                .await;
        }
        assert!(
            states_of(&again) == expected,
            "log {log} has lost something"
        );

        assert_eq!(table.tail.says(), again.tail.says());
        let runs = (table.tail.running(), table.tail.running_bytes());
        assert_eq!(runs, running(expected.values()));
        for (run, resident) in table.runs() {
            let again = again.get(run).expect("memory has a run that is gone");
            assert_eq!(resident.copy(), again.copy());
            assert_eq!(resident.loose_parts(), again.loose_parts());
        }
        let known = states_of(&table);
        for (run, state) in &expected {
            let Some(resident) = table.get(*run) else {
                let copy = again.get(*run).and_then(Resident::copy);
                assert!(copy.is_some_and(|copy| copy.finished), "{run:?} is lost");
                let owes = !self.paid.contains(run) || !self.visible.contains(run);
                assert!(!owes, "nobody knows what {run:?} owes");
                continue;
            };
            assert!(known.get(run) == Some(state), "{run:?} is another");
            if resident.stage() != &Stage::Running {
                assert!(resident.stage() == &Stage::Owing || self.paid.contains(run));
                assert!(resident.owes_visibility() || self.visible.contains(run));
            }
        }
        again
    }

    /// Whoever starts a workflow finds the last run of its ID, in `table` or in the ID's row. These
    /// two agree with `frames`, which are all that `log` has ever held.
    async fn names_the_last_runs(&self, table: &Table, log: u8, frames: &[Bytes]) {
        for id in IDS.iter().filter(|id| log_for(NAMESPACE, id) == log) {
            let (last_run, row, hash) = {
                let world = self.world.lock().unwrap();
                let last_run = world.last_runs(frames).get(id).copied();
                let row = world.last_run_rows(frames).get(id).copied();
                (last_run, row, id_hash(NAMESPACE, world.archetype, id))
            };
            let rows = self.store.last_runs(&[hash]).await.unwrap();
            let there = rows[0].as_ref().map(|row| row.run);
            // Memory can know the last run while the row is of an earlier one that should be gone,
            // and only the next server would find that.
            assert_eq!(there, row, "the row of {id:?}");
            let known = table.last_run(hash);
            let expected = last_run.map(|run| LastRun { run, row });
            match known {
                Some(_) => assert_eq!(known, expected, "{id:?} in memory"),
                None => assert_eq!(row, last_run, "nobody knows the last run of {id:?}"),
            }
        }
    }

    /// Say of each run of `logs` that has ended that nothing is left to do, or that its visibility
    /// record is written.
    fn settle(&mut self, logs: &Logs, what: Event) {
        for log in 0..LOGS {
            let mut table = logs.residents().table(log);
            let runs = table.runs();
            let runs = runs.filter(|(_, run)| match what {
                Event::Paid => run.stage() == &Stage::Owing,
                _ => run.owes_visibility(),
            });
            let runs: Vec<RunKey> = runs.map(|(run, _)| run).collect();
            for run in runs {
                if let Event::Paid = what {
                    table.settle(run);
                    self.paid.insert(run);
                } else {
                    table.visibility_written(run);
                    self.visible.insert(run);
                }
            }
        }
    }

    /// Everybody was told the truth.
    ///
    /// Somebody who was refused can ask for the same again, and two deletions of a run have the
    /// same bytes. So each attempt counts by itself: the log has the bytes once for each that
    /// was told so, never for one that was refused, and perhaps for one who heard neither.
    async fn told_the_truth(&self) {
        let mut attempts = HashMap::<Bytes, (usize, usize)>::new();
        for (frame, answer) in &self.answers {
            let (durable, unknown) = attempts.entry(bare(frame)).or_default();
            match answer {
                Ok(()) => *durable += 1,
                Err(WriteError::AppendsFailing(_) | WriteError::ChangeRefused(_)) => {}
                // Nobody could say what became of it.
                Err(WriteError::Stopped(reason)) => {
                    *unknown += 1;
                    if let StopReason::Diverged { why, .. } = reason {
                        assert_eq!(why, "its writer has ended", "only a crash is that");
                    }
                }
                Err(error) => panic!("nobody should hear that {error}"),
            }
        }
        let mut frames = HashMap::<Bytes, usize>::new();
        for log in 0..LOGS {
            for frame in frames_of(&self.kept.segments(&self.store, log).await) {
                *frames.entry(bare(&frame)).or_default() += 1;
            }
        }
        for (frame, (durable, unknown)) in attempts {
            let times = frames.get(&frame).copied().unwrap_or_default();
            assert!(times <= 1, "a change is in the log {times} times");
            assert!(
                (durable..=durable + unknown).contains(&times),
                "a change is in the log {times} times. {durable} were told that it is, and \
                 {unknown} that nobody knows"
            );
        }
        assert_eq!(*self.seen_early.lock().unwrap(), Vec::<String>::new());
    }

    /// Let all of `events` happen, one server after the other, and check what is left behind.
    async fn runs(&mut self, events: Vec<Event>) {
        let mut logs = self.server();
        for event in events {
            match event {
                Event::Ask(id, what) => self.ask(&logs, id, what),
                Event::Answers => self.answers().await,
                Event::Pause(millis) => pass(Duration::from_millis(millis)).await,
                Event::Outage(millis) => {
                    let until = Instant::now() + Duration::from_millis(millis);
                    *self.down_until.lock().unwrap() = until;
                }
                Event::Next(End::ShutDown) => {
                    logs.shut_down().await;
                    logs = self.server();
                }
                Event::Next(End::Crash) => {
                    crash(&logs);
                    // The next one begins once this one is really gone.
                    turns().await;
                    logs = self.server();
                }
                Event::Next(End::Overlap) => {
                    let next = self.server();
                    self.opened(&next).await;
                    assert_replaced(&logs);
                    logs = next;
                }
                Event::Paid | Event::Visible => self.settle(&logs, event),
            }
        }
        self.answers().await;
        self.told_the_truth().await;
        self.opened(&logs).await;
        logs.shut_down().await;

        let last = served(self.store.clone());
        self.opened(&last).await;
        for log in 0..LOGS {
            last.residents().table(log).has_found_all_that_is_owed();
        }
        if self.bound.is_none() {
            assert_eq!(tables(&last), tables(&logs));
        }
    }
}

/// Whether memory has what the log says up to some place, and nothing else. It is looked at
/// first, so that the log can only have more. A run that memory doesn't have has to be stored.
async fn is_durable(
    logs: &Logs,
    log: u8,
    (store, kept): (&InMemoryFastPathStore, &Kept),
    world: &Mutex<World>,
) -> bool {
    let seen = states_of(&logs.residents().table(log));
    let frames = frames_of(&kept.segments(store, log).await);
    let stored = store.runs_of(namespace(), usize::MAX).await.unwrap();
    let stored: HashSet<RunKey> = stored.into_iter().map(|row| row.run).collect();
    let world = world.lock().unwrap();
    // Usually it is the newest place, or the one before the append.
    (0..=frames.len()).rev().any(|until| {
        let mut all = world.after(frames[..until].iter().cloned());
        all.retain(|run, _| seen.contains_key(run) || !stored.contains(run));
        all == seen
    })
}

proptest! {
    // Memory and log say the same after any history of changes, faults and restarts. What was
    // answered is there, what was refused isn't, and nothing is seen before it is durable.
    #[test]
    fn memory_and_log_say_the_same_after_any_history(
        events in prop::collection::vec(event(), 1..60),
        troubles in troubles(),
    ) {
        on_a_paused_clock(async { History::new(troubles).runs(events).await });
    }

    // Feature: fast-path, Property 3: a store whose logs lose their beginnings is, for everybody
    // who asks and after each restart, the same as one whose logs keep everything.
    #[test]
    fn trimming_changes_nothing(
        events in events_of_workflows(),
        troubles in troubles(),
        bound in prop_oneof![
            3 => (100..3_000_u64, prop_oneof![1..12_u64, Just(1_000)]),
            1 => (3_000..30_000_u64, 1..12_u64),
            // No change has to wait here, so a run goes on while a large copy of it is written.
            2 => (Just(16 * 1024 * 1024), 1..12_u64),
        ],
        // For no run, for a few of them, and for all.
        idle in prop_oneof![2 => Just(0), 1 => 0..40_000_usize, 1 => Just(usize::MAX)],
    ) {
        let mut history = History::kept_short(troubles, bound, idle);
        on_a_paused_clock(async { history.runs(events).await });
    }
}

/// The deletion waits behind an append that the store doesn't answer, and is refused after five
/// seconds. The second attempt has the same bytes and works.
#[tokio::test(start_paused = true)]
async fn a_deletion_that_was_refused_can_be_asked_for_again() {
    let log = log_for(NAMESPACE, IDS[0]);
    let mut others = 1..IDS.len();
    let other = others.find(|id| log_for(NAMESPACE, IDS[*id]) == log);
    let other = other.expect("the log has more than one of the workflow IDs");
    let mut history = History::new(Vec::new());
    let ask = |id, what| [Event::Ask(id, what), Event::Pause(50)];
    let events = [
        ask(0, Act::Start(SMALL)),
        ask(0, Act::Change(LAST)),
        ask(other, Act::Start(SMALL)),
        [Event::Outage(6_000), Event::Pause(50)],
        ask(other, Act::Change(SMALL)),
        ask(0, Act::Delete),
        [Event::Answers, Event::Pause(50)],
        ask(0, Act::Delete),
    ];
    history.runs(events.concat()).await;
    let [.., (first, refused), (second, works)] = history.answers.as_slice() else {
        panic!("both have an answer");
    };
    assert_eq!(first, second);
    assert!(matches!(refused, Err(WriteError::AppendsFailing(_))));
    assert_eq!(*works, Ok(()));
}

/// A server that has been replaced may not have noticed, but has found nothing wrong with its
/// own state.
fn assert_replaced(logs: &Logs) {
    let serving = logs.serving();
    assert!(
        !matches!(serving, Serving::Stopped(StopReason::Diverged { .. })),
        "{serving:?}"
    );
}
