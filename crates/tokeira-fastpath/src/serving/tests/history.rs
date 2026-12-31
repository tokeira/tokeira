//! Random histories of a store: clients change runs, the store fails, and one server follows
//! another.

use std::{
    collections::{HashMap, VecDeque},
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
use tokio::{task::JoinHandle, time::Instant};

use super::{
    Act, IDS, LAST, Logs, SMALL, Serving, StopReason, WriteError, act, agrees, crash, logs_of,
    served, tables,
};
use crate::{
    record::log_for,
    testing::{
        NAMESPACE, Script, Step, Turn, World, frames_of, never, on_a_paused_clock, pass,
        segments_of, states_of, turns,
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

fn events() -> impl Strategy<Value = Vec<Event>> {
    let large = Step {
        bytes: APPEND_BYTES + 1,
        closes: false,
    };
    let act = prop_oneof![
        60 => Just(Act::Change(SMALL)),
        1 => Just(Act::Change(large)),
        10 => Just(Act::Change(LAST)),
        10 => Just(Act::Chain),
        10 => Just(Act::Delete),
    ];
    let end = prop_oneof![Just(End::ShutDown), Just(End::Crash), Just(End::Overlap)];
    let event = prop_oneof![
        20 => (0..6_usize, act).prop_map(|(id, act)| Event::Ask(id, act)),
        3 => Just(Event::Answers),
        3 => (0..7_000_u64).prop_map(Event::Pause),
        1 => (0..20_000_u64).prop_map(Event::Outage),
        2 => end.prop_map(Event::Next),
    ];
    prop::collection::vec(event, 1..60)
}

fn troubles() -> impl Strategy<Value = Vec<Trouble>> {
    let trouble = prop_oneof![
        12 => Just(Trouble::None),
        3 => Just(Trouble::NoAnswer),
        1 => Just(Trouble::Refused),
        1 => Just(Trouble::Hangs),
    ];
    prop::collection::vec(trouble, 0..120)
}

type Asked = JoinHandle<Option<(Bytes, Result<(), WriteError>)>>;

struct History {
    store: InMemoryFastPathStore,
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
}

impl History {
    fn new(troubles: Vec<Trouble>) -> Self {
        Self {
            store: InMemoryFastPathStore::default(),
            world: Arc::default(),
            newest: Arc::default(),
            troubles: Arc::new(Mutex::new(troubles.into())),
            down_until: Arc::new(Mutex::new(Instant::now())),
            seen_early: Arc::default(),
            asked: Vec::new(),
            answers: Vec::new(),
        }
    }

    /// Start a server. At each step of each of its appends, its memory is looked at.
    fn server(&self) -> Arc<Logs> {
        let own = Arc::new(OnceLock::<Weak<Logs>>::new());
        let logs = own.clone();
        let (store, world) = (self.store.clone(), self.world.clone());
        let (troubles, seen_early) = (self.troubles.clone(), self.seen_early.clone());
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
            let (store, world) = (store.clone(), world.clone());
            let seen_early = seen_early.clone();
            Box::pin(async move {
                if let Some(((log, _), logs)) = place.zip(logs)
                    && !is_durable(&logs, log, &store, &world).await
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
        let server = logs_of(Arc::new(self.store.with_faults(Arc::new(script))), holds);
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
        agrees(logs, &self.store, &self.world).await;
    }

    /// Everybody was told the truth.
    ///
    /// Somebody who was refused can ask for the same again, and two deletions of a run have the
    /// same bytes. So each attempt counts by itself: the log has the bytes once for each that
    /// was told so, never for one that was refused, and perhaps for one who heard neither.
    async fn told_the_truth(&self) {
        let mut attempts = HashMap::<&Bytes, (usize, usize)>::new();
        for (frame, answer) in &self.answers {
            let (durable, unknown) = attempts.entry(frame).or_default();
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
            for frame in frames_of(&segments_of(&self.store, log).await) {
                *frames.entry(frame).or_default() += 1;
            }
        }
        for (frame, (durable, unknown)) in attempts {
            let times = frames.get(frame).copied().unwrap_or_default();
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
        assert_eq!(tables(&last), tables(&logs));
    }
}

/// Whether memory has what the log says up to some place, and nothing else. It is looked at
/// first, so that the log can only have more.
async fn is_durable(
    logs: &Logs,
    log: u8,
    store: &InMemoryFastPathStore,
    world: &Mutex<World>,
) -> bool {
    let seen = states_of(&logs.residents().table(log));
    let frames = frames_of(&segments_of(store, log).await);
    let world = world.lock().unwrap();
    // Usually it is the newest place, or the one before the append.
    (0..=frames.len())
        .rev()
        .any(|until| world.after(frames[..until].iter().cloned()) == seen)
}

proptest! {
    // Memory and log say the same after any history of changes, faults and restarts. What was
    // answered is there, what was refused isn't, and nothing is seen before it is durable.
    #[test]
    fn memory_and_log_say_the_same_after_any_history(
        events in events(),
        troubles in troubles(),
    ) {
        on_a_paused_clock(async { History::new(troubles).runs(events).await });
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
        [Event::Outage(6_000), Event::Pause(50)],
        ask(other, Act::Start(SMALL)),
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
