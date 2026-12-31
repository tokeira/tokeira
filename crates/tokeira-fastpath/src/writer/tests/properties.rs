//! What holds for any mix of changes, any pattern of failures and any speed of the store.

use std::sync::OnceLock;

use proptest::prelude::*;

use super::{
    copies::{ROW, copy_of},
    slow::crosses,
    *,
};
use crate::testing::{on_a_paused_clock, takes};

const KIB: usize = 1024;
const MIB: usize = 1024 * KIB;

fn step(bytes: usize) -> Step {
    Step {
        bytes,
        closes: false,
    }
}

/// A change that somebody wants to make.
#[derive(Clone, Copy, Debug)]
struct Wish {
    bytes: usize,
    /// The store refuses it. If it is too large for one append, it refuses the one with this
    /// number.
    refused: Option<usize>,
}

/// The changes of each workflow. The limits for the growth of a run allow one of about 12 MiB.
fn wishes() -> impl Strategy<Value = Vec<Vec<Wish>>> {
    let bytes = prop_oneof![
        40 => 0..2_000_usize,
        3 => MIB / 4..3 * MIB,
        1 => 7 * MIB..=12 * MIB,
    ];
    let refused = prop::option::weighted(0.2, 0..2_usize);
    let wish = (bytes, refused).prop_map(|(bytes, refused)| Wish { bytes, refused });
    prop::collection::vec(prop::collection::vec(wish, 1..10), 1..6)
}

/// The changes in the order in which the writer got them, and which of them it refuses.
type AllSent = Arc<Mutex<Vec<(Bytes, Option<usize>)>>>;

/// Whether an append of `segments` has a change that the store refuses.
fn has_a_bad_one(sent: &[(Bytes, Option<usize>)], segments: &[Segment]) -> bool {
    let bodies = segments.iter().map(|segment| segment.body.as_slice());
    let bytes = bodies.collect::<Vec<_>>().concat();
    let whole = match segments[0].begins {
        Begins::Rest => Vec::new(),
        _ => frames_of(segments),
    };
    let bad = sent
        .iter()
        .filter_map(|(frame, piece)| Some((frame, (*piece)?)));
    bad.into_iter().any(|(frame, piece)| match frame.len() {
        ..=APPEND_BYTES => whole.contains(frame),
        _ => frame.chunks(APPEND_BYTES).nth(piece) == Some(&bytes),
    })
}

/// Those who make changes at the same time, each of a workflow of its own.
struct Clients {
    world: Mutex<World>,
    queue: Queue,
    residents: Arc<Residents>,
    sent: AllSent,
}

impl Clients {
    fn now(&self, run: RunKey) -> RunState {
        let table = self.residents.table(LOG);
        let it = table.get(run).expect("its last change is applied");
        RunState {
            version: it.version(),
            nodes: it.nodes().clone(),
        }
    }

    /// Make each of the changes once the one before it is answered.
    async fn make(self: Arc<Self>, workflow_id: String, wishes: Vec<Wish>) {
        let mut runs: Option<RunKey> = None;
        for wish in wishes {
            let before = runs.map(|run| self.now(run));
            let (run, frame) = {
                let mut world = self.world.lock().unwrap();
                match runs.zip(before.as_ref()) {
                    None => world.create(&workflow_id, step(wish.bytes), None),
                    Some((run, before)) => (run, world.change(run, before, step(wish.bytes))),
                }
            };
            let bytes = Bytes::clone(&frame);
            self.sent.lock().unwrap().push((bytes, wish.refused));
            let answer = self.queue.write(entry(frame)).await;
            if wish.refused.is_some() {
                let is_refused = matches!(answer, Err(WriteError::ChangeRefused(_)));
                assert!(is_refused, "{answer:?}");
                continue;
            }
            assert_eq!(answer, Ok(()));
            let version = before.map_or(0, |before| before.version);
            assert_eq!(self.now(run).version, version + 1);
            runs = Some(run);
        }
    }
}

/// What becomes of a call of the store.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Fate {
    /// It doesn't get there, and the writer hears that at once.
    Lost,
    /// The store does it, and the writer hears only that the connection is gone.
    Unheard,
    /// It doesn't get there, and nobody says so.
    Hangs,
    /// The store does it, and nobody says so.
    HangsWhenDone,
    /// An append that gets there when the writer sends the next one.
    ComesLate,
}

/// What becomes of an append, and of each attempt to find out about it. The writer always asks
/// after an append that has failed, until it gets an answer.
type Fates = (Fate, Vec<Fate>);

fn fates() -> impl Strategy<Value = Vec<Fates>> {
    let fate = |late| {
        prop_oneof![
            8 => Just(Fate::Lost),
            1 => Just(Fate::Unheard),
            2 => Just(Fate::Hangs),
            1 => Just(Fate::HangsWhenDone),
            late => Just(Fate::ComesLate),
        ]
    };
    let reads = prop_oneof![
        3 => Just(Vec::new()),
        1 => prop::collection::vec(fate(0), 1..4),
    ];
    let all = prop::collection::vec((fate(1), reads), 0..20);
    all.prop_map(|mut all: Vec<Fates>| {
        for index in 1..all.len() {
            // The store doesn't do an append after which a late one gets there first.
            if all[index - 1].0 == Fate::ComesLate
                && matches!(all[index].0, Fate::Unheard | Fate::HangsWhenDone)
            {
                all[index].0 = Fate::Lost;
            }
        }
        all
    })
}

/// The calls of the store, for appends and to find out what became of them.
#[derive(Clone, Default)]
struct Calls(Arc<Mutex<Vec<Called>>>);

#[derive(Clone, Copy, Debug)]
struct Called {
    is_append: bool,
    /// The number of its first segment. All that is done for one append has the same one.
    first: u64,
    sent: Instant,
    /// What went wrong, once it has.
    fate: Option<Fate>,
    /// When the writer had an answer, or gave it up.
    ended: Instant,
}

/// Says when the last call has ended, because the writer has no use for its future any more.
struct Ends(Calls);

impl Drop for Ends {
    fn drop(&mut self) {
        if let Ok(mut calls) = self.0.0.lock()
            && let Some(last) = calls.last_mut()
        {
            last.ended = Instant::now();
        }
    }
}

impl Calls {
    /// A script in which the calls have these fates, one after the other. Once there are no more
    /// of them, the store works.
    fn script(
        &self,
        fates: Vec<Fates>,
        clean: InMemoryFastPathStore,
    ) -> impl Fn(Call<'_>, At) -> Turn + Send + Sync + 'static {
        let (calls, fate) = (self.clone(), Mutex::new(None));
        let (fates, reads) = (Mutex::new(fates.into_iter()), Mutex::new(Vec::new()));
        let late = Mutex::new(None::<Attempt>);
        move |call, at| {
            // A call can fail before the store has done it, and after that.
            let (is_append, first, done) = match call {
                Call::Append(append) => (true, append.first, At::Written),
                Call::Segments { from, .. } => (false, from, At::Read),
                _ => return now(None),
            };
            let mut fate = fate.lock().unwrap();
            let mut arrives = None;
            if at == At::Sent {
                let (sent, ended) = (Instant::now(), Instant::now());
                calls.0.lock().unwrap().push(Called {
                    is_append,
                    first,
                    sent,
                    fate: None,
                    ended,
                });
                let mut reads = reads.lock().unwrap();
                *fate = match is_append {
                    true => fates.lock().unwrap().next().map(|(fate, next)| {
                        *reads = next;
                        reads.reverse();
                        fate
                    }),
                    false => reads.pop(),
                };
                if let Call::Append(append) = call {
                    let mut late = late.lock().unwrap();
                    arrives = late.take();
                    *late = (*fate == Some(Fate::ComesLate)).then(|| Attempt::of(append));
                }
            }
            let (fate, ends, clean) = (*fate, Ends(calls.clone()), clean.clone());
            let calls = calls.clone();
            Box::pin(async move {
                let _ends = ends;
                if let Some(late) = arrives {
                    // If another attempt was there before it, the store doesn't take it.
                    let _ = late.arrive(&clean).await;
                }
                let fate = fate?;
                let step = match fate {
                    Fate::Lost | Fate::Hangs | Fate::ComesLate => At::Sent,
                    Fate::Unheard | Fate::HangsWhenDone => done,
                };
                if at != step {
                    return None;
                }
                calls.0.lock().unwrap().last_mut().unwrap().fate = Some(fate);
                match fate {
                    Fate::Lost | Fate::Unheard => Some(Fault::NoAnswer),
                    Fate::Hangs | Fate::ComesLate | Fate::HangsWhenDone => never().await,
                }
            })
        }
    }

    /// What has gone wrong until now.
    fn fates(&self) -> Vec<Fates> {
        let calls = self.0.lock().unwrap();
        let mut fates = Vec::<Fates>::new();
        for (call, fate) in calls.iter().filter_map(|call| Some((call, call.fate?))) {
            match call.is_append {
                true => fates.push((fate, Vec::new())),
                false => fates.last_mut().unwrap().1.push(fate),
            }
        }
        fates
    }

    /// What was done for each append.
    fn efforts(&self) -> Vec<Vec<Called>> {
        let calls = self.0.lock().unwrap();
        let efforts = calls.chunk_by(|call, next| call.first == next.first);
        efforts.map(<[Called]>::to_vec).collect()
    }
}

/// A change with its answer.
struct Answered {
    frame: Bytes,
    arrived: Instant,
    at: Instant,
    answer: Result<(), WriteError>,
}

/// A client who begins a workflow.
fn begins(bench: &mut Bench, workflow_id: &str) -> JoinHandle<Answered> {
    let (_, frame) = bench.world.create(workflow_id, SMALL, None);
    let queue = bench.queue.clone();
    tokio::spawn(async move {
        let (arrived, bytes) = (Instant::now(), Bytes::clone(&frame));
        let answer = queue.write(entry(frame)).await;
        Answered {
            frame: bytes,
            arrived,
            at: Instant::now(),
            answer,
        }
    })
}

impl Answered {
    /// Whether it was right to refuse it, or to take it, if `efforts` is what the writer did.
    fn is_right(&self, efforts: &[Vec<Called>]) -> bool {
        let mut efforts = efforts
            .iter()
            .map(|calls| (calls[0].sent + PATIENCE, calls[calls.len() - 1].ended));
        match &self.answer {
            // It came before the append had failed for five seconds, or for that one.
            Ok(()) => !efforts.any(|(refuses, ends)| (refuses..ends).contains(&self.arrived)),
            // It was refused as soon as five seconds were over, or at once if they were.
            Err(WriteError::AppendsFailing(_)) => efforts
                .any(|(refuses, ends)| self.at == self.arrived.max(refuses) && self.at <= ends),
            Err(_) => false,
        }
    }
}

/// Copies the runs that it is told to, until memory knows of their copies.
#[derive(Debug, Default)]
struct Copies(Mutex<Vec<RunKey>>);

impl CopySource for Copies {
    fn copies(&self, log: u8, residents: &Residents, _: Room) -> Vec<RunCopy> {
        let table = residents.table(log);
        let mut wanted = self.0.lock().unwrap();
        wanted.retain(|run| table.get(*run).is_some_and(|run| run.copy().is_none()));
        let copies = wanted.iter().map(|run| copy_of(&table, *run, ROW));
        copies.collect()
    }

    fn refused(&self, _: u8, runs: &[RunKey], why: &AppendError) {
        panic!("{runs:?}: {why}");
    }
}

/// What a slow store has to take: how many KiB get through in a second, the changes that go
/// together, and the runs that are to be copied, both with their bytes.
///
/// The slowest one can take a full append in the most time that a call gets.
fn loads() -> impl Strategy<Value = (usize, Vec<usize>, Vec<usize>)> {
    let slowest = (APPEND_BYTES / KIB).div_ceil(MOST_PATIENCE.as_secs() as usize);
    let speed = prop_oneof![slowest..400, 400..20_000_usize];
    let changes = prop_oneof![
        4 => prop::collection::vec(0..4 * MIB / 3, 1..6),
        1 => (7 * MIB..=12 * MIB).prop_map(|bytes| vec![bytes]),
    ];
    let copied = prop::collection::vec(0..850 * KIB, 0..9);
    (speed, changes, copied)
}

/// Whoever is still at it then waits for ever.
const LONG: Duration = Duration::from_secs(24 * 3600);

proptest! {
    #![proptest_config(ProptestConfig::with_cases(100))]

    // Feature: fast-path, Property 11: every change that the store doesn't refuse for its content
    // is durable once and in order, and only the others get an error.
    #[test]
    fn a_change_is_durable_once_and_in_order_or_it_is_refused(wishes in wishes()) {
        on_a_paused_clock(async {
            let sent = AllSent::default();
            let bad = sent.clone();
            let mut bench = Bench::new(move |call: Call<'_>, at| match (call, at) {
                // So the others find an append under way, and go together.
                (Call::Append(_), At::Sent) => takes(ms(5)),
                (Call::Append(append), At::Read) => {
                    let is_bad = has_a_bad_one(&bad.lock().unwrap(), append.segments);
                    now(is_bad.then_some(Fault::Refused))
                }
                _ => now(None),
            })
            .await;
            let clients = Arc::new(Clients {
                world: Mutex::default(),
                queue: bench.queue.clone(),
                residents: bench.residents.clone(),
                sent: sent.clone(),
            });
            let mut all = Vec::new();
            for (index, wishes) in wishes.into_iter().enumerate() {
                all.push(tokio::spawn(clients.clone().make(index.to_string(), wishes)));
            }
            for client in all {
                client.await.unwrap();
            }

            bench.world = mem::take(&mut *clients.world.lock().unwrap());
            let sent = mem::take(&mut *sent.lock().unwrap());
            let good = sent.into_iter().filter(|(_, refused)| refused.is_none());
            let good: Vec<Bytes> = good.map(|(frame, _)| frame).collect();
            // They are too large to be shown.
            assert!(bench.frames().await == good, "the log has something else");
            bench.agrees().await;
        });
    }

    // Feature: fast-path, Property 12: whatever fails, the pauses between attempts grow up to five
    // seconds, whoever comes after five seconds of failure is refused at once, no change is there
    // twice, and the first append that works ends all of it.
    #[test]
    fn an_outage_ends_with_the_first_append_that_works(
        fates in fates(),
        arrivals in prop::collection::vec(0..4_000_u64, 1..30),
    ) {
        on_a_paused_clock(async {
            let (calls, store) = (Calls::default(), InMemoryFastPathStore::default());
            let script = calls.script(fates.clone(), store.clone());
            let faulty = store.with_faults(Arc::new(Script(script)));
            let mut bench = Bench::with(store, faulty).await;
            let whole = async {
                let (mut clients, mut answered) = (Vec::new(), Vec::new());
                for (index, pause) in arrivals.iter().enumerate() {
                    clients.push(begins(&mut bench, &index.to_string()));
                    sleep(ms(*pause)).await;
                }
                for client in clients {
                    answered.push(client.await.unwrap());
                }
                // Others come until everything has gone wrong that is to, and one of them finds a
                // store that works.
                loop {
                    let works = calls.fates() == fates;
                    let workflow_id = format!("late {}", answered.len());
                    let late = begins(&mut bench, &workflow_id).await.unwrap();
                    let is_over = works && late.answer.is_ok();
                    answered.push(late);
                    if is_over {
                        break answered;
                    }
                    sleep(ms(1_000)).await;
                }
            };
            let mut answered = timeout(LONG, whole).await.expect("it never ends");
            let last = begins(&mut bench, "last").await.unwrap();
            assert_eq!((last.answer.clone(), last.at), (Ok(()), last.arrived));
            answered.push(last);

            let efforts = calls.efforts();
            for it in &answered {
                let (after, answer) = (it.at - it.arrived, &it.answer);
                assert!(it.is_right(&efforts), "{answer:?} after {after:?}: {efforts:#?}");
            }
            let good = answered.into_iter().filter(|it| it.answer.is_ok());
            let good: Vec<_> = good.map(|it| it.frame).collect();
            assert_eq!(bench.frames().await, good);
            bench.agrees().await;

            for effort in &efforts {
                let mut pause = FIRST_PAUSE;
                for (call, next) in effort.iter().zip(&effort[1..]) {
                    let pauses = next.sent - call.ended;
                    if call.is_append {
                        // It looks at once whether the store has got it.
                        assert_eq!(pauses, Duration::ZERO, "{effort:#?}");
                    } else {
                        assert_eq!(pauses, pause, "{effort:#?}");
                        pause = (2 * pause).min(PATIENCE);
                    }
                }
            }
        });
    }

    // Feature: fast-path, Property 12: a store that is too slow for a large append takes it all
    // the same, and what goes in pieces counts together.
    #[test]
    fn a_slow_store_takes_any_append((speed, changes, copied) in loads()) {
        on_a_paused_clock(async {
            let line = Arc::new(AtomicUsize::new(usize::MAX));
            // Memory, and how many runs it has before and after.
            let counts = Arc::new(OnceLock::<(Arc<Residents>, [usize; 2])>::new());
            let (store, copies) = (InMemoryFastPathStore::default(), Arc::<Copies>::default());
            let (now_takes, seen) = (line.clone(), counts.clone());
            let faulty = store.with_faults(Arc::new(Script(move |call: Call<'_>, at| {
                let (Call::Append(append), At::Sent) = (call, at) else {
                    return now(None);
                };
                if let Some((residents, counts)) = seen.get() {
                    let runs = residents.table(LOG).runs().count();
                    assert!(counts.contains(&runs), "it has {runs} runs, not {counts:?}");
                }
                crosses(append, now_takes.load(Ordering::Relaxed))
            })));
            let mut bench = Bench::copying(store, faulty, copies.clone(), Table::default()).await;
            let mut runs = Vec::new();
            for (index, bytes) in copied.into_iter().enumerate() {
                let (run, sent) = bench.create(&format!("copied {index}"), step(bytes)).await;
                assert_eq!(sent.await.unwrap(), Ok(()));
                runs.push(run);
            }

            line.store(speed, Ordering::Relaxed);
            *copies.0.lock().unwrap() = runs.clone();
            let counted = [runs.len(), runs.len() + changes.len()];
            counts.set((bench.residents.clone(), counted)).unwrap();
            let (mut frames, mut sent) = (bench.frames().await, Vec::new());
            for (index, bytes) in changes.into_iter().enumerate() {
                let (_, frame) = bench.world.create(&format!("new {index}"), step(bytes), None);
                frames.push(Bytes::clone(&frame));
                let queue = bench.queue.clone();
                // All of them are there before the writer has a turn.
                sent.push(tokio::spawn(async move { queue.write(entry(frame)).await }));
            }
            let whole = async {
                for sent in sent {
                    assert_eq!(sent.await.unwrap(), Ok(()));
                }
                let has_copy = |run: &RunKey| {
                    let table = bench.residents.table(LOG);
                    table.get(*run).is_some_and(|run| run.copy().is_some())
                };
                while !runs.iter().all(has_copy) {
                    sleep(ms(1_000)).await;
                }
            };
            timeout(LONG, whole).await.expect("it never gets through");
            let mut log = bench.frames().await;
            log.retain(|frame| matches!(Record::read(frame), Ok(Record::Create(_))));
            // They are too large to be shown.
            assert!(log == frames, "the log has something else");
            assert_eq!(bench.residents.table(LOG).runs().count(), counted[1]);
            bench.agrees().await;
        });
    }
}
