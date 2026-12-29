//! Two servers on one store, where the second takes the log over from the first.
//!
//! The futures of the two are polled by hand. Each waits once at every step of every call, and
//! the case says who goes on. A server that isn't polled for a while is one that sleeps, at
//! whatever step it had come to. The store in memory gives each write a snapshot and a commit,
//! with DSQL's rule for conflicts, so everything between the two can happen here too.

use std::{
    collections::BTreeMap,
    pin::pin,
    sync::Arc,
    task::{Context, Poll, Waker},
};

use super::*;

const LOG: u8 = 0;
const NAMESPACE: NamespaceId = NamespaceId(Uuid::from_u128(7));

/// The servers meet on a few runs of fewer workflow IDs.
const RUNS: u8 = 6;
const IDS: u8 = 3;

fn run_key(run: u8) -> RunKey {
    RunKey(Uuid::from_u128(100 + u128::from(run)))
}

fn id_of(run: u8) -> IdHash {
    IdHash(Uuid::from_u128(200 + u128::from(run % IDS)))
}

/// What one append does. What it can't do, it leaves out.
#[derive(Clone, Debug)]
struct Work {
    changes: Vec<Change>,
    segments: u64,
    /// How many of the log's segments stay, if it trims.
    keeps: Option<u64>,
}

#[derive(Clone, Copy, Debug)]
struct Change {
    run: u8,
    deletes: bool,
    finished: bool,
    parts: u16,
}

fn work() -> impl Strategy<Value = Work> {
    let change = (0..RUNS, prop::bool::weighted(0.3), any::<bool>(), 0u16..3).prop_map(
        |(run, deletes, finished, parts)| Change {
            run,
            deletes,
            finished,
            parts,
        },
    );
    let changes = prop::collection::vec(change, 0..4);
    (changes, 1u64..3, prop::option::of(0u64..4)).prop_map(|(changes, segments, keeps)| Work {
        changes,
        segments,
        keeps,
    })
}

/// What a server knows of the store.
#[derive(Clone, Debug, Default)]
struct View {
    runs: BTreeMap<RunKey, Known>,
    last_runs: BTreeMap<IdHash, RunKey>,
    first_segment: u64,
    next: u64,
}

#[derive(Clone, Debug)]
struct Known {
    table: RunTable,
    version: u64,
    parts: Vec<PartKey>,
}

#[derive(Debug, PartialEq)]
enum End {
    /// It has done its work.
    Done,
    /// It has learnt that another server owns the log.
    Replaced,
}

struct Server {
    store: InMemoryFastPathStore,
    owner: Uuid,
    view: View,
}

/// Ask until there is an answer.
async fn answer<T>(ask: impl AsyncFn() -> Result<T>) -> T {
    loop {
        if let Ok(answer) = ask().await {
            return answer;
        }
    }
}

impl Server {
    fn new(store: InMemoryFastPathStore, owner: u128) -> Self {
        Self {
            store,
            owner: Uuid::from_u128(owner),
            view: View::default(),
        }
    }

    /// Become the owner, learn what the one before left, and do `work`.
    async fn run(&mut self, work: &[Work]) -> End {
        let row = answer(async || self.store.take_over(LOG, self.owner).await).await;
        let claim = loop {
            match self.store.claim(LOG, self.owner, b"claim").await {
                Ok(claim) => break claim,
                Err(AppendError::Unknown(_)) => {}
                Err(AppendError::NotOwner) => return End::Replaced,
                Err(error) => panic!("the claim failed: {error}"),
            }
        };
        let segments = answer(async || {
            self.store
                .segments(LOG, row.first_segment, usize::MAX)
                .await
        })
        .await;
        let numbers = segments.iter().map(|segment| segment.number);
        if !numbers.eq(row.first_segment..=claim) {
            // Another one has written or trimmed since.
            return End::Replaced;
        }

        let stored = answer(async || self.store.runs_of(NAMESPACE, usize::MAX).await).await;
        let ids: Vec<_> = (0..IDS).map(id_of).collect();
        let last_runs = answer(async || self.store.last_runs(&ids).await).await;
        self.view = View {
            runs: stored
                .into_iter()
                .map(|row| {
                    let known = Known {
                        table: row.place.table(),
                        version: row.version,
                        parts: row.parts,
                    };
                    (row.run, known)
                })
                .collect(),
            last_runs: ids
                .into_iter()
                .zip(last_runs)
                .filter_map(|(id, row)| Some((id, row?.run)))
                .collect(),
            first_segment: row.first_segment,
            next: claim + 1,
        };
        self.work(work).await
    }

    /// The append for `work`, and what the server knows once it is durable.
    fn append_for(&self, work: &Work) -> (Sent, View) {
        let mut view = self.view.clone();
        let first = view.next;
        view.next += work.segments;
        let mut sent = Sent {
            first,
            segments: (first..view.next)
                .map(|number| frame(number, self.owner.as_bytes()))
                .collect(),
            stored: Vec::new(),
            parts: Vec::new(),
            deleted: Vec::new(),
            trim: work.keeps.map(|keeps| Trim {
                first_segment: first.saturating_sub(keeps).max(view.first_segment),
                running: first,
                running_bytes: keeps,
            }),
        };
        if let Some(trim) = sent.trim {
            view.first_segment = trim.first_segment;
        }

        let mut touched = HashSet::new();
        for change in &work.changes {
            // An append names each row once.
            let (run, id) = (run_key(change.run), id_of(change.run));
            if touched.insert(id) {
                view.change(change, run, id, &mut sent);
            }
        }
        (sent, view)
    }

    async fn work(&mut self, work: &[Work]) -> End {
        for work in work {
            let (sent, after) = self.append_for(work);
            while let Err(error) = self.store.append(sent.append(LOG, self.owner)).await {
                match error {
                    AppendError::NotOwner => return End::Replaced,
                    AppendError::Taken | AppendError::Unknown(_) => {}
                    error => panic!("the store took a right guess for wrong: {error}"),
                }
                // The log says whose bytes are there.
                let there = answer(async || self.store.segments(LOG, sent.first, 1).await).await;
                match there.first() {
                    None => {}
                    Some(segment) if *segment == sent.segments[0] => break,
                    Some(_) => return End::Replaced,
                }
            }
            self.view = after;
        }
        End::Done
    }
}

impl View {
    fn change(&mut self, change: &Change, run: RunKey, id: IdHash, sent: &mut Sent) {
        let known = self.runs.remove(&run);
        let is_last = self.last_runs.get(&id) == Some(&run);
        if change.deletes {
            if let Some(known) = known {
                sent.deleted.push(DeleteRun {
                    run,
                    copy: Some(known.table),
                    parts: known.parts,
                    last_run: is_last.then_some(id),
                });
                if is_last {
                    self.last_runs.remove(&id);
                }
            }
            return;
        }

        let version = known.as_ref().map_or(1, |known| known.version + 1);
        let place = if change.finished {
            finished(EPOCH + Duration::seconds(version.cast_signed()))
        } else {
            active(version.cast_signed())
        };
        let parts: Vec<_> = (0..change.parts)
            .map(|number| key(number, version))
            .collect();
        let new_parts = parts.iter().map(|key| part(run, key.part, key.version));
        sent.parts.extend(new_parts);
        let replaces = known.as_ref().map(|known| known.table);
        // A run that is new is its ID's last from now on.
        let last_run = (is_last || known.is_none()).then(|| StoreLastRun {
            id,
            body: version.to_be_bytes().to_vec(),
            replaces: self.last_runs.contains_key(&id),
        });
        if last_run.is_some() {
            self.last_runs.insert(id, run);
        }
        if let Some(known) = known
            && !known.parts.is_empty()
        {
            sent.deleted.push(DeleteRun {
                run,
                copy: None,
                parts: known.parts,
                last_run: None,
            });
        }
        sent.stored.push(StoreRun {
            run,
            namespace: NAMESPACE,
            version,
            place,
            parts: change.parts,
            body: vec![change.run; 3],
            replaces,
            last_run,
        });
        let table = place.table();
        self.runs.insert(
            run,
            Known {
                table,
                version,
                parts,
            },
        );
    }
}

/// What the store has to hold: every write that became durable, one after the other.
#[derive(Debug, Default)]
struct Model {
    segments: BTreeMap<u64, Segment>,
    runs: BTreeMap<RunKey, StoreRun>,
    parts: BTreeMap<(RunKey, PartKey), RunPart>,
    last_runs: BTreeMap<IdHash, LastRunRow>,
    /// From the last trim.
    trim: Option<Trim>,
}

impl Model {
    fn claim(&mut self) {
        let number = self
            .segments
            .last_key_value()
            .map_or(1, |(number, _)| number + 1);
        let segment = Segment {
            number,
            begins: Begins::Claim,
            body: b"claim".to_vec(),
        };
        self.segments.insert(number, segment);
    }

    fn append(&mut self, append: Append<'_>) {
        for segment in append.segments {
            self.segments.insert(segment.number, segment.clone());
        }
        if let Some(trim) = append.trim {
            self.segments = self.segments.split_off(&trim.first_segment);
            self.trim = Some(trim);
        }
        for gone in append.deleted {
            if gone.copy.is_some() {
                self.runs.remove(&gone.run);
            }
            for key in &gone.parts {
                self.parts.remove(&(gone.run, *key));
            }
            if let Some(id) = gone.last_run {
                self.last_runs.remove(&id);
            }
        }
        for run in append.stored {
            self.runs.insert(run.run, run.clone());
            if let Some(last) = &run.last_run {
                let body = last.body.clone();
                self.last_runs
                    .insert(last.id, LastRunRow { run: run.run, body });
            }
        }
        for part in append.parts {
            let key = key(part.part, part.version);
            self.parts.insert((part.run, key), part.clone());
        }
    }

    /// Whether this is what `store` holds, with `owner` in the log's row.
    fn check(&self, store: &InMemoryFastPathStore, owner: Uuid) -> Result<(), TestCaseError> {
        let start = self.trim.unwrap_or(Trim {
            first_segment: 1,
            running: 0,
            running_bytes: 0,
        });
        let log = LogRow {
            log: LOG,
            logs: LOGS.into(),
            format: FORMAT,
            owner,
            first_segment: start.first_segment,
            running: start.running,
            running_bytes: start.running_bytes,
        };
        prop_assert_eq!(now(store.logs()).unwrap(), [log]);
        let segments: Vec<_> = self.segments.values().cloned().collect();
        prop_assert_eq!(now(store.segments(LOG, 0, usize::MAX)).unwrap(), segments);

        let mut parts = 0;
        for run in (0..RUNS).map(run_key) {
            let expected = self.runs.get(&run).map(|stored| {
                let parts = self.parts.values().filter(|part| part.run == run);
                found(LOG, stored, &Vec::from_iter(parts.cloned()))
            });
            parts += expected.as_ref().map_or(0, |run| run.parts.len());
            prop_assert_eq!(now(store.run(run)).unwrap(), expected);
        }
        prop_assert_eq!(parts, self.parts.len(), "a part has no run");
        let left = now(store.runs_of(NAMESPACE, usize::MAX)).unwrap();
        prop_assert_eq!(left.len(), self.runs.len(), "a run is in both tables");
        let ids: Vec<_> = (0..IDS).map(id_of).collect();
        let last_runs = ids.iter().map(|id| self.last_runs.get(id).cloned());
        let expected: Vec<_> = last_runs.collect();
        prop_assert_eq!(now(store.last_runs(&ids)).unwrap(), expected);
        Ok(())
    }
}

/// What both servers have done to the store so far.
#[derive(Debug, Default)]
struct History {
    model: Model,
    /// The second server's name is in the log's row.
    taken_over: bool,
    /// Its claim is in the log.
    claimed: bool,
    /// How many appends of the first server became durable after that name.
    late: usize,
}

/// One server's part of the case: when its answers are lost, and what it does to the store.
#[derive(Debug)]
struct Steps {
    second: bool,
    lost: Mutex<std::vec::IntoIter<bool>>,
    history: Arc<Mutex<History>>,
    /// Whether the append that is under way has seen the second server's name.
    sees_the_other: Mutex<bool>,
}

impl Steps {
    fn note(&self, call: Call<'_>, step: Step) {
        let mut history = self.history.lock().unwrap();
        let mut sees_the_other = self.sees_the_other.lock().unwrap();
        match (call, step) {
            (Call::TakeOver { .. }, Step::Written) => history.taken_over |= self.second,
            (Call::Claim { .. }, Step::Written) => {
                history.claimed |= self.second;
                history.model.claim();
            }
            (Call::Append(_), Step::Read) => {
                *sees_the_other = !self.second && history.taken_over;
            }
            (Call::Append(append), Step::Written) => {
                assert!(!*sees_the_other, "it began after the log had a new owner");
                history.late += usize::from(!self.second && history.taken_over);
                history.model.append(append);
            }
            _ => {}
        }
    }
}

#[async_trait]
impl Faults for Steps {
    async fn at(&self, call: Call<'_>, step: Step) -> Option<Fault> {
        self.note(call, step);
        let mut waited = false;
        std::future::poll_fn(|_| {
            if std::mem::replace(&mut waited, true) {
                Poll::Ready(())
            } else {
                Poll::Pending
            }
        })
        .await;
        let lost = self.lost.lock().unwrap().next();
        lost.unwrap_or(false).then_some(Fault::NoAnswer)
    }
}

/// What a call gives that nothing delays.
fn now<T>(call: impl Future<Output = T>) -> T {
    match pin!(call).poll(&mut Context::from_waker(Waker::noop())) {
        Poll::Ready(value) => value,
        Poll::Pending => panic!("nothing delays this call"),
    }
}

/// Which answers of the store are lost.
fn lost() -> impl Strategy<Value = Vec<bool>> {
    prop::collection::vec(prop::bool::weighted(0.1), 0..60)
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(1_000))]

    // Feature: fast-path, Property 4: once a second server has claimed a log, nothing that the
    // first one sends changes a row, whenever and however long either of them sleeps.
    #[test]
    fn a_replaced_server_changes_nothing(
        first_work in prop::collection::vec(work(), 1..10),
        second_work in prop::collection::vec(work(), 1..10),
        first_lost in lost(),
        second_lost in lost(),
        turns in prop::collection::vec((any::<bool>(), 1usize..25), 0..30),
        first_ends_first: bool,
    ) {
        let store = InMemoryFastPathStore::default();
        let history = Arc::new(Mutex::new(History::default()));
        let server = |second: bool, lost: Vec<bool>| {
            let steps = Steps {
                second,
                lost: Mutex::new(lost.into_iter()),
                history: Arc::clone(&history),
                sees_the_other: Mutex::new(false),
            };
            Server::new(store.with_faults(Arc::new(steps)), 1 + u128::from(second))
        };
        let (mut first, mut second) = (server(false, first_lost), server(true, second_lost));
        let (first_owner, second_owner) = (first.owner, second.owner);

        let mut first_end = None;
        let mut second_end = None;
        {
            let mut first = pin!(first.run(&first_work));
            let mut second = pin!(second.run(&second_work));
            let mut context = Context::from_waker(Waker::noop());
            // The first server has the log before the second one comes.
            while !history.lock().unwrap().model.segments.contains_key(&1) {
                prop_assert!(first.as_mut().poll(&mut context).is_pending());
            }
            let rest = [(!first_ends_first, 10_000), (first_ends_first, 10_000)];
            for (seconds_turn, steps) in turns.into_iter().chain(rest) {
                for _ in 0..steps {
                    if seconds_turn {
                        if second_end.is_none()
                            && let Poll::Ready(end) = second.as_mut().poll(&mut context)
                        {
                            second_end = Some(end);
                        }
                    } else if first_end.is_none() {
                        let before = history.lock().unwrap().claimed.then(|| store.rows());
                        if let Poll::Ready(end) = first.as_mut().poll(&mut context) {
                            let taken_over = history.lock().unwrap().taken_over;
                            prop_assert!(end == End::Done || taken_over, "it has the log");
                            first_end = Some(end);
                        }
                        if let Some(before) = before {
                            prop_assert_eq!(before, store.rows());
                        }
                    }
                }
            }
        }
        prop_assert!(first_end.is_some(), "the first server never ends");
        prop_assert_eq!(second_end, Some(End::Done));

        let history = history.lock().unwrap();
        prop_assert!(history.late <= 1, "{} appends came late", history.late);
        history.model.check(&store, second_owner)?;

        // Whatever the first server sends next fails, with a number that is free too.
        let number = history.model.segments.last_key_value().unwrap().0 + 1;
        for number in [first.view.next, number] {
            let segments = [frame(number, b"late")];
            let sent = Sent { first: number, segments: segments.to_vec(), ..Sent::new() };
            prop_assert_eq!(
                now(store.append(sent.append(LOG, first_owner))),
                Err(AppendError::NotOwner)
            );
        }
        history.model.check(&store, second_owner)?;
    }
}
