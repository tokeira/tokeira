//! Two servers on one store, where the second takes the log over from the first.
//!
//! The futures of the two are polled by hand. Each waits once at every step of every call, and
//! the case says who goes on. A server that isn't polled for a while is one that sleeps, at
//! whatever step it had come to. The store in memory gives each write a snapshot and a commit,
//! with DSQL's rule for conflicts, so everything between the two can happen here too.
//!
//! A server can also give up on a write. The attempt then stays, at whatever step it had come
//! to, and is polled like a server of its own. So it can take its snapshot long after the
//! server has sent the same write again, and has trimmed and deleted what that one wrote.

use std::{
    cell::RefCell,
    collections::BTreeMap,
    pin::{Pin, pin},
    rc::Rc,
    sync::Arc,
    task::{Context, Poll, Waker},
    vec::IntoIter,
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

#[derive(Clone, Debug, PartialEq)]
struct Known {
    table: RunTable,
    version: u64,
    parts: Vec<PartKey>,
}

#[derive(Debug, PartialEq)]
enum End {
    /// It has done its work.
    Done,
    /// It has learnt that another server has the store.
    Replaced,
}

/// A write that nobody waits for any more.
type Late = Pin<Box<dyn Future<Output = ()>>>;

struct Server {
    store: InMemoryFastPathStore,
    owner: Uuid,
    steps: Steps,
    /// At which of its steps with a write the server gives it up.
    gives_up: RefCell<IntoIter<bool>>,
    late: Rc<RefCell<Vec<Late>>>,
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
    /// A handle of the store for one attempt.
    fn attempt(&self) -> InMemoryFastPathStore {
        let steps = Steps {
            sees_the_other: Mutex::new(false),
            ..self.steps.clone()
        };
        self.store.with_faults(Arc::new(steps))
    }

    /// The outcome of a write, or `None` if the server gives it up.
    async fn wait<T>(&self, write: impl Future<Output = T> + 'static) -> Option<T> {
        let mut write = Some(Box::pin(write));
        std::future::poll_fn(|context| {
            if self.gives_up.borrow_mut().next().unwrap_or(false) {
                let write = write.take().expect("it is given up once");
                self.late.borrow_mut().push(Box::pin(async move {
                    write.await;
                }));
                return Poll::Ready(None);
            }
            let write = write.as_mut().expect("nobody polls after the end");
            write.as_mut().poll(context).map(Some)
        })
        .await
    }

    /// Whether the server still holds the claim of the node.
    fn holds_the_node(&self) -> bool {
        self.steps.second || !self.steps.history.lock().unwrap().second_has_come
    }

    async fn segments(&self, mut from: u64) -> Vec<Segment> {
        let mut segments = Vec::new();
        loop {
            let store = self.attempt();
            let page = answer(async || store.segments(LOG, from, usize::MAX).await).await;
            let Some(last) = page.last() else {
                return segments;
            };
            from = last.number + 1;
            segments.extend(page);
        }
    }

    /// Become the owner, and give the log's row and the number of the claim. `None` if another
    /// server has come.
    async fn take_over(&self) -> Option<(LogRow, u64)> {
        let owner = self.owner;
        'start: loop {
            let store = self.attempt();
            let logs = answer(async || store.logs().await).await;
            // The rows were read before this look, so nobody in them came later. The other way
            // round, a server could sleep in between and find the later one there.
            if !self.holds_the_node() {
                return None;
            }
            let previous = logs.first().map(|row| row.owner);
            let (row, mut number) = loop {
                let store = self.attempt();
                let write = async move { store.take_over(LOG, owner, previous).await };
                if let Some(Ok(taken)) = self.wait(write).await {
                    break taken;
                }
            };
            if row.owner != owner {
                continue 'start;
            }
            loop {
                let store = self.attempt();
                let write = async move { store.claim(LOG, owner, number, owner.as_bytes()).await };
                match self.wait(write).await {
                    Some(Ok(())) => return Some((row, number)),
                    Some(Err(AppendError::NotOwner)) => continue 'start,
                    Some(Err(AppendError::Taken | AppendError::Unknown(_))) | None => {}
                    Some(Err(error)) => panic!("the claim failed: {error}"),
                }
                let there = self.segments(number).await;
                if there.first() == Some(&claim(number, owner)) {
                    return Some((row, number));
                }
                number = there.last().map_or(number, |last| last.number + 1);
            }
        }
    }

    /// Become the owner, learn what the one before left, and do `work`.
    async fn run(&mut self, work: &[Work]) -> End {
        let Some((row, claim)) = self.take_over().await else {
            return End::Replaced;
        };
        let segments = self.segments(row.first_segment).await;
        let numbers = segments.iter().map(|segment| segment.number);
        if !numbers.eq(row.first_segment..=claim) {
            // Another one has written or trimmed since.
            return End::Replaced;
        }

        self.view.first_segment = row.first_segment;
        self.view.next = claim + 1;
        let store = self.attempt();
        for run in (0..RUNS).map(run_key) {
            if let Some(row) = answer(async || store.run(run).await).await {
                let parts = row.parts.iter().map(|part| key(part.part, part.version));
                let known = Known {
                    table: row.place.table(),
                    version: row.version,
                    parts: parts.collect(),
                };
                self.view.runs.insert(run, known);
            }
        }
        let ids: Vec<_> = (0..IDS).map(id_of).collect();
        let last_runs = answer(async || store.last_runs(&ids).await).await;
        let last_runs = ids.into_iter().zip(last_runs);
        self.view.last_runs = last_runs
            .filter_map(|(id, row)| Some((id, row?.run)))
            .collect();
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
                from: view.first_segment,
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
        let owner = self.owner;
        for work in work {
            let (sent, after) = self.append_for(work);
            let sent = Rc::new(sent);
            loop {
                let (store, append) = (self.attempt(), Rc::clone(&sent));
                let write = async move { store.append(append.append(LOG, owner)).await };
                match self.wait(write).await {
                    Some(Ok(())) => break,
                    Some(Err(AppendError::NotOwner)) => return End::Replaced,
                    Some(Err(AppendError::Taken | AppendError::Unknown(_))) | None => {}
                    Some(Err(error)) => panic!("the store took a right guess for wrong: {error}"),
                }
                // The log says whose bytes are there.
                let there = self.segments(sent.first).await;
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

fn claim(number: u64, owner: Uuid) -> Segment {
    Segment {
        number,
        begins: Begins::Claim,
        body: owner.as_bytes().to_vec(),
    }
}

/// What the store has to hold: every write that became durable, one after the other.
#[derive(Debug, Default)]
struct Model {
    segments: BTreeMap<u64, Segment>,
    /// The number after the last one that was ever written.
    next: u64,
    runs: BTreeMap<RunKey, StoreRun>,
    parts: BTreeMap<(RunKey, PartKey), RunPart>,
    last_runs: BTreeMap<IdHash, LastRunRow>,
    /// From the last trim.
    trim: Option<Trim>,
}

impl Model {
    fn segment(&mut self, segment: Segment) {
        assert_eq!(segment.number, self.next, "each number is written once");
        self.next += 1;
        self.segments.insert(segment.number, segment);
    }

    fn append(&mut self, append: Append<'_>) {
        for segment in append.segments {
            self.segment(segment.clone());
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
        let start = self.trim.unwrap_or(trim(1, 1));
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

    /// Whether this is what a server believes that the store holds.
    fn check_view(&self, view: &View) -> Result<(), TestCaseError> {
        let first_segment = self.trim.map_or(1, |trim| trim.first_segment);
        let numbers = (view.first_segment, view.next);
        prop_assert_eq!(numbers, (first_segment, self.next));
        let runs = self.runs.iter().map(|(run, stored)| {
            let parts = self.parts.keys().filter(|(of, _)| of == run);
            let known = Known {
                table: stored.place.table(),
                version: stored.version,
                parts: parts.map(|(_, key)| *key).collect(),
            };
            (*run, known)
        });
        prop_assert_eq!(&view.runs, &runs.collect());
        let last_runs = self.last_runs.iter().map(|(id, row)| (*id, row.run));
        prop_assert_eq!(&view.last_runs, &last_runs.collect());
        Ok(())
    }
}

/// What both servers have done to the store so far.
#[derive(Debug, Default)]
struct History {
    model: Model,
    /// The second server has the claim of the node.
    second_has_come: bool,
    /// Its name is in the log's row.
    taken_over: bool,
    /// Its claim is in the log.
    claimed: bool,
    /// How many writes of the first server to the log became durable after that name.
    late: usize,
}

/// One server's part of the case: when its answers are lost, and what it does to the store.
#[derive(Debug)]
struct Steps {
    second: bool,
    lost: Arc<Mutex<IntoIter<bool>>>,
    /// How many rows its pages have.
    pages: Arc<Mutex<IntoIter<usize>>>,
    history: Arc<Mutex<History>>,
    /// Whether this attempt has seen the second server's name in the log's row.
    sees_the_other: Mutex<bool>,
}

impl Clone for Steps {
    fn clone(&self) -> Self {
        Self {
            second: self.second,
            lost: Arc::clone(&self.lost),
            pages: Arc::clone(&self.pages),
            history: Arc::clone(&self.history),
            sees_the_other: Mutex::new(*self.sees_the_other.lock().unwrap()),
        }
    }
}

impl Steps {
    fn note(&self, call: Call<'_>, step: Step) {
        let mut history = self.history.lock().unwrap();
        let mut sees_the_other = self.sees_the_other.lock().unwrap();
        match (call, step) {
            (Call::TakeOver { .. }, Step::Written) => {
                assert!(self.second || !history.taken_over, "it took the log back");
                history.taken_over |= self.second;
            }
            (Call::Append(_) | Call::Claim { .. }, Step::Read) => {
                *sees_the_other = !self.second && history.taken_over;
            }
            (Call::Append(_) | Call::Claim { .. }, Step::Written) => {
                assert!(!*sees_the_other, "it began after the log had a new owner");
                history.late += usize::from(!self.second && history.taken_over);
                match call {
                    Call::Append(append) => history.model.append(append),
                    Call::Claim { number, owner, .. } => {
                        history.claimed |= self.second;
                        history.model.segment(claim(number, owner));
                    }
                    _ => unreachable!("only these two write segments"),
                }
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

    fn page(&self, _: Call<'_>, rows: usize) -> usize {
        self.pages.lock().unwrap().next().unwrap_or(rows)
    }
}

/// What a call gives that nothing delays.
fn now<T>(call: impl Future<Output = T>) -> T {
    match pin!(call).poll(&mut Context::from_waker(Waker::noop())) {
        Poll::Ready(value) => value,
        Poll::Pending => panic!("nothing delays this call"),
    }
}

/// What goes wrong for one server.
#[derive(Clone, Debug)]
struct Trouble {
    lost: Vec<bool>,
    gives_up: Vec<bool>,
    pages: Vec<usize>,
}

fn trouble() -> impl Strategy<Value = Trouble> {
    (
        prop::collection::vec(prop::bool::weighted(0.1), 0..60),
        prop::collection::vec(prop::bool::weighted(0.2), 0..60),
        prop::collection::vec(0usize..4, 0..30),
    )
        .prop_map(|(lost, gives_up, pages)| Trouble {
            lost,
            gives_up,
            pages,
        })
}

/// Who goes on.
#[derive(Clone, Copy, Debug)]
enum Turn {
    First,
    Second,
    /// One of the attempts that nobody waits for.
    Late(prop::sample::Index),
}

fn turn() -> impl Strategy<Value = (Turn, usize)> {
    let who = prop_oneof![
        3 => Just(Turn::First),
        2 => Just(Turn::Second),
        2 => any::<prop::sample::Index>().prop_map(Turn::Late),
    ];
    (who, 1usize..25)
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(2_000))]

    // Feature: fast-path, Property 4: once a second server has claimed a log, neither writes of
    // the first nor further attempts at an append that is durable change a row, whoever sent
    // them, and however late they arrive.
    #[test]
    fn a_replaced_server_changes_nothing(
        log_exists: bool,
        first_work in prop::collection::vec(work(), 1..10),
        second_work in prop::collection::vec(work(), 1..10),
        first_trouble in trouble(),
        second_trouble in trouble(),
        turns in prop::collection::vec(turn(), 0..50),
        first_ends_first: bool,
    ) {
        let store = InMemoryFastPathStore::default();
        let history = Arc::new(Mutex::new(History::default()));
        history.lock().unwrap().model.next = 1;
        if log_exists {
            let before = Uuid::from_u128(9);
            now(store.take_over(LOG, before, None)).unwrap();
            now(store.claim(LOG, before, 1, before.as_bytes())).unwrap();
            history.lock().unwrap().model.segment(claim(1, before));
        }

        let late = Rc::new(RefCell::new(Vec::new()));
        let server = |second: bool, trouble: Trouble| Server {
            store: store.clone(),
            owner: Uuid::from_u128(1 + u128::from(second)),
            steps: Steps {
                second,
                lost: Arc::new(Mutex::new(trouble.lost.into_iter())),
                pages: Arc::new(Mutex::new(trouble.pages.into_iter())),
                history: Arc::clone(&history),
                sees_the_other: Mutex::new(false),
            },
            gives_up: RefCell::new(trouble.gives_up.into_iter()),
            late: Rc::clone(&late),
            view: View::default(),
        };
        let (mut first, mut second) = (server(false, first_trouble), server(true, second_trouble));
        let (first_owner, second_owner) = (first.owner, second.owner);

        let mut context = Context::from_waker(Waker::noop());
        let mut first_end = None;
        let mut second_end = None;
        {
            let mut first = pin!(first.run(&first_work));
            let mut second = pin!(second.run(&second_work));
            let mut rest = [(Turn::First, 10_000), (Turn::Second, 10_000)];
            if !first_ends_first {
                rest.reverse();
            }
            for (turn, steps) in turns.into_iter().chain(rest) {
                for _ in 0..steps {
                    match turn {
                        Turn::First if first_end.is_none() => {
                            let before = history.lock().unwrap().claimed.then(|| store.rows());
                            if let Poll::Ready(end) = first.as_mut().poll(&mut context) {
                                let second_has_come = history.lock().unwrap().second_has_come;
                                prop_assert!(end == End::Done || second_has_come, "it has the log");
                                first_end = Some(end);
                            }
                            if let Some(before) = before {
                                prop_assert_eq!(before, store.rows());
                            }
                        }
                        Turn::Second if second_end.is_none() => {
                            history.lock().unwrap().second_has_come = true;
                            if let Poll::Ready(end) = second.as_mut().poll(&mut context) {
                                second_end = Some(end);
                            }
                        }
                        Turn::Late(which) if !late.borrow().is_empty() => {
                            let which = which.index(late.borrow().len());
                            let mut attempt = late.borrow_mut().remove(which);
                            if attempt.as_mut().poll(&mut context).is_pending() {
                                late.borrow_mut().insert(which, attempt);
                            }
                        }
                        _ => {}
                    }
                }
            }
        }
        prop_assert!(first_end.is_some(), "the first server never ends");
        prop_assert_eq!(second_end, Some(End::Done));
        history.lock().unwrap().model.check(&store, second_owner)?;
        history.lock().unwrap().model.check_view(&second.view)?;

        // Nothing that is still under way changes anything, however late it is.
        let before = store.rows();
        for mut attempt in late.take() {
            while attempt.as_mut().poll(&mut context).is_pending() {}
        }
        prop_assert_eq!(before, store.rows());
        let history = history.lock().unwrap();
        prop_assert!(history.late <= 1, "{} writes came late", history.late);

        // Whatever the first server sends next fails, with a number that is free too.
        for number in [first.view.next, history.model.next] {
            prop_assert_eq!(
                now(store.append(Sent::at(number).append(LOG, first_owner))),
                Err(AppendError::NotOwner)
            );
        }
        history.model.check(&store, second_owner)?;
    }
}
