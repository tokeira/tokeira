//! The servers of a workload, the store that fails them, and what everybody has been told.

use std::{
    collections::{BTreeMap, BTreeSet, HashMap, HashSet},
    fmt::{self, Debug},
    mem,
    panic::resume_unwind,
    sync::{
        Arc, Mutex, MutexGuard, Weak,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::Duration,
};

use anyhow::Result;
use async_trait::async_trait;
use time::OffsetDateTime;
use tokeira_edge::HistoryWaitRegistry;
use tokeira_kernel::{Link, WorkflowCommand};
use tokeira_runtime::{
    CompletionDeliveryOutcome, NexusCompletion, NexusCompletionClient, NexusNamespaceResolver,
    UpdateAbortedByServer,
};
use tokeira_storage::fast_path::{
    Call, FastPathStore as _, Fault, InMemoryFastPathStore, LOGS, Place, Step as At,
};
use tokeira_types::{NamespaceId, RunKey, Uuid, WorkflowTaskToken};
use tokio::{
    sync::watch,
    task::JoinHandle,
    time::{Instant, sleep},
};
use tokio_util::sync::CancellationToken;

use super::{
    Act, Afterwards, IDS, NAMESPACES, Trouble,
    answers::{Asked, Given},
    duties::{
        Heard, Sent, are_recorded, calls_for, late_after_close, late_while_open, outcome,
        unsaid_calls,
    },
    history::adds_up,
};
use crate::{
    backend::{FastPath, FastPathConfig},
    callback::CallbackData,
    keeper::Keeper,
    record::log_for,
    residents::{Residents, id_hash},
    serving::{Logs, Serving},
    stored,
    testing::{
        Script, State, TailBound, Turn, residents_beside, states_of,
        truth::{Name, Truth, Version, Workflow},
        visibility_is_written,
    },
    workflow::{nanos, workflow_archetype},
    writer::WriteError,
};

/// It can take so long after an outage until the server has noticed that it is over: an append
/// that is on its way has its time, and then there is a pause.
const HANGOVER: Duration = Duration::from_secs(20);

/// Everything around the clients and workers.
pub(crate) struct World {
    /// How much room the next server has in its tails.
    tail: Mutex<TailBound>,
    store: InMemoryFastPathStore,
    truth: Mutex<Truth>,
    /// The time at which all this has begun, on the clock of the servers and on that of the tasks.
    began: (OffsetDateTime, Instant),
    clock: Arc<dyn Fn() -> i64 + Send + Sync>,
    weather: Mutex<Weather>,
    known: Mutex<Known>,
    /// The states that the server has found at its start, by their numbers. It reads such a run
    /// without what a start forgets, until it changes it.
    found: Mutex<HashMap<RunKey, usize>>,
    server: watch::Sender<Option<Arc<Server>>>,
    /// Whoever does something at the moment.
    busy: Mutex<Vec<JoinHandle<()>>>,
    /// Counts what is made, so that each thing has a name of its own.
    made: AtomicU64,
    /// How often the store was called.
    calls: AtomicU64,
    /// How often each run was read from it.
    reads: Mutex<BTreeMap<RunKey, usize>>,
    /// What clients and workers have sent.
    sent: Mutex<Sent>,
    /// The calls to each address.
    heard: Mutex<BTreeMap<String, Vec<Heard>>>,
    /// The tasks that workers have got.
    handed_out: Mutex<HashSet<String>>,
    /// How many workflow tasks workers have begun to think about, with the updates that were there
    /// by then.
    pub(super) thought_about: watch::Sender<usize>,
    /// What was wrong where nobody hears a panic.
    wrong: Mutex<Vec<String>>,
    itself: Weak<Self>,
}

/// A server and who can reach it.
pub(super) struct Server {
    /// No other one has this number.
    number: u64,
    pub(super) fast: Arc<FastPath>,
    reach: Arc<Reach>,
}

#[derive(Default)]
struct Reach {
    /// Its clients have lost it.
    gone: CancellationToken,
    /// Another server has the claim of the node.
    replaced: AtomicBool,
    /// It can't reach anybody.
    cut_off: AtomicBool,
    /// It can again as soon as another server has the logs.
    returns: AtomicBool,
}

/// What goes wrong at the moment, and what has gone wrong. What a script asks for doesn't always
/// happen, for there has to be a call that it can hit.
struct Weather {
    down_until: Instant,
    slow_until: Instant,
    loses: u32,
    refuses: u32,
    crash: Option<(u32, Afterwards)>,
    /// What has gone wrong, and when.
    happened: Vec<(Mishap, Instant)>,
}

/// Something that has gone wrong.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Mishap {
    /// A call hasn't reached the store.
    Outage,
    /// An append was slow.
    Slow,
    /// An append was made, and nobody has heard of it.
    LostAnswer,
    /// The store has refused an append.
    Refusal,
    /// A server has gone at a call, and nothing was left of it.
    Crash,
    /// Such a one has reached the store again after another one had the logs.
    Return,
    /// A server that has lost its clients has gone on.
    GoneOn,
    /// A server has stopped in good order.
    Restart,
}

impl Mishap {
    pub(crate) const ALL: [Self; 8] = [
        Self::Outage,
        Self::Slow,
        Self::LostAnswer,
        Self::Refusal,
        Self::Crash,
        Self::Return,
        Self::GoneOn,
        Self::Restart,
    ];

    /// Whether another server goes on with what the last one has begun.
    fn ends_a_server(self) -> bool {
        matches!(
            self,
            Self::Crash | Self::Return | Self::GoneOn | Self::Restart
        )
    }
}

/// What somebody has been told: of each run the number of a state, of each workflow how many runs
/// it has had, and of each run that has closed how many attempts at its callbacks were recorded.
/// Everybody has to hear of these or of later ones from then on.
#[derive(Clone, Debug, Default)]
pub(super) struct Known {
    states: HashMap<RunKey, usize>,
    runs: HashMap<Name, usize>,
    attempts: HashMap<RunKey, usize>,
}

impl Known {
    pub(super) fn state(&self, run: RunKey) -> usize {
        self.states.get(&run).copied().unwrap_or_default()
    }

    pub(super) fn runs(&self, name: &Name) -> usize {
        self.runs.get(name).copied().unwrap_or_default()
    }

    pub(super) fn attempts(&self, run: RunKey) -> usize {
        self.attempts.get(&run).copied().unwrap_or_default()
    }

    /// `number` attempts at the callbacks of `run` were recorded.
    fn learn_of_attempts(&mut self, run: RunKey, number: usize) {
        let attempts = self.attempts.entry(run).or_default();
        *attempts = number.max(*attempts);
    }

    /// The run `run` has come to its state `number`.
    fn learn(&mut self, truth: &Truth, run: RunKey, number: usize) {
        let state = self.states.entry(run).or_default();
        *state = number.max(*state);
        let it = truth.workflow(run).expect("somebody has been told of it");
        let name = it.name();
        let mut runs = truth.runs_of(&name).iter();
        let nth = runs.position(|it| *it == run);
        let known = self.runs.entry(name).or_default();
        *known = nth.map_or(0, |earlier| earlier + 1).max(*known);
    }
}

/// What a call is answered.
pub(super) struct Answer<T> {
    /// What everybody had been told when it was sent.
    pub(super) known: Known,
    /// The server that has given it, and when it was asked.
    pub(super) asked: Asked,
    /// Whether the call was sent before, and nobody knows what has come of that.
    pub(super) again: bool,
    pub(super) what: Result<T>,
}

/// The workflow with this number.
pub(super) fn name(number: usize) -> Name {
    let workflow_id = IDS[number / NAMESPACES].to_owned();
    (namespace_id(number % NAMESPACES), workflow_id)
}

pub(super) fn namespace_id(number: usize) -> NamespaceId {
    NamespaceId(Uuid::from_u128(number as u128 + 1))
}

/// A client that finds something wrong can panic with a lock, and the others go on until the test
/// has seen it.
fn lock<T>(of: &Mutex<T>) -> MutexGuard<'_, T> {
    of.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

impl Debug for World {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("World")
    }
}

impl Server {
    /// One that has begun to open what the store has.
    fn new(world: &World) -> Arc<Self> {
        let number = world.makes();
        let reach = Arc::<Reach>::default();
        let (of, me, claims) = (world.itself.clone(), reach.clone(), reach.clone());
        let faults = Script(move |call: Call<'_>, step| turn(of.clone(), me.clone(), call, step));
        let tail = *lock(&world.tail);
        let logs = Logs::new(
            Arc::new(world.store.with_faults(Arc::new(faults))),
            Arc::new(Keeper::with_bound(tail.0, tail.1)),
            residents_beside(tail),
            move || !claims.replaced.load(Ordering::Relaxed),
        );
        let mut config = FastPathConfig {
            namespace_names: Some(Arc::new(Names)),
            clock: Some(world.clock.clone()),
            ..FastPathConfig::default()
        };
        config.nexus.completions = Arc::new(Receiver {
            world: world.itself.clone(),
            by: number,
            reach: reach.clone(),
        });
        let fast = FastPath::new(logs.clone(), config, HistoryWaitRegistry::default());
        logs.open();
        Arc::new(Self {
            number,
            fast: fast.expect("the fast path has its components"),
            reach,
        })
    }

    /// Wait until its clients have lost it.
    pub(super) async fn is_gone(&self) {
        self.reach.gone.cancelled().await;
    }
}

/// What happens at a step of the store.
fn turn(world: Weak<World>, reach: Arc<Reach>, call: Call<'_>, step: At) -> Turn {
    let append = match call {
        Call::Append(append) => Some((append.log, append.first)),
        _ => None,
    };
    let read = match call {
        Call::Run(run) if step == At::Sent => Some(run),
        _ => None,
    };
    Box::pin(async move {
        let world = world.upgrade()?;
        // One without the claim asks for the logs now and then, until its process is stopped.
        if !reach.replaced.load(Ordering::Relaxed) {
            world.calls.fetch_add(1, Ordering::Relaxed);
        }
        if let Some(run) = read {
            *lock(&world.reads).entry(run).or_default() += 1;
        }
        let mut is_new = false;
        match (append, step) {
            (Some((log, first)), At::Sent) => {
                let takes = lock(&world.weather).an_append_takes();
                sleep(takes).await;
                // The store never refuses what it has already, however often that is sent.
                let there = world.store.segments(log, first, 1).await;
                let there = there.expect("a store without faults answers");
                is_new = there.first().is_none_or(|there| there.number != first);
            }
            (Some((log, _)), At::Written) => Truth::read(&world.truth, &world.store, log).await,
            _ => {}
        }
        lock(&world.weather).goes_wrong(&reach, append.is_some(), is_new, step)
    })
}

impl Weather {
    fn new(now: Instant) -> Self {
        Self {
            down_until: now,
            slow_until: now,
            loses: 0,
            refuses: 0,
            crash: None,
            happened: Vec::new(),
        }
    }

    fn has(&mut self, what: Mishap) {
        self.happened.push((what, Instant::now()));
    }

    fn an_append_takes(&mut self) -> Duration {
        if Instant::now() >= self.slow_until {
            return Duration::from_millis(5);
        }
        self.has(Mishap::Slow);
        Duration::from_secs(2)
    }

    /// `is_append` says what kind of call it is, and `is_new` whether the store may still refuse it.
    fn goes_wrong(
        &mut self,
        reach: &Reach,
        is_append: bool,
        is_new: bool,
        step: At,
    ) -> Option<Fault> {
        if !reach.gone.is_cancelled()
            && let Some((steps, then)) = self.crash.take()
        {
            if steps > 0 {
                self.crash = Some((steps - 1, then));
            } else {
                self.has(match then {
                    Afterwards::GoesOn => Mishap::GoneOn,
                    Afterwards::Nothing | Afterwards::Returns => Mishap::Crash,
                });
                let returns = then == Afterwards::Returns;
                reach.returns.store(returns, Ordering::Relaxed);
                let cut_off = then != Afterwards::GoesOn;
                reach.cut_off.store(cut_off, Ordering::Relaxed);
                reach.gone.cancel();
            }
        }
        if reach.cut_off.load(Ordering::Relaxed) {
            return Some(Fault::NoAnswer);
        }
        if Instant::now() < self.down_until {
            self.has(Mishap::Outage);
            return Some(Fault::NoAnswer);
        }
        if is_append && step == At::Written && self.loses > 0 {
            self.loses -= 1;
            self.has(Mishap::LostAnswer);
            return Some(Fault::NoAnswer);
        }
        if is_new && self.refuses > 0 {
            self.refuses -= 1;
            self.has(Mishap::Refusal);
            return Some(Fault::Refused);
        }
        None
    }
}

/// Each namespace has its ID for a name, and none is ever gone.
struct Names;

#[async_trait]
impl NexusNamespaceResolver for Names {
    async fn name_for_id(&self, id: NamespaceId) -> Result<Option<String>> {
        Ok(Some(id.0.to_string()))
    }
}

/// Whoever wants to hear of the end of a workflow.
struct Receiver {
    world: Weak<World>,
    /// The number of the server that calls.
    by: u64,
    reach: Arc<Reach>,
}

#[async_trait]
impl NexusCompletionClient for Receiver {
    async fn complete_operation(
        &self,
        url: &str,
        _token: &str,
        _operation_token: &str,
        completion: NexusCompletion,
        links: &[Link],
    ) -> Result<CompletionDeliveryOutcome> {
        let world = self.world.upgrade();
        let reaches = !self.reach.cut_off.load(Ordering::Relaxed);
        let Some(world) = world.filter(|_| reaches) else {
            return std::future::pending().await;
        };
        let Some((run, after)) = world.caller(url, links, completion.operation_state()) else {
            let wrong = format!("{url} hears {completion:?} of {links:?}, which hasn't ended so");
            world.is_wrong(wrong);
            return Ok(CompletionDeliveryOutcome::Delivered);
        };
        let mut heard = lock(&world.heard);
        let calls = heard.entry(url.to_owned()).or_default();
        calls.push(Heard {
            at: nanos(world.now()),
            by: self.by,
            run,
            after,
        });
        Ok(match calls.len() < calls_for(url) {
            true => CompletionDeliveryOutcome::RetryableError {
                detail: "busy".into(),
            },
            false => CompletionDeliveryOutcome::Delivered,
        })
    }
}

impl World {
    /// One whose servers have so much room in their tails.
    pub(super) async fn new(tail: TailBound) -> Arc<Self> {
        let began = (OffsetDateTime::now_utc(), Instant::now());
        let clock = move || {
            let now = began.0 + began.1.elapsed();
            i64::try_from(now.unix_timestamp_nanos()).expect("it is before the year 2262")
        };
        let world = Arc::new_cyclic(|itself| Self {
            tail: Mutex::new(tail),
            store: InMemoryFastPathStore::default(),
            truth: Mutex::default(),
            began,
            clock: Arc::new(clock),
            weather: Mutex::new(Weather::new(began.1)),
            known: Mutex::default(),
            found: Mutex::default(),
            server: watch::Sender::new(None),
            busy: Mutex::default(),
            made: AtomicU64::default(),
            calls: AtomicU64::default(),
            reads: Mutex::default(),
            sent: Mutex::default(),
            heard: Mutex::default(),
            handed_out: Mutex::default(),
            thought_about: watch::Sender::default(),
            wrong: Mutex::default(),
            itself: itself.clone(),
        });
        tokio::spawn(world.clone().serves());
        let mut servers = world.server.subscribe();
        let first = servers.wait_for(Option::is_some).await;
        assert!(first.is_ok(), "the world has the sender");
        drop(first);
        world
    }

    /// The servers from the next one on have so much room in their tails.
    pub(super) fn next_servers_have(&self, tail: TailBound) {
        *lock(&self.tail) = tail;
    }

    /// Have a server at all times. If it is gone, somebody notices, and another one comes.
    async fn serves(self: Arc<Self>) {
        let mut before = Vec::<Arc<Server>>::new();
        loop {
            // Only one has the claim of the node at a time.
            for server in &before {
                server.reach.replaced.store(true, Ordering::Relaxed);
            }
            let server = Server::new(&self);
            if self.opens(&server).await {
                self.agrees(&server).await;
                // Another server has the logs now, so one of these may come back.
                for server in before.drain(..) {
                    if server.reach.returns.load(Ordering::Relaxed) {
                        server.reach.cut_off.store(false, Ordering::Relaxed);
                        lock(&self.weather).has(Mishap::Return);
                    }
                }
                self.server.send_replace(Some(server.clone()));
                server.is_gone().await;
            }
            before.push(server);
            sleep(Duration::from_millis(300)).await;
        }
    }

    /// Wait until `server` serves, and say whether it does.
    async fn opens(&self, server: &Server) -> bool {
        loop {
            let ready = tokio::select! {
                biased;
                () = server.is_gone() => return false,
                ready = server.fast.logs().ready() => ready,
            };
            match ready {
                Ok(()) => return true,
                // The store is away for longer than a call waits.
                Err(WriteError::Opening) => {}
                Err(error) => {
                    self.is_wrong(format!("a start has failed: {error}"));
                    return false;
                }
            }
        }
    }

    /// `server` serves from now on. Its memory is what the store holds: each run is what its last
    /// durable change has made it, and nothing is there that isn't durable. A run that has finished
    /// and owes nothing can be in the store alone.
    async fn agrees(&self, server: &Server) {
        let holds = self.truth().runs();
        let tables = server.fast.logs().residents();
        let mut memory = BTreeMap::<RunKey, State>::new();
        for log in 0..LOGS {
            memory.append(&mut states_of(&tables.table(log)));
        }
        for run in holds.keys() {
            let row = self.store.run(*run).await;
            let row = row.expect("a store without faults answers");
            if let Some(row) = row
                && matches!(row.place, Place::Finished { .. })
                && !memory.contains_key(run)
            {
                let (_, copy, nodes) = stored::read(&row).expect("this release has written it");
                let version = copy.version;
                memory.insert(*run, State { version, nodes });
            }
        }
        let names = self.truth().names();
        for name in &names {
            self.names_the_last_run(tables, name).await;
        }
        let truth = self.truth();
        let runs = holds.keys().chain(memory.keys());
        for run in runs.filter(|run| holds.get(run) != memory.get(run)) {
            let version = |of: &BTreeMap<_, State>| of.get(run).map(|state| state.version);
            self.is_wrong(format!(
                "{run:?} is at {:?} after the start, and at {:?} in the store",
                version(&memory),
                version(&holds)
            ));
        }
        let (mut known, mut found) = (lock(&self.known), lock(&self.found));
        found.clear();
        for (run, it) in truth.workflows() {
            let number = it.versions.len() - 1;
            known.learn(&truth, run, number);
            known.learn_of_attempts(run, truth.deliveries_of(it).len());
            found.insert(run, number);
        }
    }

    /// Memory knows the last run of a workflow after a start, or the row of its ID does. A server
    /// looks at the row only if memory says nothing.
    async fn names_the_last_run(&self, tables: &Residents, name: &Name) {
        let last = *self.truth().runs_of(name).last().expect("it has a run");
        let (namespace, workflow_id) = (name.0.0.to_string(), &name.1);
        let log = log_for(&namespace, workflow_id);
        let id = id_hash(&namespace, workflow_archetype(), workflow_id);
        let known = tables.table(log).last_run(id);
        let named = match known {
            Some(known) => Some(known.run),
            None => {
                let rows = self.store.last_runs(&[id]).await;
                let row = rows.expect("a store without faults answers").remove(0);
                row.map(|row| row.run)
            }
        };
        if named != Some(last) {
            self.is_wrong(format!(
                "{last:?} is the last run of {name:?}, and memory says {known:?} and in the end \
                 {named:?}"
            ));
        }
    }

    fn is_wrong(&self, what: String) {
        lock(&self.wrong).push(what);
    }

    /// A worker has got the task `token`. Nobody else may have it.
    pub(super) fn is_handed_out(&self, token: String) {
        let is_new = lock(&self.handed_out).insert(token.clone());
        assert!(is_new, "two workers have got {token}");
    }

    /// A client starts a workflow with this request. The address `url` is to hear of its end.
    pub(super) fn wants_to_hear(&self, request_id: &str, url: String) {
        lock(&self.sent).to_hear.insert(request_id.to_owned(), url);
    }

    /// A worker that was given the updates `given` with the task `token` sends the server at hand
    /// these `commands`.
    pub(super) fn is_answered(
        &self,
        token: &WorkflowTaskToken,
        given: &Given,
        commands: &[WorkflowCommand],
    ) {
        let server = self.server.borrow();
        let to = server.as_ref().expect("there was one from the beginning");
        let answers = &mut lock(&self.sent).answers;
        answers.add(to.number, token, given, commands);
    }

    /// What clients and workers have sent.
    pub(super) fn sent(&self) -> MutexGuard<'_, Sent> {
        lock(&self.sent)
    }

    /// How far the callbacks of `run` were after each attempt that is recorded.
    pub(super) fn deliveries_of(&self, run: RunKey) -> Vec<CallbackData> {
        let truth = lock(&self.truth);
        let it = truth.workflow(run);
        it.map_or(Vec::new(), |it| truth.deliveries_of(it).to_vec())
    }

    /// Somebody has been shown the callbacks of `run` as they were after `number` attempts.
    pub(super) fn shows_attempts(&self, run: RunKey, number: usize) {
        lock(&self.known).learn_of_attempts(run, number);
    }

    /// The run that `links` name, and how many attempts at its callbacks are recorded. `None` if
    /// `url` hasn't to hear now that it has ended as `how`.
    fn caller(&self, url: &str, links: &[Link], how: &str) -> Option<(RunKey, usize)> {
        let [Link::WorkflowEvent { run_id, .. }] = links else {
            return None;
        };
        let (truth, sent) = (lock(&self.truth), lock(&self.sent));
        let mut runs = truth.workflows();
        let (run, it) = runs.find(|(_, it)| it.state().run_id.0.to_string() == *run_id)?;
        let calls = it.ends_for_good()
            && sent.address(&truth, it) == Some(url)
            && outcome(it.state().status) == how;
        calls.then(|| (run, truth.deliveries_of(it).len()))
    }

    /// Nothing was wrong until now.
    fn check(&self) {
        let wrong = mem::take(&mut *lock(&self.wrong));
        assert!(wrong.is_empty(), "{wrong:#?}");
        lock(&self.truth).check();
    }

    pub(super) fn now(&self) -> OffsetDateTime {
        OffsetDateTime::from_unix_timestamp_nanos((self.clock)().into())
            .expect("it is before the year 9999")
    }

    /// A number that nothing else has.
    pub(super) fn makes(&self) -> u64 {
        self.made.fetch_add(1, Ordering::Relaxed)
    }

    /// What the store holds.
    pub(crate) fn truth(&self) -> MutexGuard<'_, Truth> {
        lock(&self.truth)
    }

    /// The server that clients reach, or the last one that they did.
    pub(super) fn server(&self) -> Arc<Server> {
        let server = self.server.borrow().clone();
        server.expect("there was one from the beginning")
    }

    /// How often the store was called by now.
    pub(super) fn calls(&self) -> u64 {
        self.calls.load(Ordering::Relaxed)
    }

    /// How often each run was read from the store since the last time that somebody asked this.
    pub(super) fn takes_reads(&self) -> BTreeMap<RunKey, usize> {
        mem::take(&mut *lock(&self.reads))
    }

    /// What has gone wrong.
    pub(crate) fn mishaps(&self) -> BTreeSet<Mishap> {
        let weather = lock(&self.weather);
        weather.happened.iter().map(|(what, _)| *what).collect()
    }

    /// Whether anything that has gone wrong can have held up what was due at `due` until `at`.
    fn had_trouble(&self, due: OffsetDateTime, at: OffsetDateTime) -> bool {
        self.had(due, at, |_| true)
    }

    /// Whether something has gone wrong after `due`, or so shortly before that it still counts, and
    /// not after `at`.
    fn had(&self, due: OffsetDateTime, at: OffsetDateTime, which: impl Fn(Mishap) -> bool) -> bool {
        let instant = |at: OffsetDateTime| self.began.1 + (at - self.began.0).unsigned_abs();
        let (due, at) = (instant(due), instant(at));
        let weather = lock(&self.weather);
        let mut happened = weather.happened.iter();
        happened.any(|(what, time)| which(*what) && *time + HANGOVER >= due && *time <= at)
    }

    /// What a server answers. As a client does it, `call` is sent again if the server is gone or
    /// if it can't answer because of an outage. If the store has refused the change, it is sent
    /// again as well. It won't be refused for ever.
    pub(super) async fn ask<T, F>(&self, call: impl Fn(Arc<FastPath>) -> F) -> Answer<T>
    where
        F: Future<Output = Result<T>>,
    {
        self.asks_for_an_update(None, call).await
    }

    /// [`Self::ask`]. If `call` brings the workflow of this name the update with this ID, the
    /// server can have forgotten that while no worker had seen it, and it is sent again. It only
    /// does so if it stops, or if it couldn't take what a worker of that workflow has said
    /// meanwhile. No outage is a reason.
    pub(super) async fn asks_for_an_update<T, F>(
        &self,
        update: Option<(&Name, &str)>,
        call: impl Fn(Arc<FastPath>) -> F,
    ) -> Answer<T>
    where
        F: Future<Output = Result<T>>,
    {
        let may_forget = |server: &Server, asked: Asked| {
            let lets_go = |(name, id): (&Name, &str)| {
                let (truth, sent) = (lock(&self.truth), lock(&self.sent));
                let mut runs = truth.all_of(name);
                runs.any(|it| sent.answers.has_let_go(it, asked, id, false))
            };
            matches!(server.fast.logs().serving(), Serving::Stopped(_))
                || update.is_some_and(lets_go)
        };
        let mut again = false;
        loop {
            let known = lock(&self.known).clone();
            let server = self.server();
            // So any call can be the first one that finds its run only in the store.
            visibility_is_written(server.fast.logs()).await;
            let asked = Asked {
                of: server.number,
                since: self.truth().changes(),
            };
            let answer = tokio::select! {
                biased;
                () = server.is_gone() => None,
                answer = call(server.fast.clone()) => Some(answer),
            };
            match answer {
                Some(Err(error)) if error.is::<UpdateAbortedByServer>() => {
                    let may_be = may_forget(&server, asked);
                    assert!(may_be, "{update:?}: {error:?} for no reason");
                }
                Some(Err(error)) if is_outage(&error) => {
                    let now = self.now();
                    assert!(self.had_trouble(now, now), "{error:?} although all is well");
                }
                Some(what) => {
                    return Answer {
                        known,
                        asked,
                        again,
                        what,
                    };
                }
                None => {}
            }
            again = true;
            sleep(Duration::from_secs(1)).await;
        }
    }

    /// `run` has been in a state that `fits` since `known`, or is. Everybody can be expected to
    /// know that from now on. `what` is the answer that says so.
    pub(super) fn finds(
        &self,
        known: &Known,
        run: RunKey,
        what: &dyn Debug,
        fits: impl Fn(&Workflow, &Version) -> bool,
    ) {
        self.finds_read(known, run, what, |it, state, _| fits(it, state));
    }

    /// [`Self::finds`]. The last argument of `fits` says whether the server has found the run in
    /// this state at its start.
    pub(super) fn finds_read(
        &self,
        known: &Known,
        run: RunKey,
        what: &dyn Debug,
        fits: impl Fn(&Workflow, &Version, bool) -> bool,
    ) {
        let truth = lock(&self.truth);
        let Some(it) = truth.workflow(run) else {
            panic!("{what:?}: the store has no {run:?}");
        };
        let from = known.state(run);
        let found = lock(&self.found).get(&run).copied();
        let states = it.versions.iter().enumerate().skip(from);
        let mut fitting = states.filter(|(number, state)| fits(it, state, found == Some(*number)));
        let Some((number, _)) = fitting.next() else {
            let states = it.versions[from..].iter().map(brief).collect::<Vec<_>>();
            panic!("{what:?}: {run:?} was never so. Its states since then: {states:#?}");
        };
        lock(&self.known).learn(&truth, run, number);
    }

    /// Do `act`. Only the world's own acts are over when this is.
    pub(super) async fn does(self: &Arc<Self>, act: Act) {
        let it = self.clone();
        let busy = match act {
            Act::Wait(time) => return sleep(time).await,
            Act::Trouble(trouble) => return self.has(trouble),
            Act::Start(start) => tokio::spawn(it.starts(start)),
            Act::StartAndUpdate(name) => tokio::spawn(it.starts_and_updates(name)),
            Act::Signal(name) => tokio::spawn(it.signals(name)),
            Act::Cancel(name) => tokio::spawn(it.cancels(name)),
            Act::Terminate(name) => tokio::spawn(it.terminates(name)),
            Act::Update(name, policy) => tokio::spawn(it.updates(name, policy)),
            Act::Look(name) => tokio::spawn(it.looks(name)),
            Act::Work(namespace, plan) => tokio::spawn(it.works(namespace, plan)),
            Act::Do(namespace, doing) => tokio::spawn(it.does_an_activity(namespace, doing)),
        };
        lock(&self.busy).push(busy);
    }

    fn has(self: &Arc<Self>, trouble: Trouble) {
        let now = Instant::now();
        let mut weather = lock(&self.weather);
        match trouble {
            Trouble::Down(time) => weather.down_until = now + time,
            Trouble::LosesAnswers(answers) => weather.loses = answers,
            Trouble::Slow(time) => weather.slow_until = now + time,
            Trouble::Refuses(appends) => weather.refuses = appends,
            Trouble::Crash(steps, then) => weather.crash = Some((steps, then)),
            Trouble::Restart => {
                drop(weather);
                let busy = tokio::spawn(self.clone().restarts());
                lock(&self.busy).push(busy);
            }
        }
    }

    /// The server stops in good order.
    async fn restarts(self: Arc<Self>) {
        let server = self.server();
        lock(&self.weather).has(Mishap::Restart);
        tokio::select! {
            () = server.is_gone() => {}
            () = server.fast.logs().shut_down() => {}
        }
        lock(&self.weather).has(Mishap::Restart);
        server.reach.gone.cancel();
    }

    /// The server stops in good order, and the next one serves.
    pub(super) async fn has_another_server(self: &Arc<Self>) {
        let mut servers = self.server.subscribe();
        servers.mark_unchanged();
        self.clone().restarts().await;
        let changed = servers.changed().await;
        assert!(changed.is_ok(), "the world has the sender");
        self.check();
    }

    /// Nothing goes wrong any more.
    pub(super) fn heals(&self) {
        let mut weather = lock(&self.weather);
        let now = Instant::now();
        weather.down_until = now;
        weather.slow_until = now;
        weather.loses = 0;
        weather.refuses = 0;
        weather.crash = None;
    }

    /// Everybody who does something has come to its end.
    pub(super) async fn everybody_is_done(&self) {
        loop {
            let busy = mem::take(&mut *lock(&self.busy));
            if busy.is_empty() {
                return self.check();
            }
            for one in busy {
                if let Err(error) = one.await {
                    self.check();
                    resume_unwind(error.into_panic());
                }
            }
        }
    }

    /// The workflows that still run, with what they have come to.
    pub(super) fn open(&self) -> Vec<(RunKey, String)> {
        let truth = lock(&self.truth);
        let open = truth.workflows().filter(|(_, it)| it.state().is_open());
        open.map(|(run, it)| (run, brief(it.now()))).collect()
    }

    /// After a minute in which nobody works, nothing is left that the server should have done.
    pub(super) async fn has_nothing_overdue(&self) {
        sleep(Duration::from_secs(60)).await;
        self.check();
        let (truth, sent, heard) = (lock(&self.truth), lock(&self.sent), lock(&self.heard));
        let mut late = Vec::new();
        // What has just come up may still be on its way.
        let due = self.now() - Duration::from_secs(10);
        for (run, it) in truth.workflows() {
            let whats = match it.state().closed_at {
                None => late_while_open(&truth, it, due),
                Some(closed_at) if closed_at < due => {
                    late_after_close(&truth, &sent, &heard, run, it)
                }
                Some(_) => continue,
            };
            late.extend(whats.into_iter().map(|what| format!("{run:?}: {what}")));
        }
        assert!(late.is_empty(), "{late:#?}");
    }

    /// Everything has ended. Each thing has happened as often as it should, another server finds
    /// the same, and it has nothing to do.
    pub(super) async fn rests(self: &Arc<Self>) {
        assert_eq!(self.open(), []);
        let heard = lock(&self.heard).clone();
        {
            let (truth, sent, mut came) = (lock(&self.truth), lock(&self.sent), BTreeSet::new());
            for (run, it) in truth.workflows() {
                let calls = heard.values().flatten().filter(|call| call.run == run);
                let calls: Vec<_> = calls.cloned().collect();
                let records = truth.deliveries_of(it).iter().flat_map(|it| &it.callbacks);
                let recorded: Vec<_> = records.filter_map(|it| it.attempted_at).collect();
                assert!(
                    are_recorded(&calls, &recorded),
                    "{run:?} has made {calls:?}, and {recorded:?} are recorded"
                );
                let was_trouble = |due, at| self.had_trouble(due, at);
                adds_up(run, it, &sent.answers, &mut came, was_trouble);
                let closed_at = it.state().closed_at.expect("it has ended");
                for (call, arrived_at) in unsaid_calls(&truth, run, it) {
                    let was_replaced = self.had(arrived_at, closed_at, Mishap::ends_a_server);
                    assert!(was_replaced, "{run:?} has closed without a word on {call}");
                }
            }
        }

        self.has_another_server().await;
        // It has read all of the store, so it has to show how everything has ended.
        let runs: Vec<_> = self.truth().workflows().map(|(run, _)| run).collect();
        for run in runs {
            self.reads(run).await;
        }
        // What the others have left of the log goes, now that nobody needs it.
        self.server().fast.logs().rests().await;
        let calls = self.calls();
        sleep(Duration::from_secs(3600)).await;
        let more = self.calls() - calls;
        assert_eq!(more, 0, "the store is called although nothing happens");
        assert_eq!(*lock(&self.heard), heard, "somebody is called once more");
        self.check();
    }
}

/// What somebody has to know of a state who looks for a mistake.
fn brief(version: &Version) -> String {
    let state = &version.state;
    let task = state.pending_workflow_task.as_ref().map(|task| {
        let (number, started) = (task.logical_seq.0, task.started_event_id);
        (number, task.attempt, task.task_type, started)
    });
    format!(
        "{:?} with {} events, task {task:?}, {} buffered, activities {:?}, updates {:?} and {:?}",
        state.status,
        version.events,
        state.buffered_events.len(),
        state
            .activities
            .values()
            .map(|it| (&it.activity_id, it.attempt, it.started_at.is_some()))
            .collect::<Vec<_>>(),
        state.admitted_updates,
        state.pending_updates.keys(),
    )
}

/// Whether a client that gets `error` sends its call again because the server can't answer.
fn is_outage(error: &anyhow::Error) -> bool {
    error
        .downcast_ref::<tonic::Status>()
        .is_some_and(|status| match status.code() {
            tonic::Code::Unavailable => true,
            // That is what the store says of a [`Fault::Refused`].
            tonic::Code::InvalidArgument => status.message().contains("was told to refuse"),
            _ => false,
        })
}
