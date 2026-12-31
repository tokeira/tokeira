//! The servers of a workload, the store that fails them, and what everybody has been told.

use std::{
    collections::{BTreeMap, HashMap, HashSet},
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
use tokeira_kernel::{CallbackSpec, Link, ParentClosePolicy};
use tokeira_runtime::{
    CompletionDeliveryOutcome, NexusCompletion, NexusCompletionClient, NexusNamespaceResolver,
    UpdateAbortedByServer,
};
use tokeira_storage::fast_path::{Call, Fault, InMemoryFastPathStore, LOGS, Step as At};
use tokeira_types::{NamespaceId, RunId, RunKey, Uuid};
use tokio::{
    sync::watch,
    task::JoinHandle,
    time::{Instant, sleep},
};
use tokio_util::sync::CancellationToken;

use super::{Act, Afterwards, IDS, NAMESPACES, Trouble, history::adds_up};
use crate::{
    backend::{FastPath, FastPathConfig},
    serving::Logs,
    testing::{
        NoCopies, Script, State, Turn, states_of,
        truth::{Name, Truth, Version, Workflow, gives_a_task_up},
    },
    workflow::CrossRunEffect,
    writer::WriteError,
};

/// It can take so long after an outage until the server has noticed that it is over: an append
/// that is on its way has its time, and then there is a pause.
const HANGOVER: Duration = Duration::from_secs(20);

/// Everything around the clients and workers.
pub(crate) struct World {
    store: InMemoryFastPathStore,
    truth: Mutex<Truth>,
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
    /// How often somebody was called at each address.
    heard: Mutex<BTreeMap<String, u32>>,
    /// The tasks that workers have got.
    handed_out: Mutex<HashSet<String>>,
    /// What was wrong where nobody hears a panic.
    wrong: Mutex<Vec<String>>,
    itself: Weak<Self>,
}

/// A server and who can reach it.
pub(super) struct Server {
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

/// What goes wrong at the moment.
struct Weather {
    down_until: Instant,
    slow_until: Instant,
    loses: u32,
    crash: Option<(u32, Afterwards)>,
    /// When something went wrong for the last time.
    last: Instant,
}

/// What somebody has been told: of each run the number of a state, and of each workflow how many
/// runs it has had. Everybody has to hear of these or of later ones from then on.
#[derive(Clone, Debug, Default)]
pub(super) struct Known {
    states: HashMap<RunKey, usize>,
    runs: HashMap<Name, usize>,
}

impl Known {
    pub(super) fn state(&self, run: RunKey) -> usize {
        self.states.get(&run).copied().unwrap_or_default()
    }

    pub(super) fn runs(&self, name: &Name) -> usize {
        self.runs.get(name).copied().unwrap_or_default()
    }

    /// The run `run` has come to its state `number`.
    fn learn(&mut self, truth: &Truth, run: RunKey, number: usize) {
        let state = self.states.entry(run).or_default();
        *state = number.max(*state);
        let it = truth.workflow(run).expect("somebody has been told of it");
        let name = name_of(it);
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

pub(super) fn name_of(it: &Workflow) -> Name {
    let state = it.state();
    (state.namespace_id, state.workflow_id.0.clone())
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
        let reach = Arc::<Reach>::default();
        let (of, me, claims) = (world.itself.clone(), reach.clone(), reach.clone());
        let faults = Script(move |call: Call<'_>, step| turn(of.clone(), me.clone(), call, step));
        let logs = Logs::new(
            Arc::new(world.store.with_faults(Arc::new(faults))),
            Arc::new(NoCopies),
            move || !claims.replaced.load(Ordering::Relaxed),
        );
        let mut config = FastPathConfig {
            namespace_names: Some(Arc::new(Names)),
            clock: Some(world.clock.clone()),
            ..FastPathConfig::default()
        };
        config.nexus.completions = Arc::new(Receiver {
            world: world.itself.clone(),
            reach: reach.clone(),
        });
        let fast = FastPath::new(logs.clone(), config, HistoryWaitRegistry::default());
        logs.open();
        Arc::new(Self {
            fast: fast.expect("the fast path has its components"),
            reach,
        })
    }

    /// Wait until its clients have lost it.
    pub(super) async fn is_gone(&self) {
        self.reach.gone.cancelled().await;
    }

    /// Another server has the logs now, so this one may come back.
    fn may_return(&self) {
        if self.reach.returns.load(Ordering::Relaxed) {
            self.reach.cut_off.store(false, Ordering::Relaxed);
        }
    }
}

/// What happens at a step of the store.
fn turn(world: Weak<World>, reach: Arc<Reach>, call: Call<'_>, step: At) -> Turn {
    let log = match call {
        Call::Append(append) => Some(append.log),
        _ => None,
    };
    Box::pin(async move {
        let world = world.upgrade()?;
        // One without the claim asks for the logs now and then, until its process is stopped.
        if !reach.replaced.load(Ordering::Relaxed) {
            world.calls.fetch_add(1, Ordering::Relaxed);
        }
        match (log, step) {
            (Some(_), At::Sent) => {
                let takes = lock(&world.weather).an_append_takes();
                sleep(takes).await;
            }
            (Some(log), At::Written) => Truth::read(&world.truth, &world.store, log).await,
            _ => {}
        }
        let wrong = lock(&world.weather).goes_wrong(&reach, step);
        wrong.then_some(Fault::NoAnswer)
    })
}

impl Weather {
    fn an_append_takes(&mut self) -> Duration {
        let now = Instant::now();
        if now >= self.slow_until {
            return Duration::from_millis(5);
        }
        self.last = now;
        Duration::from_secs(2)
    }

    fn goes_wrong(&mut self, reach: &Reach, step: At) -> bool {
        let now = Instant::now();
        if !reach.gone.is_cancelled()
            && let Some((steps, then)) = self.crash.take()
        {
            if steps > 0 {
                self.crash = Some((steps - 1, then));
            } else {
                self.last = now;
                let returns = then == Afterwards::Returns;
                reach.returns.store(returns, Ordering::Relaxed);
                let cut_off = then != Afterwards::GoesOn;
                reach.cut_off.store(cut_off, Ordering::Relaxed);
                reach.gone.cancel();
            }
        }
        if reach.cut_off.load(Ordering::Relaxed) {
            return true;
        }
        let loses = step == At::Written && self.loses > 0;
        self.loses -= u32::from(loses);
        let wrong = loses || now < self.down_until;
        if wrong {
            self.last = now;
        }
        wrong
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

/// Whoever wants to hear of the end of a workflow. If the address has an odd number, nobody has
/// time at the first call.
struct Receiver {
    world: Weak<World>,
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
        _links: &[Link],
    ) -> Result<CompletionDeliveryOutcome> {
        let world = self.world.upgrade();
        let reaches = !self.reach.cut_off.load(Ordering::Relaxed);
        let Some(world) = world.filter(|_| reaches) else {
            return std::future::pending().await;
        };
        let ended = lock(&world.truth)
            .workflows()
            .any(|(_, it)| it.ends_for_good() && urls_of(it).any(|it| it == url));
        if !ended {
            world.is_wrong(format!("{url} hears {completion:?} too early"));
        }
        let mut heard = lock(&world.heard);
        let times = heard.entry(url.to_owned()).or_default();
        *times += 1;
        Ok(
            match *times == 1 && url.ends_with(['1', '3', '5', '7', '9']) {
                true => CompletionDeliveryOutcome::RetryableError {
                    detail: "busy".into(),
                },
                false => CompletionDeliveryOutcome::Delivered,
            },
        )
    }
}

/// The addresses that want to hear of the end of `it`. It had them from the beginning.
fn urls_of(it: &Workflow) -> impl Iterator<Item = &str> {
    let callbacks = it.versions[0].state.completion_callbacks.iter();
    callbacks.map(|callback| match &callback.spec {
        CallbackSpec::Nexus { url, .. } => url.as_str(),
    })
}

impl World {
    pub(super) async fn new() -> Arc<Self> {
        let (began, instant) = (OffsetDateTime::now_utc(), Instant::now());
        let clock = move || {
            let now = began + instant.elapsed();
            i64::try_from(now.unix_timestamp_nanos()).expect("it is before the year 2262")
        };
        // Nothing has gone wrong yet.
        let last = instant.checked_sub(2 * HANGOVER).unwrap_or(instant);
        let world = Arc::new_cyclic(|itself| Self {
            store: InMemoryFastPathStore::default(),
            truth: Mutex::default(),
            clock: Arc::new(clock),
            weather: Mutex::new(Weather {
                down_until: instant,
                slow_until: instant,
                loses: 0,
                crash: None,
                last,
            }),
            known: Mutex::default(),
            found: Mutex::default(),
            server: watch::Sender::new(None),
            busy: Mutex::default(),
            made: AtomicU64::default(),
            calls: AtomicU64::default(),
            heard: Mutex::default(),
            handed_out: Mutex::default(),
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
                self.agrees(&server);
                for server in before.drain(..) {
                    server.may_return();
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
    /// durable change has made it, and nothing is there that isn't durable.
    fn agrees(&self, server: &Server) {
        let truth = lock(&self.truth);
        let holds = truth.runs();
        let tables = server.fast.logs().residents();
        let mut memory = BTreeMap::<RunKey, State>::new();
        for log in 0..LOGS {
            memory.append(&mut states_of(&tables.table(log)));
        }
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
            found.insert(run, number);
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

    fn had_trouble(&self) -> bool {
        lock(&self.weather).last.elapsed() <= HANGOVER
    }

    /// Whether some workflow has had a task that came to nothing.
    fn has_given_a_task_up(&self) -> bool {
        let truth = lock(&self.truth);
        let mut workflows = truth.workflows();
        workflows.any(|(_, it)| it.has(it.now(), gives_a_task_up))
    }

    /// What a server answers. As a client does it, `call` is sent again if the server is gone or
    /// if it can't answer because of an outage.
    pub(super) async fn ask<T, F>(&self, call: impl Fn(Arc<FastPath>) -> F) -> Answer<T>
    where
        F: Future<Output = Result<T>>,
    {
        loop {
            let known = lock(&self.known).clone();
            let server = self.server.borrow().clone();
            let server = server.expect("there was one from the beginning");
            let answer = tokio::select! {
                biased;
                () = server.is_gone() => None,
                answer = call(server.fast.clone()) => Some(answer),
            };
            match answer {
                // A server that fails the task of a worker forgets the updates that the worker hasn't
                // seen, and the client sends its own again (`respondworkflowtaskcompleted/api.go:492`,
                // `update/abort_reason.go:86-103` @ v1.32.0).
                Some(Err(error))
                    if error.is::<UpdateAbortedByServer>() && self.has_given_a_task_up() => {}
                Some(Err(error)) if is_outage(&error) => {
                    assert!(self.had_trouble(), "{error:?} although all is well");
                }
                Some(what) => return Answer { known, what },
                None => {}
            }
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
        let server = self.server.borrow().clone();
        let server = server.expect("there was one from the beginning");
        lock(&self.weather).last = Instant::now();
        tokio::select! {
            () = server.is_gone() => {}
            () = server.fast.logs().shut_down() => {}
        }
        lock(&self.weather).last = Instant::now();
        server.reach.gone.cancel();
    }

    /// Nothing goes wrong any more.
    pub(super) fn heals(&self) {
        let mut weather = lock(&self.weather);
        let now = Instant::now();
        weather.down_until = now;
        weather.slow_until = now;
        weather.loses = 0;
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
        let (truth, heard) = (lock(&self.truth), lock(&self.heard));
        let mut late = Vec::new();
        // What has just come up may still be on its way.
        let due = self.now() - Duration::from_secs(10);
        for (run, it) in truth.workflows() {
            let whats = match it.state().closed_at {
                None => late_while_open(&truth, it, due),
                Some(closed_at) if closed_at < due => late_after_close(&truth, it, &heard),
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
        for (run, it) in lock(&self.truth).workflows() {
            adds_up(run, it);
        }
        let mut servers = self.server.subscribe();
        servers.mark_unchanged();
        self.clone().restarts().await;
        let changed = servers.changed().await;
        assert!(changed.is_ok(), "the world has the sender");
        self.check();
        sleep(Duration::from_secs(60)).await;
        let calls = self.calls.load(Ordering::Relaxed);
        sleep(Duration::from_secs(3600)).await;
        let more = self.calls.load(Ordering::Relaxed) - calls;
        assert_eq!(more, 0, "the store is called although nothing happens");
        self.check();
    }
}

/// What was due before `now` and isn't done, for a run that is open.
fn late_while_open(truth: &Truth, it: &Workflow, now: OffsetDateTime) -> Vec<String> {
    let state = it.state();
    let mut late = Vec::new();
    let mut due = |what: String, at: Option<OffsetDateTime>| {
        if at.is_some_and(|at| at < now) {
            late.push(format!("{what} was due at {at:?}"));
        }
    };
    for timer in state.timers.values() {
        due(format!("timer {}", timer.timer_id), Some(timer.fire_at));
    }
    // The first task of a run that tries again comes after a pause, and the time that the run has
    // begins with it (`mutable_state_impl.go:3070-3077`, `task_generator.go:384-403` @ v1.32.0).
    let begins = state.started_at + state.workflow_start_delay.unwrap_or_default();
    let runs_until = state.workflow_run_timeout;
    let runs_until = runs_until.filter(|limit| !limit.is_zero());
    due("the run".into(), runs_until.map(|it| begins + it));
    let task = state.pending_workflow_task.as_ref();
    // If there is a task for an update when the pause ends, that is all that comes. History never
    // hears of it if the worker refuses the update (`executeWorkflowBackoffTimerTask`,
    // `timer_queue_active_task_executor.go:517-521` @ v1.32.0).
    let had_a_task = it.versions.iter().any(|version| {
        let mut timers = version.state.timers.values();
        let pauses = timers.any(|timer| timer.started_event_id == 0);
        version.state.pending_workflow_task.is_some() && !pauses
    });
    if !had_a_task {
        due("its first task".into(), Some(begins));
    }
    let started = task.and_then(|task| task.started_at);
    // The fourth attempt has five seconds more, and each one after it twice as much more as the one
    // before. What counts is the attempt that was scheduled, also if its start has made a first
    // one of it (`workflow_task_state_machine.go:571-590,1465-1488` @ v1.32.0).
    let tasks = it.versions.iter().rev();
    let tasks = tasks.map_while(|version| version.state.pending_workflow_task.as_ref());
    let same = tasks.take_while(|it| task.is_some_and(|task| task.logical_seq == it.logical_seq));
    let more = match same.last().map_or(1, |task| task.attempt) {
        ..4 => 0,
        attempt => 5 * 2_i64.pow(attempt.min(20) - 4),
    };
    let limit = state.workflow_task_timeout + time::Duration::seconds(more.min(600));
    due("the task".into(), started.map(|at| at + limit));
    for activity in state.activities.values() {
        let limit = activity.start_to_close_timeout;
        let until = activity.started_at.zip(limit).map(|(at, it)| at + it);
        due(format!("activity {}", activity.activity_id), until);
    }

    let calls = state.pending_external_signals.len() + state.pending_external_cancels.len();
    if calls > 0 {
        late.push(format!("{calls} calls to other workflows"));
    }
    for child in state.children.values() {
        let name = (child.namespace_id, child.child_workflow_id.0.clone());
        let Some(first) = child
            .child_run_id
            .filter(|_| child.started_event_id.is_some())
        else {
            late.push(format!("the start of {name:?}"));
            continue;
        };
        let last = chain_of(truth, &name, first).next();
        if last.is_none_or(|it| it.ends_for_good() && it.state().closed_at < Some(now)) {
            late.push(format!("the end of {name:?}"));
        }
    }
    late
}

/// What the server should have done for a run that has closed.
fn late_after_close(truth: &Truth, it: &Workflow, heard: &BTreeMap<String, u32>) -> Vec<String> {
    let mut late = Vec::new();
    for effect in &it.now().post_close {
        let CrossRunEffect::ParentClose {
            namespace_id,
            child_workflow_id,
            child_run_id,
            policy,
        } = effect
        else {
            continue;
        };
        let name = (*namespace_id, child_workflow_id.0.clone());
        let mut child = chain_of(truth, &name, *child_run_id).map(Workflow::state);
        if !child.clone().any(|it| it.is_open()) {
            continue;
        }
        let is_done = match policy {
            ParentClosePolicy::Abandon => true,
            // The request goes once, to the run that the child has at that moment, and stays with
            // that run (`transfer_queue_active_task_executor.go:1967-1994`,
            // `requestcancelworkflow/api.go:31-95`, `mutable_state_impl.go:5010` @ v1.32.0). A
            // worker may continue it as a new run all the same, and nobody asks the new one.
            ParentClosePolicy::RequestCancel => child.any(|child| {
                let ran = child.is_open() || child.closed_at >= it.state().closed_at;
                child.cancel_requested && ran
            }),
            ParentClosePolicy::Terminate => false,
        };
        if !is_done {
            late.push(format!("{policy:?} for {name:?}"));
        }
    }
    if it.ends_for_good() {
        let unheard = urls_of(it).filter(|url| {
            let calls = heard.get(*url).copied().unwrap_or_default();
            // The first call of an odd one finds nobody.
            calls <= u32::from(url.ends_with(['1', '3', '5', '7', '9']))
        });
        late.extend(unheard.map(|url| format!("the callback {url}")));
    }
    late
}

/// The runs of the chain that begins with the run `first`, the last one first.
fn chain_of<'a>(
    truth: &'a Truth,
    name: &Name,
    first: RunId,
) -> impl Iterator<Item = &'a Workflow> + Clone {
    let runs = truth.runs_of(name).iter().rev();
    let runs = runs.filter_map(|run| truth.workflow(*run));
    runs.filter(move |it| it.state().first_run() == first)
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
    error.is::<UpdateAbortedByServer>()
        || error
            .downcast_ref::<tonic::Status>()
            .is_some_and(|status| status.code() == tonic::Code::Unavailable)
}
