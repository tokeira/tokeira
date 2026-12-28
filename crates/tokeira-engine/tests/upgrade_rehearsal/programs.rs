//! Starts and stops programs of any release, in any mixture.
//!
//! A program belongs to the value that started it: when that value goes, by a
//! return, an error or a panic, the program is killed and waited for. A stage
//! that ends early therefore leaves nothing behind that holds a claim or
//! spends a database's capacity.

use std::{
    env,
    ffi::OsString,
    fs::{self, OpenOptions},
    net::{SocketAddr, TcpListener},
    os::unix::process::CommandExt as _,
    path::{Path, PathBuf},
    process::{Child, Command, ExitStatus, Stdio},
    str::FromStr,
    sync::{Arc, Mutex, MutexGuard},
    time::{Duration, Instant},
};

use anyhow::{Context, Result, bail, ensure};
use serde_json::json;
use tokio::{net::TcpStream, task::JoinHandle, time::interval};

use crate::{
    orders::Order,
    record::{LOGS, Recorder, replace},
    settings::{Dsql, Store},
    texts,
    wait::until,
    watch,
};

/// The addresses of a run's nodes, one a line. Stages without a list of their
/// own follow this file, so that nodes can join and leave under their traffic.
pub(crate) const NODES: &str = "nodes.txt";
/// The programs of a run: name, gRPC address and metrics address, one program
/// a line.
pub(crate) const PROGRAMS: &str = "programs.tsv";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Release {
    /// 0.9.1.
    Previous,
    /// The release this kit was built with.
    Current,
    /// A release after it.
    Later,
}

impl Release {
    fn name(self) -> &'static str {
        match self {
            Self::Previous => "previous",
            Self::Current => "current",
            Self::Later => "later",
        }
    }

    fn server(self) -> Result<PathBuf> {
        binary(match self {
            Self::Previous => "TOKEIRA_PREVIOUS_TOKEIRAD",
            Self::Current => "TOKEIRA_CURRENT_TOKEIRAD",
            Self::Later => "TOKEIRA_LATER_TOKEIRAD",
        })
    }

    fn controller(self) -> Result<PathBuf> {
        binary(match self {
            Self::Previous => "TOKEIRA_PREVIOUS_CONTROLLER",
            Self::Current => "TOKEIRA_CURRENT_CONTROLLER",
            Self::Later => "TOKEIRA_LATER_CONTROLLER",
        })
    }
}

fn binary(name: &str) -> Result<PathBuf> {
    let path = PathBuf::from(env::var(name).with_context(|| format!("set {name}"))?);
    ensure!(path.is_file(), "{name}: no file at {}", path.display());
    Ok(path)
}

/// What a program does in a run.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Role {
    /// A fleet's controller. One that replaces another takes its address, by
    /// which the nodes know it: they have that in their configuration.
    Controller { replaces: Option<usize> },
    /// A fleet's node, with the controller it asks, counted from 0.
    Node { controller: usize },
    /// A process that serves a store on its own.
    Alone,
    /// A process that takes over from the one that is running alone.
    Successor,
}

impl Role {
    fn is_controller(self) -> bool {
        matches!(self, Self::Controller { .. })
    }

    fn name(self) -> &'static str {
        match self {
            Self::Controller { .. } => "controller",
            Self::Node { .. } => "node",
            Self::Alone => "alone",
            Self::Successor => "successor",
        }
    }
}

/// A program to start, as `serve` reads it: `<role>:<release>`, then `@1` for
/// a node that asks the second controller or for a controller that takes the
/// place of that one, then `+` for one that is started again whenever it ends.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Plan {
    pub(crate) role: Role,
    pub(crate) release: Release,
    pub(crate) supervised: bool,
}

impl FromStr for Plan {
    type Err = anyhow::Error;

    fn from_str(text: &str) -> Result<Self> {
        let (rest, supervised) = match text.strip_suffix('+') {
            Some(rest) => (rest, true),
            None => (text, false),
        };
        let (rest, controller) = match rest.split_once('@') {
            Some((rest, index)) => {
                let index = index
                    .parse()
                    .with_context(|| format!("{text}: the part after @ is a number"))?;
                (rest, Some(index))
            }
            None => (rest, None),
        };
        let (role, release) = rest
            .split_once(':')
            .with_context(|| format!("{text}: write <role>:<release>"))?;
        let role = match role {
            "controller" => Role::Controller {
                replaces: controller,
            },
            "node" => Role::Node {
                controller: controller.unwrap_or(0),
            },
            "alone" => Role::Alone,
            "successor" => Role::Successor,
            _ => bail!("{text}: a role is controller, node, alone or successor"),
        };
        ensure!(
            controller.is_none() || !matches!(role, Role::Alone | Role::Successor),
            "{text}: a process that runs alone has no controller"
        );
        let release = match release {
            "previous" => Release::Previous,
            "current" => Release::Current,
            "later" => Release::Later,
            _ => bail!("{text}: a release is previous, current or later"),
        };
        Ok(Self {
            role,
            release,
            supervised,
        })
    }
}

#[derive(Clone, Copy, Debug)]
pub(crate) enum Signal {
    /// SIGTERM, which a service manager sends: the program drains and leaves.
    Term,
    /// SIGKILL, which stands for a crash.
    Kill,
}

/// How a program ended.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Exit {
    pub(crate) status: ExitStatus,
    /// When this process noticed, at most [`LOOK`] after the end.
    pub(crate) at: Instant,
}

/// How often a program is looked at.
const LOOK: Duration = Duration::from_millis(20);
/// The least time between two starts of a supervised program. One that can't
/// start would else fill its log, and the disk, in minutes.
const RESTART: Duration = Duration::from_secs(1);
/// How long the system may take to end a program that got SIGKILL.
const KILLED: Duration = Duration::from_secs(10);

#[derive(Debug)]
struct State {
    child: Option<Child>,
    started: Instant,
    starts: u32,
    exit: Option<Exit>,
    supervised: bool,
}

#[derive(Debug)]
struct Shared {
    name: String,
    binary: PathBuf,
    args: Vec<OsString>,
    log: PathBuf,
    recorder: Arc<Recorder>,
    /// The child's exit is read, and its process ID given a signal, only with
    /// this lock. An ID is free for another process once its exit was read, so
    /// a signal without the lock could reach a stranger.
    state: Mutex<State>,
}

impl Shared {
    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().expect("no panic holds a program's state")
    }

    fn spawn(&self) -> Result<Child> {
        let log = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.log)
            .with_context(|| format!("open {}", self.log.display()))?;
        Command::new(&self.binary)
            .args(&self.args)
            // These would change the address in the configuration.
            .env_remove("TOKEIRA_NODE_HOST")
            .env_remove("TOKEIRA_NODE_PORT")
            // The controller reads its filter here, a server in its file.
            .env("RUST_LOG", texts::LOG_FILTER)
            // A log is read by programs, and colours would stand between a
            // field's name and its value.
            .env("NO_COLOR", "1")
            // A group of its own, with which its children go too; see `drop`.
            .process_group(0)
            .stdin(Stdio::null())
            .stdout(log.try_clone()?)
            .stderr(log)
            .spawn()
            .with_context(|| format!("start {}", self.binary.display()))
    }

    fn started(&self, state: &mut State, child: Child) {
        state.starts += 1;
        state.started = Instant::now();
        state.exit = None;
        self.recorder.note(
            "program_started",
            json!({ "program": self.name, "pid": child.id(), "starts": state.starts }),
        );
        state.child = Some(child);
    }

    /// Notices an end, and starts a supervised program again. It returns
    /// false once there is nothing more to look at.
    fn look(&self) -> bool {
        let mut state = self.state();
        if let Some(child) = state.child.as_mut() {
            match child.try_wait() {
                Ok(None) => return true,
                Ok(Some(status)) => self.ended(&mut state, status),
                Err(error) => {
                    self.recorder.note(
                        "program_unreadable",
                        json!({ "program": self.name, "error": error.to_string() }),
                    );
                    return true;
                }
            }
        }
        if !state.supervised {
            return false;
        }
        if state.started.elapsed() >= RESTART {
            match self.spawn() {
                Ok(child) => self.started(&mut state, child),
                Err(error) => {
                    self.recorder.note(
                        "program_not_started",
                        json!({ "program": self.name, "error": format!("{error:#}") }),
                    );
                    // The next try is a second away, like the next start.
                    state.started = Instant::now();
                }
            }
        }
        true
    }

    fn ended(&self, state: &mut State, status: ExitStatus) {
        let ran = state.started.elapsed();
        state.child = None;
        state.exit = Some(Exit {
            status,
            at: Instant::now(),
        });
        self.recorder.note(
            "program_ended",
            json!({
                "program": self.name,
                "exit": status.to_string(),
                "ran_ms": u64::try_from(ran.as_millis()).unwrap_or(u64::MAX),
                "supervised": state.supervised,
            }),
        );
    }
}

/// A program that runs until it ends, is stopped, or its value goes.
#[derive(Debug)]
pub(crate) struct Program {
    shared: Arc<Shared>,
    watch: JoinHandle<()>,
}

impl Program {
    /// Starts any program. Its output goes to `<folder>/logs/<name>.log`.
    pub(crate) fn start(
        folder: &Path,
        recorder: &Arc<Recorder>,
        name: &str,
        binary: &Path,
        args: Vec<OsString>,
        supervised: bool,
    ) -> Result<Self> {
        let logs = folder.join(LOGS);
        fs::create_dir_all(&logs).with_context(|| format!("create {}", logs.display()))?;
        let shared = Arc::new(Shared {
            name: name.to_owned(),
            binary: binary.to_owned(),
            args,
            log: logs.join(format!("{name}.log")),
            recorder: Arc::clone(recorder),
            state: Mutex::new(State {
                child: None,
                started: Instant::now(),
                starts: 0,
                exit: None,
                supervised,
            }),
        });
        let child = shared.spawn()?;
        shared.started(&mut shared.state(), child);
        let watch = tokio::spawn({
            let shared = Arc::clone(&shared);
            async move {
                let mut tick = interval(LOOK);
                while shared.look() {
                    tick.tick().await;
                }
            }
        });
        Ok(Self { shared, watch })
    }

    pub(crate) fn name(&self) -> &str {
        &self.shared.name
    }

    /// The process that runs now, if one does.
    pub(crate) fn pid(&self) -> Option<u32> {
        self.shared.state().child.as_ref().map(Child::id)
    }

    pub(crate) fn starts(&self) -> u32 {
        self.shared.state().starts
    }

    /// Sends a signal and goes on. A supervised program comes back after it.
    pub(crate) fn signal(&self, signal: Signal) -> Result<()> {
        let mut state = self.shared.state();
        self.send(&mut state, signal)
    }

    fn send(&self, state: &mut State, signal: Signal) -> Result<()> {
        let name = self.name();
        let Some(child) = state.child.as_mut() else {
            bail!("{name} isn't running; it ended with {:?}", state.exit);
        };
        self.shared.recorder.note(
            "program_signalled",
            json!({ "program": name, "signal": format!("{signal:?}") }),
        );
        match signal {
            Signal::Kill => child.kill().with_context(|| format!("kill {name}")),
            Signal::Term => {
                // The standard library sends no other signal than SIGKILL.
                let sent = Command::new("kill")
                    .arg("-TERM")
                    .arg(child.id().to_string())
                    .status()?;
                ensure!(sent.success(), "send SIGTERM to {name}: {sent}");
                Ok(())
            }
        }
    }

    /// Ends the program for good and returns how it ended and how long that
    /// took from the signal.
    pub(crate) async fn stop(
        &self,
        signal: Signal,
        limit: Duration,
    ) -> Result<(ExitStatus, Duration)> {
        let sent = self.begin_stop(signal)?;
        self.ended(signal, sent, limit).await
    }

    /// Sends the signal that ends the program for good, and returns when.
    fn begin_stop(&self, signal: Signal) -> Result<Instant> {
        let sent = Instant::now();
        let mut state = self.shared.state();
        state.supervised = false;
        self.send(&mut state, signal)?;
        Ok(sent)
    }

    /// Waits for the end after the signal that was sent then.
    async fn ended(
        &self,
        signal: Signal,
        sent: Instant,
        limit: Duration,
    ) -> Result<(ExitStatus, Duration)> {
        let what = format!("{} to end after {signal:?}", self.name());
        let exit = until(limit, LOOK, what, || async {
            // The watch reads the exit; this only waits for it.
            Ok(self
                .shared
                .state()
                .exit
                .ok_or_else(|| "it still runs".to_owned()))
        })
        .await?;
        Ok((exit.status, exit.at.duration_since(sent)))
    }

    /// Waits until the program takes connections. An end before that is an
    /// error, unless the program is started again.
    pub(crate) async fn listening(&self, address: SocketAddr, limit: Duration) -> Result<()> {
        let what = format!("{} to listen on {address}", self.name());
        until(limit, Duration::from_millis(200), what, || async {
            {
                let state = self.shared.state();
                if let (Some(exit), false) = (state.exit, state.supervised) {
                    bail!(
                        "{} ended with {} before it listened; see {}",
                        self.name(),
                        exit.status,
                        self.shared.log.display()
                    );
                }
            }
            Ok(match TcpStream::connect(address).await {
                Ok(_) => Ok(()),
                Err(error) => Err(error.to_string()),
            })
        })
        .await
    }
}

impl Drop for Program {
    fn drop(&mut self) {
        self.watch.abort();
        // After a panic with the lock held the child still has to go.
        let mut state = self
            .shared
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.supervised = false;
        if let Some(mut child) = state.child.take() {
            // The programs that it started go first: nginx's workers outlive
            // a master that is killed. The group has the child's number, which
            // nobody else can get before the wait below.
            let group = format!("-{}", child.id());
            let _ = Command::new("kill")
                .args(["-s", "KILL", "--", &group])
                .output();
            let _ = child.kill();
            // The wait takes the process off the system's list, so that it is
            // gone when this value is. SIGKILL leaves it nothing to wait for.
            let _ = child.wait();
        }
    }
}

/// A Tokeira program with the addresses it was given.
#[derive(Debug)]
pub(crate) struct Server {
    pub(crate) program: Program,
    pub(crate) plan: Plan,
    pub(crate) grpc: SocketAddr,
    pub(crate) metrics: SocketAddr,
    /// It gets no traffic yet: the list of nodes leaves it out.
    waits: bool,
    /// Its end was noticed, and the lists don't name it any more.
    gone: bool,
}

/// The programs of a run on one store.
#[derive(Debug)]
pub(crate) struct Servers {
    folder: PathBuf,
    recorder: Arc<Recorder>,
    store: Store,
    shards: u32,
    /// The start limit's mode for releases that read one; `None` leaves the
    /// release's own default.
    start_admission: Option<String>,
    servers: Vec<Server>,
}

impl Servers {
    pub(crate) fn new(
        folder: &Path,
        recorder: &Arc<Recorder>,
        store: Store,
        shards: u32,
        start_admission: Option<String>,
    ) -> Self {
        Self {
            folder: folder.to_owned(),
            recorder: Arc::clone(recorder),
            store,
            shards,
            start_admission,
            servers: Vec::new(),
        }
    }

    /// Takes a program that has ended out of the lists. It fails for one that
    /// had no reason to end: the store would lose a part of its service that
    /// nobody took away. A process that a successor follows is meant to end.
    pub(crate) fn check(&mut self) -> Result<()> {
        let followed = self
            .servers
            .iter()
            .any(|server| server.plan.role == Role::Successor);
        let mut ended = false;
        for server in &mut self.servers {
            // One that is started again has no process for a moment.
            if server.plan.supervised || server.gone || server.program.pid().is_some() {
                continue;
            }
            server.gone = true;
            ended = true;
            ensure!(
                followed && server.plan.role == Role::Alone,
                "{} ended by itself",
                server.program.name()
            );
        }
        if ended { self.write_lists() } else { Ok(()) }
    }

    /// Starts one program, waits until it takes connections, and adds a node's
    /// address to the run's list. It doesn't wait until the node has shards:
    /// a client can't either.
    pub(crate) async fn start(&mut self, plan: Plan, limit: Duration) -> Result<&Server> {
        let server = self.launch(plan)?;
        server.program.listening(server.grpc, limit).await?;
        self.recorder.note(
            "program_listening",
            json!({
                "program": server.program.name(),
                "grpc": server.grpc.to_string(),
                "metrics": server.metrics.to_string(),
            }),
        );
        self.servers.push(server);
        self.write_lists()?;
        Ok(self.servers.last().expect("pushed above"))
    }

    /// Starts a node that isn't expected to serve, and doesn't wait until it
    /// takes connections: beside an older fleet it may take none for as long
    /// as the store isn't prepared. The watch sees it, and no traffic goes to
    /// it, as a balancer leaves out a node that isn't ready.
    pub(crate) fn join(&mut self, plan: Plan) -> Result<String> {
        let server = self.launch(plan)?;
        let name = server.program.name().to_owned();
        self.servers.push(Server {
            waits: true,
            ..server
        });
        self.write_lists()?;
        Ok(name)
    }

    /// Gives each node that joined its part of the traffic once it says that it
    /// is ready, as a balancer does.
    pub(crate) async fn admit(&mut self) -> Result<()> {
        let mut admitted = false;
        for server in &mut self.servers {
            if !server.waits || server.gone {
                continue;
            }
            if matches!(watch::get(server.metrics, "/readyz").await, Ok((200, _))) {
                server.waits = false;
                admitted = true;
                let name = server.program.name();
                self.recorder
                    .note("program_admitted", json!({ "program": name }));
            }
        }
        if admitted { self.write_lists() } else { Ok(()) }
    }

    /// Does what a script orders, and says what came of it. `limit` is for a
    /// controller to take connections.
    pub(crate) async fn carry_out(&mut self, order: Order, limit: Duration) -> Result<String> {
        match order {
            // The nodes that are started after it look for it at once.
            Order::Start(plan) if plan.role.is_controller() => {
                let server = self.start(plan, limit).await?;
                Ok(server.program.name().to_owned())
            }
            // A node waits for others, and a successor for the process before
            // it, so the script has to go on meanwhile.
            Order::Start(plan) => self.join(plan),
            Order::Stop { names, limit } => self.replace(&names, limit).await,
            Order::Kill(name) => self.crash(&name).await,
        }
    }

    /// Ends programs for good, all at once, as a service manager does: SIGTERM,
    /// and SIGKILL to each that still runs when `limit` is over.
    async fn replace(&mut self, names: &[String], limit: Duration) -> Result<String> {
        let places = names
            .iter()
            .map(|name| self.place(name))
            .collect::<Result<Vec<_>>>()?;
        let mut said = Vec::new();
        let mut wrong = false;
        for (&place, ended) in places.iter().zip(self.end(&places, limit).await) {
            let program = &self.servers[place].program;
            let name = program.name();
            let ended = match ended {
                Ok((status, took)) => Ok(format!("{status} after {} ms", took.as_millis())),
                Err(_) if program.pid().is_some() => program
                    .stop(Signal::Kill, KILLED)
                    .await
                    .map(|(status, _)| format!("{status}, it still ran after {limit:?}")),
                Err(error) => Err(error),
            };
            said.push(match ended {
                Ok(ended) => format!("{name}: {ended}"),
                Err(error) => {
                    wrong = true;
                    format!("{name}: {error:#}")
                }
            });
            self.servers[place].gone = true;
        }
        self.write_lists()?;
        let said = said.join("; ");
        ensure!(!wrong, said);
        Ok(said)
    }

    /// Kills a program. A supervised one comes back.
    async fn crash(&mut self, name: &str) -> Result<String> {
        let place = self.place(name)?;
        let server = &mut self.servers[place];
        if server.plan.supervised {
            server.program.signal(Signal::Kill)?;
            return Ok(format!("{name}: killed, and started again"));
        }
        let (status, _) = server.program.stop(Signal::Kill, KILLED).await?;
        server.gone = true;
        self.write_lists()?;
        Ok(format!("{name}: {status}"))
    }

    /// Where a program stands in the list.
    fn place(&self, name: &str) -> Result<usize> {
        self.servers
            .iter()
            .position(|server| server.program.name() == name)
            .with_context(|| format!("no program is called {name}"))
    }

    /// Sends SIGTERM to these programs at once and waits for all of them until
    /// `limit` is over. Each has its own answer.
    async fn end(&self, places: &[usize], limit: Duration) -> Vec<Result<(ExitStatus, Duration)>> {
        let programs = places.iter().map(|&place| &self.servers[place].program);
        let told: Vec<_> = programs
            .clone()
            .map(|program| program.begin_stop(Signal::Term))
            .collect();
        let over = Instant::now() + limit;
        let mut ended = Vec::new();
        for (program, sent) in programs.zip(told) {
            let left = over.saturating_duration_since(Instant::now());
            ended.push(match sent {
                Ok(sent) => program.ended(Signal::Term, sent, left).await,
                Err(error) => Err(error),
            });
        }
        ended
    }

    /// The address of a controller, by its place in the order of their starts.
    fn controller_address(&self, index: usize) -> Result<SocketAddr> {
        self.servers
            .iter()
            .filter(|server| server.plan.role.is_controller())
            .nth(index)
            .map(|server| server.grpc)
            .with_context(|| format!("controller {index} was never started"))
    }

    /// Ends one program for good, in good order, and takes it off the lists.
    pub(crate) async fn take_away(&mut self, name: &str, limit: Duration) -> Result<()> {
        let place = self.place(name)?;
        let server = &mut self.servers[place];
        let (status, took) = server.program.stop(Signal::Term, limit).await?;
        server.gone = true;
        // It is gone, whatever its exit says of it.
        self.write_lists()?;
        ensure!(
            status.success(),
            "{name} ended with {status} after {took:?}"
        );
        Ok(())
    }

    pub(crate) fn servers(&self) -> &[Server] {
        &self.servers
    }

    fn launch(&self, plan: Plan) -> Result<Server> {
        let name = format!(
            "{}-{}-{}",
            plan.role.name(),
            self.servers.len(),
            plan.release.name()
        );
        let binary = if plan.role.is_controller() {
            plan.release.controller()?
        } else {
            plan.release.server()?
        };
        // The ports are held together until just before the start: the kernel
        // could else give one of them to another program in between.
        let held = (0..3)
            .map(|_| TcpListener::bind("127.0.0.1:0"))
            .collect::<std::io::Result<Vec<_>>>()?;
        let [grpc, metrics, nexus] = [
            held[0].local_addr()?,
            held[1].local_addr()?,
            held[2].local_addr()?,
        ];
        let grpc = match plan.role {
            Role::Controller {
                replaces: Some(index),
            } => {
                let address = self.controller_address(index)?;
                let one = |server: &Server| server.grpc == address && !server.gone;
                ensure!(
                    !self.servers.iter().any(one),
                    "controller {index} hasn't been stopped, and two can't have one address"
                );
                address
            }
            _ => grpc,
        };
        let text = match (&self.store, plan.role) {
            (Store::Memory, Role::Alone) => self.server(plan, grpc, metrics, nexus, None)?,
            (Store::Memory, role) => bail!("{role:?} needs a database"),
            (Store::Dsql(store), Role::Controller { .. }) => self.controller(store, grpc, metrics),
            (Store::Dsql(store), _) => self.server(plan, grpc, metrics, nexus, Some(store))?,
        };
        let config = self.folder.join(format!("{name}.toml"));
        replace(&config, &text)?;
        drop(held);
        let program = Program::start(
            &self.folder,
            &self.recorder,
            &name,
            &binary,
            vec!["--config".into(), config.into()],
            plan.supervised,
        )?;
        Ok(Server {
            program,
            plan,
            grpc,
            metrics,
            waits: false,
            gone: false,
        })
    }

    /// Writes the lists that the other stages follow: the nodes for traffic,
    /// and all programs for the watch and the balancer.
    fn write_lists(&self) -> Result<()> {
        let (mut nodes, mut programs) = (String::new(), String::new());
        for server in &self.servers {
            // One that has ended would cost every call that turns to it a try.
            // One that is started again is listed while it has no process.
            if server.gone || (!server.plan.supervised && server.program.pid().is_none()) {
                continue;
            }
            let Server {
                program,
                plan,
                grpc,
                metrics,
                waits,
                gone: _,
            } = server;
            programs.push_str(&format!("{}\t{grpc}\t{metrics}\n", program.name()));
            if !plan.role.is_controller() && !waits {
                nodes.push_str(&format!("{grpc}\n"));
            }
        }
        replace(&self.folder.join(PROGRAMS), &programs)?;
        replace(&self.folder.join(NODES), &nodes)
    }

    /// Ends all programs, and keeps going after one that doesn't end, so that
    /// the others still leave in good order. It takes `limit` two times at
    /// most: a controller of 0.9.1 doesn't end as long as a node is connected
    /// to it, so the controllers come after all others.
    pub(crate) async fn stop(self, limit: Duration) -> Result<()> {
        let mut late = Vec::new();
        for controllers in [false, true] {
            let places: Vec<_> = (0..self.servers.len())
                .filter(|&place| {
                    let server = &self.servers[place];
                    server.plan.role.is_controller() == controllers
                        && server.program.pid().is_some()
                })
                .collect();
            let ended = self.end(&places, limit).await;
            late.extend(ended.into_iter().filter_map(Result::err));
        }
        let late: Vec<_> = late.iter().map(|error| format!("{error:#}")).collect();
        ensure!(late.is_empty(), "{}", late.join("; "));
        Ok(())
    }

    fn controller(&self, store: &Dsql, grpc: SocketAddr, metrics: SocketAddr) -> String {
        let Dsql {
            endpoint,
            region,
            cluster,
            ..
        } = store;
        let shards = self.shards;
        format!(
            r#"dsql_endpoint = {endpoint:?}
dsql_region = {region:?}
cluster_name = {cluster:?}
grpc_listen_addr = "{grpc}"
metrics_addr = "{metrics}"
[placement]
shard_count = {shards}
bundle_count = {shards}
partition_count = {PARTITIONS}
"#
        )
    }

    fn server(
        &self,
        plan: Plan,
        grpc: SocketAddr,
        metrics: SocketAddr,
        nexus: SocketAddr,
        store: Option<&Dsql>,
    ) -> Result<String> {
        let shards = self.shards;
        let filter = texts::LOG_FILTER;
        let partitions = match store {
            Some(_) => PARTITIONS,
            None => PARTITIONS_IN_MEMORY,
        };
        let store = match store {
            None => "[infrastructure]\nstorage = \"in-memory\"\n".to_owned(),
            Some(Dsql {
                endpoint,
                region,
                table,
                cluster,
            }) => format!(
                r#"[infrastructure]
storage = "dsql"
cluster_name = {cluster:?}
region = {region:?}
[infrastructure.dsql]
endpoint = {endpoint:?}
region = {region:?}
rate_limiter_table = {table:?}
"#
            ),
        };
        let fleet = match plan.role {
            Role::Node { controller } => Some((
                self.controller_address(controller)?,
                self.peer_credential(plan.release)?,
            )),
            _ => None,
        };
        let (peer, controller) = match fleet {
            Some((address, peer)) => (
                format!("[infrastructure.peer]\npath = {peer:?}\n"),
                format!("controller_endpoint = \"http://{address}\"\n"),
            ),
            None => Default::default(),
        };
        // 0.9.1 refuses a field it doesn't know, so each part that only a
        // later release reads stays away from it.
        let newer = plan.release != Release::Previous;
        let admission = match &self.start_admission {
            Some(mode) if newer => texts::start_admission(mode),
            _ => String::new(),
        };
        let successor = match plan.role {
            Role::Successor => texts::SUCCESSOR,
            _ => "",
        };
        Ok(format!(
            r#"{store}{peer}[infrastructure.observability]
log_filter = {filter:?}
[infrastructure.network]
grpc_addr = "{grpc}"
metrics_addr = "{metrics}"
[infrastructure.placement]
{controller}node_host = "127.0.0.1"
shard_count = {shards}
bundle_count = {shards}
partition_count = {partitions}
[policy.nexus_completion]
http_addr = "{nexus}"
system_callback_url = "http://{nexus}"
[policy.compatibility]
enable_standalone_activities = true
{admission}{successor}"#
        ))
    }

    /// The file by which the nodes of a fleet know each other. All nodes of a
    /// run share the first one that was made.
    fn peer_credential(&self, release: Release) -> Result<PathBuf> {
        let path = self.folder.canonicalize()?.join("peer.json");
        if !path.is_file() {
            let made = Command::new(release.server()?)
                .args(["peer-credential", "generate", "--out"])
                .arg(&path)
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .status()?;
            ensure!(made.success(), "make the nodes' shared credential: {made}");
        }
        Ok(path)
    }
}

/// How many queues' homes a node has to look at; the value of both releases'
/// own live tests.
const PARTITIONS: u32 = 4;
/// A store in memory spreads its projections over this many partitions,
/// whatever the configuration says (`partition_for` in
/// `crates/tokeira-storage/src/memory.rs`). A server that reads fewer leaves
/// the other runs out of its lists and counts.
const PARTITIONS_IN_MEMORY: u32 = 16;

/// Adds a program that only sleeps, called after its role. Its address is
/// 127.0.0.1 with its number as the port.
fn asleep(servers: &mut Servers, plan: &str, seconds: &str, waits: bool) -> Result<()> {
    let plan: Plan = plan.parse()?;
    let program = Program::start(
        &servers.folder,
        &servers.recorder,
        plan.role.name(),
        Path::new("/bin/sleep"),
        vec![seconds.into()],
        false,
    )?;
    let port = u16::try_from(servers.servers.len())? + 1;
    let address = SocketAddr::from(([127, 0, 0, 1], port));
    servers.servers.push(Server {
        program,
        plan,
        grpc: address,
        metrics: address,
        waits,
        gone: false,
    });
    Ok(())
}

#[tokio::test]
async fn a_node_that_waits_gets_no_traffic() -> Result<()> {
    let folder = tempfile::tempdir()?;
    let recorder = Recorder::open(folder.path(), "trial")?;
    let mut servers = Servers::new(folder.path(), &recorder, Store::Memory, 1, None);
    asleep(&mut servers, "alone:previous", "600", false)?;
    asleep(&mut servers, "successor:current", "600", true)?;
    servers.write_lists()?;
    let list = |name| fs::read_to_string(folder.path().join(name));
    assert_eq!(list(NODES)?, "127.0.0.1:1\n");
    assert_eq!(list(PROGRAMS)?.lines().count(), 2, "the watch sees both");

    // A program that a signal ends didn't leave in good order. It is off the
    // lists all the same, and nobody misses it afterward.
    let limit = Duration::from_secs(60);
    let left = servers.take_away("successor", limit).await;
    let error = left.expect_err("sleep has no handler for SIGTERM");
    assert!(error.to_string().contains("signal"), "{error}");
    assert_eq!(list(PROGRAMS)?.lines().count(), 1);
    servers.check()
}

#[tokio::test]
async fn orders_change_the_programs_and_the_lists() -> Result<()> {
    let folder = tempfile::tempdir()?;
    let recorder = Recorder::open(folder.path(), "trial")?;
    let mut servers = Servers::new(folder.path(), &recorder, Store::Memory, 1, None);
    for plan in ["controller:previous", "node:previous", "node:current"] {
        asleep(&mut servers, plan, "600", false)?;
    }
    // This one goes on after SIGTERM. `exec` keeps the signal ignored.
    let deaf = "trap '' TERM; echo ready; exec sleep 600";
    servers.servers[2].program = Program::start(
        folder.path(),
        &recorder,
        "deaf",
        Path::new("/bin/sh"),
        vec!["-c".into(), deaf.into()],
        false,
    )?;
    let ready = folder.path().join(LOGS).join("deaf.log");
    let limit = Duration::from_secs(60);
    until(limit, LOOK, "the shell to be deaf to SIGTERM", || async {
        let ready = fs::read_to_string(&ready).unwrap_or_default();
        Ok((!ready.is_empty()).then_some(()).ok_or(ready))
    })
    .await?;
    assert_eq!(servers.controller_address(0)?.port(), 1);
    assert!(servers.controller_address(1).is_err());

    let mut carry_out = async |order: &str| servers.carry_out(order.parse()?, limit).await;
    for order in ["stop 1 node nobody", "kill nobody"] {
        let error = carry_out(order).await.expect_err(order);
        assert_eq!(error.to_string(), "no program is called nobody");
    }
    let ended = carry_out("stop 1 node deaf").await?;
    let (one, other) = ended.split_once("; ").context(ended.clone())?;
    assert!(one.starts_with("node: signal: 15"), "{one}");
    assert!(other.starts_with("deaf: signal: 9"), "{other}");
    assert!(other.ends_with("it still ran after 1s"), "{other}");
    let list = |name| fs::read_to_string(folder.path().join(name));
    assert_eq!(list(NODES)?, "");
    assert_eq!(list(PROGRAMS)?, "controller\t127.0.0.1:1\t127.0.0.1:1\n");
    carry_out("kill controller").await?;
    assert_eq!(list(PROGRAMS)?, "");
    // Nobody misses a program that an order ended.
    servers.check()
}

#[tokio::test]
async fn only_a_process_with_a_successor_may_end() -> Result<()> {
    let folder = tempfile::tempdir()?;
    let recorder = Recorder::open(folder.path(), "trial")?;
    let mut servers = Servers::new(folder.path(), &recorder, Store::Memory, 1, None);
    asleep(&mut servers, "alone:previous", "0", false)?;
    asleep(&mut servers, "successor:current", "600", false)?;
    let limit = Duration::from_secs(60);
    until(limit, LOOK, "the end of the first one", || async {
        let ended = servers.servers[0].program.pid().is_none();
        Ok(ended.then_some(()).ok_or_else(|| "it runs".to_owned()))
    })
    .await?;
    servers.check()?;
    let nodes = fs::read_to_string(folder.path().join(NODES))?;
    assert_eq!(nodes, "127.0.0.1:2\n");
    // The second look has nothing new.
    servers.check()?;

    servers.servers[1].program.stop(Signal::Kill, limit).await?;
    let error = servers.check().expect_err("nobody follows it");
    assert_eq!(error.to_string(), "successor ended by itself");
    Ok(())
}

#[test]
fn a_plan_of_programs_is_read() -> Result<()> {
    let node = |controller| Role::Node { controller };
    let controller = |replaces| Role::Controller { replaces };
    for (text, role, release, supervised) in [
        (
            "controller:previous",
            controller(None),
            Release::Previous,
            false,
        ),
        (
            "controller:current@0",
            controller(Some(0)),
            Release::Current,
            false,
        ),
        ("node:previous", node(0), Release::Previous, false),
        ("node:current@1", node(1), Release::Current, false),
        ("alone:previous+", Role::Alone, Release::Previous, true),
        ("successor:later", Role::Successor, Release::Later, false),
    ] {
        let expected = Plan {
            role,
            release,
            supervised,
        };
        assert_eq!(text.parse::<Plan>()?, expected, "{text}");
    }
    for text in ["node", "node:0.9.1", "alone:current@1", "node:current@x"] {
        assert!(text.parse::<Plan>().is_err(), "{text} was taken");
    }
    Ok(())
}
