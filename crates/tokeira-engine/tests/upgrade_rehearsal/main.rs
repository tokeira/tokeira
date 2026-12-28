#![cfg(feature = "dsql-integration")]
//! The tools with which an upgrade is rehearsed on a real database.
//!
//! Each ignored test is one *stage* of a run. A script starts the stages one
//! after another, or side by side, and they share a folder: the recording, the
//! logs of the programs, the addresses of the nodes, the IDs that exist and
//! the signals that were answered. So a stage that fails can be looked at, and
//! a later one doesn't pay for the fill again.
//!
//! | Stage | What it does |
//! |---|---|
//! | `schema` | writes the previous release's schema into an empty database |
//! | `serve` | runs programs of any release until it is stopped, and changes them when a script orders it |
//! | `fill` | makes runs of every kind |
//! | `hold` | leaves workflow tasks unanswered, right before an upgrade |
//! | `load` | starts runs at a steady rate |
//! | `probe` | measures how long each shard takes no writes |
//! | `between` | sends children, signals and cancellations from run to run, and counts each of them on both sides |
//! | `nexus` | leaves Nexus operations open, makes their endpoints again, and completes them |
//! | `watch` | records what the programs say and which rows of the store change |
//! | `balance` | runs nginx in front of the nodes that are ready |
//! | `remember` | saves what the store says before the upgrade |
//! | `finish` | ends the runs that the fill left open |
//! | `compare` | finds what is different from what was remembered |
//! | `summary` | makes tables from the recording |
//!
//! `a_current_node_prepares_beside_a_previous_fleet` isn't a stage. It is a
//! whole test made of the same parts, on a database of its own; see `grow.rs`.
//!
//! Run them with `cargo test`, one by its exact name:
//!
//! ```text
//! cargo test -p tokeira-engine --features dsql-integration \
//!   --test upgrade_rehearsal -- --ignored --exact fill
//! ```
//!
//! **Not with nextest:** its profile for live suites ends a test after forty
//! minutes, and a stage takes as long as its run does. The variables stand in
//! `docs/testing/dsql-live-suites.md`.
//!
//! The kit drives programs from outside, through their configuration, their
//! API and the rows of the store. The tests that aren't ignored are the kit's
//! own; they need no database and no built server.

mod balancer;
mod between;
mod compare;
#[path = "../support/excused.rs"]
mod excused;
mod fields;
mod fill;
mod front;
mod grow;
#[path = "../listener_support/mod.rs"]
mod listener_support;
mod load;
mod operations;
mod orders;
mod probe;
mod programs;
mod record;
mod remember;
mod settings;
mod stage;
mod stand_in;
mod store;
mod summary;
mod texts;
mod wait;
mod watch;
mod work;

use std::{
    fs::{self, File},
    future::{Future, pending},
    io::ErrorKind,
    net::{Ipv4Addr, SocketAddr},
    path::{Path, PathBuf},
    process::Command,
    sync::Arc,
    time::Duration,
};

use anyhow::{Context, Result, bail, ensure};
use prost::Message as _;
use serde_json::{Value, json};
use time::OffsetDateTime;
use tokeira_proto::public::temporal::api::{
    history::v1::history_event::Attributes as Event,
    workflowservice::v1::{CountWorkflowExecutionsRequest, DescribeWorkflowExecutionRequest},
};
use tokio::{
    net::TcpSocket,
    sync::oneshot,
    time::{MissedTickBehavior, interval},
};
use tonic::{Code, Status};

use crate::{
    between::Between,
    compare::{Compare, DIFFERENCES},
    fill::{Counts, Fill, IDS, NAMESPACES, Namespace, names, namespaces},
    front::{
        BALANCER, ELSEWHERE, Front, by_http_status, read_addresses, verdict, worth_another_try,
    },
    load::{Load, Loaded},
    operations::{Operations, Part},
    orders::Orders,
    probe::{LONGEST, Probe},
    programs::{NODES, Program, Servers, Signal},
    record::{ANSWERS, Answers, RECORDING, Recorder, replace, replace_bytes},
    remember::REMEMBERED,
    settings::{Dsql, Store},
    stage::{Stage, asked_to_stop},
    stand_in::StandIn,
    wait::until,
    watch::Watch,
    work::{BUFFERED, HOLD, Plan, Workers, execution, history},
};

/// How long one program may take to end in good order. 0.9.1 takes the longest:
/// up to a minute for the calls that it has open, and then up to thirty seconds
/// for its last writes. This release takes at most 70 seconds for both.
const PROGRAM_ENDS: Duration = Duration::from_secs(100);
/// How long the runs of a load may take to complete after the last one was
/// started. A task is given out only by the node that has its queue, and a
/// poll meets that node by chance, so with six nodes one task has waited for
/// 97 seconds. A run has several of them.
const COMPLETING: Duration = Duration::from_secs(300);
/// How long a probe may take to end the runs that it made.
const PROBE_ENDS: Duration = Duration::from_secs(240);
/// How long the stages that only watch may take to end, and what the others
/// get beyond the limits of their own work.
const STOPPING: Duration = Duration::from_secs(10);
/// The file that `serve` keeps while its programs run, with its process ID.
const SERVING: &str = "serving";

/// The right of one `serve` to a run's folder, and the file that says that its
/// programs run. Two of them would write one list of nodes, and the traffic
/// and the watch would lose the programs of the first.
///
/// The right is a lock and not the file: the system ends it with the process,
/// while a file can stay behind, and the process ID in it can by now belong to
/// another process.
struct Serving {
    file: PathBuf,
    _lock: File,
}

impl Serving {
    fn claim(folder: &Path) -> Result<Self> {
        let lock = File::create(folder.join("serve.lock"))?;
        if let Err(error) = lock.try_lock() {
            bail!(
                "another `serve` has its programs in {}: {error}",
                folder.display()
            );
        }
        let serving = Self {
            file: folder.join(SERVING),
            _lock: lock,
        };
        // One that was killed has left its file.
        serving.remove()?;
        Ok(serving)
    }

    fn programs_run(&self) -> Result<()> {
        replace(&self.file, &format!("{}\n", std::process::id()))
    }

    fn remove(&self) -> Result<()> {
        match fs::remove_file(&self.file) {
            Err(error) if error.kind() != ErrorKind::NotFound => {
                Err(error).with_context(|| format!("remove {}", self.file.display()))
            }
            _ => Ok(()),
        }
    }
}

impl Drop for Serving {
    /// However the stage ends, a script that waits for the file to go, and
    /// then deletes the store, mustn't wait for ever.
    fn drop(&mut self) {
        let _ = self.remove();
    }
}

/// The number of pollers in each namespace.
fn pollers() -> Result<usize> {
    settings::value("TOKEIRA_REHEARSAL_POLLERS", 16)
}

/// How long a call is tried before it counts as failed.
fn patience() -> Result<Duration> {
    settings::seconds("TOKEIRA_REHEARSAL_PATIENCE", 70)
}

/// A client of the run's nodes: those the environment names, or else those in
/// the run's folder, which the client then follows.
fn client(stage: &Stage) -> Result<Arc<Front>> {
    let patience = patience()?;
    let file = stage.folder.join(NODES);
    match settings::text("TOKEIRA_REHEARSAL_ADDRESSES") {
        Some(list) => {
            let list: Vec<_> = list.split(',').map(|item| item.trim().to_owned()).collect();
            Front::new(&list, patience, &stage.recorder)
        }
        None => {
            let front = Front::new(&read_addresses(&file)?, patience, &stage.recorder)?;
            // The task ends with the stage's process.
            drop(front.follow(file));
            Ok(front)
        }
    }
}

/// The run's database, or `None` for a store in memory.
fn database() -> Result<Option<Dsql>> {
    Ok(match Store::from_env()? {
        Store::Memory => None,
        Store::Dsql(store) => Some(store),
    })
}

/// Ends after the stage's time, or when the stage is asked to stop.
async fn time_is_up(stage: &Stage, time: Duration) {
    let _ = tokio::time::timeout(time, stage.stop.cancelled()).await;
}

/// A name for the runs of this stage that no other stage has.
fn unique(prefix: &str) -> String {
    format!("{prefix}-{}", OffsetDateTime::now_utc().unix_timestamp())
}

async fn a_stage<F, Fut>(name: &str, grace: Duration, body: F) -> Result<()>
where
    F: FnOnce(Stage) -> Fut,
    Fut: Future<Output = Result<()>>,
{
    let folder = settings::folder()?;
    stage::run(&folder, name, grace, asked_to_stop(), body).await
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "a stage of a live run; see the top of this file"]
async fn schema() -> Result<()> {
    a_stage("schema", Duration::ZERO, |stage| async move {
        let Store::Dsql(store) = Store::from_env()? else {
            bail!("a store in memory has no schema");
        };
        let mut connection = store::connect(&store).await?;
        let (ahead, trip) = store::clock(&mut connection).await?;
        stage.recorder.note(
            "store_clock",
            json!({
                "ahead_ms": ahead,
                "round_trip_ms": u64::try_from(trip.as_millis())?,
            }),
        );
        let version = store::write_previous_schema(&mut connection).await?;
        stage.recorder.note("schema", json!({ "version": version }));
        Ok(())
    })
    .await
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "a stage of a live run; see the top of this file"]
async fn serve() -> Result<()> {
    let plans = settings::required("TOKEIRA_REHEARSAL_PROGRAMS")?
        .split_whitespace()
        .map(str::parse)
        .collect::<Result<Vec<programs::Plan>>>()?;
    ensure!(!plans.is_empty(), "TOKEIRA_REHEARSAL_PROGRAMS names none");
    // The controllers end after all others.
    let grace = PROGRAM_ENDS * 2 + STOPPING;
    a_stage("serve", grace, |stage| async move {
        // Before the programs, so that it goes after them.
        let serving = Serving::claim(&stage.folder)?;
        let mut orders = Orders::open(&stage.folder)?;
        // A new release may first have to bring the store up to date.
        let limit = settings::seconds("TOKEIRA_REHEARSAL_START_SECONDS", 1_200)?;
        let mut servers = Servers::new(
            &stage.folder,
            &stage.recorder,
            Store::from_env()?,
            settings::shards()?,
            settings::text("TOKEIRA_REHEARSAL_START_ADMISSION"),
        );
        for plan in plans {
            // One after another: on an empty store 0.9.1 can lose a node to a
            // conflict with another one that starts beside it.
            let started = tokio::select! {
                started = servers.start(plan, limit) => started.map(|_| ()),
                () = stage.stop.cancelled() => break,
            };
            started?;
        }
        serving.programs_run()?;
        // An order that is under way when the stage has to stop is given up: all
        // programs end now.
        let result = tokio::select! {
            result = attend(&mut servers, &mut orders, &stage.recorder, limit) => result,
            () = stage.stop.cancelled() => Ok(()),
        };
        result.and(servers.stop(PROGRAM_ENDS).await)
    })
    .await
}

/// Keeps the programs and their lists in order, and does what the script says.
/// It ends only when a program does that nobody ended.
async fn attend(
    servers: &mut Servers,
    orders: &mut Orders,
    recorder: &Recorder,
    limit: Duration,
) -> Result<()> {
    let mut look = interval(Duration::from_secs(1));
    look.set_missed_tick_behavior(MissedTickBehavior::Delay);
    loop {
        look.tick().await;
        servers.check()?;
        servers.admit().await?;
        follow(orders, servers, recorder, limit).await?;
    }
}

/// Carries out the next order, if there is one. One that can't be carried out
/// ends nothing: the traffic goes on, and the script decides what to do.
async fn follow(
    orders: &mut Orders,
    servers: &mut Servers,
    recorder: &Recorder,
    limit: Duration,
) -> Result<()> {
    let Some((number, text)) = orders.next()? else {
        return Ok(());
    };
    recorder.note("order", json!({ "number": number, "text": text }));
    let came = match text.parse() {
        Ok(order) => servers.carry_out(order, limit).await,
        Err(error) => Err(error),
    };
    let (done, said) = match &came {
        Ok(said) => (true, said.clone()),
        Err(error) => (false, format!("{error:#}")),
    };
    recorder.note(
        "order_carried_out",
        json!({ "number": number, "done": done, "text": said }),
    );
    orders.carried_out(number, &came)
}

/// A fill as the environment describes it, with its workers.
async fn fill_from_env(stage: &Stage) -> Result<(Fill, Workers)> {
    let front = client(stage)?;
    let namespaces = namespaces(&front).await?;
    let workers = Workers::start(&front, &stage.recorder, &names(&namespaces), pollers()?);
    let fill = Fill {
        front,
        recorder: Arc::clone(&stage.recorder),
        answers: Answers::open(&stage.folder)?,
        namespaces,
        shards: settings::shards()?,
        counts: Counts::read(&settings::required("TOKEIRA_REHEARSAL_RUNS")?)?,
        due: settings::seconds("TOKEIRA_REHEARSAL_DUE_SECONDS", 3_600)?,
        at_once: settings::value("TOKEIRA_REHEARSAL_AT_ONCE", 64)?,
        store: database()?,
    };
    Ok((fill, workers))
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "a stage of a live run; see the top of this file"]
async fn fill() -> Result<()> {
    a_stage("fill", Duration::ZERO, |stage| async move {
        let (fill, _workers) = fill_from_env(&stage).await?;
        fill.run(&stage.folder).await.map(drop)
    })
    .await
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "a stage of a live run; see the top of this file"]
async fn hold() -> Result<()> {
    a_stage("hold", Duration::ZERO, |stage| async move {
        let (fill, _workers) = fill_from_env(&stage).await?;
        let held = fill.hold_again().await?;
        stage.recorder.note("held", json!({ "runs": held }));
        Ok(())
    })
    .await
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "a stage of a live run; see the top of this file"]
async fn load() -> Result<()> {
    // Long enough for a start and its signal under way, and for the runs to
    // complete. A load that is cut off can't say how many runs it started.
    let grace = patience()? * 2 + COMPLETING + STOPPING;
    a_stage("load", grace, |stage| async move {
        let front = client(&stage)?;
        front.record_each();
        let namespaces = names(&namespaces(&front).await?);
        let _workers = Workers::start(&front, &stage.recorder, &namespaces, pollers()?);
        let load = Load {
            front,
            recorder: Arc::clone(&stage.recorder),
            answers: Answers::open(&stage.folder)?,
            namespaces,
            rate: settings::value("TOKEIRA_REHEARSAL_RATE", 10.0)?,
            name: unique("load"),
            completing: COMPLETING,
        };
        let time = settings::seconds("TOKEIRA_REHEARSAL_SECONDS", 60)?;
        load.run(time_is_up(&stage, time)).await.map(drop)
    })
    .await
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "a stage of a live run; see the top of this file"]
async fn probe() -> Result<()> {
    a_stage("probe", PROBE_ENDS, |stage| async move {
        let time = settings::seconds("TOKEIRA_REHEARSAL_SECONDS", 60)?;
        ensure!(
            time <= LONGEST,
            "a probe runs for {LONGEST:?} at most: a run takes 10,000 signals"
        );
        let front = client(&stage)?;
        let namespace = namespaces(&front).await?.swap_remove(0);
        let probe = Probe {
            front,
            recorder: Arc::clone(&stage.recorder),
            answers: Answers::open(&stage.folder)?,
            namespace,
            shards: settings::shards()?,
            name: unique("probe"),
        };
        probe.run(time_is_up(&stage, time)).await.map(drop)
    })
    .await
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "a stage of a live run; see the top of this file"]
async fn between() -> Result<()> {
    // The starts under way, the senders, the histories and the receivers.
    let grace = patience()? * 2 + COMPLETING * 2 + between::READING + STOPPING;
    a_stage("between", grace, |stage| async move {
        let front = client(&stage)?;
        front.record_each();
        let namespaces = namespaces(&front).await?;
        let _workers = Workers::start(&front, &stage.recorder, &names(&namespaces), pollers()?);
        let between = Between {
            front,
            recorder: Arc::clone(&stage.recorder),
            namespaces,
            shards: settings::shards()?,
            rate: settings::value("TOKEIRA_REHEARSAL_RATE", 2.0)?,
            name: unique("between"),
            completing: COMPLETING,
        };
        let time = settings::seconds("TOKEIRA_REHEARSAL_SECONDS", 60)?;
        let ended = between.run(time_is_up(&stage, time)).await?;
        ensure!(
            ended.wrong.is_empty() && ended.open == 0,
            "{} things are wrong, and {} receivers are open",
            ended.wrong.len(),
            ended.open
        );
        Ok(())
    })
    .await
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "a stage of a live run; see the top of this file"]
async fn nexus() -> Result<()> {
    a_stage("nexus", Duration::ZERO, |stage| async move {
        let part: Part = settings::required("TOKEIRA_REHEARSAL_NEXUS")?.parse()?;
        let blocked = settings::value("TOKEIRA_REHEARSAL_NEXUS_BLOCKED", false)?;
        let front = client(&stage)?;
        let operations = Operations {
            front: Arc::clone(&front),
            recorder: Arc::clone(&stage.recorder),
            namespace: NAMESPACES[0].to_owned(),
        };
        match part {
            Part::Begin => {
                let names = names(&namespaces(&front).await?);
                let _workers = Workers::start(&front, &stage.recorder, &names, pollers()?);
                operations.begin(blocked).await
            }
            // Nothing else may be asked of these nodes: they aren't ready.
            Part::Make => operations.make().await,
            Part::End => {
                // Before anything makes an endpoint.
                operations.list_what_is_left().await?;
                let names = names(&namespaces(&front).await?);
                let workers = Workers::start(&front, &stage.recorder, &names, pollers()?);
                let limit = settings::seconds("TOKEIRA_REHEARSAL_FINISH_SECONDS", 600)?;
                operations.end(workers, blocked, limit).await
            }
        }
    })
    .await
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "a stage of a live run; see the top of this file"]
async fn watch() -> Result<()> {
    a_stage("watch", STOPPING, |stage| async move {
        let watch = Watch {
            folder: stage.folder.clone(),
            recorder: Arc::clone(&stage.recorder),
            store: database()?,
        };
        tokio::select! {
            result = watch.run() => result,
            () = stage.stop.cancelled() => Ok(()),
        }
    })
    .await
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "a stage of a live run; see the top of this file"]
async fn balance() -> Result<()> {
    a_stage("balance", STOPPING, |stage| async move {
        let nginx = PathBuf::from(settings::required("TOKEIRA_NGINX")?);
        ensure!(
            nginx.is_file(),
            "TOKEIRA_NGINX: no file at {}",
            nginx.display()
        );
        tokio::select! {
            result = balancer::balance(&stage.folder, &stage.recorder, &nginx) => result,
            () = stage.stop.cancelled() => Ok(()),
        }
    })
    .await
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "a stage of a live run; see the top of this file"]
async fn remember() -> Result<()> {
    a_stage("remember", Duration::ZERO, |stage| async move {
        let front = client(&stage)?;
        let names = names(&namespaces(&front).await?);
        let most = settings::value("TOKEIRA_REHEARSAL_REMEMBER", 2_000)?;
        remember::remember(&front, &stage.recorder, &names, &stage.folder, most)
            .await
            .map(drop)
    })
    .await
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "a stage of a live run; see the top of this file"]
async fn finish() -> Result<()> {
    a_stage("finish", Duration::ZERO, |stage| async move {
        let front = client(&stage)?;
        let names = names(&namespaces(&front).await?);
        let _workers = Workers::start(&front, &stage.recorder, &names, pollers()?);
        let limit = settings::seconds("TOKEIRA_REHEARSAL_FINISH_SECONDS", 600)?;
        let store = database()?;
        compare::finish(
            &front,
            &stage.recorder,
            &stage.folder,
            limit,
            store.as_ref(),
        )
        .await
    })
    .await
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "a stage of a live run; see the top of this file"]
async fn compare() -> Result<()> {
    a_stage("compare", Duration::ZERO, |stage| async move {
        let compare = Compare {
            front: client(&stage)?,
            recorder: Arc::clone(&stage.recorder),
            store: database()?,
        };
        let differences = compare.run(&stage.folder).await?;
        ensure!(
            differences.is_empty(),
            "{} differences; they stand in {}",
            differences.len(),
            stage.folder.join(DIFFERENCES).display()
        );
        Ok(())
    })
    .await
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "a stage of a live run; see the top of this file"]
async fn summary() -> Result<()> {
    a_stage("summary", Duration::ZERO, |stage| async move {
        summary::take_lines(&stage.folder, &stage.recorder)?;
        summary::write(&stage.folder).map(drop)
    })
    .await
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs an empty DSQL database and the servers of both releases"]
async fn a_current_node_prepares_beside_a_previous_fleet() -> Result<()> {
    a_stage(grow::STAGE, STOPPING, |stage| async move {
        let store = database()?.context("a fleet needs a database")?;
        let admission = settings::text("TOKEIRA_REHEARSAL_START_ADMISSION");
        grow::run(&stage, store, settings::shards()?, admission, patience()?).await
    })
    .await
}

/// The kit in front of a fleet that stands in for a real one.
struct Trial {
    fleet: StandIn,
    folder: tempfile::TempDir,
    recorder: Arc<Recorder>,
    front: Arc<Front>,
    answers: Arc<Answers>,
    namespaces: Vec<Namespace>,
}

const SHARDS: u32 = 32;
/// Every wait of a test: far above what it takes, so that only a hang meets it.
const STEP: Duration = Duration::from_secs(60);
const LOOK: Duration = Duration::from_millis(20);

impl Trial {
    async fn start() -> Result<Self> {
        let fleet = StandIn::start(3, SHARDS).await?;
        let folder = tempfile::tempdir()?;
        let recorder = Recorder::open(folder.path(), "trial")?;
        let front = Front::new(fleet.addresses(), STEP, &recorder)?;
        Ok(Self {
            namespaces: namespaces(&front).await?,
            answers: Answers::open(folder.path())?,
            fleet,
            folder,
            recorder,
            front,
        })
    }

    fn workers(&self) -> Workers {
        Workers::start(&self.front, &self.recorder, &names(&self.namespaces), 8)
    }

    fn fill(&self, counts: Counts, due: Duration) -> Fill {
        Fill {
            front: Arc::clone(&self.front),
            recorder: Arc::clone(&self.recorder),
            answers: Arc::clone(&self.answers),
            namespaces: self.namespaces.clone(),
            shards: SHARDS,
            counts,
            due,
            at_once: 16,
            store: None,
        }
    }

    fn load(&self, rate: f64) -> Load {
        Load {
            front: Arc::clone(&self.front),
            recorder: Arc::clone(&self.recorder),
            answers: Arc::clone(&self.answers),
            namespaces: names(&self.namespaces),
            rate,
            name: "load".to_owned(),
            completing: STEP,
        }
    }

    /// Waits until the traffic has started this many runs.
    async fn starts(&self, least: u64) {
        until(STEP, LOOK, format!("{least} starts"), || async {
            let calls = self.front.calls("StartWorkflowExecution").calls;
            Ok(if calls >= least {
                Ok(())
            } else {
                Err(format!("{calls}"))
            })
        })
        .await
        .expect("the load starts runs");
    }

    /// Waits until this many runs of loads have completed. A test that waited
    /// until so many are open would go on too early: a run is counted only a
    /// moment after its start.
    async fn completes(&self, runs: u64) -> Result<()> {
        let runs = i64::try_from(runs)?;
        until(STEP, LOOK, format!("{runs} completed runs"), || async {
            let mut completed = 0;
            for namespace in &self.namespaces {
                let request = CountWorkflowExecutionsRequest {
                    namespace: namespace.name.clone(),
                    query: "WorkflowType = 'load' AND ExecutionStatus = 'Completed'".to_owned(),
                };
                completed += self.front.call(request).await?.count;
            }
            Ok(if completed == runs {
                Ok(())
            } else {
                Err(format!("{completed}"))
            })
        })
        .await
    }

    /// The lines of the recording with this event.
    fn events(&self, event: &str) -> Result<Vec<Value>> {
        let text = fs::read_to_string(self.folder.path().join(RECORDING))?;
        let lines = text.lines().map(serde_json::from_str::<Value>);
        Ok(lines
            .collect::<serde_json::Result<Vec<_>>>()?
            .into_iter()
            .filter(|line| line["event"] == event)
            .collect())
    }

    /// How many runs the store holds, without those that a schedule starts.
    async fn runs(&self) -> Result<i64> {
        let mut runs = 0;
        for namespace in &self.namespaces {
            let request = CountWorkflowExecutionsRequest {
                namespace: namespace.name.clone(),
                query: "WorkflowType != 'scheduled'".to_owned(),
            };
            runs += self.front.call(request).await?.count;
        }
        Ok(runs)
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_fill_can_be_repeated() -> Result<()> {
    let trial = Trial::start().await?;
    let _workers = trial.workers();
    let fill = trial.fill(Counts::of(100), Duration::from_secs(3_600));
    let folder = trial.folder.path();
    // The 100, a child for each of the 9 rich ones, two more runs for each of
    // the 6 that continue as new, 4 pairs with a Nexus operation, 4 versioned.
    let expected = 100 + 9 + 12 + 8 + 4;
    let mut files = Vec::new();
    for (started, existed) in [(100, 0), (0, 100)] {
        let filled = fill.run(folder).await?;
        assert_eq!((filled.started, filled.existed), (started, existed));
        files.push(fs::read_to_string(folder.join(IDS))?);
        // The read model follows the runs after a moment.
        until(STEP, LOOK, format!("{expected} runs"), || async {
            let runs = trial.runs().await?;
            Ok(if runs == expected {
                Ok(())
            } else {
                Err(format!("{runs}"))
            })
        })
        .await?;
    }
    assert_eq!(files[0], files[1], "the files of IDs differ");

    // The signal behind the held task is in the buffer and not in the history.
    let held = history(&trial.front, "rehearsal-1", execution("rich-open-000001")).await?;
    let signals: Vec<_> = held
        .iter()
        .filter_map(|event| match &event.attributes {
            Some(Event::WorkflowExecutionSignaledEventAttributes(signal)) => {
                Some(signal.signal_name.as_str())
            }
            _ => None,
        })
        .collect();
    assert_eq!(signals, [HOLD]);
    let answered = fs::read_to_string(folder.join(ANSWERS))?;
    assert_eq!(answered.matches(BUFFERED).count(), 1, "{answered}");
    let wrong = trial.events("task_failed")?;
    assert!(wrong.is_empty(), "{wrong:?}");
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_probe_finds_a_gap() -> Result<()> {
    let trial = Trial::start().await?;
    let probe = Probe {
        front: Arc::clone(&trial.front),
        recorder: Arc::clone(&trial.recorder),
        answers: Arc::clone(&trial.answers),
        namespace: trial.namespaces[0].clone(),
        shards: SHARDS,
        name: "probe".to_owned(),
    };
    let (refused, moved, silent) = (7, 8, 9);
    // This shard takes its run and then no first signal.
    trial
        .fleet
        .refuse_after_next("StartWorkflowExecution", silent, Duration::from_secs(1));
    let shards = probe
        .run(async {
            // The next signal is taken at once, so no gap tells of this one.
            trial.fleet.break_next("SignalWorkflowExecution");
            trial.fleet.refuse_after_next(
                "SignalWorkflowExecution",
                refused,
                Duration::from_secs(2),
            );
            until(STEP, LOOK, "the gaps", || async {
                let found = trial.events("gap")?.len();
                Ok(if found > 1 && trial.fleet.takes_all() {
                    Ok(())
                } else {
                    // Shard 8 goes from one node to the next all the while.
                    // The probe follows it, so it has no gap.
                    let turn = OffsetDateTime::now_utc().unix_timestamp();
                    trial.fleet.give(moved, usize::try_from(turn)? % 3);
                    Err("none".to_owned())
                })
            })
            .await
            .expect("the probe finds the gaps");
        })
        .await?;
    let gaps: Vec<_> = shards.iter().flat_map(|shard| &shard.gaps).collect();
    assert_eq!(gaps.len(), 2, "{gaps:?}");
    for (gap, (shard, seconds)) in gaps.into_iter().zip([(refused, 2), (silent, 1)]) {
        assert_eq!((gap.shard, gap.ended), (shard, true));
        let off = gap.silent.abs_diff(Duration::from_secs(seconds));
        assert!(off <= Duration::from_millis(300), "{gap:?}");
        assert!(gap.refused <= gap.silent, "{gap:?}");
    }
    // Refusals by nodes that don't own the shard aren't among them.
    let failed = trial.events("probe_failed")?;
    assert_eq!(failed.len(), 1, "{failed:?}");
    assert_eq!(failed[0]["status"], "Internal");
    let taken: u64 = shards.iter().map(|shard| shard.taken).sum();
    let answered = fs::read_to_string(trial.folder.path().join(ANSWERS))?;
    assert_eq!(answered.lines().count() as u64, taken);
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_load_keeps_its_rate_and_counts_its_calls() -> Result<()> {
    let trial = Trial::start().await?;
    let _workers = trial.workers();
    trial.front.record_each();
    // The one call that isn't tried again.
    trial.fleet.break_next("StartWorkflowExecution");
    let loaded = trial.load(50.0).run(trial.starts(100)).await?;
    let starts = trial.front.calls("StartWorkflowExecution");
    assert_eq!((starts.failed(), starts.answers["Internal"]), (1, 1));
    // Two of three nodes don't own a run's shard, and say so.
    assert!(starts.answers[ELSEWHERE] > 0, "{starts:?}");
    assert!(!starts.answers.contains_key("Unavailable"), "{starts:?}");
    // A call that only had to look for its node has no line of its own.
    let held_up = trial.events("call_held_up")?;
    let (went_on, ended): (Vec<_>, Vec<_>) =
        held_up.iter().partition(|call| call["succeeded"] == true);
    assert_eq!(ended.len(), 1, "{held_up:?}");
    assert_eq!(ended[0]["answers"]["Internal"], 1);
    let slow = |call: &&Value| call["longest_ms"].as_u64() >= Some(500);
    assert!(went_on.iter().all(slow), "{went_on:?}");
    assert_eq!(
        loaded,
        Loaded {
            started: starts.succeeded(),
            signalled: starts.succeeded(),
            failed: 1,
            unsent: 0,
            open: 0,
        }
    );
    let failed = trial.events("call_failed")?;
    assert_eq!(failed.len(), 1, "{failed:?}");
    assert_eq!(failed[0]["rpc"], "StartWorkflowExecution");
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn work_between_runs_is_counted_on_both_sides() -> Result<()> {
    let trial = Trial::start().await?;
    let _workers = trial.workers();
    let between = Between {
        front: Arc::clone(&trial.front),
        recorder: Arc::clone(&trial.recorder),
        namespaces: trial.namespaces.clone(),
        shards: SHARDS,
        rate: 50.0,
        name: "between".to_owned(),
        completing: STEP,
    };
    // One start fails for good, so its unit gets no sender.
    trial.fleet.break_next("StartWorkflowExecution");
    let ended = between.run(trial.starts(60)).await?;
    assert_eq!((ended.wrong.clone(), ended.open), (Vec::new(), 0));
    assert_eq!(ended.unstarted, 1);
    // Eight of each: children, their results, signals and cancellations.
    assert!(ended.units > 1, "{ended:?}");
    assert_eq!(ended.pieces, (ended.units - 1) * 32);
    let noted = trial.events("between_ended")?;
    assert_eq!(noted.len(), 1, "{noted:?}");
    assert_eq!(noted[0]["wrong"], 0);
    assert_eq!(trial.events("late")?.len(), ended.late);
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn operations_wait_for_their_workers() -> Result<()> {
    let trial = Trial::start().await?;
    let operations = Operations {
        front: Arc::clone(&trial.front),
        recorder: Arc::clone(&trial.recorder),
        namespace: NAMESPACES[0].to_owned(),
    };
    {
        let _workers = trial.workers();
        operations.begin(false).await?;
        // It is repeated when a step is.
        operations.begin(false).await?;
    }
    operations.make().await?;
    operations.list_what_is_left().await?;
    operations.end(trial.workers(), false, STEP).await?;
    let ended = trial.events("operations_ended")?;
    assert_eq!(ended.len(), 1, "{ended:?}");
    assert_eq!(
        (&ended[0]["completed"], &ended[0]["of"]),
        (&json!(9), &json!(9))
    );
    let lists = trial.events("endpoints")?;
    // Three nodes, before and after, and at the end.
    assert_eq!(lists.len(), 9, "{lists:?}");
    for list in lists {
        let names = list["names"].as_array().context("a list has names")?;
        assert_eq!(names.len(), 6, "{list}");
    }
    let wrong = trial.events("task_failed")?;
    assert!(wrong.is_empty(), "{wrong:?}");
    Ok(())
}

/// Its endpoint is there all the time, so nothing holds the operation back, and
/// it ends before anybody has seen it blocked.
#[tokio::test(flavor = "multi_thread")]
async fn an_operation_that_is_never_blocked_is_named() -> Result<()> {
    let trial = Trial::start().await?;
    let operations = Operations {
        front: Arc::clone(&trial.front),
        recorder: Arc::clone(&trial.recorder),
        namespace: NAMESPACES[0].to_owned(),
    };
    {
        let _workers = trial.workers();
        operations.begin(true).await?;
    }
    let error = operations
        .end(trial.workers(), true, STEP)
        .await
        .err()
        .context("the operation wasn't blocked")?;
    let text = format!("{error:#}");
    assert!(text.contains("has no operation that waits"), "{text}");
    assert_eq!(trial.events("operations_wait")?[0]["waiting"], 9);
    assert!(trial.events("operation_went_on")?.is_empty());
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_call_reaches_the_owner_by_way_of_the_next_node() -> Result<()> {
    let trial = Trial::start().await?;
    for index in 0..30 {
        let id = format!("run-{index}");
        let start = Plan::Waiting { timer: false }.start("rehearsal-0", &id, "waiting");
        trial.front.call(start).await?;
    }
    let starts = trial.front.calls("StartWorkflowExecution");
    assert_eq!((starts.calls, starts.failed()), (30, 0));
    // A client that stayed with one node would ask it again and again; this
    // one has asked each of three nodes after three attempts.
    let attempts: Vec<_> = starts.attempts.keys().copied().collect();
    assert_eq!(attempts, [1, 2, 3], "{starts:?}");
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_store_is_compared_with_its_past() -> Result<()> {
    let trial = Trial::start().await?;
    let folder = trial.folder.path();
    let namespaces = names(&trial.namespaces);
    let _workers = trial.workers();
    let counts = Counts::read("closed:8,waiting:8,rich-closed:2,rich-open:1")?;
    trial
        .fill(counts, Duration::from_secs(5))
        .run(folder)
        .await?;
    let mut remembered =
        remember::remember(&trial.front, &trial.recorder, &namespaces, folder, 2_000).await?;
    // 19 with 2 more for each of the 2 that continue as new, their children,
    // 4 pairs with a Nexus operation, 4 versioned.
    assert_eq!(remembered.runs.len(), 19 + 4 + 3 + 8 + 4);

    // What stands for the upgrade: more runs, and the end of the open ones.
    let calls = trial.front.calls("StartWorkflowExecution").calls;
    trial.load(50.0).run(trial.starts(calls + 20)).await?;
    compare::finish(&trial.front, &trial.recorder, folder, STEP, None).await?;
    let late = &trial.events("finished")?[0]["late"];
    assert_eq!(late, &Value::Null);
    let compare = Compare {
        front: Arc::clone(&trial.front),
        recorder: Arc::clone(&trial.recorder),
        store: None,
    };
    assert_eq!(compare.run(folder).await?, [] as [String; 0]);

    // One answer that no run has, and one other byte in the past: each is one
    // difference with its run's name.
    trial
        .answers
        .note("rehearsal-0", "load-00000004", "go", 4_000_000_000);
    let run = remembered
        .runs
        .iter_mut()
        .find(|run| run.kind == "closed")
        .context("a closed run is remembered")?;
    let changed = format!("{} {}/{}", run.namespace, run.workflow_id, run.run_id);
    // A field that no release knows, behind all others.
    run.events[0].extend([0xf8, 0x7f, 0x01]);
    replace_bytes(&folder.join(REMEMBERED), &remembered.encode_to_vec())?;
    let mut expected = [
        "rehearsal-0 load-00000004: signal go 4000000000 was answered and is lost".to_owned(),
        format!("{changed}: event 1, WorkflowExecutionStarted, says the same in other bytes"),
    ];
    expected.sort();
    assert_eq!(compare.run(folder).await?, expected);
    let written = fs::read_to_string(folder.join(DIFFERENCES))?;
    assert_eq!(written.lines().collect::<Vec<_>>(), expected);
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_comparison_names_what_it_cant_read_and_what_nobody_checked() -> Result<()> {
    let trial = Trial::start().await?;
    let folder = trial.folder.path();
    let _workers = trial.workers();
    trial
        .fill(Counts::read("closed:2")?, STEP)
        .run(folder)
        .await?;
    let spaces = names(&trial.namespaces);
    remember::remember(&trial.front, &trial.recorder, &spaces, folder, 2_000).await?;
    // One run never gets its signal, so it stays open for ever.
    trial.fleet.break_next("SignalWorkflowExecution");
    let mut load = trial.load(50.0);
    load.completing = Duration::ZERO;
    let calls = trial.front.calls("StartWorkflowExecution").calls;
    let loaded = load.run(trial.starts(calls + 5)).await?;
    assert_eq!(loaded.failed, 1);
    trial.completes(loaded.started - 1).await?;
    // A load whose stage was killed.
    trial.recorder.note("load", json!({ "name": "load-9" }));
    let compare = Compare {
        front: Arc::clone(&trial.front),
        recorder: Arc::clone(&trial.recorder),
        store: None,
    };
    trial.fleet.break_next("GetWorkflowExecutionHistory");
    let differences = compare.run(folder).await?;
    let expected = [
        "its history: can't be read: GetWorkflowExecutionHistory failed",
        "load: 1 runs didn't complete, and the start or the signal of 1 failed",
        "load-9: the load broke off",
        "nobody checked that the runs of the fill completed",
    ];
    assert_eq!(differences.len(), expected.len(), "{differences:?}");
    for expected in expected {
        let found = differences.iter().any(|found| found.contains(expected));
        assert!(found, "{expected}: {differences:?}");
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_fill_can_be_repeated_after_its_retries_were_due() -> Result<()> {
    let trial = Trial::start().await?;
    let folder = trial.folder.path();
    let _workers = trial.workers();
    let fill = trial.fill(Counts::read("rich-open:1")?, Duration::from_secs(1));
    fill.run(folder).await?;
    until(STEP, LOOK, "the end of the retried activity", || async {
        let request = DescribeWorkflowExecutionRequest {
            namespace: trial.namespaces[0].name.clone(),
            execution: execution("rich-open-000000"),
        };
        let pending = trial.front.call(request).await?.pending_activities;
        Ok(if pending.len() == 1 {
            Ok(())
        } else {
            Err(format!("{pending:?}"))
        })
    })
    .await?;
    let filled = fill.run(folder).await?;
    assert_eq!((filled.started, filled.existed), (0, 1));
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stage_goes_past_a_node_that_is_gone() -> Result<()> {
    let trial = Trial::start().await?;
    // Taken for as long as the test runs, but nobody listens there. An address that was let
    // go of could be given to a server of another test meanwhile.
    let taken = TcpSocket::new_v4()?;
    taken.bind(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)))?;
    let gone = taken.local_addr()?.to_string();
    let mut addresses = vec![gone.clone()];
    addresses.extend_from_slice(trial.fleet.addresses());
    let front = Front::new(&addresses, STEP, &trial.recorder)?;
    let spaces = names(&namespaces(&front).await?);
    assert_eq!(spaces, names(&trial.namespaces));
    let left_out = trial.events("node_unreachable")?;
    assert_eq!(left_out.len(), 1, "{left_out:?}");
    assert_eq!(left_out[0]["node"], json!(gone));

    let front = Front::new(&[gone], STEP, &trial.recorder)?;
    assert!(front.up().await.is_err(), "nobody is there");
    Ok(())
}

/// A node that is killed takes its open calls with it. A client goes on at the
/// next node, but not for longer than its patience.
#[tokio::test(flavor = "multi_thread")]
async fn a_call_goes_on_after_its_node_was_killed() -> Result<()> {
    let trial = Trial::start().await?;
    let killed = excused::cutting_server().await?.to_string();
    let count = CountWorkflowExecutionsRequest {
        namespace: trial.namespaces[0].name.clone(),
        ..Default::default()
    };
    let rpc = "CountWorkflowExecutions";
    let mut addresses = vec![killed.clone()];
    addresses.extend_from_slice(trial.fleet.addresses());
    let front = Front::new(&addresses, STEP, &trial.recorder)?;
    front.call(count.clone()).await?;
    let answers = front.calls(rpc).answers;
    let expected = ["Ok", "no connection"].map(|answer| (answer.to_owned(), 1));
    assert_eq!(answers, expected.into_iter().collect());
    assert_eq!(trial.events("call_failed")?.len(), 0);

    let front = Front::new(&[killed], Duration::from_secs(1), &trial.recorder)?;
    let failed = front.call(count).await.expect_err("nobody answers");
    assert!(excused::lost_connection(&failed.status), "{failed}");
    assert!(failed.attempts > 1, "{failed}");
    let failed = trial.events("call_failed")?;
    assert_eq!(failed.len(), 1, "{failed:?}");
    assert_eq!(failed[0]["status"], "no connection");
    Ok(())
}

/// nginx sends such a page while it still lists a node that has just ended.
#[test]
fn a_page_of_the_balancer_is_worth_another_try() {
    let page = |http| {
        Status::internal(format!(
            "protocol error: received message with invalid compression flag: 60 (valid flags are \
             0 and 1) while receiving response with status: {http}"
        ))
    };
    let lost = by_http_status(page("502 Bad Gateway"));
    assert!(worth_another_try(&lost), "{lost}");
    assert_eq!(verdict(&lost), BALANCER);
    // A server's own answers stay what they are.
    for status in [page("200 OK"), Status::internal("502 Bad Gateway")] {
        assert_eq!(by_http_status(status).code(), Code::Internal);
    }
    assert_eq!(verdict(&Status::unavailable("")), "Unavailable");
}

#[test]
fn one_serve_has_a_folder_at_a_time() -> Result<()> {
    let folder = tempfile::tempdir()?;
    let file = folder.path().join(SERVING);
    // What one that was killed left behind.
    fs::write(&file, "1\n")?;
    let first = Serving::claim(folder.path())?;
    assert!(!file.exists(), "no program runs yet");
    first.programs_run()?;
    assert!(Serving::claim(folder.path()).is_err());
    assert!(file.exists(), "the refused one took it away");
    drop(first);
    assert!(!file.exists());
    Serving::claim(folder.path()).map(drop)
}

/// Whether the system still knows a process, a dead one that nobody waited
/// for included.
fn exists(pid: u32) -> Result<bool> {
    let asked = Command::new("kill")
        .args(["-0", &pid.to_string()])
        .output()?;
    Ok(asked.status.success())
}

/// Whether a process runs. One that is dead, and that its parent hasn't waited
/// for, doesn't.
fn runs(pid: u32) -> Result<bool> {
    let asked = Command::new("ps")
        .args(["-o", "stat=", "-p", &pid.to_string()])
        .output()?;
    let state = String::from_utf8(asked.stdout)?;
    let state = state.trim();
    Ok(!state.is_empty() && !state.starts_with('Z'))
}

fn sleeper(folder: &Path, recorder: &Arc<Recorder>, supervised: bool) -> Result<Program> {
    let name = if supervised { "supervised" } else { "plain" };
    let args = vec!["600".into()];
    Program::start(
        folder,
        recorder,
        name,
        Path::new("/bin/sleep"),
        args,
        supervised,
    )
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stage_that_ends_early_leaves_no_program() -> Result<()> {
    #[derive(Clone, Copy, Debug)]
    enum End {
        Panic,
        Error,
        AskedToStop,
    }
    for end in [End::Panic, End::Error, End::AskedToStop] {
        let folder = tempfile::tempdir()?;
        let path = folder.path().to_owned();
        let (tell, told) = oneshot::channel();
        let (ask, asked) = oneshot::channel::<()>();
        let stage = tokio::spawn(async move {
            let asked = async {
                let _ = asked.await;
                "the test".to_owned()
            };
            stage::run(&path, "early", Duration::ZERO, asked, |stage| async move {
                let programs = [
                    sleeper(&stage.folder, &stage.recorder, false)?,
                    sleeper(&stage.folder, &stage.recorder, true)?,
                ];
                let pids = programs.each_ref().map(|program| program.pid());
                tell.send(pids).expect("the test listens");
                match end {
                    End::Panic => panic!("the stage panics"),
                    End::Error => bail!("the stage fails"),
                    End::AskedToStop => pending().await,
                }
            })
            .await
        });
        let pids = told.await?;
        for pid in pids {
            assert!(exists(pid.context("it runs")?)? || !matches!(end, End::AskedToStop));
        }
        if matches!(end, End::AskedToStop) {
            ask.send(()).expect("the stage listens");
        }
        match (stage.await, end) {
            (Err(error), End::Panic) => assert!(error.is_panic()),
            (Ok(Err(_)), End::Error | End::AskedToStop) => {}
            (other, _) => bail!("{end:?} came to {other:?}"),
        }
        for pid in pids {
            let pid = pid.context("it ran")?;
            assert!(!exists(pid)?, "{end:?} left process {pid} behind");
        }
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn the_programs_of_a_program_go_with_it() -> Result<()> {
    let folder = tempfile::tempdir()?;
    let recorder = Recorder::open(folder.path(), "trial")?;
    let told = folder.path().join("child");
    // A shell that starts a program and says which process it is.
    let args = vec![
        "-c".into(),
        "sleep 600 & echo $! > \"$0\"; wait".into(),
        told.clone().into(),
    ];
    let shell = Path::new("/bin/sh");
    let program = Program::start(folder.path(), &recorder, "shell", shell, args, false)?;
    let child = until(STEP, LOOK, "the program's own program", || async {
        let text = fs::read_to_string(&told).unwrap_or_default();
        Ok(text
            .trim()
            .parse::<u32>()
            .map_err(|error| error.to_string()))
    })
    .await?;
    assert!(runs(child)?, "it was started");
    drop(program);
    // Nobody here can wait for it: it isn't this process's child.
    until(STEP, LOOK, "its end", || async {
        Ok(if runs(child)? {
            Err("it runs".to_owned())
        } else {
            Ok(())
        })
    })
    .await
}

#[tokio::test(flavor = "multi_thread")]
async fn a_supervised_program_is_started_again() -> Result<()> {
    let folder = tempfile::tempdir()?;
    let recorder = Recorder::open(folder.path(), "trial")?;
    let program = sleeper(folder.path(), &recorder, true)?;
    let first = program.pid();
    program.signal(Signal::Kill)?;
    until(STEP, LOOK, "the second start", || async {
        let (starts, pid) = (program.starts(), program.pid());
        Ok(if starts == 2 && pid.is_some() && pid != first {
            Ok(())
        } else {
            Err(format!("{starts} starts"))
        })
    })
    .await?;
    let second = program.pid().context("it runs")?;
    let (status, _) = program.stop(Signal::Term, STEP).await?;
    assert!(!status.success(), "a signal ended it");
    assert!(!exists(second)?, "it was started a third time");
    assert_eq!(program.starts(), 2);
    Ok(())
}
