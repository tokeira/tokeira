//! The first step of an upgrade, as an operator takes it: nodes of this
//! release start beside a fleet of 0.9.1 that is serving, and the first of them
//! prepares the store.
//!
//! Neither the fleet nor its clients may notice. The new node changes the
//! schema under the older nodes' transactions, and an older node that couldn't
//! renew its leases for some seconds would give up its shards. The new nodes in
//! turn may take nothing: only a controller of 0.9.1 is there. They wait, a
//! balancer gives them no calls, and the operator can take them away again.

use std::{
    collections::{BTreeMap, BTreeSet},
    fmt::Display,
    path::Path,
    sync::Arc,
    time::Duration,
};

use anyhow::{Context, Result, ensure};
use serde_json::{Map, Value, json};
use sqlx::PgConnection;
use time::{OffsetDateTime, format_description::well_known::Rfc3339};
use tokeira_storage::dsql::{MINIMUM_SERVED_VERSION, MigrationRunner};
use tokio::{task::JoinSet, time::interval};
use tokio_util::sync::CancellationToken;

use crate::{
    compare::{self, Compare},
    excused::{self, Kind, Tally},
    fill::{Counts, Fill, names, namespaces},
    front::{Front, read_addresses},
    load::{Load, Loaded},
    programs::{NODES, Servers, Signal},
    record::{Answers, Recorder, stamp},
    remember,
    settings::{Dsql, Store},
    stage::Stage,
    store, summary, texts,
    wait::{until, within},
    watch::{self, Watch},
    work::Workers,
};

/// The name under which this test writes to the recording.
pub(crate) const STAGE: &str = "grow";
/// The name of its load.
const LOAD: &str = "beside";

/// The programs of 0.9.1. A node is started again whenever it ends, as a
/// service manager does it.
const PREVIOUS: [&str; 4] = [
    "controller:previous",
    "node:previous+",
    "node:previous+",
    "node:previous+",
];
/// The place of the first node among them.
const FIRST_NODE: usize = 1;
/// New runs a second.
const RATE: f64 = 3.0;
const POLLERS: usize = 4;
/// How long the traffic goes on before the first new node starts, and again
/// beside all three.
const TRAFFIC: Duration = Duration::from_secs(120);
/// How long a program may take until it listens.
const STARTS: Duration = Duration::from_secs(300);
/// How long a program may take to end after SIGTERM.
const LEAVES: Duration = Duration::from_secs(100);
/// How long a new node may take from its start until the store is prepared.
const PREPARES: Duration = Duration::from_secs(120);
/// How long the shards may take to have owners again.
const SETTLES: Duration = Duration::from_secs(120);
/// How long the open runs may take to end.
const FINISHES: Duration = Duration::from_secs(120);
/// How long the store may take to answer.
const ANSWERS: Duration = Duration::from_secs(10);
/// The time from one look at the prepared migrations to the next. All of them
/// take about a second, and half of them is a moment to be met.
const LOOK: Duration = Duration::from_millis(50);

const LEASES: &str = "SELECT * FROM shard_lease";
const CLAIMS: &str = "SELECT * FROM tokeira_control_lease";

/// What this module reads of a shard's lease.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Lease {
    owner: Option<String>,
    epoch: i64,
    /// The address of the owner.
    node: Option<String>,
}

type Leases = BTreeMap<u32, Lease>;

fn lease(row: &Map<String, Value>) -> Result<(u32, Lease)> {
    let text = |name: &str| row.get(name).and_then(Value::as_str).map(str::to_owned);
    let number = |name: &str| row.get(name).and_then(Value::as_i64);
    let shard = number("shard_id").context("a lease without its shard")?;
    let lease = Lease {
        owner: text("owner"),
        epoch: number("epoch").context("a lease without its epoch")?,
        node: text("node_endpoint"),
    };
    Ok((u32::try_from(shard)?, lease))
}

/// The shards of a node, and the ID under which it holds them.
fn held(leases: &Leases, node: &str) -> (Option<String>, BTreeSet<u32>) {
    let mine = |lease: &Lease| lease.owner.is_some() && lease.node.as_deref() == Some(node);
    let shards: BTreeSet<_> = leases
        .iter()
        .filter(|(_, lease)| mine(lease))
        .map(|(shard, _)| *shard)
        .collect();
    let owner = shards.first().and_then(|shard| leases[shard].owner.clone());
    (owner, shards)
}

/// The shards whose lease isn't what it was, apart from those that `moved` for
/// a known reason. A shard that was away and came back has another epoch.
fn lost(before: &Leases, after: &Leases, moved: &BTreeSet<u32>) -> Vec<String> {
    before
        .iter()
        .filter(|(shard, lease)| !moved.contains(shard) && after.get(shard) != Some(lease))
        .map(|(shard, lease)| {
            let now = after.get(shard);
            format!("shard {shard} was {lease:?} and is {now:?}")
        })
        .collect()
}

/// Consecutive shards that this node doesn't hold, one for each node. A free
/// shard goes to the node with its number modulo their count
/// (`crates/tokeira-controller/src/placement.rs @ v0.9.1`), so each node gets
/// one of them, whatever the order of the nodes is.
fn for_each_node(leases: &Leases, node: &str, nodes: u32) -> Option<BTreeSet<u32>> {
    let (_, mine) = held(leases, node);
    leases
        .keys()
        .map(|&first| (first..first + nodes).collect::<BTreeSet<_>>())
        .find(|set| set.is_disjoint(&mine) && set.iter().all(|shard| leases.contains_key(shard)))
}

/// A change of the schema makes other transactions conflict, reads too.
fn is_conflict(error: &anyhow::Error) -> bool {
    error.chain().any(|cause| {
        matches!(
            cause.downcast_ref(),
            Some(sqlx::Error::Database(error)) if error.code().as_deref() == Some("40001")
        )
    })
}

/// The programs and their store, with what was wrong so far. A finding doesn't
/// end the test: the later steps say more about it, and the database is paid.
struct Fleet {
    recorder: Arc<Recorder>,
    store: PgConnection,
    servers: Servers,
    /// The addresses of the nodes of 0.9.1.
    previous: Vec<String>,
    wrong: Vec<String>,
}

impl Fleet {
    /// Asks the store, again and again while the schema changes under the
    /// question. DSQL has done nothing for a statement that conflicts.
    async fn ask<T>(
        &mut self,
        what: impl Display,
        mut question: impl AsyncFnMut(&mut PgConnection) -> Result<T>,
    ) -> Result<T> {
        within(ANSWERS, what, async {
            let mut tick = interval(Duration::from_millis(100));
            loop {
                tick.tick().await;
                match question(&mut self.store).await {
                    Err(error) if is_conflict(&error) => {}
                    answer => return answer,
                }
            }
        })
        .await
    }

    async fn rows(&mut self, query: &'static str) -> Result<Vec<Map<String, Value>>> {
        self.ask(query, async |connection| {
            watch::read(connection, query).await
        })
        .await
    }

    async fn leases(&mut self) -> Result<Leases> {
        self.rows(LEASES).await?.iter().map(lease).collect()
    }

    /// Waits until every shard has an owner that isn't `departed`, and two
    /// looks a second apart find the same.
    async fn settled(&mut self, departed: Option<&str>) -> Result<Leases> {
        within(SETTLES, "an owner for every shard", async {
            let mut tick = interval(Duration::from_secs(1));
            let mut before = Leases::new();
            loop {
                tick.tick().await;
                let now = self.leases().await?;
                let owned = |lease: &Lease| {
                    lease.owner.is_some()
                        && (departed.is_none() || lease.owner.as_deref() != departed)
                };
                if !now.is_empty() && now == before && now.values().all(owned) {
                    return Ok(now);
                }
                before = now;
            }
        })
        .await
    }

    /// Takes shards from their owners, so that the controller gives them away
    /// again. A node of 0.9.1 that ends doesn't do it, and its controller
    /// leaves a lease alone as long as it names an owner, also one that has
    /// lapsed. The conditions are those of 0.9.1's own release
    /// (`crates/tokeira-storage/src/dsql/run_repository/leases.rs @ v0.9.1`).
    async fn release(&mut self, leases: &Leases, shards: &BTreeSet<u32>) -> Result<()> {
        for shard in shards {
            let lease = &leases[shard];
            let Some(owner) = &lease.owner else {
                continue;
            };
            let what = format!("the release of shard {shard}");
            self.ask(what, async |connection| {
                store::release_shard(connection, *shard, owner, lease.epoch).await
            })
            .await?;
        }
        Ok(())
    }

    /// Gives the node at `node` a shard if it has none. Returns the leases and
    /// the shards that this moved.
    async fn takes_part(&mut self, node: &str, leases: Leases) -> Result<(Leases, BTreeSet<u32>)> {
        if held(&leases, node).0.is_some() {
            return Ok((leases, BTreeSet::new()));
        }
        let nodes = u32::try_from(self.previous.len())?;
        let shards = for_each_node(&leases, node, nodes).context("too few shards")?;
        self.release(&leases, &shards).await?;
        let leases = self.settled(None).await?;
        ensure!(
            held(&leases, node).0.is_some(),
            "{node} got none of the shards that were free"
        );
        Ok((leases, shards))
    }

    /// Ends a node of 0.9.1, waits until it is back and has shards, and checks
    /// that no other node lost one. `before` are the leases until now. Returns
    /// the leases afterward and the shards that moved for the restart's sake.
    async fn restart(
        &mut self,
        index: usize,
        signal: Signal,
        before: &Leases,
    ) -> Result<(Leases, BTreeSet<u32>)> {
        let node = self.previous[index].clone();
        let (departed, mut moved) = held(before, &node);
        {
            let program = &self.servers.servers()[FIRST_NODE + index].program;
            let starts = program.starts();
            program.signal(signal)?;
            let what = format!("another process of {}", program.name());
            until(LEAVES, LOOK, what, || async {
                let again = program.starts() > starts;
                Ok(again.then_some(()).ok_or_else(|| "the old one".to_owned()))
            })
            .await?;
            // Here 0.9.1 checks the schema, whatever state it is in.
            program.listening(node.parse()?, STARTS).await?;
        }
        self.release(before, &moved).await?;
        let after = self.settled(departed.as_deref()).await?;
        self.kept(&format!("the restart of {node}"), before, &after, &moved);
        let (after, given) = self.takes_part(&node, after).await?;
        moved.extend(given);
        Ok((after, moved))
    }

    fn kept(&mut self, during: &str, before: &Leases, after: &Leases, moved: &BTreeSet<u32>) {
        let lost = lost(before, after, moved);
        self.wrong
            .extend(lost.iter().map(|lost| format!("during {during}: {lost}")));
    }

    /// Waits until the store has this many prepared migrations. Returns when
    /// the last look was made that found none: a conflict before that time had
    /// another reason than the schema.
    async fn prepared(&mut self, count: usize) -> Result<Option<OffsetDateTime>> {
        within(PREPARES, format!("{count} prepared migrations"), async {
            let mut none = None;
            let mut tick = interval(LOOK);
            loop {
                tick.tick().await;
                // A node that can't stay beside 0.9.1 ends by itself.
                self.servers.check()?;
                let looked = OffsetDateTime::now_utc();
                let found = self.rows("SELECT version FROM prepared_migration").await?;
                if found.is_empty() {
                    none = Some(looked);
                }
                if found.len() >= count {
                    return Ok(none);
                }
            }
        })
        .await
    }

    /// Lets the traffic go on for a while, as long as all programs run.
    async fn traffic(&mut self, time: Duration) -> Result<()> {
        let mut tick = interval(Duration::from_secs(1));
        for _ in 0..=time.as_secs() {
            tick.tick().await;
            self.servers.check()?;
        }
        Ok(())
    }

    /// Checks what has to be true after every step: the store still belongs to
    /// 0.9.1.
    async fn step(&mut self, step: &str) -> Result<()> {
        self.servers.check()?;
        let version = self
            .ask("the recorded schema", async |connection| {
                store::schema_version(connection).await
            })
            .await?;
        if version != Some(MINIMUM_SERVED_VERSION) {
            self.wrong
                .push(format!("{step}: the recorded schema is {version:?}"));
        }
        let (leases, claims) = (self.rows(LEASES).await?, self.rows(CLAIMS).await?);
        for row in leases.iter().chain(&claims) {
            self.wrong
                .extend(foreign(row, &self.previous).map(|wrong| format!("{step}: {wrong}")));
        }
        let servers = self.servers.servers();
        let mut retried = BTreeMap::new();
        for server in servers {
            if server.program.pid().is_some() {
                let count = watch::shown(server.metrics, texts::RETRIED).await;
                let count = count.map(|count| count.unwrap_or(0.0)).ok();
                retried.insert(server.program.name().to_owned(), count);
            }
        }
        // The controller comes first, and the older nodes right behind it.
        let members = watch::shown(servers[0].metrics, texts::MEMBERS).await?;
        let nodes = &servers[FIRST_NODE..][..self.previous.len()];
        let started = nodes.iter().map(|node| node.program.starts()).sum();
        self.wrong
            .extend(stranger(members, started).map(|wrong| format!("{step}: {wrong}")));
        let leases = leases.iter().map(lease).collect::<Result<Leases>>()?;
        let shards: BTreeMap<_, _> = self
            .previous
            .iter()
            .map(|node| (node, held(&leases, node).1.len()))
            .collect();
        self.recorder.note(
            "step",
            json!({
                "step": step,
                "schema": version,
                "shards": shards,
                "retried": retried,
                "members": members,
            }),
        );
        Ok(())
    }

    /// Compares what every program says it holds with what the table says in
    /// which they are to count together. 0.9.1 never writes its number there.
    /// It is a finding for the report and decides nothing, so a program that
    /// doesn't answer stands in it without a number.
    async fn connections(&self) {
        let mut held = BTreeMap::new();
        let mut fleet = None;
        for server in self.servers.servers() {
            if server.program.pid().is_some() {
                let connections = watch::connections(server.metrics).await;
                let connections = connections.unwrap_or_default();
                fleet = fleet.max(connections.fleet.map(|count| count as u64));
                held.insert(server.program.name(), connections.held);
            }
        }
        let all: f64 = held.values().flatten().sum();
        self.recorder.note(
            "connections_together",
            json!({ "held": held, "all": all, "table": fleet }),
        );
    }
}

/// Says so if 0.9.1's controller knows more nodes than processes of 0.9.1 were
/// started. It never forgets one, so a new node that registered only for a
/// moment is found too.
fn stranger(members: Option<f64>, started: u32) -> Option<String> {
    let known = members.is_some_and(|members| members <= f64::from(started));
    (!known).then(|| {
        format!("0.9.1's controller knows {members:?} nodes, and {started} of 0.9.1 were started")
    })
}

/// What a row of a lease or a claim has that 0.9.1 can't have written.
fn foreign(row: &Map<String, Value>, previous: &[String]) -> Option<String> {
    let key = row.get("shard_id").or_else(|| row.get("claim_name"));
    let key = key.map(Value::to_string).unwrap_or_default();
    // The column is there once the store is prepared.
    if let Some(version) = row.get("data_version").filter(|version| !version.is_null()) {
        return Some(format!("{key} has the mark {version}"));
    }
    let node = row.get("node_endpoint").and_then(Value::as_str)?;
    (!previous.iter().any(|address| address == node))
        .then(|| format!("{key} belongs to {node}, which isn't a node of 0.9.1"))
}

/// When a conflict with the changing schema can have reached a client.
#[derive(Clone, Copy, Debug)]
struct Changing {
    from: OffsetDateTime,
    to: OffsetDateTime,
}

/// When the watch saw the last migration. By this machine's clock, as the
/// times of the calls are, and not by the store's.
fn last_change(events: &[Value]) -> Option<OffsetDateTime> {
    events
        .iter()
        .filter(|event| event["event"] == "row" && event["table"] == "prepared_migration")
        .filter_map(|event| OffsetDateTime::parse(event["at"].as_str()?, &Rfc3339).ok())
        .max()
}

/// What the recording says that nobody should have met. `current` are the new
/// nodes. The second part is how many signals failed for a known reason, whose
/// runs therefore still wait.
fn problems(
    events: &[Value],
    previous: &[String],
    current: &[String],
    changing: Changing,
) -> (Vec<String>, usize) {
    let mut wrong = Vec::new();
    let mut conflicts = Tally::default();
    let mut unsignalled = 0;
    let mut waited = BTreeSet::new();
    let text = |event: &'_ Value, name: &str| event[name].as_str().unwrap_or("?").to_owned();
    for event in events {
        match event["event"].as_str().unwrap_or_default() {
            "ready" => {
                let (program, said) = (text(event, "program"), text(event, "text"));
                if !current.contains(&program) {
                    continue;
                }
                if said.starts_with("not_ready") {
                    waited.insert(program);
                } else if said.starts_with("ready") {
                    wrong.push(format!("{program} said that it was ready"));
                }
            }
            "row" => {
                let row = event["row"].as_object();
                wrong.extend(row.and_then(|row| foreign(row, previous)));
            }
            // An operator sees only this, and would take the older nodes away.
            "upgrade" if event["moved"] != 0 || event["finished"] == true => {
                wrong.push(format!(
                    "{} said that {} shards had moved",
                    text(event, "program"),
                    event["moved"]
                ));
            }
            "call_failed" => {
                let at = OffsetDateTime::parse(&text(event, "at"), &Rfc3339).ok();
                let node = text(event, "node");
                // This release has to hide the conflict from its clients.
                let excusable = event["status"] == "Internal"
                    && previous.contains(&node)
                    && at.is_some_and(|at| changing.from <= at && at <= changing.to);
                let kind = Kind::of(&text(event, "message")).filter(|_| excusable);
                if let Some(kind) = kind {
                    conflicts.count(&node, kind);
                    unsignalled += usize::from(event["rpc"] == "SignalWorkflowExecution");
                } else {
                    wrong.push(format!(
                        "{} failed at {} after {} ms with {}: {}",
                        text(event, "rpc"),
                        text(event, "node"),
                        event["after_ms"],
                        text(event, "status"),
                        text(event, "message"),
                    ));
                }
            }
            // Its call stands in the recording too.
            "task_failed" if Kind::of(&text(event, "error")).is_none() => {
                wrong.push(format!("a worker's task failed: {}", text(event, "error")));
            }
            _ => {}
        }
    }
    wrong.extend(previous.iter().filter_map(|node| conflicts.too_many(node)));
    for program in current {
        if !waited.contains(program) {
            wrong.push(format!("nobody saw that {program} waits"));
        }
    }
    wrong.sort();
    wrong.dedup();
    (wrong, unsignalled)
}

/// Runs the whole test on an empty database, or on one with 0.9.1's schema and
/// nothing in it.
pub(crate) async fn run(
    stage: &Stage,
    database: Dsql,
    shards: u32,
    start_admission: Option<String>,
    patience: Duration,
) -> Result<()> {
    let Stage {
        folder, recorder, ..
    } = stage;
    let mut connection = store::connect(&database).await?;
    store::write_previous_schema(&mut connection).await?;
    // The database ends a connection after an hour, and the schema can have
    // taken half of it.
    let connection = store::connect(&database).await?;
    let mut servers = Servers::new(
        folder,
        recorder,
        Store::Dsql(database.clone()),
        shards,
        start_admission,
    );
    for plan in PREVIOUS {
        servers.start(plan.parse()?, STARTS).await?;
    }
    let previous = read_addresses(&folder.join(NODES))?;
    // Everything in it ends with this function.
    let mut beside = JoinSet::new();
    let watch = Watch {
        folder: folder.clone(),
        recorder: Arc::clone(recorder),
        store: Some(database),
    };
    beside.spawn(async move { watch.run().await });
    let mut fleet = Fleet {
        recorder: Arc::clone(recorder),
        store: connection,
        servers,
        previous,
        wrong: Vec::new(),
    };
    // The first node takes all shards, because it is alone when it asks, and
    // keeps them. A node without a shard would prove nothing.
    let mut leases = fleet.settled(None).await?;
    for node in fleet.previous.clone() {
        if held(&leases, &node).0.is_none() {
            let free: BTreeSet<_> = leases.keys().copied().take(leases.len() * 3 / 4).collect();
            fleet.release(&leases, &free).await?;
            leases = fleet.settled(None).await?;
            (leases, _) = fleet.takes_part(&node, leases).await?;
        }
    }

    let front = Front::new(&fleet.previous, patience, recorder)?;
    let namespaces = namespaces(&front).await?;
    let spaces = names(&namespaces);
    let _workers = Workers::start(&front, recorder, &spaces, POLLERS);
    let answers = Answers::open(folder)?;
    let fill = Fill {
        front: Arc::clone(&front),
        recorder: Arc::clone(recorder),
        answers: Arc::clone(&answers),
        namespaces,
        shards,
        counts: Counts::read("closed:20,waiting:4")?,
        due: Duration::ZERO,
        at_once: 8,
        // It damages no row: nothing heals one before the fleet is upgraded.
        store: None,
    };
    fill.run(folder).await?;
    remember::remember(&front, recorder, &spaces, folder, 100).await?;

    let enough = CancellationToken::new();
    let load = Load {
        front: Arc::clone(&front),
        recorder: Arc::clone(recorder),
        answers,
        namespaces: spaces.clone(),
        rate: RATE,
        name: LOAD.to_owned(),
        completing: FINISHES,
    };
    let mut loading = JoinSet::new();
    let stop = enough.clone();
    loading.spawn(async move { load.run(stop.cancelled_owned()).await });
    fleet.traffic(TRAFFIC).await?;
    fleet.step("0.9.1 alone").await?;

    let before = fleet.settled(None).await?;
    let mut current = vec![fleet.servers.join("node:current".parse()?)?];
    let target = MigrationRunner::compatibility_contract().target_version;
    let all = usize::try_from(target - MINIMUM_SERVED_VERSION)?;
    let from = fleet.prepared(all.div_ceil(2)).await?;
    let from = from.context("the store was prepared before the new node")?;
    // A crash and no orderly end: that would last until all are prepared.
    let (after, mut moved) = fleet.restart(0, Signal::Kill, &before).await?;
    fleet.prepared(all).await?;
    fleet.step("the store is prepared").await?;

    for _ in 0..2 {
        current.push(fleet.servers.join("node:current".parse()?)?);
    }
    fleet.traffic(TRAFFIC).await?;
    fleet.step("three new nodes wait").await?;
    fleet.connections().await;
    let still = fleet.settled(None).await?;
    fleet.kept(
        "the wait of the new nodes",
        &after,
        &still,
        &BTreeSet::new(),
    );
    // From the start of the first new node on, over the restart too.
    let (_, restarted) = held(&before, &fleet.previous[0]);
    moved.extend(restarted);
    fleet.kept("the whole preparation", &before, &still, &moved);

    for name in &current {
        if let Err(error) = fleet.servers.take_away(name, LEAVES).await {
            fleet
                .wrong
                .push(format!("{name} was taken away: {error:#}"));
        }
    }
    fleet.step("the new nodes are gone").await?;
    let mut leases = fleet.settled(None).await?;
    for index in 0..fleet.previous.len() {
        (leases, _) = fleet.restart(index, Signal::Term, &leases).await?;
    }
    fleet.step("0.9.1 has started again").await?;

    // Without the watch nobody would have seen a node that took a shard and
    // gave it back.
    if let Some(ended) = beside.try_join_next() {
        fleet.wrong.push(format!("the watch ended: {ended:?}"));
    }

    enough.cancel();
    let loaded = loading.join_next().await.context("there is one load")???;
    compare::finish(&front, recorder, folder, FINISHES, None).await?;
    let compare = Compare {
        front,
        recorder: Arc::clone(recorder),
        store: None,
    };
    let differences = compare.run(folder).await?;
    let last = last_change(&summary::events(folder)?).context("nobody saw the schema change")?;
    let changing = Changing {
        from,
        to: last + excused::TAIL,
    };
    recorder.note(
        "schema_changed",
        json!({ "from": stamp(changing.from), "conflicts_until": stamp(changing.to) }),
    );
    let mut wrong = verdict(
        folder,
        &fleet.previous,
        &current,
        changing,
        &loaded,
        differences,
    )?;
    wrong.append(&mut fleet.wrong);
    summary::write(folder)?;
    ensure!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// Everything that was wrong by the recording and the comparison, a line each.
fn verdict(
    folder: &Path,
    previous: &[String],
    current: &[String],
    changing: Changing,
    loaded: &Loaded,
    mut differences: Vec<String>,
) -> Result<Vec<String>> {
    let events = summary::events(folder)?;
    let (mut wrong, unsignalled) = problems(&events, previous, current, changing);
    // A run whose signal failed waits for it, and the reason was judged above.
    // There can be fewer: a signal can be taken although its answer is lost.
    differences.retain(|found| {
        !(1..=unsignalled)
            .any(|open| found.starts_with(&format!("{LOAD}: {open} runs didn't complete,")))
    });
    wrong.extend(differences);
    if loaded.unsent > 0 {
        wrong.push(format!("{} runs were never sent", loaded.unsent));
    }
    Ok(wrong)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{STEP, Trial};

    fn at(node: &str, owner: &str, epoch: i64) -> Lease {
        Lease {
            owner: Some(owner.to_owned()),
            epoch,
            node: Some(node.to_owned()),
        }
    }

    #[test]
    fn a_shard_that_was_away_for_a_moment_was_lost() {
        let before = Leases::from([
            (0, at("a", "1", 4)),
            (1, at("a", "1", 4)),
            (2, at("b", "2", 1)),
        ]);
        let mut after = before.clone();
        assert_eq!(lost(&before, &after, &BTreeSet::new()), [""; 0]);
        // Back with its owner, but another one had it or nobody did.
        after.insert(0, at("a", "1", 6));
        after.insert(2, at("a", "1", 2));
        let found = lost(&before, &after, &BTreeSet::from([2]));
        assert_eq!(found.len(), 1, "{found:?}");
        assert!(found[0].starts_with("shard 0 was"), "{found:?}");
    }

    #[test]
    fn a_node_without_shards_gets_its_turn() {
        let mut leases: Leases = (0..8).map(|shard| (shard, at("a", "1", 1))).collect();
        leases.insert(0, at("c", "3", 1));
        assert_eq!(for_each_node(&leases, "c", 3), Some((1..4).collect()));
        assert_eq!(for_each_node(&leases, "b", 3), Some((0..3).collect()));
        assert_eq!(
            held(&leases, "c"),
            (Some("3".to_owned()), BTreeSet::from([0]))
        );
        assert_eq!(for_each_node(&leases, "a", 3), None);
    }

    #[test]
    fn a_node_that_registered_with_the_older_controller_is_found() {
        assert_eq!(stranger(Some(3.0), 3), None);
        // One of 0.9.1 that ended before it registered.
        assert_eq!(stranger(Some(3.0), 4), None);
        // No number is no proof.
        for members in [Some(4.0), None] {
            assert!(stranger(members, 3).is_some(), "{members:?}");
        }
    }

    fn judge(more: Value) -> (Vec<String>, usize) {
        judge_all(vec![more])
    }

    /// A recording in which all is well, but for `more`.
    fn judge_all(more: Vec<Value>) -> (Vec<String>, usize) {
        let row =
            |node: &str| json!({ "shard_id": 1, "node_endpoint": node, "data_version": null });
        let mut events = vec![
            json!({ "event": "ready", "program": "node-4", "text": "not_ready; upgrade not_ready: waits" }),
            json!({ "event": "ready", "program": "node-1", "text": "ready" }),
            json!({ "event": "row", "table": "shard_lease", "row": row("old") }),
            json!({ "event": "row", "table": "shard_lease", "row": null }),
        ];
        events.extend(more);
        let from = OffsetDateTime::UNIX_EPOCH;
        let changing = Changing {
            from,
            to: from + Duration::from_secs(20),
        };
        problems(
            &events,
            &["old".to_owned()],
            &["node-4".to_owned()],
            changing,
        )
    }

    #[test]
    fn a_new_node_may_neither_be_ready_nor_own_a_shard() {
        assert_eq!(judge(json!({})), (Vec::new(), 0));
        let ready = json!({ "event": "ready", "program": "node-4", "text": "ready" });
        assert_eq!(judge(ready).0, ["node-4 said that it was ready"]);
        for row in [
            json!({ "shard_id": 1, "node_endpoint": "new", "data_version": null }),
            json!({ "shard_id": 1, "node_endpoint": "old", "data_version": 1 }),
            json!({ "claim_name": "tokeirad-owner", "data_version": 1 }),
        ] {
            let found = judge(json!({ "event": "row", "row": row })).0;
            assert_eq!(found.len(), 1, "{found:?}");
        }
        for (moved, wrong) in [(0, 0), (1, 1)] {
            let said = json!({
                "event": "upgrade", "program": "node-4", "shards": 32, "moved": moved,
                "finished": false,
            });
            assert_eq!(judge(said).0.len(), wrong, "{moved} moved");
        }
        let (found, _) = problems(
            &[],
            &["old".to_owned()],
            &["node-4".to_owned()],
            Changing {
                from: OffsetDateTime::UNIX_EPOCH,
                to: OffsetDateTime::UNIX_EPOCH,
            },
        );
        assert_eq!(found, ["nobody saw that node-4 waits"]);
    }

    #[test]
    fn only_the_changing_schema_excuses_a_failed_call() {
        let failed = |second: u32, status: &str, message: &str, node: &str| {
            json!({
                "at": format!("1970-01-01T00:00:{second:02}Z"), "event": "call_failed",
                "rpc": "SignalWorkflowExecution", "node": node, "after_ms": 1,
                "status": status, "message": message,
            })
        };
        let conflict = "schema has been updated by another transaction (OC001)";
        let exhausted = "lane OCC retry exhausted after 6 conflicts for RunKey(r)";
        for message in [conflict, exhausted] {
            let last = failed(20, "Internal", message, "old");
            assert_eq!(judge(last), (Vec::new(), 1));
            for bad in [
                failed(21, "Internal", message, "old"),
                failed(1, "Unavailable", message, "old"),
                // One of this release.
                failed(1, "Internal", message, "new"),
            ] {
                let (found, unsignalled) = judge(bad);
                assert_eq!((found.len(), unsignalled), (1, 0), "{found:?}");
            }
        }
        let other = judge(failed(1, "Internal", "storage unavailable", "old"));
        assert_eq!((other.0.len(), other.1), (1, 0), "{other:?}");
        // Both kinds count together.
        let many = |count: usize| {
            let messages = [conflict, exhausted].into_iter().cycle().take(count);
            judge_all(
                messages
                    .map(|message| failed(1, "Internal", message, "old"))
                    .collect(),
            )
        };
        assert_eq!(many(excused::LIMIT), (Vec::new(), excused::LIMIT));
        let (found, _) = many(excused::LIMIT + 1);
        assert_eq!(found.len(), 1, "{found:?}");
        assert!(found[0].starts_with("old failed 6 calls"), "{found:?}");
    }

    /// A run whose signal the changing schema refused stays open. It is
    /// excused together with that call, and otherwise both are wrong.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_run_is_excused_with_the_signal_it_waits_for() -> Result<()> {
        let trial = Trial::start().await?;
        let folder = trial.folder.path();
        let _workers = trial.workers();
        let counts = Counts::read("closed:2,waiting:1")?;
        trial.fill(counts, STEP).run(folder).await?;
        let spaces = names(&trial.namespaces);
        remember::remember(&trial.front, &trial.recorder, &spaces, folder, 100).await?;

        let from = OffsetDateTime::now_utc();
        trial.fleet.break_next("SignalWorkflowExecution");
        let mut load = trial.load(50.0);
        load.name = LOAD.to_owned();
        load.completing = Duration::ZERO;
        let calls = trial.front.calls("StartWorkflowExecution").calls;
        let loaded = load.run(trial.starts(calls + 5)).await?;
        assert_eq!((loaded.failed, loaded.unsent), (1, 0));
        trial.completes(loaded.started - 1).await?;
        compare::finish(&trial.front, &trial.recorder, folder, STEP, None).await?;
        let compare = Compare {
            front: Arc::clone(&trial.front),
            recorder: Arc::clone(&trial.recorder),
            store: None,
        };
        let differences = compare.run(folder).await?;
        for (to, wrong) in [(OffsetDateTime::now_utc(), 0), (from, 2)] {
            let found = verdict(
                folder,
                trial.fleet.addresses(),
                &[],
                Changing { from, to },
                &loaded,
                differences.clone(),
            )?;
            assert_eq!(found.len(), wrong, "{found:?}");
        }
        Ok(())
    }

    #[test]
    fn the_schema_changed_until_the_watch_saw_the_last_migration() {
        let seen = |second: u32, table: &str| {
            json!({
                "at": format!("1970-01-01T00:00:{second:02}Z"), "event": "row", "table": table,
            })
        };
        let rows = [
            seen(1, "prepared_migration"),
            seen(3, "prepared_migration"),
            seen(9, "shard_lease"),
        ];
        let last = OffsetDateTime::UNIX_EPOCH + Duration::from_secs(3);
        assert_eq!(last_change(&rows), Some(last));
        assert_eq!(last_change(&rows[2..]), None);
    }

    #[test]
    fn its_summary_misses_no_stage() -> Result<()> {
        let begun = json!({ "at": "a", "stage": STAGE, "event": "stage_started" });
        let tables = summary::summary(&[begun])?;
        assert!(!tables.contains("the stage"), "{tables}");
        Ok(())
    }
}
