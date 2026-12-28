//! Watches a run from the side: what each program says about itself, and the
//! rows of the store that an upgrade changes.
//!
//! It looks once a second and records what changed since the look before. A
//! lease is renewed all the time, so a change of its deadline alone counts for
//! nothing; the deadline is recorded with the next change that does.

use std::{
    collections::BTreeMap,
    net::SocketAddr,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use anyhow::{Context, Result, ensure};
use serde_json::{Map, Value, json};
use sqlx::{Column as _, PgConnection, Row as _, TypeInfo as _, postgres::PgRow};
use time::OffsetDateTime;
use tokio::{
    io::{AsyncReadExt as _, AsyncWriteExt as _},
    net::TcpStream,
    task::JoinSet,
    time::{MissedTickBehavior, interval},
};
use uuid::Uuid;

use crate::{
    programs::PROGRAMS,
    record::{Recorder, stamp},
    settings::Dsql,
    store, texts,
    wait::within,
};

/// The time from one look to the next.
const EVERY: Duration = Duration::from_secs(1);
/// How long a program or the store may take to answer one look.
const ANSWER: Duration = Duration::from_secs(5);

/// A table that is watched.
struct Table {
    name: &'static str,
    read: &'static str,
    key: &'static str,
    /// Columns that change with each renewal. A store without one of them reads
    /// the same: a release can add it later.
    restless: &'static [&'static str],
    /// Columns that name the database. The recording is copied into reports,
    /// so they stay out of it.
    private: &'static [&'static str],
}

/// `SELECT *`, because an upgrade adds columns to these tables while they are
/// watched, and what it puts there is what the watch is for.
const TABLES: [Table; 5] = [
    Table {
        name: "shard_lease",
        read: "SELECT * FROM shard_lease",
        key: "shard_id",
        restless: &["lease_expiry", "held_until"],
        private: &[],
    },
    Table {
        name: "tokeira_control_lease",
        read: "SELECT * FROM tokeira_control_lease",
        key: "claim_name",
        // A successor repeats its request for the store every few seconds. The
        // first one still counts, because it also names the successor.
        restless: &[
            "expires_at",
            "updated_at",
            "held_until",
            "handover_requested_at",
        ],
        private: &["cluster_id", "cluster_arn"],
    },
    Table {
        name: "store_upgrade",
        read: "SELECT * FROM store_upgrade",
        key: "data_version",
        restless: &[],
        private: &[],
    },
    // How a controller last knew each node. The upgrade ends two minutes after
    // an older node's connection was closed in good order, but twenty minutes
    // after the last word of one whose row still says that it is open.
    Table {
        name: "node_sighting",
        read: "SELECT * FROM node_sighting",
        key: "node_id",
        restless: &["heard_at", "places_free", "offers"],
        // It can repeat an error of the database.
        private: &["last_take"],
    },
    // It says when the schema changed. A call that failed at another time
    // needs another reason.
    Table {
        name: "prepared_migration",
        read: "SELECT * FROM prepared_migration",
        key: "version",
        restless: &[],
        private: &[],
    },
];

/// Asks an address for a path, and returns the status and the body. It speaks
/// HTTP/1.0, in which the end of the connection is the end of the answer.
pub(crate) async fn get(address: SocketAddr, path: &str) -> Result<(u16, String)> {
    let answer = async {
        let mut socket = TcpStream::connect(address).await?;
        let request = format!("GET {path} HTTP/1.0\r\nHost: {address}\r\n\r\n");
        socket.write_all(request.as_bytes()).await?;
        let mut text = String::new();
        socket.read_to_string(&mut text).await?;
        Ok(text)
    };
    let text = within(ANSWER, format!("{path} at {address}"), answer).await?;
    let (head, body) = text
        .split_once("\r\n\r\n")
        .context("the answer has no end of its head")?;
    let status = head
        .split_whitespace()
        .nth(1)
        .and_then(|status| status.parse().ok())
        .context("the answer has no status")?;
    Ok((status, body.to_owned()))
}

/// A message without the seconds since a node was last heard. They grow with every
/// answer, and the recording has a line for each answer that is new.
fn without_age(message: &str) -> String {
    match message.split_once(texts::HEARD) {
        Some((before, after)) => {
            let after = after.trim_start_matches(|c: char| c.is_ascii_digit());
            format!("{before}{}…{after}", texts::HEARD)
        }
        None => message.to_owned(),
    }
}

/// What a program says about its readiness, without the times of the checks,
/// which differ in every answer.
fn readiness(body: &str) -> Result<String> {
    let answer: Value = serde_json::from_str(body).context("the answer isn't JSON")?;
    let text = |value: &Value| value.as_str().unwrap_or("?").to_owned();
    let mut said = text(&answer["status"]);
    for check in answer["checks"].as_array().into_iter().flatten() {
        let status = text(&check["status"]);
        let message = check["message"].as_str();
        if status != "ready" || message.is_some() {
            let message =
                message.map_or_else(String::new, |message| format!(": {}", without_age(message)));
            said.push_str(&format!("; {} {status}{message}", text(&check["name"])));
        }
    }
    Ok(said)
}

/// The sum of all series of a gauge, or `None` for a gauge that isn't there.
fn gauge(metrics: &str, name: &str) -> Option<f64> {
    metrics
        .lines()
        .filter_map(|line| line.strip_prefix(name))
        // Another gauge can begin with the same name.
        .filter(|rest| rest.starts_with([' ', '{']))
        .filter_map(|rest| rest.rsplit(' ').next()?.parse::<f64>().ok())
        .reduce(|sum, value| sum + value)
}

/// The connections to the database, by a program's own count.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub(crate) struct Connections {
    pub(crate) held: Option<f64>,
    pub(crate) in_use: Option<f64>,
    /// What the table that all nodes count in says. Only a release after 0.9.1
    /// shows it.
    pub(crate) fleet: Option<f64>,
}

impl Connections {
    fn read(metrics: &str) -> Self {
        let first = |names: &[&str]| names.iter().find_map(|name| gauge(metrics, name));
        Self {
            held: first(&texts::CONNECTIONS_HELD),
            in_use: first(&texts::CONNECTIONS_IN_USE),
            fleet: first(&texts::CONNECTIONS_OF_FLEET),
        }
    }
}

/// How far an upgrade is, by a program's own look at the store.
#[derive(Clone, Copy, Debug, PartialEq)]
struct Upgrade {
    shards: f64,
    moved: f64,
    finished: bool,
}

impl Upgrade {
    /// `None` for 0.9.1, and for a later program until it has seen a store
    /// that is prepared.
    fn read(metrics: &str) -> Option<Self> {
        let [shards, moved, finished] = texts::UPGRADE.map(|name| gauge(metrics, name));
        Some(Self {
            shards: shards?,
            moved: moved?,
            finished: finished? > 0.0,
        })
    }
}

/// A program's answers to one look.
#[derive(Clone, Debug, PartialEq)]
struct Look {
    ready: String,
    connections: Connections,
    upgrade: Option<Upgrade>,
}

async fn look(metrics: SocketAddr) -> Look {
    let ready = match get(metrics, "/readyz").await {
        // An unreadable answer is one too: it says what a balancer would get.
        Ok((status, body)) => {
            readiness(&body).unwrap_or_else(|error| format!("status {status}: {error}"))
        }
        // Not the error's text: it holds an operating system's number, which
        // can change from look to look while nothing else does.
        Err(_) => "no answer".to_owned(),
    };
    let (connections, upgrade) = match get(metrics, "/metrics").await {
        Ok((_, metrics)) => (Connections::read(&metrics), Upgrade::read(&metrics)),
        Err(_) => (Connections::default(), None),
    };
    Look {
        ready,
        connections,
        upgrade,
    }
}

/// What a program says of its connections now.
pub(crate) async fn connections(metrics: SocketAddr) -> Result<Connections> {
    let (_, metrics) = get(metrics, "/metrics").await?;
    Ok(Connections::read(&metrics))
}

/// What one of a program's gauges or counters says now. A counter isn't there
/// before its first count.
pub(crate) async fn shown(metrics: SocketAddr, name: &str) -> Result<Option<f64>> {
    let (_, metrics) = get(metrics, "/metrics").await?;
    Ok(gauge(&metrics, name))
}

/// A program of the list, by its name.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Listed {
    pub(crate) name: String,
    pub(crate) grpc: SocketAddr,
    pub(crate) metrics: SocketAddr,
}

/// The programs that the stage `serve` has started so far.
pub(crate) fn listed(folder: &Path) -> Result<Vec<Listed>> {
    let path = folder.join(PROGRAMS);
    if !path.is_file() {
        return Ok(Vec::new());
    }
    std::fs::read_to_string(&path)?
        .lines()
        .map(|line| {
            let mut parts = line.split('\t');
            let mut part = || parts.next().context("a line of the programs is too short");
            Ok(Listed {
                name: part()?.to_owned(),
                grpc: part()?.parse()?,
                metrics: part()?.parse()?,
            })
        })
        .collect()
}

/// The watch of one run.
#[derive(Clone, Debug)]
pub(crate) struct Watch {
    pub(crate) folder: PathBuf,
    pub(crate) recorder: Arc<Recorder>,
    pub(crate) store: Option<Dsql>,
}

impl Watch {
    /// Watches until its future is dropped, or until the list of programs
    /// can't be read.
    pub(crate) async fn run(&self) -> Result<()> {
        tokio::select! {
            result = self.programs() => result,
            () = self.rows() => Ok(()),
        }
    }

    async fn programs(&self) -> Result<()> {
        let mut last = BTreeMap::<String, Look>::new();
        let mut some = true;
        let mut tick = interval(EVERY);
        tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
        loop {
            tick.tick().await;
            let programs = listed(&self.folder)?;
            // A watch without a program would look like one in which nothing
            // happened. It says so once, and again when they went a second time.
            if programs.is_empty() && some {
                self.recorder.note("no_program_listed", json!({}));
            }
            some = !programs.is_empty();
            // Side by side, so that one that hangs doesn't age the others.
            let mut looking = JoinSet::new();
            for program in programs {
                looking.spawn(async move { (program.name, look(program.metrics).await) });
            }
            while let Some(looked) = looking.join_next().await {
                let (name, now) = looked.context("a look panicked")?;
                let before = last.insert(name.clone(), now.clone());
                if before.as_ref().map(|before| &before.ready) != Some(&now.ready) {
                    self.recorder
                        .note("ready", json!({ "program": name, "text": now.ready }));
                }
                // A program that doesn't answer for a moment has nothing new to
                // say about the store, so its silence isn't a change.
                let shown = before.as_ref().and_then(|before| before.upgrade);
                if let Some(upgrade) = now.upgrade.filter(|now| Some(*now) != shown) {
                    self.recorder.note(
                        "upgrade",
                        json!({
                            "program": name,
                            "shards": upgrade.shards as u64,
                            "moved": upgrade.moved as u64,
                            "finished": upgrade.finished,
                        }),
                    );
                }
                let Connections {
                    held,
                    in_use,
                    fleet,
                } = now.connections;
                if before.is_none_or(|before| before.connections != now.connections) {
                    self.recorder.note(
                        "connections",
                        json!({
                            "program": name,
                            "held": held,
                            "in_use": in_use,
                            "fleet": fleet,
                        }),
                    );
                }
            }
        }
    }

    /// Watches the store's rows. A connection that breaks is made again: the
    /// database ends each one after an hour.
    async fn rows(&self) {
        let Some(store) = &self.store else {
            // A store in memory has no rows; the programs are still watched.
            return std::future::pending().await;
        };
        let mut seen = Rows::default();
        loop {
            let watched = async {
                let mut connection = store::connect(store).await?;
                self.connected(&mut connection, &mut seen).await
            };
            if let Err(error) = watched.await {
                self.recorder
                    .note("store_unreadable", json!({ "error": format!("{error:#}") }));
            }
            // The pace of the next try; a store that refuses isn't hurried.
            tokio::time::sleep(EVERY).await;
        }
    }

    async fn connected(&self, connection: &mut PgConnection, seen: &mut Rows) -> Result<()> {
        let mut tick = interval(EVERY);
        tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
        loop {
            tick.tick().await;
            for table in &TABLES {
                let what = format!("the rows of {}", table.name);
                let rows = within(ANSWER, what, read(connection, table.read)).await?;
                for change in seen.change(table, rows)? {
                    self.recorder.note("row", change);
                }
            }
        }
    }
}

/// Reads a table as it is now, or nothing where it doesn't exist: an upgrade
/// makes some of them.
pub(crate) async fn read(
    connection: &mut PgConnection,
    query: &'static str,
) -> Result<Vec<Map<String, Value>>> {
    let rows = sqlx::query(query)
        // A statement that is kept fails once the table has a new column.
        .persistent(false)
        .fetch_all(connection)
        .await;
    match rows {
        Ok(rows) => rows.iter().map(row).collect(),
        Err(sqlx::Error::Database(error)) if error.code().as_deref() == Some("42P01") => {
            Ok(Vec::new())
        }
        Err(error) => Err(error.into()),
    }
}

fn row(row: &PgRow) -> Result<Map<String, Value>> {
    let mut fields = Map::new();
    for column in row.columns() {
        let at = column.ordinal();
        let value = match column.type_info().name() {
            "TEXT" | "VARCHAR" => json!(row.try_get::<Option<String>, _>(at)?),
            "INT4" => json!(row.try_get::<Option<i32>, _>(at)?),
            "INT8" => json!(row.try_get::<Option<i64>, _>(at)?),
            "BOOL" => json!(row.try_get::<Option<bool>, _>(at)?),
            "UUID" => row
                .try_get::<Option<Uuid>, _>(at)?
                .map_or(Value::Null, |id| {
                    // A shard's ID is its number behind twelve fixed letters.
                    match id.as_bytes().strip_prefix(b"tokeira-shar") {
                        Some(&[a, b, c, d]) => json!(u32::from_be_bytes([a, b, c, d])),
                        _ => json!(id.to_string()),
                    }
                }),
            "TIMESTAMPTZ" => json!(row.try_get::<Option<OffsetDateTime>, _>(at)?.map(stamp)),
            other => json!(format!("a value of type {other}")),
        };
        fields.insert(column.name().to_owned(), value);
    }
    Ok(fields)
}

/// The rows as they were at the look before.
#[derive(Debug, Default)]
struct Rows(BTreeMap<(&'static str, String), Map<String, Value>>);

impl Rows {
    /// Takes over the rows of a table and returns what changed, a row each.
    /// The first look at a table is marked: what it finds has been there for
    /// an unknown time.
    fn change(&mut self, table: &Table, rows: Vec<Map<String, Value>>) -> Result<Vec<Value>> {
        let first = !self.0.keys().any(|(name, _)| *name == table.name);
        let mut changes = Vec::new();
        let mut now = BTreeMap::new();
        for mut row in rows {
            for column in table.private {
                row.remove(*column);
            }
            let key = row.get(table.key).context("a row without its key")?;
            now.insert((table.name, key.to_string()), row);
        }
        for (key, row) in &now {
            let settled = |row: &Map<String, Value>| {
                let mut row = row.clone();
                row.retain(|column, _| !table.restless.contains(&column.as_str()));
                row
            };
            let before = self.0.get(key);
            if before.map(settled).as_ref() != Some(&settled(row)) {
                changes.push(json!({
                    "table": table.name,
                    "key": row[table.key],
                    "before": before,
                    "row": row,
                    "first_look": first,
                }));
            }
        }
        self.0.retain(|key, before| {
            let stays = key.0 != table.name || now.contains_key(key);
            if !stays {
                changes.push(json!({
                    "table": table.name,
                    "key": before[table.key],
                    "before": before,
                    "row": null,
                    "first_look": false,
                }));
            }
            stays
        });
        ensure!(
            now.len() <= 10_000,
            "{} has too many rows to watch",
            table.name
        );
        self.0.extend(now);
        Ok(changes)
    }
}

#[test]
fn an_answer_about_readiness_is_read_without_its_times() -> Result<()> {
    let body = |at: u32| {
        json!({
            "status": "not_ready",
            "checks": [
                { "name": "store", "status": "ready", "message": null,
                  "checked_at_unix_seconds": at, "latency_millis": at },
                { "name": "lifecycle", "status": "not_ready",
                  "message": "taking shards: 12 of 32 answer",
                  "checked_at_unix_seconds": at, "latency_millis": at },
            ],
        })
        .to_string()
    };
    assert_eq!(
        readiness(&body(1))?,
        "not_ready; lifecycle not_ready: taking shards: 12 of 32 answer"
    );
    assert_eq!(readiness(&body(1))?, readiness(&body(2))?);
    assert_eq!(
        without_age("it waits for an older node, last heard 300 s ago"),
        "it waits for an older node, last heard … s ago"
    );
    Ok(())
}

#[test]
fn connections_are_read_from_either_release() {
    let previous = "# TYPE tokeira_dsql_pool_class_in_use gauge\n\
        tokeira_dsql_pool_class_in_use{class=\"read\"} 3\n\
        tokeira_dsql_pool_class_in_use{class=\"commit\"} 4\n\
        tokeira_dsql_reservoir_live_connections 20\n\
        tokeira_dsql_reservoir_live_connections_more 99\n";
    assert_eq!(
        Connections::read(previous),
        Connections {
            held: Some(20.0),
            in_use: Some(7.0),
            fleet: None,
        }
    );
    let current = "tokeira_dsql_pool_class_in_use{class=\"read\"} 3\n\
        tokeira_dsql_reservoir_live_connections 20\n\
        tokeira_dsql_node_connections_held{endpoint=\"e\",limited_by=\"none\"} 21\n\
        tokeira_dsql_node_connections_held{endpoint=\"e\",limited_by=\"memory\"} 0\n\
        tokeira_dsql_node_connections_in_use{endpoint=\"e\"} 5\n\
        tokeira_dsql_fleet_connections_held{endpoint=\"e\"} 63\n";
    assert_eq!(
        Connections::read(current),
        Connections {
            held: Some(21.0),
            in_use: Some(5.0),
            fleet: Some(63.0),
        }
    );
}

#[test]
fn an_upgrade_is_read_from_its_three_gauges() {
    let [shards, moved, finished] = texts::UPGRADE;
    let shown = |done: u32| format!("{shards} 32\n{moved} 12\n{finished} {done}\n");
    for (done, finished) in [(0, false), (1, true)] {
        assert_eq!(
            Upgrade::read(&shown(done)),
            Some(Upgrade {
                shards: 32.0,
                moved: 12.0,
                finished,
            })
        );
    }
    // 0.9.1 has none of them, and an upgrade isn't at 0 of 0 shards there.
    assert_eq!(
        Upgrade::read("tokeira_dsql_reservoir_live_connections 20\n"),
        None
    );
}

#[test]
fn only_a_real_change_of_a_row_counts() -> Result<()> {
    let row = |owner: &str, expiry: &str, version: Option<u32>| {
        let mut row = Map::from_iter([
            ("shard_id".to_owned(), json!(7)),
            ("owner".to_owned(), json!(owner)),
            ("lease_expiry".to_owned(), json!(expiry)),
        ]);
        // The column that an upgrade adds.
        if let Some(version) = version {
            row.insert("data_version".to_owned(), json!(version));
        }
        row
    };
    let table = &TABLES[0];
    let mut seen = Rows::default();
    let first = seen.change(table, vec![row("a", "1", None)])?;
    assert_eq!(first.len(), 1);
    assert_eq!(first[0]["first_look"], true);
    assert_eq!(
        seen.change(table, vec![row("a", "2", None)])?,
        [] as [Value; 0]
    );
    let marked = seen.change(table, vec![row("b", "3", Some(1))])?;
    assert_eq!(marked.len(), 1);
    assert_eq!(marked[0]["first_look"], false);
    assert_eq!(marked[0]["before"]["owner"], "a");
    assert_eq!(marked[0]["row"]["data_version"], 1);
    let gone = seen.change(table, Vec::new())?;
    assert_eq!((gone.len(), &gone[0]["row"]), (1, &Value::Null));
    Ok(())
}

#[test]
fn a_repeated_request_for_the_store_counts_once() -> Result<()> {
    let row = |renewed: &str, request: &[(&str, Value)]| {
        let mut row = Map::from_iter([
            ("claim_name".to_owned(), json!("tokeirad-owner")),
            ("owner_id".to_owned(), json!("a")),
            ("updated_at".to_owned(), json!(renewed)),
        ]);
        row.extend(
            request
                .iter()
                .map(|(name, value)| ((*name).to_owned(), value.clone())),
        );
        row
    };
    let at = |time: &str| ("handover_requested_at", json!(time));
    let by = ("handover_requested_by", json!("b"));
    let table = TABLES
        .iter()
        .find(|table| table.name == "tokeira_control_lease")
        .context("the claims aren't watched")?;
    let mut seen = Rows::default();
    let mut changes = |row| Ok::<_, anyhow::Error>(seen.change(table, vec![row])?.len());
    // The store of a release that has neither column.
    assert_eq!(changes(row("1", &[]))?, 1);
    assert_eq!(changes(row("2", &[]))?, 0);
    // The empty column of the time alone is no change either.
    assert_eq!(
        changes(row("3", &[("handover_requested_at", Value::Null)]))?,
        0
    );
    assert_eq!(changes(row("4", &[at("4"), by.clone()]))?, 1);
    assert_eq!(changes(row("5", &[at("5"), by]))?, 0);
    Ok(())
}
