//! What a stage reads from its environment. The names stand in
//! `docs/testing/dsql-live-suites.md`; each value has a default where one makes
//! sense, and a value that can't be read is refused with its name.

use std::{env, fmt::Display, path::PathBuf, str::FromStr, time::Duration};

use anyhow::{Context, Result, anyhow, ensure};

/// A variable's value; an empty one counts as absent.
pub(crate) fn text(name: &str) -> Option<String> {
    env::var(name).ok().filter(|value| !value.is_empty())
}

pub(crate) fn required(name: &str) -> Result<String> {
    text(name).with_context(|| format!("set {name}"))
}

pub(crate) fn value<T: FromStr>(name: &str, default: T) -> Result<T>
where
    T::Err: Display,
{
    match text(name) {
        None => Ok(default),
        Some(text) => text
            .parse()
            .map_err(|error| anyhow!("{name} is {text:?}: {error}")),
    }
}

pub(crate) fn seconds(name: &str, default: u64) -> Result<Duration> {
    Ok(Duration::from_secs(value(name, default)?))
}

/// The folder that all stages of one run share.
pub(crate) fn folder() -> Result<PathBuf> {
    Ok(required("TOKEIRA_REHEARSAL_DIR")?.into())
}

/// How many shards the store has. It is written into a store once and is the
/// same for every process on it.
pub(crate) fn shards() -> Result<u32> {
    // A process with its state in memory takes the first shard and no other,
    // and would refuse every run that belongs elsewhere.
    let (default, most) = if in_memory() { (1, 1) } else { (32, u32::MAX) };
    let shards = value("TOKEIRA_REHEARSAL_SHARDS", default)?;
    ensure!(
        (1..=most).contains(&shards),
        "TOKEIRA_REHEARSAL_SHARDS must be above 0, and 1 for a store in memory"
    );
    Ok(shards)
}

fn in_memory() -> bool {
    text("TOKEIRA_REHEARSAL_STORE").as_deref() == Some("memory")
}

/// Where the programs of a run keep their state.
#[derive(Clone, Debug)]
pub(crate) enum Store {
    /// In the process. It serves to try the kit without a database: only a
    /// process running alone can do it, and nothing outlives the process.
    Memory,
    Dsql(Dsql),
}

/// A database, and the table through which its connections are counted.
#[derive(Clone, Debug)]
pub(crate) struct Dsql {
    pub(crate) endpoint: String,
    pub(crate) region: String,
    pub(crate) table: String,
    pub(crate) cluster: String,
}

impl Store {
    pub(crate) fn from_env() -> Result<Self> {
        if in_memory() {
            return Ok(Self::Memory);
        }
        let table = required("TOKEIRA_DSQL_DISTRIBUTED_RATE_LIMITER_TABLE")?;
        // The controller makes the table's name from the cluster's
        // (apps/tokeira-controller/src/main.rs:335-338 @ v0.9.1), while a node
        // is told it. They count together only if both names are the same.
        let cluster = table
            .strip_suffix("-dsql-rate-limiter")
            .filter(|name| !name.is_empty())
            .context(
                "TOKEIRA_DSQL_DISTRIBUTED_RATE_LIMITER_TABLE must be \
                 <cluster_name>-dsql-rate-limiter, the name the controller uses",
            )?
            .to_owned();
        Ok(Self::Dsql(Dsql {
            endpoint: required("TOKEIRA_DSQL_DISTRIBUTED_ENDPOINT")?,
            region: required("TOKEIRA_DSQL_DISTRIBUTED_REGION")?,
            table,
            cluster,
        }))
    }
}
