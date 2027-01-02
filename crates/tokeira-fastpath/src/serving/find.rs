//! Finds a run, and the last run of a workflow ID, wherever they are.
//!
//! Memory has the runs that still have something to do, and of those that have finished the ones
//! that somebody has used not long ago. The store has the others. Nobody else has to know the
//! difference: whoever wants a run asks here ([`Logs::find`]), and has it in memory for as long as
//! he keeps the answer.
//!
//! **One read for all.** The first one who asks for a run that memory doesn't have begins a read,
//! and those who come while it is under way wait for the same one. The read is a task of its own
//! and has a deadline. So a caller who gives up takes it from nobody, and a read that nobody waits
//! for any more comes to its end all the same. It runs where the fast path was opened and not where
//! the caller is, because his runtime can end before the server's. A call for a run in memory reads
//! nothing.
//!
//! **Unknown isn't absent.** A workflow ID is free only if the store says so. If the store doesn't
//! answer, or names a run that can't be read, that is an error and never "there is none". A start
//! asks while it has the lock of the ID, and keeps that until its run is durable. Nobody else can
//! begin a run of the ID meanwhile, so what the store has said is still true then.
//!
//! **A run that can't be read harms nobody else.** If it still has something to do, memory notes
//! why it can't be read, so that the log keeps what it has of it. If it had finished, nothing of it
//! stays here, and the next one who asks reads it again. The log output names it once.

use std::{
    collections::{HashMap, HashSet, hash_map::Entry},
    fmt,
    sync::{Arc, Mutex, MutexGuard, PoisonError},
};

use tokeira_chasm::ExecutionKey;
use tokeira_storage::fast_path::{FastPathStore, IdHash, LOGS, Place, StoredRunRow, is_unreadable};
use tokeira_types::RunKey;
use tokio::{
    runtime::Handle,
    sync::watch,
    time::{Instant, timeout_at},
};

use super::Logs;
use crate::{
    nodes::place,
    record::{Nodes, StoredCopy},
    residents::{IdGuard, Pinned, Residents, Stage, StoreUnavailable, Table, id_of},
    stored,
    writer::{PATIENCE, WriteError, no_answer},
};

/// Of how many runs the log output remembers that it has named them.
const NAMED: usize = 1_000;

/// Why nobody can say at the moment what a run is, or whether there is one.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum LookupError {
    /// The fast path doesn't serve.
    #[error(transparent)]
    Closed(#[from] WriteError),
    /// The store doesn't answer.
    #[error(transparent)]
    Store(#[from] StoreUnavailable),
    /// The run is there, but nobody can read it. Whoever asks for it hears of it, and so does
    /// whoever wants to begin another one with its workflow ID.
    #[error("run {} is stored, but it can't be read: {why}", .run.0)]
    SetAside {
        /// The run.
        run: RunKey,
        /// What is wrong with it.
        why: Arc<str>,
    },
}

/// The log of a run and a share in it, or `None` if there is no such run.
type Found = Result<Option<(u8, Pinned)>, LookupError>;

/// What a row says of its run, or why nobody can tell.
type Whole = Result<(ExecutionKey, StoredCopy, Nodes), String>;

/// The runs that are being read, each with where to hear what comes of it.
type UnderWay = HashMap<RunKey, watch::Receiver<Option<Found>>>;

/// The reads of single runs, one at a time for each of them.
pub(super) struct Reads {
    store: Arc<dyn FastPathStore>,
    residents: Arc<Residents>,
    /// While somebody has this, no read begins and none ends. It comes before the tables.
    under_way: Mutex<UnderWay>,
    /// The runs that can't be read, that memory has nothing of, and that the log output has named.
    named: Mutex<HashSet<RunKey>>,
}

impl fmt::Debug for Reads {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Reads").finish_non_exhaustive()
    }
}

/// A run as the store has it.
struct Stored {
    log: u8,
    /// Whether it still has something to do.
    is_active: bool,
    whole: Whole,
}

impl Reads {
    pub(super) fn new(store: Arc<dyn FastPathStore>, residents: Arc<Residents>) -> Self {
        Self {
            store,
            residents,
            under_way: Mutex::default(),
            named: Mutex::default(),
        }
    }

    fn under_way(&self) -> MutexGuard<'_, UnderWay> {
        self.under_way
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// What memory says of `run`. `None` if it doesn't have all of it. Without a `log` this looks
    /// into all of them.
    fn in_memory(&self, log: Option<u8>, run: RunKey) -> Option<Found> {
        let mut logs = log.map_or(0..LOGS, |log| log..log + 1);
        logs.find_map(|log| in_table(log, &mut self.residents.table(log), run))
    }

    /// [`Logs::find`]. A read that begins here runs on `runtime`.
    pub(super) async fn find(
        self: &Arc<Self>,
        runtime: &Handle,
        log: Option<u8>,
        run: RunKey,
    ) -> Found {
        if let Some(found) = self.in_memory(log, run) {
            return found;
        }
        let (mut comes, begins) = {
            let mut under_way = self.under_way();
            // A read of it can have ended since that look. From here on none does.
            if let Some(found) = self.in_memory(log, run) {
                return found;
            }
            match under_way.entry(run) {
                Entry::Occupied(read) => (read.get().clone(), None),
                Entry::Vacant(place) => {
                    let (tells, comes) = watch::channel(None);
                    self.begins(run);
                    let read = Read {
                        reads: self.clone(),
                        run,
                        tells,
                        is_over: false,
                    };
                    (place.insert(comes).clone(), Some(read))
                }
            }
        };
        // Without the lock, because a runtime that has ended drops the read at once.
        if let Some(read) = begins {
            runtime.spawn(read.carry_out());
        }
        // The read has a deadline, so this has none of its own.
        let found = comes.wait_for(Option::is_some).await;
        let found = found.ok().and_then(|found| found.clone());
        found.unwrap_or_else(|| {
            let why = "the read of a run was given up".to_owned();
            Err(StoreUnavailable(why).into())
        })
    }

    /// A read of `run` begins now. Nobody knows in which log the run is.
    fn begins(&self, run: RunKey) {
        for log in 0..LOGS {
            self.residents.table(log).read_begins(run);
        }
    }

    /// What the store says of `run`, decoded.
    async fn row(&self, run: RunKey, until: Instant) -> Result<Option<Stored>, LookupError> {
        let error = match timeout_at(until, self.store.run(run)).await {
            Ok(Ok(None)) => return Ok(None),
            Ok(Ok(Some(row))) if row.log < LOGS => {
                return Ok(Some(Stored {
                    log: row.log,
                    is_active: matches!(row.place, Place::Active { .. }),
                    whole: run_of(&row),
                }));
            }
            Ok(Ok(Some(row))) => {
                let why = format!("it is of log {}, and there are {LOGS}", row.log);
                return Err(self.unreadable(run, None, &why));
            }
            Ok(Err(error)) if is_unreadable(&error) => {
                return Err(self.unreadable(run, None, &format!("{error:#}")));
            }
            Ok(Err(error)) => format!("{error:#}"),
            Err(_) => no_answer(PATIENCE),
        };
        tracing::warn!(run = %run.0, error, "a run of the fast path wasn't read");
        Err(StoreUnavailable(error).into())
    }

    /// What comes of the read of `run`, for which the store has said `row`. `None` if the run has
    /// left memory since the read began, because the store can have said what was before that.
    fn takes(&self, run: RunKey, row: Result<Option<Stored>, LookupError>) -> Option<Found> {
        let its_log = match &row {
            Ok(Some(stored)) => Some(stored.log),
            _ => None,
        };
        let (mut is_old, mut known, mut its_table) = (false, None, None);
        // The table of its own log comes last and stays locked, so that nothing can happen to the
        // run between the look at the mark and the load.
        let others = (0..LOGS).filter(|log| Some(*log) != its_log);
        for log in others.chain(its_log) {
            let mut table = self.residents.table(log);
            is_old |= table.read_ends(run);
            // Somebody else can have brought it into memory, or begun it.
            known = known.or_else(|| in_table(log, &mut table, run));
            its_table = (Some(log) == its_log).then_some(table);
        }
        if known.is_some() {
            return known;
        }
        let stored = match row {
            Ok(_) if is_old => return None,
            Ok(stored) => stored,
            Err(error) => return Some(Err(error)),
        };
        let (Some(stored), Some(mut table)) = (stored, its_table) else {
            return Some(self.is_nowhere(run));
        };
        let log = stored.log;
        Some(match load(&mut table, run, stored.whole) {
            Ok(pinned) => Ok(Some((log, pinned))),
            Err(why) => {
                let stays = stored.is_active || table.get(run).is_some();
                Err(self.unreadable(run, stays.then_some((log, table)), &why))
            }
        })
    }

    /// What it means that the store doesn't have `run`, and memory doesn't have all of it.
    fn is_nowhere(&self, run: RunKey) -> Found {
        for log in 0..LOGS {
            let table = self.residents.table(log);
            let resident = table.get(run);
            // Only a start finds such a run in the log. One that has begun since has all.
            if resident.is_some_and(|run| matches!(run.stage(), Stage::Cut { .. })) {
                let why = "the store doesn't have its copy";
                return Err(self.unreadable(run, Some((log, table)), why));
            }
        }
        Ok(None)
    }

    /// Nobody can read `run`, for the reason `why`. If it still has something to do, or the log has
    /// something of it, `stays` is its log and that one's table, and memory notes it there.
    fn unreadable(
        &self,
        run: RunKey,
        stays: Option<(u8, MutexGuard<'_, Table>)>,
        why: &str,
    ) -> LookupError {
        match stays {
            Some((log, mut table)) => set_aside(log, &mut table, run, why),
            None if self.is_new(run) => say_that_it_is_unreadable(None, run, why),
            None => {}
        }
        LookupError::SetAside {
            run,
            why: why.into(),
        }
    }

    /// Whether the log output hasn't named `run` yet. There can be many of them, and to name one
    /// twice does no harm.
    fn is_new(&self, run: RunKey) -> bool {
        let mut named = self.named.lock().unwrap_or_else(PoisonError::into_inner);
        if named.len() >= NAMED {
            named.clear();
        }
        named.insert(run)
    }

    /// How many reads are under way.
    #[cfg(test)]
    pub(super) fn count(&self) -> usize {
        self.under_way().len()
    }
}

/// The read of a run that is under way.
///
/// It can end at any time, because its task ends with its runtime. So it gives its place in the
/// lists back when it is dropped. Otherwise the run could never be read again.
struct Read {
    reads: Arc<Reads>,
    run: RunKey,
    tells: watch::Sender<Option<Found>>,
    /// It has given its place back, and the next read of the run can have taken it.
    is_over: bool,
}

impl Read {
    /// Read the run and tell those who wait.
    async fn carry_out(mut self) {
        let until = Instant::now() + PATIENCE;
        let found = loop {
            let row = self.reads.row(self.run, until).await;
            let mut under_way = self.reads.under_way();
            if let Some(found) = self.reads.takes(self.run, row) {
                // From here on it is in memory, or the next one who asks looks for himself.
                under_way.remove(&self.run);
                self.is_over = true;
                break found;
            }
            self.reads.begins(self.run);
        };
        let log = found.iter().flatten().map(|(log, _)| *log).next();
        let reads = self.reads.clone();
        // The share in the run goes with those who wait.
        self.tells.send_replace(Some(found));
        drop(self);
        if let Some(log) = log {
            reads.residents.let_go(log).await;
        }
    }
}

impl Drop for Read {
    fn drop(&mut self) {
        if self.is_over {
            return;
        }
        let mut under_way = self.reads.under_way();
        for log in 0..LOGS {
            self.reads.residents.table(log).read_ends(self.run);
        }
        under_way.remove(&self.run);
    }
}

/// What `table`, which is that of `log`, says of `run`. `None` if it doesn't have all of it.
fn in_table(log: u8, table: &mut Table, run: RunKey) -> Option<Found> {
    match table.get(run)?.stage() {
        Stage::Cut { .. } => None,
        Stage::Aside(why) => {
            let why = why.clone();
            Some(Err(LookupError::SetAside { run, why }))
        }
        Stage::Running | Stage::Owing | Stage::Settled => {
            table.pin(run).map(|pinned| Ok(Some((log, pinned))))
        }
    }
}

/// Bring what was read of `run` into `table`.
fn load(table: &mut Table, run: RunKey, whole: Whole) -> Result<Pinned, String> {
    let (key, copy, nodes) = whole?;
    let loaded = table.load(run, key, copy, nodes);
    loaded.map_err(|why| why.to_string())?;
    let pinned = table.pin(run);
    pinned.ok_or_else(|| "it is gone as soon as it was loaded".to_owned())
}

/// The run that `row` holds, if it is the one that the row is of.
///
/// Memory finds a workflow by the key that is in the body. If that were damaged and nobody looked,
/// the run would stand for another workflow, and its own ID would be free.
fn run_of(row: &StoredRunRow) -> Whole {
    let (key, copy, nodes) = stored::read(row).map_err(|error| error.to_string())?;
    match place(&key) {
        Ok(place) if place == (row.log, row.run) => Ok((key, copy, nodes)),
        Ok((log, run)) => Err(format!(
            "it says that it is run {} of log {log}, but its row is that of another one",
            run.0
        )),
        Err(error) => Err(format!("its key is damaged: {error:#}")),
    }
}

/// Note in `table`, which is that of `log`, that nobody can read `run`, and why.
pub(super) fn set_aside(log: u8, table: &mut Table, run: RunKey, why: &str) {
    say_that_it_is_unreadable(Some(log), run, why);
    table.set_aside(run, why);
}

fn say_that_it_is_unreadable(log: Option<u8>, run: RunKey, why: &str) {
    tracing::error!(
        log,
        run = %run.0,
        why,
        "a workflow of the fast path is stored, but it can't be read. The others go on without it"
    );
}

impl Logs {
    /// The run `run`, wherever it is, and the log that it belongs to. It stays in memory for as
    /// long as the caller keeps the answer. `None` if there is no such run. Without a `log` this
    /// looks into all of them.
    ///
    /// Only a caller that has the lock of the run's workflow ID knows that nobody changes or
    /// deletes it meanwhile.
    ///
    /// # Errors
    ///
    /// If the fast path doesn't serve. If the store doesn't answer within five seconds, or has the
    /// run and nobody can read it.
    pub(crate) async fn find(
        &self,
        log: Option<u8>,
        run: RunKey,
    ) -> Result<Option<(u8, Pinned)>, LookupError> {
        // What the store says while an earlier server may still write is of no use.
        self.ready().await?;
        self.reads.find(self.runtime(), log, run).await
    }

    /// The last run of the workflow ID `id`, whose runs belong to `log`. It stays in memory for as
    /// long as the caller keeps the answer. `None` says that there is none, so that the ID is free.
    ///
    /// That is certain, and stays so, only for a caller that has the lock of the ID, and shows it
    /// with `guard`. Memory then knows the ID from here on. Whoever only looks needs no lock.
    ///
    /// # Errors
    ///
    /// As [`Self::find`] says. Then nobody knows whether the ID is free.
    pub(crate) async fn last_run(
        &self,
        log: u8,
        id: IdHash,
        guard: Option<&IdGuard>,
    ) -> Result<Option<(RunKey, Pinned)>, LookupError> {
        self.ready().await?;
        let known = self.residents.table(log).last_run(id);
        let run = match known {
            Some(last) => last.run,
            None => match self.last_runs.get(self.runtime(), log, id).await? {
                Some(row) => row.run,
                None => return Ok(None),
            },
        };
        let found = self.reads.find(self.runtime(), Some(log), run).await?;
        let Some((_, pinned)) = found else {
            let why = "it is the last run of its workflow ID, but the store doesn't have it";
            return Err(self.reads.unreadable(run, None, why));
        };
        let mut table = self.residents.table(log);
        if table.get(run).and_then(id_of) != Some(id) {
            drop(table);
            let why = "a workflow ID names it as its last run, but it is of another one";
            return Err(self.reads.unreadable(run, None, why));
        }
        if guard.is_some() {
            table.is_the_last(id, run);
        }
        Ok(Some((run, pinned)))
    }
}
