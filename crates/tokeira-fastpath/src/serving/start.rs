//! Takes the logs over and brings what they hold into memory.
//!
//! 1. Read the rows of the logs. If one is of a release that this one doesn't know, or can't be
//!    read at all, the fast path ends and nothing in the store is changed.
//! 2. Look whether this server still holds the claim of the node. Only then is nobody else
//!    using the store, and the owners in the rows are those of servers that are gone. The
//!    server may sleep at any point after that: each later step changes something only as long
//!    as nobody else has come.
//! 3. In each log, become the owner in place of the one that was read. From then on that one
//!    can begin no append.
//! 4. Read the log until nothing more is there, and apply its records.
//! 5. Write a claim right after the last segment. The one append that may still have been under
//!    way can have that number by then. Then read that too, and try again after it.
//! 6. Bring the runs into memory that the log doesn't have as a whole: those that still have
//!    something to do, and those that it knows only in part.
//! 7. Once all logs have come so far, look once more whether this server holds the claim of the
//!    node.
//!
//! **Step 6 takes longer the more workflows run**, and nobody is answered before it is done. That
//! is all right only as long as nobody uses the fast path. It goes as soon as such runs are loaded
//! in the background and when somebody asks for them. Until then nothing may open the logs for a
//! namespace.
//!
//! The claim is the only thing that can end the reading. The store writes it only while the log
//! names this server, so nobody else can have written or trimmed before that, and everything
//! that was read before it was the whole log. A page alone never says so. While this server
//! slept, another one could have taken the log over and trimmed it, and the page would have only
//! what that one left.
//!
//! The logs are taken side by side, each by a task of its own, so more cores make it faster.
//! The next page of a log is on its way while the one before it is applied.
//!
//! A store that doesn't answer is asked again, for as long as it takes. A start begins again,
//! under a new name, when somebody else has come in between or this server has lost the claim of
//! the node. It looks at that claim before each page. Otherwise it could read for ever behind
//! another server that is busy writing.

use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use anyhow::Result;
use tokeira_storage::fast_path::{
    AppendError, Begins, FORMAT, FastPathStore, LOGS, LogRow, PAGE_BYTES, Segment, StoredRunRow,
    VALUE_BYTES, is_unreadable,
};
use tokeira_types::RunKey;
use tokio::{
    task::{JoinSet, yield_now},
    time::{Instant, sleep, timeout},
};
use uuid::Uuid;

use super::{Holds, StopReason};
use crate::{
    record::{Claim, FrameReader},
    residents::{Mismatch, Table},
    stored,
    writer::{AT_ONCE, FIRST_PAUSE, PATIENCE, longer, no_answer},
};

/// How many stored runs a page has at most.
const RUNS: usize = 100;

/// All logs, taken over and read.
pub(super) struct Opened {
    /// The name under which this server has them.
    pub(super) owner: Uuid,
    /// In order.
    pub(super) logs: Vec<OpenedLog>,
    /// How long it took until they were this server's, and then to read and claim them.
    pub(super) phases: [(&'static str, Duration); 2],
}

/// A log, taken over and read.
pub(super) struct OpenedLog {
    log: u8,
    taken: Instant,
    /// The number after the claim.
    pub(super) next: u64,
    /// What it holds.
    pub(super) table: Table,
}

/// Why a start has come to nothing.
#[derive(Debug)]
pub(super) enum Failed {
    /// Another one can work.
    Again(String),
    /// No other one will.
    Stop(StopReason),
}

/// Take over all logs of `store` and read them. `holds` says whether this server holds the claim
/// of the node.
pub(super) async fn open(
    store: &Arc<dyn FastPathStore>,
    holds: &Arc<Holds>,
) -> Result<Opened, Failed> {
    let begun = Instant::now();
    let rows = ask("read the logs' rows", || store.logs(), || false).await;
    let rows = rows.map_err(|why| Failed::Stop(StopReason::UnreadableRow(why)))?;
    still(holds)?;
    for row in &rows {
        known(row.log, row.format, row.logs)?;
    }

    let owner = Uuid::new_v4();
    let mut tasks = JoinSet::new();
    for log in 0..LOGS {
        let previous = rows.iter().find(|row| row.log == log).map(|row| row.owner);
        let log = OneLog {
            store: store.clone(),
            holds: holds.clone(),
            log,
            owner,
            page: AtomicUsize::new(PAGE_BYTES),
        };
        tasks.spawn(log.open(previous));
    }
    let mut logs = Vec::with_capacity(LOGS.into());
    while let Some(opened) = tasks.join_next().await {
        // Leaving here ends the other tasks. What they may still have sent is refused or does
        // no harm, as after a crash.
        logs.push(opened.unwrap_or_else(|error| Err(Failed::Again(error.to_string())))?);
    }
    // One log can have waited long for the others. Whoever has come meanwhile would be found out
    // by the first change, but a look at memory asks nobody.
    still(holds)?;
    logs.sort_by_key(|log| log.log);
    let taken = logs.iter().map(|log| log.taken).max().unwrap_or(begun);
    let phases = [
        ("take_over", taken - begun),
        ("read_tails", taken.elapsed()),
    ];
    Ok(Opened {
        owner,
        logs,
        phases,
    })
}

/// End the fast path if `log` is of a release that this one doesn't know: it has forms up to
/// `format`, and is one of `logs`.
fn known(log: u8, format: u16, logs: u16) -> Result<(), Failed> {
    if format <= FORMAT && logs == u16::from(LOGS) && log < LOGS {
        return Ok(());
    }
    Err(Failed::Stop(StopReason::UnknownFormat {
        log,
        format,
        logs,
    }))
}

/// End this start if the server doesn't hold the claim of the node any more.
fn still(holds: &Arc<Holds>) -> Result<(), Failed> {
    if holds() {
        return Ok(());
    }
    let why = "this server doesn't hold the claim of the node";
    Err(Failed::Again(why.to_owned()))
}

/// One of the logs that a start takes.
struct OneLog {
    store: Arc<dyn FastPathStore>,
    holds: Arc<Holds>,
    log: u8,
    owner: Uuid,
    /// About how many bytes the next page has.
    page: AtomicUsize,
}

impl OneLog {
    async fn open(self, previous: Option<Uuid>) -> Result<OpenedLog, Failed> {
        let take_over = || self.store.take_over(self.log, self.owner, previous);
        let row = self.ask("take a log over", take_over, || false).await?;
        if row.owner != self.owner {
            return Err(self.lost());
        }
        let taken = Instant::now();
        let mut read = Read {
            frames: FrameReader::default(),
            table: Table::that_reads(&row),
            next: row.first_segment,
            claimed: false,
        };
        self.read_on(&mut read).await?;
        let mut pause = FIRST_PAUSE;
        while !read.claimed {
            // An attempt that arrives late has to meet its own number. So the claim moves on
            // only when that is taken.
            let number = read.next;
            let Some(error) = self.claim(&mut read).await? else {
                break;
            };
            self.read_on(&mut read).await?;
            if read.next == number {
                tracing::warn!(log = self.log, %error, "a log of the fast path isn't claimed yet");
                sleep(pause).await;
                pause = (2 * pause).min(PATIENCE);
            }
        }
        self.load_active(&mut read.table).await?;
        self.load_cut(&mut read.table).await?;
        Ok(OpenedLog {
            log: self.log,
            taken,
            next: read.next,
            table: read.table,
        })
    }

    /// Bring all runs into memory that still have something to do, and on top of each what the
    /// log has said since its copy.
    async fn load_active(&self, table: &mut Table) -> Result<(), Failed> {
        let mut after = None;
        loop {
            still(&self.holds)?;
            let page = || self.store.active_runs(self.log, after, RUNS);
            // Nobody can ask for less, so each attempt may take longer than the one before.
            let page = self.ask("read the active runs", page, || true).await?;
            let Some(last) = page.last() else {
                return Ok(());
            };
            after = last.cursor();
            for (index, row) in page.iter().enumerate() {
                load(self.log, table, row);
                if index % AT_ONCE == AT_ONCE - 1 {
                    yield_now().await;
                }
            }
        }
    }

    /// Bring the runs into memory that the log knows only in part, and that weren't among the
    /// active ones.
    async fn load_cut(&self, table: &mut Table) -> Result<(), Failed> {
        let cut: Vec<RunKey> = table.cut().collect();
        for run in cut {
            still(&self.holds)?;
            let row = || self.store.run(run);
            match self.ask("read a run", row, || true).await? {
                Some(row) => load(self.log, table, &row),
                None => set_aside(self.log, table, run, "the store doesn't have its copy"),
            }
        }
        Ok(())
    }

    /// Write the claim after what has been read. Gives the error if only the log can say whether
    /// it is there.
    async fn claim(&self, read: &mut Read) -> Result<Option<AppendError>, Failed> {
        still(&self.holds)?;
        let claim = Segment {
            number: read.next,
            begins: Begins::Claim,
            body: Claim::new(self.owner).body().to_vec(),
        };
        let sent = self
            .store
            .claim(self.log, self.owner, claim.number, &claim.body);
        let error = match timeout(PATIENCE, sent).await {
            Ok(Ok(())) => {
                self.take(read, vec![claim]).await?;
                return Ok(None);
            }
            Ok(Err(error)) => error,
            Err(_) => AppendError::Unknown(no_answer(PATIENCE)),
        };
        match error {
            AppendError::Taken | AppendError::Unknown(_) => Ok(Some(error)),
            AppendError::NotOwner => Err(self.lost()),
            // A claim has nothing that a store could dislike, so the store itself is broken. Once
            // it is repaired the same claim works, and nobody has to restart the server for it.
            // Until then each start comes after a longer pause and says why the one before ended.
            AppendError::RowExists | AppendError::Refused(_) => {
                Err(Failed::Again(error.to_string()))
            }
        }
    }

    /// Bring what the log has from where the reading is into memory, until nothing more is there
    /// or this server's claim is.
    async fn read_on(&self, read: &mut Read) -> Result<(), Failed> {
        let mut page = self.page(read.next).await?;
        while let Some(last) = page.last() {
            let next = self.page(last.number + 1);
            ((), page) = tokio::try_join!(self.take(read, page), next)?;
            if read.claimed {
                break;
            }
        }
        Ok(())
    }

    async fn take(&self, read: &mut Read, page: Vec<Segment>) -> Result<(), Failed> {
        let mut since = 0;
        for segment in page {
            let number = segment.number;
            if number != read.next {
                return Err(self.gap(read.next).await);
            }
            if segment.begins == Begins::Claim {
                let claim = Claim::read(&segment.body);
                let claim = claim.map_err(|error| self.unreadable(number, error.into()))?;
                known(self.log, claim.format, claim.logs)?;
                read.claimed = claim.owner == self.owner;
            }
            read.next += 1;
            read.table.tail.grows(&segment);
            let frames = read.frames.read(segment);
            for (from, frame) in frames.map_err(|error| self.unreadable(number, error.into()))? {
                let applied = read.table.apply(from, &frame);
                applied.map_err(|error| self.unreadable(number, error))?;
                since += 1;
                if since % AT_ONCE == 0 {
                    // The server answers for other namespaces meanwhile.
                    yield_now().await;
                }
            }
            if read.claimed {
                // Whatever is behind it is from a server that has come since.
                break;
            }
        }
        Ok(())
    }

    /// A page of the log from `from` on.
    ///
    /// One that doesn't come within five seconds is asked for again at half the size, down to a
    /// single segment, and that one may take longer each time. Otherwise a start over a slow
    /// connection would never end. Once a page comes quickly, the next one is larger again.
    async fn page(&self, from: u64) -> Result<Vec<Segment>, Failed> {
        still(&self.holds)?;
        let read = || async {
            let (asked, bytes) = (Instant::now(), self.page.load(Ordering::Relaxed));
            let page = self.store.segments(self.log, from, bytes).await?;
            if asked.elapsed() < PATIENCE / 4 {
                let larger = (2 * bytes).min(PAGE_BYTES);
                self.page.store(larger, Ordering::Relaxed);
            }
            Ok(page)
        };
        let smaller = || {
            let bytes = self.page.load(Ordering::Relaxed);
            // For this DSQL reads a single segment, however small, so nobody can ask for less.
            let is_least = bytes <= VALUE_BYTES;
            if !is_least {
                self.page.store(bytes / 2, Ordering::Relaxed);
            }
            is_least
        };
        self.ask("read a log", read, smaller).await
    }

    /// The segment `number` isn't there, but a later one is. If the log still belongs to this
    /// server, it is damaged. If not, somebody else has it and may have deleted the segment.
    async fn gap(&self, number: u64) -> Failed {
        let rows = match self
            .ask("read the logs' rows", || self.store.logs(), || false)
            .await
        {
            Ok(rows) => rows,
            Err(failed) => return failed,
        };
        let owned = |row: &LogRow| row.log == self.log && row.owner == self.owner;
        if rows.iter().any(owned) {
            return self.diverged(format!("segment {number} is missing"));
        }
        self.lost()
    }

    fn unreadable(&self, number: u64, error: Mismatch) -> Failed {
        self.diverged(format!("segment {number}: {error}"))
    }

    fn diverged(&self, why: String) -> Failed {
        let log = self.log;
        Failed::Stop(StopReason::Diverged { log, why })
    }

    fn lost(&self) -> Failed {
        Failed::Again(format!("another server has log {}", self.log))
    }

    async fn ask<T, F>(
        &self,
        what: &str,
        call: impl Fn() -> F,
        slow: impl Fn() -> bool,
    ) -> Result<T, Failed>
    where
        F: Future<Output = Result<T>>,
    {
        let answer = ask(what, call, slow).await;
        answer.map_err(|error| self.diverged(error))
    }
}

/// Put the run of `row` into `table`, which is that of `log`. If that can't be, the others go on
/// without it.
pub(super) fn load(log: u8, table: &mut Table, row: &StoredRunRow) {
    let loaded = stored::read(row).map_err(Mismatch::from);
    let loaded = loaded.and_then(|(key, copy, nodes)| table.load(row.run, key, copy, nodes));
    if let Err(why) = loaded {
        set_aside(log, table, row.run, &why.to_string());
    }
}

fn set_aside(log: u8, table: &mut Table, run: RunKey, why: &str) {
    tracing::error!(
        log,
        run = %run.0,
        why,
        "a workflow of the fast path is stored, but it can't be read. The others go on without it"
    );
    table.set_aside(run, why);
}

/// What a start has read of a log so far.
struct Read {
    frames: FrameReader,
    table: Table,
    /// The number that the next segment must have.
    next: u64,
    /// Whether the last one was this server's claim.
    claimed: bool,
}

/// Ask the store until it answers, after pauses that grow. `what` says for what. `slow` is told
/// of each attempt that was given up because it took too long, five seconds at first. It says
/// whether that had asked for the least there is, and then the next one may take longer.
///
/// Gives an error if the store has something that this release can't read, because it says so
/// each time.
async fn ask<T, F>(what: &str, call: impl Fn() -> F, slow: impl Fn() -> bool) -> Result<T, String>
where
    F: Future<Output = Result<T>>,
{
    let (mut pause, mut patience) = (FIRST_PAUSE, PATIENCE);
    loop {
        let error = match timeout(patience, call()).await {
            Ok(Ok(answer)) => return Ok(answer),
            Ok(Err(error)) if is_unreadable(&error) => {
                return Err(format!("{error:#}"));
            }
            Ok(Err(error)) => format!("{error:#}"),
            Err(_) => {
                let given_up = patience;
                if slow() {
                    patience = longer(patience);
                }
                no_answer(given_up)
            }
        };
        tracing::warn!(error, "the fast path can't {what}, and tries again");
        sleep(pause).await;
        pause = (2 * pause).min(PATIENCE);
    }
}
