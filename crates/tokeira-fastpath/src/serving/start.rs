//! Takes the logs over and brings what they hold into memory.
//!
//! 1. Read the rows of the logs. If one is of a release that this one doesn't know, nothing in
//!    the store is changed.
//! 2. Look whether this server still holds the claim of the node. Only then is nobody else
//!    using the store, and the owners in the rows are those of servers that are gone. The
//!    server may sleep at any point after that: each later step changes something only as long
//!    as nobody else has come.
//! 3. In each log, become the owner in place of the one that was read, and then write a claim
//!    after the newest segment. From the first on, the owner before can begin no append. The
//!    one that may still have been under way is before the claim or was refused. So the claim
//!    ends what this server didn't write.
//! 4. Read each log up to the claim, and apply its records.
//!
//! The logs are taken side by side, each by a task of its own, so more cores make it faster.
//! The next page of a log is on its way while the one before it is applied.
//!
//! A store that doesn't answer is asked again, for as long as it takes. Only when somebody else
//! comes in between does a start begin again, under a new name.

use std::{sync::Arc, time::Duration};

use anyhow::Result;
use tokeira_storage::fast_path::{
    AppendError, Begins, FORMAT, FastPathStore, LOGS, LogRow, PAGE_BYTES, Segment,
};
use tokio::{
    task::{JoinSet, yield_now},
    time::{Instant, sleep, timeout},
};
use uuid::Uuid;

use super::{Holds, StopReason};
use crate::{
    record::{Claim, FrameReader},
    residents::{Mismatch, Table},
    writer::{AT_ONCE, FIRST_PAUSE, PATIENCE, no_answer},
};

/// All logs, taken over and read.
pub(super) struct Opened {
    /// The name under which this server has them.
    pub(super) owner: Uuid,
    /// In order.
    pub(super) logs: Vec<OpenedLog>,
    /// How long it took until they were this server's, and then to read them.
    pub(super) phases: [(&'static str, Duration); 2],
}

/// A log, taken over and read.
pub(super) struct OpenedLog {
    log: u8,
    claimed: Instant,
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
pub(super) async fn open(store: &Arc<dyn FastPathStore>, holds: &Holds) -> Result<Opened, Failed> {
    let begun = Instant::now();
    let rows = ask("read the logs' rows", || store.logs()).await;
    if !holds() {
        let why = "this server doesn't hold the claim of the node";
        return Err(Failed::Again(why.to_owned()));
    }
    for row in &rows {
        if row.format > FORMAT || row.logs != u16::from(LOGS) || row.log >= LOGS {
            return Err(Failed::Stop(StopReason::UnknownFormat {
                log: row.log,
                format: row.format,
                logs: row.logs,
            }));
        }
    }

    let owner = Uuid::new_v4();
    let mut tasks = JoinSet::new();
    for log in 0..LOGS {
        let previous = rows.iter().find(|row| row.log == log).map(|row| row.owner);
        let store = store.clone();
        tasks.spawn(OneLog { store, log, owner }.open(previous));
    }
    let mut logs = Vec::with_capacity(LOGS.into());
    while let Some(opened) = tasks.join_next().await {
        // Leaving here ends the other tasks. What they may still have sent is refused or does
        // no harm, as after a crash.
        logs.push(opened.unwrap_or_else(|error| Err(Failed::Again(error.to_string())))?);
    }
    logs.sort_by_key(|log| log.log);
    let claimed = logs.iter().map(|log| log.claimed).max().unwrap_or(begun);
    let phases = [
        ("take_over", claimed - begun),
        ("read_tails", claimed.elapsed()),
    ];
    Ok(Opened {
        owner,
        logs,
        phases,
    })
}

/// One of the logs that a start takes.
struct OneLog {
    store: Arc<dyn FastPathStore>,
    log: u8,
    owner: Uuid,
}

impl OneLog {
    async fn open(self, previous: Option<Uuid>) -> Result<OpenedLog, Failed> {
        let taken = || self.store.take_over(self.log, self.owner, previous);
        let (row, next) = ask("take a log over", taken).await;
        if row.owner != self.owner {
            return Err(self.lost());
        }
        let claim = self.claim(next).await?;
        let claimed = Instant::now();
        let table = self.read(row.first_segment, claim).await?;
        Ok(OpenedLog {
            log: self.log,
            claimed,
            next: claim + 1,
            table,
        })
    }

    /// Write the claim, at `number` if that is free. Gives the number that it has.
    async fn claim(&self, mut number: u64) -> Result<u64, Failed> {
        let body = Claim::new(self.owner).body();
        let mut pause = FIRST_PAUSE;
        loop {
            let sent = self.store.claim(self.log, self.owner, number, &body);
            let error = match timeout(PATIENCE, sent).await {
                Ok(Ok(())) => return Ok(number),
                Ok(Err(error)) => error,
                Err(_) => AppendError::Unknown(no_answer()),
            };
            match error {
                AppendError::Taken | AppendError::Unknown(_) => {}
                AppendError::NotOwner => return Err(self.lost()),
                AppendError::RowExists | AppendError::Refused(_) => {
                    return Err(Failed::Again(error.to_string()));
                }
            }
            // An attempt that arrives late has to meet its own number. So the claim moves on
            // only when that is taken.
            let mut next = number;
            loop {
                let page = self.page(next).await;
                if let Some(own) = page.iter().find(|segment| self.is_claim(segment)) {
                    return Ok(own.number);
                }
                let Some(last) = page.last() else { break };
                next = last.number + 1;
            }
            if next == number {
                tracing::warn!(log = self.log, %error, "a log of the fast path isn't claimed yet");
                sleep(pause).await;
                pause = (2 * pause).min(PATIENCE);
            }
            number = next;
        }
    }

    fn is_claim(&self, segment: &Segment) -> bool {
        segment.begins == Begins::Claim && segment.body == Claim::new(self.owner).body()
    }

    /// Bring what the log has from `first` to this server's claim into memory.
    async fn read(&self, first: u64, claim: u64) -> Result<Table, Failed> {
        let mut rebuilt = Rebuilt {
            frames: FrameReader::default(),
            table: Table::default(),
            next: first,
        };
        let mut page = self.page(first).await;
        while let Some(last) = page.last() {
            let last = last.number;
            if last < claim {
                let next = async { Ok(self.page(last + 1).await) };
                ((), page) = tokio::try_join!(self.take(&mut rebuilt, page), next)?;
                continue;
            }
            // A server that has come since can have written more, which isn't for this one.
            page.retain(|segment| segment.number <= claim);
            self.take(&mut rebuilt, page).await?;
            return Ok(rebuilt.table);
        }
        Err(self.gap(rebuilt.next).await)
    }

    async fn take(&self, rebuilt: &mut Rebuilt, page: Vec<Segment>) -> Result<(), Failed> {
        let mut since = 0;
        for segment in page {
            if segment.number != rebuilt.next {
                return Err(self.gap(rebuilt.next).await);
            }
            rebuilt.next += 1;
            rebuilt.table.tail.segments += 1;
            rebuilt.table.tail.bytes += segment.body.len() as u64;
            let number = segment.number;
            let frames = rebuilt.frames.read(segment);
            for (from, frame) in frames.map_err(|error| self.unreadable(number, error.into()))? {
                let applied = rebuilt.table.apply(from, &frame);
                applied.map_err(|error| self.unreadable(number, error))?;
                since += 1;
                if since % AT_ONCE == 0 {
                    // The server answers for other namespaces meanwhile.
                    yield_now().await;
                }
            }
        }
        Ok(())
    }

    /// A page of the log from `from` on.
    async fn page(&self, from: u64) -> Vec<Segment> {
        let read = || self.store.segments(self.log, from, PAGE_BYTES);
        ask("read a log", read).await
    }

    fn unreadable(&self, number: u64, error: Mismatch) -> Failed {
        let (log, why) = (self.log, format!("segment {number}: {error}"));
        Failed::Stop(StopReason::Diverged { log, why })
    }

    /// The segment `number` isn't there. If the log still belongs to this server, it is damaged.
    /// If not, somebody else has it and may have deleted the segment.
    async fn gap(&self, number: u64) -> Failed {
        let rows = ask("read the logs' rows", || self.store.logs()).await;
        let owned = |row: &LogRow| row.log == self.log && row.owner == self.owner;
        if rows.iter().any(owned) {
            let (log, why) = (self.log, format!("segment {number} is missing"));
            return Failed::Stop(StopReason::Diverged { log, why });
        }
        self.lost()
    }

    fn lost(&self) -> Failed {
        Failed::Again(format!("another server has log {}", self.log))
    }
}

/// What a start has read of a log so far.
struct Rebuilt {
    frames: FrameReader,
    table: Table,
    /// The number that the next segment must have.
    next: u64,
}

/// Ask the store until it answers, after pauses that grow. `what` says for what.
async fn ask<T, F>(what: &str, call: impl Fn() -> F) -> T
where
    F: Future<Output = Result<T>>,
{
    let mut pause = FIRST_PAUSE;
    loop {
        let error = match timeout(PATIENCE, call()).await {
            Ok(Ok(answer)) => return answer,
            Ok(Err(error)) => format!("{error:#}"),
            Err(_) => no_answer(),
        };
        tracing::warn!(error, "the fast path can't {what}, and tries again");
        sleep(pause).await;
        pause = (2 * pause).min(PATIENCE);
    }
}
