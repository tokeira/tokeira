//! Whether this server serves the fast path, and the way to its logs.
//!
//! [`Logs`] is closed until the first namespace asks for the fast path. Then it takes the logs
//! over and reads them. Calls wait for that, for at most five seconds. Once it serves, a call
//! takes the lock of its workflow ID ([`Logs::lock`]), finds its run, which need not be in memory
//! (`find`), and hands its change over ([`Logs::write`]).
//!
//! It ends in one of two ways. The server stops ([`Logs::shut_down`]), or it finds out that it
//! can't go on ([`StopReason`]). In both cases it ends for all logs, and for good. A new start
//! reads everything again.

use std::{
    fmt,
    pin::pin,
    sync::{Arc, OnceLock},
    time::Duration,
};

use metrics::gauge;
use tokeira_storage::fast_path::{FORMAT, FastPathStore, IdHash, LOGS};
use tokio::{
    runtime::Handle,
    sync::watch,
    task::JoinSet,
    time::{sleep, timeout},
};
use uuid::Uuid;

use crate::{
    metrics::START_PHASE_SECONDS,
    residents::{Hold, IdGuard, LastRuns, Residents},
    writer::{CopySource, Entry, FIRST_PAUSE, PATIENCE, Queue, WriteError, Writer, report_tail},
};

mod find;
mod start;
#[cfg(test)]
mod tests;

pub use find::LookupError;
use find::Reads;

/// How far the fast path is in this process.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Serving {
    /// No namespace has asked for it so far.
    Closed,
    /// The logs are being taken over and read. Calls wait.
    Opening,
    /// It serves.
    Serving,
    /// It has ended for good in this process.
    Stopped(StopReason),
}

/// Why the fast path has ended in this process. Each says what to do about it.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum StopReason {
    /// Another server has the logs.
    #[error(
        "another server has taken over log {log} of the fast path{}. Only one server can use a \
         store. If it should be this one, stop the other one and restart this one",
        .by.map(|by| format!(" as owner {by}")).unwrap_or_default()
    )]
    Replaced {
        /// The log that showed it.
        log: u8,
        /// The new owner, if that was known at once. Nothing waits for it. If it wasn't, the
        /// log output has it, as soon as the store has said it.
        by: Option<Uuid>,
    },
    /// The store is that of another release. If the row of the log says so, nothing in the store
    /// was changed. If only a claim in the log does, this server has taken the logs over by then,
    /// and has served nothing.
    #[error(
        "log {log} of the fast path has format {format} and is one of {logs}. This release knows \
         formats up to {FORMAT} and stores with {LOGS} logs. Run the release that ran on this \
         store last, or a later one"
    )]
    UnknownFormat {
        /// The log.
        log: u8,
        /// The newest form of its records and rows.
        format: u16,
        /// How many logs the store has.
        logs: u16,
    },
    /// The row of a log has something that no release known here writes, so nobody can say what
    /// the log holds. Nothing in the store was changed.
    #[error(
        "a log of the fast path can't be read: {0}. If a later release has run on this store, run \
         that one. If not, the row is damaged. Repair it from a known good backup and restart"
    )]
    UnreadableRow(String),
    /// Memory and the log disagree, or the log can't be read. Neither can be used to go on.
    #[error(
        "memory and log {log} of the fast path disagree: {why}. A restart reads the log again. \
         Please report this, because it is a defect"
    )]
    Diverged {
        /// The log.
        log: u8,
        /// What doesn't fit.
        why: String,
    },
    /// The server is being stopped.
    #[error("the server is stopping")]
    ShuttingDown,
}

/// Says whether this server still holds the claim of the node.
type Holds = dyn Fn() -> bool + Send + Sync;

/// The logs of a store and what memory knows of them, for the one server that uses the store.
pub struct Logs {
    store: Arc<dyn FastPathStore>,
    copies: Arc<dyn CopySource>,
    holds: Arc<Holds>,
    state: Arc<State>,
    residents: Arc<Residents>,
    /// What isn't in memory comes from the store with these: the runs, and which run is the last
    /// one of a workflow ID.
    reads: Arc<Reads>,
    last_runs: LastRuns,
    /// Where the logs were opened. A read for several callers runs there, because each of them can
    /// have a runtime of his own, and that can end before the others'.
    runtime: OnceLock<Handle>,
    /// The ways into the logs, once they are open.
    queues: OnceLock<Vec<Queue>>,
    /// Has a receiver for as long as the one task runs that has the start and then the writers.
    /// Its value says nothing. That it closes says that the last writer has ended.
    running: watch::Sender<()>,
    /// That task, so that a test can have the server die.
    #[cfg(test)]
    task: OnceLock<tokio::task::AbortHandle>,
}

impl fmt::Debug for Logs {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Logs")
            .field("serving", &self.serving())
            .finish_non_exhaustive()
    }
}

impl Logs {
    /// The logs of `store`, closed. `holds` says whether this server still holds the claim of
    /// the node. A start asks it before it takes anything over, before each page that it reads,
    /// and once more before it serves. After that, each call to somebody outside asks it. `copies`
    /// says which runs the writers copy into the store, and `residents`, which is empty, how much
    /// of what is there stays in memory all the same.
    #[must_use]
    pub fn new(
        store: Arc<dyn FastPathStore>,
        copies: Arc<dyn CopySource>,
        residents: Residents,
        holds: impl Fn() -> bool + Send + Sync + 'static,
    ) -> Arc<Self> {
        let residents = Arc::new(residents);
        Arc::new(Self {
            reads: Arc::new(Reads::new(store.clone(), residents.clone())),
            last_runs: LastRuns::new(store.clone()),
            store,
            copies,
            holds: Arc::new(holds),
            state: Arc::new(State::new(Serving::Closed)),
            residents,
            runtime: OnceLock::new(),
            queues: OnceLock::new(),
            running: watch::Sender::new(()),
            #[cfg(test)]
            task: OnceLock::new(),
        })
    }

    /// Begin to open the logs, unless that was done before. It goes on in the background until
    /// the logs are open or the fast path has stopped, whatever the store does meanwhile.
    ///
    /// The Tokio runtime of this call has to live as long as the fast path serves.
    pub fn open(self: &Arc<Self>) {
        // First of all, so that a shutdown at any moment from here on waits for the task.
        let running = self.running.subscribe();
        if !self.state.moves(&Serving::Closed, Serving::Opening) {
            return;
        }
        self.runtime
            .set(Handle::current())
            .expect("the logs are opened only once");
        let logs = self.clone();
        let task = tokio::spawn(async move {
            let mut writers = logs.start().await;
            // The writers also end when nobody has the logs any more. This task isn't somebody.
            drop(logs);
            while let Some(ended) = writers.join_next().await {
                if let Err(error) = ended {
                    tracing::error!(%error, "a writer of the fast path has failed");
                }
            }
            drop(running);
        });
        #[cfg(test)]
        self.task
            .set(task.abort_handle())
            .expect("the logs are opened only once");
        drop(task);
    }

    /// How far the fast path is.
    #[must_use]
    pub fn serving(&self) -> Serving {
        self.state.0.borrow().clone()
    }

    /// Whether this serves and still holds the claim of the node. If not, another server can have
    /// the logs, and memory may be behind them. The next append would show that, but whoever tells
    /// somebody outside what memory says makes none.
    ///
    /// A claim that has run out can come back, if nobody else has taken it.
    pub(crate) fn hold(&self) -> bool {
        self.serving() == Serving::Serving && (self.holds)()
    }

    /// What memory knows. It is empty until the logs are open, and never says that there is no such
    /// run.
    #[must_use]
    pub fn residents(&self) -> &Arc<Residents> {
        &self.residents
    }

    /// Wait until the fast path serves, for at most five seconds.
    ///
    /// # Errors
    ///
    /// If it doesn't serve by then, or not any more.
    pub async fn ready(&self) -> Result<(), WriteError> {
        match timeout(PATIENCE, self.until_serving()).await {
            Ok(serves) => Ok(serves?),
            Err(_) => Err(WriteError::Opening),
        }
    }

    /// Wait until the fast path serves, however long that takes.
    pub(crate) async fn until_serving(&self) -> Result<(), StopReason> {
        let mut serving = self.state.0.subscribe();
        // This has the sender, so the wait ends only with one of the two.
        let _ = serving
            .wait_for(|serving| matches!(serving, Serving::Serving | Serving::Stopped(_)))
            .await;
        self.state.stopped().map_or(Ok(()), Err)
    }

    /// Wait until the fast path has stopped, and say why.
    pub(crate) async fn until_stopped(&self) -> StopReason {
        self.state.until_stopped().await
    }

    /// Wait until nobody else has any of `ids`, and take them. `log` is the log that their runs
    /// belong to.
    ///
    /// # Errors
    ///
    /// If the fast path doesn't serve. Also if the store has taken no change of this log for
    /// five seconds and one of the IDs isn't free, because then its owner may never let it go.
    pub async fn lock(&self, log: u8, ids: &[IdHash]) -> Result<IdGuard, WriteError> {
        let queue = self.queue(log).await?;
        tokio::select! {
            biased;
            guard = self.residents.lock(log, ids) => Ok(guard),
            error = queue.refusing() => Err(error),
        }
    }

    /// Wait until no call of the workflow `id` to others is under way, and hold off further ones
    /// ([`Residents::closing`]). `log` is the log that its runs belong to.
    ///
    /// # Errors
    ///
    /// If the fast path doesn't serve. Also as [`Self::lock`] says, for this log and for those
    /// that the calls have to do with, because then nobody can say when a call will be over.
    pub async fn closing(&self, log: u8, id: IdHash) -> Result<Hold, WriteError> {
        let queue = self.queue(log).await?;
        tokio::select! {
            biased;
            hold = self.residents.closing(id) => hold,
            error = queue.refusing() => Err(error),
        }
    }

    /// Do `work` in `log`, which is that of another workflow, for the call that has `share`. A
    /// close of the caller doesn't wait for this while that log refuses changes
    /// ([`Self::closing`]).
    pub(crate) async fn call<T>(&self, share: &Hold, log: u8, work: impl Future<Output = T>) -> T {
        let mut work = pin!(work);
        let refusing = async {
            match self.queue(log).await {
                Ok(queue) => queue.refusing().await,
                Err(error) => error,
            }
        };
        let why = tokio::select! {
            biased;
            done = &mut work => return done,
            why = refusing => why,
        };
        let _until_done = share.stuck(why);
        work.await
    }

    /// [`Queue::takes_again`] of `log`. One that isn't open yet has refused nothing.
    pub(crate) fn takes_again(&self, log: u8) -> impl Future<Output = ()> + Send + use<> {
        let queues = self.queues.get();
        let takes_again = queues.map(|queues| queues[usize::from(log)].takes_again());
        async move {
            match takes_again {
                Some(takes_again) => takes_again.await,
                None => std::future::pending().await,
            }
        }
    }

    /// Wait before something that a log hasn't taken is tried again. That is `pause`, or less if
    /// the log [takes changes again](Self::takes_again).
    ///
    /// # Errors
    ///
    /// If the fast path stops before that.
    pub(crate) async fn pause(
        &self,
        pause: Duration,
        takes_again: impl Future<Output = ()>,
    ) -> Result<(), WriteError> {
        tokio::select! {
            biased;
            stopped = self.until_stopped() => Err(stopped.into()),
            _ = timeout(pause, takes_again) => Ok(()),
        }
    }

    /// Make `entry` durable in `log` and bring it into memory. What dropping this call means for
    /// the entry is said at [`Queue::write`].
    ///
    /// # Errors
    ///
    /// If the fast path doesn't serve, or as [`Queue::write`] says.
    pub async fn write(&self, log: u8, entry: Entry) -> Result<(), WriteError> {
        self.queue(log).await?.write(entry).await
    }

    /// Have the writer of `log` ask the [`CopySource`] now, although no change may come for a
    /// long time. This does nothing while the logs aren't open: each writer asks when it begins.
    pub fn wake(&self, log: u8) {
        if let Some(queues) = self.queues.get() {
            queues[usize::from(log)].wake();
        }
    }

    /// Take no more calls, and come back once the appends under way have ended and everybody is
    /// answered. After that this server can give up its claim. If it was still taking the logs
    /// over, what it has sent for that may arrive later. The next server gets over that.
    ///
    /// Several can call this, also when the fast path has stopped by itself, and each comes back
    /// only when the last writer has ended. If a call is dropped before that, the fast path ends
    /// all the same.
    pub async fn shut_down(&self) {
        self.state.stop(StopReason::ShuttingDown);
        self.running.closed().await;
    }

    /// How many changes the writer of `log` has got so far.
    #[cfg(test)]
    pub(crate) fn sent(&self, log: u8) -> usize {
        let queues = self.queues.get().expect("the logs are open");
        let sent = &queues[usize::from(log)].sent;
        sent.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Wait until no writer has anything left to do of what it was sent and asked for by now.
    #[cfg(test)]
    pub(crate) async fn rests(&self) {
        for queue in self.queues.get().expect("the logs are open") {
            queue.rests().await;
        }
    }

    /// Where the reads run. The caller has waited until the fast path serves.
    fn runtime(&self) -> &Handle {
        self.runtime.get().expect("it serves, so it was opened")
    }

    async fn queue(&self, log: u8) -> Result<&Queue, WriteError> {
        self.ready().await?;
        let queues = self.queues.get().expect("they are there before it serves");
        Ok(&queues[usize::from(log)])
    }

    /// Open the logs, and give the writers. There are none if the fast path stops before that.
    async fn start(&self) -> JoinSet<()> {
        tokio::select! {
            biased;
            _ = self.state.until_stopped() => JoinSet::new(),
            opened = self.opened() => self.serve(opened),
        }
    }

    /// Take the logs over and read them, as often as it takes. If that will never work, this
    /// stops the fast path and never comes back.
    async fn opened(&self) -> start::Opened {
        let mut pause = FIRST_PAUSE;
        loop {
            match start::open(&self.store, &self.holds).await {
                Ok(opened) => return opened,
                Err(start::Failed::Stop(reason)) => {
                    self.state.stop(reason);
                    return std::future::pending().await;
                }
                Err(start::Failed::Again(why)) => {
                    tracing::warn!(why, "the logs of the fast path aren't open yet");
                }
            }
            sleep(pause).await;
            pause = (2 * pause).min(PATIENCE);
        }
    }

    fn serve(&self, opened: start::Opened) -> JoinSet<()> {
        for (phase, took) in opened.phases {
            gauge!(START_PHASE_SECONDS, "phase" => phase).set(took.as_secs_f64());
        }
        let mut queues = Vec::with_capacity(opened.logs.len());
        let mut writers = JoinSet::new();
        for (log, mut read) in (0..).zip(opened.logs) {
            report_tail(&log.to_string(), &read.table.tail);
            read.table.serves();
            *self.residents.table(log) = read.table;
            let writer = Writer {
                store: self.store.clone(),
                copies: self.copies.clone(),
                residents: self.residents.clone(),
                state: self.state.clone(),
                log,
                owner: opened.owner,
                next: read.next,
            };
            let (queue, work) = writer.start();
            queues.push(queue);
            writers.spawn(work);
        }
        self.queues
            .set(queues)
            .expect("the logs are opened only once");
        if self.state.moves(&Serving::Opening, Serving::Serving) {
            tracing::info!(owner = %opened.owner, "the fast path serves");
        }
        writers
    }
}

/// The one place that says how far the fast path is. All logs share it, so the first one that
/// has to stop stops the others.
#[derive(Debug)]
pub(crate) struct State(watch::Sender<Serving>);

impl State {
    pub(crate) fn new(serving: Serving) -> Self {
        Self(watch::Sender::new(serving))
    }

    /// Go on from `from` to `to`, and say whether it was there.
    fn moves(&self, from: &Serving, to: Serving) -> bool {
        self.0.send_if_modified(|serving| {
            let moves = serving == from;
            if moves {
                *serving = to;
            }
            moves
        })
    }

    /// Stop for `reason`, unless it has stopped before. Gives the reason that counts.
    pub(crate) fn stop(&self, reason: StopReason) -> StopReason {
        let mut counts = reason;
        self.0.send_if_modified(|serving| {
            if let Serving::Stopped(first) = serving {
                counts = first.clone();
                return false;
            }
            if counts == StopReason::ShuttingDown {
                tracing::info!("the fast path takes no more calls, because {counts}");
            } else {
                tracing::error!(reason = %counts, "the fast path has stopped");
            }
            *serving = Serving::Stopped(counts.clone());
            true
        });
        counts
    }

    pub(crate) fn stopped(&self) -> Option<StopReason> {
        match &*self.0.borrow() {
            Serving::Stopped(reason) => Some(reason.clone()),
            _ => None,
        }
    }

    pub(crate) async fn until_stopped(&self) -> StopReason {
        let mut serving = self.0.subscribe();
        let stopped = serving.wait_for(|serving| matches!(serving, Serving::Stopped(_)));
        match stopped.await.as_deref() {
            Ok(Serving::Stopped(reason)) => reason.clone(),
            _ => unreachable!("this has the sender, and waits for a stop"),
        }
    }
}
