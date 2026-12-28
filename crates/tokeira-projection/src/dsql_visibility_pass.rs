//! The background pass that completes the Text rows of every published run while nodes
//! serve: it restores the values that releases up to 0.9.1 didn't store, then writes
//! each value's words in order.
//!
//! The pass walks `execution_visibility_current` in key order, a page at a time, and
//! keeps the last key it reached in the marker of the ordered words. A page's runs are
//! finished before the position moves, so an interrupted pass repeats at most one page,
//! and repeating is harmless: a row is only ever inserted where it is missing.
//!
//! The runs change underneath it. Every write locks the run's publication and does
//! nothing when that has moved, because a newer publication is complete already. So
//! two passes may walk at once, as happens when their owner changes, and the position
//! decides which of them moves on.
//!
//! A run whose values nothing trustworthy says is recorded in `visibility_unresolved`,
//! and the walk goes on, so one run can't hold it up. Calls that keep failing say
//! nothing about a run while the store fails other calls too. So a run is recorded for
//! that only once the store answers again, and it is looked at once more before the
//! walk ends.
//!
//! The pass takes a small part of the connections that the pool holds, and begins no
//! run while an operation waits for one (`turn`).
//!
//! The store's calls are behind [`RebuildStore`], so that a test can put a publication,
//! a crash or an error between any two of them.

use std::{
    collections::{BTreeMap, BTreeSet, btree_map::Entry},
    future::Future,
    sync::atomic::{AtomicUsize, Ordering},
    time::Duration,
};

use anyhow::{Result, anyhow, ensure};
use async_trait::async_trait;
use serde::Serialize;
use tokeira_storage::{ProjectionRecord, StorageClosed, dsql::codec};
use tokeira_types::{NamespaceId, RunKey, SearchAttrValue, SearchAttributes};
use tokio::{sync::watch, time::Instant};
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};
use uuid::Uuid;

use super::{
    ImageCell, Version,
    attributes::{CurrentRun, ImageValue, ROWS_PER_STATEMENT, RunPosition},
    unresolved::UnresolvedRun,
    upgrade::{
        Fault, Missing, Published, Registry, Stored, choose_activity, choose_workflow,
        missing_rows, reason, text_values, unreadable, unreadable_state,
    },
};
use crate::{ApplyOutcome, AttrDescriptor, projector::join_all, text::ORDERED};

/// The most runs of a page that are worked on at once, over any pool. It bounds the
/// connections that the pass holds, because a run needs one at a time.
pub(super) const IN_FLIGHT: usize = 8;

/// The pass takes at most one in this many of the connections that the pool holds.
const POOL_PART: usize = 4;

/// The wait before the pass looks at the pool again.
const YIELD: Duration = Duration::from_millis(10);

/// How long an overloaded pool can keep the pass from beginning a run. Without an end
/// to that wait, a node that is always busy would never finish the pass.
const LONGEST_YIELD: Duration = Duration::from_secs(1);

/// Failed looks at a run before the pass asks whether the run or the store is at fault,
/// and the calls that the store must then answer.
pub(super) const TRIES: u32 = 5;

const FIRST_DELAY: Duration = Duration::from_secs(1);
const LONGEST_DELAY: Duration = Duration::from_secs(30);

/// Pages between two reports of the pass's progress in the log.
const LOG_EVERY: u64 = 100;

/// The component whose Text values can be missing says how to read them: the engine
/// owns the activity's codec and its archetype.
#[async_trait]
pub trait ActivityTextSource: std::fmt::Debug + Send + Sync {
    /// The archetype of standalone activities. No other component existed while a
    /// release still dropped Text values.
    fn activity_archetype(&self) -> u32;

    /// The image that the activity's stored root publishes, or none without a root.
    /// `run` is the component's own UUID, never a workflow's key.
    ///
    /// A root that was read and can't be used fails with [`UndecodableActivity`] in the
    /// error's chain. It must never answer as an activity without attributes. Any other
    /// error means that the read failed.
    async fn read_activity(
        &self,
        namespace: NamespaceId,
        business: &str,
        run: RunKey,
    ) -> Result<Option<ProjectionRecord>>;
}

/// An activity's root was read and can't be used.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("the activity's stored root can't be used")]
pub struct UndecodableActivity;

/// How a pass ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum VisibilityPassOutcome {
    /// Every run has been reached, by this pass or an earlier one.
    Completed,
    /// Cancelled part way. The next pass goes on from the stored position.
    Cancelled,
    /// The attributes that releases before 0.7.0 wrote haven't been copied into the
    /// layout that this pass completes. Nothing was written.
    AttributeCopyUnfinished,
}

/// What a pass did with the runs it reached. Each run is counted once, when its page is
/// finished, so a cancelled pass leaves out the page it was in.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize)]
pub struct VisibilityPassCounts {
    /// Runs reached: the sum of the five after it.
    pub reached: u64,
    /// Runs that lacked a value and have it now.
    pub restored: u64,
    /// Runs that lacked only the ordered words of their values.
    pub given_words: u64,
    /// Runs that lacked nothing.
    pub already_complete: u64,
    /// Runs that something else published or deleted meanwhile.
    pub moved: u64,
    /// Runs recorded in `visibility_unresolved`.
    pub unresolved: u64,
    /// Of the runs that this pass or an earlier one recorded because their calls kept
    /// failing, those that another look at the end completed. It isn't part of the sum.
    pub completed_later: u64,
}

impl VisibilityPassCounts {
    fn add(&mut self, settled: Settled) {
        self.reached += 1;
        *match settled {
            Settled::Restored => &mut self.restored,
            Settled::GivenWords => &mut self.given_words,
            Settled::Complete => &mut self.already_complete,
            Settled::Moved => &mut self.moved,
            Settled::Unresolved => &mut self.unresolved,
        } += 1;
    }
}

/// How a pass ended and what it did.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub struct VisibilityPassReport {
    pub outcome: VisibilityPassOutcome,
    pub counts: VisibilityPassCounts,
}

/// The marker of the ordered words.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(super) struct Marker {
    /// The encoded last key reached, or none at the head or without a marker.
    pub(super) position: Option<Vec<u8>>,
    pub(super) complete: bool,
}

impl Marker {
    fn after(&self) -> Option<RunPosition> {
        // Starting over is safe and costs only reads, so a damaged position doesn't
        // stop the pass.
        codec::decode(self.position.as_deref()?)
            .inspect_err(|error| {
                warn!(%error, "the visibility pass can't read its position and starts over");
            })
            .ok()
    }
}

/// A namespace's registered attributes, as far as the pass needs them.
#[derive(Clone, Debug, Default)]
pub(super) struct Registrations {
    /// Whether any is Text, or damaged, which may have been Text. Where none is, no
    /// query can match Text, and the stored values say everything there is to complete.
    pub(super) has_text: bool,
    /// All of them, unless there are more than a page. Then each image's own names are
    /// read instead.
    pub(super) cached: Option<Registry>,
    /// The names of those that were read and can't be used. They are in no `Registry`.
    pub(super) damaged: BTreeSet<String>,
}

/// The node's one pool, which the pass shares with everything else the node does: how
/// many connections it has, and how many operations want one.
#[derive(Clone, Copy, Debug)]
pub(super) struct PoolUse {
    /// The connections that the pool holds, whether they are in use or not.
    pub(super) held: usize,
    /// The operations that wait for a connection, the pass's own included.
    pub(super) waiting: usize,
}

/// Whether a write that depends on a run's publication was done.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[must_use]
pub(super) enum Guarded {
    Done,
    /// The run was published again or deleted, so nothing was written.
    Moved,
}

/// What an insert of a run's rows came to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[must_use]
pub(super) enum Inserted {
    /// Every row was missing and is there now.
    All,
    /// Some were there already, and an insert leaves those, whatever they hold.
    Fewer,
    /// As [`Guarded::Moved`].
    Moved,
}

/// What the pass and the repair do to the store. Each call is one statement or one
/// transaction, and holds a connection only for its own length. Repeating any of them
/// after a lost reply changes nothing more.
#[async_trait]
pub(super) trait RebuildStore: Sync {
    /// The pool that the calls take their connections from, as it is now.
    fn pool(&self) -> PoolUse;

    /// Whether every run's attributes are in the versioned layout.
    async fn can_start(&self) -> Result<bool>;

    async fn marker(&self) -> Result<Marker>;

    /// Move the marker from the position that was read to `to`, or complete it. It
    /// stays as it is when another pass has moved it.
    async fn advance(&self, from: Option<&[u8]>, to: Option<&RunPosition>) -> Result<()>;

    /// The next runs in key order, or none at the end.
    async fn page(&self, after: Option<&RunPosition>) -> Result<Vec<CurrentRun>>;

    /// The namespace's registrations. It fails only when the read fails: one that can't
    /// be decoded is among the damaged ones.
    async fn registrations(&self, namespace: Uuid) -> Result<Registrations>;

    /// The registrations of the names in `attributes`.
    async fn registrations_of(
        &self,
        namespace: Uuid,
        attributes: &SearchAttributes,
    ) -> Result<Registry>;

    /// The run's row with the Text rows at its version, in one snapshot. Read apart, a
    /// value and its words that are written in between look like damage.
    async fn published(&self, run: &CurrentRun) -> Result<Option<Published>>;

    /// The image of a workflow run's present state.
    async fn state(&self, run: RunKey) -> Result<Option<ProjectionRecord>>;

    /// A workflow run's newest image that no projector has applied yet. `anywhere` also
    /// finds one that was written under another partition count, by reading the whole
    /// log.
    async fn pending(&self, run: RunKey, anywhere: bool) -> Result<Option<ProjectionRecord>>;

    fn activity_archetype(&self) -> u32;

    /// As [`ActivityTextSource::read_activity`].
    async fn activity(
        &self,
        namespace: Uuid,
        business: &str,
        run: RunKey,
    ) -> Result<Option<ProjectionRecord>>;

    /// Publish `image` as the projector would: a newer one is kept.
    async fn publish(&self, image: &ProjectionRecord) -> Result<ApplyOutcome>;

    /// Insert rows at the run's version, leaving those that are there.
    async fn insert(
        &self,
        run: &CurrentRun,
        cells: &[ImageCell],
        values: &[ImageValue],
    ) -> Result<Inserted>;

    /// Record the run as unresolved at its version, in place of an earlier record.
    async fn record(&self, run: &CurrentRun, reason: &'static str) -> Result<Guarded>;

    /// Remove the run's record.
    async fn forget(&self, run: &CurrentRun) -> Result<Guarded>;

    /// The run's record.
    async fn recorded(&self, namespace: Uuid, run: Uuid) -> Result<Option<UnresolvedRun>>;

    /// The next records after the one with this namespace and run key, or none at the
    /// end.
    async fn records(&self, after: Option<(Uuid, Uuid)>) -> Result<Vec<UnresolvedRun>>;
}

/// Walk to the end or until `cancel` fires, which drops the calls in progress. Each is
/// a statement or a transaction, so nothing is left half done. `pages` counts the pages
/// that are finished.
pub(super) async fn run_pass(
    store: &dyn RebuildStore,
    cancel: &CancellationToken,
    pages: &watch::Sender<u64>,
) -> VisibilityPassReport {
    let mut counts = VisibilityPassCounts::default();
    let outcome = tokio::select! {
        biased;
        () = cancel.cancelled() => VisibilityPassOutcome::Cancelled,
        outcome = walk(store, &mut counts, pages) => outcome,
    };
    match outcome {
        VisibilityPassOutcome::Completed => {}
        VisibilityPassOutcome::Cancelled => {
            log_counts(&counts, "the visibility pass was cancelled");
        }
        // Every start refuses a store without this record, so it has gone since.
        VisibilityPassOutcome::AttributeCopyUnfinished => warn!(
            "the visibility pass can't start, because the store has lost the record that its \
             search attributes were copied; see docs/operations/visibility-upgrade.md"
        ),
    }
    VisibilityPassReport { outcome, counts }
}

fn log_counts(counts: &VisibilityPassCounts, message: &'static str) {
    info!(
        reached = counts.reached,
        restored = counts.restored,
        given_words = counts.given_words,
        already_complete = counts.already_complete,
        moved = counts.moved,
        unresolved = counts.unresolved,
        completed_later = counts.completed_later,
        "{message}"
    );
}

async fn walk(
    store: &dyn RebuildStore,
    counts: &mut VisibilityPassCounts,
    pages: &watch::Sender<u64>,
) -> VisibilityPassOutcome {
    let mut marker = until_done("read its position", || store.marker()).await;
    if marker.complete {
        // As at almost every start, which isn't worth a line in the log.
        return VisibilityPassOutcome::Completed;
    }
    if !until_done("read the attribute copy's state", || store.can_start()).await {
        return VisibilityPassOutcome::AttributeCopyUnfinished;
    }
    let mut after = marker.after();
    match after {
        None => info!("the visibility pass starts at the first run"),
        Some(_) => info!("the visibility pass goes on from its stored position"),
    }
    let mut walked = 0u64;
    let mut reported = BTreeSet::new();
    while !marker.complete {
        let page = until_done("read a page of runs", || store.page(after.as_ref())).await;
        for settled in finish_page(store, &page, &mut reported).await {
            counts.add(settled);
        }
        let last = page.last().map(CurrentRun::after);
        if last.is_none() {
            look_again(store, counts, &mut reported).await;
        }
        until_done("move its position", || {
            store.advance(marker.position.as_deref(), last.as_ref())
        })
        .await;
        pages.send_modify(|pages| *pages += 1);
        walked += 1;
        if walked.is_multiple_of(LOG_EVERY) {
            log_counts(counts, "the visibility pass goes on");
        }
        // Another pass may have moved it further, or completed it.
        marker = until_done("read its position", || store.marker()).await;
        after = marker.after();
    }
    log_counts(counts, "the visibility pass is complete");
    VisibilityPassOutcome::Completed
}

/// Look again at the runs that this pass or an earlier one recorded because their calls
/// kept failing. The store may have been the cause, and nothing else returns to them:
/// a closed run is never published again. The other reasons are about data that was
/// read, so another look would only find the same.
async fn look_again(
    store: &dyn RebuildStore,
    counts: &mut VisibilityPassCounts,
    reported: &mut BTreeSet<(Uuid, String)>,
) {
    let mut after = None;
    loop {
        let records = until_done("read its records", || store.records(after)).await;
        let Some(last) = records.last() else {
            return;
        };
        after = Some((last.namespace_id, last.run_key));
        let runs: Vec<_> = records
            .iter()
            .filter(|record| record.reason == reason::READ_FAILED)
            .map(UnresolvedRun::publication)
            .collect();
        for settled in finish_page(store, &runs, reported).await {
            counts.completed_later += u64::from(settled != Settled::Unresolved);
        }
    }
}

/// Finish every run of `page`, some at a time, in the calling task, so that dropping
/// the pass drops them all. `reported` has the damaged registrations that the pass has
/// already logged.
async fn finish_page(
    store: &dyn RebuildStore,
    page: &[CurrentRun],
    reported: &mut BTreeSet<(Uuid, String)>,
) -> Vec<Settled> {
    // Read again for each page, because registrations change while the pass runs.
    let mut registrations = BTreeMap::new();
    for run in page {
        let namespace = run.namespace_id;
        if let Entry::Vacant(unread) = registrations.entry(namespace) {
            let read = until_done("read a namespace's search attributes", || {
                store.registrations(namespace)
            });
            let read: &Registrations = unread.insert(read.await);
            for attribute in &read.damaged {
                if reported.insert((namespace, attribute.clone())) {
                    warn!(
                        namespace_id = %namespace,
                        attribute,
                        "a search attribute's registration is damaged, so the visibility \
                         pass can't complete the runs that have the attribute; see \
                         docs/operations/visibility-upgrade.md"
                    );
                }
            }
        }
    }
    let registrations = &registrations;
    let next = AtomicUsize::new(0);
    let next = &next;
    let lines = (0..IN_FLIGHT.min(page.len()))
        .map(|line| async move {
            let mut settled = Vec::new();
            while turn(store, line, || next.load(Ordering::Relaxed) < page.len()).await
                && let Some(run) = page.get(next.fetch_add(1, Ordering::Relaxed))
            {
                settled.push(finish_run(store, &registrations[&run.namespace_id], run).await);
            }
            settled
        })
        .collect();
    join_all(lines).await.into_iter().flatten().collect()
}

/// The runs that may be worked on at once while the pool holds `held` connections.
fn share(held: usize) -> usize {
    (held / POOL_PART).clamp(1, IN_FLIGHT)
}

/// Wait until `line`, one of the [`IN_FLIGHT`], may begin a run, and answer whether a
/// run is `left` for it.
///
/// Lines beyond the pass's share of the pool stay idle. A run that has begun goes on,
/// for the few short calls that it needs, also when the pool shrinks or fills up.
async fn turn(store: &dyn RebuildStore, line: usize, left: impl Fn() -> bool) -> bool {
    let asked = Instant::now();
    while left() {
        let pool = store.pool();
        let overdue = line == 0 && asked.elapsed() >= LONGEST_YIELD;
        if line < share(pool.held) && (pool.waiting == 0 || overdue) {
            return true;
        }
        tokio::time::sleep(YIELD).await;
    }
    false
}

/// Whether the store answers [`TRIES`] calls in a row that belong to no run.
///
/// A look makes several calls and a record only one. So where some calls fail, looks
/// fail far more often than the record would, and one good answer isn't enough to put
/// the blame on the run.
async fn answers(store: &dyn RebuildStore) -> bool {
    for _ in 0..TRIES {
        if store.marker().await.is_err() {
            return false;
        }
    }
    true
}

/// Settle `run`, or record why that can't be done. While the store itself fails, no
/// run is recorded for its failed calls, and this goes on.
async fn finish_run(
    store: &dyn RebuildStore,
    registrations: &Registrations,
    run: &CurrentRun,
) -> Settled {
    let mut failures = 0;
    // Failed looks since the store was last seen to be at fault.
    let mut failed_looks = 0;
    loop {
        let finding = match settle(store, registrations, run).await {
            Ok(settled) => return settled,
            Err(Fault::Finding(reason)) => Some(reason),
            Err(Fault::Failed(error)) => {
                failures += 1;
                log_run_failure(
                    run,
                    failures,
                    &error,
                    "the visibility pass can't finish a run yet",
                );
                failed_looks += 1;
                if failed_looks == TRIES {
                    if answers(store).await {
                        // The store may have come back only now, so the run gets one
                        // more look before it is blamed.
                        continue;
                    }
                    failed_looks = 0;
                }
                (failed_looks > TRIES).then_some(reason::READ_FAILED)
            }
        };
        if let Some(reason) = finding {
            // The reads behind a finding weren't one snapshot. If the run was published
            // meanwhile, the finding is about data that is gone, and the guard says so.
            match store.record(run, reason).await {
                Ok(Guarded::Done) => {
                    warn!(
                        namespace_id = %run.namespace_id,
                        run_key = %run.run_key,
                        reason,
                        "a run's Text values can't be restored; see \
                         docs/operations/visibility-upgrade.md"
                    );
                    return Settled::Unresolved;
                }
                Ok(Guarded::Moved) => return Settled::Moved,
                Err(error) => {
                    failures += 1;
                    failed_looks = 0;
                    log_run_failure(
                        run,
                        failures,
                        &error,
                        "the visibility pass can't record a run yet",
                    );
                }
            }
        }
        tokio::time::sleep(delay(failures)).await;
    }
}

/// Log a call that failed and is repeated.
///
/// A node that stops closes its store before it cancels its background work. What the
/// closed store refuses shows no fault, so it isn't worth a warning.
macro_rules! log_failure {
    ($error:expr, $($field:tt)*) => {
        if $error.is::<StorageClosed>() {
            debug!($($field)*);
        } else {
            warn!($($field)*);
        }
    };
}

fn log_run_failure(run: &CurrentRun, failures: u32, error: &anyhow::Error, message: &'static str) {
    log_failure!(
        error,
        namespace_id = %run.namespace_id,
        run_key = %run.run_key,
        failures,
        error = %format_args!("{error:#}"),
        "{message}"
    );
}

/// Repeat a call that belongs to no single run until it succeeds. Without its answer
/// the pass can't go on, and cancelling the pass ends the wait.
async fn until_done<T, F, Fut>(what: &'static str, mut call: F) -> T
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T>>,
{
    let mut failures = 0;
    loop {
        match call().await {
            Ok(value) => return value,
            Err(error) => {
                failures += 1;
                log_failure!(
                    error,
                    failures,
                    error = %format_args!("{error:#}"),
                    "the visibility pass can't {what} yet"
                );
                tokio::time::sleep(delay(failures)).await;
            }
        }
    }
}

/// The wait after the `failures`-th failure in a row.
fn delay(failures: u32) -> Duration {
    FIRST_DELAY
        .saturating_mul(1 << failures.saturating_sub(1).min(5))
        .min(LONGEST_DELAY)
}

/// What became of a run.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Settled {
    Restored,
    GivenWords,
    Complete,
    Moved,
    Unresolved,
}

/// What a run needs at the version that was asked about.
pub(super) enum Need {
    /// Nothing: that version isn't published any more, and the one that replaced it is
    /// complete.
    Moved,
    /// Its state, its log or its root is newer. Publishing that image replaces the
    /// version, with all of its rows.
    Publish(Box<ProjectionRecord>),
    /// These rows, or none.
    Rows(Missing),
}

/// One look at a run: what was read and what follows from it.
pub(super) struct Look {
    /// The publication, unless it has moved.
    pub(super) row: Option<Published>,
    /// The image of this version that says what the run's values are, where one had to
    /// be read.
    source: Option<ProjectionRecord>,
    /// The Text values that `source` gives the version. Without it the stored values
    /// are all there is.
    texts: Option<Vec<(AttrDescriptor, SearchAttrValue)>>,
    pub(super) need: Need,
}

impl Look {
    fn new(row: Option<Published>, need: Need) -> Self {
        Self {
            row,
            source: None,
            texts: None,
            need,
        }
    }

    /// The image that decided what the run needs.
    pub(super) fn evidence(&self) -> Option<&ProjectionRecord> {
        match &self.need {
            Need::Publish(image) => Some(image),
            Need::Moved | Need::Rows(_) => self.source.as_ref(),
        }
    }
}

/// The run's publication, if it is still at the version of `run`.
async fn current(store: &dyn RebuildStore, run: &CurrentRun) -> Result<Option<Published>> {
    Ok(store
        .published(run)
        .await?
        .filter(|row| row.version == run.version))
}

/// Find out what `run` needs, writing nothing.
pub(super) async fn look(
    store: &dyn RebuildStore,
    registrations: &Registrations,
    run: &CurrentRun,
) -> Result<Look, Fault> {
    let Some(row) = current(store, run).await? else {
        return Ok(Look::new(None, Need::Moved));
    };
    if row.deleted()? {
        let need = Need::Rows(Missing::default());
        return Ok(Look::new(Some(row), need));
    }
    let activity = run.archetype_id == i64::from(store.activity_archetype());
    if !registrations.has_text || (run.archetype_id != 0 && !activity) {
        // Every release that had other components stored each of their values, and so
        // the stored values are enough, even when the component's library is absent.
        let need = Need::Rows(lacking(None, &row.stored)?);
        return Ok(Look::new(Some(row), need));
    }
    let source = if activity {
        activity_source(store, run, &row).await?
    } else {
        workflow_source(store, run, &row).await?
    };
    let attributes = &source.context.search_attributes;
    // Without its registration an attribute may be Text or not, and publishing the
    // image needs the registration too.
    if attributes
        .0
        .keys()
        .any(|name| registrations.damaged.contains(name))
    {
        return Err(Fault::Finding(reason::UNDECODABLE_REGISTRATION));
    }
    if Version::of_image(&source) != run.version {
        let need = Need::Publish(Box::new(source));
        return Ok(Look::new(Some(row), need));
    }
    let selected;
    let registry = match &registrations.cached {
        Some(cached) => cached,
        None => {
            selected = store.registrations_of(run.namespace_id, attributes).await?;
            &selected
        }
    };
    let texts = text_values(
        NamespaceId(run.namespace_id),
        registry,
        attributes,
        &row.stored,
    )?;
    let need = Need::Rows(lacking(Some(&texts), &row.stored)?);
    Ok(Look {
        row: Some(row),
        source: Some(source),
        texts: Some(texts),
        need,
    })
}

async fn workflow_source(
    store: &dyn RebuildStore,
    run: &CurrentRun,
    row: &Published,
) -> Result<ProjectionRecord, Fault> {
    let key = RunKey(run.run_key);
    let state = store.state(key).await.map_err(unreadable_state)?;
    let published = state
        .as_ref()
        .is_some_and(|state| Version::of_image(state) <= run.version);
    let pending = if published {
        None
    } else {
        // Without a state only the run's deletion can explain the row, and that one may
        // have been written while the partition count was another.
        store
            .pending(key, state.is_none())
            .await
            .map_err(|error| unreadable(error, reason::UNDECODABLE_PENDING))?
    };
    choose_workflow(run, row, state, pending)
}

async fn activity_source(
    store: &dyn RebuildStore,
    run: &CurrentRun,
    row: &Published,
) -> Result<ProjectionRecord, Fault> {
    // A component is published under its own UUID, which is also what finds its root.
    if run.run_key != row.run_id {
        return Err(Fault::Finding(reason::IDENTITY_MISMATCH));
    }
    let root = store
        .activity(run.namespace_id, &row.business_id, RunKey(run.run_key))
        .await
        .map_err(|error| {
            if error.is::<UndecodableActivity>() {
                Fault::Finding(reason::UNDECODABLE_ACTIVITY)
            } else {
                unreadable(error, reason::UNDECODABLE_ACTIVITY)
            }
        })?;
    choose_activity(run, row, root)
}

fn lacking(
    texts: Option<&[(AttrDescriptor, SearchAttrValue)]>,
    stored: &Stored,
) -> Result<Missing, Fault> {
    match texts {
        Some(texts) => missing_rows(texts, stored),
        None => Ok(Missing {
            ordered: stored.missing_ordered()?,
            ..Missing::default()
        }),
    }
}

/// Complete `run` at its version, once. A record that an earlier try left goes too.
pub(super) async fn settle(
    store: &dyn RebuildStore,
    registrations: &Registrations,
    run: &CurrentRun,
) -> Result<Settled, Fault> {
    let look = look(store, registrations, run).await?;
    let Some(row) = look.row else {
        return Ok(Settled::Moved);
    };
    let missing = match look.need {
        Need::Moved => return Ok(Settled::Moved),
        Need::Publish(image) => {
            // The projector follows the runs too, and may well be first. Either way
            // the run now has a complete publication, whose transaction also removed
            // any record.
            return Ok(match store.publish(&image).await? {
                ApplyOutcome::Advanced => Settled::Restored,
                ApplyOutcome::Current => Settled::Moved,
            });
        }
        Need::Rows(missing) => missing,
    };
    let settled = if !missing.values.values.is_empty() {
        Settled::Restored
    } else if !missing.ordered.is_empty() {
        Settled::GivenWords
    } else {
        Settled::Complete
    };
    let mut recorded = row.recorded;
    if !missing.is_empty() {
        match write(store, run, missing).await? {
            // The look checked the rows that were there, and these are the rest.
            Inserted::All => {}
            Inserted::Moved => return Ok(Settled::Moved),
            // Something wrote rows since the look. Only reading them shows that the run
            // has those that it should.
            Inserted::Fewer => {
                let Some(row) = current(store, run).await? else {
                    return Ok(Settled::Moved);
                };
                if !lacking(look.texts.as_deref(), &row.stored)?.is_empty() {
                    return Err(Fault::Failed(anyhow!(
                        "a run's rows are missing after they were written"
                    )));
                }
                recorded = row.recorded;
            }
        }
    }
    if recorded && store.forget(run).await? == Guarded::Moved {
        return Ok(Settled::Moved);
    }
    Ok(settled)
}

/// Write the words of the missing values, then each value with its ordered cell in one
/// transaction, then the ordered cells of stored values. In this order an interruption
/// leaves at most words without a value, which the next look completes. A value without
/// its words would pass for damage.
async fn write(store: &dyn RebuildStore, run: &CurrentRun, missing: Missing) -> Result<Inserted> {
    let mut written = Inserted::All;
    let mut image = missing.values;
    image
        .cells
        .sort_by_key(|cell| (cell.cell.discriminator == ORDERED, cell.attr_id));
    image.values.sort_by_key(|value| value.attr_id);
    let split = image
        .cells
        .partition_point(|cell| cell.cell.discriminator != ORDERED);
    let (words, ordered) = image.cells.split_at(split);
    ensure!(
        ordered.len() == image.values.len(),
        "a missing value has no ordered cell"
    );
    for (cells, values) in [
        (words, [].as_slice()),
        (ordered, image.values.as_slice()),
        (missing.ordered.as_slice(), [].as_slice()),
    ] {
        for range in batch_ranges(cells, values) {
            let values = if values.is_empty() {
                values
            } else {
                &values[range.clone()]
            };
            match store.insert(run, &cells[range], values).await? {
                Inserted::All => {}
                Inserted::Fewer => written = Inserted::Fewer,
                Inserted::Moved => return Ok(Inserted::Moved),
            }
        }
    }
    Ok(written)
}

/// The batches of `cells`, each with the value at the same index when there are any.
///
/// An admitted image fits in one storage part, but an imported value can be larger. So
/// a batch's bytes stay within one part, and an exceptional value gets its own batch.
fn batch_ranges<'a>(
    cells: &'a [ImageCell],
    values: &'a [ImageValue],
) -> impl Iterator<Item = std::ops::Range<usize>> + Send + 'a {
    let mut start = 0;
    std::iter::from_fn(move || {
        if start == cells.len() {
            return None;
        }
        let mut end = start;
        let mut bytes = 0;
        for (index, item) in cells
            .iter()
            .enumerate()
            .skip(start)
            .take(ROWS_PER_STATEMENT)
        {
            bytes += item.cell.discriminator.len()
                + item.cell.text_token.as_ref().map_or(0, String::len)
                + values.get(index).map_or(0, |value| value.value_data.len());
            if bytes > tokeira_storage::value_parts::PART_BYTES && index != start {
                break;
            }
            end = index + 1;
        }
        let range = start..end;
        start = end;
        Some(range)
    })
}

#[cfg(test)]
#[path = "dsql_visibility_pass_tests.rs"]
mod tests;
