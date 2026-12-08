//! Visibility for fast-path runs: what list, count and scan find.
//!
//! The existing path writes each commit's visibility image to an outbox in the
//! commit's own transaction, and a projector applies it later. The fast path has no
//! per-run transaction to share: its commits are records in one log batch. So it
//! keeps visibility off its log entirely and writes it the way v1.31.0's visibility
//! worker does: some time after the change, from the run's state as it is then
//! (`service/history/visibility_queue_task_executor.go:127-300 @ v1.31.0`).
//!
//! - **Mark.** Every committed transition of a run reaches the CHASM engine's
//!   visibility hook, which `DirtyRuns` takes to note the run. That is one set
//!   insert on the request path and nothing else.
//! - **Write.** About once a second, [`crate::backend::FastPath::write_visibility`]
//!   takes the noted runs, reads each one's state from memory, builds its image
//!   with the existing path's own builder (`tokeira_storage::prepare_workflow_projection`)
//!   and applies it through the engine's projection sink. Only an image whose
//!   visible fields changed since the run's last applied one is written: those
//!   changes are v1.31.0's own write moments (start, search attributes or memo,
//!   the attributes the server owns, close; `mutable_state_impl.go:2756, 4900,
//!   4928, 3342, 3515, 6475, 6522, 6542` and `task_generator.go:189-234 @ v1.31.0`).
//!   So an open run's counters (history length and size, transitions) are as of
//!   its last write, as v1.31.0's open records carry none; the close image carries
//!   them all.
//! - **Retry.** An apply that fails leaves its run noted for the next pass, a
//!   second later, the projector's longest backoff. It fails only that run.
//! - **Recover.** The noted set is memory. At open every run is noted once, so a
//!   change a crash lost is written again; an image the store already holds comes
//!   back `Current` and changes nothing.
//!
//! Why this is safe: visibility is derived (`AGENTS.md` §3). Nothing waits on it,
//! and losing it loses no workflow state. The sink keeps an image only if it is
//! newer by `(authority_epoch, transition_seq)`, and the kernel advances
//! `transition_seq` on every transition of a run, so repeats, skipped states and
//! out-of-order applies never move a row backwards. Two writers never meet on one
//! run: a namespace's runs are all fast-path or all not.

use std::{
    collections::{HashMap, HashSet, hash_map::DefaultHasher},
    hash::{Hash as _, Hasher as _},
    sync::{Arc, Mutex},
    time::Duration,
};

use anyhow::{Context as _, Result};
use async_trait::async_trait;
use tokeira_chasm::{ExecutionKey, VersionedTransition, VisibilitySnapshot};
use tokeira_projection::{ApplyOutcome, ProjectionSink, stripe_for};
use tokeira_runtime::chasm::VisibilitySink;
use tokeira_storage::{ProjectionContext, ProjectionRecord};
use tokeira_types::RunKey;

/// Where fast-path runs' visibility goes.
#[derive(Clone)]
pub struct VisibilityConfig {
    /// The engine's projection sink: the one the existing path's projectors apply
    /// through, so one query service answers for both paths.
    pub sink: Arc<dyn ProjectionSink>,
    /// The deployment's projection partition count. The sink uses a record's
    /// partition only to label its metrics; it is derived from the run key as the
    /// DSQL store derives it for the existing path's log.
    pub partition_count: u32,
    /// How often the writer applies what changed.
    pub interval: Duration,
    /// Whether a lane hands its pass's images to the sink together
    /// (`ProjectionSink::apply_many`), so the DSQL store can share transactions
    /// among them, or applies each alone, as the projector does. Both leave the
    /// same rows; shared takes far fewer round trips.
    pub shared: bool,
}

impl std::fmt::Debug for VisibilityConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("VisibilityConfig")
            .field("partition_count", &self.partition_count)
            .field("interval", &self.interval)
            .field("shared", &self.shared)
            .finish_non_exhaustive()
    }
}

impl VisibilityConfig {
    /// Apply through `sink` once a second: the existing projector's idle pause,
    /// so lists settle as soon as they do on the existing path.
    pub fn new(sink: Arc<dyn ProjectionSink>, partition_count: u32) -> Self {
        Self {
            sink,
            partition_count,
            interval: Duration::from_secs(1),
            shared: true,
        }
    }

    fn partition_of(&self, run_key: RunKey) -> u32 {
        // As the DSQL store places the existing path's images
        // (`dsql/run_repository/mod.rs`, `partition_for`).
        (run_key.0.as_u128() as u32) % self.partition_count.max(1)
    }
}

/// The runs committed since the writer last looked at them.
#[derive(Debug)]
pub(crate) struct DirtyRuns {
    keys: Mutex<HashSet<ExecutionKey>>,
    /// The workflow run's archetype. Callback deliveries are executions of their
    /// own archetype and have no visibility record.
    workflow_archetype: u32,
}

impl DirtyRuns {
    pub(crate) fn new(workflow_archetype: u32) -> Self {
        Self {
            keys: Mutex::new(HashSet::new()),
            workflow_archetype,
        }
    }

    pub(crate) fn mark(&self, key: ExecutionKey) {
        self.keys.lock().expect("dirty runs poisoned").insert(key);
    }

    fn take(&self) -> HashSet<ExecutionKey> {
        std::mem::take(&mut *self.keys.lock().expect("dirty runs poisoned"))
    }
}

/// The engine calls this after every commit of a run whose component offers a
/// snapshot; the workflow run offers an empty one on every transition
/// (`WorkflowRun`'s `VisibilityContributor`). The snapshot is ignored: the image is
/// built from the run's state when it is written.
#[async_trait]
impl VisibilitySink for DirtyRuns {
    async fn record(
        &self,
        key: &ExecutionKey,
        archetype_id: u32,
        _version: VersionedTransition,
        _snapshot: VisibilitySnapshot,
    ) -> Result<()> {
        if archetype_id == self.workflow_archetype {
            self.mark(key.clone());
        }
        Ok(())
    }
}

/// Seconds one writer pass took, from taking the noted runs to the last apply's
/// answer. A run's record lags its change by at most the interval plus a pass, so
/// this is the writer's lag without a list query to measure it.
pub const PASS_SECONDS: &str = "tokeira_fastpath_visibility_pass_seconds";
/// Runs noted for a pass when it began. It grows when passes take longer than the
/// interval: the writer is falling behind.
pub const PASS_RUNS: &str = "tokeira_fastpath_visibility_pass_runs";
/// Runs the passes handled, by `outcome`: `advanced`, `current`, `unchanged` or
/// `failed` (the fields of [`VisibilityPass`]).
pub const RUNS_TOTAL: &str = "tokeira_fastpath_visibility_runs_total";
/// Images one lane handed the sink together in a pass, when lanes share.
pub const LANE_IMAGES: &str = "tokeira_fastpath_visibility_lane_images";

/// What one pass of the writer did.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct VisibilityPass {
    /// Images that became their run's stored row.
    pub advanced: usize,
    /// Images the store already held at least as new.
    pub current: usize,
    /// Runs whose visible fields had not changed since their last applied image.
    pub unchanged: usize,
    /// Applies that failed; their runs are noted for the next pass.
    pub failed: usize,
}

impl VisibilityPass {
    /// Report a pass that had runs to handle to the engine's metrics. Empty passes,
    /// one a second while idle, are left out so they do not dilute the timings.
    pub(crate) fn record_metrics(&self, noted: usize, took: Duration) {
        if noted == 0 {
            return;
        }
        metrics::histogram!(PASS_SECONDS).record(took.as_secs_f64());
        #[allow(clippy::cast_precision_loss)]
        metrics::histogram!(PASS_RUNS).record(noted as f64);
        for (outcome, count) in [
            ("advanced", self.advanced),
            ("current", self.current),
            ("unchanged", self.unchanged),
            ("failed", self.failed),
        ] {
            metrics::counter!(RUNS_TOTAL, "outcome" => outcome).increment(count as u64);
        }
    }
}

/// The writer's state between passes.
#[derive(Debug)]
pub(crate) struct VisibilityWriter {
    pub(crate) config: VisibilityConfig,
    pub(crate) dirty: Arc<DirtyRuns>,
    /// Each run's last applied image, as [`visible_fingerprint`]. A run absent here
    /// is written at its next pass, whatever changed.
    applied: Mutex<HashMap<RunKey, u64>>,
    /// Consecutive failed applies per run, so a run that keeps failing is logged
    /// at its first failure and then at each power of two, not every second.
    failures: Mutex<HashMap<RunKey, u32>>,
    /// One pass at a time: two passes applying one run could record the older
    /// image's fingerprint after the newer one's.
    pass: tokio::sync::Mutex<()>,
}

impl VisibilityWriter {
    pub(crate) fn new(config: VisibilityConfig, dirty: Arc<DirtyRuns>) -> Self {
        Self {
            config,
            dirty,
            applied: Mutex::new(HashMap::new()),
            failures: Mutex::new(HashMap::new()),
            pass: tokio::sync::Mutex::new(()),
        }
    }

    /// Take the noted runs for a pass. The caller holds the returned guard until
    /// the pass ends.
    pub(crate) async fn begin(&self) -> (tokio::sync::MutexGuard<'_, ()>, HashSet<ExecutionKey>) {
        let guard = self.pass.lock().await;
        (guard, self.dirty.take())
    }

    /// The record to apply for a run's image, or `None` when nothing visible
    /// changed since its last applied image.
    pub(crate) fn record_for(
        &self,
        transition_seq: tokeira_types::TransitionSeq,
        run_key: RunKey,
        context: ProjectionContext,
    ) -> Result<Option<(ProjectionRecord, u64)>> {
        let fingerprint = visible_fingerprint(&context)?;
        if self.applied.lock().expect("applied poisoned").get(&run_key) == Some(&fingerprint) {
            return Ok(None);
        }
        Ok(Some((
            ProjectionRecord {
                partition_id: self.config.partition_of(run_key),
                fanout: 1,
                run_key,
                transition_seq,
                context,
            },
            fingerprint,
        )))
    }

    /// Apply `records`, the runs of each rollup stripe in one lane and the stripes
    /// concurrently, as the projector does: two runs of one stripe would contend on
    /// its counter rows (`tokeira-projection` `projector.rs`, `apply_page`). A lane
    /// hands its images to the sink together when the config shares, else one at a
    /// time. A failed run is noted again for the next pass.
    pub(crate) async fn apply(
        &self,
        records: Vec<(ExecutionKey, ProjectionRecord, u64)>,
        pass: &mut VisibilityPass,
    ) {
        let mut lanes: HashMap<i32, Vec<(ExecutionKey, ProjectionRecord, u64)>> = HashMap::new();
        for entry in records {
            lanes
                .entry(stripe_for(entry.1.run_key))
                .or_default()
                .push(entry);
        }
        let mut tasks = tokio::task::JoinSet::new();
        let mut lane_keys = HashMap::new();
        for lane in lanes.into_values() {
            let keys: Vec<ExecutionKey> = lane.iter().map(|(key, ..)| key.clone()).collect();
            let sink = self.config.sink.clone();
            let shared = self.config.shared;
            let task = tasks.spawn(async move {
                let mut outcomes = Vec::with_capacity(lane.len());
                if shared {
                    #[allow(clippy::cast_precision_loss)]
                    metrics::histogram!(LANE_IMAGES).record(lane.len() as f64);
                    let records: Vec<ProjectionRecord> =
                        lane.iter().map(|(_, record, _)| record.clone()).collect();
                    let mut applied = sink.apply_many(&records).await.into_iter();
                    for (key, record, fingerprint) in lane {
                        // A short answer would otherwise drop a run's note; it fails
                        // instead, and the next pass retries it.
                        let outcome = applied.next().unwrap_or_else(|| {
                            Err(anyhow::anyhow!(
                                "the sink answered fewer images than it was given"
                            ))
                        });
                        outcomes.push((key, record.run_key, fingerprint, outcome));
                    }
                } else {
                    for (key, record, fingerprint) in lane {
                        let outcome = sink.apply(&record, record.partition_id).await;
                        outcomes.push((key, record.run_key, fingerprint, outcome));
                    }
                }
                outcomes
            });
            lane_keys.insert(task.id(), keys);
        }
        while let Some(lane) = tasks.join_next_with_id().await {
            let outcomes = match lane {
                Ok((_, outcomes)) => outcomes,
                // A panicked lane's runs were taken from the noted set; note them
                // again so the next pass retries them, as it does a failed apply.
                Err(error) => {
                    tracing::error!(?error, "a fast-path visibility lane panicked");
                    for key in lane_keys.remove(&error.id()).unwrap_or_default() {
                        self.dirty.mark(key);
                    }
                    continue;
                }
            };
            for (key, run_key, fingerprint, outcome) in outcomes {
                match outcome {
                    Ok(outcome) => {
                        match outcome {
                            ApplyOutcome::Advanced => pass.advanced += 1,
                            ApplyOutcome::Current => pass.current += 1,
                        }
                        self.applied
                            .lock()
                            .expect("applied poisoned")
                            .insert(run_key, fingerprint);
                        self.failures
                            .lock()
                            .expect("failures poisoned")
                            .remove(&run_key);
                    }
                    Err(error) => {
                        pass.failed += 1;
                        let failures = {
                            let mut failures = self.failures.lock().expect("failures poisoned");
                            let count = failures.entry(run_key).or_default();
                            *count += 1;
                            *count
                        };
                        if failures.is_power_of_two() {
                            tracing::warn!(
                                ?error,
                                run_key = %run_key.0,
                                failures,
                                "fast-path visibility apply failed; retrying next pass"
                            );
                        }
                        self.dirty.mark(key);
                    }
                }
            }
        }
    }
}

/// A hash of an image's visible fields: everything but the counters every
/// transition moves. Two images with one fingerprint differ only in history
/// length and size, transition counts and the search-attribute generation (the
/// transition sequence), none of which v1.31.0 writes before the close.
///
/// `DefaultHasher::new()` uses fixed keys, so a fingerprint is stable for the
/// life of the process, which is as long as the writer keeps one. The image's
/// maps are `BTreeMap`s, so its encoding is too.
fn visible_fingerprint(context: &ProjectionContext) -> Result<u64> {
    let mut visible = context.clone();
    visible.history_length = 0;
    visible.history_size_bytes = 0;
    visible.state_transition_count = 0;
    visible.transition_count = 0;
    visible.search_attr_generation = 0;
    let bytes = postcard::to_allocvec(&visible).context("encode a visibility image")?;
    let mut hasher = DefaultHasher::new();
    bytes.hash(&mut hasher);
    Ok(hasher.finish())
}
