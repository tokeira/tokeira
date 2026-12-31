//! Reconstruct disposable timers and dispatch from committed root outboxes.
//! The current-pointer scan is paged and ordered, and lists the runs that lost their
//! pointer with work left, until this pass finds that work done; validation uses the same
//! registered handlers as transition close. Re-delivery is intentional and every
//! sink/executor must fence duplicate effects using the durable task identity.

use std::sync::Arc;

use tokeira_chasm::{
    ChasmError, ChasmNode, DispatchableTask, ExecutionKey, LifecycleState, TaskOutbox, TaskValidity,
};
use tokeira_storage::ChasmNodeRepository;

use super::{ChasmEngine, DispatchSink, ROOT_PATH, engine::TransitionContext};

/// Why a persisted execution cannot be reconstructed by the loaded library.
/// Each cause carries a task identity only when one exists in stored work.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RebuildFailure {
    /// The root exists but has no component bytes.
    MissingRootData,
    /// The registry has no handler for this persisted task type.
    UnknownTaskType {
        /// Type id persisted in the unserviceable task.
        task_type_id: u32,
    },
    /// The registered handler cannot decode the persisted component or task bytes.
    UndecodablePayload {
        /// Type id whose handler rejected the persisted bytes.
        task_type_id: u32,
    },
}

impl std::fmt::Display for RebuildFailure {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::MissingRootData => formatter.write_str("root component data is missing"),
            Self::UnknownTaskType { task_type_id } => write!(
                formatter,
                "persisted task type {task_type_id} has no registered handler"
            ),
            Self::UndecodablePayload { task_type_id } => write!(
                formatter,
                "the handler for task type {task_type_id} cannot decode its persisted payload"
            ),
        }
    }
}

/// Work attempted by one rebuild pass, including repeated derived delivery.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct RebuildStats {
    /// Current executions visited in storage's deterministic order.
    pub scanned: usize,
    /// Roots with a pending pure deadline installed in the armed map. A deadline that gave
    /// way to a newer state's isn't counted.
    pub timers_armed: usize,
    /// Valid pending effects handed to the sink, including idempotent repeats.
    pub effects_dispatched: usize,
    /// Executions whose root data or task handlers could not be validated.
    pub unserviceable: usize,
    /// First failing archetype and its explicit cause in deterministic scan order.
    pub first_unserviceable: Option<(u32, RebuildFailure)>,
}

/// Startup and periodic recovery of derived CHASM delivery state.
pub struct OutboxRebuildScanner {
    nodes: Arc<dyn ChasmNodeRepository>,
    engine: Arc<ChasmEngine>,
    sink: Arc<dyn DispatchSink>,
    page: usize,
    removes: bool,
}

impl std::fmt::Debug for OutboxRebuildScanner {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OutboxRebuildScanner")
            .field("page", &self.page)
            .finish_non_exhaustive()
    }
}

impl OutboxRebuildScanner {
    /// Use bounded pages of 500 pointers. The repository and engine must refer
    /// to the same durable store, and the sink must tolerate unchanged repeats.
    pub fn new(
        nodes: Arc<dyn ChasmNodeRepository>,
        engine: Arc<ChasmEngine>,
        sink: Arc<dyn DispatchSink>,
    ) -> Self {
        Self {
            nodes,
            engine,
            sink,
            page: 500,
            removes: true,
        }
    }

    /// Leave the rows of finished runs to another scanner's pass, so that this one writes
    /// nothing. For the pass that can still refuse a start, before that start has
    /// recorded its migrations.
    #[must_use]
    pub fn without_removals(mut self) -> Self {
        self.removes = false;
        self
    }

    /// Rebuild from one clock reading. No component state changes here: a raced
    /// snapshot can only produce a stale delivery, which executors/transitions
    /// must reject under their own fence. Storage errors propagate; malformed
    /// root data and task-validation errors isolate one execution and are counted
    /// so startup can fail closed while periodic passes continue healing others.
    pub async fn rebuild_once(&self) -> anyhow::Result<RebuildStats> {
        let now = self.engine.now();
        let mut cursor = None;
        let mut stats = RebuildStats::default();
        loop {
            let page = self
                .nodes
                .scan_current_executions(LifecycleState::Running, cursor, self.page)
                .await?;
            let Some(last) = page.last() else { break };
            cursor = Some(last.cursor());
            for execution in page {
                stats.scanned += 1;
                // A replaced run is served like a current one until its work is done.
                let replaced = execution.replaced.then_some(execution.archetype_id);
                let key = execution.key;
                let nodes = self.nodes.load_execution(&key).await?;
                let Some((_, root)) = nodes.into_iter().find(|(path, _)| path == ROOT_PATH) else {
                    // No version can be newer than the end of the run.
                    self.engine.drop_timer(&key);
                    self.forget(&key, replaced).await;
                    continue;
                };
                // A commit since this read has the newer timer.
                let version = root.metadata.versioned_transition;
                // The live root is authoritative even if a pointer became stale
                // between the page read and this load.
                if root
                    .metadata
                    .lifecycle_state
                    .is_some_and(LifecycleState::is_closed)
                {
                    self.engine.arm_timer(&key, version, None);
                    self.forget(&key, replaced).await;
                    continue;
                }
                self.engine
                    .rebuild_execution(&key, &root, now, &*self.sink, &mut stats)
                    .await;
            }
        }
        Ok(stats)
    }

    /// Take a run out of the scan once it is closed or gone, if a newer run has replaced
    /// it. Nothing depends on when that happens, so a failure ends no pass: the next one
    /// finds the run again.
    async fn forget(&self, key: &ExecutionKey, replaced: Option<u32>) {
        if self.removes
            && let Some(archetype_id) = replaced
            && let Err(error) = self
                .nodes
                .forget_replaced_execution(key, archetype_id)
                .await
        {
            tracing::warn!(
                ?error,
                ?key,
                "a finished CHASM run stays in the scan until the next pass"
            );
        }
    }
}

impl ChasmEngine {
    /// Arm the timer of one open execution and give `sink` the side effects that it still
    /// holds, as a commit does. `root` is its root node as it was read, and what was done
    /// or can't be done is added to `stats`.
    ///
    /// This is a scanner's work on each execution. An embedder that has its executions in
    /// memory calls it itself, in an order of its own, and counts them itself
    /// ([`RebuildStats::scanned`]).
    ///
    /// `sink` can get a task that it has already, or that is done. A commit that has come since
    /// `root` was read hands out its tasks as well, and an execution can be resumed twice. So
    /// whoever carries a task out looks first whether the execution still holds it. A timer isn't
    /// set back: one of a newer version stays.
    ///
    /// If `sink` doesn't take the tasks, that is only logged, and `stats` counts them all the
    /// same. The execution holds them until the next call.
    pub async fn rebuild_execution(
        &self,
        key: &ExecutionKey,
        root: &ChasmNode,
        now: i64,
        sink: &dyn DispatchSink,
        stats: &mut RebuildStats,
    ) {
        // A commit since that read has the newer timer.
        let version = root.metadata.versioned_transition;
        let archetype_id = root.metadata.component_type_id;
        let Some(data) = root.data.as_deref() else {
            self.arm_timer(key, version, None);
            stats.unserviceable += 1;
            stats
                .first_unserviceable
                .get_or_insert((archetype_id, RebuildFailure::MissingRootData));
            tracing::error!(
                ?key,
                archetype_id,
                "CHASM rebuild cannot serve root with missing data"
            );
            return;
        };
        let ctx = TransitionContext::new(key.clone(), version, now);
        let tasks = match self.held_effects(archetype_id, data, &root.metadata.outbox, &ctx) {
            Ok(tasks) => tasks,
            Err((cause, error)) => {
                self.arm_timer(key, version, None);
                stats.unserviceable += 1;
                stats
                    .first_unserviceable
                    .get_or_insert((archetype_id, cause));
                tracing::error!(?key, archetype_id, %cause, ?error, "CHASM rebuild cannot serve execution; continuing pass");
                return;
            }
        };
        let deadline = root.metadata.outbox.earliest_pure_deadline();
        let armed = self.arm_timer(key, version, deadline);
        stats.timers_armed += usize::from(armed && deadline.is_some());
        stats.effects_dispatched += tasks.len();
        if !tasks.is_empty()
            && let Err(error) = sink.dispatch(key, tasks).await
        {
            tracing::warn!(
                ?error,
                ?key,
                "CHASM rebuild dispatch failed; tasks remain pending"
            );
        }
    }

    /// The side effects in `outbox` that still count, or the first task that this node can't
    /// judge, and why.
    ///
    /// It isn't part of its async caller, because a component needn't be `Send`.
    fn held_effects(
        &self,
        archetype_id: u32,
        data: &[u8],
        outbox: &TaskOutbox,
        ctx: &TransitionContext,
    ) -> Result<Vec<DispatchableTask>, (RebuildFailure, ChasmError)> {
        let mut component = self.registry().open(archetype_id, data);
        let mut tasks = Vec::new();
        // Validate future and pure tasks too: startup must not silently
        // admit storage whose missing handler is hidden by a later deadline.
        // Publish no derived work from an execution until every task checks.
        for task in outbox.iter() {
            let validity = component.validate_task(task, ctx).map_err(|error| {
                let task_type_id = task.task_type_id;
                let cause = match error {
                    ChasmError::UnknownTaskType { .. } => {
                        RebuildFailure::UnknownTaskType { task_type_id }
                    }
                    _ => RebuildFailure::UndecodablePayload { task_type_id },
                };
                (cause, error)
            })?;
            // As at commit, enqueue future effects with their original deadline.
            // Waiting for the next scan can miss the entire pickup window
            // (chasm/lib/activity/statemachine.go:76-83,108-128 @ v1.32.0).
            if validity == TaskValidity::Valid && task.is_side_effect() {
                tasks.push(DispatchableTask {
                    node_path: ROOT_PATH.to_vec(),
                    task: task.clone(),
                });
            }
        }
        Ok(tasks)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::chasm::{
        ChasmTimerSweeper, SideEffectExecutor,
        test_support::{self as ts, Work},
    };
    use proptest::prelude::*;
    use std::sync::{
        Arc,
        atomic::{AtomicI64, Ordering},
    };
    use tokeira_chasm::Task;
    use tokeira_storage::InMemoryChasmNodeStore;

    #[tokio::test]
    async fn unserviceable_execution_does_not_block_healthy_rebuild() {
        for failure_kind in 0..3 {
            let repo = Arc::new(InMemoryChasmNodeStore::new());
            let engine = ts::engine(repo.clone(), Arc::new(AtomicI64::new(2)), ts::sink());
            for index in 0..2 {
                let reference = ts::start(&engine, ts::key(index)).await;
                ts::stage(
                    &engine,
                    &reference,
                    &[Work::<false> {
                        deadline: 10,
                        ..Default::default()
                    }],
                )
                .await;
                ts::stage(&engine, &reference, &[Work::<true>::default()]).await;
            }
            let mut root = engine.root_node(&ts::key(0)).await.unwrap().unwrap();
            let archetype = root.metadata.component_type_id;
            let expected = tokeira_storage::ExpectedVersion::Vt(root.metadata.versioned_transition);
            let unknown = u32::MAX;
            if failure_kind == 0 {
                root.data = None;
                root.metadata.outbox.pure_tasks.clear();
                root.metadata.outbox.side_effect_tasks.clear();
            } else if failure_kind == 1 {
                root.metadata.outbox.pure_tasks[0].task_type_id = unknown;
            } else {
                root.metadata.outbox.pure_tasks[0].payload = vec![0xff];
            }
            let cause = match failure_kind {
                0 => RebuildFailure::MissingRootData,
                1 => RebuildFailure::UnknownTaskType {
                    task_type_id: unknown,
                },
                _ => RebuildFailure::UndecodablePayload {
                    task_type_id: root.metadata.outbox.pure_tasks[0].task_type_id,
                },
            };
            repo.persist_dirty(
                &ts::key(0),
                vec![tokeira_storage::NodeWrite {
                    encoded_path: ROOT_PATH.to_vec(),
                    node: root,
                    expected,
                }],
            )
            .await
            .unwrap();
            let sink = ts::sink();
            let engine = ts::engine(repo.clone(), Arc::new(AtomicI64::new(2)), sink.clone());
            let scanner = OutboxRebuildScanner::new(repo, engine.clone(), sink.clone());
            let stats = scanner.rebuild_once().await.unwrap();
            assert_eq!(stats.scanned, 2);
            assert_eq!(stats.unserviceable, 1);
            assert_eq!(stats.first_unserviceable, Some((archetype, cause)));
            assert_eq!(stats.timers_armed, 1);
            assert_eq!(stats.effects_dispatched, 1);
            assert_eq!(engine.armed_timer(&ts::key(0)), None);
            assert_eq!(engine.armed_timer(&ts::key(1)), Some(10));
            assert_eq!(sink.dispatched.lock().unwrap()[0].0, ts::key(1));
        }
    }

    #[tokio::test]
    async fn a_replaced_run_is_served_until_it_is_closed_or_gone() {
        for closes in [true, false] {
            let repo = Arc::new(ts::ConflictingStore::default());
            let engine = ts::engine(repo.clone(), Arc::new(AtomicI64::new(2)), ts::sink());
            let old = ts::key(0);
            let reference = ts::start(&engine, old.clone()).await;
            let timer = Work::<false> {
                deadline: 10,
                ..Default::default()
            };
            ts::stage(&engine, &reference, &[timer]).await;
            ts::stage(&engine, &reference, &[Work::<true>::default()]).await;
            let mut root = engine.root_node(&old).await.unwrap().unwrap();
            let archetype = root.metadata.component_type_id;
            let new = ExecutionKey::new(&old.namespace_id, &old.business_id, "newer");
            let pointer = repo.current_run(&old.namespace_id, archetype, &old.business_id);
            let pointer = pointer.await.unwrap().unwrap();
            let write = |node: tokeira_chasm::ChasmNode, expected| tokeira_storage::NodeWrite {
                encoded_path: ROOT_PATH.to_vec(),
                node,
                expected,
            };
            repo.persist_new_execution(
                &new,
                archetype,
                vec![write(
                    root.clone(),
                    tokeira_storage::ExpectedVersion::Absent,
                )],
                tokeira_storage::CurrentRun {
                    run_id: new.run_id.clone(),
                    ..pointer.clone()
                },
                Some(pointer),
            )
            .await
            .unwrap();

            let sink = ts::sink();
            let engine = ts::engine(repo.clone(), Arc::new(AtomicI64::new(2)), sink.clone());
            let mut scanner = OutboxRebuildScanner::new(repo.clone(), engine.clone(), sink.clone());
            scanner.page = 1;
            let served = |key: &ExecutionKey| {
                let sent = std::mem::take(&mut *sink.dispatched.lock().unwrap());
                let mut runs: Vec<_> = sent.into_iter().map(|(key, _)| key).collect();
                runs.sort_by(|left, right| left.run_id.cmp(&right.run_id));
                (engine.armed_timer(key), runs)
            };
            assert_eq!(scanner.rebuild_once().await.unwrap().scanned, 2);
            assert_eq!(served(&old), (Some(10), vec![new.clone(), old.clone()]));

            if closes {
                let expected =
                    tokeira_storage::ExpectedVersion::Vt(root.metadata.versioned_transition);
                root.metadata.lifecycle_state = Some(LifecycleState::Failed);
                root.metadata.versioned_transition.transition_count += 1;
                let closed = vec![write(root, expected)];
                repo.persist_dirty(&old, closed).await.unwrap();
            } else {
                *repo.gone.lock().unwrap() = Some(old.clone());
            }
            // A start's own pass leaves the row, and the next pass takes it away.
            let first = OutboxRebuildScanner::new(repo.clone(), engine.clone(), sink.clone());
            let first = first.without_removals();
            for (scanner, scanned) in [(&first, 2), (&scanner, 2), (&scanner, 1)] {
                assert_eq!(scanner.rebuild_once().await.unwrap().scanned, scanned);
                assert_eq!(served(&old), (None, vec![new.clone()]));
            }
            assert_eq!(engine.armed_timer(&new), Some(10));
        }
    }

    // Feature: chasm-extension-archetypes, Property 4: timer rehydration round-trip
    // Restart re-arms exactly the unconsumed timers; committed executions never repeat.
    proptest! {
        #![proptest_config(ProptestConfig::with_cases(128))]
        #[test]
        fn timers_survive_generated_crashes(deadlines in prop::collection::vec(1i64..100, 0..25), crashes in prop::collection::vec((0i64..25, any::<bool>()), 1..12)) {
            ts::runtime().block_on(async {
                let repo = Arc::new(InMemoryChasmNodeStore::new());
                let now = Arc::new(AtomicI64::new(0));
                let mut engine = ts::engine(repo.clone(), now.clone(), ts::sink());
                let key = ts::key(0);
                let reference = ts::start(&engine, key.clone()).await;
                let tasks: Vec<_> = deadlines.iter().enumerate().map(|(i, &deadline)| Work::<false> { token: i as u32, deadline, ..Default::default() }).collect();
                ts::stage(&engine, &reference, &tasks).await;
                let mut pending = tasks.clone();
                let mut expected = Vec::new();
                let mut time = 0;
                for (delta, crash_before_sweep) in crashes.into_iter().chain([(200, true)]) {
                    time += delta;
                    now.store(time, Ordering::SeqCst);
                    if !crash_before_sweep {
                        ChasmTimerSweeper::new(engine.clone()).sweep_once().await;
                        let mut due: Vec<_> = pending.iter().filter(|t| t.deadline <= time).collect();
                        due.sort_by_key(|t| (t.deadline, t.token));
                        expected.extend(due.into_iter().map(|t| t.token));
                        pending.retain(|t| t.deadline > time);
                    }
                    drop(engine);
                    engine = ts::engine(repo.clone(), now.clone(), ts::sink());
                    prop_assert_eq!(engine.armed_timer(&key), None);
                    let scanner = OutboxRebuildScanner::new(repo.clone(), engine.clone(), ts::sink());
                    scanner.rebuild_once().await.unwrap();
                    prop_assert_eq!(engine.armed_timer(&key), pending.iter().map(|t| t.deadline).min());
                    ChasmTimerSweeper::new(engine.clone()).sweep_once().await;
                    let mut due: Vec<_> = pending.iter().filter(|t| t.deadline <= time).collect();
                    due.sort_by_key(|t| (t.deadline, t.token));
                    expected.extend(due.into_iter().map(|t| t.token));
                    pending.retain(|t| t.deadline > time);
                    prop_assert_eq!(ts::data(&engine, &key).await.pure, expected.clone());
                }
                Ok(())
            })?;
        }
    }

    // Feature: chasm-extension-archetypes, Property 5: dispatch derived from state
    // Each scan derives the same ordered pending effects; executor repeats are inert.
    proptest! {
        #![proptest_config(ProptestConfig::with_cases(128))]
        #[test]
        fn dispatch_rebuild_matches_committed_model(groups in prop::collection::vec(prop::collection::vec((0i64..80, 0i64..100), 0..12), 1..8), time in 0i64..100) {
            ts::runtime().block_on(async {
                let repo = Arc::new(InMemoryChasmNodeStore::new());
                let now = Arc::new(AtomicI64::new(0));
                let engine = ts::engine(repo.clone(), now.clone(), ts::sink());
                for (index, tasks) in groups.iter().enumerate().rev() {
                    let reference = ts::start(&engine, ts::key(index)).await;
                    let tasks: Vec<_> = tasks.iter().enumerate().map(|(i, &(deadline, drop_at))| Work::<true> { token: i as u32, deadline, drop_at, ..Default::default() }).collect();
                    ts::stage(&engine, &reference, &tasks).await;
                }
                drop(engine);
                now.store(time, Ordering::SeqCst);
                let sink = ts::sink();
                let engine = ts::engine(repo.clone(), now, sink.clone());
                let mut scanner = OutboxRebuildScanner::new(repo, engine, sink.clone());
                scanner.page = 2;
                let expected: Vec<_> = groups.iter().enumerate().flat_map(|(index, tasks)| tasks.iter().enumerate().filter_map(move |(token, &(deadline, drop_at))| {
                    ts::valid(drop_at, time).then_some((ts::key(index), token as u32, (deadline != 0).then_some(deadline)))
                })).collect();
                let executor = ts::IdempotentExecutor::default();
                for _ in 0..2 {
                    let stats = scanner.rebuild_once().await.unwrap();
                    prop_assert_eq!(stats.scanned, groups.len());
                    prop_assert_eq!(stats.effects_dispatched, expected.len());
                    let dispatched = std::mem::take(&mut *sink.dispatched.lock().unwrap());
                    let actual: Vec<_> = dispatched.iter().map(|(key, task)| {
                        let work = <Work<true> as Task>::decode(&task.task.payload).unwrap();
                        (key.clone(), work.token, task.task.fire_at_unix_nanos)
                    }).collect();
                    prop_assert_eq!(actual, expected.clone());
                    for (key, task) in dispatched {
                        if task.task.fire_at_unix_nanos.is_none_or(|at| at <= time) {
                            executor.execute(&key, &task.task).await.unwrap();
                        }
                    }
                    let due = expected.iter().filter(|(_, _, at)| at.is_none_or(|at| at <= time)).count();
                    prop_assert_eq!(executor.effects.lock().unwrap().len(), due);
                }
                Ok(())
            })?;
        }
    }
}
