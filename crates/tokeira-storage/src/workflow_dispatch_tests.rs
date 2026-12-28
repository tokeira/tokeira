//! Shared generated storage traces, with an oracle expressed from fixture
//! coordinates rather than calls to production row derivation.

use crate::WriteFence;
use std::num::NonZeroU32;

use anyhow::Result;
use async_trait::async_trait;
use proptest::{
    prelude::*,
    test_runner::{TestCaseResult, TestRunner},
};
use time::{Duration, OffsetDateTime};
use tokeira_kernel::{
    BasicKernel, Command, Kernel, LoadedRun, Priority, RequestDedupeOp, Transition, WorkflowState,
    WorkflowTaskTimedOutRequest, WorkflowTaskTimeoutType, WorkflowTaskType,
};
use tokeira_types::{
    BuildId, DeploymentId, ExecutionStatus, LogicalTaskSeq, RequestId, RunId, RunKey, ShardId,
    StickyAffinity, TaskQueueName, WorkerIdentity,
};

use crate::{
    CommitResult, DeleteRunRequest, DeleteRunResult, RunRepository, WorkflowDiscoveryRange,
    WorkflowDispatchRouting, WorkflowDispatchRow, WorkflowTaskIncarnation,
    memory::projection_accumulator_tests::{applied, following, fresh_transition, reset_history},
};

#[async_trait]
pub(crate) trait Backend {
    fn repo(&self) -> &dyn RunRepository;
    async fn row(&self, key: RunKey) -> Result<Option<WorkflowDispatchRow>>;
    async fn seed_stale_row(&self, state: &WorkflowState) -> Result<()>;
    async fn sticky_seed(&self, rows: &[(ShardId, WorkflowState)]) -> Result<()>;
    async fn sticky_remove(&self, keys: &[RunKey]) -> Result<()>;
}

// Feature: queue-home-delivery, Property 8: Complete bounded sticky traversal.
// The oracle selects by fixture coordinates; mutations require a fresh head pass.
pub(crate) fn run_sticky_page_cases(backend: &impl Backend, runtime: &tokio::runtime::Runtime) {
    let strategy = (
        prop::collection::vec((any::<bool>(), any::<bool>(), any::<bool>()), 2..130),
        1u32..100,
    );
    let mut runner = TestRunner::new(ProptestConfig {
        cases: 100,
        failure_persistence: None,
        ..ProptestConfig::default()
    });
    let case_number = std::sync::atomic::AtomicU32::new(0);
    runner
        .run(&strategy, |(coordinates, requested)| {
            runtime.block_on(async {
                let home = ShardId(
                    1_234_567 + 2 * case_number.fetch_add(1, std::sync::atomic::Ordering::Relaxed),
                );
                let limit = NonZeroU32::new(requested).unwrap();
                let effective = requested.min(crate::STICKY_WORKFLOW_PAGE_LIMIT) as usize;
                let prefix = uuid::Uuid::new_v4().as_u128() & !0xffff;
                let mut rows = Vec::new();
                let mut oracle = std::collections::BTreeMap::new();
                for (i, (sticky, same_home, exact)) in coordinates.iter().copied().enumerate() {
                    let sticky = sticky || i < 70;
                    let same_home = same_home || i < 70;
                    let key = RunKey(uuid::Uuid::from_u128(prefix + 2 * (i as u128 + 1)));
                    let mut state = fresh_transition(key).next_state;
                    if sticky {
                        state.sticky = Some(StickyAffinity {
                            worker_identity: WorkerIdentity("sticky-worker".into()),
                            sticky_queue: TaskQueueName("sticky-page".into()),
                            schedule_to_start_timeout: Duration::seconds(30),
                        });
                        state
                            .pending_workflow_task
                            .as_mut()
                            .unwrap()
                            .schedule_to_start_deadline =
                            Some(OffsetDateTime::UNIX_EPOCH + Duration::seconds(30));
                    }
                    if exact {
                        state.deployment = Some(DeploymentId(String::new()));
                        state.build_id = Some(BuildId(String::new()));
                    }
                    let assigned = if same_home { home } else { ShardId(home.0 + 1) };
                    if sticky && same_home {
                        let mut expected = reference(&state).unwrap();
                        expected.execution_home = assigned;
                        oracle.insert(key, expected);
                    }
                    rows.push((assigned, state));
                }
                backend.sticky_seed(&rows).await.unwrap();
                let mut cursor = None;
                let mut seen = Vec::new();
                loop {
                    let page = backend
                        .repo()
                        .list_sticky_workflow_dispatch(home, cursor, limit)
                        .await
                        .unwrap();
                    prop_assert!(page.candidates.len() <= effective);
                    prop_assert_eq!(page.exhausted, page.candidates.len() < effective);
                    prop_assert_eq!(
                        page.last_examined,
                        page.candidates.last().map(|row| row.incarnation.run_key)
                    );
                    for row in &page.candidates {
                        prop_assert!(cursor.is_none_or(|key| row.incarnation.run_key > key));
                    }
                    cursor = page.last_examined.or(cursor);
                    seen.extend(page.candidates);
                    if page.exhausted {
                        break;
                    }
                }
                prop_assert_eq!(&seen, &oracle.values().cloned().collect::<Vec<_>>());
                // Even a fully refused page consumes its keys. Deleting the cursor,
                // inserting behind it, and inserting ahead cannot strand a later page.
                let first = backend
                    .repo()
                    .list_sticky_workflow_dispatch(home, None, NonZeroU32::new(1).unwrap())
                    .await
                    .unwrap();
                if let Some(after) = first.last_examined {
                    let mut behind = rows
                        .iter()
                        .find(|(_, state)| state.run_key == after)
                        .unwrap()
                        .1
                        .clone();
                    behind.run_key = RunKey(uuid::Uuid::from_u128(prefix + 1));
                    let mut ahead = behind.clone();
                    ahead.run_key = RunKey(uuid::Uuid::from_u128(prefix + 999));
                    backend.sticky_remove(&[after]).await.unwrap();
                    oracle.remove(&after);
                    for state in [&behind, &ahead] {
                        let mut row = reference(state).unwrap();
                        row.execution_home = home;
                        oracle.insert(state.run_key, row);
                    }
                    backend
                        .sticky_seed(&[(home, behind.clone()), (home, ahead.clone())])
                        .await
                        .unwrap();
                    rows.extend([(home, behind), (home, ahead)]);
                    let mut continued = Vec::new();
                    let mut position = Some(after);
                    loop {
                        let page = backend
                            .repo()
                            .list_sticky_workflow_dispatch(home, position, limit)
                            .await
                            .unwrap();
                        prop_assert!(page.candidates.len() <= effective);
                        for row in &page.candidates {
                            prop_assert!(position.is_none_or(|key| row.incarnation.run_key > key));
                        }
                        position = page.last_examined.or(position);
                        continued.extend(page.candidates);
                        if page.exhausted {
                            break;
                        }
                    }
                    prop_assert_eq!(
                        continued,
                        oracle
                            .range((std::ops::Bound::Excluded(after), std::ops::Bound::Unbounded))
                            .map(|(_, row)| row.clone())
                            .collect::<Vec<_>>()
                    );
                    let head = backend
                        .repo()
                        .list_sticky_workflow_dispatch(home, None, NonZeroU32::new(1).unwrap())
                        .await
                        .unwrap();
                    prop_assert_eq!(head.candidates.first(), oracle.values().next());
                }
                backend
                    .sticky_remove(
                        &rows
                            .iter()
                            .map(|(_, state)| state.run_key)
                            .collect::<Vec<_>>(),
                    )
                    .await
                    .unwrap();
                prop_assert!(
                    backend
                        .repo()
                        .list_sticky_workflow_dispatch(home, None, limit)
                        .await
                        .unwrap()
                        .candidates
                        .is_empty()
                );
                Ok(())
            })
        })
        .unwrap();
}

pub(crate) async fn commit(backend: &impl Backend, transition: Transition) -> Result<CommitResult> {
    for attempt in 0..10 {
        let result = if transition.next_state.transition_seq.0.is_multiple_of(2) {
            backend
                .repo()
                .commit_transition_for_bundle(
                    transition.next_state.run_key,
                    ShardId(0),
                    transition.clone(),
                    WriteFence::Unfenced,
                )
                .await?
        } else {
            backend
                .repo()
                .commit_transition(
                    transition.next_state.run_key,
                    transition.clone(),
                    WriteFence::Unfenced,
                )
                .await?
        };
        if attempt < 9
            && matches!(&result, CommitResult::Conflict { reason } if reason == "DSQL serialization conflict")
        {
            continue;
        }
        return Ok(result);
    }
    unreachable!("last attempt returns")
}

/// Fixture-only dispatch oracle shared with the broader storage contract suite.
pub(crate) fn reference(state: &WorkflowState) -> Option<WorkflowDispatchRow> {
    let pending = state.pending_workflow_task.as_ref()?;
    match (state.status, pending.started_event_id, pending.task_type) {
        (ExecutionStatus::Running, None, WorkflowTaskType::Normal) => {}
        _ => return None,
    }
    let affinity = match (&state.sticky, pending.schedule_to_start_deadline) {
        (Some(affinity), Some(_)) if !affinity.sticky_queue.0.is_empty() => Some(affinity),
        _ => None,
    };
    let key = state
        .priority
        .as_ref()
        .map_or(0, |priority| priority.priority_key);
    Some(WorkflowDispatchRow {
        incarnation: WorkflowTaskIncarnation {
            run_key: state.run_key,
            logical_seq: pending.logical_seq,
        },
        execution_home: ShardId(0),
        namespace_id: state.namespace_id,
        queue_name: TaskQueueName(
            affinity
                .map_or(&state.task_queue.0, |affinity| &affinity.sticky_queue.0)
                .clone(),
        ),
        normal_queue_name: state.task_queue.clone(),
        sticky: affinity.is_some(),
        routing: match &state.deployment {
            Some(deployment) => WorkflowDispatchRouting::Exact {
                deployment: deployment.clone(),
                build_id: state.build_id.clone(),
            },
            None => WorkflowDispatchRouting::Live,
        },
        scheduled_at: pending.scheduled_at,
        priority_key: match key {
            0 => 3,
            i32::MIN..=1 => 1,
            2 => 2,
            3 => 3,
            4 => 4,
            _ => 5,
        },
        priority: state.priority.clone(),
        sticky_worker: affinity.map(|affinity| affinity.worker_identity.clone()),
        schedule_to_start_deadline: pending.schedule_to_start_deadline,
    })
}

pub(crate) fn run_atomic_cases(backend: &impl Backend, runtime: &tokio::runtime::Runtime) {
    let strategy = (
        0usize..4,
        prop::collection::vec(
            (
                0u8..5,
                0u8..4,
                any::<bool>(),
                -2i32..8,
                prop::option::of("[ab]{0,3}"),
            ),
            1..12,
        ),
    );
    let mut runner = TestRunner::new(ProptestConfig {
        cases: 100,
        failure_persistence: None,
        ..ProptestConfig::default()
    });
    runner
        .run(&strategy, |(reset, steps)| {
            runtime.block_on(crate::pin_case(|| atomic_case(backend, reset, steps)))
        })
        .unwrap();
}

pub(crate) fn run_page_cases(backend: &impl Backend, runtime: &tokio::runtime::Runtime) {
    let strategy = (prop::collection::vec((1i32..6, 0i64..4), 2..24), 1u32..9);
    let mut runner = TestRunner::new(ProptestConfig {
        cases: 100,
        failure_persistence: None,
        ..ProptestConfig::default()
    });
    runner
        .run(&strategy, |(coordinates, page_size)| {
            runtime.block_on(async {
                // Feature: workflow-dispatch, Property 3: Ordered read-only traversal
                // Every page advances in tuple order; a new head sees work moved behind its cursor.
                let mut template = fresh_transition(RunKey::new());
                template.next_state.namespace_id = tokeira_types::NamespaceId::new();
                let range = WorkflowDiscoveryRange {
                    namespace_id: template.next_state.namespace_id,
                    queue_name: template.next_state.task_queue.clone(),
                    routing: WorkflowDispatchRouting::Live,
                };
                let mut states = Vec::new();
                let mut homes = std::collections::BTreeSet::new();
                for (index, (priority, scheduled)) in coordinates.iter().enumerate() {
                    let mut transition = template.clone();
                    transition.next_state.run_key = RunKey::new();
                    transition.next_state.workflow_id.0 = format!("traversal-{index}");
                    let mut home = tokeira_types::execution_home_bundle(
                        range.namespace_id.0.as_bytes(),
                        transition.next_state.workflow_id.0.as_bytes(),
                        8,
                    );
                    if index == 1 {
                        for suffix in 0..100 {
                            if !homes.contains(&home) {
                                break;
                            }
                            transition.next_state.workflow_id.0 =
                                format!("traversal-{index}-{suffix}");
                            home = tokeira_types::execution_home_bundle(
                                range.namespace_id.0.as_bytes(),
                                transition.next_state.workflow_id.0.as_bytes(),
                                8,
                            );
                        }
                    }
                    homes.insert(home);
                    transition.next_state.priority = Some(Priority {
                        priority_key: *priority,
                        fairness_key: String::new(),
                        fairness_weight: 1.0,
                    });
                    transition
                        .next_state
                        .pending_workflow_task
                        .as_mut()
                        .unwrap()
                        .scheduled_at = OffsetDateTime::UNIX_EPOCH + Duration::seconds(*scheduled);
                    states.push(applied(commit(backend, transition).await.unwrap()));
                    prop_assert_eq!(
                        backend
                            .row(states.last().unwrap().run_key)
                            .await
                            .unwrap()
                            .unwrap()
                            .execution_home,
                        home
                    );
                }
                prop_assert!(homes.len() > 1);
                let mut expected: Vec<_> = states
                    .iter()
                    .map(|state| {
                        (
                            state.priority.as_ref().unwrap().priority_key as i16,
                            state.pending_workflow_task.as_ref().unwrap().scheduled_at,
                            state.run_key,
                        )
                    })
                    .collect();
                expected.sort();
                let mut before = Vec::new();
                for state in &states {
                    before.push(backend.row(state.run_key).await.unwrap());
                }
                let mut seen = Vec::new();
                let mut after = None;
                loop {
                    let page = backend
                        .repo()
                        .list_workflow_dispatch_page(
                            &range,
                            after,
                            NonZeroU32::new(page_size).unwrap(),
                        )
                        .await
                        .unwrap();
                    prop_assert!(page.candidates.len() <= page_size as usize);
                    for row in &page.candidates {
                        prop_assert!(after.is_none_or(|position| row.position() > position));
                        seen.push((row.priority_key, row.scheduled_at, row.incarnation.run_key));
                    }
                    prop_assert_eq!(
                        page.last_examined,
                        page.candidates.last().map(WorkflowDispatchRow::position)
                    );
                    after = page.last_examined;
                    if page.exhausted {
                        break;
                    }
                }
                prop_assert_eq!(&seen, &expected);
                for (state, row) in states.iter().zip(before) {
                    prop_assert_eq!(backend.row(state.run_key).await.unwrap(), row);
                    let LoadedRun::Existing(loaded) =
                        backend.repo().load_run(state.run_key).await.unwrap()
                    else {
                        panic!("run missing")
                    };
                    prop_assert_eq!(loaded.transition_seq, state.transition_seq);
                }
                let first = backend
                    .repo()
                    .list_workflow_dispatch_page(&range, None, NonZeroU32::new(1).unwrap())
                    .await
                    .unwrap();
                let last_key = expected.last().unwrap().2;
                let state = states
                    .iter()
                    .find(|state| state.run_key == last_key)
                    .unwrap();
                let mut moved = following(state);
                moved.next_state.priority.as_mut().unwrap().priority_key = 1;
                moved
                    .next_state
                    .pending_workflow_task
                    .as_mut()
                    .unwrap()
                    .scheduled_at = OffsetDateTime::UNIX_EPOCH - Duration::seconds(1);
                applied(
                    backend
                        .repo()
                        .commit_transition(last_key, moved, WriteFence::Unfenced)
                        .await
                        .unwrap(),
                );
                let continuation = backend
                    .repo()
                    .list_workflow_dispatch_page(
                        &range,
                        first.last_examined,
                        NonZeroU32::new(64).unwrap(),
                    )
                    .await
                    .unwrap();
                prop_assert!(
                    continuation
                        .candidates
                        .iter()
                        .all(|row| row.incarnation.run_key != last_key)
                );
                let head = backend
                    .repo()
                    .list_workflow_dispatch_page(&range, None, NonZeroU32::new(1).unwrap())
                    .await
                    .unwrap();
                prop_assert_eq!(head.candidates[0].incarnation.run_key, last_key);
                Ok(())
            })
        })
        .unwrap();
}

pub(crate) fn run_sticky_recovery_cases(backend: &impl Backend, runtime: &tokio::runtime::Runtime) {
    let strategy = (any::<bool>(), 0u8..5, -100i64..100, any::<bool>());
    let mut runner = TestRunner::new(ProptestConfig {
        cases: 100,
        failure_persistence: None,
        ..ProptestConfig::default()
    });
    runner
        .run(&strategy, |(affinity, shape, seconds, legacy)| {
            runtime.block_on(crate::pin_case(|| async {
                // Feature: workflow-dispatch, Property 7: Sticky recovery and affinity independence
                // Reloaded pending deadlines depend on task state, never the affinity hint or recovery clock.
                let mut transition = fresh_transition(RunKey::new());
                let state = &mut transition.next_state;
                state.namespace_id = tokeira_types::NamespaceId::new();
                let deadline = OffsetDateTime::UNIX_EPOCH + Duration::seconds(seconds);
                let pending = state.pending_workflow_task.as_mut().unwrap();
                pending.schedule_to_start_deadline = (!legacy).then_some(deadline);
                if shape == 1 {
                    pending.task_type = WorkflowTaskType::Speculative;
                }
                if shape == 2 {
                    pending.started_event_id = Some(3);
                    pending.started_at = Some(deadline);
                }
                if shape == 3 {
                    state.status = ExecutionStatus::Paused;
                }
                if shape == 4 {
                    state.status = ExecutionStatus::Completed;
                }
                state.sticky = affinity.then(|| StickyAffinity {
                    worker_identity: WorkerIdentity("sticky-worker".into()),
                    sticky_queue: TaskQueueName("sticky-q".into()),
                    schedule_to_start_timeout: Duration::seconds(5),
                });
                let expected_sequence = pending.logical_seq;
                state.next_workflow_task_seq = LogicalTaskSeq(expected_sequence.0 + 1);
                let state = applied(commit(backend, transition).await.unwrap());
                let LoadedRun::Existing(loaded) =
                    backend.repo().load_run(state.run_key).await.unwrap()
                else {
                    panic!("run missing")
                };
                let entries = crate::recovery_entries(&loaded);
                let expected = !legacy && matches!(shape, 0 | 3);
                prop_assert_eq!(entries.sticky_deadline.is_some(), expected);
                if let Some(entry) = entries.sticky_deadline {
                    prop_assert_eq!(entry.deadline, deadline);
                    prop_assert_eq!(entry.logical_seq, expected_sequence);
                    prop_assert!(crate::recovery_needed(&loaded));
                }
                prop_assert_eq!(&loaded.sticky, &state.sticky);
                if shape == 0 && legacy {
                    prop_assert!(!backend.row(state.run_key).await.unwrap().unwrap().sticky);
                }
                if expected {
                    let timed_out = BasicKernel
                        .apply(
                            LoadedRun::Existing(loaded),
                            Command::WorkflowTaskTimedOut(WorkflowTaskTimedOutRequest {
                                logical_seq: expected_sequence,
                                started_event_id: 0,
                                timeout_type: WorkflowTaskTimeoutType::ScheduleToStart,
                                now: deadline,
                            }),
                        )
                        .unwrap();
                    let replacement = applied(commit(backend, timed_out).await.unwrap());
                    prop_assert!(replacement.sticky.is_none());
                    prop_assert!(
                        crate::recovery_entries(&replacement)
                            .sticky_deadline
                            .is_none()
                    );
                    if shape == 0 {
                        let row = backend.row(state.run_key).await.unwrap().unwrap();
                        prop_assert!(!row.sticky);
                        prop_assert!(row.incarnation.logical_seq > expected_sequence);
                        let page = backend
                            .repo()
                            .list_workflow_dispatch_page(
                                &WorkflowDiscoveryRange {
                                    namespace_id: replacement.namespace_id,
                                    queue_name: replacement.task_queue.clone(),
                                    routing: row.routing,
                                },
                                None,
                                NonZeroU32::new(64).unwrap(),
                            )
                            .await
                            .unwrap();
                        prop_assert!(
                            page.candidates
                                .iter()
                                .any(|row| row.incarnation.run_key == state.run_key)
                        );
                    } else {
                        prop_assert!(backend.row(state.run_key).await.unwrap().is_none());
                    }
                }
                Ok(())
            }))
        })
        .unwrap();
}

// Feature: workflow-dispatch, Property 11: Routing, state, and delivery preservation
// Feature: workflow-dispatch, Property 1: Atomic derived equality
// Rejection, deduplication, and rollback leave both state and dispatch at the preceding commit.
async fn atomic_case(
    backend: &impl Backend,
    reset: usize,
    steps: Vec<(u8, u8, bool, i32, Option<String>)>,
) -> TestCaseResult {
    let mut initial = fresh_transition(RunKey::new());
    let history = reset_history(&initial.next_state);
    initial.next_state.last_event_id = history.last().unwrap().event_id;
    initial.event_principals = vec![None; history.len()].into();
    initial.history_events = history.into();
    let template = initial.next_state.pending_workflow_task.clone().unwrap();
    let mut state = applied(commit(backend, initial).await.unwrap());
    let original = state.clone();
    if reset > 0 {
        let run_id = RunId::new();
        let key = RunKey::derive(state.namespace_id, &state.workflow_id, run_id);
        let expected = backend
            .repo()
            .find_latest_run(state.namespace_id, &state.workflow_id)
            .await
            .unwrap();
        backend
            .repo()
            .materialize_reset_successor(
                state.run_key,
                [0, 3, 4, 7][reset],
                run_id,
                expected,
                WriteFence::Unfenced,
            )
            .await
            .unwrap();
        let LoadedRun::Existing(successor) = backend.repo().load_run(key).await.unwrap() else {
            panic!("reset successor missing")
        };
        prop_assert_eq!(backend.row(key).await.unwrap(), reference(&successor));
        prop_assert_eq!(backend.row(state.run_key).await.unwrap(), reference(&state));
        prop_assert!(
            successor.next_workflow_task_seq
                > successor
                    .pending_workflow_task
                    .as_ref()
                    .unwrap()
                    .logical_seq
        );
    }
    for (index, (shape, sticky, exact, priority_key, build)) in steps.into_iter().enumerate() {
        let mut transition = following(&state);
        let next = &mut transition.next_state;
        next.status = if shape == 2 {
            ExecutionStatus::Paused
        } else {
            ExecutionStatus::Running
        };
        let mut pending = template.clone();
        pending.logical_seq = LogicalTaskSeq(index as u64 + 2);
        pending.attempt = index as u32 + 1;
        pending.scheduled_at = OffsetDateTime::UNIX_EPOCH + Duration::seconds(index as i64);
        pending.started_event_id = (shape == 1).then_some(2);
        pending.task_type = if shape == 3 {
            WorkflowTaskType::Speculative
        } else {
            WorkflowTaskType::Normal
        };
        pending.schedule_to_start_deadline =
            (sticky >= 2).then_some(OffsetDateTime::UNIX_EPOCH + Duration::seconds(60));
        next.pending_workflow_task = (shape != 4).then_some(pending);
        next.sticky = (sticky == 1 || sticky == 2).then_some(StickyAffinity {
            sticky_queue: TaskQueueName("sticky".into()),
            schedule_to_start_timeout: Duration::seconds(60),
            worker_identity: WorkerIdentity("worker".into()),
        });
        next.deployment = exact.then_some(DeploymentId("deployment".into()));
        next.build_id = build.map(BuildId);
        next.priority = Some(Priority {
            priority_key,
            fairness_key: format!("key-{index}"),
            fairness_weight: 1.25,
        });
        transition.request_dedupe_ops.push(RequestDedupeOp {
            request_id: RequestId(format!("step-{index}")),
        });
        let mut stale = original.clone();
        stale.task_queue = TaskQueueName("stale-destination".into());
        backend.seed_stale_row(&stale).await.unwrap();
        let accumulator = state.used_worker_deployment_versions.clone();
        state = applied(commit(backend, transition.clone()).await.unwrap());
        prop_assert_eq!(&state.used_worker_deployment_versions, &accumulator);
        prop_assert_eq!(backend.row(state.run_key).await.unwrap(), reference(&state));

        let mut duplicate = transition.clone();
        duplicate.expected_seq = state.transition_seq;
        duplicate.next_state.transition_seq = state.transition_seq.next();
        duplicate.next_state.pending_workflow_task = None;
        prop_assert!(matches!(
            commit(backend, duplicate).await.unwrap(),
            CommitResult::Duplicate
        ));
        prop_assert!(
            matches!(
                commit(backend, transition).await.unwrap(),
                CommitResult::Conflict { .. }
            ),
            "stale commit must conflict"
        );
        prop_assert_eq!(backend.row(state.run_key).await.unwrap(), reference(&state));

        // Invalid SQL identity fails after DSQL's hot-state statement; memory
        // validates before its first map mutation. Neither may expose the copy.
        let mut invalid = following(&state);
        invalid.next_state.status = ExecutionStatus::Running;
        let mut invalid_pending = template.clone();
        invalid_pending.logical_seq = LogicalTaskSeq(u64::MAX);
        invalid.next_state.pending_workflow_task = Some(invalid_pending);
        prop_assert!(commit(backend, invalid).await.is_err());
        let LoadedRun::Existing(loaded) = backend.repo().load_run(state.run_key).await.unwrap()
        else {
            panic!("committed run missing")
        };
        prop_assert_eq!(loaded.transition_seq, state.transition_seq);
        prop_assert_eq!(backend.row(state.run_key).await.unwrap(), reference(&state));
    }
    let mut close = following(&state);
    close.next_state.status = ExecutionStatus::Completed;
    close.next_state.closed_at = Some(OffsetDateTime::UNIX_EPOCH);
    state = applied(commit(backend, close).await.unwrap());
    prop_assert!(backend.row(state.run_key).await.unwrap().is_none());
    backend.seed_stale_row(&original).await.unwrap();
    let rejected = backend
        .repo()
        .delete_run_for_bundle(
            state.run_key,
            ShardId(0),
            DeleteRunRequest {
                expected_seq: state.transition_seq.next(),
                deleted_at: state.started_at,
            },
            WriteFence::Unfenced,
        )
        .await
        .unwrap();
    prop_assert!(
        matches!(rejected, DeleteRunResult::Conflict { .. }),
        "stale deletion must be rejected"
    );
    prop_assert!(backend.row(state.run_key).await.unwrap().is_some());
    let deleted = backend
        .repo()
        .delete_run_for_bundle(
            state.run_key,
            ShardId(0),
            DeleteRunRequest {
                expected_seq: state.transition_seq,
                deleted_at: state.started_at,
            },
            WriteFence::Unfenced,
        )
        .await
        .unwrap();
    prop_assert!(
        matches!(deleted, DeleteRunResult::Deleted { .. }),
        "closed run deletion must apply"
    );
    prop_assert!(backend.row(state.run_key).await.unwrap().is_none());
    Ok(())
}

pub(crate) async fn reset_materialization(backend: &impl Backend) {
    let mut transition = fresh_transition(RunKey::new());
    let history = reset_history(&transition.next_state);
    transition.next_state.last_event_id = history.last().unwrap().event_id;
    transition.event_principals = vec![None; history.len()].into();
    transition.history_events = history.into();
    let source = applied(commit(backend, transition).await.unwrap());
    for boundary in [3, 4, 7] {
        let run_id = RunId::new();
        let key = RunKey::derive(source.namespace_id, &source.workflow_id, run_id);
        let mut stale = source.clone();
        stale.run_key = key;
        backend.seed_stale_row(&stale).await.unwrap();
        let expected = backend
            .repo()
            .find_latest_run(source.namespace_id, &source.workflow_id)
            .await
            .unwrap();
        backend
            .repo()
            .materialize_reset_successor(
                source.run_key,
                boundary,
                run_id,
                expected,
                WriteFence::Unfenced,
            )
            .await
            .unwrap();
        let LoadedRun::Existing(state) = backend.repo().load_run(key).await.unwrap() else {
            panic!("successor missing")
        };
        assert_eq!(backend.row(key).await.unwrap(), reference(&state));
        assert!(
            state.next_workflow_task_seq
                > state.pending_workflow_task.as_ref().unwrap().logical_seq
        );
        assert_eq!(
            backend.row(source.run_key).await.unwrap(),
            reference(&source)
        );
    }
}

pub(crate) async fn speculative_legacy_delivery(backend: &impl Backend) {
    let mut transition = fresh_transition(RunKey::new());
    transition
        .next_state
        .pending_workflow_task
        .as_mut()
        .unwrap()
        .task_type = WorkflowTaskType::Speculative;
    let state = applied(commit(backend, transition).await.unwrap());
    let queue = tokeira_types::QueueKey {
        namespace_id: state.namespace_id,
        task_queue: state.task_queue.clone(),
        task_kind: tokeira_types::TaskKind::Workflow,
        deployment: state.deployment.clone(),
        build_id: state.build_id.clone(),
    };
    let tasks = backend
        .repo()
        .list_dispatchable_workflow_tasks(&queue, 1)
        .await
        .unwrap();
    assert_eq!(tasks.len(), 1);
    assert_eq!(tasks[0].run_key, state.run_key);
    assert_eq!(
        tasks[0].logical_seq,
        state.pending_workflow_task.as_ref().unwrap().logical_seq
    );
    assert!(backend.row(state.run_key).await.unwrap().is_none());
}

pub(crate) async fn ordered_pages(backend: &impl Backend) {
    let initial = fresh_transition(RunKey::new());
    let range = WorkflowDiscoveryRange {
        namespace_id: initial.next_state.namespace_id,
        queue_name: initial.next_state.task_queue.clone(),
        routing: WorkflowDispatchRouting::Live,
    };
    let mut expected = Vec::new();
    for index in (0..19).rev() {
        let mut transition = fresh_transition(RunKey::new());
        transition.next_state.namespace_id = range.namespace_id;
        transition.next_state.workflow_id.0 = format!("page-{index}");
        transition.next_state.priority = Some(Priority {
            priority_key: index % 5 + 1,
            fairness_key: String::new(),
            fairness_weight: 1.0,
        });
        transition
            .next_state
            .pending_workflow_task
            .as_mut()
            .unwrap()
            .scheduled_at = OffsetDateTime::UNIX_EPOCH + Duration::seconds(i64::from(index % 3));
        let state = applied(commit(backend, transition).await.unwrap());
        expected.push(reference(&state).unwrap());
    }
    expected.sort_by_key(WorkflowDispatchRow::position);
    let mut actual = Vec::new();
    let mut after = None;
    loop {
        let page = backend
            .repo()
            .list_workflow_dispatch_page(&range, after, NonZeroU32::new(3).unwrap())
            .await
            .unwrap();
        assert!(page.candidates.iter().all(|row| range.matches(row)));
        assert_eq!(
            page.last_examined,
            page.candidates.last().map(WorkflowDispatchRow::position)
        );
        after = page.last_examined;
        actual.extend(page.candidates);
        if page.exhausted {
            break;
        }
    }
    assert_eq!(actual, expected);
    for row in expected {
        assert_eq!(
            backend.row(row.incarnation.run_key).await.unwrap(),
            Some(row)
        );
    }
}

pub(crate) async fn routing_and_home_pages(backend: &impl Backend) {
    let mut initial = fresh_transition(RunKey::new());
    initial.next_state.task_queue.0 = "q".repeat(1000);
    let mut expected = Vec::new();
    for (index, (deployment, build, sticky)) in [
        (None, None, false),
        (Some(""), None, false),
        (Some(""), Some(""), false),
        (Some("deployment"), Some("build"), false),
        (None, None, true),
    ]
    .into_iter()
    .enumerate()
    {
        let mut transition = initial.clone();
        transition.next_state.run_key = RunKey::new();
        transition.next_state.workflow_id.0 = format!("routing-{index}");
        transition.next_state.deployment = deployment.map(|value| DeploymentId(value.into()));
        transition.next_state.build_id = build.map(|value| BuildId(value.into()));
        if sticky {
            transition.next_state.sticky = Some(StickyAffinity {
                sticky_queue: TaskQueueName("sticky".into()),
                schedule_to_start_timeout: Duration::seconds(60),
                worker_identity: WorkerIdentity("worker".into()),
            });
            transition
                .next_state
                .pending_workflow_task
                .as_mut()
                .unwrap()
                .schedule_to_start_deadline = Some(OffsetDateTime::UNIX_EPOCH);
        }
        let state = applied(commit(backend, transition).await.unwrap());
        expected.push(reference(&state).unwrap());
    }
    for row in expected.iter().filter(|row| !row.sticky) {
        let range = WorkflowDiscoveryRange {
            namespace_id: row.namespace_id,
            queue_name: row.queue_name.clone(),
            routing: row.routing.clone(),
        };
        let page = backend
            .repo()
            .list_workflow_dispatch_page(&range, None, NonZeroU32::new(2).unwrap())
            .await
            .unwrap();
        assert_eq!(page.candidates, vec![row.clone()]);
        assert!(page.exhausted);
    }
    let mut keys = Vec::new();
    let mut after = None;
    loop {
        let page = backend
            .repo()
            .list_workflow_dispatch_for_home(ShardId(0), after, NonZeroU32::new(7).unwrap())
            .await
            .unwrap();
        assert!(page.windows(2).all(|pair| pair[0] < pair[1]));
        assert!(
            page.first()
                .is_none_or(|first| after.is_none_or(|last| last < *first))
        );
        let done = page.len() < 7;
        after = page.last().copied();
        keys.extend(page);
        if done {
            break;
        }
    }
    for row in &expected {
        assert!(
            keys.contains(&row.incarnation.run_key),
            "home walk must include sticky intent"
        );
        assert_eq!(
            backend.row(row.incarnation.run_key).await.unwrap(),
            Some(row.clone())
        );
    }
    // Other fixtures may populate this home; only this fixture's run keys
    // must be excluded. Walk every page so a leaked key cannot hide later.
    let mut after = None;
    loop {
        let page = backend
            .repo()
            .list_workflow_dispatch_for_home(ShardId(1), after, NonZeroU32::new(64).unwrap())
            .await
            .unwrap();
        assert!(
            page.iter()
                .all(|key| { expected.iter().all(|row| row.incarnation.run_key != *key) })
        );
        if page.len() < 64 {
            break;
        }
        after = page.last().copied();
    }
}

/// Test-only corruption and observation around the shared repair algorithm.
#[async_trait]
pub(crate) trait RepairBackend: Backend {
    fn repair_home(&self) -> ShardId {
        ShardId(0)
    }
    fn repair_shard_count(&self) -> u32 {
        1
    }
    async fn remove_row(&self, key: RunKey) -> Result<()>;
    async fn legacy_recovery_flag(&self, key: RunKey) -> Result<()>;
    async fn authority(&self, keys: &[RunKey]) -> Result<Vec<u8>>;
    async fn finish_repair_case(&self, keys: &[RunKey]) -> Result<()>;
}

pub(crate) fn run_repair_cases(backend: &impl RepairBackend, runtime: &tokio::runtime::Runtime) {
    let strategy = (
        0usize..20,
        1usize..5,
        any::<bool>(),
        any::<bool>(),
        1u64..100,
    );
    let mut runner = TestRunner::new(ProptestConfig {
        cases: 100,
        failure_persistence: None,
        ..ProptestConfig::default()
    });
    runner
        .run(
            &strategy,
            |(interrupt, page_size, exact, legacy, generation)| {
                runtime.block_on(async {
                    // Feature: workflow-dispatch, Property 8: Complete bounded repair
                    // Partial walks may disagree; a complete head restart converges without changing authority.
                    let mut expected = Vec::new();
                    for kind in 0..7 {
                        let mut transition = fresh_transition(RunKey::new());
                        let base = format!("repair-{}", transition.next_state.run_key.0);
                        for suffix in 0u64.. {
                            transition.next_state.workflow_id.0 = format!("{base}-{suffix}");
                            if tokeira_types::execution_home_bundle(
                                transition.next_state.namespace_id.0.as_bytes(),
                                transition.next_state.workflow_id.0.as_bytes(),
                                backend.repair_shard_count(),
                            ) == backend.repair_home()
                            {
                                break;
                            }
                        }
                        transition
                            .next_state
                            .pending_workflow_task
                            .as_mut()
                            .unwrap()
                            .logical_seq = LogicalTaskSeq(generation);
                        if exact {
                            transition.next_state.deployment =
                                Some(DeploymentId("repair-deployment".into()));
                            transition.next_state.build_id = Some(BuildId("repair-build".into()));
                        }
                        let stale = transition.next_state.clone();
                        match kind {
                            2 => {
                                // A stale incarnation and routing coordinate.
                                transition
                                    .next_state
                                    .pending_workflow_task
                                    .as_mut()
                                    .unwrap()
                                    .logical_seq = LogicalTaskSeq(generation + 1);
                                transition.next_state.task_queue =
                                    TaskQueueName("repaired-queue".into());
                            }
                            3 => {
                                transition.next_state.sticky = Some(StickyAffinity {
                                    sticky_queue: TaskQueueName("repair-sticky".into()),
                                    worker_identity: WorkerIdentity("repair-worker".into()),
                                    schedule_to_start_timeout: Duration::seconds(5),
                                });
                                transition
                                    .next_state
                                    .pending_workflow_task
                                    .as_mut()
                                    .unwrap()
                                    .schedule_to_start_deadline =
                                    Some(transition.next_state.started_at + Duration::seconds(5));
                            }
                            4 => {
                                transition.next_state.status = ExecutionStatus::Completed;
                                transition.next_state.closed_at =
                                    Some(transition.next_state.started_at);
                                transition.next_state.pending_workflow_task = None;
                            }
                            5 => {
                                transition
                                    .next_state
                                    .pending_workflow_task
                                    .as_mut()
                                    .unwrap()
                                    .task_type = WorkflowTaskType::Speculative
                            }
                            _ => {}
                        }
                        let key = transition.next_state.run_key;
                        if kind != 6 {
                            let state = applied(commit(backend, transition).await.unwrap());
                            if legacy {
                                backend.legacy_recovery_flag(key).await.unwrap();
                            }
                            let row = reference(&state).map(|mut row| {
                                row.execution_home = backend.repair_home();
                                row
                            });
                            expected.push((key, row));
                        } else {
                            expected.push((key, None));
                        }
                        if kind == 0 {
                            backend.remove_row(key).await.unwrap();
                        } else {
                            backend.seed_stale_row(&stale).await.unwrap();
                        }
                    }
                    let keys: Vec<_> = expected.iter().map(|(key, _)| *key).collect();
                    let before = backend.authority(&keys).await.unwrap();
                    for budget in [Some(interrupt), None] {
                        let mut remaining = budget.unwrap_or(usize::MAX);
                        let mut cursor = None;
                        loop {
                            let page = backend
                                .repo()
                                .list_recovery_candidates_for_shard(
                                    backend.repair_home(),
                                    cursor.as_ref(),
                                    page_size,
                                )
                                .await
                                .unwrap();
                            for state in page.states {
                                prop_assert!(
                                    keys.contains(&state.run_key),
                                    "repair home contains another fixture's recovery candidate"
                                );
                                if remaining == 0 {
                                    break;
                                }
                                repair_retry(backend, state.run_key).await.unwrap();
                                remaining -= 1;
                            }
                            if remaining == 0 || page.next.is_none() {
                                break;
                            }
                            cursor = page.next;
                        }
                        let mut cursor = None;
                        while remaining > 0 {
                            let page = backend
                                .repo()
                                .list_workflow_dispatch_for_home(
                                    backend.repair_home(),
                                    cursor,
                                    NonZeroU32::new(page_size as u32).unwrap(),
                                )
                                .await
                                .unwrap();
                            if page.is_empty() {
                                break;
                            }
                            cursor = page.last().copied();
                            for key in page {
                                prop_assert!(
                                    keys.contains(&key),
                                    "repair home contains another fixture's dispatch row"
                                );
                                if remaining == 0 {
                                    break;
                                }
                                repair_retry(backend, key).await.unwrap();
                                remaining -= 1;
                            }
                        }
                        prop_assert_eq!(backend.authority(&keys).await.unwrap(), before.clone());
                    }
                    for (key, row) in &expected {
                        prop_assert_eq!(backend.row(*key).await.unwrap(), row.clone());
                    }
                    // Repeating a repair is also a one-run transaction and remains read-only for authority.
                    for key in &keys {
                        repair_retry(backend, *key).await.unwrap();
                    }
                    prop_assert_eq!(backend.authority(&keys).await.unwrap(), before);
                    backend.finish_repair_case(&keys).await.unwrap();
                    Ok(())
                })
            },
        )
        .unwrap();
}

async fn repair_retry(backend: &impl RepairBackend, key: RunKey) -> Result<()> {
    for attempt in 0..10 {
        match backend
            .repo()
            .reconcile_workflow_dispatch_run(backend.repair_home(), key, WriteFence::Unfenced)
            .await
        {
            Err(error) if error.is::<crate::WorkflowDispatchRepairConflict>() && attempt < 9 => {
                continue;
            }
            result => return result,
        }
    }
    unreachable!("last attempt returns")
}

#[async_trait]
pub(crate) trait DisposalBackend: RepairBackend {
    async fn disposal_authority(&self, keys: &[RunKey]) -> Result<Vec<u8>>;
    async fn backlog_bytes(&self, queue: &tokeira_types::QueueKey) -> Result<Vec<Vec<u8>>>;
}

pub(crate) fn run_disposal_cases(
    backend: &impl DisposalBackend,
    runtime: &tokio::runtime::Runtime,
) {
    let mut runner = TestRunner::new(ProptestConfig {
        cases: 100,
        failure_persistence: None,
        ..Default::default()
    });
    runner
        .run(
            &(any::<bool>(), any::<bool>(), 1u32..20),
            |(interrupt, concurrent, attempt)| {
                runtime.block_on(crate::pin_case(|| async {
                    // Feature: workflow-dispatch, Property 10: Workflow-only backlog retirement
                    // Coverage controls disposal, never authority; activity bytes survive every restart and page.
                    let mut initial = fresh_transition(RunKey::new());
                    initial.next_state.namespace_id = tokeira_types::NamespaceId::new();
                    let covered = applied(commit(backend, initial).await.unwrap());
                    let mut initial = fresh_transition(RunKey::new());
                    initial.next_state.namespace_id = covered.namespace_id;
                    initial.next_state.workflow_id.0 = "uncovered".into();
                    let uncovered = applied(commit(backend, initial).await.unwrap());
                    backend.remove_row(uncovered.run_key).await.unwrap();
                    let queue = tokeira_types::QueueKey {
                        namespace_id: covered.namespace_id,
                        task_queue: covered.task_queue.clone(),
                        task_kind: tokeira_types::TaskKind::Workflow,
                        deployment: None,
                        build_id: None,
                    };
                    let activity_queue = tokeira_types::QueueKey {
                        task_kind: tokeira_types::TaskKind::Activity,
                        ..queue.clone()
                    };
                    let absent = RunKey::new();
                    let entry = |key| crate::BacklogEntry {
                        run_key: key,
                        queue: queue.clone(),
                        payload: crate::BacklogPayload::Workflow {
                            logical_seq: LogicalTaskSeq::ONE,
                        },
                        priority: None,
                        scheduled_at: covered.started_at,
                        order: crate::DeliveryOrder::default(),
                    };
                    let activity = crate::BacklogEntry {
                        queue: activity_queue.clone(),
                        payload: crate::BacklogPayload::Activity {
                            activity_id: "preserved".into(),
                            retired_input: tokeira_kernel::RetiredField::default(),
                            schedule_event_id: 42,
                            attempt,
                            dispatch_revision: 3,
                            stamp: 7,
                        },
                        ..entry(uncovered.run_key)
                    };
                    backend
                        .repo()
                        .persist_to_backlog(vec![
                            entry(covered.run_key),
                            entry(uncovered.run_key),
                            entry(absent),
                            activity.clone(),
                        ])
                        .await
                        .unwrap();

                    let mut after = None;
                    if interrupt {
                        let page = backend
                            .repo()
                            .dispose_workflow_backlog_page(after)
                            .await
                            .unwrap();
                        prop_assert!(
                            page.examined <= crate::LEGACY_WORKFLOW_KEYS
                                && page.deleted <= page.examined
                        );
                        // The uncommitted cursor is deliberately lost. A new pass must be idempotent.
                    }
                    if concurrent {
                        let mut next = following(&covered);
                        next.next_state.pending_workflow_task = None;
                        commit(backend, next).await.unwrap();
                    }
                    let keys = [covered.run_key, uncovered.run_key];
                    let authority = backend.disposal_authority(&keys).await.unwrap();
                    loop {
                        let page = backend
                            .repo()
                            .dispose_workflow_backlog_page(after)
                            .await
                            .unwrap();
                        prop_assert!(
                            page.examined <= crate::LEGACY_WORKFLOW_KEYS
                                && page.deleted <= page.examined
                        );
                        if page.exhausted {
                            break;
                        }
                        prop_assert!(page.last_examined > after);
                        after = page.last_examined;
                    }
                    prop_assert_eq!(backend.backlog_bytes(&queue).await.unwrap().len(), 1);
                    prop_assert!(
                        backend
                            .backlog_bytes(&activity_queue)
                            .await
                            .unwrap()
                            .is_empty()
                    );
                    prop_assert_eq!(backend.disposal_authority(&keys).await.unwrap(), authority);
                    backend
                        .repo()
                        .reconcile_workflow_dispatch_run(
                            ShardId(0),
                            uncovered.run_key,
                            WriteFence::Unfenced,
                        )
                        .await
                        .unwrap();
                    after = None;
                    loop {
                        let page = backend
                            .repo()
                            .dispose_workflow_backlog_page(after)
                            .await
                            .unwrap();
                        if page.exhausted {
                            break;
                        }
                        after = page.last_examined;
                    }
                    prop_assert!(backend.backlog_bytes(&queue).await.unwrap().is_empty());
                    prop_assert!(
                        backend
                            .backlog_bytes(&activity_queue)
                            .await
                            .unwrap()
                            .is_empty()
                    );
                    let delivered = backend
                        .repo()
                        .drain_backlog(&activity_queue, 64)
                        .await
                        .unwrap();
                    prop_assert!(delivered.is_empty());
                    backend.finish_repair_case(&keys).await.unwrap();
                    Ok(())
                }))
            },
        )
        .unwrap();
}

// Feature: api-conformance-wft-completion, Property 3
// A completion-owned successor has one committed start and no delivery intent,
// including after repair; a refused inline start remains normally dispatchable.
pub(crate) fn run_completion_inline_cases(
    backend: &impl Backend,
    runtime: &tokio::runtime::Runtime,
) {
    let mut runner = TestRunner::new(ProptestConfig {
        cases: 100,
        failure_persistence: None,
        ..ProptestConfig::default()
    });
    runner
        .run(
            &(any::<bool>(), any::<bool>(), 0u8..5, 0u8..3, any::<bool>()),
            |(return_new, sticky, reason, stamp, scoped_out)| {
                // The case retains run images and backend commit futures across
                // awaits. Heap-pin it before block_on so the larger DSQL future
                // is not embedded in the test thread's executor stack frames.
                runtime.block_on(crate::pin_case(|| async {
                    let key = RunKey::new();
                    let mut initial = fresh_transition(key);
                    initial.next_state.status = ExecutionStatus::Running;
                    initial.next_state.next_workflow_task_seq = LogicalTaskSeq(
                        initial
                            .next_state
                            .pending_workflow_task
                            .as_ref()
                            .unwrap()
                            .logical_seq
                            .0
                            + 1,
                    );
                    initial.next_state.build_id = (stamp != 0).then(|| BuildId("assigned".into()));
                    initial.next_state.workflow_id.0 = key.0.to_string();
                    initial.next_state.namespace_id = tokeira_types::NamespaceId::new();
                    let mut state = applied(commit(backend, initial).await.unwrap());
                    let start = BasicKernel
                        .apply(
                            LoadedRun::Existing(state.clone()),
                            Command::WorkflowTaskStarted(
                                tokeira_kernel::StartWorkflowTaskRequest {
                                    worker_version: None,
                                    logical_seq: state
                                        .pending_workflow_task
                                        .as_ref()
                                        .unwrap()
                                        .logical_seq,
                                    worker_identity: WorkerIdentity("a".into()),
                                    request_id: "first".into(),
                                    history_size_bytes: 0,
                                    advice_policy:
                                        tokeira_kernel::ContinueAsNewAdvicePolicy::V1_31_0,
                                    deployment_transition: None,
                                    deployment_transition_revision_number: None,
                                    polled_task_queue: state.task_queue.clone(),
                                    now: OffsetDateTime::UNIX_EPOCH,
                                    target_version_changed_enabled: false,
                                    target_revision_number: 0,
                                    target_deployment_version: None,
                                },
                            ),
                        )
                        .unwrap();
                    state = applied(commit(backend, start).await.unwrap());
                    if reason == 1 {
                        let update = BasicKernel
                            .apply(
                                LoadedRun::Existing(state.clone()),
                                Command::Update(tokeira_kernel::UpdateRequest {
                                    update_id: "mid-task".into(),
                                    update_name: "handler".into(),
                                    input: Default::default(),
                                    request: tokeira_types::RequestContext::unattributed(
                                        OffsetDateTime::UNIX_EPOCH,
                                    ),
                                    now: OffsetDateTime::UNIX_EPOCH,
                                    limits: Default::default(),
                                    request_bytes: 0,
                                    in_flight_request_bytes: 0,
                                    readmit: false,
                                    callbacks_without_request_id: false,
                                }),
                            )
                            .unwrap();
                        state = applied(commit(backend, update).await.unwrap());
                    }
                    if reason == 2 {
                        let signal = BasicKernel
                            .apply(
                                LoadedRun::Existing(state.clone()),
                                Command::Signal(tokeira_kernel::SignalRequest {
                                    signal_name: "buffered".into(),
                                    input: Default::default(),
                                    header: None,
                                    links: Vec::new(),
                                    request: tokeira_types::RequestContext::unattributed(
                                        OffsetDateTime::UNIX_EPOCH,
                                    ),
                                    now: OffsetDateTime::UNIX_EPOCH,
                                }),
                            )
                            .unwrap();
                        state = applied(commit(backend, signal).await.unwrap());
                    }
                    if reason == 3 {
                        let transition = BasicKernel
                            .apply(
                                LoadedRun::Existing(state.clone()),
                                Command::StartDeploymentTransition(
                                    tokeira_kernel::StartDeploymentTransitionRequest {
                                        target: tokeira_kernel::VersionTarget::Deployment(
                                            tokeira_kernel::WorkerDeploymentVersionRef {
                                                deployment_name: "workers".into(),
                                                build_id: "next".into(),
                                            },
                                        ),
                                        revision_number: 1,
                                        now: OffsetDateTime::UNIX_EPOCH,
                                    },
                                ),
                            )
                            .unwrap();
                        state = applied(commit(backend, transition).await.unwrap());
                    }
                    let pending = state.pending_workflow_task.as_ref().unwrap();
                    let request = tokeira_kernel::WorkflowTaskCompletedRequest {
                        token: tokeira_types::WorkflowTaskToken {
                            run_key: key,
                            logical_seq: pending.logical_seq,
                            started_event_id: pending.started_event_id.unwrap(),
                            attempt: pending.attempt,
                            shard_epoch: tokeira_types::ShardEpoch::ZERO,
                        },
                        identity: WorkerIdentity("a".into()),
                        client_discards_speculative_with_events: false,
                        sdk_metadata: None,
                        metering_metadata: None,
                        worker_version: Some(tokeira_kernel::WorkflowTaskWorkerVersion {
                            binary_checksum: String::new(),
                            stamp: Some(tokeira_kernel::WorkerVersionStamp {
                                build_id: if stamp == 1 { "assigned" } else { "different" }.into(),
                                use_versioning: true,
                            }),
                        }),
                        versioning_behavior: tokeira_kernel::VersioningBehavior::Unspecified,
                        deployment_version: None,
                        worker_deployment_name: None,
                        sticky: sticky.then(|| tokeira_kernel::StickySpec {
                            legacy_deployment: false,
                            queue: TaskQueueName("sticky".into()),
                            schedule_to_start_timeout: Duration::seconds(5),
                        }),
                        commands: Vec::new(),
                        command_annotations: Default::default(),
                        command_sizes: Vec::new(),
                        heartbeat: Default::default(),
                        force_new_workflow_task: reason == 0,
                        eager_activities: Default::default(),
                        inline_workflow_task: return_new.then(|| {
                            tokeira_kernel::CompletionWorkflowTaskStart {
                                scope: scoped_out.then(|| {
                                    tokeira_kernel::CompletionWorkflowTaskScope {
                                        namespace_id: state.namespace_id,
                                        normal_task_queues: vec![TaskQueueName("forbidden".into())],
                                        deployment: DeploymentId("workers".into()),
                                        build_id: BuildId("assigned".into()),
                                    }
                                }),
                                history_size_bytes: 123,
                                advice_policy: tokeira_kernel::ContinueAsNewAdvicePolicy::V1_31_0,
                            }
                        }),
                        limits: Default::default(),
                        delivered_update_ids: Vec::new(),
                        request: tokeira_types::RequestContext::unattributed(
                            OffsetDateTime::UNIX_EPOCH,
                        ),
                        now: OffsetDateTime::UNIX_EPOCH,
                    };
                    let completed = BasicKernel
                        .apply(
                            LoadedRun::Existing(state.clone()),
                            Command::WorkflowTaskCompleted(request),
                        )
                        .unwrap();
                    prop_assert_eq!(&completed.next_state.build_id, &state.build_id);
                    let should_start = reason != 4
                        && return_new
                        && !scoped_out
                        && reason != 3
                        && (reason == 1 || stamp != 2);
                    let pending = completed.next_state.pending_workflow_task.as_ref();
                    prop_assert_eq!(
                        pending.is_some_and(|task| task.started_event_id.is_some()),
                        should_start
                    );
                    prop_assert_eq!(
                        completed.next_state.transition_seq.0,
                        state.transition_seq.0 + 1
                    );
                    let enqueue_count = completed
                        .dispatch_ops
                        .iter()
                        .filter(|op| {
                            matches!(op, tokeira_kernel::DispatchOp::EnqueueWorkflowTask { .. })
                        })
                        .count();
                    prop_assert_eq!(enqueue_count, usize::from(reason != 4 && !should_start));
                    let starts = completed
                        .history_events
                        .iter()
                        .filter(|event| {
                            matches!(
                                event.kind,
                                tokeira_kernel::HistoryEventKind::WorkflowTaskStarted { .. }
                            )
                        })
                        .count();
                    prop_assert_eq!(starts, usize::from(should_start && reason != 1));
                    let committed = applied(commit(backend, completed.clone()).await.unwrap());
                    prop_assert!(
                        !matches!(
                            commit(backend, completed).await.unwrap(),
                            CommitResult::Applied { .. }
                        ),
                        "duplicate start must not commit"
                    );
                    prop_assert_eq!(
                        backend.row(key).await.unwrap().is_some(),
                        reason != 4 && !should_start
                    );
                    backend
                        .repo()
                        .reconcile_workflow_dispatch_run(ShardId(0), key, WriteFence::Unfenced)
                        .await
                        .unwrap();
                    prop_assert_eq!(
                        backend.row(key).await.unwrap().is_some(),
                        reason != 4 && !should_start
                    );
                    let LoadedRun::Existing(reloaded) = backend.repo().load_run(key).await.unwrap()
                    else {
                        panic!("run");
                    };
                    prop_assert_eq!(reloaded.transition_seq, committed.transition_seq);
                    prop_assert_eq!(
                        reloaded.pending_workflow_task,
                        committed.pending_workflow_task
                    );
                    Ok(())
                }))
            },
        )
        .unwrap();
}

/// Both backends preserve optional heartbeat origins without changing dispatch derivation.
pub(crate) async fn heartbeat_original_schedule_roundtrip(backend: &impl Backend) {
    for original in [
        None,
        Some(OffsetDateTime::from_unix_timestamp(1_700_000_000).unwrap()),
    ] {
        let key = RunKey::new();
        let mut initial = fresh_transition(key);
        initial.next_state.workflow_id.0 = key.0.to_string();
        initial
            .next_state
            .pending_workflow_task
            .as_mut()
            .unwrap()
            .original_scheduled_at = original;
        let state = applied(commit(backend, initial).await.unwrap());
        let LoadedRun::Existing(loaded) = backend.repo().load_run(key).await.unwrap() else {
            panic!("run");
        };
        assert_eq!(
            loaded
                .pending_workflow_task
                .as_ref()
                .unwrap()
                .original_scheduled_at,
            original
        );
        assert_eq!(loaded.pending_workflow_task, state.pending_workflow_task);
        let mut started = state.clone();
        let expected_seq = state.transition_seq;
        started.transition_seq = expected_seq.next();
        let pending = started.pending_workflow_task.as_mut().unwrap();
        pending.started_event_id = Some(state.last_event_id + 1);
        pending.started_at = Some(pending.scheduled_at);
        let transition = Transition {
            expected_seq,
            next_state: started,
            history_events: Default::default(),
            event_principals: Default::default(),
            request_dedupe_ops: Default::default(),
            activity_ops: Default::default(),
            timer_ops: Default::default(),
            dispatch_ops: Default::default(),
            events_numbered_at_close: 0,
            workflow_task_heartbeat_timed_out: false,
            growth_limits: None,
            current_run_seen: None,
        };
        applied(commit(backend, transition).await.unwrap());
        let LoadedRun::Existing(loaded) = backend.repo().load_run(key).await.unwrap() else {
            panic!("run");
        };
        assert_eq!(
            loaded.pending_workflow_task.unwrap().original_scheduled_at,
            original
        );
        assert!(backend.row(key).await.unwrap().is_none());
    }
}
