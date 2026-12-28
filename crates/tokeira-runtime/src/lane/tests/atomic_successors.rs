//! Successor preparation preserves lineage and fails before publication.

use super::*;
use crate::successor::{
    SuccessorCause, SuccessorPlan, SuccessorStartedEvent, SuccessorTiming, build_successor_start,
};
use tokeira_kernel::{HistoryEventKind, RetryState};
use tokeira_types::{Payload, RetryPolicy};

fn closing(state: &WorkflowState, kind: u8) -> Transition {
    let mut transition = ContinueAsNewKernel::continued_as_new()
        .apply(LoadedRun::Existing(state.clone()), sample_command("close"))
        .unwrap();
    let HistoryEventKind::WorkflowExecutionContinuedAsNew { new_run_id, .. } =
        transition.history_events[0].kind
    else {
        unreachable!()
    };
    let event = match kind {
        1 => HistoryEventKind::WorkflowExecutionFailed {
            attempt: state.attempt,
            workflow_task_completed_event_id: 0,
            failure: Payload::new(b"failure"),
            retry_state: RetryState::InProgress,
            new_execution_run_id: Some(new_run_id),
        },
        2 => HistoryEventKind::WorkflowExecutionCompleted {
            workflow_task_completed_event_id: 0,
            result: Payloads(vec![Payload::new(b"result")]),
            new_execution_run_id: Some(new_run_id),
        },
        3 | 4 => HistoryEventKind::WorkflowExecutionTimedOut {
            timeout_type: tokeira_kernel::WorkflowTimeoutType::RunTimeout,
            retry_state: RetryState::InProgress,
            new_execution_run_id: Some(new_run_id),
        },
        _ => return transition,
    };
    transition.next_state.status = match kind {
        1 => ExecutionStatus::Failed,
        2 => ExecutionStatus::Completed,
        _ => ExecutionStatus::TimedOut,
    };
    transition.next_state.close_failure = (kind == 1).then(|| Payload::new(b"failure"));
    transition.next_state.close_result =
        (kind == 2).then(|| Payloads(vec![Payload::new(b"result")]));
    transition.history_events[0].kind = event;
    transition
}

fn plan(
    state: &WorkflowState,
    kind: u8,
    input: Payloads,
    version: Option<WorkflowVersioningInfo>,
    now: OffsetDateTime,
) -> Option<SuccessorPlan> {
    let started = Box::new(SuccessorStartedEvent {
        workflow_execution_timeout: state.workflow_execution_timeout,
        workflow_run_timeout: state.workflow_run_timeout,
        input,
        versioning_info: version,
        cron_schedule: Some("* * * * *".into()),
        last_completion_result: state.last_completion_result.clone(),
        ..Default::default()
    });
    let cause = if kind >= 3 {
        SuccessorCause::RunTimeout
    } else {
        SuccessorCause::WorkflowTask
    };
    let timing = SuccessorTiming {
        now,
        backoff: Duration::seconds(2),
    };
    Some(match kind {
        0 => SuccessorPlan::ContinueAsNew {
            links: Vec::new(),
            recorded_expiration: None,
            zero_execution_timeout: false,
        },
        1 | 3 => SuccessorPlan::Retry {
            started,
            timing,
            cause,
        },
        _ => SuccessorPlan::Cron {
            started,
            timing,
            cause,
        },
    })
}

fn policy() -> RetryPolicy {
    RetryPolicy {
        initial_interval: Duration::seconds(2),
        backoff_coefficient: 2.0,
        maximum_interval: Some(Duration::seconds(30)),
        maximum_attempts: 8,
        non_retryable_error_types: Vec::new(),
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(100))]

    // Feature: v132-worker-deployments, Property 17
    // Successor selection depends on the close path and replay restores exactly that selection.
    #[test]
    fn legacy_build_selection_survives_rebuild(
        kind in 0u8..5, requested in any::<bool>(), opted_in in any::<bool>(),
        assigned in any::<bool>(), originally_inherited in any::<bool>(), modern in any::<bool>()
    ) {
        let now = OffsetDateTime::UNIX_EPOCH + Duration::seconds(20);
        let mut state = sample_state(RunKey::new());
        state.started_at = now;
        state.retry_policy = Some(policy());
        state.build_id = assigned.then(|| tokeira_types::BuildId("latest".into()));
        let stamp = tokeira_kernel::WorkerVersionStamp { build_id: "source".into(), use_versioning: opted_in };
        state.versioning_info = Some(WorkflowVersioningInfo {
            behavior: if modern { VersioningBehavior::AutoUpgrade } else { VersioningBehavior::Unspecified },
            most_recent_worker_version_stamp: Some(stamp.clone()),
            ..Default::default()
        });
        let mut transition = closing(&state, kind);
        if let HistoryEventKind::WorkflowExecutionContinuedAsNew { inherit_build_id, .. } = &mut transition.history_events[0].kind {
            *inherit_build_id = requested;
        }
        let mut plan = plan(&state, kind, Payloads::default(), None, now).unwrap();
        if let SuccessorPlan::Retry { started, .. } | SuccessorPlan::Cron { started, .. } = &mut plan {
            started.inherited_build_id = originally_inherited.then(|| tokeira_types::BuildId("original".into()));
        }
        let start = build_successor_start(&transition, Some(&plan), now).unwrap().unwrap();
        let context = tokeira_kernel::ReplayContext {
            run_key: start.run_key, namespace_id: start.namespace_id, workflow_id: start.workflow_id.clone(),
            run_id: start.run_id, deployment: None, build_id: Some(tokeira_types::BuildId("later".into())),
            parent_run_key: None, parent_workflow_id: None, first_run_started_at: start.first_run_started_at,
        };
        let applied = tokeira_kernel::BasicKernel.apply(LoadedRun::Absent, Command::Start(start)).unwrap();
        let event = &applied.history_events[0].kind;
        let expected_id = if kind == 0 {
            (requested && !modern && assigned).then_some("latest")
        } else {
            originally_inherited.then_some("original")
        };
        let expected_stamp = (opted_in && !modern && !assigned && (matches!(kind, 1 | 3) || (kind == 0 && requested))).then_some(&stamp);
        prop_assert_eq!(event.inherited_build_id().map(|id| id.0.as_str()), expected_id);
        prop_assert_eq!(event.source_version_stamp(), expected_stamp);
        let read = crate::successor::started_event_inputs(&applied.history_events[0]).unwrap();
        prop_assert_eq!(read.inherited_build_id.as_ref(), event.inherited_build_id());
        let replayed = tokeira_kernel::BasicKernel.replay_history_prefix(context, &applied.history_events).unwrap();
        for run in [&applied.next_state, &replayed] {
            prop_assert_eq!(run.assigned_build_id(), event.inherited_build_id());
            prop_assert_eq!(run.inherited_build_id.as_ref(), event.inherited_build_id());
            prop_assert_eq!(run.versioning_info.as_ref().and_then(|info| info.most_recent_worker_version_stamp.as_ref()), expected_stamp);
            let directive = crate::WorkflowOfferDirective::from_state(run);
            prop_assert_eq!(directive.assigned_build_id.as_ref().map(|id| id.0.as_str()), expected_id.or(expected_stamp.map(|_| "source")));
        }
    }

    // Feature: outbound-dispatch-recovery, Property 17: Unaffected semantics and pure transitions are preserved.
    #[test]
    fn recovery_metadata_preserves_successor_clocks_payloads_and_deadlines(kind in 1u8..5, delta in 1i64..5000, bytes in prop::collection::vec(any::<u8>(), 0..128)) {
        let mut state = sample_state(RunKey::new());
        state.started_at = OffsetDateTime::UNIX_EPOCH + Duration::seconds(20);
        state.first_run_started_at = Some(state.started_at - Duration::seconds(10));
        state.workflow_execution_timeout = Some(Duration::hours(2));
        state.workflow_run_timeout = Some(Duration::minutes(5));
        state.retry_policy = Some(policy());
        state.memo = Memo([("mutable".into(), Payload::new("different"))].into());
        let evaluation = state.started_at + Duration::seconds(60);
        let created = evaluation + Duration::milliseconds(delta);
        let payload = Payloads(vec![Payload::new(bytes.clone())]);
        let header = Some(tokeira_types::Headers([("accepted".into(), Payload::new(bytes.clone()))].into()));
        let memo = Memo([("accepted".into(), Payload::new(bytes))].into());
        let search = SearchAttributes([("field".into(), tokeira_types::SearchAttrValue::Int(13))].into());
        let mut plan = plan(&state, kind, payload.clone(), None, evaluation).unwrap();
        match &mut plan {
            SuccessorPlan::Retry { started, .. } | SuccessorPlan::Cron { started, .. } => {
                started.header = header.clone(); started.memo = memo.clone(); started.search_attributes = search.clone();
            }
            _ => unreachable!(),
        }
        let transition = closing(&state, kind);
        let start = build_successor_start(&transition, Some(&plan), created).unwrap().unwrap();
        let mut unrelated_metadata = transition.clone();
        unrelated_metadata.next_state.outbound.as_mut().unwrap().reset_request_id = Some(tokeira_types::RequestId("unrelated-recovery-metadata".into()));
        prop_assert_eq!(build_successor_start(&unrelated_metadata, Some(&plan), created).unwrap(), Some(start.clone()));
        prop_assert_eq!(&start.input, &payload); prop_assert_eq!(&start.header, &header);
        prop_assert_eq!(&start.memo, &memo); prop_assert_eq!(&start.search_attributes, &search);
        prop_assert_eq!(start.now, created); prop_assert_eq!(start.request.received_at, created);
        prop_assert_eq!(start.workflow_start_delay, Some(Duration::seconds(2)));
        prop_assert_eq!(start.first_run_started_at, state.first_run_started_at);
        prop_assert_eq!(start.workflow_execution_timeout, state.workflow_execution_timeout);
        prop_assert_eq!(start.workflow_run_timeout, state.workflow_run_timeout);
        prop_assert_eq!(start.workflow_task_timeout, state.workflow_task_timeout);
        let expected = tokeira_kernel::BasicKernel.apply(LoadedRun::Absent, Command::Start(start.clone())).unwrap();
        prop_assert_eq!(&expected, &tokeira_kernel::BasicKernel.apply(LoadedRun::Absent, Command::Start(start)).unwrap());
        prop_assert_eq!(expected.next_state.started_at, created);
        prop_assert_eq!(expected.next_state.workflow_start_delay, Some(Duration::seconds(2)));
    }

    // Feature: successor-semantics, Property 5: corrected starts keep their identity and fields across OCC and fallback.
    #[test]
    fn corrected_start_retains_commit_safety(kind in 0u8..5, conflicts in 0usize..4, outcome in 0u8..4, bytes in prop::collection::vec(any::<u8>(), 0..48)) {
        Runtime::new().unwrap().block_on(async {
            let mut state = sample_state(RunKey::new());
            state.started_at = OffsetDateTime::UNIX_EPOCH + Duration::seconds(20);
            state.workflow_execution_timeout = Some(Duration::minutes(30));
            state.retry_policy = Some(policy());
            let transition = closing(&state, kind);
            let kernel = FrozenClose(transition.clone());
            let mut plan = plan(&state, kind, Payloads(vec![Payload::new(bytes.clone())]), None, state.started_at);
            let header = Some(tokeira_types::Headers([("original".into(), Payload::new(bytes.clone()))].into()));
            let links = vec![tokeira_kernel::Link::BatchJob { job_id: format!("job-{bytes:?}") }];
            match plan.as_mut().unwrap() {
                SuccessorPlan::Retry { started, .. } | SuccessorPlan::Cron { started, .. } => {
                    started.header = header.clone(); started.links = links.clone();
                    started.memo = Memo([("memo".into(), Payload::new(bytes))].into());
                    started.search_attributes = SearchAttributes([("key".into(), tokeira_types::SearchAttrValue::Int(7))].into());
                }
                SuccessorPlan::ContinueAsNew { links: original, .. } => *original = links.clone(),
                SuccessorPlan::RefusedContinueAsNew(_) => unreachable!("fixture only builds accepted successors"),
            }
            let repo = MockRepo::new(LoadedRun::Existing(state.clone()), vec![CommitBehavior::Applied]);
            repo.state.lock().await.pair_behaviors = std::iter::repeat_n(PairBehavior::Conflict, conflicts).chain([match outcome { 0 => PairBehavior::Applied, 1 => PairBehavior::SizeRefused, 2 => PairBehavior::Duplicate, _ => PairBehavior::Error }]).collect();
            let mut effect = None;
            let result = handle_message_with_successor(&kernel, &repo, &test_shard_owner(), &UpdateRegistry::new(), state.run_key, sample_command("close"), plan.as_ref(), None, None, None, None, &mut effect, 5, &mut LaneCache::new(&LaneConfig::default()), &mut None, &SystemClock).await;
            let recorded = repo.state.lock().await;
            prop_assert_eq!(recorded.pairs.len(), conflicts + 1);
            let first = &recorded.pairs[0].1;
            for (_, successor) in &recorded.pairs { prop_assert_eq!(successor, first); }
            let inputs = crate::successor::started_event_inputs(&first.history_events[0]).unwrap();
            prop_assert_eq!(inputs.links, links);
            if kind != 0 { prop_assert_eq!(inputs.header, header); }
            match outcome {
                0 => {
                    prop_assert!(matches!(result, Ok((CommitResult::Applied { .. }, ..))), "applied close");
                    let Some(SuccessorEffect::Committed(actual)) = effect else { panic!("pair effects") };
                    prop_assert_eq!(actual.state, first.next_state.clone());
                    prop_assert_eq!(recorded.commit_calls, 0);
                }
                1 => {
                    prop_assert!(matches!(result, Ok((CommitResult::Applied { .. }, ..))), "applied close");
                    prop_assert!(effect.is_none());
                    let start = recorded.fallbacks.first().expect("persisted fallback start").clone();
                    let fallback = tokeira_kernel::BasicKernel.apply(LoadedRun::Absent, Command::Start(start)).unwrap();
                    prop_assert_eq!(&fallback.next_state, &first.next_state);
                    prop_assert_eq!(&fallback.history_events, &first.history_events);
                    prop_assert_eq!(&fallback.timer_ops, &first.timer_ops);
                    prop_assert_eq!(&fallback.dispatch_ops, &first.dispatch_ops);
                    prop_assert_eq!(recorded.commit_calls, 1);
                }
                _ => {
                    prop_assert!(if outcome == 2 { matches!(result, Ok((CommitResult::Duplicate, ..))) } else { result.is_err() }, "duplicate or rejected pair");
                    prop_assert!(effect.is_none());
                    prop_assert_eq!(&recorded.loaded, &LoadedRun::Existing(state));
                    prop_assert_eq!(recorded.commit_calls, 0);
                }
            }
            Ok(())
        })?;
    }
    // Feature: atomic-successors, Property 3: identity, lineage and versioning remain unchanged.
    #[test]
    fn successor_preserves_identity_and_lineage(kind in 0u8..5, attempt in 1u32..7, bytes in prop::collection::vec(any::<u8>(), 0..128), child in any::<bool>(), versioned in any::<bool>()) {
        let mut state = sample_state(RunKey::new());
        let now = OffsetDateTime::UNIX_EPOCH + Duration::seconds(20);
        state.started_at = now;
        state.retry_policy = Some(policy()); state.attempt = attempt;
        state.last_completion_result = Some(Payloads(vec![Payload::new(bytes.clone())]));
        state.first_execution_run_id = Some(RunId::new()); state.first_run_started_at = Some(now - Duration::hours(1));
        if child { state.parent_run_key = Some(RunKey::new()); state.parent_run_id = Some(RunId::new()); state.parent_workflow_id = Some(WorkflowId("parent".into())); state.root_run_id = Some(RunId::new()); }
        let version = versioned.then(|| WorkflowVersioningInfo { behavior: VersioningBehavior::Pinned, deployment_version: Some(WorkerDeploymentVersionRef { deployment_name: "deployment".into(), build_id: "v1".into() }), ..Default::default() });
        state.versioning_info = version.clone();
        let input = Payloads(vec![Payload::new(bytes)]);
        let transition = closing(&state, kind);
        let plan = plan(&state, kind, input.clone(), version.clone(), now);
        let actual = build_successor_start(&transition, plan.as_ref(), now).unwrap().unwrap();
        prop_assert_eq!(actual.namespace_id, state.namespace_id);
        prop_assert_eq!(&actual.workflow_id, &state.workflow_id);
        prop_assert_eq!(actual.continued_execution_run_id, Some(state.run_id));
        prop_assert_eq!(actual.first_execution_run_id, state.first_execution_run_id);
        prop_assert_eq!(actual.first_run_started_at, state.first_run_started_at);
        prop_assert_eq!(actual.parent_run_key, state.parent_run_key);
        prop_assert_eq!(actual.parent_run_id, state.parent_run_id);
        prop_assert_eq!(actual.root_run_id, state.root_run_id);
        prop_assert_eq!(actual.attempt, if kind == 1 || kind == 3 { attempt + 1 } else { 1 });
        if kind == 0 {
            let expected = crate::successor::legacy_tests::continue_as_new_start(&transition.next_state, &transition.history_events, now).unwrap();
            prop_assert_eq!(actual, expected);
        } else {
            prop_assert_eq!(actual.input, input);
            prop_assert_eq!(actual.retry_policy, state.retry_policy);
            prop_assert_eq!(actual.now, now);
            prop_assert_eq!(actual.request.received_at, now);
            prop_assert_eq!(actual.cron_schedule.as_deref(), Some("* * * * *"));
            prop_assert_eq!(actual.inherited_versioning_info, if kind == 1 || kind == 3 { version } else { None });
        }
    }

    // Feature: atomic-successors, Property 5: A rejected successor fails the close.
    #[test]
    fn rejected_successor_leaves_close_uncommitted(kind in 0u8..5, attempt in 1u32..7) {
        Runtime::new().unwrap().block_on(async {
            let mut state = sample_state(RunKey::new()); state.retry_policy = Some(policy()); state.attempt = attempt;
            let run_key = state.run_key;
            let repo = MockRepo::new(LoadedRun::Existing(state.clone()), vec![CommitBehavior::Applied]);
            let kernel = RejectSuccessor { kind };
            let plan = plan(&state, kind, Payloads::default(), None, state.started_at);
            let result = Box::pin(handle_message_with_successor(&kernel, &repo, &test_shard_owner(), &UpdateRegistry::new(), run_key, sample_command("close"), plan.as_ref(), None, None, None, None, &mut None, 5, &mut LaneCache::new(&LaneConfig::default()), &mut None, &SystemClock)).await;
            prop_assert!(result.is_err(), "a rejected successor must fail the close command");
            let (_, commits, loaded) = repo.snapshot().await;
            prop_assert_eq!(commits, 0);
            prop_assert_eq!(loaded, LoadedRun::Existing(state));
            Ok(())
        })?;
    }
}

/// 0.9.1 stored no first run for a child, nor for a run that it reset from one. The next run
/// is its own original run, so if it doesn't name the chain's first run, no row does.
#[test]
fn the_run_after_a_reset_child_names_the_first_run_of_its_chain() {
    let mut state = sample_state(RunKey::new());
    state.retry_policy = Some(policy());
    let first = RunId::new();
    for (stored, original, expected) in [
        (Some(first), Some(state.run_id), first),
        (Some(first), Some(RunId::new()), first),
        (None, Some(first), first),
        (None, Some(state.run_id), state.run_id),
        (None, None, state.run_id),
    ] {
        state.first_execution_run_id = stored;
        state.original_execution_run_id = original;
        for kind in 0..5 {
            let plan = plan(&state, kind, Payloads::default(), None, state.started_at);
            let start =
                build_successor_start(&closing(&state, kind), plan.as_ref(), state.started_at)
                    .unwrap()
                    .unwrap();
            assert_eq!(start.first_execution_run_id, Some(expected), "kind {kind}");
            assert_eq!(start.original_execution_run_id, None, "kind {kind}");
        }
    }
}

struct FrozenClose(Transition);
impl Kernel for FrozenClose {
    fn apply(&self, loaded: LoadedRun, command: Command) -> Result<Transition, Reject> {
        if matches!(command, Command::Start(_)) {
            tokeira_kernel::BasicKernel.apply(loaded, command)
        } else {
            Ok(self.0.clone())
        }
    }
}

struct RejectSuccessor {
    kind: u8,
}

#[tokio::test]
async fn rejected_replacement_leaves_incumbent_uncommitted() {
    let state = sample_state(RunKey::new());
    let repo = MockRepo::new(
        LoadedRun::Existing(state.clone()),
        vec![CommitBehavior::Applied],
    );
    let transition = closing(&state, 0);
    let plan = plan(&state, 0, Payloads::default(), None, state.started_at);
    let start = build_successor_start(&transition, plan.as_ref(), state.started_at)
        .unwrap()
        .unwrap();
    let result = handle_message_with_replacement(
        &RejectSuccessor { kind: 0 },
        &repo,
        &test_shard_owner(),
        &UpdateRegistry::new(),
        state.run_key,
        sample_command("close"),
        None,
        Some(&Command::Start(start)),
        None,
        None,
        None,
        None,
        &mut None,
        5,
        &mut LaneCache::new(&LaneConfig::default()),
        &mut None,
        &SystemClock,
        None,
    )
    .await;
    assert!(result.is_err());
    let (_, commits, loaded) = repo.snapshot().await;
    assert_eq!(commits, 0);
    assert_eq!(loaded, LoadedRun::Existing(state));
}
impl Kernel for RejectSuccessor {
    fn apply(&self, loaded: LoadedRun, command: Command) -> Result<Transition, Reject> {
        if matches!(command, Command::Start(_)) {
            assert_eq!(loaded, LoadedRun::Absent);
            return Err(Reject::WorkflowPaused);
        }
        let LoadedRun::Existing(state) = loaded else {
            panic!("close needs a run")
        };
        Ok(closing(&state, self.kind))
    }
}
