//! The list of forms against what the copy does with 1.32's bytes.

use std::collections::BTreeSet;

use proptest::prelude::*;
use time::OffsetDateTime;
use tokeira_kernel::{
    self as now, HistoryEvent, HistoryEventKind, NexusOperationCancellationState,
    OperationIncarnation, OperationKey, OperationKind, VersionTarget, VersioningOverride,
};
use tokeira_types::{BuildId, ExecutionStatus, ShardId, WorkflowId};

use super::{
    shape::{drawn, drawn_variant, entropy, full, variants},
    values::*,
};
use crate::{
    codec::{self as now_codec, tests::arb_state},
    previous_release::{
        self as then, codec,
        forms::{self, Effect, Form, Reading},
    },
};

/// An event of this kind with only these fields set.
macro_rules! event_of {
    ($kind:ident { $($field:ident: $value:expr),* $(,)? }) => {{
        let mut kind = empty(|kind| matches!(kind, HistoryEventKind::$kind { .. }));
        let HistoryEventKind::$kind { $($field,)* .. } = &mut kind else {
            unreachable!("asked for this kind")
        };
        $(*$field = $value;)*
        event(kind)
    }};
}

/// What 0.9.1 does with one record of 1.32.
#[derive(Debug)]
pub(super) struct Outcome {
    pub(super) forms: BTreeSet<Form>,
    /// Whether the copy refuses the bytes.
    pub(super) refused: bool,
    /// Whether 0.9.1 derives other operations from a run than 1.32 does.
    other_work: bool,
}

/// The copy refuses exactly what the list says it refuses, and reads anything
/// else as the list says.
fn compare<T: PartialEq + std::fmt::Debug>(
    reading: Reading<T>,
    read: anyhow::Result<T>,
) -> Outcome {
    assert_eq!(
        read.is_err(),
        reading.is_refused(),
        "{:?}: {:?}",
        reading.forms,
        read.err()
    );
    let refused = read.is_err();
    if let Ok(read) = read {
        assert_eq!(Some(read), reading.value, "{:?}", reading.forms);
    }
    Outcome {
        forms: reading.forms,
        refused,
        other_work: false,
    }
}

/// The same for a run, with the work rows that both releases derive from it. A
/// row says to 0.9.1 what waits where: it passes over one that it would not
/// have derived itself.
pub(super) fn check_state(state: &now::WorkflowState) -> Outcome {
    let bytes = now_codec::encode_workflow_state(state).unwrap();
    assert_eq!(
        now_codec::workflow_state_encoded_len(state).unwrap(),
        bytes.len()
    );
    // What 1.32 itself doesn't store is no form.
    let stored = now_codec::decode_workflow_state(run_key(), &bytes).unwrap();
    let reading = forms::of_workflow_state(&stored);
    let sections: BTreeSet<_> = now_codec::workflow_state_sections(&bytes)
        .into_iter()
        .filter(|tag| *tag > codec::WORKFLOW_TASK_ORIGINAL_SCHEDULE_SECTION)
        .collect();
    let listed: BTreeSet<_> = reading
        .forms
        .iter()
        .filter_map(|form| form.state_section())
        .collect();
    assert_eq!(sections, listed);

    let read = codec::decode_workflow_state(run_key(), &bytes);
    let other_work = match &read {
        Ok(read) => compare_work(&stored, read, &reading.forms),
        Err(_) => false,
    };
    Outcome {
        other_work,
        ..compare(reading, read)
    }
}

const HOME: ShardId = ShardId(0);

/// Whether the releases derive other operations from the run. They have to
/// agree on everything else.
fn compare_work(
    state: &now::WorkflowState,
    read: &then::WorkflowState,
    forms: &BTreeSet<Form>,
) -> bool {
    assert_eq!(
        then::derive_workflow_dispatch(read, HOME),
        crate::derive_workflow_dispatch(state, HOME)
    );
    // Neither release derives a row from a state that breaks its rules, such as
    // half a start. Then both must refuse it.
    assert_eq!(
        then::derive_activity_dispatch(read, HOME).map_err(|error| error.to_string()),
        crate::derive_activity_dispatch(state, HOME).map_err(|error| error.to_string())
    );
    let operations = |rows: Result<Vec<_>, crate::RecoveryError>| rows.map_err(|e| e.to_string());
    let theirs = operations(then::derive_operations(read, HOME));
    let ours = operations(crate::derive_operations(state, HOME));
    let (Ok(old), Ok(new)) = (&theirs, &ours) else {
        assert_eq!(theirs, ours);
        return false;
    };
    // Compare multisets after adding only the exact rows missing on each
    // side. This also catches a changed due time or target on a shared row.
    let mut old = old.clone();
    let mut new = new.clone();
    let row =
        |kind, initiating_event, requested_event, attempt, due_at, target| crate::OperationRow {
            incarnation: OperationIncarnation {
                key: OperationKey {
                    source_run: state.run_key,
                    kind,
                    initiating_event,
                },
                requested_event,
                attempt,
            },
            source_home: HOME,
            due_at,
            target,
        };
    if state.is_open() {
        let mut seen = BTreeSet::new();
        for child in state.children.values() {
            if !seen.insert(&child.child_workflow_id) && child.started_event_id.is_none() {
                assert!(forms.contains(&Form::StateYoungerChild));
                old.push(row(
                    OperationKind::ChildStart,
                    child.initiated_event_id,
                    0,
                    0,
                    state.started_at,
                    Some((child.namespace_id, child.child_workflow_id.clone())),
                ));
            }
        }
        for operation in state
            .pending_nexus_operations
            .values()
            .filter(|op| op.delivery_stopped)
        {
            assert!(forms.contains(&Form::StateNexusAttempt));
            let event = operation.scheduled_event_id;
            if !operation.started {
                new.push(row(
                    OperationKind::NexusStart,
                    event,
                    0,
                    operation.attempt,
                    operation.next_attempt_at.unwrap_or(operation.scheduled_at),
                    None,
                ));
            }
            if let Some(cancel) = &operation.cancellation
                && matches!(
                    cancel.state,
                    NexusOperationCancellationState::Scheduled
                        | NexusOperationCancellationState::BackingOff
                )
            {
                new.push(row(
                    OperationKind::NexusCancel,
                    event,
                    cancel.requested_event_id,
                    cancel.attempt,
                    cancel
                        .next_attempt_at
                        .or(cancel.requested_time)
                        .unwrap_or(operation.scheduled_at),
                    None,
                ));
            }
        }
    }
    old.sort_by_key(|row| row.incarnation.key);
    new.sort_by_key(|row| row.incarnation.key);
    assert_eq!(old, new);
    theirs != ours
}

/// The same for a batch, whose sections hold exactly the forms of the list, and
/// what 0.9.1 reads none.
pub(super) fn check_history(events: &[HistoryEvent]) -> Outcome {
    let bytes = now_codec::tests::encoded(events);
    let reading = forms::of_history_events(&events.to_vec());
    let listed: BTreeSet<_> = reading
        .forms
        .iter()
        .filter_map(|form| form.history_section())
        .collect();
    let sections = now_codec::history_batch_sections(&bytes);
    assert_eq!(sections, Vec::from_iter(listed));

    let read = codec::decode_history_events(run_key(), &bytes);
    if let Ok(read) = &read {
        // Written by 0.9.1, the same events are the front of the batch.
        let older = codec::encode_history_events(read).unwrap();
        let exact = reading.forms.contains(&Form::HistoryBinaryMetadata);
        assert!(exact || bytes.starts_with(&older));
        assert!(exact || bytes.len() == older.len() || !sections.is_empty());
        let again = now_codec::decode_history_events(run_key(), &older).unwrap();
        assert_eq!(
            forms::of_history_events(&again).forms,
            BTreeSet::new(),
            "{read:?}"
        );
    }
    compare(reading, read)
}

fn check_namespace(document: &then::NamespaceDocument) -> Outcome {
    let bytes = then::encode_namespace(document).unwrap();
    let namespace = crate::decode_namespace_document(&bytes).unwrap();
    let bytes = crate::encode_namespace_document(&namespace).unwrap();
    compare(forms::of_namespace(), then::decode_namespace(&bytes))
}

pub(super) fn check_projection(context: &crate::ProjectionContext) -> Outcome {
    let bytes = now_codec::encode_projection_context(context).unwrap();
    assert_eq!(
        now_codec::decode_projection_context(&bytes).unwrap(),
        *context
    );
    compare(
        forms::of_projection_context(context),
        then::decode_projection_context(&bytes),
    )
}

pub(super) fn check_memo(memo: &tokeira_types::Memo) -> Outcome {
    let bytes = now_codec::encode_memo(memo).unwrap();
    assert_eq!(now_codec::decode_memo(&bytes).unwrap(), *memo);
    compare(
        forms::of_visibility_memo(memo),
        then::decode_optional_memo(Some(bytes)).map(|memo| memo.expect("a memo")),
    )
}

/// The encoders of these two records come with the `dsql` feature, and with
/// them their forms.
#[cfg(feature = "dsql")]
fn check_deployment(deployment: &crate::StoredWorkerDeployment) -> Outcome {
    let bytes = crate::dsql::codec::encode_worker_deployment(deployment).unwrap();
    let stored = crate::dsql::codec::decode_worker_deployment(&bytes).unwrap();
    compare(
        forms::of_worker_deployment(&stored),
        then::decode_worker_deployment(&bytes),
    )
}

#[cfg(feature = "dsql")]
fn check_controller(controller: &crate::WorkerComputeControllerRecord) -> Outcome {
    let bytes = crate::dsql::codec::encode_worker_compute_controller(controller).unwrap();
    let stored = crate::dsql::codec::decode_worker_compute_controller(&bytes).unwrap();
    compare(
        forms::of_worker_compute_controller(&stored),
        then::decode_worker_compute_controller(&bytes),
    )
}

/// Give every queue of a deployment a route, or the deployment a public token.
fn add_deployment_forms(deployment: &mut crate::StoredWorkerDeployment, routes: bool, token: bool) {
    deployment.queue_routing.clear();
    if routes {
        deployment.queue_routing = deployment
            .versions
            .values()
            .flat_map(|version| version.polled_task_queues.iter().cloned())
            .map(|queue| {
                let route = crate::StoredQueueRouting {
                    revision_number: 3,
                    ..Default::default()
                };
                (queue, route)
            })
            .collect();
    }
    deployment.public_conflict_token = token.then_some(crate::ConflictToken([1; 8]));
}

fn provider_check() -> crate::WorkerComputeProviderCheck {
    crate::WorkerComputeProviderCheck {
        version_create_time: OffsetDateTime::UNIX_EPOCH,
        checked_at: OffsetDateTime::UNIX_EPOCH,
        error_message: "unreachable".into(),
        config_digest: tokeira_types::ConfigurationFingerprint::from_bytes([1; 32]),
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(400))]

    /// 0.9.1 refuses, drops and replaces exactly the listed forms of a state, and
    /// derives the rows of 1.32 from what it reads.
    #[test]
    fn the_list_says_what_0_9_1_reads_from_a_state(
        mut state in prop_oneof![
            (entropy(900), entropy(60)).prop_map(|(shape, sections)| {
                upgraded(&state_then(&shape, &sections))
            }),
            (entropy(900), entropy(60)).prop_map(|(shape, work)| {
                upgraded(&state_with_work_then(&shape, &work))
            }),
            entropy(900).prop_map(|shape| state_now(&shape)),
            arb_state(),
        ],
        forms in entropy(120),
        binary in prop::bool::weighted(0.05),
    ) {
        state.run_key = run_key();
        add_forms(&mut state, &forms);
        if binary {
            state.memo.0.insert("binary".into(), binary_payload());
        }
        check_state(&state);
    }

    // Feature: online-upgrades, Property 5
    // A hidden child and a stopped delivery never excuse differences on other operations.
    #[test]
    fn a_run_with_both_differences_keeps_every_other_row(
        forms in entropy(120),
        attempt in 1_u32..100,
        backoff in any::<bool>(),
    ) {
        let Example::State(mut state) = two_children() else { unreachable!() };
        add_forms(&mut state, &forms);
        for (event, started, stopped) in [(11, false, true), (13, true, true), (15, false, false)] {
            let mut op: now::PendingNexusOperation = plain();
            op.scheduled_event_id = event;
            op.operation_id = format!("op-{event}");
            op.started = started;
            op.delivery_stopped = stopped;
            op.attempt = attempt;
            op.next_attempt_at = backoff.then_some(state.started_at + time::Duration::seconds(7));
            if started {
                op.cancellation = Some(now::NexusOperationCancellation {
                    requested_event_id: 14, attempt,
                    requested_time: Some(state.started_at + time::Duration::seconds(1)),
                    next_attempt_at: op.next_attempt_at,
                    state: if backoff { NexusOperationCancellationState::BackingOff } else { NexusOperationCancellationState::Scheduled },
                    ..plain()
                });
            }
            state.pending_nexus_operations.insert(op.operation_id.clone(), op);
        }
        prop_assert!(check_state(&state).other_work);
    }

    // Feature: online-upgrades, Property 5
    /// The same for a batch of history. 0.9.1 refuses none.
    #[test]
    fn the_list_says_what_0_9_1_reads_from_history(
        from_0_9_1 in any::<bool>(),
        batch in entropy(200),
        // A draw seldom reaches a kind with many fields, so each gets a turn.
        kind in 0..variants::<HistoryEventKind>(),
        fields in entropy(60),
        listed in prop::option::of(prop::sample::select(listed_events())),
    ) {
        let mut events: Vec<HistoryEvent> = if from_0_9_1 {
            let events: Vec<then::HistoryEvent> = drawn(&batch);
            let bytes = codec::encode_history_events(&events).unwrap();
            now_codec::decode_history_events(run_key(), &bytes).unwrap()
        } else {
            drawn(&batch)
        };
        events.push(event(drawn_variant(kind, &fields)));
        events.extend(listed);
        prop_assert!(!check_history(&events).refused);
    }

    /// The same for the records that every node reads.
    #[test]
    fn the_list_says_what_0_9_1_reads_from_shared_records(
        shape in entropy(300),
        binary in any::<bool>(),
    ) {
        check_namespace(&then::NamespaceDocument { version: 1, revision: 1, ..drawn(&shape) });
        let mut context: crate::ProjectionContext = drawn(&shape);
        if binary {
            context.memo.0.insert("binary".into(), binary_payload());
        }
        check_memo(&context.memo);
        check_projection(&context);
    }
}

#[cfg(feature = "dsql")]
proptest! {
    #![proptest_config(ProptestConfig::with_cases(400))]

    /// The same for deployments and controllers.
    #[test]
    fn the_list_says_what_0_9_1_reads_from_deployments_and_controllers(
        shape in entropy(400),
        routes in any::<bool>(),
        token in any::<bool>(),
        binary in any::<bool>(),
        checked in any::<bool>(),
    ) {
        let mut deployment: crate::StoredWorkerDeployment = drawn(&shape);
        add_deployment_forms(&mut deployment, routes, token);
        if binary && let Some(version) = deployment.versions.values_mut().next() {
            version.metadata.entries.insert("binary".into(), binary_payload());
        }
        check_deployment(&deployment);
        let mut controller = crate::WorkerComputeControllerRecord {
            format_version: 1,
            ..drawn(&shape)
        };
        if checked {
            controller.format_version = 2;
            controller.provider_check = Some(provider_check());
        }
        check_controller(&controller);
    }
}

fn event(kind: HistoryEventKind) -> HistoryEvent {
    HistoryEvent {
        event_id: 5,
        happened_at: OffsetDateTime::UNIX_EPOCH,
        kind,
        event_group_markers: Vec::new(),
        user_metadata: None,
    }
}

/// The kind that `matches` names, with nothing in its fields.
fn empty(matches: impl Fn(&HistoryEventKind) -> bool) -> HistoryEventKind {
    (0..variants::<HistoryEventKind>())
        .map(|index| drawn_variant(index, &[]))
        .find(matches)
        .expect("a kind of 1.32")
}

/// A value of 1.32 that holds one form.
enum Example {
    State(Box<now::WorkflowState>),
    History(HistoryEvent),
    Namespace,
    Deployment(Box<crate::StoredWorkerDeployment>),
    Controller(Box<crate::WorkerComputeControllerRecord>),
    Projection(Box<crate::ProjectionContext>),
    Memo(tokeira_types::Memo),
}

fn versioning(
    set: impl FnOnce(&mut now::WorkflowVersioningInfo),
) -> Option<now::WorkflowVersioningInfo> {
    let mut info = now::WorkflowVersioningInfo::default();
    set(&mut info);
    Some(info)
}

pub(super) fn buffered(kind: HistoryEventKind) -> now::BufferedEvent {
    now::BufferedEvent {
        admitted_at: OffsetDateTime::UNIX_EPOCH,
        kind,
        principal: None,
    }
}

/// The plain state with one thing added.
fn state(set: impl FnOnce(&mut now::WorkflowState)) -> Example {
    let mut state = plain_state();
    set(&mut state);
    Example::State(Box::new(state))
}

fn activity(set: impl FnOnce(&mut now::ActivityState)) -> Example {
    let mut activity: now::ActivityState = drawn(&[]);
    activity.activity_id = "activity".into();
    set(&mut activity);
    state(|state| {
        state.activities.insert("activity".into(), activity);
    })
}

fn nexus_operation(set: impl FnOnce(&mut now::PendingNexusOperation)) -> Example {
    let mut operation: now::PendingNexusOperation = drawn(&[]);
    operation.scheduled_event_id = 5;
    set(&mut operation);
    state(|state| {
        state
            .pending_nexus_operations
            .insert("operation".into(), operation);
    })
}

fn waiting_child(override_: VersioningOverride) -> Example {
    state(|state| {
        let outbound = state.outbound.as_mut().expect("written by 0.9.1");
        outbound.child_seeds.insert(7, child_seed(override_));
    })
}

fn two_children() -> Example {
    state(|state| {
        for event in [5, 9] {
            let mut child: now::ChildWorkflowState = drawn(&[]);
            child.child_workflow_id = WorkflowId("c".into());
            child.initiated_event_id = event;
            state.children.insert(event, child);
        }
    })
}

fn options_event(override_: VersioningOverride) -> HistoryEvent {
    event_of!(WorkflowExecutionOptionsUpdated {
        versioning_override: now::FieldChange::Set(override_),
    })
}

fn start_event(set: impl FnOnce(&mut now::WorkflowVersioningInfo)) -> Example {
    Example::History(event_of!(WorkflowExecutionStartedV2 {
        versioning_info: versioning(set),
    }))
}

fn binary_memo() -> tokeira_types::Memo {
    tokeira_types::Memo([("binary".to_owned(), binary_payload())].into())
}

/// The events with a form each. Some of what 1.32 adds, such as a cause by its
/// number, is one choice of very many.
fn listed_events() -> Vec<HistoryEvent> {
    let example = |form: &Form| match example(*form) {
        Example::History(event) => Some(event),
        _ => None,
    };
    Form::ALL.iter().filter_map(example).collect()
}

/// One value for each entry of the list. It holds nothing else that 0.9.1
/// refuses.
fn example(form: Form) -> Example {
    let stamp = now::WorkerVersionStamp {
        build_id: "build".into(),
        use_versioning: true,
    };
    let reported = now::WorkflowTaskFailedCause::Reported(99);
    match form {
        Form::StateInheritedBuild => {
            state(|state| state.inherited_build_id = Some(BuildId("build".into())))
        }
        Form::StateActivityBuild => activity(|activity| {
            activity.worker_versioning.assignment = Some(now::ActivityBuildAssignment::Workflow);
        }),
        Form::StateNexusAttempt => nexus_operation(|operation| operation.delivery_stopped = true),
        Form::StateChildrenAtClose => state(|state| {
            state.status = ExecutionStatus::Completed;
            state.closed_children_for_describe = Some(vec![child_at_close()]);
        }),
        Form::StateYoungerChild => two_children(),
        Form::StateOneTimeOverride => state(|state| {
            state.versioning_info = versioning(|info| info.versioning_override = Some(one_time()));
        }),
        Form::StateUnrecognisedOverride => state(|state| {
            state.versioning_info =
                versioning(|info| info.versioning_override = Some(unrecognised()));
        }),
        Form::StateReportedCause => state(|state| {
            state.last_workflow_task_problem = Some(now::WorkflowTaskProblem::Failed(reported));
        }),
        Form::ChildSeedOneTimeOverride => waiting_child(one_time()),
        Form::ChildSeedUnrecognisedOverride => waiting_child(unrecognised()),
        Form::BufferedOneTimeOverride => {
            state(|state| state.buffered_events = vec![options_update(one_time())])
        }
        Form::BufferedUnrecognisedOverride => {
            state(|state| state.buffered_events = vec![options_update(unrecognised())])
        }
        Form::BufferedNewEvent => state(|state| {
            state.buffered_events =
                vec![buffered(event_of!(ActivityTaskStartedWithVersion {}).kind)];
        }),
        Form::StateBinaryMetadata => state(|state| state.memo = binary_memo()),
        Form::StatePauseIds => activity(|activity| {
            activity.pause_info = Some(drawn(&[]));
            activity.pause_request_id = "pause".into();
        }),
        Form::StateHeldCallbacks => state(|state| {
            state.admitted_updates.insert("update".into());
            state
                .held_update_callbacks
                .insert("update".into(), vec![held("update")]);
        }),
        Form::StateUnversionedTransition => state(|state| {
            state.versioning_info =
                versioning(|info| info.version_transition = Some(VersionTarget::Unversioned));
        }),
        Form::StateTargetRevisions => state(|state| {
            let mut task: now::PendingWorkflowTask = drawn(&[]);
            task.started_event_id = Some(3);
            task.target_revision_number = 5;
            state.pending_workflow_task = Some(task);
        }),
        Form::StateActivityDeployments => activity(|activity| {
            activity.worker_versioning.deployment_seen = true;
            activity.worker_versioning.last_deployment = Some(version("activity"));
        }),
        Form::StateWorkflowTaskBuild => {
            state(|state| state.workflow_task_build = Some(BuildId("build".into())))
        }
        Form::StateRetryExpirations => {
            activity(|activity| activity.kept_retry_expiration = Some(None))
        }
        // As a Go worker schedules an activity on its workflow's own queue.
        Form::StateActivityFollowsRun => {
            activity(|activity| activity.build_id = Some(BuildId(String::new())))
        }
        Form::StateLegacyBuild => state(|state| state.build_id = Some(BuildId("legacy".into()))),

        Form::HistoryEventGroupMarkers => Example::History(HistoryEvent {
            event_group_markers: vec![now::EventGroupMarker::Unset],
            ..event_of!(TimerFired {})
        }),
        Form::HistoryUserMetadata => Example::History(HistoryEvent {
            user_metadata: Some(now::UserMetadata::default()),
            ..event_of!(TimerFired {})
        }),
        Form::HistoryNexusCancelFailure => {
            Example::History(event_of!(NexusOperationCanceledWithFailure {}))
        }
        Form::HistoryCancelReason => Example::History(event_of!(
            RequestCancelExternalWorkflowExecutionInitiatedWithReason {
                reason: "reason".into(),
            }
        )),
        Form::HistoryStartedV3 => Example::History(event_of!(WorkflowExecutionStartedV3 {})),
        Form::HistoryChildOnlyRequest => Example::History(event_of!(
            SignalExternalWorkflowExecutionInitiatedChildOnly {}
        )),
        Form::HistoryChildOverride => {
            Example::History(event_of!(StartChildWorkflowExecutionInitiatedV2 {
                versioning_override: Some(VersioningOverride::AutoUpgrade),
            }))
        }
        Form::HistoryInheritBuild => Example::History(event_of!(WorkflowExecutionContinuedAsNew {
            inherit_build_id: true,
        })),
        Form::HistoryInheritedBuild => Example::History(event_of!(WorkflowExecutionStartedV2 {
            inherited_build_id: Some(BuildId("build".into())),
        })),
        Form::HistorySourceStamp => Example::History(event_of!(WorkflowExecutionStartedV2 {
            source_version_stamp: Some(stamp),
        })),
        Form::HistoryActivityWorkerVersion => {
            Example::History(event_of!(ActivityTaskStartedWithVersion {}))
        }
        Form::HistoryScheduledOnRunBuild => Example::History(event_of!(ActivityTaskScheduled {
            use_workflow_build_id: true,
        })),
        Form::HistoryTaskStartDetails => Example::History(event_of!(WorkflowTaskStarted {
            target_revision_number: 3,
        })),
        Form::HistoryStartRevisions => start_event(|info| info.last_notified_revision = 3),
        Form::HistoryZeroLimit => {
            Example::History(event_of!(StartChildWorkflowExecutionInitiatedV2 {
                workflow_run_timeout: Some(time::Duration::ZERO),
            }))
        }
        Form::HistoryEmptyUpdateOutcome => {
            Example::History(event_of!(WorkflowExecutionUpdateCompletedV2 {
                outcome: now::UpdateEventOutcome::Empty,
            }))
        }
        Form::HistoryUpdateAccepted => {
            Example::History(event_of!(WorkflowExecutionUpdateAcceptedV2 {}))
        }
        Form::HistoryUpdateAdmitted => {
            Example::History(event_of!(WorkflowExecutionUpdateAdmittedV2 {}))
        }
        Form::HistoryUpdateCompleted => {
            Example::History(event_of!(WorkflowExecutionUpdateCompletedV3 {}))
        }
        Form::HistoryUpdateCallbacks => {
            Example::History(event_of!(WorkflowUpdateCallbacksAttached {}))
        }
        Form::HistoryOptionsOneTimeOverride => Example::History(options_event(one_time())),
        Form::HistoryOptionsUnrecognisedOverride => Example::History(options_event(unrecognised())),
        Form::HistoryStartOneTimeOverride => {
            start_event(|info| info.versioning_override = Some(one_time()))
        }
        Form::HistoryStartUnrecognisedOverride => {
            start_event(|info| info.versioning_override = Some(unrecognised()))
        }
        Form::HistoryReportedCause => Example::History(event_of!(WorkflowTaskFailed {
            failure_cause: reported,
        })),
        Form::HistoryBinaryMetadata => Example::History(event_of!(MarkerRecorded {
            failure: Some(binary_payload()),
        })),

        Form::NamespaceVersion2 => Example::Namespace,
        Form::DeploymentQueueRouting => deployment(|deployment| {
            let mut version: crate::StoredVersion = drawn(&[]);
            version.polled_task_queues = [drawn(&[])].into();
            deployment.versions = [(version.build_id.clone(), version)].into();
            add_deployment_forms(deployment, true, false);
        }),
        Form::DeploymentPublicToken => {
            deployment(|deployment| add_deployment_forms(deployment, false, true))
        }
        Form::DeploymentBinaryMetadata => deployment(|deployment| {
            let mut version: crate::StoredVersion = drawn(&[]);
            version.metadata.entries = binary_memo().0;
            deployment.versions = [(version.build_id.clone(), version)].into();
        }),
        Form::ControllerProviderCheck => {
            Example::Controller(Box::new(crate::WorkerComputeControllerRecord {
                format_version: 2,
                provider_check: Some(provider_check()),
                ..drawn(&[])
            }))
        }
        Form::ProjectionBinaryMetadata => Example::Projection(Box::new(crate::ProjectionContext {
            memo: binary_memo(),
            ..drawn(&[])
        })),
        Form::VisibilityBinaryMetadata => Example::Memo(binary_memo()),
    }
}

fn deployment(set: impl FnOnce(&mut crate::StoredWorkerDeployment)) -> Example {
    let mut deployment = drawn(&[]);
    set(&mut deployment);
    Example::Deployment(Box::new(deployment))
}

/// A child's start with a limit of zero has a form in a batch of history only. A
/// state would hold the same event with its zeros.
#[test]
fn only_history_leaves_out_a_zero_limit() {
    let zero = Some(time::Duration::ZERO);
    let start = event_of!(StartChildWorkflowExecutionInitiated {
        workflow_execution_timeout: zero,
        workflow_run_timeout: zero,
    });
    let mut state = plain_state();
    state.buffered_events = vec![buffered(start.kind.clone())];
    assert_eq!(check_state(&state).forms, BTreeSet::new());
    assert_eq!(
        check_history(&[start]).forms,
        BTreeSet::from([Form::HistoryZeroLimit])
    );
}

/// Each entry has a value that 1.32 still writes, and that 0.9.1 still can't
/// take, for this reason and no other.
#[test]
fn every_listed_form_is_still_new() {
    assert_eq!(check_state(&plain_state()).forms.len(), 0);
    for &form in Form::ALL {
        let hidden = form.effect() != Effect::Refuses;
        let outcome = match example(form) {
            Example::State(state) if hidden => {
                // What 0.9.1 reads has nothing in it that 0.9.1 didn't have.
                let bytes = now_codec::encode_workflow_state(&state).unwrap();
                let read = codec::decode_workflow_state(run_key(), &bytes).unwrap();
                assert_eq!(forms::of_workflow_state(&upgraded(&read)).forms.len(), 0);
                check_state(&state)
            }
            Example::State(state) => check_state(&state),
            Example::History(event) => check_history(&[event]),
            Example::Namespace => check_namespace(&then::NamespaceDocument {
                version: 1,
                ..full(0)
            }),
            Example::Projection(context) => check_projection(&context),
            Example::Memo(memo) => check_memo(&memo),
            #[cfg(feature = "dsql")]
            Example::Deployment(deployment) => check_deployment(&deployment),
            #[cfg(feature = "dsql")]
            Example::Controller(controller) => check_controller(&controller),
            // Without their encoders only the list itself is left to check.
            #[cfg(not(feature = "dsql"))]
            Example::Deployment(deployment) => {
                assert_eq!(
                    forms::of_worker_deployment(&deployment).forms,
                    [form].into()
                );
                continue;
            }
            #[cfg(not(feature = "dsql"))]
            Example::Controller(controller) => {
                assert_eq!(
                    forms::of_worker_compute_controller(&controller).forms,
                    [form].into()
                );
                continue;
            }
        };
        assert_eq!(
            outcome.refused,
            form.effect() == Effect::Refuses,
            "{form:?}"
        );
        assert_eq!(
            outcome.other_work,
            matches!(form, Form::StateYoungerChild | Form::StateNexusAttempt),
            "{form:?}"
        );
        let mut expected = BTreeSet::from([form]);
        if form == Form::StateActivityDeployments {
            // The deployment lies beside the mark that there was one.
            expected.insert(Form::StateActivityBuild);
        }
        let found: BTreeSet<_> = outcome
            .forms
            .into_iter()
            .filter(|other| hidden || other.effect() == Effect::Refuses)
            .collect();
        assert_eq!(found, expected);
    }
}
