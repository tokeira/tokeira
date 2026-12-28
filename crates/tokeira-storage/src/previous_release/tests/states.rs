//! What 0.9.1 finds in the runs that 1.32 writes, one kind of value at a time.

use proptest::prelude::*;
use time::OffsetDateTime;
use tokeira_kernel::{
    self as now, OfferedBuild,
    VersioningBehavior::{self, AutoUpgrade, Pinned, Unspecified},
};
use tokeira_types::{BuildId, DeploymentId, ExecutionStatus, RequestId, ShardId, WorkflowId};

use super::{
    listed::{check_memo, check_projection, check_state},
    shape::{drawn_variant, entropy, variants},
    values::*,
};
use crate::{
    codec::{self as now_codec, tests::scheduled_builds},
    previous_release::{self as then, codec},
};

/// What 0.9.1 reads from the bytes of a run. 1.32 reads the same bytes back
/// as it wrote them.
fn read_by_0_9_1(state: &now::WorkflowState) -> then::WorkflowState {
    let bytes = now_codec::encode_workflow_state(state).unwrap();
    assert_eq!(
        now_codec::workflow_state_envelope(&bytes),
        codec::WORKFLOW_STATE_ENVELOPE_VERSION
    );
    assert_eq!(
        now_codec::decode_workflow_state(run_key(), &bytes).unwrap(),
        *state
    );
    codec::decode_workflow_state(run_key(), &bytes).unwrap()
}

fn run_with(set: impl FnOnce(&mut now::WorkflowState)) -> now::WorkflowState {
    let mut state = plain_state();
    set(&mut state);
    state
}

fn waiting_activity(build: Option<&str>) -> now::ActivityState {
    now::ActivityState {
        activity_id: "activity".into(),
        schedule_event_id: 5,
        attempt: 1,
        current_attempt_scheduled_at: Some(OffsetDateTime::UNIX_EPOCH),
        build_id: build.map(|id| BuildId(id.into())),
        ..plain()
    }
}

fn two_children() -> now::WorkflowState {
    let child = |event| now::ChildWorkflowState {
        child_workflow_id: WorkflowId("c".into()),
        initiated_event_id: event,
        ..plain()
    };
    run_with(|state| state.children = [(5, child(5)), (9, child(9))].into())
}

fn pinned_then(build: &str) -> then::VersioningOverride {
    then::VersioningOverride::Pinned {
        version: then::WorkerDeploymentVersionRef {
            deployment_name: "deployment".into(),
            build_id: build.into(),
        },
    }
}

#[test]
fn a_closed_run_is_readable_by_the_previous_release() {
    let read = read_by_0_9_1(&run_with(|state| {
        state.status = ExecutionStatus::Completed;
        state.closed_children_for_describe = Some(vec![child_at_close()]);
    }));
    assert_eq!(read.status, then::ExecutionStatus::Completed);
    assert!(read.children.is_empty());
}

#[test]
fn builds_and_stopped_deliveries_keep_tkw4() {
    read_by_0_9_1(&run_with(|state| {
        state.inherited_build_id = Some(BuildId("parent".into()));
    }));
    let read = read_by_0_9_1(&run_with(|state| {
        let mut activity = waiting_activity(Some("own"));
        activity.worker_versioning.assignment = Some(now::ActivityBuildAssignment::Workflow);
        state.activities.insert("activity".into(), activity);
    }));
    assert_eq!(read.activities.len(), 1);
    let read = read_by_0_9_1(&run_with(|state| {
        let operation = now::PendingNexusOperation {
            scheduled_event_id: 5,
            delivery_stopped: true,
            last_attempt_complete_time: Some(OffsetDateTime::UNIX_EPOCH),
            ..plain()
        };
        state
            .pending_nexus_operations
            .insert("operation".into(), operation);
    }));
    assert_eq!(read.pending_nexus_operations.len(), 1);
}

// With the younger one 0.9.1 would take the result of the older for one that
// nobody waits for, and drop it.
#[test]
fn the_oldest_child_stays_visible_to_the_previous_release() {
    let read = read_by_0_9_1(&two_children());
    let events: Vec<_> = read
        .children
        .iter()
        .map(|(id, child)| (id.0.as_str(), child.initiated_event_id))
        .collect();
    assert_eq!(events, [("c", 5)]);
}

/// The override that 0.9.1 finds on a run that is on this version.
fn override_then(
    value: now::VersioningOverride,
    on: Option<&str>,
) -> Option<then::VersioningOverride> {
    let read = read_by_0_9_1(&run_with(|state| {
        state.versioning_info = Some(now::WorkflowVersioningInfo {
            deployment_version: on.map(version),
            versioning_override: Some(value),
            ..Default::default()
        });
    }));
    read.versioning_info.unwrap().versioning_override
}

#[test]
fn a_one_time_override_reads_as_pinned() {
    for on in [None, Some("run")] {
        assert_eq!(override_then(one_time(), on), Some(pinned_then("one-time")));
    }
}

#[test]
fn an_unrecognised_pin_reads_as_the_runs_own_version() {
    assert_eq!(
        override_then(unrecognised(), Some("run")),
        Some(pinned_then("run"))
    );
    assert_eq!(override_then(unrecognised(), None), None);
}

// Only the run's owner reads these, but a value that 0.9.1 doesn't know would
// make the whole run unreadable.
#[test]
fn an_override_that_is_held_back_reads_in_the_same_way() {
    for (on, value, expected) in [
        (
            None,
            one_time(),
            then::FieldChange::Set(pinned_then("one-time")),
        ),
        (
            Some("run"),
            unrecognised(),
            then::FieldChange::Set(pinned_then("run")),
        ),
        (None, unrecognised(), then::FieldChange::Clear),
    ] {
        let read = read_by_0_9_1(&run_with(|state| {
            state.versioning_info = Some(now::WorkflowVersioningInfo {
                deployment_version: on.map(version),
                ..Default::default()
            });
            state.buffered_events = vec![options_update(value)];
        }));
        let [event] = &read.buffered_events[..] else {
            panic!("one event")
        };
        let then::HistoryEventKind::WorkflowExecutionOptionsUpdated {
            versioning_override,
            ..
        } = &event.kind
        else {
            panic!("the event that was held back")
        };
        assert_eq!(*versioning_override, expected);
    }
}

// A change of the priority alone names the run's override too, so the event can
// hold one that the client didn't send and that 0.9.1 doesn't have.
#[test]
fn release_0_9_1_reads_an_options_event_that_names_both_options() {
    use now::{FieldChange, VersioningOverride as Override};
    use then::FieldChange::{Clear, Set, Unchanged};

    let priority = now::Priority {
        priority_key: 2,
        fairness_key: "tenant".into(),
        fairness_weight: 1.5,
    };
    let pin = Override::Pinned {
        version: version("own"),
    };
    for (held, in_history, in_buffer) in [
        (None, None, None),
        (
            Some(pin),
            Some(pinned_then("own")),
            Some(pinned_then("own")),
        ),
        (
            Some(Override::AutoUpgrade),
            Some(then::VersioningOverride::AutoUpgrade),
            Some(then::VersioningOverride::AutoUpgrade),
        ),
        (
            Some(one_time()),
            Some(pinned_then("one-time")),
            Some(pinned_then("one-time")),
        ),
        (
            Some(unrecognised()),
            Some(pinned_then("pinned")),
            Some(pinned_then("run")),
        ),
    ] {
        for (waits, expected) in [(false, in_history), (true, in_buffer)] {
            let run = run_with(|state| {
                state.versioning_info = Some(now::WorkflowVersioningInfo {
                    deployment_version: Some(version("run")),
                    versioning_override: held.clone(),
                    ..Default::default()
                });
                // The event waits while a worker holds the workflow task.
                state.pending_workflow_task = waits.then(|| now::PendingWorkflowTask {
                    scheduled_event_id: 2,
                    started_event_id: Some(3),
                    started_at: Some(OffsetDateTime::UNIX_EPOCH),
                    attempt: 1,
                    ..plain()
                });
            });
            let at = run.started_at;
            let changed = now::Kernel::apply(
                &now::BasicKernel,
                now::LoadedRun::Existing(run),
                now::Command::UpdateExecutionOptions(now::UpdateExecutionOptionsRequest {
                    versioning_override: now::VersioningOverrideChange::Unchanged,
                    completion_callbacks: FieldChange::Unchanged,
                    attached_completion_callbacks: Vec::new(),
                    attached_links: Vec::new(),
                    attached_request_id: None,
                    request: tokeira_types::RequestContext::unattributed(at),
                    now: at,
                    priority: FieldChange::Set(priority.clone().into()),
                    completion_callback_limit: None,
                }),
            )
            .unwrap();
            assert_eq!(changed.next_state.versioning_override(), held.as_ref());

            let read = read_by_0_9_1(&changed.next_state);
            let kind = if waits {
                assert!(changed.history_events.is_empty());
                let [event] = &read.buffered_events[..] else {
                    panic!("one event waits")
                };
                event.kind.clone()
            } else {
                let bytes = now_codec::encode_history_events(&changed.history_events).unwrap();
                assert_eq!(
                    now_codec::decode_history_events(run_key(), &bytes).unwrap(),
                    changed.history_events.as_slice()
                );
                let events = codec::decode_history_events(run_key(), &bytes).unwrap();
                let [event] = &events[..] else {
                    panic!("one event")
                };
                event.kind.clone()
            };
            assert_eq!(
                kind,
                then::HistoryEventKind::WorkflowExecutionOptionsUpdated {
                    identity: String::new(),
                    versioning_override: expected.map_or(Clear, Set),
                    completion_callbacks: Unchanged,
                    attached_completion_callbacks: Vec::new(),
                    attached_links: Vec::new(),
                    attached_request_id: None,
                    priority: Set(priority.clone()),
                },
                "{held:?}, waits: {waits}"
            );
        }
    }
}

// A state holds the whole event, and not the frozen layout that history has. A
// field that one of these kinds gained would move all that follows it.
#[test]
fn kinds_that_can_be_buffered_have_the_previous_layout() {
    let bytes: Vec<u8> = (0..=255).collect();
    let mut kinds = 0;
    for index in 0..variants::<then::HistoryEventKind>() {
        let event = then::BufferedEvent {
            admitted_at: OffsetDateTime::UNIX_EPOCH,
            kind: drawn_variant(index, &bytes),
            principal: None,
        };
        if !buffered_then(&event) {
            continue;
        }
        kinds += 1;
        let older = postcard::to_allocvec(&event).unwrap();
        let read: now::BufferedEvent = postcard::from_bytes(&older).unwrap();
        assert_eq!(
            postcard::to_allocvec(&read).unwrap(),
            older,
            "{:?}",
            event.kind
        );
    }
    assert_eq!(kinds, variants::<then::HistoryEventKind>() - 7);
}

// 0.9.1 can own the child's shard, and would start the child with whatever
// override it reads. Without the seed it refuses, and the sender tries again.
#[test]
fn a_child_seed_with_a_one_time_override_is_hidden() {
    for value in [one_time(), unrecognised()] {
        let known = child_seed(now::VersioningOverride::AutoUpgrade);
        let read = read_by_0_9_1(&run_with(|state| {
            let outbound = state.outbound.get_or_insert_default();
            outbound.child_seeds = [(5, child_seed(value)), (7, known)].into();
            outbound.reset_request_id = Some(RequestId("reset".into()));
        }));
        let outbound = read.outbound.unwrap();
        assert!(outbound.child_seeds.keys().eq([&7]));
        assert_eq!(outbound.reset_request_id.unwrap().0, "reset");
    }
}

#[test]
fn a_reported_cause_reads_as_unhandled_failure() {
    let read = read_by_0_9_1(&run_with(|state| {
        state.last_workflow_task_problem = Some(now::WorkflowTaskProblem::Failed(
            now::WorkflowTaskFailedCause::Reported(99),
        ));
    }));
    assert_eq!(
        read.last_workflow_task_problem,
        Some(then::WorkflowTaskProblem::Failed(
            then::WorkflowTaskFailedCause::WorkflowWorkerUnhandledFailure
        ))
    );
}

/// The builds in the rows that each release derives for a run's activities, by
/// activity ID.
fn activity_builds(state: &now::WorkflowState) -> [Vec<Option<BuildId>>; 2] {
    const HOME: ShardId = ShardId(0);
    let read = read_by_0_9_1(state);
    let theirs = then::derive_activity_dispatch(&read, HOME).unwrap();
    let ours = crate::derive_activity_dispatch(state, HOME).unwrap();
    assert_eq!(theirs, ours);
    [theirs, ours].map(|rows| {
        let mut rows: Vec<_> = rows.into_values().collect();
        rows.sort_by(|a, b| a.incarnation.activity_id.cmp(&b.incarnation.activity_id));
        rows.into_iter().map(|row| row.queue.build_id).collect()
    })
}

// A legacy versioned worker assigns its build to the run without a deployment.
// An activity then either follows the run, which the Go SDK asks for by
// default, or takes any worker of its queue.
#[test]
fn scheduled_activities_wait_for_the_same_build_in_both_releases() {
    for (assigned, waits_for) in [
        (None, [None, None]),
        (Some("b"), [None, Some(BuildId("b".into()))]),
    ] {
        let state = scheduled_builds(assigned);
        assert!(state.activities.keys().eq(["independent", "linked"]));
        let [theirs, ours] = activity_builds(&state);
        assert_eq!(theirs, waits_for);
        assert_eq!(ours, waits_for);
    }
}

// Every way to a build that isn't the activity's own, or else its run's, and
// the ones beside them.
#[test]
fn an_activity_waits_for_the_same_build_in_both_releases() {
    type Case = (
        Option<&'static str>,
        Option<&'static str>,
        VersioningBehavior,
        Option<OfferedBuild>,
        Option<&'static str>,
    );
    let build = |id: &str| BuildId(id.into());
    let before = OfferedBuild::Build(build("before"));
    let cases: [Case; 13] = [
        (None, None, Unspecified, None, None),
        (None, Some(""), Unspecified, None, None),
        (None, Some("own"), Unspecified, None, Some("own")),
        (Some("run"), None, Unspecified, None, None),
        (Some("run"), Some(""), Unspecified, None, Some("run")),
        (Some("run"), Some("own"), Unspecified, None, Some("own")),
        // The run's build has moved while the attempt was offered.
        (
            Some("run"),
            Some(""),
            Unspecified,
            Some(before),
            Some("before"),
        ),
        (
            Some("run"),
            Some(""),
            Unspecified,
            Some(OfferedBuild::Unversioned),
            None,
        ),
        // A versioned run takes its activities to its deployment's version.
        (None, None, Pinned, None, None),
        (None, Some(""), Pinned, None, None),
        (None, Some("own"), AutoUpgrade, None, None),
        (Some("run"), None, AutoUpgrade, None, None),
        (Some("run"), Some(""), Pinned, None, None),
    ];
    for (run, own, behavior, offered, expected) in cases {
        let mut activity = waiting_activity(own);
        activity.worker_versioning.offered_build = offered;
        let state = run_with(|state| {
            state.build_id = run.map(build);
            state.versioning_info = Some(now::WorkflowVersioningInfo {
                behavior,
                ..Default::default()
            });
            state.activities.insert("activity".into(), activity);
        });
        let expected = vec![expected.map(build)];
        assert_eq!(
            activity_builds(&state),
            [expected.clone(), expected],
            "{run:?} {own:?} {behavior:?}"
        );

        // A deployment on either of the two takes the activity's build, or else
        // the run's, in both releases.
        let mut deployed = state.clone();
        deployed.deployment = Some(DeploymentId("deployment".into()));
        let mut own_deployment = state;
        for activity in own_deployment.activities.values_mut() {
            activity.deployment = Some(DeploymentId("deployment".into()));
        }
        for state in [deployed, own_deployment] {
            let expected = vec![own.or(run).map(build)];
            assert_eq!(activity_builds(&state), [expected.clone(), expected]);
        }
    }
}

// Without an assignment an activity follows the last versioned worker.
#[test]
fn an_activity_follows_the_last_worker_in_both_releases() {
    for (use_versioning, expected) in [(true, Some(BuildId("worker".into()))), (false, None)] {
        let state = run_with(|state| {
            state.versioning_info = Some(now::WorkflowVersioningInfo {
                most_recent_worker_version_stamp: Some(now::WorkerVersionStamp {
                    build_id: "worker".into(),
                    use_versioning,
                }),
                ..Default::default()
            });
            state
                .activities
                .insert("activity".into(), waiting_activity(Some("")));
        });
        assert_eq!(
            activity_builds(&state),
            [vec![expected.clone()], vec![expected]]
        );
    }
}

/// A whole run for each section that holds what 0.9.1 can't read. They freeze
/// the older view and the frame around the section, beside the sections'
/// own bytes in `codec`.
#[test]
fn whole_runs_have_frozen_bytes() {
    let hex = |bytes: Vec<u8>| -> String { bytes.iter().map(|b| format!("{b:02x}")).collect() };
    let runs = [
        run_with(|state| state.inherited_build_id = Some(BuildId("b".into()))),
        run_with(|state| {
            state.status = ExecutionStatus::Completed;
            state.closed_children_for_describe = Some(vec![child_at_close()]);
        }),
        two_children(),
        run_with(|state| {
            state.versioning_info = Some(now::WorkflowVersioningInfo {
                deployment_version: Some(version("run")),
                versioning_override: Some(unrecognised()),
                ..Default::default()
            });
            let outbound = state.outbound.get_or_insert_default();
            outbound.child_seeds = [(5, child_seed(one_time()))].into();
        }),
        run_with(|state| {
            state.last_workflow_task_problem = Some(now::WorkflowTaskProblem::Failed(
                now::WorkflowTaskFailedCause::Reported(99),
            ));
        }),
        run_with(|state| state.buffered_events = vec![options_update(one_time())]),
        run_with(|state| {
            state.build_id = Some(BuildId("b".into()));
            state
                .activities
                .insert("activity".into(), waiting_activity(Some("")));
        }),
        run_with(|state| {
            state.memo.0.insert("key".into(), binary_payload());
        }),
        run_with(|state| {
            state.buffered_events = new_buffered_events(&[]);
            state.buffered_events.retain(|event| {
                matches!(
                    event.kind,
                    now::HistoryEventKind::ActivityTaskStartedWithVersion { .. }
                )
            });
        }),
    ];
    let bytes = runs.map(|run| {
        read_by_0_9_1(&run);
        hex(now_codec::encode_workflow_state(&run).unwrap())
    });
    assert_eq!(bytes, WHOLE_RUNS);
}

const WHOLE_RUNS: [&str; 9] = [
    // The build that a run inherits, section 17.
    concat!(
        "b4aeada20510000000000000000000000000000000071000000000000000000000000000",
        "00000008776f726b666c6f77100000000000000000000000000000000000000000000000",
        "000000000000000000000000000000000000000000000000000000000000000000000000",
        "000000000000000000000000c81f010000000000000000000000000000d8aeada2050111",
        "0401016200",
    ),
    // The children of a closed run, section 18.
    concat!(
        "b4aeada20510000000000000000000000000000000071000000000000000000000000000",
        "00000008776f726b666c6f77100000000000000000000000000000000000000000000002",
        "000000000000000000000000000000000000000000000000000000000000000000000000",
        "000000000000000000000000c81f010000000000000000000000000000d8aeada2050112",
        "0f01056368696c640004747970650a02",
    ),
    // A second child of one workflow ID, section 19.
    concat!(
        "b4aeada20510000000000000000000000000000000071000000000000000000000000000",
        "00000008776f726b666c6f77100000000000000000000000000000000000000000000000",
        "000000000000000000000000000000000000000000000000000000000000000000000000",
        "0001016301631000000000000000000000000000000000000000000a0000000000000000",
        "00000000c81f010000000000000000000000000000d8aeada20501131b01016310000000",
        "0000000000000000000000000000000000120000",
    ),
    // A pin of an unknown kind and a child's one-time override, section 20.
    concat!(
        "b4aeada20510000000000000000000000000000000071000000000000000000000000000",
        "00000008776f726b666c6f77100000000000000000000000000000000000000000010001",
        "0a6465706c6f796d656e740372756e01000a6465706c6f796d656e740372756e00000000",
        "000000000000000000000000000000000000000000000000000000000000000000000000",
        "0000000000000000000000000000000000c81f010000000000000000000000000000d8ae",
        "ada20501145701030a6465706c6f796d656e740670696e6e65640e010a10000000000000",
        "0000000000000000000000c81f01000000000000000000000001000001020a6465706c6f",
        "796d656e74086f6e652d74696d6500000000000000",
    ),
    // A cause that no release names, section 21.
    concat!(
        "b4aeada20510000000000000000000000000000000071000000000000000000000000000",
        "00000008776f726b666c6f77100000000000000000000000000000000000000000000000",
        "000000000000000000000100070000000000000000000000000000000000000000000000",
        "0000000000000000000000000000c81f010000000000000000000000000000d8aeada205",
        "011502c601",
    ),
    // A one-time override that waits in the buffer, section 23.
    concat!(
        "b4aeada20510000000000000000000000000000000071000000000000000000000000000",
        "00000008776f726b666c6f77100000000000000000000000000000000000000000000000",
        "000000000000000000000000000000000000000000000000000000000000000000000000",
        "000000000000000000000000c81f0100000000000000000000000001e41e010000000000",
        "0000310001000a6465706c6f796d656e74086f6e652d74696d6500000000000000d8aead",
        "a2050117170100020a6465706c6f796d656e74086f6e652d74696d65",
    ),
    // An activity that follows its run's legacy build, section 24.
    concat!(
        "b4aeada20510000000000000000000000000000000071000000000000000000000000000",
        "00000008776f726b666c6f77100000000000000000000000000000000000000000000000",
        "000000000000000000000000000000000000000000000000000000000000000000000001",
        "086163746976697479086163746976697479000a00000101620000010000000000c81f01",
        "0000000000000001e41e0100000000000000000000000000000000000000000000000000",
        "00000000000000c81f010000000000000000000000000000d8aeada20501180f01016201",
        "0861637469766974790100",
    ),
    // A memo with metadata that isn't text, section 22.
    concat!(
        "b4aeada20510000000000000000000000000000000071000000000000000000000000000",
        "00000008776f726b666c6f77100000000000000000000000000000000000000000000000",
        "00000000000000000000000000000001036b657901310108656e636f64696e6706efbfbd",
        "efbfbd000000000000000000000000000000000000000000000000000000000000000000",
        "c81f010000000000000000000000000000d8aeada205011605016302fffe",
    ),
    // An activity that started on a versioned worker, in the buffer, section 25.
    concat!(
        "b4aeada20510000000000000000000000000000000071000000000000000000000000000",
        "00000008776f726b666c6f77100000000000000000000000000000000000000000000000",
        "000000000000000000000000000000000000000000000000000000000000000000000000",
        "000000000000000000000000c81f0100000000000000000000000001e41e010000000000",
        "00000d0000000000000000d8aeada20501190701000107000000",
    ),
];

/// Leave out what 1.32 keeps in memory alone, so that nothing else may change on
/// the way through the bytes.
fn as_stored(mut state: now::WorkflowState) -> now::WorkflowState {
    if let Some(task) = &mut state.pending_workflow_task
        && task.started_event_id.is_none()
    {
        task.target_revision_number = 0;
    }
    for activity in state.activities.values_mut() {
        if activity.pause_info.is_none() {
            activity.pause_request_id.clear();
        }
    }
    state
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(400))]

    // Feature: online-upgrades, Property 5
    // 0.9.1 reads every run and finds the work where 1.32 has put it, and 1.32
    // loses nothing by it. The same goes for the entry and the memo that 1.32
    // publishes for the run.
    #[test]
    fn the_previous_release_reads_every_run(
        shape in entropy(900),
        work in entropy(60),
        with_work in any::<bool>(),
        forms in entropy(120),
        binary in any::<bool>(),
    ) {
        let left = if with_work {
            state_with_work_then(&shape, &work)
        } else {
            state_then(&shape, &work)
        };
        let mut state = upgraded(&left);
        // First, because the events among the forms draw metadata of their own.
        if binary {
            state = with_binary_metadata(&state);
        }
        add_forms(&mut state, &forms);
        // An event waits only while a worker has the workflow task.
        let started = state
            .pending_workflow_task
            .as_ref()
            .is_some_and(|task| task.started_event_id.is_some());
        if !started {
            state.buffered_events.clear();
        }
        let mut state = as_stored(state);

        let bytes = now_codec::encode_workflow_state(&state).unwrap();
        prop_assert_eq!(
            now_codec::workflow_state_envelope(&bytes),
            codec::WORKFLOW_STATE_ENVELOPE_VERSION
        );
        prop_assert_eq!(
            &now_codec::decode_workflow_state(run_key(), &bytes).unwrap(),
            &state
        );
        prop_assert!(!check_state(&state).refused);
        prop_assert!(!check_memo(&state.memo).refused);
        // A run that 0.9.1 left without a list of its versions gets one first.
        state.used_worker_deployment_versions.get_or_insert_default();
        // An entry counts the transitions in an `i64`.
        state.transition_seq.0 >>= 1;
        let entry = crate::api::prepare_workflow_projection(&state, 1).unwrap();
        prop_assert_eq!(&entry.memo, &state.memo);
        prop_assert!(!check_projection(&entry).refused);
    }
}
