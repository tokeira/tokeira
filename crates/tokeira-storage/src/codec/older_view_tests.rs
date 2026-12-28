//! The bytes of the sections that hold what 0.9.1 can't read, and the states
//! that are refused because a section doesn't fit them. What 0.9.1 makes of the
//! same states is in `previous_release`.

use tokeira_kernel::{
    BufferedEvent, ChildStartSeed, FieldChange, HistoryEventKind, VersioningOverride,
    WorkflowTaskFailedCause, WorkflowTaskProblem, WorkflowVersioningInfo,
};
use tokeira_types::{
    BuildId, ExecutionStatus, Payload, RequestId, RunId, WorkerIdentity, WorkflowId, WorkflowType,
};
use uuid::Uuid;

use super::{
    child_tests::{child, rows},
    history_details::EventDetail,
    tests::{activity, defect, hex, layout_state, stored, unknown_form, version},
    *,
};

/// A run with a started workflow task and nothing that needs a section.
pub(super) fn run() -> WorkflowState {
    let mut run = layout_state();
    run.activities.clear();
    run
}

fn one_time() -> VersioningOverride {
    VersioningOverride::OneTime {
        target: version("b"),
    }
}

fn unrecognised() -> VersioningOverride {
    VersioningOverride::PinnedUnrecognised {
        version: version("b"),
        behavior: 7,
    }
}

fn pinned(build: &str) -> VersioningOverride {
    VersioningOverride::Pinned {
        version: version(build),
    }
}

fn overridden(value: Option<VersioningOverride>) -> Option<WorkflowVersioningInfo> {
    Some(WorkflowVersioningInfo {
        versioning_override: value,
        ..Default::default()
    })
}

fn seed(value: Option<VersioningOverride>) -> ChildStartSeed {
    ChildStartSeed {
        child_run_id: RunId(Uuid::from_u128(3)),
        request_id: RequestId("r".into()),
        prepared_at: OffsetDateTime::UNIX_EPOCH,
        parent_namespace_name: None,
        root_workflow_id: None,
        root_run_id: None,
        effective_priority: None,
        versioning_info: overridden(value),
    }
}

fn buffered(change: FieldChange<VersioningOverride>) -> BufferedEvent {
    BufferedEvent {
        admitted_at: OffsetDateTime::UNIX_EPOCH,
        kind: HistoryEventKind::WorkflowExecutionOptionsUpdated {
            identity: String::new(),
            versioning_override: change,
            completion_callbacks: FieldChange::Unchanged,
            attached_completion_callbacks: Vec::new(),
            attached_links: Vec::new(),
            attached_request_id: None,
            priority: FieldChange::Unchanged,
        },
        principal: None,
    }
}

fn waiting_event(kind: HistoryEventKind) -> BufferedEvent {
    BufferedEvent {
        kind,
        ..buffered(FieldChange::Clear)
    }
}

fn timer_fired() -> BufferedEvent {
    waiting_event(HistoryEventKind::TimerFired {
        timer_id: "t".into(),
        started_event_id: 5,
    })
}

/// One event of each new kind that the kernel can hold back.
fn new_events() -> [BufferedEvent; 4] {
    [
        HistoryEventKind::ActivityTaskStartedWithVersion {
            activity_id: "a".into(),
            scheduled_event_id: 5,
            attempt: 1,
            identity: WorkerIdentity("w".into()),
            request_id: "r".into(),
            last_failure: None,
            worker_version: tokeira_kernel::WorkerVersionStamp {
                build_id: "b".into(),
                use_versioning: true,
            },
            build_id_redirect_counter: 2,
        },
        HistoryEventKind::NexusOperationCanceledWithFailure {
            operation_id: "o".into(),
            scheduled_event_id: 7,
            failure: Payload {
                data: vec![1],
                metadata: Default::default(),
                external_payloads: Vec::new(),
            },
        },
        HistoryEventKind::WorkflowExecutionUpdateAdmittedV2 {
            request: tokeira_kernel::AdmittedUpdateRequest {
                update_id: "u".into(),
                update_name: "n".into(),
                ..Default::default()
            },
            origin: tokeira_kernel::UpdateAdmittedOrigin::Reapply,
        },
        HistoryEventKind::WorkflowUpdateCallbacksAttached {
            workflow_update_options: vec![tokeira_kernel::WorkflowUpdateOptionsUpdate {
                update_id: "u".into(),
                attached_request_id: "r".into(),
                attached_completion_callbacks: vec![vec![9]],
            }],
        },
    ]
    .map(waiting_event)
}

fn with(change: impl FnOnce(&mut WorkflowState)) -> WorkflowState {
    let mut run = run();
    change(&mut run);
    run
}

fn closed(children: Vec<tokeira_kernel::ChildAtClose>) -> WorkflowState {
    with(|run| {
        run.status = ExecutionStatus::Completed;
        run.closed_children_for_describe = Some(children);
    })
}

fn seeded(event: i64, value: VersioningOverride) -> WorkflowState {
    with(|run| {
        let outbound = run.outbound.as_mut().unwrap();
        outbound.child_seeds.insert(event, seed(Some(value)));
    })
}

/// A run without a deployment, with this build of its own and an activity that
/// waits with each of these.
fn with_builds(own: Option<&str>, activities: &[(&str, Option<&str>)]) -> WorkflowState {
    let build = |id: &str| BuildId(id.into());
    with(|run| {
        run.build_id = own.map(build);
        for &(id, own) in activities {
            let mut activity = activity(id);
            activity.deployment = None;
            activity.build_id = own.map(build);
            activity.started_at = None;
            activity.started_event_id = None;
            run.activities.insert(id.into(), activity);
        }
    })
}

fn holding(tag: u32, value: &impl Serialize) -> ExtensionSection {
    ExtensionSection {
        tag,
        payload: encode(value).unwrap(),
    }
}

/// Why the reader refuses this section beside a run's other ones.
fn refusal(run: &WorkflowState, section: Option<ExtensionSection>) -> &'static str {
    let mut sections = state_sections(run).unwrap();
    sections.extend(section);
    let error = decode_workflow_state(run.run_key, &stored(run, &sections))
        .unwrap_err()
        .downcast::<StateExtensionError>()
        .unwrap();
    assert_eq!(error.kind, WORKFLOW_STATE_KIND);
    assert_eq!(error.run_key, run.run_key);
    error.defect
}

// Worked out from postcard's rules and the order of the fields, not copied from
// the encoder. Each is a tag, a length and the payload.
#[test]
fn newer_sections_have_frozen_bytes() {
    let mut last_child = rows(1).remove(0);
    last_child.workflow_id = WorkflowId("c".into());
    last_child.run_id = None;
    last_child.workflow_type = WorkflowType("T".into());
    for (state, frozen) in [
        (
            with(|run| run.inherited_build_id = Some(BuildId("b1".into()))),
            "11050102623100",
        ),
        (
            with(|run| {
                let mut activity = activity("a");
                activity.worker_versioning.assignment =
                    Some(tokeira_kernel::ActivityBuildAssignment::Workflow);
                run.activities.insert("a".into(), activity);
            }),
            "1109000101610a01000000",
        ),
        (closed(Vec::new()), "120100"),
        (closed(vec![last_child]), "12080101630001540a02"),
        (
            with(|run| run.versioning_info = overridden(Some(one_time()))),
            "140701020164016200",
        ),
        (
            with(|run| run.versioning_info = overridden(Some(unrecognised()))),
            "14080103016401620e00",
        ),
        (
            seeded(5, one_time()),
            concat!(
                "143400010a",                         // no override of its own, one seed, event 5
                "1000000000000000000000000000000003", // the child's run
                "0172",                               // request "r"
                "e41e0100000000000000",               // prepared at the Unix epoch
                "00000000",                           // no namespace, root or priority
                "010000",                             // versioning: no behavior, no version
                "010201640162",                       // one-time to d/b
                "00000000000000",                     // seven empty fields
            ),
        ),
        (
            with(|run| {
                run.last_workflow_task_problem = Some(WorkflowTaskProblem::Failed(
                    WorkflowTaskFailedCause::Reported(99),
                ));
            }),
            "1502c601",
        ),
        (
            with(|run| {
                run.buffered_events = vec![
                    buffered(FieldChange::Clear),
                    buffered(FieldChange::Set(one_time())),
                ];
            }),
            "170701010201640162",
        ),
        // The run is assigned to a build, which one of its activities follows.
        (
            with(|run| run.build_id = Some(BuildId("b".into()))),
            "180401016200",
        ),
        (with_builds(None, &[("a", Some(""))]), "1806000101610100"),
        (
            with_builds(Some("b"), &[("a", None), ("c", Some(""))]),
            "18080101620101630100",
        ),
        (
            with(|run| {
                run.buffered_events = vec![timer_fired()];
                run.buffered_events.extend(new_events());
            }),
            concat!(
                "192204",                   // four events, the first in place 1
                "01010701620104",           // an activity's start, on build b
                "02010b",                   // a cancelled operation
                "03010d000000000000000001", // an update that a reset took over
                "0401100101750172010109",   // callbacks for update u
            ),
        ),
    ] {
        let newer = older_view::split(&state).unwrap().1;
        let bytes: Vec<u8> = newer
            .iter()
            .flat_map(|section| encode(section).unwrap())
            .collect();
        assert_eq!(hex(&bytes), frozen);
        let written = encode_workflow_state(&state).unwrap();
        assert!(written.ends_with(&bytes));
        assert_eq!(workflow_state_encoded_len(&state).unwrap(), written.len());
        assert_eq!(
            decode_workflow_state(state.run_key, &written).unwrap(),
            state
        );
    }
}

#[test]
fn a_build_section_that_does_not_belong_refuses_the_state() {
    let builds = |ids: &[&str]| {
        let entry = |id: &&str| ActivityBuild {
            id: (*id).into(),
            schedule: 5,
            assignment: Some(tokeira_kernel::ActivityBuildAssignment::Workflow),
            deployment_seen: false,
            offered: None,
        };
        ActivityBuilds(ids.iter().map(entry).collect())
    };
    let build = |id: &str| Some(BuildId(id.into()));
    for (value, expected) in [
        ((None, builds(&[])), "empty build section"),
        (
            (build(""), builds(&[])),
            "empty inherited build in run state",
        ),
        (
            (None, builds(&["a"])),
            "activity build without its pending schedule",
        ),
    ] {
        let section = holding(BUILDS_SECTION, &value);
        assert_eq!(refusal(&run(), Some(section)), expected);
    }

    let deployed = with(|run| run.deployment = Some(tokeira_types::DeploymentId("d".into())));
    let waiting = |own| with_builds(None, &[("a", own)]);
    for (run, assigned, own, expected) in [
        (run(), None, vec![], "empty own build section"),
        (
            with_builds(Some("b"), &[]),
            build("b"),
            vec![],
            "own builds beside the build of the run",
        ),
        (
            deployed,
            build("b"),
            vec![],
            "own builds beside the build of the run",
        ),
        (
            with_builds(None, &[("a", None), ("b", None)]),
            None,
            vec![("b", build("")), ("a", build(""))],
            "own builds out of order or listed twice",
        ),
        (
            waiting(None),
            None,
            vec![("a", build("")), ("a", build(""))],
            "own builds out of order or listed twice",
        ),
        (
            waiting(None),
            None,
            vec![("b", build(""))],
            "own build without its activity",
        ),
        (
            waiting(Some("b")),
            None,
            vec![("a", build("b"))],
            "own build that needs no section",
        ),
        // The view sends the activity to a build that the run doesn't have.
        (
            waiting(Some("b")),
            None,
            vec![("a", build(""))],
            "activity build disagrees with its substitute",
        ),
        (
            waiting(None),
            build("b"),
            vec![("a", build(""))],
            "activity build disagrees with its substitute",
        ),
    ] {
        let section = holding(OWN_BUILDS_SECTION, &(assigned, own));
        assert_eq!(refusal(&run, Some(section)), expected);
    }
}

#[test]
fn a_child_section_that_does_not_belong_refuses_the_state() {
    let parent = |children: &[(i64, &str)]| {
        with(|run| {
            for &(event, id) in children {
                run.children.insert(event, child(event, id));
            }
        })
    };
    assert_eq!(
        refusal(&parent(&[(5, "c"), (9, "c")]), None),
        "repeated child workflow ID outside its section"
    );
    for (run, younger, expected) in [
        (
            parent(&[(5, "c")]),
            vec![],
            "empty, unordered or duplicate younger children",
        ),
        (
            parent(&[(5, "c")]),
            vec![child(9, "c"), child(7, "c")],
            "empty, unordered or duplicate younger children",
        ),
        (
            parent(&[(5, "c")]),
            vec![child(9, "c"), child(9, "c")],
            "empty, unordered or duplicate younger children",
        ),
        (
            parent(&[(5, "c")]),
            vec![child(9, "d")],
            "younger child without an older one of its workflow ID",
        ),
        (
            parent(&[(5, "c")]),
            vec![child(4, "c")],
            "younger child without an older one of its workflow ID",
        ),
        (
            parent(&[(5, "c"), (9, "d")]),
            vec![child(9, "c")],
            "younger child with another child's initiating event",
        ),
    ] {
        let section = holding(YOUNGER_CHILDREN_SECTION, &younger);
        assert_eq!(refusal(&run, Some(section)), expected);
    }

    let completed = |pending: &[(i64, &str)]| {
        let mut run = parent(pending);
        run.status = ExecutionStatus::Completed;
        run
    };
    let mut unordered = rows(2);
    unordered.reverse();
    for (run, rows) in [
        (run(), rows(0)),
        (completed(&[(5, "c")]), rows(1)),
        (completed(&[]), unordered),
    ] {
        let section = holding(CHILDREN_AT_CLOSE_SECTION, &rows);
        assert_eq!(
            refusal(&run, Some(section)),
            "invalid pending children at close"
        );
    }
}

#[test]
fn an_override_section_that_does_not_belong_refuses_the_state() {
    let own = |value| with(|run| run.versioning_info = overridden(value));
    let on_version = |build: &str, value| {
        with(|run| {
            run.versioning_info = Some(WorkflowVersioningInfo {
                deployment_version: Some(version(build)),
                versioning_override: value,
                ..Default::default()
            });
        })
    };
    let disagrees = "versioning override disagrees with its substitute";
    let no_seeds = Vec::<(i64, ChildStartSeed)>::new;
    for (run, value, expected) in [
        (
            own(None),
            (None, no_seeds()),
            "empty versioning override section",
        ),
        (
            with(|run| run.versioning_info = None),
            (Some(one_time()), no_seeds()),
            "versioning override without versioning info",
        ),
        (own(None), (Some(one_time()), no_seeds()), disagrees),
        (
            own(Some(pinned("a"))),
            (Some(one_time()), no_seeds()),
            disagrees,
        ),
        // 0.9.1 knows this one, so no writer puts it here.
        (
            own(Some(pinned("b"))),
            (Some(pinned("b")), no_seeds()),
            disagrees,
        ),
        // Its own version may not stand in for an unrecognised pin.
        (
            own(Some(pinned("b"))),
            (Some(unrecognised()), no_seeds()),
            disagrees,
        ),
        (
            on_version("a", Some(pinned("b"))),
            (Some(unrecognised()), no_seeds()),
            disagrees,
        ),
        (
            run(),
            (
                None,
                vec![(7, seed(Some(one_time()))), (5, seed(Some(one_time())))],
            ),
            "child seeds out of order or listed twice",
        ),
        (
            run(),
            (
                None,
                vec![(5, seed(Some(one_time()))), (5, seed(Some(unrecognised())))],
            ),
            "child seeds out of order or listed twice",
        ),
        (
            run(),
            (None, vec![(5, seed(Some(pinned("b"))))]),
            "child seed that needs no section",
        ),
        (
            seeded(5, pinned("b")),
            (None, vec![(5, seed(Some(one_time())))]),
            "child seed stored twice",
        ),
    ] {
        let section = holding(VERSIONING_OVERRIDES_SECTION, &value);
        assert_eq!(refusal(&run, Some(section)), expected);
    }

    let holds = |events: Vec<BufferedEvent>| with(|run| run.buffered_events = events);
    let set = |value| buffered(FieldChange::Set(value));
    let disagrees = "buffered override disagrees with its substitute";
    for (run, value, expected) in [
        (
            holds(vec![set(pinned("b"))]),
            vec![],
            "empty, unordered or duplicate buffered overrides",
        ),
        (
            holds(vec![set(pinned("b")), set(pinned("b"))]),
            vec![(1_u32, one_time()), (0, one_time())],
            "empty, unordered or duplicate buffered overrides",
        ),
        (
            holds(vec![set(pinned("b"))]),
            vec![(1, one_time())],
            "buffered override without its event",
        ),
        (
            holds(vec![timer_fired()]),
            vec![(0, one_time())],
            "buffered override without its event",
        ),
        (
            holds(vec![set(pinned("a"))]),
            vec![(0, one_time())],
            disagrees,
        ),
        (
            holds(vec![set(pinned("b"))]),
            vec![(0, pinned("b"))],
            disagrees,
        ),
        (
            holds(vec![set(pinned("b"))]),
            vec![(0, unrecognised())],
            disagrees,
        ),
    ] {
        let section = holding(BUFFERED_OVERRIDES_SECTION, &value);
        assert_eq!(refusal(&run, Some(section)), expected);
    }
}

#[test]
fn a_detail_that_does_not_belong_refuses_the_state() {
    let exact = with(|run| run.buffered_events = new_events().into());
    let older = older_view::split(&exact).unwrap().0.into_owned();
    let started = || EventDetail::ActivityStart {
        worker_version: tokeira_kernel::WorkerVersionStamp {
            build_id: "b".into(),
            use_versioning: true,
        },
        build_id_redirect_counter: 2,
    };
    let canceled = || EventDetail::NexusCanceled;
    let unordered = "empty, unordered or duplicate buffered events";
    let list = "empty or repeated details of an event";
    let misfit = "event detail beside an event of another kind";
    let never = "detail of an event that is never held back";
    for (value, expected) in [
        (vec![], unordered),
        (
            vec![(1_u32, vec![canceled()]), (0, vec![started()])],
            unordered,
        ),
        (vec![(0, vec![started()]), (0, vec![started()])], unordered),
        (vec![(4, vec![started()])], "buffered event out of range"),
        (
            vec![(u32::MAX, vec![started()])],
            "buffered event out of range",
        ),
        (vec![(0, vec![])], list),
        (vec![(1, vec![canceled(), canceled()])], list),
        (vec![(1, vec![started()])], misfit),
        (vec![(0, vec![canceled()])], misfit),
        (
            vec![(0, vec![EventDetail::UpdateCallbacks(Vec::new())])],
            "attached update callbacks beside another event",
        ),
        (
            vec![(0, vec![EventDetail::GroupMarkers(Vec::new())])],
            never,
        ),
        (
            vec![(0, vec![EventDetail::UserMetadata(Default::default())])],
            never,
        ),
        (
            vec![(0, vec![EventDetail::ExactMetadata(Default::default())])],
            never,
        ),
        (
            vec![(3, vec![EventDetail::OptionsOverride(one_time())])],
            never,
        ),
        (vec![(0, vec![EventDetail::ScheduledOnRunBuild])], never),
    ] {
        let section = holding(BUFFERED_EVENT_DETAILS_SECTION, &value);
        assert_eq!(refusal(&older, Some(section)), expected);
    }
}

// They name an event by its place in a batch. Taken for one in the buffer, or
// passed over, they would lose what they hold without a word.
#[test]
fn a_section_of_a_history_batch_refuses_the_state() {
    for tag in [ZERO_LIMITS_SECTION, EVENT_DETAILS_SECTION] {
        let section = ExtensionSection {
            tag,
            payload: vec![0],
        };
        assert_eq!(
            refusal(&run(), Some(section)),
            "section of a history batch in a run's state"
        );
    }
}

// Builds between the two releases stored such events as they are, without a
// section.
#[test]
fn development_states_stay_readable() {
    let run = with(|run| run.buffered_events = new_events().into());
    let bytes = stored(&run, &state_sections(&run).unwrap());
    assert_eq!(decode_workflow_state(run.run_key, &bytes).unwrap(), run);
}

#[test]
fn a_reported_cause_that_does_not_belong_refuses_the_state() {
    for problem in [
        None,
        Some(WorkflowTaskProblem::TimedOutStartToClose),
        Some(WorkflowTaskProblem::Failed(
            WorkflowTaskFailedCause::NonDeterminismError,
        )),
    ] {
        let run = with(|run| run.last_workflow_task_problem = problem);
        assert_eq!(
            refusal(&run, Some(holding(REPORTED_CAUSE_SECTION, &99_i32))),
            "reported cause without its substitute"
        );
    }
}

const NEWER: [(u32, &str); 8] = [
    (BUILDS_SECTION, "undecodable build section"),
    (CHILDREN_AT_CLOSE_SECTION, "undecodable children at close"),
    (
        YOUNGER_CHILDREN_SECTION,
        "undecodable younger children section",
    ),
    (
        VERSIONING_OVERRIDES_SECTION,
        "undecodable versioning override section",
    ),
    (REPORTED_CAUSE_SECTION, "undecodable reported cause"),
    (
        BUFFERED_OVERRIDES_SECTION,
        "undecodable buffered override section",
    ),
    (OWN_BUILDS_SECTION, "undecodable own build section"),
    (
        BUFFERED_EVENT_DETAILS_SECTION,
        "undecodable buffered event section",
    ),
];

#[test]
fn a_newer_section_is_whole_and_only_in_the_current_envelope() {
    for (tag, undecodable) in NEWER {
        assert!(older_view::owns(tag));
        let section = |payload| ExtensionSection { tag, payload };
        assert_eq!(refusal(&run(), Some(section(vec![0xff; 3]))), undecodable);
        // No release wrote these envelopes and such a section.
        for version in [
            PRE_ACTIVITY_RECEIPT_WORKFLOW_STATE_ENVELOPE_VERSION,
            PREVIOUS_WORKFLOW_STATE_ENVELOPE_VERSION,
            PRE_OUTBOUND_WORKFLOW_STATE_ENVELOPE_VERSION,
        ] {
            let mut bytes = encode_enveloped(version, &run()).unwrap();
            let sections = [section(Vec::new())];
            bytes.extend(encode_extension(WORKFLOW_STATE_EXTENSION_MAGIC, &sections).unwrap());
            assert_eq!(
                defect(decode_workflow_state(run().run_key, &bytes).unwrap_err()),
                "section that requires the TKW4 envelope"
            );
        }
    }
    assert!(
        (0..64)
            .filter(|tag| older_view::owns(*tag))
            .eq([17, 18, 19, 20, 21, 23, 24, 25])
    );
}

#[test]
fn development_envelopes_are_refused() {
    let run = run();
    let refused = |word: u32| {
        let error = decode_workflow_state(run.run_key, &encode(&(word, &run)).unwrap())
            .unwrap_err()
            .downcast::<BlobFormatError>()
            .unwrap();
        assert_eq!((error.observed, error.run_key), (word, run.run_key));
        error.to_string()
    };
    for word in [0x544B_5735, 0x544B_5736] {
        assert!(refused(word).contains("create the store again"));
    }
    // The next word would be a later release's, and another node may read that.
    let next = 0x544B_5737;
    let later = encode(&(next, &run)).unwrap();
    let error = decode_workflow_state(run.run_key, &later).unwrap_err();
    assert_eq!(unknown_form(&error), next);
}

// A later release's sections can look damaged to this one. The run must then
// wait for a node that can read it, whichever section is met first.
#[test]
fn a_later_outbound_section_explains_what_cannot_be_decoded() {
    let present = encode(&tokeira_kernel::OutboundState::default()).unwrap();
    let version = tokeira_kernel::OUTBOUND_STATE_VERSION + 1;
    let mut later = encode(&version).unwrap();
    later.extend([0xff; 3]);
    let refused = |outbound: &[u8], damaged: Option<u32>| {
        let mut sections = vec![ExtensionSection {
            tag: OUTBOUND_STATE_SECTION,
            payload: outbound.to_vec(),
        }];
        sections.extend(damaged.map(|tag| ExtensionSection {
            tag,
            payload: vec![0xff; 3],
        }));
        let mut bytes = encode_enveloped(WORKFLOW_STATE_ENVELOPE_VERSION, &run()).unwrap();
        bytes.extend(encode_extension(WORKFLOW_STATE_EXTENSION_MAGIC, &sections).unwrap());
        decode_workflow_state(run().run_key, &bytes).unwrap_err()
    };
    assert_eq!(unknown_form(&refused(&later, None)), version);
    for (tag, undecodable) in NEWER {
        let error = refused(&later, Some(tag));
        assert_eq!(unknown_form(&error), version, "{undecodable}");
        assert_eq!(defect(refused(&present, Some(tag))), undecodable);
    }
}

// Every write of a run goes through the split, so a run whose view is the run
// itself must not be copied for it.
#[test]
fn a_run_that_0_9_1_can_read_is_not_copied() {
    let mut deployed = with_builds(None, &[("a", Some("b"))]);
    deployed.deployment = Some(tokeira_types::DeploymentId("d".into()));
    deployed.build_id = Some(BuildId("b".into()));
    for (run, tags) in [
        (layout_state(), vec![]),
        (with_builds(None, &[("a", None), ("b", Some("b"))]), vec![]),
        (deployed, vec![]),
        (
            with(|run| {
                run.children.insert(5, child(5, "c"));
                run.children.insert(9, child(9, "d"));
            }),
            vec![],
        ),
        (
            with(|run| run.versioning_info = overridden(Some(pinned("b")))),
            vec![],
        ),
        (seeded(5, VersioningOverride::AutoUpgrade), vec![]),
        // These are stored beside the positional state in any case.
        (closed(rows(2)), vec![CHILDREN_AT_CLOSE_SECTION]),
        (
            with(|run| run.inherited_build_id = Some(BuildId("b".into()))),
            vec![BUILDS_SECTION],
        ),
    ] {
        let (older, sections) = older_view::split(&run).unwrap();
        assert!(matches!(older, Cow::Borrowed(_)));
        assert!(sections.iter().map(|section| section.tag).eq(tags));
    }
}
