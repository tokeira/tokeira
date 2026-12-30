//! The stored forms against literal bytes, and the bounds they stay within.

use std::collections::BTreeMap;

use proptest::prelude::*;
use time::macros::datetime;
use tokeira_kernel::{Priority, UserMetadata};
use tokeira_types::{
    Headers, Memo, Payload, Payloads, RequestId, RetryPolicy, RunId, RunKey, SearchAttrValue,
    SearchAttributes, TaskQueueName, WorkflowId, WorkflowType,
};

use super::*;
use crate::{
    codec::NewerLayoutError,
    value_parts::{PART_BYTES, numbered_parts},
    write_budget::{DSQL_MAX_ROWS_PER_TRANSACTION, DSQL_MEASURED_BYTES_PER_TRANSACTION, WriteCost},
};

pub(crate) mod contract;

const CREATED: OffsetDateTime = datetime!(2023-11-14 22:13:20.5 UTC);

/// What v1.32.0 lets a create, an update or a patch hold, and a memo with what a list shows
/// (`limit.blobSize.error` and `limit.memoSize.error`, `common/dynamicconfig/constants.go
/// @ v1.32.0`). A run's result and its failure have the same limit.
const REQUEST_BYTES: usize = 2 * 1024 * 1024;

/// The longest workflow, request or schedule ID.
const ID_BYTES: usize = 1000;

fn payload(bytes: usize) -> Payload {
    Payload {
        data: vec![7; bytes],
        metadata: BTreeMap::from([("encoding".to_owned(), b"json/plain".to_vec())]),
        external_payloads: Vec::new(),
    }
}

fn spec() -> ScheduleSpec {
    let every = |start, end| {
        vec![ScheduleRange {
            start,
            end,
            step: 1,
        }]
    };
    ScheduleSpec {
        structured_calendars: vec![StructuredCalendarSpec {
            second: every(0, 0),
            minute: every(30, 30),
            hour: every(1, 1),
            day_of_month: every(1, 31),
            month: every(1, 12),
            year: Vec::new(),
            day_of_week: every(0, 6),
            comment: "nightly".into(),
        }],
        timezone_name: "Europe/London".into(),
        ..ScheduleSpec::default()
    }
}

fn action(input: usize) -> StartWorkflowAction {
    StartWorkflowAction {
        workflow_id: WorkflowId("w".into()),
        workflow_type: WorkflowType("t".into()),
        task_queue: TaskQueueName("q".into()),
        input: Payloads(vec![payload(input)]),
        header: None,
        workflow_execution_timeout: None,
        workflow_run_timeout: None,
        workflow_task_timeout: None,
        retry_policy: None,
        memo: Memo::default(),
        search_attributes: SearchAttributes::default(),
        search_attribute_clears: BTreeMap::new(),
        user_metadata: None,
        priority: None,
    }
}

fn definition(spec: ScheduleSpec, input: usize, notes: &str) -> ScheduleDefinition {
    ScheduleDefinition {
        spec: LargeValue::new(spec),
        action: LargeValue::new(action(input)),
        policies: SchedulePolicies {
            overlap_policy: OverlapPolicy::Skip,
            catchup_window: Duration::days(365),
            pause_on_failure: false,
            keep_original_workflow_id: false,
        },
        state: ScheduleState {
            notes: LargeValue::new(notes.to_owned()),
            paused: false,
            limited_actions: false,
            remaining_actions: 0,
        },
        described: None,
    }
}

fn described(bytes: usize) -> Option<LargeValue<Vec<u8>>> {
    Some(LargeValue::new(vec![9; bytes]))
}

fn record(definition: ScheduleDefinition, memo: LargeValue<Memo>) -> ScheduleRecord {
    ScheduleRecord {
        namespace: "default".into(),
        definition,
        memo,
        search_attributes: SearchAttributes::default(),
        last_completion_result: None,
        continued_failure: None,
        create_time: CREATED,
        update_time: None,
        updates: 0,
        counts: ScheduleCounts::default(),
        recent_actions: Vec::new(),
        running_workflows: Vec::new(),
        buffered_actions: Vec::new(),
        starting: Vec::new(),
        stopping: None,
        backfills: Vec::new(),
        backfill_wakeup: None,
        last_processed: CREATED,
        due_before_change: Vec::new(),
        search: None,
        applied: AppliedChanges::default(),
    }
}

/// What a list shows of a definition and a memo.
fn listing(definition: &ScheduleDefinition, memo: LargeValue<Memo>) -> ScheduleListing {
    let spec = definition.spec.get().expect("a new value is at hand");
    let action = definition.action.get().expect("a new value is at hand");
    let notes = definition.state.notes.get();
    ScheduleListing {
        paused: definition.state.paused,
        search_attributes: SearchAttributes::default(),
        recent_actions: Vec::new(),
        future_action_times: Vec::new(),
        definition: LargeValue::new(ListedDefinition {
            workflow_type: action.workflow_type.clone(),
            notes: notes.expect("a new value is at hand").to_string(),
            spec: ScheduleSpec::clone(spec),
        }),
        memo,
    }
}

fn memo(bytes: usize) -> LargeValue<Memo> {
    LargeValue::new(Memo(BTreeMap::from([("m".to_owned(), payload(bytes))])))
}

fn run(workflow_id: String) -> ScheduledRun {
    ScheduledRun {
        namespace_id: NamespaceId(Uuid::from_u128(1)),
        workflow_id: WorkflowId(workflow_id),
        run_id: RunId(Uuid::from_u128(2)),
        run_key: RunKey(Uuid::from_u128(3)),
    }
}

fn occurrence() -> ScheduleOccurrence {
    ScheduleOccurrence {
        nominal: CREATED,
        scheduled: CREATED + Duration::MILLISECOND,
    }
}

fn buffered() -> BufferedAction {
    BufferedAction {
        nominal_time: CREATED,
        schedule_time: CREATED,
        overlap_policy: Some(OverlapPolicy::BufferAll),
        manual: true,
    }
}

fn backfill() -> BackfillRequest {
    BackfillRequest {
        start_time: CREATED,
        end_time: CREATED + Duration::HOUR,
        overlap_policy: Some(OverlapPolicy::AllowAll),
    }
}

fn trigger() -> ScheduleTrigger {
    ScheduleTrigger {
        overlap_policy: Some(OverlapPolicy::TerminateOther),
        scheduled_time: Some(CREATED),
    }
}

fn action_result(workflow_id: String) -> ScheduleActionResult {
    ScheduleActionResult {
        schedule_time: CREATED,
        actual_time: CREATED,
        start_workflow_result: Some(run(workflow_id)),
        start_workflow_status: ScheduledRunStatus::TimedOut,
    }
}

/// A record in which every field has a value but the parts that only describe shows, which
/// give a record another layout.
fn full_record() -> ScheduleRecord {
    let mut action = action(1);
    action.header = Some(Headers(BTreeMap::from([("h".to_owned(), payload(1))])));
    action.workflow_execution_timeout = Some(Duration::HOUR);
    action.workflow_run_timeout = Some(Duration::MINUTE);
    action.workflow_task_timeout = Some(Duration::SECOND);
    action.retry_policy = Some(RetryPolicy {
        initial_interval: Duration::SECOND,
        backoff_coefficient: 2.0,
        maximum_interval: Some(Duration::MINUTE),
        maximum_attempts: 3,
        non_retryable_error_types: vec!["E".into()],
    });
    action.memo = Memo(BTreeMap::from([("a".to_owned(), payload(2))]));
    action.search_attributes =
        SearchAttributes(BTreeMap::from([("K".into(), SearchAttrValue::Int(-5))]));
    action.search_attribute_clears = BTreeMap::from([("C".to_owned(), payload(0))]);
    action.user_metadata = Some(UserMetadata {
        summary: Some(payload(1)),
        details: None,
    });
    action.priority = Some(Priority {
        priority_key: 2,
        fairness_key: "f".into(),
        fairness_weight: 1.5,
    });
    let mut spec = spec();
    spec.intervals = vec![IntervalSpec {
        interval: Duration::HOUR,
        phase: Some(Duration::MINUTE),
    }];
    spec.exclude_calendars = vec![StructuredCalendarSpec::default()];
    spec.start_time = Some(CREATED);
    spec.end_time = Some(CREATED + Duration::DAY);
    spec.jitter = Some(Duration::SECOND);
    spec.timezone_data = vec![1, 2];
    ScheduleRecord {
        namespace: "default".into(),
        definition: ScheduleDefinition {
            spec: LargeValue::new(spec),
            action: LargeValue::new(action),
            policies: SchedulePolicies {
                overlap_policy: OverlapPolicy::BufferOne,
                catchup_window: Duration::MINUTE,
                pause_on_failure: true,
                keep_original_workflow_id: true,
            },
            state: ScheduleState {
                notes: LargeValue::new("n".into()),
                paused: true,
                limited_actions: true,
                remaining_actions: 9,
            },
            described: None,
        },
        memo: LargeValue::new(Memo(BTreeMap::from([("m".to_owned(), payload(1))]))),
        search_attributes: SearchAttributes(BTreeMap::from([(
            "S".into(),
            SearchAttrValue::Keyword("v".into()),
        )])),
        last_completion_result: Some(LargeValue::new(Payloads(vec![payload(3)]))),
        continued_failure: Some(LargeValue::new(payload(4))),
        create_time: CREATED,
        update_time: Some(CREATED),
        updates: 2,
        counts: ScheduleCounts {
            actions: 1,
            missed_catchup_window: 2,
            overlap_skipped: 3,
            buffer_dropped: 4,
        },
        recent_actions: vec![action_result("r".into())],
        running_workflows: vec![run("o".into())],
        buffered_actions: vec![buffered()],
        starting: vec![DecidedStart {
            action: buffered(),
            request_id: RequestId("s".into()),
            run_id: RunId(Uuid::from_u128(4)),
            tracked: true,
        }],
        stopping: Some(DecidedStop {
            terminate: true,
            request_id: RequestId("e".into()),
        }),
        backfills: vec![backfill()],
        backfill_wakeup: Some(CREATED),
        last_processed: CREATED,
        due_before_change: vec![occurrence()],
        search: Some(ScheduleSearch {
            wakeup: ScheduleWakeup::At(occurrence()),
            missed_since_processed: 5,
            preview_prefix: vec![CREATED],
            update_nominal: Some(CREATED),
            list_wakeup: Some(CREATED),
            last_tick: Some(CREATED),
            clock: Some(ScheduleClock {
                here: ClockReading {
                    through: 11,
                    offset: -12,
                    change: Some(ClockChange { at: 13, before: 14 }),
                },
                next: Some(ClockReading {
                    through: 15,
                    offset: 16,
                    change: None,
                }),
                before: vec![ClockReading {
                    through: 17,
                    offset: 18,
                    change: None,
                }],
                idle: vec![ClockStretch {
                    from: -19,
                    through: 20,
                }],
            }),
        }),
        applied: AppliedChanges {
            through: 6,
            pause_changes: 7,
            dropped: 8,
        },
    }
}

fn full_inbox() -> ScheduleInbox {
    let mut inbox = ScheduleInbox::new("create");
    inbox.accept_trigger(trigger());
    inbox.accept_backfill(backfill());
    inbox.accept_pause(SchedulePause {
        paused: true,
        note: "p".into(),
    });
    inbox.accept_replacement(ScheduleReplacement {
        definition: definition(ScheduleSpec::default(), 1, "u"),
        search_attributes: Some(SearchAttributes::default()),
    });
    inbox.request_refresh();
    inbox.requests.remember("update");
    inbox
}

fn full_listing() -> ScheduleListing {
    ScheduleListing {
        paused: true,
        search_attributes: SearchAttributes(BTreeMap::from([(
            "B".into(),
            SearchAttrValue::Bool(true),
        )])),
        recent_actions: vec![action_result("r".into())],
        future_action_times: vec![CREATED],
        definition: LargeValue::new(ListedDefinition {
            workflow_type: WorkflowType("t".into()),
            notes: "n".into(),
            spec: spec(),
        }),
        memo: LargeValue::new(Memo::default()),
    }
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

// Rows outlive the code that wrote them, so these bytes may never change. A new layout
// takes a new number and new fixtures.
#[test]
fn the_documents_keep_their_bytes() {
    let (record, inbox, listing) = (full_record(), full_inbox(), full_listing());
    let documents = [
        encode_record(&record).unwrap(),
        encode_inbox(&inbox).unwrap(),
        encode_document(LISTING_LAYOUT, &listing).unwrap(),
    ];
    let fixtures = [
        include_str!("tests/record-1.hex").trim_end(),
        include_str!("tests/inbox-1.hex").trim_end(),
        include_str!("tests/listing-1.hex").trim_end(),
    ];
    assert_eq!(documents.each_ref().map(|bytes| hex(bytes)), fixtures);
    assert_eq!(decode_record(&documents[0]).unwrap(), record);
    assert_eq!(decode_inbox(&documents[1]).unwrap(), inbox);
    assert_eq!(decode_listing(&documents[2]).unwrap(), listing);
}

// The second layout is the first with these parts after it, so the bytes above are all of a
// document without any, and one of the first layout reads as such.
#[test]
fn what_only_describe_shows_follows_the_bytes_of_its_document() {
    let (mut record, mut inbox) = (full_record(), full_inbox());
    record.definition.described = described(3);
    let update = inbox.replaced_definition_mut().expect("an update waits");
    update.described = described(3);
    let documents = [
        encode_record(&record).unwrap(),
        encode_inbox(&inbox).unwrap(),
    ];
    let fixtures = [
        include_str!("tests/record-1.hex").trim_end(),
        include_str!("tests/inbox-1.hex").trim_end(),
    ];
    // It is inside the document, and has three bytes.
    let expected = fixtures.map(|first| format!("02{}0003090909", &first[2..]));
    assert_eq!(documents.each_ref().map(|bytes| hex(bytes)), expected);
    assert_eq!(decode_record(&documents[0]).unwrap(), record);
    assert_eq!(decode_inbox(&documents[1]).unwrap(), inbox);

    // Nothing but an update brings an inbox an action.
    let empty = ScheduleInbox::new("create");
    let pair = (&empty, described(3).unwrap());
    let error = decode_inbox(&encode_document(DESCRIBED_LAYOUT, &pair).unwrap()).unwrap_err();
    assert!(!error.is::<NewerLayoutError>());
}

// It has the fields of any other action, so it needs no layout of its own.
#[test]
fn a_missing_action_keeps_its_bytes_and_the_first_layout() {
    let absent = StartWorkflowAction::absent();
    assert_eq!(postcard::to_allocvec(&absent).unwrap(), [0; 14]);
    assert!(absent.is_absent() && !action(0).is_absent());
    let mut record = full_record();
    record.definition.action = LargeValue::new(absent);
    let bytes = encode_record(&record).unwrap();
    assert_eq!(bytes[0], 1);
    assert_eq!(decode_record(&bytes).unwrap(), record);
}

#[test]
fn the_variants_keep_their_places() {
    let policies = [
        OverlapPolicy::Skip,
        OverlapPolicy::BufferOne,
        OverlapPolicy::BufferAll,
        OverlapPolicy::CancelOther,
        OverlapPolicy::TerminateOther,
        OverlapPolicy::AllowAll,
    ];
    assert_eq!(
        postcard::to_allocvec(&policies).unwrap(),
        [0, 1, 2, 3, 4, 5]
    );
    let statuses = [
        ScheduledRunStatus::Running,
        ScheduledRunStatus::Completed,
        ScheduledRunStatus::Failed,
        ScheduledRunStatus::Cancelled,
        ScheduledRunStatus::Terminated,
        ScheduledRunStatus::ContinuedAsNew,
        ScheduledRunStatus::TimedOut,
        ScheduledRunStatus::StartFailed,
    ];
    let bytes = postcard::to_allocvec(&statuses).unwrap();
    assert_eq!(bytes, [0, 1, 2, 3, 4, 5, 6, 7]);
    let (from, through) = (CREATED, CREATED);
    let wakeups = [
        ScheduleWakeup::Unsearched,
        ScheduleWakeup::At(occurrence()),
        ScheduleWakeup::Ahead {
            from,
            through,
            excluded: 1,
        },
        ScheduleWakeup::Exhausted,
        ScheduleWakeup::LimitExceeded,
    ];
    for (place, wakeup) in (0..).zip(wakeups) {
        assert_eq!(postcard::to_allocvec(&wakeup).unwrap()[0], place);
    }
}

#[test]
fn a_document_of_a_newer_release_is_told_from_a_damaged_one() {
    let plain = full_inbox();
    let mut with_described = plain.clone();
    let update = with_described.replaced_definition_mut();
    update.expect("an update waits").described = described(3);
    for inbox in [plain, with_described] {
        let bytes = encode_inbox(&inbox).unwrap();
        let mut newer = bytes.clone();
        newer[0] = DESCRIBED_LAYOUT + 1;
        let error = decode_inbox(&newer).unwrap_err();
        assert_eq!(
            error.downcast_ref(),
            Some(&NewerLayoutError {
                found: DESCRIBED_LAYOUT + 1,
                known: DESCRIBED_LAYOUT,
            })
        );
        let mut longer = bytes.clone();
        longer.push(0);
        for damaged in [&[][..], &[0][..], &bytes[..bytes.len() - 1], &longer[..]] {
            let error = decode_inbox(damaged).unwrap_err();
            assert!(!error.is::<NewerLayoutError>());
        }
    }
}

// Stored rows depend on these numbers, so they may never change.
#[test]
fn the_wake_buckets_keep_their_schedules() {
    let namespace_id = NamespaceId(Uuid::from_bytes(*b"0123456789abcdef"));
    let bucket = |schedule_id: &str| {
        wake_bucket(&ScheduleName {
            namespace_id,
            schedule_id: schedule_id.to_owned(),
        })
    };
    assert_eq!(bucket(""), 15);
    assert_eq!(bucket("nightly"), 1);
    assert_eq!(bucket("ü"), 8);
    assert_eq!(bucket(&"b".repeat(977)), 12);
}

#[test]
fn due_schedules_begin_at_the_owners_bucket() {
    let due = |bucket, second| DueSchedule {
        bucket,
        found: FoundSchedule {
            name: ScheduleName {
                namespace_id: NamespaceId(Uuid::nil()),
                schedule_id: format!("{bucket}-{second}"),
            },
            key: Uuid::from_u64_pair(u64::from(bucket as u16), second as u64),
            due_since: Some(CREATED + Duration::seconds(second)),
        },
    };
    // The bucket of "node-a" is 6.
    let found = vec![due(5, 0), due(7, 2), due(6, 9), due(7, 1), due(15, 0)];
    let order: Vec<_> = order_due("node-a", Vec::new(), found)
        .into_iter()
        .map(|found| found.name.schedule_id)
        .collect();
    assert_eq!(order, ["6-9", "7-1", "7-2", "15-0", "5-0"]);
}

// Stored rows depend on these numbers, so they may never change.
#[test]
fn a_node_keeps_its_number() {
    assert_eq!(node_number(""), -7248);
    assert_eq!(node_number("abc"), -17_800);
}

// It is tried again after a minute, and not sooner because of the attempt.
#[test]
fn a_schedule_that_can_not_be_read_is_put_off_and_not_claimed() {
    let name = ScheduleName {
        namespace_id: NamespaceId(Uuid::nil()),
        schedule_id: "s".into(),
    };
    let definition = definition(spec(), 10, "");
    let mut stored = row(&StoredSchedule {
        name: name.clone(),
        head: head(),
        listing: listing(&definition, memo(10)),
        record: record(definition, memo(10)),
        inbox: ScheduleInbox::new("create"),
    });
    stored.documents.record[0] = u8::MAX;
    let minute = CREATED + UNREADABLE_SCHEDULE_WAIT;
    let hour = CREATED + Duration::HOUR;
    for (wake_at, expected) in [
        (Some(CREATED), Some(minute)),
        (Some(hour), Some(hour)),
        (None, None),
    ] {
        stored.head.wake_at = wake_at;
        stored.head.asked_at = Some(CREATED);
        let Decision::Write(write, Err(error)) = decide_claim(&name, "a", Some(stored.clone()))
        else {
            panic!("the record is damaged");
        };
        assert!(error.is::<NewerLayoutError>());
        let expected = ScheduleHead {
            wake_at: expected,
            asked_at: None,
            ..stored.head.clone()
        };
        assert_eq!(write.head, expected);
    }
}

#[test]
fn a_value_moves_outside_when_it_is_large() {
    // The layout and a length of three bytes come before the text.
    let largest = LargeValue::new("x".repeat(INLINE_VALUE_BYTES - 4));
    assert_eq!(largest.outside_bytes(), 0);
    let text = "x".repeat(INLINE_VALUE_BYTES);
    let outside = LargeValue::new(text.clone());
    let id = Uuid::from_u128(0xc568_c6a4_6be3_b19e_ea5d_0594_5115_6c01);
    let place = outside.outside().unwrap();
    assert_eq!((place.id, place.bytes, place.parts), (id, 65_540, 1));
    assert_eq!(outside, LargeValue::new(text));

    // The document has only the place, and the store puts the value back.
    let document = postcard::to_allocvec(&outside).unwrap();
    assert!(document.len() < 32);
    let mut read: LargeValue<String> = postcard::from_bytes(&document).unwrap();
    assert_eq!((read.get(), &read), (None, &outside));
    let bytes = outside.encoded().unwrap();
    let parts = ValueParts::from([(id, vec![(1, bytes)])]);
    fill_values([&mut read as &mut dyn StoredValue], &parts).unwrap();
    assert_eq!(read.get(), outside.get());
    let missing = fill_values([&mut read as &mut dyn StoredValue], &ValueParts::new());
    assert!(missing.is_err());
}

#[test]
fn a_write_adds_what_is_new_and_removes_what_is_left() {
    let [one, two, three] = ["1", "2", "3"].map(|text| LargeValue::new(text.repeat(70_000)));
    let id = |value: &LargeValue<String>| value.outside().unwrap().id;
    let small = LargeValue::new(String::new());
    let stored = BTreeSet::from([id(&one), id(&two)]);
    let named: [&dyn StoredValue; 4] = [&two, &three, &three, &small];
    let changes = ValueChanges::between(&stored, named).unwrap();
    let added: Vec<_> = changes.added.iter().map(|(id, _)| *id).collect();
    assert_eq!((added, changes.removed), (vec![id(&three)], vec![id(&one)]));

    // A value that was never read can stay, but it can't be stored.
    let document = postcard::to_allocvec(&two).unwrap();
    let unread: LargeValue<String> = postcard::from_bytes(&document).unwrap();
    let unread = [&unread as &dyn StoredValue];
    let kept = ValueChanges::between(&stored, unread).unwrap();
    assert!(kept.added.is_empty());
    assert!(ValueChanges::between(&BTreeSet::new(), unread).is_err());
}

#[test]
fn the_inbox_counts_what_it_has_no_room_for() {
    let mut inbox = ScheduleInbox::new("");
    for _ in 0..SCHEDULE_INBOX_LIMIT + 2 {
        inbox.accept_trigger(trigger());
        inbox.accept_backfill(backfill());
    }
    assert_eq!(inbox.triggers().count(), SCHEDULE_INBOX_LIMIT);
    assert_eq!(inbox.backfills().count(), SCHEDULE_INBOX_LIMIT);
    assert_eq!(inbox.dropped(), 4);
    let applied = inbox.applied();
    inbox.remove_applied(&applied);
    assert!(inbox.is_empty(&applied));
    // With room again, and the total kept, the next record counts only what is new.
    inbox.accept_trigger(trigger());
    assert_eq!((inbox.triggers().count(), inbox.dropped()), (1, 4));
    assert!(!inbox.is_empty(&applied));
}

#[test]
fn an_inbox_shows_a_pause_only_after_the_last_update() {
    let mut inbox = ScheduleInbox::new("");
    accept(&mut inbox, &[Change::Replace(None), Change::Pause(true)]);
    assert!(inbox.pause().is_some_and(|pause| pause.paused));
    accept(&mut inbox, &[Change::Replace(None)]);
    assert_eq!(inbox.pause(), None);
    accept(&mut inbox, &[Change::Pause(false)]);
    assert!(inbox.pause().is_some_and(|pause| !pause.paused));
    // The token has moved for each of them.
    assert_eq!(inbox.pause_changes(), 2);

    // Once the update is applied, it hides no later pause.
    let applied = inbox.applied();
    inbox.remove_applied(&applied);
    assert_eq!((inbox.pause(), inbox.replacement()), (None, None));
    accept(&mut inbox, &[Change::Pause(true)]);
    assert!(inbox.pause().is_some());
}

#[test]
fn an_update_keeps_the_attributes_of_the_one_that_waits_unless_it_has_some() {
    let update = |attributes: Option<&SearchAttributes>| ScheduleReplacement {
        definition: definition(ScheduleSpec::default(), 0, ""),
        search_attributes: attributes.cloned(),
    };
    let attributes = full_listing().search_attributes;
    let waiting = |inbox: &ScheduleInbox| {
        let waiting = inbox.replacement().expect("an update waits");
        waiting.search_attributes.clone()
    };
    let mut inbox = ScheduleInbox::new("");
    inbox.accept_replacement(update(None));
    assert_eq!(waiting(&inbox), None);
    inbox.accept_replacement(update(Some(&attributes)));
    inbox.accept_replacement(update(None));
    assert_eq!(waiting(&inbox), Some(attributes.clone()));
    // None at all is an answer too: it removes them.
    let none = SearchAttributes::default();
    inbox.accept_replacement(update(Some(&none)));
    inbox.accept_replacement(update(None));
    assert_eq!(waiting(&inbox), Some(none));

    // Those of an applied one are in the record.
    let applied = inbox.applied();
    inbox.remove_applied(&applied);
    inbox.accept_replacement(update(None));
    assert_eq!(waiting(&inbox), None);
}

#[test]
fn a_schedule_remembers_its_last_requests() {
    let mut requests = AcceptedRequests::new("create");
    requests.remember("");
    for number in 0..=SCHEDULE_REQUEST_LIMIT {
        requests.remember(&number.to_string());
    }
    assert!(!requests.changed("0"));
    assert!(requests.changed("1") && requests.changed("64"));
    assert!(requests.created("create") && !requests.changed("create"));
    assert!(!AcceptedRequests::new("").created(""));
    assert!(!requests.changed(""));
}

#[derive(Clone, Debug)]
enum Change {
    Trigger,
    Backfill,
    Pause(bool),
    /// With the size of what only describe shows of the action, if there is any.
    Replace(Option<usize>),
    Refresh,
}

fn changes() -> impl Strategy<Value = Vec<Change>> {
    let change = prop_oneof![
        Just(Change::Trigger),
        Just(Change::Backfill),
        any::<bool>().prop_map(Change::Pause),
        prop::option::of(0..150_000usize).prop_map(Change::Replace),
        Just(Change::Refresh),
    ];
    prop::collection::vec(change, 0..8)
}

fn accept(inbox: &mut ScheduleInbox, changes: &[Change]) {
    for change in changes {
        match change {
            Change::Trigger => inbox.accept_trigger(trigger()),
            Change::Backfill => inbox.accept_backfill(backfill()),
            Change::Pause(paused) => inbox.accept_pause(SchedulePause {
                paused: *paused,
                note: String::new(),
            }),
            Change::Replace(bytes) => inbox.accept_replacement(ScheduleReplacement {
                definition: ScheduleDefinition {
                    described: bytes.and_then(described),
                    ..definition(ScheduleSpec::default(), 0, "")
                },
                search_attributes: None,
            }),
            Change::Refresh => inbox.request_refresh(),
        }
    }
}

fn time() -> impl Strategy<Value = OffsetDateTime> {
    (0..253_402_300_799i64, 0..1_000_000_000i64).prop_map(|(seconds, nanoseconds)| {
        OffsetDateTime::UNIX_EPOCH + Duration::seconds(seconds) + Duration::nanoseconds(nanoseconds)
    })
}

prop_compose! {
    fn occurrences()(
        times in prop::collection::vec((time(), time()), 0..4),
    ) -> Vec<ScheduleOccurrence> {
        let occurrence = |(nominal, scheduled)| ScheduleOccurrence { nominal, scheduled };
        times.into_iter().map(occurrence).collect()
    }
}

fn search_state() -> impl Strategy<Value = ScheduleSearch> {
    let wakeup = prop_oneof![
        Just(ScheduleWakeup::Unsearched),
        Just(ScheduleWakeup::Exhausted),
        Just(ScheduleWakeup::LimitExceeded),
        (time(), time()).prop_map(|(nominal, scheduled)| {
            ScheduleWakeup::At(ScheduleOccurrence { nominal, scheduled })
        }),
        (time(), time(), any::<u64>()).prop_map(|(from, through, excluded)| {
            ScheduleWakeup::Ahead {
                from,
                through,
                excluded,
            }
        }),
    ];
    let option = || prop::option::of(time());
    let prefix = prop::collection::vec(time(), 0..10);
    let change = prop::option::of(any::<(i64, i32)>());
    let change = change.prop_map(|change| change.map(|(at, before)| ClockChange { at, before }));
    let reading =
        (any::<i64>(), any::<i32>(), change).prop_map(|(through, offset, change)| ClockReading {
            through,
            offset,
            change,
        });
    let next = prop::option::of(reading.clone());
    let before = prop::collection::vec(reading.clone(), 0..3);
    let stretch = any::<(i64, i64)>().prop_map(|(from, through)| ClockStretch { from, through });
    let idle = prop::collection::vec(stretch, 0..3);
    let clock =
        (reading, next, before, idle).prop_map(|(here, next, before, idle)| ScheduleClock {
            here,
            next,
            before,
            idle,
        });
    let clock = prop::option::of(clock);
    (
        wakeup,
        any::<i64>(),
        prefix,
        option(),
        option(),
        option(),
        clock,
    )
        .prop_map(
            |(
                wakeup,
                missed_since_processed,
                preview_prefix,
                update_nominal,
                list_wakeup,
                last_tick,
                clock,
            )| {
                ScheduleSearch {
                    wakeup,
                    missed_since_processed,
                    preview_prefix,
                    update_nominal,
                    list_wakeup,
                    last_tick,
                    clock,
                }
            },
        )
}

proptest! {
    // Each case encodes values of up to 150 KB several times.
    #![proptest_config(ProptestConfig::with_cases(64))]

    // Feature: v132-lifecycle-fidelity, Property 45: a stored schedule reads back as it was
    // written, whatever is in it and wherever its values are kept.
    #[test]
    fn a_stored_schedule_reads_back_as_written(
        (input, notes, memo_bytes) in (0..150_000usize, 0..150_000usize, 0..150_000usize),
        described_bytes in prop::option::of(0..150_000usize),
        (last_processed, update_time) in (time(), prop::option::of(time())),
        due_before_change in occurrences(),
        search in prop::option::of(search_state()),
        counts in any::<(i64, i64, i64, i64)>(),
        (through, pause_changes, dropped) in any::<(u64, u64, u64)>(),
        changes in changes(),
    ) {
        let definition = ScheduleDefinition {
            described: described_bytes.and_then(described),
            ..definition(spec(), input, &"n".repeat(notes))
        };
        let memo = memo(memo_bytes);
        let record = ScheduleRecord {
            last_processed,
            update_time,
            due_before_change,
            search,
            counts: ScheduleCounts {
                actions: counts.0,
                missed_catchup_window: counts.1,
                overlap_skipped: counts.2,
                buffer_dropped: counts.3,
            },
            applied: AppliedChanges { through, pause_changes, dropped },
            ..record(definition.clone(), memo.clone())
        };
        let mut inbox = ScheduleInbox::new("create");
        accept(&mut inbox, &changes);
        let listing = listing(&definition, memo);
        let values = all_values(&record, &inbox, &listing);
        let changes = ValueChanges::between(&BTreeSet::new(), values).unwrap();
        let parts = |bytes: &[u8]| {
            numbered_parts(bytes).map(|(number, data)| (number, data.to_vec())).collect()
        };
        let row = ScheduleRow {
            head: head(),
            deleted: false,
            documents: ScheduleDocuments {
                record: encode_record(&record).unwrap(),
                inbox: encode_inbox(&inbox).unwrap(),
                listing: encode_document(LISTING_LAYOUT, &listing).unwrap(),
            },
            values: changes.added.iter().map(|(id, bytes)| (*id, parts(bytes))).collect(),
        };
        let name = ScheduleName {
            namespace_id: NamespaceId(Uuid::nil()),
            schedule_id: "s".into(),
        };
        let read = row.decode(&name).unwrap();
        // Equality looks at where a large value is, so look at the value too.
        prop_assert_eq!(read.record.memo.get(), record.memo.get());
        prop_assert_eq!(read.record.definition.action.get(), record.definition.action.get());
        prop_assert_eq!(read.listing.definition.get(), listing.definition.get());
        let value = |definition: &ScheduleDefinition| {
            definition.described.as_ref().map(|value| value.get().cloned())
        };
        prop_assert_eq!(value(&read.record.definition), value(&record.definition));
        let update = |inbox: &ScheduleInbox| inbox.replacement().map(|new| value(&new.definition));
        prop_assert_eq!(update(&read.inbox), update(&inbox));
        prop_assert_eq!((read.record, read.inbox, read.listing), (record, inbox, listing));
    }
}

proptest! {
    // Feature: v132-lifecycle-fidelity, Property 46: a node that takes changes while more
    // arrive, and that can't tell whether its write was made, applies each once.
    #[test]
    fn each_accepted_change_is_applied_once(
        rounds in prop::collection::vec((changes(), changes(), any::<bool>(), any::<bool>()), 1..6),
    ) {
        let mut inbox = ScheduleInbox::new("create");
        let mut applied = AppliedChanges::default();
        let (mut taken, mut pauses) = (Vec::new(), 0);
        let mut accepted = 0;
        let mut accepted_pauses = 0;
        for (before, during, lost, made) in rounds {
            accept(&mut inbox, &before);
            // The node applies what it read.
            let mut held = inbox.clone();
            let triggers = held.triggers.iter().map(|(number, _)| *number);
            let ranges = held.backfills.iter().map(|(number, _)| *number);
            let took: Vec<u64> = triggers.chain(ranges).collect();
            let paused = held.pause_changes() - applied.pause_changes;
            let next = held.applied();
            held.remove_applied(&next);
            // A request changes the stored inbox, so the node's write is refused. It takes
            // the stored inbox and removes what it has applied. If its write is made but the
            // answer is lost, it does the same again.
            accept(&mut inbox, &during);
            if lost && made {
                inbox.remove_applied(&next);
            }
            inbox.remove_applied(&next);
            taken.extend(took);
            pauses += paused;
            applied = next;
            let changes = before.iter().chain(&during);
            for change in changes {
                accepted += usize::from(matches!(change, Change::Trigger | Change::Backfill));
                accepted_pauses += u64::from(matches!(change, Change::Pause(_)));
            }
        }
        taken.extend(inbox.triggers.iter().map(|(number, _)| *number));
        taken.extend(inbox.backfills.iter().map(|(number, _)| *number));
        pauses += inbox.pause_changes() - applied.pause_changes;
        let distinct: BTreeSet<_> = taken.iter().collect();
        prop_assert_eq!((taken.len(), distinct.len()), (accepted, accepted));
        prop_assert_eq!(pauses, accepted_pauses);
    }
}

proptest! {
    // Each case encodes and hashes some 30 MiB.
    #![proptest_config(ProptestConfig::with_cases(16))]

    // Feature: v132-lifecycle-fidelity, Property 47: the largest legal schedule fits its row,
    // and every write of it fits one transaction.
    #[test]
    fn the_largest_schedule_fits_its_row_and_each_write_a_transaction(
        split in 0..=REQUEST_BYTES,
        rest in prop_oneof![Just(Rest::Notes), Just(Rest::Spec), Just(Rest::Described)],
        new_split in 0..=REQUEST_BYTES,
    ) {
        let name = ScheduleName { namespace_id: NamespaceId(Uuid::nil()), schedule_id: "s".into() };
        let new = largest_schedule(name, largest_definition(split, rest));
        let mut stored = BTreeSet::new();
        let Decision::Write(write, _) = decide_create(&new, None, None, CREATED).unwrap() else {
            panic!("nothing is there");
        };
        check_write(&write, &mut stored)?;
        let mut schedule = StoredSchedule {
            name: new.name,
            head: head(),
            record: new.record,
            inbox: new.inbox,
            listing: new.listing,
        };

        // An update replaces every part of the definition while a list still shows the old.
        // Another one replaces that before anybody has applied it.
        for split in [new_split, REQUEST_BYTES - new_split] {
            schedule.inbox.accept_replacement(ScheduleReplacement {
                definition: largest_definition(split, rest),
                search_attributes: Some(schedule.record.search_attributes.clone()),
            });
            let held = row(&schedule);
            let Decision::Write(write, _) = decide_accept(&schedule, None, Some(&held)).unwrap()
            else {
                panic!("the version is right");
            };
            check_write(&write, &mut stored)?;
        }

        // Its node applies it in the commit that also stores a run's result and failure.
        let claim = LeaseClaim { owner: "a".into(), epoch: 1 };
        apply_largest_update(&mut schedule);
        let held = row(&schedule);
        let Decision::Write(write, _) =
            decide_commit(&schedule, &claim, ScheduleHandover::Keep, Some(&held)).unwrap()
        else {
            panic!("the lease is held");
        };
        check_write(&write, &mut stored)?;
    }
}

/// Where the largest definition has what is not in its input.
#[derive(Clone, Copy, Debug)]
enum Rest {
    Notes,
    Spec,
    Described,
}

/// v1.32.0 lets search attributes take 40 KiB together
/// (`frontend.searchAttributesTotalSizeLimit`, `common/dynamicconfig/constants.go @ v1.32.0`).
const ATTRIBUTES_BYTES: usize = 40 * 1024;

/// A definition as large as a request may be, with `input` bytes in its input.
fn largest_definition(input: usize, rest: Rest) -> ScheduleDefinition {
    let left = REQUEST_BYTES - input;
    match rest {
        Rest::Notes => definition(spec(), input, &"c".repeat(left)),
        Rest::Spec => {
            let mut spec = spec();
            spec.structured_calendars[0].comment = "c".repeat(left);
            definition(spec, input, "")
        }
        // The action's search attributes can be in here a second time, as they were spelled.
        Rest::Described => ScheduleDefinition {
            described: described(left + ATTRIBUTES_BYTES),
            ..definition(spec(), input, "")
        },
    }
}

/// A schedule with `definition` in which everything else is as large as it can be.
fn largest_schedule(name: ScheduleName, definition: ScheduleDefinition) -> NewSchedule {
    let id = "i".repeat(ID_BYTES);
    let text = SearchAttrValue::Keyword("k".repeat(ATTRIBUTES_BYTES));
    let attributes = SearchAttributes(BTreeMap::from([("A".into(), text)]));
    let memo = memo(REQUEST_BYTES);
    let mut listing = listing(&definition, memo.clone());
    listing.search_attributes = attributes.clone();
    listing.recent_actions = vec![action_result(id.clone()); 5];
    listing.future_action_times = vec![CREATED; 5];
    let mut record = record(definition, memo);
    record.search_attributes = attributes;
    record.namespace = id.clone();
    record.recent_actions = vec![action_result(id.clone()); 10];
    record.running_workflows = vec![run(id.clone()); 2];
    record.buffered_actions = vec![buffered(); 1000];
    record.starting = vec![
        DecidedStart {
            action: buffered(),
            request_id: RequestId(Uuid::max().to_string()),
            run_id: RunId(Uuid::max()),
            tracked: true,
        };
        1000
    ];
    record.backfills = vec![backfill(); 1000];
    record.due_before_change = vec![occurrence(); 1000];
    record.search = full_record().search.map(|search| ScheduleSearch {
        preview_prefix: vec![CREATED; 10],
        ..search
    });
    let mut inbox = ScheduleInbox::new(&id);
    for _ in 0..SCHEDULE_INBOX_LIMIT {
        inbox.accept_trigger(trigger());
        inbox.accept_backfill(backfill());
    }
    inbox.accept_pause(SchedulePause {
        paused: true,
        note: id.clone(),
    });
    for _ in 0..SCHEDULE_REQUEST_LIMIT {
        inbox.requests.remember(&id);
    }
    NewSchedule {
        name,
        key: Uuid::new_v4(),
        conflict_token: 1,
        record,
        inbox,
        listing,
    }
}

/// Apply the waiting update, as its node does, and add the largest result and failure.
fn apply_largest_update(schedule: &mut StoredSchedule) {
    let waiting = schedule.inbox.replacement().expect("an update waits");
    let new = waiting.definition.clone();
    let applied = schedule.inbox.applied();
    schedule.inbox.remove_applied(&applied);
    schedule.record.applied = applied;
    schedule.listing.definition = listing(&new, schedule.listing.memo.clone()).definition;
    schedule.record.definition = new;
    let result = Payloads(vec![payload(REQUEST_BYTES)]);
    schedule.record.last_completion_result = Some(LargeValue::new(result));
    schedule.record.continued_failure = Some(LargeValue::new(payload(REQUEST_BYTES)));
}

fn head() -> ScheduleHead {
    let mut lease = RecordLease::default();
    lease.claim("a", CREATED);
    ScheduleHead {
        key: Uuid::nil(),
        version: 1,
        conflict_token: 1,
        wake_at: None,
        asked_at: None,
        lease,
        store_time: CREATED,
    }
}

fn row(schedule: &StoredSchedule) -> ScheduleRow {
    ScheduleRow {
        head: schedule.head.clone(),
        deleted: false,
        documents: ScheduleDocuments {
            record: encode_record(&schedule.record).unwrap(),
            inbox: encode_inbox(&schedule.inbox).unwrap(),
            listing: encode_document(LISTING_LAYOUT, &schedule.listing).unwrap(),
        },
        values: ValueParts::new(),
    }
}

/// Check one transaction against DSQL's limits, and make its value changes.
fn check_write(write: &RowWrite<'_>, stored: &mut BTreeSet<Uuid>) -> Result<(), TestCaseError> {
    let columns = [&write.record, &write.inbox, &write.listing];
    let columns: Vec<_> = columns.into_iter().flatten().map(Vec::len).collect();
    for bytes in &columns {
        prop_assert!(*bytes <= PART_BYTES, "a column has {bytes} bytes");
    }
    let changes = write.value_changes(stored).unwrap();
    let mut cost = WriteCost::write(columns.iter().sum());
    for (_, bytes) in &changes.added {
        for (_, part) in numbered_parts(bytes) {
            cost.rows += 1;
            cost.bytes += part.len();
        }
    }
    cost.rows += changes.removed.len() * numbered_parts(&vec![0; 2 * REQUEST_BYTES]).count();
    prop_assert!(cost.rows <= DSQL_MAX_ROWS_PER_TRANSACTION, "{cost:?}");
    prop_assert!(
        cost.bytes <= DSQL_MEASURED_BYTES_PER_TRANSACTION,
        "{cost:?}"
    );
    stored.extend(changes.added.iter().map(|(id, _)| *id));
    stored.retain(|id| !changes.removed.contains(id));
    Ok(())
}
