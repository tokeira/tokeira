//! Schedule compilation from admission through both wire projections.

use super::*;
use proto_schedule::{CalendarSpec, IntervalSpec, ScheduleSpec, StructuredCalendarSpec};
use tokeira_projection::EmptyVisibilityApi;

fn crons(strings: &[&str]) -> ScheduleSpec {
    ScheduleSpec {
        cron_string: strings.iter().map(|s| (*s).into()).collect(),
        ..Default::default()
    }
}

fn daily() -> StructuredCalendarSpec {
    StructuredCalendarSpec {
        second: ranges(0, 0, 1),
        minute: ranges(0, 0, 1),
        hour: ranges(0, 0, 1),
        day_of_month: ranges(1, 31, 1),
        month: ranges(1, 12, 1),
        day_of_week: ranges(0, 6, 1),
        ..Default::default()
    }
}

async fn round_trip(input: ScheduleSpec, expected: ScheduleSpec) {
    let namespace = tokeira_types::DEFAULT_NAMESPACE_ID;
    let now = OffsetDateTime::UNIX_EPOCH;
    let store = domain::ScheduleStore::default();
    let mut create = create_request("s");
    create.schedule.as_mut().unwrap().spec = Some(input.clone());
    let attributes = admit_create_schedule_request(&EmptyVisibilityApi, namespace, &mut create)
        .await
        .unwrap();
    let (_, id, entry, _) =
        create_schedule_with_attributes(create, namespace, now, Some(attributes)).unwrap();
    store.create(entry).await.unwrap();
    let check = async || {
        let stored = store.describe(namespace, &id).await.unwrap();
        let response = describe_schedule_response_to_proto(&stored);
        assert_eq!(
            response.schedule.unwrap().spec.as_ref(),
            Some(&expected),
            "{input:?}"
        );
        let (page, _) = store.list_page(namespace, 10, &[], None).await.unwrap();
        let response = list_schedules_response_to_proto(page, None);
        assert_eq!(
            response.schedules[0].info.as_ref().unwrap().spec.as_ref(),
            Some(&expected),
            "{input:?}"
        );
    };
    check().await;
    let mut update = update_request();
    update.schedule.as_mut().unwrap().spec = Some(input.clone());
    let attributes = admit_update_schedule_request(&EmptyVisibilityApi, namespace, &mut update)
        .await
        .unwrap();
    let (_, _, _, replacement) =
        update_schedule_with_attributes(update, namespace, now, Some(attributes)).unwrap();
    // A store of its own takes the update's definition as a new schedule's.
    store.delete(namespace, &id).await.unwrap();
    store.create(replacement).await.unwrap();
    check().await;
}

#[tokio::test]
async fn calendar_names_sunday_steps_and_exclusions_round_trip_in_order() {
    let cal = CalendarSpec {
        month: " JaNu-Apr ".into(),
        day_of_week: "We-7/2,7,1-7,FRİ".into(),
        minute: " 1/4 ".into(),
        hour: "  ".into(),
        comment: " keep ".into(),
        ..Default::default()
    };
    let expected = StructuredCalendarSpec {
        minute: ranges(1, 59, 4),
        month: ranges(1, 4, 1),
        day_of_week: [
            ranges(0, 0, 1),
            ranges(3, 6, 2),
            ranges(0, 0, 1),
            ranges(1, 6, 1),
            ranges(5, 5, 1),
        ]
        .concat(),
        comment: " keep ".into(),
        ..daily()
    };
    #[allow(deprecated)] // Legacy exclusion strings use the same parser.
    let input = ScheduleSpec {
        structured_calendar: vec![go_daily()],
        calendar: vec![cal.clone()],
        exclude_calendar: vec![cal],
        ..crons(&["0 0 * * *"])
    };
    round_trip(
        input,
        ScheduleSpec {
            structured_calendar: vec![daily(), expected.clone(), daily()],
            exclude_structured_calendar: vec![expected],
            ..Default::default()
        },
    )
    .await;
}

#[tokio::test]
async fn five_six_and_seven_fields_keep_the_zone_comment_and_year() {
    for (text, second, year) in [
        (
            " TZ=Europe/London 5 3 1 sep su # first # second ",
            0,
            vec![],
        ),
        (
            "CRON_TZ=Europe/London 5 3 1 SEPT SunDay 2000-2100/4 # first # second",
            0,
            ranges(2000, 2100, 4),
        ),
        (
            "TZ=Europe/London 9 5\t3 1 september 7 2100#first # second",
            9,
            ranges(2100, 2100, 1),
        ),
    ] {
        round_trip(
            crons(&[text]),
            ScheduleSpec {
                timezone_name: "Europe/London".into(),
                structured_calendar: vec![StructuredCalendarSpec {
                    second: ranges(second, second, 1),
                    minute: ranges(5, 5, 1),
                    hour: ranges(3, 3, 1),
                    day_of_month: ranges(1, 1, 1),
                    month: ranges(9, 9, 1),
                    day_of_week: ranges(0, 0, 1),
                    year,
                    comment: "first # second".into(),
                }],
                ..Default::default()
            },
        )
        .await;
    }
}

#[tokio::test]
async fn descriptors_compile_as_calendars_with_an_unrestricted_year() {
    for (text, hour, day, month, weekday) in [
        ("@annually", 0, 1, 1, 6),
        ("@yearly", 0, 1, 1, 6),
        ("@monthly", 0, 1, 12, 6),
        ("@weekly", 0, 31, 12, 0),
        ("@daily", 0, 31, 12, 6),
        ("@midnight", 0, 31, 12, 6),
        ("@hourly", 23, 31, 12, 6),
    ] {
        round_trip(
            crons(&[&format!("TZ=UTC {text}")]),
            ScheduleSpec {
                timezone_name: "UTC".into(),
                structured_calendar: vec![StructuredCalendarSpec {
                    hour: ranges(0, hour, 1),
                    day_of_month: ranges(1, day, 1),
                    month: ranges(1, month, 1),
                    day_of_week: ranges(0, weekday, 1),
                    ..daily()
                }],
                ..Default::default()
            },
        )
        .await;
    }
}

#[tokio::test]
async fn intervals_preserve_phase_presence_and_ignore_their_prefix_and_comment() {
    let interval = |seconds, nanos, phase| IntervalSpec {
        interval: Some(ProtoDuration { seconds, nanos }),
        phase,
    };
    let original = interval(2, 0, None);
    let input = ScheduleSpec {
        interval: vec![original],
        timezone_name: "UTC".into(),
        ..crons(&[
            "TZ=Bad/Zone @every 1.5d30m/3h # ignore",
            "@every .5s500ms/",
            "@every 1s1ns/0",
            "@every 1.00000001d/1μs",
        ])
    };
    round_trip(
        input,
        ScheduleSpec {
            timezone_name: "UTC".into(),
            interval: vec![
                original,
                interval(
                    131400,
                    0,
                    Some(ProtoDuration {
                        seconds: 10800,
                        nanos: 0,
                    }),
                ),
                interval(1, 0, None),
                interval(1, 1, Some(ProtoDuration::default())),
                interval(
                    86400,
                    0,
                    Some(ProtoDuration {
                        seconds: 0,
                        nanos: 1000,
                    }),
                ),
            ],
            ..Default::default()
        },
    )
    .await;
}

fn reject(spec: ScheduleSpec, reason: &str) {
    for answer in spec_refusal(spec) {
        assert_eq!(
            answer,
            Err((
                tonic::Code::InvalidArgument,
                format!("Invalid schedule spec: {reason}")
            ))
        );
    }
}

#[test]
fn malformed_strings_report_the_first_fault_of_each_field_in_parse_order() {
    for (text, reason) in [
        ("TZ=UTC", "CronString has time zone but missing fields"),
        (
            "TZ=UTC\t@daily",
            "CronString has time zone but missing fields",
        ),
        ("@unknown", "CronString does not have 5-7 fields"),
        ("0 0 * * * * * *", "CronString does not have 5-7 fields"),
        (
            "1//b 1/ 5/0 0 13 lo 1999",
            "Second has too many slashes, Minute missing step value, Hour has invalid Step, DayOfWeek is not in range [0-7], DayOfMonth is not in range [1-31], Month is not in range [1-12], Year is not in range [2000-2100]",
        ),
        (
            "1-2-3 24-25 1 de 8 2101",
            "Minute has too many dashes, Hour Start is not in range [0-23], DayOfWeek is not in range [0-7], Month is not in range [1-12], Year is not in range [2000-2100]",
        ),
        (
            "0 0 1 Feb-Jan 3-8",
            "DayOfWeek End is before Start or not in range [0-7], Month End is before Start or not in range [1-12]",
        ),
        (
            "0 0 1 * Mon, Su",
            "DayOfWeek is not in range [0-7], Year is not in range [2000-2100]",
        ),
        ("*/x 0 * * *", "strconv.Atoi: parsing \"x\": invalid syntax"),
        (
            "*/9223372036854775808 0 * * *",
            "strconv.Atoi: parsing \"9223372036854775808\": value out of range",
        ),
        (
            "*/9223372036854775808x 0 * * *",
            "strconv.Atoi: parsing \"9223372036854775808x\": invalid syntax",
        ),
        (
            "*/18446744073709551616x 0 * * *",
            "strconv.Atoi: parsing \"18446744073709551616x\": value out of range",
        ),
        (
            "*/2147483648 0 * * *",
            "invalid calendar spec: Minute has invalid Step",
        ),
        ("0 JAN * * *", "Hour is not in range [0-23]"),
        ("TZ=Mars/Olympus @daily", "unknown time zone Mars/Olympus"),
    ] {
        reject(crons(&[text]), reason);
    }
    reject(
        ScheduleSpec {
            calendar: vec![CalendarSpec {
                hour: "1, 2".into(),
                year: "1970".into(),
                ..Default::default()
            }],
            ..crons(&["bad"])
        },
        "Hour is not in range [0-23], Year is not in range [2000-2100]",
    );
}

#[test]
fn every_reports_duration_errors_before_checking_interval_bounds() {
    for (text, reason) in [
        ("@every", "CronString does not have interval after @every"),
        (
            "@every\t1h",
            "CronString does not have interval after @every",
        ),
        ("@every  1h", "time: invalid duration \" 1h\""),
        ("@every 1h/2", "time: missing unit in duration \"2\""),
        (
            "@every 1d2w",
            "time: unknown unit \"w\" in duration \"24.000000h2w\"",
        ),
        (
            "@every 1h/1s/2s",
            "time: unknown unit \"s/\" in duration \"1s/2s\"",
        ),
        (
            "@every 9223372036854775808ns",
            "time: invalid duration \"9223372036854775808ns\"",
        ),
        ("@every 999ms", "interval is too small"),
        ("@every 1s/-1ns", "phase is negative"),
        ("@every 1h/60m", "phase cannot be greater than Interval"),
    ] {
        reject(crons(&[text]), reason);
    }
}

#[tokio::test]
async fn cron_zones_use_the_embedded_names_and_preserve_their_spelling() {
    for name in ["Factory", "US/Pacific", "UTC", "Local", ""] {
        let input = crons(&[
            &format!("CRON_TZ={name} @daily"),
            &format!("TZ={name} @daily"),
        ]);
        round_trip(
            input,
            ScheduleSpec {
                timezone_name: name.into(),
                structured_calendar: vec![daily(), daily()],
                ..Default::default()
            },
        )
        .await;
    }
    for name in ["us/pacific", "utc", "Etc/Unknown", "Mars/Olympus"] {
        let reason = format!("unknown time zone {name}");
        reject(crons(&[&format!("TZ={name} @daily")]), &reason);
        reject(
            ScheduleSpec {
                timezone_name: name.into(),
                ..crons(&["@daily"])
            },
            &reason,
        );
    }
}

proptest::proptest! {
    // Feature: v132-lifecycle-fidelity, Property 31
    // Either cron prefix gives the runtime the same calendar and exclusions as explicit fields.
    #[test]
    fn zoned_cron_and_calendar_produce_the_same_schedule(
        name in proptest::sample::select(vec![
            "Europe/London", "Europe/Dublin", "Australia/Lord_Howe", "Antarctica/Troll",
            "Asia/Beirut", "Pacific/Apia", "America/Havana", "Atlantic/Azores",
            "America/Santiago", "Africa/Cairo", "America/New_York",
        ]),
        step in 1..60,
        hour in proptest::option::of(0..24),
        excluded in proptest::option::of(0..24),
        year in 2010..=2035,
    ) {
        let exclude_structured_calendar: Vec<_> = excluded.into_iter().map(|h| StructuredCalendarSpec {
            minute: ranges(0, 59, 1),
            hour: ranges(h, h, 1),
            ..daily()
        }).collect();
        let expected = schedule_spec_to_domain(ScheduleSpec {
            timezone_name: name.into(),
            structured_calendar: vec![StructuredCalendarSpec {
                minute: ranges(0, 59, step),
                hour: hour.map_or_else(|| ranges(0, 23, 1), |h| ranges(h, h, 1)),
                year: ranges(year, year, 1),
                ..daily()
            }],
            exclude_structured_calendar: exclude_structured_calendar.clone(),
            ..Default::default()
        }).unwrap();
        let hours = hour.map_or_else(|| "*".to_string(), |h| h.to_string());
        for prefix in ["TZ", "CRON_TZ"] {
            let input = ScheduleSpec {
                exclude_structured_calendar: exclude_structured_calendar.clone(),
                ..crons(&[&format!("{prefix}={name} */{step} {hours} * * * {year}")])
            };
            proptest::prop_assert_eq!(&schedule_spec_to_domain(input).unwrap(), &expected);
        }
    }
}

#[test]
fn conflicting_zone_names_precede_structured_validation_and_zone_loading() {
    let reason = "conflicting timezone names";
    for input in [
        crons(&["TZ=UTC @weekly", "@daily"]),
        crons(&["TZ=UTC @weekly", "TZ=UTC @every 5s"]),
        crons(&["TZ=Bad/Zone @daily", "CRON_TZ=UTC @hourly"]),
        ScheduleSpec {
            timezone_name: "Europe/London".into(),
            ..crons(&["TZ=UTC @daily"])
        },
        ScheduleSpec {
            timezone_data: utc_zone_data(),
            ..crons(&["TZ=UTC @daily"])
        },
    ] {
        reject(input, reason);
    }
    reject(
        crons(&["TZ=UTC @daily", "TZ=Bad/Zone broken"]),
        "CronString does not have 5-7 fields",
    );
}

#[test]
fn parse_order_is_shared_but_action_validation_moves_on_update() {
    #[allow(deprecated)] // Parsing exclusion strings precedes cron strings.
    let mut spec = ScheduleSpec {
        structured_calendar: vec![StructuredCalendarSpec {
            hour: ranges(24, 0, 0),
            ..daily()
        }],
        exclude_calendar: vec![CalendarSpec {
            second: "60".into(),
            ..Default::default()
        }],
        interval: vec![IntervalSpec {
            interval: Some(invalid_interval()),
            phase: None,
        }],
        ..crons(&["bad"])
    };
    for outcome in spec_refusal(spec.clone()) {
        assert!(
            outcome
                .unwrap_err()
                .1
                .starts_with("Invalid schedule spec: interval is not a valid duration")
        );
    }
    spec.interval.clear();
    reject(spec.clone(), "Second is not in range [0-59]");
    #[allow(deprecated)] // Leave only the cron error ahead of the structured fault.
    spec.exclude_calendar.clear();
    reject(spec.clone(), "CronString does not have 5-7 fields");
    let mut create = create_request("s");
    let mut update = update_request();
    for schedule in [&mut create.schedule, &mut update.schedule] {
        let schedule = schedule.as_mut().unwrap();
        schedule.spec = Some(spec.clone());
        start_of(schedule.action.as_mut().unwrap()).workflow_type = None;
    }
    assert_eq!(
        refusal(validate_create_schedule_request(&create)).1,
        "Invalid schedule spec: CronString does not have 5-7 fields"
    );
    assert_eq!(
        refusal(validate_update_schedule_request(&update)).1,
        "WorkflowType is not set on request."
    );
}
