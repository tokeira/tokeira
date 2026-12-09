use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use time::OffsetDateTime;

/// A datetime search attribute value as the RFC 3339 text Tokeira writes for
/// it. The text is never empty.
///
/// RFC 3339 can't write an offset of 24 hours or more, so such a value is
/// written in UTC. It can't write a year outside 0000 to 9999 either: such a
/// value is written in UTC with the year as it is, which is not RFC 3339 but
/// loses nothing. A client's value is brought into the range RFC 3339 can
/// write when it is admitted, so neither case arises for one.
pub fn datetime_rfc3339(value: &OffsetDateTime) -> String {
    use time::format_description::well_known::Rfc3339;

    if let Ok(text) = value.format(&Rfc3339) {
        return text;
    }
    let utc = value
        .checked_to_offset(time::UtcOffset::UTC)
        .unwrap_or(*value);
    if let Ok(text) = utc.format(&Rfc3339) {
        return text;
    }
    let fraction = match utc.nanosecond() {
        0 => String::new(),
        nanosecond => format!(".{nanosecond:09}").trim_end_matches('0').to_owned(),
    };
    let zone = if utc.offset().is_utc() {
        "Z".to_owned()
    } else {
        let seconds = utc.offset().whole_seconds();
        format!(
            "{}{:02}:{:02}",
            if seconds < 0 { '-' } else { '+' },
            seconds.unsigned_abs() / 3600,
            seconds.unsigned_abs() % 3600 / 60
        )
    };
    format!(
        "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}{fraction}{zone}",
        utc.year(),
        u8::from(utc.month()),
        utc.day(),
        utc.hour(),
        utc.minute(),
        utc.second(),
    )
}

/// Typed value for a single search attribute.
///
/// These variants intentionally mirror the column types we
/// expect to be indexable in a SQL-native visibility store.
/// Adding a new variant here means the projection plane and
/// the visibility query planner both need updating.
///
/// See `docs/architecture/080-sql-visibility.md` for the
/// mapping between these variants and SQL column types.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum SearchAttrValue {
    /// Exact-match string (indexed, not full-text).
    Keyword(String),
    /// List of exact-match strings (multi-value keyword).
    KeywordList(Vec<String>),
    /// Signed 64-bit integer.
    Int(i64),
    /// IEEE 754 double-precision float.
    Double(f64),
    /// Boolean flag.
    Bool(bool),
    /// Timestamp with timezone.
    Datetime(OffsetDateTime),
    /// Full-text searchable string.
    Text(String),
}

/// Map of user-defined search attributes attached to a
/// workflow execution.
///
/// The projection plane indexes these values so that
/// visibility queries can filter and sort on them. Keys are
/// attribute names registered in the namespace configuration;
/// values are typed via [`SearchAttrValue`].
///
/// A `BTreeMap` is used for deterministic serialisation order.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct SearchAttributes(pub BTreeMap<String, SearchAttrValue>);

/// Predefined (server-internal) search attributes that user requests may NOT
/// set: `sadefs.Predefined()` minus `sadefs.PredefinedWhiteList()`
/// (`common/searchattribute/sadefs/constants.go:154-192 @ v1.31.0`). The
/// whitelisted predefined attributes (TemporalChangeVersion, BinaryChecksums,
/// BuildIds, BatcherNamespace, BatcherUser, TemporalScheduledStartTime,
/// TemporalScheduledById, TemporalSchedulePaused, TemporalNamespaceDivision,
/// TemporalPauseInfo, TemporalReportedProblems) remain user-settable; the
/// validator rejects only the internal-only remainder
/// (`searchattribute/validator.go:118-120 @ v1.31.0`).
pub fn is_banned_predefined_search_attribute(name: &str) -> bool {
    matches!(
        name,
        "TemporalWorkerDeploymentVersion"
            | "TemporalWorkflowVersioningBehavior"
            | "TemporalWorkerDeployment"
            | "TemporalUsedWorkerDeploymentVersions"
            | "TemporalExternalPayloadCount"
            | "TemporalExternalPayloadSizeBytes"
    )
}

#[cfg(test)]
mod tests {
    use time::{Date, Month, OffsetDateTime, Time, UtcOffset};

    use super::datetime_rfc3339;

    fn at(year: i32, offset_seconds: i32) -> OffsetDateTime {
        OffsetDateTime::new_in_offset(
            Date::from_calendar_date(year, Month::January, 2).unwrap(),
            Time::from_hms_nano(3, 4, 5, 500_000_000).unwrap(),
            UtcOffset::from_whole_seconds(offset_seconds).unwrap(),
        )
    }

    /// The text is RFC 3339 wherever RFC 3339 can write the value, the same
    /// instant in UTC where it can't write the offset, and never empty.
    #[test]
    fn a_datetime_is_always_written() {
        const HOUR: i32 = 3600;
        for (value, text) in [
            (at(2024, 0), "2024-01-02T03:04:05.5Z"),
            (at(2024, HOUR), "2024-01-02T03:04:05.5+01:00"),
            (
                at(2024, -(23 * HOUR + 59 * 60)),
                "2024-01-02T03:04:05.5-23:59",
            ),
            // An offset RFC 3339 can't write.
            (at(2024, 24 * HOUR), "2024-01-01T03:04:05.5Z"),
            (at(2024, -24 * HOUR), "2024-01-03T03:04:05.5Z"),
            (at(2024, 25 * HOUR), "2024-01-01T02:04:05.5Z"),
            // A year RFC 3339 can't write.
            (at(-1, 0), "-001-01-02T03:04:05.5Z"),
        ] {
            assert_eq!(datetime_rfc3339(&value), text, "{value:?}");
        }
        // Where the instant has no UTC form the value is written as it is.
        let last = OffsetDateTime::new_in_offset(
            Date::MAX,
            Time::from_hms(23, 0, 0).unwrap(),
            UtcOffset::from_whole_seconds(-24 * HOUR).unwrap(),
        );
        assert_eq!(datetime_rfc3339(&last), "9999-12-31T23:00:00-24:00");
    }
}
