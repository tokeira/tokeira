//! Resolve civil calendar matches for schedules and workflow cron. Search in
//! instant order so a window starting inside a change sees exactly the same
//! remaining matches as one that started before it. Absolute intervals bypass
//! this walk.

use jiff::{
    SignedDuration, Timestamp,
    civil::DateTime,
    tz::{Offset, TimeZone, TimeZoneDatabase},
};

/// Go loads names case-sensitively from its embedded database. Jiff also
/// accepts different case and a synthetic unknown zone. Require the exact
/// IANA spelling, including backward links (service/worker/scheduler/spec.go:272-285
/// @ v1.32.0, Go 1.26.8 src/time/zoneinfo.go:663-695). Treat Local as UTC
/// so moving a schedule between hosts cannot change its times.
pub(super) fn zone(name: &str) -> Option<TimeZone> {
    if matches!(name, "" | "UTC" | "Local") {
        return Some(TimeZone::UTC);
    }
    TimeZoneDatabase::bundled()
        .get(name)
        .ok()
        .filter(|tz| tz.iana_name() == Some(name))
}

/// Find the first whole second in the inclusive window. The callback gives
/// the wait in civil seconds to a possible match, zero at a match, or None
/// if no match is possible in this stretch of the clock. Each scheduled
/// local time denotes one event, even when a search starts inside a fold.
pub(super) fn next(
    zone: &TimeZone,
    first: i64,
    last: i64,
    wait: impl Fn(DateTime) -> Option<i64>,
) -> Option<i64> {
    let mut start = first;
    while start <= last {
        let at = Timestamp::from_second(start).ok()?;
        let offset = zone.to_offset(at);
        let mut end = zone
            .following(at)
            .next()
            .map_or(last, |change| last.min(change.timestamp().as_second() - 1));
        let mut skipped = None;

        // Include a change exactly at the cursor. Its actual width covers
        // half-hour changes and even a skipped date. In a fold every time
        // in the second occurrence already had its chance to run. In a gap
        // the old offset reads the missing fields alongside the real clock.
        if let Some(change) = zone
            .preceding(at.saturating_add(SignedDuration::from_secs(1)).ok()?)
            .next()
        {
            let boundary = change.timestamp();
            let before = zone.to_offset(boundary.checked_sub(SignedDuration::from_secs(1)).ok()?);
            let width = i64::from(offset.seconds().abs_diff(before.seconds()));
            let resume = boundary.as_second() + width;
            if start < resume {
                end = end.min(resume - 1);
                if offset < before {
                    start = end.checked_add(1)?;
                    continue;
                }
                skipped = Some(before);
            }
        }

        // Within each stretch all wall fields advance by elapsed seconds.
        // Compatible uses the pre-change offset for both gaps and folds
        // (PEP 495 fold=0). This deliberately differs from the skipped
        // hour and repeat handling in service/worker/scheduler/calendar.go:115-209
        // @ v1.32.0.
        let find = |reading: Offset| {
            let mut local = reading.to_datetime(at);
            let mut remaining = end - start;
            loop {
                let step = wait(local)?;
                if step == 0 {
                    return zone
                        .to_ambiguous_timestamp(local)
                        .compatible()
                        .ok()
                        .map(|time| time.as_second());
                }
                if step > remaining {
                    return None;
                }
                remaining -= step;
                local = local.checked_add(SignedDuration::from_secs(step)).ok()?;
            }
        };
        // A shifted match can interleave with or coincide with a regular
        // match. Advancing past the minimum merges both in instant order.
        let normal = find(offset);
        let shifted = skipped.and_then(find);
        if let Some(found) = normal.into_iter().chain(shifted).min() {
            return Some(found);
        }
        start = end.checked_add(1)?;
    }
    None
}
