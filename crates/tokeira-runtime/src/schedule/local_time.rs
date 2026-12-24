//! Resolve civil calendar matches for schedules and workflow cron. Search in
//! instant order so a window starting inside a change sees exactly the same
//! remaining matches as one that started before it. Absolute intervals bypass
//! this walk.

use jiff::{
    SignedDuration, Timestamp,
    civil::DateTime,
    tz::{Offset, TimeZone, TimeZoneDatabase},
};

/// No change sets the clock by this many seconds, because an offset is less than 26 hours.
const WIDEST_CHANGE: i64 = 2 * 26 * 3_600;

/// Go loads names case-sensitively from its embedded database. Jiff also
/// accepts different case and a synthetic unknown zone. Require the exact
/// IANA spelling, including backward links (service/worker/scheduler/spec.go:272-285
/// @ v1.32.0, Go 1.26.8 src/time/zoneinfo.go:663-695). Treat Local as UTC
/// so moving a schedule between hosts cannot change its times.
pub(super) fn zone(name: &str) -> Option<TimeZone> {
    if !is_named(name) {
        return Some(TimeZone::UTC);
    }
    #[cfg(all(test, feature = "test-support"))]
    if let Some(zone) = releases::zone(name) {
        return Some(zone);
    }
    TimeZoneDatabase::bundled()
        .get(name)
        .ok()
        .filter(|tz| tz.iana_name() == Some(name))
}

/// The zone of a spec that names it, or why Go's `time.LoadLocation` refuses the name.
pub(super) fn find(name: &str) -> Result<TimeZone, String> {
    if name.contains("..") || name.starts_with(['/', '\\']) {
        return Err("time: invalid location name".to_owned());
    }
    zone(name).ok_or_else(|| format!("unknown time zone {name}"))
}

/// Whether another release may know the zone of a spec, and this one doesn't. A zone file that
/// was supplied as `data` stands for itself.
pub(super) fn is_unknown(name: &str, data: &[u8]) -> bool {
    data.is_empty() && find(name).is_err()
}

/// Whether the time zone data says what the clock of `name` shows.
pub(super) fn is_named(name: &str) -> bool {
    !matches!(name, "" | "UTC" | "Local")
}

/// Find the first whole second in the inclusive window. The callback gives
/// the wait in civil seconds to a possible match, zero at a match, or None
/// if no match is possible in this stretch of the clock. Each scheduled
/// local time denotes one event, even when a search starts inside a fold.
/// `is_over` gets each match with the second that it comes at, and says
/// whether to leave it out.
pub(super) fn next(
    zone: &TimeZone,
    first: i64,
    last: i64,
    wait: impl Fn(DateTime) -> Option<i64>,
    is_over: impl Fn(DateTime, i64) -> bool,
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
        // A change that only names the same offset anew doesn't end that.
        let change = zone
            .preceding(at.saturating_add(SignedDuration::from_secs(1)).ok()?)
            .map(|change| change.timestamp().as_second())
            .take_while(|boundary| start - boundary < WIDEST_CHANGE)
            .find_map(|boundary| {
                let before = zone.to_offset(Timestamp::from_second(boundary - 1).ok()?);
                (before != offset).then_some((boundary, before))
            });
        if let Some((boundary, before)) = change {
            let width = i64::from(offset.seconds().abs_diff(before.seconds()));
            let resume = boundary + width;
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
        // The pre-change offset places the times of both gaps and folds
        // (PEP 495 fold=0). This deliberately differs from the skipped
        // hour and repeat handling in service/worker/scheduler/calendar.go:115-209
        // @ v1.32.0.
        //
        // Count from the cursor instead of asking for the instant of a local
        // time. A client can supply a zone whose clock changes again before
        // an earlier change is over. Such an instant can lie before the
        // cursor, and the search would never end.
        let find = |reading: Offset| {
            let mut local = reading.to_datetime(at);
            let mut second = start;
            loop {
                let mut step = wait(local)?;
                if step == 0 {
                    if !is_over(local, second) {
                        return Some(second);
                    }
                    step = 1;
                }
                if step > end - second {
                    return None;
                }
                second += step;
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

/// Zones whose rules a test sets, as the data of one release after another has them.
#[cfg(all(test, feature = "test-support"))]
pub(super) mod releases {
    use std::{collections::BTreeMap, sync::Mutex};

    use jiff::tz::TimeZone;

    static ZONES: Mutex<BTreeMap<String, TimeZone>> = Mutex::new(BTreeMap::new());

    pub(super) fn zone(name: &str) -> Option<TimeZone> {
        ZONES.lock().expect("zones of the tests").get(name).cloned()
    }

    /// Have `name` follow a POSIX `rule` from now on.
    pub(in super::super) fn read_zone(name: &str, rule: &str) {
        let zone = TimeZone::posix(rule).expect("a POSIX rule");
        let mut zones = ZONES.lock().expect("zones of the tests");
        zones.insert(name.into(), zone);
    }

    /// Have `name` be unknown from now on.
    pub(in super::super) fn forget_zone(name: &str) {
        ZONES.lock().expect("zones of the tests").remove(name);
    }
}
