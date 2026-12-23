//! Which local times of a schedule have had their turn, when the time zone data changes.
//!
//! A release can bring newer data for a zone, and nodes with the earlier data can still be
//! running. The same instant then reads differently, so a place in the walk is no longer
//! enough to tell which local times are over. For example, a daily job has just run at
//! 09:00, and the new data reads 08:00 for that instant. An hour later the clock shows 09:00
//! again. Or the new data reads 10:00, and 09:30 lies in the past although it hasn't run.
//!
//! A schedule therefore stores, beside its place, how the data in use reads the clock there
//! and at its next time ([`Reading`]). A node whose data reads either one differently
//! searches again from [`LONGEST_SHIFT`] before that place. It leaves out the local times
//! that were over under the earlier readings, and finds those that were not.
//!
//! Intervals count elapsed time. They go on from the place itself.

use jiff::{
    Timestamp,
    civil::DateTime,
    tz::{Offset, TimeZone},
};
use time::{Duration, OffsetDateTime};

use super::{ScheduleEntry, Wakeup, local_time};

/// More than two versions of a zone's data can disagree about when a local time comes.
/// Offsets lie between -12 and +14 hours, and a zone that crosses the date line skips a
/// day. After this, an earlier reading decides nothing any more.
pub(super) const LONGEST_SHIFT: Duration = Duration::days(2);

/// How one version of a zone's data reads the clock in the [`LONGEST_SHIFT`] that ends at
/// one second.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Reading {
    /// That second. For a place in the walk, every candidate up to it has had its turn.
    pub(super) through: i64,
    /// The offset from UTC then, in seconds.
    pub(super) offset: i32,
    /// The last change of the offset, if it lies in that time.
    pub(super) change: Option<OffsetChange>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct OffsetChange {
    /// The first second with the new offset.
    pub(super) at: i64,
    /// The offset before.
    pub(super) before: i32,
}

impl Reading {
    /// Read the clock of `zone` up to `through`.
    pub(super) fn at(zone: &TimeZone, through: i64) -> Option<Self> {
        let offset = offset_at(zone, through)?;
        let change = zone
            .preceding(Timestamp::from_second(through + 1).ok()?)
            .map(|change| change.timestamp().as_second())
            .take_while(|at| through - at < LONGEST_SHIFT.whole_seconds())
            .find_map(|at| {
                let before = offset_at(zone, at - 1)?;
                (before != offset).then_some(OffsetChange { at, before })
            });
        Some(Self {
            through,
            offset,
            change,
        })
    }

    /// Whether both read the same stretch of the clock in the same way. The later of the two
    /// then says of each local time that the earlier one has as over that it is.
    fn continues(&self, other: &Self) -> bool {
        (self.offset, self.change) == (other.offset, other.change)
    }

    /// When a local time came or comes: the first time, or as late as the clock was set
    /// forward if it was skipped (`local_time::next`).
    fn instant(&self, local: i64) -> i64 {
        let now = local - i64::from(self.offset);
        match self.change {
            Some(OffsetChange { at, before }) => {
                let first = local - i64::from(before);
                if first < at || now < at { first } else { now }
            }
            None => now,
        }
    }

    /// Whether a local time has had its turn.
    pub(super) fn is_over(&self, local: DateTime) -> bool {
        seconds_of(local).is_some_and(|local| self.instant(local) <= self.through)
    }

    /// What the clock showed at `second`.
    pub(super) fn clock_at(&self, second: i64) -> Option<DateTime> {
        let offset = match self.change {
            Some(change) if second < change.at => change.before,
            _ => self.offset,
        };
        local_of(second + i64::from(offset))
    }

    /// The local times whose turn came at `second`: what the clock showed, and what it had
    /// skipped just as long before. A repeated time had its turn at the first one.
    pub(super) fn turns_at(&self, second: i64) -> impl Iterator<Item = DateTime> {
        let before = self.change.map(|change| change.before);
        [Some(self.offset), before]
            .into_iter()
            .flatten()
            .map(move |offset| second + i64::from(offset))
            .filter(move |local| self.instant(*local) == second)
            .filter_map(local_of)
    }
}

/// What is over at a place in the walk, by how each version of the data read the clock when
/// it was last in use, in that order. Without any, only the place counts.
#[derive(Clone, Copy, Debug)]
pub(super) struct Turns<'a>(pub(super) &'a [Reading]);

impl<'a> Turns<'a> {
    pub(super) const NONE: Turns<'static> = Turns(&[]);

    pub(super) fn is_empty(self) -> bool {
        self.0.is_empty()
    }

    /// Each reading with what was over before it.
    pub(super) fn each(self) -> impl Iterator<Item = (Turns<'a>, &'a Reading)> {
        let readings = self.0.iter().enumerate();
        readings.map(move |(nth, reading)| (Turns(&self.0[..nth]), reading))
    }

    /// The first second that no walk has reached. Interval times go on from here, and a
    /// calendar match before it is late.
    pub(super) fn first_new(self) -> i64 {
        self.0.last().map_or(i64::MIN, |last| last.through + 1)
    }
}

/// What a schedule stores of its zone's clock.
#[derive(Clone, Debug)]
pub(super) struct ZoneClock {
    /// At the place of its walk.
    pub(super) here: Reading,
    /// At its next time, if it knows it.
    pub(super) next: Option<Reading>,
    /// Where the walk stood when other data was last in use.
    pub(super) before: Vec<Reading>,
}

impl ScheduleEntry {
    /// The zone whose data decides when the times of this schedule come, if any does.
    fn followed_zone(&self) -> Option<TimeZone> {
        let spec = &self.spec;
        let calendars = [&spec.structured_calendars, &spec.exclude_calendars];
        let follows = local_time::is_named(&spec.timezone_name)
            && calendars.iter().any(|calendars| !calendars.is_empty());
        follows.then(|| local_time::zone(&spec.timezone_name))?
    }

    /// The place up to which every time has had its turn.
    fn place(&self) -> OffsetDateTime {
        let start = self.walk_start();
        match self.info.search.wakeup {
            // While it waits for its jitter, its nominal time can already lie behind.
            Wakeup::At(time) => start.min(time.nominal.saturating_sub(Duration::SECOND)),
            Wakeup::Ahead { through, .. } => through,
            Wakeup::Unsearched | Wakeup::Exhausted | Wakeup::LimitExceeded => start,
        }
    }

    /// How this node's data reads the clock, for the next node.
    pub(super) fn zone_clock(&self) -> Option<ZoneClock> {
        let zone = self.followed_zone()?;
        let read = |at: OffsetDateTime| Reading::at(&zone, at.unix_timestamp());
        let here = read(self.place())?;
        Some(ZoneClock {
            here,
            next: match self.info.search.wakeup {
                Wakeup::At(time) => read(time.nominal),
                _ => None,
            },
            before: still_needed(&self.info.search.readings, &here),
        })
    }

    /// Search again if this node's data reads the clock differently than the data that this
    /// schedule was last worked with. A next time that was found with that may be wrong.
    pub(super) fn follow_zone_data(&mut self, stored: ZoneClock) {
        let ZoneClock { here, next, before } = stored;
        self.info.search.readings = before;
        let Some(zone) = self.followed_zone() else {
            return;
        };
        let differs = |reading: &Reading| Reading::at(&zone, reading.through) != Some(*reading);
        let moved = differs(&here);
        if !moved && !next.as_ref().is_some_and(differs) {
            return;
        }
        let mut from = self.place();
        if moved {
            let readings = &mut self.info.search.readings;
            if has_walked(readings, &here) {
                readings.push(here);
            }
            let first = from.saturating_sub(LONGEST_SHIFT);
            from = from.min(first.max(self.before_definition()));
        }
        let search = &mut self.info.search;
        search.wakeup = Wakeup::Ahead {
            from,
            through: from,
            excluded: 0,
        };
        search.preview_prefix.clear();
        search.list_wakeup = None;
    }

    /// When a node looks at this schedule although it has nothing to do, so that a next
    /// time which newer data moves forward isn't missed by more than a day.
    pub(super) fn next_look(&self, now: OffsetDateTime) -> Option<OffsetDateTime> {
        self.followed_zone().filter(|_| !self.skips_actions())?;
        // Schedules that rest together don't all look together again.
        let part = self.info.key.as_u128() % 3_600;
        Some(now.saturating_add(Duration::DAY - Duration::seconds(part as i64)))
    }
}

/// Whether a node has walked since it began to look back from the last of `readings`. If it
/// stopped before that, nothing has had its turn under its data.
fn has_walked(readings: &[Reading], here: &Reading) -> bool {
    let last = readings.last();
    last.is_none_or(|last| last.through <= here.through)
}

/// The readings that still decide anything once the walk stands at `here`.
///
/// An earlier one of the same data still says what a node with other data left out after
/// it, until the walk has come past that node's place too.
fn still_needed(readings: &[Reading], here: &Reading) -> Vec<Reading> {
    let walked = has_walked(readings, here);
    let needed = |reading: &&Reading| {
        let passed = here.through - reading.through;
        passed <= LONGEST_SHIFT.whole_seconds() && !(walked && here.continues(reading))
    };
    readings.iter().filter(needed).copied().collect()
}

fn offset_at(zone: &TimeZone, second: i64) -> Option<i32> {
    let at = Timestamp::from_second(second).ok()?;
    Some(zone.to_offset(at).seconds())
}

/// The seconds of a clock without a zone.
fn seconds_of(local: DateTime) -> Option<i64> {
    let at = Offset::UTC.to_timestamp(local).ok()?;
    Some(at.as_second())
}

fn local_of(seconds: i64) -> Option<DateTime> {
    let at = Timestamp::from_second(seconds).ok()?;
    Some(Offset::UTC.to_datetime(at))
}
