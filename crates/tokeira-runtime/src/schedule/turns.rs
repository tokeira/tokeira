//! Which local times of a schedule have had their turn, when the time zone data changes.
//!
//! A release can bring newer data for a zone, and nodes with the earlier data can still be
//! running. The same instant then reads differently, so a place in the walk is no longer
//! enough to tell which local times are over. For example, a daily job has just run at
//! 09:00, and the new data reads 08:00 for that instant. An hour later the clock shows 09:00
//! again. Or the new data reads 10:00, and 09:30 lies in the past although it hasn't run.
//!
//! A schedule therefore stores, beside its place, how the data in use reads the clock there
//! and when its next start is due ([`Reading`]). A node whose data reads either one differently
//! searches again from [`LONGEST_SHIFT`] before that place. It leaves out the local times
//! that were over under the earlier readings, and finds those that were not. That is so even
//! if such a time now lies before the schedule was made, or in a pause that has ended. By
//! the clock that the client saw then, it was still to come.
//!
//! Intervals count elapsed time. They go on from the place itself.
//!
//! A node of an older release may not know the zone at all. It can't tell when a local time
//! comes, and passes the readings on as they are.

use jiff::{
    Timestamp,
    civil::DateTime,
    tz::{Offset, TimeZone},
};
use time::{Duration, OffsetDateTime};

use super::{ScheduleEntry, Wakeup, local_time, pass::NextWake};

/// More than two versions of a zone's data can disagree about when a local time comes.
/// Offsets lie between -12 and +14 hours, and a zone that crosses the date line skips a
/// day. After this, an earlier reading decides nothing any more.
pub(super) const LONGEST_SHIFT: Duration = Duration::days(2);

/// How many pauses of the last [`LONGEST_SHIFT`] a schedule remembers, so that its row stays
/// small whatever a client does. With more of them, a time that newer data puts into the
/// oldest is left out, as if its instant had had an action.
const MOST_IDLE: usize = 32;

/// How often a node looks at a schedule whose zone no node knows, beside the look when its
/// stored next time comes. A newer release may have come meanwhile.
const UNKNOWN_ZONE_LOOK: Duration = Duration::MINUTE;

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
        self.turn_of(local)
            .is_some_and(|second| second <= self.through)
    }

    /// The second at which a local time has its turn.
    pub(super) fn turn_of(&self, local: DateTime) -> Option<i64> {
        seconds_of(local).map(|local| self.instant(local))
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

/// Whole seconds from the first to the last of them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Stretch {
    pub(super) from: i64,
    pub(super) through: i64,
}

/// What is over at a place in the walk, by how each version of the data read the clock when
/// it was last in use, in that order. Without any, only the place counts.
#[derive(Clone, Copy, Debug)]
pub(super) struct Turns<'a> {
    readings: &'a [Reading],
    /// When the schedule was made, and when no time of it could have an action.
    created: i64,
    idle: &'a [Stretch],
}

impl<'a> Turns<'a> {
    pub(super) const NONE: Turns<'static> = Turns {
        readings: &[],
        created: i64::MIN,
        idle: &[],
    };

    pub(super) fn is_empty(self) -> bool {
        self.readings.is_empty()
    }

    /// Each reading with what was over before it.
    pub(super) fn each(self) -> impl Iterator<Item = (Turns<'a>, &'a Reading)> {
        let readings = self.readings.iter().enumerate();
        readings.map(move |(nth, reading)| {
            let before = Turns {
                readings: &self.readings[..nth],
                ..self
            };
            (before, reading)
        })
    }

    /// The first second that no walk has reached. Interval times go on from here, and a
    /// calendar match before it is late.
    pub(super) fn first_new(self) -> i64 {
        self.readings
            .last()
            .map_or(i64::MIN, |last| last.through + 1)
    }

    /// Whether a walk that reached `second` first took no action there, whatever the clock
    /// showed.
    pub(super) fn was_idle(self, second: i64) -> bool {
        let covers = |idle: &Stretch| (idle.from..=idle.through).contains(&second);
        second <= self.created || self.idle.iter().any(covers)
    }
}

/// What a schedule stores of its zone's clock.
#[derive(Clone, Debug)]
pub(super) struct ZoneClock {
    /// At the place of its walk.
    pub(super) here: Reading,
    /// When its next start is due, jitter included, if it knows it. This can be
    /// [`Clocks::earlier`].
    pub(super) next: Option<Reading>,
    /// Where the walk stood when other data was last in use.
    pub(super) before: Vec<Reading>,
    pub(super) idle: Vec<Stretch>,
}

/// What a node that works a schedule knows of its zone's clock beyond its own data.
#[derive(Clone, Debug, Default)]
pub(super) struct Clocks {
    /// How far the walk came under other data, in the order in which each was last in use.
    /// Mostly empty.
    pub(super) readings: Vec<Reading>,
    /// The definition before this one, and the time in which the schedule was paused or had
    /// no actions left.
    pub(super) idle: Vec<Stretch>,
    /// How the earlier data read the clock when the next start was due, until a walk under
    /// this node's data is stored.
    pub(super) earlier: Option<Reading>,
    /// What is stored, if this node doesn't know the zone.
    unread: Option<ZoneClock>,
}

impl ScheduleEntry {
    /// Why this node can't say when a time of this schedule comes, in the words of v1.32.0
    /// (`compileSpec`, `service/worker/scheduler/workflow.go:426-441 @ v1.32.0`). Every
    /// create and update is checked, but the node that did it can have had newer time zone
    /// data.
    pub fn invalid_spec_error(&self) -> Option<String> {
        self.spec.zone().err()
    }

    /// Whether another release may know the zone, and this one doesn't.
    pub(super) fn zone_is_unknown(&self) -> bool {
        local_time::is_unknown(&self.spec.timezone_name, &self.spec.timezone_data)
    }

    /// Say once for each definition that its times stay out.
    pub(super) fn warn_of_unknown_zone(&self) {
        if let Some(error) = self.invalid_spec_error()
            && self.info.search.known.first_warning_of_zone()
        {
            let schedule_id = &self.schedule_id.0;
            tracing::warn!(
                error,
                schedule_id,
                "a schedule takes no scheduled actions while no node knows its time zone"
            );
        }
    }

    /// The zone whose data decides when the times of this schedule come, if any does. The
    /// data that a client supplied never changes.
    fn followed_zone(&self) -> Option<TimeZone> {
        let spec = &self.spec;
        let calendars = [&spec.structured_calendars, &spec.exclude_calendars];
        let follows = spec.timezone_data.is_empty()
            && local_time::is_named(&spec.timezone_name)
            && calendars.iter().any(|calendars| !calendars.is_empty());
        follows.then(|| local_time::zone(&spec.timezone_name))?
    }

    /// Which times are over beyond the place.
    pub(super) fn turns(&self) -> Turns<'_> {
        let Clocks { readings, idle, .. } = &self.info.search.clocks;
        Turns {
            readings,
            created: self.info.create_time.unix_timestamp(),
            idle,
        }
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

    /// The first second that no walk has come to.
    pub(super) fn first_unwalked(&self) -> i64 {
        let next = self.place().unix_timestamp() + 1;
        next.max(self.turns().first_new())
    }

    /// Note that no time could have an action since the second `from`, up to the place.
    pub(super) fn was_idle_since(&mut self, from: i64) {
        let through = self.place().unix_timestamp();
        if through < from {
            return;
        }
        let idle = &mut self.info.search.clocks.idle;
        match idle.last_mut() {
            Some(last) if from <= last.through + 1 => last.through = through,
            _ => idle.push(Stretch { from, through }),
        }
        if idle.len() > MOST_IDLE {
            idle.remove(0);
        }
    }

    /// How this node's data reads the clock, for the next node.
    pub(super) fn zone_clock(&self) -> Option<ZoneClock> {
        let clocks = &self.info.search.clocks;
        if self.zone_is_unknown() {
            return clocks.unread.clone();
        }
        let zone = self.followed_zone()?;
        let read = |at: OffsetDateTime| Reading::at(&zone, at.unix_timestamp());
        let here = read(self.place())?;
        // Not at its nominal time. The walk goes on from the end of the jitter, and other data
        // can have a time before that.
        let next = match self.info.search.wakeup {
            Wakeup::At(time) => read(time.scheduled),
            _ => None,
        };
        let recent = |idle: &&Stretch| here.through - idle.through <= LONGEST_SHIFT.whole_seconds();
        Some(ZoneClock {
            here,
            next: clocks.earlier.or(next),
            before: still_needed(&clocks.readings, &here),
            idle: clocks.idle.iter().filter(recent).copied().collect(),
        })
    }

    /// Search again if this node's data reads the clock differently than the data that this
    /// schedule was last worked with. A next time that was found with that may be wrong.
    pub(super) fn follow_zone_data(&mut self, stored: ZoneClock) {
        if self.zone_is_unknown() {
            self.info.search.clocks.unread = Some(stored);
            return;
        }
        let ZoneClock {
            mut here,
            next,
            before,
            idle,
        } = stored;
        let mut from = self.place();
        let zone = self.followed_zone();
        let clocks = &mut self.info.search.clocks;
        (clocks.readings, clocks.idle) = (before, idle);
        let Some(zone) = zone else {
            return;
        };
        let differs = |reading: &Reading| Reading::at(&zone, reading.through) != Some(*reading);
        let moved = differs(&here);
        if !moved && !next.as_ref().is_some_and(differs) {
            return;
        }
        clocks.earlier = Some(next.unwrap_or(here));
        if moved {
            // A create stores the reading for its own time, and the store then gives the
            // schedule another one.
            here.through = from.unix_timestamp();
            if has_walked(&clocks.readings, &here) {
                clocks.readings.push(here);
            }
            // Not from the place itself. If the last node stopped before it walked, that is
            // already as far back as this.
            let last = clocks.readings.last().unwrap_or(&here).through;
            let last = OffsetDateTime::from_unix_timestamp(last).unwrap_or(from);
            from = from.min(last.saturating_sub(LONGEST_SHIFT));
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

    /// When a node looks at this schedule although it has nothing to do before `next`, so
    /// that a next time which newer data moves forward isn't late by more than a day.
    pub(super) fn next_look(&self, next: NextWake, now: OffsetDateTime) -> Option<OffsetDateTime> {
        if self.zone_is_unknown() {
            let look = now.saturating_add(UNKNOWN_ZONE_LOOK);
            // By the next time that is stored, a node that knows the zone may be back.
            return Some(match self.info.search.wakeup {
                Wakeup::At(time) if time.scheduled > now => look.min(time.scheduled),
                _ => look,
            });
        }
        if self.skips_actions() || !matches!(next, NextWake::At(_)) {
            return None;
        }
        self.followed_zone()?;
        // Schedules that rest together don't all look together again.
        let part = self.info.key.as_u128() % 3_600;
        Some(now.saturating_add(Duration::DAY - Duration::seconds(part as i64)))
    }

    /// Go on at `now` without the times since the place, because no node can tell them. A
    /// definition or a pause that begins now has no part in them.
    pub(super) fn pass_over_time(&mut self, now: OffsetDateTime) {
        self.info.search.recompile();
        self.info.search.clocks = Clocks::default();
        self.info.search.last_tick = Some(now);
        self.info.last_processed = self.info.last_processed.max(now);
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
