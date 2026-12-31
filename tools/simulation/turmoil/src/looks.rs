//! When the loops looked for work, and when they had to look next.
//!
//! The times in a history show when a piece of work was done. They don't show whether the
//! loop found it late, or found it in time and then left it. The store records each page that
//! a loop reads, with the workflows on it, so a scenario can ask for both times.
//!
//! [`Looks::planned`] says when a loop that nobody wakes has to look again. It goes by the
//! looks before that and not by the engine's own plan, so a look that is left out shows as
//! late, also if the one after it finds the work.

use std::time::Duration;

use tokeira_storage::LookedFor;
use tokeira_types::ShardId;

use crate::Trace;

/// How long a loop rests after the first look that found nothing.
const FIRST_REST: Duration = Duration::from_secs(1);
/// The longest that a loop rests.
pub const LONGEST_REST: Duration = Duration::from_secs(60);

/// One page that a loop has read.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Look {
    /// Simulated time since the run started.
    pub at: Duration,
    /// The shard.
    pub shard: ShardId,
    /// What the loop looked for.
    pub what: LookedFor,
    /// The ids of the workflows whose work it met.
    pub found: Vec<String>,
}

/// The looks for one kind of work in one shard, in their order.
#[derive(Clone, Debug)]
pub struct Looks<'a>(Vec<&'a Look>);

impl Trace {
    /// The looks for `what` in `shard`. A run records them if it was asked to
    /// ([`Run::record_looks`](crate::topology::Run::record_looks)).
    pub fn looks_for(&self, what: LookedFor, shard: ShardId) -> Looks<'_> {
        let looks = self.looks.iter();
        Looks(
            looks
                .filter(|it| it.what == what && it.shard == shard)
                .collect(),
        )
    }
}

impl Looks<'_> {
    /// The first one from `since` on.
    pub fn first(&self, since: Duration) -> Option<Duration> {
        self.0.iter().map(|look| look.at).find(|at| *at >= since)
    }

    /// The first one from `since` on that met work of `workflow`.
    pub fn found(&self, workflow: &str, since: Duration) -> Option<Duration> {
        let mut looks = self.0.iter().filter(|look| look.at >= since);
        let met = looks.find(|look| look.found.iter().any(|it| it == workflow))?;
        Some(met.at)
    }

    /// Whether a scan of an outbound stream was under way at `at`. A page with rows doesn't end
    /// one, because there may be more behind it. What is written meanwhile is for the next scan.
    pub fn scan_under_way(&self, at: Duration) -> bool {
        self.before(Duration::ZERO, at)
            .next()
            .is_some_and(|last| !last.found.is_empty())
    }

    /// When the loop looks next at the latest if nothing wakes it after `at`. `since` is when
    /// the shard's owner has taken it. The looks of another owner say nothing.
    ///
    /// A look that found something is followed by others at the loop's pace, so the next one is
    /// due already. After one that found nothing the loop rests, twice as long as the last time
    /// if it wasn't called. A call can only have made the time between two looks shorter.
    pub fn planned(&self, since: Duration, at: Duration) -> Duration {
        let mut before = self.before(since, at);
        let Some(last) = before.next() else {
            return since;
        };
        if !last.found.is_empty() {
            return last.at;
        }
        let rest = match before.next() {
            Some(earlier) if earlier.found.is_empty() => (last.at - earlier.at) * 2,
            _ => FIRST_REST,
        };
        last.at + rest.clamp(FIRST_REST, LONGEST_REST)
    }

    /// The looks from `since` to `at`, the last one first.
    fn before(&self, since: Duration, at: Duration) -> impl Iterator<Item = &Look> {
        let looks = self.0.iter().rev().copied();
        looks.filter(move |look| since <= look.at && look.at <= at)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const WHAT: LookedFor = LookedFor::Intents;
    const SHARD: ShardId = ShardId(3);

    fn seconds(seconds: u64) -> Duration {
        Duration::from_secs(seconds)
    }

    /// Looks after so many seconds, each with the workflow that it met, if any.
    fn trace(looks: &[(u64, Option<&str>)]) -> Trace {
        let looks = looks.iter().map(|(at, found)| Look {
            at: seconds(*at),
            shard: SHARD,
            what: WHAT,
            found: found.iter().map(|it| (*it).to_owned()).collect(),
        });
        Trace {
            looks: looks.collect(),
            ..Trace::default()
        }
    }

    // The next look is planned from the looks before it, so one that is left out can't move it.
    #[test]
    fn a_rest_is_twice_as_long_as_the_one_before_it() {
        let trace = trace(&[(0, None), (1, None), (3, None), (15, None)]);
        let looks = trace.looks_for(WHAT, SHARD);
        let planned = |at| looks.planned(Duration::ZERO, seconds(at));
        assert_eq!([0, 2, 4].map(planned), [1, 3, 7].map(seconds));
        assert_eq!(looks.first(planned(4)), Some(seconds(15)), "seven left out");
    }

    #[test]
    fn no_rest_is_longer_than_a_minute() {
        let trace = trace(&[(0, None), (50, None)]);
        let looks = trace.looks_for(WHAT, SHARD);
        assert_eq!(looks.planned(Duration::ZERO, seconds(51)), seconds(110));
    }

    // Neither the looks of an earlier owner nor those of another part count.
    #[test]
    fn a_new_owner_looks_when_it_has_taken_the_shard() {
        let trace = trace(&[(0, None), (40, None)]);
        let looks = trace.looks_for(WHAT, SHARD);
        assert_eq!(looks.planned(seconds(41), seconds(45)), seconds(41));
        let others = trace.looks_for(LookedFor::StickyTasks, SHARD);
        assert_eq!(others.first(Duration::ZERO), None);
        let others = trace.looks_for(WHAT, ShardId(4));
        assert_eq!(others.first(Duration::ZERO), None);
    }

    #[test]
    fn a_look_that_meets_work_leaves_the_scan_open_and_begins_no_rest() {
        let trace = trace(&[(0, None), (8, Some("one")), (9, None), (20, Some("other"))]);
        let looks = trace.looks_for(WHAT, SHARD);
        assert_eq!(
            [7, 8, 9].map(|at| looks.scan_under_way(seconds(at))),
            [false, true, false]
        );
        let planned = |at| looks.planned(Duration::ZERO, seconds(at));
        assert_eq!([8, 10].map(planned), [8, 10].map(seconds));
        assert_eq!(looks.found("other", Duration::ZERO), Some(seconds(20)));
        assert_eq!(looks.found("one", seconds(9)), None);
    }
}
