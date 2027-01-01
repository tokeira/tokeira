//! How much a log holds, and what it says if its beginning goes.
//!
//! A log can begin only at a segment that begins with a frame or is a claim. Each append has one
//! such segment, its first. So memory keeps for each of them how much came before it: the bytes,
//! and what the records there did to the number of running workflows. A trim takes its numbers for
//! the log's row from there ([`Tail::trim`]), and nobody has to read a record again for it.
//!
//! What the records add is counted from what the log's row says of the time before them
//! ([`Record::adds`](crate::record::Record::adds)). So the number of running workflows is right
//! as soon as a tail is read, although some of them aren't loaded.

use std::collections::VecDeque;

use tokeira_storage::fast_path::{Begins, LogRow, Segment, Trim};

/// How much there is up to somewhere in a log. The bytes are counted from the first segment that
/// this server has seen.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Sums {
    bytes: u64,
    whole: u64,
    running: i64,
    running_bytes: i64,
}

/// A segment with which a log can begin.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Start {
    segment: u64,
    /// What there is before it.
    before: Sums,
}

/// How much a log holds.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Tail {
    /// The number of the first segment.
    first: u64,
    /// The number after the last one.
    next: u64,
    /// In order, and the first one is at `first` unless the log is empty.
    starts: VecDeque<Start>,
    /// What there is with everything.
    all: Sums,
}

impl Tail {
    /// The tail of a log of which nothing is read yet but its row.
    pub(crate) fn of(row: &LogRow) -> Self {
        // The store has both of them as whole numbers with a sign.
        let signed = |number: u64| i64::try_from(number).unwrap_or(i64::MAX);
        Self {
            first: row.first_segment,
            next: row.first_segment,
            starts: VecDeque::new(),
            all: Sums {
                running: signed(row.running),
                running_bytes: signed(row.running_bytes),
                ..Sums::default()
            },
        }
    }

    /// `segment` is durable, and comes after all that are here. Its records are counted once they
    /// are applied, which is before the next segment that begins with a frame.
    pub(crate) fn grows(&mut self, segment: &Segment) {
        if self.next == self.first {
            // An empty log begins wherever its first segment is.
            self.first = segment.number;
        }
        if segment.begins != Begins::Rest {
            self.starts.push_back(Start {
                segment: segment.number,
                before: self.all,
            });
        }
        self.next = segment.number + 1;
        self.all.bytes += segment.body.len() as u64;
    }

    /// A record is applied that adds so many running workflows and bytes of their data. `whole` is
    /// how many bytes of the log it takes if it is a run that the store refuses.
    pub(super) fn count(&mut self, (runs, bytes): (i64, i64), whole: u64) {
        self.all.running += runs;
        self.all.running_bytes += bytes;
        self.all.whole += whole;
    }

    /// The number of the first segment.
    #[must_use]
    pub fn first(&self) -> u64 {
        self.first
    }

    /// How many segments it has.
    #[must_use]
    pub fn segments(&self) -> u64 {
        self.next - self.first
    }

    /// How many bytes these have.
    #[must_use]
    pub fn bytes(&self) -> u64 {
        self.since(self.first).0
    }

    /// How many workflows run, loaded or not.
    #[must_use]
    pub fn running(&self) -> u64 {
        natural(self.all.running)
    }

    /// The bytes of their data.
    #[must_use]
    pub fn running_bytes(&self) -> u64 {
        natural(self.all.running_bytes)
    }

    /// How many bytes there are from segment `from` on, and how many of them belong to runs that
    /// are in the log as a whole, because the store refuses their rows.
    pub(crate) fn since(&self, from: u64) -> (u64, u64) {
        let before = self.before(from).1;
        (self.all.bytes - before.bytes, self.all.whole - before.whole)
    }

    /// How many segments there are from segment `from` on.
    pub(crate) fn segments_since(&self, from: u64) -> u64 {
        self.next.saturating_sub(from.max(self.first))
    }

    /// What an append does that takes away as much of the log's beginning as it can: everything
    /// before `needed`, but at most `most` segments. `None` if that is nothing. `needed` can be
    /// the number of the append's own first segment, which comes after all that are here.
    pub(crate) fn trim(&self, needed: u64, most: u64) -> Option<Trim> {
        let (first_segment, before) = self.before(needed.min(self.first.saturating_add(most)));
        (first_segment > self.first).then(|| Trim {
            from: self.first,
            first_segment,
            running: natural(before.running),
            running_bytes: natural(before.running_bytes),
        })
    }

    /// The log begins with segment `first` now.
    pub(crate) fn begins_at(&mut self, first: u64) {
        let gone = self.starts.partition_point(|start| start.segment < first);
        self.starts.drain(..gone);
        self.first = first;
    }

    /// The last place up to `segment` where the log can begin, and what there is before it.
    fn before(&self, segment: u64) -> (u64, Sums) {
        if segment >= self.next {
            return (self.next, self.all);
        }
        let up_to = self
            .starts
            .partition_point(|start| start.segment <= segment);
        match up_to.checked_sub(1).and_then(|last| self.starts.get(last)) {
            Some(start) => (start.segment, start.before),
            None => (
                self.first,
                self.starts.front().map_or(self.all, |start| start.before),
            ),
        }
    }
}

/// A count as the log's row has it. No record takes away what wasn't added before, so none of them
/// is ever below zero.
fn natural(count: i64) -> u64 {
    count.try_into().unwrap_or_default()
}
