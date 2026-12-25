//! The time zone file that a client can supply with a spec.
//!
//! v1.32.0 reads it with Go's `time.LoadLocationFromTZData` and then ignores the zone's name
//! (`loadTimezone`, `service/worker/scheduler/spec.go:272-275 @ v1.32.0`). That reader takes
//! files that jiff refuses, such as one without a rule for the time after its last change.
//! For the time before the first change it can choose another offset. So a file is read here
//! as Go reads it (`src/time/zoneinfo_read.go:112-318` and `zoneinfo.go:141-275` at Go
//! 1.26.8, the release that v1.32.0's `go.mod` names), and written again in a form that jiff
//! can only read in that way.
//!
//! Three kinds of file are refused although Go takes them, because the times would be a
//! guess: one whose changes are out of order, one with an offset of 26 hours or more, and
//! one whose rule can't be read or names a day that only leap years have. No compiler of
//! zone files writes them.

use std::{
    ops::Deref,
    sync::{Arc, OnceLock},
};

use jiff::{Timestamp, tz::TimeZone};

/// A zone file as a client supplied it, empty if there is none.
///
/// Copies share the file and the clock that was read from it. A schedule asks for its clock
/// several times in each pass, and a file can be as large as a request.
#[derive(Clone, Debug, Default)]
pub struct ZoneData(Arc<Shared>);

#[derive(Debug, Default)]
struct Shared {
    bytes: Vec<u8>,
    zone: OnceLock<Result<TimeZone, String>>,
}

impl ZoneData {
    /// The zone that the file describes, or why there is none.
    pub(super) fn zone(&self) -> Result<TimeZone, String> {
        let zone = self.0.zone.get_or_init(|| read(&self.0.bytes));
        zone.clone()
    }
}

impl From<Vec<u8>> for ZoneData {
    fn from(bytes: Vec<u8>) -> Self {
        let zone = OnceLock::new();
        Self(Arc::new(Shared { bytes, zone }))
    }
}

impl Deref for ZoneData {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        &self.0.bytes
    }
}

/// Two files are equal if their bytes are, whichever of them has been read.
impl PartialEq for ZoneData {
    fn eq(&self, other: &Self) -> bool {
        **self == **other
    }
}

/// The zone that `data` describes, or why there is none, in the words of v1.32.0.
pub(super) fn read(data: &[u8]) -> Result<TimeZone, String> {
    let zone = ZoneFile::parse(data).and_then(|file| file.zone());
    zone.ok_or_else(|| "malformed time zone information".to_owned())
}

/// What a file says of a clock. Offsets are in seconds east of UTC.
struct ZoneFile {
    /// The offset before the first change.
    first: i32,
    /// When the clock changed, in order, and its offset from then on.
    changes: Vec<(i64, i32)>,
    /// The clock from the last change on.
    rule: Option<Rule>,
}

struct Rule {
    text: String,
    zone: TimeZone,
}

impl Rule {
    fn parse(text: &[u8]) -> Option<Self> {
        let text = std::str::from_utf8(text).ok()?;
        // Without dates, the summer time of the United States counts.
        let with_dates = format!("{text},M3.2.0,M11.1.0");
        [text.to_owned(), with_dates].into_iter().find_map(|text| {
            let zone = TimeZone::posix(&text).ok()?;
            Some(Self { text, zone })
        })
    }
}

impl ZoneFile {
    fn parse(data: &[u8]) -> Option<Self> {
        let mut data = Reader(data);
        if data.take(4)? != b"TZif" {
            return None;
        }
        let version = match data.take(16)?[0] {
            0 => 1,
            b'2' => 2,
            b'3' => 3,
            _ => return None,
        };
        let mut counts = data.counts()?;
        // A second section with longer times follows the first one and its own header.
        let size = if version > 1 {
            data.take(counts.section_len(4) + 20)?;
            counts = data.counts()?;
            8
        } else {
            4
        };
        let times = data.take(counts.changes * size)?;
        let indexes = data.take(counts.changes)?;
        let types = data.take(counts.types * 6)?;
        let names = data.take(counts.names)?;
        data.take(counts.leaps * (size + 4))?;
        data.take(counts.indicators)?;
        let rule = match data.0 {
            [b'\n', rule @ .., b'\n'] if !rule.is_empty() => Some(Rule::parse(rule)?),
            _ => None,
        };

        let types = types.as_chunks::<6>().0.iter();
        let types: Vec<(i32, bool)> = types
            .map(|[a, b, c, d, summer, name]| {
                let offset = i32::from_be_bytes([*a, *b, *c, *d]);
                (usize::from(*name) < names.len()).then_some((offset, *summer != 0))
            })
            .collect::<Option<_>>()?;
        let offsets: Vec<i32> = (indexes.iter())
            .map(|index| Some(types.get(usize::from(*index))?.0))
            .collect::<Option<_>>()?;
        let times: Vec<i64> = if size == 8 {
            let times = times.as_chunks().0.iter();
            times.map(|time| i64::from_be_bytes(*time)).collect()
        } else {
            let times = times.as_chunks().0.iter();
            times.map(|time| i32::from_be_bytes(*time).into()).collect()
        };
        let mut file = Self {
            first: types.get(first_type(&types, indexes))?.0,
            changes: Vec::with_capacity(times.len()),
            rule,
        };
        if !times.is_sorted() {
            return None;
        }
        for (time, offset) in times.into_iter().zip(offsets) {
            // Go finds the last one of a second.
            file.changes.pop_if(|(last, _)| *last == time);
            file.changes.push((time, offset));
        }
        Some(file)
    }

    fn zone(mut self) -> Option<TimeZone> {
        // No schedule has a time outside of what jiff can count.
        let (min, max) = (Timestamp::MIN.as_second(), Timestamp::MAX.as_second());
        let early = self.changes.partition_point(|(at, _)| *at <= min);
        if let Some((_, offset)) = self.changes.drain(..early).next_back() {
            self.first = offset;
        }
        if self.changes.last().is_some_and(|(at, _)| *at > max) {
            self.changes.retain(|(at, _)| *at <= max);
            self.rule = None;
        }
        // One that leaves the offset as it was changes no time, and a search has to look past
        // each. Only the last one says something: from when on the rule counts.
        let ruled = self.rule.as_ref().and(self.changes.last()).copied();
        let mut offset = self.first;
        self.changes.retain(|change| {
            let same = std::mem::replace(&mut offset, change.1) == change.1;
            !same || Some(*change) == ruled
        });

        // Schedules never show an abbreviation, so all types share an empty one. Only the
        // last change must have the one of the rule, which jiff compares with it.
        let mut types = vec![(self.first, false, 0)];
        let mut names = vec![0];
        let mut changes = Vec::with_capacity(self.changes.len());
        for (at, offset) in self.changes {
            let index = types.iter().position(|(known, ..)| *known == offset);
            let index = index.unwrap_or_else(|| {
                types.push((offset, false, 0));
                types.len() - 1
            });
            changes.push((at, u8::try_from(index).ok()?));
        }
        let mut text = String::new();
        if let Some(rule) = self.rule {
            if let Some((at, index)) = changes.last_mut() {
                let at = Timestamp::from_second(*at).ok()?;
                let info = rule.zone.to_offset_info(at);
                *index = u8::try_from(types.len()).ok()?;
                types.push((info.offset().seconds(), info.dst().is_dst(), 1));
                names.extend(info.abbreviation().bytes().chain([0]));
            }
            text = rule.text;
        }
        let unused = section(&[], &[(0, false, 0)], &[0]);
        let used = section(&changes, &types, &names);
        let rule = format!("\n{text}\n").into_bytes();
        TimeZone::tzif("", &[unused, used, rule].concat()).ok()
    }
}

/// The type of the time before the first change (`lookupFirstZone`).
fn first_type(types: &[(i32, bool)], indexes: &[u8]) -> usize {
    let first = indexes.first().map_or(0, |first| usize::from(*first));
    if !indexes.contains(&0) {
        return 0;
    }
    let standard = |(_, summer): &(i32, bool)| !summer;
    let before = if types[first].1 {
        types[..first].iter().rposition(standard)
    } else {
        None
    };
    before
        .or_else(|| types.iter().position(standard))
        .unwrap_or(0)
}

/// One section of a file, with its header. Each type has its offset, whether it is summer
/// time and where its name begins.
fn section(changes: &[(i64, u8)], types: &[(i32, bool, u8)], names: &[u8]) -> Vec<u8> {
    let mut data = b"TZif3".to_vec();
    data.extend([0; 15]);
    for count in [0, 0, 0, changes.len(), types.len(), names.len()] {
        data.extend((count as u32).to_be_bytes());
    }
    data.extend(changes.iter().flat_map(|(at, _)| at.to_be_bytes()));
    data.extend(changes.iter().map(|(_, index)| index));
    for (offset, summer, name) in types {
        data.extend(offset.to_be_bytes());
        data.extend([u8::from(*summer), *name]);
    }
    data.extend(names);
    data
}

/// Reads the data front to back, as Go's `dataIO` does.
struct Reader<'a>(&'a [u8]);

impl<'a> Reader<'a> {
    fn take(&mut self, len: u64) -> Option<&'a [u8]> {
        let (taken, rest) = self.0.split_at_checked(usize::try_from(len).ok()?)?;
        self.0 = rest;
        Some(taken)
    }

    fn counts(&mut self) -> Option<Counts> {
        let mut next = || {
            let bytes = self.take(4)?.try_into().ok()?;
            Some(u64::from(u32::from_be_bytes(bytes)))
        };
        Some(Counts {
            // Whether a change was given in UTC, and whether in standard time.
            indicators: next()? + next()?,
            leaps: next()?,
            changes: next()?,
            types: next()?,
            names: next()?,
        })
    }
}

/// How much of each there is in a section, in the order of its header.
struct Counts {
    indicators: u64,
    leaps: u64,
    changes: u64,
    types: u64,
    names: u64,
}

impl Counts {
    /// The bytes of a section whose times have `size` bytes.
    fn section_len(&self, size: u64) -> u64 {
        self.changes * (size + 1)
            + self.types * 6
            + self.names
            + self.leaps * (size + 4)
            + self.indicators
    }
}

#[cfg(test)]
mod tests {
    use super::ZoneData;

    #[test]
    fn copies_of_a_file_are_read_once() {
        let file = ZoneData::from(b"no zone file".to_vec());
        assert!(file.clone().zone().is_err());
        assert!(file.0.zone.get().is_some());
    }
}
