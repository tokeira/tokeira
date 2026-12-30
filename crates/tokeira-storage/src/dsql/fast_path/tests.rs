//! What can be known of the statements without a database.

use std::{borrow::Cow, error::Error, fmt};

use proptest::prelude::*;
use sqlx::error::ErrorKind;

use super::*;
use crate::fast_path::{APPEND_ROWS, DeleteRun, StoreLastRun, StoreRun, Trim, is_unreadable};

const OWNER: Uuid = Uuid::from_u128(1);

/// An append that does everything once, in each of the ways that there are.
struct Everything {
    segments: [Segment; 2],
    stored: Vec<StoreRun>,
    parts: [RunPart; 1],
    deleted: Vec<DeleteRun>,
}

impl Everything {
    fn new() -> Self {
        let mut number = 0;
        let mut next = || {
            number += 1;
            Uuid::from_u128(number)
        };
        let at = OffsetDateTime::UNIX_EPOCH;
        let places = [
            Place::Active { due_at: at },
            Place::Finished { delete_at: at },
        ];
        let tables = [RunTable::Active, RunTable::Finished];
        let mut stored = Vec::new();
        for place in places {
            for replaces in [None, Some(tables[0]), Some(tables[1])] {
                for last_run in [None, Some(false), Some(true)] {
                    stored.push(StoreRun {
                        run: RunKey(next()),
                        namespace: NamespaceId(next()),
                        version: 1,
                        place,
                        parts: 0,
                        body: b"copy".to_vec(),
                        replaces,
                        last_run: last_run.map(|replaces| StoreLastRun {
                            id: IdHash(next()),
                            body: b"last run".to_vec(),
                            replaces,
                        }),
                    });
                }
            }
        }
        let deleted = tables.map(|table| DeleteRun {
            run: RunKey(next()),
            copy: Some(table),
            parts: [0, 1].map(|part| PartKey { part, version: 1 }).to_vec(),
            last_run: Some((IdHash(next()), RunKey(next()))),
        });
        Self {
            segments: [5, 6].map(|number| Segment {
                number,
                begins: Begins::Frame,
                body: b"changes".to_vec(),
            }),
            stored,
            parts: [RunPart {
                run: RunKey(next()),
                part: 0,
                version: 1,
                body: b"part".to_vec(),
            }],
            deleted: deleted.to_vec(),
        }
    }

    fn append(&self) -> Append<'_> {
        Append {
            log: 0,
            owner: OWNER,
            first: 5,
            segments: &self.segments,
            stored: &self.stored,
            parts: &self.parts,
            deleted: &self.deleted,
            trim: Some(Trim {
                from: 1,
                first_segment: 4,
                running: 2,
                running_bytes: 3,
            }),
        }
    }
}

fn text(append: &Append<'_>) -> String {
    append.check().unwrap();
    let statement = append::statement(append).unwrap();
    statement.sql().as_str().to_owned()
}

#[test]
fn an_append_of_one_segment_is_what_was_measured() {
    let all = Everything::new();
    let append = Append {
        segments: &all.segments[..1],
        stored: &[],
        parts: &[],
        deleted: &[],
        trim: None,
        ..all.append()
    };
    let words = |text: &str| text.split_whitespace().collect::<Vec<_>>().join(" ");
    assert_eq!(
        words(&text(&append)),
        "WITH own AS (SELECT 1 FROM fast_path_log \
         WHERE log = $1 AND owner = $2 AND first_segment <= $3) \
         INSERT INTO fast_path_segment (log, segment, begins, body) \
         SELECT $1, s.segment, s.begins, s.body \
         FROM (VALUES ($4::bigint, $5::smallint, $6::bytea)) AS s(segment, begins, body) \
         WHERE EXISTS (SELECT 1 FROM own)"
    );
}

// The forms that are several times slower on DSQL do the same, so only this test tells.
#[test]
fn each_part_of_an_append_has_the_form_that_dsql_is_fast_with() {
    let all = Everything::new();
    let text = text(&all.append());
    assert!(!text.contains("RETURNING") && !text.contains("ON CONFLICT"));

    // A part that doesn't look at the log's beginning would let a late attempt through.
    let condition = " WHERE log = $1 AND owner = $2 AND first_segment <= $3)";
    let (own, parts) = text.split_once(",\n").unwrap();
    assert!(own.ends_with(condition), "{own}");
    let (parts, segments) = parts.rsplit_once('\n').unwrap();
    assert!(segments.starts_with("INSERT INTO fast_path_segment "));
    assert!(segments.ends_with(" WHERE EXISTS (SELECT 1 FROM own)"));

    let mut names = Vec::new();
    for part in parts.split(",\n") {
        let (name, statement) = part.split_once(" AS (").unwrap();
        names.push(name);
        let kind = statement.split(' ').next().unwrap();
        match (name, kind) {
            ("begun", "UPDATE") => assert!(statement.ends_with(condition), "{part}"),
            ("trimmed", "DELETE") => {
                assert!(statement.contains(" WHERE log = $1 AND segment >= $"));
                assert!(statement.contains(" AND segment < (SELECT $"), "{part}");
                assert!(statement.ends_with("::bigint FROM own))"), "{part}");
            }
            (_, "INSERT") => {
                assert!(statement.ends_with(" WHERE EXISTS (SELECT 1 FROM own))"));
            }
            (_, "UPDATE" | "DELETE") => {
                assert!(!statement.contains("EXISTS"), "{part}");
                let (_, keys) = statement.split_once(" = ANY((SELECT $").unwrap();
                // The cast behind the parentheses makes one value of what is in them.
                assert!(keys.contains("::uuid[] FROM own)::uuid[])"), "{part}");
                if name == "ids_gone" {
                    // Which run a row names is only looked at once its key has found it.
                    let (_, named) = keys.split_once(" FROM own)::uuid[]) AND ").unwrap();
                    assert!(named.starts_with("run_key = ANY($"), "{part}");
                    assert!(named.ends_with("::uuid[]))"), "{part}");
                }
            }
            _ => panic!("an unknown part: {part}"),
        }
    }
    let expected = [
        "active_gone",
        "active_again",
        "active_new",
        "finished_gone",
        "finished_again",
        "finished_new",
        "ids_gone",
        "ids_again",
        "ids_new",
        "parts_gone",
        "parts_new",
        "trimmed",
        "begun",
    ];
    assert_eq!(names, expected);
}

#[test]
fn an_append_with_nothing_to_do_in_a_table_doesnt_name_it() {
    let all = Everything::new();
    let of = |stored: &[StoreRun]| {
        text(&Append {
            stored,
            parts: &[],
            deleted: &[],
            trim: None,
            ..all.append()
        })
    };
    let new = of(&all.stored[..1]);
    assert!(new.contains("active_new"));
    for other in ["finished", "last_run", "run_part", "gone", "again"] {
        assert!(!new.contains(other), "{other}: {new}");
    }
    // A run that moves leaves its table and is new in the other one.
    let finished = all.stored.iter().find(|run| {
        run.replaces == Some(RunTable::Active) && run.place.table() == RunTable::Finished
    });
    let moved = of(std::slice::from_ref(finished.unwrap()));
    assert!(moved.contains("active_gone") && moved.contains("finished_new"));
    assert!(!moved.contains("again"));
}

/// The most values that PostgreSQL takes with one statement.
const BOUND: usize = 65_535;

#[test]
fn the_largest_append_binds_no_more_than_a_statement_may() {
    let all = Everything::new();
    let mut stored = Vec::new();
    for number in 0..APPEND_ROWS - 1 {
        stored.push(StoreRun {
            run: RunKey(Uuid::from_u128(number as u128)),
            last_run: None,
            ..all.stored[0].clone()
        });
    }
    let append = Append {
        segments: &all.segments[..1],
        stored: &stored,
        parts: &[],
        deleted: &[],
        trim: None,
        ..all.append()
    };
    let text = text(&append);
    let last = text
        .split('$')
        .skip(1)
        .map(|rest| {
            let digits = rest.split(|c: char| !c.is_ascii_digit()).next().unwrap();
            digits.parse::<usize>().unwrap()
        })
        .max();
    assert!(last.is_some_and(|last| last < BOUND), "{last:?}");
}

#[test]
fn a_read_of_the_log_ends_with_the_largest_number() {
    assert_eq!(last_asked(5, 1), 5);
    assert_eq!(last_asked(5, 8), 12);
    // The caller asks for nothing after this one.
    assert_eq!(last_asked(i64::MAX - 1, 8), i64::MAX);
    assert_eq!(last_asked(i64::MAX, 1), i64::MAX);
    assert_eq!(at_most(9), 9);
    assert_eq!(at_most(usize::MAX), i64::MAX);
}

/// A log that changes while a page of it is read.
struct Changing<'a> {
    there: &'a [Segment],
    /// What it has after `before` reads.
    later: &'a [Segment],
    before: usize,
    reads: usize,
    /// How many segments the reads have brought.
    fetched: usize,
}

impl<'a> Changing<'a> {
    fn new(there: &'a [Segment], later: &'a [Segment], before: usize) -> Self {
        Self {
            there,
            later,
            before,
            reads: 0,
            fetched: 0,
        }
    }

    fn read(&mut self) -> &[Segment] {
        self.reads += 1;
        assert!(self.reads < 100, "the page never ends");
        if self.reads > self.before {
            self.later
        } else {
            self.there
        }
    }
}

impl SegmentReads for Changing<'_> {
    async fn range(&mut self, _: i16, from: i64, to: i64) -> Result<Vec<Segment>> {
        let range = from.cast_unsigned()..=to.cast_unsigned();
        let there = self.read().iter();
        let there = there.filter(|segment| range.contains(&segment.number));
        let there: Vec<_> = there.cloned().collect();
        self.fetched += there.len();
        Ok(there)
    }

    async fn next(&mut self, _: i16, from: i64) -> Result<Option<i64>> {
        let mut numbers = self.read().iter().map(|segment| segment.number);
        let next = numbers.find(|number| *number >= from.cast_unsigned());
        Ok(next.map(u64::cast_signed))
    }
}

fn numbered(numbers: impl IntoIterator<Item = u64>) -> Vec<Segment> {
    let segment = |number| Segment {
        number,
        begins: Begins::Frame,
        body: b"changes".to_vec(),
    };
    numbers.into_iter().map(segment).collect()
}

/// The page from `from` on of a log that has the segments `there`, and `later` after `before`
/// reads.
async fn read_changing(
    there: &[Segment],
    later: &[Segment],
    before: usize,
    from: i64,
    bytes: usize,
) -> Vec<Segment> {
    let mut log = Changing::new(there, later, before);
    read_segments(&mut log, 0, from, bytes).await.unwrap()
}

/// A reader with a slow connection comes down to this page. If the store brought more than the
/// page has, it would never get through, because a small segment says nothing of those behind it.
#[tokio::test]
async fn the_least_page_fetches_one_segment() {
    let small = numbered(1..=5);
    let large = numbered(6..=23).into_iter().map(|segment| Segment {
        body: vec![1; VALUE_BYTES],
        ..segment
    });
    let there: Vec<_> = small.into_iter().chain(large).collect();
    for bytes in [0, 7, VALUE_BYTES / 2, VALUE_BYTES] {
        for (from, first) in [(1, 0), (3, 2), (6, 5)] {
            let mut log = Changing::new(&there, &there, 0);
            let page = read_segments(&mut log, 0, from, bytes).await.unwrap();
            assert_eq!(log.fetched, 1, "{bytes} bytes from {from} on");
            assert!(page == there[first..=first]);
        }
    }
}

// To the owner, a log that goes on with another number than the next is one that somebody else
// has written to, and it stops for good.
#[tokio::test]
async fn a_page_never_begins_in_the_middle_of_an_append() {
    let ends = |page: &[Segment]| page.last().map(|last| last.number);
    for segments in [1, 8, 9, 64, 65, 100] {
        for bytes in [1, 8 * VALUE_BYTES, usize::MAX] {
            for before in 0..5 {
                let case = format!("{segments} segments, {bytes} bytes, after {before} reads");
                // The caller has read up to 1, and the append comes meanwhile.
                let there = numbered([1]);
                let appended = numbered(1..2 + segments);
                let page = read_changing(&there, &appended, before, 2, bytes).await;
                let last = ends(&page).unwrap_or(1);
                assert_eq!(page, numbered(2..=last), "{case}");
                assert!(before > 0 || last > 1, "nothing: {case}");

                // It asks from before the log's beginning.
                let there = numbered([100]);
                let appended = numbered(100..101 + segments);
                let page = read_changing(&there, &appended, before, 2, bytes).await;
                let last = ends(&page).unwrap_or_else(|| panic!("nothing: {case}"));
                assert_eq!(page, numbered(100..=last), "{case}");
            }
        }
    }
}

// The ranges of this page are 1 to 8, 9 to 40 and what comes after. Meanwhile another server
// takes the log over with a claim at 41, and its append at 42 trims what is before `first`.
#[tokio::test]
async fn a_page_ends_where_the_log_was_trimmed_between_two_ranges() {
    let there = numbered(1..=40);
    for first in 2..=42 {
        let trimmed = numbered(first..=42);
        for (before, next) in [(1, 9), (2, 41)] {
            let page = read_changing(&there, &trimmed, before, 1, 8 * VALUE_BYTES).await;
            let last = if first <= next { 42 } else { next - 1 };
            let case = format!("trimmed to {first} after {before} ranges");
            assert_eq!(page, numbered(1..=last), "{case}");
        }
    }
}

#[tokio::test]
async fn a_page_ends_at_the_largest_number() {
    let largest = i64::MAX.cast_unsigned();
    let there = numbered([largest - 1, largest]);
    for bytes in [1, VALUE_BYTES, 8 * VALUE_BYTES, usize::MAX] {
        let from = async |from| read_changing(&there, &there, 0, from, bytes).await;
        assert_eq!(from(i64::MAX).await, there[1..], "{bytes}");
        let all = from(i64::MAX - 1).await;
        let is_least = bytes <= VALUE_BYTES;
        let expected = if is_least { &there[..1] } else { &there[..] };
        assert_eq!(all, expected, "{bytes}");
        let nothing = read_changing(&there[..1], &there[..1], 0, i64::MAX, bytes).await;
        assert_eq!(nothing, [], "{bytes}");
    }
}

/// Parts that are as large as can be, in every version up to this one.
struct FullParts {
    versions: u64,
    read: usize,
}

impl PartReads for FullParts {
    async fn parts(&mut self, run: RunKey, parts: u16) -> Result<Vec<RunPart>> {
        self.read += 1;
        let part = |part, version| RunPart {
            run,
            part,
            version,
            body: vec![0; VALUE_BYTES],
        };
        let versions = 1..=self.versions;
        let numbers = (0..parts).flat_map(|number| versions.clone().map(move |of| (number, of)));
        Ok(numbers
            .map(|(number, version)| part(number, version))
            .collect())
    }
}

// The row of a run says how many parts it has, and a part can have two versions. By that number
// both runs would fit into one page.
#[tokio::test]
async fn a_page_ends_with_the_run_whose_parts_fill_it() {
    let copy = |run, parts| CopyRow {
        run: RunKey(Uuid::from_u128(run)),
        log: 0,
        namespace: NamespaceId(Uuid::nil()),
        version: 2,
        place: Place::Active {
            due_at: OffsetDateTime::UNIX_EPOCH,
        },
        parts,
        body: b"copy".to_vec(),
    };
    for (versions, parts, expected) in [(1, 5, 2), (2, 10, 1)] {
        let mut full = FullParts { versions, read: 0 };
        let copies = vec![copy(1, 5), copy(2, 0)];
        let runs = with_parts(&mut full, copies).await.unwrap();
        assert_eq!(runs[0].parts.len(), parts);
        assert_eq!((runs.len(), full.read), (expected, expected), "{versions}");
    }
}

/// What DSQL answers with.
#[derive(Debug)]
struct Answer {
    code: &'static str,
    constraint: Option<&'static str>,
}

impl fmt::Display for Answer {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "SQLSTATE {}", self.code)
    }
}

impl Error for Answer {}

impl sqlx::error::DatabaseError for Answer {
    fn message(&self) -> &str {
        self.code
    }

    fn code(&self) -> Option<Cow<'_, str>> {
        Some(Cow::Borrowed(self.code))
    }

    fn constraint(&self) -> Option<&str> {
        self.constraint
    }

    fn as_error(&self) -> &(dyn Error + Send + Sync + 'static) {
        self
    }

    fn as_error_mut(&mut self) -> &mut (dyn Error + Send + Sync + 'static) {
        self
    }

    fn into_error(self: Box<Self>) -> Box<dyn Error + Send + Sync + 'static> {
        self
    }

    fn kind(&self) -> ErrorKind {
        match self.code {
            "23505" => ErrorKind::UniqueViolation,
            _ => ErrorKind::Other,
        }
    }
}

#[test]
fn an_error_says_only_what_is_certain() {
    let database = |code, constraint| {
        let answer = Answer { code, constraint };
        anyhow::Error::from(sqlx::Error::from(answer)).context("an append")
    };
    let kind = |error: &anyhow::Error| match append_error(error) {
        AppendError::NotOwner => "not owner",
        AppendError::Taken => "taken",
        AppendError::RowExists => "row exists",
        AppendError::Refused(_) => "refused",
        AppendError::Unknown(_) => "unknown",
    };
    for (code, constraint, expected) in [
        ("23505", Some("fast_path_segment_pkey"), "taken"),
        ("23505", Some("fast_path_active_run_pkey"), "row exists"),
        ("23505", Some("fast_path_finished_run_pkey"), "row exists"),
        ("23505", Some("fast_path_run_part_pkey"), "row exists"),
        ("23505", Some("fast_path_last_run_pkey"), "row exists"),
        ("23505", None, "row exists"),
        // More than DSQL's limits, and data that no column can hold.
        ("54000", None, "refused"),
        ("54001", None, "refused"),
        ("22008", None, "refused"),
        // A conflict, a session that ends, and a statement that this release got wrong. The
        // last would come back each time, and the caller stops after 5 seconds.
        ("40001", None, "unknown"),
        ("57P01", None, "unknown"),
        ("42601", None, "unknown"),
    ] {
        assert_eq!(kind(&database(code, constraint)), expected, "{code}");
    }
    let broken = std::io::Error::from(std::io::ErrorKind::ConnectionReset);
    for error in [sqlx::Error::PoolTimedOut, sqlx::Error::Io(broken)] {
        assert_eq!(kind(&error.into()), "unknown");
    }
    let too_large = sqlx::Error::Encode("too large".into());
    assert_eq!(kind(&too_large.into()), "refused");
    assert_eq!(kind(&anyhow::anyhow!("no connection")), "unknown");
}

/// What a failed append says after an answer of DSQL, if a look finds `found`.
async fn failed(
    code: &'static str,
    constraint: Option<&'static str>,
    found: Result<(bool, bool)>,
) -> AppendError {
    let error = sqlx::Error::from(Answer { code, constraint });
    failed_append(&error.into(), async { found }).await
}

// An append that is sent again meets its own rows as well as its own segment, and DSQL may name
// either. If the caller took the first for the reason, it would send the rest once more.
#[tokio::test]
async fn a_row_that_exists_is_the_reason_only_if_the_append_is_not_durable() {
    // DSQL names a copy first, or nothing.
    for constraint in [Some("fast_path_active_run_pkey"), None] {
        let of = async |found| failed("23505", constraint, found).await;
        for owns in [true, false] {
            assert_eq!(of(Ok((true, owns))).await, AppendError::Taken);
        }
        assert_eq!(of(Ok((false, true))).await, AppendError::RowExists);
        // Another server can have trimmed the segment.
        let error = of(Ok((false, false))).await;
        assert!(matches!(error, AppendError::Unknown(_)), "{error}");
        let error = of(Err(anyhow::anyhow!("no connection"))).await;
        assert_eq!(error, AppendError::Unknown("no connection".into()));
    }
}

#[tokio::test]
async fn an_append_that_fails_for_another_reason_needs_no_look() {
    for (code, constraint) in [
        ("23505", Some("fast_path_segment_pkey")),
        ("40001", None),
        ("54000", None),
    ] {
        let error = sqlx::Error::from(Answer { code, constraint }).into();
        let look = async { panic!("a look after {code}") };
        assert_eq!(failed_append(&error, look).await, append_error(&error));
    }
}

#[test]
fn begins_survives_the_store() {
    for begins in [Begins::Frame, Begins::Rest, Begins::Claim] {
        assert_eq!(begins_of(begins_code(begins)).unwrap(), begins);
    }
    // A later release's segment isn't damage, and the error says so.
    let error = begins_of(3).unwrap_err();
    let unknown = UnknownStoredForm::in_chain(&error).expect("an unknown form");
    assert_eq!(unknown.found, 3);
    assert!(is_unreadable(&error.context("segment 7")));
}

/// Whoever reads such a row would ask for ever if this looked like a store that is gone.
#[test]
fn a_number_that_no_release_writes_is_told_from_a_failure() {
    assert_eq!(number::<u16>(i16::MAX, "format").unwrap(), 32_767);
    assert_eq!(number::<u64>(i64::MAX, "running").unwrap(), u64::MAX / 2);
    let errors = [
        number::<u16>(-1_i16, "format").map(drop),
        number::<u8>(256_i16, "log").map(drop),
        number::<u64>(-1_i64, "running").map(drop),
    ];
    let says = [
        "format is -1 in a row of the fast path",
        "log is 256 in a row of the fast path",
        "running is -1 in a row of the fast path",
    ];
    for (error, says) in errors.into_iter().zip(says) {
        let error = error.unwrap_err();
        assert_eq!(error.to_string(), says);
        assert!(is_unreadable(&error.context("log 2")));
    }
    assert!(!is_unreadable(&sqlx::Error::PoolTimedOut.into()));
    assert!(!is_unreadable(&anyhow::anyhow!("connection reset")));
}

// Feature: fast-path. A page has the rows up to the first that doesn't fit, at least one, and
// few rows are read for it and not used. The least page has one, and none is read beside it.
proptest! {
    #![proptest_config(ProptestConfig::with_cases(500))]

    #[test]
    fn a_page_is_filled_and_reads_little_beyond_it(
        rows in prop::collection::vec(
            prop_oneof![4 => 0usize..5_000, 1 => 0usize..=VALUE_BYTES],
            0..300,
        ),
        bytes in 0usize..PAGE_BYTES,
    ) {
        let mut room = Room::new(bytes);
        let (mut left, mut page, mut read) = (&rows[..], 0, 0);
        'page: loop {
            let ask = room.ask().min(left.len());
            if ask == 0 {
                break;
            }
            let (now, later) = left.split_at(ask);
            left = later;
            read += now.len();
            for row in now {
                if !room.take(*row) {
                    break 'page;
                }
                page += 1;
            }
        }
        let fits = |rows: &[usize]| rows.iter().sum::<usize>() <= bytes;
        prop_assert!(page <= 1 || fits(&rows[..page]));
        prop_assert!(page >= 1 || rows.is_empty());
        if bytes <= VALUE_BYTES {
            prop_assert!(read <= 1, "{read} for the least page");
            return Ok(());
        }
        // It ends early only where the next row could be too large for it.
        if let Some(next) = rows.get(page) {
            let largest = rows[..=page].iter().max().unwrap();
            let used: usize = rows[..page].iter().sum();
            prop_assert!(used + largest > bytes, "{next} would have fitted");
        }
        prop_assert!(read <= page + (4 * page).min(ROWS_READ), "{read} for {page}");
    }
}
