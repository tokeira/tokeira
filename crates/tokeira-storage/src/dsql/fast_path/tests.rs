//! What can be known of the statements without a database.

use std::{borrow::Cow, error::Error, fmt};

use proptest::prelude::*;
use sqlx::error::ErrorKind;

use super::*;
use crate::fast_path::{APPEND_ROWS, DeleteRun, StoreLastRun, StoreRun, Trim};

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
            last_run: Some(IdHash(next())),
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

// An append that is sent again meets its own rows as well as its own segment, and DSQL may name
// either. If the caller took the first for the reason, it would send the rest once more.
#[test]
fn a_row_that_exists_is_the_reason_only_if_the_segment_is_not_there() {
    assert_eq!(which_exists(Ok(true)), AppendError::Taken);
    assert_eq!(which_exists(Ok(false)), AppendError::RowExists);
    let error = which_exists(Err(anyhow::anyhow!("no connection")));
    assert_eq!(error, AppendError::Unknown("no connection".into()));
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
}

// Feature: fast-path. A page has the rows up to the first that doesn't fit, at least one, and
// few rows are read for it and not used.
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
        // It ends early only where the next row could be too large for it.
        if let Some(next) = rows.get(page) {
            let largest = rows[..=page].iter().max().unwrap();
            let used: usize = rows[..page].iter().sum();
            prop_assert!(used + largest > bytes, "{next} would have fitted");
        }
        prop_assert!(read <= page + (4 * page).min(ROWS_READ), "{read} for {page}");
    }
}
