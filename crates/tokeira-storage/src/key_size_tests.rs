//! Whether the longest IDs fit the keys of the tables from V137 on.
//!
//! DSQL refuses a row whose key is too large only when the row is written, so a table with
//! such a key looks right until a caller chooses a long ID.

use std::{collections::BTreeMap, fs, path::Path};

/// The first migration whose tables are checked.
const FIRST_VERSION: u32 = 137;

/// The largest primary key that a live cluster has taken, in bytes of its columns: a
/// namespace and a schedule ID of 977 bytes. DSQL gives 1 KiB as its limit, but it has
/// refused 1,016 bytes, and it doesn't say what else it counts.
const LARGEST_PRIMARY_KEY: usize = 993;

/// The largest entry of a secondary index that a live cluster has taken. It counts the
/// table's key, which DSQL may add to the columns of the index.
const LARGEST_INDEX_ENTRY: usize = 1003;

/// The longest value of each text column that is part of a key.
const TEXT_BYTES: [(&str, &str, usize); 3] = [
    // A SHA-256 in hexadecimal.
    ("tokeira_batch_operation", "job_key", 64),
    // v1.32.0 puts 23 bytes before it and allows 1,000 for both.
    ("tokeira_schedule", "schedule_id", 977),
    // `LONGEST_NAME` in `dsql/nexus_endpoint.rs`. The default limit of a call is 200.
    ("nexus_endpoint", "name", 987),
];

#[derive(Debug, Default)]
struct Table {
    /// The type of each column.
    columns: BTreeMap<String, String>,
    primary_key: Vec<String>,
    /// The index that each unique constraint makes, with its columns.
    unique: Vec<(String, Vec<String>)>,
}

impl Table {
    /// Read the part of a statement in lower case behind the first parenthesis, with a
    /// column, the key or a named constraint on each line.
    fn parse(body: &str) -> Self {
        let mut table = Self::default();
        for line in body.lines() {
            let line = line.trim().trim_end_matches(',');
            if let Some(columns) = line.strip_prefix("primary key ") {
                table.primary_key = names(columns);
            } else if let Some(constraint) = line.strip_prefix("constraint ") {
                let (name, rest) = constraint.split_once(" unique ").unwrap();
                let columns = rest.split_inclusive(')').next().unwrap();
                table.unique.push((name.to_owned(), names(columns)));
            } else if let Some((column, rest)) = line.split_once(' ') {
                if rest.contains("primary key") {
                    table.primary_key = vec![column.to_owned()];
                }
                let kind = rest.split(' ').next().unwrap_or_default();
                table.columns.insert(column.to_owned(), kind.to_owned());
            }
        }
        assert!(!table.primary_key.is_empty(), "{table:?} has no key");
        table
    }

    fn bytes(&self, table: &str, columns: &[String]) -> usize {
        let bytes = |column: &String| match self.columns[column].as_str() {
            "smallint" => 2,
            "integer" => 4,
            "bigint" | "timestamptz" => 8,
            "uuid" => 16,
            "text" => {
                let known = TEXT_BYTES
                    .iter()
                    .find(|known| (known.0, known.1) == (table, column));
                known
                    .unwrap_or_else(|| panic!("how long can {table}.{column} be?"))
                    .2
            }
            other => panic!("how large is {table}.{column}, a {other}?"),
        };
        columns.iter().map(bytes).sum()
    }
}

/// The names in a list in parentheses.
fn names(list: &str) -> Vec<String> {
    let list = list.trim_matches(['(', ')', ';']);
    list.split(',').map(|name| name.trim().to_owned()).collect()
}

/// The bytes of the primary key of each table that `statements` create, and those of each
/// entry of an index on one of them. The columns that an index only includes are no part of
/// its key. An index of an older table is left out.
fn key_sizes(statements: &[String]) -> (BTreeMap<String, usize>, BTreeMap<String, usize>) {
    let mut tables = BTreeMap::new();
    let (mut keys, mut indexes) = (BTreeMap::new(), BTreeMap::new());
    for statement in statements {
        if let Some(rest) = statement.strip_prefix("create table if not exists ") {
            let (name, body) = rest.split_once(" (").unwrap();
            let table = Table::parse(body);
            let key = table.bytes(name, &table.primary_key);
            keys.insert(name.to_owned(), key);
            for (index, columns) in &table.unique {
                indexes.insert(index.clone(), table.bytes(name, columns) + key);
            }
            tables.insert(name.to_owned(), table);
        } else if statement.contains(" index async ") {
            let words: Vec<_> = statement.split_whitespace().collect();
            let on = words.iter().position(|word| *word == "on").unwrap();
            let (index, name) = (words[on - 1], words[on + 1]);
            let start = statement.find('(').unwrap();
            let end = statement.find(')').unwrap();
            let columns = names(&statement[start..=end]);
            if let Some(table) = tables.get(name) {
                let entry = table.bytes(name, &columns) + table.bytes(name, &table.primary_key);
                indexes.insert(index.to_owned(), entry);
            }
        }
    }
    (keys, indexes)
}

/// The statements of the migrations from [`FIRST_VERSION`] on, in order and in lower case.
fn statements() -> Vec<String> {
    let directory = Path::new(env!("CARGO_MANIFEST_DIR")).join("migrations");
    let mut files = BTreeMap::new();
    for entry in fs::read_dir(directory).unwrap() {
        let path = entry.unwrap().path();
        let name = path.file_name().unwrap().to_str().unwrap();
        let version = name
            .strip_prefix('V')
            .and_then(|name| name.split_once("__"));
        if let Some(version) = version.and_then(|(version, _)| version.parse::<u32>().ok())
            && version >= FIRST_VERSION
        {
            let sql = fs::read_to_string(&path).unwrap().to_lowercase();
            let lines = sql
                .lines()
                .filter(|line| !line.trim_start().starts_with("--"));
            files.insert(version, lines.collect::<Vec<_>>().join("\n"));
        }
    }
    files.into_values().collect()
}

#[test]
fn a_key_is_read_however_the_table_names_it() {
    let own_line = "create table if not exists one (\n    id uuid,\n    at timestamptz not null,\n    \
                    primary key (id, at)\n);";
    let column_line = "create table if not exists two (\n    number integer primary key,\n    \
                       at timestamptz\n);";
    let index = "create index async if not exists idx_two\non two (at)\ninclude (number);";
    let older = "create index async if not exists idx_old on old (name);";
    let unique = "create table if not exists three (\n    id uuid not null primary key,\n    \
                  at bigint,\n    constraint three_at unique (at) include (id)\n);";
    let statements = [own_line, column_line, index, older, unique].map(str::to_owned);
    let (keys, indexes) = key_sizes(&statements);
    assert_eq!(
        keys,
        BTreeMap::from([("one".into(), 24), ("two".into(), 4), ("three".into(), 16)])
    );
    assert_eq!(
        indexes,
        BTreeMap::from([("idx_two".into(), 12), ("three_at".into(), 24)])
    );
}

#[test]
fn the_longest_ids_fit_every_key() {
    let (keys, indexes) = key_sizes(&statements());
    for table in [
        "tokeira_batch_operation",
        "tokeira_batch_operation_part",
        "tokeira_schedule",
        "tokeira_schedule_value",
        "nexus_endpoint",
        "fast_path_log",
        "fast_path_segment",
        "fast_path_active_run",
        "fast_path_finished_run",
        "fast_path_run_part",
        "fast_path_last_run",
    ] {
        assert!(keys.contains_key(table), "{table} was not read");
    }
    for index in [
        "idx_batch_operation_running",
        "idx_schedule_wake",
        "idx_schedule_asked",
        "nexus_endpoint_name_key",
        "idx_fast_path_active_run_due",
        "idx_fast_path_active_run_namespace",
        "idx_fast_path_finished_run_delete",
        "idx_fast_path_finished_run_namespace",
    ] {
        assert!(indexes.contains_key(index), "{index} was not read");
    }
    for (found, largest) in [(keys, LARGEST_PRIMARY_KEY), (indexes, LARGEST_INDEX_ENTRY)] {
        for (name, bytes) in found {
            assert!(
                bytes <= largest,
                "{name} has up to {bytes} bytes, over {largest}"
            );
        }
    }
}
