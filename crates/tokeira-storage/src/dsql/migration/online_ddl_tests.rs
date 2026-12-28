//! Restrict what can run while a previous release still reads and writes its tables.

use std::collections::BTreeSet;

use super::{
    EMBEDDED_MIGRATIONS, MigrationRunner,
    builds::{independent_addition, plain_batches},
    parse_async_index_spec,
};
use crate::dsql::{MINIMUM_SERVED_VERSION, validation::identifier_tokens};

// Each entry must explain why no startup or serving path needs this index
// before the build over existing rows finishes. Drops have no exception.
const EXISTING_TABLE_INDEXES: &[(&str, &str)] = &[];

fn additive(sql: &str, new_tables: &mut BTreeSet<String>) -> bool {
    let sql = sql
        .lines()
        .map(|line| line.split("--").next().unwrap_or_default())
        .collect::<Vec<_>>()
        .join(" ")
        .to_ascii_uppercase();
    let sql = sql.trim().strip_suffix(';').unwrap_or(sql.trim());
    if sql.contains(';') || sql.contains("/*") {
        return false;
    }
    let words = identifier_tokens(sql);
    if words.contains(&"DROP") {
        return false;
    }
    match words.as_slice() {
        ["CREATE", "TABLE", "IF", "NOT", "EXISTS", table, ..] => {
            new_tables.insert(table.trim_matches('"').to_owned())
        }
        [
            "ALTER",
            "TABLE",
            _,
            "ADD",
            "COLUMN",
            "IF",
            "NOT",
            "EXISTS",
            _,
            _,
            ..,
        ] => {
            !sql.contains(',')
                && !words.iter().any(|word| {
                    matches!(
                        *word,
                        "DEFAULT"
                            | "PRIMARY"
                            | "UNIQUE"
                            | "CHECK"
                            | "REFERENCES"
                            | "SERIAL"
                            | "BIGSERIAL"
                            | "SMALLSERIAL"
                            | "GENERATED"
                    )
                })
                && !words.windows(2).any(|pair| pair == ["NOT", "NULL"])
        }
        ["CREATE", "INDEX", "ASYNC", "IF", "NOT", "EXISTS", ..]
        | [
            "CREATE",
            "UNIQUE",
            "INDEX",
            "ASYNC",
            "IF",
            "NOT",
            "EXISTS",
            ..,
        ] => parse_async_index_spec(sql).is_some_and(|index| {
            new_tables.contains(&index.table)
                || EXISTING_TABLE_INDEXES.iter().any(|(name, reason)| {
                    index.name.eq_ignore_ascii_case(name) && !reason.trim().is_empty()
                })
        }),
        _ => false,
    }
}

#[test]
fn online_migrations_only_add_and_do_not_scan_existing_tables() {
    let mut new_tables = BTreeSet::new();
    for migration in EMBEDDED_MIGRATIONS
        .iter()
        .filter(|m| m.version > MINIMUM_SERVED_VERSION)
    {
        assert!(
            additive(migration.sql, &mut new_tables),
            "unsafe online migration {}",
            migration.path
        );
    }
}

#[test]
fn rejects_destructive_non_repeatable_and_blocking_changes() {
    let mut tables = BTreeSet::new();
    for good in [
        "CREATE TABLE IF NOT EXISTS fresh (id integer PRIMARY KEY);",
        "ALTER TABLE old ADD COLUMN IF NOT EXISTS value text;",
        "CREATE INDEX ASYNC IF NOT EXISTS i ON fresh (id);",
        "CREATE UNIQUE INDEX ASYNC IF NOT EXISTS j ON fresh (id);",
    ] {
        assert!(additive(good, &mut tables), "{good}");
    }
    for bad in [
        "CREATE TABLE t (k int);",
        "ALTER TABLE old ADD COLUMN c text",
        "ALTER TABLE old ADD COLUMN IF NOT EXISTS c text UNIQUE",
        "ALTER TABLE old ADD COLUMN IF NOT EXISTS c int CHECK(c > 0)",
        "ALTER TABLE old ADD COLUMN IF NOT EXISTS c int REFERENCES other(id)",
        "ALTER TABLE old ADD COLUMN IF NOT EXISTS c text NOT\n NULL",
        "ALTER TABLE old ADD COLUMN IF NOT EXISTS c text DEFAULT 'a'",
        "ALTER TABLE old ADD COLUMN IF NOT EXISTS c int DEFAULT(0)",
        "ALTER TABLE old ADD COLUMN IF NOT EXISTS c text DEFAULT'a'",
        "ALTER TABLE old ADD COLUMN IF NOT EXISTS c int DEFAULT-1",
        r#"ALTER TABLE old ADD COLUMN IF NOT EXISTS c int REFERENCES"other"(id)"#,
        r#"ALTER TABLE old ADD COLUMN IF NOT EXISTS c text COLLATE "C"UNIQUE"#,
        "ALTER TABLE old ADD COLUMN IF NOT EXISTS c serial",
        "ALTER TABLE old ADD COLUMN IF NOT EXISTS c bigserial",
        "ALTER TABLE old ADD COLUMN IF NOT EXISTS c smallserial",
        "ALTER TABLE old ADD COLUMN IF NOT EXISTS c int GENERATED ALWAYS AS IDENTITY",
        "ALTER TABLE old ADD COLUMN IF NOT EXISTS c int PRIMARY KEY",
        "ALTER TABLE old DROP COLUMN c",
        "DROP INDEX IF EXISTS i",
        "DROP TABLE IF EXISTS fresh",
        "CREATE INDEX ASYNC IF NOT EXISTS i ON old (id)",
        "CREATE UNIQUE INDEX ASYNC IF NOT EXISTS i ON old (id)",
        "CREATE INDEX IF NOT EXISTS i ON fresh (id)",
        "CREATE INDEX ASYNC i ON fresh (id)",
        "CREATE TABLE IF NOT EXISTS t (id integer); DROP TABLE old;",
        "DELETE FROM old",
    ] {
        assert!(!additive(bad, &mut tables), "{bad}");
    }
}

/// A comment may name another index, which the statement then doesn't need.
fn statement(sql: &str) -> String {
    sql.lines()
        .map(|line| line.split("--").next().unwrap_or_default())
        .collect::<Vec<_>>()
        .join(" ")
        .to_ascii_uppercase()
}

// An index may depend on the preceding table commit. A statement that
// names a preceding index has to start after that index's validation.
#[test]
fn no_embedded_addition_crosses_a_build_it_needs() {
    let files = MigrationRunner::embedded().discover().unwrap();
    let mut indexes = BTreeSet::new();
    let mut together = 0;
    for batch in plain_batches(&files) {
        indexes.clear();
        for file in batch {
            if !indexes.is_empty() {
                assert!(independent_addition(&file.sql));
                let sql = statement(&file.sql);
                assert!(
                    !identifier_tokens(&sql)
                        .iter()
                        .any(|word| indexes.contains(*word)),
                    "{}",
                    file.name
                );
            }
            if let Some(index) = parse_async_index_spec(&file.sql) {
                indexes.insert(index.name.to_ascii_uppercase());
            }
        }
        together = together.max(indexes.len());
    }
    assert!(together >= 3);
    indexes.clear();
    for file in files
        .iter()
        .filter(|file| file.version > MINIMUM_SERVED_VERSION)
    {
        if !independent_addition(&file.sql) {
            indexes.clear();
        }
        let sql = statement(&file.sql);
        assert!(
            !identifier_tokens(&sql)
                .iter()
                .any(|word| indexes.contains(*word)),
            "{}",
            file.name
        );
        if let Some(index) = parse_async_index_spec(&file.sql) {
            indexes.insert(index.name.to_ascii_uppercase());
        }
    }
    assert!(!independent_addition(
        "ALTER TABLE t ADD CONSTRAINT c UNIQUE USING INDEX idx"
    ));
    assert!(!independent_addition("DROP INDEX IF EXISTS idx"));
}
