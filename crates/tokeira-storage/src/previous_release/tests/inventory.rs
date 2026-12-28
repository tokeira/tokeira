//! Check the design against the writers, independently of which examples
//! the generators know how to make. A new tag or column needs a reading by
//! the previous release and a decision about when it can be written.

use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    path::Path,
};

use crate::previous_release::forms::Form;

const DESIGN: &str = include_str!("../../../../../.kiro/specs/online-upgrades/design.md");

fn listed_names(heading: &str) -> BTreeSet<String> {
    let table = DESIGN.split_once(heading).expect("inventory heading").1;
    table
        .split("\n#")
        .next()
        .unwrap()
        .lines()
        .filter_map(|line| line.strip_prefix("| `"))
        .map(|line| {
            let (name, policy) = line.split_once("` | ").expect("stored form and reading");
            assert!(
                policy
                    .trim_end_matches('|')
                    .split('|')
                    .all(|cell| !cell.trim().is_empty()),
                "{line}"
            );
            name.to_string()
        })
        .collect()
}

// The source is available even for codecs behind a feature. Read declarations
// rather than matching a range of numbers, which would miss the next tag.
fn declarations(
    root: &Path,
    dir: &Path,
    found: &mut BTreeSet<String>,
    sections: &mut BTreeSet<u32>,
) {
    for entry in fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        let stem = path.file_stem().unwrap().to_str().unwrap();
        if stem == "previous_release" || stem.ends_with("tests") {
            continue;
        }
        if path.is_dir() {
            declarations(root, &path, found, sections);
            continue;
        }
        if !path.extension().is_some_and(|ext| ext == "rs") {
            continue;
        }
        let file = path.strip_prefix(root).unwrap().to_str().unwrap();
        let source = fs::read_to_string(&path).unwrap();
        for line in source.lines() {
            let line = line.trim_start();
            if !(line.starts_with("pub") || line.starts_with("const ")) {
                continue;
            }
            let Some((_, declaration)) = line.split_once("const ") else {
                continue;
            };
            let Some((name, rest)) = declaration.split_once(':') else {
                continue;
            };
            // A mask inside a section, a sentinel or a partition key can
            // change the reading of existing rows without changing a version.
            let stored_value = matches!(
                (file, name),
                ("codec/zero_limits.rs", "EXECUTION" | "RUN")
                    | ("chasm.rs", "REPLACED_RUNS_NAMESPACE")
                    | ("schedule.rs", "SCHEDULE_WAKE_BUCKETS")
                    | ("dsql/control_lease/ownership.rs", "RELEASED")
                    | ("dsql/migration/online.rs", "PREPARE_IDENTITY")
                    | (
                        "dsql/ledger/store.rs",
                        "KEY"
                            | "ENTRY_PREFIX"
                            | "RATE_KEY_PREFIX"
                            | "COUNT_KEY_PREFIX"
                            | "SHARD_KEY_PREFIX"
                    )
                    | ("dsql/ledger/policy/count.rs", "NODE_SHARDS")
            );
            if !((stored_value
                || name.starts_with("HISTORY_BATCH_V")
                || name.starts_with("SNAPSHOT_V")
                || name.ends_with("_ENVELOPES")
                || ["VERSION", "LAYOUT", "SECTION", "MAGIC", "TAG"]
                    .contains(&name.rsplit('_').next().unwrap()))
                && !(name == "SECTION" && rest.starts_with(" &str"))
                && !matches!(
                    name,
                    "ENVELOPE_MIGRATION_VERSION" | "MINIMUM_SERVED_VERSION"
                ))
            {
                continue;
            }
            let (_, value) = rest.split_once('=').expect("codec constant with a value");
            let value = value.trim().trim_end_matches(';');
            found.insert(format!("{file} {name} = {value}"));
            if file == "codec.rs" && name.ends_with("_SECTION") {
                assert!(
                    sections.insert(value.parse().unwrap()),
                    "reused section {value}"
                );
            }
        }
    }
}

#[test]
fn every_codec_and_section_has_a_reading() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    // Compare the instants themselves so a change of spelling is harmless.
    let mut found = BTreeSet::from([
        format!(
            "lease.rs FAR_EXPIRY (Unix seconds) = {}",
            crate::lease::FAR_EXPIRY.unix_timestamp()
        ),
        format!(
            "lease.rs FREE_SINCE (Unix seconds) = {}",
            crate::lease::FREE_SINCE.unix_timestamp()
        ),
        format!("lease.rs RELEASED_OWNER = {}", crate::lease::RELEASED_OWNER),
        format!(
            "tokeira-kernel OUTBOUND_STATE_VERSION = {}",
            tokeira_kernel::OUTBOUND_STATE_VERSION
        ),
        format!(
            "tokeira-types DATA_VERSION = {}",
            tokeira_types::data_version::DATA_VERSION.0
        ),
    ]);
    let mut sections = BTreeSet::new();
    declarations(&root, &root, &mut found, &mut sections);
    assert_eq!(found, listed_names("#### Stored layouts and sections"));
    let mut covered = (1..=crate::previous_release::codec::WORKFLOW_TASK_ORIGINAL_SCHEDULE_SECTION)
        .collect::<BTreeSet<_>>();
    for form in Form::ALL {
        covered.extend(form.state_section());
        covered.extend(form.history_section());
    }
    assert_eq!(sections, covered);
}

#[test]
fn every_event_detail_has_a_reading() {
    let source = include_str!("../../codec/history_details.rs");
    let body = source
        .split_once("enum EventDetail {")
        .unwrap()
        .1
        .split_once("\n}")
        .unwrap()
        .0;
    let variants = body
        .lines()
        .filter_map(|line| line.strip_prefix("    "))
        .filter(|line| line.starts_with(|c: char| c.is_ascii_uppercase()))
        .map(|line| line.split(['(', ' ', ',']).next().unwrap().to_owned())
        .collect();
    assert_eq!(listed_names("#### Details after events"), variants);
}

#[test]
fn every_new_table_column_and_index_has_a_reading() {
    let mut found = BTreeSet::new();
    let migrations = Path::new(env!("CARGO_MANIFEST_DIR")).join("migrations");
    for entry in fs::read_dir(migrations).unwrap() {
        let path = entry.unwrap().path();
        let Some((number, _)) = path.file_name().unwrap().to_str().unwrap().split_once("__") else {
            continue;
        };
        if number.trim_start_matches('V').parse::<u32>().unwrap() <= 136 {
            continue;
        }
        let sql = fs::read_to_string(&path)
            .unwrap()
            .lines()
            .map(|line| line.split("--").next().unwrap())
            .collect::<Vec<_>>()
            .join(" ")
            .to_lowercase();
        let words = sql
            .trim()
            .trim_end_matches(';')
            .split_whitespace()
            .collect::<Vec<_>>();
        let object = match words.as_slice() {
            ["create", "table", "if", "not", "exists", table, ..] => {
                let body = sql.split_once('(').unwrap().1.rsplit_once(')').unwrap().0;
                let mut depth = 0;
                let columns = body
                    .split(|c| {
                        match c {
                            '(' => depth += 1,
                            ')' => depth -= 1,
                            _ => {}
                        }
                        c == ',' && depth == 0
                    })
                    .map(|field| field.split_whitespace().next().unwrap())
                    .filter(|column| !matches!(*column, "primary" | "constraint" | "unique"))
                    .collect::<Vec<_>>();
                format!("{table} ({})", columns.join(", "))
            }
            [
                "alter",
                "table",
                table,
                "add",
                "column",
                "if",
                "not",
                "exists",
                column,
                ..,
            ] => format!("{table}.{column}"),
            ["create", "index", "async", "if", "not", "exists", index, ..]
            | [
                "create",
                "unique",
                "index",
                "async",
                "if",
                "not",
                "exists",
                index,
                ..,
            ] => index.to_string(),
            _ => panic!("unclassified migration {number}"),
        };
        found.insert(format!("{number} {object}"));
    }
    assert_eq!(found, listed_names("#### Schema additions after V136"));
}

// Include skipped fields too. Their exact values often go in a section
// or suffix that the positional reader alone cannot tell us about.
fn named_records(sources: &[&'static str]) -> BTreeMap<&'static str, Vec<&'static str>> {
    let mut records = BTreeMap::new();
    for source in sources {
        let mut lines = source.lines();
        while let Some(line) = lines.next() {
            let Some((_, name)) = line
                .strip_suffix(" {")
                .and_then(|line| line.split_once("struct "))
            else {
                continue;
            };
            if line.starts_with(char::is_whitespace) || line.starts_with('/') {
                continue;
            }
            let fields = lines
                .by_ref()
                .take_while(|line| *line != "}")
                .filter_map(|line| {
                    let line = line.trim();
                    if line.starts_with(['/', '#']) {
                        return None;
                    }
                    let (field, _) = line.split_once(": ")?;
                    field.split_whitespace().last()
                })
                .collect();
            records.insert(name, fields);
        }
    }
    records
}

#[test]
fn every_changed_field_of_a_copied_record_has_a_reading() {
    let previous = named_records(&[
        include_str!("../records.rs"),
        include_str!("../state.rs"),
        include_str!("../types.rs"),
    ]);
    let current = named_records(&[
        include_str!("../../api.rs"),
        include_str!("../../worker_compute.rs"),
        include_str!("../../namespace.rs"),
        include_str!("../../../../tokeira-kernel/src/state.rs"),
        include_str!("../../../../tokeira-kernel/src/outbound.rs"),
        include_str!("../../../../tokeira-types/src/payload.rs"),
        include_str!("../../../../tokeira-types/src/request.rs"),
        include_str!("../../../../tokeira-types/src/task_queue.rs"),
    ]);
    let mut changed = BTreeSet::new();
    assert_eq!(previous.len(), 44);
    for (name, mut old) in previous {
        // The version word precedes both namespace bodies and the old
        // decoder includes it in the document itself.
        let name = if name == "NamespaceDocument" {
            assert_eq!(old.remove(0), "version");
            "NamespaceDocumentV1"
        } else {
            name
        };
        let fields = &current[name];
        let common: Vec<_> = fields
            .iter()
            .copied()
            .filter(|field| old.contains(field))
            .collect();
        assert_eq!(common, old, "missing or reordered field of {name}");
        let added = fields
            .iter()
            .copied()
            .filter(|field| !old.contains(field))
            .collect::<Vec<_>>();
        if !added.is_empty() {
            changed.insert(format!("{name} {}", added.join(" ")));
        }
    }
    assert_eq!(
        changed,
        listed_names("#### Additional fields of copied records")
    );
}
