//! Examples pin import boundaries and conservative refresh without executing mutants.

use std::{
    path::PathBuf,
    sync::atomic::{AtomicU64, Ordering},
};

use serde_json::json;
use tokeira_behaviour_model::catalog::Evidence;

use super::*;
use crate::ledger::{check_calibration, render_mutations};

static NEXT: AtomicU64 = AtomicU64::new(0);

struct Directory(PathBuf);
impl Drop for Directory {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.0).unwrap();
    }
}

fn fixture(summary: &str) -> (Directory, MutationEvidence, Ledger, RuleCatalog) {
    let directory = Directory(std::env::temp_dir().join(format!(
        "mutation-evidence-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    )));
    fs::create_dir(&directory.0).unwrap();
    let evidence =
        MutationEvidence::from_json(include_str!("../../../mutation-evidence.json")).unwrap();
    let ledger = Ledger::from_json(include_str!("../../../decision-evidence.json")).unwrap();
    let file = "crates/tokeira-edge/src/grpc/translate.rs";
    let function = "activity_retry_classification";
    let mutant = json!({"file":file, "function":{"function_name":function}, "package":"tokeira-edge", "name":format!("{file}:10:2: replace {function} with false")});
    fs::write(
        directory.0.join("inventory.json"),
        json!([mutant.clone()]).to_string(),
    )
    .unwrap();
    let manifest = json!({"version":1,"cargo_mutants":"cargo-mutants 27.1.0", "sources":{file:format!("fn {function}() -> bool {{ true }}")},"comparisons":ledger,"nextest_config":include_str!("../../../../../.config/nextest.toml"),"outcomes":["outcomes.json"]});
    fs::write(directory.0.join("run.json"), manifest.to_string()).unwrap();
    let (phase, status) = match summary {
        "CaughtMutant" => ("Test", json!({"Failure":100})),
        "MissedMutant" => ("Test", json!("Success")),
        "Timeout" => ("Test", json!("Timeout")),
        "Unviable" => ("Build", json!({"Failure":101})),
        _ => unreachable!(),
    };
    let report = json!({"cargo_mutants_version":"27.1.0","outcomes":[{"scenario":{"Mutant":mutant},"summary":summary,"log_path":"test.log","phase_results":[{"phase":phase,"process_status":status,"argv":["cargo","nextest","run","--package=tokeira-edge@0.8.0","--profile","behaviour-ledger","--run-ignored","all","--lib"]}]}]});
    fs::write(directory.0.join("outcomes.json"), report.to_string()).unwrap();
    let names: BTreeSet<_> = ledger
        .decisions
        .iter()
        .flat_map(|d| &d.tests)
        .filter(|t| t.crate_name == "tokeira-edge")
        .map(|t| &t.name)
        .collect();
    let log = names
        .into_iter()
        .map(|name| {
            format!(
                "{} [0.001s] tokeira-edge {name}\n",
                if summary == "CaughtMutant" {
                    "FAIL"
                } else {
                    "PASS"
                }
            )
        })
        .collect::<String>();
    fs::write(directory.0.join("test.log"), log).unwrap();
    (directory, evidence, ledger, RuleCatalog::checked_in())
}

#[test]
fn imports_each_outcome_kind_and_exact_report_digest() {
    for (summary, outcome) in [
        ("CaughtMutant", MutationOutcome::Caught),
        ("MissedMutant", MutationOutcome::Missed),
        ("Timeout", MutationOutcome::Timeout),
        ("Unviable", MutationOutcome::Unviable),
    ] {
        let (dir, mut evidence, ledger, catalog) = fixture(summary);
        import_mutations(&mut evidence, &ledger, &catalog, &dir.0).unwrap();
        let run = &evidence.areas[0].runs[0];
        assert_eq!(run.mutants[0].outcome, outcome);
        assert_eq!(
            run.outcomes_digest,
            crate::ledger::digest(&fs::read(dir.0.join("outcomes.json")).unwrap())
        );
        assert_eq!(run.cargo_mutants, "27.1.0");
    }
}

#[test]
fn rejects_outside_scope_atomically() {
    let (dir, mut evidence, ledger, catalog) = fixture("MissedMutant");
    let path = dir.0.join("inventory.json");
    fs::write(
        &path,
        fs::read_to_string(&path)
            .unwrap()
            .replace("activity_retry_classification", "other_function"),
    )
    .unwrap();
    let before = evidence.to_json();
    assert!(
        import_mutations(&mut evidence, &ledger, &catalog, &dir.0)
            .unwrap_err()
            .to_string()
            .contains("outside scope")
    );
    assert_eq!(before, evidence.to_json());
}

#[test]
fn missing_scope_function_does_not_inherit_previous_caught_results() {
    let (dir, mut evidence, ledger, catalog) = fixture("CaughtMutant");
    import_mutations(&mut evidence, &ledger, &catalog, &dir.0).unwrap();
    assert_eq!(
        evidence.areas[0]
            .runs
            .iter()
            .map(|r| r.mutants.len())
            .sum::<usize>(),
        1
    );
    let text = evidence.areas[0].counts(&BTreeMap::new());
    assert!(text.contains("0 caught"));
    assert!(text.contains(&format!(
        "{} functions not yet run",
        evidence.areas[0].functions.len() - 1
    )));
}

#[test]
fn note_identity_survives_line_motion_and_reimport() {
    let (dir, mut evidence, ledger, catalog) = fixture("MissedMutant");
    import_mutations(&mut evidence, &ledger, &catalog, &dir.0).unwrap();
    let id = evidence.areas[0].runs[0].mutants[0].mutant.clone();
    evidence.areas[0].notes.push(SurvivorNote {
        mutant: id.clone(),
        equivalent: false,
        reason: "Unpinned branch.".into(),
    });
    for file in ["inventory.json", "outcomes.json"] {
        let path = dir.0.join(file);
        fs::write(
            &path,
            fs::read_to_string(&path)
                .unwrap()
                .replace(":10:2:", ":99:15:"),
        )
        .unwrap();
    }
    import_mutations(&mut evidence, &ledger, &catalog, &dir.0).unwrap();
    assert_eq!(evidence.areas[0].runs[0].mutants[0].mutant, id);
    assert_eq!(
        evidence.areas[0]
            .notes
            .iter()
            .find(|note| note.mutant == id)
            .unwrap()
            .reason,
        "Unpinned branch."
    );
}

#[test]
fn repeated_edits_keep_inventory_ordinals_across_shard_order() {
    let (dir, mut evidence, ledger, catalog) = fixture("MissedMutant");
    let inventory_path = dir.0.join("inventory.json");
    let mut inventory: Vec<serde_json::Value> =
        serde_json::from_str(&fs::read_to_string(&inventory_path).unwrap()).unwrap();
    let second =
        serde_json::from_str(&inventory[0].to_string().replace(":10:2:", ":20:2:")).unwrap();
    inventory.push(second);
    fs::write(&inventory_path, serde_json::to_string(&inventory).unwrap()).unwrap();
    let report_path = dir.0.join("outcomes.json");
    let report = fs::read_to_string(&report_path).unwrap();
    fs::write(
        dir.0.join("second.json"),
        report.replace(":10:2:", ":20:2:"),
    )
    .unwrap();
    let manifest_path = dir.0.join("run.json");
    let mut manifest: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(&manifest_path).unwrap()).unwrap();
    manifest["outcomes"] = json!(["second.json", "outcomes.json"]);
    fs::write(&manifest_path, manifest.to_string()).unwrap();
    import_mutations(&mut evidence, &ledger, &catalog, &dir.0).unwrap();
    assert_eq!(evidence.areas[0].runs[0].mutants[0].mutant.occurrence, 2);
    assert_eq!(evidence.areas[0].runs[1].mutants[0].mutant.occurrence, 1);
    let first = evidence.to_json();
    manifest["outcomes"] = json!(["outcomes.json", "second.json"]);
    fs::write(&manifest_path, manifest.to_string()).unwrap();
    import_mutations(&mut evidence, &ledger, &catalog, &dir.0).unwrap();
    assert_eq!(first, evidence.to_json());
}

#[test]
fn source_tokens_ignore_layout_comments_and_docs_but_not_code_or_signature() {
    let original = function_digest(
        "/// Docs\npub fn f(a: bool) -> bool { /* x */ a && true }",
        "f",
    )
    .unwrap();
    assert_eq!(
        original,
        function_digest(
            "\n/// More docs\npub fn f ( a : bool )-> bool {a&&true}",
            "f"
        )
        .unwrap()
    );
    assert_ne!(
        original,
        function_digest("pub fn f(a: bool)->bool {a || true}", "f").unwrap()
    );
    assert_eq!(
        original,
        function_digest(
            "pub fn f(a: bool)->bool { /*! Inner docs */ a && true }",
            "f"
        )
        .unwrap()
    );
    assert_ne!(
        original,
        function_digest("async fn f(a: bool)->bool {a && true}", "f").unwrap()
    );
    assert!(function_digest("impl A { fn f(){} } impl B { fn f(){} }", "A::f").is_err());
}

#[test]
fn refresh_keeps_stale_and_unrun_out_of_caught_and_lists_stale_survivors() {
    for summary in ["CaughtMutant", "MissedMutant"] {
        let (dir, mut evidence, ledger, catalog) = fixture(summary);
        import_mutations(&mut evidence, &ledger, &catalog, &dir.0).unwrap();
        let page = "Notes before.\n<!-- BEGIN GENERATED areas -->\n<!-- END GENERATED areas -->\nKeep this note.\n<!-- BEGIN GENERATED mutations -->\n<!-- END GENERATED mutations -->\nNotes after.";
        let before = evidence.to_json();
        let id = &evidence.areas[0].runs[0].mutants[0].mutant;
        let current = BTreeMap::from([(
            (id.file.clone(), id.function.clone()),
            function_digest(
                &format!("fn {}() -> bool {{ false }}", id.function),
                &id.function,
            )
            .unwrap(),
        )]);
        let rendered = render_mutations(page, &ledger, &catalog, &evidence, &current).unwrap();
        assert!(rendered.contains("0 caught; 0 survived"));
        assert!(rendered.contains("1 stale"));
        assert!(rendered.contains("not yet run"));
        if summary == "MissedMutant" {
            assert!(rendered.contains("stale survivor"));
        }
        assert!(rendered.contains("Keep this note."));
        assert_eq!(
            rendered,
            render_mutations(&rendered, &ledger, &catalog, &evidence, &current).unwrap()
        );
        assert_eq!(before, evidence.to_json());
    }
}

#[test]
fn caught_requires_a_named_comparison_failure() {
    let (dir, mut evidence, ledger, catalog) = fixture("CaughtMutant");
    fs::write(
        dir.0.join("test.log"),
        "FAIL [0.001s] tokeira-edge unrelated_test\n",
    )
    .unwrap();
    assert!(import_mutations(&mut evidence, &ledger, &catalog, &dir.0).is_err());
}

#[test]
fn successful_leaky_comparison_substantiates_only_a_missed_mutant() {
    let (dir, mut evidence, ledger, catalog) = fixture("MissedMutant");
    let path = dir.0.join("test.log");
    let log = fs::read_to_string(&path).unwrap();
    fs::write(&path, log.replacen("PASS", "LEAK", 1)).unwrap();
    import_mutations(&mut evidence, &ledger, &catalog, &dir.0).unwrap();
    assert_eq!(
        evidence.areas[0].runs[0].mutants[0].outcome,
        MutationOutcome::Missed
    );
    fs::write(&path, log.replacen("PASS", "START", 1)).unwrap();
    assert!(import_mutations(&mut evidence, &ledger, &catalog, &dir.0).is_err());

    let (dir, mut evidence, ledger, catalog) = fixture("CaughtMutant");
    let path = dir.0.join("test.log");
    fs::write(
        &path,
        fs::read_to_string(&path).unwrap().replace("FAIL", "LEAK"),
    )
    .unwrap();
    assert!(import_mutations(&mut evidence, &ledger, &catalog, &dir.0).is_err());
}

#[test]
fn calibration_claim_requires_corpus_directory() {
    let mut catalog = RuleCatalog::checked_in();
    check_calibration(&catalog, false).unwrap();
    catalog.rules[0].evidence = Evidence::Calibrated {
        corpus_cases: vec!["arbitrary-key".into()],
    };
    assert!(
        check_calibration(&catalog, false)
            .unwrap_err()
            .to_string()
            .contains("before the corpus exists")
    );
    check_calibration(&catalog, true).unwrap();
}
