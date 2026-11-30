//! Import only explicit cargo-mutants observations. The complete inventory
//! assigns repeat ordinals before sharding; snapshots bind outcomes to run source.

use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    path::Path,
};

use serde::Deserialize;
use serde_json::Value;
use tokeira_behaviour_model::catalog::RuleCatalog;

use super::{
    MutantIdentity, MutationEvidence, MutationOutcome, MutationResult, MutationRun,
    function_digest, relative,
};
use crate::ledger::{
    Ledger, LedgerError, check_profile_filter, comparison_filter, digest, invalid,
};

#[derive(Debug, Deserialize)]
struct Manifest {
    version: u32,
    cargo_mutants: String,
    sources: BTreeMap<String, String>,
    comparisons: Ledger,
    nextest_config: String,
    outcomes: Vec<String>,
}

#[derive(Clone, Debug, Deserialize)]
struct Function {
    function_name: String,
}

#[derive(Clone, Debug, Deserialize)]
struct Mutant {
    file: String,
    function: Option<Function>,
    name: String,
    package: String,
}

#[derive(Debug, Deserialize)]
struct Report {
    cargo_mutants_version: String,
    outcomes: Vec<Observation>,
}

#[derive(Debug, Deserialize)]
struct Observation {
    scenario: Value,
    summary: String,
    log_path: String,
    phase_results: Vec<Phase>,
}

#[derive(Debug, Deserialize)]
struct Phase {
    phase: String,
    process_status: Value,
    argv: Vec<String>,
}

fn read(path: &Path) -> Result<String, LedgerError> {
    fs::read_to_string(path).map_err(|e| invalid(format!("{}: {e}", path.display())))
}

fn decode<T: serde::de::DeserializeOwned>(json: &str) -> Result<T, LedgerError> {
    serde_json::from_str(json).map_err(|e| invalid(format!("mutation import: {e}")))
}

fn inventory_ids(inventory: &[Mutant]) -> Result<BTreeMap<String, MutantIdentity>, LedgerError> {
    let mut occurrences = BTreeMap::new();
    let mut result = BTreeMap::new();
    let mut inventory: Vec<_> = inventory.iter().collect();
    inventory.sort_by_key(|mutant| {
        let mut parts = mutant.name.splitn(4, ':');
        let file = parts.next().unwrap_or_default();
        let line = parts
            .next()
            .and_then(|p| p.parse::<usize>().ok())
            .unwrap_or_default();
        let column = parts
            .next()
            .and_then(|p| p.parse::<usize>().ok())
            .unwrap_or_default();
        (file, line, column, mutant.name.as_str())
    });
    // Coordinates only order repeated edits inside the complete inventory.
    // Never enumerate a shard in isolation: its first edit might be the second.
    for mutant in inventory {
        let function = mutant
            .function
            .as_ref()
            .ok_or_else(|| invalid("mutant has no function"))?;
        let mut parts = mutant.name.splitn(4, ':');
        if parts.next() != Some(mutant.file.as_str())
            || parts.next().and_then(|s| s.parse::<usize>().ok()).is_none()
            || parts.next().and_then(|s| s.parse::<usize>().ok()).is_none()
        {
            return Err(invalid("invalid cargo-mutants name"));
        }
        let mutation = parts
            .next()
            .ok_or_else(|| invalid("missing mutation description"))?
            .trim()
            .to_owned();
        let occurrence = occurrences
            .entry((
                mutant.file.clone(),
                function.function_name.clone(),
                mutation.clone(),
            ))
            .or_insert(0);
        *occurrence += 1;
        let id = MutantIdentity {
            file: mutant.file.clone(),
            function: function.function_name.clone(),
            mutation,
            occurrence: *occurrence,
        };
        if result.insert(mutant.name.clone(), id).is_some() {
            return Err(invalid("duplicate inventory mutant"));
        }
    }
    Ok(result)
}

fn check_judges(
    observation: &Observation,
    package: &str,
    comparisons: &Ledger,
    log: &str,
) -> Result<(), LedgerError> {
    let test = observation
        .phase_results
        .iter()
        .find(|p| p.phase == "Test")
        .ok_or_else(|| invalid("mutation result has no test phase"))?;
    let args = &test.argv;
    let has_pair = |a: &str, b: &str| args.windows(2).any(|v| v[0] == a && v[1] == b);
    let packages: Vec<_> = args
        .iter()
        .filter_map(|a| a.strip_prefix("--package="))
        .collect();
    if !has_pair("nextest", "run")
        || !has_pair("--profile", "behaviour-ledger")
        || !has_pair("--run-ignored", "all")
        || !args.iter().any(|a| a == "--lib")
        || packages.len() != 1
        || packages[0].split('@').next() != Some(package)
        || args.iter().any(|a| {
            matches!(
                a.as_str(),
                "--workspace" | "-E" | "--filter-expr" | "--ignore-default-filter"
            )
        })
    {
        return Err(invalid(
            "mutation was not judged by the named package comparisons",
        ));
    }
    let tests: BTreeSet<_> = comparisons
        .decisions
        .iter()
        .flat_map(|d| &d.tests)
        .filter(|t| t.crate_name == package)
        .map(|t| t.name.as_str())
        .collect();
    let mut passed = BTreeSet::new();
    let mut failed = false;
    for line in log.lines() {
        let fields: Vec<_> = line.split_whitespace().collect();
        if fields.len() >= 4
            && fields[fields.len() - 2] == package
            && tests.contains(fields[fields.len() - 1])
        {
            if fields[0] == "FAIL" {
                failed = true;
            }
            // Nextest reports a successful test with lingering output handles
            // as LEAK. The enclosing phase must still have exited successfully
            // before import can record a missed mutant; LEAK is never a failure
            // witness for a caught mutant.
            if matches!(fields[0], "PASS" | "LEAK") {
                passed.insert(fields[fields.len() - 1]);
            }
        }
    }
    if tests.is_empty()
        || (observation.summary == "CaughtMutant" && !failed)
        || (observation.summary == "MissedMutant" && passed != tests)
    {
        return Err(invalid(
            "test log does not substantiate named comparison outcomes",
        ));
    }
    Ok(())
}

/// Replace all area run facts from an explicit campaign directory. Missing shards
/// stay missing, never inherit an earlier success. Notes and scope are preserved.
/// The directory must contain the runner's snapshot, inventory, and raw outputs.
pub fn import_mutations(
    evidence: &mut MutationEvidence,
    ledger: &Ledger,
    catalog: &RuleCatalog,
    directory: &Path,
) -> Result<(), LedgerError> {
    let manifest: Manifest = decode(&read(&directory.join("run.json"))?)?;
    if manifest.version != 1 || manifest.outcomes.is_empty() {
        return Err(invalid("mutation campaign contains no completed shards"));
    }
    check_profile_filter(&manifest.comparisons, &manifest.nextest_config)?;
    let identities = |ledger: &Ledger| {
        ledger
            .decisions
            .iter()
            .flat_map(|d| &d.tests)
            .map(|t| t.identity())
            .collect::<BTreeSet<_>>()
    };
    if comparison_filter(&manifest.comparisons) != comparison_filter(ledger)
        || identities(&manifest.comparisons) != identities(ledger)
    {
        return Err(invalid("mutation comparisons differ from ledger"));
    }
    let inventory: Vec<Mutant> = decode(&read(&directory.join("inventory.json"))?)?;
    let ids = inventory_ids(&inventory)?;
    let mut updated = evidence.clone();
    for area in &mut updated.areas {
        area.runs.clear();
    }
    updated.validate(ledger, catalog)?;
    let scope: BTreeSet<_> = updated
        .areas
        .iter()
        .flat_map(|a| &a.functions)
        .map(|f| (f.file.clone(), f.function.clone()))
        .collect();
    for id in ids.values() {
        if !scope.contains(&(id.file.clone(), id.function.clone())) {
            return Err(invalid(format!("inventory mutant outside scope: {id:?}")));
        }
    }
    let mut seen = BTreeSet::new();
    for path in &manifest.outcomes {
        if !relative(path) {
            return Err(invalid("non-relative outcomes path"));
        }
        let report_path = directory.join(path);
        let bytes = read(&report_path)?;
        let report: Report = decode(&bytes)?;
        if report.cargo_mutants_version != "27.1.0"
            || !manifest
                .cargo_mutants
                .ends_with(&report.cargo_mutants_version)
        {
            return Err(invalid("unsupported or inconsistent cargo-mutants version"));
        }
        let mut results = Vec::new();
        for observation in report.outcomes {
            if observation.scenario == "Baseline" {
                if observation.summary != "Success" {
                    return Err(invalid("mutation baseline failed"));
                }
                continue;
            }
            let mutant: Mutant = decode(
                &observation
                    .scenario
                    .get("Mutant")
                    .ok_or_else(|| invalid("unknown mutation scenario"))?
                    .to_string(),
            )?;
            let id = ids
                .get(&mutant.name)
                .ok_or_else(|| invalid("outcome absent from complete inventory"))?;
            if !mutant
                .file
                .starts_with(&format!("crates/{}/src/", mutant.package))
            {
                return Err(invalid("mutant package does not own its source file"));
            }
            if id.file != mutant.file
                || mutant
                    .function
                    .as_ref()
                    .is_none_or(|f| f.function_name != id.function)
                || !seen.insert(id.clone())
            {
                return Err(invalid("duplicate or mismatched mutant outcome"));
            }
            let last = observation
                .phase_results
                .last()
                .ok_or_else(|| invalid("missing mutation phase"))?;
            let outcome = match observation.summary.as_str() {
                "CaughtMutant" | "MissedMutant" => {
                    let expected = if observation.summary == "CaughtMutant" {
                        Value::from(100)
                    } else {
                        Value::Null
                    };
                    if last.phase != "Test"
                        || (expected.is_null() && last.process_status != "Success")
                        || (!expected.is_null()
                            && last.process_status.get("Failure") != Some(&expected))
                    {
                        return Err(invalid("mutation test exit does not substantiate outcome"));
                    }
                    if !relative(&observation.log_path) {
                        return Err(invalid("non-relative mutation log"));
                    }
                    let log = read(
                        &report_path
                            .parent()
                            .expect("outcomes has a parent")
                            .join(&observation.log_path),
                    )?;
                    check_judges(&observation, &mutant.package, &manifest.comparisons, &log)?;
                    if expected.is_null() {
                        MutationOutcome::Missed
                    } else {
                        MutationOutcome::Caught
                    }
                }
                "Timeout"
                    if observation
                        .phase_results
                        .iter()
                        .any(|p| p.process_status == "Timeout") =>
                {
                    MutationOutcome::Timeout
                }
                "Unviable"
                    if last.phase == "Build" && last.process_status.get("Failure").is_some() =>
                {
                    MutationOutcome::Unviable
                }
                _ => return Err(invalid("unknown or unsubstantiated mutation outcome")),
            };
            let source = manifest
                .sources
                .get(&id.file)
                .ok_or_else(|| invalid("missing run source snapshot"))?;
            results.push(MutationResult {
                mutant: id.clone(),
                outcome,
                source_digest: function_digest(source, &id.function)?,
            });
        }
        for area in &mut updated.areas {
            let mutants: Vec<_> = results
                .iter()
                .filter(|r| {
                    area.functions
                        .iter()
                        .any(|f| f.file == r.mutant.file && f.function == r.mutant.function)
                })
                .cloned()
                .collect();
            if !mutants.is_empty() {
                area.runs.push(MutationRun {
                    cargo_mutants: report.cargo_mutants_version.clone(),
                    outcomes_digest: digest(bytes.as_bytes()),
                    mutants,
                });
            }
        }
    }
    if seen.is_empty() {
        return Err(invalid("no mutant outcomes imported"));
    }
    updated.validate(ledger, catalog)?;
    *evidence = updated;
    Ok(())
}
