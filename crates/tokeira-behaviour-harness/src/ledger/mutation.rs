//! Local mutation evidence measures comparison sensitivity, never calibration.
//!
//! Maintained scope and survivor explanations survive imports. Imported outcomes
//! retain their source fingerprint forever; refreshing only changes their display.

use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    path::{Component, Path},
};

use serde::{Deserialize, Serialize};
use tokeira_behaviour_model::catalog::RuleCatalog;

pub use super::mutation_source::function_digest;
use super::{Ledger, LedgerError, invalid, valid_digest};

mod import;
#[cfg(test)]
mod tests;

pub use import::import_mutations;

/// Identity excludes source coordinates. Repeated identical edits are numbered
/// in source order in the complete inventory, before any sharding.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(deny_unknown_fields)]
pub struct MutantIdentity {
    /// Repository-relative implementation file.
    pub file: String,
    /// cargo-mutants' qualified function name.
    pub function: String,
    /// Edit description with its file and position prefix removed.
    pub mutation: String,
    /// One-based occurrence of this description within the function.
    pub occurrence: usize,
}

/// Only completed cargo-mutants observations can supply these dispositions.
#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "kebab-case")]
pub enum MutationOutcome {
    /// A named implementation comparison failed.
    Caught,
    /// All selected comparisons passed: an oracle gap unless shown equivalent.
    Missed,
    /// Build or execution exceeded its deadline; no sensitivity conclusion.
    Timeout,
    /// The mutation did not compile; no sensitivity conclusion.
    Unviable,
}

/// One imported edit and its immutable run-time function fingerprint.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct MutationResult {
    /// Position-independent edit identity, also used by maintained notes.
    pub mutant: MutantIdentity,
    /// Observed outcome, before current-source staleness is applied.
    pub outcome: MutationOutcome,
    /// SHA-256 of normalized function tokens from the run snapshot.
    pub source_digest: String,
}

/// Provenance for one imported outcomes file, including a shard.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct MutationRun {
    /// Version reported by cargo-mutants in the outcomes file.
    pub cargo_mutants: String,
    /// SHA-256 of that exact file's bytes.
    pub outcomes_digest: String,
    /// Observations belonging to this area only.
    pub mutants: Vec<MutationResult>,
}

/// Maintained function scope, including outcome-computing helpers.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct MutationFunction {
    /// Repository-relative source path.
    pub file: String,
    /// Qualified cargo-mutants function name, or excluded arm description.
    pub function: String,
    /// Catalog decisions whose counterpart uses this function's result.
    pub decisions: Vec<String>,
    /// Why the helper is included, or why the excluded item is unmutated.
    pub reason: String,
}

/// Explanation does not change the recorded missed outcome or survivor count.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct SurvivorNote {
    /// Stable identity retained even when lines move or the next run catches it.
    pub mutant: MutantIdentity,
    /// Whether the edit is equivalent; otherwise it remains an oracle gap.
    pub equivalent: bool,
    /// Required explanation of equivalence or the unpinned branch/input.
    pub reason: String,
}

/// Scope and observations for one catalog area; missing runs are visible gaps.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct MutationArea {
    /// Exact catalog area key.
    pub area: String,
    /// Maintained source functions selected before executing mutants.
    pub functions: Vec<MutationFunction>,
    /// Explicit omissions, with reasons and decision ownership.
    pub unmutated: Vec<MutationFunction>,
    /// Maintained explanations keyed by stable mutant identity.
    pub notes: Vec<SurvivorNote>,
    /// Replaced atomically by an explicit import of all available shards.
    pub runs: Vec<MutationRun>,
}

/// Versioned mutation input, separate from decision comparison evidence.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct MutationEvidence {
    /// Currently one; schema changes need an explicit migration.
    pub version: u32,
    /// Exactly one record per catalog area.
    pub areas: Vec<MutationArea>,
}

/// Current function hashes, indexed by repository path and qualified name.
pub type FunctionDigests = BTreeMap<(String, String), String>;

pub(super) fn relative(path: &str) -> bool {
    !path.is_empty()
        && Path::new(path)
            .components()
            .all(|c| matches!(c, Component::Normal(_)))
}

impl MutationEvidence {
    /// Decode without inferring any outcomes or consulting the filesystem.
    pub fn from_json(json: &str) -> Result<Self, LedgerError> {
        serde_json::from_str(json).map_err(|e| invalid(format!("mutation evidence: {e}")))
    }

    /// Stable ordering leaves hand-maintained facts intact across shard order.
    pub fn to_json(&self) -> String {
        let mut sorted = self.clone();
        sorted.areas.sort_by(|a, b| a.area.cmp(&b.area));
        for area in &mut sorted.areas {
            for functions in [&mut area.functions, &mut area.unmutated] {
                functions.sort_by(|a, b| (&a.file, &a.function).cmp(&(&b.file, &b.function)));
                for f in functions {
                    f.decisions.sort();
                }
            }
            area.notes.sort_by(|a, b| a.mutant.cmp(&b.mutant));
            area.runs
                .sort_by(|a, b| a.outcomes_digest.cmp(&b.outcomes_digest));
            for run in &mut area.runs {
                run.mutants.sort_by(|a, b| a.mutant.cmp(&b.mutant));
            }
        }
        format!(
            "{}\n",
            serde_json::to_string_pretty(&sorted).expect("mutation evidence serializes")
        )
    }

    /// Reject scope drift and malformed observations, but allow stale/unrun
    /// functions: a page refresh must suffice after implementation changes.
    pub fn validate(&self, ledger: &Ledger, catalog: &RuleCatalog) -> Result<(), LedgerError> {
        if self.version != 1 {
            return Err(invalid("unsupported mutation evidence version"));
        }
        let expected: BTreeSet<_> = catalog.rules.iter().map(|r| r.area.as_str()).collect();
        let actual: BTreeSet<_> = self.areas.iter().map(|a| a.area.as_str()).collect();
        if actual != expected || actual.len() != self.areas.len() {
            return Err(invalid("mutation area set differs from catalog"));
        }
        let mut all_functions = BTreeSet::new();
        for area in &self.areas {
            let mut functions = BTreeSet::new();
            for f in area.functions.iter().chain(&area.unmutated) {
                if !relative(&f.file)
                    || f.function.is_empty()
                    || f.reason.trim().is_empty()
                    || f.decisions.is_empty()
                    || !functions.insert((&f.file, &f.function))
                    || f.decisions.iter().collect::<BTreeSet<_>>().len() != f.decisions.len()
                    || f.decisions.iter().any(|key| {
                        !catalog
                            .rules
                            .iter()
                            .any(|r| r.key == *key && r.area == area.area)
                    })
                {
                    return Err(invalid(format!(
                        "invalid mutation scope: {} {}",
                        f.file, f.function
                    )));
                }
            }
            for f in &area.functions {
                if !all_functions.insert((&f.file, &f.function)) {
                    return Err(invalid("mutation function belongs to multiple areas"));
                }
            }
            let mut identities = BTreeSet::new();
            let mut reports = BTreeSet::new();
            for run in &area.runs {
                if run.cargo_mutants.trim().is_empty()
                    || !valid_digest(&run.outcomes_digest)
                    || !reports.insert(&run.outcomes_digest)
                {
                    return Err(invalid("invalid mutation run provenance"));
                }
                for result in &run.mutants {
                    let id = &result.mutant;
                    if !area
                        .functions
                        .iter()
                        .any(|f| f.file == id.file && f.function == id.function)
                        || id.mutation.trim().is_empty()
                        || id.occurrence == 0
                        || !valid_digest(&result.source_digest)
                        || !identities.insert(id)
                    {
                        return Err(invalid(format!("invalid or out-of-scope mutant: {id:?}")));
                    }
                }
            }
            let mut notes = BTreeSet::new();
            for note in &area.notes {
                if note.reason.trim().is_empty()
                    || !notes.insert(&note.mutant)
                    || !area
                        .functions
                        .iter()
                        .any(|f| f.file == note.mutant.file && f.function == note.mutant.function)
                {
                    return Err(invalid("invalid survivor note"));
                }
            }
        }
        for decision in &ledger.decisions {
            for c in &decision.counterparts {
                if !self
                    .areas
                    .iter()
                    .flat_map(|a| a.functions.iter().chain(&a.unmutated))
                    .any(|f| {
                        f.file == c.path
                            && (f.function == c.item
                                || f.function.ends_with(&format!("::{}", c.item)))
                            && f.decisions.contains(&decision.rule)
                    })
                {
                    return Err(invalid(format!(
                        "counterpart absent from mutation scope: {} {}",
                        c.path, c.item
                    )));
                }
            }
        }
        Ok(())
    }

    /// Fingerprint current source without touching any imported run facts.
    pub fn current_digests(&self, root: &Path) -> Result<FunctionDigests, LedgerError> {
        let mut sources = BTreeMap::new();
        let mut result = BTreeMap::new();
        for f in self.areas.iter().flat_map(|a| &a.functions) {
            if !relative(&f.file) {
                return Err(invalid("non-relative mutation file"));
            }
            if !sources.contains_key(&f.file) {
                sources.insert(
                    f.file.clone(),
                    fs::read_to_string(root.join(&f.file))
                        .map_err(|e| invalid(format!("{}: {e}", f.file)))?,
                );
            }
            result.insert(
                (f.file.clone(), f.function.clone()),
                function_digest(&sources[&f.file], &f.function)?,
            );
        }
        Ok(result)
    }
}

pub(super) fn stale(result: &MutationResult, current: &FunctionDigests) -> bool {
    current.get(&(result.mutant.file.clone(), result.mutant.function.clone()))
        != Some(&result.source_digest)
}

impl MutationArea {
    pub(super) fn counts(&self, current: &FunctionDigests) -> String {
        let (mut total, mut caught, mut missed, mut timeout, mut unviable, mut outdated) =
            (0, 0, 0, 0, 0, 0);
        let mut visited = BTreeSet::new();
        for result in self.runs.iter().flat_map(|r| &r.mutants) {
            total += 1;
            visited.insert((&result.mutant.file, &result.mutant.function));
            if stale(result, current) {
                outdated += 1;
                continue;
            }
            match result.outcome {
                MutationOutcome::Caught => caught += 1,
                MutationOutcome::Missed => missed += 1,
                MutationOutcome::Timeout => timeout += 1,
                MutationOutcome::Unviable => unviable += 1,
            }
        }
        let unrun = self
            .functions
            .iter()
            .filter(|f| !visited.contains(&(&f.file, &f.function)))
            .count();
        format!(
            "{total} mutants; {caught} caught; {missed} survived; {timeout} timed out; {unviable} unviable; {outdated} stale; {unrun} functions not yet run; {} unmutated items",
            self.unmutated.len()
        )
    }
}
