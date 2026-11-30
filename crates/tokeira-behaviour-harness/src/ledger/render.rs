//! Stable Markdown blocks leave surrounding prose untouched.
//!
//! RPC evidence is deliberately empty until executed scenarios exist. Matrix
//! implementation claims and decision comparisons are provenance, not coverage.

use std::collections::BTreeSet;

use tokeira_behaviour_model::catalog::{Evidence, RuleCatalog};

use super::{
    Ledger, LedgerError, Outcome, invalid,
    mutation::{FunctionDigests, MutationEvidence, MutationOutcome, stale},
    surface,
};

pub(super) fn cell(value: &str) -> String {
    value
        .replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('|', "&#124;")
        .replace('\r', "")
        .replace('\n', "<br>")
}

fn local(path: &str, label: &str) -> String {
    format!("[{}](../../{})", cell(label), path)
}

fn support(evidence: &Evidence) -> String {
    match evidence {
        Evidence::AwaitingCalibration => "awaiting calibration".into(),
        Evidence::SourceOnly { reason } => format!("source-only: {}", cell(reason)),
        Evidence::Calibrated { corpus_cases } => {
            let mut cases = corpus_cases.clone();
            cases.sort();
            format!(
                "catalog calibration: {} (no scenario evidence imported)",
                cell(&cases.join(", "))
            )
        }
    }
}

fn decisions(ledger: &Ledger, catalog: &RuleCatalog) -> String {
    let mut result = String::from(
        "| Decision | Area | v1.31.0 branches and source | Tokeira counterpart | Comparison tests and outcomes | Model support | Verdict (provisional) | Reason | Run provenance |\n|---|---|---|---|---|---|---|---|---|\n",
    );
    let mut rules: Vec<_> = catalog.rules.iter().collect();
    rules.sort_by(|a, b| a.key.cmp(&b.key));
    for rule in rules {
        let record = ledger
            .decisions
            .iter()
            .find(|d| d.rule == rule.key)
            .expect("validated keys");
        let branches = rule.rows.iter().enumerate().map(|(index, row)| {
            let mut citations: Vec<_> = row.citations.iter().map(|c| format!(
                "{} — [{}:{}–{} @ {}](https://github.com/temporalio/temporal/blob/{}/{}#L{}-L{})",
                cell(&c.function), cell(&c.path), c.start, c.end, cell(&c.tag), c.tag, c.path, c.start, c.end,
            )).collect();
            citations.sort();
            format!("{}. {} — {}", index+1, cell(&row.transition), citations.join("; "))
        }).collect::<Vec<_>>().join("<br>");
        let mut counterparts: Vec<_> = record
            .counterparts
            .iter()
            .map(|c| local(&c.path, &format!("{}: {}", c.path, c.item)))
            .collect();
        counterparts.sort();
        let mut tests: Vec<_> = record
            .tests
            .iter()
            .map(|test| {
                let outcome = record
                    .run
                    .as_ref()
                    .and_then(|run| run.tests.get(&test.identity()))
                    .copied()
                    .unwrap_or(Outcome::Missing);
                format!(
                    "{}: {}",
                    local(&test.file, &test.identity()),
                    outcome.label()
                )
            })
            .collect();
        tests.sort();
        let (verdict, mut reason) = record.effective_verdict(rule);
        if let Some(commit) = &record.fix_commit {
            if !reason.ends_with('.') {
                reason.push('.');
            }
            reason.push_str(&format!(" Corrected in {commit}."));
        }
        let provenance = record.run.as_ref().map_or_else(
            || "none yet".into(),
            |run| {
                format!(
                    "rule sha256:{}<br>JUnit sha256:{}",
                    run.rule_digest, run.junit_digest
                )
            },
        );
        result.push_str(&format!(
            "| {} | {} | {} | {} | {} | {} | {}{} | {} | {} |\n",
            cell(&rule.key),
            cell(&rule.area),
            branches,
            counterparts.join("<br>"),
            tests.join("<br>"),
            support(&rule.evidence),
            verdict.label(),
            if matches!(rule.evidence, Evidence::SourceOnly { .. }) {
                " (source-only)"
            } else {
                ""
            },
            cell(&reason),
            provenance
        ));
    }
    result
}

fn rpcs(ledger: &Ledger) -> Result<String, LedgerError> {
    let rpcs = surface::rpcs()?;
    let known: BTreeSet<_> = rpcs.iter().map(|rpc| rpc.key.as_str()).collect();
    for record in &ledger.decisions {
        let mut seen = BTreeSet::new();
        for rpc in &record.rpcs {
            if !known.contains(rpc.as_str()) || !seen.insert(rpc) {
                return Err(invalid(format!(
                    "{}: unknown or duplicate RPC {rpc}",
                    record.rule
                )));
            }
        }
    }
    let mut output = String::new();
    for newer in [false, true] {
        let rows: Vec<_> = rpcs.iter().filter(|rpc| rpc.newer == newer).collect();
        output.push_str(&format!(
            "\n**{}: {} methods.**\n\n",
            if newer {
                "Newer vendored wire, outside v1.31.0 target"
            } else {
                "v1.31.0 target surface"
            },
            rows.len()
        ));
        output.push_str("| RPC | Target origin | Feature claim metadata | Reachable model rules (not scenarios) | Scenarios | Corpus | Tier 2 | Modes | Evidence revisions | Verdict |\n|---|---|---|---|---|---|---|---|---|---|\n");
        for rpc in rows {
            let f = rpc.feature;
            let mut enablement = f.catalog.enablement.kind.label().to_owned();
            if let Some(reference) = f.catalog.enablement.reference {
                enablement.push(' ');
                enablement.push_str(reference);
            }
            let metadata = format!(
                "{}; origin={}; state={}; conformance={}; maturity={}; Temporal default={}; Tokeira default={}; enablement={}; scopes={}; mutability={}; prerequisites={}; dynamic config={}; capabilities={}",
                f.id,
                f.catalog.origin.label(),
                f.state.label(),
                f.catalog.conformance.label(),
                f.catalog.temporal_maturity.label(),
                f.catalog.temporal_default.label(),
                f.catalog.tokeira_default.label(),
                enablement,
                labels_or_none(f.catalog.scopes.iter().map(|scope| scope.label())),
                f.catalog.mutability.label(),
                labels_or_none(f.catalog.prerequisites.iter().copied()),
                f.dynamic_config_key.unwrap_or("none"),
                labels_or_none(f.capability_fields())
            );
            let mut rules: Vec<_> = ledger
                .decisions
                .iter()
                .filter(|d| d.rpcs.contains(&rpc.key))
                .map(|d| d.rule.as_str())
                .collect();
            rules.sort();
            output.push_str(&format!("| {} | {} | {} | {} | none yet | none yet | none yet | none yet | none yet | no behavioural evidence yet |\n",
                cell(&rpc.key), f.catalog.origin.label(), cell(&metadata), if rules.is_empty() { "none yet".into() } else { cell(&rules.join(", ")) }));
        }
    }
    Ok(output)
}

fn labels_or_none<'a>(labels: impl Iterator<Item = &'a str>) -> String {
    let labels = labels.collect::<Vec<_>>();
    if labels.is_empty() {
        "none".into()
    } else {
        labels.join(", ")
    }
}

fn areas(
    catalog: &RuleCatalog,
    mutations: Option<(&MutationEvidence, &FunctionDigests)>,
) -> String {
    let areas: BTreeSet<_> = catalog.rules.iter().map(|r| r.area.as_str()).collect();
    let mut output = String::from(
        "| Area | Model provenance | Awaiting calibration | Source-only rows | Transitions reached / never reached | Sometimes counts / budgets | Feature pairs reached / never reached | Mutation results | DSQL evidence | Fault evidence |\n|---|---|---|---|---|---|---|---|---|---|\n",
    );
    for area in areas {
        let rules: Vec<_> = catalog.rules.iter().filter(|r| r.area == area).collect();
        let awaiting = rules
            .iter()
            .filter(|r| matches!(r.evidence, Evidence::AwaitingCalibration))
            .count();
        let source = rules
            .iter()
            .filter(|r| matches!(r.evidence, Evidence::SourceOnly { .. }))
            .count();
        let counts = mutations
            .and_then(|(evidence, current)| {
                evidence
                    .areas
                    .iter()
                    .find(|a| a.area == area)
                    .map(|a| a.counts(current))
            })
            .unwrap_or_else(|| "not yet measured".into());
        output.push_str(&format!("| {} | [rule catalog](../../crates/tokeira-behaviour-model/rules.json); {} decision rows | {awaiting} | {source} | not yet measured | not yet measured | not yet measured | {counts} | not yet measured | not yet measured |\n", cell(area), rules.len()));
    }
    output
}

fn replace_block(page: &str, name: &str, contents: &str) -> Result<String, LedgerError> {
    let begin = format!("<!-- BEGIN GENERATED {name} -->");
    let end = format!("<!-- END GENERATED {name} -->");
    if page.matches(&begin).count() != 1 || page.matches(&end).count() != 1 {
        return Err(invalid(format!("missing or duplicate {name} markers")));
    }
    let start = page.find(&begin).expect("counted begin") + begin.len();
    let finish = page.find(&end).expect("counted end");
    if finish < start {
        return Err(invalid(format!("reversed {name} markers")));
    }
    Ok(format!(
        "{}\n{}{}",
        &page[..start],
        contents,
        &page[finish..]
    ))
}

/// Render all three row kinds from current sources while preserving every byte
/// outside their marker pairs. Missing/unknown records or RPCs are errors; stale
/// records render conservatively and are rejected separately by check mode.
pub fn render_page(
    page: &str,
    ledger: &Ledger,
    catalog: &RuleCatalog,
) -> Result<String, LedgerError> {
    ledger.validate(catalog)?;
    let page = replace_block(page, "decisions", &decisions(ledger, catalog))?;
    let page = replace_block(&page, "rpcs", &rpcs(ledger)?)?;
    replace_block(&page, "areas", &areas(catalog, None))
}

/// Add area counts and every survivor, including stale survivors. Neither this
/// rendering nor ordinary refresh can promote stale or absent results to caught.
pub fn render_mutations(
    page: &str,
    ledger: &Ledger,
    catalog: &RuleCatalog,
    evidence: &MutationEvidence,
    current: &FunctionDigests,
) -> Result<String, LedgerError> {
    evidence.validate(ledger, catalog)?;
    let page = replace_block(page, "areas", &areas(catalog, Some((evidence, current))))?;
    let mut output = String::from(
        "| Area | Function | Mutation | Decisions | Status | Note |\n|---|---|---|---|---|---|\n",
    );
    let mut areas: Vec<_> = evidence.areas.iter().collect();
    areas.sort_by_key(|a| &a.area);
    for area in areas {
        let mut survivors: Vec<_> = area
            .runs
            .iter()
            .flat_map(|r| &r.mutants)
            .filter(|r| r.outcome == MutationOutcome::Missed)
            .collect();
        survivors.sort_by_key(|r| &r.mutant);
        for result in survivors {
            let id = &result.mutant;
            let function = area
                .functions
                .iter()
                .find(|f| f.file == id.file && f.function == id.function)
                .expect("validated scope");
            let note = area.notes.iter().find(|n| n.mutant == *id);
            let mut decisions = function.decisions.clone();
            decisions.sort();
            output.push_str(&format!(
                "| {} | {} | {} (occurrence {}) | {} | {} | {} |\n",
                cell(&area.area),
                local(&id.file, &id.function),
                cell(&id.mutation),
                id.occurrence,
                cell(&decisions.join(", ")),
                if stale(result, current) {
                    "stale survivor"
                } else {
                    "survived"
                },
                note.map(|n| format!(
                    "{}: {}",
                    if n.equivalent { "equivalent" } else { "gap" },
                    cell(&n.reason)
                ))
                .unwrap_or_else(|| "gap: no equivalence established".into())
            ));
        }
        let visited: BTreeSet<_> = area
            .runs
            .iter()
            .flat_map(|r| &r.mutants)
            .map(|r| (&r.mutant.file, &r.mutant.function))
            .collect();
        let mut functions: Vec<_> = area
            .functions
            .iter()
            .filter(|f| !visited.contains(&(&f.file, &f.function)))
            .collect();
        functions.sort_by_key(|f| (&f.file, &f.function));
        for f in functions {
            let mut decisions = f.decisions.clone();
            decisions.sort();
            output.push_str(&format!(
                "| {} | {} | none | {} | not yet run | gap: no imported outcomes |\n",
                cell(&area.area),
                local(&f.file, &f.function),
                cell(&decisions.join(", "))
            ));
        }
        let mut unmutated: Vec<_> = area.unmutated.iter().collect();
        unmutated.sort_by_key(|f| (&f.file, &f.function));
        for f in unmutated {
            let mut decisions = f.decisions.clone();
            decisions.sort();
            output.push_str(&format!(
                "| {} | {} | none | {} | unmutated | {} |\n",
                cell(&area.area),
                local(&f.file, &f.function),
                cell(&decisions.join(", ")),
                cell(&f.reason)
            ));
        }
    }
    replace_block(&page, "mutations", &output)
}

/// Refresh generated blocks without importing or mutating run evidence.
/// A catalog change still requires new comparisons: stale evidence is rejected
/// before any replacement page can be written.
pub fn refresh_page(
    page: &str,
    ledger: &Ledger,
    catalog: &RuleCatalog,
) -> Result<String, LedgerError> {
    ledger.check_current(catalog)?;
    render_page(page, ledger, catalog)
}
