//! Replay retains explicit inputs independently of generator evolution.
use crate::{
    error::{FailureClass, HarnessError},
    scenario::{FeatureMode, Scenario, Version},
};
use serde::{Deserialize, Serialize};

/// Stable failure identity used to prevent shrinking into a different failure.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FailureIdentity {
    /// Mechanical failure class.
    pub class: FailureClass,
    /// Rule/invariant or mechanical failure key.
    pub key: String,
}

/// A recorded scheduling or store-fault choice, absent in uncontrolled runs.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FaultChoice {
    /// `store:` or `hint:` followed by the canonical JSON operation key. Separate
    /// domains prevent the independent store and hint counters from aliasing.
    pub operation: String,
    /// Store: serialization-conflict, timeout-before-apply, ambiguous-after-apply,
    /// late-landing. Hint: deliver, delay, drop. Unknown names are input errors.
    pub fault: String,
}

/// Finite limits for exploring a case's entire store-choice tree.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ScheduleBounds {
    /// Maximum non-singleton decisions in any execution. Singleton store calls
    /// have no alternative and consume neither a choice nor this budget.
    pub max_choices: u32,
    /// Maximum executions before remaining branches make exploration incomplete.
    pub max_runs: u32,
}

/// Full minimized input and provenance, without invented evidence fingerprints.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReplayCase {
    /// Replay format version.
    pub version: Version,
    /// Engine revision supplied by the invoking host, when known.
    pub engine_revision: Option<String>,
    /// Harness revision supplied by the invoking host, when known.
    pub harness_revision: Option<String>,
    /// Independent model fingerprint, absent without comparison.
    pub model_fingerprint: Option<String>,
    /// Recorded corpus fingerprint, absent without calibration.
    pub corpus_fingerprint: Option<String>,
    /// Feature selection retained independently for selection checks.
    pub mode: FeatureMode,
    /// Generator version, absent for hand-written scenarios.
    pub generator_version: Option<String>,
    /// Seed of the per-stack identity sequence.
    pub root_seed: u64,
    /// Explicit scenario, sufficient without regeneration.
    pub scenario: Scenario,
    /// Indices into ordered runnable sets, reduced modulo each set's size.
    /// Missing entries choose zero; singleton sets consume nothing. Execution
    /// retains only consumed, reduced indices in the canonical vector.
    pub choices: Vec<u32>,
    /// Required by exhaustive exploration; absent records retain ordinary replay.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schedule_bounds: Option<ScheduleBounds>,
    /// Fault decisions; empty when faults are not injected.
    pub fault_choices: Vec<FaultChoice>,
    /// Expected failure for a minimized reproducer, if any.
    pub expected_failure: Option<FailureIdentity>,
}
impl ReplayCase {
    /// Retain available inputs without fabricating absent provenance.
    pub fn new(scenario: Scenario, root_seed: u64) -> Self {
        Self {
            version: Version,
            mode: scenario.setup.mode.clone(),
            scenario,
            root_seed,
            engine_revision: None,
            harness_revision: None,
            model_fingerprint: None,
            corpus_fingerprint: None,
            generator_version: None,
            choices: vec![],
            schedule_bounds: None,
            fault_choices: vec![],
            expected_failure: None,
        }
    }
    /// Encode readable strict JSON.
    pub fn to_text(&self) -> Result<String, HarnessError> {
        serde_json::to_string_pretty(self).map_err(input)
    }
    /// Decode and reject inconsistent feature modes or unknown fields/versions.
    pub fn from_text(text: &str) -> Result<Self, HarnessError> {
        let case: Self = serde_json::from_str(text).map_err(input)?;
        case.scenario.validate()?;
        if case.mode != case.scenario.setup.mode {
            return Err(input("replay and scenario modes disagree"));
        }
        Ok(case)
    }
}
fn input(error: impl std::fmt::Display) -> HarnessError {
    HarnessError::new(FailureClass::Input, error.to_string())
}
