//! Harness failures are separate from observed RPC statuses and behavioural verdicts.
use serde::{Deserialize, Serialize};

/// Failures the direct fixture can establish without a reference model.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum FailureClass {
    /// Malformed records, unsupported setup or invalid logical references.
    Input,
    /// Construction, executor control or teardown failed.
    Fixture,
    /// A declared finite budget ended before its condition held.
    Incomplete,
    /// Missing receipts or an inconsistent commit-order witness.
    Witness,
}

/// Mechanical witness obligations, independent of diagnostic wording.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum WitnessRule {
    /// Invocation, entry, completion or cancellation records do not pair.
    Records,
    /// A lane command has no causal submitter.
    Origin,
    /// A potentially effective write has no declared participant set.
    Participants,
    /// An ordinary public commit falls outside its call interval.
    RealTime,
    /// A run's committed sequence does not advance exactly once.
    MutationOrder,
    /// One request applies more than once, including across retries.
    Retry,
    /// An observation lies outside its interval or has no admissible cut.
    ObservationPoint,
    /// A current read disagrees with the committed image at completion.
    ReadVersion,
    /// A pre-apply refusal has an effect.
    PreApply,
    /// An acknowledged call lacks an effect required by one of its writes.
    AcknowledgedEffect,
    /// A commit's actual participants differ from its declaration.
    Atomicity,
    /// The history exposes a partial public transaction or lacks its contract.
    Contract,
    /// A method requiring a receipt or classification has neither.
    Metadata,
}

/// Mechanical failure with enough context to retain it in a replay artifact.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, thiserror::Error)]
#[serde(deny_unknown_fields)]
#[error("{class:?}: {message}{suffix}", suffix = teardown_suffix(.teardown))]
pub struct HarnessError {
    /// The failure's non-behavioural classification.
    pub class: FailureClass,
    /// Human-readable cause, including the offending handle or bound.
    pub message: String,
    /// Execution provenance when a fixture has been selected.
    pub context: Option<Box<FailureContext>>,
    /// A secondary shutdown failure; the original class, message and context remain authoritative.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub teardown: Option<Box<HarnessError>>,
    /// Typed witness rejection; absent in older replay artifacts.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub witness_rule: Option<WitnessRule>,
}
impl HarnessError {
    /// Construct a mechanical failure; RPC errors belong in observations instead.
    pub fn new(class: FailureClass, message: impl Into<String>) -> Self {
        Self {
            class,
            message: message.into(),
            context: None,
            teardown: None,
            witness_rule: None,
        }
    }
    /// Retain shutdown diagnostics without replacing the failure that triggered it.
    pub fn with_teardown(mut self, result: Result<(), Self>) -> Self {
        if let Err(mut error) = result {
            error.context = self.context.clone();
            self.teardown = Some(Box::new(error));
        }
        self
    }
}

fn teardown_suffix(error: &Option<Box<HarnessError>>) -> String {
    error
        .as_ref()
        .map(|e| format!("; teardown failed: {e}"))
        .unwrap_or_default()
}

/// Available execution provenance retained with a mechanical failure.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FailureContext {
    /// Scenario area.
    pub area: String,
    /// Scenario key.
    pub case: String,
    /// Per-stack identity seed.
    pub seed: u64,
    /// One-based action counter; zero denotes setup.
    pub step: u32,
    /// Recorded scheduler choices, empty without scheduler instrumentation.
    pub choices: Vec<u32>,
    /// Evidence references, empty for mechanics-only execution.
    pub evidence: Vec<String>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn teardown_failure_preserves_the_original_error_and_replay_context() {
        for class in [
            FailureClass::Input,
            FailureClass::Fixture,
            FailureClass::Incomplete,
        ] {
            let mut original = HarnessError::new(class, "original failure");
            original.context = Some(Box::new(FailureContext {
                area: "activities".into(),
                case: "failure".into(),
                seed: 3,
                step: 7,
                choices: vec![2],
                evidence: vec![],
            }));
            assert_eq!(original.clone().with_teardown(Ok(())), original);
            let failure = original.clone().with_teardown(Err(HarnessError::new(
                FailureClass::Fixture,
                "shutdown failed",
            )));
            assert_eq!(failure.class, original.class);
            assert_eq!(failure.message, original.message);
            assert_eq!(failure.context, original.context);
            let teardown = failure.teardown.as_ref().unwrap();
            assert_eq!(teardown.message, "shutdown failed");
            assert_eq!(teardown.context, original.context);
            assert!(
                failure
                    .to_string()
                    .contains("teardown failed: Fixture: shutdown failed")
            );
            assert_eq!(
                serde_json::from_str::<HarnessError>(&serde_json::to_string(&failure).unwrap())
                    .unwrap(),
                failure
            );
        }
    }
}
