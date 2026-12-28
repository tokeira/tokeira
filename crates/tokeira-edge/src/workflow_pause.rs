//! Admission for `PauseWorkflowExecution` and `UnpauseWorkflowExecution`,
//! decided before either call touches a workflow.
//!
//! `1.32.0` ships workflow pause behind the namespace setting
//! `frontend.WorkflowPauseEnabled`, off by default
//! (`common/dynamicconfig/constants.go:3634-3638 @ v1.32.0`). Tokeira has no
//! production control for it, so a production build always answers the stock
//! rejection. Only the conformance build reads the harness override, which
//! the functional corpus turns on for the pause suites. Unpause has no gate in
//! `1.32.0`: a run paused while the gate was on can still be unpaused after it
//! is turned off (`service/frontend/workflow_handler.go:7574-7603 @ v1.32.0`).
//!
//! Both calls check `reason`, `request_id` and `identity` against
//! `limit.maxIDLength`, in that order, before the workflow is resolved.
//! `1.32.0` checks pause lengths in history, after the namespace resolves
//! (`service/history/api/pauseworkflow/api.go:23-36, 99-111`), and unpause
//! lengths in the frontend, before it resolves the namespace ID
//! (`workflow_handler.go:7581-7595 @ v1.32.0`). In both servers the namespace
//! is validated earlier still, by the interceptor chain that runs before every
//! handler (`common/rpc/interceptor/namespace_validator.go:202-219 @ v1.32.0`);
//! Tokeira's `EdgeInterceptors::begin` plays that part. So both calls reduce to
//! one order: interceptors, then the gate (pause only), then the lengths, then
//! the workflow, whose lease refuses an empty workflow id
//! ([`WORKFLOW_ID_NOT_SET`]).

use crate::{EdgeError, EdgeResult, grpc::translate::MAX_ID_LENGTH_LIMIT};

/// The refusal of a pause or unpause that names no workflow. `1.32.0` has no
/// check of its own for it: the workflow lease refuses the empty id, after the
/// lengths, with the workflow cache's message, two spaces included
/// (`service/history/workflow/cache/cache.go:188-190, 442-449 @ v1.32.0`).
pub(crate) const WORKFLOW_ID_NOT_SET: &str = "Can't load workflow execution.  WorkflowId not set.";

#[cfg(feature = "conformance")]
const WORKFLOW_PAUSE_ENABLED_KEY: &str = "frontend.WorkflowPauseEnabled";

/// The production pause gate: always off, the `1.32.0` default.
#[cfg(not(feature = "conformance"))]
pub(crate) fn workflow_pause_enabled() -> bool {
    false
}

/// The conformance pause gate, read live on every pause call as `1.32.0`
/// reads `WorkflowPauseEnabled(namespace)`. The harness registry is
/// process-global, so Tokeira deliberately collapses the namespace-scoped
/// setting to one value.
#[cfg(feature = "conformance")]
pub(crate) fn workflow_pause_enabled() -> bool {
    crate::conformance::overrides::reads()
        .get_bool(WORKFLOW_PAUSE_ENABLED_KEY)
        .unwrap_or(false)
}

/// Admit a pause that has passed the interceptor chain: the gate first, then
/// the field lengths (`workflow_handler.go:7554-7556`, `pauseworkflow/api.go:99-111
/// @ v1.32.0`). The rejection names the namespace exactly as the request spelt it.
pub(crate) fn admit_pause(
    namespace: &str,
    gate_enabled: bool,
    reason: &str,
    request_id: &str,
    identity: &str,
) -> EdgeResult<()> {
    if !gate_enabled {
        return Err(EdgeError::Unimplemented(format!(
            "workflow pause is not enabled for namespace: {namespace}"
        )));
    }
    // This operator-supplied reason becomes a TemporalPauseInfo keyword
    // (tokeira-storage/src/api.rs). Unpause and worker failures have no
    // such index entry and keep their free text.
    crate::text_admission::check_text("Reason", reason).map_err(EdgeError::BadRequest)?;
    check_field_lengths(reason, request_id, identity)
}

/// Admit an unpause that has passed the interceptor chain. Unpause has no gate
/// (`workflow_handler.go:7574-7603 @ v1.32.0`).
pub(crate) fn admit_unpause(reason: &str, request_id: &str, identity: &str) -> EdgeResult<()> {
    check_field_lengths(reason, request_id, identity)
}

/// The first field over `limit.maxIDLength` decides the error. Lengths are
/// bytes, as Go's `len` counts them, so a multi-byte reason fails at the same
/// byte count it fails at in `1.32.0`.
fn check_field_lengths(reason: &str, request_id: &str, identity: &str) -> EdgeResult<()> {
    for (value, message) in [
        (reason, "reason is too long."),
        (request_id, "request id is too long."),
        (identity, "identity is too long."),
    ] {
        if value.len() > MAX_ID_LENGTH_LIMIT {
            return Err(EdgeError::BadRequest(message.to_owned()));
        }
    }
    crate::text_admission::check_text("RequestId", request_id).map_err(EdgeError::BadRequest)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;

    #[test]
    fn nul_in_pause_reason_is_a_visibility_value_only_on_pause() {
        assert!(matches!(admit_pause("ns", true, "a\0b", "id", "who"),
            Err(EdgeError::BadRequest(message)) if message.starts_with("Reason must not")));
        assert!(admit_unpause("a\0b", "id", "who").is_ok());
    }

    fn field(length: usize) -> String {
        "x".repeat(length)
    }

    fn lengths() -> impl Strategy<Value = usize> {
        prop_oneof![
            0usize..64,
            (MAX_ID_LENGTH_LIMIT - 2)..(MAX_ID_LENGTH_LIMIT + 3),
            (MAX_ID_LENGTH_LIMIT + 3)..2500,
        ]
    }

    /// Reference model: the documented order, written as a list of rules.
    fn expected(
        namespace: &str,
        gate: Option<bool>,
        lengths: [usize; 3],
    ) -> Result<(), (&'static str, String)> {
        if gate == Some(false) {
            return Err((
                "unimplemented",
                format!("workflow pause is not enabled for namespace: {namespace}"),
            ));
        }
        let messages = [
            "reason is too long.",
            "request id is too long.",
            "identity is too long.",
        ];
        match lengths
            .iter()
            .zip(messages)
            .find(|(length, _)| **length > MAX_ID_LENGTH_LIMIT)
        {
            Some((_, message)) => Err(("bad-request", message.to_owned())),
            None => Ok(()),
        }
    }

    fn observed(result: EdgeResult<()>) -> Result<(), (&'static str, String)> {
        match result {
            Ok(()) => Ok(()),
            Err(EdgeError::Unimplemented(message)) => Err(("unimplemented", message)),
            Err(EdgeError::BadRequest(message)) => Err(("bad-request", message)),
            Err(other) => Err(("other", other.to_string())),
        }
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(256))]
        // Feature: v132-lifecycle-fidelity, Property 13: pause gate and validation order
        // The gate decides before any length check, and the first over-long field
        // decides after it (service/frontend/workflow_handler.go:7547-7603,
        // service/history/api/pauseworkflow/api.go:99-111 @ v1.32.0).
        #[test]
        fn pause_gate_and_validation_order(
            namespace in "[a-z][a-z0-9-]{0,24}",
            gate in any::<bool>(),
            reason in lengths(),
            request_id in lengths(),
            identity in lengths(),
        ) {
            let (r, q, i) = (field(reason), field(request_id), field(identity));
            prop_assert_eq!(
                observed(admit_pause(&namespace, gate, &r, &q, &i)),
                expected(&namespace, Some(gate), [reason, request_id, identity])
            );
            prop_assert_eq!(
                observed(admit_unpause(&r, &q, &i)),
                expected(&namespace, None, [reason, request_id, identity])
            );
        }
    }

    #[test]
    fn length_limit_counts_bytes_not_characters() {
        // 334 three-byte characters are 1002 bytes but only 334 characters.
        let reason = "\u{20ac}".repeat(334);
        assert!(matches!(
            admit_unpause(&reason, "", ""),
            Err(EdgeError::BadRequest(message)) if message == "reason is too long."
        ));
        assert!(admit_unpause(&"x".repeat(MAX_ID_LENGTH_LIMIT), "", "").is_ok());
    }

    #[test]
    fn production_gate_is_off() {
        #[cfg(not(feature = "conformance"))]
        assert!(!workflow_pause_enabled());
        #[cfg(feature = "conformance")]
        {
            crate::conformance::overrides::install_registry_reads();
            tokeira_conformance::overrides().clear(WORKFLOW_PAUSE_ENABLED_KEY);
            assert!(!workflow_pause_enabled());
            tokeira_conformance::overrides()
                .set(
                    WORKFLOW_PAUSE_ENABLED_KEY,
                    tokeira_conformance::OverrideValue::Bool(true),
                )
                .expect("workflow pause override is wired");
            assert!(workflow_pause_enabled());
            tokeira_conformance::overrides().clear(WORKFLOW_PAUSE_ENABLED_KEY);
        }
    }
}
