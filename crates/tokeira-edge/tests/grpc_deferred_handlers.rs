//! Only deferred RPCs use the shared refusal. Activity operators perform admission.

#[test]
fn activity_execution_operators_have_handlers() {
    let source = include_str!("../src/grpc/workflow_service.rs");
    for method in [
        "pause_activity_execution",
        "unpause_activity_execution",
        "reset_activity_execution",
        "update_activity_execution_options",
    ] {
        assert!(source.contains(&format!("async fn {method}(")), "{method}");
    }
}

#[test]
fn deferred_macro_logs_at_debug_only() {
    let source = include_str!("../src/grpc/workflow_service.rs");
    let body = source
        .split("macro_rules! deferred_unary {")
        .nth(1)
        .expect("deferred macro")
        .split("#[tonic::async_trait]")
        .next()
        .expect("macro boundary");
    assert!(body.contains("debug!("));
    for level in ["trace!(", "info!(", "warn!(", "error!("] {
        assert!(!body.contains(level), "deferred macro logs with {level}");
    }
}
