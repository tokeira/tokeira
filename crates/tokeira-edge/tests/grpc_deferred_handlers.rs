//! Activity execution operators require dedicated handlers for admission.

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
