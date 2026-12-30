use tokeira_types::{NamespaceId, Payloads, RunId, Uuid, WorkflowId};

use super::*;

fn run() -> RunKey {
    RunKey::derive(
        NamespaceId(Uuid::from_u128(1)),
        &WorkflowId("w".into()),
        RunId(Uuid::from_u128(2)),
    )
}

fn registry_with_one_update() -> UpdateRegistry {
    let registry = UpdateRegistry::default();
    let (tx, _rx) = oneshot::channel();
    registry.register(
        run(),
        AdmittedUpdateRequest::new("u1", "set", Payloads::default()),
        0,
        UpdateWaitPolicy::Completed,
        tx,
    );
    registry
}

fn ids(sent: Vec<AdmittedUpdateRequest>) -> Vec<String> {
    sent.into_iter().map(|update| update.update_id).collect()
}

// An update a heartbeat left with the worker isn't sent on the heartbeat's
// own next task, yet counts as delivered there. A retried attempt sends it
// again (`update.go:551-591` @ v1.32.0), as a polled task does
// (`send_again`).
#[test]
fn a_heartbeat_keeps_an_update_sent_until_a_retry() {
    let registry = registry_with_one_update();
    assert_eq!(ids(registry.take_to_send(run(), 1, false)), ["u1"]);
    registry.keep_across_heartbeat(run(), 1);
    assert!(registry.take_to_send(run(), 2, false).is_empty());
    assert_eq!(registry.delivered_on(run(), 2), ["u1"]);
    assert!(registry.take_to_send(run(), 3, false).is_empty());
    assert_eq!(ids(registry.take_to_send(run(), 3, true)), ["u1"]);
    assert_eq!(registry.delivered_on(run(), 3), ["u1"]);
    assert!(registry.delivered_on(run(), 4).is_empty());
}

// Without a heartbeat an update counts on the task it was sent on only.
#[test]
fn without_a_heartbeat_an_update_counts_on_its_own_task_only() {
    let registry = registry_with_one_update();
    assert_eq!(ids(registry.take_to_send(run(), 1, false)), ["u1"]);
    assert!(registry.delivered_on(run(), 2).is_empty());
    assert_eq!(ids(registry.take_to_send(run(), 2, false)), ["u1"]);
}
