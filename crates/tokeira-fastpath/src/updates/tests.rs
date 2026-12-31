use tokeira_types::{NamespaceId, Payloads, RunId, Uuid, WorkflowId};

use super::*;

fn run() -> RunKey {
    RunKey::derive(
        NamespaceId(Uuid::from_u128(1)),
        &WorkflowId("w".into()),
        RunId(Uuid::from_u128(2)),
    )
}

fn hold(registry: &UpdateRegistry, update_id: &str) {
    let request = AdmittedUpdateRequest::new(update_id, "set", Payloads::default());
    registry.hold(run(), request, 10);
}

fn registry_with_one_update() -> UpdateRegistry {
    let registry = UpdateRegistry::default();
    hold(&registry, "u1");
    registry
}

fn ids(sent: Vec<AdmittedUpdateRequest>) -> Vec<String> {
    sent.into_iter().map(|update| update.update_id).collect()
}

// `update.go:551-591` @ v1.32.0.
#[test]
fn a_task_brings_again_what_a_worker_has_had_only_if_it_is_told_to() {
    let registry = registry_with_one_update();
    assert!(!registry.is_sent(run(), "u1"));
    registry.send(run(), 1, false);
    assert_eq!(ids(registry.brought_by(run(), 1)), ["u1"]);
    registry.send(run(), 2, false);
    assert!(registry.brought_by(run(), 2).is_empty());
    assert_eq!(registry.delivered_on(run(), 2), ["u1"]);
    registry.send(run(), 3, true);
    assert_eq!(ids(registry.brought_by(run(), 3)), ["u1"]);
    assert_eq!(registry.delivered_on(run(), 3), ["u1"]);
    assert!(registry.is_sent(run(), "u1"));
}

#[test]
fn to_ask_what_a_task_brings_changes_nothing() {
    let registry = registry_with_one_update();
    registry.send(run(), 1, true);
    hold(&registry, "u2");
    registry.send(run(), 2, true);
    hold(&registry, "u3");
    // The one who asks about the first task is late, and the second one still has both.
    assert!(registry.brought_by(run(), 1).is_empty());
    assert!(registry.delivered_on(run(), 1).is_empty());
    assert_eq!(ids(registry.brought_by(run(), 2)), ["u1", "u2"]);
    assert_eq!(registry.delivered_on(run(), 2).len(), 2);
    assert!(!registry.is_sent(run(), "u3"));
}

#[test]
fn updates_are_sent_in_the_order_of_their_admission() {
    let registry = UpdateRegistry::default();
    let admitted: Vec<_> = (0..20).map(|n| format!("u{n}")).collect();
    for update_id in &admitted {
        hold(&registry, update_id);
    }
    assert_eq!(registry.held_request_bytes(run()), 200);
    registry.send(run(), 1, false);
    assert_eq!(ids(registry.brought_by(run(), 1)), admitted);
}

// Whoever waits can go at any time, and what nobody needs any more goes with them.
#[test]
fn nothing_stays_of_those_who_have_gone() {
    let registry = registry_with_one_update();
    for update_id in ["u1", "accepted-earlier"] {
        for _ in 0..100 {
            drop(registry.join(run(), update_id, UpdateWaitPolicy::Completed));
        }
        let waiting = registry.held().runs[&run()][update_id].waiters.len();
        assert!(waiting <= 1, "{waiting} of {update_id} are still there");
    }
    assert!(registry.leave(run(), "accepted-earlier"));
    assert!(!registry.leave(run(), "u1"));
    let held = registry.held();
    assert_eq!(held.runs[&run()].keys().collect::<Vec<_>>(), ["u1"]);
    assert!(held.runs[&run()]["u1"].waiters.is_empty());
}
