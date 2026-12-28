//! Nexus notifications preserve the queued work when their wake is discarded.

use super::*;
use tokeira_storage::test_hooks::{Hint, HintDelivery, TaskKey, in_task};

#[derive(Debug, Default)]
struct DropGate(Mutex<Vec<Hint>>);

impl HintGate for DropGate {
    fn send(&self, hint: Hint, _delivery: HintDelivery) {
        self.0.lock().unwrap().push(hint);
    }
}

#[tokio::test]
async fn dropped_nexus_wake_leaves_work_for_the_next_poll() {
    let gate = Arc::new(DropGate::default());
    let broker = NexusTaskBroker {
        hint_gate: Some(gate.clone()),
        ..NexusTaskBroker::default()
    };
    let namespace = NamespaceId::new();
    let queue = TaskQueueName("nexus".into());
    let run = RunKey::new();
    in_task(
        TaskKey::root("publish"),
        broker.publish_workflow(
            namespace,
            queue.clone(),
            run,
            "operation".into(),
            7,
            NexusWorkflowAttempt::default(),
            NexusTaskRequest::CancelOperation {
                endpoint: "endpoint".into(),
                service: "service".into(),
                operation: "cancel".into(),
                operation_id: "operation".into(),
                operation_token: "token".into(),
            },
        ),
    )
    .await;
    assert!(
        broker
            .poll(
                namespace,
                queue.clone(),
                tokio::time::Duration::from_secs(1)
            )
            .await
            .is_some()
    );
    let hints = gate.0.lock().unwrap();
    assert_eq!(hints.len(), 1);
    let hint = &hints[0];
    assert_eq!(hint.kind, "nexus_poller");
    assert_eq!(
        hint.recipient,
        nexus_hint_queue(&NexusQueueKey::unversioned(namespace, queue))
    );
    assert!(hint.work.contains(&ResourceKey::Run(run)));
    assert_eq!(hint.task, Some(TaskKey::root("publish")));
    assert_eq!(hint.occurrence, Some(0));
    assert_eq!(
        hint.rediscovery,
        Rediscovery::Recheck("NexusTaskBroker::poll_versioned_for_worker (next poll)".into())
    );
}
