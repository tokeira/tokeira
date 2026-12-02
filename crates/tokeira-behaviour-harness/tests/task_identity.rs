//! Manual task ownership must preserve stable ancestry without shared counters.

use tokeira_runtime::{
    RuntimeShutdownHandle,
    test_hooks::{TaskKey, current_task, in_task},
};

async fn child_keys(owner: &RuntimeShutdownHandle) -> Vec<TaskKey> {
    let mut keys = Vec::new();
    for _ in 0..3 {
        keys.push(
            owner.spawn(async { current_task().expect("manual task is keyed").key().clone() }),
        );
    }
    let mut joined = Vec::new();
    for child in keys {
        joined.push(child.await.expect("child joins"));
    }
    joined
}

#[tokio::test]
async fn manual_owners_repeat_keys_without_sharing_allocation_state() {
    let first = RuntimeShutdownHandle::manual();
    let second = RuntimeShutdownHandle::manual();
    let (first_keys, second_keys) = tokio::join!(child_keys(&first), child_keys(&second));
    assert_eq!(first_keys, second_keys);
    assert_ne!(first_keys[0], first_keys[1]);
    first.begin_shutdown();
    second.begin_shutdown();
    first.join().await;
    second.join().await;
}

#[tokio::test]
async fn spawned_children_retain_a_caller_chosen_parent() {
    let owner = RuntimeShutdownHandle::manual();
    let parent = TaskKey::root("request");
    let children = owner.scope_task(parent.clone(), child_keys(&owner)).await;
    for child in children {
        assert_eq!(&child.0[..parent.0.len()], parent.0.as_slice());
        assert_eq!(child.0.len(), parent.0.len() + 1);
    }
    owner.begin_shutdown();
    owner.join().await;
}

#[tokio::test]
async fn a_shared_caller_does_not_share_counters_between_manual_owners() {
    let first = RuntimeShutdownHandle::manual();
    let second = RuntimeShutdownHandle::manual();
    let caller = TaskKey::root("shared caller");
    let (first_keys, second_keys) = in_task(caller.clone(), async {
        tokio::join!(child_keys(&first), child_keys(&second))
    })
    .await;
    assert_eq!(first_keys, second_keys);
    assert_eq!(&first_keys[0].0[..caller.0.len()], caller.0.as_slice());
    first.begin_shutdown();
    second.begin_shutdown();
    first.join().await;
    second.join().await;
}
