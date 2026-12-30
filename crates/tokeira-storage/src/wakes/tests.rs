//! The wake-ups by themselves, without a store that writes.

use std::sync::Mutex;

use time::Duration;
use tokeira_types::{NamespaceId, TaskKind, TaskQueueName};

use super::{
    contract::{Ears, now},
    *,
};
use crate::test_hooks::{Hint, HintDelivery, TaskKey, in_task};

fn queue(name: &str) -> QueueKey {
    QueueKey {
        namespace_id: NamespaceId(uuid::Uuid::nil()),
        task_queue: TaskQueueName(name.into()),
        task_kind: TaskKind::Activity,
        deployment: None,
        build_id: None,
    }
}

fn at(seconds: i64) -> OffsetDateTime {
    OffsetDateTime::UNIX_EPOCH + Duration::seconds(seconds)
}

/// A transaction that wrote into one part of each loop, which `number` selects.
fn written(number: u32) -> Written {
    let mut written = Written::default();
    let home = ShardId(number);
    written.image(number);
    written.sticky.insert(home);
    written.schedule();
    written.publication(home);
    written.activity_task(&queue(&number.to_string()), at(number.into()));
    written
}

#[test]
fn what_nobody_waits_for_is_not_noted() {
    let wakes = StoreWakes::default();
    for number in 0..10_000 {
        wakes.tell(written(number));
    }
    assert!(wakes.images.read().unwrap().is_empty());
    assert!(wakes.sticky.read().unwrap().is_empty());
    assert!(wakes.schedules.get().is_none());
    assert!(wakes.outgoing.get().is_none());
    assert!(wakes.queues.get().is_none());
}

#[test]
fn a_part_is_noted_once_however_often_it_is_written() {
    let wakes = StoreWakes::default();
    assert!(now(wakes.outgoing()).is_none());
    assert!(now(wakes.queues()).is_none());
    for round in (0..1_000).rev() {
        for number in 0..3 {
            let mut written = Written::default();
            written.publication(ShardId(number));
            let queue = queue(&number.to_string());
            written.activity_task(&queue, at(i64::from(number) + round));
            wakes.tell(written);
        }
    }
    let outgoing = now(wakes.outgoing()).unwrap();
    let expected = (0..3).map(|number| (ShardId(number), OutgoingStream::Publication));
    assert_eq!(outgoing, expected.collect());
    // Each queue has the earliest of its times.
    let queues = now(wakes.queues()).unwrap();
    let expected = (0..3u32).map(|number| {
        let range = ActivityDiscoveryRange::of(&queue(&number.to_string()));
        (DiscoveryRange::Activity(range), at(number.into()))
    });
    assert_eq!(queues, expected.collect());
    // They are taken, and the permits of the other commits wake nobody in vain.
    assert!(now(wakes.outgoing()).is_none());
    assert!(now(wakes.queues()).is_none());
}

#[test]
fn only_the_part_that_was_written_is_woken() {
    let wakes = Arc::new(StoreWakes::default());
    let ears = Ears::new(wakes.clone(), 3, 3);
    wakes.tell(written(1));
    let told: Vec<_> = ears.told().into_keys().collect();
    let expected = [
        "images/1",
        "outgoing/1/Publication",
        "schedules",
        "sticky/1",
    ];
    assert!(told[0].starts_with("activity/"), "{told:?}");
    assert_eq!(told[1..], expected);
    assert!(ears.told().is_empty());
}

// A loop waits for its wake-up and its next look at once, and drops the wait if it is time to
// look.
#[test]
fn a_wait_that_is_given_up_leaves_the_wake_up_to_the_next() {
    let wakes = StoreWakes::default();
    for woken in [false, true] {
        let mut image = Box::pin(wakes.image(0));
        let mut outgoing = Box::pin(wakes.outgoing());
        assert!(now(image.as_mut()).is_none());
        assert!(now(outgoing.as_mut()).is_none());
        if woken {
            wakes.tell(written(0));
        }
        drop((image, outgoing));
        assert_eq!(now(wakes.image(0)).is_some(), woken);
        assert_eq!(now(wakes.outgoing()).is_some(), woken);
    }
}

#[derive(Debug, Default)]
struct RetainingGate(Mutex<Vec<(Hint, HintDelivery)>>);

impl HintGate for RetainingGate {
    fn send(&self, hint: Hint, delivery: HintDelivery) {
        self.0.lock().unwrap().push((hint, delivery));
    }
}

#[tokio::test]
async fn every_wake_up_goes_through_the_gate() {
    let wakes = Arc::new(StoreWakes::default());
    let gate = Arc::new(RetainingGate::default());
    wakes.set_hint_gate(Some(gate.clone()));
    let ears = Ears::new(wakes.clone(), 2, 2);
    for delivered in [true, false] {
        in_task(TaskKey::root("commit"), async { wakes.tell(written(1)) }).await;
        assert!(ears.told().is_empty(), "a wake-up went past the gate");
        let sent = std::mem::take(&mut *gate.0.lock().unwrap());
        let kinds: Vec<_> = sent.iter().map(|(hint, _)| hint.kind.as_str()).collect();
        let expected = [
            "stored_visibility_record",
            "stored_sticky_task",
            "stored_schedule",
            "stored_outgoing_work",
            "stored_tasks",
        ];
        assert_eq!(kinds, expected);
        for (hint, delivery) in sent {
            assert_eq!(hint.task, Some(TaskKey::root("commit")));
            assert!(!hint.work.is_empty(), "{hint:?}");
            if delivered {
                delivery.deliver();
            }
        }
        // A wake-up that the gate drops takes the names of its parts with it.
        assert_eq!(ears.told().len(), if delivered { 5 } else { 0 });
    }
}
