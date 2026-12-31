//! What a run keeps decoded, and how one event is found.

use tokeira_kernel::{BUFFERED_EVENT_ID, HistoryEvent};
use tokeira_storage::codec::encode_history_events;

use super::*;
use crate::workflow::Batch;

/// An update that waits, and the speculative task that is to deliver it.
async fn admitted(stack: &Stack) {
    waiting_run(stack, |_| {}).await;
    stack.apply(update(stack, "u1")).await;
    let state = stack.read(|c| c.state().unwrap().cloned()).await.unwrap();
    assert!(state.admitted_updates.contains("u1"));
    assert!(state.pending_workflow_task.is_some());
}

async fn has_forgotten(stack: &Stack) {
    let state = stack.read(|c| c.state().unwrap().cloned()).await.unwrap();
    assert!(state.admitted_updates.is_empty());
    assert_eq!(state.pending_workflow_task, None);
}

#[tokio::test]
async fn an_update_that_is_forgotten_is_gone_from_the_decoded_state_too() {
    let stack = Stack::new();
    admitted(&stack).await;
    let nobody = |c: &mut WorkflowRun, _: &mut dyn MutableContext| {
        c.forget_updates(|update_id| update_id != "u1")
    };
    stack.update(nobody).await.unwrap();
    assert!(pending(&stack).await.is_some());

    let forget = |c: &mut WorkflowRun, ctx: &mut dyn MutableContext| {
        c.forget_updates(|update_id| update_id == "u1")?;
        ctx.mark_dirty()
    };
    stack.update(forget).await.unwrap();
    has_forgotten(&stack).await;
}

#[tokio::test]
async fn what_v1_32_0_has_only_in_memory_is_gone_from_the_decoded_state_too() {
    let stack = Stack::new();
    admitted(&stack).await;
    let restart = |c: &mut WorkflowRun, ctx: &mut dyn MutableContext| {
        c.forget_volatile()?;
        ctx.mark_dirty()
    };
    stack.update(restart).await.unwrap();
    has_forgotten(&stack).await;
}

// The kernel gets the decoded state itself. If it refuses the command, the run is what it was.
#[tokio::test]
async fn a_refused_change_leaves_the_state() {
    let stack = Stack::new();
    waiting_run(&stack, |_| {}).await;
    let again = start_request(stack.now());
    let refused = stack.update(|c, ctx| Ok(c.apply(Command::Start(again.clone()), ctx)));
    let refused = refused.await.unwrap();
    assert!(
        matches!(refused, Err(WorkflowError::Rejected(_))),
        "{refused:?}"
    );
    let unknown = stack.update(|c, ctx| {
        Ok(c.record_heartbeat("nothing", None, None, ctx)
            .map_err(ChasmError::from))
    });
    assert!(unknown.await.unwrap().is_err());
    assert_eq!(status(&stack).await, ExecutionStatus::Running);
}

/// A history of eight events in batches of 3, 1 and 4, with batches between them that have only
/// the ID of a signal.
async fn in_batches() -> (WorkflowData, Vec<HistoryEvent>) {
    let stack = Stack::new();
    waiting_run(&stack, |_| {}).await;
    for id in ["s1", "s2", "s3", "s4"] {
        stack.apply(signal(&stack, id)).await;
    }
    let (data, history) = stack
        .read(|c| (c.data().unwrap().clone(), c.history().unwrap()))
        .await;
    let events: Vec<_> = history.into_iter().map(|(event, _)| event).collect();
    assert!(events.len() >= 8, "{}", events.len());
    let events = events[..8].to_vec();
    let empty = || Batch {
        signal_id: "held back".into(),
        ..Batch::default()
    };
    let full = |events: &[HistoryEvent]| Batch {
        events: encode_history_events(events).unwrap(),
        ..Batch::default()
    };
    let batches = vec![
        empty(),
        full(&events[..3]),
        empty(),
        empty(),
        full(&events[3..4]),
        full(&events[4..]),
        empty(),
    ];
    (WorkflowData { batches, ..data }, events)
}

#[tokio::test]
async fn an_event_is_found_by_its_id_whatever_batch_it_is_in() {
    let (data, events) = in_batches().await;
    let run = WorkflowRun::from_data(data.clone());
    for event in &events {
        assert_eq!(run.event(event.event_id).unwrap().as_ref(), Some(event));
    }
    for unknown in [i64::MIN, BUFFERED_EVENT_ID, 0, 9, i64::MAX] {
        assert_eq!(run.event(unknown).unwrap(), None);
    }
    for batches in [Vec::new(), data.batches[..1].to_vec()] {
        let run = WorkflowRun::from_data(WorkflowData {
            batches,
            ..data.clone()
        });
        assert_eq!(run.event(1).unwrap(), None);
    }
}

// Of the other batches there is only the front, so nobody could decode them.
#[tokio::test]
async fn only_the_batch_of_an_event_is_decoded() {
    let (data, events) = in_batches().await;
    let full = |batch: &&mut Batch| !batch.events.is_empty();
    for (own, ids) in [1..=3, 4..=4, 5..=8].into_iter().enumerate() {
        let mut data = data.clone();
        for (place, batch) in data.batches.iter_mut().filter(full).enumerate() {
            if place != own {
                let (_, rest) =
                    postcard::take_from_bytes::<(u32, usize, i64)>(&batch.events).unwrap();
                batch.events.truncate(batch.events.len() - rest.len());
            }
        }
        let run = WorkflowRun::from_data(data);
        assert!(run.history().is_err());
        for id in ids {
            let event = &events[usize::try_from(id).unwrap() - 1];
            assert_eq!(run.event(id).unwrap().as_ref(), Some(event));
        }
    }
}
