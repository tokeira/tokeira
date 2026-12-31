//! Each way by which a commit wakes the timer scanner or the outbound driver, by itself.
//!
//! The loops have rested for long and have just looked, so the next look that nobody asks for is
//! a minute away. The gate lets one kind of wake-up through, or none. The tests of the sticky
//! sweep do the same for its wake-up.

use std::ops::RangeInclusive;

use super::*;
use crate::wake_gate::OneWay;

/// What a loop is to find.
#[derive(Clone, Copy, Debug)]
enum Work {
    Timer,
    ChildStart,
    NexusCall,
}

impl Server {
    /// Commit the work with a gate that lets `way` through, and say how long it takes until it
    /// is done.
    async fn found_by(work: Work, way: Option<&'static str>) -> (Duration, Arc<OneWay>) {
        let gate = Arc::new(OneWay::new(way));
        let construction = RuntimeConstruction::default().with_hint_gate(Some(gate.clone()));
        let server = Self::start_with(construction).await;
        let parent = server.opens("asks", 3).await;
        server.starts_task(parent.run_key).await;
        let background_loop = match work {
            Work::Timer => BackgroundLoopLabel::Timers,
            Work::ChildStart | Work::NexusCall => BackgroundLoopLabel::Outgoing,
        };
        server.rests_for_long(background_loop).await;
        gate.asked();

        let child = server.request("child", 20);
        let command = match work {
            Work::Timer => WorkflowCommand::StartTimer {
                timer_id: "due".into(),
                fire_at: server.clock.now(),
            },
            Work::ChildStart => child_of(&child, ParentClosePolicy::Abandon),
            Work::NexusCall => WorkflowCommand::ScheduleNexusOperation {
                operation_id: "call".into(),
                endpoint: ENDPOINT.into(),
                service: "service".into(),
                operation: "operation".into(),
                input: Payloads::default(),
                schedule_to_close_timeout: None,
                schedule_to_start_timeout: None,
                start_to_close_timeout: None,
            },
        };
        server
            .answers_task(parent.run_key, vec![command], false)
            .await;
        let found = took!("the loop finds the work", {
            let history = server.store.read_history(parent.run_key, 0, 100).await;
            history.unwrap().iter().any(|event| {
                matches!(
                    event.kind,
                    HistoryEventKind::TimerFired { .. }
                        | HistoryEventKind::ChildWorkflowExecutionStarted { .. }
                        | HistoryEventKind::NexusOperationCompleted { .. }
                )
            })
        });
        (found, gate)
    }
}

/// The commit of the work asks the gate for each of `ways`. One of them is enough for the loop
/// to find the work at once, and without any the loop finds it after `unasked`.
fn each_way_is_enough(work: Work, ways: &[&'static str], unasked: RangeInclusive<Duration>) {
    for way in ways.iter().copied().map(Some).chain([None]) {
        paused().block_on(async {
            let (found, gate) = Server::found_by(work, way).await;
            let expected = match way {
                Some(_) => &(LOOK..=LOOK),
                None => &unasked,
            };
            assert!(expected.contains(&found), "by {way:?} after {found:?}");
            let asked = gate.asked();
            let missing = ways.iter().find(|kind| !asked.contains(**kind));
            assert_eq!(missing, None, "asked for {asked:?}");
        });
    }
}

#[test]
fn a_timer_is_announced_through_the_gate() {
    each_way_is_enough(Work::Timer, &["timer_deadline"], REST - TURN..=REST + LOOK);
}

#[test]
fn a_child_is_announced_and_its_row_is_told_of_through_the_gate() {
    let ways = ["outbound_announcement", "stored_outgoing_work"];
    each_way_is_enough(Work::ChildStart, &ways, REST - TURN..=REST + TURN);
}

/// The driver has the calls of a commit in memory. So it also tries them in its next round,
/// which asks the store for nothing.
#[test]
fn a_nexus_call_is_published_and_its_row_is_told_of_through_the_gate() {
    let ways = ["outbound_publication", "stored_outgoing_work"];
    let next_round = LOOK * 2..=Duration::from_millis(100) + LOOK;
    each_way_is_enough(Work::NexusCall, &ways, next_round);
}
