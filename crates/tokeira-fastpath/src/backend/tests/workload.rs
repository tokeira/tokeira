//! What holds for any workload, with any faults and restarts.

use std::collections::BTreeSet;

use proptest::{prelude::*, sample::select, strategy::ValueTree as _, test_runner::TestRunner};
use tokeira_kernel::HistoryEventKind as Kind;

use crate::testing::{
    LONG, TAILS, TailBound, on_a_paused_clock,
    workload::{Mishap, Mix, run, scripts, until_all_has_ended},
};

const FAMILIES: Mix = Mix {
    families: true,
    restarts: false,
    outages: false,
};
const RESTARTS: Mix = Mix {
    families: false,
    restarts: true,
    outages: false,
};
const OUTAGES: Mix = Mix {
    families: false,
    restarts: false,
    outages: true,
};

/// All of it holds as well while the log keeps nothing that a copy can have.
fn tails() -> impl Strategy<Value = TailBound> {
    select(&TAILS[..])
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(100))]

    // Feature: fast-path, Property 1: whichever code derived the key of a run, it says that the
    // run is on the fast path, and it is the key that anybody derives for that run.
    #[test]
    fn every_key_says_that_its_run_is_on_the_fast_path(
        script in scripts(FAMILIES),
        tail in tails(),
    ) {
        on_a_paused_clock(async {
            let world = run(&script, tail).await;
            let truth = world.truth();
            for (key, it) in truth.workflows() {
                prop_assert!(key.is_on_fast_path());
                prop_assert_eq!(key, it.state().run_key);
            }
            Ok(())
        })?;
    }

    // Feature: fast-path, Property 2: after a restart each run is exactly what its last durable
    // change made it, and every answered change is there.
    #[test]
    fn a_restart_finds_what_was_durable(script in scripts(RESTARTS), tail in tails()) {
        on_a_paused_clock(async {
            run(&script, tail).await;
        });
    }

    // Feature: fast-path, Property 5: whatever a client, a worker, another workflow or a callback
    // hears rests only on changes that the store has at that moment.
    #[test]
    fn nobody_hears_of_what_is_not_durable(script in scripts(OUTAGES), tail in tails()) {
        on_a_paused_clock(async {
            run(&script, tail).await;
        });
    }

    // Feature: fast-path, Property 8: a call for a run is answered the same whether the run is in
    // memory, has left it and is read back, or was only in the store when the server started. All
    // who ask at the same time cause one read, and a call for a run in memory causes none.
    #[test]
    fn nobody_can_tell_where_a_run_is(
        script in select(&[FAMILIES, RESTARTS, OUTAGES][..]).prop_flat_map(scripts),
    ) {
        on_a_paused_clock(async {
            let world = until_all_has_ended(&script, LONG).await;
            world.asks_everything().await;
        });
    }
}

/// Something that a workload is to reach, and which events show that it has.
type Aim = (&'static str, fn(&Kind) -> bool);

/// What a workload is made for.
const AIMS: [Aim; 24] = [
    ("a signal", |it| {
        matches!(it, Kind::WorkflowExecutionSignaled { .. })
    }),
    ("a timer", |it| matches!(it, Kind::TimerFired { .. })),
    ("a cancelled timer", |it| {
        matches!(it, Kind::TimerCanceled { .. })
    }),
    ("an activity", |it| {
        matches!(it, Kind::ActivityTaskCompleted { .. })
    }),
    ("a failed activity", |it| {
        matches!(it, Kind::ActivityTaskFailed { .. })
    }),
    ("an activity that timed out", |it| {
        matches!(it, Kind::ActivityTaskTimedOut { .. })
    }),
    ("a task that timed out", |it| {
        matches!(it, Kind::WorkflowTaskTimedOut { .. })
    }),
    ("a failed task", |it| {
        matches!(it, Kind::WorkflowTaskFailed { .. })
    }),
    ("a child", |it| {
        matches!(it, Kind::ChildWorkflowExecutionStarted { .. })
    }),
    ("a child that couldn't start", |it| {
        matches!(it, Kind::StartChildWorkflowExecutionFailed { .. })
    }),
    ("the end of a child", |it| {
        matches!(it, Kind::ChildWorkflowExecutionCompleted { .. })
    }),
    ("the failure of a child", |it| {
        matches!(it, Kind::ChildWorkflowExecutionFailed { .. })
    }),
    ("the termination of a child", |it| {
        matches!(
            it,
            Kind::ChildWorkflowExecutionTerminated { .. }
                | Kind::ChildWorkflowExecutionTerminatedV2 { .. }
        )
    }),
    ("a next run", |it| {
        matches!(it, Kind::WorkflowExecutionContinuedAsNew { .. })
    }),
    ("a run that is tried again", |it| {
        matches!(
            it,
            Kind::WorkflowExecutionFailed {
                new_execution_run_id: Some(_),
                ..
            }
        )
    }),
    ("a termination", |it| {
        matches!(it, Kind::WorkflowExecutionTerminated { .. })
    }),
    ("a run that timed out", |it| {
        matches!(it, Kind::WorkflowExecutionTimedOut { .. })
    }),
    ("a request to cancel", |it| {
        matches!(it, Kind::WorkflowExecutionCancelRequested { .. })
    }),
    ("a signal to another workflow", |it| {
        matches!(
            it,
            Kind::ExternalWorkflowExecutionSignaled { .. }
                | Kind::ExternalWorkflowExecutionSignaledV2 { .. }
        )
    }),
    ("a signal to nobody", |it| {
        matches!(
            it,
            Kind::SignalExternalWorkflowExecutionFailed { .. }
                | Kind::SignalExternalWorkflowExecutionFailedV2 { .. }
        )
    }),
    ("a cancelled other workflow", |it| {
        matches!(it, Kind::ExternalWorkflowExecutionCancelRequested { .. })
    }),
    ("nobody to cancel", |it| {
        matches!(
            it,
            Kind::RequestCancelExternalWorkflowExecutionFailed { .. }
                | Kind::RequestCancelExternalWorkflowExecutionFailedV2 { .. }
        )
    }),
    ("an update that a worker took on", |it| {
        matches!(
            it,
            Kind::WorkflowExecutionUpdateAccepted { .. }
                | Kind::WorkflowExecutionUpdateAcceptedV2 { .. }
        )
    }),
    ("the end of an update", |it| {
        matches!(
            it,
            Kind::WorkflowExecutionUpdateCompleted { .. }
                | Kind::WorkflowExecutionUpdateCompletedV2 { .. }
                | Kind::WorkflowExecutionUpdateCompletedV3 { .. }
        )
    }),
];

// A workload that never gets anywhere proves nothing. The first ones, always the same, reach
// everything that they are made for, and everything really goes wrong that can. How they go
// depends on the order in which the servers do things, so the rarest aim can take a few more.
#[test]
fn a_workload_gets_everywhere() {
    let mut runner = TestRunner::deterministic();
    let (mut reached, mut deliveries) = ([0; AIMS.len()], 0);
    let mut mishaps = BTreeSet::new();
    let mixes = [FAMILIES, RESTARTS, OUTAGES].into_iter().cycle().take(500);
    let mut mixes = mixes.zip(TAILS.into_iter().cycle());
    let missed = loop {
        let missed = AIMS.iter().zip(reached).filter(|(_, times)| *times == 0);
        let mut missed: Vec<_> = missed.map(|((aim, _), _)| (*aim).to_owned()).collect();
        missed.extend((deliveries == 0).then(|| "a callback".to_owned()));
        let never = Mishap::ALL.iter().filter(|it| !mishaps.contains(*it));
        missed.extend(never.map(|mishap| format!("{mishap:?}")));
        let Some((mix, tail)) = mixes.next().filter(|_| !missed.is_empty()) else {
            break missed;
        };
        let script = scripts(mix).new_tree(&mut runner).unwrap().current();
        let world = on_a_paused_clock(run(&script, tail));
        mishaps.extend(world.mishaps());
        let truth = world.truth();
        deliveries += truth.deliveries();
        for (_, it) in truth.workflows() {
            for ((_, is_so), times) in AIMS.iter().zip(&mut reached) {
                *times += it.count(is_so);
            }
        }
    };
    assert!(missed.is_empty(), "never: {missed:?}");
}
