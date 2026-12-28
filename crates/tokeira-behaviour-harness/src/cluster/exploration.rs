//! Finite traversal and sampling of the fixture's observed store-choice tree.
//!
//! Each leaf uses a fresh stack. No resource-independence reduction is applied:
//! even calls to distinct resources remain separate branches. Exhaustion of a
//! declared limit is a mechanical incomplete result, never exhaustive evidence.

use super::*;
use crate::replay::ReplayCase;

/// An execution and its sufficient explicit replay input, independent of a sampler.
#[derive(Debug, PartialEq)]
pub(super) struct Run {
    /// Canonical consumed choices, including zero defaults.
    pub(super) case: ReplayCase,
    /// Step observations or a mechanical failure, with service errors preserved as replies.
    pub(super) result: Result<Vec<Observation>, HarnessError>,
    /// Includes calls that completed during an advance or a later step.
    pub(super) completions: Vec<Observation>,
    /// Actual chronological instrumentation, including teardown cancellation.
    pub(super) trace: Vec<Event>,
    /// Effects counted at their chronological boundaries, including late teardown.
    pub(super) faults: Vec<super::scheduler::FaultCount>,
    /// Mechanical witness, retained even when execution ended at a finite bound.
    pub(super) witness: Result<super::witness::Witness, HarnessError>,
}

/// Complete explored leaves plus whether every reachable alternative was visited.
#[derive(Debug)]
pub(super) struct Exploration {
    /// Each canonical schedule occurs once; failed executions remain inspectable.
    pub(super) runs: Vec<Run>,
    /// Success establishes tree coverage only, not agreement with a reference model.
    pub(super) result: Result<(), HarnessError>,
}

/// Run a stored vector without consulting a random source.
pub(super) async fn replay(case: &ReplayCase) -> Result<Run, HarnessError> {
    Box::pin(execute(case, Box::pin(TestCluster::replay(case)).await?)).await
}

/// Choose task priorities and their change points from a separate sampling seed.
pub(super) async fn sample(
    case: &ReplayCase,
    seed: u64,
    changes: u32,
    horizon: u32,
) -> Result<Run, HarnessError> {
    if !case.choices.is_empty() {
        return Err(input("sampling requires an empty input choice vector"));
    }
    let scheduler = Scheduler::sampled(seed, changes, horizon)?;
    execute(case, TestCluster::scheduled(case, scheduler).await?).await
}

/// Execute on an already constructed fixture, including host-layout perturbations.
pub(super) async fn execute(
    case: &ReplayCase,
    mut cluster: TestCluster,
) -> Result<Run, HarnessError> {
    let scheduler = cluster
        .scheduler
        .as_ref()
        .expect("scheduled execution")
        .clone();
    let mut observations = Vec::new();
    let mut result = Ok(());
    for step in case.scenario.steps.clone() {
        match cluster.step(step).await {
            Ok(value) => observations.push(value),
            Err(error) => {
                result = Err(error);
                break;
            }
        }
    }
    let teardown = cluster.shutdown().await;
    let mut result = match result {
        Ok(()) => teardown.map(|()| observations),
        Err(error) => Err(error.with_teardown(teardown)),
    };
    let faults = match scheduler.fault_counts(&case.fault_choices) {
        Ok(counts) => counts,
        Err(error) => {
            if result.is_ok() {
                result = Err(error);
            }
            Vec::new()
        }
    };
    let mut case = case.clone();
    case.choices = scheduler.choices();
    let trace = scheduler.trace();
    let witness = super::witness::check(&trace);
    if let Err(error) = &witness
        && result.is_ok()
    {
        result = Err(error.clone());
    }
    Ok(Run {
        case,
        result,
        completions: cluster.completions.clone(),
        trace,
        faults,
        witness,
    })
}

/// Visit every leaf, depth first, until either explicit bound is exceeded.
pub(super) async fn exhaustive(case: &ReplayCase) -> Result<Exploration, HarnessError> {
    let bounds = case
        .schedule_bounds
        .ok_or_else(|| input("exhaustive schedules require explicit bounds"))?;
    if !case.choices.is_empty() {
        return Err(input(
            "exhaustive schedules require an empty input choice vector",
        ));
    }
    let mut next = case.clone();
    let mut exploration = Exploration {
        runs: Vec::new(),
        result: Ok(()),
    };
    loop {
        if exploration.runs.len() >= bounds.max_runs as usize {
            exploration.result = Err(incomplete("schedule run bound exhausted"));
            return Ok(exploration);
        }
        let run = match replay(&next).await {
            Ok(run) => run,
            Err(error) => {
                exploration.result = Err(error);
                return Ok(exploration);
            }
        };
        let widths: Vec<_> = run
            .trace
            .iter()
            .filter_map(|event| match event {
                Event::Decision { runnable, .. } if runnable.len() > 1 => Some(runnable.len()),
                _ => None,
            })
            .collect();
        let mut successor = run.case.choices.clone();
        // A prefix fixes its runnable sets; only the unexplored suffix can
        // change widths. Increment the last available alternative and discard
        // that suffix, whose missing choices will follow the zero-child path.
        // This visits each leaf once even when branches have different depths.
        let branch = successor
            .iter()
            .zip(&widths)
            .rposition(|(&choice, &width)| (choice as usize) + 1 < width);
        let failure = run.result.as_ref().err().cloned();
        exploration.runs.push(run);
        if let Some(error) = failure {
            exploration.result = Err(error);
            return Ok(exploration);
        }
        let Some(branch) = branch else {
            return Ok(exploration);
        };
        successor.truncate(branch + 1);
        successor[branch] += 1;
        next.choices = successor;
    }
}
