//! Named fault points on the durable write path, and the plan that kills at one.
//!
//! A [`FaultPlan`] names one [`FaultPoint`] and an `n`: the `n`th time the writer
//! reaches that point, it dies there. In a server the plan aborts the process,
//! the nearest thing to a kill. In a test it halts the store instead, dropping
//! every waiter unanswered, so the test can replay the same log into a fresh
//! store and compare.
//!
//! A plan comes from `TOKEIRA_FASTPATH_FAULT=<point>:<n>`, for example
//! `after-append:3`.

use std::{
    fmt,
    str::FromStr,
    sync::atomic::{AtomicU64, Ordering},
};

/// A point on the durable write path where a plan may kill.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum FaultPoint {
    /// The batch is built and numbered; nothing is written.
    BeforeAppend,
    /// The append has returned; the writer has not yet taken the batch as durable.
    AfterAppend,
    /// The batch is durable; nothing is applied to memory.
    AfterDurable,
    /// The batch is applied to memory; no waiter has been answered.
    AfterApply,
}

impl FaultPoint {
    /// Every point, in the order the writer reaches them.
    pub const ALL: [Self; 4] = [
        Self::BeforeAppend,
        Self::AfterAppend,
        Self::AfterDurable,
        Self::AfterApply,
    ];

    fn index(self) -> usize {
        match self {
            Self::BeforeAppend => 0,
            Self::AfterAppend => 1,
            Self::AfterDurable => 2,
            Self::AfterApply => 3,
        }
    }

    /// The point's name in a plan.
    pub fn name(self) -> &'static str {
        match self {
            Self::BeforeAppend => "before-append",
            Self::AfterAppend => "after-append",
            Self::AfterDurable => "after-durable",
            Self::AfterApply => "after-apply",
        }
    }
}

impl fmt::Display for FaultPoint {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }
}

/// What the writer does when the plan's point is reached for the `n`th time.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FaultAction {
    /// Abort the process.
    Abort,
    /// Halt the store: stop writing and applying, and answer no waiter.
    Halt,
}

/// At most one kill, at the `n`th arrival at one point.
#[derive(Debug)]
pub struct FaultPlan {
    target: Option<(FaultPoint, u64)>,
    action: FaultAction,
    arrivals: [AtomicU64; 4],
}

impl FaultPlan {
    /// A plan that never kills, though it still counts arrivals.
    pub fn none() -> Self {
        Self::new(None, FaultAction::Halt)
    }

    /// Kill at the `nth` (from 1) arrival at `point`.
    pub fn at(point: FaultPoint, nth: u64, action: FaultAction) -> Self {
        Self::new(Some((point, nth)), action)
    }

    fn new(target: Option<(FaultPoint, u64)>, action: FaultAction) -> Self {
        Self {
            target,
            action,
            arrivals: Default::default(),
        }
    }

    /// The plan `TOKEIRA_FASTPATH_FAULT` names, aborting the process; none when unset.
    pub fn from_env() -> Result<Self, FaultPlanError> {
        match std::env::var("TOKEIRA_FASTPATH_FAULT") {
            Ok(spec) => {
                let (point, nth) = parse(&spec)?;
                Ok(Self::at(point, nth, FaultAction::Abort))
            }
            Err(_) => Ok(Self::none()),
        }
    }

    /// Record an arrival at `point`, returning the action if this one is the kill.
    pub fn arrive(&self, point: FaultPoint) -> Option<FaultAction> {
        let n = self.arrivals[point.index()].fetch_add(1, Ordering::SeqCst) + 1;
        match self.target {
            Some((target, nth)) if target == point && n == nth => Some(self.action),
            _ => None,
        }
    }

    /// Arrivals at `point` so far.
    pub fn arrivals(&self, point: FaultPoint) -> u64 {
        self.arrivals[point.index()].load(Ordering::SeqCst)
    }
}

/// `TOKEIRA_FASTPATH_FAULT` is not `<point>:<n>` with a known point and `n` ≥ 1.
#[derive(Debug, thiserror::Error)]
#[error(
    "TOKEIRA_FASTPATH_FAULT={0:?} is not <point>:<n>, where <point> is before-append, \
     after-append, after-durable or after-apply and <n> is 1 or more"
)]
pub struct FaultPlanError(String);

fn parse(spec: &str) -> Result<(FaultPoint, u64), FaultPlanError> {
    let invalid = || FaultPlanError(spec.to_owned());
    let (point, nth) = spec.split_once(':').ok_or_else(invalid)?;
    let point = FaultPoint::from_str(point).map_err(|()| invalid())?;
    let nth: u64 = nth.parse().map_err(|_| invalid())?;
    if nth == 0 {
        return Err(invalid());
    }
    Ok((point, nth))
}

impl FromStr for FaultPoint {
    type Err = ();

    fn from_str(name: &str) -> Result<Self, Self::Err> {
        Self::ALL
            .into_iter()
            .find(|point| point.name() == name)
            .ok_or(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_plan_kills_once_at_the_nth_arrival() {
        let plan = FaultPlan::at(FaultPoint::AfterAppend, 2, FaultAction::Halt);
        assert_eq!(plan.arrive(FaultPoint::BeforeAppend), None);
        assert_eq!(plan.arrive(FaultPoint::AfterAppend), None);
        assert_eq!(
            plan.arrive(FaultPoint::AfterAppend),
            Some(FaultAction::Halt)
        );
        assert_eq!(plan.arrive(FaultPoint::AfterAppend), None);
    }

    #[test]
    fn plans_parse_by_point_name() {
        for point in FaultPoint::ALL {
            assert_eq!(parse(&format!("{point}:3")).unwrap(), (point, 3));
        }
        assert!(parse("after-append:0").is_err());
        assert!(parse("after-append").is_err());
        assert!(parse("sideways:1").is_err());
    }
}
