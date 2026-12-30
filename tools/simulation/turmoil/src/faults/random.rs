//! A schedule drawn from a seed, for an upgrade in which anything may go wrong.

use std::time::Duration;

use tokeira_storage::{CallFault, LeaseCall, PlannedFault};
use tokeira_types::ShardId;

use super::{Action, Fault, Trigger};

/// Half of the faults come this early, before and while the upgrade begins.
const FIRST_MINUTE: Duration = Duration::from_secs(60);
/// The other half come within this time after the first shard has moved.
const WHILE_MOVING: Duration = Duration::from_secs(120);
/// When the other half stop waiting for a shard to move: the faults before may
/// have taken every new node away.
const NO_MOVE_BY: Duration = Duration::from_secs(240);
/// How long after the last fault, or the end of one that lasts, all is well.
const CALM: Duration = Duration::from_secs(1);

/// The hosts that a random schedule may touch, and what begins the second half.
#[derive(Clone, Copy, Debug)]
pub struct Reach {
    /// The placement controllers.
    pub controllers: &'static [&'static str],
    /// The one that is still of the release before, if any. A fault that starts
    /// it again makes it one of the new release, and one does in any case.
    pub older_controller: Option<&'static str>,
    /// The nodes of the release before.
    pub old: &'static [&'static str],
    /// Whether those run this release's code and so make its store calls. The
    /// copy of a 0.9.1 node recovers nothing.
    pub old_ones_recover: bool,
    /// The nodes that take over from them.
    pub new: &'static [&'static str],
    /// How many shards there are.
    pub shards: u32,
    /// Text of the step that records that a shard has moved.
    pub moved: &'static str,
}

/// Draw five to twelve faults from `seed`, at times between the start of the run
/// and two minutes after the first shard has moved. A fault that lasts also
/// ends. A second later nothing goes wrong any more, and what the fleet needs is
/// started again: all of it, or only so much that it can work. An older
/// controller is replaced in the first four minutes.
///
/// One seed gives one schedule.
pub fn random(seed: u64, reach: Reach) -> Vec<Fault> {
    let mut draw = Draw::new(seed);
    let mut faults = Vec::new();
    for _ in 0..draw.within(5, 12) {
        let from = Moment::draw(&mut draw, reach.moved);
        add_one(&mut draw, &reach, &from, &mut faults);
    }
    if let Some(host) = reach.older_controller {
        let from = Moment {
            since: None,
            delay: draw.up_to(NO_MOVE_BY),
        };
        faults.push(from.fault(Action::Stop(host)));
        faults.push(from.after(draw.seconds(1, 30)).fault(Action::Bounce(host)));
    }
    let whole = draw.coin();
    faults.push(Fault::new(Trigger::Last(CALM), Action::Heal { whole }));
    faults
}

fn add_one(draw: &mut Draw, reach: &Reach, from: &Moment, faults: &mut Vec<Fault>) {
    let nodes = [reach.old, reach.new].concat();
    let hosts = [reach.controllers, &nodes].concat();
    let recovering = if reach.old_ones_recover {
        &nodes[..]
    } else {
        reach.new
    };
    let shard = ShardId(draw.below(reach.shards));
    match draw.below(12) {
        0 => {
            let host = draw.one_of(&hosts);
            faults.push(from.fault(Action::Silence(host)));
            faults.push(from.after(draw.seconds(2, 60)).fault(Action::Wake(host)));
        }
        1 => {
            let host = draw.one_of(&hosts);
            faults.push(from.fault(Action::Lose(host)));
            let back = from.after(draw.seconds(10, 60));
            faults.push(back.fault(Action::Replace(host)));
        }
        2 => {
            let host = draw.one_of(&hosts);
            faults.push(from.fault(Action::Crash(host)));
            faults.push(from.after(draw.seconds(0, 30)).fault(Action::Bounce(host)));
        }
        3 => {
            let host = draw.one_of(&hosts);
            faults.push(from.fault(Action::Stop(host)));
            // Nobody starts a node of the release before again in an upgrade.
            if !reach.old.contains(&host) {
                faults.push(from.after(draw.seconds(1, 60)).fault(Action::Bounce(host)));
            }
        }
        4 => {
            let host = draw.one_of(&nodes);
            faults.push(from.fault(Action::Drain(host)));
            if !reach.old.contains(&host) {
                let back = from.after(draw.seconds(30, 90));
                faults.push(back.fault(Action::Bounce(host)));
            }
        }
        sweep @ (5 | 6) => {
            let callers = if sweep == 5 {
                vec![draw.one_of(recovering)]
            } else {
                recovering.to_vec()
            };
            let ends = if draw.coin() {
                CallFault::Conflict
            } else {
                CallFault::Hang { applied: false }
            };
            let fault = PlannedFault::next(LeaseCall::ReadRecovery, ends)
                .for_shard(shard)
                .until_lifted();
            faults.push(from.fault(Action::Plan {
                hosts: callers,
                fault: fault.clone(),
            }));
            faults.push(from.after(draw.seconds(10, 90)).fault(Action::Lift(fault)));
        }
        7 => {
            let host = draw.one_of(&hosts);
            let call = draw.one_of(if reach.controllers.contains(&host) {
                &CONTROLLER_CALLS[..]
            } else if recovering.contains(&host) {
                &NODE_CALLS[..]
            } else {
                &[LeaseCall::Renew]
            });
            let fault = PlannedFault::next(call, draw.call_fault(call));
            faults.push(from.fault(Action::Plan {
                hosts: vec![host],
                fault,
            }));
        }
        8 => {
            let host = draw.one_of(&nodes);
            faults.push(from.fault(Action::SwitchController(host)));
        }
        9 => {
            let host = draw.one_of(reach.old);
            faults.push(from.fault(Action::OfferStray(host, shard)));
        }
        10 => {
            // Every recovery is slow. The controllers plan several times while one
            // lasts, and may not take its place for a free one.
            let late = CallFault::Late(draw.seconds(2, 8));
            let fault = PlannedFault::next(LeaseCall::ReadRecovery, late).until_lifted();
            faults.push(from.fault(Action::Plan {
                hosts: recovering.to_vec(),
                fault: fault.clone(),
            }));
            faults.push(from.after(draw.seconds(10, 90)).fault(Action::Lift(fault)));
        }
        _ => {
            let host = draw.one_of(&nodes);
            faults.push(from.fault(Action::StallRenewals(host)));
            let back = from.after(draw.seconds(5, 60));
            faults.push(back.fault(Action::ResumeRenewals(host)));
        }
    }
}

/// The store calls that a controller makes while shards move.
const CONTROLLER_CALLS: [LeaseCall; 7] = [
    LeaseCall::ReadUpgrade,
    LeaseCall::FinishUpgrade,
    LeaseCall::RecordSighting,
    LeaseCall::ClearFailures,
    LeaseCall::ForgetSightings,
    LeaseCall::ReadGeneration,
    LeaseCall::AdvanceGeneration,
];

/// The store calls with which a node of this release takes, keeps and gives back
/// a shard.
const NODE_CALLS: [LeaseCall; 5] = [
    LeaseCall::PrepareToTake,
    LeaseCall::Take,
    LeaseCall::Renew,
    LeaseCall::Release,
    LeaseCall::ReadRecovery,
];

/// When a drawn fault comes.
#[derive(Clone, Debug)]
struct Moment {
    /// The step that it counts from, or `None` for the start of the run.
    since: Option<&'static str>,
    delay: Duration,
}

impl Moment {
    fn draw(draw: &mut Draw, moved: &'static str) -> Self {
        if draw.coin() {
            Self {
                since: None,
                delay: draw.up_to(FIRST_MINUTE),
            }
        } else {
            Self {
                since: Some(moved),
                delay: draw.up_to(WHILE_MOVING),
            }
        }
    }

    fn after(&self, delay: Duration) -> Self {
        Self {
            since: self.since,
            delay: self.delay + delay,
        }
    }

    fn fault(&self, action: Action) -> Fault {
        let trigger = match self.since {
            None => Trigger::At(self.delay),
            Some(text) => Trigger::SeenOrAt {
                text,
                latest: NO_MOVE_BY,
                delay: self.delay,
            },
        };
        Fault::new(trigger, action)
    }
}

/// Numbers from a seed, by SplitMix64: a few lines, and the same on every
/// machine and with every version of every dependency.
pub(crate) struct Draw(u64);

impl Draw {
    pub(crate) fn new(seed: u64) -> Self {
        Self(seed)
    }

    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut mixed = self.0;
        mixed = (mixed ^ (mixed >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        mixed ^ (mixed >> 31)
    }

    /// A number below `limit`.
    pub(crate) fn below(&mut self, limit: u32) -> u32 {
        // The bias is far below one in a billion.
        u32::try_from(self.next() % u64::from(limit)).expect("the remainder is below a u32")
    }

    /// A number from `least` to `most`, both included.
    pub(crate) fn within(&mut self, least: u32, most: u32) -> u32 {
        least + self.below(most - least + 1)
    }

    pub(crate) fn coin(&mut self) -> bool {
        self.below(2) == 0
    }

    pub(crate) fn one_of<T: Copy>(&mut self, choices: &[T]) -> T {
        let count = u32::try_from(choices.len()).expect("a few choices fit in a u32");
        choices[self.below(count) as usize]
    }

    pub(crate) fn seconds(&mut self, least: u32, most: u32) -> Duration {
        self.up_to(Duration::from_secs(u64::from(most - least)))
            + Duration::from_secs(u64::from(least))
    }

    /// A time from zero to `limit`, to the millisecond.
    pub(crate) fn up_to(&mut self, limit: Duration) -> Duration {
        let limit = u32::try_from(limit.as_millis()).expect("a few minutes fit in a u32");
        Duration::from_millis(u64::from(self.within(0, limit)))
    }

    /// One of the ways in which `call` can fail.
    fn call_fault(&mut self, call: LeaseCall) -> CallFault {
        let late = self.up_to(Duration::from_secs(8));
        let fault = self.one_of(&[
            CallFault::Hang { applied: false },
            CallFault::Hang { applied: true },
            CallFault::LostAnswer,
            CallFault::Late(late),
            CallFault::Conflict,
        ]);
        // The store tells nobody that this one lost a race.
        if (call, fault) == (LeaseCall::ForgetSightings, CallFault::Conflict) {
            CallFault::LostAnswer
        } else {
            fault
        }
    }
}
