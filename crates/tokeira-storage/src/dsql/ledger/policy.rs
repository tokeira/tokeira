//! The ledger's policy: every decision the ledger makes, as pure functions of
//! the time and a node's view of the ledger's items.
//!
//! [`rate`] decides when a node may open a connection: the pace, the
//! priorities, the stepped burst, the pause and the probe, and the learned
//! level. [`count`] decides how many each node may hold: the limit in use,
//! the ceiling, the allocations, the refresh decisions, and the lapse.
//! [`LocalLedger`] is the rate half run over a process-local item, which a
//! node books from while the ledger's store is out of reach.
//!
//! Nothing here reads a clock or a store. `Ledger` applies these decisions to
//! a store; the property tests apply them to items held in the test.

pub(crate) mod count;
pub(crate) mod rate;

use self::rate::{
    AdmissionPlan, NodeId, Priority, ProbeOutcome, ProbeResult, RateField, RateItem, Refusal,
    Request, plan_admission, plan_probe_result, plan_refusal,
};

/// The process-local ledger a node books from while the store is out of
/// reach.
///
/// It runs the same rate policy over an item held in the process, at the
/// node's share of the fleet's learned pace: the rate and burst divided by
/// the live nodes in its last view. It opens connections only within the
/// node's last allocation, so the fleet's count stays exact. It pauses and
/// probes after a refusal as the fleet would. It counts what it books, so the
/// fleet's rate item can be charged for them once the store answers.
///
/// It lasts as long as the outage. The store may answer the reads and fail
/// only some writes, and a new one after each read would give the node a full
/// bucket every time and forget the refusals it got: see [`Self::keep_up`].
///
/// A node that has never read the fleet has no share to keep to and builds
/// none: it opens nothing until the store answers.
#[derive(Clone, Debug)]
pub(crate) struct LocalLedger {
    item: RateItem,
    share: u32,
    booked: u32,
    /// How many of `booked` the fleet's rate item has been charged for.
    charged: u32,
    /// The node's place in each priority's line on the local item.
    places: [Option<i64>; 3],
}

/// What the local ledger answers a request with.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum LocalAdmission {
    /// The connect may run at `scheduled_us`. When it is the probe, its
    /// result is due by `probe_until_us`.
    Granted {
        scheduled_us: i64,
        probe_until_us: Option<i64>,
    },
    /// Nothing can be booked now, for the reason `hold` gives; ask again at
    /// `until_us`.
    Wait { until_us: i64, hold: rate::Hold },
    /// The node holds its whole last allocation.
    Full,
}

impl LocalLedger {
    /// A local ledger from the node's last view of the rate item and the live
    /// nodes it saw. It keeps the fleet's level and any pause under way; its own
    /// bucket starts full at the node's share.
    pub(crate) fn new(seen: &RateItem, nodes: u32) -> Self {
        let mut local = Self {
            item: RateItem::default(),
            share: 1,
            booked: 0,
            charged: 0,
            places: [None; 3],
        };
        local.keep_up(seen, nodes);
        local
    }

    /// Take over a later read of the fleet's rate item and nodes, while other
    /// calls still fail: a pause that another node began, and a higher level. The
    /// node's own refusals stay, as does what it has spent of its bucket.
    pub(crate) fn keep_up(&mut self, seen: &RateItem, nodes: u32) {
        self.share = nodes.max(1);
        for field in [
            RateField::Level,
            RateField::LevelAt,
            RateField::LastRateRefusal,
        ] {
            let latest = seen.get(field).max(self.item.get(field));
            self.item.set(field, latest);
        }
        // While no node writes the fleet's item, a pause stays on it for good.
        // One that ended before this node last opened a connection is over for
        // it: taken again, it would cost a probe and an empty bucket each time.
        let over = self
            .item
            .get(RateField::PauseUntil)
            .max(self.item.get(RateField::LastAdmit));
        if seen.get(RateField::PauseUntil) > over {
            for field in [RateField::PauseUntil, RateField::Pauses] {
                self.item.set(field, seen.get(field));
            }
        }
    }

    /// Book one connection for a node that holds `held` of its `allocation`.
    pub(crate) fn admit(
        &mut self,
        priority: Priority,
        node: NodeId,
        now_us: i64,
        held: u32,
        allocation: u32,
    ) -> LocalAdmission {
        if held >= allocation {
            return LocalAdmission::Full;
        }
        // The item is the node's own, so its view is never stale and every
        // planned update applies. Its lines hold only this node's places, one
        // per priority, so a place is always the front: a join is followed by
        // a booking or a wait, and the loop ends within two plans.
        let place = &mut self.places[priority.index()];
        loop {
            let request = Request {
                priority,
                node,
                now_us,
                share: self.share,
                place: *place,
            };
            match plan_admission(&self.item, request) {
                AdmissionPlan::Wait { until_us, hold } => {
                    return LocalAdmission::Wait { until_us, hold };
                }
                AdmissionPlan::Book(booking) => {
                    let applied = booking.update.apply(&mut self.item);
                    debug_assert!(applied, "a local booking applies to the local item");
                    *place = None;
                    self.booked += 1;
                    return LocalAdmission::Granted {
                        scheduled_us: booking.scheduled_us(&self.item),
                        probe_until_us: None,
                    };
                }
                AdmissionPlan::Probe { update, until_us } => {
                    let applied = update.apply(&mut self.item);
                    debug_assert!(applied, "a local probe applies to the local item");
                    self.booked += 1;
                    return LocalAdmission::Granted {
                        scheduled_us: now_us,
                        probe_until_us: Some(until_us),
                    };
                }
                AdmissionPlan::Join(update) => {
                    let applied = update.apply(&mut self.item);
                    debug_assert!(applied, "a local join applies to the local item");
                    *place = Some(self.item.get(RateField::LineEnd(priority)));
                }
                AdmissionPlan::Skip(update) => {
                    let applied = update.apply(&mut self.item);
                    debug_assert!(applied, "a local skip applies to the local item");
                }
            }
        }
    }

    /// Record a refusal DSQL gave a connect that was not the probe.
    pub(crate) fn refused(&mut self, refusal: Refusal, now_us: i64) {
        if let Some(update) = plan_refusal(&self.item, refusal, now_us) {
            update.apply(&mut self.item);
        }
    }

    /// Record how the local probe ended.
    pub(crate) fn probe_result(
        &mut self,
        node: NodeId,
        probe_until_us: i64,
        outcome: ProbeOutcome,
        now_us: i64,
    ) {
        let probe = ProbeResult {
            node,
            until_us: probe_until_us,
            outcome,
            share: self.share,
        };
        plan_probe_result(&self.item, probe, now_us).apply(&mut self.item);
    }

    /// Connections booked while out of reach and not yet charged to the
    /// fleet's rate item. Every booking counts, refused connects included: DSQL
    /// may have spent a token on each, so charging them all errs on the side of
    /// the fleet's rate.
    pub(crate) fn uncharged(&self) -> u32 {
        self.booked - self.charged
    }

    /// Record that the fleet's rate item was charged for `count` of
    /// [`Self::uncharged`].
    pub(crate) fn charge(&mut self, count: u32) {
        self.charged += count;
    }

    /// The connections that the fleet's rate item was charged for since the
    /// outage began.
    pub(crate) fn charged(&self) -> u32 {
        self.charged
    }

    /// One connection's cost at the node's share of the pace, for when the
    /// node may next ask.
    pub(crate) fn interval_us(&self) -> i64 {
        rate::Pace::of(&self.item, self.share).interval_us
    }

    /// The item the process-local ledger keeps.
    #[cfg(test)]
    pub(crate) fn item(&self) -> &RateItem {
        &self.item
    }
}
