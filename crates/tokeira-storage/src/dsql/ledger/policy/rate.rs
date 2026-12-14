//! The rate half of the ledger's policy: when a node may open a connection.
//!
//! DSQL admits 100 new connections a second per cluster with a burst of
//! 1,000, and refuses the rest with SQLSTATE `53400`. The whole fleet shares
//! one rate item per endpoint, `dsql_connect_gcra#{endpoint}`, and every node
//! books each new connection from it. The item is the generic cell rate
//! algorithm's arrival time, `tat_us`, which older nodes also pace from, plus
//! the state that makes the pace adaptive:
//!
//! - **A learned level.** Level 0 paces at nine tenths of DSQL's rate and
//!   burst, 90 a second and 900, leaving a tenth for connections the ledger
//!   never books. Each `53400` raises the level by one, at most once a second
//!   so that one storm counts once, and each level halves the rate and the
//!   burst down to a floor of one a second and 10. After `LEVEL_RECOVERY`
//!   with no `53400` the level falls by one.
//! - **Priorities.** A booking may run ahead of payment by a fraction of the
//!   burst that is open now: a caller's need (`Needed`) all of it, a refill
//!   nine tenths, a rotation half. When the burst is spent, only needs book
//!   ahead, by up to a second.
//! - **A stepped burst.** After a quiet second, or when there is no item, the
//!   open burst is `FIRST_STEP` connections. It doubles each time a whole step
//!   has been admitted and has stood for `STEP_SETTLE` without a refusal, up
//!   to the learned burst. DSQL's own bucket may already be spent by clients
//!   the ledger never saw, and a burst opened all at once would meet a wall of
//!   refusals. The settle time is what lets a step's refusals arrive before
//!   the next step opens: bookings run up to a second ahead, so without it
//!   every step would open within one instant. A step is opened to whichever
//!   nodes ask first; what bounds any one node's share of it is its
//!   allocation in the count half.
//! - **A pause and one probe.** A refusal from any node pauses every node's
//!   new connections. Refusals within a pause change nothing, so nothing
//!   shortens one and a storm's stragglers do not each write the item. When
//!   the pause ends, the next node that asks takes the probe; while it is in
//!   flight no one else books. A probe that connects empties the bucket and ends the
//!   pause. One that is refused doubles the next pause, up to 30 s. One that
//!   times out, or fails before DSQL answers, passes to the next node that
//!   asks without doubling, and a node that dies holding the probe loses it
//!   after `PROBE_TIMEOUT`.
//! - **A line per priority.** While a priority's line is not empty, only its
//!   front may book, so nodes waiting at one priority take turns whatever
//!   order the store applies their writes in. A node that cannot book takes
//!   a place at the end, and books once its place is the front and its slot
//!   is within its lead. A front that stops asking keeps its place until it
//!   lapses: its deadline has passed and, at the step and level the item
//!   holds, its slot has stood within its lead for `FRONT_GRACE` since they
//!   took effect. Any node behind may then skip it. Every node in a line,
//!   the front included, asks again within half of `FRONT_GRACE`, so a front
//!   is never skipped while it keeps asking. A probe that connects starts
//!   every line afresh.
//!
//! Every function here is pure: it reads a node's last view of the item and
//! the time, and returns the conditional update that would make the change.
//! A view may be stale; a stale view costs one failed condition, which
//! returns the item as stored, and never a wrong admission, because every
//! update checks exactly the attributes its decision read. A wait checks
//! nothing, and staleness can lengthen one as well as shorten it (a view
//! whose last admission is old reads as a quiet second, and its smaller
//! burst as spent), so a node waits only on a view it has just read.
//!
//! The busy admission adds to the arrival time rather than setting it, and
//! checks nothing that a concurrent admission changes except the arrival
//! time's window, so concurrent admissions from any number of nodes each
//! apply first time: DynamoDB serializes them on the item. A booking from an
//! empty line also checks that the line is still empty, which only a join
//! changes, and a booking from the front is the only one its line allows.

use rand::Rng;

use super::super::item::{Check, Effect, Field, Item, Update};

/// One second, in the microseconds every ledger time is kept in.
pub(crate) const SECOND_US: i64 = 1_000_000;

/// DSQL's connection rate per cluster, from its published quotas.
pub(crate) const PUBLISHED_RATE: f64 = 100.0;
/// DSQL's connection burst per cluster, from its published quotas.
pub(crate) const PUBLISHED_BURST: u32 = 1_000;
/// The fleet paces at nine tenths of DSQL's rate and burst at level 0, and
/// holds nine tenths of its connection limit at most. The tenth left over is
/// the reserve for connections the ledger never books: operators' clients,
/// older nodes during a rolling upgrade, and any client of the cluster that
/// is not Tokeira.
pub(crate) const BUDGET_TENTHS: u32 = 9;
/// The slowest the learned rate falls to.
pub(crate) const FLOOR_RATE: f64 = 1.0;
/// The smallest the learned burst falls to.
pub(crate) const FLOOR_BURST: u32 = 10;
/// The level at which the learned rate and burst reach their floors; no
/// higher level slows them further.
pub(crate) const LEVEL_MAX: u32 = 7;
/// A `53400` raises the level only if the last came at least this long ago,
/// so the refusals of one storm, which arrive together, count once.
pub(crate) const LEVEL_RAISE_SPACING_US: i64 = SECOND_US;
/// The level falls by one after this long with no `53400`.
pub(crate) const LEVEL_RECOVERY_US: i64 = 60 * SECOND_US;
/// The first pause after a refusal.
pub(crate) const PAUSE_FIRST_US: i64 = SECOND_US;
/// The longest pause; refused probes double the pause up to it.
pub(crate) const PAUSE_LONGEST_US: i64 = 30 * SECOND_US;
/// Refused probes in a row beyond which the pause no longer doubles.
const PAUSES_MAX: u32 = 5;
/// The longest a probe's connect may hold every node's new connections. A
/// connect takes well under a second even from outside the cluster's Region.
pub(crate) const PROBE_TIMEOUT_US: i64 = 5 * SECOND_US;
/// A second with no admission resets the open burst to its first step.
pub(crate) const QUIET_US: i64 = SECOND_US;
/// The open burst's first step.
pub(crate) const FIRST_STEP: u32 = 10;
/// How long a whole step stands before the next opens.
pub(crate) const STEP_SETTLE_US: i64 = SECOND_US;
/// How far ahead a caller's need may book: `CHECKOUT_WAIT`, the longest a
/// caller waits for a connection anyway.
pub(crate) const NEEDED_LEAD_US: i64 = SECOND_US;
/// How far ahead a refill or a rotation may book: short, so callers' needs
/// are never queued behind them.
pub(crate) const OTHER_LEAD_US: i64 = 100_000;
/// Conditional updates one admission may spend before it gives up. Two
/// suffice unless other nodes keep changing the item's branch in between;
/// the bound keeps the rate item's writes a second under DynamoDB's
/// per-item limit even at the learned rate.
pub(crate) const ADMISSION_ATTEMPTS: u32 = 4;
/// The rate item expires after an idle hour. A missing item reads as level 0,
/// no pause and a quiet second, which is what an idle hour is.
pub(crate) const ITEM_TTL_SECONDS: i64 = 3_600;
/// How long the front of a line keeps its place once its slot has come
/// within its lead, before a node behind may skip it. It must be longer than
/// a front that keeps asking takes to ask after it becomes the front: its
/// timer, a store round trip and the difference between the nodes' clocks
/// (`spec/tla/52_connection_line.tla` keeps the counterexample when it is
/// not). At a second, a stopped front holds its line up about as long as a
/// caller waits for a connection.
pub(crate) const FRONT_GRACE_US: i64 = SECOND_US;
/// The least time one place in a line takes to book: about one store round
/// trip. A node behind the front asks again no sooner than this for each
/// place ahead of it. Many slots can lie within a priority's lead at once,
/// a second's worth for `Needed`, and the places ahead then book as fast as
/// their fronts reach the store rather than one interval apart.
pub(crate) const PLACE_TIME_US: i64 = 5_000;

/// The rate item's attributes. `Arrival` and `Expiry` keep the names older
/// nodes use, so old and new nodes share one arrival time.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) enum RateField {
    /// `tat_us`: the time by which every booking so far is paid for.
    Arrival,
    /// `ttl_epoch`: when DynamoDB may expire the item, in seconds.
    Expiry,
    /// `level`: the learned rate's level.
    Level,
    /// `level_at_us`: when the level last changed.
    LevelAt,
    /// `step`: the open burst's step.
    Step,
    /// `step_admitted`: admissions in the current step.
    StepAdmitted,
    /// `step_at_us`: when the current step opened.
    StepAt,
    /// `last_admit_us`: the latest admission, for the quiet-second rule.
    LastAdmit,
    /// `pause_until_us`: the end of the current pause; 0 when none.
    PauseUntil,
    /// `pause_n`: refused probes in a row.
    Pauses,
    /// `probe_node`: the node holding the probe; 0 when none.
    ProbeNode,
    /// `probe_until_us`: when the probe in flight passes to another node.
    ProbeUntil,
    /// `last_53400_us`: the latest rate refusal.
    LastRateRefusal,
    /// `{p}_line_end`: the places handed out in the priority's line.
    LineEnd(Priority),
    /// `{p}_line_done`: the places in the priority's line that booked, were
    /// skipped, or were emptied by a probe that connected.
    LineDone(Priority),
    /// `{p}_front_until_us`: the front's deadline in the priority's line.
    FrontUntil(Priority),
}

impl Field for RateField {
    const ALL: &'static [Self] = &[
        Self::Arrival,
        Self::Expiry,
        Self::Level,
        Self::LevelAt,
        Self::Step,
        Self::StepAdmitted,
        Self::StepAt,
        Self::LastAdmit,
        Self::PauseUntil,
        Self::Pauses,
        Self::ProbeNode,
        Self::ProbeUntil,
        Self::LastRateRefusal,
        Self::LineEnd(Priority::Needed),
        Self::LineEnd(Priority::Refill),
        Self::LineEnd(Priority::Rotation),
        Self::LineDone(Priority::Needed),
        Self::LineDone(Priority::Refill),
        Self::LineDone(Priority::Rotation),
        Self::FrontUntil(Priority::Needed),
        Self::FrontUntil(Priority::Refill),
        Self::FrontUntil(Priority::Rotation),
    ];

    fn attribute(self) -> &'static str {
        match self {
            Self::Arrival => "tat_us",
            Self::Expiry => "ttl_epoch",
            Self::Level => "level",
            Self::LevelAt => "level_at_us",
            Self::Step => "step",
            Self::StepAdmitted => "step_admitted",
            Self::StepAt => "step_at_us",
            Self::LastAdmit => "last_admit_us",
            Self::PauseUntil => "pause_until_us",
            Self::Pauses => "pause_n",
            Self::ProbeNode => "probe_node",
            Self::ProbeUntil => "probe_until_us",
            Self::LastRateRefusal => "last_53400_us",
            Self::LineEnd(Priority::Needed) => "needed_line_end",
            Self::LineEnd(Priority::Refill) => "refill_line_end",
            Self::LineEnd(Priority::Rotation) => "rotation_line_end",
            Self::LineDone(Priority::Needed) => "needed_line_done",
            Self::LineDone(Priority::Refill) => "refill_line_done",
            Self::LineDone(Priority::Rotation) => "rotation_line_done",
            Self::FrontUntil(Priority::Needed) => "needed_front_until_us",
            Self::FrontUntil(Priority::Refill) => "refill_front_until_us",
            Self::FrontUntil(Priority::Rotation) => "rotation_front_until_us",
        }
    }

    fn missing(self) -> i64 {
        match self {
            // Long ago: an idle bucket, a quiet second, no recent refusal, a
            // front's deadline passed.
            Self::Arrival
            | Self::LevelAt
            | Self::StepAt
            | Self::LastAdmit
            | Self::LastRateRefusal
            | Self::FrontUntil(_) => i64::MIN,
            // No places handed out, so every line is empty.
            Self::Expiry
            | Self::Level
            | Self::Step
            | Self::StepAdmitted
            | Self::PauseUntil
            | Self::Pauses
            | Self::ProbeNode
            | Self::ProbeUntil
            | Self::LineEnd(_)
            | Self::LineDone(_) => 0,
        }
    }
}

/// The rate item.
pub(crate) type RateItem = Item<RateField>;

/// Why a node asks for a connection.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) enum Priority {
    /// A caller is waiting, or the node holds fewer than its starting
    /// connections.
    Needed,
    /// The node is filling towards its allocation.
    Refill,
    /// The node is replacing an old connection.
    Rotation,
}

impl Priority {
    #[cfg(test)]
    pub(crate) const ALL: [Self; 3] = [Self::Needed, Self::Refill, Self::Rotation];

    /// The priority's position in arrays kept one per priority.
    pub(crate) fn index(self) -> usize {
        match self {
            Self::Needed => 0,
            Self::Refill => 1,
            Self::Rotation => 2,
        }
    }

    /// Tenths of the open burst this priority leaves to the ones above it.
    fn headroom_tenths(self) -> u64 {
        match self {
            Self::Needed => 0,
            Self::Refill => 1,
            Self::Rotation => 5,
        }
    }

    /// How far ahead of now a booking at this priority may be scheduled.
    pub(crate) fn lead_us(self) -> i64 {
        match self {
            Self::Needed => NEEDED_LEAD_US,
            Self::Refill | Self::Rotation => OTHER_LEAD_US,
        }
    }

    /// The metrics label.
    pub(crate) fn label(self) -> &'static str {
        match self {
            Self::Needed => "needed",
            Self::Refill => "refill",
            Self::Rotation => "rotation",
        }
    }
}

/// A refusal DSQL gave a connect. Only these two start or extend a pause: a
/// DNS failure, a transport error or a timeout never reached DSQL's limits.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) enum Refusal {
    /// SQLSTATE `53400`: past the cluster's connection rate.
    Rate,
    /// SQLSTATE `53300`: at the cluster's connection limit.
    Count,
}

impl Refusal {
    pub(crate) fn sqlstate(self) -> &'static str {
        match self {
            Self::Rate => "53400",
            Self::Count => "53300",
        }
    }
}

/// How a probe's connect ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ProbeOutcome {
    Connected,
    Refused(Refusal),
    /// It timed out, or failed before DSQL answered.
    Unanswered,
}

/// The end of one probe: the node that took it, the deadline it was taken
/// with, how it ended, and the share of the pace the item is booked at (1
/// for the fleet's item).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct ProbeResult {
    pub(crate) node: NodeId,
    pub(crate) until_us: i64,
    pub(crate) outcome: ProbeOutcome,
    pub(crate) share: u32,
}

/// A node's identity in the ledger, random per process and never zero.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) struct NodeId(i64);

impl NodeId {
    /// A fresh identity. Positive, so zero can mean "no node" in the item.
    pub(crate) fn random() -> Self {
        Self(rand::thread_rng().gen_range(1..i64::MAX))
    }

    /// The identity stored as `raw`, if it is one.
    pub(crate) fn from_raw(raw: i64) -> Option<Self> {
        (raw > 0).then_some(Self(raw))
    }

    pub(crate) fn raw(self) -> i64 {
        self.0
    }
}

/// A rate and burst of new connections, and the interval one connection
/// costs.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) struct Pace {
    pub(crate) rate: f64,
    pub(crate) burst: u32,
    /// One connection's cost, in whole microseconds so DynamoDB numbers stay
    /// integral. At 90 a second it is 11,111 µs.
    pub(crate) interval_us: i64,
}

impl Pace {
    fn new(rate: f64, burst: u32) -> Self {
        Self {
            rate,
            burst,
            interval_us: (1_000_000.0 / rate.max(f64::MIN_POSITIVE))
                .round()
                .clamp(1.0, i64::MAX as f64) as i64,
        }
    }

    /// The fleet's learned pace at `level`.
    pub(crate) fn learned(level: u32) -> Self {
        let level = level.min(LEVEL_MAX);
        let start_rate = PUBLISHED_RATE * f64::from(BUDGET_TENTHS) / 10.0;
        let start_burst = PUBLISHED_BURST * BUDGET_TENTHS / 10;
        Self::new(
            (start_rate / f64::from(1_u32 << level)).max(FLOOR_RATE),
            (start_burst >> level).max(FLOOR_BURST),
        )
    }

    /// One node's share of the pace when `parts` nodes share it: the rate
    /// divided, and the burst divided but never below one connection.
    pub(crate) fn share(self, parts: u32) -> Self {
        let parts = parts.max(1);
        Self::new(self.rate / f64::from(parts), (self.burst / parts).max(1))
    }

    /// The pace a node books at: the fleet's at the item's level, or its share
    /// of it when it books from a process-local item while out of reach.
    pub(crate) fn of(item: &RateItem, share: u32) -> Self {
        Self::learned(level_of(item)).share(share)
    }
}

/// The item's level, within the range that means something.
pub(crate) fn level_of(item: &RateItem) -> u32 {
    item.get(RateField::Level).clamp(0, i64::from(LEVEL_MAX)) as u32
}

/// The size of step `step`, which is also the open burst it allows.
pub(crate) fn step_size(step: u32) -> u64 {
    u64::from(FIRST_STEP) << step.min(32)
}

/// The burst open at `step` under a learned burst of `burst`.
pub(crate) fn open_burst(step: u32, burst: u32) -> u32 {
    step_size(step).min(u64::from(burst)) as u32
}

/// How far ahead of payment a booking at `priority` may run, when `open_burst`
/// connections are open and each costs `interval_us`. A booking within it
/// leaves at least its priority's headroom of the open burst.
pub(crate) fn tolerance_us(priority: Priority, open_burst: u32, interval_us: i64) -> i64 {
    let usable = u64::from(open_burst) * (10 - priority.headroom_tenths()) / 10;
    i64::try_from(usable.saturating_sub(1))
        .unwrap_or(i64::MAX)
        .saturating_mul(interval_us)
}

/// How long the pause after `pauses` refused probes in a row lasts.
pub(crate) fn pause_length_us(pauses: u32) -> i64 {
    PAUSE_FIRST_US
        .saturating_mul(1_i64 << pauses.min(PAUSES_MAX))
        .min(PAUSE_LONGEST_US)
}

/// The end of the pause under way at `now_us`, if one is.
pub(crate) fn paused_until(item: &RateItem, now_us: i64) -> Option<i64> {
    let until = item.get(RateField::PauseUntil);
    (until != 0 && now_us < until).then_some(until)
}

/// Every write to the rate item renews its expiry.
fn stamped(update: Update<RateField>, now_us: i64) -> Update<RateField> {
    update.effect(Effect::Set(
        RateField::Expiry,
        now_us.div_euclid(SECOND_US) + ITEM_TTL_SECONDS,
    ))
}

/// One priority's line, as the rate item holds it. Places are numbered from 1
/// in the order nodes took them, and `done` counts the places that booked,
/// were skipped or were emptied, all in order, so the front is the place
/// after it. Two counters keep the line to two attributes whatever its
/// length, and each change to it is one addition.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Line {
    pub(crate) end: i64,
    pub(crate) done: i64,
    front_until_us: i64,
}

impl Line {
    pub(crate) fn of(item: &RateItem, priority: Priority) -> Self {
        Self {
            end: item.get(RateField::LineEnd(priority)),
            done: item.get(RateField::LineDone(priority)),
            front_until_us: item.get(RateField::FrontUntil(priority)),
        }
    }

    pub(crate) fn is_empty(self) -> bool {
        self.done >= self.end
    }

    /// The place allowed to book next.
    pub(crate) fn front(self) -> i64 {
        self.done + 1
    }

    /// Whether `place` is still waiting in the line: not yet booked,
    /// skipped or emptied.
    pub(crate) fn holds(self, place: i64) -> bool {
        self.done < place && place <= self.end
    }

    /// When the front lapses, given the slot as it now stands under a pace
    /// in force since `paced_since_us`. Both conditions are needed. The
    /// deadline alone would skip a front whose slot bookings at a higher
    /// priority pushed back. The slot alone would skip the front a skip has
    /// just made: its slot may already have stood within reach for longer
    /// than `FRONT_GRACE`.
    ///
    /// The slot counts as within reach only since the pace it is taken at
    /// came into force. A burst step that opens, or a level that falls back,
    /// moves the slot earlier for every node at once, and by the new pace it
    /// can read as within reach for seconds; a front that kept asking could
    /// not have booked by it before.
    fn lapses_at_us(self, slot_us: i64, lead_us: i64, paced_since_us: i64) -> i64 {
        self.front_until_us.max(
            slot_us
                .saturating_sub(lead_us)
                .max(paced_since_us)
                .saturating_add(FRONT_GRACE_US),
        )
    }
}

/// The deadline a booking or a skip sets for the next front: the moment its
/// slot comes within the priority's lead, or now if that is later, plus
/// `FRONT_GRACE`.
fn front_deadline_us(slot_us: i64, lead_us: i64, now_us: i64) -> i64 {
    slot_us
        .saturating_sub(lead_us)
        .max(now_us)
        .saturating_add(FRONT_GRACE_US)
}

/// What a node asking for one connection does next.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum AdmissionPlan {
    /// Nothing can be booked within the priority's lead; ask again at
    /// `until_us`.
    Wait { until_us: i64, hold: Hold },
    /// Book through the update; if it applies, the booking reads the result.
    Book(Booking),
    /// Take the probe through the update. Its connect must end by `until_us`.
    Probe {
        update: Update<RateField>,
        until_us: i64,
    },
    /// Take a place at the end of the priority's line through the update,
    /// then plan again. The place is the line's end count in the item the
    /// update leaves.
    Join(Update<RateField>),
    /// Skip the lapsed front of the priority's line through the update, then
    /// plan again.
    Skip(Update<RateField>),
}

/// Why nothing could be booked.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Hold {
    /// A pause is under way.
    Paused,
    /// Another node's probe is in flight.
    Probing,
    /// The open burst is spent past the priority's lead.
    Spent,
    /// The node holds a place behind the front of the priority's line.
    Behind,
}

/// A booking about to be made.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Booking {
    pub(crate) update: Update<RateField>,
    /// The burst open for this booking.
    pub(crate) open_burst: u32,
    pub(crate) interval_us: i64,
    now_us: i64,
    busy: bool,
    tolerance_us: i64,
}

impl Booking {
    /// When the booked connection may be opened, given the item the update
    /// left: as soon as the arrival time it consumed, less the priority's
    /// tolerance, has come.
    pub(crate) fn scheduled_us(&self, after: &RateItem) -> i64 {
        if self.busy {
            let consumed = after.get(RateField::Arrival) - self.interval_us;
            (consumed - self.tolerance_us).max(self.now_us)
        } else {
            self.now_us
        }
    }
}

/// What one node asks for: a connection at a priority, at a time, booking at
/// the fleet's pace (`share` 1) or at a share of it, with the place it last
/// took in the priority's line, if any.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Request {
    pub(crate) priority: Priority,
    pub(crate) node: NodeId,
    pub(crate) now_us: i64,
    pub(crate) share: u32,
    pub(crate) place: Option<i64>,
}

/// Plan one admission from a node's view of the rate item.
pub(crate) fn plan_admission(seen: &RateItem, request: Request) -> AdmissionPlan {
    let now = request.now_us;
    let pause_until = seen.get(RateField::PauseUntil);
    if pause_until != 0 {
        if now < pause_until {
            return AdmissionPlan::Wait {
                until_us: pause_until,
                hold: Hold::Paused,
            };
        }
        let probe_until = seen.get(RateField::ProbeUntil);
        if probe_until > now {
            return AdmissionPlan::Wait {
                until_us: probe_until,
                hold: Hold::Probing,
            };
        }
        // The pause has ended and no probe is in flight, or the one that was
        // has passed its deadline: this connect is the probe. Checking both
        // times means exactly one of the nodes asking now takes it.
        let until = now + PROBE_TIMEOUT_US;
        let update = Update::new()
            .check(Check::Equals(RateField::PauseUntil, pause_until))
            .check(Check::Equals(RateField::ProbeUntil, probe_until))
            .effect(Effect::Set(RateField::ProbeNode, request.node.raw()))
            .effect(Effect::Set(RateField::ProbeUntil, until));
        return AdmissionPlan::Probe {
            update: stamped(update, now),
            until_us: until,
        };
    }

    let pace = Pace::of(seen, request.share);
    let mut update = Update::new()
        .check(Check::Equals(RateField::PauseUntil, 0))
        .check(Check::Equals(RateField::Level, seen.get(RateField::Level)))
        .effect(Effect::Set(RateField::LastAdmit, now));
    let step;
    // The step a node behind judges the front by, and when the pace it gives
    // came into force (see `Line::lapses_at_us`). It is the step the item
    // holds, not one this admission would open: only a booking opens a step,
    // and while the front has stopped asking nothing at its priority books,
    // so a step judged as opening now would hold the front's lapse off for
    // as long as the line waited. A quiet second judges by the first step,
    // the smallest burst and so the latest slot, which the front reads too.
    let judged_step;
    let paced_since;
    let level_at = seen.get(RateField::LevelAt);
    // An admission at or after `recent` came within the last second; one
    // before it leaves a whole second with none, which is quiet.
    let recent = now.saturating_sub(QUIET_US).saturating_add(1);
    if seen.get(RateField::LastAdmit) < recent {
        // A quiet second: whatever step the item holds, DSQL's own bucket
        // may have been spent meanwhile by clients the ledger never saw.
        step = 0;
        judged_step = 0;
        paced_since = level_at;
        update = update
            .check(Check::Below(RateField::LastAdmit, recent))
            .effect(Effect::Set(RateField::Step, 0))
            .effect(Effect::Set(RateField::StepAdmitted, 1))
            .effect(Effect::Set(RateField::StepAt, now));
    } else {
        let current = seen.get(RateField::Step).clamp(0, 32) as u32;
        let admitted = seen.get(RateField::StepAdmitted);
        let opened_at = seen.get(RateField::StepAt);
        judged_step = current;
        paced_since = opened_at.max(level_at);
        update = update
            .check(Check::AtLeast(RateField::LastAdmit, recent))
            .check(Check::Equals(RateField::Step, i64::from(current)));
        let whole = i64::try_from(step_size(current)).unwrap_or(i64::MAX);
        let settled = opened_at <= now.saturating_sub(STEP_SETTLE_US);
        if admitted >= whole && settled && open_burst(current, pace.burst) < pace.burst {
            // The step was admitted whole and has stood long enough for its
            // refusals to have arrived, and none did (a refusal resets the
            // step). Checking when the step opened means one admission
            // advances it, however many nodes see it complete.
            step = current + 1;
            update = update
                .check(Check::AtLeast(RateField::StepAdmitted, whole))
                .check(Check::Equals(RateField::StepAt, opened_at))
                .effect(Effect::Set(RateField::Step, i64::from(step)))
                .effect(Effect::Set(RateField::StepAdmitted, 1))
                .effect(Effect::Set(RateField::StepAt, now));
        } else {
            step = current;
            update = update.effect(Effect::Add(RateField::StepAdmitted, 1));
        }
    }

    let priority = request.priority;
    let burst = open_burst(step, pace.burst);
    let tolerance = tolerance_us(priority, burst, pace.interval_us);
    let lead = priority.lead_us();
    let arrival = seen.get(RateField::Arrival);
    // The earliest a booking at this priority could be scheduled for. It is
    // within reach once it lies no further ahead than the priority's lead; an
    // idle bucket's lies in the past.
    let slot = arrival.saturating_sub(tolerance);
    let within_reach = slot <= now.saturating_add(lead);
    let line = Line::of(seen, priority);
    let place = request.place.filter(|&place| line.holds(place));
    match place {
        Some(place) if place != line.front() => {
            let judged_tolerance = tolerance_us(
                priority,
                open_burst(judged_step, pace.burst),
                pace.interval_us,
            );
            let judged = Judged {
                slot_us: arrival.saturating_sub(judged_tolerance),
                paced_since_us: paced_since,
            };
            return behind(seen, request, line, place, slot, judged, pace.interval_us);
        }
        // The front asks again when its slot comes within its lead, and
        // within half of `FRONT_GRACE` whatever the slot. The slot moves
        // earlier when a burst step opens, and the front's lapse with it: a
        // front told to wait for the slot it read could find, on asking, that
        // a node behind had skipped it, by the step's slot, while it waited.
        // Asking again at least half of `FRONT_GRACE` before that lapse
        // leaves its booking time to land, as it does for a node behind.
        Some(_) if !within_reach => {
            return AdmissionPlan::Wait {
                until_us: (slot - lead).min(now.saturating_add(FRONT_GRACE_US / 2)),
                hold: Hold::Spent,
            };
        }
        // A node with no place books at once only while the line is empty;
        // a place that was skipped or emptied is no place.
        None if !line.is_empty() || !within_reach => {
            return AdmissionPlan::Join(stamped(
                Update::new()
                    .check(Check::Equals(RateField::PauseUntil, 0))
                    .effect(Effect::Add(RateField::LineEnd(priority), 1)),
                now,
            ));
        }
        _ => {}
    }
    let busy = arrival >= now;
    // The latest arrival time this booking can leave. A busy booking checks
    // only that the arrival time lies within its reach, so it applies from a
    // view the store has since moved on from, and the arrival time it leaves
    // may be later than the view's.
    let latest_arrival = if busy {
        let latest = now + tolerance + lead;
        update = update
            .check(Check::Within(RateField::Arrival, now, latest))
            .effect(Effect::Add(RateField::Arrival, pace.interval_us));
        latest + pace.interval_us
    } else {
        update = update
            .check(Check::Below(RateField::Arrival, now))
            .effect(Effect::Set(RateField::Arrival, now + pace.interval_us));
        now + pace.interval_us
    };
    update = match place {
        // Only the front may book while the line has places, and it moves
        // the front on.
        Some(_) => update
            .check(Check::Equals(RateField::LineDone(priority), line.done))
            .effect(Effect::Add(RateField::LineDone(priority), 1)),
        // No node joined since the read, so the line is still empty.
        None => update.check(Check::Equals(RateField::LineEnd(priority), line.end)),
    };
    // The next front's deadline, kept on every booking so that a node joining
    // the line just after one finds a deadline that has not passed. It is
    // taken from the latest next slot this booking can leave, which the step
    // it leaves sets: a deadline from a stale view's slot could pass before
    // the next front's slot came within its reach, and a node behind could
    // skip a front that is still asking. At most it lapses one interval late.
    update = update.effect(Effect::Set(
        RateField::FrontUntil(priority),
        front_deadline_us(latest_arrival.saturating_sub(tolerance), lead, now),
    ));
    AdmissionPlan::Book(Booking {
        update: stamped(update, now),
        open_burst: burst,
        interval_us: pace.interval_us,
        now_us: now,
        busy,
        tolerance_us: tolerance,
    })
}

/// The slot a node behind judges the front by, at the step the item holds,
/// and when the pace that sets it came into force.
#[derive(Clone, Copy, Debug)]
struct Judged {
    slot_us: i64,
    paced_since_us: i64,
}

/// Plan for a node whose place is behind the front: skip the front if it has
/// lapsed, or wait.
///
/// The wait ends when the node's place should come up: one interval after
/// the slot for each place ahead, less the lead, but no sooner than
/// `PLACE_TIME` for each place ahead. It ends sooner if the front lapses
/// first, to skip it, and it never lasts more than half of `FRONT_GRACE`.
///
/// That last bound is what keeps this node's own place. Should the places
/// ahead all book while it waits, the write that makes it the front lands
/// after the read this plan came from, and gives it a deadline at least
/// `FRONT_GRACE` after that write. So the node asks again at least half of
/// `FRONT_GRACE` before its deadline, which leaves its booking time to land.
/// The bound rests on no estimate of the slot, which moves earlier when a
/// burst step opens: a wait to the turn or the lapse alone can end at the
/// very moment the deadline passes, and another node can skip it first
/// (`spec/tla/52_connection_line.tla`, variant `at_lapse`).
fn behind(
    seen: &RateItem,
    request: Request,
    line: Line,
    place: i64,
    slot_us: i64,
    judged: Judged,
    interval_us: i64,
) -> AdmissionPlan {
    let now = request.now_us;
    let priority = request.priority;
    let lead = priority.lead_us();
    let lapses_at = line.lapses_at_us(judged.slot_us, lead, judged.paced_since_us);
    if now >= lapses_at {
        // The skip checks everything the lapse was computed from: the front,
        // the arrival time and the level and step that set the slot, and
        // that no pause is under way. Any of them changing may mean the
        // front booked, or that its slot moved.
        let update = Update::new()
            .check(Check::Equals(RateField::PauseUntil, 0))
            .check(Check::Equals(RateField::LineDone(priority), line.done))
            .check(Check::Equals(
                RateField::Arrival,
                seen.get(RateField::Arrival),
            ))
            .check(Check::Equals(RateField::Level, seen.get(RateField::Level)))
            .check(Check::Equals(RateField::Step, seen.get(RateField::Step)))
            .effect(Effect::Add(RateField::LineDone(priority), 1))
            .effect(Effect::Set(
                RateField::FrontUntil(priority),
                front_deadline_us(slot_us, lead, now),
            ));
        return AdmissionPlan::Skip(stamped(update, now));
    }
    let ahead = place - line.front();
    let paced = slot_us
        .max(now)
        .saturating_add(ahead.saturating_mul(interval_us))
        .saturating_sub(lead);
    let quickest = now.saturating_add(ahead.saturating_mul(PLACE_TIME_US));
    AdmissionPlan::Wait {
        until_us: paced
            .max(quickest)
            .min(lapses_at)
            .min(now.saturating_add(FRONT_GRACE_US / 2)),
        hold: Hold::Behind,
    }
}

/// When a node may next ask at the same priority, after a booking made at
/// `booked_us` for `scheduled_us`.
///
/// A node holds one booking per priority at a time, so it asks again once
/// the last one's time has come. When that booking had to wait for the
/// bucket, the node waits one interval more, and by then the nodes that
/// waited with it hold the places ahead of it in the line. A booking that
/// did not wait leaves the node free to ask at once, so a node alone may
/// spend the open burst.
pub(crate) fn next_ask_us(booked_us: i64, scheduled_us: i64, interval_us: i64) -> i64 {
    if scheduled_us > booked_us {
        scheduled_us + interval_us
    } else {
        scheduled_us
    }
}

/// The update recording a refusal DSQL gave a connect that was not the
/// probe, or `None` when the item already says everything it would.
///
/// A refusal starts a pause unless a pause is already under way, from its
/// start until a probe connects, and resets the stepped burst. Within a
/// pause, refusals change nothing: they are the stragglers of connects
/// booked before it began, the probe will say when DSQL accepts again, and a
/// storm's hundreds of refusals must not each write the item, which takes at
/// most 1,000 writes a second. A `53400` also records when it came, at most
/// once each `LEVEL_RAISE_SPACING_US`, and each record raises the level.
pub(crate) fn plan_refusal(
    seen: &RateItem,
    refusal: Refusal,
    now_us: i64,
) -> Option<Update<RateField>> {
    let mut update = Update::new();
    let mut changes = false;
    if seen.get(RateField::PauseUntil) == 0 {
        changes = true;
        update = update
            .check(Check::Equals(RateField::PauseUntil, 0))
            .effect(Effect::Set(
                RateField::PauseUntil,
                now_us + pause_length_us(0),
            ))
            .effect(Effect::Set(RateField::Pauses, 0))
            .effect(Effect::Set(RateField::Step, 0))
            .effect(Effect::Set(RateField::StepAdmitted, 0))
            .effect(Effect::Set(RateField::StepAt, now_us));
    }
    if refusal == Refusal::Rate {
        let (rate_update, rate_changes) = record_rate_refusal(seen, update, now_us);
        update = rate_update;
        changes |= rate_changes;
    }
    changes.then(|| stamped(update, now_us))
}

/// Add a `53400`'s record, and the level's rise when it is due, to `update`.
fn record_rate_refusal(
    seen: &RateItem,
    mut update: Update<RateField>,
    now_us: i64,
) -> (Update<RateField>, bool) {
    let last = seen.get(RateField::LastRateRefusal);
    if now_us.saturating_sub(last) < LEVEL_RAISE_SPACING_US {
        return (update, false);
    }
    update = update
        .check(Check::Equals(RateField::LastRateRefusal, last))
        .effect(Effect::Set(RateField::LastRateRefusal, now_us));
    let level = level_of(seen);
    if level < LEVEL_MAX {
        update = update
            .check(Check::Equals(RateField::Level, i64::from(level)))
            .effect(Effect::Set(RateField::Level, i64::from(level + 1)))
            .effect(Effect::Set(RateField::LevelAt, now_us));
    }
    (update, true)
}

/// The update recording how a probe ended. It applies only while the node
/// still holds that probe; a probe that passed its deadline has passed to
/// another node, whose result counts instead. A connected probe also checks
/// the arrival time it read, so when its condition fails with the probe
/// still held, the node plans again from the stored item.
pub(crate) fn plan_probe_result(
    seen: &RateItem,
    probe: ProbeResult,
    now_us: i64,
) -> Update<RateField> {
    let ProbeResult {
        node,
        until_us: probe_until_us,
        outcome,
        share,
    } = probe;
    let mut update = Update::new()
        .check(Check::Equals(RateField::ProbeNode, node.raw()))
        .check(Check::Equals(RateField::ProbeUntil, probe_until_us))
        .effect(Effect::Set(RateField::ProbeNode, 0))
        .effect(Effect::Set(RateField::ProbeUntil, 0));
    match outcome {
        ProbeOutcome::Connected => {
            // DSQL accepts connects again. The ledger cannot know how much of
            // DSQL's bucket is left, so its own starts empty: the next
            // booking is one interval away, and the burst reopens in steps.
            // Bookings made before the pause may already have spent it
            // further ahead than empty; those stand, so the arrival time
            // never falls. A local item empties at the node's share.
            let pace = Pace::of(seen, share);
            let burst = open_burst(0, pace.burst);
            let empty = now_us + i64::from(burst) * pace.interval_us;
            let arrival = seen.get(RateField::Arrival);
            update = update
                .check(Check::Equals(RateField::Arrival, arrival))
                .effect(Effect::Set(RateField::PauseUntil, 0))
                .effect(Effect::Set(RateField::Pauses, 0))
                .effect(Effect::Set(RateField::Arrival, empty.max(arrival)))
                .effect(Effect::Set(RateField::Step, 0))
                .effect(Effect::Set(RateField::StepAdmitted, 0))
                .effect(Effect::Set(RateField::StepAt, now_us))
                .effect(Effect::Set(RateField::LastAdmit, now_us));
            // Every line starts afresh. A node told to wait for the probe
            // learns that it connected only at its next ask, up to
            // `PROBE_TIMEOUT` later, and a place it kept would lapse first.
            // Joins check that no pause is under way, so no line's end moves
            // during one, and checking the ends read empties exactly the
            // places handed out.
            for priority in [Priority::Needed, Priority::Refill, Priority::Rotation] {
                let line = Line::of(seen, priority);
                update = update.check(Check::Equals(RateField::LineEnd(priority), line.end));
                if !line.is_empty() {
                    update = update.effect(Effect::Set(RateField::LineDone(priority), line.end));
                }
            }
        }
        ProbeOutcome::Refused(refusal) => {
            let pauses = (seen.get(RateField::Pauses).clamp(0, i64::from(PAUSES_MAX)) as u32 + 1)
                .min(PAUSES_MAX);
            // The pause the probe followed has ended, and refusals within a
            // pause cycle change nothing, so the next pause starts now; the
            // later of the two still never shortens a pause.
            let pause_until = seen.get(RateField::PauseUntil);
            let until = (now_us + pause_length_us(pauses)).max(pause_until);
            update = update
                .check(Check::Equals(RateField::PauseUntil, pause_until))
                .effect(Effect::Set(RateField::Pauses, i64::from(pauses)))
                .effect(Effect::Set(RateField::PauseUntil, until))
                .effect(Effect::Set(RateField::Step, 0))
                .effect(Effect::Set(RateField::StepAdmitted, 0))
                .effect(Effect::Set(RateField::StepAt, now_us));
            if refusal == Refusal::Rate {
                update = record_rate_refusal(seen, update, now_us).0;
            }
        }
        // The probe passes to the next node that asks; the pause stays as it
        // is, ended, and does not double, because DSQL never answered.
        ProbeOutcome::Unanswered => {}
    }
    stamped(update, now_us)
}

/// The update lowering the level by one, when `LEVEL_RECOVERY_US` has passed
/// since both the last `53400` and the level's last change.
pub(crate) fn plan_level_recovery(seen: &RateItem, now_us: i64) -> Option<Update<RateField>> {
    let level = level_of(seen);
    let last_refusal = seen.get(RateField::LastRateRefusal);
    let level_at = seen.get(RateField::LevelAt);
    let since = last_refusal.max(level_at);
    if level == 0 || now_us.saturating_sub(since) < LEVEL_RECOVERY_US {
        return None;
    }
    Some(stamped(
        Update::new()
            .check(Check::Equals(RateField::Level, i64::from(level)))
            .check(Check::Equals(RateField::LevelAt, level_at))
            .check(Check::Equals(RateField::LastRateRefusal, last_refusal))
            .effect(Effect::Set(RateField::Level, i64::from(level - 1)))
            .effect(Effect::Set(RateField::LevelAt, now_us)),
        now_us,
    ))
}

/// The update charging the rate item for `opened` connections a node opened
/// while the store was out of reach: one interval of the fleet's pace each,
/// added to the arrival time, so the fleet's pace counts them.
pub(crate) fn plan_charge(seen: &RateItem, opened: u32, now_us: i64) -> Update<RateField> {
    let cost = i64::from(opened).saturating_mul(Pace::of(seen, 1).interval_us);
    let update = if seen.get(RateField::Arrival) >= now_us {
        Update::new()
            .check(Check::AtLeast(RateField::Arrival, now_us))
            .effect(Effect::Add(RateField::Arrival, cost))
    } else {
        Update::new()
            .check(Check::Below(RateField::Arrival, now_us))
            .effect(Effect::Set(RateField::Arrival, now_us + cost))
    };
    stamped(update, now_us)
}
