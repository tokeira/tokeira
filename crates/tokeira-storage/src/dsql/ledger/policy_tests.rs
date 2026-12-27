//! Properties of the ledger's policy, run against items held in the test.
//! The test plays the store: it applies each planned update to the item as
//! stored, in whatever order the case generates, as DynamoDB would.

use proptest::{collection::vec, prelude::*};

use super::{
    item::Update,
    policy::{
        LocalAdmission, LocalLedger,
        count::{
            CountField, CountItem, Decision, EntryUpdate, Fleet, LimitInUse, LimitSource, Mark,
            Miscount, NodeEntry, NodeUse, PUBLISHED_LIMIT, STEADY_LOOKS, ShardItem, Sweep,
            ceiling_target, decide, fair_share, item_writes, mark_until_us, plan_allocate,
            plan_ceiling_recovery, plan_count_refusal, plan_create, plan_limit, plan_mark,
            plan_release, plan_sweeps, refresh_interval_us,
        },
        rate::{
            ADMISSION_ATTEMPTS, AdmissionPlan, Booking, FIRST_STEP, FLOOR_BURST, FLOOR_RATE,
            FRONT_GRACE_US, Hold, LEVEL_MAX, LEVEL_RAISE_SPACING_US, LEVEL_RECOVERY_US, Line,
            NodeId, PAUSE_FIRST_US, PAUSE_LONGEST_US, Pace, Priority, ProbeOutcome, ProbeResult,
            QUIET_US, RateField, RateItem, Refusal, Request, SECOND_US, STEP_SETTLE_US, level_of,
            next_ask_us, open_burst, pause_length_us, paused_until, plan_admission, plan_charge,
            plan_level_recovery, plan_probe_result, plan_refusal, step_size, tolerance_us,
        },
    },
};

/// A fixed origin, so a case's times are readable.
const T0: i64 = 1_800_000_000 * SECOND_US;
const MS: i64 = 1_000;

fn cases() -> ProptestConfig {
    ProptestConfig::with_cases(256)
}

fn node(index: usize) -> NodeId {
    NodeId::from_raw(index as i64 + 1).expect("test node ids are positive")
}

fn priority() -> impl Strategy<Value = Priority> {
    prop::sample::select(Priority::ALL.to_vec())
}

/// A rate item with no pause, in any state of its bucket, step and level.
fn open_item() -> impl Strategy<Value = RateItem> {
    (
        prop::option::of(-3_000_i64..3_000),
        prop::option::of(0..=LEVEL_MAX),
        prop::option::of((0_u32..=7, 0_i64..3_000)),
        prop::option::of(-5_000_i64..=0),
        prop::option::of(-3_000_i64..=0),
    )
        .prop_map(|(arrival, level, step, step_at, last_admit)| {
            let mut item = RateItem::default();
            if let Some(arrival) = arrival {
                item.set(RateField::Arrival, T0 + arrival * MS);
            }
            if let Some(level) = level {
                item.set(RateField::Level, i64::from(level));
            }
            if let Some((step, admitted)) = step {
                item.set(RateField::Step, i64::from(step));
                item.set(RateField::StepAdmitted, admitted);
            }
            if let Some(step_at) = step_at {
                item.set(RateField::StepAt, T0 + step_at * MS);
            }
            if let Some(last_admit) = last_admit {
                item.set(RateField::LastAdmit, T0 + last_admit * MS);
            }
            item
        })
}

/// How one node's request for a connection ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Attempt {
    Booked {
        scheduled: i64,
        open_burst: u32,
        interval: i64,
    },
    Probe {
        until: i64,
    },
    Wait {
        until: i64,
        hold: Hold,
    },
    Contended,
}

/// What a planned update does, once it applies.
enum Step {
    Book(Booking),
    Probe(i64),
    Join,
    /// Skips the front, which held this place.
    Skip(i64),
}

/// One node's request, as `Ledger` makes it: plan from its view, try the
/// update against the item as stored, and on a failed condition take the
/// stored item as its view and plan again, up to `ADMISSION_ATTEMPTS` writes.
/// A wait planned from a view the node did not just read is planned again
/// from a fresh read: staleness can lengthen a wait as well as shorten it.
/// A join or a skip is a step towards a booking, and the node plans again.
/// `place` is the node's place in the priority's line, and the places this
/// request skipped are added to `skipped`.
fn attempt_in_line(
    truth: &mut RateItem,
    view: &mut RateItem,
    place: &mut Option<i64>,
    request: Request,
    skipped: &mut Vec<i64>,
) -> Attempt {
    let mut fresh = false;
    let mut writes = 0;
    loop {
        let request = Request {
            place: *place,
            ..request
        };
        let (update, step) = match plan_admission(view, request) {
            AdmissionPlan::Wait { .. } if !fresh => {
                *view = truth.clone();
                fresh = true;
                continue;
            }
            AdmissionPlan::Wait { until_us, hold } => {
                return Attempt::Wait {
                    until: until_us,
                    hold,
                };
            }
            AdmissionPlan::Book(booking) => (booking.update.clone(), Step::Book(booking)),
            AdmissionPlan::Probe { update, until_us } => (update, Step::Probe(until_us)),
            AdmissionPlan::Join(update) => (update, Step::Join),
            AdmissionPlan::Skip(update) => {
                let front = Line::of(view, request.priority).front();
                (update, Step::Skip(front))
            }
        };
        if writes == ADMISSION_ATTEMPTS {
            return Attempt::Contended;
        }
        writes += 1;
        let applied = update.apply(truth);
        *view = truth.clone();
        fresh = true;
        if !applied {
            continue;
        }
        match step {
            Step::Book(booking) => {
                *place = None;
                return Attempt::Booked {
                    scheduled: booking.scheduled_us(truth),
                    open_burst: booking.open_burst,
                    interval: booking.interval_us,
                };
            }
            Step::Probe(until) => return Attempt::Probe { until },
            Step::Join => *place = Some(truth.get(RateField::LineEnd(request.priority))),
            Step::Skip(front) => skipped.push(front),
        }
    }
}

/// A request by a node that keeps its place in `place` and does not watch
/// skips.
fn attempt(
    truth: &mut RateItem,
    view: &mut RateItem,
    place: &mut Option<i64>,
    request: Request,
) -> Attempt {
    attempt_in_line(truth, view, place, request, &mut Vec::new())
}

fn request(priority: Priority, index: usize, now_us: i64) -> Request {
    Request {
        priority,
        node: node(index),
        now_us,
        share: 1,
        place: None,
    }
}

/// Every window of the sorted times holds at most `window / interval +
/// burst` of them: the generic cell rate algorithm's conformance bound.
fn within_pace(times: &mut [i64], interval: i64, burst: i64) -> Result<(), TestCaseError> {
    times.sort_unstable();
    for first in 0..times.len() {
        for last in first..times.len() {
            let count = (last - first + 1) as i64;
            prop_assert!(
                count * interval <= times[last] - times[first] + burst * interval,
                "{count} admissions in {} µs at an interval of {interval} µs and a burst of \
                 {burst}",
                times[last] - times[first]
            );
        }
    }
    Ok(())
}

/// The burst an exact view of `item` admits from at `now`, derived from the
/// stated rules rather than the policy's code: the first step after a quiet
/// second, the next once the current one was admitted whole and has settled,
/// otherwise the current one.
fn effective_open_burst(item: &RateItem, now: i64) -> u32 {
    let burst = Pace::of(item, 1).burst;
    let cap = |step: u32| step_size(step).min(u64::from(burst)) as u32;
    if item.get(RateField::LastAdmit) <= now.saturating_sub(QUIET_US) {
        return cap(0);
    }
    let step = item.get(RateField::Step).clamp(0, 32) as u32;
    let whole = item.get(RateField::StepAdmitted) >= step_size(step) as i64;
    let settled = item.get(RateField::StepAt) <= now.saturating_sub(STEP_SETTLE_US);
    if whole && settled && cap(step) < burst {
        cap(step + 1)
    } else {
        cap(step)
    }
}

proptest! {
    #![proptest_config(cases())]

    // Feature: dsql-healthy-connections, Property 5: The learned rate never exceeds its start
    #[test]
    fn the_learned_rate_never_exceeds_its_start(
        events in vec((prop_oneof![0_i64..1_500, 55_000_i64..70_000], any::<bool>()), 1..80),
    ) {
        let mut item = RateItem::default();
        let mut now = T0;
        for (advance_ms, refusal) in events {
            now += advance_ms * MS;
            let before = item.clone();
            let level = level_of(&before);
            if refusal {
                if let Some(update) = plan_refusal(&item, Refusal::Rate, now) {
                    prop_assert!(update.apply(&mut item));
                }
                let spaced =
                    now.saturating_sub(before.get(RateField::LastRateRefusal)) >= LEVEL_RAISE_SPACING_US;
                let expected = if spaced { (level + 1).min(LEVEL_MAX) } else { level };
                prop_assert_eq!(level_of(&item), expected);
            } else {
                if let Some(update) = plan_level_recovery(&item, now) {
                    prop_assert!(update.apply(&mut item));
                }
                let since = before
                    .get(RateField::LastRateRefusal)
                    .max(before.get(RateField::LevelAt));
                let due = level > 0 && now.saturating_sub(since) >= LEVEL_RECOVERY_US;
                prop_assert_eq!(level_of(&item), if due { level - 1 } else { level });
            }
            let pace = Pace::learned(level_of(&item));
            prop_assert!(pace.rate <= 90.0 && pace.rate >= FLOOR_RATE);
            prop_assert!(pace.burst <= 900 && pace.burst >= FLOOR_BURST);
            if level_of(&item) > level {
                let slower = Pace::learned(level);
                prop_assert!(pace.rate < slower.rate || pace.rate == FLOOR_RATE);
                prop_assert!(pace.burst < slower.burst || pace.burst == FLOOR_BURST);
            }
        }
    }

    // Feature: dsql-healthy-connections, Property 6: The fleet stays within the learned rate
    #[test]
    fn the_fleet_stays_within_the_learned_rate(
        nodes in 1_usize..=6,
        level in 0..=LEVEL_MAX,
        initial in open_item(),
        requests in vec((0_i64..30_000, 0_usize..6, priority()), 1..300),
    ) {
        let mut truth = initial;
        truth.set(RateField::Level, i64::from(level));
        // Nodes start with no view, as a process does, and learn the item
        // from their first failed condition.
        let mut views = vec![RateItem::default(); nodes];
        let mut places = vec![[None; 3]; nodes];
        let mut now = T0;
        let mut times = Vec::new();
        let mut burst = 0;
        for (advance_us, index, priority) in requests {
            now += advance_us;
            let index = index % nodes;
            let place = &mut places[index][priority.index()];
            if let Attempt::Booked { scheduled, open_burst, .. } =
                attempt(&mut truth, &mut views[index], place, request(priority, index, now))
            {
                times.push(scheduled);
                burst = burst.max(i64::from(open_burst));
            }
        }
        within_pace(&mut times, Pace::learned(level).interval_us, burst)?;
    }

    // Feature: dsql-healthy-connections, Property 7: Lower priorities leave headroom
    #[test]
    fn lower_priorities_leave_headroom(initial in open_item(), priority in priority()) {
        let now = T0;
        let mut truth = initial.clone();
        match plan_admission(&truth, request(priority, 0, now)) {
            AdmissionPlan::Book(booking) => {
                prop_assert!(booking.update.apply(&mut truth), "an exact view's booking applies");
                let scheduled = booking.scheduled_us(&truth);
                let interval = booking.interval_us;
                let needed = tolerance_us(Priority::Needed, booking.open_burst, interval);
                // The needs that could still book at the scheduled time.
                let arrival = truth.get(RateField::Arrival).max(scheduled);
                let left = if arrival <= scheduled + needed {
                    (scheduled + needed - arrival) / interval + 1
                } else {
                    0
                };
                let headroom = match priority {
                    Priority::Needed => 0,
                    Priority::Refill => 1,
                    Priority::Rotation => 5,
                };
                prop_assert!(
                    left * 10 >= headroom * i64::from(booking.open_burst),
                    "{priority:?} left {left} of an open burst of {}",
                    booking.open_burst
                );
            }
            // The line is empty, so a node that cannot book joins it.
            AdmissionPlan::Join(_) => {
                if priority == Priority::Needed {
                    let pace = Pace::of(&initial, 1);
                    let burst = effective_open_burst(&initial, now);
                    let tolerance = tolerance_us(Priority::Needed, burst, pace.interval_us);
                    let arrival = initial.get(RateField::Arrival);
                    let allowed = arrival < now || arrival - tolerance <= now + SECOND_US;
                    prop_assert!(!allowed, "a need waited while the learned rate allowed it");
                }
            }
            AdmissionPlan::Wait { .. } => prop_assert!(false, "a wait with no place in an empty line"),
            AdmissionPlan::Skip(_) => prop_assert!(false, "a skip with no place"),
            AdmissionPlan::Probe { .. } => prop_assert!(false, "a probe with no pause"),
        }
    }

    // Feature: dsql-healthy-connections, Property 8: Nodes waiting at one priority take turns
    #[test]
    fn nodes_waiting_at_one_priority_take_turns(
        nodes in 2_usize..=5,
        level in 0..=LEVEL_MAX,
        initial in open_item(),
        priority in priority(),
        events in vec(line_event(), 1..300),
    ) {
        let mut truth = initial;
        truth.set(RateField::Level, i64::from(level));
        let mut run = LineRun::new(truth, nodes, priority);
        for event in events {
            match event {
                LineEvent::Ask(keys) => {
                    run.advance();
                    let mut asking = run.due();
                    asking.sort_by_key(|index| keys[*index]);
                    for index in asking {
                        run.ask(index)?;
                    }
                }
                LineEvent::Stop(index, away) => run.leave(index % nodes, away, false),
                LineEvent::Crash(index, away) => run.leave(index % nodes, away, true),
                LineEvent::Other => run.other(),
                LineEvent::Refuse => {
                    if let Some(update) = plan_refusal(&run.truth, Refusal::Rate, run.now) {
                        prop_assert!(update.apply(&mut run.truth));
                    }
                }
            }
        }
        // Every node that is away comes back and keeps asking, with nothing
        // else happening: each books in the end.
        for index in 0..nodes {
            run.come_back(index);
        }
        let mut booked = vec![false; nodes];
        for _ in 0..DRAIN_ASKS {
            if booked.iter().all(|booked| *booked) {
                break;
            }
            run.advance();
            for index in run.due() {
                if run.ask(index)? {
                    booked[index] = true;
                }
            }
        }
        prop_assert!(
            booked.iter().all(|booked| *booked),
            "nodes that kept asking never booked: {booked:?}"
        );
    }
}

/// The most asks the end of a Property 8 case may take for every node to
/// book; a line that never drains takes them all.
const DRAIN_ASKS: usize = 100_000;

/// What happens among nodes asking at one priority.
#[derive(Clone, Copy, Debug)]
enum LineEvent {
    /// The nodes whose asks are due ask, in the order the keys give: the
    /// order in which the store applies their updates.
    Ask([u8; 5]),
    /// The node stops asking for a while, and keeps what it knows.
    Stop(usize, i64),
    /// The node's process dies and starts again after a while, knowing
    /// nothing.
    Crash(usize, i64),
    /// A node books at another priority.
    Other,
    /// DSQL refuses a connect, which pauses the fleet.
    Refuse,
}

fn line_event() -> impl Strategy<Value = LineEvent> {
    prop_oneof![
        24 => any::<[u8; 5]>().prop_map(LineEvent::Ask),
        1 => (0_usize..5, 1_i64..3_000).prop_map(|(index, away)| LineEvent::Stop(index, away * MS)),
        1 => (0_usize..5, 1_i64..3_000).prop_map(|(index, away)| LineEvent::Crash(index, away * MS)),
        2 => Just(LineEvent::Other),
        1 => Just(LineEvent::Refuse),
    ]
}

/// One node asking at the priority under test.
#[derive(Clone, Debug)]
struct LineNode {
    view: RateItem,
    place: Option<i64>,
    next_ask: i64,
    /// Set while the node is not asking: when it asks again.
    away_until: Option<i64>,
    /// Whether the node forgets what it knew when it asks again.
    crashed: bool,
    /// Whether the node has asked on time since it took its place.
    kept: bool,
    /// Whether the node has asked and booked nothing since: whether it
    /// waits.
    waiting: bool,
    /// This node's bookings that had to wait, while each other node waited.
    waited_since: [u32; 5],
}

/// Nodes asking at one priority, the store's item, and one node booking at
/// another priority. Every node that is not away asks at the time it was
/// told to.
#[derive(Debug)]
struct LineRun {
    truth: RateItem,
    nodes: Vec<LineNode>,
    priority: Priority,
    other: (RateItem, Option<i64>),
    now: i64,
}

impl LineRun {
    fn new(truth: RateItem, nodes: usize, priority: Priority) -> Self {
        let node = LineNode {
            view: truth.clone(),
            place: None,
            next_ask: T0,
            away_until: None,
            crashed: false,
            kept: false,
            waiting: false,
            waited_since: [0; 5],
        };
        Self {
            other: (truth.clone(), None),
            truth,
            nodes: vec![node; nodes],
            priority,
            now: T0,
        }
    }

    /// Move to the next instant a node asks or comes back.
    fn advance(&mut self) {
        let next = self
            .nodes
            .iter()
            .map(|node| node.away_until.unwrap_or(node.next_ask))
            .min()
            .expect("a run has nodes");
        self.now = self.now.max(next);
        for index in 0..self.nodes.len() {
            if self.nodes[index]
                .away_until
                .is_some_and(|until| until <= self.now)
            {
                self.come_back(index);
            }
        }
    }

    fn due(&self) -> Vec<usize> {
        (0..self.nodes.len())
            .filter(|index| {
                let node = &self.nodes[*index];
                node.away_until.is_none() && node.next_ask <= self.now
            })
            .collect()
    }

    /// Turns are counted only between nodes that keep asking.
    fn forget_turns(&mut self, index: usize) {
        for node in &mut self.nodes {
            node.waited_since[index] = 0;
        }
        self.nodes[index].waited_since = [0; 5];
        self.nodes[index].waiting = false;
    }

    /// The node asked and booked nothing. A wait that starts now starts the
    /// count of other nodes' turns afresh.
    fn waits(&mut self, index: usize) {
        if !self.nodes[index].waiting {
            for node in &mut self.nodes {
                node.waited_since[index] = 0;
            }
            self.nodes[index].waiting = true;
        }
    }

    fn leave(&mut self, index: usize, away: i64, crashed: bool) {
        let node = &mut self.nodes[index];
        if node.away_until.is_some() {
            return;
        }
        node.away_until = Some(self.now + away);
        node.crashed = crashed;
        node.kept = false;
        self.forget_turns(index);
    }

    fn come_back(&mut self, index: usize) {
        let now = self.now;
        let node = &mut self.nodes[index];
        if node.away_until.take().is_none() {
            return;
        }
        if node.crashed {
            node.view = RateItem::default();
            node.place = None;
            node.crashed = false;
            node.next_ask = now;
        } else {
            node.next_ask = node.next_ask.max(now);
        }
        self.forget_turns(index);
    }

    /// A node at another priority asks once.
    fn other(&mut self) {
        let priority = match self.priority {
            Priority::Needed => Priority::Refill,
            Priority::Refill | Priority::Rotation => Priority::Needed,
        };
        let (view, place) = &mut self.other;
        attempt(
            &mut self.truth,
            view,
            place,
            request(priority, MAX_LINE_NODES, self.now),
        );
    }

    /// One node asks; true if it booked.
    fn ask(&mut self, index: usize) -> Result<bool, TestCaseError> {
        let now = self.now;
        let priority = self.priority;
        let mut skipped = Vec::new();
        let asker = &mut self.nodes[index];
        let before = asker.place;
        let attempt = attempt_in_line(
            &mut self.truth,
            &mut asker.view,
            &mut asker.place,
            request(priority, index, now),
            &mut skipped,
        );
        if asker.place.is_some() && asker.place != before {
            asker.kept = true;
        }
        for front in skipped {
            let live = self.nodes.iter().position(|node| {
                node.place == Some(front) && node.kept && node.away_until.is_none()
            });
            prop_assert!(
                live.is_none(),
                "node {index} skipped place {front}, held by node {live:?}, which kept asking"
            );
        }
        match attempt {
            Attempt::Booked {
                scheduled,
                interval,
                ..
            } => {
                self.nodes[index].next_ask = next_ask_us(now, scheduled, interval);
                self.nodes[index].waiting = false;
                // A booking that did not wait came from the open burst, which
                // goes to whichever node asks first; Property 6 bounds those.
                // A node that waits holds a place ahead of the next place the
                // winner takes, so the winner may book once more before it,
                // and once more by a tie, but not a third time. A node that
                // holds a booking not yet due does not wait.
                if scheduled > now {
                    for other in 0..self.nodes.len() {
                        if other == index || !self.nodes[other].waiting {
                            continue;
                        }
                        let waited = &mut self.nodes[index].waited_since[other];
                        *waited += 1;
                        prop_assert!(
                            *waited <= 2,
                            "node {index} waited for three admissions in a row while node {other} waited"
                        );
                    }
                }
                Ok(true)
            }
            Attempt::Probe { until } => {
                // The probe connects at once, which starts every line afresh
                // and ends the pause, so turns start again.
                let probe = ProbeResult {
                    node: node(index),
                    until_us: until,
                    outcome: ProbeOutcome::Connected,
                    share: 1,
                };
                prop_assert!(plan_probe_result(&self.truth, probe, now).apply(&mut self.truth));
                for other in 0..self.nodes.len() {
                    self.forget_turns(other);
                }
                self.nodes[index].next_ask = now;
                Ok(true)
            }
            Attempt::Wait { until, .. } => {
                self.nodes[index].next_ask = until.max(now + 1);
                self.waits(index);
                Ok(false)
            }
            Attempt::Contended => {
                self.nodes[index].next_ask = now + 1;
                self.waits(index);
                Ok(false)
            }
        }
    }
}

/// The index of the node that books at another priority, past every node at
/// the priority under test.
const MAX_LINE_NODES: usize = 5;

/// Events at the rate item while a pause, a probe or both are under way.
#[derive(Clone, Copy, Debug)]
enum PauseEvent {
    Ask(usize, Priority),
    /// DSQL refused a connect that was not the probe.
    Refuse(Refusal),
    /// A connect failed before DSQL answered: not a refusal.
    Failed,
    /// The node's probe ended.
    ProbeEnds(usize, ProbeOutcome),
    /// The node died, forgetting its probe.
    Gone(usize),
}

fn pause_event() -> impl Strategy<Value = PauseEvent> {
    let refusal = prop_oneof![Just(Refusal::Rate), Just(Refusal::Count)];
    let outcome = prop_oneof![
        Just(ProbeOutcome::Connected),
        refusal.clone().prop_map(ProbeOutcome::Refused),
        Just(ProbeOutcome::Unanswered),
    ];
    prop_oneof![
        4 => (0_usize..3, priority()).prop_map(|(index, priority)| PauseEvent::Ask(index, priority)),
        2 => refusal.prop_map(PauseEvent::Refuse),
        1 => Just(PauseEvent::Failed),
        2 => (0_usize..3, outcome).prop_map(|(index, outcome)| PauseEvent::ProbeEnds(index, outcome)),
        1 => (0_usize..3).prop_map(PauseEvent::Gone),
    ]
}

proptest! {
    #![proptest_config(cases())]

    // Feature: dsql-healthy-connections, Property 14: A refusal pauses the fleet, and one probe ends the pause
    #[test]
    fn a_refusal_pauses_the_fleet_and_one_probe_ends_the_pause(
        initial in open_item(),
        events in vec((prop_oneof![0_i64..400, 900_i64..8_000], pause_event()), 1..120),
    ) {
        let mut truth = initial;
        let mut probes: [Option<i64>; 3] = [None; 3];
        let mut places = [[None; 3]; 3];
        let mut now = T0;
        for (advance_ms, event) in events {
            now += advance_ms * MS;
            let before = truth.clone();
            match event {
                PauseEvent::Ask(index, priority) if probes[index].is_none() => {
                    let place = &mut places[index][priority.index()];
                    let plan = plan_admission(
                        &truth,
                        Request { place: *place, ..request(priority, index, now) },
                    );
                    if paused_until(&before, now).is_some() {
                        let waits = matches!(plan, AdmissionPlan::Wait { hold: Hold::Paused, .. });
                        prop_assert!(waits, "an admission during a pause");
                    }
                    let probe_due = before.get(RateField::PauseUntil) != 0
                        && now >= before.get(RateField::PauseUntil)
                        && now >= before.get(RateField::ProbeUntil);
                    match plan {
                        AdmissionPlan::Book(booking) => {
                            prop_assert_eq!(before.get(RateField::PauseUntil), 0);
                            prop_assert!(booking.update.apply(&mut truth));
                            *place = None;
                        }
                        AdmissionPlan::Join(update) => {
                            prop_assert_eq!(before.get(RateField::PauseUntil), 0, "a join during a pause");
                            prop_assert!(update.apply(&mut truth));
                            *place = Some(truth.get(RateField::LineEnd(priority)));
                        }
                        AdmissionPlan::Skip(update) => {
                            prop_assert_eq!(before.get(RateField::PauseUntil), 0, "a skip during a pause");
                            prop_assert!(update.apply(&mut truth));
                        }
                        AdmissionPlan::Probe { update, until_us } => {
                            prop_assert!(probe_due);
                            let others = probes
                                .iter()
                                .enumerate()
                                .filter(|(other, until)| *other != index && until.is_some_and(|until| until > now))
                                .count();
                            prop_assert_eq!(others, 0, "two probes in flight");
                            prop_assert!(update.apply(&mut truth));
                            probes[index] = Some(until_us);
                        }
                        AdmissionPlan::Wait { hold, .. } => {
                            prop_assert!(!probe_due, "a due probe was not taken");
                            if hold == Hold::Probing {
                                prop_assert!(before.get(RateField::ProbeUntil) > now);
                            }
                        }
                    }
                }
                PauseEvent::Ask(..) => {}
                PauseEvent::Refuse(refusal) => {
                    if let Some(update) = plan_refusal(&truth, refusal, now) {
                        prop_assert!(update.apply(&mut truth));
                    }
                    if before.get(RateField::PauseUntil) == 0 {
                        prop_assert_eq!(truth.get(RateField::PauseUntil), now + PAUSE_FIRST_US);
                        prop_assert_eq!(truth.get(RateField::Step), 0);
                    } else {
                        prop_assert_eq!(
                            truth.get(RateField::PauseUntil),
                            before.get(RateField::PauseUntil),
                            "a refusal within a pause changed it"
                        );
                    }
                }
                PauseEvent::Failed => {}
                PauseEvent::ProbeEnds(index, outcome) => {
                    if let Some(until) = probes[index].take() {
                        let probe = ProbeResult { node: node(index), until_us: until, outcome, share: 1 };
                        let update = plan_probe_result(&truth, probe, now);
                        let applied = update.apply(&mut truth);
                        let held = before.get(RateField::ProbeNode) == node(index).raw()
                            && before.get(RateField::ProbeUntil) == until;
                        prop_assert_eq!(applied, held);
                        if applied {
                            prop_assert_eq!(truth.get(RateField::ProbeUntil), 0);
                            match outcome {
                                ProbeOutcome::Connected => {
                                    prop_assert_eq!(truth.get(RateField::PauseUntil), 0);
                                    prop_assert_eq!(truth.get(RateField::Step), 0);
                                    for priority in Priority::ALL {
                                        prop_assert!(
                                            Line::of(&truth, priority).is_empty(),
                                            "the {priority:?} line kept places through a pause"
                                        );
                                    }
                                    // Empty, so the next need books one interval
                                    // away, unless bookings made before the pause
                                    // spent it further ahead.
                                    let pace = Pace::of(&truth, 1);
                                    let burst = open_burst(0, pace.burst);
                                    let tolerance = tolerance_us(Priority::Needed, burst, pace.interval_us);
                                    let empty = now + pace.interval_us + tolerance;
                                    prop_assert_eq!(
                                        truth.get(RateField::Arrival),
                                        empty.max(before.get(RateField::Arrival))
                                    );
                                }
                                ProbeOutcome::Refused(_) => {
                                    let pauses = before.get(RateField::Pauses).clamp(0, 5) as u32;
                                    let longer = (2 * pause_length_us(pauses)).min(PAUSE_LONGEST_US);
                                    prop_assert!(truth.get(RateField::PauseUntil) - now >= longer);
                                    prop_assert!(
                                        truth.get(RateField::PauseUntil) >= before.get(RateField::PauseUntil)
                                    );
                                }
                                ProbeOutcome::Unanswered => {
                                    prop_assert_eq!(
                                        truth.get(RateField::PauseUntil),
                                        before.get(RateField::PauseUntil)
                                    );
                                    prop_assert_eq!(
                                        truth.get(RateField::Pauses),
                                        before.get(RateField::Pauses)
                                    );
                                }
                            }
                        }
                    }
                }
                PauseEvent::Gone(index) => {
                    probes[index] = None;
                    places[index] = [None; 3];
                }
            }
            // Only a refusal starts a pause.
            if before.get(RateField::PauseUntil) == 0 && truth.get(RateField::PauseUntil) != 0 {
                prop_assert!(matches!(event, PauseEvent::Refuse(_)));
            }
            let in_flight = probes.iter().flatten().filter(|until| **until > now).count();
            prop_assert!(in_flight <= 1, "{in_flight} probes in flight");
        }
    }

    // Feature: dsql-healthy-connections, Property 15: After a quiet second, the burst reopens in steps
    #[test]
    fn after_a_quiet_second_the_burst_reopens_in_steps(
        initial in open_item(),
        missing in any::<bool>(),
        quiet_ms in 1_000_i64..5_000,
        level in 0..=3_u32,
        events in vec((0_i64..400, 0_u8..20), 1..250),
    ) {
        let mut truth = if missing {
            RateItem::default()
        } else {
            let mut item = initial;
            item.set(RateField::LastAdmit, T0 - quiet_ms * MS);
            item
        };
        truth.set(RateField::Level, i64::from(level));
        // At most the first step books at the first instant.
        let mut now = T0;
        let mut view = truth.clone();
        let mut place = None;
        let mut immediate = 0;
        for _ in 0..(FIRST_STEP * 3) {
            if let Attempt::Booked { scheduled, .. } =
                attempt(&mut truth, &mut view, &mut place, request(Priority::Needed, 0, now))
                && scheduled == now
            {
                immediate += 1;
            }
        }
        prop_assert!(immediate <= FIRST_STEP, "{immediate} admissions at once after a quiet second");

        // Then steady demand, with refusals and quiet seconds: a step opens
        // only after the last was admitted whole and settled, and a refusal
        // or a quiet second returns to the first.
        let mut probe = None;
        for (advance_ms, kind) in events {
            now += advance_ms * MS + if kind == 0 { 1_500 * MS } else { 0 };
            let before = truth.clone();
            match kind {
                1 => {
                    if let Some(update) = plan_refusal(&truth, Refusal::Rate, now) {
                        prop_assert!(update.apply(&mut truth));
                    }
                }
                _ => match attempt(&mut truth, &mut view, &mut place, request(Priority::Needed, 0, now)) {
                    Attempt::Probe { until } => probe = Some(until),
                    Attempt::Booked { .. } | Attempt::Wait { .. } | Attempt::Contended => {}
                },
            }
            if let Some(until) = probe.take() {
                let probe = ProbeResult {
                    node: node(0),
                    until_us: until,
                    outcome: ProbeOutcome::Connected,
                    share: 1,
                };
                plan_probe_result(&truth, probe, now).apply(&mut truth);
            }
            let (from, to) = (before.get(RateField::Step), truth.get(RateField::Step));
            if to > from {
                prop_assert_eq!(to, from + 1);
                prop_assert!(before.get(RateField::StepAdmitted) >= step_size(from as u32) as i64);
                prop_assert!(before.get(RateField::StepAt) <= now - STEP_SETTLE_US);
            } else if to < from {
                prop_assert_eq!(to, 0);
            }
            if kind == 0 && truth.get(RateField::LastAdmit) == now && before.get(RateField::PauseUntil) == 0 {
                prop_assert_eq!(to, 0, "the step after a quiet second");
            }
        }
    }

    // Feature: dsql-healthy-connections, Property 3: The limit in use follows the latest successful read
    #[test]
    fn the_limit_in_use_follows_the_latest_successful_read(
        reads in vec(prop_oneof![
            (1_u32..100_000).prop_map(|limit| Some((limit, LimitSource::Cluster))),
            (1_u32..100_000).prop_map(|limit| Some((limit, LimitSource::Account))),
            Just(None),
        ], 0..60),
    ) {
        let mut limit = LimitInUse::default();
        let mut expected = (PUBLISHED_LIMIT, LimitSource::Default);
        let (mut warnings, mut runs, mut failing) = (0, 0, false);
        for read in reads {
            if limit.record(read) {
                warnings += 1;
            }
            match read {
                Some(value) => {
                    expected = value;
                    failing = false;
                }
                None => {
                    runs += usize::from(!failing);
                    failing = true;
                }
            }
            prop_assert_eq!((limit.limit(), limit.source()), expected);
        }
        prop_assert_eq!(warnings, runs, "one warning per run of failures");
    }
}

#[derive(Clone, Copy, Debug)]
enum CeilingEvent {
    Limit(u32, LimitSource),
    /// A `53300` while the fleet held this many percent of the ceiling.
    Refusal(i64),
    Recover,
}

fn ceiling_event() -> impl Strategy<Value = CeilingEvent> {
    prop_oneof![
        (
            100_u32..20_000,
            prop_oneof![Just(LimitSource::Account), Just(LimitSource::Cluster)]
        )
            .prop_map(|(limit, source)| CeilingEvent::Limit(limit, source)),
        (0_i64..=120).prop_map(CeilingEvent::Refusal),
        Just(CeilingEvent::Recover),
    ]
}

proptest! {
    #![proptest_config(cases())]

    // Feature: dsql-healthy-connections, Property 4: The ceiling stays within nine tenths and moves as refusals say
    #[test]
    fn the_ceiling_stays_within_nine_tenths_and_moves_as_refusals_say(
        initial_limit in 100_u32..20_000,
        events in vec((prop_oneof![0_i64..2_000, 55_000_i64..130_000], ceiling_event()), 1..80),
    ) {
        let mut item = CountItem::default();
        prop_assert!(plan_create(initial_limit, LimitSource::Default, 0, T0).apply(&mut item));
        let mut now = T0;
        for (advance_ms, event) in events {
            now += advance_ms * MS;
            let before = item.clone();
            let ceiling = before.get(CountField::Ceiling);
            match event {
                CeilingEvent::Limit(limit, source) => {
                    if let Some(update) = plan_limit(&item, limit, source, now) {
                        prop_assert!(update.apply(&mut item));
                    }
                    let lowered = ceiling_target(limit) < ceiling;
                    prop_assert_eq!(
                        item.get(CountField::Ceiling),
                        if lowered { ceiling_target(limit) } else { ceiling }
                    );
                }
                CeilingEvent::Refusal(percent) => {
                    let held = ceiling * percent / 100;
                    if let Some(update) = plan_count_refusal(&item, held, now) {
                        prop_assert!(update.apply(&mut item));
                    }
                    let recorded = before.get(CountField::LastCountRefusal) < now;
                    let falls = recorded && held < ceiling;
                    prop_assert_eq!(item.get(CountField::Ceiling), if falls { held } else { ceiling });
                }
                CeilingEvent::Recover => {
                    if let Some(update) = plan_ceiling_recovery(&item, now) {
                        prop_assert!(update.apply(&mut item));
                    }
                }
            }
            let raised = item.get(CountField::Ceiling) - ceiling;
            if raised > 0 {
                prop_assert!(matches!(event, CeilingEvent::Recover), "the ceiling rose on {event:?}");
                let since = before
                    .get(CountField::LastCountRefusal)
                    .max(before.get(CountField::CeilingAt));
                prop_assert!(now.saturating_sub(since) >= 60 * SECOND_US);
                prop_assert!(raised <= (before.get(CountField::Limit) / 20).max(1));
            }
            let limit = u32::try_from(item.get(CountField::Limit)).expect("a limit fits");
            prop_assert!(item.get(CountField::Ceiling) <= ceiling_target(limit));
            // With no allocations, `unallocated` is the ceiling.
            prop_assert_eq!(item.get(CountField::Unallocated), item.get(CountField::Ceiling));
        }
    }
}

#[derive(Clone, Copy, Debug)]
enum FleetOp {
    Allocate(usize, u32),
    Release(usize, u32),
    Open(usize),
    Close(usize),
    /// The node stopped: its connections closed with it, and its entry
    /// lapsed and was swept.
    Stop(usize),
    /// The node stopped after allocating and before recording it.
    CrashMidAllocation(usize, u32),
    /// A `53300` when the fleet held what it holds.
    Refusal,
    /// Time passes and the ceiling may recover.
    Recover,
    Limit(u32),
}

fn fleet_op() -> impl Strategy<Value = FleetOp> {
    prop_oneof![
        4 => (0_usize..6, 1_u32..80).prop_map(|(index, count)| FleetOp::Allocate(index, count)),
        2 => (0_usize..6, 1_u32..80).prop_map(|(index, count)| FleetOp::Release(index, count)),
        6 => (0_usize..6).prop_map(FleetOp::Open),
        2 => (0_usize..6).prop_map(FleetOp::Close),
        1 => (0_usize..6).prop_map(FleetOp::Stop),
        1 => (0_usize..6, 1_u32..80).prop_map(|(index, count)| FleetOp::CrashMidAllocation(index, count)),
        1 => Just(FleetOp::Refusal),
        1 => Just(FleetOp::Recover),
        1 => (50_u32..2_000).prop_map(FleetOp::Limit),
    ]
}

#[derive(Clone, Copy, Debug, Default)]
struct ModelNode {
    allocation: u32,
    held: u32,
}

proptest! {
    #![proptest_config(cases())]

    // Feature: dsql-healthy-connections, Property 9: The fleet stays within the ceiling
    #[test]
    fn the_fleet_stays_within_the_ceiling(
        limit in 50_u32..2_000,
        ops in vec(fleet_op(), 1..200),
    ) {
        let mut item = CountItem::default();
        prop_assert!(plan_create(limit, LimitSource::Default, 0, T0).apply(&mut item));
        let mut nodes = [Some(ModelNode::default()); 6];
        let mut lost = 0_i64;
        let mut now = T0;
        for op in ops {
            now += 10 * SECOND_US;
            match op {
                FleetOp::Allocate(index, count) => {
                    if let Some(model) = nodes[index].as_mut()
                        && plan_allocate(count).apply(&mut item)
                    {
                        model.allocation += count;
                    }
                }
                FleetOp::Release(index, count) => {
                    if let Some(model) = nodes[index].as_mut() {
                        let count = count.min(model.allocation);
                        // Retire idle connections first, then lower the
                        // allocation, then release it.
                        model.held = model.held.min(model.allocation - count);
                        model.allocation -= count;
                        prop_assert!(plan_release(count).apply(&mut item));
                    }
                }
                FleetOp::Open(index) => {
                    if let Some(model) = nodes[index].as_mut()
                        && model.held < model.allocation
                    {
                        model.held += 1;
                    }
                }
                FleetOp::Close(index) => {
                    if let Some(model) = nodes[index].as_mut() {
                        model.held = model.held.saturating_sub(1);
                    }
                }
                FleetOp::Stop(index) => {
                    if let Some(model) = nodes[index].take() {
                        prop_assert!(plan_release(model.allocation).apply(&mut item));
                    }
                }
                FleetOp::CrashMidAllocation(index, count) => {
                    if let Some(model) = nodes[index]
                        && plan_allocate(count).apply(&mut item)
                    {
                        lost += i64::from(count);
                        nodes[index] = None;
                        prop_assert!(plan_release(model.allocation).apply(&mut item));
                    }
                }
                FleetOp::Refusal => {
                    let held: i64 = nodes.iter().flatten().map(|model| i64::from(model.held)).sum();
                    if let Some(update) = plan_count_refusal(&item, held, now) {
                        prop_assert!(update.apply(&mut item));
                    }
                }
                FleetOp::Recover => {
                    if let Some(update) = plan_ceiling_recovery(&item, now + 60 * SECOND_US) {
                        prop_assert!(update.apply(&mut item));
                    }
                    now += 60 * SECOND_US;
                }
                FleetOp::Limit(limit) => {
                    if let Some(update) = plan_limit(&item, limit, LimitSource::Cluster, now) {
                        prop_assert!(update.apply(&mut item));
                    }
                }
            }
            let allocated: i64 = nodes.iter().flatten().map(|model| i64::from(model.allocation)).sum();
            let held: i64 = nodes.iter().flatten().map(|model| i64::from(model.held)).sum();
            let ceiling = item.get(CountField::Ceiling);
            let unallocated = item.get(CountField::Unallocated);
            prop_assert_eq!(unallocated, ceiling - allocated - lost);
            for model in nodes.iter().flatten() {
                prop_assert!(model.held <= model.allocation);
            }
            if unallocated >= 0 {
                prop_assert!(held <= ceiling, "the fleet holds {held} over a ceiling of {ceiling}");
            }
        }
    }
}

/// One node in a refresh simulation.
#[derive(Clone, Copy, Debug)]
struct RefreshNode {
    allocation: u32,
    usage: NodeUse,
}

/// One node's refresh, applied to the count item as `Ledger` applies it,
/// in a fleet whose live nodes' process maxima are `maxima`.
fn refresh(model: &mut RefreshNode, item: &mut CountItem, maxima: &[u32], now: i64) -> Decision {
    let fleet = Fleet::from_item(item, maxima);
    let decision = decide(model.allocation, model.usage, &fleet, now);
    let mark_until = mark_until_us(now, fleet.nodes);
    match decision {
        Decision::Keep => {}
        Decision::Allocate { count, short } => {
            if plan_allocate(count).apply(item) {
                model.allocation += count;
            }
            if short && let Some(update) = plan_mark(item, Mark::Short, mark_until) {
                update.apply(item);
            }
        }
        Decision::Mark(mark) => {
            if let Some(update) = plan_mark(item, mark, mark_until) {
                update.apply(item);
            }
        }
        Decision::Release(count) => {
            model.allocation -= count;
            model.usage.held = model.usage.held.min(model.allocation);
            plan_release(count).apply(item);
        }
    }
    decision
}

proptest! {
    #![proptest_config(cases())]

    // Feature: dsql-healthy-connections, Property 10: Every node reaches its fair share
    #[test]
    fn every_node_reaches_its_fair_share(
        ceiling_limit in 100_u32..5_000,
        shapes in vec((0_u32..=200, 0_u32..=100, prop::option::of(5_u32..400)), 2..10),
        phases in vec(0_i64..1_000, 10),
        orders in vec(any::<u64>(), 3),
    ) {
        let nodes = shapes.len() as u32;
        let ceiling = ceiling_target(ceiling_limit);
        let maxima: Vec<u32> = shapes.iter().map(|(_, _, most)| most.unwrap_or(u32::MAX)).collect();
        let fair_share = fair_share(ceiling, &maxima);
        // Allocations as generated, scaled down until they fit under the
        // ceiling; every node uses at most its fair share, and no more than
        // its process allows. A capped node may start above its maximum.
        let mut models: Vec<RefreshNode> = shapes
            .iter()
            .map(|(percent, in_use_percent, most)| {
                let most = most.unwrap_or(u32::MAX);
                let fair = fair_share.min(most);
                let allocation = (u64::from(fair) * u64::from(*percent) / 100) as u32;
                let in_use = ((u64::from(fair) * u64::from(*in_use_percent) / 100) as u32).min(allocation);
                RefreshNode {
                    allocation,
                    usage: NodeUse { held: allocation, in_use, waiting: 0, peak: in_use, most },
                }
            })
            .collect();
        let mut allocated: i64 = models.iter().map(|model| i64::from(model.allocation)).sum();
        while allocated > ceiling {
            for model in &mut models {
                model.allocation /= 2;
                model.usage.held = model.allocation;
                model.usage.in_use = model.usage.in_use.min(model.allocation);
                model.usage.peak = model.usage.in_use;
            }
            allocated = models.iter().map(|model| i64::from(model.allocation)).sum();
        }
        let mut item = CountItem::default();
        prop_assert!(plan_create(ceiling_limit, LimitSource::Default, allocated, T0).apply(&mut item));
        let interval = refresh_interval_us(nodes);
        for (round, order) in orders.iter().enumerate() {
            let mut schedule: Vec<(i64, usize)> = (0..models.len())
                .map(|index| (phases[index % phases.len()] * interval / 1_000, index))
                .collect();
            schedule.sort_by_key(|(phase, index)| (*phase, (*index as u64).wrapping_mul(*order) % 97));
            for (phase, index) in schedule {
                let now = T0 + round as i64 * interval + phase;
                refresh(&mut models[index], &mut item, &maxima, now);
            }
        }
        for model in &models {
            let fair = fair_share.min(model.usage.most);
            prop_assert!(model.allocation >= fair, "a node holds {} of a fair share of {fair}", model.allocation);
            prop_assert!(
                model.allocation <= model.usage.most.max(model.usage.in_use),
                "a node holds {} above the {} its process allows", model.allocation, model.usage.most
            );
        }
    }

    // Feature: dsql-healthy-connections, Property 10: Every node reaches its fair share
    #[test]
    fn a_capped_node_counts_only_for_its_maximum(
        ceiling in 0_i64..20_000,
        maxima in vec(prop_oneof![Just(u32::MAX), 0_u32..2_000], 1..40),
    ) {
        // The fair share is the largest that fits: what each node is given
        // fits under the ceiling, and what is left could not give every node
        // that wants more one more each.
        let fair = fair_share(ceiling, &maxima);
        let given: i64 = maxima.iter().map(|most| i64::from(fair.min(*most))).sum();
        prop_assert!(given <= ceiling.max(0), "shares of {given} over a ceiling of {ceiling}");
        let wanting = maxima.iter().filter(|most| **most > fair).count() as i64;
        if wanting > 0 {
            prop_assert!(
                ceiling.max(0) - given < wanting,
                "{} left over with {wanting} nodes wanting more", ceiling.max(0) - given
            );
        } else {
            prop_assert_eq!(fair, u32::MAX);
        }
        // With no process bounding any node, the share is the even split.
        let unbounded = vec![u32::MAX; maxima.len()];
        prop_assert_eq!(
            i64::from(fair_share(ceiling, &unbounded)),
            ceiling.max(0) / maxima.len() as i64
        );
    }

    // Feature: dsql-healthy-connections, Property 11: Demand moves only spare connections
    #[test]
    fn demand_moves_only_spare_connections(
        allocation in 0_u32..400,
        held_percent in 0_u32..=100,
        in_use_percent in 0_u32..=100,
        peak_percent in 0_u32..=100,
        waiting in prop_oneof![Just(0_u32), 1_u32..50],
        ceiling in 0_i64..4_000,
        unallocated in -500_i64..500,
        nodes in 1_u32..20,
        short_ms in -2_000_i64..2_000,
        want_ms in -2_000_i64..2_000,
        most in prop_oneof![Just(u32::MAX), 0_u32..400],
    ) {
        let held = allocation * held_percent / 100;
        let in_use = held * in_use_percent / 100;
        let peak = (held * peak_percent / 100).max(in_use);
        let usage = NodeUse { held, in_use, waiting, peak, most };
        let mut item = CountItem::default();
        item.set(CountField::Ceiling, ceiling);
        item.set(CountField::Unallocated, unallocated);
        item.set(CountField::ShortUntil, T0 + short_ms * MS);
        item.set(CountField::WantUntil, T0 + want_ms * MS);
        let mut maxima = vec![u32::MAX; nodes as usize - 1];
        maxima.push(most);
        let fleet = Fleet::from_item(&item, &maxima);
        let fair = fleet.share_for(most);
        let above_most = allocation > most;
        let decision = decide(allocation, usage, &fleet, T0);
        let short = fleet.short_until_us > T0;
        let want = fleet.want_until_us > T0;
        match decision {
            Decision::Release(count) => {
                prop_assert!(short || want || unallocated < 0 || above_most, "released for no reason");
                prop_assert!(count <= allocation.saturating_sub(fair.max(in_use)), "released used or fair connections");
                if !short && unallocated >= 0 && !above_most {
                    prop_assert!(allocation - count >= peak, "released below its own recent peak");
                }
            }
            Decision::Mark(Mark::Want) => {
                prop_assert!(unallocated <= 0, "marked wanting with connections unallocated");
                prop_assert!(allocation < most, "marked wanting beyond what its process allows");
            }
            Decision::Allocate { count, .. } => {
                prop_assert!(i64::from(count) <= unallocated.max(0));
                prop_assert!(
                    u64::from(allocation) + u64::from(count) <= u64::from(most),
                    "allocated beyond what its process allows"
                );
            }
            Decision::Keep | Decision::Mark(Mark::Short) => {}
        }
        if above_most && in_use < allocation {
            prop_assert!(
                matches!(decision, Decision::Release(_)),
                "kept {allocation} with a process maximum of {most}: {decision:?}"
            );
        }
        if waiting > 0 && in_use >= held && allocation >= fair && allocation < most && unallocated > 0 {
            let releases = matches!(decision, Decision::Release(_));
            prop_assert!(
                releases || matches!(decision, Decision::Allocate { .. }),
                "callers wait beside unallocated connections: {decision:?}"
            );
        }
    }

    // Feature: dsql-healthy-connections, Property 12: A lapsed entry's allocation is released once
    #[test]
    fn a_lapsed_entrys_allocation_is_released_once(
        allocation in 0_u32..500,
        reads in vec(0_usize..4, 1..8),
        renew_at in prop::option::of(0_usize..8),
    ) {
        let lapsed = node(9);
        let expires = T0 - SECOND_US;
        let entry = NodeEntry { node: lapsed, allocation, usage: NodeUse::default(), expires_us: expires };
        let mut shard = ShardItem::default();
        prop_assert!(EntryUpdate::Register(entry).apply(&mut shard));
        let mut item = CountItem::default();
        prop_assert!(plan_create(1_000, LimitSource::Default, i64::from(allocation), T0).apply(&mut item));
        let unallocated = item.get(CountField::Unallocated);
        // Each sweeper reads the shard, then sweeps what it read; a renewal
        // may come between the reads.
        let mut sweeps: Vec<Sweep> = Vec::new();
        for (step, sweeper) in reads.iter().enumerate() {
            if renew_at == Some(step) {
                let renewed = NodeEntry { expires_us: T0 + 30 * SECOND_US, ..entry };
                EntryUpdate::Renew(renewed).apply(&mut shard);
            }
            sweeps.extend(plan_sweeps(shard.entries.values(), node(*sweeper), T0));
        }
        let mut released = 0;
        for sweep in sweeps {
            if sweep.remove.apply(&mut shard) {
                prop_assert!(plan_release(sweep.release).apply(&mut item));
                released += 1;
            }
        }
        prop_assert!(released <= 1, "the allocation was released {released} times");
        let swept = !shard.entries.contains_key(&lapsed);
        prop_assert_eq!(swept, released == 1);
        prop_assert_eq!(
            item.get(CountField::Unallocated),
            unallocated + if swept { i64::from(allocation) } else { 0 }
        );
    }

    // Feature: dsql-healthy-connections, Property 13: Out of reach, a node keeps to its share
    #[test]
    fn out_of_reach_a_node_keeps_to_its_share(
        seen in open_item(),
        nodes in 1_u32..20,
        allocation in 0_u32..200,
        held in 0_u32..200,
        events in vec((0_i64..50_000, priority(), 0_u8..30), 1..300),
    ) {
        let mut local = LocalLedger::new(&seen, nodes);
        let share = Pace::of(&seen, nodes);
        let mut held = held;
        let mut now = T0;
        let mut times = Vec::new();
        let (mut granted, mut probes, mut pauses) = (0, 0, 0);
        let mut probe = None;
        for (advance_us, priority, kind) in events {
            now += advance_us;
            if kind == 0 {
                let paused = local.item().get(RateField::PauseUntil) != 0;
                local.refused(Refusal::Rate, now);
                if !paused && local.item().get(RateField::PauseUntil) != 0 {
                    pauses += 1;
                }
                continue;
            }
            // The reads may go on while other calls fail. They refill nothing.
            if kind == 1 {
                local.keep_up(&seen, nodes);
                continue;
            }
            if let Some(until) = probe.take() {
                local.probe_result(node(0), until, ProbeOutcome::Connected, now);
            }
            match local.admit(priority, node(0), now, held, allocation) {
                LocalAdmission::Granted { scheduled_us, probe_until_us } => {
                    prop_assert!(held < allocation, "opened past its last allocation");
                    prop_assert!(paused_until(local.item(), scheduled_us).is_none());
                    held += 1;
                    granted += 1;
                    // The probe is the one connection opened outside the
                    // bucket: one per pause, after a second with none.
                    if probe_until_us.is_some() {
                        probes += 1;
                    } else {
                        times.push(scheduled_us);
                    }
                    probe = probe_until_us;
                }
                LocalAdmission::Full => prop_assert!(held >= allocation),
                LocalAdmission::Wait { .. } => {}
            }
        }
        prop_assert!(probes <= pauses, "{probes} probes for {pauses} pauses");
        within_pace(&mut times, share.interval_us, i64::from(share.burst))?;
        prop_assert_eq!((local.uncharged(), local.charged()), (granted, 0));
        local.charge(granted);
        prop_assert_eq!((local.uncharged(), local.charged()), (0, granted));
        // Once the store answers, the fleet's item pays for every booking.
        let mut fleet = seen.clone();
        let arrival = fleet.get(RateField::Arrival).max(now);
        prop_assert!(plan_charge(&fleet, granted, now).apply(&mut fleet));
        prop_assert_eq!(
            fleet.get(RateField::Arrival) - arrival,
            i64::from(granted) * Pace::of(&seen, 1).interval_us
        );
        // A node that never read the fleet has allocated nothing, so it opens
        // nothing.
        let mut unread = LocalLedger::new(&RateItem::default(), 1);
        prop_assert_eq!(
            unread.admit(Priority::Needed, node(0), T0, 0, 0),
            LocalAdmission::Full
        );
    }

    // Feature: dsql-healthy-connections, Property 29: A wrong count is corrected once
    #[test]
    fn a_wrong_count_is_corrected_once(
        allocations in vec(0_u32..900, 1..8),
        error in prop_oneof![-500_i64..0, 1_i64..500],
        moves in vec((0_usize..8, 1_u32..50, any::<bool>()), 0..20),
    ) {
        let mut entries: Vec<NodeEntry> = allocations
            .iter()
            .enumerate()
            .map(|(index, allocation)| registered(index, *allocation))
            .collect();
        let allocated: i64 = allocations.iter().copied().map(i64::from).sum();
        let mut item = CountItem::default();
        prop_assert!(
            plan_create(10_000, LimitSource::Default, allocated + error, T0).apply(&mut item)
        );
        let mut seen: Vec<Option<Miscount>> = vec![None; entries.len()];
        for look in 1..=STEADY_LOOKS {
            for miscount in &mut seen {
                let earlier = miscount.take();
                if let Some(earlier) = &earlier {
                    prop_assert_eq!(earlier.correction(), None, "before look {}", look);
                }
                *miscount = Miscount::look(earlier, &item, &entries);
            }
            for entry in &mut entries {
                entry.expires_us += SECOND_US;
            }
        }
        // Every node sends its correction, and allocations move in between.
        let mut moves = moves.into_iter();
        let mut corrected = 0;
        for miscount in seen {
            let miscount = miscount.expect("the count is still wrong");
            let correction = miscount.correction();
            corrected += u32::from(correction.expect("three looks agree").apply(&mut item));
            for (index, count, allocates) in moves.by_ref().take(3) {
                let index = index % entries.len();
                let entry = &mut entries[index];
                if allocates && plan_allocate(count).apply(&mut item) {
                    entry.allocation += count;
                } else if !allocates {
                    let count = count.min(entry.allocation);
                    entry.allocation -= count;
                    prop_assert!(plan_release(count).apply(&mut item));
                }
            }
        }
        prop_assert_eq!(corrected, 1);
        prop_assert_eq!(Miscount::look(None, &item, &entries), None);
    }

    // Feature: dsql-healthy-connections, Property 24: Item writes stay under DynamoDB's per-item limit
    #[test]
    fn item_writes_stay_under_dynamodbs_per_item_limit(nodes in 1_u32..=1_000, level in 0..=LEVEL_MAX) {
        let writes = item_writes(nodes, Pace::learned(level).rate, ADMISSION_ATTEMPTS);
        prop_assert!(writes.rate_item < 1_000.0, "{writes:?}");
        prop_assert!(writes.count_item < 1_000.0, "{writes:?}");
        prop_assert!(writes.shard_item < 1_000.0, "{writes:?}");
    }
}

fn registered(index: usize, allocation: u32) -> NodeEntry {
    NodeEntry {
        node: node(index),
        allocation,
        usage: NodeUse::default(),
        expires_us: T0 + 30 * SECOND_US,
    }
}

/// After how many looks a correction is due, and how much it returns, when the
/// count is off by `differences` in turn, over and over, and one node allocates
/// at every look. `None` if it never is within 1,000.
fn corrected_while_moving(differences: &[i64]) -> Option<(u32, i64)> {
    let mut seen = None;
    (0..1_000).find_map(|look| {
        let entry = registered(0, look);
        let difference = differences[look as usize % differences.len()];
        let mut item = CountItem::default();
        let allocated = i64::from(entry.allocation) + difference;
        assert!(plan_create(10_000, LimitSource::Default, allocated, T0).apply(&mut item));
        seen = Miscount::look(seen.take(), &item, [&entry]);
        let correction = seen.as_ref()?.correction()?;
        let before = item.get(CountField::Unallocated);
        assert!(correction.apply(&mut item));
        Some((look + 1, item.get(CountField::Unallocated) - before))
    })
}

/// A move under way takes from the count, so it can look like missing
/// connections, and can hide ones that are counted twice.
#[test]
fn a_few_looks_prove_connections_counted_twice_and_only_all_of_them_missing_ones() {
    assert_eq!(corrected_while_moving(&[90, 40, 60]), Some((31, 40)));
    assert_eq!(corrected_while_moving(&[90, 40, 60, 0]), None);
    assert_eq!(corrected_while_moving(&[-40, -10, -25]), Some((5, -10)));
    assert_eq!(corrected_while_moving(&[-40, -10, 5]), Some((7, -10)));
    assert_eq!(corrected_while_moving(&[-40, 5, 0, 9, 0]), Some((21, -40)));
    // A rare one is a read that caught a move halfway.
    assert_eq!(corrected_while_moving(&[-40, 0, 0, 0, 0, 0, 0, 0]), None);
}

/// The time also changes with a correction, after which the earlier looks say
/// nothing.
#[test]
fn a_changed_ceiling_time_starts_the_looks_again() {
    let mut entry = registered(0, 60);
    let mut seen = None;
    for changed in [0, 0, 1, 1, 1] {
        assert_eq!(seen.as_ref().and_then(Miscount::correction), None);
        let mut item = CountItem::default();
        assert!(plan_create(10_000, LimitSource::Default, 100, T0 + changed).apply(&mut item));
        entry.expires_us += SECOND_US;
        seen = Miscount::look(seen, &item, [&entry]);
    }
    assert!(seen.unwrap().correction().is_some());
}

/// A count item 40 connections short of its ceiling, last changed at `at`, and the
/// correction that three looks at it agree on.
fn short_since(at: i64) -> (CountItem, Update<CountField>) {
    let mut item = CountItem::default();
    assert!(plan_create(10_000, LimitSource::Default, 100, T0).apply(&mut item));
    let fall = plan_count_refusal(&item, 5_000, at).unwrap();
    assert!(fall.apply(&mut item));
    let mut entry = registered(0, 60);
    let mut seen = None;
    for _ in 0..STEADY_LOOKS {
        entry.expires_us += SECOND_US;
        seen = Miscount::look(seen, &item, [&entry]);
    }
    (item, seen.unwrap().correction().unwrap())
}

#[test]
fn a_correction_does_not_put_off_the_ceilings_rise() {
    let fell = T0 + SECOND_US;
    let (mut item, correction) = short_since(fell);
    assert!(correction.apply(&mut item));
    // A microsecond later than without it.
    let due = fell + 60 * SECOND_US + 1;
    assert!(plan_ceiling_recovery(&item, due - 1).is_none());
    let rise = plan_ceiling_recovery(&item, due).unwrap();
    assert!(rise.apply(&mut item));
    assert_eq!(item.get(CountField::Ceiling), 5_500);
}

/// Two nodes send the same correction, and the ceiling changes before both or
/// between them, at the very time that the item then holds.
#[test]
fn a_ceiling_change_in_the_same_microsecond_lets_a_correction_apply_once() {
    for (before, after) in [(true, false), (false, true), (true, true)] {
        let at = T0 + SECOND_US;
        let (mut item, correction) = short_since(at);
        let missing = |item: &CountItem| {
            item.get(CountField::Ceiling) - item.get(CountField::Unallocated) - 60
        };
        let lower = |item: &mut CountItem, limit| {
            let now = item.get(CountField::CeilingAt);
            let change = plan_limit(item, limit, LimitSource::Cluster, now).unwrap();
            assert!(change.apply(item));
            assert_eq!(item.get(CountField::CeilingAt), now);
            assert_eq!(item.get(CountField::Ceiling), ceiling_target(limit));
        };
        assert_eq!(missing(&item), 40);
        if before {
            lower(&mut item, 4_000);
        }
        assert!(correction.apply(&mut item));
        assert_eq!(missing(&item), 0);
        if after {
            lower(&mut item, 2_000);
        }
        assert!(!correction.apply(&mut item));
        assert_eq!(missing(&item), 0);
    }
}

/// A node that has not written its entry since may still be between two writes.
#[test]
fn a_silent_node_holds_a_correction_back_until_it_writes_or_is_swept() {
    let mut item = CountItem::default();
    assert!(plan_create(10_000, LimitSource::Default, 100, T0).apply(&mut item));
    let (mut renewing, silent) = (registered(0, 60), registered(1, 0));
    let mut look = |seen: Option<Miscount>, silent: Option<NodeEntry>| {
        renewing.expires_us += SECOND_US;
        Miscount::look(seen, &item, [renewing].iter().chain(&silent))
    };
    let mut seen = None;
    for _ in 0..20 {
        seen = look(seen, Some(silent));
        assert_eq!(seen.as_ref().unwrap().correction(), None);
    }
    let renewed = NodeEntry {
        expires_us: silent.expires_us + 1,
        ..silent
    };
    for last in [Some(renewed), None] {
        let seen = look(seen.clone(), last);
        assert_eq!(seen.as_ref().unwrap().correction(), None);
        let last = last.map(|last| NodeEntry {
            expires_us: last.expires_us + 1,
            ..last
        });
        let seen = look(seen, last).unwrap();
        assert!(seen.correction().is_some());
        assert_eq!(seen.difference, 40);
    }
}

#[test]
fn a_pause_doubles_to_its_longest() {
    let lengths: Vec<i64> = (0..8).map(pause_length_us).collect();
    assert_eq!(
        lengths,
        [1, 2, 4, 8, 16, 30, 30, 30].map(|seconds| seconds * SECOND_US)
    );
}

#[test]
fn the_learned_pace_halves_per_level_to_its_floor() {
    let paces: Vec<(f64, u32)> = (0..=LEVEL_MAX + 1)
        .map(|level| {
            let pace = Pace::learned(level);
            (pace.rate, pace.burst)
        })
        .collect();
    assert_eq!(
        paces,
        [
            (90.0, 900),
            (45.0, 450),
            (22.5, 225),
            (11.25, 112),
            (5.625, 56),
            (2.8125, 28),
            (1.40625, 14),
            (1.0, 10),
            (1.0, 10),
        ]
    );
    assert_eq!(Pace::learned(0).interval_us, 11_111);
}

#[test]
fn an_unused_update_is_not_a_policy() {
    // The policy builds every update through `Update::new`; an empty one
    // holds on anything and changes nothing.
    let mut item = CountItem::default();
    assert!(Update::<CountField>::new().apply(&mut item));
    assert_eq!(item, CountItem::default());
}

/// A rate item at level 5 (an interval of 355,556 µs and a learned burst of
/// 28) in its first step, whose whole step was admitted a second or more
/// ago, with one node at the front of `priority`'s line and one behind it.
fn line_at_level_five(priority: Priority, now: i64, arrival: i64, front_until: i64) -> RateItem {
    let mut item = RateItem::default();
    item.set(RateField::Level, 5);
    item.set(RateField::Step, 0);
    item.set(RateField::StepAdmitted, i64::from(FIRST_STEP));
    item.set(RateField::StepAt, now - 7 * SECOND_US);
    item.set(RateField::LastAdmit, now - 100 * MS);
    item.set(RateField::Arrival, arrival);
    item.set(RateField::LineEnd(priority), 2);
    item.set(RateField::FrontUntil(priority), front_until);
    item
}

fn in_line(priority: Priority, index: usize, now: i64, place: i64) -> Request {
    Request {
        place: Some(place),
        ..request(priority, index, now)
    }
}

#[test]
fn a_front_waiting_on_a_spent_burst_asks_again_within_half_a_grace() {
    // Its step is still filling and its slot is 1.4 s away; a step that
    // opens meanwhile could bring its lapse sooner than that.
    let now = T0 + 5 * SECOND_US;
    let mut item = line_at_level_five(Priority::Rotation, now, now + 2_822_224, now + SECOND_US);
    item.set(RateField::StepAdmitted, 5);
    match plan_admission(&item, in_line(Priority::Rotation, 0, now, 1)) {
        AdmissionPlan::Wait {
            until_us,
            hold: Hold::Spent,
        } => assert_eq!(until_us, now + FRONT_GRACE_US / 2),
        other => panic!("the front should wait for its slot: {other:?}"),
    }
}

#[test]
fn a_step_that_only_a_booking_would_open_does_not_lapse_the_front() {
    // At the step the item holds the front's slot is out of reach; the next
    // step, which the front would open by booking, has had it within reach
    // for seconds. The front's deadline has passed.
    let now = T0 + 7 * SECOND_US;
    let item = line_at_level_five(Priority::Refill, now, now + 3_400_000, now - 100 * MS);
    let plan = plan_admission(&item, in_line(Priority::Refill, 1, now, 2));
    assert!(
        matches!(
            plan,
            AdmissionPlan::Wait {
                hold: Hold::Behind,
                ..
            }
        ),
        "{plan:?}"
    );
    // The front books by the step it opens.
    let front = plan_admission(&item, in_line(Priority::Refill, 0, now, 1));
    assert!(matches!(front, AdmissionPlan::Book(_)), "{front:?}");
}

#[test]
fn a_level_that_has_just_fallen_does_not_lapse_the_front() {
    // The level fell back 200 ms ago; by the faster pace the front's slot
    // has been within reach for seconds, but not by the pace before it.
    let now = T0 + 7 * SECOND_US;
    let mut item = line_at_level_five(Priority::Refill, now, now, now - 100 * MS);
    item.set(RateField::LevelAt, now - 200 * MS);
    let plan = plan_admission(&item, in_line(Priority::Refill, 1, now, 2));
    assert!(
        matches!(
            plan,
            AdmissionPlan::Wait {
                hold: Hold::Behind,
                ..
            }
        ),
        "{plan:?}"
    );
    // A grace after the fall, a front that stopped asking lapses.
    let later = now + 800 * MS;
    let plan = plan_admission(&item, in_line(Priority::Refill, 1, later, 2));
    assert!(matches!(plan, AdmissionPlan::Skip(_)), "{plan:?}");
}

/// While only writes fail, a node still reads the fleet's item at each refresh,
/// and no node can write there how its probe ended.
#[test]
fn out_of_reach_a_node_heeds_its_own_refusals_and_the_fleets() {
    let quiet = RateItem::default();
    let mut refused = RateItem::default();
    let refusal = plan_refusal(&refused, Refusal::Rate, T0).unwrap();
    assert!(refusal.apply(&mut refused));

    let mut own = LocalLedger::new(&quiet, 4);
    own.refused(Refusal::Rate, T0);
    own.keep_up(&quiet, 4);
    let mut others = LocalLedger::new(&quiet, 4);
    others.keep_up(&refused, 4);
    for local in [&mut own, &mut others] {
        assert_eq!(level_of(local.item()), 1);
        let until_us = T0 + PAUSE_FIRST_US;
        let hold = Hold::Paused;
        assert_eq!(
            local.admit(Priority::Needed, node(0), T0, 0, 1),
            LocalAdmission::Wait { until_us, hold }
        );
        let probe = local.admit(Priority::Needed, node(0), until_us, 0, 1);
        let LocalAdmission::Granted {
            probe_until_us: Some(probe_until_us),
            ..
        } = probe
        else {
            panic!("{probe:?}")
        };
        local.probe_result(node(0), probe_until_us, ProbeOutcome::Connected, until_us);
        local.keep_up(&refused, 4);
        assert_eq!(local.item().get(RateField::PauseUntil), 0);
    }
}
