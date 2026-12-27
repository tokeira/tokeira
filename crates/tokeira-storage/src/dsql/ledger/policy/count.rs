//! The count half of the ledger's policy: how many connections each node may
//! hold.
//!
//! DSQL refuses a connect with SQLSTATE `53300` once a cluster holds its
//! connection limit, 10,000 by default and adjustable per account or per
//! cluster. The fleet keeps to a ceiling of nine tenths of the limit, leaving
//! a tenth for connections the ledger never books, and lowers the ceiling to
//! what it held when DSQL refuses a connect below it.
//!
//! Counting every connection on one item would cost a write for each open
//! and each close. Instead each node holds an *allocation*, a number of
//! connections it may hold, and the count item `dsql_connect_count#{endpoint}`
//! holds `unallocated`: the ceiling less every node's allocation. A node
//! allocates with one conditional update that keeps `unallocated` from going
//! negative, releases with one addition, and holds no more connections than
//! its allocation. So while `unallocated` is not negative, the fleet holds no
//! more than the ceiling. When the ceiling falls, `unallocated` falls with it,
//! below zero if need be, and nodes above their fair share release until it
//! is not.
//!
//! Each node keeps an entry in one of `NODE_SHARDS` shard items, renewed each
//! refresh. An entry not renewed by the time it expires has lapsed: its node
//! stopped or stalled, and any node that reads it releases its allocation
//! once.
//!
//! An allocation moves in two writes, and a process can end or an answer be
//! lost between them, which leaves `unallocated` wrong. Each refresh compares
//! it with the entries, and corrects a difference that stays (see
//! [`Miscount`]).
//!
//! Every function here is pure, like the rate half's: it takes the time and
//! a node's view, and returns decisions and conditional updates.

use std::collections::BTreeMap;

use super::{
    super::item::{Check, Effect, Field, Item, Update},
    rate::{BUDGET_TENTHS, NodeId, SECOND_US},
};

/// DSQL's default connection limit per cluster, from its published quotas,
/// used until a quota read succeeds.
pub(crate) const PUBLISHED_LIMIT: u32 = 10_000;
/// After this long with no `53300`, the ceiling rises by one step.
pub(crate) const CEILING_RECOVERY_US: i64 = 60 * SECOND_US;
/// The ceiling rises by a twentieth of the limit at a time: back to nine
/// tenths within ten minutes of a fall to half.
pub(crate) const CEILING_STEP_PARTS: u32 = 20;
/// Shard items holding node entries. At 64, a fleet of 1,000 nodes puts
/// about 16 entries in each, about 1 KB.
pub(crate) const NODE_SHARDS: u32 = 64;
/// The count item's writes stay under this many a second however large the
/// fleet, because the refresh interval grows with it.
pub(crate) const REFRESHES_PER_SECOND: u32 = 200;
/// The shortest refresh interval.
pub(crate) const REFRESH_FLOOR_US: i64 = SECOND_US;
/// An entry lapses after this long without renewal at least, so a process
/// paused by its host is not taken for dead.
pub(crate) const LAPSE_FLOOR_US: i64 = 30 * SECOND_US;
/// An entry lapses after this many refresh intervals without renewal.
pub(crate) const LAPSE_REFRESHES: i64 = 3;
/// A node below its fair share, or with callers waiting, marks the count item
/// for this many refresh intervals, so every other node refreshes once within
/// it.
pub(crate) const MARK_REFRESHES: i64 = 2;

/// The count item's attributes.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) enum CountField {
    /// `limit`: the cluster connection limit in use.
    Limit,
    /// `limit_source`: where the limit came from (see [`LimitSource`]).
    LimitSource,
    /// `ceiling`: the most the fleet holds.
    Ceiling,
    /// `ceiling_at_us`: when the ceiling last changed, and a microsecond more
    /// for each correction of `unallocated` since.
    CeilingAt,
    /// `last_53300_us`: the latest count refusal.
    LastCountRefusal,
    /// `unallocated`: the ceiling less every node's allocation.
    Unallocated,
    /// `short_until_us`: a node below its fair share wants connections
    /// allocated until then.
    ShortUntil,
    /// `want_until_us`: a node whose callers wait wants connections allocated
    /// until then.
    WantUntil,
}

impl Field for CountField {
    const ALL: &'static [Self] = &[
        Self::Limit,
        Self::LimitSource,
        Self::Ceiling,
        Self::CeilingAt,
        Self::LastCountRefusal,
        Self::Unallocated,
        Self::ShortUntil,
        Self::WantUntil,
    ];

    fn attribute(self) -> &'static str {
        match self {
            Self::Limit => "limit",
            Self::LimitSource => "limit_source",
            Self::Ceiling => "ceiling",
            Self::CeilingAt => "ceiling_at_us",
            Self::LastCountRefusal => "last_53300_us",
            Self::Unallocated => "unallocated",
            Self::ShortUntil => "short_until_us",
            Self::WantUntil => "want_until_us",
        }
    }

    fn missing(self) -> i64 {
        match self {
            Self::CeilingAt | Self::LastCountRefusal | Self::ShortUntil | Self::WantUntil => {
                i64::MIN
            }
            Self::Limit | Self::LimitSource | Self::Ceiling | Self::Unallocated => 0,
        }
    }
}

/// The count item.
pub(crate) type CountItem = Item<CountField>;

/// Where the cluster connection limit in use came from.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) enum LimitSource {
    /// No quota read has succeeded: DSQL's published default.
    Default,
    /// The account's value, for a cluster with no value of its own.
    Account,
    /// The cluster's own value.
    Cluster,
}

impl LimitSource {
    pub(crate) fn raw(self) -> i64 {
        match self {
            Self::Default => 0,
            Self::Account => 1,
            Self::Cluster => 2,
        }
    }

    pub(crate) fn from_raw(raw: i64) -> Self {
        match raw {
            1 => Self::Account,
            2 => Self::Cluster,
            _ => Self::Default,
        }
    }

    /// The metrics label.
    pub(crate) fn label(self) -> &'static str {
        match self {
            Self::Default => "default",
            Self::Account => "account",
            Self::Cluster => "cluster",
        }
    }
}

/// The ceiling a limit allows: nine tenths of it.
pub(crate) fn ceiling_target(limit: u32) -> i64 {
    i64::from(limit) * i64::from(BUDGET_TENTHS) / 10
}

/// The cluster connection limit in use on one node, which follows the
/// latest successful quota read.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct LimitInUse {
    limit: u32,
    source: LimitSource,
    failing: bool,
}

impl Default for LimitInUse {
    /// DSQL's published default, until a read succeeds.
    fn default() -> Self {
        Self {
            limit: PUBLISHED_LIMIT,
            source: LimitSource::Default,
            failing: false,
        }
    }
}

impl LimitInUse {
    pub(crate) fn limit(&self) -> u32 {
        self.limit
    }

    pub(crate) fn source(&self) -> LimitSource {
        self.source
    }

    /// Record one quota read: its limit and source, or `None` when it failed.
    /// A failure keeps the last value read. Returns whether to warn, which is
    /// once for each run of failures, at its first.
    pub(crate) fn record(&mut self, read: Option<(u32, LimitSource)>) -> bool {
        match read {
            Some((limit, source)) => {
                self.limit = limit;
                self.source = source;
                self.failing = false;
                false
            }
            None => !std::mem::replace(&mut self.failing, true),
        }
    }
}

/// The update creating a missing count item, from the limit in use and the sum
/// of every entry's allocation, lapsed entries included, because a sweep adds
/// theirs to `unallocated`. It applies only while the item is still missing, so
/// two nodes creating it at once create it once.
pub(crate) fn plan_create(
    limit: u32,
    source: LimitSource,
    allocated: i64,
    now_us: i64,
) -> Update<CountField> {
    let ceiling = ceiling_target(limit);
    Update::new()
        .check(Check::Absent(CountField::Ceiling))
        .effect(Effect::Set(CountField::Limit, i64::from(limit)))
        .effect(Effect::Set(CountField::LimitSource, source.raw()))
        .effect(Effect::Set(CountField::Ceiling, ceiling))
        .effect(Effect::Set(CountField::CeilingAt, now_us))
        .effect(Effect::Set(CountField::Unallocated, ceiling - allocated))
}

/// The update allocating `count` connections, while `unallocated` covers
/// them.
pub(crate) fn plan_allocate(count: u32) -> Update<CountField> {
    Update::new()
        .check(Check::Present(CountField::Ceiling))
        .check(Check::AtLeast(CountField::Unallocated, i64::from(count)))
        .effect(Effect::Add(CountField::Unallocated, -i64::from(count)))
}

/// The update by which a node whose entry lapsed while it still held
/// connections allocates them again, whether or not `unallocated` covers
/// them: the connections exist, and the fleet evens out around them.
pub(crate) fn plan_register(count: u32) -> Update<CountField> {
    Update::new()
        .check(Check::Present(CountField::Ceiling))
        .effect(Effect::Add(CountField::Unallocated, -i64::from(count)))
}

/// The update releasing `count` connections of an allocation.
pub(crate) fn plan_release(count: u32) -> Update<CountField> {
    Update::new()
        .check(Check::Present(CountField::Ceiling))
        .effect(Effect::Add(CountField::Unallocated, i64::from(count)))
}

/// What a node that wants connections allocated asks of the others.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Mark {
    /// It holds less than its fair share.
    Short,
    /// Its callers wait with every connection in use.
    Want,
}

impl Mark {
    fn field(self) -> CountField {
        match self {
            Self::Short => CountField::ShortUntil,
            Self::Want => CountField::WantUntil,
        }
    }
}

/// The update marking the count item until `until_us`, or `None` when it is
/// already marked at least that long. A mark is only ever lengthened.
pub(crate) fn plan_mark(seen: &CountItem, mark: Mark, until_us: i64) -> Option<Update<CountField>> {
    let field = mark.field();
    (seen.get(field) < until_us).then(|| {
        Update::new()
            .check(Check::Present(CountField::Ceiling))
            .check(Check::Below(field, until_us))
            .effect(Effect::Set(field, until_us))
    })
}

/// The update recording a `53300` when the fleet held `fleet_held` by the
/// refusing node's latest view, or `None` when the item already says it.
///
/// A refusal while the fleet holds fewer than the ceiling means the cluster
/// is fuller than the ledger knows, so the ceiling falls to what the fleet
/// held, and `unallocated` with it. A refusal at or above the ceiling only
/// records when it came, which holds the ceiling's recovery back.
pub(crate) fn plan_count_refusal(
    seen: &CountItem,
    fleet_held: i64,
    now_us: i64,
) -> Option<Update<CountField>> {
    let ceiling = seen.get(CountField::Ceiling);
    let last = seen.get(CountField::LastCountRefusal);
    if !seen.has(CountField::Ceiling) || last >= now_us {
        return None;
    }
    let mut update = Update::new()
        .check(Check::Equals(CountField::LastCountRefusal, last))
        .effect(Effect::Set(CountField::LastCountRefusal, now_us));
    let fallen = fleet_held.max(0);
    if fallen < ceiling {
        update = update
            .check(Check::Equals(CountField::Ceiling, ceiling))
            .effect(Effect::Set(CountField::Ceiling, fallen))
            .effect(Effect::Set(CountField::CeilingAt, now_us))
            .effect(Effect::Add(CountField::Unallocated, fallen - ceiling));
    }
    Some(update)
}

/// The update raising the ceiling by one step towards nine tenths of the
/// limit, when `CEILING_RECOVERY_US` has passed since both the last `53300`
/// and the ceiling's last change.
pub(crate) fn plan_ceiling_recovery(seen: &CountItem, now_us: i64) -> Option<Update<CountField>> {
    let limit = u32::try_from(seen.get(CountField::Limit)).unwrap_or(0);
    let target = ceiling_target(limit);
    let ceiling = seen.get(CountField::Ceiling);
    let ceiling_at = seen.get(CountField::CeilingAt);
    let last = seen.get(CountField::LastCountRefusal);
    if !seen.has(CountField::Ceiling)
        || ceiling >= target
        || now_us.saturating_sub(ceiling_at.max(last)) < CEILING_RECOVERY_US
    {
        return None;
    }
    let step = (i64::from(limit) / i64::from(CEILING_STEP_PARTS)).max(1);
    let raised = (ceiling + step).min(target);
    Some(
        Update::new()
            .check(Check::Equals(CountField::Ceiling, ceiling))
            .check(Check::Equals(CountField::CeilingAt, ceiling_at))
            .check(Check::Equals(CountField::LastCountRefusal, last))
            .effect(Effect::Set(CountField::Ceiling, raised))
            .effect(Effect::Set(CountField::CeilingAt, now_us))
            .effect(Effect::Add(CountField::Unallocated, raised - ceiling)),
    )
}

/// The update recording a limit read from the cluster's quota that differs
/// from the item's, or `None` when it does not.
///
/// A lowered limit lowers the ceiling at once if the ceiling is above its new
/// target. A raised one is reached through the ceiling's stepped rise, so a
/// raised quota is used within minutes but never all at once.
pub(crate) fn plan_limit(
    seen: &CountItem,
    limit: u32,
    source: LimitSource,
    now_us: i64,
) -> Option<Update<CountField>> {
    let stored = seen.get(CountField::Limit);
    if !seen.has(CountField::Ceiling)
        || (stored == i64::from(limit) && seen.get(CountField::LimitSource) == source.raw())
    {
        return None;
    }
    let ceiling = seen.get(CountField::Ceiling);
    let target = ceiling_target(limit);
    let mut update = Update::new()
        .check(Check::Equals(CountField::Limit, stored))
        .check(Check::Equals(CountField::Ceiling, ceiling))
        .effect(Effect::Set(CountField::Limit, i64::from(limit)))
        .effect(Effect::Set(CountField::LimitSource, source.raw()));
    if ceiling > target {
        update = update
            .effect(Effect::Set(CountField::Ceiling, target))
            .effect(Effect::Set(CountField::CeilingAt, now_us))
            .effect(Effect::Add(CountField::Unallocated, target - ceiling));
    }
    Some(update)
}

/// What a node reports about its connections, for its entry.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct NodeUse {
    /// Connections it holds.
    pub(crate) held: u32,
    /// Of those, the ones checked out.
    pub(crate) in_use: u32,
    /// Callers waiting for a connection.
    pub(crate) waiting: u32,
    /// The most in use at once recently.
    pub(crate) peak: u32,
    /// The most connections its process allows now; `u32::MAX` when nothing
    /// bounds them, and for an entry written before entries carried it.
    pub(crate) most: u32,
}

impl Default for NodeUse {
    /// A node that has reported nothing yet: it holds nothing and its process
    /// bounds nothing, so it counts for a full share until its first report.
    fn default() -> Self {
        Self {
            held: 0,
            in_use: 0,
            waiting: 0,
            peak: 0,
            most: u32::MAX,
        }
    }
}

/// One node's entry in its shard item.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct NodeEntry {
    pub(crate) node: NodeId,
    pub(crate) allocation: u32,
    pub(crate) usage: NodeUse,
    /// When the entry lapses unless renewed.
    pub(crate) expires_us: i64,
}

impl NodeEntry {
    pub(crate) fn lapsed(&self, now_us: i64) -> bool {
        self.expires_us < now_us
    }
}

/// The shard item holding a node's entry.
pub(crate) fn shard_of(node: NodeId) -> u32 {
    (node.raw().unsigned_abs() % u64::from(NODE_SHARDS)) as u32
}

/// How often each node refreshes in a fleet of `nodes`: once a second, or
/// less often in a large fleet, so the count item takes at most
/// `REFRESHES_PER_SECOND` writes a second.
pub(crate) fn refresh_interval_us(nodes: u32) -> i64 {
    let spread = i64::from(nodes) * SECOND_US / i64::from(REFRESHES_PER_SECOND);
    spread.max(REFRESH_FLOOR_US)
}

/// How long an entry stands without renewal before it lapses.
pub(crate) fn lapse_us(nodes: u32) -> i64 {
    (LAPSE_REFRESHES * refresh_interval_us(nodes)).max(LAPSE_FLOOR_US)
}

/// Until when a node's mark stands.
pub(crate) fn mark_until_us(now_us: i64, nodes: u32) -> i64 {
    now_us + MARK_REFRESHES * refresh_interval_us(nodes)
}

/// The fair share of `ceiling`: what a node whose process does not bound it
/// may hold, where `maxima` are the live nodes' process maxima, this node's
/// included.
///
/// The ceiling is shared evenly, except that a node never counts for more
/// than its maximum: a node whose maximum is no more than an even share is
/// given its maximum and the rest is shared among the others, smallest
/// maximum first, so a small host neither strands connections the fleet could
/// hold nor lowers the share of a large one. Each node so given its maximum
/// leaves the others at least as much each as before, which is why taking them
/// smallest first ends with the largest share that fits. It is `u32::MAX`
/// when every node is given its maximum.
pub(crate) fn fair_share(ceiling: i64, maxima: &[u32]) -> u32 {
    let mut maxima = maxima.to_vec();
    maxima.sort_unstable();
    let mut left = ceiling.max(0);
    let mut sharing = i64::try_from(maxima.len()).unwrap_or(i64::MAX);
    if sharing == 0 {
        return u32::try_from(left).unwrap_or(u32::MAX);
    }
    for most in maxima {
        let level = left / sharing;
        if i64::from(most) > level {
            return u32::try_from(level).unwrap_or(u32::MAX);
        }
        left -= i64::from(most);
        sharing -= 1;
    }
    u32::MAX
}

/// The fleet as one node's latest refresh saw it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Fleet {
    pub(crate) ceiling: i64,
    pub(crate) unallocated: i64,
    /// Live entries, this node's included.
    pub(crate) nodes: u32,
    pub(crate) short_until_us: i64,
    pub(crate) want_until_us: i64,
    /// The fair share: see [`fair_share`].
    pub(crate) fair_share: u32,
    /// Live entries whose process holds them below [`Self::fair_share`],
    /// this node's included.
    pub(crate) capped: u32,
}

impl Fleet {
    /// The fleet from its count item and the process maxima of its live
    /// nodes, this node's included.
    pub(crate) fn from_item(item: &CountItem, maxima: &[u32]) -> Self {
        let ceiling = item.get(CountField::Ceiling);
        let fair_share = fair_share(ceiling, maxima);
        let count = |nodes: usize| u32::try_from(nodes).unwrap_or(u32::MAX);
        Self {
            ceiling,
            unallocated: item.get(CountField::Unallocated),
            nodes: count(maxima.len()).max(1),
            short_until_us: item.get(CountField::ShortUntil),
            want_until_us: item.get(CountField::WantUntil),
            fair_share,
            capped: count(maxima.iter().filter(|most| **most < fair_share).count()),
        }
    }

    /// What a node whose process allows at most `most` allocates up to: its
    /// fair share, or that maximum if it is lower.
    pub(crate) fn share_for(&self, most: u32) -> u32 {
        self.fair_share.min(most)
    }
}

/// What a node's refresh does with its allocation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Decision {
    Keep,
    /// Allocate `count` more connections; `short` also marks the count item,
    /// because fewer were unallocated than the node's fair share needs.
    Allocate {
        count: u32,
        short: bool,
    },
    /// Mark the count item and allocate nothing.
    Mark(Mark),
    /// Release this many connections of the allocation, retiring idle ones
    /// first if the node holds more than its allocation would then allow.
    Release(u32),
}

/// A node's refresh decision, from its allocation, its use and its view of
/// the fleet.
///
/// Allocations move only for a reason: the ceiling fell below them, a node is
/// below its fair share, its process allows less than it holds, or callers
/// wait with every connection in use. Idle connections are never released
/// for being idle, because an idle connection costs nothing. A node releases
/// only connections it does not use, and only above its fair share; for a
/// node whose callers wait, also above its own recent peak, so connections
/// move to waiting callers only from a node that has not needed them lately.
/// A node never allocates past what its process allows.
pub(crate) fn decide(allocation: u32, usage: NodeUse, fleet: &Fleet, now_us: i64) -> Decision {
    let fair = fleet.share_for(usage.most);
    let unallocated = u32::try_from(fleet.unallocated.max(0)).unwrap_or(u32::MAX);
    let unused_above_fair = allocation.saturating_sub(fair.max(usage.in_use));

    if fleet.unallocated < 0 {
        // The ceiling fell: cover this node's share of the shortfall from
        // connections it does not use above its fair share.
        let shortfall = fleet.unallocated.unsigned_abs();
        let share = shortfall.div_ceil(u64::from(fleet.nodes.max(1)));
        let count = u32::try_from(share)
            .unwrap_or(u32::MAX)
            .min(unused_above_fair);
        if count > 0 {
            return Decision::Release(count);
        }
    }
    if allocation > usage.most {
        // The process allows less than the node was given, so what it cannot
        // hold goes back for the others, except connections still in use,
        // which the reservoir retires as they come back.
        let count = allocation - usage.most.max(usage.in_use);
        if count > 0 {
            return Decision::Release(count);
        }
    }
    if allocation < fair {
        let wanted = fair - allocation;
        let count = wanted.min(unallocated);
        return match count {
            0 => Decision::Mark(Mark::Short),
            count => Decision::Allocate {
                count,
                short: count < wanted,
            },
        };
    }
    if usage.waiting > 0 && usage.in_use >= usage.held && allocation < usage.most {
        if unallocated > 0 {
            return Decision::Allocate {
                count: usage
                    .waiting
                    .min(fair.max(1))
                    .min(unallocated)
                    .min(usage.most - allocation),
                short: false,
            };
        }
        return Decision::Mark(Mark::Want);
    }
    if fleet.short_until_us > now_us && unused_above_fair > 0 {
        return Decision::Release(unused_above_fair);
    }
    if fleet.want_until_us > now_us {
        let count = allocation.saturating_sub(fair.max(usage.in_use).max(usage.peak));
        if count > 0 {
            return Decision::Release(count);
        }
    }
    Decision::Keep
}

/// The most writes a second each item takes, at most, for a fleet of `nodes`
/// pacing at `rate` connections a second with `attempts` conditional updates
/// an admission may spend. The design's write budget per item, checked by
/// the policy tests.
#[cfg(test)]
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) struct ItemWrites {
    pub(crate) rate_item: f64,
    pub(crate) count_item: f64,
    pub(crate) shard_item: f64,
}

/// Bounds on each item's writes a second. The rate item takes every
/// admission's attempts plus one write a second for each kind of rarer
/// change (a pause, a probe and its result, a step, a level); the count item
/// one change per node per refresh and, in the one that corrects a wrong count,
/// one correction, plus as many for the rarer changes; a
/// shard item its nodes' renewals, taking the worst case in which every node
/// hashes to it.
#[cfg(test)]
pub(crate) fn item_writes(nodes: u32, rate: f64, attempts: u32) -> ItemWrites {
    const RARE_CHANGES_PER_SECOND: f64 = 5.0;
    let refreshes_per_second =
        f64::from(nodes) * SECOND_US as f64 / refresh_interval_us(nodes) as f64;
    ItemWrites {
        rate_item: rate * f64::from(attempts) + RARE_CHANGES_PER_SECOND,
        count_item: 2.0 * refreshes_per_second + RARE_CHANGES_PER_SECOND,
        shard_item: refreshes_per_second,
    }
}

/// One shard item's node entries.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct ShardItem {
    pub(crate) entries: BTreeMap<NodeId, NodeEntry>,
}

/// A conditional change to one entry in a shard item.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum EntryUpdate {
    /// Replace the node's entry, only while it exists: a node whose entry
    /// lapsed and was swept must allocate again before it re-registers.
    Renew(NodeEntry),
    /// Add the node's entry, only while it does not exist.
    Register(NodeEntry),
    /// Remove a lapsed entry, only while its expiry is the one the sweeping
    /// node read, so a renewal in between keeps it.
    Remove { node: NodeId, expires_us: i64 },
}

impl EntryUpdate {
    pub(crate) fn node(&self) -> NodeId {
        match self {
            Self::Renew(entry) | Self::Register(entry) => entry.node,
            Self::Remove { node, .. } => *node,
        }
    }

    /// Apply the change if its condition holds; report whether it did.
    pub(crate) fn apply(&self, shard: &mut ShardItem) -> bool {
        match *self {
            Self::Renew(entry) => match shard.entries.get_mut(&entry.node) {
                Some(stored) => {
                    *stored = entry;
                    true
                }
                None => false,
            },
            Self::Register(entry) => {
                if shard.entries.contains_key(&entry.node) {
                    return false;
                }
                shard.entries.insert(entry.node, entry);
                true
            }
            Self::Remove { node, expires_us } => {
                let lapsed = shard
                    .entries
                    .get(&node)
                    .is_some_and(|entry| entry.expires_us == expires_us);
                if lapsed {
                    shard.entries.remove(&node);
                }
                lapsed
            }
        }
    }
}

/// Releasing one lapsed entry's allocation: remove the entry and add its
/// allocation to `unallocated`, in one transaction, so the allocation is
/// released exactly once however many nodes sweep the same entry.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Sweep {
    pub(crate) shard: u32,
    pub(crate) remove: EntryUpdate,
    pub(crate) release: u32,
}

/// The sweeps for every lapsed entry among `entries`, other than `me`'s.
pub(crate) fn plan_sweeps<'a>(
    entries: impl IntoIterator<Item = &'a NodeEntry>,
    me: NodeId,
    now_us: i64,
) -> Vec<Sweep> {
    entries
        .into_iter()
        .filter(|entry| entry.node != me && entry.lapsed(now_us))
        .map(|entry| Sweep {
            shard: shard_of(entry.node),
            remove: EntryUpdate::Remove {
                node: entry.node,
                expires_us: entry.expires_us,
            },
            release: entry.allocation,
        })
        .collect()
}

/// A count that doesn't add up, as one node's refreshes in a row have seen it:
/// `unallocated` and the entries' allocations don't come to the ceiling.
///
/// That is normal while a node is between the two writes that move its
/// allocation, and for good when the second write never comes (its process
/// ended) or when the first applied twice or without its node knowing it (its
/// answer was lost). A look can't tell the two apart, and neither can it trust
/// itself to have read the count and the entries at the same moment. So a node
/// corrects only what several looks agree on:
///
/// - After [`STEADY_LOOKS`] between which every node wrote its entry and none
///   changed its allocation. A node writes its entry after each move, with the
///   new allocation, and writes nothing until its last write is answered or
///   given up. So at the middle look no node was between two writes, except as
///   below, and the difference seen then is an error.
/// - When allocations never rest that long, after [`MOVING_LOOKS`] in a row that
///   find connections missing. A node that was between two writes since the
///   first look has lapsed by then, and is swept before the correction.
/// - Or after [`DOUBLED_LOOKS`], among as many looks, that find more connections
///   than there are. A node between two writes never looks like that, because
///   it takes connections out of the count before it records them, and records
///   a release before it returns them. It can hide the error from a look, so
///   the looks need not follow each other. What can look like that is a read
///   that caught one item before a change and the other after it. A node's own
///   moves rarely allow it, because their two writes are a round trip apart. A
///   sweep or a departure changes both items at once, so a read that took the
///   entry before it and the count after shows that whole allocation twice.
///
/// The correction is the smallest difference of all the looks, so that it takes
/// no move for a part of the error. A few moves pass for missing connections all
/// the same:
///
/// - A node that registers again after a lapse has no entry between its two
///   writes, so nothing shows that it has not finished.
/// - A node that stalls while it releases has none either, once it is swept.
/// - A node whose release fails at the count item records it at each refresh,
///   and takes that back when the write has failed. Looks that never fall in
///   between see it renew the lowered allocation.
/// - In a large fleet, or with a slow table, different nodes in turn can be
///   between two writes at every single look.
///
/// The move's own second write then comes on top of the correction, and more
/// connections are unallocated than there are. That is an error like any other:
/// the next looks find it and take it back.
///
/// A node may assume very little between its read and the correction: others go
/// on allocating, releasing and sweeping. None of that matters, because each
/// such move changes `unallocated` and the allocations alike and leaves the
/// error as it was. Only another node's correction takes it away, and
/// [`Self::correction`] applies only if there was none.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Miscount {
    /// The difference nearest to zero of the looks that found one. Above zero,
    /// connections are missing: allocated to no node. Below, more are
    /// unallocated than there are.
    pub(crate) difference: i64,
    /// Looks since the first that found it, that one included.
    looks: u32,
    /// How many of them found it.
    found: u32,
    /// Looks since an allocation last changed, each counted only once every
    /// node had written its entry since the one before.
    steady: u32,
    /// `ceiling_at_us` at every look.
    ceiling_at_us: i64,
    /// The entries at the latest look that `steady` counts.
    entries: BTreeMap<NodeId, NodeEntry>,
}

/// The looks that tell an error from a move while allocations rest: one to
/// compare with on either side of the one that counts.
pub(crate) const STEADY_LOOKS: u32 = 3;
/// The looks that tell them apart while allocations move. They span thirty
/// refresh intervals, which is a lapse at least ([`lapse_us`]).
pub(crate) const MOVING_LOOKS: u32 = 31;
/// Of so many looks, those that must find more connections than there are. Even
/// if one look in a hundred caught a move halfway, five of 31 would do so only
/// about once in 70,000 times.
pub(crate) const DOUBLED_LOOKS: u32 = 5;

impl Miscount {
    /// What a refresh that read `count` and `entries` makes of them, after what
    /// `earlier` ones saw: nothing once a look adds up.
    pub(crate) fn look<'a>(
        earlier: Option<Self>,
        count: &CountItem,
        entries: impl IntoIterator<Item = &'a NodeEntry>,
    ) -> Option<Self> {
        if !count.has(CountField::Ceiling) {
            return None;
        }
        let entries: BTreeMap<_, _> = entries
            .into_iter()
            .map(|entry| (entry.node, *entry))
            .collect();
        let allocated: i64 = entries
            .values()
            .map(|entry| i64::from(entry.allocation))
            .sum();
        let difference =
            count.get(CountField::Ceiling) - count.get(CountField::Unallocated) - allocated;
        let first = Self {
            difference,
            looks: 1,
            found: 1,
            steady: 1,
            ceiling_at_us: count.get(CountField::CeilingAt),
            entries,
        };
        // A changed time may mean another node's correction, after which the
        // earlier looks say nothing.
        let Some(earlier) = earlier.filter(|earlier| earlier.ceiling_at_us == first.ceiling_at_us)
        else {
            return (difference != 0).then_some(first);
        };
        let looks = earlier.looks + 1;
        if earlier.difference.signum() != difference.signum() {
            // This shows that none are missing, but a move under way may hide
            // some that are counted twice.
            return if earlier.difference < 0 && looks < MOVING_LOOKS {
                Some(Self {
                    looks,
                    steady: 0,
                    ..earlier
                })
            } else {
                (difference != 0).then_some(first)
            };
        }
        let nearest = if difference > 0 {
            difference.min(earlier.difference)
        } else {
            difference.max(earlier.difference)
        };
        let found = earlier.found + 1;
        let before = |entry: &NodeEntry| earlier.entries.get(&entry.node);
        let moved = first
            .entries
            .values()
            .any(|entry| before(entry).is_none_or(|before| before.allocation != entry.allocation));
        let silent = first
            .entries
            .values()
            .any(|entry| before(entry).is_some_and(|before| before.expires_us == entry.expires_us));
        let steady = if moved { 1 } else { earlier.steady + 1 };
        Some(if silent && !moved {
            Self {
                difference: nearest,
                looks,
                found,
                ..earlier
            }
        } else {
            Self {
                difference: nearest,
                looks,
                found,
                steady,
                ..first
            }
        })
    }

    /// The update that corrects `unallocated`, once the looks suffice.
    ///
    /// Several nodes find the same error at about the same time. Each sends
    /// this, and it applies once: it checks that `ceiling_at_us` is what every
    /// look read, and moves it on. To check `unallocated` instead would not do,
    /// because allocations after the first correction may bring it back to the
    /// value a slower node read. The same check refuses the client's second try
    /// when the answer to the first was lost.
    ///
    /// The time moves on by a microsecond and not to now, because the ceiling's
    /// next rise counts from it ([`plan_ceiling_recovery`]) and need not wait
    /// for a correction. A change of the ceiling writes its own node's time
    /// there. That may be the value a correction wrote, which is harmless: the
    /// ceiling and `unallocated` change alike. Only a clock that is seconds
    /// behind, at the one microsecond that an older correction still checks,
    /// could let that one apply as well, and the next looks would take it back.
    pub(crate) fn correction(&self) -> Option<Update<CountField>> {
        let at = self.ceiling_at_us.saturating_add(1);
        let needed = if self.difference > 0 {
            MOVING_LOOKS
        } else {
            DOUBLED_LOOKS
        };
        (self.steady >= STEADY_LOOKS || self.found >= needed).then(|| {
            Update::new()
                .check(Check::Present(CountField::Ceiling))
                .check(Check::Equals(CountField::CeilingAt, self.ceiling_at_us))
                .effect(Effect::Set(CountField::CeilingAt, at))
                .effect(Effect::Add(CountField::Unallocated, self.difference))
        })
    }
}
