//! The process's own limits on the DSQL connections a node holds.
//!
//! Every DSQL connection costs the process one open file and some memory. A
//! node told to hold its fair share of the cluster could exhaust either, and
//! both failures are far worse than holding fewer connections: a full file
//! table refuses the gRPC listener's next `accept`, and exhausted memory
//! brings the OOM killer. So the reservoir holds at most what this module
//! allows, and the node says so when that keeps it below its fair share.
//!
//! Two rules bound the connections. Each leaves the process as much headroom
//! as everything other than DSQL connections uses, measured while it runs:
//!
//! - **open files**: `limit − 2 × other files`;
//! - **memory**: `(limit − 2 × other memory) ÷ the cost of one connection`.
//!
//! The arithmetic ([`allowance`]) is pure, so it is tested over any limits.
//! Reading the process is the only I/O: the soft open-file limit through
//! `rustix`, the files in use from `/proc/self/fd` (or `/dev/fd`), the memory
//! limit from cgroup v2's `memory.max` or else the host's `MemTotal`, and the
//! resident set from `/proc/self/status`. Where the engine cannot read a
//! memory limit, as on macOS, it applies no memory bound and says so once.
//!
//! The cost of one connection is measured, never configured: the slope of the
//! resident set against connections held, over spans of [`COST_SPAN`]
//! connections as the reservoir fills. The largest slope seen is kept, so the
//! estimate errs high: toward fewer connections, away from the OOM killer.

use std::sync::{
    Mutex, PoisonError,
    atomic::{AtomicU64, Ordering},
};

use anyhow::{Result, bail};
use rustix::process::{Resource, Rlimit, getrlimit, setrlimit};

use super::config::MIN_TARGET;

/// Connections opened between two samples of the resident set. Over a single
/// connection the slope would be mostly allocator noise; ten is the fleet's
/// first burst step, so a filling reservoir crosses a span within seconds.
pub(crate) const COST_SPAN: u64 = 10;

/// The open-file hard limit at which the open-file rule leaves a node room
/// for its fair share of a cluster's 10,000 connections and everything else.
pub(crate) const RECOMMENDED_OPEN_FILES: u64 = 65_536;

/// Where the operator documentation says what the engine needs from its host.
pub(crate) const HOST_NEEDS: &str = "docs/architecture/060-connection-management.md, \
                                     \"What the Engine Needs Where It Runs\"";

const MIB: u64 = 1024 * 1024;

/// A process limit that bounds the DSQL connections a node holds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ProcessLimitKind {
    /// The soft open-file limit.
    OpenFiles,
    /// The cgroup's memory limit, or the host's memory.
    Memory,
}

impl ProcessLimitKind {
    /// The value of the held gauge's `limited_by` label.
    pub(crate) const fn label(self) -> &'static str {
        match self {
            Self::OpenFiles => "open_files",
            Self::Memory => "memory",
        }
    }

    fn describe(self, value: u64) -> String {
        match self {
            Self::OpenFiles => format!("the open-file limit of {value}"),
            Self::Memory => format!("the memory limit of {} MiB", value / MIB),
        }
    }

    fn remedy(self) -> String {
        match self {
            Self::OpenFiles => format!(
                "raise the process's hard open-file limit to at least {RECOMMENDED_OPEN_FILES} \
                 (`ulimit -Hn`, `LimitNOFILE=` in a systemd unit, or the container's `nofile` \
                 ulimit)"
            ),
            Self::Memory => "give the process more memory".to_owned(),
        }
    }
}

/// One reading of the process. `None` is a value the engine could not read,
/// or an open-file limit that is unlimited.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Readings {
    /// The soft open-file limit.
    pub(crate) open_file_limit: Option<u64>,
    /// Files open now, DSQL connections included.
    pub(crate) files_in_use: Option<u64>,
    /// The memory limit, in bytes.
    pub(crate) memory_limit: Option<u64>,
    /// The resident set, in bytes.
    pub(crate) memory_in_use: Option<u64>,
}

/// The most connections the process allows, and the limit that sets it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Allowance {
    /// `u64::MAX` when no limit bounds the connections.
    pub(crate) max: u64,
    /// The binding limit and its value; `None` when nothing bounds them.
    pub(crate) limited_by: Option<(ProcessLimitKind, u64)>,
}

impl Allowance {
    /// Nothing bounds the connections.
    pub(crate) const UNBOUNDED: Self = Self {
        max: u64::MAX,
        limited_by: None,
    };
}

/// The most connections `readings` allow a process that holds `held`, at
/// `cost` bytes a connection (`None` until measured, when only the open-file
/// rule applies).
///
/// Each rule leaves free at least as much as everything else uses: holding
/// `max` connections, `other + max ≤ limit − other`. A process whose other
/// use already passes half a limit is allowed none.
pub(crate) fn allowance(readings: Readings, held: u64, cost: Option<u64>) -> Allowance {
    let files = readings
        .open_file_limit
        .zip(readings.files_in_use)
        .map(|(limit, in_use)| {
            // A count taken while a connection closes can see fewer files
            // than connections held; other use is never below zero.
            let other = in_use.saturating_sub(held);
            (
                limit.saturating_sub(other.saturating_mul(2)),
                (ProcessLimitKind::OpenFiles, limit),
            )
        });
    let memory = match (readings.memory_limit, readings.memory_in_use, cost) {
        (Some(limit), Some(in_use), Some(cost)) if cost > 0 => {
            let other = in_use.saturating_sub(held.saturating_mul(cost));
            Some((
                limit.saturating_sub(other.saturating_mul(2)) / cost,
                (ProcessLimitKind::Memory, limit),
            ))
        }
        _ => None,
    };
    let bound = match (files, memory) {
        (Some(files), Some(memory)) => Some(if memory.0 < files.0 { memory } else { files }),
        (files, memory) => files.or(memory),
    };
    bound.map_or(Allowance::UNBOUNDED, |(max, limit)| Allowance {
        max,
        limited_by: Some(limit),
    })
}

/// The error for a process whose limits allow fewer than one connection for
/// each operation class, or `None` when it may start.
fn start_refusal(allowance: Allowance) -> Option<String> {
    let needed = u64::try_from(MIN_TARGET).unwrap_or(u64::MAX);
    if allowance.max >= needed {
        return None;
    }
    let (kind, value) = allowance.limited_by?;
    Some(format!(
        "{} allows {} DSQL connections, fewer than the {needed} a node needs, one for each \
         operation class. To start, {}; see {HOST_NEEDS}",
        kind.describe(value),
        allowance.max,
        kind.remedy()
    ))
}

/// Which limit, if any, holds the node below `fair_share` after `allowance`,
/// and whether that is news. A warning marks each time a limit starts holding
/// the node below its share, or another limit takes over; none repeats while
/// the same limit keeps holding it.
fn below_share(
    previous: Option<ProcessLimitKind>,
    allowance: Allowance,
    fair_share: u64,
) -> (Option<ProcessLimitKind>, bool) {
    match allowance.limited_by {
        Some((kind, _)) if allowance.max < fair_share => (Some(kind), previous != Some(kind)),
        _ => (None, false),
    }
}

/// The slope of the resident set against connections held, over spans of at
/// least [`COST_SPAN`] connections opened. The largest slope seen is the
/// cost; a span over which the resident set did not grow says nothing.
#[derive(Debug, Default)]
struct CostMeter {
    base: Option<(u64, u64)>,
    largest: Option<u64>,
}

impl CostMeter {
    fn sample(&mut self, held: u64, resident: u64) {
        match self.base {
            Some((base_held, base_resident)) if held >= base_held.saturating_add(COST_SPAN) => {
                let slope = resident.saturating_sub(base_resident) / (held - base_held);
                if slope > 0 {
                    self.largest = Some(self.largest.map_or(slope, |largest| largest.max(slope)));
                }
                self.base = Some((held, resident));
            }
            // Connections were retired: a span measures only connections
            // opened, so it starts again from here.
            Some((base_held, _)) if held < base_held => self.base = Some((held, resident)),
            Some(_) => {}
            None => self.base = Some((held, resident)),
        }
    }

    const fn cost(&self) -> Option<u64> {
        self.largest
    }
}

#[derive(Debug, Default)]
struct State {
    cost: CostMeter,
    below: Option<ProcessLimitKind>,
}

/// The process's limits on its DSQL connections, read each time they are
/// asked for: other use changes while the engine runs.
#[derive(Debug)]
pub(crate) struct ProcessLimits {
    read: fn() -> Readings,
    /// A bound tests set in place of a host's limits, `u64::MAX` for none.
    /// Always none outside tests.
    cap: AtomicU64,
    state: Mutex<State>,
}

impl ProcessLimits {
    /// Raise the soft open-file limit to the hard limit, then read the limits.
    ///
    /// Refuses a process whose limits allow fewer than one connection for each
    /// operation class, naming the limit, its value and how to raise it. Only
    /// the open-file rule can refuse here: the memory rule needs a cost, and
    /// the cost is measured as connections open.
    pub(crate) fn start() -> Result<Self> {
        raise_open_file_limit();
        let readings = read_process();
        if readings.memory_limit.is_none() {
            tracing::info!(
                "no memory limit is readable on this host (neither cgroup v2 nor /proc), so DSQL \
                 connections are bounded by the open-file limit only"
            );
        }
        Self::starting(read_process, readings)
    }

    fn starting(read: fn() -> Readings, readings: Readings) -> Result<Self> {
        if let Some(refusal) = start_refusal(allowance(readings, 0, None)) {
            bail!(refusal);
        }
        Ok(Self {
            read,
            cap: AtomicU64::new(u64::MAX),
            state: Mutex::new(State::default()),
        })
    }

    /// Limits that allow at most `most` connections, as a small host would,
    /// for tests of a node held below its fair share.
    #[cfg(any(test, feature = "dsql-integration"))]
    pub(crate) fn capped(most: u64) -> Self {
        Self {
            read: Readings::default,
            cap: AtomicU64::new(most),
            state: Mutex::new(State::default()),
        }
    }

    /// Change the bound of [`Self::capped`] limits, as other use growing or
    /// shrinking on a host would.
    #[cfg(test)]
    pub(crate) fn set_cap_for_tests(&self, most: u64) {
        self.cap.store(most, Ordering::Release);
    }

    /// The most connections the process allows while it holds `held`, and the
    /// limit that sets it. Each call also samples the cost of a connection.
    pub(crate) fn max_connections(&self, held: u64) -> Allowance {
        let readings = (self.read)();
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(resident) = readings.memory_in_use {
            state.cost.sample(held, resident);
        }
        let allowed = allowance(readings, held, state.cost.cost());
        match self.cap.load(Ordering::Acquire) {
            cap if cap < allowed.max => Allowance {
                max: cap,
                limited_by: allowed.limited_by,
            },
            _ => allowed,
        }
    }

    /// Warn once when `allowance` holds the node below `fair_share`, naming
    /// the limit, its value, the connections it allows and the fair share.
    pub(crate) fn note_fair_share(&self, allowance: Allowance, fair_share: u64) {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let (below, news) = below_share(state.below, allowance, fair_share);
        state.below = below;
        drop(state);
        if let (true, Some((kind, value))) = (news, allowance.limited_by) {
            tracing::warn!(
                limit = kind.label(),
                value,
                allowed = allowance.max,
                fair_share,
                "{} allows this node {} DSQL connections, below its fair share of {}. To hold \
                 its share, {}; see {HOST_NEEDS}",
                kind.describe(value),
                allowance.max,
                fair_share,
                kind.remedy()
            );
        }
    }
}

/// Raise the soft open-file limit to the hard limit. Some hosts refuse: macOS
/// will not set an unlimited soft limit for open files even where the hard
/// limit is unlimited. The soft limit then stays as it was, and the open-file
/// rule reads it.
fn raise_open_file_limit() {
    let limit = getrlimit(Resource::Nofile);
    if limit.current == limit.maximum {
        return;
    }
    let raised = Rlimit {
        current: limit.maximum,
        maximum: limit.maximum,
    };
    if let Err(error) = setrlimit(Resource::Nofile, raised) {
        tracing::info!(
            %error,
            soft = ?limit.current,
            hard = ?limit.maximum,
            "could not raise the open-file soft limit to the hard limit"
        );
    }
}

fn read_process() -> Readings {
    Readings {
        open_file_limit: getrlimit(Resource::Nofile).current,
        files_in_use: count_open_files(),
        memory_limit: cgroup_memory_max().or_else(host_memory),
        memory_in_use: resident_set(),
    }
}

fn count_open_files() -> Option<u64> {
    let listing = ["/proc/self/fd", "/dev/fd"]
        .into_iter()
        .find_map(|path| std::fs::read_dir(path).ok())?;
    // The listing holds one file open itself.
    Some(
        u64::try_from(listing.count())
            .unwrap_or(u64::MAX)
            .saturating_sub(1),
    )
}

/// cgroup v2's `memory.max` for this process's group: the `0::` line of
/// `/proc/self/cgroup` names it. `max` (no limit) does not parse, and reads as
/// no cgroup limit.
fn cgroup_memory_max() -> Option<u64> {
    let groups = std::fs::read_to_string("/proc/self/cgroup").ok()?;
    let group = groups.lines().find_map(|line| line.strip_prefix("0::"))?;
    std::fs::read_to_string(format!("/sys/fs/cgroup{group}/memory.max"))
        .ok()?
        .trim()
        .parse()
        .ok()
}

fn host_memory() -> Option<u64> {
    kib_field(&std::fs::read_to_string("/proc/meminfo").ok()?, "MemTotal:")
}

fn resident_set() -> Option<u64> {
    kib_field(
        &std::fs::read_to_string("/proc/self/status").ok()?,
        "VmRSS:",
    )
}

/// A `name   1234 kB` line of a `/proc` file, in bytes.
fn kib_field(text: &str, name: &str) -> Option<u64> {
    let value = text.lines().find_map(|line| line.strip_prefix(name))?;
    let kib: u64 = value.trim().strip_suffix("kB")?.trim().parse().ok()?;
    kib.checked_mul(1024)
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;

    fn readings(files: Option<(u64, u64)>, memory: Option<(u64, u64)>) -> Readings {
        Readings {
            open_file_limit: files.map(|(limit, _)| limit),
            files_in_use: files.map(|(_, in_use)| in_use),
            memory_limit: memory.map(|(limit, _)| limit),
            memory_in_use: memory.map(|(_, in_use)| in_use),
        }
    }

    // Feature: dsql-healthy-connections, Property 21: Process limits are respected
    proptest! {
        #![proptest_config(ProptestConfig::with_cases(256))]

        #[test]
        fn process_limits_are_respected(
            file_limit in 1u64..200_000,
            other_files in 0u64..100_000,
            memory_limit in 1u64..(64 * 1024 * MIB),
            other_memory in 0u64..(32 * 1024 * MIB),
            cost in 1u64..(8 * MIB),
            held in 0u64..20_000,
            with_files: bool,
            with_memory: bool,
            fair_shares in proptest::collection::vec(0u64..20_000, 1..12),
        ) {
            let reading = readings(
                with_files.then_some((file_limit, other_files + held)),
                with_memory.then_some((memory_limit, other_memory + held * cost)),
            );
            let allowed = allowance(reading, held, Some(cost));

            // Holding the maximum leaves free at least what everything else uses.
            if allowed.max > 0 && with_files {
                prop_assert!(other_files + allowed.max + other_files <= file_limit);
            }
            if allowed.max > 0 && with_memory {
                prop_assert!(other_memory + allowed.max * cost + other_memory <= memory_limit);
            }
            prop_assert_eq!(allowed.max == u64::MAX, !with_files && !with_memory);

            // Startup is refused exactly when the maximum is below five.
            let at_start = allowance(reading, 0, None);
            let refusal = start_refusal(at_start);
            prop_assert_eq!(refusal.is_some(), at_start.max < 5);
            if let (Some(refusal), Some((_, value))) = (refusal, at_start.limited_by) {
                prop_assert!(refusal.contains(&value.to_string()));
                prop_assert!(refusal.contains(HOST_NEEDS));
            }

            // One warning each time a limit starts holding the node below its share.
            let mut below = None;
            for fair_share in fair_shares {
                let was_below = below.is_some();
                let (next, warned) = below_share(below, allowed, fair_share);
                let is_below = allowed.limited_by.is_some() && allowed.max < fair_share;
                prop_assert_eq!(warned, is_below && !was_below);
                prop_assert_eq!(next.is_some(), is_below);
                below = next;
            }
        }
    }

    #[test]
    fn the_cost_is_the_largest_slope_over_whole_spans() {
        let mut meter = CostMeter::default();
        meter.sample(0, 1_000 * MIB);
        meter.sample(COST_SPAN - 1, 1_100 * MIB);
        assert_eq!(
            meter.cost(),
            None,
            "a span shorter than COST_SPAN says nothing"
        );
        meter.sample(COST_SPAN, 1_000 * MIB + COST_SPAN * 2 * MIB);
        assert_eq!(meter.cost(), Some(2 * MIB));
        meter.sample(2 * COST_SPAN, 1_000 * MIB + COST_SPAN * 3 * MIB);
        assert_eq!(
            meter.cost(),
            Some(2 * MIB),
            "a smaller slope keeps the larger"
        );
        meter.sample(COST_SPAN, 900 * MIB);
        meter.sample(2 * COST_SPAN, 900 * MIB + COST_SPAN * 3 * MIB);
        assert_eq!(
            meter.cost(),
            Some(3 * MIB),
            "a span starts again after retirements"
        );
    }

    #[test]
    fn a_span_without_growth_measures_nothing() {
        let mut meter = CostMeter::default();
        meter.sample(0, 500 * MIB);
        meter.sample(COST_SPAN, 480 * MIB);
        assert_eq!(meter.cost(), None);
    }

    #[test]
    fn the_smaller_rule_binds_and_names_its_limit() {
        let reading = readings(Some((1_024, 24)), Some((1_024 * MIB, 24 * MIB)));
        let allowed = allowance(reading, 0, Some(2 * MIB));
        assert_eq!(allowed.max, 488);
        assert_eq!(
            allowed.limited_by,
            Some((ProcessLimitKind::Memory, 1_024 * MIB))
        );
        let allowed = allowance(reading, 0, Some(MIB / 2));
        assert_eq!(allowed.max, 976);
        assert_eq!(
            allowed.limited_by,
            Some((ProcessLimitKind::OpenFiles, 1_024))
        );
    }

    #[test]
    fn a_small_open_file_limit_refuses_to_start() {
        let refused = ProcessLimits::starting(Readings::default, readings(Some((40, 18)), None));
        let error = refused.expect_err("40 files with 18 in use allow 4 connections");
        let message = error.to_string();
        assert!(message.contains("open-file limit of 40"), "{message}");
        assert!(message.contains("allows 4 DSQL connections"), "{message}");
        assert!(message.contains("65536"), "{message}");
        ProcessLimits::starting(Readings::default, readings(Some((40, 17)), None))
            .expect("40 files with 17 in use allow 6 connections");
    }

    #[test]
    fn proc_fields_read_in_bytes() {
        let status = "Name:\ttokeirad\nVmRSS:\t  204800 kB\nThreads:\t8\n";
        assert_eq!(kib_field(status, "VmRSS:"), Some(200 * MIB));
        assert_eq!(kib_field(status, "VmSwap:"), None);
    }
}
