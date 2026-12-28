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
//! - **memory**: `(limit − 2 × other memory) ÷ the cost of one connection`, and
//!   no more than leave one part in [`RESERVED_PART`] of it free.
//!
//! That headroom is for what everything else may still come to use, and it
//! gives way before the node stops serving. Once everything else uses half of a
//! limit, the rules leave nothing, and a node without connections renews
//! neither its claim nor its shards' leases: a process that runs alone ends
//! itself, and a fleet loses the node's shards to nodes that then carry its load
//! too. So a node that serves keeps [`KEPT_CONNECTIONS`] for as long as they
//! fit beside everything else, and [`MIN_TARGET`] in any case. Only a start is
//! held to the headroom alone: a process with so little room before it does
//! anything has a limit that is set too low, and nobody waits for it yet.
//!
//! What a process uses besides its connections rises and falls in moments, so a
//! node opens connections by the latest reading and closes them only once every
//! reading of [`CLOSE_AFTER`] allowed fewer. That patience ends where a limit
//! comes near: once less than one part in [`RESERVED_PART`] of it is free, the
//! node closes at once what the rules above don't allow, until that much is free
//! again. A value that can't be read keeps the last one known ([`Known`]).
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
//! connections as the reservoir fills. The largest slope seen is kept. It reads
//! too high when other memory grows while connections open, and stays so until
//! the process ends. That lowers how many connections fit, but it also makes
//! everything else look smaller than it is. So the memory rule can't rest on the
//! cost alone. How much is free shows in the reading itself: once it is less
//! than that part, a node with more than [`KEPT_CONNECTIONS`] opens none and
//! closes some, whatever one is said to cost.

use std::{
    io,
    sync::{Mutex, PoisonError},
    time::Duration,
};

use anyhow::{Result, bail};
use rustix::{
    io::Errno,
    process::{Resource, Rlimit, getrlimit, setrlimit},
};
use tokio::time::Instant;

use super::config::MIN_TARGET;

/// The connections that a serving node keeps, and opens again as they wear out,
/// for as long as they fit beside everything else in its process.
///
/// Fifty is a number that a node is known to serve with, not the least it can
/// live on. It is what a node held before the fleet shared its connections, and
/// with it one node completed 100 new workflows a second at a p99 of 480 ms
/// (`.kiro/specs/dsql-healthy-connections/requirements.md`, the load rig's
/// table). It failed at 250 a second, when reads could use only ten of them,
/// a share that no longer exists. More would help little: they cost
/// memory that the process is short of, and a node with this little room is
/// held up by its memory or its files before it is by its connections. With
/// [`MIN_TARGET`], one for each class, a node keeps its claim and its shards and
/// does little more.
pub(crate) const KEPT_CONNECTIONS: u64 = 50;

/// How long every reading must have allowed fewer connections than the node
/// holds before it closes any, while enough of each limit is free
/// ([`RESERVED_PART`]). Readings come about once a second, so a burst of
/// clients, or a few seconds of large values in memory, costs no connection.
///
/// The node then keeps the most that any of those readings allowed. When use
/// rose while it waited, that is still too many, and the rest go after a second
/// wait: a rise that stays has had its whole effect after about twenty seconds.
pub(crate) const CLOSE_AFTER: Duration = Duration::from_secs(10);

/// One part in this many of a limit stays free while a node waits to close
/// connections. Where less is free, it doesn't wait. Of its memory, a node also
/// fills no more than leaves this part free.
///
/// The part has to hold what everything else takes until closing helps. That is
/// up to two seconds, one to the next reading and one to the scanner's pass after
/// it, and a returned connection or its memory can take a little longer. An
/// eighth of a container of 512 MiB is 64 MiB: about three seconds at 20 MiB a
/// second. A sixteenth doesn't last that long there. It also has to cover what the
/// resident set leaves out, such as the buffers of sockets. Of files, an eighth
/// is what each pass of the scanner hands to waiting clients: 128 of 1,024.
///
/// A larger part would close connections for peaks that do no harm. A pool that
/// filled up beside 40% of other use waits through a peak to 67% with an eighth
/// kept free, and to 55% with a quarter.
const RESERVED_PART: u64 = 8;

/// The shortest time between two warnings that a limit takes connections away,
/// because a node near its limit can close some, open them again and close them.
const CLOSING_WARNING_INTERVAL: Duration = Duration::from_secs(60);

/// How long a value can't be read before the node says that it goes by an old
/// one. Files and memory run out for moments, and readings fail then.
const UNREAD_WARNING_AFTER: Duration = Duration::from_secs(60);

/// The files that [`KEPT_CONNECTIONS`] leave free: enough for what a process
/// opens for a moment, such as a client's connection, a call to the ledger's
/// table or the reading of its own use, and few beside the connections kept.
const SPARE_FILES: u64 = 16;

/// The memory that [`KEPT_CONNECTIONS`] leave free, for the same reason.
const SPARE_MEMORY: u64 = 32 * MIB;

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

/// The last readings, and the connections the process held then.
///
/// Reading takes a free file, so readings fail just when the limits matter: when
/// clients have taken every file of the process, or of the whole system. A value
/// that can't be read therefore keeps the last one known. Taken for a value that
/// isn't there, it would lift its limit, and the node would open connections up
/// to its share of the cluster.
#[derive(Clone, Copy, Debug)]
struct Known {
    readings: Readings,
    held: u64,
}

impl Known {
    /// `now`, taken while the process holds `held` connections of `cost` bytes
    /// each, with what couldn't be read filled in: everything else uses what it
    /// used last, and the connections what they use now.
    fn fill_in(self, now: Readings, held: u64, cost: Option<u64>) -> Readings {
        let moved = |in_use: u64, cost: u64| {
            let opened = held.saturating_sub(self.held).saturating_mul(cost);
            let closed = self.held.saturating_sub(held).saturating_mul(cost);
            in_use.saturating_add(opened).saturating_sub(closed)
        };
        let last = self.readings;
        Readings {
            // Asking for this one takes no file: none means unlimited.
            open_file_limit: now.open_file_limit,
            files_in_use: now
                .files_in_use
                .or(last.files_in_use.map(|in_use| moved(in_use, 1))),
            memory_limit: now.memory_limit.or(last.memory_limit),
            memory_in_use: now.memory_in_use.or(last
                .memory_in_use
                .map(|in_use| moved(in_use, cost.unwrap_or(0)))),
        }
    }

    /// The names of the values that `now` lacks and an earlier reading had.
    fn unread(self, now: Readings) -> Vec<&'static str> {
        let last = self.readings;
        [
            ("open files", last.files_in_use, now.files_in_use),
            ("memory limit", last.memory_limit, now.memory_limit),
            ("memory in use", last.memory_in_use, now.memory_in_use),
        ]
        .into_iter()
        .filter(|(_, last, now)| last.is_some() && now.is_none())
        .map(|(name, ..)| name)
        .collect()
    }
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

    /// `other` if it allows fewer connections, else this one.
    fn or_fewer(self, other: Self) -> Self {
        if other.max < self.max { other } else { self }
    }
}

/// One limit, and how the process stands against it.
#[derive(Clone, Copy, Debug)]
struct Room {
    kind: ProcessLimitKind,
    limit: u64,
    in_use: u64,
    /// What one DSQL connection takes of it, never 0.
    cost: u64,
    /// What [`KEPT_CONNECTIONS`] leave free of it.
    spare: u64,
}

impl Room {
    /// The connections that leave free at least as much as everything else
    /// uses: holding `max` of them, `other + max × cost ≤ limit − other`. None
    /// once everything else uses half of the limit.
    ///
    /// Of memory they leave one part in [`RESERVED_PART`] in any case. The more
    /// a connection is said to take, the less [`Self::other`] says that everything
    /// else uses. With a cost read a half too high, a large pool seems to use all
    /// that is in use and everything else nothing, so a headroom of only that
    /// much would let the pool fill the memory and never close. With the part
    /// kept free, the number is lower than `held` whenever less of the memory is
    /// free, at any cost: `max × cost ≤ limit − part − other`, and `other` is at
    /// least `in_use − held × cost`. A connection takes exactly one file, so the
    /// files need no such part, and a small limit keeps its connections.
    fn with_headroom(&self, held: u64) -> u64 {
        let other = self.other(held);
        let headroom = match self.kind {
            ProcessLimitKind::OpenFiles => other,
            ProcessLimitKind::Memory => other.max(self.limit / RESERVED_PART),
        };
        self.limit.saturating_sub(other).saturating_sub(headroom) / self.cost
    }

    /// What everything but the `held` connections uses. Never below zero,
    /// although a count taken while a connection closes can see fewer files than
    /// connections held, and a cost read too high can make the connections look
    /// larger than all the memory in use.
    fn other(&self, held: u64) -> u64 {
        self.in_use.saturating_sub(held.saturating_mul(self.cost))
    }

    /// The connections that fit beside everything else with [`Self::spare`]
    /// left free.
    ///
    /// Counted from what the process uses now: the connections it holds, and as
    /// many more as the free part has room for. So a cost that is measured too
    /// high can't make open connections look as if they didn't fit while there
    /// is room.
    ///
    /// When too little is free, the two limits differ. Too much memory ends the
    /// process, so connections close until the rest fits. An open connection
    /// already has its file and harms nobody by keeping it: closing it would
    /// hand the file to the next client in the listener's queue, and the clients
    /// that took all the files would take the node's connections too.
    fn fitting(&self, held: u64) -> u64 {
        let usable = self.limit.saturating_sub(self.spare);
        match (usable.checked_sub(self.in_use), self.kind) {
            (Some(free), _) => held.saturating_add(free / self.cost),
            (None, ProcessLimitKind::OpenFiles) => held,
            (None, ProcessLimitKind::Memory) => {
                held.saturating_sub((self.in_use - usable).div_ceil(self.cost))
            }
        }
    }

    /// The most connections of a node that may be serving: those that leave the
    /// headroom free, or of the first [`KEPT_CONNECTIONS`] those that fit at all.
    fn allowed(&self, held: u64) -> u64 {
        self.with_headroom(held)
            .max(self.fitting(held).min(KEPT_CONNECTIONS))
    }

    /// The most that such a node holds while it waits to close connections:
    /// those that leave one part in [`RESERVED_PART`] of the limit free, and
    /// never fewer than [`Self::allowed`]. Files count like memory here: a
    /// connection above what is allowed gives its file to a client that waits
    /// for one.
    ///
    /// A cost that is measured too high must neither end the wait nor slow the
    /// closing. While enough is free, the connections held stay, whatever they
    /// are said to cost. Once too little is, the number is counted from what
    /// everything else uses, not from what is missing. The missing memory divided
    /// by such a cost could come to one connection for each pass, for as long as
    /// the pool is large.
    fn allowed_meanwhile(&self, held: u64) -> u64 {
        let usable = self.limit - self.limit / RESERVED_PART;
        let leaves_enough = match usable.checked_sub(self.in_use) {
            Some(room) => held.saturating_add(room / self.cost),
            None => usable.saturating_sub(self.other(held)) / self.cost,
        };
        self.allowed(held).max(leaves_enough)
    }
}

/// The limits that bound the connections: open files, and memory once a
/// connection's cost is measured.
fn rooms(readings: Readings, cost: Option<u64>) -> impl Iterator<Item = Room> {
    let files = readings
        .open_file_limit
        .zip(readings.files_in_use)
        .map(|(limit, in_use)| Room {
            kind: ProcessLimitKind::OpenFiles,
            limit,
            in_use,
            cost: 1,
            spare: SPARE_FILES,
        });
    let memory = match (readings.memory_limit, readings.memory_in_use, cost) {
        (Some(limit), Some(in_use), Some(cost)) if cost > 0 => Some(Room {
            kind: ProcessLimitKind::Memory,
            limit,
            in_use,
            cost,
            spare: SPARE_MEMORY,
        }),
        _ => None,
    };
    files.into_iter().chain(memory)
}

/// The allowance of the limit that leaves the fewest connections, by `most`.
fn tightest(rooms: impl Iterator<Item = Room>, most: impl Fn(&Room) -> u64) -> Allowance {
    rooms
        .map(|room| (most(&room), room))
        .min_by_key(|(max, _)| *max)
        .map_or(Allowance::UNBOUNDED, |(max, room)| Allowance {
            max,
            limited_by: Some((room.kind, room.limit)),
        })
}

/// The most connections `readings` allow a process that holds `held` and may
/// be serving, at `cost` bytes a connection (`None` until measured, when only
/// the open-file rule applies).
///
/// The larger of two numbers for each limit: the connections that leave as much
/// free as everything else uses, and an eighth of the memory at least
/// ([`RESERVED_PART`]), and those of the first [`KEPT_CONNECTIONS`] that fit at
/// all. Never fewer than [`MIN_TARGET`], although even those may not fit:
/// closing the last five frees almost nothing, and ends the node's work for
/// certain.
pub(crate) fn allowance(readings: Readings, held: u64, cost: Option<u64>) -> Allowance {
    at_least_five(tightest(rooms(readings, cost), |room| room.allowed(held)))
}

/// The most connections that such a process holds while it waits to close some,
/// never fewer than [`allowance`].
///
/// The wait keeps a peak from costing connections. It must not cost the process
/// itself: the pool fills until only the headroom is free. If it then didn't
/// close, everything else could use that up within seconds in a small container,
/// and clients that arrive at a full pool would get no file.
fn allowance_meanwhile(readings: Readings, held: u64, cost: Option<u64>) -> Allowance {
    at_least_five(tightest(rooms(readings, cost), |room| {
        room.allowed_meanwhile(held)
    }))
}

fn at_least_five(allowed: Allowance) -> Allowance {
    Allowance {
        max: allowed.max.max(least()),
        ..allowed
    }
}

/// The most connections `readings` allow a process that starts: those that
/// leave as much free as everything else uses. It holds none, and no
/// connection's cost is measured yet.
fn start_allowance(readings: Readings) -> Allowance {
    tightest(rooms(readings, None), |room| room.with_headroom(0))
}

/// [`MIN_TARGET`] as this module counts.
fn least() -> u64 {
    u64::try_from(MIN_TARGET).unwrap_or(u64::MAX)
}

/// The error for a process whose limits allow fewer than one connection for
/// each operation class, or `None` when it may start.
fn start_refusal(allowance: Allowance) -> Option<String> {
    let needed = least();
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

/// The connections above which the node closes some, with the limit that set
/// their number: the most the process has allowed, until every reading for
/// [`CLOSE_AFTER`] allowed fewer, and meanwhile no more than leave enough free
/// ([`allowance_meanwhile`]).
///
/// While enough is free, a fall takes two readings at least, that long apart, so
/// one bad reading never brings it about, also when it is the first one for a
/// while.
#[derive(Debug, Default)]
struct Keeps {
    /// `None` until the first reading.
    most: Option<Allowance>,
    /// Since when every reading has allowed fewer, and the most that any of
    /// them did.
    fewer: Option<(Instant, Allowance)>,
}

impl Keeps {
    /// What to keep after a reading that allows `latest`, and `meanwhile` for as
    /// long as the node waits. `meanwhile` is never the smaller of the two.
    fn read(&mut self, now: Instant, latest: Allowance, meanwhile: Allowance) -> Allowance {
        let Some(most) = self.most.filter(|most| latest.max < most.max) else {
            self.most = Some(latest);
            self.fewer = None;
            return latest;
        };
        let (since, fewer) = self.fewer.unwrap_or((now, latest));
        let fewer = if latest.max > fewer.max {
            latest
        } else {
            fewer
        };
        let mut keeps = most.or_fewer(meanwhile);
        if now.duration_since(since) >= CLOSE_AFTER {
            keeps = keeps.or_fewer(fewer);
            self.fewer = None;
        } else {
            self.fewer = Some((since, fewer));
        }
        self.most = Some(keeps);
        keeps
    }
}

/// Whether something can't be read that could be read before, and for how long.
#[derive(Debug, Default)]
struct Unread {
    since: Option<Instant>,
    warned: bool,
}

impl Unread {
    /// Take note of a reading that lacked something, or didn't. Returns whether
    /// to say so: once, after [`UNREAD_WARNING_AFTER`] without a full reading.
    fn note(&mut self, now: Instant, lacks: bool) -> bool {
        if !lacks {
            *self = Self::default();
            return false;
        }
        let since = *self.since.get_or_insert(now);
        let due = !self.warned && now.duration_since(since) >= UNREAD_WARNING_AFTER;
        self.warned |= due;
        due
    }
}

#[derive(Debug, Default)]
struct State {
    /// `None` until the first reading.
    known: Option<Known>,
    cost: CostMeter,
    keeps: Keeps,
    unread: Unread,
    /// Whether the last reading found no free file.
    no_free_file: bool,
    below: Option<ProcessLimitKind>,
    /// When the node last warned that a limit takes connections away.
    closing_warned: Option<Instant>,
}

/// Where the readings come from.
#[derive(Debug)]
enum Source {
    Process,
    #[cfg(any(test, feature = "dsql-integration"))]
    Host(Mutex<Host>),
}

/// A host that a test describes, in place of the one it runs on: its limits,
/// what everything but DSQL connections uses of them, and the memory that one
/// connection takes. Memory without a limit is not bounded.
#[cfg(any(test, feature = "dsql-integration"))]
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct Host {
    pub(crate) file_limit: u64,
    pub(crate) other_files: u64,
    pub(crate) memory_limit: Option<u64>,
    pub(crate) other_memory: u64,
    pub(crate) connection_memory: u64,
    /// The whole system has no free file, so a process can read nothing.
    pub(crate) nothing_readable: bool,
}

#[cfg(any(test, feature = "dsql-integration"))]
impl Host {
    /// What a process there reads while it holds `held` connections. It can't
    /// have more in use than its limits allow, and it can't read how much memory
    /// it uses while it has no free file.
    fn readings(&self, held: u64) -> Readings {
        let open_file_limit = Some(self.file_limit);
        if self.nothing_readable {
            return Readings {
                open_file_limit,
                ..Readings::default()
            };
        }
        let files = self.other_files.saturating_add(held);
        let memory_limit = self.memory_limit.filter(|_| files < self.file_limit);
        let memory = self.other_memory + held * self.connection_memory;
        Readings {
            open_file_limit,
            files_in_use: Some(files.min(self.file_limit)),
            memory_limit,
            memory_in_use: memory_limit.map(|limit| memory.min(limit)),
        }
    }
}

/// The process's limits on its DSQL connections, read each time they are
/// asked for: other use changes while the engine runs.
#[derive(Debug)]
pub(crate) struct ProcessLimits {
    source: Source,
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
        let readings = first_readings(read_process(), host_memory);
        if readings.memory_limit.is_none() {
            tracing::info!(
                "no memory limit is readable on this host (neither cgroup v2 nor /proc), so DSQL \
                 connections are bounded by the open-file limit only"
            );
        }
        Self::starting(readings)
    }

    fn starting(readings: Readings) -> Result<Self> {
        if let Some(refusal) = start_refusal(start_allowance(readings)) {
            bail!(refusal);
        }
        Ok(Self {
            source: Source::Process,
            state: Mutex::new(State {
                known: Some(Known { readings, held: 0 }),
                ..State::default()
            }),
        })
    }

    /// Limits that allow at most `most` connections, as a small host would,
    /// for tests of a node held below its fair share.
    #[cfg(any(test, feature = "dsql-integration"))]
    pub(crate) fn capped(most: u64) -> Self {
        Self::on_host(Host {
            file_limit: most,
            ..Host::default()
        })
    }

    /// The limits of a process on `host`.
    #[cfg(any(test, feature = "dsql-integration"))]
    pub(crate) fn on_host(host: Host) -> Self {
        Self {
            source: Source::Host(Mutex::new(host)),
            state: Mutex::default(),
        }
    }

    /// Change the host of [`Self::on_host`], as its other use growing or
    /// shrinking would.
    #[cfg(test)]
    pub(crate) fn change_host(&self, change: impl FnOnce(&mut Host)) {
        let Source::Host(host) = &self.source else {
            panic!("only a described host can change");
        };
        change(&mut host.lock().unwrap());
    }

    #[cfg_attr(
        not(any(test, feature = "dsql-integration")),
        expect(unused_variables, reason = "only a described host asks what is held")
    )]
    fn read(&self, held: u64) -> Readings {
        match &self.source {
            Source::Process => read_process(),
            #[cfg(any(test, feature = "dsql-integration"))]
            Source::Host(host) => host
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .readings(held),
        }
    }

    /// The most connections the process allows while it holds `held`, and the
    /// limit that sets it. Each call also samples the cost of a connection.
    pub(crate) fn max_connections(&self, held: u64) -> Allowance {
        let read = self.read(held);
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(resident) = read.memory_in_use {
            state.cost.sample(held, resident);
        }
        let cost = state.cost.cost();
        let (readings, unread) = match state.known {
            Some(known) => (known.fill_in(read, held, cost), known.unread(read)),
            None => (read, Vec::new()),
        };
        state.known = Some(Known { readings, held });
        // Counting the files takes one, so a count that fails tells the same as
        // one that finds them all in use.
        state.no_free_file = match (read.open_file_limit, read.files_in_use) {
            (Some(limit), Some(in_use)) => in_use >= limit,
            (_, None) => readings.files_in_use.is_some(),
            (None, Some(_)) => false,
        };
        let tell = state.unread.note(Instant::now(), !unread.is_empty());
        drop(state);
        if tell {
            let unread = unread.join(", ");
            tracing::warn!(
                unread,
                "for a minute now the engine could not read these values of its process: {unread}. \
                 It goes by the last ones it read, so the node may hold more or fewer DSQL \
                 connections than there is room for. Most often the process or its host has no free \
                 file; then {}; see {HOST_NEEDS}",
                ProcessLimitKind::OpenFiles.remedy()
            );
        }
        allowance(readings, held, cost)
    }

    /// What the node keeps after [`Self::max_connections`] gave `latest`, and the
    /// limit that set that number: `latest`, or more while an earlier reading
    /// that allowed more still counts (see [`CLOSE_AFTER`]) and enough is free
    /// (see [`RESERVED_PART`]). To be asked after every reading.
    pub(crate) fn keeps(&self, latest: Allowance) -> Allowance {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let cost = state.cost.cost();
        let meanwhile = state.known.map_or(latest, |Known { readings, held }| {
            allowance_meanwhile(readings, held, cost)
        });
        state.keeps.read(Instant::now(), latest, meanwhile)
    }

    /// Whether the last reading, at most about a second old, found every file of
    /// the process in use. A connect that failed since then most likely failed
    /// for want of one, whatever its error says: a name lookup that gets no
    /// socket reports only that it failed.
    pub(crate) fn no_free_file(&self) -> bool {
        self.state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .no_free_file
    }

    /// Warn when a node that [`Self::keeps`] fewer than the `held` connections
    /// it serves with closes the others: which limit takes them, how many go and
    /// stay, and what the operator can do. At most once a minute.
    pub(crate) fn note_closing(&self, keeps: Allowance, held: u64) {
        let Some((kind, value)) = keeps.limited_by else {
            return;
        };
        if held <= keeps.max {
            return;
        }
        let now = Instant::now();
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        if state
            .closing_warned
            .is_some_and(|warned| now.duration_since(warned) < CLOSING_WARNING_INTERVAL)
        {
            return;
        }
        state.closing_warned = Some(now);
        drop(state);
        tracing::warn!(
            limit = kind.label(),
            value,
            held,
            kept = keeps.max,
            "everything else in this process takes up so much of {} that the node closes {} of \
             the {held} DSQL connections it serves with and keeps {}. To keep them, {}; see \
             {HOST_NEEDS}",
            kind.describe(value),
            held - keeps.max,
            keeps.max,
            kind.remedy()
        );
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

/// `read`, the first readings of a process, with the host's memory for a memory
/// limit that couldn't be read. No earlier value can stand in for it yet, and
/// with none at all nothing would bound the memory that the connections take.
fn first_readings(read: Readings, host: impl FnOnce() -> Option<u64>) -> Readings {
    Readings {
        memory_limit: read.memory_limit.or_else(host),
        ..read
    }
}

fn read_process() -> Readings {
    let open_file_limit = getrlimit(Resource::Nofile).current;
    Readings {
        open_file_limit,
        files_in_use: ["/proc/self/fd", "/dev/fd"].into_iter().find_map(|path| {
            let listed = std::fs::read_dir(path).map(Iterator::count);
            files_in_use(listed, open_file_limit)
        }),
        memory_limit: memory_limit(cgroup_memory_max(), host_memory),
        memory_in_use: resident_set(),
    }
}

/// The files in use by a listing of them, which holds one open itself.
///
/// A process that has used up its limit can't open the listing either. That
/// tells how many it uses all the same: every file that `limit` allows, however
/// few there were at the last count.
fn files_in_use(listed: io::Result<usize>, limit: Option<u64>) -> Option<u64> {
    match listed {
        Ok(files) => Some(u64::try_from(files).unwrap_or(u64::MAX).saturating_sub(1)),
        Err(error) if Errno::from_io_error(&error) == Some(Errno::MFILE) => limit,
        Err(_) => None,
    }
}

/// The memory limit: the cgroup's, or the host's memory where the cgroup sets
/// none or there is no cgroup.
///
/// A limit that can't be read, for whatever reason but a missing file, is
/// unknown, not absent. The host's memory in its place would let a small
/// container count on all of it, so only [`first_readings`] puts it there.
fn memory_limit(
    cgroup: io::Result<Option<u64>>,
    host: impl FnOnce() -> Option<u64>,
) -> Option<u64> {
    match cgroup {
        Ok(Some(limit)) => Some(limit),
        Ok(None) => host(),
        Err(error) if error.kind() == io::ErrorKind::NotFound => host(),
        Err(_) => None,
    }
}

/// The content of `memory.max`. Only the word `max` says that there is no
/// limit: anything else that isn't a number says nothing about one.
fn parse_memory_max(value: &str) -> io::Result<Option<u64>> {
    match value.trim() {
        "max" => Ok(None),
        bytes => bytes
            .parse()
            .map(Some)
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error)),
    }
}

/// cgroup v2's `memory.max` for this process's group: the `0::` line of
/// `/proc/self/cgroup` names it. A host with cgroup v1 alone has no such line,
/// and so no limit that this could read.
fn cgroup_memory_max() -> io::Result<Option<u64>> {
    let groups = std::fs::read_to_string("/proc/self/cgroup")?;
    let Some(group) = groups.lines().find_map(|line| line.strip_prefix("0::")) else {
        return Ok(None);
    };
    parse_memory_max(&std::fs::read_to_string(format!(
        "/sys/fs/cgroup{group}/memory.max"
    ))?)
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
    use tracing_subscriber::layer::SubscriberExt;

    use super::*;
    use crate::dsql::ledger::tests::Warnings;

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
            file_limit in prop_oneof![1u64..200, 1u64..200_000],
            other_files_percent in 0u64..=110,
            memory_limit in prop_oneof![1u64..(512 * MIB), 1u64..(64 * 1024 * MIB)],
            other_memory_percent in 0u64..=110,
            cost in 1u64..(8 * MIB),
            held in prop_oneof![0u64..=60, 0u64..20_000],
            with_files: bool,
            with_memory: bool,
            fair_shares in proptest::collection::vec(0u64..20_000, 1..12),
        ) {
            let other_files = file_limit * other_files_percent / 100;
            let other_memory = memory_limit / 100 * other_memory_percent;
            let reading = readings(
                with_files.then_some((file_limit, other_files + held)),
                with_memory.then_some((memory_limit, other_memory + held * cost)),
            );
            let allowed = allowance(reading, held, Some(cost));
            prop_assert_eq!(allowed.max == u64::MAX, !with_files && !with_memory);

            let mut fit = u64::MAX;
            // An open connection has its file, so all that are held fit there.
            for (limit, other, cost, least_headroom, spare, have_theirs) in [
                with_files.then_some((file_limit, other_files, 1, 0, SPARE_FILES, held)),
                with_memory.then_some((
                    memory_limit,
                    other_memory,
                    cost,
                    memory_limit / 8,
                    SPARE_MEMORY,
                    0,
                )),
            ]
            .into_iter()
            .flatten()
            {
                // Holding the maximum leaves free at least what everything
                // else uses, and an eighth of the memory, or a little beside no
                // more than fifty, unless it is the five that a node keeps in
                // any case.
                let taken = other + allowed.max * cost;
                let headroom = taken + other.max(least_headroom) <= limit;
                let fits = taken + spare <= limit || allowed.max <= have_theirs;
                let kept = allowed.max <= 50 && fits;
                prop_assert!(headroom || kept || allowed.max == 5, "{allowed:?}");
                fit = fit.min((limit.saturating_sub(other + spare) / cost).max(have_theirs));
            }
            // As many of the first fifty as fit are never taken away.
            prop_assert!(allowed.max >= fit.clamp(5, 50), "{allowed:?}, {fit} fit");

            // While the node waits to close connections, it holds more than that
            // only where an eighth of the limit stays free.
            let meanwhile = allowance_meanwhile(reading, held, Some(cost)).max;
            prop_assert!(meanwhile >= allowed.max);
            for (alone, limit, other, cost) in [
                with_files.then_some((
                    readings(Some((file_limit, other_files + held)), None),
                    file_limit,
                    other_files,
                    1,
                )),
                with_memory.then_some((
                    readings(None, Some((memory_limit, other_memory + held * cost))),
                    memory_limit,
                    other_memory,
                    cost,
                )),
            ]
            .into_iter()
            .flatten()
            {
                let leaves_enough = other + meanwhile * cost + limit / 8 <= limit;
                let by_the_rules = meanwhile <= allowance(alone, held, Some(cost)).max;
                prop_assert!(leaves_enough || by_the_rules, "{meanwhile} of {limit}");
            }

            // Startup is refused exactly when five connections would not leave
            // free as many files as are in use before the first one opens.
            let at_start = start_allowance(reading);
            let refusal = start_refusal(at_start);
            let files_at_start = other_files + held;
            prop_assert_eq!(
                refusal.is_some(),
                with_files && files_at_start + 5 + files_at_start > file_limit
            );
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

        // From a tenth to ten times the real size. A pool is in most danger where
        // the cost reads somewhat too high, so half of the cases are there.
        #[test]
        fn enough_memory_is_free_again_whatever_a_connection_is_measured_to_cost(
            limit in (256 * MIB)..(4_096 * MIB),
            other_percent in prop_oneof![0u64..=30, 0u64..=100],
            in_use_percent in 40u64..=100,
            cost in (64 * 1_024)..(2 * MIB),
            tenths in prop_oneof![10u64..=20, 1u64..=100],
        ) {
            let measured = cost * tenths / 10;
            let other = limit / 100 * other_percent;
            let mut held = (limit / 100 * in_use_percent).saturating_sub(other) / cost;
            loop {
                let in_use = other + held * cost;
                let reading = readings(None, Some((limit, in_use)));
                let latest = allowance(reading, held, Some(measured)).max;
                let meanwhile = allowance_meanwhile(reading, held, Some(measured)).max;
                prop_assert!((5..=meanwhile).contains(&latest));
                if in_use + SPARE_MEMORY <= limit {
                    prop_assert!(latest >= held.min(50), "{latest} of the first {held}");
                }
                let missing = (in_use + limit / 8).saturating_sub(limit);
                if missing == 0 {
                    prop_assert!(meanwhile >= held, "keeps {meanwhile} of {held} in a peak");
                    break;
                }
                if meanwhile <= 50 {
                    break;
                }
                // Each pass opens none, and closes at least one.
                let closes = held.saturating_sub(meanwhile);
                prop_assert!(
                    closes * measured >= missing,
                    "closes {closes} of {held} for {missing} bytes"
                );
                held = meanwhile;
            }
        }
    }

    /// A pool of connections in a container. It opens about as many as a quiet
    /// fleet lets one node: ten in a second after one without any, else ninety.
    struct Pool {
        limits: ProcessLimits,
        held: u64,
        pace: u64,
    }

    impl Pool {
        /// What one of its connections takes.
        const CONNECTION: u64 = 250 * 1_024;

        fn within(memory: u64) -> Self {
            Self {
                limits: ProcessLimits::on_host(Host {
                    file_limit: 1_000_000,
                    memory_limit: Some(memory),
                    connection_memory: Self::CONNECTION,
                    ..Host::default()
                }),
                held: 0,
                pace: 10,
            }
        }

        /// A second passes, and everything else now takes `other` bytes. Then the
        /// node takes a reading and does what follows from it. Returns the memory
        /// in use at the reading.
        async fn second(&mut self, other: u64) -> u64 {
            tokio::time::advance(Duration::from_secs(1)).await;
            self.limits.change_host(|host| host.other_memory = other);
            let in_use = other + self.held * Self::CONNECTION;
            let latest = self.limits.max_connections(self.held);
            let keeps = self.limits.keeps(latest).max;
            let opens = latest.max.saturating_sub(self.held).min(self.pace);
            self.pace = if opens == 0 { 10 } else { 90 };
            self.held = self.held.min(keeps) + opens;
            in_use
        }

        fn measured_cost(&self) -> u64 {
            let state = self.limits.state.lock().unwrap();
            state.cost.cost().expect("a measured cost")
        }
    }

    /// Everything else grows by 1 MiB a second while the pool fills, so each of
    /// the first ten connections seems to take 352 KiB instead of 250. Later it
    /// grows by 2 MiB a second, to just under half of the memory.
    #[tokio::test(start_paused = true)]
    async fn a_cost_measured_somewhat_too_high_lets_no_pool_fill_the_memory() {
        for limit in [512 * MIB, 1_024 * MIB, 2_048 * MIB] {
            let mut pool = Pool::within(limit);
            let mut other = limit / 10;
            let mut most = 0;
            let mut second = 0;
            while other < limit / 100 * 48 {
                let in_use = pool.second(other).await;
                assert!(
                    in_use < limit / 16 * 15,
                    "{} of {} MiB in use once everything else uses {}",
                    in_use / MIB,
                    limit / MIB,
                    other / MIB
                );
                most = most.max(pool.held);
                other += if second < 15 { MIB } else { 2 * MIB };
                second += 1;
            }
            assert!(pool.measured_cost() > Pool::CONNECTION / 4 * 5);
            assert!((51..most).contains(&pool.held), "{} of {most}", pool.held);
        }
    }

    /// For two hours, everything else goes up and down between 95 and 105 MiB, by
    /// half a MiB a second.
    #[tokio::test(start_paused = true)]
    async fn a_pool_beside_steady_use_leaves_a_part_of_the_memory_free_for_hours() {
        let limit = 512 * MIB;
        let mut pool = Pool::within(limit);
        for second in 0..7_200 {
            let step = second % 40;
            let up = step.min(40 - step);
            let in_use = pool.second(95 * MIB + up * MIB / 2).await;
            assert!(
                in_use < limit / 16 * 15,
                "{} MiB in use after {second} seconds",
                in_use / MIB
            );
        }
        assert!(pool.measured_cost() > Pool::CONNECTION / 5 * 6);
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
        // An eighth of the memory is more than everything else uses.
        assert_eq!(allowed.max, 436);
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
        let refused = ProcessLimits::starting(readings(Some((40, 18)), None));
        let error = refused.expect_err("40 files with 18 in use allow 4 connections");
        let message = error.to_string();
        assert!(message.contains("open-file limit of 40"), "{message}");
        assert!(message.contains("allows 4 DSQL connections"), "{message}");
        assert!(message.contains("65536"), "{message}");
        ProcessLimits::starting(readings(Some((40, 17)), None))
            .expect("40 files with 17 in use allow 6 connections");
    }

    /// Everything else in a process with a limit of 1,000 files or of 2 GiB
    /// takes less than half of it, then half, nine tenths and all of it.
    #[test]
    fn a_serving_node_keeps_what_fits_however_much_everything_else_uses() {
        let limit = 2 * 1_024 * MIB;
        for (percent, by_files, by_memory) in
            [(40, 200, 409), (50, 50, 50), (90, 50, 50), (100, 50, 5)]
        {
            let files = readings(Some((1_000, 10 * percent + 60)), None);
            let allowed = allowance(files, 60, Some(MIB));
            assert_eq!(allowed.max, by_files, "files at {percent}%");

            let memory = readings(None, Some((limit, limit / 100 * percent + 60 * MIB)));
            let allowed = allowance(memory, 60, Some(MIB));
            assert_eq!(allowed.max, by_memory, "memory at {percent}%");
        }
        // A node that holds none opens its last five even then.
        let full = readings(Some((1_000, 1_000)), None);
        assert_eq!(allowance(full, 0, None).max, 5);
    }

    /// Reading takes a file, so it fails when the limits matter most.
    #[test]
    fn a_reading_that_fails_lifts_no_limit() {
        let roomy = Host {
            file_limit: 1_000,
            other_files: 10,
            memory_limit: Some(2_048 * MIB),
            other_memory: 100 * MIB,
            connection_memory: MIB,
            nothing_readable: false,
        };
        let few_files = Host {
            other_files: 465,
            ..roomy
        };
        let little_memory = Host {
            other_memory: 989 * MIB,
            ..roomy
        };
        for (host, kind) in [
            (few_files, ProcessLimitKind::OpenFiles),
            (little_memory, ProcessLimitKind::Memory),
        ] {
            let limits = ProcessLimits::on_host(host);
            let allows = |held| {
                let allowed = limits.max_connections(held);
                (allowed.max, allowed.limited_by.map(|(kind, _)| kind))
            };
            // The first ten connections show what memory one takes.
            allows(0);
            assert_eq!(allows(10), (70, Some(kind)));
            assert!(!limits.no_free_file());
            limits.change_host(|host| host.nothing_readable = true);
            for held in [10, 60, 70, 0, 25] {
                assert_eq!(allows(held), (70, Some(kind)), "with {held} held");
                assert!(limits.no_free_file());
            }
            limits.change_host(|host| *host = roomy);
            assert_eq!(allows(25), (980, Some(ProcessLimitKind::OpenFiles)));
            assert!(!limits.no_free_file());
        }
    }

    /// As on a host whose files are all in use for good.
    #[tokio::test(start_paused = true)]
    async fn a_node_says_once_that_it_goes_by_old_values() {
        let warnings = Warnings::default();
        let _subscriber =
            tracing::subscriber::set_default(tracing_subscriber::registry().with(warnings.clone()));
        let limits = ProcessLimits::on_host(Host {
            file_limit: 1_000,
            other_files: 10,
            memory_limit: Some(2_048 * MIB),
            other_memory: 100 * MIB,
            connection_memory: MIB,
            nothing_readable: false,
        });
        limits.max_connections(0);
        limits.change_host(|host| host.nothing_readable = true);
        for second in 0..180 {
            limits.max_connections(10);
            let told = usize::from(second >= 60);
            assert_eq!(warnings.messages().len(), told, "after {second} seconds");
            tokio::time::advance(Duration::from_secs(1)).await;
        }
        let [warning] = warnings.messages().try_into().expect("one warning");
        for part in ["open files, memory limit, memory in use", "65536"] {
            assert!(warning.contains(part), "{warning}");
        }
    }

    /// Clients take the last file while memory is what bounds the node.
    #[test]
    fn a_process_without_a_free_file_still_keeps_within_its_memory() {
        let limits = ProcessLimits::on_host(Host {
            file_limit: 1_000,
            other_files: 10,
            memory_limit: Some(2_048 * MIB),
            other_memory: 1_976 * MIB,
            connection_memory: MIB,
            nothing_readable: false,
        });
        limits.max_connections(0);
        let forty = Allowance {
            max: 40,
            limited_by: Some((ProcessLimitKind::Memory, 2_048 * MIB)),
        };
        assert_eq!(limits.max_connections(45), forty);
        assert!(!limits.no_free_file());
        limits.change_host(|host| host.other_files = 955);
        assert_eq!(limits.max_connections(45), forty);
        assert!(limits.no_free_file());
    }

    #[test]
    fn a_cgroup_limit_that_cannot_be_read_is_not_the_hosts_memory() {
        let host = || Some(65_536 * MIB);
        assert_eq!(memory_limit(Ok(Some(512 * MIB)), host), Some(512 * MIB));
        assert_eq!(memory_limit(parse_memory_max("max\n"), host), host());
        for value in ["", "ma", "123 bytes", "18446744073709551616"] {
            assert_eq!(memory_limit(parse_memory_max(value), host), None);
        }
        let no_cgroup = io::Error::from(io::ErrorKind::NotFound);
        assert_eq!(memory_limit(Err(no_cgroup), host), host());
        for for_now in [Errno::MFILE, Errno::NFILE, Errno::NOMEM] {
            assert_eq!(memory_limit(Err(for_now.into()), host), None);
        }
    }

    #[test]
    fn a_limit_that_was_never_readable_leaves_the_hosts_memory_as_the_bound() {
        let host = || Some(2_048 * MIB);
        let unreadable = Readings {
            open_file_limit: Some(100_000),
            files_in_use: Some(20),
            memory_limit: memory_limit(Err(io::ErrorKind::PermissionDenied.into()), host),
            memory_in_use: Some(100 * MIB),
        };
        assert_eq!(unreadable.memory_limit, None);
        let known = Known {
            readings: first_readings(unreadable, host),
            held: 0,
        };
        assert_eq!(known.readings.memory_limit, host());
        assert_eq!(
            known.fill_in(unreadable, 10, Some(MIB)).memory_limit,
            host()
        );
        assert_eq!(known.unread(unreadable), ["memory limit"]);
        let readable = Readings {
            memory_limit: Some(512 * MIB),
            ..unreadable
        };
        assert_eq!(
            known.fill_in(readable, 10, Some(MIB)).memory_limit,
            Some(512 * MIB)
        );
        assert_eq!(first_readings(readable, host), readable);
        assert_eq!(first_readings(unreadable, || None), unreadable);
    }

    #[test]
    fn a_failed_cgroup_read_keeps_the_container_bound_until_the_next_measurement() {
        let host = || Some(65_536 * MIB);
        let limits = ProcessLimits::on_host(Host {
            file_limit: 100_000,
            other_memory: 350 * MIB,
            connection_memory: MIB,
            memory_limit: memory_limit(Ok(Some(512 * MIB)), host),
            ..Host::default()
        });
        limits.max_connections(0);
        let limited = limits.max_connections(100);
        assert_eq!(limited.max, KEPT_CONNECTIONS);
        assert_eq!(
            limited.limited_by,
            Some((ProcessLimitKind::Memory, 512 * MIB))
        );
        for error in [
            io::ErrorKind::PermissionDenied,
            io::ErrorKind::Other,
            io::ErrorKind::InvalidData,
        ] {
            limits.change_host(|h| h.memory_limit = memory_limit(Err(error.into()), host));
            assert_eq!(limits.max_connections(100), limited);
        }
        limits.change_host(|h| h.memory_limit = memory_limit(Ok(Some(1024 * MIB)), host));
        let recovered = limits.max_connections(100);
        assert!(recovered.max > 100);
        assert_eq!(
            recovered.limited_by,
            Some((ProcessLimitKind::Memory, 1024 * MIB))
        );
    }

    fn by(kind: ProcessLimitKind, max: u64) -> Allowance {
        Allowance {
            max,
            limited_by: Some((kind, 1_000)),
        }
    }

    proptest! {
        // A node keeps the most that any reading of the last ten seconds
        // allowed, as far as every later one left enough free with that many. It
        // keeps nothing that no reading has allowed for about twenty.
        #[test]
        fn a_node_closes_connections_after_ten_seconds_of_fewer_or_when_too_little_is_free(
            readings in proptest::collection::vec((1u64..=3, 5u64..60, 0u64..60), 1..80),
        ) {
            let start = Instant::now();
            let mut keeps = Keeps::default();
            let mut seen: Vec<(u64, u64, u64)> = Vec::new();
            let mut at = 0;
            for (step, allowed, more) in readings {
                at += step;
                let meanwhile = allowed + more;
                seen.push((at, allowed, meanwhile));
                let kept = keeps
                    .read(
                        start + Duration::from_secs(at),
                        by(ProcessLimitKind::OpenFiles, allowed),
                        by(ProcessLimitKind::OpenFiles, meanwhile),
                    )
                    .max;
                prop_assert!(kept <= meanwhile);
                let (mut least, mut most) = (0, 0);
                for (index, (when, allowed, _)) in seen.iter().enumerate() {
                    if when + 10 >= at {
                        let left = seen[index..].iter().map(|(.., meanwhile)| *meanwhile).min();
                        least = least.max(left.unwrap_or(0).min(*allowed));
                    }
                    // Ten seconds, twice, and the time to the reading that ends each.
                    if when + 2 * 10 + 2 * 3 >= at {
                        most = most.max(*allowed);
                    }
                }
                prop_assert!((least..=most).contains(&kept), "keeps {kept} after {seen:?}");
            }
        }
    }

    #[test]
    fn one_reading_after_a_long_silence_closes_nothing() {
        let start = Instant::now();
        let files = |max| by(ProcessLimitKind::OpenFiles, max);
        let mut keeps = Keeps::default();
        assert_eq!(keeps.read(start, files(200), files(300)), files(200));
        let later = start + 6 * CLOSE_AFTER;
        assert_eq!(keeps.read(later, files(50), files(300)), files(200));
        let closes = later + CLOSE_AFTER;
        assert_eq!(keeps.read(closes, files(60), files(300)), files(60));
    }

    #[test]
    fn what_a_node_keeps_names_the_limit_that_set_its_number() {
        let start = Instant::now();
        let files = |max| by(ProcessLimitKind::OpenFiles, max);
        let memory = |max| by(ProcessLimitKind::Memory, max);
        let mut keeps = Keeps::default();
        assert_eq!(keeps.read(start, files(70), files(90)), files(70));
        assert_eq!(keeps.read(start, memory(50), memory(80)), files(70));
        assert_eq!(keeps.read(start, memory(50), memory(60)), memory(60));
        let closes = start + CLOSE_AFTER;
        assert_eq!(keeps.read(closes, files(40), memory(60)), memory(50));
    }

    /// Everything else in a small container grows to just under half of its
    /// memory, from a start that left most of it to the pool. What one reading
    /// takes away is closed by the next.
    #[tokio::test(start_paused = true)]
    async fn a_node_that_waits_to_close_connections_stays_within_its_memory() {
        // In MiB: the limit, what everything else uses first and last, and its
        // growth in a second. In KiB: one connection. Then the connections left,
        // as many as if the node had closed them at once.
        for (limit, first, last, growth, connection, left) in [
            (512, 120, 240, 20, 256, 128),
            (1_024, 200, 480, 20, 256, 256),
            (1_024, 200, 480, 40, 102, 642),
            (2_048, 400, 900, 40, 256, 992),
            (1_024, 200, 480, 10, 102, 642),
        ] {
            let limits = ProcessLimits::on_host(Host {
                file_limit: 1_000_000,
                memory_limit: Some(limit * MIB),
                other_memory: first * MIB,
                connection_memory: connection * 1_024,
                ..Host::default()
            });
            let read = |held| limits.keeps(limits.max_connections(held)).max;
            // The first ten connections show what memory one takes.
            limits.max_connections(0);
            let mut held = read(10);
            let mut keeps = read(held);
            let growing = (first..last).step_by(growth).skip(1);
            for other in growing.chain(std::iter::repeat(last)).take(60) {
                tokio::time::advance(Duration::from_secs(1)).await;
                let in_use = other * MIB + held * connection * 1_024;
                assert!(
                    in_use < limit * MIB,
                    "{} of {limit} MiB in use once everything else uses {other}",
                    in_use / MIB
                );
                limits.change_host(|host| host.other_memory = other * MIB);
                held = held.min(keeps);
                keeps = read(held);
            }
            assert_eq!((held, keeps), (left, left), "of {limit} MiB");
        }
    }

    /// Clients come to a full pool, and each waits for a file. With the wait
    /// alone the last one would get in after 22 to 44 seconds.
    #[tokio::test(start_paused = true)]
    async fn clients_that_wait_for_a_file_get_one_within_seconds() {
        for (limit, clients, seconds) in [
            (1_024, 50, 2),
            (1_024, 200, 3),
            (1_024, 400, 5),
            (4_096, 400, 4),
        ] {
            let mut other = 15;
            let limits = ProcessLimits::on_host(Host {
                file_limit: limit,
                other_files: other,
                ..Host::default()
            });
            let read = |held| limits.keeps(limits.max_connections(held)).max;
            let mut held = read(0);
            let mut waiting = clients;
            let mut waited = 0;
            while waited < 60 {
                let enter = waiting.min(limit - other - held);
                waiting -= enter;
                other += enter;
                if waiting == 0 {
                    break;
                }
                limits.change_host(|host| host.other_files = other);
                held = held.min(read(held));
                tokio::time::advance(Duration::from_secs(1)).await;
                waited += 1;
            }
            assert_eq!(waited, seconds, "{clients} clients at {limit} files");
        }
    }

    #[test]
    fn a_cost_measured_too_high_takes_no_connection_that_fits() {
        // Fifty connections of 1 MiB, measured at 64 MiB each because the
        // process grew while the first ones opened. By that cost they would take
        // more than the whole limit.
        let reading = readings(None, Some((2_048 * MIB, 1_200 * MIB)));
        assert_eq!(allowance(reading, 50, Some(64 * MIB)).max, 50);
    }

    /// Seventy connections of 1 MiB, measured at 40 MiB each.
    #[test]
    fn a_cost_measured_too_high_neither_ends_the_wait_nor_holds_up_the_closing() {
        let meanwhile = |in_use| {
            let reading = readings(None, Some((2_048 * MIB, in_use * MIB)));
            allowance_meanwhile(reading, 70, Some(40 * MIB)).max
        };
        // 1,792 MiB is the usable part.
        assert_eq!(meanwhile(1_792), 70);
        // Ten connections of their real size are missing.
        let kept = meanwhile(1_802);
        assert!((50..=60).contains(&kept), "keeps {kept}");
    }

    #[test]
    fn a_process_without_a_free_file_uses_its_whole_limit() {
        let full = || Err(io::Error::from(Errno::MFILE));
        assert_eq!(files_in_use(full(), Some(1_024)), Some(1_024));
        assert_eq!(files_in_use(Ok(100), Some(1_024)), Some(99));
        let unlisted = Err(io::Error::from(io::ErrorKind::NotFound));
        assert_eq!(files_in_use(unlisted, Some(1_024)), None);
    }

    #[test]
    fn proc_fields_read_in_bytes() {
        let status = "Name:\ttokeirad\nVmRSS:\t  204800 kB\nThreads:\t8\n";
        assert_eq!(kib_field(status, "VmRSS:"), Some(200 * MIB));
        assert_eq!(kib_field(status, "VmSwap:"), None);
    }
}
