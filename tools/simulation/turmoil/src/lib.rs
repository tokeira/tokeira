//! Tokeira's real engine code on turmoil's simulated hosts and network.
//!
//! A scenario runs listener-backed engine nodes as turmoil hosts, drives them
//! through the public gRPC API from a scripted worker host, and checks what
//! happened. Every scenario has four parts, one module each:
//!
//! - [`topology`]: who runs. One node, or a placement controller and two or
//!   three nodes on a shared store, or the nodes of two releases and two
//!   controllers in an upgrade. [`topology::Run`] holds the simulation and
//!   drives it.
//! - [`workload`]: what the worker does, through the public API, and the
//!   histories it reads back. In a scenario that asks only whether every shard
//!   is served, [`probe`] takes its place.
//! - [`faults`]: what goes wrong, and when. Faults are applied between
//!   simulation steps, triggered by a simulated time or by something the
//!   worker has seen. One can also hit a single call to the store, or all calls
//!   of a kind for a while. A schedule is written out, or drawn from the seed.
//!   [`wakes`] loses and delays what wakes the loops that rest.
//! - [`oracle`]: what must hold. Some checks run on every tick against the
//!   shared store, or on each message between a controller and a node; others run
//!   on the histories after the run. [`looks`] says when a loop has looked for
//!   work, and when it had to.
//!
//! The scenarios themselves are the tests in `tests/scenarios/`, one module
//! per area of the engine.
//!
//! Every node reads the time from [`SimClock`], so the deadlines it stamps
//! and the scanners that judge them follow the simulation, and a run returns
//! a [`Trace`] that is the same for one seed on every run.

pub mod faults;
mod fleet;
pub mod looks;
pub mod oracle;
pub mod probe;
mod releases;
pub mod topology;
pub mod wakes;
pub mod workload;

use std::{
    collections::BTreeMap,
    fmt,
    future::Future,
    pin::Pin,
    sync::Mutex,
    time::{Duration, SystemTime},
};

use connectrpc::client::{Http2Connection, Http2ConnectionBuilder};
use http::Uri;
use hyper_util::rt::TokioIo;
use time::OffsetDateTime;
use tokeira_clock::Clock;
use tokeira_proto::{
    common::{Payload, Payloads},
    enums::EventType,
    history::HistoryEvent,
};
use tokeira_storage::{LeaseCall, LeaseFaultNews};
use tokeira_types::ShardId;
use tokio::runtime::Handle;
use tonic::transport::{Channel, Endpoint};
use turmoil::net::TcpStream;

/// Simulated host name of the scripted worker.
pub const WORKER: &str = "worker";
/// Port every engine node serves gRPC on, inside the simulated network.
pub const PORT: u16 = 7233;
/// The namespace every scenario's workflows run in.
pub const NAMESPACE: &str = "default";
const IDENTITY: &str = "turmoil-worker";

/// The wall-clock time every simulated host starts at: 2026-01-01T00:00:00Z.
///
/// turmoil starts its clocks at the real time by default, so a run would
/// stamp different times on every run. Fixing the start keeps the times the
/// engine stamps, and with them a run's trace, the same for one seed.
pub const EPOCH_UNIX_SECONDS: u64 = 1_767_225_600;

/// [`EPOCH_UNIX_SECONDS`] as the start time turmoil's builder takes.
pub fn epoch() -> SystemTime {
    SystemTime::UNIX_EPOCH + Duration::from_secs(EPOCH_UNIX_SECONDS)
}

/// The engine's clock on a simulated host: turmoil's simulated time, counted
/// from the run's [`epoch`].
///
/// Every node in a run, and every store handle a node, the controller or an
/// oracle holds, gets this clock, so a deadline one of them stamps is judged
/// against the same time by all of them. Each host reads its own simulated
/// clock, and turmoil moves every host's clock together.
///
/// # Panics
///
/// When read off a simulated host, where there is no simulated time to read.
/// The engine reads its clock from tasks on the host's runtime, so a panic
/// here means some engine code read the clock from a thread turmoil does not
/// drive.
///
/// Also when the host's runtime has handed work to a thread of its own, for
/// instance to look a name up in the machine's DNS. Such work ends when the
/// machine gets to it, so the seed no longer decides the run. The change is
/// small, a runtime that looks for work a few times more or less, and shows only
/// now and then, much later, as two tasks that have changed places.
#[derive(Clone, Copy, Debug, Default)]
pub struct SimClock;

impl Clock for SimClock {
    fn now(&self) -> OffsetDateTime {
        let since_epoch =
            turmoil::since_epoch().expect("the engine reads its clock only on a simulated host");
        // Tokio keeps such a thread for ten seconds of the machine's time, and a
        // node reads its clock all the time.
        if let Ok(runtime) = Handle::try_current() {
            assert_eq!(
                runtime.metrics().num_blocking_threads(),
                0,
                "a simulated host gave work to a thread, whose pace no seed decides; \
                 give the engine a simulated replacement for what blocks there"
            );
        }
        OffsetDateTime::UNIX_EPOCH + since_epoch
    }
}

/// What a run observed, in order, and the histories its workflows ended with.
///
/// Every value in it is simulated: times count from the [`epoch`], and run
/// ids and node incarnation ids are left out. So two runs from one seed can
/// be compared with `==`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Trace {
    /// One line per observation: simulated milliseconds, then what was seen.
    pub steps: Vec<String>,
    /// Each workflow's history, by the role the workload gave it, such as
    /// `"workflow"`, `"parent"` or `"child"`.
    pub histories: BTreeMap<String, Vec<Event>>,
    /// Each change of a shard's owner that the lease observer saw. Empty
    /// without it.
    pub owners: Vec<Ownership>,
    /// Every round of the [`probe`]'s offers. Empty without it.
    pub rounds: Vec<Round>,
    /// What came of the faults planned for store calls.
    pub store_faults: Vec<StoreFault>,
    /// How many membership streams each node opened at the controller.
    pub membership_streams: BTreeMap<String, usize>,
    /// How many lease and control calls of each kind each host made.
    pub store_calls: BTreeMap<(&'static str, LeaseCall), usize>,
    /// Every page that a loop that rests has read. Empty unless the run was asked to record
    /// them.
    pub looks: Vec<looks::Look>,
}

/// A shard's owner from `at` on, as the store has it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Ownership {
    /// Simulated time since the run started.
    pub at: Duration,
    /// The shard.
    pub shard: ShardId,
    /// The epoch of its lease.
    pub epoch: u64,
    /// The host of its owner, or `None` when nobody has it.
    pub host: Option<String>,
}

/// One round of a [`probe`]: a start for `shard`, offered to each node in turn
/// until one accepts it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Round {
    /// The node that was asked first.
    pub first: &'static str,
    /// The shard that the workflow is at home on.
    pub shard: ShardId,
    /// When the first node was asked, since the run started.
    pub began: Duration,
    /// When the round ended.
    pub ended: Duration,
    /// The node that accepted the start, or `None` when all refused it.
    pub by: Option<&'static str>,
}

/// What came of a planned fault: that a host's store call met it, or that the
/// host has given up a call that never answers.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StoreFault {
    /// Simulated time since the run started, to the tick.
    pub at: Duration,
    /// The host that made the call.
    pub host: &'static str,
    /// Which call and which fault.
    pub news: LeaseFaultNews,
}

/// One history event, as a scenario checks it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Event {
    /// The event's id within its history.
    pub id: i64,
    /// What happened.
    pub kind: EventType,
    /// When the node stamped the event, in simulated milliseconds since the
    /// [`epoch`].
    pub stamped_ms: i64,
}

impl Trace {
    /// The history the workload recorded for `role`; empty if it recorded
    /// none, for instance because the run gave up before reading it.
    pub fn history(&self, role: &str) -> &[Event] {
        self.histories.get(role).map_or(&[], Vec::as_slice)
    }

    /// Whether the history recorded for `role` ends with its workflow
    /// completing.
    pub fn completed(&self, role: &str) -> bool {
        self.history(role)
            .last()
            .is_some_and(|event| event.kind == EventType::WorkflowExecutionCompleted)
    }

    /// Whether any step contains `text`.
    pub fn saw(&self, text: &str) -> bool {
        self.steps.iter().any(|step| step.contains(text))
    }
}

impl fmt::Display for Trace {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        for step in &self.steps {
            writeln!(formatter, "{step}")?;
        }
        Ok(())
    }
}

/// Record that a host saw `what`, stamped with the simulated time. Call it
/// only from a simulated host.
fn observe(trace: &Mutex<Trace>, what: impl Into<String>) {
    record(trace, elapsed(), what);
}

/// Record `what` at simulated time `at`, for code outside the hosts, such as
/// the loop that applies faults between steps.
fn record(trace: &Mutex<Trace>, at: Duration, what: impl Into<String>) {
    let what = what.into();
    trace
        .lock()
        .expect("trace lock is never poisoned")
        .steps
        .push(format!("{:>7} ms  {what}", at.as_millis()));
}

/// Record a workflow's history under `role`, one step per event.
fn record_history(trace: &Mutex<Trace>, role: &str, events: Vec<HistoryEvent>) {
    let epoch_ms = i64::try_from(EPOCH_UNIX_SECONDS).expect("the epoch fits an i64") * 1_000;
    let events: Vec<Event> = events
        .into_iter()
        .map(|event| Event {
            id: event.event_id,
            kind: EventType::try_from(event.event_type).unwrap_or(EventType::Unspecified),
            stamped_ms: event.event_time.map_or(0, |time| {
                time.seconds * 1_000 + i64::from(time.nanos) / 1_000_000 - epoch_ms
            }),
        })
        .collect();
    for event in &events {
        observe(
            trace,
            format!(
                "{role} event {} stamped {} ms: {}",
                event.id,
                event.stamped_ms,
                event.kind.as_str_name()
            ),
        );
    }
    trace
        .lock()
        .expect("trace lock is never poisoned")
        .histories
        .insert(role.to_owned(), events);
}

/// Simulated time since the run started, as the current host sees it.
fn elapsed() -> Duration {
    turmoil::sim_elapsed().unwrap_or_default()
}

/// How long a client remembers a call it has given up: longer than any run.
///
/// Unless told otherwise, h2 forgets it after one second on the machine's clock.
/// The calls that remain on the connection then change their order, which is the
/// order in which they end when the connection breaks. A slow machine would play
/// another run than a fast one.
///
/// h2 remembers at most 50 such calls of a connection, and forgets a further one
/// at once. That follows a count and not a clock, so it's the same in every run.
const REMEMBER_CALLS_FOR: Duration = Duration::from_secs(24 * 60 * 60);

/// A gRPC channel to `endpoint` over turmoil's TCP. It connects when it's first
/// used, and again after its connection broke.
fn turmoil_channel(endpoint: Endpoint) -> Channel {
    endpoint
        .http2_reset_stream_duration(REMEMBER_CALLS_FOR)
        .connect_with_connector_lazy(turmoil_connector())
}

/// Settings for a connection to a controller, to go with a turmoil connector.
fn turmoil_connection() -> Http2ConnectionBuilder {
    Http2Connection::builder().h2_settings(|settings| {
        settings.reset_stream_duration(REMEMBER_CALLS_FOR);
    })
}

type ConnectFuture = Pin<Box<dyn Future<Output = std::io::Result<TokioIo<TcpStream>>> + Send>>;

/// Dials the host and port a URI names over turmoil's simulated TCP. tonic
/// and connect-rust both accept it as a connector.
fn turmoil_connector() -> impl tower::Service<
    Uri,
    Response = TokioIo<TcpStream>,
    Error = std::io::Error,
    Future = ConnectFuture,
> + Clone
+ Send
+ 'static {
    turmoil_connector_to(|uri| async move {
        let host = uri.host().ok_or_else(|| {
            std::io::Error::new(std::io::ErrorKind::InvalidInput, "the URI names no host")
        })?;
        let port = uri.port_u16().unwrap_or(80);
        TcpStream::connect(format!("{host}:{port}")).await
    })
}

/// As [`turmoil_connector`], but `connect` says where a URI leads.
fn turmoil_connector_to<F, Fut>(
    connect: F,
) -> impl tower::Service<
    Uri,
    Response = TokioIo<TcpStream>,
    Error = std::io::Error,
    Future = ConnectFuture,
> + Clone
+ Send
+ 'static
where
    F: Fn(Uri) -> Fut + Clone + Send + 'static,
    Fut: Future<Output = std::io::Result<TcpStream>> + Send + 'static,
{
    tower::service_fn(move |uri: Uri| {
        let connecting = connect(uri);
        Box::pin(async move { Ok(TokioIo::new(connecting.await?)) }) as ConnectFuture
    })
}

fn text_payloads(text: &str) -> Payloads {
    Payloads {
        payloads: vec![Payload {
            metadata: [("encoding".to_owned(), b"json/plain".to_vec())].into(),
            data: format!("\"{text}\"").into_bytes(),
            ..Default::default()
        }],
    }
}

#[cfg(test)]
mod tests {
    use std::panic::catch_unwind;

    use super::*;

    // Invariant: a host that has given work to a thread reads no time any more.
    #[test]
    fn the_clock_refuses_a_host_with_a_thread_of_its_own() {
        let mut sim = turmoil::Builder::new().build();
        sim.client("host", async {
            SimClock.now();
            tokio::task::spawn_blocking(|| ()).await?;
            assert!(catch_unwind(|| SimClock.now()).is_err());
            Ok(())
        });
        sim.run().expect("the host ends well");
    }
}
