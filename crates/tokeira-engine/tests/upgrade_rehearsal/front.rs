//! The client side of a run: calls that behave as an SDK's do behind a load
//! balancer.
//!
//! A node answers `UNAVAILABLE` to a start or a poll for a shard that another
//! node owns, and doesn't forward it. A client that stays with one node would
//! ask the wrong one for ever; behind a balancer its next attempt reaches the
//! next node. So each attempt of a call goes to the next node in the list, and
//! the number of attempts is part of what a run measures.

use std::{
    collections::BTreeMap,
    fmt,
    path::PathBuf,
    str::FromStr as _,
    sync::{
        Arc, Mutex, RwLock,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};

use anyhow::{Context, Result, ensure};
use prost::Message;
use serde_json::{Value, json};
use tokeira_proto::public::temporal::api::{
    operatorservice::v1 as operator, workflowservice::v1 as workflow,
};
use tokio::{
    net::TcpStream,
    task::JoinHandle,
    time::{Instant, interval, sleep, timeout},
};
use tonic::{
    Code, Status,
    client::Grpc,
    codegen::http::uri::PathAndQuery,
    transport::{Channel, Endpoint},
};
use tonic_prost::ProstCodec;
use uuid::Uuid;

use crate::{excused::lost_connection, record::Recorder, texts, wait::until};

/// How long one attempt of a call may take: the Go SDK's limit
/// (`internal/internal_utils.go @ v1.44.0`). The Rust SDK waits for 30 s, so a
/// run that hangs a node would show less there.
const ATTEMPT: Duration = Duration::from_secs(10);
/// A poll's deadline: the server holds a poll for a minute, and answers it
/// before this.
const POLL: Duration = Duration::from_secs(70);
/// A server takes 200 calls at once on a connection, and a poll is a call for
/// as long as it waits. Polls get connections of their own, so that waiting
/// workers never keep a start or a signal out.
const POLL_CHANNELS: usize = 4;
/// How long a node may take no connection before it counts as gone: a program
/// that is started again needs a few seconds.
const COMES_BACK: Duration = Duration::from_secs(10);
/// A history can be longer than tonic's own 4 MiB for an answer.
const LARGEST_ANSWER: usize = 64 << 20;
/// How an attempt counts that asked a node for another one's shard.
pub(crate) const ELSEWHERE: &str = "another node's shard";
/// How an attempt counts that met a page of the balancer and no node.
pub(crate) const BALANCER: &str = "the balancer's page";
/// What tonic says of an answer whose body isn't gRPC's.
const NO_FRAME: &str = "protocol error: received message with invalid compression flag";
/// An attempt that takes this long gets a line of its own in a stage that asks
/// for it. Without an upgrade one takes a tenth of this.
const SLOW: Duration = Duration::from_millis(500);

/// A request that names its call and its answer, so that a call site can't
/// pair the wrong ones.
pub(crate) trait Rpc: Message + Clone + Default + 'static {
    type Answer: Message + Default + 'static;
    const NAME: &'static str;
    const PATH: &'static str;
}

macro_rules! rpcs {
    ($service:literal, $package:ident: $($name:literal $request:ident $answer:ident;)+) => {$(
        impl Rpc for $package::$request {
            type Answer = $package::$answer;
            const NAME: &'static str = $name;
            const PATH: &'static str = concat!("/", $service, "/", $name);
        }
    )+};
}

rpcs! { "temporal.api.workflowservice.v1.WorkflowService", workflow:
    "RegisterNamespace" RegisterNamespaceRequest RegisterNamespaceResponse;
    "DescribeNamespace" DescribeNamespaceRequest DescribeNamespaceResponse;
    "StartWorkflowExecution" StartWorkflowExecutionRequest StartWorkflowExecutionResponse;
    "SignalWorkflowExecution" SignalWorkflowExecutionRequest SignalWorkflowExecutionResponse;
    "UpdateWorkflowExecution" UpdateWorkflowExecutionRequest UpdateWorkflowExecutionResponse;
    "TerminateWorkflowExecution" TerminateWorkflowExecutionRequest TerminateWorkflowExecutionResponse;
    "DescribeWorkflowExecution" DescribeWorkflowExecutionRequest DescribeWorkflowExecutionResponse;
    "GetWorkflowExecutionHistory" GetWorkflowExecutionHistoryRequest GetWorkflowExecutionHistoryResponse;
    "ListWorkflowExecutions" ListWorkflowExecutionsRequest ListWorkflowExecutionsResponse;
    "CountWorkflowExecutions" CountWorkflowExecutionsRequest CountWorkflowExecutionsResponse;
    "PollWorkflowTaskQueue" PollWorkflowTaskQueueRequest PollWorkflowTaskQueueResponse;
    "RespondWorkflowTaskCompleted" RespondWorkflowTaskCompletedRequest RespondWorkflowTaskCompletedResponse;
    "PollActivityTaskQueue" PollActivityTaskQueueRequest PollActivityTaskQueueResponse;
    "RespondActivityTaskCompleted" RespondActivityTaskCompletedRequest RespondActivityTaskCompletedResponse;
    "RespondActivityTaskCompletedById" RespondActivityTaskCompletedByIdRequest RespondActivityTaskCompletedByIdResponse;
    "RespondActivityTaskFailed" RespondActivityTaskFailedRequest RespondActivityTaskFailedResponse;
    "PollNexusTaskQueue" PollNexusTaskQueueRequest PollNexusTaskQueueResponse;
    "RespondNexusTaskCompleted" RespondNexusTaskCompletedRequest RespondNexusTaskCompletedResponse;
    "StartActivityExecution" StartActivityExecutionRequest StartActivityExecutionResponse;
    "DescribeActivityExecution" DescribeActivityExecutionRequest DescribeActivityExecutionResponse;
    "SetWorkerDeploymentCurrentVersion" SetWorkerDeploymentCurrentVersionRequest SetWorkerDeploymentCurrentVersionResponse;
    "SetWorkerDeploymentRampingVersion" SetWorkerDeploymentRampingVersionRequest SetWorkerDeploymentRampingVersionResponse;
    "DescribeWorkerDeployment" DescribeWorkerDeploymentRequest DescribeWorkerDeploymentResponse;
    "CreateSchedule" CreateScheduleRequest CreateScheduleResponse;
    "StartBatchOperation" StartBatchOperationRequest StartBatchOperationResponse;
}

rpcs! { "temporal.api.operatorservice.v1.OperatorService", operator:
    "AddSearchAttributes" AddSearchAttributesRequest AddSearchAttributesResponse;
    "ListSearchAttributes" ListSearchAttributesRequest ListSearchAttributesResponse;
    "CreateNexusEndpoint" CreateNexusEndpointRequest CreateNexusEndpointResponse;
    "ListNexusEndpoints" ListNexusEndpointsRequest ListNexusEndpointsResponse;
}

/// One address, with the connections to it.
#[derive(Debug)]
pub(crate) struct Node {
    pub(crate) address: String,
    calls: Channel,
    polls: Vec<Channel>,
    turn: AtomicUsize,
}

impl Node {
    fn new(address: String) -> Result<Arc<Self>> {
        let endpoint = Endpoint::from_shared(format!("http://{address}"))
            .with_context(|| format!("{address} is no address"))?
            .connect_timeout(Duration::from_secs(2))
            .tcp_nodelay(true);
        Ok(Arc::new(Self {
            // A node of the list may not be up yet, or not any more, so the
            // first call connects.
            calls: endpoint.connect_lazy(),
            polls: (0..POLL_CHANNELS)
                .map(|_| endpoint.connect_lazy())
                .collect(),
            address,
            turn: AtomicUsize::new(0),
        }))
    }

    /// One attempt at this node, whoever owns the shard.
    pub(crate) async fn ask<R: Rpc>(
        &self,
        request: R,
        limit: Duration,
    ) -> Result<R::Answer, Status> {
        send(self.calls.clone(), request, limit).await
    }

    async fn poll<R: Rpc>(&self, request: R) -> Result<R::Answer, Status> {
        let turn = self.turn.fetch_add(1, Ordering::Relaxed) % self.polls.len();
        send(self.polls[turn].clone(), request, POLL).await
    }
}

async fn send<R: Rpc>(channel: Channel, request: R, limit: Duration) -> Result<R::Answer, Status> {
    let mut grpc = Grpc::new(channel).max_decoding_message_size(LARGEST_ANSWER);
    let mut request = tonic::Request::new(request);
    request.set_timeout(limit);
    let work = async {
        grpc.ready()
            .await
            .map_err(|error| Status::from_error(error.into()))?;
        let path = PathAndQuery::from_str(R::PATH).expect("the paths above are paths");
        grpc.unary(request, path, ProstCodec::default())
            .await
            .map(tonic::Response::into_inner)
            .map_err(by_http_status)
    };
    // The header asks the server to keep the limit. A server that hangs, or a
    // connection that takes for ever, needs it kept here as well.
    timeout(limit + Duration::from_secs(1), work)
        .await
        .unwrap_or_else(|_| Err(Status::deadline_exceeded("no answer within the limit")))
}

/// A balancer that has just lost the node behind a call answers with a page of
/// its own: an HTTP status and no gRPC one. By gRPC's table 502, 503 and 504 are
/// UNAVAILABLE, and grpc-go goes by it (`internal/transport/http_util.go`).
/// tonic takes the first byte of the page for a compression flag before it looks
/// at the status, and says INTERNAL. The Rust SDK asks again after INTERNAL too.
/// This client can't, because INTERNAL from a server is what a run looks for.
pub(crate) fn by_http_status(status: Status) -> Status {
    let page = status.code() == Code::Internal
        && status.message().starts_with(NO_FRAME)
        && [
            "502 Bad Gateway",
            "503 Service Unavailable",
            "504 Gateway Timeout",
        ]
        .iter()
        .any(|http| status.message().ends_with(http));
    if page {
        Status::unavailable(status.message())
    } else {
        status
    }
}

/// What an attempt came to, as the run counts it.
pub(crate) fn verdict(status: &Status) -> String {
    match status.code() {
        // Apart from a server's UNAVAILABLE, which can have other reasons.
        Code::Unavailable if status.message().starts_with(NO_FRAME) => BALANCER.to_owned(),
        Code::ResourceExhausted if status.message() == texts::START_LIMIT => {
            "ResourceExhausted by the start limit".to_owned()
        }
        // Every call can meet this one at any time, so it says nothing of an
        // upgrade. The other refusals would drown in it.
        Code::Unavailable if status.message().starts_with(texts::ELSEWHERE) => ELSEWHERE.to_owned(),
        _ if timed_out(status) => "no answer in time".to_owned(),
        _ if lost_connection(status) => "no connection".to_owned(),
        code => format!("{code:?}"),
    }
}

/// The attempt's own limit ran out, here or at the server. Which of the two
/// notices first is chance, so they count as one.
fn timed_out(status: &Status) -> bool {
    status.code() == Code::DeadlineExceeded
        || (lost_connection(status) && status.message().contains("Timeout expired"))
}

/// The answers after which an SDK asks again. INTERNAL isn't one of them: the
/// run records it with the call's name, because no upgrade may cause one.
pub(crate) fn worth_another_try(status: &Status) -> bool {
    matches!(
        status.code(),
        Code::Unavailable | Code::ResourceExhausted | Code::Aborted
    ) || timed_out(status)
        || lost_connection(status)
}

/// The pause before the next attempt, after `attempts` of them: the Rust SDK's
/// values (`temporalio-client` 1.0.0, `retry.rs`).
fn pause(status: &Status, attempts: u32, polling: bool) -> Duration {
    let (first, factor, most) = if status.code() == Code::ResourceExhausted {
        (1.0, 2.0, 10.0)
    } else if polling {
        (0.2, 2.0, 10.0)
    } else {
        (0.1, 1.7, 5.0)
    };
    // The exponent is held down where every pause is at its limit already.
    let exponent = i32::try_from(attempts.saturating_sub(1).min(30)).expect("at most 30");
    let grown = (first * f64::powi(factor, exponent)).min(most);
    // A fifth up or down, so that calls refused together don't return together.
    let chance = Uuid::new_v4().as_fields().0;
    let share = 0.8 + 0.4 * f64::from(chance) / f64::from(u32::MAX);
    Duration::from_secs_f64(grown * share)
}

/// The count of one kind of call.
#[derive(Clone, Debug, Default)]
pub(crate) struct Calls {
    /// Calls that ended, with or without success.
    pub(crate) calls: u64,
    /// Each answer to an attempt, by status.
    pub(crate) answers: BTreeMap<String, u64>,
    /// How many calls took how many attempts until they succeeded.
    pub(crate) attempts: BTreeMap<u32, u64>,
    /// How many calls took how many milliseconds until they succeeded, with
    /// the pauses. An exact count for each millisecond stays small over hours.
    pub(crate) took: BTreeMap<u64, u64>,
}

impl Calls {
    pub(crate) fn succeeded(&self) -> u64 {
        self.took.values().sum()
    }

    pub(crate) fn failed(&self) -> u64 {
        self.calls - self.succeeded()
    }

    /// The time within which `share` of the calls that succeeded did so.
    pub(crate) fn within(&self, share: f64) -> Option<u64> {
        // Whole calls: the rank of the last one that has to be inside.
        let rank = (self.succeeded() as f64 * share).ceil().max(1.0) as u64;
        let mut seen = 0;
        self.took
            .iter()
            .find(|(_, count)| {
                seen += **count;
                seen >= rank
            })
            .map(|(took, _)| *took)
    }

    fn report(&self) -> Value {
        json!({
            "calls": self.calls,
            "failed": self.failed(),
            "answers": self.answers,
            "attempts": self.attempts,
            "median_ms": self.within(0.5),
            "p99_ms": self.within(0.99),
            "longest_ms": self.took.keys().next_back(),
        })
    }
}

/// A call that ended without success.
#[derive(Debug)]
pub(crate) struct Failed {
    pub(crate) rpc: &'static str,
    pub(crate) status: Status,
    pub(crate) attempts: u32,
    pub(crate) after: Duration,
}

impl fmt::Display for Failed {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self {
            rpc,
            status,
            attempts,
            after,
        } = self;
        write!(
            formatter,
            "{rpc} failed after {attempts} attempts in {after:?}: {status}"
        )
    }
}

impl std::error::Error for Failed {}

/// The way to the servers, and the count of all that went through it.
#[derive(Debug)]
pub(crate) struct Front {
    nodes: RwLock<Vec<Arc<Node>>>,
    next: AtomicUsize,
    /// How long a call is tried before it counts as failed.
    patience: Duration,
    tally: Mutex<BTreeMap<&'static str, Calls>>,
    recorder: Arc<Recorder>,
    /// Whether each call that a server held up gets a line of its own.
    each: AtomicBool,
}

/// What one call has met so far.
#[derive(Debug, Default)]
struct Met {
    attempts: u32,
    /// Its longest attempt, without the pauses between them.
    longest: Duration,
    answers: BTreeMap<String, u64>,
}

impl Met {
    /// Whether a server made this call wait or fail. That the first node it
    /// asked didn't own the shard is no such thing.
    fn held_up(&self) -> bool {
        self.longest >= SLOW
            || self
                .answers
                .keys()
                .any(|answer| answer != "Ok" && answer != ELSEWHERE)
    }
}

impl Front {
    pub(crate) fn new(
        addresses: &[String],
        patience: Duration,
        recorder: &Arc<Recorder>,
    ) -> Result<Arc<Self>> {
        let front = Self {
            nodes: RwLock::default(),
            next: AtomicUsize::new(0),
            patience,
            tally: Mutex::default(),
            recorder: Arc::clone(recorder),
            each: AtomicBool::new(false),
        };
        front.use_nodes(addresses)?;
        Ok(Arc::new(front))
    }

    /// Has each call that a server holds up recorded by itself from now on, so
    /// that it can be laid beside what the servers did at that moment. It is
    /// for traffic at a steady rate. A fill sends as much as the servers take,
    /// so many of its calls wait, and none of them tells anything.
    pub(crate) fn record_each(&self) {
        self.each.store(true, Ordering::Relaxed);
    }

    /// Replaces the list. A node that stays keeps its connections.
    pub(crate) fn use_nodes(&self, addresses: &[String]) -> Result<()> {
        ensure!(!addresses.is_empty(), "a run needs one address at least");
        let mut nodes = self.nodes.write().expect("no panic holds the list");
        if nodes.iter().map(|node| &node.address).eq(addresses) {
            return Ok(());
        }
        let next = addresses
            .iter()
            .map(
                |address| match nodes.iter().find(|node| &node.address == address) {
                    Some(node) => Ok(Arc::clone(node)),
                    None => Node::new(address.clone()),
                },
            )
            .collect::<Result<Vec<_>>>()?;
        *nodes = next;
        drop(nodes);
        self.recorder.note("nodes", json!({ "nodes": addresses }));
        Ok(())
    }

    /// Follows a file of addresses, one a line, for as long as the task runs.
    pub(crate) fn follow(self: &Arc<Self>, file: PathBuf) -> JoinHandle<()> {
        let front = Arc::clone(self);
        tokio::spawn(async move {
            let mut tick = interval(Duration::from_secs(1));
            loop {
                tick.tick().await;
                let followed = read_addresses(&file).and_then(|list| front.use_nodes(&list));
                if let Err(error) = followed {
                    // The last good list still serves, so the traffic goes on.
                    front
                        .recorder
                        .note("nodes_unreadable", json!({ "error": format!("{error:#}") }));
                }
            }
        })
    }

    pub(crate) fn nodes(&self) -> Vec<Arc<Node>> {
        self.nodes.read().expect("no panic holds the list").clone()
    }

    /// The nodes that take a connection, for work that has to reach each of
    /// them. The list can still name one that has ended. Calls go past it to
    /// the next node, but a stage that asks every node would wait for it in
    /// vain, so it is left out and the recording says so.
    pub(crate) async fn up(&self) -> Result<Vec<Arc<Node>>> {
        let mut up = Vec::new();
        for node in self.nodes() {
            let address = &node.address;
            let every = Duration::from_millis(200);
            let connected = until(COMES_BACK, every, address, || async {
                let connected = TcpStream::connect(address).await;
                Ok(connected.map(drop).map_err(|error| error.to_string()))
            });
            match connected.await {
                Ok(()) => up.push(node),
                Err(error) => self.recorder.note(
                    "node_unreachable",
                    json!({ "node": address, "error": format!("{error:#}") }),
                ),
            }
        }
        ensure!(!up.is_empty(), "no node of the list takes a connection");
        Ok(up)
    }

    /// The node for the attempt after `attempts` others of a call whose turn
    /// was `first`. It reads the list each time, because a call that waits
    /// through an upgrade has to reach nodes that joined meanwhile.
    fn node(&self, first: usize, attempts: u32) -> Arc<Node> {
        let nodes = self.nodes.read().expect("no panic holds the list");
        let turn = first.wrapping_add(attempts as usize);
        Arc::clone(&nodes[turn % nodes.len()])
    }

    /// Makes a call until it succeeds, fails for good or has taken too long.
    /// Every attempt sends the same bytes, and with them the same request ID:
    /// an attempt whose answer was lost doesn't count twice.
    pub(crate) async fn call<R: Rpc>(&self, request: R) -> Result<R::Answer, Failed> {
        let begun = Instant::now();
        let mut met = Met::default();
        let result = self.attempt(request, begun, &mut met).await;
        if self.each.load(Ordering::Relaxed) && met.held_up() {
            self.recorder.note(
                "call_held_up",
                json!({
                    "rpc": R::NAME,
                    "after_ms": millis(begun.elapsed()),
                    "attempts": met.attempts,
                    "longest_ms": millis(met.longest),
                    "answers": met.answers,
                    "succeeded": result.is_ok(),
                }),
            );
        }
        result
    }

    async fn attempt<R: Rpc>(
        &self,
        request: R,
        begun: Instant,
        met: &mut Met,
    ) -> Result<R::Answer, Failed> {
        let first = self.next.fetch_add(1, Ordering::Relaxed);
        loop {
            let node = self.node(first, met.attempts);
            met.attempts += 1;
            let attempts = met.attempts;
            let sent = Instant::now();
            let result = node.ask(request.clone(), ATTEMPT).await;
            let after = begun.elapsed();
            met.longest = met.longest.max(sent.elapsed());
            let answered = result.as_ref().map_or_else(verdict, |_| "Ok".to_owned());
            *met.answers.entry(answered).or_default() += 1;
            match result {
                Ok(answer) => {
                    self.count(R::NAME, |calls| {
                        calls.calls += 1;
                        *calls.answers.entry("Ok".to_owned()).or_default() += 1;
                        *calls.attempts.entry(attempts).or_default() += 1;
                        *calls.took.entry(millis(after)).or_default() += 1;
                    });
                    return Ok(answer);
                }
                Err(status) => {
                    let pause = pause(&status, attempts, false);
                    let over = !worth_another_try(&status) || after + pause > self.patience;
                    self.count(R::NAME, |calls| {
                        calls.calls += u64::from(over);
                        *calls.answers.entry(verdict(&status)).or_default() += 1;
                    });
                    if over {
                        self.report_failure(R::NAME, &status, &node.address, attempts, after);
                        return Err(Failed {
                            rpc: R::NAME,
                            status,
                            attempts,
                            after,
                        });
                    }
                    // The pause is the client's back-off, the behaviour under
                    // measurement, and not a wait for something to happen.
                    sleep(pause).await;
                }
            }
        }
    }

    /// Polls until a server answers, as a worker does for as long as it runs.
    pub(crate) async fn poll<R: Rpc>(&self, request: R) -> R::Answer {
        let first = self.next.fetch_add(1, Ordering::Relaxed);
        let mut attempts = 0;
        loop {
            let node = self.node(first, attempts);
            attempts += 1;
            match node.poll(request.clone()).await {
                Ok(answer) => {
                    self.count(R::NAME, |calls| {
                        *calls.answers.entry("Ok".to_owned()).or_default() += 1;
                    });
                    return answer;
                }
                Err(status) => {
                    self.count(R::NAME, |calls| {
                        *calls.answers.entry(verdict(&status)).or_default() += 1;
                    });
                    if !worth_another_try(&status) {
                        let none = Duration::ZERO;
                        self.report_failure(R::NAME, &status, &node.address, attempts, none);
                    }
                    sleep(pause(&status, attempts, true)).await;
                }
            }
        }
    }

    fn count(&self, rpc: &'static str, change: impl FnOnce(&mut Calls)) {
        let mut tally = self.tally.lock().expect("no panic holds the count");
        change(tally.entry(rpc).or_default());
    }

    fn report_failure(
        &self,
        rpc: &'static str,
        status: &Status,
        node: &str,
        attempts: u32,
        after: Duration,
    ) {
        // A start of an ID that exists is how a stage finds out that it does.
        if status.code() == Code::AlreadyExists {
            return;
        }
        self.recorder.note(
            "call_failed",
            json!({
                "rpc": rpc,
                "status": verdict(status),
                "message": status.message(),
                "node": node,
                "attempts": attempts,
                "after_ms": millis(after),
            }),
        );
    }

    /// The count of one kind of call so far.
    pub(crate) fn calls(&self, rpc: &str) -> Calls {
        self.tally
            .lock()
            .expect("no panic holds the count")
            .get(rpc)
            .cloned()
            .unwrap_or_default()
    }

    /// The count of all calls so far, by name.
    pub(crate) fn report(&self) -> Value {
        self.tally
            .lock()
            .expect("no panic holds the count")
            .iter()
            .map(|(rpc, calls)| ((*rpc).to_owned(), calls.report()))
            .collect::<serde_json::Map<_, _>>()
            .into()
    }
}

pub(crate) fn millis(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

/// The addresses in a file, one a line.
pub(crate) fn read_addresses(file: &std::path::Path) -> Result<Vec<String>> {
    let text = std::fs::read_to_string(file).with_context(|| format!("read {}", file.display()))?;
    let list: Vec<_> = text
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .map(str::to_owned)
        .collect();
    ensure!(!list.is_empty(), "{} names no node", file.display());
    Ok(list)
}
