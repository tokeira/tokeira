//! Spike: drive workflows on a running `tokeirad` with the latest Temporal Rust SDK.
//!
//! One process runs a real SDK worker and a starter against `tokeirad` over gRPC.
//! Pointed at a fast-path namespace it exercises the fast path end to end; pointed
//! at any other namespace it exercises the existing runtime, so the same binary
//! measures both on the same machine.
//!
//! Workflows:
//!
//! - `stage-one`: every stage 1 operation. A timer, a signal the workflow waits
//!   for, an activity that fails its first attempt and is retried, and
//!   completion. The starter checks the result.
//! - `one-activity`: the measured workflow, one activity then completion.
//! - `failing`: the workflow fails, and the starter checks that it failed.
//! - `held`: waits for a signal that never comes, to hold a population open.
//! - `messages`: queries and updates. The run starts with update-with-start, then
//!   takes queries, a sync update, an update its validator rejects, an update
//!   that waits on a timer before it completes, three updates sent at once with a
//!   query alongside, and an update that ends the workflow. The starter checks
//!   every answer, the result, and that the history holds an accepted and a
//!   completed event for each update that got through and nothing for the
//!   rejected one.
//!
//! Modes:
//!
//! - `closed`: `--workflows` runs with `--concurrency` in flight. With `--retry`
//!   every call is retried until it succeeds, so a run survives a server restart.
//! - `rate`: open loop. For each of `--rates`, start workflows at that rate for
//!   `--warmup-secs` and then `--step-secs`. Report the workflows started inside
//!   the measured window as one JSON line, and scrape the engine's metrics at
//!   both ends of the window when `--metrics-url` is given. With
//!   `--visibility-check`, count the namespace's completed runs before the step
//!   and again once its workflows have finished, every 5 s until every run the
//!   step completed is counted or `--visibility-wait-secs` pass, and report how
//!   long that took.
//! - `held`: start `--workflows` held runs, then let the worker settle.
//! - `idle`: run only the worker for `--idle-secs`.

use std::{
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use anyhow::{Context as _, Result, bail};
use clap::{Parser, ValueEnum};
use temporalio_client::{
    Client, ClientOptions, Connection, ConnectionOptions, RegisterNamespaceOptions,
    WorkflowExecuteUpdateOptions, WorkflowFetchHistoryOptions, WorkflowGetResultOptions,
    WorkflowIdConflictPolicy, WorkflowQueryOptions, WorkflowSignalOptions, WorkflowStartOptions,
    WorkflowStartUpdateOptions, WorkflowUpdateWithStartOptions, errors::WorkflowUpdateError, tonic,
};
use temporalio_common::{
    RetryPolicy,
    protos::temporal::api::{
        enums::v1::EventType,
        workflowservice::v1::{CountWorkflowExecutionsRequest, RegisterNamespaceRequest},
    },
};
use temporalio_macros::{activities, workflow, workflow_methods};
use temporalio_sdk::{
    ActivityOptions, ApplicationFailure, Runtime, SyncWorkflowContext, Worker, WorkerOptions,
    WorkflowContext, WorkflowContextView, WorkflowResult,
    activities::{ActivityContext, ActivityError},
    runtime::PollerBehavior,
};
use tokio::{
    io::{AsyncReadExt as _, AsyncWriteExt as _},
    net::TcpStream,
};

#[derive(Debug, Clone, Copy, ValueEnum)]
enum Kind {
    StageOne,
    OneActivity,
    Failing,
    Held,
    Messages,
}

#[derive(Debug, Clone, Copy, ValueEnum)]
enum Mode {
    Closed,
    Rate,
    Held,
    Idle,
}

#[derive(Debug, Parser)]
struct Args {
    /// The frontend's address.
    #[arg(long, default_value = "http://127.0.0.1:7233")]
    address: String,
    /// The namespace to run in.
    #[arg(long, default_value = "fastpath")]
    namespace: String,
    /// The task queue the worker serves.
    #[arg(long, default_value = "fastpath-sdk-run")]
    task_queue: String,
    /// Which workflow to run.
    #[arg(long, value_enum, default_value = "stage-one")]
    kind: Kind,
    /// How to drive it.
    #[arg(long, value_enum, default_value = "closed")]
    mode: Mode,
    /// How many workflows to run (closed and held modes).
    #[arg(long, default_value_t = 1)]
    workflows: u64,
    /// How many to keep in flight at once (closed and held modes).
    #[arg(long, default_value_t = 1)]
    concurrency: u64,
    /// Retry every call until it succeeds or `--retry-secs` pass (closed mode).
    #[arg(long)]
    retry: bool,
    /// How long one workflow keeps retrying.
    #[arg(long, default_value_t = 180)]
    retry_secs: u64,
    /// Workflows per second, one step each (rate mode).
    #[arg(long, value_delimiter = ',', default_value = "10")]
    rates: Vec<f64>,
    /// Seconds at each rate before the measured window.
    #[arg(long, default_value_t = 20)]
    warmup_secs: u64,
    /// Seconds in each measured window.
    #[arg(long, default_value_t = 120)]
    step_secs: u64,
    /// Seconds to wait for a step's workflows to finish.
    #[arg(long, default_value_t = 60)]
    drain_secs: u64,
    /// Give up a step when this many workflows are in flight.
    #[arg(long, default_value_t = 20_000)]
    max_in_flight: u64,
    /// The engine's Prometheus endpoint, scraped at each window's ends.
    #[arg(long)]
    metrics_url: Option<String>,
    /// Where scraped metrics go.
    #[arg(long, default_value = ".")]
    out_dir: PathBuf,
    /// A name for this run, carried into every report line and file name.
    #[arg(long, default_value = "run")]
    label: String,
    /// Seconds the worker keeps running after the held runs start.
    #[arg(long, default_value_t = 30)]
    settle_secs: u64,
    /// Seconds the worker runs idle (idle mode).
    #[arg(long, default_value_t = 3600)]
    idle_secs: u64,
    /// Workers serving the task queue, each with its own connection, pollers,
    /// task slots and sticky queue, as separate worker processes would have.
    /// With temporalio-sdk 1.3.0 a worker gives a run's first workflow task a
    /// fifth of its workflow-task polls (see `--nonsticky-ratio`), so more
    /// workers, not more polls, is how a load raises that share.
    #[arg(long, default_value_t = 1)]
    workers: usize,
    /// Connections the starter spreads a rate step's workflows over, in turn.
    /// One HTTP/2 connection is read by one task on the server, so at high
    /// rates one starter connection measures that task, not the engine.
    #[arg(long, default_value_t = 1)]
    starters: usize,
    /// Concurrent workflow-task polls, per worker.
    #[arg(long, default_value_t = 5)]
    wft_pollers: usize,
    /// Concurrent activity-task polls.
    #[arg(long, default_value_t = 5)]
    activity_pollers: usize,
    /// Share of workflow-task polls on the normal queue rather than the sticky one.
    /// The SDK (temporalio-sdk 1.3.0) does not hand this to its core, which keeps
    /// its default of 0.2 whatever is set here; it is kept so a fixed SDK picks it up.
    #[arg(long, default_value_t = 0.2)]
    nonsticky_ratio: f32,
    /// Workflows the worker keeps cached. Zero turns sticky queues off, so every
    /// workflow-task poll goes to the normal queue (and the SDK's core then sizes
    /// its run cache at one, so it processes one workflow at a time).
    #[arg(long, default_value_t = 1000)]
    max_cached: usize,
    /// Prefix for workflow ids; a fresh one per run keeps ids unique.
    #[arg(long)]
    id_prefix: Option<String>,
    /// Register `--namespace` first, accepting one that already exists. The
    /// fast path registers its own namespaces; the existing backend needs this.
    #[arg(long)]
    register_namespace: bool,
    /// Check each rate step's runs reach visibility (rate mode). The counts run
    /// before the step and after its drain, never inside the measured window.
    #[arg(long)]
    visibility_check: bool,
    /// How long the check waits for every completed run to be counted.
    #[arg(long, default_value_t = 120)]
    visibility_wait_secs: u64,
}

#[workflow]
#[derive(Default)]
struct StageOne {
    released: bool,
}

#[workflow_methods]
impl StageOne {
    #[run]
    async fn run(ctx: &mut WorkflowContext<Self>, name: String) -> WorkflowResult<String> {
        ctx.timer(Duration::from_millis(200)).await;
        ctx.wait_condition(|s| s.released).await?;
        let mut options = ActivityOptions::start_to_close_timeout(Duration::from_secs(10));
        options.retry_policy = Some(
            RetryPolicy::builder()
                .initial_interval(Duration::from_millis(100))
                .maximum_attempts(3)
                .build(),
        );
        let greeting = ctx
            .execute_activity(Activities::flaky_greet, name, options)
            .await?;
        Ok(greeting)
    }

    #[signal]
    fn release(&mut self, _ctx: &mut SyncWorkflowContext<Self>, _note: String) {
        self.released = true;
    }
}

#[workflow]
#[derive(Default)]
struct OneActivity;

#[workflow_methods]
impl OneActivity {
    #[run]
    async fn run(ctx: &mut WorkflowContext<Self>, name: String) -> WorkflowResult<String> {
        let greeting = ctx
            .execute_activity(
                Activities::greet,
                name,
                ActivityOptions::start_to_close_timeout(Duration::from_secs(10)),
            )
            .await?;
        Ok(greeting)
    }
}

#[workflow]
#[derive(Default)]
struct Failing;

#[workflow_methods]
impl Failing {
    #[run]
    async fn run(_ctx: &mut WorkflowContext<Self>, _name: String) -> WorkflowResult<String> {
        Err(
            ApplicationFailure::non_retryable(anyhow::anyhow!("this workflow fails on purpose"))
                .into(),
        )
    }
}

#[workflow]
#[derive(Default)]
struct Held {
    released: bool,
}

#[workflow_methods]
impl Held {
    #[run]
    async fn run(ctx: &mut WorkflowContext<Self>, _name: String) -> WorkflowResult<String> {
        ctx.wait_condition(|s| s.released).await?;
        Ok("released".to_owned())
    }

    #[signal]
    fn release(&mut self, _ctx: &mut SyncWorkflowContext<Self>, _note: String) {
        self.released = true;
    }
}

#[workflow]
#[derive(Default)]
struct Messages {
    counter: i32,
    done: bool,
}

#[workflow_methods]
impl Messages {
    #[run]
    async fn run(ctx: &mut WorkflowContext<Self>, _name: String) -> WorkflowResult<i32> {
        ctx.wait_condition(|s| s.done).await?;
        Ok(ctx.state(|s| s.counter))
    }

    #[query]
    fn counter(&self, _ctx: &WorkflowContextView) -> i32 {
        self.counter
    }

    #[update_validator(add)]
    fn validate_add(
        &self,
        _ctx: &WorkflowContextView,
        value: &i32,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        if *value < 0 {
            Err("a negative amount is refused on purpose".into())
        } else {
            Ok(())
        }
    }

    #[update]
    fn add(&mut self, _ctx: &mut SyncWorkflowContext<Self>, value: i32) -> i32 {
        self.counter += value;
        self.counter
    }

    /// Accepted on one workflow task, completed on a later one after the timer.
    #[update]
    async fn add_later(ctx: &mut WorkflowContext<Self>, value: i32) -> i32 {
        ctx.timer(Duration::from_millis(100)).await;
        ctx.state_mut(|s| {
            s.counter += value;
            s.counter
        })
    }

    #[update]
    fn finish(&mut self, _ctx: &mut SyncWorkflowContext<Self>) -> i32 {
        self.done = true;
        self.counter
    }
}

struct Activities;

#[activities]
impl Activities {
    #[activity]
    async fn greet(_ctx: ActivityContext, name: String) -> Result<String, ActivityError> {
        Ok(format!("Hello, {name}!"))
    }

    #[activity]
    async fn flaky_greet(ctx: ActivityContext, name: String) -> Result<String, ActivityError> {
        let attempt = ctx.info().attempt;
        if attempt < 2 {
            return Err(anyhow::anyhow!("attempt {attempt} fails on purpose").into());
        }
        Ok(format!("Hello, {name}, on attempt {attempt}!"))
    }
}

/// Activity attempts beyond the expected second one, seen in stage-one results.
static EXTRA_ATTEMPTS: AtomicU64 = AtomicU64::new(0);

/// Retry `call` until it succeeds or `deadline` passes, counting retries.
async fn with_retry<T, F, Fut>(
    retry: bool,
    deadline: Instant,
    retries: &AtomicU64,
    mut call: F,
) -> Result<T>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T>>,
{
    loop {
        match call().await {
            Ok(value) => return Ok(value),
            Err(error) if retry && Instant::now() < deadline => {
                retries.fetch_add(1, Ordering::Relaxed);
                tracing_free_note(&error);
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
            Err(error) => return Err(error),
        }
    }
}

/// Keep the first few retry causes visible without a logging dependency.
fn tracing_free_note(error: &anyhow::Error) {
    static SHOWN: AtomicU64 = AtomicU64::new(0);
    if SHOWN.fetch_add(1, Ordering::Relaxed) < 5 {
        eprintln!("retrying after: {error:#}");
    }
}

async fn run_one(client: &Client, args: &Args, id: String, retries: &AtomicU64) -> Result<()> {
    let deadline = Instant::now() + Duration::from_secs(args.retry_secs);
    let retry = args.retry;
    let options = || WorkflowStartOptions::new(args.task_queue.clone(), id.clone()).build();
    match args.kind {
        Kind::StageOne => {
            // A start that reached the server before a crash may have committed:
            // after a failed attempt, "already started" means it did.
            let mut first = true;
            with_retry(retry, deadline, retries, || {
                let attempt_first = std::mem::replace(&mut first, false);
                let (input, start_options) = (id.clone(), options());
                async move {
                    match client
                        .start_workflow(StageOne::run, input, start_options)
                        .await
                    {
                        Ok(_) => Ok(()),
                        Err(error) if !attempt_first && format!("{error:?}").contains("lready") => {
                            Ok(())
                        }
                        Err(error) => Err(anyhow::Error::from(error).context("start")),
                    }
                }
            })
            .await?;
            let handle = client.get_workflow_handle::<StageOne>(id.clone());
            with_retry(retry, deadline, retries, || async {
                handle
                    .signal(
                        StageOne::release,
                        "go".to_owned(),
                        WorkflowSignalOptions::default(),
                    )
                    .await
                    .context("signal")
            })
            .await?;
            let result: String = with_retry(retry, deadline, retries, || async {
                handle
                    .get_result(WorkflowGetResultOptions::default())
                    .await
                    .context("result")
            })
            .await?;
            // The activity fails its first attempt and succeeds on the next. Under
            // --retry (crash tests) a later attempt is also correct: an attempt
            // whose start was durable when the engine died never reached a worker,
            // so it times out and retries, as an activity task lost on the wire
            // does.
            let attempt = result
                .strip_prefix(&format!("Hello, {id}, on attempt "))
                .and_then(|rest| rest.strip_suffix('!'))
                .and_then(|n| n.parse::<u32>().ok());
            match attempt {
                Some(2) => {}
                Some(n) if retry && n > 2 => {
                    EXTRA_ATTEMPTS.fetch_add(u64::from(n - 2), Ordering::Relaxed);
                }
                _ => bail!("{id}: got {result:?}, want attempt 2"),
            }
        }
        Kind::OneActivity => {
            let handle = client
                .start_workflow(OneActivity::run, id.clone(), options())
                .await
                .context("start")?;
            let result: String = handle
                .get_result(WorkflowGetResultOptions::default())
                .await
                .context("result")?;
            if result != format!("Hello, {id}!") {
                bail!("{id}: got {result:?}");
            }
        }
        Kind::Failing => {
            let handle = client
                .start_workflow(Failing::run, id.clone(), options())
                .await
                .context("start")?;
            match handle.get_result(WorkflowGetResultOptions::default()).await {
                Ok(result) => bail!("{id}: expected a failure, got {result:?}"),
                Err(error) => {
                    let text = format!("{error:?}");
                    if !text.contains("fails on purpose") {
                        bail!("{id}: failed, but not as expected: {text}");
                    }
                }
            }
        }
        Kind::Held => {
            client
                .start_workflow(Held::run, id.clone(), options())
                .await
                .context("start")?;
        }
        Kind::Messages => messages(client, args, &id).await?,
    }
    Ok(())
}

/// The `messages` run: see the module doc.
async fn messages(client: &Client, args: &Args, id: &str) -> Result<()> {
    let first: i32 = client
        .execute_update_with_start_workflow(
            Messages::run,
            id.to_owned(),
            Messages::add,
            1,
            WorkflowUpdateWithStartOptions::new(
                args.task_queue.clone(),
                id.to_owned(),
                WorkflowIdConflictPolicy::Fail,
            )
            .build(),
        )
        .await
        .context("update-with-start")?;
    expect(id, "update-with-start", first, 1)?;
    let handle = client.get_workflow_handle::<Messages>(id.to_owned());
    let query = || async {
        handle
            .query(Messages::counter, (), WorkflowQueryOptions::default())
            .await
            .context("query")
    };
    let update = |value: i32| {
        let handle = &handle;
        async move {
            handle
                .execute_update(
                    Messages::add,
                    value,
                    WorkflowExecuteUpdateOptions::default(),
                )
                .await
        }
    };
    expect(id, "first query", query().await?, 1)?;
    expect(id, "add 2", update(2).await.context("add 2")?, 3)?;
    match update(-1).await {
        Err(WorkflowUpdateError::Failed(failure))
            if format!("{failure:?}").contains("refused on purpose") => {}
        other => bail!("{id}: add -1: want the validator's rejection, got {other:?}"),
    }
    expect(id, "query after the rejection", query().await?, 3)?;
    // Wait only for acceptance, then fetch the outcome with a separate poll.
    let later = handle
        .start_update(
            Messages::add_later,
            4,
            WorkflowStartUpdateOptions::default(),
        )
        .await
        .context("add_later 4")?
        .get_result(Default::default())
        .await
        .context("add_later 4 result")?;
    expect(id, "add_later 4", later, 7)?;
    // Three updates and a query at once: the updates may share a workflow task,
    // and the query lands while one is in flight.
    let (mut together, during) = tokio::join!(
        futures::future::join_all((0..3).map(|_| update(1))),
        query()
    );
    let during = during?;
    if !(7..=10).contains(&during) {
        bail!("{id}: query during the updates: got {during}, want 7 to 10");
    }
    let mut seen = Vec::new();
    for result in together.drain(..) {
        seen.push(result.context("add 1")?);
    }
    seen.sort_unstable();
    if seen != [8, 9, 10] {
        bail!("{id}: three adds of 1: got {seen:?}, want [8, 9, 10]");
    }
    let finished = handle
        .execute_update(
            Messages::finish,
            (),
            WorkflowExecuteUpdateOptions::default(),
        )
        .await
        .context("finish")?;
    expect(id, "finish", finished, 10)?;
    let result: i32 = handle
        .get_result(WorkflowGetResultOptions::default())
        .await
        .context("result")?;
    expect(id, "result", result, 10)?;
    // A closed run still answers queries: the worker replays it.
    expect(id, "query after close", query().await?, 10)?;
    // An update to a closed run is refused before it reaches a worker.
    match update(1).await {
        Err(WorkflowUpdateError::NotFound(status))
            if status.message().contains("already completed") => {}
        other => bail!("{id}: update after close: want not found, got {other:?}"),
    }
    let events = handle
        .fetch_history(WorkflowFetchHistoryOptions::default())
        .into_events()
        .await
        .context("history")?;
    let count = |kind: EventType| {
        events
            .iter()
            .filter(|e| e.event_type == kind as i32)
            .count()
    };
    // Update-with-start, add 2, add_later, three adds, finish.
    let (accepted, completed, rejected) = (
        count(EventType::WorkflowExecutionUpdateAccepted),
        count(EventType::WorkflowExecutionUpdateCompleted),
        count(EventType::WorkflowExecutionUpdateRejected),
    );
    if (accepted, completed, rejected) != (7, 7, 0) {
        bail!(
            "{id}: history has {accepted} accepted, {completed} completed, {rejected} rejected \
             update events; want 7, 7, 0"
        );
    }
    Ok(())
}

fn expect(id: &str, what: &str, got: i32, want: i32) -> Result<()> {
    if got != want {
        bail!("{id}: {what}: got {got}, want {want}");
    }
    Ok(())
}

fn unix_now() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs_f64())
        .unwrap_or_default()
}

fn quantile(sorted: &[Duration], q: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let index = ((sorted.len() as f64 - 1.0) * q).round() as usize;
    sorted[index].as_secs_f64() * 1000.0
}

/// GET `url` (`http://host:port/path`) over HTTP/1.0 and return the body.
async fn scrape(url: &str) -> Result<String> {
    let rest = url
        .strip_prefix("http://")
        .context("metrics url must start with http://")?;
    let (authority, path) = rest.split_once('/').unwrap_or((rest, ""));
    let mut stream = TcpStream::connect(authority).await?;
    stream
        .write_all(format!("GET /{path} HTTP/1.0\r\nHost: {authority}\r\n\r\n").as_bytes())
        .await?;
    let mut response = String::new();
    stream.read_to_string(&mut response).await?;
    let body = response
        .split_once("\r\n\r\n")
        .map(|(_, body)| body.to_owned())
        .unwrap_or(response);
    Ok(body)
}

async fn scrape_to(args: &Args, name: &str) {
    let Some(url) = &args.metrics_url else {
        return;
    };
    let path = args.out_dir.join(format!("{}-{name}.prom", args.label));
    match scrape(url).await {
        Ok(body) => {
            if let Err(error) = std::fs::write(&path, body) {
                eprintln!("write {}: {error}", path.display());
            }
        }
        Err(error) => eprintln!("scrape {url}: {error:#}"),
    }
}

/// One open-loop step: start at `rate` for the warm-up and the window, then wait
/// for the window's workflows. Only workflows started inside the window count.
/// The namespace's completed runs, as `CountWorkflowExecutions` counts them.
async fn count_completed(client: &Client, args: &Args) -> Result<i64> {
    let request = CountWorkflowExecutionsRequest {
        namespace: args.namespace.clone(),
        query: "ExecutionStatus = 'Completed'".to_owned(),
    };
    let response = client
        .connection()
        .workflow_service()
        .count_workflow_executions(tonic::Request::new(request))
        .await
        .context("count completed workflows")?;
    Ok(response.into_inner().count)
}

/// Count until `expected` completed runs are visible or the wait runs out.
/// Answers the last count and the seconds it took to reach `expected`, if it did.
async fn await_visible(client: &Client, args: &Args, expected: i64) -> Result<(i64, Option<f64>)> {
    let began = Instant::now();
    let give_up = began + Duration::from_secs(args.visibility_wait_secs);
    loop {
        let count = count_completed(client, args).await?;
        if count >= expected {
            return Ok((count, Some(began.elapsed().as_secs_f64())));
        }
        if Instant::now() >= give_up {
            return Ok((count, None));
        }
        tokio::time::sleep(Duration::from_secs(5)).await;
    }
}

async fn rate_step(
    clients: &[Client],
    args: &Arc<Args>,
    prefix: &str,
    rate: f64,
) -> Result<String> {
    let client = &clients[0];
    let visible_before = if args.visibility_check {
        Some(count_completed(client, args).await?)
    } else {
        None
    };
    let period = Duration::from_secs_f64(1.0 / rate);
    let warmup = Duration::from_secs(args.warmup_secs);
    let window = Duration::from_secs(args.step_secs);
    let began = Instant::now();
    let window_open = began + warmup;
    let window_close = window_open + window;
    let in_flight = Arc::new(AtomicU64::new(0));
    let retries = Arc::new(AtomicU64::new(0));
    let mut tasks = Vec::new();
    let mut ticker = tokio::time::interval(period);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Burst);
    let mut n = 0_u64;
    let mut opened = false;
    let mut window_open_unix = 0.0;
    let mut overloaded = false;
    loop {
        let at = ticker.tick().await;
        let now = Instant::now();
        if now >= window_close {
            break;
        }
        if !opened && now >= window_open {
            opened = true;
            window_open_unix = unix_now();
            scrape_to(args, &format!("{rate}-open")).await;
        }
        if in_flight.load(Ordering::Relaxed) >= args.max_in_flight {
            overloaded = true;
            break;
        }
        let counted = at.into_std() >= window_open;
        let id = format!("{prefix}-r{rate}-{n}");
        let lane = n as usize % clients.len();
        n += 1;
        let (client, args, in_flight, retries) = (
            clients[lane].clone(),
            args.clone(),
            in_flight.clone(),
            retries.clone(),
        );
        in_flight.fetch_add(1, Ordering::Relaxed);
        tasks.push(tokio::spawn(async move {
            let started = Instant::now();
            let outcome = run_one(&client, &args, id, &retries).await;
            in_flight.fetch_sub(1, Ordering::Relaxed);
            (
                counted,
                started.elapsed(),
                outcome.map_err(|e| format!("{e:#}")),
            )
        }));
    }
    let window_close_unix = unix_now();
    scrape_to(args, &format!("{rate}-close")).await;
    let offered = tasks.len();
    let drain = tokio::time::Instant::now() + Duration::from_secs(args.drain_secs);
    let (mut ok, mut errors, mut incomplete) = (0_u64, 0_u64, 0_u64);
    // Every run the step completed, warm-up included: what visibility should count.
    let mut completed: i64 = 0;
    let mut latencies = Vec::new();
    let mut first_error = None;
    for task in tasks {
        match tokio::time::timeout_at(drain, task).await {
            Ok(Ok((counted, latency, outcome))) => {
                if outcome.is_ok() {
                    completed += 1;
                }
                if !counted {
                    continue;
                }
                match outcome {
                    Ok(()) => {
                        ok += 1;
                        latencies.push(latency);
                    }
                    Err(error) => {
                        errors += 1;
                        first_error.get_or_insert(error);
                    }
                }
            }
            Ok(Err(join)) => {
                errors += 1;
                first_error.get_or_insert(join.to_string());
            }
            Err(_) => incomplete += 1,
        }
    }
    latencies.sort();
    let measured = window.as_secs_f64();
    let visibility = match visible_before {
        Some(before) => {
            let expected = before + completed;
            let (count, after) = await_visible(client, args, expected).await?;
            format!(
                ",\"visible_before\":{before},\"visible_expected\":{expected},\
                 \"visible_count\":{count},\"visible_after_secs\":{after}",
                after = after.map_or_else(|| "null".to_owned(), |secs| format!("{secs:.1}")),
            )
        }
        None => String::new(),
    };
    Ok(format!(
        "{{\"label\":\"{label}\",\"namespace\":\"{ns}\",\"rate\":{rate},\"offered_total\":{offered},\
         \"window_open_unix\":{window_open_unix:.3},\"window_close_unix\":{window_close_unix:.3},\
         \"ok\":{ok},\"errors\":{errors},\"incomplete\":{incomplete},\"overloaded\":{overloaded},\
         \"achieved_per_sec\":{achieved:.2},\"p50_ms\":{p50:.2},\"p99_ms\":{p99:.2},\"max_ms\":{max:.2},\
         \"first_error\":{first_error:?}{visibility}}}",
        label = args.label,
        ns = args.namespace,
        achieved = ok as f64 / measured,
        p50 = quantile(&latencies, 0.5),
        p99 = quantile(&latencies, 0.99),
        max = quantile(&latencies, 1.0),
        first_error = first_error.unwrap_or_default(),
    ))
}

async fn closed(client: Client, args: Arc<Args>, prefix: String) -> Result<()> {
    let next = Arc::new(AtomicU64::new(0));
    let retries = Arc::new(AtomicU64::new(0));
    let began = Instant::now();
    let mut lanes = Vec::new();
    for _ in 0..args.concurrency.max(1) {
        let (client, args, next, prefix, retries) = (
            client.clone(),
            args.clone(),
            next.clone(),
            prefix.clone(),
            retries.clone(),
        );
        lanes.push(tokio::spawn(async move {
            let mut latencies = Vec::new();
            loop {
                let n = next.fetch_add(1, Ordering::Relaxed);
                if n >= args.workflows {
                    break;
                }
                let started = Instant::now();
                run_one(&client, &args, format!("{prefix}-{n}"), &retries).await?;
                latencies.push(started.elapsed());
            }
            anyhow::Ok(latencies)
        }));
    }
    let mut latencies = Vec::new();
    for lane in lanes {
        latencies.extend(lane.await??);
    }
    let elapsed = began.elapsed();
    latencies.sort();
    println!(
        "{{\"label\":\"{label}\",\"mode\":\"{mode:?}\",\"kind\":\"{kind:?}\",\"namespace\":\"{ns}\",\
         \"count\":{count},\"secs\":{secs:.2},\"per_sec\":{rate:.1},\"p50_ms\":{p50:.2},\
         \"p99_ms\":{p99:.2},\"max_ms\":{max:.2},\"retries\":{retries},\
         \"extra_activity_attempts\":{extra}}}",
        label = args.label,
        mode = args.mode,
        kind = args.kind,
        ns = args.namespace,
        count = latencies.len(),
        secs = elapsed.as_secs_f64(),
        rate = latencies.len() as f64 / elapsed.as_secs_f64(),
        p50 = quantile(&latencies, 0.5),
        p99 = quantile(&latencies, 0.99),
        max = quantile(&latencies, 1.0),
        retries = retries.load(Ordering::Relaxed),
        extra = EXTRA_ATTEMPTS.load(Ordering::Relaxed),
    );
    Ok(())
}

async fn drive(starters: Vec<Client>, args: Arc<Args>, prefix: String) -> Result<()> {
    let client = starters[0].clone();
    match args.mode {
        Mode::Closed => closed(client, args, prefix).await,
        Mode::Held => {
            closed(client, args.clone(), prefix).await?;
            tokio::time::sleep(Duration::from_secs(args.settle_secs)).await;
            Ok(())
        }
        Mode::Rate => {
            std::fs::create_dir_all(&args.out_dir)?;
            for rate in args.rates.clone() {
                let line = rate_step(&starters, &args, &prefix, rate).await?;
                println!("{line}");
            }
            Ok(())
        }
        Mode::Idle => {
            scrape_to(&args, "idle-open").await;
            println!(
                "{{\"label\":\"{}\",\"idle_open_unix\":{:.3}}}",
                args.label,
                unix_now()
            );
            tokio::time::sleep(Duration::from_secs(args.idle_secs)).await;
            scrape_to(&args, "idle-close").await;
            println!(
                "{{\"label\":\"{}\",\"idle_close_unix\":{:.3}}}",
                args.label,
                unix_now()
            );
            Ok(())
        }
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = Arc::new(Args::parse());
    let connect = || async {
        let options = ConnectionOptions::new(args.address.parse::<url::Url>()?).build();
        let connection = Connection::connect(options).await?;
        anyhow::Ok(Client::new(
            connection,
            ClientOptions::new(args.namespace.clone()).build(),
        )?)
    };
    // The starter and the worker each get their own connection, so neither's
    // calls queue behind the other's on one HTTP/2 connection.
    let starter = connect().await?;
    if args.register_namespace {
        let request: RegisterNamespaceRequest = RegisterNamespaceOptions::builder()
            .namespace(args.namespace.clone())
            .description("fast-path spike measurements")
            .build()
            .into();
        match starter
            .connection()
            .workflow_service()
            .register_namespace(tonic::Request::new(request))
            .await
        {
            Ok(_) => {}
            Err(status) if status.code() == tonic::Code::AlreadyExists => {}
            Err(status) => bail!("register namespace {}: {status}", args.namespace),
        }
    }
    let runtime = Runtime::from_current_tokio(Default::default())?;
    let mut workers = Vec::with_capacity(args.workers.max(1));
    for _ in 0..args.workers.max(1) {
        let worker_client = connect().await?;
        let worker_options = WorkerOptions::new(args.task_queue.clone())
            .register_workflow::<StageOne>()?
            .register_workflow::<OneActivity>()?
            .register_workflow::<Failing>()?
            .register_workflow::<Held>()?
            .register_workflow::<Messages>()?
            .register_activities(Activities)
            .workflow_task_poller_behavior(PollerBehavior::SimpleMaximum(args.wft_pollers))
            .activity_task_poller_behavior(PollerBehavior::SimpleMaximum(args.activity_pollers))
            .nonsticky_to_sticky_poll_ratio(args.nonsticky_ratio)
            .max_cached_workflows(args.max_cached)
            .build();
        workers.push(Worker::new(&runtime, worker_client, worker_options)?);
    }
    let shutdowns: Vec<_> = workers.iter().map(Worker::shutdown_handle).collect();

    let prefix = args.id_prefix.clone().unwrap_or_else(|| {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or_default();
        format!("sdk-run-{nanos}")
    });
    let mut starters = vec![starter];
    for _ in 1..args.starters.max(1) {
        starters.push(connect().await?);
    }
    let driver = tokio::spawn(drive(starters, args.clone(), prefix));

    // Each worker on its own thread. The SDK runs a worker's workflow code in a
    // `LocalSet` (`Worker::run`), which runs on whichever thread polls `run()`.
    // Polled together from `main`, every worker's workflow code shared the one
    // main thread, so that thread, not the server, capped the workflows a second
    // the tool could carry, however many workers or cores it had. A thread each
    // gives the workers what separate worker processes have; the core's pollers
    // and the activities still run on the shared runtime.
    let handle = tokio::runtime::Handle::current();
    let (stopped_tx, mut stopped) = tokio::sync::mpsc::unbounded_channel();
    for (index, mut worker) in workers.into_iter().enumerate() {
        let (handle, stopped_tx) = (handle.clone(), stopped_tx.clone());
        std::thread::Builder::new()
            .name(format!("sdk-worker-{index}"))
            .spawn(move || {
                let run = handle.block_on(worker.run());
                let _ = stopped_tx.send(run.map_err(anyhow::Error::from));
            })?;
    }
    drop(stopped_tx);
    let outcome = tokio::select! {
        run = stopped.recv() => match run {
            Some(run) => run.and_then(|()| bail!("a worker stopped early")),
            None => bail!("every worker thread ended"),
        },
        driven = driver => driven.map_err(anyhow::Error::from).and_then(|r| r),
    };
    for shutdown in shutdowns {
        shutdown();
    }
    outcome
}
