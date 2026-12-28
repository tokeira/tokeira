#![cfg(feature = "dsql-integration")]
// Integration test: unwrap is idiomatic in test code (root AGENTS.md §1).
#![allow(clippy::unwrap_used)]

//! How fast a pile of waiting workflow tasks reaches its workers on Aurora DSQL,
//! and what the node reads for it. Runs on an operator-owned ephemeral cluster; no
//! connection occurs unless `TOKEIRA_DSQL_TEST_DATABASE_URL` is set. The test
//! migrates the database and acquires eight homes, so it belongs on a database of
//! its own (`docs/testing/dsql-live-suites.md`).
//!
//! The tasks are committed without a word to the node, as they stand after a
//! restart or once the offers of a pile have expired, so only discovery finds
//! them. The rate counts from the first poll to the last task's delivery, and a
//! delivery includes the task's own start.
//!
//! The test measures and prints. It asserts that each task is delivered once, not
//! how fast: that depends on the cluster and on where the test runs.

use std::{
    collections::HashSet,
    num::NonZeroUsize,
    path::Path,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Instant,
};

use anyhow::{Context as _, Result};
use time::{Duration, OffsetDateTime};
use tokeira_kernel::{BasicKernel, Command, Kernel, LoadedRun, StartRequest};
use tokeira_runtime::{
    DeleteWorkflowRequest, LaneConfig, NoopNexusHttpClient, TimerScannerConfig, TokeiraRuntime,
    WorkflowActivation, WorkflowTimeoutScannerConfig, bounded::run_bounded,
};
use tokeira_storage::{
    CommitResult, ConnectionDirector, DbClass, LeaseRepository, RunRepository, WriteFence,
    dsql::{DsqlPoolConfig, DsqlStore, MigrationConfig, run_repository::DsqlRunRepository},
};
use tokeira_types::{
    NamespaceId, Payloads, QueueKey, RequestContext, RequestId, RunKey, ShardId, TaskKind,
    TaskQueueName, WorkerIdentity, WorkflowId, WorkflowType, execution_home_bundle,
};
use tracing::{Subscriber, span};
use tracing_subscriber::{Layer, filter::filter_fn, layer::Context, prelude::*};

const SHARD_COUNT: u32 = 8;
const OWNER: &str = "backlog-drain";
const TASKS: usize = 1_000;
/// More polls than one pass offers tasks, so the polls never limit the rate.
const POLLS: usize = 128;
/// Enough connections that no start waits for one.
const HOLDING: usize = 64;
/// No task may time out and be delivered again while the test runs.
const TASK_TIMEOUT: Duration = Duration::hours(1);
const PATIENCE: std::time::Duration = std::time::Duration::from_secs(15 * 60);

/// The reads that discovery makes on DSQL, by the storage crate's own spans.
#[derive(Debug, Default)]
struct Reads {
    pages: AtomicUsize,
    runs: AtomicUsize,
}

struct CountReads(Arc<Reads>);

impl<S: Subscriber> Layer<S> for CountReads {
    fn on_new_span(&self, attrs: &span::Attributes<'_>, _: &span::Id, _: Context<'_, S>) {
        let count = match attrs.metadata().name() {
            "dsql.list_workflow_dispatch_page" => &self.0.pages,
            "dsql.load_run" => &self.0.runs,
            _ => return,
        };
        count.fetch_add(1, Ordering::Relaxed);
    }
}

fn context(request_id: String) -> RequestContext {
    RequestContext {
        request_id: RequestId(request_id),
        caller_identity: None,
        principal: None,
        received_at: OffsetDateTime::now_utc(),
    }
}

fn start_request(queue: &QueueKey, index: usize) -> StartRequest {
    let run_id = tokeira_types::RunId::new();
    let workflow_id = WorkflowId(format!("backlog-drain-{index}-{}", run_id.0));
    StartRequest {
        advice_policy: tokeira_kernel::ContinueAsNewAdvicePolicy::V1_31_0,
        initiator: None,
        run_key: RunKey::derive(queue.namespace_id, &workflow_id, run_id),
        namespace_id: queue.namespace_id,
        request: context(format!("start-{}", workflow_id.0)),
        workflow_id,
        run_id,
        workflow_type: WorkflowType("backlog-drain".to_owned()),
        task_queue: queue.task_queue.clone(),
        input: Payloads::default(),
        header: None,
        memo: Default::default(),
        search_attributes: Default::default(),
        workflow_execution_timeout: None,
        workflow_run_timeout: None,
        workflow_task_timeout: TASK_TIMEOUT,
        retry_policy: None,
        conflict_policy: tokeira_kernel::WorkflowIdConflictPolicy::Fail,
        reuse_policy: tokeira_kernel::WorkflowIdReusePolicy::AllowDuplicate,
        deployment: None,
        build_id: None,
        versioning_override: None,
        workflow_start_delay: None,
        client_cron_schedule: None,
        completion_callbacks: Vec::new(),
        user_metadata: None,
        links: Vec::new(),
        on_conflict_options: None,
        priority: None,
        attempt: 1,
        continued_execution_run_id: None,
        first_execution_run_id: Some(run_id),
        parent_run_key: None,
        parent_workflow_id: None,
        parent_run_id: None,
        parent_namespace_id: None,
        parent_namespace_name: None,
        parent_initiated_event_id: 0,
        root_workflow_id: None,
        root_run_id: None,
        original_execution_run_id: Some(run_id),
        continued_failure: None,
        last_completion_result: None,
        first_run_started_at: None,
        now: OffsetDateTime::now_utc(),
        cron_schedule: None,
        eager_execution_accepted: false,
        reserved_poller_identity: None,
        inherited_versioning_info: None,
    }
}

/// Store `TASKS` runs whose first task waits, and tell no node of them.
async fn pile_up(repo: &DsqlRunRepository, queue: &QueueKey) -> Result<HashSet<RunKey>> {
    let stored = run_bounded(
        0..TASKS,
        NonZeroUsize::new(32).unwrap(),
        |index| async move {
            let transition = BasicKernel.apply(
                LoadedRun::Absent,
                Command::Start(start_request(queue, index)),
            )?;
            let run_key = transition.next_state.run_key;
            let home = execution_home_bundle(
                queue.namespace_id.0.as_bytes(),
                transition.next_state.workflow_id.0.as_bytes(),
                SHARD_COUNT,
            );
            let outcome = repo
                .commit_transition_for_bundle(run_key, home, transition, WriteFence::Unfenced)
                .await?;
            anyhow::ensure!(
                matches!(outcome, CommitResult::Applied { .. }),
                "run {index}: start not applied"
            );
            Ok(run_key)
        },
    )
    .await;
    stored.into_iter().collect()
}

/// What the polls have been given, and when the last of it came.
#[derive(Debug, Default)]
struct Delivered {
    runs: HashSet<RunKey>,
    repeated: usize,
    last: Option<Instant>,
}

/// Poll until every task has been delivered, or for as long as the test waits.
async fn drain(
    runtime: Arc<TokeiraRuntime<DsqlRunRepository>>,
    queue: QueueKey,
    delivered: Arc<Mutex<Delivered>>,
    until: Instant,
) -> Result<()> {
    while Instant::now() < until && delivered.lock().unwrap().runs.len() < TASKS {
        let polled = runtime
            .poll_workflow_activation(
                queue.clone(),
                None,
                WorkerIdentity("backlog-drain".to_owned()),
                std::time::Duration::from_secs(5),
            )
            .await?;
        let Some(WorkflowActivation::WorkflowTask(task)) = polled else {
            continue;
        };
        let mut delivered = delivered.lock().unwrap();
        if delivered.runs.insert(task.run_key) {
            delivered.last = Some(Instant::now());
        } else {
            delivered.repeated += 1;
        }
    }
    Ok(())
}

/// The rate at which a thousand waiting tasks reach their workers, and the pages
/// and runs that the node reads to find them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dsql_backlog_drain_measures_a_thousand_waiting_tasks() -> Result<()> {
    let Ok(url) = std::env::var("TOKEIRA_DSQL_TEST_DATABASE_URL") else {
        // The suite's convention: without a database there is nothing to run.
        // The runbook requires the URL, so a run without one is no live check.
        #[allow(clippy::print_stderr)] // Visible with `--no-capture`.
        {
            eprintln!("dsql_backlog_drain: TOKEIRA_DSQL_TEST_DATABASE_URL unset; not run");
        }
        return Ok(());
    };
    let reads = Arc::new(Reads::default());
    tracing::subscriber::set_global_default(tracing_subscriber::registry().with(
        CountReads(reads.clone()).with_filter(filter_fn(|meta| meta.name().starts_with("dsql."))),
    ))
    .context("one subscriber per process")?;
    let store = DsqlStore::from_database_url_holding_for_tests(
        url,
        DsqlPoolConfig {
            migration: MigrationConfig {
                migrations_dir: Path::new(env!("CARGO_MANIFEST_DIR"))
                    .join("../tokeira-storage/migrations"),
            },
            shard_count: SHARD_COUNT,
            ..DsqlPoolConfig::default()
        },
        HOLDING,
    )
    .await?;
    {
        let mut permit =
            ConnectionDirector::acquire(store.connection_director(), DbClass::Maintenance).await?;
        store
            .migration_runner()
            .apply_connection(permit.connection()?, SHARD_COUNT)
            .await?;
    }
    let (director, repo, _, _, _) = store.into_parts();
    let repo = Arc::new(repo);
    let runtime = Arc::new(TokeiraRuntime::new_with_nexus_and_shards(
        repo.clone(),
        1,
        LaneConfig {
            controller_managed_placement: true,
            ..LaneConfig::default()
        },
        TimerScannerConfig::default(),
        WorkflowTimeoutScannerConfig::default(),
        Default::default(),
        Default::default(),
        Default::default(),
        Arc::new(NoopNexusHttpClient),
        Default::default(),
        SHARD_COUNT,
        OWNER.to_owned(),
        false,
    ));
    let mut epochs = Vec::new();
    for home in 0..SHARD_COUNT {
        epochs.push((ShardId(home), runtime.acquire_shard(ShardId(home)).await?));
    }

    // After the homes, whose recovery would offer the tasks itself.
    let queue = QueueKey {
        namespace_id: NamespaceId::new(),
        task_queue: TaskQueueName("backlog-drain".to_owned()),
        task_kind: TaskKind::Workflow,
        deployment: None,
        build_id: None,
    };
    let runs = pile_up(&repo, &queue).await;
    let before = (
        reads.pages.load(Ordering::Relaxed),
        reads.runs.load(Ordering::Relaxed),
    );
    let started = Instant::now();
    let delivered = Arc::new(Mutex::new(Delivered::default()));
    let mut polls = tokio::task::JoinSet::new();
    if runs.is_ok() {
        for _ in 0..POLLS {
            polls.spawn(drain(
                runtime.clone(),
                queue.clone(),
                delivered.clone(),
                started + PATIENCE,
            ));
        }
    }
    let mut failures = Vec::new();
    while let Some(poll) = polls.join_next().await {
        if let Err(error) = poll? {
            failures.push(format!("{error:#}"));
        }
    }
    // Counted before cleanup, which loads every run.
    let pages = reads.pages.load(Ordering::Relaxed) - before.0;
    let loads = reads.runs.load(Ordering::Relaxed) - before.1;

    if let Ok(runs) = &runs {
        run_bounded(runs, NonZeroUsize::new(16).unwrap(), |&run_key| {
            let runtime = runtime.clone();
            async move {
                runtime
                    .delete_workflow(
                        run_key,
                        DeleteWorkflowRequest {
                            request: context(format!("cleanup-{}", run_key.0)),
                            now: OffsetDateTime::now_utc(),
                            purge_inline: true,
                        },
                    )
                    .await
            }
        })
        .await;
    }
    let shutdown = runtime.shutdown_handle();
    shutdown.begin_shutdown();
    let _ = shutdown
        .wait(Instant::now() + std::time::Duration::from_secs(10))
        .await;
    for (home, epoch) in epochs {
        let _ = repo.relinquish_bundle(home, OWNER.to_owned(), epoch).await;
    }
    director.shutdown().await?;

    let runs = runs?;
    let delivered = delivered.lock().unwrap();
    let elapsed = delivered
        .last
        .map_or(PATIENCE, |last| last.duration_since(started));
    #[allow(clippy::print_stdout)] // The run's summary, visible with `--no-capture`.
    {
        println!(
            "backlog drain: tasks={} delivered={} repeated={} polls={POLLS} elapsed={elapsed:?} \
             rate={:.0}/s page_reads={pages} run_loads={loads}",
            runs.len(),
            delivered.runs.len(),
            delivered.repeated,
            delivered.runs.len() as f64 / elapsed.as_secs_f64(),
        );
    }
    anyhow::ensure!(failures.is_empty(), "polls failed: {failures:#?}");
    assert_eq!(delivered.runs, runs, "every waiting task is delivered");
    assert_eq!(delivered.repeated, 0, "and only once");
    Ok(())
}
