//! What the DSQL store tells the loops of the server that writes, against an operator-owned
//! ephemeral cluster. The loops' own looks find on it what each write left.

#![allow(clippy::print_stderr)] // A live test reports what it cost.

use std::sync::atomic::{AtomicUsize, Ordering};

use proptest::{
    strategy::{Strategy, ValueTree},
    test_runner::TestRunner,
};
use time::OffsetDateTime;
use tracing_subscriber::{
    Layer,
    layer::{Context, SubscriberExt},
};

use super::{bulk_write_tests::Fixture, *};
use crate::{
    LeaseRepository, ProjectionLog,
    bulk_write_tests::{self, OwnedRows, StoredBatch},
    dsql::{DsqlPoolConfig, DsqlProjectionLog, DsqlScheduleRepository, look_plan_tests::keep},
    schedule::ScheduleRepository,
    wakes::contract::{Backend, ScheduleTimes, World, each_write, step},
};

/// How many writes the test makes beside the examples. Each costs the looks after it too.
const STEPS: usize = 36;

struct Cluster {
    fixture: Fixture,
    log: DsqlProjectionLog,
    schedules: DsqlScheduleRepository,
}

#[async_trait]
impl bulk_write_tests::Backend for Cluster {
    fn repo(&self) -> &dyn RunRepository {
        self.fixture.repo()
    }

    fn shard_count(&self) -> u32 {
        self.fixture.shard_count()
    }

    async fn owned_rows(&self, run: RunKey) -> Result<OwnedRows> {
        self.fixture.owned_rows(run).await
    }

    async fn history_batches(&self, run: RunKey) -> Result<Vec<StoredBatch>> {
        self.fixture.history_batches(run).await
    }
}

#[async_trait]
impl Backend for Cluster {
    fn log(&self) -> &dyn ProjectionLog {
        &self.log
    }

    fn leases(&self) -> &dyn LeaseRepository {
        self.fixture.store.run_repository()
    }

    fn schedules(&self) -> &dyn ScheduleRepository {
        &self.schedules
    }

    fn wakes(&self) -> Arc<StoreWakes> {
        self.fixture.store.connection_director_arc().wakes()
    }

    fn partitions(&self) -> u32 {
        DsqlPoolConfig::default().projection_partition_count
    }

    async fn schedule_times(&self, namespace_id: NamespaceId) -> Result<Vec<ScheduleTimes>> {
        let sql = "SELECT schedule_id, version, wake_at, asked_at FROM tokeira_schedule
             WHERE namespace_id = $1";
        let rows = sqlx::query_as(sql).bind(namespace_id.0);
        Ok(rows.fetch_all(&self.fixture.pool).await?)
    }

    async fn lose_derived_rows(&self, run: RunKey) -> Result<()> {
        for delete in [
            "DELETE FROM workflow_dispatch WHERE run_key = $1",
            "DELETE FROM activity_dispatch WHERE run_key = $1",
            "DELETE FROM run_operation WHERE source_run_key = $1",
        ] {
            let delete = sqlx::query(delete).bind(run.0);
            delete.execute(&self.fixture.pool).await?;
        }
        Ok(())
    }
}

/// Counts the statements that SQLx sends.
#[derive(Clone, Default)]
struct Statements(Arc<AtomicUsize>);

impl<S: tracing::Subscriber> Layer<S> for Statements {
    fn on_event(&self, event: &tracing::Event<'_>, _: Context<'_, S>) {
        if event.metadata().target() == "sqlx::query" {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }
}

// Feature: quiet-scanners, Property 2: What is written wakes its part, and nothing else
#[tokio::test]
#[ignore = "requires an ephemeral DSQL cluster selected by TOKEIRA_DSQL_TEST_DATABASE_URL"]
async fn dsql_what_is_written_wakes_its_part_and_nothing_else() -> Result<()> {
    let fixture = Fixture::connect().await?;
    let fixture = fixture.expect("the test needs the URL of its cluster");
    let director = || fixture.store.connection_director_arc();
    let (log, schedules) = (
        DsqlProjectionLog::new(director()),
        DsqlScheduleRepository::new(director()),
    );
    let cluster = Cluster {
        log,
        schedules,
        fixture,
    };
    let statements = Statements::default();
    tracing::subscriber::set_global_default(
        tracing_subscriber::registry().with(statements.clone()),
    )?;
    let started = OffsetDateTime::now_utc();
    let mut report = String::new();
    let mut section = |name: &str| {
        let sent = statements.0.swap(0, Ordering::SeqCst);
        report += &format!("{sent} statements for {name}\n");
    };

    Box::pin(each_write(&cluster)).await?;
    section("the examples and the looks after them");

    // The same steps in every run, so that two runs cost the same.
    let steps = proptest::collection::vec(step(), STEPS);
    let steps = steps.new_tree(&mut TestRunner::deterministic());
    let steps = steps.expect("the strategy rejects nothing").current();
    let mut world = World::new(&cluster).await?;
    let mut made = 0;
    for step in &steps {
        made += usize::from(Box::pin(world.step(step)).await?.is_some());
    }
    section(&format!("{made} writes and the looks after them"));
    assert!(made > STEPS / 2, "most of the steps did nothing");
    let took = OffsetDateTime::now_utc() - started;
    report += &format!("They took {took}.\n");
    eprint!("{report}");
    keep(&report)
}
