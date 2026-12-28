//! Drive the real index wait with one scripted session and a paused clock.

use std::{collections::VecDeque, io, time::Duration};

use super::{
    AsyncIndexSpec, DEFAULT_MIGRATION_OCC_RETRIES, IndexJob, IndexSession, MigrationSession,
    SchemaCompatibilityError, parse_async_index_spec, wait_for_async_index,
};
use crate::dsql::run_repository::tests::TestDatabaseError;

fn database(code: &'static str, message: &'static str) -> sqlx::Error {
    sqlx::Error::Database(Box::new(TestDatabaseError {
        code: Some(code),
        message,
    }))
}

fn conflict() -> sqlx::Error {
    database("XX000", "system setting has changed (OC002)")
}

#[test]
fn ddl_retries_catalog_conflicts_but_never_connection_failures() {
    assert!(sqlx::PgConnection::is_retryable(&conflict()));
    assert!(!sqlx::PgConnection::is_retryable(&database(
        "08006",
        "connection failure (OC002)"
    )));
}

fn spec() -> AsyncIndexSpec {
    parse_async_index_spec("CREATE INDEX ASYNC IF NOT EXISTS idx_example ON records (id);").unwrap()
}

#[derive(Default)]
struct Session {
    waits: VecDeque<Result<bool, sqlx::Error>>,
    catalog: VecDeque<Result<bool, sqlx::Error>>,
    jobs: VecDeque<Result<Option<IndexJob>, sqlx::Error>>,
    details: VecDeque<Result<String, sqlx::Error>>,
}

impl IndexSession for Session {
    async fn completed(&mut self, job_id: &str) -> Result<bool, sqlx::Error> {
        assert_eq!(job_id, "job");
        self.waits.pop_front().expect("unexpected wait")
    }
    async fn failure_details(&mut self, job_id: &str) -> Result<String, sqlx::Error> {
        assert_eq!(job_id, "job");
        self.details.pop_front().expect("unexpected details read")
    }
    async fn latest_job(&mut self, _: &AsyncIndexSpec) -> Result<Option<IndexJob>, sqlx::Error> {
        self.jobs.pop_front().expect("unexpected job lookup")
    }
    async fn index_is_valid(&mut self, _: &AsyncIndexSpec) -> Result<bool, sqlx::Error> {
        self.catalog.pop_front().expect("unexpected catalog lookup")
    }
}

#[tokio::test(start_paused = true)]
async fn index_wait_retries_each_read_in_place() {
    let mut session = Session {
        waits: [Err(conflict()), Ok(true)].into(),
        catalog: [
            Err(database("40001", "serialization failure")),
            Ok(false),
            Err(conflict()),
            Ok(true),
        ]
        .into(),
        jobs: [
            Err(conflict()),
            Ok(Some(("job".into(), "processing".into(), None))),
        ]
        .into(),
        ..Default::default()
    };
    let start = tokio::time::Instant::now();
    wait_for_async_index(&mut session, &spec(), None)
        .await
        .unwrap();
    assert_eq!(start.elapsed(), Duration::from_millis(400));
    assert!(session.catalog.is_empty());
}

#[tokio::test(start_paused = true)]
async fn index_wait_shares_one_limit_across_reads_and_keeps_the_last_sqlstate() {
    let mut session = Session {
        waits: [Err(conflict()), Ok(true)].into(),
        catalog: (0..DEFAULT_MIGRATION_OCC_RETRIES)
            .map(|_| Err(conflict()))
            .collect(),
        ..Default::default()
    };
    let start = tokio::time::Instant::now();
    let error = wait_for_async_index(&mut session, &spec(), Some("job"))
        .await
        .unwrap_err();
    assert_eq!(
        start.elapsed(),
        DEFAULT_MIGRATION_OCC_RETRIES * Duration::from_millis(100)
    );
    assert!(session.catalog.is_empty());
    assert!(error.to_string().contains("SQLSTATE XX000"));
    assert!(matches!(error, SchemaCompatibilityError::Database(_)));
}

#[tokio::test(start_paused = true)]
async fn index_wait_stops_on_disconnect_syntax_or_malformed_code() {
    for error in [
        sqlx::Error::Io(io::Error::new(io::ErrorKind::ConnectionReset, "(OC002)")),
        database("42601", "syntax error near (OC002)"),
        database("08006", "connection failure (OC002)"),
        database("XX000", "(OC02) (OC0023) (OC00a) OC002"),
    ] {
        let mut session = Session {
            waits: [Err(error)].into(),
            ..Default::default()
        };
        let start = tokio::time::Instant::now();
        let result = wait_for_async_index(&mut session, &spec(), Some("job")).await;
        assert!(matches!(result, Err(SchemaCompatibilityError::Database(_))));
        assert_eq!(start.elapsed(), Duration::ZERO);
    }
}

#[tokio::test(start_paused = true)]
async fn failed_build_retries_only_a_conflicted_details_read() {
    for conflict_first in [false, true] {
        let mut session = Session {
            waits: [Ok(false)].into(),
            ..Default::default()
        };
        if conflict_first {
            session.details.push_back(Err(conflict()));
        }
        session.details.push_back(Ok("failed (OC002)".into()));
        let start = tokio::time::Instant::now();
        let result = wait_for_async_index(&mut session, &spec(), Some("job")).await;
        assert!(
            matches!(result, Err(SchemaCompatibilityError::IndexFailed { details, .. }) if details == "failed (OC002)")
        );
        assert_eq!(
            start.elapsed(),
            u32::from(conflict_first) * Duration::from_millis(100)
        );
    }
}
