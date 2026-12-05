//! The Aurora DSQL log: one table, keyed by log and segment number.
//!
//! ```sql
//! CREATE TABLE IF NOT EXISTS fastpath_log (
//!     log_id VARCHAR(128) NOT NULL,
//!     segment BIGINT NOT NULL,
//!     body BYTEA NOT NULL,
//!     PRIMARY KEY (log_id, segment))
//! ```
//!
//! `body` is `bytea`, which DSQL caps at 1 MiB a value; a segment is at most
//! [`SEGMENT_BYTES`](crate::writer::SEGMENT_BYTES). The primary key makes a
//! second insert of a segment fail, which is the fence. A batch is one
//! multi-row `INSERT` in autocommit: one statement, one transaction, one round
//! trip. `log_id` lets one cluster hold several logs, one per test run.
//!
//! The log holds one connection. The writer keeps one append in flight, so one
//! connection is all it uses; DSQL ends a connection after an hour, so the log
//! opens a new one before an append when the old one is 50 minutes old or broke,
//! and never while idle — an idle store makes no store call at all.
//! Connections come from Tokeira's [`ConnectionFactory`], which mints a fresh IAM
//! token for each.

use std::time::{Duration, Instant};

use anyhow::{Context as _, Result};
use async_trait::async_trait;
use sqlx::{AssertSqlSafe, Connection as _, PgConnection, Row as _};
use tokeira_observability::statement_accounting;
use tokeira_storage::dsql::ConnectionFactory;
use tokio::sync::Mutex;

use crate::log::{AppendError, Log};

/// Replace a connection this old before using it; DSQL ends one at 60 minutes.
const CONNECTION_AGE: Duration = Duration::from_secs(50 * 60);

/// The log table's DDL.
pub const CREATE_TABLE: &str = "CREATE TABLE IF NOT EXISTS fastpath_log (\
     log_id VARCHAR(128) NOT NULL, \
     segment BIGINT NOT NULL, \
     body BYTEA NOT NULL, \
     PRIMARY KEY (log_id, segment))";

/// PostgreSQL's `unique_violation`.
const UNIQUE_VIOLATION: &str = "23505";

/// A [`Log`] in one Aurora DSQL table.
pub struct DsqlLog {
    factory: ConnectionFactory,
    log_id: String,
    connection: Mutex<Option<(PgConnection, Instant)>>,
}

impl std::fmt::Debug for DsqlLog {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DsqlLog")
            .field("log_id", &self.log_id)
            .finish_non_exhaustive()
    }
}

impl DsqlLog {
    /// A log named `log_id` on the cluster at `endpoint`.
    pub fn new(endpoint: &str, region: &str, log_id: &str) -> Result<Self> {
        Ok(Self {
            factory: ConnectionFactory::new(endpoint, region)?,
            log_id: log_id.to_owned(),
            connection: Mutex::new(None),
        })
    }

    /// Create the log table if it does not exist.
    pub async fn create_table(&self) -> Result<()> {
        let mut slot = self.connection.lock().await;
        let connection = self.connection(&mut slot).await?;
        sqlx::query(CREATE_TABLE)
            .execute(connection)
            .await
            .context("create the fast-path log table")?;
        Ok(())
    }

    async fn connection<'a>(
        &self,
        slot: &'a mut Option<(PgConnection, Instant)>,
    ) -> Result<&'a mut PgConnection> {
        if slot
            .as_ref()
            .is_none_or(|(_, opened)| opened.elapsed() >= CONNECTION_AGE)
        {
            if let Some((old, _)) = slot.take() {
                // Best effort: the server ends it anyway.
                let _ = old.close().await;
            }
            let fresh = self
                .factory
                .create_connection()
                .await
                .context("open a DSQL connection for the fast-path log")?;
            *slot = Some((fresh, Instant::now()));
        }
        Ok(&mut slot.as_mut().expect("connection was just ensured").0)
    }
}

fn segment_number(n: u64) -> Result<i64, AppendError> {
    i64::try_from(n).map_err(|_| AppendError::Unknown(format!("segment {n} exceeds BIGINT")))
}

// Each call runs in a `dsql.fastpath_log.*` span, so the engine's statement
// accounting charges its round trips the same way it charges the existing
// path's (`tokeira_observability::statement_accounting`): one counter, both
// backends.
#[async_trait]
impl Log for DsqlLog {
    async fn append(&self, first: u64, segments: &[Vec<u8>]) -> Result<(), AppendError> {
        statement_accounting::in_operation(
            tracing::debug_span!("dsql.fastpath_log.append"),
            self.append_in_span(first, segments),
        )
        .await
    }

    async fn read(&self, from: u64, limit: usize) -> Result<Vec<(u64, Vec<u8>)>> {
        statement_accounting::in_operation(
            tracing::debug_span!("dsql.fastpath_log.read"),
            self.read_in_span(from, limit),
        )
        .await
    }
}

impl DsqlLog {
    async fn append_in_span(&self, first: u64, segments: &[Vec<u8>]) -> Result<(), AppendError> {
        let mut slot = self.connection.lock().await;
        let connection = self
            .connection(&mut slot)
            .await
            .map_err(|e| AppendError::Unknown(format!("{e:#}")))?;
        let mut sql = String::from("INSERT INTO fastpath_log (log_id, segment, body) VALUES ");
        for i in 0..segments.len() {
            if i > 0 {
                sql.push_str(", ");
            }
            sql.push_str(&format!("($1, ${}, ${})", 2 * i + 2, 2 * i + 3));
        }
        // Only placeholders are interpolated; every value is a bound parameter.
        let mut query = sqlx::query(AssertSqlSafe(sql)).bind(&self.log_id);
        for (n, segment) in (first..).zip(segments) {
            query = query.bind(segment_number(n)?).bind(segment.as_slice());
        }
        match query.execute(&mut *connection).await {
            Ok(_) => Ok(()),
            Err(error) => {
                let refused = error
                    .as_database_error()
                    .and_then(|e| e.code())
                    .is_some_and(|code| code == UNIQUE_VIOLATION);
                if !matches!(error, sqlx::Error::Database(_)) {
                    // The transport failed; the connection is not trustworthy.
                    *slot = None;
                }
                if refused {
                    Err(AppendError::Refused(first))
                } else {
                    Err(AppendError::Unknown(error.to_string()))
                }
            }
        }
    }

    async fn read_in_span(&self, from: u64, limit: usize) -> Result<Vec<(u64, Vec<u8>)>> {
        let mut slot = self.connection.lock().await;
        let result = async {
            let connection = self.connection(&mut slot).await?;
            let rows = sqlx::query(
                "SELECT segment, body FROM fastpath_log \
                 WHERE log_id = $1 AND segment >= $2 ORDER BY segment LIMIT $3",
            )
            .bind(&self.log_id)
            .bind(i64::try_from(from)?)
            .bind(i64::try_from(limit)?)
            .fetch_all(connection)
            .await?;
            rows.into_iter()
                .map(|row| {
                    let n: i64 = row.try_get("segment")?;
                    let body: Vec<u8> = row.try_get("body")?;
                    Ok((u64::try_from(n)?, body))
                })
                .collect::<Result<Vec<_>>>()
        }
        .await;
        if result.is_err() {
            // Replace the connection rather than diagnose it; reads are rare.
            *slot = None;
        }
        result.context("read the fast-path log")
    }
}
