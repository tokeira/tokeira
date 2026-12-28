//! Nexus endpoints in Aurora DSQL, one row for each.
//!
//! The table's own constraint keeps the names unique. When two nodes create one
//! name at the same time, DSQL refuses the commit that comes second. That node
//! tries again, meets the row of the first, and answers that the name is taken.
//!
//! v1.32.0 has a version for the whole table as well, because its hosts follow
//! the table by it (`common/persistence/sql/nexus_endpoint_store.go:51-70 @
//! v1.32.0`). Nothing here needs one: a node reads the endpoint that it is asked
//! for. Without it, writes to different endpoints don't conflict.

use std::sync::Arc;

use anyhow::{Context, Result, bail, ensure};
use async_trait::async_trait;
use sqlx::{Row, postgres::PgRow};
use time::OffsetDateTime;
use uuid::Uuid;

use super::{
    DsqlConnectionAcquirer, DsqlConnectionDirector, in_operation, run_repository::repeat_read,
};
use crate::{
    DbClass, NexusEndpointPage, NexusEndpointRecord, NexusEndpointSpec, NexusEndpointSpecTarget,
    NexusEndpointStore, NexusEndpointStoreError, codec::UnknownStoredForm,
    dsql::run_repository::retry_on_conflict, nexus_endpoint::page_start,
};

/// The columns of a whole record, for a `SELECT` and for `RETURNING`.
macro_rules! record_columns {
    () => {
        "endpoint_id, version, name, description, target_url, target_namespace_id,
         target_namespace_name, target_task_queue, created_time_unix_nanos,
         last_modified_time_unix_nanos"
    };
}

/// Read an endpoint by its name. Every node repeats this for each endpoint in use,
/// so it must read as much with a thousand endpoints as with one. The inner query
/// needs only what the index has. With `WHERE name = $1` on the whole row, DSQL's
/// planner would read the whole table while it takes it for a small one
/// (`V155__nexus_endpoint.sql`).
pub(crate) const FIND_BY_NAME: &str = concat!(
    "SELECT ",
    record_columns!(),
    " FROM nexus_endpoint
      WHERE endpoint_id = (SELECT endpoint_id FROM nexus_endpoint WHERE name = $1)"
);

/// The end of the upgrade that brought this table. The record has a row for each
/// data version since then, and none for 0.9.1, so the first end is the one that
/// counts. A later upgrade has its own row and changes nothing here.
const COMPLETE_SINCE: &str = "SELECT min(finished_at) FROM store_upgrade";

/// The longest name in bytes that the table can keep. DSQL refuses an index entry
/// over about 1 KiB, and only when the row is written. With the endpoint's ID this
/// is the largest entry that a live cluster has taken (`src/key_size_tests.rs`).
/// The limit that an operator sets for a call is 200 by default.
pub(crate) const LONGEST_NAME: usize = 987;

/// Refuse a name that DSQL would refuse, so that the caller doesn't try again.
fn check_length(name: &str) -> Result<()> {
    let longest = LONGEST_NAME;
    ensure!(
        name.len() <= longest,
        NexusEndpointStoreError::NameTooLong { longest }
    );
    Ok(())
}

/// Endpoint store over the node's own connection director.
#[derive(Debug)]
pub struct DsqlNexusEndpointStore {
    director: Arc<dyn DsqlConnectionAcquirer>,
}

impl DsqlNexusEndpointStore {
    /// Use the node's pool and connection budgets.
    #[must_use]
    pub fn new(director: Arc<DsqlConnectionDirector>) -> Self {
        Self { director }
    }
}

/// The target as the row holds it. The columns of the other kind are null.
struct TargetColumns<'a> {
    url: Option<&'a str>,
    namespace_id: Option<Uuid>,
    namespace_name: Option<&'a str>,
    task_queue: Option<&'a str>,
}

impl<'a> TargetColumns<'a> {
    fn of(target: &'a NexusEndpointSpecTarget) -> Result<Self> {
        Ok(match target {
            NexusEndpointSpecTarget::External { url } => Self {
                url: Some(url),
                namespace_id: None,
                namespace_name: None,
                task_queue: None,
            },
            NexusEndpointSpecTarget::Worker {
                namespace_name,
                namespace_id,
                task_queue,
            } => Self {
                url: None,
                namespace_id: Some(
                    Uuid::parse_str(namespace_id)
                        .context("the target namespace's ID isn't a UUID")?,
                ),
                namespace_name: Some(namespace_name),
                task_queue: Some(task_queue),
            },
        })
    }
}

/// The condition for a row whose target is in none of this release's columns.
macro_rules! later_target {
    () => {
        "(target_url IS NULL AND target_namespace_id IS NULL
          AND target_namespace_name IS NULL AND target_task_queue IS NULL)"
    };
}

/// The error for a row that `later_target` is true of.
///
/// A later release that brings another kind of target has to put it into a column of
/// its own and leave these four null. While the fleet is upgraded, nodes of both
/// releases use the table. This one can't tell where the calls go, and an update would
/// give the endpoint a second target. So it neither uses, changes nor removes the row,
/// and the caller tries again, perhaps at a node that knows the form. The row doesn't
/// say which form it has.
fn later_form(id: Uuid) -> anyhow::Error {
    anyhow::Error::from(UnknownStoredForm {
        kind: "Nexus endpoint target",
        found: 0,
    })
    .context(format!(
        "this release can't read the target of the Nexus endpoint {id}"
    ))
}

fn target_of(
    id: Uuid,
    url: Option<String>,
    namespace_id: Option<Uuid>,
    namespace_name: Option<String>,
    task_queue: Option<String>,
) -> Result<NexusEndpointSpecTarget> {
    match (url, namespace_id, namespace_name, task_queue) {
        (Some(url), None, None, None) => Ok(NexusEndpointSpecTarget::External { url }),
        (None, Some(namespace_id), Some(namespace_name), Some(task_queue)) => {
            Ok(NexusEndpointSpecTarget::Worker {
                namespace_name,
                namespace_id: namespace_id.to_string(),
                task_queue,
            })
        }
        (None, None, None, None) => Err(later_form(id)),
        // No release writes such a row, so an update or a delete may put it right.
        _ => bail!("the target of the stored Nexus endpoint {id} is damaged"),
    }
}

fn decode(row: &PgRow) -> Result<NexusEndpointRecord> {
    let id: Uuid = row.try_get("endpoint_id")?;
    let target = target_of(
        id,
        row.try_get("target_url")?,
        row.try_get("target_namespace_id")?,
        row.try_get("target_namespace_name")?,
        row.try_get("target_task_queue")?,
    )?;
    Ok(NexusEndpointRecord {
        id: id.to_string(),
        version: row.try_get("version")?,
        spec: NexusEndpointSpec {
            name: row.try_get("name")?,
            description: row.try_get("description")?,
            target,
        },
        created_time_unix_nanos: row.try_get("created_time_unix_nanos")?,
        last_modified_time_unix_nanos: row.try_get("last_modified_time_unix_nanos")?,
    })
}

/// A write that met another endpoint's name. Every other error stays as it is,
/// so that a refused commit is tried again.
fn write_error(error: sqlx::Error, name: &str) -> anyhow::Error {
    match error.as_database_error() {
        Some(db)
            if db.is_unique_violation() && db.constraint() == Some("nexus_endpoint_name_key") =>
        {
            NexusEndpointStoreError::DuplicateName(name.to_owned()).into()
        }
        _ => error.into(),
    }
}

/// The refusal that a repeated transaction carried through `anyhow`, or the
/// store's own error.
fn refusal(error: anyhow::Error) -> NexusEndpointStoreError {
    error
        .downcast::<NexusEndpointStoreError>()
        .unwrap_or_else(NexusEndpointStoreError::Store)
}

#[async_trait]
impl NexusEndpointStore for DsqlNexusEndpointStore {
    async fn create(
        &self,
        spec: NexusEndpointSpec,
        now_unix_nanos: i64,
    ) -> Result<NexusEndpointRecord, NexusEndpointStoreError> {
        in_operation(
            tracing::debug_span!("dsql.nexus_endpoint.create"),
            async move {
                check_length(&spec.name)?;
                let id = Uuid::new_v4();
                let target = TargetColumns::of(&spec.target)?;
                retry_on_conflict(|| async {
                    let mut permit = self.director.acquire(DbClass::Commit).await?;
                    sqlx::query(
                        "INSERT INTO nexus_endpoint
                         (endpoint_id, version, name, description, target_url,
                          target_namespace_id, target_namespace_name, target_task_queue,
                          created_time_unix_nanos, last_modified_time_unix_nanos)
                         VALUES ($1, 1, $2, $3, $4, $5, $6, $7, $8, 0)",
                    )
                    .bind(id)
                    .bind(&spec.name)
                    .bind(&spec.description)
                    .bind(target.url)
                    .bind(target.namespace_id)
                    .bind(target.namespace_name)
                    .bind(target.task_queue)
                    .bind(now_unix_nanos)
                    .execute(permit.connection()?)
                    .await
                    .map_err(|error| write_error(error, &spec.name))
                })
                .await?;
                Ok(NexusEndpointRecord::created(id, spec, now_unix_nanos))
            },
        )
        .await
        .map_err(refusal)
    }

    async fn get(&self, id: &str) -> Result<NexusEndpointRecord, NexusEndpointStoreError> {
        let not_found = || NexusEndpointStoreError::NotFound(id.to_owned());
        let key = Uuid::parse_str(id).map_err(|_| not_found())?;
        in_operation(
            tracing::debug_span!("dsql.nexus_endpoint.get"),
            async move {
                repeat_read!(self.director, |permit| {
                    sqlx::query(concat!(
                        "SELECT ",
                        record_columns!(),
                        " FROM nexus_endpoint WHERE endpoint_id = $1"
                    ))
                    .bind(key)
                    .fetch_optional(permit.connection()?)
                    .await?
                    .as_ref()
                    .map(decode)
                    .transpose()
                })
            },
        )
        .await?
        .ok_or_else(not_found)
    }

    async fn update(
        &self,
        id: &str,
        expected_version: i64,
        spec: NexusEndpointSpec,
        now_unix_nanos: i64,
    ) -> Result<NexusEndpointRecord, NexusEndpointStoreError> {
        let key =
            Uuid::parse_str(id).map_err(|_| NexusEndpointStoreError::NotFound(id.to_owned()))?;
        in_operation(
            tracing::debug_span!("dsql.nexus_endpoint.update"),
            async move {
                check_length(&spec.name)?;
                let target = TargetColumns::of(&spec.target)?;
                retry_on_conflict(|| async {
                    let mut permit = self.director.acquire(DbClass::Commit).await?;
                    let updated = sqlx::query(concat!(
                        "UPDATE nexus_endpoint
                         SET version = version + 1, name = $3, description = $4,
                             target_url = $5, target_namespace_id = $6,
                             target_namespace_name = $7, target_task_queue = $8,
                             last_modified_time_unix_nanos = $9
                         WHERE endpoint_id = $1 AND version = $2 AND NOT ",
                        later_target!(),
                        " RETURNING ",
                        record_columns!()
                    ))
                    .bind(key)
                    .bind(expected_version)
                    .bind(&spec.name)
                    .bind(&spec.description)
                    .bind(target.url)
                    .bind(target.namespace_id)
                    .bind(target.namespace_name)
                    .bind(target.task_queue)
                    .bind(now_unix_nanos)
                    .fetch_optional(permit.connection()?)
                    .await
                    .map_err(|error| write_error(error, &spec.name))?;
                    if let Some(row) = updated {
                        return decode(&row);
                    }
                    // Nothing was written. Look why.
                    let stored: Option<(i64, bool)> = sqlx::query_as(concat!(
                        "SELECT version, ",
                        later_target!(),
                        " FROM nexus_endpoint WHERE endpoint_id = $1"
                    ))
                    .bind(key)
                    .fetch_optional(permit.connection()?)
                    .await?;
                    Err(match stored {
                        Some((_, true)) => later_form(key),
                        Some((expected, false)) => NexusEndpointStoreError::VersionMismatch {
                            received: expected_version,
                            expected,
                        }
                        .into(),
                        None => NexusEndpointStoreError::NotFound(id.to_owned()).into(),
                    })
                })
                .await
            },
        )
        .await
        .map_err(refusal)
    }

    async fn delete(&self, id: &str) -> Result<(), NexusEndpointStoreError> {
        let not_found = || NexusEndpointStoreError::NotFound(id.to_owned());
        let key = Uuid::parse_str(id).map_err(|_| not_found())?;
        let deleted = in_operation(
            tracing::debug_span!("dsql.nexus_endpoint.delete"),
            async move {
                retry_on_conflict(|| async {
                    let mut permit = self.director.acquire(DbClass::Commit).await?;
                    let deleted = sqlx::query(concat!(
                        "DELETE FROM nexus_endpoint WHERE endpoint_id = $1 AND NOT ",
                        later_target!()
                    ))
                    .bind(key)
                    .execute(permit.connection()?)
                    .await?
                    .rows_affected();
                    if deleted > 0 {
                        return Ok(true);
                    }
                    // No other row can take this ID, so one that is still there was refused.
                    let refused: Option<i64> = sqlx::query_scalar(
                        "SELECT version FROM nexus_endpoint WHERE endpoint_id = $1",
                    )
                    .bind(key)
                    .fetch_optional(permit.connection()?)
                    .await?;
                    match refused {
                        Some(_) => Err(later_form(key)),
                        None => Ok(false),
                    }
                })
                .await
            },
        )
        .await?;
        if deleted { Ok(()) } else { Err(not_found()) }
    }

    async fn list(
        &self,
        start_after_id: Option<&str>,
        page_size: usize,
    ) -> Result<NexusEndpointPage, NexusEndpointStoreError> {
        // The nil UUID comes before every endpoint's ID.
        let start = page_start(start_after_id)?.unwrap_or_default();
        let limit = i64::try_from(page_size).unwrap_or(i64::MAX);
        let entries = in_operation(
            tracing::debug_span!("dsql.nexus_endpoint.list"),
            async move {
                repeat_read!(self.director, |permit| {
                    sqlx::query(concat!(
                        "SELECT ",
                        record_columns!(),
                        " FROM nexus_endpoint WHERE endpoint_id > $1
                      ORDER BY endpoint_id LIMIT $2"
                    ))
                    .bind(start)
                    .bind(limit)
                    .fetch_all(permit.connection()?)
                    .await?
                    .iter()
                    .map(decode)
                    .collect::<Result<Vec<_>>>()
                })
            },
        )
        .await?;
        Ok(NexusEndpointPage::new(entries, page_size))
    }

    async fn find_by_name(
        &self,
        name: &str,
    ) -> Result<Option<NexusEndpointRecord>, NexusEndpointStoreError> {
        // A worker can put any text into its command. DSQL answers these with an
        // error, and the caller would take that for a store that doesn't answer
        // and ask again without end.
        if name.contains('\0') || name.len() > LONGEST_NAME {
            return Ok(None);
        }
        Ok(in_operation(
            tracing::debug_span!("dsql.nexus_endpoint.find_by_name"),
            async move {
                repeat_read!(self.director, |permit| {
                    sqlx::query(FIND_BY_NAME)
                        .bind(name)
                        .fetch_optional(permit.connection()?)
                        .await?
                        .as_ref()
                        .map(decode)
                        .transpose()
                })
            },
        )
        .await?)
    }

    async fn complete_since(&self) -> Result<Option<OffsetDateTime>, NexusEndpointStoreError> {
        Ok(in_operation(
            tracing::debug_span!("dsql.nexus_endpoint.complete_since"),
            async move {
                repeat_read!(self.director, |permit| {
                    Ok(sqlx::query_scalar(COMPLETE_SINCE)
                        .fetch_one(permit.connection()?)
                        .await?)
                })
            },
        )
        .await?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_row_without_any_target_can_be_a_later_releases() {
        let id = Uuid::from_u128(1);
        let text = |set: bool, value: &str| set.then(|| value.to_owned());
        for columns in 0..16_u8 {
            let set = |bit: u8| columns & (1 << bit) != 0;
            let target = target_of(
                id,
                text(set(0), "https://example.test"),
                set(1).then(|| Uuid::from_u128(2)),
                text(set(2), "payments"),
                text(set(3), "queue"),
            );
            match (columns, target) {
                (0b0001, Ok(NexusEndpointSpecTarget::External { .. }))
                | (0b1110, Ok(NexusEndpointSpecTarget::Worker { .. })) => {}
                (_, Ok(target)) => panic!("{columns:04b} is read as {target:?}"),
                (_, Err(error)) => assert_eq!(
                    UnknownStoredForm::in_chain(&error).is_some(),
                    columns == 0,
                    "{columns:04b}: {error:#}"
                ),
            }
        }
    }
}
