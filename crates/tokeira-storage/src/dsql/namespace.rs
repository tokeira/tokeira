//! DSQL namespace authority. The primary key preserves identity across renames;
//! the unique name index covers active records and deletion tombstones alike.
//! Conditional replacement never retries a caller's stale metadata merge.

use std::sync::Arc;

use anyhow::{Result, ensure};
use async_trait::async_trait;
use sqlx::{Row, postgres::PgRow};
use tokeira_types::NamespaceId;

use super::{
    DsqlConnectionAcquirer, DsqlConnectionDirector, DsqlRunRepository, codec, in_operation,
    run_repository::repeat_read,
};
use crate::{
    DbClass, NamespaceRepository, NamespaceWriteError, SharedFormsHandle, StoredNamespace,
    UpgradeNotFinished, dsql::run_repository::retry_on_conflict,
};

/// Namespace repository sharing the server's DSQL connection director.
///
/// Nodes of the release before read the same rows until an upgrade is finished,
/// so each write asks the process's [`SharedFormsHandle`] for the document
/// version.
#[derive(Debug)]
pub struct DsqlNamespaceRepository {
    director: Arc<dyn DsqlConnectionAcquirer>,
    shared_forms: SharedFormsHandle,
}

impl DsqlNamespaceRepository {
    /// Reuse the server's pool and connection budgets. `shared_forms` is the
    /// process's one handle, as [`super::shared_forms_at_start`] gave it.
    pub fn new(director: Arc<DsqlConnectionDirector>, shared_forms: SharedFormsHandle) -> Self {
        Self {
            director,
            shared_forms,
        }
    }

    fn decode(row: &PgRow) -> Result<StoredNamespace> {
        let data: Vec<u8> = row.try_get("record_data")?;
        let record = codec::decode_namespace(&data)?;
        ensure!(
            record.namespace_id.0 == row.try_get::<uuid::Uuid, _>("namespace_id")?
                && record.name == row.try_get::<String, _>("name")?
                && i64::try_from(record.revision)? == row.try_get::<i64, _>("revision")?,
            "namespace columns disagree with encoded record"
        );
        Ok(record)
    }

    fn write_error(error: sqlx::Error, record: &StoredNamespace) -> anyhow::Error {
        if let Some(db) = error.as_database_error()
            && db.is_unique_violation()
        {
            return match db.constraint() {
                Some("idx_namespace_name") => {
                    NamespaceWriteError::NameExists(record.name.clone()).into()
                }
                Some("namespace_pkey") => NamespaceWriteError::IdExists(record.namespace_id).into(),
                _ => error.into(),
            };
        }
        if DsqlRunRepository::is_serialization_failure(&error) {
            return NamespaceWriteError::Conflict.into();
        }
        error.into()
    }
}

#[async_trait]
impl NamespaceRepository for DsqlNamespaceRepository {
    async fn create_namespace(&self, mut record: StoredNamespace) -> Result<StoredNamespace> {
        in_operation(tracing::debug_span!("dsql.namespace.create_namespace"), async move {
            record.revision = 1;
            let data = codec::encode_namespace(self.shared_forms.get(), &record, None)?;
            let mut permit = self.director.acquire(DbClass::Commit).await?;
            sqlx::query("INSERT INTO namespace (namespace_id, name, revision, record_data) VALUES ($1, $2, 1, $3)")
                .bind(record.namespace_id.0).bind(&record.name).bind(data)
                .execute(permit.connection()?).await.map_err(|error| Self::write_error(error, &record))?;
            Ok(record)
        }).await
    }

    async fn load_namespace(&self, name: &str) -> Result<Option<StoredNamespace>> {
        in_operation(tracing::debug_span!("dsql.namespace.load_namespace"), async move {
            repeat_read!(self.director, |permit| {
                sqlx::query("SELECT namespace_id, name, revision, record_data FROM namespace WHERE name = $1")
                    .bind(name).fetch_optional(permit.connection()?).await?.as_ref().map(Self::decode).transpose()
            })
        }).await
    }

    async fn load_namespace_by_id(&self, id: NamespaceId) -> Result<Option<StoredNamespace>> {
        in_operation(tracing::debug_span!("dsql.namespace.load_namespace_by_id"), async move {
            repeat_read!(self.director, |permit| {
                sqlx::query("SELECT namespace_id, name, revision, record_data FROM namespace WHERE namespace_id = $1")
                    .bind(id.0).fetch_optional(permit.connection()?).await?.as_ref().map(Self::decode).transpose()
            })
        }).await
    }

    async fn list_namespaces(&self) -> Result<Vec<StoredNamespace>> {
        in_operation(
            tracing::debug_span!("dsql.namespace.list_namespaces"),
            async move {
                repeat_read!(self.director, |permit| {
                    sqlx::query(
                        "SELECT namespace_id, name, revision, record_data FROM namespace ORDER BY name",
                    )
                    .fetch_all(permit.connection()?)
                    .await?
                    .iter()
                    .map(Self::decode)
                    .collect()
                })
            },
        )
        .await
    }

    async fn replace_namespace(
        &self,
        mut record: StoredNamespace,
        expected_revision: u64,
    ) -> Result<StoredNamespace> {
        in_operation(tracing::debug_span!("dsql.namespace.replace_namespace"), async move {
            record.revision = expected_revision.checked_add(1).ok_or_else(|| anyhow::anyhow!("namespace revision overflow"))?;
            let revision = i64::try_from(record.revision)?;
            let expected_revision = i64::try_from(expected_revision)?;
            let forms = self.shared_forms.get();
            let encoded = codec::encode_namespace(forms, &record, None);
            let mut permit = self.director.acquire(DbClass::Commit).await?;
            let data = match encoded {
                // Only the stored document can tell a change that has to wait
                // from one that leaves the state alone. A revision is written
                // once, so what this reads is what the update below replaces.
                Err(error) if error.is::<UpgradeNotFinished>() => {
                    let stored: Option<Vec<u8>> = sqlx::query_scalar("SELECT record_data FROM namespace WHERE namespace_id = $1 AND revision = $2")
                        .bind(record.namespace_id.0).bind(expected_revision)
                        .fetch_optional(permit.connection()?).await.map_err(|error| Self::write_error(error, &record))?;
                    let stored = stored.ok_or(NamespaceWriteError::Conflict)?;
                    codec::encode_namespace(forms, &record, Some(&stored))?
                }
                encoded => encoded?,
            };
            let result = sqlx::query("UPDATE namespace SET name = $2, revision = $3, record_data = $4 WHERE namespace_id = $1 AND revision = $5")
                .bind(record.namespace_id.0).bind(&record.name).bind(revision).bind(data).bind(expected_revision)
                .execute(permit.connection()?).await.map_err(|error| Self::write_error(error, &record))?;
            if result.rows_affected() != 1 {
                return Err(NamespaceWriteError::Conflict.into());
            }
            Ok(record)
        }).await
    }

    async fn delete_namespace(&self, record: &StoredNamespace) -> Result<bool> {
        in_operation(tracing::debug_span!("dsql.namespace.delete_namespace"), async move {
            retry_on_conflict(|| async {
                let mut permit = self.director.acquire(DbClass::Commit).await?;
                // The document may have either version, so its bytes come from here.
                let row = sqlx::query("SELECT namespace_id, name, revision, record_data FROM namespace WHERE namespace_id = $1")
                    .bind(record.namespace_id.0).fetch_optional(permit.connection()?).await?;
                let Some(row) = row else {
                    return Ok(false);
                };
                if Self::decode(&row)? != *record {
                    return Err(NamespaceWriteError::Conflict.into());
                }
                // This statement decides, because the row can change after the read above.
                let removed = sqlx::query("DELETE FROM namespace WHERE namespace_id = $1 AND revision = $2 AND record_data = $3")
                    .bind(record.namespace_id.0).bind(row.try_get::<i64, _>("revision")?).bind(row.try_get::<Vec<u8>, _>("record_data")?)
                    .execute(permit.connection()?).await?;
                if removed.rows_affected() != 1 {
                    return Err(NamespaceWriteError::Conflict.into());
                }
                Ok(true)
            })
            .await
        })
        .await
    }
}
