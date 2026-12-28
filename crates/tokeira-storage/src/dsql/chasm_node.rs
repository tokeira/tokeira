//! DSQL-backed CHASM node store (Requirement 9).
//!
//! The production backend for [`ChasmNodeRepository`],
//! persisting one row per node in the `chasm_node` table (migration `V049`). It is
//! the DSQL counterpart of the [`InMemoryChasmNodeStore`](crate::InMemoryChasmNodeStore):
//! identical semantics (write-only-dirty nodes, all-or-nothing CAS fencing on each
//! node's prior VersionedTransition, encoded-path prefix range scans), realized
//! against Aurora DSQL through the shared connection director.
//!
//! ## Row layout and the metadata blob
//!
//! The node's [`VersionedTransition`] stamps and `archetype_id` are denormalized
//! into typed columns so the CAS fence is a cheap column comparison and future
//! secondary indexes are possible; the full [`NodeMetadata`] — including the task
//! outboxes — is also stored as a postcard blob in `metadata`,
//! which is authoritative on load. Persist writes both from the same node, so the
//! columns and the blob never diverge. The node `data` payload is the nullable
//! `data` column.
//!
//! ## Data over the part size
//!
//! A standalone activity's node holds its input, its result and its heartbeat
//! details, so its data can pass DSQL's 1 MiB value limit. Data over the part
//! size, 960 KiB, is stored in parts (`large-value-parts`): its first part in
//! `data`, its other parts in `chasm_node_part`, and their number in
//! `data_parts`, which is NULL for data stored whole. A persist writes a node's
//! parts in its transaction and deletes those the node's new data doesn't use, and
//! a deletion removes an execution's parts with its nodes. A load joins a node's
//! parts in the snapshot that reads its row: a later persist replaces the first
//! part and the others together, so parts read in another snapshot could belong
//! to another version of the data.
//!
//! ## The CAS-fenced, all-or-nothing batch
//!
//! [`persist_dirty`](ChasmNodeRepository::persist_dirty) runs the whole batch in one
//! DSQL transaction: it first checks every node's [`ExpectedVersion`] against the
//! stored row, rolling back to [`NodePersistOutcome::Conflict`] with no write if any
//! fence fails (Requirement 9.5, 9.6). DSQL's commit-time optimistic concurrency
//! (SQLSTATE 40001) covers a concurrent writer that slips between the check and the
//! commit — normalized to the same `Conflict` so the runtime reloads and re-runs.

use crate::dsql::{in_operation, run_repository::repeat_read};
use std::{collections::BTreeMap, sync::Arc};

use anyhow::Result;
use async_trait::async_trait;
use sqlx::{PgConnection, Row, postgres::PgRow};
use tokeira_chasm::{ChasmNode, ExecutionKey, LifecycleState, NodeMetadata, VersionedTransition};
use uuid::Uuid;

use crate::{
    ChasmNodeRepository, CurrentExecution, CurrentExecutionCursor, CurrentRun, DbClass,
    ExpectedVersion, NodePersistOutcome, NodeWrite, StorageSignals,
    chasm::{REPLACED_RUNS_NAMESPACE, has_work, replaced_place, replaced_row},
};

use super::{
    DsqlConnectionAcquirer, DsqlConnectionDirector, DsqlPermit, codec,
    run_repository::{conflict_of, measure_commit, retry_on_conflict},
    value_parts::{self, Split},
};

/// An execution's key as its rows store it: `(namespace_id, business_id, run_id)`.
type ExecutionIds<'a> = (Uuid, &'a str, Uuid);

/// A node's upsert, with its data whole or its first part, and its part count.
const UPSERT_NODE_SQL: &str = "INSERT INTO chasm_node
       (namespace_id, business_id, run_id, encoded_path, archetype_id,
        failover_version, transition_count,
        initial_failover_version, initial_transition_count,
        metadata, data, data_parts, updated_at)
     VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, now())
     ON CONFLICT (namespace_id, business_id, run_id, encoded_path) DO UPDATE SET
        archetype_id = EXCLUDED.archetype_id,
        failover_version = EXCLUDED.failover_version,
        transition_count = EXCLUDED.transition_count,
        initial_failover_version = EXCLUDED.initial_failover_version,
        initial_transition_count = EXCLUDED.initial_transition_count,
        metadata = EXCLUDED.metadata,
        data = EXCLUDED.data,
        data_parts = EXCLUDED.data_parts,
        updated_at = EXCLUDED.updated_at";

/// One part after the first of a node's data, replacing the part a previous
/// version of the data stored at its number.
const UPSERT_PART_SQL: &str = "INSERT INTO chasm_node_part
       (namespace_id, business_id, run_id, encoded_path, part_no, data)
     VALUES ($1, $2, $3, $4, $5, $6)
     ON CONFLICT (namespace_id, business_id, run_id, encoded_path, part_no) DO UPDATE SET
        data = EXCLUDED.data";

/// A node's parts from a number on: those a shorter version of its data doesn't
/// use.
const DELETE_PARTS_FROM_SQL: &str = "DELETE FROM chasm_node_part
     WHERE namespace_id = $1 AND business_id = $2 AND run_id = $3
       AND encoded_path = $4 AND part_no >= $5";

/// Which of an execution's nodes a load selects.
#[derive(Clone, Copy, Debug)]
enum Nodes<'a> {
    /// Every node of the execution.
    All,
    /// The nodes whose paths lie in `[start, end)`: a subtree.
    Range(&'a str, &'a str),
    /// The node at one path.
    At(&'a str),
}

/// Production CHASM node store backed by Aurora DSQL.
#[derive(Debug)]
pub struct DsqlChasmNodeRepository {
    director: Arc<dyn DsqlConnectionAcquirer>,
    /// The director's measurements: a standalone activity's commits count in
    /// them like a run's.
    signals: Arc<StorageSignals>,
}

impl DsqlChasmNodeRepository {
    /// Build a repository over the shared DSQL connection director.
    pub fn new(director: Arc<DsqlConnectionDirector>) -> Self {
        Self {
            signals: director.signals(),
            director: director as Arc<dyn DsqlConnectionAcquirer>,
        }
    }

    /// A repository without a database, for the tests of what a commit leaves
    /// in `signals`.
    #[cfg(test)]
    pub(super) fn new_with_acquirer(
        director: Arc<dyn DsqlConnectionAcquirer>,
        signals: Arc<StorageSignals>,
    ) -> Self {
        Self { director, signals }
    }

    /// Parse one of the execution key's UUID components, erroring with context if
    /// it is not a UUID. The `business_id` is free text; `namespace_id`/`run_id`
    /// are UUID columns.
    fn parse_uuid(field: &str, value: &str) -> Result<Uuid> {
        Uuid::parse_str(value)
            .map_err(|e| anyhow::anyhow!("chasm node {field} `{value}` is not a UUID: {e}"))
    }

    /// The `(namespace_id, run_id)` UUID pair plus `business_id` for an execution.
    fn key_parts(key: &ExecutionKey) -> Result<(Uuid, &str, Uuid)> {
        Ok((
            Self::parse_uuid("namespace_id", &key.namespace_id)?,
            key.business_id.as_str(),
            Self::parse_uuid("run_id", &key.run_id)?,
        ))
    }

    /// Borrow the canonical path bytes as the DSQL `TEXT` key.
    ///
    /// Temporal's v1.31.0 path encoder emits a string
    /// (`chasm/path_encoder.go:25-75 @ v1.31.0`), and Tokeira's equivalent
    /// encoder appends only UTF-8 segment text plus ASCII separators and
    /// escapes. Keeping that representation one-for-one avoids the key-size
    /// expansion of a binary-to-text wrapper under DSQL's 1 KiB combined-key
    /// limit.
    fn path_key(encoded_path: &[u8]) -> Result<&str> {
        std::str::from_utf8(encoded_path)
            .map_err(|e| anyhow::anyhow!("CHASM encoded path is not valid UTF-8: {e}"))
    }

    /// Read the rows of the nodes `nodes` selects, in encoded-path order, on
    /// `connection`: each node's data whole, or its first part with its count.
    async fn select_nodes(
        connection: &mut PgConnection,
        (namespace_id, business_id, run_id): ExecutionIds<'_>,
        nodes: Nodes<'_>,
    ) -> Result<Vec<PgRow>> {
        Ok(match nodes {
            Nodes::All => {
                sqlx::query(
                    "SELECT encoded_path, metadata, data, data_parts
                     FROM chasm_node
                     WHERE namespace_id = $1 AND business_id = $2 AND run_id = $3
                     ORDER BY encoded_path ASC",
                )
                .bind(namespace_id)
                .bind(business_id)
                .bind(run_id)
                .fetch_all(connection)
                .await?
            }
            Nodes::Range(start, end) => {
                sqlx::query(
                    "SELECT encoded_path, metadata, data, data_parts
                     FROM chasm_node
                     WHERE namespace_id = $1 AND business_id = $2 AND run_id = $3
                       AND encoded_path >= $4 AND encoded_path < $5
                     ORDER BY encoded_path ASC",
                )
                .bind(namespace_id)
                .bind(business_id)
                .bind(run_id)
                .bind(start)
                .bind(end)
                .fetch_all(connection)
                .await?
            }
            Nodes::At(encoded_path) => {
                sqlx::query(
                    "SELECT encoded_path, metadata, data, data_parts
                     FROM chasm_node
                     WHERE namespace_id = $1 AND business_id = $2 AND run_id = $3
                       AND encoded_path = $4",
                )
                .bind(namespace_id)
                .bind(business_id)
                .bind(run_id)
                .bind(encoded_path)
                .fetch_all(connection)
                .await?
            }
        })
    }

    /// Whether any of the rows holds the first part of data stored in parts.
    fn any_split(rows: &[PgRow]) -> Result<bool> {
        for row in rows {
            if row.try_get::<Option<i32>, _>("data_parts")?.is_some() {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Rebuild the nodes [`select_nodes`](Self::select_nodes) read, each with its
    /// data whole (`metadata` blob is authoritative). The parts of data stored in
    /// parts are read on `connection` in one statement, so `connection` must be
    /// the snapshot that read the rows whenever any is split.
    async fn join_nodes(
        connection: &mut PgConnection,
        (namespace_id, business_id, run_id): ExecutionIds<'_>,
        rows: &[PgRow],
    ) -> Result<Vec<(Vec<u8>, ChasmNode)>> {
        let mut split = Vec::new();
        for row in rows {
            if row.try_get::<Option<i32>, _>("data_parts")?.is_some() {
                split.push(row.try_get::<String, _>("encoded_path")?);
            }
        }
        let mut parts: BTreeMap<String, Vec<(i32, Vec<u8>)>> = BTreeMap::new();
        if !split.is_empty() {
            let fetched = sqlx::query_as::<_, (String, i32, Vec<u8>)>(
                "SELECT encoded_path, part_no, data
                 FROM chasm_node_part
                 WHERE namespace_id = $1 AND business_id = $2 AND run_id = $3
                   AND encoded_path = ANY($4)
                 ORDER BY encoded_path, part_no",
            )
            .bind(namespace_id)
            .bind(business_id)
            .bind(run_id)
            .bind(&split)
            .fetch_all(connection)
            .await?;
            for (encoded_path, part_no, data) in fetched {
                parts.entry(encoded_path).or_default().push((part_no, data));
            }
        }
        rows.iter()
            .map(|row| {
                let encoded_path: String = row.try_get("encoded_path")?;
                let metadata_blob: Vec<u8> = row.try_get("metadata")?;
                let first: Option<Vec<u8>> = row.try_get("data")?;
                let count: Option<i32> = row.try_get("data_parts")?;
                let rest = parts.remove(&encoded_path).unwrap_or_default();
                let data = value_parts::join_optional(
                    || {
                        format!(
                            "chasm_node.data of run {run_id} in namespace {namespace_id} \
                             at path {encoded_path:?}"
                        )
                    },
                    first,
                    count,
                    rest,
                )?;
                let metadata = codec::decode(&metadata_blob)?;
                Ok((encoded_path.into_bytes(), ChasmNode { metadata, data }))
            })
            .collect()
    }

    /// Load the nodes `nodes` selects, each with its data whole.
    ///
    /// The first read runs outside a transaction, as every load did before data
    /// was stored in parts, and a node stored whole is complete in it. When it
    /// meets a node stored in parts, the load reads the nodes again, with their
    /// parts, in one read-only snapshot: a persist that commits between the first
    /// read and a read of the parts would replace them, and the parts of one
    /// version of the data would join the first part of another.
    async fn read_nodes(
        permit: &mut DsqlPermit,
        ids: ExecutionIds<'_>,
        nodes: Nodes<'_>,
    ) -> Result<Vec<(Vec<u8>, ChasmNode)>> {
        let rows = Self::select_nodes(permit.connection()?, ids, nodes).await?;
        if !Self::any_split(&rows)? {
            return Self::join_nodes(permit.connection()?, ids, &rows).await;
        }
        #[cfg(all(test, feature = "dsql-integration"))]
        super::run_repository::pause_point::reached(
            super::run_repository::pause_point::PauseKey::NodeParts(ids.2),
        )
        .await;
        Self::read_nodes_in_snapshot(permit, ids, nodes).await
    }

    /// Read the nodes `nodes` selects and their parts in one read-only snapshot
    /// of its own, each with its data whole.
    async fn read_nodes_in_snapshot(
        permit: &mut DsqlPermit,
        ids: ExecutionIds<'_>,
        nodes: Nodes<'_>,
    ) -> Result<Vec<(Vec<u8>, ChasmNode)>> {
        let mut tx = permit.begin_read_only().await?;
        let rows = Self::select_nodes(&mut tx, ids, nodes).await?;
        let nodes = Self::join_nodes(&mut tx, ids, &rows).await?;
        tx.commit().await?;
        Ok(nodes)
    }

    /// Load the nodes `nodes` selects in `key`'s execution, reading in `class`.
    async fn load_nodes(
        &self,
        key: &ExecutionKey,
        nodes: Nodes<'_>,
        class: DbClass,
    ) -> Result<Vec<(Vec<u8>, ChasmNode)>> {
        let ids = Self::key_parts(key)?;
        repeat_read!(self.director, class, |permit| {
            Self::read_nodes(&mut permit, ids, nodes).await
        })
    }

    /// Load the root node of `key`'s execution, reading in `class`: a background reader
    /// must not take the connections of client reads.
    pub async fn load_root(&self, key: &ExecutionKey, class: DbClass) -> Result<Option<ChasmNode>> {
        in_operation(
            tracing::debug_span!("dsql.chasm_node.load_root"),
            async move {
                // The root's path is the empty key.
                let root = self.load_nodes(key, Nodes::At(""), class).await?;
                Ok(root.into_iter().next().map(|(_, node)| node))
            },
        )
        .await
    }

    fn current_from_row(row: &sqlx::postgres::PgRow) -> Result<CurrentRun> {
        let run_id: Uuid = row.try_get("run_id")?;
        Ok(CurrentRun {
            run_id: run_id.to_string(),
            request_id: row.try_get("request_id")?,
            status: Self::decode_status(row.try_get("status")?)?,
            vt_epoch: VersionedTransition::new(
                row.try_get("failover_version")?,
                row.try_get("transition_count")?,
            ),
        })
    }

    async fn read_current(
        connection: &mut PgConnection,
        namespace_id: Uuid,
        archetype_id: u32,
        business_id: &str,
    ) -> Result<Option<CurrentRun>> {
        let row = sqlx::query(
            "SELECT run_id, request_id, status, failover_version, transition_count
             FROM chasm_current_execution
             WHERE namespace_id = $1 AND archetype_id = $2 AND business_id = $3
",
        )
        .bind(namespace_id)
        .bind(i64::from(archetype_id))
        .bind(business_id)
        .fetch_optional(connection)
        .await?;
        row.as_ref().map(Self::current_from_row).transpose()
    }

    /// Write the row of the run that `pointer` names, which a newer run with the same
    /// business id replaces in `tx`, if that run still has work.
    async fn keep_replaced(
        tx: &mut PgConnection,
        (namespace_id, business_id, _): ExecutionIds<'_>,
        archetype_id: u32,
        pointer: &CurrentRun,
    ) -> Result<()> {
        let run_id = Self::parse_uuid("replaced run_id", &pointer.run_id)?;
        let root: Option<Vec<u8>> = sqlx::query_scalar(
            "SELECT metadata FROM chasm_node
             WHERE namespace_id = $1 AND business_id = $2 AND run_id = $3
               AND encoded_path = ''",
        )
        .bind(namespace_id)
        .bind(business_id)
        .bind(run_id)
        .fetch_optional(&mut *tx)
        .await?;
        let root: Option<NodeMetadata> = root.as_deref().map(codec::decode).transpose()?;
        if !root.as_ref().is_some_and(has_work) {
            return Ok(());
        }
        let row = replaced_row(pointer, business_id);
        // A run has the pointer once in its life, so no row of it can be there yet.
        sqlx::query(
            "INSERT INTO chasm_current_execution
                (namespace_id, archetype_id, business_id, run_id, request_id, status,
                 failover_version, transition_count, updated_at)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, now())",
        )
        .bind(REPLACED_RUNS_NAMESPACE)
        .bind(i64::from(archetype_id))
        .bind(replaced_place(
            &namespace_id.to_string(),
            &run_id.to_string(),
        ))
        .bind(run_id)
        .bind(row.request_id)
        .bind(Self::encode_status(row.status))
        .bind(row.vt_epoch.namespace_failover_version)
        .bind(row.vt_epoch.transition_count)
        .execute(tx)
        .await?;
        Ok(())
    }

    /// Encode a [`LifecycleState`] as the `CHASM pointer status` SMALLINT
    /// (0=Running, 1=Completed, 2=Failed). Stable on-disk encoding — extend, never
    /// renumber.
    fn encode_status(status: LifecycleState) -> i16 {
        match status {
            LifecycleState::Running => 0,
            LifecycleState::Completed => 1,
            LifecycleState::Failed => 2,
        }
    }

    /// Decode a `CHASM pointer status` SMALLINT back to a [`LifecycleState`].
    fn decode_status(value: i16) -> Result<LifecycleState> {
        match value {
            0 => Ok(LifecycleState::Running),
            1 => Ok(LifecycleState::Completed),
            2 => Ok(LifecycleState::Failed),
            other => Err(anyhow::anyhow!(
                "CHASM pointer status `{other}` is not a known LifecycleState"
            )),
        }
    }

    /// Check every write's fence against its stored row in `tx`, before anything
    /// is written (all-or-nothing). Returns each node's stored part count, a node
    /// stored whole or absent counting as one, so its write knows which parts its
    /// new data leaves unused; or the first failing fence.
    async fn check_fences(
        tx: &mut PgConnection,
        (namespace_id, business_id, run_id): ExecutionIds<'_>,
        batch: &[NodeWrite],
    ) -> Result<std::result::Result<Vec<i32>, String>> {
        let mut stored_parts = Vec::with_capacity(batch.len());
        for write in batch {
            let encoded_path = Self::path_key(&write.encoded_path)?;
            let stored = sqlx::query(
                "SELECT failover_version, transition_count, data_parts
                 FROM chasm_node
                 WHERE namespace_id = $1 AND business_id = $2 AND run_id = $3
                   AND encoded_path = $4",
            )
            .bind(namespace_id)
            .bind(business_id)
            .bind(run_id)
            .bind(encoded_path)
            .fetch_optional(&mut *tx)
            .await?;

            let conflict_reason = match (&write.expected, &stored) {
                (ExpectedVersion::Absent, Some(_)) => Some(format!(
                    "node at {:?} expected absent but already exists",
                    write.encoded_path
                )),
                (ExpectedVersion::Absent, None) => None,
                (ExpectedVersion::Vt(expected), Some(row)) => {
                    let failover: i64 = row.try_get("failover_version")?;
                    let count: i64 = row.try_get("transition_count")?;
                    let stored_vt = VersionedTransition::new(failover, count);
                    if &stored_vt == expected {
                        None
                    } else {
                        Some(format!(
                            "node at {:?} VT {stored_vt:?} does not match expected {expected:?}",
                            write.encoded_path
                        ))
                    }
                }
                (ExpectedVersion::Vt(expected), None) => Some(format!(
                    "node at {:?} expected VT {expected:?} but is absent",
                    write.encoded_path
                )),
            };
            if let Some(reason) = conflict_reason {
                return Ok(Err(reason));
            }
            stored_parts.push(match &stored {
                Some(row) => row.try_get::<Option<i32>, _>("data_parts")?.unwrap_or(1),
                None => 1,
            });
        }
        Ok(Ok(stored_parts))
    }

    /// Upsert every node of the batch in `tx`, each fence having held, with its
    /// data's parts, and delete the parts a node's new data no longer uses.
    /// `stored_parts` holds each node's part count before the write, as
    /// [`check_fences`](Self::check_fences) read it.
    async fn write_nodes(
        tx: &mut PgConnection,
        ids: ExecutionIds<'_>,
        batch: &[NodeWrite],
        stored_parts: &[i32],
    ) -> Result<()> {
        for (write, &stored_parts) in batch.iter().zip(stored_parts) {
            let encoded_path = Self::path_key(&write.encoded_path)?;
            let metadata_blob = codec::encode(&write.node.metadata)?;
            Self::write_node(
                tx,
                ids,
                encoded_path,
                metadata_blob,
                &write.node,
                stored_parts,
            )
            .await?;
        }
        Ok(())
    }

    /// Write one node: its row, with its data whole or its first part and its
    /// count, then each other part, one statement each, so that no statement
    /// carries more than one part. A node whose stored data had more parts than
    /// its new data has those parts deleted.
    async fn write_node(
        tx: &mut PgConnection,
        (namespace_id, business_id, run_id): ExecutionIds<'_>,
        encoded_path: &str,
        metadata_blob: Vec<u8>,
        node: &ChasmNode,
        stored_parts: i32,
    ) -> std::result::Result<(), sqlx::Error> {
        let split = node.data.as_deref().map(value_parts::split);
        let vt = node.metadata.versioned_transition;
        let initial_vt = node.metadata.initial_versioned_transition;
        sqlx::query(UPSERT_NODE_SQL)
            .bind(namespace_id)
            .bind(business_id)
            .bind(run_id)
            .bind(encoded_path)
            .bind(i64::from(node.metadata.component_type_id))
            .bind(vt.namespace_failover_version)
            .bind(vt.transition_count)
            .bind(initial_vt.namespace_failover_version)
            .bind(initial_vt.transition_count)
            .bind(metadata_blob)
            .bind(split.as_ref().map(|split| split.first))
            .bind(split.as_ref().and_then(|split| split.count))
            .execute(&mut *tx)
            .await?;
        for (part_no, data) in split.iter().flat_map(Split::numbered) {
            sqlx::query(UPSERT_PART_SQL)
                .bind(namespace_id)
                .bind(business_id)
                .bind(run_id)
                .bind(encoded_path)
                .bind(part_no)
                .bind(data)
                .execute(&mut *tx)
                .await?;
        }
        // No data, like data stored whole, leaves no part.
        let parts = split.as_ref().map_or(1, Split::parts);
        if stored_parts > parts {
            sqlx::query(DELETE_PARTS_FROM_SQL)
                .bind(namespace_id)
                .bind(business_id)
                .bind(run_id)
                .bind(encoded_path)
                .bind(parts)
                .execute(&mut *tx)
                .await?;
        }
        Ok(())
    }
}

// Every method runs in a DEBUG span named `dsql.<store>.<method>`, the
// operation the process's statement accounting charges its round trips to
// (`tokeira_observability::statement_accounting`).
#[async_trait]
impl ChasmNodeRepository for DsqlChasmNodeRepository {
    async fn persist_dirty(
        &self,
        key: &ExecutionKey,
        batch: Vec<NodeWrite>,
    ) -> Result<NodePersistOutcome> {
        in_operation(
            tracing::debug_span!("dsql.chasm_node.persist_dirty"),
            async move {
                let result = measure_commit(&self.signals, async {
                    let ids = Self::key_parts(key)?;
                    let mut permit = self.director.acquire(DbClass::Commit).await?;
                    let mut tx = permit.begin().await?;

                    // Phase 1 — check every fence before mutating anything (all-or-nothing).
                    let stored_parts = match Self::check_fences(&mut tx, ids, &batch).await? {
                        Ok(stored_parts) => stored_parts,
                        Err(reason) => {
                            tx.rollback().await?;
                            return Ok(NodePersistOutcome::Conflict { reason });
                        }
                    };

                    // Phase 2 — every fence held; upsert the whole batch.
                    Self::write_nodes(&mut tx, ids, &batch, &stored_parts).await?;
                    tx.commit().await?;
                    Ok(NodePersistOutcome::Applied)
                })
                .await;
                conflict_of(result, |reason| NodePersistOutcome::Conflict { reason })
            },
        )
        .await
    }

    async fn persist_new_execution(
        &self,
        key: &ExecutionKey,
        archetype_id: u32,
        batch: Vec<NodeWrite>,
        current: CurrentRun,
        expected_current: Option<CurrentRun>,
    ) -> Result<NodePersistOutcome> {
        in_operation(
            tracing::debug_span!("dsql.chasm_node.persist_new_execution"),
            async move {
                let result = measure_commit(&self.signals, async {
                    let ids = Self::key_parts(key)?;
                    let (namespace_id, business_id, _) = ids;
                    let mut permit = self.director.acquire(DbClass::Commit).await?;
                    let mut tx = permit.begin().await?;

                    // Recheck the entire admitted pointer. The conditional write
                    // below fences races after this transaction's snapshot.
                    if Self::read_current(&mut tx, namespace_id, archetype_id, business_id).await?
                        != expected_current
                    {
                        tx.rollback().await?;
                        return Ok(NodePersistOutcome::Conflict {
                            reason: "current-run pointer changed during start admission".into(),
                        });
                    }
                    let expected_run_id = expected_current
                        .as_ref()
                        .map(|current| Self::parse_uuid("expected current run_id", &current.run_id))
                        .transpose()?;

                    // Phase 1 — node fences (all-or-nothing), identical to `persist_dirty`.
                    let stored_parts = match Self::check_fences(&mut tx, ids, &batch).await? {
                        Ok(stored_parts) => stored_parts,
                        Err(reason) => {
                            tx.rollback().await?;
                            return Ok(NodePersistOutcome::Conflict { reason });
                        }
                    };

                    // Phase 2 — upsert the node batch.
                    Self::write_nodes(&mut tx, ids, &batch, &stored_parts).await?;

                    // The run that loses the pointer keeps a row of its own while it has
                    // work. If it closes at the same time, the row is one too many, which
                    // the next scan removes.
                    if let Some(pointer) = &expected_current {
                        Self::keep_replaced(&mut tx, ids, archetype_id, pointer).await?;
                    }

                    // Phase 3 — conditionally advance the pointer in the SAME transaction (the
                    // analog of v1.31.0's current_executions write inside the entity-create tx),
                    // so the run's root node and its current-run pointer never tear. Archetype
                    // is part of the key upstream too (schema/postgresql/v12/temporal/versioned/
                    // v1.19/current_chasm_executions.sql @ v1.31.0). A NULL expected run permits
                    // insertion only; a superseding start must replace the exact observed run
                    // and epoch. A miss rolls back node writes, while DSQL OCC rejects a pair
                    // of concurrent writes even if both transactions saw the expected value.
                    let current_run_id = Self::parse_uuid("current run_id", &current.run_id)?;
                    let pointer = sqlx::query(
                        "INSERT INTO chasm_current_execution
                   (namespace_id, business_id, run_id, request_id, status,
                    failover_version, transition_count, archetype_id, updated_at)
                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, now())
                 ON CONFLICT (namespace_id, archetype_id, business_id) DO UPDATE SET
                    run_id = EXCLUDED.run_id,
                    request_id = EXCLUDED.request_id,
                    status = EXCLUDED.status,
                    failover_version = EXCLUDED.failover_version,
                    transition_count = EXCLUDED.transition_count,
                    updated_at = EXCLUDED.updated_at
                 WHERE chasm_current_execution.run_id = $9
                   AND chasm_current_execution.failover_version = $10
                   AND chasm_current_execution.transition_count = $11",
                    )
                    .bind(namespace_id)
                    .bind(business_id)
                    .bind(current_run_id)
                    .bind(current.request_id.as_str())
                    .bind(Self::encode_status(current.status))
                    .bind(current.vt_epoch.namespace_failover_version)
                    .bind(current.vt_epoch.transition_count)
                    .bind(i64::from(archetype_id))
                    .bind(expected_run_id)
                    .bind(
                        expected_current
                            .as_ref()
                            .map(|current| current.vt_epoch.namespace_failover_version),
                    )
                    .bind(
                        expected_current
                            .as_ref()
                            .map(|current| current.vt_epoch.transition_count),
                    )
                    .execute(&mut *tx)
                    .await?;
                    if pointer.rows_affected() == 0 {
                        tx.rollback().await?;
                        return Ok(NodePersistOutcome::Conflict {
                            reason: "current-run pointer changed during start admission".into(),
                        });
                    }
                    tx.commit().await?;
                    Ok(NodePersistOutcome::Applied)
                })
                .await;
                conflict_of(result, |reason| NodePersistOutcome::Conflict { reason })
            },
        )
        .await
    }

    async fn current_run(
        &self,
        namespace_id: &str,
        archetype_id: u32,
        business_id: &str,
    ) -> Result<Option<CurrentRun>> {
        in_operation(
            tracing::debug_span!("dsql.chasm_node.current_run"),
            async move {
                let namespace_uuid = Self::parse_uuid("namespace_id", namespace_id)?;
                repeat_read!(self.director, |permit| {
                    Self::read_current(
                        permit.connection()?,
                        namespace_uuid,
                        archetype_id,
                        business_id,
                    )
                    .await
                })
            },
        )
        .await
    }

    async fn scan_current_executions(
        &self,
        status: LifecycleState,
        after: Option<CurrentExecutionCursor>,
        limit: usize,
    ) -> Result<Vec<CurrentExecution>> {
        in_operation(
            tracing::debug_span!("dsql.chasm_node.scan_current_executions"),
            async move {
                if limit == 0 {
                    return Ok(Vec::new());
                }
                let namespace = after
                    .as_ref()
                    .map(|key| Self::parse_uuid("cursor namespace_id", &key.namespace_id))
                    .transpose()?;
                let mut permit = self.director.acquire(DbClass::Read).await?;
                let rows = sqlx::query(
                    "SELECT namespace_id, archetype_id, business_id, run_id, request_id,
                        status, failover_version, transition_count
                 FROM chasm_current_execution
                 WHERE status = $1 AND ($2::uuid IS NULL OR
                     (namespace_id, archetype_id, business_id) > ($2, $3, $4))
                 ORDER BY namespace_id, archetype_id, business_id LIMIT $5",
                )
                .bind(Self::encode_status(status))
                .bind(namespace)
                .bind(after.as_ref().map(|key| i64::from(key.archetype_id)))
                .bind(after.as_ref().map(|key| key.business_id.as_str()))
                .bind(i64::try_from(limit)?)
                .fetch_all(permit.connection()?)
                .await?;
                rows.iter()
                    .map(|row| {
                        let current = Self::current_from_row(row)?;
                        let namespace: Uuid = row.try_get("namespace_id")?;
                        let business_id: String = row.try_get("business_id")?;
                        let archetype: i64 = row.try_get("archetype_id")?;
                        let place = CurrentExecutionCursor {
                            namespace_id: namespace.to_string(),
                            archetype_id: u32::try_from(archetype)?,
                            business_id,
                        };
                        Ok(CurrentExecution::from_row(place, current))
                    })
                    .collect()
            },
        )
        .await
    }

    async fn forget_replaced_execution(&self, key: &ExecutionKey, archetype_id: u32) -> Result<()> {
        in_operation(
            tracing::debug_span!("dsql.chasm_node.forget_replaced_execution"),
            async move {
                let (namespace_id, _, run_id) = Self::key_parts(key)?;
                retry_on_conflict(|| async {
                    let mut permit = self.director.acquire(DbClass::Commit).await?;
                    sqlx::query(
                        "DELETE FROM chasm_current_execution
                 WHERE namespace_id = $1 AND archetype_id = $2 AND business_id = $3",
                    )
                    .bind(REPLACED_RUNS_NAMESPACE)
                    .bind(i64::from(archetype_id))
                    .bind(replaced_place(
                        &namespace_id.to_string(),
                        &run_id.to_string(),
                    ))
                    .execute(permit.connection()?)
                    .await?;
                    Ok(())
                })
                .await
            },
        )
        .await
    }

    async fn distinct_archetypes(&self) -> Result<Vec<(u32, u64)>> {
        in_operation(
            tracing::debug_span!("dsql.chasm_node.distinct_archetypes"),
            async move {
                let mut permit = self.director.acquire(DbClass::Read).await?;
                let rows = sqlx::query(
                    "SELECT archetype_id, COUNT(*) AS count FROM chasm_current_execution
                 GROUP BY archetype_id ORDER BY archetype_id",
                )
                .fetch_all(permit.connection()?)
                .await?;
                rows.iter()
                    .map(|row| {
                        let archetype: i64 = row.try_get("archetype_id")?;
                        let count: i64 = row.try_get("count")?;
                        Ok((u32::try_from(archetype)?, u64::try_from(count)?))
                    })
                    .collect()
            },
        )
        .await
    }

    async fn load_execution(&self, key: &ExecutionKey) -> Result<Vec<(Vec<u8>, ChasmNode)>> {
        in_operation(
            tracing::debug_span!("dsql.chasm_node.load_execution"),
            async move { self.load_nodes(key, Nodes::All, DbClass::Read).await },
        )
        .await
    }

    async fn load_subtree(
        &self,
        key: &ExecutionKey,
        encoded_prefix: &[u8],
    ) -> Result<Vec<(Vec<u8>, ChasmNode)>> {
        in_operation(
            tracing::debug_span!("dsql.chasm_node.load_subtree"),
            async move {
                let end = tokeira_chasm::path::subtree_range_end(encoded_prefix);
                let encoded_prefix = Self::path_key(encoded_prefix)?;
                let encoded_end = Self::path_key(&end)?;
                self.load_nodes(
                    key,
                    Nodes::Range(encoded_prefix, encoded_end),
                    DbClass::Read,
                )
                .await
            },
        )
        .await
    }

    async fn delete_execution(
        &self,
        key: &ExecutionKey,
        root: Option<VersionedTransition>,
    ) -> Result<NodePersistOutcome> {
        in_operation(
            tracing::debug_span!("dsql.chasm_node.delete_execution"),
            async move {
                let (namespace_id, business_id, run_id) = Self::key_parts(key)?;
                // Each try reads the root again. A transition that commits after a try's
                // snapshot rewrites the root, which the deletion removes, so the later of
                // the two commits fails, and the next try sees that the root has moved.
                retry_on_conflict(|| async {
                    let mut permit = self.director.acquire(DbClass::Commit).await?;
                    let mut tx = permit.begin().await?;
                    if root.is_some() {
                        let stored: Option<(i64, i64)> = sqlx::query_as(
                            "SELECT failover_version, transition_count
                     FROM chasm_node
                     WHERE namespace_id = $1 AND business_id = $2 AND run_id = $3
                       AND encoded_path = ''",
                        )
                        .bind(namespace_id)
                        .bind(business_id)
                        .bind(run_id)
                        .fetch_optional(&mut *tx)
                        .await?;
                        let stored = stored
                            .map(|(failover, count)| VersionedTransition::new(failover, count));
                        if stored != root {
                            tx.rollback().await?;
                            return Ok(crate::chasm::root_moved(root, stored));
                        }
                    }
                    // The row that a replaced run has instead of the pointer. The root names
                    // its archetype, so this comes before the nodes.
                    sqlx::query(
                        "DELETE FROM chasm_current_execution
                 WHERE namespace_id = $4 AND business_id = $5
                   AND archetype_id = (
                       SELECT archetype_id FROM chasm_node
                       WHERE namespace_id = $1 AND business_id = $2 AND run_id = $3
                         AND encoded_path = '')",
                    )
                    .bind(namespace_id)
                    .bind(business_id)
                    .bind(run_id)
                    .bind(REPLACED_RUNS_NAMESPACE)
                    .bind(replaced_place(
                        &namespace_id.to_string(),
                        &run_id.to_string(),
                    ))
                    .execute(&mut *tx)
                    .await?;
                    sqlx::query(
                        "DELETE FROM chasm_node
                 WHERE namespace_id = $1 AND business_id = $2 AND run_id = $3",
                    )
                    .bind(namespace_id)
                    .bind(business_id)
                    .bind(run_id)
                    .execute(&mut *tx)
                    .await?;
                    // The nodes' parts go in the same transaction, so no reader sees a node
                    // without its parts, and none outlives its node.
                    sqlx::query(
                        "DELETE FROM chasm_node_part
                 WHERE namespace_id = $1 AND business_id = $2 AND run_id = $3",
                    )
                    .bind(namespace_id)
                    .bind(business_id)
                    .bind(run_id)
                    .execute(&mut *tx)
                    .await?;
                    // Clear the current-run pointer iff it still points at the deleted run
                    // (read-your-write; a superseded run leaves a newer pointer intact).
                    sqlx::query(
                        "DELETE FROM chasm_current_execution
                 WHERE namespace_id = $1 AND business_id = $2 AND run_id = $3",
                    )
                    .bind(namespace_id)
                    .bind(business_id)
                    .bind(run_id)
                    .execute(&mut *tx)
                    .await?;
                    tx.commit().await?;
                    Ok(NodePersistOutcome::Applied)
                })
                .await
            },
        )
        .await
    }

    async fn scan_executions(&self) -> Result<Vec<(ExecutionKey, ChasmNode)>> {
        in_operation(
            tracing::debug_span!("dsql.chasm_node.scan_executions"),
            async move {
                let mut permit = self.director.acquire(DbClass::Read).await?;
                let connection = permit.connection()?;
                // Every execution's root component node (encoded_path = ROOT_PATH, b""),
                // ordered deterministically for the repair scanner (Req 10.11; AGENTS
                // determinism). The root is the empty text key.
                let rows = sqlx::query(
                    "SELECT namespace_id, business_id, run_id, metadata, data, data_parts
                 FROM chasm_node
                 WHERE encoded_path = $1
                 ORDER BY namespace_id ASC, business_id ASC, run_id ASC",
                )
                .bind("")
                .fetch_all(&mut *connection)
                .await?;
                let mut roots = Vec::with_capacity(rows.len());
                for row in &rows {
                    let namespace_id: Uuid = row.try_get("namespace_id")?;
                    let business_id: String = row.try_get("business_id")?;
                    let run_id: Uuid = row.try_get("run_id")?;
                    let root = if row.try_get::<Option<i32>, _>("data_parts")?.is_none() {
                        let metadata_blob: Vec<u8> = row.try_get("metadata")?;
                        Some(ChasmNode {
                            metadata: codec::decode(&metadata_blob)?,
                            data: row.try_get("data")?,
                        })
                    } else {
                        // A root stored in parts is read again with its parts, in a
                        // snapshot of its own; each execution's root is independent of
                        // the others'. An execution deleted since the scan's read is left
                        // out, as if the scan had come a moment later.
                        Self::read_nodes_in_snapshot(
                            &mut permit,
                            (namespace_id, &business_id, run_id),
                            Nodes::At(""),
                        )
                        .await?
                        .pop()
                        .map(|(_, root)| root)
                    };
                    if let Some(root) = root {
                        let key = ExecutionKey::new(
                            namespace_id.to_string(),
                            business_id,
                            run_id.to_string(),
                        );
                        roots.push((key, root));
                    }
                }
                Ok(roots)
            },
        )
        .await
    }

    async fn namespace_executions(
        &self,
        namespace_id: &str,
        after: Option<&ExecutionKey>,
        limit: usize,
    ) -> Result<Vec<ExecutionKey>> {
        in_operation(
            tracing::debug_span!("dsql.chasm_node.namespace_executions"),
            async move {
                let namespace = Self::parse_uuid("namespace_id", namespace_id)?;
                let after = after
                    .map(|key| {
                        let run_id = Self::parse_uuid("cursor run_id", &key.run_id)?;
                        anyhow::Ok((key.business_id.as_str(), run_id))
                    })
                    .transpose()?;
                let limit = i64::try_from(limit)?;
                // The primary key's order, so a page begins where the one before ended,
                // and none reads another namespace. The root is the empty path. Two
                // texts, because one plan for both could only filter by the cursor, and
                // each page would then read from the start of the namespace.
                let page = match after {
                    None => sqlx::query_as(
                        "SELECT business_id, run_id FROM chasm_node
                 WHERE namespace_id = $1 AND encoded_path = ''
                 ORDER BY business_id, run_id LIMIT $2",
                    )
                    .bind(namespace)
                    .bind(limit),
                    Some((business_id, run_id)) => sqlx::query_as(
                        "SELECT business_id, run_id FROM chasm_node
                 WHERE namespace_id = $1 AND encoded_path = ''
                   AND (business_id, run_id) > ($2, $3)
                 ORDER BY business_id, run_id LIMIT $4",
                    )
                    .bind(namespace)
                    .bind(business_id)
                    .bind(run_id)
                    .bind(limit),
                };
                let mut permit = self.director.acquire(DbClass::Read).await?;
                let rows: Vec<(String, Uuid)> = page.fetch_all(permit.connection()?).await?;
                Ok(rows
                    .into_iter()
                    .map(|(business_id, run_id)| {
                        ExecutionKey::new(namespace_id, business_id, run_id.to_string())
                    })
                    .collect())
            },
        )
        .await
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use crate::chasm::pointer_tests;
    use async_trait::async_trait;
    use proptest::{prelude::*, test_runner::TestRunner};
    use sqlx::{ConnectOptions, Postgres, QueryBuilder};
    use time::Duration;
    use tokeira_chasm::{
        LifecycleState, NodeMetadata, NodeTree, RetainAllValidator,
        path::{self, PathSegment},
    };

    use crate::{
        ChasmNodeRepository, DbClass, ExpectedVersion, NodePersistOutcome, NodeWrite,
        dsql::{DsqlConnectionAcquirer, DsqlPermit, DsqlPoolConfig, DsqlStore, ReservoirConfig},
    };
    use tokeira_chasm::{ChasmNode, ExecutionKey, VersionedTransition};

    fn test_pool_config() -> DsqlPoolConfig {
        DsqlPoolConfig {
            reservoir: ReservoirConfig {
                base_lifetime: Duration::minutes(5),
                guard_window: Duration::seconds(45),
                scan_interval: Duration::seconds(60),
            },
            ..DsqlPoolConfig::default()
        }
    }

    async fn ensure_chasm_node_table(database_url: &str) -> anyhow::Result<()> {
        let pool = sqlx::PgPool::connect(database_url).await?;
        for sql in [
            include_str!("../../migrations/V049__chasm_node.sql"),
            include_str!("../../migrations/V056__chasm_current_run.sql"),
            include_str!("../../migrations/V069__chasm_current_execution.sql"),
            include_str!("../../migrations/V071__chasm_backfill_marker.sql"),
            include_str!("../../migrations/V092__chasm_node_part.sql"),
            include_str!("../../migrations/V093__chasm_node_data_parts.sql"),
        ] {
            sqlx::query(sql).execute(&pool).await?;
        }
        pool.close().await;
        Ok(())
    }

    async fn dsql_store_from_env() -> anyhow::Result<Option<DsqlStore>> {
        let Ok(database_url) = std::env::var("TOKEIRA_DSQL_TEST_DATABASE_URL") else {
            return Ok(None);
        };
        ensure_chasm_node_table(&database_url).await?;
        DsqlStore::from_database_url_for_tests(database_url, test_pool_config())
            .await
            .map(Some)
    }

    fn key() -> ExecutionKey {
        ExecutionKey::new(
            uuid::Uuid::new_v4().to_string(),
            "wf-1",
            uuid::Uuid::new_v4().to_string(),
        )
    }

    fn vt(failover: i64, count: i64) -> VersionedTransition {
        VersionedTransition::new(failover, count)
    }

    #[test]
    fn dsql_path_key_preserves_canonical_utf8_bytes() {
        let encoded = path::encode(&[
            PathSegment::field("α"),
            PathSegment::collection("escaped$#\\"),
        ])
        .expect("path encodes");
        let key =
            super::DsqlChasmNodeRepository::path_key(&encoded).expect("encoded path is UTF-8");

        assert_eq!(key.as_bytes(), encoded);
    }

    #[test]
    fn dsql_path_key_rejects_non_utf8_bytes() {
        assert!(super::DsqlChasmNodeRepository::path_key(&[0xff]).is_err());
    }

    #[tokio::test]
    async fn dsql_concurrent_starts_fence_pointer_and_roll_back_losing_nodes() -> anyhow::Result<()>
    {
        let Some(store) = dsql_store_from_env().await? else {
            return Ok(());
        };
        pointer_tests::exercise_pointer_fence(
            &store.chasm_node_repository(),
            &uuid::Uuid::new_v4().to_string(),
        )
        .await
    }

    /// Has no connection to give, and keeps the classes it was asked for.
    #[derive(Debug, Default)]
    struct Asked(std::sync::Mutex<Vec<DbClass>>);

    #[async_trait]
    impl DsqlConnectionAcquirer for Asked {
        async fn acquire(&self, class: DbClass) -> anyhow::Result<DsqlPermit> {
            self.0.lock().unwrap().push(class);
            anyhow::bail!("no database")
        }
    }

    #[tokio::test]
    async fn a_root_is_read_in_the_callers_class() {
        let asked = Arc::new(Asked::default());
        let repo = super::DsqlChasmNodeRepository::new_with_acquirer(asked.clone(), Arc::default());
        assert!(repo.load_root(&key(), DbClass::Projection).await.is_err());
        assert!(repo.load_execution(&key()).await.is_err());
        assert_eq!(
            *asked.0.lock().unwrap(),
            [DbClass::Projection, DbClass::Read]
        );
    }

    #[tokio::test]
    async fn dsql_chasm_node_store_round_trips_and_fences() -> anyhow::Result<()> {
        let Some(store) = dsql_store_from_env().await? else {
            return Ok(());
        };
        let repo = store.chasm_node_repository();
        let key = key();

        // First commit: create the root via the pure tree, then persist.
        let mut tree = NodeTree::new();
        tree.create_node(
            b"".to_vec(),
            7,
            Some(LifecycleState::Running),
            Some(vec![1]),
        )
        .expect("create");
        let result = tree
            .close_transaction(vt(1, 1), &RetainAllValidator)
            .expect("close");
        let batch: Vec<NodeWrite> = result
            .dirty_nodes
            .into_iter()
            .map(|(encoded_path, node)| NodeWrite {
                encoded_path,
                node,
                expected: ExpectedVersion::Absent,
            })
            .collect();
        assert_eq!(
            repo.persist_new_execution(
                &key,
                7,
                batch,
                pointer_tests::current(key.run_id.clone(), "create", LifecycleState::Running),
                None,
            )
            .await?,
            NodePersistOutcome::Applied
        );

        let loaded = repo.load_execution(&key).await?;
        assert_eq!(loaded.len(), 1);
        assert_eq!(loaded[0].1.metadata.versioned_transition, vt(1, 1));
        assert_eq!(loaded[0].1.data, Some(vec![1]));

        // Stale CAS update is rejected with no write.
        let stale = vec![NodeWrite {
            encoded_path: b"".to_vec(),
            node: ChasmNode {
                metadata: NodeMetadata::new(7, Some(LifecycleState::Running), vt(1, 2)),
                data: Some(vec![9]),
            },
            expected: ExpectedVersion::Vt(vt(9, 9)),
        }];
        assert!(matches!(
            repo.persist_dirty(&key, stale).await?,
            NodePersistOutcome::Conflict { .. }
        ));
        assert_eq!(repo.load_execution(&key).await?[0].1.data, Some(vec![1]));

        assert_eq!(
            repo.current_run(&key.namespace_id, 7, &key.business_id)
                .await?
                .unwrap()
                .run_id,
            key.run_id
        );
        assert!(matches!(
            repo.persist_new_execution(
                &key,
                7,
                vec![pointer_tests::root(7, LifecycleState::Completed, 1)],
                pointer_tests::current(
                    uuid::Uuid::new_v4().to_string(),
                    "conflict",
                    LifecycleState::Completed
                ),
                repo.current_run(&key.namespace_id, 7, &key.business_id)
                    .await?,
            )
            .await?,
            NodePersistOutcome::Conflict { .. }
        ));
        assert_eq!(
            repo.current_run(&key.namespace_id, 7, &key.business_id)
                .await?
                .unwrap()
                .request_id,
            "create"
        );
        repo.delete_execution(&key, None).await?;
        assert!(repo.load_execution(&key).await?.is_empty());
        assert!(
            repo.current_run(&key.namespace_id, 7, &key.business_id)
                .await?
                .is_none()
        );
        pointer_tests::a_deletion_is_fenced_on_the_root(&repo, &key.namespace_id).await?;
        pointer_tests::a_replaced_run_stays_in_the_scan(&repo, &key.namespace_id).await?;
        pointer_tests::a_namespace_lists_its_executions_page_by_page(&repo, &key.namespace_id)
            .await?;

        store.shutdown().await?;
        Ok(())
    }

    #[test]
    fn pointer_migrations_pass_ddl_validator() {
        for (name, sql) in [
            (
                "V069",
                include_str!("../../migrations/V069__chasm_current_execution.sql"),
            ),
            (
                "V070",
                include_str!("../../migrations/V070__idx_chasm_current_execution_status.sql"),
            ),
            (
                "V071",
                include_str!("../../migrations/V071__chasm_backfill_marker.sql"),
            ),
        ] {
            assert!(
                crate::dsql::validation::DdlValidator::validate(sql, name).is_empty(),
                "{name}"
            );
            assert_eq!(sql.matches(';').count(), 1, "one statement per migration");
        }
    }

    // Feature: chasm-extension-archetypes, Property 8: archetype-scoped business ids
    // The same independent-pointer model must hold even when the old table has pointers.
    #[test]
    fn dsql_archetype_scoped_business_ids() -> anyhow::Result<()> {
        let Ok(database_url) = std::env::var("TOKEIRA_DSQL_TEST_DATABASE_URL") else {
            return Ok(());
        };
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        // The completion marker is global to a schema. Give this property its own
        // schema so fixture resets never alter another test's or an operator's marker.
        // All dynamic DDL below uses only this UUID-derived identifier and literal
        // table names; neither can contain SQL syntax or user input.
        let schema = format!("chasm_pbt_{}", uuid::Uuid::new_v4().simple());
        let (admin, pool, store) = runtime.block_on(async {
            let admin = sqlx::PgPool::connect(&database_url).await?;
            // SQL safety: schema consists only of a fixed prefix and UUID hex.
            QueryBuilder::<Postgres>::new("CREATE SCHEMA ")
                .push(&schema)
                .build()
                .execute(&admin)
                .await?;
            let options = database_url
                .parse::<sqlx::postgres::PgConnectOptions>()?
                .options([("search_path", schema.as_str())]);
            // SQLx's lossy URL conversion omits startup options. Restore the
            // search path explicitly before the director opens its connections.
            let mut url = options.to_url_lossy();
            url.query_pairs_mut()
                .append_pair("options", &format!("-c search_path={schema}"));
            let pool = sqlx::PgPool::connect_with(options).await?;
            for sql in [
                include_str!("../../migrations/V049__chasm_node.sql"),
                include_str!("../../migrations/V056__chasm_current_run.sql"),
                include_str!("../../migrations/V069__chasm_current_execution.sql"),
                include_str!("../../migrations/V071__chasm_backfill_marker.sql"),
                include_str!("../../migrations/V092__chasm_node_part.sql"),
                include_str!("../../migrations/V093__chasm_node_data_parts.sql"),
            ] {
                sqlx::query(sql).execute(&pool).await?;
            }
            let store =
                DsqlStore::from_database_url_for_tests(url.to_string(), test_pool_config()).await?;
            Ok::<_, anyhow::Error>((admin, pool, store))
        })?;
        let repo = store.chasm_node_repository();
        runtime.block_on(async {
            let mut permit = repo.director.acquire(crate::DbClass::Read).await?;
            let actual: String = sqlx::query_scalar("SELECT current_schema()")
                .fetch_one(permit.connection()?)
                .await?;
            anyhow::ensure!(actual == schema, "property test schema isolation failed");
            Ok::<_, anyhow::Error>(())
        })?;
        let result = TestRunner::new(ProptestConfig::with_cases(100)).run(
            &pointer_tests::dsql_scenarios(), |scenario| {
                runtime.block_on(async {
                    for sql in ["DELETE FROM chasm_current_execution", "DELETE FROM chasm_current_run",
                        "DELETE FROM chasm_node", "DELETE FROM chasm_node_part",
                        "DELETE FROM chasm_backfill_marker"] {
                        sqlx::query(sql).execute(&pool).await?;
                    }
                    let namespace = uuid::Uuid::new_v4().to_string();
                    for (key, pointer) in pointer_tests::legacy_rows(&scenario, &namespace) {
                        repo.persist_dirty(&key, vec![pointer_tests::root(scenario.archetypes[0], pointer.status, 1)]).await?;
                        sqlx::query("INSERT INTO chasm_current_run
                            (namespace_id, business_id, run_id, request_id, status, failover_version, transition_count)
                            VALUES ($1, $2, $3, $4, $5, $6, $7)")
                            .bind(uuid::Uuid::parse_str(&key.namespace_id)?)
                            .bind(&key.business_id)
                            .bind(uuid::Uuid::parse_str(&pointer.run_id)?)
                            .bind(&pointer.request_id)
                            .bind(super::DsqlChasmNodeRepository::encode_status(pointer.status))
                            .bind(pointer.vt_epoch.namespace_failover_version)
                            .bind(pointer.vt_epoch.transition_count)
                            .execute(&pool).await?;
                        assert_eq!(repo.current_run(&namespace, scenario.archetypes[0], &key.business_id).await?, None);
                    }
                    pointer_tests::exercise(&repo, &scenario, &namespace).await
                }).map_err(|error| TestCaseError::fail(error.to_string()))
            },
        );
        drop(repo);
        runtime.block_on(async {
            store.shutdown().await?;
            for table in [
                "chasm_current_execution",
                "chasm_current_run",
                "chasm_node",
                "chasm_node_part",
                "chasm_backfill_marker",
            ] {
                // SQL safety: UUID-derived schema and allowlisted table literal.
                QueryBuilder::<Postgres>::new("DROP TABLE ")
                    .push(&schema)
                    .push(".")
                    .push(table)
                    .build()
                    .execute(&admin)
                    .await?;
            }
            pool.close().await;
            // SQL safety: this is the same UUID-derived schema created above.
            QueryBuilder::<Postgres>::new("DROP SCHEMA ")
                .push(&schema)
                .build()
                .execute(&admin)
                .await?;
            admin.close().await;
            Ok::<_, anyhow::Error>(())
        })?;
        result.map_err(|error| anyhow::anyhow!("{error}"))
    }

    // Feature: on-conflict-row-counts, Property 7: A CHASM execution commits only with its pointer
    #[test]
    fn dsql_a_chasm_execution_commits_only_with_its_pointer() -> anyhow::Result<()> {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        let Some(store) = runtime.block_on(dsql_store_from_env())? else {
            return Ok(());
        };
        let repo = store.chasm_node_repository();
        // What the persist expects of the pointer: 0, none, with none stored;
        // 1, none, with one stored; 2, the stored pointer; 3, the stored run at
        // another version; 4, another run; 5, a run, with none stored.
        for case in 0u8..6 {
            runtime
                .block_on(pointer_case(&repo, case))
                .map_err(|error| anyhow::anyhow!("case {case}: {error:#}"))?;
        }
        runtime.block_on(store.shutdown())
    }

    async fn pointer_case(repo: &super::DsqlChasmNodeRepository, case: u8) -> anyhow::Result<()> {
        let namespace = uuid::Uuid::new_v4().to_string();
        let pointer = |key: &ExecutionKey| {
            pointer_tests::current(key.run_id.clone(), "request", LifecycleState::Running)
        };
        let first = ExecutionKey::new(&namespace, "pointer", uuid::Uuid::new_v4().to_string());
        let stored = (!matches!(case, 0 | 5)).then(|| pointer(&first));
        if let Some(stored) = &stored {
            let created = repo
                .persist_new_execution(
                    &first,
                    7,
                    vec![pointer_tests::root(7, LifecycleState::Running, 1)],
                    stored.clone(),
                    None,
                )
                .await?;
            anyhow::ensure!(
                created == NodePersistOutcome::Applied,
                "fixture: {created:?}"
            );
        }
        let second = ExecutionKey::new(&namespace, "pointer", uuid::Uuid::new_v4().to_string());
        let expected_current = match case {
            0 | 1 => None,
            2 => stored.clone(),
            3 => stored.clone().map(|mut stale| {
                stale.vt_epoch.transition_count += 1;
                stale
            }),
            _ => Some(pointer(&ExecutionKey::new(
                &namespace,
                "pointer",
                uuid::Uuid::new_v4().to_string(),
            ))),
        };
        let outcome = repo
            .persist_new_execution(
                &second,
                7,
                vec![pointer_tests::root(7, LifecycleState::Running, 1)],
                pointer(&second),
                expected_current,
            )
            .await?;
        let current = repo.current_run(&namespace, 7, "pointer").await?;
        let nodes = repo.load_execution(&second).await?.len();
        for key in [&second, &first] {
            repo.delete_execution(key, None).await?;
        }
        if matches!(case, 0 | 2) {
            anyhow::ensure!(
                outcome == NodePersistOutcome::Applied
                    && current == Some(pointer(&second))
                    && nodes == 1,
                "answered {outcome:?}, pointer {current:?}, {nodes} nodes; expected the commit"
            );
        } else {
            anyhow::ensure!(
                matches!(outcome, NodePersistOutcome::Conflict { .. })
                    && current == stored
                    && nodes == 0,
                "answered {outcome:?}, pointer {current:?}, {nodes} nodes; expected a conflict"
            );
        }
        Ok(())
    }
}
