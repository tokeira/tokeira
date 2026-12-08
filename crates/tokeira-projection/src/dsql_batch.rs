//! Shared-transaction applies: many runs' small images in one DSQL transaction
//! (`ProjectionSink::apply_many`).
//!
//! An image applied alone (`apply_row`) takes its own transaction of about seven
//! statements, plus a registry lookup per search attribute. A writer with many small
//! images, such as the fast path's visibility writer a pass at a time, spends that
//! transaction mostly on round trips, so the projection's few connections cap its
//! rate. Here the images of one rollup stripe share transactions instead: one read of
//! their stored rows and older attribute rows, one statement per table for their
//! writes, and their rollup deltas summed into one write per counter row.
//!
//! **Each image is admitted exactly as it is alone.** It is written only when its
//! `(authority_epoch, source_transition_seq)` is strictly newer than the stored row's,
//! read in the same transaction as the writes, and the row's write carries the same
//! guard (`execution_row_newer!`). Its cells and values go in at its version, and the
//! rows below that version are deleted in the same transaction. So the stored rows,
//! cells, values and counters end as one-at-a-time applies would leave them, and list,
//! count and scan answer the same.
//!
//! **Only small images share.** An image whose memo needs overflow parts, now or in
//! its stored row, a tombstone, an image whose rows need the staged apply, and a
//! second image of a run already in the call all go through `apply`, unchanged. A
//! transaction takes images until the next would pass [`TRANSACTION_ROW_BUDGET`]; the
//! rest wait for the next transaction.
//!
//! **No two shared transactions write one counter row.** Counter rows are striped by
//! run (`stripe_for`). The images of a stripe share transactions only while holding
//! that stripe's lock, the lock `apply_row` takes, so this process never sends two
//! concurrent writes to one counter row.

use std::{
    collections::{BTreeMap, BTreeSet, HashMap, HashSet, btree_map::Entry},
    time::Instant,
};

use anyhow::{Result, anyhow, bail};
use sqlx::{PgConnection, Postgres, QueryBuilder, Row};
use tokeira_storage::{
    ConnectionDirector, DbClass, ProjectionRecord,
    dsql::{codec, value_parts},
    metrics as storage_metrics,
};
use tokeira_types::{ArchetypeId, VisibilityLifecycleState};
use tracing::warn;
use uuid::Uuid;

use super::{
    DsqlVisibilityStore,
    attributes::{
        ATTR_CELL_TABLE, ATTR_VALUE_TABLE, ApplyPlan, ApplyRows, CELL_COLUMNS, ImageAttributes,
        ROWS_PER_STATEMENT, TRANSACTION_ROW_BUDGET, Version,
    },
    row_to_attr_descriptor, row_to_execution,
};
use crate::{
    ApplyOutcome, ProjectionSink, metrics as projection_metrics,
    rollup::{compute_rollup_deltas, stripe_for},
    types::{
        AttrDescriptor, ExecutionRow, RollupDelta, normalize_search_attr_value,
        visibility_version_is_newer,
    },
};

/// Runs one shared transaction reads. More than fit the row budget are read only to be
/// read again by the next transaction, so this stays near what a budget holds of
/// small images.
const READ_WINDOW: usize = 256;

/// Row-value groups one delete statement names.
const GROUPS_PER_DELETE: usize = 128;

/// The stored rows of a page of runs in one namespace and archetype.
pub(super) const READ_ROWS_OF_RUNS: &str =
    execution_row_select!("namespace_id = $1 AND archetype_id = $2 AND run_key = ANY($3)");

/// The versions of a page of runs' cells (kind 0) and values (kind 1), with each
/// version's row count. Both tables lead their keys with `(namespace_id, run_key)`.
pub(super) const VERSIONS_OF_RUNS: &str = "\
    SELECT 0 AS kind, run_key, authority_epoch, source_transition_seq, COUNT(*) AS n \
    FROM execution_visibility_attr_cell WHERE namespace_id = $1 AND run_key = ANY($2) \
    GROUP BY run_key, authority_epoch, source_transition_seq \
    UNION ALL \
    SELECT 1 AS kind, run_key, authority_epoch, source_transition_seq, COUNT(*) AS n \
    FROM execution_visibility_attr_value WHERE namespace_id = $1 AND run_key = ANY($2) \
    GROUP BY run_key, authority_epoch, source_transition_seq";

/// A namespace's registered attributes among some names, by its name index.
pub(super) const REGISTRY_OF_NAMES: &str = "SELECT attr_name, attr_id, attr_type \
    FROM sa_registry WHERE namespace_id = $1 AND attr_name = ANY($2)";

/// Registered search attributes by namespace, then name.
type Registry = HashMap<Uuid, HashMap<String, AttrDescriptor>>;

/// A small image, built and ready to share a transaction.
struct Prepared {
    /// Its record's position in the caller's slice.
    index: usize,
    partition_id: u32,
    row: ExecutionRow,
    /// The encoded memo, small enough to be stored whole.
    memo: Vec<u8>,
    image: ImageAttributes,
    version: Version,
}

impl Prepared {
    fn key(&self) -> (Uuid, Uuid) {
        (self.row.namespace_id.0, self.row.run_key.0)
    }
}

/// One version of a run's stored cells or values, and how many rows it holds.
#[derive(Clone, Copy)]
struct StoredVersion {
    cells: bool,
    version: Version,
    rows: usize,
}

/// What one shared transaction decided about the front of the pending images. Every
/// position is below `taken`; the images from `taken` on wait for the next transaction.
#[derive(Default)]
struct Shared {
    decided: Vec<(usize, ApplyOutcome)>,
    /// Images that turned out to need `apply`: a stored memo with overflow parts, or
    /// rows past the budget alone.
    alone: Vec<usize>,
    taken: usize,
}

/// An image the transaction writes.
struct Write<'a> {
    position: usize,
    prepared: &'a Prepared,
    deltas: Vec<RollupDelta>,
    older: Vec<StoredVersion>,
}

impl DsqlVisibilityStore {
    /// `ProjectionSink::apply_many` for DSQL: small images share transactions, stripe
    /// by stripe; everything else goes through `apply`.
    pub(super) async fn apply_shared(
        &self,
        records: &[ProjectionRecord],
    ) -> Vec<Result<ApplyOutcome>> {
        let mut outcomes: Vec<Option<Result<ApplyOutcome>>> =
            records.iter().map(|_| None).collect();
        let mut alone = Vec::new();
        let registry = match self.resolve_attrs(records).await {
            Ok(registry) => Some(registry),
            Err(error) => {
                // Each record's own apply resolves its attributes and reports its own
                // failure.
                warn!(error = %format!("{error:#}"), "shared visibility apply: registry read failed");
                None
            }
        };
        let mut stripes: BTreeMap<i32, Vec<Prepared>> = BTreeMap::new();
        let mut seen = HashSet::new();
        for (index, record) in records.iter().enumerate() {
            let Some(registry) = &registry else {
                alone.push(index);
                continue;
            };
            // A second image of a run applies alone, after the first: the shared write
            // of a run's row may name it once per statement.
            if record.context.lifecycle_state == VisibilityLifecycleState::Deleted
                || !seen.insert((record.context.namespace_id.0, record.run_key.0))
            {
                alone.push(index);
                continue;
            }
            match prepare(index, record, registry) {
                Ok(Some(prepared)) => stripes
                    .entry(stripe_for(record.run_key))
                    .or_default()
                    .push(prepared),
                Ok(None) => alone.push(index),
                Err(error) => outcomes[index] = Some(Err(error)),
            }
        }
        for (stripe, mut pending) in stripes {
            let stripe = usize::try_from(stripe).expect("stripe_for is in 0..ROLLUP_STRIPES");
            let _stripe = self.stripes[stripe].lock().await;
            while !pending.is_empty() {
                let partition_id = pending[0].partition_id;
                match self
                    .retry_apply(partition_id, || self.share_one(&pending))
                    .await
                {
                    Ok(shared) if shared.taken > 0 => {
                        for (position, outcome) in shared.decided {
                            outcomes[pending[position].index] = Some(Ok(outcome));
                        }
                        alone.extend(shared.alone.iter().map(|&position| pending[position].index));
                        pending.drain(..shared.taken);
                    }
                    // A transaction always takes its first image, whose rows fit the
                    // budget alone or send it to `apply`; should one take none, apply
                    // the rest alone rather than loop.
                    Ok(_) => {
                        alone.extend(pending.drain(..).map(|prepared| prepared.index));
                    }
                    Err(error) => {
                        for prepared in pending.drain(..) {
                            outcomes[prepared.index] = Some(Err(anyhow!("{error:#}")));
                        }
                    }
                }
            }
        }
        // Outside every stripe lock: `apply` takes its run's.
        for index in alone {
            let record = &records[index];
            outcomes[index] = Some(self.apply(record, record.partition_id).await);
        }
        outcomes
            .into_iter()
            .map(|outcome| outcome.unwrap_or_else(|| Err(anyhow!("no outcome for the image"))))
            .collect()
    }

    /// Every search attribute the records name, one registry read per namespace.
    async fn resolve_attrs(&self, records: &[ProjectionRecord]) -> Result<Registry> {
        let mut wanted: BTreeMap<Uuid, BTreeSet<&str>> = BTreeMap::new();
        for record in records {
            for name in record.context.search_attributes.0.keys() {
                wanted
                    .entry(record.context.namespace_id.0)
                    .or_default()
                    .insert(name.as_str());
            }
        }
        let mut registry = Registry::new();
        if wanted.is_empty() {
            return Ok(registry);
        }
        let mut permit = self.director.acquire(DbClass::Projection).await?;
        for (namespace_id, names) in wanted {
            let names: Vec<String> = names.into_iter().map(str::to_owned).collect();
            let started = Instant::now();
            let rows = sqlx::query(REGISTRY_OF_NAMES)
                .bind(namespace_id)
                .bind(&names)
                .fetch_all(permit.connection()?)
                .await?;
            storage_metrics::record_dsql_statement_duration(
                "projection_apply",
                "shared_resolve_attrs",
                started.elapsed(),
            );
            let attrs = registry.entry(namespace_id).or_default();
            for row in rows {
                let name: String = row.try_get("attr_name")?;
                attrs.insert(name, row_to_attr_descriptor(row)?);
            }
        }
        Ok(registry)
    }

    /// One shared transaction over the front of `pending`. Safe to repeat: it reads
    /// everything it decides on, and writes nothing that does not commit.
    async fn share_one(&self, pending: &[Prepared]) -> Result<Shared> {
        let window = &pending[..pending.len().min(READ_WINDOW)];
        let mut permit = self.director.acquire(DbClass::Projection).await?;
        let mut tx = permit.begin().await?;
        let started = Instant::now();
        let stored = read_stored(&mut tx, window).await?;
        let versions = read_versions(&mut tx, window).await?;
        storage_metrics::record_dsql_statement_duration(
            "projection_apply",
            "shared_read",
            started.elapsed(),
        );
        let mut shared = Shared::default();
        let mut writes = Vec::new();
        let mut used = 0;
        for (position, prepared) in window.iter().enumerate() {
            let (previous, previous_parts) = match stored.get(&prepared.key()) {
                Some((row, parts)) => (Some(row), *parts),
                None => (None, None),
            };
            if !visibility_version_is_newer(
                previous,
                prepared.row.authority_epoch,
                prepared.row.source_transition_seq,
            ) {
                shared.decided.push((position, ApplyOutcome::Current));
                shared.taken = position + 1;
                continue;
            }
            let older: Vec<StoredVersion> = versions
                .get(&prepared.key())
                .into_iter()
                .flatten()
                .filter(|stored| stored.version < prepared.version)
                .copied()
                .collect();
            let deltas = compute_rollup_deltas(previous, &prepared.row);
            let rows = ApplyRows {
                new_cells: prepared.image.cells.len(),
                new_values: prepared.image.values.len(),
                older_cells: older.iter().filter(|o| o.cells).map(|o| o.rows).sum(),
                older_values: older.iter().filter(|o| !o.cells).map(|o| o.rows).sum(),
                deltas: deltas.len(),
                memo_parts: 0,
            };
            // A stored memo with overflow parts needs its parts replaced, which only
            // `apply` does.
            if previous_parts.is_some() || rows.plan() == ApplyPlan::Staged {
                shared.alone.push(position);
                shared.taken = position + 1;
                continue;
            }
            if used + rows.single_transaction() > TRANSACTION_ROW_BUDGET {
                break;
            }
            used += rows.single_transaction();
            writes.push(Write {
                position,
                prepared,
                deltas,
                older,
            });
            shared.taken = position + 1;
        }
        if writes.is_empty() {
            tx.rollback().await?;
            return Ok(shared);
        }
        let started = Instant::now();
        let applied = upsert_rows(&mut tx, &writes).await?;
        storage_metrics::record_dsql_statement_duration(
            "projection_apply",
            "shared_upsert_execution",
            started.elapsed(),
        );
        // Every write was read as older in this transaction's snapshot, so the guard
        // admits each one. Should it not, write nothing and let `apply` decide them.
        if applied != writes.len() as u64 {
            tx.rollback().await?;
            warn!(
                applied,
                images = writes.len(),
                "shared visibility apply: the guard refused rows read as older; applying them alone"
            );
            shared
                .alone
                .extend(writes.iter().map(|write| write.position));
            return Ok(shared);
        }
        let started = Instant::now();
        insert_cells(&mut tx, &writes).await?;
        insert_values(&mut tx, &writes).await?;
        delete_older(&mut tx, &writes, true).await?;
        delete_older(&mut tx, &writes, false).await?;
        storage_metrics::record_dsql_statement_duration(
            "projection_apply",
            "shared_attrs",
            started.elapsed(),
        );
        let started = Instant::now();
        upsert_rollups(
            &mut tx,
            sum_deltas(writes.iter().flat_map(|write| write.deltas.iter().cloned())),
        )
        .await?;
        storage_metrics::record_dsql_statement_duration(
            "projection_apply",
            "shared_rollup",
            started.elapsed(),
        );
        tx.commit().await?;
        shared.decided.extend(
            writes
                .iter()
                .map(|write| (write.position, ApplyOutcome::Advanced)),
        );
        Ok(shared)
    }
}

/// Build `record`'s row and image as `apply` does, or `None` when its memo needs
/// overflow parts. An unknown or ill-typed attribute fails the record as it fails
/// `apply`.
fn prepare(
    index: usize,
    record: &ProjectionRecord,
    registry: &Registry,
) -> Result<Option<Prepared>> {
    let partition_id = record.partition_id;
    let mut row = ExecutionRow::from_projection_record(record);
    let mut resolved = Vec::new();
    for (name, value) in &record.context.search_attributes.0 {
        let Some(attr) = registry
            .get(&record.context.namespace_id.0)
            .and_then(|attrs| attrs.get(name))
        else {
            projection_metrics::record_sink_error_with_kind(
                partition_id,
                tokeira_observability::ProjectionErrorKindLabel::Sink,
            );
            bail!("unknown search attribute: {name}");
        };
        let normalized = match normalize_search_attr_value(attr.attr_type, value) {
            Ok(normalized) => normalized,
            Err(error) => {
                projection_metrics::record_sink_error_with_kind(
                    partition_id,
                    tokeira_observability::ProjectionErrorKindLabel::Serialization,
                );
                bail!("search attribute {name}: {error}");
            }
        };
        resolved.push((attr.clone(), normalized.clone()));
        row.search_attributes.0.insert(name.clone(), normalized);
        row.search_attr_version += 1;
    }
    let memo = codec::encode(&row.memo)?;
    if value_parts::parts_of(memo.len()) > 1 {
        return Ok(None);
    }
    let image = ImageAttributes::build(&resolved, row.archetype_id != ArchetypeId::WORKFLOW)?;
    let version = Version::of_row(&row);
    Ok(Some(Prepared {
        index,
        partition_id,
        row,
        memo,
        image,
        version,
    }))
}

/// The stored rows of `window`'s runs, with their memo part counts.
async fn read_stored(
    tx: &mut PgConnection,
    window: &[Prepared],
) -> Result<HashMap<(Uuid, Uuid), (ExecutionRow, Option<i32>)>> {
    let mut groups: BTreeMap<(Uuid, u32), Vec<Uuid>> = BTreeMap::new();
    for prepared in window {
        groups
            .entry((prepared.row.namespace_id.0, prepared.row.archetype_id.0))
            .or_default()
            .push(prepared.row.run_key.0);
    }
    let mut stored = HashMap::new();
    for ((namespace_id, archetype_id), run_keys) in groups {
        let rows = sqlx::query(READ_ROWS_OF_RUNS)
            .bind(namespace_id)
            .bind(i64::from(archetype_id))
            .bind(&run_keys)
            .fetch_all(&mut *tx)
            .await?;
        for row in rows {
            let parts: Option<i32> = row.try_get("memo_parts")?;
            let row = row_to_execution(&mut *tx, row).await?;
            stored.insert((row.namespace_id.0, row.run_key.0), (row, parts));
        }
    }
    Ok(stored)
}

/// The stored versions of `window`'s runs' cells and values.
async fn read_versions(
    tx: &mut PgConnection,
    window: &[Prepared],
) -> Result<HashMap<(Uuid, Uuid), Vec<StoredVersion>>> {
    let mut groups: BTreeMap<Uuid, Vec<Uuid>> = BTreeMap::new();
    for prepared in window {
        groups
            .entry(prepared.row.namespace_id.0)
            .or_default()
            .push(prepared.row.run_key.0);
    }
    let mut versions: HashMap<(Uuid, Uuid), Vec<StoredVersion>> = HashMap::new();
    for (namespace_id, run_keys) in groups {
        let rows: Vec<(i32, Uuid, i64, i64, i64)> = sqlx::query_as(VERSIONS_OF_RUNS)
            .bind(namespace_id)
            .bind(&run_keys)
            .fetch_all(&mut *tx)
            .await?;
        for (kind, run_key, epoch, seq, count) in rows {
            versions
                .entry((namespace_id, run_key))
                .or_default()
                .push(StoredVersion {
                    cells: kind == 0,
                    version: Version { epoch, seq },
                    rows: usize::try_from(count)?,
                });
        }
    }
    Ok(versions)
}

/// Write the images' rows under the version guard. Answers the rows written.
async fn upsert_rows(tx: &mut PgConnection, writes: &[Write<'_>]) -> Result<u64> {
    let mut applied = 0;
    for chunk in writes.chunks(ROWS_PER_STATEMENT) {
        let mut upsert = QueryBuilder::<Postgres>::new(concat!(
            "INSERT INTO execution_visibility_current (",
            execution_row_columns!(),
            ") "
        ));
        // Bound in `execution_row_columns!`'s order, as `upsert_execution_row` binds.
        // The memo is stored whole, so it has no part count.
        upsert.push_values(chunk, |mut values, write| {
            let row = &write.prepared.row;
            values
                .push_bind(row.namespace_id.0)
                .push_bind(i64::from(row.archetype_id.0))
                .push_bind(row.run_key.0)
                .push_bind(row.business_id.as_str())
                .push_bind(row.run_id.0)
                .push_bind(row.authority_epoch)
                .push_bind(row.source_transition_seq.0 as i64)
                .push_bind(row.status_keyword.as_str())
                .push_bind(row.lifecycle_state.to_db_smallint())
                .push_bind(row.start_time)
                .push_bind(row.update_time)
                .push_bind(row.close_time)
                .push_bind(row.workflow_type.0.as_str())
                .push_bind(row.task_queue.0.as_str())
                .push_bind(row.transition_count)
                .push_bind(write.prepared.memo.as_slice())
                .push_bind(row.execution_time)
                .push_bind(row.execution_duration)
                .push_bind(row.history_length)
                .push_bind(row.history_size_bytes)
                .push_bind(
                    row.parent_workflow_id
                        .as_ref()
                        .map(|value| value.0.as_str()),
                )
                .push_bind(row.parent_run_id.map(|value| value.0))
                .push_bind(row.root_workflow_id.0.as_str())
                .push_bind(row.root_run_id.0)
                .push_bind(None::<i32>);
        });
        upsert.push(concat!(
            " ",
            execution_row_upsert!(),
            " WHERE ",
            execution_row_newer!()
        ));
        applied += upsert.build().execute(&mut *tx).await?.rows_affected();
    }
    Ok(applied)
}

/// Write every image's cells at its version. A cell already there is left.
async fn insert_cells(tx: &mut PgConnection, writes: &[Write<'_>]) -> Result<()> {
    let cells: Vec<_> = writes
        .iter()
        .flat_map(|write| {
            write
                .prepared
                .image
                .cells
                .iter()
                .map(move |cell| (write.prepared, cell))
        })
        .collect();
    for chunk in cells.chunks(ROWS_PER_STATEMENT) {
        let mut insert = QueryBuilder::<Postgres>::new("INSERT INTO ");
        insert
            .push(ATTR_CELL_TABLE)
            .push(" (")
            .push(CELL_COLUMNS)
            .push(") ");
        insert.push_values(chunk, |mut row, (prepared, cell)| {
            row.push_bind(prepared.row.namespace_id.0)
                .push_bind(prepared.row.run_key.0)
                .push_bind(prepared.version.epoch)
                .push_bind(prepared.version.seq)
                .push_bind(cell.attr_id)
                .push_bind(cell.attr_type)
                .push_bind(cell.cell.discriminator.as_str())
                .push_bind(cell.cell.keyword_value.as_deref())
                .push_bind(cell.cell.int_value)
                .push_bind(cell.cell.bool_value)
                .push_bind(cell.cell.double_value)
                .push_bind(cell.cell.datetime_value)
                .push_bind(cell.cell.text_token.as_deref());
        });
        insert.push(" ON CONFLICT DO NOTHING");
        insert.build().execute(&mut *tx).await?;
    }
    Ok(())
}

/// Write every image's encoded values at its version. A value already there is left.
async fn insert_values(tx: &mut PgConnection, writes: &[Write<'_>]) -> Result<()> {
    let values: Vec<_> = writes
        .iter()
        .flat_map(|write| {
            write
                .prepared
                .image
                .values
                .iter()
                .map(move |value| (write.prepared, value))
        })
        .collect();
    for chunk in values.chunks(ROWS_PER_STATEMENT) {
        let mut insert = QueryBuilder::<Postgres>::new("INSERT INTO ");
        insert.push(ATTR_VALUE_TABLE).push(
            " (namespace_id, run_key, authority_epoch, source_transition_seq, attr_id, attr_type, \
             value_data) ",
        );
        insert.push_values(chunk, |mut row, (prepared, value)| {
            row.push_bind(prepared.row.namespace_id.0)
                .push_bind(prepared.row.run_key.0)
                .push_bind(prepared.version.epoch)
                .push_bind(prepared.version.seq)
                .push_bind(value.attr_id)
                .push_bind(value.attr_type)
                .push_bind(value.value_data.as_slice());
        });
        insert.push(" ON CONFLICT DO NOTHING");
        insert.build().execute(&mut *tx).await?;
    }
    Ok(())
}

/// Delete the versions below each image's that this transaction read and counted, from
/// the cell table or the value table. Naming each `(run_key, version)` keeps a row at or
/// above an image's version, such as a newer staged apply's cells, out of the delete.
async fn delete_older(tx: &mut PgConnection, writes: &[Write<'_>], cells: bool) -> Result<()> {
    let mut groups: BTreeMap<Uuid, Vec<(Uuid, Version)>> = BTreeMap::new();
    for write in writes {
        for older in write.older.iter().filter(|older| older.cells == cells) {
            groups
                .entry(write.prepared.row.namespace_id.0)
                .or_default()
                .push((write.prepared.row.run_key.0, older.version));
        }
    }
    let table = if cells {
        ATTR_CELL_TABLE
    } else {
        ATTR_VALUE_TABLE
    };
    for (namespace_id, groups) in groups {
        for chunk in groups.chunks(GROUPS_PER_DELETE) {
            older_delete("", table, namespace_id, chunk)
                .build()
                .execute(&mut *tx)
                .await?;
        }
    }
    Ok(())
}

/// The delete of `chunk`'s `(run_key, version)` groups from `table`. `prefix` is
/// empty, or `EXPLAIN ` for the live plan check. `run_key = ANY` lets the key's prefix
/// find the runs; the row values pick each run's older versions among them.
pub(super) fn older_delete(
    prefix: &str,
    table: &'static str,
    namespace_id: Uuid,
    chunk: &[(Uuid, Version)],
) -> QueryBuilder<Postgres> {
    let run_keys: Vec<Uuid> = chunk
        .iter()
        .map(|(run_key, _)| *run_key)
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    let mut delete = QueryBuilder::<Postgres>::new(prefix);
    delete
        .push("DELETE FROM ")
        .push(table)
        .push(" WHERE namespace_id = ")
        .push_bind(namespace_id)
        .push(" AND run_key = ANY(")
        .push_bind(run_keys)
        .push(") AND (run_key, authority_epoch, source_transition_seq) IN (");
    for (n, (run_key, version)) in chunk.iter().enumerate() {
        if n > 0 {
            delete.push(", ");
        }
        delete
            .push("(")
            .push_bind(*run_key)
            .push(", ")
            .push_bind(version.epoch)
            .push(", ")
            .push_bind(version.seq)
            .push(")");
    }
    delete.push(")");
    delete
}

/// The deltas summed per counter row, without those that sum to zero, as when one run
/// leaves `Running` while another enters it. Leaving those out changes no answer: a
/// rollup count sums a value's rows and drops a zero sum (`count_from_rollup`).
fn sum_deltas(deltas: impl IntoIterator<Item = RollupDelta>) -> Vec<RollupDelta> {
    let mut sums: BTreeMap<(Uuid, u32, i16, String, i32), RollupDelta> = BTreeMap::new();
    for delta in deltas {
        let key = (
            delta.namespace_id.0,
            delta.archetype_id.0,
            delta.dimension.to_db_smallint(),
            delta.value.clone(),
            delta.stripe,
        );
        match sums.entry(key) {
            Entry::Vacant(entry) => {
                entry.insert(delta);
            }
            Entry::Occupied(mut entry) => entry.get_mut().delta += delta.delta,
        }
    }
    sums.into_values().filter(|sum| sum.delta != 0).collect()
}

/// Add each summed delta to its counter row, one statement per chunk. The rows are
/// distinct, as one statement's upsert needs.
async fn upsert_rollups(tx: &mut PgConnection, deltas: Vec<RollupDelta>) -> Result<()> {
    for chunk in deltas.chunks(ROWS_PER_STATEMENT) {
        let mut upsert = QueryBuilder::<Postgres>::new(
            "INSERT INTO execution_visibility_rollup \
             (namespace_id, archetype_id, dimension, value, stripe, counter) ",
        );
        upsert.push_values(chunk, |mut row, delta| {
            row.push_bind(delta.namespace_id.0)
                .push_bind(i64::from(delta.archetype_id.0))
                .push_bind(delta.dimension.to_db_smallint())
                .push_bind(delta.value.as_str())
                .push_bind(delta.stripe)
                .push_bind(delta.delta);
        });
        upsert.push(
            " ON CONFLICT (namespace_id, archetype_id, dimension, value, stripe) DO UPDATE \
             SET counter = execution_visibility_rollup.counter + EXCLUDED.counter",
        );
        upsert.build().execute(&mut *tx).await?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use tokeira_types::NamespaceId;

    use super::*;
    use crate::types::RollupDimension;

    fn delta(value: &str, stripe: i32, delta: i64) -> RollupDelta {
        RollupDelta {
            namespace_id: NamespaceId(Uuid::nil()),
            archetype_id: ArchetypeId::WORKFLOW,
            dimension: RollupDimension::ExecutionStatus,
            value: value.to_owned(),
            stripe,
            delta,
        }
    }

    // Summing keeps each counter row's total and drops rows whose deltas cancel.
    #[test]
    fn deltas_sum_per_counter_row() {
        let summed = sum_deltas([
            delta("Running", 3, 1),
            delta("Running", 3, -1),
            delta("Completed", 3, 1),
            delta("Completed", 3, 1),
            delta("Completed", 4, 1),
        ]);
        let totals: Vec<(String, i32, i64)> = summed
            .into_iter()
            .map(|sum| (sum.value, sum.stripe, sum.delta))
            .collect();
        assert_eq!(
            totals,
            vec![
                ("Completed".to_owned(), 3, 2),
                ("Completed".to_owned(), 4, 1)
            ]
        );
    }
}
