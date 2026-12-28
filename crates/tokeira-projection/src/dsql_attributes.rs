//! The DSQL layout of the visibility attribute index (`bounded-visibility-apply`).
//!
//! An image's index rows (cells) and encoded values are keyed by the image's version,
//! `(authority_epoch, source_transition_seq)`. A run's rows at its
//! `execution_visibility_current` version are its attributes, and every query matches
//! only those, so advancing the row under the version guard is what makes an image's
//! rows current. Rows below the run's version are deleted afterwards. No transaction
//! here writes more than [`TRANSACTION_ROW_BUDGET`] rows.
//!
//! Releases before 0.7.0 wrote `execution_visibility_attr_index` instead, which 0.7.0
//! to 0.9.1 copied into this layout when they started. Nothing reads that table any
//! more, so a run whose rows weren't copied has no attributes here.

use std::{collections::BTreeSet, future::Future, ops::Range, time::Duration};

use anyhow::Result;
use serde::{Deserialize, Serialize};
use sqlx::{PgConnection, Postgres, QueryBuilder};
use tokeira_storage::{
    ProjectionRecord,
    dsql::{VISIBILITY_ATTR_COPY, codec},
};
use tokeira_types::{NamespaceId, RunKey, SearchAttrValue};
use tracing::warn;
use uuid::Uuid;

use super::{AttrCell, DsqlVisibilityStore, i64_from_u64, stored_attr_cells};
use crate::types::{AttrDescriptor, ExecutionRow};

/// Rows one transaction of the apply or its cleanup may write: under DSQL's 3,000, with
/// room for the run's row and its rollup deltas.
pub(super) const TRANSACTION_ROW_BUDGET: usize = 2_500;

/// Rows one statement writing cells or values carries.
pub(super) const ROWS_PER_STATEMENT: usize = 128;

/// The versioned index rows: one per value, element or token.
pub(super) const ATTR_CELL_TABLE: &str = "execution_visibility_attr_cell";

/// The encoded values, one per attribute per image.
pub(super) const ATTR_VALUE_TABLE: &str = "execution_visibility_attr_value";

/// The row of `execution_visibility_attr_copy` that an earlier release completed when it
/// had copied every run into this layout, and that creation completes in a new store.
pub(super) const ATTR_COPY_NAME: &str = VISIBILITY_ATTR_COPY;

/// Rows the visibility pass reads at once: of the runs, of its records of runs that it
/// can't restore, and of a namespace's registrations.
pub(super) const RUN_PAGE: usize = 256;

/// Conflicts a cleanup transaction retries before the cleanup gives up; what it leaves
/// matches nothing and goes at the run's next cleanup.
const CLEANUP_CONFLICT_ATTEMPTS: u32 = 20;

/// An image's version, `(authority_epoch, source_transition_seq)`, ordered as the
/// version guard orders it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(super) struct Version {
    pub(super) epoch: i64,
    pub(super) seq: i64,
}

impl Version {
    /// The version of the image `row` was built from.
    pub(super) fn of_row(row: &ExecutionRow) -> Self {
        Self {
            epoch: row.authority_epoch,
            seq: row.source_transition_seq.0 as i64,
        }
    }

    /// The version the sink publishes `image` at.
    pub(super) fn of_image(image: &ProjectionRecord) -> Self {
        Self {
            epoch: image.context.authority_epoch,
            seq: image.transition_seq.0 as i64,
        }
    }
}

/// One cell of an image.
pub(super) struct ImageCell {
    pub(super) attr_id: i64,
    pub(super) attr_type: i16,
    pub(super) cell: AttrCell,
}

/// One encoded value of an image.
pub(super) struct ImageValue {
    pub(super) attr_id: i64,
    pub(super) attr_type: i16,
    pub(super) value_data: Vec<u8>,
}

/// The cells and values an image writes at its version.
#[derive(Default)]
pub(super) struct ImageAttributes {
    pub(super) cells: Vec<ImageCell>,
    pub(super) values: Vec<ImageValue>,
}

impl ImageAttributes {
    /// Each present attribute needs a value for List and at least one cell
    /// for presence queries, even when it has no matching elements.
    pub(super) fn build(attributes: &[(AttrDescriptor, SearchAttrValue)]) -> Result<Self> {
        let mut image = Self::default();
        let mut keys = BTreeSet::new();
        for (attr, value) in attributes {
            let attr_id = i64_from_u64(attr.attr_id.0, "search attribute id")?;
            let attr_type = attr.attr_type.to_db_smallint();
            for cell in stored_attr_cells(attr.attr_type, value)? {
                if keys.insert((attr_id, attr_type, cell.discriminator.clone())) {
                    image.cells.push(ImageCell {
                        attr_id,
                        attr_type,
                        cell,
                    });
                }
            }
            image.values.push(ImageValue {
                attr_id,
                attr_type,
                value_data: codec::encode(value)?,
            });
        }
        Ok(image)
    }
}

/// The rows an apply would write in one transaction.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct ApplyRows {
    pub(super) new_cells: usize,
    pub(super) new_values: usize,
    pub(super) older_cells: usize,
    pub(super) older_values: usize,
    pub(super) deltas: usize,
    /// Memo overflow rows inserted, rewritten or removed in the guarded transaction.
    pub(super) memo_parts: usize,
    /// The run's row in `visibility_unresolved`: one or none. The guarded transaction
    /// deletes it, because the image it installs has all its values.
    pub(super) unresolved: usize,
}

/// How an apply commits an image.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum ApplyPlan {
    /// One transaction: the cells, the guarded row, the values, the deletes below the
    /// version and the rollup deltas.
    Single,
    /// The cells in batches, then the flip, then cleanup.
    Staged,
}

impl ApplyRows {
    /// The row, the cells and values at the version, the deletes below it and the
    /// rollup deltas.
    pub(super) fn single_transaction(self) -> usize {
        1 + self.new_cells
            + self.new_values
            + self.older_cells
            + self.older_values
            + self.deltas
            + self.memo_parts
            + self.unresolved
    }

    pub(super) fn plan(self) -> ApplyPlan {
        if self.single_transaction() <= TRANSACTION_ROW_BUDGET {
            ApplyPlan::Single
        } else {
            ApplyPlan::Staged
        }
    }

    /// The flip writes the row, the values and the deltas. It also deletes the values
    /// below the version when they fit; otherwise cleanup does.
    pub(super) fn flip_deletes_older_values(self) -> bool {
        self.flip() + self.older_values <= TRANSACTION_ROW_BUDGET
    }

    /// Whether the flip alone fits, which the search-attribute limits always allow.
    pub(super) fn flip_fits(self) -> bool {
        self.flip() <= TRANSACTION_ROW_BUDGET
    }

    fn flip(self) -> usize {
        1 + self.new_values + self.deltas + self.memo_parts + self.unresolved
    }
}

/// The cell batches of a staged apply, each one transaction of at most
/// [`TRANSACTION_ROW_BUDGET`] cells.
pub(super) fn cell_batches(cells: usize) -> Vec<Range<usize>> {
    (0..cells)
        .step_by(TRANSACTION_ROW_BUDGET)
        .map(|start| start..(start + TRANSACTION_ROW_BUDGET).min(cells))
        .collect()
}

const CELL_COLUMNS: &str = "namespace_id, run_key, authority_epoch, source_transition_seq, \
    attr_id, attr_type, value_discriminator, keyword_value, int_value, bool_value, \
    double_value, datetime_value, text_token";

/// Write `cells` at `version`, at most [`ROWS_PER_STATEMENT`] rows a statement. A
/// cell already there, from a retried or concurrent apply of the same image, is left.
/// Answers how many cells weren't there.
pub(super) async fn insert_cells(
    connection: &mut PgConnection,
    namespace_id: NamespaceId,
    run_key: RunKey,
    version: Version,
    cells: &[ImageCell],
) -> Result<u64> {
    let mut added = 0;
    for chunk in cells.chunks(ROWS_PER_STATEMENT) {
        added += cell_insert(namespace_id, run_key, version, chunk)
            .build()
            .execute(&mut *connection)
            .await?
            .rows_affected();
    }
    Ok(added)
}

/// The statement that writes `chunk` at `version`.
fn cell_insert(
    namespace_id: NamespaceId,
    run_key: RunKey,
    version: Version,
    chunk: &[ImageCell],
) -> QueryBuilder<Postgres> {
    let mut insert = QueryBuilder::<Postgres>::new("INSERT INTO ");
    insert
        .push(ATTR_CELL_TABLE)
        .push(" (")
        .push(CELL_COLUMNS)
        .push(") ");
    insert.push_values(chunk, |mut row, cell| {
        row.push_bind(namespace_id.0)
            .push_bind(run_key.0)
            .push_bind(version.epoch)
            .push_bind(version.seq)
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
    insert
}

/// Write `values` at `version`, at most [`ROWS_PER_STATEMENT`] rows a statement.
/// Answers how many weren't there.
pub(super) async fn insert_values(
    connection: &mut PgConnection,
    namespace_id: NamespaceId,
    run_key: RunKey,
    version: Version,
    values: &[ImageValue],
) -> Result<u64> {
    let mut added = 0;
    for chunk in values.chunks(ROWS_PER_STATEMENT) {
        let mut insert = QueryBuilder::<Postgres>::new("INSERT INTO ");
        insert.push(ATTR_VALUE_TABLE).push(
            " (namespace_id, run_key, authority_epoch, source_transition_seq, attr_id, attr_type, \
             value_data) ",
        );
        insert.push_values(chunk, |mut row, value| {
            row.push_bind(namespace_id.0)
                .push_bind(run_key.0)
                .push_bind(version.epoch)
                .push_bind(version.seq)
                .push_bind(value.attr_id)
                .push_bind(value.attr_type)
                .push_bind(value.value_data.as_slice());
        });
        insert.push(" ON CONFLICT DO NOTHING");
        added += insert
            .build()
            .execute(&mut *connection)
            .await?
            .rows_affected();
    }
    Ok(added)
}

/// What a run leaves for its next image to remove.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct BelowCounts {
    pub(super) cells: usize,
    pub(super) values: usize,
    /// The run's row in `visibility_unresolved`, which has at most one a run.
    pub(super) unresolved: usize,
}

/// Count the run's cells and values below `version`, over the run's key prefix, and
/// its record of an unrestored value. The record is counted here so that a publication
/// that has none to remove, nearly every one, runs no statement for it.
pub(super) async fn count_below(
    connection: &mut PgConnection,
    namespace_id: NamespaceId,
    run_key: RunKey,
    version: Version,
) -> Result<BelowCounts> {
    let (cells, values, unresolved): (i64, i64, i64) = sqlx::query_as(
        "SELECT \
           (SELECT COUNT(*) FROM execution_visibility_attr_cell \
            WHERE namespace_id = $1 AND run_key = $2 \
              AND (authority_epoch, source_transition_seq) < ($3, $4)), \
           (SELECT COUNT(*) FROM execution_visibility_attr_value \
            WHERE namespace_id = $1 AND run_key = $2 \
              AND (authority_epoch, source_transition_seq) < ($3, $4)), \
           (SELECT COUNT(*) FROM visibility_unresolved \
            WHERE namespace_id = $1 AND run_key = $2)",
    )
    .bind(namespace_id.0)
    .bind(run_key.0)
    .bind(version.epoch)
    .bind(version.seq)
    .fetch_one(connection)
    .await?;
    Ok(BelowCounts {
        cells: usize::try_from(cells)?,
        values: usize::try_from(values)?,
        unresolved: usize::try_from(unresolved)?,
    })
}

/// Delete the run's row in `visibility_unresolved`, in the caller's transaction, which
/// has locked or written the run's publication. The pass locks it too before it records
/// a run, so DSQL lets only one of the two commit and no record outlives its version.
pub(super) async fn delete_unresolved(
    connection: &mut PgConnection,
    namespace_id: NamespaceId,
    run_key: RunKey,
) -> Result<()> {
    sqlx::query("DELETE FROM visibility_unresolved WHERE namespace_id = $1 AND run_key = $2")
        .bind(namespace_id.0)
        .bind(run_key.0)
        .execute(connection)
        .await?;
    Ok(())
}

/// Push the cleanup's predicate: the run's rows strictly below `version`. Rows at or
/// above it belong to the current image or to one not yet flipped.
pub(super) fn push_below_version(
    query: &mut QueryBuilder<Postgres>,
    namespace_id: NamespaceId,
    run_key: RunKey,
    version: Version,
) {
    query
        .push(" WHERE namespace_id = ")
        .push_bind(namespace_id.0)
        .push(" AND run_key = ")
        .push_bind(run_key.0)
        .push(" AND (authority_epoch, source_transition_seq) < (")
        .push_bind(version.epoch)
        .push(", ")
        .push_bind(version.seq)
        .push(")");
}

/// Delete every one of the run's cells below `version`, in the caller's transaction,
/// which has counted them.
pub(super) async fn delete_cells_below(
    connection: &mut PgConnection,
    namespace_id: NamespaceId,
    run_key: RunKey,
    version: Version,
) -> Result<u64> {
    delete_below(connection, ATTR_CELL_TABLE, namespace_id, run_key, version).await
}

/// Delete every one of the run's values below `version`, in the caller's transaction.
pub(super) async fn delete_values_below(
    connection: &mut PgConnection,
    namespace_id: NamespaceId,
    run_key: RunKey,
    version: Version,
) -> Result<u64> {
    delete_below(connection, ATTR_VALUE_TABLE, namespace_id, run_key, version).await
}

async fn delete_below(
    connection: &mut PgConnection,
    table: &'static str,
    namespace_id: NamespaceId,
    run_key: RunKey,
    version: Version,
) -> Result<u64> {
    let mut delete = QueryBuilder::<Postgres>::new("DELETE FROM ");
    delete.push(table);
    push_below_version(&mut delete, namespace_id, run_key, version);
    Ok(delete.build().execute(connection).await?.rows_affected())
}

/// A cleanup chunk's key columns after the version, in each table's key order.
fn cleanup_key_columns(table: &'static str) -> &'static str {
    if table == ATTR_CELL_TABLE {
        "authority_epoch, source_transition_seq, attr_id, attr_type, value_discriminator"
    } else {
        "authority_epoch, source_transition_seq, attr_id, attr_type"
    }
}

/// The last key a cleanup chunk deletes: the `limit`-th key below the version, or
/// none when fewer remain.
#[derive(Clone, Debug, PartialEq, sqlx::FromRow)]
pub(super) struct ChunkBoundary {
    pub(super) authority_epoch: i64,
    pub(super) source_transition_seq: i64,
    pub(super) attr_id: i64,
    pub(super) attr_type: i16,
    #[sqlx(default)]
    pub(super) value_discriminator: Option<String>,
}

/// Delete up to `limit` of the run's rows below `version` from `table`, in key order,
/// in the caller's transaction. Answers the rows deleted and whether any are left.
async fn delete_below_chunk(
    connection: &mut PgConnection,
    table: &'static str,
    namespace_id: NamespaceId,
    run_key: RunKey,
    version: Version,
    limit: usize,
) -> Result<(u64, bool)> {
    let columns = cleanup_key_columns(table);
    let mut select = QueryBuilder::<Postgres>::new("SELECT ");
    select.push(columns).push(" FROM ").push(table);
    push_below_version(&mut select, namespace_id, run_key, version);
    select
        .push(" ORDER BY ")
        .push(columns)
        .push(" OFFSET ")
        .push_bind(i64::try_from(limit.saturating_sub(1))?)
        .push(" LIMIT 1");
    let boundary: Option<ChunkBoundary> = select
        .build_query_as()
        .fetch_optional(&mut *connection)
        .await?;
    let deleted = cleanup_delete("", table, namespace_id, run_key, version, boundary.as_ref())
        .build()
        .execute(&mut *connection)
        .await?
        .rows_affected();
    Ok((deleted, boundary.is_some()))
}

/// The cleanup's delete of a run's rows below `version`, up to `boundary` in key
/// order. `prefix` is empty, or `EXPLAIN ` for the live plan check.
pub(super) fn cleanup_delete(
    prefix: &str,
    table: &'static str,
    namespace_id: NamespaceId,
    run_key: RunKey,
    version: Version,
    boundary: Option<&ChunkBoundary>,
) -> QueryBuilder<Postgres> {
    let columns = cleanup_key_columns(table);
    let mut delete = QueryBuilder::<Postgres>::new(prefix);
    delete.push("DELETE FROM ").push(table);
    push_below_version(&mut delete, namespace_id, run_key, version);
    if let Some(boundary) = boundary {
        delete
            .push(" AND (")
            .push(columns)
            .push(") <= (")
            .push_bind(boundary.authority_epoch)
            .push(", ")
            .push_bind(boundary.source_transition_seq)
            .push(", ")
            .push_bind(boundary.attr_id)
            .push(", ")
            .push_bind(boundary.attr_type);
        if let Some(discriminator) = &boundary.value_discriminator {
            delete.push(", ").push_bind(discriminator.clone());
        }
        delete.push(")");
    }
    delete
}

impl DsqlVisibilityStore {
    /// Delete the run's cells and values below `version`, in transactions of at most
    /// [`TRANSACTION_ROW_BUDGET`] rows, after the run's row has advanced to it. Rows at
    /// or above the version are never touched. Answers the rows deleted.
    pub(super) async fn cleanup_below(
        &self,
        namespace_id: NamespaceId,
        run_key: RunKey,
        version: Version,
    ) -> Result<u64> {
        let mut deleted = 0;
        for table in [ATTR_CELL_TABLE, ATTR_VALUE_TABLE] {
            loop {
                let (chunk, more) = retry_conflicts(Some(CLEANUP_CONFLICT_ATTEMPTS), || async {
                    let mut permit = self.writing().await?;
                    let mut tx = permit.begin().await?;
                    let result = delete_below_chunk(
                        &mut tx,
                        table,
                        namespace_id,
                        run_key,
                        version,
                        TRANSACTION_ROW_BUDGET,
                    )
                    .await?;
                    tx.commit().await?;
                    Ok(result)
                })
                .await?;
                deleted += chunk;
                if !more {
                    break;
                }
            }
        }
        Ok(deleted)
    }
}

/// Run `transaction` again whenever DSQL refuses it with a write conflict, backing off
/// up to a second, `attempts` times in all or until it succeeds. Every transaction
/// passed here is safe to repeat.
pub(super) async fn retry_conflicts<T, F, Fut>(
    attempts: Option<u32>,
    mut transaction: F,
) -> Result<T>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T>>,
{
    let mut attempt = 1u32;
    loop {
        match transaction().await {
            Err(error)
                if DsqlVisibilityStore::is_occ_conflict(&error)
                    && attempts.is_none_or(|limit| attempt < limit) =>
            {
                let random = Uuid::new_v4().as_u128() as u64;
                tokio::time::sleep(conflict_backoff(attempt, random)).await;
                attempt += 1;
            }
            result => return result,
        }
    }
}

/// The wait after a transaction's `attempt`-th write conflict: its ceiling doubles
/// from 20 ms to a second, and `random` picks a point in the ceiling's upper half, so
/// transactions that conflicted together don't all try again together.
pub(super) fn conflict_backoff(attempt: u32, random: u64) -> Duration {
    let ceiling = 10u64.saturating_mul(1 << attempt.min(7)).min(1_000);
    let floor = ceiling / 2;
    Duration::from_millis(floor + random % (ceiling - floor + 1))
}

/// Where the visibility pass has reached: the last `execution_visibility_current` key
/// that it finished. The store keeps it in Postcard, so the fields' order must stay.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct RunPosition {
    pub(super) namespace_id: Uuid,
    pub(super) archetype_id: i64,
    pub(super) run_key: Uuid,
}

/// A run of `execution_visibility_current` with its version.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct CurrentRun {
    pub(super) namespace_id: Uuid,
    pub(super) archetype_id: i64,
    pub(super) run_key: Uuid,
    pub(super) version: Version,
}

impl CurrentRun {
    pub(super) fn after(&self) -> RunPosition {
        RunPosition {
            namespace_id: self.namespace_id,
            archetype_id: self.archetype_id,
            run_key: self.run_key,
        }
    }
}

/// The pages of `execution_visibility_current`. Each fixes a key prefix and takes
/// a range on the next column, which the primary key serves as a seek; a row comparison
/// over the whole key would be filtered, not sought.
const RUNS_FROM_HEAD: &str = "SELECT namespace_id, archetype_id, run_key, authority_epoch, source_transition_seq \
     FROM execution_visibility_current ORDER BY namespace_id, archetype_id, run_key LIMIT $1";
pub(super) const RUNS_AFTER_IN_ARCHETYPE: &str = "SELECT namespace_id, archetype_id, run_key, authority_epoch, source_transition_seq \
     FROM execution_visibility_current WHERE namespace_id = $1 AND archetype_id = $2 \
     AND run_key > $3 ORDER BY run_key LIMIT $4";
pub(super) const RUNS_AFTER_ARCHETYPE: &str = "SELECT namespace_id, archetype_id, run_key, authority_epoch, source_transition_seq \
     FROM execution_visibility_current WHERE namespace_id = $1 AND archetype_id > $2 \
     ORDER BY archetype_id, run_key LIMIT $3";
pub(super) const RUNS_AFTER_NAMESPACE: &str = "SELECT namespace_id, archetype_id, run_key, authority_epoch, source_transition_seq \
     FROM execution_visibility_current WHERE namespace_id > $1 \
     ORDER BY namespace_id, archetype_id, run_key LIMIT $2";

type CurrentRunRow = (Uuid, i64, Uuid, i64, i64);

fn current_runs(rows: Vec<CurrentRunRow>) -> Vec<CurrentRun> {
    rows.into_iter()
        .map(
            |(namespace_id, archetype_id, run_key, epoch, seq)| CurrentRun {
                namespace_id,
                archetype_id,
                run_key,
                version: Version { epoch, seq },
            },
        )
        .collect()
}

/// The next runs after `after` in `execution_visibility_current`'s key order, up to
/// `limit`.
pub(super) async fn next_runs(
    connection: &mut PgConnection,
    after: Option<&RunPosition>,
    limit: usize,
) -> Result<Vec<CurrentRun>> {
    let Some(position) = after else {
        return Ok(current_runs(
            sqlx::query_as(RUNS_FROM_HEAD)
                .bind(i64::try_from(limit)?)
                .fetch_all(connection)
                .await?,
        ));
    };
    let take = |runs: &Vec<CurrentRun>| i64::try_from(limit - runs.len());
    let mut runs = current_runs(
        sqlx::query_as(RUNS_AFTER_IN_ARCHETYPE)
            .bind(position.namespace_id)
            .bind(position.archetype_id)
            .bind(position.run_key)
            .bind(i64::try_from(limit)?)
            .fetch_all(&mut *connection)
            .await?,
    );
    if runs.len() < limit {
        runs.extend(current_runs(
            sqlx::query_as(RUNS_AFTER_ARCHETYPE)
                .bind(position.namespace_id)
                .bind(position.archetype_id)
                .bind(take(&runs)?)
                .fetch_all(&mut *connection)
                .await?,
        ));
    }
    if runs.len() < limit {
        runs.extend(current_runs(
            sqlx::query_as(RUNS_AFTER_NAMESPACE)
                .bind(position.namespace_id)
                .bind(take(&runs)?)
                .fetch_all(&mut *connection)
                .await?,
        ));
    }
    Ok(runs)
}

/// Note a cleanup that gave up; what it left matches nothing.
pub(super) fn warn_cleanup_failed(run_key: RunKey, error: &anyhow::Error) {
    warn!(
        run_key = %run_key.0,
        error = %format!("{error:#}"),
        "visibility attribute cleanup stopped; the rows left below the run's version match \
         nothing and go at its next cleanup"
    );
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet};

    use proptest::prelude::*;
    use time::OffsetDateTime;

    use super::*;
    use crate::types::{AttrId, SearchAttrType};

    /// The search-attribute limits Tokeira enforces, as v1.32.0 does.
    const MAX_KEYS: usize = 100;
    const MAX_VALUE_BYTES: usize = 2 * 1024;
    const MAX_TOTAL_BYTES: usize = 40 * 1024;

    /// The bytes an attribute's value takes in its JSON payload.
    fn payload_bytes(value: &SearchAttrValue) -> usize {
        match value {
            SearchAttrValue::Keyword(text) | SearchAttrValue::Text(text) => text.len() + 2,
            SearchAttrValue::KeywordList(items) => {
                2 + items.iter().map(|item| item.len() + 3).sum::<usize>()
            }
            _ => 24,
        }
    }

    /// A `Text` value of short, mostly distinct tokens, or a list of short elements,
    /// within one value's limit: the shapes that need the most cells.
    fn arb_attribute() -> impl Strategy<Value = (SearchAttrType, SearchAttrValue)> {
        let token = "[a-z0-9]{1,3}";
        prop_oneof![
            4 => prop::collection::vec(token, 0..700).prop_map(|tokens| {
                let mut text = String::new();
                for token in tokens {
                    if text.len() + token.len() + 3 > MAX_VALUE_BYTES {
                        break;
                    }
                    if !text.is_empty() {
                        text.push(' ');
                    }
                    text.push_str(&token);
                }
                (SearchAttrType::Text, SearchAttrValue::Text(text))
            }),
            3 => prop::collection::vec("[a-z]{1,4}", 0..500).prop_map(|items| {
                let mut kept = Vec::new();
                let mut bytes = 2;
                for item in items {
                    if bytes + item.len() + 3 > MAX_VALUE_BYTES {
                        break;
                    }
                    bytes += item.len() + 3;
                    kept.push(item);
                }
                (SearchAttrType::KeywordList, SearchAttrValue::KeywordList(kept))
            }),
            1 => "[a-z]{0,40}".prop_map(|text| (SearchAttrType::Keyword, SearchAttrValue::Keyword(text))),
            1 => any::<i64>().prop_map(|value| (SearchAttrType::Int, SearchAttrValue::Int(value))),
            1 => any::<bool>().prop_map(|value| (SearchAttrType::Bool, SearchAttrValue::Bool(value))),
            1 => (-1_000_000i64..1_000_000).prop_map(|seconds| (
                SearchAttrType::Datetime,
                SearchAttrValue::Datetime(OffsetDateTime::from_unix_timestamp(seconds).unwrap()),
            )),
        ]
    }

    /// An image's attributes within the limits: at most 100 keys and 40 KiB in all.
    fn arb_image() -> impl Strategy<Value = Vec<(AttrDescriptor, SearchAttrValue)>> {
        prop::collection::vec(arb_attribute(), 0..30).prop_map(|attributes| {
            let mut kept = Vec::new();
            let mut total = 0;
            for (index, (attr_type, value)) in attributes.into_iter().enumerate() {
                let bytes = payload_bytes(&value) + 32;
                if kept.len() == MAX_KEYS || total + bytes > MAX_TOTAL_BYTES {
                    break;
                }
                total += bytes;
                kept.push((
                    AttrDescriptor {
                        attr_id: AttrId(index as u64 + 1),
                        attr_type,
                    },
                    value,
                ));
            }
            kept
        })
    }

    #[test]
    fn memo_parts_can_force_staging_and_fill_the_flip_budget() {
        let mut rows = ApplyRows {
            new_cells: 2498,
            new_values: 0,
            older_cells: 0,
            older_values: 0,
            deltas: 1,
            memo_parts: 0,
            unresolved: 0,
        };
        assert_eq!(rows.plan(), ApplyPlan::Single);
        rows.memo_parts = 1;
        assert_eq!(rows.plan(), ApplyPlan::Staged);
        rows.memo_parts = 2498;
        assert!(rows.flip_fits());
        rows.older_values = 1;
        assert!(!rows.flip_deletes_older_values());
        rows.memo_parts = 2499;
        assert!(!rows.flip_fits());
    }

    #[test]
    fn the_removal_of_an_unresolved_record_counts_against_the_budget() {
        let full = ApplyRows {
            new_cells: 0,
            new_values: 2499,
            older_cells: 0,
            older_values: 0,
            deltas: 0,
            memo_parts: 0,
            unresolved: 0,
        };
        assert_eq!(full.plan(), ApplyPlan::Single);
        assert!(full.flip_fits() && full.flip_deletes_older_values());
        let recorded = ApplyRows {
            unresolved: 1,
            ..full
        };
        assert_eq!(recorded.plan(), ApplyPlan::Staged);
        assert!(!recorded.flip_fits() && !recorded.flip_deletes_older_values());
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(100))]

        // Feature: bounded-visibility-apply, Property 1: Any image within the limits applies
        #[test]
        fn any_image_within_the_limits_applies_within_the_budget(
            attributes in arb_image(),
            older_cells in 0usize..15_000,
            older_values in 0usize..300,
            deltas in 0usize..12,
        ) {
            let image = ImageAttributes::build(&attributes).unwrap();
            let keys: BTreeSet<_> = image
                .cells
                .iter()
                .map(|cell| (cell.attr_id, cell.attr_type, cell.cell.discriminator.clone()))
                .collect();
            prop_assert_eq!(keys.len(), image.cells.len(), "each cell once");
            prop_assert!(image.cells.len() <= 14_000, "{} cells", image.cells.len());
            let rows = ApplyRows {
                new_cells: image.cells.len(),
                new_values: image.values.len(),
                older_cells,
                older_values,
                deltas,
                memo_parts: 2,
                unresolved: 1,
            };
            match rows.plan() {
                ApplyPlan::Single => prop_assert!(rows.single_transaction() <= TRANSACTION_ROW_BUDGET),
                ApplyPlan::Staged => {
                    prop_assert!(rows.flip_fits());
                    let batches = cell_batches(image.cells.len());
                    let mut next = 0;
                    for batch in &batches {
                        prop_assert_eq!(batch.start, next);
                        prop_assert!(!batch.is_empty() && batch.len() <= TRANSACTION_ROW_BUDGET);
                        next = batch.end;
                    }
                    prop_assert_eq!(next, image.cells.len(), "the batches write every cell");
                }
            }
        }

        // Feature: bounded-visibility-apply, Property 4: Values read as before
        #[test]
        fn values_read_as_before(attributes in arb_image()) {
            let image = ImageAttributes::build(&attributes).unwrap();
            let values: BTreeMap<i64, &ImageValue> =
                image.values.iter().map(|value| (value.attr_id, value)).collect();
            prop_assert_eq!(values.len(), image.values.len(), "one value per attribute");
            for (attr, value) in &attributes {
                let attr_id = i64::try_from(attr.attr_id.0).unwrap();
                prop_assert!(image.cells.iter().any(|cell| cell.attr_id == attr_id));
                let stored = values[&attr_id];
                prop_assert_eq!(&stored.value_data, &codec::encode(value).unwrap());
                prop_assert_eq!(
                    &codec::decode::<SearchAttrValue>(&stored.value_data).unwrap(),
                    value
                );
            }
        }
    }

    /// The protocol over sets of cells and values keyed by version, with the run's
    /// current version: the model the apply's statements implement.
    #[derive(Default)]
    struct Store {
        current: Option<u8>,
        cells: BTreeSet<(u8, u16)>,
        values: BTreeSet<(u8, u16)>,
    }

    #[derive(Clone, Debug)]
    struct Image {
        version: u8,
        cells: BTreeSet<u16>,
        values: BTreeSet<u16>,
    }

    /// One projector applying one image, a step at a time.
    #[derive(Debug)]
    enum Apply {
        Start,
        Batches(usize),
        Flip,
        Cleanup,
        Done,
    }

    const MODEL_BUDGET: usize = 6;

    impl Store {
        fn newer(&self, version: u8) -> bool {
            self.current.is_none_or(|current| version > current)
        }

        fn below(set: &BTreeSet<(u8, u16)>, version: u8) -> usize {
            set.iter().filter(|(at, _)| *at < version).count()
        }

        /// One step of `apply` for `image`, as `apply_row` takes it.
        fn step(&mut self, apply: &mut Apply, image: &Image) {
            *apply = match std::mem::replace(apply, Apply::Done) {
                Apply::Start => {
                    if !self.newer(image.version) {
                        Apply::Done
                    } else {
                        let rows = 1
                            + image.cells.len()
                            + image.values.len()
                            + Self::below(&self.cells, image.version)
                            + Self::below(&self.values, image.version);
                        if rows <= MODEL_BUDGET {
                            self.cells
                                .extend(image.cells.iter().map(|&cell| (image.version, cell)));
                            self.values
                                .extend(image.values.iter().map(|&value| (image.version, value)));
                            self.cells.retain(|(at, _)| *at >= image.version);
                            self.values.retain(|(at, _)| *at >= image.version);
                            self.current = Some(image.version);
                            Apply::Done
                        } else {
                            Apply::Batches(0)
                        }
                    }
                }
                Apply::Batches(written) => {
                    let batch: Vec<u16> = image
                        .cells
                        .iter()
                        .skip(written)
                        .take(MODEL_BUDGET)
                        .copied()
                        .collect();
                    self.cells
                        .extend(batch.iter().map(|&cell| (image.version, cell)));
                    if written + batch.len() >= image.cells.len() {
                        Apply::Flip
                    } else {
                        Apply::Batches(written + batch.len())
                    }
                }
                Apply::Flip => {
                    if self.newer(image.version) {
                        self.current = Some(image.version);
                        self.values
                            .extend(image.values.iter().map(|&value| (image.version, value)));
                        self.values.retain(|(at, _)| *at >= image.version);
                        Apply::Cleanup
                    } else {
                        Apply::Done
                    }
                }
                Apply::Cleanup => {
                    // Property 3: cleanup deletes below the version it flipped, never
                    // at or above the run's current version.
                    let current = self.current.expect("a flipped run has a version");
                    let doomed: Vec<(u8, u16)> = self
                        .cells
                        .iter()
                        .filter(|(at, _)| *at < image.version)
                        .take(MODEL_BUDGET)
                        .copied()
                        .collect();
                    assert!(doomed.iter().all(|(at, _)| *at < current));
                    for cell in &doomed {
                        self.cells.remove(cell);
                    }
                    if doomed.len() < MODEL_BUDGET {
                        Apply::Done
                    } else {
                        Apply::Cleanup
                    }
                }
                Apply::Done => Apply::Done,
            };
        }

        /// The cells a query matches: those at the run's current version.
        fn matched(&self) -> BTreeSet<u16> {
            self.cells
                .iter()
                .filter(|(at, _)| Some(*at) == self.current)
                .map(|&(_, cell)| cell)
                .collect()
        }
    }

    fn arb_images() -> impl Strategy<Value = Vec<Image>> {
        prop::collection::vec(
            (
                prop::collection::btree_set(0u16..40, 0..16),
                prop::collection::btree_set(0u16..6, 0..3),
            ),
            2..4,
        )
        .prop_flat_map(|images| {
            let count = images.len();
            (
                Just(images),
                Just((1..=count as u8).collect::<Vec<_>>()).prop_shuffle(),
            )
        })
        .prop_map(|(images, versions)| {
            images
                .into_iter()
                .zip(versions)
                .map(|((cells, values), version)| Image {
                    version,
                    cells,
                    values,
                })
                .collect()
        })
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(200))]

        // Feature: bounded-visibility-apply, Property 2: A query matches one image
        // Feature: bounded-visibility-apply, Property 3: Cleanup never touches the current image
        #[test]
        fn a_query_matches_exactly_one_image_at_every_step(
            images in arb_images(),
            duplicates in prop::collection::vec(any::<prop::sample::Index>(), 0..2),
            schedule in prop::collection::vec(any::<prop::sample::Index>(), 400),
        ) {
            // One projector per image, and a second projector for some images, as
            // during a partition move.
            let mut projectors: Vec<(usize, Apply)> =
                (0..images.len()).map(|image| (image, Apply::Start)).collect();
            for duplicate in duplicates {
                projectors.push((duplicate.index(images.len()), Apply::Start));
            }
            let mut store = Store::default();
            for pick in schedule {
                let live: Vec<usize> = projectors
                    .iter()
                    .enumerate()
                    .filter(|(_, (_, apply))| !matches!(apply, Apply::Done))
                    .map(|(index, _)| index)
                    .collect();
                if live.is_empty() {
                    break;
                }
                let index = live[pick.index(live.len())];
                let (image, apply) = &mut projectors[index];
                store.step(apply, &images[*image]);
                let expected = store
                    .current
                    .and_then(|current| images.iter().find(|image| image.version == current))
                    .map(|image| image.cells.clone())
                    .unwrap_or_default();
                prop_assert_eq!(store.matched(), expected, "at version {:?}", store.current);
            }
        }
    }

    #[test]
    fn cleanup_deletes_strictly_below_the_version() {
        let mut delete = QueryBuilder::<Postgres>::new("DELETE FROM ");
        delete.push(ATTR_CELL_TABLE);
        push_below_version(
            &mut delete,
            NamespaceId(Uuid::nil()),
            RunKey(Uuid::nil()),
            Version { epoch: 1, seq: 2 },
        );
        let sql = delete.sql();
        let sql = sql.as_str();
        assert!(
            sql.contains("(authority_epoch, source_transition_seq) < ("),
            "{sql}"
        );
        assert!(!sql.contains("<="), "{sql}");
    }

    #[test]
    fn cells_are_written_by_statements_of_at_most_128_rows() {
        let cells: Vec<ImageCell> = (0..300)
            .map(|index| ImageCell {
                attr_id: 1,
                attr_type: SearchAttrType::KeywordList.to_db_smallint(),
                cell: AttrCell {
                    discriminator: index.to_string(),
                    keyword_value: Some(index.to_string()),
                    ..AttrCell::default()
                },
            })
            .collect();
        let mut rows = 0;
        for chunk in cells.chunks(ROWS_PER_STATEMENT) {
            let insert = cell_insert(
                NamespaceId(Uuid::nil()),
                RunKey(Uuid::nil()),
                Version { epoch: 1, seq: 1 },
                chunk,
            );
            let sql = insert.sql();
            let statement_rows = sql.as_str().matches("), (").count() + 1;
            assert!(
                statement_rows <= 128,
                "{statement_rows} rows in one statement"
            );
            assert!(sql.as_str().ends_with(" ON CONFLICT DO NOTHING"));
            rows += statement_rows;
        }
        assert_eq!(rows, 300);
    }

    // A conflicted transaction waits within its ceiling, which doubles from 20 ms to a
    // second, and transactions that conflicted together spread over its upper half.
    #[test]
    fn conflict_backoff_spreads_within_its_ceiling() {
        for attempt in 1..=12u32 {
            let ceiling =
                Duration::from_millis(10u64 << attempt.min(7)).min(Duration::from_secs(1));
            let waits: BTreeSet<Duration> = [0, 1, 7, 99, 12_345, u64::MAX]
                .into_iter()
                .map(|random| conflict_backoff(attempt, random))
                .collect();
            assert!(
                waits
                    .iter()
                    .all(|wait| (ceiling / 2..=ceiling).contains(wait)),
                "attempt {attempt}: {waits:?}"
            );
            assert!(waits.len() > 1, "attempt {attempt} spreads: {waits:?}");
        }
    }
}
