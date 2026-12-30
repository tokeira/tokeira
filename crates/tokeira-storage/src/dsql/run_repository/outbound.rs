//! Transaction-local outbound maintenance, finite discovery and exact retirement.
//!
//! All mutable source reads share the transaction writing the effect. Index
//! repair changes operation rows only; it cannot resurrect retired close work.

use std::collections::BTreeMap;

use sqlx::{Row, postgres::PgRow};
use tokeira_kernel::{OperationIncarnation, OperationKey, OperationKind};

use super::{unreadable_rows::Scan, *};
use crate::{
    DeliveryGuard, IntentDescriptor, IntentKey, IntentKind, IntentPayload, IntentRetirement,
    IntentRow, OperationRow, OutboundPage, RecoveryError, ScanBound,
    codec::RunDecodeError,
    dsql::value_parts,
    outbound::close_batch,
    write_budget::{WriteBudget, WriteCost},
};

#[cfg(all(test, feature = "dsql-integration"))]
mod scan_plan_live_tests;

const OPERATION_ROWS: &str = "SELECT source_run_key, kind, initiating_event_id, source_home,
    requested_event_id, attempt, due_at, target_namespace, target_workflow_id
    FROM page JOIN run_operation AS operation USING (source_run_key, kind, initiating_event_id)";

/// Only published sources participate in the bound or its pages. Consume the
/// non-null sequence for each source so the recovery index cannot cover this
/// probe even when many operations refer to the same run.
pub(super) const OPERATION_BOUND: &str =
    "SELECT source_run_key, initiating_event_id FROM run_operation
     WHERE source_home = $1 AND kind = $2
       AND (SELECT transition_seq FROM workflow_hot WHERE run_key = run_operation.source_run_key) IS NOT NULL
     ORDER BY source_run_key DESC, initiating_event_id DESC LIMIT 1";
const INTENT_ROWS: &str = "SELECT source_run_key, intent_id, source_home, close_seq, kind,
    created_at FROM page JOIN run_intent AS intent USING (source_run_key, intent_id)";

pub(super) fn operation_kind(kind: i16) -> Result<OperationKind> {
    Ok(match kind {
        1 => OperationKind::ChildStart,
        2 => OperationKind::ChildRelease,
        3 => OperationKind::ExternalSignal,
        4 => OperationKind::ExternalCancel,
        5 => OperationKind::NexusStart,
        6 => OperationKind::NexusCancel,
        // The kinds count up from one, so a later release's is above these.
        7.. => {
            return Err(codec::UnknownStoredForm {
                kind: "outbound operation kind",
                found: kind.unsigned_abs().into(),
            }
            .into());
        }
        _ => bail!("unknown outbound operation kind {kind}"),
    })
}

pub(super) fn decode_operation(row: PgRow) -> Result<OperationRow> {
    let namespace: Option<Uuid> = row.try_get("target_namespace")?;
    let workflow: Option<String> = row.try_get("target_workflow_id")?;
    let target = match (namespace, workflow) {
        (None, None) => None,
        (Some(ns), Some(wf)) => Some((NamespaceId(ns), WorkflowId(wf))),
        _ => bail!("partial outbound target identity"),
    };
    Ok(OperationRow {
        incarnation: OperationIncarnation {
            key: OperationKey {
                source_run: RunKey(row.try_get("source_run_key")?),
                kind: operation_kind(row.try_get("kind")?)?,
                initiating_event: row.try_get("initiating_event_id")?,
            },
            requested_event: row.try_get("requested_event_id")?,
            attempt: u32::try_from(row.try_get::<i64, _>("attempt")?)?,
        },
        source_home: DsqlRunRepository::shard_id_from_uuid(row.try_get("source_home")?)?,
        due_at: row.try_get("due_at")?,
        target,
    })
}

fn decode_descriptor(row: &PgRow) -> Result<IntentDescriptor> {
    let storage_id: String = row.try_get("intent_id")?;
    let kind = match row.try_get::<i16, _>("kind")? {
        1 => IntentKind::ParentClose,
        2 => IntentKind::ChildResult,
        3 => IntentKind::Successor,
        4 => IntentKind::ChildRelease,
        5 => IntentKind::CloseBatch,
        // As for the operations' kinds above.
        kind @ 6.. => {
            return Err(codec::UnknownStoredForm {
                kind: "outbound intent kind",
                found: kind.unsigned_abs().into(),
            }
            .into());
        }
        kind => bail!("unknown outbound intent kind {kind}"),
    };
    let ordinal = storage_id
        .rsplit('-')
        .next()
        .context("intent ordinal missing")?;
    let key = IntentKey {
        source_run: RunKey(row.try_get("source_run_key")?),
        close_seq: TransitionSeq(convert::u64_from_i64(
            row.try_get("close_seq")?,
            "run_intent.close_seq",
        )?),
        kind,
        ordinal: u32::from_str_radix(ordinal, 16)?,
    };
    anyhow::ensure!(
        key.storage_id() == storage_id,
        "outbound intent key/columns disagree"
    );
    Ok(IntentDescriptor {
        key,
        source_home: DsqlRunRepository::shard_id_from_uuid(row.try_get("source_home")?)?,
        created_at: row.try_get("created_at")?,
    })
}

pub(super) async fn read_source(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    run: RunKey,
) -> Result<Option<WorkflowState>> {
    // Source transition_seq/state_data are non-key columns. FOR UPDATE makes
    // their observed version part of DSQL's commit validation; a plain snapshot
    // read could coexist with parent close and admit a stale destination effect.
    let row = sqlx::query_as::<_, (Vec<u8>, Option<i32>)>(
        "SELECT state_data, state_parts FROM workflow_hot WHERE run_key=$1 FOR UPDATE",
    )
    .bind(run.0)
    .fetch_optional(&mut **tx)
    .await?;
    match row {
        Some((first, parts)) => {
            let bytes = run_value_parts::join_state(tx, run, first, parts).await?;
            Ok(Some(codec::decode_workflow_state(run, &bytes)?))
        }
        None => Ok(None),
    }
}

pub(super) async fn validate_guard(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    guard: DeliveryGuard,
    source_fence: &WriteFence,
    shard_count: u32,
    target: &WorkflowState,
) -> Result<()> {
    // Read both leases in the effect transaction: the source may lose ownership
    // after hydration while the destination remains owned by this node.
    let source_run = match guard {
        DeliveryGuard::Operation { incarnation, .. }
        | DeliveryGuard::CurrentOperation { incarnation, .. } => incarnation.key.source_run,
        DeliveryGuard::Intent(key) | DeliveryGuard::CurrentIntent { key, .. } => key.source_run,
    };
    if let Some(lost) = super::DsqlRunRepository::check_fence(tx, source_fence, source_run).await? {
        return Err(lost.into());
    }
    if let DeliveryGuard::CurrentOperation {
        expected_current, ..
    }
    | DeliveryGuard::CurrentIntent {
        expected_current, ..
    } = guard
    {
        let key = super::DsqlRunRepository::current_execution_key(
            target.namespace_id,
            &target.workflow_id,
        );
        let current: Option<uuid::Uuid> =
            sqlx::query_scalar("SELECT run_key FROM current_execution WHERE key=$1 FOR UPDATE")
                .bind(key)
                .fetch_optional(&mut **tx)
                .await?;
        if current.map(RunKey) != expected_current {
            return Err(RecoveryError::Obsolete.into());
        }
    }
    match guard {
        DeliveryGuard::Operation { incarnation }
        | DeliveryGuard::CurrentOperation { incarnation, .. } => {
            let source = read_source(tx, incarnation.key.source_run)
                .await?
                .ok_or(RecoveryError::Obsolete)?;
            let home = tokeira_types::execution_home_bundle(
                source.namespace_id.0.as_bytes(),
                source.workflow_id.0.as_bytes(),
                shard_count,
            );
            source_fence.ensure_home(home)?;
            if !crate::derive_operations(&source, home)?
                .iter()
                .any(|row| row.incarnation == incarnation)
            {
                return Err(RecoveryError::Obsolete.into());
            }
        }
        DeliveryGuard::Intent(key) | DeliveryGuard::CurrentIntent { key, .. } => {
            let home: Option<uuid::Uuid> = sqlx::query_scalar(
                "SELECT source_home FROM run_intent WHERE source_run_key=$1 AND intent_id=$2 FOR KEY SHARE",
            )
            .bind(key.source_run.0)
            .bind(key.storage_id())
            .fetch_optional(&mut **tx)
            .await?;
            source_fence.ensure_home(super::DsqlRunRepository::shard_id_from_uuid(
                home.ok_or(RecoveryError::Obsolete)?,
            )?)?;
        }
    }
    Ok(())
}

/// Whether `state`'s run can ever hold an `outbound_parent_reference` row.
///
/// [`maintain_parent_reference`] is the only writer that inserts a row, and it
/// inserts the run's own parent, only when [`desired_parent_reference`] names
/// one. A run's parent fields are set when its state is created and never
/// change afterwards, so a run whose state lacks either field never had a row
/// and never will: every other writer only deletes.
pub(super) fn may_hold_parent_reference(state: &WorkflowState) -> bool {
    state.parent_workflow_id.is_some() && state.parent_run_key.is_some()
}

/// The parent reference `state` wants: its parent while `keep` holds, else
/// none. Every reference [`may_hold_parent_reference`] rules out is none here.
pub(super) fn desired_parent_reference(
    state: &WorkflowState,
    keep: bool,
) -> Option<(Uuid, String)> {
    state
        .parent_workflow_id
        .as_ref()
        .filter(|_| keep && state.parent_run_key.is_some())
        .map(|workflow| {
            (
                state.parent_namespace_id.unwrap_or(state.namespace_id).0,
                workflow.0.clone(),
            )
        })
}

pub(super) async fn maintain_parent_reference(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    state: &WorkflowState,
    keep: bool,
) -> Result<()> {
    // Most runs have no parent. Reading for their reference would cost every
    // one of their commits a round trip to find the row that cannot exist.
    if !may_hold_parent_reference(state) {
        return Ok(());
    }
    let parent = desired_parent_reference(state, keep);
    let prior_parent = sqlx::query_as::<_, (Uuid, String)>("SELECT parent_namespace_id,parent_workflow_id FROM outbound_parent_reference WHERE child_run_key=$1")
        .bind(state.run_key.0).fetch_optional(&mut **tx).await?;
    if prior_parent != parent {
        if let Some((namespace, workflow)) = parent {
            sqlx::query("INSERT INTO outbound_parent_reference (child_run_key,parent_namespace_id,parent_workflow_id) VALUES ($1,$2,$3) ON CONFLICT (child_run_key) DO UPDATE SET parent_namespace_id=EXCLUDED.parent_namespace_id,parent_workflow_id=EXCLUDED.parent_workflow_id")
                .bind(state.run_key.0).bind(namespace).bind(workflow).execute(&mut **tx).await?;
        } else {
            sqlx::query("DELETE FROM outbound_parent_reference WHERE child_run_key=$1")
                .bind(state.run_key.0)
                .execute(&mut **tx)
                .await?;
        }
    }
    Ok(())
}

/// What [`maintain_operations`] did to the run's operation rows.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct OperationRows {
    /// It inserted or replaced at least one row.
    pub(super) upserted: bool,
    /// The run holds operation rows once the transaction lands.
    pub(super) remain: bool,
}

/// Plan the run's operation changes with [`close_batch::operation_changes`]
/// and say whether rows remain once they apply: the run wants some, or the
/// budget deferred the delete of an obsolete one. A commit records the answer,
/// so a deferred delete keeps the operation kind in its derived-row record
/// (`dsql-derived-row-record`).
pub(super) fn plan_operations(
    prior: BTreeMap<OperationKey, OperationRow>,
    desired: Vec<OperationRow>,
    used: WriteCost,
    budget: WriteBudget,
) -> (Vec<OperationRow>, Vec<OperationKey>, bool) {
    let wanted = desired
        .iter()
        .map(|row| row.incarnation.key)
        .collect::<std::collections::BTreeSet<_>>();
    let obsolete = prior.keys().filter(|key| !wanted.contains(key)).count();
    let (upserts, deletes) = close_batch::operation_changes(prior, desired, used, budget);
    let remain = !wanted.is_empty() || deletes.len() < obsolete;
    (upserts, deletes, remain)
}

/// Make the run's operation rows and parent reference equal what its state
/// wants. `may_hold` is false only when the run's valid derived-row record
/// rules operation rows out: the run holds none, so the read that would find
/// none is skipped and an empty prior plans every wanted row as an insert, the
/// plan the read would have produced (`dsql-derived-row-record`).
pub(super) async fn maintain_operations(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    written: &mut Written,
    state: &WorkflowState,
    home: ShardId,
    used: WriteCost,
    may_hold: bool,
) -> Result<OperationRows> {
    maintain_parent_reference(tx, state, state.is_open()).await?;
    let prior: BTreeMap<_, _> = if may_hold {
        sqlx::query("SELECT source_run_key, kind, initiating_event_id, source_home, requested_event_id, attempt, due_at, target_namespace, target_workflow_id FROM run_operation WHERE source_run_key=$1")
            .bind(state.run_key.0).fetch_all(&mut **tx).await?
            .into_iter()
            // The rows are read, so one that can't be decoded is this run's damage. A
            // take then passes over the run and leaves its rows as they are.
            .map(|row| {
                decode_operation(row).with_context(|| RunDecodeError {
                    run_key: state.run_key,
                    kind: OPERATIONS.row,
                })
            })
            .collect::<Result<Vec<_>>>()?
            .into_iter()
            .map(|row| (row.incarnation.key, row))
            .collect()
    } else {
        BTreeMap::new()
    };
    let (upserts, deletes, remain) = plan_operations(
        prior,
        crate::derive_operations(state, home)?,
        used,
        WriteBudget::TRANSACTION,
    );
    let upserted = !upserts.is_empty();
    for row in upserts {
        write_operation_row(tx, written, &row).await?;
    }
    delete_operations(tx, deletes).await?;
    Ok(OperationRows { upserted, remain })
}

pub(super) async fn write_operation_row(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    written: &mut Written,
    row: &OperationRow,
) -> Result<()> {
    written.operation(row);
    let key = row.incarnation.key;
    sqlx::query("INSERT INTO run_operation (source_run_key,kind,initiating_event_id,source_home,requested_event_id,attempt,due_at,target_namespace,target_workflow_id)
            VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9) ON CONFLICT (source_run_key,kind,initiating_event_id) DO UPDATE SET
            source_home=EXCLUDED.source_home,requested_event_id=EXCLUDED.requested_event_id,attempt=EXCLUDED.attempt,due_at=EXCLUDED.due_at,
            target_namespace=EXCLUDED.target_namespace,target_workflow_id=EXCLUDED.target_workflow_id")
            .bind(key.source_run.0).bind(key.kind as i16).bind(key.initiating_event)
            .bind(DsqlRunRepository::shard_id_to_uuid(row.source_home)).bind(row.incarnation.requested_event).bind(i64::from(row.incarnation.attempt))
            .bind(row.due_at).bind(row.target.as_ref().map(|(ns, _)| ns.0)).bind(row.target.as_ref().map(|(_, wf)| wf.0.as_str()))
            .execute(&mut **tx).await?;
    Ok(())
}

pub(super) async fn insert_intent(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    written: &mut Written,
    row: &IntentRow,
) -> Result<()> {
    written.intent(row);
    let bytes = crate::outbound::intent_codec::encode(&row.payload)?;
    let parts = value_parts::split(&bytes);
    // No upsert: a conflicting immutable key means the caller failed its source
    // sequence check. Replacing its payload would hide a correctness violation.
    sqlx::query("INSERT INTO run_intent (source_run_key,intent_id,source_home,close_seq,kind,created_at,payload,payload_parts,target_namespace,target_workflow_id)
        VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)")
        .bind(row.key.source_run.0).bind(row.key.storage_id()).bind(DsqlRunRepository::shard_id_to_uuid(row.source_home))
        .bind(convert::i64_from_u64(row.key.close_seq.0, "intent close sequence")?).bind(row.key.kind as i16)
        .bind(row.created_at).bind(parts.first).bind(parts.parts())
        .bind(row.target.as_ref().map(|(ns,_)| ns.0)).bind(row.target.as_ref().map(|(_,wf)| wf.0.as_str()))
        .execute(&mut **tx).await?;
    for (part_no, data) in parts.numbered() {
        sqlx::query("INSERT INTO run_intent_part (source_run_key,intent_id,part_no,data) VALUES ($1,$2,$3,$4)")
            .bind(row.key.source_run.0).bind(row.key.storage_id()).bind(part_no).bind(data).execute(&mut **tx).await?;
    }
    Ok(())
}

/// Author a commit's close intents and maintain its operation rows. Returns
/// whether the run holds operation rows once the commit lands.
/// `may_hold_operations` comes from the run's derived-row record.
pub(super) async fn maintain(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    written: &mut Written,
    transition: &Transition,
    home: ShardId,
    extra_intents: &[IntentRow],
    may_hold_operations: bool,
) -> Result<bool> {
    let state = &transition.next_state;
    let mut intents = extra_intents.to_vec();
    if !state.is_open() && !transition.history_events.is_empty() {
        let prior = read_source(tx, state.run_key).await?;
        intents.extend(crate::derive_close_intents(
            prior.as_ref(),
            transition,
            home,
        )?);
    }
    let intents = close_batch::batch_close(intents, WriteBudget::TRANSACTION)?;
    let used = close_batch::intents_cost(&intents)?;
    for row in intents {
        insert_intent(tx, written, &row).await?;
    }
    Ok(
        maintain_operations(tx, written, state, home, used, may_hold_operations)
            .await?
            .remain,
    )
}

/// Rows of one home that a page of a scan by run and key asks for.
enum PageRange<K> {
    /// Those of one run, after one key and up to another.
    Run(RunKey, Option<K>, Option<K>),
    /// All of the runs after one and before another.
    RunsBetween(Option<RunKey>, RunKey),
}

/// The ranges that together have the rows after one place and up to another.
///
/// DSQL takes `(run, key) > (…)` only for a filter, so a page that named its place in this
/// way would read every earlier row of the home again. It seeks to each of these ranges,
/// as they bound one column of the index at a time.
fn page_ranges<K>(after: Option<(RunKey, K)>, (end, last): (RunKey, K)) -> Vec<PageRange<K>> {
    match after {
        Some((run, key)) if run == end => vec![PageRange::Run(run, Some(key), Some(last))],
        // The place is behind the end, and no run is in this range.
        Some((run, _)) if run > end => vec![PageRange::RunsBetween(Some(run), end)],
        Some((run, key)) => vec![
            PageRange::Run(run, Some(key), None),
            PageRange::RunsBetween(Some(run), end),
            PageRange::Run(end, None, Some(last)),
        ],
        None => vec![
            PageRange::RunsBetween(None, end),
            PageRange::Run(end, None, Some(last)),
        ],
    }
}

/// The first `limit` rows of `ranges` by their run and their `key`.
///
/// Each range has the whole limit, so a page is short only if all of them together have
/// fewer rows, and never because the run where it begins is finished. As for a page of a
/// queue (`workflow_dispatch::queue_page_query`), the ranges read what the index has, and
/// only the page's own rows are then looked up by their primary key. If the ranges read
/// whole rows, the planner could prefer the primary key, which leads over the rows of
/// other homes.
///
/// `keys` begins a range: it selects the columns of the primary key, and ends in a
/// condition. `rows` selects the whole rows of `page`.
fn page_query<K>(
    ranges: Vec<PageRange<K>>,
    key: &str,
    limit: i64,
    keys: impl Fn(&mut sqlx::QueryBuilder<sqlx::Postgres>),
    rows: &str,
) -> sqlx::QueryBuilder<sqlx::Postgres>
where
    K: for<'q> sqlx::Encode<'q, sqlx::Postgres> + sqlx::Type<sqlx::Postgres>,
{
    let order = format!(" ORDER BY source_run_key,{key}");
    let mut query = sqlx::QueryBuilder::new("WITH page AS MATERIALIZED (SELECT * FROM (");
    for (at, range) in ranges.into_iter().enumerate() {
        query.push(if at == 0 { "(" } else { " UNION ALL (" });
        keys(&mut query);
        match range {
            PageRange::Run(run, after, last) => {
                query.push(" AND source_run_key=").push_bind(run.0);
                for (comparison, bound) in [(">", after), ("<=", last)] {
                    if let Some(bound) = bound {
                        query.push(format_args!(" AND {key}{comparison}"));
                        query.push_bind(bound);
                    }
                }
            }
            PageRange::RunsBetween(after, end) => {
                if let Some(after) = after {
                    query.push(" AND source_run_key>").push_bind(after.0);
                }
                query.push(" AND source_run_key<").push_bind(end.0);
            }
        }
        query.push(&order).push(" LIMIT ").push_bind(limit);
        query.push(")");
    }
    query.push(") AS ranges").push(&order);
    query.push(" LIMIT ").push_bind(limit).push(") ");
    query.push(rows).push(&order);
    query
}

/// Keep the source check in the same snapshot as the operation and apply
/// it before the page limit so unpublished sources cannot truncate a page.
pub(super) fn operation_page_query(
    home: ShardId,
    kind: OperationKind,
    after: Option<OperationKey>,
    end: OperationKey,
    limit: i64,
) -> sqlx::QueryBuilder<sqlx::Postgres> {
    let place = |key: OperationKey| (key.source_run, key.initiating_event);
    let ranges = page_ranges(after.map(place), place(end));
    let keys = |query: &mut sqlx::QueryBuilder<sqlx::Postgres>| {
        query
            .push("SELECT source_run_key,kind,initiating_event_id FROM run_operation WHERE source_home=")
            .push_bind(DsqlRunRepository::shard_id_to_uuid(home))
            .push(" AND kind=")
            .push_bind(kind as i16)
            .push(" AND (SELECT transition_seq FROM workflow_hot WHERE run_key = run_operation.source_run_key) IS NOT NULL");
    };
    page_query(ranges, "initiating_event_id", limit, keys, OPERATION_ROWS)
}

/// The intents of `home` by their stored key, after one place and up to another.
fn intent_page_query(
    home: ShardId,
    after: Option<(RunKey, String)>,
    end: IntentKey,
    limit: i64,
) -> sqlx::QueryBuilder<sqlx::Postgres> {
    let ranges = page_ranges(after, (end.source_run, end.storage_id()));
    let keys = |query: &mut sqlx::QueryBuilder<sqlx::Postgres>| {
        query
            .push("SELECT source_run_key,intent_id FROM run_intent WHERE source_home=")
            .push_bind(DsqlRunRepository::shard_id_to_uuid(home));
    };
    page_query(ranges, "intent_id", limit, keys, INTENT_ROWS)
}

const OPERATIONS: Scan<OperationKey, OperationRow> = Scan {
    name: "outbound operations",
    row: "run_operation row",
    run_column: "source_run_key",
    place: |row| {
        Ok(OperationKey {
            source_run: RunKey(row.try_get("source_run_key")?),
            kind: operation_kind(row.try_get("kind")?)?,
            initiating_event: row.try_get("initiating_event_id")?,
        })
    },
    decode: decode_operation,
};

/// Its place is the stored key: an intent that can't be decoded has no [`IntentKey`].
const INTENTS: Scan<(RunKey, String), IntentDescriptor> = Scan {
    name: "close intents",
    row: "run_intent row",
    run_column: "source_run_key",
    place: |row| {
        Ok((
            RunKey(row.try_get("source_run_key")?),
            row.try_get("intent_id")?,
        ))
    },
    decode: |row| decode_descriptor(&row),
};

/// A key after every intent of `run` that can be decoded, for the bound of a scan.
fn after_intents_of(run: RunKey) -> IntentKey {
    IntentKey {
        source_run: run,
        close_seq: TransitionSeq(u64::MAX),
        kind: IntentKind::CloseBatch,
        ordinal: u32::MAX,
    }
}

impl DsqlRunRepository {
    pub(super) async fn do_read_operation_page(
        &self,
        home: ShardId,
        kind: OperationKind,
        bound: ScanBound<OperationKey>,
        after: Option<OperationKey>,
        limit: usize,
    ) -> Result<OutboundPage<OperationKey, OperationRow>> {
        crate::outbound::validate_page_limit(limit)?;
        let mut permit = self.director.acquire(DbClass::Read).await?;
        // The last row only says where the scan ends, so it needs no snapshot with the
        // page, and most looks end here after one statement. A row that is written before
        // the page is read is either up to that end and in the page, or behind it and in
        // the next scan.
        let through = match bound {
            ScanBound::Through(key) => Some(key),
            ScanBound::Capture => sqlx::query_as::<_, (Uuid, i64)>(OPERATION_BOUND)
                .bind(Self::shard_id_to_uuid(home))
                .bind(kind as i16)
                .fetch_optional(permit.connection()?)
                .await?
                .map(|(source, initiating_event)| OperationKey {
                    source_run: RunKey(source),
                    kind,
                    initiating_event,
                }),
        };
        let Some(end) = through else {
            return Ok(OutboundPage {
                through,
                rows: Vec::new(),
            });
        };
        let mut tx = permit.begin_read_only().await?;
        let query = |after, limit| operation_page_query(home, kind, after, end, limit);
        let page = self.filled_page(&mut tx, &OPERATIONS, after, limit, query);
        let rows = page.await?;
        tx.commit().await?;
        Ok(OutboundPage { through, rows })
    }

    pub(super) async fn do_read_intent_page(
        &self,
        home: ShardId,
        bound: ScanBound<IntentKey>,
        after: Option<IntentKey>,
        limit: usize,
    ) -> Result<OutboundPage<IntentKey, IntentDescriptor>> {
        crate::outbound::validate_page_limit(limit)?;
        let mut permit = self.director.acquire(DbClass::Read).await?;
        // Outside the page's transaction, as for a page of operations.
        let through = match bound {
            ScanBound::Through(key) => Some(key),
            ScanBound::Capture => sqlx::query("SELECT source_run_key,intent_id,source_home,close_seq,kind,created_at FROM run_intent WHERE source_home=$1 ORDER BY source_run_key DESC,intent_id DESC LIMIT 1")
                .bind(Self::shard_id_to_uuid(home)).fetch_optional(permit.connection()?).await?
                .map(|last| {
                    let (source_run, _) = (INTENTS.place)(&last)?;
                    let last = self.readable_rows(&INTENTS, vec![last])?;
                    // An intent that can't be decoded names no key. Its run may still have others.
                    anyhow::Ok(last.first().map_or_else(|| after_intents_of(source_run), |row| row.key))
                })
                .transpose()?,
        };
        let Some(end) = through else {
            return Ok(OutboundPage {
                through,
                rows: Vec::new(),
            });
        };
        let mut tx = permit.begin_read_only().await?;
        let after = after.map(|key| (key.source_run, key.storage_id()));
        let query = |after, limit| intent_page_query(home, after, end, limit);
        let page = self.filled_page(&mut tx, &INTENTS, after, limit, query);
        let rows = page.await?;
        tx.commit().await?;
        Ok(OutboundPage { through, rows })
    }

    pub(super) async fn do_load_intent(&self, key: IntentKey) -> Result<Option<IntentRow>> {
        let mut permit = self.director.acquire(DbClass::Read).await?;
        let mut tx = permit.begin_read_only().await?;
        let row = load_intent(&mut tx, key).await?;
        tx.commit().await?;
        Ok(row)
    }

    pub(super) async fn do_reconcile_outbound_run(
        &self,
        home: ShardId,
        run: RunKey,
        fence: WriteFence,
    ) -> Result<()> {
        fence.ensure_home(home)?;
        let mut permit = self.director.acquire(DbClass::Maintenance).await?;
        let mut tx = permit.begin().await?;
        if let Some(lost) = Self::check_fence(&mut tx, &fence, run).await? {
            return Err(lost.into());
        }
        let mut written = Written::default();
        if let Some(state) = read_source(&mut tx, run).await? {
            self.check_repaired_state(&state, home)?;
            // The source read doesn't bring back the derived-row record, so an
            // upsert forgets it whatever it says. Reconciliation upserts only
            // rows that differ from what the stored state wants, which a commit
            // under the same derivation already wrote, so this rarely writes
            // (`dsql-derived-row-record` Requirement 3.5).
            let used = WriteCost::default();
            if maintain_operations(&mut tx, &mut written, &state, home, used, true)
                .await?
                .upserted
            {
                super::derived_record::forget(&mut tx, run).await?;
            }
        } else {
            let rows = sqlx::query_as::<_, (i16, i64)>(
                "SELECT kind,initiating_event_id FROM run_operation
                 WHERE source_run_key=$1 AND source_home=$2
                 ORDER BY kind,initiating_event_id LIMIT $3",
            )
            .bind(run.0)
            .bind(Self::shard_id_to_uuid(home))
            .bind(i64::try_from(WriteBudget::TRANSACTION.rows)?)
            .fetch_all(&mut *tx)
            .await?;
            let keys = rows
                .into_iter()
                .map(|(kind, initiating_event)| {
                    Ok(OperationKey {
                        source_run: run,
                        kind: operation_kind(kind).with_context(|| RunDecodeError {
                            run_key: run,
                            kind: OPERATIONS.row,
                        })?,
                        initiating_event,
                    })
                })
                .collect::<Result<Vec<_>>>()?;
            delete_operations(&mut tx, keys).await?;
        }
        commit_and_tell(tx, &self.wakes, written).await?;
        Ok(())
    }

    /// Replace only the captured batch key under its original source fence.
    pub(super) async fn do_expand_close_batch(
        &self,
        key: IntentKey,
        fence: WriteFence,
    ) -> Result<bool> {
        let mut permit = self.director.acquire(DbClass::Maintenance).await?;
        let mut tx = permit.begin().await?;
        if let Some(lost) = Self::check_fence(&mut tx, &fence, key.source_run).await? {
            return Err(lost.into());
        }
        let Some(batch) = load_intent(&mut tx, key).await? else {
            tx.commit().await?;
            return Ok(false);
        };
        fence.ensure_home(batch.source_home)?;
        let rows = close_batch::expansion(&batch, WriteBudget::TRANSACTION)?;
        let mut written = Written::default();
        for row in rows {
            insert_intent(&mut tx, &mut written, &row).await?;
        }
        // Concurrent expanders both delete this exact key, so OCC permits only
        // one page to commit. A retry of a committed key observes absence.
        delete_intent(&mut tx, key).await?;
        commit_and_tell(tx, &self.wakes, written).await?;
        Ok(true)
    }

    pub(super) async fn do_retire_intent(
        &self,
        proof: IntentRetirement,
        fence: WriteFence,
    ) -> Result<bool> {
        if proof.key.kind == IntentKind::Successor {
            return Err(RecoveryError::InvalidPreparation(
                "successor intent retires only with its publication",
            )
            .into());
        }
        let mut permit = self.director.acquire(DbClass::Maintenance).await?;
        let mut tx = permit.begin().await?;
        if let Some(lost) = Self::check_fence(&mut tx, &fence, proof.key.source_run).await? {
            return Err(lost.into());
        }
        let home: Option<Uuid> = sqlx::query_scalar(
            "SELECT source_home FROM run_intent WHERE source_run_key=$1 AND intent_id=$2",
        )
        .bind(proof.key.source_run.0)
        .bind(proof.key.storage_id())
        .fetch_optional(&mut *tx)
        .await?;
        if let Some(home) = home {
            fence.ensure_home(Self::shard_id_from_uuid(home)?)?;
        }
        // Source sequence is intentionally NOT changed. Intent retirement is an
        // exact fenced maintenance write; later run repair cannot recreate it.
        let deleted = delete_intent(&mut tx, proof.key).await?;
        tx.commit().await?;
        Ok(deleted)
    }
}

pub(super) async fn load_intent(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    key: IntentKey,
) -> Result<Option<IntentRow>> {
    let row = sqlx::query("SELECT source_run_key,intent_id,source_home,close_seq,kind,created_at,payload,payload_parts,target_namespace,target_workflow_id FROM run_intent WHERE source_run_key=$1 AND intent_id=$2")
            .bind(key.source_run.0).bind(key.storage_id()).fetch_optional(&mut **tx).await?;
    let Some(row) = row else {
        return Ok(None);
    };
    let descriptor = decode_descriptor(&row)?;
    let count: i32 = row.try_get("payload_parts")?;
    anyhow::ensure!(count >= 1, "invalid intent part count");
    let parts = sqlx::query_as::<_, (i32, Vec<u8>)>("SELECT part_no,data FROM run_intent_part WHERE source_run_key=$1 AND intent_id=$2 ORDER BY part_no")
            .bind(key.source_run.0).bind(key.storage_id()).fetch_all(&mut **tx).await?;
    let bytes = value_parts::join(
        || format!("run_intent {key:?}"),
        row.try_get("payload")?,
        (count > 1).then_some(count),
        parts,
    )?;
    let payload = decode_intent_payload(key, descriptor.key, &bytes)?;
    Ok(Some(IntentRow {
        key,
        source_home: descriptor.source_home,
        created_at: descriptor.created_at,
        target: match (
            row.try_get::<Option<Uuid>, _>("target_namespace")?,
            row.try_get::<Option<String>, _>("target_workflow_id")?,
        ) {
            (Some(ns), Some(wf)) => Some((NamespaceId(ns), WorkflowId(wf))),
            (None, None) => None,
            _ => bail!("partial intent target identity"),
        },
        payload,
    }))
}

fn decode_intent_payload(
    key: IntentKey,
    stored_key: IntentKey,
    bytes: &[u8],
) -> Result<IntentPayload> {
    let payload = crate::outbound::intent_codec::decode(bytes)?;
    let expected_kind = match &payload {
        IntentPayload::ParentClose { .. } => IntentKind::ParentClose,
        IntentPayload::ChildResult { .. } => IntentKind::ChildResult,
        IntentPayload::Successor { .. } => IntentKind::Successor,
        IntentPayload::ChildRelease { .. } => IntentKind::ChildRelease,
        IntentPayload::CloseBatch { .. } => IntentKind::CloseBatch,
    };
    anyhow::ensure!(
        key == stored_key && key.kind == expected_kind,
        "outbound intent payload/key mismatch"
    );
    Ok(payload)
}

async fn delete_operations(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    keys: Vec<OperationKey>,
) -> Result<()> {
    for key in keys {
        sqlx::query(
            "DELETE FROM run_operation
            WHERE source_run_key=$1 AND kind=$2 AND initiating_event_id=$3",
        )
        .bind(key.source_run.0)
        .bind(key.kind as i16)
        .bind(key.initiating_event)
        .execute(&mut **tx)
        .await?;
    }
    Ok(())
}

async fn delete_intent(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    key: IntentKey,
) -> Result<bool> {
    sqlx::query("DELETE FROM run_intent_part WHERE source_run_key=$1 AND intent_id=$2")
        .bind(key.source_run.0)
        .bind(key.storage_id())
        .execute(&mut **tx)
        .await?;
    Ok(
        sqlx::query("DELETE FROM run_intent WHERE source_run_key=$1 AND intent_id=$2")
            .bind(key.source_run.0)
            .bind(key.storage_id())
            .execute(&mut **tx)
            .await?
            .rows_affected()
            != 0,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::outbound::intent_codec::tests::released_successor;

    #[test]
    fn dsql_reads_released_successor_and_checks_its_key() {
        let key = IntentKey {
            source_run: RunKey(Uuid::from_u128(1)),
            close_seq: TransitionSeq(2),
            kind: IntentKind::Successor,
            ordinal: 0,
        };
        let bytes = released_successor();
        let IntentPayload::Successor { start } = decode_intent_payload(key, key, &bytes).unwrap()
        else {
            panic!("expected a successor")
        };
        assert_eq!(start.workflow_id.0, "chain");
        assert!(start.advice_policy.target_version_changed_enabled);
        let info = start.inherited_versioning_info.unwrap();
        assert_eq!(info.revision_number, 42);
        assert_eq!(
            (info.last_notified_revision, info.declined_revision),
            (0, 0)
        );
        let wrong = IntentKey {
            kind: IntentKind::ChildResult,
            ..key
        };
        assert!(decode_intent_payload(wrong, wrong, &bytes).is_err());
        assert!(decode_intent_payload(key, wrong, &bytes).is_err());
    }
}
