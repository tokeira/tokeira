//! Small fenced repair transactions serialize against the run's authoritative row.
//! Continuations carry an observed sequence, never decoded state from another
//! transaction. Stale pages restart from wanted slots before removing old ones.

use std::collections::BTreeMap;

use sqlx::{Row, postgres::PgRow};

use super::*;
use crate::{
    ActivityRepairCursor, ActivityRepairPage, ActivityRepairPhase,
    activity_dispatch::{activity_repair_continuation, activity_repair_fits},
    codec::RunDecodeError,
};

/// Compare the observed incarnation as well as its raw identity/home. DSQL OCC
/// also validates the read snapshot at commit, protecting replacements that only
/// change routing metadata while retaining these incarnation coordinates.
async fn delete_observed(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    row: &PgRow,
) -> Result<()> {
    sqlx::query(
        "DELETE FROM activity_dispatch WHERE key=$1 AND run_key=$2 AND activity_id=$3
        AND shard_id=$4 AND schedule_event_id=$5 AND attempt=$6 AND stamp=$7",
    )
    .bind(row.try_get::<Uuid, _>("key")?)
    .bind(row.try_get::<Uuid, _>("run_key")?)
    .bind(row.try_get::<String, _>("activity_id")?)
    .bind(row.try_get::<Uuid, _>("shard_id")?)
    .bind(row.try_get::<i64, _>("schedule_event_id")?)
    .bind(row.try_get::<i32, _>("attempt")?)
    .bind(row.try_get::<i64, _>("stamp")?)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

impl DsqlRunRepository {
    pub(super) async fn do_validate_activity_start_observation(
        &self,
        observed: &WorkflowState,
        activity_id: &str,
        home: ShardId,
        fence: &WriteFence,
    ) -> Result<bool> {
        fence.ensure_home(home)?;
        crate::read_probe::logical(observed.run_key);
        let mut permit = self.director.acquire(DbClass::Read).await?;
        crate::read_probe::sql(observed.run_key, "sql/begin-activity-observation");
        let mut tx = permit.begin().await?;
        if matches!(fence, WriteFence::Lease(_)) {
            crate::read_probe::sql(observed.run_key, "sql/activity-observation-fence");
        }
        if let Some(lost) = Self::check_fence(&mut tx, fence, observed.run_key).await? {
            tx.rollback().await?;
            return Err(lost.into());
        }
        // FOR UPDATE validates this observation against resolution/control
        // writers at commit; the fence key-share similarly orders a takeover.
        // The transaction changes neither the row nor its transition sequence.
        crate::read_probe::sql(observed.run_key, "sql/activity-observation-state");
        let hot = sqlx::query_as::<_, (Uuid, Vec<u8>, Option<i32>)>(
            "SELECT shard_id, state_data, state_parts FROM workflow_hot WHERE run_key=$1 FOR UPDATE",
        )
        .bind(observed.run_key.0)
        .fetch_optional(&mut *tx)
        .await?;
        let matches = if let Some((stored_home, first, parts)) = hot {
            // As for a repair: every commit writes the home of the run's workflow.
            RunDecodeError::unless(
                stored_home == Self::shard_id_to_uuid(home),
                observed.run_key,
                "it is in another shard than its workflow",
            )?;
            let bytes =
                super::run_value_parts::join_state(&mut tx, observed.run_key, first, parts).await?;
            let current = codec::decode_workflow_state(observed.run_key, &bytes)?;
            crate::activity_dispatch::activity_start_observation_matches(
                observed,
                &current,
                activity_id,
            )
        } else {
            false
        };
        #[cfg(all(test, feature = "dsql-integration"))]
        pause_point::reached(pause_point::PauseKey::ActivityObservation(observed.run_key)).await;
        crate::read_probe::sql(observed.run_key, "sql/commit-activity-observation");
        tx.commit().await?;
        Ok(matches)
    }

    pub(super) async fn do_reconcile_activity_dispatch_page(
        &self,
        home: ShardId,
        run: RunKey,
        after: Option<ActivityRepairCursor>,
        fence: &WriteFence,
    ) -> Result<ActivityRepairPage> {
        fence.ensure_home(home)?;
        let mut permit = self.director.acquire(DbClass::Maintenance).await?;
        let mut tx = permit.begin().await?;
        let mut written = Written::default();
        if let Some(lost) = Self::check_fence(&mut tx, fence, run).await? {
            tx.rollback().await?;
            return Err(lost.into());
        }
        // Use the same locking key as every ordinary transition. Parts must be
        // hydrated inside this snapshot, after the hot row has been serialized.
        let hot = sqlx::query_as::<_, (Uuid, i64, Vec<u8>, Option<i32>, Option<i16>, Option<i64>)>(
            "SELECT shard_id, transition_seq, state_data, state_parts, derived_kinds, \
             derived_kinds_seq FROM workflow_hot WHERE run_key=$1 FOR UPDATE",
        )
        .bind(run.0)
        .fetch_optional(&mut *tx)
        .await?;
        let mut record = None;
        let state = if let Some((stored_home, seq, first, parts, kinds, kinds_seq)) = hot {
            record = super::derived_record::read_record(seq, kinds, kinds_seq);
            // What the row and its state say of the run agrees after every commit. Where
            // it doesn't, no repeat helps, and only this run may be given up.
            RunDecodeError::unless(
                stored_home == Self::shard_id_to_uuid(home),
                run,
                "it is in another shard than its activities",
            )?;
            let bytes = super::run_value_parts::join_state(&mut tx, run, first, parts).await?;
            let state = codec::decode_workflow_state(run, &bytes)?;
            self.check_repaired_state(&state, home)?;
            RunDecodeError::unless(
                u64::try_from(seq).is_ok_and(|seq| seq == state.transition_seq.0),
                run,
                "its state is of another transition",
            )?;
            Some(state)
        } else {
            None
        };
        let mut cursor =
            ActivityRepairCursor::resume(after, state.as_ref().map(|state| state.transition_seq));
        let wanted = state
            .as_ref()
            .map(|state| crate::derive_activity_dispatch(state, home))
            .transpose()?
            .unwrap_or_default();
        let limit = crate::ACTIVITY_DISPATCH_PAGE_LIMIT as usize;
        let (keys, observed) = match cursor.phase {
            ActivityRepairPhase::Wanted => {
                let keys = wanted
                    .keys()
                    .copied()
                    .filter(|key| cursor.after.is_none_or(|after| *key > after))
                    .take(limit)
                    .collect::<Vec<_>>();
                let observed = if keys.is_empty() {
                    Vec::new()
                } else {
                    let mut query = sqlx::QueryBuilder::<sqlx::Postgres>::new("SELECT ");
                    query
                        .push(super::activity_dispatch::COLUMNS)
                        .push(" FROM activity_dispatch WHERE key = ANY(")
                        .push_bind(&keys)
                        .push(")");
                    query.build().fetch_all(&mut *tx).await?
                };
                (keys, observed)
            }
            ActivityRepairPhase::Existing => {
                let observed =
                    super::activity_dispatch::existing_page(&mut tx, run, cursor.after).await?;
                let keys = observed
                    .iter()
                    .map(|row| row.try_get::<Uuid, _>("key"))
                    .collect::<std::result::Result<Vec<_>, _>>()?;
                (keys, observed)
            }
        };
        let observed = observed
            .into_iter()
            .map(|row| Ok((row.try_get::<Uuid, _>("key")?, row)))
            .collect::<Result<BTreeMap<_, _>>>()?;
        let mut exhausted = keys.len() < limit;
        let mut bytes = 0;
        let mut examined = 0;
        let mut changed = 0;
        let mut upserted = false;
        for key in keys {
            let physical = observed.get(&key);
            if let Some(row) = physical {
                let raw_run: Uuid = row.try_get("run_key")?;
                let raw_id: String = row.try_get("activity_id")?;
                RunDecodeError::unless(
                    raw_run == run.0 && key == crate::activity_dispatch_key(run, &raw_id),
                    run,
                    "an activity's row is under the key of another",
                )?;
                if let Some(desired) = wanted.get(&key) {
                    RunDecodeError::unless(
                        desired.incarnation.activity_id == raw_id,
                        run,
                        "two activities have the same key",
                    )?;
                }
                if state.is_none() {
                    let stored_home: Uuid = row.try_get("shard_id")?;
                    RunDecodeError::unless(
                        stored_home == Self::shard_id_to_uuid(home),
                        run,
                        "an activity without a run is in another shard",
                    )?;
                }
            }
            let desired = wanted.get(&key);
            let unchanged = match (physical, desired) {
                (Some(physical), Some(desired)) => {
                    super::activity_dispatch::decode(physical).ok().as_ref() == Some(desired)
                }
                (None, None) => true,
                _ => false,
            };
            if !unchanged {
                let cost = desired
                    .map(crate::ActivityDispatchRow::write_cost)
                    .transpose()?
                    .unwrap_or(crate::write_budget::WriteCost::DELETE);
                if !activity_repair_fits(bytes, cost)? {
                    exhausted = false;
                    break;
                }
                bytes += cost.bytes;
                if let Some(row) = desired {
                    super::activity_dispatch::upsert(&mut tx, &mut written, row).await?;
                    upserted = true;
                } else if let Some(row) = physical {
                    delete_observed(&mut tx, row).await?;
                }
                changed += 1;
            }
            cursor.after = Some(key);
            examined += 1;
        }
        // The record was read in the hot-row lock with the state, so a valid
        // one that rules these rows out came from the commit that wrote this
        // state and derived none from it. Inserting one anyway (a release whose
        // derivation differs) must not leave the record claiming the run holds
        // none (`dsql-derived-row-record` Requirement 3). Deletes leave it as is.
        if upserted
            && super::derived_record::must_forget(
                record,
                super::derived_record::DerivedKinds::ACTIVITY_DISPATCH,
            )
        {
            super::derived_record::forget(&mut tx, run).await?;
        }
        #[cfg(all(test, feature = "dsql-integration"))]
        pause_point::reached(pause_point::PauseKey::ActivityRepair(run)).await;
        commit_and_tell(tx, &self.wakes, written).await?;
        Ok(ActivityRepairPage {
            continuation: activity_repair_continuation(cursor, exhausted),
            examined,
            changed,
        })
    }
}
