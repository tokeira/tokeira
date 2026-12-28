//! The runs whose Text values the background pass couldn't restore: what an operator
//! sees of them, and their repair once the operator has brought their data back.
//!
//! A repair does for one run what the pass does, from the same data under the same
//! guard. It can't set, blank or force a value, so a run whose data is still missing
//! stays recorded. Both the status and the repair work while nodes serve.

use std::collections::{BTreeMap, btree_map::Entry};

use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use tokeira_storage::{ProjectionRecord, dsql::codec, schema_contract::sha256_hex};
use tracing::warn;
use uuid::Uuid;

use super::{
    Version,
    attributes::CurrentRun,
    upgrade::{Fault, Stored, reason},
    visibility_pass::{Guarded, Need, RebuildStore, Registrations, Settled, look, settle},
};

/// The answer for a run that was published again after its record was printed. That
/// publication removed the record and stored every value.
const MOVED: &str = "moved";

/// One run whose Text values couldn't be restored: a row of `visibility_unresolved`.
///
/// It stays in lists and matches every filter but one on its Text attributes. The next
/// publication of the run removes the record.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, sqlx::FromRow)]
#[serde(deny_unknown_fields)]
pub struct UnresolvedRun {
    pub namespace_id: Uuid,
    pub run_key: Uuid,
    /// 0 for a workflow run, or the component's archetype.
    pub archetype_id: i64,
    /// The workflow's ID, or the component's business ID.
    pub workflow_id: String,
    pub run_id: Uuid,
    /// With `source_transition_seq`, the published version that was looked at.
    pub authority_epoch: i64,
    pub source_transition_seq: i64,
    /// Why, as `docs/operations/visibility-upgrade.md` explains it.
    pub reason: String,
}

impl UnresolvedRun {
    /// The publication that the record is about.
    pub(super) fn publication(&self) -> CurrentRun {
        CurrentRun {
            namespace_id: self.namespace_id,
            archetype_id: self.archetype_id,
            run_key: self.run_key,
            version: Version {
                epoch: self.authority_epoch,
                seq: self.source_transition_seq,
            },
        }
    }
}

/// How far the background pass is and which runs it couldn't complete.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct VisibilityStatus {
    /// Whether the pass has reached every run. Text then matches words in order.
    pub complete: bool,
    pub unresolved_count: usize,
    pub unresolved: Vec<UnresolvedRun>,
}

/// What a repair does with a run.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum VisibilityRepairAction {
    /// The run was published again, or its data still can't be used.
    None,
    /// The run's rows are complete, so only its record goes.
    RemoveRecord,
    WriteOrderedWords,
    RestoreValues,
    /// The run's data is newer than what is published, so that is published.
    PublishNewerImage,
}

/// A repair of one run, planned or done.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct RepairedRun {
    pub run: UnresolvedRun,
    /// `restorable`, `moved`, or the reason why the run's values still can't be
    /// restored.
    pub found: &'static str,
    pub action: VisibilityRepairAction,
    /// What an apply came to: `repaired`, `moved`, or the reason that is left.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub result: Option<&'static str>,
}

/// A repair of the runs in one file, planned or done.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct VisibilityRepair {
    /// Covers the records and everything that was read about their runs. An apply
    /// repeats those reads and goes on only if they give the same.
    pub plan_digest: String,
    pub runs: Vec<RepairedRun>,
}

/// The status, its records read a page at a time.
pub(super) async fn status(store: &dyn RebuildStore) -> Result<VisibilityStatus> {
    let complete = store.marker().await?.complete;
    let mut unresolved: Vec<UnresolvedRun> = Vec::new();
    loop {
        let after = unresolved.last().map(|run| (run.namespace_id, run.run_key));
        let page = store.records(after).await?;
        if page.is_empty() {
            return Ok(VisibilityStatus {
                complete,
                unresolved_count: unresolved.len(),
                unresolved,
            });
        }
        unresolved.extend(page);
    }
}

/// Plan the repair of `runs`, or do it if `approved` is the digest of the present plan.
///
/// Each run is repaired on its own, fenced by the version in its record. A run without
/// a record is refused, because then nothing says that it needs a repair.
pub(super) async fn repair(
    store: &dyn RebuildStore,
    runs: &[UnresolvedRun],
    approved: Option<&str>,
) -> Result<VisibilityRepair> {
    let mut runs: Vec<_> = runs.to_vec();
    runs.sort_by_key(|run| (run.namespace_id, run.run_key));
    for pair in runs.windows(2) {
        ensure!(
            (pair[0].namespace_id, pair[0].run_key) != (pair[1].namespace_id, pair[1].run_key),
            "run {} is in the file twice",
            pair[0].run_key
        );
    }
    let mut registrations = BTreeMap::new();
    let mut planned = Vec::new();
    let mut read = Vec::new();
    for run in runs {
        if let Entry::Vacant(unread) = registrations.entry(run.namespace_id) {
            unread.insert(store.registrations(run.namespace_id).await?);
        }
        let plan = examine(store, &registrations[&run.namespace_id], &run)
            .await
            .with_context(|| format!("plan the repair of run {}", run.run_key))?;
        read.push(codec::encode(&(
            &run,
            plan.found,
            &plan.stored,
            &plan.evidence,
        ))?);
        planned.push(RepairedRun {
            run,
            found: plan.found,
            action: plan.action,
            result: None,
        });
    }
    let mut repair = VisibilityRepair {
        plan_digest: sha256_hex(&codec::encode(&read)?),
        runs: planned,
    };
    let Some(approved) = approved else {
        return Ok(repair);
    };
    ensure!(
        approved == repair.plan_digest,
        "the runs or their data have changed since the plan with this digest. \
         Make a new plan and review it."
    );
    for item in &mut repair.runs {
        item.result = Some(if item.found == MOVED {
            MOVED
        } else {
            repair_run(store, &registrations[&item.run.namespace_id], &item.run).await
        });
    }
    Ok(repair)
}

/// Repair one run, and answer what an apply reports for it. A call that fails leaves
/// the record as it is, so the command can be given again.
async fn repair_run(
    store: &dyn RebuildStore,
    registrations: &Registrations,
    recorded: &UnresolvedRun,
) -> &'static str {
    let run = recorded.publication();
    let failed = match settle(store, registrations, &run).await {
        Ok(Settled::Moved) => return MOVED,
        Ok(_) => return "repaired",
        // The record says what is wrong now, which can differ from what was wrong
        // before the operator's work.
        Err(Fault::Finding(reason)) if reason != recorded.reason => {
            match store.record(&run, reason).await {
                Ok(Guarded::Done) => return reason,
                Ok(Guarded::Moved) => return MOVED,
                Err(error) => error,
            }
        }
        Err(Fault::Finding(reason)) => return reason,
        Err(Fault::Failed(error)) => error,
    };
    warn!(
        namespace_id = %run.namespace_id,
        run_key = %run.run_key,
        error = %format_args!("{failed:#}"),
        "a run couldn't be repaired"
    );
    reason::READ_FAILED
}

/// What a plan found out about a run.
struct Examined {
    found: &'static str,
    action: VisibilityRepairAction,
    stored: Option<Stored>,
    evidence: Option<ProjectionRecord>,
}

impl Examined {
    fn without_action(found: &'static str) -> Self {
        Self {
            found,
            action: VisibilityRepairAction::None,
            stored: None,
            evidence: None,
        }
    }
}

async fn examine(
    store: &dyn RebuildStore,
    registrations: &Registrations,
    given: &UnresolvedRun,
) -> Result<Examined> {
    let run = given.publication();
    let Some(recorded) = store.recorded(run.namespace_id, run.run_key).await? else {
        let moved = store
            .published(&run)
            .await?
            .is_some_and(|row| row.version != run.version);
        ensure!(
            moved,
            "the run has no record, so there is nothing to repair"
        );
        return Ok(Examined::without_action(MOVED));
    };
    if recorded.publication().version != run.version {
        return Ok(Examined::without_action(MOVED));
    }
    ensure!(
        recorded == *given,
        "the run's record differs from the one in the file. Print the status again."
    );
    let look = match look(store, registrations, &run).await {
        Ok(look) => look,
        Err(Fault::Finding(reason)) => return Ok(Examined::without_action(reason)),
        Err(Fault::Failed(error)) => return Err(error),
    };
    let evidence = look.evidence().cloned();
    let action = match look.need {
        Need::Moved => return Ok(Examined::without_action(MOVED)),
        Need::Publish(_) => VisibilityRepairAction::PublishNewerImage,
        Need::Rows(missing) if missing.is_empty() => VisibilityRepairAction::RemoveRecord,
        Need::Rows(missing) if missing.values.values.is_empty() => {
            VisibilityRepairAction::WriteOrderedWords
        }
        Need::Rows(_) => VisibilityRepairAction::RestoreValues,
    };
    Ok(Examined {
        found: "restorable",
        action,
        stored: look.row.map(|row| row.stored),
        evidence,
    })
}
