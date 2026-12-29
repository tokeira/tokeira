//! What the store says about the end of an upgrade when a process starts.
//!
//! Read it once the migrations are prepared and before anything is admitted: an
//! earlier node may serve the same store at that moment, and the first write of
//! a newer form would already be one too many.

use std::future::Future;

use anyhow::{Context, Result};
use tokeira_types::data_version::DataVersion;

use super::{
    DsqlConnectionAcquirer, DsqlConnectionDirector, DsqlPermit, DsqlRunRepository, in_operation,
};
use crate::{DbClass, SharedForms, SharedFormsHandle};

/// The data version that brought the newest form of shared data.
///
/// Once the upgrade to it is finished, every node that is left reads every form. A later
/// upgrade has no reason to hold any of them back again, and the calls that need one go on
/// working while it runs. Raise this with the first form that the release before can't read.
const NEWEST_FORM: DataVersion = DataVersion(1);

// `finished_at` decides, not the row: an upgrade that still runs has a row too. A store that
// a later data version created has no row for the earlier ones, and an unfinished row sorts
// last, so any finished one answers.
const FINISHED: &str = "SELECT finished_at IS NOT NULL FROM store_upgrade WHERE data_version >= $1
     ORDER BY finished_at LIMIT 1";

// A pooled session can hold the catalog from before this start's own
// migrations. DSQL normally refuses its first statement with a conflict then,
// and refreshes the session. A session that finds no table instead isn't
// believed on its own. Each of the two is counted by itself: after the last
// conflict a session can still find no table, and the others are asked then too.
const RETRIES: usize = 3;

/// Read which forms of shared data this process may write.
///
/// A store that was created by a release with every form, or has finished the
/// upgrade to one, allows every form. A store without a finished row may still
/// serve nodes that can't read them all, and so may one that has no table for it
/// on any session that was asked. That is logged, because the migrations of this
/// start create the table.
///
/// # Errors
///
/// Any other failure of the read. The start must stop then: a guess of
/// [`SharedForms::Current`] could stop every earlier node, and one of
/// [`SharedForms::Previous`] would refuse calls for no reason.
pub async fn shared_forms_at_start(director: &DsqlConnectionDirector) -> Result<SharedFormsHandle> {
    in_operation(
        tracing::debug_span!("dsql.shared_forms.read_at_start"),
        async move {
            let sessions = PooledSessions {
                director,
                permit: None,
            };
            read_forms(sessions)
                .await
                .map(SharedFormsHandle::new)
                .context("read whether the store's upgrade is finished")
        },
    )
    .await
}

/// Which session answers the next read.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Session {
    /// The one that answered before, or any at first.
    Same,
    /// One that hasn't answered yet.
    Another,
}

/// The read itself, apart from what follows from its answer.
trait FinishedRead: Send {
    /// Ask [`FINISHED`]. The outer error means that no session could be had.
    fn finished(
        &mut self,
        session: Session,
    ) -> impl Future<Output = Result<Result<Option<bool>, sqlx::Error>>> + Send;
}

struct PooledSessions<'a> {
    director: &'a DsqlConnectionDirector,
    permit: Option<DsqlPermit>,
}

impl FinishedRead for PooledSessions<'_> {
    async fn finished(&mut self, session: Session) -> Result<Result<Option<bool>, sqlx::Error>> {
        if session == Session::Another
            && let Some(mut permit) = self.permit.take()
        {
            // The pool could hand the same session out again.
            permit.mark_bad();
        }
        let permit = match self.permit.take() {
            Some(permit) => permit,
            None => self.director.acquire(DbClass::Read).await?,
        };
        let version = i32::try_from(NEWEST_FORM.0).context("data version fits an integer")?;
        Ok(sqlx::query_scalar(FINISHED)
            .bind(version)
            .fetch_optional(self.permit.insert(permit).connection()?)
            .await)
    }
}

async fn read_forms(mut store: impl FinishedRead) -> Result<SharedForms> {
    let mut session = Session::Same;
    let (mut conflicts, mut without_table) = (0, 0);
    loop {
        let refusal = match store.finished(session).await? {
            Ok(Some(true)) => return Ok(SharedForms::Current),
            Ok(Some(false) | None) => return Ok(SharedForms::Previous),
            Err(refusal) => refusal,
        };
        let no_table = matches!(
            &refusal,
            sqlx::Error::Database(error) if error.code().as_deref() == Some("42P01")
        );
        if no_table {
            if without_table == RETRIES {
                tracing::warn!(
                    table = "store_upgrade",
                    retries = without_table,
                    "the store has no table of finished upgrades, so this process writes only \
                     what the release before can read and refuses the calls that need more; check \
                     that the store's migrations are complete, then restart it"
                );
                return Ok(SharedForms::Previous);
            }
            without_table += 1;
            session = Session::Another;
        } else if conflicts < RETRIES && DsqlRunRepository::is_serialization_failure(&refusal) {
            conflicts += 1;
            session = Session::Same;
        } else {
            return Err(refusal.into());
        }
    }
}

#[cfg(test)]
mod tests;
