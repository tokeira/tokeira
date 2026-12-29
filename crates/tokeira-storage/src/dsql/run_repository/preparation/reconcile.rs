//! Durable handoff after publication, including unknown COMMIT outcomes.
//! A small descriptor remains discoverable until local deadline reconstruction;
//! manifest reclamation is paged, while compact request/generation proof stays.

use sqlx::{FromRow, Row, postgres::PgRow};

use super::*;
use crate::{OutboundPage, ScanBound, dsql::run_repository::unreadable_rows::Scan};

type TokenRow = (Uuid, Uuid, Uuid, Uuid, Vec<u8>, Uuid, Vec<u8>);

const PUBLISHED_RUNS: Scan<Uuid, PreparationToken> = Scan {
    name: "published runs",
    row: "run_preparation row",
    run_column: "target_run_key",
    place: |row| Ok(row.try_get("preparation_id")?),
    decode: token,
};

fn token(row: PgRow) -> Result<PreparationToken> {
    let (id, generation, run, run_id, started_data, home, digest) = TokenRow::from_row(&row)?;
    let (started_at, rest) = postcard::take_from_bytes(&started_data)?;
    ensure!(rest.is_empty(), "trailing publication clock data");
    Ok(PreparationToken {
        id,
        generation,
        target_run: RunKey(run),
        run_id: RunId(run_id),
        started_at,
        home: DsqlRunRepository::shard_id_from_uuid(home)?,
        manifest_digest: digest
            .try_into()
            .map_err(|_| RecoveryError::InvalidPreparation("invalid manifest digest length"))?,
    })
}

impl DsqlRunRepository {
    /// The published runs of `home`, after one place and up to another.
    pub(in crate::dsql::run_repository) fn published_page_query(
        home: ShardId,
        after: Option<Uuid>,
        through: Uuid,
        limit: i64,
    ) -> sqlx::QueryBuilder<sqlx::Postgres> {
        let mut query = sqlx::QueryBuilder::new(
            "SELECT preparation_id,generation,target_run_key,run_id,started_at_data,source_home,manifest_digest FROM run_preparation WHERE phase=4 AND source_home=",
        );
        query.push_bind(Self::shard_id_to_uuid(home));
        if let Some(after) = after {
            query.push(" AND preparation_id>").push_bind(after);
        }
        query
            .push(" AND preparation_id<=")
            .push_bind(through)
            .push(" ORDER BY preparation_id LIMIT ")
            .push_bind(limit);
        query
    }

    pub(in crate::dsql::run_repository) async fn do_published_preparations(
        &self,
        home: ShardId,
        bound: ScanBound<Uuid>,
        after: Option<Uuid>,
        limit: usize,
    ) -> Result<OutboundPage<Uuid, PreparationToken>> {
        crate::outbound::validate_page_limit(limit)?;
        let mut permit = self.director.acquire(DbClass::Read).await?;
        // Outside the page's transaction, as for a page of operations.
        let through = match bound {
            ScanBound::Through(id) => Some(id),
            ScanBound::Capture => sqlx::query_scalar::<_, Uuid>("SELECT preparation_id FROM run_preparation WHERE source_home=$1 AND phase=4 ORDER BY preparation_id DESC LIMIT 1")
                .bind(Self::shard_id_to_uuid(home)).fetch_optional(permit.connection()?).await?,
        };
        let Some(end) = through else {
            return Ok(OutboundPage {
                through,
                rows: Vec::new(),
            });
        };
        let mut tx = permit.begin_read_only().await?;
        let query = |after, limit| Self::published_page_query(home, after, end, limit);
        let page = self.filled_page(&mut tx, &PUBLISHED_RUNS, after, limit, query);
        let rows = page.await?;
        tx.commit().await?;
        Ok(OutboundPage { through, rows })
    }

    pub(in crate::dsql::run_repository) async fn do_complete_preparation(
        &self,
        token: PreparationToken,
        fence: WriteFence,
    ) -> Result<bool> {
        fence.ensure_home(token.home)?;
        loop {
            // A client's reset waits for this, as for the preparation's other steps.
            let mut permit = self.director.acquire(DbClass::Commit).await?;
            let mut tx = permit.begin().await?;
            if let Some(lost) = Self::check_fence(&mut tx, &fence, token.target_run).await? {
                return Err(lost.into());
            }
            let Some(record) = optional_by_token(&mut tx, &token).await? else {
                return Ok(false);
            };
            if record.phase == RECONCILED {
                tx.commit().await?;
                return Ok(true);
            }
            ensure!(
                record.phase == PUBLISHED,
                "cannot complete an unpublished preparation"
            );
            let keys = sqlx::query_as::<_, (i32,)>("SELECT part_no FROM run_preparation_part WHERE preparation_id=$1 AND generation=$2 ORDER BY part_no LIMIT 900")
                .bind(token.id).bind(token.generation).fetch_all(&mut *tx).await?;
            if let Some((last,)) = keys.last() {
                sqlx::query("DELETE FROM run_preparation_part WHERE preparation_id=$1 AND generation=$2 AND part_no<=$3")
                    .bind(token.id).bind(token.generation).bind(last).execute(&mut *tx).await?;
            }
            let done = keys.len() < 900;
            if done {
                sqlx::query("UPDATE run_preparation SET phase=5,manifest_data=$2,manifest_parts=1 WHERE preparation_id=$1 AND generation=$3")
                    .bind(token.id).bind(&[] as &[u8]).bind(token.generation).execute(&mut *tx).await?;
            }
            tx.commit().await?;
            if done {
                return Ok(true);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{
        pin::pin,
        task::{Context, Waker},
    };

    use crate::{CurrentExecutionConflictPolicy, dsql::DsqlConnectionDirector};

    use super::*;

    /// A client's reset waits for this step, so it waits in the line of commits, as
    /// the preparation's other steps do.
    #[tokio::test]
    async fn the_end_of_a_preparation_waits_in_the_line_of_commits() {
        let director = DsqlConnectionDirector::unconnected_for_tests();
        let repository = DsqlRunRepository::new(
            std::sync::Arc::clone(&director),
            1,
            1,
            CurrentExecutionConflictPolicy::default(),
            time::Duration::seconds(30),
        )
        .unwrap();
        let token = PreparationToken {
            id: Uuid::from_u128(1),
            generation: Uuid::from_u128(2),
            target_run: RunKey(Uuid::from_u128(3)),
            run_id: RunId(Uuid::from_u128(4)),
            started_at: OffsetDateTime::UNIX_EPOCH,
            home: ShardId(0),
            manifest_digest: [0; 32],
        };
        let mut end = pin!(repository.complete_run_preparation(token, WriteFence::Unfenced));
        assert!(
            end.as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
        assert_eq!(director.waiting_for_tests(DbClass::Commit), 1);
        assert_eq!(director.waiting_for_tests(DbClass::Maintenance), 0);
    }
}
