//! The background visibility pass and its repair over DSQL.
//!
//! Every read and write takes its connection as the projection class, also those of the
//! runs' state and of an activity's root, and holds it for one call only. No client
//! waits for that class, and it has no connections of its own: it shares the node's one
//! pool with everything that clients do wait for. So the pass bounds itself by what the
//! pool holds and gives way while others wait (`visibility_pass`).

use std::fmt;

use anyhow::Result;
use async_trait::async_trait;
use sqlx::{PgConnection, Row};
use time::OffsetDateTime;
use tokeira_storage::{
    ConnectionDirector, DbClass, ProjectionRecord,
    dsql::{DsqlRunRepository, VISIBILITY_ORDERED_WORDS, codec, in_operation},
};
use tokeira_types::{NamespaceId, RunKey, SearchAttributes, VisibilityLifecycleState};
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::{
    DsqlVisibilityStore, ImageCell, Version,
    attributes::{
        ATTR_COPY_NAME, CurrentRun, ImageValue, RUN_PAGE, RunPosition, delete_unresolved,
        next_runs, retry_conflicts,
    },
    insert_cells, insert_values, row_to_attr_descriptor,
    unresolved::{self, UnresolvedRun, VisibilityRepair, VisibilityStatus},
    upgrade::{Published, Registry, Stored},
    visibility_pass::{
        ActivityTextSource, Guarded, Inserted, Marker, PoolUse, RebuildStore, Registrations,
        VisibilityPassReport, run_pass,
    },
};
use crate::{ApplyOutcome, ProjectionSink, SearchAttrType};

/// Whether every run has its attributes in the versioned layout: an earlier release has
/// finished its copy into it, or this one created the store.
const CAN_START: &str = "SELECT EXISTS (SELECT 1 FROM execution_visibility_attr_copy \
     WHERE name = $1 AND completed_at IS NOT NULL)";

/// A run's published row and whether it has a record, both by their whole primary keys.
pub(super) const PUBLISHED: &str = "SELECT business_id, run_id, lifecycle_state, authority_epoch, \
            source_transition_seq, \
            (SELECT COUNT(*) FROM visibility_unresolved \
             WHERE namespace_id = $1 AND run_key = $3) AS records \
     FROM execution_visibility_current \
     WHERE namespace_id = $1 AND archetype_id = $2 AND run_key = $3";

/// The pages of the records. Like the pages of the runs, each fixes a key prefix and
/// takes a range on the next column, which the primary key serves as a seek.
pub(super) const RECORDS_FROM_HEAD: &str = "SELECT namespace_id, run_key, archetype_id, \
            workflow_id, run_id, authority_epoch, source_transition_seq, reason \
     FROM visibility_unresolved ORDER BY namespace_id, run_key LIMIT $1";
pub(super) const RECORDS_AFTER_RUN: &str = "SELECT namespace_id, run_key, archetype_id, \
            workflow_id, run_id, authority_epoch, source_transition_seq, reason \
     FROM visibility_unresolved WHERE namespace_id = $1 AND run_key > $2 \
     ORDER BY run_key LIMIT $3";
pub(super) const RECORDS_AFTER_NAMESPACE: &str = "SELECT namespace_id, run_key, archetype_id, \
            workflow_id, run_id, authority_epoch, source_transition_seq, reason \
     FROM visibility_unresolved WHERE namespace_id > $1 \
     ORDER BY namespace_id, run_key LIMIT $2";

/// One run's record, by its whole primary key.
pub(super) const RECORD: &str = "SELECT namespace_id, run_key, archetype_id, workflow_id, \
            run_id, authority_epoch, source_transition_seq, reason \
     FROM visibility_unresolved WHERE namespace_id = $1 AND run_key = $2";

/// Completes the Text rows of the runs that earlier releases published, while nodes
/// serve, and tells an operator about those that it can't complete.
///
/// It is cheap to make and holds no connection. Make one for each use.
pub struct VisibilityPass<'a> {
    store: DsqlRebuild<'a>,
}

impl fmt::Debug for VisibilityPass<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("VisibilityPass").finish_non_exhaustive()
    }
}

impl<'a> VisibilityPass<'a> {
    /// The pass over `visibility`, which is the store's writer form
    /// ([`DsqlVisibilityStore::writer`]): the pass publishes images and looks up
    /// registrations through it, and must do neither in a line that clients wait in.
    pub fn new(
        visibility: DsqlVisibilityStore,
        runs: &'a DsqlRunRepository,
        activities: Box<dyn ActivityTextSource + 'a>,
    ) -> Self {
        Self {
            store: DsqlRebuild {
                visibility,
                runs,
                activities,
            },
        }
    }

    /// Walk over the published runs from the stored position to the end, or until
    /// `cancel` fires. It returns at once when an earlier pass reached the end, and it
    /// may be started again at any time, also beside another pass.
    ///
    /// Start it only once no node of an earlier release publishes any more. Such a node
    /// stores no ordered words, and a run that it published behind the position would
    /// never be reached.
    ///
    /// It has no error to return: it repeats a call that fails until it succeeds or
    /// `cancel` fires, and logs each failure. `pages` counts the pages that it finishes,
    /// so that a caller knows of them also when the pass panics.
    pub async fn run(
        &self,
        cancel: &CancellationToken,
        pages: &watch::Sender<u64>,
    ) -> VisibilityPassReport {
        run_pass(&self.store, cancel, pages).await
    }

    /// Whether the pass has reached every run, and every run that it had to record.
    pub async fn status(&self) -> Result<VisibilityStatus> {
        unresolved::status(&self.store).await
    }

    /// Plan the repair of recorded runs, or apply the plan with this digest. The runs
    /// are records as [`status`](Self::status) gave them.
    ///
    /// A repair does what the pass does, after an operator has restored the data that
    /// was missing. It never sets a value that no trusted data holds.
    ///
    /// # Errors
    ///
    /// Fails, having written nothing, if a run has no record, if its record differs
    /// from the given one, if a read fails, or if the digest isn't the present plan's.
    pub async fn repair(
        &self,
        runs: &[UnresolvedRun],
        plan_digest: Option<&str>,
    ) -> Result<VisibilityRepair> {
        unresolved::repair(&self.store, runs, plan_digest).await
    }
}

pub(super) struct DsqlRebuild<'a> {
    pub(super) visibility: DsqlVisibilityStore,
    pub(super) runs: &'a DsqlRunRepository,
    pub(super) activities: Box<dyn ActivityTextSource + 'a>,
}

impl DsqlVisibilityStore {
    /// Whether every run has its ordered words, so that Text can match in order. A
    /// missing marker is an unfinished pass: only creation and the pass write it.
    pub(super) async fn ordered_words_complete(connection: &mut PgConnection) -> Result<bool> {
        Ok(read_marker(connection, false).await?.complete)
    }

    /// Lock the run's publication in the caller's transaction, and answer the workflow
    /// and run ID if it is still at the version of `run` and not deleted.
    ///
    /// The transaction writes only rows that depend on the publication. The lock brings
    /// the publication into DSQL's conflict check, so that of this transaction and one
    /// that advances the publication only one can commit.
    pub(super) async fn guard_publication(
        connection: &mut PgConnection,
        run: &CurrentRun,
    ) -> Result<Option<(String, Uuid)>> {
        let row: Option<(String, Uuid, i64, i64, i16)> = sqlx::query_as(
            "SELECT business_id, run_id, authority_epoch, source_transition_seq, lifecycle_state
             FROM execution_visibility_current
             WHERE namespace_id = $1 AND archetype_id = $2 AND run_key = $3 FOR UPDATE",
        )
        .bind(run.namespace_id)
        .bind(run.archetype_id)
        .bind(run.run_key)
        .fetch_optional(connection)
        .await?;
        Ok(
            row.and_then(|(business_id, run_id, epoch, seq, lifecycle)| {
                (lifecycle != VisibilityLifecycleState::Deleted.to_db_smallint()
                    && Version { epoch, seq } == run.version)
                    .then_some((business_id, run_id))
            }),
        )
    }

    /// Record `run` as unresolved in the caller's transaction, under the guard.
    pub(super) async fn record_unresolved(
        connection: &mut PgConnection,
        run: &CurrentRun,
        reason: &str,
    ) -> Result<Guarded> {
        let Some((workflow_id, run_id)) = Self::guard_publication(connection, run).await? else {
            return Ok(Guarded::Moved);
        };
        sqlx::query(
            "INSERT INTO visibility_unresolved
                 (namespace_id, run_key, archetype_id, workflow_id, run_id, authority_epoch,
                  source_transition_seq, reason)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
             ON CONFLICT (namespace_id, run_key) DO UPDATE SET
                 archetype_id = EXCLUDED.archetype_id,
                 workflow_id = EXCLUDED.workflow_id,
                 run_id = EXCLUDED.run_id,
                 authority_epoch = EXCLUDED.authority_epoch,
                 source_transition_seq = EXCLUDED.source_transition_seq,
                 reason = EXCLUDED.reason",
        )
        .bind(run.namespace_id)
        .bind(run.run_key)
        .bind(run.archetype_id)
        .bind(workflow_id)
        .bind(run_id)
        .bind(run.version.epoch)
        .bind(run.version.seq)
        .bind(reason)
        .execute(connection)
        .await?;
        Ok(Guarded::Done)
    }
}

async fn read_marker(connection: &mut PgConnection, lock: bool) -> Result<Marker> {
    let sql = if lock {
        "SELECT position_data, completed_at FROM execution_visibility_attr_copy
         WHERE name = $1 FOR UPDATE"
    } else {
        "SELECT position_data, completed_at FROM execution_visibility_attr_copy WHERE name = $1"
    };
    let row: Option<(Option<Vec<u8>>, Option<OffsetDateTime>)> = sqlx::query_as(sql)
        .bind(VISIBILITY_ORDERED_WORDS)
        .fetch_optional(connection)
        .await?;
    Ok(
        row.map_or_else(Marker::default, |(position, completed_at)| Marker {
            position,
            complete: completed_at.is_some(),
        }),
    )
}

/// The run's Text rows at its version.
async fn read_text(connection: &mut PgConnection, run: &CurrentRun) -> Result<Stored> {
    let originals: Vec<(i64, Vec<u8>)> = sqlx::query_as(
        "SELECT attr_id, value_data FROM execution_visibility_attr_value
         WHERE namespace_id = $1 AND run_key = $2 AND authority_epoch = $3
           AND source_transition_seq = $4 AND attr_type = $5",
    )
    .bind(run.namespace_id)
    .bind(run.run_key)
    .bind(run.version.epoch)
    .bind(run.version.seq)
    .bind(SearchAttrType::Text.to_db_smallint())
    .fetch_all(&mut *connection)
    .await?;
    let cells: Vec<(i64, String, Option<String>)> = sqlx::query_as(
        "SELECT attr_id, value_discriminator, text_token FROM execution_visibility_attr_cell
         WHERE namespace_id = $1 AND run_key = $2 AND authority_epoch = $3
           AND source_transition_seq = $4 AND attr_type = $5",
    )
    .bind(run.namespace_id)
    .bind(run.run_key)
    .bind(run.version.epoch)
    .bind(run.version.seq)
    .bind(SearchAttrType::Text.to_db_smallint())
    .fetch_all(connection)
    .await?;
    Ok(Stored::new(originals, cells))
}

// Every call runs in a span of its own named `dsql.visibility_pass.<call>`, which the
// process's statement accounting charges its round trips to. The calls into the sink
// and the repositories bring their own.
#[async_trait]
impl RebuildStore for DsqlRebuild<'_> {
    fn pool(&self) -> PoolUse {
        let director = &self.visibility.director;
        PoolUse {
            held: director.held_connections(),
            waiting: director.waiting_operations(),
        }
    }

    async fn can_start(&self) -> Result<bool> {
        in_operation(
            tracing::debug_span!("dsql.visibility_pass.can_start"),
            async move {
                let mut permit = self
                    .visibility
                    .director
                    .acquire(DbClass::Projection)
                    .await?;
                Ok(sqlx::query_scalar(CAN_START)
                    .bind(ATTR_COPY_NAME)
                    .fetch_one(permit.connection()?)
                    .await?)
            },
        )
        .await
    }

    async fn marker(&self) -> Result<Marker> {
        in_operation(
            tracing::debug_span!("dsql.visibility_pass.marker"),
            async move {
                let mut permit = self
                    .visibility
                    .director
                    .acquire(DbClass::Projection)
                    .await?;
                read_marker(permit.connection()?, false).await
            },
        )
        .await
    }

    async fn advance(&self, from: Option<&[u8]>, to: Option<&RunPosition>) -> Result<()> {
        let next = to.map(codec::encode).transpose()?;
        in_operation(
            tracing::debug_span!("dsql.visibility_pass.advance"),
            retry_conflicts(None, || async {
                let mut permit = self
                    .visibility
                    .director
                    .acquire(DbClass::Projection)
                    .await?;
                let mut tx = permit.begin().await?;
                sqlx::query(
                    "INSERT INTO execution_visibility_attr_copy (name) VALUES ($1)
                     ON CONFLICT DO NOTHING",
                )
                .bind(VISIBILITY_ORDERED_WORDS)
                .execute(&mut *tx)
                .await?;
                let marker = read_marker(&mut tx, true).await?;
                if !marker.complete && marker.position.as_deref() == from {
                    // The end keeps the last key, for whoever looks at the row.
                    let sql = if next.is_some() {
                        "UPDATE execution_visibility_attr_copy SET position_data = $2
                         WHERE name = $1"
                    } else {
                        "UPDATE execution_visibility_attr_copy
                         SET position_data = $2, completed_at = now() WHERE name = $1"
                    };
                    sqlx::query(sql)
                        .bind(VISIBILITY_ORDERED_WORDS)
                        .bind(next.as_deref().or(from))
                        .execute(&mut *tx)
                        .await?;
                }
                tx.commit().await?;
                Ok(())
            }),
        )
        .await
    }

    async fn page(&self, after: Option<&RunPosition>) -> Result<Vec<CurrentRun>> {
        in_operation(
            tracing::debug_span!("dsql.visibility_pass.page"),
            async move {
                let mut permit = self
                    .visibility
                    .director
                    .acquire(DbClass::Projection)
                    .await?;
                next_runs(permit.connection()?, after, RUN_PAGE).await
            },
        )
        .await
    }

    async fn registrations(&self, namespace: Uuid) -> Result<Registrations> {
        in_operation(
            tracing::debug_span!("dsql.visibility_pass.registrations"),
            self.visibility.registrations_in(namespace),
        )
        .await
    }

    async fn registrations_of(
        &self,
        namespace: Uuid,
        attributes: &SearchAttributes,
    ) -> Result<Registry> {
        in_operation(
            tracing::debug_span!("dsql.visibility_pass.registrations_of"),
            self.visibility
                .image_definitions(NamespaceId(namespace), attributes),
        )
        .await
    }

    async fn published(&self, run: &CurrentRun) -> Result<Option<Published>> {
        in_operation(
            tracing::debug_span!("dsql.visibility_pass.published"),
            async move {
                let mut permit = self
                    .visibility
                    .director
                    .acquire(DbClass::Projection)
                    .await?;
                let mut tx = permit.begin_read_only().await?;
                let row: Option<(String, Uuid, i16, i64, i64, i64)> = sqlx::query_as(PUBLISHED)
                    .bind(run.namespace_id)
                    .bind(run.archetype_id)
                    .bind(run.run_key)
                    .fetch_optional(&mut *tx)
                    .await?;
                // Read also when the version has moved: that is rare, and it finds nothing.
                let stored = read_text(&mut tx, run).await?;
                tx.commit().await?;
                Ok(row.map(
                    |(business_id, run_id, lifecycle, epoch, seq, records)| Published {
                        business_id,
                        run_id,
                        lifecycle,
                        version: Version { epoch, seq },
                        stored,
                        recorded: records > 0,
                    },
                ))
            },
        )
        .await
    }

    async fn state(&self, run: RunKey) -> Result<Option<ProjectionRecord>> {
        self.runs
            .workflow_visibility_image(run, DbClass::Projection)
            .await
    }

    async fn pending(&self, run: RunKey, anywhere: bool) -> Result<Option<ProjectionRecord>> {
        self.runs
            .pending_visibility_image(run, DbClass::Projection, anywhere)
            .await
    }

    fn activity_archetype(&self) -> u32 {
        self.activities.activity_archetype()
    }

    async fn activity(
        &self,
        namespace: Uuid,
        business: &str,
        run: RunKey,
    ) -> Result<Option<ProjectionRecord>> {
        self.activities
            .read_activity(NamespaceId(namespace), business, run)
            .await
    }

    async fn publish(&self, image: &ProjectionRecord) -> Result<ApplyOutcome> {
        self.visibility.apply(image, image.partition_id).await
    }

    async fn insert(
        &self,
        run: &CurrentRun,
        cells: &[ImageCell],
        values: &[ImageValue],
    ) -> Result<Inserted> {
        let given = u64::try_from(cells.len() + values.len())?;
        in_operation(
            tracing::debug_span!("dsql.visibility_pass.insert"),
            retry_conflicts(None, || async {
                let mut permit = self
                    .visibility
                    .director
                    .acquire(DbClass::Projection)
                    .await?;
                let mut tx = permit.begin().await?;
                if DsqlVisibilityStore::guard_publication(&mut tx, run)
                    .await?
                    .is_none()
                {
                    tx.rollback().await?;
                    return Ok(Inserted::Moved);
                }
                let (namespace, key) = (NamespaceId(run.namespace_id), RunKey(run.run_key));
                let added = insert_cells(&mut tx, namespace, key, run.version, cells).await?
                    + insert_values(&mut tx, namespace, key, run.version, values).await?;
                tx.commit().await?;
                Ok(if added == given {
                    Inserted::All
                } else {
                    Inserted::Fewer
                })
            }),
        )
        .await
    }

    async fn record(&self, run: &CurrentRun, reason: &'static str) -> Result<Guarded> {
        in_operation(
            tracing::debug_span!("dsql.visibility_pass.record"),
            retry_conflicts(None, || async {
                let mut permit = self
                    .visibility
                    .director
                    .acquire(DbClass::Projection)
                    .await?;
                let mut tx = permit.begin().await?;
                let recorded = DsqlVisibilityStore::record_unresolved(&mut tx, run, reason).await?;
                tx.commit().await?;
                Ok(recorded)
            }),
        )
        .await
    }

    async fn forget(&self, run: &CurrentRun) -> Result<Guarded> {
        in_operation(
            tracing::debug_span!("dsql.visibility_pass.forget"),
            retry_conflicts(None, || async {
                let mut permit = self
                    .visibility
                    .director
                    .acquire(DbClass::Projection)
                    .await?;
                let mut tx = permit.begin().await?;
                if DsqlVisibilityStore::guard_publication(&mut tx, run)
                    .await?
                    .is_none()
                {
                    tx.rollback().await?;
                    return Ok(Guarded::Moved);
                }
                delete_unresolved(&mut tx, NamespaceId(run.namespace_id), RunKey(run.run_key))
                    .await?;
                tx.commit().await?;
                Ok(Guarded::Done)
            }),
        )
        .await
    }

    async fn recorded(&self, namespace: Uuid, run: Uuid) -> Result<Option<UnresolvedRun>> {
        in_operation(
            tracing::debug_span!("dsql.visibility_pass.recorded"),
            async move {
                let mut permit = self
                    .visibility
                    .director
                    .acquire(DbClass::Projection)
                    .await?;
                Ok(sqlx::query_as(RECORD)
                    .bind(namespace)
                    .bind(run)
                    .fetch_optional(permit.connection()?)
                    .await?)
            },
        )
        .await
    }

    async fn records(&self, after: Option<(Uuid, Uuid)>) -> Result<Vec<UnresolvedRun>> {
        in_operation(
            tracing::debug_span!("dsql.visibility_pass.records"),
            async move {
                let limit = i64::try_from(RUN_PAGE)?;
                let mut permit = self
                    .visibility
                    .director
                    .acquire(DbClass::Projection)
                    .await?;
                let connection = permit.connection()?;
                let Some((namespace, run)) = after else {
                    return Ok(sqlx::query_as(RECORDS_FROM_HEAD)
                        .bind(limit)
                        .fetch_all(connection)
                        .await?);
                };
                let page: Vec<UnresolvedRun> = sqlx::query_as(RECORDS_AFTER_RUN)
                    .bind(namespace)
                    .bind(run)
                    .bind(limit)
                    .fetch_all(&mut *connection)
                    .await?;
                if !page.is_empty() {
                    return Ok(page);
                }
                Ok(sqlx::query_as(RECORDS_AFTER_NAMESPACE)
                    .bind(namespace)
                    .bind(limit)
                    .fetch_all(connection)
                    .await?)
            },
        )
        .await
    }
}

impl DsqlVisibilityStore {
    /// A namespace can have more registrations than one run may have attributes, so at
    /// most a page of them is kept. The rest are only looked at for a Text attribute.
    async fn registrations_in(&self, namespace: Uuid) -> Result<Registrations> {
        let mut registrations = Registrations::default();
        let mut after: Option<String> = None;
        loop {
            let mut permit = self.director.acquire(DbClass::Projection).await?;
            let page = sqlx::query(
                "SELECT attr_name, attr_id, attr_type FROM sa_registry
                 WHERE namespace_id = $1 AND ($2::text IS NULL OR attr_name > $2)
                 ORDER BY attr_name LIMIT $3",
            )
            .bind(namespace)
            .bind(after.as_deref())
            .bind(i64::try_from(RUN_PAGE)?)
            .fetch_all(permit.connection()?)
            .await?;
            drop(permit);
            let last = page.len() < RUN_PAGE;
            let only = last && after.is_none();
            let mut registry = Registry::new();
            for row in page {
                let name: String = row.try_get("attr_name")?;
                if !only {
                    after = Some(name.clone());
                }
                match row_to_attr_descriptor(row) {
                    Ok(attr) => {
                        registrations.has_text |= attr.attr_type == SearchAttrType::Text;
                        if only {
                            registry.insert(name, attr);
                        }
                    }
                    // The row was read, so reading it again gives the same.
                    Err(_) => {
                        registrations.has_text = true;
                        registrations.damaged.insert(name);
                    }
                }
            }
            if only {
                registrations.cached = Some(registry);
            }
            if last {
                return Ok(registrations);
            }
        }
    }
}
