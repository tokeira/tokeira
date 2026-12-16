//! Offline maintenance of published visibility images. Review reads the legacy
//! layout as the copy will leave it. The two new continuations record only
//! completed runs. A crash before checkpointing can replay insert-only work
//! and a guarded publication without applying a second rollup delta.

use std::collections::BTreeMap;

use anyhow::{Context, Result, ensure};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use sqlx::{PgConnection, Row};
use time::OffsetDateTime;
use tokeira_storage::{
    ConnectionDirector, DbClass, ProjectionRecord,
    dsql::{DsqlRunRepository, MigrationRunner, codec},
    schema_contract::sha256_hex,
};
use tokeira_types::{
    NamespaceId, RunKey, SearchAttrValue, SearchAttributes, VisibilityLifecycleState,
};
use uuid::Uuid;

use super::{
    DsqlVisibilityStore, ImageAttributes, Version,
    attributes::{
        self, ATTR_COPY_NAME, COPY_RUN_PAGE, CopyPosition, CopyScope, CurrentRun,
        ROWS_PER_STATEMENT, retry_conflicts,
    },
    insert_cells, insert_values, row_to_attr_descriptor,
};
use crate::{AttrDescriptor, ProjectionSink, SearchAttrType, normalize_search_attr_value, text};

#[cfg(feature = "dsql-integration")]
tokio::task_local! {
    static INTERRUPT: &'static str;
}

#[cfg(feature = "dsql-integration")]
impl DsqlVisibilityStore {
    /// Exercise a lost reply in this task alone, including writes that
    /// committed before their page checkpoint.
    #[doc(hidden)]
    pub async fn interrupt_upgrade_for_test<F: Future>(
        step: &'static str,
        operation: F,
    ) -> F::Output {
        INTERRUPT.scope(step, operation).await
    }
}

const REPAIR: &str = "visibility_text_original_repair_v1";
const WORDS: &str = "visibility_text_unicode61_d2_v1";

/// A stopped-store upgrade is required before ownership can be claimed.
/// Hosts can distinguish this refusal from a failed probe without exposing its cause.
#[derive(Debug, thiserror::Error)]
#[error(
    "visibility upgrade incomplete. Stop all writers and run tokeirad storage visibility-upgrade plan and apply before startup. See docs/operations/visibility-upgrade.md"
)]
pub struct VisibilityUpgradeRequired;

/// The engine owns the activity codec and archetype registry. A missing root,
/// wrong identity or malformed payload must never decode as an empty map.
#[async_trait]
pub trait ActivityTextSource: Sync {
    /// Only this built-in archetype predates preservation of tokenless values.
    fn activity_archetype(&self) -> u32;

    /// Preview the repair scanner's full image after strict attribute decoding.
    /// The supplied run is the component UUID, never a workflow lookup key.
    async fn read_activity(
        &self,
        namespace: NamespaceId,
        business: &str,
        run: RunKey,
    ) -> Result<Option<ProjectionRecord>>;
}

#[derive(Debug, Clone, Serialize)]
struct Entry {
    run_key: Uuid,
    published: (i64, i64),
    source: Option<(i64, i64)>,
    pending: Option<(i64, i64)>,
    case: &'static str,
}

#[derive(Debug, Default, Serialize)]
struct Estimates {
    reads: u64,
    writes: u64,
}

/// Payload-free JSON for review. Estimates count logical rows, excluding
/// secondary indexes, retries and expansion of large multipart reads.
#[derive(Debug, Default, Serialize)]
pub struct VisibilityUpgradePlan {
    /// Approval covers the schema, algorithm, writer status and observed inventory.
    pub digest: String,
    #[serde(skip)]
    inventory: String,
    live_leases: u64,
    completed: bool,
    examined: u64,
    legacy_cells: u64,
    legacy_values: u64,
    originals_missing: u64,
    ordered_missing: u64,
    ordered_reused: u64,
    case_counts: BTreeMap<&'static str, u64>,
    cases: Vec<Entry>,
    unresolved_count: u64,
    unresolved: Vec<Entry>,
    copy: Estimates,
    repair: Estimates,
    rebuild: Estimates,
}

impl VisibilityUpgradePlan {
    /// Returns `true` once the final index marker is durable. Only then may
    /// writers restart. A successful plan alone does not imply completion.
    pub fn completed(&self) -> bool {
        self.completed
    }

    fn record(&mut self, entry: Entry, unresolved: bool) {
        // Use the unresolved report's review limit for each case. Every key
        // has already contributed to the digest, including unsampled keys.
        const SAMPLE_LIMIT: usize = 100;
        let count = self.case_counts.entry(entry.case).or_default();
        *count += 1;
        if *count <= SAMPLE_LIMIT as u64 {
            self.cases.push(entry.clone());
        }
        if unresolved {
            self.unresolved_count += 1;
            if self.unresolved.len() < SAMPLE_LIMIT {
                self.unresolved.push(entry);
            }
        }
    }

    fn approve(&self, digest: &str, confirmed: bool) -> Result<Option<Progress>> {
        // A successful apply can lose its reply and be retried after the
        // servers restart. Only an unfinished command needs permission to write.
        if self.completed {
            return Ok(None);
        }
        ensure!(
            confirmed,
            "confirm every writer is stopped with --confirm-stopped-writers"
        );
        ensure!(
            self.live_leases == 0,
            "{} live writer leases prevent the visibility upgrade. Stop every writer, wait for expiry and review a new plan.",
            self.live_leases
        );
        ensure!(
            self.digest == digest,
            "visibility plan digest changed. Stop every writer and review a new plan."
        );
        ensure!(
            self.unresolved_count == 0,
            "{} unresolved runs lack trustworthy visibility data. Restore verified state or pending images and review a new plan. Raw v0.1.x stores require recreation as of v0.2.0. See docs/operations/visibility-upgrade.md. Affected keys and versions: {}",
            self.unresolved_count,
            serde_json::to_string(&self.unresolved)?
        );
        Ok(Some(Progress {
            digest: digest.to_owned(),
            inventory: self.inventory.clone(),
            after: None,
        }))
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
struct Progress {
    inventory: String,
    digest: String,
    after: Option<CopyPosition>,
}

#[derive(Debug, Default, PartialEq, Eq)]
struct Marker {
    position: Option<Vec<u8>>,
    complete: bool,
    exists: bool,
}

impl Marker {
    fn progress(&self) -> Result<Progress> {
        self.position
            .as_deref()
            .map(codec::decode)
            .transpose()
            .map(Option::unwrap_or_default)
    }
}

async fn marker(conn: &mut PgConnection, name: &str, lock: bool) -> Result<Marker> {
    let sql = if lock {
        "SELECT position_data,completed_at FROM execution_visibility_attr_copy WHERE name=$1 FOR UPDATE"
    } else {
        "SELECT position_data,completed_at FROM execution_visibility_attr_copy WHERE name=$1"
    };
    let row: Option<(Option<Vec<u8>>, Option<OffsetDateTime>)> =
        sqlx::query_as(sql).bind(name).fetch_optional(conn).await?;
    Ok(match row {
        Some((position, at)) => Marker {
            position,
            complete: at.is_some(),
            exists: true,
        },
        None => Marker::default(),
    })
}

type Registry = BTreeMap<String, AttrDescriptor>;

#[derive(Default)]
struct NamespaceRegistry {
    has_text: bool,
    cached: Option<Registry>,
}

#[derive(Debug)]
struct Published {
    id: String,
    run_id: Uuid,
    deleted: bool,
    version: Version,
}

async fn guard_publication(conn: &mut PgConnection, run: &CurrentRun) -> Result<()> {
    // The batch writes only derived rows. Include the publication
    // in DSQL's OCC check so a concurrent advance invalidates it.
    let (epoch, seq, lifecycle): (i64, i64, i16) = sqlx::query_as(
        "SELECT authority_epoch, source_transition_seq, lifecycle_state
         FROM execution_visibility_current
         WHERE namespace_id=$1 AND archetype_id=$2 AND run_key=$3 FOR UPDATE",
    )
    .bind(run.namespace_id)
    .bind(run.archetype_id)
    .bind(run.run_key)
    .fetch_one(conn)
    .await?;
    ensure!(
        VisibilityLifecycleState::try_from(lifecycle)? != VisibilityLifecycleState::Deleted
            && (Version { epoch, seq }) == run.version,
        "published version changed"
    );
    Ok(())
}

async fn published(conn: &mut PgConnection, run: &CurrentRun) -> Result<Published> {
    let (id, run_id, lifecycle, epoch, seq): (String, Uuid, i16, i64, i64) = sqlx::query_as(
        "SELECT business_id, run_id, lifecycle_state, authority_epoch, source_transition_seq
         FROM execution_visibility_current
         WHERE namespace_id=$1 AND archetype_id=$2 AND run_key=$3",
    )
    .bind(run.namespace_id)
    .bind(run.archetype_id)
    .bind(run.run_key)
    .fetch_one(conn)
    .await?;
    Ok(Published {
        id,
        run_id,
        deleted: VisibilityLifecycleState::try_from(lifecycle)?
            == VisibilityLifecycleState::Deleted,
        version: Version { epoch, seq },
    })
}

fn check_image(run: &CurrentRun, row: &Published, image: &ProjectionRecord) -> Result<()> {
    let ctx = &image.context;
    ensure!(
        image.run_key.0 == run.run_key
            && ctx.namespace_id.0 == run.namespace_id
            && i64::from(ctx.archetype_id.0) == run.archetype_id
            && (run.archetype_id != 0 || ctx.authority_epoch == run.version.epoch)
            && ctx.business_id == row.id
            && ctx.workflow_id.0 == row.id
            && ctx.run_id.0 == row.run_id,
        "identity_mismatch"
    );
    Ok(())
}

#[derive(Default)]
struct Work {
    publish: Option<ProjectionRecord>,
    repair: ImageAttributes,
    rebuild: ImageAttributes,
    reused: u64,
    publication_rows: u64,
}

#[derive(Default, Serialize)]
struct Stored {
    internal: BTreeMap<(i64, String), Option<String>>,
    originals: BTreeMap<i64, Vec<u8>>,
    ordered: BTreeMap<i64, Option<String>>,
}

impl Stored {
    fn include_cells(&mut self, cells: Vec<(i64, String, Option<String>)>) {
        for (id, discriminator, token) in cells {
            // Model the copy's ON CONFLICT DO NOTHING on partially copied runs.
            if discriminator == text::ORDERED {
                self.ordered.entry(id).or_insert(token);
            } else {
                self.internal.entry((id, discriminator)).or_insert(token);
            }
        }
    }

    fn verify_internal(&self, image: &ImageAttributes, staging: bool) -> Result<()> {
        let mut remaining = self.internal.len();
        for cell in &image.cells {
            if cell.attr_type != 6 || cell.cell.discriminator == text::ORDERED {
                continue;
            }
            let key = (cell.attr_id, cell.cell.discriminator.clone());
            match self.internal.get(&key) {
                Some(token) if *token == cell.cell.text_token => remaining -= 1,
                // An interrupted restoration stages tokens before the original.
                // A newer publication can also have a partially staged image.
                None if staging || !self.originals.contains_key(&cell.attr_id) => {}
                _ => anyhow::bail!("internal_text_mismatch"),
            }
        }
        ensure!(remaining == 0, "unexpected_text_token");
        Ok(())
    }

    fn decoded(&self) -> Result<BTreeMap<i64, SearchAttrValue>> {
        self.originals
            .iter()
            .map(|(&id, bytes)| {
                let value: SearchAttrValue = codec::decode(bytes)?;
                ensure!(
                    matches!(value, SearchAttrValue::Text(_)) && codec::encode(&value)? == *bytes,
                    "invalid_original"
                );
                Ok((id, value))
            })
            .collect()
    }

    // Only a byte-identical reserved cell is reusable. A conflict-ignore
    // insert alone cannot distinguish a retry from incompatible stored data.
    fn rebuild(&self, work: &mut Work) -> Result<()> {
        let mut ordered = self.ordered.clone();
        for (id, value) in self.decoded()? {
            let SearchAttrValue::Text(ref original) = value else {
                unreachable!()
            };
            let frame = text::sequence(original);
            if let Some(found) = ordered.remove(&id) {
                ensure!(found.as_ref() == Some(&frame), "incompatible_ordered_cell");
                work.reused += 1;
            } else {
                work.rebuild.cells.push(super::ImageCell {
                    attr_id: id,
                    attr_type: 6,
                    cell: super::AttrCell {
                        discriminator: text::ORDERED.into(),
                        text_token: Some(frame),
                        ..Default::default()
                    },
                });
            }
        }
        ensure!(ordered.is_empty(), "ordered_cell_without_original");
        Ok(())
    }
}

fn resolve(
    registry: &Registry,
    attrs: &SearchAttributes,
    all: bool,
) -> Result<Vec<(AttrDescriptor, SearchAttrValue)>> {
    let mut values = Vec::new();
    for (name, value) in &attrs.0 {
        if let Some(attr) = registry.get(name) {
            if all || attr.attr_type == SearchAttrType::Text {
                values.push((
                    attr.clone(),
                    normalize_search_attr_value(attr.attr_type, value)?,
                ));
            }
        } else {
            ensure!(!all, "unregistered_attribute");
        }
    }
    Ok(values)
}

fn exact(registry: &Registry, attrs: &SearchAttributes, stored: &Stored) -> Result<Work> {
    let mut present = stored.decoded()?;
    let values = resolve(registry, attrs, false)?;
    let mut repair = ImageAttributes::build(&values, false)?;
    stored.verify_internal(&repair, false)?;
    for (attr, value) in values {
        let id = i64::try_from(attr.attr_id.0)?;
        if let Some(old) = present.remove(&id) {
            ensure!(old == value, "original_mismatch");
        }
    }
    ensure!(present.is_empty(), "unexpected_text_attribute");
    repair
        .values
        .retain(|v| !stored.originals.contains_key(&v.attr_id));
    repair
        .cells
        .retain(|c| !stored.originals.contains_key(&c.attr_id));
    let mut work = Work {
        repair,
        ..Default::default()
    };
    stored.rebuild(&mut work)?;
    // Repair writes a complete value. The rebuild will verify its ordered
    // cell just like a cell written by the online sink.
    work.reused += work.repair.values.len() as u64;
    Ok(work)
}

fn choose_workflow(
    run: &CurrentRun,
    row: &Published,
    state: Option<ProjectionRecord>,
    pending: Option<ProjectionRecord>,
    entry: &mut Entry,
) -> Result<ProjectionRecord> {
    entry.source = state.as_ref().map(image_version).transpose()?;
    entry.pending = pending.as_ref().map(image_version).transpose()?;
    entry.case = "identity_mismatch";
    ensure!(
        row.version.epoch == 0 && row.version.seq >= 0,
        "invalid workflow version"
    );
    if let Some(image) = &pending {
        check_image(run, row, image)?;
    }
    if let Some(state) = state {
        check_image(run, row, &state)?;
        entry.case = "state_older_than_publication";
        let seq = i64::try_from(state.transition_seq.0)?;
        ensure!(seq >= run.version.seq, "state behind visibility");
        if seq == run.version.seq {
            entry.case = "exact_workflow";
            return Ok(state);
        }
        if let Some(pending) = pending {
            entry.case = "inconsistent_pending_image";
            ensure!(
                pending.transition_seq <= state.transition_seq
                    && pending.context.lifecycle_state != VisibilityLifecycleState::Deleted,
                "inconsistent pending version"
            );
            if pending.transition_seq == state.transition_seq {
                ensure!(
                    pending.context.search_attributes == state.context.search_attributes,
                    "pending attributes differ from the state at the same sequence"
                );
                entry.case = "publish_pending";
                return Ok(pending);
            }
        }
        entry.case = "publish_state";
        return Ok(state);
    }
    entry.case = "absent_without_newer_deletion";
    let deletion = pending.context("no pending deletion")?;
    ensure!(
        deletion.context.lifecycle_state == VisibilityLifecycleState::Deleted
            && i64::try_from(deletion.transition_seq.0)? > run.version.seq
            && deletion.context.memo.0.is_empty()
            && deletion.context.search_attributes.0.is_empty(),
        "invalid deletion"
    );
    entry.case = "publish_deletion";
    Ok(deletion)
}

fn choose_activity(
    run: &CurrentRun,
    row: &Published,
    image: Option<ProjectionRecord>,
    entry: &mut Entry,
) -> Result<ProjectionRecord> {
    entry.case = "missing_activity";
    let image = image.context("missing activity root")?;
    let version = image_version(&image)?;
    entry.source = Some(version);
    entry.case = "identity_mismatch";
    check_image(run, row, &image)?;
    entry.case = "activity_version_mismatch";
    // The sink orders the epoch first. A new authority can start at a
    // lower transition count without being behind the published image.
    ensure!(
        version >= entry.published,
        "activity root behind visibility"
    );
    entry.case = if version == entry.published {
        "exact_activity"
    } else {
        "publish_activity"
    };
    Ok(image)
}

fn image_version(record: &ProjectionRecord) -> Result<(i64, i64)> {
    Ok((
        record.context.authority_epoch,
        i64::try_from(record.transition_seq.0)?,
    ))
}

impl DsqlVisibilityStore {
    /// Both engine entry points use this gate. A new store needs only fixed
    /// primary-key probes and first-row probes. No run state is decoded here.
    pub async fn ensure_visibility_upgraded(&self) -> Result<()> {
        retry_conflicts(None, || async {
            let mut permit = self.director.acquire(DbClass::Projection).await?;
            let words = marker(permit.connection()?, WORDS, false).await?;
            if words.complete {
                return Ok(());
            }
            ensure!(!words.exists, VisibilityUpgradeRequired);
            let mut tx = permit.begin().await?;
            // An empty publication table alone can mean a lagging projector.
            // Look for the first key only, including unprojected executions.
            for sql in [
                "SELECT 1 FROM execution_visibility_current LIMIT 1",
                "SELECT 1 FROM workflow_hot LIMIT 1",
                "SELECT 1 FROM chasm_node LIMIT 1",
                "SELECT 1 FROM projection_log LIMIT 1",
                "SELECT 1 FROM execution_visibility_attr_index LIMIT 1",
                "SELECT 1 FROM execution_visibility_attr_cell LIMIT 1",
                "SELECT 1 FROM execution_visibility_attr_value LIMIT 1",
            ] {
                ensure!(
                    sqlx::query(sql).fetch_optional(&mut *tx).await?.is_none(),
                    VisibilityUpgradeRequired
                );
            }
            for name in [ATTR_COPY_NAME, REPAIR, WORDS] {
                let current = marker(&mut tx, name, true).await?;
                if !current.exists {
                    sqlx::query(
                        "INSERT INTO execution_visibility_attr_copy(name,completed_at)
                         VALUES($1,now()) ON CONFLICT DO NOTHING",
                    )
                    .bind(name)
                    .execute(&mut *tx)
                    .await?;
                } else {
                    ensure!(current.complete, VisibilityUpgradeRequired);
                }
            }
            tx.commit().await?;
            Ok(())
        })
        .await
    }

    async fn read_marker(&self, name: &str) -> Result<Marker> {
        let mut permit = self.director.acquire(DbClass::Projection).await?;
        marker(permit.connection()?, name, false).await
    }

    async fn page(&self, after: Option<&CopyPosition>) -> Result<Vec<CurrentRun>> {
        let mut permit = self.director.acquire(DbClass::Projection).await?;
        attributes::next_runs(
            permit.connection()?,
            &CopyScope::cluster(),
            after,
            COPY_RUN_PAGE,
        )
        .await
    }

    async fn registry(
        &self,
        ns: Uuid,
        mut inventory: Option<&mut String>,
    ) -> Result<NamespaceRegistry> {
        // Registrations can outnumber the attributes allowed on one run.
        // Cache at most one copy page of names. Hash every page in index order
        // and resolve only the image's own names for larger namespaces.
        let mut registry = NamespaceRegistry::default();
        let mut after: Option<String> = None;
        loop {
            let mut permit = self.director.acquire(DbClass::Projection).await?;
            let page = sqlx::query(
                "SELECT attr_name, attr_id, attr_type FROM sa_registry
                 WHERE namespace_id=$1 AND ($2::text IS NULL OR attr_name > $2)
                 ORDER BY attr_name LIMIT $3",
            )
            .bind(ns)
            .bind(after.as_deref())
            .bind(i64::try_from(COPY_RUN_PAGE)?)
            .fetch_all(permit.connection()?)
            .await?;
            let done = page.len() < COPY_RUN_PAGE;
            let mut cache = (after.is_none() && done).then(Registry::new);
            for row in page {
                let name: String = row.try_get("attr_name")?;
                let attr = row_to_attr_descriptor(row)?;
                registry.has_text |= attr.attr_type == SearchAttrType::Text;
                if let Some(hash) = inventory.as_deref_mut() {
                    *hash = sha256_hex(&codec::encode(&(
                        &*hash,
                        &name,
                        attr.attr_id.0,
                        attr.attr_type.to_db_smallint(),
                    ))?);
                }
                if let Some(cache) = &mut cache {
                    cache.insert(name, attr);
                } else {
                    after = Some(name);
                }
            }
            if done {
                registry.cached = cache;
                return Ok(registry);
            }
        }
    }

    async fn image_registry(&self, image: &ProjectionRecord) -> Result<Registry> {
        let names: Vec<_> = image
            .context
            .search_attributes
            .0
            .keys()
            .map(String::as_str)
            .collect();
        if names.is_empty() {
            return Ok(Registry::new());
        }
        let mut permit = self.director.acquire(DbClass::Projection).await?;
        sqlx::query(
            "SELECT attr_name, attr_id, attr_type FROM sa_registry
             WHERE namespace_id=$1 AND attr_name = ANY($2::text[])",
        )
        .bind(image.context.namespace_id.0)
        .bind(names)
        .fetch_all(permit.connection()?)
        .await?
        .into_iter()
        .map(|row| Ok((row.try_get("attr_name")?, row_to_attr_descriptor(row)?)))
        .collect()
    }

    async fn inspect_workflow(
        &self,
        repo: &DsqlRunRepository,
        run: &CurrentRun,
        row: &Published,
        entry: &mut Entry,
    ) -> Result<ProjectionRecord> {
        let key = RunKey(run.run_key);
        entry.case = "undecodable_state";
        let state = repo
            .workflow_visibility_image(key)
            .await
            .inspect_err(|error| {
                if error.is::<codec::BlobFormatError>() {
                    entry.case = "unsupported_state_envelope";
                }
            })?;
        entry.source = state.as_ref().map(image_version).transpose()?;
        let pending = if entry.source.is_none_or(|(_, seq)| seq > run.version.seq) {
            entry.case = "undecodable_pending_image";
            repo.pending_visibility_image(key).await?
        } else {
            None
        };
        choose_workflow(run, row, state, pending, entry)
    }

    async fn publication_work(
        &self,
        registry: &Registry,
        run: &CurrentRun,
        image: ProjectionRecord,
        stored: &mut Stored,
    ) -> Result<Work> {
        let values = resolve(registry, &image.context.search_attributes, true)?;
        let built = ImageAttributes::build(&values, run.archetype_id != 0)?;
        let mut target = run.clone();
        let (epoch, seq) = image_version(&image)?;
        target.version = Version { epoch, seq };
        let mut permit = self.director.acquire(DbClass::Projection).await?;
        let mut staged = read_text(permit.connection()?, &target).await?;
        // A guarded publication can resume a partial image. Every staged
        // cell must belong to the target because inserts ignore conflicts.
        staged.verify_internal(&built, true)?;
        stored.originals.clear();
        for value in built.values.iter().filter(|v| v.attr_type == 6) {
            stored
                .originals
                .insert(value.attr_id, value.value_data.clone());
        }
        ensure!(
            staged
                .originals
                .iter()
                .all(|(id, bytes)| stored.originals.get(id) == Some(bytes)),
            "incompatible staged original"
        );
        staged.originals.clone_from(&stored.originals);
        staged.rebuild(&mut Work::default())?;
        Ok(Work {
            reused: stored.originals.len() as u64,
            publication_rows: 1 + (built.cells.len() + built.values.len()) as u64,
            publish: Some(image),
            ..Default::default()
        })
    }

    async fn inspect(
        &self,
        review: &Review<'_>,
        run: &CurrentRun,
        entry: &mut Entry,
        plan: &mut VisibilityUpgradePlan,
    ) -> Result<Work> {
        let (row, mut stored) = {
            let mut permit = self.director.acquire(DbClass::Projection).await?;
            let conn = permit.connection()?;
            let row = published(conn, run).await?;
            ensure!(row.version == run.version, "publication changed");
            let mut stored = if row.deleted {
                Stored::default()
            } else {
                read_text(conn, run).await?
            };
            if review.legacy {
                // Model the copy's minimum discriminator even for a partially
                // copied run. Existing versioned originals win on conflict.
                let counts: Vec<(i64, i16, i64)> = sqlx::query_as(
                    "SELECT attr_id, attr_type, count(*) FROM execution_visibility_attr_index
                     WHERE namespace_id=$1 AND run_key=$2
                     GROUP BY attr_id, attr_type ORDER BY attr_id, attr_type",
                )
                .bind(run.namespace_id)
                .bind(run.run_key)
                .fetch_all(&mut *conn)
                .await?;
                plan.copy.reads += 1;
                if !row.deleted && counts.iter().any(|(_, kind, _)| *kind == 6) {
                    stored.include_cells(
                        sqlx::query_as(
                            "SELECT attr_id, value_discriminator, text_token
                         FROM execution_visibility_attr_index
                         WHERE namespace_id=$1 AND run_key=$2 AND attr_type=6",
                        )
                        .bind(run.namespace_id)
                        .bind(run.run_key)
                        .fetch_all(&mut *conn)
                        .await?,
                    );
                }
                for (id, kind, n) in counts {
                    plan.legacy_cells += u64::try_from(n)?;
                    plan.legacy_values += 1;
                    if kind == 6 && !row.deleted {
                        let bytes: Vec<u8> = sqlx::query_scalar(
                            "SELECT value_data FROM execution_visibility_attr_index
                             WHERE namespace_id=$1 AND run_key=$2 AND attr_id=$3 AND attr_type=6
                             ORDER BY value_discriminator LIMIT 1",
                        )
                        .bind(run.namespace_id)
                        .bind(run.run_key)
                        .bind(id)
                        .fetch_one(&mut *conn)
                        .await?;
                        stored.originals.entry(id).or_insert(bytes);
                    }
                }
            }
            (row, stored)
        };
        plan.repair.reads += 1;
        plan.rebuild.reads += 1;
        let mut work = Work::default();
        if row.deleted {
            entry.case = "deleted";
        } else {
            entry.case = "invalid_text_data";
            stored.decoded()?;
            plan.digest = sha256_hex(&codec::encode(&(&plan.digest, &stored))?);
            plan.repair.reads +=
                (stored.originals.len() + stored.internal.len() + stored.ordered.len()) as u64;
            if !review.registry.has_text {
                stored.rebuild(&mut work)?;
                entry.case = "no_registered_text";
            } else if run.archetype_id != 0
                && run.archetype_id != i64::from(review.activities.activity_archetype())
            {
                // Extension registration and the component sentinel both
                // start at v0.4.0. The stored originals cover every such
                // archetype, even if its library is absent during maintenance.
                stored.rebuild(&mut work)?;
                entry.case = "rebuild_component";
            } else {
                plan.repair.reads += 1;
                let image = if run.archetype_id == 0 {
                    let image = self.inspect_workflow(review.repo, run, &row, entry).await?;
                    if entry.source.is_none_or(|(_, seq)| seq > run.version.seq) {
                        plan.repair.reads += 1;
                    }
                    image
                } else {
                    entry.case = "identity_mismatch";
                    ensure!(run.run_key == row.run_id, "component UUID mismatch");
                    entry.case = "undecodable_activity";
                    let root = review
                        .activities
                        .read_activity(NamespaceId(run.namespace_id), &row.id, RunKey(run.run_key))
                        .await?;
                    choose_activity(run, &row, root, entry)?
                };
                let case = entry.case;
                entry.case = "invalid_text_data";
                let selected;
                let registry = if let Some(cached) = &review.registry.cached {
                    cached
                } else {
                    selected = self.image_registry(&image).await?;
                    &selected
                };
                work = if image_version(&image)? == entry.published {
                    exact(registry, &image.context.search_attributes, &stored)?
                } else {
                    self.publication_work(registry, run, image, &mut stored)
                        .await?
                };
                entry.case = case;
                if !work.repair.values.is_empty() {
                    entry.case = if run.archetype_id == 0 {
                        "restore_workflow"
                    } else {
                        "restore_activity"
                    };
                    for value in &work.repair.values {
                        stored
                            .originals
                            .insert(value.attr_id, value.value_data.clone());
                    }
                }
            }
        }
        let target = work
            .publish
            .as_ref()
            .map(image_version)
            .transpose()?
            .unwrap_or(entry.published);
        let deleted = work.publish.as_ref().map_or(row.deleted, |p| {
            p.context.lifecycle_state == VisibilityLifecycleState::Deleted
        });
        // The intended final inventory is stable across our own inserts and
        // publications, including the crash window before the cursor commit.
        plan.inventory = sha256_hex(&codec::encode(&(
            &plan.inventory,
            run.after(),
            row.id,
            row.run_id,
            target,
            deleted,
            &stored.originals,
        ))?);
        plan.digest = sha256_hex(&codec::encode(&(
            &plan.digest,
            &plan.inventory,
            &entry,
            &work.publish,
        ))?);
        Ok(work)
    }

    /// Inspect all published keys without reserving a cursor or writing rows.
    /// A plan observed with live writers must be regenerated after shutdown.
    pub async fn plan_visibility_upgrade(
        &self,
        repo: &DsqlRunRepository,
        activities: &dyn ActivityTextSource,
    ) -> Result<VisibilityUpgradePlan> {
        let copy = self.read_marker(ATTR_COPY_NAME).await?;
        let repair = self.read_marker(REPAIR).await?;
        let words = self.read_marker(WORDS).await?;
        let mut plan = VisibilityUpgradePlan {
            live_leases: repo.live_writer_leases().await?,
            completed: words.complete,
            ..Default::default()
        };
        let schema = MigrationRunner::embedded_schema_contract().migration_set_digest;
        plan.inventory = sha256_hex(&codec::encode(&(REPAIR, WORDS, &schema))?);
        plan.digest = sha256_hex(&codec::encode(&(
            &plan.inventory,
            plan.live_leases,
            copy.complete,
            copy.position,
            repair.complete,
            words.complete,
        ))?);
        if words.complete {
            let approved = words.progress()?.digest;
            if !approved.is_empty() {
                plan.digest = approved;
            }
            return Ok(plan);
        }
        let mut after = None;
        let mut namespace = None;
        let mut registry = NamespaceRegistry::default();
        loop {
            let page = self.page(after.as_ref()).await?;
            if page.is_empty() {
                break;
            }
            for run in page {
                if namespace != Some(run.namespace_id) {
                    namespace = Some(run.namespace_id);
                    registry = self
                        .registry(run.namespace_id, Some(&mut plan.inventory))
                        .await?;
                }
                plan.examined += 1;
                let mut entry = Entry::new(&run);
                let review = Review {
                    repo,
                    activities,
                    registry: &registry,
                    legacy: !copy.complete,
                };
                match self.inspect(&review, &run, &mut entry, &mut plan).await {
                    Ok(work) => {
                        plan.originals_missing += work.repair.values.len() as u64;
                        plan.ordered_missing += work.rebuild.cells.len() as u64;
                        plan.ordered_reused += work.reused;
                        plan.repair.writes += work.publication_rows
                            + (work.repair.cells.len() + work.repair.values.len()) as u64;
                        plan.record(entry, false);
                    }
                    Err(e) if e.is::<sqlx::Error>() => return Err(e),
                    Err(_) => {
                        plan.digest = sha256_hex(&codec::encode(&(&plan.digest, &entry))?);
                        plan.record(entry, true);
                    }
                }
                after = Some(run.after());
            }
        }
        plan.copy.reads += plan.legacy_cells;
        plan.copy.writes = plan.legacy_cells + plan.legacy_values;
        plan.rebuild.reads += plan.ordered_missing + 2 * plan.ordered_reused;
        plan.rebuild.writes = plan.ordered_missing;
        plan.digest = sha256_hex(&codec::encode(&(
            &plan.digest,
            plan.legacy_cells,
            plan.legacy_values,
            plan.originals_missing,
            plan.ordered_missing,
        ))?);
        let approved = repair.progress()?;
        if !approved.digest.is_empty()
            && approved.inventory == plan.inventory
            && plan.live_leases == 0
        {
            plan.digest = approved.digest;
        }
        Ok(plan)
    }
}

impl Entry {
    fn new(run: &CurrentRun) -> Self {
        Self {
            run_key: run.run_key,
            published: (run.version.epoch, run.version.seq),
            source: None,
            pending: None,
            case: "invalid_publication",
        }
    }
}

struct Review<'a> {
    repo: &'a DsqlRunRepository,
    activities: &'a dyn ActivityTextSource,
    registry: &'a NamespaceRegistry,
    legacy: bool,
}

async fn read_text(conn: &mut PgConnection, run: &CurrentRun) -> Result<Stored> {
    let originals = sqlx::query_as::<_, (i64, Vec<u8>)>(
        "SELECT attr_id, value_data FROM execution_visibility_attr_value
         WHERE namespace_id=$1 AND run_key=$2 AND authority_epoch=$3
           AND source_transition_seq=$4 AND attr_type=6",
    )
    .bind(run.namespace_id)
    .bind(run.run_key)
    .bind(run.version.epoch)
    .bind(run.version.seq)
    .fetch_all(&mut *conn)
    .await?;
    // Compare both the primary-key discriminator and the predicate's
    // token, including the empty discriminator with a NULL token.
    let cells = sqlx::query_as(
        "SELECT attr_id, value_discriminator, text_token
         FROM execution_visibility_attr_cell
         WHERE namespace_id=$1 AND run_key=$2 AND authority_epoch=$3
           AND source_transition_seq=$4 AND attr_type=6",
    )
    .bind(run.namespace_id)
    .bind(run.run_key)
    .bind(run.version.epoch)
    .bind(run.version.seq)
    .fetch_all(conn)
    .await?;
    let mut stored = Stored {
        originals: originals.into_iter().collect(),
        ..Default::default()
    };
    stored.include_cells(cells);
    Ok(stored)
}

impl DsqlVisibilityStore {
    /// Apply the reviewed upgrade with every writer stopped. An interrupted
    /// apply accepts its original digest while its target inventory is unchanged.
    /// Returns the reviewed counts, or a completed no-op on a second invocation.
    pub async fn apply_visibility_upgrade(
        &self,
        repo: &DsqlRunRepository,
        activities: &dyn ActivityTextSource,
        digest: &str,
        confirmed: bool,
    ) -> Result<VisibilityUpgradePlan> {
        ensure!(
            confirmed,
            "confirm every writer is stopped with --confirm-stopped-writers"
        );
        let mut plan = self.plan_visibility_upgrade(repo, activities).await?;
        let Some(initial) = plan.approve(digest, confirmed)? else {
            return Ok(plan);
        };
        // Retain approval before the legacy copy moves its independent cursor.
        // Its marker and byte layout belong exclusively to that copy.
        self.begin_step(REPAIR, &initial).await?;
        ensure!(
            repo.live_writer_leases().await? == 0,
            "live writer leases prevent the visibility upgrade"
        );
        #[cfg(feature = "dsql-integration")]
        if INTERRUPT
            .try_with(|step| *step == ATTR_COPY_NAME)
            .unwrap_or(false)
        {
            self.copy_legacy_attributes_with(
                &CopyScope::cluster(),
                attributes::CopyLimits {
                    run_page: 1,
                    max_transactions: Some(1),
                    ..Default::default()
                },
            )
            .await?;
            anyhow::bail!("interrupted {ATTR_COPY_NAME}");
        }
        self.copy_legacy_attributes().await?;
        self.apply_step(repo, activities, REPAIR, &initial).await?;
        self.begin_step(WORDS, &initial).await?;
        self.apply_step(repo, activities, WORDS, &initial).await?;
        plan.completed = true;
        Ok(plan)
    }

    async fn begin_step(&self, name: &str, initial: &Progress) -> Result<()> {
        retry_conflicts(None, || async {
            let mut permit = self.director.acquire(DbClass::Projection).await?;
            let mut tx = permit.begin().await?;
            sqlx::query(
                "INSERT INTO execution_visibility_attr_copy(name,position_data)
                 VALUES($1,$2) ON CONFLICT DO NOTHING",
            )
            .bind(name)
            .bind(codec::encode(initial)?)
            .execute(&mut *tx)
            .await?;
            let current = marker(&mut tx, name, true).await?.progress()?;
            ensure!(
                current.digest == initial.digest && current.inventory == initial.inventory,
                "inventory differs from the interrupted visibility upgrade. \
                 Restore the reviewed data before resuming. \
                 See docs/operations/visibility-upgrade.md"
            );
            tx.commit().await?;
            Ok(())
        })
        .await
    }

    async fn apply_step(
        &self,
        repo: &DsqlRunRepository,
        activities: &dyn ActivityTextSource,
        name: &str,
        initial: &Progress,
    ) -> Result<()> {
        let mut namespace = None;
        let mut registry = NamespaceRegistry::default();
        loop {
            let current = self.read_marker(name).await?;
            if current.complete {
                return Ok(());
            }
            let mut progress = current.progress()?;
            ensure!(
                progress.digest == initial.digest,
                "visibility approval changed. Review a new plan."
            );
            ensure!(
                repo.live_writer_leases().await? == 0,
                "live writer leases prevent the visibility upgrade. Stop writers before resuming."
            );
            let page = self.page(progress.after.as_ref()).await?;
            let done = page.is_empty();
            for run in page {
                let mut entry = Entry::new(&run);
                if name == REPAIR && namespace != Some(run.namespace_id) {
                    namespace = Some(run.namespace_id);
                    registry = self.registry(run.namespace_id, None).await?;
                }
                let review = Review {
                    repo,
                    activities,
                    registry: &registry,
                    legacy: false,
                };
                self.apply_run(name, &run, &review, &mut entry)
                    .await
                    .with_context(|| {
                        format!(
                            "visibility upgrade stopped at {} version {:?} ({}) during {name}. \
                             Verify the source and review the plan before resuming.",
                            run.run_key, entry.published, entry.case
                        )
                    })?;
                progress.after = Some(run.after());
            }
            #[cfg(feature = "dsql-integration")]
            ensure!(
                !INTERRUPT.try_with(|step| *step == name).unwrap_or(false),
                "interrupted {name}"
            );
            // A page contains at most COPY_RUN_PAGE keys. Checkpoint only
            // after all their effects are durable. A lost reply replays at
            // most this page, never an earlier prefix or an unbounded suffix.
            retry_conflicts(None, || async {
                let mut permit = self.director.acquire(DbClass::Projection).await?;
                let mut tx = permit.begin().await?;
                let observed = marker(&mut tx, name, true).await?;
                if observed == current {
                    let sql = if done {
                        "UPDATE execution_visibility_attr_copy
                         SET position_data=$2, completed_at=now() WHERE name=$1"
                    } else {
                        "UPDATE execution_visibility_attr_copy
                         SET position_data=$2 WHERE name=$1"
                    };
                    sqlx::query(sql)
                        .bind(name)
                        .bind(codec::encode(&progress)?)
                        .execute(&mut *tx)
                        .await?;
                }
                tx.commit().await?;
                Ok(())
            })
            .await?;
            if done {
                return Ok(());
            }
        }
    }

    async fn apply_run(
        &self,
        name: &str,
        run: &CurrentRun,
        review: &Review<'_>,
        entry: &mut Entry,
    ) -> Result<()> {
        if name == REPAIR {
            let work = self
                .inspect(review, run, entry, &mut VisibilityUpgradePlan::default())
                .await?;
            if let Some(image) = work.publish {
                self.apply(&image, image.partition_id).await?;
                let mut permit = self.director.acquire(DbClass::Projection).await?;
                let actual = published(permit.connection()?, run).await?;
                check_image(run, &actual, &image)?;
                ensure!(
                    image_version(&image)? == (actual.version.epoch, actual.version.seq)
                        && actual.deleted
                            == (image.context.lifecycle_state == VisibilityLifecycleState::Deleted),
                    "guarded publication did not install the expected version"
                );
            } else if !work.repair.values.is_empty() {
                self.restore_values(run, work.repair).await?;
            }
        } else {
            entry.case = "invalid_text_data";
            let mut work = Work::default();
            {
                let mut permit = self.director.acquire(DbClass::Projection).await?;
                let row = published(permit.connection()?, run).await?;
                ensure!(row.version == run.version, "published version changed");
                if row.deleted {
                    return Ok(());
                }
                read_text(permit.connection()?, run)
                    .await?
                    .rebuild(&mut work)?;
            }
            self.write_batches(run, &work.rebuild.cells, &[]).await?;
            if !work.rebuild.cells.is_empty() {
                let mut verify = Work::default();
                let mut permit = self.director.acquire(DbClass::Projection).await?;
                read_text(permit.connection()?, run)
                    .await?
                    .rebuild(&mut verify)?;
                ensure!(
                    verify.rebuild.cells.is_empty(),
                    "ordered words are missing after rebuild"
                );
            }
        }
        Ok(())
    }

    async fn restore_values(&self, run: &CurrentRun, mut image: ImageAttributes) -> Result<()> {
        // Pre-stage only the internal tokens. The original and its ordered
        // cell commit together last, so an interruption cannot leave an
        // original that makes the repair skip a missing sentinel or token.
        image
            .cells
            .sort_by_key(|c| (c.cell.discriminator == text::ORDERED, c.attr_id));
        image.values.sort_by_key(|v| v.attr_id);
        let split = image
            .cells
            .partition_point(|c| c.cell.discriminator != text::ORDERED);
        let (tokens, ordered) = image.cells.split_at(split);
        ensure!(
            ordered.len() == image.values.len(),
            "missing ordered Text cell"
        );
        self.write_batches(run, tokens, &[]).await?;
        self.write_batches(run, ordered, &image.values).await
    }

    async fn write_batches(
        &self,
        run: &CurrentRun,
        cells: &[super::ImageCell],
        values: &[attributes::ImageValue],
    ) -> Result<()> {
        for range in batch_ranges(cells, values) {
            let originals = if values.is_empty() {
                values
            } else {
                &values[range.clone()]
            };
            self.write_batch(run, &cells[range], originals).await?;
        }
        Ok(())
    }

    async fn write_batch(
        &self,
        run: &CurrentRun,
        cells: &[super::ImageCell],
        values: &[attributes::ImageValue],
    ) -> Result<()> {
        retry_conflicts(None, || async {
            let mut permit = self.director.acquire(DbClass::Projection).await?;
            let mut tx = permit.begin().await?;
            guard_publication(&mut tx, run).await?;
            insert_cells(
                &mut tx,
                NamespaceId(run.namespace_id),
                RunKey(run.run_key),
                run.version,
                cells,
            )
            .await?;
            insert_values(
                &mut tx,
                NamespaceId(run.namespace_id),
                RunKey(run.run_key),
                run.version,
                values,
            )
            .await?;
            tx.commit().await?;
            Ok(())
        })
        .await
    }
}

// A normal admitted image fits comfortably in one storage part. Imported
// values can be wider. Keep variable bytes per batch within the existing
// part budget, isolating an exceptional pair so it never inflates its peers.
fn batch_ranges<'a>(
    cells: &'a [super::ImageCell],
    values: &'a [attributes::ImageValue],
) -> impl Iterator<Item = std::ops::Range<usize>> + 'a {
    let mut start = 0;
    std::iter::from_fn(move || {
        if start == cells.len() {
            return None;
        }
        let mut end = start;
        let mut bytes = 0;
        for (i, item) in cells
            .iter()
            .enumerate()
            .skip(start)
            .take(ROWS_PER_STATEMENT)
        {
            let c = &item.cell;
            bytes += c.discriminator.len()
                + c.text_token.as_ref().map_or(0, String::len)
                + values.get(i).map_or(0, |v| v.value_data.len());
            if bytes > tokeira_storage::value_parts::PART_BYTES && i != start {
                break;
            }
            end = i + 1;
        }
        let range = start..end;
        start = end;
        Some(range)
    })
}

#[cfg(test)]
#[path = "dsql_upgrade_tests.rs"]
mod tests;
