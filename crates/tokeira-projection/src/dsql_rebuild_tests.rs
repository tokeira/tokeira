//! The visibility pass's statements against an operator-owned ephemeral Aurora DSQL
//! cluster. No connection occurs unless the dedicated test URL is provided. Each test
//! works in a namespace of its own and never moves the pass's position, which the
//! cluster has only one of. The engine's `live_embedded_attr_copy` runs a whole pass,
//! on a cluster of its own.

use std::sync::{Arc, Mutex};

use anyhow::{Context as _, Result, ensure};
use async_trait::async_trait;
use tokeira_storage::{ProjectionRecord, dsql::query_plan_for_tests::generic_plan};
use tokeira_types::{ArchetypeId, NamespaceId, RunKey, SearchAttrValue, SearchAttributes};
use tracing::{
    Event, Metadata, Subscriber,
    field::{Field, Visit},
    span,
};
use uuid::Uuid;

use super::{
    DsqlVisibilityStore, Version,
    attributes::{
        CurrentRun, ImageAttributes, RUN_PAGE, RUNS_AFTER_ARCHETYPE, RUNS_AFTER_IN_ARCHETYPE,
        RUNS_AFTER_NAMESPACE, count_below,
    },
    bounded_apply_tests::Live,
    insert_cells,
    rebuild::{
        DsqlRebuild, PUBLISHED, RECORD, RECORDS_AFTER_NAMESPACE, RECORDS_AFTER_RUN,
        RECORDS_FROM_HEAD,
    },
    unresolved::UnresolvedRun,
    upgrade::reason,
    visibility_pass::{ActivityTextSource, Guarded, Inserted, RebuildStore, Settled, settle},
};
use crate::{ApplyOutcome, CompiledFilter, PageBounds, ProjectionSink, SortOrder, VisibilityStore};

#[derive(Debug)]
struct NoActivities;

#[async_trait]
impl ActivityTextSource for NoActivities {
    fn activity_archetype(&self) -> u32 {
        21
    }

    async fn read_activity(
        &self,
        _: NamespaceId,
        _: &str,
        _: RunKey,
    ) -> Result<Option<ProjectionRecord>> {
        Ok(None)
    }
}

fn rebuild(live: &Live) -> DsqlRebuild<'_> {
    DsqlRebuild {
        visibility: DsqlVisibilityStore::new(live.store.connection_director_arc()).writer(),
        runs: live.store.run_repository(),
        activities: Box::new(NoActivities),
    }
}

/// The publication of `image`.
fn published(image: &ProjectionRecord) -> CurrentRun {
    CurrentRun {
        namespace_id: image.context.namespace_id.0,
        archetype_id: i64::from(image.context.archetype_id.0),
        run_key: image.run_key.0,
        version: Version::of_image(image),
    }
}

async fn record_of(live: &Live, image: &ProjectionRecord) -> Result<Option<UnresolvedRun>> {
    rebuild(live)
        .recorded(live.namespace_id.0, image.run_key.0)
        .await
}

fn is_conflict(error: sqlx::Error) -> bool {
    DsqlVisibilityStore::is_occ_conflict(&error.into())
}

// Each order of a publication and the record of the version before it: whichever commits
// second is refused, so the record never outlives the version it is about.
#[tokio::test]
async fn dsql_a_publication_and_the_record_of_the_version_before_it_exclude_each_other()
-> Result<()> {
    let Some(live) = Live::connect().await? else {
        return Ok(());
    };
    let checked = async {
        let first = live.image(RunKey(Uuid::new_v4()), 1, vec![]);
        let second = live.image(first.run_key, 2, vec![]);
        live.visibility.apply(&first, 0).await?;
        let run = published(&first);

        // The publication commits while the record's transaction is open.
        let mut recording = live.pool.begin().await?;
        let recorded =
            DsqlVisibilityStore::record_unresolved(&mut recording, &run, reason::ABSENT).await?;
        ensure!(recorded == Guarded::Done);
        ensure!(live.visibility.apply(&second, 0).await? == ApplyOutcome::Advanced);
        let refused = recording.commit().await.expect_err("the run has moved");
        ensure!(is_conflict(refused), "refused for another reason");
        ensure!(record_of(&live, &first).await?.is_none());
        // Trying again finds that the run has moved.
        let store = rebuild(&live);
        ensure!(store.record(&run, reason::ABSENT).await? == Guarded::Moved);

        // The record commits after a publication has counted none and before it
        // commits. The publication's statements are the sink's, in its order.
        let run = published(&second);
        let mut publishing = live.pool.begin().await?;
        let next = Version {
            seq: 3,
            ..run.version
        };
        let below = count_below(&mut publishing, live.namespace_id, first.run_key, next).await?;
        ensure!(below.unresolved == 0);
        sqlx::query(
            "UPDATE execution_visibility_current SET source_transition_seq = 3
             WHERE namespace_id = $1 AND archetype_id = 0 AND run_key = $2",
        )
        .bind(live.namespace_id.0)
        .bind(first.run_key.0)
        .execute(&mut *publishing)
        .await?;
        ensure!(store.record(&run, reason::ABSENT).await? == Guarded::Done);
        let refused = publishing.commit().await.expect_err("the run has a record");
        ensure!(is_conflict(refused), "refused for another reason");
        ensure!(record_of(&live, &first).await?.is_some());

        // The sink tries again, sees the record and removes it.
        let third = live.image(first.run_key, 3, vec![]);
        ensure!(live.visibility.apply(&third, 0).await? == ApplyOutcome::Advanced);
        ensure!(record_of(&live, &first).await?.is_none());
        Ok(())
    }
    .await;
    live.finish().await?;
    checked
}

// The same with the calls that production makes, raced a number of times.
#[tokio::test]
async fn dsql_no_record_is_left_behind_a_racing_publication() -> Result<()> {
    let Some(live) = Live::connect().await? else {
        return Ok(());
    };
    let checked = async {
        let store = rebuild(&live);
        let key = RunKey(Uuid::new_v4());
        live.visibility
            .apply(&live.image(key, 1, vec![]), 0)
            .await?;
        for seq in 1..=20 {
            let run = published(&live.image(key, seq, vec![]));
            let newer = live.image(key, seq + 1, vec![]);
            let (recorded, applied) = tokio::join!(
                store.record(&run, reason::ABSENT),
                live.visibility.apply(&newer, 0)
            );
            // Either call may come first. Only what they leave counts.
            let _ = recorded?;
            ensure!(applied? == ApplyOutcome::Advanced);
            let left = record_of(&live, &newer).await?;
            ensure!(left.is_none(), "after {seq}: {left:?}");
        }
        // A deletion's publication removes it as well.
        let mut deletion = live.image(key, 22, vec![]);
        deletion.context.lifecycle_state = tokeira_types::VisibilityLifecycleState::Deleted;
        let run = published(&live.image(key, 21, vec![]));
        ensure!(store.record(&run, reason::ABSENT).await? == Guarded::Done);
        live.visibility.apply(&deletion, 0).await?;
        ensure!(record_of(&live, &deletion).await?.is_none());
        ensure!(store.record(&published(&deletion), reason::ABSENT).await? == Guarded::Moved);
        Ok(())
    }
    .await;
    live.finish().await?;
    checked
}

#[tokio::test]
async fn dsql_restored_rows_are_never_added_to_a_newer_publication() -> Result<()> {
    let Some(live) = Live::connect().await? else {
        return Ok(());
    };
    let checked = async {
        let attrs = live.register_text("Notes", 1).await?;
        let value = SearchAttrValue::Text("東京".into());
        let cells = ImageAttributes::build(&[(attrs[0].1.clone(), value)])?.cells;
        let first = live.image(RunKey(Uuid::new_v4()), 1, vec![]);
        live.visibility.apply(&first, 0).await?;
        let run = published(&first);
        let mut tx = live.pool.begin().await?;
        ensure!(
            DsqlVisibilityStore::guard_publication(&mut tx, &run)
                .await?
                .is_some()
        );
        insert_cells(
            &mut tx,
            live.namespace_id,
            first.run_key,
            run.version,
            &cells,
        )
        .await?;
        let second = live.image(first.run_key, 2, vec![]);
        live.visibility.apply(&second, 0).await?;
        let refused = tx.commit().await.expect_err("the run has moved");
        ensure!(is_conflict(refused), "refused for another reason");
        ensure!(live.cells_at(first.run_key, run.version).await? == 0);
        let store = rebuild(&live);
        ensure!(store.insert(&run, &cells, &[]).await? == Inserted::Moved);
        ensure!(live.cells_at(first.run_key, run.version).await? == 0);

        // The pass reads rows back only when some of them were there already.
        let run = published(&second);
        let (one, all) = (&cells[..1], cells.as_slice());
        ensure!(store.insert(&run, one, &[]).await? == Inserted::All);
        ensure!(store.insert(&run, all, &[]).await? == Inserted::Fewer);
        ensure!(store.insert(&run, all, &[]).await? == Inserted::Fewer);
        ensure!(live.cells_at(first.run_key, run.version).await? == i64::try_from(all.len())?);
        Ok(())
    }
    .await;
    live.finish().await?;
    checked
}

// A component of an embedding host needs only its stored values. That makes it the run
// whose rows can be completed here without a state to read.
#[tokio::test]
async fn dsql_a_run_gets_its_ordered_words_and_loses_its_record() -> Result<()> {
    let Some(live) = Live::connect().await? else {
        return Ok(());
    };
    let checked = async {
        let attrs = live.register_text("Notes", 1).await?;
        let value = SearchAttrValue::Text("hello world".into());
        let mut image = live.image(RunKey(Uuid::new_v4()), 1, vec![(attrs[0].0.clone(), value)]);
        image.context.archetype_id = ArchetypeId(99);
        live.visibility.apply(&image, 0).await?;
        let whole = live
            .cells_at(image.run_key, Version::of_image(&image))
            .await?;
        sqlx::query(
            "DELETE FROM execution_visibility_attr_cell
             WHERE namespace_id = $1 AND run_key = $2 AND value_discriminator = $3",
        )
        .bind(live.namespace_id.0)
        .bind(image.run_key.0)
        .bind(crate::text::ORDERED)
        .execute(&live.pool)
        .await?;
        let store = rebuild(&live);
        let run = published(&image);
        ensure!(store.record(&run, reason::READ_FAILED).await? == Guarded::Done);
        let filter = CompiledFilter {
            archetype: Some(image.context.archetype_id),
            expr: None,
        };
        let page = live
            .visibility
            .list_executions(
                live.namespace_id,
                &filter,
                SortOrder::Default,
                &PageBounds {
                    limit: 1,
                    after: None,
                },
            )
            .await?;
        ensure!(page.rows.len() == 1 && page.rows[0].run_key == image.run_key);
        let count = live
            .visibility
            .count_executions(live.namespace_id, &filter, None)
            .await?;
        ensure!(count.total_count == 1);
        ensure!(record_of(&live, &image).await?.is_some());
        let registrations = store.registrations(live.namespace_id.0).await?;
        ensure!(registrations.has_text);
        let mut settled = Vec::new();
        for _ in 0..2 {
            settled.push(
                settle(&store, &registrations, &run)
                    .await
                    .map_err(|fault| anyhow::anyhow!("{fault:?}"))?,
            );
        }
        ensure!(
            settled == [Settled::GivenWords, Settled::Complete],
            "{settled:?}"
        );
        let cells = live.cells_at(image.run_key, run.version).await?;
        ensure!(cells == whole, "{cells} of {whole} cells");
        ensure!(record_of(&live, &image).await?.is_none());
        Ok(())
    }
    .await;
    live.finish().await?;
    checked
}

#[tokio::test]
async fn dsql_a_large_registry_is_not_kept_and_an_images_own_names_are_read() -> Result<()> {
    let Some(live) = Live::connect().await? else {
        return Ok(());
    };
    let checked = async {
        let attrs = live.register_text("Notes", RUN_PAGE).await?;
        let store = rebuild(&live);
        let namespace = live.namespace_id.0;
        let registrations = store.registrations(namespace).await?;
        ensure!(registrations.has_text && registrations.cached.is_none());
        let names = [&attrs[0], &attrs[RUN_PAGE - 1]];
        let mut attributes = SearchAttributes::default();
        for (name, _) in names {
            let value = SearchAttrValue::Text("hello".into());
            attributes.0.insert(name.clone(), value);
        }
        attributes
            .0
            .insert("Unregistered".into(), SearchAttrValue::Text("hello".into()));
        let selected = store.registrations_of(namespace, &attributes).await?;
        ensure!(selected.len() == 2);
        for (name, attr) in names {
            ensure!(selected.get(name) == Some(attr));
        }
        let none = store.registrations(Uuid::new_v4()).await?;
        ensure!(!none.has_text && none.cached.is_some_and(|cached| cached.is_empty()));

        // One damaged registration is named, and the others are read, on every page.
        let damaged = &attrs[RUN_PAGE - 1].0;
        let damage = "UPDATE sa_registry SET attr_type = 99
                      WHERE namespace_id = $1 AND attr_name = $2";
        sqlx::query(damage)
            .bind(namespace)
            .bind(damaged)
            .execute(&live.pool)
            .await?;
        let registrations = store.registrations(namespace).await?;
        ensure!(registrations.has_text && registrations.cached.is_none());
        ensure!(registrations.damaged == [damaged.clone()].into());
        Ok(())
    }
    .await;
    live.finish().await?;
    checked
}

#[tokio::test]
async fn dsql_records_are_read_a_page_at_a_time() -> Result<()> {
    let Some(live) = Live::connect().await? else {
        return Ok(());
    };
    let checked = async {
        let count = RUN_PAGE + 3;
        let mut keys: Vec<_> = (0..count).map(|_| Uuid::new_v4()).collect();
        let mut insert = sqlx::QueryBuilder::<sqlx::Postgres>::new(
            "INSERT INTO visibility_unresolved (namespace_id, run_key, archetype_id, \
             workflow_id, run_id, authority_epoch, source_transition_seq, reason) ",
        );
        insert.push_values(&keys, |mut row, key| {
            row.push_bind(live.namespace_id.0)
                .push_bind(*key)
                .push_bind(0i64)
                .push_bind("order")
                .push_bind(*key)
                .push_bind(0i64)
                .push_bind(1i64)
                .push_bind(reason::ABSENT);
        });
        insert.build().execute(&live.pool).await?;
        keys.sort_unstable();
        let store = rebuild(&live);
        let mut after = (live.namespace_id.0, Uuid::nil());
        let mut read = Vec::new();
        loop {
            // Another suite's records may follow this namespace's.
            let page = store.records(Some(after)).await?;
            ensure!(page.len() <= RUN_PAGE);
            let own: Vec<_> = page
                .iter()
                .filter(|run| run.namespace_id == live.namespace_id.0)
                .map(|run| run.run_key)
                .collect();
            let Some(last) = own.last() else {
                break;
            };
            after.1 = *last;
            read.extend(own);
        }
        ensure!(read == keys, "read {} of {count}", read.len());
        ensure!(!store.records(None).await?.is_empty());
        Ok(())
    }
    .await;
    live.finish().await?;
    checked
}

#[tokio::test]
async fn dsql_the_page_and_record_reads_seek_the_primary_keys() -> Result<()> {
    let Some(live) = Live::connect().await? else {
        return Ok(());
    };
    let mut plans = Vec::new();
    let mut connection = live.pool.acquire().await?;
    for (sql, table, column) in [
        (
            RUNS_AFTER_IN_ARCHETYPE,
            "execution_visibility_current",
            "run_key >",
        ),
        (
            RUNS_AFTER_ARCHETYPE,
            "execution_visibility_current",
            "archetype_id >",
        ),
        (
            RUNS_AFTER_NAMESPACE,
            "execution_visibility_current",
            "namespace_id >",
        ),
        (PUBLISHED, "execution_visibility_current", "run_key ="),
        (PUBLISHED, "visibility_unresolved", "run_key ="),
        (RECORD, "visibility_unresolved", "run_key ="),
        (RECORDS_AFTER_RUN, "visibility_unresolved", "run_key >"),
        (
            RECORDS_AFTER_NAMESPACE,
            "visibility_unresolved",
            "namespace_id >",
        ),
    ] {
        let plan = generic_plan(&mut connection, sql).await;
        plans.push((table, column, plan.with_context(|| sql.to_owned())));
    }
    let head = generic_plan(&mut connection, RECORDS_FROM_HEAD).await;
    drop(connection);
    live.finish().await?;
    for (table, column, plan) in plans {
        let plan = plan?;
        let index = format!("using {table}_pkey");
        assert!(plan.iter().any(|line| line.contains(&index)), "{plan:#?}");
        assert!(
            plan.iter()
                .any(|line| line.contains("Index Cond:") && line.contains(column)),
            "{column} in {plan:#?}"
        );
        assert!(
            !plan.iter().any(|line| line.contains("Sort")),
            "the key gives the order: {plan:#?}"
        );
    }
    let head = head?;
    assert!(
        head.iter()
            .any(|line| line.contains("using visibility_unresolved_pkey")),
        "{head:#?}"
    );
    Ok(())
}

/// Keeps the summary of each statement that SQLx reports.
#[derive(Clone, Default)]
struct Statements(Arc<Mutex<Vec<String>>>);

impl Visit for &Statements {
    fn record_str(&mut self, field: &Field, value: &str) {
        if field.name() == "summary" {
            let mut summaries = self.0.lock().expect("no test panics while it holds this");
            summaries.push(value.to_owned());
        }
    }

    fn record_debug(&mut self, _: &Field, _: &dyn std::fmt::Debug) {}
}

impl Subscriber for Statements {
    fn enabled(&self, metadata: &Metadata<'_>) -> bool {
        metadata.target() == "sqlx::query"
    }

    fn new_span(&self, _: &span::Attributes<'_>) -> span::Id {
        span::Id::from_u64(1)
    }

    fn record(&self, _: &span::Id, _: &span::Record<'_>) {}

    fn record_follows_from(&self, _: &span::Id, _: &span::Id) {}

    fn event(&self, event: &Event<'_>) {
        event.record(&mut &*self);
    }

    fn enter(&self, _: &span::Id) {}

    fn exit(&self, _: &span::Id) {}
}

#[tokio::test]
async fn dsql_only_a_recorded_run_costs_its_publication_a_statement() -> Result<()> {
    let Some(live) = Live::connect().await? else {
        return Ok(());
    };
    let checked = async {
        let attrs = live.register_text("Notes", 1).await?;
        let key = RunKey(Uuid::new_v4());
        let image = |seq| {
            let value = SearchAttrValue::Text("hello world".into());
            live.image(key, seq, vec![(attrs[0].0.clone(), value)])
        };
        live.visibility.apply(&image(1), 0).await?;
        let statements = async |seq| {
            let seen = Statements::default();
            let guard = tracing::subscriber::set_default(seen.clone());
            let applied = live.visibility.apply(&image(seq), 0).await;
            drop(guard);
            ensure!(applied? == ApplyOutcome::Advanced);
            let mut seen = std::mem::take(&mut *seen.0.lock().unwrap());
            // The store settles a returned connection with this, in its own time.
            seen.retain(|sql| sql != "ROLLBACK");
            anyhow::Ok(seen)
        };
        let ordinary = statements(2).await?;
        ensure!(!ordinary.is_empty(), "SQLx reported no statement");
        ensure!(ordinary == statements(3).await?);
        let removes = |sql: &String| sql.starts_with("DELETE FROM visibility_unresolved");
        ensure!(!ordinary.iter().any(removes), "{ordinary:#?}");

        let run = published(&image(3));
        ensure!(rebuild(&live).record(&run, reason::ABSENT).await? == Guarded::Done);
        let mut recorded = statements(4).await?;
        let before = recorded.len();
        recorded.retain(|sql| !removes(sql));
        ensure!(recorded.len() + 1 == before, "{recorded:#?}");
        ensure!(recorded == ordinary, "{recorded:#?}");
        ensure!(record_of(&live, &image(4)).await?.is_none());
        Ok(())
    }
    .await;
    live.finish().await?;
    checked
}
