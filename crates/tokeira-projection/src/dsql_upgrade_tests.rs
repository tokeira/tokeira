//! Model the released layouts with the writer's real row builders. The live
//! cutover test additionally checks cursors and state reads against DSQL.

#[cfg(feature = "dsql-integration")]
use super::super::bounded_apply_tests::Live;
use super::{super::tests::test_projection_context, *};
use crate::{
    AttrId, ComponentQuery, ComponentVisibility, InMemoryVisibilityStore, VisibilitySink,
    VisibilityStore,
};
use std::sync::Arc;
use tokeira_types::{ExecutionStatus, TransitionSeq};

fn fixture() -> (CurrentRun, Published, ProjectionRecord) {
    let context = test_projection_context(ExecutionStatus::Running);
    let version = Version { epoch: 0, seq: 7 };
    let run = CurrentRun {
        namespace_id: context.namespace_id.0,
        archetype_id: 0,
        run_key: Uuid::new_v4(),
        version,
    };
    let published = Published {
        id: context.business_id.clone(),
        run_id: context.run_id.0,
        deleted: false,
        version,
    };
    let image = ProjectionRecord {
        run_key: RunKey(run.run_key),
        context,
        transition_seq: TransitionSeq(8),
        partition_id: 0,
        fanout: 1,
    };
    (run, published, image)
}

fn registry() -> Registry {
    [(
        "Notes".to_owned(),
        AttrDescriptor {
            attr_id: AttrId(7),
            attr_type: SearchAttrType::Text,
        },
    )]
    .into()
}

fn notes(value: Option<&str>) -> SearchAttributes {
    SearchAttributes(
        value
            .map(|s| ("Notes".to_owned(), SearchAttrValue::Text(s.to_owned())))
            .into_iter()
            .collect(),
    )
}

#[test]
fn review_refuses_missing_confirmation_live_writers_changes_and_unresolved_keys() {
    let mut plan = VisibilityUpgradePlan {
        digest: "reviewed".into(),
        ..Default::default()
    };
    assert!(!plan.completed());
    assert_eq!(serde_json::to_value(&plan).unwrap()["completed"], false);
    assert!(plan.approve("reviewed", true).is_ok());
    assert!(plan.approve("reviewed", false).is_err());
    assert!(plan.approve("changed", true).is_err());
    plan.live_leases = 1;
    assert!(plan.approve("reviewed", true).is_err());
    plan.completed = true;
    assert!(plan.completed());
    assert_eq!(serde_json::to_value(&plan).unwrap()["completed"], true);
    assert_eq!(plan.approve("reviewed", true).unwrap(), None);
    plan.completed = false;
    plan.live_leases = 0;
    let (run, _, _) = fixture();
    for _ in 0..110 {
        plan.record(Entry::new(&run), true);
    }
    assert_eq!((plan.unresolved_count, plan.unresolved.len()), (110, 100));
    for case in ["restore_workflow", "publish_activity", "rebuild_component"] {
        for _ in 0..250 {
            plan.record(
                Entry {
                    case,
                    ..Entry::new(&run)
                },
                false,
            );
        }
        assert_eq!(plan.case_counts[case], 250);
        assert_eq!(
            plan.cases.iter().filter(|entry| entry.case == case).count(),
            100
        );
    }
    assert_eq!(plan.cases.len(), 400);
    let refusal = plan.approve("reviewed", true).unwrap_err().to_string();
    assert!(refusal.contains(&run.run_key.to_string()) && refusal.contains("v0.1.x"));
}

#[test]
fn newer_images_require_consistent_identity_and_deletion_evidence() {
    let (run, row, state) = fixture();
    let mut entry = Entry::new(&run);
    let check =
        |state, pending, entry: &mut Entry| choose_workflow(&run, &row, state, pending, entry);
    assert_eq!(check(Some(state.clone()), None, &mut entry).unwrap(), state);
    assert_eq!(entry.case, "publish_state");
    let mut pending = state.clone();
    pending.context.history_size_bytes = 234;
    assert_eq!(
        check(Some(state.clone()), Some(pending.clone()), &mut entry).unwrap(),
        pending
    );
    assert_eq!(entry.case, "publish_pending");
    let mut inconsistent = pending.clone();
    inconsistent.context.search_attributes = notes(Some("other"));
    assert!(check(Some(state.clone()), Some(inconsistent), &mut entry).is_err());
    let mut old = state.clone();
    old.transition_seq = TransitionSeq(6);
    assert!(check(Some(old.clone()), None, &mut entry).is_err());
    assert!(check(None, None, &mut entry).is_err());
    assert!(check(None, Some(pending.clone()), &mut entry).is_err());
    old.context.lifecycle_state = VisibilityLifecycleState::Deleted;
    assert!(check(None, Some(old), &mut entry).is_err());
    pending.context.lifecycle_state = VisibilityLifecycleState::Deleted;
    assert_eq!(
        check(None, Some(pending.clone()), &mut entry).unwrap(),
        pending
    );
    assert_eq!(entry.case, "publish_deletion");
    for bad in 0..6 {
        let mut wrong = pending.clone();
        match bad {
            0 => wrong.run_key = RunKey(Uuid::new_v4()),
            1 => wrong.context.run_id.0 = Uuid::new_v4(),
            2 => wrong.context.namespace_id = NamespaceId::new(),
            3 => wrong.context.business_id.push('x'),
            4 => wrong.context.authority_epoch = 2,
            _ => wrong.context.archetype_id.0 = 1,
        }
        assert!(check(None, Some(wrong), &mut entry).is_err());
        assert_eq!(entry.case, "identity_mismatch");
    }
}

#[test]
fn internal_tokens_must_match_the_writer_including_the_tokenless_sentinel() {
    for value in ["hello world hello", "東京", ""] {
        let attrs = notes(Some(value));
        let mut stored = Stored::default();
        let original = exact(&registry(), &attrs, &stored).unwrap();
        install(&mut stored, &original);
        assert!(exact(&registry(), &attrs, &stored).is_ok());
        let (key, token) = stored.internal.pop_first().unwrap();
        assert!(exact(&registry(), &attrs, &stored).is_err());
        stored.internal.insert(key.clone(), Some("other".into()));
        assert!(exact(&registry(), &attrs, &stored).is_err());
        stored.internal.insert(key, token);
        stored
            .internal
            .insert((7, "extra".into()), Some("extra".into()));
        assert!(exact(&registry(), &attrs, &stored).is_err());
        stored.originals.clear();
        assert!(stored.verify_internal(&original.repair, true).is_err());
    }
}

#[test]
fn extension_rebuild_needs_only_the_stored_original() {
    let mut stored = Stored::default();
    stored.include_cells(vec![(7, String::new(), None)]);
    stored.originals.insert(
        7,
        codec::encode(&SearchAttrValue::Text("東京".into())).unwrap(),
    );
    let mut work = Work::default();
    stored.rebuild(&mut work).unwrap();
    install(&mut stored, &work);
    assert_eq!(stored.ordered[&7], Some(text::sequence("東京")));
    assert!(work.publish.is_none() && work.repair.cells.is_empty());
}

#[tokio::test]
async fn activity_root_advances_the_guarded_sink_only_when_newer() {
    let (mut run, row, mut root) = fixture();
    run.archetype_id = 21;
    run.run_key = row.run_id;
    root.run_key = RunKey(run.run_key);
    root.context.archetype_id.0 = 21;
    let mut entry = Entry::new(&run);
    let mut previous = root.clone();
    previous.transition_seq = TransitionSeq(7);
    choose_activity(&run, &row, Some(previous.clone()), &mut entry).unwrap();
    assert_eq!(entry.case, "exact_activity");
    let mut older = previous.clone();
    older.transition_seq = TransitionSeq(6);
    assert!(choose_activity(&run, &row, Some(older.clone()), &mut entry).is_err());
    assert_eq!(entry.case, "activity_version_mismatch");
    older.context.authority_epoch = 1;
    choose_activity(&run, &row, Some(older), &mut entry).unwrap();
    assert_eq!(entry.case, "publish_activity");
    let mut wrong = root.clone();
    wrong.context.business_id.push('x');
    assert!(choose_activity(&run, &row, Some(wrong), &mut entry).is_err());
    assert!(choose_activity(&run, &row, None, &mut entry).is_err());
    let ns = NamespaceId(run.namespace_id);
    let store = InMemoryVisibilityStore::default();
    store
        .register_attr(ns, "Notes".into(), SearchAttrType::Text)
        .await
        .unwrap();
    let sink = VisibilitySink::new(store.clone());
    let handle = ComponentVisibility::new(Arc::new(store), ns, root.context.archetype_id);
    sink.apply(&previous, 0).await.unwrap();
    root.context.search_attributes = notes(Some("東京"));
    let publish = choose_activity(&run, &row, Some(root), &mut entry).unwrap();
    assert_eq!(entry.case, "publish_activity");
    for image in [&publish, &publish, &previous] {
        sink.apply(image, 0).await.unwrap();
        assert_eq!(handle.count(Some("Notes = '東京'")).await.unwrap(), 1);
    }
}

#[cfg(feature = "dsql-integration")]
#[tokio::test]
async fn dsql_upgrade_hashes_the_whole_registry_and_resolves_only_image_names() -> Result<()> {
    let Some(live) = Live::connect().await? else {
        return Ok(());
    };
    let checked = async {
        let attrs = live.register_text("Notes", COPY_RUN_PAGE).await?;
        let mut before = String::new();
        let ns = live.namespace_id;
        let registry = live.visibility.registry(ns.0, Some(&mut before)).await?;
        ensure!(
            registry.has_text && registry.cached.is_none(),
            "unbounded registry"
        );
        let last = live.register_text("Tail", 1).await?.remove(0);
        let mut after = String::new();
        live.visibility.registry(ns.0, Some(&mut after)).await?;
        ensure!(before != after, "last page missing from inventory");
        let image = live.image(
            RunKey(Uuid::new_v4()),
            1,
            vec![
                (attrs[0].0.clone(), SearchAttrValue::Text("hello".into())),
                (last.0.clone(), SearchAttrValue::Text("東京".into())),
            ],
        );
        let selected = live.visibility.image_registry(&image).await?;
        assert_eq!(selected.len(), 2);
        assert_eq!(selected[&last.0].attr_id, last.1.attr_id);
        Ok(())
    }
    .await;
    live.finish().await?;
    checked
}

#[cfg(feature = "dsql-integration")]
#[tokio::test]
async fn dsql_upgrade_batch_conflicts_with_a_newer_publication() -> Result<()> {
    let Some(live) = Live::connect().await? else {
        return Ok(());
    };
    let checked = async {
        let key = RunKey(Uuid::new_v4());
        let mut image = live.image(key, 1, vec![]);
        live.visibility.apply(&image, 0).await?;
        let run = CurrentRun {
            namespace_id: live.namespace_id.0,
            archetype_id: 0,
            run_key: key.0,
            version: Version {
                epoch: image.context.authority_epoch,
                seq: 1,
            },
        };
        let mut tx = live.pool.begin().await?;
        guard_publication(&mut tx, &run).await?;
        let cells = exact(&registry(), &notes(Some("東京")), &Stored::default())?
            .repair
            .cells;
        insert_cells(&mut tx, live.namespace_id, key, run.version, &cells).await?;
        image.transition_seq = TransitionSeq(2);
        live.visibility.apply(&image, 0).await?;
        let error = tx.commit().await.expect_err("publication advanced").into();
        ensure!(DsqlVisibilityStore::is_occ_conflict(&error), "{error}");
        ensure!(
            live.cells_at(key, run.version).await? == 0,
            "conflicted batch committed"
        );
        Ok(())
    }
    .await;
    live.finish().await?;
    checked
}

#[test]
fn incompatible_values_fail_without_replacing_the_original() {
    let orphan = Stored {
        internal: [((7, "hello".into()), Some("hello".into()))].into(),
        ..Default::default()
    };
    assert!(exact(&registry(), &notes(None), &orphan).is_err());
    assert!(exact(&registry(), &notes(Some("hello")), &orphan).is_ok());
    for bytes in [
        vec![255],
        codec::encode(&SearchAttrValue::Int(7)).unwrap(),
        codec::encode(&SearchAttrValue::Text("wrong".into())).unwrap(),
    ] {
        let stored = Stored {
            originals: [(7, bytes)].into(),
            ..Default::default()
        };
        assert!(exact(&registry(), &notes(Some("東京")), &stored).is_err());
    }
    let mut stored = Stored {
        internal: [((7, String::new()), None)].into(),
        originals: [(
            7,
            codec::encode(&SearchAttrValue::Text("東京".into())).unwrap(),
        )]
        .into(),
        ..Default::default()
    };
    assert!(exact(&registry(), &notes(None), &stored).is_err());
    for token in [None, Some("/".to_owned())] {
        stored.ordered.insert(7, token);
        assert!(exact(&registry(), &notes(Some("東京")), &stored).is_err());
    }
}

fn install(stored: &mut Stored, work: &Work) {
    for v in &work.repair.values {
        stored
            .originals
            .entry(v.attr_id)
            .or_insert_with(|| v.value_data.clone());
    }
    for c in work.repair.cells.iter().chain(work.rebuild.cells.iter()) {
        if c.cell.discriminator == text::ORDERED {
            stored
                .ordered
                .entry(c.attr_id)
                .or_insert_with(|| c.cell.text_token.clone());
        } else {
            stored.internal.insert(
                (c.attr_id, c.cell.discriminator.clone()),
                c.cell.text_token.clone(),
            );
        }
    }
}

#[tokio::test]
async fn released_workflows_and_activity_roots_repair_once_and_answer_list_and_count() {
    for layout in ["early", "component_sentinel", "versioned"] {
        for activity in [false, true] {
            for (index, value) in [
                Some("東京"),
                Some("!!!"),
                Some(""),
                Some("hello world"),
                None,
                None,
            ]
            .into_iter()
            .enumerate()
            {
                let (run, _, mut record) = fixture();
                if activity {
                    record.context.archetype_id.0 = 21;
                }
                let store = InMemoryVisibilityStore::default();
                let ns = NamespaceId(run.namespace_id);
                let sink = VisibilitySink::new(store.clone());
                store
                    .register_attr(ns, "Notes".into(), SearchAttrType::Text)
                    .await
                    .unwrap();
                let handle =
                    ComponentVisibility::new(Arc::new(store), ns, record.context.archetype_id);
                let mut stored = Stored::default();
                let retained = value.filter(|v| {
                    !crate::types::text_search_tokens(v).is_empty()
                        || (activity && layout != "early")
                });
                if let Some(s) = retained {
                    let original = exact(&registry(), &notes(Some(s)), &stored).unwrap();
                    install(&mut stored, &original);
                    stored.ordered.clear();
                }
                if index == 5 {
                    record.transition_seq = TransitionSeq(6);
                    record.context.search_attributes = notes(Some("東京"));
                    sink.apply(&record, 0).await.unwrap();
                }
                for (seq, current) in [(7, retained), (8, value)] {
                    if seq == 8 {
                        let work = exact(&registry(), &notes(value), &stored).unwrap();
                        assert_eq!(work.repair.values.len(), usize::from(retained != value));
                        assert_eq!(work.rebuild.cells.len(), usize::from(retained.is_some()));
                        install(&mut stored, &work);
                        let replay = exact(&registry(), &notes(value), &stored).unwrap();
                        assert!(replay.repair.values.is_empty() && replay.rebuild.cells.is_empty());
                        assert_eq!(
                            stored.ordered.get(&7),
                            value.map(|s| Some(text::sequence(s))).as_ref()
                        );
                    }
                    record.transition_seq = TransitionSeq(seq);
                    record.context.search_attributes = SearchAttributes(
                        stored
                            .decoded()
                            .unwrap()
                            .into_values()
                            .map(|v| ("Notes".into(), v))
                            .collect(),
                    );
                    sink.apply(&record, 0).await.unwrap();
                    for (q, want) in [
                        ("Notes = '東京'", current == Some("東京")),
                        ("Notes != 'x'", current.is_some()),
                        ("Notes IS NULL", current.is_none()),
                    ] {
                        let rows = handle
                            .list(ComponentQuery {
                                query: Some(q.into()),
                                ..Default::default()
                            })
                            .await
                            .unwrap();
                        assert_eq!(
                            rows.executions.len(),
                            usize::from(want),
                            "{q} {layout} {activity} {value:?}"
                        );
                        assert_eq!(handle.count(Some(q)).await.unwrap(), i64::from(want));
                    }
                }
            }
        }
    }
}

#[test]
fn interrupted_repairs_replay_each_committed_prefix_with_the_same_cursor() {
    let (run, _, _) = fixture();
    let progress = Progress {
        digest: "digest".into(),
        inventory: "inventory".into(),
        after: Some(run.after()),
    };
    let checkpoint = codec::encode(&progress).unwrap();
    let mut attrs = SearchAttributes::default();
    let mut registry = Registry::new();
    for id in 1..=270 {
        let name = format!("text{id}");
        registry.insert(
            name.clone(),
            AttrDescriptor {
                attr_id: AttrId(id),
                attr_type: SearchAttrType::Text,
            },
        );
        attrs.0.insert(name, SearchAttrValue::Text("東京".into()));
    }
    for rebuild in [false, true] {
        let mut stored = Stored::default();
        let mut initial = exact(&registry, &attrs, &stored).unwrap();
        initial
            .repair
            .cells
            .retain(|c| c.cell.discriminator != text::ORDERED);
        if !rebuild {
            initial.repair.values.clear();
        }
        install(&mut stored, &initial);
        let mut left = 270;
        while left > 0 {
            assert_eq!(codec::decode::<Progress>(&checkpoint).unwrap(), progress);
            let work = exact(&registry, &attrs, &stored).unwrap();
            let mut image = if rebuild { work.rebuild } else { work.repair };
            image
                .cells
                .retain(|c| c.cell.discriminator == text::ORDERED);
            assert_eq!(image.cells.len(), left);
            let range = batch_ranges(&image.cells, &image.values).next().unwrap();
            assert_eq!(range.len(), ROWS_PER_STATEMENT.min(left));
            left -= range.len();
            image.cells.truncate(range.len());
            image.values.truncate(range.len());
            install(
                &mut stored,
                &Work {
                    repair: image,
                    ..Default::default()
                },
            );
        }
        let done = exact(&registry, &attrs, &stored).unwrap();
        assert!(done.repair.values.is_empty() && done.rebuild.cells.is_empty());
        assert_eq!(done.reused, 270);
    }
}

#[tokio::test]
async fn advancing_then_deleting_a_workflow_fences_replayed_images() {
    let (mut run, mut row, mut state) = fixture();
    let store = InMemoryVisibilityStore::default();
    let sink = VisibilitySink::new(store.clone());
    let ns = NamespaceId(run.namespace_id);
    store
        .register_attr(ns, "Notes".into(), SearchAttrType::Text)
        .await
        .unwrap();
    let handle = ComponentVisibility::new(Arc::new(store), ns, state.context.archetype_id);
    let mut previous = state.clone();
    previous.transition_seq = TransitionSeq(7);
    sink.apply(&previous, 0).await.unwrap();
    assert_eq!(handle.count(Some("Notes IS NULL")).await.unwrap(), 1);

    state.context.search_attributes = notes(Some("東京"));
    state.context.history_size_bytes = 123;
    let mut entry = Entry::new(&run);
    let publish = choose_workflow(&run, &row, Some(state), None, &mut entry).unwrap();
    sink.apply(&publish, 0).await.unwrap();
    sink.apply(&previous, 0).await.unwrap();
    assert_eq!(handle.count(Some("Notes = '東京'")).await.unwrap(), 1);
    assert_eq!(handle.count(Some("Notes != 'x'")).await.unwrap(), 1);
    assert_eq!(handle.count(Some("Notes IS NULL")).await.unwrap(), 0);

    row.version.seq = 8;
    run.version = row.version;
    let mut deletion = publish.clone();
    deletion.transition_seq = TransitionSeq(9);
    deletion.context.search_attributes = SearchAttributes::default();
    deletion.context.lifecycle_state = VisibilityLifecycleState::Deleted;
    let delete = choose_workflow(&run, &row, None, Some(deletion), &mut entry).unwrap();
    for image in [&delete, &delete, &publish] {
        sink.apply(image, 0).await.unwrap();
        assert_eq!(handle.count(Some("Notes = '東京'")).await.unwrap(), 0);
        assert_eq!(handle.count(Some("Notes != 'x'")).await.unwrap(), 0);
        assert_eq!(handle.count(Some("Notes IS NULL")).await.unwrap(), 0);
    }
}
