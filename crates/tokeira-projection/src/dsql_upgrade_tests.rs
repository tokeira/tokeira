//! Model the released layouts with the writer's real row builders. The live
//! cutover test additionally checks cursors and state reads against DSQL.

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
    assert!(plan.approve("reviewed", true).is_ok());
    assert!(plan.approve("reviewed", false).is_err());
    assert!(plan.approve("changed", true).is_err());
    plan.live_leases = 1;
    assert!(plan.approve("reviewed", true).is_err());
    plan.live_leases = 0;
    let (run, _, _) = fixture();
    for _ in 0..110 {
        plan.record(Entry::new(&run), true);
    }
    assert_eq!((plan.unresolved_count, plan.unresolved.len()), (110, 100));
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
fn incompatible_values_fail_without_replacing_the_original() {
    let orphan = Stored {
        internal: [7].into(),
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
                    stored
                        .originals
                        .insert(7, codec::encode(&SearchAttrValue::Text(s.into())).unwrap());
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
        if rebuild {
            for value in exact(&registry, &attrs, &stored).unwrap().repair.values {
                stored.originals.insert(value.attr_id, value.value_data);
            }
        }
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
