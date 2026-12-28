//! The released layouts are modelled with the writer's own row builders. The tests of
//! the pass run the same checks between other writers.

use std::sync::Arc;

use tokeira_types::{ArchetypeId, ExecutionStatus, RunKey, TransitionSeq};

use super::{super::tests::test_projection_context, *};
use crate::{
    AttrId, ComponentQuery, ComponentVisibility, InMemoryVisibilityStore, ProjectionSink,
    VisibilitySink, VisibilityStore,
};

/// A run published at 7, its row, and an image of it at 8.
fn fixture() -> (CurrentRun, Published, ProjectionRecord) {
    let context = test_projection_context(ExecutionStatus::Running);
    let version = Version { epoch: 0, seq: 7 };
    let run = CurrentRun {
        namespace_id: context.namespace_id.0,
        archetype_id: 0,
        run_key: Uuid::new_v4(),
        version,
    };
    let row = Published {
        business_id: context.business_id.clone(),
        run_id: context.run_id.0,
        lifecycle: VisibilityLifecycleState::Open.to_db_smallint(),
        version,
        stored: Stored::default(),
        recorded: false,
    };
    let image = ProjectionRecord {
        run_key: RunKey(run.run_key),
        context,
        transition_seq: TransitionSeq(8),
        partition_id: 0,
        fanout: 1,
    };
    (run, row, image)
}

fn at(image: &ProjectionRecord, seq: u64) -> ProjectionRecord {
    ProjectionRecord {
        transition_seq: TransitionSeq(seq),
        ..image.clone()
    }
}

const NOTES: AttrDescriptor = AttrDescriptor {
    attr_id: AttrId(7),
    attr_type: SearchAttrType::Text,
};

fn text(value: &str) -> SearchAttrValue {
    SearchAttrValue::Text(value.into())
}

fn notes(value: Option<&str>) -> SearchAttributes {
    SearchAttributes(
        value
            .map(|value| ("Notes".to_owned(), text(value)))
            .into_iter()
            .collect(),
    )
}

/// What a run whose only possible Text attribute is `Notes` lacks.
fn lacks(value: Option<&str>, stored: &Stored) -> Result<Missing, Fault> {
    let values: Vec<_> = value
        .map(|value| (NOTES, text(value)))
        .into_iter()
        .collect();
    missing_rows(&values, stored)
}

/// Store `missing` as an insert does: what is there stays.
fn install(stored: &mut Stored, missing: &Missing) {
    for value in &missing.values.values {
        stored
            .originals
            .entry(value.attr_id)
            .or_insert_with(|| value.value_data.clone());
    }
    for cell in missing.values.cells.iter().chain(&missing.ordered) {
        let token = cell.cell.text_token.clone();
        if cell.cell.discriminator == ORDERED {
            stored.ordered.entry(cell.attr_id).or_insert(token);
        } else {
            let key = (cell.attr_id, cell.cell.discriminator.clone());
            stored.words.entry(key).or_insert(token);
        }
    }
}

/// The rows of a run whose `Notes` is `value`, all of them.
fn complete(value: &str) -> Stored {
    let mut stored = Stored::default();
    let missing = lacks(Some(value), &stored).unwrap();
    install(&mut stored, &missing);
    stored
}

#[track_caller]
fn assert_finding<T>(result: Result<T, Fault>, expected: &str) {
    match result {
        Err(Fault::Finding(reason)) => assert_eq!(reason, expected),
        Err(Fault::Failed(error)) => panic!("a failed call, not a finding: {error:#}"),
        Ok(_) => panic!("no finding, where {expected} was expected"),
    }
}

#[test]
fn a_run_that_has_gone_on_is_published_from_its_newest_image() {
    let (run, row, state) = fixture();
    let choose = |state, pending| choose_workflow(&run, &row, state, pending);
    assert_eq!(choose(Some(state.clone()), None).unwrap(), state);
    let exact = at(&state, 7);
    assert_eq!(choose(Some(exact.clone()), None).unwrap(), exact);

    let mut pending = state.clone();
    pending.context.history_size_bytes = 234;
    assert_eq!(
        choose(Some(state.clone()), Some(pending.clone())).unwrap(),
        pending,
        "at one version the projector's image is the one"
    );
    let waited_too_long = at(&pending, 7);
    assert_eq!(
        choose(Some(state.clone()), Some(waited_too_long)).unwrap(),
        state
    );

    // The run went on after its state was read, and changed its attributes.
    let mut newer = at(&state, 9);
    newer.context.search_attributes = notes(Some("later"));
    assert_eq!(
        choose(Some(state.clone()), Some(newer.clone())).unwrap(),
        newer
    );

    let mut inconsistent = at(&newer, 8);
    inconsistent.context.search_attributes = notes(Some("other"));
    assert_finding(
        choose(Some(state.clone()), Some(inconsistent)),
        reason::INCONSISTENT_PENDING,
    );
    assert_finding(choose(Some(at(&state, 6)), None), reason::STATE_OLDER);
}

#[test]
fn a_run_without_state_needs_a_newer_deletion() {
    let (run, row, image) = fixture();
    let choose = |pending| choose_workflow(&run, &row, None, pending);
    assert_finding(choose(None), reason::ABSENT);
    assert_finding(choose(Some(image.clone())), reason::ABSENT);
    let mut deletion = image;
    deletion.context.lifecycle_state = VisibilityLifecycleState::Deleted;
    assert_eq!(choose(Some(deletion.clone())).unwrap(), deletion);
    assert_finding(choose(Some(at(&deletion, 7))), reason::ABSENT);
    deletion.context.search_attributes = notes(Some("kept"));
    assert_finding(choose(Some(deletion)), reason::ABSENT);
}

#[test]
fn an_image_of_another_run_is_never_used() {
    let (run, row, image) = fixture();
    for wrong in 0..7 {
        let mut other = image.clone();
        match wrong {
            0 => other.run_key = RunKey(Uuid::new_v4()),
            1 => other.context.run_id.0 = Uuid::new_v4(),
            2 => other.context.namespace_id = NamespaceId::new(),
            3 => other.context.business_id.push('x'),
            4 => other.context.workflow_id.0.push('x'),
            5 => other.context.authority_epoch = 2,
            _ => other.context.archetype_id.0 = 1,
        }
        for (state, pending) in [
            (Some(other.clone()), None),
            (Some(image.clone()), Some(other.clone())),
            (None, Some(other)),
        ] {
            assert_finding(
                choose_workflow(&run, &row, state, pending),
                reason::IDENTITY_MISMATCH,
            );
        }
    }
    for (epoch, seq) in [(1, 7), (0, -1)] {
        let mut run = run.clone();
        run.version = Version { epoch, seq };
        assert_finding(
            choose_workflow(&run, &row, Some(image.clone()), None),
            reason::INVALID_PUBLICATION,
        );
    }
}

#[test]
fn an_unknown_lifecycle_is_no_deletion_and_no_failed_read() {
    let (_, mut row, _) = fixture();
    assert!(!row.deleted().unwrap());
    row.lifecycle = VisibilityLifecycleState::Deleted.to_db_smallint();
    assert!(row.deleted().unwrap());
    row.lifecycle = 99;
    assert_finding(row.deleted(), reason::INVALID_PUBLICATION);
}

#[test]
fn stored_words_must_be_the_writers_down_to_a_value_without_words() {
    for value in ["hello world hello", "東京", ""] {
        let stored = complete(value);
        assert!(lacks(Some(value), &stored).unwrap().is_empty());
        let (key, token) = stored.words.first_key_value().unwrap();

        let mut lost = stored.clone();
        lost.words.remove(key);
        let mut changed = stored.clone();
        changed.words.insert(key.clone(), Some("other".into()));
        let mut added = stored.clone();
        added
            .words
            .insert((7, "extra".into()), Some("extra".into()));
        let mut of_another = stored.clone();
        of_another.words.insert((8, key.1.clone()), token.clone());
        for damaged in [lost, changed, added, of_another] {
            assert_finding(lacks(Some(value), &damaged), reason::INVALID_TEXT_DATA);
        }
    }
}

#[test]
fn values_that_disagree_are_a_finding_and_stay_as_they_are() {
    let words_alone = Stored {
        words: [((7, "hello".into()), Some("hello".into()))].into(),
        ..Default::default()
    };
    // A restoration that was interrupted leaves these.
    let rest = lacks(Some("hello"), &words_alone).unwrap();
    assert_eq!(rest.values.values.len(), 1);
    assert_finding(lacks(None, &words_alone), reason::INVALID_TEXT_DATA);

    let mut with_more = codec::encode(&text("東京")).unwrap();
    with_more.push(0);
    for bytes in [
        vec![255],
        with_more,
        codec::encode(&SearchAttrValue::Int(7)).unwrap(),
        codec::encode(&text("wrong")).unwrap(),
    ] {
        let mut stored = complete("東京");
        stored.originals.insert(7, bytes);
        assert_finding(lacks(Some("東京"), &stored), reason::INVALID_TEXT_DATA);
    }
    let stored = complete("東京");
    assert_finding(lacks(None, &stored), reason::INVALID_TEXT_DATA);
    for token in [None, Some("/".to_owned())] {
        let mut stored = stored.clone();
        stored.ordered.insert(7, token);
        assert_finding(lacks(Some("東京"), &stored), reason::INVALID_TEXT_DATA);
        assert_finding(stored.missing_ordered(), reason::INVALID_TEXT_DATA);
    }
    let mut ordered_alone = stored;
    ordered_alone.originals.clear();
    assert_finding(ordered_alone.missing_ordered(), reason::INVALID_TEXT_DATA);
}

#[test]
fn a_stored_value_is_enough_for_its_ordered_words() {
    let mut stored = complete("東京");
    stored.ordered.clear();
    let missing = Missing {
        ordered: stored.missing_ordered().unwrap(),
        ..Missing::default()
    };
    assert!(!missing.is_empty());
    install(&mut stored, &missing);
    assert_eq!(stored, complete("東京"));
}

#[test]
fn a_value_is_stored_under_the_type_and_id_it_was_published_with() {
    let namespace = NamespaceId::new();
    let derived = deterministic_attr_id(namespace, "Notes");
    let id = i64::try_from(derived.0).unwrap();
    let attributes = notes(Some("東京"));
    let named = |registered: &Registry, stored: &Stored| {
        text_values(namespace, registered, &attributes, stored).unwrap()
    };
    let expected = vec![(
        AttrDescriptor {
            attr_id: derived,
            attr_type: SearchAttrType::Text,
        },
        text("東京"),
    )];
    // Not registered: the projector derives the ID from the name.
    assert_eq!(named(&Registry::new(), &Stored::default()), expected);

    let keyword = Registry::from([(
        "Notes".to_owned(),
        AttrDescriptor {
            attr_id: derived,
            attr_type: SearchAttrType::Keyword,
        },
    )]);
    assert!(
        named(&keyword, &Stored::default()).is_empty(),
        "a value of another type isn't this pass's work"
    );
    let published_as_text = Stored::new([(id, codec::encode(&text("東京")).unwrap())], []);
    assert_eq!(named(&keyword, &published_as_text), expected);
}

#[test]
fn only_what_was_read_and_is_unusable_is_a_finding() {
    let failed = || anyhow::Error::from(sqlx::Error::PoolTimedOut).context("load the run");
    let damaged = || codec::decode::<SearchAttrValue>(&[255]).unwrap_err();
    // The envelope of a release after this one, and bytes with no envelope at all.
    let of_another_release = codec::encode(&u32::from_be_bytes(*b"TKW9")).unwrap();
    let without_envelope = vec![0x10];

    assert!(matches!(unreadable_state(failed()), Fault::Failed(_)));
    assert!(matches!(
        unreadable(failed(), reason::UNDECODABLE_PENDING),
        Fault::Failed(_)
    ));
    assert_finding::<()>(
        Err(unreadable(damaged(), reason::UNDECODABLE_PENDING)),
        reason::UNDECODABLE_PENDING,
    );
    assert_finding::<()>(
        Err(unreadable_state(damaged().context("load the run"))),
        reason::UNDECODABLE_STATE,
    );
    for (data, reason) in [
        (of_another_release, reason::UNSUPPORTED_STATE),
        (without_envelope, reason::UNDECODABLE_STATE),
    ] {
        let error = codec::decode_workflow_state(RunKey(Uuid::nil()), &data).unwrap_err();
        assert_finding::<()>(Err(unreadable_state(error)), reason);
    }
}

#[tokio::test]
async fn an_activity_root_is_used_at_the_published_version_or_newer() {
    let (mut run, row, mut root) = fixture();
    run.archetype_id = 21;
    run.run_key = row.run_id;
    root.run_key = RunKey(run.run_key);
    root.context.archetype_id = ArchetypeId(21);
    let published = at(&root, 7);
    let choose = |root| choose_activity(&run, &row, root);
    assert_eq!(choose(Some(published.clone())).unwrap(), published);
    assert_finding(choose(Some(at(&root, 6))), reason::ACTIVITY_OLDER);
    assert_finding(choose(None), reason::MISSING_ACTIVITY);
    // A new owner counts its transitions from the start.
    let mut taken_over = at(&root, 1);
    taken_over.context.authority_epoch = 1;
    assert_eq!(choose(Some(taken_over.clone())).unwrap(), taken_over);
    let mut wrong = root.clone();
    wrong.context.business_id.push('x');
    assert_finding(choose(Some(wrong)), reason::IDENTITY_MISMATCH);

    let ns = NamespaceId(run.namespace_id);
    let store = InMemoryVisibilityStore::default();
    store
        .register_attr(ns, "Notes".into(), SearchAttrType::Text)
        .await
        .unwrap();
    let sink = VisibilitySink::new(store.clone());
    let handle = ComponentVisibility::new(Arc::new(store), ns, root.context.archetype_id);
    sink.apply(&published, 0).await.unwrap();
    root.context.search_attributes = notes(Some("東京"));
    let newer = choose(Some(root)).unwrap();
    for image in [&newer, &newer, &published] {
        sink.apply(image, 0).await.unwrap();
        assert_eq!(handle.count(Some("Notes = '東京'")).await.unwrap(), 1);
    }
}

#[tokio::test]
async fn every_released_layout_is_completed_once_and_then_answers_queries() {
    for layout in ["early", "component_sentinel", "versioned"] {
        for activity in [false, true] {
            for value in [
                Some("東京"),
                Some("!!!"),
                Some(""),
                Some("hello world"),
                None,
            ] {
                let (run, _, mut record) = fixture();
                if activity {
                    record.context.archetype_id = ArchetypeId(21);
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
                let retained = value.filter(|value| {
                    !crate::types::text_search_tokens(value).is_empty()
                        || (activity && layout != "early")
                });
                let mut stored = retained.map(complete).unwrap_or_default();
                stored.ordered.clear();
                for (seq, current) in [(7, retained), (8, value)] {
                    if seq == 8 {
                        let missing = lacks(value, &stored).unwrap();
                        assert_eq!(
                            missing.values.values.len(),
                            usize::from(retained != value),
                            "{layout} {activity} {value:?}"
                        );
                        assert_eq!(missing.ordered.len(), usize::from(retained.is_some()));
                        install(&mut stored, &missing);
                        assert!(lacks(value, &stored).unwrap().is_empty());
                        assert_eq!(stored, value.map(complete).unwrap_or_default());
                    }
                    record.transition_seq = TransitionSeq(seq);
                    record.context.search_attributes = notes(
                        stored
                            .decoded()
                            .unwrap()
                            .values()
                            .next()
                            .map(String::as_str),
                    );
                    sink.apply(&record, 0).await.unwrap();
                    for (query, matches) in [
                        ("Notes = '東京'", current == Some("東京")),
                        ("Notes != 'x'", current.is_some()),
                        ("Notes IS NULL", current.is_none()),
                    ] {
                        let rows = handle
                            .list(ComponentQuery {
                                query: Some(query.into()),
                                ..Default::default()
                            })
                            .await
                            .unwrap();
                        assert_eq!(
                            rows.executions.len(),
                            usize::from(matches),
                            "{query} {layout} {activity} {value:?}"
                        );
                        assert_eq!(handle.count(Some(query)).await.unwrap(), i64::from(matches));
                    }
                }
            }
        }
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
    let previous = at(&state, 7);
    sink.apply(&previous, 0).await.unwrap();
    assert_eq!(handle.count(Some("Notes IS NULL")).await.unwrap(), 1);

    state.context.search_attributes = notes(Some("東京"));
    let newer = choose_workflow(&run, &row, Some(state), None).unwrap();
    sink.apply(&newer, 0).await.unwrap();
    sink.apply(&previous, 0).await.unwrap();
    assert_eq!(handle.count(Some("Notes = '東京'")).await.unwrap(), 1);
    assert_eq!(handle.count(Some("Notes != 'x'")).await.unwrap(), 1);
    assert_eq!(handle.count(Some("Notes IS NULL")).await.unwrap(), 0);

    row.version.seq = 8;
    run.version = row.version;
    let mut deletion = at(&newer, 9);
    deletion.context.search_attributes = SearchAttributes::default();
    deletion.context.lifecycle_state = VisibilityLifecycleState::Deleted;
    let deletion = choose_workflow(&run, &row, None, Some(deletion)).unwrap();
    for image in [&deletion, &deletion, &newer] {
        sink.apply(image, 0).await.unwrap();
        for query in ["Notes = '東京'", "Notes != 'x'", "Notes IS NULL"] {
            assert_eq!(handle.count(Some(query)).await.unwrap(), 0, "{query}");
        }
    }
}

#[test]
fn the_operators_page_explains_every_reason() {
    let page = include_str!("../../../docs/operations/visibility-upgrade.md");
    for reason in reason::ALL {
        assert!(
            page.contains(&format!("| `{reason}` |")),
            "the page doesn't explain {reason}"
        );
    }
}
