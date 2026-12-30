use std::{fs, path::PathBuf};

use proptest::prelude::*;
use tokeira_chasm::{LifecycleState, ScheduledTask, TaskId, TaskKind, VersionedTransition};
use tokeira_storage::{ExpectedVersion, fast_path::APPEND_BYTES};

use super::*;
use crate::{residents::Table, testing::namespace};

fn version(count: i64) -> VersionedTransition {
    VersionedTransition {
        namespace_failover_version: 0,
        transition_count: count,
    }
}

/// The metadata of a node after `count` transitions, with a task and a timer in its outbox.
fn metadata(count: i64, state: Option<LifecycleState>) -> NodeMetadata {
    let mut metadata = NodeMetadata::new(7, state, version(1));
    metadata.versioned_transition = version(count);
    metadata.next_task_offset = 2;
    let task = |kind, fire_at_unix_nanos, offset| ScheduledTask {
        kind,
        task_type_id: 3,
        payload: vec![1, 2, 3],
        fire_at_unix_nanos,
        id: TaskId {
            versioned_transition: version(count),
            offset,
        },
    };
    let due = Some(1_798_560_000_000_000_000);
    metadata.outbox.push(task(TaskKind::SideEffect, None, 0));
    metadata.outbox.push(task(TaskKind::Pure, due, 1));
    metadata
}

fn write(path: &[u8], count: i64, data: Option<Vec<u8>>) -> NodeWrite {
    NodeWrite {
        encoded_path: path.to_vec(),
        node: ChasmNode {
            metadata: metadata(count, path.is_empty().then_some(LifecycleState::Running)),
            data,
        },
        expected: ExpectedVersion::Absent,
    }
}

/// A frame that says how long it is and nothing that can be read as a record.
fn frame(length: usize, fill: u8) -> Bytes {
    let mut frame = vec![fill; length];
    let follow = u32::try_from(length - LENGTH_BYTES).unwrap();
    frame[..LENGTH_BYTES].copy_from_slice(&follow.to_le_bytes());
    frame.into()
}

fn segment(number: u64, begins: Begins, body: &[u8]) -> Segment {
    Segment {
        number,
        begins,
        body: body.to_vec(),
    }
}

fn read_all(segments: impl IntoIterator<Item = Segment>) -> Result<Vec<Framed>, RecordError> {
    let mut reader = FrameReader::default();
    let mut frames = Vec::new();
    for segment in segments {
        frames.extend(reader.read(segment)?);
    }
    Ok(frames)
}

/// One record of each kind, by the name of its file.
fn with_each_record(mut each: impl FnMut(&str, &Record<'_>)) {
    let run = |number| RunKey(Uuid::from_u128(number));
    let key =
        |run_id| ExecutionKey::new("0b5a3f0e-6a0c-4f43-9a57-6d0f3d0c1a11", "order-4711", run_id);
    let first = key("7e0d9c52-1f7b-4c3f-8f5e-2b9d3c4e5f60");
    let next = key("c1f0a5b4-9d3e-4a27-b1c8-3e2d1f0a9b8c");

    let began = write(b"", 1, Some(b"started, and what else there is".to_vec()));
    let child = write(b"child", 1, None);
    let mut closed = write(b"", 2, Some(b"started, and closed".to_vec()));
    closed.node.metadata.lifecycle_state = Some(LifecycleState::Completed);

    let create = |run, key, last_run_row| Create {
        run,
        key: Cow::Owned(key),
        last_run_row,
        nodes: vec![
            NodeChange::new(&began, None).unwrap(),
            NodeChange::new(&child, None).unwrap(),
        ],
    };
    let had = [&began, &child].map(|write| write.node.data.as_ref().map_or(0, Vec::len));
    let change = Change {
        run: run(1),
        version: 2,
        closes: Some(had.iter().sum::<usize>() as u64),
        nodes: vec![NodeChange::new(&closed, Some(&began.node)).unwrap()],
    };
    let copy = StoredCopy {
        version: 300,
        finished: true,
        parts: vec![120, 300],
    };

    each("change", &Record::Change(change.clone()));
    each(
        "create",
        &Record::Create(create(run(1), first.clone(), None)),
    );
    each(
        "close-and-start",
        &Record::CloseAndStart {
            close: change,
            start: create(run(2), next, Some(run(1))),
        },
    );
    each(
        "stored-part",
        &Record::StoredPart {
            run: run(1),
            version: 300,
            parts: vec![0, 1],
        },
    );
    each(
        "stored",
        &Record::Stored {
            run: run(1),
            copy: copy.clone(),
            last_run: true,
            visibility_owed: true,
        },
    );
    each(
        "whole",
        &Record::Whole(Whole {
            run: run(1),
            key: Cow::Owned(first),
            version: 301,
            last_run_row: Some(Some(run(1))),
            copy: Some(copy),
            loose_parts: vec![(301, 1)],
            nodes: vec![
                NodeChange::new(&closed, None).unwrap(),
                NodeChange::new(&child, None).unwrap(),
            ],
        }),
    );
    each(
        "deleted",
        &Record::Deleted {
            run: run(1),
            ran: None,
            visibility_in: Some(namespace()),
        },
    );
}

fn recorded(name: &str) -> PathBuf {
    [env!("CARGO_MANIFEST_DIR"), "testdata", "form-1", name]
        .iter()
        .collect::<PathBuf>()
        .with_extension("bin")
}

fn claim() -> Claim {
    Claim {
        owner: Uuid::from_u128(0x0102_0304_0506_0708_090a_0b0c_0d0e_0f10),
        format: 1,
        logs: 4,
    }
}

/// Two records in one frame, as an append has them that takes more than one segment: the
/// deletions of callback deliveries of which one still waits, and of others that are over.
fn several() -> (Vec<u8>, Vec<Framed>) {
    let deliveries = [(1, Some(300)), (2, None)].map(|(number, ran)| Record::Deleted {
        run: RunKey(Uuid::from_u128(number)),
        ran,
        visibility_in: None,
    });
    let frames = deliveries.map(|deleted| deleted.frame().unwrap());
    let mut layout = Layout::several(5, frames.iter().map(|frame| frame.len()).sum());
    let framed = frames.map(|frame| (layout.frame(&frame), frame.into()));
    let mut segments = layout.segments();
    (segments.remove(0).body, framed.into())
}

/// Each kind of record is written byte for byte as in the recorded file, and is read from it.
#[test]
fn the_recorded_files_are_what_this_release_writes_and_reads() {
    let file = fs::read(recorded("several")).unwrap();
    let (written, frames) = several();
    assert_eq!(written, file);
    let read = read_all([segment(5, Begins::Frame, &file)]);
    assert_eq!(read, Ok(frames));
    with_each_record(|name, record| {
        let file = fs::read(recorded(name)).unwrap();
        assert_eq!(**record.frame().unwrap(), file[..], "{name}");
        assert_eq!(&Record::read(&file).unwrap(), record, "{name}");
    });
    let file = fs::read(recorded("claim")).unwrap();
    assert_eq!(claim().body().as_slice(), file);
    assert_eq!(Claim::read(&file), Ok(claim()));
}

/// The recorded files are of one run, and the changes that close it say how many bytes it had.
#[test]
fn the_recorded_ends_fit_the_recorded_beginning() {
    let read = |name| Bytes::from(fs::read(recorded(name)).unwrap());
    for end in ["change", "close-and-start"] {
        let mut table = Table::default();
        table.apply(1, &read("create")).unwrap();
        assert_eq!(table.apply(2, &read(end)), Ok(()), "{end}");
    }
}

/// Records what isn't recorded yet. A file that is there is what a release wrote, and stays.
#[test]
#[ignore = "writes the recorded files that are missing"]
fn record_what_is_missing() {
    let record = |name: &str, bytes: &[u8]| {
        let path = recorded(name);
        if !path.exists() {
            fs::create_dir_all(path.parent().unwrap()).unwrap();
            fs::write(path, bytes).unwrap();
        }
    };
    with_each_record(|name, each| record(name, &each.frame().unwrap()));
    record("several", &several().0);
    record("claim", &claim().body());
}

#[test]
fn a_change_of_a_known_run_is_small() {
    let history = vec![9; 100_000];
    let before = write(b"", 1, Some(history.clone())).node;
    let after = write(b"", 2, Some([history, b"one event more".to_vec()].concat()));
    let node = NodeChange::new(&after, Some(&before)).unwrap();
    assert_eq!((node.was, node.keep), (Some(100_000), 100_000));
    assert_eq!(node.rest, Some(b"one event more".as_slice()));

    let frame = Record::Change(Change {
        run: RunKey(Uuid::from_u128(1)),
        version: 2,
        closes: None,
        nodes: vec![node],
    })
    .frame()
    .unwrap();
    assert!(frame.len() < 130, "{} bytes", frame.len());
}

/// Only the root says whether a run runs, so nobody could count the runs without it.
#[test]
fn a_record_of_a_run_without_its_root_is_never_written() {
    let [run, next] = [1, 2].map(|number| RunKey(Uuid::from_u128(number)));
    let (root, child) = (write(b"", 1, None), write(b"child", 1, None));
    let key = ExecutionKey::new("n", "w", "r");
    let nodes = |has_root| {
        let mut nodes = vec![NodeChange::new(&child, None).unwrap()];
        if has_root {
            nodes.push(NodeChange::new(&root, None).unwrap());
        }
        nodes
    };
    let change = |has_root| Change {
        run,
        version: 2,
        closes: None,
        nodes: nodes(has_root),
    };
    let create = |has_root| Create {
        run: next,
        key: Cow::Borrowed(&key),
        last_run_row: None,
        nodes: nodes(has_root),
    };
    let whole = |has_root| Whole {
        run,
        key: Cow::Borrowed(&key),
        version: 1,
        last_run_row: None,
        copy: None,
        loose_parts: Vec::new(),
        nodes: nodes(has_root),
    };
    let both = |close, start| Record::CloseAndStart {
        close: change(close),
        start: create(start),
    };
    for (record, without) in [
        (Record::Change(change(true)), None),
        (Record::Create(create(true)), None),
        (Record::Whole(whole(true)), None),
        (both(true, true), None),
        (Record::Change(change(false)), Some(run)),
        (Record::Create(create(false)), Some(next)),
        (Record::Whole(whole(false)), Some(run)),
        (both(false, true), Some(run)),
        (both(true, false), Some(next)),
    ] {
        let refused = record.frame().err();
        assert_eq!(refused, without.map(RecordError::NoRoot), "{record:?}");
    }
}

#[test]
fn a_change_for_another_state_of_the_node_is_refused() {
    let before = write(b"", 1, Some(b"what it was".to_vec()));
    let after = write(b"", 2, Some(b"what it was, and more".to_vec()));
    let change = NodeChange::new(&after, Some(&before.node)).unwrap();

    let refused = |found| {
        Err(RecordError::OtherNode {
            path: Vec::new(),
            keep: 11,
            was: Some(11),
            found,
        })
    };
    let mut nodes = Nodes::new();
    assert_eq!(change.clone().apply(&mut nodes), refused(None));

    let other = write(b"", 1, Some(b"what".to_vec()));
    nodes.insert(Vec::new(), other.node.clone());
    assert_eq!(change.clone().apply(&mut nodes), refused(Some(4)));
    assert_eq!(nodes[b"".as_slice()], other.node, "nothing has changed");

    nodes.insert(Vec::new(), before.node);
    change.apply(&mut nodes).unwrap();
    assert_eq!(nodes[b"".as_slice()], after.node);

    let new = NodeChange::new(&after, None).unwrap();
    assert!(new.apply(&mut nodes).is_err(), "the node is there already");
}

#[test]
fn a_frame_that_no_release_so_far_wrote_is_refused() {
    let deleted = Record::Deleted {
        run: RunKey(Uuid::from_u128(1)),
        ran: None,
        visibility_in: Some(namespace()),
    };
    let frame = deleted.frame().unwrap().to_vec();

    let mut newer = frame.clone();
    newer[LENGTH_BYTES] = 2;
    assert_eq!(Record::read(&newer), Err(RecordError::UnknownForm(2)));
    assert_eq!(
        RecordError::UnknownForm(2).to_string(),
        "a record has form 2, and this release knows the forms up to 1"
    );

    // The frame says how long it is, and has another byte behind the record or lacks some.
    let mut longer = [frame.as_slice(), &[0]].concat();
    longer[0] += 1;
    let length = longer.len();
    assert_eq!(
        Record::read(&longer),
        Err(RecordError::Longer { length, extra: 1 })
    );
    for cut in 5..frame.len() {
        let mut shorter = frame[..cut].to_vec();
        shorter[0] = u8::try_from(cut - LENGTH_BYTES).unwrap();
        let read = Record::read(&shorter);
        assert!(matches!(read, Err(RecordError::Unreadable(_))), "{cut}");
    }
    assert_eq!(Record::read(&[0; 4]), Err(RecordError::NoForm));
    assert_eq!(Record::read(&[]), Err(RecordError::NoForm));
}

/// A log takes the bytes as they are. With another length, the next frame wouldn't be found.
#[test]
fn a_frame_has_the_length_that_it_says() {
    let deleted = Record::Deleted {
        run: RunKey(Uuid::from_u128(1)),
        ran: None,
        visibility_in: Some(namespace()),
    };
    let frame = deleted.frame().unwrap().to_vec();
    let has = frame.len();
    for says in [has - 1, has + 1, has + 256] {
        let mut wrong = frame.clone();
        let follow = u32::try_from(says - LENGTH_BYTES).unwrap();
        wrong[..LENGTH_BYTES].copy_from_slice(&follow.to_le_bytes());
        let refused = Err(RecordError::OtherLength { says, has });
        assert_eq!(Record::read(&wrong), refused);
    }
    for cut in LENGTH_BYTES..has {
        let refused = Err(RecordError::OtherLength {
            says: has,
            has: cut,
        });
        assert_eq!(Record::read(&frame[..cut]), refused);
    }
}

#[test]
fn a_claim_can_say_more_and_never_less() {
    let body = claim().body();
    let more = [body.as_slice(), b"what a later release adds"].concat();
    assert_eq!(Claim::read(&more), Ok(claim()));
    for cut in 0..body.len() {
        assert_eq!(Claim::read(&body[..cut]), Err(RecordError::ShortClaim(cut)));
    }
}

/// A frame that was cut, at each of its bytes, comes back whole if the rest follows. If a claim
/// or a new frame follows instead, it is dropped, and those before and after it stay.
#[test]
fn a_cut_frame_is_dropped_only_when_something_else_follows() {
    let (a, b, c) = (frame(9, 1), frame(40, 2), frame(5, 3));
    for cut in 1..b.len() {
        let begun = segment(5, Begins::Frame, &[&a, &b[..cut]].concat());
        let mut reader = FrameReader::default();
        assert_eq!(reader.read(begun.clone()), Ok(vec![(5, a.clone())]));
        assert_eq!(reader.begun(), cut);

        let rest = segment(6, Begins::Rest, &[&b[cut..], &c].concat());
        let whole = vec![(5, a.clone()), (5, b.clone()), (5, c.clone())];
        assert_eq!(read_all([begun.clone(), rest]), Ok(whole), "{cut}");

        let claimed = [
            begun.clone(),
            segment(6, Begins::Claim, &claim().body()),
            segment(7, Begins::Frame, &c),
        ];
        let without = |number| Ok(vec![(5, a.clone()), (number, c.clone())]);
        assert_eq!(read_all(claimed), without(7), "{cut}");
        let new = segment(6, Begins::Frame, &c);
        assert_eq!(read_all([begun.clone(), new]), without(6), "{cut}");

        // Cut twice, the second time anywhere behind the first.
        for again in cut + 1..b.len() {
            let between = segment(6, Begins::Rest, &b[cut..again]);
            let rest = segment(7, Begins::Rest, &[&b[again..], &c].concat());
            let segments = [begun.clone(), between.clone(), rest];
            let whole = vec![(5, a.clone()), (5, b.clone()), (5, c.clone())];
            assert_eq!(read_all(segments), Ok(whole), "{cut} and {again}");
            let new = segment(7, Begins::Frame, &c);
            assert_eq!(read_all([begun.clone(), between, new]), without(7));
        }
    }
}

/// An append of several segments can be in the log up to any of them, if the server has died
/// meanwhile. Until the last one is there, no record of it counts.
#[test]
fn an_append_of_several_segments_counts_as_a_whole_or_not_at_all() {
    let frames = [
        frame(100, 1),
        frame(VALUE_BYTES - 105, 2),
        // This one begins with a segment.
        frame(VALUE_BYTES + 7, 3),
        frame(9, 4),
    ];
    let mut layout = Layout::several(5, frames.iter().map(Bytes::len).sum());
    for frame in &frames {
        assert_eq!(layout.frame(frame), 5);
    }
    let segments = layout.segments();
    assert_eq!(segments.len(), 3);
    let whole: Vec<_> = frames.iter().map(|frame| (5, frame.clone())).collect();
    assert_eq!(read_all(segments.clone()), Ok(whole.clone()));

    let after = frame(20, 5);
    for there in 0..=segments.len() {
        let next = 5 + there as u64;
        let mut log = segments[..there].to_vec();
        log.push(segment(next, Begins::Claim, &claim().body()));
        log.push(segment(next + 1, Begins::Frame, &after));
        let mut expected = Vec::new();
        if there == segments.len() {
            expected.clone_from(&whole);
        }
        expected.push((next + 1, after.clone()));
        assert_eq!(read_all(log), Ok(expected), "{there} segments");
    }
}

#[test]
fn a_frame_of_several_others_has_nothing_else_in_it() {
    let (a, b) = (frame(9, 1), frame(40, 2));
    for cut in 1..b.len() {
        let mut layout = Layout::several(5, a.len() + cut);
        layout.frame(&a);
        layout.frame(&b[..cut]);
        let refused = RecordError::OtherLength {
            says: if cut < LENGTH_BYTES { 4 } else { 40 },
            has: cut,
        };
        assert_eq!(read_all(layout.segments()), Err(refused));
    }
}

#[test]
fn a_rest_without_a_beginning_is_refused() {
    let (a, b) = (frame(9, 1), frame(40, 2));
    let rest = segment(7, Begins::Rest, &b[20..]);
    let refused = Err(RecordError::NoBeginning(7));
    assert_eq!(read_all([rest.clone()]), refused);

    let ended = segment(6, Begins::Frame, &a);
    assert_eq!(read_all([ended, rest.clone()]), refused);

    let begun = segment(5, Begins::Frame, &b[..20]);
    let claimed = segment(6, Begins::Claim, &claim().body());
    assert_eq!(read_all([begun, claimed, rest]), refused);
}

#[test]
fn frames_are_pieces_of_their_segment() {
    let frames = [frame(9, 1), frame(700, 2), frame(40, 3)];
    let segment = segment(1, Begins::Frame, &frames.concat());
    let body = segment.body.as_ptr_range();
    let read = FrameReader::default().read(segment).unwrap();
    assert_eq!(read.len(), 3);
    for (_, frame) in read {
        assert!(body.contains(&frame.as_ptr()), "the frame was copied");
    }
}

/// A store keeps its workflow IDs on the same logs for ever, so this must never change.
#[test]
fn a_workflow_id_stays_on_its_log() {
    let namespace = "0b5a3f0e-6a0c-4f43-9a57-6d0f3d0c1a11";
    let logs: Vec<u8> = (0..16)
        .map(|number| log_for(namespace, &format!("order-{number}")))
        .collect();
    assert_eq!(logs, [2, 0, 2, 1, 2, 3, 3, 0, 1, 2, 1, 3, 0, 3, 3, 2]);
}

fn data() -> impl Strategy<Value = Option<Vec<u8>>> {
    let byte = prop_oneof![Just(0_u8), Just(1), any::<u8>()];
    proptest::option::of(proptest::collection::vec(byte, 0..200))
}

/// A node before and after a change. The two often share a beginning.
fn change() -> impl Strategy<Value = (Option<Option<Vec<u8>>>, Option<Vec<u8>>)> {
    (
        proptest::option::of(data()),
        data(),
        any::<prop::sample::Index>(),
    )
        .prop_map(|(before, after, shared)| {
            let had = before.clone().flatten().unwrap_or_default();
            let kept = &had[..shared.index(had.len() + 1)];
            let after = after.map(|after| [kept, &after].concat());
            (before, after)
        })
}

/// The length of a frame, often about as long as what it is cut into.
fn frame_bytes() -> impl Strategy<Value = usize> {
    prop_oneof![
        8 => 5..2_000_usize,
        2 => VALUE_BYTES - 8..VALUE_BYTES + 8,
        1 => APPEND_BYTES - 8..APPEND_BYTES + 2 * VALUE_BYTES,
    ]
}

proptest! {
    /// A node change, written and read again, makes each node exactly what the write said.
    #[test]
    fn a_node_change_makes_the_node_what_it_became((before, after) in change()) {
        let before = before.map(|data| write(ROOT, 1, data).node);
        let write = write(ROOT, 2, after);
        let record = Record::Change(Change {
            run: RunKey(Uuid::from_u128(1)),
            version: 2,
            closes: None,
            nodes: vec![NodeChange::new(&write, before.as_ref()).unwrap()],
        });
        let frame = record.frame().unwrap();
        let read = Record::read(&frame).unwrap();
        prop_assert_eq!(&read, &record);

        let Record::Change(change) = read else { unreachable!() };
        let mut nodes = Nodes::new();
        nodes.extend(before.map(|node| (ROOT.to_vec(), node)));
        for node in change.nodes {
            node.apply(&mut nodes).unwrap();
        }
        // A node that has become small doesn't keep the memory of a large one.
        let data = nodes[ROOT].data.as_ref();
        prop_assert!(data.is_none_or(|data| data.capacity() <= 2 * data.len()));
        prop_assert_eq!(nodes, Nodes::from([(ROOT.to_vec(), write.node)]));
    }

    /// Whatever the bytes are, reading them ends with a record or an error.
    #[test]
    fn no_bytes_bring_the_reader_down(bytes in proptest::collection::vec(any::<u8>(), 0..300)) {
        let _ = Record::read(&bytes);
        let mut formed = bytes.clone();
        if let Some((length, [form, ..])) = formed.split_first_chunk_mut::<LENGTH_BYTES>() {
            *length = u32::try_from(bytes.len() - LENGTH_BYTES).unwrap().to_le_bytes();
            *form = FORM;
        }
        let _ = Record::read(&formed);
        let _ = Claim::read(&bytes);
        for form in [FORM, SEVERAL] {
            if let Some(byte) = formed.get_mut(LENGTH_BYTES) {
                *byte = form;
            }
            for bytes in [&bytes, &formed] {
                let _ = read_all([segment(1, Begins::Frame, bytes)]);
            }
        }
    }

    /// Frames of any length, spread over any number of appends, are read as they were written,
    /// and each can still be read from a log that begins where its own append said.
    #[test]
    fn frames_come_back_from_the_segments(
        appends in proptest::collection::vec(
            (proptest::collection::vec(frame_bytes(), 1..6), any::<bool>()),
            1..4,
        ),
    ) {
        let mut next = 7;
        let mut segments = Vec::new();
        let mut written = Vec::new();
        for (append, (lengths, several)) in appends.iter().enumerate() {
            let fill = u8::try_from(append).unwrap() + 1;
            let bytes = lengths.iter().sum();
            let mut layout = if *several {
                Layout::several(next, bytes)
            } else {
                Layout::new(next, bytes)
            };
            for length in lengths {
                let frame = frame(*length, fill);
                // The writer sends what is too long for one append in two.
                let (now, later) = frame.split_at(frame.len().min(APPEND_BYTES));
                written.push((layout.frame(now), frame.clone()));
                layout.rest(later);
            }
            let laid_out = layout.segments();
            next += laid_out.len() as u64;
            segments.extend(laid_out);
        }
        for (segment, number) in segments.iter().zip(7..) {
            prop_assert_eq!(segment.number, number);
            prop_assert!((1..=VALUE_BYTES).contains(&segment.body.len()));
        }
        prop_assert_eq!(&read_all(segments.iter().cloned()).unwrap(), &written);

        for (start, frame) in &written {
            let tail = segments.iter().filter(|segment| segment.number >= *start).cloned();
            let tail = read_all(tail).unwrap();
            prop_assert!(tail.contains(&(*start, frame.clone())));
        }
    }
}
