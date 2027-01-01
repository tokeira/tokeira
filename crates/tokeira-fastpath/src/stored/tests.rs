use std::{collections::BTreeMap, fs, path::PathBuf};

use proptest::prelude::*;
use time::OffsetDateTime;
use tokeira_storage::fast_path::RunPart;
use tokeira_types::RunKey;

use super::*;
use crate::{
    record::{Frame, Record},
    residents::Table,
    testing::{State, Step, World, namespace},
};

const SMALL: Step = Step {
    bytes: 40,
    closes: false,
};
const MIB: usize = 1024 * 1024;

/// A run with its copy, as memory and the store have them.
struct Bench {
    world: World,
    table: Table,
    run: RunKey,
    frames: Vec<Frame>,
    row: Option<StoredRunRow>,
}

impl Bench {
    fn new(first: Step) -> Self {
        let mut world = World::default();
        let (run, frame) = world.create("order", first, None);
        let mut bench = Self {
            world,
            table: Table::default(),
            run,
            frames: Vec::new(),
            row: None,
        };
        bench.apply(frame);
        bench
    }

    fn apply(&mut self, frame: Frame) {
        let number = 1 + self.frames.len() as u64;
        self.table.apply(number, &frame).unwrap();
        self.frames.push(frame);
    }

    fn now(&self) -> State {
        let mut runs = self.world.after(self.frames.clone());
        runs.remove(&self.run).unwrap()
    }

    fn change(&mut self, step: Step) {
        let before = self.now();
        let frame = self.world.change(self.run, &before, step);
        self.apply(frame);
    }

    fn change_to(&mut self, root: Vec<u8>, child: Option<Vec<u8>>) {
        let before = self.now();
        let frame = self.world.change_to(self.run, &before, root, child);
        self.apply(frame);
    }

    /// Store the run, as the writer does it, and give the numbers of the parts that are new.
    fn copy(&mut self) -> Vec<u16> {
        let resident = self.table.get(self.run).unwrap();
        let stored = Stored::of(resident).unwrap();
        let version = resident.version();
        assert!(stored.body.len() <= VALUE_BYTES);
        assert!(
            stored
                .new_parts
                .iter()
                .all(|(_, it)| it.len() <= VALUE_BYTES)
        );

        let new: Vec<u16> = stored.new_parts.iter().map(|(part, _)| *part).collect();
        let mut parts = self.row.take().map_or(Vec::new(), |row| row.parts);
        parts.extend(stored.new_parts.into_iter().map(|(part, body)| RunPart {
            run: self.run,
            part,
            version,
            body,
        }));
        let copy = StoredCopy {
            version,
            finished: false,
            parts: stored.all_parts.clone(),
        };
        let named: Vec<_> = copy.part_keys().collect();
        parts.retain(|it| {
            named
                .iter()
                .any(|key| (key.part, key.version) == (it.part, it.version))
        });
        parts.sort_by_key(|part| part.part);
        assert_eq!(parts.len(), named.len(), "each part that it names is there");
        self.row = Some(StoredRunRow {
            run: self.run,
            log: 0,
            namespace: namespace(),
            version,
            place: Place::Active {
                due_at: OffsetDateTime::UNIX_EPOCH,
            },
            parts,
            body: stored.body,
        });
        let record = Record::Stored {
            run: self.run,
            copy,
            last_run: true,
            visibility_owed: false,
        };
        self.apply(record.frame().unwrap());
        new
    }

    /// The row is read as what the run is now.
    fn check(&self) {
        let row = self.row.as_ref().unwrap();
        let (key, copy, nodes) = read(row).unwrap();
        let now = self.now();
        assert_eq!(&key, self.world.key(self.run));
        assert_eq!(copy.version, now.version);
        assert_eq!(nodes, now.nodes);
    }
}

/// Data that begins with so many bytes of history, which are always the same, and has something
/// else after them.
fn data(history: usize, state: &[u8]) -> Vec<u8> {
    let mut data: Vec<u8> = (0..history).map(|at| (at / 7) as u8).collect();
    data.extend_from_slice(state);
    data
}

#[test]
fn a_run_that_fits_is_one_row() {
    let mut bench = Bench::new(SMALL);
    bench.change(SMALL);
    assert!(bench.copy().is_empty());
    bench.check();
    let row = bench.row.as_ref().unwrap();
    assert!(row.parts.is_empty());
    let data = row.body.len() - bench.table.get(bench.run).unwrap().data_bytes();
    assert!(data < 200, "{data} bytes beside the data");
}

#[test]
fn eight_mebibytes_of_state_come_back_and_leave_the_history_alone() {
    let mut bench = Bench::new(SMALL);
    let history = 3 * VALUE_BYTES + 5;
    bench.change_to(data(history, &vec![1; 8 * MIB]), None);
    let all = (history + 8 * MIB).div_ceil(VALUE_BYTES);
    assert_eq!(bench.copy().len(), all);
    bench.check();

    bench.change_to(data(history + 100, &vec![2; 8 * MIB]), None);
    let new = bench.copy();
    assert_eq!(new, Vec::from_iter(3..u16::try_from(all).unwrap()));
    bench.check();

    // Nothing has changed since, for example because the run only goes to another table.
    assert_eq!(bench.copy(), [0; 0]);
    bench.check();

    // It can also become small again.
    bench.change_to(data(10, b"little"), None);
    assert_eq!(bench.copy(), [0; 0]);
    bench.check();
    assert!(bench.row.as_ref().unwrap().parts.is_empty());
}

#[test]
fn a_row_that_would_be_too_large_has_only_the_list() {
    let mut bench = Bench::new(SMALL);
    let history = VALUE_BYTES + 5;
    bench.change_to(data(history, b"state"), Some(vec![3; 2 * VALUE_BYTES]));
    // Two parts have the data of the root, and three the nodes.
    assert_eq!(bench.copy(), [0, 1, 2, 3, 4]);
    bench.check();
    assert!(bench.row.as_ref().unwrap().body.len() < 200);

    bench.change_to(data(history, b"other"), Some(vec![4; 10]));
    assert_eq!(bench.copy(), [1]);
    bench.check();
}

#[test]
fn a_row_is_read_only_with_all_that_it_names() {
    let mut bench = Bench::new(SMALL);
    bench.change_to(data(VALUE_BYTES + 5, b"state"), None);
    bench.copy();
    let row = bench.row.clone().unwrap();

    // Parts of a later copy, which was never completed.
    let mut more = row.clone();
    let later = RunPart {
        version: row.version + 1,
        body: vec![9],
        ..row.parts[1].clone()
    };
    more.parts.insert(1, later);
    assert_eq!(read(&more), read(&row));

    let mut less = row.clone();
    less.parts.pop();
    let missing = RecordError::NoPart {
        run: row.run,
        part: 1,
        version: row.version,
    };
    assert_eq!(read(&less), Err(missing));

    // The nodes say how long the data is that the parts have.
    let mut shorter = row.clone();
    shorter.parts[1].body.pop();
    assert!(matches!(read(&shorter), Err(RecordError::OtherNode { .. })));

    let mut newer = row.clone();
    newer.body[0] = 2;
    assert_eq!(read(&newer), Err(RecordError::UnknownForm(2)));
    let mut empty = row.clone();
    empty.body.clear();
    assert_eq!(read(&empty), Err(RecordError::NoForm));
    let mut longer = row;
    longer.body.push(0);
    assert!(matches!(read(&longer), Err(RecordError::Longer { .. })));
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(100))]

    /// Each copy is read as what the run was, whatever has happened between two of them, and none
    /// writes a full part of the history a second time.
    #[test]
    fn a_copy_is_the_run(steps in prop::collection::vec(
        (prop_oneof![3 => 0..100usize, 1 => 300_000..1_200_000usize], any::<bool>()),
        1..10,
    )) {
        let mut bench = Bench::new(SMALL);
        let mut full = 0;
        for (bytes, copies) in steps {
            bench.change(Step { bytes, closes: false });
            if copies {
                let new = bench.copy();
                bench.check();
                prop_assert!(new.iter().all(|part| usize::from(*part) >= full));
                let now = bench.now();
                let data = now.nodes[ROOT].data.as_ref().unwrap();
                let history = data.iter().rposition(|byte| *byte == b'|').unwrap();
                let in_parts = !bench.row.as_ref().unwrap().parts.is_empty();
                full = if in_parts { history / VALUE_BYTES } else { 0 };
            }
        }
    }
}

/// One of each kind of row, by the name of its file. The parts of the second are made here.
fn with_each_row() -> BTreeMap<&'static str, StoredRunRow> {
    let mut bench = Bench::new(SMALL);
    bench.change(SMALL);
    bench.copy();
    let whole = bench.row.clone().unwrap();
    bench.change_to(data(VALUE_BYTES + 5, b"state"), Some(vec![3; 10]));
    bench.copy();
    let in_parts = bench.row.clone().unwrap();
    bench.change_to(data(VALUE_BYTES + 9, b"state"), Some(vec![3; VALUE_BYTES]));
    bench.copy();
    let list = bench.row.unwrap();
    BTreeMap::from([
        ("run", whole),
        ("run-in-parts", in_parts),
        ("run-with-a-list-alone", list),
    ])
}

fn last_run() -> LastRunBody {
    let run_id = "7e0d9c52-1f7b-4c3f-8f5e-2b9d3c4e5f60";
    LastRunBody {
        key: ExecutionKey::new("0b5a3f0e-6a0c-4f43-9a57-6d0f3d0c1a11", "order-4711", run_id),
        decides: Some(Decides {
            status: 2,
            first_run: run_id.parse().unwrap(),
            started_by: "the start".to_owned(),
            requests: Some(vec![("an update".to_owned(), false)]),
            has_taken: true,
        }),
    }
}

fn recorded(name: &str) -> PathBuf {
    [env!("CARGO_MANIFEST_DIR"), "testdata", "form-1", name]
        .iter()
        .collect::<PathBuf>()
        .with_extension("bin")
}

/// Each row is written byte for byte as in the recorded file, and is read from it.
#[test]
fn the_recorded_rows_are_what_this_release_writes_and_reads() {
    for (name, row) in with_each_row() {
        let file = fs::read(recorded(name)).unwrap();
        assert_eq!(row.body, file, "{name}");
        read(&row).unwrap();
    }
    let file = fs::read(recorded("last-run")).unwrap();
    assert_eq!(last_run().bytes(), file);
    assert_eq!(LastRunBody::read(&file), Ok(last_run()));
}

/// Records what isn't recorded yet. A file that is there is what a release wrote, and stays.
#[test]
#[ignore = "writes the recorded files that are missing"]
fn record_the_rows_that_are_missing() {
    let record = |name: &str, bytes: &[u8]| {
        let path = recorded(name);
        if !path.exists() {
            fs::write(path, bytes).unwrap();
        }
    };
    for (name, row) in with_each_row() {
        record(name, &row.body);
    }
    record("last-run", &last_run().bytes());
}
