//! What every store of the fast path does, and what the one in memory does beyond that.

use std::sync::Mutex;

use proptest::prelude::*;
use time::{Duration, macros::datetime};

use super::*;
#[cfg(feature = "dsql")]
use crate::dsql::{DsqlFastPathStore, DsqlPoolConfig, DsqlStore, MigrationRunner};

mod ownership;

const EPOCH: OffsetDateTime = datetime!(1970-01-01 00:00 UTC);

/// Before the end of any other run's retention, also of those that another test has left.
const LONG_AGO: OffsetDateTime = datetime!(1900-01-01 00:00 UTC);

fn frame(number: u64, body: &[u8]) -> Segment {
    Segment {
        number,
        begins: Begins::Frame,
        body: body.to_vec(),
    }
}

fn copy(namespace: NamespaceId, place: Place, version: u64) -> StoreRun {
    StoreRun {
        run: RunKey(Uuid::new_v4()),
        namespace,
        version,
        place,
        parts: 0,
        body: format!("copy {version}").into_bytes(),
        replaces: None,
        last_run: None,
    }
}

fn active(seconds: i64) -> Place {
    Place::Active {
        due_at: EPOCH + Duration::seconds(seconds),
    }
}

fn finished(delete_at: OffsetDateTime) -> Place {
    Place::Finished { delete_at }
}

fn last_run(id: IdHash, body: &str, replaces: bool) -> Option<StoreLastRun> {
    Some(StoreLastRun {
        id,
        body: body.into(),
        replaces,
    })
}

fn part(run: RunKey, part: u16, version: u64) -> RunPart {
    RunPart {
        run,
        part,
        version,
        body: format!("part {part} of {version}").into_bytes(),
    }
}

fn key(part: u16, version: u64) -> PartKey {
    PartKey { part, version }
}

/// The row that a stored run is found as.
fn found(log: u8, run: &StoreRun, parts: &[RunPart]) -> StoredRunRow {
    StoredRunRow {
        run: run.run,
        log,
        namespace: run.namespace,
        version: run.version,
        place: run.place,
        parts: parts.to_vec(),
        body: run.body.clone(),
    }
}

/// The row that a deletion finds it as.
fn to_delete(log: u8, run: &StoreRun, parts: &[PartKey]) -> FinishedRow {
    FinishedRow {
        run: run.run,
        log,
        namespace: run.namespace,
        version: run.version,
        place: run.place,
        parts: parts.to_vec(),
        body: run.body.clone(),
    }
}

/// A server that writes one append after the other to one log.
struct Writer<'a> {
    store: &'a dyn FastPathStore,
    log: u8,
    owner: Uuid,
    next: u64,
}

/// What an append has besides its segment.
#[derive(Default)]
struct Rows<'a> {
    stored: &'a [StoreRun],
    parts: &'a [RunPart],
    deleted: &'a [DeleteRun],
    trim: Option<Trim>,
}

impl<'a> Writer<'a> {
    async fn start(store: &'a dyn FastPathStore, log: u8) -> Result<Self> {
        let owner = Uuid::new_v4();
        let row = store.take_over(log, owner).await?;
        assert_eq!((row.log, row.owner), (log, owner));
        assert_eq!((row.logs, row.format), (LOGS.into(), FORMAT));
        assert!(store.logs().await?.contains(&row));
        let claim = store.claim(log, owner, b"claim").await?;
        assert!(claim >= row.first_segment);
        Ok(Self {
            store,
            log,
            owner,
            next: claim + 1,
        })
    }

    async fn send(&self, segments: &[Segment], rows: Rows<'_>) -> Result<(), AppendError> {
        let append = Append {
            log: self.log,
            owner: self.owner,
            first: segments[0].number,
            segments,
            stored: rows.stored,
            parts: rows.parts,
            deleted: rows.deleted,
            trim: rows.trim,
        };
        self.store.append(append).await
    }

    /// Append one segment and `rows`.
    async fn write(&mut self, rows: Rows<'_>) -> Result<(), AppendError> {
        self.send(&[frame(self.next, b"changes")], rows).await?;
        self.next += 1;
        Ok(())
    }

    async fn row(&self) -> Result<LogRow> {
        let logs = self.store.logs().await?;
        let row = logs.into_iter().find(|row| row.log == self.log);
        Ok(row.expect("the log has a row"))
    }
}

/// What a store does for the fast path. `one` and `other` are two servers' handles of it, and
/// nobody else may use its logs meanwhile.
async fn contract(one: &dyn FastPathStore, other: &dyn FastPathStore) -> Result<()> {
    segments_are_numbered_and_read_in_pages(one).await?;
    runs_are_stored_moved_and_deleted(one).await?;
    a_large_run_is_stored_in_parts(one).await?;
    a_failed_append_leaves_nothing(one).await?;
    a_replaced_server_writes_nothing(one, other).await
}

async fn segments_are_numbered_and_read_in_pages(store: &dyn FastPathStore) -> Result<()> {
    let mut log = Writer::start(store, 0).await?;
    let claim = log.next - 1;
    let mut expected = vec![Segment {
        number: claim,
        begins: Begins::Claim,
        body: b"claim".to_vec(),
    }];
    // One frame over three segments, one that is as large as can be, and many small ones.
    let mut large = vec![
        frame(claim + 1, &[1; 1000]),
        Segment {
            number: claim + 2,
            begins: Begins::Rest,
            body: vec![2; VALUE_BYTES],
        },
        Segment {
            number: claim + 3,
            begins: Begins::Rest,
            body: Vec::new(),
        },
    ];
    log.send(&large, Rows::default()).await?;
    expected.append(&mut large);
    log.next += 3;
    for number in 0..40 {
        let small = frame(log.next, &[number; 10]);
        log.send(std::slice::from_ref(&small), Rows::default())
            .await?;
        expected.push(small);
        log.next += 1;
    }

    let all = store.segments(0, claim, 8 * VALUE_BYTES).await?;
    assert_eq!(all, expected);
    assert_eq!(store.segments(0, log.next, VALUE_BYTES).await?, []);
    // A page ends before the segment that doesn't fit, and has one even if none fits.
    assert_eq!(store.segments(0, claim, 1005).await?, expected[..2]);
    assert_eq!(store.segments(0, claim, 1).await?, expected[..1]);
    assert_eq!(store.segments(0, claim + 1, 1).await?, expected[1..2]);
    assert_eq!(store.segments(0, claim + 3, 105).await?, expected[3..14]);

    // The numbers go on when everything up to the newest is gone.
    let trim = Trim {
        first_segment: log.next,
        running: 7,
        running_bytes: 7_000,
    };
    log.write(Rows {
        trim: Some(trim),
        ..Rows::default()
    })
    .await?;
    let row = log.row().await?;
    assert_eq!(row.first_segment, trim.first_segment);
    assert_eq!((row.running, row.running_bytes), (7, 7_000));
    let left = store.segments(0, 0, VALUE_BYTES).await?;
    assert_eq!(left, [frame(trim.first_segment, b"changes")]);
    let again = Writer::start(store, 0).await?;
    assert_eq!(again.next, log.next + 1);
    assert_eq!(again.row().await?.running, 7);
    Ok(())
}

async fn runs_are_stored_moved_and_deleted(store: &dyn FastPathStore) -> Result<()> {
    let mut log = Writer::start(store, 1).await?;
    let namespace = NamespaceId(Uuid::new_v4());
    let ids: Vec<_> = (0..4).map(|_| IdHash(Uuid::new_v4())).collect();

    // Two that are due at one moment, one before them, and a finished one.
    let mut waiting = copy(namespace, active(20), 1);
    let mut also_waiting = copy(namespace, active(20), 1);
    let owing = copy(namespace, active(0), 1);
    let mut done = copy(namespace, finished(LONG_AGO), 1);
    if waiting.run > also_waiting.run {
        std::mem::swap(&mut waiting.run, &mut also_waiting.run);
    }
    waiting.last_run = last_run(ids[0], "waiting", false);
    also_waiting.last_run = last_run(ids[1], "also waiting", false);
    done.last_run = last_run(ids[2], "done", false);
    let stored = [
        waiting.clone(),
        owing.clone(),
        done.clone(),
        also_waiting.clone(),
    ];
    log.write(Rows {
        stored: &stored,
        ..Rows::default()
    })
    .await?;

    for run in &stored {
        assert_eq!(store.run(run.run).await?, Some(found(1, run, &[])));
    }
    assert_eq!(store.run(RunKey(Uuid::new_v4())).await?, None);
    let last = |run: &StoreRun| {
        Some(LastRunRow {
            run: run.run,
            body: run.last_run.as_ref().unwrap().body.clone(),
        })
    };
    assert_eq!(
        store.last_runs(&[ids[2], ids[3], ids[0], ids[2]]).await?,
        [last(&done), None, last(&waiting), last(&done)]
    );
    assert_eq!(store.last_runs(&[]).await?, []);

    let first = store.active_runs(1, None, 2).await?;
    assert_eq!(first, [found(1, &owing, &[]), found(1, &waiting, &[])]);
    let second = store.active_runs(1, first[1].cursor(), 2).await?;
    assert_eq!(second, [found(1, &also_waiting, &[])]);
    let after_all = second[0].cursor();
    assert_eq!(store.active_runs(1, after_all, 2).await?, []);
    assert_eq!(store.active_runs(2, None, 2).await?, []);

    assert_eq!(store.next_deletion().await?, Some(LONG_AGO));
    let before = LONG_AGO - Duration::microseconds(1);
    assert_eq!(store.runs_to_delete(1, before, 9).await?, []);
    let due = store.runs_to_delete(1, LONG_AGO, 9).await?;
    assert_eq!(due, [to_delete(1, &done, &[])]);
    assert_eq!(due[0].parts, []);

    // One finishes, one goes on with a new run for its workflow ID, and one goes for good.
    let closed = StoreRun {
        version: 2,
        place: finished(LONG_AGO + Duration::hours(1)),
        body: b"closed".to_vec(),
        replaces: Some(RunTable::Active),
        last_run: last_run(ids[0], "closed", true),
        ..waiting.clone()
    };
    let went_on = StoreRun {
        version: 5,
        place: active(90),
        body: b"went on".to_vec(),
        replaces: Some(RunTable::Active),
        last_run: None,
        ..also_waiting.clone()
    };
    let next = StoreRun {
        last_run: last_run(ids[1], "next", true),
        ..copy(namespace, active(95), 1)
    };
    let gone = DeleteRun {
        run: done.run,
        copy: Some(RunTable::Finished),
        parts: Vec::new(),
        last_run: Some(ids[2]),
    };
    log.write(Rows {
        stored: &[closed.clone(), went_on.clone(), next.clone()],
        deleted: &[gone],
        ..Rows::default()
    })
    .await?;
    assert_eq!(
        store.last_runs(&ids).await?,
        [last(&closed), last(&next), None, None]
    );
    assert_eq!(store.run(done.run).await?, None);
    assert_eq!(
        store.active_runs(1, None, 9).await?,
        [&owing, &went_on, &next].map(|run| found(1, run, &[]))
    );
    let end = LONG_AGO + Duration::hours(1);
    assert_eq!(store.next_deletion().await?, Some(end));
    assert_eq!(
        store.runs_to_delete(1, end, 9).await?,
        [to_delete(1, &closed, &[])]
    );

    // The whole namespace goes, the finished runs first.
    let left = store.runs_of(namespace, 9).await?;
    assert_eq!(left.len(), 4);
    assert_eq!(left[0], to_delete(1, &closed, &[]));
    assert_eq!(store.runs_of(namespace, 1).await?, left[..1]);
    let other = NamespaceId(Uuid::new_v4());
    assert_eq!(store.runs_of(other, 9).await?, []);
    assert!(left.contains(&to_delete(1, &owing, &[])));
    let gone: Vec<_> = left
        .iter()
        .map(|run| DeleteRun {
            run: run.run,
            copy: Some(run.place.table()),
            parts: Vec::new(),
            last_run: match run.run {
                run if run == closed.run => Some(ids[0]),
                run if run == next.run => Some(ids[1]),
                _ => None,
            },
        })
        .collect();
    log.write(Rows {
        deleted: &gone,
        ..Rows::default()
    })
    .await?;
    assert_eq!(store.runs_of(namespace, 9).await?, []);
    assert_eq!(store.last_runs(&ids).await?, [None, None, None, None]);
    Ok(())
}

async fn a_large_run_is_stored_in_parts(store: &dyn FastPathStore) -> Result<()> {
    let mut log = Writer::start(store, 2).await?;
    let namespace = NamespaceId(Uuid::new_v4());
    let mut large = StoreRun {
        parts: 12,
        ..copy(namespace, active(1), 3)
    };
    let small = copy(namespace, active(2), 1);
    let mut parts: Vec<_> = (0..12).map(|number| part(large.run, number, 3)).collect();

    // The parts come first, and nobody sees them before the row names them.
    log.write(Rows {
        parts: &parts[..5],
        ..Rows::default()
    })
    .await?;
    assert_eq!(store.run(large.run).await?, None);
    log.write(Rows {
        stored: &[large.clone(), small.clone()],
        parts: &parts[5..],
        ..Rows::default()
    })
    .await?;
    assert_eq!(
        store.run(large.run).await?,
        Some(found(2, &large, &parts)),
        "the parts are read in several ranges"
    );
    // A page counts the parts, and an end that comes early is no end of the list.
    let mut page = store.active_runs(2, None, 9).await?;
    if page.len() == 1 {
        page.extend(store.active_runs(2, page[0].cursor(), 9).await?);
    }
    assert_eq!(page, [found(2, &large, &parts), found(2, &small, &[])]);

    // The next copy has a new last part and one more. Until its row is written, the older one
    // stays whole, and the new version of its last part is there beside it.
    let newer = [part(large.run, 11, 8), part(large.run, 12, 8)];
    log.write(Rows {
        parts: &newer,
        ..Rows::default()
    })
    .await?;
    parts.push(newer[0].clone());
    assert_eq!(store.run(large.run).await?, Some(found(2, &large, &parts)));
    large = StoreRun {
        version: 8,
        parts: 13,
        replaces: Some(RunTable::Active),
        ..large
    };
    let older = DeleteRun {
        run: large.run,
        copy: None,
        parts: vec![key(11, 3)],
        last_run: None,
    };
    log.write(Rows {
        stored: &[large.clone()],
        deleted: &[older],
        ..Rows::default()
    })
    .await?;
    parts.remove(11);
    parts.push(newer[1].clone());
    assert_eq!(store.run(large.run).await?, Some(found(2, &large, &parts)));

    let runs = store.runs_of(namespace, 9).await?;
    let gone: Vec<_> = runs
        .into_iter()
        .map(|run| DeleteRun {
            run: run.run,
            copy: Some(run.place.table()),
            parts: run.parts,
            last_run: None,
        })
        .collect();
    let named = gone.iter().find(|gone| gone.run == large.run).unwrap();
    let keys: Vec<_> = (0..11).map(|number| key(number, 3)).collect();
    assert_eq!(named.parts, [&keys[..], &[key(11, 8), key(12, 8)]].concat());
    log.write(Rows {
        deleted: &gone,
        ..Rows::default()
    })
    .await?;
    assert_eq!(store.run(large.run).await?, None);

    // No part is left behind.
    let same = StoreRun {
        replaces: None,
        ..large
    };
    log.write(Rows {
        stored: std::slice::from_ref(&same),
        ..Rows::default()
    })
    .await?;
    assert_eq!(store.run(same.run).await?, Some(found(2, &same, &[])));
    log.write(Rows {
        deleted: &[DeleteRun {
            run: same.run,
            copy: Some(RunTable::Active),
            parts: Vec::new(),
            last_run: None,
        }],
        ..Rows::default()
    })
    .await?;
    Ok(())
}

/// Rows of every kind for one append, and what is there before it.
struct Everything {
    before: [StoreRun; 3],
    before_parts: [RunPart; 1],
    stored: [StoreRun; 3],
    parts: [RunPart; 1],
    deleted: [DeleteRun; 1],
    ids: [IdHash; 3],
}

impl Everything {
    fn new() -> Self {
        let namespace = NamespaceId(Uuid::new_v4());
        let ids = [(); 3].map(|()| IdHash(Uuid::new_v4()));
        let moving = StoreRun {
            last_run: last_run(ids[0], "before", false),
            ..copy(namespace, active(5), 1)
        };
        let staying = copy(namespace, active(6), 1);
        let going = StoreRun {
            last_run: last_run(ids[1], "before", false),
            parts: 1,
            ..copy(namespace, finished(LONG_AGO), 1)
        };
        let moved = StoreRun {
            version: 2,
            place: finished(LONG_AGO),
            replaces: Some(RunTable::Active),
            last_run: last_run(ids[0], "after", true),
            ..moving.clone()
        };
        let stayed = StoreRun {
            version: 2,
            place: active(7),
            replaces: Some(RunTable::Active),
            ..staying.clone()
        };
        let new = StoreRun {
            last_run: last_run(ids[2], "after", false),
            ..copy(namespace, active(8), 1)
        };
        Self {
            before_parts: [part(going.run, 0, 1)],
            deleted: [DeleteRun {
                run: going.run,
                copy: Some(RunTable::Finished),
                parts: vec![key(0, 1)],
                last_run: Some(ids[1]),
            }],
            parts: [part(new.run, 0, 1)],
            before: [moving, staying, going],
            stored: [moved, stayed, new],
            ids,
        }
    }

    fn setup(&self) -> Rows<'_> {
        Rows {
            stored: &self.before,
            parts: &self.before_parts,
            ..Rows::default()
        }
    }

    fn rows(&self, trim: Option<Trim>) -> Rows<'_> {
        Rows {
            stored: &self.stored,
            parts: &self.parts,
            deleted: &self.deleted,
            trim,
        }
    }

    /// Take away what `rows` leaves behind.
    fn cleanup(&self) -> Vec<DeleteRun> {
        let mut parts = vec![key(0, 1)];
        let last_runs = [Some(self.ids[0]), None, Some(self.ids[2])];
        self.stored
            .iter()
            .zip(last_runs)
            .map(|(run, last_run)| DeleteRun {
                run: run.run,
                copy: Some(run.place.table()),
                parts: if run.run == self.stored[2].run {
                    std::mem::take(&mut parts)
                } else {
                    Vec::new()
                },
                last_run,
            })
            .collect()
    }

    /// Everything that a reader sees of these rows and of `log`.
    async fn seen(&self, log: &Writer<'_>) -> Result<impl PartialEq + Debug + use<>> {
        let namespace = self.stored[0].namespace;
        Ok((
            log.row().await?,
            log.store.segments(log.log, 0, 8 * VALUE_BYTES).await?,
            log.store.runs_of(namespace, 9).await?,
            log.store.last_runs(&self.ids).await?,
        ))
    }
}

async fn a_failed_append_leaves_nothing(store: &dyn FastPathStore) -> Result<()> {
    let mut log = Writer::start(store, 3).await?;
    let all = Everything::new();
    log.write(all.setup()).await?;
    let trim = Some(Trim {
        first_segment: log.next,
        running: 1,
        running_bytes: 100,
    });
    let before = all.seen(&log).await?;

    // The number is taken.
    let taken = [frame(log.next - 1, b"late")];
    assert_eq!(
        log.send(&taken, all.rows(None)).await,
        Err(AppendError::Taken)
    );
    assert_eq!(all.seen(&log).await?, before);
    let partly = [frame(log.next - 1, b"late"), frame(log.next, b"free")];
    let result = log.send(&partly, Rows::default()).await;
    assert_eq!(result, Err(AppendError::Taken));
    assert_eq!(all.seen(&log).await?, before);

    // One row that was taken for new is there, in each of the tables.
    let mut again = all.stored.clone();
    again[1].replaces = None;
    let rows = Rows {
        stored: &again,
        ..all.rows(trim)
    };
    assert_eq!(log.write(rows).await, Err(AppendError::RowExists));
    let mut again = all.stored.clone();
    again[2].last_run = last_run(all.ids[1], "after", false);
    let rows = Rows {
        stored: &again,
        deleted: &[],
        ..all.rows(trim)
    };
    assert_eq!(log.write(rows).await, Err(AppendError::RowExists));
    let rows = Rows {
        parts: &all.before_parts,
        deleted: &[],
        ..all.rows(trim)
    };
    assert_eq!(log.write(rows).await, Err(AppendError::RowExists));
    assert_eq!(all.seen(&log).await?, before);

    // The store has refused nothing for good.
    log.write(all.rows(trim)).await?;
    let written = all.seen(&log).await?;
    assert_ne!(written, before);
    // Sent again, all its new rows are there. What counts is the number of the segment.
    let again = [frame(log.next - 1, b"changes")];
    assert_eq!(
        log.send(&again, all.rows(None)).await,
        Err(AppendError::Taken)
    );
    assert_eq!(all.seen(&log).await?, written);
    log.write(Rows {
        deleted: &all.cleanup(),
        ..Rows::default()
    })
    .await?;
    Ok(())
}

async fn a_replaced_server_writes_nothing(
    one: &dyn FastPathStore,
    other: &dyn FastPathStore,
) -> Result<()> {
    let mut old = Writer::start(one, 3).await?;
    let all = Everything::new();
    old.write(all.setup()).await?;

    // Named and not yet claimed: the number is still free.
    let owner = Uuid::new_v4();
    other.take_over(3, owner).await?;
    let trim = Some(Trim {
        first_segment: old.next,
        running: 1,
        running_bytes: 100,
    });
    let before = all.seen(&old).await?;
    assert_eq!(old.write(all.rows(trim)).await, Err(AppendError::NotOwner));
    assert_eq!(
        one.claim(3, old.owner, b"late").await,
        Err(AppendError::NotOwner)
    );
    assert_eq!(all.seen(&old).await?, before);

    // The claim takes the very number, and a trim frees it again.
    let claim = other.claim(3, owner, b"claim").await?;
    assert_eq!(claim, old.next);
    let mut new = Writer {
        store: other,
        log: 3,
        owner,
        next: claim + 1,
    };
    assert_eq!(
        old.write(all.rows(trim)).await,
        Err(AppendError::NotOwner),
        "whoever isn't the owner hears that, also when the number is taken"
    );
    let trim = Some(Trim {
        first_segment: new.next,
        running: 0,
        running_bytes: 0,
    });
    new.write(Rows {
        trim,
        ..Rows::default()
    })
    .await?;
    let before = all.seen(&old).await?;
    assert_eq!(old.write(all.rows(None)).await, Err(AppendError::NotOwner));
    assert_eq!(all.seen(&old).await?, before);

    // The new owner finds everything as the last append of the old one left it.
    new.write(all.rows(None)).await?;
    new.write(Rows {
        deleted: &all.cleanup(),
        ..Rows::default()
    })
    .await?;
    Ok(())
}

#[tokio::test]
async fn the_store_in_memory_keeps_the_contract() -> Result<()> {
    let store = InMemoryFastPathStore::default();
    assert_eq!(store.logs().await?, []);
    assert_eq!(store.next_deletion().await?, None);
    contract(&store, &store.clone()).await
}

/// That the statements do what the store in memory does, and that DSQL names the constraint by
/// which a taken number is told apart, can be shown only on DSQL.
#[cfg(feature = "dsql")]
#[tokio::test]
#[ignore = "requires an ephemeral DSQL cluster selected by TOKEIRA_DSQL_TEST_DATABASE_URL"]
async fn dsql_fast_path_contract() -> Result<()> {
    let url = std::env::var("TOKEIRA_DSQL_TEST_DATABASE_URL")?;
    let config = DsqlPoolConfig::default();
    let pool = sqlx::PgPool::connect(&url).await?;
    MigrationRunner::embedded()
        .apply(&pool, config.shard_count)
        .await?;
    // Two nodes, each with its own pool.
    let one = DsqlStore::from_database_url_for_tests(&url, config.clone()).await?;
    let other = DsqlStore::from_database_url_for_tests(&url, config).await?;
    let [one_log, other_log] =
        [&one, &other].map(|node| DsqlFastPathStore::new(node.connection_director_arc()));
    contract(&one_log, &other_log).await
}

#[tokio::test]
async fn times_are_kept_in_microseconds() -> Result<()> {
    let store = InMemoryFastPathStore::default();
    let mut log = Writer::start(&store, 0).await?;
    let at = EPOCH + Duration::nanoseconds(1_234_567);
    let run = copy(NamespaceId(Uuid::new_v4()), finished(at), 1);
    log.write(Rows {
        stored: std::slice::from_ref(&run),
        ..Rows::default()
    })
    .await?;
    let kept = EPOCH + Duration::microseconds(1_234);
    assert_eq!(store.next_deletion().await?, Some(kept));
    assert_eq!(store.run(run.run).await?.unwrap().place, finished(kept));
    Ok(())
}

/// An append that DSQL would take, to be made worse.
struct Sent {
    first: u64,
    segments: Vec<Segment>,
    stored: Vec<StoreRun>,
    parts: Vec<RunPart>,
    deleted: Vec<DeleteRun>,
    trim: Option<Trim>,
}

impl Sent {
    fn new() -> Self {
        Self {
            first: 5,
            segments: vec![frame(5, b"a"), frame(6, b"b")],
            stored: Vec::new(),
            parts: Vec::new(),
            deleted: Vec::new(),
            trim: None,
        }
    }

    fn append(&self, log: u8, owner: Uuid) -> Append<'_> {
        Append {
            log,
            owner,
            first: self.first,
            segments: &self.segments,
            stored: &self.stored,
            parts: &self.parts,
            deleted: &self.deleted,
            trim: self.trim,
        }
    }

    /// Why it is refused.
    fn refusal(&self) -> Option<String> {
        match self.append(0, Uuid::nil()).check() {
            Ok(()) => None,
            Err(AppendError::Refused(why)) => Some(why),
            Err(other) => panic!("{other:?}"),
        }
    }
}

#[test]
fn an_append_that_cannot_succeed_is_refused_before_it_is_sent() {
    let refused = |change: &dyn Fn(&mut Sent), text: &str| {
        let mut sent = Sent::new();
        assert_eq!(sent.refusal(), None);
        change(&mut sent);
        let why = sent.refusal().unwrap_or_else(|| panic!("taken: {text}"));
        assert!(why.contains(text), "{why}");
    };
    let namespace = NamespaceId(Uuid::new_v4());
    let run = copy(namespace, active(1), 1);

    refused(&|sent| sent.segments.clear(), "at least one segment");
    refused(&|sent| sent.first = 4, "segment 5 stands where 4");
    refused(&|sent| sent.segments[1].number = 7, "segment 7 stands");
    let trim = |first_segment| Trim {
        first_segment,
        running: 0,
        running_bytes: 0,
    };
    refused(&|sent| sent.trim = Some(trim(6)), "begins at 6");

    let too_large = vec![0; VALUE_BYTES + 1];
    refused(
        &|sent| sent.segments[0].body.clone_from(&too_large),
        "a value has 983041 bytes",
    );
    let mut large = run.clone();
    large.last_run = last_run(IdHash(Uuid::nil()), "", false);
    large.last_run.as_mut().unwrap().body = too_large;
    refused(&|sent| sent.stored.push(large.clone()), "a value has");
    refused(
        &|sent| {
            sent.segments = (5..14)
                .map(|number| frame(number, &vec![0; VALUE_BYTES]))
                .collect();
        },
        "the append has 8847360 bytes",
    );
}

#[test]
fn an_append_names_each_row_once() {
    let namespace = NamespaceId(Uuid::new_v4());
    let run = StoreRun {
        last_run: last_run(IdHash(Uuid::nil()), "", false),
        ..copy(namespace, active(1), 1)
    };
    let twice = |stored: &[StoreRun], parts: &[RunPart], deleted: &[DeleteRun]| {
        let sent = Sent {
            stored: stored.to_vec(),
            parts: parts.to_vec(),
            deleted: deleted.to_vec(),
            ..Sent::new()
        };
        let why = sent.refusal();
        assert!(
            why.as_ref().is_some_and(|why| why.ends_with("twice")),
            "{why:?}"
        );
    };
    let moved = StoreRun {
        place: finished(EPOCH),
        replaces: Some(RunTable::Active),
        last_run: None,
        ..run.clone()
    };
    let of_one_id = StoreRun {
        last_run: run.last_run.clone(),
        ..copy(namespace, active(1), 1)
    };
    let gone = |copy, parts: &[PartKey], last_run| DeleteRun {
        run: run.run,
        copy,
        parts: parts.to_vec(),
        last_run,
    };
    twice(&[run.clone(), run.clone()], &[], &[]);
    // The table that a run leaves counts too, and so does the row of a workflow ID.
    twice(&[run.clone(), moved.clone()], &[], &[]);
    twice(&[run.clone(), of_one_id], &[], &[]);
    twice(&[moved], &[], &[gone(Some(RunTable::Active), &[], None)]);
    twice(
        std::slice::from_ref(&run),
        &[],
        &[gone(None, &[], Some(IdHash(Uuid::nil())))],
    );
    let new = part(run.run, 0, 1);
    twice(&[], &[new.clone(), new.clone()], &[]);
    twice(&[], &[new], &[gone(None, &[key(0, 1)], None)]);
}

// Feature: fast-path. An append touches at most 2,500 rows, whatever kinds of rows they are.
proptest! {
    #![proptest_config(ProptestConfig::with_cases(100))]

    #[test]
    fn an_append_counts_every_row_that_it_touches(
        moved in 0usize..900, new in 0usize..900, parts in 0usize..900,
        deleted in 0usize..900, segments in 1usize..9, trims: bool,
    ) {
        let namespace = NamespaceId(Uuid::nil());
        let row = |replaces, last_run| StoreRun {
            body: Vec::new(),
            replaces,
            last_run,
            ..copy(namespace, finished(EPOCH), 1)
        };
        let id = || last_run(IdHash(Uuid::new_v4()), "", false);
        let mut stored: Vec<_> = (0..moved).map(|_| row(Some(RunTable::Active), None)).collect();
        stored.extend((0..new).map(|_| row(None, id())));
        let numbers = 5..5 + segments as u64;
        let sent = Sent {
            segments: numbers.map(|number| frame(number, b"")).collect(),
            stored,
            parts: (0..parts).map(|_| part(RunKey(Uuid::new_v4()), 0, 1)).collect(),
            deleted: (0..deleted).map(|_| DeleteRun {
                run: RunKey(Uuid::new_v4()),
                copy: Some(RunTable::Active),
                parts: vec![key(0, 1), key(1, 1)],
                last_run: Some(IdHash(Uuid::new_v4())),
            }).collect(),
            trim: trims.then_some(Trim { first_segment: 5, running: 0, running_bytes: 0 }),
            ..Sent::new()
        };
        let rows = 2 * moved + 2 * new + parts + 4 * deleted + segments + usize::from(trims);
        let expected = (rows > APPEND_ROWS).then(|| format!("the append touches {rows} rows"));
        prop_assert_eq!(sent.refusal(), expected);
    }
}

#[tokio::test]
async fn a_trim_counts_the_segments_that_it_deletes() -> Result<()> {
    let store = InMemoryFastPathStore::default();
    let mut log = Writer::start(&store, 0).await?;
    let first = log.row().await?.first_segment;
    for _ in 0..TRIM_SEGMENTS {
        log.write(Rows::default()).await?;
    }
    let trim = |first_segment| {
        Some(Trim {
            first_segment,
            running: 0,
            running_bytes: 0,
        })
    };
    let all = Rows {
        trim: trim(log.next),
        ..Rows::default()
    };
    assert_eq!(
        log.write(all).await,
        Err(AppendError::Refused("it trims 1001 segments".into()))
    );
    // With 1,000 of them there is room for 1,498 more rows beside the segment and the log's.
    let limit = first + TRIM_SEGMENTS as u64;
    let run = RunKey(Uuid::new_v4());
    let parts: Vec<_> = (0..1_499).map(|number| part(run, number, 1)).collect();
    let rows = |parts| Rows {
        trim: trim(limit),
        parts,
        ..Rows::default()
    };
    assert_eq!(
        log.write(rows(&parts)).await,
        Err(AppendError::Refused("the append touches 2501 rows".into()))
    );
    log.write(rows(&parts[1..])).await?;
    assert_eq!(log.row().await?.first_segment, limit);
    Ok(())
}

/// Run `append` on a store with one active run whose workflow ID has a row, and say what the
/// store panicked with.
fn wrong_guess(append: impl Fn(&StoreRun, IdHash) -> (Vec<StoreRun>, Vec<DeleteRun>)) -> String {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let panic = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        runtime.block_on(async {
            let store = InMemoryFastPathStore::default();
            let mut log = Writer::start(&store, 0).await.unwrap();
            let id = IdHash(Uuid::new_v4());
            let run = StoreRun {
                last_run: last_run(id, "", false),
                ..copy(NamespaceId(Uuid::new_v4()), active(1), 1)
            };
            let stored = std::slice::from_ref(&run);
            let rows = Rows {
                stored,
                ..Rows::default()
            };
            log.write(rows).await.unwrap();
            let (stored, deleted) = append(&run, id);
            let rows = Rows {
                stored: &stored,
                deleted: &deleted,
                ..Rows::default()
            };
            log.write(rows).await
        })
    }));
    let panic = panic.expect_err("the guess was taken for right");
    *panic.downcast::<String>().unwrap()
}

#[test]
#[cfg(debug_assertions)]
fn a_change_or_deletion_of_a_row_that_is_not_there_is_loud() {
    let other = copy(NamespaceId(Uuid::new_v4()), active(1), 1);
    let gone = |run: &StoreRun, copy, parts: &[PartKey], last_run| DeleteRun {
        run: run.run,
        copy,
        parts: parts.to_vec(),
        last_run,
    };
    let missing = [
        // A copy that is in the other table, or in none.
        wrong_guess(|run, _| {
            let replaces = Some(RunTable::Finished);
            let last_run = None;
            let run = StoreRun {
                replaces,
                last_run,
                ..run.clone()
            };
            (vec![run], Vec::new())
        }),
        wrong_guess(|_, _| {
            let replaces = Some(RunTable::Active);
            let run = StoreRun {
                replaces,
                ..other.clone()
            };
            (vec![run], Vec::new())
        }),
        wrong_guess(|_, _| {
            let last_run = last_run(IdHash(Uuid::nil()), "", true);
            let run = StoreRun {
                last_run,
                ..other.clone()
            };
            (vec![run], Vec::new())
        }),
        wrong_guess(|run, _| {
            (
                Vec::new(),
                vec![gone(run, Some(RunTable::Finished), &[], None)],
            )
        }),
        wrong_guess(|run, _| (Vec::new(), vec![gone(run, None, &[key(0, 1)], None)])),
        wrong_guess(|run, _| {
            let id = Some(IdHash(Uuid::nil()));
            (Vec::new(), vec![gone(run, None, &[], id)])
        }),
    ];
    for why in missing {
        assert!(why.contains("doesn't exist"), "{why}");
    }
    let why = wrong_guess(|_, id| {
        let copy = Some(RunTable::Active);
        let other = StoreRun {
            run: RunKey(Uuid::nil()),
            ..other.clone()
        };
        let mut gone = gone(&other, copy, &[], Some(id));
        gone.copy = None;
        (Vec::new(), vec![gone])
    });
    assert!(why.contains("names another run"), "{why}");
}

/// Does one thing to the first append that comes to a step, and lets everything else go on.
#[derive(Debug)]
struct Once {
    step: Step,
    fault: Fault,
    left: Mutex<bool>,
}

#[async_trait]
impl Faults for Once {
    async fn at(&self, call: Call<'_>, step: Step) -> Option<Fault> {
        let this = matches!(call, Call::Append(_)) && step == self.step;
        (this && std::mem::take(&mut *self.left.lock().unwrap())).then_some(self.fault)
    }
}

#[tokio::test]
async fn an_append_can_fail_before_and_after_it_is_durable() -> Result<()> {
    for (step, fault, durable) in [
        (Step::Sent, Fault::NoAnswer, false),
        (Step::Sent, Fault::Refused, false),
        (Step::Read, Fault::NoAnswer, false),
        (Step::Read, Fault::Refused, false),
        (Step::Written, Fault::NoAnswer, true),
    ] {
        let store = InMemoryFastPathStore::default();
        let failing = store.with_faults(std::sync::Arc::new(Once {
            step,
            fault,
            left: Mutex::new(true),
        }));
        let mut log = Writer::start(&failing, 0).await?;
        let result = log.write(Rows::default()).await;
        assert_eq!(result, Err(fault.into()), "{step:?}");
        let there = store.segments(0, log.next, 1).await?;
        assert_eq!(there.len(), usize::from(durable), "{step:?}");
        // What was left open conflicts with nothing.
        let again = log.write(Rows::default()).await;
        let expected = if durable {
            Err(AppendError::Taken)
        } else {
            Ok(())
        };
        assert_eq!(again, expected, "{step:?} {fault:?}");
    }
    Ok(())
}

/// While an append has its snapshot, lets another owner take its log over and claim it.
#[derive(Debug)]
struct Replaced {
    store: InMemoryFastPathStore,
    claims: bool,
}

#[async_trait]
impl Faults for Replaced {
    async fn at(&self, call: Call<'_>, step: Step) -> Option<Fault> {
        if let (Call::Append(append), Step::Read) = (call, step) {
            let owner = Uuid::new_v4();
            self.store.take_over(append.log, owner).await.unwrap();
            if self.claims {
                self.store.claim(append.log, owner, b"").await.unwrap();
            }
        }
        None
    }
}

// The two halves of the fence: a new name in the log's row doesn't stop an append that has read
// the old one, and the claim does.
#[tokio::test]
async fn an_append_under_way_is_stopped_by_the_claim_alone() -> Result<()> {
    for claims in [false, true] {
        let store = InMemoryFastPathStore::default();
        let mut log = Writer::start(&store, 0).await?;
        let replaced = store.with_faults(std::sync::Arc::new(Replaced {
            store: store.clone(),
            claims,
        }));
        log.store = &replaced;
        let number = log.next;
        let result = log.write(Rows::default()).await;
        let segment = &store.segments(0, number, 100).await?[0];
        if claims {
            assert!(matches!(result, Err(AppendError::Unknown(_))), "{result:?}");
            assert_eq!(segment.begins, Begins::Claim);
        } else {
            assert_eq!(result, Ok(()));
            assert_eq!(segment.begins, Begins::Frame);
            // The claim comes after it, and nothing else does.
            let owner = store.logs().await?[0].owner;
            assert_eq!(store.claim(0, owner, b"").await, Ok(number + 1));
            assert_eq!(log.write(Rows::default()).await, Err(AppendError::NotOwner));
        }
    }
    Ok(())
}
