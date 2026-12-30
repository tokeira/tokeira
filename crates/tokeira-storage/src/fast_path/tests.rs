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
    begins: u64,
    next: u64,
}

/// The row of `log`, if it has one.
async fn log_row(store: &dyn FastPathStore, log: u8) -> Result<Option<LogRow>> {
    let logs = store.logs().await?;
    Ok(logs.into_iter().find(|row| row.log == log))
}

/// The segments of `log` from `from` on, in pages of about `bytes`.
async fn read_log(
    store: &dyn FastPathStore,
    log: u8,
    mut from: u64,
    bytes: usize,
) -> Result<Vec<Segment>> {
    let mut read = Vec::new();
    loop {
        let page = store.segments(log, from, bytes).await?;
        let Some(last) = page.last() else {
            return Ok(read);
        };
        from = last.number + 1;
        let taken: usize = page.iter().map(|segment| segment.body.len()).sum();
        assert!(taken <= bytes || page.len() == 1, "{taken} of {bytes}");
        read.extend(page);
    }
}

/// Where the claim of the server goes that has got `row` by taking a log over.
async fn place_of_claim(store: &dyn FastPathStore, row: &LogRow) -> Result<u64> {
    let first = row.first_segment;
    let read = read_log(store, row.log, first, usize::MAX).await?;
    let numbers = first..first + read.len() as u64;
    assert!(read.iter().map(|segment| segment.number).eq(numbers));
    Ok(first + read.len() as u64)
}

/// What an append has besides its segment.
#[derive(Clone, Copy, Default)]
struct Rows<'a> {
    stored: &'a [StoreRun],
    parts: &'a [RunPart],
    deleted: &'a [DeleteRun],
    trim: Option<Trim>,
}

impl<'a> Writer<'a> {
    async fn start(store: &'a dyn FastPathStore, log: u8) -> Result<Self> {
        let owner = Uuid::new_v4();
        let previous = log_row(store, log).await?.map(|row| row.owner);
        let row = store.take_over(log, owner, previous).await?;
        assert_eq!((row.log, row.owner), (log, owner));
        assert_eq!((row.logs, row.format), (LOGS.into(), FORMAT));
        assert_eq!(log_row(store, log).await?, Some(row));
        let claim = place_of_claim(store, &row).await?;
        store.claim(log, owner, claim, b"claim").await?;
        Ok(Self {
            store,
            log,
            owner,
            begins: row.first_segment,
            next: claim + 1,
        })
    }

    /// Let the log begin at `first_segment`.
    fn trim(&self, first_segment: u64) -> Option<Trim> {
        Some(Trim {
            from: self.begins,
            first_segment,
            running: 7,
            running_bytes: 7_000,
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
        let trim = rows.trim;
        self.send(&[frame(self.next, b"changes")], rows).await?;
        self.next += 1;
        self.begins = trim.map_or(self.begins, |trim| trim.first_segment);
        Ok(())
    }

    async fn row(&self) -> Result<LogRow> {
        let row = log_row(self.store, self.log).await?;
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
    a_replaced_server_writes_nothing(one, other).await?;
    a_late_append_changes_nothing(one, other).await?;
    a_late_take_over_changes_nothing(one, other).await?;
    a_late_claim_changes_nothing(one, other).await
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

    // However small the pages are, together they have everything.
    for bytes in [1, 105, 1005, 8 * VALUE_BYTES, usize::MAX] {
        assert_eq!(read_log(store, 0, claim, bytes).await?, expected);
    }
    for after_all in [log.next, i64::MAX.cast_unsigned(), u64::MAX] {
        assert_eq!(store.segments(0, after_all, VALUE_BYTES).await?, []);
    }

    // The numbers go on when everything up to the newest is gone.
    let first = log.next;
    log.write(Rows {
        trim: log.trim(first),
        ..Rows::default()
    })
    .await?;
    let row = log.row().await?;
    assert_eq!(row.first_segment, first);
    assert_eq!((row.running, row.running_bytes), (7, 7_000));
    let left = store.segments(0, 0, VALUE_BYTES).await?;
    assert_eq!(left, [frame(first, b"changes")]);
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
        last_run: Some((ids[2], done.run)),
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

    // A run goes whose ID has a newer one, and a run whose ID has no row. The caller doesn't
    // know, and nothing happens to the rows of the others.
    let gone = [(&went_on, ids[1]), (&owing, ids[3])].map(|(run, id)| DeleteRun {
        run: run.run,
        copy: Some(RunTable::Active),
        parts: Vec::new(),
        last_run: Some((id, run.run)),
    });
    log.write(Rows {
        deleted: &gone,
        ..Rows::default()
    })
    .await?;
    assert_eq!(
        store.last_runs(&ids).await?,
        [last(&closed), last(&next), None, None]
    );
    assert_eq!(store.run(went_on.run).await?, None);

    // The whole namespace goes, the finished runs first, and with them a run that wasn't
    // stored. Each ID is named twice: once more with the same run, because the run that wasn't
    // stored was the ID's last, and once more with a run that its row doesn't name.
    let left = store.runs_of(namespace, 9).await?;
    assert_eq!(left.len(), 2);
    assert_eq!(left[0], to_delete(1, &closed, &[]));
    assert_eq!(store.runs_of(namespace, 1).await?, left[..1]);
    let other = NamespaceId(Uuid::new_v4());
    assert_eq!(store.runs_of(other, 9).await?, []);
    assert_eq!(left[1], to_delete(1, &next, &[]));
    let gone = left.iter().map(|run| DeleteRun {
        run: run.run,
        copy: Some(run.place.table()),
        parts: Vec::new(),
        last_run: Some((ids[usize::from(run.run == next.run)], run.run)),
    });
    let run = RunKey(Uuid::new_v4());
    let not_stored = [(ids[0], closed.run), (ids[1], run)].map(|last_run| DeleteRun {
        run,
        copy: None,
        parts: Vec::new(),
        last_run: Some(last_run),
    });
    let gone: Vec<_> = gone.chain(not_stored).collect();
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
                last_run: Some((ids[1], going.run)),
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
                last_run: last_run.map(|id| (id, run.run)),
            })
            .collect()
    }

    /// Everything that a reader sees of these rows and of `log`.
    async fn seen(&self, log: &Writer<'_>) -> Result<impl PartialEq + Debug + use<>> {
        let namespace = self.stored[0].namespace;
        Ok((
            log.row().await?,
            read_log(log.store, log.log, 0, VALUE_BYTES).await?,
            log.store.runs_of(namespace, 9).await?,
            log.store.last_runs(&self.ids).await?,
        ))
    }
}

async fn a_failed_append_leaves_nothing(store: &dyn FastPathStore) -> Result<()> {
    let mut log = Writer::start(store, 3).await?;
    let all = Everything::new();
    log.write(all.setup()).await?;
    let trim = log.trim(log.next);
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
    let row = other.take_over(3, owner, Some(old.owner)).await?;
    let claim = place_of_claim(other, &row).await?;
    assert_eq!((row.owner, claim), (owner, old.next));
    let trim = old.trim(old.next);
    let before = all.seen(&old).await?;
    assert_eq!(old.write(all.rows(trim)).await, Err(AppendError::NotOwner));
    assert_eq!(
        one.claim(3, old.owner, claim, b"late").await,
        Err(AppendError::NotOwner)
    );
    assert_eq!(all.seen(&old).await?, before);

    // The claim takes the very number, and a trim frees it again.
    other.claim(3, owner, claim, b"claim").await?;
    let mut new = Writer {
        store: other,
        log: 3,
        owner,
        begins: row.first_segment,
        next: claim + 1,
    };
    assert_eq!(
        old.write(all.rows(trim)).await,
        Err(AppendError::NotOwner),
        "whoever isn't the owner hears that, also when the number is taken"
    );
    new.write(Rows {
        trim: new.trim(new.next),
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

/// The caller had no answer to an append and sent it again, and that one is durable. Then the
/// first one arrives, after its run is deleted and its segment trimmed.
async fn a_late_append_changes_nothing(
    one: &dyn FastPathStore,
    other: &dyn FastPathStore,
) -> Result<()> {
    let mut log = Writer::start(one, 3).await?;
    let id = IdHash(Uuid::new_v4());
    let run = StoreRun {
        parts: 1,
        last_run: last_run(id, "late", false),
        ..copy(NamespaceId(Uuid::new_v4()), active(5), 1)
    };
    let parts = [part(run.run, 0, 1)];
    let segments = [frame(log.next, b"changes")];
    let late = Rows {
        stored: std::slice::from_ref(&run),
        parts: &parts,
        ..Rows::default()
    };
    log.write(late).await?;
    let gone = DeleteRun {
        run: run.run,
        copy: Some(RunTable::Active),
        parts: vec![key(0, 1)],
        last_run: Some((id, run.run)),
    };
    log.write(Rows {
        deleted: &[gone],
        trim: log.trim(log.next),
        ..Rows::default()
    })
    .await?;

    // Its rows are gone and its number is free, and the log still names its owner.
    let seen = async || -> Result<_> {
        Ok((
            log_row(one, 3).await?,
            read_log(one, 3, 0, 100).await?,
            one.run(run.run).await?,
            one.last_runs(&[id]).await?,
        ))
    };
    let before = seen().await?;
    assert_eq!((&before.2, &before.3[..]), (&None, &[None][..]));
    let result = log.send(&segments, late).await;
    assert_eq!(result, Err(AppendError::NotOwner));
    assert_eq!(seen().await?, before);

    Writer::start(other, 3).await?;
    let before = seen().await?;
    let result = log.send(&segments, late).await;
    assert_eq!(result, Err(AppendError::NotOwner));
    assert_eq!(seen().await?, before);
    Ok(())
}

/// A server had no answer when it took the log over, and another one has taken it since. Then
/// the first one's call arrives, or it calls again.
async fn a_late_take_over_changes_nothing(
    one: &dyn FastPathStore,
    other: &dyn FastPathStore,
) -> Result<()> {
    let before = Writer::start(one, 3).await?;
    let (first, second) = (Uuid::new_v4(), Uuid::new_v4());
    let row = one.take_over(3, first, Some(before.owner)).await?;
    assert_eq!(row.owner, first);
    // Asked again it says the same, also when its claim is there.
    let again = one.take_over(3, first, Some(before.owner)).await?;
    assert_eq!(again, row);
    one.claim(3, first, before.next, b"first").await?;
    let again = one.take_over(3, first, Some(before.owner)).await?;
    assert_eq!(again, row);

    let taken = other.take_over(3, second, Some(first)).await?;
    assert_eq!(taken.owner, second);
    // The last of these takes the log for one that doesn't exist.
    for previous in [Some(before.owner), Some(first), None] {
        let late = one.take_over(3, first, previous).await?;
        assert_eq!(late, taken, "{previous:?}");
        assert_eq!(log_row(one, 3).await?, Some(taken));
    }
    other.claim(3, second, before.next + 1, b"second").await?;
    Ok(())
}

/// A server had no answer to its claim and sent it again, and that one is durable. Then the
/// first one arrives.
async fn a_late_claim_changes_nothing(
    one: &dyn FastPathStore,
    other: &dyn FastPathStore,
) -> Result<()> {
    let mut log = Writer::start(one, 3).await?;
    let claim = log.next - 1;
    let expected = one.segments(3, claim, 100).await?;
    assert_eq!(
        one.claim(3, log.owner, claim, b"claim").await,
        Err(AppendError::Taken)
    );
    assert_eq!(read_log(one, 3, claim, 100).await?, expected);

    // The number is free again, and still it isn't used twice.
    log.write(Rows {
        trim: log.trim(log.next),
        ..Rows::default()
    })
    .await?;
    let expected = read_log(one, 3, 0, 100).await?;
    assert_eq!(
        one.claim(3, log.owner, claim, b"claim").await,
        Err(AppendError::NotOwner)
    );
    assert_eq!(read_log(one, 3, 0, 100).await?, expected);
    let next = Writer::start(other, 3).await?;
    assert_eq!(next.next, log.next + 1);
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

    /// With one segment, `number`.
    fn at(number: u64) -> Self {
        Self {
            first: number,
            segments: vec![frame(number, b"a")],
            ..Self::new()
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
    refused(
        &|sent| sent.first = 4,
        "segment 5 stands in an append from 4",
    );
    refused(&|sent| sent.segments[1].number = 7, "segment 7 stands");
    refused(&|sent| sent.trim = Some(trim(1, 6)), "begins at 6");
    refused(
        &|sent| sent.trim = Some(trim(5, 4)),
        "can't begin at 4 again",
    );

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

fn trim(from: u64, first_segment: u64) -> Trim {
    Trim {
        from,
        first_segment,
        running: 0,
        running_bytes: 0,
    }
}

// DSQL has a sign in its numbers and this code has none. Both stores ask this check.
#[test]
fn an_append_has_only_numbers_and_times_that_a_column_can_hold() {
    let namespace = NamespaceId(Uuid::new_v4());
    let run = copy(namespace, active(1), 1);
    let gone = |key| DeleteRun {
        run: run.run,
        copy: None,
        parts: vec![key],
        last_run: None,
    };
    let (large, small) = (i64::MAX.cast_unsigned(), i16::MAX.cast_unsigned());
    let refusal = |large: u64, small: u16, at: OffsetDateTime, which: usize| {
        let mut sent = Sent::new();
        match which {
            0 => sent = Sent::at(large),
            1 => {
                let running = large;
                let trim = trim(5, 5);
                sent.trim = Some(Trim { running, ..trim });
            }
            2 => {
                let running_bytes = large;
                let trim = trim(5, 5);
                sent.trim = Some(Trim {
                    running_bytes,
                    ..trim
                });
            }
            3 => sent.stored.push(StoreRun {
                version: large,
                ..run.clone()
            }),
            4 => sent.stored.push(StoreRun {
                parts: small,
                ..run.clone()
            }),
            5 => sent.parts.push(part(run.run, 0, large)),
            6 => sent.parts.push(part(run.run, small, 1)),
            7 => sent.deleted.push(gone(key(0, large))),
            8 => sent.deleted.push(gone(key(small, 1))),
            _ => sent.stored.push(StoreRun {
                place: finished(at),
                ..run.clone()
            }),
        }
        sent.refusal()
    };
    let after_all = BEFORE_ALL + Duration::microseconds(1);
    for which in 0..10 {
        assert_eq!(refusal(large, small, after_all, which), None, "{which}");
        let why = refusal(large + 1, small + 1, BEFORE_ALL, which);
        assert!(why.is_some(), "{which}");
    }
    // Nor does the last number that there is overflow.
    let mut last = Sent::at(u64::MAX);
    assert!(last.refusal().is_some());
    last.segments.push(frame(0, b"after the last"));
    assert!(last.refusal().unwrap().contains("leaves a gap"));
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
        &[gone(None, &[], Some((IdHash(Uuid::nil()), run.run)))],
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
        moved in 0usize..700, new in 0usize..700, parts in 0usize..700,
        deleted in 0usize..400, segments in 1usize..9,
        trimmed in prop::option::of(0usize..=TRIM_SEGMENTS + 100),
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
        let first = 5_000;
        let numbers = first..first + segments as u64;
        let sent = Sent {
            first,
            segments: numbers.map(|number| frame(number, b"")).collect(),
            stored,
            parts: (0..parts).map(|_| part(RunKey(Uuid::new_v4()), 0, 1)).collect(),
            deleted: (0..deleted).map(|_| DeleteRun {
                run: RunKey(Uuid::new_v4()),
                copy: Some(RunTable::Active),
                parts: vec![key(0, 1), key(1, 1)],
                last_run: Some((IdHash(Uuid::new_v4()), RunKey(Uuid::new_v4()))),
            }).collect(),
            trim: trimmed.map(|trimmed| trim(first - trimmed as u64, first)),
        };
        let trims = trimmed.map_or(0, |trimmed| trimmed + 1);
        let rows = 2 * moved + 2 * new + parts + 4 * deleted + segments + trims;
        let expected = match trimmed {
            Some(trimmed @ 1_001..) => Some(format!("the append trims {trimmed} segments")),
            _ => (rows > APPEND_ROWS).then(|| format!("the append touches {rows} rows")),
        };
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
    let all = Rows {
        trim: log.trim(log.next),
        ..Rows::default()
    };
    let why = "the append trims 1001 segments";
    assert_eq!(log.write(all).await, Err(AppendError::Refused(why.into())));
    // With 1,000 of them there is room for 1,498 more rows beside the segment and the log's.
    let limit = first + TRIM_SEGMENTS as u64;
    let run = RunKey(Uuid::new_v4());
    let parts: Vec<_> = (0..1_499).map(|number| part(run, number, 1)).collect();
    let trim = log.trim(limit);
    let rows = |parts| Rows {
        trim,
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

/// What `call` panics with.
fn panic_of<T>(call: impl Future<Output = T>) -> String {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let call = std::panic::AssertUnwindSafe(|| {
        runtime.block_on(call);
    });
    let panic = std::panic::catch_unwind(call).expect_err("the guess was taken for right");
    *panic.downcast::<String>().unwrap()
}

/// Send `append` to a store with one active run in log 0, and say what the store panicked with.
fn wrong_guess(append: impl Fn(&StoreRun) -> (Vec<StoreRun>, Vec<DeleteRun>)) -> String {
    wrong_guess_for(0, append)
}

fn wrong_guess_for(
    log: u8,
    append: impl Fn(&StoreRun) -> (Vec<StoreRun>, Vec<DeleteRun>),
) -> String {
    panic_of(async {
        let store = InMemoryFastPathStore::default();
        let run = copy(NamespaceId(Uuid::new_v4()), active(1), 1);
        let rows = Rows {
            stored: std::slice::from_ref(&run),
            ..Rows::default()
        };
        let mut first = Writer::start(&store, 0).await.unwrap();
        first.write(rows).await.unwrap();
        let (stored, deleted) = append(&run);
        let rows = Rows {
            stored: &stored,
            deleted: &deleted,
            ..Rows::default()
        };
        let mut log = Writer::start(&store, log).await.unwrap();
        log.write(rows).await
    })
}

#[test]
#[cfg(debug_assertions)]
fn a_wrong_guess_of_what_a_log_has_is_loud() {
    let gap = "would leave a gap";
    let why = panic_of(async {
        let store = InMemoryFastPathStore::default();
        let log = Writer::start(&store, 0).await.unwrap();
        log.send(&[frame(log.next + 1, b"")], Rows::default()).await
    });
    assert!(why.contains(gap), "{why}");
    let why = panic_of(async {
        let store = InMemoryFastPathStore::default();
        let log = Writer::start(&store, 0).await.unwrap();
        store.claim(0, log.owner, log.next + 1, b"").await
    });
    assert!(why.contains(gap), "{why}");
    // What is left between the two beginnings would stay for good.
    let why = panic_of(async {
        let store = InMemoryFastPathStore::default();
        let mut log = Writer::start(&store, 0).await.unwrap();
        log.begins += 1;
        let trim = log.trim(log.next);
        log.write(Rows {
            trim,
            ..Rows::default()
        })
        .await
    });
    assert!(why.contains("begins elsewhere"), "{why}");
}

#[test]
#[cfg(debug_assertions)]
fn a_change_or_deletion_of_a_row_that_is_not_there_is_loud() {
    let other = copy(NamespaceId(Uuid::new_v4()), active(1), 1);
    let gone = |run: &StoreRun, copy, parts: &[PartKey]| DeleteRun {
        run: run.run,
        copy,
        parts: parts.to_vec(),
        last_run: None,
    };
    let missing = [
        // A copy that is in the other table, or in none.
        wrong_guess(|run| {
            let replaces = Some(RunTable::Finished);
            let run = StoreRun {
                replaces,
                ..run.clone()
            };
            (vec![run], Vec::new())
        }),
        wrong_guess(|_| {
            let replaces = Some(RunTable::Active);
            let run = StoreRun {
                replaces,
                ..other.clone()
            };
            (vec![run], Vec::new())
        }),
        wrong_guess(|_| {
            let last_run = last_run(IdHash(Uuid::nil()), "", true);
            let run = StoreRun {
                last_run,
                ..other.clone()
            };
            (vec![run], Vec::new())
        }),
        wrong_guess(|run| (Vec::new(), vec![gone(run, Some(RunTable::Finished), &[])])),
        wrong_guess(|run| (Vec::new(), vec![gone(run, None, &[key(0, 1)])])),
    ];
    for why in missing {
        assert!(why.contains("doesn't exist"), "{why}");
    }

    // A copy can't take its run to another log or namespace, not even with its table.
    for place in [active(2), finished(EPOCH)] {
        let next = |run: &StoreRun| StoreRun {
            place,
            replaces: Some(RunTable::Active),
            ..run.clone()
        };
        let namespace = wrong_guess(|run| {
            let namespace = NamespaceId(Uuid::nil());
            let run = StoreRun {
                namespace,
                ..next(run)
            };
            (vec![run], Vec::new())
        });
        let log = wrong_guess_for(1, |run| (vec![next(run)], Vec::new()));
        for why in [namespace, log] {
            assert!(why.contains("another log or namespace"), "{why}");
        }
    }
}

#[tokio::test]
async fn the_largest_number_ends_a_log() -> Result<()> {
    let store = InMemoryFastPathStore::default();
    let largest = i64::MAX.cast_unsigned();
    let owner = Uuid::new_v4();
    let row = store.take_over(0, owner, None).await?;
    let first_segment = largest;
    store.set_log(LogRow {
        first_segment,
        ..row
    });
    store.claim(0, owner, largest, b"claim").await.unwrap();
    assert_eq!(read_log(&store, 0, 0, 1).await?.len(), 1);

    let next = largest + 1;
    let sent = Sent::at(next);
    for result in [
        store.append(sent.append(0, owner)).await,
        store.claim(0, owner, next, b"claim").await,
    ] {
        assert!(matches!(result, Err(AppendError::Refused(_))), "{result:?}");
    }
    Ok(())
}

#[tokio::test]
async fn a_log_in_a_newer_form_is_left_alone() -> Result<()> {
    let store = InMemoryFastPathStore::default();
    let (owner, next) = (Uuid::new_v4(), Uuid::new_v4());
    let row = store.take_over(0, owner, None).await?;
    for (format, taken) in [(FORMAT + 1, false), (FORMAT, true)] {
        let row = LogRow { format, ..row };
        store.set_log(row);
        let found = store.take_over(0, next, Some(owner)).await?;
        let owner = if taken { next } else { owner };
        assert_eq!(found, LogRow { owner, ..row });
    }
    Ok(())
}

/// While somebody takes the log over, its owner trims it, each time that this is tried.
#[derive(Debug)]
struct Busy {
    store: InMemoryFastPathStore,
    owner: Uuid,
    left: Mutex<u32>,
}

#[async_trait]
impl Faults for Busy {
    async fn at(&self, call: Call<'_>, step: Step) -> Option<Fault> {
        if matches!(call, Call::TakeOver { .. }) && step == Step::Read {
            let trims = {
                let mut left = self.left.lock().unwrap();
                *left = left.saturating_sub(1);
                *left
            };
            if trims > 0 {
                let row = self.store.logs().await.unwrap()[0];
                let next = place_of_claim(&self.store, &row).await.unwrap();
                let mut sent = Sent::at(next);
                sent.trim = Some(trim(row.first_segment, next));
                let append = sent.append(0, self.owner);
                self.store.append(append).await.unwrap();
            }
        }
        None
    }
}

#[tokio::test]
async fn taking_over_ends_after_as_many_conflicts_as_on_dsql() -> Result<()> {
    for (conflicts, taken) in [(TAKE_OVER_RETRIES, true), (TAKE_OVER_RETRIES + 1, false)] {
        let store = InMemoryFastPathStore::default();
        let owner = Writer::start(&store, 0).await?.owner;
        let busy = store.with_faults(std::sync::Arc::new(Busy {
            store: store.clone(),
            owner,
            left: Mutex::new(conflicts + 1),
        }));
        let result = busy.take_over(0, Uuid::new_v4(), Some(owner)).await;
        assert_eq!(result.is_ok(), taken, "{result:?}");
        assert_eq!(store.logs().await?[0].owner != owner, taken);
    }
    Ok(())
}

/// Ends each page after one row, and has no say in whether there is one.
#[derive(Debug)]
struct ShortPages;

#[async_trait]
impl Faults for ShortPages {
    async fn at(&self, _: Call<'_>, _: Step) -> Option<Fault> {
        None
    }

    fn page(&self, _: Call<'_>, _: usize) -> usize {
        0
    }
}

#[tokio::test]
async fn a_test_can_end_every_page_early() -> Result<()> {
    let store = InMemoryFastPathStore::default();
    let mut log = Writer::start(&store, 0).await?;
    let namespace = NamespaceId(Uuid::new_v4());
    let places = [
        active(1),
        active(2),
        finished(EPOCH),
        finished(EPOCH + Duration::SECOND),
    ];
    let stored = places.map(|place| copy(namespace, place, 1));
    log.write(Rows {
        stored: &stored,
        ..Rows::default()
    })
    .await?;

    let short = store.with_faults(std::sync::Arc::new(ShortPages));
    assert_eq!(short.segments(0, 0, usize::MAX).await?.len(), 1);
    assert_eq!(read_log(&short, 0, 0, usize::MAX).await?.len(), 2);
    let first = short.active_runs(0, None, 9).await?;
    assert_eq!(first, [found(0, &stored[0], &[])]);
    let second = short.active_runs(0, first[0].cursor(), 9).await?;
    assert_eq!(second, [found(0, &stored[1], &[])]);
    let after_all = second[0].cursor();
    assert_eq!(short.active_runs(0, after_all, 9).await?, []);
    let until = EPOCH + Duration::DAY;
    assert_eq!(short.runs_to_delete(0, until, 9).await?.len(), 1);
    assert_eq!(short.runs_of(namespace, 9).await?.len(), 1);
    Ok(())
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
            let (log, owner) = (append.log, Uuid::new_v4());
            let taken = self.store.take_over(log, owner, Some(append.owner)).await;
            let number = place_of_claim(&self.store, &taken.unwrap()).await.unwrap();
            if self.claims {
                self.store.claim(log, owner, number, b"").await.unwrap();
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
            let claim = store.claim(0, owner, number, b"").await;
            assert_eq!(claim, Err(AppendError::Taken));
            assert_eq!(store.claim(0, owner, number + 1, b"").await, Ok(()));
            assert_eq!(log.write(Rows::default()).await, Err(AppendError::NotOwner));
        }
    }
    Ok(())
}
