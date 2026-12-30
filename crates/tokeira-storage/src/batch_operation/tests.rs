//! The codec against literal bytes, and one contract for both backends.

use time::{Duration, macros::datetime};

use super::*;
use crate::{InMemoryStore, value_parts::numbered_parts};

const STARTED: OffsetDateTime = datetime!(2023-11-14 22:13:20.5 UTC);

fn request(start_request: Vec<u8>) -> StoredBatchRequest {
    StoredBatchRequest {
        start_request,
        identity: "me".into(),
        principal: Some(EventPrincipal {
            principal_type: "jwt".into(),
            name: "ada".into(),
        }),
    }
}

fn record(incarnation: Uuid) -> BatchOperationRecord {
    BatchOperationRecord {
        incarnation,
        operation_type: BatchOperationType::Signal,
        state: BatchOperationState::Running,
        start_time: STARTED,
        close_time: None,
        total: Some(7),
        completed: 3,
        failed: 1,
        cursor: BatchCursor {
            page_token: vec![9, 8],
            index: 5,
        },
        stop: None,
    }
}

fn stop(reason: &str) -> BatchStop {
    BatchStop {
        reason: reason.into(),
        identity: "op".into(),
    }
}

// Rows outlive the code that wrote them, so these bytes may never change. A new
// layout takes a new version and new fixtures.
#[test]
fn a_stored_request_keeps_its_bytes() {
    let request = request(vec![1, 2, 3]);
    let bytes = b"\x01\x03\x01\x02\x03\x02me\x01\x03jwt\x03ada";
    assert_eq!(encode_request(&request).unwrap(), bytes);
    assert_eq!(decode_request(bytes).unwrap(), request);
}

#[test]
fn a_stored_record_keeps_its_bytes() {
    let incarnation = Uuid::from_bytes(*b"0123456789abcdef");
    let head = b"\x01\x100123456789abcdef\x02";
    let time = b"\xce\x1f\xbe\x02\x16\x0d\x14\x80\xca\xb5\xee\x01\x00\x00\x00";
    let progress = b"\x01\x07\x03\x01\x02\x09\x08\x05";
    let running = record(incarnation);
    let mut inline = running.clone();
    inline.state = BatchOperationState::Failed;
    inline.close_time = Some(STARTED);
    inline.stop = Some(StoredBatchStop::Inline(stop("no")));
    let mut parts = inline.clone();
    parts.stop = Some(StoredBatchStop::InParts(2));
    let document = |state: u8, close: &[u8], stop: &[u8]| {
        let mut bytes = head.to_vec();
        bytes.push(state);
        for piece in [&time[..], close, &progress[..], stop] {
            bytes.extend_from_slice(piece);
        }
        bytes
    };
    let closed = [b"\x01", &time[..]].concat();
    for (record, bytes) in [
        (running, document(0, b"\x00", b"\x00")),
        (inline, document(2, &closed, b"\x01\x00\x02no\x02op")),
        (parts, document(2, &closed, b"\x01\x01\x02")),
    ] {
        assert_eq!(encode_document(RECORD_VERSION, &record).unwrap(), bytes);
        let decoded: BatchOperationRecord = decode_document(RECORD_VERSION, &bytes).unwrap();
        assert_eq!(decoded, record);
    }
}

#[test]
fn a_stored_job_keeps_its_key() {
    let key = "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad";
    assert_eq!(job_key("abc"), key);
    assert_eq!(job_key(""), "");
}

#[test]
fn the_part_kinds_and_states_keep_their_stored_values() {
    assert_eq!(BatchPart::Request.to_db(), 1);
    assert_eq!(BatchPart::Stop.to_db(), 2);
    assert_eq!(BatchOperationState::Running.to_db(), "running");
    assert_eq!(BatchOperationState::Completed.to_db(), "completed");
    assert_eq!(BatchOperationState::Failed.to_db(), "failed");
}

#[test]
fn a_document_that_cannot_be_read_whole_is_refused() {
    let bytes = encode_request(&request(vec![1])).unwrap();
    let mut longer = bytes.clone();
    longer.push(0);
    let mut newer = bytes.clone();
    newer[0] = 2;
    let read = |first: &[u8], parts| join_request(&new_key("job"), first.to_vec(), parts, vec![]);
    assert_eq!(read(&bytes, None).unwrap(), request(vec![1]));
    let damaged = [&[][..], &bytes[..bytes.len() - 1], &longer, &newer];
    let damaged = damaged.map(|bytes| read(bytes, None));
    // The last one has lost its second part.
    for refused in damaged.into_iter().chain([read(&bytes, Some(2))]) {
        assert!(refused.unwrap_err().is::<UnreadableBatchRequest>());
    }
}

#[test]
fn a_row_that_disagrees_with_its_record_is_refused() {
    let key = BatchOperationKey {
        namespace_id: NamespaceId::new(),
        job_id: "job".into(),
    };
    let row = new_row(&batch(&key, "a", Vec::new()), STARTED);
    let columns = BatchOperationColumns::encode(&row).unwrap();
    assert_eq!(columns.clone().decode(key.clone(), STARTED).unwrap(), row);
    let mut state = columns.clone();
    state.state = "completed".into();
    let mut lease = columns;
    lease.lease_expires_at = None;
    let mut released = row;
    released.lease.release();
    let columns = BatchOperationColumns::encode(&released).unwrap();
    assert_eq!(columns.lease_expires_at, Some(STARTED));
    let decoded = columns.clone().decode(key.clone(), STARTED);
    assert_eq!(decoded.unwrap(), released);
    // No look would find such a job.
    let mut lost = columns;
    lost.lease_expires_at = None;
    for damaged in [state, lease, lost] {
        assert!(damaged.decode(key.clone(), STARTED).is_err());
    }
}

#[test]
fn a_stop_whose_parts_are_not_all_there_is_refused() {
    let long = stop(&"r".repeat(PART_BYTES));
    let (stored, bytes) = store_stop(&long).unwrap();
    assert_eq!(stored, StoredBatchStop::InParts(2));
    let parts: Vec<_> = numbered_parts(&bytes)
        .map(|(number, data)| (number, data.to_vec()))
        .collect();
    assert_eq!(join_stop(2, &parts).unwrap(), long);
    assert!(join_stop(2, &parts[..1]).is_err());
    assert!(join_stop(1, &parts[1..]).is_err());
    let swapped = [parts[1].clone(), parts[0].clone()];
    assert!(join_stop(2, &swapped).is_err());
}

fn batch(key: &BatchOperationKey, owner: &str, start_request: Vec<u8>) -> NewBatchOperation {
    NewBatchOperation {
        key: key.clone(),
        owner: owner.into(),
        request: request(start_request),
        record: record(Uuid::new_v4()),
    }
}

/// A backend, and what a test does to it behind its back.
#[async_trait]
trait Backend: Sync {
    fn repository(&self) -> &dyn BatchOperationRepository;
    /// Let a job's lease run out.
    async fn lapse(&self, key: &BatchOperationKey);
    /// Give a job's record a format that no release so far has.
    async fn damage(&self, key: &BatchOperationKey);
    /// Put another job's ID in a job's row.
    async fn misplace(&self, key: &BatchOperationKey, job_id: &str);
    /// Count the parts of one life of a job, whether or not it has a row.
    async fn parts(&self, incarnation: Uuid) -> usize;
}

fn claim_of(row: &StoredBatchOperation) -> LeaseClaim {
    LeaseClaim {
        owner: row.lease.holder.as_ref().unwrap().owner.clone(),
        epoch: row.lease.epoch,
    }
}

async fn create(
    repository: &dyn BatchOperationRepository,
    batch: &NewBatchOperation,
) -> StoredBatchOperation {
    match repository.create_batch_operation(batch).await.unwrap() {
        BatchOperationCreate::Created(row) => row,
        BatchOperationCreate::AlreadyExists => panic!("{:?} exists", batch.key),
    }
}

async fn contract(backend: &dyn Backend) {
    create_contract(backend).await;
    lease_contract(backend).await;
    stop_contract(backend).await;
    incarnation_contract(backend).await;
    size_contract(backend).await;
    longest_id_contract(backend).await;
    misplaced_contract(backend).await;
    range_contract(backend).await;
    unheld_contract(backend).await;
    unreadable_contract(backend).await;
}

fn new_key(job_id: &str) -> BatchOperationKey {
    BatchOperationKey {
        namespace_id: NamespaceId::new(),
        job_id: job_id.into(),
    }
}

async fn create_contract(backend: &dyn Backend) {
    let repository = backend.repository();
    let key = new_key("job");
    assert_eq!(repository.load_batch_operation(&key).await.unwrap(), None);
    assert_eq!(repository.load_batch_request(&key).await.unwrap(), None);
    let new = batch(&key, "a", vec![1; 10]);
    let row = create(repository, &new).await;
    assert_eq!((row.version, row.lease.epoch), (1, 1));
    assert_eq!(claim_of(&row).owner, "a");
    assert_eq!(row.record, new.record);

    // The same job again is the same write, sent twice.
    let again = create(repository, &new).await;
    assert_eq!(again.version(), row.version());
    assert_eq!(again.lease, row.lease);
    let other = batch(&key, "b", vec![2; 10]);
    assert_eq!(
        repository.create_batch_operation(&other).await.unwrap(),
        BatchOperationCreate::AlreadyExists
    );
    let (loaded, request) = repository.load_batch_request(&key).await.unwrap().unwrap();
    assert_eq!(loaded.version(), row.version());
    assert_eq!(request, new.request);
    assert_eq!(repository.load_batch_stop(&key).await.unwrap(), None);
}

async fn lease_contract(backend: &dyn Backend) {
    let repository = backend.repository();
    let key = new_key("job");
    let row = create(repository, &batch(&key, "a", Vec::new())).await;
    let id = row.id();
    let first = claim_of(&row);
    let taken = repository.claim_batch_operation(&id, "b").await.unwrap();
    assert_eq!(taken, RecordWrite::Conflict);

    // Neither a renewal nor a claim moves the version, so a stop that read the
    // record before either still fits.
    let renewed = repository.renew_batch_operation(&id, &first).await.unwrap();
    let renewed = renewed.applied().unwrap();
    assert_eq!(renewed.version, 1);
    assert!(renewed.lease.is_held_by(&first, renewed.store_time));

    let mut done = row.record.clone();
    done.completed += 1000;
    done.cursor.page_token = vec![1];
    let committed = repository
        .commit_batch_operation(&row.version(), &first, &done, LeaseAfterWrite::Keep)
        .await
        .unwrap()
        .applied()
        .unwrap();
    assert_eq!((committed.version, &committed.record), (2, &done));
    assert!(committed.lease.is_held_by(&first, committed.store_time));
    // The page can't be counted twice.
    let repeated = repository
        .commit_batch_operation(&row.version(), &first, &done, LeaseAfterWrite::Keep)
        .await
        .unwrap();
    assert_eq!(repeated, RecordWrite::Conflict);

    backend.lapse(&key).await;
    let late = repository.renew_batch_operation(&id, &first).await.unwrap();
    assert_eq!(late, RecordWrite::Conflict);
    let taken = repository.claim_batch_operation(&id, "b").await.unwrap();
    let taken = taken.applied().unwrap();
    let second = claim_of(&taken);
    assert_eq!((second.owner.as_str(), second.epoch), ("b", 2));
    assert_eq!((taken.version, &taken.record), (2, &done));
    let late = repository
        .commit_batch_operation(&taken.version(), &first, &done, LeaseAfterWrite::Keep)
        .await
        .unwrap();
    assert_eq!(late, RecordWrite::Conflict);

    // A node that restarts takes its own job back, and its earlier process is
    // shut out.
    let restarted = repository.claim_batch_operation(&id, "b").await.unwrap();
    let third = claim_of(&restarted.applied().unwrap());
    assert_eq!(third.epoch, 3);
    let late = repository
        .renew_batch_operation(&id, &second)
        .await
        .unwrap();
    assert_eq!(late, RecordWrite::Conflict);

    // A node that shuts down hands the job over in its last write.
    let released = repository
        .commit_batch_operation(&taken.version(), &third, &done, LeaseAfterWrite::Release)
        .await
        .unwrap()
        .applied()
        .unwrap();
    assert_eq!(released.lease.holder, None);
    let taken = repository.claim_batch_operation(&id, "c").await.unwrap();
    let taken = taken.applied().unwrap();
    assert_eq!(taken.lease.epoch, 4);

    // A finished job has no lease, and nobody can claim it.
    let mut finished = done;
    finished.state = BatchOperationState::Completed;
    finished.close_time = Some(STARTED + Duration::HOUR);
    let last = repository
        .commit_batch_operation(
            &taken.version(),
            &claim_of(&taken),
            &finished,
            LeaseAfterWrite::Keep,
        )
        .await
        .unwrap()
        .applied()
        .unwrap();
    assert_eq!(last.lease.holder, None);
    let taken = repository.claim_batch_operation(&id, "a").await.unwrap();
    assert_eq!(taken, RecordWrite::Conflict);
    let loaded = repository.load_batch_operation(&key).await.unwrap();
    assert_eq!(loaded.unwrap().record, finished);
}

async fn stop_contract(backend: &dyn Backend) {
    let repository = backend.repository();
    let key = new_key("job");
    let row = create(repository, &batch(&key, "a", Vec::new())).await;
    let claim = claim_of(&row);
    let closed = STARTED + Duration::MINUTE;
    // The caller's node doesn't work the job.
    let stopped = repository
        .stop_batch_operation(&row.version(), &stop("enough"), closed)
        .await
        .unwrap()
        .applied()
        .unwrap();
    assert_eq!(stopped.version, 2);
    assert_eq!(stopped.record.state, BatchOperationState::Failed);
    assert_eq!(stopped.record.close_time, Some(closed));
    assert_eq!(stopped.record.completed, row.record.completed);
    assert_eq!(stopped.lease.holder, None);
    let reason = repository.load_batch_stop(&key).await.unwrap();
    assert_eq!(reason, Some(stop("enough")));

    // The working node learns of it from its next write, whichever that is.
    let renewed = repository
        .renew_batch_operation(&row.id(), &claim)
        .await
        .unwrap();
    assert_eq!(renewed, RecordWrite::Conflict);
    for version in [row.version(), stopped.version()] {
        let late = repository
            .commit_batch_operation(&version, &claim, &row.record, LeaseAfterWrite::Keep)
            .await
            .unwrap();
        assert_eq!(late, RecordWrite::Conflict);
        let again = repository
            .stop_batch_operation(&version, &stop("again"), closed)
            .await
            .unwrap();
        assert_eq!(again, RecordWrite::Conflict);
    }
    let reason = repository.load_batch_stop(&key).await.unwrap();
    assert_eq!(reason, Some(stop("enough")));
}

// A job created again under its ID starts at the same version and epoch, and
// the same node may hold it. Only the incarnation tells the two apart.
async fn incarnation_contract(backend: &dyn Backend) {
    let repository = backend.repository();
    let key = new_key("job");
    let old = create(repository, &batch(&key, "a", Vec::new())).await;
    let mut wrong = old.version();
    wrong.version += 1;
    let refused = repository.delete_batch_operation(&wrong).await.unwrap();
    assert_eq!(refused, RecordWrite::Conflict);
    let deleted = repository.delete_batch_operation(&old.version()).await;
    assert_eq!(deleted.unwrap(), RecordWrite::Applied(()));

    let claim = claim_of(&old);
    let keep = LeaseAfterWrite::Keep;
    for expected in [RecordWrite::NotFound, RecordWrite::Conflict] {
        let (version, id) = (old.version(), old.id());
        let commit = repository.commit_batch_operation(&version, &claim, &old.record, keep);
        assert_eq!(commit.await.unwrap(), expected);
        let renew = repository.renew_batch_operation(&id, &claim).await;
        assert_eq!(renew.unwrap(), expected);
        let taken = repository.claim_batch_operation(&id, "a").await;
        assert_eq!(taken.unwrap(), expected);
        let reason = stop("no");
        let stopped = repository.stop_batch_operation(&version, &reason, STARTED);
        assert_eq!(stopped.await.unwrap(), expected);
        let deleted = repository.delete_batch_operation(&version).await.unwrap();
        assert_eq!(deleted.applied(), None);
        if expected == RecordWrite::NotFound {
            let new = create(repository, &batch(&key, "a", Vec::new())).await;
            assert_eq!(new.version, old.version);
            assert_eq!(claim_of(&new), claim);
        }
    }
    let kept = repository
        .load_batch_operation(&key)
        .await
        .unwrap()
        .unwrap();
    assert_eq!((kept.version, kept.lease.epoch), (1, 1));
}

async fn size_contract(backend: &dyn Backend) {
    let repository = backend.repository();
    let overhead = encode_request(&request(vec![0; PART_BYTES / 2]))
        .unwrap()
        .len()
        - PART_BYTES / 2;
    for (length, parts) in [
        (PART_BYTES - overhead, 0),
        (PART_BYTES - overhead + 1, 1),
        (3 << 19, 1),
        (2 * PART_BYTES, 2),
    ] {
        let key = new_key("large");
        let bytes: Vec<u8> = (0..length).map(|at| (at / 1000) as u8).collect();
        let new = batch(&key, "a", bytes);
        let row = create(repository, &new).await;
        let incarnation = row.record.incarnation;
        assert_eq!(backend.parts(incarnation).await, parts, "{length}");
        let loaded = repository.load_batch_request(&key).await.unwrap();
        assert!(loaded.unwrap().1 == new.request, "{length}");

        let long = stop(&"because ".repeat(PART_BYTES / 8));
        let stopped = repository
            .stop_batch_operation(&row.version(), &long, STARTED)
            .await
            .unwrap()
            .applied()
            .unwrap();
        assert_eq!(backend.parts(incarnation).await, parts + 2);
        let reason = repository.load_batch_stop(&key).await.unwrap();
        assert!(reason == Some(long));
        let loaded = repository.load_batch_request(&key).await.unwrap();
        assert!(loaded.unwrap().1 == new.request, "{length}");
        let deleted = repository.delete_batch_operation(&stopped.version()).await;
        assert_eq!(deleted.unwrap(), RecordWrite::Applied(()));
        assert_eq!(backend.parts(incarnation).await, 0);
    }
}

// A job ID has up to 1,000 bytes, which is more than a DSQL key takes.
async fn longest_id_contract(backend: &dyn Backend) {
    let repository = backend.repository();
    for job_id in ["j".repeat(1000), "\u{e9}".repeat(500)] {
        let key = new_key(&job_id);
        let new = batch(&key, "a", vec![7; 2 * PART_BYTES]);
        let row = create(repository, &new).await;
        let incarnation = row.record.incarnation;
        assert_eq!(backend.parts(incarnation).await, 2);
        // All of the ID counts, up to its last character.
        let mut other = key.clone();
        other.job_id.pop();
        other.job_id.push('k');
        create(repository, &batch(&other, "a", Vec::new())).await;
        let loaded = repository.load_batch_request(&key).await.unwrap();
        assert!(loaded.unwrap().1 == new.request);
        assert!(!unheld(backend, 100).await.0.contains(&key));
        backend.lapse(&key).await;
        assert!(unheld(backend, 100).await.0.contains(&key));
        let claimed = repository.claim_batch_operation(&row.id(), "b").await;
        let version = claimed.unwrap().applied().unwrap().version();
        let long = stop(&"r".repeat(PART_BYTES));
        let stopped = repository
            .stop_batch_operation(&version, &long, STARTED)
            .await
            .unwrap()
            .applied()
            .unwrap();
        let reason = repository.load_batch_stop(&key).await.unwrap();
        assert!(reason == Some(long));
        let deleted = repository.delete_batch_operation(&stopped.version()).await;
        assert_eq!(deleted.unwrap(), RecordWrite::Applied(()));
        assert_eq!(backend.parts(incarnation).await, 0);
        let left = repository.delete_namespace_batch_operations(key.namespace_id, 100);
        assert_eq!(left.await.unwrap(), 1);
    }
}

// If two jobs ever had the same digest, the second would find the first one's row. Nothing
// may read, work, stop or delete a job under another one's ID.
async fn misplaced_contract(backend: &dyn Backend) {
    let repository = backend.repository();
    let key = new_key("job");
    let new = batch(&key, "a", Vec::new());
    let row = create(repository, &new).await;
    let (id, version, claim) = (row.id(), row.version(), claim_of(&row));
    backend.misplace(&key, "another").await;
    let commit =
        repository.commit_batch_operation(&version, &claim, &row.record, LeaseAfterWrite::Keep);
    let stop = stop("no");
    let stopped = repository.stop_batch_operation(&version, &stop, STARTED);
    for refused in [
        repository.load_batch_operation(&key).await.map(drop),
        repository.load_batch_request(&key).await.map(drop),
        repository.load_batch_stop(&key).await.map(drop),
        repository.create_batch_operation(&new).await.map(drop),
        repository.claim_batch_operation(&id, "a").await.map(drop),
        repository
            .renew_batch_operation(&id, &claim)
            .await
            .map(drop),
        commit.await.map(drop),
        stopped.await.map(drop),
        repository.delete_batch_operation(&version).await.map(drop),
    ] {
        let error = refused.unwrap_err().to_string();
        assert!(error.contains("belongs to \"another\""), "{error}");
    }
    backend.misplace(&key, "job").await;
    let left = repository.load_batch_operation(&key).await.unwrap();
    assert_eq!(left.map(|left| left.version()), Some(version.clone()));
    let deleted = repository.delete_batch_operation(&version).await;
    assert_eq!(deleted.unwrap(), RecordWrite::Applied(()));
}

/// Where a scan of either store comes to a job.
fn store_order(key: &BatchOperationKey) -> (NamespaceId, String) {
    (key.namespace_id, job_key(&key.job_id))
}

async fn range_contract(backend: &dyn Backend) {
    let repository = backend.repository();
    let mut ids = ["B", "a", "a b", "a/1", "b", "\u{e9}"];
    ids.sort_by_key(|id| job_key(id));
    let mut namespaces = [NamespaceId::new(), NamespaceId::new()];
    namespaces.sort();
    let mut keys = Vec::new();
    for namespace_id in namespaces {
        for job_id in ids {
            keys.push(BatchOperationKey {
                namespace_id,
                job_id: job_id.into(),
            });
        }
    }
    let mut incarnations = Vec::new();
    for key in keys.iter().rev() {
        // One part each, for the deletions below.
        let row = create(repository, &batch(key, "a", vec![0; PART_BYTES])).await;
        incarnations.insert(0, row.record.incarnation);
    }

    let mut listed: Vec<String> = Vec::new();
    loop {
        let after = listed.last().map(String::as_str);
        let page = repository
            .list_batch_operations(namespaces[0], after, 4)
            .await
            .unwrap();
        let last = page.len() < 4;
        listed.extend(page.into_iter().map(|row| row.key.job_id));
        if last {
            break;
        }
    }
    assert_eq!(listed, ids);

    // Other tests may share a live cluster's table, so look for this one's.
    let mut scanned = Vec::new();
    let mut after = None;
    loop {
        let page = repository.scan_batch_operations(after.as_ref(), 5).await;
        let page = page.unwrap();
        assert!(page.jobs.len() <= 5);
        scanned.extend(page.jobs.into_iter().map(|row| row.key));
        after = page.next;
        if after.is_none() {
            break;
        }
    }
    assert!(scanned.is_sorted_by_key(store_order));
    scanned.retain(|key| namespaces.contains(&key.namespace_id));
    assert_eq!(scanned, keys);

    let (gone, kept) = incarnations.split_at(ids.len());
    let mut removed = Vec::new();
    while removed.last() != Some(&0) {
        let count = repository
            .delete_namespace_batch_operations(namespaces[0], 4)
            .await;
        removed.push(count.unwrap());
    }
    assert_eq!(removed, [4, 2, 0]);
    for (key, incarnation) in keys.iter().zip(gone) {
        assert_eq!(repository.load_batch_operation(key).await.unwrap(), None);
        assert_eq!(backend.parts(*incarnation).await, 0);
    }
    for incarnation in kept {
        assert_eq!(backend.parts(*incarnation).await, 1);
    }
    let left = repository.delete_namespace_batch_operations(namespaces[1], 100);
    assert_eq!(left.await.unwrap(), ids.len());
}

/// The jobs that a node finds when it looks for work in pages of `limit`, and those among
/// them that it can't read. Each page lies behind the one before it, so the jobs that have
/// been free the longest come first.
async fn unheld(
    backend: &dyn Backend,
    limit: usize,
) -> (Vec<BatchOperationKey>, Vec<BatchOperationKey>) {
    let (mut found, mut unreadable) = (Vec::new(), Vec::new());
    let mut after = None;
    loop {
        let page = backend
            .repository()
            .scan_unheld_batch_operations(after.as_ref(), limit);
        let page = page.await.unwrap();
        assert!(page.jobs.len() + page.unreadable.len() <= limit);
        found.extend(page.jobs.into_iter().map(|row| row.key));
        unreadable.extend(page.unreadable.into_iter().map(|(key, _)| key));
        if page.next.is_none() {
            return (found, unreadable);
        }
        assert!(page.next > after);
        after = page.next;
    }
}

// Of all jobs, a node that looks for work gets the running ones that nobody holds.
async fn unheld_contract(backend: &dyn Backend) {
    let repository = backend.repository();
    let namespace_id = NamespaceId::new();
    let key = |job_id: &str| BatchOperationKey {
        namespace_id,
        job_id: job_id.into(),
    };
    let mut expected = Vec::new();
    for index in 0..3 {
        create(
            repository,
            &batch(&key(&format!("held-{index}")), "a", Vec::new()),
        )
        .await;

        let released = key(&format!("released-{index}"));
        let row = create(repository, &batch(&released, "a", Vec::new())).await;
        let release = LeaseAfterWrite::Release;
        let written = repository
            .commit_batch_operation(&row.version(), &claim_of(&row), &row.record, release)
            .await;
        written.unwrap().applied().unwrap();

        let lapsed = key(&format!("lapsed-{index}"));
        create(repository, &batch(&lapsed, "a", Vec::new())).await;
        backend.lapse(&lapsed).await;

        let stopped = key(&format!("stopped-{index}"));
        let row = create(repository, &batch(&stopped, "a", Vec::new())).await;
        let written = repository
            .stop_batch_operation(&row.version(), &stop("no"), STARTED)
            .await;
        written.unwrap().applied().unwrap();
        expected.extend([released, lapsed]);
    }
    expected.sort_by_key(store_order);
    for limit in [1, 4, 100] {
        let (mut found, _) = unheld(backend, limit).await;
        // Other tests may share a live cluster's table.
        found.retain(|key| key.namespace_id == namespace_id);
        found.sort_by_key(store_order);
        assert_eq!(found, expected, "{limit}");
    }
    let left = repository.delete_namespace_batch_operations(namespace_id, 100);
    assert_eq!(left.await.unwrap(), 12);
}

// A record this release can't read hides no other job from a node that looks for work,
// not even when it fills a page. A caller who asks for the list has to hear of it. It goes
// with its namespace, and its parts go with it.
async fn unreadable_contract(backend: &dyn Backend) {
    let repository = backend.repository();
    let namespace_id = NamespaceId::new();
    let mut keys = ["a", "b", "c"].map(|job_id| BatchOperationKey {
        namespace_id,
        job_id: job_id.into(),
    });
    keys.sort_by_key(store_order);
    let mut incarnations = Vec::new();
    for key in &keys {
        let row = create(repository, &batch(key, "a", vec![7; 2 * PART_BYTES])).await;
        incarnations.push(row.record.incarnation);
        backend.lapse(key).await;
    }
    backend.damage(&keys[1]).await;
    let (mut found, mut unreadable) = (Vec::new(), Vec::new());
    let mut after = Some(BatchOperationKey {
        namespace_id,
        job_id: String::new(),
    });
    while after
        .as_ref()
        .is_some_and(|after| after.namespace_id == namespace_id)
    {
        let page = repository.scan_batch_operations(after.as_ref(), 1);
        let page = page.await.unwrap();
        found.extend(page.jobs.into_iter().map(|row| row.key));
        unreadable.extend(page.unreadable.into_iter().map(|(key, _)| key));
        after = page.next;
    }
    for (mut found, mut unreadable) in [(found, unreadable), unheld(backend, 1).await] {
        found.retain(|key| key.namespace_id == namespace_id);
        unreadable.retain(|key| key.namespace_id == namespace_id);
        found.sort_by_key(store_order);
        assert_eq!(found, [keys[0].clone(), keys[2].clone()]);
        assert_eq!(unreadable, [keys[1].clone()]);
    }
    let listed = repository.list_batch_operations(namespace_id, None, 10);
    assert!(listed.await.is_err());
    let deleted = repository.delete_namespace_batch_operations(namespace_id, 10);
    assert_eq!(deleted.await.unwrap(), 3);
    let listed = repository.list_batch_operations(namespace_id, None, 10);
    assert_eq!(listed.await.unwrap(), []);
    for incarnation in incarnations {
        assert_eq!(backend.parts(incarnation).await, 0);
    }
}

#[async_trait]
impl Backend for InMemoryStore {
    fn repository(&self) -> &dyn BatchOperationRepository {
        self
    }

    async fn lapse(&self, key: &BatchOperationKey) {
        self.lapse_batch_operation_lease(key).await;
    }

    async fn damage(&self, key: &BatchOperationKey) {
        self.damage_batch_operation(key).await;
    }

    async fn misplace(&self, key: &BatchOperationKey, job_id: &str) {
        self.misplace_batch_operation(key, job_id).await;
    }

    async fn parts(&self, incarnation: Uuid) -> usize {
        self.batch_operation_part_count(incarnation).await
    }
}

#[tokio::test]
async fn memory_batch_operation_contract() {
    contract(&InMemoryStore::default()).await;
}

#[cfg(feature = "dsql")]
mod live {
    //! The contract on an ephemeral DSQL cluster, and writers that race there.

    use sqlx::{Arguments as _, PgPool, Postgres, QueryBuilder, postgres::PgArguments};

    use super::*;
    use crate::dsql::{
        DsqlBatchOperationRepository, DsqlPoolConfig, DsqlStore, MigrationRunner, ReservoirConfig,
        batch_operation::{SELECT_ROW, SELECT_UNHELD, UPDATE_ROW},
        look_plan_tests::{Look, check_looks, keep_costs},
    };

    struct Dsql {
        repository: DsqlBatchOperationRepository,
        pool: PgPool,
    }

    #[async_trait]
    impl Backend for Dsql {
        fn repository(&self) -> &dyn BatchOperationRepository {
            &self.repository
        }

        async fn lapse(&self, key: &BatchOperationKey) {
            sqlx::query(
                "UPDATE tokeira_batch_operation SET lease_expires_at = now()
                 WHERE namespace_id = $1 AND job_key = $2",
            )
            .bind(key.namespace_id.0)
            .bind(job_key(&key.job_id))
            .execute(&self.pool)
            .await
            .unwrap();
        }

        async fn damage(&self, key: &BatchOperationKey) {
            sqlx::query(
                "UPDATE tokeira_batch_operation SET record_data = $3
                 WHERE namespace_id = $1 AND job_key = $2",
            )
            .bind(key.namespace_id.0)
            .bind(job_key(&key.job_id))
            .bind(vec![u8::MAX])
            .execute(&self.pool)
            .await
            .unwrap();
        }

        async fn misplace(&self, key: &BatchOperationKey, job_id: &str) {
            sqlx::query(
                "UPDATE tokeira_batch_operation SET job_id = $3
                 WHERE namespace_id = $1 AND job_key = $2",
            )
            .bind(key.namespace_id.0)
            .bind(job_key(&key.job_id))
            .bind(job_id)
            .execute(&self.pool)
            .await
            .unwrap();
        }

        async fn parts(&self, incarnation: Uuid) -> usize {
            let count: i64 = sqlx::query_scalar(
                "SELECT count(*) FROM tokeira_batch_operation_part WHERE incarnation = $1",
            )
            .bind(incarnation)
            .fetch_one(&self.pool)
            .await
            .unwrap();
            usize::try_from(count).unwrap()
        }
    }

    // Two nodes claim, two callers create and two stop, all at once. DSQL
    // refuses one of each pair with 40001, and the loser must read a verdict
    // out of that and not an error.
    async fn race_contract(backend: &dyn Backend) {
        let repository = backend.repository();
        for _ in 0..10 {
            let key = new_key("raced");
            let (a, b) = (batch(&key, "a", vec![1]), batch(&key, "b", vec![2]));
            let (first, second) = tokio::join!(
                repository.create_batch_operation(&a),
                repository.create_batch_operation(&b)
            );
            let mut created = Vec::new();
            for result in [first.unwrap(), second.unwrap()] {
                if let BatchOperationCreate::Created(row) = result {
                    created.push(row);
                }
            }
            assert_eq!(created.len(), 1);
            backend.lapse(&key).await;
            let id = created[0].id();
            let (first, second) = tokio::join!(
                repository.claim_batch_operation(&id, "c"),
                repository.claim_batch_operation(&id, "d")
            );
            let claimed = [first.unwrap(), second.unwrap()];
            let claimed: Vec<_> = claimed
                .into_iter()
                .filter_map(RecordWrite::applied)
                .collect();
            assert_eq!(claimed.len(), 1);
            assert_eq!(claimed[0].lease.epoch, 2);
            let version = claimed[0].version();
            let (one, two) = (stop("one"), stop("two"));
            let (first, second) = tokio::join!(
                repository.stop_batch_operation(&version, &one, STARTED),
                repository.stop_batch_operation(&version, &two, STARTED)
            );
            let stopped = [first.unwrap(), second.unwrap()];
            let stopped = stopped.into_iter().filter_map(RecordWrite::applied);
            assert_eq!(stopped.count(), 1);
        }
    }

    /// Ways to the rest of an unheld job's row, which the index doesn't have.
    const OTHER_FORMS: [&str; 2] = [
        "SELECT version FROM tokeira_batch_operation
         WHERE state = 'running' AND lease_expires_at <= now()
         ORDER BY lease_expires_at, namespace_id, job_key LIMIT 16",
        "WITH found AS MATERIALIZED (
             SELECT lease_expires_at, namespace_id, job_key FROM tokeira_batch_operation
             WHERE state = 'running' AND lease_expires_at <= now()
             ORDER BY lease_expires_at, namespace_id, job_key LIMIT 16)
         SELECT job.version FROM found
         JOIN tokeira_batch_operation AS job USING (namespace_id, job_key)
         ORDER BY found.lease_expires_at, namespace_id, job_key",
    ];

    // Keeps what DSQL charges for a renewal, for a job with a small request and for one whose
    // request fills its row. The request isn't written, but it is in the same row, and a node
    // renews each job that it works every ten seconds.
    async fn keep_renewal_costs(backend: &Dsql) -> Result<()> {
        let error = anyhow::Error::from_boxed;
        for bytes in [10, PART_BYTES - 1_000] {
            let key = new_key("renewed");
            // Bytes that nothing can compress.
            let request = std::iter::repeat_with(Uuid::new_v4).flat_map(Uuid::into_bytes);
            let new = batch(&key, "a", request.take(bytes).collect());
            let mut row = create(&backend.repository, &new).await;
            let claim = claim_of(&row);
            assert!(row.lease.renew(&claim, row.store_time));
            let columns = BatchOperationColumns::encode(&row)?;
            let by_key = || {
                let mut arguments = PgArguments::default();
                arguments.add(key.namespace_id.0).map_err(error)?;
                arguments.add(job_key(&key.job_id)).map_err(error)?;
                anyhow::Ok(arguments)
            };
            let mut update = by_key()?;
            update.add(columns.version).map_err(error)?;
            update.add(&columns.state).map_err(error)?;
            update.add(&columns.lease_owner).map_err(error)?;
            update.add(columns.lease_epoch).map_err(error)?;
            update.add(columns.lease_expires_at).map_err(error)?;
            update.add(&columns.record_data).map_err(error)?;
            let title = format!("a renewal of a batch whose request has {bytes} bytes");
            let statements = vec![(SELECT_ROW, by_key()?), (UPDATE_ROW, update)];
            keep_costs(&backend.pool, &title, statements).await?;
        }
        Ok(())
    }

    // Among 4,000 finished jobs and 1,000 that nodes hold, the look for work reads only a
    // page of the 1,000 others. The index has none of the finished ones, and the held ones
    // come after the present.
    async fn plan_contract(backend: &Dsql) -> Result<()> {
        const LIMIT: usize = 16;
        const UNHELD: usize = 1_000;
        let namespace_id = NamespaceId::new();
        let now = OffsetDateTime::now_utc();
        let mut held = new_row(&batch(&new_key("planned"), "a", Vec::new()), now);
        let mut unheld = held.clone();
        unheld.lease.release();
        let mut finished = unheld.clone();
        finished.record.state = BatchOperationState::Completed;
        held.lease.holder.as_mut().unwrap().expires_at = now + Duration::hours(1);
        let [held, unheld, finished] =
            [&held, &unheld, &finished].map(|row| BatchOperationColumns::encode(row).unwrap());
        for block in 0..12 {
            let mut insert = QueryBuilder::<Postgres>::new(
                "INSERT INTO tokeira_batch_operation
                 (namespace_id, job_key, job_id, incarnation, version, state, lease_owner,
                  lease_epoch, lease_expires_at, request_data, record_data) ",
            );
            let columns = match block {
                0..8 => &finished,
                8..10 => &held,
                _ => &unheld,
            };
            insert.push_values(0..500, |mut row, index| {
                let job_id = format!("{block:02}-{index}");
                // More than a page of them became free at the same moment.
                let earlier = Duration::minutes(1 + index / 20);
                row.push_bind(namespace_id.0)
                    .push_bind(job_key(&job_id))
                    .push_bind(job_id)
                    .push_bind(Uuid::new_v4())
                    .push_bind(columns.version)
                    .push_bind(&columns.state)
                    .push_bind(&columns.lease_owner)
                    .push_bind(columns.lease_epoch)
                    .push_bind(columns.lease_expires_at.map(|free| {
                        if columns.lease_owner.is_some() {
                            free
                        } else {
                            free - earlier
                        }
                    }))
                    .push_bind(vec![0u8])
                    .push_bind(&columns.record_data);
            });
            insert.build().execute(&backend.pool).await?;
        }
        let repository = backend.repository();
        let page = repository.scan_unheld_batch_operations(None, LIMIT).await?;
        assert_eq!(page.jobs.len(), LIMIT);
        let after = page.next.expect("more than one page");
        let from = |start: OffsetDateTime| {
            let mut arguments = PgArguments::default();
            let error = anyhow::Error::from_boxed;
            arguments.add(start).map_err(error)?;
            arguments.add(i64::try_from(LIMIT)?).map_err(error)?;
            Ok(arguments)
        };
        let first = || from(OffsetDateTime::UNIX_EPOCH);
        let later = || from(after.free_since);
        let pages: [&dyn Fn() -> Result<PgArguments>; 2] = [&first, &later];
        let looks = pages.map(|arguments| Look {
            sql: SELECT_UNHELD,
            arguments,
            index: "idx_batch_operation_running",
            ranges: 1,
            bounds: &["lease_expires_at"],
            limit: LIMIT,
            next: None,
        });
        let analyze = "ANALYZE tokeira_batch_operation";
        check_looks(&backend.pool, analyze, &looks, &OTHER_FORMS).await?;

        let (mut found, _) = super::unheld(backend, LIMIT).await;
        found.retain(|key| key.namespace_id == namespace_id);
        assert_eq!(found.len(), UNHELD);
        for block in 0..12 {
            sqlx::query(
                "DELETE FROM tokeira_batch_operation
                 WHERE namespace_id = $1 AND job_id >= $2 AND job_id < $3",
            )
            .bind(namespace_id.0)
            .bind(format!("{block:02}-"))
            .bind(format!("{block:02}."))
            .execute(&backend.pool)
            .await?;
        }
        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires an ephemeral DSQL cluster selected by TOKEIRA_DSQL_TEST_DATABASE_URL"]
    async fn dsql_batch_operation_contract() -> Result<()> {
        let url = std::env::var("TOKEIRA_DSQL_TEST_DATABASE_URL")?;
        let pool = PgPool::connect(&url).await?;
        MigrationRunner::embedded()
            .apply(&pool, DsqlPoolConfig::default().shard_count)
            .await?;
        let store = DsqlStore::from_database_url_for_tests(
            &url,
            DsqlPoolConfig {
                reservoir: ReservoirConfig {
                    base_lifetime: Duration::minutes(5),
                    guard_window: Duration::seconds(45),
                    scan_interval: Duration::seconds(60),
                },
                ..DsqlPoolConfig::default()
            },
        )
        .await?;
        let backend = Dsql {
            repository: DsqlBatchOperationRepository::new(store.connection_director_arc()),
            pool,
        };
        contract(&backend).await;
        race_contract(&backend).await;
        plan_contract(&backend).await?;
        keep_renewal_costs(&backend).await?;
        backend.pool.close().await;
        store.shutdown().await?;
        Ok(())
    }
}
