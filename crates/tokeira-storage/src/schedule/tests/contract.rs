//! One contract for both backends.

use super::*;
use crate::{
    InMemoryStore, memory::lease_fence_tests::PausedTokioClock, record_lease::RECORD_LEASE,
};

/// A backend, and what a test may do behind its back.
#[async_trait]
trait Backend: Send + Sync {
    fn repository(&self) -> &dyn ScheduleRepository;
    /// Bring a schedule's wake time, and its lease's end if it has one, to this moment.
    async fn lapse(&self, name: &ScheduleName);
    /// Make a schedule's record and its inbox ones that a newer release wrote.
    async fn damage(&self, name: &ScheduleName);
    /// How many parts one life of a schedule has beside its row.
    async fn parts(&self, key: Uuid) -> usize;
}

fn new_name(schedule_id: &str) -> ScheduleName {
    ScheduleName {
        namespace_id: NamespaceId::new(),
        schedule_id: schedule_id.to_owned(),
    }
}

pub(crate) fn new(
    name: &ScheduleName,
    request_id: &str,
    input: usize,
    memo_bytes: usize,
) -> NewSchedule {
    let definition = definition(spec(), input, "");
    let memo = memo(memo_bytes);
    NewSchedule {
        name: name.clone(),
        key: Uuid::new_v4(),
        conflict_token: 1,
        listing: listing(&definition, memo.clone()),
        record: record(definition, memo),
        inbox: ScheduleInbox::new(request_id),
    }
}

/// Create a small schedule that nobody holds.
async fn create(backend: &dyn Backend, name: &ScheduleName) -> StoredSchedule {
    let new = new(name, "create", 10, 10);
    let created = backend.repository().create_schedule(&new, None).await;
    assert!(matches!(created.unwrap(), ScheduleCreate::Created { .. }));
    load(backend, name).await
}

async fn load(backend: &dyn Backend, name: &ScheduleName) -> StoredSchedule {
    match backend.repository().load_schedule(name).await.unwrap() {
        ScheduleLoad::Found(schedule) => *schedule,
        other => panic!("{name:?} is not there: {other:?}"),
    }
}

async fn claim(backend: &dyn Backend, name: &ScheduleName, owner: &str) -> StoredSchedule {
    let claimed = backend.repository().claim_schedule(name, owner).await;
    claimed.unwrap().applied().expect("the lease is free")
}

fn claim_of(schedule: &StoredSchedule) -> LeaseClaim {
    let holder = schedule.head.lease.holder.as_ref();
    LeaseClaim {
        owner: holder.expect("the schedule is held").owner.clone(),
        epoch: schedule.head.lease.epoch,
    }
}

const KEEP: ScheduleHandover = ScheduleHandover::Keep;
const NEVER: ScheduleHandover = ScheduleHandover::Release { wake_at: None };

async fn commit(
    backend: &dyn Backend,
    schedule: &StoredSchedule,
    claim: &LeaseClaim,
    handover: ScheduleHandover,
) -> RecordWrite<ScheduleHead> {
    let repository = backend.repository();
    let committed = repository.commit_schedule(schedule, claim, handover);
    committed.await.unwrap()
}

async fn due(backend: &dyn Backend, owner: &str) -> Vec<FoundSchedule> {
    let look = backend.repository().due_schedules(owner).await;
    look.unwrap().found
}

async fn is_due(backend: &dyn Backend, name: &ScheduleName, owner: &str) -> bool {
    let due = due(backend, owner).await;
    let found = due.iter().filter(|due| due.name == *name).count();
    assert!(found < 2, "{name:?} is due {found} times");
    found == 1
}

async fn contract(backend: &dyn Backend) {
    create_contract(backend).await;
    repeated_create_contract(backend).await;
    request_contract(backend).await;
    waiting_update_contract(backend).await;
    lease_contract(backend).await;
    commit_contract(backend).await;
    life_contract(backend).await;
    deleted_contract(backend).await;
    lost_commit_contract(backend).await;
    value_contract(backend).await;
    due_contract(backend).await;
    asked_contract(backend).await;
    list_contract(backend).await;
    unreadable_contract(backend).await;
    namespace_contract(backend).await;
    longest_id_contract(backend).await;
    largest_contract(backend).await;
    race_contract(backend).await;
}

async fn create_contract(backend: &dyn Backend) {
    let repository = backend.repository();
    let name = new_name("s");
    let missing = repository.load_schedule(&name).await.unwrap();
    assert_eq!(missing, ScheduleLoad::NotFound);
    let first = new(&name, "one", 10, 10);
    let created = repository.create_schedule(&first, None).await.unwrap();
    let ScheduleCreate::Created { head, claim } = created else {
        panic!("nothing had the name");
    };
    assert_eq!((head.key, head.version, claim), (first.key, 1, None));
    assert_eq!(head.lease, RecordLease::default());
    assert_eq!((head.wake_at, head.asked_at), (Some(head.store_time), None));
    let stored = load(backend, &name).await;
    // The store says when that was, and not the node that asked.
    let expected = ScheduleRecord {
        create_time: head.store_time,
        last_processed: head.store_time,
        ..first.record.clone()
    };
    assert_eq!(stored.record, expected);
    assert_eq!(stored.inbox, first.inbox);
    assert_eq!(stored.listing, first.listing);

    // The same create again is the same write, sent twice. Another one is told which request
    // made the schedule, so that a client which repeats that request gets its answer.
    let again = repository.create_schedule(&first, None).await.unwrap();
    assert!(matches!(again, ScheduleCreate::Created { head, .. } if head.key == first.key));
    let mut second = new(&name, "two", 10, 10);
    second.conflict_token = 9;
    let exists = repository.create_schedule(&second, None).await.unwrap();
    let ScheduleCreate::Exists {
        requests,
        conflict_token,
    } = exists
    else {
        panic!("the name is taken");
    };
    assert_eq!(conflict_token, 1);
    assert!(requests.created("one") && !requests.created("two"));
    assert_eq!(load(backend, &name).await.head.key, first.key);

    // A create can take the lease in the same write.
    let name = new_name("s");
    let leased = new(&name, "one", 10, 10);
    let created = repository.create_schedule(&leased, Some("a")).await;
    let ScheduleCreate::Created { head, claim } = created.unwrap() else {
        panic!("nothing had the name");
    };
    let claim = claim.unwrap();
    assert_eq!((claim.owner.as_str(), claim.epoch), ("a", 1));
    assert!(head.lease.is_held_by(&claim, head.store_time));
    assert_eq!(head.wake_at, Some(head.store_time + RECORD_LEASE));
}

// A create is sent again when its answer was lost. By then another node may have the
// schedule, so the answer says whether the caller has the lease, and never only that it
// asked.
async fn repeated_create_contract(backend: &dyn Backend) {
    let repository = backend.repository();
    let name = new_name("s");
    let new = new(&name, "one", 10, 10);
    let send = async |owner: Option<&str>| {
        let created = repository.create_schedule(&new, owner).await.unwrap();
        let ScheduleCreate::Created { head, claim } = created else {
            panic!("it is the same create");
        };
        assert_eq!((head.key, head.version), (new.key, 1));
        (head, claim)
    };
    let renews = async |claim: &LeaseClaim| {
        let renewed = repository.renew_schedule(&name, new.key, claim).await;
        renewed.unwrap().applied().is_some()
    };
    assert_eq!(send(None).await.1, None);
    let (head, taken) = send(Some("a")).await;
    let first = taken.unwrap();
    assert_eq!((first.owner.as_str(), first.epoch), ("a", 1));
    assert_eq!(head.wake_at, Some(head.store_time + RECORD_LEASE));
    assert!(renews(&first).await);
    // Whatever the first answer started on this node, the newer claim shuts it out.
    let second = send(Some("a")).await.1.unwrap();
    assert_eq!(second.epoch, 2);
    assert!(renews(&second).await && !renews(&first).await);

    backend.lapse(&name).await;
    let other = claim_of(&claim(backend, &name, "b").await);
    for owner in [Some("a"), None] {
        let (head, taken) = send(owner).await;
        assert_eq!(taken, None);
        assert!(head.lease.is_held_by(&other, head.store_time));
    }
    assert!(renews(&other).await);

    // A request of another node comes between a create and its repeat. The repeat stops the
    // sign that a request waits, so only a load tells its caller of it.
    let name = new_name("s");
    let new = self::new(&name, "one", 10, 10);
    let created = repository.create_schedule(&new, Some("a")).await;
    assert!(matches!(created.unwrap(), ScheduleCreate::Created { .. }));
    let mut held = load(backend, &name).await;
    held.inbox.accept_trigger(trigger());
    let accepted = repository.accept_schedule_change(&held, None).await;
    let accepted = accepted.unwrap().applied().expect("the trigger");
    assert_eq!((accepted.head.version, accepted.claim), (2, None));
    assert!(accepted.head.asked_at.is_some() && is_due(backend, &name, "a").await);
    let again = repository.create_schedule(&new, Some("a")).await.unwrap();
    let ScheduleCreate::Created { head, claim } = again else {
        panic!("it is the same create");
    };
    assert_eq!((head.version, head.asked_at), (2, None));
    assert_eq!(claim.expect("the lease").epoch, 2);
    assert!(!is_due(backend, &name, "a").await);
    assert_eq!(load(backend, &name).await.inbox, held.inbox);
}

async fn request_contract(backend: &dyn Backend) {
    let repository = backend.repository();
    let name = new_name("s");
    let first = create(backend, &name).await;
    let mut change = first.clone();
    change.inbox.accept_trigger(trigger());
    change.inbox.requests.remember("patch");
    change.head.conflict_token = 2;
    change.listing.paused = true;
    // A request never writes the record, not even by mistake.
    change.record.counts.actions = 99;
    let accepted = repository.accept_schedule_change(&change, None).await;
    let accepted = accepted.unwrap().applied().unwrap();
    assert_eq!((accepted.head.version, accepted.claim), (2, None));
    // It has been due since its creation, and a request doesn't put it behind others.
    let due = first.head.wake_at;
    assert_eq!((accepted.head.wake_at, accepted.head.asked_at), (due, None));
    let stored = load(backend, &name).await;
    assert_eq!(stored.head.conflict_token, 2);
    assert_eq!(stored.inbox, change.inbox);
    assert_eq!(stored.listing, change.listing);
    assert_eq!(stored.record, first.record);

    // The version has moved, so a request that read the one before must read again.
    let late = repository.accept_schedule_change(&change, None).await;
    assert_eq!(late.unwrap(), RecordWrite::Conflict);

    // A free lease is taken in the same write. While anybody holds it, it stays as it is.
    // The holder is asked, and the schedule comes due no sooner for the others.
    let accepted = repository.accept_schedule_change(&stored, Some("a")).await;
    let accepted = accepted.unwrap().applied().unwrap();
    let held = accepted.claim.unwrap();
    assert_eq!((held.owner.as_str(), held.epoch), ("a", 1));
    let end = Some(accepted.head.store_time + RECORD_LEASE);
    assert_eq!((accepted.head.wake_at, accepted.head.asked_at), (end, None));
    let mut asked_at = None;
    for owner in ["a", "b"] {
        let stored = load(backend, &name).await;
        let accepted = repository.accept_schedule_change(&stored, Some(owner));
        let accepted = accepted.await.unwrap().applied().unwrap();
        assert_eq!(accepted.claim, None);
        // The time is that of the request that has waited the longest.
        let first = *asked_at.get_or_insert(accepted.head.store_time);
        assert_eq!(
            (accepted.head.wake_at, accepted.head.asked_at),
            (end, Some(first))
        );
        assert!(
            accepted
                .head
                .lease
                .is_held_by(&held, stored.head.store_time)
        );
    }
    backend.lapse(&name).await;
    let stored = load(backend, &name).await;
    let accepted = repository.accept_schedule_change(&stored, Some("b")).await;
    let accepted = accepted.unwrap().applied().unwrap();
    let claim = accepted.claim.unwrap();
    assert_eq!((claim.owner.as_str(), claim.epoch), ("b", 2));
    assert_eq!(accepted.head.asked_at, None);
}

/// Load a schedule and check that the store has the values its documents name, and no
/// others.
async fn load_exact(backend: &dyn Backend, name: &ScheduleName) -> StoredSchedule {
    let stored = load(backend, name).await;
    let named = all_values(&stored.record, &stored.inbox, &stored.listing);
    let named = named.iter().filter_map(|value| value.outside());
    let named: BTreeMap<_, _> = named.map(|value| (value.id, value.parts)).collect();
    let parts = usize::try_from(named.into_values().sum::<u32>()).unwrap();
    assert_eq!(backend.parts(stored.head.key).await, parts);
    stored
}

// A node that runs no background work accepts updates and never applies one. Each takes the
// place of the one before it, large values and all, or they would pile up until no
// transaction could remove them.
async fn waiting_update_contract(backend: &dyn Backend) {
    let repository = backend.repository();
    let name = new_name("s");
    let large = INLINE_VALUE_BYTES + 1;
    let new = new(&name, "create", large, large);
    let created = repository.create_schedule(&new, None).await;
    assert!(matches!(created.unwrap(), ScheduleCreate::Created { .. }));
    let action = |record: &ScheduleRecord| record.definition.action.get().cloned();
    for number in 1..=20 {
        let mut stored = load(backend, &name).await;
        let definition = definition(spec(), large + number, "");
        // The record is the leaseholder's. A caller that changed its copy of it can't take
        // away what the stored one names.
        stored.record.definition = definition.clone();
        stored.record.memo = memo(1);
        stored.listing.memo = memo(1);
        stored.inbox.accept_replacement(ScheduleReplacement {
            definition,
            search_attributes: None,
        });
        let accepted = repository.accept_schedule_change(&stored, None).await;
        assert!(accepted.unwrap().applied().is_some());
        let stored = load_exact(backend, &name).await;
        assert_eq!(action(&stored.record), action(&new.record));
        assert_eq!(stored.record.memo.get(), new.record.memo.get());
        // The input and the memo of the record, and the input that waits.
        assert_eq!(backend.parts(new.key).await, 3);
    }
}

async fn lease_contract(backend: &dyn Backend) {
    let repository = backend.repository();
    let name = new_name("s");
    let created = create(backend, &name).await;
    let key = created.head.key;
    let claimed = claim(backend, &name, "a").await;
    let first = claim_of(&claimed);
    assert_eq!((claimed.head.version, first.epoch), (1, 1));
    assert_eq!(claimed.record, created.record);
    let end = claimed.head.store_time + RECORD_LEASE;
    assert_eq!(claimed.head.wake_at, Some(end));
    let foreign = repository.claim_schedule(&name, "b").await.unwrap();
    assert_eq!(foreign, RecordWrite::Conflict);

    // A renewal moves the wake time with the lease.
    let renewed = repository.renew_schedule(&name, key, &first).await.unwrap();
    let renewed = renewed.applied().unwrap();
    assert_eq!(renewed.version, 1);
    assert_eq!(renewed.wake_at, Some(renewed.store_time + RECORD_LEASE));
    // It leaves a request where the node will find it, and tells of it as well. No other
    // node finds the schedule.
    let mut change = claimed.clone();
    change.inbox.request_refresh();
    let accepted = repository.accept_schedule_change(&change, None).await;
    let asked_at = accepted.unwrap().applied().unwrap().head.asked_at;
    assert!(asked_at.is_some());
    let renewed = repository.renew_schedule(&name, key, &first).await.unwrap();
    let renewed = renewed.applied().unwrap();
    assert_eq!(renewed.asked_at, asked_at);
    assert_eq!(renewed.wake_at, Some(renewed.store_time + RECORD_LEASE));
    assert!(renewed.lease.is_held_by(&first, renewed.store_time));
    assert!(is_due(backend, &name, "a").await);
    assert!(!is_due(backend, &name, "b").await);

    // A lapsed lease can't be renewed, though nobody else has taken it.
    backend.lapse(&name).await;
    let late = repository.renew_schedule(&name, key, &first).await;
    assert_eq!(late.unwrap(), RecordWrite::Conflict);
    assert!(is_due(backend, &name, "a").await && is_due(backend, &name, "b").await);
    let taken = claim(backend, &name, "b").await;
    // Whoever claims it has read the request.
    assert_eq!(taken.head.asked_at, None);
    assert!(!is_due(backend, &name, "a").await && !is_due(backend, &name, "b").await);
    let second = claim_of(&taken);
    assert_eq!((second.owner.as_str(), second.epoch), ("b", 2));

    // A node that restarts takes its own schedule back, and its earlier process is shut out.
    let third = claim_of(&claim(backend, &name, "b").await);
    assert_eq!(third.epoch, 3);
    let late = repository.renew_schedule(&name, key, &second).await;
    assert_eq!(late.unwrap(), RecordWrite::Conflict);

    // A node that stops gives its lease up, and any other may go on at once. Another life of
    // the schedule and a lease of the past are left alone.
    let other_key = repository.release_schedule(&name, Uuid::new_v4(), &third);
    assert_eq!(other_key.await.unwrap(), RecordWrite::Conflict);
    let late = repository.release_schedule(&name, key, &second).await;
    assert_eq!(late.unwrap(), RecordWrite::Conflict);
    assert!(!is_due(backend, &name, "c").await);
    let before = load(backend, &name).await;
    let released = repository.release_schedule(&name, key, &third).await;
    assert_eq!(released.unwrap(), RecordWrite::Applied(()));
    assert!(is_due(backend, &name, "c").await);
    let after = load(backend, &name).await;
    assert_eq!(after.head.lease.holder, None);
    assert_eq!(after.head.version, before.head.version);
    assert_eq!((after.record, after.inbox), (before.record, before.inbox));
    let again = repository.release_schedule(&name, key, &third).await;
    assert_eq!(again.unwrap(), RecordWrite::Conflict);

    // Two nodes reach for one schedule at once, and one gets it.
    backend.lapse(&name).await;
    let (one, other) = tokio::join!(
        repository.claim_schedule(&name, "c"),
        repository.claim_schedule(&name, "d")
    );
    let won = [one.unwrap(), other.unwrap()].map(|claimed| claimed.applied().is_some());
    assert_ne!(won[0], won[1]);
}

async fn commit_contract(backend: &dyn Backend) {
    let name = new_name("s");
    create(backend, &name).await;
    let mut schedule = claim(backend, &name, "a").await;
    let first = claim_of(&schedule);
    schedule.record.counts.actions = 1;
    schedule.head.conflict_token = 5;
    schedule.listing.future_action_times = vec![CREATED];
    let committed = commit(backend, &schedule, &first, KEEP).await;
    let head = committed.applied().unwrap();
    assert_eq!((head.version, head.conflict_token), (2, 5));
    assert_eq!(head.wake_at, Some(head.store_time + RECORD_LEASE));
    let stored = load(backend, &name).await;
    assert_eq!(stored.record, schedule.record);
    assert_eq!(stored.listing, schedule.listing);
    // The same pass can't be counted twice.
    let again = commit(backend, &schedule, &first, KEEP).await;
    assert_eq!(again, RecordWrite::Conflict);

    // Released with nothing to do, it comes due when a request does.
    let head = commit(backend, &stored, &first, NEVER).await;
    let head = head.applied().unwrap();
    assert_eq!((head.wake_at, &head.lease.holder), (None, &None));
    assert!(!is_due(backend, &name, "a").await);
    // The lease is gone, so nothing more can be committed under it.
    let stored = load(backend, &name).await;
    let late = commit(backend, &stored, &first, KEEP).await;
    assert_eq!(late, RecordWrite::Conflict);

    // Released at a time, it comes due then, or when a request does. With a change left
    // behind, it is due at once.
    let mut schedule = claim(backend, &name, "b").await;
    let second = claim_of(&schedule);
    let wake_at = Some(datetime!(2100-01-01 00:00 UTC));
    let later = ScheduleHandover::Release { wake_at };
    let head = commit(backend, &schedule, &second, later).await;
    assert_eq!(head.applied().unwrap().wake_at, wake_at);
    let stored = load(backend, &name).await;
    let accepted = backend.repository().accept_schedule_change(&stored, None);
    let head = accepted.await.unwrap().applied().expect("the request").head;
    assert_eq!(head.wake_at, Some(head.store_time));
    schedule = claim(backend, &name, "b").await;
    schedule.inbox.accept_trigger(trigger());
    let third = claim_of(&schedule);
    let head = commit(backend, &schedule, &third, later).await;
    let head = head.applied().unwrap();
    assert_eq!(head.wake_at, Some(head.store_time));

    // Another node's claim shuts out the one before it, and so does the end of the lease.
    let held = claim(backend, &name, "c").await;
    let fourth = claim_of(&held);
    let late = commit(backend, &held, &third, KEEP).await;
    assert_eq!(late, RecordWrite::Conflict);
    backend.lapse(&name).await;
    let late = commit(backend, &held, &fourth, KEEP).await;
    assert_eq!(late, RecordWrite::Conflict);
    // So does the same node's next claim, as after a restart.
    let held = claim(backend, &name, "c").await;
    let late = commit(backend, &held, &fourth, KEEP).await;
    assert_eq!(late, RecordWrite::Conflict);
    let fifth = claim_of(&held);
    let head = commit(backend, &held, &fifth, KEEP).await;
    assert!(head.applied().is_some());
}

// Version, epoch and owner are the same for a schedule that is created again under its old
// name. Only its key tells it from the one before.
async fn life_contract(backend: &dyn Backend) {
    let repository = backend.repository();
    let name = new_name("s");
    create(backend, &name).await;
    let before = claim(backend, &name, "a").await;
    let claimed = claim_of(&before);
    let deleted = repository.delete_schedule(&name, None).await;
    assert_eq!(deleted.unwrap(), RecordWrite::Applied(()));
    // Every write finds nothing. What is left is for repeated requests alone.
    let writes = async || {
        let key = before.head.key;
        [
            repository
                .accept_schedule_change(&before, Some("a"))
                .await
                .unwrap()
                .applied()
                .is_some(),
            commit(backend, &before, &claimed, KEEP)
                .await
                .applied()
                .is_some(),
            repository
                .renew_schedule(&name, key, &claimed)
                .await
                .unwrap()
                .applied()
                .is_some(),
            repository
                .delete_schedule(&name, Some(&before.version()))
                .await
                .unwrap()
                .applied()
                .is_some(),
        ]
    };
    assert_eq!(writes().await, [false; 4]);
    let gone = repository.claim_schedule(&name, "a").await.unwrap();
    assert_eq!(gone, RecordWrite::NotFound);
    let gone = commit(backend, &before, &claimed, KEEP).await;
    assert_eq!(gone, RecordWrite::NotFound);

    let again = new(&name, "again", 10, 10);
    let created = repository.create_schedule(&again, Some("a")).await;
    assert!(matches!(created.unwrap(), ScheduleCreate::Created { .. }));
    let after = load(backend, &name).await;
    assert_eq!(after.head.version, before.head.version);
    assert_eq!(claim_of(&after), claimed);
    assert_eq!(writes().await, [false; 4]);
    assert_eq!(load(backend, &name).await.version(), after.version());
}

async fn deleted_contract(backend: &dyn Backend) {
    let repository = backend.repository();
    let name = new_name("s");
    let first = new(&name, "create", 10, 10);
    let created = repository.create_schedule(&first, None).await;
    assert!(matches!(created.unwrap(), ScheduleCreate::Created { .. }));
    let mut schedule = load(backend, &name).await;
    schedule.inbox.accept_trigger(trigger());
    schedule.inbox.requests.remember("patch");
    let accepted = repository.accept_schedule_change(&schedule, None).await;
    assert!(accepted.unwrap().applied().is_some());

    // Retention deletes the version it judged, so a request accepted since keeps it.
    let old = schedule.version();
    let kept = repository.delete_schedule(&name, Some(&old)).await;
    assert_eq!(kept.unwrap(), RecordWrite::Conflict);
    // Someone holds it, which doesn't matter to a caller who deletes it.
    let held = claim(backend, &name, "a").await;
    let held = held.version();
    let deleted = repository.delete_schedule(&name, Some(&held)).await;
    assert_eq!(deleted.unwrap(), RecordWrite::Applied(()));
    let again = repository.delete_schedule(&name, None).await;
    assert_eq!(again.unwrap(), RecordWrite::NotFound);

    // Each request that it accepted is still known.
    let left = repository.load_schedule(&name).await.unwrap();
    let ScheduleLoad::Deleted(requests) = left else {
        panic!("its requests are gone: {left:?}");
    };
    assert!(requests.created("create") && requests.changed("patch"));
    assert!(!requests.changed("another"));
    for repeated in [first, new(&name, "create", 10, 10)] {
        let exists = repository.create_schedule(&repeated, None).await.unwrap();
        assert!(matches!(
            exists,
            ScheduleCreate::Exists { requests, .. } if requests.created("create")
        ));
    }
    assert_eq!(list(backend, &name, None, 10).await, [""; 0]);
    assert!(!is_due(backend, &name, "a").await);

    // Another create takes its place, and then the old request is a second create.
    let second = new(&name, "second", 10, 10);
    let created = repository.create_schedule(&second, None).await;
    assert!(matches!(created.unwrap(), ScheduleCreate::Created { .. }));
    let repeated = new(&name, "create", 10, 10);
    let exists = repository.create_schedule(&repeated, None).await.unwrap();
    assert!(matches!(
        exists,
        ScheduleCreate::Exists { requests, .. } if !requests.created("create")
    ));

    // After ten minutes nothing answers for it, and the next look removes the row.
    let deleted = repository.delete_schedule(&name, None).await;
    assert!(deleted.unwrap().applied().is_some());
    backend.lapse(&name).await;
    let left = repository.load_schedule(&name).await.unwrap();
    assert_eq!(left, ScheduleLoad::NotFound);
    assert!(is_due(backend, &name, "a").await);
    let gone = repository.claim_schedule(&name, "a").await.unwrap();
    assert_eq!(gone, RecordWrite::NotFound);
    assert!(!is_due(backend, &name, "a").await);
    // A create doesn't have to wait for that look.
    let third = create(backend, &name).await;
    let deleted = repository.delete_schedule(&name, None).await;
    assert!(deleted.unwrap().applied().is_some());
    backend.lapse(&name).await;
    let created = create(backend, &name).await;
    assert_ne!(created.head.key, third.head.key);
}

// A node takes two changes while a third arrives, and never hears whether its write was
// made. Each change is applied once, and none is dropped.
async fn lost_commit_contract(backend: &dyn Backend) {
    let repository = backend.repository();
    for made in [false, true] {
        let name = new_name("s");
        create(backend, &name).await;
        for _ in 0..2 {
            let mut stored = load(backend, &name).await;
            stored.inbox.accept_trigger(trigger());
            let accepted = repository.accept_schedule_change(&stored, None).await;
            assert!(accepted.unwrap().applied().is_some());
        }
        let mut pass = claim(backend, &name, "a").await;
        let claimed = claim_of(&pass);
        let apply = |pass: &mut StoredSchedule| {
            pass.record.counts.actions += pass.inbox.triggers().count() as i64;
            pass.record.applied = pass.inbox.applied();
            pass.inbox.remove_applied(&pass.record.applied);
        };
        apply(&mut pass);
        if made {
            let committed = commit(backend, &pass, &claimed, KEEP).await;
            assert!(committed.applied().is_some());
        }
        let mut third = load(backend, &name).await;
        third.inbox.accept_trigger(trigger());
        let accepted = repository.accept_schedule_change(&third, None).await;
        assert!(accepted.unwrap().applied().is_some());

        let again = commit(backend, &pass, &claimed, KEEP).await;
        assert_eq!(again, RecordWrite::Conflict);
        let stored = load(backend, &name).await;
        assert_eq!(claim_of(&stored), claimed);
        (pass.head, pass.inbox) = (stored.head, stored.inbox);
        pass.inbox.remove_applied(&pass.record.applied);
        assert_eq!(pass.inbox.triggers().count(), 1);
        let committed = commit(backend, &pass, &claimed, KEEP).await;
        pass.head = committed.applied().unwrap();
        apply(&mut pass);
        let committed = commit(backend, &pass, &claimed, NEVER).await;
        assert_eq!(committed.applied().unwrap().wake_at, None);
        assert_eq!(load(backend, &name).await.record.counts.actions, 3);
    }
}

async fn value_contract(backend: &dyn Backend) {
    let repository = backend.repository();
    let name = new_name("s");
    // A definition of 2 MiB takes three parts, and the memo is stored once for the record
    // and the list.
    let new = new(&name, "create", REQUEST_BYTES, INLINE_VALUE_BYTES + 1);
    let created = repository.create_schedule(&new, Some("a")).await;
    assert!(matches!(created.unwrap(), ScheduleCreate::Created { .. }));
    let key = new.key;
    assert_eq!(backend.parts(key).await, 4);
    let mut schedule = load(backend, &name).await;
    let claimed = claim_of(&schedule);
    let action = |record: &ScheduleRecord| record.definition.action.get().cloned();
    assert_eq!(action(&schedule.record), action(&new.record));
    assert_eq!(schedule.record.memo.get(), schedule.listing.memo.get());

    // A pending update adds its values. The commit that applies it removes the old ones.
    let mut next = definition(spec(), PART_BYTES, "");
    next.described = described(INLINE_VALUE_BYTES);
    schedule.inbox.accept_replacement(ScheduleReplacement {
        definition: next.clone(),
        search_attributes: None,
    });
    let accepted = repository.accept_schedule_change(&schedule, None).await;
    schedule.head = accepted.unwrap().applied().unwrap().head;
    assert_eq!(backend.parts(key).await, 7);
    let mut stored = load(backend, &name).await;
    let pending = stored.inbox.replacement().unwrap().definition.clone();
    assert_eq!(pending.action.get(), next.action.get());
    let expected = vec![9; INLINE_VALUE_BYTES];
    let check_described = |definition: &ScheduleDefinition| {
        let described = definition.described.as_ref();
        assert_eq!(described.unwrap().get().unwrap()[..], expected);
    };
    check_described(&pending);
    stored.record.definition = pending;
    stored.record.applied = stored.inbox.applied();
    stored.inbox.remove_applied(&stored.record.applied);
    let committed = commit(backend, &stored, &claimed, KEEP).await;
    stored.head = committed.applied().unwrap();
    assert_eq!(backend.parts(key).await, 4);

    // A commit that changes no value writes none and needs none at hand.
    let listed = repository
        .list_schedules(name.namespace_id, None, 1)
        .await
        .unwrap();
    let unread = listed[0].listing.memo.clone();
    assert_eq!(unread.get(), None);
    stored.listing.memo = unread;
    stored.record.counts.actions += 1;
    let committed = commit(backend, &stored, &claimed, KEEP).await;
    assert!(committed.applied().is_some());
    assert_eq!(backend.parts(key).await, 4);
    let read = load(backend, &name).await;
    assert_eq!(read.listing.memo.get(), new.listing.memo.get());
    check_described(&read.record.definition);

    let deleted = repository.delete_schedule(&name, None).await;
    assert!(deleted.unwrap().applied().is_some());
    assert_eq!(backend.parts(key).await, 0);
}

/// Take every schedule that is due and leave it with nothing to do.
async fn settle(backend: &dyn Backend) {
    loop {
        let due = due(backend, "a").await;
        if due.is_empty() {
            return;
        }
        for due in due {
            let claimed = backend.repository().claim_schedule(&due.name, "a").await;
            if let Some(mut schedule) = claimed.unwrap().applied() {
                schedule.inbox = ScheduleInbox::new("");
                let committed = commit(backend, &schedule, &claim_of(&schedule), NEVER).await;
                assert!(committed.applied().is_some());
            }
        }
    }
}

async fn due_contract(backend: &dyn Backend) {
    settle(backend).await;
    let name = new_name("s");
    create(backend, &name).await;
    assert!(is_due(backend, &name, "a").await && is_due(backend, &name, "b").await);
    // A lease is time to come. Once it ends, any node may take the schedule.
    let held = claim(backend, &name, "a").await;
    assert!(!is_due(backend, &name, "a").await && !is_due(backend, &name, "b").await);
    backend.lapse(&name).await;
    assert!(is_due(backend, &name, "a").await && is_due(backend, &name, "b").await);
    let held = claim(backend, &held.name, "a").await;
    let wake_at = Some(held.head.store_time + Duration::HOUR);
    let later = ScheduleHandover::Release { wake_at };
    let released = commit(backend, &held, &claim_of(&held), later).await;
    assert!(released.applied().is_some());
    assert!(!is_due(backend, &name, "a").await);

    // An hour is too far away to be told. On a cluster, a lease that an earlier part of the
    // contract left can lapse before, and below before this one is due. The store's clock says
    // how long that is, and not the clock of this process.
    let look = backend.repository().due_schedules("a").await.unwrap();
    assert!(look.next_in.is_none_or(|next| next <= Duration::minutes(2)));
    let held = claim(backend, &name, "a").await;
    let wake_at = Some(held.head.store_time + Duration::seconds(20));
    let soon = ScheduleHandover::Release { wake_at };
    let released = commit(backend, &held, &claim_of(&held), soon).await;
    assert!(released.applied().is_some());
    let look = backend.repository().due_schedules("a").await.unwrap();
    let next_in = look.next_in.expect("one is due later");
    assert!(!next_in.is_zero() && next_in <= Duration::seconds(20));

    // Of many in one bucket, a look finds the longest due, and never more than its share.
    let namespace_id = NamespaceId::new();
    let name = |number: usize| ScheduleName {
        namespace_id,
        schedule_id: number.to_string(),
    };
    let bucket = wake_bucket(&name(0));
    let one_bucket = (0..).map(name).filter(|name| wake_bucket(name) == bucket);
    let names: Vec<_> = one_bucket.take(SCHEDULE_DUE_PER_BUCKET + 1).collect();
    for name in &names {
        create(backend, name).await;
    }
    let found = due(backend, "a").await.into_iter().map(|due| due.name);
    let found: Vec<_> = found.filter(|name| wake_bucket(name) == bucket).collect();
    assert_eq!(found.len(), SCHEDULE_DUE_PER_BUCKET);
    // On a cluster, a lease that an earlier part of the contract left can lapse now.
    let own = found
        .into_iter()
        .filter(|name| name.namespace_id == namespace_id);
    assert!(names.starts_with(&own.collect::<Vec<_>>()));
    let repository = backend.repository();

    // A node finds the requests on its own schedules until it commits. As many of them as a
    // look finds in a bucket hide nothing that is due there, from it or from another node.
    let (behind, own) = names.split_last().expect("there are more than one");
    for name in own {
        let mut held = claim(backend, name, "a").await;
        held.inbox.accept_trigger(trigger());
        let accepted = repository.accept_schedule_change(&held, None).await;
        assert!(accepted.unwrap().applied().is_some());
    }
    let mut last = load(backend, behind).await;
    last.inbox.accept_trigger(trigger());
    let accepted = repository.accept_schedule_change(&last, None).await;
    assert!(accepted.unwrap().applied().is_some());
    for (owner, finds_own) in [("a", true), ("b", false)] {
        let due: BTreeMap<_, _> = (due(backend, owner).await.into_iter())
            .map(|due| (due.name, due.due_since))
            .collect();
        assert_eq!(due.get(behind), Some(&last.head.wake_at), "{owner}");
        for name in own {
            let found = finds_own.then_some(&None);
            assert_eq!(due.get(name), found, "{owner}, {name:?}");
        }
    }
    let held = load(backend, &own[0]).await;
    let committed = commit(backend, &held, &claim_of(&held), KEEP).await;
    assert_eq!(committed.applied().unwrap().asked_at, None);
    assert!(!is_due(backend, &own[0], "a").await);
    // Its lease ends before it has read the request. It then finds the schedule once and not
    // twice, and so do the others.
    backend.lapse(&own[1]).await;
    assert!(is_due(backend, &own[1], "a").await && is_due(backend, &own[1], "b").await);
    let removed = repository.delete_namespace_schedules(namespace_id, 100);
    assert_eq!(removed.await.unwrap(), names.len());
}

// Of many requests on a node's own schedules, a look finds those that wait the longest.
async fn asked_contract(backend: &dyn Backend) {
    let repository = backend.repository();
    let namespace_id = NamespaceId::new();
    let names: Vec<_> = (0..=SCHEDULE_ASKED_LIMIT)
        .map(|number| ScheduleName {
            namespace_id,
            schedule_id: format!("{number:03}"),
        })
        .collect();
    // No other part of the contract, and no other run of it, uses this node.
    let owner = Uuid::new_v4().to_string();
    for name in &names {
        let new = new(name, "create", 10, 10);
        let created = repository.create_schedule(&new, Some(&owner)).await;
        assert!(matches!(created.unwrap(), ScheduleCreate::Created { .. }));
        assert!(!is_due(backend, name, &owner).await);
        let mut held = load(backend, name).await;
        held.inbox.accept_trigger(trigger());
        let accepted = repository.accept_schedule_change(&held, None).await;
        assert!(accepted.unwrap().applied().is_some());
    }
    let asked = async || {
        let due = due(backend, &owner).await.into_iter();
        let own = due.filter(|due| due.name.namespace_id == namespace_id);
        own.map(|due| due.name).collect::<Vec<_>>()
    };
    let (last, first) = names.split_last().expect("there are more than one");
    assert_eq!(asked().await, first);
    let taken = claim(backend, &first[0], &owner).await;
    assert_eq!(taken.head.asked_at, None);
    assert_eq!(asked().await.last(), Some(last));

    // Another node with the same number is not asked.
    let mut numbers = BTreeMap::new();
    let (one, other) = loop {
        let node = Uuid::new_v4().to_string();
        if let Some(other) = numbers.insert(node_number(&node), node.clone()) {
            break (node, other);
        }
    };
    backend.lapse(last).await;
    let held = claim(backend, last, &one).await;
    let accepted = repository.accept_schedule_change(&held, None).await;
    assert!(accepted.unwrap().applied().is_some());
    assert!(is_due(backend, last, &one).await && !is_due(backend, last, &other).await);
    let removed = repository.delete_namespace_schedules(namespace_id, 100);
    assert_eq!(removed.await.unwrap(), names.len());
}

// A node dies while it holds a schedule. Nobody writes the row after that, and yet it comes
// due for the others when the lease ends, with the request that the node never read.
async fn dead_node_contract(backend: &dyn Backend) {
    let repository = backend.repository();
    let name = new_name("s");
    let new = new(&name, "create", 10, 10);
    let created = repository.create_schedule(&new, Some("dead")).await;
    assert!(matches!(created.unwrap(), ScheduleCreate::Created { .. }));
    let mut held = load(backend, &name).await;
    held.inbox.accept_trigger(trigger());
    let accepted = repository.accept_schedule_change(&held, None).await;
    let last = accepted.unwrap().applied().unwrap().head;
    let end = held.head.lease.holder.unwrap().expires_at;
    assert_eq!(last.wake_at, Some(end));

    // As often as a node looks.
    let mut looks = tokio::time::interval(std::time::Duration::from_secs(1));
    let found_at = loop {
        looks.tick().await;
        let due = is_due(backend, &name, "b").await;
        let head = load(backend, &name).await.head;
        let written = ScheduleHead {
            store_time: last.store_time,
            ..head.clone()
        };
        assert_eq!(written, last);
        if due {
            break head.store_time;
        }
        assert!(head.store_time < end + Duration::seconds(2));
    };
    assert!(found_at >= end);
    let taken = claim(backend, &name, "b").await;
    assert_eq!(claim_of(&taken).epoch, 2);
    assert_eq!(taken.inbox, held.inbox);
}

async fn list(
    backend: &dyn Backend,
    name: &ScheduleName,
    after: Option<&str>,
    limit: usize,
) -> Vec<String> {
    let repository = backend.repository();
    let listed = repository.list_schedules(name.namespace_id, after, limit);
    let listed = listed.await.unwrap().into_iter();
    listed.map(|listed| listed.schedule_id).collect()
}

async fn list_contract(backend: &dyn Backend) {
    let repository = backend.repository();
    let name = new_name("");
    let schedule = |schedule_id: &str| ScheduleName {
        schedule_id: schedule_id.to_owned(),
        ..name.clone()
    };
    for schedule_id in ["b", "a", "d", "c"] {
        create(backend, &schedule(schedule_id)).await;
    }
    create(backend, &new_name("z")).await;
    let deleted = repository.delete_schedule(&schedule("c"), None).await;
    assert!(deleted.unwrap().applied().is_some());
    assert_eq!(list(backend, &name, None, 10).await, ["a", "b", "d"]);
    assert_eq!(list(backend, &name, None, 2).await, ["a", "b"]);
    assert_eq!(list(backend, &name, Some("b"), 2).await, ["d"]);
    // The token of the last page can name a schedule that has gone since.
    assert_eq!(list(backend, &name, Some("c"), 2).await, ["d"]);

    let large = new(&schedule("e"), "create", 10, INLINE_VALUE_BYTES + 1);
    let created = repository.create_schedule(&large, None).await;
    assert!(matches!(created.unwrap(), ScheduleCreate::Created { .. }));
    let listed = repository
        .list_schedules(name.namespace_id, Some("d"), 1)
        .await
        .unwrap();
    assert_eq!(listed[0].listing, large.listing);
    assert_eq!(listed[0].listing.memo.get(), None);
    assert!(listed[0].listing.outside_bytes() > INLINE_VALUE_BYTES as u64);
    assert!(listed[0].bytes > listed[0].listing.outside_bytes());
    let ids = ["e", "c", "a", "none"].map(str::to_owned);
    let loaded = repository.load_listed_schedules(name.namespace_id, &ids);
    let loaded = loaded.await.unwrap();
    let found: Vec<_> = loaded.iter().map(|row| row.schedule_id.as_str()).collect();
    assert_eq!(found, ["a", "e"]);
    assert_eq!(loaded[1].listing.memo.get(), large.listing.memo.get());

    for number in 0..SCHEDULE_LIST_LIMIT {
        create(backend, &schedule(&format!("m{number}"))).await;
    }
    let most = list(backend, &name, None, 1000).await;
    assert_eq!(most.len(), SCHEDULE_LIST_LIMIT);
    let removed = repository.delete_namespace_schedules(name.namespace_id, 100);
    assert_eq!(removed.await.unwrap(), SCHEDULE_LIST_LIMIT + 5);
}

// A node that can't read a schedule leaves it to one that can, and says why.
async fn unreadable_contract(backend: &dyn Backend) {
    let repository = backend.repository();
    let name = new_name("s");
    create(backend, &name).await;
    backend.damage(&name).await;
    let newer = |error: anyhow::Error| {
        assert!(error.is::<UnreadableSchedule>(), "{error:#}");
        error.is::<NewerLayoutError>()
    };
    assert!(newer(repository.load_schedule(&name).await.unwrap_err()));
    let claimed = repository.claim_schedule(&name, "a").await;
    assert!(newer(claimed.unwrap_err()));
    // The claim wasn't made. For a while the schedule is in nobody's way, and then a node
    // that can read it finds it free.
    assert!(!is_due(backend, &name, "a").await && !is_due(backend, &name, "b").await);
    backend.lapse(&name).await;
    assert!(is_due(backend, &name, "a").await && is_due(backend, &name, "b").await);
    // Its caller can still be rid of it. The requests it had accepted can't be read either,
    // so they are forgotten.
    let deleted = repository.delete_schedule(&name, None).await;
    assert!(deleted.unwrap().applied().is_some());
    let left = repository.load_schedule(&name).await.unwrap();
    assert_eq!(left, ScheduleLoad::Deleted(AcceptedRequests::default()));
    create(backend, &name).await;
    let deleted = repository.delete_schedule(&name, None).await;
    assert!(deleted.unwrap().applied().is_some());

    // As many of them as a look finds in a bucket hide what is due behind them only until
    // they have been tried.
    settle(backend).await;
    let bucket = wake_bucket(&name);
    let one_bucket = (0..).map(|number| ScheduleName {
        namespace_id: name.namespace_id,
        schedule_id: number.to_string(),
    });
    let one_bucket = one_bucket.filter(|name| wake_bucket(name) == bucket);
    let mut names: Vec<_> = one_bucket.take(SCHEDULE_DUE_PER_BUCKET + 1).collect();
    let behind = names.pop().expect("there are more than one");
    for name in &names {
        create(backend, name).await;
        backend.damage(name).await;
    }
    create(backend, &behind).await;
    assert!(!is_due(backend, &behind, "a").await);
    for name in &names {
        let claimed = repository.claim_schedule(name, "a").await;
        assert!(newer(claimed.unwrap_err()));
    }
    let due = due(backend, "a").await.into_iter();
    let due: Vec<_> = due.map(|due| due.name).collect();
    assert!(due.contains(&behind));
    assert!(!due.iter().any(|name| names.contains(name)));
    let removed = repository.delete_namespace_schedules(name.namespace_id, 100);
    assert_eq!(removed.await.unwrap(), names.len() + 2);
}

async fn namespace_contract(backend: &dyn Backend) {
    let repository = backend.repository();
    let name = new_name("a");
    let large = new(&name, "create", INLINE_VALUE_BYTES + 1, 10);
    let created = repository.create_schedule(&large, Some("a")).await;
    assert!(matches!(created.unwrap(), ScheduleCreate::Created { .. }));
    for schedule_id in ["b", "c"] {
        let schedule_id = schedule_id.to_owned();
        create(
            backend,
            &ScheduleName {
                schedule_id,
                ..name.clone()
            },
        )
        .await;
    }
    let deleted = repository.delete_schedule(&name, None).await;
    assert!(deleted.unwrap().applied().is_some());
    let other = new_name("a");
    create(backend, &other).await;
    // What is left of a deleted schedule goes too.
    for expected in [2, 1, 0] {
        let removed = repository.delete_namespace_schedules(name.namespace_id, 2);
        assert_eq!(removed.await.unwrap(), expected);
    }
    let gone = repository.load_schedule(&name).await.unwrap();
    assert_eq!(gone, ScheduleLoad::NotFound);
    assert_eq!(backend.parts(large.key).await, 0);
    load(backend, &other).await;
}

// The longest schedule ID a caller can choose is 977 bytes: v1.32.0 puts 23 before it, and
// the two together may have 1,000 (`scheduler.WorkflowIDPrefix`,
// `service/worker/scheduler/workflow.go @ v1.32.0`). It must fit the table's key and both
// indexes, and so must the values.
async fn longest_id_contract(backend: &dyn Backend) {
    let name = new_name(&"i".repeat(977));
    let new = new(&name, "create", INLINE_VALUE_BYTES + 1, 10);
    let created = backend.repository().create_schedule(&new, None).await;
    assert!(matches!(created.unwrap(), ScheduleCreate::Created { .. }));
    assert!(is_due(backend, &name, "a").await);
    let mut claimed = claim(backend, &name, "a").await;
    let accepted = backend
        .repository()
        .accept_schedule_change(&claimed, None)
        .await;
    claimed.head = accepted.unwrap().applied().unwrap().head;
    assert!(is_due(backend, &name, "a").await);
    let committed = commit(backend, &claimed, &claim_of(&claimed), NEVER).await;
    assert!(committed.applied().is_some());
    assert_eq!(list(backend, &name, None, 1).await, [name.schedule_id]);
}

// The largest schedule that the request limits allow is created, updated, committed and
// deleted whole. Each takes one transaction, and two of them write over 6 MiB of values.
async fn largest_contract(backend: &dyn Backend) {
    let repository = backend.repository();
    let name = new_name("s");
    let new = largest_schedule(name.clone(), largest_definition(0, Rest::Notes));
    let created = repository.create_schedule(&new, Some("a")).await;
    assert!(matches!(created.unwrap(), ScheduleCreate::Created { .. }));
    let mut schedule = load_exact(backend, &name).await;
    assert_eq!(schedule.inbox, new.inbox);
    let claimed = claim_of(&schedule);
    for rest in [Rest::Notes, Rest::Described, Rest::Spec] {
        schedule.inbox.accept_replacement(ScheduleReplacement {
            definition: largest_definition(1, rest),
            search_attributes: None,
        });
        let accepted = repository.accept_schedule_change(&schedule, None).await;
        schedule.head = accepted.unwrap().applied().unwrap().head;
    }
    apply_largest_update(&mut schedule);
    let committed = commit(backend, &schedule, &claimed, KEEP).await;
    assert!(committed.applied().is_some());
    let stored = load_exact(backend, &name).await;
    assert_eq!(stored.record, schedule.record);
    let deleted = repository.delete_schedule(&name, None).await;
    assert!(deleted.unwrap().applied().is_some());
    assert_eq!(backend.parts(new.key).await, 0);
}

// Two writers reach for one row at once. DSQL refuses one of them with 40001, and what that
// one answers must be a verdict on the row as the other left it, and never an error. Every
// other round has large values, which the two add and remove beside the row.
async fn race_contract(backend: &dyn Backend) {
    let repository = backend.repository();
    for round in 0..10 {
        let bytes = [10, INLINE_VALUE_BYTES + 1][round % 2];
        let name = new_name("raced");
        let (a, b) = (new(&name, "a", bytes, 10), new(&name, "b", bytes, 10));
        let (one, other) = tokio::join!(
            repository.create_schedule(&a, None),
            repository.create_schedule(&b, None)
        );
        let created = [one.unwrap(), other.unwrap()]
            .map(|created| matches!(created, ScheduleCreate::Created { .. }));
        assert_ne!(created[0], created[1]);
        let lost = if created[0] { b.key } else { a.key };
        assert_eq!(backend.parts(lost).await, 0);

        let (one, other) = tokio::join!(
            repository.claim_schedule(&name, "c"),
            repository.claim_schedule(&name, "d")
        );
        let claimed = [one.unwrap(), other.unwrap()].map(RecordWrite::applied);
        assert_eq!(claimed.iter().flatten().count(), 1);
        let mut held = claimed.into_iter().flatten().next().unwrap();
        let claimed = claim_of(&held);

        // Neither a renewal nor a request changes what the other expects. The node finds the
        // schedule afterwards, or it would never see the request.
        held.inbox.accept_trigger(trigger());
        let (accepted, renewed) = tokio::join!(
            repository.accept_schedule_change(&held, None),
            repository.renew_schedule(&name, held.head.key, &claimed)
        );
        assert!(accepted.unwrap().applied().is_some());
        assert!(renewed.unwrap().applied().is_some());
        assert!(is_due(backend, &name, &claimed.owner).await);

        // An update stores its input while the commit stores a result.
        let mut held = load_exact(backend, &name).await;
        let mut change = held.clone();
        change.inbox.accept_replacement(ScheduleReplacement {
            definition: definition(spec(), bytes + 1, ""),
            search_attributes: None,
        });
        let result = |bytes| Some(LargeValue::new(Payloads(vec![payload(bytes)])));
        held.record.last_completion_result = result(bytes + 2);
        let (accepted, committed) = tokio::join!(
            repository.accept_schedule_change(&change, None),
            repository.commit_schedule(&held, &claimed, KEEP)
        );
        let accepted = accepted.unwrap().applied().is_some();
        assert_ne!(accepted, committed.unwrap().applied().is_some());

        // A commit may come before the deletion, but nothing of it is left after.
        let mut held = load_exact(backend, &name).await;
        assert_eq!(held.inbox.replacement().is_some(), accepted);
        held.record.last_completion_result = result(bytes + 3);
        let (deleted, committed) = tokio::join!(
            repository.delete_schedule(&name, None),
            repository.commit_schedule(&held, &claimed, KEEP)
        );
        assert_eq!(deleted.unwrap(), RecordWrite::Applied(()));
        assert_ne!(committed.unwrap(), RecordWrite::Conflict);
        let left = repository.load_schedule(&name).await.unwrap();
        assert!(matches!(left, ScheduleLoad::Deleted(_)));
        assert_eq!(backend.parts(held.head.key).await, 0);

        // A look removes what is left of it while its name is taken again.
        backend.lapse(&name).await;
        let again = new(&name, "again", bytes, 10);
        let (claimed, created) = tokio::join!(
            repository.claim_schedule(&name, "c"),
            repository.create_schedule(&again, None)
        );
        assert!(matches!(created.unwrap(), ScheduleCreate::Created { .. }));
        let claimed = claimed.unwrap().applied();
        assert!(claimed.is_none_or(|claimed| claimed.head.key == again.key));
        assert_eq!(load_exact(backend, &name).await.head.key, again.key);
    }
}

#[async_trait]
impl Backend for InMemoryStore {
    fn repository(&self) -> &dyn ScheduleRepository {
        self
    }

    async fn lapse(&self, name: &ScheduleName) {
        self.lapse_schedule(name).await;
    }

    async fn damage(&self, name: &ScheduleName) {
        self.damage_schedule(name).await;
    }

    async fn parts(&self, key: Uuid) -> usize {
        self.schedule_part_count(key).await
    }
}

#[tokio::test]
async fn memory_schedule_contract() {
    contract(&InMemoryStore::default()).await;
}

#[tokio::test(start_paused = true)]
async fn a_schedule_comes_due_by_itself_when_its_node_dies() {
    let clock = std::sync::Arc::new(PausedTokioClock::new());
    dead_node_contract(&InMemoryStore::default().with_clock(clock)).await;
}

// However many are due, one look finds at most sixteen of each bucket, each once, and the
// next look finds others once those are taken.
#[tokio::test]
async fn a_look_among_many_due_schedules_is_bounded() {
    let store = InMemoryStore::default();
    let namespace_id = NamespaceId::new();
    let template = new(&new_name(""), "create", 0, 0);
    for number in 0..10_000 {
        let schedule = NewSchedule {
            name: ScheduleName {
                namespace_id,
                schedule_id: number.to_string(),
            },
            key: Uuid::from_u128(number),
            ..template.clone()
        };
        store.create_schedule(&schedule, None).await.unwrap();
    }
    let most = SCHEDULE_DUE_PER_BUCKET * usize::from(SCHEDULE_WAKE_BUCKETS.unsigned_abs());
    let mut taken = BTreeSet::new();
    for _ in 0..3 {
        let due = due(&store, "a").await;
        assert_eq!(due.len(), most);
        for due in due {
            let claimed = store.claim_schedule(&due.name, "a").await.unwrap();
            assert!(claimed.applied().is_some());
            assert!(taken.insert(due.name));
        }
    }
}

// Of the times to come, the nearest counts, in whatever bucket it is and however many
// schedules are due before it.
#[tokio::test(start_paused = true)]
async fn a_look_says_how_long_it_is_until_the_next_schedule_is_due() {
    let clock = std::sync::Arc::new(PausedTokioClock::new());
    let store = InMemoryStore::default().with_clock(clock);
    let next_in = async || {
        let look = store.due_schedules("a").await.unwrap();
        look.next_in.map(|wait| Duration::try_from(wait).unwrap())
    };
    assert_eq!(next_in().await, None);

    let namespace_id = NamespaceId::new();
    let mut buckets = BTreeMap::<_, Vec<_>>::new();
    for number in 0..600 {
        let name = ScheduleName {
            namespace_id,
            schedule_id: number.to_string(),
        };
        create(&store, &name).await;
        buckets.entry(wake_bucket(&name)).or_default().push(name);
    }
    let due_now = |names: &Vec<_>| names.len() > SCHEDULE_DUE_PER_BUCKET + 1;
    assert!(buckets.len() == 16 && buckets.values().all(due_now));
    assert_eq!(next_in().await, None);

    // The time of a schedule that is held is the end of its lease.
    let held = claim(&store, &buckets[&0][0], "a").await;
    assert_eq!(next_in().await, Some(RECORD_LEASE));
    tokio::time::advance(std::time::Duration::from_secs(10)).await;
    assert_eq!(next_in().await, Some(RECORD_LEASE - Duration::seconds(10)));
    let released = commit(&store, &held, &claim_of(&held), NEVER).await;
    assert!(released.applied().is_some());
    assert_eq!(next_in().await, None);

    // It is told from two minutes before. A microsecond is the smallest step that a store keeps.
    let ahead = Duration::minutes(2);
    let mut wait = ahead + Duration::microseconds(8);
    for names in buckets.values() {
        let held = claim(&store, &names[1], "a").await;
        let wake_at = Some(held.head.store_time + wait);
        let later = ScheduleHandover::Release { wake_at };
        let released = commit(&store, &held, &claim_of(&held), later).await;
        assert!(released.applied().is_some());
        assert_eq!(next_in().await, (wait <= ahead).then_some(wait));
        wait -= Duration::MICROSECOND;
    }
    assert!(wait < ahead);
}

#[cfg(feature = "dsql")]
mod live {
    //! The contract on an ephemeral DSQL cluster, and the plan of the look for due work. Only
    //! there do two writers of one row really meet.

    use sqlx::{Arguments as _, PgPool, Postgres, QueryBuilder, postgres::PgArguments};

    use super::*;
    use crate::dsql::{
        DsqlPoolConfig, DsqlScheduleRepository, DsqlStore, MigrationRunner, ReservoirConfig,
        look_plan_tests::{Look, NextPart, NextTime, check_looks},
        schedule::{SELECT_ASKED, SELECT_DUE},
    };

    struct Dsql {
        repository: DsqlScheduleRepository,
        pool: PgPool,
    }

    #[async_trait]
    impl Backend for Dsql {
        fn repository(&self) -> &dyn ScheduleRepository {
            &self.repository
        }

        async fn lapse(&self, name: &ScheduleName) {
            sqlx::query(
                "UPDATE tokeira_schedule
                 SET wake_at = now(),
                     lease_expires_at = CASE WHEN lease_owner IS NULL THEN NULL ELSE now() END
                 WHERE namespace_id = $1 AND schedule_id = $2",
            )
            .bind(name.namespace_id.0)
            .bind(&name.schedule_id)
            .execute(&self.pool)
            .await
            .unwrap();
        }

        async fn damage(&self, name: &ScheduleName) {
            sqlx::query(
                "UPDATE tokeira_schedule SET record_data = $3, inbox_data = $3
                 WHERE namespace_id = $1 AND schedule_id = $2",
            )
            .bind(name.namespace_id.0)
            .bind(&name.schedule_id)
            .bind(vec![u8::MAX])
            .execute(&self.pool)
            .await
            .unwrap();
        }

        async fn parts(&self, key: Uuid) -> usize {
            let count: i64 = sqlx::query_scalar(
                "SELECT count(*) FROM tokeira_schedule_value WHERE schedule_key = $1",
            )
            .bind(key)
            .fetch_one(&self.pool)
            .await
            .unwrap();
            usize::try_from(count).unwrap()
        }
    }

    /// The bucket of a row of [`plan_contract`] and its turn there. Each bucket has 625 of the
    /// first 10,000 rows, and the third has the last 1,000 too.
    fn planned_place(row: i64) -> (i64, i64) {
        if row < 10_000 {
            (row % 16, row / 16)
        } else {
            (2, row)
        }
    }

    /// How long after `now` a row of [`plan_contract`] is due. The first bucket has none that
    /// is due, the second five, the third over a thousand and the others over a hundred. The
    /// rest come due later or never. In the first two buckets that is in an hour at least. In
    /// the others one comes due every 20 seconds, so that there is always one within two
    /// minutes, however long the test takes.
    fn planned_wake(row: i64) -> Option<Duration> {
        let (bucket, turn) = planned_place(row);
        let due = match bucket {
            0 => false,
            1 => turn < 5,
            _ => turn % 4 == 0 || row >= 10_000,
        };
        let later = match bucket {
            0 | 1 => Duration::hours(1) + Duration::seconds(turn),
            _ => Duration::seconds(10 * turn),
        };
        if due {
            Some(-Duration::minutes(1) - Duration::seconds(turn))
        } else {
            (turn % 2 == 1).then_some(later)
        }
    }

    /// Whether a row of [`plan_contract`] has a request for its node, which has 313 of them.
    /// They are in the first bucket and never due.
    fn planned_request(row: i64) -> bool {
        let (bucket, turn) = planned_place(row);
        bucket == 0 && turn % 2 == 0
    }

    /// Two ways to the versions of the schedules that are due, which the index doesn't have.
    const OTHER_FORMS: [&str; 2] = [
        "SELECT version FROM tokeira_schedule
         WHERE wake_bucket = 2::SMALLINT AND wake_at <= now()
         ORDER BY wake_at LIMIT 16",
        "WITH found AS MATERIALIZED (
             SELECT wake_at, namespace_id, schedule_id FROM tokeira_schedule
             WHERE wake_bucket = 2::SMALLINT AND wake_at <= now()
             ORDER BY wake_at LIMIT 16)
         SELECT schedule.version FROM found
         JOIN tokeira_schedule AS schedule USING (namespace_id, schedule_id)
         ORDER BY found.wake_at",
    ];

    /// Fail if the cluster has a schedule that a look of [`plan_contract`] could find beside
    /// those that it makes. It isn't this test's to change.
    async fn assert_nothing_in_the_way(backend: &Dsql) -> Result<()> {
        // The hour is much longer than the test takes.
        let in_the_way: Option<(Uuid, String)> = sqlx::query_as(
            "SELECT namespace_id, schedule_id FROM tokeira_schedule
             WHERE wake_at <= now() + INTERVAL '1 hour' OR asked_node = $1
             LIMIT 1",
        )
        .bind(node_number("a"))
        .fetch_optional(&backend.pool)
        .await?;
        if let Some((namespace_id, schedule_id)) = in_the_way {
            anyhow::bail!(
                "schedule {schedule_id:?} of namespace {namespace_id} is in the way: it comes \
                 due within the hour, or its node has a request, and this test didn't make it. \
                 Use a new cluster, or run this test before those that leave schedules."
            );
        }
        Ok(())
    }

    // Among 11,000 schedules, a look reads two short ranges of the index for each bucket. The
    // first ends at the present, or a bucket whose schedules come due later would be read
    // whole. The second begins there and ends after one, or after two minutes: the two buckets
    // that have nothing until then read nothing. It reads one more for the node's own
    // schedules.
    //
    // It comes before the rest of the contract, which leaves leases that end within two
    // minutes, and deletes its own schedules at the end.
    async fn plan_contract(backend: &Dsql) -> Result<()> {
        assert_eq!(SCHEDULE_WAKE_BUCKETS, 16);
        assert_nothing_in_the_way(backend).await?;
        let namespace_id = NamespaceId::new();
        // The looks go by the store's clock, and this computer's can be minutes away from it.
        let now: OffsetDateTime = sqlx::query_scalar("SELECT now()")
            .fetch_one(&backend.pool)
            .await?;
        let later = now + Duration::hours(1);
        for block in 0..22 {
            let mut insert = QueryBuilder::<Postgres>::new(
                "INSERT INTO tokeira_schedule
                 (namespace_id, schedule_id, schedule_key, version, conflict_token, wake_bucket,
                  wake_at, lease_owner, lease_expires_at, lease_epoch, asked_node, asked_at,
                  record_data, inbox_data, list_data) ",
            );
            insert.push_values(0..500i64, |mut row, index| {
                let number = block * 500 + index;
                let asked = planned_request(number);
                let wake_at = planned_wake(number).map(|wait| now + wait);
                row.push_bind(namespace_id.0)
                    .push_bind(format!("{block:02}-{index}"))
                    .push_bind(Uuid::new_v4())
                    .push_bind(1i64)
                    .push_bind(1i64)
                    .push_bind(planned_place(number).0 as i16)
                    .push_bind(if asked { Some(later) } else { wake_at })
                    .push_bind(asked.then_some("a"))
                    .push_bind(asked.then_some(later))
                    .push_bind(0i64)
                    .push_bind(asked.then(|| node_number("a")))
                    .push_bind(asked.then(|| now - Duration::seconds(number)))
                    .push_bind(vec![1u8])
                    .push_bind(vec![1u8])
                    .push_bind(vec![1u8]);
            });
            insert.build().execute(&backend.pool).await?;
        }
        let due = Look {
            sql: SELECT_DUE.as_str(),
            arguments: &|| Ok(PgArguments::default()),
            index: "idx_schedule_wake",
            ranges: 32,
            bounds: &["wake_bucket", "wake_at"],
            limit: SCHEDULE_DUE_PER_BUCKET,
            next: Some(NextTime {
                indexes: &["idx_schedule_wake"],
                column: "wake_at",
                // The first two buckets have nothing within two minutes.
                parts: (0..SCHEDULE_WAKE_BUCKETS)
                    .map(|bucket| NextPart {
                        place: vec![format!("wake_bucket = '{bucket}'::smallint")],
                        finds: bucket > 1,
                    })
                    .collect(),
            }),
        };
        let node_a = || {
            let mut arguments = PgArguments::default();
            let number = node_number("a");
            arguments.add(number).map_err(anyhow::Error::from_boxed)?;
            Ok(arguments)
        };
        let asked = Look {
            sql: SELECT_ASKED.as_str(),
            arguments: &node_a,
            index: "idx_schedule_asked",
            ranges: 1,
            bounds: &["asked_node"],
            limit: SCHEDULE_ASKED_LIMIT,
            next: None,
        };
        let looks = [due, asked];
        let analyze = "ANALYZE tokeira_schedule";
        check_looks(&backend.pool, analyze, &looks, &OTHER_FORMS).await?;
        let found = async |owner: &str| {
            let look = backend.repository.due_schedules(owner).await?;
            let next_in = look.next_in.expect("one comes due every 20 seconds");
            assert!(next_in <= Duration::minutes(2));
            anyhow::Ok(look.found.len())
        };
        let due = found("nobody").await?;
        assert_eq!(due, 5 + 14 * SCHEDULE_DUE_PER_BUCKET);
        assert_eq!(found("a").await?, SCHEDULE_ASKED_LIMIT + due);
        for block in 0..22 {
            sqlx::query(
                "DELETE FROM tokeira_schedule
                 WHERE namespace_id = $1 AND schedule_id >= $2 AND schedule_id < $3",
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
    async fn dsql_schedule_contract() -> Result<()> {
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
            repository: DsqlScheduleRepository::new(store.connection_director_arc()),
            pool,
        };
        plan_contract(&backend).await?;
        contract(&backend).await;
        settle(&backend).await;
        dead_node_contract(&backend).await;
        backend.pool.close().await;
        store.shutdown().await?;
        Ok(())
    }
}
