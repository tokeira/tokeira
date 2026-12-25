//! The stores' contract: one suite of cases, run against
//! `InProcessLedgerStore` in the default suite and, under `dsql-integration`,
//! against `DynamoDbLedgerStore` on a scratch table.
//!
//! The DynamoDB cases run against DynamoDB Local when
//! `TOKEIRA_DYNAMODB_LOCAL_ENDPOINT` is set (creating their own table), or
//! against an existing table named by `TOKEIRA_DSQL_TEST_RATE_LIMITER_TABLE`
//! in `TOKEIRA_DSQL_TEST_REGION`; with neither, they return without
//! connecting. Each case uses its own endpoint, so its items are its own.

use rand::{Rng, SeedableRng, rngs::StdRng};

use super::{
    item::{Check, Effect, Field, Item, Update},
    policy::{
        count::{
            CountField, EntryUpdate, LimitSource, Miscount, NODE_SHARDS, NodeEntry, NodeUse,
            STEADY_LOOKS, Sweep, ceiling_target, plan_allocate, plan_create, plan_release,
            shard_of,
        },
        rate::{
            AdmissionPlan, FIRST_STEP, NodeId, Priority, RateField, Request, level_of, paused_until,
        },
    },
    store::{LedgerStore, Swept},
};

const NOW: i64 = 1_800_000_000_000_000;

fn node(raw: i64) -> NodeId {
    NodeId::from_raw(raw).expect("positive")
}

fn entry(raw: i64, allocation: u32, expires_us: i64) -> NodeEntry {
    NodeEntry {
        node: node(raw),
        allocation,
        usage: NodeUse {
            held: allocation,
            in_use: 1,
            waiting: 0,
            peak: allocation,
            most: u32::MAX,
        },
        expires_us,
    }
}

/// Create the count item at the default limit with nothing allocated.
async fn create_count(store: &dyn LedgerStore) -> i64 {
    let created = store
        .update_count(&plan_create(10_000, LimitSource::Default, 0, NOW))
        .await
        .expect("the store answers");
    assert!(created.applied);
    created.item.get(CountField::Unallocated)
}

async fn a_failed_condition_changes_nothing_and_returns_the_item_as_it_was(
    store: &dyn LedgerStore,
) {
    let set = Update::new()
        .check(Check::Absent(RateField::Level))
        .effect(Effect::Set(RateField::Level, 2))
        .effect(Effect::Set(RateField::Arrival, NOW))
        .effect(Effect::Add(RateField::StepAdmitted, 3));
    let written = store.update_rate(&set).await.expect("the store answers");
    assert!(written.applied);
    assert_eq!(written.item.get(RateField::Level), 2);
    assert_eq!(written.item.get(RateField::Arrival), NOW);
    assert_eq!(
        written.item.get(RateField::StepAdmitted),
        3,
        "an addition to a missing attribute starts from its missing value"
    );
    let stored = written.item;

    let refused = Update::new()
        .check(Check::Equals(RateField::Level, 5))
        .effect(Effect::Set(RateField::Level, 6));
    let failed = store
        .update_rate(&refused)
        .await
        .expect("the store answers");
    assert!(!failed.applied);
    assert_eq!(failed.item, stored, "a failed condition returns the item");
    assert_eq!(store.read_rate().await.expect("the store answers"), stored);

    // A failed condition on a missing item returns a missing item.
    let failed = store
        .update_count(&plan_allocate(1))
        .await
        .expect("the store answers");
    assert!(!failed.applied);
    assert_eq!(failed.item, Default::default());
}

async fn connections_are_allocated_only_while_unallocated_covers_them(store: &dyn LedgerStore) {
    let unallocated = create_count(store).await;
    assert_eq!(unallocated, ceiling_target(10_000));

    let allocated = store
        .update_count(&plan_allocate(
            u32::try_from(unallocated).expect("small") - 30,
        ))
        .await
        .expect("the store answers");
    assert!(allocated.applied);
    assert_eq!(allocated.item.get(CountField::Unallocated), 30);

    let refused = store
        .update_count(&plan_allocate(31))
        .await
        .expect("the store answers");
    assert!(!refused.applied);
    assert_eq!(refused.item.get(CountField::Unallocated), 30);

    let last = store
        .update_count(&plan_allocate(30))
        .await
        .expect("the store answers");
    assert!(last.applied);
    assert_eq!(last.item.get(CountField::Unallocated), 0);

    let released = store
        .update_count(&plan_release(5))
        .await
        .expect("the store answers");
    assert!(released.applied);
    assert_eq!(released.item.get(CountField::Unallocated), 5);
}

async fn only_an_existing_entry_is_renewed(store: &dyn LedgerStore) {
    let first = entry(7, 3, NOW + 30_000_000);
    let shard = shard_of(first.node) as usize;
    assert!(
        !store
            .update_entry(EntryUpdate::Renew(first))
            .await
            .expect("the store answers")
    );
    let snapshot = store.read().await.expect("the store answers");
    assert!(snapshot.shards[shard].entries.is_empty());

    assert!(
        store
            .update_entry(EntryUpdate::Register(first))
            .await
            .expect("the store answers")
    );
    assert!(
        !store
            .update_entry(EntryUpdate::Register(first))
            .await
            .expect("the store answers"),
        "an entry is registered once"
    );

    let renewed = entry(7, 5, NOW + 60_000_000);
    assert!(
        store
            .update_entry(EntryUpdate::Renew(renewed))
            .await
            .expect("the store answers")
    );
    let snapshot = store.read().await.expect("the store answers");
    assert_eq!(
        snapshot.shards[shard].entries.get(&renewed.node),
        Some(&renewed)
    );
}

async fn a_lapse_sweep_releases_the_allocation_once_and_only_for_the_expiry_it_read(
    store: &dyn LedgerStore,
) {
    let unallocated = create_count(store).await;
    let lapsed = entry(9, 7, NOW - 1);
    store
        .update_entry(EntryUpdate::Register(lapsed))
        .await
        .expect("the store answers");
    store
        .update_count(&plan_allocate(7))
        .await
        .expect("the store answers");
    let sweep = Sweep {
        shard: shard_of(lapsed.node),
        remove: EntryUpdate::Remove {
            node: lapsed.node,
            expires_us: lapsed.expires_us,
        },
        release: lapsed.allocation,
    };

    let swept = store.sweep(&sweep).await.expect("the store answers");
    assert_eq!(swept, Swept::Applied);
    let snapshot = store.read().await.expect("the store answers");
    assert!(snapshot.entries().next().is_none());
    assert_eq!(snapshot.count.get(CountField::Unallocated), unallocated);

    let swept = store.sweep(&sweep).await.expect("the store answers");
    assert_eq!(swept, Swept::Changed(None), "a lapse is swept once");
    let snapshot = store.read().await.expect("the store answers");
    assert_eq!(snapshot.count.get(CountField::Unallocated), unallocated);

    // Renewed after the sweeping node read it: neither half applies, and the
    // answer gives the expiry it has now.
    let stalled = entry(10, 4, NOW - 1);
    store
        .update_entry(EntryUpdate::Register(stalled))
        .await
        .expect("the store answers");
    let renewed = entry(10, 4, NOW + 30_000_000);
    store
        .update_entry(EntryUpdate::Renew(renewed))
        .await
        .expect("the store answers");
    let stale = Sweep {
        shard: shard_of(stalled.node),
        remove: EntryUpdate::Remove {
            node: stalled.node,
            expires_us: stalled.expires_us,
        },
        release: stalled.allocation,
    };
    let swept = store.sweep(&stale).await.expect("the store answers");
    assert_eq!(swept, Swept::Changed(Some(renewed.expires_us)));
    let snapshot = store.read().await.expect("the store answers");
    assert_eq!(
        snapshot.shards[stale.shard as usize]
            .entries
            .get(&renewed.node),
        Some(&renewed)
    );
    assert_eq!(snapshot.count.get(CountField::Unallocated), unallocated);
}

async fn a_sweep_without_a_count_item_removes_nothing(store: &dyn LedgerStore) {
    let lapsed = entry(11, 2, NOW - 1);
    store
        .update_entry(EntryUpdate::Register(lapsed))
        .await
        .expect("the store answers");
    let sweep = Sweep {
        shard: shard_of(lapsed.node),
        remove: EntryUpdate::Remove {
            node: lapsed.node,
            expires_us: lapsed.expires_us,
        },
        release: lapsed.allocation,
    };
    let swept = store.sweep(&sweep).await.expect("the store answers");
    assert_eq!(swept, Swept::Refused);
    let snapshot = store.read().await.expect("the store answers");
    assert_eq!(
        snapshot.shards[sweep.shard as usize]
            .entries
            .get(&lapsed.node),
        Some(&lapsed),
        "the allocation had nowhere to be released to, so the entry stays"
    );
}

async fn a_missing_rate_item_reads_as_level_0_no_pause_and_a_quiet_second(store: &dyn LedgerStore) {
    let item = store.read_rate().await.expect("the store answers");
    assert_eq!(item, Default::default());
    assert_eq!(level_of(&item), 0);
    assert_eq!(paused_until(&item, NOW), None);

    let request = Request {
        priority: Priority::Needed,
        node: node(1),
        now_us: NOW,
        share: 1,
        place: None,
    };
    let AdmissionPlan::Book(booking) = super::policy::rate::plan_admission(&item, request) else {
        panic!("a missing item books at once");
    };
    assert_eq!(
        booking.open_burst, FIRST_STEP,
        "a quiet second opens the first step"
    );
    let written = store
        .update_rate(&booking.update)
        .await
        .expect("the store answers");
    assert!(written.applied, "the booking creates the item");
    assert_eq!(booking.scheduled_us(&written.item), NOW);
}

async fn a_missing_count_item_is_created_as_the_ceiling_less_the_entries_allocations(
    store: &dyn LedgerStore,
) {
    for registered in [entry(3, 3, NOW + 1), entry(4, 4, NOW + 1)] {
        store
            .update_entry(EntryUpdate::Register(registered))
            .await
            .expect("the store answers");
    }
    let snapshot = store.read().await.expect("the store answers");
    let allocated = snapshot
        .entries()
        .map(|entry| i64::from(entry.allocation))
        .sum();
    assert_eq!(allocated, 7);

    let create = plan_create(10_000, LimitSource::Account, allocated, NOW);
    let created = store
        .update_count(&create)
        .await
        .expect("the store answers");
    assert!(created.applied);
    assert_eq!(
        created.item.get(CountField::Unallocated),
        ceiling_target(10_000) - 7
    );
    assert_eq!(
        LimitSource::from_raw(created.item.get(CountField::LimitSource)),
        LimitSource::Account
    );

    let again = store
        .update_count(&plan_create(10_000, LimitSource::Default, 0, NOW))
        .await
        .expect("the store answers");
    assert!(!again.applied, "two nodes creating it create it once");
    assert_eq!(again.item, created.item);
}

/// Two nodes send the same correction, and in between another allocates what the
/// first returned, so that the second meets the count it had read.
async fn a_wrong_count_is_corrected_once(store: &dyn LedgerStore) {
    let unallocated = create_count(store).await;
    let first = entry(12, 0, NOW + 30_000_000);
    store
        .update_entry(EntryUpdate::Register(first))
        .await
        .expect("the store answers");
    // An allocation that no node recorded.
    let lost = store
        .update_count(&plan_allocate(5))
        .await
        .expect("the store answers")
        .item;
    let mut miscount = None;
    for look in 0..STEADY_LOOKS {
        let renewed = entry(12, 0, first.expires_us + 1 + i64::from(look));
        store
            .update_entry(EntryUpdate::Renew(renewed))
            .await
            .expect("the store answers");
        let snapshot = store.read().await.expect("the store answers");
        miscount = Miscount::look(miscount, &snapshot.count, snapshot.entries());
    }
    // On the clock of the node that created the count, no time has passed.
    let correction = miscount
        .and_then(|miscount| miscount.correction(NOW))
        .expect("three looks in a row found the same");

    let corrected = store
        .update_count(&correction)
        .await
        .expect("the store answers");
    assert!(corrected.applied);
    assert_eq!(corrected.item.get(CountField::Unallocated), unallocated);

    let allocated = store
        .update_count(&plan_allocate(5))
        .await
        .expect("the store answers")
        .item;
    assert_eq!(
        allocated.get(CountField::Unallocated),
        lost.get(CountField::Unallocated)
    );
    let again = store
        .update_count(&correction)
        .await
        .expect("the store answers");
    assert!(!again.applied);
    assert_eq!(again.item, allocated);
}

async fn one_read_returns_the_rate_item_the_count_item_and_every_shard(store: &dyn LedgerStore) {
    let rate = store
        .update_rate(&Update::new().effect(Effect::Set(RateField::Arrival, NOW)))
        .await
        .expect("the store answers")
        .item;
    create_count(store).await;
    // Raw ids 1 to 64 land one in each shard.
    let entries: Vec<NodeEntry> = (1..=i64::from(NODE_SHARDS))
        .map(|raw| entry(raw, 1, NOW + raw))
        .collect();
    for registered in &entries {
        store
            .update_entry(EntryUpdate::Register(*registered))
            .await
            .expect("the store answers");
    }

    let snapshot = store.read().await.expect("the store answers");
    assert_eq!(snapshot.rate, rate);
    assert_eq!(
        snapshot.count.get(CountField::Unallocated),
        ceiling_target(10_000)
    );
    assert_eq!(snapshot.shards.len(), NODE_SHARDS as usize);
    for registered in &entries {
        let shard = &snapshot.shards[shard_of(registered.node) as usize];
        assert_eq!(shard.entries.len(), 1);
        assert_eq!(shard.entries.get(&registered.node), Some(registered));
    }
}

/// Values that make checks pass and fail, on present and missing attributes.
const VALUES: [i64; 6] = [i64::MIN, 0, 1, 5, 6, NOW];

/// A random update over the rate item: up to three checks of any kind and one
/// to three effects on distinct attributes.
fn random_update(rng: &mut StdRng) -> Update<RateField> {
    let fields = RateField::ALL;
    let mut update = Update::new();
    for _ in 0..rng.gen_range(0..=3) {
        let field = fields[rng.gen_range(0..fields.len())];
        let value = VALUES[rng.gen_range(0..VALUES.len())];
        let other = VALUES[rng.gen_range(0..VALUES.len())];
        update = update.check(match rng.gen_range(0..6) {
            0 => Check::Equals(field, value),
            1 => Check::AtLeast(field, value),
            2 => Check::Below(field, value),
            3 => Check::Within(field, value, other),
            4 => Check::Present(field),
            _ => Check::Absent(field),
        });
    }
    let mut written = Vec::new();
    for _ in 0..rng.gen_range(1..=3) {
        let field = fields[rng.gen_range(0..fields.len())];
        if written.contains(&field) {
            continue;
        }
        written.push(field);
        // Additions stay small and positive, as the policy's do, so a missing
        // attribute read as long ago stays a whole number.
        update = update.effect(if rng.gen_bool(0.5) {
            Effect::Set(field, VALUES[rng.gen_range(1..VALUES.len())])
        } else {
            Effect::Add(field, rng.gen_range(1..=5))
        });
    }
    update
}

async fn every_update_means_what_apply_says(store: &dyn LedgerStore) {
    let mut rng = StdRng::seed_from_u64(0x1ed9e5);
    let mut expected: Item<RateField> = Item::default();
    let mut applied = 0;
    for step in 0..150 {
        let update = random_update(&mut rng);
        let applies = update.apply(&mut expected);
        let written = store.update_rate(&update).await.expect("the store answers");
        assert_eq!(written.applied, applies, "step {step}: {update:?}");
        assert_eq!(written.item, expected, "step {step}: {update:?}");
        applied += usize::from(applies);
    }
    assert!(applied > 20, "the run exercised applied updates");
}

macro_rules! contract {
    ($($case:ident),* $(,)?) => {
        mod in_process {
            use crate::dsql::ledger::store::InProcessLedgerStore;

            $(
                #[tokio::test]
                async fn $case() {
                    super::$case(&InProcessLedgerStore::default()).await;
                }
            )*
        }

        #[cfg(feature = "dsql-integration")]
        mod dynamodb {
            $(
                #[tokio::test]
                async fn $case() {
                    let Some(store) = super::scratch::store().await else {
                        return;
                    };
                    super::$case(&store).await;
                }
            )*
        }
    };
}

contract!(
    a_failed_condition_changes_nothing_and_returns_the_item_as_it_was,
    connections_are_allocated_only_while_unallocated_covers_them,
    only_an_existing_entry_is_renewed,
    a_lapse_sweep_releases_the_allocation_once_and_only_for_the_expiry_it_read,
    a_sweep_without_a_count_item_removes_nothing,
    a_missing_rate_item_reads_as_level_0_no_pause_and_a_quiet_second,
    a_missing_count_item_is_created_as_the_ceiling_less_the_entries_allocations,
    a_wrong_count_is_corrected_once,
    one_read_returns_the_rate_item_the_count_item_and_every_shard,
    every_update_means_what_apply_says,
);

#[test]
fn a_failing_store_fails_every_operation() {
    let store = super::store::InProcessLedgerStore::default();
    store.set_failing(true);
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .expect("a runtime");
    assert!(runtime.block_on(store.read()).is_err());
    assert!(
        runtime
            .block_on(store.update_count(&plan_release(1)))
            .is_err()
    );
    store.set_failing(false);
    assert!(runtime.block_on(store.read()).is_ok());
}

#[cfg(feature = "dsql-integration")]
mod scratch {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use aws_sdk_dynamodb::{
        Client,
        config::{BehaviorVersion, Credentials, Region},
        types::{AttributeDefinition, BillingMode, KeySchemaElement, KeyType, ScalarAttributeType},
    };

    use crate::dsql::ledger::store::DynamoDbLedgerStore;

    static ENDPOINTS: AtomicUsize = AtomicUsize::new(0);

    /// A store over the scratch table, for an endpoint no other case uses.
    pub(super) async fn store() -> Option<DynamoDbLedgerStore> {
        let (client, table) = table().await?;
        let endpoint = format!(
            "contract-{}-{}.dsql.example.on.aws",
            std::process::id(),
            ENDPOINTS.fetch_add(1, Ordering::AcqRel)
        );
        Some(DynamoDbLedgerStore::new(client, table, &endpoint))
    }

    async fn table() -> Option<(Client, String)> {
        if let Ok(endpoint) = std::env::var("TOKEIRA_DYNAMODB_LOCAL_ENDPOINT") {
            let config = aws_sdk_dynamodb::Config::builder()
                .behavior_version(BehaviorVersion::latest())
                .region(Region::new("us-east-1"))
                .endpoint_url(endpoint)
                .credentials_provider(Credentials::new("local", "local", None, None, "local"))
                .build();
            let client = Client::from_conf(config);
            let table = "tokeira-dsql-ledger-contract".to_owned();
            let created = client
                .create_table()
                .table_name(&table)
                .billing_mode(BillingMode::PayPerRequest)
                .attribute_definitions(
                    AttributeDefinition::builder()
                        .attribute_name("pk")
                        .attribute_type(ScalarAttributeType::S)
                        .build()
                        .unwrap(),
                )
                .key_schema(
                    KeySchemaElement::builder()
                        .attribute_name("pk")
                        .key_type(KeyType::Hash)
                        .build()
                        .unwrap(),
                )
                .send()
                .await;
            if let Err(error) = created
                && !error
                    .as_service_error()
                    .is_some_and(|error| error.is_resource_in_use_exception())
            {
                panic!("could not create the scratch table: {error:?}");
            }
            return Some((client, table));
        }
        let table = std::env::var("TOKEIRA_DSQL_TEST_RATE_LIMITER_TABLE").ok()?;
        let region = std::env::var("TOKEIRA_DSQL_TEST_REGION").ok()?;
        let config = aws_config::defaults(aws_config::BehaviorVersion::latest())
            .region(Region::new(region))
            .load()
            .await;
        Some((Client::new(&config), table))
    }
}
