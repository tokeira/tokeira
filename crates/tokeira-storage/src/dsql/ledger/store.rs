//! Where the ledger's items live, and the conditional operations on them.
//!
//! A store holds, for one DSQL endpoint, the rate item, the count item and
//! `NODE_SHARDS` shard items of node entries. It offers only the operations
//! the policy plans, each applied atomically:
//!
//! - a read of every item at once, and a read of the rate item alone;
//! - a conditional [`Update`] of the rate item or the count item, which
//!   returns the item after it when it applies and the item as stored when
//!   its condition fails, so a failed condition also corrects the node's view;
//! - a conditional change to one node entry;
//! - a sweep, which removes a lapsed entry and releases its allocation in one
//!   transaction, so the allocation is released exactly once.
//!
//! [`DynamoDbLedgerStore`] is the store a fleet shares; [`InProcessLedgerStore`]
//! is the store of an engine that owns its cluster alone, and of the tests.
//! Both give every operation the meaning [`Update::apply`] and
//! [`EntryUpdate::apply`] give it; the contract tests in `store_tests` run the
//! same cases against both.

use std::{
    collections::HashMap,
    fmt,
    sync::{
        Mutex, PoisonError,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use async_trait::async_trait;
use aws_sdk_dynamodb::{
    Client,
    error::{DisplayErrorContext, SdkError},
    operation::{
        transact_write_items::TransactWriteItemsError,
        update_item::{UpdateItemError, UpdateItemOutput, builders::UpdateItemFluentBuilder},
    },
    types::{
        AttributeValue, KeysAndAttributes, ReturnValue, ReturnValuesOnConditionCheckFailure,
        TransactWriteItem, Update as DynamoDbUpdate,
    },
};
use rand::Rng;

use super::{
    item::{Check, Effect, Field, Item, Update},
    policy::{
        count::{
            CountField, CountItem, EntryUpdate, NODE_SHARDS, NodeEntry, NodeUse, ShardItem, Sweep,
            plan_release, shard_of,
        },
        rate::{NodeId, RateField, RateItem},
    },
};

/// The rate item's key prefix, shared with older nodes, which pace from the
/// same arrival time.
const RATE_KEY_PREFIX: &str = "dsql_connect_gcra#";
const COUNT_KEY_PREFIX: &str = "dsql_connect_count#";
const SHARD_KEY_PREFIX: &str = "dsql_connect_nodes#";
/// The table's partition key.
const KEY: &str = "pk";
/// A node entry's attribute is this prefix and the node id.
const ENTRY_PREFIX: &str = "n_";
/// `BatchGetItem` may leave keys unprocessed under load; each is asked again
/// this many times at most before the read counts as failed.
const BATCH_READ_ATTEMPTS: u32 = 5;
/// How often an update is sent while transactions on its item refuse it, and
/// the longest pause after the first refusal, which [`back_off`] doubles. The
/// pauses come to 300 ms at most, and a transaction takes milliseconds, so an
/// update outlasts many that follow each other.
pub(super) const CONFLICT_ATTEMPTS: u32 = 5;
const CONFLICT_PAUSE: Duration = Duration::from_millis(20);
/// The longest a node waits for one operation of the table, every try included.
/// The SDK limits only the connect, to 3.1 s: it waits without end for the
/// answer to a request it has sent.
///
/// A refresh makes its calls one after the other, so a call that hangs holds up
/// the renewal of the node's entry, which lapses after 30 s. Between two
/// renewals four calls can hang: the recovery's write, the charge of the rate
/// item, the count's new limit after a quota read, and the next refresh's first
/// write to the count. With the quota read itself (2 s) and the refresh interval
/// that is 15 s in a small fleet, and 24 s in one of 2,000 nodes, which refresh
/// every 10 s. In a larger one the lapse grows faster than the interval.
///
/// 3 s is usually enough for the SDK's three tries, whose pauses come to 1.5 s
/// on average. A connect that hangs takes all of it.
pub(super) const CALL_LIMIT: Duration = Duration::from_secs(3);
/// The code of a cancelled transaction's reason when a condition failed.
const CONDITION_FAILED: &str = "ConditionalCheckFailed";

/// Every ledger item for one endpoint, as one read found them. A missing item
/// reads as an item with no attributes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Snapshot {
    pub(crate) rate: RateItem,
    pub(crate) count: CountItem,
    /// The shard items, indexed by shard.
    pub(crate) shards: Vec<ShardItem>,
}

impl Default for Snapshot {
    fn default() -> Self {
        Self {
            rate: RateItem::default(),
            count: CountItem::default(),
            shards: vec![ShardItem::default(); NODE_SHARDS as usize],
        }
    }
}

impl Snapshot {
    /// Every node entry, in every shard.
    pub(crate) fn entries(&self) -> impl Iterator<Item = &NodeEntry> {
        self.shards.iter().flat_map(|shard| shard.entries.values())
    }
}

/// What a conditional update did. `item` is the item after the update when it
/// applied, and the item as stored when its condition failed: either way, the
/// node's next view.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Written<F: Field> {
    pub(crate) applied: bool,
    pub(crate) item: Item<F>,
}

/// What a sweep did. Only [`Swept::Applied`] changed anything.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Swept {
    /// The entry is removed and its allocation released.
    Applied,
    /// The entry isn't the one the sweep names, so the same sweep can never
    /// apply: this is the expiry it has now, or nothing if it is gone.
    Changed(Option<i64>),
    /// Another write to either item raced the sweep, or the count item is
    /// missing. The same sweep may apply later.
    Refused,
}

/// Wait for a random part of `longest`, and double it for the next refusal, so
/// that nodes whose writes refused each other part.
pub(super) async fn back_off(longest: &mut Duration) {
    let pause = rand::thread_rng().gen_range(Duration::ZERO..=*longest);
    *longest *= 2;
    tokio::time::sleep(pause).await;
}

/// A store operation that did not complete: the store could not be reached,
/// refused the request, or returned something the ledger cannot read. The
/// ledger treats every such failure alike, as the store being out of reach.
#[derive(Debug, thiserror::Error)]
#[error("the DSQL connection ledger in {location} did not complete {operation}: {reason}")]
pub(crate) struct LedgerStoreError {
    location: String,
    operation: &'static str,
    reason: String,
}

impl LedgerStoreError {
    fn new(location: &str, operation: &'static str, reason: impl fmt::Display) -> Self {
        Self {
            location: location.to_owned(),
            operation,
            reason: reason.to_string(),
        }
    }
}

/// The ledger's items for one endpoint, and the operations on them.
#[async_trait]
pub(crate) trait LedgerStore: fmt::Debug + Send + Sync {
    /// Where the items live, for operators: the table, or this process.
    fn location(&self) -> &str;

    /// Every item, in one read.
    async fn read(&self) -> Result<Snapshot, LedgerStoreError>;

    /// The rate item alone, read now.
    async fn read_rate(&self) -> Result<RateItem, LedgerStoreError>;

    async fn update_rate(
        &self,
        update: &Update<RateField>,
    ) -> Result<Written<RateField>, LedgerStoreError>;

    async fn update_count(
        &self,
        update: &Update<CountField>,
    ) -> Result<Written<CountField>, LedgerStoreError>;

    /// Apply a change to the entry's shard item; report whether it applied.
    async fn update_entry(&self, change: EntryUpdate) -> Result<bool, LedgerStoreError>;

    /// Remove an entry that lapsed or whose node leaves, and release its
    /// allocation, both or neither.
    async fn sweep(&self, sweep: &Sweep) -> Result<Swept, LedgerStoreError>;
}

/// The ledger held in this process: the store of an engine that owns its
/// cluster alone, so no other process shares the cluster's quotas, and of
/// tests. Every operation applies under one lock.
#[derive(Debug)]
pub(crate) struct InProcessLedgerStore {
    state: Mutex<Snapshot>,
    /// Set by tests to make every operation fail as an unreachable store does.
    failing: AtomicBool,
}

impl Default for InProcessLedgerStore {
    fn default() -> Self {
        Self {
            state: Mutex::new(Snapshot::default()),
            failing: AtomicBool::new(false),
        }
    }
}

impl InProcessLedgerStore {
    const LOCATION: &'static str = "this process";

    /// Make every operation fail as an unreachable store does, or stop.
    #[cfg(test)]
    pub(crate) fn set_failing(&self, failing: bool) {
        self.failing.store(failing, Ordering::Release);
    }

    /// Delete the count item, as an operator may.
    #[cfg(test)]
    pub(crate) fn delete_count(&self) {
        self.with("a deletion", |state| state.count = CountItem::default())
            .expect("the store isn't failing");
    }

    /// Run `operation` on the items, unless the store is failing.
    fn with<T>(
        &self,
        name: &'static str,
        operation: impl FnOnce(&mut Snapshot) -> T,
    ) -> Result<T, LedgerStoreError> {
        if self.failing.load(Ordering::Acquire) {
            return Err(LedgerStoreError::new(
                Self::LOCATION,
                name,
                "the store is failing",
            ));
        }
        // An operation cannot panic part-way (applying an update only reads
        // and sets numbers), so a poisoned lock still guards whole items.
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        Ok(operation(&mut state))
    }
}

#[async_trait]
impl LedgerStore for InProcessLedgerStore {
    fn location(&self) -> &str {
        Self::LOCATION
    }

    async fn read(&self) -> Result<Snapshot, LedgerStoreError> {
        self.with("a read", |state| state.clone())
    }

    async fn read_rate(&self) -> Result<RateItem, LedgerStoreError> {
        self.with("a read", |state| state.rate.clone())
    }

    async fn update_rate(
        &self,
        update: &Update<RateField>,
    ) -> Result<Written<RateField>, LedgerStoreError> {
        self.with("an update", |state| Written {
            applied: update.apply(&mut state.rate),
            item: state.rate.clone(),
        })
    }

    async fn update_count(
        &self,
        update: &Update<CountField>,
    ) -> Result<Written<CountField>, LedgerStoreError> {
        self.with("an update", |state| Written {
            applied: update.apply(&mut state.count),
            item: state.count.clone(),
        })
    }

    async fn update_entry(&self, change: EntryUpdate) -> Result<bool, LedgerStoreError> {
        self.with("an entry update", |state| {
            change.apply(&mut state.shards[shard_of(change.node()) as usize])
        })
    }

    async fn sweep(&self, sweep: &Sweep) -> Result<Swept, LedgerStoreError> {
        self.with("a sweep", |state| {
            // Both halves' conditions must hold before either applies, as in
            // a transaction.
            let shard = &state.shards[sweep.shard as usize];
            let mut removed = shard.clone();
            if !sweep.remove.apply(&mut removed) {
                return Swept::Changed(expiry_in(shard, sweep));
            }
            if !plan_release(sweep.release).apply(&mut state.count) {
                return Swept::Refused;
            }
            state.shards[sweep.shard as usize] = removed;
            Swept::Applied
        })
    }
}

/// The ledger in a DynamoDB table every node of the fleet shares.
///
/// Each operation is one request: an update is one `UpdateItem` with its
/// checks as the condition expression and no read first; a refresh is one
/// `BatchGetItem` of every item; a sweep is one `TransactWriteItems` of two
/// updates. Reads are strongly consistent, so a view a node has just read is
/// the item as stored.
///
/// An update that meets a sweep's transaction is refused and sent again here,
/// because the SDK doesn't: the table answers, so the ledger must not take it
/// as out of reach.
#[derive(Clone, Debug)]
pub(crate) struct DynamoDbLedgerStore {
    client: Client,
    table: String,
    rate_key: String,
    count_key: String,
    shard_keys: Vec<String>,
}

impl DynamoDbLedgerStore {
    /// The store over `table`, for the DSQL cluster at `endpoint`.
    pub(crate) fn new(client: Client, table: impl Into<String>, endpoint: &str) -> Self {
        Self {
            client,
            table: table.into(),
            rate_key: format!("{RATE_KEY_PREFIX}{endpoint}"),
            count_key: format!("{COUNT_KEY_PREFIX}{endpoint}"),
            shard_keys: (0..NODE_SHARDS)
                .map(|shard| format!("{SHARD_KEY_PREFIX}{endpoint}#{shard}"))
                .collect(),
        }
    }

    fn error(&self, operation: &'static str, reason: impl fmt::Display) -> LedgerStoreError {
        LedgerStoreError::new(&self.table, operation, reason)
    }

    fn key(value: &str) -> AttributeValue {
        AttributeValue::S(value.to_owned())
    }

    /// Wait for an answer of the table, for [`CALL_LIMIT`] at most.
    ///
    /// A write that is given up may still apply. To the ledger that is a write
    /// whose answer was lost.
    async fn answer<T>(
        &self,
        operation: &'static str,
        call: impl Future<Output = T>,
    ) -> Result<T, LedgerStoreError> {
        tokio::time::timeout(CALL_LIMIT, call)
            .await
            .map_err(|_| self.error(operation, format!("no answer within {CALL_LIMIT:?}")))
    }

    async fn update<F: Field>(
        &self,
        key: &str,
        update: &Update<F>,
    ) -> Result<Written<F>, LedgerStoreError> {
        let rendered = Rendered::update(update)
            .ok_or_else(|| self.error("an update", "the update changes nothing"))?;
        let request = self
            .client
            .update_item()
            .table_name(&self.table)
            .key(KEY, Self::key(key))
            .update_expression(rendered.update)
            .set_condition_expression(rendered.condition)
            .set_expression_attribute_names(Some(rendered.names.names))
            .set_expression_attribute_values(rendered.names.values.non_empty())
            .return_values(ReturnValue::AllNew)
            .return_values_on_condition_check_failure(ReturnValuesOnConditionCheckFailure::AllOld);
        let answer = self.answer("an update", send_past_transactions(request));
        let (applied, attributes) = match answer.await? {
            Ok(output) => (true, output.attributes),
            Err(error) => match condition_failure(&error) {
                Some(stored) => (false, stored),
                None => return Err(self.error("an update", DisplayErrorContext(error))),
            },
        };
        let item =
            parse_item(attributes.as_ref()).map_err(|reason| self.error("an update", reason))?;
        Ok(Written { applied, item })
    }

    /// Ask for every key again until none is left unprocessed.
    async fn batch_read(
        &self,
        keys: Vec<HashMap<String, AttributeValue>>,
    ) -> Result<HashMap<String, HashMap<String, AttributeValue>>, LedgerStoreError> {
        let mut found = HashMap::new();
        let mut pending = keys;
        for _ in 0..BATCH_READ_ATTEMPTS {
            if pending.is_empty() {
                return Ok(found);
            }
            let request = KeysAndAttributes::builder()
                .set_keys(Some(pending))
                .consistent_read(true)
                .build()
                .map_err(|error| self.error("a read", error))?;
            let output = self
                .client
                .batch_get_item()
                .request_items(&self.table, request)
                .send()
                .await
                .map_err(|error| self.error("a read", DisplayErrorContext(error)))?;
            for item in output
                .responses
                .and_then(|mut responses| responses.remove(&self.table))
                .unwrap_or_default()
            {
                if let Some(AttributeValue::S(key)) = item.get(KEY) {
                    found.insert(key.clone(), item);
                }
            }
            pending = output
                .unprocessed_keys
                .and_then(|mut unprocessed| unprocessed.remove(&self.table))
                .map(|left| left.keys)
                .unwrap_or_default();
        }
        if pending.is_empty() {
            Ok(found)
        } else {
            Err(self.error(
                "a read",
                format!(
                    "{} items were still unprocessed after {BATCH_READ_ATTEMPTS} attempts",
                    pending.len()
                ),
            ))
        }
    }
}

#[async_trait]
impl LedgerStore for DynamoDbLedgerStore {
    fn location(&self) -> &str {
        &self.table
    }

    async fn read(&self) -> Result<Snapshot, LedgerStoreError> {
        let keys = std::iter::once(&self.rate_key)
            .chain(std::iter::once(&self.count_key))
            .chain(&self.shard_keys)
            .map(|key| HashMap::from([(KEY.to_owned(), Self::key(key))]))
            .collect();
        let found = self.answer("a read", self.batch_read(keys)).await??;
        let parse = |reason| self.error("a read", reason);
        Ok(Snapshot {
            rate: parse_item(found.get(&self.rate_key)).map_err(parse)?,
            count: parse_item(found.get(&self.count_key)).map_err(parse)?,
            shards: self
                .shard_keys
                .iter()
                .map(|key| parse_shard(found.get(key)).map_err(parse))
                .collect::<Result<_, _>>()?,
        })
    }

    async fn read_rate(&self) -> Result<RateItem, LedgerStoreError> {
        let request = self
            .client
            .get_item()
            .table_name(&self.table)
            .key(KEY, Self::key(&self.rate_key))
            .consistent_read(true);
        let output = self
            .answer("a read", request.send())
            .await?
            .map_err(|error| self.error("a read", DisplayErrorContext(error)))?;
        parse_item(output.item.as_ref()).map_err(|reason| self.error("a read", reason))
    }

    async fn update_rate(
        &self,
        update: &Update<RateField>,
    ) -> Result<Written<RateField>, LedgerStoreError> {
        self.update(&self.rate_key, update).await
    }

    async fn update_count(
        &self,
        update: &Update<CountField>,
    ) -> Result<Written<CountField>, LedgerStoreError> {
        self.update(&self.count_key, update).await
    }

    async fn update_entry(&self, change: EntryUpdate) -> Result<bool, LedgerStoreError> {
        let key = &self.shard_keys[shard_of(change.node()) as usize];
        let entry = EntryExpression::new(change);
        let request = self
            .client
            .update_item()
            .table_name(&self.table)
            .key(KEY, Self::key(key))
            .update_expression(entry.update)
            .condition_expression(entry.condition)
            .set_expression_attribute_names(Some(entry.names.names))
            .set_expression_attribute_values(entry.names.values.non_empty());
        let answer = self.answer("an entry update", send_past_transactions(request));
        match answer.await? {
            Ok(_) => Ok(true),
            Err(error) if condition_failure(&error).is_some() => Ok(false),
            Err(error) => Err(self.error("an entry update", DisplayErrorContext(error))),
        }
    }

    async fn sweep(&self, sweep: &Sweep) -> Result<Swept, LedgerStoreError> {
        let entry = EntryExpression::new(sweep.remove);
        let remove = DynamoDbUpdate::builder()
            .table_name(&self.table)
            .key(KEY, Self::key(&self.shard_keys[sweep.shard as usize]))
            .update_expression(entry.update)
            .condition_expression(entry.condition)
            .set_expression_attribute_names(Some(entry.names.names))
            .set_expression_attribute_values(entry.names.values.non_empty())
            .return_values_on_condition_check_failure(ReturnValuesOnConditionCheckFailure::AllOld)
            .build()
            .map_err(|error| self.error("a sweep", error))?;
        let release = Rendered::update(&plan_release(sweep.release))
            .ok_or_else(|| self.error("a sweep", "the update changes nothing"))?;
        let release = DynamoDbUpdate::builder()
            .table_name(&self.table)
            .key(KEY, Self::key(&self.count_key))
            .update_expression(release.update)
            .set_condition_expression(release.condition)
            .set_expression_attribute_names(Some(release.names.names))
            .set_expression_attribute_values(release.names.values.non_empty())
            .build()
            .map_err(|error| self.error("a sweep", error))?;
        let request = self
            .client
            .transact_write_items()
            .transact_items(TransactWriteItem::builder().update(remove).build())
            .transact_items(TransactWriteItem::builder().update(release).build());
        let error = match self.answer("a sweep", request.send()).await? {
            Ok(_) => return Ok(Swept::Applied),
            Err(error) => error,
        };
        let Some(TransactWriteItemsError::TransactionCanceledException(cancelled)) =
            error.as_service_error()
        else {
            return Err(self.error("a sweep", DisplayErrorContext(error)));
        };
        // A cancelled transaction gives one reason for each of its updates, in
        // their order, so the entry's comes first. A failed condition brings the
        // item as stored, and no item when there is none.
        match cancelled.cancellation_reasons().first() {
            Some(reason) if reason.code() == Some(CONDITION_FAILED) => parse_shard(reason.item())
                .map(|shard| Swept::Changed(expiry_in(&shard, sweep)))
                .map_err(|reason| self.error("a sweep", reason)),
            _ => Ok(Swept::Refused),
        }
    }
}

/// The expiry that the entry `sweep` names has in its `shard`, if it is there.
fn expiry_in(shard: &ShardItem, sweep: &Sweep) -> Option<i64> {
    shard
        .entries
        .get(&sweep.remove.node())
        .map(|entry| entry.expires_us)
}

/// Send an update, and again while a transaction on its item refuses it. The
/// refused try changed nothing, so the next one here can't apply the update a
/// second time.
///
/// That says nothing about a try whose answer is lost. The SDK sends such a try
/// again itself, and an addition that had already applied then applies twice, or
/// its condition now fails. The ledger's later refreshes find what that leaves
/// wrong in the count and correct it.
async fn send_past_transactions(
    request: UpdateItemFluentBuilder,
) -> Result<UpdateItemOutput, Box<SdkError<UpdateItemError>>> {
    let mut longest = CONFLICT_PAUSE;
    for _ in 1..CONFLICT_ATTEMPTS {
        match request.clone().send().await {
            Err(error)
                if error
                    .as_service_error()
                    .is_some_and(UpdateItemError::is_transaction_conflict_exception) =>
            {
                back_off(&mut longest).await;
            }
            answer => return answer.map_err(Box::new),
        }
    }
    request.send().await.map_err(Box::new)
}

/// The item a failed condition returned, when that is why `error` failed.
fn condition_failure(
    error: &SdkError<UpdateItemError>,
) -> Option<Option<HashMap<String, AttributeValue>>> {
    match error.as_service_error() {
        Some(UpdateItemError::ConditionalCheckFailedException(failed)) => Some(failed.item.clone()),
        _ => None,
    }
}

/// Expression attribute names and values, numbered as they are added.
#[derive(Default)]
struct Names {
    names: HashMap<String, String>,
    values: Values,
}

#[derive(Default)]
struct Values(HashMap<String, AttributeValue>);

impl Values {
    /// DynamoDB refuses an empty map of values.
    fn non_empty(self) -> Option<HashMap<String, AttributeValue>> {
        (!self.0.is_empty()).then_some(self.0)
    }
}

impl Names {
    fn name(&mut self, attribute: &str) -> String {
        // Every attribute goes through a name: `level`, `limit` and `step`
        // are among DynamoDB's reserved words.
        if let Some((placeholder, _)) = self.names.iter().find(|(_, name)| *name == attribute) {
            return placeholder.clone();
        }
        let placeholder = format!("#a{}", self.names.len());
        self.names.insert(placeholder.clone(), attribute.to_owned());
        placeholder
    }

    fn number(&mut self, value: i64) -> String {
        let placeholder = format!(":v{}", self.values.0.len());
        self.values.0.insert(placeholder.clone(), number(value));
        placeholder
    }

    fn value(&mut self, value: AttributeValue) -> String {
        let placeholder = format!(":v{}", self.values.0.len());
        self.values.0.insert(placeholder.clone(), value);
        placeholder
    }
}

/// An [`Update`] as one `UpdateItem`'s expressions.
struct Rendered {
    update: String,
    condition: Option<String>,
    names: Names,
}

impl Rendered {
    /// The expressions, or `None` for an update with no effects, which the
    /// policy never builds and `UpdateItem` cannot express.
    fn update<F: Field>(update: &Update<F>) -> Option<Self> {
        if update.effects.is_empty() {
            return None;
        }
        let mut names = Names::default();
        let conditions: Vec<String> = update
            .checks
            .iter()
            .map(|check| Self::check(&mut names, *check))
            .collect();
        let sets: Vec<String> = update
            .effects
            .iter()
            .map(|effect| match *effect {
                Effect::Set(field, value) => {
                    let name = names.name(field.attribute());
                    let value = names.number(value);
                    format!("{name} = {value}")
                }
                Effect::Add(field, value) => {
                    // A missing attribute adds to its missing value, as
                    // `Update::apply` does.
                    let name = names.name(field.attribute());
                    let missing = names.number(field.missing());
                    let value = names.number(value);
                    format!("{name} = if_not_exists({name}, {missing}) + {value}")
                }
            })
            .collect();
        Some(Self {
            update: format!("SET {}", sets.join(", ")),
            condition: (!conditions.is_empty()).then(|| conditions.join(" AND ")),
            names,
        })
    }

    /// One check as a condition. DynamoDB evaluates any comparison on a
    /// missing attribute as false, where the ledger reads the attribute as its
    /// missing value; so wherever that value would pass, the condition also
    /// admits the attribute's absence.
    fn check<F: Field>(names: &mut Names, check: Check<F>) -> String {
        let field = check.field();
        let name = names.name(field.attribute());
        let comparison = match check {
            Check::Present(_) => return format!("attribute_exists({name})"),
            Check::Absent(_) => return format!("attribute_not_exists({name})"),
            Check::Equals(_, value) => format!("{name} = {}", names.number(value)),
            Check::AtLeast(_, value) => format!("{name} >= {}", names.number(value)),
            Check::Below(_, value) => format!("{name} < {}", names.number(value)),
            Check::Within(_, low, high) if low > high => {
                // An empty range holds on nothing; `BETWEEN` would refuse it.
                return format!("(attribute_exists({name}) AND attribute_not_exists({name}))");
            }
            Check::Within(_, low, high) => {
                let low = names.number(low);
                let high = names.number(high);
                format!("{name} BETWEEN {low} AND {high}")
            }
        };
        if check.holds_on(field.missing(), false) {
            format!("(attribute_not_exists({name}) OR {comparison})")
        } else {
            comparison
        }
    }
}

/// An [`EntryUpdate`] as one update's expressions. Each entry is its own
/// attribute, `n_{node}`, a map, so registering one needs no map to exist
/// first.
struct EntryExpression {
    update: String,
    condition: String,
    names: Names,
}

impl EntryExpression {
    fn new(change: EntryUpdate) -> Self {
        let mut names = Names::default();
        let entry = names.name(&entry_attribute(change.node()));
        let (update, condition) = match change {
            EntryUpdate::Renew(stored) => {
                let value = names.value(entry_value(&stored));
                (
                    format!("SET {entry} = {value}"),
                    format!("attribute_exists({entry})"),
                )
            }
            EntryUpdate::Register(stored) => {
                let value = names.value(entry_value(&stored));
                (
                    format!("SET {entry} = {value}"),
                    format!("attribute_not_exists({entry})"),
                )
            }
            EntryUpdate::Remove { expires_us, .. } => {
                let expiry = names.name("x");
                let value = names.number(expires_us);
                (
                    format!("REMOVE {entry}"),
                    format!("{entry}.{expiry} = {value}"),
                )
            }
        };
        Self {
            update,
            condition,
            names,
        }
    }
}

fn number(value: i64) -> AttributeValue {
    AttributeValue::N(value.to_string())
}

fn entry_attribute(node: NodeId) -> String {
    format!("{ENTRY_PREFIX}{}", node.raw())
}

fn entry_value(entry: &NodeEntry) -> AttributeValue {
    AttributeValue::M(HashMap::from([
        ("a".to_owned(), number(i64::from(entry.allocation))),
        ("h".to_owned(), number(i64::from(entry.usage.held))),
        ("u".to_owned(), number(i64::from(entry.usage.in_use))),
        ("w".to_owned(), number(i64::from(entry.usage.waiting))),
        ("p".to_owned(), number(i64::from(entry.usage.peak))),
        ("m".to_owned(), number(i64::from(entry.usage.most))),
        ("x".to_owned(), number(entry.expires_us)),
    ]))
}

fn parse_number(value: &AttributeValue) -> Option<i64> {
    value.as_n().ok()?.parse().ok()
}

/// The item's ledger attributes; anything else on it (the key) is ignored.
fn parse_item<F: Field>(
    attributes: Option<&HashMap<String, AttributeValue>>,
) -> Result<Item<F>, String> {
    let mut item = Item::default();
    let Some(attributes) = attributes else {
        return Ok(item);
    };
    for field in F::ALL {
        if let Some(value) = attributes.get(field.attribute()) {
            let value = parse_number(value)
                .ok_or_else(|| format!("attribute {} is not a whole number", field.attribute()))?;
            item.set(*field, value);
        }
    }
    Ok(item)
}

fn parse_shard(attributes: Option<&HashMap<String, AttributeValue>>) -> Result<ShardItem, String> {
    let mut shard = ShardItem::default();
    for (attribute, value) in attributes.into_iter().flatten() {
        let Some(raw) = attribute.strip_prefix(ENTRY_PREFIX) else {
            continue;
        };
        let malformed = || format!("node entry {attribute} is malformed");
        let node = raw
            .parse()
            .ok()
            .and_then(NodeId::from_raw)
            .ok_or_else(malformed)?;
        let map = value.as_m().map_err(|_| malformed())?;
        let field = |name: &str| map.get(name).and_then(parse_number).ok_or_else(malformed);
        let count = |name: &str| {
            field(name).and_then(|value| u32::try_from(value).map_err(|_| malformed()))
        };
        shard.entries.insert(
            node,
            NodeEntry {
                node,
                allocation: count("a")?,
                usage: NodeUse {
                    held: count("h")?,
                    in_use: count("u")?,
                    waiting: count("w")?,
                    peak: count("p")?,
                    // A node of an earlier version writes no maximum: it
                    // counts as one its process does not bound.
                    most: match map.get("m") {
                        Some(_) => count("m")?,
                        None => u32::MAX,
                    },
                },
                expires_us: field("x")?,
            },
        );
    }
    Ok(shard)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_check_admits_absence_exactly_where_the_missing_value_passes() {
        let mut names = Names::default();
        // `pause_until_us` reads 0 when missing, so `= 0` holds on absence.
        assert_eq!(
            Rendered::check(&mut names, Check::Equals(RateField::PauseUntil, 0)),
            "(attribute_not_exists(#a0) OR #a0 = :v0)"
        );
        // `tat_us` reads as long ago when missing: `< now` holds on absence,
        // `BETWEEN now AND later` does not.
        assert_eq!(
            Rendered::check(&mut names, Check::Below(RateField::Arrival, 5)),
            "(attribute_not_exists(#a1) OR #a1 < :v1)"
        );
        assert_eq!(
            Rendered::check(&mut names, Check::Within(RateField::Arrival, 5, 9)),
            "#a1 BETWEEN :v2 AND :v3"
        );
        assert_eq!(
            Rendered::check(&mut names, Check::Absent(CountField::Ceiling)),
            "attribute_not_exists(#a2)"
        );
    }

    #[test]
    fn an_addition_reads_a_missing_attribute_as_its_missing_value() {
        let update = Update::new().effect(Effect::Add(CountField::Unallocated, -3));
        let rendered = Rendered::update(&update).expect("the update has an effect");
        assert_eq!(rendered.update, "SET #a0 = if_not_exists(#a0, :v0) + :v1");
        assert_eq!(rendered.condition, None);
        assert_eq!(rendered.names.values.0.get(":v0"), Some(&number(0)));
    }

    #[test]
    fn an_entry_round_trips_through_its_attribute() {
        let node = NodeId::from_raw(42).expect("positive");
        let entry = NodeEntry {
            node,
            allocation: 7,
            usage: NodeUse {
                held: 6,
                in_use: 2,
                waiting: 1,
                peak: 5,
                most: 40,
            },
            expires_us: 1_800_000_000_000_000,
        };
        let attributes = HashMap::from([
            (KEY.to_owned(), AttributeValue::S("ignored".to_owned())),
            (entry_attribute(node), entry_value(&entry)),
        ]);
        let shard = parse_shard(Some(&attributes)).expect("the entry parses");
        assert_eq!(shard.entries.get(&node), Some(&entry));
    }
}
