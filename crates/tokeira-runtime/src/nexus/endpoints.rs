//! What one node knows of the cluster's Nexus endpoints.
//!
//! The rows in the store are the authority, and any node can change them. A node
//! reads an endpoint when a call names it, and then uses what it read for at most
//! two seconds. It never keeps that an endpoint doesn't exist. This gives callers
//! three things:
//!
//! - A new endpoint works on every node at once.
//! - An update or a delete reaches every other node within that time, and the
//!   node that made it uses the new state at once.
//! - Nothing is read when a node starts, however many endpoints there are.
//!
//! v1.32.0 has each host follow the whole table with a long poll instead. A host
//! that hasn't heard of an endpoint yet answers `NOT_FOUND`, and the workflow task
//! that names it fails (`common/nexus/endpoint_registry.go:150-171,224-268 @
//! v1.32.0`). Reading on demand costs at most one statement for each endpoint in
//! use, each two seconds, on each node.
//!
//! After an upgrade from 0.9.1 endpoints are missing until an operator has created
//! them again. [`NexusEndpointRegistry::known_to_wait`] says which operations wait
//! for that. The breakers of the outbound driver hold them and pace the looks.

use std::{
    collections::HashMap,
    sync::{Arc, Mutex, MutexGuard, OnceLock, Weak},
    time::Duration,
};

use anyhow::{Result, anyhow};
use time::OffsetDateTime;
use tokeira_storage::{
    InMemoryStore, NexusEndpointRecord, NexusEndpointSpec, NexusEndpointSpecTarget,
    NexusEndpointStore, NexusEndpointStoreError,
};
use tokeira_types::{NamespaceId, TaskQueueName};
use tokio::{sync::OnceCell, time::Instant};

use super::{EndpointTarget, NexusEndpointConfig, SystemNexusHandler};

/// How long a node uses what it has read of an endpoint, counted from the moment
/// the read began. After it the node reads again. If the store doesn't answer
/// then, the lookup fails: an older entry is never used, because nobody could say
/// for how long a deleted endpoint would go on being called.
const ENDPOINT_VIEW_AGE: Duration = Duration::from_secs(2);

/// The store didn't answer when a node looked for an endpoint, so nobody knows
/// whether it exists. That isn't "not found": the caller has to try again.
///
/// Lookups that shared one read get the same error.
#[derive(Clone, Debug, thiserror::Error)]
#[error("Nexus endpoint lookup failed: {0:#}")]
pub struct NexusEndpointLookupError(Arc<anyhow::Error>);

impl NexusEndpointLookupError {
    /// What the store said.
    #[must_use]
    pub fn cause(&self) -> &anyhow::Error {
        &self.0
    }
}

fn unanswered(error: NexusEndpointStoreError) -> NexusEndpointLookupError {
    NexusEndpointLookupError(Arc::new(match error {
        NexusEndpointStoreError::Store(cause) => cause,
        refused => refused.into(),
    }))
}

type Answer = Result<Option<Arc<NexusEndpointRecord>>, NexusEndpointLookupError>;

/// What a node has read of [`NexusEndpointStore::complete_since`].
#[derive(Clone, Copy, Debug)]
enum Complete {
    /// The answer, which never changes again.
    Since(OffsetDateTime),
    /// There was none yet at this time of the node's clock.
    NotAt(OffsetDateTime),
}

impl Complete {
    /// Whether an operation of this time is older than the complete endpoints.
    /// `None` means that only the store can say it.
    fn is_after(self, scheduled_at: OffsetDateTime) -> Option<bool> {
        match self {
            Self::Since(since) => Some(scheduled_at < since),
            Self::NotAt(then) => (scheduled_at <= then).then_some(true),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
enum Lookup {
    Name(String),
    Id(String),
}

/// One read of the store, under way or finished, for all who look for the same
/// endpoint. If the caller that runs it goes away, another one of them runs it.
#[derive(Debug)]
struct EndpointRead {
    /// Its place among all reads that this node began.
    number: u64,
    began: Instant,
    answer: OnceCell<Answer>,
}

impl EndpointRead {
    fn is_young(&self, now: Instant) -> bool {
        now.saturating_duration_since(self.began) < ENDPOINT_VIEW_AGE
    }

    /// Whether a lookup can use this read. The lookup came when the node had begun
    /// `begun_before` reads.
    ///
    /// A read that takes longer than the view's age gets no further waiters, so
    /// one that hangs holds up only those who already wait for it. An answer
    /// without an endpoint serves only lookups that are older than the read: they
    /// waited for the one before it.
    fn serves(&self, now: Instant, begun_before: u64) -> bool {
        self.is_young(now)
            && (matches!(self.answer.get(), None | Some(Ok(Some(_)))) || self.number > begun_before)
    }
}

#[derive(Debug, Default)]
struct EndpointView {
    reads: HashMap<Lookup, Arc<EndpointRead>>,
    /// How many reads this node has begun.
    begun: u64,
    next_sweep: Option<Instant>,
    /// Unknown until an operation has met a missing endpoint.
    complete: Option<Complete>,
}

impl EndpointView {
    /// The read that serves `lookup`, or a new one.
    fn read(&mut self, lookup: &Lookup, begun_before: u64) -> Arc<EndpointRead> {
        let now = Instant::now();
        // Names come from workers' commands, so those that nobody asks for again
        // must not add up.
        if self.next_sweep.is_none_or(|at| now >= at) {
            self.reads.retain(|_, read| read.is_young(now));
            self.next_sweep = Some(now + ENDPOINT_VIEW_AGE);
        }
        if let Some(read) = self
            .reads
            .get(lookup)
            .filter(|read| read.serves(now, begun_before))
        {
            return read.clone();
        }
        self.begun += 1;
        let read = Arc::new(EndpointRead {
            number: self.begun,
            began: now,
            answer: OnceCell::new(),
        });
        self.reads.insert(lookup.clone(), read.clone());
        read
    }
}

/// Drops everything that was read before a change, when the change ends. That
/// covers a call that failed or was given up as well, since the store may have
/// made the change all the same. A read that began before the change is no longer
/// in the view, so its answer isn't kept.
struct ForgetAfterChange<'a>(&'a NexusEndpointRegistry);

impl Drop for ForgetAfterChange<'_> {
    fn drop(&mut self) {
        self.0.view().reads.clear();
    }
}

/// A node's lookups of Nexus endpoints, and the one way for it to change them.
///
/// Clones share one view.
#[derive(Clone)]
pub struct NexusEndpointRegistry {
    // The service holds the runtime. A strong reference here would keep
    // every lane alive after shutdown.
    system: Arc<OnceLock<Weak<dyn SystemNexusHandler>>>,
    store: Arc<dyn NexusEndpointStore>,
    view: Arc<Mutex<EndpointView>>,
}

// Manual impl: composed of trait objects with no `Debug` bound.
impl std::fmt::Debug for NexusEndpointRegistry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NexusEndpointRegistry")
            .finish_non_exhaustive()
    }
}

impl Default for NexusEndpointRegistry {
    /// A registry without endpoints, over a memory store of its own.
    fn default() -> Self {
        Self::new(Arc::new(InMemoryStore::default()))
    }
}

impl NexusEndpointRegistry {
    /// Look endpoints up in `store`. A node has one registry: what a second one
    /// changes, this one would hear of only when its own view ends.
    pub fn new(store: Arc<dyn NexusEndpointStore>) -> Self {
        Self {
            store,
            system: Arc::default(),
            view: Arc::default(),
        }
    }

    /// Bind the node's workflow service once, after runtime construction.
    /// The service owner must keep it alive for the lifetime of the node.
    pub fn attach_system(&self, handler: &Arc<dyn SystemNexusHandler>) -> Result<()> {
        self.system
            .set(Arc::downgrade(handler))
            .map_err(|_| anyhow!("system Nexus handler already attached"))
    }

    pub(crate) fn system(&self) -> Result<Arc<dyn SystemNexusHandler>> {
        self.system
            .get()
            .and_then(Weak::upgrade)
            .ok_or_else(|| anyhow!("system Nexus handler is unavailable"))
    }

    /// The stored endpoints without the node's view, for an administrator who has
    /// to see each finished change at once.
    #[must_use]
    pub fn store(&self) -> &dyn NexusEndpointStore {
        self.store.as_ref()
    }

    /// [`NexusEndpointStore::create`]. This node uses the endpoint at once.
    pub async fn create(
        &self,
        spec: NexusEndpointSpec,
        now_unix_nanos: i64,
    ) -> Result<NexusEndpointRecord, NexusEndpointStoreError> {
        let _forget = ForgetAfterChange(self);
        self.store.create(spec, now_unix_nanos).await
    }

    /// [`NexusEndpointStore::update`]. This node uses the new state at once, and
    /// each other node within two seconds.
    pub async fn update(
        &self,
        id: &str,
        expected_version: i64,
        spec: NexusEndpointSpec,
        now_unix_nanos: i64,
    ) -> Result<NexusEndpointRecord, NexusEndpointStoreError> {
        let _forget = ForgetAfterChange(self);
        self.store
            .update(id, expected_version, spec, now_unix_nanos)
            .await
    }

    /// [`NexusEndpointStore::delete`]. This node stops using the endpoint at once,
    /// and each other node within two seconds.
    pub async fn delete(&self, id: &str) -> Result<(), NexusEndpointStoreError> {
        let _forget = ForgetAfterChange(self);
        self.store.delete(id).await
    }

    /// Where calls to the endpoint with this name go, or `None` if there is none.
    pub async fn resolve(
        &self,
        endpoint_name: &str,
    ) -> Result<Option<NexusEndpointConfig>, NexusEndpointLookupError> {
        let found = self.find(Lookup::Name(endpoint_name.to_owned())).await?;
        Ok(found.as_deref().and_then(config))
    }

    /// Where calls to the endpoint with this ID go, whatever its name is now, or
    /// `None` if there is none.
    pub(crate) async fn resolve_id(
        &self,
        id: &str,
    ) -> Result<Option<NexusEndpointConfig>, NexusEndpointLookupError> {
        let found = self.find(Lookup::Id(id.to_owned())).await?;
        Ok(found.as_deref().and_then(config))
    }

    /// The endpoint with this ID, or `None` if there is none.
    pub async fn endpoint(
        &self,
        id: &str,
    ) -> Result<Option<Arc<NexusEndpointRecord>>, NexusEndpointLookupError> {
        self.find(Lookup::Id(id.to_owned())).await
    }

    /// Whether an operation that was scheduled at this time waits for its endpoint
    /// if there is none, as far as this node knows. It asks nobody, so it says
    /// `false` as well when no operation has met a missing endpoint here.
    ///
    /// At v1.32.0 a missing endpoint fails the operation for good, and here too
    /// for an operation that was scheduled when the stored endpoints were
    /// complete. An older one waits. Its endpoint was in the memory of a 0.9.1
    /// node, and an operator can create it only once a node of this release runs.
    /// That node drives such operations within seconds of its start, so without
    /// the wait each upgrade would fail them.
    #[must_use]
    pub fn known_to_wait(&self, scheduled_at: OffsetDateTime) -> bool {
        self.view()
            .complete
            .and_then(|complete| complete.is_after(scheduled_at))
            .unwrap_or(false)
    }

    /// The same for an operation that has just met a missing endpoint, with a look
    /// into the store if this node doesn't know it yet. `now` is from before that.
    pub(crate) async fn waits_if_missing(
        &self,
        scheduled_at: OffsetDateTime,
        now: OffsetDateTime,
    ) -> Result<bool, NexusEndpointLookupError> {
        let known = self.view().complete;
        if let Some(waits) = known.and_then(|complete| complete.is_after(scheduled_at)) {
            return Ok(waits);
        }
        let since = self.store.complete_since().await.map_err(unanswered)?;
        let mut view = self.view();
        let Some(since) = since else {
            // Another look can have met the end while this one was under way, or
            // have begun later.
            let newer = match view.complete {
                Some(Complete::Since(_)) => true,
                Some(Complete::NotAt(then)) => then > now,
                None => false,
            };
            if !newer {
                view.complete = Some(Complete::NotAt(now));
            }
            return Ok(true);
        };
        view.complete = Some(Complete::Since(since));
        Ok(scheduled_at < since)
    }

    fn view(&self) -> MutexGuard<'_, EndpointView> {
        self.view.lock().expect("Nexus endpoint view lock poisoned")
    }

    async fn find(&self, lookup: Lookup) -> Answer {
        let begun_before = self.view().begun;
        loop {
            let read = self.view().read(&lookup, begun_before);
            let answer = read.answer.get_or_init(|| self.ask(&lookup)).await.clone();
            // A read that began before this lookup can have missed an endpoint
            // that was made in between, and its maker may already know that it
            // exists. Only a read that began later can say that there is none.
            // Every lookup that waited here shares that second read as well.
            if !matches!(answer, Ok(None)) || read.number > begun_before {
                return answer;
            }
        }
    }

    async fn ask(&self, lookup: &Lookup) -> Answer {
        let found = match lookup {
            Lookup::Name(name) => self.store.find_by_name(name).await,
            Lookup::Id(id) => match self.store.get(id).await {
                Err(NexusEndpointStoreError::NotFound(_)) => Ok(None),
                found => found.map(Some),
            },
        };
        found.map(|record| record.map(Arc::new)).map_err(unanswered)
    }
}

/// The stored endpoint as dispatch uses it. A namespace ID that isn't a UUID names
/// no namespace, so nothing can be sent there and the endpoint counts as missing.
fn config(stored: &NexusEndpointRecord) -> Option<NexusEndpointConfig> {
    let target = match &stored.spec.target {
        NexusEndpointSpecTarget::External { url } => EndpointTarget::External {
            address: url.clone(),
        },
        NexusEndpointSpecTarget::Worker {
            namespace_id,
            task_queue,
            ..
        } => EndpointTarget::Worker {
            namespace_id: NamespaceId(uuid::Uuid::parse_str(namespace_id).ok()?),
            task_queue: TaskQueueName(task_queue.clone()),
        },
    };
    Some(NexusEndpointConfig {
        id: stored.id.clone(),
        name: stored.spec.name.clone(),
        target,
    })
}

#[cfg(test)]
mod tests;
