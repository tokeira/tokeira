//! Limits how many calls to the workers of one endpoint a caller's namespace keeps open.
//!
//! Every open call holds the operation's input in memory here and at the queue's home.
//! The limit also spares the operations behind it. Without workers each call fails when
//! its time is over, and the delay before the next one grows up to an hour. An operation
//! that waits for a place has made no attempt, so it starts soon after a worker comes.

use std::{
    collections::HashMap,
    fmt,
    sync::{Arc, Mutex, MutexGuard},
};

use tokeira_types::NamespaceId;
use tokio::time::Instant;

/// Starts, and as many cancels, that a node keeps open at once for each namespace and
/// endpoint (`common/dynamicconfig/constants.go:2363-2372` and
/// `service/history/queues/grouper.go:41-57 @ v1.32.0`).
pub(crate) const OPEN_CALLS: usize = 100;

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct Destination {
    caller: NamespaceId,
    endpoint: String,
    cancel: bool,
}

/// The open calls of one node, over all its shards.
#[derive(Clone, Debug, Default)]
pub(crate) struct WorkerCallPlaces(Arc<Mutex<Taken>>);

#[derive(Debug, Default)]
struct Taken {
    /// Never used twice, so a place that is given back late can't free another call's.
    next_id: u64,
    /// The taken places, each with the end of its call if that is known already.
    by_destination: HashMap<Destination, HashMap<u64, Option<Instant>>>,
}

impl Taken {
    /// A call is over when its time is, also if nobody has cleaned up after it yet. The
    /// record of a failed attempt can wait for storage, and the next call mustn't wait
    /// for that.
    fn is_full(&mut self, destination: &Destination) -> bool {
        let Some(places) = self.by_destination.get_mut(destination) else {
            return false;
        };
        let now = Instant::now();
        places.retain(|_, ends| ends.is_none_or(|ends| now < ends));
        places.len() >= OPEN_CALLS
    }
}

/// One of an endpoint's places. It is free again when this is dropped, or earlier at the
/// time given to [`Self::until`].
#[derive(Debug)]
pub(crate) struct WorkerCallPlace {
    places: WorkerCallPlaces,
    destination: Destination,
    id: u64,
}

/// All places of an operation's endpoint are taken. It remembers which endpoint that is,
/// so nobody has to read the run again to find out whether there is one now.
#[derive(Clone, Debug)]
pub(crate) struct NoPlace {
    places: WorkerCallPlaces,
    destination: Destination,
}

impl fmt::Display for NoPlace {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "endpoint {:?} has {OPEN_CALLS} open calls already",
            self.destination.endpoint
        )
    }
}

impl std::error::Error for NoPlace {}

impl WorkerCallPlaces {
    /// Take a place for a start, or for a cancel, of an operation at `endpoint`.
    pub(crate) fn take(
        &self,
        caller: NamespaceId,
        endpoint: &str,
        cancel: bool,
    ) -> Result<WorkerCallPlace, NoPlace> {
        self.take_at(Destination {
            caller,
            endpoint: endpoint.to_owned(),
            cancel,
        })
    }

    fn take_at(&self, destination: Destination) -> Result<WorkerCallPlace, NoPlace> {
        let mut taken = self.taken();
        if taken.is_full(&destination) {
            drop(taken);
            return Err(NoPlace {
                places: self.clone(),
                destination,
            });
        }
        let id = taken.next_id;
        taken.next_id += 1;
        taken
            .by_destination
            .entry(destination.clone())
            .or_default()
            .insert(id, None);
        drop(taken);
        Ok(WorkerCallPlace {
            places: self.clone(),
            destination,
            id,
        })
    }

    fn taken(&self) -> MutexGuard<'_, Taken> {
        self.0.lock().expect("Nexus places lock poisoned")
    }
}

impl NoPlace {
    /// Whether the endpoint still has no place.
    pub(crate) fn lasts(&self) -> bool {
        self.places.taken().is_full(&self.destination)
    }

    /// Take a place that has become free.
    pub(crate) fn take(&self) -> Option<WorkerCallPlace> {
        self.places.take_at(self.destination.clone()).ok()
    }
}

impl WorkerCallPlace {
    /// Whether this is a place for a start, or for a cancel, at `endpoint`.
    pub(crate) fn is_for(&self, caller: NamespaceId, endpoint: &str, cancel: bool) -> bool {
        let own = &self.destination;
        own.caller == caller && own.endpoint == endpoint && own.cancel == cancel
    }

    /// Give the place back at `ends`, when the time to answer the call is over.
    pub(crate) fn until(&self, ends: Instant) {
        if let Some(place) = self
            .places
            .taken()
            .by_destination
            .get_mut(&self.destination)
            .and_then(|places| places.get_mut(&self.id))
        {
            *place = Some(ends);
        }
    }
}

impl Drop for WorkerCallPlace {
    fn drop(&mut self) {
        let mut taken = self.places.taken();
        if let Some(places) = taken.by_destination.get_mut(&self.destination) {
            places.remove(&self.id);
            if places.is_empty() {
                taken.by_destination.remove(&self.destination);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use proptest::prelude::*;

    use super::*;

    fn namespace(id: u128) -> NamespaceId {
        NamespaceId(uuid::Uuid::from_u128(id))
    }

    fn fill(places: &WorkerCallPlaces) -> (Vec<WorkerCallPlace>, NoPlace) {
        let held = (0..OPEN_CALLS)
            .map(|_| places.take(namespace(1), "a", false).unwrap())
            .collect();
        let full = places.take(namespace(1), "a", false).unwrap_err();
        assert!(full.lasts());
        assert!(full.take().is_none());
        (held, full)
    }

    #[test]
    fn each_namespace_endpoint_and_kind_has_places_of_its_own() {
        let places = WorkerCallPlaces::default();
        let (mut held, full) = fill(&places);
        for (caller, endpoint, cancel) in [(1, "a", true), (1, "b", false), (2, "a", false)] {
            let place = places.take(namespace(caller), endpoint, cancel).unwrap();
            assert!(place.is_for(namespace(caller), endpoint, cancel));
            assert!(!place.is_for(namespace(1), "a", false));
        }

        held.pop();
        assert!(!full.lasts());
        held.push(full.take().unwrap());
        assert!(full.lasts());

        drop(held);
        assert!(places.taken().by_destination.is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn a_place_is_free_when_the_time_of_its_call_is_over() {
        let places = WorkerCallPlaces::default();
        let (held, full) = fill(&places);
        for place in &held {
            place.until(Instant::now() + Duration::from_secs(9));
        }
        tokio::time::advance(Duration::from_millis(8_999)).await;
        assert!(full.lasts());
        tokio::time::advance(Duration::from_millis(1)).await;
        let next: Vec<_> = std::iter::from_fn(|| full.take()).collect();
        assert_eq!(next.len(), OPEN_CALLS);

        // Late cleanup after the old calls frees no place of a new one.
        drop(held);
        assert!(full.lasts());
        drop(next);
        assert!(places.taken().by_destination.is_empty());
    }

    proptest! {
        // Feature: v132-nexus, Property 21: The limits hold, and a waiting worker is served beyond them
        #[test]
        fn an_endpoint_has_its_places_and_no_more(
            steps in prop::collection::vec((0usize..3, 0u8..3, 1usize..70), 1..24),
        ) {
            let places = WorkerCallPlaces::default();
            let mut open: [Vec<WorkerCallPlace>; 3] = Default::default();
            let mut over = Vec::new();
            for (endpoint, step, count) in steps {
                let open = &mut open[endpoint];
                for _ in 0..count {
                    match step {
                        // A worker has answered.
                        0 => drop(open.pop()),
                        // The time is over, and nobody has cleaned up yet.
                        1 => over.extend(open.pop().inspect(|call| call.until(Instant::now()))),
                        _ => {
                            let place = places.take(namespace(1), &endpoint.to_string(), false);
                            prop_assert_eq!(place.is_ok(), open.len() < OPEN_CALLS);
                            open.extend(place);
                        }
                    }
                }
            }
            drop((open, over));
            prop_assert!(places.taken().by_destination.is_empty());
        }
    }
}
