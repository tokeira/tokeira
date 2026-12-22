//! The request IDs that deleted schedules accepted.
//!
//! v1.32.0 keeps a deleted schedule's workflow, closed, until its namespace's
//! retention ends. It compares a request ID with those the workflow accepted before
//! it looks at whether the workflow is open
//! (service/history/api/signalworkflow/api.go:45-56 and
//! service/history/api/startworkflow/api.go:338-359 @ v1.32.0). A client whose answer
//! was lost can therefore repeat its request after somebody else has deleted the
//! schedule: the request succeeds, and a repeated create doesn't bring the schedule
//! back.
//!
//! Tokeira keeps only the IDs, and only for [`REMEMBERED_FOR`]. A client repeats a
//! request within seconds, and schedules that are created and deleted all day must not
//! fill the node's memory.

use std::collections::{HashMap, VecDeque};

use tokio::time::{Duration, Instant};

use super::{ScheduleInfo, ScheduleKey};

/// How long the requests of a deleted schedule are still recognized.
const REMEMBERED_FOR: Duration = Duration::from_secs(10 * 60);

/// What one deleted schedule accepted.
#[derive(Debug)]
struct Accepted {
    until: Instant,
    create: String,
    changes: VecDeque<String>,
}

/// The last deleted schedule under each ID that has no newer one.
///
/// Its lock is taken under the guard of the schedule's own entry, so that a request
/// finds either the schedule or what is left of it.
#[derive(Debug, Default)]
pub(super) struct DeletedSchedules {
    accepted: HashMap<ScheduleKey, Accepted>,
    /// When each deletion is forgotten, earliest first.
    expiry: VecDeque<(Instant, ScheduleKey)>,
}

impl DeletedSchedules {
    /// Keep what the schedule at `key` accepted. Each deletion clears those that have
    /// expired, so nothing has to visit them on a timer.
    pub(super) fn remember(&mut self, key: &ScheduleKey, info: &mut ScheduleInfo) {
        let now = Instant::now();
        while let Some((_, key)) = self.expiry.pop_front_if(|(until, _)| *until <= now) {
            // The ID may have been deleted again since, and is then kept longer.
            if self
                .accepted
                .get(&key)
                .is_some_and(|left| left.until <= now)
            {
                self.accepted.remove(&key);
            }
        }
        let until = now + REMEMBERED_FOR;
        let accepted = Accepted {
            until,
            create: std::mem::take(&mut info.create_request_id),
            changes: std::mem::take(&mut info.recent_requests),
        };
        self.accepted.insert(key.clone(), accepted);
        self.expiry.push_back((until, key.clone()));
    }

    /// Whether `request_id` created the schedule. An empty ID repeats nothing.
    pub(super) fn created(&self, key: &ScheduleKey, request_id: &str) -> bool {
        self.left(key)
            .is_some_and(|left| !request_id.is_empty() && left.create == request_id)
    }

    /// Whether the schedule accepted a patch or an update with this ID. It never
    /// recorded an empty one.
    pub(super) fn changed(&self, key: &ScheduleKey, request_id: &str) -> bool {
        self.left(key)
            .is_some_and(|left| left.changes.iter().any(|id| id == request_id))
    }

    /// A new schedule has taken the ID. Requests are compared with its own.
    pub(super) fn forget(&mut self, key: &ScheduleKey) {
        self.accepted.remove(key);
    }

    fn left(&self, key: &ScheduleKey) -> Option<&Accepted> {
        self.accepted
            .get(key)
            .filter(|left| Instant::now() < left.until)
    }
}
