//! Whether tasks can still reach a build ID of a task queue, for an enhanced
//! `DescribeTaskQueue` that asks.
//!
//! The answers are those of `reachabilityCalculator.run` with the default
//! settings (service/matching/reachability.go:109-156 @ v1.32.0). Assignment
//! and redirect rules play no part: Tokeira stores none, because the calls that
//! would write them are refused, as they are by default in `1.32.0`
//! (`frontend.workerVersioningRuleAPIs`,
//! common/dynamicconfig/constants.go:1169-1173 @ v1.32.0).
//!
//! Only a describe uses this module. A poll or a start neither reads the
//! answers nor shares a lock with them, so a slow visibility store delays
//! nothing but the describe.
//!
//! The caller authorizes the describe first and leaves out worker deployment
//! versions, which are not old-style build IDs.

use std::{
    collections::{HashMap, VecDeque},
    sync::{Arc, Mutex},
    time::Duration,
};

use tokeira_projection::{CountWorkflowExecutionsRequest, VisibilityApi, sql_string_literal};
use tokeira_proto::enums::BuildIdTaskReachability;
use tokeira_types::NamespaceId;
use tokio::time::Instant;

use crate::errors::{EdgeError, EdgeResult};

/// `matching.wv.reachabilityCacheOpenWFsTTL`
/// (common/dynamicconfig/constants.go:587-591 @ v1.32.0).
const OPEN_RUNS_LIFETIME: Duration = Duration::from_secs(60);
/// `matching.wv.reachabilityCacheClosedWFsTTL`
/// (common/dynamicconfig/constants.go:592-596 @ v1.32.0).
const CLOSED_RUNS_LIFETIME: Duration = Duration::from_secs(10 * 60);
/// `reachabilityCacheMaxSize`, for each of the two caches
/// (service/matching/reachability.go:27-29 @ v1.32.0).
const MAX_ANSWERS: usize = 10_000;
/// A longer query is answered but not kept. A build ID can be as long as a
/// request, so a limit on the number of answers alone would not bound memory.
const MAX_KEPT_QUERY_BYTES: usize = 4 * 1024;

/// The reachability of old-style build IDs, with the recent visibility answers
/// it was worked out from.
#[derive(Debug)]
pub(crate) struct TaskReachability {
    open_runs: RecentAnswers,
    closed_runs: RecentAnswers,
}

impl Default for TaskReachability {
    fn default() -> Self {
        Self {
            open_runs: RecentAnswers::new(OPEN_RUNS_LIFETIME),
            closed_runs: RecentAnswers::new(CLOSED_RUNS_LIFETIME),
        }
    }
}

impl TaskReachability {
    /// The reachability of `build_id` on `task_queue`, where the empty ID is the
    /// unversioned queue. The first step that applies decides, and a visibility
    /// failure fails the call rather than reporting less than was asked.
    pub(crate) async fn of_build_id(
        &self,
        visibility: &dyn VisibilityApi,
        namespace_id: NamespaceId,
        task_queue: &str,
        build_id: &str,
    ) -> EdgeResult<BuildIdTaskReachability> {
        // Without assignment rules every new run starts on the unversioned
        // queue, so it is reachable whatever runs exist. `1.32.0` also counts
        // runs without `BuildIds` as unversioned, but that query is written
        // only once a rule has taken the default away
        // (service/matching/reachability.go:118-121,197-214,243-271 @ v1.32.0).
        if build_id.is_empty() {
            return Ok(BuildIdTaskReachability::Reachable);
        }
        // The next step of `1.32.0` asks for a backlog, but always answers that
        // there is none (service/matching/reachability.go:192-195 @ v1.32.0).
        let query = |build_ids: String, status: &str| {
            format!(
                "TaskQueue = {} AND BuildIds IN ({}) AND ExecutionStatus {status} \"Running\"",
                sql_string_literal(task_queue),
                sql_string_literal(&build_ids),
            )
        };
        // An open run counts for the build ID it is assigned to now, and a
        // closed one for each it was ever processed by.
        let open = query(format!("assigned:{build_id}"), "=");
        if self
            .open_runs
            .any_run(visibility, namespace_id, open)
            .await?
        {
            return Ok(BuildIdTaskReachability::Reachable);
        }
        let closed = query(format!("versioned:{build_id}"), "!=");
        if self
            .closed_runs
            .any_run(visibility, namespace_id, closed)
            .await?
        {
            return Ok(BuildIdTaskReachability::ClosedWorkflowsOnly);
        }
        Ok(BuildIdTaskReachability::Unreachable)
    }
}

/// The namespace is part of the key, so no namespace is ever answered with
/// another's runs.
type Question = (NamespaceId, Arc<str>);

/// Whether any run matched each recent query, for one lifetime.
#[derive(Debug)]
struct RecentAnswers {
    lifetime: Duration,
    answers: Mutex<Answers>,
}

/// Both collections hold the same questions. Every answer lives equally long,
/// so the order of arrival is also the order of expiry.
#[derive(Debug, Default)]
struct Answers {
    by_question: HashMap<Question, (bool, Instant)>,
    oldest_first: VecDeque<Question>,
}

impl Answers {
    fn oldest_read_at(&self) -> Option<Instant> {
        let (_, read_at) = self.by_question.get(self.oldest_first.front()?)?;
        Some(*read_at)
    }

    fn drop_oldest(&mut self) {
        if let Some(oldest) = self.oldest_first.pop_front() {
            self.by_question.remove(&oldest);
        }
    }
}

impl RecentAnswers {
    fn new(lifetime: Duration) -> Self {
        Self {
            lifetime,
            answers: Mutex::default(),
        }
    }

    /// Failures are not kept, so the next describe reads again. Two describes
    /// that miss together both read, as in `1.32.0`: neither waits for the other
    /// (service/matching/reachability.go:316-340 @ v1.32.0).
    async fn any_run(
        &self,
        visibility: &dyn VisibilityApi,
        namespace_id: NamespaceId,
        query: String,
    ) -> EdgeResult<bool> {
        let question = (namespace_id, Arc::from(query.as_str()));
        if let Some(any) = self.recall(&question, Instant::now()) {
            return Ok(any);
        }
        let any = visibility
            .count_workflows(CountWorkflowExecutionsRequest {
                namespace: namespace_id.0.to_string(),
                query: Some(query),
            })
            .await
            .map_err(|error| {
                EdgeError::visibility_read(error, "CountWorkflowExecutions operation failed.")
            })?
            .total_count
            > 0;
        self.keep(question, any, Instant::now());
        Ok(any)
    }

    fn recall(&self, question: &Question, now: Instant) -> Option<bool> {
        let answers = self.answers.lock().expect("reachability answers poisoned");
        let (any, read_at) = answers.by_question.get(question)?;
        (!self.expired(*read_at, now)).then_some(*any)
    }

    fn keep(&self, question: Question, any: bool, now: Instant) {
        if question.1.len() > MAX_KEPT_QUERY_BYTES {
            return;
        }
        let mut answers = self.answers.lock().expect("reachability answers poisoned");
        while answers
            .oldest_read_at()
            .is_some_and(|read_at| self.expired(read_at, now))
        {
            answers.drop_oldest();
        }
        // What is still here is a live answer that another describe read at the
        // same time. The later one replaces it and lives its own lifetime
        // (service/matching/reachability.go:343-349 and
        // common/cache/lru.go:308-343 @ v1.32.0). It moves to the back, so the
        // order of arrival stays the order of expiry.
        if answers.by_question.contains_key(&question) {
            answers.oldest_first.retain(|kept| *kept != question);
        } else if answers.oldest_first.len() >= MAX_ANSWERS {
            answers.drop_oldest();
        }
        answers.oldest_first.push_back(question.clone());
        answers.by_question.insert(question, (any, now));
    }

    /// An answer is still used at the end of its lifetime
    /// (common/cache/lru.go:428-430 @ v1.32.0).
    fn expired(&self, read_at: Instant, now: Instant) -> bool {
        now.saturating_duration_since(read_at) > self.lifetime
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Two describes that miss together both keep an answer
    // (service/matching/reachability.go:316-349 @ v1.32.0).
    #[tokio::test(start_paused = true)]
    async fn the_later_of_two_answers_to_one_question_is_kept() {
        let recent = RecentAnswers::new(OPEN_RUNS_LIFETIME);
        let namespace = NamespaceId::new();
        let (raced, other) = (
            (namespace, Arc::from("raced")),
            (namespace, Arc::from("other")),
        );
        let first = Instant::now();
        let second = first + Duration::from_secs(1);
        let third = second + Duration::from_secs(1);
        recent.keep(raced.clone(), true, first);
        recent.keep(other.clone(), true, second);
        recent.keep(raced.clone(), false, third);
        assert_eq!(recent.recall(&raced, third), Some(false));

        // Its lifetime starts again, and it leaves after the other one.
        let other_expired = second + OPEN_RUNS_LIFETIME + Duration::from_nanos(1);
        recent.keep((namespace, Arc::from("new")), true, other_expired);
        assert_eq!(recent.recall(&raced, other_expired), Some(false));
        {
            let answers = recent.answers.lock().unwrap();
            assert_eq!(answers.by_question.len(), 2);
            assert_eq!(answers.oldest_first.len(), 2);
        }
        let expired = third + OPEN_RUNS_LIFETIME + Duration::from_nanos(1);
        assert_eq!(recent.recall(&raced, expired), None);
    }

    #[tokio::test(start_paused = true)]
    async fn the_oldest_answer_makes_room_for_a_new_one() {
        let recent = RecentAnswers::new(OPEN_RUNS_LIFETIME);
        let namespace = NamespaceId::new();
        let question = |index: usize| (namespace, Arc::from(format!("query {index}").as_str()));
        let start = Instant::now();
        for index in 0..=MAX_ANSWERS {
            recent.keep(question(index), true, start);
        }
        assert_eq!(recent.recall(&question(0), start), None);
        assert_eq!(recent.recall(&question(1), start), Some(true));
        assert_eq!(recent.recall(&question(MAX_ANSWERS), start), Some(true));

        // A repeated question neither takes a second place nor pushes one out.
        recent.keep(question(MAX_ANSWERS), true, start);
        let long = (namespace, Arc::from("q".repeat(MAX_KEPT_QUERY_BYTES + 1)));
        recent.keep(long.clone(), true, start);
        assert_eq!(recent.recall(&long, start), None);
        assert_eq!(recent.recall(&question(MAX_ANSWERS), start), Some(true));
        {
            let answers = recent.answers.lock().unwrap();
            assert_eq!(answers.by_question.len(), MAX_ANSWERS);
            assert_eq!(answers.oldest_first.len(), MAX_ANSWERS);
        }

        // Expired answers all leave with the next one that is kept.
        let later = start + OPEN_RUNS_LIFETIME + Duration::from_nanos(1);
        assert_eq!(recent.recall(&question(1), later), None);
        recent.keep(question(1), false, later);
        assert_eq!(recent.recall(&question(1), later), Some(false));
        let answers = recent.answers.lock().unwrap();
        assert_eq!(answers.by_question.len(), 1);
        assert_eq!(answers.oldest_first.len(), 1);
    }
}
