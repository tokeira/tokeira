//! Request-scoped worker stamps for task starts. A poll can report a
//! build without selecting a queue, and a terminal response can supply a
//! different stamp. Capture it in the kernel command before lane submission.

use tokeira_kernel::WorkerVersionStamp;
use tokeira_types::QueueKey;

tokio::task_local! {
    static WORKER_STAMP: Option<WorkerVersionStamp>;
}

/// Keep a worker's report local to one admitted RPC, including start retries.
/// Routing, authorization and task identity never depend on this value.
pub async fn scope_worker_stamp<F: Future>(
    stamp: Option<WorkerVersionStamp>,
    future: F,
) -> F::Output {
    WORKER_STAMP.scope(stamp, future).await
}

/// Copy the report into a command or a forwarded start before changing tasks.
/// Synthetic commands and older callers have no report.
pub fn worker_stamp() -> Option<WorkerVersionStamp> {
    WORKER_STAMP.try_with(Clone::clone).ok().flatten()
}

/// The stamp that a task start on `queue` records for the worker of this poll.
///
/// Where the queue names no build, this reads what the worker of the current request
/// reported. That is there only inside [`scope_worker_stamp`], and a spawned task doesn't
/// inherit it. Anywhere else the answer is `None`, as for a worker that reported nothing.
///
/// Matching strips version-set builds. With version-set writes disabled,
/// a bare build on a matched queue is a legacy versioned worker. A named
/// deployment contributes no stamp, even if capabilities were also sent
/// (service/matching/matching_engine.go:775-783,1002-1010 and
/// common/worker_versioning/worker_versioning.go:546-561 @ v1.32.0).
pub fn poll_stamp(queue: &QueueKey) -> Option<WorkerVersionStamp> {
    if queue.deployment.is_some() {
        return None;
    }
    match &queue.build_id {
        Some(build) if !build.0.is_empty() => Some(WorkerVersionStamp::versioned(build)),
        _ => worker_stamp().filter(|stamp| !stamp.use_versioning && !stamp.build_id.is_empty()),
    }
}
