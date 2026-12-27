// Integration test: unwrap is idiomatic in test code (root AGENTS.md §1).
#![allow(clippy::unwrap_used)]

//! What sets the minimum and the ceiling of the wait for an activation slot.
//!
//! Start admission (`tokeira_runtime::admission`) reads how long runs with
//! work wait for one of the node's activation slots. Its two bounds
//! ([`ACTIVATION_WAIT`]) have to tell a load the node can finish from one it
//! can't, and these tests are the measurement they come from:
//!
//! - The minimum is at least twice the longest wait read at a load the node can
//!   finish.
//! - The ceiling's histogram bucket ends below the shortest wait read under an
//!   overload, from the tenth second on.
//!
//! **The setup.** One runtime with its default lanes, on the in-memory store
//! with a fixed delay added to every commit. Each start is one commit of one
//! run, so a node of `N` slots and commits of `d` finishes `N / d` starts a
//! second, and the load is a share of that. It has 32 and 50 slots, and
//! commits of 60 and 180 ms: shorter commits need far more starts and show
//! less, because the wait grows with the commit's time. The readings are those
//! of the production tick loop, taken from the gauge it exports.
//!
//! Tokio's clock is paused and the arrivals come from a fixed seed, so a run
//! takes no more real time than its work, and the machine's speed changes no
//! reading. Two runs can still differ by a bucket or two of the histogram.
//!
//! Each combination is a test of its own, with its own process and its own
//! time limit. To see the readings:
//!
//! ```text
//! cargo nextest run -p tokeira-runtime --test activation_wait_load --no-capture
//! ```

use std::{sync::Arc, time::Duration};

use metrics_util::{
    MetricKind,
    debugging::{DebugValue, DebuggingRecorder, Snapshotter},
};
use time::OffsetDateTime;
use tokeira_kernel::StartRequest;
use tokeira_observability::LatencyHistogram;
use tokeira_runtime::{
    RuntimeConfig, StartLimit, TokeiraRuntime,
    admission::{self, ACTIVATION_WAIT},
    metrics::ADMISSION_SIGNAL_VALUE,
};
use tokeira_types::{
    NamespaceId, Payloads, RequestContext, RequestId, RunId, RunKey, TaskQueueName, WorkflowId,
    WorkflowType,
};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

#[path = "activation_wait_load/delayed_store.rs"]
mod delayed_store;

use delayed_store::DelayedStore;

/// The seed of every series of arrivals.
const SEED: u64 = 0x5EED;
/// Readings under an overload count from this second on. The line for a slot
/// starts empty, and a limit is set only after five overloaded ticks.
const OVERLOAD_SHOWS_BY: usize = 10;

#[derive(Clone, Copy, Debug)]
enum Arrivals {
    /// Independent of each other, at random times.
    AtRandom,
    /// The same starts, held back and let go all together ten times a second.
    Together,
}

#[derive(Clone, Copy, Debug)]
struct Load {
    slots: usize,
    commit_ms: u64,
    /// Starts a second, as a share of what the slots can finish.
    percent: u32,
    arrivals: Arrivals,
}

impl Load {
    fn can_be_finished(self) -> bool {
        self.percent < 100
    }

    fn seconds(self) -> usize {
        if self.can_be_finished() { 20 } else { 15 }
    }

    /// When each start arrives, in order.
    fn arrivals(self) -> Vec<Duration> {
        let finished_a_second = self.slots as f64 * 1_000.0 / self.commit_ms as f64;
        let rate = finished_a_second * f64::from(self.percent) / 100.0;
        let mut random = SplitMix(SEED);
        let mut at = 0.0;
        let mut arrivals = Vec::new();
        loop {
            // The gap between independent arrivals is exponential.
            at -= (1.0 - random.unit()).ln() / rate;
            if at >= self.seconds() as f64 {
                return arrivals;
            }
            arrivals.push(Duration::from_secs_f64(match self.arrivals {
                Arrivals::AtRandom => at,
                Arrivals::Together => (at * 10.0).floor() / 10.0,
            }));
        }
    }
}

/// SplitMix64: enough randomness for arrival times, the same on every machine.
struct SplitMix(u64);

impl SplitMix {
    /// A number from 0 up to but not including 1.
    fn unit(&mut self) -> f64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut mixed = self.0;
        mixed = (mixed ^ (mixed >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        mixed ^= mixed >> 31;
        (mixed >> 11) as f64 / (1u64 << 53) as f64
    }
}

fn start_request(namespace_id: NamespaceId, index: usize) -> StartRequest {
    let run_id = RunId::new();
    let workflow_id = WorkflowId(format!("slot-wait-{index}"));
    let now = OffsetDateTime::now_utc();
    StartRequest {
        advice_policy: tokeira_kernel::ContinueAsNewAdvicePolicy::V1_31_0,
        initiator: None,
        run_key: RunKey::derive(namespace_id, &workflow_id, run_id),
        namespace_id,
        workflow_id,
        run_id,
        workflow_type: WorkflowType("slot-wait".to_owned()),
        task_queue: TaskQueueName("slot-wait".to_owned()),
        input: Payloads::default(),
        header: None,
        memo: Default::default(),
        search_attributes: Default::default(),
        workflow_execution_timeout: None,
        workflow_run_timeout: None,
        workflow_task_timeout: time::Duration::seconds(10),
        retry_policy: None,
        conflict_policy: tokeira_kernel::WorkflowIdConflictPolicy::Fail,
        reuse_policy: tokeira_kernel::WorkflowIdReusePolicy::AllowDuplicate,
        deployment: None,
        build_id: None,
        versioning_override: None,
        workflow_start_delay: None,
        client_cron_schedule: None,
        completion_callbacks: Vec::new(),
        user_metadata: None,
        links: Vec::new(),
        on_conflict_options: None,
        priority: None,
        attempt: 1,
        continued_execution_run_id: None,
        first_execution_run_id: Some(run_id),
        parent_run_key: None,
        parent_workflow_id: None,
        parent_run_id: None,
        parent_namespace_id: None,
        parent_namespace_name: None,
        parent_initiated_event_id: 0,
        root_workflow_id: None,
        root_run_id: None,
        original_execution_run_id: Some(run_id),
        continued_failure: None,
        last_completion_result: None,
        first_run_started_at: None,
        request: RequestContext {
            request_id: RequestId(format!("start-{index}")),
            caller_identity: None,
            principal: None,
            received_at: now,
        },
        now,
        cron_schedule: None,
        eager_execution_accepted: false,
        reserved_poller_identity: None,
        inherited_versioning_info: None,
    }
}

/// The exported value of the signal; zero while it has none, since then fewer
/// than two runs wait.
fn exported_wait(snapshotter: &Snapshotter) -> Duration {
    let value = snapshotter
        .snapshot()
        .into_vec()
        .into_iter()
        .find_map(|(key, _, _, value)| {
            let ours = key.kind() == MetricKind::Gauge
                && key.key().name() == ADMISSION_SIGNAL_VALUE
                && key
                    .key()
                    .labels()
                    .any(|label| label.value() == ACTIVATION_WAIT.name);
            match value {
                DebugValue::Gauge(value) if ours => Some(value.into_inner()),
                _ => None,
            }
        })
        .expect("the tick loop exports the signal");
    if value.is_nan() {
        Duration::ZERO
    } else {
        Duration::from_secs_f64(value)
    }
}

/// Put `load` on a node and return what each tick read, and the starts made.
async fn put_on_a_node(load: Load, snapshotter: Snapshotter) -> (Vec<Duration>, usize) {
    let store = DelayedStore::new(load.slots, Duration::from_millis(load.commit_ms));
    let config = RuntimeConfig::default();
    assert!(config.lane_count <= load.slots, "the slots are the ceiling");
    let runtime = TokeiraRuntime::new_with_config(Arc::new(store), config);
    runtime.ready().await.unwrap();
    let runtime = Arc::new(runtime);

    let ends = CancellationToken::new();
    let _ticks = admission::spawn(
        // A limit that only reports: these starts never ask it.
        Arc::new(StartLimit::new(false)),
        Arc::clone(runtime.activation_waits()),
        None,
        ends.clone(),
    );
    let began = Instant::now();
    let namespace = NamespaceId::new();
    let arrivals = load.arrivals();
    let starts = arrivals.len();
    let arriving = Arc::clone(&runtime);
    let driver = tokio::spawn(async move {
        for (index, at) in arrivals.into_iter().enumerate() {
            tokio::time::sleep_until(began + at).await;
            let runtime = Arc::clone(&arriving);
            tokio::spawn(async move {
                let started = runtime
                    .start_workflow(start_request(namespace, index))
                    .await;
                started.expect("the lanes have room for every start");
            });
        }
    });

    let mut readings = Vec::with_capacity(load.seconds());
    for tick in 1..=load.seconds() {
        // Half-way between two ticks, so the last one is this tick's.
        let after = Duration::from_millis(tick as u64 * 1_000 + 500);
        tokio::time::sleep_until(began + after).await;
        readings.push(exported_wait(&snapshotter));
    }
    driver.await.expect("every start was sent");
    ends.cancel();
    (readings, starts)
}

fn check(load: Load) {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let took = std::time::Instant::now();
    // One thread, so the recorder of this test sees every task's metrics.
    let (readings, starts) = metrics::with_local_recorder(&recorder, || {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .start_paused(true)
            .build()
            .unwrap()
            .block_on(put_on_a_node(load, snapshotter))
    });
    #[allow(clippy::print_stderr)] // The measurement, visible with `--no-capture`.
    {
        let millis: Vec<u128> = readings.iter().map(Duration::as_millis).collect();
        eprintln!(
            "slot-wait slots={} commit={}ms load={}% arrivals={:?} starts={starts} \
             took={:.1}s readings_ms={millis:?}",
            load.slots,
            load.commit_ms,
            load.percent,
            load.arrivals,
            took.elapsed().as_secs_f64(),
        );
    }
    if load.can_be_finished() {
        let longest = readings.iter().max().unwrap();
        assert!(
            2 * *longest <= ACTIVATION_WAIT.minimum,
            "{load:?} can be finished, and read {longest:?}: more than half the minimum"
        );
    } else {
        let shortest = readings[OVERLOAD_SHOWS_BY - 1..].iter().min().unwrap();
        let highest_target = LatencyHistogram::bucket_end(ACTIVATION_WAIT.ceiling);
        assert!(
            *shortest > highest_target,
            "{load:?} can't be finished, and read {shortest:?}: not above {highest_target:?}"
        );
    }
}

macro_rules! loads {
    ($($name:ident: $slots:literal slots, $commit_ms:literal ms, $percent:literal %, $arrivals:ident;)*) => {
        $(
            #[test]
            fn $name() {
                check(Load {
                    slots: $slots,
                    commit_ms: $commit_ms,
                    percent: $percent,
                    arrivals: Arrivals::$arrivals,
                });
            }
        )*
    };
}

mod activation_wait_separates_load_the_node_can_finish_from_overload {
    use super::{Arrivals, Load, check};

    loads! {
        slots_32_commits_60_ms_load_50_at_random: 32 slots, 60 ms, 50 %, AtRandom;
        slots_32_commits_60_ms_load_80_at_random: 32 slots, 60 ms, 80 %, AtRandom;
        slots_32_commits_60_ms_load_90_at_random: 32 slots, 60 ms, 90 %, AtRandom;
        slots_32_commits_60_ms_load_50_together: 32 slots, 60 ms, 50 %, Together;
        slots_32_commits_60_ms_load_80_together: 32 slots, 60 ms, 80 %, Together;
        slots_32_commits_60_ms_load_90_together: 32 slots, 60 ms, 90 %, Together;
        slots_32_commits_60_ms_load_120: 32 slots, 60 ms, 120 %, AtRandom;
        slots_32_commits_60_ms_load_150: 32 slots, 60 ms, 150 %, AtRandom;
        slots_32_commits_60_ms_load_200: 32 slots, 60 ms, 200 %, AtRandom;

        slots_32_commits_180_ms_load_50_at_random: 32 slots, 180 ms, 50 %, AtRandom;
        slots_32_commits_180_ms_load_80_at_random: 32 slots, 180 ms, 80 %, AtRandom;
        slots_32_commits_180_ms_load_90_at_random: 32 slots, 180 ms, 90 %, AtRandom;
        slots_32_commits_180_ms_load_50_together: 32 slots, 180 ms, 50 %, Together;
        slots_32_commits_180_ms_load_80_together: 32 slots, 180 ms, 80 %, Together;
        slots_32_commits_180_ms_load_90_together: 32 slots, 180 ms, 90 %, Together;
        slots_32_commits_180_ms_load_120: 32 slots, 180 ms, 120 %, AtRandom;
        slots_32_commits_180_ms_load_150: 32 slots, 180 ms, 150 %, AtRandom;
        slots_32_commits_180_ms_load_200: 32 slots, 180 ms, 200 %, AtRandom;

        slots_50_commits_60_ms_load_50_at_random: 50 slots, 60 ms, 50 %, AtRandom;
        slots_50_commits_60_ms_load_80_at_random: 50 slots, 60 ms, 80 %, AtRandom;
        slots_50_commits_60_ms_load_90_at_random: 50 slots, 60 ms, 90 %, AtRandom;
        slots_50_commits_60_ms_load_50_together: 50 slots, 60 ms, 50 %, Together;
        slots_50_commits_60_ms_load_80_together: 50 slots, 60 ms, 80 %, Together;
        slots_50_commits_60_ms_load_90_together: 50 slots, 60 ms, 90 %, Together;
        slots_50_commits_60_ms_load_120: 50 slots, 60 ms, 120 %, AtRandom;
        slots_50_commits_60_ms_load_150: 50 slots, 60 ms, 150 %, AtRandom;
        slots_50_commits_60_ms_load_200: 50 slots, 60 ms, 200 %, AtRandom;

        slots_50_commits_180_ms_load_50_at_random: 50 slots, 180 ms, 50 %, AtRandom;
        slots_50_commits_180_ms_load_80_at_random: 50 slots, 180 ms, 80 %, AtRandom;
        slots_50_commits_180_ms_load_90_at_random: 50 slots, 180 ms, 90 %, AtRandom;
        slots_50_commits_180_ms_load_50_together: 50 slots, 180 ms, 50 %, Together;
        slots_50_commits_180_ms_load_80_together: 50 slots, 180 ms, 80 %, Together;
        slots_50_commits_180_ms_load_90_together: 50 slots, 180 ms, 90 %, Together;
        slots_50_commits_180_ms_load_120: 50 slots, 180 ms, 120 %, AtRandom;
        slots_50_commits_180_ms_load_150: 50 slots, 180 ms, 150 %, AtRandom;
        slots_50_commits_180_ms_load_200: 50 slots, 180 ms, 200 %, AtRandom;
    }
}
