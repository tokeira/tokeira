//! Explicit background passes for deterministic, socket-free stack fixtures.
//!
//! Each handle retains the production driver's progress. Calling one handle never
//! advances another pass or waits for its next period. Request-serving deadlines
//! still use the stack's injected clock and Tokio's explicitly advanced time.

use super::*;
use crate::{
    activity_timeout::ActivityTimeoutPass,
    discovery::DiscoveryPass,
    outbound::{driver::OutboundPass, successor::Recovery},
    scanner::TimerPass,
    timeout::WorkflowTimeoutPass,
    wft_timeout::WftTimeoutPass,
    workflow_delivery::sweep::StickyPass,
};

/// Production progress bound, including events that shorten a fallback wait.
#[derive(Clone, Debug)]
pub struct PassBounds {
    /// Maximum ordinary idle wait; productive pagination may be immediate.
    pub fallback: std::time::Duration,
    /// Notifications, completions or deadline classes that wake the driver early.
    pub wakeups: &'static [&'static str],
    /// Maximum failure backoff, if the driver has completion-based backoff.
    pub failure_backoff: Option<std::time::Duration>,
}

/// Independently runnable passes for the workflow and activity serving paths.
#[derive(Debug)]
pub struct RuntimePasses<R: RunRepository + 'static> {
    /// Due timers, including retained cursors and failed rows.
    pub timers: RuntimePass<R>,
    /// Workflow run and execution timeouts, including successor submission.
    pub workflow_timeouts: RuntimePass<R>,
    /// Workflow-task schedule-to-start and start-to-close timeouts.
    pub workflow_task_timeouts: RuntimePass<R>,
    /// Activity timeouts followed by eligibility for each active shard.
    pub activity_timeouts: RuntimePass<R>,
    /// Shared workflow/activity discovery admission and fairness.
    pub discovery: RuntimePass<R>,
    /// Durable outbound discovery and admitted deliveries.
    pub outbound: RuntimePass<R>,
    /// Read-only sticky-queue recovery for every active acquisition.
    pub sticky: RuntimePass<R>,
}

enum State<R: RunRepository + 'static> {
    Timer(TimerPass),
    Workflow(WorkflowTimeoutPass),
    Wft(WftTimeoutPass),
    Activity(ActivityTimeoutPass),
    Discovery(DiscoveryPass<R>),
    Outbound(OutboundPass<R, Recovery<R>>),
    Sticky(StickyPass<R>),
}

/// One retained production pass. Different handles may be driven concurrently.
pub struct RuntimePass<R: RunRepository + 'static> {
    runtime: Arc<TokeiraRuntime<R>>,
    state: State<R>,
    bounds: PassBounds,
}

impl<R: RunRepository + 'static> std::fmt::Debug for RuntimePass<R> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RuntimePass")
            .field("bounds", &self.bounds)
            .finish_non_exhaustive()
    }
}

impl<R: RunRepository + 'static> RuntimePass<R> {
    /// Scheduling bounds of the production driver, without imposing a wait here.
    pub fn bounds(&self) -> &PassBounds {
        &self.bounds
    }

    /// Run one iteration; any admitted discovery or delivery remains owned.
    pub async fn run_once(&mut self) {
        let r = &self.runtime;
        let cancel = r.runtime_shutdown.cancellation_token();
        if cancel.is_cancelled() {
            return;
        }
        let (timer, workflow, activity) = &r.pass_configs;
        match &mut self.state {
            State::Timer(pass) => {
                pass.plan(&r.shard_owner, r.clock.as_ref());
                pass.run_once(
                    r.repo.as_ref(),
                    &r.shard_owner,
                    timer,
                    r.clock.as_ref(),
                    &cancel,
                    r.lanes.len(),
                    &|due, now| {
                        let lane =
                            pick_lane_for_run_key(&r.lanes, r.lanes.len(), due.run_key).clone();
                        async move {
                            lane.submit(
                                due.run_key,
                                crate::scanner::command_for_due_timer(due, now),
                            )
                            .await
                            .map(|_| ())
                        }
                    },
                )
                .await;
            }
            State::Workflow(pass) => {
                pass.run_once(
                    &r.repo,
                    &r.workflow_timeout_tracking,
                    &r.lanes,
                    r.lanes.len(),
                    &r.shard_owner,
                    workflow,
                    r.clock.as_ref(),
                )
                .await
            }
            State::Wft(pass) => {
                pass.run_once(
                    &r.wft_timeout_tracking,
                    &r.shard_owner,
                    &WftTimeoutScannerConfig::default(),
                    r.clock.as_ref(),
                    &mut |entry, now| {
                        crate::wft_timeout::submit_wft_timeout(&r.lanes, r.lanes.len(), entry, now)
                    },
                )
                .await
            }
            State::Activity(pass) => {
                pass.run_once(
                    &ActivityRetryDeps {
                        repo: r.repo.clone(),
                        shard_owner: r.shard_owner.clone(),
                        controller_managed_placement: r.config.controller_managed_placement,
                        max_occ_retries: r.config.max_occ_retries,
                        broker: r.activity_broker.clone(),
                        delivery: Some(r.activity_delivery.clone()),
                        delivery_metrics: r.delivery_metrics.clone(),
                        tracking: r.activity_tracking.clone(),
                        worker_deployment_registry: r.worker_deployment_registry.clone(),
                        lanes: r.lanes.clone(),
                        clock: r.clock.clone(),
                    },
                    &r.lanes,
                    r.lanes.len(),
                    activity,
                )
                .await
            }
            State::Discovery(pass) => pass.advance().await,
            State::Outbound(pass) => pass.advance().await,
            State::Sticky(pass) => pass.run_once().await,
        }
    }

    /// Join only work already admitted by this pass, without launching another pass.
    pub async fn join_in_flight(&mut self) {
        match &mut self.state {
            State::Discovery(pass) => pass.join().await,
            State::Outbound(pass) => pass.join().await,
            _ => {}
        }
    }
}

impl<R: RunRepository + 'static> TokeiraRuntime<R> {
    /// Take the pass state for a manually constructed runtime before serving calls.
    /// A fixture must construct this set once and retain it for the stack's lifetime.
    pub fn manual_passes(self: &Arc<Self>) -> RuntimePasses<R> {
        assert!(
            self.runtime_shutdown.is_manual(),
            "manual passes require manual construction"
        );
        assert!(
            !self
                .manual_passes_taken
                .swap(true, std::sync::atomic::Ordering::AcqRel),
            "manual pass state is handed out once"
        );
        let now = self.clock.now();
        let wrap = |state, fallback, wakeups, failure_backoff| RuntimePass {
            runtime: self.clone(),
            state,
            bounds: PassBounds {
                fallback,
                wakeups,
                failure_backoff,
            },
        };
        let second = std::time::Duration::from_secs(1);
        // `tokeira_clock::look_times::LookTimes::longest_wait`.
        let longest_rest = 60 * second;
        let discovery = DiscoveryPass::new(
            crate::discovery::WorkflowSource {
                repo: self.repo.clone(),
                registry: self.worker_deployment_registry.clone(),
            },
            self.discovery.0.clone(),
            self.broker.clone(),
            crate::activity_discovery::ActivityDiscovery {
                source: Arc::new(crate::activity_discovery::ActivitySource {
                    repo: self.repo.clone(),
                    registry: self.worker_deployment_registry.clone(),
                    owner: self.shard_owner.clone(),
                }),
                registry: self.activity_discovery.clone(),
                broker: self.activity_broker.clone(),
                clock: self.clock.clone(),
            },
            self.runtime_shutdown.cancellation_token(),
            Some(self.runtime_shutdown.clone()),
        );
        RuntimePasses {
            timers: wrap(
                State::Timer(TimerPass::new(self.pass_configs.0.scan_interval)),
                longest_rest,
                &[
                    "timer publication",
                    "acquisition",
                    "earliest timer deadline",
                    "page continuation",
                    "a shard with due timers",
                ],
                None,
            ),
            workflow_timeouts: wrap(
                State::Workflow(WorkflowTimeoutPass::new(
                    self.pass_configs.1.scan_interval,
                    now,
                )),
                self.pass_configs.1.scan_interval,
                &["tracked timeout deadline", "tracking change"],
                None,
            ),
            workflow_task_timeouts: wrap(
                State::Wft(WftTimeoutPass::new(second, now)),
                second,
                &["tracked workflow-task deadline", "tracking change"],
                None,
            ),
            activity_timeouts: wrap(
                State::Activity(ActivityTimeoutPass::new(
                    self.pass_configs.2.scan_interval,
                    now,
                )),
                self.pass_configs.2.scan_interval,
                &[
                    "tracked activity deadline",
                    "heartbeat",
                    "eligibility change",
                ],
                None,
            ),
            discovery: wrap(
                State::Discovery(discovery),
                second,
                &["demand notification", "capacity return", "slice completion"],
                None,
            ),
            outbound: wrap(
                State::Outbound(crate::outbound::successor::manual_pass(
                    self.repo.clone(),
                    self.outbound_publisher.clone(),
                    self.shard_owner.clone(),
                    self.workflow_timeout_tracking.clone(),
                    self.wft_timeout_tracking.clone(),
                    self.runtime_shutdown.clone(),
                )),
                // How far apart the rounds are. One without a due stream reads nothing.
                std::time::Duration::from_millis(100),
                &[
                    "outgoing work that was written",
                    "attempt completion",
                    "row deadline",
                    "retry deadline",
                ],
                Some(std::time::Duration::from_secs(64)),
            ),
            sticky: wrap(
                State::Sticky(StickyPass::new(self.workflow_delivery.clone())),
                longest_rest,
                &[
                    "a sticky task that was written a second ago",
                    "a shard with a sticky task",
                ],
                Some(std::time::Duration::from_secs(32)),
            ),
        }
    }
}
