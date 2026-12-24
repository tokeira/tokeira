//! Repository boundaries for fixture-owned hooks; no backend lock crosses entry.
//!
//! Each trait call is forwarded exactly once, including calls with trait defaults.
//! `materialize_reset_successor`, `purge_run`, and `persist_to_backlog` remain one
//! outer observation even though a backend can take several locks/transactions.
//! The hook does not claim to observe those internal transaction boundaries.
//!
//! Synchronous observations cannot park or inject faults: `commit_concurrency_ceiling`,
//! `outbound_ready`, `placement_ready`, `recovery_is_empty`, and
//! `bundle_lease_duration`. Missing task identity is a fixture error; synchronous
//! methods panic because their contracts cannot return an error.

use std::{fmt, future::Future, sync::Arc};

use anyhow::Result;
use thiserror::Error;

use super::{
    HeldAttempt, ResourceKey, StoreAccess, StoreCall, StoreCompletion, StoreDecision, StoreFault,
    StoreHook, StoreOutcome, current_task,
};

mod batch_operation;
mod chasm;
mod control_plane;
mod faults;
mod lease;
mod outcomes;
mod resources;
mod run;
mod schedule;
#[cfg(test)]
mod tests;
mod worker_compute;

pub use faults::raw as backend_fault;
pub use outcomes::{applied, completion};

/// A per-stack adapter. It implements each supported repository trait separately,
/// so one wrapped backend retains its run, lease and control-plane roles.
/// CHASM and worker-compute implementations wrap an `Arc<R>`, preserving the
/// builder's shared trait objects without adding production forwarding adapters.
///
/// Install beneath notification adapters. Construct only when a hook is supplied;
/// production and uninstrumented fixtures keep their original repository types.
pub struct HookedRepository<R> {
    inner: Arc<R>,
    hook: Arc<dyn StoreHook>,
}

impl<R> fmt::Debug for HookedRepository<R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HookedRepository")
            .field("hook", &self.hook)
            .finish_non_exhaustive()
    }
}

impl<R> Clone for HookedRepository<R> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
            hook: self.hook.clone(),
        }
    }
}

/// Invalid instrumentation is distinguishable from a persistence failure.
#[derive(Debug, Error)]
pub enum StoreHookError {
    /// The fixture omitted the scope of the future making this store call.
    #[error("store hook requires a task scope for {repository}::{method}")]
    MissingTask {
        /// Repository trait whose call lacked an identity.
        repository: &'static str,
        /// Unscoped method.
        method: &'static str,
    },
    /// The selected fault is not enabled for this observation.
    #[error("invalid store fault {fault:?} for {repository}::{method}")]
    InvalidFault {
        /// Repository trait receiving the invalid decision.
        repository: String,
        /// Method receiving the invalid decision.
        method: String,
        /// Rejected decision; no store call was made.
        fault: StoreFault,
    },
}

/// Whether the boundary can return `fault` for `call`. An always-in-memory store
/// returns none. Reads only time out, except the transactional activity-start read,
/// which asks the runtime to reread on 40001; ordinary reads have no
/// serialization-conflict result contract.
fn accepts_fault(call: &StoreCall, fault: StoreFault, permits_faults: bool) -> bool {
    permits_faults
        && fault != StoreFault::LateLanding
        && (call.access != StoreAccess::Read
            || fault == StoreFault::TimeoutBeforeApply
            || (call.repository == "RunRepository"
                && call.method == "validate_activity_start_observation"
                && fault == StoreFault::SerializationConflict))
}

impl<R> HookedRepository<R> {
    /// Own the backend and hook without installing process-wide hook state.
    pub fn new(inner: R, hook: Arc<dyn StoreHook>) -> Self {
        Self {
            inner: Arc::new(inner),
            hook,
        }
    }

    /// Allocate an operation in the current task, deduplicating its resource names.
    /// Other crates can use a unit backend to share this boundary's plumbing.
    pub fn call(
        &self,
        repository: &'static str,
        method: &'static str,
        access: StoreAccess,
        resources: Vec<ResourceKey>,
    ) -> Result<StoreCall> {
        let task = current_task().ok_or(StoreHookError::MissingTask { repository, method })?;
        Ok(StoreCall {
            repository: repository.into(),
            method: method.into(),
            key: task.operation(),
            origin: task.origin().cloned(),
            participants_known: true,
            declared_runs: if matches!(access, StoreAccess::Write(_)) {
                resources
                    .iter()
                    .filter_map(|key| match key {
                        ResourceKey::Run(run) => Some(*run),
                        _ => None,
                    })
                    .collect()
            } else {
                Vec::new()
            },
            access,
            resources: resources::unique(resources),
        })
    }

    /// Park before polling the backend, validate faults, and record its completion.
    /// The supplied future must not acquire backend resources until polled.
    pub async fn invoke<T>(
        &self,
        call: StoreCall,
        operation: impl Future<Output = Result<T>>,
        summarize: impl FnOnce(&T) -> StoreCompletion,
        failure: impl Fn(StoreFault) -> Result<T>,
    ) -> Result<T> {
        self.invoke_mapped(call, operation, summarize, failure, std::convert::identity)
            .await
    }

    async fn invoke_mapped<T>(
        &self,
        call: StoreCall,
        operation: impl Future<Output = Result<T>>,
        summarize: impl FnOnce(&T) -> StoreCompletion,
        failure: impl Fn(StoreFault) -> Result<T>,
        map_error: impl Fn(anyhow::Error) -> anyhow::Error,
    ) -> Result<T> {
        self.invoke_with_faults(call, operation, summarize, failure, map_error, true, None)
            .await
    }

    // Only the two ordinary transition methods supply an owned attempt. Their
    // fixed Transition carries expected_seq; DSQL's do_commit_guarded checks it
    // under LOCK_HOT_SQL and checks the lease in the same transaction
    // (dsql/run_repository/commit.rs). Memory's commit_guarded performs the same
    // checks under one mutex (memory/outbound.rs). Both bundle entry points
    // additionally call ensure_home before forwarding to that guarded commit.
    // Do not extend this to read/compute/write methods: rerunning their reads
    // after the timeout would invent a new attempt rather than land the old one.
    async fn invoke_optimistic<T>(
        &self,
        call: StoreCall,
        operation: impl Future<Output = Result<T>>,
        summarize: impl FnOnce(&T) -> StoreCompletion,
        failure: impl Fn(StoreFault) -> Result<T>,
        held: HeldAttempt,
    ) -> Result<T> {
        self.invoke_with_faults(
            call,
            operation,
            summarize,
            failure,
            std::convert::identity,
            true,
            Some(held),
        )
        .await
    }

    /// Observe and park an always-in-memory store. Every injected fault is refused
    /// before polling the backend, since production has no transport to fail.
    pub async fn observe<T>(
        &self,
        call: StoreCall,
        operation: impl Future<Output = Result<T>>,
        summarize: impl FnOnce(&T) -> StoreCompletion,
    ) -> Result<T> {
        self.invoke_with_faults(
            call,
            operation,
            summarize,
            faults::raw,
            std::convert::identity,
            false,
            None,
        )
        .await
    }

    // The optional owned attempt is deliberately separate from the borrowed
    // normal future: most repositories must never acquire late-landing support.
    #[allow(clippy::too_many_arguments)]
    async fn invoke_with_faults<T>(
        &self,
        call: StoreCall,
        operation: impl Future<Output = Result<T>>,
        summarize: impl FnOnce(&T) -> StoreCompletion,
        failure: impl Fn(StoreFault) -> Result<T>,
        map_error: impl Fn(anyhow::Error) -> anyhow::Error,
        permits_faults: bool,
        held: Option<HeldAttempt>,
    ) -> Result<T> {
        // Constructing an async trait future does not poll it. In particular,
        // the backend cannot acquire its lock until the hook releases this wait.
        let decision = self.hook.before(&call).await;
        let fault = match decision {
            StoreDecision::Apply => None,
            StoreDecision::Fault(fault) => Some(fault),
        };
        let late_accepted = if fault == Some(StoreFault::LateLanding) {
            held.is_some_and(|attempt| {
                let declared = call.declared_runs.clone();
                let participants_known = call.participants_known;
                self.hook.hold(
                    &call,
                    HeldAttempt::new(async move {
                        let mut completion = attempt.run().await;
                        completion.declared_runs = declared;
                        completion.participants_known = participants_known;
                        completion
                    }),
                )
            })
        } else {
            false
        };
        if let Some(fault) = fault
            && !late_accepted
            && !accepts_fault(&call, fault, permits_faults)
        {
            let error = map_error(anyhow::Error::from(StoreHookError::InvalidFault {
                repository: call.repository.clone(),
                method: call.method.clone(),
                fault,
            }));
            let mut completion = outcomes::completion(StoreOutcome::Refused);
            completion.returned_error = Some(format!("{error:#}"));
            completion.declared_runs = call.declared_runs.clone();
            completion.participants_known = call.participants_known;
            self.hook.after(&call, &completion);
            return Err(error);
        }
        if let Some(
            fault @ (StoreFault::SerializationConflict
            | StoreFault::TimeoutBeforeApply
            | StoreFault::LateLanding),
        ) = fault
        {
            let result = failure(fault).map_err(&map_error);
            let mut completion =
                outcomes::completion(if fault == StoreFault::SerializationConflict {
                    StoreOutcome::Conflict
                } else {
                    StoreOutcome::Error
                });
            completion.fault = Some(fault);
            completion.returned_error = result.as_ref().err().map(|error| format!("{error:#}"));
            completion.declared_runs = call.declared_runs.clone();
            completion.participants_known = call.participants_known;
            self.hook.after(&call, &completion);
            return result;
        }
        // Writes already return their committed images. Scoping those large
        // paired results through another future would add stack copies without
        // contributing a read observation; no-op decisions use admissible cuts.
        let (result, read_versions) = if call.access == StoreAccess::Read {
            super::observe_reads(operation).await
        } else {
            (operation.await, Vec::new())
        };
        let mut result = result.map_err(&map_error);
        let mut completion = match &result {
            Ok(value) => summarize(value),
            Err(error) => outcomes::error(error),
        };
        // A refused or duplicate write has no new application to lose. Preserve
        // its real result instead of turning an OCC failure into apparent success.
        if fault == Some(StoreFault::AmbiguousAfterApply)
            && completion.outcome == StoreOutcome::Applied
        {
            result = failure(StoreFault::AmbiguousAfterApply).map_err(map_error);
        }
        completion.read_versions.extend(read_versions);
        completion
            .read_versions
            .sort_by_key(|version| (version.run, version.transition_seq));
        completion.read_versions.dedup();
        completion.fault = fault;
        completion.returned_error = result.as_ref().err().map(|error| format!("{error:#}"));
        completion.declared_runs = call.declared_runs.clone();
        completion.participants_known = call.participants_known;
        self.hook.after(&call, &completion);
        result
    }

    /// Forward an observation-only synchronous call without a parking decision.
    pub fn synchronous<T>(&self, call: StoreCall, operation: impl FnOnce() -> T) -> T {
        self.synchronous_with(call, operation, outcomes::applied)
    }

    /// Observe a synchronous result, including typed refusals. This boundary has
    /// no decision callback, so synchronous calls cannot park or accept faults.
    pub fn synchronous_with<T>(
        &self,
        call: StoreCall,
        operation: impl FnOnce() -> T,
        summarize: impl FnOnce(&T) -> StoreCompletion,
    ) -> T {
        let result = operation();
        let mut completion = summarize(&result);
        completion.declared_runs = call.declared_runs.clone();
        completion.participants_known = call.participants_known;
        self.hook.synchronous(&call, &completion);
        result
    }
}
