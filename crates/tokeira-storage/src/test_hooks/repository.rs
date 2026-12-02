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
    ResourceKey, StoreAccess, StoreCall, StoreCompletion, StoreDecision, StoreFault, StoreHook,
    StoreOutcome, current_task,
};

mod chasm;
mod control_plane;
mod faults;
mod lease;
mod outcomes;
mod resources;
mod run;
#[cfg(test)]
mod tests;
mod worker_compute;

/// A per-stack adapter. It implements each supported repository trait separately,
/// so one wrapped backend retains its run, lease and control-plane roles.
/// CHASM and worker-compute implementations wrap an `Arc<R>`, preserving the
/// builder's shared trait objects without adding production forwarding adapters.
///
/// Install beneath notification adapters. Construct only when a hook is supplied;
/// production and uninstrumented fixtures keep their original repository types.
pub struct HookedRepository<R> {
    inner: R,
    hook: Arc<dyn StoreHook>,
}

impl<R> fmt::Debug for HookedRepository<R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HookedRepository")
            .field("hook", &self.hook)
            .finish_non_exhaustive()
    }
}

impl<R: Clone> Clone for HookedRepository<R> {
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

impl<R> HookedRepository<R> {
    /// Own the backend and hook without installing process-wide hook state.
    pub fn new(inner: R, hook: Arc<dyn StoreHook>) -> Self {
        Self { inner, hook }
    }

    fn call(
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
            access,
            resources: resources::unique(resources),
        })
    }

    async fn invoke<T>(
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
        // Constructing an async trait future does not poll it. In particular,
        // the backend cannot acquire its lock until the hook releases this wait.
        let decision = self.hook.before(&call).await;
        let fault = match decision {
            StoreDecision::Apply => None,
            StoreDecision::Fault(fault) => Some(fault),
        };
        if let Some(fault) = fault
            && call.access == StoreAccess::Read
            && fault != StoreFault::TimeoutBeforeApply
            // This transactional read asks the runtime to reread on 40001;
            // ordinary reads have no serialization-conflict result contract.
            && !(call.repository == "RunRepository"
                && call.method == "validate_activity_start_observation"
                && fault == StoreFault::SerializationConflict)
        {
            let error = map_error(anyhow::Error::from(StoreHookError::InvalidFault {
                repository: call.repository.clone(),
                method: call.method.clone(),
                fault,
            }));
            let mut completion = outcomes::completion(StoreOutcome::Refused);
            completion.returned_error = Some(format!("{error:#}"));
            self.hook.after(&call, &completion);
            return Err(error);
        }
        if let Some(fault @ (StoreFault::SerializationConflict | StoreFault::TimeoutBeforeApply)) =
            fault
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
            self.hook.after(&call, &completion);
            return result;
        }
        let mut result = operation.await.map_err(&map_error);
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
        completion.fault = fault;
        completion.returned_error = result.as_ref().err().map(|error| format!("{error:#}"));
        self.hook.after(&call, &completion);
        result
    }

    fn synchronous<T>(&self, call: StoreCall, operation: impl FnOnce() -> T) -> T {
        let result = operation();
        self.hook
            .synchronous(&call, &outcomes::completion(StoreOutcome::Applied));
        result
    }
}
