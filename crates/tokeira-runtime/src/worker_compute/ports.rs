//! Bounded runtime ports for catalog and delivery integration.
//!
//! Producers never await the controller. Failed hints are recoverable through
//! periodic catalog reconciliation and queue sampling, so these ports may drop work
//! without acquiring correctness responsibility.

#[cfg(any(test, feature = "test-support"))]
use std::sync::Arc;
#[cfg(any(test, feature = "test-support"))]
use tokeira_storage::test_hooks::{Hint, HintDelivery, HintGate, Rediscovery, ResourceKey};

use async_trait::async_trait;
use thiserror::Error;
use tokeira_types::{ControllerInstanceKey, NamespaceId};
use tokio::sync::mpsc;

use super::{DemandObservation, WorkerComputeNamespace};
use crate::metrics as runtime_metrics;

/// Result of one non-blocking observation or reconciliation hint.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ObserveResult {
    /// Hint entered the bounded channel.
    Accepted,
    /// Channel was at capacity; periodic recovery remains authoritative.
    Full,
    /// Controller receiver has stopped.
    Closed,
    /// Startup policy disabled the controller.
    Disabled,
}

/// Non-blocking demand-observation target used by task brokers.
pub trait DemandObservationSink: Send + Sync {
    /// Attempt to enqueue one advisory observation without waiting.
    fn try_observe(&self, observation: DemandObservation) -> ObserveResult;
}

/// Bounded process-local observation channel used by delivery brokers.
///
/// The sender uses only [`mpsc::Sender::try_send`]. A slow or stopped controller
/// therefore cannot add latency or correctness responsibility to task publication.
#[derive(Clone, Debug)]
pub struct ChannelDemandObservationSink {
    #[cfg(any(test, feature = "test-support"))]
    hint_gate: Option<Arc<dyn HintGate>>,
    sender: mpsc::Sender<DemandObservation>,
}

impl ChannelDemandObservationSink {
    /// Attach the stack gate before sharing this bounded port.
    #[cfg(any(test, feature = "test-support"))]
    pub fn with_hint_gate(mut self, gate: Option<Arc<dyn HintGate>>) -> Self {
        self.hint_gate = gate;
        self
    }

    /// Wrap one bounded Tokio channel sender.
    #[must_use]
    pub const fn new(sender: mpsc::Sender<DemandObservation>) -> Self {
        Self {
            sender,
            #[cfg(any(test, feature = "test-support"))]
            hint_gate: None,
        }
    }
}

impl DemandObservationSink for ChannelDemandObservationSink {
    fn try_observe(&self, observation: DemandObservation) -> ObserveResult {
        let task_type = observation.task_type;
        #[cfg(any(test, feature = "test-support"))]
        if let Some(gate) = &self.hint_gate {
            let key = observation.controller_key();
            let result = gated_send(
                &self.sender,
                observation,
                gate.as_ref(),
                Hint::new(
                    "worker_compute_demand",
                    controller_resource(&key),
                    vec![controller_resource(&key)],
                    Rediscovery::Pass("sample_and_evaluate".into()),
                ),
            );
            runtime_metrics::record_worker_compute_observation(task_type, result);
            return result;
        }
        let result = match self.sender.try_send(observation) {
            Ok(()) => ObserveResult::Accepted,
            Err(mpsc::error::TrySendError::Full(_)) => ObserveResult::Full,
            Err(mpsc::error::TrySendError::Closed(_)) => ObserveResult::Closed,
        };
        runtime_metrics::record_worker_compute_observation(task_type, result);
        result
    }
}

/// Non-blocking deployment-reconciliation target used after registry commits.
pub trait WorkerComputeReconcileSink: Send + Sync {
    /// Attempt to enqueue one advisory exact-version reconciliation hint.
    fn try_reconcile(&self, key: ControllerInstanceKey) -> ObserveResult;
}

/// Bounded process-local reconciliation channel used after registry commits.
#[derive(Clone, Debug)]
pub struct ChannelWorkerComputeReconcileSink {
    #[cfg(any(test, feature = "test-support"))]
    hint_gate: Option<Arc<dyn HintGate>>,
    sender: mpsc::Sender<ControllerInstanceKey>,
}

impl ChannelWorkerComputeReconcileSink {
    /// Attach the stack gate before sharing this bounded port.
    #[cfg(any(test, feature = "test-support"))]
    pub fn with_hint_gate(mut self, gate: Option<Arc<dyn HintGate>>) -> Self {
        self.hint_gate = gate;
        self
    }

    /// Wrap one bounded Tokio channel sender.
    #[must_use]
    pub const fn new(sender: mpsc::Sender<ControllerInstanceKey>) -> Self {
        Self {
            sender,
            #[cfg(any(test, feature = "test-support"))]
            hint_gate: None,
        }
    }
}

impl WorkerComputeReconcileSink for ChannelWorkerComputeReconcileSink {
    fn try_reconcile(&self, key: ControllerInstanceKey) -> ObserveResult {
        #[cfg(any(test, feature = "test-support"))]
        if let Some(gate) = &self.hint_gate {
            let hint = Hint::new(
                "worker_compute_reconcile",
                controller_resource(&key),
                vec![controller_resource(&key)],
                Rediscovery::Pass("reconcile_catalog".into()),
            );
            return gated_send(&self.sender, key, gate.as_ref(), hint);
        }
        match self.sender.try_send(key) {
            Ok(()) => ObserveResult::Accepted,
            Err(mpsc::error::TrySendError::Full(_)) => ObserveResult::Full,
            Err(mpsc::error::TrySendError::Closed(_)) => ObserveResult::Closed,
        }
    }
}

#[cfg(any(test, feature = "test-support"))]
fn controller_resource(key: &ControllerInstanceKey) -> ResourceKey {
    ResourceKey::Named {
        domain: "worker-compute-controller".into(),
        key: format!(
            "{:?}",
            (key.namespace_id, &key.deployment_name.0, &key.build_id.0)
        ),
    }
}

// Reserving at the original send point preserves the bounded port's admission
// result. A retained delivery owns its permit; dropping it releases capacity.
#[cfg(any(test, feature = "test-support"))]
fn gated_send<T: Send + 'static>(
    sender: &mpsc::Sender<T>,
    value: T,
    gate: &dyn HintGate,
    hint: Hint,
) -> ObserveResult {
    if hint.task.is_none() {
        let result = match sender.try_send(value) {
            Ok(()) => ObserveResult::Accepted,
            Err(mpsc::error::TrySendError::Full(_)) => ObserveResult::Full,
            Err(mpsc::error::TrySendError::Closed(_)) => ObserveResult::Closed,
        };
        gate.send(hint, HintDelivery::new(|| {}));
        return result;
    }
    let (result, delivery) = match sender.clone().try_reserve_owned() {
        Ok(permit) => (
            ObserveResult::Accepted,
            HintDelivery::new(move || {
                let _ = permit.send(value);
            }),
        ),
        Err(mpsc::error::TrySendError::Full(_)) => (ObserveResult::Full, HintDelivery::new(|| {})),
        Err(mpsc::error::TrySendError::Closed(_)) => {
            (ObserveResult::Closed, HintDelivery::new(|| {}))
        }
    };
    gate.send(hint, delivery);
    result
}

/// Disabled observation/reconciliation target used on the default startup path.
#[derive(Clone, Copy, Debug, Default)]
pub struct DisabledWorkerComputeSink;

impl DemandObservationSink for DisabledWorkerComputeSink {
    fn try_observe(&self, observation: DemandObservation) -> ObserveResult {
        let result = ObserveResult::Disabled;
        runtime_metrics::record_worker_compute_observation(observation.task_type, result);
        result
    }
}

impl WorkerComputeReconcileSink for DisabledWorkerComputeSink {
    fn try_reconcile(&self, _key: ControllerInstanceKey) -> ObserveResult {
        ObserveResult::Disabled
    }
}

/// Namespace-catalog read failure with no edge/storage implementation leakage.
#[derive(Clone, Debug, Error, PartialEq, Eq)]
#[error("worker-compute namespace catalog failed: {message}")]
pub struct WorkerComputeCatalogError {
    /// Bounded operation context; callers must not include credentials.
    pub message: String,
}

/// Provider-neutral namespace catalog consumed by process-local reconciliation.
#[async_trait]
pub trait WorkerComputeNamespaceCatalog: Send + Sync {
    /// List active namespaces in stable namespace-ID order.
    async fn list_active(&self) -> Result<Vec<WorkerComputeNamespace>, WorkerComputeCatalogError>;

    /// Resolve the current public name for one durable namespace ID.
    async fn name_for_id(
        &self,
        namespace_id: NamespaceId,
    ) -> Result<Option<String>, WorkerComputeCatalogError>;
}

#[cfg(test)]
mod tests {
    use tokeira_types::{BuildId, DeploymentId, NamespaceId, TaskQueueName, WorkerComputeTaskType};

    use super::*;
    use crate::DemandMatchKind;

    use tokeira_storage::test_hooks::{TaskKey, in_task};

    #[derive(Debug, Default)]
    struct Gate(std::sync::Mutex<Vec<(Hint, HintDelivery)>>);
    impl HintGate for Gate {
        fn send(&self, hint: Hint, delivery: HintDelivery) {
            self.0.lock().unwrap().push((hint, delivery));
        }
    }

    #[tokio::test]
    async fn bounded_hint_ports_preserve_capacity_while_delivery_is_retained() {
        let gate = Arc::new(Gate::default());
        let (sender, mut receiver) = mpsc::channel(1);
        let sink = ChannelDemandObservationSink::new(sender).with_hint_gate(Some(gate.clone()));
        in_task(TaskKey::root("demand"), async {
            assert_eq!(sink.try_observe(observation()), ObserveResult::Accepted);
            assert_eq!(sink.try_observe(observation()), ObserveResult::Full);
        })
        .await;
        assert!(receiver.try_recv().is_err());
        let records = std::mem::take(&mut *gate.0.lock().unwrap());
        for (hint, delivery) in records {
            assert_eq!(hint.kind, "worker_compute_demand");
            delivery.deliver();
        }
        assert!(receiver.try_recv().is_ok());
        assert!(receiver.try_recv().is_err());
        let (sender, mut receiver) = mpsc::channel(1);
        let sink =
            ChannelWorkerComputeReconcileSink::new(sender).with_hint_gate(Some(gate.clone()));
        in_task(TaskKey::root("registry"), async {
            assert_eq!(
                sink.try_reconcile(observation().controller_key()),
                ObserveResult::Accepted
            );
        })
        .await;
        assert!(receiver.try_recv().is_err());
        let (hint, delivery) = gate.0.lock().unwrap().pop().unwrap();
        assert_eq!(hint.kind, "worker_compute_reconcile");
        delivery.deliver();
        assert!(receiver.try_recv().is_ok());
    }

    fn observation() -> DemandObservation {
        DemandObservation {
            namespace_id: NamespaceId::new(),
            task_queue: TaskQueueName("capacity".to_owned()),
            task_type: WorkerComputeTaskType::Workflow,
            deployment_name: DeploymentId("payments".to_owned()),
            build_id: BuildId("2026-07-27".to_owned()),
            match_kind: DemandMatchKind::NoSync,
        }
    }

    #[test]
    fn bounded_observation_sink_reports_ready_full_closed_and_disabled() {
        let (sender, mut receiver) = mpsc::channel(1);
        let sink = ChannelDemandObservationSink::new(sender);
        let accepted = observation();

        assert_eq!(sink.try_observe(accepted.clone()), ObserveResult::Accepted);
        assert_eq!(sink.try_observe(observation()), ObserveResult::Full);
        assert_eq!(receiver.try_recv().expect("accepted observation"), accepted);
        drop(receiver);
        assert_eq!(sink.try_observe(observation()), ObserveResult::Closed);
        assert_eq!(
            DisabledWorkerComputeSink.try_observe(observation()),
            ObserveResult::Disabled
        );
    }

    #[test]
    fn bounded_reconcile_sink_is_non_blocking() {
        let (sender, mut receiver) = mpsc::channel(1);
        let sink = ChannelWorkerComputeReconcileSink::new(sender);
        let key = observation().controller_key();

        assert_eq!(sink.try_reconcile(key.clone()), ObserveResult::Accepted);
        assert_eq!(sink.try_reconcile(key.clone()), ObserveResult::Full);
        assert_eq!(receiver.try_recv().expect("accepted hint"), key);
        drop(receiver);
        assert_eq!(
            sink.try_reconcile(observation().controller_key()),
            ObserveResult::Closed
        );
    }
}
