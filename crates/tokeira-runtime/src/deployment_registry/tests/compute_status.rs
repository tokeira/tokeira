//! The registry and reconciler share a clock, controller records and live endpoints.

use super::*;
use crate::{
    InMemoryWorkerComputeRepository, NexusEndpointRegistry, NexusEndpointSpec,
    NexusEndpointSpecTarget, nexus::NexusEndpointLookupError,
    nexus_store_hooks::HookedNexusEndpoints,
};
use tokeira_storage::test_hooks::{
    StoreCall, StoreCompletion, StoreDecision, StoreFault, StoreHook, TaskKey, in_task,
    repository::HookedRepository,
};
use tokeira_types::IncarnationId;

#[derive(Debug, Default)]
struct ControllerFaults {
    read: AtomicBool,
    write: AtomicBool,
    lookup: AtomicBool,
    fail_once: AtomicBool,
    conflict_once: AtomicBool,
    pause_next_load: AtomicBool,
    load_started: Notify,
    resume_load: Notify,
    reads: AtomicUsize,
    inactive: AtomicUsize,
}

#[async_trait::async_trait]
impl StoreHook for ControllerFaults {
    async fn before(&self, call: &StoreCall) -> StoreDecision {
        if call.method == "load_controller" && self.pause_next_load.swap(false, Ordering::Relaxed) {
            self.load_started.notify_one();
            self.resume_load.notified().await;
        }
        let read = matches!(
            call.method.as_str(),
            "load_controller" | "load_provider_checks"
        );
        if read {
            self.reads.fetch_add(1, Ordering::Relaxed);
        }
        if call.method == "inactivate_controller" {
            self.inactive.fetch_add(1, Ordering::Relaxed);
        }
        if call.method == "record_provider_check"
            && self.conflict_once.swap(false, Ordering::Relaxed)
        {
            return StoreDecision::Fault(StoreFault::SerializationConflict);
        }
        if (read && self.read.load(Ordering::Relaxed))
            || (call.method == "find_by_name" && self.lookup.load(Ordering::Relaxed))
            || (call.method == "record_provider_check"
                && (self.write.load(Ordering::Relaxed)
                    || self.fail_once.swap(false, Ordering::Relaxed)))
        {
            StoreDecision::Fault(StoreFault::TimeoutBeforeApply)
        } else {
            StoreDecision::Apply
        }
    }
    fn after(&self, _: &StoreCall, _: &StoreCompletion) {}
    fn synchronous(&self, _: &StoreCall, _: &StoreCompletion) {}
}

struct Fixture {
    registry: DeploymentRegistry,
    reconciler: WorkerComputeReconciler,
    background: WorkerComputeReconciler,
    clock: Arc<AdjustableClock>,
    namespace: WorkerComputeNamespace,
    endpoints: NexusEndpointRegistry,
    sink: Arc<RecordingReconcileSink>,
    fault: Arc<ControllerFaults>,
}

impl Fixture {
    async fn new() -> Self {
        let namespace_id = NamespaceId::new();
        let namespace = WorkerComputeNamespace {
            namespace_id,
            name: "payments".into(),
        };
        let clock = Arc::new(AdjustableClock(Mutex::new(OffsetDateTime::UNIX_EPOCH)));
        let deployments = Arc::new(InMemoryStore::default());
        let controllers =
            Arc::new(InMemoryWorkerComputeRepository::default().with_clock(clock.clone()));
        let fault = Arc::new(ControllerFaults::default());
        let endpoints = HookedNexusEndpoints::new(deployments.clone(), fault.clone());
        let endpoints = NexusEndpointRegistry::new(Arc::new(endpoints));
        let controllers = Arc::new(HookedRepository::new(controllers, fault.clone()));
        let background = WorkerComputeReconciler::new(
            deployments.clone(),
            controllers.clone(),
            endpoints.clone(),
            IncarnationId::new(),
        );
        let reconciler = WorkerComputeReconciler::new(
            deployments.clone(),
            controllers,
            endpoints.clone(),
            IncarnationId::new(),
        );
        let registry =
            DeploymentRegistry::with_clock(deployments, WorkerRegistry::default(), clock.clone());
        let sink = Arc::new(RecordingReconcileSink::default());
        registry.set_worker_compute_reconcile_sink(sink.clone());
        registry.set_worker_compute_reconciler(reconciler.clone());
        registry
            .create_deployment(create_cmd(namespace_id, "d", "create"))
            .await
            .unwrap();
        registry
            .create_version(create_version_cmd(namespace_id, "d", "b", "create-version"))
            .await
            .unwrap();
        Self {
            registry,
            reconciler,
            background,
            clock,
            namespace,
            endpoints,
            sink,
            fault,
        }
    }

    fn update(scaler: &str) -> ComputeConfigScalingGroupUpdate {
        let mut group = scaling_group("remote", scaler);
        group.provider.as_mut().unwrap().nexus_endpoint = "capacity".into();
        ComputeConfigScalingGroupUpdate {
            scaling_group: group,
            update_mask: vec!["provider".into(), "scaler".into()],
        }
    }

    async fn store(&self, scaler: Option<&str>, request: &str) {
        let mut cmd = compute_update_cmd(self.namespace.namespace_id, "d", Some("b"), request);
        if let Some(scaler) = scaler {
            cmd.updates.insert("main".into(), Self::update(scaler));
        } else {
            cmd.removals.insert("main".into());
        }
        self.registry.update_compute_config(cmd).await.unwrap();
    }

    async fn register(&self) {
        self.endpoints
            .create(
                NexusEndpointSpec {
                    name: "capacity".into(),
                    description: vec![],
                    target: NexusEndpointSpecTarget::External {
                        url: "https://provider.example".into(),
                    },
                },
                0,
            )
            .await
            .unwrap();
    }

    async fn status(&self) -> Option<WorkerComputeProviderCheck> {
        let view = self
            .registry
            .describe_deployment(deployment_key(self.namespace.namespace_id, "d"))
            .await
            .unwrap();
        let listed = self
            .registry
            .list_deployments(list_cmd(self.namespace.namespace_id, 10, String::new()))
            .await
            .unwrap();
        let check = |view: &DeploymentView| {
            view.versions
                .iter()
                .find(|v| v.build_id.0 == "b")
                .unwrap()
                .provider_check
                .clone()
        };
        assert_eq!(check(&view), check(&listed.deployments[0]));
        check(&view)
    }

    async fn sweep(&self) {
        self.background
            .reconcile_namespace(&self.namespace, self.clock.now())
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn provider_check_on_hint_or_sweep_tracks_replacement_removal_and_six_hours() {
    in_task(TaskKey::root("check"), async {
        for deliver_hint in [false, true] {
            let f = Fixture::new().await;
            f.store(Some("no-sync"), "one").await;
            let key = f.sink.0.lock().unwrap().pop().unwrap();
            assert_eq!(f.status().await, None);
            if deliver_hint {
                f.reconciler
                    .reconcile_key(&f.namespace, &key, f.clock.now())
                    .await
                    .unwrap();
            } else {
                f.sweep().await;
            }
            let first = f.status().await.unwrap();
            assert_eq!(first.checked_at, f.clock.now());
            assert!(
                first
                    .error_message
                    .contains("endpoint 'capacity' is not registered")
            );
            f.register().await;
            f.clock
                .advance(Duration::hours(6) - Duration::nanoseconds(1));
            f.sweep().await;
            assert_eq!(f.status().await.unwrap(), first);
            f.clock.advance(Duration::nanoseconds(1));
            f.sweep().await;
            let passed = f.status().await.unwrap();
            assert_eq!(passed.checked_at, f.clock.now());
            assert!(passed.error_message.is_empty());
            f.store(Some("rate-based"), "two").await;
            assert_eq!(f.status().await.unwrap(), passed);
            f.clock.advance(Duration::seconds(1));
            f.sweep().await;
            let failed = f.status().await.unwrap();
            assert_eq!(
                failed.error_message,
                "main: Could not instantiate scaling algorithm with type 'rate-based'"
            );
            assert_eq!(failed.checked_at, f.clock.now());
            f.store(None, "three").await;
            f.clock.advance(Duration::hours(7));
            f.sweep().await;
            let retained = f.status().await.unwrap();
            assert_eq!(retained.checked_at, failed.checked_at);
            assert_eq!(retained.error_message, failed.error_message);
            assert_ne!(retained.config_digest, failed.config_digest);
        }
    })
    .await;
}

#[tokio::test]
async fn validation_records_only_the_stored_configuration_and_reports_failure() {
    in_task(TaskKey::root("validate"), async {
        let f = Fixture::new().await;
        let cmd = validate_compute_cmd(f.namespace.namespace_id, "d", Some("b"));
        assert!(matches!(
            f.registry.validate_compute_config(cmd.clone()).await,
            Err(RegistryError::InvalidArgument(_))
        ));
        f.store(Some("no-sync"), "one").await;
        let mut changed = cmd.clone();
        changed
            .updates
            .insert("main".into(), Fixture::update("rate-based"));
        f.registry.validate_compute_config(changed).await.unwrap();
        assert!(f.status().await.is_none());
        let err = f
            .registry
            .validate_compute_config(cmd.clone())
            .await
            .unwrap_err();
        let first = f.status().await.unwrap();
        assert!(
            matches!(err, RegistryError::InvalidArgument(message) if message == first.error_message)
        );
        f.register().await;
        f.clock.advance(Duration::seconds(1));
        let mut remove = cmd.clone();
        remove.removals.insert("main".into());
        f.registry.validate_compute_config(remove).await.unwrap();
        assert_eq!(f.status().await.unwrap(), first);
        f.registry.validate_compute_config(cmd).await.unwrap();
        let passed = f.status().await.unwrap();
        assert_eq!(passed.checked_at, f.clock.now());
        assert!(passed.error_message.is_empty());
    })
    .await;
}

#[tokio::test]
async fn failed_early_validation_write_retries_on_the_next_sweep() {
    in_task(TaskKey::root("retry"), async {
        let f = Fixture::new().await;
        f.store(Some("no-sync"), "one").await;
        f.sweep().await;
        let first = f.status().await.unwrap();
        f.register().await;
        f.clock.advance(Duration::seconds(1));
        f.fault.fail_once.store(true, Ordering::Relaxed);
        let cmd = validate_compute_cmd(f.namespace.namespace_id, "d", Some("b"));
        assert!(matches!(
            f.registry.validate_compute_config(cmd).await,
            Err(RegistryError::StoreUnavailable(_))
        ));
        let retained = f.status().await.unwrap();
        assert_eq!(retained.checked_at, first.checked_at);
        assert_eq!(retained.error_message, first.error_message);
        f.sweep().await;
        assert!(f.status().await.unwrap().error_message.is_empty());
    })
    .await;
}

#[tokio::test]
async fn failed_retry_marker_preserves_the_stored_deadline() {
    in_task(TaskKey::root("outage"), async {
        let f = Fixture::new().await;
        f.store(Some("no-sync"), "one").await;
        f.sweep().await;
        let first = f.status().await.unwrap();
        f.register().await;
        f.fault.write.store(true, Ordering::Relaxed);
        let cmd = validate_compute_cmd(f.namespace.namespace_id, "d", Some("b"));
        assert!(matches!(
            f.registry.validate_compute_config(cmd).await,
            Err(RegistryError::StoreUnavailable(_))
        ));
        f.fault.write.store(false, Ordering::Relaxed);
        f.clock.advance(Duration::hours(5));
        f.sweep().await;
        assert_eq!(f.status().await.unwrap(), first);
        f.clock.advance(Duration::hours(1));
        f.sweep().await;
        assert!(f.status().await.unwrap().error_message.is_empty());
    })
    .await;
}

#[tokio::test]
async fn polled_build_starts_unchecked_after_deletion_or_eviction() {
    in_task(TaskKey::root("recreate"), async {
        for evict in [false, true] {
            let f = Fixture::new().await;
            let ns = f.namespace.namespace_id;
            f.store(Some("no-sync"), "one").await;
            f.sweep().await;
            assert!(!f.status().await.unwrap().error_message.is_empty());
            f.clock.advance(Duration::seconds(1));
            if evict {
                let repo = &f.registry.repository;
                let key = deployment_key(ns, "d");
                let mut record = repo.load_deployment(&key).await.unwrap().unwrap();
                let expected = record.conflict_token;
                for index in 1..MAX_VERSIONS_PER_DEPLOYMENT {
                    let mut version = stored_version(&format!("other-{index}"));
                    version.create_time = f.clock.now();
                    record.versions.insert(version.build_id.clone(), version);
                }
                repo.put_deployment(record, Some(expected)).await.unwrap();
                f.registry
                    .create_version(create_version_cmd(ns, "d", "new", "evict"))
                    .await
                    .unwrap();
                assert!(
                    !repo
                        .load_deployment(&key)
                        .await
                        .unwrap()
                        .unwrap()
                        .versions
                        .contains_key(&BuildId("b".into()))
                );
            } else {
                f.registry
                    .delete_version(delete_version_cmd(ns, "d", Some("b"), "", false))
                    .await
                    .unwrap();
            }
            f.clock.advance(Duration::seconds(1));
            f.registry
                .register_polled_deployment(register_polled_cmd(
                    ns,
                    "d",
                    "b",
                    "queue",
                    DeploymentTaskQueueType::Workflow,
                ))
                .await
                .unwrap();
            assert!(f.status().await.is_none());
            f.register().await;
            f.store(Some("no-sync"), "two").await;
            assert!(f.status().await.is_none());
            f.sweep().await;
            let check = f.status().await.unwrap();
            assert_eq!(check.checked_at, f.clock.now());
            assert!(check.error_message.is_empty());
        }
    })
    .await;
}

#[tokio::test]
async fn restoring_identical_config_is_due_on_another_node() {
    in_task(TaskKey::root("restore"), async {
        for (missed_write, conflict) in [(false, false), (false, true), (true, false)] {
            let f = Fixture::new().await;
            f.store(Some("no-sync"), "one").await;
            f.sweep().await;
            let first = f.status().await.unwrap();
            f.fault.write.store(missed_write, Ordering::Relaxed);
            f.fault.conflict_once.store(conflict, Ordering::Relaxed);
            f.store(None, "remove").await;
            f.fault.write.store(false, Ordering::Relaxed);
            if missed_write {
                f.reconciler
                    .reconcile_namespace(&f.namespace, f.clock.now())
                    .await
                    .unwrap();
            }
            f.register().await;
            f.clock.advance(Duration::seconds(1));
            f.store(Some("no-sync"), "restore").await;
            assert_eq!(f.status().await.unwrap().error_message, first.error_message);
            f.sweep().await;
            let checked = f.status().await.unwrap();
            assert!(checked.error_message.is_empty());
            assert_eq!(checked.checked_at, f.clock.now());
        }
    })
    .await;
}

#[tokio::test]
async fn identical_restore_before_removal_reads_the_version_is_due_on_hint() {
    in_task(TaskKey::root("concurrent-restore"), async {
        let f = Fixture::new().await;
        f.store(Some("no-sync"), "one").await;
        f.sweep().await;
        let first = f.status().await.unwrap();
        assert!(!first.error_message.is_empty());
        f.register().await;
        f.clock.advance(Duration::seconds(1));

        f.fault.pause_next_load.store(true, Ordering::Relaxed);
        let (_, key) = tokio::join!(f.store(None, "remove"), async {
            f.fault.load_started.notified().await;
            f.store(Some("no-sync"), "restore").await;
            let key = f.sink.0.lock().unwrap().pop().unwrap();
            f.fault.resume_load.notify_one();
            key
        });
        let retained = f.status().await.unwrap();
        assert_eq!(retained.checked_at, first.checked_at);
        assert_eq!(retained.error_message, first.error_message);
        f.background
            .reconcile_key(&f.namespace, &key, f.clock.now())
            .await
            .unwrap();
        let checked = f.status().await.unwrap();
        assert_eq!(checked.checked_at, f.clock.now());
        assert!(checked.error_message.is_empty());
    })
    .await;
}

#[tokio::test]
async fn failed_removal_write_keeps_deadline_if_restore_precedes_sweep() {
    in_task(TaskKey::root("missed-removal"), async {
        let f = Fixture::new().await;
        f.store(Some("no-sync"), "one").await;
        f.sweep().await;
        let first = f.status().await.unwrap();
        f.register().await;
        f.fault.fail_once.store(true, Ordering::Relaxed);
        f.store(None, "remove").await;
        f.store(Some("no-sync"), "restore").await;
        f.clock.advance(Duration::hours(5));
        f.sweep().await;
        assert_eq!(f.status().await.unwrap(), first);
        f.clock.advance(Duration::hours(1));
        f.sweep().await;
        let checked = f.status().await.unwrap();
        assert_eq!(checked.checked_at, f.clock.now());
        assert!(checked.error_message.is_empty());
    })
    .await;
}

#[tokio::test]
async fn hint_still_activates_scaling_when_check_write_fails() {
    in_task(TaskKey::root("activate"), async {
        let f = Fixture::new().await;
        f.store(Some("no-sync"), "one").await;
        let key = f.sink.0.lock().unwrap().pop().unwrap();
        f.fault.write.store(true, Ordering::Relaxed);
        assert!(
            f.reconciler
                .reconcile_key(&f.namespace, &key, f.clock.now())
                .await
                .is_err()
        );
        let record = f.reconciler.load_controller(&key).await.unwrap().unwrap();
        assert!(record.provider_check.is_none());
        assert!(record.groups.values().any(|g| g.last_action_id.is_some()));
    })
    .await;
}

// Nobody knows then whether the endpoint exists. "Not registered" would stand for six hours.
#[tokio::test]
async fn an_endpoint_lookup_without_an_answer_records_no_check() {
    in_task(TaskKey::root("silent endpoints"), async {
        let f = Fixture::new().await;
        f.register().await;
        f.store(Some("no-sync"), "one").await;
        let key = f.sink.0.lock().unwrap().pop().unwrap();
        f.fault.lookup.store(true, Ordering::Relaxed);
        let hint = f
            .reconciler
            .reconcile_key(&f.namespace, &key, f.clock.now());
        assert!(hint.await.unwrap_err().is::<NexusEndpointLookupError>());
        let cmd = validate_compute_cmd(f.namespace.namespace_id, "d", Some("b"));
        assert!(matches!(
            f.registry.validate_compute_config(cmd).await,
            Err(RegistryError::StoreUnavailable(_))
        ));
        assert_eq!(f.status().await, None);
        f.fault.lookup.store(false, Ordering::Relaxed);
        f.sweep().await;
        assert!(f.status().await.unwrap().error_message.is_empty());
    })
    .await;
}

#[tokio::test]
async fn sweep_skips_inactive_check_only_records() {
    in_task(TaskKey::root("inactive"), async {
        let f = Fixture::new().await;
        f.clock.advance(Duration::seconds(1));
        f.store(Some("rate-based"), "one").await;
        let key = f.sink.0.lock().unwrap().pop().unwrap();
        f.sweep().await;
        assert!(f.status().await.is_some());
        f.sweep().await;
        assert_eq!(f.fault.inactive.load(Ordering::Relaxed), 0);
        let record = f.reconciler.load_controller(&key).await.unwrap().unwrap();
        assert_eq!(record.reconciled_at, OffsetDateTime::UNIX_EPOCH);
        f.store(Some("no-sync"), "two").await;
        f.sweep().await;
        let admitted = f.reconciler.load_controller(&key).await.unwrap().unwrap();
        assert_eq!(admitted.reconciled_at, f.clock.now());
    })
    .await;
}

#[tokio::test]
async fn summaries_read_latest_current_and_ramping_in_one_batch() {
    in_task(TaskKey::root("batch"), async {
        let f = Fixture::new().await;
        let ns = f.namespace.namespace_id;
        let mut current = set_current_cmd(ns, "d", Some("b"), None);
        current.allow_no_pollers = true;
        f.registry.set_current_version(current).await.unwrap();
        let mut ramp = set_ramping_cmd(ns, "d", Some("ramp"), 10.0, None);
        ramp.allow_no_pollers = true;
        f.registry.set_ramping_version(ramp).await.unwrap();
        f.clock.advance(Duration::seconds(1));
        f.registry
            .create_version(create_version_cmd(ns, "d", "latest", "new"))
            .await
            .unwrap();
        for build in ["b", "ramp", "latest"] {
            let mut cmd = compute_update_cmd(ns, "d", Some(build), build);
            cmd.updates
                .insert(build.into(), Fixture::update("rate-based"));
            f.registry.update_compute_config(cmd).await.unwrap();
        }
        f.sweep().await;
        f.fault.reads.store(0, Ordering::Relaxed);
        let view = f
            .registry
            .describe_deployment(deployment_key(ns, "d"))
            .await
            .unwrap();
        assert_eq!(f.fault.reads.swap(0, Ordering::Relaxed), 1);
        let page = f
            .registry
            .list_deployments(list_cmd(ns, 10, String::new()))
            .await
            .unwrap();
        assert_eq!(f.fault.reads.load(Ordering::Relaxed), 1);
        assert_eq!(view.versions.len(), 3);
        for version in &view.versions {
            assert!(
                version
                    .provider_check
                    .as_ref()
                    .unwrap()
                    .error_message
                    .starts_with(&version.build_id.0)
            );
        }
        assert_eq!(page.deployments[0].versions, view.versions);
    })
    .await;
}

#[tokio::test]
async fn failed_controller_read_fails_describe_and_list() {
    in_task(TaskKey::root("summary"), async {
        let f = Fixture::new().await;
        f.store(Some("rate-based"), "one").await;
        f.sweep().await;
        assert!(f.status().await.is_some());
        f.fault.read.store(true, Ordering::Relaxed);
        let ns = f.namespace.namespace_id;
        assert!(matches!(
            f.registry
                .describe_deployment(deployment_key(ns, "d"))
                .await,
            Err(RegistryError::StoreUnavailable(_))
        ));
        assert!(matches!(
            f.registry
                .list_deployments(list_cmd(ns, 10, String::new()))
                .await,
            Err(RegistryError::StoreUnavailable(_))
        ));
    })
    .await;
}
