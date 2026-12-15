//! Exercise routing validation against a managed deployment and compare
//! both Describe views across changes at distinct clock times.

use super::*;
use tokeira_types::{IdentitySource, SeededIdentities};

fn poll(ns: NamespaceId, build: &str) -> RegisterPolledDeployment {
    register_polled_cmd(ns, "d", build, "q", DeploymentTaskQueueType::Workflow)
}

#[tokio::test]
async fn described_token_survives_version_and_queue_registration() {
    let (registry, store) = registry_with_store();
    let ns = NamespaceId::new();
    let key = deployment_key(ns, "d");
    let create = create_cmd(ns, "d", "request");
    let created = registry.create_deployment(create.clone()).await.unwrap();
    let described = registry.describe_deployment(key.clone()).await.unwrap();
    let token = described.conflict_token;
    assert_eq!(token, created.conflict_token);
    for queue in ["q", "another"] {
        let mut request = poll(ns, "C");
        request.task_queue = queue.into();
        registry.register_polled_deployment(request).await.unwrap();
        assert_eq!(
            registry
                .describe_deployment(key.clone())
                .await
                .unwrap()
                .conflict_token,
            token
        );
    }
    assert_ne!(
        store
            .load_deployment(&key)
            .await
            .unwrap()
            .unwrap()
            .conflict_token,
        token
    );
    assert_eq!(
        registry
            .create_deployment(create)
            .await
            .unwrap()
            .conflict_token,
        token
    );
    let result = registry
        .set_current_version(set_current_cmd(ns, "d", Some("C"), Some(token)))
        .await
        .unwrap();
    assert_ne!(result.conflict_token, token);
    assert_eq!(
        registry
            .describe_deployment(key)
            .await
            .unwrap()
            .conflict_token,
        result.conflict_token
    );
}

#[tokio::test]
async fn a_record_without_a_separate_token_accepts_its_generation_after_an_older_rewrite() {
    let (registry, store) = registry_with_store();
    let ns = NamespaceId::new();
    let key = deployment_key(ns, "d");
    let created = registry
        .create_deployment(create_cmd(ns, "d", "request"))
        .await
        .unwrap();
    registry
        .register_polled_deployment(poll(ns, "C"))
        .await
        .unwrap();
    let mut record = store.load_deployment(&key).await.unwrap().unwrap();
    assert_eq!(
        record.public_conflict_token.take(),
        Some(created.conflict_token)
    );
    let expected = record.conflict_token;
    let DeploymentCasResult::Applied { token } =
        store.put_deployment(record, Some(expected)).await.unwrap()
    else {
        panic!("the earlier writer has the current generation");
    };
    let described = registry.describe_deployment(key).await.unwrap();
    assert_eq!(described.conflict_token, token);
    let mut current = set_current_cmd(ns, "d", Some("C"), Some(created.conflict_token));
    assert_eq!(
        registry
            .set_current_version(current.clone())
            .await
            .unwrap_err(),
        RegistryError::FailedPrecondition("conflict token mismatch".into())
    );
    current.conflict_token = Some(described.conflict_token);
    registry.set_current_version(current).await.unwrap();
}

#[tokio::test]
async fn registration_drainage_and_deletion_preserve_the_token_until_recreation() {
    let (registry, _) = registry_with_store();
    let ns = NamespaceId::new();
    let key = deployment_key(ns, "d");
    let create = create_cmd(ns, "d", "request");
    let token = registry
        .create_deployment(create.clone())
        .await
        .unwrap()
        .conflict_token;
    registry
        .register_polled_deployment(poll(ns, "C"))
        .await
        .unwrap();
    registry
        .apply_version_drainage(
            ns,
            key.deployment_name.clone(),
            BuildId("C".into()),
            VersionDrainageStatus::Drained,
        )
        .await
        .unwrap();
    registry
        .delete_version(delete_version_cmd_with_auth(
            ns,
            "d",
            Some("C"),
            Some(token),
            "operator-b",
        ))
        .await
        .unwrap();
    assert_eq!(
        registry
            .describe_deployment(key)
            .await
            .unwrap()
            .conflict_token,
        token
    );
    registry
        .delete_deployment(delete_cmd(ns, "d", Some(token)))
        .await
        .unwrap();
    let recreated = registry.create_deployment(create).await.unwrap();
    assert_ne!(recreated.conflict_token, token);
}

#[tokio::test]
async fn anonymous_delete_records_its_request_uuid_and_breaks_a_routing_repeat() {
    let (registry, store) = registry_with_store();
    let registry = registry.with_identity_source(Arc::new(SeededIdentities::new(7)));
    let expected = SeededIdentities::new(7);
    let ns = NamespaceId::new();
    let key = deployment_key(ns, "d");
    for build in ["C", "old", "other"] {
        registry
            .register_polled_deployment(poll(ns, build))
            .await
            .unwrap();
    }
    registry
        .apply_version_drainage(
            ns,
            key.deployment_name.clone(),
            BuildId("old".into()),
            VersionDrainageStatus::Drained,
        )
        .await
        .unwrap();
    let before = registry.describe_deployment(key.clone()).await.unwrap();
    let mut current = set_current_cmd(ns, "d", Some("C"), Some(before.conflict_token));
    current.identity.clear();
    let promoted = registry.set_current_version(current.clone()).await.unwrap();
    assert!(promoted.deployment.last_modifier_identity.is_empty());
    registry
        .delete_version(delete_version_cmd_with_auth(ns, "d", Some("old"), None, ""))
        .await
        .unwrap();
    let record = store.load_deployment(&key).await.unwrap().unwrap();
    assert!(!record.versions.contains_key(&BuildId("old".into())));
    assert_eq!(record.public_conflict_token(), promoted.conflict_token);
    assert_eq!(
        record.last_modifier_identity,
        expected.next_uuid().to_string()
    );
    assert_eq!(
        registry.set_current_version(current).await.unwrap_err(),
        RegistryError::FailedPrecondition("conflict token mismatch".into())
    );

    registry
        .set_manager(set_manager_cmd(
            ns,
            "d",
            Some(NewManagerIdentity::SelfIdentity),
            None,
            "owner",
        ))
        .await
        .unwrap();
    let managed = store.load_deployment(&key).await.unwrap().unwrap();
    let error = registry
        .delete_version(delete_version_cmd_with_auth(
            ns,
            "d",
            Some("other"),
            None,
            "",
        ))
        .await
        .unwrap_err();
    let RegistryError::FailedPrecondition(message) = error else {
        panic!("{error:?}");
    };
    assert!(message.starts_with(&format!(
        "ManagerIdentity 'owner' is set and does not match user identity '{}'",
        expected.next_uuid()
    )));
    assert_eq!(store.load_deployment(&key).await.unwrap().unwrap(), managed);
}

#[tokio::test]
async fn deployment_limit_precedes_update_validation_only_for_new_names() {
    let (registry, store) = registry_with_store();
    let ns = NamespaceId::new();
    for index in 0..99 {
        registry
            .create_deployment(create_cmd(ns, &format!("d-{index}"), "create"))
            .await
            .unwrap();
    }
    let mut last = set_current_cmd(ns, "d", Some("C"), None);
    last.allow_no_pollers = true;
    registry.set_current_version(last).await.unwrap();
    let mut current = set_current_cmd(ns, "full", Some("C"), Some(ConflictToken::default()));
    current.allow_no_pollers = true;
    let mut ramp = set_ramping_cmd(ns, "full", Some("R"), 10.0, None);
    ramp.allow_no_pollers = true;
    let mut first_poll = poll(ns, "C");
    first_poll.deployment_name = DeploymentName("full".into());
    for error in [
        registry
            .set_current_version(current.clone())
            .await
            .unwrap_err(),
        registry
            .set_ramping_version(ramp.clone())
            .await
            .unwrap_err(),
        registry
            .register_polled_deployment(first_poll)
            .await
            .unwrap_err(),
        registry
            .create_deployment(create_cmd(ns, "full", "new"))
            .await
            .unwrap_err(),
    ] {
        assert_eq!(error, RegistryError::DeploymentLimitReached(100));
        assert_eq!(
            error.to_string(),
            "reached maximum deployments in namespace (100)"
        );
    }
    assert!(
        store
            .load_deployment(&deployment_key(ns, "full"))
            .await
            .unwrap()
            .is_none()
    );
    registry
        .create_deployment(create_cmd(ns, "d-0", "create"))
        .await
        .unwrap();
    registry
        .register_polled_deployment(poll(ns, "C"))
        .await
        .unwrap();
    ramp.deployment_name = DeploymentName("d".into());
    registry.set_ramping_version(ramp).await.unwrap();
    current.namespace_id = NamespaceId::new();
    current.conflict_token = None;
    registry.set_current_version(current).await.unwrap();
}

#[tokio::test]
async fn rejected_polls_count_only_bounded_keys_and_read_no_deployment_documents() {
    let (registry, _, store) = racing_registries();
    store.pause_next_read.store(false, Ordering::Relaxed);
    let ns = NamespaceId::new();
    for index in 0..=MAX_DEPLOYMENTS_PER_NAMESPACE {
        let name = DeploymentName(format!("a-{index}"));
        store
            .inner
            .put_deployment(auto_created_deployment(ns, &name, registry.now()), None)
            .await
            .unwrap();
    }
    for _ in 0..3 {
        assert_eq!(
            registry
                .register_polled_deployment(poll(ns, "C"))
                .await
                .unwrap_err(),
            RegistryError::DeploymentLimitReached(MAX_DEPLOYMENTS_PER_NAMESPACE)
        );
    }
    assert_eq!(
        store.counted_keys.load(Ordering::Relaxed),
        3 * MAX_DEPLOYMENTS_PER_NAMESPACE
    );
    assert_eq!(store.documents.load(Ordering::Relaxed), 0);
    assert_eq!(store.reads.load(Ordering::Relaxed), 6);
    assert_eq!(store.writes.load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn racing_same_name_retries_at_capacity_and_beyond_the_counted_keys() {
    for over_capacity in [false, true] {
        let (contender, winner, store) = racing_registries();
        let ns = NamespaceId::new();
        for index in 1..MAX_DEPLOYMENTS_PER_NAMESPACE {
            winner
                .create_deployment(create_cmd(ns, &format!("a-{index}"), "seed"))
                .await
                .unwrap();
        }
        let request = create_cmd(ns, "z", "shared");
        let (result, created) = tokio::join!(contender.create_deployment(request.clone()), async {
            store.captured.notified().await;
            let created = winner.create_deployment(request).await.unwrap();
            if over_capacity {
                let extra =
                    auto_created_deployment(ns, &DeploymentName("a-0".into()), winner.now());
                assert!(matches!(
                    store.inner.put_deployment(extra, None).await.unwrap(),
                    DeploymentCasResult::Applied { .. }
                ));
            }
            store.resume.notify_one();
            created
        });
        assert_eq!(result.unwrap(), created);
        assert_eq!(
            store.counted_keys.load(Ordering::Relaxed),
            MAX_DEPLOYMENTS_PER_NAMESPACE
        );
        assert_eq!(store.writes.load(Ordering::Relaxed), 0);
    }
}

#[cfg(feature = "conformance")]
#[tokio::test]
async fn deployment_limit_tracks_live_overrides_and_reports_the_limit_used() {
    crate::conformance::install_registry_reads();
    let overrides = tokeira_conformance::overrides();
    overrides.reset();
    overrides
        .set("matching.maxDeployments", OverrideValue::Int(1))
        .unwrap();
    let (registry, _) = registry_with_store();
    let ns = NamespaceId::new();
    registry
        .create_deployment(create_cmd(ns, "first", "start"))
        .await
        .unwrap();
    let refused = registry
        .register_polled_deployment(poll(ns, "C"))
        .await
        .unwrap_err();
    overrides
        .set("matching.maxDeployments", OverrideValue::Int(1000))
        .unwrap();
    assert_eq!(
        refused.to_string(),
        "reached maximum deployments in namespace (1)"
    );
    registry
        .register_polled_deployment(poll(ns, "C"))
        .await
        .unwrap();
    assert_eq!(max_deployments_per_namespace(), 1000);
    overrides.reset();
    assert_eq!(
        max_deployments_per_namespace(),
        MAX_DEPLOYMENTS_PER_NAMESPACE
    );
}

#[tokio::test]
async fn failed_queue_checks_keep_the_new_version_without_routing_to_it() {
    for ramp in [false, true] {
        let (registry, store) = registry_with_store();
        let ns = NamespaceId::new();
        let key = deployment_key(ns, "d");
        registry
            .register_polled_deployment(poll(ns, "C"))
            .await
            .unwrap();
        registry
            .set_current_version(set_current_cmd(ns, "d", Some("C"), None))
            .await
            .unwrap();
        seed_open_pinned_workflow(&store, ns, "d", "C", "q", "pressure").await;
        let before = store.load_deployment(&key).await.unwrap().unwrap();
        let attempt = || async {
            if ramp {
                let mut cmd = set_ramping_cmd(ns, "d", Some("new"), 10.0, None);
                cmd.allow_no_pollers = true;
                cmd.ignore_missing_task_queues = false;
                cmd.identity = "other".into();
                registry.set_ramping_version(cmd).await.unwrap_err()
            } else {
                let mut cmd = set_current_cmd(ns, "d", Some("new"), None);
                cmd.allow_no_pollers = true;
                cmd.ignore_missing_task_queues = false;
                cmd.identity = "other".into();
                registry.set_current_version(cmd).await.unwrap_err()
            }
        };
        let error = attempt().await;
        assert!(
            matches!(&error, RegistryError::FailedPrecondition(text) if text.contains("missing active task queues"))
        );
        let after = store.load_deployment(&key).await.unwrap().unwrap();
        assert_eq!(after.routing_config, before.routing_config);
        assert_eq!(after.queue_routing, before.queue_routing);
        assert_eq!(after.last_modifier_identity, before.last_modifier_identity);
        assert_eq!(after.versions.len(), 2);
        assert_eq!(
            after.public_conflict_token(),
            before.public_conflict_token()
        );
        assert_eq!(
            after.versions[&BuildId("C".into())],
            before.versions[&BuildId("C".into())]
        );
        let registry_after_restart = registry_for_store_at(store.clone(), registry.now());
        let version = registry_after_restart
            .describe_version(describe_version_cmd(ns, "d", Some("new"), "", false))
            .await
            .unwrap();
        assert_eq!(
            version.record.status,
            WorkerDeploymentVersionStatus::Created
        );
        assert!(version.record.last_modifier_identity.is_empty());
        assert!(version.record.routing_changed_time.is_none());
        let deployment = registry_after_restart
            .describe_deployment(key.clone())
            .await
            .unwrap();
        let summary = deployment
            .versions
            .iter()
            .find(|v| v.build_id == version.build_id)
            .unwrap();
        assert_eq!(
            summary.record.status,
            WorkerDeploymentVersionStatus::Inactive
        );
        assert_eq!(attempt().await, error);
        assert_eq!(store.load_deployment(&key).await.unwrap().unwrap(), after);
    }
}

#[tokio::test]
async fn failed_queue_check_keeps_the_eviction_and_lists_the_new_version() {
    let (registry, store) = registry_with_store();
    let ns = NamespaceId::new();
    let key = deployment_key(ns, "d");
    registry
        .register_polled_deployment(poll(ns, "C"))
        .await
        .unwrap();
    registry
        .set_current_version(set_current_cmd(ns, "d", Some("C"), None))
        .await
        .unwrap();
    seed_open_pinned_workflow(&store, ns, "d", "C", "q", "pressure").await;
    let mut before = store.load_deployment(&key).await.unwrap().unwrap();
    for index in 1..MAX_VERSIONS_PER_DEPLOYMENT {
        let mut version = stored_version(&format!("old-{index}"));
        version.create_time += Duration::seconds(i64::try_from(index).unwrap());
        before.versions.insert(version.build_id.clone(), version);
    }
    let expected = before.conflict_token;
    assert!(matches!(
        store
            .put_deployment(before.clone(), Some(expected))
            .await
            .unwrap(),
        DeploymentCasResult::Applied { .. }
    ));
    let registry = registry_for_store_at(store.clone(), registry.now() + Duration::minutes(2));
    let mut cmd = set_ramping_cmd(ns, "d", Some("new"), 10.0, None);
    cmd.allow_no_pollers = true;
    cmd.ignore_missing_task_queues = false;
    let error = registry.set_ramping_version(cmd).await.unwrap_err();
    assert!(
        matches!(error, RegistryError::FailedPrecondition(text) if text.contains("missing active task queues"))
    );

    let mut after = store.load_deployment(&key).await.unwrap().unwrap();
    assert_eq!(after.routing_config, before.routing_config);
    assert_eq!(after.queue_routing, before.queue_routing);
    assert_eq!(after.last_modifier_identity, before.last_modifier_identity);
    assert_eq!(after.versions.len(), MAX_VERSIONS_PER_DEPLOYMENT);
    let added = after.versions.remove(&BuildId("new".into())).unwrap();
    assert_eq!(added.status, WorkerDeploymentVersionStatus::Created);
    before.versions.remove(&BuildId("old-1".into())).unwrap();
    assert_eq!(after.versions, before.versions);

    let listed = registry
        .list_deployments(list_cmd(ns, 1, String::new()))
        .await
        .unwrap();
    let latest = listed.deployments[0]
        .versions
        .iter()
        .max_by_key(|v| v.record.create_time)
        .unwrap();
    assert_eq!(latest.build_id, added.build_id);
    assert_eq!(
        latest.record.status,
        WorkerDeploymentVersionStatus::Inactive
    );
}

fn racing_registries() -> (
    DeploymentRegistry,
    DeploymentRegistry,
    Arc<ReactivationStore>,
) {
    let store = Arc::new(ReactivationStore {
        allow_writes: true,
        pause_next_read: AtomicBool::new(true),
        ..Default::default()
    });
    let contender = DeploymentRegistry::new(store.clone(), WorkerRegistry::default());
    let winner = registry_for_store_at(store.inner.clone(), contender.now());
    (contender, winner, store)
}

#[tokio::test]
async fn setter_retries_with_the_described_token_after_registration_wins_the_write() {
    let (contender, winner, store) = racing_registries();
    let ns = NamespaceId::new();
    let key = deployment_key(ns, "d");
    winner
        .register_polled_deployment(poll(ns, "C"))
        .await
        .unwrap();
    let token = winner
        .describe_deployment(key.clone())
        .await
        .unwrap()
        .conflict_token;
    let command = set_current_cmd(ns, "d", Some("C"), Some(token));
    let (result, ()) = tokio::join!(contender.set_current_version(command), async {
        store.captured.notified().await;
        winner
            .register_polled_deployment(poll(ns, "other"))
            .await
            .unwrap();
        let registered = store.inner.load_deployment(&key).await.unwrap().unwrap();
        assert_eq!(registered.public_conflict_token(), token);
        assert_ne!(registered.conflict_token, token);
        store.resume.notify_one();
    });
    let updated = result.unwrap();
    assert_eq!(store.writes.load(Ordering::Relaxed), 2);
    let current = store.inner.load_deployment(&key).await.unwrap().unwrap();
    assert!(current.versions.contains_key(&BuildId("other".into())));
    assert_ne!(updated.conflict_token, token);
    assert_eq!(current.public_conflict_token(), updated.conflict_token);
}

#[tokio::test]
async fn concurrent_registrations_retry_on_generation_even_with_the_same_public_token() {
    let (contender, winner, store) = racing_registries();
    let ns = NamespaceId::new();
    let created = winner
        .create_deployment(create_cmd(ns, "d", "request"))
        .await
        .unwrap();
    let (result, ()) = tokio::join!(contender.register_polled_deployment(poll(ns, "C")), async {
        store.captured.notified().await;
        winner
            .register_polled_deployment(poll(ns, "R"))
            .await
            .unwrap();
        store.resume.notify_one();
    });
    result.unwrap();
    assert_eq!(store.writes.load(Ordering::Relaxed), 2);
    let record = store
        .inner
        .load_deployment(&deployment_key(ns, "d"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(record.versions.len(), 2);
    assert_eq!(
        record.conflict_token.generation(),
        created.conflict_token.generation() + 2
    );
    assert_eq!(record.public_conflict_token(), created.conflict_token);
}

#[tokio::test]
async fn a_poll_can_satisfy_the_queue_check_during_a_version_start() {
    let (contender, winner, store) = racing_registries();
    let ns = NamespaceId::new();
    winner
        .register_polled_deployment(poll(ns, "C"))
        .await
        .unwrap();
    winner
        .set_current_version(set_current_cmd(ns, "d", Some("C"), None))
        .await
        .unwrap();
    store.pause_next_read.store(false, Ordering::Relaxed);
    store.pause_listing.store(true, Ordering::Relaxed);
    let mut ramp = set_ramping_cmd(ns, "d", Some("R"), 10.0, None);
    ramp.allow_no_pollers = true;
    ramp.ignore_missing_task_queues = false;
    let (result, ()) = tokio::join!(contender.set_ramping_version(ramp), async {
        store.captured.notified().await;
        winner
            .register_polled_deployment(poll(ns, "R"))
            .await
            .unwrap();
        store.resume.notify_one();
    });
    let applied = result.unwrap();
    assert_eq!(store.writes.load(Ordering::Relaxed), 2);
    assert_eq!(applied.deployment.routing_config.revision_number, 2);
    let version = described(&winner, ns, "R").await;
    assert_eq!(version.status, WorkerDeploymentVersionStatus::Ramping);
    assert_eq!(version.polled_task_queues.len(), 1);
}

#[tokio::test]
async fn competing_updates_with_start_recheck_the_winning_current() {
    let (contender, winner, store) = racing_registries();
    let ns = NamespaceId::new();
    let mut ramp = set_ramping_cmd(ns, "d", Some("C"), 10.0, None);
    ramp.allow_no_pollers = true;
    let mut current = set_current_cmd(ns, "d", Some("C"), None);
    current.allow_no_pollers = true;
    let (result, applied) = tokio::join!(contender.set_ramping_version(ramp), async {
        store.captured.notified().await;
        let applied = winner.set_current_version(current).await.unwrap();
        store.resume.notify_one();
        applied
    });
    assert_eq!(
        result.unwrap_err(),
        RegistryError::FailedPrecondition(
            "requested ramping version d.C is already current".into()
        )
    );
    assert_eq!(store.writes.load(Ordering::Relaxed), 1);
    assert_eq!(
        winner
            .describe_deployment(deployment_key(ns, "d"))
            .await
            .unwrap(),
        applied.deployment
    );
}

#[tokio::test]
async fn update_with_start_preserves_a_winning_poll_and_delivers_the_new_route() {
    let (contender, winner, store) = racing_registries();
    let ns = NamespaceId::new();
    let mut current = set_current_cmd(ns, "d", Some("C"), None);
    current.allow_no_pollers = true;
    let (result, ()) = tokio::join!(contender.set_current_version(current), async {
        store.captured.notified().await;
        winner
            .register_polled_deployment(poll(ns, "C"))
            .await
            .unwrap();
        store.resume.notify_one();
    });
    let applied = result.unwrap();
    assert_eq!(store.writes.load(Ordering::Relaxed), 2);
    let record = store
        .inner
        .load_deployment(&deployment_key(ns, "d"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(record.conflict_token, applied.conflict_token);
    assert_eq!(record.routing_config.revision_number, 1);
    assert_eq!(record.queue_routing.len(), 1);
    let queue = VersionTaskQueue {
        name: "q".into(),
        task_queue_type: DeploymentTaskQueueType::Workflow,
    };
    assert!(
        record.versions[&BuildId("C".into())]
            .polled_task_queues
            .contains(&queue)
    );
    assert_eq!(
        record.queue_routing[&queue],
        delivered_route(&record.routing_config)
    );
}

#[tokio::test]
async fn stored_poller_identity_survives_reload_until_a_deployment_write() {
    let (registry, store) = registry_with_store();
    let ns = NamespaceId::new();
    let key = deployment_key(ns, "d");
    registry
        .register_polled_deployment(register_polled_cmd(
            ns,
            "d",
            "C",
            "q",
            DeploymentTaskQueueType::Workflow,
        ))
        .await
        .unwrap();
    let mut record = store.load_deployment(&key).await.unwrap().unwrap();
    assert!(record.last_modifier_identity.is_empty());
    let token = record.conflict_token;
    record.last_modifier_identity = "worker-a".into();
    store.put_deployment(record, Some(token)).await.unwrap();
    let registry = registry_for_store_at(store, OffsetDateTime::UNIX_EPOCH);
    let before = registry.describe_deployment(key.clone()).await.unwrap();
    assert_eq!(before.last_modifier_identity, "worker-a");
    let mut current = set_current_cmd(ns, "d", None, Some(before.conflict_token));
    current.identity.clear();
    let result = registry.set_current_version(current).await.unwrap();
    assert_ne!(result.conflict_token, before.conflict_token);
    assert_eq!(result.deployment.routing_config, before.routing_config);
    assert!(
        registry
            .describe_deployment(key)
            .await
            .unwrap()
            .last_modifier_identity
            .is_empty()
    );
}

#[tokio::test]
async fn update_with_start_checks_the_initial_token_after_exact_repeats() {
    let (registry, _) = registry_with_store();
    let ns = NamespaceId::new();
    let stale = Some(ConflictToken::from_generation(u64::MAX));
    let mut unset = set_ramping_cmd(ns, "d", None, 0.0, stale);
    unset.allow_no_pollers = true;
    unset.identity.clear();
    let result = registry.set_ramping_version(unset).await.unwrap();
    assert_eq!(
        result.conflict_token,
        registry
            .describe_deployment(deployment_key(ns, "d"))
            .await
            .unwrap()
            .conflict_token
    );

    let mut current = set_current_cmd(ns, "other", Some("C"), stale);
    current.allow_no_pollers = true;
    assert_eq!(
        registry.set_current_version(current).await.unwrap_err(),
        RegistryError::FailedPrecondition("conflict token mismatch".into())
    );
    let created = registry
        .describe_deployment(deployment_key(ns, "other"))
        .await
        .unwrap();
    assert!(created.versions.is_empty());
    assert!(created.last_modifier_identity.is_empty());
}

async fn managed() -> (DeploymentRegistry, NamespaceId, ConflictToken) {
    let (registry, _) = registry_with_store();
    let ns = NamespaceId::new();
    let mut current = set_current_cmd(ns, "d", Some("C"), None);
    current.allow_no_pollers = true;
    registry.set_current_version(current).await.unwrap();
    let mut ramp = set_ramping_cmd(ns, "d", Some("R"), 10.0, None);
    ramp.allow_no_pollers = true;
    let stale = registry
        .set_ramping_version(ramp)
        .await
        .unwrap()
        .conflict_token;
    registry
        .set_manager(set_manager_cmd(
            ns,
            "d",
            Some(NewManagerIdentity::SelfIdentity),
            Some(stale),
            "owner",
        ))
        .await
        .unwrap();
    (registry, ns, stale)
}

#[tokio::test]
async fn missing_versions_precede_manager_unless_creation_is_allowed() {
    let (registry, ns, stale) = managed().await;
    let key = deployment_key(ns, "d");
    let before = registry.describe_deployment(key.clone()).await.unwrap();
    let mut current = set_current_cmd(ns, "d", Some("missing"), Some(stale));
    let mut ramp = set_ramping_cmd(ns, "d", Some("missing"), 10.0, Some(stale));
    for (token, allow, expected) in [
        (
            Some(stale),
            false,
            RegistryError::FailedPrecondition("conflict token mismatch".into()),
        ),
        (
            None,
            false,
            RegistryError::NotFoundMessage(
                "build ID 'missing' not found in Worker Deployment 'd'".into(),
            ),
        ),
        (
            None,
            true,
            RegistryError::FailedPrecondition(
                "ManagerIdentity 'owner' is set and does not match user identity 'operator-a'; \
             to proceed, set your own identity as the ManagerIdentity, remove the \
             ManagerIdentity, or wait for the other client to do so"
                    .into(),
            ),
        ),
    ] {
        current.conflict_token = token;
        ramp.conflict_token = token;
        current.allow_no_pollers = allow;
        ramp.allow_no_pollers = allow;
        assert_eq!(
            registry
                .set_current_version(current.clone())
                .await
                .unwrap_err(),
            expected
        );
        assert_eq!(
            registry
                .set_ramping_version(ramp.clone())
                .await
                .unwrap_err(),
            expected
        );
    }
    assert_eq!(registry.describe_deployment(key).await.unwrap(), before);
}

#[tokio::test]
async fn ramp_to_current_follows_token_and_precedes_manager() {
    let (registry, ns, stale) = managed().await;
    for (build, name) in [(Some("C"), "d.C"), (None, "__unversioned__")] {
        if build.is_none() {
            let mut unset = set_current_cmd(ns, "d", None, None);
            unset.identity = "owner".into();
            registry.set_current_version(unset).await.unwrap();
        }
        let mut ramp = set_ramping_cmd(ns, "d", build, 20.0, Some(stale));
        assert_eq!(
            registry
                .set_ramping_version(ramp.clone())
                .await
                .unwrap_err(),
            RegistryError::FailedPrecondition("conflict token mismatch".into())
        );
        ramp.conflict_token = None;
        assert_eq!(
            registry.set_ramping_version(ramp).await.unwrap_err(),
            RegistryError::FailedPrecondition(format!(
                "requested ramping version {name} is already current"
            ))
        );
    }
}

#[tokio::test]
async fn active_version_deletion_precedes_manager_and_absence_succeeds() {
    let (registry, ns, _) = managed().await;
    for build in ["C", "R"] {
        let delete = delete_version_cmd(ns, "d", Some(build), "", true);
        assert_eq!(
            registry.delete_version(delete).await.unwrap_err(),
            RegistryError::FailedPrecondition(format!(
                "version 'd:{build}' cannot be deleted since it is current or ramping"
            ))
        );
    }
    registry
        .delete_version(delete_version_cmd(ns, "d", Some("absent"), "", true))
        .await
        .unwrap();
}

#[tokio::test]
async fn manager_repeats_succeed_and_unsets_check_token_before_manager() {
    let (registry, ns, stale) = managed().await;
    let key = deployment_key(ns, "d");
    let before = registry.describe_deployment(key.clone()).await.unwrap();
    let repeat = registry
        .set_manager(set_manager_cmd(
            ns,
            "d",
            Some(NewManagerIdentity::SelfIdentity),
            Some(stale),
            "owner",
        ))
        .await
        .unwrap();
    assert_eq!(repeat.previous_manager_identity.as_deref(), Some("owner"));
    assert_eq!(repeat.conflict_token, before.conflict_token);
    let mut current = set_current_cmd(ns, "d", None, Some(stale));
    let mut ramp = set_ramping_cmd(ns, "d", None, 0.0, Some(stale));
    for token in [Some(stale), None] {
        current.conflict_token = token;
        ramp.conflict_token = token;
        for error in [
            registry
                .set_current_version(current.clone())
                .await
                .unwrap_err(),
            registry
                .set_ramping_version(ramp.clone())
                .await
                .unwrap_err(),
        ] {
            let RegistryError::FailedPrecondition(message) = error else {
                panic!("{error:?}")
            };
            if token.is_some() {
                assert_eq!(message, "conflict token mismatch");
            } else {
                assert!(message.starts_with("ManagerIdentity 'owner'"));
            }
        }
    }
    assert_eq!(registry.describe_deployment(key).await.unwrap(), before);
}

async fn described(registry: &DeploymentRegistry, ns: NamespaceId, build: &str) -> StoredVersion {
    let version = registry
        .describe_version(describe_version_cmd(ns, "d", Some(build), "", false))
        .await
        .unwrap();
    let deployment = registry
        .describe_deployment(deployment_key(ns, "d"))
        .await
        .unwrap();
    let summary = deployment
        .versions
        .into_iter()
        .find(|v| v.build_id.0 == build)
        .unwrap();
    assert_eq!(summary.record, version.record);
    version.record
}

#[tokio::test]
async fn both_describes_keep_unaffected_routing_times_through_promotion_ramp_and_unset() {
    let clock = Arc::new(AdjustableClock(Mutex::new(OffsetDateTime::UNIX_EPOCH)));
    let registry = DeploymentRegistry::with_clock(
        Arc::new(InMemoryStore::default()),
        WorkerRegistry::default(),
        clock.clone(),
    );
    let ns = NamespaceId::new();
    for build in ["C", "R", "B"] {
        registry
            .register_polled_deployment(register_polled_cmd(
                ns,
                "d",
                build,
                "q",
                DeploymentTaskQueueType::Workflow,
            ))
            .await
            .unwrap();
    }
    let current = async |build: Option<&str>| {
        clock.advance(Duration::seconds(1));
        registry
            .set_current_version(set_current_cmd(ns, "d", build, None))
            .await
            .unwrap();
    };
    let ramp = async |build: Option<&str>, percentage| {
        clock.advance(Duration::seconds(1));
        registry
            .set_ramping_version(set_ramping_cmd(ns, "d", build, percentage, None))
            .await
            .unwrap();
    };
    current(Some("C")).await;
    let c = described(&registry, ns, "C").await;
    assert_eq!(c.current_since_time, Some(clock.now()));
    assert_eq!(c.last_current_time, c.current_since_time);
    assert_eq!(c.routing_changed_time, c.current_since_time);
    ramp(Some("R"), 10.0).await;
    let first_ramp = clock.now();
    ramp(Some("R"), 20.0).await;
    let r = described(&registry, ns, "R").await;
    assert_eq!(r.ramping_since_time, Some(first_ramp));
    assert_eq!(r.routing_changed_time, Some(clock.now()));
    assert_eq!(r.ramp_percentage, 20.0);
    assert_eq!(described(&registry, ns, "C").await, c);

    current(Some("B")).await;
    assert_eq!(described(&registry, ns, "R").await, r);
    let demoted = described(&registry, ns, "C").await;
    assert_eq!(demoted.last_deactivation_time, Some(clock.now()));
    assert_eq!(demoted.routing_changed_time, demoted.last_deactivation_time);
    assert_eq!(demoted.last_current_time, c.current_since_time);
    assert_eq!(demoted.current_since_time, None);
    current(None).await;
    assert_eq!(described(&registry, ns, "R").await, r);
    current(Some("R")).await;
    let promoted = described(&registry, ns, "R").await;
    assert_eq!(promoted.current_since_time, Some(clock.now()));
    assert_eq!(promoted.first_activation_time, Some(first_ramp));
    assert_eq!(promoted.ramping_since_time, None);
    ramp(None, 25.0).await;
    ramp(None, 0.0).await;
    assert_eq!(described(&registry, ns, "R").await, promoted);
    ramp(Some("B"), 30.0).await;
    ramp(None, 0.0).await;
    assert_eq!(described(&registry, ns, "R").await, promoted);
    let b = described(&registry, ns, "B").await;
    assert_eq!(b.routing_changed_time, Some(clock.now()));
    assert_eq!(b.ramping_since_time, None);
}

// The routing update and demotion share one deployment CAS, so even a
// reader immediately following the write sees the new routing and drainage.
// service/worker/workerdeployment/workflow.go:1082-1101,1469-1508 and
// service/worker/workerdeployment/version_workflow.go:951-965 @ v1.32.0
#[tokio::test]
async fn replacing_current_or_ramp_commits_drainage_in_the_routing_write() {
    for ramp in [false, true] {
        let ns = NamespaceId::new();
        let store = Arc::new(ReactivationStore {
            allow_writes: true,
            ..Default::default()
        });
        let registry = DeploymentRegistry::new(store.clone(), WorkerRegistry::default());
        for build in ["old", "new"] {
            registry
                .register_polled_deployment(poll(ns, build))
                .await
                .unwrap();
        }
        let set = async |build: &str| {
            if ramp {
                registry
                    .set_ramping_version(set_ramping_cmd(ns, "d", Some(build), 25.0, None))
                    .await
                    .unwrap();
            } else {
                registry
                    .set_current_version(set_current_cmd(ns, "d", Some(build), None))
                    .await
                    .unwrap();
            }
        };
        set("old").await;
        let writes = store.writes.load(Ordering::Relaxed);
        set("new").await;
        assert_eq!(store.writes.load(Ordering::Relaxed), writes + 1);
        let record = store
            .inner
            .load_deployment(&deployment_key(ns, "d"))
            .await
            .unwrap()
            .unwrap();
        let target = if ramp {
            record.routing_config.ramping_version
        } else {
            record.routing_config.current_version
        };
        assert_eq!(target.unwrap().build_id.0, "new");
        let old = &record.versions[&BuildId("old".into())];
        assert_eq!(old.status, WorkerDeploymentVersionStatus::Draining);
        assert_eq!(
            old.drainage_info.as_ref().unwrap().status,
            VersionDrainageStatus::Draining
        );
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(100))]

    // Feature: v132-worker-deployments, Property 13: public conflict tokens
    // Only a change of configuration or its modifier invalidates a client's token.
    #[test]
    fn only_configuration_changes_replace_the_public_token(
        setter in 0u8..3,
        queues in 1usize..6,
        percentage in 1u8..100,
    ) {
        tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(async {
            let (registry, store) = registry_with_store();
            let ns = NamespaceId::new();
            let key = deployment_key(ns, "d");
            let create = create_cmd(ns, "d", "request");
            let mut token = registry.create_deployment(create.clone()).await.unwrap().conflict_token;
            let set = async |identity: &str, token, percentage| {
                match setter {
                    0 => {
                        let mut cmd = set_current_cmd(ns, "d", Some("C"), Some(token));
                        cmd.identity = identity.into();
                        registry.set_current_version(cmd).await.map(|r| r.conflict_token)
                    }
                    1 => {
                        let mut cmd = set_ramping_cmd(ns, "d", Some("C"), percentage, Some(token));
                        cmd.identity = identity.into();
                        registry.set_ramping_version(cmd).await.map(|r| r.conflict_token)
                    }
                    _ => registry.set_manager(set_manager_cmd(ns, "d",
                        Some(NewManagerIdentity::ManagerIdentity("owner".into())),
                        Some(token), identity)).await.map(|r| r.conflict_token),
                }
            };
            let mut changes = vec![("operator-a", percentage), ("operator-b", percentage)];
            if setter == 1 {
                changes.push(("operator-b", percentage + 1));
            }
            for (step, (identity, percentage)) in changes.into_iter().enumerate() {
                let percentage = f32::from(percentage);
                for i in 0..queues {
                    let mut request = poll(ns, "C");
                    request.task_queue = format!("q-{step}-{i}");
                    registry.register_polled_deployment(request).await.unwrap();
                }
                let mut metadata = metadata_cmd(ns, "d", Some("C"), "");
                metadata.upsert_entries.insert("label".into(), metadata_payload(step as u8));
                registry.update_version_metadata(metadata).await.unwrap();
                prop_assert_eq!(registry.describe_deployment(key.clone()).await.unwrap().conflict_token, token);
                let old = token;
                token = set(identity, old, percentage).await.unwrap();
                prop_assert_ne!(token, old);
                let mut extra = poll(ns, "C");
                extra.task_queue = format!("after-{step}");
                registry.register_polled_deployment(extra).await.unwrap();
                let before = store.load_deployment(&key).await.unwrap().unwrap();
                prop_assert_ne!(before.conflict_token, token);
                prop_assert_eq!(set(identity, old, percentage).await, Ok(token));
                prop_assert_eq!(set("other", old, percentage).await,
                    Err(RegistryError::FailedPrecondition("conflict token mismatch".into())));
                prop_assert_eq!(registry.create_deployment(create.clone()).await.unwrap().conflict_token, token);
                prop_assert_eq!(store.load_deployment(&key).await.unwrap().unwrap(), before);
            }
            Ok(())
        })?;
    }

    // Feature: v132-worker-deployments, Property 8: registry answers without per-version processes
    // Every page lists each live name once and Describe contains exactly its surviving builds.
    #[test]
    fn list_and_describe_follow_creates_deletes_and_recreates(
        operations in prop::collection::vec((0u8..4, 0u8..3, 0u8..3), 1..24),
        page_size in 1i32..=3,
    ) {
        tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(async {
            let (registry, _) = registry_with_store();
            let ns = NamespaceId::new();
            let mut model = BTreeMap::<String, BTreeSet<String>>::new();
            for (op, deployment, version) in operations {
                let name = format!("d{deployment}");
                let build = format!("b{version}");
                match op {
                    0 => {
                        registry.create_deployment(create_cmd(ns, &name, &name)).await.unwrap();
                        model.entry(name.clone()).or_default();
                    }
                    1 if model.get(&name).is_none_or(BTreeSet::is_empty) => {
                        registry.delete_deployment(delete_cmd(ns, &name, None)).await.unwrap();
                        model.remove(&name);
                    }
                    2 => {
                        if !model.contains_key(&name) {
                            registry.create_deployment(create_cmd(ns, &name, &name)).await.unwrap();
                        }
                        registry.create_version(create_version_cmd(ns, &name, &build, &build)).await.unwrap();
                        model.entry(name.clone()).or_default().insert(build);
                    }
                    _ => {
                        registry.delete_version(delete_version_cmd(ns, &name, Some(&build), "", false)).await.unwrap();
                        if let Some(builds) = model.get_mut(&name) {
                            builds.remove(&build);
                        }
                    }
                }
                let mut names = Vec::new();
                let mut token = String::new();
                loop {
                    let page = registry.list_deployments(list_cmd(ns, page_size, token)).await.unwrap();
                    names.extend(page.deployments.into_iter().map(|d| d.name.0));
                    token = page.next_page_token;
                    if token.is_empty() { break; }
                    prop_assert!(names.len() < model.len());
                }
                prop_assert!(names.iter().eq(model.keys()));
                if let Some(builds) = model.get(&name) {
                    let view = registry.describe_deployment(deployment_key(ns, &name)).await.unwrap();
                    let actual: BTreeSet<_> = view.versions.into_iter().map(|v| v.build_id.0).collect();
                    prop_assert_eq!(&actual, builds);
                }
            }
            Ok(())
        })?;
    }
}
