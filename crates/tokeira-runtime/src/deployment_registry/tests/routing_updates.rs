//! Exercise routing validation against a managed deployment and compare
//! both Describe views across changes at distinct clock times.

use super::*;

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
