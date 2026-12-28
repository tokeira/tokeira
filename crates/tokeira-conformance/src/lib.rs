//! Conformance-only dynamic-config override registry.
//!
//! This crate lets the Temporal functional test corpus deliver its
//! `OverrideDynamicConfig(setting, value)` calls to an out-of-process `tokeirad`
//! (spec `.kiro/specs/conformance-config-override/`). It holds a process-global
//! store of `setting-key -> typed value` overrides that consult sites in the
//! runtime / edge / projection planes read **live** at request time.
//!
//! # Where it sits
//!
//! Runtime/edge/projection plane, never the kernel. A pure deterministic engine
//! must not read a runtime-mutable global — that would make history replay
//! non-deterministic — so the kernel's tunables stay compile-time `const`s and
//! this registry is off-limits to it (enforced by a dependency-graph test:
//! `tokeira-kernel` must never depend on this crate). The overridable set is
//! therefore exactly the values consulted live at request time.
//!
//! # Production isolation
//!
//! Consumer crates depend on this crate **only** under their own `conformance`
//! Cargo feature (an optional dependency). A production `tokeirad` — built
//! without that feature — never links this crate, so the process-global registry
//! does not exist in production. The mutable global is a sanctioned,
//! feature-gated exception to the engine's config-as-constant posture, confined
//! to conformance builds.
//!
//! # Honesty boundary
//!
//! [`KEY_CLASSIFICATION`] is the single source of truth for what is honourable.
//! An override takes effect only when its key's [`Disposition`] is
//! [`Disposition::Wired`], which is set only in the same change that adds a real
//! consult-site accessor for that key. Unknown keys, kernel-excluded keys, and
//! keys tokeira does not enforce are rejected — never silently honoured, never
//! fabricated — so a test can never turn green on an override tokeira does not
//! actually apply.

use std::{
    collections::HashMap,
    sync::{
        LazyLock, RwLock,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use thiserror::Error;

/// A typed override value, covering the Temporal dynamic-config value kinds the
/// corpus sets. Its kind must match the target key's declared [`ValueType`]
/// (enforced by [`ConformanceOverrides::set`]).
#[derive(Clone, Debug, PartialEq)]
pub enum OverrideValue {
    /// An integer setting (e.g. a count or threshold).
    Int(i64),
    /// A floating-point setting (e.g. a rate).
    Double(f64),
    /// A boolean feature toggle.
    Bool(bool),
    /// A string setting.
    Text(String),
    /// A duration setting (e.g. a timeout or interval).
    Duration(Duration),
    /// A structured setting serialized as JSON; the wired consumer owns its schema.
    Json(String),
}

impl OverrideValue {
    /// The value's kind, used to type-check a `set` against the key's declared type.
    pub(crate) fn value_type(&self) -> ValueType {
        match self {
            Self::Int(_) => ValueType::Int,
            Self::Double(_) => ValueType::Double,
            Self::Bool(_) => ValueType::Bool,
            Self::Text(_) => ValueType::Text,
            Self::Duration(_) => ValueType::Duration,
            Self::Json(_) => ValueType::Json,
        }
    }
}

/// The declared kind of a dynamic-config key's value.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ValueType {
    /// Integer-valued setting.
    Int,
    /// Floating-point-valued setting.
    Double,
    /// Boolean-valued setting.
    Bool,
    /// String-valued setting.
    Text,
    /// Duration-valued setting.
    Duration,
    /// A duration or a JSON list of task-queue constraints and durations.
    /// Shared test clusters wrap the scalar with the test namespace
    /// (`tests/testcore/test_env.go:529-553,614-623 @ v1.32.0`).
    TaskQueueDuration,
    /// Structured setting transported as JSON text.
    Json,
}

/// Whether — and why — a key may be overridden.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Disposition {
    /// A real consult-site accessor reads this key live; overrides are honoured.
    Wired,
    /// Consulted inside the pure kernel as a compile-time constant; never
    /// overridable, because overriding it would break replay determinism.
    KernelExcluded,
    /// tokeira has no consult site for this key (e.g. a size limit it does not
    /// enforce); an override cannot bite, so it is rejected rather than faked.
    NotEnforced,
}

/// Classification of one known dynamic-config key: its declared value type and
/// its override disposition.
///
/// `key` is the Temporal setting key (e.g.
/// `"history.MaxBufferedQueryCount"`), matched verbatim against the corpus's
/// `setting.Key()`.
#[derive(Clone, Copy, Debug)]
pub struct KeySpec {
    /// The Temporal setting key string.
    pub key: &'static str,
    /// The value kind this key carries.
    pub value_type: ValueType,
    /// Whether this key may be overridden (and if not, why).
    pub disposition: Disposition,
}

/// The single source of truth for what is honourable.
///
/// Only [`Disposition::Wired`] keys are honoured; a key becomes `Wired` in the
/// same change that adds its consult-site accessor. Wirable-but-not-yet-wired
/// keys are deliberately absent (an unknown key is rejected), so this table's
/// `Wired` set always equals the set of keys a real accessor reads — which is
/// exactly the honesty boundary the spec requires.
pub static KEY_CLASSIFICATION: &[KeySpec] = &[
    KeySpec {
        key: "history.workflowTaskHeartbeatTimeout",
        value_type: ValueType::Duration,
        disposition: Disposition::Wired,
    },
    KeySpec {
        key: "system.enableActivityEagerExecution",
        value_type: ValueType::Bool,
        disposition: Disposition::Wired,
    },
    // The HTTP gateway consults the global Host allow-list before body decode
    // on every annotated request (`allowedHostsMiddleware`,
    // service/frontend/http_api_server.go @ v1.32.0).
    KeySpec {
        key: "frontend.httpAllowedHosts",
        value_type: ValueType::Json,
        disposition: Disposition::Wired,
    },
    // The Nexus HTTP authorization adapter consults this gate live before it
    // surfaces an authorizer failure. Denials are never exposed by the gate.
    KeySpec {
        key: "frontend.exposeAuthorizerErrors",
        value_type: ValueType::Bool,
        disposition: Disposition::Wired,
    },
    // Task-token namespace mismatch validation is a frontend admission rule
    // read after authorization, matching the v1.32.0 interceptor gate.
    KeySpec {
        key: "frontend.enableTokenNamespaceEnforcement",
        value_type: ValueType::Bool,
        disposition: Disposition::Wired,
    },
    // Temporal scopes this gate per namespace. Tokeira's harness registry is
    // intentionally process-global, so the override collapses that scope while
    // the static production setting remains `[policy.authorization].principal_attribution`.
    KeySpec {
        key: "frontend.enablePrincipalPropagation",
        value_type: ValueType::Bool,
        disposition: Disposition::Wired,
    },
    // Cross-namespace workflow commands are re-authorized at the edge before
    // their workflow-task completion reaches the authoritative runtime.
    KeySpec {
        key: "system.enableCrossNamespaceCommands",
        value_type: ValueType::Bool,
        disposition: Disposition::Wired,
    },
    // Workflow-task admission consults this namespace policy before invoking
    // the pure notification transition. v1.32.0 defaults it true
    // (`common/dynamicconfig/constants.go:1020-1024 @ v1.32.0`).
    KeySpec {
        key: "system.enableSendTargetVersionChanged",
        value_type: ValueType::Bool,
        disposition: Disposition::Wired,
    },
    // Workflow-rule CRUD and evaluation are namespace frontend policy. The
    // v1.32.0 corpus enables the otherwise-false gate in suite setup
    // (`service/frontend/workflow_handler.go:7259-7362 @ v1.32.0`).
    KeySpec {
        key: "frontend.workflowRulesAPIsEnabled",
        value_type: ValueType::Bool,
        disposition: Disposition::Wired,
    },
    // Standalone-activity admission is a namespace-scoped frontend policy read
    // live on every activity RPC (`Config.Enabled(namespace)` in
    // `chasm/lib/activity/frontend.go @ v1.32.0`). The conformance corpus turns
    // it on in suite setup while the production default remains false.
    KeySpec {
        key: "activity.enableStandalone",
        value_type: ValueType::Bool,
        disposition: Disposition::Wired,
    },
    // The fork supplies one constrained scalar per test. Keep these reads
    // live so cleanup restores the production defaults for the next call.
    KeySpec {
        key: "chasm.maxLinksPerComponent",
        value_type: ValueType::Int,
        disposition: Disposition::Wired,
    },
    KeySpec {
        key: "metrics.breakdownByTaskQueue",
        value_type: ValueType::Bool,
        disposition: Disposition::Wired,
    },
    // Standalone Describe/Poll read both values at long-poll admission. The
    // corpus overrides them per sub-test to keep deadline assertions fast.
    KeySpec {
        key: "activity.longPollTimeout",
        value_type: ValueType::Duration,
        disposition: Disposition::Wired,
    },
    KeySpec {
        key: "activity.longPollBuffer",
        value_type: ValueType::Duration,
        disposition: Disposition::Wired,
    },
    // ListActivityExecutions caps each request at this namespace policy
    // (`chasm/lib/activity/config.go @ v1.32.0`).
    KeySpec {
        key: "frontend.visibilityMaxPageSize",
        value_type: ValueType::Int,
        disposition: Disposition::Wired,
    },
    // Proving consumer (Tier 3.22): the reported-problems threshold, consulted
    // live where `TemporalReportedProblems` is derived on Describe / at the
    // WFT-failure check. Wired here because this change adds that accessor.
    KeySpec {
        key: "system.numConsecutiveWorkflowTaskProblemsToTriggerSearchAttribute",
        value_type: ValueType::Int,
        disposition: Disposition::Wired,
    },
    // WFT completion admission resolves these namespace-scoped policy values
    // in the runtime immediately before invoking the pure kernel. v1.32.0
    // defaults every limit to 2000; non-positive values disable that limit
    // (`common/dynamicconfig/constants.go` and
    // `respondworkflowtaskcompleted/workflow_size_checker.go @ v1.32.0`).
    KeySpec {
        key: "limit.numPendingChildExecutions.error",
        value_type: ValueType::Int,
        disposition: Disposition::Wired,
    },
    KeySpec {
        key: "limit.numPendingActivities.error",
        value_type: ValueType::Int,
        disposition: Disposition::Wired,
    },
    KeySpec {
        key: "limit.numPendingSignals.error",
        value_type: ValueType::Int,
        disposition: Disposition::Wired,
    },
    KeySpec {
        key: "limit.numPendingCancelRequests.error",
        value_type: ValueType::Int,
        disposition: Disposition::Wired,
    },
    // The pending Nexus operation limit, resolved with the limits above for a
    // workflow task's commands (`workflow-task-command-limits`). v1.32.0
    // defaults it to 30 and has no disabled value
    // (`components/nexusoperations/config.go:36-43 @ v1.32.0`).
    KeySpec {
        key: "component.nexusoperations.limit.operation.concurrency",
        value_type: ValueType::Int,
        disposition: Disposition::Wired,
    },
    // Schedule starts are paced at a live runtime consult site. v1.32.0 owns
    // this as a namespace-scoped scheduler-worker rate
    // (`service/worker/scheduler/fx.go:128-145 @ v1.32.0`).
    KeySpec {
        key: "worker.schedulerNamespaceStartWorkflowRPS",
        value_type: ValueType::Double,
        disposition: Disposition::Wired,
    },
    // The scheduler reads this global integer before searching, including
    // specs compiled before an override (service/worker/scheduler/spec.go:304-311 @ v1.32.0).
    KeySpec {
        key: "scheduler.specMaxIterations",
        value_type: ValueType::Int,
        disposition: Disposition::Wired,
    },
    // Shutdown poll cancellation is a matching/runtime liveness policy. The
    // v1.32.0 default is false; the task-queue corpus enables it per test.
    KeySpec {
        key: "frontend.enableCancelWorkerPollsOnShutdown",
        value_type: ValueType::Bool,
        disposition: Disposition::Wired,
    },
    KeySpec {
        key: "matching.maxFairnessKeyWeightOverrides",
        value_type: ValueType::Int,
        disposition: Disposition::Wired,
    },
    // These three switches are read live by the runtime delivery-mode provider.
    // Production remains pinned to v1.32.0's defaults; only conformance builds
    // link this registry.
    KeySpec {
        key: "matching.useNewMatcher",
        value_type: ValueType::Bool,
        disposition: Disposition::Wired,
    },
    KeySpec {
        key: "matching.enableFairness",
        value_type: ValueType::Bool,
        disposition: Disposition::Wired,
    },
    KeySpec {
        key: "matching.autoEnableV2",
        value_type: ValueType::Bool,
        disposition: Disposition::Wired,
    },
    KeySpec {
        key: "matching.longPollExpirationInterval",
        value_type: ValueType::TaskQueueDuration,
        disposition: Disposition::Wired,
    },
    // The versioning suite needs room for many deployments in one namespace.
    // Deployment tests also vary version and task queue limits, shorten poller
    // history and speed up drainage checks. These overrides let the registry
    // exercise admission, eviction and drainage with production defaults intact.
    // tests/versioning_3_test.go:75-77,4538-4542 and
    // tests/worker_deployment_test.go:53-55,286-290,1785-1786 @ v1.32.0
    KeySpec {
        key: "matching.maxDeployments",
        value_type: ValueType::Int,
        disposition: Disposition::Wired,
    },
    KeySpec {
        key: "matching.maxVersionsInDeployment",
        value_type: ValueType::Int,
        disposition: Disposition::Wired,
    },
    KeySpec {
        key: "matching.maxVersionsInTaskQueue",
        value_type: ValueType::Int,
        disposition: Disposition::Wired,
    },
    KeySpec {
        key: "matching.maxTaskQueuesInDeploymentVersion",
        value_type: ValueType::Int,
        disposition: Disposition::Wired,
    },
    KeySpec {
        key: "matching.PollerHistoryTTL",
        value_type: ValueType::Duration,
        disposition: Disposition::Wired,
    },
    KeySpec {
        key: "matching.wv.VersionDrainageStatusVisibilityGracePeriod",
        value_type: ValueType::Duration,
        disposition: Disposition::Wired,
    },
    KeySpec {
        key: "matching.wv.VersionDrainageStatusRefreshInterval",
        value_type: ValueType::Duration,
        disposition: Disposition::Wired,
    },
    // Both membership answers expire. The separate reactivation switch controls
    // the post-commit move to draining (common/dynamicconfig/constants.go:3260-3266 @ v1.32.0).
    KeySpec {
        key: "history.versionMembershipCacheTTL",
        value_type: ValueType::Duration,
        disposition: Disposition::Wired,
    },
    KeySpec {
        key: "history.enableVersionReactivationSignals",
        value_type: ValueType::Bool,
        disposition: Disposition::Wired,
    },
    // The frontend and history share the execution cap. The HSM workflow
    // limit does not govern start admission (service/frontend/fx.go:906-912
    // and service/history/configs/config.go:511-512 @ v1.32.0).
    KeySpec {
        key: "frontend.callbackURLMaxLength",
        value_type: ValueType::Int,
        disposition: Disposition::Wired,
    },
    KeySpec {
        key: "frontend.callbackHeaderMaxLength",
        value_type: ValueType::Int,
        disposition: Disposition::Wired,
    },
    KeySpec {
        key: "history.enableSignalWithStartFromWorkflow",
        value_type: ValueType::Bool,
        disposition: Disposition::Wired,
    },
    KeySpec {
        key: "component.nexusoperations.callback.endpoint.template",
        value_type: ValueType::Text,
        disposition: Disposition::Wired,
    },
    KeySpec {
        key: "nexusoperation.callback.endpoint.template",
        value_type: ValueType::Text,
        disposition: Disposition::Wired,
    },
    KeySpec {
        key: "callback.maxPerExecution",
        value_type: ValueType::Int,
        disposition: Disposition::Wired,
    },
    // Temporal models callback address policy as a namespace-scoped typed
    // setting. The conformance bridge transports the ordered rules as JSON;
    // tokeira-edge owns its schema and wildcard semantics.
    KeySpec {
        key: "callback.allowedAddresses",
        value_type: ValueType::Json,
        disposition: Disposition::Wired,
    },
    // Kernel-consulted constants — never overridable. A runtime-mutable read
    // inside the pure kernel would make the same history replay differently
    // (`CONTINUE_AS_NEW_MIN_INTERVAL` @ tokeira-kernel; the buffered event
    // limits in `tokeira_kernel::limits`, `run-growth-limits`; the signal limit,
    // `signal-update-limits`, which no corpus test overrides).
    KeySpec {
        key: "history.workflowIdReuseMinimalInterval",
        value_type: ValueType::Duration,
        disposition: Disposition::KernelExcluded,
    },
    KeySpec {
        key: "history.maximumBufferedEventsBatch",
        value_type: ValueType::Int,
        disposition: Disposition::KernelExcluded,
    },
    KeySpec {
        key: "history.maximumBufferedEventsSizeInBytes",
        value_type: ValueType::Int,
        disposition: Disposition::KernelExcluded,
    },
    KeySpec {
        key: "history.maximumSignalsPerExecution",
        value_type: ValueType::Int,
        disposition: Disposition::KernelExcluded,
    },
    // Payload limits checked when a request arrives (`payload-admission-limits`),
    // read through the edge's `grpc/payload_limits.rs` accessors, and on a
    // workflow task's commands (`workflow-task-command-limits`), resolved by the
    // runtime for the kernel. Production builds compile v1.32.0's values; only
    // this harness overrides them, so its tests that shrink a limit can run.
    KeySpec {
        key: "limit.blobSize.error",
        value_type: ValueType::Int,
        disposition: Disposition::Wired,
    },
    KeySpec {
        key: "limit.blobSize.warn",
        value_type: ValueType::Int,
        disposition: Disposition::Wired,
    },
    KeySpec {
        key: "limit.memoSize.error",
        value_type: ValueType::Int,
        disposition: Disposition::Wired,
    },
    KeySpec {
        key: "limit.memoSize.warn",
        value_type: ValueType::Int,
        disposition: Disposition::Wired,
    },
    KeySpec {
        key: "frontend.searchAttributesNumberOfKeysLimit",
        value_type: ValueType::Int,
        disposition: Disposition::Wired,
    },
    KeySpec {
        key: "frontend.searchAttributesSizeOfValueLimit",
        value_type: ValueType::Int,
        disposition: Disposition::Wired,
    },
    KeySpec {
        key: "frontend.searchAttributesTotalSizeLimit",
        value_type: ValueType::Int,
        disposition: Disposition::Wired,
    },
    // A run's growth limits (`run-growth-limits`), resolved by the runtime for
    // each commit it makes, and the stored activity failure limit. Production
    // builds compile v1.32.0's values; only this harness overrides them. The
    // warn values are consulted too, for the logs above them.
    KeySpec {
        key: "limit.historySize.error",
        value_type: ValueType::Int,
        disposition: Disposition::Wired,
    },
    KeySpec {
        key: "limit.historySize.warn",
        value_type: ValueType::Int,
        disposition: Disposition::Wired,
    },
    KeySpec {
        key: "limit.historyCount.error",
        value_type: ValueType::Int,
        disposition: Disposition::Wired,
    },
    KeySpec {
        key: "limit.historyCount.warn",
        value_type: ValueType::Int,
        disposition: Disposition::Wired,
    },
    KeySpec {
        key: "limit.mutableStateSize.error",
        value_type: ValueType::Int,
        disposition: Disposition::Wired,
    },
    KeySpec {
        key: "limit.mutableStateSize.warn",
        value_type: ValueType::Int,
        disposition: Disposition::Wired,
    },
    KeySpec {
        key: "system.transactionSizeLimit",
        value_type: ValueType::Int,
        disposition: Disposition::Wired,
    },
    KeySpec {
        key: "limit.mutableStateActivityFailureSize.error",
        value_type: ValueType::Int,
        disposition: Disposition::Wired,
    },
    // Continue-as-new advice thresholds. Pinned v1.32.0 constants in the
    // runtime, consulted once per workflow-task start through
    // `tokeira_runtime::continue_as_new_advice_policy` (continue-as-new-advice,
    // Requirement 3.3).
    KeySpec {
        key: "limit.historySize.suggestContinueAsNew",
        value_type: ValueType::Int,
        disposition: Disposition::Wired,
    },
    KeySpec {
        key: "limit.historyCount.suggestContinueAsNew",
        value_type: ValueType::Int,
        disposition: Disposition::Wired,
    },
    // The total update limit sets the advice's update threshold with its ratio,
    // and is itself enforced, with the in-flight update limit, when an update is
    // admitted (`tokeira_runtime::update::update_limits`, `signal-update-limits`).
    KeySpec {
        key: "history.maxTotalUpdates",
        value_type: ValueType::Int,
        disposition: Disposition::Wired,
    },
    // Recording is part of the signal's fenced runtime transition. The stock
    // default remains false (common/dynamicconfig/constants.go:3224-3231 @ v1.32.0).
    KeySpec {
        key: "history.enableCHASMSignalBacklinks",
        value_type: ValueType::Bool,
        disposition: Disposition::Wired,
    },
    // Pause admission reads this namespace gate on every pause call, before any
    // request validation; the stock default is false and unpause is ungated
    // (service/frontend/workflow_handler.go:7547-7603 @ v1.32.0).
    KeySpec {
        key: "frontend.WorkflowPauseEnabled",
        value_type: ValueType::Bool,
        disposition: Disposition::Wired,
    },
    KeySpec {
        key: "history.maxTotalUpdates.suggestContinueAsNewThreshold",
        value_type: ValueType::Double,
        disposition: Disposition::Wired,
    },
    KeySpec {
        key: "history.maxInFlightUpdates",
        value_type: ValueType::Int,
        disposition: Disposition::Wired,
    },
];

/// Look up a key's classification, if the key is known.
///
/// Matching is ASCII-case-insensitive. Temporal dynamic-config keys are
/// case-insensitive and the fork delivers `setting.Key()` lowercased
/// (`common/dynamicconfig/key.go` `Key.String()` @ v1.32.0), while this table
/// spells the keys in the canonical mixed case of `constants.go`. Both spellings
/// therefore resolve to the same [`KeySpec`], whose `key` is the canonical
/// storage identity every consult site reads back under.
pub(crate) fn classification(key: &str) -> Option<&'static KeySpec> {
    KEY_CLASSIFICATION
        .iter()
        .find(|spec| spec.key.eq_ignore_ascii_case(key))
}

/// Why a `set` was rejected. The `Display` text is surfaced verbatim by the
/// conformance control service as the Connect error message, and the fork bridge
/// treats any rejection as a signal to fall back to the skip registry.
#[derive(Clone, Debug, PartialEq, Eq, Error)]
pub enum OverrideError {
    /// The key is absent from [`KEY_CLASSIFICATION`].
    #[error("unsupported override key: {0}")]
    UnknownKey(String),
    /// The key is consulted in the pure kernel and is not overridable.
    #[error("kernel-consulted constant is not overridable: {0}")]
    KernelExcluded(String),
    /// tokeira has no consult site for the key, so an override cannot take effect.
    #[error("tokeira does not enforce {0}")]
    NotEnforced(String),
    /// The value's kind does not match the key's declared [`ValueType`].
    #[error("value type mismatch for {key}: expected {expected:?}, got {got:?}")]
    TypeMismatch {
        /// The key whose declared type was violated.
        key: String,
        /// The type the key declares.
        expected: ValueType,
        /// The type the caller supplied.
        got: ValueType,
    },
    /// The key was empty.
    #[error("override key must not be empty")]
    MissingKey,
}

/// Process-global store of active overrides.
///
/// Reads happen on the request path (via the typed getters); writes happen only
/// from the conformance control service. Reads observe the current state with no
/// caching, so a mid-run override change — as Tier 3.22's `DynamicConfigChanges`
/// leaf requires — takes effect on the next consult.
#[derive(Debug, Default)]
pub struct ConformanceOverrides {
    inner: RwLock<HashMap<&'static str, OverrideValue>>,
    scope_generation: AtomicU64,
}

impl ConformanceOverrides {
    /// Honour an override, or reject it.
    ///
    /// This is the honesty gate: an override is stored only for a
    /// [`Disposition::Wired`] key whose declared [`ValueType`] matches the
    /// value's kind. An unknown key, a kernel-excluded or not-enforced key, an
    /// empty key, or a type mismatch is rejected and **records nothing**.
    pub fn set(&self, key: &str, value: OverrideValue) -> Result<(), OverrideError> {
        if key.is_empty() {
            return Err(OverrideError::MissingKey);
        }
        let spec = classification(key).ok_or_else(|| OverrideError::UnknownKey(key.to_string()))?;
        match spec.disposition {
            Disposition::KernelExcluded => {
                return Err(OverrideError::KernelExcluded(key.to_string()));
            }
            Disposition::NotEnforced => {
                return Err(OverrideError::NotEnforced(key.to_string()));
            }
            Disposition::Wired => {}
        }
        let got = value.value_type();
        let matches_type = match spec.value_type {
            ValueType::TaskQueueDuration => matches!(got, ValueType::Duration | ValueType::Json),
            expected => got == expected,
        };
        if !matches_type {
            return Err(OverrideError::TypeMismatch {
                key: key.to_string(),
                expected: spec.value_type,
                got,
            });
        }
        // Key by the interned `&'static str` from the classification so getters
        // (which take `&str`) resolve against a stable key identity.
        self.inner
            .write()
            .expect("conformance overrides poisoned")
            .insert(spec.key, value);
        Ok(())
    }

    /// Drop the override for `key`, if any; subsequent consults observe the default.
    pub fn clear(&self, key: &str) {
        if let Some(spec) = classification(key) {
            self.inner
                .write()
                .expect("conformance overrides poisoned")
                .remove(spec.key);
        }
    }

    /// Drop every override — used for per-test isolation on teardown.
    pub fn reset(&self) {
        self.inner
            .write()
            .expect("conformance overrides poisoned")
            .clear();
        // Reset is the harness's test-scope boundary. Delivery policy keeps
        // process-local auto-enable state, so publish this boundary separately
        // from the live key map and let that disposable state reset lazily.
        self.scope_generation.fetch_add(1, Ordering::Release);
    }

    /// Monotonic conformance test-scope generation.
    ///
    /// Consumers use this only to discard process-local policy state. It is
    /// deliberately not a production configuration surface.
    #[must_use]
    pub fn scope_generation(&self) -> u64 {
        self.scope_generation.load(Ordering::Acquire)
    }

    fn get(&self, key: &str) -> Option<OverrideValue> {
        // Resolve through the (case-insensitive) classification so a consult
        // site's key spelling matches the canonical `spec.key` the override was
        // stored under, regardless of case.
        let spec = classification(key)?;
        self.inner
            .read()
            .expect("conformance overrides poisoned")
            .get(spec.key)
            .cloned()
    }

    /// Live integer override for `key`, if one is set to an integer.
    pub fn get_i64(&self, key: &str) -> Option<i64> {
        match self.get(key)? {
            OverrideValue::Int(v) => Some(v),
            _ => None,
        }
    }

    /// Live floating-point override for `key`, if one is set to a double.
    pub fn get_f64(&self, key: &str) -> Option<f64> {
        match self.get(key)? {
            OverrideValue::Double(v) => Some(v),
            _ => None,
        }
    }

    /// Live boolean override for `key`, if one is set to a bool.
    pub fn get_bool(&self, key: &str) -> Option<bool> {
        match self.get(key)? {
            OverrideValue::Bool(v) => Some(v),
            _ => None,
        }
    }

    /// Live string override for `key`, if one is set to a string.
    pub fn get_str(&self, key: &str) -> Option<String> {
        match self.get(key)? {
            OverrideValue::Text(v) => Some(v),
            _ => None,
        }
    }

    /// Live duration override for `key`, if one is set to a duration.
    pub fn get_duration(&self, key: &str) -> Option<Duration> {
        match self.get(key)? {
            OverrideValue::Duration(v) => Some(v),
            _ => None,
        }
    }

    /// Live structured JSON override for `key`, if one is set to JSON text.
    pub fn get_json(&self, key: &str) -> Option<String> {
        match self.get(key)? {
            OverrideValue::Json(v) => Some(v),
            _ => None,
        }
    }
}

/// The process-global override registry.
///
/// Present only in a `conformance`-feature build (consumer crates gate their
/// dependency on this crate behind that feature), so a production `tokeirad`
/// never instantiates it.
pub fn overrides() -> &'static ConformanceOverrides {
    static OVERRIDES: LazyLock<ConformanceOverrides> = LazyLock::new(ConformanceOverrides::default);
    &OVERRIDES
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;

    const REPORTED_PROBLEMS_KEY: &str =
        "system.numConsecutiveWorkflowTaskProblemsToTriggerSearchAttribute";
    const CALLBACK_ALLOWED_ADDRESSES_KEY: &str = "callback.allowedAddresses";
    const STANDALONE_ACTIVITIES_KEY: &str = "activity.enableStandalone";
    const AUTH_BOOL_KEYS: &[&str] = &[
        "frontend.enablePrincipalPropagation",
        "frontend.exposeAuthorizerErrors",
        "frontend.enableTokenNamespaceEnforcement",
        "system.enableCrossNamespaceCommands",
    ];
    const WORKER_DEPLOYMENT_KEYS: &[(&str, ValueType)] = &[
        ("matching.maxDeployments", ValueType::Int),
        ("matching.maxVersionsInDeployment", ValueType::Int),
        ("matching.maxVersionsInTaskQueue", ValueType::Int),
        ("matching.maxTaskQueuesInDeploymentVersion", ValueType::Int),
        ("matching.PollerHistoryTTL", ValueType::Duration),
        (
            "matching.wv.VersionDrainageStatusVisibilityGracePeriod",
            ValueType::Duration,
        ),
        (
            "matching.wv.VersionDrainageStatusRefreshInterval",
            ValueType::Duration,
        ),
        ("history.versionMembershipCacheTTL", ValueType::Duration),
        ("history.enableVersionReactivationSignals", ValueType::Bool),
    ];
    const PENDING_COMMAND_LIMIT_KEYS: &[&str] = &[
        "limit.numPendingChildExecutions.error",
        "limit.numPendingActivities.error",
        "limit.numPendingSignals.error",
        "limit.numPendingCancelRequests.error",
    ];

    /// The classification table is internally consistent: keys are unique, and
    /// the reported-problems threshold — the proving wired consumer — is present
    /// as a `Wired` `Int`.
    #[test]
    fn classification_table_is_consistent() {
        let mut seen = std::collections::HashSet::new();
        for spec in KEY_CLASSIFICATION {
            assert!(
                seen.insert(spec.key),
                "duplicate key in classification: {}",
                spec.key
            );
        }
        for (key, value_type) in [
            ("callback.allowedAddresses", ValueType::Json),
            ("history.enableSignalWithStartFromWorkflow", ValueType::Bool),
            (
                "component.nexusoperations.callback.endpoint.template",
                ValueType::Text,
            ),
            ("nexusoperation.callback.endpoint.template", ValueType::Text),
            ("callback.maxPerExecution", ValueType::Int),
        ] {
            let spec = classification(key).expect("callback override classified");
            assert_eq!(spec.disposition, Disposition::Wired);
            assert_eq!(spec.value_type, value_type);
        }
        assert!(classification("component.callbacks.allowedAddresses").is_none());
        assert!(classification("system.maxCallbacksPerWorkflow").is_none());
        let reported = classification(REPORTED_PROBLEMS_KEY).expect("reported-problems classified");
        assert_eq!(reported.disposition, Disposition::Wired);
        assert_eq!(reported.value_type, ValueType::Int);
        let standalone =
            classification(STANDALONE_ACTIVITIES_KEY).expect("standalone activities classified");
        assert_eq!(standalone.disposition, Disposition::Wired);
        assert_eq!(standalone.value_type, ValueType::Bool);
        for key in AUTH_BOOL_KEYS {
            let auth = classification(key).expect("authorization key classified");
            assert_eq!(auth.disposition, Disposition::Wired);
            assert_eq!(auth.value_type, ValueType::Bool);
        }
        for (key, value_type) in WORKER_DEPLOYMENT_KEYS {
            let deployment = classification(key).expect("worker deployment key classified");
            assert_eq!(deployment.disposition, Disposition::Wired);
            assert_eq!(deployment.value_type, *value_type);
        }
    }

    /// A fresh registry: set on a wired key is observed live; clear reverts to
    /// the default (None); reset drops everything.
    #[test]
    fn lifecycle_set_clear_reset() {
        let overrides = ConformanceOverrides::default();
        assert_eq!(overrides.scope_generation(), 0);
        assert_eq!(overrides.get_i64(REPORTED_PROBLEMS_KEY), None);

        overrides
            .set(REPORTED_PROBLEMS_KEY, OverrideValue::Int(2))
            .expect("wired set");
        assert_eq!(overrides.get_i64(REPORTED_PROBLEMS_KEY), Some(2));

        overrides
            .set(REPORTED_PROBLEMS_KEY, OverrideValue::Int(0))
            .expect("re-set");
        assert_eq!(overrides.get_i64(REPORTED_PROBLEMS_KEY), Some(0));

        overrides.clear(REPORTED_PROBLEMS_KEY);
        assert_eq!(overrides.scope_generation(), 0);
        assert_eq!(overrides.get_i64(REPORTED_PROBLEMS_KEY), None);

        overrides
            .set(REPORTED_PROBLEMS_KEY, OverrideValue::Int(2))
            .expect("wired set");
        overrides.reset();
        assert_eq!(overrides.scope_generation(), 1);
        assert_eq!(overrides.get_i64(REPORTED_PROBLEMS_KEY), None);
    }

    #[test]
    fn standalone_limits_and_metrics_use_the_fork_scalar_types() {
        let overrides = ConformanceOverrides::default();
        overrides
            .set("chasm.maxlinkspercomponent", OverrideValue::Int(2))
            .unwrap();
        overrides
            .set("metrics.breakdownbytaskqueue", OverrideValue::Bool(false))
            .unwrap();
        assert_eq!(overrides.get_i64("chasm.maxLinksPerComponent"), Some(2));
        assert_eq!(
            overrides.get_bool("metrics.breakdownByTaskQueue"),
            Some(false)
        );
        overrides.reset();
        assert_eq!(overrides.get_i64("chasm.maxLinksPerComponent"), None);
        assert_eq!(overrides.get_bool("metrics.breakdownByTaskQueue"), None);
    }

    #[test]
    fn authorization_bool_keys_follow_registry_lifecycle() {
        // Feature: authorization-foundation, Property 7: all four live auth
        // gates share the same typed set/clear/reset semantics (Requirement 9).
        let overrides = ConformanceOverrides::default();
        for key in AUTH_BOOL_KEYS {
            assert_eq!(overrides.get_bool(key), None);
            overrides
                .set(key, OverrideValue::Bool(true))
                .expect("auth key is wired");
            assert_eq!(overrides.get_bool(key), Some(true));
            overrides.clear(key);
            assert_eq!(overrides.get_bool(key), None);
        }
        for key in AUTH_BOOL_KEYS {
            overrides
                .set(key, OverrideValue::Bool(false))
                .expect("auth key is wired");
        }
        overrides.reset();
        for key in AUTH_BOOL_KEYS {
            assert_eq!(overrides.get_bool(key), None);
        }
    }

    #[test]
    fn task_poll_duration_accepts_scalar_and_constrained_values() {
        let registry = ConformanceOverrides::default();
        let key = "matching.longPollExpirationInterval";
        let timeout = Duration::from_secs(10);
        registry
            .set(
                "matching.longpollexpirationinterval",
                OverrideValue::Duration(timeout),
            )
            .unwrap();
        assert_eq!(registry.get_duration(key), Some(timeout));
        assert!(matches!(
            registry.set(key, OverrideValue::Int(10)),
            Err(OverrideError::TypeMismatch { .. })
        ));
        assert_eq!(registry.get_duration(key), Some(timeout));
        let scoped = r#"[{"Constraints":{"Namespace":"ns"},"Value":10000000000}]"#;
        registry
            .set(key, OverrideValue::Json(scoped.into()))
            .unwrap();
        assert_eq!(registry.get_duration(key), None);
        assert_eq!(registry.get_json(key).as_deref(), Some(scoped));
        registry.clear(key);
        assert_eq!(registry.get_json(key), None);
    }

    #[test]
    fn workflow_task_heartbeat_override_is_duration_and_scope_reset_drops_it() {
        let registry = ConformanceOverrides::default();
        let key = "history.workflowTaskHeartbeatTimeout";
        let timeout = Duration::from_secs(5);
        assert!(registry.set(key, OverrideValue::Duration(timeout)).is_ok());
        assert_eq!(registry.get_duration(key), Some(timeout));
        registry.reset();
        assert_eq!(registry.get_duration(key), None);
        assert!(registry.set(key, OverrideValue::Bool(true)).is_err());
    }

    #[test]
    fn eager_activity_override_is_boolean_and_scope_reset_drops_it() {
        let registry = ConformanceOverrides::default();
        let key = "system.enableActivityEagerExecution";
        assert!(registry.set(key, OverrideValue::Bool(true)).is_ok());
        assert_eq!(registry.get_bool(key), Some(true));
        let before = registry.scope_generation();
        registry.reset();
        assert!(registry.scope_generation() > before);
        assert_eq!(registry.get_bool(key), None);
        assert!(registry.set(key, OverrideValue::Int(1)).is_err());
    }

    /// Keys are matched case-insensitively. The fork bridge delivers
    /// `setting.Key()` lowercased (Temporal keys are case-insensitive), so a
    /// lowercase set must be honoured and observed by the canonical-case consult
    /// site — the exact end-to-end path Tier 3.22 exercises. Regression guard for
    /// the lowercased-key mismatch that made the reported-problems override land
    /// as `UnknownKey`.
    #[test]
    fn key_matching_is_case_insensitive() {
        let overrides = ConformanceOverrides::default();
        let lowercased = REPORTED_PROBLEMS_KEY.to_ascii_lowercase();
        assert_ne!(
            lowercased, REPORTED_PROBLEMS_KEY,
            "sanity: the canonical key has uppercase"
        );

        overrides
            .set(&lowercased, OverrideValue::Int(2))
            .expect("lowercase set is honoured");
        // The runtime consult site reads back under the canonical mixed-case key.
        assert_eq!(overrides.get_i64(REPORTED_PROBLEMS_KEY), Some(2));

        // A lowercase clear drops the canonically-stored override.
        overrides.clear(&lowercased);
        assert_eq!(overrides.get_i64(REPORTED_PROBLEMS_KEY), None);
    }

    /// The honesty gate rejects (recording nothing) unknown, kernel-excluded,
    /// not-enforced, empty, and type-mismatched sets.
    #[test]
    fn set_rejects_unhonourable_keys_and_type_mismatches() {
        let overrides = ConformanceOverrides::default();

        assert!(matches!(
            overrides.set("nope.not.a.key", OverrideValue::Int(1)),
            Err(OverrideError::UnknownKey(_))
        ));
        assert!(matches!(
            overrides.set(
                "history.workflowIdReuseMinimalInterval",
                OverrideValue::Duration(Duration::ZERO)
            ),
            Err(OverrideError::KernelExcluded(_))
        ));
        // A run's growth limits are wired (`run-growth-limits`), so no key is
        // `NotEnforced` today.
        assert!(
            overrides
                .set("limit.mutableStateSize.error", OverrideValue::Int(410_000))
                .is_ok()
        );
        assert!(matches!(
            overrides.set(
                "history.maximumBufferedEventsSizeInBytes",
                OverrideValue::Int(10 * 1024 * 1024)
            ),
            Err(OverrideError::KernelExcluded(_))
        ));
        assert!(matches!(
            overrides.set("history.maximumSignalsPerExecution", OverrideValue::Int(10)),
            Err(OverrideError::KernelExcluded(_))
        ));
        // The update limits the corpus lowers are wired (`signal-update-limits`).
        assert!(
            overrides
                .set("history.maxInFlightUpdates", OverrideValue::Int(1))
                .is_ok()
        );
        assert!(matches!(
            overrides.set("", OverrideValue::Int(1)),
            Err(OverrideError::MissingKey)
        ));
        assert!(matches!(
            overrides.set(REPORTED_PROBLEMS_KEY, OverrideValue::Bool(true)),
            Err(OverrideError::TypeMismatch { .. })
        ));

        // None of the rejected sets recorded anything.
        assert_eq!(overrides.get_i64(REPORTED_PROBLEMS_KEY), None);
    }

    fn any_override_value() -> impl Strategy<Value = OverrideValue> {
        prop_oneof![
            any::<i64>().prop_map(OverrideValue::Int),
            any::<f64>().prop_map(OverrideValue::Double),
            any::<bool>().prop_map(OverrideValue::Bool),
            any::<String>().prop_map(OverrideValue::Text),
            (0u64..1_000_000u64).prop_map(|n| OverrideValue::Duration(Duration::from_millis(n))),
            any::<String>().prop_map(OverrideValue::Json),
        ]
    }

    fn any_key() -> impl Strategy<Value = String> {
        let known: Vec<String> = KEY_CLASSIFICATION
            .iter()
            .map(|spec| spec.key.to_string())
            .collect();
        // The random arm is `[a-z.]`-only. Matching is now case-insensitive, so a
        // random lowercase string could in principle equal a known key's lowercased
        // form; the honesty property below derives its expectation from
        // `classification()` itself (which `set` also uses), so the two always agree
        // whether or not such a collision occurs.
        prop_oneof![
            proptest::sample::select(known),
            proptest::string::string_regex("[a-z][a-z.]{0,24}").expect("valid key regex"),
        ]
    }

    fn any_key_stored(overrides: &ConformanceOverrides) -> bool {
        KEY_CLASSIFICATION.iter().any(|spec| match spec.value_type {
            ValueType::Int => overrides.get_i64(spec.key).is_some(),
            ValueType::Double => overrides.get_f64(spec.key).is_some(),
            ValueType::Bool => overrides.get_bool(spec.key).is_some(),
            ValueType::Text => overrides.get_str(spec.key).is_some(),
            ValueType::Duration => overrides.get_duration(spec.key).is_some(),
            ValueType::TaskQueueDuration => {
                overrides.get_duration(spec.key).is_some() || overrides.get_json(spec.key).is_some()
            }
            ValueType::Json => overrides.get_json(spec.key).is_some(),
        })
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(200))]

        // Feature: conformance-config-override, Property 2: override lifecycle and liveness.
        // A wired override is observed live; re-set replaces it; clear reverts to the
        // default; reset drops all.
        #[test]
        fn prop_lifecycle_and_liveness(first in any::<i64>(), second in any::<i64>()) {
            let overrides = ConformanceOverrides::default();
            prop_assert_eq!(overrides.get_i64(REPORTED_PROBLEMS_KEY), None);
            overrides.set(REPORTED_PROBLEMS_KEY, OverrideValue::Int(first)).unwrap();
            prop_assert_eq!(overrides.get_i64(REPORTED_PROBLEMS_KEY), Some(first));
            overrides.set(REPORTED_PROBLEMS_KEY, OverrideValue::Int(second)).unwrap();
            prop_assert_eq!(overrides.get_i64(REPORTED_PROBLEMS_KEY), Some(second));
            overrides.clear(REPORTED_PROBLEMS_KEY);
            prop_assert_eq!(overrides.get_i64(REPORTED_PROBLEMS_KEY), None);
            overrides.set(REPORTED_PROBLEMS_KEY, OverrideValue::Int(first)).unwrap();
            overrides.reset();
            prop_assert_eq!(overrides.get_i64(REPORTED_PROBLEMS_KEY), None);
        }

        #[test]
        fn pending_command_limit_keys_share_live_registry_lifecycle(
            first in any::<i64>(),
            second in any::<i64>(),
        ) {
            // Feature: api-conformance-client-misc, Property 1: live completion-limit resolution
            let overrides = ConformanceOverrides::default();
            for key in PENDING_COMMAND_LIMIT_KEYS {
                let classified = classification(key).expect("pending limit key classified");
                prop_assert_eq!(classified.disposition, Disposition::Wired);
                prop_assert_eq!(classified.value_type, ValueType::Int);
                overrides.set(key, OverrideValue::Int(first)).unwrap();
                prop_assert_eq!(overrides.get_i64(key), Some(first));
                overrides.set(key, OverrideValue::Int(second)).unwrap();
                prop_assert_eq!(overrides.get_i64(key), Some(second));
                overrides.clear(key);
                prop_assert_eq!(overrides.get_i64(key), None);
            }
            for key in PENDING_COMMAND_LIMIT_KEYS {
                overrides.set(key, OverrideValue::Int(first)).unwrap();
            }
            overrides.reset();
            for key in PENDING_COMMAND_LIMIT_KEYS {
                prop_assert_eq!(overrides.get_i64(key), None);
            }
        }

        // Feature: conformance-config-override, Property 3: value-type fidelity.
        // On a wired key, a matching-kind value round-trips; a mismatched kind is
        // rejected and records nothing.
        #[test]
        fn prop_value_type_fidelity(value in any_override_value()) {
            let overrides = ConformanceOverrides::default();
            let result = overrides.set(REPORTED_PROBLEMS_KEY, value.clone());
            match value {
                OverrideValue::Int(expected) => {
                    prop_assert!(result.is_ok());
                    prop_assert_eq!(overrides.get_i64(REPORTED_PROBLEMS_KEY), Some(expected));
                }
                _ => {
                    prop_assert!(
                        matches!(result, Err(OverrideError::TypeMismatch { .. })),
                        "expected type mismatch",
                    );
                    prop_assert_eq!(overrides.get_i64(REPORTED_PROBLEMS_KEY), None);
                }
            }
        }

        // Feature: conformance-config-override, Property 3: structured JSON fidelity.
        // Structured values round-trip without registry interpretation, participate in
        // lifecycle operations, and remain type-separated from scalar keys.
        #[test]
        fn prop_structured_json_fidelity(json in any::<String>()) {
            let overrides = ConformanceOverrides::default();
            overrides
                .set(CALLBACK_ALLOWED_ADDRESSES_KEY, OverrideValue::Json(json.clone()))
                .unwrap();
            prop_assert_eq!(
                overrides.get_json(CALLBACK_ALLOWED_ADDRESSES_KEY),
                Some(json.clone())
            );
            overrides.clear(CALLBACK_ALLOWED_ADDRESSES_KEY);
            prop_assert_eq!(overrides.get_json(CALLBACK_ALLOWED_ADDRESSES_KEY), None);

            let mismatch = overrides.set(REPORTED_PROBLEMS_KEY, OverrideValue::Json(json));
            prop_assert!(
                matches!(mismatch, Err(OverrideError::TypeMismatch { .. })),
                "JSON value must not be accepted by an integer key",
            );
            prop_assert_eq!(overrides.get_i64(REPORTED_PROBLEMS_KEY), None);
        }

        // Feature: conformance-config-override, Property 4: honesty boundary.
        // set() honours iff the key is Wired and the value kind matches its declared
        // type; every other case returns the mapped error and records nothing.
        #[test]
        fn prop_honesty_boundary(key in any_key(), value in any_override_value()) {
            let overrides = ConformanceOverrides::default();
            let result = overrides.set(&key, value.clone());
            match classification(&key) {
                None => prop_assert!(matches!(result, Err(OverrideError::UnknownKey(_)))),
                Some(spec) => match spec.disposition {
                    Disposition::KernelExcluded => {
                        prop_assert!(matches!(result, Err(OverrideError::KernelExcluded(_))));
                    }
                    Disposition::NotEnforced => {
                        prop_assert!(matches!(result, Err(OverrideError::NotEnforced(_))));
                    }
                    Disposition::Wired => {
                        let accepted = match spec.value_type {
                            ValueType::TaskQueueDuration => {
                                matches!(value, OverrideValue::Duration(_) | OverrideValue::Json(_))
                            }
                            _ => value.value_type() == spec.value_type,
                        };
                        if accepted {
                            prop_assert!(result.is_ok());
                        } else {
                            prop_assert!(
                                matches!(result, Err(OverrideError::TypeMismatch { .. })),
                                "expected type mismatch",
                            );
                        }
                    }
                },
            }
            // Nothing is stored unless the set was honoured.
            prop_assert_eq!(result.is_ok(), any_key_stored(&overrides));
        }

        // Feature: conformance-config-override, Property 7: between-test isolation.
        // Whatever a "test" sets or clears, reset() at teardown clears all state so the
        // next test starts from defaults.
        #[test]
        fn prop_between_test_isolation(ops in prop::collection::vec(any::<Option<i64>>(), 0..24)) {
            let overrides = ConformanceOverrides::default();
            for op in ops {
                match op {
                    Some(value) => {
                        let _ = overrides.set(REPORTED_PROBLEMS_KEY, OverrideValue::Int(value));
                    }
                    None => overrides.clear(REPORTED_PROBLEMS_KEY),
                }
            }
            overrides.reset();
            prop_assert_eq!(overrides.get_i64(REPORTED_PROBLEMS_KEY), None);
        }
    }
}
