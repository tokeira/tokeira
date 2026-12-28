//! Configuration for the in-process embedded engine.
//!
//! Embedded storage selection is deliberately separate from daemon infrastructure
//! configuration. A connection endpoint must never imply permission to create AWS
//! resources, and an invalid durable mode must never fall back to in-memory execution.

use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
};

use serde::{Deserialize, Deserializer, Serialize};
use thiserror::Error;

use crate::{ConfigError, TokeiraConfig, retired::warn_retired_settings};

const DEFAULT_STARTUP_TIMEOUT_MS: u64 = 900_000;

/// Complete startup configuration for an in-process engine.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EmbeddedEngineConfig {
    /// Ordinary server/runtime policy reused by the embedded service stack.
    pub server: TokeiraConfig,
    /// Explicit embedded storage selection.
    #[serde(default)]
    pub storage: EmbeddedStorageConfig,
    /// End-to-end budget shared by every embedded startup phase. On DSQL it also
    /// bounds how long the start waits for the shards. One that doesn't answer
    /// by then doesn't fail the start, and is recovered while the engine serves.
    /// Keep it well above five minutes there: a start can have to wait that long
    /// after an engine that ended without giving its claim back.
    #[serde(default = "default_embedded_startup_timeout_ms")]
    pub startup_timeout_ms: u64,
}

impl Default for EmbeddedEngineConfig {
    fn default() -> Self {
        Self {
            server: TokeiraConfig::default(),
            storage: EmbeddedStorageConfig::InMemory,
            startup_timeout_ms: DEFAULT_STARTUP_TIMEOUT_MS,
        }
    }
}

impl EmbeddedEngineConfig {
    /// Validate the server configuration and the selected embedded storage mode.
    ///
    /// Validation reports the selected mode's defect and never rewrites the mode or
    /// substitutes in-memory storage.
    pub fn validate(&self) -> Result<(), EmbeddedConfigError> {
        // Before the server's own check, whose reason would be another section
        // that means nothing for an embedded engine.
        if self.server.runtime.successor {
            let error = EmbeddedValidationError::new(
                "server.runtime.successor",
                "is a setting for tokeirad; to have an embedded engine wait for another one to \
                 stop, its host calls Engine::prepare_successor and then take_over",
            );
            return Err(EmbeddedConfigError::Validation(vec![error]));
        }
        self.server
            .validate()
            .map_err(EmbeddedConfigError::Server)?;

        let mut errors = Vec::new();
        if self.startup_timeout_ms == 0 {
            errors.push(EmbeddedValidationError::new(
                "startup_timeout_ms",
                "must be positive",
            ));
        }

        match &self.storage {
            EmbeddedStorageConfig::InMemory => {}
            EmbeddedStorageConfig::ManagedDsql(config) => {
                validate_nonempty_path(
                    &config.descriptor_path,
                    "storage.descriptor_path",
                    &mut errors,
                );
                validate_nonempty(&config.region, "storage.region", &mut errors);
            }
            EmbeddedStorageConfig::ExistingDsql(config) => {
                validate_nonempty(&config.region, "storage.region", &mut errors);
                validate_nonempty(&config.cluster_id, "storage.cluster_id", &mut errors);
                validate_nonempty(&config.cluster_arn, "storage.cluster_arn", &mut errors);
                validate_nonempty(&config.endpoint, "storage.endpoint", &mut errors);
            }
        }

        if errors.is_empty() {
            Ok(())
        } else {
            Err(EmbeddedConfigError::Validation(errors))
        }
    }

    /// The retired keys this configuration sets, by full dotted path in the
    /// embedded document, in a fixed order: the server's (under `server.`),
    /// then the storage `limits` fields. One entry per key, none for a key
    /// left out.
    ///
    /// Pure, so a configuration can be checked without a log capture. The
    /// engine passes the result to [`warn_retired_settings`] once per start;
    /// validation never warns, because a host may validate a configuration
    /// more than once.
    #[must_use]
    pub fn retired_settings(&self) -> Vec<String> {
        let server = self
            .server
            .retired_settings()
            .into_iter()
            .map(|key| format!("server.{key}"));
        let limits = match &self.storage {
            EmbeddedStorageConfig::InMemory => Vec::new(),
            EmbeddedStorageConfig::ManagedDsql(config) => config.limits.retired_settings(),
            EmbeddedStorageConfig::ExistingDsql(config) => config.limits.retired_settings(),
        };
        server
            .chain(limits.into_iter().map(str::to_owned))
            .collect()
    }

    /// Log one warning for each key [`Self::retired_settings`] returns. Call
    /// once per engine start; the host's tracing subscriber receives them.
    pub fn warn_retired_settings(&self) {
        warn_retired_settings(&self.retired_settings());
    }

    /// Return the effective migration policy after explicit storage intent validates.
    ///
    /// Managed DSQL alone defaults to automatic migration. Existing DSQL carries a
    /// required policy in its serialized shape, while in-memory storage has none.
    pub fn effective_migration_policy(&self) -> Option<DsqlMigrationPolicy> {
        match &self.storage {
            EmbeddedStorageConfig::InMemory => None,
            EmbeddedStorageConfig::ManagedDsql(config) => Some(
                config
                    .migration_policy
                    .unwrap_or(DsqlMigrationPolicy::Automatic),
            ),
            EmbeddedStorageConfig::ExistingDsql(config) => Some(config.migration_policy),
        }
    }
}

/// Closed set of storage modes supported by one embedded engine process.
#[derive(Clone, Debug, Default, PartialEq, Serialize)]
#[serde(tag = "mode", rename_all = "snake_case")]
pub enum EmbeddedStorageConfig {
    /// Preserve the existing ephemeral process-local behavior.
    #[default]
    InMemory,
    /// Create or recover a dedicated single-Region Aurora DSQL cluster.
    ManagedDsql(ManagedEmbeddedDsqlConfig),
    /// Use an operator-supplied Aurora DSQL cluster without lifecycle mutation.
    ExistingDsql(ExistingEmbeddedDsqlConfig),
}

impl<'de> Deserialize<'de> for EmbeddedStorageConfig {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        #[derive(Deserialize)]
        struct TaggedStorage {
            mode: String,
            #[serde(flatten)]
            fields: BTreeMap<String, serde_json::Value>,
        }

        let tagged = TaggedStorage::deserialize(deserializer)?;
        if tagged.mode == "in_memory" {
            if let Some(field) = tagged.fields.keys().next() {
                return Err(serde::de::Error::unknown_field(field, &[]));
            }
            return Ok(Self::InMemory);
        }

        let fields = serde_json::Value::Object(tagged.fields.into_iter().collect());
        match tagged.mode.as_str() {
            "managed_dsql" => serde_json::from_value(fields)
                .map(Self::ManagedDsql)
                .map_err(serde::de::Error::custom),
            "existing_dsql" => serde_json::from_value(fields)
                .map(Self::ExistingDsql)
                .map_err(serde::de::Error::custom),
            other => Err(serde::de::Error::unknown_variant(
                other,
                &["in_memory", "managed_dsql", "existing_dsql"],
            )),
        }
    }
}

/// Managed embedded DSQL configuration.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ManagedEmbeddedDsqlConfig {
    /// Explicit authority to create a missing descriptor or recover its cluster.
    pub intent: ManagedClusterIntent,
    /// Host-owned path to the crash-safe cluster descriptor.
    pub descriptor_path: PathBuf,
    /// AWS Region in which the dedicated cluster is managed.
    pub region: String,
    /// Managed mode defaults to automatic migration only after intent validation.
    #[serde(default)]
    pub migration_policy: Option<DsqlMigrationPolicy>,
    /// Retired connection limits: accepted so an older configuration keeps
    /// loading, read by nothing.
    #[serde(default, skip_serializing_if = "EmbeddedDsqlLimits::is_unset")]
    pub limits: EmbeddedDsqlLimits,
    /// Optional creation metadata; never used for discovery or identity.
    #[serde(default)]
    pub tags: BTreeMap<String, String>,
}

/// Explicit managed-cluster startup authority.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ManagedClusterIntent {
    /// Create a cluster when no descriptor exists, otherwise recover its canonical ID.
    CreateOrRecover,
}

/// Configuration for an operator-supplied embedded DSQL cluster.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExistingEmbeddedDsqlConfig {
    /// AWS Region used for control-plane validation and authentication.
    pub region: String,
    /// Canonical Aurora DSQL cluster identifier.
    pub cluster_id: String,
    /// Canonical Aurora DSQL cluster ARN paired with `cluster_id`.
    pub cluster_arn: String,
    /// Caller-selected database hostname, including an AWS PrivateLink hostname.
    ///
    /// Used for connections, TLS verification, and IAM authentication throughout
    /// one engine generation. AWS identity/status observations, including wake
    /// refresh, never replace it. Change it in the next startup configuration to
    /// select a new locator. It is never used as resource identity or as the
    /// management API endpoint; Region, cluster ID, and ARN remain mandatory.
    pub endpoint: String,
    /// Explicit policy required for an operator-supplied cluster.
    pub migration_policy: DsqlMigrationPolicy,
    /// Retired connection limits: accepted so an older configuration keeps
    /// loading, read by nothing.
    #[serde(default, skip_serializing_if = "EmbeddedDsqlLimits::is_unset")]
    pub limits: EmbeddedDsqlLimits,
}

/// Schema migration policy selected at a DSQL startup boundary.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DsqlMigrationPolicy {
    /// Validate the known schema and migrate idempotently to the release target.
    Automatic,
    /// Validate compatibility without changing schema state.
    ValidateOnly,
}

/// The retired `storage.limits` table of a DSQL embedded engine.
///
/// The engine manages its DSQL connections itself (see [`crate::retired`]):
/// its connection ledger and its process's own limits decide how many
/// connections it holds, so none of these fields has an effect. Each still
/// parses, with the type it always had, so a configuration written for an
/// earlier release loads, and validation refuses no value of one.
/// [`EmbeddedEngineConfig::retired_settings`] names each field set so the
/// engine can warn about it once.
///
/// The storage table is decoded through `serde_json::Value`, which cannot
/// hold a non-finite float, so a `nan` or `inf` rate arrives as unset: the
/// configuration loads, without a warning for that field.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EmbeddedDsqlLimits {
    /// Retired; was the maximum number of physical database connections.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_connections: Option<usize>,
    /// Retired; was the number of connection establishments in flight.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub concurrent_connection_creations: Option<usize>,
    /// Retired; was the sustained connection-establishment rate.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub connection_rate_per_second: Option<f64>,
    /// Retired; was the connection-establishment burst.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub connection_burst: Option<u64>,
}

impl EmbeddedDsqlLimits {
    /// Whether no retired field is set.
    #[must_use]
    pub fn is_unset(&self) -> bool {
        self.retired_settings().is_empty()
    }

    /// The full path of each field that is set, in declaration order.
    fn retired_settings(&self) -> Vec<&'static str> {
        [
            (
                "storage.limits.max_connections",
                self.max_connections.is_some(),
            ),
            (
                "storage.limits.concurrent_connection_creations",
                self.concurrent_connection_creations.is_some(),
            ),
            (
                "storage.limits.connection_rate_per_second",
                self.connection_rate_per_second.is_some(),
            ),
            (
                "storage.limits.connection_burst",
                self.connection_burst.is_some(),
            ),
        ]
        .into_iter()
        .filter_map(|(key, set)| set.then_some(key))
        .collect()
    }
}

/// Failure returned while validating an embedded engine configuration.
#[derive(Debug, Error)]
pub enum EmbeddedConfigError {
    /// The reused server configuration is invalid.
    #[error("embedded server configuration is invalid: {0}")]
    Server(#[source] ConfigError),
    /// One or more embedded-only fields are invalid.
    #[error("embedded configuration validation failed:\n{}", .0.iter().map(ToString::to_string).collect::<Vec<_>>().join("\n"))]
    Validation(Vec<EmbeddedValidationError>),
}

/// One field-level embedded configuration validation failure.
#[derive(Clone, Debug, Error, PartialEq, Eq)]
#[error("{field}: {message}")]
pub struct EmbeddedValidationError {
    /// Stable configuration field path.
    pub field: String,
    /// Actionable constraint description without the rejected value.
    pub message: String,
}

impl EmbeddedValidationError {
    fn new(field: &str, message: &str) -> Self {
        Self {
            field: field.to_owned(),
            message: message.to_owned(),
        }
    }
}

fn default_embedded_startup_timeout_ms() -> u64 {
    DEFAULT_STARTUP_TIMEOUT_MS
}

fn validate_nonempty(value: &str, field: &str, errors: &mut Vec<EmbeddedValidationError>) {
    if value.trim().is_empty() {
        errors.push(EmbeddedValidationError::new(field, "must not be empty"));
    }
}

fn validate_nonempty_path(value: &Path, field: &str, errors: &mut Vec<EmbeddedValidationError>) {
    if value.as_os_str().is_empty() {
        errors.push(EmbeddedValidationError::new(field, "must not be empty"));
    }
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;

    #[test]
    fn absent_storage_defaults_only_to_in_memory() {
        let decoded: EmbeddedEngineConfig =
            toml::from_str("[server]\n").expect("embedded configuration with default storage");

        assert_eq!(decoded.storage, EmbeddedStorageConfig::InMemory);
        assert_eq!(decoded.startup_timeout_ms, DEFAULT_STARTUP_TIMEOUT_MS);
        assert_eq!(decoded.effective_migration_policy(), None);
        decoded.validate().expect("default embedded configuration");
    }

    #[test]
    fn an_embedded_engine_is_no_successor() {
        let mut config = managed_config();
        config.server.runtime.successor = true;
        let error = config.validate().expect_err("nobody would obey it");
        let EmbeddedConfigError::Validation(errors) = &error else {
            panic!("{error}");
        };
        let fields: Vec<_> = errors.iter().map(|error| error.field.as_str()).collect();
        assert_eq!(fields, ["server.runtime.successor"]);
        // The way to the same thing for an embedded engine.
        let told = error.to_string();
        assert!(told.contains("Engine::prepare_successor"), "{told}");
    }

    #[test]
    fn limits_default_to_unset_and_values_once_refused_validate() {
        assert!(EmbeddedDsqlLimits::default().is_unset());
        assert!(managed_config().retired_settings().is_empty());

        // Each value lies outside the range validation used to enforce.
        let mut config = managed_config();
        config.storage = EmbeddedStorageConfig::ManagedDsql(ManagedEmbeddedDsqlConfig {
            limits: EmbeddedDsqlLimits {
                max_connections: Some(0),
                concurrent_connection_creations: Some(17),
                connection_rate_per_second: Some(-1.0),
                connection_burst: Some(1_000),
            },
            ..managed_dsql_config()
        });
        config.validate().expect("retired limits are never refused");
        assert_eq!(
            config.retired_settings(),
            [
                "storage.limits.max_connections",
                "storage.limits.concurrent_connection_creations",
                "storage.limits.connection_rate_per_second",
                "storage.limits.connection_burst",
            ]
        );
    }

    #[test]
    fn unset_limits_are_left_out_of_the_serialized_document() {
        let encoded = toml::to_string(&managed_config()).expect("serialize embedded config");
        assert!(!encoded.contains("storage.limits"), "{encoded}");
    }

    #[test]
    fn managed_mode_requires_intent_and_defaults_migration_after_validation() {
        let missing_intent = r#"
            [server]
            [storage]
            mode = "managed_dsql"
            descriptor_path = "cluster.json"
            region = "us-east-1"
        "#;
        assert!(toml::from_str::<EmbeddedEngineConfig>(missing_intent).is_err());

        let config = managed_config();
        config.validate().expect("managed configuration");
        assert_eq!(
            config.effective_migration_policy(),
            Some(DsqlMigrationPolicy::Automatic)
        );
    }

    #[test]
    fn existing_mode_requires_identity_and_explicit_migration_policy() {
        let missing_policy = r#"
            [server]
            [storage]
            mode = "existing_dsql"
            region = "us-east-1"
            cluster_id = "abcdefghijklmnopqrstuvwx12"
            cluster_arn = "arn:aws:dsql:us-east-1:123456789012:cluster/abcdefghijklmnopqrstuvwx12"
            endpoint = "example.dsql.us-east-1.on.aws"
        "#;
        assert!(toml::from_str::<EmbeddedEngineConfig>(missing_policy).is_err());

        let config = EmbeddedEngineConfig {
            storage: EmbeddedStorageConfig::ExistingDsql(ExistingEmbeddedDsqlConfig {
                region: String::new(),
                cluster_id: String::new(),
                cluster_arn: String::new(),
                endpoint: String::new(),
                migration_policy: DsqlMigrationPolicy::ValidateOnly,
                limits: EmbeddedDsqlLimits::default(),
            }),
            ..EmbeddedEngineConfig::default()
        };
        let error = config.validate().expect_err("empty identity must fail");
        let EmbeddedConfigError::Validation(errors) = error else {
            panic!("expected embedded validation errors");
        };
        let fields = errors
            .into_iter()
            .map(|error| error.field)
            .collect::<Vec<_>>();
        assert!(fields.contains(&"storage.region".to_owned()));
        assert!(fields.contains(&"storage.cluster_id".to_owned()));
        assert!(fields.contains(&"storage.cluster_arn".to_owned()));
        assert!(fields.contains(&"storage.endpoint".to_owned()));
    }

    #[test]
    fn unknown_fields_are_rejected_at_every_embedded_level() {
        for document in [
            "[server]\nunknown = true\n",
            "[server]\n[storage]\nmode = \"in_memory\"\nunknown = true\n",
            concat!(
                "[server]\n[storage]\nmode = \"managed_dsql\"\n",
                "intent = \"create_or_recover\"\ndescriptor_path = \"cluster.json\"\n",
                "region = \"us-east-1\"\nunknown = true\n"
            ),
        ] {
            assert!(
                toml::from_str::<EmbeddedEngineConfig>(document).is_err(),
                "unknown field accepted in {document}"
            );
        }
    }

    #[test]
    fn validation_errors_name_fields_without_echoing_values() {
        let sensitive_region = "secret-region-canary";
        let sensitive_path = PathBuf::from("");
        let mut config = managed_config();
        let EmbeddedStorageConfig::ManagedDsql(managed) = &mut config.storage else {
            panic!("managed fixture");
        };
        managed.region = String::new();
        managed.descriptor_path = sensitive_path;
        let message = config
            .validate()
            .expect_err("invalid managed fields")
            .to_string();
        assert!(message.contains("storage.region"), "{message}");
        assert!(message.contains("storage.descriptor_path"), "{message}");
        assert!(!message.contains(sensitive_region), "{message}");
    }

    // Feature: managed-embedded-dsql, Property 1: embedded configuration is explicit and closed
    proptest! {
        #![proptest_config(ProptestConfig::with_cases(100))]

        #[test]
        fn property_embedded_configuration_is_explicit_and_closed(
            mode in 0u8..3,
            max_connections in proptest::option::of(0usize..20),
            concurrent_creations in proptest::option::of(0usize..8),
            rate in proptest::option::of(-2.0f64..20.0),
            burst in proptest::option::of(0u64..8),
            include_managed_policy in any::<bool>(),
        ) {
            let limits = EmbeddedDsqlLimits {
                max_connections,
                concurrent_connection_creations: concurrent_creations,
                connection_rate_per_second: rate,
                connection_burst: burst,
            };
            let config = EmbeddedEngineConfig {
                storage: match mode {
                    0 => EmbeddedStorageConfig::InMemory,
                    1 => EmbeddedStorageConfig::ManagedDsql(ManagedEmbeddedDsqlConfig {
                        migration_policy: include_managed_policy
                            .then_some(DsqlMigrationPolicy::ValidateOnly),
                        limits: limits.clone(),
                        ..managed_dsql_config()
                    }),
                    _ => EmbeddedStorageConfig::ExistingDsql(ExistingEmbeddedDsqlConfig {
                        region: "us-east-1".to_owned(),
                        cluster_id: "abcdefghijklmnopqrstuvwx12".to_owned(),
                        cluster_arn: "arn:aws:dsql:us-east-1:123456789012:cluster/abcdefghijklmnopqrstuvwx12".to_owned(),
                        endpoint: "example.dsql.us-east-1.on.aws".to_owned(),
                        migration_policy: DsqlMigrationPolicy::ValidateOnly,
                        limits: limits.clone(),
                    }),
                },
                ..EmbeddedEngineConfig::default()
            };

            let encoded = toml::to_string(&config).expect("serialize embedded config");
            let decoded: EmbeddedEngineConfig =
                toml::from_str(&encoded).expect("deserialize embedded config");
            prop_assert_eq!(&decoded, &config);
            prop_assert_eq!(
                std::mem::discriminant(&decoded.storage),
                std::mem::discriminant(&config.storage),
            );

            // The retired limits never decide validity.
            prop_assert!(decoded.validate().is_ok());

            let expected_policy = match mode {
                0 => None,
                1 if include_managed_policy => Some(DsqlMigrationPolicy::ValidateOnly),
                1 => Some(DsqlMigrationPolicy::Automatic),
                _ => Some(DsqlMigrationPolicy::ValidateOnly),
            };
            prop_assert_eq!(decoded.effective_migration_policy(), expected_policy);
        }
    }

    fn managed_config() -> EmbeddedEngineConfig {
        EmbeddedEngineConfig {
            storage: EmbeddedStorageConfig::ManagedDsql(managed_dsql_config()),
            ..EmbeddedEngineConfig::default()
        }
    }

    fn managed_dsql_config() -> ManagedEmbeddedDsqlConfig {
        ManagedEmbeddedDsqlConfig {
            intent: ManagedClusterIntent::CreateOrRecover,
            descriptor_path: PathBuf::from("cluster.json"),
            region: "us-east-1".to_owned(),
            migration_policy: None,
            limits: EmbeddedDsqlLimits::default(),
            tags: BTreeMap::new(),
        }
    }
}
