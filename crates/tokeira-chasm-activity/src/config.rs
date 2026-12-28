//! The activity configuration (config-as-constant).
//!
//! The edge reads admission on each request and uses these long-poll bounds when waiting for changes.

use std::time::Duration;

use serde::{Deserialize, Serialize};

/// The longest wait that a client of v1.32.0 sees. The setting there,
/// `activity.longPollTimeout`, is 60 seconds, and it takes no effect: the frontend
/// passes each call on with a limit of 30 seconds, and the wait ends the buffer of one
/// second before that limit (`chasm/lib/activity/config.go:17-21`,
/// `chasm/lib/activity/gen/activitypb/v1/service_client.pb.go:179`,
/// `client/history/client.go:34`, `chasm/lib/activity/handler.go:267-272 @ v1.32.0`).
const DEFAULT_LONG_POLL_TIMEOUT: Duration = Duration::from_secs(29);
/// v1.32.0's `activity.longPollBuffer` (`common/constants.go:39 @ v1.32.0`).
const DEFAULT_LONG_POLL_BUFFER: Duration = Duration::from_secs(1);

fn default_enable_standalone() -> bool {
    true
}

fn default_long_poll_timeout() -> Duration {
    DEFAULT_LONG_POLL_TIMEOUT
}

fn default_long_poll_buffer() -> Duration {
    DEFAULT_LONG_POLL_BUFFER
}

fn default_max_callbacks_per_execution() -> usize {
    // callback.maxPerExecution, chasm/lib/callback/config.go:17–21 @ v1.32.0.
    2000
}

/// Defaults apply equally to an absent configuration and to omitted fields.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ActivityConfig {
    /// Attach-time bound on the callback collection in the root proto. Default 2000
    /// (`chasm/lib/callback/config.go @ v1.32.0`); includes existing ids before upsert.
    #[serde(default = "default_max_callbacks_per_execution")]
    pub max_callbacks_per_execution: usize,
    /// Admit standalone activities by default. Tokeira uses one server-wide
    /// switch for activities and delayed starts because it has no dynamic
    /// configuration. Temporal sets both independently per namespace
    /// (chasm/lib/activity/config.go:11-15,31-35 @ v1.32.0).
    #[serde(default = "default_enable_standalone")]
    pub enable_standalone: bool,
    /// Expose standalone completion callbacks (`activity.enableCallbacks`,
    /// `chasm/lib/activity/config.go:37–40 @ v1.32.0`). Default false, as
    /// `activity.enableCallbacks` is in v1.32.0, independently of standalone activity admission.
    #[serde(default)]
    pub enable_callbacks: bool,
    /// How long a poll waits at most before it answers empty. Default 29s.
    #[serde(default = "default_long_poll_timeout")]
    pub long_poll_timeout: Duration,
    /// How long before the caller's deadline a poll answers empty, so that the caller
    /// still gets the answer and asks again. Default 1s.
    #[serde(default = "default_long_poll_buffer")]
    pub long_poll_buffer: Duration,
}

impl Default for ActivityConfig {
    fn default() -> Self {
        Self {
            max_callbacks_per_execution: default_max_callbacks_per_execution(),
            enable_standalone: default_enable_standalone(),
            enable_callbacks: false,
            long_poll_timeout: DEFAULT_LONG_POLL_TIMEOUT,
            long_poll_buffer: DEFAULT_LONG_POLL_BUFFER,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_match_v1_32_0() {
        let config = ActivityConfig::default();
        assert!(config.enable_standalone);
        assert!(!config.enable_callbacks);
        assert_eq!(config.max_callbacks_per_execution, 2000);
        // The 30 seconds that v1.32.0 gives the call, less the buffer.
        assert_eq!(config.long_poll_timeout, Duration::from_secs(29));
        assert_eq!(config.long_poll_buffer, Duration::from_secs(1));
    }

    #[test]
    fn round_trips_without_loss() {
        let config = ActivityConfig {
            max_callbacks_per_execution: 17,
            enable_standalone: true,
            enable_callbacks: true,
            long_poll_timeout: Duration::from_secs(30),
            long_poll_buffer: Duration::from_millis(500),
        };
        let json = serde_json::to_string(&config).expect("serialize");
        let back: ActivityConfig = serde_json::from_str(&json).expect("deserialize");
        assert_eq!(config, back);
    }

    #[test]
    fn unknown_fields_are_rejected() {
        let err =
            serde_json::from_str::<ActivityConfig>(r#"{"enable_standalone": true, "bogus": 1}"#);
        assert!(err.is_err());
    }

    #[test]
    fn missing_fields_use_defaults() {
        let config: ActivityConfig = serde_json::from_str("{}").expect("deserialize");
        assert_eq!(config, ActivityConfig::default());
    }
}
