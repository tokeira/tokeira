//! Settings the engine no longer reads, and the one warning each gets.
//!
//! The engine manages its DSQL connections itself: a fleet-wide connection
//! ledger and each process's own limits decide how many connections a node
//! holds, so no connection count, rate, burst or creation limit comes from
//! configuration, and the placement controller no longer budgets connections.
//! The keys that used to set those values still parse, so a configuration
//! written for an earlier release keeps loading instead of failing on
//! `deny_unknown_fields`. Nothing reads them, and no value of one is refused.
//!
//! Each configuration type names the retired keys it sets with a pure
//! `retired_settings` method, so the set is testable without a log capture.
//! A process logs them with [`warn_retired_settings`] once per load, after it
//! has installed its tracing subscriber: `tokeirad` and the controller load
//! their configuration before logging exists, so a warning raised while
//! parsing would be lost.

/// The warning a process logs, once, for a retired key its configuration
/// sets. `key` is the key's full dotted path in the document that set it.
#[must_use]
pub fn retired_setting_warning(key: &str) -> String {
    format!(
        "configuration key `{key}` is no longer used and is ignored: the engine now manages its \
         DSQL connections itself. Remove the key from the configuration."
    )
}

/// Log [`retired_setting_warning`] once for each key, at warn level.
///
/// Call this once per configuration load, with the keys the loaded
/// configuration's `retired_settings` returned: each key in the list yields
/// exactly one warning.
pub fn warn_retired_settings<K: AsRef<str>>(keys: &[K]) {
    for key in keys {
        let key = key.as_ref();
        tracing::warn!(key, "{}", retired_setting_warning(key));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn warning_names_the_key_and_what_to_do() {
        let warning = retired_setting_warning("capacity.dsql.max_connections");
        assert!(
            warning.contains("`capacity.dsql.max_connections`"),
            "{warning}"
        );
        assert!(warning.contains("no longer used"), "{warning}");
        assert!(
            warning.contains("manages its DSQL connections itself"),
            "{warning}"
        );
        assert!(warning.contains("Remove the key"), "{warning}");
    }
}
