//! Temporal measures the encoded failure to decide whether to replace it.
//! The replacement gives its cause the entire truncation budget. Its own
//! message and the protobuf encoding can take the result over that budget.
//!
//! A workflow or standalone activity retry gives the cause 4 KiB
//! (`service/history/workflow/mutable_state_impl.go:7111-7131 @ v1.32.0`,
//! `chasm/lib/activity/activity.go:1396-1410 @ v1.32.0`). A worker reply
//! over the blob limit gives it the 512 KiB warning limit
//! (`service/frontend/workflow_handler.go:1285-1302,1884-1900,2010-2026 @ v1.32.0`,
//! `common/dynamicconfig/constants.go:387-396,457-462 @ v1.32.0`).

use crate::public::temporal::api::failure::v1::{
    ApplicationFailureInfo, Failure, ServerFailureInfo, failure::FailureInfo,
};

/// Message shared by both replacement paths (`common/util.go:101 @ v1.32.0`).
pub const FAILURE_EXCEEDS_LIMIT: &str = "Failure exceeds size limit.";

/// Depth counts links below the original failure, excluding the replacement
/// (`common/failure/failure.go:48-50,86-88 @ v1.32.0`).
const MAX_CAUSES: usize = 20;

/// A server failure with no source or cause, as constructed by
/// `failure.NewServerFailure` (`common/failure/failure.go:14-23 @ v1.32.0`).
pub fn server_failure(message: &str, non_retryable: bool) -> Failure {
    Failure {
        message: message.to_owned(),
        failure_info: Some(FailureInfo::ServerFailureInfo(ServerFailureInfo {
            non_retryable,
        })),
        ..Default::default()
    }
}

/// Replace an oversized failure after the caller checks its encoded size.
/// The cause is present even if truncation leaves it empty. Request admission
/// sets `non_retryable` to true and activity retry storage sets it to false
/// (`service/frontend/workflow_handler.go:1299-1301 @ v1.32.0` and
/// `service/history/workflow/mutable_state_impl.go:7126-7131 @ v1.32.0`).
pub fn oversized_failure(original: &Failure, limit: usize, non_retryable: bool) -> Failure {
    Failure {
        cause: Some(Box::new(truncate_failure(original, limit))),
        ..server_failure(FAILURE_EXCEEDS_LIMIT, non_retryable)
    }
}

/// Keep the text selected by `failure.Truncate` for a byte budget of `limit`
/// (`common/failure/failure.go:48-90 @ v1.32.0`). Application and server
/// failures retain their kind and retry flag even at zero. The application
/// type, source, message and stack trace take priority in that order, followed
/// by up to twenty nested causes. All other fields are discarded.
///
/// The fixed charges approximate wire overhead, so the result can encode to
/// more than `limit` bytes.
pub fn truncate_failure(failure: &Failure, limit: usize) -> Failure {
    cut_down(failure, limit, MAX_CAUSES)
}

fn cut_down(failure: &Failure, mut remaining: usize, depth: usize) -> Failure {
    // The type gets first use of the budget, even before the eight bytes
    // charged for application information (common/failure/failure.go:69-85 @ v1.32.0).
    let failure_info = match &failure.failure_info {
        Some(FailureInfo::ApplicationFailureInfo(info)) => {
            let r#type = take_text(&info.r#type, &mut remaining);
            remaining = remaining.saturating_sub(8);
            Some(FailureInfo::ApplicationFailureInfo(
                ApplicationFailureInfo {
                    r#type,
                    non_retryable: info.non_retryable,
                    ..Default::default()
                },
            ))
        }
        Some(FailureInfo::ServerFailureInfo(info)) => {
            remaining = remaining.saturating_sub(4);
            Some(FailureInfo::ServerFailureInfo(ServerFailureInfo {
                non_retryable: info.non_retryable,
            }))
        }
        _ => None,
    };
    let source = take_text(&failure.source, &mut remaining);
    let message = take_text(&failure.message, &mut remaining);
    let stack_trace = take_text(&failure.stack_trace, &mut remaining);
    let cause = if remaining > 4 && depth > 0 {
        failure
            .cause
            .as_deref()
            .map(|cause| Box::new(cut_down(cause, remaining - 4, depth - 1)))
    } else {
        None
    };
    Failure {
        failure_info,
        source,
        message,
        stack_trace,
        cause,
        ..Default::default()
    }
}

fn take_text(text: &str, remaining: &mut usize) -> String {
    // An empty prefix costs nothing, so a shorter character in a later field
    // can still fit. Zero and negative budgets both yield empty text, which
    // makes saturation equivalent (common/util/strings.go:9-19 @ v1.32.0
    // and common/failure/failure.go:57-65 @ v1.32.0).
    let prefix = &text[..text.floor_char_boundary(*remaining)];
    if !prefix.is_empty() {
        *remaining = remaining.saturating_sub(prefix.len() + 4);
    }
    prefix.to_owned()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn server_failure_gives_the_original_message_all_four_kib() {
        let original = Failure {
            message: "m".repeat(4097),
            ..Default::default()
        };
        let replacement = oversized_failure(&original, 4096, false);
        assert_eq!(
            *replacement.cause.unwrap(),
            Failure {
                message: "m".repeat(4096),
                ..Default::default()
            }
        );
    }

    #[test]
    fn stack_trace_and_nested_causes_share_the_remaining_bytes() {
        let chain = |leaf_bytes, with_payloads: bool| Failure {
            failure_info: Some(FailureInfo::ApplicationFailureInfo(
                ApplicationFailureInfo {
                    r#type: "Boom".into(),
                    non_retryable: true,
                    details: with_payloads.then(Default::default),
                    ..Default::default()
                },
            )),
            source: "sdk".into(),
            message: "bad".into(),
            stack_trace: "trace".into(),
            encoded_attributes: with_payloads.then(Default::default),
            cause: Some(Box::new(Failure {
                message: "inner".into(),
                failure_info: Some(FailureInfo::ServerFailureInfo(ServerFailureInfo {
                    non_retryable: true,
                })),
                cause: Some(Box::new(Failure {
                    message: "x".repeat(leaf_bytes),
                    ..Default::default()
                })),
                ..Default::default()
            })),
        };
        // The root spends 16 + 7 + 7 + 9, the server spends 4 + 9,
        // and the two links spend 8 (common/failure/failure.go:57-88 @ v1.32.0).
        assert_eq!(
            truncate_failure(&chain(4096, true), 4096),
            chain(4036, false)
        );
    }

    #[test]
    fn a_character_that_cannot_fit_can_leave_room_for_the_next_field() {
        let original = Failure {
            source: "😀".into(),
            message: "héllo".into(),
            stack_trace: "trace".into(),
            ..Default::default()
        };
        let cut = truncate_failure(&original, 2);
        assert_eq!(cut.source, "");
        assert_eq!(cut.message, "h");
        assert_eq!(cut.stack_trace, "");
    }

    #[test]
    fn a_tiny_budget_keeps_the_application_type_before_charging_for_its_kind() {
        let original = Failure {
            failure_info: Some(FailureInfo::ApplicationFailureInfo(
                ApplicationFailureInfo {
                    r#type: "Error".into(),
                    non_retryable: true,
                    ..Default::default()
                },
            )),
            message: "bad".into(),
            ..Default::default()
        };
        for (limit, expected) in [(0, ""), (2, "Er")] {
            let cut = truncate_failure(&original, limit);
            assert_eq!(cut.message, "");
            assert_eq!(
                cut.failure_info,
                Some(FailureInfo::ApplicationFailureInfo(
                    ApplicationFailureInfo {
                        r#type: expected.into(),
                        non_retryable: true,
                        ..Default::default()
                    }
                ))
            );
        }
    }

    #[test]
    fn a_cause_needs_more_than_four_bytes_even_when_it_keeps_no_fields() {
        let original = Failure {
            cause: Some(Box::new(Failure {
                failure_info: Some(FailureInfo::CanceledFailureInfo(Default::default())),
                ..Default::default()
            })),
            ..Default::default()
        };
        assert_eq!(truncate_failure(&original, 4).cause, None);
        assert_eq!(truncate_failure(&original, 5).cause, Some(Box::default()));
        assert_eq!(
            oversized_failure(&original, 0, false).cause,
            Some(Box::default())
        );
    }
}
