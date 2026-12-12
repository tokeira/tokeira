//! Small conversion helpers between generated protobuf types and `tokeira-types`.
//!
//! These helpers are intentionally **small and explicit**. They are not trying to become a giant
//! magical translation layer. Their job is to make the important wire/domain boundaries obvious.

pub mod common;

use thiserror::Error;

#[derive(Clone, Debug, Error, PartialEq)]
pub enum ProtoConversionError {
    #[error("invalid UUID in wire value: {0}")]
    InvalidUuid(#[from] uuid::Error),

    #[error("invalid task token: {0}")]
    InvalidTaskToken(String),

    #[error("invalid timestamp nanos: {0}")]
    InvalidTimestamp(String),

    /// Preserves externally-specified admission text when Temporal clients
    /// assert exact `INVALID_ARGUMENT` messages.
    #[error("{0}")]
    InvalidArgument(String),

    /// A request for a feature that the server disables before dispatch.
    #[error("{0}")]
    Unimplemented(String),

    /// A frontend check that Temporal reports as an internal error.
    #[error("{0}")]
    Internal(String),

    #[error("missing required field: {0}")]
    MissingField(&'static str),
}
