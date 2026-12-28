//! The projector and small visibility-oriented sink abstractions.
//!
//! Projection is intentionally separated from the correctness path. That means a
//! lagging projector is a quality problem, not a correctness failure.

pub mod component_query;
#[cfg(feature = "dsql")]
pub mod dsql_store;
pub mod filter;
pub mod memory;
pub mod metrics;
pub mod projector;
mod query_parser;
pub mod query_service;
pub mod rollup;
pub mod sink;
pub mod store;
pub mod system_attrs;
#[cfg(any(test, feature = "test-support"))]
pub mod test_hooks;
mod text;
pub mod types;
pub mod visibility_api;
pub mod visibility_sink;

pub use component_query::*;
#[cfg(feature = "dsql")]
pub use dsql_store::*;
pub use filter::*;
pub use memory::*;
pub use metrics::*;
pub use projector::*;
pub use query_parser::{
    WorkerQueryStep, parse_worker_query, sql_string_literal, validate_batch_query_syntax,
};
pub use query_service::*;
pub use rollup::*;
pub use sink::*;
pub use store::*;
pub use system_attrs::*;
pub use types::*;
pub use visibility_api::*;
pub use visibility_sink::*;
