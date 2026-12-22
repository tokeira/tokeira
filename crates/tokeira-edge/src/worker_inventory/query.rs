//! Resolve worker predicates in the shared parser's execution order.
//! A failed predicate stops evaluation for the worker that reaches it.
//! Forward jumps skip entire operands without a second SQL tokenizer.

use time::{OffsetDateTime, format_description::well_known::Rfc3339};
use tokeira_projection::WorkerQueryStep;
use tonic::Status;

use super::{CompareOp, Field, Predicate, Value, WorkerHeartbeat};

/// A flat sequence of predicates with forward jumps for short-circuiting.
#[derive(Debug)]
pub(super) struct Filter(Vec<Step>);

#[derive(Debug)]
enum Step {
    Test(Predicate),
    Skip { on: bool, end: usize },
}

impl Filter {
    /// Validate the entire nonempty query, including branches no worker reaches.
    pub(super) fn parse(query: &str) -> Result<Self, Status> {
        let query = query.trim();
        if ["where ", "select "].iter().any(|prefix| {
            query
                .get(..prefix.len())
                .is_some_and(|s| s.eq_ignore_ascii_case(prefix))
        }) {
            // prepareQuery returns an ordinary error before SQL parsing.
            // Preserve UNKNOWN and the frontend's default mask, correlating
            // it with the original message only in the server log.
            // service/matching/workers/worker_query_engine.go:191-204,
            // common/rpc/interceptor/mask_internal_error.go:67-86 and
            // common/util.go:409-412 @ v1.32.0.
            let message = format!("invalid filter: {query}");
            let hash = format!("{:08x}", tokeira_runtime::fingerprint32(message.as_bytes()));
            tracing::warn!(%message, %hash, "worker query rejected");
            return Err(Status::unknown(format!(
                "something went wrong, please retry ({hash})"
            )));
        }

        // Parse the complete statement before evaluating even an empty
        // inventory. An error in ORDER BY can precede the depth check
        // (service/matching/workers/worker_query_engine.go:169-188 @ v1.32.0
        // and github.com/temporalio/sqlparser v0.1.0 ast.go:49-67).
        let steps =
            tokeira_projection::parse_worker_query(query).map_err(Status::invalid_argument)?;
        Ok(Self(steps.into_iter().map(Step::compile).collect()))
    }

    /// Only `Some(true)` selects a worker. A reached evaluation error returns `None`.
    pub(super) fn matches(&self, heartbeat: &WorkerHeartbeat) -> Option<bool> {
        // An evaluation error terminates the whole expression for this worker.
        // Only a successful false result can enter the right side of OR
        // (service/matching/workers/worker_query_engine.go:238-259 @ v1.32.0).
        let mut result = false;
        let mut index = 0;
        while let Some(step) = self.0.get(index) {
            match step {
                Step::Test(predicate) => result = predicate.matches(heartbeat)?,
                Step::Skip { on, end } if result == *on => {
                    index = *end;
                    continue;
                }
                Step::Skip { .. } => {}
            }
            index += 1;
        }
        Some(result)
    }
}

impl Step {
    // Keep one output step per parsed operand so the parser's jumps
    // remain valid even when a field or value cannot be evaluated
    // (service/matching/workers/worker_query_engine.go:208-259 @ v1.32.0).
    fn compile(step: WorkerQueryStep) -> Self {
        match step {
            WorkerQueryStep::Skip { on, end } => Self::Skip { on, end },
            WorkerQueryStep::IsNull(name, negated) => Self::Test(Predicate::IsNull {
                field: Field::parse(&name),
                negated,
            }),
            WorkerQueryStep::Compare(name, op, value) => {
                Self::Test(comparison(Field::parse(&name), op, &value).unwrap_or(Predicate::Failed))
            }
            WorkerQueryStep::Between(name, from, to, negated) => {
                let field = Field::parse(&name);
                Self::Test(match (parse_time(&from), parse_time(&to)) {
                    (Some(low), Some(high)) if field.is_time() => Predicate::Between {
                        field,
                        low,
                        high,
                        negated,
                    },
                    _ => Predicate::Failed,
                })
            }
            WorkerQueryStep::Failed => Self::Test(Predicate::Failed),
        }
    }
}

fn comparison(field: Field, op: &str, literal: &str) -> Option<Predicate> {
    let value = if field.is_time() {
        Value::Time(parse_time(literal)?)
    } else {
        let text = string_value(literal)?.to_owned();
        if matches!(op, "starts_with" | "not starts_with") {
            return Some(Predicate::StartsWith {
                field,
                prefix: text,
                negated: op == "not starts_with",
            });
        }
        Value::String(text)
    };
    let op = match op {
        "=" => CompareOp::Eq,
        "!=" => CompareOp::Ne,
        ">=" => CompareOp::Ge,
        "<=" => CompareOp::Le,
        ">" => CompareOp::Gt,
        "<" => CompareOp::Lt,
        _ => return None,
    };
    Some(Predicate::Compare { field, op, value })
}

// Matching compares the SQL printer's escapes literally and refuses
// empty strings (common/sqlquery/query.go:35-40 and
// service/matching/workers/worker_query_engine.go:393-408 @ v1.32.0).
fn string_value(literal: &str) -> Option<&str> {
    let value = literal.strip_prefix('\'')?.strip_suffix('\'')?;
    (!value.is_empty()).then_some(value)
}

// Integer time literals are nanoseconds, clamped at the epoch
// (common/sqlquery/query.go:19-32 and common/primitives/timestamp/time.go:28-34 @ v1.32.0).
fn parse_time(literal: &str) -> Option<OffsetDateTime> {
    if let Ok(nanos) = literal.parse::<i64>() {
        OffsetDateTime::from_unix_timestamp_nanos(i128::from(nanos.max(0))).ok()
    } else {
        OffsetDateTime::parse(string_value(literal)?, &Rfc3339).ok()
    }
}
