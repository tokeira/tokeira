//! Compile worker filters in one pass. The parser tracks SQL tree depth, but
//! neither evaluation nor drop follows caller-controlled chains recursively.

use time::{OffsetDateTime, format_description::well_known::Rfc3339};
use tonic::Status;

use super::{CompareOp, Field, Predicate, Value, WorkerHeartbeat, is_identifier, malformed};

// The parser used by v1.32.0 rejects the level that reaches either bound.
// The statement starts at depth zero. The WHERE expression starts two edges
// below SELECT and an ordering expression three (OrderBy, Order, expression).
// github.com/temporalio/sqlparser @ v0.1.0, ast.go:44-48,115-129,333-347,
// 1928-1936,3089-3096,3126-3134 and sql.go:22-32.
const MAX_AST_DEPTH: usize = 1000;
const MAX_NESTING: usize = 200;
const WHERE_DEPTH: usize = 2;
const ORDER_DEPTH: usize = 3;

/// A flat sequence of predicates with forward jumps for short-circuiting.
#[derive(Debug)]
pub(super) struct Filter(Vec<Step>);

#[derive(Debug)]
enum Step {
    Test(Predicate),
    Skip { on: bool, end: usize },
}

// In increasing precedence. Equal-precedence binary operators reduce from
// the left (github.com/temporalio/sqlparser @ v0.1.0, sql.y:132-136).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Operator {
    Open,
    Or,
    And,
    Not,
}

struct Pending {
    op: Operator,
    index: usize,
    left_height: usize,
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

        let mut parser = Parser {
            current: "",
            rest: query,
        };
        parser.advance()?;
        let filter = parser.expression(WHERE_DEPTH)?;
        // Only the WHERE expression is evaluated. ORDER BY still has to
        // parse, and LIMIT fails even for an empty namespace
        // (service/matching/workers/worker_query_engine.go:169-188 @ v1.32.0).
        if parser.take("ORDER")? {
            parser.require("BY")?;
            loop {
                parser.expression(ORDER_DEPTH)?;
                if !parser.take("ASC")? {
                    parser.take("DESC")?;
                }
                if !parser.take(",")? {
                    break;
                }
            }
        }
        let limit = parser.take("LIMIT")?;
        if limit {
            parser.expression(WHERE_DEPTH)?;
            if parser.take(",")? || parser.take("OFFSET")? {
                parser.expression(WHERE_DEPTH)?;
            }
        }
        parser.take(";")?;
        if !parser.current.is_empty() {
            return Err(malformed("unexpected token after worker query"));
        }
        if limit {
            return Err(Status::invalid_argument(
                "operation is not supported: 'limit' clause",
            ));
        }
        Ok(filter)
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

struct Parser<'a> {
    current: &'a str,
    rest: &'a str,
}

impl<'a> Parser<'a> {
    fn advance(&mut self) -> Result<&'a str, Status> {
        let input = self.rest.trim_start();
        let end = match input.as_bytes().first().copied() {
            None => 0,
            Some(quote @ (b'\'' | b'"' | b'`')) => quoted_end(input, quote)?,
            Some(b'<' | b'>' | b'!' | b'=') => ["<=>", "<=", ">=", "<>", "!="]
                .into_iter()
                .find(|op| input.starts_with(op))
                .map_or(1, str::len),
            Some(b'(' | b')' | b',' | b';') => 1,
            _ => input
                .find(|c: char| c.is_whitespace() || "()<>!,;='\"`".contains(c))
                .unwrap_or(input.len()),
        };
        let (token, rest) = input.split_at(end);
        self.rest = rest;
        Ok(std::mem::replace(&mut self.current, token))
    }

    fn take(&mut self, token: &str) -> Result<bool, Status> {
        if self.current.eq_ignore_ascii_case(token) {
            self.advance()?;
            return Ok(true);
        }
        Ok(false)
    }

    fn require(&mut self, token: &str) -> Result<(), Status> {
        if self.take(token)? {
            Ok(())
        } else {
            Err(malformed(&format!("expected {token}")))
        }
    }

    // Each pending operator is pushed and reduced once. A binary operator
    // reserves a jump over its right operand. Its target becomes known at
    // reduction, after every tighter operator on that side has reduced.
    fn expression(&mut self, root_depth: usize) -> Result<Filter, Status> {
        let mut steps = Vec::new();
        let mut pending: Vec<Pending> = Vec::new();
        let mut nesting = 0;
        loop {
            while self.current == "(" || self.current.eq_ignore_ascii_case("NOT") {
                nesting += 1;
                check_nesting(nesting)?;
                let op = if self.advance()? == "(" {
                    Operator::Open
                } else {
                    Operator::Not
                };
                pending.push(Pending {
                    op,
                    index: steps.len(),
                    left_height: 0,
                });
            }
            let (predicate, mut height) = self.predicate(nesting)?;
            steps.push(Step::Test(predicate));
            loop {
                if root_depth + height >= MAX_AST_DEPTH {
                    return Err(malformed("max ast depth reached"));
                }
                let incoming = if self.current.eq_ignore_ascii_case("AND") {
                    Some(Operator::And)
                } else if self.current.eq_ignore_ascii_case("OR") {
                    Some(Operator::Or)
                } else {
                    None
                };
                if let Some(op) = incoming
                    && pending.last().is_none_or(|top| top.op < op)
                {
                    self.advance()?;
                    pending.push(Pending {
                        op,
                        index: steps.len(),
                        left_height: height,
                    });
                    steps.push(Step::Skip {
                        on: op == Operator::Or,
                        end: 0,
                    });
                    break;
                }
                let Some(top) = pending.pop() else {
                    return Ok(Filter(steps));
                };
                match top.op {
                    Operator::Open => {
                        self.require(")")?;
                        nesting -= 1;
                    }
                    Operator::Not => {
                        // NOT requires a well-formed operand but always fails
                        // when reached (service/matching/workers/worker_query_engine.go:227-228 @ v1.32.0).
                        nesting -= 1;
                        steps.truncate(top.index);
                        steps.push(Step::Test(Predicate::Failed));
                    }
                    Operator::Or | Operator::And => {
                        height = height.max(top.left_height);
                        steps[top.index] = Step::Skip {
                            on: top.op == Operator::Or,
                            end: steps.len(),
                        };
                    }
                }
                height += 1;
            }
        }
    }

    // Even an unqualified column visits its empty TableName qualifier and
    // that node's TableIdent. A comparison adds one more edge. Together
    // with SELECT and WHERE this puts a single comparison's deepest leaf
    // at depth five (github.com/temporalio/sqlparser @ v0.1.0,
    // ast.go:1758-1764,2162-2171,2439-2448).
    fn predicate(&mut self, nesting: usize) -> Result<(Predicate, usize), Status> {
        let name = self.advance()?;
        if name.starts_with(['\'', '"']) || name.parse::<f64>().is_ok() {
            // A literal is a valid expression in ORDER BY or LIMIT. On its
            // own in WHERE it cannot select a worker.
            return Ok((Predicate::Failed, 0));
        }
        let field = Field::parse(name)?;
        let op = match self.current {
            "=" => Some(CompareOp::Eq),
            "!=" | "<>" => Some(CompareOp::Ne),
            ">=" => Some(CompareOp::Ge),
            "<=" => Some(CompareOp::Le),
            ">" => Some(CompareOp::Gt),
            "<" => Some(CompareOp::Lt),
            _ => None,
        };
        let predicate = if let Some(op) = op {
            self.advance()?;
            match parse_value(self.advance()?, &field)? {
                Some(value) => Predicate::Compare { field, op, value },
                None => Predicate::Failed,
            }
        } else if self.take("IS")? {
            let negated = self.take("NOT")?;
            if self.take("NULL")? {
                Predicate::IsNull { field, negated }
            } else if self.take("TRUE")? || self.take("FALSE")? {
                Predicate::Failed
            } else {
                return Err(malformed("expected NULL, TRUE or FALSE after IS"));
            }
        } else {
            let negated = self.take("NOT")?;
            if self.take("STARTS_WITH")? {
                match parse_value(self.advance()?, &field)? {
                    Some(Value::String(prefix)) => Predicate::StartsWith {
                        field,
                        prefix,
                        negated,
                    },
                    _ => Predicate::Failed,
                }
            } else if self.take("BETWEEN")? {
                let low = parse_value(self.advance()?, &field)?;
                self.require("AND")?;
                let high = parse_value(self.advance()?, &field)?;
                match (low, high) {
                    (Some(Value::Time(low)), Some(Value::Time(high))) => Predicate::Between {
                        field,
                        low,
                        high,
                        negated,
                    },
                    _ => Predicate::Failed,
                }
            } else if self.take("IN")? {
                self.require("(")?;
                check_nesting(nesting + 1)?;
                loop {
                    parse_value(self.advance()?, &field)?;
                    if !self.take(",")? {
                        break;
                    }
                }
                self.require(")")?;
                Predicate::Failed
            } else if self.take("LIKE")?
                || self.take("REGEXP")?
                || (!negated && self.take("<=>")?)
            {
                parse_value(self.advance()?, &field)?;
                Predicate::Failed
            } else if negated {
                return Err(malformed("expected an operator after NOT"));
            } else {
                // Bare columns are one level shallower. Like unsupported SQL
                // operators they fail only if reached (service/matching/workers/worker_query_engine.go:231-232,261-276,308-321,393-408 @ v1.32.0).
                return Ok((Predicate::Failed, 2));
            }
        };
        Ok((predicate, 3))
    }
}

fn check_nesting(nesting: usize) -> Result<(), Status> {
    // Prefix NOT and open parentheses share the same nesting counter
    // (github.com/temporalio/sqlparser @ v0.1.0, sql.y:1916-1927,3201-3214).
    if nesting >= MAX_NESTING {
        return Err(malformed("max nesting level reached"));
    }
    Ok(())
}

fn quoted_end(input: &str, quote: u8) -> Result<usize, Status> {
    let bytes = input.as_bytes();
    let mut i = 1;
    while i < bytes.len() {
        let byte = bytes[i];
        i += 1;
        if byte == quote {
            if bytes.get(i) != Some(&quote) {
                return Ok(i);
            }
            i += 1;
        } else if byte == b'\\' && quote != b'`' {
            i += 1;
        }
    }
    Err(malformed("unterminated quoted token"))
}

// Parse literals once. A syntactically valid but incompatible value becomes
// a failed predicate only if evaluation reaches it, so a short-circuited
// branch cannot reject a worker (service/matching/workers/worker_query_engine.go:308-341,393-408 @ v1.32.0).
fn parse_value(input: &str, field: &Field) -> Result<Option<Value>, Status> {
    if input.starts_with(['\'', '"']) {
        let value = printed_literal(input);
        if field.is_time() {
            return Ok(OffsetDateTime::parse(&value, &Rfc3339)
                .ok()
                .map(Value::Time));
        }
        return Ok((!value.is_empty()).then_some(Value::String(value)));
    }
    // Integer time literals are nanoseconds, clamped at the epoch
    // (common/sqlquery/query.go:19-32 and common/primitives/timestamp/time.go:28-34 @ v1.32.0).
    if field.is_time()
        && let Ok(nanos) = input.parse::<i64>()
    {
        return Ok(
            OffsetDateTime::from_unix_timestamp_nanos(i128::from(nanos.max(0)))
                .ok()
                .map(Value::Time),
        );
    }
    if is_identifier(input) || input.parse::<f64>().is_ok() {
        return Ok(None);
    }
    Err(malformed("expected a comparison value"))
}

// The engine strips the outer quotes from the printed SQL literal. A
// doubled quote and a backslash-escaped quote thus compare identically,
// with the backslash retained (service/matching/workers/worker_query_engine.go:312-321
// and common/sqlquery/query.go:35-40 @ v1.32.0, github.com/temporalio/sqlparser
// @ v0.1.0, token.go:755-809 and dependency/sqltypes/value.go:321-333,353-375).
fn printed_literal(input: &str) -> String {
    let quote = char::from(input.as_bytes()[0]);
    let mut result = String::with_capacity(input.len() - 2);
    let mut chars = input[1..input.len() - 1].chars();
    while let Some(c) = chars.next() {
        let decoded = match c {
            '\\' => match chars.next().expect("lexer consumed a complete escape") {
                '0' => '\0',
                'b' => '\x08',
                'n' => '\n',
                'r' => '\r',
                't' => '\t',
                'Z' => '\x1a',
                other => other,
            },
            c if c == quote => {
                chars.next();
                c
            }
            _ => c,
        };
        let escaped = match decoded {
            '\0' => '0',
            '\x08' => 'b',
            '\n' => 'n',
            '\r' => 'r',
            '\t' => 't',
            '\x1a' => 'Z',
            '\'' | '"' | '\\' => decoded,
            _ => {
                result.push(decoded);
                continue;
            }
        };
        result.push('\\');
        result.push(escaped);
    }
    result
}
