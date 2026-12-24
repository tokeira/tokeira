//! Syntax of a public visibility query.
//!
//! Temporal `1.32.0` reads a visibility query by wrapping it as
//! `select * from table1 where <query>` and handing it to `sqlparser`
//! (`common/persistence/visibility/store/query/converter.go:238-256 @ v1.32.0`), then
//! converting only the expressions it uses. We retain the kind of unsupported
//! SQL expressions because their position in the statement determines the
//! converter's diagnostic. Parsed HAVING and ESCAPE expressions never enter
//! field resolution (common/persistence/visibility/store/query/converter.go:257-324,401-435 @ v1.32.0).
//!
//! Invariants:
//! - Parsing never panics and never recurses without bound: every construct that
//!   `sqlparser` counts toward its nesting limit (`openb`, NOT, unary operators and INTERVAL)
//!   counts here too, and the 200th level is refused before descending, the bound
//!   `sqlparser` itself applies (`incNesting`, `sql.go:22-28`,
//!   `github.com/temporalio/sqlparser@v0.1.0`). CASE bodies use an explicit work list
//!   because sqlparser accepts them without incrementing that counter.
//! - The statement height is checked after syntax and before conversion.
//!   The height stack retains the original shape even for balanced or discarded nodes.
//! - A visibility read reports `invalid query: malformed SQL query: `,
//!   with token errors in the `syntax error at position <n> near '<token>'` shape `sqlparser` prints
//!   (`Tokenizer.Error`, `token.go:434-441`, same module), `<n>` counted over the
//!   prefixed statement `1.32.0` actually parses.

use std::{collections::HashSet, fmt, sync::LazyLock};

mod depth;
mod display;

use depth::Heights;
use display::{Spelling, Suffix, signed_sql};

/// The statement `1.32.0` builds around the query (`converter.go:245-249 @ v1.32.0`);
/// syntax-error positions count from its start.
const SELECT_PREFIX_LEN: usize = "select * from table1 ".len();
const WHERE_PREFIX_LEN: usize = "where ".len();

/// `sqlparser` refuses the 200th nested level (`incNesting`, `sql.go:22-28`).
const MAX_NESTING: usize = 200;

/// The words `sqlparser` reserves: every entry of its keyword table except the
/// `non_reserved_keyword` ones, which may name a column (`token.go:73-385`,
/// `sql.y` `sql_id`/`non_reserved_keyword`, `github.com/temporalio/sqlparser@v0.1.0`).
/// The words this grammar reads ([`Keyword`]) are left out; a name spelled as one
/// of these is a syntax error there, so it is one here (`key = 1` is refused near
/// `'key'`). Backquoting makes any of them a name.
const RESERVED_WORDS: &[&str] = &[
    "_binary",
    "add",
    "all",
    "alter",
    "analyze",
    "as",
    "auto_increment",
    "binary",
    "boolean",
    "case",
    "cast",
    "collate",
    "column",
    "constraint",
    "convert",
    "create",
    "cross",
    "current_date",
    "current_time",
    "current_timestamp",
    "database",
    "databases",
    "default",
    "delete",
    "describe",
    "distinct",
    "div",
    "drop",
    "else",
    "end",
    "escape",
    "exists",
    "explain",
    "extended",
    "for",
    "force",
    "from",
    "full",
    "group_concat",
    "having",
    "if",
    "ignore",
    "index",
    "inner",
    "insert",
    "interval",
    "into",
    "join",
    "key",
    "left",
    "localtime",
    "localtimestamp",
    "lock",
    "match",
    "maxvalue",
    "mod",
    "natural",
    "next",
    "on",
    "outer",
    "processlist",
    "rename",
    "replace",
    "right",
    "schema",
    "select",
    "separator",
    "set",
    "show",
    "sql_cache",
    "sql_no_cache",
    "straight_join",
    "stream",
    "substr",
    "substring",
    "table",
    "tables",
    "then",
    "to",
    "union",
    "unique",
    "update",
    "use",
    "using",
    "utc_date",
    "utc_time",
    "utc_timestamp",
    "values",
    "when",
    "where",
];

// Non-reserved keywords can be names but still require backquotes in
// diagnostic SQL (sqlparser v0.1.0, token.go:84-395, sql.y:3101-3199).
static NON_RESERVED: LazyLock<HashSet<&str>> = LazyLock::new(|| {
    "accessible against asensitive before begin bigint bit blob bool both call cascade change
     char character charset check comment commit committed condition continue current_user
     cursor date datetime day_hour day_microsecond day_minute day_second dec decimal
     declare delayed deterministic distinctrow double duplicate each elseif enclosed enum
     escaped exit expansion fetch float float4 float8 foreign fulltext generated geometry
     geometrycollection get global grant high_priority hour_microsecond hour_minute
     hour_second infile inout insensitive int int1 int2 int3 int4 int8 integer
     io_after_gtids isolation iterate json key_block_size keys kill language last_insert_id
     leading leave less level linear lines linestring load long longblob longtext loop
     low_priority master_bind mediumblob mediumint mediumtext middleint minute_microsecond
     minute_second mode modifies multilinestring multipoint multipolygon names nchar
     no_write_to_binlog numeric offset only optimize optimizer_costs option optionally out outfile
     partition point polygon precision primary procedure query range read read_write reads
     real references release reorganize repair repeat repeatable require resignal restrict
     return revoke rollback schemas second_microsecond sensitive serializable session share
     signal signed smallint spatial specific sql sql_big_result sql_calc_found_rows
     sql_small_result sqlexception sqlstate sqlwarning ssl start starting status stored
     terminated text than time timestamp tinyblob tinyint tinytext trailing transaction
     trigger truncate uncommitted undo unlock unsigned usage varbinary varchar varcharacter
     variables varying view vindex vindexes virtual vitess_keyspaces vitess_shards
     vitess_tablets vschema_tables while with write xor year year_month zerofill"
        .split_ascii_whitespace()
        .collect()
});

/// The parser's diagnostic. Only visibility reads add converter context.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ParseError(pub(crate) String);

impl fmt::Display for ParseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// A parsed query: the optional `WHERE` expression and the trailing clauses.
#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) struct ParsedQuery {
    pub(crate) filter: Option<Box<Expr>>,
    pub(crate) group_by: Vec<Value>,
    pub(crate) order_by: Vec<Value>,
    // Schedule visibility embeds the original input in parentheses.
    // Retain the first clause keyword's byte end so the caller can
    // report the wrapped position without tokenizing the input again.
    pub(crate) clause_end: Option<usize>,
    pub(crate) has_limit: bool,
}

/// A boolean expression of the `WHERE` clause.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Expr {
    // Grouping is transparent to WHERE, but a parenthesised scalar in
    // an IN list is a ParenExpr (sqlparser v0.1.0, sql.y:2818-2826).
    Paren(Box<Expr>),
    And(Box<Expr>, Box<Expr>),
    Or(Box<Expr>, Box<Expr>),
    Not(Box<Expr>),
    Comparison {
        left: Box<Value>,
        op: ComparisonOp,
        right: Box<Value>,
    },
    Range {
        left: Box<Value>,
        negated: bool,
        from: Box<Value>,
        to: Box<Value>,
    },
    Is {
        left: Box<Value>,
        suffix: IsSuffix,
    },
    /// A value standing where a condition belongs (`WorkflowId`, `'a'`, `f()`).
    Value(Box<Value>),
}

/// The comparison operators `sqlparser` builds a `ComparisonExpr` for
/// (`ast.go:2130-2150`, `github.com/temporalio/sqlparser@v0.1.0`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) enum ComparisonOp {
    Eq,
    Ne,
    Lt,
    Gt,
    Le,
    Ge,
    NullSafeEq,
    In,
    NotIn,
    Like,
    NotLike,
    Regexp,
    NotRegexp,
    StartsWith,
    NotStartsWith,
}

impl ComparisonOp {
    /// The operator string `sqlparser` stores, which the converter's refusals print
    /// (upper-cased in the operator refusal, as is in the `STARTS_WITH` one).
    pub(crate) fn as_sql(self) -> &'static str {
        match self {
            Self::Eq => "=",
            // `<>` is read as `!=` (`sql.y` `compare: NE`).
            Self::Ne => "!=",
            Self::Lt => "<",
            Self::Gt => ">",
            Self::Le => "<=",
            Self::Ge => ">=",
            Self::NullSafeEq => "<=>",
            Self::In => "in",
            Self::NotIn => "not in",
            Self::Like => "like",
            Self::NotLike => "not like",
            Self::Regexp => "regexp",
            Self::NotRegexp => "not regexp",
            Self::StartsWith => "starts_with",
            Self::NotStartsWith => "not starts_with",
        }
    }
}

impl Expr {
    // Unboxing at the call site reserves space for the entire expression
    // in every enclosing ORDER BY and tuple frame on a debug stack.
    #[expect(clippy::boxed_local)]
    fn append_value(self: Box<Self>, out: &mut Vec<Value>) {
        out.push(self.into_value());
    }

    // Tuples and ORDER BY allow full expressions. For a non-value the
    // converter needs only its type (sqlparser v0.1.0, sql.y:2681-2685,2812-2826).
    fn into_value(self) -> Value {
        match self {
            Expr::Value(value) => *value,
            Expr::Paren(_) => Value::Unsupported("*sqlparser.ParenExpr"),
            Expr::Comparison { .. } => Value::Unsupported("*sqlparser.ComparisonExpr"),
            Expr::Range { .. } => Value::Unsupported("*sqlparser.RangeCond"),
            Expr::Is { .. } => Value::Unsupported("*sqlparser.IsExpr"),
            Expr::And(..) => Value::Unsupported("*sqlparser.AndExpr"),
            Expr::Or(..) => Value::Unsupported("*sqlparser.OrExpr"),
            Expr::Not(..) => Value::Unsupported("*sqlparser.NotExpr"),
        }
    }
}

/// The suffix of an `IS` predicate (`sql.y` `is_suffix`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum IsSuffix {
    Null,
    NotNull,
    True,
    NotTrue,
    False,
    NotFalse,
}

/// Resolution drops every backquote, but a column on the right is
/// reported with its SQL quoting intact, including each qualifier
/// (common/persistence/visibility/store/query/converter.go:494,586-591 @ v1.32.0).
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Column {
    pub(crate) name: String,
    pub(crate) sql: String,
}

/// A value expression: a column, a literal, a tuple, a signed value or a call.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Value {
    Column(Column),
    /// A quoted literal, unescaped.
    Str(String),
    /// An unquoted integer literal as written, with any folded sign.
    Int(String),
    /// Any other unquoted number as written.
    Float(String),
    Bool(bool),
    Null,
    Tuple(Vec<Value>),
    /// A parenthesised single value outside an `IN` list.
    Paren(Box<Value>),
    /// Bind variables and hex/bit literals have distinct parser and display
    /// forms (sqlparser v0.1.0, ast.go:2349-2362).
    Literal {
        raw: String,
        sql: String,
    },
    /// Only the SQL node type survives for forms conversion never evaluates.
    Unsupported(&'static str),
    /// A sign over anything but an integer literal; `sqlparser` folds a sign over
    /// an integer literal into the literal itself (`sql.y` unary `-`).
    Unary {
        op: &'static str,
        operand: Box<Value>,
    },
    /// A sign whose operand will be refused. The converter prints the
    /// entire expression, including SQL it never evaluates.
    InvalidSign(String),
    Func,
}

impl Value {
    /// The Go type `%T` prints for the `sqlparser` node this value parses to.
    pub(crate) fn go_type(&self) -> &'static str {
        match self {
            Self::Column(_) => "*sqlparser.ColName",
            Self::Unsupported(kind) => kind,
            Self::Str(_) | Self::Int(_) | Self::Float(_) | Self::Literal { .. } => {
                "*sqlparser.SQLVal"
            }
            Self::Bool(_) => "sqlparser.BoolVal",
            Self::Null => "*sqlparser.NullVal",
            Self::Tuple(_) => "sqlparser.ValTuple",
            Self::Paren(_) => "*sqlparser.ParenExpr",
            Self::Unary { .. } | Self::InvalidSign(_) => "*sqlparser.UnaryExpr",
            Self::Func => "*sqlparser.FuncExpr",
        }
    }

    /// SQL spelling for literal diagnostics. A rejected sign has its own
    /// spelling because unsupported nodes lose their children here.
    pub(crate) fn to_sql(&self) -> String {
        match self {
            Self::Column(column) => column.sql.clone(),
            Self::Str(text) => {
                let mut out = String::with_capacity(text.len() + 2);
                out.push('\'');
                for ch in text.chars() {
                    match ch {
                        '\'' => out.push_str("\\'"),
                        '"' => out.push_str("\\\""),
                        '\\' => out.push_str("\\\\"),
                        '\n' => out.push_str("\\n"),
                        '\r' => out.push_str("\\r"),
                        '\t' => out.push_str("\\t"),
                        '\0' => out.push_str("\\0"),
                        '\u{8}' => out.push_str("\\b"),
                        '\u{1a}' => out.push_str("\\Z"),
                        ch => out.push(ch),
                    }
                }
                out.push('\'');
                out
            }
            Self::Int(text) | Self::Float(text) | Self::InvalidSign(text) => text.clone(),
            Self::Bool(value) => value.to_string(),
            Self::Null => "null".to_owned(),
            Self::Tuple(values) => format!(
                "({})",
                values
                    .iter()
                    .map(Value::to_sql)
                    .collect::<Vec<_>>()
                    .join(", ")
            ),
            Self::Paren(value) => format!("({})", value.to_sql()),
            Self::Literal { sql, .. } => sql.clone(),
            Self::Unsupported(_) | Self::Func => self.go_type().to_owned(),
            Self::Unary { op: sign, operand } => {
                // `UnaryExpr.Format` separates a nested unary with a space.
                if matches!(**operand, Self::Unary { .. }) {
                    format!("{sign} {}", operand.to_sql())
                } else {
                    format!("{sign}{}", operand.to_sql())
                }
            }
        }
    }
}

/// Parse a visibility query. An empty or whitespace-only query has no filter.
pub(crate) fn parse_query(input: &str) -> Result<ParsedQuery, ParseError> {
    let query = input.trim();
    // `1.32.0` adds `where ` unless the query is empty or starts with `order by` /
    // `group by` written with exactly one space (`converter.go:239-243`).
    let starts_with_clause = |clause: &str| {
        query
            .get(..clause.len())
            .is_some_and(|head| head.eq_ignore_ascii_case(clause))
    };
    let has_where =
        !query.is_empty() && !starts_with_clause("order by") && !starts_with_clause("group by");
    let offset = SELECT_PREFIX_LEN + if has_where { WHERE_PREFIX_LEN } else { 0 };
    // Only the converter wraps parser errors. After a successful parse
    // Temporal expects a Select and dereferences nil for a Union. Report
    // the first UNION so the caller can locate the offending input
    // (common/persistence/visibility/store/query/converter.go:245-266
    // and common/log/panic.go:15-27 @ v1.32.0).
    parse_statement(query, offset, has_where)
        .and_then(|statement| match statement {
            Statement::Select(mut parsed) => {
                if let Some(end) = &mut parsed.clause_end {
                    *end += input.len() - input.trim_start().len();
                }
                Ok(parsed)
            }
            Statement::Union { first_union_end } => {
                Err(syntax_error_at(offset, first_union_end, Some("union")))
            }
        })
        .map_err(|error| ParseError(format!("malformed SQL query: {error}")))
}

/// Check the SQL condition of a batch selector without resolving search attributes.
/// The batch frontend always supplies WHERE, so empty conditions and standalone
/// ORDER BY clauses are errors even though ordinary visibility reads allow them
/// (service/frontend/workflow_handler.go:5765-5771 and common/sqlquery/query.go:14 @ v1.32.0).
pub fn validate_batch_query_syntax(query: &str) -> Result<(), String> {
    parse_statement(query, "select * from dummy where ".len(), true)
        .map(|_| ())
        .map_err(|error| error.0)
}

/// `text` as the SQL string that a visibility query reads back unchanged, for a
/// query that Tokeira writes around a name chosen by a client. The spelling is
/// that of `sqlparser.NewStrVal`, with which `1.32.0` writes such queries
/// (service/matching/reachability.go:233-277 @ v1.32.0).
pub fn sql_string_literal(text: &str) -> String {
    Value::Str(text.to_owned()).to_sql()
}

/// The WHERE expression in evaluation order. Each operand produces one
/// result or fails for the current worker. A jump retains that result.
#[derive(Debug)]
pub enum WorkerQueryStep {
    /// Jump to the first step after the right operand on the given truth value.
    Skip { on: bool, end: usize },
    /// Column name, SQL operator and printed SQL literal, including quotes.
    Compare(String, &'static str, String),
    /// Column name, printed lower and upper bounds and whether NOT BETWEEN applies.
    Between(String, String, String, bool),
    /// Column name and whether IS NOT NULL applies.
    IsNull(String, bool),
    /// A valid expression that raises an evaluation error only if reached.
    Failed,
}

// Matching requires a column on the left and SQLVal on the right.
// Keep the printed spelling because ExtractStringValue strips just the
// outer quotes (service/matching/workers/worker_query_engine.go:261-321,345-365
// and common/sqlquery/query.go:19-40 @ v1.32.0).
fn worker_leaf(expr: &Expr) -> WorkerQueryStep {
    match expr {
        Expr::Comparison { left, op, right }
            if let Value::Column(field) = left.as_ref()
                && matches!(
                    right.as_ref(),
                    Value::Str(_) | Value::Int(_) | Value::Float(_) | Value::Literal { .. }
                ) =>
        {
            WorkerQueryStep::Compare(field.name.clone(), op.as_sql(), right.to_sql())
        }
        Expr::Range {
            left,
            from,
            to,
            negated,
        } if let Value::Column(field) = left.as_ref() => {
            WorkerQueryStep::Between(field.name.clone(), from.to_sql(), to.to_sql(), *negated)
        }
        Expr::Is { left, suffix }
            if let Value::Column(field) = left.as_ref()
                && matches!(suffix, IsSuffix::Null | IsSuffix::NotNull) =>
        {
            WorkerQueryStep::IsNull(field.name.clone(), *suffix == IsSuffix::NotNull)
        }
        _ => WorkerQueryStep::Failed,
    }
}

fn worker_steps(filter: &Expr) -> Vec<WorkerQueryStep> {
    enum Visit<'a> {
        Eval(&'a Expr),
        Right(bool, &'a Expr),
        Finish(bool, usize),
    }
    // Use the parsed tree so a CASE branch or the AND inside BETWEEN
    // never splits an operand. Prefix NOT is itself an evaluation error,
    // even when its child would succeed. Only a reached error drops a worker
    // (service/matching/workers/worker_query_engine.go:208-259 and
    // service/matching/workers/registry_impl.go:413-425 @ v1.32.0).
    let mut pending = vec![Visit::Eval(filter)];
    let mut steps = Vec::new();
    while let Some(visit) = pending.pop() {
        match visit {
            Visit::Eval(Expr::Paren(inner)) => pending.push(Visit::Eval(inner)),
            Visit::Eval(expr @ (Expr::And(left, right) | Expr::Or(left, right))) => {
                pending.push(Visit::Right(matches!(expr, Expr::Or(..)), right));
                pending.push(Visit::Eval(left));
            }
            Visit::Eval(leaf) => steps.push(worker_leaf(leaf)),
            Visit::Right(on, right) => {
                pending.push(Visit::Finish(on, steps.len()));
                steps.push(WorkerQueryStep::Skip { on, end: 0 });
                pending.push(Visit::Eval(right));
            }
            Visit::Finish(on, index) => {
                steps[index] = WorkerQueryStep::Skip {
                    on,
                    end: steps.len(),
                };
            }
        }
    }
    steps
}

/// Compile a trimmed worker filter with the statement prefix used by matching.
/// Unlike the batch prefix, `table1` adds a byte to every diagnostic. A blank
/// filter passed to the parser has no prefix at all. Only the caller knows
/// whether an empty query bypasses parsing entirely
/// (service/matching/workers/worker_query_engine.go:169-205 @ v1.32.0).
pub fn parse_worker_query(query: &str) -> Result<Vec<WorkerQueryStep>, String> {
    let offset = if query.is_empty() {
        0
    } else {
        SELECT_PREFIX_LEN + WHERE_PREFIX_LEN
    };
    let statement = parse_statement(query, offset, true)
        .map_err(|error| format!("malformed query: {error}"))?;
    match statement {
        Statement::Union { .. } => Err(
            "operation is not supported: statement must be 'select' not *sqlparser.Union".into(),
        ),
        Statement::Select(query) if query.has_limit => {
            Err("operation is not supported: 'limit' clause".into())
        }
        Statement::Select(query) => query
            .filter
            .as_deref()
            .map(worker_steps)
            .ok_or_else(|| "operation is not supported: 'where' clause is missing".into()),
    }
}

enum Statement {
    Select(ParsedQuery),
    Union { first_union_end: usize },
}

fn parse_statement(query: &str, offset: usize, has_where: bool) -> Result<Statement, ParseError> {
    let tokens = tokenize(query, offset)?;
    let mut parser = Parser {
        tokens,
        pos: 0,
        nesting: 0,
        cases: Vec::new(),
        heights: Heights::default(),
        in_sign: false,
        offset,
        len: query.len(),
    };
    let mut parsed = parser.outer_statement(has_where);
    if let Err(error) = parser.check_cases(0) {
        parsed = Err(error);
    }
    let statement = parsed.map_err(|failure| match failure {
        Failure::Syntax => parser.syntax_error(),
        Failure::Nesting => parser.nesting_error(),
        Failure::NextValue => {
            let token = &parser.tokens[parser.pos];
            ParseError(format!(
                "expecting value after next at position {} near '{}'",
                offset + token.end + 1,
                token.text
            ))
        }
    })?;
    if parser.heights.too_deep() {
        return Err(ParseError("max ast depth reached".into()));
    }
    Ok(statement)
}

// No recovery occurs after a parse error, so the cursor still identifies
// the offending token on return. Format the diagnostic once at the boundary
// to keep owned strings out of every recursive Result in a debug build.
enum Failure {
    Syntax,
    Nesting,
    NextValue,
}

enum Join {
    Inner,
    Outer,
    Straight,
    Natural,
}

type Parsed<T> = Result<T, Failure>;

impl Parser {
    fn outer_statement(&mut self, has_where: bool) -> Parsed<Statement> {
        let mut query = ParsedQuery::default();
        // Select → TableExprs → AliasedTableExpr → TableName → TableIdent
        // also covers the prefixed star (sqlparser v0.1.0, ast.go:333-347,1648-1699).
        self.heights.push(4);
        self.parse_clauses(has_where, &mut query)?;
        self.parse_tail(&mut query)?;
        let statement = if self.eat_word("union") {
            let first_union_end = self.tokens[self.pos - 1].end;
            self.union_arms()?;
            Statement::Union { first_union_end }
        } else {
            Statement::Select(query)
        };
        self.eat(&Tok::Semicolon);
        self.expect(&Tok::Eof)?;
        Ok(statement)
    }

    // Select walks through a Where (also for HAVING), GroupBy or Limit
    // to each expression. OrderBy also visits an Order per item
    // (sqlparser v0.1.0, ast.go:333-347,1928-1936,3068-3161).
    fn parse_clauses(&mut self, has_where: bool, query: &mut ParsedQuery) -> Parsed<()> {
        if has_where {
            query.filter = Some(self.parse_expr()?);
            self.heights.wrap(2);
            self.heights.merge();
        }
        if self.eat_keyword(Keyword::Group) {
            query.clause_end = Some(self.tokens[self.pos - 1].end);
            self.expect_keyword(Keyword::By)?;
            query.group_by = self.parse_value_list()?;
            self.heights.wrap(2);
            self.heights.merge();
        }
        // HAVING must be grammatical, but the converter only visits WHERE,
        // GROUP BY and ORDER BY (query/converter.go:257-324 @ v1.32.0).
        if self.eat_word("having") {
            self.parse_expr()?;
            self.heights.wrap(2);
            self.heights.merge();
        }
        Ok(())
    }

    fn parse_tail(&mut self, query: &mut ParsedQuery) -> Parsed<()> {
        if self.eat_keyword(Keyword::Order) {
            query
                .clause_end
                .get_or_insert(self.tokens[self.pos - 1].end);
            self.expect_keyword(Keyword::By)?;
            self.parse_order(Some(&mut query.order_by))?;
            self.heights.wrap(1);
            self.heights.merge();
        }
        if self.eat_keyword(Keyword::Limit) {
            query.has_limit = true;
            let limit = self.pos - 1;
            self.parse_expr()?;
            if self.eat(&Tok::Comma) {
                self.parse_expr()?;
                self.heights.merge();
            } else if self.eat_word("offset") {
                self.tokens[self.pos - 1].spelling = Spelling::Offset;
                self.tokens[limit].spelling = Spelling::ReverseLimit;
                self.parse_expr()?;
                self.heights.merge();
                self.tokens[self.pos - 1].suffix = Suffix::RowCount;
            }
            self.heights.wrap(2);
            self.heights.merge();
        }
        // The final lock clause is syntax only (sqlparser v0.1.0,
        // sql.y:333-345,2717-2728). Visibility reads never acquire a lock
        // (common/persistence/visibility/store/query/converter.go:257-324 @ v1.32.0).
        if self.eat_word("for") {
            self.expect_word("update")?;
        } else if self.eat_word("lock") {
            self.expect_keyword(Keyword::In)?;
            self.expect_word("share")?;
            self.expect_word("mode")?;
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Keyword {
    And,
    Or,
    Not,
    In,
    Between,
    Is,
    Null,
    True,
    False,
    StartsWith,
    Like,
    Regexp,
    Group,
    Order,
    By,
    Asc,
    Desc,
    Limit,
}

impl Keyword {
    fn from_word(word: &str) -> Option<Self> {
        const WORDS: &[(&str, Keyword)] = &[
            ("and", Keyword::And),
            ("or", Keyword::Or),
            ("not", Keyword::Not),
            ("in", Keyword::In),
            ("between", Keyword::Between),
            ("is", Keyword::Is),
            ("null", Keyword::Null),
            ("true", Keyword::True),
            ("false", Keyword::False),
            ("starts_with", Keyword::StartsWith),
            ("like", Keyword::Like),
            ("regexp", Keyword::Regexp),
            // `sqlparser` reads `rlike` as `regexp` (`token.go`, `"rlike": REGEXP`).
            ("rlike", Keyword::Regexp),
            ("group", Keyword::Group),
            ("order", Keyword::Order),
            ("by", Keyword::By),
            ("asc", Keyword::Asc),
            ("desc", Keyword::Desc),
            ("limit", Keyword::Limit),
        ];
        WORDS
            .iter()
            .find(|(text, _)| text.eq_ignore_ascii_case(word))
            .map(|(_, keyword)| *keyword)
    }
}

#[derive(Clone, Debug, PartialEq)]
enum Tok {
    Ident(String),
    Keyword(Keyword),
    Str(String),
    Int(String),
    Float(String),
    Literal {
        raw: String,
        sql: String,
    },
    ListArg,
    Op(&'static str),
    LParen,
    RParen,
    Comma,
    Dot,
    Semicolon,
    /// Reserved words can introduce special syntax but cannot name fields.
    Reserved,
    /// Only comments immediately following SELECT survive SQL formatting.
    Select(String),
    /// Index following the matching END, or EOF if END is missing.
    Case(usize),
    Other(char),
    Eof,
}

#[derive(Clone, Debug)]
struct Spanned {
    tok: Tok,
    /// The token's text as `sqlparser` reports it in `near '<token>'`.
    text: String,
    quoted: bool,
    spelling: Spelling,
    suffix: Suffix,
    end: usize,
}

/// Count from the start of the prefixed statement, including the tokenizer's
/// lookahead (sqlparser v0.1.0, token.go:434-441,868-872).
pub(crate) fn syntax_error_at(offset: usize, end: usize, near: Option<&str>) -> ParseError {
    let position = offset + end + 1;
    match near {
        Some(near) => ParseError(format!("syntax error at position {position} near '{near}'")),
        None => ParseError(format!("syntax error at position {position}")),
    }
}

fn tokenize(input: &str, offset: usize) -> Result<Vec<Spanned>, ParseError> {
    let bytes = input.as_bytes();
    let mut tokens: Vec<Spanned> = Vec::new();
    let mut i = 0;
    let mut positional = 0;
    while i < bytes.len() {
        let ch = input[i..]
            .chars()
            .next()
            .expect("index is on a char boundary");
        // The query arrives trimmed of Unicode space; inside it `sqlparser` skips
        // only these four (`skipBlank`, `token.go:600-606`), so a vertical tab or a
        // no-break space between tokens is a syntax error there and here.
        if matches!(ch, ' ' | '\n' | '\r' | '\t') {
            i += 1;
            continue;
        }
        let start = i;
        // SELECT has a comment list (sqlparser v0.1.0, sql.y:1549-1566,
        // ast.go:1472-1476). All other comments disappear before parsing.
        let rest = &input[i..];
        let comment_end =
            if rest.starts_with('#') || rest.starts_with("--") || rest.starts_with("//") {
                Some(
                    rest.find('\n')
                        .map_or(input.len(), |newline| i + newline + 1),
                )
            } else if let Some(body) = rest.strip_prefix("/*") {
                let close = body
                    .find("*/")
                    .ok_or_else(|| syntax_error_at(offset, input.len(), Some(rest)))?;
                Some(i + 2 + close + 2)
            } else {
                None
            };
        if let Some(end) = comment_end {
            if let Some(Spanned {
                tok: Tok::Select(sql),
                ..
            }) = tokens.last_mut()
            {
                sql.push(' ');
                sql.push_str(&input[i..end]);
            }
            i = end;
            continue;
        }
        // `&&` and `||` are `sqlparser`'s spellings of `AND` and `OR`
        // (`token.go:495-506`); like every operator they carry no token text.
        if rest.starts_with("&&") || rest.starts_with("||") {
            i += 2;
            let tok = Tok::Keyword(if ch == '&' { Keyword::And } else { Keyword::Or });
            tokens.push(Spanned {
                tok,
                text: String::new(),
                quoted: false,
                spelling: Spelling::Default,
                suffix: Suffix::None,
                end: i,
            });
            continue;
        }
        let tok = match ch {
            // sqlparser v0.1.0, token.go:463-475,507-511,627-650,681-698.
            // A malformed quoted number reports just the valid digits scanned.
            'x' | 'X' | 'b' | 'B' if bytes.get(i + 1) == Some(&b'\'') => {
                let hex = ch.eq_ignore_ascii_case(&'x');
                i += 2;
                let digits = i;
                while bytes.get(i).is_some_and(|b| {
                    if hex {
                        b.is_ascii_hexdigit()
                    } else {
                        matches!(b, b'0' | b'1')
                    }
                }) {
                    i += 1;
                }
                let raw = &input[digits..i];
                let closed = bytes.get(i) == Some(&b'\'');
                i += usize::from(closed);
                if !closed || hex && !raw.len().is_multiple_of(2) {
                    return Err(syntax_error_at(offset, i, (!raw.is_empty()).then_some(raw)));
                }
                Tok::Literal {
                    raw: raw.to_owned(),
                    sql: format!("{}'{raw}'", ch.to_ascii_uppercase()),
                }
            }
            '?' => {
                i += 1;
                positional += 1;
                let raw = format!(":v{positional}");
                Tok::Literal {
                    sql: raw.clone(),
                    raw,
                }
            }
            ':' => {
                let list = rest.starts_with("::");
                i += 1 + usize::from(list);
                if !bytes.get(i).is_some_and(is_letter) {
                    return Err(syntax_error_at(offset, i, Some(&input[start..i])));
                }
                while bytes
                    .get(i)
                    .is_some_and(|b| is_letter(b) || b.is_ascii_digit() || *b == b'.')
                {
                    i += 1;
                }
                let raw = input[start..i].to_owned();
                if list {
                    Tok::ListArg
                } else {
                    Tok::Literal {
                        sql: raw.clone(),
                        raw,
                    }
                }
            }
            'a'..='z' | 'A'..='Z' | '_' | '@' => {
                // The fork scans a system variable as one identifier, including
                // dots and quote characters (sqlparser v0.1.0, token.go:478-481,608-624,891-893).
                let system = rest.starts_with("@@");
                while i < bytes.len()
                    && (is_letter(&bytes[i])
                        || bytes[i].is_ascii_digit()
                        || system && system_punctuation(bytes[i]))
                {
                    i += 1;
                }
                let word = &input[start..i];
                let lower = word.to_ascii_lowercase();
                let name = lower.as_str();
                let keyword = Keyword::from_word(name);
                // After a dot, reserved_sql_id and reserved_table_id also
                // admit reserved_keyword. Classify these before pairing CASE
                // with END or attaching comments to SELECT. The remaining
                // special tokens have no identifier production (sqlparser
                // v0.1.0, sql.y:2577-2590,2956-3199, token.go:84-395,615-624).
                let qualified = tokens.last().is_some_and(|t| t.tok == Tok::Dot)
                    && !matches!(
                        name,
                        "_binary"
                            | "all"
                            | "alter"
                            | "analyze"
                            | "boolean"
                            | "cast"
                            | "column"
                            | "constraint"
                            | "extended"
                            | "full"
                            | "group_concat"
                            | "processlist"
                            | "sql_cache"
                            | "sql_no_cache"
                            | "stream"
                    );
                if name == "dual"
                    || NON_RESERVED.contains(name)
                    || qualified && (keyword.is_some() || RESERVED_WORDS.contains(&name))
                {
                    Tok::Ident(lower)
                } else if let Some(keyword) = keyword {
                    Tok::Keyword(keyword)
                } else if name == "select" {
                    Tok::Select(lower)
                } else if RESERVED_WORDS.contains(&name) {
                    Tok::Reserved
                } else {
                    Tok::Ident(word.to_owned())
                }
            }
            '`' => {
                let (name, next) = scan_quoted(input, i, '`', false).ok_or_else(|| {
                    syntax_error_at(offset, input.len(), Some(&input[start + 1..]))
                })?;
                // An empty backquoted name is a lexical error with no token text
                // (`scanLiteralIdentifier`, `token.go:675-677`).
                if name.is_empty() {
                    return Err(syntax_error_at(offset, next, None));
                }
                i = next;
                Tok::Ident(name)
            }
            '\'' | '"' => {
                let (text, next) = scan_quoted(input, i, ch, true).ok_or_else(|| {
                    syntax_error_at(offset, input.len(), Some(&input[start + 1..]))
                })?;
                i = next;
                Tok::Str(text)
            }
            '0'..='9' | '.' if ch != '.' || bytes.get(i + 1).is_some_and(u8::is_ascii_digit) => {
                let number = scan_number(input, &mut i);
                // "A letter cannot immediately follow a number" (`scanNumber`,
                // `token.go:744-747`): `1a` is refused near `'1'`.
                if bytes.get(i).is_some_and(is_letter) {
                    return Err(syntax_error_at(offset, i, Some(&input[start..i])));
                }
                number
            }
            _ => {
                i += ch.len_utf8();
                match ch {
                    '(' => Tok::LParen,
                    ')' => Tok::RParen,
                    ',' => Tok::Comma,
                    '.' => Tok::Dot,
                    ';' => Tok::Semicolon,
                    '+' => Tok::Op("+"),
                    // sqlparser v0.1.0, token.go:531-544.
                    '-' if rest.starts_with("->>") => {
                        i += 2;
                        Tok::Op("->>")
                    }
                    '-' if rest.starts_with("->") => {
                        i += 1;
                        Tok::Op("->")
                    }
                    '-' => Tok::Op("-"),
                    '=' => Tok::Op("="),
                    '!' if bytes.get(i) == Some(&b'=') => {
                        i += 1;
                        Tok::Op("!=")
                    }
                    '!' => Tok::Op("!"),
                    '~' => Tok::Op("~"),
                    '*' => Tok::Op("*"),
                    '/' => Tok::Op("/"),
                    '%' => Tok::Op("%"),
                    '&' => Tok::Op("&"),
                    '|' => Tok::Op("|"),
                    '^' => Tok::Op("^"),
                    '<' | '>' if bytes.get(i) == bytes.get(start) => {
                        i += 1;
                        Tok::Op(if ch == '<' { "<<" } else { ">>" })
                    }
                    '<' => {
                        if input[i..].starts_with("=>") {
                            i += 2;
                            Tok::Op("<=>")
                        } else if bytes.get(i) == Some(&b'=') {
                            i += 1;
                            Tok::Op("<=")
                        } else if bytes.get(i) == Some(&b'>') {
                            i += 1;
                            Tok::Op("!=")
                        } else {
                            Tok::Op("<")
                        }
                    }
                    '>' => {
                        if bytes.get(i) == Some(&b'=') {
                            i += 1;
                            Tok::Op(">=")
                        } else {
                            Tok::Op(">")
                        }
                    }
                    other => Tok::Other(other),
                }
            }
        };
        // `sqlparser` names the token it stopped at by its value: a keyword
        // lowered, a string or name unquoted, and nothing for an operator or
        // punctuation (`Tokenizer.Scan`, `token.go:450-600`).
        let text = match &tok {
            Tok::Str(text) | Tok::Ident(text) | Tok::Literal { raw: text, .. } => text.clone(),
            Tok::Keyword(_) | Tok::Reserved | Tok::Select(_) => {
                input[start..i].to_ascii_lowercase()
            }
            Tok::Op(_) | Tok::LParen | Tok::RParen | Tok::Comma | Tok::Dot | Tok::Semicolon => {
                String::new()
            }
            _ => input[start..i].to_owned(),
        };
        tokens.push(Spanned {
            tok,
            text,
            quoted: ch == '`',
            spelling: Spelling::Default,
            suffix: Suffix::None,
            end: i,
        });
    }
    tokens.push(Spanned {
        tok: Tok::Eof,
        text: String::new(),
        quoted: false,
        spelling: Spelling::Default,
        suffix: Suffix::None,
        end: input.len(),
    });
    // Pair only reserved words. A quoted name or a string can spell END.
    let mut ends = Vec::new();
    let eof = tokens.len() - 1;
    for (index, token) in tokens.iter_mut().enumerate().rev() {
        if token.tok == Tok::Reserved {
            match token.text.as_str() {
                "end" => ends.push(index + 1),
                "case" => token.tok = Tok::Case(ends.pop().unwrap_or(eof)),
                _ => {}
            }
        }
    }
    Ok(tokens)
}

/// Scan a quoted string or backquoted name starting at `start`; a doubled quote is a
/// literal quote, and in strings `\` escapes the next character as MySQL does
/// (`sqltypes.SQLDecodeMap`). Returns `None` when the quote is never closed.
fn scan_quoted(input: &str, start: usize, quote: char, escapes: bool) -> Option<(String, usize)> {
    let mut out = String::new();
    let mut chars = input[start + 1..].char_indices().peekable();
    while let Some((index, ch)) = chars.next() {
        if ch == quote {
            if chars.peek().is_some_and(|(_, next)| *next == quote) {
                chars.next();
                out.push(quote);
                continue;
            }
            return Some((out, start + 1 + index + ch.len_utf8()));
        }
        if escapes && ch == '\\' {
            let (_, escaped) = chars.next()?;
            out.push(match escaped {
                '0' => '\0',
                'b' => '\u{8}',
                'n' => '\n',
                'r' => '\r',
                't' => '\t',
                'Z' => '\u{1a}',
                other => other,
            });
            continue;
        }
        out.push(ch);
    }
    None
}

fn system_punctuation(ch: u8) -> bool {
    matches!(ch, b'.' | b'\'' | b'"' | b'\x60')
}

fn is_letter(b: &u8) -> bool {
    b.is_ascii_alphabetic() || matches!(b, b'_' | b'@')
}

fn scan_number(input: &str, i: &mut usize) -> Tok {
    let bytes = input.as_bytes();
    let start = *i;
    if bytes.get(start) == Some(&b'0') && matches!(bytes.get(start + 1), Some(b'x' | b'X')) {
        *i += 2;
        while bytes.get(*i).is_some_and(u8::is_ascii_hexdigit) {
            *i += 1;
        }
        let raw = input[start..*i].to_owned();
        return Tok::Literal {
            sql: raw.clone(),
            raw,
        };
    }
    let mut float = false;
    while *i < bytes.len() && bytes[*i].is_ascii_digit() {
        *i += 1;
    }
    if *i < bytes.len() && bytes[*i] == b'.' {
        float = true;
        *i += 1;
        while *i < bytes.len() && bytes[*i].is_ascii_digit() {
            *i += 1;
        }
    }
    if *i < bytes.len() && matches!(bytes[*i], b'e' | b'E') {
        let mut j = *i + 1;
        if j < bytes.len() && matches!(bytes[j], b'+' | b'-') {
            j += 1;
        }
        // Even an incomplete exponent belongs to the number. ParseValue
        // rejects it later (sqlparser v0.1.0, token.go:733-748).
        float = true;
        while j < bytes.len() && bytes[j].is_ascii_digit() {
            j += 1;
        }
        *i = j;
    }
    let text = input[start..*i].to_owned();
    if float {
        Tok::Float(text)
    } else {
        Tok::Int(text)
    }
}

// AND and OR are associative even with SQL NULL. A balanced tree
// preserves refusal order and avoids unbounded recursion on conversion
// or drop. Each set bit of count holds one complete run of that size.
#[derive(Default)]
struct Chain {
    count: usize,
    pending: Vec<Expr>,
}

type Combine = fn(Box<Expr>, Box<Expr>) -> Expr;

impl Chain {
    fn push(&mut self, mut right: Box<Expr>, join: Combine) {
        self.count += 1;
        for _ in 0..self.count.trailing_zeros() {
            let left = self.pending.pop().expect("one complete run per carry");
            right = Box::new(join(Box::new(left), right));
        }
        self.pending.push(*right);
    }

    fn finish(&mut self, mut right: Box<Expr>, join: Combine) -> Box<Expr> {
        while let Some(left) = self.pending.pop() {
            right = Box::new(join(Box::new(left), right));
        }
        self.count = 0;
        right
    }
}

struct Parser {
    tokens: Vec<Spanned>,
    pos: usize,
    nesting: usize,
    cases: Vec<(usize, usize, usize)>,
    heights: Heights,
    in_sign: bool,
    offset: usize,
    len: usize,
}

impl Parser {
    fn peek(&self) -> &Tok {
        &self.tokens[self.pos].tok
    }

    fn peek_at(&self, ahead: usize) -> &Tok {
        let index = (self.pos + ahead).min(self.tokens.len() - 1);
        &self.tokens[index].tok
    }

    fn advance(&mut self) {
        if self.pos + 1 < self.tokens.len() {
            self.pos += 1;
        }
    }

    fn eat(&mut self, tok: &Tok) -> bool {
        if self.peek() == tok {
            self.advance();
            true
        } else {
            false
        }
    }

    fn eat_keyword(&mut self, keyword: Keyword) -> bool {
        self.eat(&Tok::Keyword(keyword))
    }

    fn at_word(&self, word: &str) -> bool {
        !self.tokens[self.pos].quoted
            && matches!(self.peek(), Tok::Reserved | Tok::Ident(_))
            && self.tokens[self.pos].text.eq_ignore_ascii_case(word)
    }

    fn eat_word(&mut self, word: &str) -> bool {
        if !self.at_word(word) {
            return false;
        }
        // Non-reserved keywords print without backquotes when the
        // grammar consumes them as keywords (for example SHARE MODE).
        if matches!(self.peek(), Tok::Ident(_)) {
            self.tokens[self.pos].spelling = Spelling::Bare;
        }
        self.advance();
        true
    }

    fn expect(&mut self, tok: &Tok) -> Parsed<()> {
        if self.eat(tok) {
            Ok(())
        } else {
            Err(Failure::Syntax)
        }
    }

    fn expect_keyword(&mut self, keyword: Keyword) -> Parsed<()> {
        self.expect(&Tok::Keyword(keyword))
    }

    fn expect_word(&mut self, word: &str) -> Parsed<()> {
        if self.eat_word(word) {
            Ok(())
        } else {
            Err(Failure::Syntax)
        }
    }

    /// The refusal for the current (unexpected) token.
    fn syntax_error(&self) -> ParseError {
        let token = &self.tokens[self.pos];
        if token.tok == Tok::Eof {
            syntax_error_at(self.offset, self.len, None)
        } else if token.text.is_empty() && !matches!(token.tok, Tok::Str(_)) {
            syntax_error_at(self.offset, token.end, None)
        } else {
            syntax_error_at(self.offset, token.end, Some(&token.text))
        }
    }

    /// Enter one nesting level for the token about to be consumed.
    fn enter(&mut self) -> Parsed<()> {
        self.nesting += 1;
        if self.nesting >= MAX_NESTING {
            return Err(Failure::Nesting);
        }
        Ok(())
    }

    fn nesting_error(&self) -> ParseError {
        let token = &self.tokens[self.pos];
        let position = self.offset + token.end + 1;
        ParseError(if token.text.is_empty() {
            format!("max nesting level reached at position {position}")
        } else {
            format!(
                "max nesting level reached at position {position} near '{}'",
                token.text
            )
        })
    }

    fn leave(&mut self) {
        self.nesting -= 1;
    }

    // One expression frame for both precedence levels. A full expression
    // can recur in every ORDER BY and function argument down to the
    // nesting limit, even when there is no boolean operator.
    fn parse_expr(&mut self) -> Parsed<Box<Expr>> {
        let mut and = Chain::default();
        let mut or = Chain::default();
        loop {
            let term = self.parse_predicate()?;
            // The SQL tree is left associative at each precedence even
            // though Chain balances the representation used by conversion.
            if and.count != 0 {
                self.heights.binary();
            }
            if self.eat_keyword(Keyword::And) {
                and.push(term, Expr::And);
                continue;
            }
            let conjunction = and.finish(term, Expr::And);
            if or.count != 0 {
                self.heights.binary();
            }
            if !self.eat_keyword(Keyword::Or) {
                return Ok(or.finish(conjunction, Expr::Or));
            }
            or.push(conjunction, Expr::Or);
        }
    }

    fn parse_predicate(&mut self) -> Parsed<Box<Expr>> {
        if self.peek() == &Tok::Keyword(Keyword::Not) {
            self.enter()?;
            self.advance();
            let inner = self.parse_predicate()?;
            self.leave();
            self.heights.wrap(1);
            return Ok(Box::new(Expr::Not(inner)));
        }
        let predicate = self.parse_condition()?;
        self.parse_is_suffixes(predicate)
    }

    fn parse_is_suffixes(&mut self, mut predicate: Box<Expr>) -> Parsed<Box<Expr>> {
        // IS binds more tightly than NOT and can follow any condition
        // (sqlparser v0.1.0, sql.y:132-136,1903-1937). Only the outer
        // IS needs its operand. Conversion rejects an inner predicate by
        // node type before inspecting its children or the outer suffix
        // (common/persistence/visibility/store/query/converter.go:467-493 @ v1.32.0).
        while self.eat_keyword(Keyword::Is) {
            self.heights.wrap(1);
            predicate = Box::new(Expr::Is {
                left: Box::new(predicate.into_value()),
                suffix: self.is_suffix()?,
            });
        }
        Ok(predicate)
    }

    fn parse_condition(&mut self) -> Parsed<Box<Expr>> {
        // DEFAULT is a complete expression, so it can appear inside a
        // tuple but cannot directly follow a comparison (sqlparser v0.1.0,
        // sql.y:1936-1949, ast.go:3019-3024).
        if self.eat_word("default") {
            return self.parse_default();
        }
        if self.eat_word("exists") {
            return self.parse_exists();
        }
        if self.peek() == &Tok::LParen && !self.paren_opens_value() {
            self.enter()?;
            self.advance();
            let inner = self.parse_expr()?;
            self.expect(&Tok::RParen)?;
            self.leave();
            self.heights.wrap(1);
            return Ok(Box::new(Expr::Paren(inner)));
        }
        let left = self.parse_value()?;
        let op = match self.peek() {
            Tok::Op("=") => ComparisonOp::Eq,
            Tok::Op("!=") => ComparisonOp::Ne,
            Tok::Op("<") => ComparisonOp::Lt,
            Tok::Op(">") => ComparisonOp::Gt,
            Tok::Op("<=") => ComparisonOp::Le,
            Tok::Op(">=") => ComparisonOp::Ge,
            Tok::Op("<=>") => ComparisonOp::NullSafeEq,
            Tok::Keyword(Keyword::In) => ComparisonOp::In,
            Tok::Keyword(Keyword::Like) => ComparisonOp::Like,
            Tok::Keyword(Keyword::Regexp) => ComparisonOp::Regexp,
            Tok::Keyword(Keyword::StartsWith) => ComparisonOp::StartsWith,
            Tok::Keyword(Keyword::Between) => {
                self.advance();
                return self.parse_range(left, false);
            }
            Tok::Keyword(Keyword::Not) => {
                let op = match self.peek_at(1) {
                    Tok::Keyword(Keyword::In) => ComparisonOp::NotIn,
                    Tok::Keyword(Keyword::Like) => ComparisonOp::NotLike,
                    Tok::Keyword(Keyword::Regexp) => ComparisonOp::NotRegexp,
                    Tok::Keyword(Keyword::StartsWith) => ComparisonOp::NotStartsWith,
                    Tok::Keyword(Keyword::Between) => {
                        self.advance();
                        self.advance();
                        return self.parse_range(left, true);
                    }
                    _ => {
                        self.advance();
                        return Err(Failure::Syntax);
                    }
                };
                self.advance();
                op
            }
            _ => return Ok(Box::new(Expr::Value(left))),
        };
        self.advance();
        let right = if matches!(op, ComparisonOp::In | ComparisonOp::NotIn) {
            if self.eat(&Tok::ListArg) {
                self.heights.push(0);
                Box::new(Value::Unsupported("sqlparser.ListArg"))
            } else {
                self.parse_parenthesised(true)?
            }
        } else {
            self.parse_value()?
        };
        if matches!(op, ComparisonOp::Like | ComparisonOp::NotLike) && self.eat_word("escape") {
            self.parse_value()?;
            self.heights.merge();
        }
        self.heights.binary();
        Ok(Box::new(Expr::Comparison { left, op, right }))
    }

    fn is_suffix(&mut self) -> Parsed<IsSuffix> {
        let negated = self.eat_keyword(Keyword::Not);
        let suffix = match (self.peek(), negated) {
            (Tok::Keyword(Keyword::Null), false) => IsSuffix::Null,
            (Tok::Keyword(Keyword::Null), true) => IsSuffix::NotNull,
            (Tok::Keyword(Keyword::True), false) => IsSuffix::True,
            (Tok::Keyword(Keyword::True), true) => IsSuffix::NotTrue,
            (Tok::Keyword(Keyword::False), false) => IsSuffix::False,
            (Tok::Keyword(Keyword::False), true) => IsSuffix::NotFalse,
            _ => return Err(Failure::Syntax),
        };
        self.advance();
        Ok(suffix)
    }

    fn parse_default(&mut self) -> Parsed<Box<Expr>> {
        if self.peek() == &Tok::LParen {
            self.tokens[self.pos].spelling = Spelling::Attached;
            self.open()?;
            if !self.plain_id() {
                return Err(Failure::Syntax);
            }
            self.tokens[self.pos].spelling = Spelling::Bare;
            self.advance();
            self.close()?;
        }
        self.heights.push(0);
        let left = Box::new(Value::Unsupported("*sqlparser.Default"));
        Ok(Box::new(Expr::Value(left)))
    }

    fn parse_exists(&mut self) -> Parsed<Box<Expr>> {
        self.open()?;
        self.parse_select()?;
        self.close()?;
        self.heights.wrap(2); // ExistsExpr → Subquery → Select
        let value = Value::Unsupported("*sqlparser.ExistsExpr");
        Ok(Box::new(Expr::Value(Box::new(value))))
    }

    fn parse_range(&mut self, left: Box<Value>, negated: bool) -> Parsed<Box<Expr>> {
        let from = self.parse_value()?;
        self.expect_keyword(Keyword::And)?;
        let to = self.parse_value()?;
        self.heights.merge();
        self.heights.binary();
        Ok(Box::new(Expr::Range {
            left,
            negated,
            from,
            to,
        }))
    }

    /// A following operator or COLLATE needs a value on its left, even
    /// when the parentheses could also group a condition (sqlparser
    /// v0.1.0, sql.y:2183-2186).
    fn paren_opens_value(&self) -> bool {
        let mut depth = 0usize;
        if self.starts_select(self.pos + 1) {
            return true;
        }
        for (index, token) in self.tokens[self.pos..].iter().enumerate() {
            match token.tok {
                Tok::LParen => depth += 1,
                Tok::RParen => {
                    depth -= 1;
                    if depth == 0 {
                        let next = &self.tokens[self.pos + index + 1];
                        return matches!(
                            next.tok,
                            Tok::Op(_)
                                | Tok::Keyword(
                                    Keyword::In
                                        | Keyword::Like
                                        | Keyword::Regexp
                                        | Keyword::StartsWith
                                        | Keyword::Not
                                        | Keyword::Between
                                        | Keyword::Is
                                )
                        ) || (next.tok == Tok::Reserved && next.text == "collate");
                    }
                }
                Tok::Comma if depth == 1 => return true,
                Tok::Eof => return false,
                _ => {}
            }
        }
        false
    }

    fn parse_value_list(&mut self) -> Parsed<Vec<Value>> {
        let mut values = Vec::new();
        loop {
            self.parse_expr()?.append_value(&mut values);
            if values.len() > 1 {
                self.heights.merge();
            }
            if !self.eat(&Tok::Comma) {
                break;
            }
        }
        Ok(values)
    }

    /// `( value, … )`; a single value outside an `IN` list is a parenthesised value.
    fn parse_parenthesised(&mut self, list: bool) -> Parsed<Box<Value>> {
        self.open()?;
        if self.starts_select(self.pos) {
            self.parse_select()?;
            self.close()?;
            self.heights.wrap(1);
            return Ok(Box::new(Value::Unsupported("*sqlparser.Subquery")));
        }
        self.parse_tuple(list)
    }

    fn parse_tuple(&mut self, list: bool) -> Parsed<Box<Value>> {
        let values = self.parse_value_list()?;
        self.close()?;
        if !list && values.len() == 1 {
            self.heights.wrap(1);
            let value = values.into_iter().next().expect("one value");
            return Ok(Box::new(Value::Paren(Box::new(value))));
        }
        // ValTuple walks through Exprs even for IN (1) (ast.go:2482-2484).
        self.heights.wrap(2);
        Ok(Box::new(Value::Tuple(values)))
    }

    fn parse_value(&mut self) -> Parsed<Box<Value>> {
        let mut value = self.parse_operand()?;
        let mut pending = Vec::new();
        while let Some(precedence) = self.arithmetic_precedence() {
            self.heights.reduce(&mut pending, precedence);
            pending.push(precedence);
            if self.at_word("mod") {
                self.tokens[self.pos].spelling = Spelling::Modulo;
            }
            self.advance();
            self.parse_operand()?;
            *value = Value::Unsupported("*sqlparser.BinaryExpr");
        }
        self.heights.reduce(&mut pending, 0);
        Ok(value)
    }

    // The height of a * b + c * d differs from that of a + b + c + d.
    // Reduce equal precedence left to right. Only strictly increasing
    // precedence can remain pending (sqlparser v0.1.0, sql.y:137-142).
    fn arithmetic_precedence(&self) -> Option<u8> {
        Some(match self.peek() {
            Tok::Op("|") => 1,
            Tok::Op("&") => 2,
            Tok::Op("<<" | ">>") => 3,
            Tok::Op("+" | "-") => 4,
            Tok::Op("*" | "/" | "%") => 5,
            Tok::Op("^") => 6,
            _ if self.at_word("div") || self.at_word("mod") => 5,
            _ => return None,
        })
    }

    // COLLATE binds more tightly than a sign. Extraction accepts only a
    // column and a literal (sqlparser v0.1.0, sql.y:143-145,2175-2186,2591-2623).
    fn parse_operand(&mut self) -> Parsed<Box<Value>> {
        let mut value = self.parse_atom()?;
        self.postfix(&mut value)?;
        Ok(value)
    }

    fn postfix(&mut self, value: &mut Value) -> Parsed<()> {
        if matches!(*value, Value::Column(_)) && matches!(self.peek(), Tok::Op("->" | "->>")) {
            self.advance();
            if !matches!(
                self.peek(),
                Tok::Str(_)
                    | Tok::Int(_)
                    | Tok::Float(_)
                    | Tok::Literal { .. }
                    | Tok::Keyword(Keyword::Null)
            ) {
                return Err(Failure::Syntax);
            }
            self.advance();
            self.heights.wrap(1);
            *value = Value::Unsupported("*sqlparser.BinaryExpr");
        }
        while self.eat_word("collate") {
            self.charset()?;
            self.heights.wrap(1);
            *value = Value::Unsupported("*sqlparser.CollateExpr");
        }
        Ok(())
    }

    // The charset productions take ID, which excludes unquoted
    // non-reserved keywords accepted by sql_id (sqlparser v0.1.0,
    // sql.y:982-993,2468-2476,2483-2490,2956-2964).
    fn plain_id(&self) -> bool {
        let token = &self.tokens[self.pos];
        matches!(token.tok, Tok::Ident(_))
            && (token.quoted || !NON_RESERVED.contains(token.text.as_str()))
    }

    fn charset(&mut self) -> Parsed<()> {
        if !self.plain_id() && !matches!(self.peek(), Tok::Str(_)) {
            return Err(Failure::Syntax);
        }
        self.tokens[self.pos].spelling = Spelling::Bare;
        self.advance();
        Ok(())
    }

    fn parse_atom(&mut self) -> Parsed<Box<Value>> {
        match self.peek() {
            Tok::LParen => self.parse_parenthesised(false),
            Tok::Ident(_)
                if self.peek_at(1) == &Tok::Dot
                    && matches!(self.peek_at(2), Tok::Ident(_))
                    && self.peek_at(3) == &Tok::LParen =>
            {
                self.pos += 3;
                self.parse_call("qualified")
            }
            Tok::Ident(_) if self.peek_at(1) == &Tok::LParen => {
                self.advance();
                self.parse_call("")
            }
            Tok::Case(end) => Ok(self.defer_case(*end)),
            Tok::Reserved if self.at_word("interval") => self.parse_interval(),
            Tok::Reserved if self.at_word("binary") => self.parse_unary("binary "),
            Tok::Reserved if self.at_word("_binary") => self.parse_unary("_binary "),
            Tok::Reserved => self.parse_reserved(),
            Tok::Op(op @ ("-" | "+" | "!" | "~")) => self.parse_unary(op),
            _ => self.parse_leaf(),
        }
    }

    fn defer_case(&mut self, end: usize) -> Box<Value> {
        self.cases
            .push((self.pos + 1, self.nesting, self.heights.begin_case()));
        self.pos = end;
        Box::new(Value::Unsupported("*sqlparser.CaseExpr"))
    }

    // CASE never charges nesting (sqlparser v0.1.0, sql.y:2369-2372).
    // Use a work list with the original depth and keep the earliest error,
    // including one inside a skipped body. A sign needs the bodies in its
    // operand checked before it can print them.
    fn check_cases(&mut self, base: usize) -> Parsed<()> {
        let mut first = self.pos;
        let depth = self.nesting;
        let mut result = Ok(());
        while self.cases.len() > base {
            let (start, nesting, slot) = self.cases.pop().expect("pending CASE");
            self.pos = start;
            self.nesting = nesting;
            match self.case_body() {
                Ok(()) => self.heights.finish_case(slot),
                Err(error) if self.pos <= first => {
                    first = self.pos;
                    result = Err(error);
                }
                Err(_) => {}
            }
        }
        self.pos = first;
        self.nesting = depth;
        result
    }

    fn case_body(&mut self) -> Parsed<()> {
        if self.at_word("when") {
            self.heights.push(0);
        } else {
            self.parse_expr()?;
        }
        self.expect_word("when")?;
        loop {
            self.parse_expr()?;
            self.expect_word("then")?;
            self.parse_expr()?;
            // WHEN adds an edge absent from the base and ELSE paths
            // (sqlparser v0.1.0, ast.go:2989-3003,3045-3053).
            self.heights.binary();
            self.heights.merge();
            if !self.eat_word("when") {
                break;
            }
        }
        if self.eat_word("else") {
            self.parse_expr()?;
            self.heights.merge();
        }
        self.expect_word("end")
    }

    fn parse_interval(&mut self) -> Parsed<Box<Value>> {
        // The unit is an identifier outside the value (sql.y:2273-2288).
        self.enter()?;
        self.advance();
        self.parse_value()?;
        self.tokens[self.pos].spelling = Spelling::Bare;
        self.identifier()?;
        self.leave();
        self.heights.wrap(1);
        Ok(Box::new(Value::Unsupported("*sqlparser.IntervalExpr")))
    }

    fn parse_leaf(&mut self) -> Parsed<Box<Value>> {
        let value = match self.peek().clone() {
            Tok::Literal { raw, sql } => Value::Literal { raw, sql },
            Tok::Str(text) => Value::Str(text),
            Tok::Int(text) => Value::Int(text),
            Tok::Float(text) => Value::Float(text),
            Tok::Keyword(Keyword::True) => Value::Bool(true),
            Tok::Keyword(Keyword::False) => Value::Bool(false),
            Tok::Keyword(Keyword::Null) => Value::Null,
            Tok::Ident(_) => {
                let start = self.pos;
                self.column_name()?;
                let sql = signed_sql(&self.tokens[start..self.pos]);
                let name = sql.replace('`', "");
                return Ok(Box::new(Value::Column(Column { name, sql })));
            }
            _ => return Err(Failure::Syntax),
        };
        self.advance();
        self.heights.push(0);
        Ok(Box::new(value))
    }

    fn parse_unary(&mut self, op: &'static str) -> Parsed<Box<Value>> {
        self.enter()?;
        let start = self.pos;
        let base = self.cases.len();
        // Only the outermost sign can reach conversion. Keeping one flat
        // spelling avoids formatting every nested CASE or unary prefix again
        // (common/persistence/visibility/store/query/converter.go:544-559 @ v1.32.0).
        let print = !self.in_sign && matches!(op, "+" | "-");
        self.in_sign |= print;
        self.advance();
        let operand = self.parse_operand();
        if print {
            let checked = self.check_cases(base);
            self.in_sign = false;
            checked?;
        }
        self.leave();
        Ok(self.finish_unary(start, op, operand?, print))
    }

    fn finish_unary(
        &mut self,
        start: usize,
        op: &'static str,
        operand: Box<Value>,
        print: bool,
    ) -> Box<Value> {
        // Adjacent signs fold only on integers (sqlparser v0.1.0,
        // sql.y:2211-2248). Preserve that spelling inside a larger operand.
        if matches!(op, "+" | "-")
            && let Value::Int(digits) = *operand
        {
            let folded = if op == "+" {
                digits
            } else if let Some(positive) = digits.strip_prefix('-') {
                positive.to_owned()
            } else {
                format!("-{digits}")
            };
            self.tokens[start].spelling = Spelling::Skip;
            self.tokens[self.pos - 1].spelling = if folded.starts_with('-') {
                Spelling::Negative
            } else {
                Spelling::Default
            };
            return Box::new(Value::Int(folded));
        }
        self.heights.wrap(1);
        self.tokens[start].spelling = if matches!(*operand, Value::Unary { .. }) {
            Spelling::NestedUnary
        } else {
            Spelling::Unary
        };
        if print && !matches!(*operand, Value::Float(_) | Value::Literal { .. }) {
            let sql = signed_sql(&self.tokens[start..self.pos]);
            return Box::new(Value::InvalidSign(sql));
        }
        Box::new(Value::Unary { op, operand })
    }
}

// SQL syntax parsed only to determine the converter's refusal. Each nested
// SELECT or call consumes a parenthesis under the same nesting budget as an
// ordinary value. None of its fields can affect resolution or division scope.
impl Parser {
    fn open(&mut self) -> Parsed<()> {
        if self.peek() != &Tok::LParen {
            return Err(Failure::Syntax);
        }
        self.enter()?;
        self.advance();
        Ok(())
    }

    fn close(&mut self) -> Parsed<()> {
        self.expect(&Tok::RParen)?;
        self.leave();
        Ok(())
    }

    fn identifier(&mut self) -> Parsed<()> {
        if !matches!(self.peek(), Tok::Ident(_)) {
            return Err(Failure::Syntax);
        }
        self.advance();
        Ok(())
    }

    // A column may have both a database and a table qualifier
    // (sqlparser v0.1.0, sql.y:1867-1876,2577-2590).
    fn column_name(&mut self) -> Parsed<()> {
        // Even an unqualified ColName visits its empty TableName and
        // TableIdent (sqlparser v0.1.0, ast.go:1758-1764,2439-2448).
        self.heights.push(2);
        self.table_name()?;
        if self.eat(&Tok::Dot) {
            self.identifier()?;
        }
        Ok(())
    }

    fn table_name(&mut self) -> Parsed<()> {
        self.identifier()?;
        if self.eat(&Tok::Dot) {
            self.identifier()?;
        }
        Ok(())
    }

    // GROUP_CONCAT needs the SQL spelling only. Keep conversion of
    // the boxed expression out of the recursive ORDER BY frame.
    fn parse_order(&mut self, mut columns: Option<&mut Vec<Value>>) -> Parsed<()> {
        self.heights.push(0);
        loop {
            let start = self.pos;
            let expr = self.parse_expr()?;
            self.heights.merge();
            self.order_direction(start, &expr);
            if let Some(out) = &mut columns {
                expr.append_value(out);
            }
            if !self.eat(&Tok::Comma) {
                break;
            }
        }
        self.heights.wrap(2);
        Ok(())
    }

    fn order_direction(&mut self, start: usize, expr: &Expr) {
        // NULL and RAND() omit even an explicit direction in diagnostic
        // SQL (sqlparser v0.1.0, ast.go:3111-3124).
        let end = self.pos - 1;
        let explicit = self.eat_keyword(Keyword::Asc) || self.eat_keyword(Keyword::Desc);
        let name = if self.tokens[start + 1].tok == Tok::Dot {
            start + 2
        } else {
            start
        };
        if let Expr::Value(value) = expr
            && (matches!(**value, Value::Null)
                || (matches!(**value, Value::Func)
                    && self.tokens[name].text.eq_ignore_ascii_case("rand")))
        {
            if explicit {
                self.tokens[self.pos - 1].spelling = Spelling::Skip;
            }
        } else if !explicit {
            self.tokens[end].suffix = Suffix::Asc;
        }
    }

    // SELECT and function arguments accept table.* and schema.table.*
    // (sql.y:1632-1648). A qualified star elsewhere is still a syntax error.
    fn eat_star(&mut self) -> bool {
        if self.eat(&Tok::Op("*")) {
            return true;
        }
        if matches!(self.peek(), Tok::Ident(_)) && self.peek_at(1) == &Tok::Dot {
            if self.peek_at(2) == &Tok::Op("*") {
                self.pos += 3;
                return true;
            }
            if matches!(self.peek_at(2), Tok::Ident(_))
                && self.peek_at(3) == &Tok::Dot
                && self.peek_at(4) == &Tok::Op("*")
            {
                self.pos += 5;
                return true;
            }
        }
        false
    }

    fn select_items(&mut self) -> Parsed<()> {
        // SelectExprs visits each AliasedExpr or StarExpr separately
        // (sqlparser v0.1.0, ast.go:1494-1502,1526-1534,1550-1559).
        self.heights.push(0);
        loop {
            if self.eat_star() {
                self.heights.push(2);
            } else {
                self.parse_expr()?;
                self.alias(false)?;
                self.heights.wrap(1);
            }
            self.heights.merge();
            if !self.eat(&Tok::Comma) {
                break;
            }
        }
        self.heights.wrap(1);
        Ok(())
    }

    fn alias(&mut self, required: bool) -> Parsed<()> {
        let explicit = self.eat_word("as");
        if !required && !explicit && !matches!(self.peek(), Tok::Ident(_) | Tok::Str(_)) {
            return Ok(());
        }
        if explicit {
            self.tokens[self.pos - 1].spelling = Spelling::Skip;
        }
        self.tokens[self.pos].spelling = Spelling::Alias;
        if !required && matches!(self.peek(), Tok::Str(_)) {
            self.advance();
            return Ok(());
        }
        self.identifier()
    }

    // Each leading openb around a SELECT must close a left UNION arm
    // (sqlparser v0.1.0, sql.y:333-345,364-383). In ((SELECT 1) + 1)
    // the inner close ends a scalar subquery. Leave the enclosing expression
    // to the tuple parser so a subsequent UNION fails at its own token.
    fn starts_select(&self, start: usize) -> bool {
        let tokens = &self.tokens[start..];
        let mut leading = tokens.iter().take_while(|t| t.tok == Tok::LParen).count();
        if !matches!(tokens[leading].tok, Tok::Select(_)) {
            return false;
        }
        if leading == 0 {
            return true;
        }
        let mut depth = leading;
        for (index, token) in tokens.iter().enumerate().skip(leading) {
            match token.tok {
                Tok::LParen => depth += 1,
                Tok::RParen => {
                    if depth == leading {
                        let next = &tokens[index + 1];
                        if next.tok != Tok::Reserved || next.text != "union" {
                            return false;
                        }
                        leading -= 1;
                        if leading == 0 {
                            return true;
                        }
                    }
                    depth -= 1;
                }
                _ => {}
            }
        }
        false
    }

    fn parse_select(&mut self) -> Parsed<()> {
        // A parenthesised left arm needs UNION. Its right arm can also
        // have parentheses, followed by clauses on the whole UNION
        // (sqlparser v0.1.0, sql.y:333-380,1568-1611). Flat arms use no stack.
        if self.peek() == &Tok::LParen {
            self.select_arm()?;
            self.expect_word("union")?;
        } else {
            self.base_select(true)?;
            if !self.eat_word("union") {
                return Ok(());
            }
        }
        self.union_arms()
    }

    // The first UNION has been consumed. Each subsequent UNION adds
    // an edge to the entire left side, including the prefixed SELECT
    // (sqlparser v0.1.0, sql.y:342-345, ast.go:458-467).
    fn union_arms(&mut self) -> Parsed<()> {
        loop {
            if !self.eat_word("all") {
                self.eat_word("distinct");
            }
            if self.peek() == &Tok::LParen {
                self.select_arm()?;
            } else {
                self.base_select(false)?;
            }
            self.heights.binary();
            self.heights.push(0);
            self.parse_tail(&mut ParsedQuery::default())?;
            self.heights.discard_union_tail();
            if !self.eat_word("union") {
                return Ok(());
            }
        }
    }

    fn select_arm(&mut self) -> Parsed<()> {
        self.open()?;
        self.parse_select()?;
        self.heights.wrap(1); // ParenSelect
        self.close()
    }

    fn base_select(&mut self, standalone: bool) -> Parsed<()> {
        if !matches!(self.peek(), Tok::Select(_)) {
            return Err(Failure::Syntax);
        }
        self.advance();
        if !self.eat_word("sql_cache") {
            self.eat_word("sql_no_cache");
        }
        // NEXT is a select_statement, so only parentheses allow it on
        // the right of UNION (sqlparser v0.1.0, sql.y:346-349,374-383).
        if standalone && self.eat_word("next") {
            self.heights.push(4);
            return self.next_value();
        }
        self.eat_word("distinct");
        self.eat_word("straight_join");
        self.select_items()?;
        if self.eat_word("from") {
            self.parse_tables()?;
        } else {
            self.tokens[self.pos - 1].suffix = Suffix::FromDual;
            self.heights.push(3);
        }
        self.heights.binary();
        let has_where = self.eat_word("where");
        let mut query = ParsedQuery::default();
        self.parse_clauses(has_where, &mut query)?;
        if standalone {
            self.parse_tail(&mut query)?;
        }
        Ok(())
    }

    // NEXT VALUE abbreviates NEXT 1 VALUES, and FOR prints as FROM
    // (sqlparser v0.1.0, sql.y:2625-2643,2890-2892, ast.go:1567-1569).
    fn next_value(&mut self) -> Parsed<()> {
        match self.peek() {
            Tok::Ident(word) if word.eq_ignore_ascii_case("value") => {
                self.tokens[self.pos].spelling = Spelling::NextOne;
                self.advance();
            }
            Tok::Ident(_) => return Err(Failure::NextValue),
            Tok::Int(_) => {
                self.advance();
                self.expect_word("values")?;
            }
            Tok::Literal { raw, .. } if raw.starts_with(':') => {
                self.advance();
                self.expect_word("values")?;
            }
            _ => return Err(Failure::Syntax),
        }
        if self.eat_word("for") {
            self.tokens[self.pos - 1].spelling = Spelling::From;
        } else {
            self.expect_word("from")?;
        }
        self.table_name()
    }

    fn parse_tables(&mut self) -> Parsed<()> {
        // LEFT/RIGHT JOIN take a table reference on the right, so several
        // conditions can be pending without another open parenthesis.
        // Their left heights wait on the heap until ON or USING closes
        // the corresponding join (sqlparser v0.1.0, sql.y:1744-1778,1805-1855).
        self.heights.push(0);
        self.table_factor()?;
        let mut pending = 0;
        loop {
            if let Some(join) = self.join()? {
                self.table_factor()?;
                match join {
                    Join::Outer => {
                        pending += 1;
                        continue;
                    }
                    Join::Inner if self.at_word("using") => self.join_condition()?,
                    Join::Inner | Join::Straight if self.at_word("on") => self.join_condition()?,
                    _ => {}
                }
                self.heights.binary();
            } else if pending > 0 {
                self.join_condition()?;
                self.heights.binary();
                pending -= 1;
            } else {
                self.heights.merge();
                if !self.eat(&Tok::Comma) {
                    self.heights.wrap(1); // TableExprs
                    return Ok(());
                }
                self.table_factor()?;
            }
        }
    }

    fn join(&mut self) -> Parsed<Option<Join>> {
        if self.eat_word("straight_join") {
            return Ok(Some(Join::Straight));
        }
        let natural = self.eat_word("natural");
        let outer = self.eat_word("left") || self.eat_word("right");
        if outer {
            if self.eat_word("outer") {
                self.tokens[self.pos - 1].spelling = Spelling::Skip;
            }
        } else if !natural {
            if self.eat_word("inner") || self.eat_word("cross") {
                self.tokens[self.pos - 1].spelling = Spelling::Skip;
            } else if !self.at_word("join") {
                return Ok(None);
            }
        }
        self.expect_word("join")?;
        Ok(Some(if natural {
            Join::Natural
        } else if outer {
            Join::Outer
        } else {
            Join::Inner
        }))
    }

    fn join_condition(&mut self) -> Parsed<()> {
        if self.eat_word("on") {
            self.parse_expr()?;
        } else {
            // USING uses literal parentheses, unlike index hints which
            // use openb and closeb (sqlparser v0.1.0, sql.y:1765,1877-1892).
            self.expect_word("using")?;
            self.expect(&Tok::LParen)?;
            self.identifiers()?;
            self.expect(&Tok::RParen)?;
            self.heights.push(1); // Columns → ColIdent
        }
        // JoinCondition is a child alongside both tables (ast.go:1819-1827,1851-1860).
        self.heights.wrap(1);
        self.heights.merge();
        Ok(())
    }

    fn identifiers(&mut self) -> Parsed<()> {
        self.identifier()?;
        while self.eat(&Tok::Comma) {
            self.identifier()?;
        }
        Ok(())
    }

    fn table_factor(&mut self) -> Parsed<()> {
        // A derived SELECT requires an alias. Parenthesised table
        // references cannot have one (sqlparser v0.1.0, sql.y:1693-1715).
        if self.peek() == &Tok::LParen {
            self.open()?;
            if self.starts_select(self.pos) {
                self.parse_select()?;
                self.heights.wrap(2); // AliasedTableExpr → Subquery → Select
                self.close()?;
                return self.alias(true);
            }
            self.parse_tables()?;
            self.heights.wrap(1); // ParenTableExpr
            return self.close();
        }
        self.table_name()?;
        self.heights.push(2); // AliasedTableExpr → TableName → TableIdent
        // PARTITION by itself is a valid alias (sqlparser v0.1.0,
        // sql.y:1707-1715,1727-1736,1785-1803).
        if self.peek_at(1) == &Tok::LParen && self.eat_word("partition") {
            self.open()?;
            self.identifiers()?;
            self.close()?;
        }
        self.alias(false)?;
        if self.eat_word("use") || self.eat_word("ignore") || self.eat_word("force") {
            self.expect_word("index")?;
            self.open()?;
            self.identifiers()?;
            self.close()?;
        }
        Ok(())
    }

    // Reserved calls have individual grammars and node types. Treating all
    // of them as identifiers would also accept invalid arities or arguments
    // (github.com/temporalio/sqlparser v0.1.0, sql.y:2298-2448).
    fn parse_reserved(&mut self) -> Parsed<Box<Value>> {
        let name = self.tokens[self.pos].text.clone();
        match name.as_str() {
            "current_timestamp" | "current_date" | "current_time" | "localtime"
            | "localtimestamp" | "utc_time" | "utc_date" | "utc_timestamp" => {
                self.advance();
                if self.peek() == &Tok::LParen {
                    self.tokens[self.pos].spelling = Spelling::Attached;
                    self.open()?;
                    self.close()?;
                } else {
                    self.tokens[self.pos - 1].spelling = Spelling::Clock;
                }
                self.heights.push(1);
                Ok(Box::new(Value::Func))
            }
            "database" | "if" | "left" | "right" | "mod" | "replace" | "group_concat"
            | "values" | "substr" | "substring" | "convert" | "cast" | "match" => {
                self.advance();
                self.parse_call(&name)
            }
            _ => Err(Failure::Syntax),
        }
    }

    fn parse_call(&mut self, name: &str) -> Parsed<Box<Value>> {
        self.tokens[self.pos - 1].spelling = match name {
            "cast" => Spelling::Convert,
            "substring" => Spelling::Substr,
            _ => Spelling::Bare,
        };
        self.tokens[self.pos].spelling = Spelling::Attached;
        self.open()?;
        // Only the node type survives for special functions. Keep a
        // pointer here so each nested call avoids a full Value on the stack.
        let node = match name {
            "values" => {
                self.column_name()?;
                "*sqlparser.ValuesFuncExpr"
            }
            "substr" | "substring" => {
                self.parse_substr()?;
                "*sqlparser.SubstrExpr"
            }
            "convert" | "cast" => self.parse_conversion(name)?,
            "group_concat" => {
                self.parse_concat()?;
                "*sqlparser.GroupConcatExpr"
            }
            "match" => {
                self.parse_match()?;
                "*sqlparser.MatchExpr"
            }
            _ => {
                if !matches!(name, "" | "qualified" | "database") || self.peek() != &Tok::RParen {
                    if name.is_empty() {
                        self.eat_word("distinct");
                    }
                    self.select_items()?;
                } else {
                    self.heights.push(0);
                }
                self.heights.wrap(1);
                self.close()?;
                return Ok(Box::new(Value::Func));
            }
        };
        self.heights.wrap(1);
        self.close()?;
        Ok(Box::new(Value::Unsupported(node)))
    }

    fn parse_substr(&mut self) -> Parsed<()> {
        self.column_name()?;
        if self.eat_word("from") {
            self.tokens[self.pos - 1].spelling = Spelling::Comma;
            self.parse_value()?;
            self.heights.merge();
            self.expect_word("for")?;
            self.tokens[self.pos - 1].spelling = Spelling::Comma;
            self.parse_value()?;
            self.heights.merge();
        } else {
            self.expect(&Tok::Comma)?;
            self.parse_value()?;
            self.heights.merge();
            if self.eat(&Tok::Comma) {
                self.parse_value()?;
                self.heights.merge();
            }
        }
        Ok(())
    }

    fn parse_conversion(&mut self, name: &str) -> Parsed<&'static str> {
        self.parse_expr()?;
        if name == "convert" && self.eat_word("using") {
            self.charset()?;
            Ok("*sqlparser.ConvertUsingExpr")
        } else {
            if name == "convert" {
                self.expect(&Tok::Comma)?;
            } else {
                self.expect_word("as")?;
                self.tokens[self.pos - 1].spelling = Spelling::Comma;
            }
            self.convert_type()?;
            Ok("*sqlparser.ConvertExpr")
        }
    }

    fn parse_concat(&mut self) -> Parsed<()> {
        self.eat_word("distinct");
        self.select_items()?;
        if self.eat_keyword(Keyword::Order) {
            self.expect_keyword(Keyword::By)?;
            self.parse_order(None)?;
            self.heights.merge();
        }
        if self.eat_word("separator") {
            if !matches!(self.peek(), Tok::Str(_)) {
                return Err(Failure::Syntax);
            }
            self.tokens[self.pos].spelling = Spelling::Separator;
            self.advance();
        }
        Ok(())
    }

    fn parse_match(&mut self) -> Parsed<()> {
        self.select_items()?;
        self.close()?;
        self.expect_word("against")?;
        self.open()?;
        self.parse_value()?;
        self.heights.merge();
        // BOOLEAN MODE cannot be combined with query expansion
        // (sqlparser v0.1.0, sql.y:2446-2466).
        if self.eat_keyword(Keyword::In) {
            if self.eat_word("boolean") {
                return self.expect_word("mode");
            }
            self.expect_word("natural")?;
            self.expect_word("language")?;
            self.expect_word("mode")?;
        }
        if self.eat_word("with") {
            self.expect_word("query")?;
            self.expect_word("expansion")?;
        }
        Ok(())
    }

    fn convert_type(&mut self) -> Parsed<()> {
        // Only the conversion types in sqlparser v0.1.0, sql.y:2477-2532
        // allow a CAST to reach the converter.
        if self.tokens[self.pos].quoted || !matches!(self.peek(), Tok::Ident(_) | Tok::Reserved) {
            return Err(Failure::Syntax);
        }
        let kind = self.tokens[self.pos].text.clone();
        self.tokens[self.pos].spelling = Spelling::Bare;
        match kind.as_str() {
            "signed" | "unsigned" => {
                self.advance();
                if self.eat_word("integer") {
                    self.tokens[self.pos - 1].spelling = Spelling::Skip;
                }
            }
            "date" | "json" => {
                self.advance();
            }
            "binary" | "char" | "datetime" | "decimal" | "nchar" | "time" => {
                self.advance();
                // Type precision and scale are literal punctuation, so
                // they consume no nesting (sqlparser v0.1.0, sql.y:864-903).
                if self.eat(&Tok::LParen) {
                    self.tokens[self.pos - 1].spelling = Spelling::Attached;
                    if !matches!(self.peek(), Tok::Int(_)) {
                        return Err(Failure::Syntax);
                    }
                    self.advance();
                    if kind == "decimal" && self.eat(&Tok::Comma) {
                        if !matches!(self.peek(), Tok::Int(_)) {
                            return Err(Failure::Syntax);
                        }
                        self.advance();
                    }
                    self.expect(&Tok::RParen)?;
                }
                // CHAR accepts a bare charset or CHARACTER SET followed
                // by an ID or BINARY (sqlparser v0.1.0, sql.y:982-993,2483-2490).
                if kind == "char" {
                    if self.eat_word("character") {
                        self.expect_word("set")?;
                        if self.eat_word("binary") {
                            return Ok(());
                        }
                        if !self.plain_id() {
                            return Err(Failure::Syntax);
                        }
                    }
                    // ConvertType emits the raw charset, including quoted
                    // names with spaces (sqlparser v0.1.0, ast.go:2905-2916).
                    if self.plain_id() {
                        self.charset()?;
                    }
                }
            }
            _ => return Err(Failure::Syntax),
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(input: &str) -> Result<ParsedQuery, String> {
        parse_query(input).map_err(|error| error.0)
    }

    fn filter(input: &str) -> Expr {
        *parse(input).expect("query parses").filter.expect("filter")
    }

    #[test]
    fn keywords_are_case_insensitive_and_not_binds_tighter_than_and() {
        let expr = filter("not A = 1 and B = 'x' or C in (1, 2)");
        let Expr::Or(left, right) = expr else {
            panic!("OR is the root")
        };
        assert!(matches!(
            *right,
            Expr::Comparison {
                op: ComparisonOp::In,
                ..
            }
        ));
        let Expr::And(not, _) = *left else {
            panic!("AND under OR")
        };
        assert!(matches!(*not, Expr::Not(_)));
    }

    #[test]
    fn only_unquoted_keyword_names_and_dual_fold_case() {
        assert_eq!(NON_RESERVED.len(), 201);
        for name in NON_RESERVED.iter().copied().chain(["dual"]) {
            let upper = name.to_ascii_uppercase();
            for (input, expected) in [(&upper, name), (&format!("`{upper}`"), upper.as_str())] {
                let Expr::Value(value) = filter(input) else {
                    panic!("{input}")
                };
                let Value::Column(column) = *value else {
                    panic!("{input}")
                };
                assert_eq!(column.name, expected);
            }
        }
    }

    #[test]
    fn angle_not_equal_reads_as_bang_equal() {
        assert!(matches!(
            filter("A <> 1"),
            Expr::Comparison {
                op: ComparisonOp::Ne,
                ..
            }
        ));
    }

    #[test]
    fn quotes_backquotes_and_escapes() {
        assert_eq!(
            filter("`WorkflowType` = \"a\\\"b\""),
            Expr::Comparison {
                left: Box::new(Value::Column(Column {
                    name: "WorkflowType".into(),
                    sql: "WorkflowType".into()
                })),
                op: ComparisonOp::Eq,
                right: Box::new(Value::Str("a\"b".into())),
            }
        );
        assert_eq!(
            filter("A = 'it''s'"),
            Expr::Comparison {
                left: Box::new(Value::Column(Column {
                    name: "A".into(),
                    sql: "A".into()
                })),
                op: ComparisonOp::Eq,
                right: Box::new(Value::Str("it's".into())),
            }
        );
    }

    #[test]
    fn signs_fold_into_integer_literals_only() {
        let Expr::Comparison { right, .. } = filter("A > -5") else {
            panic!()
        };
        assert_eq!(*right, Value::Int("-5".into()));
        let Expr::Comparison { right, .. } = filter("A > - -5") else {
            panic!()
        };
        assert_eq!(*right, Value::Int("5".into()));
        let Expr::Comparison { right, .. } = filter("A > -'5'") else {
            panic!()
        };
        assert_eq!(right.to_sql(), "-'5'");
        assert_eq!(right.go_type(), "*sqlparser.UnaryExpr");
    }

    #[test]
    fn clauses_parse_in_order() {
        let query = parse("A = 1 GROUP BY B ORDER BY C DESC, D LIMIT 5").expect("parses");
        assert_eq!(
            query.group_by,
            vec![Value::Column(Column {
                name: "B".into(),
                sql: "B".into()
            })]
        );
        assert_eq!(query.order_by.len(), 2);
        assert!(query.has_limit);
        let query = parse("order by StartTime").expect("parses");
        assert!(query.filter.is_none());
        assert!(parse("").expect("parses").filter.is_none());
    }

    #[test]
    fn malformed_queries_report_position_over_the_prefixed_statement() {
        // `select * from table1 where ` is 27 characters.
        assert_eq!(
            parse("WorkflowType = ").unwrap_err(),
            "malformed SQL query: syntax error at position 42"
        );
        assert_eq!(
            parse("A = = 1").unwrap_err(),
            "malformed SQL query: syntax error at position 33"
        );
        assert!(
            parse("A = 'open")
                .unwrap_err()
                .starts_with("malformed SQL query: ")
        );
    }

    #[test]
    fn nesting_is_bounded_at_sqlparsers_level() {
        let deep = format!("{}A = 1{}", "(".repeat(199), ")".repeat(199));
        assert!(parse(&deep).is_ok());
        let too_deep = format!("{}A = 1{}", "(".repeat(200), ")".repeat(200));
        let error = parse(&too_deep).unwrap_err();
        assert!(
            error.starts_with("malformed SQL query: max nesting level reached at position "),
            "{error}"
        );
        // `(` carries no token text in `sqlparser`, so the refusal names none.
        assert_eq!(
            error,
            "malformed SQL query: max nesting level reached at position 228"
        );
        let nots = format!("{}A = 1", "NOT ".repeat(200));
        assert_eq!(
            parse(&nots).unwrap_err(),
            "malformed SQL query: max nesting level reached at position 827 near 'not'"
        );
    }

    #[test]
    fn unsupported_expressions_share_the_nesting_limit() {
        for (open, close) in [
            ("!", ""),
            ("f(", ")"),
            ("CAST(", " AS CHAR)"),
            ("(SELECT ", ")"),
            ("(", ")"),
        ] {
            let nested = |n| format!("WorkflowId = {}1{}", open.repeat(n), close.repeat(n));
            assert!(parse(&nested(199)).is_ok(), "{open}");
            assert!(
                parse(&nested(200))
                    .unwrap_err()
                    .starts_with("malformed SQL query: max nesting level reached at position "),
                "{open}"
            );
        }
    }

    #[test]
    fn type_lengths_and_join_columns_do_not_consume_nesting() {
        let wrap = |n, inner| format!("WorkflowId = {}{inner}{}", "(".repeat(n), ")".repeat(n));
        for inner in [
            "CAST(1 AS CHAR(10) CHARACTER SET utf8)",
            "CAST(1 AS DECIMAL(10, 2))",
            "CONVERT(1, CHAR(10))",
            "(SELECT 1 FROM t JOIN u USING (a, b))",
        ] {
            parse(&wrap(198, inner)).unwrap();
            assert!(
                parse(&wrap(199, inner))
                    .unwrap_err()
                    .contains("max nesting level reached")
            );
        }
        for inner in [
            "(SELECT 1 FROM t USE INDEX (i))",
            "(SELECT 1 FROM (t, u))",
            "(SELECT 1 FROM (t JOIN u))",
            "((SELECT 1) UNION (SELECT 2))",
        ] {
            parse(&wrap(197, inner)).unwrap();
            assert!(
                parse(&wrap(198, inner))
                    .unwrap_err()
                    .contains("max nesting level reached")
            );
        }
    }

    fn assert_depth_error(query: &str) {
        assert_eq!(
            parse(query).unwrap_err(),
            "malformed SQL query: max ast depth reached"
        );
        assert_eq!(
            validate_batch_query_syntax(query).unwrap_err(),
            "max ast depth reached"
        );
    }

    #[test]
    fn outer_union_checks_syntax_then_depth_before_conversion() {
        let below = format!("1{}", " + 1".repeat(996));
        let at_limit = format!("{below} + 1");
        for statement in [
            format!("{below} UNION SELECT 1"),
            format!("1 UNION ALL SELECT 1 FROM t WHERE {below}"),
        ] {
            validate_batch_query_syntax(&statement).unwrap();
            assert!(parse(&statement).unwrap_err().ends_with("near 'union'"));
        }
        for statement in [
            format!("{at_limit} UNION SELECT 1"),
            format!("1 UNION ALL SELECT 1 FROM t WHERE {at_limit}"),
            format!("1 UNION DISTINCT (SELECT {below})"),
            format!("1{}", " UNION SELECT 1".repeat(996)),
            format!("1 UNION SELECT CASE WHEN 1 THEN {below} END"),
        ] {
            assert_depth_error(&statement);
        }
        let malformed = format!("{at_limit} UNION SELECT 1 FROM");
        for error in [
            parse(&malformed).unwrap_err(),
            validate_batch_query_syntax(&malformed).unwrap_err(),
        ] {
            assert!(error.contains("syntax error at position"));
            assert!(!error.contains("near 'union'"));
        }
        let tail = format!("1 UNION SELECT 1 ORDER BY {at_limit} LIMIT {at_limit}");
        validate_batch_query_syntax(&tail).unwrap();
        assert!(parse(&tail).unwrap_err().ends_with("near 'union'"));
    }

    #[test]
    fn batch_reports_the_parser_error_without_converter_context() {
        for (query, expected) in [
            ("()", "syntax error at position 29"),
            (
                "'unterminated",
                "syntax error at position 40 near 'unterminated'",
            ),
            (
                "(SELECT NEXT foo FROM t)",
                "expecting value after next at position 43 near 'foo'",
            ),
        ] {
            assert_eq!(validate_batch_query_syntax(query).unwrap_err(), expected);
        }
        assert_eq!(
            validate_batch_query_syntax(&format!("{}A", "NOT ".repeat(200))).unwrap_err(),
            "max nesting level reached at position 826 near 'not'"
        );
    }

    #[test]
    fn depth_counts_the_original_sql_tree_before_conversion() {
        for (prefix, term, suffix, first_refusal) in [
            ("1", " AND 1", "", 998),
            ("1", " OR 1", "", 998),
            ("WorkflowId = 'a'", " AND WorkflowId = 'b'", "", 995),
            ("WorkflowId = 'a'", " OR WorkflowId = 'b'", "", 995),
            ("1", " + 1", "", 998),
            ("1 * 2", " + 1 * 2", "", 997),
            ("HistoryLength = 1", " + 1", "", 997),
            ("WorkflowId", " IS NULL", "", 996),
            ("WorkflowId = 'x'", " IS TRUE", "", 995),
            ("1", " COLLATE x", "", 998),
            ("(1", " + 1", ")", 997),
            ("- (1", " + 1", ")", 996),
            ("+ (1", " + 1", ")", 996),
            ("- 1", " + 1", "", 998),
            ("NOT 1", " + 1", "", 997),
            ("(SELECT 1", " + 1", ")", 994),
            ("(SELECT 1", " UNION SELECT 1", ")", 993),
            ("(SELECT 1 FROM t", " JOIN u", ")", 993),
            ("1 IN (1", " + 1", ")", 995),
            ("(1, 1", " + 1", ")", 996),
            ("f(1, 1", " + 1", ")", 995),
            ("CASE WHEN 1 THEN 1", " + 1", " END", 996),
            ("CASE WHEN 1 THEN 1 ELSE 1", " + 1", " END", 997),
            ("1 LIKE 1 ESCAPE 1", " + 1", "", 997),
            ("1 HAVING 1", " + 1", "", 998),
            ("1 ORDER BY 1", " + 1", "", 997),
            ("1 LIMIT 1", " + 1", "", 998),
        ] {
            let query = |n| format!("{prefix}{}{suffix}", term.repeat(n));
            let below = query(first_refusal - 1);
            parse(&below).unwrap_or_else(|e| panic!("{prefix} {term}: {e}"));
            validate_batch_query_syntax(&below).unwrap();
            assert_depth_error(&query(first_refusal));
            assert_depth_error(&query(first_refusal + 1));
        }
    }

    #[test]
    fn deferred_cases_count_when_edges_and_preserve_syntax_priority() {
        for (open, close, first_refusal) in [
            ("CASE WHEN 1 THEN ", " END", 499),
            ("CASE WHEN ", " THEN 1 END", 499),
            ("CASE ", " WHEN 1 THEN 1 END", 997),
            ("CASE WHEN 1 THEN 1 ELSE ", " END", 997),
        ] {
            let query = |n| format!("{}1{}", open.repeat(n), close.repeat(n));
            parse(&query(first_refusal - 1)).unwrap();
            assert_depth_error(&query(first_refusal));
            assert_depth_error(&query(first_refusal + 1));
        }
        let sum = format!("1{}", " + 1".repeat(998));
        for query in [
            format!("{sum} AND"),
            format!("CASE WHEN THEN {sum} END"),
            format!("{sum} OR CASE WHEN 1 THEN END"),
            format!("{sum} = 1 = 1"),
        ] {
            assert!(
                parse(&query)
                    .unwrap_err()
                    .contains("syntax error at position")
            );
        }
        assert!(
            parse(&format!("{sum} AND {}1", "NOT ".repeat(200)))
                .unwrap_err()
                .contains("max nesting level reached")
        );
        parse(&format!(
            "(SELECT 1 UNION SELECT 1 ORDER BY {sum} LIMIT {sum})"
        ))
        .unwrap();
        parse(&format!("WorkflowId IN ({}'z')", "'x',".repeat(2000))).unwrap();
    }

    #[test]
    fn deepest_expressions_fit_a_small_debug_stack() {
        // Half the default Rust worker stack leaves the other half for the
        // caller. Run both entry points, including the batch syntax check.
        std::thread::Builder::new()
            .stack_size(1024 * 1024)
            .spawn(|| {
                for (open, close) in [
                    ("(", ")"),
                    ("f(", ")"),
                    ("CAST(", " AS CHAR)"),
                    ("CONVERT(", ", CHAR)"),
                    ("GROUP_CONCAT(", ")"),
                    ("GROUP_CONCAT(DISTINCT 1 BETWEEN 0 AND ", ")"),
                    ("GROUP_CONCAT(1 ORDER BY 1 BETWEEN 0 AND ", ")"),
                    ("(SELECT 1 ORDER BY 1 BETWEEN 0 AND ", ")"),
                    ("(SELECT 1 LIMIT 1 BETWEEN 0 AND ", ")"),
                    ("CAST(1 BETWEEN 0 AND ", " AS CHAR(10) CHARACTER SET utf8)"),
                    ("CONVERT(", ", DECIMAL(10, 2))"),
                    ("db.f(", ")"),
                    ("(x->>'a' + ", ")"),
                    ("(x->'a' + ", ")"),
                    ("(SELECT SQL_NO_CACHE ", " LOCK IN SHARE MODE)"),
                    ("(SELECT SQL_CACHE DISTINCT STRAIGHT_JOIN ", " FOR UPDATE)"),
                    ("(SELECT ", " FROM t NATURAL LEFT OUTER JOIN u)"),
                    ("(SELECT 1 FROM t JOIN u USING (a, b) WHERE ", ")"),
                    ("MATCH(", ") AGAINST ('x' WITH QUERY EXPANSION)"),
                    ("SUBSTR(a FROM ", " FOR 1)"),
                    ("(SELECT ", ")"),
                    ("(SELECT 1 FROM t WHERE ", ")"),
                    ("(SELECT 1 FROM t HAVING ", ")"),
                    ("(SELECT 1 WHERE 1 BETWEEN 0 AND ", ")"),
                    ("(SELECT 1 FROM t JOIN u ON ", ")"),
                    ("(SELECT 1 FROM ", " AS d)"),
                    ("!", ""),
                    ("- ", ""),
                    ("INTERVAL ", " DAY"),
                    ("1 + (", ")"),
                    ("(SELECT 1 FROM t GROUP BY 1 BETWEEN 0 AND ", ")"),
                    ("(1, 1 BETWEEN 0 AND ", ")"),
                    ("(SELECT 1 ORDER BY ", ")"),
                    ("(SELECT 1 LIMIT ", ")"),
                    ("(SELECT 1 UNION SELECT ", ")"),
                    ("MATCH(", ") AGAINST ('x')"),
                    ("MATCH(a) AGAINST (", ")"),
                    ("BINARY ", ""),
                    ("~", ""),
                    ("(SELECT 1 WHERE 1 LIKE 1 ESCAPE ", ")"),
                    ("NOT ", ""),
                    ("1 IN (", ")"),
                    ("EXISTS (SELECT ", ")"),
                    ("CASE WHEN 1 THEN ", " END"),
                ] {
                    let inner = if open == "(SELECT 1 FROM " { "t" } else { "1" };
                    let n = MAX_NESTING - 1;
                    let query = format!("{}{inner}{}", open.repeat(n), close.repeat(n));
                    parse_query(&query).unwrap_or_else(|e| panic!("{open}: {e}"));
                    validate_batch_query_syntax(&query).unwrap_or_else(|e| panic!("{open}: {e}"));
                }
                let n = MAX_NESTING - 1;
                for (prefix, open, inner, close, suffix, depth) in [
                    (
                        "WorkflowId = ",
                        "(SELECT ",
                        "1",
                        " FROM t USE INDEX (i))",
                        "",
                        n - 1,
                    ),
                    (
                        "WorkflowId = ",
                        "(SELECT ",
                        "1",
                        " FROM t FORCE INDEX (i))",
                        "",
                        n - 1,
                    ),
                    (
                        "WorkflowId = ",
                        "(SELECT ",
                        "1",
                        " FROM t IGNORE INDEX (i))",
                        "",
                        n - 1,
                    ),
                    ("WorkflowId = (SELECT 1 FROM ", "(", "t, u", ")", ")", n - 1),
                    (
                        "WorkflowId = (SELECT 1 FROM ",
                        "(",
                        "t JOIN u",
                        ")",
                        ")",
                        n - 1,
                    ),
                    (
                        "WorkflowId IN ",
                        "((SELECT ",
                        "(SELECT 1)",
                        ") UNION (SELECT 2))",
                        "",
                        n / 2,
                    ),
                    ("WorkflowId = ", "- ", "'a' COLLATE x", "", "", n),
                    (
                        "WorkflowId = - ",
                        "GROUP_CONCAT(DISTINCT 1 BETWEEN 0 AND ",
                        "1",
                        ")",
                        "",
                        n - 1,
                    ),
                ] {
                    let query = format!(
                        "{prefix}{}{inner}{}{suffix}",
                        open.repeat(depth),
                        close.repeat(depth)
                    );
                    parse_query(&query).unwrap_or_else(|e| panic!("{open}: {e}"));
                    validate_batch_query_syntax(&query).unwrap_or_else(|e| panic!("{open}: {e}"));
                }
                let selector = format!(
                    "WorkflowId = {}1{}",
                    "(SELECT 1 FROM t WHERE ".repeat(n),
                    ")".repeat(n)
                );
                validate_batch_query_syntax(&selector).unwrap();
                for open in [
                    "(SELECT 1 FROM t STRAIGHT_JOIN u ON 1 BETWEEN 0 AND ",
                    "(SELECT 1 WHERE 0 OR 1 AND 1 BETWEEN 0 AND ",
                ] {
                    assert_depth_error(&format!("{}1{}", open.repeat(n), ")".repeat(n)));
                }
                assert_depth_error(&format!(
                    "WorkflowId = - {}CURRENT_TIMESTAMP{}",
                    "CASE WHEN 1 THEN ".repeat(2048),
                    " END".repeat(2048),
                ));
                for op in [" AND ", " OR ", " + "] {
                    assert_depth_error(&format!("{}1", format!("1{op}").repeat(20_000)));
                }
            })
            .unwrap()
            .join()
            .unwrap();
    }

    #[test]
    fn case_bodies_preserve_syntax_and_enclosing_nesting() {
        for input in [
            "CASE WHEN 1 THEN END",
            "CASE 1 ELSE 2 END",
            "CASE WHEN 1 THEN 2",
            "CASE WHEN 1 THEN CASE WHEN THEN 1 END ELSE 3 END",
            "x COLLATE",
            "INTERVAL 1",
            "COUNT(t.)",
            "(SELECT 1 UNION)",
            "(SELECT 1 FOR)",
            "(SELECT 1 FROM t JOIN)",
            "(SELECT 1 FROM (SELECT 1))",
        ] {
            assert!(validate_batch_query_syntax(input).is_err(), "{input}");
        }
        let cases = format!(
            "{}1{}",
            "CASE WHEN 1 THEN ".repeat(2048),
            " END".repeat(2048)
        );
        assert_depth_error(&cases);
        let nested = format!(
            "{}CASE WHEN 1 THEN (1) END{}",
            "(".repeat(199),
            ")".repeat(199)
        );
        assert!(
            parse(&nested)
                .unwrap_err()
                .contains("max nesting level reached")
        );
    }

    #[test]
    fn lexical_forms_are_accepted_and_refused_as_sqlparser_does() {
        // Each answer is what `sqlparser.Parse` returns for the prefixed statement
        // (`github.com/temporalio/sqlparser@v0.1.0`).
        for accepted in [
            "A = 'a' -- c",
            "A = 'a' # c",
            "A = 'a' // c",
            "A = 'a' /* c */ AND B = 1",
            "A = 1 -- x\nAND B = 2",
            "A = 'a' && B = 'b'",
            "A = 'a' || B = 'b'",
            "A = 'a'\tAND B = 1",
            "status = 1",
            "A = `select`",
            "A RLIKE 'x'",
        ] {
            assert!(parse(accepted).is_ok(), "{accepted}");
        }
        for (refused, text) in [
            ("Foo$1 = 'a'", "syntax error at position 32 near '$'"),
            ("`` = 'a'", "syntax error at position 30"),
            ("A = 1a", "syntax error at position 33 near '1'"),
            ("A = 'a' AND AND", "syntax error at position 43 near 'and'"),
            ("A != != 1", "syntax error at position 35"),
            ("A = 1 = 2", "syntax error at position 35"),
            ("key = 1", "syntax error at position 31 near 'key'"),
            ("select = 1", "syntax error at position 34 near 'select'"),
            ("A = from", "syntax error at position 36 near 'from'"),
            ("A = 1 /* x", "syntax error at position 38 near '/* x'"),
        ] {
            assert_eq!(
                parse(refused).unwrap_err(),
                format!("malformed SQL query: {text}"),
                "{refused}"
            );
        }
        assert!(parse("A = 'a'\u{b}AND B = 1").is_err());
        assert_eq!(filter("A = 'a' && B = 'b'"), filter("A = 'a' AND B = 'b'"));
    }
}
