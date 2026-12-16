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
//! - A refusal is the text after `invalid query: `, starting `malformed SQL query: `,
//!   in the `syntax error at position <n> near '<token>'` shape `sqlparser` prints
//!   (`Tokenizer.Error`, `token.go:434-441`, same module), `<n>` counted over the
//!   prefixed statement `1.32.0` actually parses.

use std::{collections::HashSet, fmt, sync::LazyLock};

mod display;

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
     no_write_to_binlog numeric only optimize optimizer_costs option optionally out outfile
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

/// A refusal raised while reading the query's syntax; the text follows
/// `invalid query: ` on the wire.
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

/// A value expression: a column, a literal, a tuple, a signed value or a call.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Value {
    /// A field name with any backquotes dropped (`converter.go:494 @ v1.32.0`).
    Column(String),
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
            Self::Column(name) => name.clone(),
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
    parse_statement(query, offset, has_where)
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

fn parse_statement(query: &str, offset: usize, has_where: bool) -> Result<ParsedQuery, ParseError> {
    let tokens = tokenize(query, offset)?;
    let mut parser = Parser {
        tokens,
        pos: 0,
        nesting: 0,
        cases: Vec::new(),
        in_sign: false,
        offset,
        len: query.len(),
    };
    let mut query = ParsedQuery::default();
    let mut parsed = parser.parse_clauses(has_where, &mut query);
    if parsed.is_ok() {
        // An outer UNION yields a nil Select in Temporal
        // (common/persistence/visibility/store/query/converter.go:247-266 @ v1.32.0).
        // Deliberately point to UNION as invalid input instead of reproducing
        // an internal error from panic recovery (common/log/panic.go:15-27 @ v1.32.0).
        parser.eat(&Tok::Semicolon);
        if parser.peek() != &Tok::Eof {
            parsed = Err(Failure::Syntax);
        }
    }
    if let Err(error) = parser.check_cases(0) {
        parsed = Err(error);
    }
    parsed.map_err(|failure| match failure {
        Failure::Syntax => parser.syntax_error(),
        Failure::Nesting => parser.nesting_error(),
    })?;
    Ok(query)
}

// No recovery occurs after a parse error, so the cursor still identifies
// the offending token on return. Format the diagnostic once at the boundary
// to keep owned strings out of every recursive Result in a debug build.
enum Failure {
    Syntax,
    Nesting,
}

enum Join {
    Inner,
    Outer,
    Straight,
    Natural,
}

type Parsed<T> = Result<T, Failure>;

impl Parser {
    fn parse_clauses(&mut self, has_where: bool, query: &mut ParsedQuery) -> Parsed<()> {
        if has_where {
            query.filter = Some(self.parse_expr()?);
        }
        if self.eat_keyword(Keyword::Group) {
            self.expect_keyword(Keyword::By)?;
            query.group_by = self.parse_value_list()?;
        }
        // HAVING must be grammatical, but the converter only visits WHERE,
        // GROUP BY and ORDER BY (query/converter.go:257-324 @ v1.32.0).
        if self.eat_word("having") {
            self.parse_expr()?;
        }
        self.parse_tail(query)
    }

    fn parse_tail(&mut self, query: &mut ParsedQuery) -> Parsed<()> {
        if self.eat_keyword(Keyword::Order) {
            self.expect_keyword(Keyword::By)?;
            query.order_by = self.parse_order()?;
        }
        if self.eat_keyword(Keyword::Limit) {
            query.has_limit = true;
            let limit = self.pos - 1;
            self.parse_expr()?;
            if self.eat(&Tok::Comma) {
                self.parse_expr()?;
            } else if self.eat_keyword(Keyword::Offset) {
                self.tokens[limit].spelling = Spelling::ReverseLimit;
                self.parse_expr()?;
                self.tokens[self.pos - 1].suffix = Suffix::RowCount;
            }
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
    Offset,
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
            ("offset", Keyword::Offset),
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

fn syntax_error_at(offset: usize, end: usize, near: Option<&str>) -> ParseError {
    // `sqlparser` reports the tokenizer's position, one past the last character it
    // read (the token plus its one-character lookahead).
    let position = offset + end + 1;
    match near {
        Some(near) => ParseError(format!(
            "malformed SQL query: syntax error at position {position} near '{near}'"
        )),
        None => ParseError(format!(
            "malformed SQL query: syntax error at position {position}"
        )),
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
                while i < bytes.len()
                    && (bytes[i].is_ascii_alphanumeric() || matches!(bytes[i], b'_' | b'@'))
                {
                    i += 1;
                }
                let word = &input[start..i];
                match Keyword::from_word(word) {
                    Some(keyword) => Tok::Keyword(keyword),
                    None if word.eq_ignore_ascii_case("select") => Tok::Select("select".into()),
                    None if RESERVED_WORDS.contains(&word.to_ascii_lowercase().as_str()) => {
                        Tok::Reserved
                    }
                    None => Tok::Ident(word.to_owned()),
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
            // Preserve the column spelling for resolution. For diagnostics
            // sqlparser lowercases even a non-reserved keyword (v0.1.0,
            // token.go:615-624).
            Tok::Ident(name) if ch != '`' => {
                let lower = name.to_ascii_lowercase();
                if lower == "dual" || NON_RESERVED.contains(lower.as_str()) {
                    lower
                } else {
                    name.clone()
                }
            }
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

struct Parser {
    tokens: Vec<Spanned>,
    pos: usize,
    nesting: usize,
    cases: Vec<(usize, usize)>,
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
            format!("malformed SQL query: max nesting level reached at position {position}")
        } else {
            format!(
                "malformed SQL query: max nesting level reached at position {position} near '{}'",
                token.text
            )
        })
    }

    fn leave(&mut self) {
        self.nesting -= 1;
    }

    // Precedence, lowest first, as `sql.y` declares it: OR, AND, prefix NOT, then
    // the predicates.
    // Keep just the pointer in each recursive frame. A nested SELECT or
    // function can re-enter the entire expression grammar up to 199 times.
    fn parse_expr(&mut self) -> Parsed<Box<Expr>> {
        self.parse_chain(Keyword::Or, Self::parse_and, Expr::Or)
    }

    fn parse_and(&mut self) -> Parsed<Box<Expr>> {
        self.parse_chain(Keyword::And, Self::parse_not, Expr::And)
    }

    // AND and OR are associative even with SQL NULL. Pair adjacent
    // equal-sized runs as they arrive, preserving the left-to-right order
    // of conversion errors. A flat chain has no nesting charge, so a
    // left-deep tree could overflow on conversion or even on drop.
    fn parse_chain(
        &mut self,
        keyword: Keyword,
        operand: fn(&mut Self) -> Parsed<Box<Expr>>,
        join: fn(Box<Expr>, Box<Expr>) -> Expr,
    ) -> Parsed<Box<Expr>> {
        let mut pending = Vec::new();
        let mut count = 0usize;
        loop {
            let mut right = operand(self)?;
            count += 1;
            // Each set bit holds one complete run of that power of two.
            for _ in 0..count.trailing_zeros() {
                let left = pending.pop().expect("one run per carry");
                right = Box::new(join(left, right));
            }
            if !self.eat_keyword(keyword) {
                while let Some(left) = pending.pop() {
                    right = Box::new(join(left, right));
                }
                return Ok(right);
            }
            pending.push(right);
        }
    }

    fn parse_not(&mut self) -> Parsed<Box<Expr>> {
        if self.peek() == &Tok::Keyword(Keyword::Not) {
            self.enter()?;
            self.advance();
            let inner = self.parse_not()?;
            self.leave();
            return Ok(Box::new(Expr::Not(inner)));
        }
        self.parse_predicate()
    }

    fn parse_predicate(&mut self) -> Parsed<Box<Expr>> {
        if self.eat_word("exists") {
            return self.parse_exists();
        }
        if self.peek() == &Tok::LParen && !self.paren_opens_value() {
            self.enter()?;
            self.advance();
            let inner = self.parse_expr()?;
            self.expect(&Tok::RParen)?;
            self.leave();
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
            Tok::Keyword(Keyword::Is) => {
                self.advance();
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
                return Ok(Box::new(Expr::Is { left, suffix }));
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
                Box::new(Value::Unsupported("sqlparser.ListArg"))
            } else {
                self.parse_parenthesised(true)?
            }
        } else {
            self.parse_value()?
        };
        if matches!(op, ComparisonOp::Like | ComparisonOp::NotLike) && self.eat_word("escape") {
            self.parse_value()?;
        }
        Ok(Box::new(Expr::Comparison { left, op, right }))
    }

    fn parse_exists(&mut self) -> Parsed<Box<Expr>> {
        self.open()?;
        self.parse_select()?;
        self.close()?;
        let value = Value::Unsupported("*sqlparser.ExistsExpr");
        Ok(Box::new(Expr::Value(Box::new(value))))
    }

    fn parse_range(&mut self, left: Box<Value>, negated: bool) -> Parsed<Box<Expr>> {
        let from = self.parse_value()?;
        self.expect_keyword(Keyword::And)?;
        let to = self.parse_value()?;
        Ok(Box::new(Expr::Range {
            left,
            negated,
            from,
            to,
        }))
    }

    /// A subquery, a tuple or a parenthesis followed by a predicate
    /// operator can stand on the left. Other parentheses group conditions.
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
                        return matches!(
                            self.peek_at(index + 1),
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
                        );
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
            values.push(self.parse_expr()?.into_value());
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
            return Ok(Box::new(Value::Unsupported("*sqlparser.Subquery")));
        }
        self.parse_tuple(list)
    }

    fn parse_tuple(&mut self, list: bool) -> Parsed<Box<Value>> {
        let values = self.parse_value_list()?;
        self.close()?;
        if !list && values.len() == 1 {
            let value = values.into_iter().next().expect("one value");
            return Ok(Box::new(Value::Paren(Box::new(value))));
        }
        Ok(Box::new(Value::Tuple(values)))
    }

    fn parse_value(&mut self) -> Parsed<Box<Value>> {
        let mut value = self.parse_operand()?;
        // Every arithmetic precedence reduces to BinaryExpr. Consume the
        // operands iteratively so a long sum never grows the stack or the tree
        // (sqlparser v0.1.0, sql.y:2127-2179).
        while matches!(
            self.peek(),
            Tok::Op("+" | "-" | "*" | "/" | "%" | "&" | "|" | "^" | "<<" | ">>")
        ) || self.at_word("div")
            || self.at_word("mod")
        {
            if self.at_word("mod") {
                self.tokens[self.pos].spelling = Spelling::Modulo;
            }
            self.advance();
            self.parse_operand()?;
            *value = Value::Unsupported("*sqlparser.BinaryExpr");
        }
        Ok(value)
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
            *value = Value::Unsupported("*sqlparser.BinaryExpr");
        }
        while self.eat_word("collate") {
            self.charset()?;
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
                    && matches!(
                        self.peek_at(2),
                        Tok::Ident(_) | Tok::Reserved | Tok::Keyword(_)
                    )
                    && self.peek_at(3) == &Tok::LParen =>
            {
                self.pos += 3;
                self.parse_call("qualified")
            }
            Tok::Ident(_) if self.peek_at(1) == &Tok::LParen => {
                self.advance();
                self.parse_call("")
            }
            Tok::Case(end) => {
                let end = *end;
                self.cases.push((self.pos + 1, self.nesting));
                self.pos = end;
                Ok(Box::new(Value::Unsupported("*sqlparser.CaseExpr")))
            }
            Tok::Reserved if self.at_word("interval") => self.parse_interval(),
            Tok::Reserved if self.at_word("binary") => self.parse_unary("binary "),
            Tok::Reserved if self.at_word("_binary") => self.parse_unary("_binary "),
            Tok::Reserved => self.parse_reserved(),
            Tok::Op(op @ ("-" | "+" | "!" | "~")) => self.parse_unary(op),
            _ => self.parse_leaf(),
        }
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
            let (start, nesting) = self.cases.pop().expect("pending CASE");
            self.pos = start;
            self.nesting = nesting;
            if let Err(error) = self.case_body()
                && self.pos <= first
            {
                first = self.pos;
                result = Err(error);
            }
        }
        self.pos = first;
        self.nesting = depth;
        result
    }

    fn case_body(&mut self) -> Parsed<()> {
        if !self.at_word("when") {
            self.parse_expr()?;
        }
        self.expect_word("when")?;
        loop {
            self.parse_expr()?;
            self.expect_word("then")?;
            self.parse_expr()?;
            if !self.eat_word("when") {
                break;
            }
        }
        if self.eat_word("else") {
            self.parse_expr()?;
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
            Tok::Ident(mut name) => {
                while self.peek_at(1) == &Tok::Dot {
                    self.advance();
                    self.advance();
                    let Tok::Ident(part) = self.peek() else {
                        return Err(Failure::Syntax);
                    };
                    name.push('.');
                    name.push_str(part);
                }
                Value::Column(name)
            }
            _ => return Err(Failure::Syntax),
        };
        self.advance();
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

    fn column_name(&mut self) -> Parsed<()> {
        self.identifier()?;
        while self.eat(&Tok::Dot) {
            self.identifier()?;
        }
        Ok(())
    }

    fn parse_order(&mut self) -> Parsed<Vec<Value>> {
        let mut order_by = Vec::new();
        loop {
            let start = self.pos;
            let expr = self.parse_expr()?;
            self.order_direction(start, &expr);
            order_by.push(expr.into_value());
            if !self.eat(&Tok::Comma) {
                break;
            }
        }
        Ok(order_by)
    }

    fn order_direction(&mut self, start: usize, expr: &Expr) {
        // NULL and RAND() omit even an explicit direction in diagnostic
        // SQL (sqlparser v0.1.0, ast.go:3111-3124).
        let end = self.pos - 1;
        let explicit = self.eat_keyword(Keyword::Asc) || self.eat_keyword(Keyword::Desc);
        if let Expr::Value(value) = expr
            && (matches!(**value, Value::Null)
                || (matches!(**value, Value::Func)
                    && self.tokens[start].text.eq_ignore_ascii_case("rand")))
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
            if matches!(self.peek_at(2), Tok::Ident(_) | Tok::Reserved)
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
        loop {
            if !self.eat_star() {
                self.parse_expr()?;
                self.alias(false)?;
            }
            if !self.eat(&Tok::Comma) {
                break;
            }
        }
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

    // A leading parenthesis can start a tuple, a table list or the left
    // arm of a UNION. Only the last has UNION after the matching close.
    fn starts_select(&self, start: usize) -> bool {
        let tokens = &self.tokens[start..];
        if tokens[0].tok != Tok::LParen {
            return matches!(tokens[0].tok, Tok::Select(_));
        }
        if !matches!(
            tokens.iter().find(|t| t.tok != Tok::LParen).map(|t| &t.tok),
            Some(Tok::Select(_))
        ) {
            return false;
        }
        let mut depth = 0usize;
        for (index, token) in tokens.iter().enumerate() {
            match token.tok {
                Tok::LParen => depth += 1,
                Tok::RParen => {
                    depth -= 1;
                    if depth == 0 {
                        let next = &tokens[index + 1];
                        return next.tok == Tok::Reserved && next.text == "union";
                    }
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
            self.base_select()?;
            if !self.eat_word("union") {
                return Ok(());
            }
        }
        loop {
            if !self.eat_word("all") {
                self.eat_word("distinct");
            }
            if self.peek() == &Tok::LParen {
                self.select_arm()?;
                self.parse_tail(&mut ParsedQuery::default())?;
            } else {
                self.base_select()?;
            }
            if !self.eat_word("union") {
                return Ok(());
            }
        }
    }

    fn select_arm(&mut self) -> Parsed<()> {
        self.open()?;
        self.parse_select()?;
        self.close()
    }

    fn base_select(&mut self) -> Parsed<()> {
        if !matches!(self.peek(), Tok::Select(_)) {
            return Err(Failure::Syntax);
        }
        self.advance();
        if !self.eat_word("sql_cache") {
            self.eat_word("sql_no_cache");
        }
        self.eat_word("distinct");
        self.eat_word("straight_join");
        self.select_items()?;
        if self.eat_word("from") {
            self.parse_tables()?;
        } else {
            self.tokens[self.pos - 1].suffix = Suffix::FromDual;
        }
        let has_where = self.eat_word("where");
        self.parse_clauses(has_where, &mut ParsedQuery::default())
    }

    fn parse_tables(&mut self) -> Parsed<()> {
        // LEFT/RIGHT JOIN take a table reference on the right, so several
        // conditions can be pending without another open parenthesis.
        // Count them instead of recursing down an unbounded join chain
        // (sqlparser v0.1.0, sql.y:1744-1778,1805-1855).
        self.table_factor()?;
        let mut pending = 0;
        loop {
            if let Some(join) = self.join()? {
                self.table_factor()?;
                match join {
                    Join::Outer => pending += 1,
                    Join::Inner if self.at_word("using") => self.join_condition()?,
                    Join::Inner | Join::Straight if self.at_word("on") => self.join_condition()?,
                    _ => {}
                }
            } else if pending > 0 {
                self.join_condition()?;
                pending -= 1;
            } else if self.eat(&Tok::Comma) {
                self.table_factor()?;
            } else {
                return Ok(());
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
        }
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
                self.close()?;
                return self.alias(true);
            }
            self.parse_tables()?;
            return self.close();
        }
        self.column_name()?;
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
        let node = match name {
            "values" => {
                self.column_name()?;
                Value::Unsupported("*sqlparser.ValuesFuncExpr")
            }
            "substr" | "substring" => {
                self.parse_substr()?;
                Value::Unsupported("*sqlparser.SubstrExpr")
            }
            "convert" | "cast" => self.parse_conversion(name)?,
            "group_concat" => {
                self.parse_concat()?;
                Value::Unsupported("*sqlparser.GroupConcatExpr")
            }
            "match" => {
                self.parse_match()?;
                Value::Unsupported("*sqlparser.MatchExpr")
            }
            _ => {
                if !matches!(name, "" | "qualified" | "database") || self.peek() != &Tok::RParen {
                    if name.is_empty() {
                        self.eat_word("distinct");
                    }
                    self.select_items()?;
                }
                Value::Func
            }
        };
        self.close()?;
        Ok(Box::new(node))
    }

    fn parse_substr(&mut self) -> Parsed<()> {
        self.column_name()?;
        if self.eat_word("from") {
            self.tokens[self.pos - 1].spelling = Spelling::Comma;
            self.parse_value()?;
            self.expect_word("for")?;
            self.tokens[self.pos - 1].spelling = Spelling::Comma;
            self.parse_value()?;
        } else {
            self.expect(&Tok::Comma)?;
            self.parse_value()?;
            if self.eat(&Tok::Comma) {
                self.parse_value()?;
            }
        }
        Ok(())
    }

    fn parse_conversion(&mut self, name: &str) -> Parsed<Value> {
        self.parse_expr()?;
        if name == "convert" && self.eat_word("using") {
            self.charset()?;
            Ok(Value::Unsupported("*sqlparser.ConvertUsingExpr"))
        } else {
            if name == "convert" {
                self.expect(&Tok::Comma)?;
            } else {
                self.expect_word("as")?;
                self.tokens[self.pos - 1].spelling = Spelling::Comma;
            }
            self.convert_type()?;
            Ok(Value::Unsupported("*sqlparser.ConvertExpr"))
        }
    }

    fn parse_concat(&mut self) -> Parsed<()> {
        self.eat_word("distinct");
        self.select_items()?;
        if self.eat_keyword(Keyword::Order) {
            self.expect_keyword(Keyword::By)?;
            self.parse_order()?;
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
                        if !self.eat_word("binary") {
                            if !self.plain_id() {
                                return Err(Failure::Syntax);
                            }
                            self.advance();
                        }
                    } else if self.plain_id() {
                        self.advance();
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
                left: Box::new(Value::Column("WorkflowType".into())),
                op: ComparisonOp::Eq,
                right: Box::new(Value::Str("a\"b".into())),
            }
        );
        assert_eq!(
            filter("A = 'it''s'"),
            Expr::Comparison {
                left: Box::new(Value::Column("A".into())),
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
        assert_eq!(query.group_by, vec![Value::Column("B".into())]);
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
                    ("(SELECT 1 FROM t STRAIGHT_JOIN u ON 1 BETWEEN 0 AND ", ")"),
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
                    ("(SELECT 1 WHERE 0 OR 1 AND 1 BETWEEN 0 AND ", ")"),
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
                        "CASE WHEN 1 THEN ",
                        "CURRENT_TIMESTAMP",
                        " END",
                        "",
                        2048,
                    ),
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
                for op in [" AND ", " OR ", " + "] {
                    let chain = format!("{}1", format!("1{op}").repeat(20_000));
                    validate_batch_query_syntax(&chain).unwrap();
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
        assert!(parse(&cases).is_ok());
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
