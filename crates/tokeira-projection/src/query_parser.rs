//! Syntax of a public visibility query.
//!
//! Temporal `1.32.0` reads a visibility query by wrapping it as
//! `select * from table1 where <query>` and handing it to `sqlparser`
//! (`common/persistence/visibility/store/query/converter.go:238-256 @ v1.32.0`), then
//! refusing every SQL form outside a small subset. This module parses exactly that
//! subset — boolean connectives, the comparison/range/`IS` predicates, and the
//! `GROUP BY`, `ORDER BY` and `LIMIT` clauses — into a private syntax tree. It owns
//! syntax only: no registry, no types, no store. `filter.rs` resolves fields, types
//! values and decides refusals over this tree.
//!
//! Some forms are kept in the tree only so the compiler can refuse them with the
//! converter's own text rather than as a syntax error: function calls, bare values
//! used as conditions, the `LIKE`/`REGEXP`/`<=>` operators, and `IS TRUE`/`IS FALSE`.
//!
//! Invariants:
//! - Parsing never panics and never recurses without bound: every construct that
//!   `sqlparser` counts toward its nesting limit (`(`, prefix `NOT`, unary `+`/`-`)
//!   counts here too, and the 200th level is refused before descending, the bound
//!   `sqlparser` itself applies (`incNesting`, `sql.go:22-28`,
//!   `github.com/temporalio/sqlparser@v0.1.0`). That bound is what keeps hostile input
//!   from exhausting the stack, so no new limit is introduced.
//! - A refusal is the text after `invalid query: `, starting `malformed SQL query: `,
//!   in the `syntax error at position <n> near '<token>'` shape `sqlparser` prints
//!   (`Tokenizer.Error`, `token.go:434-441`, same module), `<n>` counted over the
//!   prefixed statement `1.32.0` actually parses.

use std::fmt;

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
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct ParsedQuery {
    pub(crate) filter: Option<Expr>,
    pub(crate) group_by: Vec<Value>,
    pub(crate) order_by: Vec<Value>,
    pub(crate) has_limit: bool,
}

/// A boolean expression of the `WHERE` clause.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Expr {
    And(Box<Expr>, Box<Expr>),
    Or(Box<Expr>, Box<Expr>),
    Not(Box<Expr>),
    Comparison {
        left: Value,
        op: ComparisonOp,
        right: Value,
    },
    Range {
        left: Value,
        negated: bool,
        from: Value,
        to: Value,
    },
    Is {
        left: Value,
        suffix: IsSuffix,
    },
    /// A value standing where a condition belongs (`WorkflowId`, `'a'`, `f()`).
    Value(Value),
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
    /// A sign over anything but an integer literal; `sqlparser` folds a sign over
    /// an integer literal into the literal itself (`sql.y` unary `-`).
    Unary {
        minus: bool,
        operand: Box<Value>,
    },
    Func,
}

impl Value {
    /// The Go type `%T` prints for the `sqlparser` node this value parses to.
    pub(crate) fn go_type(&self) -> &'static str {
        match self {
            Self::Column(_) => "*sqlparser.ColName",
            Self::Str(_) | Self::Int(_) | Self::Float(_) => "*sqlparser.SQLVal",
            Self::Bool(_) => "sqlparser.BoolVal",
            Self::Null => "*sqlparser.NullVal",
            Self::Tuple(_) => "sqlparser.ValTuple",
            Self::Paren(_) => "*sqlparser.ParenExpr",
            Self::Unary { .. } => "*sqlparser.UnaryExpr",
            Self::Func => "*sqlparser.FuncExpr",
        }
    }

    /// The text `sqlparser.String` prints for this value.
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
            Self::Int(text) | Self::Float(text) => text.clone(),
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
            Self::Unary { minus, operand } => {
                let sign = if *minus { '-' } else { '+' };
                // `UnaryExpr.Format` separates a nested unary with a space.
                if matches!(**operand, Self::Unary { .. }) {
                    format!("{sign} {}", operand.to_sql())
                } else {
                    format!("{sign}{}", operand.to_sql())
                }
            }
            Self::Func => "func()".to_owned(),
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
        offset,
        len: query.len(),
    };
    let filter = if has_where {
        Some(parser.parse_expr()?)
    } else {
        None
    };
    let mut group_by = Vec::new();
    if parser.eat_keyword(Keyword::Group) {
        parser.expect_keyword(Keyword::By)?;
        group_by = parser.parse_value_list()?;
    }
    let mut order_by = Vec::new();
    if parser.eat_keyword(Keyword::Order) {
        parser.expect_keyword(Keyword::By)?;
        loop {
            order_by.push(parser.parse_value()?);
            if !parser.eat_keyword(Keyword::Asc) {
                parser.eat_keyword(Keyword::Desc);
            }
            if !parser.eat(&Tok::Comma) {
                break;
            }
        }
    }
    let mut has_limit = false;
    if parser.eat_keyword(Keyword::Limit) {
        has_limit = true;
        parser.parse_value()?;
        if parser.eat(&Tok::Comma) || parser.eat_keyword(Keyword::Offset) {
            parser.parse_value()?;
        }
    }
    // `sqlparser` accepts one trailing semicolon after a statement.
    parser.eat(&Tok::Semicolon);
    if parser.peek() != &Tok::Eof {
        return Err(parser.syntax_error());
    }
    Ok(ParsedQuery {
        filter,
        group_by,
        order_by,
        has_limit,
    })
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
    Op(&'static str),
    LParen,
    RParen,
    Comma,
    Dot,
    Semicolon,
    /// A word `sqlparser` reserves ([`RESERVED_WORDS`]); never valid here.
    Reserved,
    Other(char),
    Eof,
}

#[derive(Clone, Debug)]
struct Spanned {
    tok: Tok,
    /// The token's text as `sqlparser` reports it in `near '<token>'`.
    text: String,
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
    let mut tokens = Vec::new();
    let mut i = 0;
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
        // Comments are dropped before the grammar sees them (`Tokenizer.Lex`,
        // `token.go:420-431`): `#`, `--` and `//` run to the end of the line, and an
        // unterminated `/*` is a syntax error near the comment's text.
        let rest = &input[i..];
        if rest.starts_with('#') || rest.starts_with("--") || rest.starts_with("//") {
            i = rest
                .find('\n')
                .map_or(input.len(), |newline| i + newline + 1);
            continue;
        }
        if let Some(body) = rest.strip_prefix("/*") {
            let close = body
                .find("*/")
                .ok_or_else(|| syntax_error_at(offset, input.len(), Some(rest)))?;
            i += 2 + close + 2;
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
                end: i,
            });
            continue;
        }
        let tok = match ch {
            'a'..='z' | 'A'..='Z' | '_' | '@' => {
                while i < bytes.len()
                    && (bytes[i].is_ascii_alphanumeric() || matches!(bytes[i], b'_' | b'@'))
                {
                    i += 1;
                }
                let word = &input[start..i];
                match Keyword::from_word(word) {
                    Some(keyword) => Tok::Keyword(keyword),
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
            '0'..='9' => {
                let number = scan_number(input, &mut i);
                // "A letter cannot immediately follow a number" (`scanNumber`,
                // `token.go:744-747`): `1a` is refused near `'1'`.
                if bytes
                    .get(i)
                    .is_some_and(|next| next.is_ascii_alphabetic() || matches!(next, b'_' | b'@'))
                {
                    return Err(syntax_error_at(offset, i, Some(&input[start..i])));
                }
                number
            }
            '.' if bytes.get(i + 1).is_some_and(u8::is_ascii_digit) => scan_number(input, &mut i),
            _ => {
                i += ch.len_utf8();
                match ch {
                    '(' => Tok::LParen,
                    ')' => Tok::RParen,
                    ',' => Tok::Comma,
                    '.' => Tok::Dot,
                    ';' => Tok::Semicolon,
                    '+' => Tok::Op("+"),
                    '-' => Tok::Op("-"),
                    '=' => Tok::Op("="),
                    '!' if bytes.get(i) == Some(&b'=') => {
                        i += 1;
                        Tok::Op("!=")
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
            Tok::Str(text) | Tok::Ident(text) => text.clone(),
            Tok::Keyword(_) | Tok::Reserved => input[start..i].to_ascii_lowercase(),
            Tok::Op(_) | Tok::LParen | Tok::RParen | Tok::Comma | Tok::Dot | Tok::Semicolon => {
                String::new()
            }
            _ => input[start..i].to_owned(),
        };
        tokens.push(Spanned { tok, text, end: i });
    }
    tokens.push(Spanned {
        tok: Tok::Eof,
        text: String::new(),
        end: input.len(),
    });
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

fn scan_number(input: &str, i: &mut usize) -> Tok {
    let bytes = input.as_bytes();
    let start = *i;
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
        if j < bytes.len() && bytes[j].is_ascii_digit() {
            float = true;
            while j < bytes.len() && bytes[j].is_ascii_digit() {
                j += 1;
            }
            *i = j;
        }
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

    fn advance(&mut self) -> Spanned {
        let token = self.tokens[self.pos].clone();
        if self.pos + 1 < self.tokens.len() {
            self.pos += 1;
        }
        token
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

    fn expect(&mut self, tok: &Tok) -> Result<(), ParseError> {
        if self.eat(tok) {
            Ok(())
        } else {
            Err(self.syntax_error())
        }
    }

    fn expect_keyword(&mut self, keyword: Keyword) -> Result<(), ParseError> {
        self.expect(&Tok::Keyword(keyword))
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
    fn enter(&mut self) -> Result<(), ParseError> {
        self.nesting += 1;
        if self.nesting >= MAX_NESTING {
            let token = &self.tokens[self.pos];
            let position = self.offset + token.end + 1;
            return Err(ParseError(if token.text.is_empty() {
                format!("malformed SQL query: max nesting level reached at position {position}")
            } else {
                format!(
                    "malformed SQL query: max nesting level reached at position {position} near '{}'",
                    token.text
                )
            }));
        }
        Ok(())
    }

    fn leave(&mut self) {
        self.nesting -= 1;
    }

    // Precedence, lowest first, as `sql.y` declares it: OR, AND, prefix NOT, then
    // the predicates.
    fn parse_expr(&mut self) -> Result<Expr, ParseError> {
        let mut left = self.parse_and()?;
        while self.eat_keyword(Keyword::Or) {
            let right = self.parse_and()?;
            left = Expr::Or(Box::new(left), Box::new(right));
        }
        Ok(left)
    }

    fn parse_and(&mut self) -> Result<Expr, ParseError> {
        let mut left = self.parse_not()?;
        while self.eat_keyword(Keyword::And) {
            let right = self.parse_not()?;
            left = Expr::And(Box::new(left), Box::new(right));
        }
        Ok(left)
    }

    fn parse_not(&mut self) -> Result<Expr, ParseError> {
        if self.peek() == &Tok::Keyword(Keyword::Not) {
            self.enter()?;
            self.advance();
            let inner = self.parse_not()?;
            self.leave();
            return Ok(Expr::Not(Box::new(inner)));
        }
        self.parse_predicate()
    }

    fn parse_predicate(&mut self) -> Result<Expr, ParseError> {
        // A parenthesis opening a condition groups an expression; a parenthesis
        // opening a value list (`(1, 2) = …`) is not a supported left side and is
        // left to the value parser.
        if self.peek() == &Tok::LParen && !self.paren_opens_value() {
            self.enter()?;
            self.advance();
            let inner = self.parse_expr()?;
            self.expect(&Tok::RParen)?;
            self.leave();
            return Ok(inner);
        }
        let left = self.parse_value()?;
        let op = match self.peek().clone() {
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
                    _ => return Err(self.syntax_error()),
                };
                self.advance();
                return Ok(Expr::Is { left, suffix });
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
                        return Err(self.syntax_error());
                    }
                };
                self.advance();
                op
            }
            _ => return Ok(Expr::Value(left)),
        };
        self.advance();
        let right = if matches!(op, ComparisonOp::In | ComparisonOp::NotIn) {
            // `IN` takes a value list (`sql.y` `col_tuple`), never a bare value.
            if self.peek() != &Tok::LParen {
                return Err(self.syntax_error());
            }
            self.parse_parenthesised(true)?
        } else {
            self.parse_value()?
        };
        Ok(Expr::Comparison { left, op, right })
    }

    fn parse_range(&mut self, left: Value, negated: bool) -> Result<Expr, ParseError> {
        let from = self.parse_value()?;
        self.expect_keyword(Keyword::And)?;
        let to = self.parse_value()?;
        Ok(Expr::Range {
            left,
            negated,
            from,
            to,
        })
    }

    /// Whether the `(` at the cursor opens a value list rather than a grouped
    /// condition: it does when a top-level comma follows before its `)`.
    fn paren_opens_value(&self) -> bool {
        let mut depth = 0usize;
        for token in &self.tokens[self.pos..] {
            match token.tok {
                Tok::LParen => depth += 1,
                Tok::RParen => {
                    depth -= 1;
                    if depth == 0 {
                        return false;
                    }
                }
                Tok::Comma if depth == 1 => return true,
                Tok::Eof => return false,
                _ => {}
            }
        }
        false
    }

    fn parse_value_list(&mut self) -> Result<Vec<Value>, ParseError> {
        let mut values = vec![self.parse_value()?];
        while self.eat(&Tok::Comma) {
            values.push(self.parse_value()?);
        }
        Ok(values)
    }

    /// `( value, … )`; a single value outside an `IN` list is a parenthesised value.
    fn parse_parenthesised(&mut self, list: bool) -> Result<Value, ParseError> {
        self.enter()?;
        self.advance();
        let values = self.parse_value_list()?;
        self.expect(&Tok::RParen)?;
        self.leave();
        if !list && values.len() == 1 {
            let value = values.into_iter().next().expect("one value");
            return Ok(Value::Paren(Box::new(value)));
        }
        Ok(Value::Tuple(values))
    }

    fn parse_value(&mut self) -> Result<Value, ParseError> {
        match self.peek().clone() {
            Tok::Str(text) => {
                self.advance();
                Ok(Value::Str(text))
            }
            Tok::Int(text) => {
                self.advance();
                Ok(Value::Int(text))
            }
            Tok::Float(text) => {
                self.advance();
                Ok(Value::Float(text))
            }
            Tok::Keyword(Keyword::True) => {
                self.advance();
                Ok(Value::Bool(true))
            }
            Tok::Keyword(Keyword::False) => {
                self.advance();
                Ok(Value::Bool(false))
            }
            Tok::Keyword(Keyword::Null) => {
                self.advance();
                Ok(Value::Null)
            }
            Tok::Ident(name) => {
                self.advance();
                if self.peek() == &Tok::LParen {
                    self.enter()?;
                    self.advance();
                    if !self.eat(&Tok::RParen) {
                        self.parse_value_list()?;
                        self.expect(&Tok::RParen)?;
                    }
                    self.leave();
                    return Ok(Value::Func);
                }
                let mut name = name;
                while self.peek() == &Tok::Dot {
                    self.advance();
                    let Tok::Ident(part) = self.peek().clone() else {
                        return Err(self.syntax_error());
                    };
                    self.advance();
                    name.push('.');
                    name.push_str(&part);
                }
                Ok(Value::Column(name))
            }
            Tok::LParen => self.parse_parenthesised(false),
            Tok::Op(sign @ ("-" | "+")) => {
                self.enter()?;
                self.advance();
                let operand = self.parse_value()?;
                self.leave();
                let minus = sign == "-";
                // `sqlparser` folds a sign over an integer literal into the literal,
                // and a second minus cancels the first (`sql.y` unary `-`).
                Ok(match operand {
                    Value::Int(digits) if minus => match digits.strip_prefix('-') {
                        Some(positive) => Value::Int(positive.to_owned()),
                        None => Value::Int(format!("-{digits}")),
                    },
                    Value::Int(digits) => Value::Int(digits),
                    operand => Value::Unary {
                        minus,
                        operand: Box::new(operand),
                    },
                })
            }
            _ => Err(self.syntax_error()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(input: &str) -> Result<ParsedQuery, String> {
        parse_query(input).map_err(|error| error.0)
    }

    fn filter(input: &str) -> Expr {
        parse(input).expect("query parses").filter.expect("filter")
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
                left: Value::Column("WorkflowType".into()),
                op: ComparisonOp::Eq,
                right: Value::Str("a\"b".into()),
            }
        );
        assert_eq!(
            filter("A = 'it''s'"),
            Expr::Comparison {
                left: Value::Column("A".into()),
                op: ComparisonOp::Eq,
                right: Value::Str("it's".into()),
            }
        );
    }

    #[test]
    fn signs_fold_into_integer_literals_only() {
        let Expr::Comparison { right, .. } = filter("A > -5") else {
            panic!()
        };
        assert_eq!(right, Value::Int("-5".into()));
        let Expr::Comparison { right, .. } = filter("A > - -5") else {
            panic!()
        };
        assert_eq!(right, Value::Int("5".into()));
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
