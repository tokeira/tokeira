//! SQL spelling of rejected signed operands. Conversion never visits the
//! inside of a call or subquery, but the error quotes the entire SQL node
//! (common/persistence/visibility/store/query/converter.go:544-559 @ v1.32.0).
//! Keep the spelling decisions on the tokens where the grammar knows their
//! role. Formatting is a flat pass even for unbounded CASE or arithmetic.

use super::{
    Keyword, NON_RESERVED, RESERVED_WORDS, Spanned, Tok, Value, is_letter, system_punctuation,
};

/// The grammar disambiguates tokens that print differently in different
/// roles, such as a minus sign, subtraction and an integer's folded sign.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Spelling {
    Default,
    Skip,
    Attached,
    Convert,
    Substr,
    Separator,
    Clock,
    Bare,
    Alias,
    Comma,
    Modulo,
    Negative,
    Unary,
    NestedUnary,
    ReverseLimit,
    Offset,
    NextOne,
    From,
}

/// Text supplied by the SQL node after its last token. This can coincide
/// with a spelling change, as in `SELECT CURRENT_TIMESTAMP` without FROM.
#[derive(Clone, Copy, Debug)]
pub(super) enum Suffix {
    None,
    Asc,
    FromDual,
    RowCount,
}

/// The range must include the sign and exactly one complete, validated
/// operand, including any deferred CASE bodies. SQL formatting follows
/// sqlparser v0.1.0, ast.go:325-331,1678-1687,1835-1849,2557-2559,
/// 2593-2600,2674-2686,2813-2820,2846-2848,3111-3124,3142-3151.
pub(super) fn signed_sql(tokens: &[Spanned]) -> String {
    let mut out = String::new();
    let mut space = false;
    let mut limits: Vec<(usize, String)> = Vec::new();
    for token in tokens {
        let form = token.spelling;
        if form == Spelling::Skip {
            continue;
        }
        // LIMIT count OFFSET n prints as LIMIT n, count. Each open
        // LIMIT keeps the start of its count until its own OFFSET.
        if form == Spelling::Offset {
            let (start, count) = limits.last_mut().expect("LIMIT before OFFSET");
            *count = out.split_off(*start);
            continue;
        }
        if space
            && !matches!(token.tok, Tok::RParen | Tok::Comma | Tok::Dot)
            && !matches!(form, Spelling::Attached | Spelling::Comma)
        {
            out.push(' ');
        }
        space = !matches!(token.tok, Tok::LParen | Tok::Dot) && form != Spelling::Unary;
        match form {
            Spelling::Skip | Spelling::Offset => unreachable!(),
            Spelling::NextOne => out.push_str("1 values"),
            Spelling::From => out.push_str("from"),
            Spelling::Convert => out.push_str("convert"),
            Spelling::Substr => out.push_str("substr"),
            Spelling::Separator => {
                // sql.y:2543-2550 puts the decoded separator between
                // single quotes without the SQLVal escape pass.
                out.push('\'');
                out.push_str(&token.text);
                out.push('\'');
            }
            Spelling::Clock => {
                out.push_str(&token.text);
                out.push_str("()");
            }
            Spelling::Bare => out.push_str(&token.text),
            Spelling::Alias => {
                out.push_str("as ");
                identifier(&mut out, &token.text);
            }
            Spelling::Comma => out.push(','),
            Spelling::Modulo => out.push('%'),
            Spelling::Negative => {
                out.push('-');
                out.push_str(&token.text);
            }
            Spelling::ReverseLimit => {
                out.push_str("limit");
                limits.push((out.len(), String::new()));
            }
            _ => {
                write_token(&mut out, token);
                if matches!(form, Spelling::Unary | Spelling::NestedUnary)
                    && token.tok == Tok::Reserved
                {
                    out.push(' ');
                }
            }
        }
        match token.suffix {
            Suffix::None => {}
            Suffix::Asc => out.push_str(" asc"),
            Suffix::FromDual => out.push_str(" from dual"),
            Suffix::RowCount => {
                let (_, count) = limits.pop().expect("LIMIT with OFFSET");
                out.push(',');
                out.push_str(&count);
            }
        }
    }
    out
}

fn write_token(out: &mut String, token: &Spanned) {
    match &token.tok {
        Tok::Ident(_) => identifier(out, &token.text),
        Tok::Str(text) => out.push_str(&Value::Str(text.clone()).to_sql()),
        Tok::Literal { sql, .. } | Tok::Select(sql) => out.push_str(sql),
        Tok::Op(op) => out.push_str(op),
        Tok::Keyword(Keyword::And) => out.push_str("and"),
        Tok::Keyword(Keyword::Or) => out.push_str("or"),
        Tok::Keyword(Keyword::Regexp) => out.push_str("regexp"),
        Tok::LParen => out.push('('),
        Tok::RParen => out.push(')'),
        Tok::Comma => out.push(','),
        Tok::Dot => out.push('.'),
        _ => out.push_str(&token.text),
    }
}

// Formatting drops redundant backquotes but escapes keywords and names
// which would tokenize differently (sqlparser v0.1.0, ast.go:3444-3472).
fn identifier(out: &mut String, name: &str) {
    let lower = name.to_ascii_lowercase();
    // formatID narrows each rune to uint16, including supplementary
    // characters. Only the ASCII values of those low bits can pass.
    let system = name.starts_with("@@");
    if name.chars().enumerate().any(|(i, ch)| {
        let Ok(byte) = u8::try_from(ch as u16) else {
            return true;
        };
        !(is_letter(&byte) || system && system_punctuation(byte) || i > 0 && byte.is_ascii_digit())
    }) || Keyword::from_word(name).is_some()
        || RESERVED_WORDS.contains(&lower.as_str())
        || NON_RESERVED.contains(lower.as_str())
    {
        out.push('`');
        out.push_str(&name.replace('`', "``"));
        out.push('`');
    } else {
        out.push_str(name);
    }
}
