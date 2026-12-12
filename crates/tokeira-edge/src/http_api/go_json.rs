//! Go's `encoding/json` error text for payload data the shorthand can't write.
//!
//! Under the payload shorthand, v1.32.0 decodes a `json/plain` payload's data
//! into a Go `interface{}` and a `json/protobuf` payload's data into a
//! `map[string]interface{}` with `encoding/json`'s `Unmarshal`, and an error
//! from that call becomes the message of the failed response
//! (`toJSONShorthand`, `internal/temporalcommonv1/payload_json.go:353-381` in
//! `go.temporal.io/api` v1.63.5, the module v1.32.0 builds against). This module
//! gives the text `Unmarshal` would give for the data a client can store:
//!
//! - a syntax error, found by walking the bytes as Go's scanner does, so the
//!   context, such as `looking for beginning of object key string`, and the
//!   offending byte match (`src/encoding/json/scanner.go:30-45, 159-612` in
//!   Go 1.26.8, the toolchain v1.32.0 builds with, without the `jsonv2`
//!   experiment);
//! - an array, string, number or `true`/`false` where an object is expected,
//!   and a number too large for a `float64` (`src/encoding/json/decode.go:135-140,
//!   516, 838-847, 922, 944, 989` there).
//!
//! It returns `None` for data `Unmarshal` accepts; the caller then has data Go
//! reads and Tokeira's decoder doesn't, which `.kiro/specs/edge-http-api-gateway/`
//! records.

use tokeira_runtime::go_quote::go_quote;

/// The Go type the data is decoded into.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Target {
    /// `interface{}`, for `json/plain` data.
    Any,
    /// `map[string]interface{}`, for `json/protobuf` data.
    Object,
}

/// Go's nesting bound, past which its scanner fails (`maxNestingDepth`,
/// `src/encoding/json/scanner.go:96`).
const MAX_NESTING_DEPTH: usize = 10_000;

/// The text of the error Go's `json.Unmarshal(data, &target)` returns, or `None`
/// when it returns none.
pub(super) fn unmarshal_error(data: &[u8], target: Target) -> Option<String> {
    if let Err(message) = check_valid(data) {
        return Some(message);
    }
    // The data is valid JSON, so its first byte that isn't space names the kind
    // of its top-level value. Go skips a value of the wrong kind whole, so a
    // number inside it is never converted and the kind is the only error.
    if target == Target::Object {
        let kind = match data.iter().find(|byte| !is_space(**byte)) {
            Some(b'[') => Some("array"),
            Some(b'"') => Some("string"),
            Some(b't' | b'f') => Some("bool"),
            Some(b'{' | b'n') => None,
            _ => Some("number"),
        };
        if let Some(kind) = kind {
            return Some(type_error(kind, "map[string]interface {}"));
        }
    }
    // Every number decoded into an `interface{}` goes through
    // `strconv.ParseFloat`, which fails only when the value is out of range;
    // Go keeps the first such error in document order.
    first_overflowing_number(data)
        .map(|literal| type_error(&format!("number {literal}"), "float64"))
}

fn type_error(value: &str, go_type: &str) -> String {
    format!("json: cannot unmarshal {value} into Go value of type {go_type}")
}

fn first_overflowing_number(data: &[u8]) -> Option<String> {
    let mut index = 0;
    let mut in_string = false;
    while index < data.len() {
        let byte = data[index];
        if in_string {
            match byte {
                b'\\' => index += 1,
                b'"' => in_string = false,
                _ => {}
            }
            index += 1;
            continue;
        }
        match byte {
            b'"' => in_string = true,
            b'-' | b'0'..=b'9' => {
                let start = index;
                while index < data.len()
                    && matches!(data[index], b'0'..=b'9' | b'-' | b'+' | b'.' | b'e' | b'E')
                {
                    index += 1;
                }
                // The scanner accepted the literal, so it is ASCII. Rust and Go
                // both round to the nearest `f64`, so they agree on which
                // literals overflow to infinity.
                let literal = String::from_utf8_lossy(&data[start..index]);
                if literal.parse::<f64>().is_ok_and(f64::is_infinite) {
                    return Some(literal.into_owned());
                }
                continue;
            }
            _ => {}
        }
        index += 1;
    }
    None
}

fn is_space(byte: u8) -> bool {
    matches!(byte, b' ' | b'\t' | b'\r' | b'\n')
}

/// Go's quoting of the byte in a syntax error (`quoteChar`,
/// `src/encoding/json/scanner.go:600-612`): `string(c)` reads the byte as the
/// character with that code, so `0xff` is written as `ÿ`.
fn quote_char(byte: u8) -> String {
    match byte {
        b'\'' => r"'\''".to_owned(),
        b'"' => "'\"'".to_owned(),
        _ => {
            let quoted = go_quote(&char::from(byte).to_string());
            format!("'{}'", &quoted[1..quoted.len() - 1])
        }
    }
}

fn syntax_error(byte: u8, context: &str) -> String {
    format!("invalid character {} {context}", quote_char(byte))
}

#[derive(Clone, Copy, Debug)]
enum Step {
    BeginValueOrEmpty,
    BeginValue,
    BeginStringOrEmpty,
    BeginString,
    EndValue,
    EndTop,
    InString,
    InStringEscape,
    InStringEscapeHex(u8),
    Negative,
    Digits,
    Zero,
    Dot,
    Fraction,
    Exponent,
    ExponentSign,
    ExponentDigits,
    Literal(&'static [u8], usize),
}

#[derive(Clone, Copy, Debug)]
enum Parse {
    ObjectKey,
    ObjectValue,
    ArrayValue,
}

#[derive(Debug)]
struct Scanner {
    step: Step,
    stack: Vec<Parse>,
    end_top: bool,
}

/// Walk `data` as Go's `checkValid` does and return its error text.
fn check_valid(data: &[u8]) -> Result<(), String> {
    let mut scanner = Scanner {
        step: Step::BeginValue,
        stack: Vec::new(),
        end_top: false,
    };
    for byte in data {
        scanner.step(*byte)?;
    }
    if scanner.end_top {
        return Ok(());
    }
    // At the end Go feeds one space, which ends a number or reports the state
    // a space is invalid in, such as `invalid character ' ' in numeric
    // literal` for the data `-`.
    scanner.step(b' ')?;
    if scanner.end_top {
        Ok(())
    } else {
        Err("unexpected end of JSON input".to_owned())
    }
}

impl Scanner {
    fn step(&mut self, byte: u8) -> Result<(), String> {
        match self.step {
            Step::BeginValueOrEmpty => {
                if is_space(byte) {
                    Ok(())
                } else if byte == b']' {
                    self.end_value(byte)
                } else {
                    self.begin_value(byte)
                }
            }
            Step::BeginValue => self.begin_value(byte),
            Step::BeginStringOrEmpty => {
                if is_space(byte) {
                    Ok(())
                } else if byte == b'}' {
                    if let Some(top) = self.stack.last_mut() {
                        *top = Parse::ObjectValue;
                    }
                    self.end_value(byte)
                } else {
                    self.begin_string(byte)
                }
            }
            Step::BeginString => self.begin_string(byte),
            Step::EndValue => self.end_value(byte),
            // Go records this error and reports it at the next byte or at the
            // end, so reporting it now gives the same text.
            Step::EndTop if is_space(byte) => Ok(()),
            Step::EndTop => Err(syntax_error(byte, "after top-level value")),
            Step::InString => {
                match byte {
                    b'"' => self.step = Step::EndValue,
                    b'\\' => self.step = Step::InStringEscape,
                    0..0x20 => return Err(syntax_error(byte, "in string literal")),
                    _ => {}
                }
                Ok(())
            }
            Step::InStringEscape => match byte {
                b'b' | b'f' | b'n' | b'r' | b't' | b'\\' | b'/' | b'"' => {
                    self.step = Step::InString;
                    Ok(())
                }
                b'u' => {
                    self.step = Step::InStringEscapeHex(0);
                    Ok(())
                }
                _ => Err(syntax_error(byte, "in string escape code")),
            },
            Step::InStringEscapeHex(seen) => {
                if !byte.is_ascii_hexdigit() {
                    return Err(syntax_error(byte, "in \\u hexadecimal character escape"));
                }
                self.step = if seen == 3 {
                    Step::InString
                } else {
                    Step::InStringEscapeHex(seen + 1)
                };
                Ok(())
            }
            Step::Negative => match byte {
                b'0' => {
                    self.step = Step::Zero;
                    Ok(())
                }
                b'1'..=b'9' => {
                    self.step = Step::Digits;
                    Ok(())
                }
                _ => Err(syntax_error(byte, "in numeric literal")),
            },
            Step::Digits if byte.is_ascii_digit() => Ok(()),
            Step::Digits | Step::Zero => match byte {
                b'.' => {
                    self.step = Step::Dot;
                    Ok(())
                }
                b'e' | b'E' => {
                    self.step = Step::Exponent;
                    Ok(())
                }
                _ => self.end_value(byte),
            },
            Step::Dot if byte.is_ascii_digit() => {
                self.step = Step::Fraction;
                Ok(())
            }
            Step::Dot => Err(syntax_error(byte, "after decimal point in numeric literal")),
            Step::Fraction => match byte {
                b'0'..=b'9' => Ok(()),
                b'e' | b'E' => {
                    self.step = Step::Exponent;
                    Ok(())
                }
                _ => self.end_value(byte),
            },
            Step::Exponent if matches!(byte, b'+' | b'-') => {
                self.step = Step::ExponentSign;
                Ok(())
            }
            Step::Exponent | Step::ExponentSign if byte.is_ascii_digit() => {
                self.step = Step::ExponentDigits;
                Ok(())
            }
            Step::Exponent | Step::ExponentSign => {
                Err(syntax_error(byte, "in exponent of numeric literal"))
            }
            Step::ExponentDigits if byte.is_ascii_digit() => Ok(()),
            Step::ExponentDigits => self.end_value(byte),
            Step::Literal(word, next) => {
                let expected = word[next];
                if byte != expected {
                    let word = String::from_utf8_lossy(word);
                    let expected = char::from(expected);
                    return Err(syntax_error(
                        byte,
                        &format!("in literal {word} (expecting '{expected}')"),
                    ));
                }
                self.step = if next + 1 == word.len() {
                    Step::EndValue
                } else {
                    Step::Literal(word, next + 1)
                };
                Ok(())
            }
        }
    }

    fn begin_value(&mut self, byte: u8) -> Result<(), String> {
        self.step = match byte {
            _ if is_space(byte) => return Ok(()),
            b'{' => {
                self.step = Step::BeginStringOrEmpty;
                return self.push(byte, Parse::ObjectKey);
            }
            b'[' => {
                self.step = Step::BeginValueOrEmpty;
                return self.push(byte, Parse::ArrayValue);
            }
            b'"' => Step::InString,
            b'-' => Step::Negative,
            b'0' => Step::Zero,
            b'1'..=b'9' => Step::Digits,
            b't' => Step::Literal(b"true", 1),
            b'f' => Step::Literal(b"false", 1),
            b'n' => Step::Literal(b"null", 1),
            _ => return Err(syntax_error(byte, "looking for beginning of value")),
        };
        Ok(())
    }

    fn begin_string(&mut self, byte: u8) -> Result<(), String> {
        match byte {
            _ if is_space(byte) => Ok(()),
            b'"' => {
                self.step = Step::InString;
                Ok(())
            }
            _ => Err(syntax_error(
                byte,
                "looking for beginning of object key string",
            )),
        }
    }

    fn push(&mut self, byte: u8, parse: Parse) -> Result<(), String> {
        self.stack.push(parse);
        if self.stack.len() > MAX_NESTING_DEPTH {
            return Err(syntax_error(byte, "exceeded max depth"));
        }
        Ok(())
    }

    fn pop(&mut self) {
        self.stack.pop();
        if self.stack.is_empty() {
            self.step = Step::EndTop;
            self.end_top = true;
        } else {
            self.step = Step::EndValue;
        }
    }

    fn end_value(&mut self, byte: u8) -> Result<(), String> {
        let Some(top) = self.stack.last_mut() else {
            self.step = Step::EndTop;
            self.end_top = true;
            return self.step(byte);
        };
        if is_space(byte) {
            self.step = Step::EndValue;
            return Ok(());
        }
        match (*top, byte) {
            (Parse::ObjectKey, b':') => {
                *top = Parse::ObjectValue;
                self.step = Step::BeginValue;
            }
            (Parse::ObjectKey, _) => return Err(syntax_error(byte, "after object key")),
            (Parse::ObjectValue, b',') => {
                *top = Parse::ObjectKey;
                self.step = Step::BeginString;
            }
            (Parse::ObjectValue, b'}') | (Parse::ArrayValue, b']') => self.pop(),
            (Parse::ObjectValue, _) => {
                return Err(syntax_error(byte, "after object key:value pair"));
            }
            (Parse::ArrayValue, b',') => self.step = Step::BeginValue,
            (Parse::ArrayValue, _) => return Err(syntax_error(byte, "after array element")),
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Each expectation is the text Go 1.26.8's `json.Unmarshal` returns for the
    // input, read from `src/encoding/json/scanner.go` and `decode.go`.
    #[test]
    fn syntax_errors_carry_go_text() {
        for (data, expected) in [
            (&b""[..], "unexpected end of JSON input"),
            (b"   ", "unexpected end of JSON input"),
            (b"{\"a\":", "unexpected end of JSON input"),
            (b"\"abc", "unexpected end of JSON input"),
            (b"-", "invalid character ' ' in numeric literal"),
            (
                b"1.",
                "invalid character ' ' after decimal point in numeric literal",
            ),
            (
                b"1e",
                "invalid character ' ' in exponent of numeric literal",
            ),
            (
                b"nul",
                "invalid character ' ' in literal null (expecting 'l')",
            ),
            (
                b"not json",
                "invalid character 'o' in literal null (expecting 'u')",
            ),
            (
                b"hello",
                "invalid character 'h' looking for beginning of value",
            ),
            (
                b"{oops}",
                "invalid character 'o' looking for beginning of object key string",
            ),
            (b"{\"a\" 1}", "invalid character '1' after object key"),
            (
                b"{\"a\":1 2}",
                "invalid character '2' after object key:value pair",
            ),
            (b"[1 2]", "invalid character '2' after array element"),
            (b"1 2", "invalid character '2' after top-level value"),
            (b"{}x", "invalid character 'x' after top-level value"),
            (
                b"tx",
                "invalid character 'x' in literal true (expecting 'r')",
            ),
            (
                b"fals",
                "invalid character ' ' in literal false (expecting 'e')",
            ),
            (b"\"\\q\"", "invalid character 'q' in string escape code"),
            (
                b"\"\\u12g4\"",
                "invalid character 'g' in \\u hexadecimal character escape",
            ),
            (b"\"a\nb\"", "invalid character '\\n' in string literal"),
            (
                b"'a'",
                "invalid character '\\'' looking for beginning of value",
            ),
            (
                b"[\"a\",]",
                "invalid character ']' looking for beginning of value",
            ),
            (
                b"\xff",
                "invalid character 'ÿ' looking for beginning of value",
            ),
            (
                b"\x80",
                "invalid character '\\u0080' looking for beginning of value",
            ),
            (
                b"\x7f",
                "invalid character '\\x7f' looking for beginning of value",
            ),
            (
                b"\\",
                "invalid character '\\\\' looking for beginning of value",
            ),
        ] {
            assert_eq!(
                unmarshal_error(data, Target::Any).as_deref(),
                Some(expected),
                "{data:?}"
            );
        }
    }

    #[test]
    fn valid_data_has_no_error() {
        for data in [
            &b"null"[..],
            b" 1 ",
            b"-0.5e+10",
            b"[]",
            b"[[], {}]",
            b"{\"a\":[1,\"\\u00e9\",true,false,null]}",
            b"\"\xff\"",
            b"1e-400",
        ] {
            assert_eq!(unmarshal_error(data, Target::Any), None, "{data:?}");
        }
    }

    #[test]
    fn a_value_that_is_not_an_object_names_its_kind() {
        for (data, kind) in [
            (&b"[1]"[..], "array"),
            (b" \"a\"", "string"),
            (b"1e400", "number"),
            (b"true", "bool"),
        ] {
            assert_eq!(
                unmarshal_error(data, Target::Object),
                Some(format!(
                    "json: cannot unmarshal {kind} into Go value of type map[string]interface {{}}"
                ))
            );
        }
        assert_eq!(unmarshal_error(b"null", Target::Object), None);
        assert_eq!(unmarshal_error(b"{}", Target::Object), None);
    }

    #[test]
    fn a_number_too_large_for_a_float64_is_named() {
        assert_eq!(
            unmarshal_error(b"{\"a\":\"1e999\",\"b\":[1,-1e400,2e400]}", Target::Object).as_deref(),
            Some("json: cannot unmarshal number -1e400 into Go value of type float64")
        );
        assert_eq!(
            unmarshal_error(b"1E309", Target::Any).as_deref(),
            Some("json: cannot unmarshal number 1E309 into Go value of type float64")
        );
    }

    #[test]
    fn nesting_past_go_bound_fails() {
        let deep = "[".repeat(MAX_NESTING_DEPTH + 1);
        assert_eq!(
            unmarshal_error(deep.as_bytes(), Target::Any).as_deref(),
            Some("invalid character '[' exceeded max depth")
        );
        let ok = format!(
            "{}{}",
            "[".repeat(MAX_NESTING_DEPTH),
            "]".repeat(MAX_NESTING_DEPTH)
        );
        assert_eq!(unmarshal_error(ok.as_bytes(), Target::Any), None);
    }
}
