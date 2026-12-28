//! Schedule intervals retain nanoseconds and support days. Workflow cron
//! applies different rounding and minimums (service/worker/scheduler/calendar.go:
//! 305-325, common/primitives/timestamp/parse_duration.go:12-33 @ v1.32.0).

use std::{borrow::Cow, fmt::Write};

use super::{Duration, ProtoDuration, to_proto_duration};

// The day substitution precedes even error reporting. The replacement
// rounds to six decimal places in hours. Every digit run is inspected
// at most twice, as a whole number and as a possible fraction.
fn expand_days(text: &str) -> Cow<'_, str> {
    if !text.contains('d') {
        return Cow::Borrowed(text);
    }
    let mut result = String::new();
    let mut rest = text;
    while let Some(index) = rest.find(|c: char| c.is_ascii_digit() || c == '.') {
        result.push_str(&rest[..index]);
        rest = &rest[index..];
        let whole = digits(rest);
        let mut end = whole;
        if let Some(fraction) = rest[whole..].strip_prefix('.') {
            end += 1 + digits(fraction);
        }
        if let Some(after) = rest[end..].strip_prefix('d')
            && let Ok(days) = rest[..end].parse::<f64>()
            && days.is_finite()
        {
            let hours = days * 24.0;
            if hours.is_infinite() {
                result.push_str("+Infh");
            } else {
                write!(result, "{hours:.6}h").expect("writing to a string");
            }
            rest = after;
        } else {
            let skip = whole.max(1);
            result.push_str(&rest[..skip]);
            rest = &rest[skip..];
        }
    }
    result.push_str(rest);
    result.into()
}

fn digits(text: &str) -> usize {
    text.bytes().take_while(u8::is_ascii_digit).count()
}

// The time package escapes non-ASCII and control bytes individually,
// unlike strconv.Quote (Go 1.26.8 src/time/format.go:865-900,1605-1613).
fn quote(text: &str) -> String {
    let mut out = String::from("\"");
    for byte in text.bytes() {
        match byte {
            b'"' | b'\\' => {
                out.push('\\');
                out.push(char::from(byte));
            }
            32..=127 => out.push(char::from(byte)),
            _ => write!(out, "\\x{byte:02x}").expect("writing to a string"),
        }
    }
    out.push('"');
    out
}

/// Go truncates each fractional component to nanoseconds before
/// adding it. Fractional digits past the integer precision limit are
/// consumed without changing the scale (Go 1.26.8 src/time/format.go:
/// 1574-1603,1615-1728).
pub(super) fn parse_duration(input: &str) -> Result<ProtoDuration, String> {
    let text = expand_days(input);
    let invalid = || format!("time: invalid duration {}", quote(&text));
    let negative = text.starts_with('-');
    let mut rest = text.strip_prefix(['+', '-']).unwrap_or(&text);
    if rest == "0" {
        return Ok(ProtoDuration::default());
    }
    if rest.is_empty() {
        return Err(invalid());
    }
    let mut total = 0_u64;
    while !rest.is_empty() {
        let len = digits(rest);
        let amount = if len == 0 {
            0
        } else {
            rest[..len]
                .parse::<u64>()
                .ok()
                .filter(|&n| n <= 1 << 63)
                .ok_or_else(invalid)?
        };
        rest = &rest[len..];
        let mut fraction = 0_u64;
        let mut scale = 1.0;
        if let Some(tail) = rest.strip_prefix('.') {
            let n = digits(tail);
            for digit in tail[..n].bytes() {
                if fraction > i64::MAX as u64 / 10 {
                    break;
                }
                let next = fraction * 10 + u64::from(digit - b'0');
                if next > 1 << 63 {
                    break;
                }
                fraction = next;
                scale *= 10.0;
            }
            rest = &tail[n..];
        }
        if len == 0 && scale == 1.0 {
            return Err(invalid());
        }
        let end = rest
            .find(|c: char| c.is_ascii_digit() || c == '.')
            .unwrap_or(rest.len());
        let unit = match &rest[..end] {
            "ns" => 1,
            "us" | "µs" | "μs" => 1_000,
            "ms" => 1_000_000,
            "s" => 1_000_000_000,
            "m" => 60_000_000_000,
            "h" => 3_600_000_000_000,
            "" => return Err(format!("time: missing unit in duration {}", quote(&text))),
            unit => {
                return Err(format!(
                    "time: unknown unit {} in duration {}",
                    quote(unit),
                    quote(&text)
                ));
            }
        };
        rest = &rest[end..];
        let part = amount
            .checked_mul(unit)
            .and_then(|n| n.checked_add((fraction as f64 * (unit as f64 / scale)) as u64))
            .filter(|&n| n <= 1 << 63)
            .ok_or_else(invalid)?;
        total = total.wrapping_add(part);
        if total > 1 << 63 {
            return Err(invalid());
        }
    }
    let nanos = if negative {
        total.wrapping_neg() as i64
    } else {
        i64::try_from(total).map_err(|_| invalid())?
    };
    Ok(to_proto_duration(Duration::nanoseconds(nanos)))
}
