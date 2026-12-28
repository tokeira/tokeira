//! Decode the internal fairness hint on a scheduled activity. The ID stays
//! intact for history and cancellation. A partial hint must leave even an
//! absent priority untouched (service/history/api/respondworkflowtaskcompleted/workflow_task_completed_handler.go:474-490
//! and service/history/historybuilder/event_factory.go:238-249 @ v1.32.0).

use super::command::ScheduleActivityTaskCommandAttributes;

/// Change both fields together only after the whole weight parses.
pub(super) fn apply(attrs: &mut ScheduleActivityTaskCommandAttributes) {
    if let Some(rest) = attrs
        .activity_id
        .strip_prefix("x-temporal-internal-fairness-key[")
        && let Some((hint, _)) = rest.split_once(']')
        && let Some((key, weight)) = hint.split_once(':')
        && let Some(weight) = parse_weight(weight)
    {
        let priority = attrs.priority.get_or_insert_default();
        key.clone_into(&mut priority.fairness_key);
        priority.fairness_weight = weight;
    }
}

// strconv.ParseFloat(text, 32) accepts explicit infinities but returns an
// error for overflow. NaN alone has no sign. Go also accepts separators
// between digits and immediately after a hex prefix (internal/strconv/atof.go:37-67,
// 171-305,563-576,692-704 and internal/strconv/atoi.go:251-296 in Go 1.26.8).
fn parse_weight(text: &str) -> Option<f32> {
    let unsigned = text.strip_prefix(['+', '-']).unwrap_or(text);
    if let Some(hex) = unsigned
        .strip_prefix("0x")
        .or_else(|| unsigned.strip_prefix("0X"))
    {
        let (mantissa, exponent) = hex.split_once(['p', 'P'])?;
        let mantissa = strip_separators(mantissa, true)?;
        let exponent = strip_separators(exponent, false)?;
        let value = hex_weight(&mantissa, &exponent)?;
        return Some(if text.starts_with('-') { -value } else { value });
    }
    let value = strip_separators(text, false)?.parse::<f32>().ok()?;
    if value.is_infinite()
        && !unsigned.eq_ignore_ascii_case("inf")
        && !unsigned.eq_ignore_ascii_case("infinity")
        || value.is_nan() && !text.eq_ignore_ascii_case("nan")
    {
        return None;
    }
    Some(value)
}

fn strip_separators(text: &str, hex: bool) -> Option<std::borrow::Cow<'_, str>> {
    if !text.contains('_') {
        return Some(text.into());
    }
    let digit = |b: &u8| {
        if hex {
            b.is_ascii_hexdigit()
        } else {
            b.is_ascii_digit()
        }
    };
    let bytes = text.as_bytes();
    for (i, _) in text.match_indices('_') {
        let follows_digit = if i == 0 { hex } else { digit(&bytes[i - 1]) };
        if !follows_digit || !bytes.get(i + 1).is_some_and(digit) {
            return None;
        }
    }
    Some(text.replace('_', "").into())
}

// Rust's float parser accepts decimal input only. Keep eight significant
// hex digits and a sticky bit for all lower digits. That leaves at least
// 29 significant bits, enough for the 24-bit f32 significand and its
// rounding decision. Scaling this integer by a power of two is exact in
// f64 throughout the f32 range, including subnormals.
fn hex_weight(mantissa: &str, exponent: &str) -> Option<f32> {
    let magnitude = exponent.strip_prefix(['+', '-']).unwrap_or(exponent);
    if magnitude.is_empty() || !magnitude.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    let mut shift = magnitude.parse::<i64>().unwrap_or(i64::MAX);
    if exponent.starts_with('-') {
        shift = -shift;
    }
    let (whole, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    if whole.is_empty() && fraction.is_empty() {
        return None;
    }
    shift = shift.saturating_sub(4 * fraction.len() as i64);
    let mut significant = 0u32;
    let mut sticky = false;
    for c in whole.chars().chain(fraction.chars()) {
        let digit = c.to_digit(16)?;
        if significant <= u32::MAX >> 4 {
            significant = (significant << 4) | digit;
        } else {
            shift = shift.saturating_add(4);
            sticky |= digit != 0;
        }
    }
    if significant == 0 {
        return Some(0.0);
    }
    // Outside the f64 exponent range the result is already zero or
    // overflow in f32. Bound the exponent before narrowing to powi's i32.
    let shift = shift.clamp(i64::from(f64::MIN_EXP), i64::from(f64::MAX_EXP)) as i32;
    let value = (f64::from(significant | u32::from(sticky)) * 2.0f64.powi(shift)) as f32;
    value.is_finite().then_some(value)
}
