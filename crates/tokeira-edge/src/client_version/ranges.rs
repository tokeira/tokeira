//! Reads version ranges as v1.32.0's `blang/semver` v4.0.0 reads them.
//!
//! The `semver` crate has another syntax for ranges, and it leaves a pre-release out
//! of a range that doesn't name one. Here a version is only compared, so `2.0.0-rc.1`
//! is in `<2.0.0`. An error's text reaches the caller, so it is Go's as well.
//!
//! Comparators with a space between them must all hold, and `||` separates
//! alternatives. A comparator is `=`, `==`, `!`, `!=`, `<`, `<=`, `>`, `>=` or nothing,
//! then a full version. A trailing `x` is a wildcard for the patch (`1.2.x`), or for
//! the minor and the patch (`1.x`).

use std::cmp::Ordering;

use semver::{BuildMetadata, Prerelease, Version};
use tokeira_runtime::go_quote::go_quote;

/// Read a version, which needs its three numbers and takes no leading `v`
/// (`Parse`, `semver.go:243-340` and `NewPRVersion`, `semver.go:351-378 @ v4.0.0`).
/// The build part is checked and dropped, since it never takes part in a comparison.
pub(super) fn parse_version(text: &str) -> Result<Version, String> {
    if text.is_empty() {
        return Err("Version string empty".to_owned());
    }
    let mut parts = text.splitn(3, '.');
    let (Some(major), Some(minor), Some(rest)) = (parts.next(), parts.next(), parts.next()) else {
        return Err("No Major.Minor.Patch elements found".to_owned());
    };
    let major = parse_number(major, "Major")?;
    let minor = parse_number(minor, "Minor")?;
    let (rest, build) = split_suffix(rest, '+');
    let (patch, pre) = split_suffix(rest, '-');
    let patch = parse_number(patch, "Patch")?;
    for part in pre.iter().flat_map(|pre| pre.split('.')) {
        if part.is_empty() {
            return Err("Prerelease is empty".to_owned());
        }
        if is_number(part) {
            if has_leading_zero(part) {
                return Err(format!(
                    "Numeric PreRelease version must not contain leading zeroes {}",
                    go_quote(part)
                ));
            }
            parse_uint(part)?;
        } else if !is_identifier(part) {
            return Err(format!(
                "Invalid character(s) found in prerelease {}",
                go_quote(part)
            ));
        }
    }
    for part in build.iter().flat_map(|build| build.split('.')) {
        if part.is_empty() {
            return Err("Build meta data is empty".to_owned());
        }
        if !is_identifier(part) {
            return Err(format!(
                "Invalid character(s) found in build meta data {}",
                go_quote(part)
            ));
        }
    }
    Ok(Version {
        major,
        minor,
        patch,
        pre: Prerelease::new(pre.unwrap_or_default()).expect("each identifier is checked above"),
        build: BuildMetadata::EMPTY,
    })
}

fn split_suffix(text: &str, separator: char) -> (&str, Option<&str>) {
    match text.split_once(separator) {
        Some((before, after)) => (before, Some(after)),
        None => (text, None),
    }
}

fn parse_number(text: &str, name: &str) -> Result<u64, String> {
    if !is_number(text) {
        return Err(format!(
            "Invalid character(s) found in {} number {}",
            name.to_ascii_lowercase(),
            go_quote(text)
        ));
    }
    if has_leading_zero(text) {
        return Err(format!(
            "{name} number must not contain leading zeroes {}",
            go_quote(text)
        ));
    }
    parse_uint(text)
}

// The callers admit digits only, so there are two ways left to fail.
fn parse_uint(text: &str) -> Result<u64, String> {
    text.parse().map_err(|_| {
        let reason = if text.is_empty() {
            "invalid syntax"
        } else {
            "value out of range"
        };
        format!("strconv.ParseUint: parsing {}: {reason}", go_quote(text))
    })
}

fn is_number(text: &str) -> bool {
    text.bytes().all(|byte| byte.is_ascii_digit())
}

fn is_identifier(text: &str) -> bool {
    text.bytes()
        .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
}

fn has_leading_zero(text: &str) -> bool {
    text.len() > 1 && text.starts_with('0')
}

/// Whether `version` is in `range` (`ParseRange`, `range.go:107-150 @ v4.0.0`).
///
/// The whole range is read, so an unreadable part is an error even when an earlier
/// alternative already holds the version.
pub(super) fn contains(range: &str, version: &Version) -> Result<bool, String> {
    let tokens = split_tokens(range);
    if tokens.first().is_some_and(|token| token == "||") {
        return Err("First element in range is '||'".to_owned());
    }
    if tokens.last().is_none_or(|token| token == "||") {
        return Err("Last element in range is '||'".to_owned());
    }
    // Go expands every wildcard before it reads the first version, which decides
    // which of two errors a caller sees.
    let alternatives = tokens
        .split(|token| token == "||")
        .map(|alternative| {
            alternative
                .iter()
                .map(|token| expand_wildcard(token))
                .collect::<Result<Vec<_>, _>>()
        })
        .collect::<Result<Vec<_>, _>>()?;
    let mut contained = false;
    for alternative in alternatives {
        // Nothing between two `||` holds no version.
        let mut holds = !alternative.is_empty();
        for comparator in alternative.concat() {
            holds &= compare(&comparator, version)?;
        }
        contained |= holds;
    }
    Ok(contained)
}

/// Split a range at its spaces, but not after an operator, so `>= 1.0.0` stays whole.
/// Go drops a token of one byte (`splitAndTrim`, `range.go:206-239 @ v4.0.0`).
fn split_tokens(range: &str) -> Vec<String> {
    let mut tokens = Vec::new();
    let mut start = 0;
    let mut previous = b' ';
    for (index, byte) in range.bytes().enumerate() {
        if byte != b' ' {
            previous = byte;
        } else if !matches!(previous, b'<' | b'>' | b'=') {
            tokens.push(&range[start..index]);
            start = index + 1;
        }
    }
    tokens.push(&range[start..]);
    tokens
        .into_iter()
        .filter(|token| token.len() > 1)
        .map(|token| token.replace(' ', ""))
        .collect()
}

fn split_operator(comparator: &str) -> Result<(&str, &str), String> {
    let digit = comparator
        .find(|character: char| character.is_ascii_digit())
        .ok_or_else(|| {
            format!(
                "Could not get version from string: {}",
                go_quote(comparator)
            )
        })?;
    let (operator, version) = comparator.split_at(digit);
    Ok((operator.trim(), version))
}

fn compare(comparator: &str, version: &Version) -> Result<bool, String> {
    let (operator, text) = split_operator(comparator)?;
    let unreadable = |what: &str, value: &str, reason: String| {
        format!(
            "Could not parse Range {}: Could not parse {what} {} in {}{reason}",
            go_quote(comparator),
            go_quote(value),
            go_quote(&format!("{operator}{text}")),
        )
    };
    let holds: fn(Ordering) -> bool = match operator {
        "" | "=" | "==" => Ordering::is_eq,
        "!" | "!=" => Ordering::is_ne,
        "<" => Ordering::is_lt,
        "<=" => Ordering::is_le,
        ">" => Ordering::is_gt,
        ">=" => Ordering::is_ge,
        _ => return Err(unreadable("comparator", operator, String::new())),
    };
    let bound =
        parse_version(text).map_err(|error| unreadable("version", text, format!(": {error}")))?;
    Ok(holds(version.cmp_precedence(&bound)))
}

/// Turn a comparator with a wildcard into those without one (`expandWildcardVersion`,
/// `range.go:331-396 @ v4.0.0`). `1.2.x` becomes `>=1.2.0 <1.3.0`.
///
/// Any `x` leads here, one in a pre-release as well, and Go goes on when it finds no
/// version above the wildcard. The bare operator that is left then fails to read, so
/// v1.32.0 refuses `>1.0.0-next`, and so does this.
fn expand_wildcard(comparator: &str) -> Result<Vec<String>, String> {
    if !comparator.contains('x') {
        return Ok(vec![comparator.to_owned()]);
    }
    let (operator, version) = split_operator(comparator)?;
    let mut lowest = version.replacen(".x.x", ".x", 1).replacen(".x", ".0", 1);
    if lowest.split('.').count() == 2 {
        lowest.push_str(".0");
    }
    let numbers = version.split('.').count();
    let above = match (version.ends_with(".x"), numbers) {
        (true, 2) => increment(&lowest, 0),
        (true, 3) => increment(&lowest, 1),
        _ => None,
    }
    .unwrap_or_default();
    Ok(match operator {
        ">" => vec![format!(">={above}")],
        ">=" => vec![format!(">={lowest}")],
        "<" => vec![format!("<{lowest}")],
        "<=" => vec![format!("<{above}")],
        "" | "=" | "==" => vec![format!(">={lowest}"), format!("<{above}")],
        "!" | "!=" => vec![format!("<{lowest}"), format!(">={above}")],
        // Go loses an operator that it doesn't know.
        _ => vec![lowest],
    })
}

fn increment(version: &str, index: usize) -> Option<String> {
    let mut parts = version.split('.').map(str::to_owned).collect::<Vec<_>>();
    let part = parts.get_mut(index)?;
    *part = part.parse::<u64>().ok()?.checked_add(1)?.to_string();
    Some(parts.join("."))
}

#[cfg(test)]
mod tests {
    use super::*;

    // Both tables hold what `blang/semver` v4.0.0 answers for the same input.
    #[test]
    fn versions_are_read_as_go_reads_them() {
        for version in ["1.2.3", "0.0.0", "1.2.3-rc.1+build.7", "1.2.3-0", "1.2.3+-"] {
            assert!(parse_version(version).is_ok(), "{version}");
        }
        for (version, expected) in [
            ("", "Version string empty"),
            ("1", "No Major.Minor.Patch elements found"),
            ("1.2", "No Major.Minor.Patch elements found"),
            (
                "v1.2.3",
                r#"Invalid character(s) found in major number "v1""#,
            ),
            (
                " 1.2.3",
                r#"Invalid character(s) found in major number " 1""#,
            ),
            (
                r#"a"b.1.2"#,
                r#"Invalid character(s) found in major number "a\"b""#,
            ),
            ("1.x.3", r#"Invalid character(s) found in minor number "x""#),
            (
                "1.2.3.4",
                r#"Invalid character(s) found in patch number "3.4""#,
            ),
            (
                "01.2.3",
                r#"Major number must not contain leading zeroes "01""#,
            ),
            (
                "1.02.3",
                r#"Minor number must not contain leading zeroes "02""#,
            ),
            (
                "1.2.03",
                r#"Patch number must not contain leading zeroes "03""#,
            ),
            ("1..3", r#"strconv.ParseUint: parsing "": invalid syntax"#),
            (
                "99999999999999999999.0.0",
                r#"strconv.ParseUint: parsing "99999999999999999999": value out of range"#,
            ),
            (
                "1.2.3-99999999999999999999",
                r#"strconv.ParseUint: parsing "99999999999999999999": value out of range"#,
            ),
            ("1.2.3-", "Prerelease is empty"),
            ("1.2.3-+", "Prerelease is empty"),
            ("1.2.3-a..b", "Prerelease is empty"),
            (
                "1.2.3-01",
                r#"Numeric PreRelease version must not contain leading zeroes "01""#,
            ),
            (
                "1.2.3-a_b",
                r#"Invalid character(s) found in prerelease "a_b""#,
            ),
            ("1.2.3+", "Build meta data is empty"),
            (
                "1.2.3+a_b",
                r#"Invalid character(s) found in build meta data "a_b""#,
            ),
        ] {
            assert_eq!(
                parse_version(version).expect_err(version),
                expected,
                "{version:?}"
            );
        }
    }

    #[test]
    fn ranges_hold_the_versions_that_go_says() {
        const VERSIONS: [&str; 11] = [
            "0.9.9",
            "1.0.0-rc.1",
            "1.0.0",
            "1.2.0",
            "1.2.9",
            "1.3.0",
            "1.32.0",
            "2.0.0-rc.1",
            "2.0.0",
            "2.0.1",
            "3.0.0",
        ];
        for (range, expected) in [
            (">=1.0.0 <2.0.0", &VERSIONS[2..8]),
            (">= 1.0.0 < 2.0.0", &VERSIONS[2..8]),
            ("  >=1.0.0   <2.0.0  ", &VERSIONS[2..8]),
            ("2 >=1.0.0", &VERSIONS[2..]),
            ("<2.0.0", &VERSIONS[..8]),
            ("<=2.0.0", &VERSIONS[..9]),
            (">2.0.0", &VERSIONS[9..]),
            ("1.2.0", &["1.2.0"]),
            ("=1.2.0", &["1.2.0"]),
            ("== 1.2.0", &["1.2.0"]),
            // An operator of one byte with a space after it is dropped.
            ("! 1.2.0", &["1.2.0"]),
            (
                "!=1.2.0 !3.0.0 >=1.0.0",
                &[
                    "1.0.0",
                    "1.2.9",
                    "1.3.0",
                    "1.32.0",
                    "2.0.0-rc.1",
                    "2.0.0",
                    "2.0.1",
                ],
            ),
            (
                "<1.0.0 || >=2.0.0",
                &["0.9.9", "1.0.0-rc.1", "2.0.0", "2.0.1", "3.0.0"],
            ),
            (
                ">=1.0.0 <1.3.0 || >2.0.0 !3.0.0",
                &["1.0.0", "1.2.0", "1.2.9", "2.0.1"],
            ),
            ("1.x", &VERSIONS[2..8]),
            ("1.2.x", &VERSIONS[3..5]),
            ("1.x.x", &["1.0.0"]),
            (">1.x", &VERSIONS[8..]),
            ("<=1.2.x", &VERSIONS[..5]),
            (">=1.2.x", &VERSIONS[3..]),
            ("<1.2.x", &VERSIONS[..3]),
            ("!=1.2.x", &[]),
            ("~1.2.x", &["1.2.0"]),
            (">=1.0.0-next", &VERSIONS[1..]),
        ] {
            let held = VERSIONS
                .into_iter()
                .filter(|version| {
                    let version = parse_version(version).expect("a version");
                    contains(range, &version).unwrap_or_else(|error| panic!("{range:?}: {error}"))
                })
                .collect::<Vec<_>>();
            assert_eq!(held, expected, "{range:?}");
        }
    }

    #[test]
    fn an_unreadable_range_gives_gos_reason() {
        let first = "First element in range is '||'";
        let last = "Last element in range is '||'";
        for (range, expected) in [
            ("", last),
            (" ", last),
            ("1", last),
            ("1.0.0 ||", last),
            ("||", first),
            ("|| 1.0.0", first),
            (
                "~1.0.0",
                r#"Could not parse Range "~1.0.0": Could not parse comparator "~" in "~1.0.0""#,
            ),
            (
                "=>1.0.0",
                r#"Could not parse Range "=>1.0.0": Could not parse comparator "=>" in "=>1.0.0""#,
            ),
            (
                ">=1.0",
                r#"Could not parse Range ">=1.0": Could not parse version "1.0" in ">=1.0": No Major.Minor.Patch elements found"#,
            ),
            (
                "1.0.0 || >=1.0",
                r#"Could not parse Range ">=1.0": Could not parse version "1.0" in ">=1.0": No Major.Minor.Patch elements found"#,
            ),
            (
                "1x",
                r#"Could not parse Range ">=1x": Could not parse version "1x" in ">=1x": No Major.Minor.Patch elements found"#,
            ),
            (
                "<1.0.0||>2.0.0",
                r#"Could not parse Range "<1.0.0||>2.0.0": Could not parse version "1.0.0||>2.0.0" in "<1.0.0||>2.0.0": Invalid character(s) found in patch number "0||>2.0.0""#,
            ),
            ("abc", r#"Could not get version from string: "abc""#),
            (">=", r#"Could not get version from string: ">=""#),
            (">1.0.0-next", r#"Could not get version from string: ">=""#),
        ] {
            let version = parse_version("1.0.0").expect("a version");
            assert_eq!(
                contains(range, &version).expect_err(range),
                expected,
                "{range:?}"
            );
        }
    }
}
