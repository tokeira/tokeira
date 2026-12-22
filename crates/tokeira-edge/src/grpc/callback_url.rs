//! Parse URLs for Nexus endpoint and callback admission. The policy sees
//! Go's decoded Host and prints URL.String() on refusal, while delivery keeps
//! the caller's original URL (chasm/lib/callback/config.go:100-149 @ v1.32.0).
//! The Go sources below are from Go 1.26.8 (go.mod:3 @ v1.32.0).

use tokeira_runtime::go_quote::{go_quote, go_quote_bytes};

/// Only callback address policy needs the decoded host and display URL.
/// Endpoint admission checks the scheme even for relative references.
#[derive(Debug)]
pub(crate) struct CallbackUrl {
    pub(crate) scheme: String,
    // A percent escape can decode to an arbitrary byte, even in a UTF-8 URL.
    pub(super) host: Vec<u8>,
    pub(super) display: String,
}

/// Return Go's parse diagnostic before applying endpoint or callback policy
/// (service/frontend/nexus_endpoint_client.go:351-362 and chasm/lib/callback/config.go:105-111 @ v1.32.0).
pub(crate) fn parse(raw: &str) -> Result<CallbackUrl, String> {
    // Go quotes only the part being parsed. A fragment error alone includes
    // the fragment in the input (net/url/url.go:40,399-412).
    let (base, fragment) = raw.split_once('#').unwrap_or((raw, ""));
    let mut url = parse_base(base).map_err(|why| format!("parse {}: {why}", go_quote(base)))?;
    if !fragment.is_empty() {
        url.display.push('#');
        let value = escaped_path_or_fragment(fragment, Part::Fragment)
            .map_err(|why| format!("parse {}: {why}", go_quote(raw)))?;
        url.display.push_str(&value);
    }
    Ok(url)
}

fn parse_base(base: &str) -> Result<CallbackUrl, String> {
    // Control bytes are rejected even in a raw query. Percent escapes in
    // that query and in opaque URLs are never decoded (net/url/url.go:432-483).
    if base.bytes().any(|b| b.is_ascii_control()) {
        return Err("net/url: invalid control character in URL".into());
    }
    let (path, query) = base.split_at(base.find('?').unwrap_or(base.len()));
    let (scheme, rest) = match path.split_once(':') {
        Some(("", _)) => return Err("missing protocol scheme".into()),
        Some((s, tail))
            if s.as_bytes()[0].is_ascii_alphabetic()
                && s.bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"+-.".contains(&b)) =>
        {
            (s.to_ascii_lowercase(), tail)
        }
        Some((s, _)) if !s.contains('/') => {
            return Err("first path segment in URL cannot contain colon".into());
        }
        _ => (String::new(), path),
    };
    let mut display = String::new();
    let mut host = Vec::new();
    if !scheme.is_empty() {
        display.push_str(&scheme);
        display.push(':');
    }
    if !scheme.is_empty() && !rest.starts_with('/') {
        display.push_str(rest);
    } else {
        let mut path = rest;
        // A relative reference starting with three slashes is entirely a path.
        // Host errors take precedence over userinfo (net/url/url.go:486-545).
        if let Some(after) = rest.strip_prefix("//")
            && (!scheme.is_empty() || !after.starts_with('/'))
        {
            let (authority, tail) = after.split_at(after.find('/').unwrap_or(after.len()));
            path = tail;
            let (user, address) = authority
                .rsplit_once('@')
                .map_or((None, authority), |(user, host)| (Some(user), host));
            host = parse_host(address, &scheme)?;
            if !authority.is_empty() || !path.is_empty() {
                display.push_str("//");
            }
            if let Some(user) = user {
                if !user
                    .bytes()
                    .all(|b| unreserved(b) || b":!$&'()*+,;=%@".contains(&b))
                {
                    return Err("net/url: invalid userinfo".into());
                }
                let (name, password) = user
                    .split_once(':')
                    .map_or((user, None), |(u, p)| (u, Some(p)));
                display.push_str(&escape(&decode(name, Part::User)?, Part::User));
                if let Some(password) = password {
                    display.push(':');
                    display.push_str(&escape(&decode(password, Part::User)?, Part::User));
                }
                display.push('@');
            }
            display.push_str(&escape(&host, Part::Host));
        }
        let path = escaped_path_or_fragment(path, Part::Path)?;
        if display.is_empty() && path.split('/').next().is_some_and(|s| s.contains(':')) {
            display.push_str("./");
        }
        display.push_str(&path);
    }
    display.push_str(query);
    Ok(CallbackUrl {
        scheme,
        host,
        display,
    })
}

fn parse_host(host: &str, scheme: &str) -> Result<Vec<u8>, String> {
    // HTTP(S) uses the first colon. Other schemes allow multiple addresses
    // and check only the last port. A port has no numeric range check
    // (net/url/url.go:549-639,762-775 and internal/godebugs/table.go:75).
    let port = |suffix: &str| {
        if suffix.is_empty()
            || suffix
                .strip_prefix(':')
                .is_some_and(|s| s.bytes().all(|b| b.is_ascii_digit()))
        {
            Ok(())
        } else {
            Err(format!("invalid port {} after host", go_quote(suffix)))
        }
    };
    match host.rfind('[') {
        Some(0) => {
            let end = host.rfind(']').ok_or("missing ']' in host")?;
            let suffix = &host[end + 1..];
            port(suffix)?;
            let literal = &host[1..end];
            let (ip, zone) = literal.split_at(literal.find("%25").unwrap_or(literal.len()));
            let mut address = decode(ip, Part::Host)?;
            address.extend(decode(zone, Part::Zone)?);
            check_literal(&address)?;
            let mut decoded = vec![b'['];
            decoded.extend(address);
            decoded.push(b']');
            decoded.extend_from_slice(suffix.as_bytes());
            Ok(decoded)
        }
        Some(_) => Err("invalid IP-literal".into()),
        None => {
            let colon = if matches!(scheme, "http" | "https") {
                host.find(':')
            } else {
                host.rfind(':')
            };
            if let Some(i) = colon {
                port(&host[i..])?;
            }
            decode(host, Part::Host)
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Part {
    Host,
    Zone,
    User,
    Path,
    Fragment,
}

fn unreserved(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b"-_.~".contains(&b)
}

// Each component has a different set of literal delimiters. Go uses the
// same table for host validation and rendering (net/url/gen_encoding_table.go:153-228).
fn literal(b: u8, part: Part) -> bool {
    unreserved(b)
        || match part {
            Part::Host | Part::Zone => b"!$&'()*+,;=:[]<>\"".contains(&b),
            Part::User => b"$&+,;=".contains(&b),
            Part::Path => b"$&+,;=/:@".contains(&b),
            Part::Fragment => b"$&+,;=/:@?!()*".contains(&b),
        }
}

fn decode(s: &str, part: Part) -> Result<Vec<u8>, String> {
    let mut bytes = s.as_bytes();
    let mut decoded = Vec::with_capacity(bytes.len());
    while let Some(&b) = bytes.first() {
        if b == b'%' {
            // EscapeError quotes up to three bytes, even when the third
            // splits a UTF-8 character (net/url/url.go:67-76,106-151).
            let escape = &bytes[..bytes.len().min(3)];
            let invalid = || format!("invalid URL escape {}", go_quote_bytes(escape));
            let [_, hi, lo] = *escape else {
                return Err(invalid());
            };
            let hex = |b: u8| char::from(b).to_digit(16).ok_or_else(invalid);
            let value = (hex(hi)? * 16 + hex(lo)?) as u8;
            if value != b'%'
                && ((part == Part::Host && value.is_ascii())
                    || (part == Part::Zone && value != b' ' && !literal(value, Part::Host)))
            {
                return Err(invalid());
            }
            decoded.push(value);
            bytes = &bytes[3..];
        } else {
            if matches!(part, Part::Host | Part::Zone) && b.is_ascii() && !literal(b, part) {
                return Err(format!(
                    "invalid character {} in host name",
                    go_quote_bytes(&[b])
                ));
            }
            decoded.push(b);
            bytes = &bytes[1..];
        }
    }
    Ok(decoded)
}

fn escape(bytes: &[u8], part: Part) -> String {
    const HEX: &[u8] = b"0123456789ABCDEF";
    let mut text = String::with_capacity(bytes.len());
    for &b in bytes {
        if literal(b, part) {
            text.push(char::from(b));
        } else {
            text.push('%');
            text.push(char::from(HEX[usize::from(b >> 4)]));
            text.push(char::from(HEX[usize::from(b & 15)]));
        }
    }
    text
}

fn escaped_path_or_fragment(raw: &str, part: Part) -> Result<String, String> {
    let decoded = decode(raw, part)?;
    // URL.String preserves a valid original encoding. One space makes the
    // entire component use its default escaping (net/url/url.go:687-723,750-757,816-864).
    if raw
        .bytes()
        .all(|b| literal(b, part) || b"!'()*[]%".contains(&b))
    {
        Ok(raw.into())
    } else {
        Ok(escape(&decoded, part))
    }
}

// Brackets require IPv6. Go wraps malformed addresses with the precise
// netip diagnostic, but a well-formed IPv4 address has a different error
// (net/url/url.go:596-606 and net/netip/netip.go:114-151).
fn check_literal(input: &[u8]) -> Result<(), String> {
    let error = |msg: &str, at: &[u8]| {
        let mut text = format!("invalid host: ParseAddr({}): {msg}", go_quote_bytes(input));
        if !at.is_empty() {
            text.push_str(&format!(" (at {})", go_quote_bytes(at)));
        }
        text
    };
    let check_v4 = |bytes: &[u8]| {
        let mut dots = 0;
        let mut octet = None;
        for (i, &b) in bytes.iter().enumerate() {
            if b.is_ascii_digit() {
                if octet == Some(0) {
                    return Err(error("IPv4 field has octet with leading zero", &[]));
                }
                let value = octet.unwrap_or(0u16) * 10 + u16::from(b - b'0');
                if value > 255 {
                    return Err(error("IPv4 field has value >255", &[]));
                }
                octet = Some(value);
            } else if b == b'.' {
                if octet.is_none() || i + 1 == bytes.len() {
                    return Err(error(
                        "IPv4 field must have at least one digit",
                        &bytes[i..],
                    ));
                }
                dots += 1;
                if dots > 3 {
                    return Err(error("IPv4 address too long", &[]));
                }
                octet = None;
            } else {
                return Err(error("unexpected character", &bytes[i..]));
            }
        }
        if dots != 3 {
            return Err(error("IPv4 address too short", &[]));
        }
        Ok(())
    };
    match input.iter().find(|&&b| b".:%".contains(&b)) {
        None => return Err(error("unable to parse IP", &[])),
        Some(b'%') => return Err(error("missing IPv6 address", &[])),
        Some(b'.') => {
            check_v4(input)?;
            return Err("invalid IP-literal".into());
        }
        _ => {}
    }
    // Count 16-bit fields to locate the same unparsed suffix as ParseAddr.
    // A dotted tail consumes two fields, and :: must stand for at least one
    // omitted field (net/netip/netip.go:154-190,205-341).
    let mut parts = input.splitn(2, |&b| b == b'%');
    let mut rest = parts.next().unwrap_or_default();
    if parts.next() == Some(&[]) {
        return Err(error("zone must be a non-empty string", &[]));
    }
    let mut compressed = rest.starts_with(b"::");
    if compressed {
        rest = &rest[2..];
    }
    let mut fields = 0;
    while !rest.is_empty() {
        if fields == 8 {
            return Err(error("trailing garbage after address", rest));
        }
        let digits = rest.iter().take_while(|b| b.is_ascii_hexdigit()).count();
        if digits == 0 {
            return Err(error(
                "each colon-separated field must have at least one digit",
                rest,
            ));
        }
        if digits > 4 {
            return Err(error("each group must have 4 or less digits", rest));
        }
        if rest.get(digits) == Some(&b'.') {
            if !compressed && fields != 6 {
                return Err(error(
                    "embedded IPv4 address must replace the final 2 fields of the address",
                    rest,
                ));
            }
            if fields > 6 {
                return Err(error(
                    "too many hex fields to fit an embedded IPv4 at the end of the address",
                    rest,
                ));
            }
            check_v4(rest)?;
            fields += 2;
            break;
        }
        fields += 1;
        rest = &rest[digits..];
        if rest.is_empty() {
            break;
        }
        let Some(tail) = rest.strip_prefix(b":") else {
            return Err(error("unexpected character, want colon", rest));
        };
        if tail.is_empty() {
            return Err(error("colon must be followed by more characters", rest));
        }
        rest = if let Some(after) = tail.strip_prefix(b":") {
            if compressed {
                return Err(error("multiple :: in address", tail));
            }
            compressed = true;
            after
        } else {
            tail
        };
    }
    match (fields, compressed) {
        (8, true) => Err(error(
            "the :: must expand to at least one field of zeros",
            &[],
        )),
        (0..=7, false) => Err(error("address string too short", &[])),
        _ => Ok(()),
    }
}
