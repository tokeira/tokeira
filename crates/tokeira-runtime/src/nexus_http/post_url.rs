//! Diagnostic URLs for Nexus POST failures. The request still goes through
//! reqwest. Its parsed URL has already lost the original authority and the
//! distinction between an empty path and a slash when an error is reported.

use percent_encoding::{
    AsciiSet, NON_ALPHANUMERIC, percent_decode_str, percent_encode, utf8_percent_encode,
};
use url::Url;

use crate::{go_quote::go_quote_bytes, nexus::NexusTransportError};

// Go 1.26.8 src/net/url/gen_encoding_table.go:153-225 distinguishes
// escaping an individual path segment from escaping a complete path.
const QUERY: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'_')
    .remove(b'.')
    .remove(b'~');
/// Characters escaped within a single service, operation or link path component.
pub(super) const SEGMENT: &AsciiSet = &QUERY
    .remove(b'$')
    .remove(b'&')
    .remove(b'+')
    .remove(b':')
    .remove(b'=')
    .remove(b'@');
const PATH: &AsciiSet = &SEGMENT.remove(b'/').remove(b';').remove(b',');
const USER: &AsciiSet = &PATH.add(b'/').add(b':').add(b'@');
const FRAGMENT: &AsciiSet = &PATH
    .remove(b'?')
    .remove(b'!')
    .remove(b'(')
    .remove(b')')
    .remove(b'*');

/// Render the URL only on failure. A callback uses the supplied URL verbatim
/// apart from Go's escaping and password masking. Start and cancel first join
/// their route to the endpoint (common/nexus/nexusrpc/client.go:258-265,
/// common/nexus/nexusrpc/handle.go:25-26 and common/nexus/nexusrpc/completion.go:56 @ v1.32.0).
pub(crate) fn post_error(
    address: &str,
    segments: &[&str],
    callback: Option<&str>,
    error: NexusTransportError,
) -> NexusTransportError {
    let Some(url) = quoted_url(address, segments, callback) else {
        return error;
    };
    // Preserve deadline identity so start can hide the URL on timeout
    // (components/nexusoperations/executors.go:558-565,861-865 @ v1.32.0
    // and Go 1.26.8 src/net/url/url.go:40).
    let message = format!("Post {url}: {error}");
    match error {
        NexusTransportError::Deadline(_) => NexusTransportError::Deadline(message),
        NexusTransportError::Request(_) => NexusTransportError::Request(message),
    }
}

fn quoted_url(address: &str, segments: &[&str], callback: Option<&str>) -> Option<String> {
    let parsed = Url::parse(address).ok()?;
    let (_, rest) = address.split_once("://")?;
    let (authority, tail) = rest.split_at(rest.find(['/', '?', '#']).unwrap_or(rest.len()));
    if authority.is_empty() || authority.contains('\\') {
        return None;
    }
    let mut result = format!("{}://", parsed.scheme()).into_bytes();
    // http.Client uses stripPassword, which writes the decoded username
    // and three stars even for an empty password. Never format the password
    // (Go 1.26.8 src/net/http/client.go:622-638,1047-1053 and src/net/url/url.go:514-544).
    let host = if let Some((user, host)) = authority.rsplit_once('@') {
        if let Some((name, _)) = user.split_once(':') {
            result.extend(percent_decode_str(name));
            result.extend_from_slice(b":***@");
        } else {
            let name: Vec<_> = percent_decode_str(user).collect();
            result.extend_from_slice(percent_encode(&name, USER).to_string().as_bytes());
            result.push(b'@');
        }
        host
    } else {
        authority
    };
    // URL.String preserves host spelling and an explicit default port.
    // NewRequest removes only an empty port (Go 1.26.8 src/net/url/url.go:834-863
    // and src/net/http/request.go:910-911).
    let host = host.strip_suffix(':').unwrap_or(host);
    result.extend_from_slice(
        utf8_percent_encode(host, percent_encoding::CONTROLS)
            .to_string()
            .as_bytes(),
    );
    let (tail, fragment) = tail.split_once('#').unwrap_or((tail, ""));
    let (path, query) = tail
        .split_once('?')
        .map_or((tail, None), |(p, q)| (p, Some(q)));
    let path = escaped(path, false);
    if segments.is_empty() {
        result.extend_from_slice(path.as_bytes());
    } else {
        // JoinPath cleans the escaped path, so an escaped slash inside a
        // service name never becomes a separator (src/net/url/url.go:1233-1251 in Go 1.26.8).
        let mut joined = path;
        for segment in segments {
            joined.push('/');
            joined.extend(utf8_percent_encode(segment, SEGMENT));
        }
        let mut parts = Vec::new();
        for part in joined.split('/') {
            match part {
                "" | "." => {}
                ".." => {
                    parts.pop();
                }
                _ => parts.push(part),
            }
        }
        result.push(b'/');
        result.extend_from_slice(parts.join("/").as_bytes());
    }
    if let Some(callback) = callback.filter(|c| !c.is_empty()) {
        result.push(b'?');
        result.extend_from_slice(callback_query(query.unwrap_or_default(), callback).as_bytes());
    } else if let Some(query) = query {
        result.push(b'?');
        result.extend_from_slice(query.as_bytes());
    }
    if !fragment.is_empty() {
        result.push(b'#');
        result.extend_from_slice(escaped(fragment, true).as_bytes());
    }
    Some(go_quote_bytes(&result))
}

// A valid raw spelling survives URL.String, including escape case. Otherwise
// Go escapes the decoded value (src/net/url/url.go:687-723,746-765 in Go 1.26.8).
fn escaped(raw: &str, fragment: bool) -> String {
    if raw.bytes().all(|b| {
        b.is_ascii_alphanumeric()
            || b"-_.~!$&'()*+,;=:@[]%/".contains(&b)
            || (b == b'?' && fragment)
    }) {
        return raw.to_owned();
    }
    let set = if fragment { FRAGMENT } else { PATH };
    percent_encode(&percent_decode_str(raw).collect::<Vec<_>>(), set).to_string()
}

// Setting callback replaces every previous value and sorts by decoded key
// (Go 1.26.8 src/net/url/url.go:959-1019). QueryEscape uses '+' for spaces.
fn callback_query(raw: &str, callback: &str) -> String {
    let mut pairs = Vec::new();
    // Go discards invalid pairs and preserves valid octets outside UTF-8.
    // Its default parameter limit discards the whole supplied query before
    // the client sets callback (src/net/url/url.go:940-988 in Go 1.26.8).
    if raw.split('&').count() <= 10_000 {
        for pair in raw.split('&').filter(|p| !p.is_empty() && !p.contains(';')) {
            let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
            let decode = |s: &str| super::decode_percent_bytes(s.replace('+', " ").as_bytes());
            if let (Some(k), Some(v)) = (decode(key), decode(value))
                && k != b"callback"
            {
                pairs.push((k, v));
            }
        }
    }
    pairs.push((b"callback".to_vec(), callback.as_bytes().to_vec()));
    pairs.sort_by(|a, b| a.0.cmp(&b.0));
    let escape = |s: &[u8]| percent_encode(s, QUERY).to_string().replace("%20", "+");
    pairs
        .into_iter()
        .map(|(k, v)| format!("{}={}", escape(&k), escape(&v)))
        .collect::<Vec<_>>()
        .join("&")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn post_errors_keep_the_original_authority_and_empty_path() {
        for (url, expected) in [
            (
                "HTTPS://user:p%40ss@ExAmPlE.org:443",
                "https://user:***@ExAmPlE.org:443",
            ),
            ("http://a%40b:@[::1]:80?x=1", "http://a@b:***@[::1]:80?x=1"),
            ("http://host:/a/../b%2fc", "http://host/a/../b%2fc"),
            (
                "https://Host/a b?q=1#hi there",
                "https://Host/a%20b?q=1#hi%20there",
            ),
        ] {
            assert_eq!(
                quoted_url(url, &[], None).unwrap(),
                format!(r#""{expected}""#)
            );
        }
    }

    #[test]
    fn post_errors_join_escaped_segments_and_set_the_callback_query() {
        assert_eq!(
            quoted_url(
                "https://Host:443/a//b/?z=%ff&bad=%zz&callback=old",
                &["a/b", "op;1"],
                Some("https://caller/~x")
            ),
            Some(
                r#""https://Host:443/a/b/a%2Fb/op%3B1?callback=https%3A%2F%2Fcaller%2F~x&z=%FF""#
                    .into()
            )
        );
    }
}
