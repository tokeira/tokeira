//! Redirects of the Nexus requests, as Go's `http.Client` follows them.
//!
//! v1.32.0 sends starts, cancels and completions with a plain `http.Client`, which has no
//! rule of its own for redirects (`chasm/lib/nexusoperation/fx.go:131`,
//! `chasm/lib/callback/fx.go:38` and `common/rpc/rpc.go:396 @ v1.32.0`). reqwest's rule
//! differs: it sends the body of a 307 or 308 to the new address, with all headers. So
//! [`super::tls`] turns that rule off, and every request goes through [`send`].

use reqwest::{
    Method, StatusCode,
    header::{
        AUTHORIZATION, CONTENT_ENCODING, CONTENT_LANGUAGE, CONTENT_LOCATION, CONTENT_TYPE, COOKIE,
        HeaderMap, HeaderName, HeaderValue, LOCATION, PROXY_AUTHENTICATE, PROXY_AUTHORIZATION,
        REFERER, WWW_AUTHENTICATE,
    },
};
use tokio::time::Instant;
use url::Url;

use super::{post_error, transport_error};
use crate::nexus::NexusTransportError;

/// Go stops at the tenth redirect, so this many requests go out at most
/// (`src/net/http/client.go:833-838` in Go 1.26.8).
const MOST_REQUESTS: usize = 10;

/// They describe a body, which doesn't go along (`src/net/http/client.go:818-823` in Go
/// 1.26.8).
const OF_THE_BODY: [HeaderName; 4] = [
    CONTENT_ENCODING,
    CONTENT_LANGUAGE,
    CONTENT_LOCATION,
    CONTENT_TYPE,
];

/// They don't go to another domain (`src/net/http/client.go:814-816` in Go 1.26.8).
const OF_THE_DOMAIN: [HeaderName; 6] = [
    AUTHORIZATION,
    WWW_AUTHENTICATE,
    COOKIE,
    HeaderName::from_static("cookie2"),
    PROXY_AUTHORIZATION,
    PROXY_AUTHENTICATE,
];

/// Send `request` to `url` and follow the redirects that Go would follow.
///
/// A 301, 302 or 303 goes on as a GET without a body and with the other headers, a callback's
/// token included. A 307 or 308 asks for the same request again. v1.32.0 hands its bodies over
/// as readers that can be read only once, so Go gives that answer back and the sender tries the
/// first address again later. Only a cancel has no body and goes on
/// (`redirectBehavior`, `src/net/http/client.go:512-540` in Go 1.26.8, with
/// `common/nexus/nexusrpc/completion.go:56-135`, `client.go:252-265` and
/// `handle.go:24-33 @ v1.32.0`).
///
/// The timeout of `request` covers the redirects too, as v1.32.0's context does. `failed` puts
/// the first address into an error. One of a later request names that request's address.
pub(super) async fn send(
    request: reqwest::RequestBuilder,
    url: &Url,
    failed: impl Fn(NexusTransportError) -> NexusTransportError,
) -> Result<reqwest::Response, NexusTransportError> {
    let (http, request) = request.build_split();
    let request = request.map_err(|error| failed(transport_error(url, error)))?;
    let deadline = request.timeout().map(|timeout| Instant::now() + *timeout);
    let has_body = request.body().is_some();
    let mut method = request.method().clone();
    let mut headers = request.headers().clone();
    // reqwest has made this one from the login in the URL, and marks only such a value. Go
    // makes it for each request anew (`src/net/http/client.go:251-257` in Go 1.26.8).
    if headers
        .get(AUTHORIZATION)
        .is_some_and(HeaderValue::is_sensitive)
    {
        headers.remove(AUTHORIZATION);
    }
    let mut response = http
        .execute(request)
        .await
        .map_err(|error| failed(transport_error(url, error)))?;

    let mut at = url.clone();
    for sent in 1.. {
        match response.status() {
            StatusCode::MOVED_PERMANENTLY | StatusCode::FOUND | StatusCode::SEE_OTHER => {
                method = Method::GET;
                for name in &OF_THE_BODY {
                    headers.remove(name);
                }
            }
            StatusCode::TEMPORARY_REDIRECT | StatusCode::PERMANENT_REDIRECT if !has_body => {}
            _ => break,
        }
        let location = response.headers().get(LOCATION).map(HeaderValue::as_bytes);
        let Some(location) = location.filter(|location| !location.is_empty()) else {
            break;
        };
        let location = String::from_utf8_lossy(location);
        let at_last = |url: &Url, error| Err(post_error(url.as_str(), &[], None, error));
        let next = match at.join(&location) {
            Ok(next) => next,
            Err(error) => {
                let error = format!("failed to parse Location header {location:?}: {error}");
                return at_last(&at, NexusTransportError::Request(error));
            }
        };
        if sent == MOST_REQUESTS {
            let error = format!("stopped after {MOST_REQUESTS} redirects");
            return at_last(&next, NexusTransportError::Request(error));
        }
        // Against the first address and not the last one, and for good.
        if !same_domain_or_below(&next, url) {
            for name in &OF_THE_DOMAIN {
                headers.remove(name);
            }
        }
        let mut request = http
            .request(method.clone(), next.clone())
            .headers(with_referer(&headers, &at, &next));
        if let Some(deadline) = deadline {
            request = request.timeout(deadline.saturating_duration_since(Instant::now()));
        }
        response = match request.send().await {
            Ok(response) => response,
            Err(error) => return at_last(&next, transport_error(&next, error)),
        };
        at = next;
    }
    Ok(response)
}

/// `refererForURL`, `src/net/http/client.go:147-171` in Go 1.26.8.
fn with_referer(headers: &HeaderMap, from: &Url, to: &Url) -> HeaderMap {
    let mut headers = headers.clone();
    let downgrade = from.scheme() == "https" && to.scheme() == "http";
    if downgrade || headers.get(REFERER).is_some_and(|own| !own.is_empty()) {
        return headers;
    }
    let mut from = from.clone();
    // Neither fails for an address that has just answered over HTTP.
    let _ = from.set_username("");
    let _ = from.set_password(None);
    if let Ok(from) = HeaderValue::from_str(from.as_str()) {
        headers.insert(REFERER, from);
    }
    headers
}

/// `shouldCopyHeaderOnRedirect`, `src/net/http/client.go:1005-1045` in Go 1.26.8. The port
/// doesn't count.
fn same_domain_or_below(url: &Url, parent: &Url) -> bool {
    let (Some(host), Some(parent)) = (url.host_str(), parent.host_str()) else {
        return false;
    };
    host == parent
        || (!host.contains([':', '%'])
            && host
                .strip_suffix(parent)
                .is_some_and(|below| below.ends_with('.')))
}

#[cfg(test)]
#[path = "redirect_tests.rs"]
mod tests;
