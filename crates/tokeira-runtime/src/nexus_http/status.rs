//! Preserve the HTTP status before consuming a Nexus response. Start,
//! cancellation and completion all quote the same Go Response.Status
//! (common/nexus/nexusrpc/client.go:98-103,375-376,425-452,
//! common/nexus/nexusrpc/handle.go:39-46 and
//! common/nexus/nexusrpc/completion.go:81-86 @ v1.32.0).

use super::{go_quote_bytes, http};

/// Capture the version and HTTP/1 extension together so error classification
/// can consume the entire body before deciding whether to quote the status.
#[derive(Debug)]
pub(crate) struct ResponseStatus {
    /// Numeric classification is independent of the protocol and reason.
    pub(super) code: http::StatusCode,
    version: http::Version,
    reason: Option<Vec<u8>>,
}

impl ResponseStatus {
    /// Save the reason before the body reader consumes the response.
    pub(super) fn read(
        response: &reqwest::Response,
        reason_phrase: fn(&http::Extensions) -> Option<&[u8]>,
    ) -> Self {
        Self {
            code: response.status(),
            version: response.version(),
            reason: reason_phrase(response.extensions()).map(<[u8]>::to_vec),
        }
    }

    /// Quote the complete status as Go quotes a byte string.
    pub(super) fn quoted(&self) -> String {
        // HTTP/2 carries only a number. Go synthesizes a space even for
        // an unknown code. HTTP/1 keeps the peer's phrase, including a
        // bare number (Go 1.26.8 net/http/h2_bundle.go:9695 and
        // net/http/response.go:168-175). Hyper omits canonical phrases
        // from extensions (hyper 1.10.1 src/proto/h1/role.rs:1041-1050,1147-1149).
        let mut line = self.code.as_str().as_bytes().to_vec();
        if self.version == http::Version::HTTP_2 {
            line.push(b' ');
            line.extend_from_slice(go_status_text(self.code.as_u16()).as_bytes());
        } else if let Some(phrase) = self
            .reason
            .as_deref()
            .or_else(|| self.code.canonical_reason().map(str::as_bytes))
            && !phrase.is_empty()
        {
            line.push(b' ');
            line.extend_from_slice(phrase);
        }
        go_quote_bytes(&line)
    }
}

#[cfg(test)]
impl From<http::StatusCode> for ResponseStatus {
    fn from(code: http::StatusCode) -> Self {
        Self {
            code,
            version: http::Version::HTTP_11,
            reason: None,
        }
    }
}

// Go 1.26.8 net/http/status.go:81-210. HTTP libraries differ on the
// spelling of 413, 414 and 416 and on which codes have a phrase.
fn go_status_text(code: u16) -> &'static str {
    match code {
        100 => "Continue",
        101 => "Switching Protocols",
        102 => "Processing",
        103 => "Early Hints",
        200 => "OK",
        201 => "Created",
        202 => "Accepted",
        203 => "Non-Authoritative Information",
        204 => "No Content",
        205 => "Reset Content",
        206 => "Partial Content",
        207 => "Multi-Status",
        208 => "Already Reported",
        226 => "IM Used",
        300 => "Multiple Choices",
        301 => "Moved Permanently",
        302 => "Found",
        303 => "See Other",
        304 => "Not Modified",
        305 => "Use Proxy",
        307 => "Temporary Redirect",
        308 => "Permanent Redirect",
        400 => "Bad Request",
        401 => "Unauthorized",
        402 => "Payment Required",
        403 => "Forbidden",
        404 => "Not Found",
        405 => "Method Not Allowed",
        406 => "Not Acceptable",
        407 => "Proxy Authentication Required",
        408 => "Request Timeout",
        409 => "Conflict",
        410 => "Gone",
        411 => "Length Required",
        412 => "Precondition Failed",
        413 => "Request Entity Too Large",
        414 => "Request URI Too Long",
        415 => "Unsupported Media Type",
        416 => "Requested Range Not Satisfiable",
        417 => "Expectation Failed",
        418 => "I'm a teapot",
        421 => "Misdirected Request",
        422 => "Unprocessable Entity",
        423 => "Locked",
        424 => "Failed Dependency",
        425 => "Too Early",
        426 => "Upgrade Required",
        428 => "Precondition Required",
        429 => "Too Many Requests",
        431 => "Request Header Fields Too Large",
        451 => "Unavailable For Legal Reasons",
        500 => "Internal Server Error",
        501 => "Not Implemented",
        502 => "Bad Gateway",
        503 => "Service Unavailable",
        504 => "Gateway Timeout",
        505 => "HTTP Version Not Supported",
        506 => "Variant Also Negotiates",
        507 => "Insufficient Storage",
        508 => "Loop Detected",
        510 => "Not Extended",
        511 => "Network Authentication Required",
        _ => "",
    }
}
