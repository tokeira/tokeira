use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
    time::Duration,
};

use tokeira_types::{Payload, Payloads};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::TcpListener,
};

use super::*;
use crate::{
    nexus::{
        CompletionContext, CompletionDeliveryOutcome, NexusCancelResult, NexusCompletion,
        NexusCompletionClient, NexusHttpClient, NexusRequestOptions,
    },
    nexus_http::{HttpNexusClient, HttpNexusCompletionClient, tls},
};

/// A request as it arrived. The names of its headers are in lower case.
#[derive(Clone, Debug)]
struct Arrived {
    line: String,
    headers: BTreeMap<String, String>,
    body: String,
}

struct Server {
    base: String,
    arrived: Arc<Mutex<Vec<Arrived>>>,
}

impl Server {
    /// Answers each connection with the next of `answers`, a status and a `Location`.
    async fn new(answers: Vec<(u16, String)>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let arrived = Arc::<Mutex<Vec<Arrived>>>::default();
        let seen = arrived.clone();
        tokio::spawn(async move {
            for (status, location) in answers {
                let (socket, _) = listener.accept().await.unwrap();
                let mut socket = BufReader::new(socket);
                let mut head = Vec::new();
                loop {
                    let mut line = String::new();
                    socket.read_line(&mut line).await.unwrap();
                    match line.trim_end() {
                        "" => break,
                        line => head.push(line.to_owned()),
                    }
                }
                let headers = head[1..].iter().map(|line| {
                    let (name, value) = line.split_once(": ").unwrap();
                    (name.to_ascii_lowercase(), value.to_owned())
                });
                let headers: BTreeMap<_, _> = headers.collect();
                let length = headers.get("content-length");
                let mut body = vec![0; length.map_or(0, |length| length.parse().unwrap())];
                socket.read_exact(&mut body).await.unwrap();
                seen.lock().unwrap().push(Arrived {
                    line: head[0].clone(),
                    headers,
                    body: String::from_utf8(body).unwrap(),
                });
                let location = match location.as_str() {
                    "" => String::new(),
                    location => format!("Location: {location}\r\n"),
                };
                let answer = format!(
                    "HTTP/1.1 {status} Said\r\n{location}Content-Length: 0\r\nConnection: close\r\n\r\n"
                );
                socket.write_all(answer.as_bytes()).await.unwrap();
            }
        });
        Self { base, arrived }
    }

    fn arrived(&self) -> Vec<Arrived> {
        self.arrived.lock().unwrap().clone()
    }
}

fn owned(headers: &[(&str, &str)]) -> BTreeMap<String, String> {
    let own = headers.iter().map(|(name, value)| (*name, *value));
    own.map(|(name, value)| (name.to_owned(), value.to_owned()))
        .collect()
}

async fn complete(url: &str, header: &[(&str, &str)]) -> CompletionDeliveryOutcome {
    let context = CompletionContext {
        header: &owned(header),
        links: &[],
        start_time: None,
        close_time: None,
    };
    let result = Payload {
        data: b"\"r\"".to_vec(),
        metadata: [("encoding".to_owned(), b"json/plain".to_vec())].into(),
        external_payloads: Vec::new(),
    };
    let completion = NexusCompletion::Succeeded(Payloads(vec![result]));
    HttpNexusCompletionClient::new()
        .complete_with_context(url, "token", "operation", completion, &context)
        .await
        .unwrap()
}

/// The new address must get neither the callback's headers nor its body.
#[tokio::test]
async fn a_callback_does_not_follow_a_307_or_308() {
    for status in [307, 308] {
        let elsewhere = Server::new(vec![(200, String::new())]).await;
        let server = Server::new(vec![(status, elsewhere.base.clone())]).await;
        let outcome = complete(&server.base, &[("x-api-key", "k")]).await;
        assert_eq!(
            outcome,
            CompletionDeliveryOutcome::RetryableError {
                detail: format!(
                    r#"unexpected response status: "{status} {} Redirect""#,
                    if status == 307 {
                        "Temporary"
                    } else {
                        "Permanent"
                    }
                ),
            }
        );
        assert_eq!(server.arrived()[0].body, "\"r\"");
        assert_eq!(elsewhere.arrived().len(), 0);
    }
}

/// Go's client passes a callback's own headers on, the token too, but not what describes the
/// body.
#[tokio::test]
async fn a_callback_follows_a_301_302_or_303_as_a_get_without_its_body() {
    for status in [301, 302, 303] {
        let server = Server::new(vec![(status, "/b?c=d".into()), (200, String::new())]).await;
        let own = [
            ("x-api-key", "k"),
            ("content-language", "fr"),
            ("content-location", "/r"),
            ("content-encoding", "identity"),
            ("authorization", "Bearer a"),
        ];
        let outcome = complete(&format!("{}/a", server.base), &own).await;
        assert_eq!(outcome, CompletionDeliveryOutcome::Delivered);

        let arrived = server.arrived();
        let [first, second] = &arrived[..] else {
            panic!("two requests")
        };
        assert_eq!(first.line, "POST /a HTTP/1.1");
        assert_eq!(second.line, "GET /b?c=d HTTP/1.1");
        assert_eq!(second.body, "");
        let mut expected = first.headers.clone();
        for name in [
            "content-type",
            "content-language",
            "content-location",
            "content-encoding",
            "content-length",
        ] {
            assert!(expected.remove(name).is_some(), "{name}");
        }
        expected.insert("referer".into(), format!("{}/a", server.base));
        assert_eq!(second.headers, expected);
        assert_eq!(second.headers["temporal-callback-token"], "token");
    }
}

#[tokio::test]
async fn an_answer_without_a_place_to_go_is_the_answer() {
    let server = Server::new(vec![(302, String::new())]).await;
    let outcome = complete(&server.base, &[]).await;
    let detail = r#"unexpected response status: "302 Found""#.to_owned();
    assert_eq!(
        outcome,
        CompletionDeliveryOutcome::RetryableError { detail }
    );
}

#[tokio::test]
async fn the_tenth_redirect_ends_the_delivery() {
    let server = Server::new(vec![(302, "/again".into()); 11]).await;
    let outcome = complete(&server.base, &[]).await;
    let detail = format!(
        r#"Post "{}/again": stopped after 10 redirects"#,
        server.base
    );
    assert_eq!(
        outcome,
        CompletionDeliveryOutcome::RetryableError { detail }
    );
    assert_eq!(server.arrived().len(), 10);
}

/// The time for a delivery doesn't begin again with a redirect.
#[tokio::test]
async fn the_time_limit_covers_the_redirects() {
    let first = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let silent = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", first.local_addr().unwrap());
    let next = format!("http://{}/next", silent.local_addr().unwrap());
    let sent = Instant::now();
    let serve = async {
        let (mut socket, _) = first.accept().await.unwrap();
        socket.read_u8().await.unwrap();
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(6)).await;
        // The clock stands still only where nothing has to arrive.
        tokio::time::resume();
        let answer = format!("HTTP/1.1 302 Found\r\nLocation: {next}\r\nContent-Length: 0\r\n\r\n");
        socket.write_all(answer.as_bytes()).await.unwrap();
        let (unanswered, _) = silent.accept().await.unwrap();
        tokio::time::pause();
        (socket, unanswered)
    };
    let (outcome, _open) = tokio::join!(complete(&url, &[]), serve);
    assert_eq!(sent.elapsed().as_secs(), 10);
    let detail = format!(r#"Post "{next}": context deadline exceeded"#);
    assert_eq!(
        outcome,
        CompletionDeliveryOutcome::RetryableError { detail }
    );
}

fn options() -> NexusRequestOptions {
    NexusRequestOptions {
        request: Duration::from_secs(5),
        headers: Default::default(),
    }
}

/// A cancel has no body, so Go can send it again.
#[tokio::test]
async fn a_cancel_follows_a_307_or_308_and_stays_a_post() {
    for status in [307, 308] {
        let server = Server::new(vec![(status, "/b".into()), (202, String::new())]).await;
        let outcome = HttpNexusClient::new()
            .cancel_operation(&server.base, "service", "op", "token", options(), &[])
            .await
            .unwrap();
        assert_eq!(outcome, NexusCancelResult::Succeeded);
        let arrived = server.arrived();
        assert_eq!(arrived[1].line, "POST /b HTTP/1.1");
        assert_eq!(arrived[1].headers["nexus-operation-token"], "token");
    }
}

#[tokio::test]
async fn a_start_does_not_follow_a_307_or_308() {
    for status in [307, 308] {
        let server = Server::new(vec![(status, "/b".into()), (200, String::new())]).await;
        let input = Payloads(Vec::new());
        let started = HttpNexusClient::new()
            .start_operation(&server.base, "id", "service", "op", &input, None, &[])
            .await;
        let error = started.unwrap_err().to_string();
        assert!(error.contains(&format!("{status} ")), "{error}");
        assert_eq!(server.arrived().len(), 1);
    }
}

/// `TestShouldCopyHeaderOnRedirect` has the same rule in `src/net/http/client_test.go` of Go
/// 1.26.8.
#[test]
fn a_login_goes_to_the_same_domain_and_below_it() {
    for (first, next, goes) in [
        ("http://foo.com/", "http://foo.com:1234/", true),
        ("http://foo.com/", "https://foo.com/", true),
        ("http://foo.com/", "http://sub.foo.com/", true),
        ("http://foo.com/", "http://notfoo.com/", false),
        ("http://foo.com/", "http://bar.com/", false),
        ("http://sub.foo.com/", "http://foo.com/", false),
        ("http://[::1]/", "http://[::1]:80/", true),
        ("http://[::1]/", "http://[2001::1]/", false),
    ] {
        let (first, next) = (Url::parse(first).unwrap(), Url::parse(next).unwrap());
        assert_eq!(same_domain_or_below(&next, &first), goes, "{first} {next}");
    }
}

/// `127.0.0.1` and `localhost` are two domains with one server behind them.
#[tokio::test]
async fn a_login_does_not_come_back_with_the_first_domain() {
    let last = Server::new(vec![(200, String::new())]).await;
    let other = Server::new(vec![(302, last.base.clone())]).await;
    let other_name = other.base.replace("127.0.0.1", "localhost");
    let first = Server::new(vec![(302, other_name)]).await;
    let secrets = [
        ("authorization", "Bearer a"),
        ("cookie", "a=b"),
        ("cookie2", "c"),
        ("proxy-authorization", "d"),
        ("proxy-authenticate", "e"),
        ("www-authenticate", "f"),
        ("x-api-key", "k"),
    ];
    let outcome = complete(&first.base, &secrets).await;
    assert_eq!(outcome, CompletionDeliveryOutcome::Delivered);
    for (name, value) in secrets {
        assert_eq!(first.arrived()[0].headers[name], value);
        for server in [&other, &last] {
            let headers = &server.arrived()[0].headers;
            assert_eq!(headers.contains_key(name), name == "x-api-key", "{name}");
        }
    }
}

/// The login of an address belongs to it alone. A relative redirect stays at that address.
#[tokio::test]
async fn the_login_in_an_address_stays_with_it() {
    for (relative, goes) in [(true, true), (false, false)] {
        let next = Server::new(vec![(200, String::new())]).await;
        let location = match relative {
            true => "/b".to_owned(),
            false => next.base.clone(),
        };
        let first = Server::new(vec![(302, location), (200, String::new())]).await;
        let address = first.base.replace("http://", "http://me:secret@");
        assert_eq!(
            complete(&address, &[]).await,
            CompletionDeliveryOutcome::Delivered
        );
        let arrived = [first.arrived(), next.arrived()].concat();
        assert_eq!(arrived.len(), 2);
        assert_eq!(arrived[0].headers["authorization"], "Basic bWU6c2VjcmV0");
        assert_eq!(arrived[1].headers.contains_key("authorization"), goes);
        assert!(!arrived[1].headers["referer"].contains("secret"));
    }
}

#[test]
fn a_referer_of_the_callbacks_own_stays_and_https_names_none_to_http() {
    let referer = |own: Option<&'static str>, from: &str, to: &str| {
        let own = own.map(|own| (REFERER, HeaderValue::from_static(own)));
        let headers = HeaderMap::from_iter(own);
        let (from, to) = (Url::parse(from).unwrap(), Url::parse(to).unwrap());
        let headers = with_referer(&headers, &from, &to);
        let referer = headers.get(REFERER);
        referer.map(|referer| referer.to_str().unwrap().to_owned())
    };
    let (secure, plain) = ("https://a.example/x", "http://b.example/y");
    assert_eq!(referer(None, secure, secure).as_deref(), Some(secure));
    assert_eq!(referer(None, plain, secure).as_deref(), Some(plain));
    assert_eq!(referer(None, secure, plain), None);
    assert_eq!(referer(Some("mine"), plain, plain).as_deref(), Some("mine"));
}

/// Without this a client would follow a 307 before [`send`] sees it.
#[tokio::test]
async fn no_client_follows_a_redirect_by_itself() {
    let server = Server::new(vec![(302, "/b".into()), (200, String::new())]).await;
    let client = tls::builder().build().unwrap();
    let response = client.get(&server.base).send().await.unwrap();
    assert_eq!(response.status(), 302);
}
