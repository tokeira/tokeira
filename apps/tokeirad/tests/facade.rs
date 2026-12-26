//! Facade lifecycle test for `TokeiradHandle::start_in_memory`.
//!
//! Covers the three-step contract integration tests rely on:
//!   1. Binding an ephemeral socket resolves to a concrete port.
//!   2. The server task is running and the socket is accepting after return.
//!   3. `shutdown()` drains the server cleanly with no panic.

use std::time::Duration;

use tokio::{
    io::{AsyncReadExt as _, AsyncWriteExt as _},
    net::TcpStream,
};

use tokeirad::TokeiradHandle;

/// Bind `127.0.0.1:0`, assert the port resolves, open one TCP connection to
/// prove the listener is accepting, and shut down.
///
/// Synchronisation is strictly channel/notify-based per `tokeira/AGENTS.md`
/// Rule 1 — no `tokio::time::sleep` anywhere.
#[tokio::test]
async fn start_in_memory_binds_serves_and_shuts_down() {
    let handle = TokeiradHandle::start_in_memory("127.0.0.1:0".parse().unwrap())
        .await
        .expect("start_in_memory should succeed on an ephemeral port");

    let addr = handle.bound_addr();
    assert_ne!(
        addr.port(),
        0,
        "bound port should be concrete, not wildcard"
    );

    // Prove the listener is accepting by completing a TCP handshake.
    // `tokio::time::timeout` bounds the test duration; the handshake itself
    // completes within microseconds on localhost. No arbitrary sleeps.
    let connect = tokio::time::timeout(Duration::from_secs(5), TcpStream::connect(addr))
        .await
        .expect("timed out waiting for the server to accept a TCP connection")
        .expect("TCP connect to the bound tokeirad address should succeed");
    drop(connect);

    // Shutdown drains the server task without error.
    handle
        .shutdown()
        .await
        .expect("TokeiradHandle::shutdown should drain cleanly");
}

/// An empty unary `GetSystemInfo` call proves the HTTP gateway delegates
/// gRPC-Web framing unchanged to tonic-web on the shared production listener.
#[tokio::test]
async fn grpc_web_remains_reachable_through_the_shared_listener() {
    let handle = TokeiradHandle::start_in_memory("127.0.0.1:0".parse().unwrap())
        .await
        .expect("start_in_memory should succeed on an ephemeral port");

    // One HTTP/1.1 request written by hand, exactly as a browser client
    // frames it, so the probe depends on no HTTP client library of its own.
    let addr = handle.bound_addr();
    let frame = [0u8, 0, 0, 0, 0];
    let head = format!(
        "POST /temporal.api.workflowservice.v1.WorkflowService/GetSystemInfo HTTP/1.1\r\n\
         host: {addr}\r\n\
         content-type: application/grpc-web+proto\r\n\
         x-grpc-web: 1\r\n\
         te: trailers\r\n\
         content-length: {}\r\n\
         connection: close\r\n\r\n",
        frame.len()
    );
    let reply = tokio::time::timeout(Duration::from_secs(5), async {
        let mut stream = TcpStream::connect(addr).await?;
        stream.write_all(head.as_bytes()).await?;
        stream.write_all(&frame).await?;
        let mut reply = Vec::new();
        stream.read_to_end(&mut reply).await?;
        Ok::<_, std::io::Error>(reply)
    })
    .await
    .expect("gRPC-Web request should complete within the test budget")
    .expect("shared listener should accept the gRPC-Web request");

    let split = reply
        .windows(4)
        .position(|window| window == b"\r\n\r\n")
        .expect("the reply carries a header block");
    let headers = String::from_utf8_lossy(&reply[..split]);
    assert!(
        headers.starts_with("HTTP/1.1 200"),
        "unexpected status line: {}",
        headers.lines().next().unwrap_or_default()
    );
    assert!(
        headers
            .lines()
            .any(|line| line.eq_ignore_ascii_case("content-type: application/grpc-web+proto")),
        "unexpected headers:\n{headers}"
    );

    let body = &reply[split + 4..];
    assert!(
        body.windows(b"grpc-status:0".len())
            .any(|window| window == b"grpc-status:0"),
        "the encoded gRPC-Web trailer must report success"
    );

    handle
        .shutdown()
        .await
        .expect("TokeiradHandle::shutdown should drain cleanly");
}

/// Prove `drop` triggers shutdown even without an explicit `shutdown()` call.
/// The server task is owned by tokio after drop; we verify observable
/// behaviour by attempting to reconnect after the handle drops and expecting
/// the connect to fail within a bounded window.
#[tokio::test]
async fn dropping_handle_triggers_shutdown() {
    let addr = {
        let handle = TokeiradHandle::start_in_memory("127.0.0.1:0".parse().unwrap())
            .await
            .expect("start_in_memory should succeed");
        let addr = handle.bound_addr();

        // Confirm the listener is up before dropping the handle.
        let connect = tokio::time::timeout(Duration::from_secs(5), TcpStream::connect(addr))
            .await
            .expect("timed out on initial TCP connection")
            .expect("initial TCP connect should succeed");
        drop(connect);
        addr
        // handle drops here — shutdown signal fires.
    };

    // The listener closes only once the server task has seen the signal, so a
    // connect may still succeed. The server closes its listener first and then
    // its connections, so each try waits until its own connection ends.
    let refused = async {
        while let Ok(mut connection) = TcpStream::connect(addr).await {
            let _ = connection.read(&mut [0; 1]).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(10), refused)
        .await
        .expect("listener should become unreachable within 10s after handle drop");
}
