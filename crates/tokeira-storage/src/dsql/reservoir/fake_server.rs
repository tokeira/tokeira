//! A fake PostgreSQL server for the reservoir's tests.
//!
//! It speaks enough of the wire protocol for what the reservoir does to a
//! connection: the startup handshake, `Sync` (sqlx's `ping`), and simple
//! queries, tracking `BEGIN`, `COMMIT` and `ROLLBACK` so a test can see
//! whether the server still has a transaction open. Each connection's server
//! side has a [`Wire`] a test can close, or hold so replies wait until it is
//! released, as a slow or stuck server would.

use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};

use sqlx::{
    Connection, PgConnection,
    postgres::{PgConnectOptions, PgSslMode},
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::{Mutex as AsyncMutex, Notify, mpsc},
    task::JoinHandle,
};

/// The server side of one connection.
#[derive(Debug)]
pub(super) struct Wire {
    closed: AtomicBool,
    holding: AtomicBool,
    changed: Notify,
    in_transaction: AtomicBool,
    syncs: AtomicUsize,
    rollbacks: AtomicUsize,
    queries: AtomicUsize,
    /// Hold the reply to this query, counting from zero; `usize::MAX` for
    /// none.
    hold_at_query: AtomicUsize,
    /// Notified once each time a reply starts being held.
    blocked: Notify,
}

impl Default for Wire {
    fn default() -> Self {
        Self {
            closed: AtomicBool::new(false),
            holding: AtomicBool::new(false),
            changed: Notify::new(),
            in_transaction: AtomicBool::new(false),
            syncs: AtomicUsize::new(0),
            rollbacks: AtomicUsize::new(0),
            queries: AtomicUsize::new(0),
            hold_at_query: AtomicUsize::new(usize::MAX),
            blocked: Notify::new(),
        }
    }
}

impl Wire {
    /// Hold the reply to the `index`-th simple query, counting from zero,
    /// and every reply after it until [`Self::release`].
    pub(super) fn hold_at_query(&self, index: usize) {
        self.hold_at_query.store(index, Ordering::SeqCst);
    }

    /// Wait until a reply is being held.
    pub(super) async fn reply_held(&self) {
        self.blocked.notified().await;
    }

    /// Close the socket, as a server dropping the connection would.
    pub(super) fn close(&self) {
        self.closed.store(true, Ordering::SeqCst);
        self.changed.notify_waiters();
    }

    /// Hold every reply from now until [`Self::release`].
    pub(super) fn hold(&self) {
        self.holding.store(true, Ordering::SeqCst);
    }

    pub(super) fn release(&self) {
        self.holding.store(false, Ordering::SeqCst);
        self.changed.notify_waiters();
    }

    pub(super) fn in_transaction(&self) -> bool {
        self.in_transaction.load(Ordering::SeqCst)
    }

    pub(super) fn syncs(&self) -> usize {
        self.syncs.load(Ordering::SeqCst)
    }

    pub(super) fn rollbacks(&self) -> usize {
        self.rollbacks.load(Ordering::SeqCst)
    }

    /// Wait until the wire is closed.
    async fn closed(&self) {
        loop {
            let changed = self.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            if self.closed.load(Ordering::SeqCst) {
                return;
            }
            changed.await;
        }
    }

    /// Wait until replies may be sent; false if the wire closed meanwhile.
    async fn released(&self) -> bool {
        loop {
            let changed = self.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            if self.closed.load(Ordering::SeqCst) {
                return false;
            }
            if !self.holding.load(Ordering::SeqCst) {
                return true;
            }
            changed.await;
        }
    }
}

#[derive(Debug)]
pub(super) struct FakeServer {
    options: PgConnectOptions,
    accepted: AsyncMutex<mpsc::UnboundedReceiver<Arc<Wire>>>,
    listener: JoinHandle<()>,
}

impl FakeServer {
    pub(super) async fn start() -> Self {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let (accepted_tx, accepted) = mpsc::unbounded_channel();
        let listener = tokio::spawn(async move {
            while let Ok((socket, _)) = listener.accept().await {
                let wire = Arc::new(Wire::default());
                if accepted_tx.send(Arc::clone(&wire)).is_err() {
                    return;
                }
                tokio::spawn(serve(socket, wire));
            }
        });
        let options = PgConnectOptions::new()
            .host("127.0.0.1")
            .port(port)
            .username("tokeira")
            .database("postgres")
            .ssl_mode(PgSslMode::Disable);
        Self {
            options,
            accepted: AsyncMutex::new(accepted),
            listener,
        }
    }

    /// Open one connection, with its server side.
    pub(super) async fn connect(&self) -> (PgConnection, Arc<Wire>) {
        // One connect at a time, so the wire accepted is this connection's.
        let mut accepted = self.accepted.lock().await;
        let connection = PgConnection::connect_with(&self.options).await.unwrap();
        let wire = accepted.recv().await.unwrap();
        (connection, wire)
    }

    /// Open `count` connections, with their server sides.
    pub(super) async fn connections(&self, count: usize) -> Vec<(PgConnection, Arc<Wire>)> {
        let mut connections = Vec::with_capacity(count);
        for _ in 0..count {
            connections.push(self.connect().await);
        }
        connections
    }
}

impl Drop for FakeServer {
    fn drop(&mut self) {
        // Connections already open keep their server sides.
        self.listener.abort();
    }
}

async fn serve(mut socket: TcpStream, wire: Arc<Wire>) {
    let Ok(length) = socket.read_i32().await else {
        return;
    };
    let mut startup = vec![0; usize::try_from(length - 4).unwrap()];
    if socket.read_exact(&mut startup).await.is_err() {
        return;
    }
    let mut reply = Vec::new();
    reply.push(b'R');
    reply.extend(8_i32.to_be_bytes());
    reply.extend(0_i32.to_be_bytes());
    reply.push(b'K');
    reply.extend(12_i32.to_be_bytes());
    reply.extend(1_i32.to_be_bytes());
    reply.extend(2_i32.to_be_bytes());
    reply.extend(ready_for_query(&wire));
    if socket.write_all(&reply).await.is_err() {
        return;
    }
    loop {
        let mut kind = [0; 1];
        tokio::select! {
            read = socket.read_exact(&mut kind) => {
                if read.is_err() {
                    return;
                }
            }
            () = wire.closed() => return,
        }
        let Ok(length) = socket.read_i32().await else {
            return;
        };
        let mut body = vec![0; usize::try_from(length - 4).unwrap()];
        if socket.read_exact(&mut body).await.is_err() {
            return;
        }
        if kind[0] == b'Q'
            && wire.queries.fetch_add(1, Ordering::SeqCst)
                == wire.hold_at_query.load(Ordering::SeqCst)
        {
            wire.hold();
        }
        if wire.holding.load(Ordering::SeqCst) {
            wire.blocked.notify_one();
        }
        if !wire.released().await {
            return;
        }
        let reply = match kind[0] {
            b'S' => {
                wire.syncs.fetch_add(1, Ordering::SeqCst);
                ready_for_query(&wire)
            }
            b'Q' => query(&wire, &body),
            b'X' => return,
            _ => continue,
        };
        if socket.write_all(&reply).await.is_err() {
            return;
        }
    }
}

/// Answer a simple query: `CommandComplete`, then `ReadyForQuery`.
fn query(wire: &Wire, body: &[u8]) -> Vec<u8> {
    let sql = String::from_utf8_lossy(body.strip_suffix(&[0]).unwrap_or(body))
        .trim()
        .to_ascii_uppercase();
    let tag = if sql.starts_with("BEGIN") {
        wire.in_transaction.store(true, Ordering::SeqCst);
        "BEGIN"
    } else if sql.starts_with("ROLLBACK") {
        wire.in_transaction.store(false, Ordering::SeqCst);
        wire.rollbacks.fetch_add(1, Ordering::SeqCst);
        "ROLLBACK"
    } else if sql.starts_with("COMMIT") {
        wire.in_transaction.store(false, Ordering::SeqCst);
        "COMMIT"
    } else {
        "SELECT 0"
    };
    let mut reply = Vec::new();
    reply.push(b'C');
    reply.extend(i32::try_from(4 + tag.len() + 1).unwrap().to_be_bytes());
    reply.extend(tag.as_bytes());
    reply.push(0);
    reply.extend(ready_for_query(wire));
    reply
}

fn ready_for_query(wire: &Wire) -> Vec<u8> {
    let status = if wire.in_transaction() { b'T' } else { b'I' };
    let mut reply = vec![b'Z'];
    reply.extend(5_i32.to_be_bytes());
    reply.push(status);
    reply
}
