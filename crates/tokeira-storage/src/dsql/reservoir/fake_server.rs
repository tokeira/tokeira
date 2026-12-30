//! A fake PostgreSQL server for the reservoir's tests.
//!
//! It speaks enough of the wire protocol for what the reservoir and a storage
//! operation do to a connection: the startup handshake, `Sync` (sqlx's `ping`),
//! simple queries and prepared statements, tracking `BEGIN`, `COMMIT` and
//! `ROLLBACK` so a test can see whether the server still has a transaction
//! open. It stores nothing: a prepared statement returns the row a test gave
//! for it, or none, and every write changes one row. It does remember which
//! runs' hot rows were written, and which of those writes were committed. Each
//! connection's server side has a [`Wire`] a test can close, or hold so replies
//! wait until it is released, as a slow or stuck server would.

use std::{
    collections::HashMap,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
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
use uuid::Uuid;

/// A column of a row a prepared statement returns.
#[derive(Clone, Copy, Debug)]
pub(super) enum Column {
    Bool(bool),
    Int4(i32),
    Int8(i64),
    Uuid(Uuid),
    Null,
}

impl Column {
    /// PostgreSQL's type id. A null is read without looking at its type.
    fn type_id(self) -> i32 {
        match self {
            Self::Bool(_) => 16,
            Self::Int4(_) => 23,
            Self::Int8(_) | Self::Null => 20,
            Self::Uuid(_) => 2950,
        }
    }

    fn data(self) -> Option<Vec<u8>> {
        match self {
            Self::Bool(value) => Some(vec![u8::from(value)]),
            Self::Int4(value) => Some(value.to_be_bytes().to_vec()),
            Self::Int8(value) => Some(value.to_be_bytes().to_vec()),
            Self::Uuid(value) => Some(value.as_bytes().to_vec()),
            Self::Null => None,
        }
    }
}

/// The runs whose hot rows were written.
#[derive(Debug, Default)]
struct HotRows {
    /// By the transaction still open.
    written: Vec<Uuid>,
    committed: Vec<Uuid>,
}

/// The server side of one connection.
#[derive(Debug)]
pub(super) struct Wire {
    closed: AtomicBool,
    holding: AtomicBool,
    /// Whatever the server runs, it answers nothing any more.
    silent: AtomicBool,
    changed: Notify,
    in_transaction: AtomicBool,
    syncs: AtomicUsize,
    rollbacks: AtomicUsize,
    queries: AtomicUsize,
    /// Hold the reply to this query, counting from zero; `usize::MAX` for
    /// none.
    hold_at_query: AtomicUsize,
    /// Hold the reply to the first statement that starts with this.
    hold_at_statement: Mutex<Option<&'static str>>,
    /// Notified once each time a reply starts being held.
    blocked: Notify,
    /// The row a prepared statement containing the text returns.
    rows: Mutex<Vec<(&'static str, Vec<Column>)>>,
    hot_rows: Mutex<HotRows>,
    /// The SQLSTATE and the message with which each `COMMIT` is refused.
    refusal: Mutex<Option<[&'static str; 2]>>,
    /// The server is done with the connection.
    ended: AtomicBool,
}

impl Default for Wire {
    fn default() -> Self {
        Self {
            closed: AtomicBool::new(false),
            holding: AtomicBool::new(false),
            silent: AtomicBool::new(false),
            changed: Notify::new(),
            in_transaction: AtomicBool::new(false),
            syncs: AtomicUsize::new(0),
            rollbacks: AtomicUsize::new(0),
            queries: AtomicUsize::new(0),
            hold_at_query: AtomicUsize::new(usize::MAX),
            hold_at_statement: Mutex::default(),
            blocked: Notify::new(),
            rows: Mutex::default(),
            hot_rows: Mutex::default(),
            refusal: Mutex::default(),
            ended: AtomicBool::new(false),
        }
    }
}

impl Wire {
    /// Hold the reply to the `index`-th simple query, counting from zero,
    /// and every reply after it until [`Self::release`].
    pub(super) fn hold_at_query(&self, index: usize) {
        self.hold_at_query.store(index, Ordering::SeqCst);
    }

    /// Hold the reply to the first statement, simple or prepared, that starts
    /// with `text`, before the server runs it, and every reply after it until
    /// [`Self::release`].
    pub(super) fn hold_at_statement(&self, text: &'static str) {
        *self.hold_at_statement.lock().unwrap() = Some(text);
    }

    /// Have every prepared statement that contains `text` return `row`.
    pub(super) fn answer(&self, text: &'static str, row: Vec<Column>) {
        self.rows.lock().unwrap().push((text, row));
    }

    /// Refuse every `COMMIT` from now on with this SQLSTATE and message.
    pub(super) fn refuse_commits(&self, code: &'static str, message: &'static str) {
        *self.refusal.lock().unwrap() = Some([code, message]);
    }

    /// The runs whose hot rows a committed transaction wrote, in order.
    pub(super) fn committed_runs(&self) -> Vec<Uuid> {
        self.hot_rows.lock().unwrap().committed.clone()
    }

    /// Wait until the server is done with the connection: it was closed from
    /// either side, and what had arrived by then has run.
    pub(super) async fn ended(&self) {
        loop {
            let changed = self.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            if self.ended.load(Ordering::SeqCst) {
                return;
            }
            changed.await;
        }
    }

    fn row(&self, sql: &str) -> Option<Vec<Column>> {
        let rows = self.rows.lock().unwrap();
        let row = rows.iter().find(|(text, _)| sql.contains(text));
        row.map(|(_, row)| row.clone())
    }

    /// Start holding replies if `sql` is what a test asked to hold at.
    fn meet(&self, sql: &str) {
        let mut hold_at = self.hold_at_statement.lock().unwrap();
        if hold_at.is_some_and(|text| sql.starts_with(text)) {
            *hold_at = None;
            self.hold();
        }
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

    /// Run the statement that is held. Its answer never comes, nor any after it.
    pub(super) fn release_without_answer(&self) {
        self.silent.store(true, Ordering::SeqCst);
        self.release();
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
                tokio::spawn(async move {
                    serve(socket, &wire).await;
                    wire.ended.store(true, Ordering::SeqCst);
                    wire.changed.notify_waiters();
                });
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

/// A prepared statement: its text and the parameter types its `Parse` named.
#[derive(Clone, Default)]
struct Statement {
    sql: String,
    parameter_types: Vec<u8>,
}

/// The statement the unnamed portal is bound to.
#[derive(Default)]
struct Portal {
    sql: String,
    /// The first parameter's value: the run a write of run state is for.
    first: Vec<u8>,
}

async fn serve(mut socket: TcpStream, wire: &Wire) {
    let Ok(length) = socket.read_i32().await else {
        return;
    };
    let mut startup = vec![0; usize::try_from(length - 4).unwrap()];
    if socket.read_exact(&mut startup).await.is_err() {
        return;
    }
    let mut reply = Vec::new();
    message(&mut reply, b'R', &0_i32.to_be_bytes());
    let key = [1_i32.to_be_bytes(), 2_i32.to_be_bytes()].concat();
    message(&mut reply, b'K', &key);
    ready_for_query(&mut reply, wire);
    if socket.write_all(&reply).await.is_err() {
        return;
    }
    let mut statements: HashMap<Vec<u8>, Statement> = HashMap::new();
    let mut portal = Portal::default();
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
        match kind[0] {
            b'Q' => wire.meet(&text(&body)),
            b'E' => wire.meet(&portal.sql),
            _ => {}
        }
        if wire.holding.load(Ordering::SeqCst) {
            wire.blocked.notify_one();
        }
        if !wire.released().await {
            return;
        }
        let mut reply = Vec::new();
        match kind[0] {
            b'S' => {
                wire.syncs.fetch_add(1, Ordering::SeqCst);
                ready_for_query(&mut reply, wire);
            }
            b'Q' => query(&mut reply, wire, &body),
            // Parse: the statement's name, its text, its parameters' types.
            b'P' => {
                let (name, rest) = cstring(&body);
                let (sql, types) = cstring(rest);
                let statement = Statement {
                    sql: text(sql),
                    parameter_types: types.to_vec(),
                };
                statements.insert(name.to_vec(), statement);
                message(&mut reply, b'1', &[]);
            }
            // Describe a statement: its parameters, then its columns, if any.
            b'D' => {
                let statement = &statements[cstring(&body[1..]).0];
                message(&mut reply, b't', &statement.parameter_types);
                match wire.row(&statement.sql) {
                    Some(row) => message(&mut reply, b'T', &row_description(&row)),
                    None => message(&mut reply, b'n', &[]),
                }
            }
            // Bind the unnamed portal to a statement and its parameters.
            b'B' => {
                let (_portal, rest) = cstring(&body);
                let (name, rest) = cstring(rest);
                portal = Portal {
                    sql: statements[name].sql.clone(),
                    first: first_parameter(rest),
                };
                message(&mut reply, b'2', &[]);
            }
            b'E' => execute(&mut reply, wire, &portal),
            b'C' => message(&mut reply, b'3', &[]),
            b'X' => return,
            _ => continue,
        }
        if wire.silent.load(Ordering::SeqCst) {
            return wire.closed().await;
        }
        if socket.write_all(&reply).await.is_err() {
            return;
        }
    }
}

/// Answer a simple query: `CommandComplete`, then `ReadyForQuery`.
fn query(reply: &mut Vec<u8>, wire: &Wire, body: &[u8]) {
    let sql = text(body).to_ascii_uppercase();
    let tag = if sql.starts_with("BEGIN") {
        wire.in_transaction.store(true, Ordering::SeqCst);
        "BEGIN"
    } else if sql.starts_with("ROLLBACK") {
        wire.in_transaction.store(false, Ordering::SeqCst);
        wire.rollbacks.fetch_add(1, Ordering::SeqCst);
        wire.hot_rows.lock().unwrap().written.clear();
        "ROLLBACK"
    } else if sql.starts_with("COMMIT") {
        wire.in_transaction.store(false, Ordering::SeqCst);
        let mut hot_rows = wire.hot_rows.lock().unwrap();
        let written = std::mem::take(&mut hot_rows.written);
        if let Some([code, said]) = *wire.refusal.lock().unwrap() {
            let refusal = format!("SERROR\0VERROR\0C{code}\0M{said}\0\0");
            message(reply, b'E', refusal.as_bytes());
            return ready_for_query(reply, wire);
        }
        hot_rows.committed.extend(written);
        "COMMIT"
    } else {
        "SELECT 0"
    };
    command_complete(reply, tag);
    ready_for_query(reply, wire);
}

/// Run the portal's statement: the row a test gave for it, or no row, or one
/// row changed.
fn execute(reply: &mut Vec<u8>, wire: &Wire, portal: &Portal) {
    if portal.sql.starts_with("INSERT INTO workflow_hot") {
        let run = Uuid::from_slice(&portal.first).unwrap();
        wire.hot_rows.lock().unwrap().written.push(run);
    }
    let row = wire.row(&portal.sql);
    if let Some(row) = &row {
        message(reply, b'D', &data_row(row));
    }
    let tag = match portal.sql.split_whitespace().next().unwrap_or_default() {
        "SELECT" if row.is_none() => "SELECT 0",
        "SELECT" => "SELECT 1",
        "INSERT" => "INSERT 0 1",
        "DELETE" => "DELETE 1",
        _ => "UPDATE 1",
    };
    command_complete(reply, tag);
}

fn command_complete(reply: &mut Vec<u8>, tag: &str) {
    message(reply, b'C', &[tag.as_bytes(), &[0]].concat());
}

fn ready_for_query(reply: &mut Vec<u8>, wire: &Wire) {
    let status = if wire.in_transaction() { b'T' } else { b'I' };
    message(reply, b'Z', &[status]);
}

fn message(reply: &mut Vec<u8>, tag: u8, body: &[u8]) {
    reply.push(tag);
    reply.extend(i32::try_from(body.len() + 4).unwrap().to_be_bytes());
    reply.extend(body);
}

/// A statement's text, with or without the zero that ends it on the wire.
fn text(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes.strip_suffix(&[0]).unwrap_or(bytes))
        .trim()
        .to_owned()
}

fn cstring(bytes: &[u8]) -> (&[u8], &[u8]) {
    let end = bytes.iter().position(|byte| *byte == 0).unwrap();
    (&bytes[..end], &bytes[end + 1..])
}

/// The first value of a `Bind` past its two names, empty if it has none or a
/// null.
fn first_parameter(bind: &[u8]) -> Vec<u8> {
    let count = |at: usize| usize::from(u16::from_be_bytes([bind[at], bind[at + 1]]));
    let values = 2 + 2 * count(0);
    if count(values) == 0 {
        return Vec::new();
    }
    let start = values + 6;
    let length = i32::from_be_bytes(bind[values + 2..start].try_into().unwrap());
    let length = usize::try_from(length).unwrap_or(0);
    bind[start..start + length].to_vec()
}

fn row_description(row: &[Column]) -> Vec<u8> {
    let mut body = u16::try_from(row.len()).unwrap().to_be_bytes().to_vec();
    for column in row {
        body.extend(b"column\0");
        // The table, and the column's number in it: neither.
        body.extend([0; 6]);
        body.extend(column.type_id().to_be_bytes());
        // Of any length, with no modifier, in the binary format.
        body.extend((-1_i16).to_be_bytes());
        body.extend((-1_i32).to_be_bytes());
        body.extend(1_i16.to_be_bytes());
    }
    body
}

fn data_row(row: &[Column]) -> Vec<u8> {
    let mut body = u16::try_from(row.len()).unwrap().to_be_bytes().to_vec();
    for column in row {
        match column.data() {
            Some(data) => {
                body.extend(i32::try_from(data.len()).unwrap().to_be_bytes());
                body.extend(data);
            }
            None => body.extend((-1_i32).to_be_bytes()),
        }
    }
    body
}
