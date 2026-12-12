//! Control operations that lose a conditional update finish on the one
//! control connection they hold.
//!
//! The repository runs over a store whose reservoir target is the smallest
//! allowed, so the `control` class has a single permit. A fake server answers
//! the extended query protocol: every `UPDATE` changes no row, and every
//! `SELECT` returns one `int8` row. Every conditional update therefore loses
//! its race and reports the current value, which is where a second control
//! permit would wait on the first.

use std::{collections::HashMap, time::Duration};

use tokeira_types::GenerationCounter;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
};
use uuid::Uuid;

use crate::{
    BudgetAllocationResult, ControlRepository, GenerationAdvanceResult,
    dsql::{DsqlPoolConfig, DsqlStore, MIN_TARGET, ReservoirConfig},
};

const CURRENT_GENERATION: i64 = 7;
const CURRENT_BUDGET_VERSION: i64 = 3;

/// PostgreSQL's type id for `int8`.
const INT8: i32 = 20;

/// Far longer than the exchange takes; reached only if an operation waits on
/// itself.
const HANG: Duration = Duration::from_secs(30);

async fn store_with_one_control_permit() -> DsqlStore {
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        while let Ok((socket, _)) = listener.accept().await {
            tokio::spawn(serve(socket));
        }
    });
    DsqlStore::from_database_url_for_tests(
        format!("postgres://tokeira@127.0.0.1:{port}/postgres?sslmode=disable"),
        DsqlPoolConfig {
            reservoir: ReservoirConfig {
                target_ready: MIN_TARGET,
                ..ReservoirConfig::default()
            },
            ..DsqlPoolConfig::default()
        },
    )
    .await
    .unwrap()
}

#[tokio::test]
async fn a_lost_generation_advance_reads_the_current_generation_on_its_own_connection() {
    let store = store_with_one_control_permit().await;
    let outcome = tokio::time::timeout(
        HANG,
        store
            .run_repository()
            .advance_generation(GenerationCounter(1)),
    )
    .await
    .expect("a lost advance must not wait for a second control connection")
    .unwrap();
    assert_eq!(
        outcome,
        GenerationAdvanceResult::Conflict(GenerationCounter(
            u64::try_from(CURRENT_GENERATION).unwrap()
        ))
    );
    store.shutdown().await.unwrap();
}

#[tokio::test]
async fn a_lost_budget_allocation_reads_the_current_version_on_its_own_connection() {
    let store = store_with_one_control_permit().await;
    let outcome = tokio::time::timeout(
        HANG,
        store
            .run_repository()
            .allocate_budget(1, Uuid::new_v4(), 10.0, 100),
    )
    .await
    .expect("a lost allocation must not wait for a second control connection")
    .unwrap();
    assert_eq!(
        outcome,
        BudgetAllocationResult::Conflict {
            current_version: u64::try_from(CURRENT_BUDGET_VERSION).unwrap()
        }
    );
    store.shutdown().await.unwrap();
}

/// A prepared statement: its text and the parameter types its `Parse` named.
struct Statement {
    query: String,
    parameter_types: Vec<u8>,
}

async fn serve(mut socket: TcpStream) {
    let Ok(length) = socket.read_i32().await else {
        return;
    };
    let mut startup = vec![0; usize::try_from(length - 4).unwrap()];
    if socket.read_exact(&mut startup).await.is_err() {
        return;
    }
    let mut reply = Vec::new();
    message(&mut reply, b'R', &0_i32.to_be_bytes());
    message(
        &mut reply,
        b'K',
        &[1_i32.to_be_bytes(), 2_i32.to_be_bytes()].concat(),
    );
    message(&mut reply, b'Z', b"I");
    if socket.write_all(&reply).await.is_err() {
        return;
    }

    let mut statements: HashMap<Vec<u8>, Statement> = HashMap::new();
    let mut portal = String::new();
    loop {
        let Ok(tag) = socket.read_u8().await else {
            return;
        };
        let Ok(length) = socket.read_i32().await else {
            return;
        };
        let mut body = vec![0; usize::try_from(length - 4).unwrap()];
        if socket.read_exact(&mut body).await.is_err() {
            return;
        }
        let mut reply = Vec::new();
        match tag {
            // Parse: statement name, query, parameter count, parameter types.
            b'P' => {
                let (name, rest) = cstring(&body);
                let (query, rest) = cstring(rest);
                statements.insert(
                    name.to_vec(),
                    Statement {
                        query: String::from_utf8(query.to_vec()).unwrap(),
                        parameter_types: rest.to_vec(),
                    },
                );
                message(&mut reply, b'1', &[]);
            }
            // Describe a statement: its parameters, then its one result column.
            b'D' => {
                let (name, _) = cstring(&body[1..]);
                let statement = &statements[name];
                message(&mut reply, b't', &statement.parameter_types);
                message(&mut reply, b'T', &row_description(column(&statement.query)));
            }
            // Bind the unnamed portal to a statement.
            b'B' => {
                let (_portal, rest) = cstring(&body);
                let (name, _) = cstring(rest);
                portal.clone_from(&statements[name].query);
                message(&mut reply, b'2', &[]);
            }
            b'E' => {
                if portal.trim_start().starts_with("SELECT") {
                    message(&mut reply, b'D', &data_row(current_value(&portal)));
                    message(&mut reply, b'C', b"SELECT 1\0");
                } else {
                    message(&mut reply, b'C', b"UPDATE 0\0");
                }
            }
            b'C' => message(&mut reply, b'3', &[]),
            b'S' => message(&mut reply, b'Z', b"I"),
            _ => return,
        }
        if socket.write_all(&reply).await.is_err() {
            return;
        }
    }
}

fn column(query: &str) -> &'static str {
    if query.contains("routing_generation") {
        "generation"
    } else {
        "version"
    }
}

fn current_value(query: &str) -> i64 {
    if query.contains("routing_generation") {
        CURRENT_GENERATION
    } else {
        CURRENT_BUDGET_VERSION
    }
}

fn message(buffer: &mut Vec<u8>, tag: u8, body: &[u8]) {
    buffer.push(tag);
    buffer.extend(i32::try_from(body.len() + 4).unwrap().to_be_bytes());
    buffer.extend(body);
}

fn cstring(bytes: &[u8]) -> (&[u8], &[u8]) {
    let end = bytes.iter().position(|byte| *byte == 0).unwrap();
    (&bytes[..end], &bytes[end + 1..])
}

fn row_description(name: &str) -> Vec<u8> {
    let mut body = 1_i16.to_be_bytes().to_vec();
    body.extend(name.as_bytes());
    body.push(0);
    body.extend(0_i32.to_be_bytes());
    body.extend(0_i16.to_be_bytes());
    body.extend(INT8.to_be_bytes());
    body.extend(8_i16.to_be_bytes());
    body.extend((-1_i32).to_be_bytes());
    body.extend(0_i16.to_be_bytes());
    body
}

fn data_row(value: i64) -> Vec<u8> {
    let mut body = 1_i16.to_be_bytes().to_vec();
    body.extend(8_i32.to_be_bytes());
    body.extend(value.to_be_bytes());
    body
}
