//! Connections that a test hands out, for tests of the work that waits for
//! one: shard renewals, the owner claim, an embedded engine's start and the
//! visibility stores.

use std::sync::{Arc, Mutex};

use sqlx::PgConnection;

use super::{ClassAdmission, DsqlConnectionDirector};
use crate::{
    DbClass,
    dsql::{
        DsqlPoolConfig, DsqlStore, Reservoir, ReservoirConfig,
        reservoir::{LiveCharge, LiveCount},
    },
};

impl DsqlStore {
    /// A store over `director`, which connects to nothing by itself
    /// ([`DsqlConnectionDirector::unconnected_for_tests`]).
    pub async fn over_for_tests(director: Arc<DsqlConnectionDirector>) -> anyhow::Result<Self> {
        Self::from_director(director, DsqlPoolConfig::default().into()).await
    }
}

/// The production class admission over a number of connections that a test
/// says the node holds, with no connection behind them.
#[derive(Debug)]
pub struct TestConnections {
    live: Arc<LiveCount>,
    held: Mutex<Vec<LiveCharge>>,
    admission: Arc<ClassAdmission>,
}

impl TestConnections {
    /// A node that holds `connections` connections.
    pub fn holding(connections: usize) -> Self {
        let live = LiveCount::new(usize::MAX);
        let held = Self {
            admission: ClassAdmission::new(Arc::clone(&live), Arc::default()),
            live,
            held: Mutex::default(),
        };
        held.open(connections);
        held
    }

    /// Open `connections` more, admitting the operations that wait for them.
    pub fn open(&self, connections: usize) {
        self.held
            .lock()
            .expect("test connections lock poisoned")
            .extend((0..connections).map(|_| {
                let mut charge = self
                    .live
                    .try_charge()
                    .expect("an unbounded count has room for another");
                charge.opened();
                charge
            }));
        self.admission.grant_waiting();
    }

    /// The admission over these connections.
    pub fn admission(&self) -> &Arc<ClassAdmission> {
        &self.admission
    }
}

impl DsqlConnectionDirector {
    /// A fleet node's director that holds no connection and opens none.
    /// [`Self::lend_for_tests`] gives it some.
    pub fn unconnected_for_tests() -> Arc<Self> {
        let reservoir = Reservoir::idle_for_tests(ReservoirConfig::default());
        Arc::new(Self::start(reservoir).expect("a director starts over any reservoir"))
    }

    /// Hold `connection` too, as one the node has just opened.
    pub fn lend_for_tests(&self, connection: PgConnection) {
        self.reservoir.add_ready_for_tests(connection);
    }

    /// The operations of `class` that wait for a connection.
    pub fn waiting_for_tests(&self, class: DbClass) -> usize {
        self.admission.waiting(class)
    }

    /// Whether an operation waits though a connection is free. One look may
    /// find that just after a connection opened; two looks in a row, a while
    /// apart, find it only if operations are left waiting.
    pub fn waits_beside_a_free_connection_for_tests(&self) -> bool {
        self.admission.waits_beside_a_free_connection()
    }
}
