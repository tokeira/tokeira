//! Two releases in one process.
//!
//! All hosts of a run share one process, and this repository holds one release.
//! What sets a release apart from the one before is its data version, which
//! nodes, controllers and the store ask for with `own_data_version`. In a run
//! with two releases each host says its own when it starts, with [`runs_as`],
//! and code that runs on the host gets that one.
//!
//! The host is told by its tokio runtime. Turmoil gives each host one of its own,
//! and a new one when the host starts again, so a host that crashed as one
//! release can come back as another.

use std::{cell::RefCell, collections::HashMap, marker::PhantomData};

use tokeira_types::data_version::{DataVersion, of_simulated_processes};
use tokio::runtime::{Handle, Id};

/// The releases of an upgrade, by their data versions.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Releases {
    pub(crate) old: DataVersion,
    pub(crate) new: DataVersion,
}

impl Releases {
    /// Whether the old nodes are of 0.9.1, which has no data version. Any other
    /// old node runs this release's own code.
    pub(crate) fn begin_at_0_9_1(self) -> bool {
        self.old == DataVersion::default()
    }

    /// Whether an old node tells its controller how each take ended, and keeps its
    /// stream when one fails. 0.9.1 does neither.
    pub(crate) fn old_nodes_name_their_takes(self) -> bool {
        !self.begin_at_0_9_1()
    }
}

thread_local! {
    /// The data version of each host that has said it. `None` while a run has one
    /// release, or none is under way.
    static HOSTS: RefCell<Option<HashMap<Id, DataVersion>>> = const { RefCell::new(None) };
}

/// While this lives, every host of this thread's run has to say its data version
/// before it asks for it.
///
/// It stays on its thread, as a run does.
#[derive(Debug)]
pub(crate) struct TwoReleases(PhantomData<*const ()>);

impl TwoReleases {
    pub(crate) fn run() -> Self {
        of_simulated_processes(of_this_host);
        HOSTS.set(Some(HashMap::new()));
        Self(PhantomData)
    }
}

impl Drop for TwoReleases {
    fn drop(&mut self) {
        HOSTS.set(None);
    }
}

/// The software that starts on this host has data version `version`.
pub(crate) fn runs_as(version: DataVersion) {
    let host = Handle::current().id();
    HOSTS.with_borrow_mut(|hosts| {
        if let Some(hosts) = hosts {
            hosts.insert(host, version);
        }
    });
}

/// The data version of the host whose code asks, or `None` when all hosts have
/// this release's.
///
/// # Panics
///
/// On a host that hasn't said its version. It would pass for one of this
/// release, and a check could hold for that reason alone.
fn of_this_host() -> Option<DataVersion> {
    HOSTS.with_borrow(|hosts| {
        let hosts = hosts.as_ref()?;
        let host = Handle::try_current().ok()?.id();
        let version = hosts.get(&host);
        Some(*version.expect("a host in a run with two releases says which one it is of"))
    })
}
