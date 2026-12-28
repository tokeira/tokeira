//! The data version describes what a process can read from the store.
//! It is independent of the release number. Patch releases that store
//! nothing new keep it, so they can be mixed and rolled back.

use serde::{Deserialize, Serialize};

/// The generation of stored data, with zero for releases without a version.
#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
pub struct DataVersion(pub u32);

/// Raised by a release that stores something the release before it can't read,
/// or that adds a migration. 0.9.x has none, which every reader takes as 0.
pub const DATA_VERSION: DataVersion = DataVersion(1);

/// The data version that this process goes by, which is always [`DATA_VERSION`].
///
/// Nodes, controllers and the in-memory store ask here instead of naming the
/// constant, because a simulation runs the nodes of two releases in one process:
/// see `of_simulated_processes`. The statements for DSQL name the constant. No
/// simulation has a DSQL store.
#[cfg(not(feature = "test-support"))]
pub const fn own_data_version() -> DataVersion {
    DATA_VERSION
}

/// The data version that this process goes by. It is [`DATA_VERSION`], unless
/// [`of_simulated_processes`] says that the caller runs in another one.
#[cfg(feature = "test-support")]
pub fn own_data_version() -> DataVersion {
    SIMULATED
        .get()
        .and_then(|version| version())
        .unwrap_or(DATA_VERSION)
}

/// Finds the data version of the simulated process that is running.
#[cfg(feature = "test-support")]
static SIMULATED: std::sync::OnceLock<fn() -> Option<DataVersion>> = std::sync::OnceLock::new();

/// Let [`own_data_version`] ask `version` first, for the rest of this process.
///
/// A simulation runs an old node and a new one from the same code, and only their
/// data versions differ. `None` stands for a caller outside every simulated
/// process, and for a simulation of one release.
///
/// # Panics
///
/// When another function was given before.
#[cfg(feature = "test-support")]
pub fn of_simulated_processes(version: fn() -> Option<DataVersion>) {
    let installed = SIMULATED.get_or_init(|| version);
    assert!(
        std::ptr::fn_addr_eq(*installed, version),
        "the data versions of simulated processes come from one place"
    );
}
