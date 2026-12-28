//! The clients with which a node of 0.9.1 reaches its placement controller, for
//! this crate's unit tests and for a harness outside this workspace.
//!
//! The tests of this crate run copies of them against this release's controller.
//! The simulator in `tools/simulation/turmoil` needs the same ones and can't
//! reach into a test folder of another crate, so the feature
//! `previous-release-clients` compiles the two files here as well. There is one
//! copy of each, and each says at its head what it was changed in.
//!
//! The feature is one of its own, not `test-support`, because that one also
//! changes how the runtime runs its tasks, and the simulator runs them as a
//! server does.

#[path = "../tests/support/previous_release_membership.rs"]
pub mod membership;
#[path = "../tests/support/previous_release_routing.rs"]
pub mod routing;
