//! Per-stack allocation of opaque identities and scheduling entropy.
//!
//! Callers carry the source explicitly so independent stacks never consume each
//! other's sequence. The kernel receives the resulting values as command data.

use std::fmt::Debug;
use uuid::Uuid;

/// Supplies fresh UUID-shaped values to the owning stack.
///
/// Production sources must use random entropy. A deterministic implementation
/// is useful only when a caller controls execution order and isolates its store.
pub trait IdentitySource: Debug + Send + Sync + 'static {
    /// Allocate one value; callers must not reuse it for distinct obligations.
    fn next_uuid(&self) -> Uuid;
}

/// The production identity source, preserving UUID v4 generation.
#[derive(Debug, Default)]
pub struct RandomIdentities;

impl IdentitySource for RandomIdentities {
    fn next_uuid(&self) -> Uuid {
        Uuid::new_v4()
    }
}

/// Reproducible fixture identities with no process-global allocation state.
#[cfg(feature = "test-support")]
#[derive(Debug)]
pub struct SeededIdentities {
    seed: u64,
    next: std::sync::Mutex<u64>,
}

#[cfg(feature = "test-support")]
impl SeededIdentities {
    /// Start an independent sequence. Equal seeds and call order give equal values.
    pub fn new(seed: u64) -> Self {
        Self {
            seed,
            next: std::sync::Mutex::new(0),
        }
    }
}

#[cfg(feature = "test-support")]
impl IdentitySource for SeededIdentities {
    fn next_uuid(&self) -> Uuid {
        let mut next = self.next.lock().expect("identity sequence lock poisoned");
        let mut input = [0; 16];
        input[..8].copy_from_slice(&self.seed.to_le_bytes());
        input[8..].copy_from_slice(&next.to_le_bytes());
        *next = next
            .checked_add(1)
            .expect("fixture identity sequence exhausted");
        let digest = blake3::hash(&input);
        let mut bytes = [0; 16];
        bytes.copy_from_slice(&digest.as_bytes()[..16]);
        uuid::Builder::from_random_bytes(bytes).into_uuid()
    }
}

#[cfg(all(test, feature = "test-support"))]
mod tests {
    use super::*;
    use std::collections::BTreeSet;

    #[test]
    fn seeded_sequences_are_independent_and_uuid_shaped() {
        let first = SeededIdentities::new(3);
        let second = SeededIdentities::new(3);
        let different = SeededIdentities::new(4);
        let mut seen = BTreeSet::new();
        for _ in 0..1000 {
            let id = first.next_uuid();
            assert_eq!(id, second.next_uuid());
            assert_ne!(id, different.next_uuid());
            assert!(seen.insert(id));
            assert_eq!(id.get_version(), Some(uuid::Version::Random));
        }
        assert_ne!(RandomIdentities.next_uuid(), RandomIdentities.next_uuid());
    }
}
