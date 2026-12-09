//! How a store spreads its records over its logs, and how each log records its
//! place among them.
//!
//! A store holds one log or several. Each log runs the one-log protocol
//! unchanged: dense segment numbers from 1, the primary-key fence, R5's
//! read-back, and replay in order. Each has its own writer and, on DSQL, its own
//! connection. Only the routing above the logs is new.
//!
//! **Routing.** A record goes to the log that its namespace id and business id
//! (for a workflow, its workflow id) pick: Fingerprint32 of
//! `namespace_id + "_" + business_id`, modulo the number of logs. That is the
//! key and the hash v1.31.0 uses to place a workflow on a history shard
//! (`WorkflowIDToHistoryShard`, `common/util.go` @ v1.31.0), computed by the
//! runtime's own Fingerprint32. So every run of a workflow id, and the id's
//! current-run pointer, share one log. The backfill marker names no workflow,
//! and goes to log 0.
//!
//! **Why each log can stand alone.** A record names one execution. It is checked
//! against, and applied over, that execution's nodes and, for a start or a
//! delete, its business id's pointer, all held in the record's own log. Records
//! in different logs therefore touch disjoint state, and replaying the logs in
//! any interleaving builds the same memory. Work on another run is already two
//! transitions, each on its own run and each idempotent, as in v1.31.0.
//!
//! **Why a crash leaves a state the store passed through.** After a crash each
//! log ends where its own last commit did. That combination is still causally
//! whole. Memory holds only durable records (R2), every record is computed from
//! memory and its request, and nothing leaves before its record is durable
//! (R1). So when a record in one log depends on one in another, such as a parent
//! recording its child's start, the other was durable before this one was even
//! submitted. No log can hold an effect whose cause another log lost.
//!
//! **The claim.** In a store of several logs, a process that opens the store
//! writes a claim segment to every log, after replaying them and before writing
//! anything else. A claim does two things:
//!
//! - It names the log's place, log `i` of `n`. Replay refuses a store opened with
//!   a different number of logs, which would misroute its workflows.
//! - It takes each log's next segment number. A process that held the logs
//!   before is fenced at its next append to any of them. Without the claim, a
//!   stale process could go on writing the logs the newcomer had not yet
//!   written, and two processes would each hold part of the store.
//!
//! A claim also carries a number drawn by the opening process. When two
//! processes claim the same segment at once, R5's read-back finds the other's
//! bytes and the loser stops, where identical claims would let both believe
//! they won. A one-log store writes no claim: it is the one-log protocol exactly,
//! and its next append already fences an older process.
//!
//! A claim is never applied. It is appended alone, so it always starts at a
//! frame boundary, and only a segment at a frame boundary is read as one (see
//! [`Claim::parse`]).

use std::{
    collections::hash_map::RandomState,
    hash::{BuildHasher, Hash, Hasher},
    time::{SystemTime, UNIX_EPOCH},
};

use tokeira_runtime::fingerprint32;

use crate::record::Record;

/// The bytes a claim segment starts with. Read as a frame's little-endian
/// length they spell about 1.35 GB, far above any batch a store accepts (see
/// [`MAX_BATCH_BYTES`]), so a segment at a frame boundary that starts with them
/// cannot be the start of a frame.
const MAGIC: [u8; 8] = *b"TKFPLOG\x01";

/// A claim's length: the magic, the log's place and count as `u32`, and the
/// owner as `u64`, all little-endian.
const CLAIM_BYTES: usize = MAGIC.len() + 4 + 4 + 8;

/// The largest batch a store may be configured with. Below the length the
/// claim's magic spells, so a claim can never be read as a frame.
pub const MAX_BATCH_BYTES: usize = 1 << 30;

/// The log, of `logs`, that holds the records of `business_id` in
/// `namespace_id`. `logs` must be at least 1.
pub fn log_for(namespace_id: &str, business_id: &str, logs: usize) -> usize {
    debug_assert!(logs > 0, "a store holds at least one log");
    let mut id = Vec::with_capacity(namespace_id.len() + 1 + business_id.len());
    id.extend_from_slice(namespace_id.as_bytes());
    id.push(b'_');
    id.extend_from_slice(business_id.as_bytes());
    // A u32 always fits a usize on the 32- and 64-bit targets Tokeira builds for.
    fingerprint32(&id) as usize % logs
}

/// The log, of `logs`, that holds `record`.
pub fn log_of(record: &Record, logs: usize) -> usize {
    match record {
        Record::PersistDirty { key, .. }
        | Record::PersistNewExecution { key, .. }
        | Record::DeleteExecution { key } => log_for(&key.namespace_id, &key.business_id, logs),
        Record::SetBackfillMarker { .. } => 0,
    }
}

/// A claim segment: one process's hold on one log of a store of several. See
/// the module documentation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Claim {
    /// The log's place in the store, from 0.
    pub log: u32,
    /// How many logs the store holds.
    pub logs: u32,
    /// A number the claiming process drew, so two processes' claims differ.
    pub owner: u64,
}

impl Claim {
    /// The claim segment's bytes.
    pub fn encode(&self) -> Vec<u8> {
        let mut bytes = Vec::with_capacity(CLAIM_BYTES);
        bytes.extend_from_slice(&MAGIC);
        bytes.extend_from_slice(&self.log.to_le_bytes());
        bytes.extend_from_slice(&self.logs.to_le_bytes());
        bytes.extend_from_slice(&self.owner.to_le_bytes());
        bytes
    }

    /// The claim `segment` holds, if it is one. Only meaningful for a segment
    /// that starts at a frame boundary: a later segment of a batch starts
    /// mid-frame, and its bytes are a record's, whatever they spell.
    pub fn parse(segment: &[u8]) -> Option<Self> {
        if segment.len() != CLAIM_BYTES || segment[..MAGIC.len()] != MAGIC {
            return None;
        }
        let field = |at: usize, len: usize| &segment[at..at + len];
        let u32_at = |at| u32::from_le_bytes(field(at, 4).try_into().expect("four bytes"));
        let owner = u64::from_le_bytes(field(16, 8).try_into().expect("eight bytes"));
        Some(Self {
            log: u32_at(8),
            logs: u32_at(12),
            owner,
        })
    }
}

/// A number for this process's claims that no other process's claims share.
/// `RandomState` is seeded from the operating system's randomness, and each
/// call takes fresh keys, so two stores opened in one process differ too. The
/// number never reaches memory and replay ignores it (rule R4 holds).
pub(crate) fn claim_owner() -> u64 {
    let mut hasher = RandomState::new().build_hasher();
    std::process::id().hash(&mut hasher);
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |since| since.as_nanos())
        .hash(&mut hasher);
    hasher.finish()
}

#[cfg(test)]
mod tests {
    use tokeira_chasm::ExecutionKey;

    use super::*;

    #[test]
    fn a_claim_reads_back_as_written() {
        let claim = Claim {
            log: 3,
            logs: 4,
            owner: 0x0123_4567_89ab_cdef,
        };
        assert_eq!(Claim::parse(&claim.encode()), Some(claim));
        assert_eq!(Claim::parse(&claim.encode()[1..]), None);
        let mut longer = claim.encode();
        longer.push(0);
        assert_eq!(Claim::parse(&longer), None);
    }

    #[test]
    fn a_frame_never_reads_as_a_claim() {
        let frame = crate::record::encode_frame(&Record::SetBackfillMarker {
            name: "x".repeat(CLAIM_BYTES - 6),
        })
        .unwrap();
        assert_eq!(frame.len(), CLAIM_BYTES);
        assert_eq!(Claim::parse(&frame), None);
        assert!(u32::from_le_bytes(MAGIC[..4].try_into().unwrap()) as usize > MAX_BATCH_BYTES);
    }

    #[test]
    fn every_run_of_a_workflow_id_shares_its_log() {
        for logs in 1..=8 {
            for i in 0..64 {
                let workflow_id = format!("wf-{i}");
                let first = log_of(
                    &Record::DeleteExecution {
                        key: ExecutionKey::new("ns", workflow_id.clone(), "run-a"),
                    },
                    logs,
                );
                let second = log_of(
                    &Record::DeleteExecution {
                        key: ExecutionKey::new("ns", workflow_id.clone(), "run-b"),
                    },
                    logs,
                );
                assert_eq!(first, second);
                assert_eq!(first, log_for("ns", &workflow_id, logs));
                assert!(first < logs);
            }
        }
    }

    #[test]
    fn workflow_ids_spread_over_the_logs() {
        let mut counts = [0_usize; 4];
        for i in 0..400 {
            counts[log_for("ns", &format!("wf-{i}"), 4)] += 1;
        }
        assert!(counts.iter().all(|count| *count > 50), "{counts:?}");
    }

    #[test]
    fn two_owners_differ() {
        assert_ne!(claim_owner(), claim_owner());
    }
}
