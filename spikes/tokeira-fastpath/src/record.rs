//! The log's unit: one closed transition as the node store receives it.
//!
//! A [`Record`] is one mutating call on [`ChasmNodeRepository`], captured with
//! every argument. The CHASM engine has already computed everything a replay
//! could otherwise compute differently — the nodes carry their committing
//! [`VersionedTransition`], their task outboxes and their component data, which
//! holds any time or identifier the transition generated — so applying a record
//! needs no clock, no randomness and no registry (rule R4). Applying is
//! installing the nodes the record names.
//!
//! [`apply`] is the one path from a record into memory. The log writer calls it
//! after a record is durable, and replay calls it for every record in the log, so
//! normal operation and replay cannot drift apart (rule R3).
//!
//! **A record carries what a write adds, not the whole node.** Every transition
//! rewrites a node's data whole — the workflow's data holds its whole history —
//! but most of it is bytes the node already had. A write whose fence names the
//! stored version therefore carries only the length of the prefix its data shares
//! with that version's data, and the bytes after it ([`RecordData::Shared`]). The
//! workflow's history is the first field of its data and only ever grows, so the
//! shared prefix is the history the run already had, and the record carries the
//! new events and the rest of the node.
//!
//! Applying a shared write reads the base from memory. That is correct for the
//! same reason the fences are: the store checks the write against memory under
//! its execution's lock and holds the lock until the record is applied, and
//! records apply in log order, so the version the fence names is the version
//! memory holds when the writer applies the record — and again on replay, which
//! rebuilt it from the records before. Applying still needs no clock, randomness
//! or registry (rule R4), only the state the earlier records built. The base's
//! version and length are checked before it is used; a mismatch is a
//! [`NodePersistOutcome::Conflict`], like any other disagreement between memory
//! and the log.
//!
//! On the wire a record is a frame: a little-endian `u32` length, then the
//! record's postcard encoding. A batch is the concatenation of its records'
//! frames, cut into segments, so the log as a whole is one stream of frames, and
//! a batch always ends on a frame boundary.

use std::collections::HashMap;

use serde::{Deserialize, Serialize};
use tokeira_chasm::{ChasmNode, ExecutionKey, NodeMetadata, VersionedTransition};
use tokeira_storage::{
    ChasmNodeRepository, CurrentRun, ExpectedVersion, InMemoryChasmNodeStore, NodePersistOutcome,
    NodeWrite,
};

/// The bytes of a frame's length prefix.
const LENGTH_BYTES: usize = 4;

/// The fewest bytes a write's data must share with the stored data before the
/// record carries only the rest. The shared form adds two lengths, so sharing
/// fewer bytes than this saves next to nothing.
const MIN_SHARED: usize = 32;

/// The fence a node write was admitted under; the serializable twin of
/// [`ExpectedVersion`], which the storage crate does not make serializable.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Expected {
    /// The node did not exist.
    Absent,
    /// The node's stored versioned transition was this one.
    Vt(VersionedTransition),
}

/// A node's data as a record carries it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum RecordData {
    /// The node has no data.
    None,
    /// The node's data, whole.
    Full(Vec<u8>),
    /// The first `keep` bytes of the data stored at the version the write's
    /// fence names, then `tail`.
    Shared {
        /// The stored data's length, checked when the record is applied.
        base_len: u32,
        /// The bytes taken from the stored data.
        keep: u32,
        /// The bytes after them.
        tail: Vec<u8>,
    },
}

/// One node write of a record: [`NodeWrite`] with its data as a [`RecordData`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecordWrite {
    /// The node's encoded path within its execution.
    pub encoded_path: Vec<u8>,
    /// The node's metadata, stamped with the committing versioned transition.
    pub metadata: NodeMetadata,
    /// The node's data.
    pub data: RecordData,
    /// The fence the write was admitted under.
    pub expected: Expected,
}

impl RecordWrite {
    /// The record form of `write`. `stored` is the node memory holds at the
    /// write's path. When it is the version the write's fence names, and the two
    /// datas share at least `MIN_SHARED` (32) leading bytes, the record carries only
    /// the bytes after them. The caller must hold the execution's lock from
    /// reading `stored` until the record is applied (see the module docs).
    pub fn new(write: NodeWrite, stored: Option<&ChasmNode>) -> Self {
        let expected = match write.expected {
            ExpectedVersion::Absent => Expected::Absent,
            ExpectedVersion::Vt(vt) => Expected::Vt(vt),
        };
        let data = match (write.node.data, base(expected, stored)) {
            (None, _) => RecordData::None,
            (Some(data), Some(base)) => shared(base, data),
            (Some(data), None) => RecordData::Full(data),
        };
        Self {
            encoded_path: write.encoded_path,
            metadata: write.node.metadata,
            data,
            expected,
        }
    }

    /// The [`NodeWrite`] this record write stands for, its data rebuilt against
    /// `stored`, the node memory holds at its path. Refused when a shared write's
    /// base is not the stored node, which means memory and the log disagree.
    fn resolve(self, stored: Option<&ChasmNode>) -> Result<NodeWrite, String> {
        let data = match self.data {
            RecordData::None => None,
            RecordData::Full(data) => Some(data),
            RecordData::Shared {
                base_len,
                keep,
                tail,
            } => {
                let Some(base) = base(self.expected, stored) else {
                    return Err(format!(
                        "node at {:?} shares bytes with version {:?}, which memory does not hold",
                        self.encoded_path, self.expected
                    ));
                };
                let keep = keep as usize;
                if base.len() != base_len as usize || keep > base.len() {
                    return Err(format!(
                        "node at {:?} shares {keep} of {base_len} stored bytes, but memory holds {}",
                        self.encoded_path,
                        base.len()
                    ));
                }
                let mut data = Vec::with_capacity(keep + tail.len());
                data.extend_from_slice(&base[..keep]);
                data.extend_from_slice(&tail);
                Some(data)
            }
        };
        Ok(NodeWrite {
            encoded_path: self.encoded_path,
            node: ChasmNode {
                metadata: self.metadata,
                data,
            },
            expected: match self.expected {
                Expected::Absent => ExpectedVersion::Absent,
                Expected::Vt(vt) => ExpectedVersion::Vt(vt),
            },
        })
    }
}

/// The stored data a write may share bytes with: the stored node's data, when
/// the stored node is the version the write's fence names.
fn base(expected: Expected, stored: Option<&ChasmNode>) -> Option<&[u8]> {
    match (expected, stored) {
        (Expected::Vt(vt), Some(node)) if node.metadata.versioned_transition == vt => {
            node.data.as_deref()
        }
        _ => None,
    }
}

/// `data` as the bytes it shares with `base` and the rest, or whole when it
/// shares too few for that to pay.
fn shared(base: &[u8], mut data: Vec<u8>) -> RecordData {
    let keep = shared_prefix(base, &data);
    match (u32::try_from(base.len()), u32::try_from(keep)) {
        (Ok(base_len), Ok(kept)) if keep >= MIN_SHARED => {
            // Moves only the tail, in place: no second copy of the history.
            data.drain(..keep);
            RecordData::Shared {
                base_len,
                keep: kept,
                tail: data,
            }
        }
        _ => RecordData::Full(data),
    }
}

/// The length of the longest common prefix of `a` and `b`. Compares in chunks
/// first: a long run's history is hundreds of kilobytes, and chunk equality is a
/// `memcmp`.
fn shared_prefix(a: &[u8], b: &[u8]) -> usize {
    const CHUNK: usize = 64;
    let len = a.len().min(b.len());
    let mut at = 0;
    while at + CHUNK <= len && a[at..at + CHUNK] == b[at..at + CHUNK] {
        at += CHUNK;
    }
    at + a[at..len]
        .iter()
        .zip(&b[at..len])
        .take_while(|(x, y)| x == y)
        .count()
}

/// One mutating call on the node repository, with all of its arguments.
///
/// The repository has five mutating methods. Four become records; the fifth,
/// `backfill_current_executions`, copies legacy pointers, which a durable store
/// never holds, so it mutates nothing and is never logged.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Record {
    /// [`ChasmNodeRepository::persist_dirty`].
    PersistDirty {
        /// The execution.
        key: ExecutionKey,
        /// The dirty nodes.
        writes: Vec<RecordWrite>,
    },
    /// [`ChasmNodeRepository::persist_new_execution`].
    PersistNewExecution {
        /// The new run.
        key: ExecutionKey,
        /// The root archetype owning the business id.
        archetype_id: u32,
        /// The new run's nodes.
        writes: Vec<RecordWrite>,
        /// The current-run pointer the start sets.
        current: CurrentRun,
        /// The pointer the start was admitted against.
        expected_current: Option<CurrentRun>,
    },
    /// [`ChasmNodeRepository::delete_execution`].
    DeleteExecution {
        /// The execution.
        key: ExecutionKey,
    },
    /// [`ChasmNodeRepository::set_backfill_marker`].
    SetBackfillMarker {
        /// The marker's name.
        name: String,
    },
}

/// The record could not be encoded, or a stream of frames could not be decoded.
#[derive(Debug, thiserror::Error)]
pub enum CodecError {
    /// Postcard refused the record or the frame's bytes.
    #[error("record codec: {0}")]
    Postcard(#[from] postcard::Error),
    /// A record encodes to more than a `u32` length can describe.
    #[error("a record of {0} bytes is too large to frame")]
    TooLarge(usize),
}

/// Encode a record as one frame.
pub fn encode_frame(record: &Record) -> Result<Vec<u8>, CodecError> {
    let body = postcard::to_allocvec(record)?;
    let length = u32::try_from(body.len()).map_err(|_| CodecError::TooLarge(body.len()))?;
    let mut frame = Vec::with_capacity(LENGTH_BYTES + body.len());
    frame.extend_from_slice(&length.to_le_bytes());
    frame.extend_from_slice(&body);
    Ok(frame)
}

/// Decodes a stream of frames that arrives in pieces: segments read from the log
/// cut frames anywhere, and a frame is decoded only once all of its bytes are in.
#[derive(Debug, Default)]
pub struct FrameDecoder {
    buffer: Vec<u8>,
}

impl FrameDecoder {
    /// Add the next piece of the stream, returning every record it completes.
    pub fn push(&mut self, bytes: &[u8]) -> Result<Vec<Record>, CodecError> {
        self.buffer.extend_from_slice(bytes);
        let mut records = Vec::new();
        let mut at = 0;
        while let Some(prefix) = self.buffer.get(at..at + LENGTH_BYTES) {
            let mut length = [0_u8; LENGTH_BYTES];
            length.copy_from_slice(prefix);
            let length = u32::from_le_bytes(length) as usize;
            let Some(body) = self
                .buffer
                .get(at + LENGTH_BYTES..at + LENGTH_BYTES + length)
            else {
                break;
            };
            records.push(postcard::from_bytes(body)?);
            at += LENGTH_BYTES + length;
        }
        self.buffer.drain(..at);
        Ok(records)
    }

    /// Bytes of a frame that has started but not finished. A log read to its end
    /// leaves none, because every batch ends on a frame boundary.
    pub fn pending(&self) -> usize {
        self.buffer.len()
    }
}

/// Apply a durable record to memory. The only path from a record into memory, for
/// both the log writer and replay (rule R3).
///
/// The record was admitted against the same memory under its execution's lock,
/// and records apply in log order, so the fences it carries hold again here, and
/// so do the bases its shared writes name. A [`NodePersistOutcome::Conflict`]
/// therefore means memory and the log disagree, and the caller must stop rather
/// than continue from either.
pub async fn apply(
    memory: &InMemoryChasmNodeStore,
    record: Record,
) -> anyhow::Result<NodePersistOutcome> {
    match record {
        Record::PersistDirty { key, writes } => match resolve(memory, &key, writes).await? {
            Ok(writes) => memory.persist_dirty(&key, writes).await,
            Err(reason) => Ok(NodePersistOutcome::Conflict { reason }),
        },
        Record::PersistNewExecution {
            key,
            archetype_id,
            writes,
            current,
            expected_current,
        } => match resolve(memory, &key, writes).await? {
            Ok(writes) => {
                memory
                    .persist_new_execution(&key, archetype_id, writes, current, expected_current)
                    .await
            }
            Err(reason) => Ok(NodePersistOutcome::Conflict { reason }),
        },
        Record::DeleteExecution { key } => {
            memory.delete_execution(&key).await?;
            Ok(NodePersistOutcome::Applied)
        }
        Record::SetBackfillMarker { name } => {
            memory.set_backfill_marker(&name).await?;
            Ok(NodePersistOutcome::Applied)
        }
    }
}

/// Rebuild a record's writes against memory. Only a shared write needs memory, so
/// a record without one, such as a start, reads nothing.
async fn resolve(
    memory: &InMemoryChasmNodeStore,
    key: &ExecutionKey,
    writes: Vec<RecordWrite>,
) -> anyhow::Result<Result<Vec<NodeWrite>, String>> {
    let stored: HashMap<Vec<u8>, ChasmNode> = if writes
        .iter()
        .any(|write| matches!(write.data, RecordData::Shared { .. }))
    {
        memory.load_execution(key).await?.into_iter().collect()
    } else {
        HashMap::new()
    };
    Ok(writes
        .into_iter()
        .map(|write| {
            let node = stored.get(&write.encoded_path);
            write.resolve(node)
        })
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn marker(name: &str) -> Record {
        Record::SetBackfillMarker {
            name: name.to_owned(),
        }
    }

    #[test]
    fn frames_decode_however_the_stream_is_cut() {
        let records = vec![marker("a"), marker("bb"), marker("ccc")];
        let stream: Vec<u8> = records
            .iter()
            .flat_map(|r| encode_frame(r).unwrap())
            .collect();
        for cut in 0..=stream.len() {
            let mut decoder = FrameDecoder::default();
            let mut decoded = decoder.push(&stream[..cut]).unwrap();
            decoded.extend(decoder.push(&stream[cut..]).unwrap());
            assert_eq!(decoded, records, "cut at {cut}");
            assert_eq!(decoder.pending(), 0);
        }
    }

    fn node(count: i64, data: Option<Vec<u8>>) -> ChasmNode {
        let vt = VersionedTransition {
            namespace_failover_version: 1,
            transition_count: count,
        };
        let mut metadata = NodeMetadata::new(7, Some(tokeira_chasm::LifecycleState::Running), vt);
        metadata.versioned_transition = vt;
        ChasmNode { metadata, data }
    }

    fn write_over(stored: &ChasmNode, data: Vec<u8>) -> NodeWrite {
        NodeWrite {
            encoded_path: b"w".to_vec(),
            node: node(
                stored.metadata.versioned_transition.transition_count + 1,
                Some(data),
            ),
            expected: ExpectedVersion::Vt(stored.metadata.versioned_transition),
        }
    }

    proptest::proptest! {
        // A record write rebuilt against the node it was made against is the
        // write itself, whatever the two datas share.
        #[test]
        fn a_record_write_resolves_to_its_write(
            common in proptest::collection::vec(proptest::prelude::any::<u8>(), 0..300),
            old_rest in proptest::collection::vec(proptest::prelude::any::<u8>(), 0..40),
            new_rest in proptest::collection::vec(proptest::prelude::any::<u8>(), 0..40),
        ) {
            let stored = node(3, Some([common.clone(), old_rest].concat()));
            let write = write_over(&stored, [common, new_rest].concat());
            let record = RecordWrite::new(write.clone(), Some(&stored));
            let resolved = record.resolve(Some(&stored)).unwrap();
            proptest::prop_assert_eq!(resolved.encoded_path, write.encoded_path);
            proptest::prop_assert_eq!(resolved.node, write.node);
            proptest::prop_assert_eq!(resolved.expected, write.expected);
        }

        // The chunked prefix agrees with a byte-at-a-time count.
        #[test]
        fn shared_prefix_counts_every_shared_byte(
            common in proptest::collection::vec(proptest::prelude::any::<u8>(), 0..300),
            a in proptest::collection::vec(proptest::prelude::any::<u8>(), 0..80),
            b in proptest::collection::vec(proptest::prelude::any::<u8>(), 0..80),
        ) {
            let (a, b) = ([common.clone(), a].concat(), [common, b].concat());
            let naive = a.iter().zip(&b).take_while(|(x, y)| x == y).count();
            proptest::prop_assert_eq!(shared_prefix(&a, &b), naive);
        }
    }

    #[test]
    fn a_write_carries_only_what_follows_the_shared_bytes() {
        let history = vec![b'h'; 1000];
        let stored = node(3, Some([history.clone(), b"old state".to_vec()].concat()));
        let write = write_over(
            &stored,
            [history, b"new event, new state".to_vec()].concat(),
        );
        let record = RecordWrite::new(write, Some(&stored));
        assert_eq!(
            record.data,
            RecordData::Shared {
                base_len: 1009,
                keep: 1000,
                tail: b"new event, new state".to_vec(),
            }
        );
    }

    #[test]
    fn a_write_shares_nothing_without_its_fenced_version() {
        let history = vec![b'h'; 1000];
        let stored = node(3, Some(history.clone()));
        let fresh = NodeWrite {
            expected: ExpectedVersion::Absent,
            ..write_over(&stored, history.clone())
        };
        assert!(matches!(
            RecordWrite::new(fresh, Some(&stored)).data,
            RecordData::Full(_)
        ));
        let newer = node(4, Some(history.clone()));
        assert!(matches!(
            RecordWrite::new(write_over(&stored, history.clone()), Some(&newer)).data,
            RecordData::Full(_)
        ));
        let short = node(3, Some(b"too few".to_vec()));
        assert!(matches!(
            RecordWrite::new(
                write_over(&short, b"too few, then more".to_vec()),
                Some(&short)
            )
            .data,
            RecordData::Full(_)
        ));
    }

    // Memory that does not hold the base a shared write names refuses it, rather
    // than rebuilding the node from the wrong bytes.
    #[test]
    fn a_shared_write_refuses_a_base_memory_does_not_hold() {
        let stored = node(3, Some(vec![b'h'; 1000]));
        let record = RecordWrite::new(write_over(&stored, vec![b'h'; 1100]), Some(&stored));
        assert!(matches!(record.data, RecordData::Shared { .. }));
        let newer = node(4, Some(vec![b'h'; 1000]));
        let longer = node(3, Some(vec![b'h'; 1001]));
        for memory in [None, Some(&newer), Some(&longer), Some(&node(3, None))] {
            assert!(record.clone().resolve(memory).is_err(), "{memory:?}");
        }
    }
}
