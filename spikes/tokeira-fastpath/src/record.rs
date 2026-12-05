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
//! On the wire a record is a frame: a little-endian `u32` length, then the
//! record's postcard encoding. A batch is the concatenation of its records'
//! frames, cut into segments, so the log as a whole is one stream of frames, and
//! a batch always ends on a frame boundary.

use serde::{Deserialize, Serialize};
use tokeira_chasm::{ChasmNode, ExecutionKey, VersionedTransition};
use tokeira_storage::{
    ChasmNodeRepository, CurrentRun, ExpectedVersion, InMemoryChasmNodeStore, NodePersistOutcome,
    NodeWrite,
};

/// The bytes of a frame's length prefix.
const LENGTH_BYTES: usize = 4;

/// The fence a node write was admitted under; the serializable twin of
/// [`ExpectedVersion`], which the storage crate does not make serializable.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Expected {
    /// The node did not exist.
    Absent,
    /// The node's stored versioned transition was this one.
    Vt(VersionedTransition),
}

/// One node write of a record: the serializable twin of [`NodeWrite`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecordWrite {
    /// The node's encoded path within its execution.
    pub encoded_path: Vec<u8>,
    /// The node, stamped with the committing versioned transition.
    pub node: ChasmNode,
    /// The fence the write was admitted under.
    pub expected: Expected,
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

impl From<NodeWrite> for RecordWrite {
    fn from(write: NodeWrite) -> Self {
        Self {
            encoded_path: write.encoded_path,
            node: write.node,
            expected: match write.expected {
                ExpectedVersion::Absent => Expected::Absent,
                ExpectedVersion::Vt(vt) => Expected::Vt(vt),
            },
        }
    }
}

impl From<RecordWrite> for NodeWrite {
    fn from(write: RecordWrite) -> Self {
        Self {
            encoded_path: write.encoded_path,
            node: write.node,
            expected: match write.expected {
                Expected::Absent => ExpectedVersion::Absent,
                Expected::Vt(vt) => ExpectedVersion::Vt(vt),
            },
        }
    }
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
/// and records apply in log order, so the fences it carries hold again here. A
/// [`NodePersistOutcome::Conflict`] therefore means memory and the log disagree,
/// and the caller must stop rather than continue from either.
pub async fn apply(
    memory: &InMemoryChasmNodeStore,
    record: Record,
) -> anyhow::Result<NodePersistOutcome> {
    match record {
        Record::PersistDirty { key, writes } => {
            memory
                .persist_dirty(&key, writes.into_iter().map(NodeWrite::from).collect())
                .await
        }
        Record::PersistNewExecution {
            key,
            archetype_id,
            writes,
            current,
            expected_current,
        } => {
            memory
                .persist_new_execution(
                    &key,
                    archetype_id,
                    writes.into_iter().map(NodeWrite::from).collect(),
                    current,
                    expected_current,
                )
                .await
        }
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
}
