//! Runs converted by an earlier release may still point at immutable
//! state parts. Every reader joins them in the hot-row transaction until
//! a normal write replaces the pointer. Purging the run removes the parts.
//!
//! That release stored all the pages of a run, in several transactions, before
//! the pointer that names them (`stage_outbound_upgrade` and
//! `do_commit_outbound_upgrade_page` in
//! `crates/tokeira-storage/src/dsql/run_repository/outbound_upgrade.rs @ v0.9.1`).
//! A purge deletes the run's row before its pages. So a snapshot that holds the
//! pointer holds every page, and pages that don't fit it are damage.

use anyhow::{Context, Result, anyhow, ensure};
use serde::{Deserialize, Serialize};
#[cfg(test)]
use sha2::{Digest, Sha256};
use sqlx::PgConnection;
use tokeira_types::RunKey;
use uuid::Uuid;

use crate::{codec::RunDecodeError, dsql::value_parts::PART_BYTES, schema_contract::sha256_hex};

const MAGIC: &[u8] = b"TKUP\x01";

#[derive(Debug, Serialize, Deserialize)]
pub(super) struct StatePointer {
    pub(super) generation: Uuid,
    parts: u32,
    bytes: u64,
    digest: String,
}

impl StatePointer {
    /// Put the state together from its pages, which are numbered from 0 and in that
    /// order. Pages that don't fit are damage of `run`, as the module explains.
    fn assemble(&self, run: RunKey, pages: Vec<(i32, Vec<u8>)>) -> Result<Vec<u8>> {
        self.join(pages).with_context(|| RunDecodeError {
            run_key: run,
            kind: "prepared state",
        })
    }

    fn join(&self, pages: Vec<(i32, Vec<u8>)>) -> Result<Vec<u8>> {
        ensure!(
            pages.len() == self.parts as usize,
            "it has {} pages, not {}",
            pages.len(),
            self.parts
        );
        let mut bytes = Vec::new();
        for (index, (page, data)) in pages.into_iter().enumerate() {
            ensure!(
                page == i32::try_from(index)?,
                "page {page} is in the place of page {index}"
            );
            let last = index + 1 == self.parts as usize;
            ensure!(
                data.len() == PART_BYTES || (last && data.len() < PART_BYTES),
                "page {page} of {} holds {} bytes",
                self.parts,
                data.len()
            );
            bytes.extend(data);
        }
        ensure!(
            bytes.len() as u64 == self.bytes && sha256_hex(&bytes) == self.digest,
            "its bytes are not those that its digest was made of"
        );
        Ok(bytes)
    }
}

#[cfg(test)]
impl StatePointer {
    pub(super) fn new(bytes: &[u8]) -> Result<Self> {
        let digest = Sha256::digest(bytes);
        Ok(Self {
            generation: Uuid::from_slice(&digest[..16])?,
            parts: u32::try_from(bytes.len().div_ceil(PART_BYTES))?,
            bytes: u64::try_from(bytes.len())?,
            digest: format!("{digest:x}"),
        })
    }

    pub(super) fn encode(&self) -> Result<Vec<u8>> {
        let mut bytes = MAGIC.to_vec();
        bytes.extend(postcard::to_allocvec(self)?);
        Ok(bytes)
    }
}

/// The pointer that a run's row holds in place of its state, or `None` if it holds
/// the state. `count` is the row's part count, which the pointer's writer cleared and
/// which only a state cut by a later commit has.
fn decode_pointer(run: RunKey, first: &[u8], count: Option<i32>) -> Result<Option<StatePointer>> {
    if !first.starts_with(b"TKUP") {
        return Ok(None);
    }
    if let Some(&version) = first.get(MAGIC.len() - 1)
        && version > 1
    {
        return Err(crate::codec::UnknownStoredForm {
            kind: "prepared-state envelope",
            found: u32::from(version),
        }
        .into());
    }
    let damaged = || RunDecodeError {
        run_key: run,
        kind: "prepared-state pointer",
    };
    let body = first.strip_prefix(MAGIC).with_context(damaged)?;
    let (pointer, trailing) =
        postcard::take_from_bytes::<StatePointer>(body).with_context(damaged)?;
    ensure!(trailing.is_empty() && pointer.parts > 0, damaged());
    if let Some(count) = count {
        return Err(anyhow!("its row also counts {count} parts of a state").context(damaged()));
    }
    Ok(Some(pointer))
}

/// The run's whole state if its row holds a pointer, with the pages read on
/// `connection`, the transaction that read the row. A failed read stays a plain
/// error, because it says nothing about the run.
pub(super) async fn read(
    connection: &mut PgConnection,
    run: RunKey,
    first: &[u8],
    count: Option<i32>,
) -> Result<Option<Vec<u8>>> {
    let Some(pointer) = decode_pointer(run, first, count)? else {
        return Ok(None);
    };
    let rows: Vec<(i32, Vec<u8>)> = sqlx::query_as("SELECT part_no,data FROM outbound_upgrade_state_part WHERE run_key=$1 AND generation=$2 ORDER BY part_no")
        .bind(run.0).bind(pointer.generation).fetch_all(connection).await?;
    pointer.assemble(run, rows).map(Some)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_later_pointer_is_unknown_but_a_truncated_one_is_damaged() {
        let run = RunKey(Uuid::nil());
        for bytes in [b"TKUP".as_slice(), b"TKUP\0", MAGIC, b"TKUP\x02"] {
            let error = decode_pointer(run, bytes, None).unwrap_err();
            assert_eq!(
                crate::codec::UnknownStoredForm::in_chain(&error).map(|e| e.found),
                (bytes == b"TKUP\x02").then_some(2)
            );
        }
    }
    #[test]
    fn recovery_passes_over_a_later_pointer_and_a_damaged_one() {
        let run = RunKey(Uuid::nil());
        let reported = crate::codec::ReportedRuns::default();
        for bytes in [b"TKUP".as_slice(), b"TKUP\0", b"TKUP\x02", b"TKUP\x01"] {
            let error = decode_pointer(run, bytes, None).unwrap_err();
            let recovered = crate::recovery_index::recovery_state(&reported, run, Err(error));
            assert_eq!(recovered.unwrap(), (run, None));
        }
    }
}
