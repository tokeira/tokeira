//! The order and the pages of a namespace's batches.
//!
//! v1.32.0 lists batches as workflows, through visibility: running ones first, then
//! by close time and by start time, the latest first
//! (`common/persistence/visibility/store/elasticsearch/visibility_store.go:103-106
//! @ v1.32.0`). The table isn't ordered by time, so a page reads every record of the
//! namespace, a bounded number at a time, and keeps the first ones. A record is
//! small, no request is read, and nothing is held between two reads.

use std::{cmp::Reverse, collections::BTreeMap};

use serde::{Deserialize, Serialize};
use time::OffsetDateTime;
use tokeira_projection::InvalidVisibilityPageToken;
use tokeira_runtime::{BatchOperationInfo, JobId};
use tokeira_storage::{BatchOperationRepository, StoredBatchOperation};
use tokeira_types::NamespaceId;

use super::host::store_error;
use crate::errors::{EdgeError, EdgeResult};

/// The records one read brings.
const LIST_ROWS: usize = 1000;

/// Where a batch comes in the list, which is also what a page token holds. The close
/// time of a running batch is `None`, and that comes first. The job ID settles ties.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
struct Place {
    closed: Option<Reverse<OffsetDateTime>>,
    started: Reverse<OffsetDateTime>,
    job_id: String,
}

impl Place {
    fn of(row: &StoredBatchOperation) -> Self {
        Self {
            closed: row.record.close_time.map(Reverse),
            started: Reverse(row.record.start_time),
            job_id: row.key.job_id.clone(),
        }
    }
}

/// Read the page of up to `page_size` batches after `token`, and the token of the next
/// one. An empty token is the first page.
pub(super) async fn list(
    repository: &dyn BatchOperationRepository,
    namespace_id: NamespaceId,
    page_size: usize,
    token: &[u8],
) -> EdgeResult<(Vec<BatchOperationInfo>, Option<Vec<u8>>)> {
    let after = if token.is_empty() {
        None
    } else {
        let place: Place = serde_json::from_slice(token)
            .map_err(|_| EdgeError::from(anyhow::Error::from(InvalidVisibilityPageToken)))?;
        Some(place)
    };
    let mut page = BTreeMap::new();
    let mut read_to: Option<String> = None;
    loop {
        let rows = repository
            .list_batch_operations(namespace_id, read_to.as_deref(), LIST_ROWS)
            .await
            .map_err(store_error)?;
        let last = rows.len() < LIST_ROWS;
        read_to = rows.last().map(|row| row.key.job_id.clone());
        for row in rows {
            let place = Place::of(&row);
            if after.as_ref().is_some_and(|after| place <= *after) {
                continue;
            }
            page.insert(place, row);
            // One more than the page tells whether another one follows.
            if page.len() > page_size + 1 {
                page.pop_last();
            }
        }
        if last {
            break;
        }
    }
    let next = if page.len() > page_size {
        page.pop_last();
        page.last_key_value()
            .map(|(place, _)| serde_json::to_vec(place))
            .transpose()
            .map_err(|error| EdgeError::Internal(error.to_string()))?
    } else {
        None
    };
    let page = page.into_values().map(|row| BatchOperationInfo {
        job_id: JobId(row.key.job_id),
        operation_type: row.record.operation_type,
        state: row.record.state,
        start_time: row.record.start_time,
        close_time: row.record.close_time,
    });
    Ok((page.collect(), next))
}
