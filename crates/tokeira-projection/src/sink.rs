use anyhow::Result;
use async_trait::async_trait;
use tokeira_storage::ProjectionRecord;

/// What applying one image did to its run's visibility row.
///
/// Either outcome leaves the stored row at least as new as the image, so the image
/// has nothing left to contribute (`projection-passes` criterion 2.9). A failure is
/// an error, never an outcome.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ApplyOutcome {
    /// The image became the stored row.
    Advanced,
    /// The stored row was already at least as new, so nothing was written.
    Current,
}

/// Projection sink contract.
///
/// A sink applies images in any order and any number of times: an image becomes the
/// stored row only when it is strictly newer, by `(authority_epoch,
/// transition_seq)`, so a repeat or an older image changes nothing. Projectors rely
/// on that, applying only each run's newest image in a page, and so do CHASM's
/// direct applies and its visibility repair.
#[async_trait]
pub trait ProjectionSink: Send + Sync {
    async fn apply(&self, record: &ProjectionRecord, partition_id: u32) -> Result<ApplyOutcome>;

    /// Apply several images, each under its own `partition_id`, answering one result
    /// per record in order. Each answer is what [`Self::apply`] gives that record
    /// alone, and one record's failure leaves the others' answers standing.
    ///
    /// The default applies them one at a time. A store may instead let them share
    /// transactions, which saves round trips when there are many small images.
    async fn apply_many(&self, records: &[ProjectionRecord]) -> Vec<Result<ApplyOutcome>> {
        let mut outcomes = Vec::with_capacity(records.len());
        for record in records {
            outcomes.push(self.apply(record, record.partition_id).await);
        }
        outcomes
    }
}
