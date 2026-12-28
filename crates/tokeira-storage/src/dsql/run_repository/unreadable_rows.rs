//! The rows that a scan over many runs reads and can't decode.
//!
//! No repeat helps with such a row: it is damaged, or a later release wrote it. A scan
//! that failed on it would fail at the same place each time, and the work of every run
//! behind it would wait. So the scan leaves the row out, goes on from the last row that
//! it examined, and tells the operator.

use sqlx::{PgConnection, Row, postgres::PgRow};

use super::*;
use crate::{codec::RunDecodeError, outbound::OUTBOUND_PAGE_LIMIT};

/// How a scan reads its rows.
pub(super) struct Scan<K, T> {
    /// What the log calls the scan.
    pub(super) name: &'static str,
    /// What the error calls one of its rows.
    pub(super) row: &'static str,
    /// The column with the key of the row's run.
    pub(super) run_column: &'static str,
    /// Where the row stands in the scan, also if it can't be decoded.
    pub(super) place: fn(&PgRow) -> Result<K>,
    pub(super) decode: fn(PgRow) -> Result<T>,
}

impl DsqlRunRepository {
    /// Decode the rows that `scan` has read, without those that can't be decoded.
    ///
    /// The caller goes on from the last of `rows`, not from the last one returned, and
    /// doesn't take an empty result for the end. A run is logged once for each scan in
    /// this process, and then at debug level.
    pub(super) fn readable_rows<K, T>(
        &self,
        scan: &Scan<K, T>,
        rows: Vec<PgRow>,
    ) -> Result<Vec<T>> {
        let mut readable = Vec::with_capacity(rows.len());
        for row in rows {
            let run_key = RunKey(row.try_get(scan.run_column)?);
            let decoded = (scan.decode)(row).with_context(|| RunDecodeError {
                run_key,
                kind: scan.row,
            });
            match decoded {
                Ok(row) => readable.push(row),
                Err(error) if self.reported.skip(run_key, scan.name, &error) => {}
                Err(error) => return Err(error),
            }
        }
        Ok(readable)
    }

    /// Read a page of an outbound scan, whose statement `query` makes from the place to
    /// go on from and the number of rows.
    ///
    /// The page is filled past the rows that can't be decoded. So it is short only at the
    /// end of the scan, and the driver, which starts over after an empty page, always
    /// gets to the runs behind them. The number of reads grows with the number of such
    /// rows that stand together, of which each further read passes over up to a hundred.
    pub(super) async fn filled_page<K, T>(
        &self,
        connection: &mut PgConnection,
        scan: &Scan<K, T>,
        mut after: Option<K>,
        limit: usize,
        query: impl Fn(Option<K>, i64) -> sqlx::QueryBuilder<sqlx::Postgres>,
    ) -> Result<Vec<T>> {
        let mut page = Vec::new();
        let mut step = limit;
        loop {
            let mut query = query(after.take(), i64::try_from(step)?);
            let rows = query.build().fetch_all(&mut *connection).await?;
            let more = rows.len() == step;
            after = rows.last().map(scan.place).transpose()?;
            page.extend(self.readable_rows(scan, rows)?);
            if page.len() >= limit || !more {
                page.truncate(limit);
                return Ok(page);
            }
            step = (2 * step).min(OUTBOUND_PAGE_LIMIT);
        }
    }
}
