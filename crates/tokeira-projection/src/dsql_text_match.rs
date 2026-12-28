//! How a visibility query matches `Text`, and when a store changes over.
//!
//! 0.9.1 indexes the distinct ASCII words of a value and nothing else. This release
//! also writes each value's words in order and can match phrases in them, as v1.32.0
//! does. A run that 0.9.1 published has no ordered words until the rebuild reaches it,
//! and an ordered comparison is false on such a run however it's written. So every
//! Text comparison keeps to the words that both releases write until the rebuild has
//! reached every run. Its completed marker is what tells a node that.

use std::{
    future::Future,
    sync::{Mutex, MutexGuard, PoisonError},
    time::Duration,
};

use anyhow::Result;
// The paused-time tests advance this clock.
use tokio::time::Instant;

use super::normalize_text_literal;
use crate::types::{CompareOp, CompiledFilter, FieldRef, FilterExpr, SearchAttrType};

/// The first Text query once the last check is two seconds old must consult
/// the marker again. Without a Text query the node need not poll at all.
const RECHECK_AFTER: Duration = Duration::from_secs(2);

/// Which rows answer a Text comparison. One query takes one value for its whole
/// filter: a page and a count that mixed the two would contradict themselves.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum TextMatch {
    /// 0.9.1's rule over the distinct ASCII words: see [`WordTest`].
    OneWord,
    /// v1.32.0's rule over the ordered words. Only right once every run has them.
    Ordered,
}

/// What 0.9.1 asks of a run for one Text comparison. `Lacks` and `Always` hold on a
/// run without the attribute, unlike v1.32.0's negated match
/// (`v0.9.1:crates/tokeira-projection/src/dsql_store.rs`, `compile_custom_compare`
/// and `compile_multi_value_compare`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum WordTest {
    Never,
    Always,
    Has(String),
    Lacks(String),
}

impl WordTest {
    /// Only a literal of exactly one ASCII word can match. 0.9.1 doesn't look for the
    /// words of any other literal, so `=` never holds and `!=` always does. The caller
    /// has already refused the ordering operators.
    pub(super) fn new(op: CompareOp, literal: &str) -> Self {
        match (normalize_text_literal(literal), op) {
            (Some(word), CompareOp::Ne) => Self::Lacks(word),
            (Some(word), _) => Self::Has(word),
            (None, CompareOp::Ne) => Self::Always,
            (None, _) => Self::Never,
        }
    }
}

/// What this process last learned of the rebuild's marker. The store's clones share it.
#[derive(Debug, Default)]
pub(super) struct TextSwitch(Mutex<Seen>);

#[derive(Clone, Copy, Debug, Default)]
enum Seen {
    #[default]
    Nothing,
    /// When the newest read that found the marker incomplete began.
    Incomplete(Instant),
    /// Final. Every run has its ordered words, and every later publication brings its
    /// own, so nothing can make the marker incomplete again.
    Complete,
}

impl TextSwitch {
    /// Decide how `filter` matches Text. `complete` reads the marker, and runs only when
    /// the filter compares Text and what is known is too old. Call this before the query
    /// takes its snapshot: a marker complete before then covers every row it sees.
    ///
    /// A failed read fails the query. Either guess could be wrong for the store.
    pub(super) async fn choose(
        &self,
        filter: &CompiledFilter,
        complete: impl Future<Output = Result<bool>>,
    ) -> Result<TextMatch> {
        if !filter.expr.as_ref().is_some_and(compares_text) {
            return Ok(TextMatch::Ordered);
        }
        let started = Instant::now();
        let known = *self.seen();
        match known {
            Seen::Complete => return Ok(TextMatch::Ordered),
            Seen::Incomplete(at) if started.saturating_duration_since(at) < RECHECK_AFTER => {
                return Ok(TextMatch::OneWord);
            }
            Seen::Incomplete(_) | Seen::Nothing => {}
        }
        // Queries that arrive together each read the marker. Waiting for one another's
        // read would make them all wait out its timeout when the store is slow.
        let complete = complete.await?;
        let mut seen = self.seen();
        // Reads overlap, so an older one can answer last. It must neither undo a
        // completed marker nor bring the time of the last read forward.
        *seen = match *seen {
            Seen::Complete => Seen::Complete,
            _ if complete => Seen::Complete,
            Seen::Incomplete(at) => Seen::Incomplete(at.max(started)),
            Seen::Nothing => Seen::Incomplete(started),
        };
        Ok(match *seen {
            Seen::Complete => TextMatch::Ordered,
            Seen::Incomplete(_) | Seen::Nothing => TextMatch::OneWord,
        })
    }

    fn seen(&self) -> MutexGuard<'_, Seen> {
        // The guarded value is replaced whole, so a panic can't leave half of it.
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// Presence checks and the internal token predicates read the same rows either way.
fn compares_text(expr: &FilterExpr) -> bool {
    match expr {
        FilterExpr::And(lhs, rhs) | FilterExpr::Or(lhs, rhs) => {
            compares_text(lhs) || compares_text(rhs)
        }
        FilterExpr::Not(expr) => compares_text(expr),
        FilterExpr::Compare { field, .. } => matches!(
            field,
            FieldRef::Custom {
                attr_type: SearchAttrType::Text,
                ..
            }
        ),
        FilterExpr::IsNull { .. }
        | FilterExpr::In { .. }
        | FilterExpr::Between { .. }
        | FilterExpr::StartsWith { .. } => false,
    }
}
