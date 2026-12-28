//! Workflow limits of zero, in a batch of history that 0.9.1 reads.
//!
//! v1.32.0 keeps a zero run or execution timeout in the events of a start, of a
//! child's start and of a continue-as-new, where it says that there is no limit
//! (`service/history/api/command_attr_validator.go:443,551 @ v1.32.0`). 0.9.1
//! stores no limit instead, and takes a zero for a deadline that has passed
//! (`evaluate_workflow_timeout`, `crates/tokeira-runtime/src/timeout.rs @
//! v0.9.1`). It reads a child's limits from the parent's event when it owns the
//! child's shard (`child_start_request`,
//! `crates/tokeira-runtime/src/publisher/outbound/child.rs @ v0.9.1`), so a zero
//! there would end the child as soon as it starts.
//!
//! So the frozen events of `history_v2` hold no limit in the place of a zero,
//! and a section after the last event says where one was.
//!
//! The other limits need nothing. A run's state holds no zero, because the
//! kernel leaves it out. A workflow task's limit is always positive. For an
//! activity or a Nexus operation both releases take a zero for no limit.

use serde::{Serialize, Serializer};
use time::Duration;
use tokeira_kernel::{HistoryEvent, HistoryEventKind};

use super::{ExtensionSection, ZERO_LIMITS_SECTION, decode_exact};

// Which limits of an event are zero. The numbers are stored.
const EXECUTION: u8 = 1;
const RUN: u8 = 2;

/// The execution limit and the run limit of an event, borrowed as the event is.
macro_rules! limits {
    ($kind:expr) => {
        match $kind {
            HistoryEventKind::WorkflowExecutionStarted {
                workflow_execution_timeout,
                workflow_run_timeout,
                ..
            }
            | HistoryEventKind::WorkflowExecutionStartedV2 {
                workflow_execution_timeout,
                workflow_run_timeout,
                ..
            }
            // Stored as the start before it, whose zeros are left out as well.
            | HistoryEventKind::WorkflowExecutionStartedV3 {
                workflow_execution_timeout,
                workflow_run_timeout,
                ..
            }
            | HistoryEventKind::StartChildWorkflowExecutionInitiated {
                workflow_execution_timeout,
                workflow_run_timeout,
                ..
            }
            | HistoryEventKind::StartChildWorkflowExecutionInitiatedV2 {
                workflow_execution_timeout,
                workflow_run_timeout,
                ..
            }
            | HistoryEventKind::WorkflowExecutionContinuedAsNew {
                workflow_execution_timeout,
                workflow_run_timeout,
                ..
            } => Some([workflow_execution_timeout, workflow_run_timeout]),
            _ => None,
        }
    };
}

/// Which limits of the event are zero, or 0 for none.
pub(super) fn of(event: &HistoryEvent) -> u8 {
    let Some(limits) = limits!(&event.kind) else {
        return 0;
    };
    limits
        .into_iter()
        .zip([EXECUTION, RUN])
        .filter(|(limit, _)| limit.is_some_and(|limit| limit.is_zero()))
        .map(|(_, which)| which)
        .sum()
}

/// A limit as the frozen events hold it.
pub(super) fn serialize<S: Serializer>(
    limit: &Option<Duration>,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    limit.filter(|limit| !limit.is_zero()).serialize(serializer)
}

/// The zeros of a batch by ascending place, if it has any.
pub(super) fn section(events: &[HistoryEvent]) -> postcard::Result<Option<ExtensionSection>> {
    let zeros: Vec<_> = (0_u32..)
        .zip(events.iter().map(of))
        .filter(|(_, which)| *which != 0)
        .collect();
    if zeros.is_empty() {
        return Ok(None);
    }
    Ok(Some(ExtensionSection {
        tag: ZERO_LIMITS_SECTION,
        payload: postcard::to_allocvec(&zeros)?,
    }))
}

/// Put the zeros back into the events that were stored without them. They go into
/// the exact kinds, so the details of the events have to be back before.
pub(super) fn restore(events: &mut [HistoryEvent], payload: &[u8]) -> Result<(), &'static str> {
    let zeros = decode_exact::<Vec<(u32, u8)>>(payload).ok_or("undecodable zero limits")?;
    if zeros.is_empty() || !zeros.windows(2).all(|pair| pair[0].0 < pair[1].0) {
        return Err("empty, unordered or duplicate zero limits");
    }
    for (place, which) in zeros {
        if !(1..=EXECUTION | RUN).contains(&which) {
            return Err("unknown zero limit");
        }
        let limits = usize::try_from(place)
            .ok()
            .and_then(|place| events.get_mut(place))
            .and_then(|event| limits!(&mut event.kind))
            .ok_or("zero limit without its event")?;
        for (limit, zero) in limits.into_iter().zip([EXECUTION, RUN]) {
            if which & zero != 0 && limit.replace(Duration::ZERO).is_some() {
                return Err("zero limit beside another one");
            }
        }
    }
    Ok(())
}
