//! The work that a run asks for with one of its changes, and owes from then on
//! ([`CrossRunEffect`]).
//!
//! The work begins once that change is durable, and nobody waits for it, as in v1.32.0, where a
//! task of the transfer or the outbound queue does it later. After a restart the next server finds
//! what is still owed in the runs that it reads, and begins it again. So each work can happen
//! twice, and says itself how it notices that.
//!
//! **What can't be done now is tried again.** The pauses get longer and differ at random. So after
//! an outage of the store its debts don't come back all at once.

use std::{sync::Weak, time::Duration};

use anyhow::Result;
use async_trait::async_trait;
use time::OffsetDateTime;
use tokeira_chasm::{ExecutionKey, ScheduledTask, Task as _};
use tokeira_runtime::{WorkflowClosing, chasm::SideEffectExecutor};
use tokeira_types::Uuid;
use tokio::time::sleep;

use super::{Arc, FastPath, WorkflowRun, nexus::NexusCall, unless_missing};
use crate::workflow::{CrossRunEffect, cross_run_type};

/// The first pause before failed work is tried again. Each later one is twice as long.
const FIRST_PAUSE: Duration = Duration::from_millis(100);

/// A store that works again gets all the debts within this time.
const LONGEST_PAUSE: Duration = Duration::from_secs(10);

/// Begins what a durable change of a run has asked for.
pub(super) struct Debts(pub(super) Weak<FastPath>);

#[async_trait]
impl SideEffectExecutor for Debts {
    fn task_type_id(&self) -> u32 {
        cross_run_type()
    }

    async fn execute(&self, key: &ExecutionKey, task: &ScheduledTask) -> Result<()> {
        let effect = CrossRunEffect::decode(&task.payload)?;
        // The run has the lock of its ID while this is called, and the work may need it.
        begin(self.0.clone(), key.clone(), effect, Debt::New);
        Ok(())
    }
}

/// Whether the work may have been done already.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Debt {
    /// This server has begun it.
    New,
    /// A run that has closed owes it since before this server started, and can't record that it
    /// was done.
    Inherited,
}

/// Do what the run `source` owes, apart from the caller.
pub(super) fn begin(
    fast: Weak<FastPath>,
    source: ExecutionKey,
    effect: CrossRunEffect,
    debt: Debt,
) {
    spawn(fast, OnRuns(source, effect, debt));
}

/// Something that is owed until it is done.
#[async_trait]
pub(super) trait Work: Send + 'static {
    /// Do what can be done of it now. After an error it is tried again.
    async fn attempt(&mut self, fast: &Arc<FastPath>) -> Result<Next>;

    /// What it is, for a log.
    fn name(&self) -> String;

    /// The fast path has stopped, and there is no further attempt.
    async fn stop(&mut self) {}
}

/// How the work goes on.
pub(super) enum Next {
    /// It is done, or nobody wants it any more.
    Done,
    /// There is more to do after this time.
    After(Duration),
}

/// Do `work`, however many attempts it takes.
pub(super) fn spawn(fast: Weak<FastPath>, work: impl Work) {
    tokio::spawn(work_off(fast, work));
}

async fn work_off(fast: Weak<FastPath>, mut work: impl Work) {
    let mut pauses = Pauses(FIRST_PAUSE);
    // Nothing holds the fast path during a pause, so that it can go. Nor does the pause hold what
    // an attempt needs in memory: it can take an hour, and there can be many.
    while let Some(held) = fast.upgrade() {
        let pause = match work.attempt(&held).await {
            Ok(Next::Done) => return,
            Ok(Next::After(pause)) => {
                pauses = Pauses(FIRST_PAUSE);
                pause
            }
            Err(error) => {
                if !passes(&error) {
                    tracing::warn!(work = work.name(), %error, "work that a workflow owes has failed. It is tried again");
                }
                pauses.next()
            }
        };
        let logs = held.logs.clone();
        drop(held);
        tokio::select! {
            _ = logs.until_stopped() => break,
            () = sleep(pause) => {}
        }
    }
    work.stop().await;
}

/// The pauses before failed work is tried again.
struct Pauses(Duration);

impl Pauses {
    /// The next one. At random it is up to half shorter than it could be.
    fn next(&mut self) -> Duration {
        let pause = self.0;
        self.0 = (2 * pause).min(LONGEST_PAUSE);
        let half = pause / 2;
        let drawn = Uuid::new_v4().as_u128() % (half.as_millis() + 1);
        half + Duration::from_millis(drawn as u64)
    }
}

/// Whether nobody needs to hear that work has failed with `error`. The writer says itself that the
/// store takes nothing, and a target that is about to close is nothing special.
fn passes(error: &anyhow::Error) -> bool {
    error.is::<WorkflowClosing>()
        || error
            .downcast_ref::<tonic::Status>()
            .is_some_and(|status| status.code() == tonic::Code::Unavailable)
}

/// Work of the run at a key on other runs.
struct OnRuns(ExecutionKey, CrossRunEffect, Debt);

#[async_trait]
impl Work for OnRuns {
    async fn attempt(&mut self, fast: &Arc<FastPath>) -> Result<Next> {
        let Self(source, effect, debt) = &*self;
        match effect {
            CrossRunEffect::SignalExternal { initiated_event_id }
            | CrossRunEffect::CancelExternal { initiated_event_id } => {
                fast.call_external(source, effect, *initiated_event_id)
                    .await?;
            }
            CrossRunEffect::StartChild { initiated_event_id } => {
                fast.start_child(source, effect, *initiated_event_id)
                    .await?;
            }
            CrossRunEffect::ReleaseChild { initiated_event_id } => {
                fast.release_child(source, effect, *initiated_event_id)
                    .await?;
            }
            CrossRunEffect::ChildResult => fast.report_to_parent(source, effect).await?,
            CrossRunEffect::ParentClose { .. } => fast.close_child(source, effect, *debt).await?,
            CrossRunEffect::DeliverCallbacks => fast.deliver_callbacks(source).await?,
            // A call takes longer and has a state of its own.
            CrossRunEffect::NexusStart { .. } | CrossRunEffect::NexusCancel { .. } => {
                if let Some(call) = NexusCall::new(source, effect) {
                    spawn(Arc::downgrade(fast), call);
                }
            }
        }
        Ok(Next::Done)
    }

    fn name(&self) -> String {
        format!("{:?} of {:?}", self.1, self.0)
    }
}

impl FastPath {
    /// The work goes on at `due`.
    pub(super) fn at(&self, due: OffsetDateTime) -> Next {
        Next::After((due - self.now()).try_into().unwrap_or_default())
    }

    /// What `look` finds in the run `source`, or `None` if it doesn't owe `effect` any more.
    pub(super) async fn owed<T>(
        &self,
        source: &ExecutionKey,
        effect: &CrossRunEffect,
        look: impl FnOnce(&mut WorkflowRun) -> Result<T>,
    ) -> Result<Option<T>> {
        let found = self
            .read(source, |run| {
                run.owes(effect).then(|| look(run)).transpose()
            })
            .await;
        Ok(unless_missing(found)?.flatten())
    }
}
