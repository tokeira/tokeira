//! Tells the completion callbacks of a closed workflow how it ended.
//!
//! What is sent, and what an answer means, is as in the normal engine, whose functions are used
//! (`chasm/lib/callback/invocable_outbound.go @ v1.32.0`). The attempts are recorded beside the
//! run ([`crate::callback`]).
//!
//! **Each callback goes its own way.** One that doesn't answer holds up no other one. Each has a
//! task that makes one attempt after the other, and in between it waits until the next one is due.
//! After a restart the closed run still owes its callbacks, and those that aren't done go on where
//! they were.
//!
//! **An attempt is made at least once.** Its outcome is recorded after it. A crash in between
//! makes the next server repeat it, as in v1.32.0. If only the store is away, the outcome is kept
//! until it can be recorded, so that the receiver isn't told the same again and again.
//!
//! **The records of the attempts stay in memory as long as their run does.** Whoever wants them
//! comes by the run, and to him a record that isn't there means that no attempt was made
//! ([`Table::has_deliveries`]).
//!
//! [`Table::has_deliveries`]: crate::residents::Table

use std::time::Duration;

use anyhow::{Result, anyhow};
use async_trait::async_trait;
use prost::Message as _;
use time::OffsetDateTime;
use tokeira_chasm::{
    BusinessIdPolicy, ChasmError, ComponentRef, EngineComponent as _, ExecutionKey,
};
use tokeira_kernel::{
    CallbackSpec, CompletionCallback, CompletionCallbackAttemptedRequest, HistoryEvent, Link,
    WorkflowState, callback_completion_outcome,
};
use tokeira_runtime::{
    CompletionContext, callback_attachments, callback_attempted, callback_link, chasm::TypedEngine,
    invoke_nexus_callback, nexus_completion,
};
use tokio::time::timeout;

use super::{
    Arc, FastPath,
    debts::{Next, Work, spawn_owed},
    not_loaded, place, refusal, take_state, unfound, unless_missing,
};
use crate::{
    callback::{CallbackData, CallbackDelivery, delivery_archetype, delivery_key, is_owed},
    nodes::committing,
    record::ROOT,
    residents::{Stage, lock_of_deliveries},
    workflow::CrossRunEffect,
};

/// How long a receiver may take for an answer (`RequestTimeout`,
/// `chasm/lib/callback/config.go:23-27 @ v1.32.0`).
const ATTEMPT_TIMEOUT: Duration = Duration::from_secs(10);

/// Telling a callback of a closed run how that ended.
pub(super) struct Delivery {
    /// The run.
    source: ExecutionKey,
    /// Which of its callbacks.
    index: usize,
    /// An attempt that was made and couldn't be recorded. Then only that is tried again.
    unrecorded: Option<Attempted>,
}

/// An attempt at a callback: how many there were before it, and how it went.
type Attempted = (u32, CompletionCallbackAttemptedRequest);

impl Delivery {
    pub(super) fn new(source: ExecutionKey, index: usize) -> Self {
        Self {
            source,
            index,
            unrecorded: None,
        }
    }
}

#[async_trait]
impl Work for Delivery {
    async fn attempt(&mut self, fast: &Arc<FastPath>) -> Result<Next> {
        let due = fast
            .attempt_callback(&self.source, self.index, &mut self.unrecorded)
            .await?;
        Ok(due.map_or(Next::Done, |due| fast.at(due)))
    }

    fn name(&self) -> String {
        format!("callback {} of {:?}", self.index, self.source)
    }
}

impl FastPath {
    /// Begin to tell the callbacks of the closed run `source` how it ended, those that don't know
    /// it yet.
    pub(super) async fn deliver_callbacks(self: &Arc<Self>, source: &ExecutionKey) -> Result<()> {
        let owed = self
            .owed(source, &CrossRunEffect::DeliverCallbacks, take_state)
            .await?;
        let Some(mut closed) = owed else {
            return Ok(());
        };
        self.find_callbacks(&closed).await?;
        self.show_callbacks(&mut closed)?;
        for (index, callback) in closed.completion_callbacks.iter().enumerate() {
            if is_owed(callback) {
                let delivery = Delivery::new(source.clone(), index);
                spawn_owed(Arc::downgrade(self), delivery, self.debt(source)?);
            }
        }
        Ok(())
    }

    /// Have the deliveries of `run`, which is in memory, there as well, if there are any. Those of a
    /// run that has closed here are. But if the run comes from the store, or from an earlier server,
    /// they can be stored, and memory knows nothing of them. An attempt that isn't found would be
    /// made again.
    pub(super) async fn find_callbacks(&self, run: &WorkflowState) -> Result<()> {
        if run.is_open() || run.completion_callbacks.is_empty() {
            return Ok(());
        }
        // They have the workflow ID of the run, so they are in the same log.
        let (log, deliveries) = place(&delivery_key(run))?;
        let is_unknown = {
            let table = self.logs.residents().table(log);
            let run = table.get(run.run_key);
            run.is_some_and(|run| run.inherited() && run.deliveries().is_none())
        };
        if !is_unknown {
            return Ok(());
        }
        let found = self.logs.find(Some(log), deliveries).await;
        let found = found.map_err(|error| unfound(error, Some(&run.workflow_id.0)))?;
        let pinned = found.map(|(_, pinned)| pinned);
        let mut table = self.logs.residents().table(log);
        table.has_deliveries(run.run_key, pinned);
        Ok(())
    }

    /// Bring the callbacks of `run` to where their deliveries are. Those of a run that goes on
    /// have none.
    pub(super) fn show_callbacks(&self, run: &mut WorkflowState) -> Result<()> {
        if run.is_open() || run.completion_callbacks.is_empty() {
            return Ok(());
        }
        let (log, key) = place(&delivery_key(run))?;
        let table = self.logs.residents().table(log);
        let Some(deliveries) = table.get(key) else {
            return Ok(());
        };
        // It is there, so attempts were made, also if nobody can read them.
        let root = deliveries.nodes().get(ROOT);
        let root = root.ok_or_else(|| not_loaded(key))?;
        let data = CallbackData::decode(root.data.as_deref().unwrap_or_default())?;
        drop(table);
        CallbackDelivery::from_data(data).show(run)
    }

    /// Make the next attempt at callback `index` of the closed run `source`, if its time has come,
    /// and record it. Gives the time of the one after it, unless the callback is done.
    async fn attempt_callback(
        &self,
        source: &ExecutionKey,
        index: usize,
        unrecorded: &mut Option<Attempted>,
    ) -> Result<Option<OffsetDateTime>> {
        let found = self.read(source, |run| Ok((take_state(run)?, run.close_event()?)));
        // Somebody can delete the workflow, and its callbacks with it.
        let Some((closed, event)) = unless_missing(found.await)? else {
            return Ok(None);
        };
        let mut shown = closed.clone();
        self.show_callbacks(&mut shown)?;
        let Some(callback) = shown
            .completion_callbacks
            .get(index)
            .filter(|it| is_owed(it))
        else {
            return Ok(None);
        };
        if let Some(due) = callback.next_attempt_at
            && due > self.now()
        {
            return Ok(Some(due));
        }
        // If somebody else has recorded an attempt since, the answer to this one says nothing about
        // the next.
        unrecorded.take_if(|(attempts, _)| *attempts != callback.attempt);
        let (attempts, attempted) = match unrecorded {
            Some(attempted) => attempted,
            None => {
                let event = event.ok_or_else(|| anyhow!("a closed run has no last event"))?;
                let attempted = self.call_back(source, &shown, &event, index).await?;
                unrecorded.insert((callback.attempt, attempted))
            }
        };
        let recorded = self
            .record_attempt(&closed, *attempts, attempted.clone())
            .await?;
        *unrecorded = None;
        Ok(match recorded {
            Some(callback) => callback.next_attempt_at,
            // There is another record already. The next look finds it.
            None => Some(self.now()),
        })
    }

    /// Tell callback `index` of `run` once that the run has ended with `event`.
    async fn call_back(
        &self,
        source: &ExecutionKey,
        run: &WorkflowState,
        event: &HistoryEvent,
        index: usize,
    ) -> Result<CompletionCallbackAttemptedRequest> {
        let outcome = callback_completion_outcome(&event.kind)
            .ok_or_else(|| anyhow!("event {} ends no chain of runs", event.event_id))?;
        let callback = &run.completion_callbacks[index];
        let CallbackSpec::Nexus { url, header } = &callback.spec;
        let links = Vec::from_iter(self.callback_link(source, run, index).await?);
        let context = CompletionContext {
            header,
            links: &links,
            start_time: Some(run.started_at),
            close_time: run.closed_at,
        };
        let call = invoke_nexus_callback(
            self.nexus.completions.as_ref(),
            &self.nexus.completion_config,
            url,
            // The nodes of an older release, which couldn't read this form, never have a workflow
            // of the fast path.
            nexus_completion(&outcome, url, false),
            &context,
        );
        // The look for the link can have taken a while. Somebody can have made the attempt
        // meanwhile, or deleted the workflow.
        self.may_call(|| self.waits_for_attempt(source, index, callback.attempt))?;
        let delivery = tokio::select! {
            biased;
            stopped = self.logs.until_stopped() => return Err(refusal(stopped.into())),
            answer = timeout(ATTEMPT_TIMEOUT, call) => {
                answer.unwrap_or_else(|_| Err(anyhow!("callback delivery timed out")))
            }
        };
        Ok(callback_attempted(
            &self.nexus.completion_config,
            run.run_key,
            index,
            callback.attempt,
            delivery,
            self.now(),
        ))
    }

    /// Whether callback `index` of the closed run `source` still waits for the attempt that comes
    /// after `attempts` others.
    fn waits_for_attempt(&self, source: &ExecutionKey, index: usize, attempts: u32) -> bool {
        let shown = self.loaded(source).and_then(|mut it| {
            let mut run = take_state(&mut it.run)?;
            self.show_callbacks(&mut run)?;
            Ok(run)
        });
        shown.is_ok_and(|run| {
            let callback = run.completion_callbacks.get(index);
            callback.is_some_and(|it| is_owed(it) && it.attempt == attempts)
        })
    }

    /// The link to the run that goes with its callback `index`: it names the request that attached
    /// the callback, or the start. The receiver needs it if it hears of the end before it has the
    /// answer to its call that started the workflow (`GetNexusCompletion`,
    /// `mutable_state_impl.go:881-912 @ v1.32.0`).
    ///
    /// `None` if the namespace has no name, as in the normal engine.
    async fn callback_link(
        &self,
        source: &ExecutionKey,
        run: &WorkflowState,
        index: usize,
    ) -> Result<Option<Link>> {
        let (Some(namespace), _) = self.namespace(run.namespace_id).await? else {
            return Ok(None);
        };
        let attachments = callback_attachments(run, |event_id| {
            self.read(source, move |run| Ok(run.event(event_id)?))
        });
        let attachments = attachments.await?;
        let attached_by = attachments.get(index).and_then(Option::as_deref);
        Ok(Some(callback_link(run, namespace, attached_by)))
    }

    /// Record an attempt at a callback of `closed` that had `attempts` before it, and give the
    /// callback as it is then. `None` if that attempt is recorded already.
    async fn record_attempt(
        &self,
        closed: &WorkflowState,
        attempts: u32,
        attempted: CompletionCallbackAttemptedRequest,
    ) -> Result<Option<CompletionCallback>> {
        let key = delivery_key(closed);
        let (log, run) = place(&key)?;
        let id = lock_of_deliveries(run);
        let guard = self.logs.lock(log, &[id]).await.map_err(refusal)?;
        // Nobody can pin the record of the first attempt before it is there. Until it is pinned,
        // this lock keeps it in memory.
        let _until_kept = guard.clone();
        let known = self.logs.residents().table(log).get(run).is_some();
        let deliveries = TypedEngine::<CallbackDelivery>::new(self.engine.clone());
        let record = |delivery: &mut CallbackDelivery| {
            delivery
                .record(closed.clone(), attempts, attempted.clone())
                .map_err(|error| ChasmError::Internal(format!("{error:#}")))
        };
        let change = async {
            if known {
                let place = ComponentRef::new(
                    key.clone(),
                    delivery_archetype(),
                    Default::default(),
                    Vec::new(),
                    Default::default(),
                );
                let recorded = deliveries.update_if(&place, |delivery, _| record(delivery));
                return Ok(recorded.await?.map(|(callback, _)| callback));
            }
            let (mut recorded, policy) = (None, BusinessIdPolicy::default());
            let first = CallbackDelivery::initial(closed);
            deliveries
                .start_with(key.clone(), first, None, policy, |delivery, _| {
                    recorded = record(delivery)?;
                    Ok(())
                })
                .await?;
            Ok::<_, ChasmError>(recorded)
        };
        let (recorded, refused) = committing(guard, change).await;
        if let Some(refused) = refused {
            return Err(refusal(refused));
        }
        let recorded = recorded?;
        let runs = {
            let mut table = self.logs.residents().table(log);
            let deliveries = table.pin(run);
            table.has_deliveries(closed.run_key, deliveries);
            let deliveries = table.get(run);
            deliveries.is_some_and(|it| *it.stage() == Stage::Running)
        };
        if !runs {
            self.engine.drop_timer(&key);
        }
        Ok(recorded)
    }
}
