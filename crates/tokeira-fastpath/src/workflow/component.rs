//! The fields of [`WorkflowRun`], and its state as it is stored and as it is decoded.
//!
//! Those two have to say the same. So only this module can reach the fields, and there is one way
//! to change what is stored ([`WorkflowRun::data_mut`]). It drops the decoded state first.

use std::sync::OnceLock;

use tokeira_chasm::{
    ChasmError, Component, ContextMetadata, EngineComponent, Field, MutableContext, RootComponent,
    TerminateReason, archetype_id_for_fqn,
};
use tokeira_chasm_derive::Component;
use tokeira_kernel::WorkflowState;
use tokeira_storage::codec::{decode_workflow_state, encode_workflow_state};

use super::{WorkflowData, internal};

/// One workflow run on the fast path (archetype `"fastpath.workflow"`).
///
/// A transient field isn't stored, and it isn't always as new when a task's handler gets the run.
/// It can have what an earlier task has left there. So no handler may rely on either.
#[derive(Component)]
#[chasm(fqn = "fastpath.workflow")]
#[derive(Debug)]
pub struct WorkflowRun {
    #[chasm(data)]
    data: Field<WorkflowData>,
    /// [`WorkflowData::state`] decoded, from its first use until the data can change.
    #[chasm(transient)]
    state: OnceLock<Box<WorkflowState>>,
    #[chasm(transient)]
    meta: ContextMetadata,
}

/// The kind of execution that a workflow's run is.
pub(crate) fn workflow_archetype() -> u32 {
    archetype_id_for_fqn(WorkflowRun::FQN)
}

fn no_data() -> ChasmError {
    ChasmError::Internal("workflow data not materialized".into())
}

impl WorkflowRun {
    pub(super) fn data(&self) -> Result<&WorkflowData, ChasmError> {
        self.data.value().ok_or_else(no_data)
    }

    /// The data, for a change. The caller can change the state in it as well, so the decoded one
    /// goes. Nobody can decode it again before the change is done, because the caller has the run
    /// to himself until then.
    pub(super) fn data_mut(&mut self) -> Result<&mut WorkflowData, ChasmError> {
        self.state.take();
        self.data.value_mut().ok_or_else(no_data)
    }

    /// The kernel state; `None` before the start transition.
    ///
    /// The first call after a change decodes it. That takes the longer the more the run waits for,
    /// and one change asks for it several times.
    pub fn state(&self) -> Result<Option<&WorkflowState>, ChasmError> {
        if let Some(state) = self.state.get() {
            return Ok(Some(state));
        }
        let data = self.data()?;
        if data.state.is_empty() {
            return Ok(None);
        }
        let state = decode_workflow_state(self.run_key()?, &data.state)
            .map_err(internal("decode workflow state"))?;
        Ok(Some(self.state.get_or_init(|| Box::new(state))))
    }

    /// [`Self::state`] for a caller that keeps it, or makes the next state of it. That saves a
    /// copy, but whoever asks after that has to decode it again.
    pub(crate) fn take_state(&mut self) -> Result<Option<WorkflowState>, ChasmError> {
        self.state()?;
        Ok(self.state.take().map(|state| *state))
    }

    /// Store `state` as the kernel state.
    pub(super) fn set_state(&mut self, state: &WorkflowState) -> Result<(), ChasmError> {
        self.data_mut()?.state =
            encode_workflow_state(state).map_err(internal("encode workflow state"))?;
        Ok(())
    }
}

impl EngineComponent for WorkflowRun {
    fn from_data(data: WorkflowData) -> Self {
        Self {
            data: Field::with_value(data),
            state: OnceLock::new(),
            meta: ContextMetadata::default(),
        }
    }

    fn into_data(self) -> WorkflowData {
        self.data.into_value().unwrap_or_default()
    }
}

impl RootComponent for WorkflowRun {
    // A run is terminated through the kernel's `Terminate` command, which writes
    // v1.32.0's history for it. The engine's generic hook carries only a reason,
    // with no identity, details or request, so it could not write that history,
    // and nothing on the fast path calls it.
    fn terminate(
        &mut self,
        _ctx: &mut dyn MutableContext,
        _reason: &TerminateReason,
    ) -> Result<(), ChasmError> {
        Err(ChasmError::Unsupported(
            "a fast-path run is terminated through its kernel command, not the engine's \
             terminate"
                .into(),
        ))
    }

    fn context_metadata(&self) -> &ContextMetadata {
        &self.meta
    }
}
