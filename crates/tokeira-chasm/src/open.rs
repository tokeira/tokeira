//! A component as the tasks of one change see it.
//!
//! A change asks each open task whether it still counts, and there can be hundreds. So a
//! component isn't decoded for each of them, but once for each task *type*, and only once
//! a task of that type is there. A pass over due tasks and the close that follows it each
//! have their own. v1.32.0 has one value for all types
//! (`prepareComponentValue`, `chasm/tree.go @ v1.32.0`). It finds the handler's type by
//! reflection, which this crate does without: a handler is registered by itself, and only
//! its own registration knows which Rust type its component has.
//!
//! **Tasks share a component only while none of them changes it.** After a task has run,
//! the next one gets a component that is made from the bytes that this one has left. A
//! component can have more than its data, such as a set that is built from it, and a task
//! needn't keep that up to date. The bytes can also say something else than the value did:
//! a double of `-0.0` comes back as `0.0`.

use std::{borrow::Cow, collections::BTreeMap, sync::Arc};

use prost::Message;

use crate::{
    ChasmError, Context, EngineComponent, MutableContext, PureTaskHandler, Registry, ScheduledTask,
    SideEffectTaskHandler, Task, TaskKind, TaskOutcome, TaskValidity,
};

pub(crate) fn decode_component<C: EngineComponent>(bytes: &[u8]) -> Result<C, ChasmError> {
    C::Data::decode(bytes)
        .map(C::from_data)
        .map_err(|e| ChasmError::Validation(format!("decode component {}: {e}", C::FQN)))
}

/// A decoded component together with the handler of one task type.
pub(crate) trait Opened {
    fn validate(&self, task: &[u8], ctx: &dyn Context) -> Result<TaskValidity, ChasmError>;
    /// Carry out a pure task, or apply the `outcome` of a side effect. Gives the new data.
    ///
    /// The decoded task has to be gone before the data is taken from the component. The
    /// handler can have moved a shared buffer from one to the other.
    fn run(
        self: Box<Self>,
        task: &[u8],
        outcome: Option<&TaskOutcome>,
        ctx: &mut dyn MutableContext,
    ) -> Result<Vec<u8>, ChasmError>;
}

struct OpenedPure<H: PureTaskHandler> {
    handler: Arc<H>,
    component: H::Component,
}

impl<H: PureTaskHandler> Opened for OpenedPure<H> {
    fn validate(&self, task: &[u8], ctx: &dyn Context) -> Result<TaskValidity, ChasmError> {
        let task = H::Task::decode(task)?;
        Ok(self.handler.validate(&self.component, &task, ctx))
    }

    fn run(
        mut self: Box<Self>,
        task: &[u8],
        _: Option<&TaskOutcome>,
        ctx: &mut dyn MutableContext,
    ) -> Result<Vec<u8>, ChasmError> {
        self.handler
            .execute(&mut self.component, &H::Task::decode(task)?, ctx)?;
        Ok(self.component.into_data().encode_to_vec())
    }
}

struct OpenedSideEffect<H: SideEffectTaskHandler> {
    handler: Arc<H>,
    component: H::Component,
}

impl<H: SideEffectTaskHandler> Opened for OpenedSideEffect<H> {
    fn validate(&self, task: &[u8], ctx: &dyn Context) -> Result<TaskValidity, ChasmError> {
        let task = H::Task::decode(task)?;
        Ok(self.handler.validate(&self.component, &task, ctx))
    }

    fn run(
        mut self: Box<Self>,
        task: &[u8],
        outcome: Option<&TaskOutcome>,
        ctx: &mut dyn MutableContext,
    ) -> Result<Vec<u8>, ChasmError> {
        let outcome = outcome
            .ok_or_else(|| ChasmError::Internal("a side effect ran without an outcome".into()))?;
        self.handler
            .on_outcome(&mut self.component, &H::Task::decode(task)?, outcome, ctx)?;
        Ok(self.component.into_data().encode_to_vec())
    }
}

type OpenFn = dyn Fn(&[u8]) -> Result<Box<dyn Opened>, ChasmError> + Send + Sync;

/// A handler without its Rust types. It is given bytes, and both types are its own.
pub(crate) struct ErasedTaskHandler {
    pub kind: TaskKind,
    open: Box<OpenFn>,
}

impl std::fmt::Debug for ErasedTaskHandler {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.kind.fmt(f)
    }
}

pub(crate) fn erase_pure<H: PureTaskHandler>(handler: H) -> ErasedTaskHandler {
    let handler = Arc::new(handler);
    ErasedTaskHandler {
        kind: TaskKind::Pure,
        open: Box::new(move |data| {
            Ok(Box::new(OpenedPure {
                handler: handler.clone(),
                component: decode_component(data)?,
            }))
        }),
    }
}

pub(crate) fn erase_side_effect<H: SideEffectTaskHandler>(handler: H) -> ErasedTaskHandler {
    let handler = Arc::new(handler);
    ErasedTaskHandler {
        kind: TaskKind::SideEffect,
        open: Box::new(move |data| {
            Ok(Box::new(OpenedSideEffect {
                handler: handler.clone(),
                component: decode_component(data)?,
            }))
        }),
    }
}

/// A component during one change ([`Registry::open`]).
///
/// Its tasks are judged and carried out one after the other, and each sees what those
/// before it have left. The type of a task is looked up before anything is decoded, and
/// without a task nothing is.
///
/// Tasks of one type that are only judged share a decoded component. What a task does is
/// in the data when it has run, and the next task gets a component that is made from that.
pub struct OpenComponent<'a> {
    registry: &'a Registry,
    component_type_id: u32,
    data: Cow<'a, [u8]>,
    /// By task type. Each has been made from `data`, and no task has changed it.
    opened: BTreeMap<u32, Box<dyn Opened>>,
}

impl std::fmt::Debug for OpenComponent<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OpenComponent")
            .field("component_type_id", &self.component_type_id)
            .finish_non_exhaustive()
    }
}

impl<'a> OpenComponent<'a> {
    pub(crate) fn new(registry: &'a Registry, component_type_id: u32, data: &'a [u8]) -> Self {
        Self {
            registry,
            component_type_id,
            data: Cow::Borrowed(data),
            opened: BTreeMap::new(),
        }
    }

    /// Whether `task` still counts.
    ///
    /// # Errors
    ///
    /// [`ChasmError::UnknownTaskType`] if the component has no handler for a task of this
    /// type and kind. Data and payloads that can't be decoded give what their codecs do.
    pub fn validate_task(
        &mut self,
        task: &ScheduledTask,
        ctx: &dyn Context,
    ) -> Result<TaskValidity, ChasmError> {
        let opened = self.take(task)?;
        let validity = opened.validate(&task.payload, ctx);
        self.opened.insert(task.task_type_id, opened);
        validity
    }

    /// Carry out a pure task. The caller has asked first whether it counts.
    ///
    /// # Errors
    ///
    /// As for [`validate_task`](Self::validate_task), and what the handler refuses. The
    /// data is then as the tasks before it have left it, but `ctx` can have something of
    /// this one.
    pub fn execute_pure(
        &mut self,
        task: &ScheduledTask,
        ctx: &mut dyn MutableContext,
    ) -> Result<(), ChasmError> {
        self.run(TaskKind::Pure, task, None, ctx)
    }

    pub(crate) fn apply_outcome(
        &mut self,
        task: &ScheduledTask,
        outcome: &TaskOutcome,
        ctx: &mut dyn MutableContext,
    ) -> Result<(), ChasmError> {
        self.run(TaskKind::SideEffect, task, Some(outcome), ctx)
    }

    /// The data as the tasks have left it. It is borrowed if none was carried out, and then
    /// it is what it was, to the byte.
    pub fn into_data(self) -> Cow<'a, [u8]> {
        self.data
    }

    fn run(
        &mut self,
        kind: TaskKind,
        task: &ScheduledTask,
        outcome: Option<&TaskOutcome>,
        ctx: &mut dyn MutableContext,
    ) -> Result<(), ChasmError> {
        if task.kind != kind {
            return Err(ChasmError::UnknownTaskType {
                component_type_id: self.component_type_id,
                task_type_id: task.task_type_id,
            });
        }
        let opened = self.take(task)?;
        self.data = Cow::Owned(opened.run(&task.payload, outcome, ctx)?);
        // The others have been made from the data as it was before this task.
        self.opened.clear();
        Ok(())
    }

    /// Take out the component that is open for tasks like `task`, or decode it for them.
    fn take(&mut self, task: &ScheduledTask) -> Result<Box<dyn Opened>, ChasmError> {
        let entry = self.registry.checked_task(self.component_type_id, task)?;
        match self.opened.remove(&task.task_type_id) {
            Some(opened) => Ok(opened),
            None => (entry.erased.open)(&self.data),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use proptest::prelude::*;
    use serde::{Deserialize, Serialize};

    use super::*;
    use crate::{
        Component, TaskId, VersionedTransition, task_type_id_for_fqn,
        test_support::{Data, Root, TestContext, decodes},
    };

    const TYPES: usize = 11;
    const FQNS: [&str; TYPES] = [
        "step.0", "step.1", "step.2", "step.3", "step.4", "step.5", "step.6", "step.7", "step.8",
        "step.9", "step.10",
    ];

    /// A task of one of [`TYPES`] types. It counts while the root's value is below `limit`.
    #[derive(Clone, PartialEq, Serialize, Deserialize, Message)]
    struct Step<const N: usize> {
        #[prost(int64, tag = "1")]
        limit: i64,
        #[prost(bool, tag = "2")]
        fails: bool,
    }

    impl<const N: usize> Task for Step<N> {
        const KIND: TaskKind = TaskKind::Pure;
        const FQN: &'static str = FQNS[N];
        fn fire_at(&self) -> Option<i64> {
            None
        }
        fn encode(&self) -> Result<Vec<u8>, ChasmError> {
            Ok(self.encode_to_vec())
        }
        fn decode(bytes: &[u8]) -> Result<Self, ChasmError> {
            <Self as Message>::decode(bytes).map_err(|e| ChasmError::Validation(e.to_string()))
        }
    }

    /// What a task of the type `n` makes of `value`. The order of two of them matters.
    fn stepped(value: i64, n: usize) -> i64 {
        value * 2 % 1_000 + n as i64
    }

    struct StepHandler<const N: usize>;

    impl<const N: usize> PureTaskHandler for StepHandler<N> {
        type Component = Root;
        type Task = Step<N>;
        fn validate(&self, c: &Root, t: &Step<N>, _: &dyn Context) -> TaskValidity {
            if c.data.value < t.limit {
                TaskValidity::Valid
            } else {
                TaskValidity::Drop
            }
        }
        fn execute(
            &self,
            c: &mut Root,
            t: &Step<N>,
            _: &mut dyn MutableContext,
        ) -> Result<(), ChasmError> {
            c.data.value = stepped(c.data.value, N);
            if t.fails {
                return Err(ChasmError::Validation("refused".into()));
            }
            Ok(())
        }
    }

    fn registry() -> (Registry, u32) {
        fn all(builder: &mut crate::RegistryBuilder) -> Result<(), ChasmError> {
            builder
                .register::<Root>("test")?
                .register_pure_task("test", StepHandler::<0>)?
                .register_pure_task("test", StepHandler::<1>)?
                .register_pure_task("test", StepHandler::<2>)?
                .register_pure_task("test", StepHandler::<3>)?
                .register_pure_task("test", StepHandler::<4>)?
                .register_pure_task("test", StepHandler::<5>)?
                .register_pure_task("test", StepHandler::<6>)?
                .register_pure_task("test", StepHandler::<7>)?
                .register_pure_task("test", StepHandler::<8>)?
                .register_pure_task("test", StepHandler::<9>)?
                .register_pure_task("test", StepHandler::<10>)?;
            Ok(())
        }
        let mut builder = Registry::builder();
        all(&mut builder).unwrap();
        let registry = builder.build();
        let component = registry.archetype_id(Root::<0>::FQN).unwrap();
        (registry, component)
    }

    fn step(n: usize, limit: i64, fails: bool) -> ScheduledTask {
        ScheduledTask {
            kind: TaskKind::Pure,
            task_type_id: task_type_id_for_fqn(FQNS[n]),
            payload: Step::<0> { limit, fails }.encode_to_vec(),
            fire_at_unix_nanos: None,
            id: TaskId::new(VersionedTransition::new(1, 1), 0),
        }
    }

    #[test]
    fn a_type_is_looked_up_before_anything_is_decoded() {
        let (registry, component) = registry();
        let mut ctx = TestContext::default();
        let known = step(0, 9, false);
        let mut unknown = known.clone();
        unknown.task_type_id = 42;
        let mut other_kind = known.clone();
        other_kind.kind = TaskKind::SideEffect;
        let before = decodes();
        for data in [&[][..], &[0xff]] {
            for task in [&unknown, &other_kind] {
                let mut open = registry.open(component, data);
                for error in [
                    open.validate_task(task, &ctx).unwrap_err(),
                    open.execute_pure(task, &mut ctx).unwrap_err(),
                ] {
                    let id = task.task_type_id;
                    assert!(
                        matches!(error, ChasmError::UnknownTaskType { component_type_id, task_type_id }
                        if component_type_id == component && task_type_id == id)
                    );
                }
                assert!(matches!(open.into_data(), Cow::Borrowed(same) if same == data));
            }
        }
        assert_eq!(decodes(), before);
        let mut open = registry.open(component, &[0xff]);
        assert!(matches!(
            open.validate_task(&known, &ctx),
            Err(ChasmError::Validation(_))
        ));
    }

    // Tasks of one change end as if the data were decoded and encoded for each of them.
    proptest! {
        #![proptest_config(ProptestConfig::with_cases(256))]
        #[test]
        fn a_shared_component_gives_what_a_new_one_for_each_task_gives(
            value in 0i64..20,
            tasks in prop::collection::vec((0..TYPES, 0i64..1_000, any::<bool>(), 0u32..20), 0..30),
        ) {
            let (registry, component) = registry();
            let data = Data { value }.encode_to_vec();
            let mut ctx = TestContext::default();
            let mut open = registry.open(component, &data);
            let (mut expected, mut ran) = (value, false);
            // The types that share a component now, and how many there were in all.
            let (mut types, mut shared) = (BTreeSet::new(), 0);
            let before = decodes();
            for &(n, limit, runs, fails) in &tasks {
                let task = step(n, limit, fails == 0);
                let valid = expected < limit;
                shared += usize::from(types.insert(n));
                prop_assert_eq!(open.validate_task(&task, &ctx).unwrap() == TaskValidity::Valid, valid);
                if valid && runs {
                    let result = open.execute_pure(&task, &mut ctx);
                    prop_assert_eq!(result.is_err(), fails == 0);
                    if result.is_err() {
                        break;
                    }
                    expected = stepped(expected, n);
                    ran = true;
                    types.clear();
                }
            }
            prop_assert_eq!(decodes() - before, shared);
            let left = open.into_data();
            prop_assert_eq!(matches!(left, Cow::Owned(_)), ran);
            prop_assert_eq!(Data::decode(&*left).unwrap().value, expected);
        }
    }
}
