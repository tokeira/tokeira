//! What a change costs in decoded components, however many tasks the execution holds.

use std::sync::{Arc, atomic::AtomicI64};

use proptest::prelude::*;
use prost::Message;
use serde::{Deserialize, Serialize};
use tokeira_chasm::{
    ChasmError, ChasmNode, Context, EngineComponent, ExecutionKey, Lifecycle, MutableContext,
    PureTaskHandler, Registry, Task, TaskKind, TaskOutcome, TaskValidity, VisibilityContributor,
    task_type_id_for_fqn,
};
use tokeira_storage::InMemoryChasmNodeStore;

use super::{
    ChasmEngine, CollectingVisibilitySink, RebuildFailure, RebuildStats, TransitionContext,
    TypedEngine,
    test_support::{self as ts, Data, EffectHandler, PureHandler, Root, Work},
};

/// As many task types as one run of the fast path can have open at once.
const TYPES: usize = 11;

/// A timer whose type is one of [`TYPES`].
#[derive(Clone, PartialEq, Serialize, Deserialize, Message)]
struct Timer<const N: usize> {
    #[prost(int64, tag = "1")]
    deadline: i64,
}

impl<const N: usize> Task for Timer<N> {
    const KIND: TaskKind = TaskKind::Pure;
    const FQN: &'static str = [
        "t.0", "t.1", "t.2", "t.3", "t.4", "t.5", "t.6", "t.7", "t.8", "t.9", "t.10",
    ][N];
    fn fire_at(&self) -> Option<i64> {
        Some(self.deadline)
    }
    fn encode(&self) -> Result<Vec<u8>, ChasmError> {
        Ok(self.encode_to_vec())
    }
    fn decode(bytes: &[u8]) -> Result<Self, ChasmError> {
        <Self as Message>::decode(bytes).map_err(|e| ChasmError::Validation(e.to_string()))
    }
}

struct TimerHandler<const N: usize>;

impl<const N: usize> PureTaskHandler for TimerHandler<N> {
    type Component = Root;
    type Task = Timer<N>;
    fn validate(&self, _: &Root, _: &Timer<N>, _: &dyn Context) -> TaskValidity {
        TaskValidity::Valid
    }
    fn execute(
        &self,
        c: &mut Root,
        _: &Timer<N>,
        _: &mut dyn MutableContext,
    ) -> Result<(), ChasmError> {
        c.data.pure.push(N as u32);
        Ok(())
    }
}

fn registry() -> Arc<Registry> {
    fn all(builder: &mut tokeira_chasm::RegistryBuilder) -> Result<(), ChasmError> {
        const LIBRARY: &str = "runtime_test";
        builder
            .register_root::<Root>(LIBRARY)?
            .register_pure_task(LIBRARY, PureHandler)?
            .register_side_effect_task(LIBRARY, EffectHandler)?
            .register_pure_task(LIBRARY, TimerHandler::<0>)?
            .register_pure_task(LIBRARY, TimerHandler::<1>)?
            .register_pure_task(LIBRARY, TimerHandler::<2>)?
            .register_pure_task(LIBRARY, TimerHandler::<3>)?
            .register_pure_task(LIBRARY, TimerHandler::<4>)?
            .register_pure_task(LIBRARY, TimerHandler::<5>)?
            .register_pure_task(LIBRARY, TimerHandler::<6>)?
            .register_pure_task(LIBRARY, TimerHandler::<7>)?
            .register_pure_task(LIBRARY, TimerHandler::<8>)?
            .register_pure_task(LIBRARY, TimerHandler::<9>)?
            .register_pure_task(LIBRARY, TimerHandler::<10>)?;
        Ok(())
    }
    let mut builder = Registry::builder();
    all(&mut builder).unwrap();
    Arc::new(builder.build())
}

fn engine() -> (Arc<ChasmEngine>, Arc<CollectingVisibilitySink>) {
    let visibility = Arc::new(CollectingVisibilitySink::default());
    let repo = Arc::new(InMemoryChasmNodeStore::new());
    let engine = ChasmEngine::new(repo, registry(), ts::sink(), visibility.clone());
    (Arc::new(engine.with_clock(Arc::new(|| 1))), visibility)
}

async fn root(engine: &ChasmEngine, key: &ExecutionKey) -> ChasmNode {
    engine.root_node(key).await.unwrap().unwrap()
}

fn timer(token: u32, deadline: i64) -> Work<false> {
    Work {
        token,
        deadline,
        ..Default::default()
    }
}

/// How often a change decodes the component of an execution with `others` open timers of
/// `types` types: an update, a pass with one more timer that is due, an outcome, a rebuild,
/// and a pass in which the others are due.
async fn decodes_beside(others: usize, types: usize) -> [usize; 5] {
    let (engine, _) = engine();
    let key = ts::key(0);
    let reference = ts::start(&engine, key.clone()).await;
    let typed = TypedEngine::<Root>::new(engine.clone());
    let payload = Timer::<0> { deadline: 100 }.encode_to_vec();
    let fqns: [_; TYPES] = std::array::from_fn(|n| format!("t.{n}"));
    typed
        .update(&reference, |_, ctx| {
            for index in 0..others {
                let id = task_type_id_for_fqn(&fqns[index % types]);
                ctx.add_task(TaskKind::Pure, id, payload.clone(), Some(100))?;
            }
            Ok(())
        })
        .await
        .unwrap();

    let before = ts::decodes();
    typed
        .update(&reference, |root, _| {
            root.data.outcomes.push(9);
            Ok(())
        })
        .await
        .unwrap();
    let update = ts::decodes() - before;

    ts::stage(&engine, &reference, &[timer(7, 1)]).await;
    let before = ts::decodes();
    engine.execute_due_pure_tasks(&key, 1).await.unwrap();
    let due = ts::decodes() - before;
    assert_eq!(ts::data(&engine, &key).await.pure, [7]);

    let node = root(&engine, &key).await;
    let mut stats = RebuildStats::default();
    let before = ts::decodes();
    engine
        .rebuild_execution(&key, &node, 1, &*ts::sink(), &mut stats)
        .await;
    let rebuild = ts::decodes() - before;
    assert_eq!((stats.unserviceable, stats.timers_armed), (0, 1));

    ts::stage(&engine, &reference, &[Work::<true>::default()]).await;
    let node = root(&engine, &key).await;
    let effect = &node.metadata.outbox.side_effect_tasks[0];
    let before = ts::decodes();
    engine
        .apply_side_effect_outcome(
            &key,
            effect.task_type_id,
            effect.id,
            TaskOutcome::Terminated,
        )
        .await
        .unwrap();
    let outcome = ts::decodes() - before;

    let before = ts::decodes();
    engine.execute_due_pure_tasks(&key, 100).await.unwrap();
    let together = ts::decodes() - before;
    let ran = (0..others).map(|index| (index % types) as u32);
    let expected: Vec<_> = [7].into_iter().chain(ran).collect();
    assert_eq!(ts::data(&engine, &key).await.pure, expected);
    assert!(root(&engine, &key).await.metadata.outbox.is_empty());

    [update, due, outcome, rebuild, together]
}

#[tokio::test]
async fn decoded_components_of_a_change() {
    for (others, types) in [(1, 1), (10, 1), (100, 1), (TYPES, TYPES), (100, TYPES)] {
        // Every open task is judged by a component of its own. A task that runs needs
        // another one for that, and the lifecycle and the visibility one each.
        let expected = [1 + others, 4 + others, 3 + others, others, 2 * others + 2];
        let counted = decodes_beside(others, types).await;
        assert_eq!(counted, expected, "{others} others of {types} types");
    }
}

#[tokio::test]
async fn a_due_task_sees_what_the_one_before_it_left() {
    let engine = ts::engine(
        Arc::new(InMemoryChasmNodeStore::new()),
        Arc::new(AtomicI64::new(1)),
        ts::sink(),
    );
    let key = ts::key(0);
    let reference = ts::start(&engine, key.clone()).await;
    ts::stage(&engine, &reference, &[Work::<true>::default()]).await;
    let closes = Work::<false> {
        close: true,
        ..timer(2, 2)
    };
    ts::stage(&engine, &reference, &[timer(3, 3), closes, timer(1, 1)]).await;
    engine.execute_due_pure_tasks(&key, 3).await.unwrap();
    // The third is judged after the second has closed the root, and so is what isn't due.
    let data = ts::data(&engine, &key).await;
    assert_eq!((data.pure, data.closed), (vec![1, 2], true));
    assert!(root(&engine, &key).await.metadata.outbox.is_empty());
}

#[tokio::test]
async fn a_pass_in_which_no_task_counts_keeps_the_data_to_the_byte() {
    let repo = Arc::new(InMemoryChasmNodeStore::new());
    let engine = ts::engine(repo.clone(), Arc::new(AtomicI64::new(1)), ts::sink());
    let key = ts::key(0);
    let reference = ts::start(&engine, key.clone()).await;
    let gone = Work::<false> {
        drop_at: 50,
        ..timer(1, 40)
    };
    ts::stage(&engine, &reference, &[gone]).await;

    // A field that this version of the component doesn't know.
    let mut node = root(&engine, &key).await;
    let data = [node.data.unwrap(), vec![0xf8, 0x01, 0x05]].concat();
    node.data = Some(data.clone());
    let version = node.metadata.versioned_transition;
    let write = tokeira_storage::NodeWrite {
        encoded_path: super::ROOT_PATH.to_vec(),
        node,
        expected: tokeira_storage::ExpectedVersion::Vt(version),
    };
    tokeira_storage::ChasmNodeRepository::persist_dirty(&*repo, &key, vec![write])
        .await
        .unwrap();

    engine.execute_due_pure_tasks(&key, 60).await.unwrap();
    let node = root(&engine, &key).await;
    assert!(node.metadata.outbox.is_empty());
    assert_eq!(node.data, Some(data));
}

#[tokio::test]
async fn an_unknown_task_and_data_that_cannot_be_read_are_told_apart() {
    let (engine, _) = engine();
    let key = ts::key(0);
    let reference = ts::start(&engine, key.clone()).await;
    ts::stage(&engine, &reference, &[timer(1, 10)]).await;
    ts::stage(&engine, &reference, &[Work::<true>::default()]).await;
    let node = root(&engine, &key).await;
    let known = node.metadata.outbox.pure_tasks[0].task_type_id;
    let unreadable = RebuildFailure::UndecodablePayload {
        task_type_id: known,
    };
    let unknown = RebuildFailure::UnknownTaskType { task_type_id: 42 };
    // The type is looked up first, so neither kind of data hides that it is unknown.
    for (task_type_id, data, cause) in [
        (known, vec![0xff], unreadable),
        (42, node.data.clone().unwrap(), unknown),
        (42, vec![0xff], unknown),
    ] {
        let mut node = node.clone();
        node.data = Some(data);
        node.metadata.outbox.pure_tasks[0].task_type_id = task_type_id;
        let mut stats = RebuildStats::default();
        let before = ts::decodes();
        engine
            .rebuild_execution(&key, &node, 1, &*ts::sink(), &mut stats)
            .await;
        assert_eq!(ts::decodes(), before);
        let archetype = node.metadata.component_type_id;
        assert_eq!(stats.first_unserviceable, Some((archetype, cause)));
        assert_eq!((stats.unserviceable, stats.effects_dispatched), (1, 0));
    }
}

// What a pass stores and lists of a root is what the data that it stores says.
proptest! {
    #![proptest_config(ProptestConfig::with_cases(128))]
    #[test]
    fn lifecycle_and_visibility_are_those_of_the_stored_data(
        tasks in prop::collection::vec((1i64..5, 0i64..5, 0u32..10), 1..12),
        hidden in any::<bool>(),
        now in 1i64..5,
    ) {
        ts::runtime().block_on(async {
            let (engine, visibility) = engine();
            let key = ts::key(0);
            let reference = ts::start(&engine, key.clone()).await;
            TypedEngine::<Root>::new(engine.clone())
                .update(&reference, |root, _| {
                    root.data.hidden = hidden;
                    Ok(())
                })
                .await
                .unwrap();
            let tasks: Vec<_> = tasks.iter().zip(0..).map(|(&(deadline, drop_at, close), token)| Work::<false> {
                // One that is dropped at once would never be there.
                drop_at: if drop_at == 1 { 0 } else { drop_at },
                close: close == 0,
                ..timer(token, deadline)
            }).collect();
            ts::stage(&engine, &reference, &tasks).await;
            visibility.recorded.lock().unwrap().clear();

            engine.execute_due_pure_tasks(&key, now).await.unwrap();
            let mut due: Vec<_> = tasks.iter().filter(|task| task.deadline <= now).collect();
            due.sort_by_key(|task| task.deadline);
            let (mut ran, mut closed) = (Vec::new(), false);
            for task in &due {
                if !closed && ts::valid(task.drop_at, now) {
                    ran.push(task.token);
                    closed = task.close;
                }
            }

            let node = root(&engine, &key).await;
            let stored = Data::decode(node.data.as_deref().unwrap()).unwrap();
            prop_assert_eq!((&stored.pure, stored.closed), (&ran, closed));
            let stored = Root::from_data(stored);
            let ctx = TransitionContext::new(key.clone(), node.metadata.versioned_transition, now);
            prop_assert_eq!(node.metadata.lifecycle_state, Some(stored.lifecycle_state(&ctx)));
            let listed = std::mem::take(&mut *visibility.recorded.lock().unwrap());
            let listed: Vec<_> = listed.into_iter().map(|(_, snapshot)| snapshot).collect();
            let expected: Vec<_> = stored.visibility_snapshot().into_iter().filter(|_| !due.is_empty()).collect();
            prop_assert_eq!(listed, expected);
            Ok(())
        })?;
    }
}
