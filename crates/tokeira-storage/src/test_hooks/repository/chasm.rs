//! CHASM fences are observed outside both the execution and pointer locks.
//!
//! A multi-row transaction remains one operation. Only fenced writes
//! and deletes translate serialization conflicts into node conflicts.

use super::{
    super::{StoreAccess, StoreOutcome, WriteDomain},
    HookedRepository, faults, outcomes,
    resources::named,
};
use crate::{
    ChasmNodeRepository, CurrentExecution, CurrentExecutionCursor, CurrentRun, NodePersistOutcome,
    NodeWrite,
};
use anyhow::Result;
use async_trait::async_trait;
use std::sync::Arc;
use tokeira_chasm::{ChasmNode, ExecutionKey, LifecycleState, VersionedTransition};

#[async_trait]
impl<R: ChasmNodeRepository + ?Sized> ChasmNodeRepository for HookedRepository<Arc<R>> {
    async fn persist_dirty(
        &self,
        key: &ExecutionKey,
        batch: Vec<NodeWrite>,
    ) -> Result<NodePersistOutcome> {
        let call = self.call(
            "ChasmNodeRepository",
            "persist_dirty",
            StoreAccess::Write(vec![WriteDomain::RunState]),
            execution_key(key),
        )?;
        self.invoke(
            call,
            self.inner.persist_dirty(key, batch),
            node_outcome,
            faults::node,
        )
        .await
    }
    async fn persist_new_execution(
        &self,
        key: &ExecutionKey,
        archetype_id: u32,
        batch: Vec<NodeWrite>,
        current: CurrentRun,
        expected_current: Option<CurrentRun>,
    ) -> Result<NodePersistOutcome> {
        let call = self.call(
            "ChasmNodeRepository",
            "persist_new_execution",
            StoreAccess::Write(vec![WriteDomain::RunState]),
            {
                let mut resources = execution_key(key);
                resources.push(current_key(
                    &key.namespace_id,
                    archetype_id,
                    &key.business_id,
                ));
                resources
            },
        )?;
        self.invoke(
            call,
            self.inner
                .persist_new_execution(key, archetype_id, batch, current, expected_current),
            node_outcome,
            faults::node,
        )
        .await
    }
    async fn persist_continuation(
        &self,
        key: &ExecutionKey,
        archetype_id: u32,
        close: Vec<NodeWrite>,
        batch: Vec<NodeWrite>,
        current: CurrentRun,
        closing: CurrentRun,
    ) -> Result<NodePersistOutcome> {
        let closed = ExecutionKey::new(&key.namespace_id, &key.business_id, &closing.run_id);
        let mut resources = execution_key(key);
        resources.extend(execution_key(&closed));
        resources.push(current_key(
            &key.namespace_id,
            archetype_id,
            &key.business_id,
        ));
        let call = self.call(
            "ChasmNodeRepository",
            "persist_continuation",
            StoreAccess::Write(vec![WriteDomain::RunState]),
            resources,
        )?;
        self.invoke(
            call,
            self.inner
                .persist_continuation(key, archetype_id, close, batch, current, closing),
            node_outcome,
            faults::node,
        )
        .await
    }
    async fn current_run(
        &self,
        namespace_id: &str,
        archetype_id: u32,
        business_id: &str,
    ) -> Result<Option<CurrentRun>> {
        let call = self.call(
            "ChasmNodeRepository",
            "current_run",
            StoreAccess::Read,
            vec![current_key(namespace_id, archetype_id, business_id)],
        )?;
        self.invoke(
            call,
            self.inner
                .current_run(namespace_id, archetype_id, business_id),
            outcomes::applied,
            faults::raw,
        )
        .await
    }
    async fn scan_current_executions(
        &self,
        status: LifecycleState,
        after: Option<CurrentExecutionCursor>,
        limit: usize,
    ) -> Result<Vec<CurrentExecution>> {
        let call = self.call(
            "ChasmNodeRepository",
            "scan_current_executions",
            StoreAccess::Read,
            vec![named("repository", "chasm-current-executions")],
        )?;
        self.invoke(
            call,
            self.inner.scan_current_executions(status, after, limit),
            outcomes::applied,
            faults::raw,
        )
        .await
    }
    async fn distinct_archetypes(&self) -> Result<Vec<(u32, u64)>> {
        let call = self.call(
            "ChasmNodeRepository",
            "distinct_archetypes",
            StoreAccess::Read,
            vec![named("repository", "chasm-current-executions")],
        )?;
        self.invoke(
            call,
            self.inner.distinct_archetypes(),
            outcomes::applied,
            faults::raw,
        )
        .await
    }
    async fn load_execution(&self, key: &ExecutionKey) -> Result<Vec<(Vec<u8>, ChasmNode)>> {
        let call = self.call(
            "ChasmNodeRepository",
            "load_execution",
            StoreAccess::Read,
            execution_key(key),
        )?;
        self.invoke(
            call,
            self.inner.load_execution(key),
            outcomes::applied,
            faults::raw,
        )
        .await
    }
    async fn load_subtree(
        &self,
        key: &ExecutionKey,
        encoded_prefix: &[u8],
    ) -> Result<Vec<(Vec<u8>, ChasmNode)>> {
        let call = self.call(
            "ChasmNodeRepository",
            "load_subtree",
            StoreAccess::Read,
            execution_key(key),
        )?;
        self.invoke(
            call,
            self.inner.load_subtree(key, encoded_prefix),
            outcomes::applied,
            faults::raw,
        )
        .await
    }
    async fn delete_execution(
        &self,
        key: &ExecutionKey,
        root: Option<VersionedTransition>,
    ) -> Result<NodePersistOutcome> {
        let call = self.call(
            "ChasmNodeRepository",
            "delete_execution",
            StoreAccess::Write(vec![WriteDomain::RunState]),
            execution_key(key),
        )?;
        self.invoke(
            call,
            self.inner.delete_execution(key, root),
            node_outcome,
            faults::node,
        )
        .await
    }
    async fn forget_replaced_execution(&self, key: &ExecutionKey, archetype_id: u32) -> Result<()> {
        let call = self.call(
            "ChasmNodeRepository",
            "forget_replaced_execution",
            StoreAccess::Write(vec![WriteDomain::RunState]),
            execution_key(key),
        )?;
        self.invoke(
            call,
            self.inner.forget_replaced_execution(key, archetype_id),
            outcomes::applied,
            faults::raw,
        )
        .await
    }
    async fn scan_executions(&self) -> Result<Vec<(ExecutionKey, ChasmNode)>> {
        let call = self.call(
            "ChasmNodeRepository",
            "scan_executions",
            StoreAccess::Read,
            vec![named("repository", "chasm-executions")],
        )?;
        self.invoke(
            call,
            self.inner.scan_executions(),
            outcomes::applied,
            faults::raw,
        )
        .await
    }
    async fn namespace_executions(
        &self,
        namespace_id: &str,
        after: Option<&ExecutionKey>,
        limit: usize,
    ) -> Result<Vec<ExecutionKey>> {
        let call = self.call(
            "ChasmNodeRepository",
            "namespace_executions",
            StoreAccess::Read,
            vec![named("chasm-namespace", namespace_id)],
        )?;
        self.invoke(
            call,
            self.inner.namespace_executions(namespace_id, after, limit),
            outcomes::applied,
            faults::raw,
        )
        .await
    }
}

fn execution_key(key: &ExecutionKey) -> Vec<super::super::ResourceKey> {
    vec![named(
        "chasm-execution",
        format!("{}/{}/{}", key.namespace_id, key.business_id, key.run_id),
    )]
}
fn node_outcome(result: &NodePersistOutcome) -> super::super::StoreCompletion {
    outcomes::completion(match result {
        NodePersistOutcome::Applied => StoreOutcome::Applied,
        NodePersistOutcome::Conflict { .. } => StoreOutcome::Conflict,
    })
}

fn current_key(namespace: &str, archetype: u32, business: &str) -> super::super::ResourceKey {
    named(
        "chasm-current",
        format!("{:?}", (namespace, archetype, business)),
    )
}
