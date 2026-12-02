//! CHASM fences are observed outside both the execution and pointer locks.
//!
//! The backend's internal legacy fallback and multi-row transactions remain one
//! operation. No receipt is obtained by a second, potentially stale store read.
//! Outside the two fenced node writes, DSQL propagates SQLx errors unchanged:
//! dsql/chasm_node.rs:308,738,775,832,839–890,957,981. These reads therefore
//! accept only timeouts; backfill, markers and deletion accept all write faults.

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
use tokeira_chasm::{ChasmNode, ExecutionKey, LifecycleState};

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
    async fn backfill_current_executions(&self, archetype_id: u32, batch: usize) -> Result<usize> {
        let call = self.call(
            "ChasmNodeRepository",
            "backfill_current_executions",
            StoreAccess::Write(vec![WriteDomain::RunState]),
            vec![named("chasm-archetype", archetype_id)],
        )?;
        self.invoke(
            call,
            self.inner.backfill_current_executions(archetype_id, batch),
            |count| outcomes::changed(&(*count > 0)),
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
    async fn backfill_marker_set(&self, name: &str) -> Result<bool> {
        let call = self.call(
            "ChasmNodeRepository",
            "backfill_marker_set",
            StoreAccess::Read,
            vec![named("chasm-backfill-marker", name)],
        )?;
        self.invoke(
            call,
            self.inner.backfill_marker_set(name),
            outcomes::applied,
            faults::raw,
        )
        .await
    }
    async fn set_backfill_marker(&self, name: &str) -> Result<()> {
        let call = self.call(
            "ChasmNodeRepository",
            "set_backfill_marker",
            StoreAccess::Write(vec![WriteDomain::RunState]),
            vec![named("chasm-backfill-marker", name)],
        )?;
        self.invoke(
            call,
            self.inner.set_backfill_marker(name),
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
    async fn delete_execution(&self, key: &ExecutionKey) -> Result<()> {
        let call = self.call(
            "ChasmNodeRepository",
            "delete_execution",
            StoreAccess::Write(vec![WriteDomain::RunState]),
            execution_key(key),
        )?;
        self.invoke(
            call,
            self.inner.delete_execution(key),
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
