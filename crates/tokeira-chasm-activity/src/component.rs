//! The `ActivityExecution` root component and the `activity` library.
//!
//! Ground truth: `chasm/lib/activity/{activity.go,library.go} @ v1.32.0`. The
//! component registers under library `activity` with archetype FQN
//! `"activity.activity"` (Requirement 11.1), maps its status to a lifecycle
//! (Requirement 11.3), and contributes the `ActivityType` / `ExecutionStatus` /
//! `TaskQueue` search attributes (Requirement 10.4).
//!
//! Per the crate MVP note, the activity is modelled as a single `#[chasm(data)]`
//! field carrying the whole [`ActivityState`]; the derive macro therefore sees one
//! data field and one transient field, and the runtime engine materializes the
//! component from that one root node.

use prost::Message as _;
use tokeira_chasm::{
    ChasmError, Context, ContextMetadata, EngineComponent, Field, Library, Lifecycle,
    LifecycleState, MutableContext, RegistryBuilder, RootComponent, SearchAttributeProvider,
    SearchAttributes, TerminateReason, VisibilityContributor, VisibilitySnapshot,
};
use tokeira_chasm_derive::Component;

use crate::{
    state::{ActivityState, ActivityStatus, lifecycle_for_start, lifecycle_of},
    statemachine::{self, ActivityEvent},
    tasks::{
        CALLBACK_RETRY_TASK_ID, CallbackRetryHandler, DELIVER_CALLBACK_TASK_ID, DISPATCH_TASK_ID,
        DeliverCallbackHandler, DispatchHandler, HEARTBEAT_TASK_ID, HeartbeatHandler,
        SCHEDULE_TO_CLOSE_TASK_ID, SCHEDULE_TO_START_TASK_ID, START_TO_CLOSE_TASK_ID,
        ScheduleToCloseHandler, ScheduleToStartHandler, StartToCloseHandler,
    },
};

/// The standalone-activity root component (archetype `"activity.activity"`).
///
/// Its single persisted data field is the [`ActivityState`] proto. `meta` is
/// request-scoped context provenance and is explicitly transient (not persisted).
#[derive(Component)]
#[chasm(fqn = "activity.activity")]
#[derive(Debug)]
pub struct ActivityExecution {
    /// The activity's persisted state (status, attempt, stamp, timeouts, payloads).
    #[chasm(data)]
    state: Field<ActivityState>,
    /// Request-scoped context metadata; not persisted.
    #[chasm(transient)]
    meta: ContextMetadata,
}

impl ActivityExecution {
    /// Construct from an initial [`ActivityState`].
    pub fn new(state: ActivityState) -> Self {
        Self {
            state: Field::with_value(state),
            meta: ContextMetadata::default(),
        }
    }

    /// Borrow the in-memory activity state, if present.
    pub fn activity_state(&self) -> Option<&ActivityState> {
        self.state.value()
    }

    /// The current status, or `Unspecified` if the state is somehow absent.
    pub fn status(&self) -> ActivityStatus {
        self.activity_state()
            .map(ActivityState::status)
            .unwrap_or(ActivityStatus::Unspecified)
    }

    /// Append a validated start's links at most once. A retry of a committed
    /// attachment succeeds even after close or a reduction in the limit
    /// (chasm/lib/activity/activity.go:498-522 @ v1.32.0).
    /// Returns false when the caller can discard the transaction.
    pub fn attach_links(
        &mut self,
        request_id: &str,
        links: &[Vec<u8>],
        limit: i64,
    ) -> Result<bool, ChasmError> {
        let state = self.state.value_mut().ok_or_else(|| {
            ChasmError::Internal("activity state node not materialized".to_owned())
        })?;
        if links.is_empty()
            || state
                .request_links
                .iter()
                .any(|entry| entry.request_id == request_id)
        {
            return Ok(false);
        }
        if state.status().is_terminal() {
            return Err(ChasmError::FailedPrecondition(
                "cannot attach links to a closed activity".to_owned(),
            ));
        }
        let existing: usize = state
            .request_links
            .iter()
            .map(|entry| entry.links.len())
            .sum();
        if (existing + links.len()) as i64 > limit {
            return Err(ChasmError::FailedPrecondition(format!(
                "cannot attach more than {limit} links to an activity ({existing} links already attached)"
            )));
        }
        state.request_links.push(crate::state::RequestLinks {
            request_id: request_id.to_owned(),
            links: links.to_vec(),
        });
        Ok(true)
    }

    /// Apply an [`ActivityEvent`] to the activity, scheduling resulting tasks via
    /// `ctx`. Delegates to the stamp-fenced [`statemachine::apply`]
    /// (Requirement 11.4–11.7).
    pub fn apply(
        &mut self,
        event: ActivityEvent,
        ctx: &mut dyn MutableContext,
    ) -> Result<(), ChasmError> {
        let state = self.state.value_mut().ok_or_else(|| {
            ChasmError::Internal("activity state node not materialized".to_owned())
        })?;
        statemachine::apply(state, event, ctx)
    }
}

impl Lifecycle for ActivityExecution {
    fn lifecycle_state(&self, _ctx: &dyn Context) -> LifecycleState {
        // CHASM rebuild scans only Running roots, unlike upstream's persisted
        // callback queues. Keep terminal activities reachable until delivery
        // settles. An endpoint that never answers retains Running lifecycle under
        // the executor's 1-hour backoff cap; public activity status remains terminal,
        // and so does the lifecycle that a start with the same id goes by.
        self.activity_state()
            .map(lifecycle_of)
            .unwrap_or(LifecycleState::Running)
    }

    fn lifecycle_for_start(&self, _ctx: &dyn Context) -> LifecycleState {
        self.activity_state()
            .map(lifecycle_for_start)
            .unwrap_or(LifecycleState::Running)
    }
}

impl EngineComponent for ActivityExecution {
    fn from_data(data: ActivityState) -> Self {
        Self::new(data)
    }

    fn into_data(self) -> ActivityState {
        self.state.into_value().unwrap_or_default()
    }
}

impl RootComponent for ActivityExecution {
    fn terminate(
        &mut self,
        ctx: &mut dyn MutableContext,
        reason: &TerminateReason,
    ) -> Result<(), ChasmError> {
        self.apply(
            ActivityEvent::Terminated {
                reason: reason.reason.clone(),
                identity: reason.identity.clone().unwrap_or_default(),
                // The chasm root-component terminate hook (used by the engine's
                // generic terminate path) carries no request_id; the standalone
                // request_id-dedup path goes through the bridge's `terminate`.
                request_id: String::new(),
            },
            ctx,
        )
    }

    fn context_metadata(&self) -> &ContextMetadata {
        &self.meta
    }
}

impl SearchAttributeProvider for ActivityExecution {
    fn search_attributes(&self) -> SearchAttributes {
        let Some(state) = self.activity_state() else {
            return Vec::new();
        };
        vec![
            ("ActivityType".to_owned(), state.activity_type.clone()),
            (
                "ExecutionStatus".to_owned(),
                execution_status_name(state.status()).to_owned(),
            ),
            ("TaskQueue".to_owned(), state.task_queue.clone()),
        ]
    }
}

impl VisibilityContributor for ActivityExecution {
    fn visibility_snapshot(&self) -> Option<VisibilitySnapshot> {
        let state = self.activity_state()?;
        let status = state.status();
        Some(VisibilitySnapshot {
            // `ExecutionStatus`/`ActivityType`/`TaskQueue` (Requirement 10.4) are
            // contributed as system fields, not user search attributes: status is a
            // column (`status_keyword`), and the activity type / task queue are the
            // generic `execution_type`/`task_queue` columns the edge exposes under
            // those SA names (design "Record shape"). Caller-supplied custom search
            // attributes remain EAV rows and must be decoded into the projection
            // snapshot so List/Count can query them (`activity.go @ v1.32.0`).
            status_keyword: api_status_name(status).to_owned(),
            lifecycle_state: lifecycle_of(state),
            execution_type: (!state.activity_type.is_empty()).then(|| state.activity_type.clone()),
            task_queue: (!state.task_queue.is_empty()).then(|| state.task_queue.clone()),
            start_time_unix_nanos: (state.scheduled_time_nanos != 0)
                .then_some(state.scheduled_time_nanos),
            // List and repair must agree even after a retry moves the attempt time
            // (chasm/lib/activity/activity.go:2249-2255 @ v1.32.0).
            execution_time_unix_nanos: Some(state.first_dispatch_nanos()),
            // Sourced from persisted state (recorded on the terminal transition) so
            // the snapshot is fully recomputable from node state — the repair
            // scanner's precondition (Req 10.11).
            close_time_unix_nanos: (state.close_time_nanos != 0).then_some(state.close_time_nanos),
            search_attributes: decode_search_attributes(&state.search_attributes),
            memo: Default::default(),
        })
    }
}

/// Rebuild an activity's [`VisibilitySnapshot`] from its persisted root-node `data`
/// blob — the per-archetype decode the visibility repair scanner dispatches to
/// (Req 10.11). Returns `None` if the bytes do not decode or the activity contributes
/// no snapshot. Lives here (not in the runtime/bootstrap) so the prost decode stays
/// in the crate that owns `ActivityState`.
pub fn rebuild_visibility_snapshot(data: &[u8]) -> Option<VisibilitySnapshot> {
    let state = ActivityState::decode(data).ok()?;
    ActivityExecution::new(state).visibility_snapshot()
}

/// Decode the public Start request's search-attribute envelope into the shared
/// typed projection model. Invalid bytes cannot enter through the validated edge,
/// but repair remains total and treats corrupt legacy data as no attributes.
fn decode_search_attributes(bytes: &[u8]) -> tokeira_types::SearchAttributes {
    tokeira_proto::common::SearchAttributes::decode(bytes)
        .ok()
        .and_then(|attrs| {
            tokeira_proto::conversions::common::search_attributes_to_domain(&attrs).ok()
        })
        .unwrap_or_default()
}

/// The fine-grained internal activity-status name (legacy string SA hook).
fn execution_status_name(status: ActivityStatus) -> &'static str {
    match status {
        ActivityStatus::Unspecified => "Unspecified",
        ActivityStatus::Scheduled => "Scheduled",
        ActivityStatus::Started => "Started",
        ActivityStatus::CancelRequested => "CancelRequested",
        ActivityStatus::Completed => "Completed",
        ActivityStatus::Failed => "Failed",
        ActivityStatus::Canceled => "Canceled",
        ActivityStatus::Terminated => "Terminated",
        ActivityStatus::TimedOut => "TimedOut",
    }
}

/// The **collapsed API status** name stored in the shared index's `status_keyword`,
/// so list/count filtering by `ExecutionStatus` matches Temporal's semantics
/// (Requirement 10.5; `reference/DECISION-visibility-status-keyword.md`).
///
/// Ground-truth: `chasm/lib/activity/activity.go:2252 @ v1.32.0` stores
/// `InternalStatusToAPIStatus(status).String()`, where `InternalStatusToAPIStatus`
/// (`activity.go:1753 @ v1.32.0`) collapses `SCHEDULED`/`STARTED`/`CANCEL_REQUESTED`
/// → `RUNNING` and passes the terminal statuses through. Querying `ExecutionStatus =
/// Running` must therefore match a scheduled or started activity.
fn api_status_name(status: ActivityStatus) -> &'static str {
    match status {
        ActivityStatus::Scheduled | ActivityStatus::Started | ActivityStatus::CancelRequested => {
            "Running"
        }
        ActivityStatus::Completed => "Completed",
        ActivityStatus::Failed => "Failed",
        ActivityStatus::Canceled => "Canceled",
        ActivityStatus::Terminated => "Terminated",
        ActivityStatus::TimedOut => "TimedOut",
        ActivityStatus::Unspecified => "Unspecified",
    }
}

/// The `activity` library: registers [`ActivityExecution`] as archetype
/// `"activity.activity"` (Requirement 11.1).
#[derive(Debug)]
pub struct ActivityLibrary;

impl Library for ActivityLibrary {
    const NAME: &'static str = "activity";

    fn register(builder: &mut RegistryBuilder) -> Result<(), ChasmError> {
        builder
            .register_root::<ActivityExecution>(Self::NAME)?
            .register_reserved_side_effect_task(Self::NAME, DISPATCH_TASK_ID, DispatchHandler)?
            .register_reserved_pure_task(
                Self::NAME,
                SCHEDULE_TO_START_TASK_ID,
                ScheduleToStartHandler,
            )?
            .register_reserved_pure_task(
                Self::NAME,
                SCHEDULE_TO_CLOSE_TASK_ID,
                ScheduleToCloseHandler,
            )?
            .register_reserved_pure_task(Self::NAME, START_TO_CLOSE_TASK_ID, StartToCloseHandler)?
            .register_reserved_pure_task(Self::NAME, HEARTBEAT_TASK_ID, HeartbeatHandler)?
            .register_reserved_side_effect_task(
                Self::NAME,
                DELIVER_CALLBACK_TASK_ID,
                DeliverCallbackHandler,
            )?
            .register_reserved_pure_task(
                Self::NAME,
                CALLBACK_RETRY_TASK_ID,
                CallbackRetryHandler,
            )?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokeira_chasm::{Component as _, Registry};

    #[test]
    fn closed_execution_accepts_only_prior_link_requests() {
        let mut execution = ActivityExecution::new(ActivityState::default());
        let links = [vec![1], vec![1]];
        assert!(execution.attach_links("first", &links, 2).unwrap());
        assert!(execution.attach_links("second", &links, 2).is_err());
        let mut state = execution.activity_state().unwrap().clone();
        state.set_status(ActivityStatus::Completed);
        let mut closed = ActivityExecution::new(state.clone());
        assert!(!closed.attach_links("first", &links, 1).unwrap());
        assert!(
            matches!(closed.attach_links("second",&links,4), Err(ChasmError::FailedPrecondition(reason)) if reason == "cannot attach links to a closed activity")
        );
        assert_eq!(closed.activity_state(), Some(&state));
    }

    #[test]
    fn registers_under_activity_archetype() {
        let mut builder = Registry::builder();
        builder
            .register_library::<ActivityLibrary>()
            .expect("register");
        let registry = builder.build();
        assert!(registry.archetype_id("activity.activity").is_some());
        assert_eq!(
            registry
                .component_for_fqn("activity.activity")
                .map(|e| e.library),
            Some("activity")
        );
        assert_eq!(ActivityExecution::FQN, "activity.activity");
        let component_id = registry
            .archetype_id(ActivityExecution::FQN)
            .expect("activity");
        for (id, fqn, kind) in [
            (
                DELIVER_CALLBACK_TASK_ID,
                "activity.deliver_callback",
                tokeira_chasm::TaskKind::SideEffect,
            ),
            (
                CALLBACK_RETRY_TASK_ID,
                "activity.callback_retry",
                tokeira_chasm::TaskKind::Pure,
            ),
        ] {
            let entry = registry
                .task_for_id(component_id, id)
                .expect("callback task");
            assert_eq!(entry.fqn, fqn);
            assert_eq!(entry.kind, kind);
        }
    }

    #[test]
    fn lifecycle_tracks_status() {
        struct NoCtx;
        impl Context for NoCtx {
            fn execution_key(&self) -> &tokeira_chasm::ExecutionKey {
                unreachable!("lifecycle does not read the key")
            }
            fn execution_info(&self) -> tokeira_chasm::ExecutionInfo {
                tokeira_chasm::ExecutionInfo::default()
            }
            fn now_unix_nanos(&self) -> i64 {
                0
            }
        }
        let mut state = ActivityState::default();
        state.set_status(ActivityStatus::Completed);
        let component = ActivityExecution::new(state);
        assert_eq!(component.lifecycle_state(&NoCtx), LifecycleState::Completed);
    }

    #[test]
    fn search_attributes_present() {
        let mut state = ActivityState {
            activity_type: "PaymentActivity".to_owned(),
            task_queue: "payments".to_owned(),
            ..ActivityState::default()
        };
        state.set_status(ActivityStatus::Scheduled);
        let component = ActivityExecution::new(state);
        let sas = component.search_attributes();
        assert!(sas.contains(&("ActivityType".to_owned(), "PaymentActivity".to_owned())));
        assert!(sas.contains(&("TaskQueue".to_owned(), "payments".to_owned())));
        assert!(sas.contains(&("ExecutionStatus".to_owned(), "Scheduled".to_owned())));
    }

    #[test]
    fn visibility_snapshot_contributes_system_fields() {
        let mut state = ActivityState {
            activity_type: "PaymentActivity".to_owned(),
            task_queue: "payments".to_owned(),
            scheduled_time_nanos: 42,
            start_delay_nanos: Some(8),
            ..ActivityState::default()
        };
        state.set_status(ActivityStatus::Completed);
        let snap = ActivityExecution::new(state)
            .visibility_snapshot()
            .expect("a materialized activity contributes a snapshot");
        // Status/type/task-queue are system fields, not user search attributes.
        assert_eq!(snap.status_keyword, "Completed");
        assert_eq!(snap.lifecycle_state, LifecycleState::Completed);
        assert_eq!(snap.execution_type.as_deref(), Some("PaymentActivity"));
        assert_eq!(snap.task_queue.as_deref(), Some("payments"));
        assert_eq!(snap.start_time_unix_nanos, Some(42));
        assert_eq!(snap.execution_time_unix_nanos, Some(50));
        assert_eq!(snap.close_time_unix_nanos, None);
        assert!(snap.search_attributes.0.is_empty());
    }

    #[test]
    fn visibility_snapshot_carries_custom_search_attributes() {
        let attributes = tokeira_proto::common::SearchAttributes {
            indexed_fields: [(
                "ActivityCustomKeyword".to_owned(),
                tokeira_proto::conversions::common::search_attr_value_to_payload(
                    &tokeira_types::SearchAttrValue::Keyword("blue".to_owned()),
                ),
            )]
            .into_iter()
            .collect(),
        };
        let state = ActivityState {
            search_attributes: attributes.encode_to_vec(),
            ..ActivityState::default()
        };

        let snapshot = ActivityExecution::new(state)
            .visibility_snapshot()
            .expect("snapshot");
        assert_eq!(
            snapshot.search_attributes.0.get("ActivityCustomKeyword"),
            Some(&tokeira_types::SearchAttrValue::Keyword("blue".to_owned()))
        );
    }

    #[test]
    fn visibility_status_keyword_collapses_to_api_status() {
        // The index stores the collapsed API status so `ExecutionStatus = Running`
        // matches scheduled/started/cancel-requested activities (v1.32.0
        // InternalStatusToAPIStatus; reference/DECISION-visibility-status-keyword.md).
        for (internal, expected) in [
            (ActivityStatus::Scheduled, "Running"),
            (ActivityStatus::Started, "Running"),
            (ActivityStatus::CancelRequested, "Running"),
            (ActivityStatus::Completed, "Completed"),
            (ActivityStatus::Failed, "Failed"),
            (ActivityStatus::Canceled, "Canceled"),
            (ActivityStatus::Terminated, "Terminated"),
            (ActivityStatus::TimedOut, "TimedOut"),
        ] {
            let mut state = ActivityState {
                activity_type: "T".to_owned(),
                task_queue: "q".to_owned(),
                scheduled_time_nanos: 1,
                ..ActivityState::default()
            };
            state.set_status(internal);
            let snap = ActivityExecution::new(state)
                .visibility_snapshot()
                .expect("materialized activity contributes a snapshot");
            assert_eq!(snap.status_keyword, expected, "status {internal:?}");
        }
    }
}
