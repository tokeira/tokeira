//! The pass and the repair over a store in memory whose calls take effect one at a time,
//! so that a test can let another writer in, lose a reply or stop the pass between any
//! two of them. The DSQL statements behind the calls are tested against a cluster.

use std::{
    collections::VecDeque,
    sync::{Arc, Mutex, MutexGuard},
};

use proptest::prelude::*;
use tokeira_types::{ArchetypeId, ExecutionStatus, RunId, TransitionSeq, VisibilityLifecycleState};
use tracing::{Event, Level, Metadata, Subscriber, field::Field, span};

use super::{
    super::{
        attributes::ImageAttributes,
        deterministic_attr_id,
        tests::test_projection_context,
        unresolved::{VisibilityRepairAction, repair, status},
    },
    *,
};
use crate::{SearchAttrType, types::text_search_tokens};

#[path = "dsql_visibility_pass_supervisor_tests.rs"]
mod supervisor;

const WORKFLOW: u32 = 0;
const ACTIVITY: u32 = 21;
/// A component of an embedding host, whose codec this process lacks.
const EXTENSION: u32 = 99;

/// The namespace with a registered Text attribute, `Notes`.
const WITH_TEXT: Uuid = Uuid::from_u128(1);
/// The namespace without any.
const WITHOUT_TEXT: Uuid = Uuid::from_u128(2);

type Key = (Uuid, i64, Uuid);

fn key(run: &CurrentRun) -> Key {
    (run.namespace_id, run.archetype_id, run.run_key)
}

/// What the store holds of a run's state, its waiting image or an activity's root.
// A test holds a few of them, so their size doesn't matter.
#[allow(clippy::large_enum_variant)]
#[derive(Clone, Debug)]
enum Source {
    Absent,
    Image(ProjectionRecord),
    Damaged,
    OfAnotherRelease,
}

impl Source {
    fn image(&self) -> Option<&ProjectionRecord> {
        match self {
            Self::Image(image) => Some(image),
            _ => None,
        }
    }

    /// The answer of the store's real decoders for each.
    fn read(&self) -> Result<Option<ProjectionRecord>> {
        match self {
            Self::Absent => Ok(None),
            Self::Image(image) => Ok(Some(image.clone())),
            Self::Damaged => {
                let error = codec::decode::<SearchAttrValue>(&[255]).unwrap_err();
                Err(error.context("load the run"))
            }
            Self::OfAnotherRelease => {
                let envelope = codec::encode(&u32::from_be_bytes(*b"TKW9"))?;
                let error = codec::decode_workflow_state(RunKey(Uuid::nil()), &envelope);
                Err(error.unwrap_err())
            }
        }
    }
}

#[derive(Clone, Debug)]
struct Run {
    published: CurrentRun,
    business_id: String,
    run_id: Uuid,
    lifecycle: i16,
    values: BTreeMap<i64, Vec<u8>>,
    cells: BTreeMap<(i64, String), Option<String>>,
    record: Option<UnresolvedRun>,
    /// The state of a workflow run, or the root of an activity.
    state: Source,
    pending: Source,
    /// Whether the waiting image was written under another partition count.
    elsewhere: bool,
    /// The attributes that the published version really has.
    attributes: SearchAttributes,
    /// Why nothing trustworthy says so. A later publication ends it.
    unsound: Option<&'static str>,
    /// Whether the log published something else than the state of the same version. The
    /// rows are complete, so a pass that saw the version before needn't return. One that
    /// looks at this version can't tell which of the two is right.
    contradicted: bool,
    /// Calls for the run that failed.
    failures: u32,
    /// Whether every read of its state fails.
    failing: bool,
    looks: usize,
}

impl Run {
    fn archetype(&self) -> u32 {
        u32::try_from(self.published.archetype_id).unwrap()
    }

    fn deleted(&self) -> bool {
        self.lifecycle == VisibilityLifecycleState::Deleted.to_db_smallint()
    }

    /// Whether the run's deletion is on its way or done.
    fn gone(&self) -> bool {
        self.deleted()
            || self.pending.image().is_some_and(|image| {
                image.context.lifecycle_state == VisibilityLifecycleState::Deleted
            })
    }

    fn image(&self, seq: i64, attributes: SearchAttributes) -> ProjectionRecord {
        let mut context = test_projection_context(ExecutionStatus::Running);
        context.namespace_id = NamespaceId(self.published.namespace_id);
        context.archetype_id = ArchetypeId(self.archetype());
        context.business_id.clone_from(&self.business_id);
        context.workflow_id.0.clone_from(&self.business_id);
        context.run_id = RunId(self.run_id);
        context.authority_epoch = self.published.version.epoch;
        context.search_attributes = attributes;
        ProjectionRecord {
            run_key: RunKey(self.published.run_key),
            context,
            transition_seq: TransitionSeq(u64::try_from(seq).unwrap()),
            partition_id: 0,
            fanout: 1,
        }
    }

    fn next_seq(&self) -> i64 {
        1 + [&self.state, &self.pending]
            .into_iter()
            .filter_map(Source::image)
            .map(|image| Version::of_image(image).seq)
            .fold(self.published.version.seq, i64::max)
    }

    fn install(&mut self, image: &ImageAttributes) {
        self.insert(&image.cells, &image.values);
    }

    /// Insert rows, leaving those that are there.
    fn insert(&mut self, cells: &[ImageCell], values: &[ImageValue]) {
        for value in values {
            self.values
                .entry(value.attr_id)
                .or_insert_with(|| value.value_data.clone());
        }
        for cell in cells {
            self.cells
                .entry((cell.attr_id, cell.cell.discriminator.clone()))
                .or_insert_with(|| cell.cell.text_token.clone());
        }
    }

    fn stored(&self) -> Stored {
        Stored::new(
            self.values.clone(),
            self.cells
                .iter()
                .map(|((id, discriminator), token)| (*id, discriminator.clone(), token.clone())),
        )
    }

    fn current_record(&self, reason: &str) -> UnresolvedRun {
        UnresolvedRun {
            namespace_id: self.published.namespace_id,
            run_key: self.published.run_key,
            archetype_id: self.published.archetype_id,
            workflow_id: self.business_id.clone(),
            run_id: self.run_id,
            authority_epoch: self.published.version.epoch,
            source_transition_seq: self.published.version.seq,
            reason: reason.to_owned(),
        }
    }
}

/// What another process does to a run.
#[derive(Clone, Copy, Debug)]
enum Change {
    /// The run commits a transition, and the projector follows at once or later.
    GoOn {
        value: Option<&'static str>,
        projected: bool,
    },
    /// The projector publishes what waits.
    Project,
    Delete {
        projected: bool,
    },
}

/// What becomes of one call.
#[derive(Clone, Copy, Debug, Default)]
enum Reply {
    #[default]
    Answered,
    /// Other runs' calls go first.
    Slow,
    /// The call fails and changed nothing.
    Failed,
    /// The call took effect, and its answer was lost.
    Lost,
    /// The process ends before the call takes effect.
    StoppedBefore,
    /// The process ends after the call took effect.
    StoppedAfter,
}

#[derive(Clone, Copy, Debug, Default)]
struct Step {
    /// The run by its place in the key order.
    change: Option<(usize, Change)>,
    reply: Reply,
}

struct Cluster {
    runs: BTreeMap<Key, Run>,
    registered: BTreeMap<Uuid, Registry>,
    /// The registrations whose stored rows can't be decoded.
    damaged: BTreeSet<(Uuid, String)>,
    /// The namespaces have more attributes than are kept.
    many_attributes: bool,
    pool: PoolUse,
    marker: Option<Marker>,
    copied: bool,
    page: usize,
    /// One for each call, then every call is answered at once.
    script: VecDeque<Step>,
    /// Until then every call fails.
    down_until: Instant,
    /// After this many calls, every call fails with this error.
    breaks: Option<(usize, fn() -> anyhow::Error)>,
    /// With a seed, each call fails with a chance of one in three.
    luck: Option<u64>,
    call_takes: Duration,
    calls: usize,
    writes: usize,
    /// Records of runs whose calls kept failing, whether they are still there or not.
    given_up: usize,
    busy: Vec<Key>,
    busiest: usize,
}

fn text(value: &str) -> SearchAttrValue {
    SearchAttrValue::Text(value.into())
}

fn notes(value: Option<&str>) -> SearchAttributes {
    SearchAttributes(
        value
            .map(|value| ("Notes".to_owned(), text(value)))
            .into_iter()
            .collect(),
    )
}

fn attribute(namespace: Uuid, name: &str) -> i64 {
    i64::try_from(deterministic_attr_id(NamespaceId(namespace), name).0).unwrap()
}

impl Cluster {
    fn new() -> Self {
        let registered = [
            (WITH_TEXT, "Notes", SearchAttrType::Text),
            (WITHOUT_TEXT, "Kind", SearchAttrType::Keyword),
        ]
        .map(|(namespace, name, attr_type)| {
            let attr_id = deterministic_attr_id(NamespaceId(namespace), name);
            let attr = AttrDescriptor { attr_id, attr_type };
            (namespace, Registry::from([(name.to_owned(), attr)]))
        });
        Self {
            runs: BTreeMap::new(),
            registered: registered.into(),
            damaged: BTreeSet::new(),
            many_attributes: false,
            pool: PoolUse {
                held: 1000,
                waiting: 0,
            },
            marker: None,
            copied: true,
            page: 256,
            script: VecDeque::new(),
            down_until: Instant::now(),
            breaks: None,
            luck: None,
            call_takes: Duration::ZERO,
            calls: 0,
            writes: 0,
            given_up: 0,
            busy: Vec::new(),
            busiest: 0,
        }
    }

    /// The rows that a publication of `attributes` in this release stores.
    fn rows(&self, namespace: Uuid, attributes: &SearchAttributes) -> ImageAttributes {
        let values = text_values(
            NamespaceId(namespace),
            &self.registered[&namespace],
            attributes,
            &Stored::default(),
        );
        ImageAttributes::build(&values.unwrap()).unwrap()
    }

    /// Add a run that a release up to 0.9.1 published at 7 with `attributes`: a value
    /// without an ASCII word isn't stored, and no value has its ordered words.
    fn add(
        &mut self,
        number: u128,
        namespace: Uuid,
        archetype: u32,
        attributes: SearchAttributes,
    ) -> Key {
        let run_key = Uuid::from_u128(100 + number);
        let published = CurrentRun {
            namespace_id: namespace,
            archetype_id: i64::from(archetype),
            run_key,
            version: Version { epoch: 0, seq: 7 },
        };
        let mut run = Run {
            business_id: format!("order-{number}"),
            run_id: if archetype == WORKFLOW {
                Uuid::from_u128(1000 + number)
            } else {
                run_key
            },
            lifecycle: VisibilityLifecycleState::Open.to_db_smallint(),
            values: BTreeMap::new(),
            cells: BTreeMap::new(),
            record: None,
            state: Source::Absent,
            pending: Source::Absent,
            elsewhere: false,
            attributes: attributes.clone(),
            unsound: None,
            contradicted: false,
            failures: 0,
            failing: false,
            looks: 0,
            published,
        };
        if archetype != EXTENSION {
            run.state = Source::Image(run.image(7, attributes.clone()));
        }
        let mut kept = attributes;
        kept.0.retain(|_, value| {
            // Other components existed only in releases that stored every value.
            archetype == EXTENSION
                || matches!(value, SearchAttrValue::Text(value) if !text_search_tokens(value).is_empty())
        });
        let mut image = self.rows(namespace, &kept);
        image
            .cells
            .retain(|cell| cell.cell.discriminator != ORDERED);
        run.install(&image);
        if archetype == EXTENSION || namespace == WITHOUT_TEXT {
            // The stored values are all that the pass is to complete here.
            run.attributes = kept;
        }
        let key = key(&run.published);
        self.runs.insert(key, run);
        key
    }

    fn change(&mut self, place: usize, change: Change) {
        let Some(key) = self.runs.keys().nth(place).copied() else {
            return;
        };
        let run = self.runs.get_mut(&key).unwrap();
        let workflow = run.archetype() == WORKFLOW;
        if run.gone() && !matches!(change, Change::Project) {
            return;
        }
        let projected = match change {
            Change::GoOn { value, projected } => {
                let image = run.image(run.next_seq(), notes(value));
                if workflow {
                    run.pending = Source::Image(image.clone());
                }
                run.state = Source::Image(image);
                projected
            }
            Change::Project => true,
            // The deletion of an activity publishes nothing.
            Change::Delete { .. } if !workflow => false,
            Change::Delete { projected } => {
                let mut image = run.image(run.next_seq(), SearchAttributes::default());
                image.context.lifecycle_state = VisibilityLifecycleState::Deleted;
                run.pending = Source::Image(image);
                run.state = Source::Absent;
                projected
            }
        };
        if projected {
            let waiting = if workflow { &run.pending } else { &run.state };
            if let Some(image) = waiting.image().cloned() {
                self.apply(&image);
            }
        }
    }

    /// Publish `image` in one transaction, as the projector does.
    fn apply(&mut self, image: &ProjectionRecord) -> ApplyOutcome {
        let context = &image.context;
        let key = (
            context.namespace_id.0,
            i64::from(context.archetype_id.0),
            image.run_key.0,
        );
        let rows = self.rows(key.0, &context.search_attributes);
        let run = self.runs.get_mut(&key).unwrap();
        let version = Version::of_image(image);
        if run
            .pending
            .image()
            .is_some_and(|waiting| Version::of_image(waiting) <= version)
        {
            run.pending = Source::Absent;
        }
        if run.published.version >= version {
            return ApplyOutcome::Current;
        }
        run.published.version = version;
        run.lifecycle = context.lifecycle_state.to_db_smallint();
        run.attributes = context.search_attributes.clone();
        run.values.clear();
        run.cells.clear();
        run.install(&rows);
        run.record = None;
        run.unsound = None;
        run.contradicted = run.state.image().is_some_and(|state| {
            Version::of_image(state) == version && state.context.search_attributes != run.attributes
        });
        ApplyOutcome::Advanced
    }

    /// Whether the next call is one that fails for no reason.
    fn unlucky(&mut self) -> bool {
        self.luck.as_mut().is_some_and(|state| {
            *state = state
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            (*state >> 33).is_multiple_of(3)
        })
    }

    /// The run, if it is still published at the version of `run`.
    fn guarded(&mut self, run: &CurrentRun) -> Option<&mut Run> {
        self.runs
            .get_mut(&key(run))
            .filter(|stored| stored.published == *run && !stored.deleted())
    }

    /// Every run up to `end` has its rows or a record of its published version.
    fn assert_finished(&self, end: Option<Key>) {
        for (key, run) in &self.runs {
            if end.is_some_and(|end| *key > end) {
                return;
            }
            if let Some(record) = &run.record {
                assert!(!run.deleted(), "a deleted run has a record: {run:?}");
                assert_eq!(*record, run.current_record(&record.reason));
                continue;
            }
            if run.deleted() {
                continue;
            }
            assert_eq!(run.unsound, None, "not recorded: {run:?}");
            let mut expected = run.clone();
            expected.values.clear();
            expected.cells.clear();
            expected.install(&self.rows(key.0, &run.attributes));
            assert_eq!(run.values, expected.values, "{run:?}");
            assert_eq!(run.cells, expected.cells, "{run:?}");
        }
    }
}

/// One process's view of the cluster. Cancelling it ends the process.
struct Process<'a> {
    cluster: &'a Mutex<Cluster>,
    stop: CancellationToken,
}

/// Counts a run's call while it is in progress.
struct Busy<'a>(&'a Mutex<Cluster>, Key);

impl Drop for Busy<'_> {
    fn drop(&mut self) {
        let busy = &mut lock(self.0).busy;
        let place = busy.iter().position(|run| *run == self.1).unwrap();
        busy.swap_remove(place);
    }
}

fn lock(cluster: &Mutex<Cluster>) -> MutexGuard<'_, Cluster> {
    // A failed assertion inside a call must be the one that is reported.
    cluster
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

impl<'a> Process<'a> {
    fn new(cluster: &'a Mutex<Cluster>) -> Self {
        Self {
            cluster,
            stop: CancellationToken::new(),
        }
    }

    async fn run(&self) -> VisibilityPassReport {
        run_pass(self, &self.stop, &watch::Sender::new(0)).await
    }

    /// One call, which takes effect in one step between two others.
    async fn call<T: Send>(
        &self,
        run: Option<Key>,
        effect: impl FnOnce(&mut Cluster) -> Result<T> + Send,
    ) -> Result<T> {
        let step = lock(self.cluster).script.pop_front().unwrap_or_default();
        let _busy = run.map(|run| {
            let mut cluster = lock(self.cluster);
            cluster.busy.push(run);
            cluster.busiest = cluster.busiest.max(cluster.busy.len());
            Busy(self.cluster, run)
        });
        let waits = if matches!(step.reply, Reply::Slow) {
            5
        } else {
            1
        };
        for _ in 0..waits {
            tokio::task::yield_now().await;
        }
        let takes = lock(self.cluster).call_takes;
        if !takes.is_zero() {
            tokio::time::sleep(takes).await;
        }
        if matches!(step.reply, Reply::StoppedBefore) {
            return self.stopped().await;
        }
        let answer = self.take_effect(run, &step, effect);
        if matches!(step.reply, Reply::StoppedAfter) {
            return self.stopped().await;
        }
        answer
    }

    fn take_effect<T>(
        &self,
        run: Option<Key>,
        step: &Step,
        effect: impl FnOnce(&mut Cluster) -> Result<T>,
    ) -> Result<T> {
        let mut cluster = lock(self.cluster);
        cluster.calls += 1;
        if let Some((place, change)) = step.change {
            cluster.change(place, change);
        }
        let down = matches!(step.reply, Reply::Failed)
            || Instant::now() < cluster.down_until
            || cluster.unlucky();
        let broken = cluster
            .breaks
            .and_then(|(after, error)| (cluster.calls > after).then(error));
        let mut answer = if let Some(error) = broken {
            Err(error)
        } else if down {
            Err(anyhow!("no connection"))
        } else {
            effect(&mut cluster)
        };
        if matches!(step.reply, Reply::Lost) {
            answer = Err(anyhow!("the reply was lost"));
        }
        // What can't be decoded was read, so that isn't a failed call.
        if let Err(error) = &answer
            && !codec::is_undecodable(error)
            && !error.is::<UndecodableActivity>()
            && let Some(run) = run.and_then(|run| cluster.runs.get_mut(&run))
        {
            run.failures += 1;
        }
        answer
    }

    async fn stopped<T>(&self) -> T {
        self.stop.cancel();
        std::future::pending().await
    }

    fn find(&self, run: RunKey) -> Option<Key> {
        lock(self.cluster)
            .runs
            .keys()
            .copied()
            .find(|key| key.2 == run.0)
    }
}

#[async_trait]
impl RebuildStore for Process<'_> {
    fn pool(&self) -> PoolUse {
        lock(self.cluster).pool
    }

    async fn can_start(&self) -> Result<bool> {
        self.call(None, |cluster| Ok(cluster.copied)).await
    }

    async fn marker(&self) -> Result<Marker> {
        self.call(None, |cluster| {
            Ok(cluster.marker.clone().unwrap_or_default())
        })
        .await
    }

    async fn advance(&self, from: Option<&[u8]>, to: Option<&RunPosition>) -> Result<()> {
        self.call(None, |cluster| {
            cluster.writes += 1;
            let marker = cluster.marker.get_or_insert_default();
            if marker.complete || marker.position.as_deref() != from {
                return Ok(());
            }
            if let Some(to) = to {
                marker.position = Some(codec::encode(to)?);
            } else {
                marker.complete = true;
            }
            // Nothing returns to a run behind the position.
            cluster.assert_finished(to.map(|to| (to.namespace_id, to.archetype_id, to.run_key)));
            Ok(())
        })
        .await
    }

    async fn page(&self, after: Option<&RunPosition>) -> Result<Vec<CurrentRun>> {
        let after = after.map(|after| (after.namespace_id, after.archetype_id, after.run_key));
        self.call(None, |cluster| {
            Ok(cluster
                .runs
                .iter()
                .filter(|(key, _)| after.is_none_or(|after| **key > after))
                .map(|(_, run)| run.published.clone())
                .take(cluster.page)
                .collect())
        })
        .await
    }

    async fn registrations(&self, namespace: Uuid) -> Result<Registrations> {
        self.call(None, |cluster| {
            let mut registered = cluster.registered[&namespace].clone();
            let damaged: BTreeSet<String> = registered
                .keys()
                .filter(|name| cluster.damaged.contains(&(namespace, (*name).clone())))
                .cloned()
                .collect();
            registered.retain(|name, _| !damaged.contains(name));
            Ok(Registrations {
                has_text: !damaged.is_empty()
                    || registered
                        .values()
                        .any(|attr| attr.attr_type == SearchAttrType::Text),
                cached: (!cluster.many_attributes).then_some(registered),
                damaged,
            })
        })
        .await
    }

    async fn registrations_of(
        &self,
        namespace: Uuid,
        attributes: &SearchAttributes,
    ) -> Result<Registry> {
        let answer = self
            .call(None, |cluster| {
                let mut registered = cluster.registered[&namespace].clone();
                registered.retain(|name, _| attributes.0.contains_key(name));
                for name in registered.keys() {
                    // As the store's own read, which has no use for a part of them.
                    ensure!(!cluster.damaged.contains(&(namespace, name.clone())));
                }
                Ok(registered)
            })
            .await;
        if answer.is_err() {
            // It failed for one of the runs, and the call doesn't say for which.
            for run in lock(self.cluster).runs.values_mut() {
                run.failures += 1;
            }
        }
        answer
    }

    async fn published(&self, run: &CurrentRun) -> Result<Option<Published>> {
        self.call(Some(key(run)), |cluster| {
            Ok(cluster.runs.get_mut(&key(run)).map(|stored| {
                stored.looks += 1;
                Published {
                    business_id: stored.business_id.clone(),
                    run_id: stored.run_id,
                    lifecycle: stored.lifecycle,
                    version: stored.published.version,
                    stored: if stored.published == *run {
                        stored.stored()
                    } else {
                        Stored::default()
                    },
                    recorded: stored.record.is_some(),
                }
            }))
        })
        .await
    }

    async fn state(&self, run: RunKey) -> Result<Option<ProjectionRecord>> {
        let run = self.find(run).unwrap();
        assert_eq!(run.1, i64::from(WORKFLOW));
        self.call(Some(run), |cluster| {
            let run = &cluster.runs[&run];
            ensure!(!run.failing, "the read times out");
            run.state.read()
        })
        .await
    }

    async fn pending(&self, run: RunKey, anywhere: bool) -> Result<Option<ProjectionRecord>> {
        let run = self.find(run).unwrap();
        self.call(Some(run), |cluster| {
            let run = &cluster.runs[&run];
            if run.elsewhere && !anywhere {
                return Ok(None);
            }
            run.pending.read()
        })
        .await
    }

    fn activity_archetype(&self) -> u32 {
        ACTIVITY
    }

    async fn activity(
        &self,
        namespace: Uuid,
        business: &str,
        run: RunKey,
    ) -> Result<Option<ProjectionRecord>> {
        let run = (namespace, i64::from(ACTIVITY), run.0);
        self.call(Some(run), |cluster| {
            let run = &cluster.runs[&run];
            assert_eq!(run.business_id, business);
            ensure!(!run.failing, "the read times out");
            match run.state {
                Source::Damaged | Source::OfAnotherRelease => {
                    Err(anyhow!("short activity field").context(UndecodableActivity))
                }
                _ => run.state.read(),
            }
        })
        .await
    }

    async fn publish(&self, image: &ProjectionRecord) -> Result<ApplyOutcome> {
        let run = self.find(image.run_key);
        self.call(run, |cluster| {
            cluster.writes += 1;
            Ok(cluster.apply(image))
        })
        .await
    }

    async fn insert(
        &self,
        run: &CurrentRun,
        cells: &[ImageCell],
        values: &[ImageValue],
    ) -> Result<Inserted> {
        assert!(!cells.is_empty() && cells.len() <= ROWS_PER_STATEMENT);
        assert!(values.is_empty() || values.len() == cells.len());
        self.call(Some(key(run)), |cluster| {
            cluster.writes += 1;
            let Some(stored) = cluster.guarded(run) else {
                return Ok(Inserted::Moved);
            };
            let before = stored.cells.len() + stored.values.len();
            stored.insert(cells, values);
            let added = stored.cells.len() + stored.values.len() - before;
            Ok(if added == cells.len() + values.len() {
                Inserted::All
            } else {
                Inserted::Fewer
            })
        })
        .await
    }

    async fn record(&self, run: &CurrentRun, reason: &'static str) -> Result<Guarded> {
        self.call(Some(key(run)), |cluster| {
            cluster.writes += 1;
            let Some(stored) = cluster.guarded(run) else {
                return Ok(Guarded::Moved);
            };
            if reason == reason::READ_FAILED {
                assert!(stored.failures >= TRIES, "given up early: {stored:?}");
            } else {
                let contradicted = stored.contradicted.then_some(reason::INVALID_TEXT_DATA);
                assert_eq!(
                    stored.unsound.or(contradicted),
                    Some(reason),
                    "a run is blamed for what isn't so: {stored:?}"
                );
            }
            stored.record = Some(stored.current_record(reason));
            cluster.given_up += usize::from(reason == reason::READ_FAILED);
            Ok(Guarded::Done)
        })
        .await
    }

    async fn forget(&self, run: &CurrentRun) -> Result<Guarded> {
        self.call(Some(key(run)), |cluster| {
            cluster.writes += 1;
            let Some(stored) = cluster.guarded(run) else {
                return Ok(Guarded::Moved);
            };
            stored.record = None;
            Ok(Guarded::Done)
        })
        .await
    }

    async fn recorded(&self, namespace: Uuid, run: Uuid) -> Result<Option<UnresolvedRun>> {
        self.call(None, |cluster| {
            Ok(cluster
                .runs
                .values()
                .filter_map(|run| run.record.as_ref())
                .find(|record| (record.namespace_id, record.run_key) == (namespace, run))
                .cloned())
        })
        .await
    }

    async fn records(&self, after: Option<(Uuid, Uuid)>) -> Result<Vec<UnresolvedRun>> {
        self.call(None, |cluster| {
            let records: BTreeMap<_, _> = cluster
                .runs
                .values()
                .filter_map(|run| run.record.clone())
                .map(|record| ((record.namespace_id, record.run_key), record))
                .collect();
            Ok(records
                .into_iter()
                .filter(|(key, _)| after.is_none_or(|after| *key > after))
                .map(|(_, record)| record)
                .take(cluster.page)
                .collect())
        })
        .await
    }
}

/// What is wrong with a run's data when the pass starts.
#[derive(Clone, Copy, Debug)]
enum Flaw {
    None,
    /// The run is ahead of what was published, with or without an image in the log.
    Ahead {
        waiting: bool,
    },
    /// A restoration stopped after the words and before the value.
    HalfRestored,
    /// The run's rows are complete.
    Complete,
    Absent,
    Older,
    OfAnotherRun,
    Damaged,
    OfAnotherRelease,
    DamagedLog,
    ContradictoryLog,
    DamagedValue,
    UnknownLifecycle,
    Failing,
}

fn give(cluster: &mut Cluster, key: Key, flaw: Flaw) {
    let attributes = cluster.runs[&key].attributes.clone();
    let rows = cluster.rows(key.0, &attributes);
    let run = cluster.runs.get_mut(&key).unwrap();
    let archetype = run.archetype();
    // Where the pass doesn't ask for the state, only the rows can be wrong.
    let by_state = archetype != EXTENSION && key.0 == WITH_TEXT;
    let activity = archetype == ACTIVITY;
    let next = run.image(8, notes(Some("次")));
    match flaw {
        Flaw::None => {}
        Flaw::Complete => run.install(&rows),
        Flaw::HalfRestored => {
            if by_state {
                let mut words = rows;
                words
                    .cells
                    .retain(|cell| cell.cell.discriminator != ORDERED);
                words.values.clear();
                run.install(&words);
            }
        }
        Flaw::DamagedValue => {
            run.values.insert(attribute(key.0, "Notes"), vec![255]);
            run.unsound = Some(reason::INVALID_TEXT_DATA);
        }
        Flaw::UnknownLifecycle => {
            run.lifecycle = 99;
            run.unsound = Some(reason::INVALID_PUBLICATION);
        }
        _ if !by_state => {}
        Flaw::Ahead { waiting } => {
            if waiting && !activity {
                run.pending = Source::Image(next.clone());
            }
            run.state = Source::Image(next);
        }
        Flaw::Absent => {
            run.state = Source::Absent;
            run.unsound = Some(if activity {
                reason::MISSING_ACTIVITY
            } else {
                reason::ABSENT
            });
        }
        Flaw::Older => {
            run.state = Source::Image(run.image(6, attributes));
            run.unsound = Some(if activity {
                reason::ACTIVITY_OLDER
            } else {
                reason::STATE_OLDER
            });
        }
        Flaw::OfAnotherRun => {
            let mut other = run.image(7, attributes);
            other.context.business_id.push('x');
            run.state = Source::Image(other);
            run.unsound = Some(reason::IDENTITY_MISMATCH);
        }
        Flaw::Damaged | Flaw::OfAnotherRelease if activity => {
            run.state = Source::Damaged;
            run.unsound = Some(reason::UNDECODABLE_ACTIVITY);
        }
        Flaw::Damaged => {
            run.state = Source::Damaged;
            run.unsound = Some(reason::UNDECODABLE_STATE);
        }
        Flaw::OfAnotherRelease => {
            run.state = Source::OfAnotherRelease;
            run.unsound = Some(reason::UNSUPPORTED_STATE);
        }
        Flaw::DamagedLog | Flaw::ContradictoryLog if activity => {}
        Flaw::DamagedLog => {
            run.state = Source::Image(next);
            run.pending = Source::Damaged;
            run.unsound = Some(reason::UNDECODABLE_PENDING);
        }
        Flaw::ContradictoryLog => {
            run.state = Source::Image(next);
            run.pending = Source::Image(run.image(8, notes(Some("other"))));
            run.unsound = Some(reason::INCONSISTENT_PENDING);
        }
        Flaw::Failing => run.failing = true,
    }
}

const VALUES: [Option<&str>; 5] = [
    Some("東京"),
    Some("!!!"),
    Some(""),
    Some("hello world hello"),
    None,
];

fn arb_flaw() -> impl Strategy<Value = Flaw> {
    prop_oneof![
        6 => Just(Flaw::None),
        2 => any::<bool>().prop_map(|waiting| Flaw::Ahead { waiting }),
        12 => prop::sample::select(vec![
            Flaw::HalfRestored,
            Flaw::Complete,
            Flaw::Absent,
            Flaw::Older,
            Flaw::OfAnotherRun,
            Flaw::Damaged,
            Flaw::OfAnotherRelease,
            Flaw::DamagedLog,
            Flaw::ContradictoryLog,
            Flaw::DamagedValue,
            Flaw::UnknownLifecycle,
            Flaw::Failing,
        ]),
    ]
}

fn arb_change() -> impl Strategy<Value = Change> {
    prop_oneof![
        4 => (prop::sample::select(VALUES.to_vec()), any::<bool>())
            .prop_map(|(value, projected)| Change::GoOn { value, projected }),
        2 => Just(Change::Project),
        1 => any::<bool>().prop_map(|projected| Change::Delete { projected }),
    ]
}

fn arb_step() -> impl Strategy<Value = Step> {
    let reply = prop_oneof![
        10 => Just(Reply::Answered),
        4 => Just(Reply::Slow),
        3 => Just(Reply::Failed),
        3 => Just(Reply::Lost),
        1 => Just(Reply::StoppedBefore),
        1 => Just(Reply::StoppedAfter),
    ];
    (
        prop::option::weighted(0.4, (0usize..12, arb_change())),
        reply,
    )
        .prop_map(|(change, reply)| Step { change, reply })
}

/// A run's namespace, component, value of `Notes`, whether it has the same value under a
/// name that isn't registered, and its flaw.
type Seed = (bool, u32, Option<&'static str>, bool, Flaw);

fn arb_run() -> impl Strategy<Value = Seed> {
    (
        prop::bool::weighted(0.85),
        prop::sample::select(vec![
            WORKFLOW, WORKFLOW, WORKFLOW, ACTIVITY, ACTIVITY, EXTENSION,
        ]),
        prop::sample::select(VALUES.to_vec()),
        any::<bool>(),
        arb_flaw(),
    )
}

/// A paused clock, so that the waits between tries take no time.
fn block_on<T>(future: impl Future<Output = T>) -> T {
    tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .build()
        .unwrap()
        .block_on(future)
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(512))]

    // Feature: online-upgrades, Property 14
    // Whatever runs beside the passes and wherever they stop, each run ends with the
    // rows of its published version or a record of that version with the true reason, and
    // the marker completes only then.
    #[test]
    fn every_run_ends_complete_or_recorded_at_its_published_version(
        seeds in prop::collection::vec(arb_run(), 1..12),
        script in prop::collection::vec(arb_step(), 0..120),
        page in 1usize..6,
        processes in 1usize..3,
        many_attributes in any::<bool>(),
        other_partitions in any::<bool>(),
        held in 0usize..48,
    ) {
        block_on(async {
            let mut cluster = Cluster::new();
            cluster.page = page;
            cluster.many_attributes = many_attributes;
            cluster.pool.held = held;
            for (number, (with_text, archetype, value, loose, flaw)) in (0u128..).zip(seeds) {
                let namespace = if with_text { WITH_TEXT } else { WITHOUT_TEXT };
                let mut attributes = notes(value);
                if loose && let Some(value) = value {
                    attributes.0.insert("Loose".into(), text(value));
                }
                let key = cluster.add(number, namespace, archetype, attributes);
                cluster.runs.get_mut(&key).unwrap().elsewhere = other_partitions;
                give(&mut cluster, key, flaw);
            }
            cluster.script = script.into();
            let cluster = Mutex::new(cluster);
            let passes = (0..processes)
                .map(|_| async {
                    loop {
                        let report = Process::new(&cluster).run().await;
                        let counts = report.counts;
                        assert_eq!(
                            counts.reached,
                            counts.restored
                                + counts.given_words
                                + counts.already_complete
                                + counts.moved
                                + counts.unresolved
                        );
                        match report.outcome {
                            VisibilityPassOutcome::Completed => return,
                            VisibilityPassOutcome::Cancelled => {}
                            VisibilityPassOutcome::AttributeCopyUnfinished => unreachable!(),
                        }
                    }
                })
                .collect();
            join_all(passes).await;
            let cluster = lock(&cluster);
            assert!(cluster.marker.as_ref().unwrap().complete);
            assert!(cluster.busiest <= share(held) * processes);
            cluster.assert_finished(None);
        });
    }
}

/// A cluster of workflow runs in one namespace, each with a value that isn't stored.
fn workflows(count: u128) -> (Cluster, Vec<Key>) {
    let mut cluster = Cluster::new();
    let keys = (0..count)
        .map(|number| cluster.add(number, WITH_TEXT, WORKFLOW, notes(Some("東京"))))
        .collect();
    (cluster, keys)
}

#[tokio::test(start_paused = true)]
async fn an_interrupted_page_is_repeated_and_no_other() {
    let (mut cluster, keys) = workflows(12);
    cluster.page = 4;
    let cluster = Mutex::new(cluster);
    // Learn how many calls the whole pass makes, then stop another at each of them.
    let whole = Process::new(&cluster).run().await;
    assert_eq!(whole.outcome, VisibilityPassOutcome::Completed);
    assert_eq!((whole.counts.reached, whole.counts.restored), (12, 12));
    let calls = lock(&cluster).calls;
    let mut repeated = BTreeSet::new();
    for stop_at in 0..calls {
        for reply in [Reply::StoppedBefore, Reply::StoppedAfter] {
            let (mut fresh, _) = workflows(12);
            fresh.page = 4;
            fresh.script = vec![Step::default(); stop_at].into();
            fresh.script.push_back(Step {
                change: None,
                reply,
            });
            let cluster = Mutex::new(fresh);
            let first = Process::new(&cluster).run().await;
            assert_eq!(first.outcome, VisibilityPassOutcome::Cancelled);
            let before: Vec<_> = keys
                .iter()
                .map(|key| lock(&cluster).runs[key].looks)
                .collect();
            let second = Process::new(&cluster).run().await;
            assert_eq!(second.outcome, VisibilityPassOutcome::Completed);
            let cluster = lock(&cluster);
            let again: BTreeSet<usize> = (0..12)
                .filter(|&place| {
                    before[place] > 0 && cluster.runs[&keys[place]].looks > before[place]
                })
                .map(|place| place / 4)
                .collect();
            assert!(again.len() <= 1, "pages {again:?} were repeated");
            repeated.extend(again);
            cluster.assert_finished(None);
        }
    }
    assert_eq!(repeated, [0, 1, 2].into());
}

#[tokio::test(start_paused = true)]
async fn eight_runs_are_in_flight_and_each_makes_one_call_at_a_time() {
    let (cluster, _) = workflows(40);
    let cluster = Mutex::new(cluster);
    let report = Process::new(&cluster).run().await;
    assert_eq!(report.counts.restored, 40);
    // Each call holds one connection and a run makes no second call meanwhile, so this
    // is also the most connections that the pass takes.
    let cluster = lock(&cluster);
    assert_eq!(cluster.busiest, IN_FLIGHT);
    // No row was there before the pass wrote it, so none was read back.
    assert!(cluster.runs.values().all(|run| run.looks == 1));
    cluster.assert_finished(None);
}

#[test]
fn the_pass_takes_a_quarter_of_what_the_pool_holds() {
    let held = [0, 1, 4, 7, 8, 11, 12, 31, 32, 10_000];
    assert_eq!(held.map(share), [1, 1, 1, 1, 2, 2, 3, 7, 8, 8]);
}

#[tokio::test(start_paused = true)]
async fn a_pool_that_shrinks_and_grows_takes_the_pass_with_it() {
    let (mut cluster, _) = workflows(200);
    cluster.pool.held = 11;
    cluster.call_takes = Duration::from_millis(5);
    let cluster = Mutex::new(cluster);
    let process = Process::new(&cluster);
    let pool = async {
        let mut busiest = Vec::new();
        for held in [11, 0, 20] {
            lock(&cluster).pool.held = held;
            // The runs that had begun end first.
            tokio::time::sleep(Duration::from_millis(100)).await;
            lock(&cluster).busiest = 0;
            tokio::time::sleep(Duration::from_millis(100)).await;
            busiest.push(lock(&cluster).busiest);
        }
        busiest
    };
    let (report, busiest) = tokio::join!(process.run(), pool);
    assert_eq!(report.counts.restored, 200);
    assert_eq!(busiest, [2, 1, 5]);
}

#[tokio::test(start_paused = true)]
async fn the_pass_begins_no_run_while_others_wait_for_a_connection() {
    let (cluster, _) = workflows(3);
    let cluster = Mutex::new(cluster);
    let process = Process::new(&cluster);
    lock(&cluster).pool.waiting = 1;
    let looks = || {
        lock(&cluster)
            .runs
            .values()
            .map(|run| run.looks)
            .sum::<usize>()
    };
    let others = async {
        tokio::time::sleep(LONGEST_YIELD - YIELD * 2).await;
        assert_eq!(looks(), 0);
        lock(&cluster).pool.waiting = 0;
        tokio::time::sleep(YIELD * 2).await;
        assert_eq!(looks(), 3);
    };
    let (report, ()) = tokio::join!(process.run(), others);
    assert_eq!(report.outcome, VisibilityPassOutcome::Completed);
}

#[test]
fn the_visibility_pass_never_takes_more_than_a_quarter_or_eight() {
    for held in 0..=100 {
        assert_eq!(share(held), (held / 4).clamp(1, 8));
    }
    assert_eq!(TRIES, 5);
    assert_eq!(delay(1), Duration::from_secs(1));
    assert_eq!(delay(20), Duration::from_secs(30));
}

#[tokio::test(start_paused = true)]
async fn a_pool_that_is_always_short_slows_the_pass_and_does_not_end_it() {
    let (mut cluster, _) = workflows(10);
    cluster.pool.waiting = 7;
    let cluster = Mutex::new(cluster);
    let started = Instant::now();
    let report = Process::new(&cluster).run().await;
    assert_eq!(report.counts.restored, 10);
    assert_eq!(started.elapsed().as_secs(), 10);
    assert_eq!(lock(&cluster).busiest, 1);
}

#[tokio::test(start_paused = true)]
async fn one_damaged_run_holds_up_no_other() {
    let (mut cluster, keys) = workflows(20);
    give(&mut cluster, keys[3], Flaw::Damaged);
    let cluster = Mutex::new(cluster);
    let report = Process::new(&cluster).run().await;
    assert_eq!(report.outcome, VisibilityPassOutcome::Completed);
    assert_eq!((report.counts.restored, report.counts.unresolved), (19, 1));
    let cluster = lock(&cluster);
    cluster.assert_finished(None);
    let record = cluster.runs[&keys[3]].record.as_ref().unwrap();
    assert_eq!(record.reason, reason::UNDECODABLE_STATE);
    assert_eq!(record.workflow_id, "order-3");
}

#[tokio::test(start_paused = true)]
async fn a_run_whose_reads_keep_failing_is_recorded_and_looked_at_again_at_the_end() {
    let (mut cluster, keys) = workflows(3);
    give(&mut cluster, keys[1], Flaw::Failing);
    let cluster = Mutex::new(cluster);
    let started = Instant::now();
    let report = Process::new(&cluster).run().await;
    assert_eq!((report.counts.restored, report.counts.unresolved), (2, 1));
    assert_eq!(report.counts.completed_later, 0);
    // Once for its page and once more before the end, each time with a last look that
    // follows at once when the store has answered.
    let waits = 2 * (1 + 2 + 4 + 8);
    assert_eq!(started.elapsed(), Duration::from_secs(waits));
    let cluster = lock(&cluster);
    let run = &cluster.runs[&keys[1]];
    assert_eq!(run.record.as_ref().unwrap().reason, reason::READ_FAILED);
    assert_eq!(run.failures, 2 * (TRIES + 1));
    assert_eq!(cluster.given_up, 2);
}

#[tokio::test(start_paused = true)]
async fn a_store_that_returns_after_the_fifth_look_gets_no_run_recorded() {
    let (mut cluster, _) = workflows(8);
    let runs = u32::try_from(cluster.runs.len()).unwrap();
    let steps = |reply, count| {
        std::iter::repeat_n(
            Step {
                change: None,
                reply,
            },
            count,
        )
    };
    // The pass reads its position, the state of the copy, the page and the
    // registrations. Then every look fails at its first call, five times over.
    cluster.script = steps(Reply::Answered, 4)
        .chain(steps(Reply::Failed, 8 * usize::try_from(TRIES).unwrap()))
        .collect();
    let cluster = Mutex::new(cluster);
    let report = Process::new(&cluster).run().await;
    assert_eq!((report.counts.restored, report.counts.unresolved), (8, 0));
    let cluster = lock(&cluster);
    assert_eq!(cluster.given_up, 0);
    let failures: u32 = cluster.runs.values().map(|run| run.failures).sum();
    assert_eq!(failures, runs * TRIES);
    cluster.assert_finished(None);
}

#[tokio::test(start_paused = true)]
async fn where_a_third_of_the_calls_fail_only_a_failing_run_stays_recorded() {
    for seed in 0..20 {
        let (mut cluster, keys) = workflows(20);
        give(&mut cluster, keys[11], Flaw::Failing);
        cluster.luck = Some(seed);
        let cluster = Mutex::new(cluster);
        let report = Process::new(&cluster).run().await;
        assert_eq!(report.outcome, VisibilityPassOutcome::Completed);
        let cluster = lock(&cluster);
        let recorded: Vec<_> = keys
            .iter()
            .filter(|key| cluster.runs[*key].record.is_some())
            .collect();
        assert_eq!(recorded, [&keys[11]], "seed {seed}");
        cluster.assert_finished(None);
    }
}

#[tokio::test(start_paused = true)]
async fn the_end_waits_for_another_look_at_the_runs_whose_calls_failed() {
    let (mut cluster, keys) = workflows(3);
    // An earlier pass reached them all while the store was failing.
    let end = cluster.runs[&keys[2]].published.after();
    cluster.marker = Some(Marker {
        position: Some(codec::encode(&end).unwrap()),
        complete: false,
    });
    give(&mut cluster, keys[1], Flaw::Damaged);
    give(&mut cluster, keys[2], Flaw::Complete);
    for (place, reason) in [(0, reason::READ_FAILED), (1, reason::UNDECODABLE_STATE)] {
        let run = cluster.runs.get_mut(&keys[place]).unwrap();
        run.record = Some(run.current_record(reason));
    }
    let cluster = Mutex::new(cluster);
    let report = Process::new(&cluster).run().await;
    assert_eq!(
        (report.counts.reached, report.counts.completed_later),
        (0, 1)
    );
    let cluster = lock(&cluster);
    assert_eq!(cluster.runs[&keys[0]].record, None);
    // What was read and is damaged isn't read again.
    assert!(cluster.runs[&keys[1]].record.is_some());
    let looks: Vec<_> = keys.iter().map(|key| cluster.runs[key].looks).collect();
    assert_eq!(looks, [1, 0, 0]);
    cluster.assert_finished(None);
}

/// Keeps the fields of each warning.
#[derive(Clone, Default)]
struct Warnings(Arc<Mutex<Vec<BTreeMap<String, String>>>>);

impl Subscriber for Warnings {
    fn enabled(&self, metadata: &Metadata<'_>) -> bool {
        metadata.level() == &Level::WARN
    }

    fn event(&self, event: &Event<'_>) {
        let mut fields = BTreeMap::new();
        event.record(&mut |field: &Field, value: &dyn std::fmt::Debug| {
            fields.insert(field.name().to_owned(), format!("{value:?}"));
        });
        self.0.lock().unwrap().push(fields);
    }

    fn new_span(&self, _: &span::Attributes<'_>) -> span::Id {
        span::Id::from_u64(1)
    }

    fn record(&self, _: &span::Id, _: &span::Record<'_>) {}

    fn record_follows_from(&self, _: &span::Id, _: &span::Id) {}

    fn enter(&self, _: &span::Id) {}

    fn exit(&self, _: &span::Id) {}
}

#[tokio::test(start_paused = true)]
async fn a_damaged_registration_costs_only_the_runs_that_have_the_attribute() {
    /// A later namespace, which the pass has to reach.
    const AFTER: Uuid = Uuid::from_u128(3);
    for many_attributes in [false, true] {
        let mut cluster = Cluster::new();
        cluster.many_attributes = many_attributes;
        for (namespace, name) in [(WITH_TEXT, "Other"), (AFTER, "Notes")] {
            let attr = AttrDescriptor {
                attr_id: deterministic_attr_id(NamespaceId(namespace), name),
                attr_type: SearchAttrType::Text,
            };
            let registered = cluster.registered.entry(namespace).or_default();
            registered.insert(name.to_owned(), attr);
        }
        let other = SearchAttributes([("Other".to_owned(), text("東京"))].into());
        let notes = || notes(Some("東京"));
        let with_it = [
            cluster.add(0, WITH_TEXT, WORKFLOW, notes()),
            cluster.add(1, WITH_TEXT, WORKFLOW, notes()),
            cluster.add(2, WITH_TEXT, ACTIVITY, notes()),
        ];
        // Its state is ahead, and publishing that needs the registration as well.
        give(&mut cluster, with_it[1], Flaw::Ahead { waiting: false });
        for key in &with_it {
            cluster.runs.get_mut(key).unwrap().unsound = Some(reason::UNDECODABLE_REGISTRATION);
        }
        let without_it = [
            cluster.add(3, WITH_TEXT, WORKFLOW, other),
            cluster.add(4, WITH_TEXT, WORKFLOW, SearchAttributes::default()),
            cluster.add(5, WITH_TEXT, EXTENSION, notes()),
            cluster.add(6, WITHOUT_TEXT, WORKFLOW, notes()),
            cluster.add(7, AFTER, WORKFLOW, notes()),
        ];
        cluster.damaged.insert((WITH_TEXT, "Notes".to_owned()));
        cluster.page = 3;
        let cluster = Mutex::new(cluster);
        let warnings = Warnings::default();
        let report = {
            let _logged = tracing::subscriber::set_default(warnings.clone());
            let process = Process::new(&cluster);
            let whole = tokio::time::timeout(Duration::from_secs(3600), process.run());
            whole.await.expect("the pass goes on")
        };
        assert_eq!(report.outcome, VisibilityPassOutcome::Completed);
        assert_eq!(report.counts.unresolved, 3);
        let cluster = lock(&cluster);
        for key in &with_it {
            let record = cluster.runs[key].record.as_ref().unwrap();
            assert_eq!(record.reason, reason::UNDECODABLE_REGISTRATION);
        }
        for key in &without_it {
            assert_eq!(cluster.runs[key].record, None);
        }
        cluster.assert_finished(None);
        // Once, although several pages have runs of the namespace.
        let warnings = warnings.0.lock().unwrap();
        let named: Vec<_> = warnings
            .iter()
            .filter_map(|fields| Some((fields.get("namespace_id")?, fields.get("attribute")?)))
            .collect();
        assert_eq!(named.len(), 1, "{warnings:?}");
        assert_eq!(*named[0].0, WITH_TEXT.to_string());
        assert!(named[0].1.contains("Notes"));
    }
}

#[tokio::test(start_paused = true)]
async fn a_deletion_that_waits_under_another_partition_count_is_published() {
    let (mut cluster, keys) = workflows(1);
    cluster.change(0, Change::Delete { projected: false });
    cluster.runs.get_mut(&keys[0]).unwrap().elsewhere = true;
    let cluster = Mutex::new(cluster);
    let report = Process::new(&cluster).run().await;
    assert_eq!((report.counts.restored, report.counts.unresolved), (1, 0));
    assert!(lock(&cluster).runs[&keys[0]].deleted());
}

#[tokio::test(start_paused = true)]
async fn rows_that_something_else_wrote_meanwhile_are_read_back() {
    let (cluster, keys) = workflows(1);
    let attributes = cluster.runs[&keys[0]].attributes.clone();
    let rows = cluster.rows(WITH_TEXT, &attributes);
    let cluster = Mutex::new(cluster);
    let process = Process::new(&cluster);
    // Another pass writes the same rows between this one's look and its writes.
    let another = async {
        while lock(&cluster).runs[&keys[0]].looks == 0 {
            tokio::task::yield_now().await;
        }
        let mut cluster = lock(&cluster);
        cluster.runs.get_mut(&keys[0]).unwrap().install(&rows);
    };
    let (report, ()) = tokio::join!(process.run(), another);
    assert_eq!(report.counts.restored, 1);
    let cluster = lock(&cluster);
    assert_eq!(cluster.runs[&keys[0]].looks, 2);
    cluster.assert_finished(None);
}

#[tokio::test(start_paused = true)]
async fn an_outage_records_no_run() {
    let (mut cluster, _) = workflows(20);
    // It begins inside the page and is far longer than five tries.
    let answered = || Step {
        change: None,
        reply: Reply::Answered,
    };
    cluster.script = std::iter::repeat_with(answered).take(12).collect();
    let cluster = Mutex::new(cluster);
    let process = Process::new(&cluster);
    let outage = async {
        while lock(&cluster).calls < 12 {
            tokio::task::yield_now().await;
        }
        lock(&cluster).down_until = Instant::now() + Duration::from_secs(3600);
    };
    let (report, ()) = tokio::join!(process.run(), outage);
    assert_eq!(report.outcome, VisibilityPassOutcome::Completed);
    assert_eq!((report.counts.reached, report.counts.unresolved), (20, 0));
    let cluster = lock(&cluster);
    assert!(cluster.runs.values().any(|run| run.failures > TRIES));
    cluster.assert_finished(None);
}

/// A node that stops closes its store before it cancels its pass, at any call.
#[tokio::test(start_paused = true)]
async fn a_store_that_the_node_has_closed_is_not_worth_a_warning() {
    let new = || {
        let (mut cluster, keys) = workflows(3);
        // Recording it is a call of its own kind.
        give(&mut cluster, keys[1], Flaw::Damaged);
        cluster
    };
    let whole = Mutex::new(new());
    Process::new(&whole).run().await;
    let calls = lock(&whole).calls;
    let closed = || anyhow!("the pool is closed").context(StorageClosed);
    let failed = || anyhow!("no connection");
    let errors: [(fn() -> anyhow::Error, bool); 2] = [(closed, false), (failed, true)];
    for after in 0..calls {
        for (error, warns) in errors {
            let mut cluster = new();
            cluster.breaks = Some((after, error));
            let cluster = Mutex::new(cluster);
            let process = Process::new(&cluster);
            let warnings = Warnings::default();
            let report = {
                let _logged = tracing::subscriber::set_default(warnings.clone());
                let stop = async {
                    tokio::time::sleep(Duration::from_secs(10)).await;
                    process.stop.cancel();
                };
                tokio::join!(process.run(), stop).0
            };
            assert_eq!(report.outcome, VisibilityPassOutcome::Cancelled);
            let warnings = warnings.0.lock().unwrap();
            let told = warnings.iter().any(|fields| fields.contains_key("error"));
            assert_eq!(told, warns, "after {after} calls: {warnings:?}");
        }
    }
}

#[test]
fn the_wait_doubles_up_to_half_a_minute() {
    let waits: Vec<_> = (1..=7).map(|failures| delay(failures).as_secs()).collect();
    assert_eq!(waits, [1, 2, 4, 8, 16, 30, 30]);
    assert_eq!(delay(u32::MAX), LONGEST_DELAY);
}

#[tokio::test(start_paused = true)]
async fn the_pass_writes_nothing_before_the_attributes_are_copied() {
    let (mut cluster, _) = workflows(3);
    cluster.copied = false;
    let cluster = Mutex::new(cluster);
    let warnings = Warnings::default();
    let report = {
        let _logged = tracing::subscriber::set_default(warnings.clone());
        Process::new(&cluster).run().await
    };
    let warnings = warnings.0.lock().unwrap();
    assert_eq!(warnings.len(), 1, "{warnings:?}");
    assert!(warnings[0]["message"].contains("docs/operations/visibility-upgrade.md"));
    assert_eq!(
        report,
        VisibilityPassReport {
            outcome: VisibilityPassOutcome::AttributeCopyUnfinished,
            counts: VisibilityPassCounts::default(),
        }
    );
    assert_eq!(lock(&cluster).writes, 0);
    assert_eq!(lock(&cluster).marker, None);
}

#[tokio::test(start_paused = true)]
async fn a_complete_store_costs_one_read() {
    let (mut cluster, _) = workflows(3);
    cluster.marker = Some(Marker {
        position: None,
        complete: true,
    });
    let cluster = Mutex::new(cluster);
    let report = Process::new(&cluster).run().await;
    assert_eq!(report.outcome, VisibilityPassOutcome::Completed);
    let cluster = lock(&cluster);
    assert_eq!((cluster.calls, cluster.writes), (1, 0));
}

#[tokio::test(start_paused = true)]
async fn a_position_that_cannot_be_read_starts_the_pass_over() {
    let (mut cluster, _) = workflows(3);
    cluster.marker = Some(Marker {
        position: Some(vec![255]),
        complete: false,
    });
    let cluster = Mutex::new(cluster);
    let report = Process::new(&cluster).run().await;
    assert_eq!(report.outcome, VisibilityPassOutcome::Completed);
    assert_eq!(report.counts.restored, 3);
    lock(&cluster).assert_finished(None);
}

/// Builds before this one stored a fourth field, which was always empty for the pass.
#[tokio::test(start_paused = true)]
async fn a_position_with_the_former_fourth_field_is_the_same_place() {
    let (mut cluster, keys) = workflows(4);
    for key in &keys[..2] {
        give(&mut cluster, *key, Flaw::Complete);
    }
    let (namespace_id, archetype_id, run_key) = keys[1];
    let position = RunPosition {
        namespace_id,
        archetype_id,
        run_key,
    };
    let stored = codec::encode(&(namespace_id, archetype_id, run_key, None::<()>)).unwrap();
    assert_eq!(stored.len(), codec::encode(&position).unwrap().len() + 1);
    let marker = Marker {
        position: Some(stored),
        complete: false,
    };
    assert_eq!(marker.after(), Some(position));
    cluster.marker = Some(marker);
    let cluster = Mutex::new(cluster);
    let report = Process::new(&cluster).run().await;
    assert_eq!(report.outcome, VisibilityPassOutcome::Completed);
    // It goes on behind that run, and moves on from the bytes that are stored.
    assert_eq!((report.counts.reached, report.counts.restored), (2, 2));
    let cluster = lock(&cluster);
    let looks: Vec<_> = keys.iter().map(|key| cluster.runs[key].looks).collect();
    assert_eq!(looks, [0, 0, 1, 1]);
}

#[tokio::test(start_paused = true)]
async fn a_run_with_many_values_is_completed_from_wherever_it_was_left() {
    let mut attributes = SearchAttributes::default();
    for number in 0..270 {
        // Every other value is stored and lacks only its ordered words.
        let value = if number % 2 == 0 { "東京" } else { "hello" };
        attributes.0.insert(format!("Text{number}"), text(value));
    }
    let mut stop_at = 0;
    loop {
        let mut cluster = Cluster::new();
        cluster.add(1, WITH_TEXT, WORKFLOW, attributes.clone());
        cluster.script = vec![Step::default(); stop_at].into();
        cluster.script.push_back(Step {
            change: None,
            reply: Reply::StoppedAfter,
        });
        let cluster = Mutex::new(cluster);
        let first = Process::new(&cluster).run().await;
        if first.outcome == VisibilityPassOutcome::Completed {
            // It made fewer calls than this, so every one of them has been the last.
            lock(&cluster).assert_finished(None);
            break;
        }
        let last = Process::new(&cluster).run().await;
        assert_eq!(last.outcome, VisibilityPassOutcome::Completed);
        lock(&cluster).assert_finished(None);
        stop_at += 1;
    }
    // One each for the words, the values with their ordered words, and the others'.
    assert!(stop_at > 135usize.div_ceil(ROWS_PER_STATEMENT) * 3);
}

#[test]
fn a_batch_holds_no_more_bytes_than_one_part() {
    let cell = |id| ImageCell {
        attr_id: id,
        attr_type: SearchAttrType::Text.to_db_smallint(),
        cell: super::super::AttrCell {
            discriminator: ORDERED.into(),
            ..Default::default()
        },
    };
    let value = |id, bytes| ImageValue {
        attr_id: id,
        attr_type: SearchAttrType::Text.to_db_smallint(),
        value_data: vec![0; bytes],
    };
    let part = tokeira_storage::value_parts::PART_BYTES;
    let cells: Vec<_> = (0..5).map(cell).collect();
    let values: Vec<_> = [10, part / 2, part / 2, part * 2, 10]
        .into_iter()
        .zip(0..)
        .map(|(bytes, id)| value(id, bytes))
        .collect();
    let batches: Vec<_> = batch_ranges(&cells, &values).collect();
    assert_eq!(batches, [0..2, 2..3, 3..4, 4..5]);
    let batches: Vec<_> = batch_ranges(&cells, &[]).collect();
    assert_eq!(batches, std::slice::from_ref(&(0..5)));
    assert_eq!(batch_ranges(&[], &[]).count(), 0);
}

/// Three recorded runs, and the records as the status prints them.
async fn recorded(flaws: [Flaw; 3]) -> (Mutex<Cluster>, Vec<Key>, Vec<UnresolvedRun>) {
    let (mut cluster, keys) = workflows(3);
    for (key, flaw) in keys.iter().zip(flaws) {
        give(&mut cluster, *key, flaw);
    }
    let cluster = Mutex::new(cluster);
    let report = Process::new(&cluster).run().await;
    assert_eq!(report.counts.unresolved, 3);
    let status = status(&Process::new(&cluster)).await.unwrap();
    assert!(status.complete);
    assert_eq!(status.unresolved_count, 3);
    lock(&cluster).writes = 0;
    (cluster, keys, status.unresolved)
}

/// Bring the run's state back, as an operator does from a backup.
fn restore(cluster: &Mutex<Cluster>, key: &Key) {
    let mut cluster = lock(cluster);
    let run = cluster.runs.get_mut(key).unwrap();
    run.state = Source::Image(run.image(7, run.attributes.clone()));
}

#[tokio::test(start_paused = true)]
async fn a_repair_restores_what_has_its_data_back_and_leaves_the_rest() {
    let (cluster, keys, records) =
        recorded([Flaw::Damaged, Flaw::Absent, Flaw::OfAnotherRelease]).await;
    restore(&cluster, &keys[0]);
    // The third run's state is readable now, and turns out to be behind.
    {
        let mut cluster = lock(&cluster);
        let run = cluster.runs.get_mut(&keys[2]).unwrap();
        run.state = Source::Image(run.image(6, run.attributes.clone()));
        run.unsound = Some(reason::STATE_OLDER);
    }
    let store = Process::new(&cluster);
    let plan = repair(&store, &records, None).await.unwrap();
    assert_eq!(lock(&cluster).writes, 0, "a plan writes nothing");
    let planned: Vec<_> = plan
        .runs
        .iter()
        .map(|run| (run.found, run.action, run.result))
        .collect();
    let nothing = VisibilityRepairAction::None;
    assert_eq!(
        planned,
        [
            ("restorable", VisibilityRepairAction::RestoreValues, None),
            (reason::ABSENT, nothing, None),
            (reason::STATE_OLDER, nothing, None),
        ]
    );
    let done = repair(&store, &records, Some(&plan.plan_digest))
        .await
        .unwrap();
    let results: Vec<_> = done.runs.iter().map(|run| run.result.unwrap()).collect();
    assert_eq!(results, ["repaired", reason::ABSENT, reason::STATE_OLDER]);
    let left = status(&store).await.unwrap().unresolved;
    let left: Vec<_> = left
        .iter()
        .map(|run| (run.run_key, run.reason.as_str()))
        .collect();
    assert_eq!(
        left,
        [
            (keys[1].2, reason::ABSENT),
            (keys[2].2, reason::STATE_OLDER)
        ]
    );
    let mut cluster = lock(&cluster);
    // Its record is gone and its evidence is back, so it has to be complete.
    cluster.runs.get_mut(&keys[0]).unwrap().unsound = None;
    cluster.assert_finished(None);
}

#[tokio::test(start_paused = true)]
async fn a_repair_says_what_it_would_do_with_each_run() {
    let (cluster, keys, records) = recorded([Flaw::Damaged; 3]).await;
    for key in &keys {
        restore(&cluster, key);
    }
    {
        let mut cluster = lock(&cluster);
        let attributes = cluster.runs[&keys[0]].attributes.clone();
        let rows = cluster.rows(WITH_TEXT, &attributes);
        cluster.runs.get_mut(&keys[0]).unwrap().install(&rows);
        let mut without_order = rows;
        without_order
            .cells
            .retain(|cell| cell.cell.discriminator != ORDERED);
        cluster
            .runs
            .get_mut(&keys[1])
            .unwrap()
            .install(&without_order);
        cluster.change(
            2,
            Change::GoOn {
                value: Some("次"),
                projected: false,
            },
        );
    }
    let store = Process::new(&cluster);
    let plan = repair(&store, &records, None).await.unwrap();
    let actions: Vec<_> = plan.runs.iter().map(|run| run.action).collect();
    assert_eq!(
        actions,
        [
            VisibilityRepairAction::RemoveRecord,
            VisibilityRepairAction::WriteOrderedWords,
            VisibilityRepairAction::PublishNewerImage,
        ]
    );
    let done = repair(&store, &records, Some(&plan.plan_digest))
        .await
        .unwrap();
    assert!(done.runs.iter().all(|run| run.result == Some("repaired")));
    assert_eq!(status(&store).await.unwrap().unresolved_count, 0);
    let mut cluster = lock(&cluster);
    for run in cluster.runs.values_mut() {
        run.unsound = None;
    }
    cluster.assert_finished(None);
}

#[tokio::test(start_paused = true)]
async fn a_run_that_was_published_again_has_moved() {
    let (cluster, keys, records) = recorded([Flaw::Damaged; 3]).await;
    let publish = |place| {
        let go_on = Change::GoOn {
            value: Some("次"),
            projected: true,
        };
        lock(&cluster).change(place, go_on);
    };
    publish(0);
    restore(&cluster, &keys[1]);
    let store = Process::new(&cluster);
    let plan = repair(&store, &records, None).await.unwrap();
    assert_eq!(plan.runs[0].found, "moved");
    let digest = Some(plan.plan_digest.as_str());

    // This one moves after the plan was made again and before its own turn.
    lock(&cluster).calls = 0;
    repair(&store, &records, None).await.unwrap();
    let calls = lock(&cluster).calls;
    let mut script: VecDeque<_> = vec![Step::default(); calls].into();
    script.push_back(Step {
        change: Some((
            1,
            Change::GoOn {
                value: Some("次"),
                projected: true,
            },
        )),
        reply: Reply::Answered,
    });
    lock(&cluster).script = script;
    let done = repair(&store, &records, digest).await.unwrap();
    let results: Vec<_> = done.runs.iter().map(|run| run.result.unwrap()).collect();
    assert_eq!(results, ["moved", "moved", reason::UNDECODABLE_STATE]);
    lock(&cluster).assert_finished(None);
}

#[tokio::test(start_paused = true)]
async fn a_repair_is_refused_as_a_whole_unless_it_was_reviewed() {
    let (cluster, keys, records) = recorded([Flaw::Damaged; 3]).await;
    let store = Process::new(&cluster);
    let plan = repair(&store, &records, None).await.unwrap();
    let same = repair(&store, &records, None).await.unwrap();
    assert_eq!(plan, same);
    let mut reversed = records.clone();
    reversed.reverse();
    let any_order = repair(&store, &reversed, None).await.unwrap();
    assert_eq!(plan, any_order);

    // The data came back after the review.
    restore(&cluster, &keys[0]);
    let refusal = repair(&store, &records, Some(&plan.plan_digest)).await;
    assert!(refusal.unwrap_err().to_string().contains("have changed"));

    let mut twice = records.clone();
    twice.push(records[0].clone());
    let mut altered = records.clone();
    altered[1].reason = reason::READ_FAILED.into();
    let (healthy, other) = workflows(4);
    let mut unknown = records.clone();
    let without_record = healthy.runs[&other[3]].current_record(reason::ABSENT);
    lock(&cluster)
        .runs
        .insert(other[3], healthy.runs[&other[3]].clone());
    unknown.push(without_record);
    for refused in [&twice, &altered, &unknown] {
        repair(&store, refused, None).await.unwrap_err();
    }
    assert_eq!(lock(&cluster).writes, 0);
}

#[tokio::test(start_paused = true)]
async fn a_failed_call_leaves_the_record_and_the_other_runs_go_on() {
    let (cluster, keys, records) = recorded([Flaw::Damaged; 3]).await;
    for key in &keys {
        restore(&cluster, key);
    }
    let store = Process::new(&cluster);
    lock(&cluster).calls = 0;
    let plan = repair(&store, &records, None).await.unwrap();
    let calls = lock(&cluster).calls;
    let mut script: VecDeque<_> = vec![Step::default(); calls].into();
    script.push_back(Step {
        change: None,
        reply: Reply::Failed,
    });
    lock(&cluster).script = script;
    let done = repair(&store, &records, Some(&plan.plan_digest))
        .await
        .unwrap();
    let results: Vec<_> = done.runs.iter().map(|run| run.result.unwrap()).collect();
    assert_eq!(results, [reason::READ_FAILED, "repaired", "repaired"]);
    let left = status(&store).await.unwrap().unresolved;
    assert_eq!(left, records[..1]);

    // A plan can't leave a run out, so it fails.
    lock(&cluster).script = vec![
        Step {
            change: None,
            reply: Reply::Failed,
        };
        1
    ]
    .into();
    repair(&store, &left, None).await.unwrap_err();
}

#[tokio::test(start_paused = true)]
async fn the_status_reads_every_page_of_records() {
    let mut cluster = Cluster::new();
    cluster.page = 2;
    for number in 0..7 {
        let namespace = if number % 2 == 0 {
            WITH_TEXT
        } else {
            WITHOUT_TEXT
        };
        let key = cluster.add(number, namespace, WORKFLOW, notes(Some("hello")));
        give(&mut cluster, key, Flaw::DamagedValue);
    }
    let cluster = Mutex::new(cluster);
    let before = status(&Process::new(&cluster)).await.unwrap();
    assert!(!before.complete && before.unresolved.is_empty());
    let report = Process::new(&cluster).run().await;
    assert_eq!(report.counts.unresolved, 7);
    let after = status(&Process::new(&cluster)).await.unwrap();
    assert!(after.complete);
    assert_eq!((after.unresolved_count, after.unresolved.len()), (7, 7));
    let printed = serde_json::to_value(&after).unwrap();
    assert_eq!(
        printed["unresolved"][0]["reason"],
        reason::INVALID_TEXT_DATA
    );
    let read: Vec<UnresolvedRun> = serde_json::from_value(printed["unresolved"].clone()).unwrap();
    assert_eq!(read, after.unresolved);
}
