//! Run preparation against a catalog that keeps submitted jobs across a
//! cancelled start. Validation is the only operation that can finish a job.

use super::*;
use crate::dsql::{
    migration::{
        AsyncIndexSpec, BatchSession, CreationSession, IndexJob, IndexSession,
        MigrationAttemptError, MigrationReport, MigrationSession, parse_async_index_spec,
    },
    run_repository::tests::TestDatabaseError,
};

#[derive(Default)]
pub(super) struct Catalog {
    pub(super) active: BTreeSet<String>,
    valid: BTreeSet<String>,
    events: Vec<String>,
    fail: Option<String>,
    slots: Option<usize>,
    refuses: Option<String>,
    hangs: Option<String>,
    pub(super) elapsed: u64,
    seconds_per_wait: u64,
}

#[async_trait::async_trait]
impl MigrationSession for Catalog {
    type Error = sqlx::Error;

    async fn attempt(
        &mut self,
        file: &MigrationFile,
        captures_job: bool,
    ) -> Result<Option<String>, MigrationAttemptError<sqlx::Error>> {
        self.events.push(file.name.clone());
        if !captures_job || self.valid.contains(&file.name) || self.active.contains(&file.name) {
            return Ok(None);
        }
        if self.slots == Some(self.active.len()) || self.refuses.as_ref() == Some(&file.name) {
            return Err(MigrationAttemptError::Statement(sqlx::Error::Database(
                Box::new(TestDatabaseError {
                    code: Some("54000"),
                    message: "request declined",
                }),
            )));
        }
        self.active.insert(file.name.clone());
        Ok(Some(file.name.clone()))
    }

    fn is_retryable(_: &sqlx::Error) -> bool {
        false
    }
}

impl IndexSession for Catalog {
    async fn completed(&mut self, job: &str) -> Result<bool, sqlx::Error> {
        self.events.push(format!("wait {job}"));
        if self.hangs.is_some() && self.hangs.as_deref() != Some(job) {
            tokio::time::advance(std::time::Duration::from_secs(5)).await;
        }
        if self.hangs.as_deref() == Some(job) {
            std::future::pending::<()>().await;
        }
        self.elapsed += self.seconds_per_wait;
        assert!(self.active.remove(job));
        if self.fail.as_deref() == Some(job) {
            return Ok(false);
        }
        self.valid.insert(job.to_owned());
        Ok(true)
    }
    async fn failure_details(&mut self, _: &str) -> Result<String, sqlx::Error> {
        Ok("cancelled".into())
    }
    async fn latest_job(&mut self, spec: &AsyncIndexSpec) -> Result<Option<IndexJob>, sqlx::Error> {
        Ok(self
            .active
            .contains(&spec.name)
            .then(|| (spec.name.clone(), "processing".into(), None)))
    }
    async fn index_is_valid(&mut self, spec: &AsyncIndexSpec) -> Result<bool, sqlx::Error> {
        Ok(self.valid.contains(&spec.name))
    }
}

fn fixture() -> (Model, u64, Vec<MigrationFile>) {
    let mut model = served();
    let lease = finish(model.acquire(IncarnationId::new())).unwrap();
    finish(model.bootstrap()).unwrap();
    model.borrow_mut().catalog = Some(Catalog::default());
    let files = ["a", "extra", "b", "c"]
        .into_iter()
        .enumerate()
        .map(|(i, name)| {
            let sql = if name == "extra" {
                "CREATE TABLE IF NOT EXISTS extra (id INTEGER PRIMARY KEY)".to_owned()
            } else {
                format!("CREATE INDEX ASYNC IF NOT EXISTS {name} ON records (id)")
            };
            MigrationFile {
                name: name.into(),
                version: MINIMUM_SERVED_VERSION + i as u32 + 1,
                sql,
                path: Default::default(),
                checksum: name.into(),
            }
        })
        .collect();
    (model, lease, files)
}

#[tokio::test]
async fn independent_builds_start_in_order_and_only_a_valid_set_is_noted() {
    for fail in [false, true] {
        let (mut model, mut lease, files) = fixture();
        if fail {
            model.borrow_mut().catalog.as_mut().unwrap().fail = Some("b".into());
        }
        let result = finish(prepare_steps(&mut model, &mut lease, files.iter(), || {
            false
        }));
        let store = model.borrow();
        let events = &store.catalog.as_ref().unwrap().events;
        assert_eq!(events[..6], ["a", "extra", "b", "c", "wait a", "wait b"]);
        if fail {
            assert!(
                matches!(result, Err(Error::IndexFailed { index_name, .. }) if index_name == "b")
            );
            assert!(store.notes.is_empty());
        } else {
            assert_eq!(events[6], "wait c");
            assert_eq!(result.unwrap().0.len(), files.len());
            assert_eq!(
                store.observed.prepared_migrations,
                files.iter().map(row).collect::<Vec<_>>()
            );
        }
    }
}

#[tokio::test]
async fn a_repeat_after_an_abort_waits_for_the_original_job() {
    let (mut model, mut lease, files) = fixture();
    {
        let mut holder = model.clone();
        let mut attempt =
            std::pin::pin!(prepare_steps(&mut holder, &mut lease, files.iter(), || {
                false
            }));
        // Renewal and execution each yield once. The next renewal yields
        // after the first job commits, before any other statement can start.
        for _ in 0..3 {
            assert!(poll(attempt.as_mut()).is_pending());
        }
        assert_eq!(model.borrow().executed.len(), 1);
    }
    assert!(model.borrow().notes.is_empty());
    model.borrow_mut().clock = SCHEMA_MIGRATION_LEASE_DURATION.unsigned_abs().as_secs();
    let mut lease = finish(model.acquire(IncarnationId::new())).unwrap();
    finish(prepare_steps(&mut model, &mut lease, files.iter(), || {
        false
    }))
    .unwrap();
    let store = model.borrow();
    assert_eq!(
        store.catalog.as_ref().unwrap().events,
        ["a", "a", "extra", "b", "c", "wait a", "wait b", "wait c"]
    );
}

#[tokio::test]
async fn a_job_limit_waits_for_one_slot_before_repeating_only_the_refused_statement() {
    let (mut model, mut lease, files) = fixture();
    model.borrow_mut().catalog.as_mut().unwrap().slots = Some(2);
    finish(prepare_steps(&mut model, &mut lease, files.iter(), || {
        false
    }))
    .unwrap();
    assert_eq!(
        model.borrow().catalog.as_ref().unwrap().events,
        ["a", "extra", "b", "c", "wait a", "c", "wait b", "wait c"]
    );
}

#[tokio::test]
async fn a_repeat_cannot_note_an_invalid_index_without_a_live_job() {
    let (mut model, mut lease, files) = fixture();
    let spec = parse_async_index_spec(&files[0].sql).unwrap();
    model
        .borrow_mut()
        .catalog
        .as_mut()
        .unwrap()
        .valid
        .insert(spec.name.clone());
    // The name already exists at submission. The catalog loses it before the wait.
    let observer = model.clone();
    let stopped = || {
        let mut store = observer.borrow_mut();
        if !store.executed.is_empty() {
            store.catalog.as_mut().unwrap().valid.clear();
        }
        false
    };
    let result = finish(prepare_steps(&mut model, &mut lease, files.iter(), stopped));
    assert!(
        matches!(result, Err(Error::IndexInvalid { index_name, .. }) if index_name == spec.name)
    );
    assert!(model.borrow().notes.is_empty());
}

#[tokio::test]
async fn the_first_job_can_meet_a_full_cluster() {
    let (mut model, mut lease, files) = fixture();
    {
        let mut store = model.borrow_mut();
        let catalog = store.catalog.as_mut().unwrap();
        catalog.slots = Some(1);
        catalog.active.insert("other".into());
    }
    let result = finish(prepare_steps(
        &mut model,
        &mut lease,
        files[..1].iter(),
        || false,
    ));
    assert!(matches!(result, Err(Error::Database(_))));
    assert_eq!(model.borrow().catalog.as_ref().unwrap().events, ["a"]);
    assert!(model.borrow().notes.is_empty());
}

#[tokio::test]
async fn a_permanent_refusal_drains_only_our_jobs() {
    let (mut model, mut lease, files) = fixture();
    model.borrow_mut().catalog.as_mut().unwrap().refuses = Some("c".into());
    let result = prepare_steps(&mut model, &mut lease, files.iter(), || false).await;
    assert!(matches!(result, Err(Error::Database(_))));
    assert_eq!(
        model.borrow().catalog.as_ref().unwrap().events,
        ["a", "extra", "b", "c", "wait a", "c", "wait b", "c"]
    );
    assert!(model.borrow().notes.is_empty());
}

#[tokio::test]
async fn the_sixth_build_waits_for_the_first() {
    let (mut model, mut lease, mut files) = fixture();
    for name in ["d", "e", "f"] {
        let mut file = files[0].clone();
        file.name = name.into();
        file.sql = format!("CREATE INDEX ASYNC IF NOT EXISTS {name} ON records (id)");
        file.version += files.len() as u32;
        files.push(file);
    }
    prepare_steps(&mut model, &mut lease, files.iter(), || false)
        .await
        .unwrap();
    assert_eq!(
        model.borrow().catalog.as_ref().unwrap().events,
        [
            "a", "extra", "b", "c", "d", "e", "wait a", "f", "wait b", "wait c", "wait d",
            "wait e", "wait f"
        ]
    );
}

#[tokio::test(start_paused = true)]
async fn an_unanswered_build_names_the_index_and_publishes_nothing() {
    for hung in ["a", "b", "c"] {
        let (mut model, mut lease, files) = fixture();
        model.borrow_mut().catalog.as_mut().unwrap().hangs = Some(hung.into());
        let start = tokio::time::Instant::now();
        let result = prepare_steps(&mut model, &mut lease, files.iter(), || false).await;
        assert!(
            matches!(&result, Err(Error::IndexInvalid { index_name, .. }) if index_name == hung),
            "{hung}: {result:?}"
        );
        assert_eq!(start.elapsed().as_secs(), 300);
        assert!(model.borrow().notes.is_empty());
    }
}

#[tokio::test]
async fn each_wait_gets_a_fresh_lease_and_expiry_fences_the_notes() {
    let lifetime = SCHEMA_MIGRATION_LEASE_DURATION.unsigned_abs().as_secs();
    for seconds in [lifetime / 2, lifetime] {
        let (mut model, mut lease, files) = fixture();
        {
            let mut store = model.borrow_mut();
            let catalog = store.catalog.as_mut().unwrap();
            catalog.slots = Some(1);
            catalog.seconds_per_wait = seconds;
        }
        let result = prepare_steps(&mut model, &mut lease, files.iter(), || false).await;
        if seconds == lifetime {
            assert!(matches!(result, Err(Error::Fenced)));
            assert!(model.borrow().notes.is_empty());
        } else {
            assert_eq!(result.unwrap().0.len(), files.len());
            assert!(model.borrow().clock > lifetime);
        }
    }
}

impl CreationSession for Catalog {
    async fn record_alone(&mut self, migration: &MigrationFile) -> Result<(), Error> {
        assert!(self.active.is_empty());
        self.events.push(format!("record {}", migration.name));
        Ok(())
    }
    async fn attempt(&mut self, _: &[&MigrationFile], _: u32) -> Result<bool, Error> {
        unreachable!()
    }
}

impl BatchSession for Catalog {
    async fn applied(&mut self, _: &MigrationFile) -> anyhow::Result<bool> {
        Ok(false)
    }
    async fn prepare_remaining(&mut self, _: &MigrationRunner) -> Result<Option<u32>, Error> {
        unreachable!()
    }
}

#[tokio::test]
async fn the_plain_runner_records_only_a_validated_batch() {
    let (_, _, mut files) = fixture();
    let above = files.len() as u32;
    for file in &mut files {
        file.version -= above;
    }
    for fail in [None, Some("c".to_string())] {
        let mut catalog = Catalog {
            fail: fail.clone(),
            ..Default::default()
        };
        let mut report = MigrationReport::default();
        let mut later = Vec::new();
        let result = MigrationRunner::embedded()
            .apply_batch(&mut catalog, &files, 1, &mut later, &mut report)
            .await;
        assert!(later.is_empty());
        assert_eq!(
            &catalog.events[..7],
            ["a", "extra", "b", "c", "wait a", "wait b", "wait c"]
        );
        if fail.is_some() {
            assert!(result.is_err());
            assert_eq!(report.applied, 0);
            assert_eq!(catalog.events.len(), 7);
        } else {
            result.unwrap();
            assert_eq!(report.applied, 4);
            assert_eq!(
                &catalog.events[7..],
                ["record a", "record extra", "record b", "record c"]
            );
        }
    }
}
