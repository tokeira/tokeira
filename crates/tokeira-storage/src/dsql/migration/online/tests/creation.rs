//! A creation stops after any statement or record, and a process of an earlier release
//! starts on what it left.

use super::*;
use crate::dsql::migration::{
    AsyncIndexSpec, BatchSession, CreationSession, IndexJob, IndexSession, MigrationAttemptError,
    MigrationSession,
};

/// What a migration has reached in the database when the session ends.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Stop {
    Built(u32),
    Recorded(u32),
}

/// A database that was empty. Its session can end with the answer to a statement.
#[derive(Default)]
struct NewStore {
    store: Store,
    /// The markers that a release since 0.10.0 asks for are complete.
    markers: bool,
    ends_after: Option<Stop>,
}

impl NewStore {
    fn answer(&self, reached: Stop) -> Result<(), sqlx::Error> {
        if self.ends_after == Some(reached) {
            return Err(sqlx::Error::Io(std::io::ErrorKind::ConnectionReset.into()));
        }
        Ok(())
    }

    fn record(&mut self, migration: &MigrationFile) {
        let recorded = &mut self.store.observed.applied_migrations;
        if recorded.len() < migration.version as usize {
            recorded.push(row(migration));
        }
        assert_eq!(
            recorded[migration.version as usize - 1],
            row(migration),
            "the versions are recorded in order"
        );
    }

    fn opened_by(&self, release: &SchemaCompatibilityContract) -> bool {
        matches!(
            decision_on(release, &self.store.observed),
            SchemaDecision::Compatible { .. }
        )
    }

    fn versions(&self) -> usize {
        self.store.observed.applied_migrations.len()
    }
}

#[async_trait::async_trait]
impl MigrationSession for NewStore {
    type Error = sqlx::Error;

    async fn attempt(
        &mut self,
        file: &MigrationFile,
        captures_job: bool,
    ) -> Result<Option<String>, MigrationAttemptError<sqlx::Error>> {
        self.store.executed.insert(file.version);
        self.answer(Stop::Built(file.version))
            .map_err(MigrationAttemptError::Commit)?;
        Ok(captures_job.then(|| file.name.clone()))
    }

    fn is_retryable(_: &sqlx::Error) -> bool {
        false
    }
}

impl IndexSession for NewStore {
    async fn completed(&mut self, _: &str) -> Result<bool, sqlx::Error> {
        Ok(true)
    }
    async fn failure_details(&mut self, _: &str) -> Result<String, sqlx::Error> {
        unreachable!()
    }
    async fn latest_job(&mut self, _: &AsyncIndexSpec) -> Result<Option<IndexJob>, sqlx::Error> {
        unreachable!()
    }
    async fn index_is_valid(&mut self, _: &AsyncIndexSpec) -> Result<bool, sqlx::Error> {
        Ok(true)
    }
}

impl CreationSession for NewStore {
    async fn record_alone(&mut self, migration: &MigrationFile) -> Result<(), Error> {
        self.record(migration);
        Ok(self.answer(Stop::Recorded(migration.version))?)
    }

    async fn attempt(&mut self, built: &[&MigrationFile], _: u32) -> Result<bool, Error> {
        if self.store.observed.served {
            return Ok(false);
        }
        for migration in built {
            assert!(self.store.executed.contains(&migration.version));
            self.record(migration);
        }
        self.markers = true;
        let last = built.last().expect("something to record");
        self.answer(Stop::Recorded(last.version))?;
        Ok(true)
    }
}

impl BatchSession for NewStore {
    async fn applied(&mut self, migration: &MigrationFile) -> anyhow::Result<bool> {
        Ok(self.versions() >= migration.version as usize)
    }

    async fn prepare_remaining(&mut self, _: &MigrationRunner) -> Result<Option<u32>, Error> {
        let model = Rc::new(RefCell::new(std::mem::take(&mut self.store)));
        let prepared = process(model.clone()).await;
        self.store = model.take();
        Ok(Some(prepared?.current))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Between {
    Nobody,
    /// It takes shards if it finds its schema, and completes its markers itself.
    V0_9_1,
    /// A node of 0.10.0 with a listener leaves the creation to a command.
    V0_10_0,
    /// An embedded engine of 0.10.0 finishes a creation up to its own schema.
    Embedded0_10_0,
}

impl Between {
    /// Start one process and end it. Returns the version it served, if it did.
    fn runs_on(self, new: &mut NewStore, files: &[MigrationFile]) -> Option<u32> {
        let release = match self {
            Self::Nobody => return None,
            Self::V0_9_1 => previous(),
            Self::V0_10_0 | Self::Embedded0_10_0 => v0_10_0(),
        };
        if self == Self::Embedded0_10_0 && !new.opened_by(&release) {
            for file in &files[..release.target_version as usize] {
                new.store.executed.insert(file.version);
                new.record(file);
            }
            new.markers = true;
        }
        if !new.opened_by(&release) {
            return None;
        }
        new.markers |= self == Self::V0_9_1;
        assert!(
            new.markers,
            "{} serves a store that no release opens again",
            release.tokeira_release
        );
        new.store.observed.served = true;
        Some(release.target_version)
    }
}

#[tokio::test]
async fn an_interrupted_creation_strands_no_earlier_release() {
    let runner = MigrationRunner::embedded();
    let files = runner.discover().unwrap();
    let stops = files
        .iter()
        .flat_map(|file| [Stop::Built(file.version), Stop::Recorded(file.version)]);
    for stop in stops {
        for between in [
            Between::Nobody,
            Between::V0_9_1,
            Between::V0_10_0,
            Between::Embedded0_10_0,
        ] {
            let case = format!("stopped after {stop:?}, then {between:?}");
            let mut new = NewStore {
                ends_after: Some(stop),
                ..Default::default()
            };
            let created = runner.create(&mut new, 8).await;
            match stop {
                Stop::Built(version) => {
                    assert!(created.is_err(), "{case}");
                    assert!(new.versions() < version as usize, "{case}");
                }
                // A version that waits for the last one has no moment of its own.
                Stop::Recorded(_) if created.is_ok() => assert!(new.markers, "{case}"),
                Stop::Recorded(version) => {
                    assert_eq!(new.versions(), version as usize, "{case}");
                }
            }

            let served = between.runs_on(&mut new, &files);
            let found = new.versions();
            new.ends_after = None;
            let report = runner.create(&mut new, 8).await.expect(&case);
            assert_eq!(report.prepared_at, served, "{case}");
            assert!(new.markers, "{case}");
            if served.is_some() {
                // The process may start again until the first shard moves.
                assert_eq!((report.applied, new.versions()), (0, found), "{case}");
                let prepared = &new.store.observed.prepared_migrations;
                assert!(
                    prepared
                        .iter()
                        .eq(&files[found..].iter().map(row).collect::<Vec<_>>())
                );
            } else {
                assert_eq!(report.applied, files.len() - found, "{case}");
                assert_eq!(new.versions(), files.len(), "{case}");
            }
        }
    }
}
