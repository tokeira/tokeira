//! The start's read in each state a store can be in, with simulated answers and
//! against a live database.

use std::{
    borrow::Cow,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};

use sqlx::error::{DatabaseError, ErrorKind};
use tracing::{Event, Level, Subscriber};
use tracing_subscriber::{Layer, layer, layer::SubscriberExt as _};

use super::*;

#[derive(Debug, thiserror::Error)]
#[error("refused with {0}")]
struct Refused(&'static str);

impl DatabaseError for Refused {
    fn message(&self) -> &str {
        "refused"
    }
    fn code(&self) -> Option<Cow<'_, str>> {
        Some(Cow::Borrowed(self.0))
    }
    fn as_error(&self) -> &(dyn std::error::Error + Send + Sync + 'static) {
        self
    }
    fn as_error_mut(&mut self) -> &mut (dyn std::error::Error + Send + Sync + 'static) {
        self
    }
    fn into_error(self: Box<Self>) -> Box<dyn std::error::Error + Send + Sync + 'static> {
        self
    }
    fn kind(&self) -> ErrorKind {
        ErrorKind::Other
    }
}

fn refused(code: &'static str) -> sqlx::Error {
    sqlx::Error::Database(Box::new(Refused(code)))
}

/// Counts the warnings logged while it is the default subscriber.
#[derive(Clone, Default)]
struct Warnings(Arc<AtomicUsize>);

impl<S: Subscriber> Layer<S> for Warnings {
    fn on_event(&self, event: &Event<'_>, _: layer::Context<'_, S>) {
        if *event.metadata().level() == Level::WARN {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }
}

/// Gives the answers in turn, and the last one again after them.
struct Answers<'a> {
    answers: &'a [Result<Option<bool>, &'static str>],
    asked: &'a mut Vec<Session>,
}

impl FinishedRead for Answers<'_> {
    async fn finished(&mut self, session: Session) -> Result<Result<Option<bool>, sqlx::Error>> {
        let answer = self.answers[self.asked.len().min(self.answers.len() - 1)];
        self.asked.push(session);
        Ok(answer.map_err(refused))
    }
}

const NO_TABLE: Result<Option<bool>, &str> = Err("42P01");
const CONFLICT: Result<Option<bool>, &str> = Err("40001");

#[tokio::test]
async fn a_start_reads_what_the_store_says() {
    use Session::{Another, Same};
    use SharedForms::{Current, Previous};
    for (label, answers, expected, sessions) in [
        ("no row", &[Ok(None)][..], Previous, &[Same][..]),
        ("a row with null", &[Ok(Some(false))], Previous, &[Same]),
        ("a finished row", &[Ok(Some(true))], Current, &[Same]),
        (
            "a conflict first",
            &[CONFLICT, Ok(Some(true))],
            Current,
            &[Same, Same],
        ),
        (
            "a session that doesn't know the table",
            &[NO_TABLE, Ok(Some(true))],
            Current,
            &[Same, Another],
        ),
        (
            "such a session, then a conflict on the next",
            &[NO_TABLE, CONFLICT, Ok(Some(true))],
            Current,
            &[Same, Another, Same],
        ),
        (
            "no table on any session",
            &[NO_TABLE],
            Previous,
            &[Same, Another, Another, Another],
        ),
        (
            "no table once the conflicts have used their retries",
            &[CONFLICT, CONFLICT, CONFLICT, NO_TABLE],
            Previous,
            &[Same, Same, Same, Same, Another, Another, Another],
        ),
        (
            "a session that knows the table after all of these",
            &[CONFLICT, CONFLICT, CONFLICT, NO_TABLE, Ok(Some(true))],
            Current,
            &[Same, Same, Same, Same, Another],
        ),
    ] {
        let warnings = Warnings::default();
        let _subscriber =
            tracing::subscriber::set_default(tracing_subscriber::registry().with(warnings.clone()));
        let mut asked = Vec::new();
        let forms = read_forms(Answers {
            answers,
            asked: &mut asked,
        })
        .await;
        assert_eq!(forms.unwrap(), expected, "{label}");
        assert_eq!(asked, sessions, "{label}");
        let warned = warnings.0.load(Ordering::Relaxed);
        let gone = answers.last() == Some(&NO_TABLE);
        assert_eq!(warned, usize::from(gone), "{label}");
    }
}

#[tokio::test]
async fn any_other_failure_stops_the_start() {
    for (label, answers, reads) in [
        ("a missing column", &[Err("42703")][..], 1),
        ("a missing permission", &[Err("42501")], 1),
        ("a conflict that outlives the retries", &[CONFLICT], 4),
        (
            "a missing permission on the next session",
            &[NO_TABLE, Err("42501")],
            2,
        ),
    ] {
        let mut asked = Vec::new();
        let forms = read_forms(Answers {
            answers,
            asked: &mut asked,
        })
        .await;
        assert!(forms.is_err(), "{label}");
        assert_eq!(asked.len(), reads, "{label}");
    }
}

#[cfg(feature = "dsql-integration")]
mod live {
    use anyhow::ensure;
    use sqlx::{ConnectOptions, PgPool, Postgres, QueryBuilder, postgres::PgConnectOptions};
    use uuid::Uuid;

    use super::*;
    use crate::{
        contract_tests::required_url,
        dsql::{
            DsqlPoolConfig, DsqlStore, MigrationRunner, schema_state_for_tests::fixture_statement,
        },
    };

    async fn answer(store: &DsqlStore) -> Result<SharedForms> {
        let handle = shared_forms_at_start(&store.connection_director_arc()).await?;
        Ok(handle.get())
    }

    /// The store connects before the table exists, as a start does that prepares
    /// the schema itself, so its pooled sessions have to notice each change.
    /// `scoped` selects the test's own schema for every statement.
    async fn unfinished_upgrade(store: &DsqlStore, scoped: &str) -> Result<()> {
        ensure!(answer(store).await? == SharedForms::Previous, "no table");
        let other = PgPool::connect(scoped).await?;
        fixture_statement(&other, async |db| {
            sqlx::query(include_str!("../../../migrations/V144__store_upgrade.sql"))
                .execute(db)
                .await
        })
        .await?;
        let version = i32::try_from(NEWEST_FORM.0)?;
        // The finished row comes first: only its answer shows that a session
        // from before the table has noticed it.
        for (label, rows, expected) in [
            (
                "a finished row",
                &[(version, true)][..],
                SharedForms::Current,
            ),
            ("no row", &[], SharedForms::Previous),
            (
                "a store that a later release created",
                &[(version + 1, true)],
                SharedForms::Current,
            ),
            (
                "an earlier version",
                &[(version - 1, true)],
                SharedForms::Previous,
            ),
            (
                "a row with null",
                &[(version, false)],
                SharedForms::Previous,
            ),
            (
                "a later upgrade that still runs",
                &[(version, true), (version + 1, false)],
                SharedForms::Current,
            ),
        ] {
            fixture_statement(&other, async |db| {
                sqlx::query("DELETE FROM store_upgrade").execute(db).await
            })
            .await?;
            for &(version, finished) in rows {
                let insert = "INSERT INTO store_upgrade (data_version, finished_at) \
                              VALUES ($1, CASE WHEN $2 THEN now() END)";
                fixture_statement(&other, async |db| {
                    sqlx::query(insert)
                        .bind(version)
                        .bind(finished)
                        .execute(db)
                        .await
                })
                .await?;
            }
            ensure!(answer(store).await? == expected, "{label}");
        }
        other.close().await;
        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires an ephemeral DSQL cluster selected by TOKEIRA_DSQL_TEST_DATABASE_URL"]
    async fn dsql_start_reads_each_state_of_an_upgrade() -> Result<()> {
        let url = required_url(std::env::var("TOKEIRA_DSQL_TEST_DATABASE_URL").ok())?;
        let schema = format!("shared_forms_{}", Uuid::new_v4().simple());
        let admin = PgPool::connect(&url).await?;
        fixture_statement(&admin, async |db| {
            QueryBuilder::<Postgres>::new("CREATE SCHEMA ")
                .push(&schema)
                .build()
                .execute(db)
                .await
        })
        .await?;
        let mut scoped = url.parse::<PgConnectOptions>()?.to_url_lossy();
        scoped
            .query_pairs_mut()
            .append_pair("options", &format!("-c search_path={schema}"));
        let store =
            DsqlStore::from_database_url_for_tests(scoped.to_string(), DsqlPoolConfig::default())
                .await?;
        let outcome = unfinished_upgrade(&store, scoped.as_str()).await;
        store.shutdown().await?;
        // Qualify every drop with the generated name.
        for (object, name) in [
            ("TABLE IF EXISTS ", format!("{schema}.store_upgrade")),
            ("SCHEMA ", schema.clone()),
        ] {
            fixture_statement(&admin, async |db| {
                QueryBuilder::<Postgres>::new("DROP ")
                    .push(object)
                    .push(&name)
                    .build()
                    .execute(db)
                    .await
            })
            .await?;
        }
        admin.close().await;
        outcome
    }

    #[tokio::test]
    #[ignore = "requires an ephemeral DSQL cluster selected by TOKEIRA_DSQL_TEST_DATABASE_URL"]
    async fn dsql_start_finds_the_end_in_a_store_this_release_created() -> Result<()> {
        let url = required_url(std::env::var("TOKEIRA_DSQL_TEST_DATABASE_URL").ok())?;
        let config = DsqlPoolConfig::default();
        let shard_count = config.shard_count;
        let store = DsqlStore::from_database_url_for_tests(&url, config).await?;
        let pool = PgPool::connect(&url).await?;
        MigrationRunner::embedded()
            .apply(&pool, shard_count)
            .await?;
        pool.close().await;
        let forms = answer(&store).await;
        store.shutdown().await?;
        ensure!(forms? == SharedForms::Current);
        Ok(())
    }
}
