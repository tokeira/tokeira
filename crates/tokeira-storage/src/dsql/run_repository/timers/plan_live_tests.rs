//! What a look at a shard's timers reads on a live cluster.
//!
//! The table has 4,002 timers of two shards, a second apart in each, and 2,000 of them are the
//! shard's. A look asks for those that are due and for the time of the next one. However many
//! wait on either side of its time, it may read only a page and one more.

use sqlx::{Arguments as _, postgres::PgArguments};
use time::Duration;

use super::*;
use crate::dsql::{
    look_plan_tests::{NextPart, NextTime, check_pages},
    run_repository::bulk_write_tests::Fixture,
};

/// Two shards that no other live test uses.
const HOME: ShardId = ShardId(700_004);
const OTHER: ShardId = ShardId(700_005);

const TIMERS: i64 = 2_000;
const LIMIT: usize = 100;

fn at(second: i64) -> OffsetDateTime {
    OffsetDateTime::UNIX_EPOCH + Duration::seconds(second)
}

#[tokio::test]
#[ignore = "requires an ephemeral DSQL cluster selected by TOKEIRA_DSQL_TEST_DATABASE_URL"]
async fn a_look_at_timers_reads_few_rows_however_many_wait() -> Result<()> {
    let fixture = Fixture::connect().await?;
    let fixture = fixture.context("TOKEIRA_DSQL_TEST_DATABASE_URL selects no cluster")?;
    // The other shard's timers come half a second earlier, and one is left when all of this
    // shard's are due. So a look that isn't bound to its shard would find another next time.
    let earlier = |second| at(second) - Duration::milliseconds(500);
    let own = (0..TIMERS).map(|second| (HOME, at(second)));
    let others = (0..TIMERS + 2).map(|second| (OTHER, earlier(second)));
    let rows: Vec<_> = own.chain(others).collect();
    for rows in rows.chunks(500) {
        let mut insert = sqlx::QueryBuilder::<sqlx::Postgres>::new(
            "INSERT INTO timer_bucket (shard_id, fire_at, run_key, timer_id, timer_data) ",
        );
        insert.push_values(rows, |mut values, (home, fire_at)| {
            values
                .push_bind(DsqlRunRepository::shard_id_to_uuid(*home))
                .push_bind(*fire_at)
                .push_bind(Uuid::new_v4())
                .push_bind("planned")
                .push_bind(vec![0_u8; 64]);
        });
        insert.build().execute(&fixture.pool).await?;
    }

    // The last second that is over, how many a look finds, and when the next one is due, unless
    // that is too far ahead.
    let looks = [
        ("long before the first timer", -600, 0, None),
        ("before the first timer", -1, 0, Some(0)),
        ("with few due", 9, 10, Some(10)),
        ("with many due and many to come", 999, LIMIT, Some(1_000)),
        ("behind the last timer", TIMERS, LIMIT, None),
    ];
    let repo = fixture.store.run_repository();
    for (place, now, found, next) in looks {
        let look = repo.list_due_timers_for_shard(HOME, at(now), None, LIMIT);
        let look = look.await?;
        assert_eq!(look.found.len(), found, "{place}");
        assert_eq!(look.next, next.map(at), "{place}");
    }

    check_pages(&fixture.pool, "ANALYZE timer_bucket", LIMIT, &|| {
        let page = |(place, now, _, next): (_, _, _, Option<i64>)| {
            let mut arguments = PgArguments::default();
            let bound = arguments
                .add(DsqlRunRepository::shard_id_to_uuid(HOME))
                .and_then(|()| arguments.add(at(now)))
                .and_then(|()| arguments.add(LIMIT as i64))
                .and_then(|()| arguments.add(look_ahead(at(now))));
            bound.expect("the arguments of a look can be encoded");
            let query = sqlx::QueryBuilder::with_arguments(FIRST_DUE_TIMERS, arguments);
            // Both begin with the shard and the time, so one entry of either has it.
            let next = NextTime {
                indexes: &["idx_timer_bucket_shard_fire", "timer_bucket_pkey"],
                column: "fire_at",
                parts: vec![NextPart {
                    place: vec!["shard_id = ".to_owned()],
                    finds: next.is_some(),
                }],
            };
            (place, query, Some(next))
        };
        looks.map(page).into()
    })
    .await
}
