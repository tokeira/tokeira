//! The DSQL cluster's connection limit, read from Service Quotas.
//!
//! DSQL limits the connections a cluster holds at once (10,000 unless raised).
//! The quota can be raised for the account in a Region, or for one cluster,
//! so the engine reads it rather than assuming it, and the ledger's fleet
//! ceiling follows what it reads.
//!
//! A read is up to two `GetServiceQuota` calls for service `dsql`, quota
//! `L-AA07A0EE`:
//!
//! 1. For the account. This always comes first, because its answer's quota ARN
//!    names the partition and the account, so the engine needs no other
//!    permission to find either.
//! 2. For the cluster, passing the cluster's ARN as the context. A value is
//!    the cluster's own; `NoSuchResourceException` means the cluster has none,
//!    and the account's value applies.
//!
//! Any other failure fails the whole read, and the ledger keeps the last value
//! it read (or DSQL's published default before any read succeeds). A failed
//! cluster call does not fall back to the account's value: a cluster can carry
//! a value of its own, and using the account's in its place could move the
//! ceiling the wrong way.

use std::{fmt, sync::Arc, time::Duration};

use async_trait::async_trait;
use aws_config::BehaviorVersion;
use aws_sdk_servicequotas::{
    Client, config::Region, error::DisplayErrorContext,
    operation::get_service_quota::GetServiceQuotaError, types::ServiceQuota,
};
use rand::Rng;

use super::ledger::policy::count::LimitSource;
#[cfg(test)]
use super::ledger::policy::count::PUBLISHED_LIMIT;

/// DSQL's service code in Service Quotas.
const SERVICE_CODE: &str = "dsql";
/// The quota "Maximum connections per cluster".
pub(crate) const QUOTA_CODE: &str = "L-AA07A0EE";

/// How often each node reads the quota: a raised quota takes effect within
/// minutes, and the fleet's reads stay far below the API's rate.
pub(crate) const QUOTA_READ_INTERVAL: Duration = Duration::from_secs(600);

/// The time until a node's next read: `QUOTA_READ_INTERVAL`, give or take a
/// tenth, so the nodes of a fleet started together spread their reads.
pub(crate) fn next_read_in(rng: &mut impl Rng) -> Duration {
    let interval = QUOTA_READ_INTERVAL.as_millis() as u64;
    let spread = interval / 10;
    Duration::from_millis(rng.gen_range(interval - spread..=interval + spread))
}

/// A quota read that did not complete.
#[derive(Debug, thiserror::Error)]
pub(crate) enum QuotaReadError {
    /// A call failed: no permission, throttling, or the service out of reach.
    #[error(
        "Service Quotas did not answer the read of the {scope} value of DSQL quota {QUOTA_CODE}: {reason}"
    )]
    Call { scope: &'static str, reason: String },
    /// A call answered with something the engine cannot use.
    #[error("Service Quotas answered the read of DSQL quota {QUOTA_CODE} with {answer}")]
    Answer { answer: String },
    /// The endpoint does not start with a cluster identifier.
    #[error("the DSQL endpoint {endpoint} does not start with a cluster identifier")]
    Endpoint { endpoint: String },
}

/// Where the cluster connection limit comes from.
#[async_trait]
pub(crate) trait QuotaReader: fmt::Debug + Send + Sync {
    /// The cluster connection limit for the cluster at `endpoint`, and where
    /// it came from.
    async fn read(&self, endpoint: &str) -> Result<(u32, LimitSource), QuotaReadError>;
}

/// One `GetServiceQuota` answer: the quota's value and its ARN.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct QuotaAnswer {
    pub(crate) value: f64,
    pub(crate) arn: String,
}

/// The reader's two calls, apart from how they are made, so tests feed it
/// recorded answers.
#[async_trait]
pub(crate) trait QuotaCalls: fmt::Debug + Send + Sync {
    /// The account's value in the client's Region.
    async fn account(&self) -> Result<QuotaAnswer, QuotaReadError>;
    /// The cluster's own value, or `None` when it has none.
    async fn cluster(&self, cluster_arn: &str) -> Result<Option<QuotaAnswer>, QuotaReadError>;
}

/// The two calls through the Service Quotas API.
#[derive(Clone, Debug)]
struct ServiceQuotasCalls {
    client: Client,
}

#[async_trait]
impl QuotaCalls for ServiceQuotasCalls {
    async fn account(&self) -> Result<QuotaAnswer, QuotaReadError> {
        let output = self
            .client
            .get_service_quota()
            .service_code(SERVICE_CODE)
            .quota_code(QUOTA_CODE)
            .send()
            .await
            .map_err(|error| QuotaReadError::Call {
                scope: "account",
                reason: DisplayErrorContext(error).to_string(),
            })?;
        answer(output.quota())
    }

    async fn cluster(&self, cluster_arn: &str) -> Result<Option<QuotaAnswer>, QuotaReadError> {
        let result = self
            .client
            .get_service_quota()
            .service_code(SERVICE_CODE)
            .quota_code(QUOTA_CODE)
            .context_id(cluster_arn)
            .send()
            .await;
        match result {
            Ok(output) => answer(output.quota()).map(Some),
            Err(error)
                if matches!(
                    error.as_service_error(),
                    Some(GetServiceQuotaError::NoSuchResourceException(_))
                ) =>
            {
                Ok(None)
            }
            Err(error) => Err(QuotaReadError::Call {
                scope: "cluster",
                reason: DisplayErrorContext(error).to_string(),
            }),
        }
    }
}

fn answer(quota: Option<&ServiceQuota>) -> Result<QuotaAnswer, QuotaReadError> {
    let quota = quota.ok_or_else(|| QuotaReadError::Answer {
        answer: "no quota".to_owned(),
    })?;
    match (quota.value(), quota.quota_arn()) {
        (Some(value), Some(arn)) => Ok(QuotaAnswer {
            value,
            arn: arn.to_owned(),
        }),
        _ => Err(QuotaReadError::Answer {
            answer: "a quota without a value or an ARN".to_owned(),
        }),
    }
}

/// The quota reader a fleet uses: the Service Quotas API, in the cluster's
/// Region.
#[derive(Debug)]
pub(crate) struct ServiceQuotasReader {
    calls: Arc<dyn QuotaCalls>,
    region: String,
}

impl ServiceQuotasReader {
    /// The reader over `client`, which must be configured for `region`, the
    /// cluster's Region: quotas are per Region.
    pub(crate) fn new(client: Client, region: impl Into<String>) -> Self {
        Self::with_calls(Arc::new(ServiceQuotasCalls { client }), region)
    }

    pub(crate) fn with_calls(calls: Arc<dyn QuotaCalls>, region: impl Into<String>) -> Self {
        Self {
            calls,
            region: region.into(),
        }
    }

    /// The reader over the default credentials chain in `region`, the
    /// cluster's: the chain the engine's connections sign their IAM tokens
    /// with, and the one `tokeirad` builds its DynamoDB client from.
    pub(crate) async fn from_default_chain(region: &str) -> Self {
        let config = aws_config::defaults(BehaviorVersion::latest())
            .region(Region::new(region.to_owned()))
            .load()
            .await;
        Self::new(Client::new(&config), region)
    }
}

/// DSQL's published limit, for a ledger with no AWS account behind it, as the
/// fleet simulations read it.
#[cfg(test)]
#[derive(Debug)]
pub(crate) struct PublishedQuota;

#[cfg(test)]
#[async_trait]
impl QuotaReader for PublishedQuota {
    async fn read(&self, _endpoint: &str) -> Result<(u32, LimitSource), QuotaReadError> {
        Ok((PUBLISHED_LIMIT, LimitSource::Default))
    }
}

/// The connection limit a test's ledger reads.
///
/// Every test process books from a ledger of its own in memory, while the
/// processes of one run share a single test cluster. At DSQL's published limit
/// each would fill towards nine thousand connections, and together they would
/// pass the cluster's limit. A limit of 50 gives each a fleet ceiling of 45,
/// about what a test pool held before its share was learned from the fleet.
#[cfg(any(test, feature = "dsql-integration", feature = "test-support"))]
pub(crate) const TEST_CONNECTION_LIMIT: u32 = 50;

/// [`TEST_CONNECTION_LIMIT`], as a quota reader.
#[cfg(any(test, feature = "dsql-integration"))]
#[derive(Debug)]
pub(crate) struct TestQuota;

#[cfg(any(test, feature = "dsql-integration"))]
#[async_trait]
impl QuotaReader for TestQuota {
    async fn read(&self, _endpoint: &str) -> Result<(u32, LimitSource), QuotaReadError> {
        Ok((TEST_CONNECTION_LIMIT, LimitSource::Default))
    }
}

#[async_trait]
impl QuotaReader for ServiceQuotasReader {
    async fn read(&self, endpoint: &str) -> Result<(u32, LimitSource), QuotaReadError> {
        let cluster = cluster_of(endpoint)?;
        let account = self.calls.account().await?;
        let cluster_arn = cluster_arn(&account.arn, &self.region, cluster)?;
        match self.calls.cluster(&cluster_arn).await? {
            Some(own) => Ok((limit_of(own.value)?, LimitSource::Cluster)),
            None => Ok((limit_of(account.value)?, LimitSource::Account)),
        }
    }
}

/// The cluster identifier an endpoint names: its first label.
fn cluster_of(endpoint: &str) -> Result<&str, QuotaReadError> {
    endpoint
        .split('.')
        .next()
        .filter(|label| !label.is_empty())
        .ok_or_else(|| QuotaReadError::Endpoint {
            endpoint: endpoint.to_owned(),
        })
}

/// The ARN of `cluster` in `region`, in the partition and account that the
/// account's quota ARN names.
fn cluster_arn(account_arn: &str, region: &str, cluster: &str) -> Result<String, QuotaReadError> {
    let (partition, account_id) = partition_and_account(account_arn)?;
    Ok(format!(
        "arn:{partition}:dsql:{region}:{account_id}:cluster/{cluster}"
    ))
}

/// The partition and account an ARN names: its second and fifth fields.
fn partition_and_account(arn: &str) -> Result<(&str, &str), QuotaReadError> {
    let fields: Vec<&str> = arn.split(':').collect();
    match fields.as_slice() {
        ["arn", partition, _, _, account, ..]
            if !partition.is_empty()
                && !account.is_empty()
                && account.bytes().all(|byte| byte.is_ascii_digit()) =>
        {
            Ok((partition, account))
        }
        _ => Err(QuotaReadError::Answer {
            answer: format!("a quota ARN the engine cannot read ({arn})"),
        }),
    }
}

/// A quota value as a connection limit: a whole number, at least one.
fn limit_of(value: f64) -> Result<u32, QuotaReadError> {
    if !value.is_finite() || value < 1.0 {
        return Err(QuotaReadError::Answer {
            answer: format!("a limit of {value}"),
        });
    }
    Ok(value.round().min(f64::from(u32::MAX)) as u32)
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use rand::{SeedableRng, rngs::StdRng};

    use super::*;
    use crate::dsql::ledger::policy::count::{
        CEILING_RECOVERY_US, CountField, CountItem, LimitInUse, ceiling_target,
        plan_ceiling_recovery, plan_create, plan_limit,
    };

    const ACCOUNT_ARN: &str = "arn:aws-cn:servicequotas:cn-north-1:123456789012:dsql/L-AA07A0EE";

    /// Recorded answers, and the calls made, in order.
    #[derive(Debug)]
    struct Recorded {
        account: Result<f64, &'static str>,
        cluster: Result<Option<f64>, &'static str>,
        calls: Mutex<Vec<String>>,
    }

    impl Recorded {
        fn new(
            account: Result<f64, &'static str>,
            cluster: Result<Option<f64>, &'static str>,
        ) -> Arc<Self> {
            Arc::new(Self {
                account,
                cluster,
                calls: Mutex::new(Vec::new()),
            })
        }

        fn calls(&self) -> Vec<String> {
            self.calls.lock().unwrap().clone()
        }
    }

    fn failed(reason: &str) -> QuotaReadError {
        QuotaReadError::Call {
            scope: "recorded",
            reason: reason.to_owned(),
        }
    }

    #[async_trait]
    impl QuotaCalls for Recorded {
        async fn account(&self) -> Result<QuotaAnswer, QuotaReadError> {
            self.calls.lock().unwrap().push("account".to_owned());
            self.account
                .map(|value| QuotaAnswer {
                    value,
                    arn: ACCOUNT_ARN.to_owned(),
                })
                .map_err(failed)
        }

        async fn cluster(&self, cluster_arn: &str) -> Result<Option<QuotaAnswer>, QuotaReadError> {
            self.calls.lock().unwrap().push(cluster_arn.to_owned());
            self.cluster
                .map(|value| {
                    value.map(|value| QuotaAnswer {
                        value,
                        arn: format!("{ACCOUNT_ARN}/{cluster_arn}"),
                    })
                })
                .map_err(failed)
        }
    }

    fn reader(calls: &Arc<Recorded>) -> ServiceQuotasReader {
        ServiceQuotasReader::with_calls(Arc::clone(calls) as Arc<dyn QuotaCalls>, "cn-north-1")
    }

    const ENDPOINT: &str = "abc123.dsql.cn-north-1.on.amazonwebservices.com.cn";

    #[tokio::test]
    async fn the_account_is_read_first_and_its_arn_names_the_clusters() {
        let calls = Recorded::new(Ok(10_000.0), Ok(Some(12_000.0)));
        let read = reader(&calls).read(ENDPOINT).await.unwrap();
        assert_eq!(read, (12_000, LimitSource::Cluster));
        assert_eq!(
            calls.calls(),
            [
                "account",
                "arn:aws-cn:dsql:cn-north-1:123456789012:cluster/abc123"
            ]
        );
    }

    #[tokio::test]
    async fn a_cluster_with_no_value_of_its_own_gives_the_accounts() {
        let calls = Recorded::new(Ok(11_000.0), Ok(None));
        let read = reader(&calls).read(ENDPOINT).await.unwrap();
        assert_eq!(read, (11_000, LimitSource::Account));
    }

    #[tokio::test]
    async fn a_failed_call_fails_the_read_and_the_last_value_stays() {
        let mut in_use = LimitInUse::default();
        assert_eq!(
            (in_use.limit(), in_use.source()),
            (10_000, LimitSource::Default),
            "before any read, the published default"
        );
        let read = reader(&Recorded::new(Ok(10_000.0), Ok(Some(12_000.0))))
            .read(ENDPOINT)
            .await
            .ok();
        assert!(!in_use.record(read));

        // A cluster call that fails does not fall back to the account's value.
        let cluster_fails = Recorded::new(Ok(10_000.0), Err("throttled"));
        let read = reader(&cluster_fails).read(ENDPOINT).await;
        assert!(matches!(read, Err(QuotaReadError::Call { .. })));
        assert!(in_use.record(read.ok()), "the first failure warns");

        let account_fails = Recorded::new(Err("access denied"), Ok(Some(12_000.0)));
        let read = reader(&account_fails).read(ENDPOINT).await;
        assert_eq!(
            account_fails.calls(),
            ["account"],
            "no cluster call without the account's ARN"
        );
        assert!(!in_use.record(read.ok()), "a run of failures warns once");
        assert_eq!(
            (in_use.limit(), in_use.source()),
            (12_000, LimitSource::Cluster)
        );
    }

    #[tokio::test]
    async fn an_answer_the_engine_cannot_use_fails_the_read() {
        for value in [0.0, -5.0, f64::NAN] {
            let calls = Recorded::new(Ok(value), Ok(None));
            assert!(matches!(
                reader(&calls).read(ENDPOINT).await,
                Err(QuotaReadError::Answer { .. })
            ));
        }
        let calls = Recorded::new(Ok(10_000.0), Ok(None));
        assert!(matches!(
            reader(&calls).read(".dsql.cn-north-1.on.aws").await,
            Err(QuotaReadError::Endpoint { .. })
        ));
        assert!(calls.calls().is_empty());
        assert!(partition_and_account("arn:aws:servicequotas:us-west-2::dsql/L-AA07A0EE").is_err());
    }

    #[test]
    fn a_differing_read_moves_the_limit_and_the_ceiling_follows_it() {
        let now = 1_800_000_000_000_000;
        let mut item = CountItem::default();
        assert!(plan_create(10_000, LimitSource::Default, 0, now).apply(&mut item));
        assert_eq!(plan_limit(&item, 10_000, LimitSource::Default, now), None);

        // Raised: the limit and source change now, conditional on the limit
        // read there; the ceiling rises a step at a time.
        let raised = plan_limit(&item, 20_000, LimitSource::Cluster, now).unwrap();
        let mut raced = item.clone();
        raced.set(CountField::Limit, 15_000);
        assert!(
            !raised.clone().apply(&mut raced),
            "another node moved the limit first"
        );
        assert!(raised.apply(&mut item));
        assert_eq!(item.get(CountField::Limit), 20_000);
        assert_eq!(
            item.get(CountField::LimitSource),
            LimitSource::Cluster.raw()
        );
        assert_eq!(item.get(CountField::Ceiling), 9_000);
        let mut at = now;
        let mut steps = 0;
        while item.get(CountField::Ceiling) < ceiling_target(20_000) {
            at += CEILING_RECOVERY_US;
            let step = plan_ceiling_recovery(&item, at).unwrap();
            assert!(step.apply(&mut item));
            steps += 1;
        }
        assert_eq!(item.get(CountField::Ceiling), 18_000);
        assert_eq!(steps, 9, "a twentieth of the limit a step");

        // Lowered: the ceiling falls to its new target at once.
        let lowered = plan_limit(&item, 5_000, LimitSource::Account, at).unwrap();
        assert!(lowered.apply(&mut item));
        assert_eq!(item.get(CountField::Ceiling), ceiling_target(5_000));
        assert_eq!(
            item.get(CountField::Unallocated),
            ceiling_target(5_000),
            "unallocated falls with the ceiling"
        );
    }

    #[test]
    fn reads_come_every_interval_within_its_jitter() {
        let mut rng = StdRng::seed_from_u64(7);
        let low = QUOTA_READ_INTERVAL - QUOTA_READ_INTERVAL / 10;
        let high = QUOTA_READ_INTERVAL + QUOTA_READ_INTERVAL / 10;
        let draws: Vec<Duration> = (0..1_000).map(|_| next_read_in(&mut rng)).collect();
        assert!(draws.iter().all(|draw| (low..=high).contains(draw)));
        assert!(draws.iter().any(|draw| *draw < QUOTA_READ_INTERVAL));
        assert!(draws.iter().any(|draw| *draw > QUOTA_READ_INTERVAL));
    }
}

/// The reader against a real account. Needs `TOKEIRA_DSQL_TEST_ENDPOINT`,
/// `TOKEIRA_DSQL_TEST_REGION` and credentials allowed
/// `servicequotas:GetServiceQuota`; an unset gate returns without calling.
/// Nothing here touches the cluster itself, so any cluster will do. The test
/// prints values and sources only, never an ARN, which names the account.
#[cfg(all(test, feature = "dsql-integration"))]
#[allow(clippy::print_stderr)] // A live test reports what the account answered.
mod live_tests {
    use super::*;

    #[tokio::test]
    async fn connection_live_quota_reads_the_account_and_then_the_cluster() {
        let (Ok(endpoint), Ok(region)) = (
            std::env::var("TOKEIRA_DSQL_TEST_ENDPOINT"),
            std::env::var("TOKEIRA_DSQL_TEST_REGION"),
        ) else {
            return;
        };
        let config = aws_config::defaults(BehaviorVersion::latest())
            .region(Region::new(region.clone()))
            .load()
            .await;
        let calls = ServiceQuotasCalls {
            client: Client::new(&config),
        };

        // The account's value, under the ARN of this Region's DSQL quota.
        let account = calls.account().await.unwrap();
        let account_limit = limit_of(account.value).unwrap();
        let fields: Vec<&str> = account.arn.split(':').collect();
        assert!(fields.get(2) == Some(&"servicequotas"));
        assert!(fields.get(3) == Some(&region.as_str()));
        assert!(
            account
                .arn
                .ends_with(&format!(":{SERVICE_CODE}/{QUOTA_CODE}"))
        );

        // The cluster's own value, or `NoSuchResourceException` when it has
        // none: either answer is `Ok`, and any other failure fails the test.
        let cluster = cluster_of(&endpoint).unwrap();
        let own = calls
            .cluster(&cluster_arn(&account.arn, &region, cluster).unwrap())
            .await
            .unwrap();

        // The reader makes the same two calls and takes the cluster's value
        // where there is one.
        let read = ServiceQuotasReader::new(Client::new(&config), region)
            .read(&endpoint)
            .await
            .unwrap();
        let expected = match &own {
            Some(own) => (limit_of(own.value).unwrap(), LimitSource::Cluster),
            None => (account_limit, LimitSource::Account),
        };
        assert_eq!(read, expected);
        eprintln!(
            "quota: the account's limit is {account_limit}; the cluster {}; the reader read {} \
             from the {:?}",
            match &own {
                Some(own) => format!("has a value of its own, {}", own.value),
                None => "has no value of its own (NoSuchResourceException)".to_owned(),
            },
            read.0,
            read.1,
        );
    }
}
