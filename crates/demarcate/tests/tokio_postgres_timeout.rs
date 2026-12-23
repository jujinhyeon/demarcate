use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

use deadpool_postgres::{Manager, Pool};
use demarcate::tokio_postgres::{TransactionalPool, manager};
use demarcate::{TransactionError, TransactionManagerRegistry, testing, transactional};

#[derive(Debug)]
#[allow(dead_code)]
enum Error {
    Transaction(TransactionError),
    Postgres(tokio_postgres::Error),
}

impl From<TransactionError> for Error {
    fn from(error: TransactionError) -> Self {
        Self::Transaction(error)
    }
}

impl From<tokio_postgres::Error> for Error {
    fn from(error: tokio_postgres::Error) -> Self {
        Self::Postgres(error)
    }
}

struct Service {
    pool: TransactionalPool,
}

impl Service {
    async fn limit(&self) -> Result<Duration, Error> {
        let client = self.pool.client().await?;
        let row =
            client.query_one("select setting::bigint from pg_settings where name = 'statement_timeout'", &[]).await?;
        Ok(Duration::from_millis(row.get::<_, i64>(0) as u64))
    }

    async fn run(&self, statement: &str) -> Result<(), Error> {
        Ok(self.pool.client().await?.batch_execute(statement).await?)
    }

    #[transactional(timeout = 2)]
    async fn limits_past_half_of_the_timeout(&self) -> Result<[Duration; 2], Error> {
        let first = self.limit().await?;
        tokio::time::sleep(Duration::from_millis(1200)).await;
        Ok([first, self.limit().await?])
    }

    #[transactional(timeout = 2)]
    async fn limit_after_a_refused_one(&self) -> Result<Duration, Error> {
        self.run("savepoint mine").await?;
        assert!(matches!(self.run("select 1 / 0").await, Err(Error::Postgres(_))));
        tokio::time::sleep(Duration::from_millis(1200)).await;
        assert!(matches!(self.run("rollback to savepoint mine").await, Err(Error::Transaction(_))));
        self.run("rollback to savepoint mine").await?;
        self.limit().await
    }
}

async fn with_service<F: Future>(test: impl FnOnce(Service) -> F) -> F::Output {
    let url = std::env::var("DEMARCATE_TEST_DATABASE_URL").expect("DEMARCATE_TEST_DATABASE_URL must be set");
    let config = tokio_postgres::Config::from_str(&url).unwrap();
    let pool =
        TransactionalPool::new(Pool::builder(Manager::new(config, tokio_postgres::NoTls)).max_size(1).build().unwrap());
    let registry = TransactionManagerRegistry::new();
    registry.set_default(Arc::new(manager(pool.clone())));
    testing::with_registry(Arc::new(registry), test(Service { pool })).await
}

#[tokio::test]
#[ignore = "requires PostgreSQL: set DEMARCATE_TEST_DATABASE_URL and pass --include-ignored"]
async fn the_limit_is_set_again_when_less_than_half_of_it_remains() {
    let [first, second] = with_service(|s| async move { s.limits_past_half_of_the_timeout().await }).await.unwrap();
    assert!(first > Duration::from_secs(1), "{first:?}");
    assert!(!second.is_zero() && second < Duration::from_secs(1), "{second:?}");
}

#[tokio::test]
#[ignore = "requires PostgreSQL: set DEMARCATE_TEST_DATABASE_URL and pass --include-ignored"]
async fn the_limit_is_set_again_after_the_server_refused_one() {
    let limit = with_service(|s| async move { s.limit_after_a_refused_one().await }).await.unwrap();
    assert!(!limit.is_zero() && limit < Duration::from_secs(1), "{limit:?}");
}
