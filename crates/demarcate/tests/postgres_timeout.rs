use std::sync::Arc;
use std::time::{Duration, Instant};

use demarcate::postgres::{TransactionalPool, manager};
use demarcate::{TransactionError, TransactionManagerRegistry, testing, transactional};

#[derive(Debug)]
#[allow(dead_code)]
enum Error {
    Transaction(TransactionError),
    Sql(sqlx::Error),
    Rejected,
}

impl From<TransactionError> for Error {
    fn from(error: TransactionError) -> Self {
        Self::Transaction(error)
    }
}

impl From<sqlx::Error> for Error {
    fn from(error: sqlx::Error) -> Self {
        Self::Sql(error)
    }
}

struct Service {
    pool: TransactionalPool,
}

impl Service {
    async fn limit(&self) -> Result<Duration, Error> {
        let millis: i64 =
            sqlx::query_scalar("select setting::bigint from pg_settings where name = 'statement_timeout'")
                .fetch_one(&self.pool)
                .await?;
        Ok(Duration::from_millis(millis as u64))
    }

    async fn run(&self, statement: &'static str) -> Result<(), Error> {
        sqlx::query(statement).execute(&self.pool).await?;
        Ok(())
    }

    #[transactional(timeout = 30)]
    async fn limits_of_a_short_transaction(&self) -> Result<[Duration; 2], Error> {
        let first = self.limit().await?;
        tokio::time::sleep(Duration::from_millis(50)).await;
        Ok([first, self.limit().await?])
    }

    #[transactional(timeout = 2)]
    async fn limits_past_half_of_the_timeout(&self) -> Result<[Duration; 2], Error> {
        let first = self.limit().await?;
        tokio::time::sleep(Duration::from_millis(1200)).await;
        Ok([first, self.limit().await?])
    }

    #[transactional(timeout = 1)]
    async fn sleep(&self) -> Result<(), Error> {
        self.run("select pg_sleep(10)").await
    }

    #[transactional(timeout = 30)]
    async fn limit_after_a_nested_call_that_set_it(&self) -> Result<Duration, Error> {
        assert!(matches!(self.nested().await, Err(Error::Rejected)));
        self.limit().await
    }

    #[transactional(propagation = Nested)]
    async fn nested(&self) -> Result<(), Error> {
        assert!(!self.limit().await?.is_zero());
        Err(Error::Rejected)
    }

    #[transactional(timeout = 30)]
    async fn recover_with_sql(&self) -> Result<Duration, Error> {
        self.run("savepoint mine").await?;
        assert!(matches!(self.run("select 1 / 0").await, Err(Error::Sql(sqlx::Error::Database(_)))));
        self.run("rollback to savepoint mine").await?;
        self.limit().await
    }

    #[transactional(timeout = 2)]
    async fn recover_with_sql_when_a_new_limit_is_due(&self) -> Result<Duration, Error> {
        self.run("savepoint mine").await?;
        assert!(matches!(self.run("select 1 / 0").await, Err(Error::Sql(sqlx::Error::Database(_)))));
        tokio::time::sleep(Duration::from_millis(1200)).await;
        self.run("rollback to savepoint mine").await?;
        self.limit().await
    }
}

async fn with_service<F: Future>(test: impl FnOnce(Service) -> F) -> F::Output {
    let url = std::env::var("DEMARCATE_TEST_DATABASE_URL").expect("DEMARCATE_TEST_DATABASE_URL must be set");
    let pool = TransactionalPool::new(sqlx::PgPool::connect(&url).await.unwrap());
    let registry = TransactionManagerRegistry::new();
    registry.set_default(Arc::new(manager(pool.clone())));
    testing::with_registry(Arc::new(registry), test(Service { pool })).await
}

#[tokio::test]
#[ignore = "requires PostgreSQL: set DEMARCATE_TEST_DATABASE_URL and pass --include-ignored"]
async fn a_short_transaction_sets_the_limit_once() {
    let [first, second] = with_service(|s| async move { s.limits_of_a_short_transaction().await }).await.unwrap();
    assert!(first > Duration::from_secs(15) && first <= Duration::from_secs(30), "{first:?}");
    assert_eq!(first, second);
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
async fn the_server_cancels_a_statement_that_outlives_the_limit() {
    let started = Instant::now();
    let result = with_service(|s| async move { s.sleep().await }).await;
    assert!(
        matches!(&result, Err(Error::Sql(sqlx::Error::Database(error))) if error.code().as_deref() == Some("57014")),
        "{result:?}"
    );
    assert!(started.elapsed() < Duration::from_secs(8));
}

#[tokio::test]
#[ignore = "requires PostgreSQL: set DEMARCATE_TEST_DATABASE_URL and pass --include-ignored"]
async fn a_rollback_to_a_savepoint_does_not_remove_the_limit() {
    let limit = with_service(|s| async move { s.limit_after_a_nested_call_that_set_it().await }).await.unwrap();
    assert!(!limit.is_zero() && limit <= Duration::from_secs(30), "{limit:?}");
}

#[tokio::test]
#[ignore = "requires PostgreSQL: set DEMARCATE_TEST_DATABASE_URL and pass --include-ignored"]
async fn sql_can_roll_back_to_a_savepoint_after_a_failed_statement() {
    let limit = with_service(|s| async move { s.recover_with_sql().await }).await.unwrap();
    assert!(!limit.is_zero() && limit <= Duration::from_secs(30), "{limit:?}");

    let limit = with_service(|s| async move { s.recover_with_sql_when_a_new_limit_is_due().await }).await.unwrap();
    assert!(!limit.is_zero() && limit < Duration::from_secs(1), "{limit:?}");
}
