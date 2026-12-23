// This file installs no manager in the global registry: some tests need a process without one.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use demarcate::sqlite::{TransactionalPool, manager};
use demarcate::{
    PlatformTransactionManager, Propagation, TransactionAttribute, TransactionError, TransactionManagerRegistry,
    TransactionTemplate, current_transaction_status, registry, synchronization, testing, transactional,
};
use futures_util::FutureExt;
use sqlx::SqlitePool;
use sqlx::sqlite::{SqliteConnectOptions, SqlitePoolOptions};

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

struct Notes {
    pool: TransactionalPool,
}

impl Notes {
    #[transactional]
    async fn add(&self, note: &str) -> Result<(), Error> {
        sqlx::query("insert into notes values($1)")
            .bind(note.to_owned())
            .execute(&self.pool.transaction_required())
            .await?;
        Ok(())
    }

    #[transactional]
    async fn reject(&self, note: &str) -> Result<(), Error> {
        self.add(note).await?;
        Err(Error::Rejected)
    }

    async fn visible(&self) -> Vec<String> {
        sqlx::query_scalar("select v from notes order by v").fetch_all(&self.pool).await.unwrap()
    }
}

#[transactional(propagation = Never)]
async fn call_a_service(answer: &str) -> Result<String, Error> {
    assert!(!synchronization::is_actual_transaction_active());
    assert!(!current_transaction_status()?.has_transaction());
    if answer.is_empty() { Err(Error::Rejected) } else { Ok(answer.to_owned()) }
}

#[transactional(propagation = Never, transaction_manager = "testing-not-registered")]
async fn call_with_an_unknown_manager() -> Result<(), Error> {
    Ok(())
}

async fn database(name: &str) -> (SqlitePool, TransactionalPool) {
    let path = std::env::temp_dir().join(format!("demarcate-testing-{name}-{}.db", std::process::id()));
    let _ = std::fs::remove_file(&path);
    let options = SqliteConnectOptions::new().filename(&path).create_if_missing(true);
    let pool = SqlitePoolOptions::new().connect_with(options).await.unwrap();
    sqlx::query("create table notes(v text)").execute(&pool).await.unwrap();
    (pool.clone(), TransactionalPool::new(pool))
}

fn registry_for(pool: &TransactionalPool) -> Arc<TransactionManagerRegistry> {
    let registry = TransactionManagerRegistry::new();
    registry.set_default(Arc::new(manager(pool.clone())));
    Arc::new(registry)
}

async fn notes(pool: &SqlitePool) -> Vec<String> {
    sqlx::query_scalar("select v from notes order by v").fetch_all(pool).await.unwrap()
}

fn is_missing_manager<T: std::fmt::Debug>(result: &Result<T, Error>) -> bool {
    matches!(result, Err(Error::Transaction(TransactionError::InvalidState(message))) if message.contains("registered"))
}

#[tokio::test]
async fn a_never_function_runs_without_a_registered_manager() {
    assert_eq!(call_a_service("found").await.unwrap(), "found");
    assert!(matches!(call_a_service("").await, Err(Error::Rejected)));
}

#[tokio::test]
async fn a_never_function_that_names_a_manager_needs_it() {
    let result = call_with_an_unknown_manager().await;
    assert!(is_missing_manager(&result), "{result:?}");
}

#[tokio::test]
async fn a_never_function_does_not_run_in_a_transaction_of_a_manager_that_is_not_registered() {
    let (_, pool) = database("never-active").await;
    let manager: Arc<dyn PlatformTransactionManager> = Arc::new(manager(pool));
    TransactionTemplate::new(manager)
        .execute(|_status| async {
            let result = call_a_service("found").await;
            assert!(is_missing_manager(&result), "{result:?}");
            Ok::<_, Error>(())
        })
        .await
        .unwrap();
}

#[tokio::test]
async fn a_function_that_needs_a_transaction_still_needs_a_manager() {
    let (raw, pool) = database("required").await;
    let result = Notes { pool }.add("a").await;
    assert!(is_missing_manager(&result), "{result:?}");
    assert!(notes(&raw).await.is_empty());
}

#[tokio::test]
async fn each_future_uses_the_registry_that_it_was_given() {
    let (first, first_pool) = database("scoped-first").await;
    let (second, second_pool) = database("scoped-second").await;
    let run = |pool: TransactionalPool, note: &'static str| {
        testing::with_registry(registry_for(&pool), async move {
            let service = Notes { pool };
            tokio::task::yield_now().await;
            service.add(note).await.unwrap();
            assert!(matches!(service.reject("dropped").await, Err(Error::Rejected)));
        })
    };

    tokio::join!(run(first_pool.clone(), "one"), run(second_pool, "two"));

    assert_eq!(notes(&first).await, ["one"]);
    assert_eq!(notes(&second).await, ["two"]);
    let outside = Notes { pool: first_pool }.add("outside").await;
    assert!(is_missing_manager(&outside), "{outside:?}");
}

#[tokio::test]
async fn an_inner_registry_replaces_the_outer_one_and_hides_its_managers() {
    let (raw, pool) = database("scoped-nested").await;
    testing::with_registry(registry_for(&pool), async {
        let service = Notes { pool: pool.clone() };
        let hidden = testing::with_registry(Arc::new(TransactionManagerRegistry::new()), service.add("hidden")).await;
        assert!(is_missing_manager(&hidden), "{hidden:?}");
        service.add("kept").await.unwrap();
    })
    .await;
    assert_eq!(notes(&raw).await, ["kept"]);
}

#[tokio::test]
async fn a_rollback_is_published_to_the_registry_of_the_future() {
    static GLOBAL: AtomicUsize = AtomicUsize::new(0);
    registry().add_rollback_listener(|event| {
        if event.function.ends_with("Notes::reject") && event.failure.contains("testing") {
            GLOBAL.fetch_add(1, Ordering::SeqCst);
        }
    });
    let (_, pool) = database("scoped-events").await;
    let scoped = registry_for(&pool);
    let count = Arc::new(AtomicUsize::new(0));
    let counted = count.clone();
    scoped.add_rollback_listener(move |_| {
        counted.fetch_add(1, Ordering::SeqCst);
    });

    let result = testing::with_registry(scoped, Notes { pool }.reject("dropped")).await;

    assert!(matches!(result, Err(Error::Rejected)));
    assert_eq!(count.load(Ordering::SeqCst), 1);
    assert_eq!(GLOBAL.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn rolled_back_returns_the_output_and_keeps_nothing() {
    let (raw, pool) = database("rolled-back").await;
    let seen = testing::with_registry(
        registry_for(&pool),
        testing::rolled_back(async {
            let service = Notes { pool: pool.clone() };
            service.add("a").await.unwrap();
            service.add("b").await.unwrap();
            service.visible().await
        }),
    )
    .await
    .unwrap();
    assert_eq!(seen, ["a", "b"]);
    assert!(notes(&raw).await.is_empty());
}

#[tokio::test]
async fn rolled_back_succeeds_when_a_joined_call_failed() {
    let (raw, pool) = database("rolled-back-failed").await;
    let result = testing::with_registry(
        registry_for(&pool),
        testing::rolled_back(async { Notes { pool: pool.clone() }.reject("a").await }),
    )
    .await
    .unwrap();
    assert!(matches!(result, Err(Error::Rejected)));
    assert!(notes(&raw).await.is_empty());
}

#[tokio::test]
async fn rolled_back_rolls_back_and_unwinds_when_the_test_panics() {
    let (raw, pool) = database("rolled-back-panic").await;
    let test = testing::with_registry(
        registry_for(&pool),
        testing::rolled_back(async {
            Notes { pool: pool.clone() }.add("a").await.unwrap();
            panic!("the test failed");
        }),
    );
    let panic = std::panic::AssertUnwindSafe(test).catch_unwind().await.unwrap_err();
    assert_eq!(panic.downcast_ref::<&str>(), Some(&"the test failed"));
    assert!(notes(&raw).await.is_empty());
}

#[tokio::test]
async fn rolled_back_with_uses_the_attribute() {
    let (_, pool) = database("rolled-back-with").await;
    let mut attribute = TransactionAttribute::new();
    attribute.qualifier = Some("testing-named".into());
    attribute.definition.read_only = true;
    let named = TransactionManagerRegistry::new();
    named.register("testing-named", Arc::new(manager(pool)));

    let (read_only, propagation) = testing::with_registry(
        Arc::new(named),
        testing::rolled_back_with(attribute, async {
            let info = demarcate::current_transaction_info().unwrap();
            (synchronization::is_current_transaction_read_only(), info.attribute.definition.propagation)
        }),
    )
    .await
    .unwrap();

    assert!(read_only);
    assert_eq!(propagation, Propagation::Required);
    let missing = testing::rolled_back(async {}).await;
    assert!(matches!(missing, Err(TransactionError::InvalidState(_))), "{missing:?}");
}
