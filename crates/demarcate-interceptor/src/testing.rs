//! Support for tests of transactional code.
//!
//! [`rolled_back`] runs a test in a transaction that always rolls back, so that the test leaves
//! nothing in the database. [`with_registry`] gives a test its own transaction managers, so that
//! tests of one process can use different databases or settings.
//!
//! ```ignore
//! use demarcate::testing;
//!
//! #[tokio::test]
//! async fn places_an_order() {
//!     let registry = Arc::new(TransactionManagerRegistry::new());
//!     let pool = TransactionalPool::new(pg_pool);
//!     registry.set_default(Arc::new(manager(pool.clone())));
//!
//!     testing::with_registry(
//!         registry,
//!         testing::rolled_back(async {
//!             let orders = Orders { pool };
//!             orders.place("book").await.unwrap();
//!             assert_eq!(orders.count().await.unwrap(), 1);
//!         }),
//!     )
//!     .await
//!     .unwrap();
//! }
//! ```

use std::sync::Arc;

use demarcate_core::TransactionError;

use crate::aspect::{current_transaction_status, invoke_within_transaction};
use crate::attribute::TransactionAttribute;
use crate::registry::{TransactionManagerRegistry, WithRegistry};

/// Runs the future in a transaction of the default manager and rolls the transaction back.
///
/// Returns the output of the future. The transactional functions that the future calls join the
/// transaction. A function with `propagation = RequiresNew` has a transaction of its own, which
/// commits, and the callbacks after a commit do not run. A function with `propagation = Never`
/// fails, because a transaction is running.
///
/// Call it outside of a transaction. Inside of one, it joins that transaction and marks it
/// rollback-only.
///
/// # Errors
///
/// Returns an error when no default manager is registered, and when the transaction cannot be
/// started or rolled back.
///
/// # Panics
///
/// A panic of the future rolls the transaction back and then continues to unwind.
pub async fn rolled_back<F: Future>(test: F) -> Result<F::Output, TransactionError> {
    rolled_back_with(TransactionAttribute::new(), test).await
}

/// Runs the future in a transaction as the attribute says and rolls the transaction back.
///
/// Use it to give the test a timeout, an isolation level or a named manager. See [`rolled_back`].
///
/// # Errors
///
/// Returns the errors of [`rolled_back`].
///
/// # Panics
///
/// A panic of the future rolls the transaction back and then continues to unwind.
pub async fn rolled_back_with<F: Future>(
    attribute: TransactionAttribute,
    test: F,
) -> Result<F::Output, TransactionError> {
    invoke_within_transaction(attribute, "demarcate::testing::rolled_back", async {
        let output = test.await;
        current_transaction_status()?.set_rollback_only()?;
        Ok(output)
    })
    .await
}

/// Runs the future with the given registry in place of the global one.
///
/// Every `#[transactional]` function that runs in the future finds its manager in this registry.
/// A manager that is only in the global registry is not found. A task that the future spawns does
/// not inherit the registry.
pub async fn with_registry<F: Future>(registry: Arc<TransactionManagerRegistry>, future: F) -> F::Output {
    WithRegistry::new(registry, future).await
}
