use std::sync::{Arc, OnceLock};

use demarcate_core::{
    ManagerSettings, PlatformTransactionManager, TransactionDefinition, TransactionDriver, TransactionError,
    TransactionManager,
};

struct NoResource;

impl TransactionDriver for NoResource {
    type Transaction = ();
    type Suspended = ();

    fn transaction(&self, _settings: &ManagerSettings) -> Result<(), TransactionError> {
        Ok(())
    }

    async fn begin(
        &self,
        _transaction: &(),
        _definition: &TransactionDefinition,
        _settings: &ManagerSettings,
    ) -> Result<(), TransactionError> {
        Err(TransactionError::CannotCreateTransaction {
            message: "No transaction manager is registered".into(),
            source: None,
        })
    }

    async fn commit(&self, _transaction: &()) -> Result<(), TransactionError> {
        Ok(())
    }

    async fn rollback(&self, _transaction: &()) -> Result<(), TransactionError> {
        Ok(())
    }
}

/// Returns the manager of a `Never` function in a process without a default manager.
pub(crate) fn no_manager() -> Arc<dyn PlatformTransactionManager> {
    static MANAGER: OnceLock<Arc<TransactionManager<NoResource>>> = OnceLock::new();
    MANAGER.get_or_init(|| Arc::new(TransactionManager::new(NoResource))).clone()
}
