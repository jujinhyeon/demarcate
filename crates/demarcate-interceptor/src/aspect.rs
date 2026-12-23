use std::any::{Any, TypeId, type_name};
use std::panic::resume_unwind;
use std::pin::Pin;
use std::sync::Arc;

use demarcate_core::{CatchUnwind, PlatformTransactionManager, TransactionError, TransactionStatus, synchronization};

use crate::attribute::TransactionAttribute;
use crate::registry::{FunctionRollbackEvent, active_registry};

/// The transaction of the `#[transactional]` function that is running: its settings, its name
/// and its status.
pub struct TransactionInfo {
    /// The settings of the function.
    pub attribute: TransactionAttribute,
    /// The path of the function, or its descriptor when one is set.
    pub function: String,
    /// The status of the transaction.
    pub status: Arc<dyn TransactionStatus>,
}

impl TransactionInfo {
    /// Returns whether the function runs in an actual transaction.
    pub fn has_transaction(&self) -> bool {
        self.status.has_transaction()
    }
}

/// Returns the [`TransactionInfo`] of the innermost `#[transactional]` function that the calling
/// future runs in, or `None` outside of one.
pub fn current_transaction_info() -> Option<Arc<TransactionInfo>> {
    synchronization::call_attachment().and_then(|attachment| attachment.downcast::<TransactionInfo>().ok())
}

/// Returns the status of the innermost `#[transactional]` function that the calling future runs
/// in.
///
/// Use it to mark the transaction rollback-only without returning an error:
/// `current_transaction_status()?.set_rollback_only()?`.
///
/// # Errors
///
/// Returns [`TransactionError::NoTransaction`] outside of a `#[transactional]` function.
pub fn current_transaction_status() -> Result<Arc<dyn TransactionStatus>, TransactionError> {
    current_transaction_info().map(|info| info.status.clone()).ok_or_else(|| {
        TransactionError::NoTransaction(
            "No #[transactional] function is running for the calling future. current_transaction_status() works \
             only inside one"
                .into(),
        )
    })
}

/// Runs the future in a transaction as the attribute says, with the manager that the attribute
/// names in the global [`registry`](crate::registry).
///
/// A function with [`Propagation::Never`](demarcate_core::Propagation::Never) that names no manager
/// also runs when no default manager is registered, as long as no transaction is active.
///
/// This is what `#[transactional]` expands to. `function_path` is the path of the
/// function. It becomes the name of the transaction, unless the attribute sets a descriptor or
/// its definition sets a name.
///
/// The transaction commits when the future returns `Ok`. When it returns `Err`, the rollback
/// rules of the attribute decide between rollback and commit, and the error is returned.
///
/// # Errors
///
/// Returns the error of the future, or a [`TransactionError`] converted into `E` when no
/// transaction manager is registered for the attribute, or when the transaction could not be
/// started, committed or rolled back. An error of the completion replaces the error of the
/// future; the completion error is logged and the error of the future is dropped.
///
/// # Panics
///
/// A panic of the future rolls the transaction back and then continues to unwind.
pub async fn invoke_within_transaction<T, E, Fut>(
    attribute: TransactionAttribute,
    function_path: &str,
    invocation: Fut,
) -> Result<T, E>
where
    E: From<TransactionError> + 'static,
    Fut: Future<Output = Result<T, E>>,
{
    let manager = active_registry().manager_of_call(&attribute)?;
    invoke_with_manager(manager, attribute, function_path, invocation).await
}

/// Runs the future in a transaction with the given manager.
///
/// See [`invoke_within_transaction`].
pub async fn invoke_with_manager<T, E, Fut>(
    manager: Arc<dyn PlatformTransactionManager>,
    attribute: TransactionAttribute,
    function_path: &str,
    invocation: Fut,
) -> Result<T, E>
where
    E: From<TransactionError> + 'static,
    Fut: Future<Output = Result<T, E>>,
{
    let invocation = Box::pin(invocation);
    let invoked = invoke(manager, attribute, function_path, invocation);
    synchronization::call_scope(invoked).await
}

async fn invoke<T, E, Fut>(
    manager: Arc<dyn PlatformTransactionManager>,
    mut attribute: TransactionAttribute,
    function_path: &str,
    invocation: Pin<Box<Fut>>,
) -> Result<T, E>
where
    E: From<TransactionError> + 'static,
    Fut: Future<Output = Result<T, E>>,
{
    let function = attribute.descriptor.clone().unwrap_or_else(|| function_path.to_owned());
    if attribute.definition.name.is_none() {
        attribute.definition.name = Some(function.clone());
    }

    let status = manager.transaction(Some(&attribute.definition)).await?;
    let _abandon = demarcate_core::AbandonOnDrop(status.clone());
    let info = Arc::new(TransactionInfo { attribute, function, status: status.clone() });
    let restore = synchronization::attach_to_call(info.clone());

    let outcome = CatchUnwind::boxed(invocation).await;

    match outcome {
        Err(panic) => {
            active_registry().publish_rollback(&FunctionRollbackEvent {
                function: info.function.clone(),
                failure: "panic",
                transaction: status.clone(),
            });
            if let Err(error) = manager.rollback(status.as_ref()).await {
                tracing::error!(%error, "The rollback after a panic failed");
            }
            drop(restore);
            resume_unwind(panic)
        }
        Ok(Err(application)) => {
            let rollback =
                info.attribute.rollback_on_type(Some(&application as &dyn Any), TypeId::of::<E>(), type_name::<E>());
            let completed = if rollback {
                active_registry().publish_rollback(&FunctionRollbackEvent {
                    function: info.function.clone(),
                    failure: type_name::<E>(),
                    transaction: status.clone(),
                });
                manager.rollback(status.as_ref()).await
            } else {
                manager.commit(status.as_ref()).await
            };
            drop(restore);
            match completed {
                Ok(()) => Err(application),
                Err(error) => {
                    tracing::error!(%error, "The application error is replaced by an error of the transaction completion");
                    Err(E::from(error))
                }
            }
        }
        Ok(Ok(value)) => {
            drop(restore);
            manager.commit(status.as_ref()).await?;
            Ok(value)
        }
    }
}

#[doc(hidden)]
#[diagnostic::on_unimplemented(
    message = "`#[transactional]` needs this function to return `Result<T, E>` where `E: From<demarcate::TransactionError>`, but it returns `{Self}`",
    label = "not a `Result` whose error converts from `TransactionError`",
    note = "on an `impl` block `#[transactional]` applies to every `async fn` in the block; move a method that is not transactional to a separate `impl` block without the attribute",
    note = "implement `From<demarcate::TransactionError>` for the error type so that a failure to begin, commit or roll back can be returned"
)]
pub trait TransactionalReturn {}

impl<T, E: From<TransactionError>> TransactionalReturn for Result<T, E> {}

#[doc(hidden)]
pub const fn assert_transactional_return<R: TransactionalReturn>() {}
