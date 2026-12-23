use std::cell::RefCell;
use std::collections::HashMap;
use std::ops::Deref;
use std::pin::Pin;
use std::sync::{Arc, OnceLock, RwLock};
use std::task::{Context, Poll};

use demarcate_core::{PlatformTransactionManager, Propagation, TransactionError, TransactionStatus, synchronization};

use crate::attribute::TransactionAttribute;
use crate::no_manager::no_manager;

#[derive(Default)]
struct Managers {
    default: Option<Arc<dyn PlatformTransactionManager>>,
    named: HashMap<String, Arc<dyn PlatformTransactionManager>>,
}

/// Published when a `#[transactional]` function rolls back because it returned an error or
/// panicked.
///
/// Register a listener with
/// [`TransactionManagerRegistry::add_rollback_listener`]. The event is published before the
/// rollback happens.
pub struct FunctionRollbackEvent {
    /// The path of the function, or its descriptor when one is set.
    pub function: String,
    /// The type name of the error, or `"panic"`.
    pub failure: &'static str,
    /// The status of the transaction that is about to roll back.
    pub transaction: Arc<dyn TransactionStatus>,
}

type RollbackListener = Arc<dyn Fn(&FunctionRollbackEvent) + Send + Sync>;

/// The transaction managers that `#[transactional]` functions use.
///
/// An application registers its managers once at startup: one default manager, and named
/// managers for functions that say `transaction_manager = "name"`. The global registry is
/// [`registry`].
#[derive(Default)]
pub struct TransactionManagerRegistry {
    managers: RwLock<Managers>,
    rollback_listeners: RwLock<Vec<RollbackListener>>,
}

impl TransactionManagerRegistry {
    /// Creates an empty registry.
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets the manager for functions that do not name one.
    pub fn set_default(&self, manager: Arc<dyn PlatformTransactionManager>) {
        self.managers.write().expect("registry lock").default = Some(manager);
    }

    /// Registers a manager under a name.
    pub fn register(&self, qualifier: impl Into<String>, manager: Arc<dyn PlatformTransactionManager>) {
        self.managers.write().expect("registry lock").named.insert(qualifier.into(), manager);
    }

    /// Sets the manager for functions that do not name one, unless one is set.
    ///
    /// Returns whether the manager was set.
    pub fn set_default_if_absent(&self, manager: Arc<dyn PlatformTransactionManager>) -> bool {
        let mut managers = self.managers.write().expect("registry lock");
        if managers.default.is_some() {
            return false;
        }
        managers.default = Some(manager);
        true
    }

    /// Registers a manager under a name, unless one is registered under that name.
    ///
    /// Returns whether the manager was registered.
    pub fn register_if_absent(
        &self,
        qualifier: impl Into<String>,
        manager: Arc<dyn PlatformTransactionManager>,
    ) -> bool {
        let mut managers = self.managers.write().expect("registry lock");
        match managers.named.entry(qualifier.into()) {
            std::collections::hash_map::Entry::Occupied(_) => false,
            std::collections::hash_map::Entry::Vacant(entry) => {
                entry.insert(manager);
                true
            }
        }
    }

    /// Registers a listener for [`FunctionRollbackEvent`].
    pub fn add_rollback_listener(&self, listener: impl Fn(&FunctionRollbackEvent) + Send + Sync + 'static) {
        self.rollback_listeners.write().expect("registry lock").push(Arc::new(listener));
    }

    pub(crate) fn publish_rollback(&self, event: &FunctionRollbackEvent) {
        let listeners = self.rollback_listeners.read().expect("registry lock").clone();
        for listener in listeners {
            listener(event);
        }
    }

    /// Returns the manager for the given attribute: the one registered under its qualifier, or the
    /// default manager.
    ///
    /// # Errors
    ///
    /// Returns an error that names the missing registration when no such manager is registered.
    pub fn determine_transaction_manager(
        &self,
        attribute: &TransactionAttribute,
    ) -> Result<Arc<dyn PlatformTransactionManager>, TransactionError> {
        let managers = self.managers.read().expect("registry lock");
        if let Some(qualifier) = qualifier(attribute) {
            return managers.named.get(qualifier).cloned().ok_or_else(|| {
                TransactionError::InvalidState(format!(
                    "No transaction manager is registered with qualifier '{qualifier}'. Install it with \
                     install_as(\"{qualifier}\", pool) of the module of your connection library, such as \
                     demarcate::postgres, before the first \
                     #[transactional(transaction_manager = \"{qualifier}\")] call"
                ))
            });
        }
        managers.default.clone().ok_or_else(|| {
            TransactionError::InvalidState(
                "No default transaction manager is registered. Call install(pool) of the module of your \
                 connection library, such as demarcate::postgres::install, at application startup, or \
                 register a manager with demarcate::registry().set_default(manager), or name one \
                 with #[transactional(transaction_manager = \"...\")]"
                    .into(),
            )
        })
    }

    pub(crate) fn manager_of_call(
        &self,
        attribute: &TransactionAttribute,
    ) -> Result<Arc<dyn PlatformTransactionManager>, TransactionError> {
        let determined = self.determine_transaction_manager(attribute);
        let runs_without_manager = attribute.definition.propagation == Propagation::Never
            && qualifier(attribute).is_none()
            && !synchronization::is_actual_transaction_active();
        match determined {
            Err(_) if runs_without_manager => Ok(no_manager()),
            determined => determined,
        }
    }
}

fn qualifier(attribute: &TransactionAttribute) -> Option<&str> {
    attribute.qualifier.as_deref().filter(|qualifier| !qualifier.trim().is_empty())
}

/// Returns the global registry that `#[transactional]` functions use.
///
/// A future that runs in [`testing::with_registry`](crate::testing::with_registry) uses the
/// registry given there instead.
pub fn registry() -> &'static TransactionManagerRegistry {
    static REGISTRY: OnceLock<TransactionManagerRegistry> = OnceLock::new();
    REGISTRY.get_or_init(TransactionManagerRegistry::new)
}

thread_local! {
    static SCOPED: RefCell<Option<Arc<TransactionManagerRegistry>>> = const { RefCell::new(None) };
}

pub(crate) enum ActiveRegistry {
    Global(&'static TransactionManagerRegistry),
    Scoped(Arc<TransactionManagerRegistry>),
}

impl Deref for ActiveRegistry {
    type Target = TransactionManagerRegistry;
    fn deref(&self) -> &Self::Target {
        match self {
            Self::Global(registry) => registry,
            Self::Scoped(registry) => registry,
        }
    }
}

pub(crate) fn active_registry() -> ActiveRegistry {
    match SCOPED.try_with(|scoped| scoped.borrow().clone()).ok().flatten() {
        Some(registry) => ActiveRegistry::Scoped(registry),
        None => ActiveRegistry::Global(registry()),
    }
}

pub(crate) struct WithRegistry<F> {
    registry: Arc<TransactionManagerRegistry>,
    future: Pin<Box<F>>,
}

impl<F> WithRegistry<F> {
    pub(crate) fn new(registry: Arc<TransactionManagerRegistry>, future: F) -> Self {
        Self { registry, future: Box::pin(future) }
    }
}

impl<F: Future> Future for WithRegistry<F> {
    type Output = F::Output;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        struct Restore(Option<Arc<TransactionManagerRegistry>>);
        impl Drop for Restore {
            fn drop(&mut self) {
                let _ = SCOPED.try_with(|scoped| scoped.replace(self.0.take()));
            }
        }
        let entered = Some(self.registry.clone());
        let _restore = Restore(SCOPED.try_with(|scoped| scoped.replace(entered)).ok().flatten());
        self.future.as_mut().poll(cx)
    }
}
