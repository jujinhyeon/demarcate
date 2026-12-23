# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).
All crates of the workspace share one version.

## [Unreleased]

## [0.2.5](https://github.com/jujinhyeon/demarcate/compare/v0.2.4...v0.2.5) - 2026-12-23

### Fixed

- *(macros)* compile in a crate that forbids lints

### Other

- describe the timeout after a SQL rollback to a savepoint

## [0.2.4](https://github.com/jujinhyeon/demarcate/compare/v0.2.3...v0.2.4) - 2026-12-23

### Added

- install a pool with manager settings
- add test support and run Never functions without a manager

### Fixed

- *(connection)* keep renewing the statement timeout when a driver cannot see failures
- *(macros)* report a type mismatch at the expression in a transactional function

### Other

- read compiler errors without color codes
- shorten the timeout and testing sections
- describe test support, manager settings and error conversion
- *(connection)* set the statement timeout once per half of the time limit

## [0.2.3](https://github.com/jujinhyeon/demarcate/compare/v0.2.2...v0.2.3) - 2026-11-22

### Other

- reduce transaction allocations ([#14](https://github.com/jujinhyeon/demarcate/pull/14))

### Changed

- Reduce redundant future boxing around transactional calls while keeping
  the pinning boundaries for function bodies and transaction scopes.
- Use the identity of the existing backend `Arc` for connection resource
  keys, so cloning a transaction-aware pool no longer allocates a key
  string. Connection source keys now use `ResourceKey::Pointer` instead
  of `ResourceKey::Name`, which also changes their Debug output. These
  process-local identities are valid while the backend is alive and must
  not be persisted or treated as stable names.

## [0.2.2](https://github.com/jujinhyeon/demarcate/compare/v0.2.1...v0.2.2) - 2026-11-20

### Other

- describe the crates.io dependency and build docs.rs with all features ([#11](https://github.com/jujinhyeon/demarcate/pull/11))

## [0.2.1](https://github.com/jujinhyeon/demarcate/compare/v0.2.0...v0.2.1) - 2026-11-19

### Added

- install the transaction manager in one call ([#9](https://github.com/jujinhyeon/demarcate/pull/9))

### Fixed

- build the examples against any version of the workspace ([#7](https://github.com/jujinhyeon/demarcate/pull/7))

## [0.2.0](https://github.com/jujinhyeon/demarcate/compare/v0.1.0...v0.2.0) - 2026-11-18

### Added

- add drivers for more databases and connection libraries ([#5](https://github.com/jujinhyeon/demarcate/pull/5))

### Fixed

- declare the dependency versions that are tested ([#3](https://github.com/jujinhyeon/demarcate/pull/3))

## [0.1.0] - 2026-11-19

First release.

- `demarcate-core`: transaction definition, seven propagation modes, five
  isolation levels, transaction status with savepoints, call-bound
  synchronization that needs no async runtime, execution listeners, `TransactionTemplate`,
  transaction-bound listeners, and the transaction manager algorithm
  behind the `TransactionDriver` trait.
- `demarcate-interceptor`: transaction attribute, rollback rules by type,
  name and error value, transaction manager registry, rollback events.
- `demarcate-macros`: `#[transactional]` for an `async fn` and for every
  `async fn` of an `impl` block.
- `demarcate-sqlx`: PostgreSQL transaction manager and `TransactionalPool`,
  which implements `sqlx::Executor`.
- `examples/quickstart` and `examples/axum-orders`: a minimal program and an
  order API with axum, sqlx and PostgreSQL.
