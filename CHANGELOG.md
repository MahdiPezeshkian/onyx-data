# Changelog

All notable changes to this project will be documented in this file.

## [0.3.1]

### Added

- Driver-agnostic SQLSTATE and unique-constraint error inspection helpers:
  `SQLState` and `IsSQLState` (in `db/sql/contract`, re-exported from `db`) and
  `db.IsUniqueViolation` (matching `gorm.ErrDuplicatedKey` and SQLSTATE `23505`).

## [0.3.0] - 2026-12-28

### Added

- Layered `db.Config` with `db.WithConfig(cfg)` and three presets:
  - `db.SimpleHardDeleteConfig()`
  - `db.EnterpriseDefaultConfig()`
  - `db.LegacyCompatConfig()` (preserves `v0.1.0` and `v0.2.0` behavior including `UseDispatcher`)
- Entity-level override interfaces `DeletePolicyProvider`, `OrphanPolicyProvider`, and `Versioned` (for optimistic concurrency control).
- Automatic table-qualified soft-delete GORM plugin (`SoftDelete.Enabled && SoftDelete.AutoFilterQueries`) covering `GetByID`, `GetAll`, specifications, `Count`, `Exists`, `JOIN`s, and nested `Preload`s, with three explicit visibility modes (`SoftDeleteActiveOnly`, `SoftDeleteIncludeDeleted`, `SoftDeleteOnlyDeleted`) configurable via specification wrappers (`IncludeDeleted`, `OnlyDeleted`, `ActiveOnly`) or context (`WithIncludeDeleted`, `WithOnlyDeleted`, `WithActiveOnly`) with precedence `Spec > Context > Default`, plus `OnlyDeletedPreloadMode`.
- Automatic multi-tenancy GORM plugin (`MultiTenancyConfig`) with `WithTenant`, `BypassTenantScope`, and fail-closed `ErrTenantRequired`.
- Pure read-only repository contract `ReadRepository[T]` and concrete `ReadOnlyRepository[T]` (`db.NewReadOnlyRepository`) omitting `Delete`.
- `FindOneBySpec` (`LIMIT 1`, returning `(nil, ErrNotFound)`), `CountBySpec`, and `ExistsBySpec`.
- Composable specification builders `Where`, `ForUpdate`, `ForUpdateSkipLocked`, `WithPreloads`, `Combine`, `IncludeDeleted`, `OnlyDeleted`, `ActiveOnly`.
- Transaction lifecycle helpers `BeginContext`, `InTx` (auto-rollback on error and panic), `TrackNew`, `WithDeletePolicy`, `WithOrphanPolicy`, `AdvisoryXactLock`, `AdvisoryXactLockShared`, and `AfterCommit`.
- Safety guards `RequireTxForWrites` (`ErrNoTransaction`), `RejectUntrackedUpdates` (`ErrUntrackedEntity`), `CheckRowsAffectedOnUpdate` (`ErrNotFound` / `ErrOptimisticLock`), and `Runtime.OptimisticLocking`.
- `Migrator.ValidateSource()` for unit-testing embedded SQL migration files without a database.
- Official `testkit` package (`NewDryRunPostgresDB`, `SpecSQL`, `NewTxRecorderDB`).

### Fixed

- Redesigned `ChangeTracker` to detect `ChangeStatus.Removed` orphans on eager-loaded `has-many` and `has-one` relations with an unloaded-slice guard (`RequirePreloadForOrphanDetection`), deterministic topological commit ordering (`Added` parent→child, `Removed` child→parent), reflection deep copies (no `json:"-"` corruption), `time.Time.Equal` comparison, and recursive `BaseEntity.{CreatedAt,UpdatedAt}` skipping.
- Passed `ctx` (with `Query.DefaultTimeout`) into all `RawQuery` executions.
- Fixed default-allow security bug in `FilterSpecification`: invalid fields/operators now fail closed via `db.AddError(err)` and never drop `MandatoryFilter`.
- Hardened `CommandBaseRepository.validateUpdateQuery` against multi-statement `;` queries, SQL comments, and destructive keywords.
- Fixed `GetPagedBySpec` count query (`Model(new(T)).Count`), `MaxPageSize` enforcement, and `pageNumber` parameter spelling.
- Prevented `GetBySpec` and `FindOneBySpec` from snapshotting zero-valued structs when `RowsAffected == 0`.
- Migrated `db/unitofwork_events_test.go` to `testkit.NewTxRecorderDB`, eliminating the `go-sqlite3` CGO test requirement.

## [0.2.0] - 2026-12-01

### Added

- Domain-event dispatch on the Unit of Work: `UseDispatcher`, collection of
  `entity.Event` values from committed roots, and clear-after-successful
  dispatch (`db/dispatcher.go`, `db/collect_events.go`).
- Architecture notes for post-commit event publishing.

### Changed

- `Commit` publishes raised events after the database transaction succeeds.
  With no dispatcher configured, events remain on the aggregates.

## [0.1.0]

The Go module uses `github.com/MahdiPezeshkian/onyx-data`. Consumers must
update their import paths and dependency references; package names are unchanged.

The initial, pre-release state of Onyx.Data: the repository and Unit of Work
layer, specifications, change tracking, the command repository, the entity base
type, the generic list, and the SQL migration runner, together with documentation
and a runnable example. The public API is not stable.
