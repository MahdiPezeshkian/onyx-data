# Onyx.Data

Onyx.Data is a persistence toolkit for Go applications built on
[GORM](https://gorm.io). It layers configurable Unit of Work policies,
read/write repository separation, graph change tracking with orphan child
policies, automatic table-qualified soft-delete & multi-tenancy scoping,
fail-closed specifications, validated raw update commands, a PostgreSQL
migration runner, and an in-process `testkit` on top of GORM.

> **Project status: pre-1.0.** Active development happens on the **`develop`**
> branch. The `main` branch holds only the repository introduction.

## Installation

```sh
go get github.com/MahdiPezeshkian/onyx-data@v0.3.0
```

## Requirements

- **Go 1.27 or newer** (`go.mod` declares `go 1.27.0`).
- **GORM v1.31.2**.
- Bring your own GORM driver (e.g. `gorm.io/driver/postgres`). The core library
  and unit tests have no required CGO database driver dependency; PostgreSQL is
  the supported dialect for SQL migrations and `AdvisoryXactLock`.

## Configuration & Presets (`v0.3.0`)

Configure `db.NewUnitOfWork` using `db.WithConfig(cfg)` and one of three
built-in presets:

| Preset | Soft Delete | Default Delete / Orphan Policy | Safety Guards | Intended Use |
| --- | --- | --- | --- | --- |
| `db.EnterpriseDefaultConfig()` | Enabled + Auto-filtered (`is_deleted`) | `DeletePolicySoft` / `OrphanSoftDelete` | All ON (`TopologicalCommitOrder`, `RequireTxForWrites`, `RejectUntrackedUpdates`, `CheckRowsAffectedOnUpdate`, `StrictFilterSpecs`), `MaxPageSize=100`, `DefaultTimeout=15s` | Default for new production services |
| `db.SimpleHardDeleteConfig()` | Disabled (no plugin installed) | `DeletePolicyHard` / `OrphanHardDelete` | All ON | Services without soft delete |
| `db.LegacyCompatConfig()` | Disabled | `DeletePolicySoft` / `OrphanIgnore` | Legacy compatible | Safe migration from `v0.1.0` / `v0.2.0` (default when `WithConfig` is omitted) |

### Minimal usage (`EnterpriseDefaultConfig`)

```go
uow := db.NewUnitOfWork(
	gormDB,
	NewReadRepos,  // use db.NewReadOnlyRepository[T](ctx) for pure ReadRepository[T]
	NewWriteRepos, // use db.NewWriteRepository[T](ctx)
	db.WithConfig(db.EnterpriseDefaultConfig()),
)

// Safe transaction with automatic rollback on error/panic:
err := uow.InTx(ctx, func(tx *db.UnitOfWork[ReadRepos, WriteRepos]) error {
	if err := tx.AdvisoryXactLock(ctx, "order:create"); err != nil {
		return err
	}
	order := &Order{BaseEntity: entity.Initial(id), Code: "ORD-1"}
	tx.TrackNew(order)
	tx.AfterCommit(func(ctx context.Context) {
		// runs strictly after DB commit
	})
	return tx.Commit(ctx, order)
})
```

## Soft-Delete Auto-Filtering & 3-Mode Opt-Out

When `SoftDelete.Enabled && SoftDelete.AutoFilterQueries` is true, an internal
GORM plugin injects table-qualified predicates (`"table"."is_deleted" = false`)
into `GetByID`, `GetAll`, `GetBySpec`, `FindOneBySpec`, `GetListBySpec`,
`GetPagedBySpec`, `CountBySpec`, `ExistsBySpec`, `JOIN`s, and nested `Preload`s
for models declaring `FlagColumn`. When `SoftDelete.Enabled` is false, no
plugin is installed.

Override visibility per-call via **Specification** or **Context** (precedence:
`Spec > Context > Default`):

- **Specification wrappers:** `db.ActiveOnly[T](spec)`, `db.IncludeDeleted[T](spec)`, `db.OnlyDeleted[T](spec)` (also in `db/sql/implementation`).
- **Context helpers:** `db.WithActiveOnly(ctx)`, `db.WithIncludeDeleted(ctx)`, `db.WithOnlyDeleted(ctx)`.
- **Preloads in `OnlyDeleted` mode:** controlled by `SoftDelete.OnlyDeletedPreloadMode` (`PreloadIncludeAll` [default], `PreloadActiveOnly`, `PreloadOnlyDeleted`).

## Change Tracking, Orphan Child Policies & Topological Commit

- `ChangeTracker.Before(root, preloads...)` snapshots `has-many` and `has-one`
  relations using reflection deep copies (no `json:"-"` loss, `time.Time.Equal`
  comparison, recursive `BaseEntity.{CreatedAt,UpdatedAt}` exclusion).
- **Unloaded-slice guard (`RequirePreloadForOrphanDetection: true`):** a
  relation not in `Preloads()` and empty/`nil` during `Before` never triggers
  orphan deletions.
- **Orphan policy precedence:** `tx.WithOrphanPolicy` → parent
  `OrphanPolicyProvider.OrphanChildPolicy(relation)` → child
  `DeletePolicyProvider.DeletePolicy()` → `Deletion.OrphanChildPolicy`
  (`OrphanHardDelete`, `OrphanSoftDelete`, `OrphanDetach`, `OrphanIgnore`).
- **Topological commit order:** `Added` entities insert parent → child;
  `Updated` entities update stably; `Removed` entities delete child → parent.

## Specifications, Multi-Tenancy, Migrations & `testkit`

- **Composable specifications:** `Where[T]`, `ForUpdate[T]`,
  `ForUpdateSkipLocked[T]`, `WithPreloads[T]`, `Combine[T]`,
  `IncludeDeleted[T]`, `OnlyDeleted[T]`, `ActiveOnly[T]`.
- **Fail-closed `FilterSpecification`:** invalid fields/operators call
  `db.AddError(err)` when `StrictFilterSpecs` is enabled and never drop
  `MandatoryFilter`.
- **Multi-tenancy (`MultiTenancyConfig`):** automatic table-qualified tenant
  scoping with `db.WithTenant(ctx, id)`, `db.BypassTenantScope(ctx)`, and
  fail-closed `db.ErrTenantRequired`.
- **Migrations:** `Migrator.ValidateSource()` validates embedded `.up.sql` /
  `.down.sql` pairs in unit tests without a database.
- **Testkit (`github.com/MahdiPezeshkian/onyx-data/testkit`):**
  - `testkit.NewDryRunPostgresDB(t)`
  - `testkit.SpecSQL[T](t, table, spec)`
  - `testkit.NewTxRecorderDB(t)` (records `Begin`, `Commit`, `Rollback`,
    `AdvisoryLock`, `AfterCommit`, and timeline without custom SQL drivers)

## Testing

```sh
go vet ./...
go test -race ./...
```

## Project structure

```text
db/                         UnitOfWork, Config, Presets, Plugins, EventDispatcher
db/sql/contract/            Specification, Command, ReadRepository, Modes, Errors
db/sql/implementation/      GenericRepository, ReadOnlyRepository, Specs, CommandRepo
db/sql/migration/           PostgreSQL file-based SQL migration runner
db/tracking/                Graph ChangeTracker with orphan detection & topo sort
entity/                     BaseEntity and Event interface
genericlist/                LINQ-style generic slice wrapper
testkit/                    DryRun Postgres DB, SpecSQL, and TxRecorder driver
examples/unit-of-work/      Runnable standalone example
```
