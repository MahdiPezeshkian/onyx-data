// Package db provides a unit-of-work layer over GORM together with the wiring that
// builds read, write, and command repositories from a shared context.
package db

import (
	"github.com/MahdiPezeshkian/onyx-data/db/sql/implementation"
	"github.com/MahdiPezeshkian/onyx-data/db/tracking"

	"gorm.io/gorm"
)

// RepositoryContext carries the database handles, change tracker, and active
// configuration used to build repositories. It is produced by
// UnitOfWork.RepositoryContext and is not meant to be constructed directly by
// callers.
//
// db is the root handle used by read repositories, tx is the active transaction
// used by write repositories and commands, and changeTracker is non-nil only
// for a unit of work that has been started with Begin or BeginContext.
type RepositoryContext struct {
	db                   *gorm.DB
	tx                   *gorm.DB
	changeTracker        *tracking.ChangeTracker
	cfg                  Config
	inTx                 bool
	deletePolicyOverride *DeletePolicy
}

func (ctx RepositoryContext) repoOptions(isWrite bool) implementation.RepoOptions {
	strict := ctx.cfg.Query.StrictFilterSpecs
	deletePolicy := ctx.cfg.Deletion.DefaultDeletePolicy
	if ctx.deletePolicyOverride != nil {
		deletePolicy = *ctx.deletePolicyOverride
	}
	return implementation.RepoOptions{
		RequireTxForWrites:  isWrite && ctx.cfg.Safety.RequireTxForWrites,
		InTx:                ctx.inTx,
		DefaultTimeout:      ctx.cfg.Query.DefaultTimeout,
		MaxPageSize:         ctx.cfg.Query.MaxPageSize,
		StrictFilterSpecs:   &strict,
		SoftDeleteEnabled:   ctx.cfg.SoftDelete.Enabled,
		FlagColumn:          ctx.cfg.SoftDelete.FlagColumn,
		TimestampColumn:     ctx.cfg.SoftDelete.TimestampColumn,
		DefaultDeletePolicy: deletePolicy,
		Clock:               ctx.cfg.Runtime.Clock,
	}
}

// NewReadRepository builds a repository whose queries run against the root
// database handle in ctx, outside any active transaction. It does not attach a
// change tracker. Prefer NewReadOnlyRepository for new code to enforce compile-time
// read-only separation (no Delete method).
func NewReadRepository[T any](ctx RepositoryContext) *implementation.GenericRepository[T] {
	return implementation.NewRepositoryWithOptions[T](ctx.db, nil, ctx.repoOptions(false))
}

// NewReadOnlyRepository builds a strictly read-only repository (implementing
// ReadRepository[T] without Delete) over the root database handle in ctx.
func NewReadOnlyRepository[T any](ctx RepositoryContext) *implementation.ReadOnlyRepository[T] {
	return implementation.NewReadOnlyRepositoryWithOptions[T](ctx.db, ctx.repoOptions(false))
}

// NewWriteRepository builds a repository whose writes run against the
// transaction in ctx and whose reads record loaded entities with the change
// tracker.
func NewWriteRepository[T any](ctx RepositoryContext) *implementation.GenericRepository[T] {
	return implementation.NewRepositoryWithOptions[T](ctx.tx, ctx.changeTracker, ctx.repoOptions(true))
}

// NewCommandRepository builds a repository that executes validated raw update
// commands on the transaction in ctx.
func NewCommandRepository(ctx RepositoryContext) *implementation.CommandBaseRepository {
	return implementation.NewCommandRepositoryWithOptions(ctx.tx, ctx.repoOptions(true))
}

// OperationType classifies a repository operation as a read or a write.
type OperationType int

const (
	// OperationRead marks an operation that only reads data.
	OperationRead OperationType = iota
	// OperationWrite marks an operation that modifies data.
	OperationWrite
)

// String returns "READ" for OperationRead and "WRITE" for OperationWrite. Any other
// value panics.
func (o OperationType) String() string {
	return [...]string{"READ", "WRITE"}[o]
}
