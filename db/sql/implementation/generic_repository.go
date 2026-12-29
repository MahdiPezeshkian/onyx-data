// Package implementation contains the GORM-backed repositories and the specification
// types used to build filtered, sorted, and paginated queries.
//
// Repositories are always created with an explicit *gorm.DB, which may be a root
// handle or an active transaction, so a repository performs no transaction management
// of its own.
package implementation

import (
	"context"
	"time"

	"github.com/MahdiPezeshkian/onyx-data/db/sql/contract"
	"github.com/MahdiPezeshkian/onyx-data/db/tracking"
	genericlist "github.com/MahdiPezeshkian/onyx-data/genericlist"

	"gorm.io/gorm"
)

// Compile-time assertions that both GenericRepository and ReadOnlyRepository
// satisfy contract.ReadRepository.
var (
	_ contract.ReadRepository[any] = (*GenericRepository[any])(nil)
	_ contract.ReadRepository[any] = (*ReadOnlyRepository[any])(nil)
)

// GenericRepository is a repository for entities of type T. It embeds
// GenericSpecBaseRepository, so specification-based queries are available as well as
// the id-based methods defined here.
//
// When changeTracker is non-nil (write repositories), every loaded entity is recorded
// with the tracker so a later unit-of-work Commit can detect changes. Read
// repositories pass a nil tracker and load entities without tracking.
type GenericRepository[T any] struct {
	GenericSpecBaseRepository[T]
	changeTracker *tracking.ChangeTracker
}

// NewRepository builds a repository over tx. Pass a non-nil ct to enable change
// tracking of loaded entities.
func NewRepository[T any](tx *gorm.DB, ct *tracking.ChangeTracker) *GenericRepository[T] {
	return NewRepositoryWithOptions[T](tx, ct, RepoOptions{})
}

// NewRepositoryWithOptions builds a repository over tx with explicit options.
func NewRepositoryWithOptions[T any](tx *gorm.DB, ct *tracking.ChangeTracker, opts RepoOptions) *GenericRepository[T] {
	return &GenericRepository[T]{
		changeTracker:             ct,
		GenericSpecBaseRepository: *NewGenericSpecBaseRepositoryWithOptions[T](tx, ct, opts),
	}
}

// GetAllAsList returns all entities as a genericlist.List. Loaded entities are
// recorded with the change tracker when one is configured.
func (r *GenericRepository[T]) GetAllAsList(ctx context.Context) (genericlist.List[T, []T], error) {
	entities, err := r.GetAll(ctx)
	if err != nil {
		return genericlist.List[T, []T]{}, err
	}
	return *genericlist.New(entities), nil
}

// GetAll returns all entities. Loaded entities are recorded with the change tracker
// when one is configured.
func (r *GenericRepository[T]) GetAll(ctx context.Context) ([]T, error) {
	var entities []T

	callCtx, cancel := applyTimeout(ctx, r.opts.DefaultTimeout)
	defer cancel()

	if err := r.baseDB(callCtx).Find(&entities).Error; err != nil {
		return nil, err
	}

	if r.changeTracker != nil {
		for i := range entities {
			if err := r.changeTracker.Before(&entities[i]); err != nil {
				return nil, err
			}
		}
	}
	return entities, nil
}

// GetByID returns the entity with the given id, or an error if no row matches. The
// loaded entity is recorded with the change tracker when one is configured.
func (r *GenericRepository[T]) GetByID(ctx context.Context, id any) (*T, error) {
	var entity T

	callCtx, cancel := applyTimeout(ctx, r.opts.DefaultTimeout)
	defer cancel()

	if err := r.baseDB(callCtx).First(&entity, "id = ?", id).Error; err != nil {
		return nil, err
	}

	if r.changeTracker != nil {
		if err := r.changeTracker.Before(&entity); err != nil {
			return nil, err
		}
	}
	return &entity, nil
}

// Delete removes the entity with the given id. When RequireTxForWrites is
// enabled on a write repository outside an active transaction, Delete returns
// contract.ErrNoTransaction. Delete policy respects DeletePolicyProvider on T
// before falling back to RepoOptions.DefaultDeletePolicy.
func (r *GenericRepository[T]) Delete(ctx context.Context, id any) error {
	if r.opts.RequireTxForWrites && !r.opts.InTx {
		return contract.ErrNoTransaction
	}

	callCtx, cancel := applyTimeout(ctx, r.opts.DefaultTimeout)
	defer cancel()

	var entity T
	policy := r.opts.DefaultDeletePolicy
	if provider, ok := any(&entity).(contract.DeletePolicyProvider); ok {
		policy = provider.DeletePolicy()
	}

	if r.opts.SoftDeleteEnabled && policy == contract.DeletePolicySoft {
		flagCol := r.opts.FlagColumn
		if flagCol == "" {
			flagCol = "is_deleted"
		}
		tsCol := r.opts.TimestampColumn
		if tsCol == "" {
			tsCol = "deleted_at"
		}
		stmt := &gorm.Statement{DB: r.tx}
		if err := stmt.Parse(&entity); err != nil {
			return err
		}
		if _, hasFlag := stmt.Schema.FieldsByDBName[flagCol]; !hasFlag {
			return r.baseDB(callCtx).Delete(&entity, id).Error
		}
		clock := r.opts.Clock
		if clock == nil {
			clock = func() time.Time { return time.Now().UTC() }
		}
		now := clock()
		updates := map[string]any{
			flagCol: true,
		}
		if _, hasTS := stmt.Schema.FieldsByDBName[tsCol]; hasTS {
			updates[tsCol] = now
		}
		if _, hasUpdated := stmt.Schema.FieldsByDBName["updated_at"]; hasUpdated {
			updates["updated_at"] = now
		}
		return r.baseDB(callCtx).Model(&entity).Where("id = ?", id).Updates(updates).Error
	}

	return r.baseDB(callCtx).Delete(&entity, id).Error
}

// GetByIDWithPreload returns the entity with the given id after preloading the named
// association paths, or an error if no row matches. Loaded preloads are passed to
// the change tracker so orphan child detection knows which relations were loaded.
func (r *GenericRepository[T]) GetByIDWithPreload(ctx context.Context, id any, preloads ...string) (*T, error) {
	var entity T

	callCtx, cancel := applyTimeout(ctx, r.opts.DefaultTimeout)
	defer cancel()

	tx := r.baseDB(callCtx)
	for _, p := range preloads {
		tx = tx.Preload(p)
	}

	if err := tx.First(&entity, "id = ?", id).Error; err != nil {
		return nil, err
	}

	if r.changeTracker != nil {
		if err := r.changeTracker.Before(&entity, preloads...); err != nil {
			return nil, err
		}
	}

	return &entity, nil
}
