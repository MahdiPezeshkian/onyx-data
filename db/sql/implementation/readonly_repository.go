package implementation

import (
	"context"

	"github.com/MahdiPezeshkian/onyx-data/db/sql/contract"
	genericlist "github.com/MahdiPezeshkian/onyx-data/genericlist"
	"gorm.io/gorm"
)

// ReadOnlyRepository provides the read-only repository surface defined by
// contract.ReadRepository[T]. Unlike GenericRepository[T], it intentionally
// omits Delete and never attaches a change tracker, preventing accidental writes
// or hard deletes through read-side dependencies.
type ReadOnlyRepository[T any] struct {
	GenericSpecBaseRepository[T]
}

// NewReadOnlyRepository constructs a read-only repository over db.
func NewReadOnlyRepository[T any](db *gorm.DB) *ReadOnlyRepository[T] {
	return NewReadOnlyRepositoryWithOptions[T](db, RepoOptions{})
}

// NewReadOnlyRepositoryWithOptions constructs a read-only repository over db
// with explicit query options.
func NewReadOnlyRepositoryWithOptions[T any](db *gorm.DB, opts RepoOptions) *ReadOnlyRepository[T] {
	opts.RequireTxForWrites = false
	opts.InTx = false
	return &ReadOnlyRepository[T]{
		GenericSpecBaseRepository: *NewGenericSpecBaseRepositoryWithOptions[T](db, nil, opts),
	}
}

// GetAll returns all matching entities without change tracking.
func (r *ReadOnlyRepository[T]) GetAll(ctx context.Context) ([]T, error) {
	var entities []T
	callCtx, cancel := applyTimeout(ctx, r.opts.DefaultTimeout)
	defer cancel()

	if err := r.baseDB(callCtx).Find(&entities).Error; err != nil {
		return nil, err
	}
	return entities, nil
}

// GetAllAsList returns all matching entities as a genericlist.List.
func (r *ReadOnlyRepository[T]) GetAllAsList(ctx context.Context) (genericlist.List[T, []T], error) {
	entities, err := r.GetAll(ctx)
	if err != nil {
		return genericlist.List[T, []T]{}, err
	}
	return *genericlist.New(entities), nil
}

// GetByID returns the entity with the given id.
func (r *ReadOnlyRepository[T]) GetByID(ctx context.Context, id any) (*T, error) {
	var entity T
	callCtx, cancel := applyTimeout(ctx, r.opts.DefaultTimeout)
	defer cancel()

	if err := r.baseDB(callCtx).First(&entity, "id = ?", id).Error; err != nil {
		return nil, err
	}
	return &entity, nil
}

// GetByIDWithPreload returns the entity with the given id after preloading the
// specified associations.
func (r *ReadOnlyRepository[T]) GetByIDWithPreload(ctx context.Context, id any, preloads ...string) (*T, error) {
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
	return &entity, nil
}

// Verify interface compliance.
var _ contract.ReadRepository[struct{}] = (*ReadOnlyRepository[struct{}])(nil)
