package contract

import (
	"context"

	genericlist "github.com/MahdiPezeshkian/onyx-data/genericlist"
)

// ReadRepository defines the strictly read-only repository surface for entities
// of type T. It intentionally excludes write and Delete methods so read-side
// callers cannot accidentally perform physical or logical mutations.
type ReadRepository[T any] interface {
	GetByID(ctx context.Context, id any) (*T, error)
	GetByIDWithPreload(ctx context.Context, id any, preloads ...string) (*T, error)
	GetAll(ctx context.Context) ([]T, error)
	GetAllAsList(ctx context.Context) (genericlist.List[T, []T], error)
	GetBySpec(ctx context.Context, spec Specification[T]) (*T, error)
	FindOneBySpec(ctx context.Context, spec Specification[T]) (*T, error)
	GetListBySpec(ctx context.Context, spec Specification[T]) ([]T, error)
	GetPagedBySpec(ctx context.Context, spec Specification[T], pageNumber, pageSize int, cachedTotalCount ...int) ([]T, int, int64, error)
	CountBySpec(ctx context.Context, spec Specification[T]) (int64, error)
	ExistsBySpec(ctx context.Context, spec Specification[T]) (bool, error)
}
