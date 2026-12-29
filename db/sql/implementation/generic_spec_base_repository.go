package implementation

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/MahdiPezeshkian/onyx-data/db/sql/contract"
	"github.com/MahdiPezeshkian/onyx-data/db/tracking"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

const strictFilterSpecSettingKey = "onyx:strict_filter_specs"

// Re-export sentinel errors and ReadRepository for ergonomic imports from
// db/sql/implementation.
var (
	ErrNotFound        = contract.ErrNotFound
	ErrNoTransaction   = contract.ErrNoTransaction
	ErrUntrackedEntity = contract.ErrUntrackedEntity
	ErrOptimisticLock  = contract.ErrOptimisticLock
	ErrTenantRequired  = contract.ErrTenantRequired
)

// ReadRepository is an alias to contract.ReadRepository[T].
type ReadRepository[T any] = contract.ReadRepository[T]

// RepoOptions configures repository runtime behavior, safety guards, and defaults.
type RepoOptions struct {
	RequireTxForWrites  bool
	InTx                bool
	DefaultTimeout      time.Duration
	MaxPageSize         int
	StrictFilterSpecs   *bool
	SoftDeleteEnabled   bool
	FlagColumn          string
	TimestampColumn     string
	DefaultDeletePolicy contract.DeletePolicy
	Clock               func() time.Time
}

func applyTimeout(ctx context.Context, timeout time.Duration) (context.Context, context.CancelFunc) {
	if ctx == nil {
		ctx = context.Background()
	}
	if timeout <= 0 {
		return ctx, func() {}
	}
	if _, hasDeadline := ctx.Deadline(); hasDeadline {
		return ctx, func() {}
	}
	return context.WithTimeout(ctx, timeout)
}

func ctxWithSpecSoftDelete(ctx context.Context, spec any) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	if spec != nil {
		if aware, ok := spec.(contract.SoftDeleteAware); ok {
			return contract.WithSoftDeleteMode(ctx, aware.SoftDeleteMode())
		}
	}
	return ctx
}

// GenericSpecBaseRepository is the shared base for repositories that support
// specification-based queries over entities of type T. It is embedded by
// GenericRepository and ReadOnlyRepository.
//
// When changeTracker is non-nil, every loaded entity is recorded with the
// tracker (together with spec.Preloads()) so Commit can detect changes and
// orphan removals.
type GenericSpecBaseRepository[T any] struct {
	tx            *gorm.DB
	changeTracker *tracking.ChangeTracker
	opts          RepoOptions
}

// NewGenericSpecBaseRepository builds a specification-based repository over tx.
// Pass a non-nil ct to enable change tracking of loaded entities.
func NewGenericSpecBaseRepository[T any](tx *gorm.DB, ct *tracking.ChangeTracker) *GenericSpecBaseRepository[T] {
	return &GenericSpecBaseRepository[T]{tx: tx, changeTracker: ct}
}

// NewGenericSpecBaseRepositoryWithOptions builds a specification-based repository
// with explicit runtime options.
func NewGenericSpecBaseRepositoryWithOptions[T any](tx *gorm.DB, ct *tracking.ChangeTracker, opts RepoOptions) *GenericSpecBaseRepository[T] {
	return &GenericSpecBaseRepository[T]{tx: tx, changeTracker: ct, opts: opts}
}

func sanitizeRawSubquery(raw string) (string, error) {
	q := strings.TrimSpace(raw)
	q = strings.TrimRight(q, " \t\r\n;")
	q = strings.TrimSpace(q)
	if q == "" {
		return "", errors.New("onyx-data: raw query must not be empty")
	}
	if strings.Contains(q, ";") {
		return "", errors.New("onyx-data: multi-statement raw query is not allowed")
	}
	return q, nil
}

func stripCountIncompatibleClauses(tx *gorm.DB) *gorm.DB {
	if tx != nil && tx.Statement != nil && tx.Statement.Clauses != nil {
		delete(tx.Statement.Clauses, clause.OrderBy{}.Name())
		delete(tx.Statement.Clauses, clause.Locking{}.Name())
	}
	return tx.Limit(-1).Offset(-1)
}

func (r *GenericSpecBaseRepository[T]) baseDB(ctx context.Context) *gorm.DB {
	db := r.tx.WithContext(ctx)
	if r.opts.StrictFilterSpecs != nil {
		db = db.Set(strictFilterSpecSettingKey, *r.opts.StrictFilterSpecs)
	}
	return db
}

// GetBySpec returns the first entity matching spec. Preloads are applied first;
// a non-empty RawQuery is executed with ctx (and DefaultTimeout), otherwise
// spec.Apply builds the query. When no row matches (RowsAffected == 0), the
// change tracker does NOT snapshot the empty struct.
func (r *GenericSpecBaseRepository[T]) GetBySpec(ctx context.Context, spec contract.Specification[T]) (*T, error) {
	var result T

	callCtx, cancel := applyTimeout(ctxWithSpecSoftDelete(ctx, spec), r.opts.DefaultTimeout)
	defer cancel()

	tx := r.baseDB(callCtx)
	preloads := spec.Preloads()

	if query, args := spec.RawQuery(); len(query) > 0 {
		res := tx.Raw(query, args...).Scan(&result)
		if res.Error != nil {
			return &result, res.Error
		}
		if r.changeTracker != nil && res.RowsAffected > 0 {
			if err := r.changeTracker.Before(&result, preloads...); err != nil {
				return nil, err
			}
		}
		return &result, nil
	}

	for _, p := range preloads {
		tx = tx.Preload(p)
	}
	tx = spec.Apply(tx)

	res := tx.Find(&result)
	if res.Error != nil {
		return nil, res.Error
	}

	if r.changeTracker != nil && res.RowsAffected > 0 {
		if err := r.changeTracker.Before(&result, preloads...); err != nil {
			return nil, err
		}
	}

	return &result, nil
}

// FindOneBySpec returns the first entity matching spec with LIMIT 1, or
// (nil, ErrNotFound) when no row matches. Empty results are never recorded in
// the change tracker.
func (r *GenericSpecBaseRepository[T]) FindOneBySpec(ctx context.Context, spec contract.Specification[T]) (*T, error) {
	var result T

	callCtx, cancel := applyTimeout(ctxWithSpecSoftDelete(ctx, spec), r.opts.DefaultTimeout)
	defer cancel()

	tx := r.baseDB(callCtx)
	preloads := spec.Preloads()

	if query, args := spec.RawQuery(); len(query) > 0 {
		res := tx.Raw(query, args...).Limit(1).Scan(&result)
		if res.Error != nil {
			return nil, res.Error
		}
		if res.RowsAffected == 0 {
			return nil, contract.ErrNotFound
		}
		if r.changeTracker != nil {
			if err := r.changeTracker.Before(&result, preloads...); err != nil {
				return nil, err
			}
		}
		return &result, nil
	}

	for _, p := range preloads {
		tx = tx.Preload(p)
	}
	tx = spec.Apply(tx)

	res := tx.Limit(1).Find(&result)
	if res.Error != nil {
		return nil, res.Error
	}
	if res.RowsAffected == 0 {
		return nil, contract.ErrNotFound
	}

	if r.changeTracker != nil {
		if err := r.changeTracker.Before(&result, preloads...); err != nil {
			return nil, err
		}
	}

	return &result, nil
}

// GetListBySpec returns every entity matching spec. Preloads are applied first;
// a non-empty RawQuery runs with ctx, otherwise spec.Apply builds the query.
func (r *GenericSpecBaseRepository[T]) GetListBySpec(ctx context.Context, spec contract.Specification[T]) ([]T, error) {
	var result []T

	callCtx, cancel := applyTimeout(ctxWithSpecSoftDelete(ctx, spec), r.opts.DefaultTimeout)
	defer cancel()

	tx := r.baseDB(callCtx)
	preloads := spec.Preloads()

	if query, args := spec.RawQuery(); len(query) > 0 {
		res := tx.Raw(query, args...).Scan(&result)
		if res.Error != nil {
			return result, res.Error
		}
		if r.changeTracker != nil {
			for i := range result {
				if err := r.changeTracker.Before(&result[i], preloads...); err != nil {
					return nil, err
				}
			}
		}
		return result, nil
	}

	for _, p := range preloads {
		tx = tx.Preload(p)
	}
	tx = spec.Apply(tx)

	err := tx.Find(&result).Error
	if err != nil {
		return nil, err
	}

	if r.changeTracker != nil {
		for i := range result {
			if err := r.changeTracker.Before(&result[i], preloads...); err != nil {
				return nil, err
			}
		}
	}

	return result, nil
}

// GetPagedBySpec executes a paginated query based on spec and returns the page
// items, page item count, and total matching record count.
//
// pageNumber is zero-based (negative values clamp to 0). pageSize defaults to
// 10 when <= 0 and is capped by QueryConfig.MaxPageSize when configured.
func (r *GenericSpecBaseRepository[T]) GetPagedBySpec(ctx context.Context, spec contract.Specification[T], pageNumber, pageSize int, cachedTotalCount ...int) (result []T, count int, totalCount int64, err error) {
	if pageNumber < 0 {
		pageNumber = 0
	}
	if pageSize <= 0 {
		pageSize = 10
	}
	if r.opts.MaxPageSize > 0 && pageSize > r.opts.MaxPageSize {
		pageSize = r.opts.MaxPageSize
	}

	callCtx, cancel := applyTimeout(ctxWithSpecSoftDelete(ctx, spec), r.opts.DefaultTimeout)
	defer cancel()

	preloads := spec.Preloads()

	if query, args := spec.RawQuery(); len(query) > 0 {
		cleanQ, sanitizeErr := sanitizeRawSubquery(query)
		if sanitizeErr != nil {
			err = sanitizeErr
			return
		}
		pageSQL := fmt.Sprintf("SELECT * FROM (%s) AS _onyx_page LIMIT ? OFFSET ?", cleanQ)
		pageArgs := make([]any, 0, len(args)+2)
		pageArgs = append(pageArgs, args...)
		pageArgs = append(pageArgs, pageSize, pageSize*pageNumber)

		err = r.baseDB(callCtx).Raw(pageSQL, pageArgs...).Scan(&result).Error
		if err != nil {
			return
		}
		if r.changeTracker != nil {
			for i := range result {
				if err = r.changeTracker.Before(&result[i], preloads...); err != nil {
					return
				}
			}
		}
		count = len(result)
		if len(cachedTotalCount) != 0 {
			totalCount = int64(cachedTotalCount[0])
			return
		}
		countSQL := fmt.Sprintf("SELECT COUNT(*) FROM (%s) AS _onyx_cnt", cleanQ)
		err = r.baseDB(callCtx).Raw(countSQL, args...).Scan(&totalCount).Error
		return
	}

	pageTx := r.baseDB(callCtx)
	for _, p := range preloads {
		pageTx = pageTx.Preload(p)
	}
	pageTx = spec.Apply(pageTx)

	err = pageTx.Limit(pageSize).Offset(pageSize * pageNumber).Find(&result).Error
	if err != nil {
		return
	}
	if r.changeTracker != nil {
		for i := range result {
			if err = r.changeTracker.Before(&result[i], preloads...); err != nil {
				return
			}
		}
	}

	count = len(result)
	if len(cachedTotalCount) != 0 {
		totalCount = int64(cachedTotalCount[0])
		return
	}

	// Count against Model(new(T)) without pagination Limit/Offset, ORDER BY, or FOR UPDATE.
	countTx := stripCountIncompatibleClauses(spec.Apply(r.baseDB(callCtx).Model(new(T))))
	err = countTx.Count(&totalCount).Error
	return
}

// CountBySpec returns the number of entities matching spec.
// ORDER BY and FOR UPDATE clauses are stripped prior to counting so PostgreSQL
// aggregate queries remain valid. RawQuery specifications are wrapped as
// SELECT COUNT(*) FROM (<query>) AS _onyx_cnt after rejecting embedded ';'.
func (r *GenericSpecBaseRepository[T]) CountBySpec(ctx context.Context, spec contract.Specification[T]) (int64, error) {
	callCtx, cancel := applyTimeout(ctxWithSpecSoftDelete(ctx, spec), r.opts.DefaultTimeout)
	defer cancel()

	var total int64
	if spec != nil {
		if query, args := spec.RawQuery(); len(query) > 0 {
			cleanQ, err := sanitizeRawSubquery(query)
			if err != nil {
				return 0, err
			}
			countSQL := fmt.Sprintf("SELECT COUNT(*) FROM (%s) AS _onyx_cnt", cleanQ)
			err = r.baseDB(callCtx).Raw(countSQL, args...).Scan(&total).Error
			return total, err
		}
	}

	tx := r.baseDB(callCtx).Model(new(T))
	if spec != nil {
		tx = spec.Apply(tx)
	}
	err := stripCountIncompatibleClauses(tx).Count(&total).Error
	return total, err
}

// ExistsBySpec reports whether at least one entity matches spec.
func (r *GenericSpecBaseRepository[T]) ExistsBySpec(ctx context.Context, spec contract.Specification[T]) (bool, error) {
	n, err := r.CountBySpec(ctx, spec)
	if err != nil {
		return false, err
	}
	return n > 0, nil
}
