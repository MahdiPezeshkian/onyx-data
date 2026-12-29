package implementation

import (
	"github.com/MahdiPezeshkian/onyx-data/db/sql/contract"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

// funcSpec is a composable Specification[T] built from functional combinators.
type funcSpec[T any] struct {
	applyFn   func(*gorm.DB) *gorm.DB
	preloads  []string
	rawSQL    string
	rawArgs   []any
	hasSDMode bool
	sdMode    contract.SoftDeleteMode
}

func (s *funcSpec[T]) Apply(db *gorm.DB) *gorm.DB {
	if s.hasSDMode && db != nil && db.Statement != nil {
		db = db.WithContext(contract.WithSoftDeleteMode(db.Statement.Context, s.sdMode))
	}
	if s.applyFn != nil {
		return s.applyFn(db)
	}
	return db
}

func (s *funcSpec[T]) RawQuery() (string, []any) {
	return s.rawSQL, s.rawArgs
}

func (s *funcSpec[T]) Preloads() []string {
	return s.preloads
}

// softDeleteSpec wraps an inner Specification[T] and implements
// contract.SoftDeleteAware so repositories and testkit.SpecSQL observe the
// declared SoftDeleteMode (taking precedence over context).
type softDeleteSpec[T any] struct {
	inner contract.Specification[T]
	mode  contract.SoftDeleteMode
}

func (s *softDeleteSpec[T]) SoftDeleteMode() contract.SoftDeleteMode {
	return s.mode
}

func (s *softDeleteSpec[T]) Apply(db *gorm.DB) *gorm.DB {
	if db != nil && db.Statement != nil {
		db = db.WithContext(contract.WithSoftDeleteMode(db.Statement.Context, s.mode))
	}
	if s.inner != nil {
		return s.inner.Apply(db)
	}
	return db
}

func (s *softDeleteSpec[T]) RawQuery() (string, []any) {
	if s.inner != nil {
		return s.inner.RawQuery()
	}
	return "", nil
}

func (s *softDeleteSpec[T]) Preloads() []string {
	if s.inner != nil {
		return s.inner.Preloads()
	}
	return nil
}

// Where builds a specification that appends a GORM Where condition.
func Where[T any](query any, args ...any) contract.Specification[T] {
	copied := make([]any, len(args))
	copy(copied, args)
	return &funcSpec[T]{
		applyFn: func(db *gorm.DB) *gorm.DB {
			return db.Where(query, copied...)
		},
	}
}

// ForUpdate wraps spec (or creates a new spec if nil) with a SELECT ... FOR UPDATE lock.
func ForUpdate[T any](spec contract.Specification[T]) contract.Specification[T] {
	lock := &funcSpec[T]{
		applyFn: func(db *gorm.DB) *gorm.DB {
			return db.Clauses(clause.Locking{Strength: "UPDATE"})
		},
	}
	if spec == nil {
		return lock
	}
	return Combine[T](spec, lock)
}

// ForUpdateSkipLocked wraps spec (or creates a new spec if nil) with a
// SELECT ... FOR UPDATE SKIP LOCKED clause.
func ForUpdateSkipLocked[T any](spec contract.Specification[T]) contract.Specification[T] {
	lock := &funcSpec[T]{
		applyFn: func(db *gorm.DB) *gorm.DB {
			return db.Clauses(clause.Locking{Strength: "UPDATE", Options: "SKIP LOCKED"})
		},
	}
	if spec == nil {
		return lock
	}
	return Combine[T](spec, lock)
}

// WithPreloads attaches association preload paths to spec (or creates a new spec
// if spec is nil).
func WithPreloads[T any](spec contract.Specification[T], preloads ...string) contract.Specification[T] {
	pSpec := &funcSpec[T]{
		preloads: append([]string(nil), preloads...),
	}
	if spec == nil {
		return pSpec
	}
	return Combine[T](spec, pSpec)
}

// Combine merges multiple specifications into a single specification. Apply
// callbacks execute in order, Preloads are deduplicated in order, and if any
// constituent implements SoftDeleteAware, the last declared SoftDeleteMode wins.
func Combine[T any](specs ...contract.Specification[T]) contract.Specification[T] {
	var (
		filtered []contract.Specification[T]
		preloads []string
		seenP    = make(map[string]bool)
		hasSD    bool
		sdMode   contract.SoftDeleteMode
		rawSQL   string
		rawArgs  []any
	)
	for _, sp := range specs {
		if sp == nil {
			continue
		}
		filtered = append(filtered, sp)
		for _, p := range sp.Preloads() {
			if p != "" && !seenP[p] {
				seenP[p] = true
				preloads = append(preloads, p)
			}
		}
		if q, a := sp.RawQuery(); q != "" {
			rawSQL, rawArgs = q, a
		}
		if aware, ok := sp.(contract.SoftDeleteAware); ok {
			hasSD = true
			sdMode = aware.SoftDeleteMode()
		}
	}

	base := &funcSpec[T]{
		preloads: preloads,
		rawSQL:   rawSQL,
		rawArgs:  rawArgs,
		applyFn: func(db *gorm.DB) *gorm.DB {
			for _, sp := range filtered {
				db = sp.Apply(db)
			}
			return db
		},
	}
	if hasSD {
		return &softDeleteSpec[T]{inner: base, mode: sdMode}
	}
	return base
}

// IncludeDeleted wraps spec so soft-deleted rows are included alongside active rows.
// Takes precedence over context soft-delete mode.
func IncludeDeleted[T any](spec contract.Specification[T]) contract.Specification[T] {
	return &softDeleteSpec[T]{inner: spec, mode: contract.SoftDeleteIncludeDeleted}
}

// OnlyDeleted wraps spec so only soft-deleted rows are matched on the root query.
// Takes precedence over context soft-delete mode.
func OnlyDeleted[T any](spec contract.Specification[T]) contract.Specification[T] {
	return &softDeleteSpec[T]{inner: spec, mode: contract.SoftDeleteOnlyDeleted}
}

// ActiveOnly wraps spec so only active (non-deleted) rows are matched.
// Takes precedence over context soft-delete mode.
func ActiveOnly[T any](spec contract.Specification[T]) contract.Specification[T] {
	return &softDeleteSpec[T]{inner: spec, mode: contract.SoftDeleteActiveOnly}
}
