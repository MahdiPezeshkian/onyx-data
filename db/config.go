package db

import (
	"context"
	"log/slog"
	"time"

	"github.com/MahdiPezeshkian/onyx-data/db/sql/contract"
	"github.com/MahdiPezeshkian/onyx-data/db/sql/implementation"
)

// Re-export shared policies, modes, entity override interfaces, context helpers,
// and sentinel errors from db/sql/contract so callers have a single cohesive
// import path without duplicating types.
type (
	SoftDeleteMode        = contract.SoftDeleteMode
	SoftDeletePreloadMode = contract.SoftDeletePreloadMode
	DeletePolicy          = contract.DeletePolicy
	OrphanChildPolicy     = contract.OrphanChildPolicy
	DomainEventMode       = contract.DomainEventMode

	SoftDeleteAware       = contract.SoftDeleteAware
	DeletePolicyProvider  = contract.DeletePolicyProvider
	OrphanPolicyProvider  = contract.OrphanPolicyProvider
	Versioned             = contract.Versioned
	ReadRepository[T any] = contract.ReadRepository[T]
)

const (
	SoftDeleteActiveOnly     = contract.SoftDeleteActiveOnly
	SoftDeleteIncludeDeleted = contract.SoftDeleteIncludeDeleted
	SoftDeleteOnlyDeleted    = contract.SoftDeleteOnlyDeleted

	PreloadIncludeAll  = contract.PreloadIncludeAll
	PreloadActiveOnly  = contract.PreloadActiveOnly
	PreloadOnlyDeleted = contract.PreloadOnlyDeleted

	DeletePolicySoft = contract.DeletePolicySoft
	DeletePolicyHard = contract.DeletePolicyHard

	OrphanDefault    = contract.OrphanDefault
	OrphanSoftDelete = contract.OrphanSoftDelete
	OrphanHardDelete = contract.OrphanHardDelete
	OrphanDetach     = contract.OrphanDetach
	OrphanIgnore     = contract.OrphanIgnore

	DomainEventsDisabled    = contract.DomainEventsDisabled
	DomainEventsAfterCommit = contract.DomainEventsAfterCommit
)

var (
	ErrNotFound        = contract.ErrNotFound
	ErrNoTransaction   = contract.ErrNoTransaction
	ErrUntrackedEntity = contract.ErrUntrackedEntity
	ErrOptimisticLock  = contract.ErrOptimisticLock
	ErrTenantRequired  = contract.ErrTenantRequired
)

// Context helpers re-exported from db/sql/contract.
func WithIncludeDeleted(ctx context.Context) context.Context { return contract.WithIncludeDeleted(ctx) }
func WithOnlyDeleted(ctx context.Context) context.Context    { return contract.WithOnlyDeleted(ctx) }
func WithActiveOnly(ctx context.Context) context.Context     { return contract.WithActiveOnly(ctx) }
func WithTenant(ctx context.Context, tenantID any) context.Context {
	return contract.WithTenant(ctx, tenantID)
}
func BypassTenantScope(ctx context.Context) context.Context { return contract.BypassTenantScope(ctx) }

// Specification combinator re-exports from db/sql/implementation.
func Where[T any](query any, args ...any) contract.Specification[T] {
	return implementation.Where[T](query, args...)
}
func ForUpdate[T any](spec contract.Specification[T]) contract.Specification[T] {
	return implementation.ForUpdate[T](spec)
}
func ForUpdateSkipLocked[T any](spec contract.Specification[T]) contract.Specification[T] {
	return implementation.ForUpdateSkipLocked[T](spec)
}
func WithPreloads[T any](spec contract.Specification[T], preloads ...string) contract.Specification[T] {
	return implementation.WithPreloads[T](spec, preloads...)
}
func Combine[T any](specs ...contract.Specification[T]) contract.Specification[T] {
	return implementation.Combine[T](specs...)
}
func IncludeDeleted[T any](spec contract.Specification[T]) contract.Specification[T] {
	return implementation.IncludeDeleted[T](spec)
}
func OnlyDeleted[T any](spec contract.Specification[T]) contract.Specification[T] {
	return implementation.OnlyDeleted[T](spec)
}
func ActiveOnly[T any](spec contract.Specification[T]) contract.Specification[T] {
	return implementation.ActiveOnly[T](spec)
}

// SoftDeleteConfig configures automatic soft-delete filtering and column names.
type SoftDeleteConfig struct {
	// Enabled globally enables soft-delete features. When false, no GORM
	// soft-delete plugin is installed on the database handle.
	Enabled bool
	// AutoFilterQueries injects a table-qualified FlagColumn predicate on
	// every query, row scan, count, and preload for models having FlagColumn.
	AutoFilterQueries bool
	// OnlyDeletedPreloadMode controls how preloaded associations are filtered
	// when the root query runs in SoftDeleteOnlyDeleted mode. Defaults to
	// PreloadIncludeAll so children of a soft-deleted parent remain visible.
	OnlyDeletedPreloadMode SoftDeletePreloadMode
	// FlagColumn is the boolean soft-delete column name. Defaults to "is_deleted".
	FlagColumn string
	// TimestampColumn is the deletion timestamp column name. Defaults to "deleted_at".
	TimestampColumn string
}

// DeletionConfig configures default entity and orphan-child deletion policies.
type DeletionConfig struct {
	// DefaultDeletePolicy controls whether deletes default to soft or hard.
	DefaultDeletePolicy DeletePolicy
	// OrphanChildPolicy controls what Commit does when a child disappears from
	// a tracked parent relation (has-many or has-one).
	OrphanChildPolicy OrphanChildPolicy
	// RequirePreloadForOrphanDetection guards against accidentally deleting
	// database rows when an association slice was not preloaded (nil/empty in Before).
	RequirePreloadForOrphanDetection bool
}

// SafetyConfig configures transactional, tracking, and update safety guards.
type SafetyConfig struct {
	// TopologicalCommitOrder inserts Added parent->child, updates stably, and
	// deletes Removed child->parent.
	TopologicalCommitOrder bool
	// RequireTxForWrites returns ErrNoTransaction if Commit, write Delete,
	// CommandBaseRepository, or AdvisoryXactLock runs without Begin/BeginContext.
	RequireTxForWrites bool
	// RejectUntrackedUpdates returns ErrUntrackedEntity if Commit receives an
	// entity with a non-zero Id that was neither loaded from a WriteRepository
	// nor explicitly registered via TrackNew.
	RejectUntrackedUpdates bool
	// CheckRowsAffectedOnUpdate uses pure UPDATE statements and returns
	// ErrNotFound (or ErrOptimisticLock for Versioned models) when RowsAffected == 0.
	CheckRowsAffectedOnUpdate bool
}

// MultiTenancyConfig configures automatic tenant column scoping.
type MultiTenancyConfig struct {
	Enabled                 bool
	ColumnName              string // e.g. "org_id"
	FailClosedWithoutTenant bool
}

// QueryConfig configures query defaults and specification strictness.
type QueryConfig struct {
	DefaultTimeout    time.Duration
	MaxPageSize       int
	StrictFilterSpecs bool
}

// RuntimeConfig configures cross-cutting runtime hooks and services.
type RuntimeConfig struct {
	OptimisticLocking  bool
	Clock              func() time.Time
	DomainEvents       DomainEventMode
	EventDispatcher    EventDispatcher
	SlowQueryThreshold time.Duration
	Logger             *slog.Logger
}

// Config aggregates all configurable policies for a UnitOfWork.
type Config struct {
	SoftDelete   SoftDeleteConfig
	Deletion     DeletionConfig
	Safety       SafetyConfig
	MultiTenancy MultiTenancyConfig
	Query        QueryConfig
	Runtime      RuntimeConfig
}

// Option configures UnitOfWork construction.
type Option func(*uowOptions)

type uowOptions struct {
	cfg    Config
	hasCfg bool
}

// WithConfig supplies an explicit Config to NewUnitOfWork.
func WithConfig(cfg Config) Option {
	return func(o *uowOptions) {
		o.cfg = cfg
		o.hasCfg = true
	}
}

func utcClock() time.Time { return time.Now().UTC() }

func normalizeConfig(cfg Config) Config {
	if cfg.SoftDelete.FlagColumn == "" {
		cfg.SoftDelete.FlagColumn = "is_deleted"
	}
	if cfg.SoftDelete.TimestampColumn == "" {
		cfg.SoftDelete.TimestampColumn = "deleted_at"
	}
	if cfg.MultiTenancy.Enabled && cfg.MultiTenancy.ColumnName == "" {
		cfg.MultiTenancy.ColumnName = "org_id"
	}
	if cfg.Runtime.Clock == nil {
		cfg.Runtime.Clock = utcClock
	}
	return cfg
}

// SimpleHardDeleteConfig returns a preset for services without soft-delete:
// no soft-delete plugin is installed, deletes and orphan removals are physical
// DELETEs, and all safety guards are enabled.
func SimpleHardDeleteConfig() Config {
	return normalizeConfig(Config{
		SoftDelete: SoftDeleteConfig{
			Enabled:           false,
			AutoFilterQueries: false,
		},
		Deletion: DeletionConfig{
			DefaultDeletePolicy:              DeletePolicyHard,
			OrphanChildPolicy:                OrphanHardDelete,
			RequirePreloadForOrphanDetection: true,
		},
		Safety: SafetyConfig{
			TopologicalCommitOrder:    true,
			RequireTxForWrites:        true,
			RejectUntrackedUpdates:    true,
			CheckRowsAffectedOnUpdate: true,
		},
		Query: QueryConfig{
			StrictFilterSpecs: true,
		},
		Runtime: RuntimeConfig{
			Clock:        utcClock,
			DomainEvents: DomainEventsAfterCommit,
		},
	})
}

// EnterpriseDefaultConfig returns the recommended production preset:
// automatic table-qualified soft-delete filtering, soft-delete orphan handling,
// all safety and fail-closed filter guards enabled, MaxPageSize=100, and
// DefaultTimeout=15s.
func EnterpriseDefaultConfig() Config {
	return normalizeConfig(Config{
		SoftDelete: SoftDeleteConfig{
			Enabled:                true,
			AutoFilterQueries:      true,
			OnlyDeletedPreloadMode: PreloadIncludeAll,
			FlagColumn:             "is_deleted",
			TimestampColumn:        "deleted_at",
		},
		Deletion: DeletionConfig{
			DefaultDeletePolicy:              DeletePolicySoft,
			OrphanChildPolicy:                OrphanSoftDelete,
			RequirePreloadForOrphanDetection: true,
		},
		Safety: SafetyConfig{
			TopologicalCommitOrder:    true,
			RequireTxForWrites:        true,
			RejectUntrackedUpdates:    true,
			CheckRowsAffectedOnUpdate: true,
		},
		Query: QueryConfig{
			DefaultTimeout:    15 * time.Second,
			MaxPageSize:       100,
			StrictFilterSpecs: true,
		},
		Runtime: RuntimeConfig{
			Clock:        utcClock,
			DomainEvents: DomainEventsAfterCommit,
		},
	})
}

// LegacyCompatConfig returns a preset compatible with onyx-data v0.1.0 and
// v0.2.0 (including UseDispatcher and post-commit event collection) so existing
// services can upgrade without breaking changes before adopting stricter guards.
func LegacyCompatConfig() Config {
	return normalizeConfig(Config{
		SoftDelete: SoftDeleteConfig{
			Enabled:           false,
			AutoFilterQueries: false,
		},
		Deletion: DeletionConfig{
			DefaultDeletePolicy:              DeletePolicySoft,
			OrphanChildPolicy:                OrphanIgnore,
			RequirePreloadForOrphanDetection: true,
		},
		Safety: SafetyConfig{
			TopologicalCommitOrder:    true,
			RequireTxForWrites:        false,
			RejectUntrackedUpdates:    false,
			CheckRowsAffectedOnUpdate: false,
		},
		Query: QueryConfig{
			StrictFilterSpecs: false,
		},
		Runtime: RuntimeConfig{
			Clock:        utcClock,
			DomainEvents: DomainEventsAfterCommit,
		},
	})
}
