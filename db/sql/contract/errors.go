package contract

import "errors"

var (
	// ErrNotFound is returned when a lookup or guarded update matches zero rows.
	ErrNotFound = errors.New("onyx-data: record not found")

	// ErrNoTransaction is returned when a write operation or transaction-scoped
	// lock is attempted without an active transaction while RequireTxForWrites
	// is enabled.
	ErrNoTransaction = errors.New("onyx-data: active transaction required")

	// ErrUntrackedEntity is returned when Commit encounters an entity with a
	// non-zero Id that was neither loaded through a write repository nor
	// registered via TrackNew while RejectUntrackedUpdates is enabled.
	ErrUntrackedEntity = errors.New("onyx-data: untracked entity with non-zero id")

	// ErrOptimisticLock is returned when an optimistic-locked UPDATE matches
	// zero rows because the row version changed concurrently.
	ErrOptimisticLock = errors.New("onyx-data: optimistic lock conflict")

	// ErrTenantRequired is returned when MultiTenancy is enabled with
	// FailClosedWithoutTenant and no tenant id is present in context.
	ErrTenantRequired = errors.New("onyx-data: tenant id is required in context")
)
