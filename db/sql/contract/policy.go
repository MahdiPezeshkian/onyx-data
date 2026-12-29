package contract

// SoftDeleteMode selects how soft-deleted rows are filtered on reads.
type SoftDeleteMode int

const (
	// SoftDeleteActiveOnly excludes soft-deleted rows (default).
	SoftDeleteActiveOnly SoftDeleteMode = iota
	// SoftDeleteIncludeDeleted returns both active and soft-deleted rows.
	SoftDeleteIncludeDeleted
	// SoftDeleteOnlyDeleted returns only soft-deleted rows (e.g. trash/GC).
	SoftDeleteOnlyDeleted
)

// String returns a human-readable representation of m.
func (m SoftDeleteMode) String() string {
	switch m {
	case SoftDeleteActiveOnly:
		return "active_only"
	case SoftDeleteIncludeDeleted:
		return "include_deleted"
	case SoftDeleteOnlyDeleted:
		return "only_deleted"
	default:
		return "unknown"
	}
}

// SoftDeletePreloadMode controls how preloaded associations are filtered when
// the root query runs in SoftDeleteOnlyDeleted mode.
type SoftDeletePreloadMode int

const (
	// PreloadIncludeAll loads all preloaded children regardless of their
	// soft-delete flag (default for OnlyDeleted so trashed aggregates stay intact).
	PreloadIncludeAll SoftDeletePreloadMode = iota
	// PreloadActiveOnly loads only active (non-deleted) preloaded children.
	PreloadActiveOnly
	// PreloadOnlyDeleted loads only soft-deleted preloaded children.
	PreloadOnlyDeleted
)

// DeletePolicy controls whether an entity deletion performs a soft or hard delete.
type DeletePolicy int

const (
	// DeletePolicySoft marks entities deleted via FlagColumn / TimestampColumn.
	DeletePolicySoft DeletePolicy = iota
	// DeletePolicyHard physically removes rows with SQL DELETE.
	DeletePolicyHard
)

// OrphanChildPolicy controls what Commit does to child entities removed from a
// tracked parent relation (has-many or has-one).
type OrphanChildPolicy int

const (
	// OrphanSoftDelete marks removed children soft-deleted (is_deleted=true, deleted_at=clock()).
	OrphanSoftDelete OrphanChildPolicy = iota
	// OrphanHardDelete executes a physical DELETE for removed children.
	OrphanHardDelete
	// OrphanDetach clears the child's foreign key (SET <fk> = NULL).
	OrphanDetach
	// OrphanIgnore leaves removed children untouched in the database.
	OrphanIgnore
	// OrphanDefault is a sentinel returned by OrphanPolicyProvider when a parent
	// does not override a specific relation and wants resolution to fall through
	// to the child's DeletePolicyProvider and then DeletionConfig.OrphanChildPolicy.
	OrphanDefault OrphanChildPolicy = -1
)

// DomainEventMode configures whether domain events collected from committed
// roots are dispatched after Commit.
type DomainEventMode int

const (
	// DomainEventsDisabled prevents domain events from being dispatched even if
	// a dispatcher is attached.
	DomainEventsDisabled DomainEventMode = iota
	// DomainEventsAfterCommit dispatches raised domain events after the database
	// transaction commits successfully.
	DomainEventsAfterCommit
)

// SoftDeleteAware may be implemented by a Specification to declare its soft-delete
// visibility mode. Specification mode takes precedence over context mode, which
// takes precedence over the default (SoftDeleteActiveOnly).
type SoftDeleteAware interface {
	SoftDeleteMode() SoftDeleteMode
}

// DeletePolicyProvider may be implemented by an entity model to override the
// UnitOfWork's default DeletePolicy (for example, hard-deleting grant rows in an
// otherwise soft-deleting system).
type DeletePolicyProvider interface {
	DeletePolicy() DeletePolicy
}

// OrphanPolicyProvider may be implemented by a parent entity to override the
// orphan child deletion policy for a specific relation field name.
type OrphanPolicyProvider interface {
	OrphanChildPolicy(relation string) OrphanChildPolicy
}

// Versioned may be implemented by an entity model to participate in optimistic
// concurrency control when RuntimeConfig.OptimisticLocking is enabled.
type Versioned interface {
	GetVersion() int64
	SetVersion(version int64)
}
