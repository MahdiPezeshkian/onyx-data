package db

import (
	"context"
	"database/sql"
	"fmt"
	"reflect"
	"sort"
	"strings"
	"time"

	"github.com/MahdiPezeshkian/onyx-data/db/sql/contract"
	"github.com/MahdiPezeshkian/onyx-data/db/tracking"
	"github.com/MahdiPezeshkian/onyx-data/entity"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"
	"gorm.io/gorm/schema"
)

// UnitOfWork coordinates a set of read and write repositories over a single
// transaction. R is the caller's read repository aggregate type and W the write
// repository aggregate type; both are produced by the factories supplied to
// NewUnitOfWork.
//
// A UnitOfWork created by NewUnitOfWork has no transaction: reads use the root
// database handle and writes require Begin, BeginContext, or InTx.
type UnitOfWork[R any, W any] struct {
	db            *gorm.DB
	tx            *gorm.DB
	changeTracker *tracking.ChangeTracker
	disposed      bool
	tracking      bool

	cfg                  Config
	deletePolicyOverride *DeletePolicy
	orphanPolicyOverride *OrphanChildPolicy

	writeFactory func(RepositoryContext) W
	readFactory  func(RepositoryContext) R
	dispatcher   EventDispatcher
	afterCommit  []func(ctx context.Context)

	// WriteRepositories and ReadRepositories hold the aggregates built by the factories.
	WriteRepositories W
	ReadRepositories  R
}

// NewUnitOfWork creates a unit of work that is not yet transactional. The read
// and write factories may be nil; the corresponding repository aggregate is
// left at its zero value.
//
// When no WithConfig option is passed, NewUnitOfWork defaults to
// LegacyCompatConfig() to preserve v0.1.0 and v0.2.0 compatibility. Pass
// WithConfig(EnterpriseDefaultConfig()) or WithConfig(SimpleHardDeleteConfig())
// to enable automatic soft-delete filtering, orphan child policies, and safety
// guards.
//
// Note on GORM plugins: when SoftDelete (Enabled && AutoFilterQueries),
// MultiTenancy (Enabled), or SlowQueryThreshold (> 0 with Logger) is active,
// NewUnitOfWork registers the corresponding plugins via db.Use(...) directly on
// the supplied *gorm.DB handle. Pass a dedicated *gorm.DB handle if different
// UnitOfWork instances require isolated plugin callbacks.
func NewUnitOfWork[R any, W any](
	db *gorm.DB,
	readFactory func(RepositoryContext) R,
	writeFactory func(RepositoryContext) W,
	opts ...Option,
) *UnitOfWork[R, W] {
	uopts := uowOptions{cfg: LegacyCompatConfig()}
	for _, opt := range opts {
		if opt != nil {
			opt(&uopts)
		}
	}
	cfg := normalizeConfig(uopts.cfg)

	if db != nil {
		if cfg.SoftDelete.Enabled && cfg.SoftDelete.AutoFilterQueries {
			_ = db.Use(newSoftDeletePlugin(cfg.SoftDelete))
		}
		if cfg.MultiTenancy.Enabled {
			_ = db.Use(newTenancyPlugin(cfg.MultiTenancy))
		}
		if cfg.Runtime.SlowQueryThreshold > 0 && cfg.Runtime.Logger != nil {
			_ = db.Use(newSlowQueryPlugin(cfg.Runtime.SlowQueryThreshold, cfg.Runtime.Logger))
		}
	}

	uow := &UnitOfWork[R, W]{
		db:           db,
		tx:           db,
		cfg:          cfg,
		readFactory:  readFactory,
		writeFactory: writeFactory,
		dispatcher:   cfg.Runtime.EventDispatcher,
	}
	uow.initRepositories()
	return uow
}

// Config returns the normalized configuration attached to this unit of work.
func (u *UnitOfWork[R, W]) Config() Config {
	return u.cfg
}

// UseDispatcher sets the post-commit EventDispatcher (compatible with v0.2.0)
// and synchronizes it onto RuntimeConfig.EventDispatcher. When a non-nil
// dispatcher is supplied while DomainEvents is disabled, DomainEventsAfterCommit
// is enabled automatically. Begin and BeginContext copy the dispatcher onto
// transactional units of work.
func (u *UnitOfWork[R, W]) UseDispatcher(d EventDispatcher) {
	u.dispatcher = d
	u.cfg.Runtime.EventDispatcher = d
	if d != nil && u.cfg.Runtime.DomainEvents == DomainEventsDisabled {
		u.cfg.Runtime.DomainEvents = DomainEventsAfterCommit
	}
}

// WithDeletePolicy sets a per-transaction DeletePolicy override on u,
// rebuilds repositories so GenericRepository.Delete respects the override, and
// returns u.
func (u *UnitOfWork[R, W]) WithDeletePolicy(policy DeletePolicy) *UnitOfWork[R, W] {
	u.deletePolicyOverride = &policy
	u.initRepositories()
	return u
}

// WithOrphanPolicy sets a per-transaction OrphanChildPolicy override on u and returns u.
func (u *UnitOfWork[R, W]) WithOrphanPolicy(policy OrphanChildPolicy) *UnitOfWork[R, W] {
	u.orphanPolicyOverride = &policy
	return u
}

// TrackNew explicitly registers newly constructed aggregates (including
// entities with pre-assigned non-zero IDs) as intentional inserts so
// SafetyConfig.RejectUntrackedUpdates permits them on Commit.
func (u *UnitOfWork[R, W]) TrackNew(roots ...any) {
	if u.changeTracker == nil {
		return
	}
	u.changeTracker.TrackNew(roots...)
}

// AfterCommit registers a callback invoked in FIFO order strictly after the
// database transaction commits successfully. Callbacks are never run on
// rollback or commit failure.
func (u *UnitOfWork[R, W]) AfterCommit(fn func(ctx context.Context)) {
	if fn == nil {
		return
	}
	u.afterCommit = append(u.afterCommit, fn)
}

func (u *UnitOfWork[R, W]) newTracker() *tracking.ChangeTracker {
	return tracking.NewChangeTrackerWithOptions(tracking.TrackerOptions{
		RequirePreloadForOrphanDetection: u.cfg.Deletion.RequirePreloadForOrphanDetection,
		TopologicalCommitOrder:           u.cfg.Safety.TopologicalCommitOrder,
	})
}

// Begin opens a new transaction and returns a unit of work bound to it, with a
// fresh change tracker enabled. The receiver is left unchanged, so the same
// base unit of work can start further transactions.
func (u *UnitOfWork[R, W]) Begin() *UnitOfWork[R, W] {
	tx := u.db.Begin()
	nu := u.spawnTx(tx)
	return nu
}

// BeginContext opens a new transaction honoring ctx and optional sql.TxOptions,
// returning an error if ctx is already cancelled or starting the transaction fails.
func (u *UnitOfWork[R, W]) BeginContext(ctx context.Context, opts ...*sql.TxOptions) (*UnitOfWork[R, W], error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	tx := u.db.WithContext(ctx).Begin(opts...)
	if tx.Error != nil {
		return nil, tx.Error
	}
	return u.spawnTx(tx), nil
}

func (u *UnitOfWork[R, W]) spawnTx(tx *gorm.DB) *UnitOfWork[R, W] {
	nu := &UnitOfWork[R, W]{
		db:                   u.db,
		tx:                   tx,
		changeTracker:        u.newTracker(),
		tracking:             true,
		cfg:                  u.cfg,
		deletePolicyOverride: u.deletePolicyOverride,
		orphanPolicyOverride: u.orphanPolicyOverride,
		readFactory:          u.readFactory,
		writeFactory:         u.writeFactory,
		dispatcher:           u.effectiveDispatcher(),
	}
	nu.initRepositories()
	return nu
}

// InTx executes fn inside a transaction opened with BeginContext. If fn returns
// an error or panics, the transaction is rolled back automatically (and panics
// are re-panicked after rollback).
//
// Important: to persist tracked entity changes (Added/Updated/Removed), fn must
// call tx.Commit(ctx, roots...) explicitly. If fn returns nil without calling
// Commit or Rollback (for example, after direct repository/command operations),
// InTx commits the underlying SQL transaction automatically without walking
// aggregate roots.
func (u *UnitOfWork[R, W]) InTx(ctx context.Context, fn func(tx *UnitOfWork[R, W]) error, opts ...*sql.TxOptions) (err error) {
	tx, err := u.BeginContext(ctx, opts...)
	if err != nil {
		return err
	}
	defer func() {
		if r := recover(); r != nil {
			_ = tx.Rollback()
			panic(r)
		}
		if err != nil {
			_ = tx.Rollback()
		}
	}()

	err = fn(tx)
	if err != nil {
		return err
	}
	if !tx.disposed {
		return tx.Commit(ctx)
	}
	return nil
}

// AdvisoryXactLock acquires a PostgreSQL transaction-scoped exclusive advisory
// lock via pg_advisory_xact_lock(hashtextextended(?, 0)). Requires an active
// transaction and respects ctx cancellation/deadlines.
func (u *UnitOfWork[R, W]) AdvisoryXactLock(ctx context.Context, key string) error {
	return u.advisoryXactLock(ctx, key, false)
}

// AdvisoryXactLockShared acquires a PostgreSQL transaction-scoped shared
// advisory lock via pg_advisory_xact_lock_shared(hashtextextended(?, 0)).
// Requires an active transaction and respects ctx cancellation/deadlines.
func (u *UnitOfWork[R, W]) AdvisoryXactLockShared(ctx context.Context, key string) error {
	return u.advisoryXactLock(ctx, key, true)
}

func (u *UnitOfWork[R, W]) advisoryXactLock(ctx context.Context, key string, shared bool) error {
	if !u.tracking || u.tx == nil || u.disposed {
		return ErrNoTransaction
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	callCtx, cancel := u.applyQueryTimeout(ctx)
	defer cancel()

	sqlStmt := "SELECT pg_advisory_xact_lock(hashtextextended(?, 0))"
	if shared {
		sqlStmt = "SELECT pg_advisory_xact_lock_shared(hashtextextended(?, 0))"
	}
	return u.tx.WithContext(callCtx).Exec(sqlStmt, key).Error
}

func (u *UnitOfWork[R, W]) applyQueryTimeout(ctx context.Context) (context.Context, context.CancelFunc) {
	if ctx == nil {
		ctx = context.Background()
	}
	if u.cfg.Query.DefaultTimeout <= 0 {
		return ctx, func() {}
	}
	if _, hasDeadline := ctx.Deadline(); hasDeadline {
		return ctx, func() {}
	}
	return context.WithTimeout(ctx, u.cfg.Query.DefaultTimeout)
}

func (u *UnitOfWork[R, W]) effectiveDispatcher() EventDispatcher {
	if u.dispatcher != nil {
		return u.dispatcher
	}
	return u.cfg.Runtime.EventDispatcher
}

func (u *UnitOfWork[R, W]) clockNow() time.Time {
	if u.cfg.Runtime.Clock != nil {
		return u.cfg.Runtime.Clock()
	}
	return time.Now().UTC()
}

// RepositoryContext returns the context used to build repositories for this
// unit of work. changeTracker is nil until Begin/BeginContext has been called.
func (u *UnitOfWork[R, W]) RepositoryContext() RepositoryContext {
	return RepositoryContext{
		db:                   u.db,
		tx:                   u.tx,
		changeTracker:        u.changeTracker,
		cfg:                  u.cfg,
		inTx:                 u.tracking && !u.disposed,
		deletePolicyOverride: u.deletePolicyOverride,
	}
}

func (u *UnitOfWork[R, W]) initRepositories() {
	ctx := u.RepositoryContext()
	if u.readFactory != nil {
		u.ReadRepositories = u.readFactory(ctx)
	}
	if u.writeFactory != nil {
		u.WriteRepositories = u.writeFactory(ctx)
	}
}

// GetReadRepository returns a pointer to the read repository aggregate.
func (u *UnitOfWork[R, W]) GetReadRepository() *R {
	return &u.ReadRepositories
}

// GetWriteRepository returns a pointer to the write repository aggregate.
func (u *UnitOfWork[R, W]) GetWriteRepository() *W {
	return &u.WriteRepositories
}

// Commit tracks the change graphs reachable from roots, persists every detected
// change in deterministic topological order, commits the transaction, disposes
// the unit of work, runs AfterCommit hooks, and dispatches raised domain events
// via the configured EventDispatcher.
func (u *UnitOfWork[R, W]) Commit(ctx context.Context, roots ...any) (err error) {
	if !u.tracking || u.tx == nil || u.changeTracker == nil || u.disposed {
		return ErrNoTransaction
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		_ = u.Rollback()
		return err
	}

	var allChanges []tracking.Change
	var raised []entity.Event
	var holders []any

	for _, root := range roots {
		if root == nil {
			continue
		}
		chgs, trackErr := u.changeTracker.Track(root)
		if trackErr != nil {
			_ = u.Rollback()
			return trackErr
		}
		allChanges = append(allChanges, chgs...)

		if events := domainEvents(root); len(events) > 0 {
			raised = append(raised, events...)
			holders = append(holders, root)
		}
	}

	allChanges = deduplicateChanges(allChanges)

	if u.cfg.Safety.TopologicalCommitOrder && len(allChanges) > 1 {
		allChanges = sortChangesTopologically(allChanges)
	}

	for _, ch := range allChanges {
		switch ch.Status {
		case tracking.ChangeStatus.Added:
			if tracking.IsHardDeleted(ch.Data) {
				continue
			}
			if u.cfg.Safety.RejectUntrackedUpdates && ch.HasNonZeroID && !ch.ExplicitlyNew {
				_ = u.Rollback()
				return fmt.Errorf("%w: %s", ErrUntrackedEntity, ch.Key)
			}
			if err := u.tx.
				WithContext(ctx).
				Session(&gorm.Session{FullSaveAssociations: false}).
				Omit(clause.Associations).
				Create(ch.Data).Error; err != nil {
				_ = u.Rollback()
				return err
			}

		case tracking.ChangeStatus.Updated:
			if err := u.applyUpdate(ctx, ch); err != nil {
				_ = u.Rollback()
				return err
			}

		case tracking.ChangeStatus.Removed:
			if err := u.applyRemoved(ctx, ch); err != nil {
				_ = u.Rollback()
				return err
			}
		}
	}

	if err := u.tx.Commit().Error; err != nil {
		_ = u.Rollback()
		return err
	}

	hooks := u.afterCommit
	dispatcher := u.effectiveDispatcher()
	dispatchEvents := u.cfg.Runtime.DomainEvents == DomainEventsAfterCommit
	u.Dispose()

	for _, hook := range hooks {
		hook(ctx)
	}

	if dispatchEvents && dispatcher != nil && len(raised) > 0 {
		if err := dispatcher.Dispatch(ctx, raised); err != nil {
			return err
		}
		for _, root := range holders {
			clearDomainEvents(root)
		}
	}
	return nil
}

type changeDedupKey struct {
	status int
	key    string
	ptr    uintptr
}

func deduplicateChanges(changes []tracking.Change) []tracking.Change {
	if len(changes) <= 1 {
		return changes
	}
	seen := make(map[changeDedupKey]bool, len(changes))
	out := make([]tracking.Change, 0, len(changes))
	for _, ch := range changes {
		var dk changeDedupKey
		if ch.HasNonZeroID {
			dk = changeDedupKey{status: ch.Status, key: ch.Key}
		} else {
			rv := reflect.ValueOf(ch.Data)
			if !rv.IsValid() || rv.Kind() != reflect.Ptr || rv.IsNil() {
				// Never silently drop distinct value-struct inserts with zero Id.
				out = append(out, ch)
				continue
			}
			dk = changeDedupKey{status: ch.Status, key: ch.Key, ptr: rv.Pointer()}
		}
		if seen[dk] {
			continue
		}
		seen[dk] = true
		out = append(out, ch)
	}
	return out
}

func sortChangesTopologically(changes []tracking.Change) []tracking.Change {
	var added, updated, removed []tracking.Change
	for _, ch := range changes {
		switch ch.Status {
		case tracking.ChangeStatus.Added:
			added = append(added, ch)
		case tracking.ChangeStatus.Updated:
			updated = append(updated, ch)
		case tracking.ChangeStatus.Removed:
			removed = append(removed, ch)
		}
	}
	sort.SliceStable(added, func(i, j int) bool {
		if added[i].Depth != added[j].Depth {
			return added[i].Depth < added[j].Depth // parent -> child
		}
		return added[i].Order < added[j].Order
	})
	sort.SliceStable(updated, func(i, j int) bool {
		if updated[i].Depth != updated[j].Depth {
			return updated[i].Depth < updated[j].Depth
		}
		return updated[i].Order < updated[j].Order
	})
	sort.SliceStable(removed, func(i, j int) bool {
		if removed[i].Depth != removed[j].Depth {
			return removed[i].Depth > removed[j].Depth // child -> parent
		}
		return removed[i].Order > removed[j].Order
	})

	out := make([]tracking.Change, 0, len(changes))
	out = append(out, added...)
	out = append(out, updated...)
	out = append(out, removed...)
	return out
}

func (u *UnitOfWork[R, W]) resolveDeletePolicy(obj any) DeletePolicy {
	if u.deletePolicyOverride != nil {
		return *u.deletePolicyOverride
	}
	if provider, ok := obj.(contract.DeletePolicyProvider); ok {
		return provider.DeletePolicy()
	}
	return u.cfg.Deletion.DefaultDeletePolicy
}

func (u *UnitOfWork[R, W]) resolveOrphanPolicy(ch tracking.Change) OrphanChildPolicy {
	// Precedence: tx override > parent OrphanPolicyProvider > child DeletePolicyProvider > config default.
	if u.orphanPolicyOverride != nil {
		return *u.orphanPolicyOverride
	}
	if ch.Parent != nil {
		if provider, ok := ch.Parent.(contract.OrphanPolicyProvider); ok {
			if p := provider.OrphanChildPolicy(ch.Relation); p != OrphanDefault {
				return p
			}
		}
	}
	if ch.Data != nil {
		if provider, ok := ch.Data.(contract.DeletePolicyProvider); ok {
			if provider.DeletePolicy() == DeletePolicyHard {
				return OrphanHardDelete
			}
			return OrphanSoftDelete
		}
	}
	return u.cfg.Deletion.OrphanChildPolicy
}

func (u *UnitOfWork[R, W]) applyUpdate(ctx context.Context, ch tracking.Change) error {
	// Explicit HardDelete flag always physically deletes.
	if tracking.IsHardDeleted(ch.Data) {
		res := u.tx.WithContext(ctx).Delete(ch.Data)
		if res.Error != nil {
			return res.Error
		}
		if u.cfg.Safety.CheckRowsAffectedOnUpdate && res.RowsAffected == 0 {
			return ErrNotFound
		}
		return nil
	}

	// If marked soft-deleted but entity/tx/config policy demands hard delete, physically delete.
	if tracking.IsSoftDeleted(ch.Data) && u.resolveDeletePolicy(ch.Data) == DeletePolicyHard {
		res := u.tx.WithContext(ctx).Delete(ch.Data)
		if res.Error != nil {
			return res.Error
		}
		if u.cfg.Safety.CheckRowsAffectedOnUpdate && res.RowsAffected == 0 {
			return ErrNotFound
		}
		return nil
	}

	// Optimistic locking for Versioned models when enabled.
	if u.cfg.Runtime.OptimisticLocking {
		if versioned, ok := ch.Data.(contract.Versioned); ok {
			expected := versioned.GetVersion()
			versioned.SetVersion(expected + 1)

			res := u.tx.
				WithContext(ctx).
				Session(&gorm.Session{FullSaveAssociations: false}).
				Model(ch.Data).
				Select("*").
				Omit(clause.Associations).
				Where("version = ?", expected).
				Updates(ch.Data)
			if res.Error != nil {
				versioned.SetVersion(expected)
				return res.Error
			}
			if res.RowsAffected == 0 {
				versioned.SetVersion(expected)
				return ErrOptimisticLock
			}
			return nil
		}
	}

	// Safe UPDATE with RowsAffected check (never silently falls back to INSERT).
	if u.cfg.Safety.CheckRowsAffectedOnUpdate {
		res := u.tx.
			WithContext(ctx).
			Session(&gorm.Session{FullSaveAssociations: false}).
			Model(ch.Data).
			Select("*").
			Omit(clause.Associations).
			Updates(ch.Data)
		if res.Error != nil {
			return res.Error
		}
		if res.RowsAffected == 0 {
			return ErrNotFound
		}
		return nil
	}

	// LegacyCompat mode: preserve GORM Save semantics.
	return u.tx.
		WithContext(ctx).
		Session(&gorm.Session{FullSaveAssociations: false}).
		Omit(clause.Associations).
		Save(ch.Data).Error
}

func (u *UnitOfWork[R, W]) applyRemoved(ctx context.Context, ch tracking.Change) error {
	policy := u.resolveOrphanPolicy(ch)
	switch policy {
	case OrphanIgnore:
		return nil

	case OrphanHardDelete:
		return u.tx.WithContext(ctx).Delete(ch.Data).Error

	case OrphanSoftDelete:
		return u.softDeleteEntity(ctx, ch.Data)

	case OrphanDetach:
		fkCol, err := u.resolveForeignKeyColumn(ch.Parent, ch.Relation, ch.Data)
		if err != nil {
			return err
		}
		return u.tx.WithContext(ctx).
			Session(&gorm.Session{FullSaveAssociations: false}).
			Model(ch.Data).
			Update(fkCol, nil).Error

	default:
		return u.tx.WithContext(ctx).Delete(ch.Data).Error
	}
}

func (u *UnitOfWork[R, W]) softDeleteEntity(ctx context.Context, obj any) error {
	stmt := &gorm.Statement{DB: u.tx}
	if err := stmt.Parse(obj); err != nil {
		return err
	}
	flagCol := u.cfg.SoftDelete.FlagColumn
	tsCol := u.cfg.SoftDelete.TimestampColumn
	if _, hasFlag := stmt.Schema.FieldsByDBName[flagCol]; !hasFlag {
		// Fallback to physical delete only when the model has no soft-delete column.
		return u.tx.WithContext(ctx).Delete(obj).Error
	}

	now := u.clockNow()
	updates := map[string]any{
		flagCol: true,
	}
	if _, hasTS := stmt.Schema.FieldsByDBName[tsCol]; hasTS {
		updates[tsCol] = now
	}
	if _, hasUpdated := stmt.Schema.FieldsByDBName["updated_at"]; hasUpdated {
		updates["updated_at"] = now
	}

	return u.tx.WithContext(ctx).
		Session(&gorm.Session{FullSaveAssociations: false}).
		Model(obj).
		Updates(updates).Error
}

func (u *UnitOfWork[R, W]) resolveForeignKeyColumn(parent any, relation string, child any) (string, error) {
	if parent != nil && relation != "" {
		stmt := &gorm.Statement{DB: u.tx}
		if err := stmt.Parse(parent); err == nil && stmt.Schema != nil {
			if rel, ok := stmt.Schema.Relationships.Relations[relation]; ok {
				for _, ref := range rel.References {
					if ref.ForeignKey != nil && ref.ForeignKey.DBName != "" {
						return ref.ForeignKey.DBName, nil
					}
				}
			}
			// Explicit <ParentName>_id fallback only (never guess unrelated *ID columns).
			childStmt := &gorm.Statement{DB: u.tx}
			if err := childStmt.Parse(child); err == nil && childStmt.Schema != nil {
				parentName := strings.ToLower(stmt.Schema.Name) + "_id"
				if _, ok := childStmt.Schema.FieldsByDBName[parentName]; ok {
					return parentName, nil
				}
				namer := schema.NamingStrategy{}
				col := namer.ColumnName("", stmt.Schema.Name+"ID")
				if _, ok := childStmt.Schema.FieldsByDBName[col]; ok {
					return col, nil
				}
			}
		}
	}
	return "", fmt.Errorf("onyx-data: cannot determine foreign key column for relation %q", relation)
}

// Rollback aborts the transaction and disposes the unit of work. It is a no-op
// that returns nil when the unit of work has already been disposed or has no
// transaction.
func (u *UnitOfWork[R, W]) Rollback() error {
	if u.disposed || u.tx == nil || !u.tracking {
		return nil
	}
	err := u.tx.Rollback().Error
	u.Dispose()
	return err
}

// EnsureRollback rolls back the transaction if it is still active.
// It is safe to call after Commit, because Commit disposes the transaction.
// Designed to be used with 'defer' to automatically rollback on any error.
func (u *UnitOfWork[R, W]) EnsureRollback() {
	_ = u.Rollback()
}

// Dispose releases the transaction, change tracker, and post-commit hooks and
// marks the unit of work as disposed.
func (u *UnitOfWork[R, W]) Dispose() {
	if u.disposed {
		return
	}
	u.tx = nil
	u.changeTracker = nil
	u.afterCommit = nil
	u.disposed = true
}
