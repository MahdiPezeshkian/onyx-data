package db_test

import (
	"context"
	"database/sql/driver"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/MahdiPezeshkian/onyx-data/db"
	"github.com/MahdiPezeshkian/onyx-data/db/sql/implementation"
	"github.com/MahdiPezeshkian/onyx-data/entity"
	"github.com/MahdiPezeshkian/onyx-data/testkit"
	"gorm.io/gorm"
)

// -------------------- Domain Models for Tests --------------------

type orderItem struct {
	entity.BaseEntity[int]
	OrderID int
	SKU     string
}

func (orderItem) TableName() string { return "order_items" }

type orderProfile struct {
	entity.BaseEntity[int]
	OrderID int
	Note    string
}

func (orderProfile) TableName() string { return "order_profiles" }

type orderModel struct {
	entity.BaseEntity[int]
	OrgID   string
	Code    string
	Items   []orderItem   `gorm:"foreignKey:OrderID"`
	Profile *orderProfile `gorm:"foreignKey:OrderID"`
}

func (orderModel) TableName() string { return "orders" }

// hardDeleteGrant implements DeletePolicyProvider to force physical DELETE
// even in an EnterpriseDefaultConfig soft-delete system.
type hardDeleteGrant struct {
	entity.BaseEntity[int]
	NodeID int
	Role   string
}

func (hardDeleteGrant) TableName() string             { return "node_grants" }
func (hardDeleteGrant) DeletePolicy() db.DeletePolicy { return db.DeletePolicyHard }

type nodeWithGrants struct {
	entity.BaseEntity[int]
	Name   string
	Grants []hardDeleteGrant `gorm:"foreignKey:NodeID"`
}

func (nodeWithGrants) TableName() string { return "nodes" }

// parentWithOrphanOverride implements OrphanPolicyProvider per relation name.
type parentWithOrphanOverride struct {
	entity.BaseEntity[int]
	Name  string
	Items []orderItem `gorm:"foreignKey:OrderID"`
}

func (parentWithOrphanOverride) TableName() string { return "orders" }
func (parentWithOrphanOverride) OrphanChildPolicy(relation string) db.OrphanChildPolicy {
	if relation == "Items" {
		return db.OrphanDetach
	}
	return db.OrphanSoftDelete
}

// plainAuditModel has NO is_deleted column -> softDeletePlugin must leave it untouched.
type plainAuditModel struct {
	ID      int
	Message string
}

func (plainAuditModel) TableName() string { return "audit_logs" }

// versionedDoc implements Versioned for OptimisticLocking tests.
type versionedDoc struct {
	entity.BaseEntity[int]
	Title   string
	Version int64
}

func (versionedDoc) TableName() string     { return "documents" }
func (d *versionedDoc) GetVersion() int64  { return d.Version }
func (d *versionedDoc) SetVersion(v int64) { d.Version = v }

// Multi-level 3-tier aggregate for topological commit order tests.
type topoTask struct {
	entity.BaseEntity[int]
	ProjectID int
	Title     string
}

func (topoTask) TableName() string { return "tasks" }

type topoProject struct {
	entity.BaseEntity[int]
	OrgID int
	Name  string
	Tasks []topoTask `gorm:"foreignKey:ProjectID"`
}

func (topoProject) TableName() string { return "projects" }

type topoOrg struct {
	entity.BaseEntity[int]
	Name     string
	Projects []topoProject `gorm:"foreignKey:OrgID"`
}

func (topoOrg) TableName() string { return "orgs" }

// Repo collections
type readSet struct {
	Orders *implementation.ReadOnlyRepository[orderModel]
	Audits *implementation.ReadOnlyRepository[plainAuditModel]
}

type writeSet struct {
	Orders *implementation.GenericRepository[orderModel]
	Docs   *implementation.GenericRepository[versionedDoc]
	Nodes  *implementation.GenericRepository[nodeWithGrants]
	Cmd    *implementation.CommandBaseRepository
}

func newReadSet(ctx db.RepositoryContext) readSet {
	return readSet{
		Orders: db.NewReadOnlyRepository[orderModel](ctx),
		Audits: db.NewReadOnlyRepository[plainAuditModel](ctx),
	}
}

func newWriteSet(ctx db.RepositoryContext) writeSet {
	return writeSet{
		Orders: db.NewWriteRepository[orderModel](ctx),
		Docs:   db.NewWriteRepository[versionedDoc](ctx),
		Nodes:  db.NewWriteRepository[nodeWithGrants](ctx),
		Cmd:    db.NewCommandRepository(ctx),
	}
}

type simpleUpdateCmd struct {
	sql  string
	args []any
}

func (c simpleUpdateCmd) RawUpdateQuery() (string, []any) { return c.sql, c.args }

type testEvent struct {
	id   string
	name string
}

func (e testEvent) EventName() string     { return e.name }
func (e testEvent) OccurredAt() time.Time { return time.Unix(1700000000, 0).UTC() }
func (e testEvent) EventID() string       { return e.id }

type testDispatcher struct {
	events []entity.Event
}

func (d *testDispatcher) Dispatch(_ context.Context, events []entity.Event) error {
	d.events = append(d.events, events...)
	return nil
}

// -------------------- 1. Soft-Delete Auto-Filter & 3-Mode Opt-Out --------------------

func TestSoftDeleteAutoFilterAcrossQueriesJoinsCountAndPreload(t *testing.T) {
	gdb, rec := testkit.NewTxRecorderDB(t)
	uow := db.NewUnitOfWork(gdb, newReadSet, newWriteSet, db.WithConfig(db.EnterpriseDefaultConfig()))
	ctx := context.Background()

	// 1. GetByID injects table-qualified "orders"."is_deleted" = $1 (false)
	rec.OnQueryOnce(`FROM "orders"`, []string{"id", "code"}, [][]driver.Value{{int64(1), "ORD-1"}}, nil)
	if _, err := uow.ReadRepositories.Orders.GetByID(ctx, 1); err != nil {
		t.Fatalf("GetByID: %v", err)
	}
	assertLastQueryHas(t, rec, `"orders"."is_deleted" = $`, false)

	// 2. JOIN query stays unambiguous because condition is table-qualified.
	rec.Reset()
	joinSpec := joinOrdersSpec{}
	if _, err := uow.ReadRepositories.Orders.GetListBySpec(ctx, joinSpec); err != nil {
		t.Fatalf("JOIN GetListBySpec: %v", err)
	}
	assertLastQueryHas(t, rec, `"orders"."is_deleted" = $`, false)

	// 3. CountBySpec injects table-qualified filter.
	rec.Reset()
	if _, err := uow.ReadRepositories.Orders.CountBySpec(ctx, db.Where[orderModel]("code = ?", "ORD-1")); err != nil {
		t.Fatalf("CountBySpec: %v", err)
	}
	assertLastQueryHas(t, rec, `"orders"."is_deleted" = $`, false)

	// 4. Preload in default ActiveOnly mode filters BOTH root ("orders") AND preloaded children ("order_items").
	rec.Reset()
	rec.OnQueryOnce(`FROM "orders"`, []string{"id", "code"}, [][]driver.Value{{int64(1), "ORD-1"}}, nil)
	rec.OnQueryOnce(`FROM "order_items"`, []string{"id", "order_id", "sku"}, [][]driver.Value{{int64(10), int64(1), "SKU-1"}}, nil)
	if _, err := uow.ReadRepositories.Orders.GetByIDWithPreload(ctx, 1, "Items"); err != nil {
		t.Fatalf("GetByIDWithPreload: %v", err)
	}
	if len(rec.Queries) != 2 {
		t.Fatalf("expected 2 queries (root + preload), got %d: %+v", len(rec.Queries), rec.Queries)
	}
	if !strings.Contains(rec.Queries[0].Query, `"orders"."is_deleted" =`) {
		t.Fatalf("root query missing table-qualified soft-delete filter: %q", rec.Queries[0].Query)
	}
	if !strings.Contains(rec.Queries[1].Query, `"order_items"."is_deleted" =`) {
		t.Fatalf("preload query missing table-qualified soft-delete filter: %q", rec.Queries[1].Query)
	}

	// 5. Model without is_deleted column must NOT receive any soft-delete predicate.
	rec.Reset()
	if _, err := uow.ReadRepositories.Audits.GetAll(ctx); err != nil {
		t.Fatalf("Audits GetAll: %v", err)
	}
	if len(rec.Queries) != 1 || strings.Contains(rec.Queries[0].Query, "is_deleted") {
		t.Fatalf("model without is_deleted must not be filtered: %+v", rec.Queries)
	}
}

type joinOrdersSpec struct{}

func (joinOrdersSpec) Apply(tx *gorm.DB) *gorm.DB {
	return tx.Joins(`JOIN "order_items" ON "order_items"."order_id" = "orders"."id"`)
}
func (joinOrdersSpec) RawQuery() (string, []any) { return "", nil }
func (joinOrdersSpec) Preloads() []string        { return nil }

func TestSoftDeleteThreeModesAndPrioritySpecOverContext(t *testing.T) {
	gdb, rec := testkit.NewTxRecorderDB(t)
	uow := db.NewUnitOfWork(gdb, newReadSet, newWriteSet, db.WithConfig(db.EnterpriseDefaultConfig()))
	baseSpec := db.Where[orderModel]("code = ?", "X")

	// Context: IncludeDeleted -> no is_deleted filter
	rec.Reset()
	_, _ = uow.ReadRepositories.Orders.GetListBySpec(db.WithIncludeDeleted(context.Background()), baseSpec)
	if strings.Contains(rec.Queries[0].Query, "is_deleted") {
		t.Fatalf("WithIncludeDeleted must omit is_deleted filter, got %q", rec.Queries[0].Query)
	}

	// Context: OnlyDeleted -> is_deleted = true
	rec.Reset()
	_, _ = uow.ReadRepositories.Orders.GetListBySpec(db.WithOnlyDeleted(context.Background()), baseSpec)
	assertLastQueryHas(t, rec, `"orders"."is_deleted" = $`, true)

	// Priority: Spec > Context (ctx=OnlyDeleted, spec=IncludeDeleted -> IncludeDeleted wins!)
	rec.Reset()
	_, _ = uow.ReadRepositories.Orders.GetListBySpec(db.WithOnlyDeleted(context.Background()), db.IncludeDeleted[orderModel](baseSpec))
	if strings.Contains(rec.Queries[0].Query, "is_deleted") {
		t.Fatalf("Spec IncludeDeleted must override Context OnlyDeleted, got %q", rec.Queries[0].Query)
	}

	// Priority: Spec > Context (ctx=IncludeDeleted, spec=ActiveOnly -> ActiveOnly wins!)
	rec.Reset()
	_, _ = uow.ReadRepositories.Orders.GetListBySpec(db.WithIncludeDeleted(context.Background()), db.ActiveOnly[orderModel](baseSpec))
	assertLastQueryHas(t, rec, `"orders"."is_deleted" = $`, false)

	// Priority: Spec > Context (ctx=ActiveOnly, spec=OnlyDeleted -> OnlyDeleted wins!)
	rec.Reset()
	_, _ = uow.ReadRepositories.Orders.GetListBySpec(db.WithActiveOnly(context.Background()), db.OnlyDeleted[orderModel](baseSpec))
	assertLastQueryHas(t, rec, `"orders"."is_deleted" = $`, true)
}

func TestSoftDeleteOnlyDeletedPreloadModes(t *testing.T) {
	cases := []struct {
		name               string
		preloadMode        db.SoftDeletePreloadMode
		wantChildFiltered  bool
		wantChildBoolValue bool
	}{
		{"PreloadIncludeAll (default)", db.PreloadIncludeAll, false, false},
		{"PreloadActiveOnly", db.PreloadActiveOnly, true, false},
		{"PreloadOnlyDeleted", db.PreloadOnlyDeleted, true, true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			gdb, rec := testkit.NewTxRecorderDB(t)
			cfg := db.EnterpriseDefaultConfig()
			cfg.SoftDelete.OnlyDeletedPreloadMode = tc.preloadMode
			uow := db.NewUnitOfWork(gdb, newReadSet, newWriteSet, db.WithConfig(cfg))

			rec.OnQueryOnce(`FROM "orders"`, []string{"id", "code", "is_deleted"}, [][]driver.Value{{int64(1), "TRASH", true}}, nil)
			rec.OnQueryOnce(`FROM "order_items"`, []string{"id", "order_id", "sku"}, [][]driver.Value{{int64(10), int64(1), "S1"}}, nil)

			spec := db.OnlyDeleted[orderModel](db.WithPreloads[orderModel](db.Where[orderModel]("id = ?", 1), "Items"))
			if _, err := uow.ReadRepositories.Orders.GetListBySpec(context.Background(), spec); err != nil {
				t.Fatalf("GetListBySpec: %v", err)
			}
			if len(rec.Queries) != 2 {
				t.Fatalf("expected 2 queries, got %d: %+v", len(rec.Queries), rec.Queries)
			}
			// Root must always filter is_deleted = true
			if !strings.Contains(rec.Queries[0].Query, `"orders"."is_deleted" =`) || !containsArg(rec.Queries[0].Args, true) {
				t.Fatalf("root must filter is_deleted=true, got %+v", rec.Queries[0])
			}
			childQ := rec.Queries[1]
			hasChildFilter := strings.Contains(childQ.Query, `"order_items"."is_deleted" =`)
			if tc.wantChildFiltered != hasChildFilter {
				t.Fatalf("child filter mismatch: wantFiltered=%v query=%q", tc.wantChildFiltered, childQ.Query)
			}
			if tc.wantChildFiltered && !containsArg(childQ.Args, tc.wantChildBoolValue) {
				t.Fatalf("child filter arg mismatch: want %v, got %+v", tc.wantChildBoolValue, childQ.Args)
			}
		})
	}
}

func TestSoftDeleteDisabledInstallsNoPlugin(t *testing.T) {
	gdb, rec := testkit.NewTxRecorderDB(t)
	uow := db.NewUnitOfWork(gdb, newReadSet, newWriteSet, db.WithConfig(db.SimpleHardDeleteConfig()))

	if _, exists := gdb.Plugins["onyx:soft_delete"]; exists {
		t.Fatal("softDeletePlugin must NOT be installed when SoftDelete.Enabled == false")
	}
	_, _ = uow.ReadRepositories.Orders.GetAll(context.Background())
	if len(rec.Queries) != 1 || strings.Contains(rec.Queries[0].Query, "is_deleted") {
		t.Fatalf("disabled soft delete must not inject is_deleted: %+v", rec.Queries)
	}
}

// -------------------- 2. Orphan Child Policies, Entity Overrides & Unloaded-Slice Guard --------------------

func TestOrphanChildAllFourPolicies(t *testing.T) {
	fixedNow := time.Date(2026, 6, 15, 12, 0, 0, 0, time.UTC)

	runOrphanScenario := func(t *testing.T, policy db.OrphanChildPolicy) *testkit.TxRecorder {
		t.Helper()
		gdb, rec := testkit.NewTxRecorderDB(t)
		cfg := db.EnterpriseDefaultConfig()
		cfg.Deletion.OrphanChildPolicy = policy
		cfg.Runtime.Clock = func() time.Time { return fixedNow }
		uow := db.NewUnitOfWork(gdb, newReadSet, newWriteSet, db.WithConfig(cfg))

		rec.OnQueryOnce(`FROM "orders"`, []string{"id", "code"}, [][]driver.Value{{int64(1), "O-1"}}, nil)
		rec.OnQueryOnce(`FROM "order_items"`, []string{"id", "order_id", "sku"}, [][]driver.Value{
			{int64(10), int64(1), "KEEP"},
			{int64(11), int64(1), "REMOVE"},
		}, nil)

		tx, err := uow.BeginContext(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		order, err := tx.WriteRepositories.Orders.GetByIDWithPreload(context.Background(), 1, "Items")
		if err != nil {
			t.Fatal(err)
		}
		// Drop item 11 from the eager-loaded slice.
		order.Items = order.Items[:1]
		if err := tx.Commit(context.Background(), order); err != nil {
			t.Fatalf("Commit failed: %v", err)
		}
		return rec
	}

	t.Run("OrphanHardDelete", func(t *testing.T) {
		rec := runOrphanScenario(t, db.OrphanHardDelete)
		if !hasExecMatching(rec, `DELETE FROM "order_items"`) {
			t.Fatalf("expected physical DELETE on order_items, got execs: %+v", rec.Execs)
		}
	})

	t.Run("OrphanSoftDelete", func(t *testing.T) {
		rec := runOrphanScenario(t, db.OrphanSoftDelete)
		found := false
		for _, ex := range rec.Execs {
			if strings.Contains(ex.Query, `UPDATE "order_items"`) &&
				strings.Contains(ex.Query, `"is_deleted"`) &&
				strings.Contains(ex.Query, `"deleted_at"`) &&
				containsArg(ex.Args, true) &&
				containsArg(ex.Args, fixedNow) {
				found = true
			}
		}
		if !found {
			t.Fatalf("expected soft-delete UPDATE with clock() on order_items, got execs: %+v", rec.Execs)
		}
	})

	t.Run("OrphanDetach", func(t *testing.T) {
		rec := runOrphanScenario(t, db.OrphanDetach)
		found := false
		for _, ex := range rec.Execs {
			if strings.Contains(ex.Query, `UPDATE "order_items"`) &&
				strings.Contains(ex.Query, `"order_id"=`) &&
				containsArg(ex.Args, nil) {
				found = true
			}
		}
		if !found {
			t.Fatalf("expected detach UPDATE SET order_id = NULL, got execs: %+v", rec.Execs)
		}
	})

	t.Run("OrphanIgnore", func(t *testing.T) {
		rec := runOrphanScenario(t, db.OrphanIgnore)
		if len(rec.Execs) != 0 {
			t.Fatalf("expected zero execs for OrphanIgnore, got %+v", rec.Execs)
		}
	})
}

func TestEntityLevelPolicyOverrides(t *testing.T) {
	t.Run("DeletePolicyProvider forces hard delete inside soft-delete system", func(t *testing.T) {
		gdb, rec := testkit.NewTxRecorderDB(t)
		uow := db.NewUnitOfWork(gdb, newReadSet, newWriteSet, db.WithConfig(db.EnterpriseDefaultConfig()))

		rec.OnQueryOnce(`FROM "nodes"`, []string{"id", "name"}, [][]driver.Value{{int64(1), "N1"}}, nil)
		rec.OnQueryOnce(`FROM "node_grants"`, []string{"id", "node_id", "role"}, [][]driver.Value{{int64(50), int64(1), "editor"}}, nil)

		tx, err := uow.BeginContext(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		node, err := tx.WriteRepositories.Nodes.GetByIDWithPreload(context.Background(), 1, "Grants")
		if err != nil {
			t.Fatal(err)
		}
		node.Grants = nil
		if err := tx.Commit(context.Background(), node); err != nil {
			t.Fatalf("Commit: %v", err)
		}
		if !hasExecMatching(rec, `DELETE FROM "node_grants"`) {
			t.Fatalf("expected physical DELETE from DeletePolicyProvider override, got %+v", rec.Execs)
		}
	})

	t.Run("OrphanPolicyProvider on parent overrides relation policy", func(t *testing.T) {
		gdb, rec := testkit.NewTxRecorderDB(t)
		type pwRepos struct {
			Parents *implementation.GenericRepository[parentWithOrphanOverride]
		}
		uow := db.NewUnitOfWork[struct{}, pwRepos](gdb, nil, func(c db.RepositoryContext) pwRepos {
			return pwRepos{Parents: db.NewWriteRepository[parentWithOrphanOverride](c)}
		}, db.WithConfig(db.EnterpriseDefaultConfig()))

		rec.OnQueryOnce(`FROM "orders"`, []string{"id", "name"}, [][]driver.Value{{int64(1), "P1"}}, nil)
		rec.OnQueryOnce(`FROM "order_items"`, []string{"id", "order_id", "sku"}, [][]driver.Value{{int64(77), int64(1), "X"}}, nil)

		tx, err := uow.BeginContext(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		p, err := tx.WriteRepositories.Parents.GetByIDWithPreload(context.Background(), 1, "Items")
		if err != nil {
			t.Fatal(err)
		}
		p.Items = nil
		if err := tx.Commit(context.Background(), p); err != nil {
			t.Fatal(err)
		}
		if !hasExecMatching(rec, `UPDATE "order_items" SET "order_id"=`) {
			t.Fatalf("expected parent OrphanPolicyProvider to trigger detach, got %+v", rec.Execs)
		}
	})
}

func TestUnloadedSliceNeverDeletesChildrenInCommit(t *testing.T) {
	gdb, rec := testkit.NewTxRecorderDB(t)
	uow := db.NewUnitOfWork(gdb, newReadSet, newWriteSet, db.WithConfig(db.EnterpriseDefaultConfig()))

	// Load order WITHOUT Preload("Items") -> order.Items is nil!
	rec.OnQueryOnce(`FROM "orders"`, []string{"id", "code"}, [][]driver.Value{{int64(1), "BEFORE"}}, nil)

	tx, err := uow.BeginContext(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	order, err := tx.WriteRepositories.Orders.GetByID(context.Background(), 1)
	if err != nil {
		t.Fatal(err)
	}
	order.Code = "AFTER"
	if err := tx.Commit(context.Background(), order); err != nil {
		t.Fatal(err)
	}
	for _, ex := range rec.Execs {
		if strings.Contains(ex.Query, `"order_items"`) {
			t.Fatalf("unloaded Items slice must NEVER touch order_items table: %+v", ex)
		}
	}
	if !hasExecMatching(rec, `UPDATE "orders"`) {
		t.Fatalf("expected parent UPDATE, got %+v", rec.Execs)
	}
}

func TestHasOneRelationOrphanRemovalInCommit(t *testing.T) {
	gdb, rec := testkit.NewTxRecorderDB(t)
	cfg := db.SimpleHardDeleteConfig()
	uow := db.NewUnitOfWork(gdb, newReadSet, newWriteSet, db.WithConfig(cfg))

	rec.OnQueryOnce(`FROM "orders"`, []string{"id", "code"}, [][]driver.Value{{int64(1), "O1"}}, nil)
	rec.OnQueryOnce(`FROM "order_profiles"`, []string{"id", "order_id", "note"}, [][]driver.Value{{int64(5), int64(1), "vip"}}, nil)

	tx, err := uow.BeginContext(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	order, err := tx.WriteRepositories.Orders.GetByIDWithPreload(context.Background(), 1, "Profile")
	if err != nil {
		t.Fatal(err)
	}
	order.Profile = nil
	if err := tx.Commit(context.Background(), order); err != nil {
		t.Fatal(err)
	}
	if !hasExecMatching(rec, `DELETE FROM "order_profiles"`) {
		t.Fatalf("expected has-one Profile removal DELETE, got %+v", rec.Execs)
	}
}

// -------------------- 3. Topological Commit Order in UnitOfWork --------------------

func TestTopologicalCommitOrderInsertAndDelete(t *testing.T) {
	type topoRepos struct {
		Orgs *implementation.GenericRepository[topoOrg]
	}
	factory := func(c db.RepositoryContext) topoRepos {
		return topoRepos{Orgs: db.NewWriteRepository[topoOrg](c)}
	}

	t.Run("INSERT order parent -> child -> grandchild", func(t *testing.T) {
		gdb, rec := testkit.NewTxRecorderDB(t)
		uow := db.NewUnitOfWork[struct{}, topoRepos](gdb, nil, factory, db.WithConfig(db.SimpleHardDeleteConfig()))

		org := &topoOrg{
			BaseEntity: entity.Initial(1),
			Name:       "Org1",
			Projects: []topoProject{
				{
					BaseEntity: entity.Initial(10),
					OrgID:      1,
					Name:       "Proj1",
					Tasks: []topoTask{
						{BaseEntity: entity.Initial(100), ProjectID: 10, Title: "Task1"},
					},
				},
			},
		}

		err := uow.InTx(context.Background(), func(tx *db.UnitOfWork[struct{}, topoRepos]) error {
			tx.TrackNew(org)
			return tx.Commit(context.Background(), org)
		})
		if err != nil {
			t.Fatal(err)
		}
		if len(rec.Execs) != 3 {
			t.Fatalf("expected 3 INSERTs, got %d: %+v", len(rec.Execs), rec.Execs)
		}
		if !strings.Contains(rec.Execs[0].Query, `INSERT INTO "orgs"`) ||
			!strings.Contains(rec.Execs[1].Query, `INSERT INTO "projects"`) ||
			!strings.Contains(rec.Execs[2].Query, `INSERT INTO "tasks"`) {
			t.Fatalf("wrong INSERT topological order: %+v", rec.Execs)
		}
	})

	t.Run("DELETE order grandchild -> child", func(t *testing.T) {
		gdb, rec := testkit.NewTxRecorderDB(t)
		uow := db.NewUnitOfWork[struct{}, topoRepos](gdb, nil, factory, db.WithConfig(db.SimpleHardDeleteConfig()))

		rec.OnQueryOnce(`FROM "orgs"`, []string{"id", "name"}, [][]driver.Value{{int64(1), "Org1"}}, nil)
		rec.OnQueryOnce(`FROM "projects"`, []string{"id", "org_id", "name"}, [][]driver.Value{{int64(10), int64(1), "Proj1"}}, nil)
		rec.OnQueryOnce(`FROM "tasks"`, []string{"id", "project_id", "title"}, [][]driver.Value{{int64(100), int64(10), "Task1"}}, nil)

		tx, err := uow.BeginContext(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		org, err := tx.WriteRepositories.Orgs.GetByIDWithPreload(context.Background(), 1, "Projects.Tasks")
		if err != nil {
			t.Fatal(err)
		}
		org.Projects = nil
		if err := tx.Commit(context.Background(), org); err != nil {
			t.Fatal(err)
		}
		if len(rec.Execs) != 2 {
			t.Fatalf("expected 2 DELETEs, got %d: %+v", len(rec.Execs), rec.Execs)
		}
		if !strings.Contains(rec.Execs[0].Query, `DELETE FROM "tasks"`) ||
			!strings.Contains(rec.Execs[1].Query, `DELETE FROM "projects"`) {
			t.Fatalf("wrong DELETE topological order (must be tasks then projects): %+v", rec.Execs)
		}
	})
}

// -------------------- 4. Safety Guards, InTx, AdvisoryLock, AfterCommit, MultiTenancy --------------------

func TestSafetyGuardsRequireTxRejectUntrackedCheckRowsAndOptimisticLock(t *testing.T) {
	t.Run("RequireTxForWrites rejects writes outside Begin", func(t *testing.T) {
		gdb, _ := testkit.NewTxRecorderDB(t)
		uow := db.NewUnitOfWork(gdb, newReadSet, newWriteSet, db.WithConfig(db.EnterpriseDefaultConfig()))
		ctx := context.Background()

		if err := uow.Commit(ctx); !errors.Is(err, db.ErrNoTransaction) {
			t.Fatalf("Commit without Begin: want ErrNoTransaction, got %v", err)
		}
		if err := uow.WriteRepositories.Orders.Delete(ctx, 1); !errors.Is(err, db.ErrNoTransaction) {
			t.Fatalf("WriteRepo.Delete without Begin: want ErrNoTransaction, got %v", err)
		}
		if _, err := uow.WriteRepositories.Cmd.ApplyUpdateCommand(ctx, simpleUpdateCmd{
			sql:  "UPDATE orders SET code = ? WHERE id = ?",
			args: []any{"X", 1},
		}); !errors.Is(err, db.ErrNoTransaction) {
			t.Fatalf("CommandRepo without Begin: want ErrNoTransaction, got %v", err)
		}
		if err := uow.AdvisoryXactLock(ctx, "order:1"); !errors.Is(err, db.ErrNoTransaction) {
			t.Fatalf("AdvisoryXactLock without Begin: want ErrNoTransaction, got %v", err)
		}
	})

	t.Run("RejectUntrackedUpdates rejects unloaded non-zero ID unless TrackNew called", func(t *testing.T) {
		gdb, rec := testkit.NewTxRecorderDB(t)
		uow := db.NewUnitOfWork(gdb, newReadSet, newWriteSet, db.WithConfig(db.EnterpriseDefaultConfig()))

		unloaded := &orderModel{BaseEntity: entity.Initial(42), Code: "STALE"}
		tx, err := uow.BeginContext(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if err := tx.Commit(context.Background(), unloaded); !errors.Is(err, db.ErrUntrackedEntity) {
			t.Fatalf("want ErrUntrackedEntity, got %v", err)
		}
		if rec.Rollbacks != 1 {
			t.Fatalf("expected rollback on untracked entity error, rollbacks=%d", rec.Rollbacks)
		}

		// Explicit TrackNew permits inserting a pre-assigned ID.
		tx2, err := uow.BeginContext(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		tx2.TrackNew(unloaded)
		if err := tx2.Commit(context.Background(), unloaded); err != nil {
			t.Fatalf("TrackNew commit should succeed, got %v", err)
		}
	})

	t.Run("CheckRowsAffectedOnUpdate returns ErrNotFound when 0 rows updated", func(t *testing.T) {
		gdb, rec := testkit.NewTxRecorderDB(t)
		uow := db.NewUnitOfWork(gdb, newReadSet, newWriteSet, db.WithConfig(db.EnterpriseDefaultConfig()))

		rec.OnQueryOnce(`FROM "orders"`, []string{"id", "code"}, [][]driver.Value{{int64(7), "OLD"}}, nil)
		rec.OnExecOnce(`UPDATE "orders"`, 0, nil)

		tx, err := uow.BeginContext(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		ord, err := tx.WriteRepositories.Orders.GetByID(context.Background(), 7)
		if err != nil {
			t.Fatal(err)
		}
		ord.Code = "NEW"
		if err := tx.Commit(context.Background(), ord); !errors.Is(err, db.ErrNotFound) {
			t.Fatalf("want ErrNotFound on 0 rows affected, got %v", err)
		}
		if rec.Rollbacks != 1 {
			t.Fatalf("expected rollback on 0 rows affected, rollbacks=%d", rec.Rollbacks)
		}
	})

	t.Run("OptimisticLocking checks version and returns ErrOptimisticLock on conflict", func(t *testing.T) {
		gdb, rec := testkit.NewTxRecorderDB(t)
		cfg := db.EnterpriseDefaultConfig()
		cfg.Runtime.OptimisticLocking = true
		uow := db.NewUnitOfWork(gdb, newReadSet, newWriteSet, db.WithConfig(cfg))

		rec.OnQueryOnce(`FROM "documents"`, []string{"id", "title", "version"}, [][]driver.Value{{int64(9), "v1", int64(3)}}, nil)
		rec.OnExecOnce(`UPDATE "documents"`, 0, nil)

		tx, err := uow.BeginContext(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		doc, err := tx.WriteRepositories.Docs.GetByID(context.Background(), 9)
		if err != nil {
			t.Fatal(err)
		}
		doc.Title = "v2"
		if err := tx.Commit(context.Background(), doc); !errors.Is(err, db.ErrOptimisticLock) {
			t.Fatalf("want ErrOptimisticLock, got %v", err)
		}
		if doc.GetVersion() != 3 {
			t.Fatalf("version must be restored on conflict, got %d", doc.GetVersion())
		}
		if len(rec.Execs) == 0 || !strings.Contains(rec.Execs[0].Query, "version =") {
			t.Fatalf("UPDATE must include version predicate, got %+v", rec.Execs)
		}
	})
}

func TestInTxRollbackOnErrorAndPanicAndAfterCommitAndLocks(t *testing.T) {
	t.Run("InTx rolls back on error and skips AfterCommit", func(t *testing.T) {
		gdb, rec := testkit.NewTxRecorderDB(t)
		uow := db.NewUnitOfWork(gdb, newReadSet, newWriteSet, db.WithConfig(db.EnterpriseDefaultConfig()))

		hookCalled := false
		boom := errors.New("business failure")
		err := uow.InTx(context.Background(), func(tx *db.UnitOfWork[readSet, writeSet]) error {
			tx.AfterCommit(func(context.Context) { hookCalled = true })
			return boom
		})
		if !errors.Is(err, boom) {
			t.Fatalf("want boom, got %v", err)
		}
		if rec.Rollbacks != 1 || rec.Commits != 0 {
			t.Fatalf("expected rollback=1 commit=0, got rollback=%d commit=%d", rec.Rollbacks, rec.Commits)
		}
		if hookCalled {
			t.Fatal("AfterCommit must NOT run on rollback")
		}
	})

	t.Run("InTx rolls back and re-panics on panic", func(t *testing.T) {
		gdb, rec := testkit.NewTxRecorderDB(t)
		uow := db.NewUnitOfWork(gdb, newReadSet, newWriteSet, db.WithConfig(db.EnterpriseDefaultConfig()))

		panicked := false
		func() {
			defer func() {
				if r := recover(); r == "kaboom" {
					panicked = true
				}
			}()
			_ = uow.InTx(context.Background(), func(tx *db.UnitOfWork[readSet, writeSet]) error {
				panic("kaboom")
			})
		}()
		if !panicked {
			t.Fatal("expected panic to be re-panicked after rollback")
		}
		if rec.Rollbacks != 1 || rec.Commits != 0 {
			t.Fatalf("expected rollback=1 commit=0 on panic, got rollback=%d commit=%d", rec.Rollbacks, rec.Commits)
		}
	})

	t.Run("AdvisoryXactLock, AdvisoryXactLockShared, AfterCommit, and EventDispatcher", func(t *testing.T) {
		gdb, rec := testkit.NewTxRecorderDB(t)
		bus := &testDispatcher{}
		cfg := db.EnterpriseDefaultConfig()
		cfg.Runtime.EventDispatcher = bus
		uow := db.NewUnitOfWork(gdb, newReadSet, newWriteSet, db.WithConfig(cfg))

		ctx := context.Background()
		ord := &orderModel{BaseEntity: entity.Initial(101), Code: "LOCKED"}
		ord.AddEvent(testEvent{id: "ev-1", name: "order.created"})

		err := uow.InTx(ctx, func(tx *db.UnitOfWork[readSet, writeSet]) error {
			// Cancelled ctx on AdvisoryXactLock must fail immediately.
			cctx, cancel := context.WithCancel(ctx)
			cancel()
			if err := tx.AdvisoryXactLock(cctx, "k"); !errors.Is(err, context.Canceled) {
				t.Fatalf("expected context.Canceled, got %v", err)
			}

			if err := tx.AdvisoryXactLock(ctx, "order:101"); err != nil {
				return err
			}
			if err := tx.AdvisoryXactLockShared(ctx, "catalog:global"); err != nil {
				return err
			}
			tx.AfterCommit(func(context.Context) { rec.RecordAfterCommit("first") })
			tx.AfterCommit(func(context.Context) { rec.RecordAfterCommit("second") })
			tx.TrackNew(ord)
			return tx.Commit(ctx, ord)
		})
		if err != nil {
			t.Fatalf("InTx: %v", err)
		}
		if len(rec.AdvisoryLocks) != 2 ||
			rec.AdvisoryLocks[0].Shared || rec.AdvisoryLocks[0].KeyName != "order:101" ||
			!strings.Contains(rec.AdvisoryLocks[0].Query, "hashtextextended(") ||
			!rec.AdvisoryLocks[1].Shared || rec.AdvisoryLocks[1].KeyName != "catalog:global" ||
			!strings.Contains(rec.AdvisoryLocks[1].Query, "hashtextextended(") {
			t.Fatalf("unexpected advisory locks: %+v", rec.AdvisoryLocks)
		}
		if len(rec.AfterCommits) != 2 || rec.AfterCommits[0] != "first" || rec.AfterCommits[1] != "second" {
			t.Fatalf("unexpected after commit hooks: %+v", rec.AfterCommits)
		}
		if len(bus.events) != 1 || bus.events[0].EventName() != "order.created" || len(ord.Events) != 0 {
			t.Fatalf("events not dispatched/cleared: bus=%+v agg=%+v", bus.events, ord.Events)
		}

		// Verify AfterCommit occurred strictly after commit in timeline.
		timeline := rec.SnapshotTimeline()
		commitIdx, hookIdx := -1, -1
		for i, ev := range timeline {
			if ev.Kind == "commit" {
				commitIdx = i
			}
			if ev.Kind == "after_commit" && hookIdx == -1 {
				hookIdx = i
			}
		}
		if commitIdx == -1 || hookIdx == -1 || hookIdx <= commitIdx {
			t.Fatalf("after_commit must appear after commit in timeline: %+v", timeline)
		}
	})
}

func TestMultiTenancyFailClosedAndBypass(t *testing.T) {
	gdb, rec := testkit.NewTxRecorderDB(t)
	cfg := db.EnterpriseDefaultConfig()
	cfg.MultiTenancy = db.MultiTenancyConfig{
		Enabled:                 true,
		ColumnName:              "org_id",
		FailClosedWithoutTenant: true,
	}
	uow := db.NewUnitOfWork(gdb, newReadSet, newWriteSet, db.WithConfig(cfg))

	// 1. Missing tenant fails closed with ErrTenantRequired.
	if _, err := uow.ReadRepositories.Orders.GetAll(context.Background()); !errors.Is(err, db.ErrTenantRequired) {
		t.Fatalf("missing tenant must fail closed with ErrTenantRequired, got %v", err)
	}
	if len(rec.Queries) != 0 {
		t.Fatalf("fail-closed tenancy must not execute SQL: %+v", rec.Queries)
	}

	// 2. WithTenant injects table-qualified "orders"."org_id" = $N.
	ctx := db.WithTenant(context.Background(), "org-99")
	if _, err := uow.ReadRepositories.Orders.GetAll(ctx); err != nil {
		t.Fatalf("WithTenant GetAll: %v", err)
	}
	if len(rec.Queries) != 1 || !strings.Contains(rec.Queries[0].Query, `"orders"."org_id" =`) || !containsArg(rec.Queries[0].Args, "org-99") {
		t.Fatalf("expected tenant scope predicate, got %+v", rec.Queries)
	}

	// 3. BypassTenantScope skips tenant predicate.
	rec.Reset()
	if _, err := uow.ReadRepositories.Orders.GetAll(db.BypassTenantScope(context.Background())); err != nil {
		t.Fatalf("BypassTenantScope GetAll: %v", err)
	}
	if len(rec.Queries) != 1 || strings.Contains(rec.Queries[0].Query, "org_id") {
		t.Fatalf("BypassTenantScope must omit org_id predicate, got %+v", rec.Queries)
	}
}

func TestLegacyCompatConfigPreservesV010AndV020(t *testing.T) {
	gdb, rec := testkit.NewTxRecorderDB(t)
	bus := &testDispatcher{}

	uow := db.NewUnitOfWork(gdb, newReadSet, newWriteSet, db.WithConfig(db.LegacyCompatConfig()))
	uow.UseDispatcher(bus)

	// Untracked non-zero ID inserts without TrackNew (v0.1.0 / v0.2.0 behavior).
	ord := &orderModel{BaseEntity: entity.Initial(55), Code: "LEGACY"}
	ord.AddEvent(testEvent{id: "e1", name: "legacy.created"})
	tx := uow.Begin()
	if err := tx.Commit(context.Background(), ord); err != nil {
		t.Fatalf("LegacyCompat Commit: %v", err)
	}
	if rec.Commits != 1 || len(bus.events) != 1 || len(ord.Events) != 0 {
		t.Fatalf("LegacyCompat dispatch failed: commits=%d bus=%+v events=%+v", rec.Commits, bus.events, ord.Events)
	}
	if _, hasPlugin := gdb.Plugins["onyx:soft_delete"]; hasPlugin {
		t.Fatal("LegacyCompatConfig must not install softDeletePlugin")
	}
}

// -------------------- 5. Round-2 (r2) Hardening Tests --------------------

type multiRelOverrideParent struct {
	entity.BaseEntity[int]
	Name   string
	Items  []orderItem       `gorm:"foreignKey:OrderID"`
	Grants []hardDeleteGrant `gorm:"foreignKey:NodeID"`
}

func (multiRelOverrideParent) TableName() string { return "orders" }
func (multiRelOverrideParent) OrphanChildPolicy(relation string) db.OrphanChildPolicy {
	if relation == "Items" {
		return db.OrphanDetach
	}
	// Delegate all other relations to child's DeletePolicyProvider / config default.
	return db.OrphanDefault
}

func TestOrphanDefaultFallthroughAndAmbiguousFKError(t *testing.T) {
	t.Run("OrphanDefault falls through to child DeletePolicyProvider", func(t *testing.T) {
		gdb, rec := testkit.NewTxRecorderDB(t)
		type mrRepos struct {
			Parents *implementation.GenericRepository[multiRelOverrideParent]
		}
		uow := db.NewUnitOfWork[struct{}, mrRepos](gdb, nil, func(c db.RepositoryContext) mrRepos {
			return mrRepos{Parents: db.NewWriteRepository[multiRelOverrideParent](c)}
		}, db.WithConfig(db.EnterpriseDefaultConfig()))

		rec.OnQueryOnce(`FROM "orders"`, []string{"id", "name"}, [][]driver.Value{{int64(1), "P"}}, nil)
		rec.OnQueryOnce(`FROM "order_items"`, []string{"id", "order_id", "sku"}, [][]driver.Value{{int64(10), int64(1), "S"}}, nil)
		rec.OnQueryOnce(`FROM "node_grants"`, []string{"id", "node_id", "role"}, [][]driver.Value{{int64(20), int64(1), "r"}}, nil)

		tx, err := uow.BeginContext(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		p, err := tx.WriteRepositories.Parents.GetByIDWithPreload(context.Background(), 1, "Items", "Grants")
		if err != nil {
			t.Fatal(err)
		}
		p.Items = nil
		p.Grants = nil
		if err := tx.Commit(context.Background(), p); err != nil {
			t.Fatal(err)
		}
		if !hasExecMatching(rec, `UPDATE "order_items" SET "order_id"=`) {
			t.Fatalf("expected Items to detach via OrphanPolicyProvider, got %+v", rec.Execs)
		}
		if !hasExecMatching(rec, `DELETE FROM "node_grants"`) {
			t.Fatalf("expected Grants (OrphanDefault) to fall through to hardDeleteGrant.DeletePolicy(), got %+v", rec.Execs)
		}
	})
}

func TestCommitDeduplicatesOverlappingRoots(t *testing.T) {
	gdb, rec := testkit.NewTxRecorderDB(t)
	uow := db.NewUnitOfWork(gdb, newReadSet, newWriteSet, db.WithConfig(db.EnterpriseDefaultConfig()))

	ord := &orderModel{BaseEntity: entity.Initial(77), Code: "DUP"}
	tx, err := uow.BeginContext(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	tx.TrackNew(ord)
	if err := tx.Commit(context.Background(), ord, ord); err != nil {
		t.Fatalf("Commit duplicate roots: %v", err)
	}
	if len(rec.Execs) != 1 {
		t.Fatalf("expected deduplicated single INSERT, got %d execs: %+v", len(rec.Execs), rec.Execs)
	}

	// Two distinct new entities with Id == 0 must BOTH be inserted (2 INSERTs).
	rec.Reset()
	newA := &orderModel{Code: "NEW-A"}
	newB := &orderModel{Code: "NEW-B"}
	tx2, err := uow.BeginContext(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if err := tx2.Commit(context.Background(), newA, newB); err != nil {
		t.Fatalf("Commit two distinct zero-ID roots: %v", err)
	}
	if len(rec.Execs) != 2 {
		t.Fatalf("expected 2 INSERTs for distinct zero-ID roots, got %d execs: %+v", len(rec.Execs), rec.Execs)
	}

	// Same pointer with Id == 0 passed twice must be deduplicated to 1 INSERT.
	rec.Reset()
	sameNew := &orderModel{Code: "SAME-NEW"}
	tx3, err := uow.BeginContext(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if err := tx3.Commit(context.Background(), sameNew, sameNew); err != nil {
		t.Fatalf("Commit duplicate zero-ID pointer root: %v", err)
	}
	if len(rec.Execs) != 1 {
		t.Fatalf("expected 1 INSERT for duplicate zero-ID pointer root, got %d execs: %+v", len(rec.Execs), rec.Execs)
	}
}

func TestWithDeletePolicyPropagatesToGenericRepositoryDelete(t *testing.T) {
	gdb, rec := testkit.NewTxRecorderDB(t)
	uow := db.NewUnitOfWork(gdb, newReadSet, newWriteSet, db.WithConfig(db.EnterpriseDefaultConfig()))

	tx, err := uow.BeginContext(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer tx.EnsureRollback()

	tx.WithDeletePolicy(db.DeletePolicyHard)
	if err := tx.WriteRepositories.Orders.Delete(context.Background(), 12); err != nil {
		t.Fatalf("Delete with tx DeletePolicyHard override: %v", err)
	}
	if !hasExecMatching(rec, `DELETE FROM "orders"`) {
		t.Fatalf("expected physical DELETE from WithDeletePolicy override, got %+v", rec.Execs)
	}
}

type aliasedTableSpec struct {
	tableExpr string
}

func (s aliasedTableSpec) Apply(tx *gorm.DB) *gorm.DB { return tx.Table(s.tableExpr) }
func (s aliasedTableSpec) RawQuery() (string, []any)  { return "", nil }
func (s aliasedTableSpec) Preloads() []string         { return nil }

func TestTableAliasQualificationInSoftDeleteAndTenancy(t *testing.T) {
	gdb, rec := testkit.NewTxRecorderDB(t)
	cfg := db.EnterpriseDefaultConfig()
	cfg.MultiTenancy = db.MultiTenancyConfig{
		Enabled:                 true,
		ColumnName:              "org_id",
		FailClosedWithoutTenant: true,
	}
	uow := db.NewUnitOfWork(gdb, newReadSet, newWriteSet, db.WithConfig(cfg))
	ctx := db.WithTenant(context.Background(), "org-7")

	for _, tbl := range []string{"orders AS o", "orders o"} {
		rec.Reset()
		if _, err := uow.ReadRepositories.Orders.GetListBySpec(ctx, aliasedTableSpec{tableExpr: tbl}); err != nil {
			t.Fatalf("table %q: %v", tbl, err)
		}
		q := rec.Queries[0].Query
		if !strings.Contains(q, `"o"."is_deleted" =`) || !strings.Contains(q, `"o"."org_id" =`) {
			t.Fatalf("table %q must qualify using alias \"o\", got %q", tbl, q)
		}
		if strings.Contains(q, `"orders AS o"`) || strings.Contains(q, `"orders o"`) {
			t.Fatalf("table %q must never quote full alias expression as column table: %q", tbl, q)
		}
	}
}

func TestTenancyCreatePointerUnwrapAndWhitespaceTenantRejected(t *testing.T) {
	gdb, rec := testkit.NewTxRecorderDB(t)
	cfg := db.EnterpriseDefaultConfig()
	cfg.MultiTenancy = db.MultiTenancyConfig{
		Enabled:                 true,
		ColumnName:              "org_id",
		FailClosedWithoutTenant: true,
	}
	uow := db.NewUnitOfWork(gdb, newReadSet, newWriteSet, db.WithConfig(cfg))

	// 1. Whitespace-only tenant string must fail closed.
	if _, err := uow.ReadRepositories.Orders.GetAll(db.WithTenant(context.Background(), "   ")); !errors.Is(err, db.ErrTenantRequired) {
		t.Fatalf("whitespace tenant must fail closed with ErrTenantRequired, got %v", err)
	}

	// 2. Pointer struct Create auto-populates empty OrgID from tenant context.
	ctx := db.WithTenant(context.Background(), "org-55")
	ord := &orderModel{BaseEntity: entity.Initial(88), Code: "AUTO"}
	tx, err := uow.BeginContext(ctx)
	if err != nil {
		t.Fatal(err)
	}
	tx.TrackNew(ord)
	if err := tx.Commit(ctx, ord); err != nil {
		t.Fatalf("pointer Create with matching tenant failed: %v", err)
	}
	if ord.OrgID != "org-55" {
		t.Fatalf("expected OrgID auto-populated to org-55 on pointer Create, got %q", ord.OrgID)
	}

	// 3. Pointer struct Create with mismatched OrgID must fail closed with ErrTenantRequired.
	rec.Reset()
	badOrd := &orderModel{BaseEntity: entity.Initial(89), OrgID: "org-evil", Code: "BAD"}
	tx2, err := uow.BeginContext(ctx)
	if err != nil {
		t.Fatal(err)
	}
	tx2.TrackNew(badOrd)
	if err := tx2.Commit(ctx, badOrd); !errors.Is(err, db.ErrTenantRequired) {
		t.Fatalf("pointer Create with mismatched OrgID must fail with ErrTenantRequired, got %v", err)
	}
	if len(rec.Execs) != 0 {
		t.Fatalf("mismatched tenant Create must not execute INSERT, got %+v", rec.Execs)
	}
}

// -------------------- Test Assertion Helpers --------------------

func assertLastQueryHas(t *testing.T, rec *testkit.TxRecorder, sqlSubstr string, wantArg any) {
	t.Helper()
	if len(rec.Queries) == 0 {
		t.Fatalf("expected at least 1 recorded query, got 0")
	}
	q := rec.Queries[len(rec.Queries)-1]
	if !strings.Contains(q.Query, sqlSubstr) {
		t.Fatalf("query %q missing substring %q", q.Query, sqlSubstr)
	}
	if !containsArg(q.Args, wantArg) {
		t.Fatalf("query %q args %+v missing %v", q.Query, q.Args, wantArg)
	}
}

func hasExecMatching(rec *testkit.TxRecorder, substr string) bool {
	for _, ex := range rec.Execs {
		if strings.Contains(ex.Query, substr) {
			return true
		}
	}
	return false
}

func containsArg(args []any, target any) bool {
	for _, a := range args {
		if target == nil && a == nil {
			return true
		}
		if t1, ok := a.(time.Time); ok {
			if t2, ok2 := target.(time.Time); ok2 && t1.Equal(t2) {
				return true
			}
		}
		if a == target {
			return true
		}
	}
	return false
}
