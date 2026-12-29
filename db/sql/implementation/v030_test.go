package implementation_test

import (
	"context"
	"database/sql/driver"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/MahdiPezeshkian/onyx-data/db/sql/contract"
	"github.com/MahdiPezeshkian/onyx-data/db/sql/implementation"
	"github.com/MahdiPezeshkian/onyx-data/db/tracking"
	"github.com/MahdiPezeshkian/onyx-data/entity"
	"github.com/MahdiPezeshkian/onyx-data/testkit"
	"gorm.io/gorm"
)

type itemModel struct {
	entity.BaseEntity[int]
	Name   string
	Status int
}

func (itemModel) TableName() string { return "items" }

type rawQuerySpec[T any] struct {
	sql  string
	args []any
}

func (s rawQuerySpec[T]) Apply(db *gorm.DB) *gorm.DB { return db }
func (s rawQuerySpec[T]) RawQuery() (string, []any)  { return s.sql, s.args }
func (s rawQuerySpec[T]) Preloads() []string         { return nil }

type updateCmd struct {
	sql  string
	args []any
}

func (c updateCmd) RawUpdateQuery() (string, []any) { return c.sql, c.args }

func TestRawQueryRespectsContextCancellation(t *testing.T) {
	gdb, _ := testkit.NewTxRecorderDB(t)
	repo := implementation.NewRepositoryWithOptions[itemModel](gdb, nil, implementation.RepoOptions{
		DefaultTimeout: 5 * time.Second,
	})

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	spec := rawQuerySpec[itemModel]{sql: "SELECT * FROM items WHERE status = ?", args: []any{1}}

	if _, err := repo.GetBySpec(ctx, spec); !errors.Is(err, context.Canceled) {
		t.Fatalf("GetBySpec RawQuery must respect ctx: got %v", err)
	}
	if _, err := repo.FindOneBySpec(ctx, spec); !errors.Is(err, context.Canceled) {
		t.Fatalf("FindOneBySpec RawQuery must respect ctx: got %v", err)
	}
	if _, err := repo.GetListBySpec(ctx, spec); !errors.Is(err, context.Canceled) {
		t.Fatalf("GetListBySpec RawQuery must respect ctx: got %v", err)
	}
	if _, _, _, err := repo.GetPagedBySpec(ctx, spec, 0, 10); !errors.Is(err, context.Canceled) {
		t.Fatalf("GetPagedBySpec RawQuery must respect ctx: got %v", err)
	}
	if _, err := repo.CountBySpec(ctx, spec); !errors.Is(err, context.Canceled) {
		t.Fatalf("CountBySpec RawQuery must respect ctx: got %v", err)
	}
}

func TestFilterSpecificationFailClosedAndMandatoryFilter(t *testing.T) {
	cfg := &implementation.RequestConfig{
		MaxPageSize: 50,
		Fields: map[string]implementation.FieldConfig{
			"status": {
				APIName:     "status",
				ColumnName:  "status",
				AllowFilter: true,
				AllowSort:   true,
				AllowedOps:  []string{"="},
			},
			"orgId": {
				APIName:     "orgId",
				ColumnName:  "org_id",
				AllowFilter: true,
				AllowedOps:  []string{"="},
			},
		},
		MandatoryFilter: &implementation.FilterGroup{
			Operator: "AND",
			Filters:  []implementation.Filter{{Field: "orgId", Op: "=", Value: "org-42"}},
		},
	}

	t.Run("strict default rejects disallowed field fail-closed", func(t *testing.T) {
		gdb, rec := testkit.NewTxRecorderDB(t)
		repo := implementation.NewRepository[itemModel](gdb, nil)

		spec := implementation.NewSpec[itemModel](implementation.Request{
			Filter: implementation.FilterGroup{
				Filters: []implementation.Filter{{Field: "evil_column", Op: "=", Value: "x"}},
			},
		}, cfg)

		_, err := repo.GetListBySpec(context.Background(), spec)
		if err == nil {
			t.Fatal("expected fail-closed error for disallowed field")
		}
		if len(rec.Queries) != 0 {
			t.Fatalf("query must NOT execute when filter fails closed, got %+v", rec.Queries)
		}
	})

	t.Run("strict default rejects disallowed operator fail-closed", func(t *testing.T) {
		gdb, rec := testkit.NewTxRecorderDB(t)
		repo := implementation.NewRepository[itemModel](gdb, nil)

		spec := implementation.NewSpec[itemModel](implementation.Request{
			Filter: implementation.FilterGroup{
				Filters: []implementation.Filter{{Field: "status", Op: "like", Value: "%x%"}},
			},
		}, cfg)

		_, err := repo.GetListBySpec(context.Background(), spec)
		if err == nil {
			t.Fatal("expected fail-closed error for disallowed operator")
		}
		if len(rec.Queries) != 0 {
			t.Fatalf("query must NOT execute on invalid operator, got %+v", rec.Queries)
		}
	})

	t.Run("legacy non-strict still preserves MandatoryFilter", func(t *testing.T) {
		gdb, rec := testkit.NewTxRecorderDB(t)
		strictFalse := false
		repo := implementation.NewRepositoryWithOptions[itemModel](gdb, nil, implementation.RepoOptions{
			StrictFilterSpecs: &strictFalse,
		})

		spec := implementation.NewSpec[itemModel](implementation.Request{
			Filter: implementation.FilterGroup{
				Filters: []implementation.Filter{{Field: "disallowed", Op: "=", Value: "x"}},
			},
		}, cfg)

		_, err := repo.GetListBySpec(context.Background(), spec)
		if err != nil {
			t.Fatalf("unexpected err in non-strict mode: %v", err)
		}
		if len(rec.Queries) != 1 || !strings.Contains(rec.Queries[0].Query, "org_id = ") {
			t.Fatalf("MandatoryFilter must never be dropped, got %+v", rec.Queries)
		}
	})
}

func TestCommandRepositoryBlocksMultiStatementAndComments(t *testing.T) {
	gdb, rec := testkit.NewTxRecorderDB(t)
	cmdRepo := implementation.NewCommandRepositoryWithOptions(gdb, implementation.RepoOptions{
		RequireTxForWrites: true,
		InTx:               true,
	})

	badQueries := []string{
		"UPDATE items SET status = ? WHERE id = ?; DROP TABLE items",
		"UPDATE items SET status = ? WHERE id = ?;DELETE FROM items",
		"UPDATE items SET status = ? WHERE id = ?;",
		"UPDATE items SET status = ? WHERE id = ? -- comment",
		"UPDATE items SET status = ? /* comment */ WHERE id = ?",
		"UPDATE items SET status = ? WHERE ",
		"DELETE FROM items WHERE id = ?",
		"UPDATE items SET status = ?",
	}
	for _, q := range badQueries {
		if _, err := cmdRepo.ApplyUpdateCommand(context.Background(), updateCmd{sql: q, args: []any{1, 1}}); err == nil {
			t.Fatalf("expected validation error for malicious query: %q", q)
		}
	}
	if len(rec.Execs) != 0 {
		t.Fatalf("rejected queries must never execute, got %+v", rec.Execs)
	}

	// Legitimate query touching is_deleted / created_at columns must succeed.
	validSQL := "UPDATE items SET is_deleted = ?, updated_at = created_at WHERE id = ?"
	rows, err := cmdRepo.ApplyUpdateCommand(context.Background(), updateCmd{sql: validSQL, args: []any{true, 7}})
	if err != nil || rows != 1 {
		t.Fatalf("valid update failed: rows=%d err=%v", rows, err)
	}
}

func TestFindOneBySpecAndGetBySpecNoEmptyTracking(t *testing.T) {
	gdb, rec := testkit.NewTxRecorderDB(t)
	ct := tracking.NewChangeTracker()
	repo := implementation.NewRepository[itemModel](gdb, ct)

	// 0 rows returned
	item, err := repo.FindOneBySpec(context.Background(), implementation.Where[itemModel]("id = ?", 999))
	if !errors.Is(err, contract.ErrNotFound) || item != nil {
		t.Fatalf("want (nil, ErrNotFound), got (%v, %v)", item, err)
	}
	if len(rec.Queries) != 1 || !strings.Contains(rec.Queries[0].Query, "LIMIT ") ||
		len(rec.Queries[0].Args) < 2 || rec.Queries[0].Args[len(rec.Queries[0].Args)-1] != int64(1) {
		t.Fatalf("FindOneBySpec must emit LIMIT 1, got %+v", rec.Queries)
	}

	// GetBySpec with 0 rows must NOT track an empty struct.
	if _, err := repo.GetBySpec(context.Background(), implementation.Where[itemModel]("id = ?", 999)); err != nil {
		t.Fatalf("GetBySpec: %v", err)
	}
	changes, err := ct.Track(&itemModel{})
	if err != nil {
		t.Fatal(err)
	}
	if len(changes) != 1 || changes[0].Status != tracking.ChangeStatus.Added {
		t.Fatalf("zero-row GetBySpec must not snapshot empty struct, got %+v", changes)
	}

	// 1 row returned -> FindOneBySpec succeeds and tracks it.
	rec.OnQueryOnce(`FROM "items"`, []string{"id", "name", "status"}, [][]driver.Value{{int64(5), "found", int64(1)}}, nil)
	found, err := repo.FindOneBySpec(context.Background(), implementation.Where[itemModel]("id = ?", 5))
	if err != nil || found == nil || found.Id != 5 || found.Name != "found" {
		t.Fatalf("expected item 5, got (%+v, %v)", found, err)
	}
	found.Name = "renamed"
	changes, err = ct.Track(found)
	if err != nil || len(changes) != 1 || changes[0].Status != tracking.ChangeStatus.Updated {
		t.Fatalf("expected 1 Updated change on found item, got (%+v, %v)", changes, err)
	}
}

func TestReadOnlyRepositoryExcludesDelete(t *testing.T) {
	gdb, _ := testkit.NewTxRecorderDB(t)
	ro := implementation.NewReadOnlyRepository[itemModel](gdb)

	var _ contract.ReadRepository[itemModel] = ro
	if _, hasDelete := reflect.TypeOf(ro).MethodByName("Delete"); hasDelete {
		t.Fatal("ReadOnlyRepository must NOT expose a Delete method")
	}
}

func TestGetPagedBySpecCountAndExists(t *testing.T) {
	gdb, rec := testkit.NewTxRecorderDB(t)
	repo := implementation.NewRepositoryWithOptions[itemModel](gdb, nil, implementation.RepoOptions{
		MaxPageSize: 25,
	})

	rec.OnQueryOnce(`FROM "items"`, []string{"id", "name"}, [][]driver.Value{{int64(1), "a"}}, nil)
	rec.OnQueryOnce(`count(`, []string{"count"}, [][]driver.Value{{int64(42)}}, nil)

	items, cnt, total, err := repo.GetPagedBySpec(context.Background(), implementation.Where[itemModel]("status = ?", 1), -2, 500)
	if err != nil {
		t.Fatalf("GetPagedBySpec: %v", err)
	}
	if len(items) != 1 || cnt != 1 || total != 42 {
		t.Fatalf("unexpected page result: len=%d cnt=%d total=%d", len(items), cnt, total)
	}
	if len(rec.Queries) != 2 {
		t.Fatalf("expected 2 queries (page + count), got %d: %+v", len(rec.Queries), rec.Queries)
	}
	if !strings.Contains(rec.Queries[0].Query, "LIMIT ") ||
		len(rec.Queries[0].Args) < 2 || rec.Queries[0].Args[len(rec.Queries[0].Args)-1] != int64(25) {
		t.Fatalf("expected MaxPageSize cap LIMIT 25, got %+v", rec.Queries[0])
	}
	if !strings.Contains(strings.ToLower(rec.Queries[1].Query), "count(") {
		t.Fatalf("expected COUNT query, got %q", rec.Queries[1].Query)
	}

	rec.OnQueryOnce(`count(`, []string{"count"}, [][]driver.Value{{int64(3)}}, nil)
	exists, err := repo.ExistsBySpec(context.Background(), implementation.Where[itemModel]("status = ?", 1))
	if err != nil || !exists {
		t.Fatalf("ExistsBySpec: want true, got (%v, %v)", exists, err)
	}
}

func TestSpecCombinatorsWithTestkitSpecSQL(t *testing.T) {
	spec := implementation.Combine[itemModel](
		implementation.Where[itemModel]("status = ?", 1),
		implementation.ForUpdateSkipLocked[itemModel](nil),
		implementation.WithPreloads[itemModel](nil, "Children", "Children"),
	)
	sqlStr, args := testkit.SpecSQL[itemModel](t, "items", spec)
	if !strings.Contains(sqlStr, "status = $1") || !strings.Contains(sqlStr, "FOR UPDATE SKIP LOCKED") {
		t.Fatalf("unexpected SQL: %q (args=%v)", sqlStr, args)
	}
	if len(args) != 1 || args[0] != 1 {
		t.Fatalf("unexpected args: %v", args)
	}
	if preloads := spec.Preloads(); len(preloads) != 1 || preloads[0] != "Children" {
		t.Fatalf("preloads must be deduplicated, got %v", preloads)
	}

	forUpdSQL, _ := testkit.SpecSQL[itemModel](t, "items", implementation.ForUpdate[itemModel](implementation.Where[itemModel]("id = ?", 9)))
	if !strings.Contains(forUpdSQL, "FOR UPDATE") {
		t.Fatalf("expected FOR UPDATE, got %q", forUpdSQL)
	}
}

type orderedLockSpec struct{}

func (orderedLockSpec) Apply(tx *gorm.DB) *gorm.DB {
	return tx.Where("status = ?", 1).Order("id DESC")
}
func (orderedLockSpec) RawQuery() (string, []any) { return "", nil }
func (orderedLockSpec) Preloads() []string        { return nil }

func TestCountAndPagedStripOrderByAndForUpdate(t *testing.T) {
	gdb, rec := testkit.NewTxRecorderDB(t)
	repo := implementation.NewRepository[itemModel](gdb, nil)

	spec := implementation.ForUpdate[itemModel](orderedLockSpec{})

	// CountBySpec must strip ORDER BY and FOR UPDATE.
	rec.OnQueryOnce(`count(`, []string{"count"}, [][]driver.Value{{int64(7)}}, nil)
	n, err := repo.CountBySpec(context.Background(), spec)
	if err != nil || n != 7 {
		t.Fatalf("CountBySpec: n=%d err=%v", n, err)
	}
	cntSQL := rec.Queries[0].Query
	if strings.Contains(strings.ToUpper(cntSQL), "ORDER BY") || strings.Contains(strings.ToUpper(cntSQL), "FOR UPDATE") {
		t.Fatalf("CountBySpec must strip ORDER BY and FOR UPDATE, got %q", cntSQL)
	}

	// GetPagedBySpec keeps ORDER BY / FOR UPDATE on page query, strips them on COUNT query.
	rec.Reset()
	rec.OnQueryOnce(`FROM "items"`, []string{"id", "name"}, [][]driver.Value{{int64(1), "a"}}, nil)
	rec.OnQueryOnce(`count(`, []string{"count"}, [][]driver.Value{{int64(7)}}, nil)
	_, _, total, err := repo.GetPagedBySpec(context.Background(), spec, 0, 10)
	if err != nil || total != 7 {
		t.Fatalf("GetPagedBySpec: total=%d err=%v", total, err)
	}
	if len(rec.Queries) != 2 {
		t.Fatalf("expected 2 queries, got %+v", rec.Queries)
	}
	pageSQL := strings.ToUpper(rec.Queries[0].Query)
	if !strings.Contains(pageSQL, "ORDER BY") || !strings.Contains(pageSQL, "FOR UPDATE") {
		t.Fatalf("page query should retain ORDER BY and FOR UPDATE, got %q", rec.Queries[0].Query)
	}
	pagedCntSQL := strings.ToUpper(rec.Queries[1].Query)
	if strings.Contains(pagedCntSQL, "ORDER BY") || strings.Contains(pagedCntSQL, "FOR UPDATE") {
		t.Fatalf("paged COUNT query must strip ORDER BY and FOR UPDATE, got %q", rec.Queries[1].Query)
	}
}

func TestRawQueryWrappedForCountAndPagedAndRejectsMultiStatement(t *testing.T) {
	gdb, rec := testkit.NewTxRecorderDB(t)
	repo := implementation.NewRepository[itemModel](gdb, nil)

	// Trailing semicolon is stripped; query is wrapped cleanly as a subquery.
	spec := rawQuerySpec[itemModel]{sql: "SELECT * FROM items WHERE status = ? ; ", args: []any{1}}

	rec.OnQueryOnce(`SELECT COUNT(*) FROM (`, []string{"count"}, [][]driver.Value{{int64(12)}}, nil)
	n, err := repo.CountBySpec(context.Background(), spec)
	if err != nil || n != 12 {
		t.Fatalf("CountBySpec raw: n=%d err=%v", n, err)
	}
	wantCnt := "SELECT COUNT(*) FROM (SELECT * FROM items WHERE status = $1) AS _onyx_cnt"
	if rec.Queries[0].Query != wantCnt {
		t.Fatalf("want %q, got %q", wantCnt, rec.Queries[0].Query)
	}

	rec.Reset()
	rec.OnQueryOnce(`SELECT * FROM (`, []string{"id", "name"}, [][]driver.Value{{int64(1), "a"}}, nil)
	rec.OnQueryOnce(`SELECT COUNT(*) FROM (`, []string{"count"}, [][]driver.Value{{int64(12)}}, nil)
	_, _, total, err := repo.GetPagedBySpec(context.Background(), spec, 2, 5)
	if err != nil || total != 12 {
		t.Fatalf("GetPagedBySpec raw: total=%d err=%v", total, err)
	}
	wantPage := "SELECT * FROM (SELECT * FROM items WHERE status = $1) AS _onyx_page LIMIT $2 OFFSET $3"
	if len(rec.Queries) != 2 || rec.Queries[0].Query != wantPage || rec.Queries[1].Query != wantCnt {
		t.Fatalf("unexpected raw paged SQL: %+v", rec.Queries)
	}

	// Embedded semicolon fails closed without running SQL.
	rec.Reset()
	badSpec := rawQuerySpec[itemModel]{sql: "SELECT 1; DROP TABLE items", args: nil}
	if _, err := repo.CountBySpec(context.Background(), badSpec); err == nil {
		t.Fatal("CountBySpec must reject embedded semicolon")
	}
	if _, _, _, err := repo.GetPagedBySpec(context.Background(), badSpec, 0, 10); err == nil {
		t.Fatal("GetPagedBySpec must reject embedded semicolon")
	}
	if len(rec.Queries) != 0 {
		t.Fatalf("rejected raw query must not execute, got %+v", rec.Queries)
	}
}

func TestGenericRepositorySoftDeleteRespectsSchemaColumns(t *testing.T) {
	// Model has ONLY Id and IsDeleted (no deleted_at, no updated_at).
	type flagOnlyModel struct {
		Id        int
		IsDeleted bool
	}

	gdb, rec := testkit.NewTxRecorderDB(t)
	repo := implementation.NewRepositoryWithOptions[flagOnlyModel](gdb, nil, implementation.RepoOptions{
		SoftDeleteEnabled:   true,
		DefaultDeletePolicy: contract.DeletePolicySoft,
		FlagColumn:          "is_deleted",
		TimestampColumn:     "deleted_at",
	})

	if err := repo.Delete(context.Background(), 9); err != nil {
		t.Fatalf("Delete on flag-only model: %v", err)
	}
	if len(rec.Execs) != 1 {
		t.Fatalf("expected 1 UPDATE exec, got %+v", rec.Execs)
	}
	sqlStr := rec.Execs[0].Query
	if !strings.Contains(sqlStr, `"is_deleted"`) {
		t.Fatalf("expected is_deleted update, got %q", sqlStr)
	}
	if strings.Contains(sqlStr, "deleted_at") || strings.Contains(sqlStr, "updated_at") {
		t.Fatalf("must not reference absent deleted_at/updated_at columns, got %q", sqlStr)
	}
}
