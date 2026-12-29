package testkit_test

import (
	"context"
	"strings"
	"testing"

	"github.com/MahdiPezeshkian/onyx-data/db/sql/implementation"
	"github.com/MahdiPezeshkian/onyx-data/testkit"
)

type demoRow struct {
	ID   int
	Name string
}

func TestNewDryRunPostgresDBAndSpecSQL(t *testing.T) {
	db := testkit.NewDryRunPostgresDB(t)
	if !db.DryRun || db.Dialector.Name() != "postgres" {
		t.Fatalf("expected dry-run postgres db, got dryRun=%v dialect=%q", db.DryRun, db.Dialector.Name())
	}

	spec := implementation.Where[demoRow]("name = ?", "onyx")
	sqlStr, args := testkit.SpecSQL[demoRow](t, "demo_rows", spec)
	if !strings.Contains(sqlStr, `SELECT * FROM "demo_rows" WHERE name = $1`) {
		t.Fatalf("unexpected SQL: %q", sqlStr)
	}
	if len(args) != 1 || args[0] != "onyx" {
		t.Fatalf("unexpected args: %v", args)
	}
}

func TestNewTxRecorderDBLifecycle(t *testing.T) {
	gdb, rec := testkit.NewTxRecorderDB(t)
	ctx := context.Background()

	tx := gdb.WithContext(ctx).Begin()
	if err := tx.Exec("SELECT pg_advisory_xact_lock(hashtextextended(?, 0))", "order:1").Error; err != nil {
		t.Fatal(err)
	}
	if err := tx.Exec("SELECT pg_advisory_xact_lock_shared(hashtextextended(?, 0))", "catalog:global").Error; err != nil {
		t.Fatal(err)
	}
	if err := tx.Exec("SELECT pg_advisory_lock(?)", int64(12345)).Error; err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit().Error; err != nil {
		t.Fatal(err)
	}
	rec.RecordAfterCommit("notify")

	if rec.Begins != 1 || rec.Commits != 1 || rec.Rollbacks != 0 {
		t.Fatalf("unexpected counts: begins=%d commits=%d rollbacks=%d", rec.Begins, rec.Commits, rec.Rollbacks)
	}
	if len(rec.AdvisoryLocks) != 3 ||
		rec.AdvisoryLocks[0].Shared || rec.AdvisoryLocks[0].KeyName != "order:1" ||
		!rec.AdvisoryLocks[1].Shared || rec.AdvisoryLocks[1].KeyName != "catalog:global" ||
		rec.AdvisoryLocks[2].Shared || rec.AdvisoryLocks[2].Key != 12345 {
		t.Fatalf("unexpected advisory locks: %+v", rec.AdvisoryLocks)
	}
	if len(rec.AfterCommits) != 1 || rec.AfterCommits[0] != "notify" {
		t.Fatalf("unexpected after commits: %+v", rec.AfterCommits)
	}
}
