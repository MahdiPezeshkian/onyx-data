package db

import (
	"context"
	"strings"
	"testing"

	"github.com/MahdiPezeshkian/onyx-data/testkit"
)

func TestResolveForeignKeyColumnRejectsUnrelatedIDFields(t *testing.T) {
	type unrelatedChild struct {
		Id         int
		ExternalID int // must NEVER be guessed as parent FK
		TenantID   int // must NEVER be guessed as parent FK
	}
	type strictParent struct {
		Id       int
		Children []unrelatedChild
	}

	gdb, _ := testkit.NewTxRecorderDB(t)
	cfg := SimpleHardDeleteConfig()
	cfg.Deletion.OrphanChildPolicy = OrphanDetach
	uow := NewUnitOfWork[struct{}, struct{}](gdb, nil, nil, WithConfig(cfg))

	tx, err := uow.BeginContext(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer tx.EnsureRollback()

	parent := &strictParent{Id: 1, Children: []unrelatedChild{{Id: 10, ExternalID: 99, TenantID: 7}}}
	if col, err := tx.resolveForeignKeyColumn(parent, "Children", &parent.Children[0]); err == nil {
		t.Fatalf("expected error for missing FK metadata and missing strict_parent_id, got column %q", col)
	}

	// End-to-end Commit with OrphanDetach must fail and roll back rather than detaching external_id.
	if err := tx.changeTracker.Before(parent, "Children"); err != nil {
		t.Fatal(err)
	}
	parent.Children = nil
	if err := tx.Commit(context.Background(), parent); err == nil || !strings.Contains(err.Error(), "cannot determine foreign key column") {
		t.Fatalf("expected explicit FK resolution error on Commit, got %v", err)
	}
}

func TestExtractTableRef(t *testing.T) {
	cases := map[[2]string]string{
		{"orders", "orders"}:          "orders",
		{"orders AS o", "orders"}:     "o",
		{"orders as o", "orders"}:     "o",
		{"orders o", "orders"}:        "o",
		{`"orders" AS "o"`, "orders"}: "o",
		{"public.orders AS o", ""}:    "o",
		{"", "orders"}:                "orders",
	}
	for in, want := range cases {
		if got := extractTableRef(in[0], in[1]); got != want {
			t.Fatalf("extractTableRef(%q, %q) = %q, want %q", in[0], in[1], got, want)
		}
	}
}
