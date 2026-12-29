package migration

import (
	"testing"
	"testing/fstest"
)

func TestValidateSource(t *testing.T) {
	// Valid embedded source succeeds with zero database connection.
	m := NewMigrator(nil, embeddedMigrations)
	items, err := m.ValidateSource()
	if err != nil {
		t.Fatalf("ValidateSource on valid embed.FS failed: %v", err)
	}
	if len(items) != 1 || items[0].Version != 1 || items[0].Name != "example" {
		t.Fatalf("unexpected migrations: %+v", items)
	}

	// Missing down pair fails closed.
	missingDown := fstest.MapFS{
		"001_init.up.sql": {Data: []byte("CREATE TABLE t (id INT);")},
	}
	if _, err := NewMigrator(nil, missingDown).ValidateSource(); err == nil {
		t.Fatal("ValidateSource must reject missing .down.sql pair")
	}

	// Malformed filename fails closed.
	badName := fstest.MapFS{
		"init.sql": {Data: []byte("SELECT 1;")},
	}
	if _, err := NewMigrator(nil, badName).ValidateSource(); err == nil {
		t.Fatal("ValidateSource must reject malformed migration filename")
	}
}
