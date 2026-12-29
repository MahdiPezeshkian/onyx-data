package db

import (
	"strings"

	"github.com/MahdiPezeshkian/onyx-data/db/sql/contract"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

const (
	softDeletePluginName       = "onyx:soft_delete"
	softDeleteQueryCBName      = "onyx:soft_delete_query"
	softDeleteRowCBName        = "onyx:soft_delete_row"
	softDeletePreloadCtxCBName = "onyx:soft_delete_preload_ctx"
	softDeleteAppliedInstKey   = "onyx:soft_delete_applied"
)

// softDeletePlugin injects table-qualified soft-delete predicates on gorm:query
// and gorm:row callbacks for models that declare FlagColumn.
type softDeletePlugin struct {
	cfg SoftDeleteConfig
}

func newSoftDeletePlugin(cfg SoftDeleteConfig) *softDeletePlugin {
	if cfg.FlagColumn == "" {
		cfg.FlagColumn = "is_deleted"
	}
	return &softDeletePlugin{cfg: cfg}
}

func (p *softDeletePlugin) Name() string { return softDeletePluginName }

func (p *softDeletePlugin) Initialize(db *gorm.DB) error {
	if db.Callback().Query().Get(softDeleteQueryCBName) != nil {
		if err := db.Callback().Query().Replace(softDeleteQueryCBName, p.apply); err != nil {
			return err
		}
	} else {
		if err := db.Callback().Query().Before("gorm:query").Register(softDeleteQueryCBName, p.apply); err != nil {
			return err
		}
	}

	if db.Callback().Row().Get(softDeleteRowCBName) != nil {
		if err := db.Callback().Row().Replace(softDeleteRowCBName, p.apply); err != nil {
			return err
		}
	} else {
		if err := db.Callback().Row().Before("gorm:row").Register(softDeleteRowCBName, p.apply); err != nil {
			return err
		}
	}

	if db.Callback().Query().Get(softDeletePreloadCtxCBName) != nil {
		if err := db.Callback().Query().Replace(softDeletePreloadCtxCBName, p.markPreloadContext); err != nil {
			return err
		}
	} else {
		if err := db.Callback().Query().Before("gorm:preload").Register(softDeletePreloadCtxCBName, p.markPreloadContext); err != nil {
			return err
		}
	}

	return nil
}

// markPreloadContext tags the statement context right before GORM executes
// preloads so every direct and nested preload query knows it is a preload
// rather than the root query (used for OnlyDeletedPreloadMode).
func (p *softDeletePlugin) markPreloadContext(tx *gorm.DB) {
	if tx == nil || tx.Statement == nil || len(tx.Statement.Preloads) == 0 {
		return
	}
	tx.Statement.Context = contract.WithInPreload(tx.Statement.Context)
}

func (p *softDeletePlugin) apply(tx *gorm.DB) {
	if tx == nil || tx.Statement == nil || tx.Error != nil || tx.Statement.Unscoped {
		return
	}
	// Do not mutate raw SQL statements.
	if tx.Statement.SQL.Len() > 0 {
		return
	}
	// Prevent duplicate injection if callback chain re-enters on the same Statement.
	if _, applied := tx.Statement.InstanceGet(softDeleteAppliedInstKey); applied {
		return
	}

	if tx.Statement.Schema == nil {
		if tx.Statement.Model != nil {
			_ = tx.Statement.Parse(tx.Statement.Model)
		} else if tx.Statement.Dest != nil {
			_ = tx.Statement.Parse(tx.Statement.Dest)
		}
	}
	if tx.Statement.Schema == nil {
		return
	}

	// Only apply to models that actually define the soft-delete flag column.
	if _, hasCol := tx.Statement.Schema.FieldsByDBName[p.cfg.FlagColumn]; !hasCol {
		return
	}

	mode := contract.SoftDeleteActiveOnly
	if ctxMode, ok := contract.SoftDeleteModeFromContext(tx.Statement.Context); ok {
		mode = ctxMode
	}

	// When root runs in OnlyDeleted mode, preloaded associations follow
	// OnlyDeletedPreloadMode (default PreloadIncludeAll) so children of a
	// soft-deleted aggregate are not inadvertently hidden.
	if contract.IsInPreload(tx.Statement.Context) && mode == contract.SoftDeleteOnlyDeleted {
		switch p.cfg.OnlyDeletedPreloadMode {
		case contract.PreloadIncludeAll:
			mode = contract.SoftDeleteIncludeDeleted
		case contract.PreloadActiveOnly:
			mode = contract.SoftDeleteActiveOnly
		case contract.PreloadOnlyDeleted:
			mode = contract.SoftDeleteOnlyDeleted
		}
	}

	tx.Statement.InstanceSet(softDeleteAppliedInstKey, true)

	if mode == contract.SoftDeleteIncludeDeleted {
		return
	}

	tableRef := extractTableRef(tx.Statement.Table, tx.Statement.Schema.Table)

	wantDeleted := mode == contract.SoftDeleteOnlyDeleted
	tx.Statement.AddClause(clause.Where{
		Exprs: []clause.Expression{
			clause.Eq{
				Column: clause.Column{Table: tableRef, Name: p.cfg.FlagColumn},
				Value:  wantDeleted,
			},
		},
	})
}

// extractTableRef returns the SQL table qualifier suitable for clause.Column.Table.
// When tableName carries an alias such as "orders AS o" or "orders o", only the
// alias identifier ("o") is returned so PostgreSQL does not reject quoted aliases.
func extractTableRef(tableName, schemaTable string) string {
	raw := strings.TrimSpace(tableName)
	if raw == "" {
		raw = strings.TrimSpace(schemaTable)
	}
	if raw == "" {
		return ""
	}
	fields := strings.Fields(raw)
	switch {
	case len(fields) >= 3 && strings.EqualFold(fields[len(fields)-2], "AS"):
		return trimSQLQuotes(fields[len(fields)-1])
	case len(fields) >= 2:
		return trimSQLQuotes(fields[len(fields)-1])
	default:
		return trimSQLQuotes(fields[0])
	}
}

func trimSQLQuotes(ident string) string {
	return strings.Trim(ident, "\"`")
}
