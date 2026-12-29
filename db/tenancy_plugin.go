package db

import (
	"reflect"
	"strings"

	"github.com/MahdiPezeshkian/onyx-data/db/sql/contract"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

const (
	tenancyPluginName     = "onyx:multi_tenancy"
	tenancyQueryCBName    = "onyx:tenancy_query"
	tenancyRowCBName      = "onyx:tenancy_row"
	tenancyUpdateCBName   = "onyx:tenancy_update"
	tenancyDeleteCBName   = "onyx:tenancy_delete"
	tenancyCreateCBName   = "onyx:tenancy_create"
	tenancyAppliedInstKey = "onyx:tenancy_applied"
)

// tenancyPlugin enforces automatic table-qualified tenant scoping across queries
// and mutations for models declaring MultiTenancyConfig.ColumnName.
type tenancyPlugin struct {
	cfg MultiTenancyConfig
}

func newTenancyPlugin(cfg MultiTenancyConfig) *tenancyPlugin {
	if cfg.ColumnName == "" {
		cfg.ColumnName = "org_id"
	}
	return &tenancyPlugin{cfg: cfg}
}

func (p *tenancyPlugin) Name() string { return tenancyPluginName }

func (p *tenancyPlugin) Initialize(db *gorm.DB) error {
	if err := upsertBefore(db.Callback().Query().Get, db.Callback().Query().Replace,
		func(n string, fn func(*gorm.DB)) error {
			return db.Callback().Query().Before("gorm:query").Register(n, fn)
		},
		tenancyQueryCBName, p.applyFilter); err != nil {
		return err
	}
	if err := upsertBefore(db.Callback().Row().Get, db.Callback().Row().Replace,
		func(n string, fn func(*gorm.DB)) error { return db.Callback().Row().Before("gorm:row").Register(n, fn) },
		tenancyRowCBName, p.applyFilter); err != nil {
		return err
	}
	if err := upsertBefore(db.Callback().Update().Get, db.Callback().Update().Replace,
		func(n string, fn func(*gorm.DB)) error {
			return db.Callback().Update().Before("gorm:update").Register(n, fn)
		},
		tenancyUpdateCBName, p.applyFilter); err != nil {
		return err
	}
	if err := upsertBefore(db.Callback().Delete().Get, db.Callback().Delete().Replace,
		func(n string, fn func(*gorm.DB)) error {
			return db.Callback().Delete().Before("gorm:delete").Register(n, fn)
		},
		tenancyDeleteCBName, p.applyFilter); err != nil {
		return err
	}
	if err := upsertBefore(db.Callback().Create().Get, db.Callback().Create().Replace,
		func(n string, fn func(*gorm.DB)) error {
			return db.Callback().Create().Before("gorm:create").Register(n, fn)
		},
		tenancyCreateCBName, p.applyCreate); err != nil {
		return err
	}
	return nil
}

func upsertBefore(
	get func(string) func(*gorm.DB),
	replace func(string, func(*gorm.DB)) error,
	register func(string, func(*gorm.DB)) error,
	name string,
	fn func(*gorm.DB),
) error {
	if get(name) != nil {
		return replace(name, fn)
	}
	return register(name, fn)
}

func (p *tenancyPlugin) resolveSchema(tx *gorm.DB) bool {
	if tx.Statement.Schema == nil {
		if tx.Statement.Model != nil {
			_ = tx.Statement.Parse(tx.Statement.Model)
		} else if tx.Statement.Dest != nil {
			_ = tx.Statement.Parse(tx.Statement.Dest)
		}
	}
	if tx.Statement.Schema == nil {
		return false
	}
	_, hasCol := tx.Statement.Schema.FieldsByDBName[p.cfg.ColumnName]
	return hasCol
}

func (p *tenancyPlugin) resolveTenant(tx *gorm.DB) (any, bool, bool) {
	ctx := tx.Statement.Context
	if contract.IsTenantScopeBypassed(ctx) {
		return nil, false, false
	}
	tid, ok := contract.TenantFromContext(ctx)
	if !ok || isZeroTenantValue(tid) {
		if p.cfg.FailClosedWithoutTenant {
			_ = tx.AddError(contract.ErrTenantRequired)
			return nil, false, true
		}
		return nil, false, false
	}
	return tid, true, false
}

func (p *tenancyPlugin) applyFilter(tx *gorm.DB) {
	if tx == nil || tx.Statement == nil || tx.Error != nil || tx.Statement.SQL.Len() > 0 {
		return
	}
	if _, applied := tx.Statement.InstanceGet(tenancyAppliedInstKey); applied {
		return
	}
	if !p.resolveSchema(tx) {
		return
	}
	tid, ok, errored := p.resolveTenant(tx)
	if errored || !ok {
		return
	}

	tx.Statement.InstanceSet(tenancyAppliedInstKey, true)
	tableRef := extractTableRef(tx.Statement.Table, tx.Statement.Schema.Table)
	tx.Statement.AddClause(clause.Where{
		Exprs: []clause.Expression{
			clause.Eq{
				Column: clause.Column{Table: tableRef, Name: p.cfg.ColumnName},
				Value:  tid,
			},
		},
	})
}

func (p *tenancyPlugin) applyCreate(tx *gorm.DB) {
	if tx == nil || tx.Statement == nil || tx.Error != nil || tx.Statement.SQL.Len() > 0 {
		return
	}
	if !p.resolveSchema(tx) {
		return
	}
	tid, ok, errored := p.resolveTenant(tx)
	if errored || !ok {
		return
	}

	field := tx.Statement.Schema.FieldsByDBName[p.cfg.ColumnName]
	if field == nil {
		return
	}

	rv := tx.Statement.ReflectValue
	for rv.Kind() == reflect.Ptr {
		if rv.IsNil() {
			return
		}
		rv = rv.Elem()
	}
	switch rv.Kind() {
	case reflect.Struct:
		val, isZero := field.ValueOf(tx.Statement.Context, rv)
		if isZero {
			_ = field.Set(tx.Statement.Context, rv, tid)
		} else if !reflect.DeepEqual(val, tid) {
			_ = tx.AddError(contract.ErrTenantRequired)
		}
	case reflect.Slice, reflect.Array:
		for i := 0; i < rv.Len(); i++ {
			elem := rv.Index(i)
			for elem.Kind() == reflect.Ptr {
				if elem.IsNil() {
					break
				}
				elem = elem.Elem()
			}
			if elem.Kind() != reflect.Struct {
				continue
			}
			val, isZero := field.ValueOf(tx.Statement.Context, elem)
			if isZero {
				_ = field.Set(tx.Statement.Context, elem, tid)
			} else if !reflect.DeepEqual(val, tid) {
				_ = tx.AddError(contract.ErrTenantRequired)
				return
			}
		}
	}
}

func isZeroTenantValue(v any) bool {
	if v == nil {
		return true
	}
	rv := reflect.ValueOf(v)
	if rv.Kind() == reflect.String {
		return strings.TrimSpace(rv.String()) == ""
	}
	return rv.IsZero()
}
