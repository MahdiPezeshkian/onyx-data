package db

import (
	"log/slog"
	"time"

	"gorm.io/gorm"
)

const (
	slowQueryPluginName  = "onyx:slow_query"
	slowQueryStartKey    = "onyx:query_start_time"
	slowQueryBeforeQuery = "onyx:slow_query_before_query"
	slowQueryAfterQuery  = "onyx:slow_query_after_query"
)

type slowQueryPlugin struct {
	threshold time.Duration
	logger    *slog.Logger
}

func newSlowQueryPlugin(threshold time.Duration, logger *slog.Logger) *slowQueryPlugin {
	return &slowQueryPlugin{threshold: threshold, logger: logger}
}

func (p *slowQueryPlugin) Name() string { return slowQueryPluginName }

func (p *slowQueryPlugin) Initialize(db *gorm.DB) error {
	if err := upsertBefore(db.Callback().Query().Get, db.Callback().Query().Replace,
		func(n string, fn func(*gorm.DB)) error {
			return db.Callback().Query().Before("gorm:query").Register(n, fn)
		},
		slowQueryBeforeQuery, p.before); err != nil {
		return err
	}
	if db.Callback().Query().Get(slowQueryAfterQuery) != nil {
		return db.Callback().Query().Replace(slowQueryAfterQuery, p.after)
	}
	return db.Callback().Query().After("gorm:query").Register(slowQueryAfterQuery, p.after)
}

func (p *slowQueryPlugin) before(tx *gorm.DB) {
	if tx == nil || tx.Statement == nil {
		return
	}
	tx.Statement.InstanceSet(slowQueryStartKey, time.Now())
}

func (p *slowQueryPlugin) after(tx *gorm.DB) {
	if tx == nil || tx.Statement == nil || p.logger == nil {
		return
	}
	raw, ok := tx.Statement.InstanceGet(slowQueryStartKey)
	if !ok {
		return
	}
	started, ok := raw.(time.Time)
	if !ok {
		return
	}
	elapsed := time.Since(started)
	if elapsed < p.threshold {
		return
	}
	p.logger.WarnContext(tx.Statement.Context, "slow query detected",
		slog.String("table", tx.Statement.Table),
		slog.Duration("duration", elapsed),
		slog.Int64("rows_affected", tx.RowsAffected),
	)
}
