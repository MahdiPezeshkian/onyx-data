// Package testkit provides deterministic in-process GORM test helpers for
// verifying specifications, SQL generation, transactions, advisory locks, and
// post-commit hooks without external databases or custom database/sql/driver
// boilerplate.
package testkit

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/MahdiPezeshkian/onyx-data/db/sql/contract"
	"gorm.io/gorm"
	"gorm.io/gorm/callbacks"
	"gorm.io/gorm/clause"
	"gorm.io/gorm/logger"
	"gorm.io/gorm/schema"
)

// postgresTestDialector is a lightweight in-process PostgreSQL GORM dialector
// using double-quoted identifiers and $1, $2, ... positional bind parameters.
type postgresTestDialector struct {
	pool *sql.DB
}

func (postgresTestDialector) Name() string { return "postgres" }

func (d postgresTestDialector) Initialize(db *gorm.DB) error {
	if d.pool != nil {
		db.ConnPool = d.pool
	}
	callbacks.RegisterDefaultCallbacks(db, &callbacks.Config{})
	return nil
}

func (postgresTestDialector) Migrator(*gorm.DB) gorm.Migrator { return nil }
func (postgresTestDialector) DataTypeOf(*schema.Field) string { return "" }
func (postgresTestDialector) DefaultValueOf(*schema.Field) clause.Expression {
	return clause.Expr{SQL: "DEFAULT"}
}
func (postgresTestDialector) BindVarTo(w clause.Writer, stmt *gorm.Statement, _ interface{}) {
	_ = w.WriteByte('$')
	_, _ = w.WriteString(strconv.Itoa(len(stmt.Vars)))
}
func (postgresTestDialector) QuoteTo(w clause.Writer, name string) {
	if name == "*" {
		_, _ = w.WriteString(name)
		return
	}
	_, _ = w.WriteString(`"` + strings.ReplaceAll(name, `"`, `""`) + `"`)
}
func (postgresTestDialector) Explain(sqlStr string, vars ...interface{}) string {
	return logger.ExplainSQL(sqlStr, nil, `'`, vars...)
}

// NewDryRunPostgresDB opens a PostgreSQL-dialect GORM handle configured with
// DryRun enabled so callers can build and inspect SQL without executing queries.
func NewDryRunPostgresDB(t testing.TB) *gorm.DB {
	t.Helper()
	gdb, err := gorm.Open(postgresTestDialector{}, &gorm.Config{
		DryRun:               true,
		DisableAutomaticPing: true,
		Logger:               logger.Discard,
	})
	if err != nil {
		t.Fatalf("testkit.NewDryRunPostgresDB: %v", err)
	}
	return gdb
}

// SpecSQL renders the SQL statement and bound arguments produced by spec
// against table using a DryRun PostgreSQL GORM handle. If table is empty, the
// table name is inferred from T.
func SpecSQL[T any](t testing.TB, table string, spec contract.Specification[T]) (string, []any) {
	t.Helper()
	if spec == nil {
		t.Fatalf("testkit.SpecSQL: spec must not be nil")
	}
	if rawSQL, args := spec.RawQuery(); rawSQL != "" {
		return rawSQL, args
	}
	gdb := NewDryRunPostgresDB(t)
	tx := gdb.Session(&gorm.Session{DryRun: true, Context: context.Background()})
	if table != "" {
		tx = tx.Table(table)
	}
	if aware, ok := spec.(contract.SoftDeleteAware); ok {
		tx = tx.WithContext(contract.WithSoftDeleteMode(tx.Statement.Context, aware.SoftDeleteMode()))
	}
	tx = spec.Apply(tx)
	var rows []T
	stmt := tx.Find(&rows)
	if stmt.Error != nil {
		t.Fatalf("testkit.SpecSQL: %v", stmt.Error)
	}
	vars := make([]any, len(stmt.Statement.Vars))
	copy(vars, stmt.Statement.Vars)
	return stmt.Statement.SQL.String(), vars
}

// RecordedQuery captures a single SQL query or exec observed by TxRecorder.
type RecordedQuery struct {
	Kind  string // "exec" or "query"
	Query string
	Args  []any
	InTx  bool
	Err   error
}

// AdvisoryLockCall records a PostgreSQL advisory lock acquisition.
// For hashtextextended(?, 0) locks, KeyName carries the string lock key;
// for numeric locks, Key carries the int64 lock key.
type AdvisoryLockCall struct {
	Shared  bool
	Key     int64
	KeyName string
	Query   string
	InTx    bool
}

// TxEvent records a lifecycle or SQL event in chronological order.
type TxEvent struct {
	Kind  string // "begin", "exec", "query", "advisory_lock", "advisory_lock_shared", "commit", "rollback", "after_commit"
	Query string
	Args  []any
	Label string
	InTx  bool
}

type queryStub struct {
	match   string
	columns []string
	rows    [][]driver.Value
	err     error
	once    bool
}

type execStub struct {
	match        string
	rowsAffected int64
	err          error
	once         bool
}

// TxRecorder captures transactions, SQL statements, advisory locks, and
// post-commit callbacks for assertions in unit tests.
type TxRecorder struct {
	mu                  sync.Mutex
	Begins              int
	Commits             int
	Rollbacks           int
	Execs               []RecordedQuery
	Queries             []RecordedQuery
	AdvisoryLocks       []AdvisoryLockCall
	AfterCommits        []string
	Timeline            []TxEvent
	defaultRowsAffected int64
	nextRowsAffected    []int64
	beginErr            error
	commitErr           error
	rollbackErr         error
	queryStubs          []queryStub
	execStubs           []execStub
}

// NewTxRecorderDB creates an in-process PostgreSQL-dialect *gorm.DB backed by a
// concurrency-safe TxRecorder driver. The underlying sql.DB is closed
// automatically during t.Cleanup.
func NewTxRecorderDB(t testing.TB) (*gorm.DB, *TxRecorder) {
	t.Helper()
	rec := &TxRecorder{defaultRowsAffected: 1}
	pool := sql.OpenDB(recorderConnector{rec: rec})
	pool.SetMaxOpenConns(4)
	gdb, err := gorm.Open(postgresTestDialector{pool: pool}, &gorm.Config{
		DisableAutomaticPing:   true,
		SkipDefaultTransaction: true,
		Logger:                 logger.Discard,
	})
	if err != nil {
		_ = pool.Close()
		t.Fatalf("testkit.NewTxRecorderDB: %v", err)
	}
	t.Cleanup(func() { _ = pool.Close() })
	return gdb, rec
}

// SetRowsAffected sets the default RowsAffected returned by Exec statements.
func (r *TxRecorder) SetRowsAffected(n int64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.defaultRowsAffected = n
}

// QueueRowsAffected queues per-Exec RowsAffected values consumed in FIFO order.
func (r *TxRecorder) QueueRowsAffected(values ...int64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.nextRowsAffected = append(r.nextRowsAffected, values...)
}

// OnBegin configures an error returned by subsequent Begin calls.
func (r *TxRecorder) OnBegin(err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.beginErr = err
}

// OnCommit configures an error returned by subsequent Commit calls.
func (r *TxRecorder) OnCommit(err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.commitErr = err
}

// OnQuery registers a stubbed result returned whenever a query contains match
// (an empty match matches any query).
func (r *TxRecorder) OnQuery(match string, columns []string, rows [][]driver.Value, err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.queryStubs = append(r.queryStubs, queryStub{
		match:   match,
		columns: columns,
		rows:    rows,
		err:     err,
	})
}

// OnQueryOnce registers a one-shot stubbed query result consumed on its first match.
func (r *TxRecorder) OnQueryOnce(match string, columns []string, rows [][]driver.Value, err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.queryStubs = append(r.queryStubs, queryStub{
		match:   match,
		columns: columns,
		rows:    rows,
		err:     err,
		once:    true,
	})
}

// OnExec registers a stubbed Exec result whenever an exec SQL contains match.
func (r *TxRecorder) OnExec(match string, rowsAffected int64, err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.execStubs = append(r.execStubs, execStub{
		match:        match,
		rowsAffected: rowsAffected,
		err:          err,
	})
}

// OnExecOnce registers a one-shot stubbed Exec result consumed on its first match.
func (r *TxRecorder) OnExecOnce(match string, rowsAffected int64, err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.execStubs = append(r.execStubs, execStub{
		match:        match,
		rowsAffected: rowsAffected,
		err:          err,
		once:         true,
	})
}

// RecordAfterCommit records a post-commit callback label on the timeline so
// tests can assert that hooks execute strictly after Commit.
func (r *TxRecorder) RecordAfterCommit(label string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.AfterCommits = append(r.AfterCommits, label)
	r.Timeline = append(r.Timeline, TxEvent{Kind: "after_commit", Label: label})
}

// Reset clears recorded events and counts while keeping stubbed behaviors intact.
func (r *TxRecorder) Reset() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.Begins = 0
	r.Commits = 0
	r.Rollbacks = 0
	r.Execs = nil
	r.Queries = nil
	r.AdvisoryLocks = nil
	r.AfterCommits = nil
	r.Timeline = nil
}

// AllSQL returns every recorded Exec and Query SQL string in timeline order.
func (r *TxRecorder) AllSQL() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []string
	for _, ev := range r.Timeline {
		if ev.Query != "" {
			out = append(out, ev.Query)
		}
	}
	return out
}

// SnapshotTimeline returns a copy of the recorded event timeline.
func (r *TxRecorder) SnapshotTimeline() []TxEvent {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]TxEvent, len(r.Timeline))
	copy(out, r.Timeline)
	return out
}

// -------------------- database/sql/driver implementation --------------------

type recorderConnector struct{ rec *TxRecorder }

func (c recorderConnector) Connect(context.Context) (driver.Conn, error) {
	return &recorderConn{rec: c.rec}, nil
}

func (c recorderConnector) Driver() driver.Driver { return recorderDriver{} }

type recorderDriver struct{}

func (recorderDriver) Open(string) (driver.Conn, error) {
	return nil, errors.New("testkit: use NewTxRecorderDB connector")
}

type recorderConn struct {
	rec  *TxRecorder
	inTx bool
}

func (c *recorderConn) Prepare(string) (driver.Stmt, error) {
	return nil, errors.New("testkit: prepare not supported")
}

func (c *recorderConn) Close() error { return nil }

func (c *recorderConn) Begin() (driver.Tx, error) {
	return c.BeginTx(context.Background(), driver.TxOptions{})
}

func (c *recorderConn) BeginTx(ctx context.Context, _ driver.TxOptions) (driver.Tx, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	c.rec.mu.Lock()
	err := c.rec.beginErr
	c.rec.Begins++
	c.rec.Timeline = append(c.rec.Timeline, TxEvent{Kind: "begin", InTx: true})
	c.rec.mu.Unlock()
	if err != nil {
		return nil, err
	}
	c.inTx = true
	return &recorderTx{conn: c}, nil
}

func extractArgs(named []driver.NamedValue) []any {
	if len(named) == 0 {
		return nil
	}
	out := make([]any, len(named))
	for i, nv := range named {
		out[i] = nv.Value
	}
	return out
}

func detectAdvisoryLock(query string, args []any) (matched bool, shared bool, key int64, keyName string) {
	low := strings.ToLower(query)
	switch {
	case strings.Contains(low, "pg_advisory_xact_lock_shared"):
		matched, shared = true, true
	case strings.Contains(low, "pg_advisory_xact_lock"):
		matched, shared = true, false
	case strings.Contains(low, "pg_advisory_lock_shared"):
		matched, shared = true, true
	case strings.Contains(low, "pg_advisory_lock"):
		matched, shared = true, false
	default:
		return false, false, 0, ""
	}
	if len(args) > 0 {
		switch v := args[0].(type) {
		case string:
			keyName = v
		case int64:
			key = v
		case int:
			key = int64(v)
		}
	}
	return matched, shared, key, keyName
}

func (c *recorderConn) ExecContext(ctx context.Context, query string, named []driver.NamedValue) (driver.Result, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	args := extractArgs(named)

	c.rec.mu.Lock()
	defer c.rec.mu.Unlock()

	rowsAffected := c.rec.defaultRowsAffected
	var stubErr error
	matchedStub := false
	for i, st := range c.rec.execStubs {
		if st.match == "" || strings.Contains(query, st.match) {
			rowsAffected = st.rowsAffected
			stubErr = st.err
			matchedStub = true
			if st.once {
				c.rec.execStubs = append(c.rec.execStubs[:i], c.rec.execStubs[i+1:]...)
			}
			break
		}
	}
	if !matchedStub && len(c.rec.nextRowsAffected) > 0 {
		rowsAffected = c.rec.nextRowsAffected[0]
		c.rec.nextRowsAffected = c.rec.nextRowsAffected[1:]
	}

	c.rec.Execs = append(c.rec.Execs, RecordedQuery{
		Kind:  "exec",
		Query: query,
		Args:  args,
		InTx:  c.inTx,
		Err:   stubErr,
	})

	if isLock, shared, key, keyName := detectAdvisoryLock(query, args); isLock {
		c.rec.AdvisoryLocks = append(c.rec.AdvisoryLocks, AdvisoryLockCall{
			Shared:  shared,
			Key:     key,
			KeyName: keyName,
			Query:   query,
			InTx:    c.inTx,
		})
		kind := "advisory_lock"
		if shared {
			kind = "advisory_lock_shared"
		}
		c.rec.Timeline = append(c.rec.Timeline, TxEvent{
			Kind:  kind,
			Query: query,
			Args:  args,
			InTx:  c.inTx,
		})
	} else {
		c.rec.Timeline = append(c.rec.Timeline, TxEvent{
			Kind:  "exec",
			Query: query,
			Args:  args,
			InTx:  c.inTx,
		})
	}

	if stubErr != nil {
		return nil, stubErr
	}
	return recorderResult{lastInsertID: 1, rowsAffected: rowsAffected}, nil
}

type recorderResult struct {
	lastInsertID int64
	rowsAffected int64
}

func (r recorderResult) LastInsertId() (int64, error) { return r.lastInsertID, nil }
func (r recorderResult) RowsAffected() (int64, error) { return r.rowsAffected, nil }

func (c *recorderConn) QueryContext(ctx context.Context, query string, named []driver.NamedValue) (driver.Rows, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	args := extractArgs(named)

	c.rec.mu.Lock()
	defer c.rec.mu.Unlock()

	var cols []string
	var rows [][]driver.Value
	var stubErr error
	for i, st := range c.rec.queryStubs {
		if st.match == "" || strings.Contains(query, st.match) {
			cols = st.columns
			rows = st.rows
			stubErr = st.err
			if st.once {
				c.rec.queryStubs = append(c.rec.queryStubs[:i], c.rec.queryStubs[i+1:]...)
			}
			break
		}
	}

	c.rec.Queries = append(c.rec.Queries, RecordedQuery{
		Kind:  "query",
		Query: query,
		Args:  args,
		InTx:  c.inTx,
		Err:   stubErr,
	})

	if isLock, shared, key, keyName := detectAdvisoryLock(query, args); isLock {
		c.rec.AdvisoryLocks = append(c.rec.AdvisoryLocks, AdvisoryLockCall{
			Shared:  shared,
			Key:     key,
			KeyName: keyName,
			Query:   query,
			InTx:    c.inTx,
		})
		kind := "advisory_lock"
		if shared {
			kind = "advisory_lock_shared"
		}
		c.rec.Timeline = append(c.rec.Timeline, TxEvent{
			Kind:  kind,
			Query: query,
			Args:  args,
			InTx:  c.inTx,
		})
	} else {
		c.rec.Timeline = append(c.rec.Timeline, TxEvent{
			Kind:  "query",
			Query: query,
			Args:  args,
			InTx:  c.inTx,
		})
	}

	if stubErr != nil {
		return nil, stubErr
	}
	if len(cols) == 0 && strings.Contains(strings.ToLower(query), "count(") {
		cols = []string{"count"}
		rows = [][]driver.Value{{int64(0)}}
	}
	return &recorderRows{columns: cols, values: rows}, nil
}

type recorderTx struct {
	conn *recorderConn
}

func (tx *recorderTx) Commit() error {
	tx.conn.rec.mu.Lock()
	err := tx.conn.rec.commitErr
	tx.conn.rec.Commits++
	tx.conn.rec.Timeline = append(tx.conn.rec.Timeline, TxEvent{Kind: "commit", InTx: false})
	tx.conn.rec.mu.Unlock()
	tx.conn.inTx = false
	return err
}

func (tx *recorderTx) Rollback() error {
	tx.conn.rec.mu.Lock()
	err := tx.conn.rec.rollbackErr
	tx.conn.rec.Rollbacks++
	tx.conn.rec.Timeline = append(tx.conn.rec.Timeline, TxEvent{Kind: "rollback", InTx: false})
	tx.conn.rec.mu.Unlock()
	tx.conn.inTx = false
	return err
}

type recorderRows struct {
	columns []string
	values  [][]driver.Value
	idx     int
}

func (r *recorderRows) Columns() []string { return r.columns }
func (r *recorderRows) Close() error      { return nil }
func (r *recorderRows) Next(dest []driver.Value) error {
	if r.idx >= len(r.values) {
		return io.EOF
	}
	row := r.values[r.idx]
	if len(row) != len(dest) {
		return fmt.Errorf("testkit: row column mismatch: got %d values for %d dest", len(row), len(dest))
	}
	copy(dest, row)
	r.idx++
	return nil
}
