package implementation

import (
	"context"
	"errors"
	"regexp"
	"strings"
	"time"

	"github.com/MahdiPezeshkian/onyx-data/db/sql/contract"
	"gorm.io/gorm"
)

var (
	updatePrefixRe      = regexp.MustCompile(`(?i)^\s*update\s+`)
	setKeywordRe        = regexp.MustCompile(`(?i)\bset\b`)
	whereKeywordRe      = regexp.MustCompile(`(?i)\bwhere\b`)
	forbiddenUpdateKwRe = regexp.MustCompile(`(?i)\b(delete|truncate|drop|alter|create|insert|grant|revoke|exec|execute|copy|call|do)\b`)
)

// CommandBaseRepository executes validated, parameterized raw SQL UPDATE
// commands on a transaction handle.
type CommandBaseRepository struct {
	tx             *gorm.DB
	requireTx      bool
	inTx           bool
	defaultTimeout time.Duration
}

// NewCommandRepository builds a command repository that runs statements on tx.
func NewCommandRepository(tx *gorm.DB) *CommandBaseRepository {
	return &CommandBaseRepository{
		tx: tx,
	}
}

// NewCommandRepositoryWithOptions builds a command repository configured with
// safety and timeout options from UnitOfWork.
func NewCommandRepositoryWithOptions(tx *gorm.DB, opts RepoOptions) *CommandBaseRepository {
	return &CommandBaseRepository{
		tx:             tx,
		requireTx:      opts.RequireTxForWrites,
		inTx:           opts.InTx,
		defaultTimeout: opts.DefaultTimeout,
	}
}

// ApplyUpdateCommand validates and executes the UPDATE statement returned by
// command and reports the number of affected rows. When RequireTxForWrites is
// enabled and no transaction is active, it returns contract.ErrNoTransaction.
func (c *CommandBaseRepository) ApplyUpdateCommand(
	ctx context.Context,
	command contract.Command,
) (rowsAffected int64, err error) {
	if c.requireTx && !c.inTx {
		return 0, contract.ErrNoTransaction
	}
	if command == nil {
		return 0, errors.New("command must not be nil")
	}
	if ctx == nil {
		ctx = context.Background()
	}

	query, args := command.RawUpdateQuery()
	if strings.TrimSpace(query) == "" {
		return 0, errors.New("empty command query")
	}

	if err = validateUpdateQuery(query); err != nil {
		return 0, err
	}

	callCtx, cancel := applyTimeout(ctx, c.defaultTimeout)
	defer cancel()

	res := c.tx.WithContext(callCtx).Exec(query, args...)
	if res.Error != nil {
		return 0, res.Error
	}

	return res.RowsAffected, nil
}

// validateUpdateQuery enforces a single parameterized UPDATE statement with a
// non-empty WHERE clause. It rejects multi-statement queries (';'), SQL
// comments ('--', '/*', '*/'), and destructive/DDL keywords using whole-word
// matching (so column names like is_deleted or created_at remain allowed).
func validateUpdateQuery(query string) error {
	trimmed := strings.TrimSpace(query)
	if trimmed == "" {
		return errors.New("empty command query")
	}
	if strings.Contains(trimmed, ";") {
		return errors.New("multi-statement queries (';') are not allowed")
	}
	if strings.Contains(trimmed, "--") || strings.Contains(trimmed, "/*") || strings.Contains(trimmed, "*/") {
		return errors.New("SQL comments are not allowed in update commands")
	}
	if !updatePrefixRe.MatchString(trimmed) {
		return errors.New("only UPDATE queries are allowed")
	}
	if forbiddenUpdateKwRe.MatchString(trimmed) {
		return errors.New("forbidden sql keyword detected")
	}

	setLoc := setKeywordRe.FindStringIndex(trimmed)
	whereLoc := whereKeywordRe.FindStringIndex(trimmed)
	if setLoc == nil || whereLoc == nil || whereLoc[0] < setLoc[1] {
		return errors.New("UPDATE query must contain a WHERE clause")
	}
	if strings.TrimSpace(trimmed[whereLoc[1]:]) == "" {
		return errors.New("UPDATE query WHERE clause must not be empty")
	}

	return nil
}
