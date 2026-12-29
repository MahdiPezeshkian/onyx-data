package db

import (
	"errors"

	"github.com/MahdiPezeshkian/onyx-data/db/sql/contract"
	"gorm.io/gorm"
)

const sqlStateUniqueViolation = "23505"

// SQLState extracts the SQLSTATE code from err without coupling to any database
// driver. It inspects the error chain via errors.As for any error implementing
// interface{ SQLState() string } (such as *pgconn.PgError) and returns "" when
// err is nil or no SQLSTATE is present.
func SQLState(err error) string {
	return contract.SQLState(err)
}

// IsSQLState reports whether err carries the given non-empty SQLSTATE code,
// matching any error in the chain implementing interface{ SQLState() string }
// without depending on a database driver.
func IsSQLState(err error, code string) bool {
	return contract.IsSQLState(err, code)
}

// IsUniqueViolation reports whether err represents a unique constraint violation.
// Without coupling to any database driver, it matches both gorm.ErrDuplicatedKey
// and any error in the chain implementing interface{ SQLState() string } with
// code "23505" (such as *pgconn.PgError). It returns false when err is nil.
func IsUniqueViolation(err error) bool {
	if err == nil {
		return false
	}
	return errors.Is(err, gorm.ErrDuplicatedKey) || contract.IsSQLState(err, sqlStateUniqueViolation)
}
