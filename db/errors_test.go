package db_test

import (
	"errors"
	"fmt"
	"testing"

	"github.com/MahdiPezeshkian/onyx-data/db"
	"github.com/MahdiPezeshkian/onyx-data/db/sql/contract"
	"gorm.io/gorm"
)

type fakeSQLStateError struct {
	code string
	msg  string
}

func (e *fakeSQLStateError) Error() string    { return e.msg }
func (e *fakeSQLStateError) SQLState() string { return e.code }

func TestSQLStateAndIsSQLState(t *testing.T) {
	errUnique := &fakeSQLStateError{code: "23505", msg: "duplicate key value violates unique constraint"}
	errFK := &fakeSQLStateError{code: "23503", msg: "insert or update on table violates foreign key constraint"}
	errEmptyCode := &fakeSQLStateError{code: "", msg: "empty sqlstate"}
	errPlain := errors.New("plain error")

	stateCases := []struct {
		name string
		err  error
		want string
	}{
		{name: "nil", err: nil, want: ""},
		{name: "direct 23505", err: errUnique, want: "23505"},
		{name: "wrapped 23505", err: fmt.Errorf("commit failed: %w", errUnique), want: "23505"},
		{name: "double-wrapped 23503", err: fmt.Errorf("outer: %w", fmt.Errorf("inner: %w", errFK)), want: "23503"},
		{name: "plain error", err: errPlain, want: ""},
		{name: "empty code", err: errEmptyCode, want: ""},
	}

	for _, tc := range stateCases {
		t.Run("SQLState/"+tc.name, func(t *testing.T) {
			if got := db.SQLState(tc.err); got != tc.want {
				t.Fatalf("db.SQLState(%v) = %q, want %q", tc.err, got, tc.want)
			}
			if got := contract.SQLState(tc.err); got != tc.want {
				t.Fatalf("contract.SQLState(%v) = %q, want %q", tc.err, got, tc.want)
			}
		})
	}

	matchCases := []struct {
		name string
		err  error
		code string
		want bool
	}{
		{name: "nil with code", err: nil, code: "23505", want: false},
		{name: "nil with empty code", err: nil, code: "", want: false},
		{name: "direct match", err: errUnique, code: "23505", want: true},
		{name: "wrapped match", err: fmt.Errorf("repo: %w", errUnique), code: "23505", want: true},
		{name: "mismatch code", err: errFK, code: "23505", want: false},
		{name: "other code match", err: errFK, code: "23503", want: true},
		{name: "plain error", err: errPlain, code: "23505", want: false},
		{name: "empty code on sqlstate err", err: errUnique, code: "", want: false},
		{name: "empty code on plain err", err: errPlain, code: "", want: false},
		{name: "empty code on empty sqlstate err", err: errEmptyCode, code: "", want: false},
	}

	for _, tc := range matchCases {
		t.Run("IsSQLState/"+tc.name, func(t *testing.T) {
			if got := db.IsSQLState(tc.err, tc.code); got != tc.want {
				t.Fatalf("db.IsSQLState(%v, %q) = %v, want %v", tc.err, tc.code, got, tc.want)
			}
			if got := contract.IsSQLState(tc.err, tc.code); got != tc.want {
				t.Fatalf("contract.IsSQLState(%v, %q) = %v, want %v", tc.err, tc.code, got, tc.want)
			}
		})
	}
}

func TestIsUniqueViolation(t *testing.T) {
	err23505 := &fakeSQLStateError{code: "23505", msg: "duplicate key"}
	err23503 := &fakeSQLStateError{code: "23503", msg: "foreign key violation"}
	errPlain := errors.New("some other error")

	cases := []struct {
		name string
		err  error
		want bool
	}{
		{name: "nil", err: nil, want: false},
		{name: "direct gorm.ErrDuplicatedKey", err: gorm.ErrDuplicatedKey, want: true},
		{name: "wrapped gorm.ErrDuplicatedKey", err: fmt.Errorf("create user: %w", gorm.ErrDuplicatedKey), want: true},
		{name: "direct 23505", err: err23505, want: true},
		{name: "wrapped 23505", err: fmt.Errorf("insert node: %w", err23505), want: true},
		{name: "23503 foreign key", err: err23503, want: false},
		{name: "wrapped 23503", err: fmt.Errorf("insert node: %w", err23503), want: false},
		{name: "plain error", err: errPlain, want: false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := db.IsUniqueViolation(tc.err); got != tc.want {
				t.Fatalf("db.IsUniqueViolation(%v) = %v, want %v", tc.err, got, tc.want)
			}
		})
	}
}
