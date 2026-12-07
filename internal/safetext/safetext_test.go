package safetext

import (
	"errors"
	"fmt"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
)

func TestError(t *testing.T) {
	pg := &pgconn.PgError{Code: "23505", Message: "duplicate key", Detail: "Key (email)=(ada@example.com)", ConstraintName: "users_email_key"}
	for err, want := range map[error]string{
		fmt.Errorf("insert: %w", pg): "insert: PostgreSQL error (SQLSTATE 23505, constraint users_email_key)",
		errors.New("failed to connect to `user=core database=core`: 10.0.1.5:5432 (postgres): dial error"): "failed to connect to `user=core database=core`: [ip]:5432 (postgres): dial error",
		errors.New("guest ada@x.org"): "guest [e-mail]",
	} {
		if got := Error(err); got != want {
			t.Errorf("%q, want %q", got, want)
		}
	}
	if Error(nil) != "" {
		t.Fatal("nil")
	}
}
