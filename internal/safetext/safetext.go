// Package safetext is an error as a log line may carry it: without the
// personal data its text can quote (a PostgreSQL message or detail, an
// e-mail or IPv4 address). events and health use it.
package safetext

import (
	"errors"
	"regexp"
	"strings"

	"github.com/jackc/pgx/v5/pgconn"
)

var (
	emailLike = regexp.MustCompile(`[^\s@"'<>(),;:]+@[^\s@"'<>(),;:]+\.[A-Za-z]{2,}`)
	ipv4Like  = regexp.MustCompile(`\b\d{1,3}(?:\.\d{1,3}){3}\b`)
)

// Error is err's text, masked (Mask); empty for nil.
func Error(err error) string {
	if err == nil {
		return ""
	}
	return Mask(err, err.Error())
}

// Mask is text, err's or a version of it, as a log line may carry it: a
// PostgreSQL error in err gives way to its SQLSTATE and constraint, e-mail
// and IPv4 addresses to [e-mail] and [ip].
func Mask(err error, text string) string {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		safe := "PostgreSQL error (SQLSTATE " + pgErr.Code + ")"
		if pgErr.ConstraintName != "" {
			safe = "PostgreSQL error (SQLSTATE " + pgErr.Code + ", constraint " + pgErr.ConstraintName + ")"
		}
		if inner := pgErr.Error(); strings.Contains(text, inner) {
			text = strings.ReplaceAll(text, inner, safe)
		} else {
			text = safe
		}
	}
	return Addresses(text)
}

// Addresses is text with its e-mail and IPv4 addresses masked.
func Addresses(text string) string {
	text = emailLike.ReplaceAllString(text, "[e-mail]")
	return ipv4Like.ReplaceAllString(text, "[ip]")
}
