// Bu dosya skylab-kulubu/skynotify-backend@9e7cbf195 internal/migrations/runner.go
// dosyasından uyarlanmıştır (skymail-backend'deki kopyasıyla birlikte).
// Copyright (c) 2026 Enes Genç. MIT Lisansı; tam metin: THIRD_PARTY_NOTICES.md.

// Package pgmigrate applies a service's embedded golang-migrate migrations
// to its PostgreSQL database before the service starts listening.
//
// A process holds a session advisory lock (hashtextextended(LockName, 0))
// from before it reads the migration version until it is through, so a task
// starting while another migrates waits instead of reading the version
// golang-migrate has marked dirty for the migration in progress.
//
// A database whose version is newer than every migration the build embeds
// is a rollback: the previous build starting on the schema a release with a
// migration left behind. Migrations are expand-contract (ADR-0103, decision
// 7), so the older code works on the newer schema; Run applies nothing,
// changes nothing and reports it (Result.Ahead) for the service to log. A
// dirty version, or a version below the newest embedded one that the build
// does not have, still stops startup: it needs a person. So does a build
// that embeds no migration at all.
//
// "Newer" is the version number alone: golang-migrate keeps only the
// current version, so a build's migrations numbered between its newest and
// the database's are taken as applied. Releases keep migrations in order
// (a new one is numbered above production's), which makes that hold.
package pgmigrate

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"net/url"
	"strings"
	"time"

	"github.com/golang-migrate/migrate/v4"
	_ "github.com/golang-migrate/migrate/v4/database/postgres"
	"github.com/golang-migrate/migrate/v4/source"
	"github.com/golang-migrate/migrate/v4/source/iofs"
	"github.com/jackc/pgx/v5"
)

// DefaultLockWait bounds the wait for another process's migrations unless
// Options.LockWait says otherwise. Past it Run fails and the task restarts
// (a migration that long needs a longer health check start period).
const DefaultLockWait = 5 * time.Minute

// lockPoll is how often a waiting process asks for the lock again.
const lockPoll = 500 * time.Millisecond

var (
	// ErrUnversionedSchema: the database holds tables but no migration
	// version, and no baseline was given. The service words the refusal.
	ErrUnversionedSchema = errors.New("database holds tables but no migration version")
	// ErrBaselineOnEmptyDatabase: a baseline was given for a database with no
	// tables; there is nothing to adopt.
	ErrBaselineOnEmptyDatabase = errors.New("a migration baseline cannot be used with an empty database")
)

// Options are a service's migrations and its database.
type Options struct {
	// DatabaseURL is the service's DATABASE_URL. pgxpool's pool_* settings
	// in a URL-form value are left out of the migrations' connections.
	DatabaseURL string
	// Migrations holds the service's NNN_name.up.sql and .down.sql files at
	// its root (an embed.FS of db/migrations).
	Migrations fs.FS
	// LockName names the advisory lock, one per service ("skymail-backend
	// migrations"). Required.
	LockName string
	// LockWait bounds the wait for the lock; 0 is DefaultLockWait.
	LockWait time.Duration
	// BaselineVersion, when not 0, adopts a database that holds the schema
	// but no migration version (one built before the service had
	// migrations): ValidateBaseline checks the schema, the version is
	// recorded (golang-migrate force) and the migrations after it run.
	BaselineVersion uint
	// ValidateBaseline checks that the unversioned schema is the one at
	// BaselineVersion; required with it.
	ValidateBaseline func(ctx context.Context, conn *pgx.Conn, version uint) error
}

// Result is where Run left the database.
type Result struct {
	// Version is the database's migration version.
	Version uint
	// Latest is the newest migration the build embeds (0: none).
	Latest uint
	// Ahead: Version is newer than Latest, the build is older than the
	// schema; nothing was applied. The service logs it as a warning with
	// both versions.
	Ahead bool
}

// Run applies the embedded migrations to the database and returns where it
// is. It holds LockName throughout, waiting up to LockWait (or until ctx
// ends) for a process that holds it; once it holds the lock it is not cut
// off by ctx, so a migration is never left half done by a stop signal.
func Run(ctx context.Context, opts Options) (Result, error) {
	if opts.Migrations == nil {
		return Result{}, errors.New("pgmigrate: Options.Migrations is required")
	}
	if opts.LockName == "" {
		return Result{}, errors.New("pgmigrate: Options.LockName is required")
	}
	if opts.BaselineVersion != 0 && opts.ValidateBaseline == nil {
		return Result{}, errors.New("pgmigrate: Options.BaselineVersion needs Options.ValidateBaseline")
	}
	latest, err := Latest(opts.Migrations)
	if err != nil {
		return Result{}, err
	}
	// pgxpool's settings mean nothing to a single connection, nor to
	// golang-migrate's lib/pq, which would send them to PostgreSQL as
	// unknown parameters and fail.
	databaseURL := withoutPoolSettings(opts.DatabaseURL)
	conn, err := pgx.Connect(ctx, databaseURL)
	if err != nil {
		return Result{}, fmt.Errorf("inspect database before migrations: %w", err)
	}
	// Closing the connection releases the lock.
	defer func() { _ = conn.Close(context.Background()) }()
	if err := lock(ctx, conn, opts.LockName, opts.LockWait); err != nil {
		return Result{}, err
	}
	ctx = context.WithoutCancel(ctx)

	files, err := iofs.New(opts.Migrations, ".")
	if err != nil {
		return Result{}, fmt.Errorf("open embedded migrations: %w", err)
	}
	runner, err := migrate.NewWithSourceInstance("iofs", files, databaseURL)
	if err != nil {
		return Result{}, fmt.Errorf("initialize database migrations: %w", err)
	}
	defer func() { _, _ = runner.Close() }()

	version, dirty, versionErr := runner.Version()
	if versionErr != nil && !errors.Is(versionErr, migrate.ErrNilVersion) {
		return Result{}, fmt.Errorf("read database migration version: %w", versionErr)
	}
	if dirty {
		return Result{}, fmt.Errorf("database migration version %d is dirty; manual recovery is required", version)
	}
	if versionErr == nil && latest > 0 && version > latest {
		return Result{Version: version, Latest: latest, Ahead: true}, nil
	}
	if errors.Is(versionErr, migrate.ErrNilVersion) {
		if err := adopt(ctx, conn, runner, files, opts); err != nil {
			return Result{}, err
		}
	}

	if err := runner.Up(); err != nil && !errors.Is(err, migrate.ErrNoChange) {
		return Result{}, fmt.Errorf("apply database migrations: %w", err)
	}
	version, dirty, err = runner.Version()
	if err != nil {
		return Result{}, fmt.Errorf("read applied database migration version: %w", err)
	}
	if dirty {
		return Result{}, fmt.Errorf("database migration version %d is dirty after apply", version)
	}
	return Result{Version: version, Latest: latest}, nil
}

// adopt decides about a database with no migration version: empty, it is
// migrated from the start; with tables, only at a verified baseline.
func adopt(ctx context.Context, conn *pgx.Conn, runner *migrate.Migrate, migrations source.Driver, opts Options) error {
	var tables int
	if err := conn.QueryRow(ctx, `
		SELECT count(*)
		FROM information_schema.tables
		WHERE table_schema = 'public'
		  AND table_type = 'BASE TABLE'
		  AND table_name <> 'schema_migrations'
	`).Scan(&tables); err != nil {
		return fmt.Errorf("inspect existing database schema: %w", err)
	}
	switch {
	case tables > 0 && opts.BaselineVersion == 0:
		return ErrUnversionedSchema
	case tables == 0 && opts.BaselineVersion != 0:
		return ErrBaselineOnEmptyDatabase
	case opts.BaselineVersion == 0:
		return nil
	}
	if err := opts.ValidateBaseline(ctx, conn, opts.BaselineVersion); err != nil {
		return err
	}
	up, _, err := migrations.ReadUp(opts.BaselineVersion)
	if err != nil {
		return fmt.Errorf("baseline migration %d is not embedded in this build", opts.BaselineVersion)
	}
	_ = up.Close()
	if err := runner.Force(int(opts.BaselineVersion)); err != nil {
		return fmt.Errorf("record database migration baseline %d: %w", opts.BaselineVersion, err)
	}
	return nil
}

// Latest returns the newest migration version in migrations (0 when there
// is none), as golang-migrate reads the file names.
func Latest(migrations fs.FS) (uint, error) {
	files, err := iofs.New(migrations, ".")
	if err != nil {
		return 0, fmt.Errorf("open embedded migrations: %w", err)
	}
	defer func() { _ = files.Close() }()
	version, err := files.First()
	if errors.Is(err, fs.ErrNotExist) {
		return 0, nil
	}
	if err != nil {
		return 0, fmt.Errorf("read embedded migrations: %w", err)
	}
	for {
		next, err := files.Next(version)
		if errors.Is(err, fs.ErrNotExist) {
			return version, nil
		}
		if err != nil {
			return 0, fmt.Errorf("read embedded migrations: %w", err)
		}
		version = next
	}
}

// lock takes name on conn, waiting for the process that holds it until ctx
// ends or wait (0: DefaultLockWait) has passed.
func lock(ctx context.Context, conn *pgx.Conn, name string, wait time.Duration) error {
	if wait <= 0 {
		wait = DefaultLockWait
	}
	waitCtx, cancel := context.WithTimeout(ctx, wait)
	defer cancel()
	for {
		var locked bool
		if err := conn.QueryRow(waitCtx, `SELECT pg_try_advisory_lock(hashtextextended($1, 0))`, name).Scan(&locked); err != nil {
			return fmt.Errorf("take the migration lock: %w", err)
		}
		if locked {
			return nil
		}
		select {
		case <-waitCtx.Done():
			return fmt.Errorf("wait for the migration lock (another process is migrating): %w", waitCtx.Err())
		case <-time.After(lockPoll):
		}
	}
}

// withoutPoolSettings drops pgxpool's pool_* settings from a URL-form
// DATABASE_URL. Anything else, a keyword/value string among them, is
// returned as it is.
func withoutPoolSettings(databaseURL string) string {
	parsed, err := url.Parse(databaseURL)
	if err != nil || parsed.Scheme == "" || parsed.RawQuery == "" {
		return databaseURL
	}
	query := parsed.Query()
	changed := false
	for key := range query {
		if strings.HasPrefix(key, "pool_") {
			query.Del(key)
			changed = true
		}
	}
	if !changed {
		return databaseURL
	}
	parsed.RawQuery = query.Encode()
	return parsed.String()
}
