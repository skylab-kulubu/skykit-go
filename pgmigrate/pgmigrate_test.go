// Bu dosya skylab-kulubu/skynotify-backend@9e7cbf195 internal/migrations/lock_test.go ve
// internal/migrations/runner_test.go dosyalarından uyarlanmıştır.
// Copyright (c) 2026 Enes Genç. MIT Lisansı; tam metin: THIRD_PARTY_NOTICES.md.

package pgmigrate_test

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"testing/fstest"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/skylab-kulubu/skykit-go/pgmigrate"
	"github.com/skylab-kulubu/skykit-go/testkit/postgres"
)

const lockName = "pgmigrate test migrations"

var fixture = postgres.Fixture{
	Name:      "pgmigrate",
	ImageEnv:  "SKYKIT_TEST_POSTGRES_IMAGE",
	ServerEnv: "SKYKIT_TEST_POSTGRES_URL",
	Memory:    "256m",
}

// migrationFiles is a service's db/migrations at a build: the files of the
// given versions out of three.
func migrationFiles(versions ...string) fstest.MapFS {
	all := map[string][2]string{
		"1": {"1_one", "CREATE TABLE one (id int PRIMARY KEY);|DROP TABLE one;"},
		"2": {"2_two", "CREATE TABLE two (id int PRIMARY KEY);|DROP TABLE two;"},
		"3": {"3_note", "ALTER TABLE one ADD COLUMN note text;|ALTER TABLE one DROP COLUMN note;"},
	}
	files := fstest.MapFS{}
	for _, v := range versions {
		m := all[v]
		up, down, _ := strings.Cut(m[1], "|")
		files[m[0]+".up.sql"] = &fstest.MapFile{Data: []byte(up)}
		files[m[0]+".down.sql"] = &fstest.MapFile{Data: []byte(down)}
	}
	return files
}

var (
	newer = migrationFiles("1", "2", "3") // the build being rolled back
	older = migrationFiles("1", "2")      // the build it is rolled back to
)

func options(url string, files fstest.MapFS) pgmigrate.Options {
	return pgmigrate.Options{DatabaseURL: url, Migrations: files, LockName: lockName}
}

func run(t *testing.T, url string, files fstest.MapFS) pgmigrate.Result {
	t.Helper()
	result, err := pgmigrate.Run(context.Background(), options(url, files))
	if err != nil {
		t.Fatal(err)
	}
	return result
}

func schemaVersion(t *testing.T, pool *pgxpool.Pool) (uint, bool) {
	t.Helper()
	var version int64
	var dirty bool
	if err := pool.QueryRow(context.Background(), `SELECT version, dirty FROM schema_migrations`).Scan(&version, &dirty); err != nil {
		t.Fatal(err)
	}
	return uint(version), dirty
}

func TestRunAppliesEveryMigrationAndIsIdempotent(t *testing.T) {
	db := fixture.StartDatabase(t)
	// DATABASE_URL may carry pgxpool's settings, which only the pool
	// understands; the migrations' own connections leave them out.
	first := run(t, db.URL+"&pool_max_conns=5&pool_max_conn_lifetime=1h", newer)
	if want := (pgmigrate.Result{Version: 3, Latest: 3}); first != want {
		t.Fatalf("first run = %+v, want %+v", first, want)
	}
	if again := run(t, db.URL, newer); again != first {
		t.Fatalf("second run = %+v, want %+v", again, first)
	}
}

// An older build on a schema an older build left behind carries it forward,
// as before.
func TestRunCarriesAnOlderSchemaForward(t *testing.T) {
	db := fixture.StartDatabase(t)
	run(t, db.URL, older)
	if got, want := run(t, db.URL, newer), (pgmigrate.Result{Version: 3, Latest: 3}); got != want {
		t.Fatalf("newer build = %+v, want %+v", got, want)
	}
}

// The rollback: the build before a release with a migration starts on the
// schema the release left (expand-contract keeps the older code working on
// it). It applies nothing, touches nothing and says so.
func TestRunStartsAnOlderBuildOnANewerSchema(t *testing.T) {
	db := fixture.StartDatabase(t)
	ctx := context.Background()
	run(t, db.URL, newer)
	if _, err := db.Pool.Exec(ctx, `INSERT INTO one (id, note) VALUES (1, 'kalır')`); err != nil {
		t.Fatal(err)
	}

	got := run(t, db.URL, older)
	if want := (pgmigrate.Result{Version: 3, Latest: 2, Ahead: true}); got != want {
		t.Fatalf("older build = %+v, want %+v", got, want)
	}
	if version, dirty := schemaVersion(t, db.Pool); version != 3 || dirty {
		t.Fatalf("schema_migrations = %d dirty=%v, want 3 clean", version, dirty)
	}
	var note string
	if err := db.Pool.QueryRow(ctx, `SELECT note FROM one WHERE id = 1`).Scan(&note); err != nil || note != "kalır" {
		t.Fatalf("the newer column: %q %v", note, err)
	}
	// And the newer build again finds nothing to do.
	if got, want := run(t, db.URL, newer), (pgmigrate.Result{Version: 3, Latest: 3}); got != want {
		t.Fatalf("newer build again = %+v, want %+v", got, want)
	}
}

// A newer migration that failed (its version left dirty) needs a person,
// whichever build starts.
func TestRunRefusesADirtyNewerSchema(t *testing.T) {
	db := fixture.StartDatabase(t)
	run(t, db.URL, newer)
	if _, err := db.Pool.Exec(context.Background(), `UPDATE schema_migrations SET dirty = true`); err != nil {
		t.Fatal(err)
	}
	for name, files := range map[string]fstest.MapFS{"older": older, "newer": newer} {
		if _, err := pgmigrate.Run(context.Background(), options(db.URL, files)); err == nil || !strings.Contains(err.Error(), "dirty") {
			t.Fatalf("%s build on a dirty version: %v, want the dirty refusal", name, err)
		}
	}
}

// A version below the build's newest that the build does not have (a
// migration of a branch it never saw) is not a rollback: it stops startup.
func TestRunRefusesAnUnknownVersionBelowItsNewest(t *testing.T) {
	db := fixture.StartDatabase(t)
	run(t, db.URL, older)
	_, err := pgmigrate.Run(context.Background(), options(db.URL, migrationFiles("1", "3")))
	if err == nil || !strings.Contains(err.Error(), "no migration found for version 2") {
		t.Fatalf("build without version 2 on version 2: %v", err)
	}
}

func TestRunRefusesAnUnversionedSchema(t *testing.T) {
	db := fixture.StartDatabase(t)
	if _, err := db.Pool.Exec(context.Background(), `CREATE TABLE someone_elses (id int)`); err != nil {
		t.Fatal(err)
	}
	if _, err := pgmigrate.Run(context.Background(), options(db.URL, newer)); !errors.Is(err, pgmigrate.ErrUnversionedSchema) {
		t.Fatalf("err = %v, want ErrUnversionedSchema", err)
	}
}

// A database built before its service had migrations is adopted at a
// baseline the service verifies, then carried forward from it.
func TestRunAdoptsAVerifiedBaseline(t *testing.T) {
	db := fixture.StartDatabase(t)
	ctx := context.Background()
	if _, err := db.Pool.Exec(ctx, `CREATE TABLE one (id int PRIMARY KEY); INSERT INTO one VALUES (7)`); err != nil {
		t.Fatal(err)
	}
	var validated []uint
	opts := options(db.URL, newer)
	opts.BaselineVersion = 1
	opts.ValidateBaseline = func(ctx context.Context, conn *pgx.Conn, version uint) error {
		validated = append(validated, version)
		var n int
		return conn.QueryRow(ctx, `SELECT count(*) FROM one`).Scan(&n)
	}
	got, err := pgmigrate.Run(ctx, opts)
	if err != nil || got != (pgmigrate.Result{Version: 3, Latest: 3}) {
		t.Fatalf("Run = %+v %v", got, err)
	}
	if len(validated) != 1 || validated[0] != 1 {
		t.Fatalf("validated %v, want [1]", validated)
	}
	var n int
	if err := db.Pool.QueryRow(ctx, `SELECT count(*) FROM one WHERE id = 7`).Scan(&n); err != nil || n != 1 {
		t.Fatalf("the adopted row: %d %v", n, err)
	}
}

func TestRunRefusesABaselineItCannotUse(t *testing.T) {
	ctx := context.Background()
	refused := errors.New("not the schema")
	for _, c := range []struct {
		name     string
		tables   bool
		version  uint
		validate func(context.Context, *pgx.Conn, uint) error
		want     func(error) bool
	}{
		{"empty database", false, 1, func(context.Context, *pgx.Conn, uint) error { return nil },
			func(err error) bool { return errors.Is(err, pgmigrate.ErrBaselineOnEmptyDatabase) }},
		{"validation fails", true, 1, func(context.Context, *pgx.Conn, uint) error { return refused },
			func(err error) bool { return errors.Is(err, refused) }},
		{"no validation", true, 1, nil,
			func(err error) bool { return err != nil && strings.Contains(err.Error(), "ValidateBaseline") }},
		{"not embedded", true, 9, func(context.Context, *pgx.Conn, uint) error { return nil },
			func(err error) bool { return err != nil && strings.Contains(err.Error(), "not embedded") }},
	} {
		t.Run(c.name, func(t *testing.T) {
			db := fixture.StartDatabase(t)
			if c.tables {
				if _, err := db.Pool.Exec(ctx, `CREATE TABLE one (id int PRIMARY KEY)`); err != nil {
					t.Fatal(err)
				}
			}
			opts := options(db.URL, newer)
			opts.BaselineVersion = c.version
			opts.ValidateBaseline = c.validate
			if _, err := pgmigrate.Run(ctx, opts); !c.want(err) {
				t.Fatalf("err = %v", err)
			}
			var versioned bool
			if err := db.Pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM schema_migrations)`).Scan(&versioned); err == nil && versioned {
				t.Fatal("a refused baseline was recorded")
			}
		})
	}
}

func TestRunNeedsItsOptions(t *testing.T) {
	for want, opts := range map[string]pgmigrate.Options{
		"LockName":   {DatabaseURL: "postgres://localhost/x", Migrations: newer},
		"Migrations": {DatabaseURL: "postgres://localhost/x", LockName: lockName},
	} {
		if _, err := pgmigrate.Run(context.Background(), opts); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("without %s: %v", want, err)
		}
	}
}

// A build that embeds no migration is not an older build of the service:
// it does not start on a versioned database.
func TestRunRefusesABuildWithoutMigrationsOnAVersionedDatabase(t *testing.T) {
	db := fixture.StartDatabase(t)
	run(t, db.URL, older)
	if _, err := pgmigrate.Run(context.Background(), options(db.URL, fstest.MapFS{})); err == nil {
		t.Fatal("a build without migrations started on version 2")
	}
}

type runResult struct {
	result pgmigrate.Result
	err    error
}

func runInBackground(ctx context.Context, url string) <-chan runResult {
	done := make(chan runResult, 1)
	go func() {
		result, err := pgmigrate.Run(ctx, options(url, newer))
		done <- runResult{result, err}
	}()
	return done
}

// holdMigrationLock is another process in the middle of its migrations: it
// holds the migration lock on a connection of its own until released.
func holdMigrationLock(t *testing.T, url string) (release func()) {
	t.Helper()
	ctx := context.Background()
	conn, err := pgx.Connect(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	var locked bool
	if err := conn.QueryRow(ctx, `SELECT pg_try_advisory_lock(hashtextextended($1, 0))`, lockName).Scan(&locked); err != nil || !locked {
		t.Fatalf("take the migration lock: locked=%v err=%v", locked, err)
	}
	var once sync.Once
	release = func() { once.Do(func() { _ = conn.Close(ctx) }) }
	t.Cleanup(release)
	return release
}

// A task starting while another applies a migration (golang-migrate marks
// the version dirty until it is through) waits for it instead of taking the
// dirty mark for a failed migration and exiting, then finds nothing to do.
func TestRunWaitsForTheMigrationInProgress(t *testing.T) {
	db := fixture.StartDatabase(t)
	ctx := context.Background()
	run(t, db.URL, newer)
	release := holdMigrationLock(t, db.URL)
	if _, err := db.Pool.Exec(ctx, `UPDATE schema_migrations SET dirty = true`); err != nil {
		t.Fatal(err)
	}

	waitCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	done := runInBackground(waitCtx, db.URL)
	select {
	case got := <-done:
		t.Fatalf("Run returned (%+v, %v) while another process held the migration lock", got.result, got.err)
	case <-time.After(1500 * time.Millisecond):
	}

	// The other process's migration goes through.
	if _, err := db.Pool.Exec(ctx, `UPDATE schema_migrations SET dirty = false`); err != nil {
		t.Fatal(err)
	}
	release()
	select {
	case got := <-done:
		if got.err != nil || got.result.Version != 3 {
			t.Fatalf("Run after the other migration = (%+v, %v), want version 3", got.result, got.err)
		}
	case <-time.After(20 * time.Second):
		t.Fatal("Run did not go on once the lock was free")
	}
}

// The wait for the lock ends with the context (the stop signal) or with
// LockWait: Run returns an error instead of waiting on.
func TestRunStopsWaitingForTheLock(t *testing.T) {
	db := fixture.StartDatabase(t)
	holdMigrationLock(t, db.URL)

	ctx, cancel := context.WithTimeout(context.Background(), 700*time.Millisecond)
	defer cancel()
	started := time.Now()
	if _, err := pgmigrate.Run(ctx, options(db.URL, newer)); err == nil || !strings.Contains(err.Error(), "migration lock") {
		t.Fatalf("Run with the lock held elsewhere = %v, want a lock wait error", err)
	}
	if elapsed := time.Since(started); elapsed > 5*time.Second {
		t.Fatalf("Run waited %s past a 700ms context", elapsed)
	}

	opts := options(db.URL, newer)
	opts.LockWait = 700 * time.Millisecond
	started = time.Now()
	if _, err := pgmigrate.Run(context.Background(), opts); err == nil || !strings.Contains(err.Error(), "migration lock") {
		t.Fatalf("Run past LockWait = %v, want a lock wait error", err)
	}
	if elapsed := time.Since(started); elapsed > 5*time.Second {
		t.Fatalf("Run waited %s past a 700ms LockWait", elapsed)
	}
}

// Tasks starting together on a fresh database (a scale-up, a start-first
// deploy of two replicas) all come up on the latest version.
func TestTasksMigratingAtOnceAllStart(t *testing.T) {
	db := fixture.StartDatabase(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	var runs []<-chan runResult
	for range 3 {
		runs = append(runs, runInBackground(ctx, db.URL))
	}
	for i, done := range runs {
		if got := <-done; got.err != nil || got.result.Version != 3 {
			t.Errorf("task %d: (%+v, %v), want version 3", i, got.result, got.err)
		}
	}
}

func TestLatest(t *testing.T) {
	for _, c := range []struct {
		files fstest.MapFS
		want  uint
	}{
		{newer, 3},
		{older, 2},
		{migrationFiles("1", "3"), 3},
		{fstest.MapFS{}, 0},
	} {
		got, err := pgmigrate.Latest(c.files)
		if err != nil || got != c.want {
			t.Errorf("Latest(%v) = %d %v, want %d", c.files, got, err, c.want)
		}
	}
}
