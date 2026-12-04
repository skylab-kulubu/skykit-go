// Bu dosya skylab-kulubu/core-backend@1e82b093 ve skylab-kulubu/skynotify-backend@de5251439eeb
// internal/testpostgres/postgres.go dosyalarından uyarlanmıştır.
// Copyright (c) 2026 Enes Genç. MIT Lisansı; tam metin: THIRD_PARTY_NOTICES.md.

// Package postgres is a disposable PostgreSQL for integration tests: a
// container of the test's own (docker run, no testcontainers), or a
// database of the test's own on a server the environment names. Cleanup is
// registered with the test: the container goes with its volumes, the
// database is dropped.
//
// A service describes its fixture once (Fixture) and calls Start in its
// tests. Without Docker the test is skipped; a CI that must run the
// database tests fails on a skip.
package postgres

import (
	"context"
	"fmt"
	"net/url"
	"os"
	"os/exec"
	"regexp"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// DefaultImage is the PostgreSQL a Fixture starts unless told otherwise.
const DefaultImage = "postgres:17-alpine"

// DefaultName is a Fixture's Name when it has none.
const DefaultName = "skykit"

// Fixture is a service's PostgreSQL for its tests. The zero Fixture starts
// DefaultImage in a container named skykit-postgres-test-<n>, database
// skykittest.
type Fixture struct {
	// Name prefixes the container (<Name>-postgres-test-<n>) and names the
	// database (<Name>test; on a server, <Name>test_<pid>_<n>): lower-case
	// letters, digits and _, starting with a letter. "" is DefaultName.
	Name string
	// Image is the PostgreSQL image; "" is DefaultImage.
	Image string
	// ImageEnv names a variable that, when set, replaces Image: CI sets it
	// to the major version production runs.
	ImageEnv string
	// ServerEnv names a variable that, when set, holds the URL of a running
	// PostgreSQL server whose user may create databases
	// (postgres://postgres:postgres@127.0.0.1:5432/postgres). Start then
	// gives each test a new database of its own there instead of a
	// container of its own: a CREATE DATABASE instead of a container start.
	// A server that cannot be reached fails the test.
	ServerEnv string
	// Memory is the container's memory limit (docker run --memory, such as
	// "512m"), which bounds its in-memory data too; "" sets none.
	Memory string
}

// Database is a started PostgreSQL: a pool on it, its URL and, in a
// container, the container's name (for the tools inside it, pg_dump and
// pg_restore, through docker exec; the superuser is postgres). Container is
// "" for a database on a server.
type Database struct {
	Pool      *pgxpool.Pool
	URL       string
	Container string
}

var validName = regexp.MustCompile(`^[a-z][a-z0-9_]*$`)

func (f Fixture) name(t testing.TB) string {
	t.Helper()
	if f.Name == "" {
		return DefaultName
	}
	if !validName.MatchString(f.Name) {
		t.Fatalf("postgres fixture: name %q: lower-case letters, digits and _, starting with a letter", f.Name)
	}
	return f.Name
}

func (f Fixture) image() string {
	if f.ImageEnv != "" {
		if image := os.Getenv(f.ImageEnv); image != "" {
			return image
		}
	}
	if f.Image != "" {
		return f.Image
	}
	return DefaultImage
}

// Start is StartDatabase's pool.
func (f Fixture) Start(t testing.TB) *pgxpool.Pool {
	t.Helper()
	return f.StartDatabase(t).Pool
}

// StartDatabase starts PostgreSQL for t: on the server ServerEnv names when
// it is set, else in a container of its own (t is skipped without Docker).
func (f Fixture) StartDatabase(t testing.TB) Database {
	t.Helper()
	name := f.name(t)
	if f.ServerEnv != "" {
		if server := os.Getenv(f.ServerEnv); server != "" {
			return f.onServer(t, name, server)
		}
	}
	if _, err := exec.LookPath("docker"); err != nil {
		t.Skip("docker not available")
	}
	container := fmt.Sprintf("%s-postgres-test-%d", name, time.Now().UnixNano())
	database := name + "test"
	// The image declares a VOLUME (PostgreSQL 17: /var/lib/postgresql/data,
	// 18: /var/lib/postgresql), so a container would leave an anonymous
	// volume behind: --rm removes it only when the container exits on its
	// own, not when Cleanup forces it out. A tmpfs on each of the two paths
	// covers whichever the image declares, so no volume is made and the
	// data stays in memory, which also makes the tests faster. PGDATA is
	// spelled out because PostgreSQL 18's image keeps its data elsewhere by
	// default (/var/lib/postgresql/18/docker).
	args := []string{"run", "-d", "--rm", "--name", container,
		"--tmpfs", "/var/lib/postgresql",
		"--tmpfs", "/var/lib/postgresql/data",
		"-e", "PGDATA=/var/lib/postgresql/data",
		"-e", "POSTGRES_PASSWORD=postgres",
		"-e", "POSTGRES_DB=" + database,
		"-p", "127.0.0.1::5432",
	}
	if f.Memory != "" {
		args = append(args, "--memory", f.Memory)
	}
	args = append(args, f.image())
	out, err := exec.Command("docker", args...).CombinedOutput()
	if err != nil {
		t.Skipf("docker run postgres: %v %s", err, out)
	}
	// -v as well: a container forced out keeps its anonymous volumes
	// otherwise, and one per test run fills the disk.
	t.Cleanup(func() { _ = exec.Command("docker", "rm", "-f", "-v", container).Run() })

	portCtx, cancelPort := context.WithTimeout(context.Background(), 30*time.Second)
	hostport, err := waitForPublishedPort(portCtx, 100*time.Millisecond, func() ([]byte, error) {
		return exec.Command("docker", "port", container, "5432/tcp").CombinedOutput()
	})
	cancelPort()
	if err != nil {
		t.Fatal(err)
	}

	databaseURL := fmt.Sprintf("postgres://postgres:postgres@%s/%s?sslmode=disable", hostport, database)
	deadline := time.Now().Add(30 * time.Second)
	for {
		pool, poolErr := pgxpool.New(context.Background(), databaseURL)
		if poolErr == nil {
			poolErr = pool.Ping(context.Background())
		}
		if poolErr == nil {
			t.Cleanup(pool.Close)
			return Database{Pool: pool, URL: databaseURL, Container: container}
		}
		if pool != nil {
			pool.Close()
		}
		if time.Now().After(deadline) {
			t.Fatalf("postgres never became ready: %v", poolErr)
		}
		time.Sleep(200 * time.Millisecond)
	}
}

// databases numbers the databases this test process created, so that their
// names, with the process id, are unique on a server several test processes
// share.
var databases atomic.Int64

// onServer creates a new database on the server at serverURL and opens it;
// Cleanup closes the pool and drops the database, ending any connection the
// test left open.
func (f Fixture) onServer(t testing.TB, name, serverURL string) Database {
	t.Helper()
	ctx := context.Background()
	database := fmt.Sprintf("%stest_%d_%d", name, os.Getpid(), databases.Add(1))
	admin := func(sql string) error {
		conn, err := pgx.Connect(ctx, serverURL)
		if err != nil {
			return fmt.Errorf("connect to %s: %w", f.ServerEnv, err)
		}
		defer conn.Close(ctx)
		_, err = conn.Exec(ctx, sql)
		return err
	}
	if err := admin("CREATE DATABASE " + pgx.Identifier{database}.Sanitize()); err != nil {
		t.Fatalf("create test database: %v", err)
	}
	t.Cleanup(func() {
		if err := admin("DROP DATABASE IF EXISTS " + pgx.Identifier{database}.Sanitize() + " WITH (FORCE)"); err != nil {
			t.Errorf("drop test database: %v", err)
		}
	})

	dsn, err := url.Parse(serverURL)
	if err != nil {
		t.Fatalf("%s: %v", f.ServerEnv, err)
	}
	dsn.Path = "/" + database
	pool, err := pgxpool.New(ctx, dsn.String())
	if err == nil {
		err = pool.Ping(ctx)
	}
	if err != nil {
		t.Fatalf("open test database: %v", err)
	}
	t.Cleanup(pool.Close)
	return Database{Pool: pool, URL: dsn.String()}
}

// WaitForBlockedQuery waits until another connection is blocked on a lock
// while running SQL that contains fragment. It makes database race tests
// deterministic without sleeps tied to the machine's speed.
func WaitForBlockedQuery(t testing.TB, pool *pgxpool.Pool, fragment string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		var blocked bool
		err := pool.QueryRow(context.Background(), `
			SELECT EXISTS (
				SELECT 1
				FROM pg_stat_activity
				WHERE datname = current_database()
				  AND pid <> pg_backend_pid()
				  AND wait_event_type = 'Lock'
				  AND query LIKE '%' || $1 || '%'
			)
		`, fragment).Scan(&blocked)
		if err != nil {
			t.Fatal(err)
		}
		if blocked {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("query containing %q did not block before timeout", fragment)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// waitForPublishedPort polls lookup until Docker reports the published host
// port. Docker answers success with empty output while the mapping is still
// pending, so a single call can yield an empty host:port and a connection
// URL that silently falls back to a unix socket.
func waitForPublishedPort(ctx context.Context, retryInterval time.Duration, lookup func() ([]byte, error)) (string, error) {
	var lastErr error
	for {
		out, err := lookup()
		if err == nil {
			if hostport := parsePublishedPort(out); hostport != "" {
				return hostport, nil
			}
			lastErr = fmt.Errorf("docker port returned empty output")
		} else {
			detail := strings.TrimSpace(string(out))
			if detail == "" {
				lastErr = fmt.Errorf("docker port: %w", err)
			} else {
				lastErr = fmt.Errorf("docker port: %w: %s", err, detail)
			}
		}

		timer := time.NewTimer(retryInterval)
		select {
		case <-ctx.Done():
			timer.Stop()
			return "", fmt.Errorf("docker port was not published before timeout: %v: %w", lastErr, ctx.Err())
		case <-timer.C:
		}
	}
}

func parsePublishedPort(out []byte) string {
	for _, line := range strings.Split(string(out), "\n") {
		hostport := strings.TrimSpace(line)
		if hostport == "" {
			continue
		}
		if i := strings.LastIndex(hostport, "://"); i >= 0 {
			hostport = hostport[i+3:]
		}
		if hostport != "" {
			return hostport
		}
	}
	return ""
}
