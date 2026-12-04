// Bu dosya skylab-kulubu/skynotify-backend@de5251439eeb internal/testpostgres/volume_test.go
// dosyasından uyarlanmıştır.
// Copyright (c) 2026 Enes Genç. MIT Lisansı; tam metin: THIRD_PARTY_NOTICES.md.

package postgres_test

import (
	"context"
	"net/url"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/skylab-kulubu/skykit-go/testkit/postgres"
)

const imageEnv = "SKYKIT_TEST_POSTGRES_IMAGE"

// The image declares a VOLUME, so each container would get an anonymous
// volume; the fixture keeps the data on a tmpfs and removes the container
// with -v, so none is left behind. The container also gets the memory limit
// the fixture names.
func TestStartDatabaseLeavesNoVolumeBehind(t *testing.T) {
	fixture := postgres.Fixture{Name: "skykit", ImageEnv: imageEnv, Memory: "256m"}
	var container string
	var volumes []string

	// The fixture's cleanup runs when its own test ends, so the checks have
	// to live outside it.
	t.Run("fixture", func(t *testing.T) {
		database := fixture.StartDatabase(t)
		container = database.Container
		if !strings.HasPrefix(container, "skykit-postgres-test-") {
			t.Fatalf("container %q", container)
		}
		if !strings.Contains(database.URL, "/skykittest?") {
			t.Fatalf("url %q", database.URL)
		}
		var name string
		if err := database.Pool.QueryRow(context.Background(), `SELECT current_database()`).Scan(&name); err != nil {
			t.Fatal(err)
		}
		if name != "skykittest" {
			t.Fatalf("database %q", name)
		}
		out, err := exec.Command("docker", "inspect", container, "--format",
			`{{.HostConfig.Memory}} {{range .Mounts}}{{if eq .Type "volume"}}{{.Name}} {{end}}{{end}}`).Output()
		if err != nil {
			t.Fatalf("inspect %s: %v", container, err)
		}
		fields := strings.Fields(string(out))
		if len(fields) == 0 || fields[0] != "268435456" {
			t.Fatalf("memory limit %q, want 256 MiB", out)
		}
		volumes = fields[1:]
	})

	if err := exec.Command("docker", "inspect", container).Run(); err == nil {
		_ = exec.Command("docker", "rm", "-f", "-v", container).Run()
		t.Errorf("container %s survived the fixture's cleanup", container)
	}
	for _, volume := range volumes {
		if err := exec.Command("docker", "volume", "inspect", volume).Run(); err == nil {
			_ = exec.Command("docker", "volume", "rm", volume).Run()
			t.Errorf("volume %s survived the fixture's cleanup", volume)
		}
	}
}

// The fixture keeps PostgreSQL's data on its tmpfs whatever the major
// version, so PostgreSQL 18, whose image defaults to another directory,
// starts and works when the environment asks for it.
func TestStartRunsTheImageTheEnvironmentNames(t *testing.T) {
	t.Setenv(imageEnv, "postgres:18-alpine")
	pool := postgres.Fixture{Name: "skykit", ImageEnv: imageEnv}.Start(t)
	var version int
	if err := pool.QueryRow(context.Background(), `SELECT current_setting('server_version_num')::int`).Scan(&version); err != nil {
		t.Fatal(err)
	}
	if version < 180000 || version >= 190000 {
		t.Fatalf("server_version_num %d, want PostgreSQL 18", version)
	}
}

// On a server the environment names, each Start is a database of its own,
// and the test's Cleanup drops it, a connection the test left open
// included.
func TestStartGivesEachTestADatabaseOfItsOwnOnTheNamedServer(t *testing.T) {
	const serverEnv = "SKYKIT_TEST_POSTGRES_URL_X"
	t.Setenv(serverEnv, "")
	server := postgres.Fixture{Name: "skykit", ImageEnv: imageEnv}.Start(t)
	dsn, err := url.Parse(server.Config().ConnString())
	if err != nil {
		t.Fatal(err)
	}
	dsn.Path = "/postgres"
	t.Setenv(serverEnv, dsn.String())
	fixture := postgres.Fixture{Name: "svc", ServerEnv: serverEnv}

	ctx := context.Background()
	var names []string
	t.Run("two tests", func(t *testing.T) {
		for range 2 {
			database := fixture.StartDatabase(t)
			var name string
			if err := database.Pool.QueryRow(ctx, `SELECT current_database()`).Scan(&name); err != nil {
				t.Fatal(err)
			}
			if !strings.HasPrefix(name, "svctest_") || !strings.Contains(database.URL, "/"+name) || database.Container != "" {
				t.Fatalf("database %q, %+v", name, database)
			}
			names = append(names, name)
		}
		if names[0] == names[1] {
			t.Fatalf("both tests got the database %q", names[0])
		}
		// A connection the test leaves open does not keep its database.
		if _, err := pgx.Connect(ctx, fixture.Start(t).Config().ConnString()); err != nil {
			t.Fatal(err)
		}
	})

	var left int
	if err := server.QueryRow(ctx, `SELECT count(*) FROM pg_database WHERE datname LIKE 'svctest\_%'`).Scan(&left); err != nil {
		t.Fatal(err)
	}
	if left != 0 {
		t.Fatalf("%d test databases left after the tests' cleanup", left)
	}
}

// WaitForBlockedQuery returns once another connection waits on a lock with
// the statement named.
func TestWaitForBlockedQuery(t *testing.T) {
	pool := postgres.Fixture{Name: "skykit", ImageEnv: imageEnv}.Start(t)
	ctx := context.Background()
	if _, err := pool.Exec(ctx, `CREATE TABLE locked (id int PRIMARY KEY); INSERT INTO locked VALUES (1)`); err != nil {
		t.Fatal(err)
	}
	holder, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = holder.Rollback(ctx) }()
	if _, err := holder.Exec(ctx, `SELECT id FROM locked WHERE id = 1 FOR UPDATE`); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		_, err := pool.Exec(ctx, `UPDATE locked SET id = 1 WHERE id = 1 /* waiter */`)
		done <- err
	}()
	postgres.WaitForBlockedQuery(t, pool, "/* waiter */")
	if err := holder.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the waiter never finished")
	}
}
