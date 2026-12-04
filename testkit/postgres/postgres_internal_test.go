// Bu dosya skylab-kulubu/skynotify-backend@de5251439eeb internal/testpostgres/postgres_test.go
// dosyasından uyarlanmıştır.
// Copyright (c) 2026 Enes Genç. MIT Lisansı; tam metin: THIRD_PARTY_NOTICES.md.

package postgres

import (
	"context"
	"testing"
	"time"
)

func TestImageIsTheEnvironmentsThenTheFixturesThenTheDefault(t *testing.T) {
	f := Fixture{ImageEnv: "SKYKIT_TEST_POSTGRES_IMAGE_X"}
	t.Setenv(f.ImageEnv, "")
	if got := f.image(); got != DefaultImage {
		t.Fatalf("image %q, want the default %q", got, DefaultImage)
	}
	f.Image = "postgres:16-alpine"
	if got := f.image(); got != "postgres:16-alpine" {
		t.Fatalf("image %q, want the fixture's", got)
	}
	t.Setenv(f.ImageEnv, "postgres:18-alpine")
	if got := f.image(); got != "postgres:18-alpine" {
		t.Fatalf("image %q, want the one the environment names", got)
	}
}

func TestNameDefaultsAndIsChecked(t *testing.T) {
	t.Parallel()
	if got := (Fixture{}).name(t); got != DefaultName {
		t.Fatalf("name %q", got)
	}
	if got := (Fixture{Name: "core"}).name(t); got != "core" {
		t.Fatalf("name %q", got)
	}
	for _, bad := range []string{"Core", "1core", "core-backend", "core;drop", "çekirdek"} {
		failed := false
		ft := &fatalRecorder{TB: t, failed: &failed}
		func() {
			defer func() { _ = recover() }()
			(Fixture{Name: bad}).name(ft)
		}()
		if !failed {
			t.Errorf("name %q was taken", bad)
		}
	}
}

// fatalRecorder records Fatalf and stops the call, as Fatalf does.
type fatalRecorder struct {
	testing.TB
	failed *bool
}

func (f *fatalRecorder) Helper() {}

func (f *fatalRecorder) Fatalf(string, ...any) {
	*f.failed = true
	panic("fatal")
}

func TestWaitForPublishedPortRetriesSuccessfulEmptyOutput(t *testing.T) {
	t.Parallel()
	calls := 0
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	hostport, err := waitForPublishedPort(ctx, 0, func() ([]byte, error) {
		calls++
		if calls < 3 {
			return []byte("\n"), nil
		}
		return []byte("127.0.0.1:49152\n"), nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if hostport != "127.0.0.1:49152" || calls != 3 {
		t.Fatalf("hostport=%q calls=%d", hostport, calls)
	}
}

func TestWaitForPublishedPortGivesUp(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	_, err := waitForPublishedPort(ctx, time.Millisecond, func() ([]byte, error) { return nil, nil })
	if err == nil {
		t.Fatal("no error for a port never published")
	}
}

func TestParsePublishedPort(t *testing.T) {
	t.Parallel()
	for in, want := range map[string]string{
		"127.0.0.1:49152\n":             "127.0.0.1:49152",
		"\n  0.0.0.0:5432\n[::]:5432\n": "0.0.0.0:5432",
		"tcp://127.0.0.1:49153\n":       "127.0.0.1:49153",
		"":                              "",
		"\n\n":                          "",
	} {
		if got := parsePublishedPort([]byte(in)); got != want {
			t.Errorf("%q: %q, want %q", in, got, want)
		}
	}
}
