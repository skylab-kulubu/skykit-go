package obs

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"regexp"
	"strings"
	"testing"
	"time"
)

// lines decodes the JSON lines in buf.
func lines(t *testing.T, buf *bytes.Buffer) []map[string]any {
	t.Helper()
	var out []map[string]any
	for line := range strings.SplitSeq(strings.TrimSpace(buf.String()), "\n") {
		if line == "" {
			continue
		}
		var m map[string]any
		if err := json.Unmarshal([]byte(line), &m); err != nil {
			t.Fatalf("not a JSON line: %q", line)
		}
		out = append(out, m)
	}
	return out
}

var timeLayout = regexp.MustCompile(`^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z$`)

func TestLogHandlerFields(t *testing.T) {
	t.Setenv("OTEL_SERVICE_NAME", "")
	var buf bytes.Buffer
	logger := slog.New(NewLogHandler(&buf, LogOptions{Service: "core-backend", Level: slog.LevelDebug}))
	logger.Debug("d")
	logger.Info("started", "port", 8080)
	logger.Warn("w")
	logger.Error("e", "error", "boom")

	got := lines(t, &buf)
	if len(got) != 4 {
		t.Fatalf("%d lines", len(got))
	}
	for i, level := range []string{"debug", "info", "warn", "error"} {
		line := got[i]
		if line["level"] != level || line["service"] != "core-backend" {
			t.Errorf("line %d = %v", i, line)
		}
		if ts, _ := line["time"].(string); !timeLayout.MatchString(ts) {
			t.Errorf("time %q is not UTC with milliseconds", ts)
		}
		for _, key := range []string{RequestIDKey, TraceIDKey, SpanIDKey} {
			if _, ok := line[key]; ok {
				t.Errorf("line %d without a request context has %s", i, key)
			}
		}
	}
	if got[1]["msg"] != "started" || got[1]["port"] != float64(8080) {
		t.Fatalf("line = %v", got[1])
	}
	// The members are in the contract's order.
	if first := strings.SplitN(buf.String(), "\n", 2)[0]; !regexp.MustCompile(`^\{"time":"[^"]+","level":"debug","msg":"d","service":"core-backend"\}$`).MatchString(first) {
		t.Fatalf("first line = %s", first)
	}
}

// A time in another zone is written in UTC, to the millisecond.
func TestLogHandlerTimeIsUTC(t *testing.T) {
	var buf bytes.Buffer
	handler := NewLogHandler(&buf, LogOptions{Service: "s"})
	at := time.Date(2026, 12, 7, 13, 4, 5, 678_900_000, time.FixedZone("TRT", 3*3600))
	if err := handler.Handle(context.Background(), slog.NewRecord(at, slog.LevelInfo, "m", 0)); err != nil {
		t.Fatal(err)
	}
	if line := lines(t, &buf)[0]; line["time"] != "2026-12-07T10:04:05.678Z" {
		t.Fatalf("time = %v", line["time"])
	}
}

// OTEL_SERVICE_NAME names the service over LogOptions.Service.
func TestLogHandlerServiceFromTheEnvironment(t *testing.T) {
	t.Setenv("OTEL_SERVICE_NAME", "skymail-backend")
	var buf bytes.Buffer
	slog.New(NewLogHandler(&buf, LogOptions{Service: "fallback"})).Info("m")
	if line := lines(t, &buf)[0]; line["service"] != "skymail-backend" {
		t.Fatalf("service = %v", line["service"])
	}
}

// The context's ids go on the line; a member the record has already is not
// written twice.
func TestLogHandlerContextIDs(t *testing.T) {
	var buf bytes.Buffer
	logger := slog.New(NewLogHandler(&buf, LogOptions{Service: "s"}))
	ctx := WithRequestID(ContextWithTraceParent(context.Background(), "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"), "req-1")
	logger.InfoContext(ctx, "m", "user", "u")
	logger.InfoContext(ctx, "own", RequestIDKey, "explicit")
	logger.With("component", "worker").InfoContext(ctx, "with")

	got := lines(t, &buf)
	want := map[string]any{RequestIDKey: "req-1", TraceIDKey: "4bf92f3577b34da6a3ce929d0e0e4736", SpanIDKey: "00f067aa0ba902b7"}
	for key, value := range want {
		if got[0][key] != value || got[2][key] != value {
			t.Errorf("%s = %v / %v, want %v", key, got[0][key], got[2][key], value)
		}
	}
	if got[1][RequestIDKey] != "explicit" || strings.Count(strings.Split(buf.String(), "\n")[1], RequestIDKey) != 1 {
		t.Fatalf("explicit request id line: %s", strings.Split(buf.String(), "\n")[1])
	}
	if got[2]["component"] != "worker" {
		t.Fatalf("WithAttrs lost: %v", got[2])
	}
}

// ContextHandler wraps another handler once.
func TestContextHandlerWrapsOnce(t *testing.T) {
	inner := slog.NewTextHandler(&bytes.Buffer{}, nil)
	h := ContextHandler(inner)
	if ContextHandler(h) != h {
		t.Fatal("wrapped twice")
	}
}
