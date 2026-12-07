package zerologobs

import (
	"bytes"
	"context"
	"encoding/json"
	"regexp"
	"strings"
	"sync"
	"testing"

	"github.com/rs/zerolog"
	"github.com/skylab-kulubu/skykit-go/obs"
)

func decode(t *testing.T, buf *bytes.Buffer) []map[string]any {
	t.Helper()
	var out []map[string]any
	for line := range strings.SplitSeq(strings.TrimSpace(buf.String()), "\n") {
		var m map[string]any
		if err := json.Unmarshal([]byte(line), &m); err != nil {
			t.Fatalf("not a JSON line: %q", line)
		}
		out = append(out, m)
	}
	return out
}

var timeLayout = regexp.MustCompile(`^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z$`)

// The lines have the contract's members: time in UTC with milliseconds,
// the level lower case among debug, info, warn and error, msg, service.
func TestNewFields(t *testing.T) {
	t.Setenv("OTEL_SERVICE_NAME", "")
	var buf bytes.Buffer
	logger := New(&buf, "skymail-backend").Level(zerolog.TraceLevel)
	logger.Trace().Msg("t")
	logger.Debug().Msg("d")
	logger.Info().Int("port", 8080).Msg("started")
	logger.Warn().Msg("w")
	logger.Error().Str("error", "boom").Msg("e")
	logger.WithLevel(zerolog.FatalLevel).Msg("f")
	logger.WithLevel(zerolog.PanicLevel).Msg("p")

	got := decode(t, &buf)
	levels := []string{"debug", "debug", "info", "warn", "error", "error", "error"}
	if len(got) != len(levels) {
		t.Fatalf("%d lines: %s", len(got), buf.String())
	}
	for i, line := range got {
		if line["level"] != levels[i] || line["service"] != "skymail-backend" {
			t.Errorf("line %d = %v, want level %s", i, line, levels[i])
		}
		if time, _ := line["time"].(string); !timeLayout.MatchString(time) {
			t.Errorf("line %d time = %v", i, line["time"])
		}
		if _, ok := line["message"]; ok {
			t.Errorf("line %d has message, not msg: %v", i, line)
		}
	}
	if got[2]["msg"] != "started" || got[2]["port"] != float64(8080) {
		t.Fatalf("line = %v", got[2])
	}
}

func TestNewServiceFromTheEnvironment(t *testing.T) {
	t.Setenv("OTEL_SERVICE_NAME", "from-env")
	var buf bytes.Buffer
	logger := New(&buf, "given")
	logger.Info().Msg("m")
	if got := decode(t, &buf); got[0]["service"] != "from-env" {
		t.Fatalf("line = %v", got[0])
	}
}

// The hook adds the ids of the event's context, or of the logger's; none
// without them.
func TestHookContextIDs(t *testing.T) {
	var buf bytes.Buffer
	logger := New(&buf, "s")
	ctx := obs.WithRequestID(obs.ContextWithTraceParent(context.Background(), "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"), "req-1")
	logger.Info().Ctx(ctx).Msg("event")
	withCtx := logger.With().Ctx(ctx).Logger()
	withCtx.Info().Msg("logger")
	logger.Info().Msg("none")
	logger.Info().Ctx(obs.WithRequestID(context.Background(), "only")).Msg("request only")

	got := decode(t, &buf)
	for _, line := range got[:2] {
		if line[obs.RequestIDKey] != "req-1" || line[obs.TraceIDKey] != "4bf92f3577b34da6a3ce929d0e0e4736" || line[obs.SpanIDKey] != "00f067aa0ba902b7" {
			t.Errorf("line = %v", line)
		}
	}
	if _, ok := got[2][obs.TraceIDKey]; ok || got[2][obs.RequestIDKey] != nil {
		t.Errorf("line without a context = %v", got[2])
	}
	if got[3][obs.RequestIDKey] != "only" || got[3][obs.TraceIDKey] != nil {
		t.Errorf("line = %v", got[3])
	}
	if strings.Count(strings.Split(buf.String(), "\n")[0], `"request_id"`) != 1 {
		t.Fatalf("request_id twice: %s", buf.String())
	}
}

// A line without a level (Log) is info; Configure is safe to call again,
// from goroutines too, and changes nothing the second time.
func TestLogWithoutALevelAndConfigureOnce(t *testing.T) {
	var buf bytes.Buffer
	logger := New(&buf, "s")
	logger.Log().Msg("plain")
	if got := decode(t, &buf); got[0]["level"] != "info" || strings.Count(buf.String(), `"level"`) != 1 {
		t.Fatalf("line = %s", buf.String())
	}

	previous := zerolog.MessageFieldName
	zerolog.MessageFieldName = "message"
	defer func() { zerolog.MessageFieldName = previous }()
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(Configure)
	}
	wg.Wait()
	if zerolog.MessageFieldName != "message" {
		t.Fatal("Configure set the globals again")
	}
}
