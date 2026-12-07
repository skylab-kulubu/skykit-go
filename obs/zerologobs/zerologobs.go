// Package zerologobs writes a zerolog service's log lines to the contract of
// the internal observability design of 2026-12-07, §2.1, as obs's slog
// handler does for a slog service:
//
//	{"time":"2026-12-07T10:00:00.123Z","level":"info","service":"skymail-backend","request_id":"...","trace_id":"...","span_id":"...","msg":"..."}
//
// time in UTC with milliseconds, level lower case (debug, info, warn,
// error), msg, service (OTEL_SERVICE_NAME, else the name given), and the
// request's and the trace's ids from the event's context (obs.IDsFrom).
//
// It is a module of its own, so the services that log with slog do not
// get zerolog:
//
//	go get github.com/skylab-kulubu/skykit-go/obs/zerologobs@v0.5.0
//
// At start:
//
//	log.Logger = zerologobs.New(os.Stdout, "skymail-backend")
//
// and in a handler, with the request's context (c.Context() under obs's
// middleware):
//
//	log.Info().Ctx(c.Context()).Msg("address assigned")
package zerologobs

import (
	"io"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/rs/zerolog"
	"github.com/skylab-kulubu/skykit-go/obs"
)

// timeFormat is RFC 3339 with milliseconds; TimestampFunc gives UTC.
const timeFormat = "2006-01-02T15:04:05.000Z07:00"

// configured makes Configure set the globals once.
var configured sync.Once

// Configure sets zerolog's package-wide settings to the contract: the
// message as msg, time as time in RFC 3339 UTC with milliseconds (every
// time field takes the format), level as level, trace as debug and fatal
// and panic as error (the contract has four levels). They are zerolog's
// globals, which zerolog reads without a lock: every zerolog logger of the
// process writes so after it. It sets them once, however often it is
// called (New calls it), so call it, or New, at start in main, before any
// goroutine logs.
func Configure() {
	configured.Do(func() {
		zerolog.MessageFieldName = "msg"
		zerolog.TimestampFieldName = "time"
		zerolog.LevelFieldName = "level"
		zerolog.TimeFieldFormat = timeFormat
		zerolog.TimestampFunc = func() time.Time { return time.Now().UTC() }
		zerolog.LevelFieldMarshalFunc = levelName
	})
}

// levelName is a zerolog level as the contract names it, whatever zerolog's
// Level*Value say.
func levelName(level zerolog.Level) string {
	switch {
	case level == zerolog.NoLevel:
		return ""
	case level <= zerolog.DebugLevel:
		return "debug"
	case level == zerolog.InfoLevel:
		return "info"
	case level == zerolog.WarnLevel:
		return "warn"
	}
	return "error"
}

// New is a service's logger: Configure, then JSON lines to w (os.Stdout:
// the contract's §2.1, no files) with time, service and Hook. service is
// the name when OTEL_SERVICE_NAME is not set.
func New(w io.Writer, service string) zerolog.Logger {
	Configure()
	if name := strings.TrimSpace(os.Getenv("OTEL_SERVICE_NAME")); name != "" {
		service = name
	}
	logger := zerolog.New(w).With().Timestamp()
	if service != "" {
		logger = logger.Str(obs.ServiceKey, service)
	}
	return logger.Logger().Hook(Hook{})
}

// Hook adds request_id, trace_id and span_id from the event's context
// (Event.Ctx, or the logger's With().Ctx) when it has them: obs.IDsFrom, so
// a fiber.Ctx passed as the context works too. An event that writes one of
// them itself would have it twice; leave them to the hook.
//
// A line without a level (logger.Log(), zerolog's NoLevel, which writes no
// level member) gets level info: the contract has every line carry one.
type Hook struct{}

// Run adds the ids, and level info to a line without a level.
func (Hook) Run(e *zerolog.Event, level zerolog.Level, _ string) {
	if level == zerolog.NoLevel {
		e.Str(zerolog.LevelFieldName, "info")
	}
	ids := obs.IDsFrom(e.GetCtx())
	if ids.RequestID != "" {
		e.Str(obs.RequestIDKey, ids.RequestID)
	}
	if ids.TraceID != "" {
		e.Str(obs.TraceIDKey, ids.TraceID)
	}
	if ids.SpanID != "" {
		e.Str(obs.SpanIDKey, ids.SpanID)
	}
}
