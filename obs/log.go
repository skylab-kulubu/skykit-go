package obs

import (
	"context"
	"io"
	"log/slog"
	"strings"
	"time"
)

// The members a log line carries to tie it to its request and its trace
// (the contract's §2.1, OpenTelemetry's log data model names).
const (
	RequestIDKey = "request_id"
	TraceIDKey   = "trace_id"
	SpanIDKey    = "span_id"
	// ServiceKey names the service (OTEL_SERVICE_NAME).
	ServiceKey = "service"
)

// timeFormat is RFC 3339 in UTC with milliseconds.
const timeFormat = "2006-01-02T15:04:05.000Z07:00"

// LogOptions are NewLogHandler's settings.
type LogOptions struct {
	// Service is the service member when OTEL_SERVICE_NAME is not set.
	Service string
	// Level is the lowest level written; nil is info.
	Level slog.Leveler
	// AddSource adds the caller's file and line (source).
	AddSource bool
}

// NewLogHandler writes JSON log lines to w (os.Stdout: the contract's §2.1,
// no files), one object per line:
//
//	{"time":"2026-12-07T10:00:00.123Z","level":"info","msg":"...","service":"core-backend",...,"request_id":"...","trace_id":"...","span_id":"..."}
//
// time is UTC with milliseconds, level lower case (debug, info, warn,
// error), service is OTEL_SERVICE_NAME or opts.Service; request_id,
// trace_id and span_id come from the record's context (InfoContext and the
// like) when it has them (ContextHandler). The service's own members follow
// as slog writes them.
func NewLogHandler(w io.Writer, opts LogOptions) slog.Handler {
	json := slog.NewJSONHandler(w, &slog.HandlerOptions{
		AddSource:   opts.AddSource,
		Level:       opts.Level,
		ReplaceAttr: replaceAttr,
	})
	service := Config{ServiceName: opts.Service}.serviceName()
	var handler slog.Handler = json
	if service != "" {
		handler = json.WithAttrs([]slog.Attr{slog.String(ServiceKey, service)})
	}
	return ContextHandler(handler)
}

// replaceAttr writes the time in UTC with milliseconds and the level in
// lower case.
func replaceAttr(groups []string, a slog.Attr) slog.Attr {
	if len(groups) > 0 {
		return a
	}
	switch a.Key {
	case slog.TimeKey:
		if t, ok := a.Value.Any().(time.Time); ok {
			a.Value = slog.StringValue(t.UTC().Format(timeFormat))
		}
	case slog.LevelKey:
		if level, ok := a.Value.Any().(slog.Level); ok {
			a.Value = slog.StringValue(strings.ToLower(level.String()))
		}
	}
	return a
}

// ContextHandler adds request_id, trace_id and span_id from each record's
// context (IDsFrom) to what next writes, unless the record already has a
// member of that name (the access line writes its own). They go where the
// record's own members go: inside a group the logger was given with
// WithGroup.
func ContextHandler(next slog.Handler) slog.Handler {
	if h, ok := next.(contextHandler); ok {
		return h
	}
	return contextHandler{next}
}

type contextHandler struct{ next slog.Handler }

func (h contextHandler) Enabled(ctx context.Context, level slog.Level) bool {
	return h.next.Enabled(ctx, level)
}

func (h contextHandler) Handle(ctx context.Context, r slog.Record) error {
	ids := IDsFrom(ctx)
	if ids == (IDs{}) {
		return h.next.Handle(ctx, r)
	}
	var have [3]bool
	r.Attrs(func(a slog.Attr) bool {
		switch a.Key {
		case RequestIDKey:
			have[0] = true
		case TraceIDKey:
			have[1] = true
		case SpanIDKey:
			have[2] = true
		}
		return true
	})
	var add []slog.Attr
	for i, member := range []struct{ key, value string }{{RequestIDKey, ids.RequestID}, {TraceIDKey, ids.TraceID}, {SpanIDKey, ids.SpanID}} {
		if member.value != "" && !have[i] {
			add = append(add, slog.String(member.key, member.value))
		}
	}
	if len(add) > 0 {
		r = r.Clone()
		r.AddAttrs(add...)
	}
	return h.next.Handle(ctx, r)
}

func (h contextHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	return contextHandler{h.next.WithAttrs(attrs)}
}

func (h contextHandler) WithGroup(name string) slog.Handler {
	return contextHandler{h.next.WithGroup(name)}
}
