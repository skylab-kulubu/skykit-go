package events

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"strings"

	"go.opentelemetry.io/otel/trace"
)

// lineLogger writes the consumer's and the cleanup's log lines: to a
// *slog.Logger when the service gave one, else to a Printf-like func as one
// JSON object of text, else nowhere.
type lineLogger struct {
	logger *slog.Logger
	logf   func(format string, args ...any)
}

// line writes one line about name (events_handled): with a logger, a record
// at level whose message is name, with attrs and the trace_id and span_id of
// ctx's span; with logf, {"event":name,"level":"warn",...attrs,"trace_id":...,
// "span_id":...} (level only above info). The span id is written only for a
// span of this process (a remote parent names the publisher's span).
func (l lineLogger) line(ctx context.Context, level slog.Level, name string, attrs ...slog.Attr) {
	if l.logger == nil && l.logf == nil {
		return
	}
	if sc := trace.SpanContextFromContext(ctx); sc.IsValid() {
		attrs = append(attrs, slog.String("trace_id", sc.TraceID().String()))
		if !sc.IsRemote() {
			attrs = append(attrs, slog.String("span_id", sc.SpanID().String()))
		}
	}
	if l.logger != nil {
		l.logger.LogAttrs(ctx, level, name, attrs...)
		return
	}
	var b bytes.Buffer
	b.WriteString(`{"event":`)
	writeJSON(&b, name)
	if level > slog.LevelInfo {
		b.WriteString(`,"level":`)
		writeJSON(&b, strings.ToLower(level.String()))
	}
	for _, a := range attrs {
		b.WriteByte(',')
		writeJSON(&b, a.Key)
		b.WriteByte(':')
		writeJSON(&b, a.Value.Resolve().Any())
	}
	b.WriteByte('}')
	// The line is the format, with no verbs: a func that keeps only its
	// format (a test's) still has the whole line.
	l.logf(strings.ReplaceAll(b.String(), "%", "%%"))
}

// writeJSON writes v as JSON without HTML escaping (a log line is not HTML).
func writeJSON(b *bytes.Buffer, v any) {
	enc := json.NewEncoder(b)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		b.WriteString(`null`)
		return
	}
	b.Truncate(b.Len() - 1) // Encode's newline
}
