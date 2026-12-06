package obs

import (
	"context"
	"strings"
	"testing"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/trace"
)

func TestValidRequestID(t *testing.T) {
	for id, want := range map[string]bool{
		"abc":                                  true,
		"A.b_c-9":                              true,
		"4bf92f35-77b3-4da6-a3ce-929d0e0e4736": true,
		strings.Repeat("a", 128):               true,
		"":                                     false,
		strings.Repeat("a", 129):               false,
		"a b":                                  false,
		"a\nb":                                 false,
		`a"b`:                                  false,
		"<script>":                             false,
		"çağrı":                                false,
		"a/b":                                  false,
		"a=b":                                  false,
	} {
		if got := ValidRequestID(id); got != want {
			t.Errorf("ValidRequestID(%q) = %v, want %v", id, got, want)
		}
	}
	if id := NewRequestID(); !ValidRequestID(id) || len(id) != 36 {
		t.Fatalf("NewRequestID() = %q", id)
	}
	if a, b := NewRequestID(), NewRequestID(); a == b {
		t.Fatal("two request ids are the same")
	}
}

func TestWithRequestID(t *testing.T) {
	ctx := WithRequestID(context.Background(), "req-1")
	if RequestID(ctx) != "req-1" {
		t.Fatalf("RequestID = %q", RequestID(ctx))
	}
	if got := RequestID(WithRequestID(context.Background(), "bad id")); got != "" {
		t.Fatalf("an invalid id was kept: %q", got)
	}
	if RequestID(context.Background()) != "" || (IDsFrom(context.Background()) != IDs{}) {
		t.Fatal("an empty context has ids")
	}
}

// TraceParent writes ctx's span as W3C traceparent and
// ContextWithTraceParent reads it back as the remote parent.
func TestTraceParent(t *testing.T) {
	const traceparent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	ctx := ContextWithTraceParent(context.Background(), traceparent)
	sc := trace.SpanContextFromContext(ctx)
	if !sc.IsRemote() || sc.TraceID().String() != "4bf92f3577b34da6a3ce929d0e0e4736" || sc.SpanID().String() != "00f067aa0ba902b7" || !sc.IsSampled() {
		t.Fatalf("span context = %+v", sc)
	}
	if got := TraceParent(ctx); got != traceparent {
		t.Fatalf("TraceParent = %q", got)
	}
	ids := IDsFrom(WithRequestID(ctx, "r"))
	if ids != (IDs{RequestID: "r", TraceID: "4bf92f3577b34da6a3ce929d0e0e4736", SpanID: "00f067aa0ba902b7"}) {
		t.Fatalf("IDsFrom = %+v", ids)
	}

	// A child span: the same trace, its own span id, and its traceparent.
	recordSpans(t)
	child, span := otel.Tracer("test").Start(ctx, "child")
	defer span.End()
	got := TraceParent(child)
	if !strings.HasPrefix(got, "00-4bf92f3577b34da6a3ce929d0e0e4736-") || strings.Contains(got, "00f067aa0ba902b7") || !strings.HasSuffix(got, "-01") {
		t.Fatalf("child traceparent = %q", got)
	}

	for _, bad := range []string{"", "garbage", "00-00000000000000000000000000000000-00f067aa0ba902b7-01",
		"00-4bf92f3577b34da6a3ce929d0e0e4736-0000000000000000-01", "ff-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
		"00-4BF92F3577B34DA6A3CE929D0E0E4736-00f067aa0ba902b7-01"} {
		if sc := trace.SpanContextFromContext(ContextWithTraceParent(context.Background(), bad)); sc.IsValid() {
			t.Errorf("traceparent %q was accepted", bad)
		}
	}
	if TraceParent(context.Background()) != "" {
		t.Fatal("a context without a span has a traceparent")
	}
}
