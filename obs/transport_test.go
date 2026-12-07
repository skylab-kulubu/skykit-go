package obs

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/trace"
)

// The transport makes a client span, a child of the context's span, sends
// its traceparent and the context's request id, and leaves the request as
// it was.
func TestTransport(t *testing.T) {
	recorder := recordSpans(t)
	var got http.Header
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = r.Header.Clone()
		_, _ = io.WriteString(w, "ok")
	}))
	defer server.Close()
	client := &http.Client{Transport: Transport(nil)}

	ctx := WithRequestID(context.Background(), "req-7")
	ctx, parent := otel.Tracer("test").Start(ctx, "handler")
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, server.URL+"/users/someone@example.com?token=secret", nil)
	req.Header.Set("traceparent", "00-11111111111111111111111111111111-2222222222222222-01")
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	if len(recorder.Ended()) != 0 {
		t.Fatal("the span ended before the body was read")
	}
	_, _ = io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	parent.End()

	if req.Header.Get("traceparent") != "00-11111111111111111111111111111111-2222222222222222-01" || req.Header.Get(RequestIDHeader) != "" {
		t.Fatalf("the caller's request was changed: %v", req.Header)
	}
	spans := recorder.Ended()
	if len(spans) != 2 {
		t.Fatalf("%d spans", len(spans))
	}
	client0 := spans[0]
	if client0.Name() != "GET" || client0.SpanKind() != trace.SpanKindClient || client0.Parent().SpanID() != parent.SpanContext().SpanID() {
		t.Fatalf("client span %q kind %v parent %v", client0.Name(), client0.SpanKind(), client0.Parent())
	}
	want := "00-" + parent.SpanContext().TraceID().String() + "-" + client0.SpanContext().SpanID().String() + "-01"
	if got.Get("traceparent") != want {
		t.Fatalf("traceparent sent %q, want %q", got.Get("traceparent"), want)
	}
	if got.Get(RequestIDHeader) != "req-7" {
		t.Fatalf("X-Request-Id sent %q", got.Get(RequestIDHeader))
	}
	attrs := map[string]string{}
	for _, kv := range client0.Attributes() {
		attrs[string(kv.Key)] = kv.Value.String()
		if strings.Contains(kv.Value.String(), "secret") || strings.Contains(kv.Value.String(), "example.com") {
			t.Fatalf("attribute %s carries the path or query", kv.Key)
		}
	}
	if attrs["http.request.method"] != "GET" || attrs["server.address"] != "127.0.0.1" || attrs["http.response.status_code"] != "200" || attrs["server.port"] == "" {
		t.Fatalf("attributes %v", attrs)
	}
}

// A request that has its own X-Request-Id keeps it; a request without a
// span in its context starts a root span.
func TestTransportKeepsTheRequestsID(t *testing.T) {
	recorder := recordSpans(t)
	var got http.Header
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = r.Header.Clone()
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer server.Close()
	req, _ := http.NewRequestWithContext(WithRequestID(context.Background(), "from-context"), http.MethodPost, server.URL, nil)
	req.Header.Set(RequestIDHeader, "own")
	resp, err := (&http.Client{Transport: Transport(http.DefaultTransport)}).Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if got.Get(RequestIDHeader) != "own" || got.Get("traceparent") == "" {
		t.Fatalf("headers sent %v", got)
	}
	span := recorder.Ended()[0]
	if span.Parent().IsValid() || span.Status().Code.String() != "Error" {
		t.Fatalf("parent %v status %v", span.Parent(), span.Status())
	}
}

// A failed request ends its span with the error's kind, never its text.
func TestTransportError(t *testing.T) {
	recorder := recordSpans(t)
	failing := roundTripper(func(*http.Request) (*http.Response, error) {
		return nil, errors.New("dial http://host/?token=secret: refused")
	})
	req, _ := http.NewRequest(http.MethodGet, "http://host/?token=secret", nil)
	if _, err := Transport(failing).RoundTrip(req); err == nil {
		t.Fatal("no error")
	}
	span := recorder.Ended()[0]
	for _, kv := range span.Attributes() {
		if strings.Contains(kv.Value.String(), "secret") {
			t.Fatalf("attribute %s carries the error's text", kv.Key)
		}
	}
	if len(span.Events()) != 0 {
		t.Fatal("the error was recorded as an event")
	}
	if errorType(context.DeadlineExceeded) != "timeout" || errorType(context.Canceled) != "canceled" {
		t.Fatal("errorType")
	}
}

// A Fiber context passed as the request's context still parents the span.
func TestTransportUnderAFiberContext(t *testing.T) {
	recordSpans(t)
	_, span := otel.Tracer("test").Start(context.Background(), "server")
	defer span.End()
	ctx := context.WithValue(context.Background(), spanKey{}, span)
	var sent string
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, "http://host/", nil)
	_, _ = Transport(roundTripper(func(r *http.Request) (*http.Response, error) {
		sent = r.Header.Get("traceparent")
		return &http.Response{StatusCode: 204, Body: http.NoBody, Request: r}, nil
	})).RoundTrip(req)
	if !strings.HasPrefix(sent, "00-"+span.SpanContext().TraceID().String()+"-") {
		t.Fatalf("traceparent %q is not of the server span's trace", sent)
	}
}

type roundTripper func(*http.Request) (*http.Response, error)

func (f roundTripper) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// A tracestate the trace came with (from a caller outside, through the
// middleware) is not sent on: Transport's requests may go to a third party
// (Graph), and none of the services writes a tracestate of its own.
func TestTransportSendsNoTraceState(t *testing.T) {
	recordSpans(t)
	var got http.Header
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = r.Header.Clone()
	}))
	defer server.Close()
	client := &http.Client{Transport: Transport(nil)}

	state, err := trace.ParseTraceState("vendor=someone@example.com")
	if err != nil {
		t.Fatal(err)
	}
	remote := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID: trace.TraceID{1}, SpanID: trace.SpanID{2}, TraceFlags: trace.FlagsSampled, TraceState: state, Remote: true,
	})
	ctx, span := otel.Tracer("test").Start(trace.ContextWithRemoteSpanContext(context.Background(), remote), "handler")
	defer span.End()
	if span.SpanContext().TraceState().Len() == 0 {
		t.Fatal("the test's span did not inherit the tracestate")
	}
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, server.URL, nil)
	req.Header.Set("tracestate", "other=1")
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if got.Get("traceparent") == "" || len(got.Values("tracestate")) != 0 {
		t.Fatalf("headers sent: %v", got)
	}
}
