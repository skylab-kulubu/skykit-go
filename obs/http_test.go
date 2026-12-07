package obs

import (
	"bytes"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/gofiber/fiber/v3"
	"go.opentelemetry.io/otel/trace"
)

// testApp is a Fiber app with the middleware first and a few routes; logs
// are its access lines.
func testApp(t *testing.T, opts HTTPOptions) (*fiber.App, *HTTP, *bytes.Buffer) {
	t.Helper()
	var logs bytes.Buffer
	opts.Logger = slog.New(NewLogHandler(&logs, LogOptions{Service: "test"}))
	h := NewHTTP(opts)
	app := fiber.New()
	app.Use(h.Middleware())
	v1 := app.Group("/v1")
	v1.Get("/users/:id", func(c fiber.Ctx) error {
		// The ids are in c.Context() and in c itself.
		a, b := IDsFrom(c.Context()), IDsFrom(c)
		if a != b {
			return fmt.Errorf("ids differ: %+v %+v", a, b)
		}
		return c.SendString(a.RequestID + " " + a.TraceID + " " + a.SpanID)
	})
	v1.Get("/teapot", func(fiber.Ctx) error { return fiber.NewError(fiber.StatusTeapot, "short and stout") })
	v1.Get("/broken", func(fiber.Ctx) error { return fmt.Errorf("database is down") })
	app.Get("/healthz", func(c fiber.Ctx) error { return c.SendStatus(fiber.StatusNoContent) })
	return app, h, &logs
}

func do(t *testing.T, app *fiber.App, method, target string, headers map[string]string) (*http.Response, string) {
	t.Helper()
	req := httptest.NewRequest(method, target, nil)
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := app.Test(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	return resp, string(body)
}

// A valid X-Request-Id is kept and written back; any other gives way to a
// new one.
func TestMiddlewareRequestID(t *testing.T) {
	app, _, _ := testApp(t, HTTPOptions{})
	resp, body := do(t, app, "GET", "/v1/users/42", map[string]string{"X-Request-Id": "caller.id_1-2"})
	if resp.Header.Get("X-Request-Id") != "caller.id_1-2" || !strings.HasPrefix(body, "caller.id_1-2 ") {
		t.Fatalf("header %q, body %q", resp.Header.Get("X-Request-Id"), body)
	}
	for _, bad := range []string{"", "a b", "<script>alert(1)</script>", strings.Repeat("x", 129), "id\"with\"quotes", "çağrı"} {
		resp, body := do(t, app, "GET", "/v1/users/42", map[string]string{"X-Request-Id": bad})
		got := resp.Header.Get("X-Request-Id")
		if got == bad || !ValidRequestID(got) || len(got) != 36 || !strings.HasPrefix(body, got+" ") {
			t.Errorf("for %q: header %q, body %q", bad, got, body)
		}
	}
}

// The caller's traceparent is the server span's parent; the span is named
// by the method and the route template.
func TestMiddlewareTraceParent(t *testing.T) {
	recorder := recordSpans(t)
	app, _, _ := testApp(t, HTTPOptions{})
	_, body := do(t, app, "GET", "/v1/users/42?email=someone@example.com", map[string]string{
		"traceparent": "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
	})
	parts := strings.Fields(body)
	if len(parts) != 3 || parts[1] != "4bf92f3577b34da6a3ce929d0e0e4736" || parts[2] == "00f067aa0ba902b7" {
		t.Fatalf("handler ids = %q", body)
	}
	spans := recorder.Ended()
	if len(spans) != 1 {
		t.Fatalf("%d spans", len(spans))
	}
	span := spans[0]
	if span.Name() != "GET /v1/users/:id" || span.SpanKind() != trace.SpanKindServer {
		t.Fatalf("span %q kind %v", span.Name(), span.SpanKind())
	}
	if span.Parent().SpanID().String() != "00f067aa0ba902b7" || !span.Parent().IsRemote() || span.SpanContext().SpanID().String() != parts[2] {
		t.Fatalf("parent %v, span %v", span.Parent(), span.SpanContext())
	}
	attrs := map[string]string{}
	for _, kv := range span.Attributes() {
		attrs[string(kv.Key)] = kv.Value.String()
	}
	if attrs["http.route"] != "/v1/users/:id" || attrs["http.request.method"] != "GET" || attrs["http.response.status_code"] != "200" {
		t.Fatalf("attributes %v", attrs)
	}
	for _, kv := range span.Attributes() {
		if strings.Contains(kv.Value.String(), "example.com") || strings.Contains(kv.Value.String(), "/42") {
			t.Fatalf("attribute %s carries the path or the query: %s", kv.Key, kv.Value.String())
		}
	}

	// Without a traceparent the server span is a root.
	_, body = do(t, app, "GET", "/v1/users/42", nil)
	if parts := strings.Fields(body); len(parts) != 3 || parts[1] == "4bf92f3577b34da6a3ce929d0e0e4736" || len(parts[1]) != 32 {
		t.Fatalf("handler ids without a traceparent = %q", body)
	}
	if spans := recorder.Ended(); spans[1].Parent().IsValid() {
		t.Fatal("a root span has a parent")
	}
}

// One access line per request: the route template, the status the caller
// got (the error handler's), level error for a 5xx, the ids.
func TestMiddlewareAccessLine(t *testing.T) {
	recordSpans(t)
	app, _, logs := testApp(t, HTTPOptions{})
	do(t, app, "GET", "/v1/users/42?token=secret", map[string]string{"X-Request-Id": "r1", "traceparent": "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"})
	do(t, app, "GET", "/v1/teapot", nil)
	do(t, app, "GET", "/v1/broken", nil)
	do(t, app, "GET", "/nowhere/someone@example.com", nil)
	do(t, app, "GET", "/healthz", nil)

	got := lines(t, logs)
	if len(got) != 4 {
		t.Fatalf("%d access lines (the health check writes none):\n%s", len(got), logs)
	}
	want := []struct {
		route, level string
		status       float64
	}{
		{"/v1/users/:id", "info", 200},
		{"/v1/teapot", "info", 418},
		{"/v1/broken", "error", 500},
		{UnmatchedRoute, "info", 404},
	}
	for i, w := range want {
		line := got[i]
		if line["msg"] != "http request" || line["method"] != "GET" || line["route"] != w.route || line["status"] != w.status || line["level"] != w.level {
			t.Errorf("line %d = %v, want %+v", i, line, w)
		}
		if _, ok := line["duration_ms"].(float64); !ok {
			t.Errorf("line %d has no duration_ms", i)
		}
		if id, _ := line[RequestIDKey].(string); !ValidRequestID(id) {
			t.Errorf("line %d request_id = %v", i, line[RequestIDKey])
		}
		if id, _ := line[TraceIDKey].(string); len(id) != 32 {
			t.Errorf("line %d trace_id = %v", i, line[TraceIDKey])
		}
	}
	if got[0][RequestIDKey] != "r1" || got[0][TraceIDKey] != "4bf92f3577b34da6a3ce929d0e0e4736" {
		t.Fatalf("first line = %v", got[0])
	}
	if strings.Count(strings.Split(logs.String(), "\n")[0], `"request_id"`) != 1 {
		t.Fatalf("request_id written twice: %s", strings.Split(logs.String(), "\n")[0])
	}
	for _, leak := range []string{"secret", "example.com", "token", "nowhere"} {
		if strings.Contains(logs.String(), leak) {
			t.Fatalf("the access lines carry %q:\n%s", leak, logs)
		}
	}
}

var bucketLine = regexp.MustCompile(`^http_server_request_duration_seconds_bucket\{method="GET",route="/v1/users/:id",status_code="200",le="([^"]+)"\} (\d+)$`)

// The histogram has the contract's buckets, by method, route template and
// status code; skipped paths are not in it.
func TestMiddlewareHistogram(t *testing.T) {
	app, h, _ := testApp(t, HTTPOptions{})
	do(t, app, "GET", "/v1/users/1", nil)
	do(t, app, "GET", "/v1/users/2", nil)
	do(t, app, "GET", "/v1/teapot", nil)
	do(t, app, "POST", "/nowhere", nil)
	do(t, app, "GET", "/healthz", nil)
	out := h.Prometheus()

	var les []string
	var last int64 = -1
	for line := range strings.SplitSeq(out, "\n") {
		if m := bucketLine.FindStringSubmatch(line); m != nil {
			les = append(les, m[1])
			var n int64
			fmt.Sscan(m[2], &n)
			if n < last {
				t.Fatalf("buckets are not cumulative: %s", out)
			}
			last = n
		}
	}
	wantLE := "0.005 0.01 0.025 0.05 0.075 0.1 0.25 0.5 0.75 1 2.5 5 7.5 10 +Inf"
	if strings.Join(les, " ") != wantLE || last != 2 {
		t.Fatalf("le = %v (last %d)\n%s", les, last, out)
	}
	for _, want := range []string{
		"# TYPE http_server_request_duration_seconds histogram\n",
		`http_server_request_duration_seconds_count{method="GET",route="/v1/users/:id",status_code="200"} 2` + "\n",
		`http_server_request_duration_seconds_count{method="GET",route="/v1/teapot",status_code="418"} 1` + "\n",
		`http_server_request_duration_seconds_count{method="POST",route="unmatched",status_code="404"} 1` + "\n",
		`http_server_request_duration_seconds_sum{method="GET",route="/v1/users/:id",status_code="200"} `,
		"# TYPE http_server_active_requests gauge\nhttp_server_active_requests 0\n",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("missing %q in\n%s", want, out)
		}
	}
	if strings.Contains(out, "healthz") || strings.Contains(out, "nowhere") {
		t.Fatalf("a skipped or unmatched path is a label:\n%s", out)
	}
}

func TestHistogramBuckets(t *testing.T) {
	h := newHistogram()
	for _, s := range []float64{0.001, 0.005, 0.0051, 10, 11} {
		h.observe("GET", "/r", "200", s)
	}
	s := h.series[seriesKey{"GET", "/r", "200"}]
	// le=0.005 holds 0.001 and 0.005 (bounds are inclusive), le=0.01
	// 0.0051, le=10 10; 11 only +Inf.
	if s.buckets[0] != 2 || s.buckets[1] != 1 || s.buckets[13] != 1 || s.count != 5 {
		t.Fatalf("buckets %v count %d", s.buckets, s.count)
	}
}

// The active requests gauge counts the requests in progress.
func TestMiddlewareActiveRequests(t *testing.T) {
	h := NewHTTP(HTTPOptions{Logger: slog.New(slog.DiscardHandler)})
	app := fiber.New()
	app.Use(h.Middleware())
	inside, release := make(chan struct{}), make(chan struct{})
	app.Get("/slow", func(c fiber.Ctx) error {
		close(inside)
		<-release
		return c.SendStatus(fiber.StatusNoContent)
	})
	done := make(chan struct{})
	go func() {
		defer close(done)
		resp, err := app.Test(httptest.NewRequest("GET", "/slow", nil), fiber.TestConfig{Timeout: 10 * time.Second})
		if err == nil {
			resp.Body.Close()
		}
	}()
	<-inside
	if !strings.Contains(h.Prometheus(), "http_server_active_requests 1\n") {
		t.Fatalf("during the request:\n%s", h.Prometheus())
	}
	close(release)
	<-done
	if !strings.Contains(h.Prometheus(), "http_server_active_requests 0\n") {
		t.Fatalf("after the request:\n%s", h.Prometheus())
	}
}

// Skip is configurable; a skipped path still gets its X-Request-Id.
func TestMiddlewareSkip(t *testing.T) {
	app, h, logs := testApp(t, HTTPOptions{Skip: []string{"/v1/teapot"}})
	resp, _ := do(t, app, "GET", "/v1/teapot", nil)
	do(t, app, "GET", "/healthz", nil)
	if !ValidRequestID(resp.Header.Get("X-Request-Id")) {
		t.Fatal("a skipped path has no X-Request-Id")
	}
	got := lines(t, logs)
	if len(got) != 1 || got[0]["route"] != "/healthz" {
		t.Fatalf("lines = %v", got)
	}
	if strings.Contains(h.Prometheus(), "teapot") {
		t.Fatal("a skipped path was measured")
	}
}

func TestMethodLabel(t *testing.T) {
	for method, want := range map[string]string{"GET": "GET", "PATCH": "PATCH", "PROPFIND": "_OTHER", "get": "_OTHER", "": "_OTHER"} {
		if got := methodLabel(method); got != want {
			t.Errorf("methodLabel(%q) = %q", method, got)
		}
	}
}

// A middleware that answers before the route it guards (an auth gate's
// 401, on the app or on a group) is labelled with that route's template,
// the one Fiber would have run (Endpoint); a request no route would serve is
// labelled by the deepest Use it reached (a handler on app.Use("/t/o", ...),
// a group's gate), or UnmatchedRoute when that is the root.
func TestMiddlewareUseRoutes(t *testing.T) {
	recorder := recordSpans(t)
	var logs bytes.Buffer
	h := NewHTTP(HTTPOptions{Logger: slog.New(NewLogHandler(&logs, LogOptions{Service: "test"}))})
	app := fiber.New()
	app.Use(h.Middleware())
	// Root middleware: a preflight answered itself, a gate on /v2.
	app.Use(func(c fiber.Ctx) error {
		if c.Method() == fiber.MethodOptions {
			return c.SendStatus(fiber.StatusNoContent)
		}
		if strings.HasPrefix(c.Path(), "/v2/") && c.Get(fiber.HeaderAuthorization) == "" {
			return c.SendStatus(fiber.StatusUnauthorized)
		}
		return c.Next()
	})
	app.Use("/t/o", func(c fiber.Ctx) error { return c.SendString("pixel") })
	api := app.Group("/v1")
	api.Use(func(c fiber.Ctx) error {
		if c.Get(fiber.HeaderAuthorization) == "" {
			return c.SendStatus(fiber.StatusUnauthorized)
		}
		return c.Next()
	})
	api.Get("/users/:id", func(c fiber.Ctx) error { return c.SendString("user") })
	app.Get("/v2/groups/:id", func(c fiber.Ctx) error { return c.SendString("group") })

	for _, tc := range []struct {
		method, target string
		auth           bool
		route          string
		status         float64
	}{
		{"GET", "/v1/users/42", false, "/v1/users/:id", 401},
		{"GET", "/v2/groups/7", false, "/v2/groups/:id", 401},
		{"GET", "/t/o/abc123", false, "/t/o", 200},
		{"GET", "/v1/users/42", true, "/v1/users/:id", 200},
		{"GET", "/v1/nothing", false, "/v1", 401},
		{"GET", "/v2/nothing", false, UnmatchedRoute, 401},
		{"OPTIONS", "/v1/users/42", false, UnmatchedRoute, 204},
		{"GET", "/nowhere", false, UnmatchedRoute, 404},
	} {
		logs.Reset()
		headers := map[string]string{}
		if tc.auth {
			headers[fiber.HeaderAuthorization] = "Bearer x"
		}
		resp, _ := do(t, app, tc.method, tc.target, headers)
		got := lines(t, &logs)
		if resp.StatusCode != int(tc.status) || len(got) != 1 || got[0]["route"] != tc.route || got[0]["status"] != tc.status {
			t.Errorf("%s %s: status %d, lines %v; want route %q", tc.method, tc.target, resp.StatusCode, got, tc.route)
		}
	}

	spans := recorder.Ended()
	if len(spans) != 8 {
		t.Fatalf("%d spans", len(spans))
	}
	for i, want := range []struct{ name, route string }{
		{"GET /v1/users/:id", "/v1/users/:id"}, {"GET /v2/groups/:id", "/v2/groups/:id"}, {"GET /t/o", "/t/o"},
		{"GET /v1/users/:id", "/v1/users/:id"}, {"GET /v1", "/v1"}, {"GET", ""}, {"OPTIONS", ""}, {"GET", ""},
	} {
		route := ""
		for _, kv := range spans[i].Attributes() {
			if kv.Key == "http.route" {
				route = kv.Value.AsString()
			}
		}
		if spans[i].Name() != want.name || route != want.route {
			t.Errorf("span %d: %q http.route %q, want %+v", i, spans[i].Name(), route, want)
		}
	}
	for _, want := range []string{
		`http_server_request_duration_seconds_count{method="GET",route="/v1/users/:id",status_code="401"} 1`,
		`http_server_request_duration_seconds_count{method="GET",route="/v2/groups/:id",status_code="401"} 1`,
		`http_server_request_duration_seconds_count{method="GET",route="/t/o",status_code="200"} 1`,
	} {
		if !strings.Contains(h.Prometheus(), want) {
			t.Errorf("missing %q in\n%s", want, h.Prometheus())
		}
	}
}

// Skip matches a path whatever its case and a trailing slash, as Fiber's
// default routing does.
func TestMiddlewareSkipIgnoresCaseAndTrailingSlash(t *testing.T) {
	app, h, logs := testApp(t, HTTPOptions{Skip: []string{"/healthz", "/V1/Metrics/"}})
	app.Get("/v1/metrics", func(c fiber.Ctx) error { return c.SendString("m") })
	for _, target := range []string{"/healthz", "/healthz/", "/HealthZ", "/v1/metrics", "/V1/METRICS/"} {
		resp, _ := do(t, app, "GET", target, nil)
		if resp.StatusCode >= 300 {
			t.Errorf("%s: status %d", target, resp.StatusCode)
		}
	}
	if got := lines(t, logs); len(got) != 0 {
		t.Fatalf("skipped paths were logged: %v", got)
	}
	if strings.Contains(h.Prometheus(), "_count{") {
		t.Fatalf("skipped paths were measured:\n%s", h.Prometheus())
	}
}

// The health checks' paths are skipped by default, under /v1 too, whatever
// their query (?gate=skip).
func TestMiddlewareDefaultSkip(t *testing.T) {
	app, h, logs := testApp(t, HTTPOptions{})
	for _, path := range []string{"/health", "/ready", "/v1/health", "/v1/ready", "/healthz", "/readyz", "/livez", "/metrics", "/v1/metrics"} {
		app.Get(path, func(c fiber.Ctx) error { return c.SendStatus(fiber.StatusNoContent) })
	}
	for _, target := range []string{"/health", "/ready?gate=skip", "/v1/health", "/v1/ready?gate=skip", "/readyz", "/v1/metrics"} {
		if resp, _ := do(t, app, "GET", target, nil); resp.StatusCode != fiber.StatusNoContent {
			t.Fatalf("%s: status %d", target, resp.StatusCode)
		}
	}
	if got := lines(t, logs); len(got) != 0 {
		t.Fatalf("health checks were logged: %v", got)
	}
	if strings.Contains(h.Prometheus(), "_count{") {
		t.Fatalf("health checks were measured:\n%s", h.Prometheus())
	}
}

// A caller's tracestate is not read (Transport sends none on either), and
// what the middleware keeps of a request outlives it unchanged: the next
// request on the same keep-alive connection, which Fiber reads into the
// same buffers, does not reach the first one's span.
func TestMiddlewareKeepsNothingOfTheRequestsBuffers(t *testing.T) {
	recorder := recordSpans(t)
	h := NewHTTP(HTTPOptions{Logger: slog.New(slog.DiscardHandler)})
	app := fiber.New()
	app.Use(h.Middleware())
	app.Get("/a", func(c fiber.Ctx) error { return c.SendString("a") })
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = app.Listener(listener, fiber.ListenConfig{DisableStartupMessage: true}) }()
	t.Cleanup(func() { _ = app.Shutdown() })

	client := &http.Client{Transport: &http.Transport{MaxConnsPerHost: 1}}
	send := func(headers map[string]string) {
		t.Helper()
		req, _ := http.NewRequest(http.MethodGet, "http://"+listener.Addr().String()+"/a", nil)
		for k, v := range headers {
			req.Header.Set(k, v)
		}
		resp, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
	}
	send(map[string]string{
		"traceparent": "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
		"tracestate":  "vendor=aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
	})
	first := recorder.Ended()
	if len(first) != 1 {
		t.Fatalf("%d spans", len(first))
	}
	span := first[0]
	if span.Parent().TraceID().String() != "4bf92f3577b34da6a3ce929d0e0e4736" || span.Parent().SpanID().String() != "00f067aa0ba902b7" {
		t.Fatalf("parent %v", span.Parent())
	}
	if span.Parent().TraceState().Len() != 0 || span.SpanContext().TraceState().Len() != 0 {
		t.Fatalf("the caller's tracestate was read: %q", span.SpanContext().TraceState().String())
	}
	send(map[string]string{
		"traceparent":   "00-11111111111111111111111111111111-2222222222222222-01",
		"tracestate":    "vendor=Bearer-secret-token-secret-token-secret-tok",
		"Authorization": "Bearer secret-token",
	})
	if span.Parent().TraceID().String() != "4bf92f3577b34da6a3ce929d0e0e4736" || strings.Contains(span.SpanContext().TraceState().String(), "secret") {
		t.Fatalf("the first span changed with the next request: parent %v, tracestate %q", span.Parent(), span.SpanContext().TraceState().String())
	}
}
