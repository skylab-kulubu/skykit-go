package obs

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"sync"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

// Transport wraps base (nil is http.DefaultTransport) for a service's
// outgoing requests (Keycloak, SkyMail, Graph):
//
//   - a client span, a child of the span in the request's context, named
//     by the method; its attributes are the method, the server's name and
//     port, the scheme and the status, never the path or the query, which
//     may carry an address or a token;
//   - traceparent of that span, replacing any the request had; never a
//     tracestate (the request's own is removed too): the trace's may have
//     come from a caller outside, the request may go to a third party
//     (Graph), and no service of ours writes a tracestate to carry;
//   - X-Request-Id from the context (RequestID) when the request has none.
//
// The request is not changed: its clone goes to base. The span ends when
// the response's body is read to its end or closed, or with the error.
func Transport(base http.RoundTripper) http.RoundTripper {
	if base == nil {
		base = http.DefaultTransport
	}
	return &transport{base: base}
}

type transport struct{ base http.RoundTripper }

func (t *transport) RoundTrip(req *http.Request) (*http.Response, error) {
	method := methodLabel(req.Method)
	attrs := []attribute.KeyValue{
		attribute.String("http.request.method", method),
		attribute.String("url.scheme", req.URL.Scheme),
	}
	if host, port := hostPort(req); host != "" {
		attrs = append(attrs, attribute.String("server.address", host))
		if port > 0 {
			attrs = append(attrs, attribute.Int("server.port", port))
		}
	}
	ctx, span := otel.Tracer(tracerName).Start(withCurrentSpan(req.Context()), method,
		trace.WithSpanKind(trace.SpanKindClient), trace.WithAttributes(attrs...))

	out := req.Clone(ctx)
	out.Header.Del("traceparent")
	out.Header.Del("tracestate")
	if traceparent := TraceParent(ctx); traceparent != "" {
		out.Header.Set("traceparent", traceparent)
	}
	if out.Header.Get(RequestIDHeader) == "" {
		if id := RequestID(req.Context()); id != "" {
			out.Header.Set(RequestIDHeader, id)
		}
	}

	resp, err := t.base.RoundTrip(out)
	if err != nil {
		span.SetStatus(codes.Error, "")
		span.SetAttributes(attribute.String("error.type", errorType(err)))
		span.End()
		return nil, err
	}
	span.SetAttributes(attribute.Int("http.response.status_code", resp.StatusCode))
	if resp.StatusCode >= 400 {
		span.SetStatus(codes.Error, "")
		span.SetAttributes(attribute.String("error.type", strconv.Itoa(resp.StatusCode)))
	}
	if resp.Body == nil || resp.Body == http.NoBody || resp.StatusCode == http.StatusSwitchingProtocols {
		span.End()
		return resp, nil
	}
	resp.Body = &spanBody{ReadCloser: resp.Body, span: span}
	return resp, nil
}

// hostPort is the request's server name and port (the port of the scheme
// when the URL has none).
func hostPort(req *http.Request) (string, int) {
	host := req.URL.Host
	if host == "" {
		host = req.Host
	}
	name, portText, err := net.SplitHostPort(host)
	if err != nil {
		name = host
		switch req.URL.Scheme {
		case "https":
			return name, 443
		case "http":
			return name, 80
		}
		return name, 0
	}
	port, _ := strconv.Atoi(portText)
	return name, port
}

// errorType is a failed request's error.type: its kind, never its text,
// which quotes the URL with its query.
func errorType(err error) string {
	var netErr net.Error
	switch {
	case errors.Is(err, context.Canceled):
		return "canceled"
	case errors.Is(err, context.DeadlineExceeded), errors.As(err, &netErr) && netErr.Timeout():
		return "timeout"
	}
	var urlErr *url.Error
	if errors.As(err, &urlErr) && urlErr.Err != nil {
		err = urlErr.Err
	}
	return fmt.Sprintf("%T", err)
}

// spanBody ends the request's span once its body is read to the end, fails
// or is closed.
type spanBody struct {
	io.ReadCloser
	span trace.Span
	once sync.Once
}

func (b *spanBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	if err != nil {
		b.end()
	}
	return n, err
}

func (b *spanBody) Close() error {
	err := b.ReadCloser.Close()
	b.end()
	return err
}

func (b *spanBody) end() { b.once.Do(func() { b.span.End() }) }
