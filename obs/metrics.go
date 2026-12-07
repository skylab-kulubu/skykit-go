package obs

import (
	"slices"
	"strings"
	"sync"

	"github.com/skylab-kulubu/skykit-go/internal/prom"
)

// The HTTP families (OpenTelemetry's semantic conventions, as Prometheus
// names them).
const (
	RequestDurationMetric = "http_server_request_duration_seconds"
	ActiveRequestsMetric  = "http_server_active_requests"
)

// DurationBuckets are the request duration histogram's upper bounds in
// seconds (the contract's §2.4, OpenTelemetry's advice for
// http.server.request.duration).
var DurationBuckets = []float64{0.005, 0.01, 0.025, 0.05, 0.075, 0.1, 0.25, 0.5, 0.75, 1, 2.5, 5, 7.5, 10}

// histogram is the request duration by method, route and status code.
type histogram struct {
	mu     sync.Mutex
	series map[seriesKey]*series
}

type seriesKey struct{ method, route, status string }

type series struct {
	// buckets[i] counts the observations at most DurationBuckets[i], not
	// yet cumulative.
	buckets []int64
	count   int64
	sum     float64
}

func newHistogram() *histogram { return &histogram{series: map[seriesKey]*series{}} }

func (h *histogram) observe(method, route, status string, seconds float64) {
	key := seriesKey{method, route, status}
	h.mu.Lock()
	defer h.mu.Unlock()
	s := h.series[key]
	if s == nil {
		s = &series{buckets: make([]int64, len(DurationBuckets))}
		h.series[key] = s
	}
	if i, _ := slices.BinarySearch(DurationBuckets, seconds); i < len(DurationBuckets) {
		s.buckets[i]++
	}
	s.count++
	s.sum += seconds
}

// Prometheus is the HTTP families in Prometheus' text format, for the
// service's metrics route. A series appears with its first request.
func (h *HTTP) Prometheus() string {
	var b strings.Builder
	prom.Family(&b, RequestDurationMetric, "histogram", "Duration of HTTP server requests, by method, route template and status code.")
	h.duration.mu.Lock()
	keys := make([]seriesKey, 0, len(h.duration.series))
	for key := range h.duration.series {
		keys = append(keys, key)
	}
	slices.SortFunc(keys, func(a, b seriesKey) int {
		return strings.Compare(a.route+"\x00"+a.method+"\x00"+a.status, b.route+"\x00"+b.method+"\x00"+b.status)
	})
	for _, key := range keys {
		s := h.duration.series[key]
		var cumulative int64
		for i, bound := range DurationBuckets {
			cumulative += s.buckets[i]
			prom.Sample(&b, RequestDurationMetric+"_bucket", cumulative,
				"method", key.method, "route", key.route, "status_code", key.status, "le", prom.FormatFloat(bound))
		}
		prom.Sample(&b, RequestDurationMetric+"_bucket", s.count,
			"method", key.method, "route", key.route, "status_code", key.status, "le", "+Inf")
		prom.Float(&b, RequestDurationMetric+"_sum", s.sum, "method", key.method, "route", key.route, "status_code", key.status)
		prom.Sample(&b, RequestDurationMetric+"_count", s.count, "method", key.method, "route", key.route, "status_code", key.status)
	}
	h.duration.mu.Unlock()
	prom.Family(&b, ActiveRequestsMetric, "gauge", "HTTP server requests in progress.")
	prom.Sample(&b, ActiveRequestsMetric, h.active.Load())
	return b.String()
}
