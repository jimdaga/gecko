// Package publicmetrics records bounded golden-signal metrics for public API
// requests.
//
// The three golden signals — request count, request latency, and in-flight
// requests — are recorded into the component-base legacyregistry, which only
// the private Kubernetes API port serves at /metrics; the public router has
// no metrics endpoint. Label cardinality is bounded by construction (D-08):
// path label values are the fixed set of route-pattern buckets derived from
// the configured public resources plus the /other fallback (the exact set is
// pinned by TestBuckets_ExactPatternSet and changes only with the resource
// registration), the method label is normalized to a fixed set of 8 values,
// and codes form a bounded occurring set produced only by Gecko handlers and
// middleware, keeping the active gecko_apiserver_* estate within the agreed
// ~2,000-series budget at the current resource set. Cardinality alerting
// belongs to GCP-1581 and is deliberately not enforced at runtime.
package publicmetrics

import (
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/go-chi/chi/v5"

	"github.com/openshift-online/gecko/orlop/pkg/apiserver/constants"
	"github.com/openshift-online/gecko/orlop/pkg/apiserver/types"

	"k8s.io/component-base/metrics"
	"k8s.io/component-base/metrics/legacyregistry"
)

// otherBucket is the fixed fallback path label for requests that do not match
// a resource route pattern: discovery, health, unmatched 404s, 405s, and
// wildcard subrouter 404s (D-04).
const otherBucket = "/other"

var (
	requests = metrics.NewCounterVec(
		&metrics.CounterOpts{
			Namespace:      "gecko",
			Subsystem:      "apiserver",
			Name:           "requests_total",
			Help:           "Public API request count (traffic + errors by response code).",
			StabilityLevel: metrics.ALPHA,
		},
		[]string{"method", "path", "code"},
	)
	durations = metrics.NewHistogramVec(
		&metrics.HistogramOpts{
			Namespace:      "gecko",
			Subsystem:      "apiserver",
			Name:           "request_duration_seconds",
			Help:           "Public API request latency.",
			Buckets:        metrics.DefBuckets,
			StabilityLevel: metrics.ALPHA,
		},
		[]string{"method", "path", "code"},
	)
	inflight = metrics.NewGaugeVec(
		&metrics.GaugeOpts{
			Namespace:      "gecko",
			Subsystem:      "apiserver",
			Name:           "inflight_requests",
			Help:           "Requests currently in flight (saturation).",
			StabilityLevel: metrics.ALPHA,
		},
		[]string{"path"},
	)
	registerMetrics sync.Once
)

// Config carries the resource catalog the path-label allowlist is derived
// from — the same []types.ResourceInfo the public router builds its routes
// from.
//
//nolint:kubeapilinter // Middleware configuration is not a serialized API type.
type Config struct {
	Resources []types.ResourceInfo
}

// Middleware returns public API middleware that records the golden-signal
// metrics gecko_apiserver_requests_total,
// gecko_apiserver_request_duration_seconds, and
// gecko_apiserver_inflight_requests.
//
// Position it ahead of authentication in the middleware chain so 401/403/429
// responses are counted under the correct resource bucket (D-03). Watch
// requests (GET with watch=true) are counted in requests_total but excluded
// from the duration histogram and the in-flight gauge, mirroring the
// kube-apiserver's treatment of long-running requests (D-01).
//
// Completion is recorded in a deferred closure, so a handler panic still
// decrements the in-flight gauge and counts the request in all three
// metrics — observability middleware must survive the failure it observes.
// The panic itself propagates unchanged after the recording runs (WR-01).
func Middleware(config Config) func(http.Handler) http.Handler {
	patterns := buildResourcePatterns(config.Resources)
	// Register the metric vecs exactly once per process, at construction:
	// an unregistered component-base vec silently measures nothing, and
	// MustRegister panics on duplicate registration, hence the Once. Only
	// the private Kubernetes API port serves this registry at /metrics (the
	// public router has none), so these series are scrapeable only on the
	// private port.
	registerMetrics.Do(func() {
		legacyregistry.MustRegister(requests)
		legacyregistry.MustRegister(durations)
		legacyregistry.MustRegister(inflight)
	})
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			bucket := resolveBucket(r, patterns)
			method := normalizeMethod(r.Method)
			watch := isWatchRequest(r)
			if !watch {
				inflight.WithLabelValues(bucket).Inc()
			}
			recorder := newStatusRecorder(w)
			start := time.Now()
			record := func(code int) {
				c := strconv.Itoa(code)
				if !watch {
					inflight.WithLabelValues(bucket).Dec()
					durations.WithLabelValues(method, bucket, c).Observe(time.Since(start).Seconds())
				}
				requests.WithLabelValues(method, bucket, c).Inc()
			}
			// Completion is recorded in a deferred closure so it also runs
			// while a handler panic unwinds (WR-01): nothing in orlop's
			// public middleware chain recovers, and net/http recovers the
			// panic per-connection, so a straight-line completion path would
			// permanently leak the in-flight gauge and silently drop the
			// panicked request from all three metrics. The panic still
			// propagates once this closure returns, preserving crash
			// semantics — only the recording becomes panic-safe. A panic
			// before any response byte was written is recorded as 500, not
			// the recorder's implicit-200 default: net/http aborts the
			// connection rather than returning a success.
			defer func() {
				if p := recover(); p != nil {
					code := recorder.status
					if !recorder.wrote {
						code = http.StatusInternalServerError
					}
					record(code)
					panic(p)
				}
				record(recorder.status)
			}()
			next.ServeHTTP(recorder, r)
		})
	}
}

// normalizeMethod maps the request method onto a fixed label-value set: the
// standard HTTP tokens pass through verbatim and anything else — arbitrary
// client-supplied method tokens — collapses to "other", so the method label
// can never grow unbounded series (D-08, T-01-02).
func normalizeMethod(method string) string {
	switch method {
	case http.MethodGet, http.MethodHead, http.MethodPost, http.MethodPut,
		http.MethodPatch, http.MethodDelete, http.MethodOptions:
		return method
	default:
		return "other"
	}
}

// statusRecorder captures the response status code. It defaults to
// http.StatusOK because handlers that write a body without calling
// WriteHeader get an implicit 200.
//
//nolint:kubeapilinter // Internal ResponseWriter wrapper, not a serialized API type.
type statusRecorder struct {
	http.ResponseWriter
	status int
	wrote  bool
}

func newStatusRecorder(w http.ResponseWriter) *statusRecorder {
	return &statusRecorder{ResponseWriter: w, status: http.StatusOK}
}

// WriteHeader records only the FIRST status code: net/http ignores
// subsequent calls, so a handler that writes 201 and then calls
// WriteHeader(500) must not overwrite the recorded 201.
func (r *statusRecorder) WriteHeader(code int) {
	if !r.wrote {
		r.status = code
		r.wrote = true
	}
	r.ResponseWriter.WriteHeader(code)
}

// Write marks the response as written on the first body byte: a handler
// that writes without calling WriteHeader gets the implicit 200, and a
// later WriteHeader must not overwrite it.
func (r *statusRecorder) Write(b []byte) (int, error) {
	if !r.wrote {
		r.status = http.StatusOK
		r.wrote = true
	}
	return r.ResponseWriter.Write(b)
}

// Unwrap exposes the wrapped writer so http.ResponseController features
// (SetWriteDeadline, EnableFullDuplex, ...) keep working when metrics are
// enabled.
func (r *statusRecorder) Unwrap() http.ResponseWriter {
	return r.ResponseWriter
}

// Flush passes through to the wrapped writer. It is mandatory: orlop's watch
// streamer type-asserts http.Flusher on the ResponseWriter and fails the
// watch if the wrapper does not implement it.
func (r *statusRecorder) Flush() {
	if flusher, ok := r.ResponseWriter.(http.Flusher); ok {
		flusher.Flush()
	}
}

// resolveBucket classifies the request onto a fixed path-label value BEFORE
// the handler runs. Early resolution is required: chi middleware executes
// before route matching, the post-hoc RoutePattern() returns the mount
// wildcard for subrouter 404s and nothing for authn-short-circuited requests,
// and the bucket must be known before authn runs so 401/403/429 are counted
// under the right resource pattern. The resolved route pattern is accepted
// only when it is present in the allowlist derived from the configured
// resources; everything else — discovery, health, unmatched 404s, 405s —
// falls back to /other (D-04).
func resolveBucket(r *http.Request, patterns map[string]struct{}) string {
	rctx := chi.RouteContext(r.Context())
	if rctx == nil || rctx.Routes == nil {
		return otherBucket
	}
	// Chi routes on RawPath when present. Inspect the same path so encoded
	// separators in names or namespaces resolve to the same bucket.
	routePath := r.URL.Path
	if r.URL.RawPath != "" {
		routePath = r.URL.RawPath
	}
	pattern := rctx.Routes.Find(chi.NewRouteContext(), r.Method, routePath)
	if pattern == "" {
		return otherBucket
	}
	pattern = strings.TrimSuffix(pattern, "/")
	if _, ok := patterns[pattern]; ok {
		return pattern
	}
	return otherBucket
}

// isWatchRequest reports whether the request is a watch stream (D-01),
// mirroring orlop's restrictWatch detection.
func isWatchRequest(r *http.Request) bool {
	return r.Method == http.MethodGet && r.URL.Query().Get(constants.QueryParamWatch) == "true"
}
