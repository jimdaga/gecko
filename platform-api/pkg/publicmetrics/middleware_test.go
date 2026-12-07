package publicmetrics

import (
	"math"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"

	"github.com/go-chi/chi/v5"

	"github.com/openshift-online/gecko/orlop/pkg/apiserver/types"
	publicv1 "github.com/openshift-online/gecko/platform-api/api/public/v1"

	"k8s.io/component-base/metrics/legacyregistry"
)

// apiPrefix is the public API group-version path every test request targets
// (guard_test.go:25 style).
const apiPrefix = "/apis/gcp.managed.openshift.io/v1"

// testResources returns the public resource catalog with the NodePool parent
// wiring applied. configureParentResources lives in package main
// (cmd/platform-api-server/resources.go) and cannot be imported here, so the
// same ParentResource is set inline.
func testResources() []types.ResourceInfo {
	resources := publicv1.GetResourceInfos()
	for i := range resources {
		if resources[i].GVK.Kind == "NodePool" {
			resources[i].ParentResource = &types.ParentResourceInfo{Plural: "clusters"}
		}
	}
	return resources
}

// testRouteHandler writes the response status the metrics middleware must
// capture: 200 by default and 201 for create (POST), so tests can pin exact
// code labels (D-03).
func testRouteHandler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost {
			w.WriteHeader(http.StatusCreated)
			return
		}
		w.WriteHeader(http.StatusOK)
	}
}

// registerResourceRoutes registers one resource's route shapes the way
// orlop's registerVerbsForResource does: the collection accepts GET (list)
// and POST (create); the item accepts GET, PUT, PATCH, and DELETE. The verb
// sets are exactly these — DELETE on a collection and POST on an item have no
// matching route, so chi answers 405 and the bucket falls to /other.
func registerResourceRoutes(r chi.Router, plural string) {
	r.Get("/"+plural, testRouteHandler())
	r.Post("/"+plural, testRouteHandler())
	r.Get("/"+plural+"/{name}", testRouteHandler())
	r.Put("/"+plural+"/{name}", testRouteHandler())
	r.Patch("/"+plural+"/{name}", testRouteHandler())
	r.Delete("/"+plural+"/{name}", testRouteHandler())
}

// newTestRouter returns a chi router with the metrics middleware mounted
// outermost and resource routes registered from testResources(), mirroring
// orlop's mount structure (orlop/pkg/apiserver/router.go): cluster-scoped
// resources get their CRUD shapes directly under the group-version path,
// namespaced resources get a cross-namespace list there plus the same shapes
// under /namespaces/{namespace}, and the nested NodePool child additionally
// gets collection and item routes under its parent's {parentID} path. The
// non-resource /apis and /healthz routes mirror orlop's discovery and health
// endpoints so the /other classification covers real routes, not just 404s.
//
// extraMiddleware is appended after the metrics middleware in the Use stack.
// chi executes Use-registered middleware in registration order (index 0
// outermost), so the metrics middleware always runs first and observes any
// short-circuit the extra middleware produces (D-03).
func newTestRouter(t *testing.T, extraMiddleware ...func(http.Handler) http.Handler) chi.Router {
	t.Helper()
	router := chi.NewRouter()
	router.Use(Middleware(Config{Resources: testResources()}))
	for _, mw := range extraMiddleware {
		router.Use(mw)
	}

	router.Get("/apis", testRouteHandler())
	router.Get("/healthz", testRouteHandler())

	router.Route(apiPrefix, func(r chi.Router) {
		// Cluster-scoped resources get CRUD directly under the group-version
		// path; namespaced resources are collected first and share a single
		// /namespaces/{namespace} mount, exactly as orlop does.
		var namespaced []types.ResourceInfo
		for _, resource := range testResources() {
			if !resource.Namespaced {
				registerResourceRoutes(r, resource.Plural)
				continue
			}
			// Cross-namespace list only at the group-version level, exactly
			// as orlop registers it.
			r.Get("/"+resource.Plural, testRouteHandler())
			namespaced = append(namespaced, resource)
		}
		if len(namespaced) == 0 {
			return
		}
		r.Route("/namespaces/{namespace}", func(r chi.Router) {
			for _, resource := range namespaced {
				registerResourceRoutes(r, resource.Plural)
				if resource.ParentResource == nil {
					continue
				}
				r.Route("/"+resource.ParentResource.Plural+"/{parentID}/"+resource.Plural, func(r chi.Router) {
					r.Get("/", testRouteHandler())
					r.Post("/", testRouteHandler())
					r.Get("/{name}", testRouteHandler())
					r.Put("/{name}", testRouteHandler())
					r.Patch("/{name}", testRouteHandler())
					r.Delete("/{name}", testRouteHandler())
				})
			}
		})
	})
	return router
}

// fire sends one request at the router through a fresh recorder and returns
// the recorder so tests can assert on the response status.
func fire(t *testing.T, router http.Handler, method, path string) *httptest.ResponseRecorder {
	t.Helper()
	request := httptest.NewRequestWithContext(t.Context(), method, path, nil)
	response := httptest.NewRecorder()
	router.ServeHTTP(response, request)
	return response
}

// blockingMiddleware returns middleware that closes entered, then blocks
// until release is closed before continuing to the next handler. It holds a
// request inside the route stack so tests can observe the in-flight gauge
// mid-request; synchronization is channel-only, never time.Sleep.
func blockingMiddleware(entered, release chan struct{}) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			close(entered)
			<-release
			next.ServeHTTP(w, r)
		})
	}
}

// publicRequestCount returns the current gecko_apiserver_requests_total
// value for the exact (method, path, code) label combo, or 0 when no such
// series exists yet (the rejectedWriteCount shape from guard_test.go).
func publicRequestCount(t *testing.T, method, path, code string) float64 {
	t.Helper()
	families, err := legacyregistry.DefaultGatherer.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, family := range families {
		if family.GetName() != "gecko_apiserver_requests_total" {
			continue
		}
		for _, metric := range family.GetMetric() {
			labels := map[string]string{}
			for _, label := range metric.GetLabel() {
				labels[label.GetName()] = label.GetValue()
			}
			if labels["method"] == method && labels["path"] == path && labels["code"] == code {
				return metric.GetCounter().GetValue()
			}
		}
	}
	return 0
}

// publicHistogramSamples returns the sample count and sample sum of the
// gecko_apiserver_request_duration_seconds series for the exact (method,
// path, code) label combo, or (0, 0) when no such series exists yet.
func publicHistogramSamples(t *testing.T, method, path, code string) (uint64, float64) {
	t.Helper()
	families, err := legacyregistry.DefaultGatherer.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, family := range families {
		if family.GetName() != "gecko_apiserver_request_duration_seconds" {
			continue
		}
		for _, metric := range family.GetMetric() {
			labels := map[string]string{}
			for _, label := range metric.GetLabel() {
				labels[label.GetName()] = label.GetValue()
			}
			if labels["method"] == method && labels["path"] == path && labels["code"] == code {
				return metric.GetHistogram().GetSampleCount(), metric.GetHistogram().GetSampleSum()
			}
		}
	}
	return 0, 0
}

// publicInflightValue returns the current gecko_apiserver_inflight_requests
// gauge value for the path bucket, or 0 when no such series exists yet.
func publicInflightValue(t *testing.T, path string) float64 {
	t.Helper()
	families, err := legacyregistry.DefaultGatherer.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, family := range families {
		if family.GetName() != "gecko_apiserver_inflight_requests" {
			continue
		}
		for _, metric := range family.GetMetric() {
			labels := map[string]string{}
			for _, label := range metric.GetLabel() {
				labels[label.GetName()] = label.GetValue()
			}
			if labels["path"] == path {
				return metric.GetGauge().GetValue()
			}
		}
	}
	return 0
}

// TestMiddleware_RecordsRequestCounter pins APIS-01: every request
// increments gecko_apiserver_requests_total by exactly 1 for its exact
// (method, path, code) label combo, preserving exact HTTP codes (D-03) —
// including the 201 a create handler writes.
func TestMiddleware_RecordsRequestCounter(t *testing.T) {
	router := newTestRouter(t)

	tests := []struct {
		name       string
		method     string
		path       string
		wantBucket string
		wantStatus int
	}{
		{
			name:       "list the channels collection",
			method:     http.MethodGet,
			path:       apiPrefix + "/channels",
			wantBucket: apiPrefix + "/channels",
			wantStatus: http.StatusOK,
		},
		{
			name:       "create cluster records the exact 201 code",
			method:     http.MethodPost,
			path:       apiPrefix + "/namespaces/customer/clusters",
			wantBucket: apiPrefix + "/namespaces/{namespace}/clusters",
			wantStatus: http.StatusCreated,
		},
		{
			name:       "get a nested nodepool item",
			method:     http.MethodGet,
			path:       apiPrefix + "/namespaces/customer/clusters/c1/nodepools/np1",
			wantBucket: apiPrefix + "/namespaces/{namespace}/clusters/{parentID}/nodepools/{name}",
			wantStatus: http.StatusOK,
		},
	}

	// A label combination no request in this test produces must not move.
	neverFired := publicRequestCount(t, http.MethodDelete, apiPrefix+"/channels", "200")

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			before := publicRequestCount(t, test.method, test.wantBucket, strconv.Itoa(test.wantStatus))
			response := fire(t, router, test.method, test.path)
			if response.Code != test.wantStatus {
				t.Fatalf("status = %d, want %d", response.Code, test.wantStatus)
			}
			after := publicRequestCount(t, test.method, test.wantBucket, strconv.Itoa(test.wantStatus))
			if after != before+1 {
				t.Fatalf("requests_total{%s, %s, %d} delta = %v, want 1",
					test.method, test.wantBucket, test.wantStatus, after-before)
			}
		})
	}

	if got := publicRequestCount(t, http.MethodDelete, apiPrefix+"/channels", "200"); got != neverFired {
		t.Fatalf("requests_total for a never-fired label combo moved from %v to %v", neverFired, got)
	}
}

// TestMiddleware_RecordsDurationHistogram pins APIS-02: one non-watch
// request observes exactly one duration sample, and the histogram's finite le
// bucket edges are the DefBuckets list (D-05).
func TestMiddleware_RecordsDurationHistogram(t *testing.T) {
	router := newTestRouter(t)
	method := http.MethodGet
	bucket := apiPrefix + "/channels"

	countBefore, sumBefore := publicHistogramSamples(t, method, bucket, "200")
	response := fire(t, router, method, bucket)
	if response.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d", response.Code, http.StatusOK)
	}
	countAfter, sumAfter := publicHistogramSamples(t, method, bucket, "200")

	if countAfter != countBefore+1 {
		t.Fatalf("histogram sample count delta = %d, want 1", countAfter-countBefore)
	}
	if sumAfter <= sumBefore {
		t.Fatalf("histogram sample sum = %v, want greater than %v", sumAfter, sumBefore)
	}

	// D-05: the finite le bucket edges must be exactly the DefBuckets list.
	wantEdges := []float64{.005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10}
	families, err := legacyregistry.DefaultGatherer.Gather()
	if err != nil {
		t.Fatal(err)
	}
	checked := 0
	for _, family := range families {
		if family.GetName() != "gecko_apiserver_request_duration_seconds" {
			continue
		}
		for _, metric := range family.GetMetric() {
			var edges []float64
			for _, histogramBucket := range metric.GetHistogram().GetBucket() {
				if upper := histogramBucket.GetUpperBound(); !math.IsInf(upper, 1) {
					edges = append(edges, upper)
				}
			}
			if len(edges) != len(wantEdges) {
				t.Fatalf("%s: histogram has %d finite bucket edges %v, want %d",
					family.GetName(), len(edges), edges, len(wantEdges))
			}
			for i, edge := range edges {
				if edge != wantEdges[i] {
					t.Errorf("%s: finite bucket edge[%d] = %v, want %v (D-05)",
						family.GetName(), i, edge, wantEdges[i])
				}
			}
			checked++
		}
	}
	if checked == 0 {
		t.Fatal("no gecko_apiserver_request_duration_seconds series gathered to assert bucket edges on")
	}
}

// TestMiddleware_TracksInflightRequests pins APIS-03: the in-flight gauge
// reads 1 while a request's handler is blocked and returns to 0 once the
// request completes. Synchronization is channel-only — entered, release, and
// done — never time.Sleep.
func TestMiddleware_TracksInflightRequests(t *testing.T) {
	bucket := apiPrefix + "/namespaces/{namespace}/clusters/{name}"
	entered := make(chan struct{})
	release := make(chan struct{})
	done := make(chan struct{})
	router := newTestRouter(t, blockingMiddleware(entered, release))

	var responseCode int
	go func() {
		defer close(done)
		response := httptest.NewRecorder()
		router.ServeHTTP(response, httptest.NewRequestWithContext(t.Context(),
			http.MethodGet, apiPrefix+"/namespaces/customer/clusters/c1", nil))
		responseCode = response.Code
	}()

	<-entered
	// The absolute value is safe here: the test owns this bucket exclusively
	// while its handler is blocked (the registry is process-global; every
	// earlier request on this bucket has completed).
	if got := publicInflightValue(t, bucket); got != 1 {
		t.Fatalf("inflight while handler blocked = %v, want 1", got)
	}
	close(release)
	<-done

	if responseCode != http.StatusOK {
		t.Fatalf("blocked request status = %d, want %d", responseCode, http.StatusOK)
	}
	if got := publicInflightValue(t, bucket); got != 0 {
		t.Fatalf("inflight after handler completed = %v, want 0", got)
	}
}

// TestMiddleware_WatchRequests pins D-01: watch requests (GET with
// watch=true) are counted in requests_total but leave the duration histogram
// and the in-flight gauge untouched; the same URL without the query param
// takes the normal path, and so do watch=false and non-GET methods.
func TestMiddleware_WatchRequests(t *testing.T) {
	collection := apiPrefix + "/namespaces/customer/clusters"
	bucket := apiPrefix + "/namespaces/{namespace}/clusters"

	t.Run("watch request is counted but excluded from duration and in-flight", func(t *testing.T) {
		entered := make(chan struct{})
		release := make(chan struct{})
		done := make(chan struct{})
		router := newTestRouter(t, blockingMiddleware(entered, release))

		counterBefore := publicRequestCount(t, http.MethodGet, bucket, "200")
		histogramBefore, _ := publicHistogramSamples(t, http.MethodGet, bucket, "200")
		var responseCode int
		go func() {
			defer close(done)
			response := httptest.NewRecorder()
			router.ServeHTTP(response, httptest.NewRequestWithContext(t.Context(),
				http.MethodGet, collection+"?watch=true", nil))
			responseCode = response.Code
		}()

		<-entered
		if got := publicInflightValue(t, bucket); got != 0 {
			t.Fatalf("inflight while watch handler blocked = %v, want 0 (D-01)", got)
		}
		close(release)
		<-done

		if responseCode != http.StatusOK {
			t.Fatalf("watch request status = %d, want %d", responseCode, http.StatusOK)
		}
		if got := publicRequestCount(t, http.MethodGet, bucket, "200"); got != counterBefore+1 {
			t.Fatalf("watch request must still be counted: requests_total delta = %v, want 1",
				got-counterBefore)
		}
		histogramAfter, _ := publicHistogramSamples(t, http.MethodGet, bucket, "200")
		if histogramAfter != histogramBefore {
			t.Fatalf("watch request must not be observed: histogram sample count delta = %d, want 0",
				histogramAfter-histogramBefore)
		}
		if got := publicInflightValue(t, bucket); got != 0 {
			t.Fatalf("in-flight gauge residue after watch = %v, want 0", got)
		}
	})

	t.Run("the same URL without watch is tracked in-flight and observed", func(t *testing.T) {
		entered := make(chan struct{})
		release := make(chan struct{})
		done := make(chan struct{})
		router := newTestRouter(t, blockingMiddleware(entered, release))

		histogramBefore, _ := publicHistogramSamples(t, http.MethodGet, bucket, "200")
		var responseCode int
		go func() {
			defer close(done)
			response := httptest.NewRecorder()
			router.ServeHTTP(response, httptest.NewRequestWithContext(t.Context(),
				http.MethodGet, collection, nil))
			responseCode = response.Code
		}()

		<-entered
		if got := publicInflightValue(t, bucket); got != 1 {
			t.Fatalf("inflight while handler blocked = %v, want 1", got)
		}
		close(release)
		<-done

		if responseCode != http.StatusOK {
			t.Fatalf("request status = %d, want %d", responseCode, http.StatusOK)
		}
		if got := publicInflightValue(t, bucket); got != 0 {
			t.Fatalf("inflight after handler completed = %v, want 0", got)
		}
		histogramAfter, _ := publicHistogramSamples(t, http.MethodGet, bucket, "200")
		if histogramAfter != histogramBefore+1 {
			t.Fatalf("histogram sample count delta = %d, want 1", histogramAfter-histogramBefore)
		}
	})

	t.Run("watch=false takes the normal path", func(t *testing.T) {
		router := newTestRouter(t)
		histogramBefore, _ := publicHistogramSamples(t, http.MethodGet, bucket, "200")
		response := fire(t, router, http.MethodGet, collection+"?watch=false")
		if response.Code != http.StatusOK {
			t.Fatalf("status = %d, want %d", response.Code, http.StatusOK)
		}
		histogramAfter, _ := publicHistogramSamples(t, http.MethodGet, bucket, "200")
		if histogramAfter != histogramBefore+1 {
			t.Fatalf("histogram sample count delta = %d, want 1", histogramAfter-histogramBefore)
		}
	})

	t.Run("POST with watch=true takes the normal path", func(t *testing.T) {
		router := newTestRouter(t)
		histogramBefore, _ := publicHistogramSamples(t, http.MethodPost, bucket, "201")
		response := fire(t, router, http.MethodPost, collection+"?watch=true")
		if response.Code != http.StatusCreated {
			t.Fatalf("status = %d, want %d", response.Code, http.StatusCreated)
		}
		histogramAfter, _ := publicHistogramSamples(t, http.MethodPost, bucket, "201")
		if histogramAfter != histogramBefore+1 {
			t.Fatalf("histogram sample count delta = %d, want 1", histogramAfter-histogramBefore)
		}
	})
}
