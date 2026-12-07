package main

import (
	"context"
	"crypto/tls"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/go-logr/logr"

	"github.com/openshift-online/gecko/orlop/pkg/apiserver"
	"github.com/openshift-online/gecko/orlop/pkg/apiserver/constants"
	"github.com/openshift-online/gecko/orlop/pkg/apiserver/storage"
	"github.com/openshift-online/gecko/orlop/pkg/apiserver/storage/memory"
	"github.com/openshift-online/gecko/platform-api/pkg/authn"
	"github.com/openshift-online/gecko/platform-api/pkg/publicmetrics"

	"k8s.io/apimachinery/pkg/runtime"
	runtimeschema "k8s.io/apimachinery/pkg/runtime/schema"
)

// TestPublicMetricsServedOnPrivateEndpointOnly proves the golden-signal slice
// end-to-end: public requests are counted by the publicmetrics middleware
// with bounded path labels, the gecko_apiserver_* series are scrapeable only
// from the private GenericAPIServer's /metrics endpoint, and the public
// router serves no /metrics (APIS-05).
//
// The metrics middleware is prepended ahead of authn in the static
// Public.Middleware slot so responses short-circuited by authentication are
// counted too (D-03). No t.Parallel(): legacyregistry is process-global
// state.
func TestPublicMetricsServedOnPrivateEndpointOnly(t *testing.T) {
	privatePort := freePublicAPITestPort(t)
	publicPort := freePublicAPITestPort(t)
	publicResources := getPublicResources()
	logger := logr.Discard()

	// Mirror the production composition: the metrics middleware rides the
	// static Public.Middleware slot (ahead of CORS after the router
	// reorder), and authn rides the MiddlewareFactory output (after CORS)
	// — so CORS-short-circuited preflights are counted by metrics but
	// never reach authn, exactly as in the real server.
	middleware := []func(http.Handler) http.Handler{
		publicmetrics.Middleware(publicmetrics.Config{Resources: publicResources}),
	}
	authnFactory := func(_ apiserver.StorageFactory, _ *runtime.Scheme, _ <-chan struct{}) ([]func(http.Handler) http.Handler, error) {
		return []func(http.Handler) http.Handler{authn.Middleware(authn.Config{})}, nil
	}

	server, err := apiserver.New(apiserver.Options{
		Address: "127.0.0.1",
		// A real CORS origin set exercises the production middleware
		// order: custom middleware (metrics) before CORS, so
		// CORS-short-circuited preflights are still counted.
		CORSOrigins: []string{"https://preflight-test.example.com"},
		Private: apiserver.PrivateAPIOptions{
			Port:      privatePort,
			Scheme:    getPrivateScheme(),
			Resources: getPrivateResources(),
			// DisableAuth makes the anonymous private /metrics scrape succeed
			// and forces the 127.0.0.1 bind.
			DisableAuth: true,
		},
		Public: apiserver.PublicAPIOptions{
			Enable:            true,
			Address:           "127.0.0.1",
			Port:              publicPort,
			Scheme:            getPublicScheme(),
			Resources:         publicResources,
			Middleware:        middleware,
			MiddlewareFactory: authnFactory,
		},
		StorageFactory: func(resourceType string, scheme *runtime.Scheme, gvk runtimeschema.GroupVersionKind) (storage.ResourceStore, error) {
			return memory.NewMemoryStore(resourceType, scheme, gvk), nil
		},
		Logger: logger,
	})
	if err != nil {
		t.Fatalf("create API server: %v", err)
	}

	runDone := make(chan struct{})
	var runErr error
	go func() {
		runErr = server.Run()
		close(runDone)
	}()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := server.Shutdown(ctx); err != nil {
			t.Errorf("shutdown API server: %v", err)
		}
		select {
		case <-runDone:
			if runErr != nil {
				t.Errorf("API server stopped with error: %v", runErr)
			}
		case <-ctx.Done():
			t.Errorf("API server did not stop: %v", ctx.Err())
		}
	})

	baseURL := fmt.Sprintf("http://127.0.0.1:%d", publicPort)
	client := &http.Client{Timeout: 3 * time.Second, Transport: &http.Transport{}}
	t.Cleanup(client.CloseIdleConnections)
	waitForPublicAPITestServer(t, client, baseURL+"/apis", runDone, &runErr)

	// Fire public requests carrying the ESPv2 identity header: a list (200),
	// an item against the empty store (404 is fine — it is still counted),
	// and an unmatched path (falls to /other per D-04).
	userInfo := platformAPITestUserInfo(t)
	apiPrefix := "/apis/gcp.managed.openshift.io/v1"
	for _, path := range []string{
		apiPrefix + "/channels",
		apiPrefix + "/namespaces/customer/clusters/c1",
		apiPrefix + "/nonexistent",
	} {
		request, err := http.NewRequestWithContext(context.Background(), http.MethodGet, baseURL+path, nil)
		if err != nil {
			t.Fatalf("create request for %s: %v", path, err)
		}
		request.Header.Set(constants.HeaderEndpointAPIUserInfo, userInfo)
		response, err := client.Do(request)
		if err != nil {
			t.Fatalf("GET %s: %v", path, err)
		}
		if _, err := io.Copy(io.Discard, response.Body); err != nil {
			t.Fatalf("drain response for %s: %v", path, err)
		}
		response.Body.Close()
	}

	// Fire a CORS preflight against a public route: go-chi/cors
	// short-circuits OPTIONS preflights, and the metrics middleware runs
	// ahead of CORS, so the preflight must still be counted (as an
	// OPTIONS request under the /other bucket — chi's route Find matches
	// no registered method for OPTIONS).
	preflight, err := http.NewRequestWithContext(context.Background(), http.MethodOptions, baseURL+apiPrefix+"/channels", nil)
	if err != nil {
		t.Fatalf("create preflight request: %v", err)
	}
	preflight.Header.Set("Origin", "https://preflight-test.example.com")
	preflight.Header.Set("Access-Control-Request-Method", http.MethodGet)
	preflightResponse, err := client.Do(preflight)
	if err != nil {
		t.Fatalf("OPTIONS preflight: %v", err)
	}
	if _, err := io.Copy(io.Discard, preflightResponse.Body); err != nil {
		t.Fatalf("drain preflight response: %v", err)
	}
	preflightResponse.Body.Close()
	if preflightResponse.StatusCode != http.StatusOK {
		t.Fatalf("OPTIONS preflight = %d, want %d (CORS short-circuit)", preflightResponse.StatusCode, http.StatusOK)
	}

	// Scrape the private endpoint. The private surface auto-generates a
	// self-signed loopback cert, so the scrape skips TLS verification (the
	// orlop e2e suite pattern); DisableAuth above makes the anonymous scrape
	// succeed.
	insecureClient := &http.Client{
		Timeout:   5 * time.Second,
		Transport: &http.Transport{TLSClientConfig: &tls.Config{InsecureSkipVerify: true}},
	}
	t.Cleanup(insecureClient.CloseIdleConnections)
	privateMetricsURL := fmt.Sprintf("https://127.0.0.1:%d/metrics", privatePort)
	scrapeRequest, err := http.NewRequestWithContext(context.Background(), http.MethodGet, privateMetricsURL, nil)
	if err != nil {
		t.Fatalf("create scrape request: %v", err)
	}
	response, err := insecureClient.Do(scrapeRequest)
	if err != nil {
		t.Fatalf("GET %s: %v", privateMetricsURL, err)
	}
	body, err := io.ReadAll(response.Body)
	response.Body.Close()
	if err != nil {
		t.Fatalf("read metrics body: %v", err)
	}
	if response.StatusCode != http.StatusOK {
		t.Fatalf("GET %s = %d, want %d", privateMetricsURL, response.StatusCode, http.StatusOK)
	}
	exposition := string(body)
	// assertSeries proves the counter/histogram series for the exact
	// (method, path, code) combination exists in the exposition — label
	// order in the text format is an implementation detail, so match the
	// three labels within a single metric line.
	assertSeries := func(family, method, path, code string) {
		for _, line := range strings.Split(exposition, "\n") {
			if strings.HasPrefix(line, family+"{") &&
				strings.Contains(line, `method="`+method+`"`) &&
				strings.Contains(line, `path="`+path+`"`) &&
				strings.Contains(line, `code="`+code+`"`) {
				return
			}
		}
		t.Errorf("private /metrics exposition missing %s series for method=%s path=%s code=%s",
			family, method, path, code)
	}
	for _, want := range []string{
		"gecko_apiserver_requests_total{",
		`path="` + apiPrefix + `/channels"`,
		`code="200"`,
		`path="/other"`,
		"gecko_apiserver_request_duration_seconds",
		"gecko_apiserver_inflight_requests",
	} {
		if !strings.Contains(exposition, want) {
			t.Errorf("private /metrics exposition missing %q", want)
		}
	}
	// The CORS preflight must be counted as a single OPTIONS/other/200
	// series in BOTH the counter and the duration histogram.
	assertSeries("gecko_apiserver_requests_total", http.MethodOptions, "/other", "200")
	assertSeries("gecko_apiserver_request_duration_seconds_count", http.MethodOptions, "/other", "200")

	// The public router must not serve /metrics (APIS-05, public half).
	// The probe carries the ESPv2 identity header so the response reflects
	// route absence rather than an authentication rejection: a 401 from
	// authn would also satisfy a naive not-2xx check even if a /metrics
	// route existed.
	publicMetricsRequest, err := http.NewRequestWithContext(context.Background(), http.MethodGet, baseURL+"/metrics", nil)
	if err != nil {
		t.Fatalf("create public /metrics request: %v", err)
	}
	publicMetricsRequest.Header.Set(constants.HeaderEndpointAPIUserInfo, userInfo)
	publicMetricsResponse, err := client.Do(publicMetricsRequest)
	if err != nil {
		t.Fatalf("GET public /metrics: %v", err)
	}
	publicMetricsResponse.Body.Close()
	if publicMetricsResponse.StatusCode != http.StatusNotFound && publicMetricsResponse.StatusCode != http.StatusMethodNotAllowed {
		t.Errorf("GET public /metrics = %d, want 404/405 (authenticated probe: the route must not exist, not an authn rejection)",
			publicMetricsResponse.StatusCode)
	}
}
