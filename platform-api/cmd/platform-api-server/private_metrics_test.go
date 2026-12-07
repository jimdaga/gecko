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
	"github.com/openshift-online/gecko/orlop/pkg/apiserver/storage"
	"github.com/openshift-online/gecko/orlop/pkg/apiserver/storage/memory"

	"k8s.io/apimachinery/pkg/runtime"
	runtimeschema "k8s.io/apimachinery/pkg/runtime/schema"
)

// The tests in this file pin the SCRA-01 production wiring on the full
// server: the private /metrics endpoint is anonymously scrapeable through
// the real delegated authn/authz chain when AllowUnauthenticatedMetrics is
// on, denied when it is off, and the GenericAPIServer request series
// (SCRA-03) are served on the same endpoint.
//
// No t.Parallel(): legacyregistry is process-global state shared with the
// Phase 1 tests in this package.

// startPrivateMetricsTestServer boots the full production server with the
// public API disabled and the given private auth settings, waits for the
// private /healthz readiness path (always-allow, so it answers through the
// delegated chain — replacing waitForPublicAPITestServer, which polls the
// disabled public surface), and returns the https base URL of the private
// surface together with an insecure scrape client.
func startPrivateMetricsTestServer(t *testing.T, disableAuth, allowUnauthMetrics bool) (string, *http.Client) {
	t.Helper()

	privatePort := freePublicAPITestPort(t)

	server, err := apiserver.New(apiserver.Options{
		Address: "127.0.0.1",
		Private: apiserver.PrivateAPIOptions{
			Port:      privatePort,
			Scheme:    getPrivateScheme(),
			Resources: getPrivateResources(),
			// DisableAuth false runs the real delegated authn/authz chain:
			// with no kubeconfig the authenticator continues with
			// anonymous-only authentication and requests authenticate as
			// system:anonymous — the exact production shape the anonymous
			// scrape depends on.
			DisableAuth: disableAuth,
			// The field under test: appends /metrics to the delegated
			// authorization always-allow paths.
			AllowUnauthenticatedMetrics: allowUnauthMetrics,
		},
		Public: apiserver.PublicAPIOptions{
			// The public surface is not under test here; Phase 1's
			// TestPublicMetricsServedOnPrivateEndpointOnly pins it.
			Enable: false,
		},
		StorageFactory: func(resourceType string, scheme *runtime.Scheme, gvk runtimeschema.GroupVersionKind) (storage.ResourceStore, error) {
			return memory.NewMemoryStore(resourceType, scheme, gvk), nil
		},
		Logger: logr.Discard(),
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

	// The private surface auto-generates a self-signed loopback cert, so
	// the scrape skips TLS verification (the Phase 1 test pattern).
	insecureClient := &http.Client{
		Timeout:   5 * time.Second,
		Transport: &http.Transport{TLSClientConfig: &tls.Config{InsecureSkipVerify: true}},
	}
	t.Cleanup(insecureClient.CloseIdleConnections)

	baseURL := fmt.Sprintf("https://127.0.0.1:%d", privatePort)
	healthzReq, err := http.NewRequestWithContext(t.Context(), http.MethodGet, baseURL+"/healthz", nil)
	if err != nil {
		t.Fatalf("build /healthz readiness request: %v", err)
	}
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		select {
		case <-runDone:
			t.Fatalf("API server stopped before becoming ready: %v", runErr)
		default:
		}
		resp, err := insecureClient.Do(healthzReq)
		if err == nil {
			resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return baseURL, insecureClient
			}
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("private API server at %s did not become ready", baseURL)
	return "", nil
}

// privateMetricsGet issues a credential-less GET and returns the status
// code with the response body.
func privateMetricsGet(t *testing.T, client *http.Client, url string) (int, string) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, url, nil)
	if err != nil {
		t.Fatalf("build GET %s: %v", url, err)
	}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("GET %s: %v", url, err)
	}
	body, err := io.ReadAll(resp.Body)
	resp.Body.Close()
	if err != nil {
		t.Fatalf("read response from %s: %v", url, err)
	}
	return resp.StatusCode, string(body)
}

// TestPrivateMetricsAnonymousScrape proves the SCRA-01 slice on the full
// production server: with AllowUnauthenticatedMetrics on and delegated
// authn/authz active, a credential-less HTTPS scrape of the private
// /metrics endpoint returns 200 with a real Prometheus exposition, while
// the same anonymous client is still denied on private resource paths —
// the exemption is exactly the /metrics non-resource path.
func TestPrivateMetricsAnonymousScrape(t *testing.T) {
	baseURL, client := startPrivateMetricsTestServer(t, false, true)

	status, body := privateMetricsGet(t, client, baseURL+"/metrics")
	if status != http.StatusOK {
		t.Fatalf("anonymous GET /metrics = %d, want %d: %s", status, http.StatusOK, body)
	}
	for _, want := range []string{
		"go_goroutines",
		"process_resident_memory_bytes",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("anonymous /metrics exposition missing %q", want)
		}
	}

	// Resource requests still require authorization in the production
	// wiring.
	resourceStatus, _ := privateMetricsGet(t, client, baseURL+"/apis/gcp.managed.openshift.io/v1/clusters")
	if resourceStatus >= 200 && resourceStatus < 300 {
		t.Errorf("anonymous GET /apis/gcp.managed.openshift.io/v1/clusters = %d, want a status outside 200-299", resourceStatus)
	}
}

// TestPrivateMetricsAnonymousScrapeDisabled pins the kill switch: with the
// option off, the path authorizer returns NoOpinion for /metrics and the
// authorization union denies the anonymous scrape.
func TestPrivateMetricsAnonymousScrapeDisabled(t *testing.T) {
	baseURL, client := startPrivateMetricsTestServer(t, false, false)

	status, _ := privateMetricsGet(t, client, baseURL+"/metrics")
	if status >= 200 && status < 300 {
		t.Errorf("anonymous GET /metrics = %d, want a status outside 200-299", status)
	}
}

// TestPrivateMetricsAPIServerSeries proves the SCRA-03 half on the
// production server: after a private resource request reaches the
// instrumented route, the /metrics exposition contains the
// GenericAPIServer request series. This variant keeps the Phase 1
// DisableAuth shortcut so the resource request reaches the handlers — a
// denied request never reaches the instrumented route and records
// nothing. gecko_apiserver_* is deliberately not asserted here: the public
// surface is disabled and Phase 1's TestPublicMetricsServedOnPrivateEndpointOnly
// already pins the golden signals on this endpoint.
func TestPrivateMetricsAPIServerSeries(t *testing.T) {
	baseURL, client := startPrivateMetricsTestServer(t, true, false)

	status, body := privateMetricsGet(t, client, baseURL+"/apis/gcp.managed.openshift.io/v1/clusters")
	if status != http.StatusOK {
		t.Fatalf("GET /apis/gcp.managed.openshift.io/v1/clusters = %d, want %d: %s", status, http.StatusOK, body)
	}

	status, body = privateMetricsGet(t, client, baseURL+"/metrics")
	if status != http.StatusOK {
		t.Fatalf("GET /metrics = %d, want %d: %s", status, http.StatusOK, body)
	}
	for _, want := range []string{
		"apiserver_request_total{",
		"apiserver_request_duration_seconds",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("/metrics exposition missing %q", want)
		}
	}
}
