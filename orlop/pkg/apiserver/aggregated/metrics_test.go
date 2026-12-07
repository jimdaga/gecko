package aggregated

import (
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"

	testv1 "github.com/openshift-online/gecko/orlop/apis/private/test/v1"
)

// The tests in this file pin the SCRA-01 authorization semantics of the
// AllowUnauthenticatedMetrics config: an anonymous HTTPS scrape of /metrics
// through the real delegated authn/authz chain is allowed only when the
// field is set, while anonymous resource requests stay denied and the
// existing always-allow health paths keep working.
//
// No t.Parallel(): the harness boots real servers and legacyregistry is
// process-global.

// TestMetricsAnonymousScrapeAllowed proves the tracer slice end-to-end:
// with AllowUnauthenticatedMetrics on and delegated authn/authz active
// (DisableAuth false, no kubeconfig — outside a cluster the delegating
// authenticator continues with anonymous-only authentication and the
// authorization union degrades to privileged-groups + path authorizers),
// a credential-less GET /metrics returns 200 with a real Prometheus
// exposition. The same anonymous client is still denied on resource
// paths, and the pre-existing always-allow health paths keep working
// through the delegated chain.
func TestMetricsAnonymousScrapeAllowed(t *testing.T) {
	env := setupIntegrationTestWithConfig(t, func(c *Config) {
		c.DisableAuth = false
		c.AllowUnauthenticatedMetrics = true
	})

	resp, err := env.client.Get(env.url("/metrics"))
	if err != nil {
		t.Fatalf("anonymous GET /metrics failed: %v", err)
	}
	body, err := io.ReadAll(resp.Body)
	resp.Body.Close()
	if err != nil {
		t.Fatalf("read /metrics body: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("anonymous GET /metrics = %d, want %d: %s", resp.StatusCode, http.StatusOK, string(body))
	}
	exposition := string(body)
	for _, want := range []string{
		"go_goroutines",
		"process_resident_memory_bytes",
	} {
		if !strings.Contains(exposition, want) {
			t.Errorf("anonymous /metrics exposition missing %q", want)
		}
	}

	// Regression guard: the existing always-allow paths keep working
	// through the delegated chain.
	healthResp, err := env.client.Get(env.url("/readyz"))
	if err != nil {
		t.Fatalf("anonymous GET /readyz failed: %v", err)
	}
	healthResp.Body.Close()
	if healthResp.StatusCode != http.StatusOK {
		t.Errorf("anonymous GET /readyz = %d, want %d", healthResp.StatusCode, http.StatusOK)
	}

	// The authorization exemption is exactly the /metrics non-resource
	// path: anonymous resource requests must stay denied.
	resourcePath := fmt.Sprintf("/apis/%s/%s/namespaces/default/objects",
		testv1.GroupVersion.Group, testv1.GroupVersion.Version)
	resourceResp, err := env.client.Get(env.url(resourcePath))
	if err != nil {
		t.Fatalf("anonymous GET %s failed: %v", resourcePath, err)
	}
	resourceResp.Body.Close()
	if resourceResp.StatusCode >= 200 && resourceResp.StatusCode < 300 {
		t.Errorf("anonymous GET %s = %d, want a status outside 200-299", resourcePath, resourceResp.StatusCode)
	}

	// Regression guard for the read-only endpoint: the generic API server
	// installs the reset-capable handler at /metrics when profiling is
	// enabled (its default), whose DELETE method resets registered
	// metrics. The authorization-exempt endpoint must serve scraping
	// only — an anonymous DELETE must be rejected and leave the
	// exposition intact.
	deleteResp, err := doRequest(env.client, http.MethodDelete, env.url("/metrics"), nil)
	if err != nil {
		t.Fatalf("anonymous DELETE /metrics failed: %v", err)
	}
	deleteResp.Body.Close()
	if deleteResp.StatusCode != http.StatusMethodNotAllowed {
		t.Errorf("anonymous DELETE /metrics = %d, want %d (read-only endpoint)", deleteResp.StatusCode, http.StatusMethodNotAllowed)
	}
	afterDelete, err := env.client.Get(env.url("/metrics"))
	if err != nil {
		t.Fatalf("anonymous GET /metrics after DELETE failed: %v", err)
	}
	afterBody, err := io.ReadAll(afterDelete.Body)
	afterDelete.Body.Close()
	if err != nil {
		t.Fatalf("read /metrics body after DELETE: %v", err)
	}
	if afterDelete.StatusCode != http.StatusOK {
		t.Fatalf("anonymous GET /metrics after DELETE = %d, want %d", afterDelete.StatusCode, http.StatusOK)
	}
	for _, want := range []string{"go_goroutines", "process_resident_memory_bytes"} {
		if !strings.Contains(string(afterBody), want) {
			t.Errorf("/metrics exposition after DELETE missing %q (metrics must not be reset)", want)
		}
	}
}

// TestMetricsAnonymousScrapeDisabled pins the gate: without the new field
// the anonymous /metrics request stays behind the delegated authorizer.
func TestMetricsAnonymousScrapeDisabled(t *testing.T) {
	env := setupIntegrationTestWithConfig(t, func(c *Config) {
		c.DisableAuth = false
	})

	resp, err := env.client.Get(env.url("/metrics"))
	if err != nil {
		t.Fatalf("anonymous GET /metrics failed: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		t.Errorf("anonymous GET /metrics = %d, want a status outside 200-299", resp.StatusCode)
	}
}

// TestMetricsAPIServerSeriesServed proves the SCRA-03 framework-level half:
// after a resource request reaches the instrumented route, the /metrics
// exposition contains the GenericAPIServer request series. This variant
// keeps the harness-default DisableAuth so the resource request reaches
// the handlers — a denied request never reaches the instrumented route
// and records nothing.
func TestMetricsAPIServerSeriesServed(t *testing.T) {
	env := setupIntegrationTestWithConfig(t, func(c *Config) {
		c.AllowUnauthenticatedMetrics = true
	})

	resourcePath := fmt.Sprintf("/apis/%s/%s/namespaces/default/objects",
		testv1.GroupVersion.Group, testv1.GroupVersion.Version)
	resourceResp, err := env.client.Get(env.url(resourcePath))
	if err != nil {
		t.Fatalf("GET %s failed: %v", resourcePath, err)
	}
	resourceResp.Body.Close()
	if resourceResp.StatusCode != http.StatusOK {
		t.Fatalf("GET %s = %d, want %d", resourcePath, resourceResp.StatusCode, http.StatusOK)
	}

	resp, err := env.client.Get(env.url("/metrics"))
	if err != nil {
		t.Fatalf("GET /metrics failed: %v", err)
	}
	body, err := io.ReadAll(resp.Body)
	resp.Body.Close()
	if err != nil {
		t.Fatalf("read /metrics body: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /metrics = %d, want %d: %s", resp.StatusCode, http.StatusOK, string(body))
	}
	exposition := string(body)
	for _, want := range []string{
		"apiserver_request_total{",
		"apiserver_request_duration_seconds",
	} {
		if !strings.Contains(exposition, want) {
			t.Errorf("/metrics exposition missing %q", want)
		}
	}
}
