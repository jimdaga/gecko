package main

import (
	"os"
	"os/exec"
	"regexp"
	"strings"
	"testing"
)

// keepFilterRegex is the exact metricRelabeling keep-filter regex shipped in
// templates/podmonitoring.yaml. Prometheus relabel regexes are fully
// anchored (compiled as ^(?s:<regex>)$ in prometheus/model/relabel), so the
// trailing .* is required for prefix matching: a bare ^(...) alternation
// would keep only series whose entire name is exactly one of the prefixes —
// no real series — and drop everything in production. The authn/authz
// attempt counters are kept by exact name instead: broadening them to a
// prefix would also collect the username-labeled
// authenticated_user_requests and the auth duration histograms. The filter
// only executes inside the GMP collector, so its coverage is pinned here
// (SCRA-03, research Pitfall 3).
const keepFilterRegex = `^(?:(apiserver_|gecko_|replication_|go_|process_).*|authentication_attempts|authorization_attempts_total)$`

// helmTemplateAll renders the full chart (no --show-only) with the same base
// settings as helmTemplateOutput, returning Helm's exact bytes. Needed for
// disabled-gate assertions: helm template --show-only exits 1 with "could
// not find template" when a values-gated template renders no documents, so
// absence must be asserted against the complete render.
func helmTemplateAll(t *testing.T, sets []string) string {
	t.Helper()
	helm := os.Getenv("HELM_BIN")
	if helm == "" {
		t.Skip("set HELM_BIN to run the local Helm packaging integration check")
	}
	args := []string{"template", "wif-phase1", wifChartPath,
		"--set", "gateway.enabled=false",
		"--set", "esp.enabled=false",
		"--set", "publicApi.bindAddress=0.0.0.0",
	}
	for _, set := range sets {
		args = append(args, "--set", set)
	}
	cmd := exec.CommandContext(t.Context(), helm, args...)
	data, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("Helm render: %v: %s", err, data)
	}
	return string(data)
}

// The values-gated GMP PodMonitoring renders the collection contract for the
// private https port: the named container port, https scheme, TLS
// skip-verify, and the keep filter. Disabled by default (the
// monitoring.googleapis.com/v1 CRD ships with the GMP operator — absent on
// local/dev clusters where applying the CR would fail the install), so
// clusters without the GMP operator are unaffected.
func TestPodMonitoringHelm(t *testing.T) {
	baseSets := []string{
		"spanner.enabled=true",
		"spanner.projectId=test-project",
		"spanner.instanceId=test-instance",
		"image.tag=deadbee",
	}

	enabled := helmTemplateOutput(t, wifChartPath, append(baseSets, "podMonitoring.enabled=true"), "templates/podmonitoring.yaml")
	for _, substr := range []string{
		"kind: PodMonitoring",
		"monitoring.googleapis.com/v1",
		"port: https",
		"scheme: https",
		"insecureSkipVerify: true",
		"action: keep",
		"sourceLabels: [__name__]",
	} {
		if !strings.Contains(enabled, substr) {
			t.Fatalf("enabled PodMonitoring render is missing %q", substr)
		}
	}
	if !strings.Contains(enabled, "wif-phase1-platform-api-server") {
		t.Fatal("enabled PodMonitoring render is missing the release fullname")
	}

	disabled := helmTemplateAll(t, append(baseSets, "podMonitoring.enabled=false"))
	if strings.Contains(disabled, "kind: PodMonitoring") {
		t.Fatal("podMonitoring.enabled=false must render no PodMonitoring")
	}
}

// The chart pins --private-metrics-always-allow unconditionally like its
// sibling default-on flags: the flag has a Go-side default, so a typo'd
// values key falls back to default true and the endpoint stays scrapeable,
// never silently off (the Phase-1 T-01-06 rationale).
func TestPrivateMetricsAlwaysAllowHelm(t *testing.T) {
	baseSets := []string{
		"spanner.enabled=true",
		"spanner.projectId=test-project",
		"spanner.instanceId=test-instance",
		"image.tag=deadbee",
	}

	// A default chart install exposes nothing anonymously and passes no
	// arg at all: installs on images predating the flag keep booting (the
	// Go default is false).
	defaultRender := helmTemplateOutput(t, wifChartPath, baseSets, "templates/deployment.yaml")
	if strings.Contains(defaultRender, "--private-metrics-always-allow") {
		t.Fatal("default deployment render must not pass --private-metrics-always-allow (Go default false)")
	}

	// Enabling GMP collection implies the exemption: the shipped
	// PodMonitoring scrapes without credentials and cannot function
	// behind authenticated-only access.
	withCollection := helmTemplateOutput(t, wifChartPath, append(baseSets, "podMonitoring.enabled=true"), "templates/deployment.yaml")
	if !strings.Contains(withCollection, "- --private-metrics-always-allow=true") {
		t.Fatal("podMonitoring.enabled=true did not render - --private-metrics-always-allow=true")
	}

	// Explicit opt-in still works without collection.
	explicit := helmTemplateOutput(t, wifChartPath, append(baseSets, "privateApi.metrics.alwaysAllow=true"), "templates/deployment.yaml")
	if !strings.Contains(explicit, "- --private-metrics-always-allow=true") {
		t.Fatal("privateApi.metrics.alwaysAllow=true did not render - --private-metrics-always-allow=true")
	}

	// Collection wins over an explicit false: enabling PodMonitoring with
	// alwaysAllow=false would deploy a collector that cannot scrape.
	collectionWins := helmTemplateOutput(t, wifChartPath, append(baseSets, "podMonitoring.enabled=true", "privateApi.metrics.alwaysAllow=false"), "templates/deployment.yaml")
	if !strings.Contains(collectionWins, "- --private-metrics-always-allow=true") {
		t.Fatal("podMonitoring.enabled=true with alwaysAllow=false did not render - --private-metrics-always-allow=true")
	}
}

// The keep-filter regex must keep every series family intended for GMP
// collection — the operational families plus the auth probing counters —
// and reject the rest (SCRA-03 "not dropped by metric filters"). The
// regex-coverage assertions are plain Go and always run; the render
// cross-check additionally pins the shipped manifest to the tested
// constant when HELM_BIN is available.
func TestKeepFilterRegex(t *testing.T) {
	re := regexp.MustCompile(keepFilterRegex)
	for _, series := range []string{
		"apiserver_request_total",
		"apiserver_request_duration_seconds",
		"gecko_apiserver_requests_total",
		"gecko_storage_changestream_oldest_checkpoint_timestamp_seconds",
		"replication_readonly_write_rejections_total",
		"go_goroutines",
		"process_resident_memory_bytes",
		// Probing signals for the anonymous endpoint: the authn/authz
		// attempt counters (apiserver v0.37 registers the authn counter
		// without the _total suffix).
		"authentication_attempts",
		"authorization_attempts_total",
	} {
		if !re.MatchString(series) {
			t.Fatalf("keep filter regex %q drops required series %q", keepFilterRegex, series)
		}
	}
	for _, decoy := range []string{
		"kube_state_metrics_labels_total",
		"prometheus_http_requests_total",
		// Username-labeled auth series must stay out of Cloud Monitoring;
		// together with the duration histograms it also pins that the two
		// auth counters above are exact matches, not prefixes.
		"authenticated_user_requests",
		"authentication_duration_seconds",
		"authorization_duration_seconds",
	} {
		if re.MatchString(decoy) {
			t.Fatalf("keep filter regex %q keeps excluded series %q", keepFilterRegex, decoy)
		}
	}

	render := helmTemplateOutput(t, wifChartPath, []string{"podMonitoring.enabled=true"}, "templates/podmonitoring.yaml")
	if !strings.Contains(render, "regex: "+keepFilterRegex) {
		t.Fatal("enabled PodMonitoring render does not pin the tested keep-filter regex")
	}
}

// TestMetricsFlagsRequireCompatibleImage pins the chart's image-compat
// gate: opting into either metrics flag while keeping the pinned default
// image (0ea5e7c, which predates the flags) must fail the render loudly
// instead of crashlooping the server on an unknown flag, while the same
// opt-in with an image override renders fine.
func TestMetricsFlagsRequireCompatibleImage(t *testing.T) {
	helm := os.Getenv("HELM_BIN")
	if helm == "" {
		t.Skip("set HELM_BIN to run the local Helm packaging integration check")
	}
	base := []string{
		"spanner.enabled=true",
		"spanner.projectId=test-project",
		"spanner.instanceId=test-instance",
		// Deliberately NO image.tag override: the pinned default applies.
	}
	runHelm := func(sets []string) (string, error) {
		args := []string{"template", "wif-phase1", wifChartPath,
			"--set", "gateway.enabled=false",
			"--set", "esp.enabled=false",
			"--set", "publicApi.bindAddress=0.0.0.0",
		}
		for _, set := range sets {
			args = append(args, "--set", set)
		}
		out, err := exec.CommandContext(t.Context(), helm, args...).CombinedOutput()
		return string(out), err
	}

	for _, tc := range []struct {
		name string
		sets []string
	}{
		{"podMonitoring on default image", []string{"podMonitoring.enabled=true"}},
		{"alwaysAllow on default image", []string{"privateApi.metrics.alwaysAllow=true"}},
		{"public metrics disabled on default image", []string{"publicApi.metrics.enabled=false"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			output, err := runHelm(append(base, tc.sets...))
			if err == nil {
				t.Fatalf("render succeeded on the pinned default image; want a loud failure:\n%s", output)
			}
			if !strings.Contains(output, "require an image built with the metrics flags") {
				t.Fatalf("render failed without the image-compat message:\n%s", output)
			}
		})
	}

	t.Run("override renders fine", func(t *testing.T) {
		output, err := runHelm(append(base, "podMonitoring.enabled=true", "image.tag=deadbee"))
		if err != nil {
			t.Fatalf("render with image override failed: %v:\n%s", err, output)
		}
		if !strings.Contains(output, "- --private-metrics-always-allow=true") {
			t.Fatal("override render missing - --private-metrics-always-allow=true")
		}
	})
}
