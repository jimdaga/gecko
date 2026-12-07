package main

import (
	"strings"
	"testing"
)

// The chart pins --public-api-metrics unconditionally like its sibling
// default-on flags: the flag has a Go-side default, and the explicit arg
// turns publicApi.metrics.enabled into the deployment-config kill switch
// for the gecko_apiserver_* series (D-07).
func TestPublicMetricsFlagHelm(t *testing.T) {
	baseSets := []string{
		"spanner.enabled=true",
		"spanner.projectId=test-project",
		"spanner.instanceId=test-instance",
		"image.tag=deadbee",
	}

	defaultRender := helmTemplateOutput(t, wifChartPath, baseSets, "templates/deployment.yaml")
	if !strings.Contains(defaultRender, "- --public-api-metrics=true") {
		t.Fatal("default deployment render is missing - --public-api-metrics=true")
	}

	disabled := helmTemplateOutput(t, wifChartPath, append(baseSets, "publicApi.metrics.enabled=false"), "templates/deployment.yaml")
	if !strings.Contains(disabled, "- --public-api-metrics=false") {
		t.Fatal("publicApi.metrics.enabled=false did not render - --public-api-metrics=false")
	}
	if strings.Contains(disabled, "- --public-api-metrics=true") {
		t.Fatal("publicApi.metrics.enabled=false still renders - --public-api-metrics=true")
	}
}
