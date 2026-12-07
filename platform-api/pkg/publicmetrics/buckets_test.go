package publicmetrics

import (
	"sort"
	"testing"

	"github.com/openshift-online/gecko/orlop/pkg/apiserver/types"
	publicv1 "github.com/openshift-online/gecko/platform-api/api/public/v1"

	"k8s.io/apimachinery/pkg/runtime/schema"
)

// sortedPatterns returns the allowlist as a sorted slice so tests can assert
// exact sets.
func sortedPatterns(patterns map[string]struct{}) []string {
	keys := make([]string, 0, len(patterns))
	for pattern := range patterns {
		keys = append(keys, pattern)
	}
	sort.Strings(keys)
	return keys
}

// assertExactSet fails with a per-element diff unless got equals want as
// sorted sets.
func assertExactSet(t *testing.T, got, want []string) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("derived %d patterns, want %d:\ngot:  %v\nwant: %v", len(got), len(want), got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("pattern[%d] = %q, want %q", i, got[i], want[i])
		}
	}
}

// TestBuckets_ExactPatternSet pins the allowlist derived from the configured
// public resource list (APIS-04, D-02): if a resource is added, removed, or
// reshaped, this test fails until the bucket set is deliberately updated.
func TestBuckets_ExactPatternSet(t *testing.T) {
	resources := publicv1.GetResourceInfos()
	// getPublicResources lives in package main (cmd/platform-api-server/
	// resources.go) and cannot be imported here; carry the same NodePool
	// parent wiring inline.
	for i := range resources {
		if resources[i].GVK.Kind == "NodePool" {
			resources[i].ParentResource = &types.ParentResourceInfo{Plural: "clusters"}
		}
	}

	want := []string{
		// 8 cluster-scoped patterns (channels, platformroles, versions,
		// wifconfigtemplates — collection and /{name}).
		"/apis/gcp.managed.openshift.io/v1/channels",
		"/apis/gcp.managed.openshift.io/v1/channels/{name}",
		"/apis/gcp.managed.openshift.io/v1/platformroles",
		"/apis/gcp.managed.openshift.io/v1/platformroles/{name}",
		"/apis/gcp.managed.openshift.io/v1/versions",
		"/apis/gcp.managed.openshift.io/v1/versions/{name}",
		"/apis/gcp.managed.openshift.io/v1/wifconfigtemplates",
		"/apis/gcp.managed.openshift.io/v1/wifconfigtemplates/{name}",

		// 12 namespaced patterns (clusters, nodepools, roles, rolebindings —
		// cross-namespace collection, namespaced collection, and namespaced
		// /{name}).
		"/apis/gcp.managed.openshift.io/v1/clusters",
		"/apis/gcp.managed.openshift.io/v1/namespaces/{namespace}/clusters",
		"/apis/gcp.managed.openshift.io/v1/namespaces/{namespace}/clusters/{name}",
		"/apis/gcp.managed.openshift.io/v1/nodepools",
		"/apis/gcp.managed.openshift.io/v1/namespaces/{namespace}/nodepools",
		"/apis/gcp.managed.openshift.io/v1/namespaces/{namespace}/nodepools/{name}",
		"/apis/gcp.managed.openshift.io/v1/roles",
		"/apis/gcp.managed.openshift.io/v1/namespaces/{namespace}/roles",
		"/apis/gcp.managed.openshift.io/v1/namespaces/{namespace}/roles/{name}",
		"/apis/gcp.managed.openshift.io/v1/rolebindings",
		"/apis/gcp.managed.openshift.io/v1/namespaces/{namespace}/rolebindings",
		"/apis/gcp.managed.openshift.io/v1/namespaces/{namespace}/rolebindings/{name}",

		// 2 nested NodePool-under-Cluster patterns (the parent parameter is
		// {parentID}, not {name}).
		"/apis/gcp.managed.openshift.io/v1/namespaces/{namespace}/clusters/{parentID}/nodepools",
		"/apis/gcp.managed.openshift.io/v1/namespaces/{namespace}/clusters/{parentID}/nodepools/{name}",
	}
	sort.Strings(want)
	assertExactSet(t, sortedPatterns(buildResourcePatterns(resources)), want)
}

// TestBuckets_NestedParentPatterns proves the derivation rule independently
// of the real registry with a synthetic fixture: a namespaced Widget nested
// under parent plural "clusters" and a cluster-scoped GlobalWidget, both
// group "example.io" version "v1". The derived set must contain exactly the
// direct, namespaced, and nested {parentID} forms.
func TestBuckets_NestedParentPatterns(t *testing.T) {
	resources := []types.ResourceInfo{
		{GVK: schema.GroupVersionKind{Group: "example.io", Version: "v1", Kind: "Widget"}, Plural: "widgets", Namespaced: true, ParentResource: &types.ParentResourceInfo{Plural: "clusters"}},
		{GVK: schema.GroupVersionKind{Group: "example.io", Version: "v1", Kind: "GlobalWidget"}, Plural: "globalwidgets"},
	}

	want := []string{
		// Widget — direct cross-namespace collection, namespaced collection
		// and item, nested parent collection and item.
		"/apis/example.io/v1/widgets",
		"/apis/example.io/v1/namespaces/{namespace}/widgets",
		"/apis/example.io/v1/namespaces/{namespace}/widgets/{name}",
		"/apis/example.io/v1/namespaces/{namespace}/clusters/{parentID}/widgets",
		"/apis/example.io/v1/namespaces/{namespace}/clusters/{parentID}/widgets/{name}",
		// GlobalWidget — cluster-scoped collection and item.
		"/apis/example.io/v1/globalwidgets",
		"/apis/example.io/v1/globalwidgets/{name}",
	}
	sort.Strings(want)
	assertExactSet(t, sortedPatterns(buildResourcePatterns(resources)), want)
}
