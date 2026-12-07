package publicmetrics

import (
	"github.com/openshift-online/gecko/orlop/pkg/apiserver/types"
)

// buildResourcePatterns derives the path-label allowlist from the same
// []types.ResourceInfo the public router builds its routes from. It mirrors
// the route shapes orlop registers in setupConvertingRouter
// (orlop/pkg/apiserver/router.go): cluster-scoped resources get collection
// and item routes directly under the group-version path; namespaced resources
// get a cross-namespace list route plus collection and item routes under
// /namespaces/{namespace}; and a nested child additionally gets collection
// and item routes under its parent's {parentID} path — the parent parameter
// is {parentID}, not {name}. No raw request URI, namespace, or resource name
// can become a label value: the allowlist holds only these fixed patterns,
// and resolveBucket falls back to /other for everything else.
//
// Keep this builder in sync with the routes orlop registers; buckets_test.go
// pins the derived set so route changes fail loudly.
func buildResourcePatterns(resources []types.ResourceInfo) map[string]struct{} {
	patterns := make(map[string]struct{})
	for _, resource := range resources {
		apiPath := "/apis/" + resource.GVK.Group + "/" + resource.GVK.Version
		// The collection route. For a cluster-scoped resource this is the
		// collection; for a namespaced resource it is the cross-namespace
		// list — the same pattern string either way.
		patterns[apiPath+"/"+resource.Plural] = struct{}{}
		if !resource.Namespaced {
			patterns[apiPath+"/"+resource.Plural+"/{name}"] = struct{}{}
			continue
		}
		namespaced := apiPath + "/namespaces/{namespace}/" + resource.Plural
		patterns[namespaced] = struct{}{}
		patterns[namespaced+"/{name}"] = struct{}{}
		if resource.ParentResource != nil {
			nested := apiPath + "/namespaces/{namespace}/" + resource.ParentResource.Plural + "/{parentID}/" + resource.Plural
			patterns[nested] = struct{}{}
			patterns[nested+"/{name}"] = struct{}{}
		}
	}
	return patterns
}
