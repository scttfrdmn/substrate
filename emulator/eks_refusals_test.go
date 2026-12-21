package emulator_test

import (
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestEKS_ChildRefusals pins the member checks of node groups, add-ons, identity provider configs,
// access entries and access policies, one request each.
func TestEKS_ChildRefusals(t *testing.T) {
	t.Parallel()
	e := newEKSEnv(t)
	e.apiCluster("rc")
	e.ok("POST", "/clusters/rc/node-groups", e.nodegroupBody("ng", nil))
	e.ok("POST", "/clusters/rc/access-entries", map[string]any{"principalArn": "arn:aws:iam::123456789012:role/dev"})
	node := "arn:aws:iam::123456789012:role/self-managed"
	e.ok("POST", "/clusters/rc/access-entries", map[string]any{"principalArn": node, "type": "EC2_LINUX"})
	dev := eksEntryPath("rc", "arn:aws:iam::123456789012:role/dev")

	cases := []struct {
		name, method, path string
		body               map[string]any
		code               string
	}{
		{"a node group with no name", "POST", "/clusters/rc/node-groups", e.nodegroupBody("", nil), "InvalidParameterException"},
		{"a negative minSize", "POST", "/clusters/rc/node-groups", e.nodegroupBody("neg", map[string]any{
			"scalingConfig": map[string]any{"minSize": -1, "maxSize": 2, "desiredSize": 1}}), "InvalidParameterException"},
		{"a taint with no key", "POST", "/clusters/rc/node-groups", e.nodegroupBody("taint", map[string]any{
			"taints": []any{map[string]any{"effect": "NO_SCHEDULE"}}}), "InvalidParameterException"},
		{"maxUnavailable 0", "POST", "/clusters/rc/node-groups", e.nodegroupBody("upd", map[string]any{
			"updateConfig": map[string]any{"maxUnavailable": 0}}), "InvalidParameterException"},
		{"a launch template with neither id nor name", "POST", "/clusters/rc/node-groups", e.nodegroupBody("lt", map[string]any{
			"launchTemplate": map[string]any{"version": "1"}}), "InvalidParameterException"},
		{"an add-on with no name", "POST", "/clusters/rc/addons", map[string]any{}, "InvalidParameterException"},
		{"an OIDC config with no oidc", "POST", "/clusters/rc/identity-provider-configs/associate", map[string]any{}, "InvalidParameterException"},
		{"an OIDC config with no client", "POST", "/clusters/rc/identity-provider-configs/associate", map[string]any{
			"oidc": map[string]any{"identityProviderConfigName": "x", "issuerUrl": "https://idp.example.com"}}, "InvalidParameterException"},
		{"a config reference with no name", "POST", "/clusters/rc/identity-provider-configs/describe", map[string]any{
			"identityProviderConfig": map[string]any{"type": "oidc"}}, "InvalidParameterException"},
		{"an access entry with no principal", "POST", "/clusters/rc/access-entries", map[string]any{}, "InvalidParameterException"},
		{"a username on a node entry", "POST", "/clusters/rc/access-entries", map[string]any{
			"principalArn": "arn:aws:iam::123456789012:role/other", "type": "EC2_LINUX", "username": "me"}, "InvalidParameterException"},
		{"a policy association with no policy", "POST", dev + "/access-policies", map[string]any{
			"accessScope": map[string]any{"type": "cluster"}}, "InvalidParameterException"},
		{"a policy association with no scope", "POST", dev + "/access-policies", map[string]any{
			"policyArn": "arn:aws:eks::aws:cluster-access-policy/AmazonEKSViewPolicy"}, "InvalidParameterException"},
		{"an unknown scope type", "POST", dev + "/access-policies", map[string]any{
			"policyArn":   "arn:aws:eks::aws:cluster-access-policy/AmazonEKSViewPolicy",
			"accessScope": map[string]any{"type": "account"}}, "InvalidParameterException"},
		{"a cluster scope naming namespaces", "POST", dev + "/access-policies", map[string]any{
			"policyArn":   "arn:aws:eks::aws:cluster-access-policy/AmazonEKSViewPolicy",
			"accessScope": map[string]any{"type": "cluster", "namespaces": []string{"a"}}}, "InvalidParameterException"},
		{"a policy on a node entry", "POST", eksEntryPath("rc", node) + "/access-policies", map[string]any{
			"policyArn":   "arn:aws:eks::aws:cluster-access-policy/AmazonEKSViewPolicy",
			"accessScope": map[string]any{"type": "cluster"}}, "InvalidRequestException"},
		{"an add-on role that is not a role", "POST", "/clusters/rc/addons", map[string]any{
			"addonName": "vpc-cni", "serviceAccountRoleArn": "not-an-arn"}, "InvalidParameterException"},
	}
	for _, tc := range cases {
		got, out, raw := e.call(tc.method, tc.path, tc.body)
		assert.Equal(t, 400, got, "%s: %s", tc.name, raw)
		assert.True(t, strings.HasPrefix(fmt.Sprint(out["__type"]), tc.code), "%s: %s", tc.name, raw)
	}
}

// TestEKS_NodegroupUpdatesEditInPlace exercises UpdateNodegroupConfig's merges: labels added to a
// group with none and removed, a taint replaced by key and effect, the percentage update strategy,
// and the echoed repair config; then UpdateNodegroupVersion moving the group to a template version.
func TestEKS_NodegroupUpdatesEditInPlace(t *testing.T) {
	t.Parallel()
	e := newEKSEnv(t)
	e.cluster("edit", nil)
	var lt struct {
		ID string `xml:"launchTemplate>launchTemplateId"`
	}
	e.ec2XML("CreateLaunchTemplate", map[string]string{"LaunchTemplateName": "edit-nodes",
		"LaunchTemplateData.InstanceType": "m5.large"}, &lt)
	e.ec2XML("CreateLaunchTemplateVersion", map[string]string{"LaunchTemplateName": "edit-nodes",
		"LaunchTemplateData.InstanceType": "m5.xlarge"}, nil)
	e.ok("POST", "/clusters/edit/node-groups", e.nodegroupBody("ng", map[string]any{
		"launchTemplate": map[string]any{"name": "edit-nodes", "version": "1"},
		"taints":         []any{map[string]any{"key": "gpu", "value": "a", "effect": "NO_SCHEDULE"}}}))

	update := e.ok("POST", "/clusters/edit/node-groups/ng/update-config", map[string]any{
		"labels": map[string]any{"addOrUpdateLabels": map[string]string{"tier": "web", "zone": "a"}},
	})["update"].(map[string]any)
	assert.Equal(t, "ConfigUpdate", update["type"])
	e.ok("POST", "/clusters/edit/node-groups/ng/update-config", map[string]any{
		"labels": map[string]any{"removeLabels": []string{"zone"}},
		"taints": map[string]any{"addOrUpdateTaints": []any{map[string]any{"key": "gpu", "value": "b", "effect": "NO_SCHEDULE"}}},
	})
	params := eksUpdateParams(e.ok("POST", "/clusters/edit/node-groups/ng/update-config", map[string]any{
		"updateConfig":     map[string]any{"maxUnavailablePercentage": 25, "updateStrategy": "MINIMAL"},
		"nodeRepairConfig": map[string]any{"enabled": true},
	})["update"].(map[string]any))
	assert.Equal(t, "25", params["MaxUnavailablePercentage"])
	assert.Equal(t, "MINIMAL", params["UpdateStrategy"])

	ng := e.ok("GET", "/clusters/edit/node-groups/ng", nil)["nodegroup"].(map[string]any)
	assert.Equal(t, map[string]any{"tier": "web"}, ng["labels"])
	assert.Equal(t, []any{map[string]any{"key": "gpu", "value": "b", "effect": "NO_SCHEDULE"}}, ng["taints"],
		"a taint with the same key and effect is replaced, not added")
	assert.Equal(t, map[string]any{"enabled": true}, ng["nodeRepairConfig"])

	version := e.ok("POST", "/clusters/edit/node-groups/ng/update-version", map[string]any{
		"launchTemplate": map[string]any{"name": "edit-nodes", "version": "2"}})["update"].(map[string]any)
	assert.Equal(t, "VersionUpdate", version["type"])
	ng = e.ok("GET", "/clusters/edit/node-groups/ng", nil)["nodegroup"].(map[string]any)
	assert.Equal(t, "2", ng["launchTemplate"].(map[string]any)["version"])
	e.refused(400, "InvalidParameterException", "POST", "/clusters/edit/node-groups/ng/update-version",
		map[string]any{"launchTemplate": map[string]any{"name": "missing-template"}})
}

// TestEKS_SeededChildrenRefuseUpdatesAndDeleteOverTime checks a node group and a Fargate profile
// whose seeded delete reports DELETING, then answers not found, and that a node group still
// CREATING refuses an update.
func TestEKS_SeededChildrenRefuseUpdatesAndDeleteOverTime(t *testing.T) {
	t.Parallel()
	e := newEKSEnv(t)
	e.cluster("slow", nil)
	e.control("POST", "/v1/eks/nodegroup-status", map[string]any{"clusterName": "slow", "nodegroupName": "ng", "pendingObservations": 1})
	e.control("POST", "/v1/eks/fargate-profile-status", map[string]any{"clusterName": "slow", "fargateProfileName": "fp", "pendingObservations": 1})
	e.ok("POST", "/clusters/slow/node-groups", e.nodegroupBody("ng", nil))
	e.refused(400, "InvalidRequestException", "POST", "/clusters/slow/node-groups/ng/update-config",
		map[string]any{"scalingConfig": map[string]any{"maxSize": 3}})
	e.ok("POST", "/clusters/slow/fargate-profiles", map[string]any{"fargateProfileName": "fp",
		"podExecutionRoleArn": "arn:aws:iam::123456789012:role/pods", "selectors": []any{map[string]any{"namespace": "a"}}})

	assert.Equal(t, []any{"ng"}, e.ok("GET", "/clusters/slow/node-groups", nil)["nodegroups"], "the listing spends the observation")
	assert.Equal(t, []any{"fp"}, e.ok("GET", "/clusters/slow/fargate-profiles", nil)["fargateProfileNames"])

	assert.Equal(t, "DELETING", e.ok("DELETE", "/clusters/slow/node-groups/ng", nil)["nodegroup"].(map[string]any)["status"])
	assert.Equal(t, "DELETING", e.ok("DELETE", "/clusters/slow/fargate-profiles/fp", nil)["fargateProfile"].(map[string]any)["status"])
	assert.Equal(t, "DELETING", e.ok("DELETE", "/clusters/slow/node-groups/ng", nil)["nodegroup"].(map[string]any)["status"],
		"a second delete while DELETING answers the same")
	assert.Equal(t, []any{"ng"}, e.ok("GET", "/clusters/slow/node-groups", nil)["nodegroups"])
	assert.Empty(t, e.ok("GET", "/clusters/slow/node-groups", nil)["nodegroups"], "the countdown spent, the group is gone")
	assert.Equal(t, "DELETING", e.ok("GET", "/clusters/slow/fargate-profiles/fp", nil)["fargateProfile"].(map[string]any)["status"])
	e.refused(404, "ResourceNotFoundException", "GET", "/clusters/slow/fargate-profiles/fp", nil)
	assert.Empty(t, e.ok("GET", "/clusters/slow/fargate-profiles", nil)["fargateProfileNames"])
}

// TestEKS_AddonUpdatesAndListing exercises UpdateAddon's version and role changes and the
// add-on listing's paging.
func TestEKS_AddonUpdatesAndListing(t *testing.T) {
	t.Parallel()
	e := newEKSEnv(t)
	e.cluster("add", map[string]any{"version": "1.34"})
	for _, name := range []string{"coredns", "kube-proxy", "vpc-cni"} {
		e.ok("POST", "/clusters/add/addons", map[string]any{"addonName": name})
	}
	page := e.ok("GET", "/clusters/add/addons?maxResults=2", nil)
	require.Equal(t, []any{"coredns", "kube-proxy"}, page["addons"])
	rest := e.ok("GET", "/clusters/add/addons?maxResults=2&nextToken="+url.QueryEscape(page["nextToken"].(string)), nil)
	assert.Equal(t, []any{"vpc-cni"}, rest["addons"])

	role := "arn:aws:iam::123456789012:role/cni"
	e.ok("POST", "/clusters/add/addons/vpc-cni/update", map[string]any{
		"addonVersion": "v1.23.2-eksbuild.12", "serviceAccountRoleArn": role})
	a := e.ok("GET", "/clusters/add/addons/vpc-cni", nil)["addon"].(map[string]any)
	assert.Equal(t, role, a["serviceAccountRoleArn"])
	e.refused(400, "InvalidParameterException", "POST", "/clusters/add/addons/vpc-cni/update",
		map[string]any{"serviceAccountRoleArn": "arn:aws:s3:::bucket"})
	e.refused(400, "InvalidParameterException", "POST", "/clusters/add/addons/vpc-cni/update",
		map[string]any{"addonVersion": "v0.0.1"})
}

// TestEKS_TagRefusals pins the tag operations' refusals: a body that is not JSON, a key past 128
// characters, an ARN of another service, and an untag that empties the tags.
func TestEKS_TagRefusals(t *testing.T) {
	t.Parallel()
	e := newEKSEnv(t)
	c := e.cluster("tags", map[string]any{"tags": map[string]string{"a": "1"}})
	path := "/tags/" + url.PathEscape(c["arn"].(string))

	req, err := http.NewRequestWithContext(t.Context(), "POST", e.ts.URL+path, strings.NewReader("{not json"))
	require.NoError(t, err)
	req.Host = "eks.us-east-1.amazonaws.com"
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())
	assert.Equal(t, 400, resp.StatusCode)
	assert.True(t, strings.HasPrefix(resp.Header.Get("X-Amzn-Errortype"), "BadRequestException"))
	e.refused(400, "BadRequestException", "POST", path, map[string]any{"tags": map[string]string{strings.Repeat("k", 129): "v"}})
	e.refused(400, "BadRequestException", "GET", "/tags/"+url.PathEscape("arn:aws:sqs:us-east-1:123456789012:q"), nil)
	e.refused(404, "NotFoundException", "GET", "/tags/"+url.PathEscape("arn:aws:eks:us-east-1:123456789012:nodegroup/tags/none/00000000-0000-0000-0000-000000000000"), nil)

	e.ok("DELETE", path+"?tagKeys=a", nil)
	assert.Empty(t, e.ok("GET", path, nil)["tags"])
}

// TestEKS_AccessEntriesPage checks ListAccessEntries' paging.
func TestEKS_AccessEntriesPage(t *testing.T) {
	t.Parallel()
	e := newEKSEnv(t)
	e.apiCluster("pages")
	for _, name := range []string{"a", "b", "c"} {
		e.ok("POST", "/clusters/pages/access-entries", map[string]any{"principalArn": "arn:aws:iam::123456789012:role/" + name})
	}
	first := e.ok("GET", "/clusters/pages/access-entries?maxResults=2", nil)
	require.Len(t, first["accessEntries"], 2)
	require.NotEmpty(t, first["nextToken"])
	rest := e.ok("GET", "/clusters/pages/access-entries?maxResults=2&nextToken="+url.QueryEscape(first["nextToken"].(string)), nil)
	assert.Len(t, rest["accessEntries"], 2, "three entries and the creator's")
	assert.Nil(t, rest["nextToken"])
}

// TestEKS_ChildrenOfAMissingCluster checks that every Fargate-profile and identity-provider read
// or delete names the missing cluster as not found.
func TestEKS_ChildrenOfAMissingCluster(t *testing.T) {
	t.Parallel()
	e := newEKSEnv(t)
	ref := map[string]any{"identityProviderConfig": map[string]any{"type": "oidc", "name": "corp"}}
	for _, tc := range []struct {
		name, method, path string
		body               any
	}{
		{"list Fargate profiles", "GET", "/clusters/none/fargate-profiles", nil},
		{"describe a Fargate profile", "GET", "/clusters/none/fargate-profiles/fp", nil},
		{"delete a Fargate profile", "DELETE", "/clusters/none/fargate-profiles/fp", nil},
		{"list identity provider configs", "GET", "/clusters/none/identity-provider-configs", nil},
		{"describe an identity provider config", "POST", "/clusters/none/identity-provider-configs/describe", ref},
		{"disassociate an identity provider config", "POST", "/clusters/none/identity-provider-configs/disassociate", ref},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e.refused(http.StatusNotFound, "ResourceNotFoundException", tc.method, tc.path, tc.body)
		})
	}
}

// TestEKS_SeededListingsDropWhatHasGone checks that a Fargate listing omits a profile whose seeded
// delete has run its course, and that a failed seeded disassociation leaves the config in place.
func TestEKS_SeededListingsDropWhatHasGone(t *testing.T) {
	t.Parallel()
	e := newEKSEnv(t)
	e.cluster("gone", nil)
	e.control("POST", "/v1/eks/fargate-profile-status", map[string]any{"clusterName": "gone", "fargateProfileName": "fp", "pendingObservations": 1})
	e.ok("POST", "/clusters/gone/fargate-profiles", map[string]any{"fargateProfileName": "fp",
		"podExecutionRoleArn": "arn:aws:iam::123456789012:role/pods", "selectors": []any{map[string]any{"namespace": "a"}}})
	assert.Equal(t, []any{"fp"}, e.ok("GET", "/clusters/gone/fargate-profiles", nil)["fargateProfileNames"])
	e.ok("DELETE", "/clusters/gone/fargate-profiles/fp", nil)
	assert.Equal(t, "DELETING", e.ok("DELETE", "/clusters/gone/fargate-profiles/fp", nil)["fargateProfile"].(map[string]any)["status"],
		"a second delete while DELETING answers the same")
	assert.Equal(t, []any{"fp"}, e.ok("GET", "/clusters/gone/fargate-profiles", nil)["fargateProfileNames"])
	assert.Empty(t, e.ok("GET", "/clusters/gone/fargate-profiles", nil)["fargateProfileNames"])

	oidc := map[string]any{"identityProviderConfigName": "corp", "issuerUrl": "https://issuer.example.com", "clientId": "kubernetes"}
	e.ok("POST", "/clusters/gone/identity-provider-configs/associate", map[string]any{"oidc": oidc})
	e.control("POST", "/v1/eks/update-status", map[string]any{"updateId": "*", "pendingObservations": 0, "finalStatus": "Failed",
		"errors": []any{map[string]any{"errorCode": "AccessDenied", "errorMessage": "denied"}}})
	ref := map[string]any{"identityProviderConfig": map[string]any{"type": "oidc", "name": "corp"}}
	assert.Equal(t, "Failed", e.ok("POST", "/clusters/gone/identity-provider-configs/disassociate", ref)["update"].(map[string]any)["status"])
	assert.Equal(t, []any{map[string]any{"type": "oidc", "name": "corp"}},
		e.ok("GET", "/clusters/gone/identity-provider-configs", nil)["identityProviderConfigs"], "a failed update leaves the config")
	e.refused(http.StatusBadRequest, "InvalidParameterException", "POST", "/clusters/gone/identity-provider-configs/describe", "not an object")
}
