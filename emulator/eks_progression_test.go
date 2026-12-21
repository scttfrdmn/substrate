package emulator_test

import (
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestEKS_ClusterSeedHoldsCreatingThenSettles(t *testing.T) {
	t.Parallel()
	e := newEKSEnv(t)
	e.control("POST", "/v1/eks/cluster-status", map[string]any{"name": "slow", "pendingObservations": 2})

	c := e.cluster("slow", nil)
	assert.Equal(t, "CREATING", c["status"])
	assert.Nil(t, c["endpoint"], "no endpoint until the cluster is ACTIVE")
	assert.Nil(t, c["certificateAuthority"].(map[string]any)["data"])
	assert.Nil(t, c["identity"].(map[string]any)["oidc"].(map[string]any)["issuer"])
	e.refused(http.StatusBadRequest, "InvalidRequestException", "POST", "/clusters/slow/node-groups", e.nodegroupBody("ng", nil))

	for _, want := range []string{"CREATING", "CREATING", "ACTIVE", "ACTIVE"} {
		got := e.ok("GET", "/clusters/slow", nil)["cluster"].(map[string]any)
		assert.Equal(t, want, got["status"])
	}
	assert.NotNil(t, e.ok("GET", "/clusters/slow", nil)["cluster"].(map[string]any)["endpoint"])

	other := e.cluster("unseeded", nil)
	assert.Equal(t, "ACTIVE", other["status"], "a seed naming one cluster governs only it")
}

func TestEKS_ClusterSeedCanFailWithIssues(t *testing.T) {
	t.Parallel()
	e := newEKSEnv(t)
	e.control("POST", "/v1/eks/cluster-status", map[string]any{
		"name": "*", "pendingObservations": 1, "finalStatus": "FAILED",
		"issues": []any{map[string]any{"code": "IamRoleNotFound", "message": "role missing", "resourceIds": []string{eksTestRole}}},
	})
	e.cluster("doomed", nil)
	assert.Equal(t, "CREATING", e.ok("GET", "/clusters/doomed", nil)["cluster"].(map[string]any)["status"])
	failed := e.ok("GET", "/clusters/doomed", nil)["cluster"].(map[string]any)
	assert.Equal(t, "FAILED", failed["status"])
	assert.Equal(t, map[string]any{"issues": []any{map[string]any{"code": "IamRoleNotFound", "message": "role missing", "resourceIds": []any{eksTestRole}}}}, failed["health"])

	e.control("DELETE", "/v1/eks/cluster-status", nil)
	assert.Equal(t, "ACTIVE", e.ok("GET", "/clusters/doomed", nil)["cluster"].(map[string]any)["status"], "clearing the seed settles the record's own status")
}

func TestEKS_SeededDeleteReportsDeletingThenNotFound(t *testing.T) {
	t.Parallel()
	e := newEKSEnv(t)
	e.cluster("going", nil)
	e.control("POST", "/v1/eks/cluster-status", map[string]any{"name": "going", "pendingObservations": 2})

	assert.Equal(t, "DELETING", e.ok("DELETE", "/clusters/going", nil)["cluster"].(map[string]any)["status"])
	assert.Equal(t, "DELETING", e.ok("DELETE", "/clusters/going", nil)["cluster"].(map[string]any)["status"], "a second delete answers it again")
	assert.Equal(t, []any{"going"}, e.ok("GET", "/clusters", nil)["clusters"])
	assert.Equal(t, "DELETING", e.ok("GET", "/clusters/going", nil)["cluster"].(map[string]any)["status"])
	e.refused(http.StatusNotFound, "ResourceNotFoundException", "GET", "/clusters/going", nil)
	e.refused(http.StatusNotFound, "ResourceNotFoundException", "GET", "/clusters/going", nil)
	e.cluster("going", nil)
}

func TestEKS_ChildSeeds(t *testing.T) {
	t.Parallel()
	e := newEKSEnv(t)
	e.cluster("kids", nil)
	e.control("POST", "/v1/eks/nodegroup-status", map[string]any{"clusterName": "kids", "nodegroupName": "ng", "pendingObservations": 1, "finalStatus": "DEGRADED",
		"issues": []any{map[string]any{"code": "AsgInstanceLaunchFailures", "message": "no capacity"}}})
	e.control("POST", "/v1/eks/fargate-profile-status", map[string]any{"pendingObservations": 1, "finalStatus": "CREATE_FAILED"})
	e.control("POST", "/v1/eks/addon-status", map[string]any{"clusterName": "kids", "addonName": "coredns", "pendingObservations": 1, "status": "CREATING"})

	ng := e.ok("POST", "/clusters/kids/node-groups", e.nodegroupBody("ng", nil))["nodegroup"].(map[string]any)
	assert.Equal(t, "CREATING", ng["status"])
	assert.Nil(t, ng["resources"], "no Auto Scaling group is reported while CREATING")
	assert.Equal(t, "CREATING", e.ok("GET", "/clusters/kids/node-groups/ng", nil)["nodegroup"].(map[string]any)["status"])
	degraded := e.ok("GET", "/clusters/kids/node-groups/ng", nil)["nodegroup"].(map[string]any)
	assert.Equal(t, "DEGRADED", degraded["status"])
	assert.Equal(t, "AsgInstanceLaunchFailures", degraded["health"].(map[string]any)["issues"].([]any)[0].(map[string]any)["code"])
	assert.NotNil(t, degraded["resources"])
	e.ok("POST", "/clusters/kids/node-groups/ng/update-config", map[string]any{"scalingConfig": map[string]any{"desiredSize": 1}})

	fp := e.ok("POST", "/clusters/kids/fargate-profiles", map[string]any{
		"fargateProfileName": "fp", "podExecutionRoleArn": eksTestNodeRole, "selectors": []any{map[string]any{"namespace": "a"}},
	})["fargateProfile"].(map[string]any)
	assert.Equal(t, "CREATING", fp["status"])
	assert.Contains(t, e.refused(http.StatusBadRequest, "InvalidRequestException", "POST", "/clusters/kids/fargate-profiles", map[string]any{
		"fargateProfileName": "fp2", "podExecutionRoleArn": eksTestNodeRole, "selectors": []any{map[string]any{"namespace": "b"}},
	}), "only one Fargate profile", "a second profile waits for the first to leave CREATING")
	e.ok("GET", "/clusters/kids/fargate-profiles/fp", nil)
	assert.Equal(t, "CREATE_FAILED", e.ok("GET", "/clusters/kids/fargate-profiles/fp", nil)["fargateProfile"].(map[string]any)["status"])

	addon := e.ok("POST", "/clusters/kids/addons", map[string]any{"addonName": "coredns"})["addon"].(map[string]any)
	assert.Equal(t, "CREATING", addon["status"])
	e.refused(http.StatusBadRequest, "InvalidRequestException", "POST", "/clusters/kids/addons/coredns/update", map[string]any{"resolveConflicts": "NONE"})
	assert.Equal(t, []any{"coredns"}, e.ok("GET", "/clusters/kids/addons", nil)["addons"])
	assert.Equal(t, "ACTIVE", e.ok("GET", "/clusters/kids/addons/coredns", nil)["addon"].(map[string]any)["status"])

	e.control("DELETE", "/v1/eks/nodegroup-status?clusterName=kids&nodegroupName=ng", nil)
	e.control("DELETE", "/v1/eks/addon-status", nil)
	e.control("POST", "/v1/eks/addon-status", map[string]any{"clusterName": "kids", "addonName": "coredns", "pendingObservations": 1})
	assert.Equal(t, "DELETING", e.ok("DELETE", "/clusters/kids/addons/coredns", nil)["addon"].(map[string]any)["status"])
	assert.Equal(t, "DELETING", e.ok("GET", "/clusters/kids/addons/coredns", nil)["addon"].(map[string]any)["status"])
	e.refused(http.StatusNotFound, "ResourceNotFoundException", "GET", "/clusters/kids/addons/coredns", nil)
}

func TestEKS_UpdateSeeds(t *testing.T) {
	t.Parallel()
	e := newEKSEnv(t)
	e.cluster("upds", map[string]any{"version": "1.35"})
	e.control("POST", "/v1/eks/update-status", map[string]any{"updateId": "*", "pendingObservations": 2})

	update := e.ok("POST", "/clusters/upds/updates", map[string]any{"version": "1.36"})["update"].(map[string]any)
	assert.Equal(t, "InProgress", update["status"])
	path := "/clusters/upds/updates/" + update["id"].(string)
	for _, want := range []string{"InProgress", "InProgress", "Successful"} {
		assert.Equal(t, want, e.ok("GET", path, nil)["update"].(map[string]any)["status"])
	}
	assert.Equal(t, "1.36", e.ok("GET", "/clusters/upds", nil)["cluster"].(map[string]any)["version"])

	e.control("POST", "/v1/eks/update-status", map[string]any{"updateId": "*", "pendingObservations": 0, "finalStatus": "Failed",
		"errors": []any{map[string]any{"errorCode": "AccessDenied", "errorMessage": "denied"}}})
	failed := e.ok("POST", "/clusters/upds/update-config", map[string]any{"upgradePolicy": map[string]any{"supportType": "STANDARD"}})["update"].(map[string]any)
	assert.Equal(t, "Failed", failed["status"])
	assert.Equal(t, []any{map[string]any{"errorCode": "AccessDenied", "errorMessage": "denied"}}, failed["errors"])
	assert.Equal(t, "EXTENDED", e.ok("GET", "/clusters/upds", nil)["cluster"].(map[string]any)["upgradePolicy"].(map[string]any)["supportType"],
		"a failed update leaves the cluster as it was")
	require.Len(t, e.ok("GET", "/clusters/upds/updates", nil)["updateIds"], 2)
}

func TestEKS_SeedValidation(t *testing.T) {
	t.Parallel()
	e := newEKSEnv(t)
	for _, tc := range []struct {
		path string
		body map[string]any
	}{
		{"/v1/eks/cluster-status", map[string]any{"name": "x", "finalStatus": "CREATE_FAILED"}},
		{"/v1/eks/cluster-status", map[string]any{"name": "x", "status": "BOOTING"}},
		{"/v1/eks/cluster-status", map[string]any{"name": "x", "issues": []any{map[string]any{"code": "Nope"}}}},
		{"/v1/eks/nodegroup-status", map[string]any{"clusterName": "x"}},
		{"/v1/eks/nodegroup-status", map[string]any{"clusterName": "x", "nodegroupName": "y", "finalStatus": "FAILED"}},
		{"/v1/eks/fargate-profile-status", map[string]any{"fargateProfileName": "y"}},
		{"/v1/eks/addon-status", map[string]any{"clusterName": "x", "addonName": "y", "issues": []any{map[string]any{"code": "NodeCreationFailure"}}}},
		{"/v1/eks/update-status", map[string]any{"updateId": "x", "finalStatus": "Done"}},
		{"/v1/eks/update-status", map[string]any{"updateId": "x", "errors": []any{map[string]any{"errorCode": "Bad"}}}},
	} {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, e.ts.URL+tc.path, eksJSONReader(t, tc.body))
		require.NoError(t, err)
		resp, err := http.DefaultClient.Do(req)
		require.NoError(t, err)
		require.NoError(t, resp.Body.Close())
		assert.Equalf(t, http.StatusBadRequest, resp.StatusCode, "%s %v", tc.path, tc.body)
	}
	req, err := http.NewRequestWithContext(t.Context(), http.MethodDelete, e.ts.URL+"/v1/eks/fargate-profile-status?clusterName=x", nil)
	require.NoError(t, err)
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())
	assert.Equal(t, http.StatusBadRequest, resp.StatusCode)
}
