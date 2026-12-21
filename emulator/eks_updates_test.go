package emulator_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// eksUpdateParams indexes an update's params by type.
func eksUpdateParams(update map[string]any) map[string]any {
	out := map[string]any{}
	for _, p := range update["params"].([]any) {
		m := p.(map[string]any)
		out[m["type"].(string)] = m["value"]
	}
	return out
}

// TestEKS_UpdateClusterConfigKinds pins each kind of UpdateClusterConfig change: the UpdateType it
// records, the params it reports, and the member DescribeCluster answers afterwards.
func TestEKS_UpdateClusterConfigKinds(t *testing.T) {
	t.Parallel()
	e := newEKSEnv(t)
	e.cluster("kinds", nil)

	cases := []struct {
		name, kind string
		body       map[string]any
		params     []string
		member     string
		want       any
	}{
		{"endpoint access", "EndpointAccessUpdate",
			map[string]any{"resourcesVpcConfig": map[string]any{"endpointPublicAccess": false,
				"publicAccessCidrs": []string{"203.0.113.0/24"}}},
			[]string{"EndpointPublicAccess", "PublicAccessCidrs"}, "", nil},
		{"subnets and security groups", "VpcConfigUpdate",
			map[string]any{"resourcesVpcConfig": map[string]any{"subnetIds": []string{e.subnetA, e.subnetB, e.subnetA2},
				"securityGroupIds": []string{"sg-0123456789abcdef0"}}},
			[]string{"Subnets", "SecurityGroups"}, "", nil},
		{"control plane egress", "ControlPlaneEgressUpdate",
			map[string]any{"resourcesVpcConfig": map[string]any{"controlPlaneEgressMode": "PRIVATE"}},
			[]string{"ControlPlaneEgressMode"}, "", nil},
		{"zonal shift", "ZonalShiftConfigUpdate",
			map[string]any{"zonalShiftConfig": map[string]any{"enabled": true}},
			[]string{"ZonalShiftConfig"}, "zonalShiftConfig", map[string]any{"enabled": true}},
		{"auto mode", "AutoModeUpdate",
			map[string]any{"computeConfig": map[string]any{"enabled": true},
				"storageConfig":           map[string]any{"blockStorage": map[string]any{"enabled": true}},
				"kubernetesNetworkConfig": map[string]any{"elasticLoadBalancing": map[string]any{"enabled": true}}},
			[]string{"ComputeConfig", "StorageConfig", "KubernetesNetworkConfig"}, "computeConfig", map[string]any{"enabled": true}},
		{"remote network", "RemoteNetworkConfigUpdate",
			map[string]any{"remoteNetworkConfig": map[string]any{"remoteNodeNetworks": []any{map[string]any{"cidrs": []string{"192.168.0.0/16"}}}}},
			[]string{"RemoteNetworkConfig"}, "", nil},
		{"control plane scaling", "ControlPlaneScalingConfigUpdate",
			map[string]any{"controlPlaneScalingConfig": map[string]any{"tier": "tier-xl"}},
			[]string{"PreviousTier", "UpdatedTier"}, "controlPlaneScalingConfig", map[string]any{"tier": "tier-xl"}},
		{"control plane components", "ControlPlaneComponentConfigUpdate",
			map[string]any{"kubeApiServerConfig": map[string]any{"maxRequestsInflight": 800}},
			[]string{"KubeApiServerConfig"}, "", nil},
		{"upgrade policy", "UpgradePolicyUpdate",
			map[string]any{"upgradePolicy": map[string]any{"supportType": "STANDARD"}},
			[]string{"UpgradePolicy"}, "upgradePolicy", map[string]any{"supportType": "STANDARD"}},
		{"authentication mode", "AccessConfigUpdate",
			map[string]any{"accessConfig": map[string]any{"authenticationMode": "API_AND_CONFIG_MAP"}},
			[]string{"AuthenticationMode"}, "accessConfig", map[string]any{"authenticationMode": "API_AND_CONFIG_MAP"}},
	}
	for _, tc := range cases {
		update := e.ok("POST", "/clusters/kinds/update-config", tc.body)["update"].(map[string]any)
		assert.Equal(t, tc.kind, update["type"], tc.name)
		params := eksUpdateParams(update)
		for _, p := range tc.params {
			assert.Contains(t, params, p, "%s reports a %s param", tc.name, p)
		}
		if tc.member != "" {
			c := e.ok("GET", "/clusters/kinds", nil)["cluster"].(map[string]any)
			assert.Equal(t, tc.want, c[tc.member], tc.name)
		}
	}

	c := e.ok("GET", "/clusters/kinds", nil)["cluster"].(map[string]any)
	vpc := c["resourcesVpcConfig"].(map[string]any)
	assert.Equal(t, false, vpc["endpointPublicAccess"])
	assert.Equal(t, []any{"203.0.113.0/24"}, vpc["publicAccessCidrs"])
	assert.Equal(t, []any{"sg-0123456789abcdef0"}, vpc["securityGroupIds"])
	assert.Len(t, vpc["subnetIds"], 3)
	assert.Equal(t, map[string]any{"enabled": true},
		c["kubernetesNetworkConfig"].(map[string]any)["elasticLoadBalancing"])

	updates := e.ok("GET", "/clusters/kinds/updates", nil)["updateIds"].([]any)
	assert.Len(t, updates, len(cases), "every change is an update of the cluster")
}

// TestEKS_UpdateClusterConfigRefusals pins the refusals of the kinds that check their members.
func TestEKS_UpdateClusterConfigRefusals(t *testing.T) {
	t.Parallel()
	e := newEKSEnv(t)
	e.apiCluster("strict")

	cases := []struct {
		name   string
		status int
		code   string
		body   map[string]any
	}{
		{"six security groups", 400, "InvalidParameterException", map[string]any{"resourcesVpcConfig": map[string]any{
			"securityGroupIds": []string{"sg-1", "sg-2", "sg-3", "sg-4", "sg-5", "sg-6"}}}},
		{"a subnet in another VPC", 400, "InvalidParameterException", map[string]any{"resourcesVpcConfig": map[string]any{
			"subnetIds": []string{e.subnetA, "subnet-00000000000000000"}}}},
		{"an authentication mode moving back", 400, "InvalidParameterException",
			map[string]any{"accessConfig": map[string]any{"authenticationMode": "CONFIG_MAP"}}},
		{"an unknown authentication mode", 400, "InvalidParameterException",
			map[string]any{"accessConfig": map[string]any{"authenticationMode": "LDAP"}}},
		{"an unknown support type", 400, "InvalidParameterException",
			map[string]any{"upgradePolicy": map[string]any{"supportType": "FOREVER"}}},
		{"an unknown log type", 400, "InvalidParameterException",
			map[string]any{"logging": map[string]any{"clusterLogging": []any{map[string]any{"types": []string{"kernel"}, "enabled": true}}}}},
	}
	for _, tc := range cases {
		e.refused(tc.status, tc.code, "POST", "/clusters/strict/update-config", tc.body)
	}
	e.refused(404, "ResourceNotFoundException", "POST", "/clusters/absent/update-config",
		map[string]any{"deletionProtection": true})
	e.refused(400, "InvalidParameterException", "POST", "/clusters/strict/updates", map[string]any{})
	e.refused(404, "ResourceNotFoundException", "POST", "/clusters/absent/updates", map[string]any{"version": "1.37"})
	assert.Empty(t, e.ok("GET", "/clusters/strict/updates", nil)["updateIds"], "a refused change records no update")
}

// TestEKS_DeletionProtectionRefusesTheDelete checks that a cluster with deletion protection turned on
// through UpdateClusterConfig refuses DeleteCluster until it is turned off.
func TestEKS_DeletionProtectionRefusesTheDelete(t *testing.T) {
	t.Parallel()
	e := newEKSEnv(t)
	e.cluster("guarded", nil)
	update := e.ok("POST", "/clusters/guarded/update-config", map[string]any{"deletionProtection": true})["update"].(map[string]any)
	assert.Equal(t, "DeletionProtectionUpdate", update["type"])
	assert.Equal(t, "true", eksUpdateParams(update)["DeletionProtection"])
	assert.Equal(t, true, e.ok("GET", "/clusters/guarded", nil)["cluster"].(map[string]any)["deletionProtection"])

	e.refused(400, "InvalidRequestException", "DELETE", "/clusters/guarded", nil)
	e.ok("POST", "/clusters/guarded/update-config", map[string]any{"deletionProtection": false})
	e.ok("DELETE", "/clusters/guarded", nil)
}

// TestEKS_UpdatesOfNodeGroupsAndAddOns checks that ListUpdates and DescribeUpdate scope an update to
// the node group or add-on it is of.
func TestEKS_UpdatesOfNodeGroupsAndAddOns(t *testing.T) {
	t.Parallel()
	e := newEKSEnv(t)
	e.cluster("scoped", nil)
	e.ok("POST", "/clusters/scoped/node-groups", map[string]any{"nodegroupName": "ng", "nodeRole": eksTestNodeRole,
		"subnets": []string{e.subnetA}})
	e.ok("POST", "/clusters/scoped/addons", map[string]any{"addonName": "coredns"})

	ngUpdate := e.ok("POST", "/clusters/scoped/node-groups/ng/update-config", map[string]any{
		"scalingConfig": map[string]any{"maxSize": 4}})["update"].(map[string]any)
	addonUpdate := e.ok("POST", "/clusters/scoped/addons/coredns/update", map[string]any{
		"configurationValues": `{"replicaCount":3}`})["update"].(map[string]any)

	require.Equal(t, []any{ngUpdate["id"]}, e.ok("GET", "/clusters/scoped/updates?nodegroupName=ng", nil)["updateIds"])
	require.Equal(t, []any{addonUpdate["id"]}, e.ok("GET", "/clusters/scoped/updates?addonName=coredns", nil)["updateIds"])
	assert.Empty(t, e.ok("GET", "/clusters/scoped/updates", nil)["updateIds"], "the cluster's own updates are its own")

	e.ok("GET", "/clusters/scoped/updates/"+ngUpdate["id"].(string)+"?nodegroupName=ng", nil)
	e.ok("GET", "/clusters/scoped/updates/"+addonUpdate["id"].(string)+"?addonName=coredns", nil)
	e.refused(404, "ResourceNotFoundException", "GET", "/clusters/scoped/updates/"+ngUpdate["id"].(string), nil)
	e.refused(404, "ResourceNotFoundException", "GET", "/clusters/scoped/updates/"+addonUpdate["id"].(string)+"?nodegroupName=ng", nil)
	e.refused(404, "ResourceNotFoundException", "GET", "/clusters/gone/updates", nil)
}
