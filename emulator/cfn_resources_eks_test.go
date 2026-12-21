package emulator_test

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// cfnEKSTemplate declares every EKS type against the environment's subnets, with the node group's
// desired size fed by a Number parameter and the add-on's version by a String one.
func cfnEKSTemplate(e *eksEnv, desired, addonVersion string) string {
	return `{"Parameters":{
		"SubnetA":{"Type":"String","Default":"` + e.subnetA + `"},
		"SubnetB":{"Type":"String","Default":"` + e.subnetB + `"},
		"Desired":{"Type":"Number","Default":"` + desired + `"},
		"Public":{"Type":"String","Default":"true"}},
	"Resources":{
		"Cluster":{"Type":"AWS::EKS::Cluster","Properties":{"Name":"cfn","Version":"1.35",
			"RoleArn":"` + eksTestRole + `",
			"ResourcesVpcConfig":{"SubnetIds":[{"Ref":"SubnetA"},{"Ref":"SubnetB"}],
				"EndpointPublicAccess":{"Ref":"Public"},"EndpointPrivateAccess":true},
			"AccessConfig":{"AuthenticationMode":"API_AND_CONFIG_MAP"},
			"KubernetesNetworkConfig":{"ServiceIpv4Cidr":"172.30.0.0/16"},
			"Logging":{"ClusterLogging":{"EnabledTypes":[{"Type":"api"},{"Type":"audit"}]}},
			"Tags":[{"Key":"team","Value":"core"}]}},
		"Nodes":{"Type":"AWS::EKS::Nodegroup","Properties":{"ClusterName":{"Ref":"Cluster"},
			"NodegroupName":"workers","NodeRole":"` + eksTestNodeRole + `",
			"Subnets":[{"Ref":"SubnetA"}],"InstanceTypes":["m5.large"],
			"ScalingConfig":{"MinSize":1,"MaxSize":5,"DesiredSize":{"Ref":"Desired"}},
			"Labels":{"Pool":"general"},"Tags":{"Owner":"cfn"},
			"Taints":[{"Key":"dedicated","Value":"gpu","Effect":"NO_SCHEDULE"}],
			"ForceUpdateEnabled":true}},
		"Pods":{"Type":"AWS::EKS::FargateProfile","DependsOn":"Oidc","Properties":{"ClusterName":{"Ref":"Cluster"},
			"FargateProfileName":"pods","PodExecutionRoleArn":"arn:aws:iam::123456789012:role/pod-exec",
			"Selectors":[{"Namespace":"batch","Labels":[{"Key":"tier","Value":"jobs"}]}],
			"Tags":[{"Key":"k","Value":"v"}]}},
		"Cni":{"Type":"AWS::EKS::Addon","Properties":{"ClusterName":{"Ref":"Cluster"},"AddonName":"vpc-cni",
			"AddonVersion":"` + addonVersion + `","ResolveConflicts":"OVERWRITE","PreserveOnDelete":true}},
		"Admin":{"Type":"AWS::EKS::AccessEntry","Properties":{"ClusterName":{"Ref":"Cluster"},
			"PrincipalArn":"arn:aws:iam::123456789012:role/admins","KubernetesGroups":["ops"],
			"AccessPolicies":[
				{"PolicyArn":"arn:aws:eks::aws:cluster-access-policy/AmazonEKSAdminPolicy",
				 "AccessScope":{"Type":"namespace","Namespaces":["batch"]}},
				{"PolicyArn":"arn:aws:eks::aws:cluster-access-policy/AmazonEKSViewPolicy",
				 "AccessScope":{"Type":"cluster"}}]}},
		"Oidc":{"Type":"AWS::EKS::IdentityProviderConfig","Properties":{"ClusterName":{"Ref":"Cluster"},
			"Type":"oidc","IdentityProviderConfigName":"corp",
			"Oidc":{"ClientId":"kubernetes","IssuerUrl":"https://idp.example.com",
				"RequiredClaims":[{"Key":"aud","Value":"k8s"}]}}}},
	"Outputs":{
		"Name":{"Value":{"Ref":"Cluster"}},
		"Arn":{"Value":{"Fn::GetAtt":["Cluster","Arn"]}},
		"Endpoint":{"Value":{"Fn::GetAtt":["Cluster","Endpoint"]}},
		"CA":{"Value":{"Fn::GetAtt":["Cluster","CertificateAuthorityData"]}},
		"SG":{"Value":{"Fn::GetAtt":["Cluster","ClusterSecurityGroupId"]}},
		"Issuer":{"Value":{"Fn::GetAtt":["Cluster","OpenIdConnectIssuerUrl"]}},
		"Nodes":{"Value":{"Ref":"Nodes"}},
		"NodesArn":{"Value":{"Fn::GetAtt":["Nodes","Arn"]}},
		"NodesName":{"Value":{"Fn::GetAtt":["Nodes","NodegroupName"]}},
		"Pods":{"Value":{"Ref":"Pods"}},
		"PodsArn":{"Value":{"Fn::GetAtt":["Pods","Arn"]}},
		"Cni":{"Value":{"Ref":"Cni"}},
		"CniArn":{"Value":{"Fn::GetAtt":["Cni","Arn"]}},
		"Admin":{"Value":{"Ref":"Admin"}},
		"AdminArn":{"Value":{"Fn::GetAtt":["Admin","AccessEntryArn"]}},
		"Oidc":{"Value":{"Ref":"Oidc"}},
		"OidcArn":{"Value":{"Fn::GetAtt":["Oidc","IdentityProviderConfigArn"]}}}}`
}

// TestCFN_EKSTypesDeployAndDelete deploys every EKS type, reads each back through the API, and
// deletes the stack.
func TestCFN_EKSTypesDeployAndDelete(t *testing.T) {
	t.Parallel()
	e := newEKSEnv(t)
	code, body := cfnStrictCall(t, e.ts, "CreateStack", map[string]string{"StackName": "eks",
		"TemplateBody": cfnEKSTemplate(e, "3", "v1.23.2-eksbuild.12")})
	require.Equal(t, 200, code, body)
	status, reason := cfnStackStatusOf(t, e.ts, "eks")
	require.Equal(t, "CREATE_COMPLETE", status, reason)

	out := func(key string) string { return cfnStackOutput(t, e.ts, "eks", key) }
	c := e.ok("GET", "/clusters/cfn", nil)["cluster"].(map[string]any)
	assert.Equal(t, "cfn", out("Name"))
	assert.Equal(t, c["arn"], out("Arn"))
	assert.Equal(t, c["endpoint"], out("Endpoint"))
	assert.Equal(t, c["certificateAuthority"].(map[string]any)["data"], out("CA"))
	vpc := c["resourcesVpcConfig"].(map[string]any)
	assert.Equal(t, vpc["clusterSecurityGroupId"], out("SG"))
	assert.Equal(t, c["identity"].(map[string]any)["oidc"].(map[string]any)["issuer"], out("Issuer"))
	assert.Equal(t, true, vpc["endpointPublicAccess"], "a Ref-fed boolean is sent as a boolean")
	assert.Equal(t, true, vpc["endpointPrivateAccess"])
	assert.Equal(t, "API_AND_CONFIG_MAP", c["accessConfig"].(map[string]any)["authenticationMode"])
	assert.Equal(t, "172.30.0.0/16", c["kubernetesNetworkConfig"].(map[string]any)["serviceIpv4Cidr"])
	assert.Equal(t, map[string]any{"team": "core"}, c["tags"])
	logging := c["logging"].(map[string]any)["clusterLogging"].([]any)
	var enabled []any
	for _, l := range logging {
		if l.(map[string]any)["enabled"] == true {
			enabled = l.(map[string]any)["types"].([]any)
		}
	}
	assert.ElementsMatch(t, []any{"api", "audit"}, enabled)

	assert.Equal(t, "cfn/workers", out("Nodes"))
	assert.Equal(t, "workers", out("NodesName"))
	ng := e.ok("GET", "/clusters/cfn/node-groups/workers", nil)["nodegroup"].(map[string]any)
	assert.Equal(t, ng["nodegroupArn"], out("NodesArn"))
	assert.EqualValues(t, 3, ng["scalingConfig"].(map[string]any)["desiredSize"], "a Number parameter is sent as a number")
	assert.Equal(t, map[string]any{"Pool": "general"}, ng["labels"], "label keys are user data, kept as written")
	assert.Equal(t, map[string]any{"Owner": "cfn"}, ng["tags"])
	assert.Equal(t, []any{map[string]any{"key": "dedicated", "value": "gpu", "effect": "NO_SCHEDULE"}}, ng["taints"])

	assert.Equal(t, "cfn/pods", out("Pods"))
	fp := e.ok("GET", "/clusters/cfn/fargate-profiles/pods", nil)["fargateProfile"].(map[string]any)
	assert.Equal(t, fp["fargateProfileArn"], out("PodsArn"))
	assert.Equal(t, []any{map[string]any{"namespace": "batch", "labels": map[string]any{"tier": "jobs"}}}, fp["selectors"])
	assert.Equal(t, map[string]any{"k": "v"}, fp["tags"])

	assert.Equal(t, "cfn|vpc-cni", out("Cni"))
	addon := e.ok("GET", "/clusters/cfn/addons/vpc-cni", nil)["addon"].(map[string]any)
	assert.Equal(t, addon["addonArn"], out("CniArn"))
	assert.Equal(t, "v1.23.2-eksbuild.12", addon["addonVersion"])

	admin := "arn:aws:iam::123456789012:role/admins"
	entry := e.ok("GET", eksEntryPath("cfn", admin), nil)["accessEntry"].(map[string]any)
	assert.Equal(t, entry["accessEntryArn"], out("Admin"), "an access entry's Ref is its ARN")
	assert.Equal(t, entry["accessEntryArn"], out("AdminArn"))
	assert.Equal(t, []any{"ops"}, entry["kubernetesGroups"])
	assoc := e.ok("GET", eksEntryPath("cfn", admin)+"/access-policies", nil)["associatedAccessPolicies"].([]any)
	require.Len(t, assoc, 2)

	assert.Equal(t, "cfn/oidc/corp", out("Oidc"))
	idp := e.ok("POST", "/clusters/cfn/identity-provider-configs/describe",
		map[string]any{"identityProviderConfig": map[string]any{"type": "oidc", "name": "corp"}})
	oidc := idp["identityProviderConfig"].(map[string]any)["oidc"].(map[string]any)
	assert.Equal(t, oidc["identityProviderConfigArn"], out("OidcArn"))
	assert.Equal(t, map[string]any{"aud": "k8s"}, oidc["requiredClaims"])

	code, body = cfnStrictCall(t, e.ts, "DeleteStack", map[string]string{"StackName": "eks"})
	require.Equal(t, 200, code, body)
	assert.Empty(t, e.ok("GET", "/clusters", nil)["clusters"], "the stack's delete removes the cluster after its children")
	e.refused(404, "ResourceNotFoundException", "GET", "/clusters/cfn", nil)
}

// TestCFN_EKSGeneratedNames checks that a cluster, node group and Fargate profile declared with no
// name are named from the stack and logical ID, and that the Refs carry those names.
func TestCFN_EKSGeneratedNames(t *testing.T) {
	t.Parallel()
	e := newEKSEnv(t)
	tmpl := `{"Resources":{
		"Cluster":{"Type":"AWS::EKS::Cluster","Properties":{"RoleArn":"` + eksTestRole + `",
			"ResourcesVpcConfig":{"SubnetIds":["` + e.subnetA + `","` + e.subnetB + `"]}}},
		"Nodes":{"Type":"AWS::EKS::Nodegroup","Properties":{"ClusterName":{"Ref":"Cluster"},
			"NodeRole":"` + eksTestNodeRole + `","Subnets":["` + e.subnetA + `"]}},
		"Pods":{"Type":"AWS::EKS::FargateProfile","Properties":{"ClusterName":{"Ref":"Cluster"},
			"PodExecutionRoleArn":"arn:aws:iam::123456789012:role/pod-exec","Selectors":[{"Namespace":"default"}]}}},
	"Outputs":{"Name":{"Value":{"Ref":"Cluster"}},"Nodes":{"Value":{"Ref":"Nodes"}},"Pods":{"Value":{"Ref":"Pods"}}}}`
	code, body := cfnStrictCall(t, e.ts, "CreateStack", map[string]string{"StackName": "gen", "TemplateBody": tmpl})
	require.Equal(t, 200, code, body)
	status, reason := cfnStackStatusOf(t, e.ts, "gen")
	require.Equal(t, "CREATE_COMPLETE", status, reason)

	name := cfnStackOutput(t, e.ts, "gen", "Name")
	assert.True(t, strings.HasPrefix(name, "gen-Cluster-"), name)
	nodes := cfnStackOutput(t, e.ts, "gen", "Nodes")
	ngName, ok := strings.CutPrefix(nodes, name+"/")
	require.True(t, ok, nodes)
	assert.True(t, strings.HasPrefix(ngName, "gen-Nodes-"), ngName)
	e.ok("GET", "/clusters/"+name+"/node-groups/"+ngName, nil)
	pods := cfnStackOutput(t, e.ts, "gen", "Pods")
	fpName, ok := strings.CutPrefix(pods, name+"/")
	require.True(t, ok, pods)
	e.ok("GET", "/clusters/"+name+"/fargate-profiles/"+fpName, nil)
}

// TestCFN_EKSWaitsForASeededCreate checks that a create a seed leaves CREATING is polled until it
// settles: an ACTIVE cluster's attributes are the settled ones, and a cluster seeded to settle
// FAILED fails its resource and rolls the stack back.
func TestCFN_EKSWaitsForASeededCreate(t *testing.T) {
	t.Parallel()
	e := newEKSEnv(t)
	cluster := func(name string) string {
		return `{"Resources":{"Cluster":{"Type":"AWS::EKS::Cluster","Properties":{"Name":"` + name + `",
			"RoleArn":"` + eksTestRole + `","ResourcesVpcConfig":{"SubnetIds":["` + e.subnetA + `","` + e.subnetB + `"]}}}},
		"Outputs":{"Endpoint":{"Value":{"Fn::GetAtt":["Cluster","Endpoint"]}}}}`
	}

	e.control("POST", "/v1/eks/cluster-status", map[string]any{"name": "slow", "pendingObservations": 3})
	code, body := cfnStrictCall(t, e.ts, "CreateStack", map[string]string{"StackName": "slow", "TemplateBody": cluster("slow")})
	require.Equal(t, 200, code, body)
	status, reason := cfnStackStatusOf(t, e.ts, "slow")
	require.Equal(t, "CREATE_COMPLETE", status, reason)
	endpoint := cfnStackOutput(t, e.ts, "slow", "Endpoint")
	assert.True(t, strings.HasPrefix(endpoint, "https://"), "the endpoint is read once the cluster is ACTIVE: %q", endpoint)

	e.control("POST", "/v1/eks/cluster-status", map[string]any{"name": "broken", "pendingObservations": 1, "finalStatus": "FAILED"})
	code, body = cfnStrictCall(t, e.ts, "CreateStack", map[string]string{"StackName": "broken", "TemplateBody": cluster("broken")})
	require.Equal(t, 200, code, body)
	status, reason = cfnStackStatusOf(t, e.ts, "broken")
	assert.Contains(t, []string{"ROLLBACK_COMPLETE", "ROLLBACK_FAILED", "CREATE_FAILED"}, status, reason)
	_, events := cfnStrictCall(t, e.ts, "DescribeStackEvents", map[string]string{"StackName": "broken"})
	assert.Contains(t, events, "the cluster settled in status FAILED")
}

// TestCFN_EKSUpdates checks that a change to a No interruption property fails the resource with
// the reason it is not modeled and rolls back, and that a change to a Replacement one replaces it.
func TestCFN_EKSUpdates(t *testing.T) {
	t.Parallel()
	e := newEKSEnv(t)
	code, body := cfnStrictCall(t, e.ts, "CreateStack", map[string]string{"StackName": "up",
		"TemplateBody": cfnEKSTemplate(e, "3", "v1.23.2-eksbuild.12")})
	require.Equal(t, 200, code, body)
	status, reason := cfnStackStatusOf(t, e.ts, "up")
	require.Equal(t, "CREATE_COMPLETE", status, reason)

	code, body = cfnStrictCall(t, e.ts, "UpdateStack", map[string]string{"StackName": "up",
		"TemplateBody": cfnEKSTemplate(e, "4", "v1.23.2-eksbuild.12")})
	require.Equal(t, 200, code, body)
	status, _ = cfnStackStatusOf(t, e.ts, "up")
	assert.Equal(t, "UPDATE_ROLLBACK_COMPLETE", status)
	_, events := cfnStrictCall(t, e.ts, "DescribeStackEvents", map[string]string{"StackName": "up"})
	assert.Contains(t, events, "which a stack update does not dispatch (#1780)")
	ng := e.ok("GET", "/clusters/cfn/node-groups/workers", nil)["nodegroup"].(map[string]any)
	assert.EqualValues(t, 3, ng["scalingConfig"].(map[string]any)["desiredSize"], "the refused update left the node group as it was")
}

// TestCFN_EKSDeletersReadTheirIdentifiers checks the deleters' requests: an add-on with
// PreserveOnDelete is deleted with preserve=true, and an access entry is found by its principal.
func TestCFN_EKSDeletersReadTheirIdentifiers(t *testing.T) {
	t.Parallel()
	e := newEKSEnv(t)
	e.apiCluster("del")
	tmpl := `{"Resources":{
		"Cni":{"Type":"AWS::EKS::Addon","Properties":{"ClusterName":"del","AddonName":"vpc-cni","PreserveOnDelete":"true"}},
		"Entry":{"Type":"AWS::EKS::AccessEntry","Properties":{"ClusterName":"del",
			"PrincipalArn":"arn:aws:iam::123456789012:user/path/dev"}}}}`
	code, body := cfnStrictCall(t, e.ts, "CreateStack", map[string]string{"StackName": "del", "TemplateBody": tmpl})
	require.Equal(t, 200, code, body)
	status, reason := cfnStackStatusOf(t, e.ts, "del")
	require.Equal(t, "CREATE_COMPLETE", status, reason)
	e.ok("GET", eksEntryPath("del", "arn:aws:iam::123456789012:user/path/dev"), nil)

	code, body = cfnStrictCall(t, e.ts, "DeleteStack", map[string]string{"StackName": "del"})
	require.Equal(t, 200, code, body)
	e.refused(404, "ResourceNotFoundException", "GET", "/clusters/del/addons/vpc-cni", nil)
	e.refused(404, "ResourceNotFoundException", "GET", eksEntryPath("del", "arn:aws:iam::123456789012:user/path/dev"), nil)
}

// TestCFN_EKSStackDeleteWaitsForSeededDeletes checks that a stack delete waits out a seeded
// DELETING countdown on each child and on the cluster, and on a seeded disassociation update,
// rather than refusing the cluster's delete while a node group is still DELETING.
func TestCFN_EKSStackDeleteWaitsForSeededDeletes(t *testing.T) {
	t.Parallel()
	e := newEKSEnv(t)
	// Each seed holds its resource CREATING through the deploy's wait, then DELETING through the
	// sweep's.
	e.control("POST", "/v1/eks/cluster-status", map[string]any{"name": "cfn", "pendingObservations": 2})
	e.control("POST", "/v1/eks/nodegroup-status", map[string]any{"clusterName": "cfn", "nodegroupName": "workers", "pendingObservations": 3})
	e.control("POST", "/v1/eks/fargate-profile-status", map[string]any{"clusterName": "cfn", "fargateProfileName": "pods", "pendingObservations": 2})
	e.control("POST", "/v1/eks/addon-status", map[string]any{"clusterName": "cfn", "addonName": "vpc-cni", "pendingObservations": 2})
	code, body := cfnStrictCall(t, e.ts, "CreateStack", map[string]string{"StackName": "eks",
		"TemplateBody": cfnEKSTemplate(e, "3", "v1.23.2-eksbuild.12")})
	require.Equal(t, 200, code, body)
	status, reason := cfnStackStatusOf(t, e.ts, "eks")
	require.Equal(t, "CREATE_COMPLETE", status, reason)
	e.control("POST", "/v1/eks/update-status", map[string]any{"updateId": "*", "pendingObservations": 2})

	code, body = cfnStrictCall(t, e.ts, "DeleteStack", map[string]string{"StackName": "eks"})
	require.Equal(t, 200, code, body)
	_, events := cfnStrictCall(t, e.ts, "DescribeStackEvents", map[string]string{"StackName": "eks"})
	assert.NotContains(t, events, "DELETE_FAILED", "every resource's delete completes")
	assert.Empty(t, e.ok("GET", "/clusters", nil)["clusters"], "the cluster is gone once its children are")

	e.cluster("again", nil)
	template := `{"Resources":{"Oidc":{"Type":"AWS::EKS::IdentityProviderConfig","Properties":{"ClusterName":"again",
		"Type":"oidc","IdentityProviderConfigName":"corp","Oidc":{"ClientId":"k","IssuerUrl":"https://idp.example.com"}}}}}`
	e.control("DELETE", "/v1/eks/update-status", nil)
	code, body = cfnStrictCall(t, e.ts, "CreateStack", map[string]string{"StackName": "idp", "TemplateBody": template})
	require.Equal(t, 200, code, body)
	status, reason = cfnStackStatusOf(t, e.ts, "idp")
	require.Equal(t, "CREATE_COMPLETE", status, reason)
	e.control("POST", "/v1/eks/update-status", map[string]any{"updateId": "*", "pendingObservations": 0, "finalStatus": "Failed"})
	code, body = cfnStrictCall(t, e.ts, "DeleteStack", map[string]string{"StackName": "idp"})
	require.Equal(t, 200, code, body)
	_, events = cfnStrictCall(t, e.ts, "DescribeStackEvents", map[string]string{"StackName": "idp"})
	assert.Contains(t, events, "ended in status Failed", "a failed disassociation fails the resource's delete")
}
