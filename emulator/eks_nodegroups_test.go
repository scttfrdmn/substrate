package emulator_test

import (
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const eksTestNodeRole = "arn:aws:iam::123456789012:role/eks-node"

// nodegroupBody is the smallest CreateNodegroup body, with extra merged in.
func (e *eksEnv) nodegroupBody(name string, extra map[string]any) map[string]any {
	body := map[string]any{"nodegroupName": name, "nodeRole": eksTestNodeRole, "subnets": []string{e.subnetA, e.subnetB}}
	for k, v := range extra {
		body[k] = v
	}
	return body
}

func TestEKS_CreateNodegroupReportsThePublishedDefaults(t *testing.T) {
	t.Parallel()
	e := newEKSEnv(t)
	e.cluster("ngc", nil)
	ng := e.ok("POST", "/clusters/ngc/node-groups", e.nodegroupBody("workers", nil))["nodegroup"].(map[string]any)

	assert.Equal(t, "workers", ng["nodegroupName"])
	assert.Regexp(t, `^arn:aws:eks:us-east-1:123456789012:nodegroup/ngc/workers/[0-9a-f-]{36}$`, ng["nodegroupArn"])
	uuid := ng["nodegroupArn"].(string)[strings.LastIndex(ng["nodegroupArn"].(string), "/")+1:]
	assert.Equal(t, "ngc", ng["clusterName"])
	assert.Equal(t, "1.36", ng["version"])
	assert.Equal(t, "1.36.7-20261216", ng["releaseVersion"])
	assert.Equal(t, "ACTIVE", ng["status"])
	assert.Equal(t, "ON_DEMAND", ng["capacityType"])
	assert.Equal(t, "AL2023_x86_64_STANDARD", ng["amiType"])
	assert.Equal(t, []any{"t3.medium"}, ng["instanceTypes"])
	assert.InDelta(t, 20, ng["diskSize"], 0)
	assert.Equal(t, map[string]any{"minSize": 1.0, "maxSize": 2.0, "desiredSize": 2.0}, ng["scalingConfig"])
	assert.Equal(t, map[string]any{"maxUnavailable": 1.0}, ng["updateConfig"])
	assert.Equal(t, map[string]any{}, ng["labels"])
	assert.Equal(t, map[string]any{}, ng["tags"])
	assert.Equal(t, map[string]any{"issues": []any{}}, ng["health"])
	assert.Equal(t, map[string]any{"autoScalingGroups": []any{map[string]any{"name": "eks-workers-" + uuid}}}, ng["resources"])

	win := e.ok("POST", "/clusters/ngc/node-groups", e.nodegroupBody("win", map[string]any{"amiType": "WINDOWS_CORE_2022_x86_64"}))["nodegroup"].(map[string]any)
	assert.InDelta(t, 50, win["diskSize"], 0, "a Windows node group's disk defaults to 50 GiB")

	named := e.ok("POST", "/clusters/ngc/node-groups", e.nodegroupBody("named", map[string]any{
		"version":       "1.33",
		"instanceTypes": []string{"m7g.large"},
		"amiType":       "AL2023_ARM_64_STANDARD",
		"capacityType":  "SPOT",
		"diskSize":      40,
		"scalingConfig": map[string]any{"minSize": 0, "maxSize": 5, "desiredSize": 3},
		"labels":        map[string]string{"role": "batch"},
		"taints":        []any{map[string]any{"key": "dedicated", "value": "batch", "effect": "NO_SCHEDULE"}},
		"tags":          map[string]string{"team": "data"},
		"updateConfig":  map[string]any{"maxUnavailablePercentage": 25},
	}))["nodegroup"].(map[string]any)
	assert.Equal(t, "1.33", named["version"])
	assert.Equal(t, "1.33.13-20261216", named["releaseVersion"])
	assert.Equal(t, []any{"m7g.large"}, named["instanceTypes"])
	assert.Equal(t, "SPOT", named["capacityType"])
	assert.InDelta(t, 40, named["diskSize"], 0)
	assert.Equal(t, map[string]any{"minSize": 0.0, "maxSize": 5.0, "desiredSize": 3.0}, named["scalingConfig"])
	assert.Equal(t, map[string]any{"role": "batch"}, named["labels"])
	assert.Equal(t, []any{map[string]any{"key": "dedicated", "value": "batch", "effect": "NO_SCHEDULE"}}, named["taints"])
	assert.Equal(t, map[string]any{"maxUnavailablePercentage": 25.0}, named["updateConfig"])

	assert.Equal(t, []any{"named", "win", "workers"}, e.ok("GET", "/clusters/ngc/node-groups", nil)["nodegroups"])
	got := e.ok("GET", "/clusters/ngc/node-groups/workers", nil)["nodegroup"].(map[string]any)
	assert.Equal(t, ng["nodegroupArn"], got["nodegroupArn"])
}

func TestEKS_NodegroupWithALaunchTemplate(t *testing.T) {
	t.Parallel()
	e := newEKSEnv(t)
	e.cluster("ltc", nil)
	var lt struct {
		ID string `xml:"launchTemplate>launchTemplateId"`
	}
	e.ec2XML("CreateLaunchTemplate", map[string]string{
		"LaunchTemplateName": "nodes", "LaunchTemplateData.InstanceType": "m5.large",
	}, &lt)

	ng := e.ok("POST", "/clusters/ltc/node-groups", e.nodegroupBody("lt", map[string]any{
		"launchTemplate": map[string]any{"name": "nodes"},
	}))["nodegroup"].(map[string]any)
	assert.Equal(t, map[string]any{"name": "nodes", "id": lt.ID, "version": "1"}, ng["launchTemplate"])
	assert.NotContains(t, ng, "diskSize", "a launch template carries the disk")
	assert.NotContains(t, ng, "instanceTypes", "a launch template carries the instance type")

	for _, tc := range []struct {
		name string
		body map[string]any
		msg  string
	}{
		{"disk beside template", map[string]any{"launchTemplate": map[string]any{"name": "nodes"}, "diskSize": 30}, "Disk size must be specified within the launch template"},
		{"custom without template", map[string]any{"amiType": "CUSTOM"}, "Launch template details can't be null for Custom ami type node group"},
		{"unknown template", map[string]any{"launchTemplate": map[string]any{"name": "nope"}}, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			msg := e.refused(http.StatusBadRequest, "InvalidParameterException", "POST", "/clusters/ltc/node-groups", e.nodegroupBody("bad", tc.body))
			if tc.msg != "" {
				assert.Equal(t, tc.msg, msg)
			}
		})
	}
}

func TestEKS_CreateNodegroupRefusals(t *testing.T) {
	t.Parallel()
	e := newEKSEnv(t)
	e.cluster("refc", nil)
	e.ok("POST", "/clusters/refc/node-groups", e.nodegroupBody("taken", nil))
	for _, tc := range []struct {
		name   string
		body   map[string]any
		status int
		code   string
		msg    string
	}{
		{"long name", map[string]any{"nodegroupName": strings.Repeat("n", 64)}, 400, "InvalidParameterException", "nodeGroupName can't be longer than 63 characters!"},
		{"no role", map[string]any{"nodeRole": ""}, 400, "InvalidParameterException", "nodeRole is required."},
		{"no subnets", map[string]any{"subnets": []string{}}, 400, "InvalidParameterException", "subnets is required."},
		{"duplicate", map[string]any{"nodegroupName": "taken"}, 409, "ResourceInUseException", "NodeGroup already exists with name taken and cluster name refc"},
		{"old version", map[string]any{"version": "1.31"}, 400, "InvalidParameterException",
			"Cluster Kubernetes version 1.36 supports the following Nodegroup Kubernetes versions: [1.36, 1.35, 1.34, 1.33]"},
		{"al2 on 1.36", map[string]any{"amiType": "AL2_x86_64"}, 400, "InvalidRequestException", "AMI Type AL2_x86_64 is only supported for kubernetes versions 1.32 or earlier"},
		{"partial scaling", map[string]any{"scalingConfig": map[string]any{"minSize": 1}}, 400, "InvalidParameterException", ""},
		{"inverted scaling", map[string]any{"scalingConfig": map[string]any{"minSize": 3, "maxSize": 2, "desiredSize": 2}}, 400, "InvalidParameterException", ""},
		{"bad taint", map[string]any{"taints": []any{map[string]any{"key": "k", "effect": "NoSchedule"}}}, 400, "InvalidParameterException", ""},
		{"both unavailable", map[string]any{"updateConfig": map[string]any{"maxUnavailable": 1, "maxUnavailablePercentage": 10}}, 400, "InvalidParameterException", ""},
		{"other vpc subnet", map[string]any{"subnets": []string{e.otherA}}, 400, "InvalidParameterException", "Subnets specified must belong to the VPC"},
		{"bad capacity", map[string]any{"capacityType": "RESERVED"}, 400, "InvalidParameterException", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			body := e.nodegroupBody("refused", nil)
			for k, v := range tc.body {
				body[k] = v
			}
			msg := e.refused(tc.status, tc.code, "POST", "/clusters/refc/node-groups", body)
			if tc.msg != "" {
				assert.Equal(t, tc.msg, msg)
			}
		})
	}
	assert.Equal(t, "No cluster found for name: nope.",
		e.refused(404, "ResourceNotFoundException", "POST", "/clusters/nope/node-groups", e.nodegroupBody("x", nil)))
	assert.Equal(t, "The requested resource does not exist.",
		e.refused(404, "ResourceNotFoundException", "GET", "/clusters/refc/node-groups/missing", nil))
}

func TestEKS_UpdateNodegroupConfigAndVersion(t *testing.T) {
	t.Parallel()
	e := newEKSEnv(t)
	e.cluster("updc", map[string]any{"version": "1.35"})
	e.ok("POST", "/clusters/updc/node-groups", e.nodegroupBody("ng", map[string]any{
		"version": "1.34",
		"labels":  map[string]string{"keep": "1", "drop": "1"},
		"taints":  []any{map[string]any{"key": "a", "effect": "NO_SCHEDULE"}},
	}))

	update := e.ok("POST", "/clusters/updc/node-groups/ng/update-config", map[string]any{
		"scalingConfig": map[string]any{"desiredSize": 1},
		"labels":        map[string]any{"addOrUpdateLabels": map[string]string{"new": "2"}, "removeLabels": []string{"drop"}},
		"taints": map[string]any{
			"addOrUpdateTaints": []any{map[string]any{"key": "b", "value": "v", "effect": "NO_EXECUTE"}},
			"removeTaints":      []any{map[string]any{"key": "a", "effect": "NO_SCHEDULE"}},
		},
		"updateConfig": map[string]any{"maxUnavailable": 2},
	})["update"].(map[string]any)
	assert.Equal(t, "ConfigUpdate", update["type"])
	assert.Equal(t, "Successful", update["status"])
	types := []string{}
	for _, p := range update["params"].([]any) {
		types = append(types, p.(map[string]any)["type"].(string))
	}
	assert.Equal(t, []string{"LabelsToAdd", "LabelsToRemove", "TaintsToRemove", "TaintsToAdd", "DesiredSize", "MaxUnavailable"}, types)

	ng := e.ok("GET", "/clusters/updc/node-groups/ng", nil)["nodegroup"].(map[string]any)
	assert.Equal(t, map[string]any{"minSize": 1.0, "maxSize": 2.0, "desiredSize": 1.0}, ng["scalingConfig"])
	assert.Equal(t, map[string]any{"keep": "1", "new": "2"}, ng["labels"])
	assert.Equal(t, []any{map[string]any{"key": "b", "value": "v", "effect": "NO_EXECUTE"}}, ng["taints"])
	assert.Equal(t, map[string]any{"maxUnavailable": 2.0}, ng["updateConfig"])

	listed := e.ok("GET", "/clusters/updc/updates?nodegroupName=ng", nil)["updateIds"]
	assert.Equal(t, []any{update["id"]}, listed)
	assert.Equal(t, []any{}, e.ok("GET", "/clusters/updc/updates", nil)["updateIds"], "a node group's updates are not the cluster's")
	got := e.ok("GET", "/clusters/updc/updates/"+update["id"].(string)+"?nodegroupName=ng", nil)["update"].(map[string]any)
	assert.Equal(t, "Successful", got["status"])

	e.refused(400, "InvalidParameterException", "POST", "/clusters/updc/node-groups/ng/update-config", map[string]any{})
	e.refused(400, "InvalidParameterException", "POST", "/clusters/updc/node-groups/ng/update-config", map[string]any{
		"scalingConfig": map[string]any{"desiredSize": 9},
	})

	version := e.ok("POST", "/clusters/updc/node-groups/ng/update-version", map[string]any{})["update"].(map[string]any)
	assert.Equal(t, "VersionUpdate", version["type"])
	ng = e.ok("GET", "/clusters/updc/node-groups/ng", nil)["nodegroup"].(map[string]any)
	assert.Equal(t, "1.35", ng["version"], "an update-version naming none moves to the cluster's")
	assert.Equal(t, "1.35.11-20261216", ng["releaseVersion"])
	e.refused(400, "InvalidParameterException", "POST", "/clusters/updc/node-groups/ng/update-version", map[string]any{"version": "1.36"})
	e.refused(400, "InvalidParameterException", "POST", "/clusters/updc/node-groups/ng/update-version",
		map[string]any{"launchTemplate": map[string]any{"name": "x"}})
}

func TestEKS_DeleteNodegroupAndClusterDependencies(t *testing.T) {
	t.Parallel()
	e := newEKSEnv(t)
	e.cluster("depc", nil)
	e.ok("POST", "/clusters/depc/node-groups", e.nodegroupBody("ng", nil))

	assert.Equal(t, "Cluster has nodegroups attached", e.refused(409, "ResourceInUseException", "DELETE", "/clusters/depc", nil))
	deleted := e.ok("DELETE", "/clusters/depc/node-groups/ng", nil)["nodegroup"].(map[string]any)
	assert.Equal(t, "DELETING", deleted["status"])
	e.refused(404, "ResourceNotFoundException", "GET", "/clusters/depc/node-groups/ng", nil)
	assert.Equal(t, []any{}, e.ok("GET", "/clusters/depc/node-groups", nil)["nodegroups"])

	e.ok("POST", "/clusters/depc/fargate-profiles", map[string]any{
		"fargateProfileName": "fp", "podExecutionRoleArn": eksTestNodeRole, "selectors": []any{map[string]any{"namespace": "default"}},
	})
	assert.Equal(t, "Cluster has fargate profiles attached", e.refused(409, "ResourceInUseException", "DELETE", "/clusters/depc", nil))
	e.ok("DELETE", "/clusters/depc/fargate-profiles/fp", nil)
	e.ok("DELETE", "/clusters/depc", nil)
}

func TestEKS_FargateProfiles(t *testing.T) {
	t.Parallel()
	e := newEKSEnv(t)
	e.cluster("fpc", nil)
	body := func(name string, extra map[string]any) map[string]any {
		b := map[string]any{"fargateProfileName": name, "podExecutionRoleArn": eksTestNodeRole,
			"selectors": []any{map[string]any{"namespace": "kube-system", "labels": map[string]string{"k8s-app": "kube-dns"}}}}
		for k, v := range extra {
			b[k] = v
		}
		return b
	}
	fp := e.ok("POST", "/clusters/fpc/fargate-profiles", body("system", map[string]any{"tags": map[string]string{"a": "b"}}))["fargateProfile"].(map[string]any)
	assert.Regexp(t, `^arn:aws:eks:us-east-1:123456789012:fargateprofile/fpc/system/[0-9a-f-]{36}$`, fp["fargateProfileArn"])
	assert.Equal(t, "ACTIVE", fp["status"])
	assert.Equal(t, []any{e.subnetA, e.subnetB}, fp["subnets"], "a profile naming no subnets takes the cluster's")
	assert.Equal(t, []any{map[string]any{"namespace": "kube-system", "labels": map[string]any{"k8s-app": "kube-dns"}}}, fp["selectors"])
	assert.Equal(t, map[string]any{"a": "b"}, fp["tags"])

	sixSelectors := make([]any, 6)
	for i := range sixSelectors {
		sixSelectors[i] = map[string]any{"namespace": "ns"}
	}
	assert.Equal(t, "Request contains more than 5 Selectors",
		e.refused(400, "InvalidParameterException", "POST", "/clusters/fpc/fargate-profiles", body("six", map[string]any{"selectors": sixSelectors})))
	assert.Equal(t, "A Fargate Profile already exists with this name in this cluster.",
		e.refused(409, "ResourceInUseException", "POST", "/clusters/fpc/fargate-profiles", body("system", nil)))
	e.refused(400, "InvalidParameterException", "POST", "/clusters/fpc/fargate-profiles", body("no-ns", map[string]any{"selectors": []any{map[string]any{}}}))
	e.refused(400, "InvalidParameterException", "POST", "/clusters/fpc/fargate-profiles", body("no-role", map[string]any{"podExecutionRoleArn": ""}))
	e.refused(400, "InvalidParameterException", "POST", "/clusters/fpc/fargate-profiles", body("other-vpc", map[string]any{"subnets": []string{e.otherA}}))

	e.ok("POST", "/clusters/fpc/fargate-profiles", body("apps", map[string]any{"subnets": []string{e.subnetA}}))
	assert.Equal(t, []any{"apps", "system"}, e.ok("GET", "/clusters/fpc/fargate-profiles", nil)["fargateProfileNames"])
	got := e.ok("GET", "/clusters/fpc/fargate-profiles/apps", nil)["fargateProfile"].(map[string]any)
	assert.Equal(t, []any{e.subnetA}, got["subnets"])
	assert.Equal(t, "DELETING", e.ok("DELETE", "/clusters/fpc/fargate-profiles/apps", nil)["fargateProfile"].(map[string]any)["status"])
	e.refused(404, "ResourceNotFoundException", "GET", "/clusters/fpc/fargate-profiles/apps", nil)
	e.refused(404, "ResourceNotFoundException", "DELETE", "/clusters/fpc/fargate-profiles/apps", nil)
}

func TestEKS_Addons(t *testing.T) {
	t.Parallel()
	e := newEKSEnv(t)
	e.cluster("adc", map[string]any{"version": "1.34"})

	a := e.ok("POST", "/clusters/adc/addons", map[string]any{"addonName": "coredns", "tags": map[string]string{"x": "y"}})["addon"].(map[string]any)
	assert.Equal(t, "coredns", a["addonName"])
	assert.Equal(t, "v1.13.2-eksbuild.75", a["addonVersion"], "a create naming no version takes the catalog's for the cluster")
	assert.Regexp(t, `^arn:aws:eks:us-east-1:123456789012:addon/adc/coredns/[0-9a-f-]{36}$`, a["addonArn"])
	assert.Equal(t, "ACTIVE", a["status"])
	assert.Equal(t, "eks", a["publisher"])
	assert.Equal(t, "aws", a["owner"])
	assert.Equal(t, map[string]any{"x": "y"}, a["tags"])

	e.ok("POST", "/clusters/adc/addons", map[string]any{
		"addonName": "vpc-cni", "addonVersion": "v1.23.2-eksbuild.12",
		"serviceAccountRoleArn": eksTestNodeRole, "configurationValues": `{"env":{"ENABLE_PREFIX_DELEGATION":"true"}}`,
	})
	assert.Equal(t, "Addon already exists.", e.refused(409, "ResourceInUseException", "POST", "/clusters/adc/addons", map[string]any{"addonName": "coredns"}))
	assert.Equal(t, "Addon aws-ebs-csi-driver specified is not supported in 1.34 kubernetes version",
		e.refused(400, "InvalidParameterException", "POST", "/clusters/adc/addons", map[string]any{"addonName": "aws-ebs-csi-driver"}))
	assert.Equal(t, "Addon version specified is not supported",
		e.refused(400, "InvalidParameterException", "POST", "/clusters/adc/addons", map[string]any{"addonName": "kube-proxy", "addonVersion": "v1.37.0-eksbuild.51"}))
	e.refused(400, "InvalidParameterException", "POST", "/clusters/adc/addons", map[string]any{
		"addonName": "kube-proxy", "podIdentityAssociations": []any{map[string]any{"serviceAccount": "sa", "roleArn": eksTestNodeRole}},
	})
	e.refused(400, "InvalidParameterException", "POST", "/clusters/adc/addons", map[string]any{"addonName": "kube-proxy", "resolveConflicts": "MERGE"})

	assert.Equal(t, []any{"coredns", "vpc-cni"}, e.ok("GET", "/clusters/adc/addons", nil)["addons"])
	got := e.ok("GET", "/clusters/adc/addons/vpc-cni", nil)["addon"].(map[string]any)
	assert.Equal(t, eksTestNodeRole, got["serviceAccountRoleArn"])
	assert.Equal(t, `{"env":{"ENABLE_PREFIX_DELEGATION":"true"}}`, got["configurationValues"])

	update := e.ok("POST", "/clusters/adc/addons/vpc-cni/update", map[string]any{"serviceAccountRoleArn": "", "resolveConflicts": "OVERWRITE"})["update"].(map[string]any)
	assert.Equal(t, "AddonUpdate", update["type"])
	assert.NotContains(t, e.ok("GET", "/clusters/adc/addons/vpc-cni", nil)["addon"], "serviceAccountRoleArn")
	assert.Equal(t, []any{update["id"]}, e.ok("GET", "/clusters/adc/updates?addonName=vpc-cni", nil)["updateIds"])
	e.refused(400, "InvalidParameterException", "POST", "/clusters/adc/addons/vpc-cni/update", map[string]any{"addonVersion": "v0.0.1"})

	assert.Equal(t, "DELETING", e.ok("DELETE", "/clusters/adc/addons/coredns?preserve=true", nil)["addon"].(map[string]any)["status"])
	assert.Equal(t, "The requested resource does not exist.", e.refused(404, "ResourceNotFoundException", "GET", "/clusters/adc/addons/coredns", nil))
	e.refused(400, "InvalidParameterException", "DELETE", "/clusters/adc/addons/vpc-cni?preserve=maybe", nil)
}

func TestEKS_DescribeAddonVersions(t *testing.T) {
	t.Parallel()
	e := newEKSEnv(t)
	all := e.ok("GET", "/addons/supported-versions", nil)["addons"].([]any)
	names := []string{}
	for _, a := range all {
		names = append(names, a.(map[string]any)["addonName"].(string))
	}
	assert.Equal(t, []string{"coredns", "kube-proxy", "vpc-cni"}, names)

	coredns := e.ok("GET", "/addons/supported-versions?addonName=coredns&kubernetesVersion=1.33", nil)["addons"].([]any)
	require.Len(t, coredns, 1)
	info := coredns[0].(map[string]any)
	assert.Equal(t, "networking", info["type"])
	assert.Equal(t, "kube-system", info["defaultNamespace"])
	versions := info["addonVersions"].([]any)
	require.Len(t, versions, 1)
	v := versions[0].(map[string]any)
	assert.Equal(t, "v1.13.2-eksbuild.75", v["addonVersion"])
	assert.Contains(t, v["compatibilities"], map[string]any{"clusterVersion": "1.33", "platformVersions": []any{"*"}, "defaultVersion": true})

	assert.Equal(t, []any{}, e.ok("GET", "/addons/supported-versions?kubernetesVersion=1.20", nil)["addons"])
	assert.Equal(t, []any{}, e.ok("GET", "/addons/supported-versions?owners=aws-marketplace", nil)["addons"])
	assert.Len(t, e.ok("GET", "/addons/supported-versions?types=networking&publishers=eks", nil)["addons"], 3)
	page := e.ok("GET", "/addons/supported-versions?maxResults=2", nil)
	assert.Len(t, page["addons"], 2)
	rest := e.ok("GET", "/addons/supported-versions?maxResults=2&nextToken="+page["nextToken"].(string), nil)
	assert.Len(t, rest["addons"], 1)
}

// TestEKS_UpdateNodegroupVersionRefusesAL2PastOneThirtyTwo checks that an AL2 node group cannot be
// moved past Kubernetes 1.32, the limit CreateNodegroup applies too.
func TestEKS_UpdateNodegroupVersionRefusesAL2PastOneThirtyTwo(t *testing.T) {
	t.Parallel()
	e := newEKSEnv(t)
	e.cluster("al2", map[string]any{"version": "1.33"})
	e.ok("POST", "/clusters/al2/node-groups", e.nodegroupBody("legacy", map[string]any{"amiType": "AL2_x86_64", "version": "1.32"}))
	msg := e.refused(400, "InvalidRequestException", "POST", "/clusters/al2/node-groups/legacy/update-version", map[string]any{})
	assert.Equal(t, "AMI Type AL2_x86_64 is only supported for kubernetes versions 1.32 or earlier", msg)
	e.refused(400, "InvalidRequestException", "POST", "/clusters/al2/node-groups/legacy/update-version", map[string]any{"version": "1.33"})
	assert.Equal(t, "1.32", e.ok("GET", "/clusters/al2/node-groups/legacy", nil)["nodegroup"].(map[string]any)["version"])
	e.ok("POST", "/clusters/al2/node-groups/legacy/update-version", map[string]any{"version": "1.32"})
}
