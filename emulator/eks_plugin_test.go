package emulator_test

import (
	"encoding/json"
	"encoding/xml"
	"io"
	"net/http"
	"net/url"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/scttfrdmn/substrate/emulator"
)

// eksEnv is a test server holding a VPC in 10.70.0.0/16 with a subnet in each of two zones, a
// second subnet in the first zone, and a second VPC in 192.168.0.0/16 with two subnets of its own:
// what a cluster is created in.
type eksEnv struct {
	t        *testing.T
	ts       *emulator.TestServer
	vpc      string
	subnetA  string
	subnetB  string
	subnetA2 string
	otherVPC string
	otherA   string
	otherB   string
}

const eksTestRole = "arn:aws:iam::123456789012:role/eks-cluster"

func newEKSEnv(t *testing.T, opts ...emulator.TestServerOption) *eksEnv {
	t.Helper()
	e := &eksEnv{t: t, ts: emulator.StartTestServer(t, opts...)}
	e.vpc, e.subnetA, e.subnetB, e.subnetA2 = e.network("10.70")
	e.otherVPC, e.otherA, e.otherB, _ = e.network("192.168")
	return e
}

// network creates a VPC in {prefix}.0.0/16 with subnets in us-east-1a, us-east-1b and us-east-1a.
func (e *eksEnv) network(prefix string) (vpc, a, b, a2 string) {
	e.t.Helper()
	var v struct {
		ID string `xml:"vpc>vpcId"`
	}
	e.ec2XML("CreateVpc", map[string]string{"CidrBlock": prefix + ".0.0/16"}, &v)
	ids := make([]string, 3)
	for i, s := range []struct{ cidr, az string }{
		{prefix + ".1.0/24", "us-east-1a"}, {prefix + ".2.0/24", "us-east-1b"}, {prefix + ".3.0/24", "us-east-1a"},
	} {
		var sub struct {
			ID string `xml:"subnet>subnetId"`
		}
		e.ec2XML("CreateSubnet", map[string]string{"VpcId": v.ID, "CidrBlock": s.cidr, "AvailabilityZone": s.az}, &sub)
		ids[i] = sub.ID
	}
	return v.ID, ids[0], ids[1], ids[2]
}

// ec2XML sends one EC2 query request, requires a 200 and decodes the body into out.
func (e *eksEnv) ec2XML(action string, params map[string]string, out any) []byte {
	e.t.Helper()
	form := url.Values{"Action": {action}, "Version": {"2016-11-15"}}
	for k, v := range params {
		form.Set(k, v)
	}
	req, err := http.NewRequestWithContext(e.t.Context(), http.MethodPost, e.ts.URL+"/", strings.NewReader(form.Encode()))
	require.NoError(e.t, err)
	req.Host = "ec2.us-east-1.amazonaws.com"
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	resp, err := http.DefaultClient.Do(req)
	require.NoError(e.t, err)
	body, err := io.ReadAll(resp.Body)
	require.NoError(e.t, err)
	require.NoError(e.t, resp.Body.Close())
	require.Equal(e.t, http.StatusOK, resp.StatusCode, "%s: %s", action, body)
	if out != nil {
		require.NoError(e.t, xml.Unmarshal(body, out), "%s: %s", action, body)
	}
	return body
}

// call sends one EKS request and returns the status, the decoded body and the raw bytes.
func (e *eksEnv) call(method, path string, body any) (int, map[string]any, []byte) {
	e.t.Helper()
	var reader io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		require.NoError(e.t, err)
		reader = strings.NewReader(string(raw))
	}
	req, err := http.NewRequestWithContext(e.t.Context(), method, e.ts.URL+path, reader)
	require.NoError(e.t, err)
	req.Host = "eks.us-east-1.amazonaws.com"
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	require.NoError(e.t, err)
	raw, err := io.ReadAll(resp.Body)
	require.NoError(e.t, err)
	require.NoError(e.t, resp.Body.Close())
	var out map[string]any
	if len(raw) > 0 {
		require.NoError(e.t, json.Unmarshal(raw, &out), "%s %s: %s", method, path, raw)
	}
	if resp.StatusCode >= 300 {
		if out == nil {
			out = map[string]any{}
		}
		out["__type"] = resp.Header.Get("X-Amzn-Errortype")
	}
	return resp.StatusCode, out, raw
}

// ok sends one EKS request and requires a 200.
func (e *eksEnv) ok(method, path string, body any) map[string]any {
	e.t.Helper()
	status, out, raw := e.call(method, path, body)
	require.Equal(e.t, http.StatusOK, status, "%s %s: %s", method, path, raw)
	return out
}

// refused sends one EKS request and requires it refused with status and code, returning the
// message.
func (e *eksEnv) refused(status int, code, method, path string, body any) string {
	e.t.Helper()
	got, out, raw := e.call(method, path, body)
	require.Equal(e.t, status, got, "%s %s: %s", method, path, raw)
	assert.Truef(e.t, strings.HasPrefix(out["__type"].(string), code), "%s %s: want %s, got %v (%s)", method, path, code, out["__type"], raw)
	msg, _ := out["message"].(string)
	return msg
}

// control sends one control-plane request and requires a 2xx.
func (e *eksEnv) control(method, path string, body any) {
	e.t.Helper()
	var reader io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		require.NoError(e.t, err)
		reader = strings.NewReader(string(raw))
	}
	req, err := http.NewRequestWithContext(e.t.Context(), method, e.ts.URL+path, reader)
	require.NoError(e.t, err)
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	require.NoError(e.t, err)
	raw, err := io.ReadAll(resp.Body)
	require.NoError(e.t, err)
	require.NoError(e.t, resp.Body.Close())
	require.Less(e.t, resp.StatusCode, 300, "%s %s: %s", method, path, raw)
}

// clusterBody is the smallest CreateCluster body, with extra merged in.
func (e *eksEnv) clusterBody(name string, extra map[string]any) map[string]any {
	body := map[string]any{
		"name":               name,
		"roleArn":            eksTestRole,
		"resourcesVpcConfig": map[string]any{"subnetIds": []string{e.subnetA, e.subnetB}},
	}
	for k, v := range extra {
		body[k] = v
	}
	return body
}

// cluster creates a cluster and returns its create response's cluster member.
func (e *eksEnv) cluster(name string, extra map[string]any) map[string]any {
	e.t.Helper()
	return e.ok("POST", "/clusters", e.clusterBody(name, extra))["cluster"].(map[string]any)
}

// apiCluster creates a cluster whose authentication mode admits access entries.
func (e *eksEnv) apiCluster(name string) map[string]any {
	e.t.Helper()
	return e.cluster(name, map[string]any{"accessConfig": map[string]any{"authenticationMode": "API"}})
}

func TestEKS_CreateClusterReportsThePublishedDefaults(t *testing.T) {
	t.Parallel()
	e := newEKSEnv(t)
	c := e.cluster("defaults", nil)

	assert.Equal(t, "defaults", c["name"])
	assert.Equal(t, "arn:aws:eks:us-east-1:123456789012:cluster/defaults", c["arn"])
	assert.Equal(t, "1.36", c["version"])
	assert.Equal(t, "eks.19", c["platformVersion"])
	assert.Equal(t, "ACTIVE", c["status"])
	assert.Equal(t, eksTestRole, c["roleArn"])
	assert.Regexp(t, `^https://[0-9A-F]{32}\.yl4\.us-east-1\.eks\.amazonaws\.com$`, c["endpoint"])
	host := strings.Split(strings.TrimPrefix(c["endpoint"].(string), "https://"), ".")[0]
	assert.Equal(t, "https://oidc.eks.us-east-1.amazonaws.com/id/"+host, c["identity"].(map[string]any)["oidc"].(map[string]any)["issuer"])
	assert.NotEmpty(t, c["certificateAuthority"].(map[string]any)["data"])

	vpc := c["resourcesVpcConfig"].(map[string]any)
	assert.Equal(t, e.vpc, vpc["vpcId"])
	assert.Equal(t, true, vpc["endpointPublicAccess"])
	assert.Equal(t, false, vpc["endpointPrivateAccess"])
	assert.Equal(t, []any{"0.0.0.0/0"}, vpc["publicAccessCidrs"])
	assert.Equal(t, []any{}, vpc["securityGroupIds"])
	assert.Regexp(t, `^sg-[0-9a-f]+$`, vpc["clusterSecurityGroupId"])

	knc := c["kubernetesNetworkConfig"].(map[string]any)
	assert.Equal(t, "172.20.0.0/16", knc["serviceIpv4Cidr"], "a VPC in 10.0.0.0/8 takes 172.20.0.0/16")
	assert.Equal(t, "ipv4", knc["ipFamily"])
	assert.Equal(t, map[string]any{"authenticationMode": "CONFIG_MAP"}, c["accessConfig"])
	assert.Equal(t, map[string]any{"supportType": "EXTENDED"}, c["upgradePolicy"])
	assert.Equal(t, map[string]any{}, c["tags"])
	assert.Equal(t, map[string]any{"issues": []any{}}, c["health"])
	assert.Equal(t, false, c["deletionProtection"])
	logging := c["logging"].(map[string]any)["clusterLogging"].([]any)
	require.Len(t, logging, 1)
	assert.Equal(t, map[string]any{"types": []any{"api", "audit", "authenticator", "controllerManager", "scheduler"}, "enabled": false}, logging[0])

	other := e.cluster("other-vpc", map[string]any{"resourcesVpcConfig": map[string]any{"subnetIds": []string{e.otherA, e.otherB}}})
	assert.Equal(t, "10.100.0.0/16", other["kubernetesNetworkConfig"].(map[string]any)["serviceIpv4Cidr"],
		"a VPC outside 10.0.0.0/8 takes 10.100.0.0/16")
}

func TestEKS_CreateClusterCarriesWhatTheRequestNames(t *testing.T) {
	t.Parallel()
	e := newEKSEnv(t)
	c := e.cluster("named", map[string]any{
		"version":                 "1.34",
		"tags":                    map[string]string{"team": "infra"},
		"logging":                 map[string]any{"clusterLogging": []any{map[string]any{"types": []string{"audit", "api"}, "enabled": true}}},
		"kubernetesNetworkConfig": map[string]any{"serviceIpv4Cidr": "10.200.0.0/16"},
		"resourcesVpcConfig": map[string]any{
			"subnetIds": []string{e.subnetA, e.subnetB}, "endpointPrivateAccess": true, "endpointPublicAccess": false,
		},
		"accessConfig":       map[string]any{"authenticationMode": "API_AND_CONFIG_MAP"},
		"upgradePolicy":      map[string]any{"supportType": "STANDARD"},
		"deletionProtection": true,
		"computeConfig":      map[string]any{"enabled": false},
	})
	assert.Equal(t, "1.34", c["version"])
	assert.Equal(t, "eks.39", c["platformVersion"])
	assert.Equal(t, map[string]any{"team": "infra"}, c["tags"])
	assert.Equal(t, "10.200.0.0/16", c["kubernetesNetworkConfig"].(map[string]any)["serviceIpv4Cidr"])
	vpc := c["resourcesVpcConfig"].(map[string]any)
	assert.Equal(t, true, vpc["endpointPrivateAccess"])
	assert.Equal(t, false, vpc["endpointPublicAccess"])
	assert.Equal(t, "API_AND_CONFIG_MAP", c["accessConfig"].(map[string]any)["authenticationMode"])
	assert.Equal(t, "STANDARD", c["upgradePolicy"].(map[string]any)["supportType"])
	assert.Equal(t, true, c["deletionProtection"])
	assert.Equal(t, map[string]any{"enabled": false}, c["computeConfig"])
	logging := c["logging"].(map[string]any)["clusterLogging"].([]any)
	require.Len(t, logging, 2)
	assert.Equal(t, map[string]any{"types": []any{"api", "audit"}, "enabled": true}, logging[0])

	e.refused(http.StatusBadRequest, "InvalidRequestException", "DELETE", "/clusters/named", nil)
}

func TestEKS_CreateClusterRefusals(t *testing.T) {
	t.Parallel()
	e := newEKSEnv(t)
	e.cluster("taken", nil)
	sixSGs := []string{"sg-1", "sg-2", "sg-3", "sg-4", "sg-5", "sg-6"}
	for _, tc := range []struct {
		name   string
		body   map[string]any
		status int
		code   string
		msg    string
	}{
		{"no name", map[string]any{"name": ""}, 400, "InvalidParameterException", "name is required."},
		{"bad name", map[string]any{"name": "-bad"}, 400, "InvalidParameterException", ""},
		{"bad role", map[string]any{"roleArn": "role/x"}, 400, "InvalidParameterException", ""},
		{"no vpc config", map[string]any{"resourcesVpcConfig": nil}, 400, "InvalidParameterException", "resourcesVpcConfig is required."},
		{"old version", map[string]any{"version": "1.30"}, 400, "InvalidParameterException", "unsupported Kubernetes version 1.30"},
		{"bad mode", map[string]any{"accessConfig": map[string]any{"authenticationMode": "OIDC"}}, 400, "InvalidParameterException", ""},
		{"six sgs", map[string]any{"resourcesVpcConfig": map[string]any{"subnetIds": []string{e.subnetA, e.subnetB}, "securityGroupIds": sixSGs}},
			400, "InvalidParameterException", "You can specify up to five security groups."},
		{"duplicate", map[string]any{"name": "taken"}, 409, "ResourceInUseException", "Cluster already exists with name: taken"},
		{"unknown subnet", map[string]any{"resourcesVpcConfig": map[string]any{"subnetIds": []string{"subnet-0000000000000000f", e.subnetB}}},
			400, "InvalidParameterException", "The subnet ID 'subnet-0000000000000000f' does not exist"},
		{"one zone", map[string]any{"resourcesVpcConfig": map[string]any{"subnetIds": []string{e.subnetA, e.subnetA2}}},
			400, "InvalidParameterException", "Subnets specified must be in at least two different AZs"},
		{"two vpcs", map[string]any{"resourcesVpcConfig": map[string]any{"subnetIds": []string{e.subnetA, e.otherB}}},
			400, "InvalidParameterException", "Subnets specified must belong to the VPC"},
		{"public service cidr", map[string]any{"kubernetesNetworkConfig": map[string]any{"serviceIpv4Cidr": "8.8.0.0/16"}}, 400, "InvalidParameterException", ""},
		{"overlapping service cidr", map[string]any{"kubernetesNetworkConfig": map[string]any{"serviceIpv4Cidr": "10.70.0.0/16"}}, 400, "InvalidParameterException", ""},
		{"bad log type", map[string]any{"logging": map[string]any{"clusterLogging": []any{map[string]any{"types": []string{"kubelet"}, "enabled": true}}}},
			400, "InvalidParameterException", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			body := e.clusterBody("refused", nil)
			for k, v := range tc.body {
				if v == nil {
					delete(body, k)
					continue
				}
				body[k] = v
			}
			msg := e.refused(tc.status, tc.code, "POST", "/clusters", body)
			if tc.msg != "" {
				assert.Equal(t, tc.msg, msg)
			}
		})
	}
	e.refused(http.StatusNotFound, "ResourceNotFoundException", "GET", "/clusters/refused", nil)
}

func TestEKS_ClusterDescribeListDelete(t *testing.T) {
	t.Parallel()
	e := newEKSEnv(t)
	for _, name := range []string{"c", "a", "b"} {
		e.cluster(name, nil)
	}
	got := e.ok("GET", "/clusters/a", nil)["cluster"].(map[string]any)
	assert.Equal(t, "a", got["name"])

	assert.Equal(t, []any{"a", "b", "c"}, e.ok("GET", "/clusters", nil)["clusters"])
	first := e.ok("GET", "/clusters?maxResults=2", nil)
	assert.Equal(t, []any{"a", "b"}, first["clusters"])
	next := first["nextToken"].(string)
	second := e.ok("GET", "/clusters?maxResults=2&nextToken="+url.QueryEscape(next), nil)
	assert.Equal(t, []any{"c"}, second["clusters"])
	assert.NotContains(t, second, "nextToken")
	e.refused(400, "InvalidParameterException", "GET", "/clusters?maxResults=0", nil)
	e.refused(400, "InvalidParameterException", "GET", "/clusters?nextToken=bogus", nil)

	deleted := e.ok("DELETE", "/clusters/b", nil)["cluster"].(map[string]any)
	assert.Equal(t, "DELETING", deleted["status"])
	assert.Equal(t, "No cluster found for name: b.", e.refused(404, "ResourceNotFoundException", "GET", "/clusters/b", nil))
	assert.Equal(t, []any{"a", "c"}, e.ok("GET", "/clusters", nil)["clusters"])
	e.refused(404, "ResourceNotFoundException", "DELETE", "/clusters/b", nil)
}

func TestEKS_ClusterSecurityGroupLivesInEC2(t *testing.T) {
	t.Parallel()
	e := newEKSEnv(t)
	c := e.cluster("sg-owner", nil)
	sgID := c["resourcesVpcConfig"].(map[string]any)["clusterSecurityGroupId"].(string)

	var described struct {
		Groups []struct {
			ID          string `xml:"groupId"`
			Name        string `xml:"groupName"`
			Description string `xml:"groupDescription"`
			VpcID       string `xml:"vpcId"`
			Tags        []struct {
				Key   string `xml:"key"`
				Value string `xml:"value"`
			} `xml:"tagSet>item"`
		} `xml:"securityGroupInfo>item"`
	}
	e.ec2XML("DescribeSecurityGroups", map[string]string{"GroupId.1": sgID}, &described)
	require.Len(t, described.Groups, 1)
	g := described.Groups[0]
	assert.Regexp(t, `^eks-cluster-sg-sg-owner-\d{10}$`, g.Name)
	assert.Equal(t, e.vpc, g.VpcID)
	assert.Equal(t, "EKS created security group applied to ENI that is attached to EKS Control Plane master nodes, as well as any managed workloads.", g.Description)
	tags := map[string]string{}
	for _, tag := range g.Tags {
		tags[tag.Key] = tag.Value
	}
	assert.Equal(t, map[string]string{
		"Name": g.Name, "aws:eks:cluster-name": "sg-owner", "kubernetes.io/cluster/sg-owner": "owned",
	}, tags)

	e.ok("DELETE", "/clusters/sg-owner", nil)
	body := e.ec2XML("DescribeSecurityGroups", map[string]string{"Filter.1.Name": "group-id", "Filter.1.Value.1": sgID}, nil)
	assert.NotContains(t, string(body), sgID, "DeleteCluster deletes the cluster security group")
}

func TestEKS_UpdateClusterConfigRecordsAnUpdate(t *testing.T) {
	t.Parallel()
	e := newEKSEnv(t)
	e.cluster("upd", nil)

	update := e.ok("POST", "/clusters/upd/update-config", map[string]any{
		"logging": map[string]any{"clusterLogging": []any{map[string]any{"types": []string{"api"}, "enabled": true}}},
	})["update"].(map[string]any)
	assert.Equal(t, "LoggingUpdate", update["type"])
	assert.Equal(t, "Successful", update["status"])
	assert.Equal(t, []any{}, update["errors"])
	id := update["id"].(string)

	got := e.ok("GET", "/clusters/upd/updates/"+id, nil)["update"].(map[string]any)
	assert.Equal(t, id, got["id"])
	assert.Equal(t, "Successful", got["status"])
	assert.Equal(t, []any{id}, e.ok("GET", "/clusters/upd/updates", nil)["updateIds"])
	logging := e.ok("GET", "/clusters/upd", nil)["cluster"].(map[string]any)["logging"].(map[string]any)["clusterLogging"].([]any)
	assert.Equal(t, map[string]any{"types": []any{"api"}, "enabled": true}, logging[0])

	tags := e.ok("POST", "/clusters/upd/update-config", map[string]any{
		"resourcesVpcConfig": map[string]any{"endpointPrivateAccess": true},
	})["update"].(map[string]any)
	assert.Equal(t, "EndpointAccessUpdate", tags["type"])

	e.refused(400, "InvalidParameterException", "POST", "/clusters/upd/update-config", map[string]any{})
	e.refused(400, "InvalidParameterException", "POST", "/clusters/upd/update-config", map[string]any{
		"logging":            map[string]any{"clusterLogging": []any{map[string]any{"types": []string{"api"}, "enabled": false}}},
		"resourcesVpcConfig": map[string]any{"endpointPrivateAccess": false},
	})
	e.refused(404, "ResourceNotFoundException", "GET", "/clusters/upd/updates/00000000-0000-0000-0000-000000000000", nil)
	e.refused(404, "ResourceNotFoundException", "GET", "/clusters/upd/updates/"+id+"?nodegroupName=ng", nil)
}

func TestEKS_UpdateClusterVersionTakesTheNextMinor(t *testing.T) {
	t.Parallel()
	e := newEKSEnv(t)
	e.cluster("ver", map[string]any{"version": "1.34"})

	msg := e.refused(400, "InvalidParameterException", "POST", "/clusters/ver/updates", map[string]any{"version": "1.36"})
	assert.Equal(t, "Unsupported Kubernetes minor version update from 1.34 to 1.36", msg)

	update := e.ok("POST", "/clusters/ver/updates", map[string]any{"version": "1.35"})["update"].(map[string]any)
	assert.Equal(t, "VersionUpdate", update["type"])
	c := e.ok("GET", "/clusters/ver", nil)["cluster"].(map[string]any)
	assert.Equal(t, "1.35", c["version"])
	assert.Equal(t, "eks.29", c["platformVersion"])
}

func TestEKS_UnroutedPathsAreUnknownOperations(t *testing.T) {
	t.Parallel()
	e := newEKSEnv(t)
	for _, tc := range []struct{ method, path string }{
		{"PUT", "/clusters"},
		{"GET", "/clusters/a/node-groups/b/c"},
		{"GET", "/clusters/a/addons/b/c"},
		{"GET", "/clusters/a/identity-provider-configs/describe"},
		{"PATCH", "/clusters/a"},
	} {
		status, _, raw := e.call(tc.method, tc.path, nil)
		assert.GreaterOrEqualf(t, status, 400, "%s %s: %s", tc.method, tc.path, raw)
	}
}

// eksJSONReader encodes body as a request body.
func eksJSONReader(t *testing.T, body any) io.Reader {
	t.Helper()
	raw, err := json.Marshal(body)
	require.NoError(t, err)
	return strings.NewReader(string(raw))
}

// TestEKS_AReferencedClusterSecurityGroupOutlivesItsCluster checks that a cluster security group
// another group's rule references is left behind by DeleteCluster, as EKS leaves it, so the rule
// never names a group that does not exist, and that its owner can delete it once the rule is gone.
func TestEKS_AReferencedClusterSecurityGroupOutlivesItsCluster(t *testing.T) {
	t.Parallel()
	e := newEKSEnv(t)
	c := e.cluster("referenced", nil)
	sgID := c["resourcesVpcConfig"].(map[string]any)["clusterSecurityGroupId"].(string)
	var nodes struct {
		ID string `xml:"groupId"`
	}
	e.ec2XML("CreateSecurityGroup", map[string]string{"GroupName": "nodes", "GroupDescription": "nodes", "VpcId": e.vpc}, &nodes)
	rule := map[string]string{"GroupId": nodes.ID, "IpPermissions.1.IpProtocol": "tcp", "IpPermissions.1.FromPort": "443",
		"IpPermissions.1.ToPort": "443", "IpPermissions.1.Groups.1.GroupId": sgID}
	e.ec2XML("AuthorizeSecurityGroupIngress", rule, nil)

	e.ok("DELETE", "/clusters/referenced", nil)
	e.refused(404, "ResourceNotFoundException", "GET", "/clusters/referenced", nil)
	body := e.ec2XML("DescribeSecurityGroups", map[string]string{"Filter.1.Name": "group-id", "Filter.1.Value.1": sgID}, nil)
	assert.Contains(t, string(body), sgID, "the referenced group is left behind")

	e.ec2XML("RevokeSecurityGroupIngress", rule, nil)
	e.ec2XML("DeleteSecurityGroup", map[string]string{"GroupId": sgID}, nil)
	body = e.ec2XML("DescribeSecurityGroups", map[string]string{"Filter.1.Name": "group-id", "Filter.1.Value.1": sgID}, nil)
	assert.NotContains(t, string(body), sgID)
}
