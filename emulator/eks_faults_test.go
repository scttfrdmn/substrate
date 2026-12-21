package emulator_test

import (
	"context"
	"encoding/xml"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/scttfrdmn/substrate/emulator"
)

// eksFault names the store calls an [eksFaultState] fails: those of one method ("Get", "Put",
// "Delete" or "List") in one namespace, on keys, or listing prefixes, under prefix. The zero value
// fails nothing.
type eksFault struct {
	method, ns, prefix string
}

// eksFaultState fails the store calls its armed [eksFault] names.
type eksFaultState struct {
	emulator.StateManager
	mu    sync.Mutex
	fault eksFault
}

var errEKSFault = errors.New("eks test store fault")

func (s *eksFaultState) arm(f eksFault) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.fault = f
}

func (s *eksFaultState) fails(method, ns, key string) bool {
	s.mu.Lock()
	f := s.fault
	s.mu.Unlock()
	return f.method == method && f.ns == ns && strings.HasPrefix(key, f.prefix)
}

func (s *eksFaultState) Get(ctx context.Context, ns, key string) ([]byte, error) {
	if s.fails("Get", ns, key) {
		return nil, errEKSFault
	}
	return s.StateManager.Get(ctx, ns, key)
}

func (s *eksFaultState) Put(ctx context.Context, ns, key string, value []byte) error {
	if s.fails("Put", ns, key) {
		return errEKSFault
	}
	return s.StateManager.Put(ctx, ns, key, value)
}

func (s *eksFaultState) Delete(ctx context.Context, ns, key string) error {
	if s.fails("Delete", ns, key) {
		return errEKSFault
	}
	return s.StateManager.Delete(ctx, ns, key)
}

func (s *eksFaultState) List(ctx context.Context, ns, prefix string) ([]string, error) {
	if s.fails("List", ns, prefix) {
		return nil, errEKSFault
	}
	return s.StateManager.List(ctx, ns, prefix)
}

// newEKSFaultServer serves EC2 and EKS over state.
func newEKSFaultServer(t *testing.T, state emulator.StateManager) *httptest.Server {
	t.Helper()
	registry := emulator.NewPluginRegistry()
	tc := emulator.NewTimeController(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	logger := emulator.NewDefaultLogger(0, false)
	opts := map[string]any{"time_controller": tc, "registry": registry}
	for _, p := range []emulator.Plugin{&emulator.EC2Plugin{}, &emulator.EKSPlugin{}} {
		require.NoError(t, p.Initialize(t.Context(), emulator.PluginConfig{State: state, Logger: logger, Options: opts})) //nolint:contextcheck
		registry.Register(p)
	}
	store := emulator.NewEventStore(emulator.EventStoreConfig{Enabled: true, Backend: "memory"})
	ts := httptest.NewServer(emulator.NewServer(*emulator.DefaultConfig(), registry, store, state, tc, logger))
	t.Cleanup(ts.Close)
	return ts
}

// TestEKS_AFailedCreatorEntryLeavesNoCluster checks that a CreateCluster whose creator access entry
// cannot be stored leaves neither the cluster's record nor its cluster security group behind.
func TestEKS_AFailedCreatorEntryLeavesNoCluster(t *testing.T) {
	t.Parallel()
	state := &eksFaultState{StateManager: emulator.NewMemoryStateManager()}
	ts := newEKSFaultServer(t, state)
	send := func(host, method, path, contentType, body string) (int, string) {
		t.Helper()
		req, err := http.NewRequestWithContext(t.Context(), method, ts.URL+path, strings.NewReader(body))
		require.NoError(t, err)
		req.Host = host
		req.Header.Set("Content-Type", contentType)
		resp, err := http.DefaultClient.Do(req)
		require.NoError(t, err)
		raw, err := io.ReadAll(resp.Body)
		require.NoError(t, err)
		require.NoError(t, resp.Body.Close())
		return resp.StatusCode, string(raw)
	}
	ec2 := func(params url.Values, out any) {
		t.Helper()
		params.Set("Version", "2016-11-15")
		status, raw := send("ec2.us-east-1.amazonaws.com", "POST", "/", "application/x-www-form-urlencoded", params.Encode())
		require.Equal(t, http.StatusOK, status, raw)
		if out != nil {
			require.NoError(t, xml.Unmarshal([]byte(raw), out))
		}
	}
	var vpc struct {
		ID string `xml:"vpc>vpcId"`
	}
	ec2(url.Values{"Action": {"CreateVpc"}, "CidrBlock": {"10.80.0.0/16"}}, &vpc)
	subnets := make([]string, 2)
	for i, az := range []string{"us-east-1a", "us-east-1b"} {
		var sub struct {
			ID string `xml:"subnet>subnetId"`
		}
		ec2(url.Values{"Action": {"CreateSubnet"}, "VpcId": {vpc.ID}, "CidrBlock": {"10.80." + string(rune('1'+i)) + ".0/24"}, "AvailabilityZone": {az}}, &sub)
		subnets[i] = sub.ID
	}

	state.arm(eksFault{"Put", "eks", "accessentry:"})
	body := `{"name":"doomed","roleArn":"` + eksTestRole + `","resourcesVpcConfig":{"subnetIds":["` + subnets[0] + `","` + subnets[1] +
		`"]},"accessConfig":{"authenticationMode":"API"}}`
	status, raw := send("eks.us-east-1.amazonaws.com", "POST", "/clusters", "application/json", body)
	require.GreaterOrEqual(t, status, 500, raw)
	state.arm(eksFault{})

	status, raw = send("eks.us-east-1.amazonaws.com", "GET", "/clusters/doomed", "application/json", "")
	assert.Equal(t, http.StatusNotFound, status, "the cluster's record is removed: %s", raw)
	var groups struct {
		Names []string `xml:"securityGroupInfo>item>groupName"`
	}
	ec2(url.Values{"Action": {"DescribeSecurityGroups"}}, &groups)
	for _, name := range groups.Names {
		assert.NotContains(t, name, "eks-cluster-sg-doomed", "the cluster security group is deleted")
	}
	status, raw = send("eks.us-east-1.amazonaws.com", "POST", "/clusters", "application/json", body)
	assert.Equal(t, http.StatusOK, status, "the name is free to create again: %s", raw)
}

const (
	eksFaultUser   = "arn:aws:iam::123456789012:user/alice"
	eksFaultPolicy = "arn:aws:eks::aws:cluster-access-policy/AmazonEKSViewPolicy"
	eksFaultARN    = "arn:aws:eks:us-east-1:123456789012:cluster/c1"
)

// newEKSFaultFixture serves EKS over a store that fails what it is armed to, holding cluster c1
// with one of every child — a node group, an add-on, a Fargate profile, an access entry with a
// policy, an identity provider config and an update — and cluster c2, version 1.35, with only its
// creator's entry. It returns the update's ID.
func newEKSFaultFixture(t *testing.T) (*eksEnv, *eksFaultState, string) {
	t.Helper()
	state := &eksFaultState{StateManager: emulator.NewMemoryStateManager()}
	e := &eksEnv{t: t, ts: &emulator.TestServer{URL: newEKSFaultServer(t, state).URL}}
	e.vpc, e.subnetA, e.subnetB, e.subnetA2 = e.network("10.70")
	e.apiCluster("c1")
	e.cluster("c2", map[string]any{"version": "1.35", "accessConfig": map[string]any{"authenticationMode": "API"}})
	e.ok("POST", "/clusters/c1/node-groups", e.nodegroupBody("ng", nil))
	e.ok("POST", "/clusters/c1/addons", map[string]any{"addonName": "vpc-cni"})
	e.ok("POST", "/clusters/c1/fargate-profiles", map[string]any{
		"fargateProfileName": "fp", "podExecutionRoleArn": eksTestNodeRole, "selectors": []any{map[string]any{"namespace": "default"}},
	})
	e.ok("POST", "/clusters/c1/access-entries", map[string]any{"principalArn": eksFaultUser})
	e.ok("POST", eksEntryPath("c1", eksFaultUser)+"/access-policies", map[string]any{
		"policyArn": eksFaultPolicy, "accessScope": map[string]any{"type": "cluster"},
	})
	e.ok("POST", "/clusters/c1/identity-provider-configs/associate", map[string]any{"oidc": map[string]any{
		"identityProviderConfigName": "corp", "issuerUrl": "https://issuer.example.com", "clientId": "kubernetes",
	}})
	update := e.ok("POST", "/clusters/c1/update-config", map[string]any{"logging": map[string]any{
		"clusterLogging": []any{map[string]any{"types": []string{"api"}, "enabled": true}},
	}})["update"].(map[string]any)
	return e, state, update["id"].(string)
}

// TestEKS_StoreFaultsAreServerErrors checks that a store failure on any read, write, delete or
// listing an operation makes answers the request with a server error, rather than an answer drawn
// from what the store did not return.
func TestEKS_StoreFaultsAreServerErrors(t *testing.T) {
	t.Parallel()
	idp := map[string]any{"identityProviderConfig": map[string]any{"type": "oidc", "name": "corp"}}
	oidc := map[string]any{"oidc": map[string]any{"identityProviderConfigName": "other", "issuerUrl": "https://o.example.com", "clientId": "k"}}
	logging := map[string]any{"logging": map[string]any{"clusterLogging": []any{map[string]any{"types": []string{"audit"}, "enabled": true}}}}
	entry := eksEntryPath("c1", eksFaultUser)
	tags := "/tags/" + url.PathEscape(eksFaultARN)
	cases := []struct {
		name         string
		fault        eksFault
		method, path string
		body         any
	}{
		{"describe cluster, read", eksFault{"Get", "eks", "cluster:"}, "GET", "/clusters/c1", nil},
		{"describe cluster, observe", eksFault{"Get", "eks-cluster-ctrl", ""}, "GET", "/clusters/c1", nil},
		{"list clusters, list", eksFault{"List", "eks", "cluster:"}, "GET", "/clusters", nil},
		{"list clusters, read", eksFault{"Get", "eks", "cluster:"}, "GET", "/clusters", nil},
		{"delete cluster, list children", eksFault{"List", "eks", "nodegroup:"}, "DELETE", "/clusters/c2", nil},
		{"delete cluster, seed", eksFault{"Get", "eks-cluster-ctrl", ""}, "DELETE", "/clusters/c2", nil},
		{"delete cluster, delete", eksFault{"Delete", "eks", "cluster:"}, "DELETE", "/clusters/c2", nil},
		{"delete cluster, delete children", eksFault{"Delete", "eks", "accessentry:"}, "DELETE", "/clusters/c2", nil},
		{"update config, store cluster", eksFault{"Put", "eks", "cluster:"}, "POST", "/clusters/c1/update-config", logging},
		{"update config, store update", eksFault{"Put", "eks", "update:"}, "POST", "/clusters/c1/update-config", logging},
		{"update config, seed", eksFault{"Get", "eks-update-ctrl", ""}, "POST", "/clusters/c1/update-config", logging},
		{"update version, store cluster", eksFault{"Put", "eks", "cluster:"}, "POST", "/clusters/c2/updates", map[string]any{"version": "1.36"}},
		{"update version, store update", eksFault{"Put", "eks", "update:"}, "POST", "/clusters/c2/updates", map[string]any{"version": "1.36"}},
		{"describe update, read", eksFault{"Get", "eks", "update:"}, "GET", "/clusters/c1/updates/{update}", nil},
		{"describe update, observe", eksFault{"Get", "eks-update-ctrl", ""}, "GET", "/clusters/c1/updates/{update}", nil},
		{"list updates, list", eksFault{"List", "eks", "update:"}, "GET", "/clusters/c1/updates", nil},
		{"list updates, read", eksFault{"Get", "eks", "update:"}, "GET", "/clusters/c1/updates", nil},
		{"associate config, list", eksFault{"List", "eks", "idpconfig:"}, "POST", "/clusters/c2/identity-provider-configs/associate", oidc},
		{"associate config, store", eksFault{"Put", "eks", "idpconfig:"}, "POST", "/clusters/c2/identity-provider-configs/associate", oidc},
		{"associate config, store update", eksFault{"Put", "eks", "update:"}, "POST", "/clusters/c2/identity-provider-configs/associate", oidc},
		{"describe config, read", eksFault{"Get", "eks", "idpconfig:"}, "POST", "/clusters/c1/identity-provider-configs/describe", idp},
		{"disassociate config, read", eksFault{"Get", "eks", "idpconfig:"}, "POST", "/clusters/c1/identity-provider-configs/disassociate", idp},
		{"disassociate config, store update", eksFault{"Put", "eks", "update:"}, "POST", "/clusters/c1/identity-provider-configs/disassociate", idp},
		{"disassociate config, delete", eksFault{"Delete", "eks", "idpconfig:"}, "POST", "/clusters/c1/identity-provider-configs/disassociate", idp},
		{"list configs, list", eksFault{"List", "eks", "idpconfig:"}, "GET", "/clusters/c1/identity-provider-configs", nil},
		{"describe node group, read", eksFault{"Get", "eks", "nodegroup:"}, "GET", "/clusters/c1/node-groups/ng", nil},
		{"describe node group, observe", eksFault{"Get", "eks-nodegroup-ctrl", ""}, "GET", "/clusters/c1/node-groups/ng", nil},
		{"list node groups, list", eksFault{"List", "eks", "nodegroup:"}, "GET", "/clusters/c1/node-groups", nil},
		{"list node groups, read", eksFault{"Get", "eks", "nodegroup:"}, "GET", "/clusters/c1/node-groups", nil},
		{"delete node group, seed", eksFault{"Get", "eks-nodegroup-ctrl", ""}, "DELETE", "/clusters/c1/node-groups/ng", nil},
		{"delete node group, delete", eksFault{"Delete", "eks", "nodegroup:"}, "DELETE", "/clusters/c1/node-groups/ng", nil},
		{"update node group, store", eksFault{"Put", "eks", "nodegroup:"}, "POST", "/clusters/c1/node-groups/ng/update-config",
			map[string]any{"scalingConfig": map[string]any{"minSize": 1, "maxSize": 3, "desiredSize": 3}}},
		{"update node group, store update", eksFault{"Put", "eks", "update:"}, "POST", "/clusters/c1/node-groups/ng/update-config",
			map[string]any{"scalingConfig": map[string]any{"minSize": 1, "maxSize": 3, "desiredSize": 3}}},
		{"node group version, store", eksFault{"Put", "eks", "nodegroup:"}, "POST", "/clusters/c1/node-groups/ng/update-version", map[string]any{}},
		{"node group version, store update", eksFault{"Put", "eks", "update:"}, "POST", "/clusters/c1/node-groups/ng/update-version", map[string]any{}},
		{"create node group, store", eksFault{"Put", "eks", "nodegroup:"}, "POST", "/clusters/c1/node-groups", nil},
		{"create node group, store entry", eksFault{"Put", "eks", "accessentry:"}, "POST", "/clusters/c2/node-groups", nil},
		{"describe add-on, read", eksFault{"Get", "eks", "addon:"}, "GET", "/clusters/c1/addons/vpc-cni", nil},
		{"describe add-on, observe", eksFault{"Get", "eks-addon-ctrl", ""}, "GET", "/clusters/c1/addons/vpc-cni", nil},
		{"list add-ons, list", eksFault{"List", "eks", "addon:"}, "GET", "/clusters/c1/addons", nil},
		{"list add-ons, read", eksFault{"Get", "eks", "addon:"}, "GET", "/clusters/c1/addons", nil},
		{"list add-ons, observe", eksFault{"Get", "eks-addon-ctrl", ""}, "GET", "/clusters/c1/addons", nil},
		{"update add-on, store", eksFault{"Put", "eks", "addon:"}, "POST", "/clusters/c1/addons/vpc-cni/update", map[string]any{"configurationValues": "{}"}},
		{"update add-on, store update", eksFault{"Put", "eks", "update:"}, "POST", "/clusters/c1/addons/vpc-cni/update", map[string]any{"configurationValues": "{}"}},
		{"delete add-on, seed", eksFault{"Get", "eks-addon-ctrl", ""}, "DELETE", "/clusters/c1/addons/vpc-cni", nil},
		{"delete add-on, delete", eksFault{"Delete", "eks", "addon:"}, "DELETE", "/clusters/c1/addons/vpc-cni", nil},
		{"create add-on, store", eksFault{"Put", "eks", "addon:"}, "POST", "/clusters/c1/addons", map[string]any{"addonName": "coredns"}},
		{"describe profile, read", eksFault{"Get", "eks", "fargateprofile:"}, "GET", "/clusters/c1/fargate-profiles/fp", nil},
		{"describe profile, observe", eksFault{"Get", "eks-fargateprofile-ctrl", ""}, "GET", "/clusters/c1/fargate-profiles/fp", nil},
		{"list profiles, list", eksFault{"List", "eks", "fargateprofile:"}, "GET", "/clusters/c1/fargate-profiles", nil},
		{"list profiles, read", eksFault{"Get", "eks", "fargateprofile:"}, "GET", "/clusters/c1/fargate-profiles", nil},
		{"delete profile, seed", eksFault{"Get", "eks-fargateprofile-ctrl", ""}, "DELETE", "/clusters/c1/fargate-profiles/fp", nil},
		{"delete profile, delete", eksFault{"Delete", "eks", "fargateprofile:"}, "DELETE", "/clusters/c1/fargate-profiles/fp", nil},
		{"create profile, list", eksFault{"List", "eks", "fargateprofile:"}, "POST", "/clusters/c1/fargate-profiles", nil},
		{"create profile, store", eksFault{"Put", "eks", "fargateprofile:"}, "POST", "/clusters/c1/fargate-profiles", nil},
		{"describe entry, read", eksFault{"Get", "eks", "accessentry:"}, "GET", entry, nil},
		{"list entries, list", eksFault{"List", "eks", "accessentry:"}, "GET", "/clusters/c1/access-entries", nil},
		{"update entry, store", eksFault{"Put", "eks", "accessentry:"}, "POST", entry, map[string]any{"kubernetesGroups": []string{"devs"}}},
		{"delete entry, delete", eksFault{"Delete", "eks", "accessentry:"}, "DELETE", entry, nil},
		{"create entry, store", eksFault{"Put", "eks", "accessentry:"}, "POST", "/clusters/c1/access-entries",
			map[string]any{"principalArn": "arn:aws:iam::123456789012:user/bob"}},
		{"associate policy, store", eksFault{"Put", "eks", "accessentry:"}, "POST", entry + "/access-policies",
			map[string]any{"policyArn": "arn:aws:eks::aws:cluster-access-policy/AmazonEKSEditPolicy", "accessScope": map[string]any{"type": "cluster"}}},
		{"disassociate policy, store", eksFault{"Put", "eks", "accessentry:"}, "DELETE", entry + "/access-policies/" + url.PathEscape(eksFaultPolicy), nil},
		{"list policies, read", eksFault{"Get", "eks", "accessentry:"}, "GET", entry + "/access-policies", nil},
		{"tag, store", eksFault{"Put", "eks", "cluster:"}, "POST", tags, map[string]any{"tags": map[string]string{"k": "v"}}},
		{"tag, read", eksFault{"Get", "eks", "cluster:"}, "POST", tags, map[string]any{"tags": map[string]string{"k": "v"}}},
		{"untag, store", eksFault{"Put", "eks", "cluster:"}, "DELETE", tags + "?tagKeys=k", nil},
		{"untag, read", eksFault{"Get", "eks", "cluster:"}, "DELETE", tags + "?tagKeys=k", nil},
		{"list tags, read", eksFault{"Get", "eks", "cluster:"}, "GET", tags, nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			e, state, update := newEKSFaultFixture(t)
			body := tc.body
			switch {
			case body != nil:
			case strings.HasSuffix(tc.path, "/node-groups"):
				body = e.nodegroupBody("ng2", nil)
			case strings.HasSuffix(tc.path, "/fargate-profiles"):
				body = map[string]any{"fargateProfileName": "fp2", "podExecutionRoleArn": eksTestNodeRole,
					"selectors": []any{map[string]any{"namespace": "batch"}}}
			}
			state.arm(tc.fault)
			status, _, raw := e.call(tc.method, strings.ReplaceAll(tc.path, "{update}", update), body)
			state.arm(eksFault{})
			assert.GreaterOrEqual(t, status, 500, "%s %s: %s", tc.method, tc.path, raw)
		})
	}
}
