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

// eksFaultState faults Put for keys under an armed prefix.
type eksFaultState struct {
	emulator.StateManager
	mu     sync.Mutex
	prefix string
}

var errEKSFault = errors.New("eks test store fault")

func (s *eksFaultState) arm(prefix string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.prefix = prefix
}

func (s *eksFaultState) Put(ctx context.Context, ns, key string, value []byte) error {
	s.mu.Lock()
	prefix := s.prefix
	s.mu.Unlock()
	if prefix != "" && strings.HasPrefix(key, prefix) {
		return errEKSFault
	}
	return s.StateManager.Put(ctx, ns, key, value)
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

	state.arm("accessentry:")
	body := `{"name":"doomed","roleArn":"` + eksTestRole + `","resourcesVpcConfig":{"subnetIds":["` + subnets[0] + `","` + subnets[1] +
		`"]},"accessConfig":{"authenticationMode":"API"}}`
	status, raw := send("eks.us-east-1.amazonaws.com", "POST", "/clusters", "application/json", body)
	require.GreaterOrEqual(t, status, 500, raw)
	state.arm("")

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
