package emulator_test

import (
	"context"
	"encoding/xml"
	"net/http"
	"runtime"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/scttfrdmn/substrate/emulator"
)

// A VPC endpoint request decides every refusal and every address before it writes, and puts the
// store back as it found it when a write fails part way (#1718, #1739).

// vpceFaultRule faults one call to method on a key under prefix, the one after the first skip
// of them, and lets every other through, so the restore that follows a fault is not faulted too.
type vpceFaultRule struct {
	method, prefix string
	skip           int
	fired          bool
}

// vpceWriteFaults is a store that faults the calls its rules name.
type vpceWriteFaults struct {
	emulator.StateManager
	mu    sync.Mutex
	rules []vpceFaultRule
}

func (m *vpceWriteFaults) arm(rules ...vpceFaultRule) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.rules = rules
}

func (m *vpceWriteFaults) faults(method, key string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	for i := range m.rules {
		r := &m.rules[i]
		if r.fired || r.method != method || !strings.HasPrefix(key, r.prefix) {
			continue
		}
		if r.skip > 0 {
			r.skip--
			return false
		}
		r.fired = true
		return true
	}
	return false
}

func (m *vpceWriteFaults) Get(ctx context.Context, ns, key string) ([]byte, error) {
	if m.faults("Get", key) {
		return nil, errENIFault
	}
	return m.StateManager.Get(ctx, ns, key)
}

func (m *vpceWriteFaults) Put(ctx context.Context, ns, key string, value []byte) error {
	if m.faults("Put", key) {
		return errENIFault
	}
	return m.StateManager.Put(ctx, ns, key, value)
}

func (m *vpceWriteFaults) Delete(ctx context.Context, ns, key string) error {
	if m.faults("Delete", key) {
		return errENIFault
	}
	return m.StateManager.Delete(ctx, ns, key)
}

// vpceStore returns every record the store holds in the EC2 namespace and the endpoint
// progression's, keyed by namespace and key.
func vpceStore(t *testing.T, sm emulator.StateManager) map[string]string {
	t.Helper()
	out := map[string]string{}
	for _, ns := range []string{"ec2", "ec2-vpce-ctrl"} {
		keys, err := sm.List(t.Context(), ns, "")
		require.NoError(t, err)
		for _, key := range keys {
			data, err := sm.Get(t.Context(), ns, key)
			require.NoError(t, err)
			out[ns+"/"+key] = string(data)
		}
	}
	return out
}

// vpceWritesWorld is the endpoint fixture on a faulting store, with a third subnet, a second
// route table, a security group, a gateway endpoint to S3 on the main table and an interface
// endpoint to KMS in subnet A.
type vpceWritesWorld struct {
	vpceFixture
	state   *vpceWriteFaults
	subnetC string
	rtb2    string
	group   string
	gw      vpceItem
	ifc     vpceItem
}

func newVpceWritesWorld(t *testing.T) vpceWritesWorld {
	t.Helper()
	state := &vpceWriteFaults{StateManager: emulator.NewMemoryStateManager()}
	w := vpceWritesWorld{vpceFixture: newVpceFixtureOn(t, newEC2TestServerWithState(t, state)), state: state}
	w.subnetC = vpceSubnet(t, w.vpceFixture, "10.60.3.0/24", "us-east-1c")
	var rtb struct {
		ID string `xml:"routeTable>routeTableId"`
	}
	require.NoError(t, xml.Unmarshal(w.call(map[string]string{"Action": "CreateRouteTable", "VpcId": w.vpc}), &rtb))
	w.rtb2 = rtb.ID
	w.group = ec2CreateSG(t, w.ts, "vpce-writes", "vpce writes", w.vpc)
	w.gw = vpceGateway(t, w.vpceFixture)
	w.ifc, _ = vpceCreate(t, w.vpceFixture, map[string]string{
		"VpcEndpointType": "Interface", "ServiceName": "com.amazonaws.us-east-1.kms", "SubnetId.1": w.subnetA,
	})
	return w
}

// TestEC2VpcEndpoints_ARefusedAllocationWritesNothing pins that an address refusal answered for a
// later subnet leaves no interface in an earlier one: the request's store is as it found it, and
// the subnet the refused request would have used can still be deleted.
func TestEC2VpcEndpoints_ARefusedAllocationWritesNothing(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		prep func(t *testing.T, w vpceWritesWorld) map[string]string
		code string
	}{
		{"create, a later subnet's address held", func(t *testing.T, w vpceWritesWorld) map[string]string {
			w.call(map[string]string{"Action": "CreateNetworkInterface", "SubnetId": w.subnetC, "PrivateIpAddress": "10.60.3.10"})
			return map[string]string{
				"Action": "CreateVpcEndpoint", "VpcId": w.vpc, "VpcEndpointType": "Interface",
				"ServiceName": "com.amazonaws.us-east-1.ssm", "PrivateDnsEnabled": "false",
				"SubnetId.1": w.subnetB, "SubnetId.2": w.subnetC,
				"SubnetConfiguration.1.SubnetId": w.subnetB, "SubnetConfiguration.1.Ipv4": "10.60.2.20",
				"SubnetConfiguration.2.SubnetId": w.subnetC, "SubnetConfiguration.2.Ipv4": "10.60.3.10",
			}
		}, "InvalidIPAddress.InUse"},
		{"modify, an added subnet full", func(t *testing.T, w vpceWritesWorld) map[string]string {
			full := vpceSubnet(t, w.vpceFixture, "10.60.4.0/28", "us-east-1d")
			w.call(map[string]string{"Action": "CreateNetworkInterface", "SubnetId": full, "SecondaryPrivateIpAddressCount": "10"})
			return map[string]string{
				"Action": "ModifyVpcEndpoint", "VpcEndpointId": w.ifc.ID,
				"RemoveSubnetId.1": w.subnetA, "AddSubnetId.1": w.subnetB, "AddSubnetId.2": full,
			}
		}, "InsufficientFreeAddressesInSubnet"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			w := newVpceWritesWorld(t)
			params := tc.prep(t, w)
			before := vpceStore(t, w.state.StateManager)
			code, _ := vpceRefusal(t, w.ts, params)
			assert.Equal(t, tc.code, code)
			assert.Equal(t, before, vpceStore(t, w.state.StateManager), "a refused request writes nothing")
			w.call(map[string]string{"Action": "DeleteSubnet", "SubnetId": w.subnetB})
		})
	}
}

// TestEC2VpcEndpoints_AFailedWriteRestoresTheStore pins that a store fault on any write after the
// first leaves every record the request had changed as it was.
func TestEC2VpcEndpoints_AFailedWriteRestoresTheStore(t *testing.T) {
	t.Parallel()
	ssm := "com.amazonaws.us-east-1.ssm"
	interfaceCreate := func(w vpceWritesWorld) map[string]string {
		return map[string]string{
			"Action": "CreateVpcEndpoint", "VpcId": w.vpc, "VpcEndpointType": "Interface", "ServiceName": ssm,
			"PrivateDnsEnabled": "false", "SubnetId.1": w.subnetB, "SubnetId.2": w.subnetC,
		}
	}
	gatewayCreate := func(w vpceWritesWorld) map[string]string {
		return map[string]string{
			"Action": "CreateVpcEndpoint", "VpcId": w.vpc, "ServiceName": "com.amazonaws.us-east-1.dynamodb",
			"RouteTableId.1": w.mainRTB, "RouteTableId.2": w.rtb2, "ClientToken": "restore",
		}
	}
	associateRTB2 := func(_ *testing.T, w vpceWritesWorld) {
		w.call(map[string]string{"Action": "ModifyVpcEndpoint", "VpcEndpointId": w.gw.ID, "AddRouteTableId.1": w.rtb2})
	}
	// countdownStarted seeds every endpoint's progression and spends one observation of each, so
	// each endpoint's countdown counter holds a value the request must put back.
	countdownStarted := func(t *testing.T, w vpceWritesWorld) {
		require.Equal(t, http.StatusOK, vpceSeed(t, w.ts, `{"vpcEndpointId":"*","pendingObservations":3}`))
		vpceDescribe(t, w.vpceFixture, nil)
	}
	interfaceMove := func(w vpceWritesWorld) map[string]string {
		return map[string]string{
			"Action": "ModifyVpcEndpoint", "VpcEndpointId": w.ifc.ID, "RemoveSubnetId.1": w.subnetA,
			"AddSubnetId.1": w.subnetB,
		}
	}
	deleteBoth := func(w vpceWritesWorld) map[string]string {
		return map[string]string{"Action": "DeleteVpcEndpoints", "VpcEndpointId.1": w.gw.ID, "VpcEndpointId.2": w.ifc.ID}
	}
	cases := []struct {
		name  string
		prep  func(t *testing.T, w vpceWritesWorld)
		call  func(w vpceWritesWorld) map[string]string
		rules []vpceFaultRule
	}{
		{"create, the second interface", nil, interfaceCreate, []vpceFaultRule{{method: "Put", prefix: "eni:", skip: 1}}},
		{"create, the endpoint", nil, interfaceCreate, []vpceFaultRule{{method: "Put", prefix: "vpce:"}}},
		{"create, the address books", nil, interfaceCreate, []vpceFaultRule{{method: "Put", prefix: "ipalloc:", skip: 1}}},
		{"create, the second route", nil, gatewayCreate, []vpceFaultRule{{method: "Put", prefix: "rtb:", skip: 1}}},
		{"create, the client token", nil, gatewayCreate, []vpceFaultRule{{method: "Put", prefix: "vpce_token:"}}},
		{"create, the countdown restart", nil, gatewayCreate, []vpceFaultRule{{method: "Delete", prefix: "observed:"}}},
		{"create, the address books after the countdown restart", countdownStarted, interfaceCreate, []vpceFaultRule{{method: "Put", prefix: "ipalloc:"}}},
		{"modify, the endpoint after its interfaces", nil, func(w vpceWritesWorld) map[string]string {
			return map[string]string{
				"Action": "ModifyVpcEndpoint", "VpcEndpointId": w.ifc.ID, "RemoveSubnetId.1": w.subnetA,
				"AddSubnetId.1": w.subnetB, "AddSecurityGroupId.1": w.group,
			}
		}, []vpceFaultRule{{method: "Put", prefix: "vpce:"}}},
		{"modify, the endpoint after its groups", nil, func(w vpceWritesWorld) map[string]string {
			return map[string]string{
				"Action": "ModifyVpcEndpoint", "VpcEndpointId": w.ifc.ID, "AddSubnetId.1": w.subnetB,
				"AddSecurityGroupId.1": w.group,
			}
		}, []vpceFaultRule{{method: "Put", prefix: "vpce:"}}},
		{"modify, the address books", nil, interfaceMove, []vpceFaultRule{{method: "Put", prefix: "ipalloc:", skip: 1}}},
		{"modify, the countdown restart", countdownStarted, interfaceMove, []vpceFaultRule{{method: "Delete", prefix: "observed:"}}},
		{"modify, the address books after the countdown restart", countdownStarted, interfaceMove, []vpceFaultRule{{method: "Put", prefix: "ipalloc:"}}},
		{"modify, the endpoint after its routes", nil, func(w vpceWritesWorld) map[string]string {
			return map[string]string{
				"Action": "ModifyVpcEndpoint", "VpcEndpointId": w.gw.ID, "RemoveRouteTableId.1": w.mainRTB,
				"AddRouteTableId.1": w.rtb2,
			}
		}, []vpceFaultRule{{method: "Put", prefix: "vpce:"}}},
		{"delete, the second endpoint", nil, deleteBoth, []vpceFaultRule{{method: "Put", prefix: "vpce:", skip: 1}}},
		{"delete, the address books", nil, deleteBoth, []vpceFaultRule{{method: "Put", prefix: "ipalloc:"}}},
		{"delete, the second countdown restart", countdownStarted, deleteBoth, []vpceFaultRule{{method: "Delete", prefix: "observed:", skip: 1}}},
		{"delete, the address books after the countdown restarts", countdownStarted, deleteBoth, []vpceFaultRule{{method: "Put", prefix: "ipalloc:"}}},
		{"delete route table, the endpoint", associateRTB2, func(w vpceWritesWorld) map[string]string {
			return map[string]string{"Action": "DeleteRouteTable", "RouteTableId": w.rtb2}
		}, []vpceFaultRule{{method: "Put", prefix: "vpce:"}}},
		{"delete route table, the table", associateRTB2, func(w vpceWritesWorld) map[string]string {
			return map[string]string{"Action": "DeleteRouteTable", "RouteTableId": w.rtb2}
		}, []vpceFaultRule{{method: "Delete", prefix: "rtb:"}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			w := newVpceWritesWorld(t)
			if tc.prep != nil {
				tc.prep(t, w)
			}
			params := tc.call(w)
			before := vpceStore(t, w.state.StateManager)
			w.state.arm(tc.rules...)
			resp := ec2Request(t, w.ts, params)
			_ = resp.Body.Close()
			w.state.arm()
			assert.Equal(t, http.StatusInternalServerError, resp.StatusCode, "%v", params)
			assert.Equal(t, before, vpceStore(t, w.state.StateManager), "the store is as the request found it")
		})
	}

	t.Run("a restore that fails too", func(t *testing.T) {
		t.Parallel()
		w := newVpceWritesWorld(t)
		w.state.arm(vpceFaultRule{method: "Put", prefix: "vpce:"}, vpceFaultRule{method: "Delete", prefix: "eni:"})
		resp := ec2Request(t, w.ts, interfaceCreate(w))
		_ = resp.Body.Close()
		assert.Equal(t, http.StatusInternalServerError, resp.StatusCode)
	})
	t.Run("a prior read that fails", func(t *testing.T) {
		t.Parallel()
		w := newVpceWritesWorld(t)
		associateRTB2(t, w)
		before := vpceStore(t, w.state.StateManager)
		w.state.arm(vpceFaultRule{method: "Get", prefix: "rtb:", skip: 1})
		resp := ec2Request(t, w.ts, map[string]string{"Action": "DeleteRouteTable", "RouteTableId": w.rtb2})
		_ = resp.Body.Close()
		w.state.arm()
		assert.Equal(t, http.StatusInternalServerError, resp.StatusCode)
		assert.Equal(t, before, vpceStore(t, w.state.StateManager))
	})
}

// TestEC2VpcEndpoints_AnEndpointsRouteIsTheEndpointsToChange pins that DeleteRoute and
// ReplaceRoute refuse the route a gateway endpoint owns, and still change a route to a Gateway
// Load Balancer endpoint.
func TestEC2VpcEndpoints_AnEndpointsRouteIsTheEndpointsToChange(t *testing.T) {
	t.Parallel()
	f := newVpceFixture(t)
	igw := vpceIGW(t, f)
	gw := vpceGateway(t, f)
	pl := vpcePrefixListID(t, f, "com.amazonaws.us-east-1.s3")
	before := vpceRoutes(t, f, f.mainRTB)
	for _, params := range []map[string]string{
		{"Action": "DeleteRoute", "RouteTableId": f.mainRTB, "DestinationPrefixListId": pl},
		{"Action": "ReplaceRoute", "RouteTableId": f.mainRTB, "DestinationPrefixListId": pl, "GatewayId": igw},
	} {
		code, msg := vpceRefusal(t, f.ts, params)
		assert.Equal(t, "InvalidParameterValue", code, params["Action"])
		assert.Contains(t, msg, gw.ID, params["Action"])
		assert.Contains(t, msg, "ModifyVpcEndpoint", params["Action"])
	}
	assert.Equal(t, before, vpceRoutes(t, f, f.mainRTB), "the refused requests change no route")

	gwlb := "vpce-0123456789abcdef0"
	f.call(map[string]string{"Action": "CreateRoute", "RouteTableId": f.mainRTB, "DestinationCidrBlock": "192.0.2.0/24", "VpcEndpointId": gwlb})
	f.call(map[string]string{"Action": "ReplaceRoute", "RouteTableId": f.mainRTB, "DestinationCidrBlock": "192.0.2.0/24", "VpcEndpointId": "vpce-0fedcba9876543210"})
	var replaced []string
	for _, r := range vpceRoutes(t, f, f.mainRTB) {
		if r.CIDR == "192.0.2.0/24" {
			replaced = append(replaced, r.Gateway)
		}
	}
	assert.Equal(t, []string{"vpce-0fedcba9876543210"}, replaced, "a Gateway Load Balancer endpoint's route is replaceable")
	f.call(map[string]string{"Action": "DeleteRoute", "RouteTableId": f.mainRTB, "DestinationCidrBlock": "192.0.2.0/24"})
	assert.Equal(t, before, vpceRoutes(t, f, f.mainRTB), "and deletable")
}

// TestEC2VpcEndpoints_DeletingARouteTableDropsItFromItsEndpoints pins that a deleted route table
// leaves the routeTableIdSet of every gateway endpoint associated with it.
func TestEC2VpcEndpoints_DeletingARouteTableDropsItFromItsEndpoints(t *testing.T) {
	t.Parallel()
	w := newVpceWritesWorld(t)
	dynamo, _ := vpceCreate(t, w.vpceFixture, map[string]string{
		"ServiceName": "com.amazonaws.us-east-1.dynamodb", "RouteTableId.1": w.rtb2, "RouteTableId.2": w.mainRTB,
	})
	w.call(map[string]string{"Action": "ModifyVpcEndpoint", "VpcEndpointId": w.gw.ID, "AddRouteTableId.1": w.rtb2})
	w.call(map[string]string{"Action": "DeleteRouteTable", "RouteTableId": w.rtb2})
	items, _ := vpceDescribe(t, w.vpceFixture, nil)
	tables := map[string][]string{}
	for _, it := range items {
		tables[it.ID] = it.RouteTables
	}
	assert.Equal(t, map[string][]string{
		w.gw.ID:   {w.mainRTB},
		dynamo.ID: {w.mainRTB},
		w.ifc.ID:  nil,
	}, tables)
}

// TestEC2VpcEndpoints_AFailedTokenScopeRestoresTheOthers pins that a client token recorded through
// the endpoint request's write journal leaves no key under its first scope when the write under
// its second fails. A CreateVpcEndpoint token is Regional, under one scope, so the journaled
// record is driven directly with two.
func TestEC2VpcEndpoints_AFailedTokenScopeRestoresTheOthers(t *testing.T) {
	t.Parallel()
	state := &vpceWriteFaults{StateManager: emulator.NewMemoryStateManager()}
	scopes := []string{"scope-a", "scope-b"}
	state.arm(vpceFaultRule{method: "Put", prefix: "vpce_token:123456789012/us-east-1/scope-b/"})
	err := emulator.RecordScopedClientTokenForTest(state, scopes, "vpce-0123456789abcdef0")
	require.ErrorIs(t, err, errENIFault)
	assert.Empty(t, vpceStore(t, state.StateManager), "the first scope's key is put back")

	require.NoError(t, emulator.RecordScopedClientTokenForTest(state, scopes, "vpce-0123456789abcdef0"))
	assert.Len(t, vpceStore(t, state.StateManager), 2, "one key per scope")
}

// TestEC2VpcEndpoints_ARegroupHoldsTheInterfaceLock pins that a ModifyVpcEndpoint changing only an
// endpoint's groups rewrites its interfaces under addrMu, so a CreateTags naming one of them, which
// takes addrMu and not sgMu, waits for the rewrite rather than being overwritten by it.
func TestEC2VpcEndpoints_ARegroupHoldsTheInterfaceLock(t *testing.T) {
	t.Parallel()
	state := &pcxFaultState{StateManager: emulator.NewMemoryStateManager()}
	f := newVpceFixtureOn(t, newEC2TestServerWithState(t, state))
	ep, _ := vpceCreate(t, f, map[string]string{
		"VpcEndpointType": "Interface", "ServiceName": "com.amazonaws.us-east-1.kms", "SubnetId.1": f.subnetA,
	})
	require.Len(t, ep.Interfaces, 1)
	eni := ep.Interfaces[0]
	group := ec2CreateSG(t, f.ts, "regroup", "regroup", f.vpc)

	regroup := &pcxHook{method: "Put", prefix: "eni:", reached: make(chan struct{}), release: make(chan struct{})}
	state.hook(regroup)
	modified := make(chan int, 1)
	go func() {
		status, _ := pcxRegionCallNoT(f.ts, "us-east-1", map[string]string{
			"Action": "ModifyVpcEndpoint", "VpcEndpointId": ep.ID, "AddSecurityGroupId.1": group,
		})
		modified <- status
	}()
	<-regroup.reached
	// CreateTags reads the interface's record only once it holds addrMu, so the read arriving
	// while the modify is held means the modify does not hold it. Give the read every chance to
	// arrive, then let the modify go.
	tagRead := &pcxHook{method: "Get", prefix: "eni:", reached: make(chan struct{})}
	state.hook(tagRead)
	tagged := make(chan int, 1)
	go func() {
		status, _ := pcxRegionCallNoT(f.ts, "us-east-1", map[string]string{
			"Action": "CreateTags", "ResourceId.1": eni, "Tag.1.Key": "team", "Tag.1.Value": "net",
		})
		tagged <- status
	}()
	readWhileHeld := false
	for range 200_000 {
		select {
		case <-tagRead.reached:
			readWhileHeld = true
		default:
			runtime.Gosched()
		}
		if readWhileHeld {
			break
		}
	}
	close(regroup.release)
	assert.False(t, readWhileHeld, "CreateTags read the interface while the regroup was rewriting it")
	require.Equal(t, http.StatusOK, <-modified)
	require.Equal(t, http.StatusOK, <-tagged)

	var doc struct {
		Groups []string `xml:"networkInterfaceSet>item>groupSet>item>groupId"`
		Tags   []string `xml:"networkInterfaceSet>item>tagSet>item>key"`
	}
	require.NoError(t, xml.Unmarshal(f.call(map[string]string{
		"Action": "DescribeNetworkInterfaces", "NetworkInterfaceId.1": eni,
	}), &doc))
	assert.Contains(t, doc.Groups, group, "the regroup is kept")
	assert.Equal(t, []string{"team"}, doc.Tags, "and so is the tag written while it was held")
}
