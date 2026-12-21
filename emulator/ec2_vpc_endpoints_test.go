package emulator_test

import (
	"encoding/json"
	"encoding/xml"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/scttfrdmn/substrate/emulator"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// VPC endpoints, gateway and interface, and the prefix lists and endpoint services they name
// (#1718).

// vpceItem is a VpcEndpoint as a caller decodes it.
type vpceItem struct {
	ID            string   `xml:"vpcEndpointId"`
	Type          string   `xml:"vpcEndpointType"`
	VpcID         string   `xml:"vpcId"`
	ServiceName   string   `xml:"serviceName"`
	State         string   `xml:"state"`
	Policy        string   `xml:"policyDocument"`
	RouteTables   []string `xml:"routeTableIdSet>item"`
	Subnets       []string `xml:"subnetIdSet>item"`
	Groups        []string `xml:"groupSet>item>groupId"`
	GroupNames    []string `xml:"groupSet>item>groupName"`
	IPAddressType string   `xml:"ipAddressType"`
	DNSRecordType string   `xml:"dnsOptions>dnsRecordIpType"`
	PrivateDNS    bool     `xml:"privateDnsEnabled"`
	Requester     bool     `xml:"requesterManaged"`
	Interfaces    []string `xml:"networkInterfaceIdSet>item"`
	DNSEntries    []struct {
		Name string `xml:"dnsName"`
		Zone string `xml:"hostedZoneId"`
	} `xml:"dnsEntrySet>item"`
	Created       string         `xml:"creationTimestamp"`
	Tags          []describedTag `xml:"tagSet>item"`
	OwnerID       string         `xml:"ownerId"`
	ServiceRegion string         `xml:"serviceRegion"`
	LastError     *struct {
		Code    string `xml:"code"`
		Message string `xml:"message"`
	} `xml:"lastError"`
}

// vpceFixture is a VPC with DNS hostnames enabled, two subnets in different zones and one main
// route table, on a frozen clock.
type vpceFixture struct {
	ts      *httptest.Server
	call    func(map[string]string) []byte
	vpc     string
	subnetA string
	subnetB string
	mainRTB string
}

func newVpceFixture(t *testing.T) vpceFixture {
	t.Helper()
	return newVpceFixtureOn(t, newEC2TestServerFrozenClock(t))
}

func newVpceFixtureOn(t *testing.T, ts *httptest.Server) vpceFixture {
	t.Helper()
	f := vpceFixture{ts: ts}
	f.call = ec2CallHTTP(t, func(p map[string]string) *http.Response { return ec2Request(t, ts, p) })
	f.vpc = ec2CreateVPC(t, ts, "10.60.0.0/16")
	f.call(map[string]string{"Action": "ModifyVpcAttribute", "VpcId": f.vpc, "EnableDnsHostnames.Value": "true"})
	f.subnetA = vpceSubnet(t, f, "10.60.1.0/24", "us-east-1a")
	f.subnetB = vpceSubnet(t, f, "10.60.2.0/24", "us-east-1b")
	var rtbs struct {
		IDs []string `xml:"routeTableSet>item>routeTableId"`
	}
	require.NoError(t, xml.Unmarshal(f.call(ec2OneFilter("DescribeRouteTables", "vpc-id", f.vpc)), &rtbs))
	require.Len(t, rtbs.IDs, 1)
	f.mainRTB = rtbs.IDs[0]
	return f
}

// vpceSubnet creates a subnet in the fixture's VPC in zone.
func vpceSubnet(t *testing.T, f vpceFixture, cidr, zone string) string {
	t.Helper()
	var doc struct {
		ID string `xml:"subnet>subnetId"`
	}
	require.NoError(t, xml.Unmarshal(f.call(map[string]string{
		"Action": "CreateSubnet", "VpcId": f.vpc, "CidrBlock": cidr, "AvailabilityZone": zone,
	}), &doc))
	require.NotEmpty(t, doc.ID)
	return doc.ID
}

// vpceParams merges extra into a request for action.
func vpceParams(action string, extra map[string]string) map[string]string {
	p := map[string]string{"Action": action}
	for k, v := range extra {
		p[k] = v
	}
	return p
}

// vpceCreate runs CreateVpcEndpoint and returns the endpoint it answers and the raw body.
func vpceCreate(t *testing.T, f vpceFixture, extra map[string]string) (vpceItem, string) {
	t.Helper()
	params := vpceParams("CreateVpcEndpoint", map[string]string{"VpcId": f.vpc})
	for k, v := range extra {
		params[k] = v
	}
	body := f.call(params)
	var doc struct {
		XMLName     xml.Name `xml:"CreateVpcEndpointResponse"`
		VpcEndpoint vpceItem `xml:"vpcEndpoint"`
		ClientToken string   `xml:"clientToken"`
	}
	require.NoError(t, xml.Unmarshal(body, &doc))
	require.True(t, strings.HasPrefix(doc.VpcEndpoint.ID, "vpce-"), string(body))
	return doc.VpcEndpoint, string(body)
}

// vpceGateway creates a gateway endpoint to S3 associated with the fixture's main route table.
func vpceGateway(t *testing.T, f vpceFixture) vpceItem {
	t.Helper()
	ep, _ := vpceCreate(t, f, map[string]string{
		"ServiceName": "com.amazonaws.us-east-1.s3", "RouteTableId.1": f.mainRTB,
	})
	return ep
}

// vpceDescribe runs DescribeVpcEndpoints.
func vpceDescribe(t *testing.T, f vpceFixture, extra map[string]string) ([]vpceItem, string) {
	t.Helper()
	var doc struct {
		XMLName xml.Name   `xml:"DescribeVpcEndpointsResponse"`
		Items   []vpceItem `xml:"vpcEndpointSet>item"`
		Next    string     `xml:"nextToken"`
	}
	require.NoError(t, xml.Unmarshal(f.call(vpceParams("DescribeVpcEndpoints", extra)), &doc))
	return doc.Items, doc.Next
}

// vpceStateOf describes one endpoint and returns the state it reports.
func vpceStateOf(t *testing.T, f vpceFixture, id string) string {
	t.Helper()
	items, _ := vpceDescribe(t, f, map[string]string{"VpcEndpointId.1": id})
	require.Len(t, items, 1)
	return items[0].State
}

// vpceRefusal sends params and returns the error code and message of its 400.
func vpceRefusal(t *testing.T, ts *httptest.Server, params map[string]string) (string, string) {
	t.Helper()
	status, code, msg := ec2ErrorDetail(t, ts, params)
	require.Equal(t, http.StatusBadRequest, status, "%v: %s %s", params, code, msg)
	return code, msg
}

// vpceRoutes returns the routes of a route table as DescribeRouteTables reports them.
type vpceRoute struct {
	PrefixList string `xml:"destinationPrefixListId"`
	CIDR       string `xml:"destinationCidrBlock"`
	Gateway    string `xml:"gatewayId"`
	State      string `xml:"state"`
	Origin     string `xml:"origin"`
}

func vpceRoutes(t *testing.T, f vpceFixture, rtbID string) []vpceRoute {
	t.Helper()
	var doc struct {
		Routes []vpceRoute `xml:"routeTableSet>item>routeSet>item"`
	}
	require.NoError(t, xml.Unmarshal(f.call(map[string]string{"Action": "DescribeRouteTables", "RouteTableId.1": rtbID}), &doc))
	return doc.Routes
}

// vpcePrefixListID reads a prefix list's ID by name through DescribePrefixLists.
func vpcePrefixListID(t *testing.T, f vpceFixture, name string) string {
	t.Helper()
	var doc struct {
		IDs []string `xml:"prefixListSet>item>prefixListId"`
	}
	require.NoError(t, xml.Unmarshal(f.call(ec2OneFilter("DescribePrefixLists", "prefix-list-name", name)), &doc))
	require.Len(t, doc.IDs, 1)
	return doc.IDs[0]
}

// vpceSeed posts a VPC endpoint progression seed and returns the status.
func vpceSeed(t *testing.T, ts *httptest.Server, body string) int {
	t.Helper()
	resp, err := http.Post(ts.URL+"/v1/ec2/vpc-endpoint-state", "application/json", strings.NewReader(body))
	require.NoError(t, err)
	defer resp.Body.Close() //nolint:errcheck
	_, err = io.Copy(io.Discard, resp.Body)
	require.NoError(t, err)
	return resp.StatusCode
}

func TestEC2VpcEndpoints_AGatewayEndpointIsARouteToThePrefixList(t *testing.T) {
	t.Parallel()
	f := newVpceFixture(t)
	ep, raw := vpceCreate(t, f, map[string]string{
		"ServiceName": "com.amazonaws.us-east-1.s3", "RouteTableId.1": f.mainRTB,
		"TagSpecification.1.ResourceType": "vpc-endpoint",
		"TagSpecification.1.Tag.1.Key":    "Name", "TagSpecification.1.Tag.1.Value": "s3",
	})
	assert.Equal(t, "Gateway", ep.Type, "the type defaults to Gateway")
	assert.Equal(t, "available", ep.State)
	assert.Equal(t, f.vpc, ep.VpcID)
	assert.Equal(t, []string{f.mainRTB}, ep.RouteTables)
	assert.Empty(t, ep.Interfaces)
	assert.Empty(t, ep.DNSEntries, "a gateway endpoint has no DNS entries")
	assert.False(t, ep.PrivateDNS)
	assert.False(t, ep.Requester)
	assert.Equal(t, "123456789012", ep.OwnerID)
	assert.Equal(t, "us-east-1", ep.ServiceRegion)
	assert.Equal(t, "ipv4", ep.IPAddressType)
	assert.Contains(t, ep.Policy, `"Principal":"*"`, "the default full-access policy")
	assert.Equal(t, []describedTag{{Key: "Name", Value: "s3"}}, ep.Tags)
	assert.Regexp(t, `^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{3}Z$`, ep.Created)
	for _, empty := range []string{"<subnetIdSet></subnetIdSet>", "<groupSet></groupSet>", "<dnsEntrySet></dnsEntrySet>", "<networkInterfaceIdSet></networkInterfaceIdSet>"} {
		assert.Contains(t, raw, empty, "rendered present when empty, as the samples render them")
	}
	assert.NotContains(t, raw, "<clientToken>", "no clientToken unless one was sent")
	assert.NotContains(t, raw, "<dnsOptions>", "a gateway endpoint carries no DNS options")

	pl := vpcePrefixListID(t, f, "com.amazonaws.us-east-1.s3")
	assert.Contains(t, vpceRoutes(t, f, f.mainRTB), vpceRoute{
		PrefixList: pl, Gateway: ep.ID, State: "active", Origin: "CreateRoute",
	}, "the endpoint's route to the S3 prefix list")

	code, msg := vpceRefusal(t, f.ts, map[string]string{
		"Action": "CreateVpcEndpoint", "VpcId": f.vpc, "ServiceName": "com.amazonaws.us-east-1.s3",
		"RouteTableId.1": f.mainRTB,
	})
	assert.Equal(t, "RouteAlreadyExists", code)
	assert.Equal(t, "route table "+f.mainRTB+" already has a route with destination-prefix-list-id "+pl, msg)

	// A second table takes the route through ModifyVpcEndpoint, and gives it up again.
	rtb := ec2CreateRouteTableID(t, f.ts, f.vpc)
	f.call(map[string]string{"Action": "ModifyVpcEndpoint", "VpcEndpointId": ep.ID, "AddRouteTableId.1": rtb, "AddRouteTableId.2": f.mainRTB})
	items, _ := vpceDescribe(t, f, map[string]string{"VpcEndpointId.1": ep.ID})
	require.Len(t, items, 1)
	assert.Equal(t, []string{f.mainRTB, rtb}, items[0].RouteTables, "adding a table the endpoint has changes nothing")
	assert.Contains(t, vpceRoutes(t, f, rtb), vpceRoute{PrefixList: pl, Gateway: ep.ID, State: "active", Origin: "CreateRoute"})
	f.call(map[string]string{"Action": "ModifyVpcEndpoint", "VpcEndpointId": ep.ID, "RemoveRouteTableId.1": f.mainRTB})
	for _, r := range vpceRoutes(t, f, f.mainRTB) {
		assert.NotEqual(t, ep.ID, r.Gateway, "the removed table no longer routes to the endpoint")
	}
	code, _ = vpceRefusal(t, f.ts, map[string]string{"Action": "ModifyVpcEndpoint", "VpcEndpointId": ep.ID, "RemoveRouteTableId.1": f.mainRTB})
	assert.Equal(t, "InvalidParameter", code, "removing a table the endpoint does not have")

	// CreateRoute's VpcEndpointId is for Gateway Load Balancer endpoints only.
	code, _ = vpceRefusal(t, f.ts, map[string]string{
		"Action": "CreateRoute", "RouteTableId": f.mainRTB, "DestinationCidrBlock": "192.0.2.0/24", "VpcEndpointId": ep.ID,
	})
	assert.Equal(t, "InvalidParameter", code)

	// The delete removes the route, reports deleted once, then the endpoint is gone.
	var del struct {
		Unsuccessful []struct{} `xml:"unsuccessful>item"`
	}
	require.NoError(t, xml.Unmarshal(f.call(map[string]string{"Action": "DeleteVpcEndpoints", "VpcEndpointId.1": ep.ID}), &del))
	assert.Empty(t, del.Unsuccessful)
	for _, r := range vpceRoutes(t, f, rtb) {
		assert.NotEqual(t, ep.ID, r.Gateway)
	}
	assert.Equal(t, "deleted", vpceStateOf(t, f, ep.ID))
	code, _ = vpceRefusal(t, f.ts, map[string]string{"Action": "DescribeVpcEndpoints", "VpcEndpointId.1": ep.ID})
	assert.Equal(t, "InvalidVpcEndpointId.NotFound", code)
	items, _ = vpceDescribe(t, f, nil)
	assert.Empty(t, items)
}

func TestEC2VpcEndpoints_AnInterfaceEndpointHoldsARequesterManagedInterfacePerSubnet(t *testing.T) {
	t.Parallel()
	f := newVpceFixture(t)
	sg := ec2CreateSG(t, f.ts, "endpoints", "endpoint access", f.vpc)
	before := ipaAvailable(t, f.ts, f.subnetA)
	ep, raw := vpceCreate(t, f, map[string]string{
		"VpcEndpointType": "Interface", "ServiceName": "com.amazonaws.us-east-1.ssm",
		"SubnetId.1": f.subnetA, "SubnetId.2": f.subnetB, "SecurityGroupId.1": sg,
		"SubnetConfiguration.1.SubnetId": f.subnetB, "SubnetConfiguration.1.Ipv4": "10.60.2.50",
	})
	assert.Equal(t, "Interface", ep.Type)
	assert.Equal(t, "available", ep.State)
	assert.True(t, ep.PrivateDNS, "private DNS defaults to true for an interface endpoint")
	assert.Equal(t, []string{f.subnetA, f.subnetB}, ep.Subnets)
	assert.Equal(t, []string{sg}, ep.Groups)
	assert.Equal(t, []string{"endpoints"}, ep.GroupNames)
	assert.Equal(t, "ipv4", ep.DNSRecordType)
	assert.Contains(t, raw, "<routeTableIdSet></routeTableIdSet>")
	require.Len(t, ep.Interfaces, 2)
	assert.Equal(t, before-1, ipaAvailable(t, f.ts, f.subnetA), "the interface holds an address")

	// DNS entries: the regional name, one per zone, and the service's private name.
	require.Len(t, ep.DNSEntries, 4)
	assert.Regexp(t, `^`+ep.ID+`-[0-9a-z]{8}\.ssm\.us-east-1\.vpce\.amazonaws\.com$`, ep.DNSEntries[0].Name)
	assert.Equal(t, "Z7HUB22UULQXV", ep.DNSEntries[0].Zone)
	assert.Regexp(t, `^`+ep.ID+`-[0-9a-z]{8}-us-east-1a\.ssm\.us-east-1\.vpce\.amazonaws\.com$`, ep.DNSEntries[1].Name)
	assert.Regexp(t, `-us-east-1b\.ssm\.`, ep.DNSEntries[2].Name)
	assert.Equal(t, "ssm.us-east-1.amazonaws.com", ep.DNSEntries[3].Name)
	assert.Regexp(t, `^Z[A-Z0-9]{13}$`, ep.DNSEntries[3].Zone)

	var enis struct {
		Items []struct {
			ID          string   `xml:"networkInterfaceId"`
			SubnetID    string   `xml:"subnetId"`
			AZ          string   `xml:"availabilityZone"`
			Description string   `xml:"description"`
			Type        string   `xml:"interfaceType"`
			RequesterID string   `xml:"requesterId"`
			Managed     bool     `xml:"requesterManaged"`
			Status      string   `xml:"status"`
			PrivateIP   string   `xml:"privateIpAddress"`
			Groups      []string `xml:"groupSet>item>groupId"`
			Attachment  struct {
				ID          string `xml:"attachmentId"`
				Owner       string `xml:"instanceOwnerId"`
				DeviceIndex int    `xml:"deviceIndex"`
				Status      string `xml:"status"`
			} `xml:"attachment"`
		} `xml:"networkInterfaceSet>item"`
	}
	require.NoError(t, xml.Unmarshal(f.call(map[string]string{
		"Action": "DescribeNetworkInterfaces", "NetworkInterfaceId.1": ep.Interfaces[0], "NetworkInterfaceId.2": ep.Interfaces[1],
	}), &enis))
	require.Len(t, enis.Items, 2)
	for _, eni := range enis.Items {
		assert.Equal(t, "VPC Endpoint Interface "+ep.ID, eni.Description)
		assert.Equal(t, "vpc_endpoint", eni.Type)
		assert.Equal(t, "727180483921", eni.RequesterID)
		assert.True(t, eni.Managed)
		assert.Equal(t, "in-use", eni.Status)
		assert.Equal(t, []string{sg}, eni.Groups)
		assert.True(t, strings.HasPrefix(eni.Attachment.ID, "ela-attach-"), eni.Attachment.ID)
		assert.Equal(t, "amazon-aws", eni.Attachment.Owner)
		assert.Equal(t, 1, eni.Attachment.DeviceIndex)
		assert.Equal(t, "attached", eni.Attachment.Status)
		if eni.SubnetID == f.subnetB {
			assert.Equal(t, "10.60.2.50", eni.PrivateIP, "SubnetConfiguration.N.Ipv4 names the address")
			assert.Equal(t, "us-east-1b", eni.AZ)
		}
	}
	for _, filter := range []struct{ name, value string }{
		{"requester-managed", "true"}, {"requester-id", "727180483921"}, {"interface-type", "vpc_endpoint"},
		{"attachment.instance-owner-id", "amazon-aws"},
	} {
		var got struct {
			IDs []string `xml:"networkInterfaceSet>item>networkInterfaceId"`
		}
		require.NoError(t, xml.Unmarshal(f.call(ec2OneFilter("DescribeNetworkInterfaces", filter.name, filter.value)), &got))
		assert.ElementsMatch(t, ep.Interfaces, got.IDs, filter.name)
	}

	// The subnet is held while the endpoint holds an interface in it.
	code, _ := vpceRefusal(t, f.ts, map[string]string{"Action": "DeleteSubnet", "SubnetId": f.subnetA})
	assert.Equal(t, "DependencyViolation", code)

	// Delete releases the addresses and removes the interfaces.
	f.call(map[string]string{"Action": "DeleteVpcEndpoints", "VpcEndpointId.1": ep.ID})
	assert.Equal(t, before, ipaAvailable(t, f.ts, f.subnetA))
	code, _ = vpceRefusal(t, f.ts, map[string]string{"Action": "DescribeNetworkInterfaces", "NetworkInterfaceId.1": ep.Interfaces[0]})
	assert.Equal(t, "InvalidNetworkInterfaceID.NotFound", code)
	f.call(map[string]string{"Action": "DeleteSubnet", "SubnetId": f.subnetA})
}

func TestEC2VpcEndpoints_AnInterfaceEndpointDefaultsToTheVPCsDefaultGroup(t *testing.T) {
	t.Parallel()
	f := newVpceFixture(t)
	var groups struct {
		IDs []string `xml:"securityGroupInfo>item>groupId"`
	}
	require.NoError(t, xml.Unmarshal(f.call(map[string]string{
		"Action": "DescribeSecurityGroups", "Filter.1.Name": "vpc-id", "Filter.1.Value.1": f.vpc,
		"Filter.2.Name": "group-name", "Filter.2.Value.1": "default",
	}), &groups))
	require.Len(t, groups.IDs, 1)
	ep, _ := vpceCreate(t, f, map[string]string{
		"VpcEndpointType": "Interface", "ServiceName": "com.amazonaws.us-east-1.dynamodb", "SubnetId.1": f.subnetA,
	})
	assert.Equal(t, groups.IDs, ep.Groups)
	assert.False(t, ep.PrivateDNS, "DynamoDB's interface endpoint has no private DNS name, so it defaults off")
	require.Len(t, ep.DNSEntries, 2, "the regional and one zonal name, no private one")
	assert.Contains(t, ep.DNSEntries[0].Name, ".dynamodb.us-east-1.vpce.amazonaws.com")

	// The ECR registry's host is its own, and its private name a wildcard.
	ecr, _ := vpceCreate(t, f, map[string]string{
		"VpcEndpointType": "Interface", "ServiceName": "com.amazonaws.us-east-1.ecr.dkr", "SubnetId.1": f.subnetB,
	})
	require.Len(t, ecr.DNSEntries, 3)
	assert.Contains(t, ecr.DNSEntries[0].Name, ".dkr.ecr.us-east-1.vpce.amazonaws.com")
	assert.Equal(t, "*.dkr.ecr.us-east-1.amazonaws.com", ecr.DNSEntries[2].Name)
}

func TestEC2VpcEndpoints_PrivateDNSNeedsTheVPCsDNSAttributesAndAName(t *testing.T) {
	t.Parallel()
	f := newVpceFixture(t)
	other := ec2CreateVPC(t, f.ts, "10.61.0.0/16")
	otherSubnet := ec2CreateSubnetIn(t, f.ts, other, "10.61.1.0/24")
	code, msg := vpceRefusal(t, f.ts, map[string]string{
		"Action": "CreateVpcEndpoint", "VpcEndpointType": "Interface", "VpcId": other,
		"ServiceName": "com.amazonaws.us-east-1.ssm", "SubnetId.1": otherSubnet,
	})
	assert.Equal(t, "InvalidParameter", code)
	assert.Equal(t, "Enabling private DNS requires both enableDnsSupport and enableDnsHostnames VPC attributes set to true for "+other, msg)
	ep, _ := vpceCreate(t, f, map[string]string{
		"VpcEndpointType": "Interface", "VpcId": other, "ServiceName": "com.amazonaws.us-east-1.ssm",
		"SubnetId.1": otherSubnet, "PrivateDnsEnabled": "false",
	})
	assert.False(t, ep.PrivateDNS)
	code, _ = vpceRefusal(t, f.ts, map[string]string{"Action": "ModifyVpcEndpoint", "VpcEndpointId": ep.ID, "PrivateDnsEnabled": "true"})
	assert.Equal(t, "InvalidParameter", code, "a modify enabling private DNS is checked the same way")

	first, _ := vpceCreate(t, f, map[string]string{
		"VpcEndpointType": "Interface", "ServiceName": "com.amazonaws.us-east-1.ssm", "SubnetId.1": f.subnetA,
	})
	code, msg = vpceRefusal(t, f.ts, map[string]string{
		"Action": "CreateVpcEndpoint", "VpcEndpointType": "Interface", "VpcId": f.vpc,
		"ServiceName": "com.amazonaws.us-east-1.ssm", "SubnetId.1": f.subnetB,
	})
	assert.Equal(t, "InvalidParameter", code)
	assert.Contains(t, msg, "conflicting DNS domain for ssm.us-east-1.amazonaws.com")
	second, _ := vpceCreate(t, f, map[string]string{
		"VpcEndpointType": "Interface", "ServiceName": "com.amazonaws.us-east-1.ssm", "SubnetId.1": f.subnetB,
		"PrivateDnsEnabled": "false",
	})
	code, _ = vpceRefusal(t, f.ts, map[string]string{"Action": "ModifyVpcEndpoint", "VpcEndpointId": second.ID, "PrivateDnsEnabled": "true"})
	assert.Equal(t, "InvalidParameter", code)
	f.call(map[string]string{"Action": "ModifyVpcEndpoint", "VpcEndpointId": first.ID, "PrivateDnsEnabled": "true"})
	f.call(map[string]string{"Action": "ModifyVpcEndpoint", "VpcEndpointId": first.ID, "PrivateDnsEnabled": "false"})
	f.call(map[string]string{"Action": "ModifyVpcEndpoint", "VpcEndpointId": second.ID, "PrivateDnsEnabled": "true"})
	items, _ := vpceDescribe(t, f, map[string]string{"VpcEndpointId.1": first.ID, "VpcEndpointId.2": second.ID})
	require.Len(t, items, 2)
	byID := map[string]bool{items[0].ID: items[0].PrivateDNS, items[1].ID: items[1].PrivateDNS}
	assert.False(t, byID[first.ID])
	assert.True(t, byID[second.ID], "once the first gives the name up, the second may claim it")
}

func TestEC2VpcEndpoints_CreateRefusals(t *testing.T) {
	t.Parallel()
	f := newVpceFixture(t)
	other := ec2CreateVPC(t, f.ts, "10.62.0.0/16")
	otherRTB := ec2CreateRouteTableID(t, f.ts, other)
	otherSubnet := ec2CreateSubnetIn(t, f.ts, other, "10.62.1.0/24")
	sameZone := vpceSubnet(t, f, "10.60.3.0/24", "us-east-1a")
	s3 := "com.amazonaws.us-east-1.s3"
	ssm := "com.amazonaws.us-east-1.ssm"
	for _, tc := range []struct {
		name   string
		params map[string]string
		code   string
		msg    string
	}{
		{"no VpcId", map[string]string{"VpcId": "", "ServiceName": s3}, "MissingParameter", ""},
		{"no ServiceName", map[string]string{}, "MissingParameter", ""},
		{"unknown service", map[string]string{"ServiceName": "com.amazonaws.us-east-1.nope"}, "InvalidServiceName",
			"The Vpc Endpoint Service 'com.amazonaws.us-east-1.nope' does not exist"},
		{"another Region's service", map[string]string{"ServiceName": "com.amazonaws.us-west-2.s3"}, "InvalidServiceName", ""},
		{"a type the service does not offer", map[string]string{"ServiceName": ssm}, "InvalidParameter",
			"Endpoint type (Gateway) does not match available service types ([Interface])."},
		{"Gateway Load Balancer", map[string]string{"VpcEndpointType": "GatewayLoadBalancer", "ServiceName": s3}, "Unsupported", ""},
		{"Resource", map[string]string{"VpcEndpointType": "Resource", "ServiceName": s3}, "Unsupported", ""},
		{"an unknown type", map[string]string{"VpcEndpointType": "Wormhole", "ServiceName": s3}, "InvalidVpcEndpointType",
			"The specified VPC endpoint type is not valid."},
		{"a cross-Region endpoint", map[string]string{"ServiceName": s3, "ServiceRegion": "us-west-2"}, "Unsupported", ""},
		{"a gateway with subnets", map[string]string{"ServiceName": s3, "SubnetId.1": f.subnetA}, "InvalidParameter", ""},
		{"a gateway with groups", map[string]string{"ServiceName": s3, "SecurityGroupId.1": "sg-0123456789abcdef0"}, "InvalidParameter", ""},
		{"an interface with route tables", map[string]string{"VpcEndpointType": "Interface", "ServiceName": ssm, "RouteTableId.1": f.mainRTB}, "InvalidParameter", ""},
		{"a policy that is not JSON", map[string]string{"ServiceName": s3, "PolicyDocument": "{not json"}, "InvalidParameterValue", ""},
		{"PrivateDnsEnabled not a boolean", map[string]string{"ServiceName": s3, "PrivateDnsEnabled": "maybe"}, "InvalidParameterValue", ""},
		{"ipv6", map[string]string{"ServiceName": s3, "IpAddressType": "ipv6"}, "Unsupported", ""},
		{"dualstack DNS records", map[string]string{"ServiceName": s3, "DnsOptions.DnsRecordIpType": "dualstack"}, "Unsupported", ""},
		{"an unknown address type", map[string]string{"ServiceName": s3, "IpAddressType": "ipv5"}, "InvalidParameterValue", ""},
		{"an unknown DNS record type", map[string]string{"ServiceName": s3, "DnsOptions.DnsRecordIpType": "ipv5"}, "InvalidParameterValue", ""},
		{"a reserved tag key", map[string]string{"ServiceName": s3, "TagSpecification.1.ResourceType": "vpc-endpoint",
			"TagSpecification.1.Tag.1.Key": "aws:name", "TagSpecification.1.Tag.1.Value": "x"}, "InvalidParameterValue", ""},
		{"a VPC that does not exist", map[string]string{"VpcId": "vpc-0123456789abcdef0", "ServiceName": s3}, "InvalidVpcID.NotFound", ""},
		{"a route table that does not exist", map[string]string{"ServiceName": s3, "RouteTableId.1": "rtb-0123456789abcdef0"}, "InvalidRouteTableID.NotFound", ""},
		{"a route table in another VPC", map[string]string{"ServiceName": s3, "RouteTableId.1": otherRTB}, "InvalidParameter", ""},
		{"a subnet that does not exist", map[string]string{"VpcEndpointType": "Interface", "ServiceName": ssm, "SubnetId.1": "subnet-0123456789abcdef0"}, "InvalidSubnetID.NotFound", ""},
		{"a subnet in another VPC", map[string]string{"VpcEndpointType": "Interface", "ServiceName": ssm, "SubnetId.1": otherSubnet}, "InvalidParameter", ""},
		{"two subnets in one zone", map[string]string{"VpcEndpointType": "Interface", "ServiceName": ssm, "SubnetId.1": f.subnetA, "SubnetId.2": sameZone},
			"DuplicateSubnetsInSameZone", ""},
		{"a group that does not exist", map[string]string{"VpcEndpointType": "Interface", "ServiceName": ssm, "SubnetId.1": f.subnetA,
			"SecurityGroupId.1": "sg-0123456789abcdef0"}, "InvalidGroup.NotFound", ""},
		{"a client token over 64 characters", map[string]string{"ServiceName": s3, "ClientToken": strings.Repeat("x", 65)}, "InvalidParameterValue", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			params := map[string]string{"Action": "CreateVpcEndpoint", "VpcId": f.vpc}
			for k, v := range tc.params {
				params[k] = v
			}
			code, msg := vpceRefusal(t, f.ts, params)
			assert.Equal(t, tc.code, code, msg)
			if tc.msg != "" {
				assert.Equal(t, tc.msg, msg)
			}
		})
	}
	items, _ := vpceDescribe(t, f, nil)
	assert.Empty(t, items, "no refused request created an endpoint")
}

func TestEC2VpcEndpoints_AClientTokenMakesTheCreateIdempotent(t *testing.T) {
	t.Parallel()
	f := newVpceFixture(t)
	params := map[string]string{"ServiceName": "com.amazonaws.us-east-1.s3", "RouteTableId.1": f.mainRTB, "ClientToken": "tok-1"}
	first, raw := vpceCreate(t, f, params)
	assert.Contains(t, raw, "<clientToken>tok-1</clientToken>")
	again, raw := vpceCreate(t, f, params)
	assert.Equal(t, first.ID, again.ID, "a retry answers the endpoint first created")
	assert.Contains(t, raw, "<clientToken>tok-1</clientToken>")
	items, _ := vpceDescribe(t, f, nil)
	assert.Len(t, items, 1, "and creates nothing")

	code, _ := vpceRefusal(t, f.ts, map[string]string{
		"Action": "CreateVpcEndpoint", "VpcId": f.vpc, "ServiceName": "com.amazonaws.us-east-1.dynamodb",
		"RouteTableId.1": f.mainRTB, "ClientToken": "tok-1",
	})
	assert.Equal(t, "IdempotentParameterMismatch", code)

	f.call(map[string]string{"Action": "DeleteVpcEndpoints", "VpcEndpointId.1": first.ID})
	code, _ = vpceRefusal(t, f.ts, vpceParams("CreateVpcEndpoint", map[string]string{
		"VpcId": f.vpc, "ServiceName": "com.amazonaws.us-east-1.s3", "RouteTableId.1": f.mainRTB, "ClientToken": "tok-1",
	}))
	assert.Equal(t, "InvalidVpcEndpointId.NotFound", code, "a retry whose endpoint has been deleted")
}

func TestEC2VpcEndpoints_ASeedMakesTheTransitionsObservable(t *testing.T) {
	t.Parallel()
	f := newVpceFixture(t)
	require.Equal(t, http.StatusOK, vpceSeed(t, f.ts, `{"vpcEndpointId":"*","pendingObservations":2}`))
	ep, _ := vpceCreate(t, f, map[string]string{"ServiceName": "com.amazonaws.us-east-1.s3", "RouteTableId.1": f.mainRTB})
	assert.Equal(t, "pending", ep.State, "the create peeks at the first observation")
	assert.Equal(t, "pending", vpceStateOf(t, f, ep.ID))
	items, _ := vpceDescribe(t, f, ec2OneFilter("DescribeVpcEndpoints", "vpc-endpoint-state", "available"))
	assert.Empty(t, items, "the second observation is pending too, and the state filter runs after it")
	assert.Equal(t, "available", vpceStateOf(t, f, ep.ID))
	assert.Equal(t, "available", vpceStateOf(t, f, ep.ID))

	// A modify restarts the countdown.
	f.call(map[string]string{"Action": "ModifyVpcEndpoint", "VpcEndpointId": ep.ID, "ResetPolicy": "true"})
	assert.Equal(t, "pending", vpceStateOf(t, f, ep.ID))
	assert.Equal(t, "pending", vpceStateOf(t, f, ep.ID))
	assert.Equal(t, "available", vpceStateOf(t, f, ep.ID))

	// The delete reports deleting for the same count, then deleted, then nothing.
	f.call(map[string]string{"Action": "DeleteVpcEndpoints", "VpcEndpointId.1": ep.ID})
	assert.Equal(t, "deleting", vpceStateOf(t, f, ep.ID))
	assert.Equal(t, "deleting", vpceStateOf(t, f, ep.ID))
	assert.Equal(t, "deleted", vpceStateOf(t, f, ep.ID))
	code, _ := vpceRefusal(t, f.ts, map[string]string{"Action": "DescribeVpcEndpoints", "VpcEndpointId.1": ep.ID})
	assert.Equal(t, "InvalidVpcEndpointId.NotFound", code)
}

func TestEC2VpcEndpoints_ASeededFailureCarriesLastError(t *testing.T) {
	t.Parallel()
	f := newVpceFixture(t)
	ep, _ := vpceCreate(t, f, map[string]string{"ServiceName": "com.amazonaws.us-east-1.s3", "RouteTableId.1": f.mainRTB})
	require.Equal(t, http.StatusOK, vpceSeed(t, f.ts, fmt.Sprintf(
		`{"vpcEndpointId":%q,"pendingObservations":1,"state":"pendingAcceptance","finalState":"failed","failureCode":"InsufficientCapacity","failureMessage":"no capacity"}`,
		ep.ID)))
	items, _ := vpceDescribe(t, f, nil)
	require.Len(t, items, 1)
	assert.Equal(t, "pendingAcceptance", items[0].State)
	assert.Nil(t, items[0].LastError)
	items, _ = vpceDescribe(t, f, nil)
	require.Len(t, items, 1)
	assert.Equal(t, "failed", items[0].State)
	require.NotNil(t, items[0].LastError)
	assert.Equal(t, "InsufficientCapacity", items[0].LastError.Code)
	assert.Equal(t, "no capacity", items[0].LastError.Message)

	resp, err := http.NewRequest(http.MethodDelete, f.ts.URL+"/v1/ec2/vpc-endpoint-state?vpcEndpointId="+ep.ID, nil)
	require.NoError(t, err)
	cleared, err := http.DefaultClient.Do(resp)
	require.NoError(t, err)
	require.NoError(t, cleared.Body.Close())
	assert.Equal(t, http.StatusOK, cleared.StatusCode)
	assert.Equal(t, "available", vpceStateOf(t, f, ep.ID), "with the seed cleared the record's state reads again")

	// An unseeded failure needs a seed, and a malformed one is refused.
	for _, body := range []string{
		`{"vpcEndpointId":"*","state":"available"}`,
		`{"vpcEndpointId":"*","finalState":"deleting"}`,
		`{"vpcEndpointId":"*","failureCode":"X"}`,
		`{"vpcEndpointId":"*","pendingObservations":-1}`,
	} {
		assert.Equal(t, http.StatusBadRequest, vpceSeed(t, f.ts, body), body)
	}
}

func TestEC2VpcEndpoints_DescribeFiltersAndPages(t *testing.T) {
	t.Parallel()
	f := newVpceFixture(t)
	gw := vpceGateway(t, f)
	ddb, _ := vpceCreate(t, f, map[string]string{"ServiceName": "com.amazonaws.us-east-1.dynamodb", "RouteTableId.1": f.mainRTB})
	ifc, _ := vpceCreate(t, f, map[string]string{
		"VpcEndpointType": "Interface", "ServiceName": "com.amazonaws.us-east-1.logs", "SubnetId.1": f.subnetA,
		"TagSpecification.1.ResourceType": "vpc-endpoint", "TagSpecification.1.Tag.1.Key": "team",
		"TagSpecification.1.Tag.1.Value": "core",
	})
	for _, tc := range []struct {
		name, value string
		want        []string
	}{
		{"vpc-endpoint-type", "Interface", []string{ifc.ID}},
		{"vpc-endpoint-type", "Gateway", []string{gw.ID, ddb.ID}},
		{"service-name", "com.amazonaws.us-east-1.dynamodb", []string{ddb.ID}},
		{"service-region", "us-east-1", []string{gw.ID, ddb.ID, ifc.ID}},
		{"service-region", "us-west-2", nil},
		{"vpc-id", f.vpc, []string{gw.ID, ddb.ID, ifc.ID}},
		{"vpc-endpoint-id", gw.ID, []string{gw.ID}},
		{"vpc-endpoint-state", "available", []string{gw.ID, ddb.ID, ifc.ID}},
		{"ip-address-type", "ipv4", []string{gw.ID, ddb.ID, ifc.ID}},
		{"tag-key", "team", []string{ifc.ID}},
		{"tag:team", "core", []string{ifc.ID}},
		{"tag:team", "other", nil},
	} {
		items, _ := vpceDescribe(t, f, ec2OneFilter("DescribeVpcEndpoints", tc.name, tc.value))
		var got []string
		for _, it := range items {
			got = append(got, it.ID)
		}
		assert.ElementsMatch(t, tc.want, got, "%s=%s", tc.name, tc.value)
	}

	var all []string
	token := ""
	for page := 0; page < 5; page++ {
		params := map[string]string{"MaxResults": "2"}
		if token != "" {
			params["NextToken"] = token
		}
		items, next := vpceDescribe(t, f, params)
		for _, it := range items {
			all = append(all, it.ID)
		}
		if token = next; token == "" {
			break
		}
	}
	assert.ElementsMatch(t, []string{gw.ID, ddb.ID, ifc.ID}, all)
	items, _ := vpceDescribe(t, f, map[string]string{"MaxResults": "5000"})
	assert.Len(t, items, 3, "a MaxResults above 1,000 is answered, not refused")

	for _, tc := range []struct {
		params map[string]string
		code   string
	}{
		{map[string]string{"VpcEndpointId.1": "vpce-0123456789abcdef0"}, "InvalidVpcEndpointId.NotFound"},
		{map[string]string{"VpcEndpointId.1": "endpoint-1"}, "InvalidVpcEndpointId.Malformed"},
		{map[string]string{"Filter.1.Name": "no-such-filter", "Filter.1.Value.1": "x"}, "InvalidParameterValue"},
		{map[string]string{"MaxResults": "0"}, "InvalidParameterValue"},
		{map[string]string{"NextToken": "not-a-token"}, "InvalidParameterValue"},
	} {
		code, _ := vpceRefusal(t, f.ts, vpceParams("DescribeVpcEndpoints", tc.params))
		assert.Equal(t, tc.code, code, "%v", tc.params)
	}
}

func TestEC2VpcEndpoints_DeleteAnswersUnsuccessfulItems(t *testing.T) {
	t.Parallel()
	f := newVpceFixture(t)
	ep := vpceGateway(t, f)
	var del struct {
		Items []struct {
			Code       string `xml:"error>code"`
			Message    string `xml:"error>message"`
			ResourceID string `xml:"resourceId"`
		} `xml:"unsuccessful>item"`
	}
	require.NoError(t, xml.Unmarshal(f.call(map[string]string{
		"Action": "DeleteVpcEndpoints", "VpcEndpointId.1": ep.ID, "VpcEndpointId.2": "vpce-0123456789abcdef0",
	}), &del))
	require.Len(t, del.Items, 1)
	assert.Equal(t, "InvalidVpcEndpoint.NotFound", del.Items[0].Code)
	assert.Equal(t, "vpce-0123456789abcdef0", del.Items[0].ResourceID)
	assert.NotEmpty(t, del.Items[0].Message)

	del.Items = nil
	require.NoError(t, xml.Unmarshal(f.call(map[string]string{"Action": "DeleteVpcEndpoints", "VpcEndpointId.1": ep.ID}), &del))
	require.Len(t, del.Items, 1, "a deleted endpoint is not deleted again")

	code, _ := vpceRefusal(t, f.ts, map[string]string{"Action": "DeleteVpcEndpoints"})
	assert.Equal(t, "MissingParameter", code)
	code, _ = vpceRefusal(t, f.ts, map[string]string{"Action": "DeleteVpcEndpoints", "VpcEndpointId.1": "vpce-0123456789abcdef0", "VpcEndpointId.2": "bogus"})
	assert.Equal(t, "InvalidVpcEndpointId.Malformed", code)
}

func TestEC2VpcEndpoints_ModifyAnInterfaceEndpoint(t *testing.T) {
	t.Parallel()
	f := newVpceFixture(t)
	sg := ec2CreateSG(t, f.ts, "extra", "extra", f.vpc)
	subnetC := vpceSubnet(t, f, "10.60.3.0/24", "us-east-1c")
	sameZone := vpceSubnet(t, f, "10.60.4.0/24", "us-east-1a")
	ep, _ := vpceCreate(t, f, map[string]string{
		"VpcEndpointType": "Interface", "ServiceName": "com.amazonaws.us-east-1.sts", "SubnetId.1": f.subnetA,
		"SubnetId.2": f.subnetB,
	})
	require.Len(t, ep.Groups, 1)
	defaultGroup := ep.Groups[0]

	for _, tc := range []struct {
		name   string
		params map[string]string
		code   string
	}{
		{"no VpcEndpointId", map[string]string{"VpcEndpointId": ""}, "MissingParameter"},
		{"an endpoint that does not exist", map[string]string{"VpcEndpointId": "vpce-0123456789abcdef0"}, "InvalidVpcEndpointId.NotFound"},
		{"a malformed ID", map[string]string{"VpcEndpointId": "bogus"}, "InvalidVpcEndpointId.Malformed"},
		{"route tables on an interface endpoint", map[string]string{"AddRouteTableId.1": f.mainRTB}, "InvalidParameter"},
		{"removing a subnet it does not have", map[string]string{"RemoveSubnetId.1": subnetC}, "InvalidParameter"},
		{"removing a group it does not have", map[string]string{"RemoveSecurityGroupId.1": sg}, "InvalidParameter"},
		{"a subnet in a zone it serves", map[string]string{"AddSubnetId.1": sameZone}, "DuplicateSubnetsInSameZone"},
		{"a group that does not exist", map[string]string{"AddSecurityGroupId.1": "sg-0123456789abcdef0"}, "InvalidGroup.NotFound"},
		{"a policy that is not JSON", map[string]string{"PolicyDocument": "nope"}, "InvalidParameterValue"},
		{"ResetPolicy not a boolean", map[string]string{"ResetPolicy": "maybe"}, "InvalidParameterValue"},
		{"PrivateDnsEnabled not a boolean", map[string]string{"PrivateDnsEnabled": "maybe"}, "InvalidParameterValue"},
		{"ipv6", map[string]string{"IpAddressType": "ipv6"}, "Unsupported"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			params := map[string]string{"Action": "ModifyVpcEndpoint", "VpcEndpointId": ep.ID}
			for k, v := range tc.params {
				params[k] = v
			}
			code, msg := vpceRefusal(t, f.ts, params)
			assert.Equal(t, tc.code, code, msg)
		})
	}

	// Move the endpoint from zone b to zone c, swap its group, and replace its policy.
	policy := `{"Statement":[{"Effect":"Allow","Principal":"*","Action":"sts:AssumeRole","Resource":"*"}]}`
	var ok struct {
		Return bool `xml:"return"`
	}
	require.NoError(t, xml.Unmarshal(f.call(map[string]string{
		"Action": "ModifyVpcEndpoint", "VpcEndpointId": ep.ID, "RemoveSubnetId.1": f.subnetB, "AddSubnetId.1": subnetC,
		"AddSubnetId.2": f.subnetA, "AddSecurityGroupId.1": sg, "RemoveSecurityGroupId.1": defaultGroup,
		"PolicyDocument": policy, "IpAddressType": "ipv4", "DnsOptions.DnsRecordIpType": "service-defined",
	}), &ok))
	assert.True(t, ok.Return)
	items, _ := vpceDescribe(t, f, map[string]string{"VpcEndpointId.1": ep.ID})
	require.Len(t, items, 1)
	got := items[0]
	assert.Equal(t, []string{f.subnetA, subnetC}, got.Subnets)
	assert.Equal(t, []string{sg}, got.Groups)
	assert.Equal(t, policy, got.Policy)
	assert.Equal(t, "service-defined", got.DNSRecordType)
	require.Len(t, got.Interfaces, 2)
	assert.Equal(t, ep.Interfaces[0], got.Interfaces[0], "the kept subnet keeps its interface")
	assert.NotContains(t, got.Interfaces, ep.Interfaces[1], "the removed subnet's interface is gone")
	code, _ := vpceRefusal(t, f.ts, map[string]string{"Action": "DescribeNetworkInterfaces", "NetworkInterfaceId.1": ep.Interfaces[1]})
	assert.Equal(t, "InvalidNetworkInterfaceID.NotFound", code)
	var groups struct {
		IDs []string `xml:"networkInterfaceSet>item>groupSet>item>groupId"`
	}
	require.NoError(t, xml.Unmarshal(f.call(map[string]string{
		"Action": "DescribeNetworkInterfaces", "NetworkInterfaceId.1": got.Interfaces[0], "NetworkInterfaceId.2": got.Interfaces[1],
	}), &groups))
	assert.Equal(t, []string{sg, sg}, groups.IDs, "every interface carries the endpoint's groups")

	f.call(map[string]string{"Action": "ModifyVpcEndpoint", "VpcEndpointId": ep.ID, "ResetPolicy": "true"})
	items, _ = vpceDescribe(t, f, map[string]string{"VpcEndpointId.1": ep.ID})
	require.Len(t, items, 1)
	assert.Contains(t, items[0].Policy, `"Principal":"*"`, "ResetPolicy restores the default")
}

func TestEC2VpcEndpoints_AGatewayEndpointTakesNoSubnetsOnModify(t *testing.T) {
	t.Parallel()
	f := newVpceFixture(t)
	ep := vpceGateway(t, f)
	for _, param := range []string{"AddSubnetId.1", "RemoveSubnetId.1", "AddSecurityGroupId.1", "RemoveSecurityGroupId.1"} {
		code, _ := vpceRefusal(t, f.ts, map[string]string{"Action": "ModifyVpcEndpoint", "VpcEndpointId": ep.ID, param: f.subnetA})
		assert.Equal(t, "InvalidParameter", code, param)
	}
	rtb := ec2CreateRouteTableID(t, f.ts, f.vpc)
	ec2OK(t, f.ts, map[string]string{
		"Action": "CreateRoute", "RouteTableId": rtb, "DestinationPrefixListId": vpcePrefixListID(t, f, "com.amazonaws.us-east-1.s3"),
		"GatewayId": vpceIGW(t, f),
	})
	code, _ := vpceRefusal(t, f.ts, map[string]string{"Action": "ModifyVpcEndpoint", "VpcEndpointId": ep.ID, "AddRouteTableId.1": rtb})
	assert.Equal(t, "RouteAlreadyExists", code, "a table already routing the prefix list elsewhere")
}

// vpceIGW attaches a new internet gateway to the fixture's VPC and returns its ID.
func vpceIGW(t *testing.T, f vpceFixture) string {
	t.Helper()
	var igw struct {
		ID string `xml:"internetGateway>internetGatewayId"`
	}
	require.NoError(t, xml.Unmarshal(f.call(map[string]string{"Action": "CreateInternetGateway"}), &igw))
	f.call(map[string]string{"Action": "AttachInternetGateway", "InternetGatewayId": igw.ID, "VpcId": f.vpc})
	return igw.ID
}

func TestEC2VpcEndpoints_AnEndpointHoldsItsVPC(t *testing.T) {
	t.Parallel()
	f := newVpceFixture(t)
	gw := vpceGateway(t, f)
	ifc, _ := vpceCreate(t, f, map[string]string{
		"VpcEndpointType": "Interface", "ServiceName": "com.amazonaws.us-east-1.kms", "SubnetId.1": f.subnetA,
	})
	code, _ := vpceRefusal(t, f.ts, map[string]string{"Action": "DeleteVpc", "VpcId": f.vpc})
	assert.Equal(t, "DependencyViolation", code)

	// Deleted but never described: the records go with the VPC.
	f.call(map[string]string{"Action": "DeleteVpcEndpoints", "VpcEndpointId.1": gw.ID, "VpcEndpointId.2": ifc.ID})
	f.call(map[string]string{"Action": "DeleteSubnet", "SubnetId": f.subnetA})
	f.call(map[string]string{"Action": "DeleteSubnet", "SubnetId": f.subnetB})
	f.call(map[string]string{"Action": "DeleteVpc", "VpcId": f.vpc})
	items, _ := vpceDescribe(t, f, nil)
	assert.Empty(t, items)
}

func TestEC2VpcEndpoints_TagsReachAnEndpoint(t *testing.T) {
	t.Parallel()
	f := newVpceFixture(t)
	ep := vpceGateway(t, f)
	f.call(map[string]string{"Action": "CreateTags", "ResourceId.1": ep.ID, "Tag.1.Key": "env", "Tag.1.Value": "test"})
	items, _ := vpceDescribe(t, f, map[string]string{"VpcEndpointId.1": ep.ID})
	require.Len(t, items, 1)
	assert.Equal(t, []describedTag{{Key: "env", Value: "test"}}, items[0].Tags)

	var tags struct {
		Items []struct {
			ResourceID   string `xml:"resourceId"`
			ResourceType string `xml:"resourceType"`
			Key          string `xml:"key"`
		} `xml:"tagSet>item"`
	}
	require.NoError(t, xml.Unmarshal(f.call(ec2OneFilter("DescribeTags", "resource-type", "vpc-endpoint")), &tags))
	require.Len(t, tags.Items, 1)
	assert.Equal(t, ep.ID, tags.Items[0].ResourceID)
	assert.Equal(t, "vpc-endpoint", tags.Items[0].ResourceType)

	f.call(map[string]string{"Action": "DeleteTags", "ResourceId.1": ep.ID, "Tag.1.Key": "env"})
	items, _ = vpceDescribe(t, f, map[string]string{"VpcEndpointId.1": ep.ID})
	require.Len(t, items, 1)
	assert.Empty(t, items[0].Tags)

	assert.Equal(t, "vpc-endpoint", emulator.EC2TaggableARNTypeForTest("vpce-0123456789abcdef0"))
	_, published := emulator.AuthzResourceARNFormatsForTest("ec2", "vpc-endpoint")
	assert.True(t, published, "AWS publishes the vpc-endpoint resource type")
}

func TestEC2VpcEndpoints_ConcurrentCreatesHoldDistinctAddresses(t *testing.T) {
	t.Parallel()
	f := newVpceFixtureOn(t, newEC2TestServer(t))
	services := []string{"ssm", "ssmmessages", "ec2messages", "logs", "sts", "kms", "sqs", "sns"}
	ids := make([]string, len(services))
	var wg sync.WaitGroup
	for i, svc := range services {
		wg.Add(1)
		go func() {
			defer wg.Done()
			resp := ec2Request(t, f.ts, map[string]string{
				"Action": "CreateVpcEndpoint", "VpcEndpointType": "Interface", "VpcId": f.vpc,
				"ServiceName": "com.amazonaws.us-east-1." + svc, "SubnetId.1": f.subnetA,
			})
			defer resp.Body.Close() //nolint:errcheck
			var doc struct {
				ENI string `xml:"vpcEndpoint>networkInterfaceIdSet>item"`
			}
			if resp.StatusCode == http.StatusOK && xml.NewDecoder(resp.Body).Decode(&doc) == nil {
				ids[i] = doc.ENI
			}
		}()
	}
	wg.Wait()
	var enis struct {
		IPs []string `xml:"networkInterfaceSet>item>privateIpAddress"`
	}
	require.NoError(t, xml.Unmarshal(f.call(ec2OneFilter("DescribeNetworkInterfaces", "subnet-id", f.subnetA)), &enis))
	require.Len(t, enis.IPs, len(services))
	seen := map[string]bool{}
	for _, ip := range enis.IPs {
		assert.False(t, seen[ip], "address %s held twice", ip)
		seen[ip] = true
	}
	for _, id := range ids {
		assert.True(t, strings.HasPrefix(id, "eni-"), "every create succeeded: %q", id)
	}
}

func TestEC2VpcEndpointServices_TheCatalog(t *testing.T) {
	t.Parallel()
	f := newVpceFixture(t)
	type detail struct {
		Name         string   `xml:"serviceName"`
		ID           string   `xml:"serviceId"`
		Types        []string `xml:"serviceType>item>serviceType"`
		Owner        string   `xml:"owner"`
		Base         []string `xml:"baseEndpointDnsNameSet>item"`
		PrivateDNS   string   `xml:"privateDnsName"`
		Verification string   `xml:"privateDnsNameVerificationState"`
		Zones        []string `xml:"availabilityZoneSet>item"`
		Policy       bool     `xml:"vpcEndpointPolicySupported"`
		Region       string   `xml:"serviceRegion"`
	}
	describe := func(extra map[string]string) ([]string, []detail, string) {
		var doc struct {
			Names   []string `xml:"serviceNameSet>item"`
			Details []detail `xml:"serviceDetailSet>item"`
			Next    string   `xml:"nextToken"`
		}
		require.NoError(t, xml.Unmarshal(f.call(vpceParams("DescribeVpcEndpointServices", extra)), &doc))
		return doc.Names, doc.Details, doc.Next
	}
	names, details, next := describe(nil)
	assert.Empty(t, next)
	assert.Len(t, names, 39)
	assert.Len(t, details, 41, "S3 and DynamoDB each answer a gateway and an interface detail")
	assert.Contains(t, names, "com.amazonaws.us-east-1.ssm")

	_, s3, _ := describe(map[string]string{"ServiceName.1": "com.amazonaws.us-east-1.s3"})
	require.Len(t, s3, 2)
	assert.Equal(t, []string{"Gateway"}, s3[0].Types)
	assert.Equal(t, []string{"s3.us-east-1.amazonaws.com"}, s3[0].Base)
	assert.Empty(t, s3[0].PrivateDNS, "a gateway service has no private DNS name")
	assert.Equal(t, []string{"Interface"}, s3[1].Types)
	assert.Equal(t, []string{"s3.us-east-1.vpce.amazonaws.com"}, s3[1].Base)
	assert.Equal(t, "*.s3.us-east-1.amazonaws.com", s3[1].PrivateDNS)
	assert.Equal(t, "verified", s3[1].Verification)
	assert.NotEqual(t, s3[0].ID, s3[1].ID)
	assert.Regexp(t, `^vpce-svc-[0-9a-f]{17}$`, s3[0].ID)
	assert.Equal(t, "amazon", s3[0].Owner)
	assert.True(t, s3[0].Policy)
	assert.Equal(t, "us-east-1", s3[0].Region)
	assert.Contains(t, s3[0].Zones, "us-east-1a")

	_, gateways, _ := describe(ec2OneFilter("DescribeVpcEndpointServices", "service-type", "Gateway"))
	require.Len(t, gateways, 2)
	assert.Equal(t, "com.amazonaws.us-east-1.dynamodb", gateways[0].Name)
	for _, tc := range []struct {
		name, value string
		want        int
	}{
		{"owner", "amazon", 41}, {"owner", "123456789012", 0}, {"service-region", "us-east-1", 41},
		{"supported-ip-address-types", "ipv4", 41}, {"tag-key", "x", 0}, {"tag:x", "y", 0},
		{"service-name", "com.amazonaws.us-east-1.kms", 1},
	} {
		_, got, _ := describe(ec2OneFilter("DescribeVpcEndpointServices", tc.name, tc.value))
		assert.Len(t, got, tc.want, "%s=%s", tc.name, tc.value)
	}
	_, none, _ := describe(map[string]string{"ServiceRegion.1": "us-west-2"})
	assert.Empty(t, none)

	var paged []string
	token := ""
	for page := 0; page < 20; page++ {
		params := map[string]string{"MaxResults": "5"}
		if token != "" {
			params["NextToken"] = token
		}
		_, got, next := describe(params)
		for _, d := range got {
			paged = append(paged, d.Name+"/"+d.Types[0])
		}
		if token = next; token == "" {
			break
		}
	}
	assert.Len(t, paged, 41)

	code, msg := vpceRefusal(t, f.ts, map[string]string{"Action": "DescribeVpcEndpointServices", "ServiceName.1": "com.amazonaws.us-east-1.nope"})
	assert.Equal(t, "InvalidServiceName", code)
	assert.Equal(t, "The Vpc Endpoint Service 'com.amazonaws.us-east-1.nope' does not exist", msg)
	code, _ = vpceRefusal(t, f.ts, map[string]string{"Action": "DescribeVpcEndpointServices", "MaxResults": "0"})
	assert.Equal(t, "InvalidParameterValue", code)
	code, _ = vpceRefusal(t, f.ts, map[string]string{"Action": "DescribeVpcEndpointServices", "NextToken": "x"})
	assert.Equal(t, "InvalidParameterValue", code)
	code, _ = vpceRefusal(t, f.ts, ec2OneFilter("DescribeVpcEndpointServices", "no-such-filter", "x"))
	assert.Equal(t, "InvalidParameterValue", code)
}

func TestEC2PrefixLists_TheAWSManagedLists(t *testing.T) {
	t.Parallel()
	f := newVpceFixture(t)
	var lists struct {
		Items []struct {
			ID    string   `xml:"prefixListId"`
			Name  string   `xml:"prefixListName"`
			CIDRs []string `xml:"cidrSet>item"`
		} `xml:"prefixListSet>item"`
		Next string `xml:"nextToken"`
	}
	require.NoError(t, xml.Unmarshal(f.call(map[string]string{"Action": "DescribePrefixLists"}), &lists))
	require.Len(t, lists.Items, 2)
	assert.Equal(t, "com.amazonaws.us-east-1.dynamodb", lists.Items[0].Name)
	assert.Equal(t, "com.amazonaws.us-east-1.s3", lists.Items[1].Name)
	assert.Regexp(t, `^pl-[0-9a-f]{8}$`, lists.Items[1].ID)
	assert.NotEmpty(t, lists.Items[1].CIDRs)
	s3 := lists.Items[1].ID

	other := newVpceFixture(t)
	assert.Equal(t, s3, vpcePrefixListID(t, other, "com.amazonaws.us-east-1.s3"), "the ID is derived, the same on every server")

	lists.Items = nil
	require.NoError(t, xml.Unmarshal(f.call(map[string]string{"Action": "DescribePrefixLists", "PrefixListId.1": s3}), &lists))
	require.Len(t, lists.Items, 1)
	lists.Items = nil
	require.NoError(t, xml.Unmarshal(f.call(map[string]string{"Action": "DescribePrefixLists", "MaxResults": "1"}), &lists))
	assert.Len(t, lists.Items, 1)
	assert.NotEmpty(t, lists.Next)

	var managed struct {
		Items []struct {
			ID      string `xml:"prefixListId"`
			Name    string `xml:"prefixListName"`
			Owner   string `xml:"ownerId"`
			ARN     string `xml:"prefixListArn"`
			State   string `xml:"state"`
			Version int    `xml:"version"`
			Max     int    `xml:"maxEntries"`
			Family  string `xml:"addressFamily"`
		} `xml:"prefixListSet>item"`
	}
	require.NoError(t, xml.Unmarshal(f.call(ec2OneFilter("DescribeManagedPrefixLists", "owner-id", "AWS")), &managed))
	require.Len(t, managed.Items, 2)
	m := managed.Items[1]
	assert.Equal(t, s3, m.ID)
	assert.Equal(t, "AWS", m.Owner)
	assert.Equal(t, "arn:aws:ec2:us-east-1:aws:prefix-list/"+s3, m.ARN)
	assert.Equal(t, "create-complete", m.State)
	assert.Equal(t, 1, m.Version)
	assert.Equal(t, "IPv4", m.Family)
	assert.Equal(t, len(lists.Items[0].CIDRs), m.Max)
	managed.Items = nil
	require.NoError(t, xml.Unmarshal(f.call(ec2OneFilter("DescribeManagedPrefixLists", "prefix-list-id", s3)), &managed))
	assert.Len(t, managed.Items, 1)

	var entries struct {
		CIDRs []string `xml:"entrySet>item>cidr"`
		Next  string   `xml:"nextToken"`
	}
	require.NoError(t, xml.Unmarshal(f.call(map[string]string{"Action": "GetManagedPrefixListEntries", "PrefixListId": s3, "TargetVersion": "1"}), &entries))
	assert.Equal(t, m.Max, len(entries.CIDRs))
	entries.CIDRs = nil
	require.NoError(t, xml.Unmarshal(f.call(map[string]string{"Action": "GetManagedPrefixListEntries", "PrefixListId": s3, "MaxResults": "1"}), &entries))
	assert.Len(t, entries.CIDRs, 1)
	assert.NotEmpty(t, entries.Next)

	for _, tc := range []struct {
		params map[string]string
		code   string
	}{
		{map[string]string{"Action": "DescribePrefixLists", "PrefixListId.1": "pl-00000000"}, "InvalidPrefixListId.NotFound"},
		{map[string]string{"Action": "DescribePrefixLists", "PrefixListId.1": "list-1"}, "InvalidPrefixListId.Malformed"},
		{map[string]string{"Action": "DescribePrefixLists", "MaxResults": "0"}, "InvalidParameterValue"},
		{map[string]string{"Action": "DescribePrefixLists", "NextToken": "x"}, "InvalidParameterValue"},
		{ec2OneFilter("DescribePrefixLists", "owner-id", "AWS"), "InvalidParameterValue"},
		{map[string]string{"Action": "DescribeManagedPrefixLists", "PrefixListId.1": "pl-00000000"}, "InvalidPrefixListID.NotFound"},
		{map[string]string{"Action": "DescribeManagedPrefixLists", "MaxResults": "101"}, "InvalidParameterValue"},
		{map[string]string{"Action": "DescribeManagedPrefixLists", "NextToken": "x"}, "InvalidParameterValue"},
		{ec2OneFilter("DescribeManagedPrefixLists", "no-such-filter", "x"), "InvalidParameterValue"},
		{map[string]string{"Action": "GetManagedPrefixListEntries"}, "MissingParameter"},
		{map[string]string{"Action": "GetManagedPrefixListEntries", "PrefixListId": "pl-00000000"}, "InvalidPrefixListID.NotFound"},
		{map[string]string{"Action": "GetManagedPrefixListEntries", "PrefixListId": s3, "TargetVersion": "2"}, "InvalidParameterValue"},
		{map[string]string{"Action": "GetManagedPrefixListEntries", "PrefixListId": s3, "MaxResults": "101"}, "InvalidParameterValue"},
		{map[string]string{"Action": "GetManagedPrefixListEntries", "PrefixListId": s3, "NextToken": "x"}, "InvalidParameterValue"},
	} {
		code, msg := vpceRefusal(t, f.ts, tc.params)
		assert.Equal(t, tc.code, code, "%v: %s", tc.params, msg)
	}
}

// vpceFaultWorld is a [vpceFixture] over a faulting store, with a gateway and an interface
// endpoint.
type vpceFaultWorld struct {
	vpceFixture
	state *eniFaultState
	gw    vpceItem
	ifc   vpceItem
}

// TestEC2VpcEndpoints_StoreFaultsAreInternalErrors pins that a record the endpoint paths cannot
// read or write fails the request with a server error rather than an answer decided on partial
// state.
func TestEC2VpcEndpoints_StoreFaultsAreInternalErrors(t *testing.T) {
	t.Parallel()
	ssm := "com.amazonaws.us-east-1.ssm"
	cases := []struct {
		name, method, prefix string
		prep                 func(w vpceFaultWorld)
		call                 func(w vpceFaultWorld) map[string]string
	}{
		{"describe, endpoint list", "List", "vpce:", nil, func(vpceFaultWorld) map[string]string {
			return map[string]string{"Action": "DescribeVpcEndpoints"}
		}},
		{"describe, purge", "Delete", "vpce:", func(w vpceFaultWorld) {
			w.call(map[string]string{"Action": "DeleteVpcEndpoints", "VpcEndpointId.1": w.gw.ID})
		}, func(vpceFaultWorld) map[string]string {
			return map[string]string{"Action": "DescribeVpcEndpoints"}
		}},
		{"create, VPC read", "Get", "vpc:", nil, func(w vpceFaultWorld) map[string]string {
			return map[string]string{"Action": "CreateVpcEndpoint", "VpcId": w.vpc, "ServiceName": "com.amazonaws.us-east-1.dynamodb"}
		}},
		{"create, route table read", "Get", "rtb:", nil, func(w vpceFaultWorld) map[string]string {
			return map[string]string{"Action": "CreateVpcEndpoint", "VpcId": w.vpc, "ServiceName": "com.amazonaws.us-east-1.dynamodb", "RouteTableId.1": w.mainRTB}
		}},
		{"create, route write", "Put", "rtb:", nil, func(w vpceFaultWorld) map[string]string {
			return map[string]string{"Action": "CreateVpcEndpoint", "VpcId": w.vpc, "ServiceName": "com.amazonaws.us-east-1.dynamodb", "RouteTableId.1": w.mainRTB}
		}},
		{"create, endpoint write", "Put", "vpce:", nil, func(w vpceFaultWorld) map[string]string {
			return map[string]string{"Action": "CreateVpcEndpoint", "VpcId": w.vpc, "ServiceName": "com.amazonaws.us-east-1.dynamodb"}
		}},
		{"create, subnet read", "Get", "subnet:", nil, func(w vpceFaultWorld) map[string]string {
			return map[string]string{"Action": "CreateVpcEndpoint", "VpcEndpointType": "Interface", "VpcId": w.vpc, "ServiceName": ssm, "SubnetId.1": w.subnetB, "PrivateDnsEnabled": "false"}
		}},
		{"create, interface write", "Put", "eni:", nil, func(w vpceFaultWorld) map[string]string {
			return map[string]string{"Action": "CreateVpcEndpoint", "VpcEndpointType": "Interface", "VpcId": w.vpc, "ServiceName": ssm, "SubnetId.1": w.subnetB, "PrivateDnsEnabled": "false"}
		}},
		{"create, address book", "Get", "ipalloc:", nil, func(w vpceFaultWorld) map[string]string {
			return map[string]string{"Action": "CreateVpcEndpoint", "VpcEndpointType": "Interface", "VpcId": w.vpc, "ServiceName": ssm, "SubnetId.1": w.subnetB, "PrivateDnsEnabled": "false"}
		}},
		{"create, private DNS conflict scan", "List", "vpce:", nil, func(w vpceFaultWorld) map[string]string {
			return map[string]string{"Action": "CreateVpcEndpoint", "VpcEndpointType": "Interface", "VpcId": w.vpc, "ServiceName": ssm, "SubnetId.1": w.subnetB}
		}},
		{"create, token retry read", "Get", "vpce:", func(w vpceFaultWorld) {
			w.call(map[string]string{"Action": "CreateVpcEndpoint", "VpcId": w.vpc, "ServiceName": "com.amazonaws.us-east-1.dynamodb", "ClientToken": "t"})
		}, func(w vpceFaultWorld) map[string]string {
			return map[string]string{"Action": "CreateVpcEndpoint", "VpcId": w.vpc, "ServiceName": "com.amazonaws.us-east-1.dynamodb", "ClientToken": "t"}
		}},
		{"modify, endpoint read", "Get", "vpce:", nil, func(w vpceFaultWorld) map[string]string {
			return map[string]string{"Action": "ModifyVpcEndpoint", "VpcEndpointId": w.gw.ID, "ResetPolicy": "true"}
		}},
		{"modify, endpoint write", "Put", "vpce:", nil, func(w vpceFaultWorld) map[string]string {
			return map[string]string{"Action": "ModifyVpcEndpoint", "VpcEndpointId": w.gw.ID, "ResetPolicy": "true"}
		}},
		{"modify, route removal read", "Get", "rtb:", nil, func(w vpceFaultWorld) map[string]string {
			return map[string]string{"Action": "ModifyVpcEndpoint", "VpcEndpointId": w.gw.ID, "RemoveRouteTableId.1": w.mainRTB}
		}},
		{"modify, route removal write", "Put", "rtb:", nil, func(w vpceFaultWorld) map[string]string {
			return map[string]string{"Action": "ModifyVpcEndpoint", "VpcEndpointId": w.gw.ID, "RemoveRouteTableId.1": w.mainRTB}
		}},
		{"modify, interface removal read", "Get", "eni:", nil, func(w vpceFaultWorld) map[string]string {
			return map[string]string{"Action": "ModifyVpcEndpoint", "VpcEndpointId": w.ifc.ID, "RemoveSubnetId.1": w.subnetA}
		}},
		{"modify, interface removal", "Delete", "eni:", nil, func(w vpceFaultWorld) map[string]string {
			return map[string]string{"Action": "ModifyVpcEndpoint", "VpcEndpointId": w.ifc.ID, "RemoveSubnetId.1": w.subnetA}
		}},
		{"modify, interface groups read", "Get", "eni:", nil, func(w vpceFaultWorld) map[string]string {
			return map[string]string{"Action": "ModifyVpcEndpoint", "VpcEndpointId": w.ifc.ID, "RemoveSecurityGroupId.1": w.ifc.Groups[0]}
		}},
		{"modify, interface groups write", "Put", "eni:", nil, func(w vpceFaultWorld) map[string]string {
			return map[string]string{"Action": "ModifyVpcEndpoint", "VpcEndpointId": w.ifc.ID, "RemoveSecurityGroupId.1": w.ifc.Groups[0]}
		}},
		{"modify, private DNS VPC read", "Get", "vpc:", nil, func(w vpceFaultWorld) map[string]string {
			return map[string]string{"Action": "ModifyVpcEndpoint", "VpcEndpointId": w.ifc.ID, "PrivateDnsEnabled": "true"}
		}},
		{"modify, subnet read", "Get", "subnet:", nil, func(w vpceFaultWorld) map[string]string {
			return map[string]string{"Action": "ModifyVpcEndpoint", "VpcEndpointId": w.ifc.ID, "AddSubnetId.1": w.subnetB}
		}},
		{"delete, endpoint read", "Get", "vpce:", nil, func(w vpceFaultWorld) map[string]string {
			return map[string]string{"Action": "DeleteVpcEndpoints", "VpcEndpointId.1": w.gw.ID}
		}},
		{"delete, endpoint write", "Put", "vpce:", nil, func(w vpceFaultWorld) map[string]string {
			return map[string]string{"Action": "DeleteVpcEndpoints", "VpcEndpointId.1": w.gw.ID}
		}},
		{"delete, route removal", "Put", "rtb:", nil, func(w vpceFaultWorld) map[string]string {
			return map[string]string{"Action": "DeleteVpcEndpoints", "VpcEndpointId.1": w.gw.ID}
		}},
		{"delete, interface removal", "Delete", "eni:", nil, func(w vpceFaultWorld) map[string]string {
			return map[string]string{"Action": "DeleteVpcEndpoints", "VpcEndpointId.1": w.ifc.ID}
		}},
		{"delete, address book write", "Put", "ipalloc:", nil, func(w vpceFaultWorld) map[string]string {
			return map[string]string{"Action": "DeleteVpcEndpoints", "VpcEndpointId.1": w.ifc.ID}
		}},
		{"delete VPC, endpoint scan", "List", "vpce:", nil, func(w vpceFaultWorld) map[string]string {
			return map[string]string{"Action": "DeleteVpc", "VpcId": w.vpc}
		}},
		{"route to an endpoint, endpoint read", "Get", "vpce:", nil, func(w vpceFaultWorld) map[string]string {
			return map[string]string{"Action": "CreateRoute", "RouteTableId": w.mainRTB, "DestinationCidrBlock": "192.0.2.0/24", "VpcEndpointId": w.gw.ID}
		}},
		{"describe interfaces, NAT gateway scan", "List", "nat:", nil, func(vpceFaultWorld) map[string]string {
			return map[string]string{"Action": "DescribeNetworkInterfaces"}
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			state := &eniFaultState{StateManager: emulator.NewMemoryStateManager()}
			w := vpceFaultWorld{vpceFixture: newVpceFixtureOn(t, newEC2TestServerWithState(t, state)), state: state}
			w.gw = vpceGateway(t, w.vpceFixture)
			w.ifc, _ = vpceCreate(t, w.vpceFixture, map[string]string{
				"VpcEndpointType": "Interface", "ServiceName": "com.amazonaws.us-east-1.kms", "SubnetId.1": w.subnetA,
			})
			if tc.prep != nil {
				tc.prep(w)
			}
			params := tc.call(w)
			w.state.arm(tc.method, tc.prefix)
			resp := ec2Request(t, w.ts, params)
			_ = resp.Body.Close()
			assert.Equal(t, http.StatusInternalServerError, resp.StatusCode, "%v", params)
		})
	}
}

// TestEC2RequesterManaged_AnOlderNatGatewaysInterfaceScanFaults covers the subnet scan the
// synthesized NAT interfaces read their zone from.
func TestEC2RequesterManaged_AnOlderNatGatewaysInterfaceScanFaults(t *testing.T) {
	t.Parallel()
	state := &eniFaultState{StateManager: emulator.NewMemoryStateManager()}
	ts := newEC2TestServerWithState(t, state)
	vpc := ec2CreateVPC(t, ts, "10.102.0.0/16")
	subnet := ec2CreateSubnetIn(t, ts, vpc, "10.102.1.0/24")
	raw, err := json.Marshal(emulator.EC2NATGateway{
		NatGatewayID: "nat-00000000000000079", SubnetID: subnet, VPCID: vpc, PrivateIP: "10.102.1.9",
		State: "available", ConnectivityType: "private", AccountID: "123456789012", Region: "us-east-1",
	})
	require.NoError(t, err)
	require.NoError(t, state.StateManager.Put(t.Context(), "ec2", "nat:123456789012/us-east-1/nat-00000000000000079", raw))
	state.arm("List", "subnet:")
	resp := ec2Request(t, ts, map[string]string{"Action": "DescribeNetworkInterfaces"})
	_ = resp.Body.Close()
	assert.Equal(t, http.StatusInternalServerError, resp.StatusCode)
}
