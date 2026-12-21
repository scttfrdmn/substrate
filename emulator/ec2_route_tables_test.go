package emulator_test

import (
	"context"
	"encoding/json"
	"encoding/xml"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/scttfrdmn/substrate/emulator"
)

// ec2RouteTableDoc is one DescribeRouteTables routeTableSet item, decoded.
type ec2RouteTableDoc struct {
	ID      string `xml:"routeTableId"`
	VpcID   string `xml:"vpcId"`
	OwnerID string `xml:"ownerId"`
	Routes  []struct {
		Dest      string `xml:"destinationCidrBlock"`
		GatewayID string `xml:"gatewayId"`
		NatID     string `xml:"natGatewayId"`
		State     string `xml:"state"`
		Origin    string `xml:"origin"`
	} `xml:"routeSet>item"`
	Associations []struct {
		ID           string `xml:"routeTableAssociationId"`
		RouteTableID string `xml:"routeTableId"`
		SubnetID     string `xml:"subnetId"`
		GatewayID    string `xml:"gatewayId"`
		Main         bool   `xml:"main"`
		State        string `xml:"associationState>state"`
	} `xml:"associationSet>item"`
	Tags []struct {
		Key   string `xml:"key"`
		Value string `xml:"value"`
	} `xml:"tagSet>item"`
}

// ec2DescribeRouteTable returns the one route table rtbID names.
func ec2DescribeRouteTable(t *testing.T, ts *httptest.Server, rtbID string) ec2RouteTableDoc {
	t.Helper()
	var doc struct {
		Tables []ec2RouteTableDoc `xml:"routeTableSet>item"`
	}
	ec2FleetXML(t, ts, map[string]string{"Action": "DescribeRouteTables", "RouteTableId.1": rtbID}, &doc)
	require.Len(t, doc.Tables, 1)
	return doc.Tables[0]
}

// ec2AssociateRouteTable associates rtbID with the subnet or gateway params names and returns the
// association ID.
func ec2AssociateRouteTable(t *testing.T, ts *httptest.Server, rtbID string, target map[string]string) string {
	t.Helper()
	var doc struct {
		ID    string `xml:"associationId"`
		State string `xml:"associationState>state"`
	}
	params := map[string]string{"Action": "AssociateRouteTable", "RouteTableId": rtbID}
	for k, v := range target {
		params[k] = v
	}
	ec2FleetXML(t, ts, params, &doc)
	require.True(t, strings.HasPrefix(doc.ID, "rtbassoc-"), doc.ID)
	require.Equal(t, "associated", doc.State, "AssociateRouteTable answers associationState")
	return doc.ID
}

// ec2MainRouteTableOf returns vpcID's main route table, by association.main and vpc-id — the
// lookup Terraform's aws_vpc makes.
func ec2MainRouteTableOf(t *testing.T, ts *httptest.Server, vpcID string) string {
	t.Helper()
	ids := ec2RouteTableIDsFor(t, ts, map[string]string{
		"Filter.1.Name": "association.main", "Filter.1.Value.1": "true",
		"Filter.2.Name": "vpc-id", "Filter.2.Value.1": vpcID,
	})
	require.Len(t, ids, 1, "exactly one main route table")
	return ids[0]
}

// TestEC2_CreateRouteTable_RendersTheRouteTable pins #1736's render: the local route with its
// origin, ownerId, the TagSpecification tags, and the present-when-empty sets of the page's
// sample.
func TestEC2_CreateRouteTable_RendersTheRouteTable(t *testing.T) {
	t.Parallel()
	ts := newEC2TestServer(t)
	vpcID := ec2CreateVPC(t, ts, "10.70.0.0/16")

	ec2RequireRefusal(t, ts, map[string]string{"Action": "CreateRouteTable"}, "MissingParameter")
	ec2RequireRefusal(t, ts, map[string]string{"Action": "CreateRouteTable", "VpcId": "vpc-0000000000000dead"},
		"InvalidVpcID.NotFound")
	ec2RequireRefusal(t, ts, ec2WithAction("CreateRouteTable", mergeParams(
		map[string]string{"VpcId": vpcID}, ec2TagSpecParams(1, "route-table", "aws:reserved", "x"))),
		"InvalidParameterValue")

	resp := ec2Request(t, ts, map[string]string{"Action": "CreateRouteTable", "VpcId": vpcID})
	body := readBody(t, resp)
	assert.Contains(t, body, "<ownerId>123456789012</ownerId>")
	assert.Contains(t, body, "<routeSet><item><destinationCidrBlock>10.70.0.0/16</destinationCidrBlock><gatewayId>local"+
		"</gatewayId><state>active</state><origin>CreateRouteTable</origin></item></routeSet>")
	assert.Contains(t, body, "<associationSet></associationSet><propagatingVgwSet></propagatingVgwSet><tagSet></tagSet>")

	var created struct {
		ID string `xml:"routeTable>routeTableId"`
	}
	ec2FleetXML(t, ts, ec2WithAction("CreateRouteTable", mergeParams(
		map[string]string{"VpcId": vpcID}, ec2TagSpecParams(1, "route-table", "Name", "public"),
		map[string]string{"TagSpecification.2.ResourceType": "vpc", "TagSpecification.2.Tag.1.Key": "Skip",
			"TagSpecification.2.Tag.1.Value": "me"})), &created)
	got := ec2DescribeRouteTable(t, ts, created.ID)
	require.Len(t, got.Tags, 1, "only the route-table scope is recorded")
	assert.Equal(t, "Name", got.Tags[0].Key)
	assert.Equal(t, "public", got.Tags[0].Value)
	assert.Equal(t, vpcID, got.VpcID)
	assert.Equal(t, "123456789012", got.OwnerID)
}

// mergeParams returns the union of the maps, later ones winning.
func mergeParams(maps ...map[string]string) map[string]string {
	out := map[string]string{}
	for _, m := range maps {
		for k, v := range m {
			out[k] = v
		}
	}
	return out
}

// TestEC2_CreateInternetGateway_RecordsTagSpecification pins #1736: CreateInternetGateway
// records TagSpecification.N, and both its response and DescribeInternetGateways render them.
func TestEC2_CreateInternetGateway_RecordsTagSpecification(t *testing.T) {
	t.Parallel()
	ts := newEC2TestServer(t)
	resp := ec2Request(t, ts, ec2WithAction("CreateInternetGateway", ec2TagSpecParams(1, "internet-gateway", "Name", "edge")))
	body := readBody(t, resp)
	require.Contains(t, body, "<tagSet><item><key>Name</key><value>edge</value></item></tagSet>")
	var doc struct {
		ID string `xml:"internetGateway>internetGatewayId"`
	}
	require.NoError(t, xml.Unmarshal([]byte(body), &doc))
	described := readBody(t, ec2Request(t, ts, map[string]string{"Action": "DescribeInternetGateways", "InternetGatewayId.1": doc.ID}))
	assert.Contains(t, described, "<key>Name</key><value>edge</value>")

	ec2RequireRefusal(t, ts, ec2WithAction("CreateInternetGateway", ec2TagSpecParams(1, "internet-gateway", "aws:x", "y")),
		"InvalidParameterValue")

	// A tag write naming a gateway takes the attachment lock as well as the tag lock.
	ec2OK(t, ts, map[string]string{"Action": "CreateTags", "ResourceId.1": doc.ID, "Tag.1.Key": "Env", "Tag.1.Value": "prod"})
	described = readBody(t, ec2Request(t, ts, map[string]string{"Action": "DescribeInternetGateways", "InternetGatewayId.1": doc.ID}))
	assert.Contains(t, described, "<key>Env</key><value>prod</value>")
}

// TestEC2_DescribeRouteTables_EveryFilterIsEvaluated pins #1736's filter set: each documented
// name selects on the member it names, where all but three answered every table.
func TestEC2_DescribeRouteTables_EveryFilterIsEvaluated(t *testing.T) {
	t.Parallel()
	ts := newEC2TestServer(t)
	vpcID := ec2CreateVPC(t, ts, "10.71.0.0/16")
	main := ec2MainRouteTableOf(t, ts, vpcID)
	subnet := ec2CreateSubnetIn(t, ts, vpcID, "10.71.1.0/24")
	igw := ec2AttachedIGW(t, ts, vpcID)
	nat := ec2CreateNatGatewayID(t, ts)

	var tagged struct {
		ID string `xml:"routeTable>routeTableId"`
	}
	ec2FleetXML(t, ts, ec2WithAction("CreateRouteTable", mergeParams(
		map[string]string{"VpcId": vpcID}, ec2TagSpecParams(1, "route-table", "Tier", "public"))), &tagged)
	public := tagged.ID
	edge := ec2CreateRouteTableID(t, ts, vpcID)
	empty := ec2CreateRouteTableID(t, ts, vpcID)

	subnetAssoc := ec2AssociateRouteTable(t, ts, public, map[string]string{"SubnetId": subnet})
	ec2AssociateRouteTable(t, ts, edge, map[string]string{"GatewayId": igw})
	ec2OK(t, ts, map[string]string{"Action": "CreateRoute", "RouteTableId": public, "DestinationCidrBlock": "0.0.0.0/0", "GatewayId": igw})
	ec2OK(t, ts, map[string]string{"Action": "CreateRoute", "RouteTableId": edge, "DestinationCidrBlock": "0.0.0.0/0", "NatGatewayId": nat})
	ec2OK(t, ts, map[string]string{"Action": "CreateRoute", "RouteTableId": empty, "DestinationIpv6CidrBlock": "::/0",
		"EgressOnlyInternetGatewayId": "eigw-0123456789abcdef0"})
	ec2OK(t, ts, map[string]string{"Action": "CreateRoute", "RouteTableId": empty, "DestinationPrefixListId": "pl-63a5400a",
		"TransitGatewayId": "tgw-0123456789abcdef0"})
	pcx := ec2CreatePeeringID(t, ts, vpcID, "10.99.0.0/16")
	ec2OK(t, ts, map[string]string{"Action": "CreateRoute", "RouteTableId": empty, "DestinationCidrBlock": "10.99.0.0/16",
		"VpcPeeringConnectionId": pcx})
	instance := ec2RunInstanceIDs(t, ts, map[string]string{
		"Action": "RunInstances", "ImageId": ec2TestImage, "MinCount": "1", "MaxCount": "1",
	})[0]
	ec2OK(t, ts, map[string]string{"Action": "CreateRoute", "RouteTableId": edge, "DestinationCidrBlock": "10.98.0.0/16",
		"InstanceId": instance})
	ec2OK(t, ts, map[string]string{"Action": "TerminateInstances", "InstanceId.1": instance})
	ec2OK(t, ts, map[string]string{"Action": "CreateRoute", "RouteTableId": edge, "DestinationCidrBlock": "10.97.0.0/16",
		"InstanceId": instance})

	inVPC := func(name string, values ...string) map[string]string {
		params := map[string]string{"Filter.1.Name": "vpc-id", "Filter.1.Value.1": vpcID, "Filter.2.Name": name}
		for i, v := range values {
			params["Filter.2.Value."+strconv.Itoa(i+1)] = v
		}
		return params
	}
	sorted := func(ids ...string) []string {
		return slices.Sorted(slices.Values(ids))
	}
	for _, tc := range []struct {
		name   string
		params map[string]string
		want   []string
	}{
		{"association.main=true", inVPC("association.main", "true"), []string{main}},
		{"association.main=false", inVPC("association.main", "false"), sorted(public, edge)},
		{"association.route-table-association-id", inVPC("association.route-table-association-id", subnetAssoc), []string{public}},
		{"association.route-table-id skips an unassociated table", inVPC("association.route-table-id", public, empty), []string{public}},
		{"association.subnet-id", inVPC("association.subnet-id", subnet), []string{public}},
		{"association.gateway-id", inVPC("association.gateway-id", igw), []string{edge}},
		{"association.subnet-id=* skips the main and gateway associations", inVPC("association.subnet-id", "*"), []string{public}},
		{"association.gateway-id=* skips the main and subnet associations", inVPC("association.gateway-id", "*"), []string{edge}},
		{"owner-id", inVPC("owner-id", "123456789012"), sorted(main, public, edge, empty)},
		{"owner-id of another account", inVPC("owner-id", "999999999999"), nil},
		{"route-table-id", inVPC("route-table-id", empty), []string{empty}},
		{"tag-key", inVPC("tag-key", "Tier"), []string{public}},
		{"tag:Tier", inVPC("tag:Tier", "public"), []string{public}},
		{"tag:Tier with another value", inVPC("tag:Tier", "private"), nil},
		{"route.destination-cidr-block", inVPC("route.destination-cidr-block", "0.0.0.0/0"), sorted(public, edge)},
		{"route.destination-ipv6-cidr-block", inVPC("route.destination-ipv6-cidr-block", "::/0"), []string{empty}},
		{"route.destination-prefix-list-id", inVPC("route.destination-prefix-list-id", "pl-63a5400a"), []string{empty}},
		{"route.egress-only-internet-gateway-id", inVPC("route.egress-only-internet-gateway-id", "eigw-0123456789abcdef0"), []string{empty}},
		{"route.gateway-id", inVPC("route.gateway-id", igw), []string{public}},
		{"route.gateway-id local", inVPC("route.gateway-id", "local"), sorted(main, public, edge, empty)},
		{"route.instance-id", inVPC("route.instance-id", instance), []string{edge}},
		{"route.nat-gateway-id", inVPC("route.nat-gateway-id", nat), []string{edge}},
		{"route.origin CreateRoute", inVPC("route.origin", "CreateRoute"), sorted(public, edge, empty)},
		{"route.origin CreateRouteTable", inVPC("route.origin", "CreateRouteTable"), sorted(main, public, edge, empty)},
		{"route.state blackhole", inVPC("route.state", "blackhole"), []string{edge}},
		{"route.transit-gateway-id", inVPC("route.transit-gateway-id", "tgw-0123456789abcdef0"), []string{empty}},
		{"route.vpc-peering-connection-id", inVPC("route.vpc-peering-connection-id", pcx), []string{empty}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, ec2RouteTableIDsFor(t, ts, tc.params))
		})
	}
}

// TestEC2_DescribeRouteTables_RendersEveryAssociation pins each association's routeTableId,
// target and associationState — what Terraform's aws_route_table_association reads and waits on.
func TestEC2_DescribeRouteTables_RendersEveryAssociation(t *testing.T) {
	t.Parallel()
	ts := newEC2TestServer(t)
	vpcID := ec2CreateVPC(t, ts, "10.72.0.0/16")
	main := ec2MainRouteTableOf(t, ts, vpcID)
	subnet := ec2CreateSubnetIn(t, ts, vpcID, "10.72.1.0/24")
	rtb := ec2CreateRouteTableID(t, ts, vpcID)
	igw := ec2AttachedIGW(t, ts, vpcID)
	subnetAssoc := ec2AssociateRouteTable(t, ts, rtb, map[string]string{"SubnetId": subnet})
	gatewayAssoc := ec2AssociateRouteTable(t, ts, rtb, map[string]string{"GatewayId": igw})

	got := ec2DescribeRouteTable(t, ts, rtb)
	require.Len(t, got.Associations, 2)
	assert.Equal(t, subnetAssoc, got.Associations[0].ID)
	assert.Equal(t, rtb, got.Associations[0].RouteTableID)
	assert.Equal(t, subnet, got.Associations[0].SubnetID)
	assert.Empty(t, got.Associations[0].GatewayID)
	assert.False(t, got.Associations[0].Main)
	assert.Equal(t, "associated", got.Associations[0].State)
	assert.Equal(t, gatewayAssoc, got.Associations[1].ID)
	assert.Equal(t, igw, got.Associations[1].GatewayID)
	assert.Empty(t, got.Associations[1].SubnetID)
	assert.Equal(t, "associated", got.Associations[1].State)

	mainDoc := ec2DescribeRouteTable(t, ts, main)
	require.Len(t, mainDoc.Associations, 1)
	assert.True(t, mainDoc.Associations[0].Main)
	assert.Equal(t, main, mainDoc.Associations[0].RouteTableID)
	assert.Empty(t, mainDoc.Associations[0].SubnetID, "an implicit association carries no subnet")
	assert.Equal(t, "associated", mainDoc.Associations[0].State)

	// A gateway association moves with ReplaceRouteTableAssociation, carrying its gateway.
	other := ec2CreateRouteTableID(t, ts, vpcID)
	var replaced struct {
		ID    string `xml:"newAssociationId"`
		State string `xml:"associationState>state"`
	}
	ec2FleetXML(t, ts, map[string]string{
		"Action": "ReplaceRouteTableAssociation", "AssociationId": gatewayAssoc, "RouteTableId": other,
	}, &replaced)
	assert.Equal(t, "associated", replaced.State)
	moved := ec2DescribeRouteTable(t, ts, other)
	require.Len(t, moved.Associations, 1)
	assert.Equal(t, igw, moved.Associations[0].GatewayID)
	assert.Equal(t, replaced.ID, moved.Associations[0].ID)
	ec2RequireRefusal(t, ts, map[string]string{
		"Action": "ReplaceRouteTableAssociation", "AssociationId": "rtbassoc-0000000000000dead", "RouteTableId": other,
	}, "InvalidAssociationID.NotFound")
}

// TestEC2_AssociateRouteTable_Refusals pins what AssociateRouteTable refuses (#1736), and that
// a refusal writes nothing.
func TestEC2_AssociateRouteTable_Refusals(t *testing.T) {
	t.Parallel()
	ts := newEC2TestServer(t)
	vpcID := ec2CreateVPC(t, ts, "10.73.0.0/16")
	otherVPC := ec2CreateVPC(t, ts, "10.74.0.0/16")
	subnet := ec2CreateSubnetIn(t, ts, vpcID, "10.73.1.0/24")
	foreign := ec2CreateSubnetIn(t, ts, otherVPC, "10.74.1.0/24")
	rtb := ec2CreateRouteTableID(t, ts, vpcID)
	second := ec2CreateRouteTableID(t, ts, vpcID)
	igw := ec2AttachedIGW(t, ts, vpcID)
	elsewhere := ec2AttachedIGW(t, ts, otherVPC)
	detached := ec2CreateIGW(t, ts)
	ec2AssociateRouteTable(t, ts, rtb, map[string]string{"SubnetId": subnet})
	ec2AssociateRouteTable(t, ts, rtb, map[string]string{"GatewayId": igw})

	assoc := func(rtbID string, kv ...string) map[string]string {
		params := map[string]string{"Action": "AssociateRouteTable"}
		if rtbID != "" {
			params["RouteTableId"] = rtbID
		}
		for i := 0; i+1 < len(kv); i += 2 {
			params[kv[i]] = kv[i+1]
		}
		return params
	}
	for _, tc := range []struct {
		name   string
		params map[string]string
		code   string
	}{
		{"no route table", assoc("", "SubnetId", subnet), "MissingParameter"},
		{"a route table that does not exist", assoc("rtb-0000000000000dead", "SubnetId", subnet), "InvalidRouteTableID.NotFound"},
		{"neither a subnet nor a gateway", assoc(second), "MissingParameter"},
		{"both a subnet and a gateway", assoc(second, "SubnetId", subnet, "GatewayId", igw), "InvalidParameterCombination"},
		{"a subnet that does not exist", assoc(second, "SubnetId", "subnet-0000000000000dead"), "InvalidSubnetID.NotFound"},
		{"a subnet in another VPC", assoc(second, "SubnetId", foreign), "InvalidParameterValue"},
		{"an internet gateway that does not exist", assoc(second, "GatewayId", "igw-0000000000000dead"), "InvalidGatewayID.NotFound"},
		{"a malformed internet gateway ID", assoc(second, "GatewayId", "igw-bogus"), "InvalidGatewayID.NotFound"},
		{"an upper-case internet gateway ID", assoc(second, "GatewayId", "igw-XYZ"), "InvalidGatewayID.NotFound"},
		{"a NAT gateway is not an association target", assoc(second, "GatewayId", "nat-0abc"), "InvalidGatewayID.NotFound"},
		{"a GatewayId naming no gateway kind", assoc(second, "GatewayId", "foo"), "InvalidGatewayID.NotFound"},
		{"an internet gateway attached to another VPC", assoc(second, "GatewayId", elsewhere), "Gateway.NotAttached"},
		{"an internet gateway attached to no VPC", assoc(second, "GatewayId", detached), "Gateway.NotAttached"},
		{"a subnet already associated elsewhere", assoc(second, "SubnetId", subnet), "Resource.AlreadyAssociated"},
		{"a subnet already associated here", assoc(rtb, "SubnetId", subnet), "Resource.AlreadyAssociated"},
		{"a gateway already associated", assoc(second, "GatewayId", igw), "Resource.AlreadyAssociated"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ec2RequireRefusal(t, ts, tc.params, tc.code)
		})
	}
	ec2RequireRefusalMessage(t, ts, assoc(second, "SubnetId", subnet), "Resource.AlreadyAssociated",
		"the specified association for route table "+second+" conflicts with an existing association")
	ec2RequireRefusalMessage(t, ts, assoc(second, "GatewayId", "foo"), "InvalidGatewayID.NotFound",
		"The gateway ID 'foo' does not exist")
	assert.Empty(t, ec2DescribeRouteTable(t, ts, second).Associations, "no refusal wrote an association")

	// A virtual private gateway is stored unresolved, as a route to one is.
	vgwAssoc := ec2AssociateRouteTable(t, ts, second, map[string]string{"GatewayId": "vgw-0123456789abcdef0"})
	assert.Equal(t, []string{second}, ec2RouteTableIDsFor(t, ts, ec2Filter("association.route-table-association-id", vgwAssoc)))
}

// ec2AttachedIGW creates an internet gateway attached to vpcID and returns its ID.
func ec2AttachedIGW(t *testing.T, ts *httptest.Server, vpcID string) string {
	t.Helper()
	igw := ec2CreateIGW(t, ts)
	ec2OK(t, ts, map[string]string{"Action": "AttachInternetGateway", "InternetGatewayId": igw, "VpcId": vpcID})
	return igw
}

// TestEC2_InternetGateway_EdgeAssociationHoldsTheGateway pins that a gateway a route table holds
// an edge association with can be neither detached nor deleted until the association goes.
func TestEC2_InternetGateway_EdgeAssociationHoldsTheGateway(t *testing.T) {
	t.Parallel()
	ts := newEC2TestServer(t)
	vpcID := ec2CreateVPC(t, ts, "10.80.0.0/16")
	rtb := ec2CreateRouteTableID(t, ts, vpcID)
	igw := ec2AttachedIGW(t, ts, vpcID)
	assocID := ec2AssociateRouteTable(t, ts, rtb, map[string]string{"GatewayId": igw})

	detach := map[string]string{"Action": "DetachInternetGateway", "InternetGatewayId": igw, "VpcId": vpcID}
	remove := map[string]string{"Action": "DeleteInternetGateway", "InternetGatewayId": igw}
	ec2RequireRefusalMessage(t, ts, detach, "DependencyViolation", "The specified object has dependent resources.")
	ec2RequireRefusal(t, ts, remove, "DependencyViolation")
	assert.Equal(t, []string{igw}, ec2IGWAttachedTo(t, ts, vpcID), "the refused detach left the gateway attached")

	ec2OK(t, ts, map[string]string{"Action": "DisassociateRouteTable", "AssociationId": assocID})
	ec2OK(t, ts, detach)
	ec2OK(t, ts, remove)
}

// ec2IGWAttachedTo returns the IDs of the internet gateways attached to vpcID.
func ec2IGWAttachedTo(t *testing.T, ts *httptest.Server, vpcID string) []string {
	t.Helper()
	var doc struct {
		IDs []string `xml:"internetGatewaySet>item>internetGatewayId"`
	}
	ec2FleetXML(t, ts, map[string]string{
		"Action": "DescribeInternetGateways", "Filter.1.Name": "attachment.vpc-id", "Filter.1.Value.1": vpcID,
	}, &doc)
	return doc.IDs
}

// TestEC2_InternetGateway_ConcurrentAssociateAndDelete races an edge association against the
// gateway's detach and delete. Whichever wins, no association is left naming a gateway that is
// gone or detached.
func TestEC2_InternetGateway_ConcurrentAssociateAndDelete(t *testing.T) {
	t.Parallel()
	ts := newEC2TestServer(t)
	for i := range 8 {
		vpcID := ec2CreateVPC(t, ts, "10."+strconv.Itoa(120+i)+".0.0/16")
		rtb := ec2CreateRouteTableID(t, ts, vpcID)
		igw := ec2AttachedIGW(t, ts, vpcID)
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			resp := ec2Request(t, ts, map[string]string{"Action": "AssociateRouteTable", "RouteTableId": rtb, "GatewayId": igw})
			resp.Body.Close() //nolint:errcheck
		}()
		go func() {
			defer wg.Done()
			for _, params := range []map[string]string{
				{"Action": "DetachInternetGateway", "InternetGatewayId": igw, "VpcId": vpcID},
				{"Action": "DeleteInternetGateway", "InternetGatewayId": igw},
			} {
				resp := ec2Request(t, ts, params)
				resp.Body.Close() //nolint:errcheck
			}
		}()
		wg.Wait()
		associated := len(ec2DescribeRouteTable(t, ts, rtb).Associations) > 0
		attached := slices.Contains(ec2IGWAttachedTo(t, ts, vpcID), igw)
		assert.Equal(t, associated, attached,
			"round %d: an association exists exactly when its gateway is still attached", i)
	}
}

// TestEC2_DisassociateRouteTable_RefusesAnUnknownAssociation pins InvalidAssociationID.NotFound
// for an AssociationId naming nothing (#1736).
func TestEC2_DisassociateRouteTable_RefusesAnUnknownAssociation(t *testing.T) {
	t.Parallel()
	ts := newEC2TestServer(t)
	vpcID := ec2CreateVPC(t, ts, "10.75.0.0/16")
	subnet := ec2CreateSubnetIn(t, ts, vpcID, "10.75.1.0/24")
	rtb := ec2CreateRouteTableID(t, ts, vpcID)
	assocID := ec2AssociateRouteTable(t, ts, rtb, map[string]string{"SubnetId": subnet})

	ec2RequireRefusal(t, ts, map[string]string{"Action": "DisassociateRouteTable"}, "MissingParameter")
	ec2RequireRefusalMessage(t, ts, map[string]string{"Action": "DisassociateRouteTable", "AssociationId": "rtbassoc-0000000000000dead"},
		"InvalidAssociationID.NotFound", "The association ID 'rtbassoc-0000000000000dead' does not exist")
	ec2OK(t, ts, map[string]string{"Action": "DisassociateRouteTable", "AssociationId": assocID})
	assert.Empty(t, ec2DescribeRouteTable(t, ts, rtb).Associations)
	ec2RequireRefusal(t, ts, map[string]string{"Action": "DisassociateRouteTable", "AssociationId": assocID},
		"InvalidAssociationID.NotFound")
	// The subnet is free again.
	ec2AssociateRouteTable(t, ts, rtb, map[string]string{"SubnetId": subnet})
}

// TestEC2_DisassociateRouteTable_RefusesTheMainAssociation pins InvalidParameterValue for the
// main association, which stays where it was: only ReplaceRouteTableAssociation moves it.
func TestEC2_DisassociateRouteTable_RefusesTheMainAssociation(t *testing.T) {
	t.Parallel()
	ts := newEC2TestServer(t)
	vpcID := ec2CreateVPC(t, ts, "10.79.0.0/16")
	main := ec2MainRouteTableOf(t, ts, vpcID)
	mainAssoc := ec2DescribeRouteTable(t, ts, main).Associations[0].ID

	ec2RequireRefusalMessage(t, ts, map[string]string{"Action": "DisassociateRouteTable", "AssociationId": mainAssoc},
		"InvalidParameterValue", "cannot disassociate the main route table association "+mainAssoc)
	got := ec2DescribeRouteTable(t, ts, main)
	require.Len(t, got.Associations, 1)
	assert.True(t, got.Associations[0].Main, "the refusal left the main association in place")

	// ReplaceRouteTableAssociation moves it, and the former main table is then free to delete.
	other := ec2CreateRouteTableID(t, ts, vpcID)
	ec2OK(t, ts, map[string]string{"Action": "ReplaceRouteTableAssociation", "AssociationId": mainAssoc, "RouteTableId": other})
	assert.Equal(t, other, ec2MainRouteTableOf(t, ts, vpcID))
	ec2OK(t, ts, map[string]string{"Action": "DeleteRouteTable", "RouteTableId": main})
}

// ec2ReplaceWorld is two VPCs, A holding a subnet association, an edge association and the main
// association, and B holding one route table.
type ec2ReplaceWorld struct {
	ts                                   *httptest.Server
	state                                emulator.StateManager
	vpcA, vpcB, rtbA, rtbA2, rtbB        string
	mainA, igw, subnet                   string
	subnetAssoc, gatewayAssoc, mainAssoc string
}

func newEC2ReplaceWorld(t *testing.T) ec2ReplaceWorld {
	t.Helper()
	state := emulator.NewMemoryStateManager()
	ts := newEC2TestServerWithState(t, state)
	w := ec2ReplaceWorld{ts: ts, state: state, vpcA: ec2CreateVPC(t, ts, "10.83.0.0/16"), vpcB: ec2CreateVPC(t, ts, "10.84.0.0/16")}
	w.rtbA, w.rtbA2 = ec2CreateRouteTableID(t, ts, w.vpcA), ec2CreateRouteTableID(t, ts, w.vpcA)
	w.rtbB = ec2CreateRouteTableID(t, ts, w.vpcB)
	w.mainA = ec2MainRouteTableOf(t, ts, w.vpcA)
	w.mainAssoc = ec2DescribeRouteTable(t, ts, w.mainA).Associations[0].ID
	w.subnet = ec2CreateSubnetIn(t, ts, w.vpcA, "10.83.1.0/24")
	w.igw = ec2AttachedIGW(t, ts, w.vpcA)
	w.subnetAssoc = ec2AssociateRouteTable(t, ts, w.rtbA, map[string]string{"SubnetId": w.subnet})
	w.gatewayAssoc = ec2AssociateRouteTable(t, ts, w.rtbA, map[string]string{"GatewayId": w.igw})
	return w
}

// ec2AssociationIDsOf returns the association IDs rtbID holds.
func ec2AssociationIDsOf(t *testing.T, ts *httptest.Server, rtbID string) []string {
	t.Helper()
	var ids []string
	for _, a := range ec2DescribeRouteTable(t, ts, rtbID).Associations {
		ids = append(ids, a.ID)
	}
	return ids
}

// TestEC2_ReplaceRouteTableAssociation_StaysInItsVPC pins that ReplaceRouteTableAssociation moves a
// subnet, gateway or main association only to a route table in the association's own VPC, and that
// a refused move leaves the association where it was.
func TestEC2_ReplaceRouteTableAssociation_StaysInItsVPC(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name  string
		assoc func(w ec2ReplaceWorld) (assocID, holder string)
	}{
		{"subnet", func(w ec2ReplaceWorld) (string, string) { return w.subnetAssoc, w.rtbA }},
		{"gateway", func(w ec2ReplaceWorld) (string, string) { return w.gatewayAssoc, w.rtbA }},
		{"main", func(w ec2ReplaceWorld) (string, string) { return w.mainAssoc, w.mainA }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			w := newEC2ReplaceWorld(t)
			assocID, holder := tc.assoc(w)
			replace := func(rtbID string) map[string]string {
				return map[string]string{"Action": "ReplaceRouteTableAssociation", "AssociationId": assocID, "RouteTableId": rtbID}
			}

			ec2RequireRefusalMessage(t, w.ts, replace(w.rtbB), "InvalidParameterValue",
				"route table association "+assocID+" and route table "+w.rtbB+" belong to different networks")
			assert.Contains(t, ec2AssociationIDsOf(t, w.ts, holder), assocID, "the refused move left the association in place")
			assert.Empty(t, ec2AssociationIDsOf(t, w.ts, w.rtbB), "the refused move wrote nothing to the other VPC's table")

			var moved struct {
				ID string `xml:"newAssociationId"`
			}
			ec2FleetXML(t, w.ts, replace(w.rtbA2), &moved)
			assert.Equal(t, []string{moved.ID}, ec2AssociationIDsOf(t, w.ts, w.rtbA2), "a move within the VPC succeeds")
		})
	}

	// A gateway association, refused a move to another VPC's table, still holds only its own VPC's
	// attachment: once disassociated, the gateway detaches.
	w := newEC2ReplaceWorld(t)
	ec2RequireRefusal(t, w.ts, map[string]string{
		"Action": "ReplaceRouteTableAssociation", "AssociationId": w.gatewayAssoc, "RouteTableId": w.rtbB,
	}, "InvalidParameterValue")
	ec2OK(t, w.ts, map[string]string{"Action": "DisassociateRouteTable", "AssociationId": w.gatewayAssoc})
	ec2OK(t, w.ts, map[string]string{"Action": "DetachInternetGateway", "InternetGatewayId": w.igw, "VpcId": w.vpcA})
}

// TestEC2_ReplaceRouteTableAssociation_ChecksARecordsOwnTarget pins the move check against records
// an older build could write: a gateway association whose gateway is no longer attached to the VPC
// is Gateway.NotAttached, and a subnet association held by a table in another VPC than the subnet's
// moves only to a table in the subnet's VPC.
func TestEC2_ReplaceRouteTableAssociation_ChecksARecordsOwnTarget(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	const scope = "123456789012/us-east-1/"
	put := func(t *testing.T, state emulator.StateManager, key string, v any) {
		t.Helper()
		data, err := json.Marshal(v)
		require.NoError(t, err)
		require.NoError(t, state.Put(ctx, "ec2", key, data))
	}

	t.Run("detached gateway", func(t *testing.T) {
		t.Parallel()
		w := newEC2ReplaceWorld(t)
		put(t, w.state, "igw:"+scope+w.igw, emulator.EC2InternetGateway{
			InternetGatewayID: w.igw, AccountID: "123456789012", Region: "us-east-1",
		})
		ec2RequireRefusal(t, w.ts, map[string]string{
			"Action": "ReplaceRouteTableAssociation", "AssociationId": w.gatewayAssoc, "RouteTableId": w.rtbA2,
		}, "Gateway.NotAttached")
		assert.Contains(t, ec2AssociationIDsOf(t, w.ts, w.rtbA), w.gatewayAssoc)
	})

	t.Run("subnet held across VPCs", func(t *testing.T) {
		t.Parallel()
		w := newEC2ReplaceWorld(t)
		subnetB := ec2CreateSubnetIn(t, w.ts, w.vpcB, "10.84.1.0/24")
		data, err := w.state.Get(ctx, "ec2", "rtb:"+scope+w.rtbA)
		require.NoError(t, err)
		var rtb emulator.EC2RouteTable
		require.NoError(t, json.Unmarshal(data, &rtb))
		const stale = "rtbassoc-0000000000000beef"
		rtb.Associations = append(rtb.Associations, emulator.EC2RTAssociation{AssociationID: stale, SubnetID: subnetB, State: "associated"})
		put(t, w.state, "rtb:"+scope+w.rtbA, rtb)

		ec2RequireRefusalMessage(t, w.ts, map[string]string{
			"Action": "ReplaceRouteTableAssociation", "AssociationId": stale, "RouteTableId": w.rtbA2,
		}, "InvalidParameterValue", "route table association "+stale+" and route table "+w.rtbA2+" belong to different networks")
		ec2OK(t, w.ts, map[string]string{"Action": "ReplaceRouteTableAssociation", "AssociationId": stale, "RouteTableId": w.rtbB})
		assert.NotContains(t, ec2AssociationIDsOf(t, w.ts, w.rtbA), stale, "the move to the subnet's own VPC took the association")
		assert.Len(t, ec2AssociationIDsOf(t, w.ts, w.rtbB), 1)
	})
}

// TestCFN_SweepToleratesARemovedRouteTableAssociation pins that a stack whose
// SubnetRouteTableAssociation was removed out of band still deletes: the disassociate answers
// InvalidAssociationID.NotFound, which the sweep reads as already gone.
func TestCFN_SweepToleratesARemovedRouteTableAssociation(t *testing.T) {
	d, _, _, _ := newSweepDeployer(t)
	ctx := context.Background()
	const template = `{
  "Resources": {
    "Net": {"Type": "AWS::EC2::VPC", "Properties": {"CidrBlock": "10.42.0.0/16"}},
    "Sn": {"Type": "AWS::EC2::Subnet", "Properties": {"VpcId": {"Ref": "Net"}, "CidrBlock": "10.42.1.0/24"}},
    "Rt": {"Type": "AWS::EC2::RouteTable", "Properties": {"VpcId": {"Ref": "Net"}}},
    "Assoc": {"Type": "AWS::EC2::SubnetRouteTableAssociation", "Properties": {
      "SubnetId": {"Ref": "Sn"}, "RouteTableId": {"Ref": "Rt"}}}
  }
}`
	result, err := d.Deploy(ctx, template, "rtassoc", nil)
	require.NoError(t, err)
	assocID := ""
	for _, r := range result.Resources {
		if r.LogicalID == "Assoc" {
			assocID = r.PhysicalID
		}
	}
	require.NotEmpty(t, assocID)

	disassociate := &emulator.AWSRequest{
		Service: "ec2", Operation: "DisassociateRouteTable", Headers: map[string]string{},
		Params: map[string]string{"Action": "DisassociateRouteTable", "AssociationId": assocID},
	}
	resp, err := d.DispatchForTest(ctx, disassociate, "rtassoc")
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	_, err = d.DispatchForTest(ctx, disassociate, "rtassoc")
	require.Error(t, err, "a second disassociate of the same association is refused")
	require.Contains(t, err.Error(), "InvalidAssociationID.NotFound")

	assert.NoError(t, d.DeleteStack(ctx, "rtassoc"), "an already-removed association is not a failed delete")
	stacks, err := d.ListStacks(ctx)
	require.NoError(t, err)
	assert.Empty(t, stacks)
}

// TestEC2_DeleteRouteTable_RefusesAnAssociatedTable pins DependencyViolation for a table with an
// association, the main one included, and that deleting a subnet takes its association with it.
func TestEC2_DeleteRouteTable_RefusesAnAssociatedTable(t *testing.T) {
	t.Parallel()
	ts := newEC2TestServer(t)
	vpcID := ec2CreateVPC(t, ts, "10.76.0.0/16")
	main := ec2MainRouteTableOf(t, ts, vpcID)
	subnet := ec2CreateSubnetIn(t, ts, vpcID, "10.76.1.0/24")
	rtb := ec2CreateRouteTableID(t, ts, vpcID)
	assocID := ec2AssociateRouteTable(t, ts, rtb, map[string]string{"SubnetId": subnet})

	ec2RequireRefusalMessage(t, ts, map[string]string{"Action": "DeleteRouteTable", "RouteTableId": rtb},
		"DependencyViolation", "The routeTable '"+rtb+"' has dependencies and cannot be deleted.")
	ec2RequireRefusal(t, ts, map[string]string{"Action": "DeleteRouteTable", "RouteTableId": main}, "DependencyViolation")

	ec2OK(t, ts, map[string]string{"Action": "DeleteSubnet", "SubnetId": subnet})
	assert.Empty(t, ec2DescribeRouteTable(t, ts, rtb).Associations, "the subnet's association went with it")
	ec2RequireRefusal(t, ts, map[string]string{"Action": "DisassociateRouteTable", "AssociationId": assocID},
		"InvalidAssociationID.NotFound")
	ec2OK(t, ts, map[string]string{"Action": "DeleteRouteTable", "RouteTableId": rtb})
	ec2OK(t, ts, map[string]string{"Action": "DeleteVpc", "VpcId": vpcID})
}

// TestEC2_RouteTable_RecordWrittenBeforeAssociationState pins the additive schema: an
// association stored with no state reads as associated, and a route stored with no origin
// derives one.
func TestEC2_RouteTable_RecordWrittenBeforeAssociationState(t *testing.T) {
	t.Parallel()
	state := emulator.NewMemoryStateManager()
	ts := newEC2TestServerWithState(t, state)
	vpcID := ec2CreateVPC(t, ts, "10.77.0.0/16")
	rtb := ec2CreateRouteTableID(t, ts, vpcID)

	key := "rtb:123456789012/us-east-1/" + rtb
	raw, err := state.Get(context.Background(), "ec2", key)
	require.NoError(t, err)
	var record map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(raw, &record))
	record["routes"] = json.RawMessage(`[{"destination_cidr":"10.77.0.0/16","gateway_id":"local","state":"active"},` +
		`{"destination_cidr":"0.0.0.0/0","gateway_id":"igw-0123456789abcdef0","state":"active"}]`)
	record["associations"] = json.RawMessage(`[{"association_id":"rtbassoc-0123456789abcdef0","subnet_id":"subnet-0123456789abcdef0","main":false}]`)
	patched, err := json.Marshal(record)
	require.NoError(t, err)
	require.NoError(t, state.Put(context.Background(), "ec2", key, patched))

	got := ec2DescribeRouteTable(t, ts, rtb)
	require.Len(t, got.Associations, 1)
	assert.Equal(t, "associated", got.Associations[0].State)
	require.Len(t, got.Routes, 2)
	assert.Equal(t, "CreateRouteTable", got.Routes[0].Origin)
	assert.Equal(t, "CreateRoute", got.Routes[1].Origin)
}

// TestEC2_AssociateRouteTable_ConcurrentAssociationsOfOneSubnet pins the lock (#1736): of many
// concurrent associations of one subnet, across tables, exactly one succeeds.
func TestEC2_AssociateRouteTable_ConcurrentAssociationsOfOneSubnet(t *testing.T) {
	t.Parallel()
	ts := newEC2TestServer(t)
	vpcID := ec2CreateVPC(t, ts, "10.78.0.0/16")
	subnet := ec2CreateSubnetIn(t, ts, vpcID, "10.78.1.0/24")
	const n = 8
	tables := make([]string, n)
	for i := range tables {
		tables[i] = ec2CreateRouteTableID(t, ts, vpcID)
	}
	var wg sync.WaitGroup
	statuses := make([]int, n)
	for i := range tables {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			resp := ec2Request(t, ts, map[string]string{"Action": "AssociateRouteTable", "RouteTableId": tables[i], "SubnetId": subnet})
			statuses[i] = resp.StatusCode
			_ = resp.Body.Close()
		}(i)
	}
	wg.Wait()
	ok := 0
	for _, s := range statuses {
		if s == 200 {
			ok++
		}
	}
	assert.Equal(t, 1, ok, "exactly one association of the subnet succeeds: %v", statuses)
	assert.Len(t, ec2RouteTableIDsFor(t, ts, ec2Filter("association.subnet-id", subnet)), 1)
}

// TestEC2_DescribeNatGateways_RendersAndFiltersTags pins #1736's NAT gateway half: tagSet
// renders, and the four filters that answered every gateway select.
func TestEC2_DescribeNatGateways_RendersAndFiltersTags(t *testing.T) {
	t.Parallel()
	ts := newEC2TestServer(t)
	nat := ec2CreateNatGatewayID(t, ts)
	ec2OK(t, ts, map[string]string{"Action": "CreateTags", "ResourceId.1": nat, "Tag.1.Key": "Name", "Tag.1.Value": "nat-a"})
	var doc struct {
		Items []struct {
			ID       string `xml:"natGatewayId"`
			SubnetID string `xml:"subnetId"`
			Tags     []struct {
				Key string `xml:"key"`
			} `xml:"tagSet>item"`
		} `xml:"natGatewaySet>item"`
	}
	ec2FleetXML(t, ts, map[string]string{"Action": "DescribeNatGateways", "NatGatewayId.1": nat}, &doc)
	require.Len(t, doc.Items, 1)
	require.Len(t, doc.Items[0].Tags, 1)
	assert.Equal(t, "Name", doc.Items[0].Tags[0].Key)
	subnet := doc.Items[0].SubnetID

	count := func(name, value string) int {
		var res struct {
			IDs []string `xml:"natGatewaySet>item>natGatewayId"`
		}
		ec2FleetXML(t, ts, ec2OneFilter("DescribeNatGateways", name, value), &res)
		return len(res.IDs)
	}
	for _, tc := range []struct {
		name, value string
		want        int
	}{
		{"nat-gateway-id", nat, 1},
		{"nat-gateway-id", "nat-0000000000000dead", 0},
		{"subnet-id", subnet, 1},
		{"subnet-id", "subnet-0000000000000dead", 0},
		{"tag-key", "Name", 1},
		{"tag-key", "Other", 0},
		{"tag:Name", "nat-a", 1},
		{"tag:Name", "nat-b", 0},
	} {
		assert.Equal(t, tc.want, count(tc.name, tc.value), "%s=%s", tc.name, tc.value)
	}
}

// TestEC2_DescribeAddressesAttribute pins the operation Terraform's aws_eip reads after every
// create (#1736): each address's allocation ID and public IP, no PTR record, the published
// Attribute value and MaxResults range, and NotFound for an allocation naming nothing.
func TestEC2_DescribeAddressesAttribute(t *testing.T) {
	t.Parallel()
	ts := newEC2TestServer(t)
	alloc := func() (string, string) {
		var addr struct {
			AllocationID string `xml:"allocationId"`
			PublicIP     string `xml:"publicIp"`
		}
		ec2FleetXML(t, ts, map[string]string{"Action": "AllocateAddress", "Domain": "vpc"}, &addr)
		return addr.AllocationID, addr.PublicIP
	}
	first, firstIP := alloc()
	second, _ := alloc()

	type attrDoc struct {
		Items []struct {
			AllocationID string `xml:"allocationId"`
			PublicIP     string `xml:"publicIp"`
		} `xml:"addressSet>item"`
		NextToken string `xml:"nextToken"`
	}
	var one attrDoc
	body := readBody(t, ec2Request(t, ts, map[string]string{
		"Action": "DescribeAddressesAttribute", "AllocationId.1": first, "Attribute": "domain-name",
	}))
	require.NoError(t, xml.Unmarshal([]byte(body), &one))
	require.Len(t, one.Items, 1)
	assert.Equal(t, first, one.Items[0].AllocationID)
	assert.Equal(t, firstIP, one.Items[0].PublicIP)
	assert.NotContains(t, body, "ptrRecord")

	var all attrDoc
	ec2FleetXML(t, ts, map[string]string{"Action": "DescribeAddressesAttribute"}, &all)
	assert.Len(t, all.Items, 2)

	var page attrDoc
	ec2FleetXML(t, ts, map[string]string{"Action": "DescribeAddressesAttribute", "MaxResults": "1"}, &page)
	require.Len(t, page.Items, 1)
	require.NotEmpty(t, page.NextToken)
	var rest attrDoc
	ec2FleetXML(t, ts, map[string]string{"Action": "DescribeAddressesAttribute", "MaxResults": "1", "NextToken": page.NextToken}, &rest)
	require.Len(t, rest.Items, 1)
	assert.ElementsMatch(t, []string{first, second}, []string{page.Items[0].AllocationID, rest.Items[0].AllocationID})

	for _, tc := range []struct {
		name   string
		params map[string]string
		code   string
	}{
		{"an unpublished attribute", map[string]string{"Attribute": "ptr-record"}, "InvalidParameterValue"},
		{"an allocation naming nothing", map[string]string{"AllocationId.1": "eipalloc-0000000000000dead"}, "InvalidAllocationID.NotFound"},
		{"MaxResults below the floor", map[string]string{"MaxResults": "0"}, "InvalidParameterValue"},
		{"MaxResults above the ceiling", map[string]string{"MaxResults": "1001"}, "InvalidParameterValue"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ec2RequireRefusal(t, ts, ec2WithAction("DescribeAddressesAttribute", tc.params), tc.code)
		})
	}
}

// TestEC2_RouteTable_StoreFaultsAreInternalErrors pins that a route table path that cannot read
// or write its records fails with a server error rather than an answer decided on partial state.
func TestEC2_RouteTable_StoreFaultsAreInternalErrors(t *testing.T) {
	t.Parallel()
	type world struct {
		ts                    *httptest.Server
		state                 *eniFaultState
		vpc, subnet, rtb, igw string
		spare, assoc, alloc   string
	}
	build := func(t *testing.T) world {
		t.Helper()
		state := &eniFaultState{StateManager: emulator.NewMemoryStateManager()}
		ts := newEC2TestServerWithState(t, state)
		w := world{ts: ts, state: state, vpc: ec2CreateVPC(t, ts, "10.79.0.0/16")}
		w.subnet = ec2CreateSubnetIn(t, ts, w.vpc, "10.79.1.0/24")
		w.rtb = ec2CreateRouteTableID(t, ts, w.vpc)
		w.igw = ec2AttachedIGW(t, ts, w.vpc)
		w.spare = ec2CreateIGW(t, ts)
		w.assoc = ec2AssociateRouteTable(t, ts, w.rtb, map[string]string{"SubnetId": w.subnet})
		var addr struct {
			AllocationID string `xml:"allocationId"`
		}
		ec2FleetXML(t, ts, map[string]string{"Action": "AllocateAddress", "Domain": "vpc"}, &addr)
		w.alloc = addr.AllocationID
		return w
	}
	cases := []struct {
		name, method, prefix string
		call                 func(w world) map[string]string
	}{
		{"create, VPC read", "Get", "vpc:", func(w world) map[string]string {
			return map[string]string{"Action": "CreateRouteTable", "VpcId": w.vpc}
		}},
		{"create, write", "Put", "rtb:", func(w world) map[string]string {
			return map[string]string{"Action": "CreateRouteTable", "VpcId": w.vpc}
		}},
		{"create, index write", "Put", "rtb_ids:", func(w world) map[string]string {
			return map[string]string{"Action": "CreateRouteTable", "VpcId": w.vpc}
		}},
		{"describe, list", "List", "rtb:", func(world) map[string]string {
			return map[string]string{"Action": "DescribeRouteTables"}
		}},
		{"associate, table read", "Get", "rtb:", func(w world) map[string]string {
			return map[string]string{"Action": "AssociateRouteTable", "RouteTableId": w.rtb, "GatewayId": w.igw}
		}},
		{"associate, subnet read", "Get", "subnet:", func(w world) map[string]string {
			return map[string]string{"Action": "AssociateRouteTable", "RouteTableId": w.rtb, "SubnetId": w.subnet}
		}},
		{"associate, gateway read", "Get", "igw:", func(w world) map[string]string {
			return map[string]string{"Action": "AssociateRouteTable", "RouteTableId": w.rtb, "GatewayId": w.igw}
		}},
		{"associate, conflict scan", "List", "rtb:", func(w world) map[string]string {
			return map[string]string{"Action": "AssociateRouteTable", "RouteTableId": w.rtb, "GatewayId": w.igw}
		}},
		{"associate, write", "Put", "rtb:", func(w world) map[string]string {
			return map[string]string{"Action": "AssociateRouteTable", "RouteTableId": w.rtb, "GatewayId": w.igw}
		}},
		{"disassociate, scan", "List", "rtb:", func(w world) map[string]string {
			return map[string]string{"Action": "DisassociateRouteTable", "AssociationId": w.assoc}
		}},
		{"disassociate, write", "Put", "rtb:", func(w world) map[string]string {
			return map[string]string{"Action": "DisassociateRouteTable", "AssociationId": w.assoc}
		}},
		{"replace, subnet read", "Get", "subnet:", func(w world) map[string]string {
			return map[string]string{"Action": "ReplaceRouteTableAssociation", "AssociationId": w.assoc, "RouteTableId": w.rtb}
		}},
		{"delete, read", "Get", "rtb:", func(w world) map[string]string {
			return map[string]string{"Action": "DeleteRouteTable", "RouteTableId": w.rtb}
		}},
		{"delete subnet, association scan", "List", "rtb:", func(w world) map[string]string {
			return map[string]string{"Action": "DeleteSubnet", "SubnetId": w.subnet}
		}},
		{"delete subnet, association write", "Put", "rtb:", func(w world) map[string]string {
			return map[string]string{"Action": "DeleteSubnet", "SubnetId": w.subnet}
		}},
		{"detach gateway, association scan", "List", "rtb:", func(w world) map[string]string {
			return map[string]string{"Action": "DetachInternetGateway", "InternetGatewayId": w.igw, "VpcId": w.vpc}
		}},
		{"delete gateway, association scan", "List", "rtb:", func(w world) map[string]string {
			return map[string]string{"Action": "DeleteInternetGateway", "InternetGatewayId": w.spare}
		}},
		{"create gateway, write", "Put", "igw:", func(world) map[string]string {
			return map[string]string{"Action": "CreateInternetGateway"}
		}},
		{"addresses attribute, scan", "List", "eip:", func(world) map[string]string {
			return map[string]string{"Action": "DescribeAddressesAttribute"}
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			w := build(t)
			params := tc.call(w)
			w.state.arm(tc.method, tc.prefix)
			resp := ec2Request(t, w.ts, params)
			_ = resp.Body.Close()
			assert.Equal(t, http.StatusInternalServerError, resp.StatusCode, "%v", params)
		})
	}

	// A route table whose record cannot be decoded is an error for the paths that decide from it.
	w := build(t)
	require.NoError(t, w.state.StateManager.Put(context.Background(), "ec2", "rtb:123456789012/us-east-1/"+w.rtb, []byte("{")))
	for _, params := range []map[string]string{
		{"Action": "DeleteRouteTable", "RouteTableId": w.rtb},
		{"Action": "DisassociateRouteTable", "AssociationId": w.assoc},
	} {
		resp := ec2Request(t, w.ts, params)
		_ = resp.Body.Close()
		assert.Equal(t, http.StatusInternalServerError, resp.StatusCode, "%v", params)
	}
	vpcRaw := `{"vpc_id":"` + w.vpc + `"`
	require.NoError(t, w.state.StateManager.Put(context.Background(), "ec2", "vpc:123456789012/us-east-1/"+w.vpc, []byte(vpcRaw)))
	resp := ec2Request(t, w.ts, map[string]string{"Action": "CreateRouteTable", "VpcId": w.vpc})
	_ = resp.Body.Close()
	assert.Equal(t, http.StatusInternalServerError, resp.StatusCode)
}
