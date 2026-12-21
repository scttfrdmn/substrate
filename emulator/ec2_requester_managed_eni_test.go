package emulator_test

import (
	"encoding/json"
	"encoding/xml"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/scttfrdmn/substrate/emulator"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Requester-managed network interfaces (#1739): the interfaces a NAT gateway and an interface VPC
// endpoint hold, which a caller can see and tag but not detach, delete or modify.

// rmInterface is a requester-managed interface as DescribeNetworkInterfaces reports it.
type rmInterface struct {
	ID              string   `xml:"networkInterfaceId"`
	SubnetID        string   `xml:"subnetId"`
	VpcID           string   `xml:"vpcId"`
	AZ              string   `xml:"availabilityZone"`
	Description     string   `xml:"description"`
	Type            string   `xml:"interfaceType"`
	RequesterID     string   `xml:"requesterId"`
	Managed         bool     `xml:"requesterManaged"`
	Status          string   `xml:"status"`
	PrivateIP       string   `xml:"privateIpAddress"`
	SourceDestCheck bool     `xml:"sourceDestCheck"`
	Groups          []string `xml:"groupSet>item>groupId"`
	Attachment      struct {
		ID          string `xml:"attachmentId"`
		Owner       string `xml:"instanceOwnerId"`
		DeviceIndex int    `xml:"deviceIndex"`
		Status      string `xml:"status"`
	} `xml:"attachment"`
	Tags []describedTag `xml:"tagSet>item"`
}

// rmDescribe returns the interfaces DescribeNetworkInterfaces reports for params.
func rmDescribe(t *testing.T, call func(map[string]string) []byte, params map[string]string) []rmInterface {
	t.Helper()
	var doc struct {
		Items []rmInterface `xml:"networkInterfaceSet>item"`
	}
	require.NoError(t, xml.Unmarshal(call(vpceParams("DescribeNetworkInterfaces", params)), &doc))
	return doc.Items
}

// rmVPCOf returns the VPC a subnet is in.
func rmVPCOf(t *testing.T, call func(map[string]string) []byte, subnetID string) string {
	t.Helper()
	var doc struct {
		VPC string `xml:"subnetSet>item>vpcId"`
	}
	require.NoError(t, xml.Unmarshal(call(map[string]string{"Action": "DescribeSubnets", "SubnetId.1": subnetID}), &doc))
	return doc.VPC
}

// rmNatInterfaceID reads a NAT gateway's networkInterfaceId through DescribeNatGateways.
func rmNatInterfaceID(t *testing.T, call func(map[string]string) []byte, natID string) string {
	t.Helper()
	var doc struct {
		IDs []string `xml:"natGatewaySet>item>natGatewayAddressSet>item>networkInterfaceId"`
	}
	require.NoError(t, xml.Unmarshal(call(map[string]string{"Action": "DescribeNatGateways", "NatGatewayId.1": natID}), &doc))
	require.Len(t, doc.IDs, 1)
	return doc.IDs[0]
}

func TestEC2RequesterManaged_ANatGatewayHoldsAnInterface(t *testing.T) {
	t.Parallel()
	ts := newEC2TestServerFrozenClock(t)
	call := ec2CallHTTP(t, func(p map[string]string) *http.Response { return ec2Request(t, ts, p) })
	f := newNatFixture(t, ts)
	before := ipaAvailable(t, ts, f.subnetID)
	natID, created := natCreate(t, ts, f, nil)
	var out struct {
		ENI       string `xml:"natGateway>natGatewayAddressSet>item>networkInterfaceId"`
		PrivateIP string `xml:"natGateway>natGatewayAddressSet>item>privateIp"`
	}
	natDecode(t, created, &out)
	require.True(t, strings.HasPrefix(out.ENI, "eni-"), string(created))
	assert.Equal(t, out.ENI, rmNatInterfaceID(t, call, natID))
	assert.Equal(t, before-1, ipaAvailable(t, ts, f.subnetID), "the gateway's one address")

	got := rmDescribe(t, call, map[string]string{"NetworkInterfaceId.1": out.ENI})
	require.Len(t, got, 1)
	eni := got[0]
	assert.Equal(t, "Interface for NAT Gateway "+natID, eni.Description)
	assert.Equal(t, "nat_gateway", eni.Type)
	assert.Equal(t, "213236389121", eni.RequesterID)
	assert.True(t, eni.Managed)
	assert.Equal(t, "in-use", eni.Status)
	assert.Equal(t, out.PrivateIP, eni.PrivateIP)
	assert.False(t, eni.SourceDestCheck, "a NAT gateway forwards traffic")
	assert.Empty(t, eni.Groups)
	assert.True(t, strings.HasPrefix(eni.Attachment.ID, "ela-attach-"), eni.Attachment.ID)
	assert.Equal(t, "amazon-aws", eni.Attachment.Owner)
	assert.Equal(t, 1, eni.Attachment.DeviceIndex)

	// Tags are allowed; the other writes are not.
	call(map[string]string{"Action": "CreateTags", "ResourceId.1": out.ENI, "Tag.1.Key": "k", "Tag.1.Value": "v"})
	got = rmDescribe(t, call, map[string]string{"NetworkInterfaceId.1": out.ENI})
	require.Len(t, got, 1)
	assert.Equal(t, []describedTag{{Key: "k", Value: "v"}}, got[0].Tags)
	rmRequireRefusals(t, ts, eni, ec2CreateSG(t, ts, "nat-other", "other", rmVPCOf(t, call, f.subnetID)))

	// The delete removes the interface and releases the address.
	call(map[string]string{"Action": "DeleteNatGateway", "NatGatewayId": natID})
	code, _ := vpceRefusal(t, ts, map[string]string{"Action": "DescribeNetworkInterfaces", "NetworkInterfaceId.1": out.ENI})
	assert.Equal(t, "InvalidNetworkInterfaceID.NotFound", code)
	assert.Equal(t, before, ipaAvailable(t, ts, f.subnetID))
}

// rmRequireRefusals asserts every write the EC2 User Guide refuses on a requester-managed
// interface is refused on eni, and that nothing was written; groupID is a group in eni's VPC.
func rmRequireRefusals(t *testing.T, ts *httptest.Server, eni rmInterface, groupID string) {
	t.Helper()
	call := ec2CallHTTP(t, func(p map[string]string) *http.Response { return ec2Request(t, ts, p) })
	for _, tc := range []struct {
		name   string
		params map[string]string
		code   string
		msg    string
	}{
		{"detach", map[string]string{"Action": "DetachNetworkInterface", "AttachmentId": eni.Attachment.ID},
			"OperationNotPermitted", "You are not allowed to manage 'ela-attach' attachments."},
		{"detach, forced", map[string]string{"Action": "DetachNetworkInterface", "AttachmentId": eni.Attachment.ID, "Force": "true"},
			"OperationNotPermitted", ""},
		{"delete", map[string]string{"Action": "DeleteNetworkInterface", "NetworkInterfaceId": eni.ID},
			"InvalidParameterValue", "Network interface '" + eni.ID + "' is currently in use."},
		{"modify the groups", map[string]string{"Action": "ModifyNetworkInterfaceAttribute", "NetworkInterfaceId": eni.ID, "SecurityGroupId.1": groupID},
			"OperationNotPermitted", "The security group can not be modified for this type of interface"},
		{"modify the description", map[string]string{"Action": "ModifyNetworkInterfaceAttribute", "NetworkInterfaceId": eni.ID, "Description.Value": "x"},
			"OperationNotPermitted", "The attributes of a requester-managed network interface cannot be modified."},
		{"modify the source/destination check", map[string]string{"Action": "ModifyNetworkInterfaceAttribute", "NetworkInterfaceId": eni.ID, "SourceDestCheck.Value": "true"},
			"OperationNotPermitted", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			code, msg := vpceRefusal(t, ts, tc.params)
			assert.Equal(t, tc.code, code, msg)
			if tc.msg != "" {
				assert.Equal(t, tc.msg, msg)
			}
		})
	}
	after := rmDescribe(t, call, map[string]string{"NetworkInterfaceId.1": eni.ID})
	require.Len(t, after, 1)
	assert.Equal(t, eni.Groups, after[0].Groups, "nothing was written")
	assert.Equal(t, eni.Description, after[0].Description)
	assert.Equal(t, eni.SourceDestCheck, after[0].SourceDestCheck)
	assert.Equal(t, "in-use", after[0].Status)
}

func TestEC2RequesterManaged_AnEndpointsInterfaceRefusesWrites(t *testing.T) {
	t.Parallel()
	f := newVpceFixture(t)
	ep, _ := vpceCreate(t, f, map[string]string{
		"VpcEndpointType": "Interface", "ServiceName": "com.amazonaws.us-east-1.ssm", "SubnetId.1": f.subnetA,
	})
	require.Len(t, ep.Interfaces, 1)
	got := rmDescribe(t, f.call, map[string]string{"NetworkInterfaceId.1": ep.Interfaces[0]})
	require.Len(t, got, 1)
	rmRequireRefusals(t, f.ts, got[0], ec2CreateSG(t, f.ts, "other", "other", f.vpc))
}

func TestEC2RequesterManaged_ANatGatewayRecordedWithoutAnInterfaceReportsOne(t *testing.T) {
	t.Parallel()
	state := emulator.NewMemoryStateManager()
	ts := newEC2TestServerWithState(t, state)
	call := ec2CallHTTP(t, func(p map[string]string) *http.Response { return ec2Request(t, ts, p) })
	vpc := ec2CreateVPC(t, ts, "10.101.0.0/16")
	subnet := ec2CreateSubnetIn(t, ts, vpc, "10.101.1.0/24")
	var zone struct {
		AZ string `xml:"subnetSet>item>availabilityZone"`
	}
	require.NoError(t, xml.Unmarshal(call(map[string]string{"Action": "DescribeSubnets", "SubnetId.1": subnet}), &zone))
	gw := emulator.EC2NATGateway{
		NatGatewayID: "nat-00000000000000077", SubnetID: subnet, VPCID: vpc, PrivateIP: "10.101.1.9",
		State: "available", ConnectivityType: "private", AccountID: "123456789012", Region: "us-east-1",
		CreateTime: "2026-01-02T03:04:05Z",
	}
	raw, err := json.Marshal(gw)
	require.NoError(t, err)
	require.NoError(t, state.Put(t.Context(), "ec2", "nat:123456789012/us-east-1/"+gw.NatGatewayID, raw))
	deleted := gw
	deleted.NatGatewayID = "nat-00000000000000078"
	deleted.State = "deleted"
	raw, err = json.Marshal(deleted)
	require.NoError(t, err)
	require.NoError(t, state.Put(t.Context(), "ec2", "nat:123456789012/us-east-1/"+deleted.NatGatewayID, raw))

	eniID := rmNatInterfaceID(t, call, gw.NatGatewayID)
	assert.Equal(t, "eni-00000000000000077", eniID, "derived from the gateway's ID")
	got := rmDescribe(t, call, ec2OneFilter("DescribeNetworkInterfaces", "subnet-id", subnet))
	require.Len(t, got, 1, "a deleted gateway reports none")
	eni := got[0]
	assert.Equal(t, eniID, eni.ID)
	assert.Equal(t, "nat_gateway", eni.Type)
	assert.Equal(t, "10.101.1.9", eni.PrivateIP)
	assert.Equal(t, zone.AZ, eni.AZ)
	assert.Equal(t, vpc, eni.VpcID)
	assert.Equal(t, "ela-attach-00000000000000077", eni.Attachment.ID)
	assert.Len(t, rmDescribe(t, call, map[string]string{"NetworkInterfaceId.1": eniID}), 1)

	code, _ := vpceRefusal(t, ts, map[string]string{"Action": "DeleteNetworkInterface", "NetworkInterfaceId": eniID})
	assert.Equal(t, "InvalidParameterValue", code, "the synthesized interface is requester-managed too")
	code, _ = vpceRefusal(t, ts, map[string]string{"Action": "DetachNetworkInterface", "AttachmentId": eni.Attachment.ID})
	assert.Equal(t, "OperationNotPermitted", code)
	code, _ = vpceRefusal(t, ts, map[string]string{"Action": "ModifyNetworkInterfaceAttribute", "NetworkInterfaceId": eniID, "Description.Value": "x"})
	assert.Equal(t, "OperationNotPermitted", code)
}

func TestEC2RequesterManaged_ANatGatewaysInternalErrorNamesItsInterface(t *testing.T) {
	t.Parallel()
	ts := newEC2TestServerFrozenClock(t)
	call := ec2CallHTTP(t, func(p map[string]string) *http.Response { return ec2Request(t, ts, p) })
	f := newNatFixture(t, ts)
	natSeedOK(t, ts.URL, `{"natGatewayId":"*","pendingObservations":0,"finalState":"failed","failureCode":"InternalError"}`)
	natID, _ := natCreate(t, ts, f, nil)
	eniID := rmNatInterfaceID(t, call, natID)
	observed := natDescribe(t, ts, map[string]string{"NatGatewayId.1": natID})
	require.Len(t, observed, 1)
	assert.Equal(t, "Network interface "+eniID+", created and used internally by this NAT gateway is in an invalid state. Please try again.",
		observed[0].FailureMessage)
}
