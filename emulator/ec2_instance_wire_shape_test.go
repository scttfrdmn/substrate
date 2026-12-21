package emulator_test

import (
	"encoding/xml"
	"net"
	"net/http/httptest"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/scttfrdmn/substrate/emulator"
)

// ec2InstanceSharedAbsent is the elements the interface types render for DescribeNetworkInterfaces'
// NetworkInterface and leave out of an instance's networkInterfaceSet, whose
// InstanceNetworkInterface and InstanceNetworkInterfaceAttachment have no such members.
var ec2InstanceSharedAbsent = map[string][]string{
	"InstanceNetworkInterface":           {"availabilityZone", "requesterId", "requesterManaged", "tagSet"},
	"InstanceNetworkInterfaceAttachment": {"instanceId", "instanceOwnerId"},
}

// TestEC2InstanceItem_ElementNamesAreModelMembers checks every element the instance item can
// render against the vendored EC2 model's Instance shape and the shapes it nests (#1776), whether
// or not a fixture populates it. Instance serializes PublicIpAddress as ipAddress, so an item that
// renders publicIpAddress fails here rather than reaching every SDK as an instance with no public
// address.
func TestEC2InstanceItem_ElementNamesAreModelMembers(t *testing.T) {
	t.Parallel()
	m := loadWireOutputModel(t, "ec2")
	assertGoTypeConformsToShape(t, m, "Instance", emulator.EC2InstanceItemTypeForTest(), ec2InstanceSharedAbsent)
	assertGoTypeConformsToShape(t, m, "Reservation", emulator.EC2ReservationItemTypeForTest(), ec2InstanceSharedAbsent)
}

// TestWireOutputConformance_CatchesAMisnamedElement is the check's own fail-before: a type that
// renders the public address as publicIpAddress, and a response that carries it, are each refused.
func TestWireOutputConformance_CatchesAMisnamedElement(t *testing.T) {
	t.Parallel()
	m := loadWireOutputModel(t, "ec2")
	type misnamedAddress struct {
		PublicIPAddress string `xml:"publicIpAddress,omitempty"`
	}
	type misnamedEntry struct {
		Groups []struct {
			GroupID string `xml:"groupId"`
		} `xml:"groupSet>member"`
	}
	type structureAsList struct {
		State []string `xml:"instanceState"`
	}
	type scalarAsStructure struct {
		InstanceID struct{ X string } `xml:"instanceId"`
	}
	for name, typ := range map[string]reflect.Type{
		"a publicIpAddress element":    reflect.TypeFor[misnamedAddress](),
		"a <member> list entry":        reflect.TypeFor[misnamedEntry](),
		"a structure rendered as list": reflect.TypeFor[structureAsList](),
		"a scalar rendered as struct":  reflect.TypeFor[scalarAsStructure](),
	} {
		probe := &wireProbe{}
		assertGoTypeConformsToShape(probe, m, "Instance", typ, nil)
		assert.True(t, probe.failed, "%s is refused", name)
	}

	probe := &wireProbe{}
	assertXMLConformsToOutput(probe, m, "DescribeInstances", []byte(
		`<DescribeInstancesResponse><requestId>r</requestId><reservationSet><item><instancesSet><item>`+
			`<publicIpAddress>203.0.113.7</publicIpAddress></item></instancesSet></item></reservationSet>`+
			`</DescribeInstancesResponse>`))
	assert.True(t, probe.failed, "a rendered publicIpAddress is an element no SDK reads")

	for _, element := range []string{
		"<ebsOptimized>yes</ebsOptimized>", "<amiLaunchIndex>first</amiLaunchIndex>",
		"<launchTime>yesterday</launchTime>", "<placement>a</placement>", "<instanceId><a/></instanceId>",
		"<groupSet><member/></groupSet>",
	} {
		probe = &wireProbe{}
		assertXMLConformsToOutput(probe, m, "DescribeInstances", []byte(
			`<DescribeInstancesResponse><reservationSet><item><instancesSet><item>`+element+
				`</item></instancesSet></item></reservationSet></DescribeInstancesResponse>`))
		assert.True(t, probe.failed, "%s is refused", element)
	}
	probe = &wireProbe{}
	assertXMLConformsToOutput(probe, m, "DescribeInstances", []byte(
		`<DescribeInstancesResponse><reservationSet><item><instancesSet><item>`+
			`<ebsOptimized>true</ebsOptimized><amiLaunchIndex>0</amiLaunchIndex>`+
			`<launchTime>2026-01-02T03:04:05.000Z</launchTime><placement><tenancy>default</tenancy></placement>`+
			`</item></instancesSet></item></reservationSet></DescribeInstancesResponse>`))
	assert.False(t, probe.failed, "the same members, well formed, pass")
}

// ec2WireShapeFixture launches the instances the dynamic check renders: one On-Demand instance
// in the default VPC carrying every member a launch can set, and one Spot instance beside it. It
// returns the RunInstances bodies and the On-Demand instance's ID.
func ec2WireShapeFixture(t *testing.T, ts *httptest.Server) (runBodies [][]byte, instanceID string) {
	t.Helper()
	ec2FleetXML(t, ts, map[string]string{"Action": "CreateKeyPair", "KeyName": "wire-key"}, nil)
	ec2FleetXML(t, ts, map[string]string{"Action": "CreatePlacementGroup", "GroupName": "wire-pg", "Strategy": "cluster"}, nil)
	onDemand := ec2RawXML(t, ts, map[string]string{
		"Action": "RunInstances", "ImageId": ec2TestImage, "InstanceType": "m5.large",
		"MinCount": "1", "MaxCount": "1",
		"KeyName":                    "wire-key",
		"Placement.GroupName":        "wire-pg",
		"IamInstanceProfile.Arn":     "arn:aws:iam::123456789012:instance-profile/wire",
		"ClientToken":                "wire-token",
		"EbsOptimized":               "true",
		"MetadataOptions.HttpTokens": "required",

		"MetadataOptions.HttpPutResponseHopLimit":           "2",
		"NetworkInterface.1.DeviceIndex":                    "0",
		"NetworkInterface.1.AssociatePublicIpAddress":       "true",
		"NetworkInterface.1.Description":                    "primary",
		"NetworkInterface.1.SecondaryPrivateIpAddressCount": "1",
		"BlockDeviceMapping.1.DeviceName":                   "/dev/sdf",
		"BlockDeviceMapping.1.Ebs.VolumeSize":               "20",
		"TagSpecification.1.ResourceType":                   "instance",
		"TagSpecification.1.Tag.1.Key":                      "Name",
		"TagSpecification.1.Tag.1.Value":                    "wire",
	})
	spot := ec2RawXML(t, ts, map[string]string{
		"Action": "RunInstances", "ImageId": ec2TestImage, "InstanceType": "m5.large",
		"MinCount": "1", "MaxCount": "1",
		"InstanceMarketOptions.MarketType": "spot",
	})
	var run struct {
		ID string `xml:"instancesSet>item>instanceId"`
	}
	require.NoError(t, xml.Unmarshal([]byte(onDemand), &run))
	return [][]byte{[]byte(onDemand), []byte(spot)}, run.ID
}

// TestEC2Instance_RenderedItemDecodesThroughTheWireModel renders populated instances through
// RunInstances and DescribeInstances and walks each body against the vendored model's output
// shapes (#1776, #1786), so a member rendered under a name no SDK reads, or as a value no SDK can
// decode, fails here. It also asserts every Instance member the item can render was rendered by
// one of the fixtures, so the fixture cannot fall behind the item.
func TestEC2Instance_RenderedItemDecodesThroughTheWireModel(t *testing.T) {
	t.Parallel()
	m := loadWireOutputModel(t, "ec2")
	ts := newEC2TestServer(t)
	runBodies, _ := ec2WireShapeFixture(t, ts)

	seen := map[string]bool{}
	for _, body := range runBodies {
		for k := range assertXMLConformsToOutput(t, m, "RunInstances", body) {
			seen[k] = true
		}
	}
	for k := range assertXMLConformsToOutput(t, m, "DescribeInstances", []byte(ec2RawXML(t, ts, map[string]string{"Action": "DescribeInstances"}))) {
		seen[k] = true
	}

	// stateReason and reason are recorded only by a transition another service makes; the
	// static check covers their names.
	unpopulated := map[string]bool{"StateReason": true, "StateTransitionReason": true}
	for _, member := range goTypeInstanceMembers(t, m) {
		if unpopulated[member] {
			continue
		}
		assert.True(t, seen["Instance."+member], "no fixture rendered Instance.%s", member)
	}
	for _, member := range []string{
		"InstanceNetworkInterface.PrivateIpAddresses", "InstanceNetworkInterface.Attachment",
		"InstanceNetworkInterface.Description", "InstanceBlockDeviceMapping.Ebs",
		"EbsInstanceBlockDevice.VolumeId", "Placement.GroupName", "IamInstanceProfile.Arn",
		"InstanceMetadataOptionsResponse.HttpTokens", "Tag.Key",
	} {
		assert.True(t, seen[member], "no fixture rendered %s", member)
	}
}

// goTypeInstanceMembers returns the Instance members the instance item's fields render as.
func goTypeInstanceMembers(t *testing.T, m *wireOutputModel) []string {
	t.Helper()
	typ := emulator.EC2InstanceItemTypeForTest()
	var out []string
	for i := range typ.NumField() {
		name, ok := xmlTagName(typ.Field(i))
		if !ok {
			continue
		}
		member, _, found := m.member("Instance", strings.Split(name, ">")[0])
		require.True(t, found, "%s renders <%s>, which is not an Instance member", typ.Field(i).Name, name)
		out = append(out, member)
	}
	sort.Strings(out)
	return out
}

// ec2InstanceWireView is the members of an instance the tests below read, decoded by their
// model element names.
type ec2InstanceWireView struct {
	InstanceID     string `xml:"instanceId"`
	PublicIP       string `xml:"ipAddress"`
	PublicDNSName  string `xml:"dnsName"`
	RootDeviceName string `xml:"rootDeviceName"`
	RootDeviceType string `xml:"rootDeviceType"`
	Mappings       []struct {
		DeviceName string `xml:"deviceName"`
		VolumeID   string `xml:"ebs>volumeId"`
	} `xml:"blockDeviceMapping>item"`
}

// ec2DescribeInstanceViews returns the instances a DescribeInstances with params reports.
func ec2DescribeInstanceViews(t *testing.T, ts *httptest.Server, params map[string]string) []ec2InstanceWireView {
	t.Helper()
	all := map[string]string{"Action": "DescribeInstances"}
	for k, v := range params {
		all[k] = v
	}
	var out struct {
		Instances []ec2InstanceWireView `xml:"reservationSet>item>instancesSet>item"`
	}
	ec2FleetXML(t, ts, all, &out)
	return out.Instances
}

// TestEC2Instance_PublicIPAddressRendersAsIPAddress is #1776's repro: a launch into the default
// VPC is given a public address, and both responses report it as ipAddress, which an SDK decodes
// as PublicIpAddress. The ip-address filter selects on the same value.
func TestEC2Instance_PublicIPAddressRendersAsIPAddress(t *testing.T) {
	t.Parallel()
	ts := newEC2TestServer(t)
	body := ec2RawXML(t, ts, map[string]string{
		"Action": "RunInstances", "ImageId": ec2TestImage, "MinCount": "1", "MaxCount": "1",
	})
	assert.NotContains(t, body, "publicIpAddress")
	var run struct {
		Instances []ec2InstanceWireView `xml:"instancesSet>item"`
	}
	require.NoError(t, xml.Unmarshal([]byte(body), &run))
	require.Len(t, run.Instances, 1)
	launched := run.Instances[0]
	require.NotNil(t, net.ParseIP(launched.PublicIP).To4(), "ipAddress = %q", launched.PublicIP)
	assert.NotEmpty(t, launched.PublicDNSName)

	described := ec2DescribeInstanceViews(t, ts, nil)
	require.Len(t, described, 1)
	assert.Equal(t, launched.PublicIP, described[0].PublicIP, "DescribeInstances reports the launch's address")

	// A private-only instance beside it, in a subnet that maps no public address.
	var vpc struct {
		ID string `xml:"vpc>vpcId"`
	}
	ec2FleetXML(t, ts, map[string]string{"Action": "CreateVpc", "CidrBlock": "10.9.0.0/16"}, &vpc)
	var subnet struct {
		ID string `xml:"subnet>subnetId"`
	}
	ec2FleetXML(t, ts, map[string]string{"Action": "CreateSubnet", "VpcId": vpc.ID, "CidrBlock": "10.9.1.0/24"}, &subnet)
	private := runInstance(t, ts, map[string]string{"ImageId": ec2TestImage, "SubnetId": subnet.ID})

	for _, tc := range []struct {
		name   string
		values []string
		want   []string
	}{
		{"the launch's address", []string{launched.PublicIP}, []string{launched.InstanceID}},
		{"another address", []string{"203.0.113.250"}, nil},
		{"either", []string{"203.0.113.250", launched.PublicIP}, []string{launched.InstanceID}},
	} {
		params := map[string]string{"Filter.1.Name": "ip-address"}
		for i, v := range tc.values {
			params["Filter.1.Value."+strconv.Itoa(i+1)] = v
		}
		var got []string
		for _, inst := range ec2DescribeInstanceViews(t, ts, params) {
			got = append(got, inst.InstanceID)
			assert.NotEqual(t, private, inst.InstanceID, "%s: an instance with no public address matches no value", tc.name)
		}
		assert.Equal(t, tc.want, got, tc.name)
	}
}

// TestEC2Instance_ReportsTheAMIsRootDevice is #1786's first criterion: an instance reports the
// rootDeviceName its AMI names and rootDeviceType ebs, its root volume sits at that device, and
// the root-device filters and DescribeInstanceAttribute read the same value.
func TestEC2Instance_ReportsTheAMIsRootDevice(t *testing.T) {
	t.Parallel()
	ts := newEC2TestServer(t)
	amazonLinux := runInstance(t, ts, map[string]string{"ImageId": ec2TestImage})
	windows := runInstance(t, ts, map[string]string{"ImageId": ec2TestImageWindows, "InstanceType": "m5.large"})

	byID := map[string]ec2InstanceWireView{}
	for _, inst := range ec2DescribeInstanceViews(t, ts, nil) {
		byID[inst.InstanceID] = inst
	}
	for id, want := range map[string]string{amazonLinux: "/dev/xvda", windows: "/dev/sda1"} {
		inst := byID[id]
		assert.Equal(t, want, inst.RootDeviceName, id)
		assert.Equal(t, "ebs", inst.RootDeviceType, id)
		require.Len(t, inst.Mappings, 1, id)
		assert.Equal(t, want, inst.Mappings[0].DeviceName, "the root volume sits at the AMI's root device")
		assert.NotEmpty(t, inst.Mappings[0].VolumeID)
	}

	for _, tc := range []struct {
		filter, value string
		want          []string
	}{
		{"root-device-name", "/dev/xvda", []string{amazonLinux}},
		{"root-device-name", "/dev/sda1", []string{windows}},
		{"root-device-type", "ebs", []string{amazonLinux, windows}},
		{"root-device-type", "instance-store", nil},
	} {
		var got []string
		for _, inst := range ec2DescribeInstanceViews(t, ts, map[string]string{"Filter.1.Name": tc.filter, "Filter.1.Value.1": tc.value}) {
			got = append(got, inst.InstanceID)
		}
		assert.ElementsMatch(t, tc.want, got, "%s=%s", tc.filter, tc.value)
	}

	var attr struct {
		Value string `xml:"rootDeviceName>value"`
	}
	ec2FleetXML(t, ts, map[string]string{
		"Action": "DescribeInstanceAttribute", "InstanceId": amazonLinux, "Attribute": "rootDeviceName",
	}, &attr)
	assert.Equal(t, "/dev/xvda", attr.Value)
}

// TestEC2Instance_ARecordWithNoRootDeviceRendersNeither pins the rendering of an instance record
// written before #1786: it carries no root device name, so neither member is rendered, the
// root-device filters match it with no value, and DescribeInstanceAttribute answers an empty
// rootDeviceName, as it does an unset userData.
func TestEC2Instance_ARecordWithNoRootDeviceRendersNeither(t *testing.T) {
	t.Parallel()
	state := emulator.NewMemoryStateManager()
	ts := newEC2TestServerWithState(t, state)
	id := runInstance(t, ts, map[string]string{"ImageId": ec2TestImage})
	key := "instance:123456789012/us-east-1/" + id
	raw, err := state.Get(t.Context(), "ec2", key)
	require.NoError(t, err)
	require.Contains(t, string(raw), `"root_device_name":"/dev/xvda"`)
	require.NoError(t, state.Put(t.Context(), "ec2", key,
		[]byte(strings.Replace(string(raw), `"root_device_name":"/dev/xvda",`, "", 1))))

	body := ec2RawXML(t, ts, map[string]string{"Action": "DescribeInstances"})
	assert.NotContains(t, body, "rootDeviceName")
	assert.NotContains(t, body, "rootDeviceType")
	assert.Empty(t, ec2DescribeInstanceViews(t, ts, map[string]string{"Filter.1.Name": "root-device-type", "Filter.1.Value.1": "ebs"}))

	attr := ec2RawXML(t, ts, map[string]string{
		"Action": "DescribeInstanceAttribute", "InstanceId": id, "Attribute": "rootDeviceName",
	})
	assert.Contains(t, attr, "<rootDeviceName></rootDeviceName>")
}
