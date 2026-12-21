package emulator_test

import (
	"context"
	"encoding/json"
	"encoding/xml"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/scttfrdmn/substrate/emulator"
)

// cfn_resources_ec2_network_test.go covers #1735: CloudFormation's network ACL, network ACL entry,
// subnet ACL association, DHCP option set, VPC DHCP association and flow log types deploy, update
// and delete through EC2's own operations, observed through EC2's Describe calls.

// cfnNetDecl is the part of the network-controls template a test varies.
type cfnNetDecl struct {
	inboundRule   int
	inboundProto  int
	inboundAction string
	inboundPort   int
	assocACL      string // the logical ID the subnet is associated with: Acl or Acl2
	domainName    string
	trafficType   string
	aclTags       map[string]string
	dhcpTags      map[string]string
	flowTags      map[string]string
	extra         map[string]interface{}
}

// cfnNetBase is the declaration every test starts from.
func cfnNetBase() cfnNetDecl {
	return cfnNetDecl{
		inboundRule: 100, inboundProto: 6, inboundAction: "allow", inboundPort: 22, assocACL: "Acl",
		domainName: "corp.example.com", trafficType: "ALL",
		aclTags:  map[string]string{"team": "net", "tier": "private"},
		dhcpTags: map[string]string{"team": "net"},
		flowTags: map[string]string{"team": "net"},
	}
}

func cfnNetTags(tags map[string]string) []interface{} {
	out := []interface{}{}
	for k, v := range tags {
		out = append(out, map[string]interface{}{"Key": k, "Value": v})
	}
	return out
}

func cfnRef(name string) map[string]interface{} { return map[string]interface{}{"Ref": name} }

func cfnGetAtt(name, attr string) map[string]interface{} {
	return map[string]interface{}{"Fn::GetAtt": []interface{}{name, attr}}
}

// cfnNetTemplate renders a template declaring all six types against the VPC and subnet its
// parameters name, with an output for every Ref and Fn::GetAtt they publish.
func cfnNetTemplate(t *testing.T, d cfnNetDecl) string {
	t.Helper()
	res := map[string]interface{}{
		"Acl": map[string]interface{}{"Type": "AWS::EC2::NetworkAcl", "Properties": map[string]interface{}{
			"VpcId": cfnRef("VpcId"), "Tags": cfnNetTags(d.aclTags)}},
		"Acl2": map[string]interface{}{"Type": "AWS::EC2::NetworkAcl", "Properties": map[string]interface{}{
			"VpcId": cfnRef("VpcId")}},
		"Inbound": map[string]interface{}{"Type": "AWS::EC2::NetworkAclEntry", "Properties": map[string]interface{}{
			"NetworkAclId": cfnRef("Acl"), "RuleNumber": d.inboundRule, "Protocol": d.inboundProto, "RuleAction": d.inboundAction,
			"CidrBlock": "10.0.0.0/8", "PortRange": map[string]interface{}{"From": d.inboundPort, "To": d.inboundPort}}},
		"Outbound": map[string]interface{}{"Type": "AWS::EC2::NetworkAclEntry", "Properties": map[string]interface{}{
			"NetworkAclId": cfnRef("Acl"), "RuleNumber": 100, "Protocol": -1, "Egress": true, "RuleAction": "allow",
			"CidrBlock": "0.0.0.0/0"}},
		"Assoc": map[string]interface{}{"Type": "AWS::EC2::SubnetNetworkAclAssociation", "Properties": map[string]interface{}{
			"SubnetId": cfnRef("SubnetId"), "NetworkAclId": cfnRef(d.assocACL)}},
		"Dhcp": map[string]interface{}{"Type": "AWS::EC2::DHCPOptions", "Properties": map[string]interface{}{
			"DomainName": d.domainName, "DomainNameServers": []interface{}{"AmazonProvidedDNS"},
			"NtpServers": []interface{}{"169.254.169.123"}, "Ipv6AddressPreferredLeaseTime": 2147483647,
			"Tags": cfnNetTags(d.dhcpTags)}},
		"DhcpAssoc": map[string]interface{}{"Type": "AWS::EC2::VPCDHCPOptionsAssociation", "Properties": map[string]interface{}{
			"VpcId": cfnRef("VpcId"), "DhcpOptionsId": cfnRef("Dhcp")}},
		"Logs": map[string]interface{}{"Type": "AWS::Logs::LogGroup", "Properties": map[string]interface{}{
			"LogGroupName": "vpc-flow-logs"}},
		"FlowRole": map[string]interface{}{"Type": "AWS::IAM::Role", "Properties": map[string]interface{}{
			"AssumeRolePolicyDocument": map[string]interface{}{"Version": "2012-10-17", "Statement": []interface{}{
				map[string]interface{}{"Effect": "Allow", "Action": "sts:AssumeRole",
					"Principal": map[string]interface{}{"Service": "vpc-flow-logs.amazonaws.com"}}}}}},
		"Flow": map[string]interface{}{"Type": "AWS::EC2::FlowLog", "Properties": map[string]interface{}{
			"ResourceId": cfnRef("VpcId"), "ResourceType": "VPC", "TrafficType": d.trafficType,
			"LogGroupName": cfnRef("Logs"), "DeliverLogsPermissionArn": cfnGetAtt("FlowRole", "Arn"),
			"MaxAggregationInterval": 60, "Tags": cfnNetTags(d.flowTags)}},
	}
	for k, v := range d.extra {
		res[k] = v
	}
	outputs := map[string]interface{}{}
	for name, value := range map[string]interface{}{
		"AclRef": cfnRef("Acl"), "AclId": cfnGetAtt("Acl", "Id"), "Acl2Ref": cfnRef("Acl2"),
		"InboundRef": cfnRef("Inbound"), "InboundId": cfnGetAtt("Inbound", "Id"),
		"AssocRef": cfnRef("Assoc"), "AssocId": cfnGetAtt("Assoc", "AssociationId"),
		"DhcpRef": cfnRef("Dhcp"), "DhcpId": cfnGetAtt("Dhcp", "DhcpOptionsId"),
		"DhcpAssocRef": cfnRef("DhcpAssoc"),
		"FlowRef":      cfnRef("Flow"), "FlowId": cfnGetAtt("Flow", "Id"),
	} {
		outputs[name] = map[string]interface{}{"Value": value}
	}
	body, err := json.Marshal(map[string]interface{}{
		"Parameters": map[string]interface{}{
			"VpcId": map[string]interface{}{"Type": "String"}, "SubnetId": map[string]interface{}{"Type": "String"},
		},
		"Resources": res,
		"Outputs":   outputs,
	})
	require.NoError(t, err)
	return string(body)
}

// cfnNetEC2 sends an EC2 query to the test server and returns its body, requiring a 200.
func cfnNetEC2(t *testing.T, ts *emulator.TestServer, params map[string]string) string {
	t.Helper()
	params["Version"] = "2016-11-15"
	code, body := singleAccountQuery(t, ts, "ec2", "", params)
	require.Equal(t, http.StatusOK, code, "%s: %s", params["Action"], body)
	return body
}

// cfnNetVPC creates a VPC and a subnet outside any stack, so what a stack's delete leaves them
// associated with is observable after it.
func cfnNetVPC(t *testing.T, ts *emulator.TestServer) (vpc, subnet string) {
	t.Helper()
	body := cfnNetEC2(t, ts, map[string]string{"Action": "CreateVpc", "CidrBlock": "10.60.0.0/16"})
	var v struct {
		ID string `xml:"vpc>vpcId"`
	}
	require.NoError(t, xml.Unmarshal([]byte(body), &v), body)
	body = cfnNetEC2(t, ts, map[string]string{"Action": "CreateSubnet", "VpcId": v.ID, "CidrBlock": "10.60.1.0/24"})
	var s struct {
		ID string `xml:"subnet>subnetId"`
	}
	require.NoError(t, xml.Unmarshal([]byte(body), &s), body)
	return v.ID, s.ID
}

// cfnNetACL is one DescribeNetworkAcls item.
type cfnNetACL struct {
	ID           string           `xml:"networkAclId"`
	Default      bool             `xml:"default"`
	Entries      []cfnNetACLEntry `xml:"entrySet>item"`
	Associations []struct {
		ID       string `xml:"networkAclAssociationId"`
		SubnetID string `xml:"subnetId"`
	} `xml:"associationSet>item"`
	Tags []struct {
		Key   string `xml:"key"`
		Value string `xml:"value"`
	} `xml:"tagSet>item"`
}

// cfnNetACLEntry is one entrySet item.
type cfnNetACLEntry struct {
	RuleNumber int    `xml:"ruleNumber"`
	Protocol   string `xml:"protocol"`
	RuleAction string `xml:"ruleAction"`
	Egress     bool   `xml:"egress"`
	CIDRBlock  string `xml:"cidrBlock"`
	From       int    `xml:"portRange>from"`
	To         int    `xml:"portRange>to"`
}

// cfnNetEntry returns the ACL's entry with the rule number and direction, failing the test when
// it has none.
func cfnNetEntry(t *testing.T, acl cfnNetACL, rule int, egress bool) cfnNetACLEntry {
	t.Helper()
	for _, e := range acl.Entries {
		if e.RuleNumber == rule && e.Egress == egress {
			return e
		}
	}
	t.Fatalf("ACL %s has no rule %d (egress %t): %+v", acl.ID, rule, egress, acl.Entries)
	return cfnNetACLEntry{}
}

// cfnNetACLs describes the VPC's network ACLs.
func cfnNetACLs(t *testing.T, ts *emulator.TestServer, vpc string) []cfnNetACL {
	t.Helper()
	body := cfnNetEC2(t, ts, map[string]string{"Action": "DescribeNetworkAcls",
		"Filter.1.Name": "vpc-id", "Filter.1.Value.1": vpc})
	var doc struct {
		ACLs []cfnNetACL `xml:"networkAclSet>item"`
	}
	require.NoError(t, xml.Unmarshal([]byte(body), &doc), body)
	return doc.ACLs
}

// cfnNetSubnetACL returns the ACL the subnet is associated with, and the association's ID.
func cfnNetSubnetACL(t *testing.T, ts *emulator.TestServer, vpc, subnet string) (cfnNetACL, string) {
	t.Helper()
	for _, acl := range cfnNetACLs(t, ts, vpc) {
		for _, a := range acl.Associations {
			if a.SubnetID == subnet {
				return acl, a.ID
			}
		}
	}
	t.Fatalf("subnet %s has no network ACL association", subnet)
	return cfnNetACL{}, ""
}

// cfnNetACLByID returns the VPC's ACL with the ID.
func cfnNetACLByID(t *testing.T, ts *emulator.TestServer, vpc, id string) (cfnNetACL, bool) {
	t.Helper()
	for _, acl := range cfnNetACLs(t, ts, vpc) {
		if acl.ID == id {
			return acl, true
		}
	}
	return cfnNetACL{}, false
}

// cfnNetUserTags returns tags without CloudFormation's own aws: stamps.
func cfnNetUserTags(tags []struct {
	Key   string `xml:"key"`
	Value string `xml:"value"`
},
) map[string]string {
	out := map[string]string{}
	for _, tag := range tags {
		if !strings.HasPrefix(tag.Key, "aws:") {
			out[tag.Key] = tag.Value
		}
	}
	return out
}

// cfnNetVPCDHCP returns the VPC's dhcpOptionsId.
func cfnNetVPCDHCP(t *testing.T, ts *emulator.TestServer, vpc string) string {
	t.Helper()
	body := cfnNetEC2(t, ts, map[string]string{"Action": "DescribeVpcs", "VpcId.1": vpc})
	var doc struct {
		DHCP string `xml:"vpcSet>item>dhcpOptionsId"`
	}
	require.NoError(t, xml.Unmarshal([]byte(body), &doc), body)
	return doc.DHCP
}

// cfnNetDHCP is one DescribeDhcpOptions item.
type cfnNetDHCP struct {
	ID      string `xml:"dhcpOptionsId"`
	Configs []struct {
		Key    string   `xml:"key"`
		Values []string `xml:"valueSet>item>value"`
	} `xml:"dhcpConfigurationSet>item"`
	Tags []struct {
		Key   string `xml:"key"`
		Value string `xml:"value"`
	} `xml:"tagSet>item"`
}

// cfnNetDHCPSet describes one DHCP option set, reporting false when DescribeDhcpOptions does not
// know it.
func cfnNetDHCPSet(t *testing.T, ts *emulator.TestServer, id string) (cfnNetDHCP, bool) {
	t.Helper()
	code, body := singleAccountQuery(t, ts, "ec2", "", map[string]string{"Action": "DescribeDhcpOptions",
		"Version": "2016-11-15", "DhcpOptionsId.1": id})
	if code != http.StatusOK {
		require.Contains(t, body, "InvalidDhcpOptionID.NotFound")
		return cfnNetDHCP{}, false
	}
	var doc struct {
		Sets []cfnNetDHCP `xml:"dhcpOptionsSet>item"`
	}
	require.NoError(t, xml.Unmarshal([]byte(body), &doc), body)
	require.Len(t, doc.Sets, 1, body)
	return doc.Sets[0], true
}

// cfnNetFlow is one DescribeFlowLogs item.
type cfnNetFlow struct {
	ID              string `xml:"flowLogId"`
	ResourceID      string `xml:"resourceId"`
	TrafficType     string `xml:"trafficType"`
	LogGroupName    string `xml:"logGroupName"`
	DestinationType string `xml:"logDestinationType"`
	Destination     string `xml:"logDestination"`
	Format          string `xml:"logFormat"`
	Role            string `xml:"deliverLogsPermissionArn"`
	Interval        int    `xml:"maxAggregationInterval"`
	Options         struct {
		FileFormat string `xml:"fileFormat"`
		Hive       bool   `xml:"hiveCompatiblePartitions"`
		PerHour    bool   `xml:"perHourPartition"`
	} `xml:"destinationOptions"`
	Tags []struct {
		Key   string `xml:"key"`
		Value string `xml:"value"`
	} `xml:"tagSet>item"`
}

// cfnNetFlows describes the flow logs on resource.
func cfnNetFlows(t *testing.T, ts *emulator.TestServer, resource string) []cfnNetFlow {
	t.Helper()
	body := cfnNetEC2(t, ts, map[string]string{"Action": "DescribeFlowLogs",
		"Filter.1.Name": "resource-id", "Filter.1.Value.1": resource})
	var doc struct {
		Flows []cfnNetFlow `xml:"flowLogSet>item"`
	}
	require.NoError(t, xml.Unmarshal([]byte(body), &doc), body)
	return doc.Flows
}

// cfnNetStack creates or updates the stack and requires the status.
func cfnNetStack(t *testing.T, ts *emulator.TestServer, action, tmpl, vpc, subnet, want string) {
	t.Helper()
	code, body := cfnStrictCall(t, ts, action, map[string]string{
		"StackName": "net", "TemplateBody": tmpl, "Capabilities.member.1": "CAPABILITY_IAM",
		"Parameters.member.1.ParameterKey": "VpcId", "Parameters.member.1.ParameterValue": vpc,
		"Parameters.member.2.ParameterKey": "SubnetId", "Parameters.member.2.ParameterValue": subnet,
	})
	require.Equal(t, http.StatusOK, code, body)
	status, reason := cfnStackStatusOf(t, ts, "net")
	require.Equal(t, want, status, reason)
}

// TestCFN_NetworkControlsLifecycle deploys, updates in place, updates by replacement, rolls back
// and deletes a stack of all six types against a VPC and subnet outside it, and checks each step
// through EC2's own Describe calls. Once the stack is gone the subnet is back on its VPC's default
// network ACL and the VPC is associated with no DHCP option set.
func TestCFN_NetworkControlsLifecycle(t *testing.T) {
	ts := emulator.StartTestServer(t)
	vpc, subnet := cfnNetVPC(t, ts)
	defaultACL, originalAssoc := cfnNetSubnetACL(t, ts, vpc, subnet)
	require.True(t, defaultACL.Default)

	decl := cfnNetBase()
	cfnNetStack(t, ts, "CreateStack", cfnNetTemplate(t, decl), vpc, subnet, "CREATE_COMPLETE")
	out := func(key string) string { return cfnStackOutput(t, ts, "net", key) }

	aclID := out("AclRef")
	assert.Regexp(t, `^acl-[0-9a-f]+$`, aclID)
	assert.Equal(t, aclID, out("AclId"), "Fn::GetAtt Id is the ACL's ID")
	acl, ok := cfnNetACLByID(t, ts, vpc, aclID)
	require.True(t, ok)
	assert.False(t, acl.Default)
	assert.Equal(t, map[string]string{"team": "net", "tier": "private"}, cfnNetUserTags(acl.Tags))
	in := cfnNetEntry(t, acl, 100, false)
	assert.Equal(t, "6", in.Protocol)
	assert.Equal(t, "allow", in.RuleAction)
	assert.Equal(t, "10.0.0.0/8", in.CIDRBlock)
	assert.Equal(t, []int{22, 22}, []int{in.From, in.To})
	eg := cfnNetEntry(t, acl, 100, true)
	assert.Equal(t, "-1", eg.Protocol)
	assert.Equal(t, "0.0.0.0/0", eg.CIDRBlock)
	assert.Equal(t, aclID+"|100|false", out("InboundRef"))
	assert.Equal(t, out("InboundRef"), out("InboundId"))

	held, assocID := cfnNetSubnetACL(t, ts, vpc, subnet)
	assert.Equal(t, aclID, held.ID, "the subnet is associated with the stack's ACL")
	assert.Equal(t, assocID, out("AssocRef"), "Ref is the live association ID")
	assert.Equal(t, assocID, out("AssocId"))
	assert.NotEqual(t, originalAssoc, assocID, "ReplaceNetworkAclAssociation answers a new association")

	dhcpID := out("DhcpRef")
	assert.Regexp(t, `^dopt-[0-9a-f]+$`, dhcpID)
	assert.Equal(t, dhcpID, out("DhcpId"))
	assert.Equal(t, dhcpID+"|"+vpc, out("DhcpAssocRef"))
	assert.Equal(t, dhcpID, cfnNetVPCDHCP(t, ts, vpc))
	set, ok := cfnNetDHCPSet(t, ts, dhcpID)
	require.True(t, ok)
	configs := map[string][]string{}
	for _, c := range set.Configs {
		configs[c.Key] = c.Values
	}
	assert.Equal(t, map[string][]string{
		"domain-name": {"corp.example.com"}, "domain-name-servers": {"AmazonProvidedDNS"},
		"ntp-servers": {"169.254.169.123"}, "ipv6-address-preferred-lease-time": {"2147483647"},
	}, configs)
	assert.Equal(t, map[string]string{"team": "net"}, cfnNetUserTags(set.Tags))

	flowID := out("FlowRef")
	assert.Regexp(t, `^fl-[0-9a-f]+$`, flowID)
	assert.Equal(t, flowID, out("FlowId"))
	flows := cfnNetFlows(t, ts, vpc)
	require.Len(t, flows, 1)
	assert.Equal(t, flowID, flows[0].ID)
	assert.Equal(t, "ALL", flows[0].TrafficType)
	assert.Equal(t, "vpc-flow-logs", flows[0].LogGroupName)
	assert.Contains(t, flows[0].Role, ":role/")
	assert.Equal(t, 60, flows[0].Interval)
	assert.Equal(t, map[string]string{"team": "net"}, cfnNetUserTags(flows[0].Tags))

	// In place: an entry's action and port, and every taggable type's Tags. Nothing is replaced.
	inPlace := cfnNetBase()
	inPlace.inboundAction, inPlace.inboundPort = "deny", 443
	inPlace.aclTags = map[string]string{"team": "platform", "cost": "shared"}
	inPlace.dhcpTags = map[string]string{"team": "platform"}
	inPlace.flowTags = map[string]string{}
	cfnNetStack(t, ts, "UpdateStack", cfnNetTemplate(t, inPlace), vpc, subnet, "UPDATE_COMPLETE")
	assert.Equal(t, aclID, out("AclRef"))
	assert.Equal(t, dhcpID, out("DhcpRef"))
	assert.Equal(t, flowID, out("FlowRef"))
	acl, _ = cfnNetACLByID(t, ts, vpc, aclID)
	assert.Equal(t, map[string]string{"team": "platform", "cost": "shared"}, cfnNetUserTags(acl.Tags),
		"a changed tag is rewritten and a removed one deleted")
	in = cfnNetEntry(t, acl, 100, false)
	assert.Equal(t, "deny", in.RuleAction)
	assert.Equal(t, []int{443, 443}, []int{in.From, in.To})
	set, _ = cfnNetDHCPSet(t, ts, dhcpID)
	assert.Equal(t, map[string]string{"team": "platform"}, cfnNetUserTags(set.Tags))
	flows = cfnNetFlows(t, ts, vpc)
	require.Len(t, flows, 1)
	assert.Empty(t, cfnNetUserTags(flows[0].Tags))
	hasStamp := false
	for _, tag := range flows[0].Tags {
		hasStamp = hasStamp || tag.Key == "aws:cloudformation:logical-id"
	}
	assert.True(t, hasStamp, "CloudFormation's own tags stay when the template's are removed")

	// A failed update that changed the entry in place rolls it back onto the previous declaration.
	failed := inPlace
	failed.inboundAction = "allow"
	failed.extra = map[string]interface{}{"Bad": map[string]interface{}{"Type": "AWS::S3::Bucket",
		"Properties": map[string]interface{}{"BucketName": "Not_A_Valid_Bucket"}}}
	cfnNetStack(t, ts, "UpdateStack", cfnNetTemplate(t, failed), vpc, subnet, "UPDATE_ROLLBACK_COMPLETE")
	acl, _ = cfnNetACLByID(t, ts, vpc, aclID)
	assert.Equal(t, "deny", cfnNetEntry(t, acl, 100, false).RuleAction, "the rollback restores the rule the stack had")

	// Replacement: a rule number, the association's ACL, the option set's domain name and the flow
	// log's traffic type. Each old resource is deleted once the update succeeds, and deleting the
	// old associations does not undo the new ones.
	replaced := inPlace
	replaced.inboundRule = 110
	replaced.assocACL = "Acl2"
	replaced.domainName = "corp2.example.com"
	replaced.trafficType = "REJECT"
	cfnNetStack(t, ts, "UpdateStack", cfnNetTemplate(t, replaced), vpc, subnet, "UPDATE_COMPLETE")
	acl, _ = cfnNetACLByID(t, ts, vpc, aclID)
	var rules []int
	for _, e := range acl.Entries {
		if !e.Egress && e.RuleNumber < 32767 {
			rules = append(rules, e.RuleNumber)
		}
	}
	assert.Equal(t, []int{110}, rules, "the new rule is added and the old one deleted")
	assert.Equal(t, aclID+"|110|false", out("InboundRef"))

	held, assocID = cfnNetSubnetACL(t, ts, vpc, subnet)
	assert.Equal(t, out("Acl2Ref"), held.ID, "the subnet stays on the replacement's ACL")
	assert.Equal(t, assocID, out("AssocRef"))

	newDHCP := out("DhcpRef")
	assert.NotEqual(t, dhcpID, newDHCP)
	assert.Equal(t, newDHCP, cfnNetVPCDHCP(t, ts, vpc), "the VPC stays on the replacement set")
	_, exists := cfnNetDHCPSet(t, ts, dhcpID)
	assert.False(t, exists, "the replaced option set is deleted")

	flows = cfnNetFlows(t, ts, vpc)
	require.Len(t, flows, 1, "the replaced flow log is deleted")
	assert.Equal(t, "REJECT", flows[0].TrafficType)
	assert.Equal(t, out("FlowRef"), flows[0].ID)

	code, body := cfnStrictCall(t, ts, "DeleteStack", map[string]string{"StackName": "net"})
	require.Equal(t, http.StatusOK, code, body)
	code, body = cfnStrictCall(t, ts, "DescribeStacks", map[string]string{"StackName": "net"})
	require.Equal(t, http.StatusBadRequest, code, "the stack deleted cleanly: %s", body)

	acls := cfnNetACLs(t, ts, vpc)
	require.Len(t, acls, 1, "only the default ACL is left")
	held, _ = cfnNetSubnetACL(t, ts, vpc, subnet)
	assert.Equal(t, defaultACL.ID, held.ID, "the subnet is back on the default ACL")
	assert.Equal(t, "default", cfnNetVPCDHCP(t, ts, vpc), "the VPC is associated with no option set")
	_, exists = cfnNetDHCPSet(t, ts, newDHCP)
	assert.False(t, exists)
	assert.Empty(t, cfnNetFlows(t, ts, vpc))
}

// TestCFN_NetworkControlsInOneStack deploys the VPC and subnet in the same stack and deletes it,
// which needs the reverse dependency order: DeleteVpc refuses a VPC that still holds a custom ACL,
// and DeleteNetworkAcl refuses one a subnet is still associated with.
func TestCFN_NetworkControlsInOneStack(t *testing.T) {
	ts := emulator.StartTestServer(t)
	var tmpl map[string]interface{}
	require.NoError(t, json.Unmarshal([]byte(cfnNetTemplate(t, cfnNetBase())), &tmpl))
	delete(tmpl, "Parameters")
	res := tmpl["Resources"].(map[string]interface{})
	res["VpcId"] = map[string]interface{}{"Type": "AWS::EC2::VPC", "Properties": map[string]interface{}{"CidrBlock": "10.61.0.0/16"}}
	res["SubnetId"] = map[string]interface{}{"Type": "AWS::EC2::Subnet", "Properties": map[string]interface{}{
		"VpcId": cfnRef("VpcId"), "CidrBlock": "10.61.1.0/24"}}
	body, err := json.Marshal(tmpl)
	require.NoError(t, err)

	code, resp := cfnStrictCall(t, ts, "CreateStack", map[string]string{"StackName": "net1", "TemplateBody": string(body),
		"Capabilities.member.1": "CAPABILITY_IAM"})
	require.Equal(t, http.StatusOK, code, resp)
	status, reason := cfnStackStatusOf(t, ts, "net1")
	require.Equal(t, "CREATE_COMPLETE", status, reason)

	code, resp = cfnStrictCall(t, ts, "DeleteStack", map[string]string{"StackName": "net1"})
	require.Equal(t, http.StatusOK, code, resp)
	code, resp = cfnStrictCall(t, ts, "DescribeStacks", map[string]string{"StackName": "net1"})
	assert.Equal(t, http.StatusBadRequest, code, "the stack deleted cleanly: %s", resp)
}

// TestCFN_NetworkControlsDeleteToleratesOutOfBandChanges deletes a stack whose resources were
// removed or moved out of band, which every delete reads as already done.
func TestCFN_NetworkControlsDeleteToleratesOutOfBandChanges(t *testing.T) {
	ts := emulator.StartTestServer(t)
	vpc, subnet := cfnNetVPC(t, ts)
	defaultACL, _ := cfnNetSubnetACL(t, ts, vpc, subnet)
	cfnNetStack(t, ts, "CreateStack", cfnNetTemplate(t, cfnNetBase()), vpc, subnet, "CREATE_COMPLETE")
	acl := cfnStackOutput(t, ts, "net", "AclRef")

	_, assoc := cfnNetSubnetACL(t, ts, vpc, subnet)
	cfnNetEC2(t, ts, map[string]string{"Action": "ReplaceNetworkAclAssociation", "AssociationId": assoc,
		"NetworkAclId": defaultACL.ID})
	cfnNetEC2(t, ts, map[string]string{"Action": "DeleteNetworkAclEntry", "NetworkAclId": acl,
		"RuleNumber": "100", "Egress": "false"})
	cfnNetEC2(t, ts, map[string]string{"Action": "DeleteFlowLogs", "FlowLogId.1": cfnStackOutput(t, ts, "net", "FlowRef")})
	cfnNetEC2(t, ts, map[string]string{"Action": "AssociateDhcpOptions", "VpcId": vpc, "DhcpOptionsId": "default"})

	code, body := cfnStrictCall(t, ts, "DeleteStack", map[string]string{"StackName": "net"})
	require.Equal(t, http.StatusOK, code, body)
	code, body = cfnStrictCall(t, ts, "DescribeStacks", map[string]string{"StackName": "net"})
	assert.Equal(t, http.StatusBadRequest, code, "the stack deleted cleanly: %s", body)
	assert.Len(t, cfnNetACLs(t, ts, vpc), 1)
}

// TestCFN_NetworkControlsRefusals pins the refusals a resource reports: EC2's own for a declaration
// it refuses, and CreateFlowLogs' Unsuccessful item for a duplicate flow log.
func TestCFN_NetworkControlsRefusals(t *testing.T) {
	ts := emulator.StartTestServer(t)
	vpc, subnet := cfnNetVPC(t, ts)
	for _, tc := range []struct {
		name     string
		resource map[string]interface{}
		reason   string
	}{
		{"entry missing its port range", map[string]interface{}{"Type": "AWS::EC2::NetworkAclEntry",
			"Properties": map[string]interface{}{"NetworkAclId": cfnRef("Acl"), "RuleNumber": 200, "Protocol": 6,
				"RuleAction": "allow", "CidrBlock": "10.0.0.0/8"}}, "MissingParameter"},
		{"association naming no subnet", map[string]interface{}{"Type": "AWS::EC2::SubnetNetworkAclAssociation",
			"Properties": map[string]interface{}{"SubnetId": "subnet-0123456789abcdef0", "NetworkAclId": cfnRef("Acl")}},
			"InvalidSubnetID.NotFound"},
		{"a second identical flow log", map[string]interface{}{"Type": "AWS::EC2::FlowLog", "DependsOn": "Flow",
			"Properties": map[string]interface{}{"ResourceId": cfnRef("VpcId"), "ResourceType": "VPC", "TrafficType": "ALL",
				"LogGroupName": cfnRef("Logs"), "DeliverLogsPermissionArn": cfnGetAtt("FlowRole", "Arn"),
				"MaxAggregationInterval": 60}}, "FlowLogAlreadyExists"},
		{"an option set with no option", map[string]interface{}{"Type": "AWS::EC2::DHCPOptions",
			"Properties": map[string]interface{}{"Tags": cfnNetTags(map[string]string{"a": "b"})}}, "MissingParameter"},
		{"an association naming no option set", map[string]interface{}{"Type": "AWS::EC2::VPCDHCPOptionsAssociation",
			"Properties": map[string]interface{}{"VpcId": cfnRef("VpcId"), "DhcpOptionsId": "dopt-0123456789abcdef0"}},
			"InvalidDhcpOptionsID.NotFound"},
		{"an association naming no ACL", map[string]interface{}{"Type": "AWS::EC2::SubnetNetworkAclAssociation",
			"Properties": map[string]interface{}{"SubnetId": cfnRef("SubnetId"), "NetworkAclId": "acl-0123456789abcdef0"}},
			"InvalidNetworkAclID.NotFound"},
		{"a flow log CreateFlowLogs refuses", map[string]interface{}{"Type": "AWS::EC2::FlowLog",
			"Properties": map[string]interface{}{"ResourceId": cfnRef("SubnetId"), "ResourceType": "Subnet", "TrafficType": "ALL",
				"LogGroupName": cfnRef("Logs"), "DeliverLogsPermissionArn": cfnGetAtt("FlowRole", "Arn"),
				"MaxAggregationInterval": 61}}, "InvalidParameterValue"},
		{"an ACL in no VPC", map[string]interface{}{"Type": "AWS::EC2::NetworkAcl",
			"Properties": map[string]interface{}{"VpcId": "vpc-0123456789abcdef0"}}, "InvalidVpcID.NotFound"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			decl := cfnNetBase()
			decl.extra = map[string]interface{}{"Refused": tc.resource}
			code, body := cfnStrictCall(t, ts, "CreateStack", map[string]string{
				"StackName": "refused", "TemplateBody": cfnNetTemplate(t, decl), "Capabilities.member.1": "CAPABILITY_IAM",
				"Parameters.member.1.ParameterKey": "VpcId", "Parameters.member.1.ParameterValue": vpc,
				"Parameters.member.2.ParameterKey": "SubnetId", "Parameters.member.2.ParameterValue": subnet,
			})
			require.Equal(t, http.StatusOK, code, body)
			status, reason := cfnStackStatusOf(t, ts, "refused")
			assert.Equal(t, "ROLLBACK_COMPLETE", status, reason)
			assert.Contains(t, reason, tc.reason)
			code, body = cfnStrictCall(t, ts, "DeleteStack", map[string]string{"StackName": "refused"})
			require.Equal(t, http.StatusOK, code, body)

			acls := cfnNetACLs(t, ts, vpc)
			assert.Len(t, acls, 1, "the rollback deleted the stack's ACLs")
			held, _ := cfnNetSubnetACL(t, ts, vpc, subnet)
			assert.True(t, held.Default, "the rollback moved the subnet back to the default ACL")
			assert.Empty(t, cfnNetFlows(t, ts, vpc), "the rollback deleted the flow log")
		})
	}
}

// TestCFN_NetworkControlsRefusedUpdatesRollBack pins an in-place update EC2 refuses: the resource
// fails with EC2's code, and the rollback leaves the stack as it was.
func TestCFN_NetworkControlsRefusedUpdatesRollBack(t *testing.T) {
	ts := emulator.StartTestServer(t)
	vpc, subnet := cfnNetVPC(t, ts)
	cfnNetStack(t, ts, "CreateStack", cfnNetTemplate(t, cfnNetBase()), vpc, subnet, "CREATE_COMPLETE")
	aclID := cfnStackOutput(t, ts, "net", "AclRef")

	tooMany := map[string]string{}
	for i := 0; i < 51; i++ {
		tooMany["k"+strconv.Itoa(i)] = "v"
	}
	for _, tc := range []struct {
		name   string
		change func(*cfnNetDecl)
		reason string
	}{
		{"a protocol ReplaceNetworkAclEntry refuses", func(d *cfnNetDecl) { d.inboundProto = 999 }, "InvalidParameterValue"},
		{"more tags than CreateTags allows", func(d *cfnNetDecl) { d.aclTags = tooMany }, "TagLimitExceeded"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			decl := cfnNetBase()
			tc.change(&decl)
			cfnNetStack(t, ts, "UpdateStack", cfnNetTemplate(t, decl), vpc, subnet, "UPDATE_ROLLBACK_COMPLETE")
			code, body := cfnStrictCall(t, ts, "DescribeStackEvents", map[string]string{"StackName": "net"})
			require.Equal(t, http.StatusOK, code, body)
			assert.Contains(t, body, tc.reason)

			acl, ok := cfnNetACLByID(t, ts, vpc, aclID)
			require.True(t, ok)
			assert.Equal(t, "6", cfnNetEntry(t, acl, 100, false).Protocol)
			assert.Equal(t, map[string]string{"team": "net", "tier": "private"}, cfnNetUserTags(acl.Tags))
		})
	}
}

// TestCFN_NetworkControlsFlowLogToS3 deploys a subnet flow log to an S3 bucket, which carries its
// destination options and log format through to DescribeFlowLogs.
func TestCFN_NetworkControlsFlowLogToS3(t *testing.T) {
	ts := emulator.StartTestServer(t)
	_, subnet := cfnNetVPC(t, ts)
	tmpl, err := json.Marshal(map[string]interface{}{
		"Parameters": map[string]interface{}{"SubnetId": map[string]interface{}{"Type": "String"}},
		"Resources": map[string]interface{}{
			"Bucket": map[string]interface{}{"Type": "AWS::S3::Bucket"},
			"Flow": map[string]interface{}{"Type": "AWS::EC2::FlowLog", "Properties": map[string]interface{}{
				"ResourceId": cfnRef("SubnetId"), "ResourceType": "Subnet", "TrafficType": "ACCEPT",
				"LogDestinationType": "s3", "LogDestination": cfnGetAtt("Bucket", "Arn"),
				"LogFormat": "${version} ${srcaddr} ${dstaddr}",
				"DestinationOptions": map[string]interface{}{
					"FileFormat": "parquet", "HiveCompatiblePartitions": true, "PerHourPartition": true,
				},
			}},
		},
	})
	require.NoError(t, err)
	code, body := cfnStrictCall(t, ts, "CreateStack", map[string]string{"StackName": "s3flow", "TemplateBody": string(tmpl),
		"Parameters.member.1.ParameterKey": "SubnetId", "Parameters.member.1.ParameterValue": subnet})
	require.Equal(t, http.StatusOK, code, body)
	status, reason := cfnStackStatusOf(t, ts, "s3flow")
	require.Equal(t, "CREATE_COMPLETE", status, reason)

	flows := cfnNetFlows(t, ts, subnet)
	require.Len(t, flows, 1)
	assert.Equal(t, "s3", flows[0].DestinationType)
	assert.True(t, strings.HasPrefix(flows[0].Destination, "arn:aws:s3:::"), flows[0].Destination)
	assert.Equal(t, "${version} ${srcaddr} ${dstaddr}", flows[0].Format)
	assert.Equal(t, "parquet", flows[0].Options.FileFormat)
	assert.True(t, flows[0].Options.Hive)
	assert.True(t, flows[0].Options.PerHour)
}

// TestCFN_NetworkControlsChangeSetReplacement pins each type's Replacement column in a change set:
// a property whose page says "Update requires: Replacement" is True, and the in-place ones False.
func TestCFN_NetworkControlsChangeSetReplacement(t *testing.T) {
	ts := emulator.StartTestServer(t)
	vpc, subnet := cfnNetVPC(t, ts)
	cfnNetStack(t, ts, "CreateStack", cfnNetTemplate(t, cfnNetBase()), vpc, subnet, "CREATE_COMPLETE")

	for _, tc := range []struct {
		name   string
		change func(*cfnNetDecl)
		want   map[string]string // logical ID to Replacement
	}{
		{"in place", func(d *cfnNetDecl) {
			d.inboundAction, d.inboundPort = "deny", 443
			d.aclTags, d.dhcpTags, d.flowTags = map[string]string{"x": "1"}, map[string]string{"x": "1"}, map[string]string{"x": "1"}
		}, map[string]string{"Inbound": "False", "Acl": "False", "Dhcp": "False", "Flow": "False"}},
		{"replacement", func(d *cfnNetDecl) {
			d.inboundRule, d.assocACL, d.domainName, d.trafficType = 120, "Acl2", "other.example.com", "ACCEPT"
		}, map[string]string{
			"Inbound": "True", "Assoc": "True", "Dhcp": "True", "Flow": "True",
			// The association's DhcpOptionsId is a Ref to the replaced set, which a change set
			// reports as a Dynamic evaluation: Conditional.
			"DhcpAssoc": "Conditional",
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			decl := cfnNetBase()
			tc.change(&decl)
			name := strings.ReplaceAll(tc.name, " ", "-")
			code, body := cfnStrictCall(t, ts, "CreateChangeSet", map[string]string{
				"StackName": "net", "ChangeSetName": name, "ChangeSetType": "UPDATE",
				"TemplateBody": cfnNetTemplate(t, decl), "Capabilities.member.1": "CAPABILITY_IAM",
				"Parameters.member.1.ParameterKey": "VpcId", "Parameters.member.1.ParameterValue": vpc,
				"Parameters.member.2.ParameterKey": "SubnetId", "Parameters.member.2.ParameterValue": subnet,
			})
			require.Equal(t, http.StatusOK, code, body)
			code, body = cfnStrictCall(t, ts, "DescribeChangeSet", map[string]string{"StackName": "net", "ChangeSetName": name})
			require.Equal(t, http.StatusOK, code, body)
			var doc struct {
				Changes []cfnDescribedChange `xml:"DescribeChangeSetResult>Changes>member"`
			}
			require.NoError(t, xml.Unmarshal([]byte(body), &doc), body)
			got := map[string]string{}
			for _, c := range doc.Changes {
				if _, want := tc.want[c.LogicalResourceID]; want {
					got[c.LogicalResourceID] = c.Replacement
				}
			}
			assert.Equal(t, tc.want, got, body)
		})
	}
}

// TestCFN_NetworkControlsStrictProperties pins strict mode over the six types: a key the type's
// specification does not declare fails the resource, and the stack rolls back.
func TestCFN_NetworkControlsStrictProperties(t *testing.T) {
	ts := emulator.StartTestServer(t)
	for i, tc := range []struct{ typ, key string }{
		{"AWS::EC2::NetworkAcl", "VpcID"},
		{"AWS::EC2::NetworkAclEntry", "RuleNum"},
		{"AWS::EC2::SubnetNetworkAclAssociation", "AclId"},
		{"AWS::EC2::DHCPOptions", "DomainNames"},
		{"AWS::EC2::VPCDHCPOptionsAssociation", "DhcpOptionsID"},
		{"AWS::EC2::FlowLog", "ResourceIds"},
	} {
		t.Run(tc.typ, func(t *testing.T) {
			stack := "strict-" + strconv.Itoa(i)
			tmpl := `{"Resources":{"R":{"Type":"` + tc.typ + `","Properties":{"` + tc.key + `":"x"}}}}`
			code, body := cfnStrictCall(t, ts, "CreateStack", map[string]string{"StackName": stack, "TemplateBody": tmpl})
			require.Equal(t, http.StatusOK, code, body)
			status, _ := cfnStackStatusOf(t, ts, stack)
			assert.Equal(t, "ROLLBACK_COMPLETE", status)
			_, body = cfnStrictCall(t, ts, "DescribeStackEvents", map[string]string{"StackName": stack})
			assert.Contains(t, body, "extraneous key ["+tc.key+"] is not permitted")
		})
	}
}

// TestCFN_NetworkControlsPublishedAttributes resolves every Fn::GetAtt attribute the specification
// publishes for the six types to a value.
func TestCFN_NetworkControlsPublishedAttributes(t *testing.T) {
	for _, tc := range []struct {
		typ  string
		want []string
	}{
		{"AWS::EC2::NetworkAcl", []string{"Id"}},
		{"AWS::EC2::NetworkAclEntry", []string{"Id"}},
		{"AWS::EC2::SubnetNetworkAclAssociation", []string{"AssociationId"}},
		{"AWS::EC2::DHCPOptions", []string{"DhcpOptionsId"}},
		{"AWS::EC2::VPCDHCPOptionsAssociation", nil},
		{"AWS::EC2::FlowLog", []string{"Id"}},
	} {
		t.Run(tc.typ, func(t *testing.T) {
			assert.ElementsMatch(t, tc.want, emulator.CFNSchemaAttributesForTest(tc.typ))
			for _, attr := range tc.want {
				dr := emulator.DeployedResource{LogicalID: "R", Type: tc.typ, PhysicalID: "physical-id"}
				v, _ := emulator.CFNGetAttValueForTest(dr, attr, "us-east-1")
				assert.Equal(t, "physical-id", v, "%s.%s is the physical ID", tc.typ, attr)
			}
		})
	}
}

// TestCFN_NetworkControlsCDKApp deploys the synthesized NetworkApp — CDK's ec2.NetworkAcl,
// addEntry, addFlowLog and the L1 DHCP types, in CDK's own property shapes — and checks what EC2
// reports, then deletes it.
func TestCFN_NetworkControlsCDKApp(t *testing.T) {
	ts := emulator.StartTestServer(t)
	ssmPutBootstrapVersion(t, ts)
	code, body := cfnStrictCall(t, ts, "CreateStack", map[string]string{
		"StackName": "NetworkApp", "TemplateBody": cfnCDKApp(t, "NetworkApp"), "Capabilities.member.1": "CAPABILITY_IAM",
	})
	require.Equal(t, http.StatusOK, code, body)
	status, reason := cfnStackStatusOf(t, ts, "NetworkApp")
	require.Equal(t, "CREATE_COMPLETE", status, reason)

	physical := func(logical string) string {
		t.Helper()
		_, body := cfnStrictCall(t, ts, "DescribeStackResources", map[string]string{
			"StackName": "NetworkApp", "LogicalResourceId": logical})
		var doc struct {
			ID string `xml:"DescribeStackResourcesResult>StackResources>member>PhysicalResourceId"`
		}
		require.NoError(t, xml.Unmarshal([]byte(body), &doc), body)
		require.NotEmpty(t, doc.ID, body)
		return doc.ID
	}
	vpc, aclID := physical("Vpc8378EB38"), physical("IsolatedAclB2BA7FE8")

	acl, ok := cfnNetACLByID(t, ts, vpc, aclID)
	require.True(t, ok)
	held := map[string]bool{}
	for _, a := range acl.Associations {
		held[a.SubnetID] = true
	}
	assert.Equal(t, map[string]bool{
		physical("VpcIsolatedSubnet1SubnetE48C5737"): true, physical("VpcIsolatedSubnet2Subnet16364B91"): true,
	}, held, "both isolated subnets are on the ACL")
	https := cfnNetEntry(t, acl, 100, false)
	assert.Equal(t, []int{443, 443}, []int{https.From, https.To})
	assert.Equal(t, "deny", cfnNetEntry(t, acl, 200, false).RuleAction)
	assert.Equal(t, []int{1024, 65535}, []int{cfnNetEntry(t, acl, 100, true).From, cfnNetEntry(t, acl, 100, true).To})

	assert.Equal(t, physical("Dhcp"), cfnNetVPCDHCP(t, ts, vpc))
	types := map[string]string{}
	for _, fl := range cfnNetFlows(t, ts, vpc) {
		types[fl.TrafficType] = fl.DestinationType
	}
	assert.Equal(t, map[string]string{"ALL": "cloud-watch-logs", "REJECT": "s3"}, types)

	code, body = cfnStrictCall(t, ts, "DeleteStack", map[string]string{"StackName": "NetworkApp"})
	require.Equal(t, http.StatusOK, code, body)
	code, body = cfnStrictCall(t, ts, "DescribeStacks", map[string]string{"StackName": "NetworkApp"})
	assert.Equal(t, http.StatusBadRequest, code, "the stack deleted cleanly: %s", body)
	code, body = singleAccountQuery(t, ts, "ec2", "", map[string]string{"Action": "DescribeVpcs",
		"Version": "2016-11-15", "VpcId.1": vpc})
	assert.Equal(t, http.StatusBadRequest, code, "the VPC went with its ACL, flow logs and DHCP association: %s", body)
}

// cfnNetRenamed renames logical IDs in a template, in its resources and in every Ref and
// Fn::GetAtt naming them.
func cfnNetRenamed(tmpl string, renames map[string]string) string {
	for from, to := range renames {
		tmpl = strings.ReplaceAll(tmpl, `"`+from+`"`, `"`+to+`"`)
	}
	return tmpl
}

// TestCFN_NetworkControlsRenamedLogicalIDs moves a DHCP association and an entry to new logical
// IDs with the same declarations, as a CDK refactor that moves a construct does. Each create
// converges on the resource the old logical ID made — AssociateDhcpOptions on the pair the VPC
// already has, CreateNetworkAclEntry on an identical rule — so the new logical ID holds the same
// physical ID, and the old one's delete must leave it alone, after a successful update and after a
// failed one's rollback.
func TestCFN_NetworkControlsRenamedLogicalIDs(t *testing.T) {
	ts := emulator.StartTestServer(t)
	vpc, subnet := cfnNetVPC(t, ts)
	base := cfnNetTemplate(t, cfnNetBase())
	cfnNetStack(t, ts, "CreateStack", base, vpc, subnet, "CREATE_COMPLETE")
	dhcp := cfnStackOutput(t, ts, "net", "DhcpRef")
	acl := cfnStackOutput(t, ts, "net", "AclRef")
	intact := func(t *testing.T) {
		t.Helper()
		assert.Equal(t, dhcp, cfnNetVPCDHCP(t, ts, vpc), "the VPC is still on the stack's option set")
		held, ok := cfnNetACLByID(t, ts, vpc, acl)
		require.True(t, ok)
		assert.Equal(t, "allow", cfnNetEntry(t, held, 100, false).RuleAction, "the rule is still on the ACL")
	}

	moved := cfnNetRenamed(base, map[string]string{"Inbound": "InboundMoved", "DhcpAssoc": "DhcpAssocMoved"})
	cfnNetStack(t, ts, "UpdateStack", moved, vpc, subnet, "UPDATE_COMPLETE")
	intact(t)
	assert.Equal(t, acl+"|100|false", cfnStackOutput(t, ts, "net", "InboundRef"))

	// Moving them back in an update that fails: the rollback sweeps the update's own creates, and
	// the two it would sweep are the restored stack's.
	decl := cfnNetBase()
	decl.extra = map[string]interface{}{"Bad": map[string]interface{}{"Type": "AWS::S3::Bucket",
		"Properties": map[string]interface{}{"BucketName": "Not_A_Valid_Bucket"}}}
	cfnNetStack(t, ts, "UpdateStack", cfnNetTemplate(t, decl), vpc, subnet, "UPDATE_ROLLBACK_COMPLETE")
	intact(t)

	code, body := cfnStrictCall(t, ts, "DeleteStack", map[string]string{"StackName": "net"})
	require.Equal(t, http.StatusOK, code, body)
	assert.Equal(t, "default", cfnNetVPCDHCP(t, ts, vpc))
	assert.Len(t, cfnNetACLs(t, ts, vpc), 1)
}

// TestCFN_SharedPhysicalIDsOfOtherTypesAreDeleted pins that only a converging type's resource is
// kept for another logical ID holding its physical ID. Two record sets of one name have the same
// physical ID, the name, and are two resources: removing one deletes it, after an update and in a
// failed update's rollback.
func TestCFN_SharedPhysicalIDsOfOtherTypesAreDeleted(t *testing.T) {
	d, _, _, _ := newSweepDeployer(t)
	ctx := context.Background()
	template := func(zone string, aaaa bool, bad bool) string {
		res := map[string]interface{}{
			"Zone": map[string]interface{}{"Type": "AWS::Route53::HostedZone", "Properties": map[string]interface{}{"Name": zone}},
			"WebA": map[string]interface{}{"Type": "AWS::Route53::RecordSet", "Properties": map[string]interface{}{
				"HostedZoneId": cfnRef("Zone"), "Name": "www." + zone, "Type": "A", "TTL": "60",
				"ResourceRecords": []interface{}{"192.0.2.1"}}},
		}
		if aaaa {
			res["WebAAAA"] = map[string]interface{}{"Type": "AWS::Route53::RecordSet", "Properties": map[string]interface{}{
				"HostedZoneId": cfnRef("Zone"), "Name": "www." + zone, "Type": "AAAA", "TTL": "60",
				"ResourceRecords": []interface{}{"2001:db8::1"}}}
		}
		if bad {
			res["Bad"] = map[string]interface{}{"Type": "AWS::S3::Bucket", "Properties": map[string]interface{}{"BucketName": "Not_A_Valid_Bucket"}}
		}
		body, err := json.Marshal(map[string]interface{}{"Resources": res})
		require.NoError(t, err)
		return string(body)
	}
	types := func(t *testing.T, result *emulator.DeployResult, zone string) []string {
		t.Helper()
		resp, err := d.DispatchForTest(ctx, &emulator.AWSRequest{Service: "route53", HTTPMethod: http.MethodGet,
			Path:    "/2013-04-01/hostedzone/" + resourceByLogicalID(t, result, "Zone").PhysicalID + "/rrset",
			Headers: map[string]string{}, Params: map[string]string{}}, "probe")
		require.NoError(t, err)
		var doc struct {
			Sets []struct {
				Name string `xml:"Name"`
				Type string `xml:"Type"`
			} `xml:"ResourceRecordSets>ResourceRecordSet"`
		}
		require.NoError(t, xml.Unmarshal(resp.Body, &doc), string(resp.Body))
		var out []string
		for _, rs := range doc.Sets {
			if strings.TrimSuffix(rs.Name, ".") == "www."+zone {
				out = append(out, rs.Type)
			}
		}
		return out
	}

	t.Run("removed by an update", func(t *testing.T) {
		const zone = "removed.example.com"
		created, err := d.Deploy(ctx, template(zone, true, false), "rrset-removed", nil)
		require.NoError(t, err)
		requireNoResourceErrors(t, created)
		require.ElementsMatch(t, []string{"A", "AAAA"}, types(t, created, zone))
		updated, err := d.UpdateStack(ctx, template(zone, false, false), "rrset-removed", nil, emulator.CFNDeployOptions{})
		require.NoError(t, err)
		require.Equal(t, "UPDATE_COMPLETE", updated.Status, updated.StatusReason)
		assert.Equal(t, []string{"A"}, types(t, updated, zone), "the removed AAAA record set is deleted")
	})
	t.Run("created by a failed update", func(t *testing.T) {
		const zone = "rolledback.example.com"
		created, err := d.Deploy(ctx, template(zone, false, false), "rrset-rollback", nil)
		require.NoError(t, err)
		requireNoResourceErrors(t, created)
		failed, err := d.UpdateStack(ctx, template(zone, true, true), "rrset-rollback", nil, emulator.CFNDeployOptions{})
		require.NoError(t, err)
		require.Equal(t, "UPDATE_ROLLBACK_COMPLETE", failed.Status, failed.StatusReason)
		assert.Equal(t, []string{"A"}, types(t, created, zone), "the rollback deletes the AAAA record set it created")
	})
}

// TestCFN_NetworkControlsStubRecords reproduces a stack an earlier build deployed in lenient mode,
// before it emulated these types: each was recorded as a generic stub, whose physical ID is its
// logical ID and whose only trace is a cfn_stub record. Deleting such a stack removes the stub
// record without sending the logical ID to EC2. Updating one creates the resource the stub stood
// for — in place for the four types with an updater, by replacement for the associations — and
// deletes the stub record as the resource it replaced.
func TestCFN_NetworkControlsStubRecords(t *testing.T) {
	d, state, _, _ := newSweepDeployer(t)
	ctx := context.Background()
	base, err := d.Deploy(ctx, `{"Resources":{
		"Vpc":{"Type":"AWS::EC2::VPC","Properties":{"CidrBlock":"10.70.0.0/16"}},
		"Subnet":{"Type":"AWS::EC2::Subnet","Properties":{"VpcId":{"Ref":"Vpc"},"CidrBlock":"10.70.1.0/24"}},
		"Acl":{"Type":"AWS::EC2::NetworkAcl","Properties":{"VpcId":{"Ref":"Vpc"}}},
		"Dhcp":{"Type":"AWS::EC2::DHCPOptions","Properties":{"DomainName":"base.example.com"}},
		"Logs":{"Type":"AWS::Logs::LogGroup","Properties":{"LogGroupName":"stub-flow"}},
		"Role":{"Type":"AWS::IAM::Role","Properties":{"AssumeRolePolicyDocument":{"Version":"2012-10-17",
			"Statement":[{"Effect":"Allow","Action":"sts:AssumeRole","Principal":{"Service":"vpc-flow-logs.amazonaws.com"}}]}}}},
		"Outputs":{"Vpc":{"Value":{"Ref":"Vpc"}},"Subnet":{"Value":{"Ref":"Subnet"}},"Acl":{"Value":{"Ref":"Acl"}},
			"DefaultAcl":{"Value":{"Fn::GetAtt":["Vpc","DefaultNetworkAcl"]}},"Dhcp":{"Value":{"Ref":"Dhcp"}},
			"Role":{"Value":{"Fn::GetAtt":["Role","Arn"]}}}}`, "base", nil)
	require.NoError(t, err)
	requireNoResourceErrors(t, base)
	out := base.Outputs
	tags := func(v string) []interface{} { return []interface{}{map[string]interface{}{"Key": "k", "Value": v}} }

	for i, tc := range []struct {
		typ, slug     string
		before, after map[string]interface{}
		form          string
	}{
		{"AWS::EC2::NetworkAcl", "networkacl",
			map[string]interface{}{"VpcId": out["Vpc"], "Tags": tags("1")},
			map[string]interface{}{"VpcId": out["Vpc"], "Tags": tags("2")}, `^acl-`},
		{"AWS::EC2::NetworkAclEntry", "networkaclentry",
			map[string]interface{}{"NetworkAclId": out["Acl"], "RuleNumber": 100, "Protocol": -1, "RuleAction": "allow", "CidrBlock": "0.0.0.0/0"},
			map[string]interface{}{"NetworkAclId": out["Acl"], "RuleNumber": 100, "Protocol": -1, "RuleAction": "deny", "CidrBlock": "0.0.0.0/0"},
			`^acl-[0-9a-f]+\|100\|false$`},
		{"AWS::EC2::SubnetNetworkAclAssociation", "subnetnetworkaclassociation",
			map[string]interface{}{"SubnetId": out["Subnet"], "NetworkAclId": out["DefaultAcl"]},
			map[string]interface{}{"SubnetId": out["Subnet"], "NetworkAclId": out["Acl"]}, `^aclassoc-`},
		{"AWS::EC2::DHCPOptions", "dhcpoptions",
			map[string]interface{}{"DomainName": "stub.example.com", "Tags": tags("1")},
			map[string]interface{}{"DomainName": "stub.example.com", "Tags": tags("2")}, `^dopt-`},
		{"AWS::EC2::VPCDHCPOptionsAssociation", "vpcdhcpoptionsassociation",
			map[string]interface{}{"VpcId": out["Vpc"], "DhcpOptionsId": "default"},
			map[string]interface{}{"VpcId": out["Vpc"], "DhcpOptionsId": out["Dhcp"]}, `^dopt-[0-9a-f]+\|vpc-`},
		{"AWS::EC2::FlowLog", "flowlog",
			map[string]interface{}{"ResourceId": out["Subnet"], "ResourceType": "Subnet", "TrafficType": "ALL",
				"LogGroupName": "stub-flow", "DeliverLogsPermissionArn": out["Role"], "Tags": tags("1")},
			map[string]interface{}{"ResourceId": out["Subnet"], "ResourceType": "Subnet", "TrafficType": "ALL",
				"LogGroupName": "stub-flow", "DeliverLogsPermissionArn": out["Role"], "Tags": tags("2")}, `^fl-`},
	} {
		template := func(logical string, props map[string]interface{}) string {
			body, err := json.Marshal(map[string]interface{}{"Resources": map[string]interface{}{
				"Meta":  map[string]interface{}{"Type": "AWS::CDK::Metadata"},
				logical: map[string]interface{}{"Type": tc.typ, "Properties": props},
			}})
			require.NoError(t, err)
			return string(body)
		}
		// stubStack records the stack an earlier build left: the declaration, a stub record of it,
		// and the stub's cfn_stub entry. It returns that entry's key.
		stubStack := func(t *testing.T, stack, logical string) string {
			t.Helper()
			_, err := d.Deploy(ctx, `{"Resources":{"Meta":{"Type":"AWS::CDK::Metadata"}}}`, stack, nil)
			require.NoError(t, err)
			stacks, err := d.ListStacks(ctx)
			require.NoError(t, err)
			var record emulator.CFNStackState
			for _, s := range stacks {
				if s.StackName == stack {
					record = s
				}
			}
			require.Equal(t, stack, record.StackName)
			record.TemplateBody = template(logical, tc.before)
			record.Resources = append(record.Resources, emulator.DeployedResource{LogicalID: logical, Type: tc.typ,
				PhysicalID: logical, ARN: "arn:aws:ec2:us-east-1:123456789012:" + tc.slug + "/" + logical})
			require.NoError(t, d.PersistStackForTest(ctx, record))
			key := "123456789012/us-east-1/" + logical
			require.NoError(t, state.Put(ctx, "cfn_stub", key, []byte(`{}`)))
			return key
		}
		stubGone := func(t *testing.T, key string) {
			t.Helper()
			data, err := state.Get(ctx, "cfn_stub", key)
			require.NoError(t, err)
			assert.Nil(t, data, "the stub record is removed")
		}

		t.Run(tc.typ+" update", func(t *testing.T) {
			logical := "Upd" + strconv.Itoa(i)
			key := stubStack(t, "stub-upd-"+strconv.Itoa(i), logical)
			result, err := d.UpdateStack(ctx, template(logical, tc.after), "stub-upd-"+strconv.Itoa(i), nil, emulator.CFNDeployOptions{})
			require.NoError(t, err)
			require.Equal(t, "UPDATE_COMPLETE", result.Status, result.StatusReason)
			r := resourceByLogicalID(t, result, logical)
			assert.Empty(t, r.Error)
			assert.Regexp(t, regexp.MustCompile(tc.form), r.PhysicalID, "the update created the resource")
			stubGone(t, key)
		})
		t.Run(tc.typ+" delete", func(t *testing.T) {
			logical := "Del" + strconv.Itoa(i)
			key := stubStack(t, "stub-del-"+strconv.Itoa(i), logical)
			require.NoError(t, d.DeleteStack(ctx, "stub-del-"+strconv.Itoa(i)))
			stubGone(t, key)
		})
	}
}
