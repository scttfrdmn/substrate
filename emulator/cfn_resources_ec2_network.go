package emulator

// StackDeployer helpers for the CloudFormation types that model a VPC's network controls (#1735):
// network ACLs, their entries and their subnet associations, DHCP option sets and their VPC
// associations, and flow logs. Each dispatches the EC2 operation the type's page names, so what a
// stack creates is observable through DescribeNetworkAcls, DescribeDhcpOptions, DescribeVpcs and
// DescribeFlowLogs exactly as what a client creates is.
//
// Each type's Replacement properties are in [cfnRecreationProperties], read off its page's "Update
// requires" lines. What changes in place is small: an entry's rule (ReplaceNetworkAclEntry), and
// the Tags of the three taggable types (CreateTags and DeleteTags). Every other change replaces the
// resource, and both association types have no in-place property at all.
//
// The two association types' deletes undo only what the resource did. CloudFormation's registry
// schema gives both `"replacementStrategy": "delete_then_create"`, so on AWS the old association
// is undone before its replacement is made. Substrate creates the replacement first, as it does for
// every type, so the old resource's delete runs after the new one has already moved the subnet or
// the VPC; each delete therefore checks that the subnet or VPC is still where this resource put it,
// and leaves it alone otherwise.
//
// A stack deployed in lenient mode by a build that did not emulate these types recorded each as a
// generic stub: its physical ID is its logical ID, and its only trace is a cfnStubNamespace record
// (deployGenericStub). Every delete and update here reads such a record as a stub
// ([cfnEC2NetworkStub]): a delete removes the stub record, and an update creates the resource
// afresh, so the stub is deleted as a replaced resource is.

import (
	"context"
	"encoding/json"
	"encoding/xml"
	"fmt"
	"strconv"
	"strings"
)

// cfnScalarProp renders a property's value as the text a Query parameter carries: an intrinsic
// resolved, and a number in integer form, so a lease time of 2147483647 is not sent as
// 2.147483647e+09.
func cfnScalarProp(v interface{}, cctx *cfnContext) string {
	return cfnScalarString(cfnResolveStructured(v, cctx))
}

// cfnEC2NetworkStub reports whether dr is a stub record of one of this file's types: a physical ID
// without the form the type's deploy gives it — the acl-, aclassoc-, dopt- or fl- ID, or an entry's
// or a DHCP association's "|" form. A stub's physical ID is its logical ID, which is alphanumeric,
// so it never has one. A record with no physical ID is a refused create, not a stub.
func cfnEC2NetworkStub(dr DeployedResource) bool {
	id := dr.PhysicalID
	if id == "" {
		return false
	}
	switch dr.Type {
	case "AWS::EC2::NetworkAcl":
		return !strings.HasPrefix(id, "acl-")
	case "AWS::EC2::NetworkAclEntry":
		return !strings.HasPrefix(id, "acl-") || strings.Count(id, "|") != 2
	case "AWS::EC2::SubnetNetworkAclAssociation":
		return !strings.HasPrefix(id, "aclassoc-")
	case "AWS::EC2::DHCPOptions":
		return !strings.HasPrefix(id, "dopt-")
	case "AWS::EC2::VPCDHCPOptionsAssociation":
		return !strings.Contains(id, "|")
	case "AWS::EC2::FlowLog":
		return !strings.HasPrefix(id, "fl-")
	}
	return false
}

// cfnEC2NetworkSequencedDeleter wraps one of this file's deletes so that a stub record
// ([cfnEC2NetworkStub]) is deleted by removing its cfnStubNamespace record, the whole of what the
// stub's deploy did, rather than by sending its logical ID to EC2.
func cfnEC2NetworkSequencedDeleter(
	del func(context.Context, *StackDeployer, DeployedResource, map[string]interface{}, *cfnContext, string) *CFNResourceDeletion,
) func(context.Context, *StackDeployer, DeployedResource, map[string]interface{}, *cfnContext, string) *CFNResourceDeletion {
	return func(ctx context.Context, d *StackDeployer, dr DeployedResource, props map[string]interface{},
		cctx *cfnContext, streamID string,
	) *CFNResourceDeletion {
		if !cfnEC2NetworkStub(dr) {
			return del(ctx, d, dr, props, cctx, streamID)
		}
		if err := d.deleteStubKey(ctx, dr, cctx); err != nil {
			return &CFNResourceDeletion{LogicalID: dr.LogicalID, Type: dr.Type, Status: cfnDeleteFailed, Reason: err.Error()}
		}
		return nil
	}
}

// cfnEC2NetworkDeleter is [cfnEC2NetworkSequencedDeleter] over a delete that is one request, which
// build makes for a record that is neither a stub nor a refused create's, so it has the type's form.
func cfnEC2NetworkDeleter(
	build cfnDeleteRequestFunc,
) func(context.Context, *StackDeployer, DeployedResource, map[string]interface{}, *cfnContext, string) *CFNResourceDeletion {
	return cfnEC2NetworkSequencedDeleter(func(ctx context.Context, d *StackDeployer, dr DeployedResource,
		props map[string]interface{}, cctx *cfnContext, streamID string,
	) *CFNResourceDeletion {
		if dr.PhysicalID == "" {
			return nil
		}
		return d.dispatchResourceDelete(ctx, dr, build(d, dr, props, cctx), streamID)
	})
}

// cfnEC2TagUpdater is the updater of a type whose one in-place property is Tags
// ([StackDeployer.updateEC2Tags]). A stub record has no resource to tag, so create makes one.
func cfnEC2TagUpdater(create cfnDeployFunc) cfnUpdateFunc {
	return func(d *StackDeployer, ctx context.Context, logicalID string, prior DeployedResource,
		props map[string]interface{}, changed []string, streamID string, cctx *cfnContext,
	) (DeployedResource, float64, error) {
		if cfnEC2NetworkStub(prior) {
			return create(d, ctx, logicalID, props, streamID, cctx)
		}
		return d.updateEC2Tags(ctx, logicalID, prior, props, changed, streamID, cctx)
	}
}

// cfnEC2TagSpecification adds a declaration's Tags to a create request as the TagSpecification.1
// members scoped to resourceType, in key order. A declaration with no Tags adds nothing.
func cfnEC2TagSpecification(params map[string]string, props map[string]interface{}, resourceType string, cctx *cfnContext) {
	tags := cfnTagMap(cfnResolveStructured(props["Tags"], cctx), cctx)
	if len(tags) == 0 {
		return
	}
	params["TagSpecification.1.ResourceType"] = resourceType
	for i, k := range cfnSortedKeys(tags) {
		params[fmt.Sprintf("TagSpecification.1.Tag.%d.Key", i+1)] = k
		params[fmt.Sprintf("TagSpecification.1.Tag.%d.Value", i+1)] = tags[k]
	}
}

// updateEC2Tags applies a changed Tags property to an AWS::EC2::NetworkAcl, AWS::EC2::DHCPOptions
// or AWS::EC2::FlowLog through CreateTags, then DeleteTags for a tag the template no longer
// declares. Tags is "Update requires: No interruption" on all three pages and every other property
// is Replacement, so Tags is the only change that reaches here. The physical ID stands.
func (d *StackDeployer) updateEC2Tags(
	ctx context.Context, logicalID string, prior DeployedResource,
	props map[string]interface{}, _ []string, streamID string, cctx *cfnContext,
) (DeployedResource, float64, error) {
	dr := prior
	dr.LogicalID = logicalID
	dr.Error = ""
	add, remove := cfnTagDiff(props, cctx)
	var calls []map[string]string
	if len(add) > 0 {
		params := map[string]string{"Action": "CreateTags", "ResourceId.1": prior.PhysicalID}
		for i, k := range cfnSortedKeys(add) {
			params[fmt.Sprintf("Tag.%d.Key", i+1)] = k
			params[fmt.Sprintf("Tag.%d.Value", i+1)] = add[k]
		}
		calls = append(calls, params)
	}
	if len(remove) > 0 {
		params := map[string]string{"Action": "DeleteTags", "ResourceId.1": prior.PhysicalID}
		for i, k := range remove {
			params[fmt.Sprintf("Tag.%d.Key", i+1)] = k
		}
		calls = append(calls, params)
	}
	var cost float64
	for _, params := range calls {
		if err := d.cfnUpdateDispatch(ctx, &AWSRequest{Service: "ec2", Operation: params["Action"],
			Params: params, Headers: map[string]string{}}, streamID, &cost); err != nil {
			dr.Error = err.Error()
			break
		}
	}
	return dr, cost, nil
}

// ----- AWS::EC2::NetworkAcl ----------------------------------------------------------------------

// deployEC2NetworkACL creates a network ACL through CreateNetworkAcl, tagged with the declaration's
// Tags. Ref and Fn::GetAtt Id answer the acl- ID, the physical ID.
func (d *StackDeployer) deployEC2NetworkACL(
	ctx context.Context, logicalID string, props map[string]interface{}, streamID string, cctx *cfnContext,
) (DeployedResource, float64, error) {
	params := map[string]string{"Action": "CreateNetworkAcl", "VpcId": resolveStringProp(props, "VpcId", "", cctx)}
	cfnEC2TagSpecification(params, props, "network-acl", cctx)
	resp, cost, err := d.dispatch(ctx, &AWSRequest{Service: "ec2", Operation: "CreateNetworkAcl",
		Params: params, Headers: map[string]string{}}, streamID)
	dr := DeployedResource{LogicalID: logicalID, Type: "AWS::EC2::NetworkAcl"}
	if err != nil {
		dr.Error = err.Error()
		return dr, cost, nil //nolint:nilerr // A refused call is reported on the resource.
	}
	dr.PhysicalID = extractXMLField(resp.Body, "networkAclId")
	return dr, cost, nil
}

// ----- AWS::EC2::NetworkAclEntry -----------------------------------------------------------------

// cfnNetworkACLEntryParams builds a CreateNetworkAclEntry or ReplaceNetworkAclEntry request from an
// entry's properties. Egress is false when undeclared — "By default, AWS CloudFormation specifies
// false" — and the integer properties are sent in integer form. Which members a protocol needs is
// EC2's check, so the entry's refusal comes from the request that carries it.
func cfnNetworkACLEntryParams(action string, props map[string]interface{}, cctx *cfnContext) map[string]string {
	egress, _ := cfnBoolValue(cfnResolveStructured(props["Egress"], cctx))
	params := map[string]string{
		"Action":       action,
		"NetworkAclId": resolveStringProp(props, "NetworkAclId", "", cctx),
		"Egress":       strconv.FormatBool(egress),
	}
	for _, name := range []string{"RuleNumber", "Protocol", "RuleAction", "CidrBlock", "Ipv6CidrBlock"} {
		if v := cfnScalarProp(props[name], cctx); v != "" {
			params[name] = v
		}
	}
	for _, nested := range []struct {
		prop, param string
		members     []string
	}{
		{"PortRange", "PortRange", []string{"From", "To"}},
		{"Icmp", "Icmp", []string{"Type", "Code"}},
	} {
		m, ok := cfnResolveStructured(props[nested.prop], cctx).(map[string]interface{})
		if !ok {
			continue
		}
		for _, member := range nested.members {
			if v := cfnScalarProp(m[member], cctx); v != "" {
				params[nested.param+"."+member] = v
			}
		}
	}
	return params
}

// deployEC2NetworkACLEntry adds a rule to a network ACL through CreateNetworkAclEntry.
//
// The physical ID is "{NetworkAclId}|{RuleNumber}|{Egress}", the three properties that identify an
// entry — each is Replacement, and DeleteNetworkAclEntry takes exactly them. The page says Ref
// returns "the ID of the network ACL entry" and publishes no format for it, so the form is
// substrate's own, built as AWS::EC2::Route's is. Fn::GetAtt Id answers the same value.
func (d *StackDeployer) deployEC2NetworkACLEntry(
	ctx context.Context, logicalID string, props map[string]interface{}, streamID string, cctx *cfnContext,
) (DeployedResource, float64, error) {
	params := cfnNetworkACLEntryParams("CreateNetworkAclEntry", props, cctx)
	dr := DeployedResource{LogicalID: logicalID, Type: "AWS::EC2::NetworkAclEntry"}
	var cost float64
	if err := d.cfnUpdateDispatch(ctx, &AWSRequest{Service: "ec2", Operation: "CreateNetworkAclEntry",
		Params: params, Headers: map[string]string{}}, streamID, &cost); err != nil {
		dr.Error = err.Error()
		return dr, cost, nil //nolint:nilerr // A refused call is reported on the resource.
	}
	dr.PhysicalID = params["NetworkAclId"] + "|" + params["RuleNumber"] + "|" + params["Egress"]
	return dr, cost, nil
}

// updateEC2NetworkACLEntry rewrites the entry in place through ReplaceNetworkAclEntry, which
// replaces the whole rule: CidrBlock, Icmp, Ipv6CidrBlock, PortRange, Protocol and RuleAction are
// "Update requires: No interruption". NetworkAclId, Egress and RuleNumber are Replacement, so the
// rule replaced is the one the physical ID names. A member removed from the template is absent
// from the rule afterwards, since the request carries the whole new declaration. A stub record has
// no rule to replace, so the entry is created.
func (d *StackDeployer) updateEC2NetworkACLEntry(
	ctx context.Context, logicalID string, prior DeployedResource,
	props map[string]interface{}, _ []string, streamID string, cctx *cfnContext,
) (DeployedResource, float64, error) {
	if cfnEC2NetworkStub(prior) {
		return d.deployEC2NetworkACLEntry(ctx, logicalID, props, streamID, cctx)
	}
	dr := prior
	dr.LogicalID = logicalID
	dr.Error = ""
	var cost float64
	if err := d.cfnUpdateDispatch(ctx, &AWSRequest{Service: "ec2", Operation: "ReplaceNetworkAclEntry",
		Params: cfnNetworkACLEntryParams("ReplaceNetworkAclEntry", props, cctx), Headers: map[string]string{}},
		streamID, &cost); err != nil {
		dr.Error = err.Error()
	}
	return dr, cost, nil
}

// cfnNetworkACLEntryDeleter removes the rule the physical ID names, "{acl}|{rule}|{egress}": a
// record without that form is a stub, which [cfnEC2NetworkDeleter] deletes before this is called.
func cfnNetworkACLEntryDeleter(_ *StackDeployer, dr DeployedResource, _ map[string]interface{}, _ *cfnContext) *AWSRequest {
	parts := strings.SplitN(dr.PhysicalID, "|", 3)
	return &AWSRequest{Service: "ec2", Operation: "DeleteNetworkAclEntry", Headers: map[string]string{},
		Params: map[string]string{
			"Action": "DeleteNetworkAclEntry", "NetworkAclId": parts[0], "RuleNumber": parts[1], "Egress": parts[2],
		}}
}

// ----- AWS::EC2::SubnetNetworkAclAssociation -----------------------------------------------------

// cfnNetworkACLItem is the part of a DescribeNetworkAcls item the association helpers read.
type cfnNetworkACLItem struct {
	ID           string `xml:"networkAclId"`
	VpcID        string `xml:"vpcId"`
	Default      bool   `xml:"default"`
	Associations []struct {
		ID       string `xml:"networkAclAssociationId"`
		SubnetID string `xml:"subnetId"`
	} `xml:"associationSet>item"`
}

// cfnDescribeNetworkACLs dispatches DescribeNetworkAcls with the filters given as name-value pairs
// and returns the ACLs it answers. The association type's create and delete both read the subnet's
// association this way, as its resource handler does: the registry schema grants each
// ec2:DescribeNetworkAcls beside ec2:ReplaceNetworkAclAssociation.
func (d *StackDeployer) cfnDescribeNetworkACLs(ctx context.Context, streamID string, cost *float64, filters ...string) ([]cfnNetworkACLItem, error) {
	params := map[string]string{"Action": "DescribeNetworkAcls"}
	for i := 0; i+1 < len(filters); i += 2 {
		n := strconv.Itoa(i/2 + 1)
		params["Filter."+n+".Name"] = filters[i]
		params["Filter."+n+".Value.1"] = filters[i+1]
	}
	resp, c, err := d.dispatch(ctx, &AWSRequest{Service: "ec2", Operation: "DescribeNetworkAcls",
		Params: params, Headers: map[string]string{}}, streamID)
	*cost += c
	if err != nil {
		return nil, err
	}
	var doc struct {
		ACLs []cfnNetworkACLItem `xml:"networkAclSet>item"`
	}
	if err := xml.Unmarshal(resp.Body, &doc); err != nil {
		return nil, fmt.Errorf("cfn decode DescribeNetworkAcls: %w", err)
	}
	return doc.ACLs, nil
}

// deployEC2SubnetNetworkACLAssociation associates a subnet with a network ACL through
// ReplaceNetworkAclAssociation — the page's own description of the type — on the subnet's current
// association, which DescribeNetworkAcls reports. A subnet with no association is one EC2 does not
// hold, and fails the resource with EC2's own code for it.
//
// The physical ID is the association ID the replace answers. Ref answers it — "the ID of the subnet
// network ACL association" — and so does Fn::GetAtt AssociationId.
func (d *StackDeployer) deployEC2SubnetNetworkACLAssociation(
	ctx context.Context, logicalID string, props map[string]interface{}, streamID string, cctx *cfnContext,
) (DeployedResource, float64, error) {
	subnet := resolveStringProp(props, "SubnetId", "", cctx)
	acl := resolveStringProp(props, "NetworkAclId", "", cctx)
	dr := DeployedResource{LogicalID: logicalID, Type: "AWS::EC2::SubnetNetworkAclAssociation"}
	var cost float64
	current := ""
	if subnet != "" {
		acls, err := d.cfnDescribeNetworkACLs(ctx, streamID, &cost, "association.subnet-id", subnet)
		if err != nil {
			dr.Error = err.Error()
			return dr, cost, nil //nolint:nilerr // A refused call is reported on the resource.
		}
		current = cfnSubnetACLAssociation(acls, subnet)
	}
	if current == "" {
		dr.Error = ec2RequireNamedResource(ec2SubnetIDKind, "SubnetId", subnet, false).Error()
		return dr, cost, nil
	}
	resp, c, err := d.dispatch(ctx, &AWSRequest{Service: "ec2", Operation: "ReplaceNetworkAclAssociation",
		Headers: map[string]string{}, Params: map[string]string{
			"Action": "ReplaceNetworkAclAssociation", "AssociationId": current, "NetworkAclId": acl,
		}}, streamID)
	cost += c
	if err != nil {
		dr.Error = err.Error()
		return dr, cost, nil //nolint:nilerr // A refused call is reported on the resource.
	}
	dr.PhysicalID = extractXMLField(resp.Body, "newAssociationId")
	return dr, cost, nil
}

// cfnSubnetACLAssociation returns the ID of subnet's association among acls, or "".
func cfnSubnetACLAssociation(acls []cfnNetworkACLItem, subnet string) string {
	for _, a := range acls {
		for _, assoc := range a.Associations {
			if assoc.SubnetID == subnet {
				return assoc.ID
			}
		}
	}
	return ""
}

// cfnDeleteSubnetNetworkACLAssociation moves the subnet back to its VPC's default network ACL
// through ReplaceNetworkAclAssociation, which is what deleting the association means: a subnet is
// always associated with exactly one ACL, and "By default when you create a subnet, it's
// automatically associated with the default network ACL" (API_ReplaceNetworkAclAssociation).
//
// It acts only while the subnet still holds the association this resource made. An association ID
// no ACL reports is gone — the subnet was deleted, or something has re-associated it since, as the
// replacement of this resource does before this delete runs (see the file comment) — and a subnet
// already on its default ACL has nothing to undo. Both complete without a call.
func cfnDeleteSubnetNetworkACLAssociation(
	ctx context.Context, d *StackDeployer, dr DeployedResource, _ map[string]interface{}, _ *cfnContext, streamID string,
) *CFNResourceDeletion {
	if dr.PhysicalID == "" {
		return nil
	}
	failed := func(err error) *CFNResourceDeletion {
		return &CFNResourceDeletion{LogicalID: dr.LogicalID, Type: dr.Type, Status: cfnDeleteFailed, Reason: err.Error()}
	}
	var cost float64
	holders, err := d.cfnDescribeNetworkACLs(ctx, streamID, &cost, "association.association-id", dr.PhysicalID)
	if err != nil {
		return failed(err)
	}
	if len(holders) == 0 || holders[0].Default {
		return nil
	}
	defaults, err := d.cfnDescribeNetworkACLs(ctx, streamID, &cost, "vpc-id", holders[0].VpcID, "default", "true")
	if err != nil {
		return failed(err)
	}
	if len(defaults) == 0 {
		return nil
	}
	return d.dispatchResourceDelete(ctx, dr, &AWSRequest{Service: "ec2", Operation: "ReplaceNetworkAclAssociation",
		Headers: map[string]string{}, Params: map[string]string{
			"Action": "ReplaceNetworkAclAssociation", "AssociationId": dr.PhysicalID, "NetworkAclId": defaults[0].ID,
		}}, streamID)
}

// ----- AWS::EC2::DHCPOptions ---------------------------------------------------------------------

// cfnDHCPOptionProperties maps each AWS::EC2::DHCPOptions property to the CreateDhcpOptions option
// key it sets, in the order the request carries them: domain-name first, then domain-name-servers,
// as DescribeDhcpOptions' sample renders a set.
var cfnDHCPOptionProperties = []struct{ prop, key string }{
	{"DomainName", "domain-name"},
	{"DomainNameServers", "domain-name-servers"},
	{"NtpServers", "ntp-servers"},
	{"NetbiosNameServers", "netbios-name-servers"},
	{"NetbiosNodeType", "netbios-node-type"},
	{"Ipv6AddressPreferredLeaseTime", "ipv6-address-preferred-lease-time"},
}

// deployEC2DHCPOptions creates a DHCP option set through CreateDhcpOptions, one DhcpConfiguration
// per declared property, tagged with the declaration's Tags. Ref and Fn::GetAtt DhcpOptionsId
// answer the dopt- ID, the physical ID. The page's rule that one of DomainNameServers,
// NetbiosNameServers or NtpServers be declared is not checked: no source publishes CloudFormation's
// refusal, and CreateDhcpOptions refuses a set with no option at all.
func (d *StackDeployer) deployEC2DHCPOptions(
	ctx context.Context, logicalID string, props map[string]interface{}, streamID string, cctx *cfnContext,
) (DeployedResource, float64, error) {
	params := map[string]string{"Action": "CreateDhcpOptions"}
	n := 0
	for _, opt := range cfnDHCPOptionProperties {
		var values []string
		switch v := cfnResolveStructured(props[opt.prop], cctx).(type) {
		case nil:
		case []interface{}:
			for _, item := range v {
				if s := cfnScalarString(item); s != "" {
					values = append(values, s)
				}
			}
		default:
			if s := cfnScalarString(v); s != "" {
				values = []string{s}
			}
		}
		if len(values) == 0 {
			continue
		}
		n++
		prefix := "DhcpConfiguration." + strconv.Itoa(n) + "."
		params[prefix+"Key"] = opt.key
		for i, v := range values {
			params[prefix+"Value."+strconv.Itoa(i+1)] = v
		}
	}
	cfnEC2TagSpecification(params, props, "dhcp-options", cctx)
	resp, cost, err := d.dispatch(ctx, &AWSRequest{Service: "ec2", Operation: "CreateDhcpOptions",
		Params: params, Headers: map[string]string{}}, streamID)
	dr := DeployedResource{LogicalID: logicalID, Type: "AWS::EC2::DHCPOptions"}
	if err != nil {
		dr.Error = err.Error()
		return dr, cost, nil //nolint:nilerr // A refused call is reported on the resource.
	}
	dr.PhysicalID = extractXMLField(resp.Body, "dhcpOptionsId")
	return dr, cost, nil
}

// ----- AWS::EC2::VPCDHCPOptionsAssociation -------------------------------------------------------

// deployEC2VPCDHCPOptionsAssociation associates a DHCP option set with a VPC through
// AssociateDhcpOptions. DhcpOptionsId may be "default", "to associate no DHCP options with the
// VPC".
//
// The physical ID is "{DhcpOptionsId}|{VpcId}": the registry schema's primary identifier is the
// pair, and the page says only that Ref returns "the ID of the DHCP options association", so the
// separator is substrate's own. The type publishes no Fn::GetAtt attribute.
func (d *StackDeployer) deployEC2VPCDHCPOptionsAssociation(
	ctx context.Context, logicalID string, props map[string]interface{}, streamID string, cctx *cfnContext,
) (DeployedResource, float64, error) {
	set := resolveStringProp(props, "DhcpOptionsId", "", cctx)
	vpc := resolveStringProp(props, "VpcId", "", cctx)
	dr := DeployedResource{LogicalID: logicalID, Type: "AWS::EC2::VPCDHCPOptionsAssociation"}
	var cost float64
	if err := d.cfnUpdateDispatch(ctx, &AWSRequest{Service: "ec2", Operation: "AssociateDhcpOptions",
		Headers: map[string]string{}, Params: map[string]string{
			"Action": "AssociateDhcpOptions", "DhcpOptionsId": set, "VpcId": vpc,
		}}, streamID, &cost); err != nil {
		dr.Error = err.Error()
		return dr, cost, nil //nolint:nilerr // A refused call is reported on the resource.
	}
	dr.PhysicalID = set + "|" + vpc
	return dr, cost, nil
}

// cfnDeleteVPCDHCPOptionsAssociation associates the VPC with no DHCP option set through
// AssociateDhcpOptions with DhcpOptionsId "default", the only delete the type's handler is
// permitted (its registry schema grants delete ec2:AssociateDhcpOptions alone).
//
// It acts only while the VPC still uses the set this resource associated. A VPC that is gone, or
// that something has since associated with another set — as this resource's replacement does
// before this delete runs (see the file comment) — completes without a call. The VPC's set is read
// from EC2's record rather than through DescribeVpcs, because the handler is granted no read on
// delete, so a stack role without ec2:DescribeVpcs can still delete the stack.
func cfnDeleteVPCDHCPOptionsAssociation(
	ctx context.Context, d *StackDeployer, dr DeployedResource, _ map[string]interface{}, cctx *cfnContext, streamID string,
) *CFNResourceDeletion {
	set, vpcID, ok := strings.Cut(dr.PhysicalID, "|")
	if !ok || d.state == nil {
		return nil
	}
	data, err := d.state.Get(ctx, ec2Namespace, "vpc:"+cctx.accountID+"/"+cctx.region+"/"+vpcID)
	if err != nil {
		return &CFNResourceDeletion{LogicalID: dr.LogicalID, Type: dr.Type, Status: cfnDeleteFailed,
			Reason: fmt.Sprintf("read VPC %s: %v", vpcID, err)}
	}
	if data == nil {
		return nil
	}
	var vpc EC2VPC
	if err := json.Unmarshal(data, &vpc); err != nil {
		return &CFNResourceDeletion{LogicalID: dr.LogicalID, Type: dr.Type, Status: cfnDeleteFailed,
			Reason: fmt.Sprintf("decode VPC %s: %v", vpcID, err)}
	}
	if ec2VPCDHCPOptionsID(vpc) != set {
		return nil
	}
	return d.dispatchResourceDelete(ctx, dr, &AWSRequest{Service: "ec2", Operation: "AssociateDhcpOptions",
		Headers: map[string]string{}, Params: map[string]string{
			"Action": "AssociateDhcpOptions", "DhcpOptionsId": ec2NoDHCPOptions, "VpcId": vpcID,
		}}, streamID)
}

// ----- AWS::EC2::FlowLog -------------------------------------------------------------------------

// cfnFlowLogProperties are the AWS::EC2::FlowLog string properties that are CreateFlowLogs
// parameters of the same name.
var cfnFlowLogProperties = []string{
	"ResourceType", "TrafficType", "LogDestinationType", "LogDestination", "LogGroupName",
	"DeliverLogsPermissionArn", "DeliverCrossAccountRole", "LogFormat", "MaxAggregationInterval",
}

// deployEC2FlowLog creates a flow log through CreateFlowLogs for the one resource ResourceId names,
// sent as the request's ResourceId.1, tagged with the declaration's Tags. DestinationOptions'
// three members are forwarded. TagFieldSpecifications is not: EC2's flow log records no tag-field
// configuration, so there is nothing for it to set.
//
// CreateFlowLogs answers a flow log it would not create — FlowLogAlreadyExists, for a resource
// already holding one with the same configuration — as an Unsuccessful item in a 200 response,
// not as an error, so the item's code and message fail the resource. Ref and Fn::GetAtt Id answer
// the fl- ID, the physical ID.
func (d *StackDeployer) deployEC2FlowLog(
	ctx context.Context, logicalID string, props map[string]interface{}, streamID string, cctx *cfnContext,
) (DeployedResource, float64, error) {
	params := map[string]string{"Action": "CreateFlowLogs", "ResourceId.1": resolveStringProp(props, "ResourceId", "", cctx)}
	for _, name := range cfnFlowLogProperties {
		if v := cfnScalarProp(props[name], cctx); v != "" {
			params[name] = v
		}
	}
	if opts, ok := cfnResolveStructured(props["DestinationOptions"], cctx).(map[string]interface{}); ok {
		for _, member := range []string{"FileFormat", "HiveCompatiblePartitions", "PerHourPartition"} {
			if v := cfnScalarString(opts[member]); v != "" {
				params["DestinationOptions."+member] = v
			}
		}
	}
	cfnEC2TagSpecification(params, props, "vpc-flow-log", cctx)
	resp, cost, err := d.dispatch(ctx, &AWSRequest{Service: "ec2", Operation: "CreateFlowLogs",
		Params: params, Headers: map[string]string{}}, streamID)
	dr := DeployedResource{LogicalID: logicalID, Type: "AWS::EC2::FlowLog"}
	if err != nil {
		dr.Error = err.Error()
		return dr, cost, nil //nolint:nilerr // A refused call is reported on the resource.
	}
	var doc struct {
		Unsuccessful []struct {
			Code    string `xml:"error>code"`
			Message string `xml:"error>message"`
		} `xml:"unsuccessful>item"`
		FlowLogIDs []string `xml:"flowLogIdSet>item"`
	}
	if err := xml.Unmarshal(resp.Body, &doc); err != nil {
		return DeployedResource{}, cost, fmt.Errorf("cfn decode CreateFlowLogs: %w", err)
	}
	switch {
	case len(doc.Unsuccessful) > 0:
		dr.Error = doc.Unsuccessful[0].Code + ": " + doc.Unsuccessful[0].Message
	case len(doc.FlowLogIDs) > 0:
		dr.PhysicalID = doc.FlowLogIDs[0]
	}
	return dr, cost, nil
}

// cfnFlowLogDeleter deletes the flow log through DeleteFlowLogs, whose FlowLogId is a list.
func cfnFlowLogDeleter(_ *StackDeployer, dr DeployedResource, _ map[string]interface{}, _ *cfnContext) *AWSRequest {
	return &AWSRequest{Service: "ec2", Operation: "DeleteFlowLogs", Headers: map[string]string{},
		Params: map[string]string{"Action": "DeleteFlowLogs", "FlowLogId.1": dr.PhysicalID}}
}
