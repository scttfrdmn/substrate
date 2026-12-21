package emulator

import (
	"context"
	"crypto/sha256"
	"encoding/base32"
	"encoding/json"
	"encoding/xml"
	"fmt"
	"math/big"
	"net/http"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"
)

// VPC endpoints, gateway and interface (#1718): CreateVpcEndpoint, DescribeVpcEndpoints,
// ModifyVpcEndpoint and DeleteVpcEndpoints.
//
// An endpoint is stored under vpce:{account}/{region}/{vpce-id} as an [EC2VpcEndpoint]. What it
// reports is what an API call can observe of it, per the scope rule in CLAUDE.md; no traffic
// flows through it.
//
// # Gateway endpoints
//
// A gateway endpoint for Amazon S3 or DynamoDB is a route: the PrivateLink guide's "Gateway
// endpoints" describes it as a target in each associated route table, for the destination prefix
// list of the service. Associating a route table — RouteTableId.N at create, AddRouteTableId.N at
// ModifyVpcEndpoint — writes the route {destinationPrefixListId: the service's pl-,
// gatewayId: the vpce- ID, state active, origin CreateRoute} into the table, and disassociating
// it, or deleting the endpoint, removes the route. A table already routing that prefix list
// elsewhere refuses the association with RouteAlreadyExists and EC2's observed message
// ([ec2EndpointRouteExistsError]). The prefix lists are the catalog in ec2_prefix_lists.go.
//
// # Interface endpoints
//
// An interface endpoint is one requester-managed network interface per subnet
// (ec2_requester_managed_eni.go), each holding an address from its subnet's allocator, carrying the
// endpoint's security groups — the VPC's default group when the request names none — and in a
// zone of its own: a second subnet in a zone the endpoint already serves is DuplicateSubnetsInSameZone.
// Its DNS entries are derived from its ID and zones, with nothing stored: a regional name
// {vpce-id}-{suffix}.{service base DNS name}, a zonal name per zone, and, with private DNS
// enabled, the service's private DNS name ([ec2VpcEndpointDNSEntries]).
//
// Private DNS is on by default for an interface endpoint: the page publishes no default, and the
// AWS CLI reference's create-vpc-endpoint example creates an interface endpoint without the flag
// and is answered "PrivateDnsEnabled": true. Enabling it needs the VPC's enableDnsSupport and
// enableDnsHostnames, and a second endpoint in the VPC claiming the same private DNS name is
// refused; both refusals carry EC2's observed messages ([ec2PrivateDNSAttributesError],
// [ec2PrivateDNSConflictError]).
//
// # Lifecycle
//
// The record holds the settled state, available once created and deleted once deleted, and a
// seeded progression governs what an observation reports (ec2_vpc_endpoint_control.go). Unseeded,
// an endpoint is available from its CreateVpcEndpoint answer. DeleteVpcEndpoints removes the
// endpoint's routes and interfaces at once and leaves the record deleted; DescribeVpcEndpoints
// reports it deleting for a seeded count of observations and then deleted, and removes the record
// on the observation that reports deleted, so the next one is InvalidVpcEndpointId.NotFound. That
// is the sequence the Terraform AWS provider's waitVPCEndpointDeleted polls through (pending
// deleting and deleted, target gone).
//
// # Locks
//
// Every write holds [EC2Plugin.sgMu], which guards a route table's read-modify-write, and takes
// [EC2Plugin.addrMu] after it when it changes an interface. A tag write naming a vpce- ID takes
// sgMu too ([ec2TagWriteTakesSGMu]).
//
// # Not modeled
//
// Gateway Load Balancer, Resource, Service network and Tunnel endpoints, endpoint services a
// provider publishes and their connection acceptance, cross-Region endpoints (ServiceRegion), and
// IPv6 address types. Each is refused with Unsupported, the client-error table's "The specified
// request is unsupported.", and a message of substrate's own.

// ec2VpcEndpointKey is the state key of a VPC endpoint.
func ec2VpcEndpointKey(accountID, region, id string) string {
	return ec2StatePrefix("vpce", accountID, region) + id
}

// ec2VpcEndpointIDKind is the vpce- family, with both codes and the noun from the client-error
// table: InvalidVpcEndpointId.Malformed and InvalidVpcEndpointId.NotFound ("The specified VPC
// endpoint does not exist.").
var ec2VpcEndpointIDKind = ec2IDKind{
	Prefix: "vpce-", NotFound: "InvalidVpcEndpointId.NotFound",
	Malformed: "InvalidVpcEndpointId.Malformed", Noun: "VPC endpoint",
}

// ec2ClientTokenKindVpcEndpoint is the [ec2ClientToken] kind CreateVpcEndpoint's tokens use.
const ec2ClientTokenKindVpcEndpoint = "vpce"

// Endpoint types substrate models.
const (
	ec2VpcEndpointGateway   = "Gateway"
	ec2VpcEndpointInterface = "Interface"
)

// The settled states an endpoint record holds. VpcEndpoint.state renders in lower camel case on the
// wire, as every published sample shows it (`<state>available</state>`), although the API model
// spells the enumeration capitalized.
const (
	ec2VpcEndpointAvailable = "available"
	ec2VpcEndpointDeleting  = "deleting"
	ec2VpcEndpointDeleted   = "deleted"
)

// ec2VpcEndpointTimeFormat is how creationTimestamp renders: the samples show millisecond
// precision, "2017-09-05T17:55:27.583Z".
const ec2VpcEndpointTimeFormat = "2006-01-02T15:04:05.000Z"

// ec2DefaultVpcEndpointPolicy is the policy an endpoint created without PolicyDocument carries,
// "a default policy that allows full access to the service", as the DescribeVpcEndpoints sample
// renders it.
const ec2DefaultVpcEndpointPolicy = `{"Version":"2008-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"*","Resource":"*"}]}`

// ec2VpcEndpointPublicZoneUSEast1 is the hosted zone of us-east-1's vpce.amazonaws.com names, from
// AWS's CreateVpcEndpoint and DescribeVpcEndpoints samples. Other Regions' are derived
// ([ec2VpcEndpointPublicZone]).
const ec2VpcEndpointPublicZoneUSEast1 = "Z7HUB22UULQXV"

// EC2VpcEndpoint is a stored VPC endpoint.
type EC2VpcEndpoint struct {
	// VpcEndpointID is the vpce- ID.
	VpcEndpointID string `json:"vpc_endpoint_id"`

	// VpcEndpointType is Gateway or Interface.
	VpcEndpointType string `json:"vpc_endpoint_type"`

	// VPCID is the endpoint's VPC.
	VPCID string `json:"vpc_id"`

	// ServiceName is the service, com.amazonaws.{region}.{service}.
	ServiceName string `json:"service_name"`

	// State is the settled state: available, or deleted once DeleteVpcEndpoints has run.
	State string `json:"state"`

	// PolicyDocument is the endpoint policy.
	PolicyDocument string `json:"policy_document"`

	// RouteTableIDs are a gateway endpoint's route tables.
	RouteTableIDs []string `json:"route_table_ids,omitempty"`

	// Interfaces are an interface endpoint's network interfaces, one per subnet, in the order the
	// subnets were added.
	Interfaces []EC2VpcEndpointInterface `json:"interfaces,omitempty"`

	// SecurityGroupIDs are an interface endpoint's security groups.
	SecurityGroupIDs []string `json:"security_group_ids,omitempty"`

	// PrivateDNSEnabled reports whether the endpoint's private DNS name is enabled.
	PrivateDNSEnabled bool `json:"private_dns_enabled"`

	// IPAddressType is ipv4.
	IPAddressType string `json:"ip_address_type"`

	// DNSRecordIPType is an interface endpoint's DNS record type, ipv4 or service-defined.
	DNSRecordIPType string `json:"dns_record_ip_type,omitempty"`

	// CreationTimestamp is when the endpoint was created, on the simulated clock, as AWS renders it.
	CreationTimestamp string `json:"creation_timestamp"`

	// Tags holds key-value metadata tags.
	Tags []EC2Tag `json:"tags,omitempty"`
}

// EC2VpcEndpointInterface is one of an interface endpoint's network interfaces.
type EC2VpcEndpointInterface struct {
	// SubnetID is the subnet the interface is in.
	SubnetID string `json:"subnet_id"`

	// AvailabilityZone is the subnet's zone.
	AvailabilityZone string `json:"availability_zone"`

	// NetworkInterfaceID is the requester-managed interface.
	NetworkInterfaceID string `json:"network_interface_id"`
}

// subnetIDs lists the endpoint's subnets.
func (ep EC2VpcEndpoint) subnetIDs() []string {
	out := make([]string, 0, len(ep.Interfaces))
	for _, ifc := range ep.Interfaces {
		out = append(out, ifc.SubnetID)
	}
	return out
}

// interfaceIDs lists the endpoint's network interfaces.
func (ep EC2VpcEndpoint) interfaceIDs() []string {
	out := make([]string, 0, len(ep.Interfaces))
	for _, ifc := range ep.Interfaces {
		out = append(out, ifc.NetworkInterfaceID)
	}
	return out
}

// --- Refusals ---

// ec2VpcEndpointInvalidParameter is InvalidParameter with a message of substrate's own, for a
// combination the pages describe and publish no answer for.
func ec2VpcEndpointInvalidParameter(message string) *AWSError {
	return &AWSError{Code: "InvalidParameter", Message: message, HTTPStatus: http.StatusBadRequest}
}

// ec2VpcEndpointUnsupported refuses what substrate does not model; see the file comment.
func ec2VpcEndpointUnsupported(what string) *AWSError {
	return &AWSError{Code: "Unsupported", Message: what + " is not supported", HTTPStatus: http.StatusBadRequest}
}

// ec2EndpointRouteExistsError refuses associating a route table that already routes the service's
// prefix list, with EC2's observed answer, RouteAlreadyExists "route table rtb-… already has a
// route with destination-prefix-list-id pl-…" (eksctl-io/eksctl#2510).
func ec2EndpointRouteExistsError(rtbID, prefixListID string) *AWSError {
	return &AWSError{
		Code:       "RouteAlreadyExists",
		Message:    "route table " + rtbID + " already has a route with destination-prefix-list-id " + prefixListID,
		HTTPStatus: http.StatusBadRequest,
	}
}

// ec2DuplicateEndpointZoneError refuses a second subnet in a zone the endpoint already serves,
// with EC2's observed answer (terraform-aws-modules/terraform-aws-vpc#451).
func ec2DuplicateEndpointZoneError(subnetID string) *AWSError {
	return &AWSError{
		Code: "DuplicateSubnetsInSameZone",
		Message: "Found another VPC endpoint subnet in the availability zone of " + subnetID +
			". VPC endpoint subnets should be in different availability zones supported by the VPC endpoint service.",
		HTTPStatus: http.StatusBadRequest,
	}
}

// ec2PrivateDNSAttributesError refuses private DNS in a VPC without both DNS attributes, with EC2's
// observed answer (hashicorp/terraform-provider-aws#37694); the page states the requirement.
func ec2PrivateDNSAttributesError(vpcID string) *AWSError {
	return ec2VpcEndpointInvalidParameter("Enabling private DNS requires both enableDnsSupport and enableDnsHostnames VPC attributes set to true for " + vpcID)
}

// ec2PrivateDNSConflictError refuses private DNS for a name another endpoint in the VPC already
// claims, with EC2's observed answer (hashicorp/terraform-provider-aws#17269).
func ec2PrivateDNSConflictError(name, vpcID string) *AWSError {
	return ec2VpcEndpointInvalidParameter("private-dns-enabled cannot be set because there is already a conflicting DNS domain for " +
		name + " in the VPC " + vpcID)
}

// ec2VpcEndpointNotFoundItem is the unsuccessful item DeleteVpcEndpoints reports for an ID naming
// no endpoint: InvalidVpcEndpoint.NotFound, with the client-error table's gloss as its message.
// The Terraform AWS provider reads that code there as an endpoint already gone.
func ec2VpcEndpointNotFoundItem(id string) ec2FlowLogUnsuccessfulItem {
	return ec2FlowLogUnsuccessfulItem{
		Code: "InvalidVpcEndpoint.NotFound", Message: "The specified VPC endpoint does not exist.", ResourceID: id,
	}
}

// --- Reading ---

// loadVpcEndpoint reads one endpoint, reporting whether it exists.
func (p *EC2Plugin) loadVpcEndpoint(ctx context.Context, reqCtx *RequestContext, id string) (EC2VpcEndpoint, bool, error) {
	var ep EC2VpcEndpoint
	data, err := p.state.Get(ctx, ec2Namespace, ec2VpcEndpointKey(reqCtx.AccountID, reqCtx.Region, id))
	if err != nil {
		return ep, false, fmt.Errorf("ec2 get VPC endpoint %s: %w", id, err)
	}
	if data == nil {
		return ep, false, nil
	}
	if err := json.Unmarshal(data, &ep); err != nil {
		return ep, false, fmt.Errorf("ec2 unmarshal VPC endpoint %s: %w", id, err)
	}
	return ep, true, nil
}

// requireLiveVpcEndpoint reads the endpoint a request names in param, answering MissingParameter,
// Malformed or NotFound; a deleted endpoint is NotFound.
func (p *EC2Plugin) requireLiveVpcEndpoint(ctx context.Context, reqCtx *RequestContext, param, id string) (EC2VpcEndpoint, error) {
	if id == "" {
		return EC2VpcEndpoint{}, ec2MissingParameter(param)
	}
	if !ec2VpcEndpointIDKind.wellFormed(id) {
		return EC2VpcEndpoint{}, ec2VpcEndpointIDKind.malformedError(id)
	}
	ep, found, err := p.loadVpcEndpoint(ctx, reqCtx, id)
	if err != nil {
		return ep, err
	}
	if !found || ep.State == ec2VpcEndpointDeleted {
		return ep, ec2VpcEndpointIDKind.notFoundError(id)
	}
	return ep, nil
}

// loadVpcEndpoints returns the account and Region's endpoints, ordered by ID.
func (p *EC2Plugin) loadVpcEndpoints(ctx context.Context, reqCtx *RequestContext) ([]EC2VpcEndpoint, error) {
	var out []EC2VpcEndpoint
	if err := ec2ScanRecords(ctx, p.state, ec2StatePrefix("vpce", reqCtx.AccountID, reqCtx.Region), func(_ string, ep EC2VpcEndpoint) {
		out = append(out, ep)
	}); err != nil {
		return nil, fmt.Errorf("ec2 VPC endpoints: %w", err)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].VpcEndpointID < out[j].VpcEndpointID })
	return out, nil
}

// ec2LoadSubnet reads one subnet, reporting whether it exists.
func (p *EC2Plugin) ec2LoadSubnet(ctx context.Context, reqCtx *RequestContext, id string) (EC2Subnet, bool, error) {
	var subnet EC2Subnet
	data, err := p.state.Get(ctx, ec2Namespace, "subnet:"+reqCtx.AccountID+"/"+reqCtx.Region+"/"+id)
	if err != nil {
		return subnet, false, fmt.Errorf("ec2 get subnet %s: %w", id, err)
	}
	if data == nil {
		return subnet, false, nil
	}
	if err := json.Unmarshal(data, &subnet); err != nil {
		return subnet, false, fmt.Errorf("ec2 unmarshal subnet %s: %w", id, err)
	}
	return subnet, true, nil
}

// --- Parsing ---

// ec2ParseOptionalBool reads a boolean parameter, reporting whether the request carried it.
func ec2ParseOptionalBool(params map[string]string, name string) (value, set bool, awsErr *AWSError) {
	raw, ok := params[name]
	if !ok || raw == "" {
		return false, false, nil
	}
	v, err := strconv.ParseBool(raw)
	if err != nil {
		return false, false, ec2InvalidParameterValue(name, raw, "It must be true or false.")
	}
	return v, true, nil
}

// ec2ParseEndpointPolicy reads PolicyDocument, which "must be in valid JSON format". A document
// that does not parse is InvalidParameterValue, whose message is substrate's own.
func ec2ParseEndpointPolicy(params map[string]string) (string, *AWSError) {
	doc := params["PolicyDocument"]
	if doc == "" {
		return "", nil
	}
	if !json.Valid([]byte(doc)) {
		return "", ec2InvalidParameterValue("PolicyDocument", doc, "The policy must be in valid JSON format.")
	}
	return doc, nil
}

// ec2ParseEndpointAddressing reads IpAddressType and DnsOptions.DnsRecordIpType, refusing the IPv6
// values substrate does not model. Empty results mean the request carried neither.
func ec2ParseEndpointAddressing(params map[string]string) (ipType, dnsType string, awsErr *AWSError) {
	switch ipType = params["IpAddressType"]; ipType {
	case "", "ipv4":
	case "dualstack", "ipv6":
		return "", "", ec2VpcEndpointUnsupported("An " + ipType + " VPC endpoint")
	default:
		return "", "", ec2InvalidParameterValue("IpAddressType", ipType, "It must be ipv4, dualstack or ipv6.")
	}
	switch dnsType = params["DnsOptions.DnsRecordIpType"]; dnsType {
	case "", "ipv4", "service-defined":
	case "dualstack", "ipv6":
		return "", "", ec2VpcEndpointUnsupported("A " + dnsType + " DNS record type")
	default:
		return "", "", ec2InvalidParameterValue("DnsOptions.DnsRecordIpType", dnsType,
			"It must be ipv4, dualstack, ipv6 or service-defined.")
	}
	return ipType, dnsType, nil
}

// ec2EndpointSubnetAddresses reads SubnetConfiguration.N: the IPv4 address each subnet's interface
// is to hold, keyed by subnet.
func ec2EndpointSubnetAddresses(params map[string]string) map[string]string {
	out := map[string]string{}
	for n := 1; ; n++ {
		subnetID, ok := params[fmt.Sprintf("SubnetConfiguration.%d.SubnetId", n)]
		if !ok {
			return out
		}
		if addr := params[fmt.Sprintf("SubnetConfiguration.%d.Ipv4", n)]; subnetID != "" && addr != "" {
			out[subnetID] = addr
		}
	}
}

// ec2UniqueStrings returns ids with repeats removed, in first-seen order.
func ec2UniqueStrings(ids []string) []string {
	var out []string
	for _, id := range ids {
		if !slices.Contains(out, id) {
			out = append(out, id)
		}
	}
	return out
}

// --- Checks ---

// checkEndpointRouteTables resolves the route tables a gateway endpoint is to be associated with:
// each must exist and be in vpcID, and none may already route the service's prefix list. It returns
// the tables, read under sgMu.
func (p *EC2Plugin) checkEndpointRouteTables(ctx context.Context, reqCtx *RequestContext, ids []string, vpcID, prefixListID string) ([]EC2RouteTable, error) {
	out := make([]EC2RouteTable, 0, len(ids))
	for _, id := range ids {
		rtb, found, err := p.loadRouteTable(ctx, ec2RouteTableKey(reqCtx.AccountID, reqCtx.Region, id))
		if err != nil {
			return nil, fmt.Errorf("ec2 VPC endpoint route table: %w", err)
		}
		if reqErr := ec2RequireResource(ec2RouteTableIDKind, id, found); reqErr != nil {
			return nil, reqErr
		}
		if rtb.VPCID != vpcID {
			return nil, ec2VpcEndpointInvalidParameter("The route table " + id + " is not in the endpoint's VPC " + vpcID + ".")
		}
		for _, r := range rtb.Routes {
			if r.DestinationPrefixListID == prefixListID {
				return nil, ec2EndpointRouteExistsError(id, prefixListID)
			}
		}
		out = append(out, rtb)
	}
	return out, nil
}

// checkEndpointSubnets resolves the subnets an interface endpoint is to serve: each must exist and
// be in vpcID, and no two — counting the zones in held — may share a zone.
func (p *EC2Plugin) checkEndpointSubnets(ctx context.Context, reqCtx *RequestContext, ids []string, vpcID string, held []string) ([]EC2Subnet, error) {
	zones := append([]string(nil), held...)
	out := make([]EC2Subnet, 0, len(ids))
	for _, id := range ids {
		subnet, found, err := p.ec2LoadSubnet(ctx, reqCtx, id)
		if err != nil {
			return nil, err
		}
		if reqErr := ec2RequireResource(ec2SubnetIDKind, id, found); reqErr != nil {
			return nil, reqErr
		}
		if subnet.VPCID != vpcID {
			return nil, ec2VpcEndpointInvalidParameter("The subnet " + id + " is not in the endpoint's VPC " + vpcID + ".")
		}
		if slices.Contains(zones, subnet.AvailabilityZone) {
			return nil, ec2DuplicateEndpointZoneError(id)
		}
		zones = append(zones, subnet.AvailabilityZone)
		out = append(out, subnet)
	}
	return out, nil
}

// checkPrivateDNS refuses enabling private DNS for an interface endpoint to spec in vpc when the
// VPC lacks a DNS attribute, or when another endpoint in it (not self) already claims the name.
func (p *EC2Plugin) checkPrivateDNS(ctx context.Context, reqCtx *RequestContext, vpc EC2VPC, spec ec2EndpointServiceSpec, self string) error {
	if !vpc.EnableDNSSupport || !vpc.EnableDNSHostnames {
		return ec2PrivateDNSAttributesError(vpc.VPCID)
	}
	name := spec.privateDNSName(reqCtx.Region)
	if name == "" {
		return nil
	}
	all, err := p.loadVpcEndpoints(ctx, reqCtx)
	if err != nil {
		return err
	}
	for _, other := range all {
		if other.VpcEndpointID != self && other.VPCID == vpc.VPCID && other.State != ec2VpcEndpointDeleted &&
			other.VpcEndpointType == ec2VpcEndpointInterface && other.PrivateDNSEnabled && other.ServiceName == ec2AWSServiceName(reqCtx.Region, spec.service) {
			return ec2PrivateDNSConflictError(name, vpc.VPCID)
		}
	}
	return nil
}

// --- Writing ---
//
// Every write goes through the request's [ec2WriteJournal], after every check has run; see that
// type for the order.

// addEndpointRoute writes the gateway endpoint's route to its prefix list into rtb.
func (p *EC2Plugin) addEndpointRoute(j *ec2WriteJournal, rtb EC2RouteTable, vpceID, prefixListID string) error {
	rtb.Routes = append(rtb.Routes, EC2Route{
		DestinationPrefixListID: prefixListID,
		GatewayID:               vpceID,
		State:                   ec2RouteActive,
		Origin:                  ec2RouteOriginCreateRoute,
	})
	if err := j.put(ec2RouteTableKey(rtb.AccountID, rtb.Region, rtb.RouteTableID), rtb); err != nil {
		return fmt.Errorf("ec2 VPC endpoint route: %w", err)
	}
	return nil
}

// removeEndpointRoute removes the gateway endpoint's route from the route table rtbID names. A
// table that no longer exists, or no longer holds the route, has nothing to remove.
func (p *EC2Plugin) removeEndpointRoute(ctx context.Context, j *ec2WriteJournal, reqCtx *RequestContext, rtbID, vpceID string) error {
	key := ec2RouteTableKey(reqCtx.AccountID, reqCtx.Region, rtbID)
	rtb, found, err := p.loadRouteTable(ctx, key)
	if err != nil {
		return fmt.Errorf("ec2 VPC endpoint route removal: %w", err)
	}
	if !found {
		return nil
	}
	kept := make([]EC2Route, 0, len(rtb.Routes))
	for _, r := range rtb.Routes {
		if r.GatewayID != vpceID {
			kept = append(kept, r)
		}
	}
	if len(kept) == len(rtb.Routes) {
		return nil
	}
	rtb.Routes = kept
	if err := j.put(key, rtb); err != nil {
		return fmt.Errorf("ec2 VPC endpoint route removal: %w", err)
	}
	return nil
}

// ec2PlannedEndpointInterface is an interface an endpoint request is to create: its address allocated in
// the request's address transaction and its IDs drawn, with nothing yet written.
type ec2PlannedEndpointInterface struct {
	ifc EC2VpcEndpointInterface
	rec EC2NetworkInterfaceRecord
}

// planEndpointInterface allocates the endpoint's interface in subnet an address — explicit when
// the request named one for the subnet — and draws its IDs from the interface side stream
// ([ec2InterfaceStream]). An allocation refusal is returned before anything is written.
func (p *EC2Plugin) planEndpointInterface(
	reqCtx *RequestContext, txn *ec2AddrTxn, ep EC2VpcEndpoint, subnet EC2Subnet, explicit string,
) (ec2PlannedEndpointInterface, error) {
	addr, err := txn.allocate(subnet, explicit, "")
	if err != nil {
		return ec2PlannedEndpointInterface{}, err
	}
	ids := reqCtx.IDs.Stream(ec2InterfaceStream)
	eniID := generateENIID(ids)
	attachmentID := generateManagedAttachmentID(ids)
	txn.setHolder(subnet.SubnetID, addr, eniID)
	rec := ec2RequesterManagedInterface(reqCtx, subnet, eniID, attachmentID, addr, p.tc.Now().UTC().Format(time.RFC3339))
	rec.Description = "VPC Endpoint Interface " + ep.VpcEndpointID
	rec.InterfaceType = ec2InterfaceTypeVpcEndpoint
	rec.SecurityGroupIDs = ep.SecurityGroupIDs
	rec.RequesterID = ec2VpcEndpointRequesterID
	return ec2PlannedEndpointInterface{
		ifc: EC2VpcEndpointInterface{SubnetID: subnet.SubnetID, AvailabilityZone: subnet.AvailabilityZone, NetworkInterfaceID: eniID},
		rec: rec,
	}, nil
}

// writeEndpointInterface stores a planned interface.
func (p *EC2Plugin) writeEndpointInterface(j *ec2WriteJournal, planned ec2PlannedEndpointInterface) error {
	rec := planned.rec
	if err := j.put(ec2ENIKey(rec.AccountID, rec.Region, rec.NetworkInterfaceID), rec); err != nil {
		return fmt.Errorf("ec2 VPC endpoint network interface: %w", err)
	}
	return nil
}

// planEndpointInterfaceRemoval releases the addresses of one of the endpoint's interfaces in the
// request's address transaction and returns the key of its record, for the write phase to delete;
// an interface no longer stored has no key.
func (p *EC2Plugin) planEndpointInterfaceRemoval(reqCtx *RequestContext, txn *ec2AddrTxn, ifc EC2VpcEndpointInterface) (string, error) {
	rec, found, err := p.loadNetworkInterface(context.Background(), reqCtx.AccountID, reqCtx.Region, ifc.NetworkInterfaceID)
	if err != nil {
		return "", err
	}
	if !found {
		return "", nil
	}
	if err := txn.release(rec.SubnetID, rec.addresses(), rec.NetworkInterfaceID); err != nil {
		return "", err
	}
	return ec2ENIKey(reqCtx.AccountID, reqCtx.Region, rec.NetworkInterfaceID), nil
}

// deleteEndpointInterfaces deletes the interface records keys names; an empty key is skipped.
func (p *EC2Plugin) deleteEndpointInterfaces(j *ec2WriteJournal, keys []string) error {
	for _, key := range keys {
		if key == "" {
			continue
		}
		if err := j.del(key); err != nil {
			return fmt.Errorf("ec2 VPC endpoint network interface removal: %w", err)
		}
	}
	return nil
}

// setEndpointInterfaceGroups gives each of interfaces the groups groups.
func (p *EC2Plugin) setEndpointInterfaceGroups(j *ec2WriteJournal, reqCtx *RequestContext, interfaces []EC2VpcEndpointInterface, groups []string) error {
	for _, ifc := range interfaces {
		rec, found, err := p.loadNetworkInterface(j.ctx, reqCtx.AccountID, reqCtx.Region, ifc.NetworkInterfaceID)
		if err != nil {
			return err
		}
		if !found {
			continue
		}
		rec.SecurityGroupIDs = groups
		if err := j.put(ec2ENIKey(rec.AccountID, rec.Region, rec.NetworkInterfaceID), rec); err != nil {
			return fmt.Errorf("ec2 VPC endpoint network interface groups: %w", err)
		}
	}
	return nil
}

// putVpcEndpoint writes one endpoint.
func (p *EC2Plugin) putVpcEndpoint(j *ec2WriteJournal, reqCtx *RequestContext, ep EC2VpcEndpoint) error {
	if err := j.put(ec2VpcEndpointKey(reqCtx.AccountID, reqCtx.Region, ep.VpcEndpointID), ep); err != nil {
		return fmt.Errorf("ec2 VPC endpoint: %w", err)
	}
	return nil
}

// dropEndpointRouteTable removes rtbID from every endpoint associated with it, for a
// DeleteRouteTable about to delete the table. The caller holds [EC2Plugin.sgMu].
//
// No AWS source says whether EC2 refuses deleting a route table a gateway endpoint is associated
// with or drops the association; the Terraform AWS provider's sweepers delete route tables before
// the endpoints using them. Substrate's reading is that the delete succeeds and the endpoint
// stops listing the table, so aws_vpc_endpoint_route_table_association reads the association
// gone rather than holding an ID that names nothing.
func (p *EC2Plugin) dropEndpointRouteTable(ctx context.Context, j *ec2WriteJournal, reqCtx *RequestContext, rtbID string) error {
	endpoints, err := p.loadVpcEndpoints(ctx, reqCtx)
	if err != nil {
		return err
	}
	for _, ep := range endpoints {
		if !slices.Contains(ep.RouteTableIDs, rtbID) {
			continue
		}
		ep.RouteTableIDs = slices.DeleteFunc(slices.Clone(ep.RouteTableIDs), func(id string) bool { return id == rtbID })
		if err := p.putVpcEndpoint(j, reqCtx, ep); err != nil {
			return err
		}
	}
	return nil
}

// refuseEndpointRouteChange refuses a DeleteRoute or ReplaceRoute naming route in rtbID when a
// gateway endpoint owns it. The PrivateLink guide's "Gateway endpoints" says of the routes an
// endpoint adds, "you cannot modify or delete them. To add an endpoint route to a route table,
// associate it with the gateway endpoint. We delete the endpoint route when you disassociate the
// route table from the gateway endpoint or when you delete the gateway endpoint." No source
// publishes the code or message EC2 answers, so both are substrate's own: InvalidParameterValue,
// the code EC2 answers a DeleteRoute naming a table's local route with. A vpce- target that names
// no stored endpoint is a Gateway Load Balancer endpoint's, which CreateRoute stores unresolved
// ([EC2Plugin.resolveRouteTarget]), and is the caller's to change.
func (p *EC2Plugin) refuseEndpointRouteChange(reqCtx *RequestContext, rtbID string, route EC2Route) error {
	if !strings.HasPrefix(route.GatewayID, "vpce-") {
		return nil
	}
	ep, found, err := p.loadVpcEndpoint(context.Background(), reqCtx, route.GatewayID)
	if err != nil {
		return err
	}
	if !found {
		return nil
	}
	return &AWSError{
		Code: "InvalidParameterValue",
		Message: "The route to " + route.DestinationPrefixListID + " in route table " + rtbID + " belongs to VPC endpoint " +
			ep.VpcEndpointID + "; remove the route table from the endpoint with ModifyVpcEndpoint instead.",
		HTTPStatus: http.StatusBadRequest,
	}
}

// --- CreateVpcEndpoint ---

// ec2VpcEndpointCreate is a CreateVpcEndpoint request, read and checked before anything is locked.
type ec2VpcEndpointCreate struct {
	endpointType  string
	vpcID         string
	serviceName   string
	spec          ec2EndpointServiceSpec
	policy        string
	routeTableIDs []string
	subnetIDs     []string
	groupIDs      []string
	addresses     map[string]string
	privateDNS    bool
	ipAddressType string
	dnsRecordType string
	tags          []EC2Tag
}

// ec2ReadVpcEndpointCreate reads and checks the parameters of a CreateVpcEndpoint that need no
// state.
func ec2ReadVpcEndpointCreate(reqCtx *RequestContext, params map[string]string) (ec2VpcEndpointCreate, *AWSError) {
	c := ec2VpcEndpointCreate{
		endpointType:  params["VpcEndpointType"],
		vpcID:         params["VpcId"],
		serviceName:   params["ServiceName"],
		routeTableIDs: ec2UniqueStrings(extractIndexedParams(params, "RouteTableId")),
		subnetIDs:     ec2UniqueStrings(extractIndexedParams(params, "SubnetId")),
		groupIDs:      ec2UniqueStrings(extractIndexedParams(params, "SecurityGroupId")),
		addresses:     ec2EndpointSubnetAddresses(params),
	}
	switch c.endpointType {
	case "":
		c.endpointType = ec2VpcEndpointGateway
	case ec2VpcEndpointGateway, ec2VpcEndpointInterface:
	case "GatewayLoadBalancer", "Resource", "ServiceNetwork", "Tunnel":
		return c, ec2VpcEndpointUnsupported("A " + c.endpointType + " endpoint")
	default:
		// The client-error table's InvalidVpcEndpointType, with its gloss as the message.
		return c, &AWSError{Code: "InvalidVpcEndpointType", Message: "The specified VPC endpoint type is not valid.", HTTPStatus: http.StatusBadRequest}
	}
	if c.vpcID == "" {
		return c, ec2MissingParameter("VpcId")
	}
	if c.serviceName == "" {
		return c, ec2MissingParameter("ServiceName")
	}
	if r := params["ServiceRegion"]; r != "" && r != reqCtx.Region {
		return c, ec2VpcEndpointUnsupported("A cross-Region VPC endpoint")
	}
	spec, ok := ec2LookupEndpointService(reqCtx.Region, c.serviceName)
	if !ok {
		return c, ec2InvalidServiceNameError(c.serviceName)
	}
	if !spec.offers(c.endpointType) {
		return c, ec2EndpointTypeMismatchError(c.endpointType, spec.types())
	}
	c.spec = spec
	switch c.endpointType {
	case ec2VpcEndpointGateway:
		if len(c.subnetIDs) > 0 || len(c.groupIDs) > 0 || len(c.addresses) > 0 {
			return c, ec2VpcEndpointInvalidParameter("A Gateway endpoint takes no subnets or security groups.")
		}
	default:
		if len(c.routeTableIDs) > 0 {
			return c, ec2VpcEndpointInvalidParameter("An Interface endpoint takes no route tables.")
		}
	}
	policy, awsErr := ec2ParseEndpointPolicy(params)
	if awsErr != nil {
		return c, awsErr
	}
	c.policy = policy
	if c.policy == "" {
		c.policy = ec2DefaultVpcEndpointPolicy
	}
	privateDNS, set, awsErr := ec2ParseOptionalBool(params, "PrivateDnsEnabled")
	if awsErr != nil {
		return c, awsErr
	}
	c.privateDNS = privateDNS
	if !set && c.endpointType == ec2VpcEndpointInterface {
		c.privateDNS = spec.privateDNSName(reqCtx.Region) != ""
	}
	if c.ipAddressType, c.dnsRecordType, awsErr = ec2ParseEndpointAddressing(params); awsErr != nil {
		return c, awsErr
	}
	if c.ipAddressType == "" {
		c.ipAddressType = "ipv4"
	}
	if c.dnsRecordType == "" && c.endpointType == ec2VpcEndpointInterface {
		c.dnsRecordType = "ipv4"
	}
	c.tags = ec2TagSpecificationTags(params, "", "vpc-endpoint")
	if awsErr := ec2CheckTagRules(c.tags); awsErr != nil {
		return c, awsErr
	}
	if awsErr := ec2CheckTagLimit(nil, c.tags); awsErr != nil {
		return c, awsErr
	}
	return c, nil
}

// createVpcEndpoint handles CreateVpcEndpoint; see the file comment for what each type creates.
//
// CreateVpcEndpoint is on EC2's list of actions "idempotent using a client token": a retry with the
// same ClientToken and parameters answers the endpoint the first request created, as it is now, and
// creates nothing; one with other parameters is IdempotentParameterMismatch (ec2_client_token.go).
// The token is echoed as clientToken. A retry whose endpoint has since been deleted is
// InvalidVpcEndpointId.NotFound, substrate's reading, as it is for CreateNetworkInterface.
func (p *EC2Plugin) createVpcEndpoint(reqCtx *RequestContext, req *AWSRequest) (*AWSResponse, error) {
	ctx := context.Background()
	token, awsErr := ec2ReadClientToken(ec2ClientTokenKindVpcEndpoint, req.Params)
	if awsErr != nil {
		return nil, awsErr
	}
	c, awsErr := ec2ReadVpcEndpointCreate(reqCtx, req.Params)
	if awsErr != nil {
		return nil, awsErr
	}
	p.sgMu.Lock()
	defer p.sgMu.Unlock()
	tokenRec, err := p.lookupClientToken(reqCtx, token)
	if err != nil {
		return nil, err
	}
	if tokenRec != nil {
		ep, found, err := p.loadVpcEndpoint(ctx, reqCtx, tokenRec.ResourceID)
		if err != nil {
			return nil, err
		}
		if !found || ep.State == ec2VpcEndpointDeleted {
			return nil, ec2VpcEndpointIDKind.notFoundError(tokenRec.ResourceID)
		}
		return p.createVpcEndpointResponse(reqCtx, ep, token.value)
	}

	vpcData, err := p.state.Get(ctx, ec2Namespace, "vpc:"+reqCtx.AccountID+"/"+reqCtx.Region+"/"+c.vpcID)
	if err != nil {
		return nil, fmt.Errorf("ec2 createVpcEndpoint get VPC: %w", err)
	}
	if reqErr := ec2RequireResource(ec2VPCIDKind, c.vpcID, vpcData != nil); reqErr != nil {
		return nil, reqErr
	}
	var vpc EC2VPC
	if err := json.Unmarshal(vpcData, &vpc); err != nil {
		return nil, fmt.Errorf("ec2 createVpcEndpoint unmarshal VPC: %w", err)
	}
	var (
		tables  []EC2RouteTable
		subnets []EC2Subnet
		pl      ec2PrefixList
	)
	if c.endpointType == ec2VpcEndpointGateway {
		pl, _ = ec2PrefixListForService(reqCtx.Region, c.serviceName)
		if tables, err = p.checkEndpointRouteTables(ctx, reqCtx, c.routeTableIDs, c.vpcID, pl.ID); err != nil {
			return nil, err
		}
	} else {
		if subnets, err = p.checkEndpointSubnets(ctx, reqCtx, c.subnetIDs, c.vpcID, nil); err != nil {
			return nil, err
		}
		if len(c.groupIDs) == 0 {
			if sg := ec2LookupDefaultSecurityGroup(ctx, p.state, reqCtx, c.vpcID); sg != "" {
				c.groupIDs = []string{sg}
			}
		}
		if err := p.ec2CheckSecurityGroups(reqCtx, c.groupIDs, c.vpcID); err != nil {
			return nil, err
		}
		if c.privateDNS {
			if err := p.checkPrivateDNS(ctx, reqCtx, vpc, c.spec, ""); err != nil {
				return nil, err
			}
		}
	}

	ep := EC2VpcEndpoint{
		VpcEndpointID:     "vpce-" + reqCtx.IDs.Hex(8),
		VpcEndpointType:   c.endpointType,
		VPCID:             c.vpcID,
		ServiceName:       c.serviceName,
		State:             ec2VpcEndpointAvailable,
		PolicyDocument:    c.policy,
		RouteTableIDs:     c.routeTableIDs,
		SecurityGroupIDs:  c.groupIDs,
		PrivateDNSEnabled: c.privateDNS,
		IPAddressType:     c.ipAddressType,
		DNSRecordIPType:   c.dnsRecordType,
		CreationTimestamp: p.tc.Now().UTC().Format(ec2VpcEndpointTimeFormat),
		Tags:              c.tags,
	}
	w := ec2VpcEndpointWrites{addRoutes: tables, prefixListID: pl.ID}
	if len(subnets) > 0 {
		// Every interface's address is allocated, and an allocation refusal answered, before
		// anything is written.
		w.txn = p.beginAddrTxn(reqCtx)
		defer w.txn.close()
		for _, subnet := range subnets {
			planned, err := p.planEndpointInterface(reqCtx, w.txn, ep, subnet, c.addresses[subnet.SubnetID])
			if err != nil {
				return nil, err
			}
			w.addENIs = append(w.addENIs, planned)
			ep.Interfaces = append(ep.Interfaces, planned.ifc)
		}
	}
	w.ep = ep
	w.token = token
	j := p.newWriteJournal(ctx)
	if err := p.writeVpcEndpoint(j, reqCtx, w); err != nil {
		return nil, j.fail(err)
	}
	return p.createVpcEndpointResponse(reqCtx, ep, token.value)
}

// ec2VpcEndpointWrites is what a checked endpoint request writes, in the order
// [EC2Plugin.writeVpcEndpoint] writes it. Every address it allocates or releases is already in
// txn, which is nil for a request that changes no interface's address.
type ec2VpcEndpointWrites struct {
	// ep is the endpoint as the request leaves it.
	ep EC2VpcEndpoint

	// removeRoutes names the route tables whose route to the endpoint goes, and addRoutes the
	// tables that gain one, to prefixListID.
	removeRoutes []string
	addRoutes    []EC2RouteTable
	prefixListID string

	// removeENIKeys are the records of the interfaces the request removes, regroup the kept
	// interfaces whose groups change to ep's, and addENIs the interfaces it creates.
	removeENIKeys []string
	regroup       []EC2VpcEndpointInterface
	addENIs       []ec2PlannedEndpointInterface

	// token is a create's ClientToken, the zero value for a request recording none.
	token ec2ClientToken

	txn *ec2AddrTxn
}

// writeVpcEndpoint makes the writes w describes through j: the endpoint's routes, interfaces and
// record, its client token, and the restart of its seeded countdown, which every create, modify
// and delete makes; the address books last.
func (p *EC2Plugin) writeVpcEndpoint(j *ec2WriteJournal, reqCtx *RequestContext, w ec2VpcEndpointWrites) error {
	for _, id := range w.removeRoutes {
		if err := p.removeEndpointRoute(j.ctx, j, reqCtx, id, w.ep.VpcEndpointID); err != nil {
			return err
		}
	}
	for _, rtb := range w.addRoutes {
		if err := p.addEndpointRoute(j, rtb, w.ep.VpcEndpointID, w.prefixListID); err != nil {
			return err
		}
	}
	if err := p.deleteEndpointInterfaces(j, w.removeENIKeys); err != nil {
		return err
	}
	if err := p.setEndpointInterfaceGroups(j, reqCtx, w.regroup, w.ep.SecurityGroupIDs); err != nil {
		return err
	}
	for _, planned := range w.addENIs {
		if err := p.writeEndpointInterface(j, planned); err != nil {
			return err
		}
	}
	if err := p.putVpcEndpoint(j, reqCtx, w.ep); err != nil {
		return err
	}
	if err := j.recordClientToken(reqCtx, w.token, w.ep.VpcEndpointID, nil); err != nil {
		return err
	}
	if err := j.delIn(ec2VpcEndpointProgressions.counterKey(w.ep.VpcEndpointID)); err != nil {
		return fmt.Errorf("ec2 VPC endpoint reset progression: %w", err)
	}
	if w.txn != nil {
		return j.commitAddresses(w.txn)
	}
	return nil
}

// createVpcEndpointResponse answers CreateVpcEndpoint for ep, with the state an observation would
// report now, peeked so the create spends nothing a describe was meant to.
func (p *EC2Plugin) createVpcEndpointResponse(reqCtx *RequestContext, ep EC2VpcEndpoint, clientToken string) (*AWSResponse, error) {
	observed, err := p.peekVpcEndpointState(ep)
	if err != nil {
		return nil, err
	}
	type response struct {
		XMLName     xml.Name           `xml:"CreateVpcEndpointResponse"`
		XMLNS       string             `xml:"xmlns,attr"`
		VpcEndpoint ec2VpcEndpointItem `xml:"vpcEndpoint"`
		ClientToken string             `xml:"clientToken,omitempty"`
	}
	return ec2XMLResponse(http.StatusOK, response{
		XMLNS:       ec2XMLNS,
		VpcEndpoint: p.ec2VpcEndpointXML(reqCtx, ep, observed),
		ClientToken: clientToken,
	})
}

// --- ModifyVpcEndpoint ---

// ec2VpcEndpointChanges are a ModifyVpcEndpoint request's list changes.
type ec2VpcEndpointChanges struct {
	addTables, removeTables   []string
	addSubnets, removeSubnets []string
	addGroups, removeGroups   []string
}

// ec2ReadVpcEndpointChanges reads ModifyVpcEndpoint's Add and Remove lists.
func ec2ReadVpcEndpointChanges(params map[string]string) ec2VpcEndpointChanges {
	return ec2VpcEndpointChanges{
		addTables:     ec2UniqueStrings(extractIndexedParams(params, "AddRouteTableId")),
		removeTables:  ec2UniqueStrings(extractIndexedParams(params, "RemoveRouteTableId")),
		addSubnets:    ec2UniqueStrings(extractIndexedParams(params, "AddSubnetId")),
		removeSubnets: ec2UniqueStrings(extractIndexedParams(params, "RemoveSubnetId")),
		addGroups:     ec2UniqueStrings(extractIndexedParams(params, "AddSecurityGroupId")),
		removeGroups:  ec2UniqueStrings(extractIndexedParams(params, "RemoveSecurityGroupId")),
	}
}

// modifyVpcEndpoint handles ModifyVpcEndpoint: route tables for a gateway endpoint, subnets and
// security groups for an interface one, and the policy, private DNS and address type of either.
//
// An Add naming a route table or subnet the endpoint already has changes nothing, and a Remove
// naming one it does not have is InvalidParameter, the code the Terraform AWS provider's
// association resources ignore on removal; both are substrate's reading, with messages of its own.
// Every check runs before anything is written. A change restarts the endpoint's seeded progression,
// so a seed's pendingObservations report pending again before it settles, which is what the
// provider's waitVPCEndpointAvailable polls for after a modify.
func (p *EC2Plugin) modifyVpcEndpoint(reqCtx *RequestContext, req *AWSRequest) (*AWSResponse, error) {
	ctx := context.Background()
	ch := ec2ReadVpcEndpointChanges(req.Params)
	policy, awsErr := ec2ParseEndpointPolicy(req.Params)
	if awsErr != nil {
		return nil, awsErr
	}
	resetPolicy, _, awsErr := ec2ParseOptionalBool(req.Params, "ResetPolicy")
	if awsErr != nil {
		return nil, awsErr
	}
	privateDNS, privateDNSSet, awsErr := ec2ParseOptionalBool(req.Params, "PrivateDnsEnabled")
	if awsErr != nil {
		return nil, awsErr
	}
	ipType, dnsType, awsErr := ec2ParseEndpointAddressing(req.Params)
	if awsErr != nil {
		return nil, awsErr
	}

	p.sgMu.Lock()
	defer p.sgMu.Unlock()
	ep, err := p.requireLiveVpcEndpoint(ctx, reqCtx, "VpcEndpointId", req.Params["VpcEndpointId"])
	if err != nil {
		return nil, err
	}
	gateway := ep.VpcEndpointType == ec2VpcEndpointGateway
	switch {
	case gateway && (len(ch.addSubnets) > 0 || len(ch.removeSubnets) > 0 || len(ch.addGroups) > 0 || len(ch.removeGroups) > 0):
		return nil, ec2VpcEndpointInvalidParameter("A Gateway endpoint takes no subnets or security groups.")
	case !gateway && (len(ch.addTables) > 0 || len(ch.removeTables) > 0):
		return nil, ec2VpcEndpointInvalidParameter("An Interface endpoint takes no route tables.")
	}
	for _, id := range ch.removeTables {
		if !slices.Contains(ep.RouteTableIDs, id) {
			return nil, ec2VpcEndpointInvalidParameter("The route table " + id + " is not associated with " + ep.VpcEndpointID + ".")
		}
	}
	for _, id := range ch.removeSubnets {
		if !slices.Contains(ep.subnetIDs(), id) {
			return nil, ec2VpcEndpointInvalidParameter("The subnet " + id + " is not associated with " + ep.VpcEndpointID + ".")
		}
	}
	for _, id := range ch.removeGroups {
		if !slices.Contains(ep.SecurityGroupIDs, id) {
			return nil, ec2VpcEndpointInvalidParameter("The security group " + id + " is not associated with " + ep.VpcEndpointID + ".")
		}
	}
	var addTables []string
	for _, id := range ch.addTables {
		if !slices.Contains(ep.RouteTableIDs, id) {
			addTables = append(addTables, id)
		}
	}
	pl, _ := ec2PrefixListForService(reqCtx.Region, ep.ServiceName)
	tables, err := p.checkEndpointRouteTables(ctx, reqCtx, addTables, ep.VPCID, pl.ID)
	if err != nil {
		return nil, err
	}
	var kept []EC2VpcEndpointInterface
	var removed []EC2VpcEndpointInterface
	for _, ifc := range ep.Interfaces {
		if slices.Contains(ch.removeSubnets, ifc.SubnetID) {
			removed = append(removed, ifc)
		} else {
			kept = append(kept, ifc)
		}
	}
	var keptZones, addSubnets []string
	for _, ifc := range kept {
		keptZones = append(keptZones, ifc.AvailabilityZone)
	}
	for _, id := range ch.addSubnets {
		if !slices.Contains(ep.subnetIDs(), id) || slices.Contains(ch.removeSubnets, id) {
			addSubnets = append(addSubnets, id)
		}
	}
	subnets, err := p.checkEndpointSubnets(ctx, reqCtx, addSubnets, ep.VPCID, keptZones)
	if err != nil {
		return nil, err
	}
	if err := p.ec2CheckSecurityGroups(reqCtx, ch.addGroups, ep.VPCID); err != nil {
		return nil, err
	}
	if privateDNSSet && privateDNS && !gateway {
		spec, _ := ec2LookupEndpointService(reqCtx.Region, ep.ServiceName)
		vpcData, err := p.state.Get(ctx, ec2Namespace, "vpc:"+reqCtx.AccountID+"/"+reqCtx.Region+"/"+ep.VPCID)
		if err != nil {
			return nil, fmt.Errorf("ec2 modifyVpcEndpoint get VPC: %w", err)
		}
		var vpc EC2VPC
		if vpcData != nil {
			if err := json.Unmarshal(vpcData, &vpc); err != nil {
				return nil, fmt.Errorf("ec2 modifyVpcEndpoint unmarshal VPC: %w", err)
			}
		}
		vpc.VPCID = ep.VPCID
		if err := p.checkPrivateDNS(ctx, reqCtx, vpc, spec, ep.VpcEndpointID); err != nil {
			return nil, err
		}
	}

	// Every refusal has been decided above, and every address the request allocates or releases
	// is decided here, before the first write.
	groups := slices.DeleteFunc(slices.Clone(ep.SecurityGroupIDs), func(id string) bool { return slices.Contains(ch.removeGroups, id) })
	for _, id := range ch.addGroups {
		if !slices.Contains(groups, id) {
			groups = append(groups, id)
		}
	}
	groupsChanged := !slices.Equal(groups, ep.SecurityGroupIDs)
	ep.SecurityGroupIDs = groups
	w := ec2VpcEndpointWrites{removeRoutes: ch.removeTables, addRoutes: tables, prefixListID: pl.ID}
	if groupsChanged {
		w.regroup = kept
	}
	// Every write of an interface record holds addrMu, and a regroup rewrites the kept
	// interfaces' records, so it takes the address transaction even when no address changes.
	if len(removed) > 0 || len(subnets) > 0 || len(w.regroup) > 0 {
		w.txn = p.beginAddrTxn(reqCtx)
		defer w.txn.close()
		for _, ifc := range removed {
			key, err := p.planEndpointInterfaceRemoval(reqCtx, w.txn, ifc)
			if err != nil {
				return nil, err
			}
			w.removeENIKeys = append(w.removeENIKeys, key)
		}
		for _, subnet := range subnets {
			planned, err := p.planEndpointInterface(reqCtx, w.txn, ep, subnet, "")
			if err != nil {
				return nil, err
			}
			w.addENIs = append(w.addENIs, planned)
		}
	}
	ep.Interfaces = kept
	for _, planned := range w.addENIs {
		ep.Interfaces = append(ep.Interfaces, planned.ifc)
	}
	ep.RouteTableIDs = slices.DeleteFunc(ep.RouteTableIDs, func(id string) bool { return slices.Contains(ch.removeTables, id) })
	for _, rtb := range tables {
		ep.RouteTableIDs = append(ep.RouteTableIDs, rtb.RouteTableID)
	}
	switch {
	case resetPolicy:
		ep.PolicyDocument = ec2DefaultVpcEndpointPolicy
	case policy != "":
		ep.PolicyDocument = policy
	}
	if privateDNSSet {
		ep.PrivateDNSEnabled = privateDNS
	}
	if ipType != "" {
		ep.IPAddressType = ipType
	}
	if dnsType != "" && !gateway {
		ep.DNSRecordIPType = dnsType
	}
	w.ep = ep
	j := p.newWriteJournal(ctx)
	if err := p.writeVpcEndpoint(j, reqCtx, w); err != nil {
		return nil, j.fail(err)
	}
	return ec2ReturnTrue("ModifyVpcEndpoint")
}

// --- DeleteVpcEndpoints ---

// deleteVpcEndpoints handles DeleteVpcEndpoints: each endpoint's routes and interfaces are removed
// and its record left deleted (see the file comment). An ID naming no endpoint, or one already
// deleted, is an unsuccessful item ([ec2VpcEndpointNotFoundItem]) and the others are deleted; a
// malformed ID refuses the whole request first, substrate's reading, since the page publishes no
// order.
func (p *EC2Plugin) deleteVpcEndpoints(reqCtx *RequestContext, req *AWSRequest) (*AWSResponse, error) {
	ctx := context.Background()
	ids := ec2UniqueStrings(extractIndexedParams(req.Params, "VpcEndpointId"))
	if len(ids) == 0 {
		return nil, ec2MissingParameter("VpcEndpointId")
	}
	for _, id := range ids {
		if !ec2VpcEndpointIDKind.wellFormed(id) {
			return nil, ec2VpcEndpointIDKind.malformedError(id)
		}
	}
	type response struct {
		XMLName      xml.Name                  `xml:"DeleteVpcEndpointsResponse"`
		XMLNS        string                    `xml:"xmlns,attr"`
		Unsuccessful ec2FlowLogUnsuccessfulSet `xml:"unsuccessful"`
	}
	resp := response{XMLNS: ec2XMLNS}
	p.sgMu.Lock()
	defer p.sgMu.Unlock()
	txn := p.beginAddrTxn(reqCtx)
	defer txn.close()
	var writes []ec2VpcEndpointWrites
	for _, id := range ids {
		ep, found, err := p.loadVpcEndpoint(ctx, reqCtx, id)
		if err != nil {
			return nil, err
		}
		if !found || ep.State == ec2VpcEndpointDeleted {
			resp.Unsuccessful.Items = append(resp.Unsuccessful.Items, ec2VpcEndpointNotFoundItem(id))
			continue
		}
		w := ec2VpcEndpointWrites{removeRoutes: ep.RouteTableIDs}
		for _, ifc := range ep.Interfaces {
			key, err := p.planEndpointInterfaceRemoval(reqCtx, txn, ifc)
			if err != nil {
				return nil, err
			}
			w.removeENIKeys = append(w.removeENIKeys, key)
		}
		ep.State = ec2VpcEndpointDeleted
		w.ep = ep
		writes = append(writes, w)
	}
	j := p.newWriteJournal(ctx)
	for _, w := range writes {
		if err := p.writeVpcEndpoint(j, reqCtx, w); err != nil {
			return nil, j.fail(err)
		}
	}
	if err := j.commitAddresses(txn); err != nil {
		return nil, j.fail(err)
	}
	return ec2XMLResponse(http.StatusOK, resp)
}

// --- DescribeVpcEndpoints ---

// ec2VpcEndpointFilterSpec is DescribeVpcEndpoints' filter set, from
// https://docs.aws.amazon.com/AWSEC2/latest/APIReference/API_DescribeVpcEndpoints.html. Every
// documented name is evaluated.
func ec2VpcEndpointFilterSpec() ec2FilterSpec {
	return ec2FilterSpec{
		tagValueFilter: true,
		evaluated: []string{
			"ip-address-type", "service-name", "service-region", "tag-key", "vpc-id", "vpc-endpoint-id",
			"vpc-endpoint-state", "vpc-endpoint-type",
		},
	}
}

// ec2VpcEndpointMatches evaluates one DescribeVpcEndpoints filter against ep, as observed in
// state.
func ec2VpcEndpointMatches(region string, ep EC2VpcEndpoint, state, name string, values []string) bool {
	if matched, isTag := ec2TagFilterMatch(ep.Tags, name, values); isTag {
		return matched
	}
	switch name {
	case "ip-address-type":
		return ec2FilterAccepts(values, ep.IPAddressType)
	case "service-name":
		return ec2FilterAccepts(values, ep.ServiceName)
	case "service-region":
		return ec2FilterAccepts(values, region)
	case "vpc-id":
		return ec2FilterAccepts(values, ep.VPCID)
	case "vpc-endpoint-id":
		return ec2FilterAccepts(values, ep.VpcEndpointID)
	case "vpc-endpoint-state":
		return ec2FilterAccepts(values, state)
	case "vpc-endpoint-type":
		return ec2FilterAccepts(values, ep.VpcEndpointType)
	default:
		return true
	}
}

// describeVpcEndpoints handles DescribeVpcEndpoints: the account's endpoints in the Region,
// narrowed by VpcEndpointId.N and Filter.N, ordered by ID, one page at a time. A VpcEndpointId.N
// naming no endpoint is InvalidVpcEndpointId.NotFound, which the Terraform AWS provider's
// findVPCEndpoints reads as not found.
//
// Each endpoint's observation is taken — and a seeded countdown spent — before the filters run, for
// the reason [EC2Plugin.describeNatGateways] records. An endpoint whose observation reports deleted
// is removed once the answer is built, so the next observation does not find it; see the file
// comment. The page publishes "If the value is greater than 1,000, we return only 1,000 items"
// ([ec2ClampedMaxResults]).
func (p *EC2Plugin) describeVpcEndpoints(reqCtx *RequestContext, req *AWSRequest) (*AWSResponse, error) {
	ctx := context.Background()
	maxResults, awsErr := ec2ClampedMaxResults(req.Params)
	if awsErr != nil {
		return nil, awsErr
	}
	offset, awsErr := ec2NextTokenOffset(req.Params)
	if awsErr != nil {
		return nil, awsErr
	}
	ids := newEC2IDFilter(extractIndexedParams(req.Params, "VpcEndpointId"), ec2VpcEndpointIDKind)
	if err := ids.validate(); err != nil {
		return nil, err
	}
	if err := ec2VpcEndpointFilterSpec().check(req.Params); err != nil {
		return nil, err
	}
	filters := extractEC2Filters(req.Params)
	all, err := p.loadVpcEndpoints(ctx, reqCtx)
	if err != nil {
		return nil, err
	}
	type response struct {
		XMLName      xml.Name             `xml:"DescribeVpcEndpointsResponse"`
		XMLNS        string               `xml:"xmlns,attr"`
		VpcEndpoints []ec2VpcEndpointItem `xml:"vpcEndpointSet>item"`
		NextToken    string               `xml:"nextToken,omitempty"`
	}
	resp := response{XMLNS: ec2XMLNS}
	var gone []string
	for _, ep := range all {
		if !ids.match(ep.VpcEndpointID) {
			continue
		}
		observed, err := p.observeVpcEndpointState(ep)
		if err != nil {
			return nil, err
		}
		if observed.State == ec2VpcEndpointDeleted {
			gone = append(gone, ep.VpcEndpointID)
		}
		selected := true
		for name, values := range filters {
			if !ec2VpcEndpointMatches(reqCtx.Region, ep, observed.State, name, values) {
				selected = false
				break
			}
		}
		if selected {
			resp.VpcEndpoints = append(resp.VpcEndpoints, p.ec2VpcEndpointXML(reqCtx, ep, observed))
		}
	}
	if err := ids.unresolved(); err != nil {
		return nil, err
	}
	if err := p.purgeDeletedVpcEndpoints(ctx, reqCtx, gone); err != nil {
		return nil, err
	}
	resp.VpcEndpoints, resp.NextToken = ec2Page(resp.VpcEndpoints, offset, maxResults)
	return ec2XMLResponse(http.StatusOK, resp)
}

// purgeDeletedVpcEndpoints removes the records of the endpoints ids names whose deletion has been
// observed, under sgMu, re-reading each so a record rewritten since the describe read it is kept.
func (p *EC2Plugin) purgeDeletedVpcEndpoints(ctx context.Context, reqCtx *RequestContext, ids []string) error {
	if len(ids) == 0 {
		return nil
	}
	p.sgMu.Lock()
	defer p.sgMu.Unlock()
	for _, id := range ids {
		ep, found, err := p.loadVpcEndpoint(ctx, reqCtx, id)
		if err != nil {
			return err
		}
		if !found || ep.State != ec2VpcEndpointDeleted {
			continue
		}
		if err := p.state.Delete(ctx, ec2Namespace, ec2VpcEndpointKey(reqCtx.AccountID, reqCtx.Region, id)); err != nil {
			return fmt.Errorf("ec2 describeVpcEndpoints remove deleted endpoint: %w", err)
		}
		if err := ec2VpcEndpointProgressions.reset(ctx, p.state, id); err != nil {
			return fmt.Errorf("ec2 describeVpcEndpoints reset progression: %w", err)
		}
	}
	return nil
}

// vpcEndpointDependents reports whether vpcID holds an endpoint not yet deleted, which DeleteVpc
// refuses on, and returns the keys of its deleted endpoints, which go with it.
func (p *EC2Plugin) vpcEndpointDependents(ctx context.Context, reqCtx *RequestContext, vpcID string) (bool, []string, error) {
	held := false
	var owned []string
	if err := ec2ScanRecords(ctx, p.state, ec2StatePrefix("vpce", reqCtx.AccountID, reqCtx.Region), func(k string, ep EC2VpcEndpoint) {
		switch {
		case ep.VPCID != vpcID:
		case ep.State == ec2VpcEndpointDeleted:
			owned = append(owned, k)
		default:
			held = true
		}
	}); err != nil {
		return false, nil, fmt.Errorf("ec2 deleteVpc VPC endpoints: %w", err)
	}
	return held, owned, nil
}

// --- Rendering ---

// ec2StringSet is a list of strings rendered present even when empty, as the samples render an
// endpoint's empty sets (`<routeTableIdSet/>`).
type ec2StringSet struct {
	// Items are the strings.
	Items []string `xml:"item"`
}

// ec2DNSEntryItem renders a DnsEntry.
type ec2DNSEntryItem struct {
	// HostedZoneID is the name's hosted zone.
	HostedZoneID string `xml:"hostedZoneId"`

	// DNSName is the name.
	DNSName string `xml:"dnsName"`
}

// ec2DNSEntrySet is an endpoint's dnsEntrySet, present even when empty.
type ec2DNSEntrySet struct {
	// Items are the entries.
	Items []ec2DNSEntryItem `xml:"item"`
}

// ec2GroupSet is an endpoint's groupSet, present even when empty.
type ec2GroupSet struct {
	// Items are the groups.
	Items []ec2GroupItem `xml:"item"`
}

// ec2VpcEndpointDNSOptionsItem renders DnsOptions.
type ec2VpcEndpointDNSOptionsItem struct {
	// DNSRecordIPType is the DNS record type.
	DNSRecordIPType string `xml:"dnsRecordIpType"`
}

// ec2VpcEndpointLastErrorItem renders LastError.
type ec2VpcEndpointLastErrorItem struct {
	// Message is the error message.
	Message string `xml:"message,omitempty"`

	// Code is the error code.
	Code string `xml:"code,omitempty"`
}

// ec2VpcEndpointItem renders a VpcEndpoint, in the member order AWS's samples show.
type ec2VpcEndpointItem struct {
	VpcEndpointID     string                        `xml:"vpcEndpointId"`
	VpcEndpointType   string                        `xml:"vpcEndpointType"`
	VpcID             string                        `xml:"vpcId"`
	ServiceName       string                        `xml:"serviceName"`
	State             string                        `xml:"state"`
	PolicyDocument    string                        `xml:"policyDocument"`
	RouteTableIDs     ec2StringSet                  `xml:"routeTableIdSet"`
	SubnetIDs         ec2StringSet                  `xml:"subnetIdSet"`
	Groups            ec2GroupSet                   `xml:"groupSet"`
	IPAddressType     string                        `xml:"ipAddressType,omitempty"`
	DNSOptions        *ec2VpcEndpointDNSOptionsItem `xml:"dnsOptions,omitempty"`
	PrivateDNSEnabled bool                          `xml:"privateDnsEnabled"`
	RequesterManaged  bool                          `xml:"requesterManaged"`
	NetworkInterfaces ec2StringSet                  `xml:"networkInterfaceIdSet"`
	DNSEntries        ec2DNSEntrySet                `xml:"dnsEntrySet"`
	CreationTimestamp string                        `xml:"creationTimestamp"`
	Tags              *ec2TagSetXML                 `xml:"tagSet,omitempty"`
	OwnerID           string                        `xml:"ownerId"`
	LastError         *ec2VpcEndpointLastErrorItem  `xml:"lastError,omitempty"`
	ServiceRegion     string                        `xml:"serviceRegion"`
}

// ec2VpcEndpointXML renders ep with the state an observation reported.
func (p *EC2Plugin) ec2VpcEndpointXML(reqCtx *RequestContext, ep EC2VpcEndpoint, observed ec2VpcEndpointObservation) ec2VpcEndpointItem {
	item := ec2VpcEndpointItem{
		VpcEndpointID:     ep.VpcEndpointID,
		VpcEndpointType:   ep.VpcEndpointType,
		VpcID:             ep.VPCID,
		ServiceName:       ep.ServiceName,
		State:             observed.State,
		PolicyDocument:    ep.PolicyDocument,
		RouteTableIDs:     ec2StringSet{Items: ep.RouteTableIDs},
		SubnetIDs:         ec2StringSet{Items: ep.subnetIDs()},
		Groups:            ec2GroupSet{Items: p.ec2GroupItems(reqCtx, ep.SecurityGroupIDs)},
		IPAddressType:     ep.IPAddressType,
		PrivateDNSEnabled: ep.PrivateDNSEnabled,
		NetworkInterfaces: ec2StringSet{Items: ep.interfaceIDs()},
		DNSEntries:        ec2DNSEntrySet{Items: ec2VpcEndpointDNSEntries(reqCtx.Region, ep)},
		CreationTimestamp: ep.CreationTimestamp,
		Tags:              ec2TagSet(ep.Tags),
		OwnerID:           reqCtx.AccountID,
		ServiceRegion:     reqCtx.Region,
	}
	if ep.DNSRecordIPType != "" {
		item.DNSOptions = &ec2VpcEndpointDNSOptionsItem{DNSRecordIPType: ep.DNSRecordIPType}
	}
	if observed.FailureCode != "" || observed.FailureMessage != "" {
		item.LastError = &ec2VpcEndpointLastErrorItem{Code: observed.FailureCode, Message: observed.FailureMessage}
	}
	return item
}

// ec2VpcEndpointDNSEntries derives an interface endpoint's DNS entries, which are AWS's shape with
// substrate's own values: {vpce-id}-{suffix}.{base DNS name} in the Region's vpce hosted zone, then
// {vpce-id}-{suffix}-{zone}.{base DNS name} for each zone the endpoint serves, then — with private
// DNS enabled — the service's private DNS name in a private hosted zone. suffix is eight base-36
// characters derived from the endpoint's ID, where AWS's is random, and the private zone's ID is
// derived from the endpoint's VPC and the name. A gateway endpoint has none.
func ec2VpcEndpointDNSEntries(region string, ep EC2VpcEndpoint) []ec2DNSEntryItem {
	if ep.VpcEndpointType != ec2VpcEndpointInterface {
		return nil
	}
	spec, ok := ec2LookupEndpointService(region, ep.ServiceName)
	if !ok {
		return nil
	}
	base := spec.baseDNSName(region, ec2VpcEndpointInterface)
	zone := ec2VpcEndpointPublicZone(region)
	label := ep.VpcEndpointID + "-" + ec2VpcEndpointDNSSuffix(ep.VpcEndpointID)
	out := []ec2DNSEntryItem{{HostedZoneID: zone, DNSName: label + "." + base}}
	for _, ifc := range ep.Interfaces {
		out = append(out, ec2DNSEntryItem{HostedZoneID: zone, DNSName: label + "-" + ifc.AvailabilityZone + "." + base})
	}
	if name := spec.privateDNSName(region); ep.PrivateDNSEnabled && name != "" {
		out = append(out, ec2DNSEntryItem{HostedZoneID: ec2HostedZoneID("private/" + ep.VPCID + "/" + name), DNSName: name})
	}
	return out
}

// ec2VpcEndpointDNSSuffix derives the eight-character label an endpoint's DNS names carry.
func ec2VpcEndpointDNSSuffix(vpceID string) string {
	sum := sha256.Sum256([]byte("vpce-dns/" + vpceID))
	s := new(big.Int).SetBytes(sum[:8]).Text(36)
	for len(s) < 8 {
		s = "0" + s
	}
	return s[:8]
}

// ec2VpcEndpointPublicZone is the hosted zone of a Region's vpce.amazonaws.com names.
func ec2VpcEndpointPublicZone(region string) string {
	if region == "us-east-1" {
		return ec2VpcEndpointPublicZoneUSEast1
	}
	return ec2HostedZoneID("vpce/" + region)
}

// ec2HostedZoneID derives a hosted zone ID in Route 53's form, Z and thirteen upper-case letters
// and digits, from seed.
func ec2HostedZoneID(seed string) string {
	sum := sha256.Sum256([]byte(seed))
	return "Z" + base32.StdEncoding.EncodeToString(sum[:])[:13]
}
