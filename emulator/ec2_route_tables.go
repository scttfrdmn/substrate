package emulator

import (
	"context"
	"encoding/json"
	"encoding/xml"
	"fmt"
	"net/http"
	"strconv"
	"strings"
)

// Route tables and their associations (#1736).
//
// Every read-check-write of a route table record runs under [EC2Plugin.sgMu], the lock DeleteVpc
// holds while it decides whether a VPC is empty and deletes its main route table, so a route
// table cannot be created in a VPC a concurrent DeleteVpc is removing, and two concurrent
// associations cannot both find a subnet unassociated. A tag write naming a route table takes it
// too ([ec2TagWriteTakesSGMu]).

// ec2RouteTableAssociationIDKind is the route table association ID family. The error reference's
// InvalidAssociationID.NotFound covers it — "The specified association ID (for an Elastic IP
// address, a route table, or network ACL) does not exist" — and it publishes no Malformed
// variant, so a malformed ID is reported as NotFound.
var ec2RouteTableAssociationIDKind = ec2IDKind{
	Prefix: "rtbassoc-", NotFound: "InvalidAssociationID.NotFound", Noun: "association",
}

// ec2RouteTableAssociated is the one RouteTableAssociationState substrate reports. An association
// exists only between its create and its removal, both of which complete within their request, so
// the transitional states API_RouteTableAssociationState lists (associating, disassociating) and
// the terminal ones (disassociated, failed) are never observed.
const ec2RouteTableAssociated = "associated"

// ec2RouteTableKey is a route table's state key.
func ec2RouteTableKey(acct, region, id string) string {
	return "rtb:" + acct + "/" + region + "/" + id
}

// loadRouteTable reads one route table record, reporting whether it exists.
func (p *EC2Plugin) loadRouteTable(ctx context.Context, key string) (EC2RouteTable, bool, error) {
	var rtb EC2RouteTable
	data, err := p.state.Get(ctx, ec2Namespace, key)
	if err != nil {
		return rtb, false, fmt.Errorf("get %s: %w", key, err)
	}
	if data == nil {
		return rtb, false, nil
	}
	if err := json.Unmarshal(data, &rtb); err != nil {
		return rtb, false, fmt.Errorf("unmarshal %s: %w", key, err)
	}
	return rtb, true, nil
}

// createRouteTable creates a route table in the request's VPC.
//
// VpcId is "Required: Yes" on API_CreateRouteTable, and a VPC that does not exist is the VPC
// kind's InvalidVpcID.NotFound. The table is born with the local route — "By default, every route
// table includes a local route that enables traffic to flow within the VPC" (the page's Example
// 1) — and with the TagSpecification.N tags scoped to route-table.
func (p *EC2Plugin) createRouteTable(reqCtx *RequestContext, req *AWSRequest) (*AWSResponse, error) {
	vpcID := req.Params["VpcId"]
	tags := ec2TagSpecificationTags(req.Params, "", "route-table")
	if awsErr := ec2CheckTagRules(tags); awsErr != nil {
		return nil, awsErr
	}
	if awsErr := ec2CheckTagLimit(nil, tags); awsErr != nil {
		return nil, awsErr
	}
	p.sgMu.Lock()
	defer p.sgMu.Unlock()
	data, err := p.state.Get(context.Background(), ec2Namespace, "vpc:"+reqCtx.AccountID+"/"+reqCtx.Region+"/"+vpcID)
	if err != nil {
		return nil, fmt.Errorf("ec2 createRouteTable get vpc: %w", err)
	}
	if reqErr := ec2RequireNamedResource(ec2VPCIDKind, "VpcId", vpcID, data != nil); reqErr != nil {
		return nil, reqErr
	}
	var vpc EC2VPC
	if err := json.Unmarshal(data, &vpc); err != nil {
		return nil, fmt.Errorf("ec2 createRouteTable unmarshal vpc: %w", err)
	}
	rtb, err := p.createRouteTableForVPC(reqCtx, vpcID, vpc.CIDRBlock, false, "", tags)
	if err != nil {
		return nil, err
	}
	type response struct {
		XMLName    xml.Name          `xml:"CreateRouteTableResponse"`
		XMLNS      string            `xml:"xmlns,attr"`
		RouteTable ec2RouteTableItem `xml:"routeTable"`
	}
	return ec2XMLResponse(http.StatusOK, response{XMLNS: "http://ec2.amazonaws.com/doc/2016-11-15/", RouteTable: ec2RouteTableXML(rtb)})
}

// createRouteTableForVPC writes a new route table for vpcID and returns it.
//
// localCIDR, when set, is the VPC's block, routed locally; main makes the table the VPC's main
// route table; igwID, when set, adds the default VPC's 0.0.0.0/0 route to its gateway. The
// route table's ID is drawn first and the main association's second, the order every caller's
// recorded IDs depend on.
func (p *EC2Plugin) createRouteTableForVPC(reqCtx *RequestContext, vpcID, localCIDR string, main bool, igwID string, tags []EC2Tag) (EC2RouteTable, error) {
	rtbID := generateRTBID(reqCtx.IDs)
	rtb := EC2RouteTable{
		RouteTableID: rtbID,
		VPCID:        vpcID,
		Tags:         tags,
		AccountID:    reqCtx.AccountID,
		Region:       reqCtx.Region,
	}
	if localCIDR != "" {
		rtb.Routes = []EC2Route{{
			DestinationCIDR: localCIDR, GatewayID: ec2RouteLocalGateway, State: ec2RouteActive,
			Origin: ec2RouteOriginCreateRouteTable,
		}}
	}
	// A default VPC's main route table carries a default route to its attached
	// internet gateway, matching real AWS.
	if igwID != "" {
		rtb.Routes = append(rtb.Routes, EC2Route{
			DestinationCIDR: "0.0.0.0/0", GatewayID: igwID, State: ec2RouteActive, Origin: ec2RouteOriginCreateRoute,
		})
	}
	if main {
		rtb.Associations = []EC2RTAssociation{{
			AssociationID: generateAssociationID(reqCtx.IDs), Main: true, State: ec2RouteTableAssociated,
		}}
	}
	if err := p.putEC2Record(context.Background(), ec2RouteTableKey(reqCtx.AccountID, reqCtx.Region, rtbID), rtb); err != nil {
		return rtb, fmt.Errorf("ec2 createRouteTable: %w", err)
	}
	if err := p.appendToList(reqCtx.AccountID+"/"+reqCtx.Region, "rtb_ids", rtbID); err != nil {
		return rtb, err
	}
	return rtb, nil
}

// --- Rendering ---

// ec2RouteTableItem renders a route table as AWS's RouteTable element, shared by
// CreateRouteTable and DescribeRouteTables, which API_RouteTable documents as one type.
//
// The member order is the DescribeRouteTables sample's. associationSet, propagatingVgwSet and
// tagSet are present when empty, as both pages' samples render them (`<associationSet/>`,
// `<propagatingVgwSet/>`, `<tagSet/>`); substrate models no route propagation, so
// propagatingVgwSet is always empty.
type ec2RouteTableItem struct {
	// RouteTableID is the table's ID.
	RouteTableID string `xml:"routeTableId"`

	// VpcID is the table's VPC.
	VpcID string `xml:"vpcId"`

	// OwnerID is the account that owns the table.
	OwnerID string `xml:"ownerId"`

	// Routes are the table's routes, in stored order.
	Routes []ec2RouteItem `xml:"routeSet>item"`

	// Associations are the table's associations.
	Associations ec2RouteTableAssociationSet `xml:"associationSet"`

	// PropagatingVgws is the always-empty propagatingVgwSet.
	PropagatingVgws struct{} `xml:"propagatingVgwSet"`

	// Tags are the table's tags.
	Tags ec2TagSetXML `xml:"tagSet"`
}

// ec2RouteTableAssociationSet is the present-even-when-empty associationSet element.
type ec2RouteTableAssociationSet struct {
	// Items are the associations.
	Items []ec2RouteTableAssociationItem `xml:"item"`
}

// ec2RouteTableAssociationItem renders one API_RouteTableAssociation.
//
// routeTableId is rendered on every association: Terraform's aws_route_table_association reads
// route_table_id from it. subnetId and gatewayId are each present only for an explicit
// association of that kind — "A subnet ID is not returned for an implicit association" — so the
// main association carries neither.
type ec2RouteTableAssociationItem struct {
	// AssociationID is the rtbassoc- ID.
	AssociationID string `xml:"routeTableAssociationId"`

	// RouteTableID is the associated table.
	RouteTableID string `xml:"routeTableId"`

	// SubnetID is the associated subnet.
	SubnetID string `xml:"subnetId,omitempty"`

	// GatewayID is the associated internet gateway or virtual private gateway.
	GatewayID string `xml:"gatewayId,omitempty"`

	// Main reports whether this is the VPC's main route table association.
	Main bool `xml:"main"`

	// State is the association's API_RouteTableAssociationState.
	State ec2RouteTableAssociationState `xml:"associationState"`
}

// ec2RouteTableAssociationState renders API_RouteTableAssociationState.
type ec2RouteTableAssociationState struct {
	// State is the association state code.
	State string `xml:"state"`
}

// ec2RouteTableAssociationXML renders one stored association of the table rtbID.
func ec2RouteTableAssociationXML(rtbID string, a EC2RTAssociation) ec2RouteTableAssociationItem {
	return ec2RouteTableAssociationItem{
		AssociationID: a.AssociationID,
		RouteTableID:  rtbID,
		SubnetID:      a.SubnetID,
		GatewayID:     a.GatewayID,
		Main:          a.Main,
		State:         ec2RouteTableAssociationState{State: ec2RouteTableAssociationStateOf(a)},
	}
}

// ec2RouteTableAssociationStateOf returns a stored association's state. A record written before
// #1736 carries none, and every stored association is associated.
func ec2RouteTableAssociationStateOf(a EC2RTAssociation) string {
	if a.State == "" {
		return ec2RouteTableAssociated
	}
	return a.State
}

// ec2RouteTableXML renders one stored route table.
func ec2RouteTableXML(rtb EC2RouteTable) ec2RouteTableItem {
	item := ec2RouteTableItem{
		RouteTableID: rtb.RouteTableID,
		VpcID:        rtb.VPCID,
		OwnerID:      rtb.AccountID,
		Tags:         ec2TagSetXML{Items: ec2TagItems(rtb.Tags)},
	}
	for _, r := range rtb.Routes {
		item.Routes = append(item.Routes, ec2RouteXML(r, rtb.AccountID))
	}
	for _, a := range rtb.Associations {
		item.Associations.Items = append(item.Associations.Items, ec2RouteTableAssociationXML(rtb.RouteTableID, a))
	}
	return item
}

// --- Describe ---

// describeRouteTables reports the route tables the account holds in the region, narrowed by
// RouteTableId.N and by the filters [ec2RouteTableFilterSpec] evaluates, one page at a time.
//
// It paginates (#1024): API_DescribeRouteTables publishes MaxResults and NextToken. Its published
// range is "Minimum value of 5. Maximum value of 100." — a
// **hundred**, not the thousand three sibling describes publish, so it takes
// [ec2MaxPublishedMaxResults100]. Collapsing the two would be the borrowing #671 forbids, and it is
// the reason MaxResults=1000 is refused here and accepted at DescribeNatGateways.
func (p *EC2Plugin) describeRouteTables(reqCtx *RequestContext, req *AWSRequest) (*AWSResponse, error) {
	rtbIDs := extractIndexedParams(req.Params, "RouteTableId")
	if awsErr := ec2RefuseIDsWithMaxResults(req.Params, "RouteTableId", rtbIDs); awsErr != nil {
		return nil, awsErr
	}
	maxResults, awsErr := ec2MaxResults(req.Params, ec2MinPublishedMaxResults, ec2MaxPublishedMaxResults100)
	if awsErr != nil {
		return nil, awsErr
	}
	offset, awsErr := ec2NextTokenOffset(req.Params)
	if awsErr != nil {
		return nil, awsErr
	}
	ids := newEC2IDFilter(rtbIDs, ec2RouteTableIDKind)
	if err := ids.validate(); err != nil {
		return nil, err
	}
	if err := ec2RouteTableFilterSpec().check(req.Params); err != nil {
		return nil, err
	}
	filters := extractEC2Filters(req.Params)
	allKeys, err := p.state.List(context.Background(), ec2Namespace, "rtb:"+reqCtx.AccountID+"/"+reqCtx.Region+"/")
	if err != nil {
		return nil, fmt.Errorf("ec2 describeRouteTables: %w", err)
	}
	type response struct {
		XMLName     xml.Name            `xml:"DescribeRouteTablesResponse"`
		XMLNS       string              `xml:"xmlns,attr"`
		RouteTables []ec2RouteTableItem `xml:"routeTableSet>item"`
		NextToken   string              `xml:"nextToken,omitempty"`
	}
	resp := response{XMLNS: "http://ec2.amazonaws.com/doc/2016-11-15/"}
	for _, k := range allKeys {
		rtb, found, getErr := p.loadRouteTable(context.Background(), k)
		if getErr != nil || !found {
			continue
		}
		if !ids.match(rtb.RouteTableID) {
			continue
		}
		// A route to a peering connection reports the connection's state now, for the filters and
		// the answer alike.
		if err := p.refreshVpcPeeringRouteStates(context.Background(), reqCtx, &rtb); err != nil {
			return nil, fmt.Errorf("ec2 describeRouteTables: %w", err)
		}
		if !ec2RouteTableMatchesFilters(rtb, filters) {
			continue
		}
		resp.RouteTables = append(resp.RouteTables, ec2RouteTableXML(rtb))
	}
	if err := ids.unresolved(); err != nil {
		return nil, err
	}
	resp.RouteTables, resp.NextToken = ec2Page(resp.RouteTables, offset, maxResults)
	return ec2XMLResponse(http.StatusOK, resp)
}

// ec2RouteTableMatchesFilters reports whether a route table satisfies every supplied
// DescribeRouteTables filter.
func ec2RouteTableMatchesFilters(rtb EC2RouteTable, filters map[string][]string) bool {
	for name, values := range filters {
		if !ec2RouteTableMatchesFilter(rtb, name, values) {
			return false
		}
	}
	return true
}

// ec2RouteTableMatchesFilter evaluates a single DescribeRouteTables filter.
//
// Every documented name is evaluated (#1736). The association.* filters walk the table's
// associations and the route.* filters its routes, and each filter is evaluated on its own across
// them, so a table matches when any association, or any route, carries the value — the reading
// AWS states for DescribeSecurityGroups' rule filters, which these share the shape of. A table
// with no association therefore matches no association.* filter, which is what
// association.main's gloss says: "Route tables that do not have an association ID are not
// returned in the response."
//
// The default arm is unreachable through the plugin — [ec2RouteTableFilterSpec] refuses every
// other name — and returns true, as the rest of the family does.
func ec2RouteTableMatchesFilter(rtb EC2RouteTable, name string, values []string) bool {
	if matched, isTag := ec2TagFilterMatch(rtb.Tags, name, values); isTag {
		return matched
	}
	if field, ok := ec2RouteTableAssociationFilters[name]; ok {
		for _, a := range rtb.Associations {
			if v := field(rtb, a); v != "" && ec2FilterAccepts(values, v) {
				return true
			}
		}
		return false
	}
	if field, ok := ec2RouteFilters[name]; ok {
		for _, r := range rtb.Routes {
			if v := field(r); v != "" && ec2FilterAccepts(values, v) {
				return true
			}
		}
		return false
	}
	switch name {
	case "owner-id":
		return ec2FilterAccepts(values, rtb.AccountID)
	case "route-table-id":
		return ec2FilterAccepts(values, rtb.RouteTableID)
	case "vpc-id":
		return ec2FilterAccepts(values, rtb.VPCID)
	default:
		return true
	}
}

// ec2RouteTableAssociationFilters maps each association.* filter to the association member it
// selects on.
//
// association.subnet-id and association.gateway-id never match the main association, which
// carries neither, nor an association with the other kind of target: an association whose member
// is empty is skipped before the values are compared, so `*`, which matches the empty string, does
// not reach it. Their values are filter values rather than an identifier list, so they honor
// EC2's wildcards through [ec2FilterAccepts] (#697): association.subnet-id=* and
// association.subnet-id=subnet-* both narrow the answer to the tables associated with any subnet.
var ec2RouteTableAssociationFilters = map[string]func(EC2RouteTable, EC2RTAssociation) string{
	"association.gateway-id":                 func(_ EC2RouteTable, a EC2RTAssociation) string { return a.GatewayID },
	"association.main":                       func(_ EC2RouteTable, a EC2RTAssociation) string { return strconv.FormatBool(a.Main) },
	"association.route-table-association-id": func(_ EC2RouteTable, a EC2RTAssociation) string { return a.AssociationID },
	"association.route-table-id":             func(rtb EC2RouteTable, _ EC2RTAssociation) string { return rtb.RouteTableID },
	"association.subnet-id":                  func(_ EC2RouteTable, a EC2RTAssociation) string { return a.SubnetID },
}

// ec2RouteFilters maps each route.* filter to the route member it selects on. A route that does
// not carry the member — a route to a NAT gateway, for route.gateway-id — does not match it.
var ec2RouteFilters = map[string]func(EC2Route) string{
	"route.destination-cidr-block":          func(r EC2Route) string { return r.DestinationCIDR },
	"route.destination-ipv6-cidr-block":     func(r EC2Route) string { return r.DestinationIPv6CIDR },
	"route.destination-prefix-list-id":      func(r EC2Route) string { return r.DestinationPrefixListID },
	"route.egress-only-internet-gateway-id": func(r EC2Route) string { return r.EgressOnlyInternetGatewayID },
	"route.gateway-id":                      func(r EC2Route) string { return r.GatewayID },
	"route.instance-id":                     func(r EC2Route) string { return r.InstanceID },
	"route.nat-gateway-id":                  func(r EC2Route) string { return r.NatGatewayID },
	"route.origin":                          ec2RouteOrigin,
	"route.state":                           func(r EC2Route) string { return r.State },
	"route.transit-gateway-id":              func(r EC2Route) string { return r.TransitGatewayID },
	"route.vpc-peering-connection-id":       func(r EC2Route) string { return r.VpcPeeringConnectionID },
}

// --- Associations ---

// associateRouteTable associates a route table with a subnet or with a gateway (an edge
// association).
//
// API_AssociateRouteTable: "Associates a subnet in your VPC or an internet gateway or virtual
// private gateway attached to your VPC with a route table in your VPC." RouteTableId is
// "Required: Yes"; SubnetId and GatewayId are each optional, and exactly one names the
// association's other end — Terraform's aws_route_table_association declares the two ExactlyOneOf.
// The page publishes no code for naming neither or both, so those are the client-error table's
// MissingParameter and InvalidParameterCombination, with substrate's own messages.
//
// A subnet that does not exist is InvalidSubnetID.NotFound and an internet gateway that does not
// exist InvalidGatewayID.NotFound ([ec2RouteGatewayIDKind]), malformed or not, since the
// client-error table publishes no Malformed code for a gateway. An internet gateway that exists but
// is not attached to the route table's VPC is Gateway.NotAttached: the page associates "an internet
// gateway or virtual private gateway attached to your VPC". A virtual private gateway is stored
// unresolved, as a route to one is. A GatewayId that names neither kind of gateway is
// InvalidGatewayID.NotFound too: the parameter takes only those two. A subnet in another VPC is InvalidParameterValue. A subnet or
// gateway that already has an explicit association with any route table is
// Resource.AlreadyAssociated: a subnet "can be associated with only one route table at a time"
// (VPC User Guide, "Subnet route tables"), and AssociateRouteTable does not move an association —
// ReplaceRouteTableAssociation does.
func (p *EC2Plugin) associateRouteTable(reqCtx *RequestContext, req *AWSRequest) (*AWSResponse, error) {
	rtbID := req.Params["RouteTableId"]
	subnetID, gatewayID := req.Params["SubnetId"], req.Params["GatewayId"]
	ctx := context.Background()
	// igwMu first, then sgMu, the order every holder of both follows: the gateway's attachment is
	// checked and the association written with no DetachInternetGateway or DeleteInternetGateway
	// between them, and those two look for an association under the same pair.
	p.igwMu.Lock()
	defer p.igwMu.Unlock()
	p.sgMu.Lock()
	defer p.sgMu.Unlock()
	key := ec2RouteTableKey(reqCtx.AccountID, reqCtx.Region, rtbID)
	rtb, found, err := p.loadRouteTable(ctx, key)
	if err != nil {
		return nil, fmt.Errorf("ec2 associateRouteTable: %w", err)
	}
	if reqErr := ec2RequireNamedResource(ec2RouteTableIDKind, "RouteTableId", rtbID, found); reqErr != nil {
		return nil, reqErr
	}
	switch {
	case subnetID == "" && gatewayID == "":
		return nil, &AWSError{
			Code:       "MissingParameter",
			Message:    "The request must contain the parameter SubnetId or GatewayId",
			HTTPStatus: http.StatusBadRequest,
		}
	case subnetID != "" && gatewayID != "":
		return nil, &AWSError{
			Code:       "InvalidParameterCombination",
			Message:    "Only one of SubnetId and GatewayId may be specified",
			HTTPStatus: http.StatusBadRequest,
		}
	}
	if awsErr := p.checkRouteTableAssociationTarget(ctx, reqCtx, rtb, subnetID, gatewayID); awsErr != nil {
		return nil, awsErr
	}
	conflict, err := p.routeTableAssociationConflict(ctx, reqCtx, subnetID, gatewayID)
	if err != nil {
		return nil, err
	}
	if conflict {
		return nil, ec2RouteTableAlreadyAssociatedError(rtbID)
	}
	assoc := EC2RTAssociation{
		AssociationID: generateAssociationID(reqCtx.IDs),
		SubnetID:      subnetID,
		GatewayID:     gatewayID,
		State:         ec2RouteTableAssociated,
	}
	rtb.Associations = append(rtb.Associations, assoc)
	if err := p.putEC2Record(ctx, key, rtb); err != nil {
		return nil, fmt.Errorf("ec2 associateRouteTable: %w", err)
	}
	type response struct {
		XMLName          xml.Name                      `xml:"AssociateRouteTableResponse"`
		XMLNS            string                        `xml:"xmlns,attr"`
		AssociationID    string                        `xml:"associationId"`
		AssociationState ec2RouteTableAssociationState `xml:"associationState"`
	}
	return ec2XMLResponse(http.StatusOK, response{
		XMLNS:            "http://ec2.amazonaws.com/doc/2016-11-15/",
		AssociationID:    assoc.AssociationID,
		AssociationState: ec2RouteTableAssociationState{State: assoc.State},
	})
}

// checkRouteTableAssociationTarget resolves the subnet or gateway an association names; see
// [EC2Plugin.associateRouteTable] for the codes.
func (p *EC2Plugin) checkRouteTableAssociationTarget(ctx context.Context, reqCtx *RequestContext, rtb EC2RouteTable, subnetID, gatewayID string) error {
	scope := reqCtx.AccountID + "/" + reqCtx.Region + "/"
	if subnetID != "" {
		data, err := p.state.Get(ctx, ec2Namespace, "subnet:"+scope+subnetID)
		if err != nil {
			return fmt.Errorf("ec2 associateRouteTable get subnet: %w", err)
		}
		if reqErr := ec2RequireResource(ec2SubnetIDKind, subnetID, data != nil); reqErr != nil {
			return reqErr
		}
		var subnet EC2Subnet
		if err := json.Unmarshal(data, &subnet); err != nil {
			return fmt.Errorf("ec2 associateRouteTable unmarshal subnet: %w", err)
		}
		if subnet.VPCID != rtb.VPCID {
			// The code is the client-error table's InvalidParameterValue; the message is
			// substrate's own.
			return &AWSError{
				Code: "InvalidParameterValue",
				Message: fmt.Sprintf("Route table %s and subnet %s are in different VPCs",
					rtb.RouteTableID, subnetID),
				HTTPStatus: http.StatusBadRequest,
			}
		}
		return nil
	}
	switch {
	case gatewayID == "" || strings.HasPrefix(gatewayID, ec2VirtualPrivateGatewayPrefix):
		return nil
	case strings.HasPrefix(gatewayID, ec2RouteGatewayIDKind.Prefix):
		data, err := p.state.Get(ctx, ec2Namespace, "igw:"+scope+gatewayID)
		if err != nil {
			return fmt.Errorf("ec2 associateRouteTable get gateway: %w", err)
		}
		if reqErr := ec2RequireResource(ec2RouteGatewayIDKind, gatewayID, data != nil); reqErr != nil {
			return reqErr
		}
		var igw EC2InternetGateway
		if err := json.Unmarshal(data, &igw); err != nil {
			return fmt.Errorf("ec2 associateRouteTable unmarshal gateway: %w", err)
		}
		for _, a := range igw.Attachments {
			if a.VPCID == rtb.VPCID {
				return nil
			}
		}
		// The page's gateway is one "attached to your VPC". The code is the client-error
		// table's Gateway.NotAttached, "An internet gateway is not attached to a VPC"; the
		// message is substrate's own, since no source publishes one for this operation.
		return &AWSError{
			Code: "Gateway.NotAttached",
			Message: fmt.Sprintf("Internet gateway %s is not attached to %s, the VPC of route table %s",
				gatewayID, rtb.VPCID, rtb.RouteTableID),
			HTTPStatus: http.StatusBadRequest,
		}
	default:
		return ec2RouteGatewayIDKind.notFoundError(gatewayID)
	}
}

// checkRouteTableAssociationMove refuses a ReplaceRouteTableAssociation that would move an
// association out of its VPC. API_ReplaceRouteTableAssociation changes "the route table associated
// with a given subnet, internet gateway, or virtual private gateway in a VPC", and the main
// association names "the new main route table" of "the VPC". An association's VPC is its subnet's,
// for a subnet association, and otherwise the VPC of the table that holds it. A target table in
// another VPC is InvalidParameterValue with EC2's observed wording, "route table association
// rtbassoc-… and route table rtb-… belong to different networks" (pulumi/pulumi-awsx#418, from an
// update of a subnet's association, which Terraform's provider makes through this operation);
// applying it to a gateway or main association is substrate's reading. An internet gateway's
// association is checked as [EC2Plugin.associateRouteTable] checks one, so a gateway no longer
// attached to the table's VPC — which a record written before #1736 can carry — is
// Gateway.NotAttached. The caller holds igwMu and then sgMu.
func (p *EC2Plugin) checkRouteTableAssociationMove(ctx context.Context, reqCtx *RequestContext, moved EC2RTAssociation, sourceVPC string, target EC2RouteTable) error {
	network := sourceVPC
	if moved.SubnetID != "" {
		data, err := p.state.Get(ctx, ec2Namespace, "subnet:"+reqCtx.AccountID+"/"+reqCtx.Region+"/"+moved.SubnetID)
		if err != nil {
			return fmt.Errorf("ec2 replaceRouteTableAssociation get subnet: %w", err)
		}
		if data != nil {
			var subnet EC2Subnet
			if err := json.Unmarshal(data, &subnet); err != nil {
				return fmt.Errorf("ec2 replaceRouteTableAssociation unmarshal subnet: %w", err)
			}
			network = subnet.VPCID
		}
	}
	if network != target.VPCID {
		return &AWSError{
			Code: "InvalidParameterValue",
			Message: fmt.Sprintf("route table association %s and route table %s belong to different networks",
				moved.AssociationID, target.RouteTableID),
			HTTPStatus: http.StatusBadRequest,
		}
	}
	if strings.HasPrefix(moved.GatewayID, ec2RouteGatewayIDKind.Prefix) {
		return p.checkRouteTableAssociationTarget(ctx, reqCtx, target, "", moved.GatewayID)
	}
	return nil
}

// ec2VirtualPrivateGatewayPrefix is a virtual private gateway's ID prefix. Substrate stores no
// virtual private gateways, so a GatewayId carrying it is stored unresolved.
const ec2VirtualPrivateGatewayPrefix = "vgw-"

// gatewayHasRouteTableAssociation reports whether any route table in the scope holds an edge
// association with gatewayID. DetachInternetGateway and DeleteInternetGateway refuse on it, holding
// igwMu and then sgMu, as [EC2Plugin.associateRouteTable] does, so an association is never
// written to a gateway one of them has just found unassociated.
func (p *EC2Plugin) gatewayHasRouteTableAssociation(ctx context.Context, reqCtx *RequestContext, gatewayID string) (bool, error) {
	return p.routeTableAssociationConflict(ctx, reqCtx, "", gatewayID)
}

// routeTableAssociationConflict reports whether any route table in the scope already holds an
// explicit association with subnetID or gatewayID, whichever is set.
func (p *EC2Plugin) routeTableAssociationConflict(ctx context.Context, reqCtx *RequestContext, subnetID, gatewayID string) (bool, error) {
	conflict := false
	err := ec2ScanRecords(ctx, p.state, "rtb:"+reqCtx.AccountID+"/"+reqCtx.Region+"/", func(_ string, rtb EC2RouteTable) {
		for _, a := range rtb.Associations {
			if (subnetID != "" && a.SubnetID == subnetID) || (gatewayID != "" && a.GatewayID == gatewayID) {
				conflict = true
			}
		}
	})
	if err != nil {
		return false, fmt.Errorf("ec2 associateRouteTable: %w", err)
	}
	return conflict, nil
}

// ec2RouteTableAlreadyAssociatedError is Resource.AlreadyAssociated for a subnet or gateway that
// already has an association. The message is EC2's observed wording, "the specified association
// for route table rtb-… conflicts with an existing association"
// (hashicorp/terraform-provider-aws#38960, hashicorp/terraform-provider-aws#73, and that
// provider's aws_route_table_association documentation); no AWS page publishes one.
func ec2RouteTableAlreadyAssociatedError(rtbID string) *AWSError {
	return &AWSError{
		Code:       "Resource.AlreadyAssociated",
		Message:    "the specified association for route table " + rtbID + " conflicts with an existing association",
		HTTPStatus: http.StatusBadRequest,
	}
}

// deleteSubnetRouteTableAssociations removes a deleted subnet's explicit route table association,
// which goes with the subnet, as its network ACL association does, so that the table can be
// deleted after it. The caller holds [EC2Plugin.sgMu].
func (p *EC2Plugin) deleteSubnetRouteTableAssociations(ctx context.Context, reqCtx *RequestContext, subnetID string) error {
	type holder struct {
		key string
		rtb EC2RouteTable
	}
	var held []holder
	err := ec2ScanRecords(ctx, p.state, "rtb:"+reqCtx.AccountID+"/"+reqCtx.Region+"/", func(k string, rtb EC2RouteTable) {
		for _, a := range rtb.Associations {
			if a.SubnetID == subnetID {
				held = append(held, holder{k, rtb})
				return
			}
		}
	})
	if err != nil {
		return fmt.Errorf("ec2 deleteSubnet route table associations: %w", err)
	}
	for _, h := range held {
		remaining := make([]EC2RTAssociation, 0, len(h.rtb.Associations))
		for _, a := range h.rtb.Associations {
			if a.SubnetID != subnetID {
				remaining = append(remaining, a)
			}
		}
		h.rtb.Associations = remaining
		if err := p.putEC2Record(ctx, h.key, h.rtb); err != nil {
			return fmt.Errorf("ec2 deleteSubnet route table associations: %w", err)
		}
	}
	return nil
}

// disassociateRouteTable removes a subnet or gateway association.
//
// AssociationId is "Required: Yes" on API_DisassociateRouteTable, and one naming no association
// is InvalidAssociationID.NotFound ([ec2RouteTableAssociationIDKind]). The main association is
// InvalidParameterValue: a VPC always has a main route table, and ReplaceRouteTableAssociation is
// the operation that moves it to another table.
func (p *EC2Plugin) disassociateRouteTable(reqCtx *RequestContext, req *AWSRequest) (*AWSResponse, error) {
	assocID := req.Params["AssociationId"]
	if assocID == "" {
		return nil, ec2MissingParameter("AssociationId")
	}
	ctx := context.Background()
	p.sgMu.Lock()
	defer p.sgMu.Unlock()
	var (
		holderKey string
		holder    EC2RouteTable
		main      bool
	)
	err := ec2ScanRecords(ctx, p.state, "rtb:"+reqCtx.AccountID+"/"+reqCtx.Region+"/", func(k string, rtb EC2RouteTable) {
		for _, a := range rtb.Associations {
			if a.AssociationID == assocID {
				holderKey, holder, main = k, rtb, a.Main
			}
		}
	})
	if err != nil {
		return nil, fmt.Errorf("ec2 disassociateRouteTable: %w", err)
	}
	if holderKey == "" {
		return nil, ec2RouteTableAssociationIDKind.notFoundError(assocID)
	}
	if main {
		// EC2's observed wording (aws/aws-cli#1549, hashicorp/terraform#5423); no AWS page
		// publishes one. ReplaceRouteTableAssociation is what moves the main association.
		return nil, &AWSError{
			Code:       "InvalidParameterValue",
			Message:    "cannot disassociate the main route table association " + assocID,
			HTTPStatus: http.StatusBadRequest,
		}
	}
	remaining := make([]EC2RTAssociation, 0, len(holder.Associations))
	for _, a := range holder.Associations {
		if a.AssociationID != assocID {
			remaining = append(remaining, a)
		}
	}
	holder.Associations = remaining
	if err := p.putEC2Record(ctx, holderKey, holder); err != nil {
		return nil, fmt.Errorf("ec2 disassociateRouteTable: %w", err)
	}
	type response struct {
		XMLName xml.Name `xml:"DisassociateRouteTableResponse"`
		XMLNS   string   `xml:"xmlns,attr"`
		Return  bool     `xml:"return"`
	}
	return ec2XMLResponse(http.StatusOK, response{XMLNS: "http://ec2.amazonaws.com/doc/2016-11-15/", Return: true})
}

// deleteRouteTable deletes a route table that has no associations.
//
// API_DeleteRouteTable: "You must disassociate the route table from any subnets before you can
// delete it. You can't delete the main route table." Either is DependencyViolation, with EC2's
// observed wording, "The routeTable 'rtb-…' has dependencies and cannot be deleted."
// (ansible/ansible#8666, localstack/aws-cdk-local#52); no AWS page publishes one. A gateway
// association holds the table the same way a subnet association does. The main route table goes
// with its VPC ([EC2Plugin.vpcDependents]). A gateway endpoint associated with the table stops
// listing it ([EC2Plugin.dropEndpointRouteTable]).
func (p *EC2Plugin) deleteRouteTable(reqCtx *RequestContext, req *AWSRequest) (*AWSResponse, error) {
	rtbID := req.Params["RouteTableId"]
	if rtbID == "" {
		return nil, ec2MissingParameter("RouteTableId")
	}
	ctx := context.Background()
	p.sgMu.Lock()
	defer p.sgMu.Unlock()
	key := ec2RouteTableKey(reqCtx.AccountID, reqCtx.Region, rtbID)
	rtb, found, err := p.loadRouteTable(ctx, key)
	if err != nil {
		return nil, fmt.Errorf("ec2 deleteRouteTable: %w", err)
	}
	if lookupErr := ec2RequireResource(ec2RouteTableIDKind, rtbID, found); lookupErr != nil {
		return nil, lookupErr
	}
	if len(rtb.Associations) > 0 {
		return nil, &AWSError{
			Code:       "DependencyViolation",
			Message:    "The routeTable '" + rtbID + "' has dependencies and cannot be deleted.",
			HTTPStatus: http.StatusBadRequest,
		}
	}
	j := p.newWriteJournal(ctx)
	if err := p.dropEndpointRouteTable(ctx, j, reqCtx, rtbID); err != nil {
		return nil, j.fail(fmt.Errorf("ec2 deleteRouteTable: %w", err))
	}
	if err := j.del(key); err != nil {
		return nil, j.fail(fmt.Errorf("ec2 deleteRouteTable: %w", err))
	}
	type response struct {
		XMLName xml.Name `xml:"DeleteRouteTableResponse"`
		XMLNS   string   `xml:"xmlns,attr"`
		Return  bool     `xml:"return"`
	}
	return ec2XMLResponse(http.StatusOK, response{XMLNS: "http://ec2.amazonaws.com/doc/2016-11-15/", Return: true})
}
