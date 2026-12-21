package emulator

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/xml"
	"net/http"
	"sort"
	"strconv"
)

// AWS-managed prefix lists (#1718): DescribePrefixLists, DescribeManagedPrefixLists and
// GetManagedPrefixListEntries.
//
// A gateway endpoint routes to its service through a prefix list, "a set of one or more CIDR
// blocks" AWS maintains for the service in each Region: the route a gateway endpoint adds to a route
// table names the list as its destination, and a security group rule can name it as a source or
// destination. The Terraform AWS provider reads the list back for every aws_vpc_endpoint (its
// cidr_blocks and prefix_list_id attributes, through DescribePrefixLists filtered by
// prefix-list-name), and data.aws_prefix_list and data.aws_ec2_managed_prefix_list resolve one by
// name.
//
// Substrate holds the two gateway services' lists, Amazon S3's and DynamoDB's, as a fixed catalog
// with nothing stored: com.amazonaws.{region}.s3 and com.amazonaws.{region}.dynamodb, in every
// Region. A list's ID is pl- and eight hex characters derived from its Region and name
// ([ec2PrefixListID]), so it is the same in every account and on every run, as an AWS-managed
// list's is. The CIDR blocks are a few of the service's us-east-1 ranges in AWS's published
// ip-ranges.json, the same set in every Region; AWS's lists hold more ranges and differ by Region,
// and substrate carries no traffic for the difference to matter. Customer-managed prefix lists
// (CreateManagedPrefixList) are not modeled.

// ec2AWSPrefixListOwner is the ownerId of an AWS-managed prefix list.
const ec2AWSPrefixListOwner = "AWS"

// ec2AWSPrefixListCIDRs are the representative CIDR blocks of each gateway service's prefix list,
// keyed by the service's name suffix.
func ec2AWSPrefixListCIDRs() map[string][]string {
	return map[string][]string{
		"dynamodb": {"3.218.180.0/22", "3.218.184.0/22", "52.94.0.0/22", "52.119.224.0/20"},
		"s3":       {"3.5.0.0/19", "16.182.0.0/16", "52.216.0.0/15", "54.231.0.0/16"},
	}
}

// ec2PrefixList is one AWS-managed prefix list in a Region.
type ec2PrefixList struct {
	// ID is the pl- ID.
	ID string

	// Name is the list's name, the service name it routes to.
	Name string

	// CIDRs are the list's entries.
	CIDRs []string
}

// ec2PrefixListID derives an AWS-managed prefix list's ID from its Region and name.
func ec2PrefixListID(region, name string) string {
	sum := sha256.Sum256([]byte("prefix-list/" + region + "/" + name))
	return "pl-" + hex.EncodeToString(sum[:4])
}

// ec2AWSPrefixLists returns region's AWS-managed prefix lists, ordered by name.
func ec2AWSPrefixLists(region string) []ec2PrefixList {
	cidrs := ec2AWSPrefixListCIDRs()
	services := make([]string, 0, len(cidrs))
	for svc := range cidrs {
		services = append(services, svc)
	}
	sort.Strings(services)
	out := make([]ec2PrefixList, 0, len(services))
	for _, svc := range services {
		name := ec2AWSServiceName(region, svc)
		out = append(out, ec2PrefixList{ID: ec2PrefixListID(region, name), Name: name, CIDRs: cidrs[svc]})
	}
	return out
}

// ec2PrefixListForService returns the prefix list a gateway endpoint to serviceName routes
// through, and whether there is one.
func ec2PrefixListForService(region, serviceName string) (ec2PrefixList, bool) {
	for _, pl := range ec2AWSPrefixLists(region) {
		if pl.Name == serviceName {
			return pl, true
		}
	}
	return ec2PrefixList{}, false
}

// ec2PrefixListIDKind is the pl- family as DescribePrefixLists answers it. The Malformed code is
// the client-error table's; the NotFound code is spelled InvalidPrefixListId.NotFound, the casing
// the Terraform AWS provider's findPrefixLists handles for this operation, where the table spells
// it InvalidPrefixListID.NotFound ([ec2ManagedPrefixListIDKind]).
var ec2PrefixListIDKind = ec2IDKind{
	Prefix: "pl-", NotFound: "InvalidPrefixListId.NotFound",
	Malformed: "InvalidPrefixListId.Malformed", Noun: "prefix list",
}

// ec2ManagedPrefixListIDKind is the pl- family as DescribeManagedPrefixLists and
// GetManagedPrefixListEntries answer it, with the client-error table's InvalidPrefixListID.NotFound
// ("The specified prefix list ID does not exist."), which the Terraform AWS provider's
// findManagedPrefixLists and findManagedPrefixListEntries handle.
var ec2ManagedPrefixListIDKind = ec2IDKind{
	Prefix: "pl-", NotFound: "InvalidPrefixListID.NotFound",
	Malformed: "InvalidPrefixListId.Malformed", Noun: "prefix list",
}

// ec2PrefixListFilterSpec is DescribePrefixLists' filter set, from
// https://docs.aws.amazon.com/AWSEC2/latest/APIReference/API_DescribePrefixLists.html. Both
// documented names are evaluated.
func ec2PrefixListFilterSpec() ec2FilterSpec {
	return ec2FilterSpec{evaluated: []string{"prefix-list-id", "prefix-list-name"}}
}

// ec2ManagedPrefixListFilterSpec is DescribeManagedPrefixLists' filter set, from
// https://docs.aws.amazon.com/AWSEC2/latest/APIReference/API_DescribeManagedPrefixLists.html.
// Every documented name is evaluated.
func ec2ManagedPrefixListFilterSpec() ec2FilterSpec {
	return ec2FilterSpec{evaluated: []string{"owner-id", "prefix-list-id", "prefix-list-name"}}
}

// ec2PrefixListMatches evaluates one prefix-list filter.
func ec2PrefixListMatches(pl ec2PrefixList, name string, values []string) bool {
	switch name {
	case "prefix-list-id":
		return ec2FilterAccepts(values, pl.ID)
	case "prefix-list-name":
		return ec2FilterAccepts(values, pl.Name)
	case "owner-id":
		return ec2FilterAccepts(values, ec2AWSPrefixListOwner)
	default:
		return true
	}
}

// ec2SelectPrefixLists returns region's prefix lists that ids and filters select, refusing an ID
// that is malformed or names no list with kind's codes.
func ec2SelectPrefixLists(region string, ids []string, filters map[string][]string, kind ec2IDKind) ([]ec2PrefixList, error) {
	want := newEC2IDFilter(ids, kind)
	if err := want.validate(); err != nil {
		return nil, err
	}
	var out []ec2PrefixList
	for _, pl := range ec2AWSPrefixLists(region) {
		if !want.match(pl.ID) {
			continue
		}
		selected := true
		for name, values := range filters {
			if !ec2PrefixListMatches(pl, name, values) {
				selected = false
				break
			}
		}
		if selected {
			out = append(out, pl)
		}
	}
	if err := want.unresolved(); err != nil {
		return nil, err
	}
	return out, nil
}

// ec2PrefixListSetItem renders a PrefixList.
type ec2PrefixListSetItem struct {
	// Name is the list's name.
	Name string `xml:"prefixListName"`

	// ID is the list's ID.
	ID string `xml:"prefixListId"`

	// CIDRs are the list's CIDR blocks.
	CIDRs []string `xml:"cidrSet>item"`
}

// describePrefixLists handles DescribePrefixLists: the Region's AWS-managed prefix lists, narrowed
// by PrefixListId.N and Filter.N, one page at a time. The page publishes no MaxResults range, so the
// bounds are [ec2MinUnpublishedMaxResults] with no ceiling.
func (p *EC2Plugin) describePrefixLists(reqCtx *RequestContext, req *AWSRequest) (*AWSResponse, error) {
	maxResults, awsErr := ec2MaxResults(req.Params, ec2MinUnpublishedMaxResults, ec2NoMaxResultsCeiling)
	if awsErr != nil {
		return nil, awsErr
	}
	offset, awsErr := ec2NextTokenOffset(req.Params)
	if awsErr != nil {
		return nil, awsErr
	}
	if err := ec2PrefixListFilterSpec().check(req.Params); err != nil {
		return nil, err
	}
	lists, err := ec2SelectPrefixLists(reqCtx.Region, extractIndexedParams(req.Params, "PrefixListId"),
		extractEC2Filters(req.Params), ec2PrefixListIDKind)
	if err != nil {
		return nil, err
	}
	type response struct {
		XMLName     xml.Name               `xml:"DescribePrefixListsResponse"`
		XMLNS       string                 `xml:"xmlns,attr"`
		PrefixLists []ec2PrefixListSetItem `xml:"prefixListSet>item"`
		NextToken   string                 `xml:"nextToken,omitempty"`
	}
	resp := response{XMLNS: ec2XMLNS}
	for _, pl := range lists {
		resp.PrefixLists = append(resp.PrefixLists, ec2PrefixListSetItem{Name: pl.Name, ID: pl.ID, CIDRs: pl.CIDRs})
	}
	resp.PrefixLists, resp.NextToken = ec2Page(resp.PrefixLists, offset, maxResults)
	return ec2XMLResponse(http.StatusOK, resp)
}

// ec2ManagedPrefixListItem renders a ManagedPrefixList, in the member order AWS's
// DescribeManagedPrefixLists sample shows.
type ec2ManagedPrefixListItem struct {
	// AddressFamily is IPv4.
	AddressFamily string `xml:"addressFamily"`

	// MaxEntries is the list's entry limit, its entry count for an AWS-managed list.
	MaxEntries int `xml:"maxEntries"`

	// OwnerID is AWS.
	OwnerID string `xml:"ownerId"`

	// ARN is the list's ARN.
	ARN string `xml:"prefixListArn"`

	// ID is the list's ID.
	ID string `xml:"prefixListId"`

	// Name is the list's name.
	Name string `xml:"prefixListName"`

	// State is create-complete.
	State string `xml:"state"`

	// Version is the list's version, 1.
	Version int `xml:"version"`
}

// ec2ManagedPrefixListXML renders pl. An AWS-managed list's ARN carries "aws" in its account
// field, and its version is 1, since substrate's lists never change.
func ec2ManagedPrefixListXML(region string, pl ec2PrefixList) ec2ManagedPrefixListItem {
	return ec2ManagedPrefixListItem{
		AddressFamily: "IPv4",
		MaxEntries:    len(pl.CIDRs),
		OwnerID:       ec2AWSPrefixListOwner,
		ARN:           "arn:aws:ec2:" + region + ":aws:prefix-list/" + pl.ID,
		ID:            pl.ID,
		Name:          pl.Name,
		State:         "create-complete",
		Version:       1,
	}
}

// describeManagedPrefixLists handles DescribeManagedPrefixLists: the Region's AWS-managed prefix
// lists, narrowed by PrefixListId.N and Filter.N, in pages of the published 1 to 100.
func (p *EC2Plugin) describeManagedPrefixLists(reqCtx *RequestContext, req *AWSRequest) (*AWSResponse, error) {
	maxResults, awsErr := ec2MaxResults(req.Params, ec2MinUnpublishedMaxResults, ec2MaxPublishedMaxResults100)
	if awsErr != nil {
		return nil, awsErr
	}
	offset, awsErr := ec2NextTokenOffset(req.Params)
	if awsErr != nil {
		return nil, awsErr
	}
	if err := ec2ManagedPrefixListFilterSpec().check(req.Params); err != nil {
		return nil, err
	}
	lists, err := ec2SelectPrefixLists(reqCtx.Region, extractIndexedParams(req.Params, "PrefixListId"),
		extractEC2Filters(req.Params), ec2ManagedPrefixListIDKind)
	if err != nil {
		return nil, err
	}
	type response struct {
		XMLName     xml.Name                   `xml:"DescribeManagedPrefixListsResponse"`
		XMLNS       string                     `xml:"xmlns,attr"`
		PrefixLists []ec2ManagedPrefixListItem `xml:"prefixListSet>item"`
		NextToken   string                     `xml:"nextToken,omitempty"`
	}
	resp := response{XMLNS: ec2XMLNS}
	for _, pl := range lists {
		resp.PrefixLists = append(resp.PrefixLists, ec2ManagedPrefixListXML(reqCtx.Region, pl))
	}
	resp.PrefixLists, resp.NextToken = ec2Page(resp.PrefixLists, offset, maxResults)
	return ec2XMLResponse(http.StatusOK, resp)
}

// ec2PrefixListEntryItem renders a PrefixListEntry. An AWS-managed list's entries carry no
// description.
type ec2PrefixListEntryItem struct {
	// CIDR is the entry's CIDR block.
	CIDR string `xml:"cidr"`
}

// getManagedPrefixListEntries handles GetManagedPrefixListEntries: the entries of the AWS-managed
// prefix list PrefixListId names, in pages of the published 1 to 100.
//
// TargetVersion selects "the version of the prefix list for which to return the entries"; an
// AWS-managed list substrate holds has only version 1, so any other version is refused with
// InvalidParameterValue, whose message is substrate's own.
func (p *EC2Plugin) getManagedPrefixListEntries(reqCtx *RequestContext, req *AWSRequest) (*AWSResponse, error) {
	id := req.Params["PrefixListId"]
	if id == "" {
		return nil, ec2MissingParameter("PrefixListId")
	}
	maxResults, awsErr := ec2MaxResults(req.Params, ec2MinUnpublishedMaxResults, ec2MaxPublishedMaxResults100)
	if awsErr != nil {
		return nil, awsErr
	}
	offset, awsErr := ec2NextTokenOffset(req.Params)
	if awsErr != nil {
		return nil, awsErr
	}
	lists, err := ec2SelectPrefixLists(reqCtx.Region, []string{id}, nil, ec2ManagedPrefixListIDKind)
	if err != nil {
		return nil, err
	}
	if v := req.Params["TargetVersion"]; v != "" {
		if n, convErr := strconv.Atoi(v); convErr != nil || n != 1 {
			return nil, ec2InvalidParameterValue("TargetVersion", v, "The prefix list has only version 1.")
		}
	}
	type response struct {
		XMLName   xml.Name                 `xml:"GetManagedPrefixListEntriesResponse"`
		XMLNS     string                   `xml:"xmlns,attr"`
		Entries   []ec2PrefixListEntryItem `xml:"entrySet>item"`
		NextToken string                   `xml:"nextToken,omitempty"`
	}
	resp := response{XMLNS: ec2XMLNS}
	for _, cidr := range lists[0].CIDRs {
		resp.Entries = append(resp.Entries, ec2PrefixListEntryItem{CIDR: cidr})
	}
	resp.Entries, resp.NextToken = ec2Page(resp.Entries, offset, maxResults)
	return ec2XMLResponse(http.StatusOK, resp)
}
