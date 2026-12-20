package emulator

import (
	"context"
	"encoding/xml"
	"fmt"
	"net/http"
)

// ec2AddressAttributeDomainName is the one AddressAttributeName API_DescribeAddressesAttribute
// publishes ("Valid Values: domain-name").
const ec2AddressAttributeDomainName = "domain-name"

// ec2MinAddressAttributeResults is API_DescribeAddressesAttribute's published MaxResults floor,
// from "Valid Range: Minimum value of 1. Maximum value of 1000."; the ceiling is
// [ec2MaxPublishedMaxResults1000].
const ec2MinAddressAttributeResults = 1

// ec2AddressAttributeItem renders one API_AddressAttribute.
//
// ptrRecord and ptrRecordUpdate are never rendered: substrate models no reverse DNS for an
// Elastic IP address (ModifyAddressAttribute is not routed), so no address carries a PTR record,
// and the page marks both members "Required: No".
type ec2AddressAttributeItem struct {
	// PublicIP is the address.
	PublicIP string `xml:"publicIp"`

	// AllocationID is the address's allocation ID.
	AllocationID string `xml:"allocationId"`
}

// describeAddressesAttribute reports the domain-name attribute of the account's Elastic IP
// addresses in the region, narrowed by AllocationId.N, one page at a time (#1736).
//
// Terraform's aws_eip reads it after every create and refresh, so an unrouted operation failed
// every NAT gateway's address. An address carries no PTR record, so each item is its allocation
// ID and public IP alone.
//
// Attribute is "Required: No" with "Valid Values: domain-name"; any other value is
// InvalidParameterValue, the client-error table's code for a value that "is not valid, is
// unsupported, or cannot be used", with substrate's own message. An AllocationId.N naming
// nothing is the allocation kind's InvalidAllocationID.NotFound, as at DescribeAddresses.
// MaxResults takes the published 1–1000 range ([ec2MinAddressAttributeResults]), and NextToken is
// the shared offset token.
func (p *EC2Plugin) describeAddressesAttribute(reqCtx *RequestContext, req *AWSRequest) (*AWSResponse, error) {
	if attr := req.Params["Attribute"]; attr != "" && attr != ec2AddressAttributeDomainName {
		return nil, &AWSError{
			Code:       "InvalidParameterValue",
			Message:    fmt.Sprintf("Value (%s) for parameter Attribute is invalid; the valid value is %s", attr, ec2AddressAttributeDomainName),
			HTTPStatus: http.StatusBadRequest,
		}
	}
	maxResults, awsErr := ec2MaxResults(req.Params, ec2MinAddressAttributeResults, ec2MaxPublishedMaxResults1000)
	if awsErr != nil {
		return nil, awsErr
	}
	offset, awsErr := ec2NextTokenOffset(req.Params)
	if awsErr != nil {
		return nil, awsErr
	}
	ids := newEC2IDFilter(extractIndexedParams(req.Params, "AllocationId"), ec2AllocationIDKind)
	if err := ids.validate(); err != nil {
		return nil, err
	}
	var items []ec2AddressAttributeItem
	err := ec2ScanRecords(context.Background(), p.state, "eip:"+reqCtx.AccountID+"/"+reqCtx.Region+"/",
		func(_ string, eip EC2ElasticIP) {
			if ids.match(eip.AllocationID) {
				items = append(items, ec2AddressAttributeItem{PublicIP: eip.PublicIP, AllocationID: eip.AllocationID})
			}
		})
	if err != nil {
		return nil, fmt.Errorf("ec2 describeAddressesAttribute: %w", err)
	}
	if err := ids.unresolved(); err != nil {
		return nil, err
	}
	type response struct {
		XMLName   xml.Name                  `xml:"DescribeAddressesAttributeResponse"`
		XMLNS     string                    `xml:"xmlns,attr"`
		Addresses []ec2AddressAttributeItem `xml:"addressSet>item"`
		NextToken string                    `xml:"nextToken,omitempty"`
	}
	resp := response{XMLNS: "http://ec2.amazonaws.com/doc/2016-11-15/"}
	resp.Addresses, resp.NextToken = ec2Page(items, offset, maxResults)
	return ec2XMLResponse(http.StatusOK, resp)
}
