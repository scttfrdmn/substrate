package emulator

import (
	"context"
	"fmt"
	"net/http"
	"strings"
)

// Requester-managed network interfaces (#1739, #1718).
//
// The EC2 User Guide's "Requester-managed network interfaces": "A requester-managed network
// interface is a network interface that an AWS service creates in your VPC on your behalf. The
// network interface is associated with a resource for another service, such as a DB instance from
// Amazon RDS, a NAT gateway, or an interface VPC endpoint from AWS PrivateLink." Substrate creates
// two: one for every NAT gateway, and one for each subnet of an interface VPC endpoint. Each is a
// stored interface record (ec2_eni.go) flagged [EC2NetworkInterfaceRecord.RequesterManaged], so
// DescribeNetworkInterfaces, the subnet's address book and DeleteSubnet's and
// DeleteSecurityGroup's dependency checks see it as they see any other interface.
//
// The same page fixes what a caller may do with one: "You can view the requester-managed network
// interfaces in your account and you can add or remove tags. However, you can't perform the
// following actions on a requester-managed network interface: Modify network interface
// attributes; Attach or detach the network interface; …" and "When you delete the resource
// associated with a requester-managed network interface, the AWS service detaches the network
// interface and deletes it." ModifyNetworkInterfaceAttribute, DetachNetworkInterface and
// DeleteNetworkInterface therefore refuse one, AttachNetworkInterface refuses it as in use, and
// CreateTags and DeleteTags apply to it. DeleteNatGateway and DeleteVpcEndpoints delete the
// interfaces their resource holds.
//
// # What one reports
//
// The members are the ones captured responses show. A NAT gateway's interface
// (aws/aws-sdk-java-v2#5691, Stack Overflow 65858103): description "Interface for NAT Gateway
// nat-…", interfaceType nat_gateway, requesterManaged true, status in-use, sourceDestCheck false,
// no security groups, and an attachment at device index 1 whose instanceOwnerId is amazon-aws,
// whose deleteOnTermination is false and whose ID begins ela-attach-. An interface endpoint's
// carries "VPC Endpoint Interface vpce-…", the description the User Guide's console walkthrough
// gives, interfaceType vpc_endpoint (that page's CLI sample), and the endpoint's security groups;
// its attachment is the same shape as a NAT gateway's, which is substrate's reading, since no
// captured response shows one.
//
// requesterId is the "alias or AWS account ID of the principal or service that created the network
// interface". The values are the ones those captures show for each service; AWS's differ by
// Region, and substrate reports the same in every Region.
//
// # NAT gateways an older build recorded
//
// A NAT gateway stored before it carried an interface has none, and its interface is synthesized
// at read time with no draw ([ec2LegacyNatInterfaces]): the ID is eni- and the gateway's own hex
// suffix, and the attachment ID ela-attach- and the same suffix, so two reads agree and a replay
// agrees with both.

// Requester IDs reported on a requester-managed interface, per creating service.
const (
	ec2NatGatewayRequesterID  = "213236389121"
	ec2VpcEndpointRequesterID = "727180483921"
)

// ec2RequesterManagedOwner is the instanceOwnerId a requester-managed interface's attachment
// reports.
const ec2RequesterManagedOwner = "amazon-aws"

// ec2RequesterManagedDeviceIndex is the device index a requester-managed interface's attachment
// reports.
const ec2RequesterManagedDeviceIndex = 1

// Interface types of the requester-managed interfaces substrate creates.
const (
	ec2InterfaceTypeNatGateway  = "nat_gateway"
	ec2InterfaceTypeVpcEndpoint = "vpc_endpoint"
)

// generateManagedAttachmentID mints a requester-managed interface's attachment ID, "ela-attach-"
// and 16 hex characters.
func generateManagedAttachmentID(m *IDMint) string {
	return "ela-attach-" + m.Hex(8)
}

// ec2ManagedAttachmentPrefix is the prefix of a requester-managed interface's attachment ID.
const ec2ManagedAttachmentPrefix = "ela-attach-"

// ec2RequesterManagedInterface returns the stored interface a service creates for a resource in
// subnet, holding addr: in-use, attached at [ec2RequesterManagedDeviceIndex], and flagged
// requester-managed. eniID and attachmentID are drawn by the caller, and attachTime is the
// resource's creation time as AWS renders it.
func ec2RequesterManagedInterface(
	reqCtx *RequestContext, subnet EC2Subnet, eniID, attachmentID, addr, attachTime string,
) EC2NetworkInterfaceRecord {
	return EC2NetworkInterfaceRecord{
		NetworkInterfaceID: eniID,
		SubnetID:           subnet.SubnetID,
		VPCID:              subnet.VPCID,
		AvailabilityZone:   subnet.AvailabilityZone,
		PrivateIPAddress:   addr,
		PrivateDNSName:     ec2PrivateDNSName(addr, reqCtx.Region),
		Status:             "in-use",
		RequesterManaged:   true,
		Attachment: &EC2NetworkInterfaceAttachment{
			AttachmentID: attachmentID,
			DeviceIndex:  ec2RequesterManagedDeviceIndex,
			AttachTime:   attachTime,
		},
		AccountID: reqCtx.AccountID,
		Region:    reqCtx.Region,
	}
}

// ec2NatGatewayInterface returns the interface a NAT gateway holds, as it is stored.
func ec2NatGatewayInterface(reqCtx *RequestContext, subnet EC2Subnet, gw EC2NATGateway, attachmentID string) EC2NetworkInterfaceRecord {
	rec := ec2RequesterManagedInterface(reqCtx, subnet, gw.NetworkInterfaceID, attachmentID, gw.PrivateIP, gw.CreateTime)
	rec.Description = "Interface for NAT Gateway " + gw.NatGatewayID
	rec.InterfaceType = ec2InterfaceTypeNatGateway
	rec.SourceDestCheckDisabled = true
	rec.RequesterID = ec2NatGatewayRequesterID
	return rec
}

// ec2LegacyNatInterfaceID is the interface ID a NAT gateway an older build recorded reports: eni-
// and the gateway's hex suffix.
func ec2LegacyNatInterfaceID(natID string) string {
	return "eni-" + strings.TrimPrefix(natID, "nat-")
}

// ec2NatInterfaceID is the interface gw reports in its natGatewayAddressSet: the stored one, or
// the one synthesized for a gateway an older build recorded.
func ec2NatInterfaceID(gw EC2NATGateway) string {
	if gw.NetworkInterfaceID != "" {
		return gw.NetworkInterfaceID
	}
	return ec2LegacyNatInterfaceID(gw.NatGatewayID)
}

// ec2LegacyNatInterfaces synthesizes the interfaces of the account and Region's NAT gateways
// that an older build recorded with none, for every gateway not yet deleted. Nothing is written.
func (p *EC2Plugin) ec2LegacyNatInterfaces(ctx context.Context, reqCtx *RequestContext) ([]EC2NetworkInterfaceRecord, error) {
	scope := reqCtx.AccountID + "/" + reqCtx.Region + "/"
	var gateways []EC2NATGateway
	if err := ec2ScanRecords(ctx, p.state, "nat:"+scope, func(_ string, gw EC2NATGateway) {
		if gw.NetworkInterfaceID == "" && gw.State != "deleted" {
			gateways = append(gateways, gw)
		}
	}); err != nil {
		return nil, fmt.Errorf("ec2 older NAT gateway interfaces: %w", err)
	}
	if len(gateways) == 0 {
		return nil, nil
	}
	subnets := map[string]EC2Subnet{}
	if err := ec2ScanRecords(ctx, p.state, "subnet:"+scope, func(_ string, s EC2Subnet) {
		subnets[s.SubnetID] = s
	}); err != nil {
		return nil, fmt.Errorf("ec2 older NAT gateway subnets: %w", err)
	}
	out := make([]EC2NetworkInterfaceRecord, 0, len(gateways))
	for _, gw := range gateways {
		subnet, ok := subnets[gw.SubnetID]
		if !ok {
			subnet = EC2Subnet{SubnetID: gw.SubnetID, VPCID: gw.VPCID}
		}
		legacy := gw
		legacy.NetworkInterfaceID = ec2LegacyNatInterfaceID(gw.NatGatewayID)
		out = append(out, ec2NatGatewayInterface(reqCtx, subnet, legacy,
			ec2ManagedAttachmentPrefix+strings.TrimPrefix(gw.NatGatewayID, "nat-")))
	}
	return out, nil
}

// ec2ManagedAttachmentDetachError refuses DetachNetworkInterface naming a requester-managed
// interface's attachment, with EC2's observed answer (boto/boto3#2218,
// aws-samples/aws-modern-application-workshop#56); no AWS page publishes it.
func ec2ManagedAttachmentDetachError() *AWSError {
	return &AWSError{
		Code:       "OperationNotPermitted",
		Message:    "You are not allowed to manage 'ela-attach' attachments.",
		HTTPStatus: http.StatusBadRequest,
	}
}

// ec2RequesterManagedDeleteError refuses DeleteNetworkInterface naming a requester-managed
// interface, with the answer AWS re:Post's "How do I delete an elastic network interface?"
// knowledge-center article quotes for one: InvalidParameterValue with the message "Network
// interface 'eni-…' is currently in use.".
func ec2RequesterManagedDeleteError(eniID string) *AWSError {
	return &AWSError{
		Code:       "InvalidParameterValue",
		Message:    "Network interface '" + eniID + "' is currently in use.",
		HTTPStatus: http.StatusBadRequest,
	}
}

// ec2RequesterManagedModifyError refuses ModifyNetworkInterfaceAttribute naming a
// requester-managed interface. A security-group change gets the message the Lambda developer
// guide's "Troubleshoot networking issues" page quotes for a function's interface, "The security
// group can not be modified for this type of interface"; any other attribute gets substrate's own
// message, since no source shows one.
func ec2RequesterManagedModifyError(groups bool) *AWSError {
	message := "The attributes of a requester-managed network interface cannot be modified."
	if groups {
		message = "The security group can not be modified for this type of interface"
	}
	return &AWSError{Code: "OperationNotPermitted", Message: message, HTTPStatus: http.StatusBadRequest}
}
