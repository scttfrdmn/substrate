package emulator

import (
	"context"
	"encoding/json"
	"fmt"
)

// Security groups another service creates in a caller's VPC on its own behalf. EKS is the user: it
// creates every cluster's cluster security group, and tags it with the reserved aws:eks:cluster-name
// key, which EC2 refuses from a caller (see [ec2ReservedTagPrefix]). So the group cannot be created
// by routing CreateSecurityGroup and CreateTags; it is written here, through the same record and
// index a CreateSecurityGroup writes, which makes it indistinguishable from any other group to
// DescribeSecurityGroups, rule edits, CreateTags and the dependency check DeleteVpc runs.

// serviceSecurityGroup is what a service asks EC2 to create.
type serviceSecurityGroup struct {
	// VpcID is the VPC the group is created in; it must exist.
	VpcID string
	// Name and Description are the group's.
	Name        string
	Description string
	// Tags are stamped at creation, reserved keys included.
	Tags []EC2Tag
	// SelfIngress adds an inbound all-traffic rule whose source is the group itself.
	SelfIngress bool
	// SelfEgress adds an outbound all-traffic rule to the group itself, beside the all-traffic rule
	// to 0.0.0.0/0 every group gets.
	SelfEgress bool
}

// createServiceSecurityGroup writes a group with ID sgID on a service's behalf; the service mints the
// ID ([generateSGID]) from a stream of its own. It holds sgMu across the VPC check and the write, as CreateSecurityGroup does, and takes no
// other EC2 lock, so a caller may hold locks of its own service while calling it.
func (p *EC2Plugin) createServiceSecurityGroup(reqCtx *RequestContext, sgID string, spec serviceSecurityGroup) (string, error) {
	p.sgMu.Lock()
	defer p.sgMu.Unlock()
	ctx := context.Background()
	scope := reqCtx.AccountID + "/" + reqCtx.Region
	vpcData, err := p.state.Get(ctx, ec2Namespace, "vpc:"+scope+"/"+spec.VpcID)
	if err != nil {
		return "", fmt.Errorf("ec2 service security group get vpc: %w", err)
	}
	if reqErr := ec2RequireResource(ec2VPCIDKind, spec.VpcID, vpcData != nil); reqErr != nil {
		return "", reqErr
	}
	if err := p.refuseDuplicateGroupName(reqCtx, spec.VpcID, spec.Name); err != nil {
		return "", err
	}
	sg := EC2SecurityGroup{
		GroupID:     sgID,
		GroupName:   spec.Name,
		Description: spec.Description,
		VPCID:       spec.VpcID,
		AccountID:   reqCtx.AccountID,
		Region:      reqCtx.Region,
		EgressRules: []EC2IPPermission{{IPProtocol: "-1", IPRanges: []string{"0.0.0.0/0"}}},
		Tags:        spec.Tags,
	}
	self := []EC2UserIDGroupPair{{GroupID: sgID, UserID: reqCtx.AccountID}}
	if spec.SelfIngress {
		sg.IngressRules = []EC2IPPermission{{IPProtocol: "-1", UserIDGroupPairs: self}}
	}
	if spec.SelfEgress {
		sg.EgressRules = append(sg.EgressRules, EC2IPPermission{IPProtocol: "-1", UserIDGroupPairs: self})
	}
	if err := p.putEC2Record(ctx, "sg:"+scope+"/"+sgID, sg); err != nil {
		return "", fmt.Errorf("ec2 service security group: %w", err)
	}
	if err := p.appendToList(scope, "sg_ids", sgID); err != nil {
		return "", fmt.Errorf("ec2 service security group index: %w", err)
	}
	return sgID, nil
}

// deleteServiceSecurityGroup removes a group a service created, as the service's own delete does. A
// group already gone is not an error. A group still in use is left in place, by the rule
// DeleteSecurityGroup applies: "If you attempt to delete a security group that is associated with an
// instance or network interface, is referenced by another security group in the same VPC, or has a
// VPC association, the operation fails with DependencyViolation" (API_DeleteSecurityGroup). The
// service's own delete does not fail on that refusal: EKS completes DeleteCluster and leaves the
// cluster security group behind, still tagged, for its owner to delete once nothing uses it
// (observed, hashicorp/terraform-provider-aws#20925, eksctl-io/eksctl#5135). Leaving it keeps
// another group's rule from naming a group that does not exist. It holds sgMu, as
// DeleteSecurityGroup does, and takes no other EC2 lock.
func (p *EC2Plugin) deleteServiceSecurityGroup(reqCtx *RequestContext, sgID string) error {
	if sgID == "" {
		return nil
	}
	p.sgMu.Lock()
	defer p.sgMu.Unlock()
	ctx := context.Background()
	key := "sg:" + reqCtx.AccountID + "/" + reqCtx.Region + "/" + sgID
	raw, err := p.state.Get(ctx, ec2Namespace, key)
	if err != nil {
		return fmt.Errorf("ec2 delete service security group get: %w", err)
	}
	if raw == nil {
		return nil
	}
	var sg EC2SecurityGroup
	if err := json.Unmarshal(raw, &sg); err != nil {
		return fmt.Errorf("ec2 delete service security group unmarshal: %w", err)
	}
	inUse, err := p.securityGroupInUse(reqCtx, sg)
	if err != nil {
		return err
	}
	if inUse {
		return nil
	}
	if err := p.state.Delete(ctx, ec2Namespace, key); err != nil {
		return fmt.Errorf("ec2 delete service security group: %w", err)
	}
	return nil
}

// ec2SubnetFacts is what another service reads about a subnet: its VPC and Availability Zone.
type ec2SubnetFacts struct {
	SubnetID         string
	VpcID            string
	AvailabilityZone string
}

// ec2LookupSubnet reads a subnet's record directly from EC2's state, as Auto Scaling and FSx do. A
// subnet that is not there reports found false.
func ec2LookupSubnet(ctx context.Context, state StateManager, reqCtx *RequestContext, subnetID string) (ec2SubnetFacts, bool, error) {
	data, err := state.Get(ctx, ec2Namespace, "subnet:"+reqCtx.AccountID+"/"+reqCtx.Region+"/"+subnetID)
	if err != nil {
		return ec2SubnetFacts{}, false, fmt.Errorf("ec2 subnet lookup %s: %w", subnetID, err)
	}
	if data == nil {
		return ec2SubnetFacts{}, false, nil
	}
	var sub EC2Subnet
	if err := json.Unmarshal(data, &sub); err != nil {
		return ec2SubnetFacts{}, false, fmt.Errorf("ec2 subnet unmarshal %s: %w", subnetID, err)
	}
	return ec2SubnetFacts{SubnetID: subnetID, VpcID: sub.VPCID, AvailabilityZone: sub.AvailabilityZone}, true, nil
}

// ec2LookupVPCCIDR reads a VPC's primary IPv4 CIDR block from EC2's state, empty when the VPC is
// not there.
func ec2LookupVPCCIDR(ctx context.Context, state StateManager, reqCtx *RequestContext, vpcID string) (string, error) {
	data, err := state.Get(ctx, ec2Namespace, "vpc:"+reqCtx.AccountID+"/"+reqCtx.Region+"/"+vpcID)
	if err != nil {
		return "", fmt.Errorf("ec2 vpc lookup %s: %w", vpcID, err)
	}
	if data == nil {
		return "", nil
	}
	var vpc EC2VPC
	if err := json.Unmarshal(data, &vpc); err != nil {
		return "", fmt.Errorf("ec2 vpc unmarshal %s: %w", vpcID, err)
	}
	return vpc.CIDRBlock, nil
}
