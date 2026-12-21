package emulator

import (
	"errors"
	"fmt"
)

// A cluster's cluster security group (#1716).
//
// EKS creates one security group for every cluster in the cluster's VPC, and Terraform modules tag
// it and add rules to it through clusterSecurityGroupId, so it exists in EC2 rather than only as an
// ID. The user guide's sec-group-reqs.html ("Default cluster security group") publishes what it
// holds:
//
//   - its name, eks-cluster-sg-{cluster}-{uniqueID}; the suffix is ten digits here, the form the
//     group names EKS creates are observed carrying;
//   - its tags, kubernetes.io/cluster/{cluster}=owned, aws:eks:cluster-name={cluster} and
//     Name={group name};
//   - inbound all traffic from itself and outbound all traffic to 0.0.0.0/0, plus, for Kubernetes
//     1.33 and later, outbound all traffic to itself for EFA.
//
// The page does not publish its description. The one here is the text EKS is observed setting
// (aws/containers-roadmap#977).
//
// aws:eks:cluster-name is a reserved key EC2 refuses from a caller, so the group is written through
// [EC2Plugin.createServiceSecurityGroup] rather than routed, as Auto Scaling launches through
// [EC2Plugin.launchInstances] to stamp its own reserved tag. Its ID and name suffix are drawn, in
// that order, from the request's "cluster-security-group" side stream. DeleteCluster deletes it.

// eksClusterSGDescription is the cluster security group's description, observed rather than
// published.
const eksClusterSGDescription = "EKS created security group applied to ENI that is attached to EKS Control Plane master nodes, as well as any managed workloads."

// ec2 returns the EC2 plugin the registry holds.
func (p *EKSPlugin) ec2() (*EC2Plugin, error) {
	if p.registry == nil {
		return nil, errors.New("eks: no plugin registry to reach EC2 through")
	}
	plugin, ok := p.registry.Plugin("ec2")
	if !ok {
		return nil, errors.New("eks: EC2 is not registered")
	}
	ec2, ok := plugin.(*EC2Plugin)
	if !ok {
		return nil, fmt.Errorf("eks: the registered ec2 plugin is %T, not *EC2Plugin", plugin)
	}
	return ec2, nil
}

// createClusterSG creates c's cluster security group in its VPC and returns its ID.
func (p *EKSPlugin) createClusterSG(reqCtx *RequestContext, c *EKSCluster) (string, error) {
	ec2, err := p.ec2()
	if err != nil {
		return "", err
	}
	stream := reqCtx.IDs.Stream("cluster-security-group")
	sgID := generateSGID(stream)
	name := "eks-cluster-sg-" + c.Name + "-" + stream.Digits(10)
	return ec2.createServiceSecurityGroup(reqCtx, sgID, serviceSecurityGroup{
		VpcID:       c.VpcConfig.VpcID,
		Name:        name,
		Description: eksClusterSGDescription,
		Tags: []EC2Tag{
			{Key: "Name", Value: name},
			{Key: "aws:eks:cluster-name", Value: c.Name},
			{Key: "kubernetes.io/cluster/" + c.Name, Value: "owned"},
		},
		SelfIngress: true,
		SelfEgress:  eksMinor(c.Version) >= 33,
	})
}

// deleteClusterSG deletes a cluster's security group, unless something still uses it, in which case
// it is left behind as EKS leaves it ([EC2Plugin.deleteServiceSecurityGroup]). An empty ID — a
// cluster recorded without one — deletes nothing.
func (p *EKSPlugin) deleteClusterSG(reqCtx *RequestContext, sgID string) error {
	if sgID == "" {
		return nil
	}
	ec2, err := p.ec2()
	if err != nil {
		return err
	}
	return ec2.deleteServiceSecurityGroup(reqCtx, sgID)
}
