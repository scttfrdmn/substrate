package emulator_test

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestEC2VpcEndpoints_BesideAnEKSClusterSecurityGroup checks how VPC endpoints sit beside the
// cluster security group EKS writes into EC2 (#1718, #1716). An endpoint that does not carry the
// group leaves DeleteCluster free to delete it, and the VPC deletable once the endpoints are gone;
// an interface endpoint that carries it holds it past DeleteCluster, as any network interface
// does, until the endpoint is deleted and the group's owner deletes it.
func TestEC2VpcEndpoints_BesideAnEKSClusterSecurityGroup(t *testing.T) {
	t.Parallel()
	groupListed := func(e *eksEnv, sgID string) bool {
		var doc struct {
			IDs []string `xml:"securityGroupInfo>item>groupId"`
		}
		e.ec2XML("DescribeSecurityGroups", map[string]string{"Filter.1.Name": "group-id", "Filter.1.Value.1": sgID}, &doc)
		return len(doc.IDs) == 1
	}
	endpoints := func(e *eksEnv, groups ...string) (gateway, iface string) {
		var rtbs struct {
			IDs []string `xml:"routeTableSet>item>routeTableId"`
		}
		e.ec2XML("DescribeRouteTables", map[string]string{"Filter.1.Name": "vpc-id", "Filter.1.Value.1": e.vpc}, &rtbs)
		require.Len(t, rtbs.IDs, 1)
		var gw, ifc struct {
			ID string `xml:"vpcEndpoint>vpcEndpointId"`
		}
		e.ec2XML("CreateVpcEndpoint", map[string]string{
			"VpcId": e.vpc, "ServiceName": "com.amazonaws.us-east-1.s3", "RouteTableId.1": rtbs.IDs[0],
		}, &gw)
		params := map[string]string{
			"VpcId": e.vpc, "VpcEndpointType": "Interface", "ServiceName": "com.amazonaws.us-east-1.ecr.api",
			"SubnetId.1": e.subnetA, "SubnetId.2": e.subnetB, "PrivateDnsEnabled": "false",
		}
		for i, g := range groups {
			params[fmt.Sprintf("SecurityGroupId.%d", i+1)] = g
		}
		e.ec2XML("CreateVpcEndpoint", params, &ifc)
		return gw.ID, ifc.ID
	}

	t.Run("endpoints not carrying the group", func(t *testing.T) {
		t.Parallel()
		e := newEKSEnv(t)
		sgID := e.cluster("beside", nil)["resourcesVpcConfig"].(map[string]any)["clusterSecurityGroupId"].(string)
		gw, ifc := endpoints(e)

		e.ok("DELETE", "/clusters/beside", nil)
		assert.False(t, groupListed(e, sgID), "DeleteCluster deletes the cluster security group")

		e.ec2XML("DeleteVpcEndpoints", map[string]string{"VpcEndpointId.1": gw, "VpcEndpointId.2": ifc}, nil)
		for _, subnet := range []string{e.subnetA, e.subnetB, e.subnetA2} {
			e.ec2XML("DeleteSubnet", map[string]string{"SubnetId": subnet}, nil)
		}
		e.ec2XML("DeleteVpc", map[string]string{"VpcId": e.vpc}, nil)
	})

	t.Run("an interface endpoint carrying the group", func(t *testing.T) {
		t.Parallel()
		e := newEKSEnv(t)
		sgID := e.cluster("carried", nil)["resourcesVpcConfig"].(map[string]any)["clusterSecurityGroupId"].(string)
		_, ifc := endpoints(e, sgID)

		e.ok("DELETE", "/clusters/carried", nil)
		assert.True(t, groupListed(e, sgID), "the endpoint's interfaces hold the group past DeleteCluster")

		e.ec2XML("DeleteVpcEndpoints", map[string]string{"VpcEndpointId.1": ifc}, nil)
		e.ec2XML("DeleteSecurityGroup", map[string]string{"GroupId": sgID}, nil)
		assert.False(t, groupListed(e, sgID))
	})
}
