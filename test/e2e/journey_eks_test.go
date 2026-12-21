package e2e_test

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/ec2"
	ec2types "github.com/aws/aws-sdk-go-v2/service/ec2/types"
	"github.com/aws/aws-sdk-go-v2/service/eks"
	ekstypes "github.com/aws/aws-sdk-go-v2/service/eks/types"

	emulator "github.com/scttfrdmn/substrate/emulator"
)

// eksJourneySeed posts a seed to the EKS control plane.
func eksJourneySeed(t *testing.T, ts *emulator.TestServer, path, body string) {
	t.Helper()
	resp, err := http.Post(ts.URL+path, "application/json", bytes.NewReader([]byte(body))) //nolint:noctx
	if err != nil {
		t.Fatalf("seed %s: %v", path, err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		t.Fatalf("seed %s: status %d", path, resp.StatusCode)
	}
}

// eksJourneyWait is the waiter delay a journey uses: the seeded countdowns advance per observation,
// not per second, so the SDK's 30-second default would only slow the test down.
const eksJourneyWait = time.Millisecond

// TestJourney_EKSWaiters drives the EKS SDK client and its waiters through a seeded lifecycle: a
// cluster CREATING for three observations, a node group, a Fargate profile and an add-on, an
// access entry with a policy whose ARN the client path-encodes, an update DescribeUpdate reports
// InProgress before Successful, and the deletes the *Deleted waiters wait out.
//
// The unit tests drive the plugin through hand-built requests. What only this level catches is the
// SDK's own encoding: its REST bindings (a principal ARN as a greedy path label, tagKeys as a
// repeated query member), its timestamp and error deserializers, and the waiter acceptors' JMESPath
// over the real response shapes.
func TestJourney_EKSWaiters(t *testing.T) {
	ts := emulator.StartTestServer(t)
	cfg, err := journeyConfig(ts)
	if err != nil {
		t.Fatalf("config: %v", err)
	}
	ctx := context.Background()
	ec2c := ec2.NewFromConfig(cfg)
	client := eks.NewFromConfig(cfg, func(o *eks.Options) { o.RetryMaxAttempts = 1 })

	vpc, err := ec2c.CreateVpc(ctx, &ec2.CreateVpcInput{CidrBlock: aws.String("10.80.0.0/16")})
	if err != nil {
		t.Fatalf("CreateVpc: %v", err)
	}
	var subnets []string
	for i, az := range []string{"us-east-1a", "us-east-1b"} {
		sn, err := ec2c.CreateSubnet(ctx, &ec2.CreateSubnetInput{VpcId: vpc.Vpc.VpcId,
			CidrBlock: aws.String([]string{"10.80.1.0/24", "10.80.2.0/24"}[i]), AvailabilityZone: aws.String(az)})
		if err != nil {
			t.Fatalf("CreateSubnet: %v", err)
		}
		subnets = append(subnets, aws.ToString(sn.Subnet.SubnetId))
	}

	eksJourneySeed(t, ts, "/v1/eks/cluster-status", `{"name":"journey","pendingObservations":3}`)
	created, err := client.CreateCluster(ctx, &eks.CreateClusterInput{
		Name:               aws.String("journey"),
		RoleArn:            aws.String("arn:aws:iam::123456789012:role/eks-cluster"),
		ResourcesVpcConfig: &ekstypes.VpcConfigRequest{SubnetIds: subnets},
		AccessConfig:       &ekstypes.CreateAccessConfigRequest{AuthenticationMode: ekstypes.AuthenticationModeApi},
		Tags:               map[string]string{"team": "core"},
	})
	if err != nil {
		t.Fatalf("CreateCluster: %v", err)
	}
	if created.Cluster.Status != ekstypes.ClusterStatusCreating || created.Cluster.Endpoint != nil {
		t.Fatalf("a seeded create reports %s with endpoint %v, want CREATING and none", created.Cluster.Status, created.Cluster.Endpoint)
	}
	if created.Cluster.CreatedAt == nil || created.Cluster.CreatedAt.IsZero() {
		t.Error("createdAt did not deserialize as a timestamp")
	}
	clusterWaiter := eks.NewClusterActiveWaiter(client, func(o *eks.ClusterActiveWaiterOptions) {
		o.MinDelay, o.MaxDelay = eksJourneyWait, eksJourneyWait
	})
	active, err := clusterWaiter.WaitForOutput(ctx, &eks.DescribeClusterInput{Name: aws.String("journey")}, time.Minute)
	if err != nil {
		t.Fatalf("ClusterActive: %v", err)
	}
	if aws.ToString(active.Cluster.Endpoint) == "" || active.Cluster.CertificateAuthority == nil ||
		aws.ToString(active.Cluster.Identity.Oidc.Issuer) == "" {
		t.Errorf("an ACTIVE cluster reports endpoint %v and its certificate authority and issuer", active.Cluster.Endpoint)
	}
	sg := aws.ToString(active.Cluster.ResourcesVpcConfig.ClusterSecurityGroupId)
	groups, err := ec2c.DescribeSecurityGroups(ctx, &ec2.DescribeSecurityGroupsInput{GroupIds: []string{sg}})
	if err != nil || len(groups.SecurityGroups) != 1 {
		t.Fatalf("the cluster security group %s is not in EC2: %v", sg, err)
	}

	nodeRole := "arn:aws:iam::123456789012:role/eks-node"
	if _, err := client.CreateNodegroup(ctx, &eks.CreateNodegroupInput{
		ClusterName: aws.String("journey"), NodegroupName: aws.String("workers"),
		NodeRole: aws.String(nodeRole), Subnets: subnets,
		ScalingConfig: &ekstypes.NodegroupScalingConfig{MinSize: aws.Int32(1), MaxSize: aws.Int32(3), DesiredSize: aws.Int32(2)},
	}); err != nil {
		t.Fatalf("CreateNodegroup: %v", err)
	}
	if err := eks.NewNodegroupActiveWaiter(client, func(o *eks.NodegroupActiveWaiterOptions) {
		o.MinDelay, o.MaxDelay = eksJourneyWait, eksJourneyWait
	}).Wait(ctx, &eks.DescribeNodegroupInput{ClusterName: aws.String("journey"), NodegroupName: aws.String("workers")}, time.Minute); err != nil {
		t.Fatalf("NodegroupActive: %v", err)
	}

	if _, err := client.CreateFargateProfile(ctx, &eks.CreateFargateProfileInput{
		ClusterName: aws.String("journey"), FargateProfileName: aws.String("pods"),
		PodExecutionRoleArn: aws.String("arn:aws:iam::123456789012:role/pod-exec"),
		Selectors:           []ekstypes.FargateProfileSelector{{Namespace: aws.String("batch")}},
	}); err != nil {
		t.Fatalf("CreateFargateProfile: %v", err)
	}
	if err := eks.NewFargateProfileActiveWaiter(client, func(o *eks.FargateProfileActiveWaiterOptions) {
		o.MinDelay, o.MaxDelay = eksJourneyWait, eksJourneyWait
	}).Wait(ctx, &eks.DescribeFargateProfileInput{ClusterName: aws.String("journey"), FargateProfileName: aws.String("pods")}, time.Minute); err != nil {
		t.Fatalf("FargateProfileActive: %v", err)
	}

	versions, err := client.DescribeAddonVersions(ctx, &eks.DescribeAddonVersionsInput{
		AddonName: aws.String("vpc-cni"), KubernetesVersion: active.Cluster.Version})
	if err != nil || len(versions.Addons) != 1 || len(versions.Addons[0].AddonVersions) == 0 {
		t.Fatalf("DescribeAddonVersions(vpc-cni): %v", err)
	}
	if _, err := client.CreateAddon(ctx, &eks.CreateAddonInput{ClusterName: aws.String("journey"),
		AddonName: aws.String("vpc-cni"), AddonVersion: versions.Addons[0].AddonVersions[0].AddonVersion}); err != nil {
		t.Fatalf("CreateAddon: %v", err)
	}
	if err := eks.NewAddonActiveWaiter(client, func(o *eks.AddonActiveWaiterOptions) {
		o.MinDelay, o.MaxDelay = eksJourneyWait, eksJourneyWait
	}).Wait(ctx, &eks.DescribeAddonInput{ClusterName: aws.String("journey"), AddonName: aws.String("vpc-cni")}, time.Minute); err != nil {
		t.Fatalf("AddonActive: %v", err)
	}

	// A principal ARN with a path, which the client sends as path segments.
	admin := "arn:aws:iam::123456789012:role/platform/admins"
	if _, err := client.CreateAccessEntry(ctx, &eks.CreateAccessEntryInput{ClusterName: aws.String("journey"),
		PrincipalArn: aws.String(admin), KubernetesGroups: []string{"ops"}}); err != nil {
		t.Fatalf("CreateAccessEntry: %v", err)
	}
	if _, err := client.AssociateAccessPolicy(ctx, &eks.AssociateAccessPolicyInput{ClusterName: aws.String("journey"),
		PrincipalArn: aws.String(admin),
		PolicyArn:    aws.String("arn:aws:eks::aws:cluster-access-policy/AmazonEKSViewPolicy"),
		AccessScope:  &ekstypes.AccessScope{Type: ekstypes.AccessScopeTypeNamespace, Namespaces: []string{"batch"}},
	}); err != nil {
		t.Fatalf("AssociateAccessPolicy: %v", err)
	}
	assoc, err := client.ListAssociatedAccessPolicies(ctx, &eks.ListAssociatedAccessPoliciesInput{
		ClusterName: aws.String("journey"), PrincipalArn: aws.String(admin)})
	if err != nil || len(assoc.AssociatedAccessPolicies) != 1 {
		t.Fatalf("ListAssociatedAccessPolicies: %v", err)
	}
	entries, err := client.ListAccessEntries(ctx, &eks.ListAccessEntriesInput{ClusterName: aws.String("journey")})
	if err != nil {
		t.Fatalf("ListAccessEntries: %v", err)
	}
	// The creator's, the node role's, the pod execution role's and the admin's.
	if len(entries.AccessEntries) != 4 {
		t.Errorf("ListAccessEntries lists %v, want the four EKS made or was asked for", entries.AccessEntries)
	}

	eksJourneySeed(t, ts, "/v1/eks/update-status", `{"updateId":"*","pendingObservations":1}`)
	update, err := client.UpdateNodegroupConfig(ctx, &eks.UpdateNodegroupConfigInput{
		ClusterName: aws.String("journey"), NodegroupName: aws.String("workers"),
		ScalingConfig: &ekstypes.NodegroupScalingConfig{DesiredSize: aws.Int32(3)},
	})
	if err != nil {
		t.Fatalf("UpdateNodegroupConfig: %v", err)
	}
	describe := &eks.DescribeUpdateInput{Name: aws.String("journey"), UpdateId: update.Update.Id,
		NodegroupName: aws.String("workers")}
	for _, want := range []ekstypes.UpdateStatus{ekstypes.UpdateStatusInProgress, ekstypes.UpdateStatusSuccessful} {
		got, err := client.DescribeUpdate(ctx, describe)
		if err != nil {
			t.Fatalf("DescribeUpdate: %v", err)
		}
		if got.Update.Status != want {
			t.Errorf("DescribeUpdate reports %s, want %s", got.Update.Status, want)
		}
	}

	arn := active.Cluster.Arn
	if _, err := client.TagResource(ctx, &eks.TagResourceInput{ResourceArn: arn, Tags: map[string]string{"env": "test"}}); err != nil {
		t.Fatalf("TagResource: %v", err)
	}
	if _, err := client.UntagResource(ctx, &eks.UntagResourceInput{ResourceArn: arn, TagKeys: []string{"team"}}); err != nil {
		t.Fatalf("UntagResource: %v", err)
	}
	tags, err := client.ListTagsForResource(ctx, &eks.ListTagsForResourceInput{ResourceArn: arn})
	if err != nil || len(tags.Tags) != 1 || tags.Tags["env"] != "test" {
		t.Errorf("ListTagsForResource: %v %v, want env=test alone", tags, err)
	}

	_, err = client.DeleteCluster(ctx, &eks.DeleteClusterInput{Name: aws.String("journey")})
	var inUse *ekstypes.ResourceInUseException
	if !errors.As(err, &inUse) {
		t.Fatalf("DeleteCluster with node groups attached: %v, want ResourceInUseException", err)
	}

	eksJourneySeed(t, ts, "/v1/eks/nodegroup-status", `{"clusterName":"journey","nodegroupName":"workers","pendingObservations":2}`)
	if _, err := client.DeleteNodegroup(ctx, &eks.DeleteNodegroupInput{ClusterName: aws.String("journey"), NodegroupName: aws.String("workers")}); err != nil {
		t.Fatalf("DeleteNodegroup: %v", err)
	}
	if err := eks.NewNodegroupDeletedWaiter(client, func(o *eks.NodegroupDeletedWaiterOptions) {
		o.MinDelay, o.MaxDelay = eksJourneyWait, eksJourneyWait
	}).Wait(ctx, &eks.DescribeNodegroupInput{ClusterName: aws.String("journey"), NodegroupName: aws.String("workers")}, time.Minute); err != nil {
		t.Fatalf("NodegroupDeleted: %v", err)
	}
	if _, err := client.DeleteFargateProfile(ctx, &eks.DeleteFargateProfileInput{ClusterName: aws.String("journey"), FargateProfileName: aws.String("pods")}); err != nil {
		t.Fatalf("DeleteFargateProfile: %v", err)
	}
	if _, err := client.DeleteCluster(ctx, &eks.DeleteClusterInput{Name: aws.String("journey")}); err != nil {
		t.Fatalf("DeleteCluster: %v", err)
	}
	if err := eks.NewClusterDeletedWaiter(client, func(o *eks.ClusterDeletedWaiterOptions) {
		o.MinDelay, o.MaxDelay = eksJourneyWait, eksJourneyWait
	}).Wait(ctx, &eks.DescribeClusterInput{Name: aws.String("journey")}, time.Minute); err != nil {
		t.Fatalf("ClusterDeleted: %v", err)
	}
	left, err := ec2c.DescribeSecurityGroups(ctx, &ec2.DescribeSecurityGroupsInput{
		Filters: []ec2types.Filter{{Name: aws.String("group-id"), Values: []string{sg}}}})
	if err != nil {
		t.Fatalf("DescribeSecurityGroups after the delete: %v", err)
	}
	if len(left.SecurityGroups) != 0 {
		t.Errorf("the cluster security group %s outlived its cluster", sg)
	}
}
