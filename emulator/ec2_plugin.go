package emulator

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	"hash/fnv"
	"net"
	"net/http"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

// EC2Plugin emulates the Amazon EC2 and VPC APIs using query protocol.
// It handles instance lifecycle operations (RunInstances, DescribeInstances,
// TerminateInstances, StopInstances, StartInstances) and VPC networking
// (CreateVpc, CreateSubnet, CreateSecurityGroup, InternetGateway, RouteTable,
// and related operations).
type EC2Plugin struct {
	state  StateManager
	logger Logger
	tc     *TimeController
	// auth authorizes the launches CreateFleet dispatches through the plugin's own
	// RunInstances path, which never passes through the server's check. nil for a
	// registry built without [WithPluginAuth], in which case a fleet launches exactly
	// as it did before (#673).
	auth *AuthController

	// seedMu serializes advancing a seeded snapshot progression. It is one lock rather
	// than one per snapshot for the reason [EC2Plugin.observeSnapshotStatus] records, the
	// same shape [SQSPlugin.consumeQueueMiss] carries (#582).
	seedMu sync.Mutex

	// defaultVPCDisabled turns off seeding each account and Region's default VPC (#1464).
	// The zero value seeds, so a plugin built without options behaves as AWS does; it is set
	// from Options["default_vpc"], which [RegisterDefaultPlugins] fills from ec2.default_vpc.
	defaultVPCDisabled bool

	// defaultVPCMu serializes the default VPC's check-then-create; see
	// [EC2Plugin.seedDefaultVPC].
	defaultVPCMu sync.Mutex

	// sgMu serializes the read-check-write of a security group's name and rules, so two
	// concurrent creates cannot both pass the per-VPC name check and two concurrent authorizes
	// cannot both pass the duplicate-rule check (#1491). It also serializes an instance launch,
	// from its subnet and group checks through its writes, with DeleteSubnet's and
	// DeleteSecurityGroup's dependency checks and deletes (#1551), and every read-check-write of a
	// route table — its routes, associations, creation in a VPC and delete (#1736).
	sgMu sync.Mutex

	// igwMu serializes every read-check-write of an internet gateway's attachments (#1554):
	// AttachInternetGateway, DetachInternetGateway, DeleteInternetGateway, DeleteVpc's
	// dependency check, and AssociateRouteTable's and ReplaceRouteTableAssociation's check that
	// an edge association's gateway is attached (#1736). A tag write naming a gateway takes it too ([EC2Plugin.lockTagWrite]).
	// Where both locks are held, igwMu is taken first.
	igwMu sync.Mutex

	// tagMu serializes tag writes with each other: CreateTags, DeleteTags, the tagging API's writes
	// through [EC2Plugin.tagRecord], and CloudFormation's stamps and stack-tag propagation through
	// [EC2Plugin.applyTagsByID] (#1609). It orders only those. Another operation that rewrites the
	// same record, such as an instance state change, does not take it — except that a tag write
	// naming a record [ec2TagWriteTakesSGMu] lists also takes sgMu, first; see
	// [EC2Plugin.lockTagWrite]. ModifyInstanceCreditSpecification takes it around its instance
	// writes.
	tagMu sync.Mutex

	// addrMu serializes every read-check-write of a subnet's address allocations and of a
	// network interface's record (#1592, #1522); see [EC2Plugin.beginAddrTxn]. It sits after
	// sgMu and before tagMu: where sgMu is held too, sgMu is taken first, and a tag write naming a
	// network interface takes it before tagMu ([EC2Plugin.lockTagWrite]).
	addrMu sync.Mutex

	// instMu serializes the read-check-write of an instance's state: TerminateInstances (and every
	// internal termination), StopInstances, StartInstances, and another service's stop and start
	// ([EC2Plugin.transitionInternally]), so a stop cannot write back an instance a concurrent
	// termination ended (#1619). It is taken before every other lock here: a termination it guards
	// settles interfaces under addrMu and may launch a Spot replacement, which takes sgMu.
	instMu sync.Mutex
}

// Name returns the service name "ec2".
func (p *EC2Plugin) Name() string { return "ec2" }

// Initialize sets up the EC2Plugin with the provided configuration.
//
// Options["default_vpc"] set to false starts every account and Region without a default
// VPC; any other value, or none, seeds one (#1464).
func (p *EC2Plugin) Initialize(_ context.Context, cfg PluginConfig) error {
	p.state = cfg.State
	p.logger = cfg.Logger
	if tc, ok := cfg.Options["time_controller"].(*TimeController); ok {
		p.tc = tc
	} else {
		p.tc = NewTimeController(time.Now())
	}
	if auth, ok := cfg.Options["auth_controller"].(*AuthController); ok {
		p.auth = auth
	}
	if enabled, ok := cfg.Options["default_vpc"].(bool); ok {
		p.defaultVPCDisabled = !enabled
	}
	return nil
}

// Shutdown is a no-op for EC2Plugin.
func (p *EC2Plugin) Shutdown(_ context.Context) error { return nil }

// HandleRequest dispatches an EC2 query-protocol request to the appropriate handler.
//
// The account and Region's default VPC is seeded first, so the request — whatever it is —
// sees the state a real account starts with (#1464); see [EC2Plugin.seedDefaultVPC].
//
// Every success document is stamped with the request's ID as its leading requestId element
// (#1189); see [ec2StampRequestID] for why here rather than in each response struct. The stamp
// is deferred, rather than applied by a wrapper around a separate dispatch method, so the
// dispatch switch stays in this function, where the operation-catalog generator reads it.
func (p *EC2Plugin) HandleRequest(ctx *RequestContext, req *AWSRequest) (resp *AWSResponse, err error) {
	defer func() {
		if err == nil {
			resp = ec2StampRequestID(resp, ctx)
		}
	}()
	action := req.Operation
	if action == "" {
		action = req.Params["Action"]
	}
	if err := p.seedDefaultVPC(ctx); err != nil {
		return nil, err
	}
	switch action {
	// Instance operations
	case "RunInstances":
		return p.runInstances(ctx, req)
	case "DescribeInstances":
		return p.describeInstances(ctx, req)
	case "TerminateInstances":
		return p.terminateInstances(ctx, req)
	case "StopInstances":
		return p.stopInstances(ctx, req)
	case "StartInstances":
		return p.startInstances(ctx, req)
	case "DescribeInstanceStatus":
		return p.describeInstanceStatus(ctx, req)
	// VPC operations
	case "CreateVpc":
		return p.createVPC(ctx, req)
	case "CreateDefaultVpc":
		return p.createDefaultVpc(ctx, req)
	case "CreateDefaultSubnet":
		return p.createDefaultSubnet(ctx, req)
	case "DescribeNetworkInterfaces":
		return p.describeNetworkInterfaces(ctx, req)
	case "CreateNetworkInterface":
		return p.createNetworkInterface(ctx, req)
	case "AttachNetworkInterface":
		return p.attachNetworkInterface(ctx, req)
	case "DetachNetworkInterface":
		return p.detachNetworkInterface(ctx, req)
	case "DeleteNetworkInterface":
		return p.deleteNetworkInterface(ctx, req)
	case "ModifyNetworkInterfaceAttribute":
		return p.modifyNetworkInterfaceAttribute(ctx, req)
	case "DescribeVpcs":
		return p.describeVPCs(ctx, req)
	case "DeleteVpc":
		return p.deleteVPC(ctx, req)
	case "CreateSubnet":
		return p.createSubnet(ctx, req)
	case "DescribeSubnets":
		return p.describeSubnets(ctx, req)
	case "DeleteSubnet":
		return p.deleteSubnet(ctx, req)
	case "CreateSecurityGroup":
		return p.createSecurityGroup(ctx, req)
	case "DescribeSecurityGroups":
		return p.describeSecurityGroups(ctx, req)
	case "DeleteSecurityGroup":
		return p.deleteSecurityGroup(ctx, req)
	case "AuthorizeSecurityGroupIngress":
		return p.authorizeSecurityGroupIngress(ctx, req)
	case "RevokeSecurityGroupIngress":
		return p.revokeSecurityGroupIngress(ctx, req)
	case "AuthorizeSecurityGroupEgress":
		return p.authorizeSecurityGroupEgress(ctx, req)
	case "RevokeSecurityGroupEgress":
		return p.revokeSecurityGroupEgress(ctx, req)
	case "DescribeSecurityGroupRules":
		return p.describeSecurityGroupRules(ctx, req)
	case "ModifySecurityGroupRules":
		return p.modifySecurityGroupRules(ctx, req)
	case "CreateInternetGateway":
		return p.createInternetGateway(ctx, req)
	case "DescribeInternetGateways":
		return p.describeInternetGateways(ctx, req)
	case "AttachInternetGateway":
		return p.attachInternetGateway(ctx, req)
	case "DetachInternetGateway":
		return p.detachInternetGateway(ctx, req)
	case "DeleteInternetGateway":
		return p.deleteInternetGateway(ctx, req)
	case "CreateRouteTable":
		return p.createRouteTable(ctx, req)
	case "DescribeRouteTables":
		return p.describeRouteTables(ctx, req)
	case "AssociateRouteTable":
		return p.associateRouteTable(ctx, req)
	case "DisassociateRouteTable":
		return p.disassociateRouteTable(ctx, req)
	case "ReplaceRouteTableAssociation":
		return p.replaceRouteTableAssociation(ctx, req)
	case "CreateRoute":
		return p.createRoute(ctx, req)
	case "ReplaceRoute":
		return p.replaceRoute(ctx, req)
	case "DeleteRoute":
		return p.deleteRoute(ctx, req)
	case "DeleteRouteTable":
		return p.deleteRouteTable(ctx, req)
	// Instance management operations
	case "RebootInstances":
		return p.rebootInstances(ctx, req)
	case "CreateTags":
		return p.createTags(ctx, req)
	case "DeleteTags":
		return p.deleteTags(ctx, req)
	case "DescribeTags":
		return p.describeTags(ctx, req)
	case "ModifyInstanceAttribute":
		return p.modifyInstanceAttribute(ctx, req)
	case "DescribeInstanceAttribute":
		return p.describeInstanceAttribute(ctx, req)
	case "DescribeInstanceCreditSpecifications":
		return p.describeInstanceCreditSpecifications(ctx, req)
	case "ModifyInstanceCreditSpecification":
		return p.modifyInstanceCreditSpecification(ctx, req)
	case "GetDefaultCreditSpecification":
		return p.getDefaultCreditSpecification(ctx, req)
	case "ModifyDefaultCreditSpecification":
		return p.modifyDefaultCreditSpecification(ctx, req)
	case "ModifyInstanceMetadataOptions":
		return p.modifyInstanceMetadataOptions(ctx, req)
	// Key pair operations
	case "CreateKeyPair":
		return p.createKeyPair(ctx, req)
	case "DescribeKeyPairs":
		return p.describeKeyPairs(ctx, req)
	case "DeleteKeyPair":
		return p.deleteKeyPair(ctx, req)
	case "ImportKeyPair":
		return p.importKeyPair(ctx, req)
	// AMI operations
	case "CreateImage":
		return p.createImage(ctx, req)
	case "RegisterImage":
		return p.registerImage(ctx, req)
	case "DescribeImages":
		return p.describeImages(ctx, req)
	case "DeregisterImage":
		return p.deregisterImage(ctx, req)
	// Placement group operations
	case "CreatePlacementGroup":
		return p.createPlacementGroup(ctx, req)
	case "DescribePlacementGroups":
		return p.describePlacementGroups(ctx, req)
	case "DeletePlacementGroup":
		return p.deletePlacementGroup(ctx, req)
	// Availability Zone operations
	case "DescribeAvailabilityZones":
		return p.describeAvailabilityZones(ctx, req)
	// Subnet/VPC attribute operations
	case "ModifySubnetAttribute":
		return p.modifySubnetAttribute(ctx, req)
	case "ModifyVpcAttribute":
		return p.modifyVpcAttribute(ctx, req)
	case "DescribeVpcAttribute":
		return p.describeVpcAttribute(ctx, req)
	// Elastic IP operations
	case "AllocateAddress":
		return p.allocateAddress(ctx, req)
	case "AssociateAddress":
		return p.associateAddress(ctx, req)
	case "DisassociateAddress":
		return p.disassociateAddress(ctx, req)
	case "ReleaseAddress":
		return p.releaseAddress(ctx, req)
	case "DescribeAddresses":
		return p.describeAddresses(ctx, req)
	case "DescribeAddressesAttribute":
		return p.describeAddressesAttribute(ctx, req)
	// NAT Gateway operations
	case "CreateNatGateway":
		return p.createNatGateway(ctx, req)
	case "DescribeNatGateways":
		return p.describeNatGateways(ctx, req)
	case "DeleteNatGateway":
		return p.deleteNatGateway(ctx, req)
	// VPC peering operations (#1719)
	case "CreateVpcPeeringConnection":
		return p.createVpcPeeringConnection(ctx, req)
	case "AcceptVpcPeeringConnection":
		return p.acceptVpcPeeringConnection(ctx, req)
	case "RejectVpcPeeringConnection":
		return p.rejectVpcPeeringConnection(ctx, req)
	case "DeleteVpcPeeringConnection":
		return p.deleteVpcPeeringConnection(ctx, req)
	case "DescribeVpcPeeringConnections":
		return p.describeVpcPeeringConnections(ctx, req)
	case "ModifyVpcPeeringConnectionOptions":
		return p.modifyVpcPeeringConnectionOptions(ctx, req)
	// Region operations
	case "DescribeRegions":
		return p.describeRegions(ctx, req)
	// Instance type and spot price operations
	case "DescribeInstanceTypes":
		return p.describeInstanceTypes(ctx, req)
	case "DescribeInstanceTypeOfferings":
		return p.describeInstanceTypeOfferings(ctx, req)
	case "DescribeSpotPriceHistory":
		return p.describeSpotPriceHistory(ctx, req)
	// Spot placement score operations
	case "GetSpotPlacementScores":
		return p.getSpotPlacementScores(ctx, req)
	case "RequestSpotInstances":
		return p.requestSpotInstances(ctx, req)
	case "DescribeSpotInstanceRequests":
		return p.describeSpotInstanceRequests(ctx, req)
	case "CancelSpotInstanceRequests":
		return p.cancelSpotInstanceRequests(ctx, req)
	// Launch template operations
	case "CreateLaunchTemplate":
		return p.createLaunchTemplate(ctx, req)
	case "DescribeLaunchTemplates":
		return p.describeLaunchTemplates(ctx, req)
	case "DeleteLaunchTemplate":
		return p.deleteLaunchTemplate(ctx, req)
	case "CreateLaunchTemplateVersion":
		return p.createLaunchTemplateVersion(ctx, req)
	case "ModifyLaunchTemplate":
		return p.modifyLaunchTemplate(ctx, req)
	case "DescribeLaunchTemplateVersions":
		return p.describeLaunchTemplateVersions(ctx, req)
	case "DeleteLaunchTemplateVersions":
		return p.deleteLaunchTemplateVersions(ctx, req)
	// EC2 Fleet operations
	case "CreateFleet":
		return p.createFleet(ctx, req)
	case "DescribeFleets":
		return p.describeFleets(ctx, req)
	case "DeleteFleets":
		return p.deleteFleets(ctx, req)
	// On-Demand Capacity Reservation operations
	case "CreateCapacityReservation":
		return p.createCapacityReservation(ctx, req)
	case "DescribeCapacityReservations":
		return p.describeCapacityReservations(ctx, req)
	case "CancelCapacityReservation":
		return p.cancelCapacityReservation(ctx, req)
	// EBS volume operations
	case "CreateVolume":
		return p.createVolume(ctx, req)
	case "DescribeVolumes":
		return p.describeVolumes(ctx, req)
	case "DeleteVolume":
		return p.deleteVolume(ctx, req)
	case "AttachVolume":
		return p.attachVolume(ctx, req)
	case "DetachVolume":
		return p.detachVolume(ctx, req)
	case "CreateSnapshot":
		return p.createSnapshot(ctx, req)
	case "DeleteSnapshot":
		return p.deleteSnapshot(ctx, req)
	case "DescribeSnapshots":
		return p.describeSnapshots(ctx, req)
	case "CreateSnapshots":
		return p.createSnapshots(ctx, req)
	case "CopySnapshot":
		return p.copySnapshot(ctx, req)
	case "DescribeSnapshotAttribute":
		return p.describeSnapshotAttribute(ctx, req)
	case "ModifySnapshotAttribute":
		return p.modifySnapshotAttribute(ctx, req)
	case "ResetSnapshotAttribute":
		return p.resetSnapshotAttribute(ctx, req)

	// Network ACLs, DHCP option sets and flow logs (#1614).
	case "CreateNetworkAcl":
		return p.createNetworkACL(ctx, req)
	case "DeleteNetworkAcl":
		return p.deleteNetworkACL(ctx, req)
	case "DescribeNetworkAcls":
		return p.describeNetworkACLs(ctx, req)
	case "CreateNetworkAclEntry":
		return p.createNetworkACLEntry(ctx, req)
	case "ReplaceNetworkAclEntry":
		return p.replaceNetworkACLEntry(ctx, req)
	case "DeleteNetworkAclEntry":
		return p.deleteNetworkACLEntry(ctx, req)
	case "ReplaceNetworkAclAssociation":
		return p.replaceNetworkACLAssociation(ctx, req)
	case "CreateDhcpOptions":
		return p.createDHCPOptions(ctx, req)
	case "DeleteDhcpOptions":
		return p.deleteDHCPOptions(ctx, req)
	case "DescribeDhcpOptions":
		return p.describeDHCPOptions(ctx, req)
	case "AssociateDhcpOptions":
		return p.associateDHCPOptions(ctx, req)
	case "CreateFlowLogs":
		return p.createFlowLogs(ctx, req)
	case "DescribeFlowLogs":
		return p.describeFlowLogs(ctx, req)
	case "DeleteFlowLogs":
		return p.deleteFlowLogs(ctx, req)
	// VPC endpoints and prefix lists (#1718)
	case "CreateVpcEndpoint":
		return p.createVpcEndpoint(ctx, req)
	case "DescribeVpcEndpoints":
		return p.describeVpcEndpoints(ctx, req)
	case "ModifyVpcEndpoint":
		return p.modifyVpcEndpoint(ctx, req)
	case "DeleteVpcEndpoints":
		return p.deleteVpcEndpoints(ctx, req)
	case "DescribeVpcEndpointServices":
		return p.describeVpcEndpointServices(ctx, req)
	case "DescribePrefixLists":
		return p.describePrefixLists(ctx, req)
	case "DescribeManagedPrefixLists":
		return p.describeManagedPrefixLists(ctx, req)
	case "GetManagedPrefixListEntries":
		return p.getManagedPrefixListEntries(ctx, req)
	default:
		return nil, unknownActionError(p.Name(), action)
	}
}

// --- Instance operations ---

// runInstances handles a caller's RunInstances request: it parses the request's
// instance-scoped TagSpecification.N tags, rejects any reserved key among them, and
// delegates to [EC2Plugin.runInstancesWithTags].
//
// The parse-and-check is split from the launch so that substrate's own internal
// launches — the fleet path, which stamps [ec2FleetIDTagKey] — can supply a reserved
// tag without going through this check, while a caller's request cannot. The
// distinction is structural rather than a bypass flag: a request reaches only this
// function, and extraTags is not addressable from a param map. #468 rules out a flag
// explicitly, and rightly — an internal "skip validation" switch would make behavior
// depend on state a consumer cannot observe, the opposite of the deterministic-replay
// property this emulator exists for.
func (p *EC2Plugin) runInstances(reqCtx *RequestContext, req *AWSRequest) (*AWSResponse, error) {
	launchTags := ec2LaunchTagsForResource(req.Params, "instance")
	if awsErr := ec2CheckTagRules(launchTags); awsErr != nil {
		return nil, awsErr
	}
	// A new instance starts with no tags, so the request's own tags are the whole count
	// (#469). The fleet-ID tag substrate may add afterwards is reserved, and reserved
	// keys are excluded from the count — so a fleet instance launched from a template
	// carrying the full 50 user tags is still legal, exactly as on real EC2.
	if awsErr := ec2CheckTagLimit(nil, launchTags); awsErr != nil {
		return nil, awsErr
	}
	return p.runInstancesWithTags(reqCtx, req, launchTags)
}

// runInstancesWithTags launches instances carrying tags, which the caller has already
// parsed and, if they came from a request, checked.
//
// tags is the complete tag set for the new instances: [EC2Plugin.runInstances] passes
// the request's checked TagSpecification.N tags, and the fleet path passes those plus
// its own fleet-ID tag. See [EC2Plugin.runInstances] for why the check lives with the
// parse rather than here.
//
// A request carrying InstanceMarketOptions.MarketType=spot launches Spot Instances, each
// with its own Spot Instance request (#1436); a seeded capacity shortfall refuses it with
// InsufficientInstanceCapacity — see [ec2SpotUnfulfilledError].
func (p *EC2Plugin) runInstancesWithTags(
	reqCtx *RequestContext,
	req *AWSRequest,
	tags []EC2Tag,
) (*AWSResponse, error) {
	spot, awsErr := ec2SpotLaunchFromRunInstances(req.Params)
	if awsErr != nil {
		return nil, awsErr
	}
	// Placement.AvailabilityZone is not one of "the same parameters": the idempotency guide's rule
	// exempts the zone, which scopes a zonal token instead (#1758); see ec2_client_token.go.
	token, awsErr := ec2ReadClientToken(ec2ClientTokenKindRunInstances, req.Params, "Placement.AvailabilityZone")
	if awsErr != nil {
		return nil, awsErr
	}
	instances, reservationID, retried, err := p.runInstancesIdempotently(reqCtx, req, tags, spot, token)
	if err != nil {
		var unfulfilled *ec2SpotUnfulfilledError
		if errors.As(err, &unfulfilled) {
			return nil, unfulfilled.runInstancesError()
		}
		return nil, err
	}
	return p.runInstancesResponse(instances, reservationID, reqCtx, retried)
}

// runInstancesIdempotently launches the request's instances, or — for a retry of a launch that
// carried the same ClientToken and the same parameters — answers the instances that launch wrote,
// as they are now, and launches nothing (#1758). retried reports which.
//
// It holds sgMu from the token lookup through the token's write, so two concurrent requests with
// one token launch once: the second waits, then finds the first's record. The lookup runs before
// [EC2Plugin.launchInstancesLocked] reads anything or draws an identifier, so a retry draws none
// and the request mint of a recorded retry is untouched. A launch that fails records no token.
func (p *EC2Plugin) runInstancesIdempotently(
	reqCtx *RequestContext,
	req *AWSRequest,
	tags []EC2Tag,
	spot *ec2SpotLaunch,
	token ec2ClientToken,
) (instances []EC2Instance, reservationID string, retried bool, err error) {
	p.sgMu.Lock()
	defer p.sgMu.Unlock()
	if token.present() {
		if token.scopes, token.zone, err = p.runInstancesTokenScopes(reqCtx, req.Params); err != nil {
			return nil, "", false, err
		}
		rec, err := p.lookupClientToken(reqCtx, token)
		if err != nil {
			return nil, "", false, err
		}
		if rec != nil {
			instances, err := p.instancesForClientToken(reqCtx, rec)
			return instances, rec.ResourceID, true, err
		}
	}
	instances, reservationID, _, err = p.launchInstancesLocked(reqCtx, req, tags, spot, token.value)
	if err != nil {
		return nil, "", false, err
	}
	ids := make([]string, 0, len(instances))
	for _, inst := range instances {
		ids = append(ids, inst.InstanceID)
	}
	if err := p.recordClientToken(reqCtx, token, reservationID, ids); err != nil {
		return nil, "", false, err
	}
	return instances, reservationID, false, nil
}

// runInstancesTokenScopes returns the scopes a RunInstances ClientToken is looked up and recorded
// under ([ec2ClientToken.scopes]) — the subnet the request names and its Availability Zone for a
// zonal token, and none for a Regional one — and the zone ([ec2ClientToken.zone]).
//
// The idempotency guide: RunInstances "uses zonal idempotency" when the request explicitly names a
// zone "using the AvailabilityZone parameter in the Placement data type" or implicitly names one
// "using the SubnetId parameter", and Regional idempotency otherwise. The subnet is the top-level
// SubnetId or the primary interface's, the two places a request names one.
//
// The subnet scope comes first and is the request's own, so a retry finds its token whatever has
// happened to the subnet since. The zone is Placement.AvailabilityZone, else the subnet's, which is
// read from state: a subnet that does not exist contributes no zone, and a launch naming it is
// refused with InvalidSubnetID.NotFound unless its subnet scope answers a retry.
func (p *EC2Plugin) runInstancesTokenScopes(reqCtx *RequestContext, params map[string]string) (scopes []string, zone string, err error) {
	subnetID := params["SubnetId"]
	if subnetID == "" {
		if primary := ec2PrimaryInterface(ec2ParseNetworkInterfaces(params, "")); primary != nil {
			subnetID = primary.SubnetID
		}
	}
	if subnetID != "" {
		scopes = append(scopes, subnetID)
	}
	if az := params["Placement.AvailabilityZone"]; az != "" {
		return append(scopes, az), az, nil
	}
	if subnetID == "" {
		return nil, "", nil
	}
	data, err := p.state.Get(context.Background(), ec2Namespace, "subnet:"+reqCtx.AccountID+"/"+reqCtx.Region+"/"+subnetID)
	if err != nil {
		return nil, "", fmt.Errorf("ec2 runInstances get subnet for client token: %w", err)
	}
	if data == nil {
		return scopes, "", nil
	}
	var subnet EC2Subnet
	if err := json.Unmarshal(data, &subnet); err != nil {
		return nil, "", fmt.Errorf("ec2 runInstances unmarshal subnet for client token: %w", err)
	}
	return append(scopes, subnet.AvailabilityZone), subnet.AvailabilityZone, nil
}

// instancesForClientToken reads the instances a RunInstances carrying rec's token launched, in
// launch order. Instance records are never deleted, so one that is missing is an internal error
// rather than an instance to leave out.
func (p *EC2Plugin) instancesForClientToken(reqCtx *RequestContext, rec *ec2ClientTokenRecord) ([]EC2Instance, error) {
	out := make([]EC2Instance, 0, len(rec.MemberIDs))
	for _, id := range rec.MemberIDs {
		inst, err := p.loadInstanceForInternal(reqCtx.AccountID, reqCtx.Region, id)
		if err != nil {
			return nil, fmt.Errorf("ec2 runInstances client token: %w", err)
		}
		if inst == nil {
			return nil, fmt.Errorf("ec2 runInstances: client token names instance %s, which is not stored", id)
		}
		out = append(out, *inst)
	}
	return out, nil
}

// launchInstances is RunInstances' launch, returning the instances it wrote and, for a Spot
// launch, the Spot Instance requests that track them.
//
// spot is nil for an On-Demand launch. Otherwise each instance is a Spot Instance: a new
// request is written for each one, or — for a persistent request's replacement — the request
// spot.replacing names is re-pointed at it. A seeded capacity shortfall answers
// [ec2SpotUnfulfilledError] before anything is written, and each caller turns that into its
// own published outcome.
func (p *EC2Plugin) launchInstances(
	reqCtx *RequestContext,
	req *AWSRequest,
	tags []EC2Tag,
	spot *ec2SpotLaunch,
) ([]EC2Instance, string, []EC2SpotInstanceRequest, error) {
	// Held from the subnet and security-group checks through the instance writes, so a
	// concurrent DeleteSubnet or DeleteSecurityGroup — which hold it across their dependency
	// checks and deletes — cannot remove a subnet or group a launch has validated but not yet
	// recorded an instance in (#1551). No caller holds it, and nothing below takes igwMu.
	p.sgMu.Lock()
	defer p.sgMu.Unlock()
	return p.launchInstancesLocked(reqCtx, req, tags, spot, "")
}

// launchInstancesLocked is [EC2Plugin.launchInstances] for a caller that holds sgMu, which
// [EC2Plugin.runInstancesIdempotently] takes before its client-token lookup and keeps through the
// token's write. clientToken is the ClientToken each instance records, empty for every launch
// but a caller's RunInstances.
func (p *EC2Plugin) launchInstancesLocked(
	reqCtx *RequestContext,
	req *AWSRequest,
	tags []EC2Tag,
	spot *ec2SpotLaunch,
	clientToken string,
) ([]EC2Instance, string, []EC2SpotInstanceRequest, error) {
	imageID := req.Params["ImageId"]
	// The call-level instance type is kept verbatim, with no default applied yet: a
	// launch template may supply one, and the default can only be resolved once the
	// template has had its chance. Defaulting here and then testing for the default
	// value later cannot tell "absent" from "explicitly t3.micro", and a caller naming
	// t3.micro alongside a template naming something else would get the template's
	// type, exactly inverting AWS's precedence (#453).
	instanceType := req.Params["InstanceType"]
	// Absent counts still default; a count that is present and invalid is rejected
	// rather than clamped, because clamping MinCount=0 up to 1 launched an instance
	// where AWS fails the request (#431). See resolveInstanceCounts for why the
	// codes are the common-error ones and why presence is not required.
	//
	// Only MaxCount reaches the launch loop. AWS "launches the largest possible
	// number of instances above the specified minimum count", and substrate models
	// no capacity ceiling, so the largest possible number is always MaxCount and
	// MinCount can only ever be satisfied. It is still validated, and still sets
	// MaxCount's default, which is all it can affect here.
	_, maxCount, countErr := resolveInstanceCounts(req.Params)
	if countErr != nil {
		return nil, "", nil, countErr
	}

	keyName := req.Params["KeyName"]
	iamInstanceProfile := req.Params["IamInstanceProfile.Name"]
	if iamInstanceProfile == "" {
		iamInstanceProfile = req.Params["IamInstanceProfile.Arn"]
	}
	userData := req.Params["UserData"]
	// Recorded so DescribeInstanceAttribute can report it (#473) and so
	// TerminateInstances can refuse (#489). AWS documents the default as false, so
	// an absent parameter and an explicit "false" agree.
	disableAPITermination := strings.EqualFold(req.Params["DisableApiTermination"], "true")
	// Whether the request stated it at all, so a template's value applies only when it did
	// not (#1471).
	disableAPITerminationStated := req.Params["DisableApiTermination"] != ""
	// Stop protection, EBS optimization and the instance-initiated shutdown behavior are recorded
	// the same way, each with the request's value winning over the template's (#1738). Each is
	// reported back; only stop protection changes what another operation does
	// ([ec2StopProtectedError]). The published defaults are false, false and stop.
	disableAPIStop := strings.EqualFold(req.Params["DisableApiStop"], "true")
	disableAPIStopStated := req.Params["DisableApiStop"] != ""
	ebsOptimized := strings.EqualFold(req.Params["EbsOptimized"], "true")
	ebsOptimizedStated := req.Params["EbsOptimized"] != ""
	shutdownBehavior := req.Params["InstanceInitiatedShutdownBehavior"]
	// MetadataOptions.* is InstanceMetadataOptionsRequest. Each option the request states wins
	// over the template's, and the rest come from the template; see
	// [EC2InstanceMetadataOptions] for why per option (#1471).
	metadataOptions, awsErr := ec2ParseMetadataOptions(req.Params, "MetadataOptions.")
	if awsErr != nil {
		return nil, "", nil, awsErr
	}
	// Placement.AvailabilityZone is optional; the reference says EC2 selects a zone
	// when neither it nor AvailabilityZoneId is given. Substrate resolves an absent
	// value from the subnet below, which is where a real launch's zone comes from
	// too, and only falls back to the region's first zone when there is no subnet.
	// AvailabilityZoneId is not modeled: substrate has no per-account zone-ID
	// mapping to resolve it through, and inventing one would be an observation
	// nothing backs.
	placementAZ := req.Params["Placement.AvailabilityZone"]

	subnetID := req.Params["SubnetId"]
	sgID := req.Params["SecurityGroupId.1"]
	if sgID == "" {
		sgID = req.Params["SecurityGroupIds.1"]
	}

	// If a placement group is named, it must exist — mirrors AWS so a
	// create → poll(available) → launch ordering is testable (#344). The resolved group is
	// stored on each instance (#1193); see [EC2Plugin.resolveLaunchPlacementGroup].
	placementGroup, err := p.resolveLaunchPlacementGroup(reqCtx, req.Params)
	if err != nil {
		return nil, "", nil, err
	}

	// Networking can be specified either at the top level (above) or nested in a
	// NetworkInterface.N spec. The AWS SDK puts SubnetId, security groups, and
	// AssociatePublicIpAddress inside the network interface whenever a public-IP
	// preference is set — which spawn always does. Read the nested form so that
	// subnet/SG/public-IP aren't silently dropped.
	//
	// Every declared interface is parsed, not just index 1 (#455). The top-level
	// fallbacks below read the *primary* interface, which is the one whose values
	// real EC2 reports at the top level of an instance: the one at device index 0 on
	// network card 0, whatever parameter index declares it — see [ec2PrimaryInterface].
	networkInterfaces := ec2ParseNetworkInterfaces(req.Params, "")
	ec2SortInterfacesByDeviceIndex(networkInterfaces)

	// Storage is specified the same way. The mappings become real volumes in the
	// launch loop below, so a request naming BlockDeviceMapping.1.Ebs.VolumeSize is
	// reported by DescribeVolumes (#666); see [ec2LaunchVolumesFor].
	blockDeviceMappings := ec2ParseBlockDeviceMappings(req.Params, "")
	// A launch tags its volumes through the same TagSpecification.N structure that
	// tags the instance, scoped to "volume" (#670). They are parsed here rather than in
	// [EC2Plugin.runInstances] because a template can also supply them, and because
	// substrate's fleet stamp is an instance tag with no volume-scoped counterpart, so
	// there is nothing for the caller-named-tags rule to distinguish.
	volumeTags := ec2LaunchTagsForResource(req.Params, "volume")
	// And the interfaces it creates, scoped to "network-interface" (#1522), by the same rules.
	interfaceTags := ec2LaunchTagsForResource(req.Params, "network-interface")
	primaryIfc := ec2PrimaryInterface(networkInterfaces)
	if subnetID == "" && primaryIfc != nil {
		subnetID = primaryIfc.SubnetID
	}
	// AssociatePublicIpAddress=true forces a public IP even on a non-default
	// subnet; "" means "use the subnet default". A launch template can also carry
	// this preference, so the call-level value is kept as the raw string and only
	// resolved to a bool once the template has had its chance to supply one.
	//
	// Read from the primary alone: AWS documents the public IP as assignable "to a
	// network interface for eth0" only, so a secondary interface's preference is not
	// a statement about the instance's public IP.
	var publicIPPref string
	if primaryIfc != nil {
		publicIPPref = primaryIfc.AssociatePublicIPAddress
	}

	// Security groups named at call level, from either the top-level params or the
	// primary interface's nested form (SecurityGroupId.M or Groups.M).
	securityGroupIDs := indexedParams(req.Params, "SecurityGroupId.%d", "SecurityGroupIds.%d")
	if len(securityGroupIDs) == 0 && primaryIfc != nil {
		securityGroupIDs = primaryIfc.SecurityGroupIDs
	}

	// Merge a named launch template into the request, per field.
	//
	// The template is consulted whenever one is named, not only when the request
	// omitted ImageId (#453). AWS's RunInstances reference states the rule plainly:
	// "Any additional parameters that you specify for the new instance overwrite the
	// corresponding parameters included in the launch template." A request carrying
	// both an ImageId and a template therefore gets its own AMI *and* the template's
	// instance type, key name, subnet, security groups and public-IP preference.
	//
	// Every fallback below is guarded on the call-level value being absent, which is
	// what implements that precedence. The networking fallbacks in particular must
	// run *after* the call-level NetworkInterface.1.* reads above rather than before
	// them, where there is nothing yet to fall back to (#444).
	//
	// Which *version* supplies those values is resolved from LaunchTemplate.Version.
	// An absent version means the template's default version, not its latest — see
	// [ec2ResolveTemplateVersion] (#456).
	ltID := req.Params["LaunchTemplate.LaunchTemplateId"]
	ltName := req.Params["LaunchTemplate.LaunchTemplateName"]
	var lt *EC2LaunchTemplate
	var templateCPUCredits string
	if ltID != "" || ltName != "" {
		// A named template that does not exist is refused rather than skipped (#1469). It
		// was skipped, so the launch went on without the template and failed — when it
		// failed — on whatever the template would have supplied, usually the AMI, which
		// named the wrong cause. The codes are the ones the authorization decision defers
		// to the handler for; see [ec2AuthzTemplateData]. An identifier of the wrong shape
		// is refused as Malformed before the lookup (#1507).
		if lt, awsErr = p.requireLaunchTemplate(context.Background(), reqCtx, ltID, ltName); awsErr != nil {
			return nil, "", nil, awsErr
		}
	}
	if lt != nil {
		version, awsErr := ec2ResolveTemplateVersion(lt, req.Params["LaunchTemplate.Version"])
		if awsErr != nil {
			return nil, "", nil, awsErr
		}
		ltData := version.Data
		if imageID == "" {
			imageID = ltData.ImageID
		}
		if instanceType == "" {
			instanceType = ltData.InstanceType
		}
		if keyName == "" {
			keyName = ltData.KeyName
		}
		if userData == "" {
			userData = ltData.UserData
		}
		if subnetID == "" {
			subnetID = ltData.SubnetID
		}
		if publicIPPref == "" {
			publicIPPref = ltData.AssociatePublicIPAddress
		}
		if len(securityGroupIDs) == 0 {
			securityGroupIDs = ltData.NetworkSecurityGroupIDs()
		}
		// The template's interfaces apply only when the request declared none, the
		// same all-or-nothing rule the reference's "any additional parameters that you
		// specify for the new instance overwrite the corresponding parameters included
		// in the launch template" gives every other field. Merging per device index
		// would let a request that named one interface silently inherit a second.
		if len(networkInterfaces) == 0 {
			networkInterfaces = ltData.NetworkInterfaces
		}
		// Block device mappings follow the same all-or-nothing rule, for the same
		// reason: merging per device name would let a request that named one volume
		// silently inherit a second from the template. A template is also the only
		// route by which mappings reach a fleet launch, since CreateFleet forwards
		// the template reference rather than the caller's own mappings.
		if len(blockDeviceMappings) == 0 {
			blockDeviceMappings = ltData.BlockDeviceMappings
		}
		if sgID == "" && len(securityGroupIDs) > 0 {
			sgID = securityGroupIDs[0]
		}
		if iamInstanceProfile == "" {
			iamInstanceProfile = ltData.IamInstanceProfile
		}
		if !disableAPITerminationStated && ltData.DisableAPITermination != "" {
			disableAPITermination = ltData.DisableAPITermination == "true"
		}
		if !disableAPIStopStated && ltData.DisableAPIStop != "" {
			disableAPIStop = ltData.DisableAPIStop == "true"
		}
		if !ebsOptimizedStated && ltData.EbsOptimized != "" {
			ebsOptimized = ltData.EbsOptimized == "true"
		}
		if shutdownBehavior == "" {
			shutdownBehavior = ltData.InstanceInitiatedShutdownBehavior
		}
		templateCPUCredits = ltData.CPUCredits
		if ltData.MetadataOptions != nil {
			metadataOptions = ltData.MetadataOptions.overlay(metadataOptions)
		}
		// A template's tags fill the gap only when the caller named none, so they
		// *replace* rather than merge: a request naming Env=req and a template naming
		// Env=tmpl,Team=x yields Env=req alone. The reference gives no
		// TagSpecifications-specific merge semantics, only the general rule quoted
		// above, and this is that rule applied — not a per-field citation.
		//
		// Substrate's own fleet stamp does not count as the caller naming tags. It is
		// a reserved key, and a fleet launched from a tagging template must still get
		// the template's tags alongside the stamp, exactly as on real EC2 — the same
		// exclusion that keeps the stamp out of the tag count (#469).
		if !ec2HasUserTags(tags) {
			// Tags arriving from a template are subject to both tag rules here as well
			// as at CreateLaunchTemplate, so a template is not a second unrestricted
			// path (#471). The check is not redundant: a template stored before those
			// checks existed, or one written straight into state by a replayed event
			// log, can still carry a reserved key or more than the limit, and this is
			// the launch that would otherwise apply them.
			if awsErr := ec2CheckTagRules(ltData.TagSpecifications); awsErr != nil {
				return nil, "", nil, awsErr
			}
			if awsErr := ec2CheckTagLimit(nil, ltData.TagSpecifications); awsErr != nil {
				return nil, "", nil, awsErr
			}
			tags = append(append([]EC2Tag{}, ltData.TagSpecifications...), tags...)
		}
		// The volume scope follows the same replace-rather-than-merge rule, on its own
		// gate: a request naming volume tags and a template naming others yields the
		// request's alone, and the two scopes resolve independently, so a template can
		// supply volume tags for a request that named only instance tags. There is no
		// reserved-key exclusion to make here — the fleet stamp is instance-scoped —
		// so the plain emptiness test is the whole rule (#670).
		if len(volumeTags) == 0 {
			volumeTags = ltData.VolumeTagSpecifications
		}
		if len(interfaceTags) == 0 {
			interfaceTags = ltData.NetworkInterfaceTagSpecifications
		}
	}

	// The instance-type default is resolved last, so it applies only when neither the
	// request nor the template named one.
	if instanceType == "" {
		instanceType = "t3.micro"
	}
	// The shutdown behavior is checked once it is resolved, so one check covers the request's
	// value and the template's; see [ec2CheckShutdownBehavior].
	if shutdownBehavior == "" {
		shutdownBehavior = ec2ShutdownBehaviorStop
	}
	if awsErr := ec2CheckShutdownBehavior("InstanceInitiatedShutdownBehavior", shutdownBehavior); awsErr != nil {
		return nil, "", nil, awsErr
	}
	// The credit option of a burstable launch: the request's, the template's, or the account's
	// default for the family (#1614); see [ec2LaunchCPUCredits].
	cpuCredits, err := ec2LaunchCPUCredits(p.state, reqCtx, instanceType,
		req.Params["CreditSpecification.CpuCredits"], templateCPUCredits)
	if err != nil {
		return nil, "", nil, err
	}

	associatePublicIP := strings.EqualFold(publicIPPref, "true")

	// An AMI must have resolved from *some* source by this point. AWS documents
	// ImageId as "Required: No" only because a launch template may supply it, so
	// the check belongs here rather than at the top: a launch that names a
	// template carrying an AMI is valid, and one that resolves to nothing is not.
	// Without this, an empty ImageId — how aws.String("") on an optional *string
	// serializes, i.e. absent from the wire — launched successfully here and
	// failed on real AWS (#412).
	if imageID == "" {
		return nil, "", nil, ec2MissingParameter("ImageId")
	}

	// An ImageId of resolve:ssm:<parameter>, from the request or the template, resolves to
	// the AMI the parameter holds now (#1506); see ec2_ssm_image.go. It is resolved once, here,
	// after the merge and before the AMI's existence is checked, so every rule below holds
	// the resolved AMI to the same standard as a literal one, and the instance reports the
	// AMI ID — what DescribeInstances' imageId is — rather than the parameter.
	resolvedImageID, launchedImage, imageFound, resolveErr := p.resolveLaunchImage(reqCtx, imageID)
	if resolveErr != nil {
		return nil, "", nil, resolveErr
	}
	imageID = resolvedImageID
	// A persistent Spot request relaunches from these parameters, and its launch specification
	// reports "The ID of the AMI" (API_LaunchSpecification). So a reference the request named
	// directly is replaced by the AMI it resolved to now: a replacement launches the AMI the
	// request was fulfilled with, and DescribeSpotInstanceRequests reports an AMI ID. That is
	// substrate's reading — neither page mentions Systems Manager parameters. A reference that
	// arrived through a template stays with the template, which the replacement names again.
	if spot != nil && spot.launchParams != nil && ec2IsSSMImageID(spot.launchParams["ImageId"]) {
		spot.launchParams["ImageId"] = imageID
	}

	// And it must be an AMI that exists, so a template naming a region-specific literal,
	// a placeholder an AI left in, or an AMI that never existed fails here as it fails on
	// real AWS (#733).
	//
	// Both codes come from the kind, so a caller distinguishes "that is not an AMI ID"
	// from "that AMI is not here" the way EC2 does: ec2ImageIDKind.requireResource
	// checks syntax before existence, which is the order EC2 reports them in.
	//
	// The check sits here, beside the emptiness refusal and after the launch-template
	// merge, for the same two reasons that position exists at all. An AMI that reaches
	// this launch through a template is refused at RunInstances time rather than
	// materialized, and CreateFleet inherits the rule for free by going through
	// runInstancesWithTags. And it is ahead of the first write below: refusing past that
	// point would leave state behind for the next request in the same test to see. (The
	// default VPC is seeded before dispatch, so the default-VPC branch writes nothing
	// here; #1464.)
	//
	// CreateLaunchTemplate deliberately does not carry this rule. It reports mapping
	// problems through AWS's documented warning member rather than refusing, and an AMI
	// named in a template is not yet a launch — so a refusal there would be one AWS
	// does not make. The template's AMI is checked here, when it is used.
	if awsErr := ec2ImageIDKind.requireResource(imageID, imageFound); awsErr != nil {
		// The not-found refusal says where an AMI comes from (#1432); the code is unchanged.
		return nil, "", nil, ec2AMINotFoundHint(awsErr)
	}

	// An AMI whose architecture the instance type cannot run is refused (#1505); see
	// [ec2CheckLaunchArchitecture] for what is and is not refused. Fleet and Auto Scaling
	// launch through this function and inherit the rule.
	if awsErr := ec2CheckLaunchArchitecture(instanceType, launchedImage.Architecture); awsErr != nil {
		return nil, "", nil, awsErr
	}

	// Block device mappings are validated here for two reasons that fix the position
	// exactly (#671). It is after the template merge above, so a mapping that reaches
	// this launch through a template is refused at RunInstances time rather than
	// materialized — and one validator here covers requests, templates, template
	// versions and fleet launches alike, since a fleet reaches mappings only through a
	// template. And it is before the first write below: a refusal past that point leaves
	// state behind, which is worse than no validation at all because the next request in
	// the same test sees it.
	//
	// peekSnapshotStatus, not observeSnapshotStatus: a launch is not a poll, and the
	// countdown advances in one place, so observing here would spend one of a test's
	// seeded observations per mapping — see [ec2CheckMappingSnapshot].
	resolveSnapshot := p.ec2SnapshotResolver(reqCtx)
	imageDevices := ec2ImageDevicesFor(launchedImage, resolveSnapshot)
	blockDeviceMappings = ec2InheritImageDevices(blockDeviceMappings, imageDevices)
	if awsErr := ec2CheckBlockDeviceMappings(blockDeviceMappings, resolveSnapshot, p.peekSnapshotStatus); awsErr != nil {
		return nil, "", nil, awsErr
	}
	// The AMI's own devices are checked by the same snapshot rules, here for the same reason: before
	// the first write and the first ID draw, so a refused launch leaves nothing a replay would
	// have to reproduce.
	if awsErr := ec2CheckImageDeviceSnapshots(imageDevices, blockDeviceMappings, resolveSnapshot, p.peekSnapshotStatus); awsErr != nil {
		return nil, "", nil, awsErr
	}

	// A mapping that names a snapshot and no size takes the snapshot's, which the
	// validation above has just established exists. It happens here rather than inside
	// ec2VolumeFromMapping so that function stays pure; see [ec2ResolveSnapshotSizes].
	blockDeviceMappings = ec2ResolveSnapshotSizes(blockDeviceMappings, resolveSnapshot)

	// The volume tags are checked here for the same ordering reason, and it is not the
	// same as the instance tags' position: a volume is written inside the launch loop
	// *after* its instance's own Put, so a refusal there would leave instance 1 behind
	// on a MaxCount=2 launch. Both tag rules apply, whether the tags came from the
	// request or from a template — the template check is not redundant, since a
	// template stored before these checks existed, or one written straight into state
	// by a replayed event log, can still carry a reserved key or more than the limit.
	// A new volume starts with no tags, so the resolved set is the whole count (#670).
	if awsErr := ec2CheckTagRules(volumeTags); awsErr != nil {
		return nil, "", nil, awsErr
	}
	if awsErr := ec2CheckTagLimit(nil, volumeTags); awsErr != nil {
		return nil, "", nil, awsErr
	}
	if awsErr := ec2CheckTagRules(interfaceTags); awsErr != nil {
		return nil, "", nil, awsErr
	}
	if awsErr := ec2CheckTagLimit(nil, interfaceTags); awsErr != nil {
		return nil, "", nil, awsErr
	}

	// A primary interface named by NetworkInterfaceId supplies the subnet and groups a launch
	// naming neither lands with (#1522); see [EC2Plugin.ec2PrimaryFromExisting].
	if primary := ec2PrimaryInterface(networkInterfaces); primary != nil && primary.NetworkInterfaceID != "" {
		eniSubnet, eniGroups, eniErr := p.ec2PrimaryFromExisting(reqCtx, primary)
		if eniErr != nil {
			return nil, "", nil, eniErr
		}
		if subnetID == "" {
			subnetID = eniSubnet
		}
		if len(securityGroupIDs) == 0 {
			securityGroupIDs = eniGroups
		}
	}

	// The groups the request or its template named are checked for existence here,
	// before anything below is written (#673). The membership
	// check has to wait for the subnet's VPC, but existence does not. A refusal that
	// leaves records behind is worse than no check at all, because the next request in
	// the same test sees state the refused one created. Reachable
	// with no IAM configured, so this stands on its own regardless of the
	// authorization change beside it.
	if sgCheckErr := p.ec2CheckSecurityGroups(reqCtx, securityGroupIDs, ""); sgCheckErr != nil {
		return nil, "", nil, sgCheckErr
	}

	// A launch naming no subnet lands in the default VPC, which HandleRequest has already
	// seeded (#1464); one with no default VPC is refused rather than given one.
	if subnetID == "" {
		vpc, subnet, err := p.resolveLaunchDefaultSubnet(reqCtx, placementAZ)
		if err != nil {
			return nil, "", nil, err
		}
		subnetID = subnet.SubnetID
		if sgID == "" {
			// Use the default security group — the same lookup the authorization
			// decision makes, so the group this launch attaches is the group its
			// policy was evaluated against (#673).
			sgID = ec2LookupDefaultSecurityGroup(context.Background(), p.state, reqCtx, vpc.VPCID)
		}
	}

	// sgID may have been filled from the default VPC above, after the call-level and
	// template lists were resolved.
	if len(securityGroupIDs) == 0 && sgID != "" {
		securityGroupIDs = []string{sgID}
	}

	// Resolve VPCID from subnet for SG validation. The subnet must exist (#1551): a launch naming
	// one that does not — including one a DeleteSubnet removed while this launch waited for
	// sgMu — is InvalidSubnetID.NotFound, rather than an instance recorded in a subnet nothing
	// holds.
	var targetVPCID string
	var targetSubnet EC2Subnet
	if subnetID != "" {
		subData, subErr := p.state.Get(context.Background(), ec2Namespace, "subnet:"+reqCtx.AccountID+"/"+reqCtx.Region+"/"+subnetID)
		if subErr != nil {
			return nil, "", nil, fmt.Errorf("ec2 runInstances get subnet: %w", subErr)
		}
		if reqErr := ec2RequireResource(ec2SubnetIDKind, subnetID, subData != nil); reqErr != nil {
			return nil, "", nil, reqErr
		}
		if subData != nil {
			var sub EC2Subnet
			if json.Unmarshal(subData, &sub) == nil {
				targetVPCID = sub.VPCID
				targetSubnet = sub
			}
		}
	}

	// Validate security groups exist and belong to the target VPC. The existence half
	// ran above, before the default VPC could be created; this pass adds the
	// membership half and covers the default group the branch above may have supplied.
	if sgCheckErr := p.ec2CheckSecurityGroups(reqCtx, securityGroupIDs, targetVPCID); sgCheckErr != nil {
		return nil, "", nil, sgCheckErr
	}

	// A Spot launch is checked last, after every refusal a launch shares, so a malformed
	// request is refused for what is wrong with it rather than for capacity — and before the
	// first write, so a capacity shortfall leaves nothing behind (#1436).
	if spot != nil && !spot.fleetOnly {
		if awsErr := ec2CheckTagRules(spot.tags); awsErr != nil {
			return nil, "", nil, awsErr
		}
		if awsErr := ec2CheckTagLimit(nil, spot.tags); awsErr != nil {
			return nil, "", nil, awsErr
		}
		code, seedErr := p.spotRequestOutcomeSeed(instanceType)
		if seedErr != nil {
			return nil, "", nil, seedErr
		}
		if code != "" {
			return nil, "", nil, &ec2SpotUnfulfilledError{statusCode: code, imageID: imageID, image: launchedImage}
		}
	}

	now := p.tc.Now().UTC().Format(time.RFC3339)
	// Every instance's interfaces and addresses are allocated here, after every other refusal
	// and before the first write, so a launch that cannot have an address writes nothing
	// (#1592, #1522); see ec2_eni_launch.go.
	addrTxn := p.beginAddrTxn(reqCtx)
	defer addrTxn.close()
	interfacePlans, err := p.planLaunchInterfaces(reqCtx, addrTxn, ec2LaunchNetwork{
		subnet:     targetSubnet,
		groups:     filterEmpty(securityGroupIDs),
		declared:   networkInterfaces,
		primaryIP:  req.Params["PrivateIpAddress"],
		launchTime: now,
	}, maxCount)
	if err != nil {
		return nil, "", nil, err
	}

	reservationID := generateReservationID(reqCtx.IDs)
	var instances []EC2Instance
	var spotRequests []EC2SpotInstanceRequest

	for i := 0; i < maxCount; i++ {
		inst := EC2Instance{
			InstanceID:         generateEC2InstanceID(reqCtx.IDs),
			ReservationID:      reservationID,
			ImageID:            imageID,
			InstanceType:       instanceType,
			State:              EC2InstanceState{Code: 16, Name: "running"},
			SubnetID:           subnetID,
			PrivateIPAddress:   interfacePlans[i][0].rec.PrivateIPAddress,
			SecurityGroupIDs:   filterEmpty(securityGroupIDs),
			LaunchTime:         now,
			AccountID:          reqCtx.AccountID,
			Region:             reqCtx.Region,
			KeyName:            keyName,
			IamInstanceProfile: iamInstanceProfile,
			UserData:           userData,
			Tags:               tags,

			DisableAPITermination: disableAPITermination,
			AvailabilityZone:      placementAZ,
			CPUCredits:            cpuCredits,

			DisableAPIStop:                    disableAPIStop,
			EbsOptimized:                      ebsOptimized,
			InstanceInitiatedShutdownBehavior: shutdownBehavior,
			ClientToken:                       clientToken,

			// The image's architecture, which is what API_Instance reports (#1525); an image
			// that states none falls back to the type's — see [ec2InstanceArchitecture].
			Architecture: launchedImage.Architecture,

			// The device the root volume is launched at, the AMI's own root device (#1786).
			RootDeviceName: imageDevices.rootFor(blockDeviceMappings),
		}
		if inst.Architecture == "" {
			inst.Architecture = ec2InstanceTypeArchitecture(instanceType)
		}
		if placementGroup != nil {
			inst.PlacementGroupName = placementGroup.GroupName
			inst.PlacementGroupID = placementGroup.GroupID
		}
		if !metadataOptions.empty() {
			opts := metadataOptions
			inst.MetadataOptions = &opts
		}
		if spot != nil {
			inst.InstanceLifecycle = ec2InstanceLifecycleSpot
			switch {
			case spot.fleetOnly:
			case spot.replacing != nil:
				inst.SpotInstanceRequestID = spot.replacing.SpotInstanceRequestID
			default:
				inst.SpotInstanceRequestID = generateSpotInstanceRequestID(reqCtx.IDs)
			}
		}

		// Look up VPCID from subnet and decide whether to assign a public IP.
		subnetData, _ := p.state.Get(context.Background(), ec2Namespace, "subnet:"+reqCtx.AccountID+"/"+reqCtx.Region+"/"+subnetID)
		if subnetData != nil {
			var subnet EC2Subnet
			if json.Unmarshal(subnetData, &subnet) == nil {
				inst.VPCID = subnet.VPCID
				// A launch that named no zone lands in the subnet's, which is how a
				// real launch resolves it. An explicit Placement.AvailabilityZone
				// wins, because that is the caller's stated intent even where it
				// disagrees with the subnet.
				if inst.AvailabilityZone == "" {
					inst.AvailabilityZone = subnet.AvailabilityZone
				}
				// Always set private DNS name.
				inst.PrivateDNSName = ec2PrivateDNSName(inst.PrivateIPAddress, reqCtx.Region)
				// Assign public IP for default subnets, subnets with
				// MapPublicIPOnLaunch, or when the launch explicitly requested
				// AssociatePublicIpAddress=true (the spawn #308 behavior).
				if subnet.IsDefault || subnet.MapPublicIPOnLaunch || associatePublicIP {
					inst.PublicIPAddress = generatePublicIP(inst.InstanceID)
					inst.PublicDNSName = ec2PublicDNSName(inst.PublicIPAddress, reqCtx.Region)
				}
			}
		}
		// A launch naming neither a zone nor a resolvable subnet still runs
		// somewhere. Default to the region's first zone, matching what CreateSubnet
		// does with an absent AvailabilityZone, so every instance carries a zone and
		// #489's grouping has something to group by.
		if inst.AvailabilityZone == "" {
			inst.AvailabilityZone = reqCtx.Region + "a"
		}

		// The instance's networking is its primary interface's; the interface IDs a declared
		// specification left unnamed are drawn here, from the request's own mint (#1522).
		ec2ApplyPlanToInstance(reqCtx.IDs, &inst, interfacePlans[i])

		data, err := json.Marshal(inst)
		if err != nil {
			return nil, "", nil, fmt.Errorf("ec2 runInstances marshal: %w", err)
		}
		stateKey := "instance:" + reqCtx.AccountID + "/" + reqCtx.Region + "/" + inst.InstanceID
		if err := p.state.Put(context.Background(), ec2Namespace, stateKey, data); err != nil {
			return nil, "", nil, fmt.Errorf("ec2 runInstances state.Put: %w", err)
		}
		// Update instance_ids list.
		if err := p.appendToList(reqCtx.AccountID+"/"+reqCtx.Region, "instance_ids", inst.InstanceID); err != nil {
			return nil, "", nil, err
		}
		// Materialize this instance's volumes, after the instance so they can carry
		// its ID and its zone. Each instance of a multi-count launch gets its own
		// volumes with their own IDs — two instances cannot share one EBS volume.
		if err := p.ec2CreateLaunchVolumes(reqCtx.IDs, &inst, blockDeviceMappings, imageDevices, volumeTags, now); err != nil {
			return nil, "", nil, err
		}
		instances = append(instances, inst)
		if spot != nil && !spot.fleetOnly {
			sir, err := p.fulfillSpotRequest(reqCtx, spot, inst, launchedImage, now)
			if err != nil {
				return nil, "", nil, err
			}
			spotRequests = append(spotRequests, sir)
		}
	}
	if err := p.finishLaunchInterfaces(reqCtx, addrTxn, instances, interfacePlans, interfaceTags); err != nil {
		return nil, "", nil, err
	}

	return instances, reservationID, spotRequests, nil
}

// ec2GroupItem is one groupSet>item entry, mirroring AWS's GroupIdentifier.
//
// It is declared once at package level rather than inside each response builder
// because RunInstances and DescribeInstances each declared their own instance item
// type, and the family of fields they emit had already drifted — neither carried a
// groupSet at all, so security groups accepted on a launch were invisible to every
// read (#444). One shared type means the two responses cannot disagree about the
// shape.
type ec2GroupItem struct {
	// GroupID is the security group's ID.
	GroupID string `xml:"groupId"`

	// GroupName is the group's name, omitted when it cannot be resolved.
	GroupName string `xml:"groupName,omitempty"`
}

// ec2InstanceStateItem is an instance's instanceState element.
type ec2InstanceStateItem struct {
	// Code is AWS's numeric state code (0 pending, 16 running, 48 terminated).
	Code int `xml:"code"`

	// Name is the state name the code corresponds to.
	Name string `xml:"name"`
}

// ec2PlacementItem is an instance's placement element, AWS's Placement.
//
// Three of API_Placement's ten members are emitted. availabilityZone must be readable for a
// caller to reason about TerminateInstances' zone-scoped protection rule (#489). groupName and
// groupId — "The name of the placement group that the instance is in" — are the group the launch
// named (#1193), omitted for an instance in none.
//
// The other seven are deliberately absent, each because substrate records nothing that would
// back it: affinity, hostId and hostResourceGroupArn (no Dedicated Hosts are modeled),
// availabilityZoneId (no per-account zone-ID mapping; see the launch's Placement comment),
// partitionNumber (partition assignment is not modeled), spreadDomain ("Reserved for future
// use") and tenancy (Placement.Tenancy is not read, so reporting "default" would be a claim
// about a parameter substrate ignores).
type ec2PlacementItem struct {
	// AvailabilityZone is the zone the instance was placed in.
	AvailabilityZone string `xml:"availabilityZone"`

	// GroupName is the placement group the instance is in, omitted when it is in none.
	GroupName string `xml:"groupName,omitempty"`

	// GroupID is that group's ID, omitted when it is in none.
	GroupID string `xml:"groupId,omitempty"`
}

// ec2IAMInstanceProfileItem is an instance's iamInstanceProfile element.
type ec2IAMInstanceProfileItem struct {
	// ARN is the profile's ARN, derived from the stored name when the launch gave a
	// bare name.
	ARN string `xml:"arn"`

	// ID is the profile's AWS-side identifier.
	ID string `xml:"id"`
}

// ec2InstanceItem is one instancesSet>item, the shape both RunInstances and
// DescribeInstances report an instance in.
//
// Declared once at package level because the two responses each carried their own
// copy and those copies had already drifted twice. #444 was the first round —
// neither emitted a groupSet, so security groups accepted on a launch were invisible
// to every read. By #669 they had drifted again: DescribeInstances' copy grew an
// iamInstanceProfile that RunInstances' did not, they used different Go types for the
// state element, and their placement and instanceState members were in opposite
// orders. So a launch that attached an instance profile answered without it while the
// describe that followed reported it. One shared type and one builder
// ([EC2Plugin.ec2InstanceItemFor]) mean the two responses cannot disagree about an
// instance again.
//
// Each element is named by its member's locationName in the vendored EC2 model, the name an
// SDK's parser reads, which is not always the member name: PublicIpAddress is ipAddress
// (#1776). TestEC2InstanceItem_ElementNamesAreModelMembers walks this type against the
// model, so a misnamed element fails a test rather than going silently unread by every SDK.
type ec2InstanceItem struct {
	InstanceID         string                     `xml:"instanceId"`
	ImageID            string                     `xml:"imageId"`
	InstanceType       string                     `xml:"instanceType"`
	LaunchTime         string                     `xml:"launchTime"`
	PrivateIPAddress   string                     `xml:"privateIpAddress"`
	PublicIPAddress    string                     `xml:"ipAddress,omitempty"`
	PublicDNSName      string                     `xml:"dnsName,omitempty"`
	PrivateDNSName     string                     `xml:"privateDnsName,omitempty"`
	SubnetID           string                     `xml:"subnetId"`
	VpcID              string                     `xml:"vpcId"`
	KeyName            string                     `xml:"keyName,omitempty"`
	IamInstanceProfile *ec2IAMInstanceProfileItem `xml:"iamInstanceProfile,omitempty"`
	State              ec2InstanceStateItem       `xml:"instanceState"`
	Placement          ec2PlacementItem           `xml:"placement"`
	Groups             []ec2GroupItem             `xml:"groupSet>item"`

	// Architecture is Instance's architecture, "The architecture of the image" (#1525), placed
	// after groupSet as AWS's DescribeInstances sample places it. Omitted only for an instance
	// whose image stated none and whose type the catalog does not carry; see
	// [ec2InstanceArchitecture].
	Architecture string `xml:"architecture,omitempty"`

	// RootDeviceType and RootDeviceName are Instance's rootDeviceType and rootDeviceName (#1786),
	// in the order AWS's DescribeInstances sample places them after architecture: "ebs", and the
	// device the root volume was launched at ([EC2Instance.RootDeviceName]). Every launch attaches
	// an EBS root volume, so the type is "ebs" even for an AMI registered as instance-store backed.
	// Both are omitted for a record that carries no root device name.
	RootDeviceType string `xml:"rootDeviceType,omitempty"`
	RootDeviceName string `xml:"rootDeviceName,omitempty"`

	// ClientToken, EbsOptimized and SourceDestCheck are Instance's clientToken, ebsOptimized and
	// sourceDestCheck (#1758, #1738). clientToken is omitted for an instance launched with no
	// token, as "if applicable" allows; sourceDestCheck is the primary interface's
	// ([ec2InstanceSourceDestCheck]).
	ClientToken     string `xml:"clientToken,omitempty"`
	EbsOptimized    bool   `xml:"ebsOptimized"`
	SourceDestCheck bool   `xml:"sourceDestCheck"`

	Tags []ec2TagItem `xml:"tagSet>item"`

	// BlockDeviceMappings is the instance's view of its EBS volumes, derived from the
	// volume records rather than from the mappings the launch recorded (#669). It is
	// omitted when the instance has none, which is the shape AWS's own DescribeInstances
	// sample shows for an instance-store-backed instance.
	BlockDeviceMappings []ec2BlockDeviceMappingItem `xml:"blockDeviceMapping>item,omitempty"`

	NetworkInterfaces []ec2NetworkInterfaceItem `xml:"networkInterfaceSet>item,omitempty"`

	// InstanceLifecycle and SpotInstanceRequestID are Instance's instanceLifecycle and
	// spotInstanceRequestId, both omitted for an On-Demand instance (#1436).
	InstanceLifecycle     string `xml:"instanceLifecycle,omitempty"`
	SpotInstanceRequestID string `xml:"spotInstanceRequestId,omitempty"`

	// MetadataOptions is Instance's metadataOptions, rendered for every instance (#1471):
	// `pending` from RunInstances and `applied` from DescribeInstances; see
	// [ec2InstanceMetadataOptionsFor] for which members and why.
	MetadataOptions *ec2InstanceMetadataOptionsXML `xml:"metadataOptions"`

	// StateTransitionReason and StateReason are Instance's reason and stateReason, recorded by
	// a transition another service made (see ec2_internal_actions.go) and omitted otherwise.
	StateTransitionReason string              `xml:"reason,omitempty"`
	StateReason           *ec2StateReasonItem `xml:"stateReason,omitempty"`
}

// ec2InstanceItemFor builds one instance's response item, shared by RunInstances and
// DescribeInstances so neither can report an instance differently from the other.
//
// mappings is the instance's block device set, resolved by the caller: both callers
// read every volume in the account and region once and bucket by instance, because a
// per-instance read would turn one List into an instances × volumes scan. interfaces is
// read the same way, through [EC2Plugin.ec2InterfacesByInstance].
//
// metadataState is the metadataOptions state to report. It is the one member the two
// responses deliberately differ on: every example output on the CLI's run-instances page
// reports `"State": "pending"` for a launch, and DescribeInstances reports `applied` once
// the options are in force — which here is by the next observation (#1471).
func (p *EC2Plugin) ec2InstanceItemFor(
	reqCtx *RequestContext,
	inst EC2Instance,
	mappings []ec2BlockDeviceMappingItem,
	interfaces *ec2InterfaceIndex,
	metadataState string,
) ec2InstanceItem {
	item := ec2InstanceItem{
		InstanceID:       inst.InstanceID,
		ImageID:          inst.ImageID,
		InstanceType:     inst.InstanceType,
		LaunchTime:       inst.LaunchTime,
		PrivateIPAddress: inst.PrivateIPAddress,
		PublicIPAddress:  inst.PublicIPAddress,
		PublicDNSName:    inst.PublicDNSName,
		PrivateDNSName:   inst.PrivateDNSName,
		SubnetID:         inst.SubnetID,
		VpcID:            inst.VPCID,
		KeyName:          inst.KeyName,
		State:            ec2InstanceStateItem{Code: inst.State.Code, Name: inst.State.Name},
		Placement: ec2PlacementItem{
			AvailabilityZone: inst.AvailabilityZone,
			GroupName:        inst.PlacementGroupName,
			GroupID:          inst.PlacementGroupID,
		},
		Groups:              p.ec2GroupItems(reqCtx, ec2InstanceGroups(inst, interfaces)),
		Architecture:        ec2InstanceArchitecture(inst),
		RootDeviceType:      ec2InstanceRootDeviceType(inst),
		RootDeviceName:      inst.RootDeviceName,
		ClientToken:         inst.ClientToken,
		EbsOptimized:        inst.EbsOptimized,
		SourceDestCheck:     ec2InstanceSourceDestCheck(inst, interfaces),
		BlockDeviceMappings: mappings,
		NetworkInterfaces:   p.ec2NetworkInterfaceItems(reqCtx, ec2InstanceInterfaces(inst, interfaces)),

		InstanceLifecycle:     inst.InstanceLifecycle,
		SpotInstanceRequestID: inst.SpotInstanceRequestID,
		MetadataOptions:       ec2InstanceMetadataOptionsFor(inst.MetadataOptions, metadataState),
	}
	// Echo the IAM instance profile set at launch (#331), resolved against IAM state so
	// two describes of one instance report one id (#1291). The stored value is the name
	// or ARN supplied; see ec2_instance_profile.go for what decides the id and the ARN.
	item.IamInstanceProfile = p.ec2InstanceProfileItem(reqCtx, inst.IamInstanceProfile)
	item.StateTransitionReason, item.StateReason = inst.StateTransitionReason, ec2StateReasonItemFor(inst)
	// Echo launch-time tags (from TagSpecifications) — real EC2 populates tagSet in
	// the RunInstances response, not just DescribeInstances (#351).
	for _, t := range inst.Tags {
		item.Tags = append(item.Tags, ec2TagItem{Key: t.Key, Value: t.Value}) //nolint:staticcheck // XML tags differ from EC2Tag's JSON tags.
	}
	return item
}

// ec2GroupItems builds the groupSet entries for an instance's security groups.
//
// A group whose stored record cannot be read contributes its ID with no name
// rather than a fabricated one: a caller comparing groupName against what it
// created would rather see the field absent than see a plausible wrong value.
func (p *EC2Plugin) ec2GroupItems(reqCtx *RequestContext, groupIDs []string) []ec2GroupItem {
	if len(groupIDs) == 0 {
		return nil
	}
	items := make([]ec2GroupItem, 0, len(groupIDs))
	for _, id := range groupIDs {
		item := ec2GroupItem{GroupID: id}
		key := "sg:" + reqCtx.AccountID + "/" + reqCtx.Region + "/" + id
		if data, err := p.state.Get(context.Background(), ec2Namespace, key); err == nil && data != nil {
			var sg EC2SecurityGroup
			if json.Unmarshal(data, &sg) == nil {
				item.GroupName = sg.GroupName
			}
		}
		items = append(items, item)
	}
	return items
}

// runInstancesResponse renders a launch's instances.
//
// It reports the same members DescribeInstances does, through the one shared
// [ec2InstanceItem]: networkInterfaceSet, whose presence AWS's own sample response
// carries (#455); tagSet, which real EC2 populates on a launch (#351);
// iamInstanceProfile, which DescribeInstances reports too (#669); and blockDeviceMapping.
//
// blockDeviceMapping is a deliberate divergence. AWS's only RunInstances sample
// response emits <blockDeviceMapping /> empty, on a pending instance whose request
// declared no mappings at all — so the reference neither shows nor forbids a populated
// set here. Substrate renders one on the grounds networkInterfaceSet already uses: its
// instances are running by the time RunInstances answers and their volumes already
// exist, so reporting the instance as having no block devices would contradict the
// state beside it.
func (p *EC2Plugin) runInstancesResponse(instances []EC2Instance, reservationID string, reqCtx *RequestContext, retried bool) (*AWSResponse, error) {
	type response struct {
		XMLName       xml.Name          `xml:"RunInstancesResponse"`
		XMLNS         string            `xml:"xmlns,attr"`
		ReservationID string            `xml:"reservationId"`
		OwnerID       string            `xml:"ownerId"`
		Instances     []ec2InstanceItem `xml:"instancesSet>item"`
	}

	mappings, err := p.ec2BlockDeviceMappingsByInstance(reqCtx.AccountID, reqCtx.Region)
	if err != nil {
		return nil, err
	}
	interfaces, err := p.ec2InterfacesByInstance(reqCtx.AccountID, reqCtx.Region)
	if err != nil {
		return nil, err
	}

	resp := response{
		XMLNS:         "http://ec2.amazonaws.com/doc/2016-11-15/",
		ReservationID: reservationID,
		OwnerID:       reqCtx.AccountID,
	}
	for _, inst := range instances {
		// A freshly launched instance reports `pending` here, which `API_RunInstances`' own sample
		// response publishes (code 0) and `ec2-instance-lifecycle.html` states as prose: "When you
		// launch an instance, it enters the pending state." The record already holds `running`, so
		// the first DescribeInstances settles it unless a seed says otherwise (#514). The loop
		// variable is a copy, so nothing here reaches state.
		//
		// A ClientToken retry launched nothing, so it reports each instance as it is now: the state
		// an observation would see, peeked so the retry spends none of a seeded countdown, and the
		// metadata options in force (#1758). The idempotency guide allows it — "the result might
		// contain updated information, such as the current creation status" — and the launch's own
		// `pending` would misreport an instance that has since been stopped or terminated.
		metadataState := ec2MetadataOptionsPending
		if retried {
			inst.State = p.peekInstanceState(inst)
			metadataState = ec2MetadataOptionsApplied
		} else {
			inst.State = ec2ReportedTransition(inst.State)
		}
		resp.Instances = append(resp.Instances,
			p.ec2InstanceItemFor(reqCtx, inst, mappings[inst.InstanceID], interfaces, metadataState))
	}

	return ec2XMLResponse(http.StatusOK, resp)
}

// ec2InstanceMatchesFilters reports whether an instance satisfies every supplied
// DescribeInstances filter (filters are AND-combined; each filter's values are
// OR-combined).
//
// An unrecognized filter name never reaches here: [ec2InstanceFilterSpec] refuses it
// before the scan (#687). So the names this function does not handle are exactly the
// ones DescribeInstances documents and substrate keeps no state to answer, and those
// are inert — see [ec2InstanceMatchesFilter].
//
// idx is the account and Region's interfaces, which source-dest-check reads the primary
// interface's attribute from; nil for a caller whose filter set has no such name.
func ec2InstanceMatchesFilters(inst EC2Instance, idx *ec2InterfaceIndex, filters map[string][]string) bool {
	for name, values := range filters {
		if !ec2InstanceMatchesFilter(inst, idx, name, values) {
			return false
		}
	}
	return true
}

// ec2InstanceMatchesFilter evaluates a single filter against an instance.
//
// A name it does not handle is one of the 122 DescribeInstances documents over instance
// members substrate does not model, and it is **inert** — the instance matches, as it
// does in [ec2VolumeMatchesFilter] and every other describe (#687). Matching nothing would
// guard against returning resources the caller meant to exclude, but an unknown name is
// refused as a typo before it reaches here, which answers that concern better.
func ec2InstanceMatchesFilter(inst EC2Instance, idx *ec2InterfaceIndex, name string, values []string) bool {
	// tag:<key> — instance has a tag with that key whose value is in values.
	if tagKey, ok := strings.CutPrefix(name, "tag:"); ok {
		for _, t := range inst.Tags {
			if t.Key == tagKey && ec2FilterAccepts(values, t.Value) {
				return true
			}
		}
		return false
	}

	switch name {
	case "instance-state-name":
		return ec2FilterAccepts(values, inst.State.Name)
	case "instance-state-code":
		return ec2FilterAccepts(values, strconv.Itoa(inst.State.Code))
	case "instance-id":
		return ec2FilterAccepts(values, inst.InstanceID)
	case "instance-type":
		return ec2FilterAccepts(values, inst.InstanceType)
	case "image-id":
		return ec2FilterAccepts(values, inst.ImageID)
	case "vpc-id":
		return ec2FilterAccepts(values, inst.VPCID)
	case "subnet-id":
		return ec2FilterAccepts(values, inst.SubnetID)
	case "key-name":
		return ec2FilterAccepts(values, inst.KeyName)
	case "instance-lifecycle":
		// An On-Demand instance carries no lifecycle — AWS omits the member — so it matches
		// no value of the filter (#1436).
		return inst.InstanceLifecycle != "" && ec2FilterAccepts(values, inst.InstanceLifecycle)
	case "spot-instance-request-id":
		return inst.SpotInstanceRequestID != "" && ec2FilterAccepts(values, inst.SpotInstanceRequestID)
	case "availability-zone":
		// The reference names this filter "availability-zone", not
		// "placement.availability-zone" — the placement family's filters are
		// spelled out individually in DescribeInstances' filter list.
		return ec2FilterAccepts(values, inst.AvailabilityZone)
	case "architecture":
		// Evaluated against the value the instance renders (#1525), so a filter and a read agree,
		// as #750's rule for a newly rendered member requires.
		return ec2FilterAccepts(values, ec2InstanceArchitecture(inst))
	case "placement-group-name":
		// An instance in no placement group carries no name and matches no value (#1193). The page
		// publishes no placement-group-id filter.
		return inst.PlacementGroupName != "" && ec2FilterAccepts(values, inst.PlacementGroupName)
	case "client-token":
		// "The idempotency token you provided when you launched the instance" (#1758): an instance
		// launched with none matches no value.
		return inst.ClientToken != "" && ec2FilterAccepts(values, inst.ClientToken)
	case "ebs-optimized":
		// Evaluated against the members the instance renders (#1738), as architecture is.
		return ec2FilterAccepts(values, strconv.FormatBool(inst.EbsOptimized))
	case "source-dest-check":
		return ec2FilterAccepts(values, strconv.FormatBool(ec2InstanceSourceDestCheck(inst, idx)))
	case "ip-address":
		// "The public IPv4 address of the instance", the ipAddress the item renders (#1776): an
		// instance with none matches no value.
		return inst.PublicIPAddress != "" && ec2FilterAccepts(values, inst.PublicIPAddress)
	case "root-device-name", "root-device-type":
		// The members the item renders (#1786); a record carrying no root device renders
		// neither and matches no value.
		got := inst.RootDeviceName
		if name == "root-device-type" {
			got = ec2InstanceRootDeviceType(inst)
		}
		return got != "" && ec2FilterAccepts(values, got)
	case "tag-key":
		// Instance has a tag with any of the requested keys (any value).
		for _, t := range inst.Tags {
			if ec2FilterAccepts(values, t.Key) {
				return true
			}
		}
		return false
	default:
		// A documented filter substrate cannot evaluate is inert; see the doc comment.
		return true
	}
}

// ec2ReservationItem is one member of DescribeInstances' reservationSet.
//
// Package-level rather than local to the handler so [ec2PageReservations] can be a named,
// documented helper beside the other pagination rules instead of twenty lines inlined in the
// middle of the walk — the same reason [ec2InstanceItem] is declared once.
type ec2ReservationItem struct {
	// ReservationID is the ID of the reservation the instances were launched under.
	ReservationID string `xml:"reservationId"`

	// OwnerID is the account that owns the reservation.
	OwnerID string `xml:"ownerId"`

	// Instances are the reservation's instances that this page reports, which for a reservation
	// straddling a page boundary is a subset of the ones it holds.
	Instances []ec2InstanceItem `xml:"instancesSet>item"`
}

// describeInstances reports the account's instances in the region, grouped into the reservations
// they were launched under, one page at a time.
//
// It paginates (#917). API_DescribeInstances publishes MaxResults with no Valid Range and no
// Default, so the bound is [ec2MinUnpublishedMaxResults] with [ec2NoMaxResultsCeiling] rather than
// the 5–1000 three sibling pages publish (#671). It is also the one page of the nine that repeats
// the ID-list rule against its own parameter — "You cannot specify this parameter and the instance
// IDs parameter in the same request" — which [ec2RefuseIDsWithMaxResults] answers.
//
// **MaxResults counts instances, not reservations**, and that is substrate's reading: the page says
// only "the maximum number of items", and nowhere states which of the two nested lists an item is.
// It is the reading the parameter's purpose forces. Counting reservations would leave MaxResults
// unable to bound a response at all — one RunInstances with MinCount=500 is a single reservation,
// so a page of five could hold five hundred instances — and NextToken's own text, "Pagination
// continues from the end of the items returned by the previous request", describes a position in a
// flat sequence rather than in the grouping. See [ec2PageReservations] for what that means for a
// reservation whose instances straddle a boundary.
func (p *EC2Plugin) describeInstances(reqCtx *RequestContext, req *AWSRequest) (*AWSResponse, error) {
	instanceIDs := extractIndexedParams(req.Params, "InstanceId")
	if awsErr := ec2RefuseIDsWithMaxResults(req.Params, "InstanceId", instanceIDs); awsErr != nil {
		return nil, awsErr
	}
	maxResults, awsErr := ec2MaxResults(req.Params, ec2MinUnpublishedMaxResults, ec2NoMaxResultsCeiling)
	if awsErr != nil {
		return nil, awsErr
	}
	offset, awsErr := ec2NextTokenOffset(req.Params)
	if awsErr != nil {
		return nil, awsErr
	}
	ids := newEC2IDFilter(instanceIDs, ec2InstanceIDKind)
	if err := ids.validate(); err != nil {
		return nil, err
	}
	// The spec check runs before the scan, so a refusal cannot depend on whether any
	// instance matched (#687). [ec2IDFilter.unresolved] already documents the same
	// ordering rule from the other side: a resource a filter excluded still counts as
	// resolved.
	if err := ec2InstanceFilterSpec().check(req.Params); err != nil {
		return nil, err
	}
	filters := extractEC2Filters(req.Params)

	allKeys, err := p.state.List(context.Background(), ec2Namespace, "instance:"+reqCtx.AccountID+"/"+reqCtx.Region+"/")
	if err != nil {
		return nil, fmt.Errorf("ec2 describeInstances list: %w", err)
	}

	type response struct {
		XMLName      xml.Name             `xml:"DescribeInstancesResponse"`
		XMLNS        string               `xml:"xmlns,attr"`
		Reservations []ec2ReservationItem `xml:"reservationSet>item"`
		NextToken    string               `xml:"nextToken,omitempty"`
	}

	// Every volume in the account and region, read once and bucketed by instance:
	// this loop already does a Get per instance and a Get per security group, so a
	// per-instance volume List would compound into an instances × volumes scan.
	mappings, err := p.ec2BlockDeviceMappingsByInstance(reqCtx.AccountID, reqCtx.Region)
	if err != nil {
		return nil, err
	}
	interfaces, err := p.ec2InterfacesByInstance(reqCtx.AccountID, reqCtx.Region)
	if err != nil {
		return nil, err
	}

	resp := response{XMLNS: "http://ec2.amazonaws.com/doc/2016-11-15/"}
	resMap := make(map[string]*ec2ReservationItem)

	for _, k := range allKeys {
		data, getErr := p.state.Get(context.Background(), ec2Namespace, k)
		if getErr != nil || data == nil {
			continue
		}
		var inst EC2Instance
		if json.Unmarshal(data, &inst) != nil {
			continue
		}
		// Filter by IDs.
		if !ids.match(inst.InstanceID) {
			continue
		}
		// This observation's state, which for a seeded instance mid-transition is the published
		// transient one (#514). Substituted onto the local copy *before* the filters rather than
		// at render time, so `instance-state-name` selects on the state the body reports; a filter
		// matching `stopped` while the item rendered `stopping` would be an answer no caller could
		// act on. After the ID filter, so a describe of one instance cannot burn another's
		// countdown — see [progressionObservedKey]. An unseeded instance is returned unchanged.
		inst.State = p.observeInstanceState(inst)
		// Apply all DescribeInstances filters, AND-combined.
		if !ec2InstanceMatchesFilters(inst, interfaces, filters) {
			continue
		}

		item := p.ec2InstanceItemFor(reqCtx, inst, mappings[inst.InstanceID], interfaces, ec2MetadataOptionsApplied)

		if _, ok := resMap[inst.ReservationID]; !ok {
			resMap[inst.ReservationID] = &ec2ReservationItem{
				ReservationID: inst.ReservationID,
				OwnerID:       reqCtx.AccountID,
			}
		}
		resMap[inst.ReservationID].Instances = append(resMap[inst.ReservationID].Instances, item)
	}

	if err := ids.unresolved(); err != nil {
		return nil, err
	}

	// Sorting [StateManager.List] made the instances *within* a reservation deterministic, but
	// the reservations themselves are bucketed through a map, so the reservationSet's own member
	// order was still Go's map order and two identical DescribeInstances calls in one run could
	// answer differently (#865). AWS documents no order for reservationSet, so the reservation ID
	// is substrate's reading — the same choice, for the same reason, as every other listing here.
	for _, res := range resMap {
		resp.Reservations = append(resp.Reservations, *res)
	}
	sort.Slice(resp.Reservations, func(i, j int) bool {
		return resp.Reservations[i].ReservationID < resp.Reservations[j].ReservationID
	})
	resp.Reservations, resp.NextToken = ec2PageReservations(resp.Reservations, offset, maxResults)
	return ec2XMLResponse(http.StatusOK, resp)
}

func (p *EC2Plugin) terminateInstances(reqCtx *RequestContext, req *AWSRequest) (*AWSResponse, error) {
	return p.terminateInstanceIDs(reqCtx, extractIndexedParams(req.Params, "InstanceId"), true)
}

// terminateForAutoScaling terminates instances on an Auto Scaling group's behalf, which
// termination protection does not stop: "Enabling termination protection does not prevent
// Amazon EC2 Auto Scaling from terminating an instance when the instance is unhealthy or
// during scale-in events" (EC2 user guide, Change instance termination protection). It is a
// method rather than a request flag for the reason [EC2Plugin.runInstances] gives: no request
// a caller can send reaches it (#1460).
func (p *EC2Plugin) terminateForAutoScaling(reqCtx *RequestContext, ids []string) error {
	_, err := p.terminateInstanceIDs(reqCtx, ids, false)
	return err
}

// terminateInstanceIDs terminates ids, honoring termination protection when honorProtection
// is set — always, for a TerminateInstances request.
func (p *EC2Plugin) terminateInstanceIDs(reqCtx *RequestContext, ids []string, honorProtection bool) (*AWSResponse, error) {
	return p.terminateInstanceIDsBecause(reqCtx, ids, honorProtection, nil)
}

// terminateInstanceIDsBecause is [EC2Plugin.terminateInstanceIDs] recording why the instances
// were terminated; nil records a caller's own termination (see ec2_internal_actions.go).
func (p *EC2Plugin) terminateInstanceIDsBecause(
	reqCtx *RequestContext, ids []string, honorProtection bool, why *ec2InternalTransition,
) (*AWSResponse, error) {
	p.instMu.Lock()
	defer p.instMu.Unlock()
	type stateChange struct {
		InstanceID   string `xml:"instanceId"`
		CurrentState struct {
			Code int    `xml:"code"`
			Name string `xml:"name"`
		} `xml:"currentState"`
		PreviousState struct {
			Code int    `xml:"code"`
			Name string `xml:"name"`
		} `xml:"previousState"`
	}
	type response struct {
		XMLName xml.Name      `xml:"TerminateInstancesResponse"`
		XMLNS   string        `xml:"xmlns,attr"`
		Items   []stateChange `xml:"instancesSet>item"`
	}
	resp := response{XMLNS: "http://ec2.amazonaws.com/doc/2016-11-15/"}

	// Pass 1: resolve every named instance before terminating any. A bad ID fails
	// the whole request without writing state, which is what the reference means by
	// "If you specify multiple instances and the request fails (for example,
	// because of a single incorrect instance ID), none of the instances are
	// terminated." Termination protection is the other pre-flight, and it needs the
	// full set in hand because its scope is the Availability Zone (#489).
	instances := make([]EC2Instance, 0, len(ids))
	keys := make([]string, 0, len(ids))
	for _, id := range ids {
		key := "instance:" + reqCtx.AccountID + "/" + reqCtx.Region + "/" + id
		data, err := p.state.Get(context.Background(), ec2Namespace, key)
		if err != nil {
			return nil, fmt.Errorf("ec2 terminateInstances get: %w", err)
		}
		if lookupErr := ec2RequireResource(ec2InstanceIDKind, id, data != nil); lookupErr != nil {
			return nil, lookupErr
		}
		var inst EC2Instance
		if err := json.Unmarshal(data, &inst); err != nil {
			return nil, fmt.Errorf("ec2 terminateInstances unmarshal: %w", err)
		}
		instances = append(instances, inst)
		keys = append(keys, key)
	}

	// Pass 2: terminate every instance in a zone that holds no protected instance,
	// then report the failure if any zone was blocked. The terminations persist —
	// the request "reports failure" while the unaffected zones still went through —
	// so the ordering here is the behavior, not an implementation detail.
	blocked := map[string]EC2Instance{}
	if honorProtection {
		blocked = ec2TerminationProtectionBlocked(instances)
	}
	for i, inst := range instances {
		if _, azBlocked := blocked[inst.AvailabilityZone]; azBlocked {
			continue
		}
		prev := inst.State
		if prev.Name == ec2StateTerminated {
			// Already terminated: the record, its reasons, TerminatedTime and its countdown are
			// left as the first termination wrote them, and only the settlement that termination
			// may not have finished is repeated ([EC2Plugin.resettleTerminated]). Both states are
			// the one a describe would report now, shutting-down while a seeded countdown runs,
			// read without spending an observation.
			if err := p.resettleTerminated(reqCtx, inst); err != nil {
				return nil, err
			}
			seen := p.peekInstanceState(inst)
			sc := stateChange{InstanceID: inst.InstanceID}
			sc.CurrentState.Code, sc.CurrentState.Name = seen.Code, seen.Name
			sc.PreviousState.Code, sc.PreviousState.Name = seen.Code, seen.Name
			resp.Items = append(resp.Items, sc)
			continue
		}
		at := why.when(p.tc.Now())
		inst.State = EC2InstanceState{Code: 48, Name: ec2StateTerminated}
		inst.TerminatedTime = at.UTC().Format(time.RFC3339)
		why.apply(&inst, at)
		// The countdown restarts at the transition rather than at seed time, so a seeded instance
		// that has already settled into `running` observes `shutting-down` from here (#514).
		if err := p.resetInstanceObservations(inst.InstanceID); err != nil {
			return nil, err
		}
		newData, err := json.Marshal(inst)
		if err != nil {
			return nil, fmt.Errorf("ec2 terminateInstances marshal: %w", err)
		}
		if err := p.state.Put(context.Background(), ec2Namespace, keys[i], newData); err != nil {
			return nil, fmt.Errorf("ec2 terminateInstances state.Put: %w", err)
		}
		// Its interfaces are deleted or detached and its addresses released (#1522, #1592). An
		// instance already terminated took the branch above, which repeats this only when the
		// first termination left an interface attached.
		if err := p.settleInstanceInterfaces(reqCtx, inst); err != nil {
			return nil, err
		}
		// Settle the instance's volumes: delete those whose attachment says to, and
		// release the rest. A volume left in-use on a terminated instance would be a
		// state real EC2 never reaches (#666).
		if err := p.ec2DeleteInstanceVolumes(reqCtx.AccountID, reqCtx.Region, inst.InstanceID); err != nil {
			return nil, err
		}
		// A Spot Instance's request is settled — closed, or for an active persistent request a
		// replacement launched — after the instance itself is written terminated (#1436).
		if inst.SpotInstanceRequestID != "" {
			if err := p.onSpotInstanceTerminated(reqCtx, inst, why.spotTerminationStatus(), at); err != nil {
				return nil, err
			}
		}

		// `shutting-down`, which `API_TerminateInstances`' sample response publishes as
		// `currentState` (code 32) and the lifecycle page states — "preparing to be terminated"
		// (#514).
		cur := ec2ReportedTransition(inst.State)
		sc := stateChange{InstanceID: inst.InstanceID}
		sc.CurrentState.Code = cur.Code
		sc.CurrentState.Name = cur.Name
		sc.PreviousState.Code = prev.Code
		sc.PreviousState.Name = prev.Name
		resp.Items = append(resp.Items, sc)
	}
	if len(blocked) > 0 {
		// Report the protected instance that appeared first in request order, so the
		// message is stable across replays rather than depending on map iteration.
		for _, inst := range instances {
			if blocking, azBlocked := blocked[inst.AvailabilityZone]; azBlocked {
				return nil, ec2TerminationRefusal(blocking)
			}
		}
	}
	return ec2XMLResponse(http.StatusOK, resp)
}

func (p *EC2Plugin) stopInstances(reqCtx *RequestContext, req *AWSRequest) (*AWSResponse, error) {
	p.instMu.Lock()
	defer p.instMu.Unlock()
	ids := extractIndexedParams(req.Params, "InstanceId")
	type stateChange struct {
		InstanceID   string `xml:"instanceId"`
		CurrentState struct {
			Code int    `xml:"code"`
			Name string `xml:"name"`
		} `xml:"currentState"`
		PreviousState struct {
			Code int    `xml:"code"`
			Name string `xml:"name"`
		} `xml:"previousState"`
	}
	type response struct {
		XMLName xml.Name      `xml:"StopInstancesResponse"`
		XMLNS   string        `xml:"xmlns,attr"`
		Items   []stateChange `xml:"instancesSet>item"`
	}
	resp := response{XMLNS: "http://ec2.amazonaws.com/doc/2016-11-15/"}
	// Pass 1 resolves every named instance and decides every refusal before any instance is
	// stopped, so a request naming one stop-protected instance stops none of them (#1738). That is
	// substrate's reading: no page states what a mixed request does, and stopping the others would
	// leave a refused request's effects behind.
	instances := make([]EC2Instance, 0, len(ids))
	for _, id := range ids {
		key := "instance:" + reqCtx.AccountID + "/" + reqCtx.Region + "/" + id
		data, err := p.state.Get(context.Background(), ec2Namespace, key)
		if err != nil {
			return nil, fmt.Errorf("ec2 stopInstances get: %w", err)
		}
		if lookupErr := ec2RequireResource(ec2InstanceIDKind, id, data != nil); lookupErr != nil {
			return nil, lookupErr
		}
		var inst EC2Instance
		if err := json.Unmarshal(data, &inst); err != nil {
			return nil, fmt.Errorf("ec2 stopInstances unmarshal: %w", err)
		}
		if inst.State.Name == ec2StateTerminated {
			return nil, ec2CannotTransitionTerminated("stopped")
		}
		if inst.DisableAPIStop {
			return nil, ec2StopProtectedError(id, "stopped")
		}
		instances = append(instances, inst)
	}
	for _, inst := range instances {
		id := inst.InstanceID
		key := "instance:" + reqCtx.AccountID + "/" + reqCtx.Region + "/" + id
		prev := inst.State
		inst.State = EC2InstanceState{Code: 80, Name: ec2StateStopped}
		ec2ClearStateReason(&inst)
		newData, err := json.Marshal(inst)
		if err != nil {
			return nil, fmt.Errorf("ec2 stopInstances marshal: %w", err)
		}
		if err := p.state.Put(context.Background(), ec2Namespace, key, newData); err != nil {
			return nil, fmt.Errorf("ec2 stopInstances state.Put: %w", err)
		}
		if err := p.resetInstanceObservations(id); err != nil {
			return nil, err
		}
		// `stopping`, published as this operation's own `currentState` (code 64) (#514).
		cur := ec2ReportedTransition(inst.State)
		sc := stateChange{InstanceID: id}
		sc.CurrentState.Code = cur.Code
		sc.CurrentState.Name = cur.Name
		sc.PreviousState.Code = prev.Code
		sc.PreviousState.Name = prev.Name
		resp.Items = append(resp.Items, sc)
	}
	return ec2XMLResponse(http.StatusOK, resp)
}

func (p *EC2Plugin) startInstances(reqCtx *RequestContext, req *AWSRequest) (*AWSResponse, error) {
	p.instMu.Lock()
	defer p.instMu.Unlock()
	ids := extractIndexedParams(req.Params, "InstanceId")
	type stateChange struct {
		InstanceID   string `xml:"instanceId"`
		CurrentState struct {
			Code int    `xml:"code"`
			Name string `xml:"name"`
		} `xml:"currentState"`
		PreviousState struct {
			Code int    `xml:"code"`
			Name string `xml:"name"`
		} `xml:"previousState"`
	}
	type response struct {
		XMLName xml.Name      `xml:"StartInstancesResponse"`
		XMLNS   string        `xml:"xmlns,attr"`
		Items   []stateChange `xml:"instancesSet>item"`
	}
	resp := response{XMLNS: "http://ec2.amazonaws.com/doc/2016-11-15/"}
	for _, id := range ids {
		key := "instance:" + reqCtx.AccountID + "/" + reqCtx.Region + "/" + id
		data, err := p.state.Get(context.Background(), ec2Namespace, key)
		if err != nil {
			return nil, fmt.Errorf("ec2 startInstances get: %w", err)
		}
		if lookupErr := ec2RequireResource(ec2InstanceIDKind, id, data != nil); lookupErr != nil {
			return nil, lookupErr
		}
		var inst EC2Instance
		if err := json.Unmarshal(data, &inst); err != nil {
			return nil, fmt.Errorf("ec2 startInstances unmarshal: %w", err)
		}
		if inst.State.Name == ec2StateTerminated {
			return nil, ec2CannotTransitionTerminated("started")
		}
		prev := inst.State
		inst.State = EC2InstanceState{Code: 16, Name: ec2StateRunning}
		ec2ClearStateReason(&inst)
		newData, err := json.Marshal(inst)
		if err != nil {
			return nil, fmt.Errorf("ec2 startInstances marshal: %w", err)
		}
		if err := p.state.Put(context.Background(), ec2Namespace, key, newData); err != nil {
			return nil, fmt.Errorf("ec2 startInstances state.Put: %w", err)
		}
		if err := p.resetInstanceObservations(id); err != nil {
			return nil, err
		}
		if err := p.onSpotInstanceStarted(reqCtx, inst); err != nil {
			return nil, err
		}
		// `pending`, published as this operation's own `currentState` (code 0) (#514).
		cur := ec2ReportedTransition(inst.State)
		sc := stateChange{InstanceID: id}
		sc.CurrentState.Code = cur.Code
		sc.CurrentState.Name = cur.Name
		sc.PreviousState.Code = prev.Code
		sc.PreviousState.Name = prev.Name
		resp.Items = append(resp.Items, sc)
	}
	return ec2XMLResponse(http.StatusOK, resp)
}

// describeInstanceStatus reports each instance's state.
//
// The three filters substrate can evaluate here — availability-zone, instance-state-code and
// instance-state-name — are spelled identically on DescribeInstances' page and read the same
// members, so this delegates to [ec2InstanceMatchesFilters] rather than growing a fourteenth
// matcher that would duplicate three arms.
//
// That reuse is safe *because* [ec2InstanceStatusFilterSpec] gates which names arrive: none of
// the fifteen names it accepts-but-leaves-inert (the health, event and operator families, plus
// availability-zone-id) appears as a case in [ec2InstanceMatchesFilter], so each falls to its
// default arm and stays inert. The hazard to know about: promoting one of those names to an
// evaluated case on DescribeInstances would silently start evaluating it here too, against
// whatever DescribeInstances means by it. Add an arm to the spec's own matcher instead if the
// two operations ever need to read one name differently.
//
// IncludeAllInstances is not implemented: AWS returns only running instances by default, and
// substrate returns every instance regardless. Stated in docs/reference/ec2.md rather than guessed
// at, because narrowing it would change what a caller with no filters sees.
//
// It paginates (#1024): API_DescribeInstanceStatus publishes MaxResults and NextToken, so a caller
// paging this listing sees the pages it sees in production. The three rules are [ec2MaxResults],
// [ec2NextTokenOffset] and [ec2Page]. The page publishes **no** range for MaxResults — only "The
// maximum number of items to return for this request", type Integer — so the bound is
// [ec2MinUnpublishedMaxResults] with [ec2NoMaxResultsCeiling] rather than the 5–1000 three sibling
// describes publish, per #671.
//
// This is also the one page of the sixteen besides API_DescribeInstances that repeats the
// service-wide ID-list prohibition against its own parameter — "You cannot specify this parameter
// and the instance IDs parameter in the same request" — so [ec2RefuseIDsWithMaxResults] is
// published here twice over rather than only service-wide.
func (p *EC2Plugin) describeInstanceStatus(reqCtx *RequestContext, req *AWSRequest) (*AWSResponse, error) {
	instanceIDs := extractIndexedParams(req.Params, "InstanceId")
	if awsErr := ec2RefuseIDsWithMaxResults(req.Params, "InstanceId", instanceIDs); awsErr != nil {
		return nil, awsErr
	}
	maxResults, awsErr := ec2MaxResults(req.Params, ec2MinUnpublishedMaxResults, ec2NoMaxResultsCeiling)
	if awsErr != nil {
		return nil, awsErr
	}
	offset, awsErr := ec2NextTokenOffset(req.Params)
	if awsErr != nil {
		return nil, awsErr
	}
	ids := newEC2IDFilter(instanceIDs, ec2InstanceIDKind)
	if err := ids.validate(); err != nil {
		return nil, err
	}
	if err := ec2InstanceStatusFilterSpec().check(req.Params); err != nil {
		return nil, err
	}
	filters := extractEC2Filters(req.Params)
	type statusItem struct {
		InstanceID string `xml:"instanceId"`
		// AvailabilityZone is rendered because the availability-zone filter selects on
		// it: a caller narrowing to one zone could not otherwise read back which zone
		// it got, which is the same unreadable-answer defect the filters themselves
		// were (#695). AWS's own instanceStatusSet item carries it.
		AvailabilityZone string `xml:"availabilityZone,omitempty"`
		InstanceState    struct {
			Code int    `xml:"code"`
			Name string `xml:"name"`
		} `xml:"instanceState"`
	}
	type response struct {
		XMLName   xml.Name     `xml:"DescribeInstanceStatusResponse"`
		XMLNS     string       `xml:"xmlns,attr"`
		Items     []statusItem `xml:"instanceStatusSet>item"`
		NextToken string       `xml:"nextToken,omitempty"`
	}
	resp := response{XMLNS: "http://ec2.amazonaws.com/doc/2016-11-15/"}

	allKeys, err := p.state.List(context.Background(), ec2Namespace, "instance:"+reqCtx.AccountID+"/"+reqCtx.Region+"/")
	if err != nil {
		return nil, fmt.Errorf("ec2 describeInstanceStatus: %w", err)
	}
	for _, k := range allKeys {
		data, getErr := p.state.Get(context.Background(), ec2Namespace, k)
		if getErr != nil || data == nil {
			continue
		}
		var inst EC2Instance
		if json.Unmarshal(data, &inst) != nil {
			continue
		}
		if !ids.match(inst.InstanceID) {
			continue
		}
		// An observation, exactly as in [EC2Plugin.describeInstances] and for the same reasons —
		// this operation's `instanceState` is the other place a caller polls a transition, and the
		// CLI's own `instance-status-ok` waiter reads it (#514).
		inst.State = p.observeInstanceState(inst)
		if !ec2InstanceMatchesFilters(inst, nil, filters) {
			continue
		}
		si := statusItem{InstanceID: inst.InstanceID, AvailabilityZone: inst.AvailabilityZone}
		si.InstanceState.Code = inst.State.Code
		si.InstanceState.Name = inst.State.Name
		resp.Items = append(resp.Items, si)
	}
	if err := ids.unresolved(); err != nil {
		return nil, err
	}
	// Cut after the whole answer is assembled and after the ID list is resolved, for the reason
	// [EC2Plugin.describeVPCs] gives: an unresolved ID is an error about the request, so it must not
	// depend on which page the walk is on.
	resp.Items, resp.NextToken = ec2Page(resp.Items, offset, maxResults)
	return ec2XMLResponse(http.StatusOK, resp)
}

// --- VPC operations ---

func (p *EC2Plugin) createVPC(reqCtx *RequestContext, req *AWSRequest) (*AWSResponse, error) {
	cidr := req.Params["CidrBlock"]
	if cidr == "" {
		return nil, &AWSError{Code: "InvalidParameterValue", Message: "CidrBlock is required", HTTPStatus: http.StatusBadRequest}
	}
	// TagSpecification.N and InstanceTenancy are recorded (#1519). Terraform tags a VPC at
	// creation and reads instanceTenancy back, so dropping either shows as a change on the plan
	// after an apply, and a changed tenancy forces the VPC's replacement.
	tags := ec2TagSpecificationTags(req.Params, "", "vpc")
	if awsErr := ec2CheckTagRules(tags); awsErr != nil {
		return nil, awsErr
	}
	if awsErr := ec2CheckTagLimit(nil, tags); awsErr != nil {
		return nil, awsErr
	}
	tenancy := req.Params["InstanceTenancy"]
	switch tenancy {
	case "", ec2DefaultTenancy, "dedicated":
	case "host":
		// API_CreateVpc lists host among the Tenancy enum's values and then says of
		// InstanceTenancy: "The host value cannot be used with this parameter." The code is
		// the page's InvalidParameterValue; the message is substrate's own.
		return nil, &AWSError{Code: "InvalidParameterValue",
			Message: "The host value cannot be used with the InstanceTenancy parameter", HTTPStatus: http.StatusBadRequest}
	default:
		// The valid values are API_CreateVpc's; the message is substrate's own.
		return nil, &AWSError{Code: "InvalidParameterValue",
			Message: "Value (" + tenancy + ") for parameter InstanceTenancy is invalid", HTTPStatus: http.StatusBadRequest}
	}
	// Held through the VPC's creation, so the default DHCP option set it is associated with
	// cannot be deleted between the read and the write, and its default network ACL is written
	// under the lock every ACL write holds (#1614).
	p.sgMu.Lock()
	defer p.sgMu.Unlock()
	dhcpOptionsID, err := p.newVPCDHCPOptionsID(context.Background(), reqCtx)
	if err != nil {
		return nil, err
	}
	vpcID := generateVPCID(reqCtx.IDs)
	vpc := EC2VPC{
		VPCID:            vpcID,
		CIDRBlock:        cidr,
		IsDefault:        false,
		State:            "available",
		EnableDNSSupport: true,
		InstanceTenancy:  tenancy,
		DhcpOptionsID:    dhcpOptionsID,
		Tags:             tags,
		AccountID:        reqCtx.AccountID,
		Region:           reqCtx.Region,
	}
	data, err := json.Marshal(vpc)
	if err != nil {
		return nil, fmt.Errorf("ec2 createVpc marshal: %w", err)
	}
	key := "vpc:" + reqCtx.AccountID + "/" + reqCtx.Region + "/" + vpcID
	if err := p.state.Put(context.Background(), ec2Namespace, key, data); err != nil {
		return nil, fmt.Errorf("ec2 createVpc state.Put: %w", err)
	}
	if err := p.appendToList(reqCtx.AccountID+"/"+reqCtx.Region, "vpc_ids", vpcID); err != nil {
		return nil, err
	}
	// Create default route table for VPC.
	if _, err := p.createRouteTableForVPC(reqCtx, vpcID, cidr, true, "", nil); err != nil {
		p.logger.Warn("ec2: failed to create default route table", "err", err)
	}
	// "Your default VPCs and any VPCs that you create come with a default security group" (VPC User
	// Guide), so every VPC gets one (#1492). It is minted after the route table, so the route
	// table's and association's IDs a recorded CreateVpc minted are unchanged on replay.
	if err := p.createDefaultSecurityGroup(context.Background(), reqCtx, vpcID); err != nil {
		return nil, err
	}
	// The default network ACL is drawn after the security group, for the same reason (#1614).
	if err := p.createDefaultNetworkACL(context.Background(), reqCtx, vpcID, nil); err != nil {
		return nil, err
	}

	type response struct {
		XMLName xml.Name   `xml:"CreateVpcResponse"`
		XMLNS   string     `xml:"xmlns,attr"`
		Vpc     ec2VPCItem `xml:"vpc"`
	}
	return ec2XMLResponse(http.StatusOK, response{
		XMLNS: "http://ec2.amazonaws.com/doc/2016-11-15/",
		Vpc:   ec2VPCXML(vpc),
	})
}

// ec2VPCItem renders a VPC as AWS's Vpc element.
//
// Shared by CreateVpc and DescribeVpcs for the reason [ec2SubnetItem]'s doc comment gives:
// AWS documents one Vpc type for both, and two hand-rolled copies drift. These two had
// already drifted from AWS itself in the same way — both spelled the state element
// `vpcState`, where AWS's own DescribeVpcs and CreateVpc samples render `<state>available</state>`.
// Nothing pinned it, so an SDK caller read `State: ""` from both. Fixed here (#695); it is a
// wire change, and the release notes say so.
//
// ownerId is new in #695 because the owner-id filter selects on it, and tagSet because the
// tag:<key> and tag-key filters do — a filter over a member the response never showed would
// be unreadable even when it worked.
//
// Four members AWS's samples carry are deliberately absent: ipv6CidrBlockAssociationSet,
// cidrBlockAssociationSet, isDefault's blockPublicAccessStates sibling and encryptionControl.
// Nothing in [EC2VPC] backs them, which is exactly why [ec2VPCFilterSpec] leaves the
// CIDR-association filters inert. dhcpOptionsId is rendered by [ec2VPCDHCPOptionsID] (#1614).
//
// tagSet is omitted entirely when the VPC has no tags, which is what AWS's DescribeVpcs
// sample shows for an untagged VPC. DescribeInternetGateways' page shows the opposite — a
// present-but-empty <tagSet/> — and [ec2InternetGatewayItem] follows it; each response follows
// its own page, the rule #708 recorded. See [ec2SubnetItem] for why omission needs the
// pointer-to-wrapper shape rather than `omitempty` on a nested path.
type ec2VPCItem struct {
	// VpcID is the VPC's ID.
	VpcID string `xml:"vpcId"`

	// State is pending or available. Substrate mints VPCs available.
	State string `xml:"state"`

	// CIDRBlock is the VPC's primary IPv4 CIDR block.
	CIDRBlock string `xml:"cidrBlock"`

	// OwnerID is the account that owns the VPC.
	OwnerID string `xml:"ownerId"`

	// DhcpOptionsID is the VPC's DHCP option set, or "default" for none.
	DhcpOptionsID string `xml:"dhcpOptionsId"`

	// InstanceTenancy is the tenancy of instances launched into the VPC.
	InstanceTenancy string `xml:"instanceTenancy"`

	// IsDefault reports whether this is the account's default VPC for the region.
	IsDefault bool `xml:"isDefault"`

	// Tags are the VPC's tags, absent when it has none.
	Tags *ec2TagSetXML `xml:"tagSet,omitempty"`
}

// ec2DefaultTenancy is the InstanceTenancy a VPC has when none is requested.
const ec2DefaultTenancy = "default"

// ec2VPCXML renders one stored VPC as its response element.
func ec2VPCXML(vpc EC2VPC) ec2VPCItem {
	tenancy := vpc.InstanceTenancy
	if tenancy == "" {
		// A VPC created without InstanceTenancy, and every default VPC, has the default
		// tenancy, so an empty record renders "default" rather than nothing.
		tenancy = ec2DefaultTenancy
	}
	return ec2VPCItem{
		VpcID:           vpc.VPCID,
		State:           vpc.State,
		CIDRBlock:       vpc.CIDRBlock,
		OwnerID:         vpc.AccountID,
		DhcpOptionsID:   ec2VPCDHCPOptionsID(vpc),
		InstanceTenancy: tenancy,
		IsDefault:       vpc.IsDefault,
		Tags:            ec2TagSet(vpc.Tags),
	}
}

// describeVPCs reports the VPCs the account holds in the region, narrowed by VpcId.N and by the
// filters [ec2VPCFilterSpec] evaluates, one page at a time.
//
// It paginates (#917): API_DescribeVpcs publishes MaxResults with "Valid Range: Minimum value
// of 5. Maximum value of 1000." and NextToken, so a caller paging this listing sees the pages it
// sees in production. The three rules are
// [ec2MaxResults], [ec2NextTokenOffset] and [ec2Page], and the fourth — that an ID list may not
// accompany MaxResults — is [ec2RefuseIDsWithMaxResults].
//
// The pagination parameters are read before the ID list's syntax and before the filter spec, so a
// refusal cannot depend on how many VPCs the account holds, which is the ordering #887 established.
func (p *EC2Plugin) describeVPCs(reqCtx *RequestContext, req *AWSRequest) (*AWSResponse, error) {
	vpcIDs := extractIndexedParams(req.Params, "VpcId")
	if awsErr := ec2RefuseIDsWithMaxResults(req.Params, "VpcId", vpcIDs); awsErr != nil {
		return nil, awsErr
	}
	maxResults, awsErr := ec2MaxResults(req.Params, ec2MinPublishedMaxResults, ec2MaxPublishedMaxResults1000)
	if awsErr != nil {
		return nil, awsErr
	}
	offset, awsErr := ec2NextTokenOffset(req.Params)
	if awsErr != nil {
		return nil, awsErr
	}
	ids := newEC2IDFilter(vpcIDs, ec2VPCIDKind)
	if err := ids.validate(); err != nil {
		return nil, err
	}
	if err := ec2VPCFilterSpec().check(req.Params); err != nil {
		return nil, err
	}
	filters := extractEC2Filters(req.Params)
	allKeys, err := p.state.List(context.Background(), ec2Namespace, "vpc:"+reqCtx.AccountID+"/"+reqCtx.Region+"/")
	if err != nil {
		return nil, fmt.Errorf("ec2 describeVpcs: %w", err)
	}
	type response struct {
		XMLName   xml.Name     `xml:"DescribeVpcsResponse"`
		XMLNS     string       `xml:"xmlns,attr"`
		Vpcs      []ec2VPCItem `xml:"vpcSet>item"`
		NextToken string       `xml:"nextToken,omitempty"`
	}
	resp := response{XMLNS: "http://ec2.amazonaws.com/doc/2016-11-15/"}
	for _, k := range allKeys {
		data, getErr := p.state.Get(context.Background(), ec2Namespace, k)
		if getErr != nil || data == nil {
			continue
		}
		var vpc EC2VPC
		if json.Unmarshal(data, &vpc) != nil {
			continue
		}
		if !ids.match(vpc.VPCID) {
			continue
		}
		if !ec2VPCMatchesFilters(vpc, filters) {
			continue
		}
		resp.Vpcs = append(resp.Vpcs, ec2VPCXML(vpc))
	}
	if err := ids.unresolved(); err != nil {
		return nil, err
	}
	// The page is cut after the whole answer is assembled, and after the ID list is resolved: an
	// unresolved ID is an error about the request, so it must not depend on which page the walk is
	// on. It cannot interact with paging anyway, since naming an ID list forbids MaxResults.
	resp.Vpcs, resp.NextToken = ec2Page(resp.Vpcs, offset, maxResults)
	return ec2XMLResponse(http.StatusOK, resp)
}

func (p *EC2Plugin) deleteVPC(reqCtx *RequestContext, req *AWSRequest) (*AWSResponse, error) {
	vpcID := req.Params["VpcId"]
	if vpcID == "" {
		return nil, &AWSError{Code: "InvalidParameterValue", Message: "VpcId is required", HTTPStatus: http.StatusBadRequest}
	}
	key := "vpc:" + reqCtx.AccountID + "/" + reqCtx.Region + "/" + vpcID
	existing, err := p.state.Get(context.Background(), ec2Namespace, key)
	if err != nil {
		return nil, fmt.Errorf("ec2 deleteVpc get: %w", err)
	}
	if lookupErr := ec2RequireResource(ec2VPCIDKind, vpcID, existing != nil); lookupErr != nil {
		return nil, lookupErr
	}
	var vpc EC2VPC
	if err := json.Unmarshal(existing, &vpc); err != nil {
		return nil, fmt.Errorf("ec2 deleteVpc unmarshal: %w", err)
	}
	// A VPC still holding a dependent is refused before anything is written, and one that holds
	// none takes its default security group and main route table with it (#1492); see
	// [EC2Plugin.vpcDependents]. The check and the deletes hold sgMu, the lock every security-group
	// write holds, so a group cannot be created in the VPC between the check and the delete, and the
	// default group cannot be written back by a concurrent authorize. It also takes igwMu, first,
	// so a concurrent AttachInternetGateway cannot attach to the VPC after the check found no
	// gateway (#1554). The order is igwMu then sgMu everywhere both are held, and nothing holding
	// sgMu takes igwMu, so the order cannot invert.
	p.igwMu.Lock()
	defer p.igwMu.Unlock()
	p.sgMu.Lock()
	defer p.sgMu.Unlock()
	held, owned, err := p.vpcDependents(reqCtx, vpcID)
	if err != nil {
		return nil, err
	}
	if held {
		return nil, ec2DependencyViolationError()
	}
	// The VPC's peering connections are deleted first and taken back if the VPC's own records then
	// fail to go, so a DeleteVpc refused by a store failure leaves the VPC and its connections as
	// they were, and a deleted VPC leaves no connection live; see
	// [EC2Plugin.deleteVPCPeeringConnections].
	undoPeerings, err := p.deleteVPCPeeringConnections(context.Background(), reqCtx, vpcID)
	if err != nil {
		return nil, err
	}
	for _, k := range owned {
		if err := p.state.Delete(context.Background(), ec2Namespace, k); err != nil {
			return nil, undoPeerings(fmt.Errorf("ec2 deleteVpc %s: %w", k, err))
		}
	}
	if err := p.state.Delete(context.Background(), ec2Namespace, key); err != nil {
		return nil, undoPeerings(fmt.Errorf("ec2 deleteVpc: %w", err))
	}
	// A deleted default VPC stays deleted: the tombstone stops the next request re-seeding it,
	// as a real account does not get one back until CreateDefaultVpc (#1464).
	if err := p.markDefaultVPCDeleted(reqCtx, vpc); err != nil {
		return nil, err
	}
	type response struct {
		XMLName xml.Name `xml:"DeleteVpcResponse"`
		XMLNS   string   `xml:"xmlns,attr"`
		Return  bool     `xml:"return"`
	}
	return ec2XMLResponse(http.StatusOK, response{XMLNS: "http://ec2.amazonaws.com/doc/2016-11-15/", Return: true})
}

// createSubnet creates a subnet in a VPC, optionally tagging it on creation.
//
// TagSpecification.N arrived with #685 for the same reason it did for CreateVolume in #670:
// CDK and Terraform tag at create time, so without it the tags a caller can then filter on
// could never be set. The tag rules are checked before the record is written, so a rejected
// request creates no subnet.
func (p *EC2Plugin) createSubnet(reqCtx *RequestContext, req *AWSRequest) (*AWSResponse, error) {
	vpcID := req.Params["VpcId"]
	cidr := req.Params["CidrBlock"]
	az, awsErr := ec2SubnetZone(reqCtx.Region, req.Params)
	if awsErr != nil {
		return nil, awsErr
	}
	tags := ec2TagSpecificationTags(req.Params, "", "subnet")
	if awsErr := ec2CheckTagRules(tags); awsErr != nil {
		return nil, awsErr
	}
	if awsErr := ec2CheckTagLimit(nil, tags); awsErr != nil {
		return nil, awsErr
	}
	subnetID := generateSubnetID(reqCtx.IDs)
	subnet := EC2Subnet{
		SubnetID:         subnetID,
		VPCID:            vpcID,
		CIDRBlock:        cidr,
		AvailabilityZone: az,
		State:            "available",
		Tags:             tags,
		AccountID:        reqCtx.AccountID,
		Region:           reqCtx.Region,
	}
	data, err := json.Marshal(subnet)
	if err != nil {
		return nil, fmt.Errorf("ec2 createSubnet marshal: %w", err)
	}
	key := "subnet:" + reqCtx.AccountID + "/" + reqCtx.Region + "/" + subnetID
	if err := p.state.Put(context.Background(), ec2Namespace, key, data); err != nil {
		return nil, fmt.Errorf("ec2 createSubnet state.Put: %w", err)
	}
	if err := p.appendToList(reqCtx.AccountID+"/"+reqCtx.Region, "subnet_ids", subnetID); err != nil {
		return nil, err
	}
	// Drawn after the subnet's own ID (#1614).
	if err := p.associateSubnetWithDefaultNetworkACL(context.Background(), reqCtx, subnetID, vpcID); err != nil {
		return nil, err
	}
	type response struct {
		XMLName xml.Name      `xml:"CreateSubnetResponse"`
		XMLNS   string        `xml:"xmlns,attr"`
		Subnet  ec2SubnetItem `xml:"subnet"`
	}
	return ec2XMLResponse(http.StatusOK, response{
		XMLNS:  "http://ec2.amazonaws.com/doc/2016-11-15/",
		Subnet: ec2SubnetXML(subnet),
	})
}

// describeSubnets lists the account's subnets, honoring an optional list of SubnetId.N
// parameters and the eleven Filter.N names [ec2SubnetMatchesFilter] evaluates.
//
// Filter.N is evaluated (#685). The spec check runs before the scan so a
// refusal cannot depend on whether any subnet matched, and ids.match runs before the filters
// so a subnet a filter excluded still counts as resolved for [ec2IDFilter.unresolved].
//
// It paginates (#917), on the range API_DescribeSubnets publishes — "Valid Range: Minimum
// value of 5. Maximum value of 1000." — through the same three helpers every other converted
// describe uses; see [EC2Plugin.describeVPCs] for the ordering and the fourth rule.
func (p *EC2Plugin) describeSubnets(reqCtx *RequestContext, req *AWSRequest) (*AWSResponse, error) {
	subnetIDs := extractIndexedParams(req.Params, "SubnetId")
	if awsErr := ec2RefuseIDsWithMaxResults(req.Params, "SubnetId", subnetIDs); awsErr != nil {
		return nil, awsErr
	}
	maxResults, awsErr := ec2MaxResults(req.Params, ec2MinPublishedMaxResults, ec2MaxPublishedMaxResults1000)
	if awsErr != nil {
		return nil, awsErr
	}
	offset, awsErr := ec2NextTokenOffset(req.Params)
	if awsErr != nil {
		return nil, awsErr
	}
	ids := newEC2IDFilter(subnetIDs, ec2SubnetIDKind)
	if err := ids.validate(); err != nil {
		return nil, err
	}
	if err := ec2SubnetFilterSpec().check(req.Params); err != nil {
		return nil, err
	}
	filters := extractEC2Filters(req.Params)
	allKeys, err := p.state.List(context.Background(), ec2Namespace, "subnet:"+reqCtx.AccountID+"/"+reqCtx.Region+"/")
	if err != nil {
		return nil, fmt.Errorf("ec2 describeSubnets: %w", err)
	}
	type response struct {
		XMLName   xml.Name        `xml:"DescribeSubnetsResponse"`
		XMLNS     string          `xml:"xmlns,attr"`
		Subnets   []ec2SubnetItem `xml:"subnetSet>item"`
		NextToken string          `xml:"nextToken,omitempty"`
	}
	resp := response{XMLNS: "http://ec2.amazonaws.com/doc/2016-11-15/"}
	for _, k := range allKeys {
		data, getErr := p.state.Get(context.Background(), ec2Namespace, k)
		if getErr != nil || data == nil {
			continue
		}
		var subnet EC2Subnet
		if json.Unmarshal(data, &subnet) != nil {
			continue
		}
		if !ids.match(subnet.SubnetID) {
			continue
		}
		if !ec2SubnetMatchesFilters(subnet, filters) {
			continue
		}
		item, itemErr := p.ec2SubnetItemFor(context.Background(), subnet)
		if itemErr != nil {
			return nil, itemErr
		}
		resp.Subnets = append(resp.Subnets, item)
	}
	if err := ids.unresolved(); err != nil {
		return nil, err
	}
	resp.Subnets, resp.NextToken = ec2Page(resp.Subnets, offset, maxResults)
	return ec2XMLResponse(http.StatusOK, resp)
}

func (p *EC2Plugin) deleteSubnet(reqCtx *RequestContext, req *AWSRequest) (*AWSResponse, error) {
	subnetID := req.Params["SubnetId"]
	if subnetID == "" {
		return nil, ec2MissingParameter("SubnetId")
	}
	// Held across the dependency check and the delete, as a launch holds it from its subnet check
	// through its writes, so a launch cannot land in a subnet this delete has just removed (#1551).
	p.sgMu.Lock()
	defer p.sgMu.Unlock()
	key := "subnet:" + reqCtx.AccountID + "/" + reqCtx.Region + "/" + subnetID
	existing, err := p.state.Get(context.Background(), ec2Namespace, key)
	if err != nil {
		return nil, fmt.Errorf("ec2 deleteSubnet get: %w", err)
	}
	if lookupErr := ec2RequireResource(ec2SubnetIDKind, subnetID, existing != nil); lookupErr != nil {
		return nil, lookupErr
	}
	// A subnet still holding an instance or a NAT gateway is refused before anything is
	// written (#1551), so no instance keeps the ID of a deleted subnet; see
	// [EC2Plugin.subnetInUse].
	inUse, err := p.subnetInUse(reqCtx, subnetID)
	if err != nil {
		return nil, err
	}
	if inUse {
		return nil, ec2SubnetDependencyViolationError(subnetID)
	}
	if err := p.state.Delete(context.Background(), ec2Namespace, key); err != nil {
		return nil, fmt.Errorf("ec2 deleteSubnet: %w", err)
	}
	if err := p.deleteSubnetNetworkACLAssociation(context.Background(), reqCtx, subnetID); err != nil {
		return nil, err
	}
	if err := p.deleteSubnetRouteTableAssociations(context.Background(), reqCtx, subnetID); err != nil {
		return nil, err
	}
	if err := p.deleteAddressBook(reqCtx, subnetID); err != nil {
		return nil, err
	}
	type response struct {
		XMLName xml.Name `xml:"DeleteSubnetResponse"`
		XMLNS   string   `xml:"xmlns,attr"`
		Return  bool     `xml:"return"`
	}
	return ec2XMLResponse(http.StatusOK, response{XMLNS: "http://ec2.amazonaws.com/doc/2016-11-15/", Return: true})
}

// createSecurityGroup creates a security group, tagging it from TagSpecification.N.
//
// TagSpecification.N scoped to security-group is recorded, so a group created with tags reads
// them back and a tag: filter selects it (#1440). The tag rules are checked before the record
// is written, so a rejected request creates no group. A
// specification naming another resource type is skipped rather than refused, which is what
// [ec2LaunchTagsForResource] does for every create that accepts the list and publishes no
// type rule — CreateSecurityGroup's page says only "The tags to assign to the security
// group."
//
// VpcId is "Required for a nondefault VPC", so an absent one places the group in the
// account's default VPC (#1464). With no default VPC the request is refused with
// VPCIdNotSpecified, the code the client-error table gives for "You have no default VPC in
// which to carry out the request". A VpcId naming no VPC is InvalidVpcID.NotFound; through
// v0.127.0 it was stored as given, a group in a VPC that does not exist.
//
// The name "default" is reserved for the group every VPC is created with, and is refused
// with InvalidParameterValue / "Cannot use reserved security group name: default" — EC2's
// observed answer (the operation's Errors section is empty), matched case-insensitively
// because "Names are case-insensitive". The refusal is also what keeps
// [ec2LookupDefaultSecurityGroup], which resolves the default VPC's group by that name,
// unambiguous.
//
// A name another group in the same VPC already holds is InvalidGroup.Duplicate (#1491), per
// "Names are case-insensitive and must be unique within the VPC"; see
// [EC2Plugin.refuseDuplicateGroupName].
func (p *EC2Plugin) createSecurityGroup(reqCtx *RequestContext, req *AWSRequest) (*AWSResponse, error) {
	groupName := req.Params["GroupName"]
	description := req.Params["GroupDescription"]
	vpcID := req.Params["VpcId"]
	if strings.EqualFold(groupName, "default") {
		return nil, &AWSError{
			Code:       "InvalidParameterValue",
			Message:    "Cannot use reserved security group name: " + groupName,
			HTTPStatus: http.StatusBadRequest,
		}
	}
	tags := ec2LaunchTagsForResource(req.Params, "security-group")
	if awsErr := ec2CheckTagRules(tags); awsErr != nil {
		return nil, awsErr
	}
	if awsErr := ec2CheckTagLimit(nil, tags); awsErr != nil {
		return nil, awsErr
	}
	// The VPC is resolved under the lock DeleteVpc holds across its dependency check, so a group
	// cannot be written into a VPC a concurrent delete has just found empty and removed.
	p.sgMu.Lock()
	defer p.sgMu.Unlock()
	if vpcID == "" {
		vpc, _, err := ec2LookupDefaultVPC(context.Background(), p.state, reqCtx, "")
		if err != nil {
			return nil, err
		}
		if vpc == nil {
			return nil, ec2NoDefaultVPCError()
		}
		vpcID = vpc.VPCID
	} else {
		vpcData, err := p.state.Get(context.Background(), ec2Namespace, "vpc:"+reqCtx.AccountID+"/"+reqCtx.Region+"/"+vpcID)
		if err != nil {
			return nil, fmt.Errorf("ec2 createSecurityGroup get vpc: %w", err)
		}
		if reqErr := ec2RequireResource(ec2VPCIDKind, vpcID, vpcData != nil); reqErr != nil {
			return nil, reqErr
		}
	}
	if err := p.refuseDuplicateGroupName(reqCtx, vpcID, groupName); err != nil {
		return nil, err
	}
	sgID := generateSGID(reqCtx.IDs)
	sg := EC2SecurityGroup{
		GroupID:     sgID,
		GroupName:   groupName,
		Description: description,
		VPCID:       vpcID,
		AccountID:   reqCtx.AccountID,
		Region:      reqCtx.Region,
		EgressRules: []EC2IPPermission{{IPProtocol: "-1", IPRanges: []string{"0.0.0.0/0"}}},
		Tags:        tags,
	}
	data, err := json.Marshal(sg)
	if err != nil {
		return nil, fmt.Errorf("ec2 createSecurityGroup marshal: %w", err)
	}
	key := "sg:" + reqCtx.AccountID + "/" + reqCtx.Region + "/" + sgID
	if err := p.state.Put(context.Background(), ec2Namespace, key, data); err != nil {
		return nil, fmt.Errorf("ec2 createSecurityGroup state.Put: %w", err)
	}
	if err := p.appendToList(reqCtx.AccountID+"/"+reqCtx.Region, "sg_ids", sgID); err != nil {
		return nil, err
	}
	type response struct {
		XMLName xml.Name      `xml:"CreateSecurityGroupResponse"`
		XMLNS   string        `xml:"xmlns,attr"`
		Return  bool          `xml:"return"`
		GroupID string        `xml:"groupId"`
		Tags    *ec2TagSetXML `xml:"tagSet,omitempty"`
	}
	return ec2XMLResponse(http.StatusOK, response{
		XMLNS: "http://ec2.amazonaws.com/doc/2016-11-15/", GroupID: sgID, Return: true,
		Tags: ec2TagSet(sg.Tags),
	})
}

// describeSecurityGroups reports the security groups the account holds in the region.
//
// Selects on GroupId.N, GroupName.N and Filter.N (#749), and the two identity lists union
// rather than intersect, per [ec2IDFilter.matchOrNamed].
//
// A name is matched **in the default VPC only**, as AWS scopes the parameter: "[Default VPC] The
// names of the security groups" (#1491). In an account with no default VPC a name selects
// nothing. Names are unique per VPC (#1491), so a name selects at most one group.
//
// One thing about the name half is substrate's reading rather than AWS's text, recorded in
// docs/reference/ec2.md: a name matching nothing answers an **empty set** rather than
// InvalidGroup.NotFound. This operation's Errors section is empty, and EC2's client-error table
// describes that code as a missing security group *ID* — which is what [ec2SecurityGroupIDKind]'s
// own message says — so refusing here would mean inventing wording for a refusal AWS does not
// publish on this operation. It follows
// [EC2Plugin.describeKeyPairs], which declines the same invention for the same reason. The ID
// half keeps its full contract: a malformed ID is refused before the walk and an unresolved one
// after it.
//
// It paginates (#917). This page publishes the range twice — as "Valid Range: Minimum value
// of 5. Maximum value of 1000." and in prose, where it is also the one page of the nine that says
// what an absent MaxResults means: "If this parameter is not specified, then all items are
// returned." That sentence is why [ec2MaxResults] reads an absent parameter as the whole listing
// everywhere rather than as a default page size.
//
// A third substrate reading joins the two above: **GroupName.N does not conflict with
// MaxResults**, where GroupId.N does. Query-Requests.html states the rule against "a list of IDs",
// and a group name is not an ID — it is not what InvalidGroup.NotFound is about either, per the
// paragraph above — so refusing the name form would be extending a published rule to a parameter
// it does not name. AWS publishes nothing about the combination.
func (p *EC2Plugin) describeSecurityGroups(reqCtx *RequestContext, req *AWSRequest) (*AWSResponse, error) {
	groupIDs := extractIndexedParams(req.Params, "GroupId")
	if awsErr := ec2RefuseIDsWithMaxResults(req.Params, "GroupId", groupIDs); awsErr != nil {
		return nil, awsErr
	}
	maxResults, awsErr := ec2MaxResults(req.Params, ec2MinPublishedMaxResults, ec2MaxPublishedMaxResults1000)
	if awsErr != nil {
		return nil, awsErr
	}
	offset, awsErr := ec2NextTokenOffset(req.Params)
	if awsErr != nil {
		return nil, awsErr
	}
	ids := newEC2IDFilter(groupIDs, ec2SecurityGroupIDKind)
	if err := ids.validate(); err != nil {
		return nil, err
	}
	names := extractIndexedParams(req.Params, "GroupName")
	if err := ec2SecurityGroupFilterSpec().check(req.Params); err != nil {
		return nil, err
	}
	lowerNames := make([]string, 0, len(names))
	for _, n := range names {
		lowerNames = append(lowerNames, strings.ToLower(n))
	}
	defaultVPCID := ""
	if len(names) > 0 {
		vpc, _, lookupErr := ec2LookupDefaultVPC(context.Background(), p.state, reqCtx, "")
		if lookupErr != nil {
			return nil, lookupErr
		}
		if vpc != nil {
			defaultVPCID = vpc.VPCID
		}
	}
	filters := extractEC2Filters(req.Params)
	allKeys, err := p.state.List(context.Background(), ec2Namespace, "sg:"+reqCtx.AccountID+"/"+reqCtx.Region+"/")
	if err != nil {
		return nil, fmt.Errorf("ec2 describeSecurityGroups: %w", err)
	}
	// ownerId and tagSet are published members of SecurityGroup, rendered (#1440): tagSet
	// because a tag the group carries is otherwise unreadable, and ownerId because the
	// owner-id filter selects on it. tagSet is omitted when the
	// group has no tags, the shape [ec2VPCItem] follows for the same reason.
	type sgItem struct {
		OwnerID        string                `xml:"ownerId"`
		GroupID        string                `xml:"groupId"`
		GroupName      string                `xml:"groupName"`
		Description    string                `xml:"groupDescription"`
		VpcID          string                `xml:"vpcId"`
		IPPermissions  []ec2IPPermissionItem `xml:"ipPermissions>item"`       //nolint:revive
		IPPermissionsE []ec2IPPermissionItem `xml:"ipPermissionsEgress>item"` //nolint:revive
		Tags           *ec2TagSetXML         `xml:"tagSet,omitempty"`
	}
	type response struct {
		XMLName   xml.Name `xml:"DescribeSecurityGroupsResponse"`
		XMLNS     string   `xml:"xmlns,attr"`
		Groups    []sgItem `xml:"securityGroupInfo>item"`
		NextToken string   `xml:"nextToken,omitempty"`
	}
	resp := response{XMLNS: "http://ec2.amazonaws.com/doc/2016-11-15/"}
	for _, k := range allKeys {
		data, getErr := p.state.Get(context.Background(), ec2Namespace, k)
		if getErr != nil || data == nil {
			continue
		}
		var sg EC2SecurityGroup
		if json.Unmarshal(data, &sg) != nil {
			continue
		}
		// The ID half and the name half union, as [ec2IDFilter.matchOrNamed] describes. The name
		// half is scoped to the default VPC (#1491), so a group outside it offers no name to match
		// and is selected by its ID alone; and it compares lower-cased names, because "Security
		// group names are not case-sensitive" (VPC User Guide). The group-name *filter* stays
		// exact, since "Filter values are case-sensitive" (DescribeSecurityGroups, CLI reference).
		scopedName := ec2NoGroupName
		if defaultVPCID != "" && sg.VPCID == defaultVPCID {
			scopedName = strings.ToLower(sg.GroupName)
		}
		if !ids.matchOrNamed(sg.GroupID, lowerNames, scopedName) {
			continue
		}
		// A filter naming no values matches nothing, as it does everywhere else (#696). Every
		// documented name is evaluated (#1440) — see [ec2SecurityGroupMatchesFilter].
		if !ec2SecurityGroupMatchesFilters(sg, filters) {
			continue
		}
		item := sgItem{
			OwnerID: sg.AccountID, GroupID: sg.GroupID, GroupName: sg.GroupName,
			Description: sg.Description, VpcID: sg.VPCID, Tags: ec2TagSet(sg.Tags),
		}
		for _, rule := range sg.IngressRules {
			item.IPPermissions = append(item.IPPermissions, ec2DescribedPermissionXML(sg, rule, false))
		}
		for _, rule := range sg.EgressRules {
			item.IPPermissionsE = append(item.IPPermissionsE, ec2DescribedPermissionXML(sg, rule, true))
		}
		resp.Groups = append(resp.Groups, item)
	}
	if err := ids.unresolved(); err != nil {
		return nil, err
	}
	resp.Groups, resp.NextToken = ec2Page(resp.Groups, offset, maxResults)
	return ec2XMLResponse(http.StatusOK, resp)
}

// deleteSecurityGroup deletes a group named by GroupId or, for a group in the default VPC, by
// GroupName.
//
// API_DeleteSecurityGroup publishes GroupName as "[Default VPC] The name of the security group.
// You can specify either the security group name or the security group ID. For security groups
// in a nondefault VPC, you must specify the security group ID." It is resolved among the default
// VPC's groups (#1491) — see [EC2Plugin.defaultVPCGroupByName] — and a name that resolves to
// nothing there is InvalidGroup.NotFound. GroupId wins when both are sent.
//
// A VPC's default group is refused with CannotDelete, and a group an instance carries or another
// group's rule references with DependencyViolation (#1551); see [ec2IsDefaultSecurityGroup] and
// [EC2Plugin.securityGroupInUse].
func (p *EC2Plugin) deleteSecurityGroup(reqCtx *RequestContext, req *AWSRequest) (*AWSResponse, error) {
	// Held across the name resolution, the lookup and the delete, as every security-group write
	// holds it, so a concurrent authorize cannot write back a group this delete removed.
	p.sgMu.Lock()
	defer p.sgMu.Unlock()
	sgID := req.Params["GroupId"]
	if sgID == "" && req.Params["GroupName"] != "" {
		resolved, err := p.defaultVPCGroupByName(reqCtx, req.Params["GroupName"])
		if err != nil {
			return nil, err
		}
		sgID = resolved
	}
	if sgID == "" {
		return nil, ec2MissingParameter("GroupId")
	}
	key := "sg:" + reqCtx.AccountID + "/" + reqCtx.Region + "/" + sgID
	existing, err := p.state.Get(context.Background(), ec2Namespace, key)
	if err != nil {
		return nil, fmt.Errorf("ec2 deleteSecurityGroup get: %w", err)
	}
	if lookupErr := ec2RequireResource(ec2SecurityGroupIDKind, sgID, existing != nil); lookupErr != nil {
		return nil, lookupErr
	}
	var sg EC2SecurityGroup
	if err := json.Unmarshal(existing, &sg); err != nil {
		return nil, fmt.Errorf("ec2 deleteSecurityGroup unmarshal: %w", err)
	}
	// A default group is refused with CannotDelete and a group still in use with
	// DependencyViolation, before anything is written (#1551), so no instance or rule is left
	// naming a group that does not exist.
	if ec2IsDefaultSecurityGroup(sg) {
		return nil, ec2CannotDeleteDefaultGroupError()
	}
	inUse, err := p.securityGroupInUse(reqCtx, sg)
	if err != nil {
		return nil, err
	}
	if inUse {
		return nil, ec2GroupDependencyViolationError(sgID)
	}
	if err := p.state.Delete(context.Background(), ec2Namespace, key); err != nil {
		return nil, fmt.Errorf("ec2 deleteSecurityGroup: %w", err)
	}
	type response struct {
		XMLName xml.Name `xml:"DeleteSecurityGroupResponse"`
		XMLNS   string   `xml:"xmlns,attr"`
		Return  bool     `xml:"return"`
	}
	return ec2XMLResponse(http.StatusOK, response{XMLNS: "http://ec2.amazonaws.com/doc/2016-11-15/", Return: true})
}

func (p *EC2Plugin) authorizeSecurityGroupIngress(reqCtx *RequestContext, req *AWSRequest) (*AWSResponse, error) {
	return p.modifySGRules(reqCtx, req, "ingress", true)
}

func (p *EC2Plugin) revokeSecurityGroupIngress(reqCtx *RequestContext, req *AWSRequest) (*AWSResponse, error) {
	return p.modifySGRules(reqCtx, req, "ingress", false)
}

func (p *EC2Plugin) authorizeSecurityGroupEgress(reqCtx *RequestContext, req *AWSRequest) (*AWSResponse, error) {
	return p.modifySGRules(reqCtx, req, "egress", true)
}

func (p *EC2Plugin) revokeSecurityGroupEgress(reqCtx *RequestContext, req *AWSRequest) (*AWSResponse, error) {
	return p.modifySGRules(reqCtx, req, "egress", false)
}

// ec2VPCIsDefault reports whether vpcID names the account's default VPC in the region.
func (p *EC2Plugin) ec2VPCIsDefault(reqCtx *RequestContext, vpcID string) (bool, error) {
	if vpcID == "" {
		return false, nil
	}
	data, err := p.state.Get(context.Background(), ec2Namespace, "vpc:"+reqCtx.AccountID+"/"+reqCtx.Region+"/"+vpcID)
	if err != nil {
		return false, fmt.Errorf("ec2 vpcIsDefault get: %w", err)
	}
	if data == nil {
		return false, nil
	}
	var vpc EC2VPC
	if err := json.Unmarshal(data, &vpc); err != nil {
		return false, fmt.Errorf("ec2 vpcIsDefault unmarshal: %w", err)
	}
	return vpc.IsDefault, nil
}

// createInternetGateway creates an unattached internet gateway carrying the TagSpecification.N
// tags scoped to internet-gateway, the TagSpecification API_CreateInternetGateway publishes
// (#1736).
func (p *EC2Plugin) createInternetGateway(reqCtx *RequestContext, req *AWSRequest) (*AWSResponse, error) {
	tags := ec2TagSpecificationTags(req.Params, "", "internet-gateway")
	if awsErr := ec2CheckTagRules(tags); awsErr != nil {
		return nil, awsErr
	}
	if awsErr := ec2CheckTagLimit(nil, tags); awsErr != nil {
		return nil, awsErr
	}
	igwID := generateIGWID(reqCtx.IDs)
	igw := EC2InternetGateway{
		InternetGatewayID: igwID,
		Tags:              tags,
		AccountID:         reqCtx.AccountID,
		Region:            reqCtx.Region,
	}
	data, err := json.Marshal(igw)
	if err != nil {
		return nil, fmt.Errorf("ec2 createInternetGateway marshal: %w", err)
	}
	key := "igw:" + reqCtx.AccountID + "/" + reqCtx.Region + "/" + igwID
	if err := p.state.Put(context.Background(), ec2Namespace, key, data); err != nil {
		return nil, fmt.Errorf("ec2 createInternetGateway: %w", err)
	}
	if err := p.appendToList(reqCtx.AccountID+"/"+reqCtx.Region, "igw_ids", igwID); err != nil {
		return nil, err
	}
	type response struct {
		XMLName xml.Name               `xml:"CreateInternetGatewayResponse"`
		XMLNS   string                 `xml:"xmlns,attr"`
		IGW     ec2InternetGatewayItem `xml:"internetGateway"`
	}
	return ec2XMLResponse(http.StatusOK, response{XMLNS: "http://ec2.amazonaws.com/doc/2016-11-15/", IGW: ec2InternetGatewayXML(igw)})
}

// ec2InternetGatewayAttachmentItem renders one attachment in an internet gateway's
// attachmentSet.
type ec2InternetGatewayAttachmentItem struct {
	// State is the attachment state; AWS documents attaching, attached, detaching,
	// detached, and substrate mints an attachment available — see [attachInternetGateway].
	State string `xml:"state"`

	// VpcID is the attached VPC.
	VpcID string `xml:"vpcId"`
}

// ec2InternetGatewayItem renders an internet gateway as AWS's InternetGateway element.
//
// Shared by CreateInternetGateway and DescribeInternetGateways, which AWS documents with one
// type, so both report which VPC a gateway is attached to, who owns it, and what it is tagged
// with — the three things DescribeInternetGateways' filters select on (#695).
//
// Both attachmentSet and tagSet are **present but empty** on an unattached, untagged gateway,
// because that is what this page's own sample response shows (`<attachmentSet/>`,
// `<tagSet/>`). That is the opposite of [ec2VPCItem]'s and [ec2SubnetItem]'s convention, whose
// pages omit an empty tagSet. Each response follows its own page rather than a house style, the
// rule #708 recorded; the non-pointer nested-path form here renders the empty parent, which is
// exactly the shape [ec2SubnetItem] needs a pointer to avoid.
type ec2InternetGatewayItem struct {
	// Attachments are the VPCs the gateway is attached to, at most one in substrate.
	Attachments []ec2InternetGatewayAttachmentItem `xml:"attachmentSet>item"`

	// InternetGatewayID is the gateway's ID.
	InternetGatewayID string `xml:"internetGatewayId"`

	// OwnerID is the account that owns the gateway.
	OwnerID string `xml:"ownerId"`

	// Tags are the gateway's tags, present and empty when it has none.
	Tags []ec2TagItem `xml:"tagSet>item"`
}

// ec2InternetGatewayXML renders one stored internet gateway as its response element.
func ec2InternetGatewayXML(igw EC2InternetGateway) ec2InternetGatewayItem {
	item := ec2InternetGatewayItem{
		InternetGatewayID: igw.InternetGatewayID,
		OwnerID:           igw.AccountID,
		Tags:              ec2TagItems(igw.Tags),
	}
	for _, a := range igw.Attachments {
		item.Attachments = append(item.Attachments, ec2InternetGatewayAttachmentItem{State: a.State, VpcID: a.VPCID})
	}
	return item
}

// describeInternetGateways reports the internet gateways the account holds in the region, narrowed
// by InternetGatewayId.N and by the filters [ec2InternetGatewayFilterSpec] evaluates, one page at a
// time.
//
// It paginates (#1024): API_DescribeInternetGateways publishes MaxResults with "Valid Range:
// Minimum value of 5. Maximum value of 1000." and NextToken. The
// rules are the shared ones — [ec2MaxResults], [ec2NextTokenOffset], [ec2Page] and
// [ec2RefuseIDsWithMaxResults] — and the pagination parameters are read first, so a refusal cannot
// depend on how many gateways the account holds (#887's ordering).
func (p *EC2Plugin) describeInternetGateways(reqCtx *RequestContext, req *AWSRequest) (*AWSResponse, error) {
	igwIDs := extractIndexedParams(req.Params, "InternetGatewayId")
	if awsErr := ec2RefuseIDsWithMaxResults(req.Params, "InternetGatewayId", igwIDs); awsErr != nil {
		return nil, awsErr
	}
	maxResults, awsErr := ec2MaxResults(req.Params, ec2MinPublishedMaxResults, ec2MaxPublishedMaxResults1000)
	if awsErr != nil {
		return nil, awsErr
	}
	offset, awsErr := ec2NextTokenOffset(req.Params)
	if awsErr != nil {
		return nil, awsErr
	}
	ids := newEC2IDFilter(igwIDs, ec2InternetGatewayIDKind)
	if err := ids.validate(); err != nil {
		return nil, err
	}
	if err := ec2InternetGatewayFilterSpec().check(req.Params); err != nil {
		return nil, err
	}
	filters := extractEC2Filters(req.Params)
	allKeys, err := p.state.List(context.Background(), ec2Namespace, "igw:"+reqCtx.AccountID+"/"+reqCtx.Region+"/")
	if err != nil {
		return nil, fmt.Errorf("ec2 describeInternetGateways: %w", err)
	}
	type response struct {
		XMLName   xml.Name                 `xml:"DescribeInternetGatewaysResponse"`
		XMLNS     string                   `xml:"xmlns,attr"`
		IGWs      []ec2InternetGatewayItem `xml:"internetGatewaySet>item"`
		NextToken string                   `xml:"nextToken,omitempty"`
	}
	resp := response{XMLNS: "http://ec2.amazonaws.com/doc/2016-11-15/"}
	for _, k := range allKeys {
		data, getErr := p.state.Get(context.Background(), ec2Namespace, k)
		if getErr != nil || data == nil {
			continue
		}
		var igw EC2InternetGateway
		if json.Unmarshal(data, &igw) != nil {
			continue
		}
		if !ids.match(igw.InternetGatewayID) {
			continue
		}
		if !ec2InternetGatewayMatchesFilters(igw, filters) {
			continue
		}
		resp.IGWs = append(resp.IGWs, ec2InternetGatewayXML(igw))
	}
	if err := ids.unresolved(); err != nil {
		return nil, err
	}
	// Cut after the whole answer is assembled and after the ID list is resolved, for the reason
	// [EC2Plugin.describeVPCs] records: an unresolved ID is an error about the request and must not
	// depend on which page the walk is on.
	resp.IGWs, resp.NextToken = ec2Page(resp.IGWs, offset, maxResults)
	return ec2XMLResponse(http.StatusOK, resp)
}

// attachInternetGateway attaches a gateway to a VPC.
//
// Both InternetGatewayId and VpcId are "Required: Yes" on API_AttachInternetGateway. Each is
// MissingParameter when absent and resolved through its kind, so an unknown VPC is
// InvalidVpcID.NotFound (#1194).
//
// A gateway already attached, to this VPC or another, is refused with
// Resource.AlreadyAssociated, whose client-error-table gloss names exactly this case: "You
// also cannot attach an internet gateway to more than one VPC at a time." The operation's own
// Errors section is the Common Error Types boilerplate, so the code is that table's (#1194).
//
// A VPC that already has a gateway attached refuses a second one with InvalidParameterValue
// (#1554), so a VPC never reports two. The default VPC is seeded
// with one, so attaching a new gateway to it is refused until that one is detached. The check and
// the write hold igwMu, so two concurrent attaches cannot both find the VPC empty.
func (p *EC2Plugin) attachInternetGateway(reqCtx *RequestContext, req *AWSRequest) (*AWSResponse, error) {
	p.igwMu.Lock()
	defer p.igwMu.Unlock()
	igwID := req.Params["InternetGatewayId"]
	vpcID := req.Params["VpcId"]
	key := "igw:" + reqCtx.AccountID + "/" + reqCtx.Region + "/" + igwID
	data, err := p.state.Get(context.Background(), ec2Namespace, key)
	if err != nil {
		return nil, fmt.Errorf("ec2 attachInternetGateway get: %w", err)
	}
	if reqErr := ec2RequireNamedResource(ec2InternetGatewayIDKind, "InternetGatewayId", igwID, data != nil); reqErr != nil {
		return nil, reqErr
	}
	if vpcID == "" {
		return nil, ec2MissingParameter("VpcId")
	}
	vpcData, err := p.state.Get(context.Background(), ec2Namespace, "vpc:"+reqCtx.AccountID+"/"+reqCtx.Region+"/"+vpcID)
	if err != nil {
		return nil, fmt.Errorf("ec2 attachInternetGateway get vpc: %w", err)
	}
	if reqErr := ec2RequireResource(ec2VPCIDKind, vpcID, vpcData != nil); reqErr != nil {
		return nil, reqErr
	}
	var igw EC2InternetGateway
	if unmarshalErr := json.Unmarshal(data, &igw); unmarshalErr != nil {
		return nil, fmt.Errorf("ec2 attachInternetGateway unmarshal: %w", unmarshalErr)
	}
	if len(igw.Attachments) > 0 {
		// The client-error table's gloss for Resource.AlreadyAssociated; its third sentence is
		// the internet-gateway case.
		return nil, &AWSError{
			Code: "Resource.AlreadyAssociated",
			Message: "The specified resource is already in use. You also cannot attach an internet " +
				"gateway to more than one VPC at a time.",
			HTTPStatus: http.StatusBadRequest,
		}
	}
	if attached, findErr := p.vpcInternetGateway(reqCtx, vpcID); findErr != nil {
		return nil, findErr
	} else if attached != "" {
		// A VPC holds one internet gateway — "You can attach only one internet gateway to a VPC
		// at a time" (Amazon VPC quotas, "Internet gateways per Region") (#1554). No operation
		// page publishes a code for it, so the code and message are EC2's observed answer,
		// verbatim: InvalidParameterValue / "Network vpc-… already has an internet gateway
		// attached" (terraform-aws-modules/terraform-aws-vpc#282,
		// cloudfoundry-incubator/kubo-deployment#167).
		return nil, &AWSError{
			Code:       "InvalidParameterValue",
			Message:    "Network " + vpcID + " already has an internet gateway attached",
			HTTPStatus: http.StatusBadRequest,
		}
	}
	igw.Attachments = append(igw.Attachments, EC2IGWAttachment{VPCID: vpcID, State: "available"})
	newData, err := json.Marshal(igw)
	if err != nil {
		return nil, fmt.Errorf("ec2 attachInternetGateway marshal: %w", err)
	}
	if err := p.state.Put(context.Background(), ec2Namespace, key, newData); err != nil {
		return nil, fmt.Errorf("ec2 attachInternetGateway state.Put: %w", err)
	}
	type response struct {
		XMLName xml.Name `xml:"AttachInternetGatewayResponse"`
		XMLNS   string   `xml:"xmlns,attr"`
		Return  bool     `xml:"return"`
	}
	return ec2XMLResponse(http.StatusOK, response{XMLNS: "http://ec2.amazonaws.com/doc/2016-11-15/", Return: true})
}

// vpcInternetGateway returns the ID of the internet gateway attached to vpcID, or "" when none
// is. A record that cannot be read is an error, as it is for [ec2ScanRecords]' other callers:
// the answer decides whether an attach is refused.
func (p *EC2Plugin) vpcInternetGateway(reqCtx *RequestContext, vpcID string) (string, error) {
	attached := ""
	err := ec2ScanRecords(context.Background(), p.state, "igw:"+reqCtx.AccountID+"/"+reqCtx.Region+"/",
		func(_ string, igw EC2InternetGateway) {
			for _, a := range igw.Attachments {
				if a.VPCID == vpcID && attached == "" {
					attached = igw.InternetGatewayID
				}
			}
		})
	if err != nil {
		return "", fmt.Errorf("ec2 attachInternetGateway scan: %w", err)
	}
	return attached, nil
}

// ec2GatewayNotAttachedError is Gateway.NotAttached, whose client-error-table gloss names the
// detach case: "If you are trying to detach an internet gateway, ensure that you specify the
// correct VPC." The message is the gloss's first two sentences.
func ec2GatewayNotAttachedError() *AWSError {
	return &AWSError{
		Code: "Gateway.NotAttached",
		Message: "An internet gateway is not attached to a VPC. If you are trying to detach an " +
			"internet gateway, ensure that you specify the correct VPC.",
		HTTPStatus: http.StatusBadRequest,
	}
}

// detachInternetGateway detaches a gateway from the VPC the request names.
//
// VpcId is "Required: Yes" on API_DetachInternetGateway (#1194). An omitted VpcId is
// MissingParameter, and a
// VPC the gateway is not attached to (including a gateway attached to nothing) is
// Gateway.NotAttached; see [ec2GatewayNotAttachedError]. The VPC is not resolved first: a VPC
// that does not exist is also one the gateway is not attached to, and the client-error table
// files the mismatched-VPC case under this code.
//
// A gateway a route table holds an edge association with is DependencyViolation (#1736): the
// association names a gateway "attached to your VPC" (API_AssociateRouteTable), and detaching it
// would leave the table associated with a gateway no VPC holds. No source publishes a code for
// this, so it is the one the client-error table glosses "The specified object has dependent
// resources", as for a delete; see [ec2DependencyViolationError].
//
// The page's precondition, "The VPC must not contain any running instances with Elastic IP
// addresses or public IPv4 addresses", is **not enforced**. The page states it in prose with
// no code (its Errors section is the Common Error Types boilerplate), so enforcing it would
// mean choosing a refusal AWS does not name for it. docs/reference/ec2.md records the gap.
func (p *EC2Plugin) detachInternetGateway(reqCtx *RequestContext, req *AWSRequest) (*AWSResponse, error) {
	// Held so a detach's read-modify-write of the attachment list cannot interleave with an
	// attach's (#1554).
	p.igwMu.Lock()
	defer p.igwMu.Unlock()
	// And sgMu, after it, for the edge-association check below (#1736).
	p.sgMu.Lock()
	defer p.sgMu.Unlock()
	igwID := req.Params["InternetGatewayId"]
	vpcID := req.Params["VpcId"]
	key := "igw:" + reqCtx.AccountID + "/" + reqCtx.Region + "/" + igwID
	data, err := p.state.Get(context.Background(), ec2Namespace, key)
	if err != nil {
		return nil, fmt.Errorf("ec2 detachInternetGateway get: %w", err)
	}
	if reqErr := ec2RequireNamedResource(ec2InternetGatewayIDKind, "InternetGatewayId", igwID, data != nil); reqErr != nil {
		return nil, reqErr
	}
	if vpcID == "" {
		return nil, ec2MissingParameter("VpcId")
	}
	var igw EC2InternetGateway
	if unmarshalErr := json.Unmarshal(data, &igw); unmarshalErr != nil {
		return nil, fmt.Errorf("ec2 detachInternetGateway unmarshal: %w", unmarshalErr)
	}
	newAttachments := make([]EC2IGWAttachment, 0, len(igw.Attachments))
	for _, a := range igw.Attachments {
		if a.VPCID != vpcID {
			newAttachments = append(newAttachments, a)
		}
	}
	if len(newAttachments) == len(igw.Attachments) {
		return nil, ec2GatewayNotAttachedError()
	}
	if associated, assocErr := p.gatewayHasRouteTableAssociation(context.Background(), reqCtx, igwID); assocErr != nil {
		return nil, assocErr
	} else if associated {
		return nil, ec2DependencyViolationError()
	}
	igw.Attachments = newAttachments
	newData, err := json.Marshal(igw)
	if err != nil {
		return nil, fmt.Errorf("ec2 detachInternetGateway marshal: %w", err)
	}
	if err := p.state.Put(context.Background(), ec2Namespace, key, newData); err != nil {
		return nil, fmt.Errorf("ec2 detachInternetGateway state.Put: %w", err)
	}
	type response struct {
		XMLName xml.Name `xml:"DetachInternetGatewayResponse"`
		XMLNS   string   `xml:"xmlns,attr"`
		Return  bool     `xml:"return"`
	}
	return ec2XMLResponse(http.StatusOK, response{XMLNS: "http://ec2.amazonaws.com/doc/2016-11-15/", Return: true})
}

// deleteInternetGateway deletes a gateway.
//
// API_DeleteInternetGateway: "You must detach the internet gateway from the VPC before you can
// delete it." A gateway still attached is refused with DependencyViolation (#1492); see
// [ec2DependencyViolationError]. So is one a route table holds an edge association with (#1736),
// which a gateway can carry only while it is attached; the check covers a record an older build
// wrote.
func (p *EC2Plugin) deleteInternetGateway(reqCtx *RequestContext, req *AWSRequest) (*AWSResponse, error) {
	// Held across the attachment check and the delete, so a concurrent attach cannot attach the
	// gateway after the check and leave a VPC attached to a gateway that no longer exists (#1554).
	p.igwMu.Lock()
	defer p.igwMu.Unlock()
	// And sgMu, after it, for the edge-association check below (#1736).
	p.sgMu.Lock()
	defer p.sgMu.Unlock()
	igwID := req.Params["InternetGatewayId"]
	if igwID == "" {
		return nil, ec2MissingParameter("InternetGatewayId")
	}
	key := "igw:" + reqCtx.AccountID + "/" + reqCtx.Region + "/" + igwID
	existing, err := p.state.Get(context.Background(), ec2Namespace, key)
	if err != nil {
		return nil, fmt.Errorf("ec2 deleteInternetGateway get: %w", err)
	}
	if lookupErr := ec2RequireResource(ec2InternetGatewayIDKind, igwID, existing != nil); lookupErr != nil {
		return nil, lookupErr
	}
	var igw EC2InternetGateway
	if err := json.Unmarshal(existing, &igw); err != nil {
		return nil, fmt.Errorf("ec2 deleteInternetGateway unmarshal: %w", err)
	}
	if len(igw.Attachments) > 0 {
		return nil, ec2DependencyViolationError()
	}
	if associated, assocErr := p.gatewayHasRouteTableAssociation(context.Background(), reqCtx, igwID); assocErr != nil {
		return nil, assocErr
	} else if associated {
		return nil, ec2DependencyViolationError()
	}
	if err := p.state.Delete(context.Background(), ec2Namespace, key); err != nil {
		return nil, fmt.Errorf("ec2 deleteInternetGateway: %w", err)
	}
	type response struct {
		XMLName xml.Name `xml:"DeleteInternetGatewayResponse"`
		XMLNS   string   `xml:"xmlns,attr"`
		Return  bool     `xml:"return"`
	}
	return ec2XMLResponse(http.StatusOK, response{XMLNS: "http://ec2.amazonaws.com/doc/2016-11-15/", Return: true})
}

// createRoute adds a route to a route table.
//
// The destination and the target are read through [ec2ParseRouteDestination] and
// [ec2ParseRouteTarget], which [EC2Plugin.replaceRoute] shares, and a target substrate stores is
// resolved through [EC2Plugin.resolveRouteTarget] (#1187). An IPv4 destination is canonicalised,
// and a destination the table already routes is RouteAlreadyExists, the client-error table's "A
// route for the specified CIDR block already exists in this route table". The checks run in that
// order, after the route table resolves, and a refused request writes nothing.
func (p *EC2Plugin) createRoute(reqCtx *RequestContext, req *AWSRequest) (*AWSResponse, error) {
	p.sgMu.Lock()
	defer p.sgMu.Unlock()
	rtbID := req.Params["RouteTableId"]
	key := "rtb:" + reqCtx.AccountID + "/" + reqCtx.Region + "/" + rtbID
	data, err := p.state.Get(context.Background(), ec2Namespace, key)
	if err != nil {
		return nil, fmt.Errorf("ec2 createRoute get: %w", err)
	}
	if reqErr := ec2RequireNamedResource(ec2RouteTableIDKind, "RouteTableId", rtbID, data != nil); reqErr != nil {
		return nil, reqErr
	}
	dest, err := ec2ParseRouteDestination(req.Params)
	if err != nil {
		return nil, err
	}
	route, err := ec2ParseRouteTarget(req.Params, false)
	if err != nil {
		return nil, err
	}
	var rtb EC2RouteTable
	if unmarshalErr := json.Unmarshal(data, &rtb); unmarshalErr != nil {
		return nil, fmt.Errorf("ec2 createRoute unmarshal: %w", unmarshalErr)
	}
	state, err := p.resolveRouteTarget(reqCtx, rtb, route)
	if err != nil {
		return nil, err
	}
	for _, existing := range rtb.Routes {
		if dest.matches(existing) {
			return nil, ec2RouteAlreadyExistsError()
		}
	}
	route.DestinationCIDR = dest.IPv4
	route.DestinationIPv6CIDR = dest.IPv6
	route.DestinationPrefixListID = dest.PrefixList
	route.State = state
	route.Origin = ec2RouteOriginCreateRoute
	rtb.Routes = append(rtb.Routes, route)
	newData, err := json.Marshal(rtb)
	if err != nil {
		return nil, fmt.Errorf("ec2 createRoute marshal: %w", err)
	}
	if err := p.state.Put(context.Background(), ec2Namespace, key, newData); err != nil {
		return nil, fmt.Errorf("ec2 createRoute state.Put: %w", err)
	}
	type response struct {
		XMLName xml.Name `xml:"CreateRouteResponse"`
		XMLNS   string   `xml:"xmlns,attr"`
		Return  bool     `xml:"return"`
	}
	return ec2XMLResponse(http.StatusOK, response{XMLNS: "http://ec2.amazonaws.com/doc/2016-11-15/", Return: true})
}

// replaceRoute rewrites the target of the route matching the request's destination.
//
// It reads its destination and target through the parsers [EC2Plugin.createRoute] uses, plus
// ReplaceRoute's own LocalTarget, and resolves a stored target the same way. The destination is
// canonicalised as CreateRoute canonicalises it — the stored route is in canonical form — and then
// matched exactly, "The value that you provide must match the CIDR of an existing route in the
// table"; a destination no route carries is InvalidRoute.NotFound. The target is resolved the
// way CreateRoute resolves it (#1187). A gateway endpoint's route is the endpoint's to change and
// is refused ([EC2Plugin.refuseEndpointRouteChange]).
func (p *EC2Plugin) replaceRoute(reqCtx *RequestContext, req *AWSRequest) (*AWSResponse, error) {
	p.sgMu.Lock()
	defer p.sgMu.Unlock()
	rtbID := req.Params["RouteTableId"]
	key := "rtb:" + reqCtx.AccountID + "/" + reqCtx.Region + "/" + rtbID
	data, err := p.state.Get(context.Background(), ec2Namespace, key)
	if err != nil {
		return nil, fmt.Errorf("ec2 replaceRoute get: %w", err)
	}
	if reqErr := ec2RequireNamedResource(ec2RouteTableIDKind, "RouteTableId", rtbID, data != nil); reqErr != nil {
		return nil, reqErr
	}
	dest, err := ec2ParseRouteDestination(req.Params)
	if err != nil {
		return nil, err
	}
	target, err := ec2ParseRouteTarget(req.Params, true)
	if err != nil {
		return nil, err
	}
	var rtb EC2RouteTable
	if unmarshalErr := json.Unmarshal(data, &rtb); unmarshalErr != nil {
		return nil, fmt.Errorf("ec2 replaceRoute unmarshal: %w", unmarshalErr)
	}
	state, err := p.resolveRouteTarget(reqCtx, rtb, target)
	if err != nil {
		return nil, err
	}
	found := false
	for i := range rtb.Routes {
		if dest.matches(rtb.Routes[i]) {
			if err := p.refuseEndpointRouteChange(reqCtx, rtbID, rtb.Routes[i]); err != nil {
				return nil, err
			}
			ec2SetRouteTarget(&rtb.Routes[i], target)
			rtb.Routes[i].State = state
			found = true
			break
		}
	}
	if !found {
		return nil, ec2RouteNotFoundError()
	}
	newData, err := json.Marshal(rtb)
	if err != nil {
		return nil, fmt.Errorf("ec2 replaceRoute marshal: %w", err)
	}
	if err := p.state.Put(context.Background(), ec2Namespace, key, newData); err != nil {
		return nil, fmt.Errorf("ec2 replaceRoute state.Put: %w", err)
	}
	type response struct {
		XMLName xml.Name `xml:"ReplaceRouteResponse"`
		XMLNS   string   `xml:"xmlns,attr"`
		Return  bool     `xml:"return"`
	}
	return ec2XMLResponse(http.StatusOK, response{XMLNS: "http://ec2.amazonaws.com/doc/2016-11-15/", Return: true})
}

// replaceRouteTableAssociation repoints an existing subnet, gateway or main association to a
// different route table, returning a new association ID (matching AWS, which
// allocates a fresh rtbassoc-* on replacement). The association stays in its VPC; see
// [EC2Plugin.checkRouteTableAssociationMove]. It holds igwMu and then sgMu, as
// [EC2Plugin.associateRouteTable] does: an edge association's gateway is checked and the
// association written with no DetachInternetGateway between them. igwMu is taken before the
// association is found, since the lock order puts it first.
func (p *EC2Plugin) replaceRouteTableAssociation(reqCtx *RequestContext, req *AWSRequest) (*AWSResponse, error) {
	p.igwMu.Lock()
	defer p.igwMu.Unlock()
	p.sgMu.Lock()
	defer p.sgMu.Unlock()
	assocID := req.Params["AssociationId"]
	newRtbID := req.Params["RouteTableId"]

	// Resolve the target route table first, and write only after both IDs have resolved,
	// so a request naming a bogus RouteTableId leaves the association it was asked to move
	// in place — the "a refusal must leave no state behind" rule RunInstances follows (#673).
	newKey := "rtb:" + reqCtx.AccountID + "/" + reqCtx.Region + "/" + newRtbID
	data, getErr := p.state.Get(context.Background(), ec2Namespace, newKey)
	if getErr != nil {
		return nil, fmt.Errorf("ec2 replaceRouteTableAssociation get: %w", getErr)
	}
	if reqErr := ec2RequireNamedResource(ec2RouteTableIDKind, "RouteTableId", newRtbID, data != nil); reqErr != nil {
		return nil, reqErr
	}

	allKeys, err := p.state.List(context.Background(), ec2Namespace, "rtb:"+reqCtx.AccountID+"/"+reqCtx.Region+"/")
	if err != nil {
		return nil, fmt.Errorf("ec2 replaceRouteTableAssociation list: %w", err)
	}

	// Locate the existing association, capturing its subnet/main flag and the key of the
	// route table holding it. Nothing is written until the association resolves too.
	var moved EC2RTAssociation
	var sourceKey, sourceVPC string
	var sourceAssocs []EC2RTAssociation
	found := false
	for _, k := range allKeys {
		srcData, srcErr := p.state.Get(context.Background(), ec2Namespace, k)
		if srcErr != nil {
			return nil, fmt.Errorf("ec2 replaceRouteTableAssociation get %s: %w", k, srcErr)
		}
		if srcData == nil {
			continue
		}
		var rtb EC2RouteTable
		if json.Unmarshal(srcData, &rtb) != nil {
			continue
		}
		remaining := make([]EC2RTAssociation, 0, len(rtb.Associations))
		for _, a := range rtb.Associations {
			if a.AssociationID == assocID {
				moved = a
				found = true
			} else {
				remaining = append(remaining, a)
			}
		}
		if found {
			sourceKey, sourceVPC, sourceAssocs = k, rtb.VPCID, remaining
			break
		}
	}
	if !found {
		return nil, ec2RouteTableAssociationIDKind.notFoundError(assocID)
	}
	var target EC2RouteTable
	if unmarshalErr := json.Unmarshal(data, &target); unmarshalErr != nil {
		return nil, fmt.Errorf("ec2 replaceRouteTableAssociation unmarshal: %w", unmarshalErr)
	}
	if err := p.checkRouteTableAssociationMove(context.Background(), reqCtx, moved, sourceVPC, target); err != nil {
		return nil, err
	}

	// Detach from the source. Re-read rather than reuse the loop's copy only if the source
	// and target are the same table, which the append below would otherwise clobber.
	if sourceKey != newKey {
		var source EC2RouteTable
		sourceData, srcErr := p.state.Get(context.Background(), ec2Namespace, sourceKey)
		if srcErr != nil {
			return nil, fmt.Errorf("ec2 replaceRouteTableAssociation reread source: %w", srcErr)
		}
		if unmarshalErr := json.Unmarshal(sourceData, &source); unmarshalErr != nil {
			return nil, fmt.Errorf("ec2 replaceRouteTableAssociation unmarshal source: %w", unmarshalErr)
		}
		source.Associations = sourceAssocs
		updated, marshalErr := json.Marshal(source)
		if marshalErr != nil {
			return nil, fmt.Errorf("ec2 replaceRouteTableAssociation marshal source: %w", marshalErr)
		}
		if putErr := p.state.Put(context.Background(), ec2Namespace, sourceKey, updated); putErr != nil {
			return nil, fmt.Errorf("ec2 replaceRouteTableAssociation put source: %w", putErr)
		}
	}

	// Attach a fresh association to the target route table. data was read before the
	// detach above, so when the caller replaced an association with one on the same route
	// table it still carries the old entry; sourceAssocs is that read minus the moved
	// association, which is what the append must build on.
	if sourceKey == newKey {
		target.Associations = sourceAssocs
	}
	newAssocID := generateAssociationID(reqCtx.IDs)
	target.Associations = append(target.Associations, EC2RTAssociation{
		AssociationID: newAssocID, SubnetID: moved.SubnetID, GatewayID: moved.GatewayID, Main: moved.Main,
		State: ec2RouteTableAssociated,
	})
	newData, marshalErr := json.Marshal(target)
	if marshalErr != nil {
		return nil, fmt.Errorf("ec2 replaceRouteTableAssociation marshal: %w", marshalErr)
	}
	if putErr := p.state.Put(context.Background(), ec2Namespace, newKey, newData); putErr != nil {
		return nil, fmt.Errorf("ec2 replaceRouteTableAssociation put: %w", putErr)
	}

	type response struct {
		XMLName          xml.Name                      `xml:"ReplaceRouteTableAssociationResponse"`
		XMLNS            string                        `xml:"xmlns,attr"`
		NewAssociationID string                        `xml:"newAssociationId"`
		AssociationState ec2RouteTableAssociationState `xml:"associationState"`
	}
	return ec2XMLResponse(http.StatusOK, response{
		XMLNS:            "http://ec2.amazonaws.com/doc/2016-11-15/",
		NewAssociationID: newAssocID,
		AssociationState: ec2RouteTableAssociationState{State: ec2RouteTableAssociated},
	})
}

// deleteRoute drops the route matching the request's destination, which is read through
// [ec2ParseRouteDestination] — so the IPv6 and prefix-list forms the page publishes are matched
// too, and a request naming no destination is MissingParameter rather than a delete of every
// route with an empty IPv4 destination (#1187).
//
// The IPv4 destination is canonicalised as CreateRoute stores it, so the 100.68.0.18/18 a route
// was created with deletes the 100.68.0.0/18 it was stored as. A destination no route carries is
// InvalidRoute.NotFound, whose client-error-table gloss reads "Ensure that you indicate the exact
// CIDR range for the route in the request". A gateway endpoint's route is the endpoint's to
// remove and is refused ([EC2Plugin.refuseEndpointRouteChange]).
func (p *EC2Plugin) deleteRoute(reqCtx *RequestContext, req *AWSRequest) (*AWSResponse, error) {
	p.sgMu.Lock()
	defer p.sgMu.Unlock()
	rtbID := req.Params["RouteTableId"]
	key := "rtb:" + reqCtx.AccountID + "/" + reqCtx.Region + "/" + rtbID
	data, err := p.state.Get(context.Background(), ec2Namespace, key)
	if err != nil {
		return nil, fmt.Errorf("ec2 deleteRoute get: %w", err)
	}
	if reqErr := ec2RequireNamedResource(ec2RouteTableIDKind, "RouteTableId", rtbID, data != nil); reqErr != nil {
		return nil, reqErr
	}
	dest, err := ec2ParseRouteDestination(req.Params)
	if err != nil {
		return nil, err
	}
	var rtb EC2RouteTable
	if unmarshalErr := json.Unmarshal(data, &rtb); unmarshalErr != nil {
		return nil, fmt.Errorf("ec2 deleteRoute unmarshal: %w", unmarshalErr)
	}
	newRoutes := make([]EC2Route, 0, len(rtb.Routes))
	for _, r := range rtb.Routes {
		if !dest.matches(r) {
			newRoutes = append(newRoutes, r)
			continue
		}
		if err := p.refuseEndpointRouteChange(reqCtx, rtbID, r); err != nil {
			return nil, err
		}
	}
	if len(newRoutes) == len(rtb.Routes) {
		return nil, ec2RouteNotFoundError()
	}
	rtb.Routes = newRoutes
	newData, err := json.Marshal(rtb)
	if err != nil {
		return nil, fmt.Errorf("ec2 deleteRoute marshal: %w", err)
	}
	if err := p.state.Put(context.Background(), ec2Namespace, key, newData); err != nil {
		return nil, fmt.Errorf("ec2 deleteRoute state.Put: %w", err)
	}
	type response struct {
		XMLName xml.Name `xml:"DeleteRouteResponse"`
		XMLNS   string   `xml:"xmlns,attr"`
		Return  bool     `xml:"return"`
	}
	return ec2XMLResponse(http.StatusOK, response{XMLNS: "http://ec2.amazonaws.com/doc/2016-11-15/", Return: true})
}

// --- Instance management operations ---

// rebootInstances handles RebootInstances — a no-op in the emulator.
func (p *EC2Plugin) rebootInstances(_ *RequestContext, _ *AWSRequest) (*AWSResponse, error) {
	type response struct {
		XMLName xml.Name `xml:"RebootInstancesResponse"`
		XMLNS   string   `xml:"xmlns,attr"`
		Return  bool     `xml:"return"`
	}
	return ec2XMLResponse(http.StatusOK, response{XMLNS: "http://ec2.amazonaws.com/doc/2016-11-15/", Return: true})
}

// createTags handles CreateTags — applies key-value tags to one or more EC2 resources.
//
// Keys using the reserved "aws:" prefix are rejected before anything is applied, so a
// mixed request leaves every named resource untouched (#452); a key or value over its
// length limit likewise (#490); and every resource named is checked against the
// per-resource tag limit before any of them is modified (#469); and an ID naming no
// taggable resource type at all (#708). All four checks run over the whole request for the
// same reason: CreateTags accepts up to 1000 resource IDs, and a rejection partway through
// the apply loop would leave a partially-tagged state real EC2 never produces.
func (p *EC2Plugin) createTags(reqCtx *RequestContext, req *AWSRequest) (*AWSResponse, error) {
	resourceIDs := extractIndexedParams(req.Params, "ResourceId")
	tags := extractEC2Tags(req.Params)
	if err := ec2CheckTagRules(tags); err != nil {
		return nil, err
	}
	if awsErr := ec2CheckTagResourceIDs(p.state, reqCtx, resourceIDs); awsErr != nil {
		return nil, awsErr
	}
	defer p.lockTagWrite(resourceIDs)()
	for _, id := range resourceIDs {
		existing, found, err := ec2ResourceTags(p.state, reqCtx, id)
		if err != nil {
			return nil, err
		}
		// An unknown or absent resource is ignored by the apply loop below, so there is
		// nothing to count against — checking it would reject a request real EC2 accepts
		// as a no-op.
		if !found {
			continue
		}
		if awsErr := ec2CheckTagLimit(existing, tags); awsErr != nil {
			return nil, awsErr
		}
	}
	// A default network ACL or DHCP option set that is synthesized when read is persisted, once
	// every limit check has passed, so the tags have a record to land on (#1614).
	if err := p.materializeTagTargets(reqCtx, resourceIDs, tags); err != nil {
		return nil, err
	}
	// So is an older instance's network interface, by storing that instance's interfaces (#1522).
	if err := p.materializeInterfaceTagTargets(reqCtx, resourceIDs); err != nil {
		return nil, err
	}
	for _, id := range resourceIDs {
		if err := ec2ApplyTagsToResource(p.state, reqCtx, id, tags, false); err != nil {
			return nil, err
		}
	}
	type response struct {
		XMLName xml.Name `xml:"CreateTagsResponse"`
		XMLNS   string   `xml:"xmlns,attr"`
		Return  bool     `xml:"return"`
	}
	return ec2XMLResponse(http.StatusOK, response{XMLNS: "http://ec2.amazonaws.com/doc/2016-11-15/", Return: true})
}

// deleteTags handles DeleteTags — removes tags from one or more EC2 resources.
//
// Reserved "aws:" keys are rejected here too (#452). The evidence for this is weaker
// than for CreateTags: substrate found no captured real-AWS DeleteTags rejection, so
// the code and message are inherited from the CreateTags capture rather than separately
// observed. The tagging documentation is unambiguous about the outcome — such a tag
// "can't be edited or deleted" by a caller — and a DeleteTags that returned success
// while leaving the tag in place would be its own infidelity, so rejecting is the
// closer of the two available behaviors.
//
// The length limits apply here as well, but asymmetrically: DeleteTags names keys and
// treats the value as optional, so an absent Tag.N.Value is the empty string and passes
// the value check unremarked. Only what the request actually supplied is checked
// (#490), which is what [ec2CheckTagLengths]' upper-bound-only shape gives for free.
func (p *EC2Plugin) deleteTags(reqCtx *RequestContext, req *AWSRequest) (*AWSResponse, error) {
	resourceIDs := extractIndexedParams(req.Params, "ResourceId")
	tags := extractEC2Tags(req.Params)
	if err := ec2CheckTagRules(tags); err != nil {
		return nil, err
	}
	if awsErr := ec2CheckTagResourceIDs(p.state, reqCtx, resourceIDs); awsErr != nil {
		return nil, awsErr
	}
	defer p.lockTagWrite(resourceIDs)()
	for _, id := range resourceIDs {
		if err := ec2ApplyTagsToResource(p.state, reqCtx, id, tags, true); err != nil {
			return nil, err
		}
	}
	type response struct {
		XMLName xml.Name `xml:"DeleteTagsResponse"`
		XMLNS   string   `xml:"xmlns,attr"`
		Return  bool     `xml:"return"`
	}
	return ec2XMLResponse(http.StatusOK, response{XMLNS: "http://ec2.amazonaws.com/doc/2016-11-15/", Return: true})
}

// modifyInstanceAttribute handles ModifyInstanceAttribute — supports InstanceType, UserData,
// DisableApiTermination, DisableApiStop, EbsOptimized, InstanceInitiatedShutdownBehavior and
// SourceDestCheck changes (#1738).
//
// Attribute is Required: No on this operation, unlike on DescribeInstanceAttribute:
// the .Value suffix on the parameter carries the selection, so a request setting
// UserData.Value needs no Attribute at all.
//
// It holds instMu across the read, the checks and the write, so a concurrent StopInstances or
// TerminateInstances cannot be overwritten with the state this read saw. SourceDestCheck is the
// primary interface's attribute ([ec2InstanceSourceDestCheck]), so it is written to the interface,
// under sgMu and addrMu as ModifyNetworkInterfaceAttribute writes it; both come after instMu.
func (p *EC2Plugin) modifyInstanceAttribute(reqCtx *RequestContext, req *AWSRequest) (*AWSResponse, error) {
	instID := req.Params["InstanceId"]
	if instID == "" {
		return nil, ec2MissingParameter("InstanceId")
	}
	shutdownBehavior, setShutdownBehavior := req.Params["InstanceInitiatedShutdownBehavior.Value"]
	if setShutdownBehavior {
		if awsErr := ec2CheckShutdownBehavior("InstanceInitiatedShutdownBehavior", shutdownBehavior); awsErr != nil {
			return nil, awsErr
		}
	}

	p.instMu.Lock()
	defer p.instMu.Unlock()
	stateKey := "instance:" + reqCtx.AccountID + "/" + reqCtx.Region + "/" + instID
	inst, awsErr, err := p.loadInstance(reqCtx, instID, "modifyInstanceAttribute")
	if err != nil || awsErr != nil {
		return nil, errOrAWS(err, awsErr)
	}

	// Some attributes can only be modified while the instance is stopped, and the
	// check runs before anything is written so a refused call leaves the value
	// untouched (#473). Real EC2 refuses to change the type of a running instance —
	// see [ec2ModifiableWhenStopped] for which attributes are gated and why
	// disableApiTermination is not among them.
	if attr := ec2AttributeModificationState(req.Params); attr != "" && !ec2InstanceStopped(inst) {
		return nil, ec2IncorrectInstanceState(attr, inst.State.Name)
	}

	// Apply supported attribute modifications.
	if v := req.Params["InstanceType.Value"]; v != "" {
		oldType := inst.InstanceType
		inst.InstanceType = v
		if err := ec2ResizeCPUCredits(p.state, reqCtx, inst, oldType); err != nil {
			return nil, err
		}
	}
	// UserData.Value is read with a presence check rather than a non-empty one, so
	// clearing an instance's user data is expressible: AWS's SecureBlobAttributeValue
	// carries whatever the caller sends, including nothing, and treating "" as
	// "unchanged" would make the clear silently a no-op.
	if v, ok := req.Params["UserData.Value"]; ok {
		inst.UserData = v
	}
	if v, ok := req.Params["DisableApiTermination.Value"]; ok {
		inst.DisableAPITermination = strings.EqualFold(v, "true")
	}
	if v, ok := req.Params["DisableApiStop.Value"]; ok {
		inst.DisableAPIStop = strings.EqualFold(v, "true")
	}
	if v, ok := req.Params["EbsOptimized.Value"]; ok {
		inst.EbsOptimized = strings.EqualFold(v, "true")
	}
	if setShutdownBehavior {
		inst.InstanceInitiatedShutdownBehavior = shutdownBehavior
	}
	if v := req.Params["SourceDestCheck.Value"]; v != "" {
		if err := p.setInstanceSourceDestCheck(reqCtx, *inst, strings.EqualFold(v, "true")); err != nil {
			return nil, err
		}
	}

	updated, err := json.Marshal(inst)
	if err != nil {
		return nil, fmt.Errorf("ec2 modifyInstanceAttribute marshal: %w", err)
	}
	if err := p.state.Put(context.Background(), ec2Namespace, stateKey, updated); err != nil {
		return nil, fmt.Errorf("ec2 modifyInstanceAttribute put: %w", err)
	}

	type response struct {
		XMLName xml.Name `xml:"ModifyInstanceAttributeResponse"`
		XMLNS   string   `xml:"xmlns,attr"`
		Return  bool     `xml:"return"`
	}
	return ec2XMLResponse(http.StatusOK, response{XMLNS: "http://ec2.amazonaws.com/doc/2016-11-15/", Return: true})
}

// ec2Taggable is what one taggable EC2 resource ID resolves to: where its record lives,
// and how AWS spells its ARN.
//
// Four fields rather than the state key alone, because for each of three separate reasons
// the ID a caller passes to CreateTags is not simply the tail of both strings:
//
//   - substrate's state keys abbreviate where the Service Authorization Reference's ARN
//     formats do not — sg/security-group, igw/internet-gateway, rtb/route-table,
//     eip/elastic-ip, nat/natgateway. Deriving one from the other by string-munging would
//     produce arn:aws:ec2:…:sg/sg-…, which matches no ARN a caller can write, so the
//     authorization decision (#674) needs the ARN type stated rather than inferred.
//   - A placement group's and a key pair's records are keyed by **name**, while CreateTags
//     names both by ID — and AWS's ARN formats for both are by name as well
//     (arn:${Partition}:ec2:${Region}:${Account}:placement-group/${PlacementGroupName},
//     …:key-pair/${KeyPairName}). One state scan therefore answers both questions, which
//     is why [ec2NameKeyedResource] runs inside the resolver rather than at either caller.
//   - An image's and a snapshot's ARN formats have a **deliberately empty account field**
//     (arn:${Partition}:ec2:${Region}::image/${ImageId}) where the other fourteen carry
//     ${Account} — see [ec2Taggable.arn].
//
// Keeping all of it in one place is what stops the tagging handler's list of taggable
// resources and the authorizer's from drifting apart.
type ec2Taggable struct {
	// stateKey is the key the resource's record lives under, or "" when the ID's prefix
	// names a taggable type but no record answers to the ID — see [ec2Taggable.resolved].
	stateKey string

	// arnType is the bare resource type in AWS's ARN format for this resource, not a
	// whole ARN: [ec2Taggable.arn] supplies the partition, region and account.
	arnType string

	// arnID is the identifier AWS's ARN format names the resource by, which is the
	// request's own ID for every type except a placement group and a key pair.
	arnID string

	// accountLess reports that AWS's ARN format for this type has an empty account field.
	accountLess bool

	// sgRuleID is set for a security group rule, whose tags live in its group's record at
	// stateKey rather than in a record of its own; see [ec2SGRuleTaggable].
	sgRuleID string

	// lookupErr is a failure to resolve the ID, which the tag readers and writers return rather
	// than treating the resource as absent.
	lookupErr error
}

// resolved reports whether a record was found for the ID.
//
// False for a well-formed pg- or key- ID naming no placement group or key pair, which is
// the one case a recognized prefix cannot be resolved: those two are looked up by scanning
// for the ID inside the record, so an absent resource yields no state key at all where
// every other type's key is computed from the ID and simply reads back nothing. Both
// callers treat it as they treat an absent resource of any other type — a no-op, not a
// refusal — and [ec2AuthzTagResources] skips it, having no name to build the ARN from.
func (t ec2Taggable) resolved() bool { return t.stateKey != "" }

// arn returns the resource's ARN, in AWS's documented format for its type.
//
// The account segment is empty for an image and a snapshot, which is not a substrate
// simplification: AWS publishes arn:${Partition}:ec2:${Region}::image/${ImageId} and the
// same shape for a snapshot, while every other type here carries ${Account}. Stamping the
// account on produces an ARN matching no statement a caller wrote against AWS's template,
// so a Deny naming an AMI would be inert and a least-privilege Allow could not grant the
// call — the same defect #674 fixed for the batch as a whole. #689's snapshot arm had it:
// this resolver's own doc comment claimed no type here was account-less while snapshot
// already was.
func (t ec2Taggable) arn(region, accountID string) string {
	if t.accountLess {
		accountID = ""
	}
	return "arn:aws:ec2:" + region + ":" + accountID + ":" + t.arnType + "/" + t.arnID
}

// ec2TaggableResource resolves a taggable EC2 resource ID, reporting whether the ID's
// prefix names a resource type substrate can tag at all.
//
// ok=false is the caller's cue to refuse with [ec2InvalidTagResourceID]; ok=true with an
// unresolved result is a no-op. See [ec2Taggable] for why the result carries four fields.
func ec2TaggableResource(state StateManager, reqCtx *RequestContext, id string) (ec2Taggable, bool) {
	acct, region := reqCtx.AccountID, reqCtx.Region
	scope := acct + "/" + region
	switch {
	case strings.HasPrefix(id, "i-"):
		return ec2Taggable{stateKey: "instance:" + scope + "/" + id, arnType: "instance", arnID: id}, true
	case strings.HasPrefix(id, "vpc-"):
		return ec2Taggable{stateKey: "vpc:" + scope + "/" + id, arnType: "vpc", arnID: id}, true
	case strings.HasPrefix(id, "subnet-"):
		return ec2Taggable{stateKey: "subnet:" + scope + "/" + id, arnType: "subnet", arnID: id}, true
	case strings.HasPrefix(id, "sg-"):
		return ec2Taggable{stateKey: "sg:" + scope + "/" + id, arnType: "security-group", arnID: id}, true
	case strings.HasPrefix(id, "sgr-"):
		return ec2SGRuleTaggable(state, acct, region, id), true
	case strings.HasPrefix(id, "igw-"):
		return ec2Taggable{stateKey: "igw:" + scope + "/" + id, arnType: "internet-gateway", arnID: id}, true
	case strings.HasPrefix(id, "rtb-"):
		return ec2Taggable{stateKey: "rtb:" + scope + "/" + id, arnType: "route-table", arnID: id}, true
	case strings.HasPrefix(id, "acl-"):
		return ec2Taggable{stateKey: ec2NetworkACLKey(acct, region, id), arnType: "network-acl", arnID: id}, true
	case strings.HasPrefix(id, "dopt-"):
		return ec2Taggable{stateKey: ec2DHCPOptionsKey(acct, region, id), arnType: "dhcp-options", arnID: id}, true
	case strings.HasPrefix(id, "fl-"):
		return ec2Taggable{stateKey: ec2FlowLogKey(acct, region, id), arnType: "vpc-flow-log", arnID: id}, true
	case strings.HasPrefix(id, "vpce-"):
		return ec2Taggable{stateKey: ec2VpcEndpointKey(acct, region, id), arnType: "vpc-endpoint", arnID: id}, true
	case strings.HasPrefix(id, "eipalloc-"):
		// elastic-ip, and the ARN carries the allocation ID — which is the ID CreateTags
		// takes for an address, so no translation is needed here either.
		return ec2Taggable{stateKey: "eip:" + scope + "/" + id, arnType: "elastic-ip", arnID: id}, true
	case strings.HasPrefix(id, "eni-"):
		// A network interface (#1522), under the ARN type the Service Authorization Reference
		// publishes, network-interface.
		return ec2Taggable{stateKey: ec2ENIKey(acct, region, id), arnType: "network-interface", arnID: id}, true
	case strings.HasPrefix(id, "nat-"):
		// natgateway, unhyphenated, alone among the fifteen.
		return ec2Taggable{stateKey: "nat:" + scope + "/" + id, arnType: "natgateway", arnID: id}, true
	case strings.HasPrefix(id, "vol-"):
		// Volumes were the one taggable resource with no arm here, so CreateTags on a
		// vol- ID fell through to the default and answered <return>true</return> having
		// written nothing (#670). Nothing else needed changing:
		// [ec2ApplyTagsToResource] is type-agnostic — it reads and writes the
		// record's "tags" JSON member — and [EC2Volume.Tags] already serializes there.
		return ec2Taggable{stateKey: ec2VolumeStateKey(acct, region, id), arnType: "volume", arnID: id}, true
	case strings.HasPrefix(id, "snap-"):
		// Snapshots had the same silent no-op vol- did, and #689 made it reachable: a
		// caller can now create a snapshot of their own, so tagging one after the fact is
		// something they will do. DescribeTags already reported a snapshot's tags before
		// this arm existed (#688) — its scan reads state directly — so until now
		// DescribeTags could see tags CreateTags had no way to write.
		return ec2Taggable{
			stateKey: ec2SnapshotStateKey(acct, region, id), arnType: "snapshot", arnID: id,
			accountLess: true,
		}, true
	case strings.HasPrefix(id, "ami-"):
		return ec2Taggable{
			stateKey: ec2ImageStateKey(acct, region, id), arnType: "image", arnID: id,
			accountLess: true,
		}, true
	case strings.HasPrefix(id, "lt-"):
		return ec2Taggable{
			stateKey: ec2LaunchTemplateStateKey(acct, region, id),
			arnType:  "launch-template", arnID: id,
		}, true
	case strings.HasPrefix(id, "fleet-"):
		// A fleet ID carries four internal hyphens of its own
		// ("fleet-12a34b56-7cd8-...") — see [generateFleetID] — so it is matched by
		// prefix and used whole. Nothing here may split an ID on "-".
		return ec2Taggable{stateKey: ec2FleetStateKey(acct, region, id), arnType: "fleet", arnID: id}, true
	case strings.HasPrefix(id, "cr-"):
		// A Capacity Reservation, whose ARN type is capacity-reservation and which carries
		// the account segment — AWS publishes
		// arn:${Partition}:ec2:${Region}:${Account}:capacity-reservation/${CapacityReservationId},
		// so it is not one of the two account-less types above.
		return ec2Taggable{
			stateKey: ec2CapacityReservationStateKey(acct, region, id),
			arnType:  "capacity-reservation", arnID: id,
		}, true
	case strings.HasPrefix(id, "sir-"):
		// A Spot Instance request (#1436): "To tag the Spot Instance request after it has been
		// created, see CreateTags." The ARN type is spot-instances-request, with the account.
		return ec2Taggable{
			stateKey: ec2SpotRequestStateKey(acct, region, id),
			arnType:  "spot-instances-request", arnID: id,
		}, true
	case strings.HasPrefix(id, "pg-"):
		// AWS does not settle whether CreateTags takes a placement group by ID or by
		// name: the ARN is by name and DescribePlacementGroups publishes no group-id
		// filter, but the client-error table publishes InvalidPlacementGroupId.Malformed
		// "in the form pg-xxxxxxxxxxxxxxxxx", which only an ID-taking operation can
		// raise. Substrate takes the pg- form and translates.
		name, found := ec2NameKeyedResource(state, ec2StatePrefix("placement_group", acct, region), "group_id", id)
		if !found {
			return ec2Taggable{arnType: "placement-group"}, true
		}
		return ec2Taggable{
			stateKey: ec2PlacementGroupStateKey(acct, region, name),
			arnType:  "placement-group", arnID: name,
		}, true
	case strings.HasPrefix(id, "key-"):
		name, found := ec2NameKeyedResource(state, ec2StatePrefix("keypair", acct, region), "keyPairId", id)
		if !found {
			return ec2Taggable{arnType: "key-pair"}, true
		}
		return ec2Taggable{
			stateKey: ec2KeyPairStateKey(acct, region, name),
			arnType:  "key-pair", arnID: name,
		}, true
	case strings.HasPrefix(id, "pcx-"):
		// A VPC peering connection's tags are per side: the caller's copy is the one tagged.
		return ec2Taggable{
			stateKey: ec2VpcPeeringKey(acct, region, id),
			arnType:  ec2VpcPeeringResourceType, arnID: id,
		}, true
	default:
		return ec2Taggable{}, false
	}
}

// ec2NameKeyedResource resolves a resource ID to the name its record is keyed by, for the
// two taggable types substrate stores by name.
//
// A linear scan of the namespace, which is what a name-keyed record leaves available: the
// ID lives inside the record, so there is no key to look it up by.
// [EC2Plugin.deleteKeyPair] already does exactly this scan for a KeyPairId, and the cost
// is bounded by the number of key pairs or placement groups in one account and region.
// The state's own key order decides which of two records claiming the same ID wins, which
// is deterministic because [StateManager.List] is; substrate mints both IDs uniquely, so
// the tie cannot arise from anything substrate wrote.
//
// A read or decode failure yields found=false rather than an error, matching
// [ec2AuthzRecordFor]: from here an unreadable record is indistinguishable from an absent
// one, and both mean the ID names no resource this call can tag.
func ec2NameKeyedResource(state StateManager, prefix, idMember, id string) (string, bool) {
	keys, err := state.List(context.Background(), ec2Namespace, prefix)
	if err != nil {
		return "", false
	}
	for _, key := range keys {
		raw, getErr := state.Get(context.Background(), ec2Namespace, key)
		if getErr != nil || raw == nil {
			continue
		}
		var record map[string]json.RawMessage
		if json.Unmarshal(raw, &record) != nil {
			continue
		}
		var got string
		if json.Unmarshal(record[idMember], &got) != nil || got != id {
			continue
		}
		return ec2StateKeyTail(key), true
	}
	return "", false
}

// ec2InvalidTagResourceID is the refusal for a ResourceId whose prefix names no resource
// type substrate can tag.
//
// AWS publishes InvalidID for exactly this, in the EC2 client-error table rather than on
// CreateTags itself — which publishes no operation-specific error at all: "The specified
// ID for the resource you are trying to tag is not valid. Ensure that you provide the full
// resource ID; for example, ami-2bb65342 for an AMI." Naming the offending ID in place of
// AWS's "The specified ID" is substrate's; the guidance that follows is AWS's own words,
// and is the one thing a caller who sent a truncated ID needs to read.
//
// Until #708 this path answered <return>true</return>: CreateTags reported success for an
// ID it had silently ignored, which is the one answer a caller cannot detect. That
// mattered most for the five types #708 adds — an ami-, lt-, fleet-, pg- or key- ID was
// well-formed and named a real resource, and was dropped.
func ec2InvalidTagResourceID(id string) *AWSError {
	return &AWSError{
		Code: "InvalidID",
		Message: "The ID '" + id + "' for the resource you are trying to tag is not valid. " +
			"Ensure that you provide the full resource ID; for example, ami-2bb65342 for an AMI.",
		HTTPStatus: http.StatusBadRequest,
	}
}

// ec2CheckTagResourceIDs refuses the whole request when any ResourceId names a resource
// type substrate cannot tag, before anything is written.
//
// Ordering, not redundancy: [ec2ApplyTagsToResource] answers the same refusal from
// the same constructor, but it answers it partway through the apply loop, which would
// leave the resources named ahead of the bad ID tagged. That is the partially-tagged state
// CreateTags' three other whole-request checks exist to prevent, and real EC2 never
// produces.
func ec2CheckTagResourceIDs(state StateManager, reqCtx *RequestContext, ids []string) *AWSError {
	for _, id := range ids {
		if _, ok := ec2TaggableResource(state, reqCtx, id); !ok {
			return ec2InvalidTagResourceID(id)
		}
	}
	return nil
}

// ec2ResourceTags returns the tags currently on the resource named by id, and whether the
// resource was found at all.
//
// A missing resource reports found=false rather than an error, matching
// [ec2ApplyTagsToResource]: CreateTags on an absent resource is a no-op in
// substrate rather than a rejection, so the tag-limit check has nothing to count.
//
// A free function taking the state rather than an [EC2Plugin] method, as
// [ec2LookupDefaultVPC] already is, because the CloudFormation deployer stamps its own
// tags on the EC2 resources it creates (#746) and holds no plugin — only a
// [StateManager]. Nothing about reading a record's tags needs the plugin.
func ec2ResourceTags(state StateManager, reqCtx *RequestContext, id string) ([]EC2Tag, bool, error) {
	target, ok := ec2TaggableResource(state, reqCtx, id)
	if ok && target.lookupErr != nil {
		return nil, false, target.lookupErr
	}
	if !ok || !target.resolved() {
		return nil, false, nil
	}
	if target.sgRuleID != "" {
		return ec2SGRuleTags(state, target.stateKey, target.sgRuleID)
	}
	data, err := state.Get(context.Background(), ec2Namespace, target.stateKey)
	if err != nil || data == nil {
		return nil, false, nil //nolint:nilerr // Absent resource — ignored, as by ec2ApplyTagsToResource.
	}
	var resource map[string]json.RawMessage
	if err := json.Unmarshal(data, &resource); err != nil {
		return nil, false, fmt.Errorf("ec2 resourceTags unmarshal %s: %w", id, err)
	}
	var existing []EC2Tag
	if raw, ok := resource["tags"]; ok {
		_ = json.Unmarshal(raw, &existing)
	}
	return existing, true, nil
}

// ec2ApplyTagsToResource loads the EC2 resource identified by id, merges or
// removes the provided tags, and saves the updated resource back to state.
// When remove is true, matching tag keys are deleted; otherwise tags are upserted.
//
// An ID whose prefix names no taggable type is refused with [ec2InvalidTagResourceID]
// rather than silently ignored, which is what it was until #708 — the comment there read
// "matches AWS behavior", and AWS's behavior is InvalidID. The two `CreateTags`/
// `DeleteTags` callers check every ID through [ec2CheckTagResourceIDs] first, so the
// refusal here is reached only by a caller that skipped that pass; it is kept so no future
// one can reintroduce the silent success.
//
// An ID that resolves to no record is still a no-op, deliberately: substrate does not
// verify a taggable resource's existence, so a tag applied to an absent resource is
// discarded rather than refused.
//
// A free function taking the state, for the reason given on [ec2ResourceTags]: the
// CloudFormation deployer writes the `aws:cloudformation:*` stamp through here (#746) and
// holds no [EC2Plugin]. It reads and writes the record's "tags" JSON member rather than a
// typed field, so it is type-agnostic and every taggable type is covered by whatever
// [ec2TaggableResource] resolves.
func ec2ApplyTagsToResource(
	state StateManager, reqCtx *RequestContext, id string, tags []EC2Tag, remove bool,
) error {
	target, ok := ec2TaggableResource(state, reqCtx, id)
	if !ok {
		return ec2InvalidTagResourceID(id)
	}
	if target.lookupErr != nil {
		return target.lookupErr
	}
	if !target.resolved() {
		return nil
	}
	if target.sgRuleID != "" {
		return ec2ApplySGRuleTags(state, target.stateKey, target.sgRuleID, tags, remove)
	}
	stateKey := target.stateKey

	data, err := state.Get(context.Background(), ec2Namespace, stateKey)
	if err != nil || data == nil {
		return nil //nolint:nilerr // Resource not found — ignore (matches AWS behavior).
	}

	// Use a generic map to avoid switching on concrete struct types.
	var resource map[string]json.RawMessage
	if err := json.Unmarshal(data, &resource); err != nil {
		return fmt.Errorf("ec2 applyTagsToResource unmarshal %s: %w", id, err)
	}

	// Load existing tags.
	var existing []EC2Tag
	if raw, ok := resource["tags"]; ok {
		_ = json.Unmarshal(raw, &existing)
	}
	tagsBefore := len(existing)

	if remove {
		// Build set of keys to remove.
		removeKeys := make(map[string]bool, len(tags))
		for _, t := range tags {
			removeKeys[t.Key] = true
		}
		filtered := existing[:0]
		for _, t := range existing {
			if !removeKeys[t.Key] {
				filtered = append(filtered, t)
			}
		}
		existing = filtered
	} else {
		// Upsert: update matching keys, append new ones.
		idx := make(map[string]int, len(existing))
		for i, t := range existing {
			idx[t.Key] = i
		}
		for _, t := range tags {
			if i, ok := idx[t.Key]; ok {
				existing[i].Value = t.Value
			} else {
				existing = append(existing, t)
			}
		}
	}

	// Stamped on the raw record, because this one writer serves every taggable EC2 type and never
	// decodes a concrete struct. Only the instance and Elastic IP records are scanned by the tagging
	// API (the latter since #1191), so only their types carry the field; the member is inert on the
	// others. See [taggingEverTagged] (#938).
	added := 0
	if !remove {
		added = len(tags)
	}
	if err := taggingStampRecordEverTagged(resource, tagsBefore, added); err != nil {
		return fmt.Errorf("ec2 applyTagsToResource %s: %w", id, err)
	}

	tagsRaw, err := json.Marshal(existing)
	if err != nil {
		return fmt.Errorf("ec2 ec2ApplyTagsToResource marshal: %w", err)
	}
	resource["tags"] = json.RawMessage(tagsRaw)

	updated, err := json.Marshal(resource)
	if err != nil {
		return fmt.Errorf("ec2 applyTagsToResource marshal %s: %w", id, err)
	}
	return state.Put(context.Background(), ec2Namespace, stateKey, updated)
}

// extractEC2Tags extracts Tag.N.Key / Tag.N.Value pairs from query params.
func extractEC2Tags(params map[string]string) []EC2Tag {
	var tags []EC2Tag
	for i := 1; ; i++ {
		key := params[fmt.Sprintf("Tag.%d.Key", i)]
		if key == "" {
			break
		}
		tags = append(tags, EC2Tag{Key: key, Value: params[fmt.Sprintf("Tag.%d.Value", i)]})
	}
	return tags
}

// --- Key pair operations ---

// ec2KeyPairTags reads the TagSpecification.N tags a key-pair create scopes to the key pair
// and checks them, for CreateKeyPair and ImportKeyPair (#708).
//
// Both operations document TagSpecification.N and a tagSet in their responses — AWS's
// CreateKeyPair Example 1 sends TagSpecification.1.ResourceType=key-pair and gets the tag
// back — and until #708 neither read it: EC2KeyPair had no Tags field at all, so a key pair
// created with tags reported none from anywhere.
func ec2KeyPairTags(params map[string]string) ([]EC2Tag, *AWSError) {
	tags := ec2TagSpecificationTags(params, "", "key-pair")
	if awsErr := ec2CheckTagRules(tags); awsErr != nil {
		return nil, awsErr
	}
	if awsErr := ec2CheckTagLimit(nil, tags); awsErr != nil {
		return nil, awsErr
	}
	return tags, nil
}

func (p *EC2Plugin) createKeyPair(reqCtx *RequestContext, req *AWSRequest) (*AWSResponse, error) {
	name := req.Params["KeyName"]
	if name == "" {
		return nil, wireRequireMember("ec2", "CreateKeyPair", req, "KeyName", ec2MissingParameter("KeyName"))
	}
	if awsErr := ec2CheckKeyName(name); awsErr != nil {
		return nil, awsErr
	}
	if awsErr := ec2CheckKeyFormat(req.Params["KeyFormat"]); awsErr != nil {
		return nil, awsErr
	}
	tags, awsErr := ec2KeyPairTags(req.Params)
	if awsErr != nil {
		return nil, awsErr
	}

	// Check for duplicate.
	existing, err := p.state.Get(context.Background(), ec2Namespace, ec2KeyPairStateKey(reqCtx.AccountID, reqCtx.Region, name))
	if err != nil {
		return nil, fmt.Errorf("ec2 createKeyPair get: %w", err)
	}
	if existing != nil {
		return nil, &AWSError{Code: "InvalidKeyPair.Duplicate", Message: "The keypair '" + name + "' already exists.", HTTPStatus: http.StatusBadRequest}
	}

	keyType := req.Params["KeyType"]
	if keyType == "" {
		keyType = "rsa"
	}
	if !slices.Contains(ec2KeyTypes, keyType) {
		return nil, &AWSError{
			Code:       "InvalidParameterValue",
			Message:    "Value (" + keyType + ") for parameter KeyType is invalid. Valid values are rsa and ed25519.",
			HTTPStatus: http.StatusBadRequest,
		}
	}

	// The key pair ID is minted first and the key's seed second, so keyPairId is the mint's
	// first draw, as it is in a recording made before the material was derived (#1296).
	keyPairID := generateKeyPairID(reqCtx.IDs)
	keyMaterial, fp, err := ec2KeyPairMaterial(keyType, reqCtx.IDs)
	if err != nil {
		return nil, fmt.Errorf("ec2 createKeyPair: %w", err)
	}

	kp := EC2KeyPair{
		KeyPairID:   keyPairID,
		KeyName:     name,
		Fingerprint: fp,
		KeyType:     keyType,
		CreatedAt:   p.tc.Now().UTC().Format(time.RFC3339),
		Tags:        tags,
		AccountID:   reqCtx.AccountID,
		Region:      reqCtx.Region,
	}
	data, err := json.Marshal(kp)
	if err != nil {
		return nil, fmt.Errorf("ec2 createKeyPair marshal: %w", err)
	}
	if err := p.state.Put(context.Background(), ec2Namespace, ec2KeyPairStateKey(reqCtx.AccountID, reqCtx.Region, name), data); err != nil {
		return nil, fmt.Errorf("ec2 createKeyPair put: %w", err)
	}
	if err := p.appendToList(reqCtx.AccountID+"/"+reqCtx.Region, "keypair_names", name); err != nil {
		return nil, err
	}

	// The published Response Elements are keyFingerprint, keyMaterial, keyName, keyPairId,
	// requestId and tagSet. keyType is not among them — it is API_KeyPairInfo's, which
	// DescribeKeyPairs answers — and is not rendered here (#1190).
	type response struct {
		XMLName        xml.Name      `xml:"CreateKeyPairResponse"`
		XMLNS          string        `xml:"xmlns,attr"`
		KeyPairID      string        `xml:"keyPairId"`
		KeyName        string        `xml:"keyName"`
		KeyFingerprint string        `xml:"keyFingerprint"`
		KeyMaterial    string        `xml:"keyMaterial"`
		Tags           *ec2TagSetXML `xml:"tagSet,omitempty"`
	}
	return ec2XMLResponse(http.StatusOK, response{
		XMLNS:          "http://ec2.amazonaws.com/doc/2016-11-15/",
		KeyPairID:      kp.KeyPairID,
		KeyName:        kp.KeyName,
		KeyFingerprint: kp.Fingerprint,
		KeyMaterial:    keyMaterial,
		Tags:           ec2TagSet(kp.Tags),
	})
}

// describeKeyPairs reports the region's key pairs.
//
// Selects on KeyName.N, KeyPairId.N and Filter.N (#695). KeyPairId.N is matched by
// membership rather than through [newEC2IDFilter] because no [ec2IDKind] describes a key-pair
// ID, so there is no malformed-form or NotFound wording to inherit.
//
// Neither selector refuses an unknown name or ID. AWS answers InvalidKeyPair.NotFound there;
// substrate answers an empty set, which docs/reference/ec2.md states as the gap it is rather than
// substrate inventing the error's wording.
func (p *EC2Plugin) describeKeyPairs(reqCtx *RequestContext, req *AWSRequest) (*AWSResponse, error) {
	filterNames := extractIndexedParams(req.Params, "KeyName")
	filterIDs := extractIndexedParams(req.Params, "KeyPairId")
	if err := ec2KeyPairFilterSpec().check(req.Params); err != nil {
		return nil, err
	}
	filters := extractEC2Filters(req.Params)

	allKeys, err := p.state.List(context.Background(), ec2Namespace, ec2StatePrefix("keypair", reqCtx.AccountID, reqCtx.Region))
	if err != nil {
		return nil, fmt.Errorf("ec2 describeKeyPairs list: %w", err)
	}

	type kpItem struct {
		KeyPairID      string        `xml:"keyPairId"`
		KeyName        string        `xml:"keyName"`
		KeyFingerprint string        `xml:"keyFingerprint"`
		KeyType        string        `xml:"keyType"`
		CreateTime     string        `xml:"createTime,omitempty"`
		Tags           *ec2TagSetXML `xml:"tagSet,omitempty"`
	}
	type response struct {
		XMLName  xml.Name `xml:"DescribeKeyPairsResponse"`
		XMLNS    string   `xml:"xmlns,attr"`
		KeyPairs []kpItem `xml:"keySet>item"`
	}
	resp := response{XMLNS: "http://ec2.amazonaws.com/doc/2016-11-15/"}

	for _, k := range allKeys {
		data, getErr := p.state.Get(context.Background(), ec2Namespace, k)
		if getErr != nil || data == nil {
			continue
		}
		var kp EC2KeyPair
		if json.Unmarshal(data, &kp) != nil {
			continue
		}
		if !ec2SelectedByEither(filterNames, kp.KeyName, filterIDs, kp.KeyPairID) {
			continue
		}
		if !ec2KeyPairMatchesFilters(kp, filters) {
			continue
		}
		resp.KeyPairs = append(resp.KeyPairs, kpItem{
			KeyPairID:      kp.KeyPairID,
			KeyName:        kp.KeyName,
			KeyFingerprint: kp.Fingerprint,
			KeyType:        kp.KeyType,
			CreateTime:     kp.CreatedAt,
			Tags:           ec2TagSet(kp.Tags),
		})
	}
	return ec2XMLResponse(http.StatusOK, resp)
}

func (p *EC2Plugin) deleteKeyPair(reqCtx *RequestContext, req *AWSRequest) (*AWSResponse, error) {
	name := req.Params["KeyName"]
	if name == "" {
		name = req.Params["KeyPairId"]
	}
	if name == "" {
		return nil, &AWSError{Code: "MissingParameter", Message: "KeyName or KeyPairId is required", HTTPStatus: http.StatusBadRequest}
	}

	// Support lookup by KeyPairId: scan for matching pair.
	stateKey := ec2KeyPairStateKey(reqCtx.AccountID, reqCtx.Region, name)
	if strings.HasPrefix(name, "key-") {
		allKeys, _ := p.state.List(context.Background(), ec2Namespace, ec2StatePrefix("keypair", reqCtx.AccountID, reqCtx.Region))
		for _, k := range allKeys {
			data, _ := p.state.Get(context.Background(), ec2Namespace, k)
			if data == nil {
				continue
			}
			var kp EC2KeyPair
			if json.Unmarshal(data, &kp) == nil && kp.KeyPairID == name {
				stateKey = k
				break
			}
		}
	}

	if err := p.state.Delete(context.Background(), ec2Namespace, stateKey); err != nil {
		return nil, fmt.Errorf("ec2 deleteKeyPair: %w", err)
	}

	type response struct {
		XMLName xml.Name `xml:"DeleteKeyPairResponse"`
		XMLNS   string   `xml:"xmlns,attr"`
		Return  bool     `xml:"return"`
	}
	return ec2XMLResponse(http.StatusOK, response{XMLNS: "http://ec2.amazonaws.com/doc/2016-11-15/", Return: true})
}

func (p *EC2Plugin) importKeyPair(reqCtx *RequestContext, req *AWSRequest) (*AWSResponse, error) {
	name := req.Params["KeyName"]
	pubKeyMaterial := req.Params["PublicKeyMaterial"]
	if name == "" {
		return nil, wireRequireMember("ec2", "ImportKeyPair", req, "KeyName", ec2MissingParameter("KeyName"))
	}
	if pubKeyMaterial == "" {
		return nil, wireRequireMember("ec2", "ImportKeyPair", req, "PublicKeyMaterial", ec2MissingParameter("PublicKeyMaterial"))
	}
	if awsErr := ec2CheckKeyName(name); awsErr != nil {
		return nil, awsErr
	}
	tags, awsErr := ec2KeyPairTags(req.Params)
	if awsErr != nil {
		return nil, awsErr
	}

	// Check for duplicate.
	existing, err := p.state.Get(context.Background(), ec2Namespace, ec2KeyPairStateKey(reqCtx.AccountID, reqCtx.Region, name))
	if err != nil {
		return nil, fmt.Errorf("ec2 importKeyPair get: %w", err)
	}
	if existing != nil {
		return nil, &AWSError{Code: "InvalidKeyPair.Duplicate", Message: "The keypair '" + name + "' already exists.", HTTPStatus: http.StatusBadRequest}
	}

	// PublicKeyMaterial is "Base64-encoded binary data", which the SDKs encode on the caller's
	// behalf; a value that is not base64 is read as the key text itself, as before. The key is
	// parsed, and its type and fingerprint follow the published rules (#1190) — see
	// [ec2ImportedKey].
	pubBytes, err := base64.StdEncoding.DecodeString(pubKeyMaterial)
	if err != nil {
		pubBytes = []byte(pubKeyMaterial)
	}
	keyType, fp, awsErr := ec2ImportedKey(pubBytes)
	if awsErr != nil {
		return nil, awsErr
	}

	kp := EC2KeyPair{
		KeyPairID:   generateKeyPairID(reqCtx.IDs),
		KeyName:     name,
		Fingerprint: fp,
		KeyType:     keyType,
		CreatedAt:   p.tc.Now().UTC().Format(time.RFC3339),
		Tags:        tags,
		AccountID:   reqCtx.AccountID,
		Region:      reqCtx.Region,
	}
	data, err := json.Marshal(kp)
	if err != nil {
		return nil, fmt.Errorf("ec2 importKeyPair marshal: %w", err)
	}
	if err := p.state.Put(context.Background(), ec2Namespace, ec2KeyPairStateKey(reqCtx.AccountID, reqCtx.Region, name), data); err != nil {
		return nil, fmt.Errorf("ec2 importKeyPair put: %w", err)
	}
	if err := p.appendToList(reqCtx.AccountID+"/"+reqCtx.Region, "keypair_names", name); err != nil {
		return nil, err
	}

	// The published Response Elements are keyFingerprint, keyName, keyPairId, requestId and
	// tagSet; keyType is DescribeKeyPairs', not this operation's (#1190).
	type response struct {
		XMLName        xml.Name      `xml:"ImportKeyPairResponse"`
		XMLNS          string        `xml:"xmlns,attr"`
		KeyPairID      string        `xml:"keyPairId"`
		KeyName        string        `xml:"keyName"`
		KeyFingerprint string        `xml:"keyFingerprint"`
		Tags           *ec2TagSetXML `xml:"tagSet,omitempty"`
	}
	return ec2XMLResponse(http.StatusOK, response{
		XMLNS:          "http://ec2.amazonaws.com/doc/2016-11-15/",
		KeyPairID:      kp.KeyPairID,
		KeyName:        kp.KeyName,
		KeyFingerprint: kp.Fingerprint,
		Tags:           ec2TagSet(kp.Tags),
	})
}

// --- Helper functions ---

// ec2CheckSecurityGroups refuses a launch naming a security group that does not
// exist, or one that exists in a VPC other than vpcID.
//
// vpcID is "" for an existence-only pass, which is what lets a launch be refused
// before the default VPC is created: membership needs the subnet's VPC and the
// subnet may not exist yet, but existence needs nothing (#673). A group substrate's
// own default-VPC branch supplied is checked by the second pass, where vpcID is
// known.
func (p *EC2Plugin) ec2CheckSecurityGroups(reqCtx *RequestContext, ids []string, vpcID string) error {
	for _, id := range ids {
		key := "sg:" + reqCtx.AccountID + "/" + reqCtx.Region + "/" + id
		sgData, sgErr := p.state.Get(context.Background(), ec2Namespace, key)
		if sgErr != nil {
			return fmt.Errorf("ec2 ec2CheckSecurityGroups get %s: %w", id, sgErr)
		}
		if reqErr := ec2RequireResource(ec2SecurityGroupIDKind, id, sgData != nil); reqErr != nil {
			return reqErr
		}
		if vpcID == "" {
			continue
		}
		var sg EC2SecurityGroup
		if json.Unmarshal(sgData, &sg) == nil && sg.VPCID != vpcID {
			// Membership, not absence: the group resolved, so this cannot come from
			// [ec2IDKind.notFoundError]. It reuses InvalidGroup.NotFound because that is
			// what EC2 answers for a group in another VPC — the reference's own gloss is
			// "the specified security group does not exist", and from the target VPC's
			// point of view it does not.
			return &AWSError{
				Code:       "InvalidGroup.NotFound",
				Message:    "The security group '" + id + "' does not belong to VPC '" + vpcID + "'",
				HTTPStatus: http.StatusBadRequest,
			}
		}
	}
	return nil
}

// appendToList loads the JSON list at listKey, appends id, and saves it back.
func (p *EC2Plugin) appendToList(scope, listName, id string) error {
	key := listName + ":" + scope
	data, err := p.state.Get(context.Background(), ec2Namespace, key)
	if err != nil {
		return fmt.Errorf("ec2 appendToList get %s: %w", key, err)
	}
	var ids []string
	if data != nil {
		_ = json.Unmarshal(data, &ids)
	}
	ids = append(ids, id)
	newData, err := json.Marshal(ids)
	if err != nil {
		return fmt.Errorf("ec2 appendToList marshal: %w", err)
	}
	return p.state.Put(context.Background(), ec2Namespace, key, newData)
}

// generatePublicIP returns a deterministic synthetic public IPv4 address in
// Amazon's 54.0.0.0/8 range, derived from the instance ID via FNV-32a hash.
func generatePublicIP(instanceID string) string {
	h := fnv.New32a()
	h.Write([]byte(instanceID))
	n := h.Sum32()
	return fmt.Sprintf("54.%d.%d.%d", (n>>16)&0xFF, (n>>8)&0xFF, n&0xFF)
}

// ec2PublicDNSName builds the AWS-format public DNS hostname for a public IP.
func ec2PublicDNSName(ip, region string) string {
	dashed := strings.ReplaceAll(ip, ".", "-")
	if region == "us-east-1" {
		return fmt.Sprintf("ec2-%s.compute-1.amazonaws.com", dashed)
	}
	return fmt.Sprintf("ec2-%s.%s.compute.amazonaws.com", dashed, region)
}

// ec2PrivateDNSName builds the AWS-format private DNS hostname for a private IP.
func ec2PrivateDNSName(ip, region string) string {
	dashed := strings.ReplaceAll(ip, ".", "-")
	return fmt.Sprintf("ip-%s.%s.compute.internal", dashed, region)
}

// ec2XMLResponse serializes v to XML and returns an AWSResponse.
func ec2XMLResponse(status int, v interface{}) (*AWSResponse, error) {
	body, err := xml.Marshal(v)
	if err != nil {
		return nil, fmt.Errorf("ec2 xml marshal: %w", err)
	}
	return &AWSResponse{
		StatusCode: status,
		Headers:    map[string]string{"Content-Type": "text/xml; charset=UTF-8"},
		Body:       append([]byte(xml.Header), body...),
	}, nil
}

// extractIndexedParams returns values from params where keys match the pattern
// "prefix.1", "prefix.2", ... stopping at the first missing index.
func extractIndexedParams(params map[string]string, prefix string) []string {
	var vals []string
	for i := 1; ; i++ {
		v, ok := params[prefix+"."+strconv.Itoa(i)]
		if !ok {
			// Also check without index for single-value params.
			if i == 1 {
				if v2, ok2 := params[prefix]; ok2 {
					vals = append(vals, v2)
				}
			}
			break
		}
		vals = append(vals, v)
	}
	return vals
}

// extractEC2Filters parses EC2 query-protocol Filter.N.Name / Filter.N.Value.M
// parameters into a map of filter-name → allowed values.
//
// Presence rather than emptiness terminates both loops, so an explicitly empty filter
// value is recorded as a value: Filter.1.Value.1= asks for the empty string, which is a
// different request from naming no values at all, and every caller of this function
// distinguishes the two.
//
// A repeated filter name accumulates into one value list rather than overwriting the
// previous one (#686). AWS documents that filters are ANDed and the values within a
// filter ORed, and says nothing about the same name appearing twice; merging the values
// answers it as an OR, which is substrate's reading. Overwriting would silently discard
// the earlier filter, applying only the last one a caller sent.
func extractEC2Filters(params map[string]string) map[string][]string {
	filters := make(map[string][]string)
	for i := 1; ; i++ {
		name, ok := params[fmt.Sprintf("Filter.%d.Name", i)]
		if !ok {
			break
		}
		var vals []string
		for j := 1; ; j++ {
			v, ok := params[fmt.Sprintf("Filter.%d.Value.%d", i, j)]
			if !ok {
				break
			}
			vals = append(vals, v)
		}
		if name != "" {
			filters[name] = append(filters[name], vals...)
		}
	}
	return filters
}

// containsStr reports whether s is in the slice, comparing exactly.
//
// This is **not** how a filter value is compared — [ec2FilterAccepts] is, and it honors
// EC2's documented wildcards (#697). What is left here is every membership test that is not
// a filter, and each one must stay exact:
//
//   - The `KeyName.N`, `GroupName.N`, `FleetId.N`, `RegionName.N` and `InstanceType.N`
//     parameter lists on DescribeKeyPairs, DescribePlacementGroups, DescribeFleets,
//     DescribeRegions and DescribeInstanceTypes. These are *identifiers*, not filter values:
//     AWS documents wildcards for `Filter.N.Value.N` only, so globbing them would let `i-*`
//     stand in for an ID. Of the five, only `InstanceType.N` asserts the resource exists
//     (`InvalidInstanceType`); the other four narrow the answer to nothing when an entry
//     matches nothing, each for a reason recorded in docs/reference/ec2.md's "Explicit resource
//     IDs" section (#731).
//   - [ec2FilterSpec.documents]' name lookup. AWS's wildcards are for values; a filter *name*
//     is one of a fixed documented set and "Filter names are case-sensitive" per the Filter
//     type, so a name is either in the set or refused.
//   - [ec2RevokePermissions], which compares the sources a revoke names to the stored
//     rule's. It backs RevokeSecurityGroupIngress/Egress, where the source a caller names
//     is the rule being removed, not a pattern selecting rules.
func containsStr(slice []string, s string) bool {
	for _, v := range slice {
		if v == s {
			return true
		}
	}
	return false
}

// indexedParams collects a 1-based indexed query-parameter list, stopping at the
// first missing index. Each format is a fmt pattern taking the index; they are
// tried in order per index, so a caller can accept several spellings of the same
// list (e.g. AWS's SecurityGroupId.N alongside the SecurityGroupIds.N form some
// hand-built requests use).
func indexedParams(params map[string]string, formats ...string) []string {
	var out []string
	for n := 1; ; n++ {
		var value string
		for _, format := range formats {
			if value = params[fmt.Sprintf(format, n)]; value != "" {
				break
			}
		}
		if value == "" {
			return out
		}
		out = append(out, value)
	}
}

// filterEmpty removes empty strings from slice.
func filterEmpty(slice []string) []string {
	var result []string
	for _, s := range slice {
		if s != "" {
			result = append(result, s)
		}
	}
	return result
}

// parseSGPermissions parses security-group rules from the EC2 query protocol,
// handling both the flattened IpPermissions.N form and the legacy top-level
// IpProtocol/FromPort/ToPort/CidrIp/SourceSecurityGroupName form.
//
// Each permission may carry several IpRanges.M and Groups.M entries. The Groups
// entries are what make a source-security-group rule — including a
// self-referencing rule, where a group allows traffic from itself — expressible;
// such a rule has no CIDR at all (#388).
func parseSGPermissions(params map[string]string, accountID string) []EC2IPPermission {
	var perms []EC2IPPermission
	for n := 1; ; n++ {
		prefix := fmt.Sprintf("IpPermissions.%d.", n)
		perm, ok := parseSGPermission(params, prefix, accountID)
		if !ok {
			break
		}
		perms = append(perms, perm)
	}
	if len(perms) > 0 {
		return perms
	}

	// Legacy top-level form.
	perm := EC2IPPermission{IPProtocol: params["IpProtocol"]}
	perm.FromPort, _ = strconv.Atoi(params["FromPort"])
	perm.ToPort, _ = strconv.Atoi(params["ToPort"])
	if cidr := params["CidrIp"]; cidr != "" {
		perm.IPRanges = []string{cidr}
	}
	if name := params["SourceSecurityGroupName"]; name != "" {
		perm.UserIDGroupPairs = append(perm.UserIDGroupPairs, EC2UserIDGroupPair{
			GroupName: name,
			UserID:    sgOwnerOrDefault(params["SourceSecurityGroupOwnerId"], accountID),
		})
	}
	if perm.IPProtocol == "" && len(perm.IPRanges) == 0 && len(perm.UserIDGroupPairs) == 0 {
		return nil
	}
	return []EC2IPPermission{perm}
}

// parseSGPermission parses a single IpPermissions.N entry. The bool reports
// whether the entry was present.
func parseSGPermission(params map[string]string, prefix, accountID string) (EC2IPPermission, bool) {
	proto, hasProto := params[prefix+"IpProtocol"]
	perm := EC2IPPermission{IPProtocol: proto}
	perm.FromPort, _ = strconv.Atoi(params[prefix+"FromPort"])
	perm.ToPort, _ = strconv.Atoi(params[prefix+"ToPort"])

	for m := 1; ; m++ {
		cidr, ok := params[fmt.Sprintf("%sIpRanges.%d.CidrIp", prefix, m)]
		if !ok || cidr == "" {
			break
		}
		perm.IPRanges = append(perm.IPRanges, cidr)
	}
	for m := 1; ; m++ {
		cidr, ok := params[fmt.Sprintf("%sIpv6Ranges.%d.CidrIpv6", prefix, m)]
		if !ok || cidr == "" {
			break
		}
		perm.IPv6Ranges = append(perm.IPv6Ranges, cidr)
	}
	for m := 1; ; m++ {
		id, ok := params[fmt.Sprintf("%sPrefixListIds.%d.PrefixListId", prefix, m)]
		if !ok || id == "" {
			break
		}
		perm.PrefixListIDs = append(perm.PrefixListIDs, id)
	}
	for m := 1; ; m++ {
		groupPrefix := fmt.Sprintf("%sGroups.%d.", prefix, m)
		groupID := params[groupPrefix+"GroupId"]
		groupName := params[groupPrefix+"GroupName"]
		if groupID == "" && groupName == "" {
			break
		}
		perm.UserIDGroupPairs = append(perm.UserIDGroupPairs, EC2UserIDGroupPair{
			GroupID:     groupID,
			GroupName:   groupName,
			UserID:      sgOwnerOrDefault(params[groupPrefix+"UserId"], accountID),
			Description: params[groupPrefix+"Description"],
		})
	}

	present := hasProto || ec2PermHasSource(perm)
	return perm, present
}

// sgOwnerOrDefault returns owner, or accountID when owner is empty — AWS fills
// in the requesting account for a same-account group reference.
func sgOwnerOrDefault(owner, accountID string) string {
	if owner != "" {
		return owner
	}
	return accountID
}

// --- AMI operations ----------------------------------------------------------

// ec2ImageStateKey returns the state key for an AMI.
func ec2ImageStateKey(accountID, region, imageID string) string {
	return "image:" + accountID + "/" + region + "/" + imageID
}

// resolveImage returns the AMI an ID names in one account and region, from state first and
// then from the bundled catalog.
//
// It is the single answer to "does this AMI exist", so a launch, an authorization decision
// and a describe cannot disagree about one ID. Registered images win over bundled ones:
// a caller who registers an AMI whose ID collides with a derived one — reachable only by
// naming the derived ID deliberately, since RegisterImage mints its own — sees their own
// record, on the same precedence [SSMPlugin] gives a user-created parameter over a managed
// one.
//
// A read error reports the image as absent rather than propagating, matching
// [EC2Plugin.ec2SnapshotResolver]: substrate's state backends fail only for reasons a
// caller cannot act on, and "no such AMI" is the same answer they would get for a record
// that was never written.
func (p *EC2Plugin) resolveImage(reqCtx *RequestContext, imageID string) (EC2Image, bool) {
	if imageID == "" {
		return EC2Image{}, false
	}
	key := ec2ImageStateKey(reqCtx.AccountID, reqCtx.Region, imageID)
	if data, err := p.state.Get(context.Background(), ec2Namespace, key); err == nil && data != nil {
		var img EC2Image
		if json.Unmarshal(data, &img) == nil {
			return img, true
		}
	}
	if bundled, ok := bundledImageByID(reqCtx.Region, imageID); ok {
		return bundled.image(reqCtx.Region), true
	}
	return EC2Image{}, false
}

// createImage creates an AMI from a running or stopped instance.
func (p *EC2Plugin) createImage(reqCtx *RequestContext, req *AWSRequest) (*AWSResponse, error) {
	instanceID := req.Params["InstanceId"]
	name := req.Params["Name"]
	description := req.Params["Description"]
	if instanceID == "" || name == "" {
		return nil, &AWSError{Code: "InvalidParameterValue", Message: "InstanceId and Name are required", HTTPStatus: http.StatusBadRequest}
	}

	// CreateImage can tag the AMI, the snapshots it creates, or both: "To tag the AMI,
	// the value for ResourceType must be image. To tag the snapshots […] the value for
	// ResourceType must be snapshot. The same tag is applied to all of the snapshots
	// that are created." Both are parsed through the shared parser, so ResourceType is
	// honored and snapshot-scoped tags stay off the AMI (#468).
	tags := ec2LaunchTagsForResource(req.Params, "image")
	snapshotTags := ec2LaunchTagsForResource(req.Params, "snapshot")
	// Checked before the snapshot and image are written, so a rejected request creates
	// neither. See [ec2CheckReservedTagKeys] for the rollback rule this follows.
	if awsErr := ec2CheckTagRules(tags); awsErr != nil {
		return nil, awsErr
	}
	if awsErr := ec2CheckTagRules(snapshotTags); awsErr != nil {
		return nil, awsErr
	}
	if awsErr := ec2CheckTagLimit(nil, tags); awsErr != nil {
		return nil, awsErr
	}
	if awsErr := ec2CheckTagLimit(nil, snapshotTags); awsErr != nil {
		return nil, awsErr
	}

	// Materialize a backing EBS snapshot for the AMI's root device, so that
	// DescribeSnapshots and the block-device-mapping.snapshot-id filter on
	// DescribeImages can model snapshot-retention logic (#322).
	//
	// The size and the source volume are read from the instance's own root volume rather
	// than a constant; see [EC2Plugin.ec2InstanceRootVolume] for why (#689).
	source := p.ec2SourceInstance(reqCtx, instanceID)
	rootVolumeID, rootVolumeSize, err := p.ec2InstanceRootVolume(reqCtx, source)
	if err != nil {
		return nil, err
	}
	snapshotID := generateEBSSnapshotID(reqCtx.IDs)
	snap := EC2Snapshot{
		SnapshotID:  snapshotID,
		VolumeID:    rootVolumeID,
		VolumeSize:  rootVolumeSize,
		State:       "completed",
		StartTime:   p.tc.Now().UTC().Format(time.RFC3339),
		Description: "Created by CreateImage for " + name,
		Tags:        snapshotTags,
		AccountID:   reqCtx.AccountID,
		Region:      reqCtx.Region,
	}
	snapData, err := json.Marshal(snap)
	if err != nil {
		return nil, fmt.Errorf("ec2 createImage snapshot marshal: %w", err)
	}
	if err := p.state.Put(context.Background(), ec2Namespace, ec2SnapshotStateKey(reqCtx.AccountID, reqCtx.Region, snapshotID), snapData); err != nil {
		return nil, fmt.Errorf("ec2 createImage snapshot put: %w", err)
	}

	imageID := generateImageID(reqCtx.IDs)
	img := EC2Image{
		ImageID:      imageID,
		Name:         name,
		Description:  description,
		InstanceID:   instanceID,
		State:        "available",
		CreationDate: p.tc.Now().UTC().Format(time.RFC3339),
		SnapshotID:   snapshotID,
		Tags:         tags,
		AccountID:    reqCtx.AccountID,
		Region:       reqCtx.Region,
		Hypervisor:   bundledImageHypervisor,
		ImageType:    bundledImageType,
	}
	// An AMI created from an instance runs the same operating system on the same
	// architecture as the AMI that instance was launched from, so those members are
	// inherited rather than defaulted (#750). Without this, imaging a bundled arm64 AL2023
	// instance would produce an AMI reporting no architecture at all while its parent
	// reported arm64 — two of substrate's own answers disagreeing about one lineage.
	//
	// Only the members the operating system decides are inherited. OwnerAlias,
	// PublicSsmParameterName and Public are not: the new AMI belongs to the caller's
	// account, no public parameter names it, and nothing has granted it public launch
	// permissions. RootDeviceType is "ebs" because this path always materializes a snapshot.
	// The root device name is the one the instance's root volume was launched at (#1786), which
	// is its AMI's; a record that carries none takes its AMI's.
	img.RootDeviceType = ec2RootDeviceTypeEBS
	if parent, ok := p.ec2InstanceSourceImage(reqCtx, source); ok {
		img.Architecture = parent.Architecture
		img.Platform = parent.Platform
		img.PlatformDetails = parent.PlatformDetails
		img.UsageOperation = parent.UsageOperation
		img.VirtualizationType = parent.VirtualizationType
		img.RootDeviceName = parent.RootDeviceName
	}
	if source.RootDeviceName != "" {
		img.RootDeviceName = source.RootDeviceName
	}
	data, err := json.Marshal(img)
	if err != nil {
		return nil, fmt.Errorf("ec2 createImage marshal: %w", err)
	}
	if err := p.state.Put(context.Background(), ec2Namespace, ec2ImageStateKey(reqCtx.AccountID, reqCtx.Region, imageID), data); err != nil {
		return nil, fmt.Errorf("ec2 createImage put: %w", err)
	}

	type response struct {
		XMLName xml.Name `xml:"CreateImageResponse"`
		XMLNS   string   `xml:"xmlns,attr"`
		ImageID string   `xml:"imageId"`
	}
	return ec2XMLResponse(http.StatusOK, response{
		XMLNS:   "http://ec2.amazonaws.com/doc/2016-11-15/",
		ImageID: imageID,
	})
}

// registerImage registers an AMI from the block device mapping the caller sends, storing
// every entry of it. Unlike CreateImage (which always materializes a fresh snapshot),
// RegisterImage lets a caller register multiple AMIs that *share* one snapshot — the
// AWS-faithful way to model snapshot sharing, so retain-shared-snapshot logic is testable
// (#328).
//
// # The mappings
//
// They are read by [ec2ParseBlockDeviceMappings], the walk RunInstances and a launch
// template share, so every mapping is kept (#711). AWS's own Example 3 registers three
// volumes — two distinct snapshots and an empty 100 GiB volume.
//
// The walk is unbounded, and it stops at the first absent index rather than tolerating a
// sparse one. AWS's query protocol indexes contiguously and every other indexed walk in this
// plugin assumes it, so a request that skips an index has its later mappings ignored.
//
// Each mapping that names a snapshot is checked by [ec2CheckMappingSnapshot], so an ID that
// is malformed or names nothing is refused instead of being stored and rendered as a
// dangling reference. That rule alone, deliberately, and not the whole of
// [ec2CheckBlockDeviceMappings]: the rest of it (duplicate device names, virtualName
// spellings, gp3-only Throughput, size-or-snapshot) would arrive on a published path
// unannounced, and none of it is a rule AWS states for this operation.
//
// A mapping naming no snapshot is stored as sent — AWS's third Example volume is exactly
// that, and refusing it would refuse AWS's own documented request.
func (p *EC2Plugin) registerImage(reqCtx *RequestContext, req *AWSRequest) (*AWSResponse, error) {
	name := req.Params["Name"]
	if name == "" {
		return nil, &AWSError{Code: "InvalidParameterValue", Message: "Name is required", HTTPStatus: http.StatusBadRequest}
	}

	// AWS: "To tag the AMI, the value for ResourceType must be image. If you specify
	// another value for ResourceType, the request fails." Checked before anything is
	// written, so a refused request registers nothing — [ec2CheckReservedTagKeys]'s
	// rollback rule.
	if awsErr := ec2CheckTagSpecificationTypes(req.Params, "image"); awsErr != nil {
		return nil, awsErr
	}
	tags := ec2LaunchTagsForResource(req.Params, "image")
	if awsErr := ec2CheckTagRules(tags); awsErr != nil {
		return nil, awsErr
	}
	if awsErr := ec2CheckTagLimit(nil, tags); awsErr != nil {
		return nil, awsErr
	}

	mappings := ec2ParseBlockDeviceMappings(req.Params, "")
	resolveSnapshot := p.ec2SnapshotResolver(reqCtx)
	for _, bdm := range mappings {
		if bdm.SnapshotID == "" {
			continue
		}
		if awsErr := ec2CheckMappingSnapshot(bdm, resolveSnapshot, p.peekSnapshotStatus); awsErr != nil {
			return nil, awsErr
		}
	}

	// AWS's documented defaults for this operation — "Default: For Amazon EBS-backed AMIs,
	// i386" and "Default: paravirtual" — and not the x86_64/hvm a modern caller expects.
	// They look wrong, and substrate uses them anyway: a caller that omits the parameter
	// here gets the same answer AWS gives it, and a caller that wants x86_64 has to say so
	// in both places. A friendlier default is exactly the divergence that makes a test
	// passing here mean nothing there.
	//
	// Neither value is checked against AWS's enum. That refusal is real on AWS and is
	// deliberately not added here, for the reason this function's doc comment already gives
	// about [ec2CheckBlockDeviceMappings]: a new refusal on a published path would arrive
	// unannounced, and it is not what #750 asked for.
	architecture := req.Params["Architecture"]
	if architecture == "" {
		architecture = "i386"
	}
	virtualizationType := req.Params["VirtualizationType"]
	if virtualizationType == "" {
		virtualizationType = "paravirtual"
	}

	imageID := generateImageID(reqCtx.IDs)
	img := EC2Image{
		ImageID:             imageID,
		Name:                name,
		Description:         req.Params["Description"],
		State:               "available",
		CreationDate:        p.tc.Now().UTC().Format(time.RFC3339),
		SnapshotID:          ec2RootMappingSnapshot(mappings, req.Params["RootDeviceName"]),
		BlockDeviceMappings: mappings,
		Tags:                tags,
		AccountID:           reqCtx.AccountID,
		Region:              reqCtx.Region,

		Architecture:       architecture,
		VirtualizationType: virtualizationType,
		RootDeviceName:     req.Params["RootDeviceName"],
		RootDeviceType:     ec2RegisteredRootDeviceType(req.Params),
		Hypervisor:         bundledImageHypervisor,
		ImageType:          bundledImageType,

		// Platform, PlatformDetails and UsageOperation stay empty. RegisterImage takes no
		// Platform parameter — AWS derives the member from the image itself — and the
		// other two are billing codes derived from product codes substrate does not
		// model, so a value would be a claim about a bill nothing backs. Public stays
		// false: a newly registered AMI has no public launch permissions, and substrate
		// models no ModifyImageAttribute that would grant them.
	}
	data, err := json.Marshal(img)
	if err != nil {
		return nil, fmt.Errorf("ec2 registerImage marshal: %w", err)
	}
	if err := p.state.Put(context.Background(), ec2Namespace, ec2ImageStateKey(reqCtx.AccountID, reqCtx.Region, imageID), data); err != nil {
		return nil, fmt.Errorf("ec2 registerImage put: %w", err)
	}

	type response struct {
		XMLName xml.Name `xml:"RegisterImageResponse"`
		XMLNS   string   `xml:"xmlns,attr"`
		ImageID string   `xml:"imageId"`
	}
	return ec2XMLResponse(http.StatusOK, response{
		XMLNS:   "http://ec2.amazonaws.com/doc/2016-11-15/",
		ImageID: imageID,
	})
}

// ec2RegisteredRootDeviceType reports whether a RegisterImage request describes an
// EBS-backed AMI or an instance-store-backed one.
//
// AWS draws the line at ImageLocation: it is "the full path to your AMI manifest in Amazon
// S3 storage", which is the instance-store registration form, while the EBS form sends
// RootDeviceName plus a block device mapping instead. So the presence of the parameter is
// the whole test, and it is a signal the caller sent rather than one substrate inferred.
//
// A request naming neither is answered "ebs", which is the form AWS's own RegisterImage
// examples use and the one every mapping substrate stores describes.
func ec2RegisteredRootDeviceType(params map[string]string) string {
	if params["ImageLocation"] != "" {
		return "instance-store"
	}
	return "ebs"
}

// describeImages lists the AMIs the account owns in the request's Region, narrowed by an
// explicit ImageId.N list and by the filters [ec2ImageFilterSpec] evaluates.
//
// `Owner.N` is read (#1432) — "Scopes the results to images with the specified owners.
// You can specify a combination of AWS account IDs, self, amazon, aws-backup-vault, and
// aws-marketplace" — because a fresh server holds no image the account owns, and the way
// AWS's own examples discover one is Owners=amazon. `self` and the caller's account ID
// select the account's own images; `amazon` selects the bundled catalog's AMIs published
// under that alias, and Canonical's account ID its Ubuntu entries (see [ec2ImageOwnerSelected]);
// every other value selects nothing substrate holds. An absent Owner.N still answers the
// account's own images alone, where AWS would add every public image: substrate's reading, so
// an unqualified describe answers about the account's own images. `ExecutableBy.N` is read (#1494)
// — see [ec2ImageExecutableSelected] — and narrows alongside Owner.N. A bundled AMI is also
// reachable by naming it in ImageId.N.
//
// It paginates (#917). API_DescribeImages publishes MaxResults with **no** Valid Range and no
// Default — only "The maximum number of items to return for this request" — so, per #671, the
// 5–1000 the VPC, subnet and security-group pages publish is not borrowed here: the floor is
// [ec2MinUnpublishedMaxResults] and there is no ceiling. See [ec2MinUnpublishedMaxResults] for why
// a floor of one is forced by the published pagination rule even though the page states none.
func (p *EC2Plugin) describeImages(reqCtx *RequestContext, req *AWSRequest) (*AWSResponse, error) {
	// Before v0.108.0 this read no ImageId.N at all, so a caller naming one AMI was
	// answered with every AMI the account owned — a superset, which is worse than an
	// error because it looks like a successful narrowing (#731). AWS is explicit that
	// naming an image that does not exist "will eventually return an error indicating
	// that the AMI ID cannot be found".
	//
	// The ID list is validated before the filter spec, matching the eleven other
	// ID-asserting describes — and the pagination parameters before both, so that neither
	// refusal depends on how many AMIs the account owns.
	imageIDs := extractIndexedParams(req.Params, "ImageId")
	if awsErr := ec2RefuseIDsWithMaxResults(req.Params, "ImageId", imageIDs); awsErr != nil {
		return nil, awsErr
	}
	maxResults, awsErr := ec2MaxResults(req.Params, ec2MinUnpublishedMaxResults, ec2NoMaxResultsCeiling)
	if awsErr != nil {
		return nil, awsErr
	}
	offset, awsErr := ec2NextTokenOffset(req.Params)
	if awsErr != nil {
		return nil, awsErr
	}
	ids := newEC2IDFilter(imageIDs, ec2ImageIDKind)
	if err := ids.validate(); err != nil {
		return nil, err
	}
	owners := extractIndexedParams(req.Params, "Owner")
	executableBy := extractIndexedParams(req.Params, "ExecutableBy")
	// selected is the two scopes together: an image is answered when Owner.N and ExecutableBy.N
	// both select it, as two request parameters narrowing one result set do (#1494).
	selected := func(img EC2Image) bool {
		return ec2ImageOwnerSelected(img, owners, reqCtx.AccountID) && ec2ImageExecutableSelected(img, executableBy)
	}

	if err := ec2ImageFilterSpec().check(req.Params); err != nil {
		return nil, err
	}

	allKeys, err := p.state.List(context.Background(), ec2Namespace, "image:"+reqCtx.AccountID+"/"+reqCtx.Region+"/")
	if err != nil {
		return nil, fmt.Errorf("ec2 describeImages list: %w", err)
	}

	// Filters come from the shared extractor rather than a walk of this function's own
	// (#686). The hand-rolled version broke out of its value loop on the first empty
	// string, which turned an explicitly empty filter value into the valueless form and
	// gave this operation a tag: rule no other describe had.
	filters := extractEC2Filters(req.Params)

	// snapshotId is omitempty because AWS's third RegisterImage example registers a
	// mapping with a size and no snapshot; rendering an empty element for it would report
	// a snapshot the AMI does not have.
	type ebsBlockDevice struct {
		SnapshotID string `xml:"snapshotId,omitempty"`
		VolumeSize int64  `xml:"volumeSize"`
	}
	// ebs is a pointer and noDevice a pointer to a string so the three mapping shapes stay
	// distinguishable: an EBS volume has an ebs element, an instance store device has a
	// virtualName and no ebs, and a suppressed device has a noDevice element whose value is
	// empty — present-but-empty is not the same as omitted, the distinction
	// [ec2UnknownInstanceAttribute]'s neighbors in ec2_instanceattribute.go keep for the
	// same reason. A value type here would give a suppressed device a phantom 0 GiB volume.
	type blockDeviceItem struct {
		DeviceName  string          `xml:"deviceName,omitempty"`
		VirtualName string          `xml:"virtualName,omitempty"`
		NoDevice    *string         `xml:"noDevice,omitempty"`
		EBS         *ebsBlockDevice `xml:"ebs,omitempty"`
	}
	// The member names are AWS's XML element names from API_Image.html, which are not the
	// SDK-facing names: isPublic, not public, and imageOwnerId, not ownerId. AWS's own
	// DescribeImages page disagrees with itself — its Example 1 response uses <ownerId> and
	// <public> while Examples 2 and 3 and the Image type page use <imageOwnerId> and
	// <isPublic>. Substrate follows the type page and the two examples that agree with it,
	// which is also the spelling it already used for imageOwnerId (#750).
	//
	// imageOwnerId is omitempty (#750). A bundled public AMI has no owner substrate can
	// name — see [bundledImage.image] — and an empty element would claim an account ID
	// of "" rather than report no owner.
	//
	// platform is omitempty because AWS documents it as "set to windows for Windows AMIs;
	// otherwise, it is blank", and an omitted element is what a caller branching on it can
	// act on. isPublic is not omitempty-able as a bool without losing the false case, so it
	// is rendered always, which is what AWS's examples do.
	type imageItem struct {
		ImageID                string            `xml:"imageId"`
		Name                   string            `xml:"name"`
		Description            string            `xml:"description,omitempty"`
		State                  string            `xml:"imageState"`
		OwnerID                string            `xml:"imageOwnerId,omitempty"`
		OwnerAlias             string            `xml:"imageOwnerAlias,omitempty"`
		Public                 bool              `xml:"isPublic"`
		CreationDate           string            `xml:"creationDate,omitempty"`
		Architecture           string            `xml:"architecture,omitempty"`
		Platform               string            `xml:"platform,omitempty"`
		PlatformDetails        string            `xml:"platformDetails,omitempty"`
		UsageOperation         string            `xml:"usageOperation,omitempty"`
		ImageType              string            `xml:"imageType,omitempty"`
		RootDeviceType         string            `xml:"rootDeviceType,omitempty"`
		RootDeviceName         string            `xml:"rootDeviceName,omitempty"`
		VirtualizationType     string            `xml:"virtualizationType,omitempty"`
		Hypervisor             string            `xml:"hypervisor,omitempty"`
		PublicSsmParameterName string            `xml:"publicSsmParameterName,omitempty"`
		BlockDeviceMappings    []blockDeviceItem `xml:"blockDeviceMapping>item,omitempty"`
		Tags                   []ec2TagItem      `xml:"tagSet>item"`
	}
	type response struct {
		XMLName   xml.Name    `xml:"DescribeImagesResponse"`
		XMLNS     string      `xml:"xmlns,attr"`
		Images    []imageItem `xml:"imagesSet>item"`
		NextToken string      `xml:"nextToken,omitempty"`
	}

	// The mapping's volumeSize is read from the backing snapshot rather than rendered as
	// a constant (#689), so there is one source of truth for an AMI's root volume size,
	// and DescribeImages and DescribeSnapshots cannot disagree about the same snapshot.
	resolveSnapshot := p.ec2SnapshotResolver(reqCtx)

	// renderImage builds one response item. It is a closure rather than a method because
	// imageItem and the types it holds are local to this function, and it is factored out
	// because two passes render an image: the walk of the account's own AMIs below, and
	// the bundled-catalog lookup for an ID that walk did not resolve. Rendering them
	// through one function is what keeps a named bundled AMI reporting the same members as
	// a registered one.
	renderImage := func(img EC2Image) imageItem {
		item := imageItem{
			ImageID:                img.ImageID,
			Name:                   img.Name,
			Description:            img.Description,
			State:                  img.State,
			OwnerID:                img.AccountID,
			OwnerAlias:             img.OwnerAlias,
			Public:                 img.Public,
			CreationDate:           img.CreationDate,
			Architecture:           img.Architecture,
			Platform:               img.Platform,
			PlatformDetails:        img.PlatformDetails,
			UsageOperation:         img.UsageOperation,
			ImageType:              img.ImageType,
			RootDeviceType:         img.RootDeviceType,
			RootDeviceName:         img.RootDeviceName,
			VirtualizationType:     img.VirtualizationType,
			Hypervisor:             img.Hypervisor,
			PublicSsmParameterName: img.PublicSsmParameterName,
		}
		// A RegisterImage AMI renders the mapping the caller sent, entry for entry, in
		// request order (#711). ec2ResolveSnapshotSizes fills in a size the mapping left to
		// its snapshot, which is the rule AWS states on EbsBlockDevice.VolumeSize ("If you
		// specify a snapshot, the default is the snapshot size") and the same pass the
		// launch path uses — so an AMI's reported volume size and the volume a launch from
		// it produces cannot disagree.
		for _, bdm := range ec2ResolveSnapshotSizes(img.BlockDeviceMappings, resolveSnapshot) {
			bdi := blockDeviceItem{DeviceName: bdm.DeviceName, VirtualName: bdm.VirtualName}
			switch {
			case bdm.NoDevice:
				empty := ""
				bdi.NoDevice = &empty
			case bdm.VirtualName != "":
				// An instance store device is not an EBS volume; manufacturing an ebs
				// element for it would be an observation nothing backs, the rule
				// [EC2BlockDeviceMapping.VirtualName] already states for volumes.
			default:
				size := int64(bdm.VolumeSize)
				if size <= 0 {
					size = ec2DefaultVolumeSizeGiB
				}
				bdi.EBS = &ebsBlockDevice{SnapshotID: bdm.SnapshotID, VolumeSize: size}
			}
			item.BlockDeviceMappings = append(item.BlockDeviceMappings, bdi)
		}
		if len(img.BlockDeviceMappings) == 0 && img.SnapshotID != "" {
			// Every CreateImage-minted AMI, and any AMI recorded before #711, has a root
			// snapshot and no recorded mapping — so substrate fabricates the root device
			// entry for it. The AMI's own RootDeviceName names the device when there is one
			// to read: a CreateImage AMI inherits its parent's (#750), so an image made
			// from a bundled Amazon Linux instance reports /dev/xvda in both the mapping and
			// the rootDeviceName member rather than contradicting itself. /dev/sda1 remains
			// the answer when the AMI records none, which is every AMI written before #750.
			//
			// An AMI whose snapshot record is gone falls back to the default rather than
			// reporting 0, which is what a caller sizing a volume off this member can act
			// on. That state is reachable: DeleteSnapshot refuses only a *root* snapshot
			// (#710, following AWS's scoping), so deleting the snapshot a non-root mapping
			// names leaves the AMI standing and the mapping dangling — and lands in the
			// size <= 0 branch above rather than in this one.
			size := int64(ec2DefaultVolumeSizeGiB)
			if snap, found := resolveSnapshot(img.SnapshotID); found && snap.VolumeSize > 0 {
				size = snap.VolumeSize
			}
			rootDevice := img.RootDeviceName
			if rootDevice == "" {
				rootDevice = ec2RootDeviceSDA1
			}
			item.BlockDeviceMappings = []blockDeviceItem{{
				DeviceName: rootDevice,
				EBS:        &ebsBlockDevice{SnapshotID: img.SnapshotID, VolumeSize: size},
			}}
		}
		item.Tags = ec2TagItems(img.Tags)
		return item
	}

	resp := response{XMLNS: "http://ec2.amazonaws.com/doc/2016-11-15/"}
	// listed records the IDs the passes below have answered, so a bundled AMI a caller
	// registered a colliding record for is reported once, as its registered self — the
	// precedence [EC2Plugin.resolveImage] gives a launch.
	listed := map[string]bool{}
	for _, k := range allKeys {
		data, getErr := p.state.Get(context.Background(), ec2Namespace, k)
		if getErr != nil || data == nil {
			continue
		}
		var img EC2Image
		if json.Unmarshal(data, &img) != nil {
			continue
		}

		if !ids.match(img.ImageID) {
			continue
		}
		listed[img.ImageID] = true

		// Apply filters. Every named filter must match — AWS ANDs filters and ORs the
		// values within one — so the map's iteration order does not affect the outcome.
		if !selected(img) || !ec2ImageMatchesFilters(img, filters) {
			continue
		}
		resp.Images = append(resp.Images, renderImage(img))
	}

	// Owner.N naming an alias the bundled catalog publishes under — "amazon" — lists those
	// AMIs (#1432), so a caller discovering an image the way AWS's own examples do,
	// DescribeImages with Owners=amazon and a name filter, finds one on a fresh server. So does
	// Owner.N naming Canonical's account, the way Ubuntu's own documentation discovers its
	// images, and ExecutableBy.N=all, which names every public AMI (#1494). They are not part of
	// an *unqualified* describe's answer, which keeps reporting what the account owns, as it did
	// before.
	if ec2OwnersNameBundledPublisher(owners) || containsStr(executableBy, "all") {
		for _, b := range bundledImages {
			img := b.image(reqCtx.Region)
			if listed[img.ImageID] || !ids.match(img.ImageID) {
				continue
			}
			listed[img.ImageID] = true
			if !selected(img) || !ec2ImageMatchesFilters(img, filters) {
				continue
			}
			resp.Images = append(resp.Images, renderImage(img))
		}
	}

	// An ID the passes above did not answer may still name a bundled public AMI. Those are
	// deliberately absent from state (#733), so they are reachable by name — the case
	// generated IaC produces, and the one that keeps a launch and a describe agreeing about
	// the AMI a consumer resolved through SSM.
	for _, id := range ids.pending() {
		img, found := p.resolveImage(reqCtx, id)
		if !found {
			continue
		}
		// Records the resolution, so unresolved below does not report an AMI that exists.
		// It cannot return false: the ID came from the request's own list.
		_ = ids.match(id)
		if !selected(img) || !ec2ImageMatchesFilters(img, filters) {
			continue
		}
		resp.Images = append(resp.Images, renderImage(img))
	}

	// After both passes, because an image a *filter* excluded still counts as resolved:
	// EC2 answers an existing ID plus a non-matching filter with an empty set, not
	// NotFound.
	if err := ids.unresolved(); err != nil {
		return nil, err
	}
	// The page is cut after the bundled-catalog pass as well, so the two passes cannot answer a
	// different number of items than the walk reports. They cannot interact in practice — the
	// second pass runs only for a named ID, and naming an ID list forbids MaxResults — but cutting
	// before it would make that an invariant the reader has to verify rather than one the order
	// states.
	resp.Images, resp.NextToken = ec2Page(resp.Images, offset, maxResults)
	return ec2XMLResponse(http.StatusOK, resp)
}

// ec2ImageMatchesFilters reports whether img satisfies every filter the caller named.
//
// Filters are ANDed and the values within one ORed, which is what Using_Filtering
// documents, so the map's iteration order cannot affect the answer. A name substrate does
// not evaluate is ignored rather than refused; one rule for an unrecognized filter name
// is #687's subject, not this function's.
//
// A filter naming no values matches nothing (#686). AWS documents no rule for that shape
// — Using_Filtering says only "You can't specify a filter value of null" — so this is
// substrate's reading, taken from ec2InstanceMatchesFilter and describeVolumes, which
// both answer that way. The any-value question is what tag-key spells, and this function
// answers it under that name.
func ec2ImageMatchesFilters(img EC2Image, filters map[string][]string) bool {
	for name, vals := range filters {
		matched := false
		switch {
		case strings.HasPrefix(name, "tag:"):
			key := strings.TrimPrefix(name, "tag:")
			for _, t := range img.Tags {
				if t.Key == key && ec2FilterAccepts(vals, t.Value) {
					matched = true
					break
				}
			}
		case name == "tag-key":
			for _, t := range img.Tags {
				if ec2FilterAccepts(vals, t.Key) {
					matched = true
					break
				}
			}
		case name == "block-device-mapping.snapshot-id":
			// Every snapshot the mapping names, not just the root device's. An AMI
			// registered from AWS's Example 3 renders two snapshots, and a filter that
			// consulted only the first would report no AMI for a snapshot DescribeImages
			// had just rendered — a contradiction between two answers about one record
			// (#711).
			for _, id := range ec2ImageSnapshotIDs(img) {
				if ec2FilterAccepts(vals, id) {
					matched = true
					break
				}
			}
		case name == "image-id":
			matched = ec2FilterAccepts(vals, img.ImageID)

		// The scalar members, each compared against the value the response renders, so a
		// filter and the answer it narrows cannot disagree (#750).
		//
		// is-public is spelled as the boolean AWS documents rather than as Go's %t by
		// accident: the filter's values are "true" and "false" and nothing else, so
		// formatting it any other way would silently answer no.
		//
		// owner-id reads AccountID, which is empty for a bundled public AMI — so
		// owner-id=<the caller's account> excludes the bundled images, which is the same
		// distinction imageOwnerId's omitted element reports. A caller wanting those asks
		// for owner-alias=amazon.
		case name == "architecture":
			matched = ec2FilterAccepts(vals, img.Architecture)
		case name == "description":
			matched = ec2FilterAccepts(vals, img.Description)
		case name == "hypervisor":
			matched = ec2FilterAccepts(vals, img.Hypervisor)
		case name == "image-type":
			matched = ec2FilterAccepts(vals, img.ImageType)
		case name == "is-public":
			matched = ec2FilterAccepts(vals, strconv.FormatBool(img.Public))
		case name == "name":
			matched = ec2FilterAccepts(vals, img.Name)
		case name == "owner-alias":
			matched = ec2FilterAccepts(vals, img.OwnerAlias)
		case name == "owner-id":
			matched = ec2FilterAccepts(vals, img.AccountID)
		case name == "platform":
			matched = ec2FilterAccepts(vals, img.Platform)
		case name == "public-ssm-parameter-name":
			matched = ec2FilterAccepts(vals, img.PublicSsmParameterName)
		case name == "root-device-name":
			matched = ec2FilterAccepts(vals, img.RootDeviceName)
		case name == "root-device-type":
			matched = ec2FilterAccepts(vals, img.RootDeviceType)
		case name == "state":
			matched = ec2FilterAccepts(vals, img.State)
		case name == "virtualization-type":
			matched = ec2FilterAccepts(vals, img.VirtualizationType)
		default:
			continue
		}
		if !matched {
			return false
		}
	}
	return true
}

// ec2RootMappingSnapshot returns the snapshot backing the root device among mappings, or ""
// if none of them names one.
//
// rootDevice is the request's RootDeviceName, which AWS's own RegisterImage examples send
// beside the mapping that implements it ("&RootDeviceName=/dev/sda1
// &BlockDeviceMapping.1.DeviceName=/dev/sda1"). When it names one of the mappings, that
// mapping's snapshot is the answer; otherwise the first mapping naming a snapshot is, which
// is what AWS's examples put first.
//
// RootDeviceName is read rather than [ec2IsRootDevice] guessed at, because this is the one
// place a caller states which device is root, and guessing would give the wrong answer for
// an AMI whose root device is neither /dev/sda1 nor /dev/xvda — the limit
// ec2_block_devices.go's device-name constants already document for paths that have nothing
// to read.
//
// Which mapping wins is load-bearing, not bookkeeping: [EC2Image.SnapshotID] is what
// DeleteSnapshot's in-use rule consults, and AWS scopes that rule to "a snapshot of the root
// device of an EBS volume used by a registered AMI" (#710). Picking the wrong mapping would
// protect the wrong snapshot and leave the root device's deletable.
func ec2RootMappingSnapshot(mappings []EC2BlockDeviceMapping, rootDevice string) string {
	if rootDevice != "" {
		for _, bdm := range mappings {
			if bdm.DeviceName == rootDevice && bdm.SnapshotID != "" {
				return bdm.SnapshotID
			}
		}
	}
	for _, bdm := range mappings {
		if bdm.SnapshotID != "" {
			return bdm.SnapshotID
		}
	}
	return ""
}

// ec2ImageSnapshotIDs returns every snapshot the AMI references, the root device's first.
//
// Both members are read because they answer different questions and an AMI can have either:
// [EC2Image.SnapshotID] is the only one a pre-#711 record or a CreateImage-minted AMI has,
// and [EC2Image.BlockDeviceMappings] is the only one that has an AMI's non-root volumes.
// The root snapshot is skipped when a mapping repeats it, so the common case — one mapping,
// which is the root — yields one ID rather than the same ID twice.
func ec2ImageSnapshotIDs(img EC2Image) []string {
	var out []string
	if img.SnapshotID != "" {
		out = append(out, img.SnapshotID)
	}
	for _, bdm := range img.BlockDeviceMappings {
		if bdm.SnapshotID != "" && bdm.SnapshotID != img.SnapshotID {
			out = append(out, bdm.SnapshotID)
		}
	}
	return out
}

// deregisterImage removes an AMI from state.
func (p *EC2Plugin) deregisterImage(reqCtx *RequestContext, req *AWSRequest) (*AWSResponse, error) {
	imageID := req.Params["ImageId"]
	if imageID == "" {
		return nil, &AWSError{Code: "InvalidParameterValue", Message: "ImageId is required", HTTPStatus: http.StatusBadRequest}
	}
	key := ec2ImageStateKey(reqCtx.AccountID, reqCtx.Region, imageID)
	if err := p.state.Delete(context.Background(), ec2Namespace, key); err != nil {
		return nil, fmt.Errorf("ec2 deregisterImage delete: %w", err)
	}
	type response struct {
		XMLName xml.Name `xml:"DeregisterImageResponse"`
		XMLNS   string   `xml:"xmlns,attr"`
		Return  bool     `xml:"return"`
	}
	return ec2XMLResponse(http.StatusOK, response{
		XMLNS:  "http://ec2.amazonaws.com/doc/2016-11-15/",
		Return: true,
	})
}

// ec2ImageUsingSnapshot reports the AMI whose *root device* snapshot is snapshotID, or "" if
// no AMI has one. An AMI that names it in some other mapping entry is not reported, for the
// reason [EC2Plugin.deleteSnapshot] gives — AWS scopes the refusal to the root device.
//
// The answer must be stable, because it reaches the caller inside a refusal message:
// [StateManager.List] returns keys in map order, and an AMI registered against an existing
// snapshot shares it with the AMI that minted it (#328), so two images can name the same
// snapshot. Sorting the keys and reporting the first makes the message the same on every
// run and on replay, rather than whichever image the map happened to yield.
//
// A record that will not read is skipped for the reason [EC2Plugin.ec2SnapshotResolver]
// gives — but note the direction of the consequence here: a skipped image is one this
// function does not report, so an unreadable record permits a deletion rather than
// refusing one.
func (p *EC2Plugin) ec2ImageUsingSnapshot(reqCtx *RequestContext, snapshotID string) (string, error) {
	keys, err := p.state.List(context.Background(), ec2Namespace,
		"image:"+reqCtx.AccountID+"/"+reqCtx.Region+"/")
	if err != nil {
		return "", fmt.Errorf("ec2 deleteSnapshot list images: %w", err)
	}
	sort.Strings(keys)
	for _, k := range keys {
		data, getErr := p.state.Get(context.Background(), ec2Namespace, k)
		if getErr != nil || data == nil {
			continue
		}
		var img EC2Image
		if json.Unmarshal(data, &img) != nil {
			continue
		}
		if img.SnapshotID == snapshotID {
			return img.ImageID, nil
		}
	}
	return "", nil
}

// --- Availability Zone operations ---

// ec2SeededZones reports the region's zones, name and ID both, in a stable order.
//
// One derivation, because two would drift: DescribeAvailabilityZones renders these and
// CreateVolume resolves an AvailabilityZoneId through them, so a zone ID a caller read out
// of one operation is a zone ID the other accepts. The ID follows AWS's shape —
// "use1-az1" for us-east-1a — from [azRegionAbbrev] and the zone's position in
// [ec2SeededAZSuffixes]. Real zone IDs are per-account shuffled and substrate's are not;
// docs/reference/ec2.md says so.
func ec2SeededZones(region string) []ec2AvailabilityZoneItem {
	abbrev := azRegionAbbrev(region)
	zones := make([]ec2AvailabilityZoneItem, 0, len(ec2SeededAZSuffixes))
	for i, suffix := range ec2SeededAZSuffixes {
		zones = append(zones, ec2AvailabilityZoneItem{
			ZoneName:   region + suffix,
			State:      "available",
			RegionName: region,
			ZoneID:     abbrev + "-az" + strconv.Itoa(i+1),
		})
	}
	return zones
}

// describeAvailabilityZones reports the region's seeded zones.
//
// Every documented selector is honored: ZoneName.N, ZoneId.N and Filter.N (#695).
//
// AllRegions stays unread, and is inert rather than unimplemented: it asks for zones in
// regions the account has *not* opted into, and every region substrate seeds is
// opt-in-not-required, so the flag cannot change the answer. Stated in docs/reference/ec2.md.
func (p *EC2Plugin) describeAvailabilityZones(reqCtx *RequestContext, req *AWSRequest) (*AWSResponse, error) {
	names := extractIndexedParams(req.Params, "ZoneName")
	zoneIDs := extractIndexedParams(req.Params, "ZoneId")
	if err := ec2AvailabilityZoneFilterSpec().check(req.Params); err != nil {
		return nil, err
	}
	filters := extractEC2Filters(req.Params)
	type response struct {
		XMLName           xml.Name                  `xml:"DescribeAvailabilityZonesResponse"`
		XMLNS             string                    `xml:"xmlns,attr"`
		AvailabilityZones []ec2AvailabilityZoneItem `xml:"availabilityZoneInfo>item"`
	}
	resp := response{XMLNS: "http://ec2.amazonaws.com/doc/2016-11-15/"}
	for _, az := range ec2SeededZones(reqCtx.Region) {
		if !ec2SelectedByEither(names, az.ZoneName, zoneIDs, az.ZoneID) {
			continue
		}
		if !ec2AvailabilityZoneMatchesFilters(az, filters) {
			continue
		}
		resp.AvailabilityZones = append(resp.AvailabilityZones, az)
	}
	return ec2XMLResponse(http.StatusOK, resp)
}

// ec2PlacementGroupXML is AWS's placementGroup element, shared by CreatePlacementGroup and
// DescribePlacementGroups so the two cannot render a group differently.
//
// tagSet carries omitempty: AWS's own CreatePlacementGroup Example 2 — a group created with
// no TagSpecification — renders no tagSet element at all, where Example 1 renders one.
type ec2PlacementGroupXML struct {
	GroupName string        `xml:"groupName"`
	GroupID   string        `xml:"groupId"`
	GroupARN  string        `xml:"groupArn"`
	Strategy  string        `xml:"strategy"`
	State     string        `xml:"state"`
	Tags      *ec2TagSetXML `xml:"tagSet,omitempty"`
}

// ec2PlacementGroupSummary renders a placement group as AWS's placementGroup element.
//
// groupArn is rendered because the group-arn filter selects on it (#695): a filter
// over a value the response never showed would leave a caller unable to read back what it
// matched. The string comes from [ec2PlacementGroupARN], the one spelling the filter also uses.
func ec2PlacementGroupSummary(pg EC2PlacementGroup) ec2PlacementGroupXML {
	return ec2PlacementGroupXML{
		GroupName: pg.GroupName,
		GroupID:   pg.GroupID,
		GroupARN:  ec2PlacementGroupARN(pg.AccountID, pg.Region, pg.GroupName),
		Strategy:  pg.Strategy,
		State:     pg.State,
		Tags:      ec2TagSet(pg.Tags),
	}
}

// createPlacementGroup creates an EC2 placement group (#344). A repeat create of
// an existing name returns InvalidPlacementGroup.Duplicate.
//
// TagSpecification.N with ResourceType=placement-group is read here (#708), so
// DescribePlacementGroups and DescribeTags report the tags a group was created with;
// CreateTags reaches a group through its pg- arm.
func (p *EC2Plugin) createPlacementGroup(reqCtx *RequestContext, req *AWSRequest) (*AWSResponse, error) {
	name := req.Params["GroupName"]
	if name == "" {
		return nil, &AWSError{Code: "MissingParameter", Message: "GroupName is required", HTTPStatus: http.StatusBadRequest}
	}
	strategy := req.Params["Strategy"]
	if strategy == "" {
		strategy = "cluster"
	}
	tags := ec2TagSpecificationTags(req.Params, "", "placement-group")
	if awsErr := ec2CheckTagRules(tags); awsErr != nil {
		return nil, awsErr
	}
	if awsErr := ec2CheckTagLimit(nil, tags); awsErr != nil {
		return nil, awsErr
	}

	key := ec2PlacementGroupStateKey(reqCtx.AccountID, reqCtx.Region, name)
	if existing, _ := p.state.Get(context.Background(), ec2Namespace, key); existing != nil {
		return nil, &AWSError{Code: "InvalidPlacementGroup.Duplicate", Message: "The placement group '" + name + "' already exists.", HTTPStatus: http.StatusBadRequest}
	}

	pg := EC2PlacementGroup{
		GroupName: name,
		GroupID:   generatePlacementGroupID(reqCtx.IDs),
		Strategy:  strategy,
		State:     "available",
		Tags:      tags,
		AccountID: reqCtx.AccountID,
		Region:    reqCtx.Region,
	}
	data, err := json.Marshal(pg)
	if err != nil {
		return nil, fmt.Errorf("ec2 createPlacementGroup marshal: %w", err)
	}
	if err := p.state.Put(context.Background(), ec2Namespace, key, data); err != nil {
		return nil, fmt.Errorf("ec2 createPlacementGroup put: %w", err)
	}

	type response struct {
		XMLName        xml.Name             `xml:"CreatePlacementGroupResponse"`
		XMLNS          string               `xml:"xmlns,attr"`
		PlacementGroup ec2PlacementGroupXML `xml:"placementGroup"`
	}
	return ec2XMLResponse(http.StatusOK, response{
		XMLNS:          "http://ec2.amazonaws.com/doc/2016-11-15/",
		PlacementGroup: ec2PlacementGroupSummary(pg),
	})
}

// describePlacementGroups lists placement groups, optionally filtered by
// GroupName.N parameters (#344).
// describePlacementGroups reports the region's placement groups.
//
// Selects on GroupName.N, GroupId.N and Filter.N (#695). GroupId.N is matched by membership
// rather than through [newEC2IDFilter]
// because #708 left the ID-vs-name question this operation raises deliberately open — the ARN
// is by name, and no group-id filter exists — so refusing a malformed pg- form here would
// settle by accident what that PR recorded as underdetermined.
func (p *EC2Plugin) describePlacementGroups(reqCtx *RequestContext, req *AWSRequest) (*AWSResponse, error) {
	names := extractIndexedParams(req.Params, "GroupName")
	groupIDs := extractIndexedParams(req.Params, "GroupId")
	if err := ec2PlacementGroupFilterSpec().check(req.Params); err != nil {
		return nil, err
	}
	filters := extractEC2Filters(req.Params)
	allKeys, err := p.state.List(context.Background(), ec2Namespace,
		ec2StatePrefix("placement_group", reqCtx.AccountID, reqCtx.Region))
	if err != nil {
		return nil, fmt.Errorf("ec2 describePlacementGroups list: %w", err)
	}

	type response struct {
		XMLName xml.Name               `xml:"DescribePlacementGroupsResponse"`
		XMLNS   string                 `xml:"xmlns,attr"`
		Groups  []ec2PlacementGroupXML `xml:"placementGroupSet>item"`
	}

	resp := response{XMLNS: "http://ec2.amazonaws.com/doc/2016-11-15/"}
	for _, k := range allKeys {
		data, getErr := p.state.Get(context.Background(), ec2Namespace, k)
		if getErr != nil || data == nil {
			continue
		}
		var pg EC2PlacementGroup
		if json.Unmarshal(data, &pg) != nil {
			continue
		}
		if !ec2SelectedByEither(names, pg.GroupName, groupIDs, pg.GroupID) {
			continue
		}
		if !ec2PlacementGroupMatchesFilters(pg, filters) {
			continue
		}
		resp.Groups = append(resp.Groups, ec2PlacementGroupSummary(pg))
	}
	return ec2XMLResponse(http.StatusOK, resp)
}

// deletePlacementGroup removes a placement group by name (#344). Deleting an
// unknown group returns InvalidPlacementGroup.Unknown.
//
// A group holding an instance not yet terminated is refused with InvalidPlacementGroup.InUse
// (#1193), per the page's "You must terminate all instances in the placement group before you can
// delete the placement group"; see [EC2Plugin.placementGroupInUse]. The page's second
// precondition — "You cannot delete a placement group that is a parent of a cluster placement
// group" — is declined: substrate models no parent/child relation between placement groups, so
// no group can be such a parent.
func (p *EC2Plugin) deletePlacementGroup(reqCtx *RequestContext, req *AWSRequest) (*AWSResponse, error) {
	name := req.Params["GroupName"]
	if name == "" {
		return nil, wireRequireMember("ec2", "DeletePlacementGroup", req, "GroupName", ec2MissingParameter("GroupName"))
	}
	key := ec2PlacementGroupStateKey(reqCtx.AccountID, reqCtx.Region, name)
	data, err := p.state.Get(context.Background(), ec2Namespace, key)
	if err != nil {
		return nil, fmt.Errorf("ec2 deletePlacementGroup get: %w", err)
	}
	if data == nil {
		return nil, ec2UnknownPlacementGroupError(name)
	}
	var pg EC2PlacementGroup
	if err := json.Unmarshal(data, &pg); err != nil {
		return nil, fmt.Errorf("ec2 deletePlacementGroup unmarshal: %w", err)
	}
	inUse, err := p.placementGroupInUse(reqCtx, pg)
	if err != nil {
		return nil, err
	}
	if inUse {
		return nil, ec2PlacementGroupInUseError()
	}
	if err := p.state.Delete(context.Background(), ec2Namespace, key); err != nil {
		return nil, fmt.Errorf("ec2 deletePlacementGroup delete: %w", err)
	}
	type response struct {
		XMLName xml.Name `xml:"DeletePlacementGroupResponse"`
		XMLNS   string   `xml:"xmlns,attr"`
		Return  bool     `xml:"return"`
	}
	return ec2XMLResponse(http.StatusOK, response{XMLNS: "http://ec2.amazonaws.com/doc/2016-11-15/", Return: true})
}

// azCompassWords are the direction words an AWS region code's middle segment is built from.
//
// Only the simple words are listed, deliberately: a compound like "southeast" is *two* words
// and contributes two letters, so it must decompose rather than match whole. That is what
// AWS's table shows — ap-southeast-2 is apse2 and ap-northeast-1 is apne1, where matching
// "southeast" as one word would give apse2's neighbor aps2. None of the five is a prefix of
// another, so a greedy left-to-right walk is unambiguous.
var azCompassWords = []string{"north", "south", "east", "west", "central"}

// azRegionAbbrev returns the AZ-ID prefix for a region: "us-east-1" → "use1",
// "eu-west-2" → "euw2", "ap-southeast-2" → "apse2".
//
// The shape matters because CreateVolume accepts an AvailabilityZoneId, so a consumer whose
// fixture carries the real "use1-az1" must find the zone by that name (#712).
//
// AWS states the rule in the AZ-ID reference — "An AZ ID consists of the first three letters
// of the Region code, followed by the number at the end of the Region code, followed by -az,
// followed by a number" — but its own table refutes the "three letters" part for the compound
// directions: ap-southeast-2 is apse2, not aps2, and ap-northeast-1 is apne1. The published
// table is authoritative over the sentence summarizing it, so the derivation here is one
// letter per compass word, which reproduces every row of that table.
//
// What substrate does *not* model is the mapping's per-account shuffle. AWS: "we
// independently map Availability Zones to codes for each AWS account", so real us-east-1a is
// use1-az1 in one account and use1-az3 in another. Substrate maps zone a to -az1 always,
// because a deterministic emulator cannot have a per-account secret and a test asserting a
// pairing must be able to pass. docs/reference/ec2.md says so.
func azRegionAbbrev(region string) string {
	parts := strings.SplitN(region, "-", 2)
	if len(parts) < 2 {
		return region
	}
	middle, number := parts[1], ""
	if i := strings.LastIndex(middle, "-"); i >= 0 {
		middle, number = middle[:i], middle[i+1:]
	}
	var sb strings.Builder
	sb.WriteString(parts[0])
	for middle != "" {
		word := ""
		for _, w := range azCompassWords {
			if strings.HasPrefix(middle, w) {
				word = w
				break
			}
		}
		if word == "" {
			// An unrecognized middle segment contributes its first letter, which is what
			// AWS's three-letter sentence would give and the best available guess. A
			// non-letter contributes nothing, so a Local Zone code substrate does not seed
			// (us-west-2-lax-1) yields "usw1" rather than "usw-1".
			if c := middle[0]; (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') {
				sb.WriteByte(c)
			}
			break
		}
		sb.WriteByte(word[0])
		middle = middle[len(word):]
	}
	sb.WriteString(number)
	return sb.String()
}

// --- Subnet/VPC attribute operations ---

func (p *EC2Plugin) modifySubnetAttribute(reqCtx *RequestContext, req *AWSRequest) (*AWSResponse, error) {
	subnetID := req.Params["SubnetId"]
	key := "subnet:" + reqCtx.AccountID + "/" + reqCtx.Region + "/" + subnetID
	data, err := p.state.Get(context.Background(), ec2Namespace, key)
	if err != nil {
		return nil, fmt.Errorf("ec2 modifySubnetAttribute get: %w", err)
	}
	if reqErr := ec2RequireNamedResource(ec2SubnetIDKind, "SubnetId", subnetID, data != nil); reqErr != nil {
		return nil, reqErr
	}
	var subnet EC2Subnet
	if unmarshalErr := json.Unmarshal(data, &subnet); unmarshalErr != nil {
		return nil, fmt.Errorf("ec2 modifySubnetAttribute unmarshal: %w", unmarshalErr)
	}
	// The published spelling, as API_ModifySubnetAttribute's Example 1 sends it:
	// MapPublicIpOnLaunch.Value=true, which is what every SDK sends (#1151).
	if v, ok := req.Params["MapPublicIpOnLaunch.Value"]; ok {
		subnet.MapPublicIPOnLaunch = v == "true"
	}
	newData, err := json.Marshal(subnet)
	if err != nil {
		return nil, fmt.Errorf("ec2 modifySubnetAttribute marshal: %w", err)
	}
	if err := p.state.Put(context.Background(), ec2Namespace, key, newData); err != nil {
		return nil, fmt.Errorf("ec2 modifySubnetAttribute put: %w", err)
	}
	type response struct {
		XMLName xml.Name `xml:"ModifySubnetAttributeResponse"`
		XMLNS   string   `xml:"xmlns,attr"`
		Return  bool     `xml:"return"`
	}
	return ec2XMLResponse(http.StatusOK, response{XMLNS: "http://ec2.amazonaws.com/doc/2016-11-15/", Return: true})
}

// ec2VPCAttributeParams are ModifyVpcAttribute's three attributes, each with the camelCase name
// EC2 uses for it in the refusal [ec2CheckVPCAttributeRequest] answers, in the order that refusal
// was observed to list them.
var ec2VPCAttributeParams = []struct{ param, name string }{
	{"EnableDnsSupport.Value", "enableDnsSupport"},
	{"EnableDnsHostnames.Value", "enableDnsHostnames"},
	{"EnableNetworkAddressUsageMetrics.Value", "enableNetworkAddressUsageMetrics"},
}

// ec2CheckVPCAttributeRequest enforces API_ModifyVpcAttribute's two rules before anything is
// written (#1554).
//
//   - One attribute per request. The page: "You cannot modify the DNS resolution and DNS
//     hostnames attributes in the same request. Use separate requests for each attribute." EC2
//     answers a request naming two with InvalidParameterCombination / "Fields for multiple
//     attribute types specified: enableDnsSupport, enableDnsHostnames" (aws/aws-sdk-go#415, an
//     SDK capture). The message names attribute *types* generically, so substrate applies the
//     rule to EnableNetworkAddressUsageMetrics too, which is its reading of that message rather
//     than a published sentence. A request naming none is the same code, whose client-error
//     table gloss covers "a missing parameter"; that message is substrate's own.
//   - "You can only enable DNS hostnames if you've enabled DNS support." Enabling hostnames on a
//     VPC whose DNS support is off is InvalidParameterValue, with that sentence as the message.
//     No operation-specific code is published, so the code is the client-error table's, and the
//     choice is substrate's reading.
func ec2CheckVPCAttributeRequest(params map[string]string, vpc EC2VPC) *AWSError {
	var named []string
	for _, a := range ec2VPCAttributeParams {
		if _, ok := params[a.param]; ok {
			named = append(named, a.name)
		}
	}
	switch {
	case len(named) == 0:
		return &AWSError{
			Code: "InvalidParameterCombination",
			Message: "The request must contain exactly one of the parameters EnableDnsSupport, " +
				"EnableDnsHostnames or EnableNetworkAddressUsageMetrics",
			HTTPStatus: http.StatusBadRequest,
		}
	case len(named) > 1:
		return &AWSError{
			Code:       "InvalidParameterCombination",
			Message:    "Fields for multiple attribute types specified: " + strings.Join(named, ", "),
			HTTPStatus: http.StatusBadRequest,
		}
	}
	if params["EnableDnsHostnames.Value"] == "true" && !vpc.EnableDNSSupport {
		return &AWSError{
			Code:       "InvalidParameterValue",
			Message:    "You can only enable DNS hostnames if you've enabled DNS support.",
			HTTPStatus: http.StatusBadRequest,
		}
	}
	return nil
}

func (p *EC2Plugin) modifyVpcAttribute(reqCtx *RequestContext, req *AWSRequest) (*AWSResponse, error) {
	vpcID := req.Params["VpcId"]
	key := "vpc:" + reqCtx.AccountID + "/" + reqCtx.Region + "/" + vpcID
	// The VPC record's read-modify-write holds the lock AssociateDhcpOptions and a VPC's tag
	// writes hold, so none of them overwrites another's change (#1614).
	p.sgMu.Lock()
	defer p.sgMu.Unlock()
	data, err := p.state.Get(context.Background(), ec2Namespace, key)
	if err != nil {
		return nil, fmt.Errorf("ec2 modifyVpcAttribute get: %w", err)
	}
	if reqErr := ec2RequireNamedResource(ec2VPCIDKind, "VpcId", vpcID, data != nil); reqErr != nil {
		return nil, reqErr
	}
	var vpc EC2VPC
	if unmarshalErr := json.Unmarshal(data, &vpc); unmarshalErr != nil {
		return nil, fmt.Errorf("ec2 modifyVpcAttribute unmarshal: %w", unmarshalErr)
	}
	// The published spellings, as API_ModifyVpcAttribute's example sends them
	// (EnableDnsHostnames.Value=false), which is what every SDK sends (#1151). Each is readable
	// back through DescribeVpcAttribute.
	if awsErr := ec2CheckVPCAttributeRequest(req.Params, vpc); awsErr != nil {
		return nil, awsErr
	}
	if v, ok := req.Params["EnableDnsSupport.Value"]; ok {
		vpc.EnableDNSSupport = v == "true"
	}
	if v, ok := req.Params["EnableDnsHostnames.Value"]; ok {
		vpc.EnableDNSHostnames = v == "true"
	}
	if v, ok := req.Params["EnableNetworkAddressUsageMetrics.Value"]; ok {
		vpc.EnableNetworkAddressUsageMetrics = v == "true"
	}
	newData, err := json.Marshal(vpc)
	if err != nil {
		return nil, fmt.Errorf("ec2 modifyVpcAttribute marshal: %w", err)
	}
	if err := p.state.Put(context.Background(), ec2Namespace, key, newData); err != nil {
		return nil, fmt.Errorf("ec2 modifyVpcAttribute put: %w", err)
	}
	type response struct {
		XMLName xml.Name `xml:"ModifyVpcAttributeResponse"`
		XMLNS   string   `xml:"xmlns,attr"`
		Return  bool     `xml:"return"`
	}
	return ec2XMLResponse(http.StatusOK, response{XMLNS: "http://ec2.amazonaws.com/doc/2016-11-15/", Return: true})
}

// --- Elastic IP operations ---

// allocateAddress allocates an Elastic IP address.
//
// Of the seven request parameters API_AllocateAddress publishes (#1191):
//
//   - Domain must be one of its Valid Values, vpc | standard, and defaults to vpc. Another
//     value is InvalidParameterValue.
//   - TagSpecification.N — "The tags to assign to the Elastic IP address" — is read for the
//     elastic-ip resource type (a specification naming another type is InvalidParameterValue),
//     checked by the tag rules and the tag limit before anything is written, and stored, so
//     DescribeAddresses reports it in tagSet and the Resource Groups Tagging API finds it.
//     AllocateAddress's own response publishes no tagSet.
//   - NetworkBorderGroup is echoed as supplied, and is the Region when absent. A group naming
//     no zone substrate seeds is not refused: AWS publishes no list to check it against beyond
//     DescribeAvailabilityZones, and substrate models no addressing per group.
//   - Address, the recovery of a previously released address ("To attempt to recover an Elastic
//     IP address that you released, specify it in this operation"), is refused, because
//     ReleaseAddress keeps no record of what it released and so no address is recoverable here.
//     A value that is not an IPv4 address is InvalidAddress.Malformed; one the account holds is
//     InvalidIPAddress.InUse; any other is InvalidAddress.NotFound. All three codes and glosses
//     are the client-error table's; choosing them for recovery is substrate's reading.
//   - PublicIpv4Pool, CustomerOwnedIpv4Pool and IpamPoolId are refused with
//     InvalidParameterValue, because substrate models no address pools and an address answered
//     from one would carry a pool ID that names nothing.
//
// A request naming none of the new parameters is answered exactly as before.
func (p *EC2Plugin) allocateAddress(reqCtx *RequestContext, req *AWSRequest) (*AWSResponse, error) {
	domain := req.Params["Domain"]
	if domain == "" {
		domain = "vpc"
	}
	if domain != "vpc" && domain != "standard" {
		return nil, &AWSError{
			Code:       "InvalidParameterValue",
			Message:    fmt.Sprintf("Domain %q is not one of vpc and standard", domain),
			HTTPStatus: http.StatusBadRequest,
		}
	}
	for _, pool := range []string{"PublicIpv4Pool", "CustomerOwnedIpv4Pool", "IpamPoolId"} {
		if req.Params[pool] != "" {
			return nil, &AWSError{
				Code:       "InvalidParameterValue",
				Message:    pool + " is not supported: substrate models no address pools",
				HTTPStatus: http.StatusBadRequest,
			}
		}
	}
	if address := req.Params["Address"]; address != "" {
		return nil, p.refuseAddressRecovery(reqCtx, address)
	}
	// The operation tags one resource type, so a specification naming another is refused rather
	// than skipped, as at every single-scope create; see [ec2CheckTagSpecificationTypes].
	if awsErr := ec2CheckTagSpecificationTypes(req.Params, "elastic-ip"); awsErr != nil {
		return nil, awsErr
	}
	tags := ec2LaunchTagsForResource(req.Params, "elastic-ip")
	if awsErr := ec2CheckTagRules(tags); awsErr != nil {
		return nil, awsErr
	}
	if awsErr := ec2CheckTagLimit(nil, tags); awsErr != nil {
		return nil, awsErr
	}
	borderGroup := req.Params["NetworkBorderGroup"]
	if borderGroup == "" {
		borderGroup = reqCtx.Region
	}
	allocationID := generateAllocationID(reqCtx.IDs)
	publicIP := generatePublicIP(allocationID)
	eip := EC2ElasticIP{
		AllocationID: allocationID,
		PublicIP:     publicIP,
		Domain:       domain,
		Tags:         tags,
		AccountID:    reqCtx.AccountID,
		Region:       reqCtx.Region,
	}
	data, err := json.Marshal(eip)
	if err != nil {
		return nil, fmt.Errorf("ec2 allocateAddress marshal: %w", err)
	}
	key := "eip:" + reqCtx.AccountID + "/" + reqCtx.Region + "/" + allocationID
	if err := p.state.Put(context.Background(), ec2Namespace, key, data); err != nil {
		return nil, fmt.Errorf("ec2 allocateAddress put: %w", err)
	}
	if err := p.appendToList(reqCtx.AccountID+"/"+reqCtx.Region, "eip_ids", allocationID); err != nil {
		return nil, err
	}
	type response struct {
		XMLName            xml.Name `xml:"AllocateAddressResponse"`
		XMLNS              string   `xml:"xmlns,attr"`
		PublicIP           string   `xml:"publicIp"`
		AllocationID       string   `xml:"allocationId"`
		Domain             string   `xml:"domain"`
		NetworkBorderGroup string   `xml:"networkBorderGroup"`
	}
	return ec2XMLResponse(http.StatusOK, response{
		XMLNS:              "http://ec2.amazonaws.com/doc/2016-11-15/",
		PublicIP:           publicIP,
		AllocationID:       allocationID,
		Domain:             domain,
		NetworkBorderGroup: borderGroup,
	})
}

// refuseAddressRecovery answers an AllocateAddress naming Address; see
// [EC2Plugin.allocateAddress] for why every recovery is refused. The messages are the
// client-error table's glosses for the three codes.
func (p *EC2Plugin) refuseAddressRecovery(reqCtx *RequestContext, address string) error {
	if ip := net.ParseIP(address); ip == nil || ip.To4() == nil {
		return &AWSError{
			Code:       "InvalidAddress.Malformed",
			Message:    "The specified IP address is not valid.",
			HTTPStatus: http.StatusBadRequest,
		}
	}
	held := false
	if err := ec2ScanRecords(context.Background(), p.state, "eip:"+reqCtx.AccountID+"/"+reqCtx.Region+"/",
		func(_ string, eip EC2ElasticIP) { held = held || eip.PublicIP == address }); err != nil {
		return fmt.Errorf("ec2 allocateAddress recovery: %w", err)
	}
	if held {
		return &AWSError{
			Code:       "InvalidIPAddress.InUse",
			Message:    "The specified IP address is already in use.",
			HTTPStatus: http.StatusBadRequest,
		}
	}
	return &AWSError{
		Code:       "InvalidAddress.NotFound",
		Message:    "The specified Elastic IP address that you are describing cannot be found.",
		HTTPStatus: http.StatusBadRequest,
	}
}

func (p *EC2Plugin) associateAddress(reqCtx *RequestContext, req *AWSRequest) (*AWSResponse, error) {
	allocationID := req.Params["AllocationId"]
	instanceID := req.Params["InstanceId"]
	networkInterfaceID := req.Params["NetworkInterfaceId"]

	key := "eip:" + reqCtx.AccountID + "/" + reqCtx.Region + "/" + allocationID
	data, err := p.state.Get(context.Background(), ec2Namespace, key)
	if err != nil {
		return nil, fmt.Errorf("ec2 associateAddress get: %w", err)
	}
	if reqErr := ec2RequireNamedResource(ec2AllocationIDKind, "AllocationId", allocationID, data != nil); reqErr != nil {
		return nil, reqErr
	}
	var eip EC2ElasticIP
	if unmarshalErr := json.Unmarshal(data, &eip); unmarshalErr != nil {
		return nil, fmt.Errorf("ec2 associateAddress unmarshal: %w", unmarshalErr)
	}

	assocID := generateEIPAssociationID(reqCtx.IDs)
	eip.AssociationID = assocID
	eip.InstanceID = instanceID
	eip.NetworkInterfaceID = networkInterfaceID

	// If associating with an instance, update the instance's public IP.
	if instanceID != "" {
		instKey := "instance:" + reqCtx.AccountID + "/" + reqCtx.Region + "/" + instanceID
		instData, instErr := p.state.Get(context.Background(), ec2Namespace, instKey)
		if instErr == nil && instData != nil {
			var inst EC2Instance
			if json.Unmarshal(instData, &inst) == nil {
				eip.PrivateIPAddress = inst.PrivateIPAddress
				inst.PublicIPAddress = eip.PublicIP
				inst.PublicDNSName = ec2PublicDNSName(eip.PublicIP, reqCtx.Region)
				newInstData, err := json.Marshal(inst)
				if err != nil {
					return nil, fmt.Errorf("ec2 associateAddress marshal: %w", err)
				}
				if err := p.state.Put(context.Background(), ec2Namespace, instKey, newInstData); err != nil {
					return nil, fmt.Errorf("ec2 associateAddress state.Put: %w", err)
				}
			}
		}
	}

	newData, err := json.Marshal(eip)
	if err != nil {
		return nil, fmt.Errorf("ec2 associateAddress marshal: %w", err)
	}
	if err := p.state.Put(context.Background(), ec2Namespace, key, newData); err != nil {
		return nil, fmt.Errorf("ec2 associateAddress put: %w", err)
	}

	type response struct {
		XMLName       xml.Name `xml:"AssociateAddressResponse"`
		XMLNS         string   `xml:"xmlns,attr"`
		AssociationID string   `xml:"associationId"`
		Return        bool     `xml:"return"`
	}
	return ec2XMLResponse(http.StatusOK, response{
		XMLNS:         "http://ec2.amazonaws.com/doc/2016-11-15/",
		AssociationID: assocID,
		Return:        true,
	})
}

func (p *EC2Plugin) disassociateAddress(reqCtx *RequestContext, req *AWSRequest) (*AWSResponse, error) {
	assocID := req.Params["AssociationId"]
	allKeys, err := p.state.List(context.Background(), ec2Namespace, "eip:"+reqCtx.AccountID+"/"+reqCtx.Region+"/")
	if err != nil {
		return nil, fmt.Errorf("ec2 disassociateAddress list: %w", err)
	}
	for _, k := range allKeys {
		data, getErr := p.state.Get(context.Background(), ec2Namespace, k)
		if getErr != nil || data == nil {
			continue
		}
		var eip EC2ElasticIP
		if json.Unmarshal(data, &eip) != nil || eip.AssociationID != assocID {
			continue
		}
		// Clear instance public IP if associated.
		if eip.InstanceID != "" {
			instKey := "instance:" + reqCtx.AccountID + "/" + reqCtx.Region + "/" + eip.InstanceID
			instData, instErr := p.state.Get(context.Background(), ec2Namespace, instKey)
			if instErr == nil && instData != nil {
				var inst EC2Instance
				if json.Unmarshal(instData, &inst) == nil {
					inst.PublicIPAddress = ""
					inst.PublicDNSName = ""
					newInstData, err := json.Marshal(inst)
					if err != nil {
						return nil, fmt.Errorf("ec2 disassociateAddress marshal: %w", err)
					}
					if err := p.state.Put(context.Background(), ec2Namespace, instKey, newInstData); err != nil {
						return nil, fmt.Errorf("ec2 disassociateAddress state.Put: %w", err)
					}
				}
			}
		}
		eip.AssociationID = ""
		eip.InstanceID = ""
		eip.NetworkInterfaceID = ""
		eip.PrivateIPAddress = ""
		newData, err := json.Marshal(eip)
		if err != nil {
			return nil, fmt.Errorf("ec2 disassociateAddress marshal: %w", err)
		}
		if err := p.state.Put(context.Background(), ec2Namespace, k, newData); err != nil {
			return nil, fmt.Errorf("ec2 disassociateAddress state.Put: %w", err)
		}
		break
	}
	type response struct {
		XMLName xml.Name `xml:"DisassociateAddressResponse"`
		XMLNS   string   `xml:"xmlns,attr"`
		Return  bool     `xml:"return"`
	}
	return ec2XMLResponse(http.StatusOK, response{XMLNS: "http://ec2.amazonaws.com/doc/2016-11-15/", Return: true})
}

func (p *EC2Plugin) releaseAddress(reqCtx *RequestContext, req *AWSRequest) (*AWSResponse, error) {
	allocationID := req.Params["AllocationId"]
	key := "eip:" + reqCtx.AccountID + "/" + reqCtx.Region + "/" + allocationID
	data, err := p.state.Get(context.Background(), ec2Namespace, key)
	if err != nil {
		return nil, fmt.Errorf("ec2 releaseAddress get: %w", err)
	}
	if reqErr := ec2RequireNamedResource(ec2AllocationIDKind, "AllocationId", allocationID, data != nil); reqErr != nil {
		return nil, reqErr
	}
	var eip EC2ElasticIP
	if unmarshalErr := json.Unmarshal(data, &eip); unmarshalErr != nil {
		return nil, fmt.Errorf("ec2 releaseAddress unmarshal: %w", unmarshalErr)
	}
	if eip.AssociationID != "" {
		return nil, &AWSError{Code: "InvalidIPAddress.InUse", Message: "The address is currently in use and cannot be released", HTTPStatus: http.StatusBadRequest}
	}
	if err := p.state.Delete(context.Background(), ec2Namespace, key); err != nil {
		return nil, fmt.Errorf("ec2 releaseAddress delete: %w", err)
	}
	type response struct {
		XMLName xml.Name `xml:"ReleaseAddressResponse"`
		XMLNS   string   `xml:"xmlns,attr"`
		Return  bool     `xml:"return"`
	}
	return ec2XMLResponse(http.StatusOK, response{XMLNS: "http://ec2.amazonaws.com/doc/2016-11-15/", Return: true})
}

// describeAddresses reports the region's Elastic IPs.
//
// Selects on AllocationId.N, PublicIp.N and Filter.N (#695). Unlike AllocationId.N, PublicIp.N
// goes through plain membership, because an
// address is not an EC2 ID and there is no InvalidAddress.Malformed form to check against.
//
// No pagination: this operation publishes no MaxResults or NextToken, so there is none to add.
func (p *EC2Plugin) describeAddresses(reqCtx *RequestContext, req *AWSRequest) (*AWSResponse, error) {
	allocationIDs := extractIndexedParams(req.Params, "AllocationId")
	filterIDs := newEC2IDFilter(allocationIDs, ec2AllocationIDKind)
	if err := filterIDs.validate(); err != nil {
		return nil, err
	}
	publicIPs := extractIndexedParams(req.Params, "PublicIp")
	if err := ec2AddressFilterSpec().check(req.Params); err != nil {
		return nil, err
	}
	filters := extractEC2Filters(req.Params)
	allKeys, err := p.state.List(context.Background(), ec2Namespace, "eip:"+reqCtx.AccountID+"/"+reqCtx.Region+"/")
	if err != nil {
		return nil, fmt.Errorf("ec2 describeAddresses list: %w", err)
	}
	// tagSet is omitted when the address carries none, following this page's samples —
	// none of which shows a tagSet on an untagged address. See [ec2TagSetXML] for why
	// omission needs the wrapper.
	type addressItem struct {
		AllocationID       string        `xml:"allocationId"`
		PublicIP           string        `xml:"publicIp"`
		AssociationID      string        `xml:"associationId,omitempty"`
		InstanceID         string        `xml:"instanceId,omitempty"`
		NetworkInterfaceID string        `xml:"networkInterfaceId,omitempty"`
		PrivateIPAddress   string        `xml:"privateIpAddress,omitempty"`
		Domain             string        `xml:"domain"`
		Tags               *ec2TagSetXML `xml:"tagSet,omitempty"`
	}
	type response struct {
		XMLName   xml.Name      `xml:"DescribeAddressesResponse"`
		XMLNS     string        `xml:"xmlns,attr"`
		Addresses []addressItem `xml:"addressesSet>item"`
	}
	resp := response{XMLNS: "http://ec2.amazonaws.com/doc/2016-11-15/"}
	for _, k := range allKeys {
		data, getErr := p.state.Get(context.Background(), ec2Namespace, k)
		if getErr != nil || data == nil {
			continue
		}
		var eip EC2ElasticIP
		if json.Unmarshal(data, &eip) != nil {
			continue
		}
		// AllocationId.N and PublicIp.N union, for the reason [ec2SelectedByEither]
		// records — written out here rather than delegating because
		// [ec2IDFilter.match] must be called for every address whatever selects it: it
		// is what records that a requested allocation ID resolved, and skipping it
		// would turn an address selected by its public IP into a NotFound for its own
		// allocation ID.
		selectedByID := len(allocationIDs) > 0 && filterIDs.match(eip.AllocationID)
		selectedByIP := len(publicIPs) > 0 && containsStr(publicIPs, eip.PublicIP)
		if (len(allocationIDs) > 0 || len(publicIPs) > 0) && !selectedByID && !selectedByIP {
			continue
		}
		if !ec2AddressMatchesFilters(eip, filters) {
			continue
		}
		resp.Addresses = append(resp.Addresses, addressItem{
			AllocationID:       eip.AllocationID,
			PublicIP:           eip.PublicIP,
			AssociationID:      eip.AssociationID,
			InstanceID:         eip.InstanceID,
			NetworkInterfaceID: eip.NetworkInterfaceID,
			PrivateIPAddress:   eip.PrivateIPAddress,
			Domain:             eip.Domain,
			Tags:               ec2TagSet(eip.Tags),
		})
	}
	if err := filterIDs.unresolved(); err != nil {
		return nil, err
	}
	return ec2XMLResponse(http.StatusOK, resp)
}

// --- NAT Gateway operations ---

// ec2NatAddrItem is one natGatewayAddressSet item. networkInterfaceId, which both published
// samples carry, is the gateway's requester-managed interface (ec2_requester_managed_eni.go).
type ec2NatAddrItem struct {
	NetworkInterfaceID string `xml:"networkInterfaceId,omitempty"`
	AllocationID       string `xml:"allocationId,omitempty"`
	PublicIP           string `xml:"publicIp,omitempty"`
	PrivateIP          string `xml:"privateIp"`
}

// ec2NatItem is the NatGateway element CreateNatGateway and DescribeNatGateways answer.
type ec2NatItem struct {
	NatGatewayID     string           `xml:"natGatewayId"`
	SubnetID         string           `xml:"subnetId"`
	VpcID            string           `xml:"vpcId"`
	State            string           `xml:"state"`
	FailureCode      string           `xml:"failureCode,omitempty"`
	FailureMessage   string           `xml:"failureMessage,omitempty"`
	ConnectivityType string           `xml:"connectivityType"`
	CreateTime       string           `xml:"createTime"`
	Addresses        []ec2NatAddrItem `xml:"natGatewayAddressSet>item"`
	// Tags are the gateway's tags, omitted when it carries none (#1736). The page's one sample is
	// a tagged gateway, and Terraform reads tags back from this describe.
	Tags *ec2TagSetXML `xml:"tagSet,omitempty"`
}

// ec2NatItemFor renders gw as the published NatGateway element, with the state an observation
// reported rather than the record's own.
func ec2NatItemFor(gw EC2NATGateway, observed ec2NatObservation) ec2NatItem {
	return ec2NatItem{
		NatGatewayID:     gw.NatGatewayID,
		SubnetID:         gw.SubnetID,
		VpcID:            gw.VPCID,
		State:            observed.State,
		FailureCode:      observed.FailureCode,
		FailureMessage:   observed.FailureMessage,
		ConnectivityType: gw.ConnectivityType,
		CreateTime:       gw.CreateTime,
		Addresses: []ec2NatAddrItem{{
			NetworkInterfaceID: ec2NatInterfaceID(gw),
			AllocationID:       gw.AllocationID,
			PublicIP:           gw.PublicIP,
			PrivateIP:          gw.PrivateIP,
		}},
		Tags: ec2TagSet(gw.Tags),
	}
}

// ec2NatClientTokenRecord is what a CreateNatGateway carrying a ClientToken records, so a retry
// with the same token answers the gateway it created rather than creating a second.
type ec2NatClientTokenRecord struct {
	NatGatewayID string `json:"natGatewayId"`
	Fingerprint  string `json:"fingerprint"`
}

// ec2NatClientTokenKey is the state key of a CreateNatGateway client token. Tokens are regional,
// as EC2's idempotency guide states ("Requests are idempotent in each Region").
func ec2NatClientTokenKey(accountID, region, token string) string {
	return "nat_token:" + accountID + "/" + region + "/" + token
}

// createNatGateway handles CreateNatGateway.
//
// # ClientToken
//
// CreateNatGateway is on EC2's list of actions that are "idempotent using a client token". A
// retry with the same token and the same parameters "succeeds without performing any further
// actions" and answers the gateway first created — with its current state, since "the result
// might contain updated information, such as the current creation status" — and a retry whose
// parameters differ is IdempotentParameterMismatch. The token is echoed as clientToken, which the
// page publishes as "only returned if a client token was provided in the request". A token over
// the published 64 ASCII characters is InvalidParameterValue, substrate's reading of the Common
// Error Types list: the page publishes no code for it.
//
// # AllocationId and PrivateIpAddress
//
// A named AllocationId that resolves to no Elastic IP is InvalidAllocationID.NotFound, from the
// Common Error Types list the page links to (#1188; substrate's reading, #671), so a public
// gateway is never built with no public IP. PrivateIpAddress is honored when given, through the
// subnet's address allocator (#1592), which refuses one outside the subnet's block or reserved
// with InvalidParameterValue and one already held with InvalidIPAddress.InUse; when absent the
// gateway takes the subnet's next free address.
func (p *EC2Plugin) createNatGateway(reqCtx *RequestContext, req *AWSRequest) (*AWSResponse, error) {
	subnetID := req.Params["SubnetId"]
	allocationID := req.Params["AllocationId"]
	connectivityType := req.Params["ConnectivityType"]
	if connectivityType == "" {
		connectivityType = "public"
	}
	clientToken := req.Params["ClientToken"]
	if !ec2ValidClientToken(clientToken) {
		return nil, &AWSError{
			Code:       "InvalidParameterValue",
			Message:    "Value (" + clientToken + ") for parameter ClientToken is invalid. A client token is at most 64 ASCII characters.",
			HTTPStatus: http.StatusBadRequest,
		}
	}
	fingerprint := ec2RequestFingerprint(req.Params)

	// Held from the client-token check through the address book's commit and the token's write,
	// as a launch holds it from its checks through its writes: a concurrent DeleteSubnet — which
	// holds it across its dependency check and delete — cannot remove the subnet this gateway is
	// being given an address in (#1592), and two concurrent creates with one token cannot both
	// find it unused and create two gateways.
	p.sgMu.Lock()
	defer p.sgMu.Unlock()
	if clientToken != "" {
		resp, found, err := p.natGatewayForClientToken(reqCtx, clientToken, fingerprint)
		if err != nil || found {
			return resp, err
		}
	}

	// Look up subnet to get VPCID.
	subnetKey := "subnet:" + reqCtx.AccountID + "/" + reqCtx.Region + "/" + subnetID
	subnetData, err := p.state.Get(context.Background(), ec2Namespace, subnetKey)
	if err != nil {
		return nil, fmt.Errorf("ec2 createNatGateway get subnet: %w", err)
	}
	if reqErr := ec2RequireNamedResource(ec2SubnetIDKind, "SubnetId", subnetID, subnetData != nil); reqErr != nil {
		return nil, reqErr
	}
	var subnet EC2Subnet
	if unmarshalErr := json.Unmarshal(subnetData, &subnet); unmarshalErr != nil {
		return nil, fmt.Errorf("ec2 createNatGateway unmarshal subnet: %w", unmarshalErr)
	}

	// For public NAT gateways, resolve the Elastic IP the request names.
	var eip *EC2ElasticIP
	if connectivityType == "public" && allocationID != "" {
		eipKey := "eip:" + reqCtx.AccountID + "/" + reqCtx.Region + "/" + allocationID
		eipData, eipErr := p.state.Get(context.Background(), ec2Namespace, eipKey)
		if eipErr != nil {
			return nil, fmt.Errorf("ec2 createNatGateway get elastic IP: %w", eipErr)
		}
		if reqErr := ec2RequireNamedResource(ec2AllocationIDKind, "AllocationId", allocationID, eipData != nil); reqErr != nil {
			return nil, reqErr
		}
		eip = &EC2ElasticIP{}
		if unmarshalErr := json.Unmarshal(eipData, eip); unmarshalErr != nil {
			return nil, fmt.Errorf("ec2 createNatGateway unmarshal elastic IP: %w", unmarshalErr)
		}
	}

	tags := ec2LaunchTagsForResource(req.Params, "natgateway")
	if awsErr := ec2CheckTagRules(tags); awsErr != nil {
		return nil, awsErr
	}
	if awsErr := ec2CheckTagLimit(nil, tags); awsErr != nil {
		return nil, awsErr
	}

	// The gateway's address comes from its subnet (#1592): the one PrivateIpAddress names, or the
	// subnet's next free one. See ec2_ip_alloc.go.
	addrTxn := p.beginAddrTxn(reqCtx)
	defer addrTxn.close()
	privateIP, err := addrTxn.allocate(subnet, req.Params["PrivateIpAddress"], "")
	if err != nil {
		return nil, err
	}

	natID := generateNATGatewayID(reqCtx.IDs)
	// The gateway's requester-managed interface holds the address (#1739). Its IDs come from the
	// interface side stream, after the gateway's own, so the main stream's draws — the gateway ID
	// and every later one — are the ones a recorded event log carries.
	interfaceIDs := reqCtx.IDs.Stream(ec2InterfaceStream)
	eniID := generateENIID(interfaceIDs)
	attachmentID := generateManagedAttachmentID(interfaceIDs)
	addrTxn.setHolder(subnetID, privateIP, eniID)

	gw := EC2NATGateway{
		NatGatewayID:       natID,
		SubnetID:           subnetID,
		VPCID:              subnet.VPCID,
		PrivateIP:          privateIP,
		NetworkInterfaceID: eniID,
		State:              "available",
		ConnectivityType:   connectivityType,
		CreateTime:         p.tc.Now().UTC().Format(time.RFC3339),
		AccountID:          reqCtx.AccountID,
		Region:             reqCtx.Region,
	}
	if eip != nil {
		gw.AllocationID = allocationID
		gw.PublicIP = eip.PublicIP
	}

	gw.Tags = tags

	data, marshalErr := json.Marshal(gw)
	if marshalErr != nil {
		return nil, fmt.Errorf("ec2 createNatGateway marshal: %w", marshalErr)
	}
	stateKey := "nat:" + reqCtx.AccountID + "/" + reqCtx.Region + "/" + natID
	if err := p.state.Put(context.Background(), ec2Namespace, stateKey, data); err != nil {
		return nil, fmt.Errorf("ec2 createNatGateway put: %w", err)
	}
	if err := p.appendToList(reqCtx.AccountID+"/"+reqCtx.Region, "nat_ids", natID); err != nil {
		return nil, err
	}
	if err := p.putNetworkInterface(context.Background(), ec2NatGatewayInterface(reqCtx, subnet, gw, attachmentID)); err != nil {
		return nil, fmt.Errorf("ec2 createNatGateway network interface: %w", err)
	}
	if err := addrTxn.commit(); err != nil {
		return nil, err
	}
	if clientToken != "" {
		tokenData, err := json.Marshal(ec2NatClientTokenRecord{NatGatewayID: natID, Fingerprint: fingerprint})
		if err != nil {
			return nil, fmt.Errorf("ec2 createNatGateway marshal client token: %w", err)
		}
		if err := p.state.Put(context.Background(), ec2Namespace, ec2NatClientTokenKey(reqCtx.AccountID, reqCtx.Region, clientToken), tokenData); err != nil {
			return nil, fmt.Errorf("ec2 createNatGateway put client token: %w", err)
		}
	}
	return p.natGatewayCreateResponse(gw, clientToken)
}

// natGatewayCreateResponse answers CreateNatGateway for gw. The state it reports is the one an
// observation would see now, peeked so the create spends nothing a describe was meant to.
func (p *EC2Plugin) natGatewayCreateResponse(gw EC2NATGateway, clientToken string) (*AWSResponse, error) {
	observed, err := p.peekNatGatewayState(gw)
	if err != nil {
		return nil, err
	}
	type response struct {
		XMLName     xml.Name   `xml:"CreateNatGatewayResponse"`
		XMLNS       string     `xml:"xmlns,attr"`
		ClientToken string     `xml:"clientToken,omitempty"`
		NatGateway  ec2NatItem `xml:"natGateway"`
	}
	return ec2XMLResponse(http.StatusOK, response{
		XMLNS:       "http://ec2.amazonaws.com/doc/2016-11-15/",
		ClientToken: clientToken,
		NatGateway:  ec2NatItemFor(gw, observed),
	})
}

// natGatewayForClientToken answers a CreateNatGateway retry: the original gateway when the token
// was seen with the same parameters, IdempotentParameterMismatch when it was seen with others, and
// found false when the token is new.
func (p *EC2Plugin) natGatewayForClientToken(reqCtx *RequestContext, token, fingerprint string) (resp *AWSResponse, found bool, err error) {
	data, err := p.state.Get(context.Background(), ec2Namespace, ec2NatClientTokenKey(reqCtx.AccountID, reqCtx.Region, token))
	if err != nil {
		return nil, false, fmt.Errorf("ec2 createNatGateway get client token: %w", err)
	}
	if data == nil {
		return nil, false, nil
	}
	var rec ec2NatClientTokenRecord
	if err := json.Unmarshal(data, &rec); err != nil {
		return nil, false, fmt.Errorf("ec2 createNatGateway unmarshal client token: %w", err)
	}
	if rec.Fingerprint != fingerprint {
		return nil, true, &AWSError{
			Code:       "IdempotentParameterMismatch",
			Message:    "The client token " + token + " was used with different parameters.",
			HTTPStatus: http.StatusBadRequest,
		}
	}
	gwData, err := p.state.Get(context.Background(), ec2Namespace, "nat:"+reqCtx.AccountID+"/"+reqCtx.Region+"/"+rec.NatGatewayID)
	if err != nil {
		return nil, false, fmt.Errorf("ec2 createNatGateway get gateway for client token: %w", err)
	}
	if gwData == nil {
		return nil, false, fmt.Errorf("ec2 createNatGateway: client token %s names gateway %s, which is not stored", token, rec.NatGatewayID)
	}
	var gw EC2NATGateway
	if err := json.Unmarshal(gwData, &gw); err != nil {
		return nil, false, fmt.Errorf("ec2 createNatGateway unmarshal gateway for client token: %w", err)
	}
	resp, err = p.natGatewayCreateResponse(gw, token)
	return resp, true, err
}

// ec2ValidClientToken reports whether token is within the published ClientToken constraint,
// "Maximum 64 ASCII characters". An absent token is valid.
func ec2ValidClientToken(token string) bool {
	if len(token) > 64 {
		return false
	}
	for i := 0; i < len(token); i++ {
		if token[i] > 0x7e || token[i] < 0x20 {
			return false
		}
	}
	return true
}

// ec2RequestFingerprint is a digest of the request's parameters, less the ones an idempotent retry
// may vary: the action and version, the token itself, DryRun, and query-string signing parameters.
// Two requests with the same fingerprint have "the same parameters" in EC2's idempotency rule.
func ec2RequestFingerprint(params map[string]string) string {
	keys := make([]string, 0, len(params))
	for k := range params {
		switch {
		case k == "Action", k == "Version", k == "ClientToken", k == "DryRun",
			k == "AWSAccessKeyId", k == "Signature", k == "SignatureMethod", k == "SignatureVersion",
			k == "Timestamp", k == "Expires", strings.HasPrefix(k, "X-Amz-"):
			continue
		}
		keys = append(keys, k)
	}
	slices.Sort(keys)
	h := sha256.New()
	for _, k := range keys {
		_, _ = fmt.Fprintf(h, "%d:%s=%d:%s;", len(k), k, len(params[k]), params[k]) // hash.Hash.Write never returns an error.
	}
	return hex.EncodeToString(h.Sum(nil))
}

// describeNatGateways reports the NAT gateways the account holds in the region, narrowed by
// NatGatewayId.N and by the filters [ec2NatGatewayFilterSpec] evaluates, one page at a time.
//
// It paginates (#1024): API_DescribeNatGateways publishes MaxResults with "Valid Range: Minimum
// value of 5. Maximum value of 1000." and NextToken. The rules
// are the shared ones, and the ceiling is the same thousand DescribeInternetGateways publishes
// rather than the hundred DescribeRouteTables does.
func (p *EC2Plugin) describeNatGateways(reqCtx *RequestContext, req *AWSRequest) (*AWSResponse, error) {
	natIDs := extractIndexedParams(req.Params, "NatGatewayId")
	if awsErr := ec2RefuseIDsWithMaxResults(req.Params, "NatGatewayId", natIDs); awsErr != nil {
		return nil, awsErr
	}
	maxResults, awsErr := ec2MaxResults(req.Params, ec2MinPublishedMaxResults, ec2MaxPublishedMaxResults1000)
	if awsErr != nil {
		return nil, awsErr
	}
	offset, awsErr := ec2NextTokenOffset(req.Params)
	if awsErr != nil {
		return nil, awsErr
	}
	filterIDs := newEC2IDFilter(natIDs, ec2NatGatewayIDKind)
	if err := filterIDs.validate(); err != nil {
		return nil, err
	}
	if err := ec2NatGatewayFilterSpec().check(req.Params); err != nil {
		return nil, err
	}
	filters := extractEC2Filters(req.Params)

	allKeys, err := p.state.List(context.Background(), ec2Namespace, "nat:"+reqCtx.AccountID+"/"+reqCtx.Region+"/")
	if err != nil {
		return nil, fmt.Errorf("ec2 describeNatGateways list: %w", err)
	}

	type response struct {
		XMLName     xml.Name     `xml:"DescribeNatGatewaysResponse"`
		XMLNS       string       `xml:"xmlns,attr"`
		NatGateways []ec2NatItem `xml:"natGatewaySet>item"`
		NextToken   string       `xml:"nextToken,omitempty"`
	}
	resp := response{XMLNS: "http://ec2.amazonaws.com/doc/2016-11-15/"}
	for _, k := range allKeys {
		data, getErr := p.state.Get(context.Background(), ec2Namespace, k)
		if getErr != nil || data == nil {
			continue
		}
		var gw EC2NATGateway
		if json.Unmarshal(data, &gw) != nil {
			continue
		}
		if !filterIDs.match(gw.NatGatewayID) {
			continue
		}
		// The observation is taken — and a seeded countdown advanced — before the filters run,
		// for the reason [EC2Plugin.describeSnapshots] records: a waiter that polls with a
		// `state` filter for `available` would otherwise never advance the countdown of a
		// gateway the filter excludes while it is pending (#1188).
		observed, obsErr := p.observeNatGatewayState(gw)
		if obsErr != nil {
			return nil, obsErr
		}
		if stateVals, ok := filters["state"]; ok && !ec2FilterAccepts(stateVals, observed.State) {
			continue
		}
		if !ec2NatGatewayMatchesFilters(gw, filters) {
			continue
		}
		resp.NatGateways = append(resp.NatGateways, ec2NatItemFor(gw, observed))
	}
	if err := filterIDs.unresolved(); err != nil {
		return nil, err
	}
	resp.NatGateways, resp.NextToken = ec2Page(resp.NatGateways, offset, maxResults)
	return ec2XMLResponse(http.StatusOK, resp)
}

func (p *EC2Plugin) deleteNatGateway(reqCtx *RequestContext, req *AWSRequest) (*AWSResponse, error) {
	natID := req.Params["NatGatewayId"]
	key := "nat:" + reqCtx.AccountID + "/" + reqCtx.Region + "/" + natID
	data, err := p.state.Get(context.Background(), ec2Namespace, key)
	if err != nil {
		return nil, fmt.Errorf("ec2 deleteNatGateway get: %w", err)
	}
	if reqErr := ec2RequireNamedResource(ec2NatGatewayIDKind, "NatGatewayId", natID, data != nil); reqErr != nil {
		return nil, reqErr
	}
	var gw EC2NATGateway
	if unmarshalErr := json.Unmarshal(data, &gw); unmarshalErr != nil {
		return nil, fmt.Errorf("ec2 deleteNatGateway unmarshal: %w", unmarshalErr)
	}
	// A deleted gateway no longer holds its address (#1592), and its requester-managed interface is
	// deleted with it (#1739). The address is held by the interface, or by the gateway itself in a
	// subnet whose address book an older build wrote.
	if gw.State != "deleted" {
		addrTxn := p.beginAddrTxn(reqCtx)
		eniID := ec2NatInterfaceID(gw)
		releaseErr := addrTxn.release(gw.SubnetID, []string{gw.PrivateIP}, gw.NatGatewayID, eniID)
		if releaseErr == nil && gw.NetworkInterfaceID != "" {
			if err := p.state.Delete(context.Background(), ec2Namespace, ec2ENIKey(reqCtx.AccountID, reqCtx.Region, eniID)); err != nil {
				releaseErr = fmt.Errorf("ec2 deleteNatGateway network interface: %w", err)
			}
		}
		if releaseErr == nil {
			releaseErr = addrTxn.commit()
		}
		addrTxn.close()
		if releaseErr != nil {
			return nil, releaseErr
		}
	}
	gw.State = "deleted"
	newData, err := json.Marshal(gw)
	if err != nil {
		return nil, fmt.Errorf("ec2 deleteNatGateway marshal: %w", err)
	}
	if err := p.state.Put(context.Background(), ec2Namespace, key, newData); err != nil {
		return nil, fmt.Errorf("ec2 deleteNatGateway put: %w", err)
	}
	// The record settles `deleted`; a seed's pendingObservations then report `deleting` first,
	// restarted here as the instance progression restarts on a state change (#1188).
	if err := ec2NatGatewayProgressions.reset(context.Background(), p.state, natID); err != nil {
		return nil, fmt.Errorf("ec2 deleteNatGateway reset progression: %w", err)
	}
	// API_DeleteNatGateway publishes natGatewayId alone (with requestId); a `state` element is
	// on no page, so none is answered.
	type response struct {
		XMLName      xml.Name `xml:"DeleteNatGatewayResponse"`
		XMLNS        string   `xml:"xmlns,attr"`
		NatGatewayID string   `xml:"natGatewayId"`
	}
	return ec2XMLResponse(http.StatusOK, response{
		XMLNS:        "http://ec2.amazonaws.com/doc/2016-11-15/",
		NatGatewayID: natID,
	})
}

// --- DescribeRegions ---------------------------------------------------------

// ec2SeededRegions is the list of regions the emulator reports as enabled.
var ec2SeededRegions = []struct {
	Name     string
	Endpoint string
}{
	{"us-east-1", "ec2.us-east-1.amazonaws.com"},
	{"us-west-2", "ec2.us-west-2.amazonaws.com"},
	{"eu-west-1", "ec2.eu-west-1.amazonaws.com"},
}

// describeRegions reports the seeded regions.
//
// All three filters this operation documents — endpoint, opt-in-status and region-name — are
// evaluated (#695).
//
// AllRegions is not read, and cannot change the answer: it asks for regions the account has
// not opted into, and every seeded region is opt-in-not-required. By the same token an
// opt-in-status filter naming opted-in or not-opted-in selects nothing, which is the honest
// answer rather than a gap.
func (p *EC2Plugin) describeRegions(_ *RequestContext, req *AWSRequest) (*AWSResponse, error) {
	// Build optional RegionName.N filter.
	wanted := map[string]bool{}
	for i := 1; ; i++ {
		v := req.Params[fmt.Sprintf("RegionName.%d", i)]
		if v == "" {
			break
		}
		wanted[v] = true
	}

	if err := ec2RegionFilterSpec().check(req.Params); err != nil {
		return nil, err
	}
	filters := extractEC2Filters(req.Params)

	type response struct {
		XMLName    xml.Name        `xml:"DescribeRegionsResponse"`
		XMLNS      string          `xml:"xmlns,attr"`
		RegionInfo []ec2RegionItem `xml:"regionInfo>item"`
	}

	resp := response{XMLNS: "http://ec2.amazonaws.com/doc/2016-11-15/"}
	for _, r := range ec2SeededRegions {
		if len(wanted) > 0 && !wanted[r.Name] {
			continue
		}
		item := ec2RegionItem{
			RegionName:     r.Name,
			RegionEndpoint: r.Endpoint,
			OptInStatus:    "opt-in-not-required",
		}
		if !ec2RegionMatchesFilters(item, filters) {
			continue
		}
		resp.RegionInfo = append(resp.RegionInfo, item)
	}
	return ec2XMLResponse(http.StatusOK, resp)
}

// --- DescribeInstanceTypes ---------------------------------------------------

// describeInstanceTypes answers from the seeded [ec2InstanceTypeCatalog].
//
// Filter.N is applied through [ec2InstanceTypeFilterSpec] and
// [ec2InstanceTypeMatchesFilters]: six of the fifty-six documented names are evaluated,
// the other fifty are accepted and inert, and an undocumented one is refused. That is
// what #695 settled, retiring the filter half of the concern #495 recorded — which was
// that applying the modellable handful and *silently dropping* the rest would repeat the
// narrowing defect #485 found on the offerings operation, and the evaluated/accepted split is
// the answer to it: an inert name constrains nothing and is listed as inert in
// docs/reference/ec2.md, rather than looking applied.
//
// InstanceType.N is honored, and unlike a filter it is an assertion that the types exist.
// IncludeUnsupportedInRegion is not read; the catalog is the same in every region.
//
// It paginates (#1024): API_DescribeInstanceTypes publishes MaxResults with "Valid Range:
// Minimum value of 5. Maximum value of 100." and NextToken, so a caller paging the catalog sees
// the pages it sees in production. The hundred is this page's own,
// shared only with DescribeRouteTables ([ec2MaxPublishedMaxResults100]).
//
// It gets **no** [ec2RefuseIDsWithMaxResults] call, for the reason
// [EC2Plugin.describeSpotPriceHistory] gives at greater length: the service-wide prohibition is
// published against "a list of IDs", and an instance type is not a resource ID. InstanceType.N is
// the only candidate here and it is a stronger parameter than the spot-price one — it asserts the
// types exist rather than filtering by them — but what it names are catalog members, not resources
// the account holds, so refusing the combination would extend a published rule to a parameter it
// does not name. The two are therefore read together, which
// TestEC2_CatalogPagination_TheTypeSelectorAndMaxResultsCoexist pins.
func (p *EC2Plugin) describeInstanceTypes(_ *RequestContext, req *AWSRequest) (*AWSResponse, error) {
	maxResults, awsErr := ec2MaxResults(req.Params, ec2MinPublishedMaxResults, ec2MaxPublishedMaxResults100)
	if awsErr != nil {
		return nil, awsErr
	}
	offset, awsErr := ec2NextTokenOffset(req.Params)
	if awsErr != nil {
		return nil, awsErr
	}
	requested := indexedParams(req.Params, "InstanceType.%d")
	if err := ec2CheckInstanceTypesExist(requested); err != nil {
		return nil, err
	}
	wanted := map[string]bool{}
	for _, t := range requested {
		wanted[t] = true
	}
	if err := ec2InstanceTypeFilterSpec().check(req.Params); err != nil {
		return nil, err
	}
	filters := extractEC2Filters(req.Params)

	type gpuInfoItem struct {
		Count int `xml:"gpus>item>count"`
	}
	// neuronInfo carries one neuronDevices item per accelerator *type*, the way gpuInfo
	// carries one gpus item, so a single count is the whole list for every catalog type.
	// Only count is rendered: NeuronDeviceInfo's name, coreInfo and memoryInfo, and
	// NeuronInfo's totalNeuronDeviceMemoryInMiB, publish no valid values and no example,
	// so substrate would be inventing them (#1029).
	type neuronInfoItem struct {
		Count int `xml:"neuronDevices>item>count"`
	}
	type processorInfo struct {
		SupportedArchitectures []string `xml:"supportedArchitectures>item"`
	}
	type memoryInfo struct {
		SizeInMiB int `xml:"sizeInMiB"`
	}
	type vcpuInfo struct {
		DefaultVCpus int `xml:"defaultVCpus"`
	}
	type usageClassItem struct {
		Value string `xml:",chardata"`
	}
	type instanceTypeItem struct {
		InstanceType          string           `xml:"instanceType"`
		CurrentGeneration     bool             `xml:"currentGeneration"`
		BurstablePerformance  bool             `xml:"burstablePerformanceSupported"`
		VCpuInfo              vcpuInfo         `xml:"vCpuInfo"`
		MemoryInfo            memoryInfo       `xml:"memoryInfo"`
		ProcessorInfo         processorInfo    `xml:"processorInfo"`
		SupportedUsageClasses []usageClassItem `xml:"supportedUsageClasses>item"`
		GpuInfo               *gpuInfoItem     `xml:"gpuInfo,omitempty"`
		NeuronInfo            *neuronInfoItem  `xml:"neuronInfo,omitempty"`
	}
	type response struct {
		XMLName       xml.Name           `xml:"DescribeInstanceTypesResponse"`
		XMLNS         string             `xml:"xmlns,attr"`
		InstanceTypes []instanceTypeItem `xml:"instanceTypeSet>item"`
		NextToken     string             `xml:"nextToken,omitempty"`
	}

	resp := response{XMLNS: "http://ec2.amazonaws.com/doc/2016-11-15/"}
	for _, info := range ec2InstanceTypeCatalog {
		if len(wanted) > 0 && !wanted[info.InstanceType] {
			continue
		}
		if !ec2InstanceTypeMatchesFilters(info, filters) {
			continue
		}
		item := instanceTypeItem{
			InstanceType: info.InstanceType,
			// Not a constant (#1028): the catalog derives it per family from AWS's
			// previous-generation table, so the three p3 sizes report false. The member
			// carries no omitempty for that reason — a false currentGeneration is an
			// answer, and dropping the element would make it indistinguishable from a
			// type substrate declined to classify.
			CurrentGeneration:    info.CurrentGeneration,
			BurstablePerformance: ec2BurstableFamily(info.InstanceType),
			VCpuInfo:             vcpuInfo{DefaultVCpus: info.VCpus},
			MemoryInfo:           memoryInfo{SizeInMiB: info.MemoryMiB},
			ProcessorInfo:        processorInfo{SupportedArchitectures: info.SupportedArchs},
		}
		for _, uc := range info.SupportedUsageClasses {
			item.SupportedUsageClasses = append(item.SupportedUsageClasses, usageClassItem{Value: uc})
		}
		if info.GPU > 0 {
			item.GpuInfo = &gpuInfoItem{Count: info.GPU}
		}
		// Never both: the catalog fills one count or the other, so a type that reports a
		// neuron device reports no gpuInfo and vice versa.
		if info.NeuronDevices > 0 {
			item.NeuronInfo = &neuronInfoItem{Count: info.NeuronDevices}
		}
		resp.InstanceTypes = append(resp.InstanceTypes, item)
	}
	// The offset is a position in the catalog slice, which is fixed order built once
	// ([buildEC2InstanceTypeCatalog]) rather than StateManager.List's — so unlike every other
	// converted describe, the same offset names the same type in a fresh account.
	resp.InstanceTypes, resp.NextToken = ec2Page(resp.InstanceTypes, offset, maxResults)
	return ec2XMLResponse(http.StatusOK, resp)
}

// --- DescribeInstanceTypeOfferings ------------------------------------------

// describeInstanceTypeOfferings lists the seeded catalog's types per location.
//
// The operation's filters are exactly two — its reference lists `instance-type` and
// `location` and no others — so both are applied and any other name is refused. Before
// #485 this read `wantedTypes` from an `InstanceType.N` parameter the operation does not
// have (the reference's parameters are `DryRun`, `Filter.N`, `LocationType`, `MaxResults`
// and `NextToken`; botocore rejects `InstanceTypes` outright), so the type filter was
// unreachable dead code and every query returned the whole catalog. The pattern had been
// copied from describeInstanceTypes, where the parameter does exist.
//
// An `instance-type` value matching nothing yields **zero offerings and HTTP 200**, not
// InvalidInstanceType. That is deliberately the opposite of DescribeInstanceTypes'
// InstanceType.N; see [ec2CheckInstanceTypesExist] for why, and #485 for the real-AWS
// diff of both.
//
// It paginates (#1024): API_DescribeInstanceTypeOfferings publishes MaxResults with "Valid
// Range: Minimum value of 5. Maximum value of 1000." and NextToken.
// This is the one converted describe whose page has **no ID-list parameter at all** — its whole
// request is DryRun, Filter.N, LocationType, MaxResults and NextToken, the list #485 quotes — so
// [ec2RefuseIDsWithMaxResults] has nothing to be called with, where DescribeInstanceTypes and
// DescribeSpotPriceHistory at least had a candidate parameter to argue about.
//
// The pagination parameters are read before LocationType and before the filter names, so a
// malformed token is refused identically whichever location a caller asked for. The offset counts
// offerings — type × location pairs — and not types, because an offering is what the answer's items
// are.
func (p *EC2Plugin) describeInstanceTypeOfferings(reqCtx *RequestContext, req *AWSRequest) (*AWSResponse, error) {
	maxResults, awsErr := ec2MaxResults(req.Params, ec2MinPublishedMaxResults, ec2MaxPublishedMaxResults1000)
	if awsErr != nil {
		return nil, awsErr
	}
	offset, awsErr := ec2NextTokenOffset(req.Params)
	if awsErr != nil {
		return nil, awsErr
	}
	// The bespoke check this replaced iterated the filter *map*, so with two undocumented
	// names it reported whichever one Go's map order surfaced first (#687). The shared
	// spec walks Filter.N in request order instead, which is deterministic.
	if err := ec2InstanceTypeOfferingFilterSpec().check(req.Params); err != nil {
		return nil, err
	}
	filters := extractEC2Filters(req.Params)

	// LocationType is a top-level parameter, not a filter name, and it selects what the
	// locations in the response *are* — the reference pairs each value with the identifier
	// it yields: "availability-zone - The Availability Zone", "availability-zone-id - The
	// AZ ID", "region - The current Region", "outpost - The Outpost ARN". Three of the four
	// are modeled; outpost is documented as unmodelled in docs/reference/ec2.md and is refused
	// rather than silently treated as availability-zone.
	//
	// Both zone arms read [ec2SeededZones], the single producer of the name/ID pair
	// DescribeAvailabilityZones renders, so the two forms of the same zone cannot drift:
	// us-east-1a and use1-az1 are one entry, not two derivations, so a zone the seed reports
	// as unavailable leaves the two arms agreeing about which locations exist (#893).
	locationType := req.Params["LocationType"]
	if locationType == "" {
		locationType = "availability-zone"
	}
	// zoneIDs holds each zone location's ID, parallel to locations, for the per-zone exclusions
	// of [ec2ZoneOffers] (#1621); it is empty for the region location.
	var locations, zoneIDs []string
	switch locationType {
	case "availability-zone":
		for _, az := range ec2SeededZones(reqCtx.Region) {
			locations = append(locations, az.ZoneName)
			zoneIDs = append(zoneIDs, az.ZoneID)
		}
	case "availability-zone-id":
		for _, az := range ec2SeededZones(reqCtx.Region) {
			locations = append(locations, az.ZoneID)
			zoneIDs = append(zoneIDs, az.ZoneID)
		}
	case "region":
		locations = []string{reqCtx.Region}
	case "outpost":
		return nil, ec2UnmodelledLocationTypeError(locationType)
	default:
		return nil, ec2InvalidLocationTypeError(locationType)
	}

	type offeringItem struct {
		InstanceType string `xml:"instanceType"`
		LocationType string `xml:"locationType"`
		Location     string `xml:"location"`
	}
	type response struct {
		XMLName               xml.Name       `xml:"DescribeInstanceTypeOfferingsResponse"`
		XMLNS                 string         `xml:"xmlns,attr"`
		InstanceTypeOfferings []offeringItem `xml:"instanceTypeOfferingSet>item"`
		NextToken             string         `xml:"nextToken,omitempty"`
	}

	// Both filters are looked up with the two-value form because an absent filter and a
	// filter naming no values are different requests and get different answers: absent
	// constrains nothing, while an empty value list matches nothing (#696). Indexing the map
	// directly would conflate them and drop the whole catalog for an unfiltered query.
	wantTypes, filterByType := filters["instance-type"]
	wantLocations, filterByLocation := filters["location"]

	resp := response{XMLNS: "http://ec2.amazonaws.com/doc/2016-11-15/"}
	for _, info := range ec2InstanceTypeCatalog {
		if filterByType && !ec2FilterAccepts(wantTypes, info.InstanceType) {
			continue
		}
		for i, loc := range locations {
			if filterByLocation && !ec2FilterAccepts(wantLocations, loc) {
				continue
			}
			if i < len(zoneIDs) && !ec2ZoneOffers(zoneIDs[i], info) {
				continue
			}
			resp.InstanceTypeOfferings = append(resp.InstanceTypeOfferings, offeringItem{
				InstanceType: info.InstanceType,
				LocationType: locationType,
				Location:     loc,
			})
		}
	}
	resp.InstanceTypeOfferings, resp.NextToken = ec2Page(resp.InstanceTypeOfferings, offset, maxResults)
	return ec2XMLResponse(http.StatusOK, resp)
}

// --- DescribeSpotPriceHistory ------------------------------------------------

// describeSpotPriceHistory reports one stub price per catalog type per Availability Zone.
//
// InstanceType.N here is a filter, not an assertion: the reference describes it as
// "Filters the results by the specified instance types", so an unknown type yields an
// empty history rather than InvalidInstanceType. That is the opposite of
// DescribeInstanceTypes, whose InstanceType.N asserts existence; see
// [ec2CheckInstanceTypesExist].
//
// It paginates (#1024): API_DescribeSpotPriceHistory publishes MaxResults and NextToken. The page
// publishes no range for MaxResults, so the bound is [ec2MinUnpublishedMaxResults] with
// [ec2NoMaxResultsCeiling].
//
// It is the one operation #1024 converts that gets **no** [ec2RefuseIDsWithMaxResults] call: the
// service-wide rule is stated against "a list of IDs", and this page has no ID-list parameter at
// all. InstanceType.N is documented as "Filters the results by the specified instance types", and a
// type is not a resource ID — the same reading that makes an unknown type an empty history here
// rather than InvalidInstanceType.
//
// The offset counts positions in the catalog-by-Availability-Zone product this operation
// assembles, which is a fixed slice ([ec2InstanceTypeCatalog]) walked in a fixed AZ order, so a
// token names the same price on two calls. That is the same stability [ec2Page] needs from
// StateManager.List elsewhere, reached without any state at all.
//
// One divergence the page invites and substrate does not take: its Example Response shows
// `<nextToken/>` on a last page, and the element is documented as "an empty string ("") or null
// when there are no more items". Substrate omits the element instead, which is the other of the two
// published shapes and the one every other converted describe answers; a caller decoding into a
// string reads "" either way.
func (p *EC2Plugin) describeSpotPriceHistory(reqCtx *RequestContext, req *AWSRequest) (*AWSResponse, error) {
	maxResults, awsErr := ec2MaxResults(req.Params, ec2MinUnpublishedMaxResults, ec2NoMaxResultsCeiling)
	if awsErr != nil {
		return nil, awsErr
	}
	offset, awsErr := ec2NextTokenOffset(req.Params)
	if awsErr != nil {
		return nil, awsErr
	}
	wantedTypes := map[string]bool{}
	for _, t := range indexedParams(req.Params, "InstanceType.%d") {
		wantedTypes[t] = true
	}
	// AZ filter — a scalar on this operation, not indexed, per AWS's parameter list.
	azFilter := req.Params["AvailabilityZone"]
	// ProductDescription.N filter (e.g. "Linux/UNIX"), read at every index, so a caller
	// asking for two platforms is answered about both (#695).
	pdFilter := indexedParams(req.Params, "ProductDescription.%d")
	if err := ec2SpotPriceFilterSpec().check(req.Params); err != nil {
		return nil, err
	}
	filters := extractEC2Filters(req.Params)

	region := reqCtx.Region
	// Stub timestamp: use time controller's current time.
	ts := p.tc.Now().UTC().Format(time.RFC3339)

	type response struct {
		XMLName          xml.Name           `xml:"DescribeSpotPriceHistoryResponse"`
		XMLNS            string             `xml:"xmlns,attr"`
		SpotPriceHistory []ec2SpotPriceItem `xml:"spotPriceHistorySet>item"`
		NextToken        string             `xml:"nextToken,omitempty"`
	}

	resp := response{XMLNS: "http://ec2.amazonaws.com/doc/2016-11-15/"}
	for _, info := range ec2InstanceTypeCatalog {
		if len(wantedTypes) > 0 && !wantedTypes[info.InstanceType] {
			continue
		}
		desc := "Linux/UNIX"
		if len(pdFilter) > 0 && !containsStr(pdFilter, desc) {
			continue
		}
		for _, suffix := range ec2SeededAZSuffixes {
			az := region + suffix
			if azFilter != "" && azFilter != az {
				continue
			}
			item := ec2SpotPriceItem{
				InstanceType:       info.InstanceType,
				ProductDescription: desc,
				SpotPrice:          info.SpotPrice,
				Timestamp:          ts,
				AvailabilityZone:   az,
			}
			if !ec2SpotPriceMatchesFilters(item, filters) {
				continue
			}
			resp.SpotPriceHistory = append(resp.SpotPriceHistory, item)
		}
	}
	resp.SpotPriceHistory, resp.NextToken = ec2Page(resp.SpotPriceHistory, offset, maxResults)
	return ec2XMLResponse(http.StatusOK, resp)
}

// --- Launch template operations ---

// resolveLaunchTemplate looks up a launch template by ID or name and returns it,
// or nil if not found.
func (p *EC2Plugin) resolveLaunchTemplate(goCtx context.Context, ctx *RequestContext, ltID, ltName string) *EC2LaunchTemplate {
	return ec2LookupLaunchTemplate(goCtx, p.state, ctx, ltID, ltName)
}

// ec2LookupLaunchTemplate reads a launch template by ID or name, or returns nil
// when neither is given or the record cannot be read.
//
// A free function over the StateManager rather than a method, because the
// authorization decision needs it too: CheckAccess runs before the handler, so
// [ec2AuthzRunInstancesResources] has to resolve the template itself to know which
// subnet and security groups a launch reaches through one (#662). Two readers of
// the same two keys could drift about which template a request names, and then a
// policy would be evaluated against resources the launch does not use.
func ec2LookupLaunchTemplate(goCtx context.Context, state StateManager, ctx *RequestContext, ltID, ltName string) *EC2LaunchTemplate {
	if ltID == "" && ltName == "" {
		return nil
	}
	if ltID == "" {
		// Look up ID by name.
		nameKey := "lt_by_name:" + ctx.AccountID + "/" + ctx.Region + "/" + ltName
		data, err := state.Get(goCtx, ec2Namespace, nameKey)
		if err != nil || data == nil {
			return nil
		}
		ltID = string(data)
	}
	key := ec2LaunchTemplateStateKey(ctx.AccountID, ctx.Region, ltID)
	data, err := state.Get(goCtx, ec2Namespace, key)
	if err != nil || data == nil {
		return nil
	}
	var lt EC2LaunchTemplate
	if json.Unmarshal(data, &lt) != nil {
		return nil
	}
	return &lt
}

// parseLaunchTemplateData parses the LaunchTemplateData.* params of a
// CreateLaunchTemplate request.
//
// Networking comes from the first network interface, because AWS's
// RequestLaunchTemplateData has no top-level SubnetId member — a network interface
// is the only place a template can name a subnet, and the only place
// AssociatePublicIpAddress exists at all. Storing them is what lets an instance
// launched from a template configured the way AWS requires land in the template's
// subnet (#444).
//
// Every declared interface is parsed (#455). The flat SubnetID,
// AssociatePublicIPAddress and NetworkInterfaceGroups fields hold the primary
// interface's values, so a template stored before the slice existed still reads
// correctly; the slice carries the rest.
//
// The interface's security groups are read from SecurityGroupId.N first, which is
// what real SDKs send — the AWS model gives that member the locationName
// "SecurityGroupId" — with Groups.N accepted as a secondary spelling for
// hand-built requests, mirroring runInstances.
//
// TagSpecification.N and IamInstanceProfile are stored too, so a template that tags its
// instances produces tagged ones and a template naming a role produces an instance with it
// (#471).
//
// Three more RequestLaunchTemplateData members are read (#1471). MetadataOptions is
// validated as well as stored ([ec2ParseMetadataOptions]). DisableApiTermination is stored and
// reaches the launch. And SecurityGroupId.N is read whole, so a template naming two groups
// launches with both. DisableApiStop, EbsOptimized and InstanceInitiatedShutdownBehavior are
// stored and reach the launch too (#1738). Each boolean is refused unless it is true or false,
// and the shutdown behavior unless it is stop or terminate, which with MetadataOptions and
// CreditSpecification.CpuCredits are the ways this function refuses a request.
// The published members still not read — CapacityReservationSpecification, CpuOptions,
// EnclaveOptions, HibernationOptions, InstanceMarketOptions, InstanceRequirements, KernelId,
// LicenseSpecifications, MaintenanceOptions, Monitoring, NetworkPerformanceOptions, Operator,
// Placement, PrivateDnsNameOptions, RamDiskId, SecurityGroup.N (names) and the template's
// spot-instances-request tag scope — are each a property no instance record here carries, so
// storing one would be a value no launch honors.
func parseLaunchTemplateData(params map[string]string) (EC2LaunchTemplateData, *AWSError) {
	const ltPrefix = "LaunchTemplateData."

	metadata, awsErr := ec2ParseMetadataOptions(params, ltPrefix+"MetadataOptions.")
	if awsErr != nil {
		return EC2LaunchTemplateData{}, awsErr
	}
	cpuCredits := params[ltPrefix+"CreditSpecification.CpuCredits"]
	if awsErr := ec2CheckCPUCredits(cpuCredits); awsErr != nil {
		return EC2LaunchTemplateData{}, awsErr
	}
	var bools [3]string
	for i, name := range []string{"DisableApiTermination", "DisableApiStop", "EbsOptimized"} {
		v, awsErr := ec2TemplateBool(params, ltPrefix+name)
		if awsErr != nil {
			return EC2LaunchTemplateData{}, awsErr
		}
		bools[i] = v
	}
	disableAPITermination, disableAPIStop, ebsOptimized := bools[0], bools[1], bools[2]
	shutdownBehavior := params[ltPrefix+"InstanceInitiatedShutdownBehavior"]
	if shutdownBehavior != "" {
		if awsErr := ec2CheckShutdownBehavior(ltPrefix+"InstanceInitiatedShutdownBehavior", shutdownBehavior); awsErr != nil {
			return EC2LaunchTemplateData{}, awsErr
		}
	}

	interfaces := ec2ParseNetworkInterfaces(params, ltPrefix)
	ec2SortInterfacesByDeviceIndex(interfaces)

	data := EC2LaunchTemplateData{
		ImageID:      params[ltPrefix+"ImageId"],
		InstanceType: params[ltPrefix+"InstanceType"],
		KeyName:      params[ltPrefix+"KeyName"],
		UserData:     params[ltPrefix+"UserData"],
		// One parse per scope, into a field per scope. The instance scope keeps the
		// original field because widening it would break replay; see
		// [EC2LaunchTemplateData.TagSpecifications] (#670).
		TagSpecifications:                 ec2TagSpecificationTags(params, ltPrefix, "instance"),
		VolumeTagSpecifications:           ec2TagSpecificationTags(params, ltPrefix, "volume"),
		NetworkInterfaceTagSpecifications: ec2TagSpecificationTags(params, ltPrefix, "network-interface"),
		NetworkInterfaces:                 interfaces,
		BlockDeviceMappings:               ec2ParseBlockDeviceMappings(params, ltPrefix),
		SecurityGroupIDs:                  indexedParams(params, ltPrefix+"SecurityGroupId.%d"),
		DisableAPITermination:             disableAPITermination,
		DisableAPIStop:                    disableAPIStop,
		EbsOptimized:                      ebsOptimized,
		InstanceInitiatedShutdownBehavior: shutdownBehavior,
		CPUCredits:                        cpuCredits,
	}
	if !metadata.empty() {
		data.MetadataOptions = &metadata
	}
	// The flat fields hold the primary interface's values; see
	// [EC2LaunchTemplateData.NetworkInterfaces].
	if primary := ec2PrimaryInterface(interfaces); primary != nil {
		data.SubnetID = primary.SubnetID
		data.AssociatePublicIPAddress = primary.AssociatePublicIPAddress
		data.NetworkInterfaceGroups = primary.SecurityGroupIDs
	}
	// Name before Arn, mirroring runInstances' own precedence for the call-level
	// pair; see [EC2LaunchTemplateData.IamInstanceProfile].
	data.IamInstanceProfile = params[ltPrefix+"IamInstanceProfile.Name"]
	if data.IamInstanceProfile == "" {
		data.IamInstanceProfile = params[ltPrefix+"IamInstanceProfile.Arn"]
	}
	return data, nil
}

// ec2TemplateBool reads a RequestLaunchTemplateData boolean member as the raw parameter
// normalized to "true" or "false", or empty when the request omits it, refusing any other value
// with InvalidParameterValue — the message is substrate's own, naming the values a caller may send.
func ec2TemplateBool(params map[string]string, name string) (string, *AWSError) {
	v := params[name]
	switch {
	case v == "":
		return "", nil
	case strings.EqualFold(v, "true"):
		return "true", nil
	case strings.EqualFold(v, "false"):
		return "false", nil
	default:
		return "", ec2InvalidParameterValue(name, v, "Valid values: true, false.")
	}
}

func (p *EC2Plugin) createLaunchTemplate(ctx *RequestContext, req *AWSRequest) (*AWSResponse, error) {
	name := req.Params["LaunchTemplateName"]
	if name == "" {
		return nil, &AWSError{Code: "MissingParameter", Message: "LaunchTemplateName is required", HTTPStatus: http.StatusBadRequest}
	}
	// A name outside the published rule is refused before the collision check (#1507). It was
	// accepted, so a template named "ab" or "my template" was created here and refused on AWS.
	if !ec2LaunchTemplateNameWellFormed(name) {
		return nil, ec2LaunchTemplateNameMalformed()
	}
	goCtx := context.Background()

	// Check for name collision.
	nameKey := "lt_by_name:" + ctx.AccountID + "/" + ctx.Region + "/" + name
	existing, _ := p.state.Get(goCtx, ec2Namespace, nameKey)
	if existing != nil {
		return nil, &AWSError{
			Code:       "InvalidLaunchTemplateName.AlreadyExistsException",
			Message:    "Launch template with name '" + name + "' already exists",
			HTTPStatus: http.StatusBadRequest,
		}
	}

	ltID := generateLaunchTemplateID(ctx.IDs)
	now := p.tc.Now().UTC().Format(time.RFC3339)

	ltData, awsErr := parseLaunchTemplateData(req.Params)
	if awsErr != nil {
		return nil, awsErr
	}
	if awsErr := ec2CheckTemplateTags(ltData); awsErr != nil {
		return nil, awsErr
	}

	// The template's *own* tags, which are a different list from the two inside
	// LaunchTemplateData: those scope to the instances and volumes a launch creates, and
	// this one is on the template resource itself. It is what EC2LaunchTemplate.Tags holds,
	// and ec2LaunchTemplateSummary renders a tagSet from it (#708).
	ownTags := ec2TagSpecificationTags(req.Params, "", "launch-template")
	if awsErr := ec2CheckTagRules(ownTags); awsErr != nil {
		return nil, awsErr
	}
	if awsErr := ec2CheckTagLimit(nil, ownTags); awsErr != nil {
		return nil, awsErr
	}

	lt := EC2LaunchTemplate{
		LaunchTemplateID:   ltID,
		LaunchTemplateName: name,
		Tags:               ownTags,
		DefaultVersionNum:  1,
		LatestVersionNum:   1,
		CreatedBy:          ctx.AccountID,
		CreateTime:         now,
		LatestData:         ltData,
		// Creating a template creates its version 1, which is both the default and
		// the latest (#456).
		Versions: []EC2LaunchTemplateVersion{{
			VersionNumber:      1,
			VersionDescription: req.Params["VersionDescription"],
			CreateTime:         now,
			CreatedBy:          ctx.AccountID,
			Data:               ltData,
		}},
		AccountID: ctx.AccountID,
		Region:    ctx.Region,
	}

	ltJSON, err := json.Marshal(lt)
	if err != nil {
		return nil, fmt.Errorf("createLaunchTemplate: marshal: %w", err)
	}
	ltKey := ec2LaunchTemplateStateKey(ctx.AccountID, ctx.Region, ltID)
	if err := p.state.Put(goCtx, ec2Namespace, ltKey, ltJSON); err != nil {
		return nil, fmt.Errorf("createLaunchTemplate: put lt: %w", err)
	}
	if err := p.state.Put(goCtx, ec2Namespace, nameKey, []byte(ltID)); err != nil {
		return nil, fmt.Errorf("createLaunchTemplate: put lt_by_name: %w", err)
	}
	idsKey := "lt_ids:" + ctx.AccountID + "/" + ctx.Region
	if err := updateStringIndex(goCtx, p.state, ec2Namespace, idsKey, ltID); err != nil {
		return nil, fmt.Errorf("ec2 createLaunchTemplate index: %w", err)
	}

	// The warning goes on this outer struct rather than on ec2LaunchTemplateXML, which
	// ModifyLaunchTemplate and DescribeLaunchTemplates share: neither documents the
	// member, and AWS's own order is launchTemplate then warning.
	type response struct {
		XMLName        xml.Name                 `xml:"CreateLaunchTemplateResponse"`
		XMLNS          string                   `xml:"xmlns,attr"`
		LaunchTemplate ec2LaunchTemplateXML     `xml:"launchTemplate"`
		Warning        *ec2ValidationWarningXML `xml:"warning,omitempty"`
	}
	return ec2XMLResponse(http.StatusOK, response{
		XMLNS:          "http://ec2.amazonaws.com/doc/2016-11-15/",
		LaunchTemplate: ec2LaunchTemplateSummary(&lt),
		// Reported rather than refused: the template is created either way, because
		// AWS's Errors section lists nothing for an invalid one and its `warning`
		// member exists for exactly this. See [ec2CollectBlockDeviceMappings].
		//
		// The nil observer skips the snapshot-state rule, deliberately: a template is
		// not a launch, and a snapshot pending now may be complete when the template is
		// used — see [ec2CheckMappingSnapshot].
		Warning: ec2ValidationWarningFor(
			ec2CollectBlockDeviceMappings(ltData.BlockDeviceMappings, p.ec2SnapshotResolver(ctx), nil)),
	})
}

// ec2LaunchTemplateXML is the launchTemplate summary element AWS returns from
// CreateLaunchTemplate, DescribeLaunchTemplates and ModifyLaunchTemplate.
//
// Notably it carries no launchTemplateData: DescribeLaunchTemplates cannot read a
// template's parameters back, which is why DescribeLaunchTemplateVersions exists and
// why anything asserting on a template's contents has to call it.
type ec2LaunchTemplateXML struct {
	LaunchTemplateID   string        `xml:"launchTemplateId"`
	LaunchTemplateName string        `xml:"launchTemplateName"`
	CreateTime         string        `xml:"createTime"`
	CreatedBy          string        `xml:"createdBy,omitempty"`
	DefaultVersionNum  int64         `xml:"defaultVersionNumber"`
	LatestVersionNum   int64         `xml:"latestVersionNumber"`
	Tags               *ec2TagSetXML `xml:"tagSet,omitempty"`
}

// ec2TagItem is a tagSet entry on the wire.
type ec2TagItem struct {
	// Key is the tag key.
	Key string `xml:"key"`

	// Value is the tag value.
	Value string `xml:"value"`
}

// ec2TagItems renders a stored tag list as tagSet entries, in slice order.
//
// [EC2Tag] and [ec2TagItem] have identical field sets, so the conversion is a cast per
// element rather than a copy — the same cast the five hand-rolled loops that predate
// this helper each perform. It returns nil for an empty list, which a caller renders as
// a present-but-empty element or omits by its own struct tag; the choice belongs to the
// response shape, not here.
func ec2TagItems(tags []EC2Tag) []ec2TagItem {
	if len(tags) == 0 {
		return nil
	}
	items := make([]ec2TagItem, 0, len(tags))
	for _, t := range tags {
		items = append(items, ec2TagItem(t))
	}
	return items
}

// ec2TagSetXML is a tagSet element that disappears when the resource carries no tags.
//
// A []ec2TagItem behind an `xml:"tagSet>item,omitempty"` path cannot express that:
// omitempty suppresses the *items*, and encoding/xml still writes the parent, so an
// untagged resource answers <tagSet></tagSet>. AWS's examples for the operations #708
// gave tags to show the element absent instead — CreateLaunchTemplate Example 1 and
// CreatePlacementGroup Example 2 each create an untagged resource and neither response
// carries a tagSet, while CreateKeyPair's tagged example does — and an SDK tells an
// absent list from an empty one, which is the same distinction [ec2TagDescription]'s
// value member is kept present-but-empty for.
//
// #685 reached the same conclusion for DescribeSubnets and wrote the wrapper there; #708
// needed it for four more renderers, so the type moved here beside [ec2TagItems] rather
// than being written twice. Every *other* response's always-present tagSet is left alone:
// describeSnapshots' present-but-empty element follows its own operation's samples, and
// each response answers to the page that documents it.
type ec2TagSetXML struct {
	// Items are the tags, in stored order.
	Items []ec2TagItem `xml:"item"`
}

// ec2TagSet renders tags as an omittable tagSet, returning nil when there are none so
// that the element itself is left out.
func ec2TagSet(tags []EC2Tag) *ec2TagSetXML {
	items := ec2TagItems(tags)
	if len(items) == 0 {
		return nil
	}
	return &ec2TagSetXML{Items: items}
}

// ec2LaunchTemplateSummary renders a launch template as its summary element.
func ec2LaunchTemplateSummary(lt *EC2LaunchTemplate) ec2LaunchTemplateXML {
	return ec2LaunchTemplateXML{
		LaunchTemplateID:   lt.LaunchTemplateID,
		LaunchTemplateName: lt.LaunchTemplateName,
		CreateTime:         lt.CreateTime,
		CreatedBy:          lt.CreatedBy,
		DefaultVersionNum:  lt.DefaultVersionNum,
		LatestVersionNum:   lt.LatestVersionNum,
		Tags:               ec2TagSet(lt.Tags),
	}
}

// describeLaunchTemplates reports the region's launch templates.
//
// Filter.N is evaluated, so "the templates tagged Env=prod" answers with those templates, and
// every LaunchTemplateId.N and LaunchTemplateName.N is read, so a caller naming three templates
// is answered about three (#695).
//
// The two identity lists union, per [ec2SelectedByEither]. Each named template is resolved
// through [EC2Plugin.resolveLaunchTemplate] rather than scanned for, because that is the
// lookup CreateLaunchTemplateVersion and RunInstances use, and a describe that resolved names
// differently from the operations that consume them would disagree with itself.
//
// A named template that does not exist fails the whole call (#1469), as every other EC2
// describe's explicit ID list does (#391): an unknown ID is InvalidLaunchTemplateId.NotFound and
// an unknown name InvalidLaunchTemplateName.NotFoundException, the IDs checked before the names
// and each list in request order, so code treating the exception as "not created yet" runs
// here. See [ec2DescribeLaunchTemplatesNotFound]. The
// check runs before Filter.N is applied, so a template that exists and is filtered out is still
// an empty answer and not a refusal — the [ec2IDFilter] rule. The codes are not an [ec2IDKind]:
// the kind's message names one ID, and this operation's names none.
//
// It paginates (#1024). Its range is the only one in the set whose floor is not five:
// API_DescribeLaunchTemplates publishes "Valid Range: Minimum value of 1. Maximum value of 200." and
// repeats it in prose, the same sentence API_DescribeLaunchTemplateVersions states in prose alone, so
// both launch-template pages share [ec2MinLaunchTemplateResults] and [ec2MaxLaunchTemplateResults]
// without either borrowing from the other (#671).
//
// What the two siblings do **not** share is what an absent MaxResults means. Here it reports the
// whole listing with no token, which is [ec2MaxResults]' contract and what this operation answered
// before it paginated, so a caller that never sent the parameter sees no wire change; versions pages
// at 200 instead, a default that operation shipped with and that #917 kept deliberately. Neither
// page publishes a default, so both readings are substrate's and they are recorded rather than
// reconciled.
//
// LaunchTemplateId.N is a resource-ID list, so naming it with MaxResults is refused
// ([ec2RefuseIDsWithMaxResults]); LaunchTemplateName.N is not, and the two coexist. That is the
// reading #917 recorded for DescribeSecurityGroups' GroupName.N: the service-wide rule in
// Query-Requests.html names "a list of IDs", and a name is not an ID.
//
// The page is cut after the answer is assembled and filtered, so a page holds MaxResults *matching*
// templates. The offset names the same template on two calls because the listing is walked in
// [loadStringIndex] order, which is ascending launch-template ID — that index is kept sorted by
// [updateStringIndex] rather than in creation order, so no sort is needed here and the ordering is
// recorded rather than assumed, per the obligation getRestAPIs states.
//
// IncludeManagedResources is published and read nowhere: substrate has no notion of a launch
// template a service owns, so there is nothing for the parameter to include or hide. It is recorded
// in docs/reference/ec2.md rather than refused, since refusing a published parameter is the larger
// divergence.
func (p *EC2Plugin) describeLaunchTemplates(ctx *RequestContext, req *AWSRequest) (*AWSResponse, error) {
	goCtx := context.Background()
	var lts []EC2LaunchTemplate

	filterIDs := extractIndexedParams(req.Params, "LaunchTemplateId")
	filterNames := extractIndexedParams(req.Params, "LaunchTemplateName")
	if awsErr := ec2RefuseIDsWithMaxResults(req.Params, "LaunchTemplateId", filterIDs); awsErr != nil {
		return nil, awsErr
	}
	maxResults, awsErr := ec2MaxResults(req.Params, ec2MinLaunchTemplateResults, ec2MaxLaunchTemplateResults)
	if awsErr != nil {
		return nil, awsErr
	}
	offset, awsErr := ec2NextTokenOffset(req.Params)
	if awsErr != nil {
		return nil, awsErr
	}
	if err := ec2LaunchTemplateFilterSpec().check(req.Params); err != nil {
		return nil, err
	}
	filters := extractEC2Filters(req.Params)

	switch {
	case len(filterIDs) > 0 || len(filterNames) > 0:
		// Every named identifier is looked up first, and an identifier that names nothing is
		// then refused by its shape before by its absence (#1507): IDs, then names, each list in
		// request order, so a malformed one anywhere is InvalidLaunchTemplateId.Malformed or
		// InvalidLaunchTemplateName.MalformedException rather than a NotFound, even after a
		// missing one. A stored template is answered whatever its identifier looks
		// like; see [ec2LaunchTemplateIdentifierMalformed].
		//
		// Dedup by ID: a request may name the same template by both spellings, and
		// answering with it twice would be a shape AWS never produces.
		seen := map[string]bool{}
		missingID, missingName := false, false
		var malformed *AWSError
		add := func(ltID, ltName string) {
			lt := p.resolveLaunchTemplate(goCtx, ctx, ltID, ltName)
			if lt == nil {
				if malformed == nil {
					malformed = ec2LaunchTemplateIdentifierMalformed(ltID, ltName)
				}
				missingID = missingID || ltID != ""
				missingName = missingName || ltName != ""
				return
			}
			if seen[lt.LaunchTemplateID] {
				return
			}
			seen[lt.LaunchTemplateID] = true
			lts = append(lts, *lt)
		}
		for _, id := range filterIDs {
			add(id, "")
		}
		for _, name := range filterNames {
			add("", name)
		}
		switch {
		case malformed != nil:
			return nil, malformed
		case missingID:
			return nil, ec2DescribeLaunchTemplatesNotFound(true)
		case missingName:
			return nil, ec2DescribeLaunchTemplatesNotFound(false)
		}
	default:
		idsKey := "lt_ids:" + ctx.AccountID + "/" + ctx.Region
		ids, _ := loadStringIndex(goCtx, p.state, ec2Namespace, idsKey)
		for _, id := range ids {
			key := ec2LaunchTemplateStateKey(ctx.AccountID, ctx.Region, id)
			data, err := p.state.Get(goCtx, ec2Namespace, key)
			if err != nil || data == nil {
				continue
			}
			var lt EC2LaunchTemplate
			if json.Unmarshal(data, &lt) == nil {
				lts = append(lts, lt)
			}
		}
	}

	type response struct {
		XMLName         xml.Name               `xml:"DescribeLaunchTemplatesResponse"`
		XMLNS           string                 `xml:"xmlns,attr"`
		LaunchTemplates []ec2LaunchTemplateXML `xml:"launchTemplates>item"`
		NextToken       string                 `xml:"nextToken,omitempty"`
	}

	resp := response{XMLNS: "http://ec2.amazonaws.com/doc/2016-11-15/"}
	for i := range lts {
		if !ec2LaunchTemplateMatchesFilters(lts[i], filters) {
			continue
		}
		resp.LaunchTemplates = append(resp.LaunchTemplates, ec2LaunchTemplateSummary(&lts[i]))
	}
	resp.LaunchTemplates, resp.NextToken = ec2Page(resp.LaunchTemplates, offset, maxResults)
	return ec2XMLResponse(http.StatusOK, resp)
}

func (p *EC2Plugin) deleteLaunchTemplate(ctx *RequestContext, req *AWSRequest) (*AWSResponse, error) {
	goCtx := context.Background()
	ltID := req.Params["LaunchTemplateId"]
	ltName := req.Params["LaunchTemplateName"]

	// By the identifier the request used: a delete by name answers the name code (#1469), and
	// an identifier of the wrong shape answers its Malformed code rather than NotFound (#1507).
	lt, awsErr := p.requireLaunchTemplate(goCtx, ctx, ltID, ltName)
	if awsErr != nil {
		return nil, awsErr
	}

	ltKey := ec2LaunchTemplateStateKey(ctx.AccountID, ctx.Region, lt.LaunchTemplateID)
	nameKey := "lt_by_name:" + ctx.AccountID + "/" + ctx.Region + "/" + lt.LaunchTemplateName
	idsKey := "lt_ids:" + ctx.AccountID + "/" + ctx.Region

	if err := p.state.Delete(goCtx, ec2Namespace, ltKey); err != nil {
		return nil, fmt.Errorf("deleteLaunchTemplate: delete lt: %w", err)
	}
	if err := p.state.Delete(goCtx, ec2Namespace, nameKey); err != nil {
		return nil, fmt.Errorf("deleteLaunchTemplate: delete lt_by_name: %w", err)
	}
	if err := removeFromStringIndex(goCtx, p.state, ec2Namespace, idsKey, lt.LaunchTemplateID); err != nil {
		return nil, fmt.Errorf("ec2 deleteLaunchTemplate index: %w", err)
	}

	type ltItem struct {
		LaunchTemplateID   string `xml:"launchTemplateId"`
		LaunchTemplateName string `xml:"launchTemplateName"`
	}
	type response struct {
		XMLName        xml.Name `xml:"DeleteLaunchTemplateResponse"`
		XMLNS          string   `xml:"xmlns,attr"`
		LaunchTemplate ltItem   `xml:"launchTemplate"`
	}
	return ec2XMLResponse(http.StatusOK, response{
		XMLNS: "http://ec2.amazonaws.com/doc/2016-11-15/",
		LaunchTemplate: ltItem{
			LaunchTemplateID:   lt.LaunchTemplateID,
			LaunchTemplateName: lt.LaunchTemplateName,
		},
	})
}

// --- EBS volume operations ---

// ec2VolumeZone resolves CreateVolume's zone from AvailabilityZone or AvailabilityZoneId.
//
// AWS states the rule on both members: "Either AvailabilityZone or AvailabilityZoneId must be
// specified, but not both." Each is Required: No on its own, which is why neither can be
// checked with [ec2MissingParameter] — the requirement is on the pair (#712). Defaulting an
// absent zone, or ignoring a zone named by ID, would be worse than a refusal: the call would
// report success, so a test asserting the volume landed where it was asked for could only
// fail later, when an attach to an instance in another zone failed for no visible cause.
//
// A zone *name* is recorded as given and not checked against [ec2SeededZones]; a zone *ID*
// must resolve, because it has to be translated into the name the record and every response
// carry. That asymmetry is deliberate and stated in docs/reference/ec2.md — validating names would
// be a wider change than the pair rule, and one substrate has never made on any zone-taking
// operation.
//
// The refusal code is substrate's reading. CreateVolume publishes no operation-specific error
// at all — its Errors section is empty — and InvalidParameterCombination is the only code in
// EC2's client-error table whose gloss covers this shape: "an incorrect combination of
// parameters, or a missing parameter" names both halves of the rule.
func ec2VolumeZone(region string, params map[string]string) (string, *AWSError) {
	name, id := params["AvailabilityZone"], params["AvailabilityZoneId"]
	switch {
	case name != "" && id != "":
		return "", &AWSError{
			Code: "InvalidParameterCombination",
			Message: "Either AvailabilityZone or AvailabilityZoneId may be specified, " +
				"but not both",
			HTTPStatus: http.StatusBadRequest,
		}
	case name == "" && id == "":
		return "", &AWSError{
			Code:       "InvalidParameterCombination",
			Message:    "Either AvailabilityZone or AvailabilityZoneId must be specified",
			HTTPStatus: http.StatusBadRequest,
		}
	case name != "":
		return name, nil
	}
	for _, zone := range ec2SeededZones(region) {
		if zone.ZoneID == id {
			return zone.ZoneName, nil
		}
	}
	return "", &AWSError{
		Code: "InvalidParameterValue",
		Message: fmt.Sprintf(
			"Invalid value '%s' for AvailabilityZoneId. No such Availability Zone in %s.",
			id, region),
		HTTPStatus: http.StatusBadRequest,
	}
}

// createVolume creates an EBS volume, tagging it from TagSpecification.N.
//
// Size and the zone follow AWS's two combination rules (#712) — see [ec2VolumeZone] for
// the zone pair, and "You must specify either a snapshot ID or a volume size" for the other.
// A request naming neither, or an unparseable, zero or negative Size, is refused rather than
// given a default volume. [ec2DefaultVolumeSizeGiB] does not back this operation; it backs
// the launch path, where a mapping that names no size is legal and AWS does supply a
// default.
//
// The tags come from [ec2LaunchTagsForResource] scoped to "volume", which is the same
// walk RunInstances, CreateFleet, CreateImage and CreateNatGateway already use: AWS's
// wire shape here is byte-identical to theirs, so a second parser would only be a
// second thing to drift (#670). They are checked before the volume is written, per the
// rollback rule in [ec2CheckReservedTagKeys] — a refusal that had already stored the
// volume would leave an untagged one behind for the next request to see.
//
// Iops and Throughput are read here for the same reason the tags are: [EC2Volume]
// carried both and DescribeVolumes rendered both, but this parser ignored them, so
// CreateVolume(Iops=…) and RunInstances(…Ebs.Iops=…) disagreed about the same field. No
// per-type validation is applied — see [ec2CheckBlockDeviceMappings] for why substrate
// does not encode the documented numeric ranges.
func (p *EC2Plugin) createVolume(reqCtx *RequestContext, req *AWSRequest) (*AWSResponse, error) {
	tags := ec2LaunchTagsForResource(req.Params, "volume")
	if awsErr := ec2CheckTagRules(tags); awsErr != nil {
		return nil, awsErr
	}
	// A new volume starts with no tags, so the request's own tags are the whole count.
	if awsErr := ec2CheckTagLimit(nil, tags); awsErr != nil {
		return nil, awsErr
	}

	az, awsErr := ec2VolumeZone(reqCtx.Region, req.Params)
	if awsErr != nil {
		return nil, awsErr
	}
	sizeStr := req.Params["Size"]
	snapshotID := req.Params["SnapshotId"]
	if sizeStr == "" && snapshotID == "" {
		return nil, &AWSError{
			Code: "InvalidParameterCombination",
			Message: "Either the volume size or the snapshot ID must be specified, " +
				"but not neither",
			HTTPStatus: http.StatusBadRequest,
		}
	}
	size := 0
	if sizeStr != "" {
		n, err := strconv.Atoi(sizeStr)
		if err != nil || n <= 0 {
			return nil, &AWSError{
				Code: "InvalidParameterValue",
				Message: fmt.Sprintf(
					"Invalid value '%s' for size. Size must be a positive integer number of GiB.",
					sizeStr),
				HTTPStatus: http.StatusBadRequest,
			}
		}
		size = n
	}
	volType := req.Params["VolumeType"]
	if volType == "" {
		volType = "gp2"
	}

	// A named snapshot is checked and its size honored, the same two rules the launch
	// path applies through [ec2CheckMappingSnapshot], so a restore from a 30 GiB snapshot
	// produces a 30 GiB volume and one naming a snapshot no account holds is refused (#689). Both
	// AWS sentences are on CreateVolume's own Size member: "If you specify a snapshot,
	// the default is the snapshot size" and "You can specify a volume size that is equal
	// to or larger than the snapshot size."
	//
	// Both are refused above when neither is given (#712), so by here the size is either a
	// positive integer from the request or zero with a snapshot to take it from.
	if snapshotID != "" {
		snap, found := p.ec2SnapshotResolver(reqCtx)(snapshotID)
		if awsErr := ec2RequireResource(ec2SnapshotIDKind, snapshotID, found); awsErr != nil {
			return nil, awsErr
		}
		// A snapshot that is not completed cannot be cloned (#715). AWS's snapshot-states
		// table is the rule — "a snapshot can't be used while it is in the pending state" and
		// "a snapshot can't be used if it is in the error state" — and it is a documented rule
		// rather than an inference, though CreateVolume's own page publishes no error for it.
		// IncorrectState is substrate's choice from EC2's client-error table, the code it
		// already answers with for "Volume … is not in available state"; per #671 the rule is
		// AWS's and only the code is substrate's.
		//
		// This is checked before the size rules because it is the more fundamental refusal: a
		// caller told "size 8 is smaller than the snapshot" would fix the size and be refused
		// again. And it reads the observation, not the record, so an unseeded snapshot — every
		// snapshot substrate writes — is unaffected and nothing that succeeds today fails.
		observed, obsErr := p.peekSnapshotStatus(snap)
		if obsErr != nil {
			return nil, obsErr
		}
		if observed.State != "completed" {
			return nil, &AWSError{
				Code: "IncorrectState",
				Message: fmt.Sprintf("Snapshot %s is in %s state; a volume can only be created from a completed snapshot",
					snapshotID, observed.State),
				HTTPStatus: http.StatusBadRequest,
			}
		}
		switch {
		case sizeStr == "":
			size = int(snap.VolumeSize)
		case int64(size) < snap.VolumeSize:
			return nil, &AWSError{
				Code: "InvalidParameterValue",
				Message: fmt.Sprintf(
					"Size %d is smaller than the size of snapshot %s (%d GiB)",
					size, snapshotID, snap.VolumeSize),
				HTTPStatus: http.StatusBadRequest,
			}
		}
	}
	encrypted := strings.ToLower(req.Params["Encrypted"]) == "true"
	// Recorded as given, and tolerant where Size is strict (#712): a value that does not
	// parse leaves the field at zero and the field is then omitted from the response, which
	// is what a volume with no provisioned performance looks like. The two differ because
	// their absences differ — a volume must have a size, so an unusable Size has no
	// defensible reading, while omitting Iops entirely is the ordinary case for the five
	// volume types that do not take one.
	iops, _ := strconv.Atoi(req.Params["Iops"])
	throughput, _ := strconv.Atoi(req.Params["Throughput"])

	vol := EC2Volume{
		VolumeID:         generateVolumeID(reqCtx.IDs),
		Size:             size,
		VolumeType:       volType,
		AvailabilityZone: az,
		State:            "available",
		SnapshotID:       snapshotID,
		Encrypted:        encrypted,
		IOPS:             iops,
		Throughput:       throughput,
		Tags:             tags,
		CreateTime:       p.tc.Now().UTC().Format(time.RFC3339),
		AccountID:        reqCtx.AccountID,
		Region:           reqCtx.Region,
	}

	data, err := json.Marshal(vol)
	if err != nil {
		return nil, fmt.Errorf("ec2 createVolume marshal: %w", err)
	}
	key := ec2VolumeStateKey(reqCtx.AccountID, reqCtx.Region, vol.VolumeID)
	if err := p.state.Put(context.Background(), ec2Namespace, key, data); err != nil {
		return nil, fmt.Errorf("ec2 createVolume state.Put: %w", err)
	}
	if err := p.appendToList(reqCtx.AccountID+"/"+reqCtx.Region, "volume_ids", vol.VolumeID); err != nil {
		return nil, err
	}

	type attachmentItem struct {
		VolumeID   string `xml:"volumeId"`
		InstanceID string `xml:"instanceId"`
		Device     string `xml:"device"`
		Status     string `xml:"status"`
	}
	type response struct {
		XMLName          xml.Name `xml:"CreateVolumeResponse"`
		XMLNS            string   `xml:"xmlns,attr"`
		VolumeID         string   `xml:"volumeId"`
		Size             int      `xml:"size"`
		VolumeType       string   `xml:"volumeType"`
		AvailabilityZone string   `xml:"availabilityZone"`
		Status           string   `xml:"status"`
		Encrypted        bool     `xml:"encrypted"`
		CreateTime       string   `xml:"createTime"`
		SnapshotID       string   `xml:"snapshotId"`
		IOPS             int      `xml:"iops,omitempty"`
		Throughput       int      `xml:"throughput,omitempty"`
		// tagSet carries no omitempty, deliberately: AWS's Example 2 emits <tagSet/>
		// for a volume created with no tags, and an SDK maps a present-but-empty
		// element to an empty slice where it maps an omitted one to nil. Omitting it
		// would report "unknown" where AWS reports "none".
		Tags          []ec2TagItem     `xml:"tagSet>item"`
		AttachmentSet []attachmentItem `xml:"attachmentSet>item"`
	}
	resp := response{
		XMLNS:            "http://ec2.amazonaws.com/doc/2016-11-15/",
		VolumeID:         vol.VolumeID,
		Size:             vol.Size,
		VolumeType:       vol.VolumeType,
		AvailabilityZone: vol.AvailabilityZone,
		Status:           vol.State,
		Encrypted:        vol.Encrypted,
		CreateTime:       vol.CreateTime,
		SnapshotID:       vol.SnapshotID,
		IOPS:             vol.IOPS,
		Throughput:       vol.Throughput,
		Tags:             ec2TagItems(vol.Tags),
	}
	return ec2XMLResponse(http.StatusOK, resp)
}

func (p *EC2Plugin) describeVolumes(reqCtx *RequestContext, req *AWSRequest) (*AWSResponse, error) {
	// The ID list is validated before the filter spec, which is the order the other
	// eleven ID-asserting describes use and the order EC2 reports in: a request naming
	// both a malformed volume ID and an unknown filter name answers
	// InvalidVolumeID.Malformed. TestEC2_MalformedBeatsNotFound pins it.
	//
	// The shared ID walk (#731) refuses an ID naming no volume with InvalidVolume.NotFound,
	// so a consumer's error branch is reachable; it stops at the first missing *key* rather
	// than the first empty *value*, so an explicitly empty VolumeId.1 does not discard
	// VolumeId.2; and it reads the un-indexed VolumeId some hand-built requests send.
	// The three pagination parameters are read before anything is resolved, and the
	// combination refusal before the ID list's own syntax, for the reasons
	// [ec2RefuseIDsWithMaxResults] and [ec2NextTokenOffset] give: a refusal that depends on
	// which volumes happen to exist is a refusal a caller cannot predict. API_DescribeVolumes
	// publishes no range for MaxResults — only "The maximum number of items to return for this
	// request", type Integer — so the floor of one is substrate's reading and no ceiling is
	// enforced.
	named := extractIndexedParams(req.Params, "VolumeId")
	if awsErr := ec2RefuseIDsWithMaxResults(req.Params, "VolumeId", named); awsErr != nil {
		return nil, awsErr
	}
	maxResults, awsErr := ec2MaxResults(req.Params, ec2MinUnpublishedMaxResults, ec2NoMaxResultsCeiling)
	if awsErr != nil {
		return nil, awsErr
	}
	offset, awsErr := ec2NextTokenOffset(req.Params)
	if awsErr != nil {
		return nil, awsErr
	}

	ids := newEC2IDFilter(named, ec2VolumeIDKind)
	if err := ids.validate(); err != nil {
		return nil, err
	}

	if err := ec2VolumeFilterSpec().check(req.Params); err != nil {
		return nil, err
	}

	// Filters come from the shared [extractEC2Filters] walk, which can express tag:<key>,
	// since the key is part of the name (#670). It records an empty filter value as a value
	// rather than truncating the list at it, and it keeps a filter whose value list is
	// empty, so `tag:Env` with no value is a filter that matches nothing rather than one
	// that was never seen.
	filters := extractEC2Filters(req.Params)

	allKeys, err := p.state.List(context.Background(), ec2Namespace, ec2VolumeStatePrefix(reqCtx.AccountID, reqCtx.Region))
	if err != nil {
		return nil, fmt.Errorf("ec2 describeVolumes list: %w", err)
	}

	type attachItem struct {
		VolumeID   string `xml:"volumeId"`
		InstanceID string `xml:"instanceId"`
		Device     string `xml:"device"`
		Status     string `xml:"status"`
		AttachTime string `xml:"attachTime"`
		// deleteOnTermination lives here rather than on the volume item because that
		// is where AWS's own DescribeVolumes response carries it.
		DeleteOnTermination bool `xml:"deleteOnTermination"`
	}
	type volItem struct {
		VolumeID         string `xml:"volumeId"`
		Size             int    `xml:"size"`
		VolumeType       string `xml:"volumeType"`
		AvailabilityZone string `xml:"availabilityZone"`
		Status           string `xml:"status"`
		Encrypted        bool   `xml:"encrypted"`
		CreateTime       string `xml:"createTime"`
		SnapshotID       string `xml:"snapshotId"`
		// iops and throughput were stored and never rendered, so a volume created
		// with provisioned performance read back as one without it.
		IOPS       int `xml:"iops,omitempty"`
		Throughput int `xml:"throughput,omitempty"`
		// tagSet carries no omitempty, for the reason CreateVolume's does not: AWS
		// renders the element for an untagged volume, and an SDK tells a
		// present-but-empty element from an omitted one.
		Tags          []ec2TagItem `xml:"tagSet>item"`
		AttachmentSet []attachItem `xml:"attachmentSet>item"`
	}
	var volumes []volItem

	for _, k := range allKeys {
		data, getErr := p.state.Get(context.Background(), ec2Namespace, k)
		if getErr != nil || data == nil {
			continue
		}
		var vol EC2Volume
		if err := json.Unmarshal(data, &vol); err != nil {
			continue
		}
		if !ids.match(vol.VolumeID) {
			continue
		}
		if !ec2VolumeMatchesFilters(vol, filters) {
			continue
		}
		item := volItem{
			VolumeID:         vol.VolumeID,
			Size:             vol.Size,
			VolumeType:       vol.VolumeType,
			AvailabilityZone: vol.AvailabilityZone,
			Status:           vol.State,
			Encrypted:        vol.Encrypted,
			CreateTime:       vol.CreateTime,
			SnapshotID:       vol.SnapshotID,
			IOPS:             vol.IOPS,
			Throughput:       vol.Throughput,
			Tags:             ec2TagItems(vol.Tags),
		}
		for _, att := range vol.Attachments {
			item.AttachmentSet = append(item.AttachmentSet, attachItem{
				VolumeID:            vol.VolumeID,
				InstanceID:          att.InstanceID,
				Device:              att.Device,
				Status:              att.State,
				AttachTime:          att.AttachTime,
				DeleteOnTermination: att.DeleteOnTermination,
			})
		}
		volumes = append(volumes, item)
	}

	// After the loop, because a volume a *filter* excluded still counts as resolved —
	// EC2 answers an existing ID plus a non-matching filter with an empty set, not
	// NotFound. [ec2IDFilter.match] records the resolution before the filter runs, which
	// is what makes that distinction hold here.
	if err := ids.unresolved(); err != nil {
		return nil, err
	}

	// Paging cuts the built slice rather than stopping the scan, so a filter still applies to
	// every volume in the region and a page holds MaxResults *matching* volumes — the property
	// DescribeLaunchTemplateVersions' doc comment states and #695 pinned there.
	page, nextToken := ec2Page(volumes, offset, maxResults)

	type volumeSet struct {
		Items []volItem `xml:"item"`
	}
	type response struct {
		XMLName   xml.Name  `xml:"DescribeVolumesResponse"`
		XMLNS     string    `xml:"xmlns,attr"`
		VolumeSet volumeSet `xml:"volumeSet"`
		NextToken string    `xml:"nextToken,omitempty"`
	}
	resp := response{XMLNS: "http://ec2.amazonaws.com/doc/2016-11-15/", NextToken: nextToken}
	resp.VolumeSet.Items = page
	if resp.VolumeSet.Items == nil {
		resp.VolumeSet.Items = []volItem{}
	}
	return ec2XMLResponse(http.StatusOK, resp)
}

func (p *EC2Plugin) deleteVolume(reqCtx *RequestContext, req *AWSRequest) (*AWSResponse, error) {
	volID := req.Params["VolumeId"]
	key := ec2VolumeStateKey(reqCtx.AccountID, reqCtx.Region, volID)
	data, err := p.state.Get(context.Background(), ec2Namespace, key)
	if err != nil {
		return nil, fmt.Errorf("ec2 deleteVolume get: %w", err)
	}
	if reqErr := ec2RequireNamedResource(ec2VolumeIDKind, "VolumeId", volID, data != nil); reqErr != nil {
		return nil, reqErr
	}
	var vol EC2Volume
	if err := json.Unmarshal(data, &vol); err != nil {
		return nil, fmt.Errorf("ec2 deleteVolume unmarshal: %w", err)
	}
	if vol.State == "in-use" {
		return nil, &AWSError{Code: "VolumeInUse", Message: "Volume " + volID + " is currently attached to " + vol.Attachments[0].InstanceID, HTTPStatus: http.StatusBadRequest}
	}
	if err := p.state.Delete(context.Background(), ec2Namespace, key); err != nil {
		return nil, fmt.Errorf("ec2 deleteVolume delete: %w", err)
	}
	if err := removeFromStringIndex(context.Background(), p.state, ec2Namespace, "volume_ids:"+reqCtx.AccountID+"/"+reqCtx.Region, volID); err != nil {
		return nil, fmt.Errorf("ec2 deleteVolume index: %w", err)
	}

	type response struct {
		XMLName xml.Name `xml:"DeleteVolumeResponse"`
		XMLNS   string   `xml:"xmlns,attr"`
		Return  bool     `xml:"return"`
	}
	return ec2XMLResponse(http.StatusOK, response{XMLNS: "http://ec2.amazonaws.com/doc/2016-11-15/", Return: true})
}

func (p *EC2Plugin) attachVolume(reqCtx *RequestContext, req *AWSRequest) (*AWSResponse, error) {
	volID := req.Params["VolumeId"]
	instanceID := req.Params["InstanceId"]
	device := req.Params["Device"]
	// AttachVolume names two required IDs, so each is reported by name rather than as a
	// single refusal naming both: a caller who sent one of the two learns which. The
	// volume is checked first, being the resource the operation is named for — an absent
	// VolumeId falls to ec2RequireNamedResource below.
	if volID != "" && instanceID == "" {
		return nil, ec2MissingParameter("InstanceId")
	}
	if device == "" {
		device = "/dev/xvdf"
	}
	key := ec2VolumeStateKey(reqCtx.AccountID, reqCtx.Region, volID)
	data, err := p.state.Get(context.Background(), ec2Namespace, key)
	if err != nil {
		return nil, fmt.Errorf("ec2 attachVolume get: %w", err)
	}
	if reqErr := ec2RequireNamedResource(ec2VolumeIDKind, "VolumeId", volID, data != nil); reqErr != nil {
		return nil, reqErr
	}
	var vol EC2Volume
	if err := json.Unmarshal(data, &vol); err != nil {
		return nil, fmt.Errorf("ec2 attachVolume unmarshal: %w", err)
	}
	if vol.State != "available" {
		return nil, &AWSError{Code: "IncorrectState", Message: "Volume " + volID + " is not in available state.", HTTPStatus: http.StatusBadRequest}
	}

	attachTime := p.tc.Now().UTC().Format(time.RFC3339)
	vol.State = "in-use"
	vol.Attachments = []EC2VolumeAttachment{{
		InstanceID: instanceID,
		Device:     device,
		State:      "attached",
		AttachTime: attachTime,
		// AWS preserves a volume attached after launch: deleting one the caller
		// brought would destroy something the launch did not make. Only a volume a
		// launch creates defaults the other way; see [ec2LaunchVolumesFor].
		DeleteOnTermination: false,
	}}

	newData, err := json.Marshal(vol)
	if err != nil {
		return nil, fmt.Errorf("ec2 attachVolume marshal: %w", err)
	}
	if err := p.state.Put(context.Background(), ec2Namespace, key, newData); err != nil {
		return nil, fmt.Errorf("ec2 attachVolume state.Put: %w", err)
	}

	type response struct {
		XMLName             xml.Name `xml:"AttachVolumeResponse"`
		XMLNS               string   `xml:"xmlns,attr"`
		VolumeID            string   `xml:"volumeId"`
		InstanceID          string   `xml:"instanceId"`
		Device              string   `xml:"device"`
		Status              string   `xml:"status"`
		AttachTime          string   `xml:"attachTime"`
		DeleteOnTermination bool     `xml:"deleteOnTermination"`
	}
	return ec2XMLResponse(http.StatusOK, response{
		XMLNS:               "http://ec2.amazonaws.com/doc/2016-11-15/",
		VolumeID:            volID,
		InstanceID:          instanceID,
		Device:              device,
		Status:              "attached",
		AttachTime:          attachTime,
		DeleteOnTermination: false,
	})
}

func (p *EC2Plugin) detachVolume(reqCtx *RequestContext, req *AWSRequest) (*AWSResponse, error) {
	volID := req.Params["VolumeId"]
	key := ec2VolumeStateKey(reqCtx.AccountID, reqCtx.Region, volID)
	data, err := p.state.Get(context.Background(), ec2Namespace, key)
	if err != nil {
		return nil, fmt.Errorf("ec2 detachVolume get: %w", err)
	}
	if reqErr := ec2RequireNamedResource(ec2VolumeIDKind, "VolumeId", volID, data != nil); reqErr != nil {
		return nil, reqErr
	}
	var vol EC2Volume
	if err := json.Unmarshal(data, &vol); err != nil {
		return nil, fmt.Errorf("ec2 detachVolume unmarshal: %w", err)
	}

	var prevInstanceID, prevDevice string
	if len(vol.Attachments) > 0 {
		prevInstanceID = vol.Attachments[0].InstanceID
		prevDevice = vol.Attachments[0].Device
	}
	vol.State = "available"
	vol.Attachments = nil

	newData, err := json.Marshal(vol)
	if err != nil {
		return nil, fmt.Errorf("ec2 detachVolume marshal: %w", err)
	}
	if err := p.state.Put(context.Background(), ec2Namespace, key, newData); err != nil {
		return nil, fmt.Errorf("ec2 detachVolume state.Put: %w", err)
	}

	type response struct {
		XMLName    xml.Name `xml:"DetachVolumeResponse"`
		XMLNS      string   `xml:"xmlns,attr"`
		VolumeID   string   `xml:"volumeId"`
		InstanceID string   `xml:"instanceId"`
		Device     string   `xml:"device"`
		Status     string   `xml:"status"`
	}
	return ec2XMLResponse(http.StatusOK, response{
		XMLNS:      "http://ec2.amazonaws.com/doc/2016-11-15/",
		VolumeID:   volID,
		InstanceID: prevInstanceID,
		Device:     prevDevice,
		Status:     "detached",
	})
}

// deleteSnapshot deletes the snapshot SnapshotId names, refusing an ID that names nothing
// and one an AMI still references.
//
// A well-formed ID naming no snapshot is refused (#710), so a consumer's cleanup that deletes
// the wrong ID, the same ID twice, or a typoed ID is not told a snapshot was deleted. AWS
// documents InvalidSnapshot.NotFound: "The specified snapshot does not exist."
//
// # The in-use rule
//
// AWS: "You cannot delete a snapshot of the root device of an EBS volume used by a
// registered AMI. You must first deregister the AMI before you can delete the snapshot."
// [EC2Image.SnapshotID] is by construction the root device's snapshot — createImage writes
// it from the instance's root volume and registerImage from the mapping RootDeviceName names
// (see [ec2RootMappingSnapshot]) — so consulting that member alone *is* AWS's scoping rather
// than an approximation of it.
//
// An AMI can also reference non-root snapshots (#711), through the rest of its recorded
// mapping, and this rule deliberately does not protect those: AWS's sentence names the root
// device specifically, and #671 settled that substrate models what the API model states. The
// consequence is observable and is the one API-reachable route to an AMI whose mapping names
// a snapshot that no longer exists — DescribeImages renders such a mapping at
// [ec2DefaultVolumeSizeGiB], which is what that fallback is for.
//
// Order matters and follows real EC2: the ID is validated, then existence, then the in-use
// rule. Reporting InUse for a malformed ID would tell a caller an AMI holds something that
// cannot be a snapshot ID at all.
//
// # Why the snapshot's state is not consulted
//
// A seeded pending snapshot (#715) is deleted here as readily as a completed one, and neither
// the peek nor the observation is taken — unlike [EC2Plugin.createVolume], which refuses one.
// AWS documents the difference explicitly: "although you can delete a snapshot that is still in
// progress, the snapshot must complete before the deletion takes effect." So deletion is
// permitted, and there is no error code for the case.
//
// The deferred-effect half of that sentence is not modeled. AWS publishes nothing observable
// about the interval — a caller cannot see the snapshot after the DeleteSnapshot returns
// either way, since real DescribeSnapshots stops reporting it — so a delay here would be a
// resource-internal detail rather than an API observation, which is the boundary CLAUDE.md
// draws.
//
// Provenance: InvalidSnapshot.InUse is not on API_DeleteSnapshot.html — that page's Errors
// section is empty. It comes from EC2's client-error table, whose entry describes the
// condition ("The snapshot that you are trying to delete is in use by one or more AMIs")
// rather than quoting a wire message, so the message here is substrate's wording of AWS's
// description — the same caveat [ec2UnknownInstanceAttribute] records for IncorrectState.
func (p *EC2Plugin) deleteSnapshot(reqCtx *RequestContext, req *AWSRequest) (*AWSResponse, error) {
	snapshotID := req.Params["SnapshotId"]
	_, found := p.ec2SnapshotResolver(reqCtx)(snapshotID)
	if err := ec2RequireNamedResource(ec2SnapshotIDKind, "SnapshotId", snapshotID, found); err != nil {
		return nil, err
	}
	imageID, err := p.ec2ImageUsingSnapshot(reqCtx, snapshotID)
	if err != nil {
		return nil, err
	}
	if imageID != "" {
		return nil, &AWSError{
			Code: "InvalidSnapshot.InUse",
			Message: fmt.Sprintf("The snapshot %s is currently in use by %s",
				snapshotID, imageID),
			HTTPStatus: http.StatusBadRequest,
		}
	}
	if err := p.state.Delete(context.Background(), ec2Namespace, ec2SnapshotStateKey(reqCtx.AccountID, reqCtx.Region, snapshotID)); err != nil {
		return nil, fmt.Errorf("ec2 deleteSnapshot delete: %w", err)
	}
	type response struct {
		XMLName xml.Name `xml:"DeleteSnapshotResponse"`
		XMLNS   string   `xml:"xmlns,attr"`
		Return  bool     `xml:"return"`
	}
	return ec2XMLResponse(http.StatusOK, response{XMLNS: "http://ec2.amazonaws.com/doc/2016-11-15/", Return: true})
}

// describeSnapshots lists EBS snapshots owned by the account, honoring an optional list of
// SnapshotId.N parameters, Owner.N and RestorableBy.N, and the eleven Filter.N names
// [ec2SnapshotMatchesFilter] evaluates.
//
// The three selectors compose as AWS documents: a snapshot must satisfy the ID list, both
// account scopes and every filter. ids.match runs first so that a snapshot excluded by a
// filter still counts as resolved for [ec2IDFilter.unresolved] — a named ID that exists is
// not "not found" merely because a filter rejected it. It also runs first so that a request
// naming one snapshot does not advance the seeded progression of every *other* snapshot in the
// region, which would spend a countdown a test meant for the snapshot it was polling.
//
// This is the operation a consumer's wait loop polls, so it is the operation a seeded
// progression counts (#715): status and progress come from [EC2Plugin.observeSnapshotStatus]
// rather than from the record, and with no seed in place they are the record's own state at
// 100%.
func (p *EC2Plugin) describeSnapshots(reqCtx *RequestContext, req *AWSRequest) (*AWSResponse, error) {
	// Pagination is read first, and the ID-list-with-MaxResults refusal before the ID syntax
	// check, per [ec2RefuseIDsWithMaxResults]. API_DescribeSnapshots publishes no range for
	// MaxResults, so the floor of one is substrate's reading and no ceiling is enforced — see
	// [ec2MinUnpublishedMaxResults].
	named := extractIndexedParams(req.Params, "SnapshotId")
	if awsErr := ec2RefuseIDsWithMaxResults(req.Params, "SnapshotId", named); awsErr != nil {
		return nil, awsErr
	}
	maxResults, awsErr := ec2MaxResults(req.Params, ec2MinUnpublishedMaxResults, ec2NoMaxResultsCeiling)
	if awsErr != nil {
		return nil, awsErr
	}
	offset, awsErr := ec2NextTokenOffset(req.Params)
	if awsErr != nil {
		return nil, awsErr
	}

	ids := newEC2IDFilter(named, ec2SnapshotIDKind)
	if err := ids.validate(); err != nil {
		return nil, err
	}
	if err := ec2SnapshotFilterSpec().check(req.Params); err != nil {
		return nil, err
	}
	filters := extractEC2Filters(req.Params)
	owners := newEC2SnapshotOwners(req.Params, reqCtx.AccountID)
	restorableBy := newEC2SnapshotRestorableBy(req.Params, reqCtx.AccountID)

	allKeys, err := p.state.List(context.Background(), ec2Namespace,
		ec2SnapshotStatePrefix(reqCtx.AccountID, reqCtx.Region))
	if err != nil {
		return nil, fmt.Errorf("ec2 describeSnapshots list: %w", err)
	}

	// progress is rendered unconditionally — "the progress of the snapshot, as a percentage",
	// which AWS's own DescribeSnapshots example shows as 100% for a completed snapshot — while
	// statusMessage carries omitempty, because AWS documents it as populated only when a copy
	// fails ("this field displays error state details to help you diagnose why the error
	// occurred"). A statusMessage on every snapshot would claim a diagnostic exists for one
	// that succeeded.
	type snapshotItem struct {
		SnapshotID    string       `xml:"snapshotId"`
		VolumeID      string       `xml:"volumeId,omitempty"`
		VolumeSize    int64        `xml:"volumeSize"`
		State         string       `xml:"status"`
		StatusMessage string       `xml:"statusMessage,omitempty"`
		StartTime     string       `xml:"startTime"`
		Progress      string       `xml:"progress"`
		Encrypted     bool         `xml:"encrypted"`
		Description   string       `xml:"description,omitempty"`
		OwnerID       string       `xml:"ownerId"`
		Tags          []ec2TagItem `xml:"tagSet>item"`
	}
	type response struct {
		XMLName   xml.Name       `xml:"DescribeSnapshotsResponse"`
		XMLNS     string         `xml:"xmlns,attr"`
		Snapshots []snapshotItem `xml:"snapshotSet>item"`
		NextToken string         `xml:"nextToken,omitempty"`
	}

	resp := response{XMLNS: "http://ec2.amazonaws.com/doc/2016-11-15/"}
	for _, k := range allKeys {
		data, getErr := p.state.Get(context.Background(), ec2Namespace, k)
		if getErr != nil || data == nil {
			continue
		}
		var snap EC2Snapshot
		if json.Unmarshal(data, &snap) != nil {
			continue
		}
		if !ids.match(snap.SnapshotID) {
			continue
		}
		if !owners.match(snap) || !restorableBy.match(snap) {
			continue
		}
		// The observation is taken — and a seeded countdown advanced — before the filters
		// run, so a snapshot a filter then excludes has still been observed. That is
		// deliberate: the AWS CLI's own snapshot-completed waiter polls
		// `DescribeSnapshots --filters Name=status,Values=completed` and waits for a
		// non-empty answer, so a loop written that way would never advance a countdown that
		// only counted the snapshots it selected.
		observed, obsErr := p.observeSnapshotStatus(snap)
		if obsErr != nil {
			return nil, obsErr
		}
		if !ec2SnapshotMatchesFilters(snap, observed, filters) {
			continue
		}
		resp.Snapshots = append(resp.Snapshots, snapshotItem{
			SnapshotID:    snap.SnapshotID,
			VolumeID:      snap.VolumeID,
			VolumeSize:    snap.VolumeSize,
			State:         observed.State,
			StatusMessage: observed.StateMessage,
			StartTime:     snap.StartTime,
			Progress:      observed.Progress,
			Encrypted:     snap.Encrypted,
			Description:   snap.Description,
			OwnerID:       snap.AccountID,
			Tags:          ec2TagItems(snap.Tags),
		})
	}
	if err := ids.unresolved(); err != nil {
		return nil, err
	}
	// The page is cut after every snapshot has been observed, which is what keeps a seeded
	// progression (#715) independent of the caller's page size: the countdown advances once per
	// observation, so a scan that stopped at the page boundary would spend a different number of
	// observations depending on MaxResults, and a poll loop's seeded transition would land on a
	// different call. Pagination here is a render-time cut and nothing else.
	resp.Snapshots, resp.NextToken = ec2Page(resp.Snapshots, offset, maxResults)
	return ec2XMLResponse(http.StatusOK, resp)
}
