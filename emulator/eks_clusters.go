package emulator

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/netip"
	"regexp"
	"slices"
	"strings"
)

// EKS clusters: CreateCluster, DescribeCluster, ListClusters, DeleteCluster, UpdateClusterConfig and
// UpdateClusterVersion.
//
// # What a create mints, in order
//
// CreateCluster draws from the request's [IDMint] in a fixed order, so a replay mints what its
// recording minted: the 32-hex-digit host label the endpoint and the OIDC issuer share, then the 48
// bytes of the certificate-authority placeholder. Every other identifier comes from a side stream
// named for it ([IDMint.Stream]), drawn only when the request needs it: "cluster-security-group"
// for the cluster security group's ID and then its name suffix, "service-ipv6-cidr" for an ipv6
// cluster's service CIDR, and "creator-access-entry" for the creator's access entry ARN.

// eksClusterNamePattern is ClusterName's pattern, "^[0-9A-Za-z][A-Za-z0-9\\-_]*", with length 1 to
// 100 (botocore eks service-2.json).
var eksClusterNamePattern = regexp.MustCompile(`^[0-9A-Za-z][A-Za-z0-9\-_]*$`)

// eksRoleARNPattern is the shape an IAM role ARN takes. EKS's roleArn members carry no pattern in the
// model; a role ARN is what the API reference says each one is, and its existence in IAM is not
// checked, as no other plugin checks a role a resource names.
var eksRoleARNPattern = regexp.MustCompile(`^arn:aws[a-z-]*:iam::\d{12}:role/.+$`)

// eksCheckName refuses a name outside ClusterName's pattern and length, naming the member. The
// message is substrate's own: EKS publishes no wording for it.
func eksCheckName(member, name string, max int) error {
	if name == "" {
		return eksInvalidParameter(member+" is required.", nil)
	}
	if len(name) > max || !eksClusterNamePattern.MatchString(name) {
		return eksInvalidParameter(fmt.Sprintf("%s %q must be 1 to %d characters, begin with a letter or digit and contain only letters, digits, hyphens and underscores.", member, name, max), nil)
	}
	return nil
}

// eksCheckRoleARN refuses a role ARN that is absent or not shaped like an IAM role ARN. The message is
// substrate's own.
func eksCheckRoleARN(member, arn string, m *eksMembers) error {
	if arn == "" {
		return eksInvalidParameter(member+" is required.", m)
	}
	if !eksRoleARNPattern.MatchString(arn) {
		return eksInvalidParameter(fmt.Sprintf("%s %q is not an IAM role ARN.", member, arn), m)
	}
	return nil
}

// eksVpcConfigIn is VpcConfigRequest.
type eksVpcConfigIn struct {
	SubnetIDs              []string `json:"subnetIds"`
	SecurityGroupIDs       []string `json:"securityGroupIds"`
	EndpointPublicAccess   *bool    `json:"endpointPublicAccess"`
	EndpointPrivateAccess  *bool    `json:"endpointPrivateAccess"`
	PublicAccessCidrs      []string `json:"publicAccessCidrs"`
	ControlPlaneEgressMode string   `json:"controlPlaneEgressMode"`
}

// eksLoggingIn is Logging as a request carries it.
type eksLoggingIn struct {
	ClusterLogging []struct {
		Types   []string `json:"types"`
		Enabled *bool    `json:"enabled"`
	} `json:"clusterLogging"`
}

// apply returns enabled with the request's log setups applied: each setup enables or disables its
// types. A type outside LogType is refused.
func (l *eksLoggingIn) apply(enabled []string) ([]string, error) {
	out := slices.Clone(enabled)
	for _, setup := range l.ClusterLogging {
		on := setup.Enabled != nil && *setup.Enabled
		for _, t := range setup.Types {
			if !slices.Contains(eksLogTypes, t) {
				return nil, eksInvalidParameter(fmt.Sprintf("Unknown log type %q; valid types are %v.", t, eksLogTypes), nil)
			}
			if on && !slices.Contains(out, t) {
				out = append(out, t)
			}
			if !on {
				out = slices.DeleteFunc(out, func(s string) bool { return s == t })
			}
		}
	}
	slices.SortFunc(out, func(a, b string) int { return slices.Index(eksLogTypes, a) - slices.Index(eksLogTypes, b) })
	return out, nil
}

// eksKubernetesNetworkIn is KubernetesNetworkConfigRequest.
type eksKubernetesNetworkIn struct {
	ServiceIPv4CIDR      string          `json:"serviceIpv4Cidr"`
	IPFamily             string          `json:"ipFamily"`
	ElasticLoadBalancing json.RawMessage `json:"elasticLoadBalancing"`
}

// eksClusterConfigIn holds the members CreateCluster and UpdateClusterConfig share.
type eksClusterConfigIn struct {
	ResourcesVpcConfig      *eksVpcConfigIn         `json:"resourcesVpcConfig"`
	KubernetesNetworkConfig *eksKubernetesNetworkIn `json:"kubernetesNetworkConfig"`
	Logging                 *eksLoggingIn           `json:"logging"`
	ClientRequestToken      string                  `json:"clientRequestToken"`
	AccessConfig            *struct {
		BootstrapClusterCreatorAdminPermissions *bool  `json:"bootstrapClusterCreatorAdminPermissions"`
		AuthenticationMode                      string `json:"authenticationMode"`
	} `json:"accessConfig"`
	UpgradePolicy *struct {
		SupportType string `json:"supportType"`
	} `json:"upgradePolicy"`
	DeletionProtection          *bool           `json:"deletionProtection"`
	EncryptionConfig            json.RawMessage `json:"encryptionConfig"`
	OutpostConfig               json.RawMessage `json:"outpostConfig"`
	ZonalShiftConfig            json.RawMessage `json:"zonalShiftConfig"`
	RemoteNetworkConfig         json.RawMessage `json:"remoteNetworkConfig"`
	ComputeConfig               json.RawMessage `json:"computeConfig"`
	StorageConfig               json.RawMessage `json:"storageConfig"`
	ControlPlaneScalingConfig   json.RawMessage `json:"controlPlaneScalingConfig"`
	KubeAPIServerConfig         json.RawMessage `json:"kubeApiServerConfig"`
	KubeSchedulerConfig         json.RawMessage `json:"kubeSchedulerConfig"`
	KubeControllerManagerConfig json.RawMessage `json:"kubeControllerManagerConfig"`
}

// echoed returns the echo-only members the request carried, by wire name.
func (in *eksClusterConfigIn) echoed() map[string]json.RawMessage {
	out := map[string]json.RawMessage{}
	for name, raw := range map[string]json.RawMessage{
		"encryptionConfig": in.EncryptionConfig, "outpostConfig": in.OutpostConfig,
		"zonalShiftConfig": in.ZonalShiftConfig, "remoteNetworkConfig": in.RemoteNetworkConfig,
		"computeConfig": in.ComputeConfig, "storageConfig": in.StorageConfig,
		"controlPlaneScalingConfig": in.ControlPlaneScalingConfig, "kubeApiServerConfig": in.KubeAPIServerConfig,
		"kubeSchedulerConfig": in.KubeSchedulerConfig, "kubeControllerManagerConfig": in.KubeControllerManagerConfig,
	} {
		if len(raw) > 0 && string(raw) != "null" {
			out[name] = raw
		}
	}
	return out
}

// The enumerations a cluster's own members validate against (botocore eks service-2.json).
var (
	eksAuthenticationModes = []string{"API", "API_AND_CONFIG_MAP", "CONFIG_MAP"}
	eksSupportTypes        = []string{"STANDARD", "EXTENDED"}
	eksIPFamilies          = []string{"ipv4", "ipv6"}
)

// eksCheckEnum refuses a value outside a published enumeration; empty is accepted. The message is
// substrate's own.
func eksCheckEnum(member, value string, published []string) error {
	if value != "" && !slices.Contains(published, value) {
		return eksInvalidParameter(fmt.Sprintf("%s %q is not one of %v.", member, value, published), nil)
	}
	return nil
}

// eksDefaultAuthenticationMode is accessConfig.authenticationMode's default for a cluster created
// through the API: "If you create a cluster by using the EKS API, AWS SDKs, or AWS CloudFormation,
// the default is CONFIG_MAP" (API_CreateAccessConfigRequest).
const eksDefaultAuthenticationMode = "CONFIG_MAP"

// eksDefaultSupportType is upgradePolicy.supportType's default: "The default value is EXTENDED"
// (API_UpgradePolicyRequest).
const eksDefaultSupportType = "EXTENDED"

// createCluster handles CreateCluster (POST /clusters).
//
// The refusals, in the order they are checked:
//
//   - name, roleArn and resourcesVpcConfig are required (CreateClusterRequest's required list), and
//     name follows ClusterName's pattern; the messages are substrate's own.
//   - version, when given, must be in the catalog ([eksKubernetesVersions]): InvalidParameterException
//     "unsupported Kubernetes version 1.30", EKS's observed wording.
//   - the enumerated members and a given serviceIpv4Cidr are checked ([eksServiceCIDR]).
//   - a name in use is ResourceInUseException "Cluster already exists with name: X", the wording the
//     Terraform AWS module records EKS answering.
//   - each subnet must exist in EC2: InvalidParameterException "The subnet ID 'subnet-x' does not
//     exist", EKS's observed wording; the subnets must share one VPC ("Subnets specified must belong
//     to the VPC", observed); and they must span two Availability Zones ("Subnets specified must be
//     in at least two different AZs", observed). CreateCluster's page: "You must specify at least two
//     subnets."
//
// Then the cluster security group is created in the subnets' VPC (see [EKSPlugin.createClusterSG]),
// the record is written, and, when the authentication mode admits access entries and
// bootstrapClusterCreatorAdminPermissions is true (its default), the caller's access entry is
// created with AmazonEKSClusterAdminPolicy at cluster scope ([EKSPlugin.bootstrapCreatorEntry]).
func (p *EKSPlugin) createCluster(reqCtx *RequestContext, req *AWSRequest) (*AWSResponse, error) {
	var in struct {
		Name    string            `json:"name"`
		Version string            `json:"version"`
		RoleARN string            `json:"roleArn"`
		Tags    map[string]string `json:"tags"`
		eksClusterConfigIn
	}
	if err := eksDecodeBody(req, &in); err != nil {
		return nil, err
	}
	if err := eksCheckName("name", in.Name, 100); err != nil {
		return nil, err
	}
	m := &eksMembers{Cluster: in.Name}
	if err := eksCheckRoleARN("roleArn", in.RoleARN, m); err != nil {
		return nil, err
	}
	if in.ResourcesVpcConfig == nil {
		return nil, eksInvalidParameter("resourcesVpcConfig is required.", m)
	}
	version := in.Version
	if version == "" {
		version = eksDefaultKubernetesVersion
	}
	kv, ok := eksLookupVersion(version)
	if !ok {
		// Observed wording (aws/aws-emulator#816).
		return nil, eksInvalidParameter("unsupported Kubernetes version "+version, m)
	}
	mode := eksDefaultAuthenticationMode
	bootstrap := true
	if ac := in.AccessConfig; ac != nil {
		if ac.AuthenticationMode != "" {
			mode = ac.AuthenticationMode
		}
		if ac.BootstrapClusterCreatorAdminPermissions != nil {
			bootstrap = *ac.BootstrapClusterCreatorAdminPermissions
		}
	}
	support := eksDefaultSupportType
	if in.UpgradePolicy != nil && in.UpgradePolicy.SupportType != "" {
		support = in.UpgradePolicy.SupportType
	}
	ipFamily := "ipv4"
	var knc eksKubernetesNetworkIn
	if in.KubernetesNetworkConfig != nil {
		knc = *in.KubernetesNetworkConfig
		if knc.IPFamily != "" {
			ipFamily = knc.IPFamily
		}
	}
	for _, check := range []error{
		eksCheckEnum("accessConfig.authenticationMode", mode, eksAuthenticationModes),
		eksCheckEnum("upgradePolicy.supportType", support, eksSupportTypes),
		eksCheckEnum("kubernetesNetworkConfig.ipFamily", ipFamily, eksIPFamilies),
	} {
		if check != nil {
			return nil, check
		}
	}
	if len(in.ResourcesVpcConfig.SecurityGroupIDs) > 5 {
		// CreateCluster's page: "You can specify up to five security groups." The message is
		// substrate's own.
		return nil, eksInvalidParameter("You can specify up to five security groups.", m)
	}
	var logTypes []string
	if in.Logging != nil {
		var err error
		if logTypes, err = in.Logging.apply(nil); err != nil {
			return nil, err
		}
	}

	p.mu.Lock()
	defer p.mu.Unlock()
	ctx := context.Background()
	scope := eksScope(reqCtx)
	var existing EKSCluster
	found, err := eksGetRecord(ctx, p.state, eksClusterPrefix+scope+"/"+in.Name, &existing)
	if err != nil {
		return nil, err
	}
	if found {
		// Observed wording (terraform-aws-modules/terraform-aws-eks#2253).
		return nil, eksResourceInUse("Cluster already exists with name: "+in.Name, m)
	}
	vpcID, err := p.resolveSubnets(reqCtx, in.ResourcesVpcConfig.SubnetIDs, "", true, m)
	if err != nil {
		return nil, err
	}
	vpcCIDR, err := ec2LookupVPCCIDR(ctx, p.state, reqCtx, vpcID)
	if err != nil {
		return nil, err
	}
	serviceCIDR, err := eksServiceCIDR(knc.ServiceIPv4CIDR, vpcCIDR, m)
	if err != nil {
		return nil, err
	}

	hostID := reqCtx.IDs.Chars(32, "0123456789ABCDEF")
	ca := eksCertificatePlaceholder(reqCtx.IDs.Base64(48))
	c := EKSCluster{
		Name:                     in.Name,
		ARN:                      "arn:aws:eks:" + reqCtx.Region + ":" + reqCtx.AccountID + ":cluster/" + in.Name,
		Version:                  kv.Version,
		PlatformVersion:          kv.PlatformVersion,
		RoleARN:                  in.RoleARN,
		Endpoint:                 "https://" + hostID + ".yl4." + reqCtx.Region + ".eks.amazonaws.com",
		CertificateAuthorityData: ca,
		OIDCIssuer:               "https://oidc.eks." + reqCtx.Region + ".amazonaws.com/id/" + hostID,
		Status:                   "ACTIVE",
		VpcConfig:                eksNewVpcConfig(in.ResourcesVpcConfig, vpcID),
		KubernetesNetworkConfig: EKSKubernetesNetworkConfig{
			ServiceIPv4CIDR: serviceCIDR, IPFamily: ipFamily, ElasticLoadBalancing: knc.ElasticLoadBalancing,
		},
		EnabledLogTypes:    logTypes,
		AuthenticationMode: mode,
		SupportType:        support,
		DeletionProtection: in.DeletionProtection != nil && *in.DeletionProtection,
		ClientRequestToken: in.ClientRequestToken,
		Echoed:             in.echoed(),
		Tags:               in.Tags,
		AccountID:          reqCtx.AccountID,
		Region:             reqCtx.Region,
		CreatedAt:          p.eksNow(),
	}
	if ipFamily == "ipv6" {
		c.KubernetesNetworkConfig.ServiceIPv4CIDR = ""
		c.KubernetesNetworkConfig.ServiceIPv6CIDR = eksServiceIPv6CIDR(reqCtx.IDs.Stream("service-ipv6-cidr"))
	}
	sgID, err := p.createClusterSG(reqCtx, &c)
	if err != nil {
		return nil, err
	}
	c.VpcConfig.ClusterSecurityGroupID = sgID
	key := eksClusterPrefix + scope + "/" + c.Name
	if err := eksPutRecord(ctx, p.state, key, c); err != nil {
		return nil, errors.Join(err, p.deleteClusterSG(reqCtx, sgID))
	}
	// A failure past this point removes what the create wrote: the record, the creator's entry and
	// the cluster security group ([EKSPlugin.removeClusterChildren]).
	undo := func(err error) error {
		return errors.Join(err, p.removeClusterChildren(reqCtx, &c), p.state.Delete(ctx, eksNamespace, key))
	}
	if bootstrap && mode != "CONFIG_MAP" {
		if err := p.bootstrapCreatorEntry(reqCtx, &c); err != nil {
			return nil, undo(err)
		}
	}
	obs, err := eksObserve(p, eksClusterProgressions, c.Name, c.Status, c.Transition, false)
	if err != nil {
		return nil, undo(err)
	}
	return eksJSONResponse(map[string]any{"cluster": eksClusterWire(&c, obs)})
}

// eksNewVpcConfig builds a cluster's resourcesVpcConfig from the request, with the defaults
// VpcConfigRequest publishes: endpointPublicAccess "The default value for this parameter is true",
// endpointPrivateAccess "The default value for this parameter is false", and publicAccessCidrs "The
// default value is 0.0.0.0/0".
func eksNewVpcConfig(in *eksVpcConfigIn, vpcID string) EKSVpcConfig {
	vc := EKSVpcConfig{
		SubnetIDs:              slices.Clone(in.SubnetIDs),
		SecurityGroupIDs:       slices.Clone(in.SecurityGroupIDs),
		VpcID:                  vpcID,
		EndpointPublicAccess:   true,
		PublicAccessCidrs:      []string{"0.0.0.0/0"},
		ControlPlaneEgressMode: in.ControlPlaneEgressMode,
	}
	if in.EndpointPublicAccess != nil {
		vc.EndpointPublicAccess = *in.EndpointPublicAccess
	}
	if in.EndpointPrivateAccess != nil {
		vc.EndpointPrivateAccess = *in.EndpointPrivateAccess
	}
	if len(in.PublicAccessCidrs) > 0 {
		vc.PublicAccessCidrs = slices.Clone(in.PublicAccessCidrs)
	}
	return vc
}

// resolveSubnets checks that every subnet exists in EC2 and that they share one VPC, and returns it.
// wantVPC, when set, is the VPC they must be in. twoZones requires two distinct Availability Zones,
// as a cluster's subnets do.
func (p *EKSPlugin) resolveSubnets(reqCtx *RequestContext, subnets []string, wantVPC string, twoZones bool, m *eksMembers) (string, error) {
	vpcID := wantVPC
	var zones []string
	for _, id := range subnets {
		facts, found, err := ec2LookupSubnet(context.Background(), p.state, reqCtx, id)
		if err != nil {
			return "", err
		}
		if !found {
			// Observed wording (aws/aws-emulator#816), EC2's own message wrapped by EKS.
			return "", eksInvalidParameter("The subnet ID '"+id+"' does not exist", m)
		}
		if vpcID == "" {
			vpcID = facts.VpcID
		}
		if facts.VpcID != vpcID {
			// Observed wording (aws/aws-emulator#816).
			return "", eksInvalidParameter("Subnets specified must belong to the VPC", m)
		}
		if !slices.Contains(zones, facts.AvailabilityZone) {
			zones = append(zones, facts.AvailabilityZone)
		}
	}
	if twoZones && len(zones) < 2 {
		// Observed wording (pulumi/pulumi-eks#311).
		return "", eksInvalidParameter("Subnets specified must be in at least two different AZs", m)
	}
	return vpcID, nil
}

// eksServiceCIDR returns the cluster's service IPv4 CIDR: given, checked against the rules
// KubernetesNetworkConfigRequest publishes for serviceIpv4Cidr — within 10.0.0.0/8, 172.16.0.0/12 or
// 192.168.0.0/16, a block between /24 and /12, and not overlapping the VPC — or the default.
//
// The page gives the default as "either the 10.100.0.0/16 or 172.20.0.0/16 CIDR blocks" without the
// rule between them. The rule here is the one amazon-eks-ami's bootstrap.sh applies to derive the
// cluster DNS address — 172.20.0.10 when the VPC's CIDR is in 10.0.0.0/8, 10.100.0.10 otherwise —
// which is observed rather than published. The refusal messages are substrate's own.
func eksServiceCIDR(given, vpcCIDR string, m *eksMembers) (string, error) {
	if given == "" {
		if strings.HasPrefix(vpcCIDR, "10.") {
			return "172.20.0.0/16", nil
		}
		return "10.100.0.0/16", nil
	}
	prefix, err := netip.ParsePrefix(given)
	if err != nil || !prefix.Addr().Is4() || prefix.Masked() != prefix {
		return "", eksInvalidParameter(fmt.Sprintf("serviceIpv4Cidr %q is not an IPv4 CIDR block.", given), m)
	}
	private := false
	for _, block := range []string{"10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16"} {
		b := netip.MustParsePrefix(block)
		if b.Contains(prefix.Addr()) && prefix.Bits() >= b.Bits() {
			private = true
		}
	}
	if !private || prefix.Bits() < 12 || prefix.Bits() > 24 {
		return "", eksInvalidParameter(fmt.Sprintf("serviceIpv4Cidr %q must be a block between /24 and /12 within 10.0.0.0/8, 172.16.0.0/12 or 192.168.0.0/16.", given), m)
	}
	if vpc, err := netip.ParsePrefix(vpcCIDR); err == nil && vpc.Overlaps(prefix) {
		return "", eksInvalidParameter(fmt.Sprintf("serviceIpv4Cidr %q overlaps the VPC's CIDR block %s.", given, vpcCIDR), m)
	}
	return given, nil
}

// eksServiceIPv6CIDR mints an ipv6 cluster's service CIDR: a /108 in the unique local range fc00::/7,
// the form EKS assigns. EKS publishes no rule for its value.
func eksServiceIPv6CIDR(m *IDMint) string {
	h := m.Hex(5)
	return "fd" + h[0:2] + ":" + h[2:6] + ":" + h[6:10] + "::/108"
}

// eksCertificatePlaceholder renders the certificateAuthority.data a cluster reports: base64 of a
// PEM-framed block of minted bytes. It is shaped like the real value but is not a certificate,
// because no Kubernetes API server stands behind the endpoint to present one.
func eksCertificatePlaceholder(body string) string {
	pem := "-----BEGIN CERTIFICATE-----\n" + body + "\n-----END CERTIFICATE-----\n"
	return base64.StdEncoding.EncodeToString([]byte(pem))
}

// loadCluster loads a cluster by name, refusing one that does not exist.
func (p *EKSPlugin) loadCluster(reqCtx *RequestContext, name string) (*EKSCluster, error) {
	if name == "" {
		return nil, eksInvalidParameter("name is required.", nil)
	}
	var c EKSCluster
	found, err := eksGetRecord(context.Background(), p.state, eksClusterPrefix+eksScope(reqCtx)+"/"+name, &c)
	if err != nil {
		return nil, err
	}
	if !found {
		return nil, eksClusterNotFound(name)
	}
	return &c, nil
}

// observedCluster loads a cluster and reports it as this read observes it. A cluster whose seeded
// delete has run its course is removed here and answers not found, as a deleted one does.
func (p *EKSPlugin) observedCluster(reqCtx *RequestContext, name string, spend bool) (*EKSCluster, eksObservation, error) {
	c, err := p.loadCluster(reqCtx, name)
	if err != nil {
		return nil, eksObservation{}, err
	}
	obs, err := eksObserve(p, eksClusterProgressions, c.Name, c.Status, c.Transition, spend)
	if err != nil {
		return nil, eksObservation{}, err
	}
	if obs.Gone {
		if err := p.state.Delete(context.Background(), eksNamespace, eksClusterPrefix+eksScope(reqCtx)+"/"+c.Name); err != nil {
			return nil, eksObservation{}, fmt.Errorf("eks remove cluster: %w", err)
		}
		if err := eksClusterProgressions.reset(context.Background(), p.state, c.Name); err != nil {
			return nil, eksObservation{}, err
		}
		return nil, eksObservation{}, eksClusterNotFound(name)
	}
	return c, obs, nil
}

// requireActiveCluster loads a cluster for an operation that needs it ACTIVE, peeking at its status.
// One in any other status is InvalidRequestException "Cluster 'X' is not in ACTIVE status", EKS's
// observed wording (eksctl-io/eksctl#2244).
func (p *EKSPlugin) requireActiveCluster(reqCtx *RequestContext, name string) (*EKSCluster, error) {
	c, obs, err := p.observedCluster(reqCtx, name, false)
	if err != nil {
		return nil, err
	}
	if obs.Status != "ACTIVE" {
		return nil, eksInvalidRequest("Cluster '"+name+"' is not in ACTIVE status", &eksMembers{Cluster: name})
	}
	return c, nil
}

// describeCluster handles DescribeCluster (GET /clusters/{name}).
func (p *EKSPlugin) describeCluster(reqCtx *RequestContext, pp eksPathParams) (*AWSResponse, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	c, obs, err := p.observedCluster(reqCtx, pp.Cluster, true)
	if err != nil {
		return nil, err
	}
	return eksJSONResponse(map[string]any{"cluster": eksClusterWire(c, obs)})
}

// listClusters handles ListClusters (GET /clusters): the names in the account and Region, sorted, in
// pages of maxResults. Each listed cluster is observed, so one whose seeded delete has finished is
// dropped. The include parameter names connected clusters, which substrate does not model, so it
// selects nothing more.
func (p *EKSPlugin) listClusters(reqCtx *RequestContext, req *AWSRequest) (*AWSResponse, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	clusters, err := eksListRecords[EKSCluster](context.Background(), p.state, eksClusterPrefix+eksScope(reqCtx)+"/")
	if err != nil {
		return nil, err
	}
	names := make([]string, 0, len(clusters))
	for _, c := range clusters {
		if _, _, err := p.observedCluster(reqCtx, c.Name, true); err != nil {
			if eksIsNotFound(err) {
				continue
			}
			return nil, err
		}
		names = append(names, c.Name)
	}
	items, next, err := eksPage(req, "ListClusters", nil, names, func(s string) string { return s })
	if err != nil {
		return nil, err
	}
	return eksPageResponse("clusters", items, next)
}

// deleteCluster handles DeleteCluster (DELETE /clusters/{name}).
//
// A cluster with deletion protection on is refused with InvalidRequestException (the message is
// substrate's own), and one with node groups or Fargate profiles with ResourceInUseException:
// "Cluster has nodegroups attached" is EKS's observed wording (hashicorp/terraform#37560); the
// Fargate wording is substrate's own. Its add-ons, access entries, identity provider configs and
// updates are deleted with it, and so is its cluster security group in EC2.
//
// Unseeded, the record is removed at once and the response's DELETING is the one observation of the
// deleting cluster. Under a seed with pending observations the record is kept, marked DELETING, and
// its countdown restarted. A second delete of a cluster already deleting answers it again.
func (p *EKSPlugin) deleteCluster(reqCtx *RequestContext, pp eksPathParams) (*AWSResponse, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	c, _, err := p.observedCluster(reqCtx, pp.Cluster, false)
	if err != nil {
		return nil, err
	}
	deleting := eksObservation{Status: eksTransitionDeleting}
	if c.Transition == eksTransitionDeleting {
		return eksJSONResponse(map[string]any{"cluster": eksClusterWire(c, deleting)})
	}
	m := &eksMembers{Cluster: c.Name}
	if c.DeletionProtection {
		return nil, eksInvalidRequest("Cluster "+c.Name+" has deletion protection enabled. Disable it with UpdateClusterConfig before deleting the cluster.", m)
	}
	ctx := context.Background()
	scope := eksScope(reqCtx)
	for _, child := range []struct {
		prefix, message string
	}{
		{eksNodegroupPrefix, "Cluster has nodegroups attached"},
		{eksFargateProfilePrefix, "Cluster has fargate profiles attached"},
	} {
		keys, err := p.state.List(ctx, eksNamespace, eksChildPrefix(child.prefix, scope, c.Name))
		if err != nil {
			return nil, fmt.Errorf("eks deleteCluster list children: %w", err)
		}
		if len(keys) > 0 {
			return nil, eksResourceInUse(child.message, m)
		}
	}
	if err := p.removeClusterChildren(reqCtx, c); err != nil {
		return nil, err
	}
	keep, err := eksDeleteKeeps(p, eksClusterProgressions, c.Name)
	if err != nil {
		return nil, err
	}
	key := eksClusterPrefix + scope + "/" + c.Name
	if keep {
		c.Transition = eksTransitionDeleting
		if err := eksPutRecord(ctx, p.state, key, c); err != nil {
			return nil, err
		}
	} else if err := p.state.Delete(ctx, eksNamespace, key); err != nil {
		return nil, fmt.Errorf("eks deleteCluster: %w", err)
	}
	return eksJSONResponse(map[string]any{"cluster": eksClusterWire(c, deleting)})
}

// removeClusterChildren deletes what goes with a cluster: its add-ons, access entries, identity
// provider configs and updates, and its cluster security group.
func (p *EKSPlugin) removeClusterChildren(reqCtx *RequestContext, c *EKSCluster) error {
	ctx := context.Background()
	scope := eksScope(reqCtx)
	addons, err := eksListRecords[EKSAddon](ctx, p.state, eksChildPrefix(eksAddonPrefix, scope, c.Name))
	if err != nil {
		return err
	}
	for _, a := range addons {
		if err := eksAddonProgressions.reset(ctx, p.state, eksSeedID(c.Name, a.Name)); err != nil {
			return err
		}
	}
	for _, prefix := range []string{eksAddonPrefix, eksAccessEntryPrefix, eksIDPConfigPrefix, eksUpdatePrefix} {
		if err := eksDeletePrefix(ctx, p.state, eksChildPrefix(prefix, scope, c.Name)); err != nil {
			return err
		}
	}
	return p.deleteClusterSG(reqCtx, c.VpcConfig.ClusterSecurityGroupID)
}
