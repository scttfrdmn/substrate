package emulator

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
)

// EKS managed node groups: CreateNodegroup, DescribeNodegroup, ListNodegroups, DeleteNodegroup,
// UpdateNodegroupConfig and UpdateNodegroupVersion.
//
// A node group is recorded intent. It reports the Auto Scaling group EKS would run it in, named
// eks-{nodegroup}-{uuid} as DescribeNodegroup's example shows; the UUID is the one the node group's
// own ARN ends in, which is substrate's reading. No Auto Scaling group, launch template or instance
// exists (#1764 tracks backing one). CreateNodegroup draws one identifier from the request's [IDMint], that UUID.
// When the cluster's authentication mode admits access entries, EKS creates one for the node role
// (managed-node-groups.html); its ARN's UUID comes from the "node-role-access-entry" side stream.

// The node group enumerations (botocore eks service-2.json).
var (
	eksAMITypes = []string{"AL2_x86_64", "AL2_x86_64_GPU", "AL2_ARM_64", "CUSTOM", "BOTTLEROCKET_ARM_64",
		"BOTTLEROCKET_x86_64", "BOTTLEROCKET_ARM_64_FIPS", "BOTTLEROCKET_x86_64_FIPS", "BOTTLEROCKET_ARM_64_NVIDIA",
		"BOTTLEROCKET_x86_64_NVIDIA", "BOTTLEROCKET_ARM_64_NVIDIA_FIPS", "BOTTLEROCKET_x86_64_NVIDIA_FIPS",
		"WINDOWS_CORE_2019_x86_64", "WINDOWS_FULL_2019_x86_64", "WINDOWS_CORE_2022_x86_64", "WINDOWS_FULL_2022_x86_64",
		"WINDOWS_CORE_2025_x86_64", "WINDOWS_FULL_2025_x86_64", "AL2023_x86_64_STANDARD", "AL2023_ARM_64_STANDARD",
		"AL2023_x86_64_NEURON", "AL2023_x86_64_NVIDIA", "AL2023_ARM_64_NVIDIA"}
	eksCapacityTypes    = []string{"ON_DEMAND", "SPOT", "CAPACITY_BLOCK"}
	eksTaintEffects     = []string{"NO_SCHEDULE", "NO_EXECUTE", "PREFER_NO_SCHEDULE"}
	eksUpdateStrategies = []string{"DEFAULT", "MINIMAL"}
)

// eksNodegroupNameMax is the longest node group name EKS accepts, the limit its refusal names.
const eksNodegroupNameMax = 63

// eksDefaultAMIType is the AMI type a node group with none reports. CreateNodegroup's page publishes
// no default; AL2023_x86_64_STANDARD is what EKS was observed choosing (aws/aws-cdk#32211).
const eksDefaultAMIType = "AL2023_x86_64_STANDARD"

// eksNodegroupIn holds the members CreateNodegroup and UpdateNodegroupConfig take.
type eksNodegroupIn struct {
	NodegroupName      string                    `json:"nodegroupName"`
	ScalingConfig      *eksScalingIn             `json:"scalingConfig"`
	DiskSize           *int                      `json:"diskSize"`
	Subnets            []string                  `json:"subnets"`
	InstanceTypes      []string                  `json:"instanceTypes"`
	AMIType            string                    `json:"amiType"`
	NodeRole           string                    `json:"nodeRole"`
	Labels             map[string]string         `json:"labels"`
	Taints             []EKSTaint                `json:"taints"`
	Tags               map[string]string         `json:"tags"`
	LaunchTemplate     *EKSLaunchTemplate        `json:"launchTemplate"`
	UpdateConfig       *EKSNodegroupUpdateConfig `json:"updateConfig"`
	CapacityType       string                    `json:"capacityType"`
	Version            string                    `json:"version"`
	ReleaseVersion     string                    `json:"releaseVersion"`
	RemoteAccess       json.RawMessage           `json:"remoteAccess"`
	NodeRepairConfig   json.RawMessage           `json:"nodeRepairConfig"`
	WarmPoolConfig     json.RawMessage           `json:"warmPoolConfig"`
	ClientRequestToken string                    `json:"clientRequestToken"`
}

// eksScalingIn is NodegroupScalingConfig as a request carries it; each member may be absent.
type eksScalingIn struct {
	MinSize     *int `json:"minSize"`
	MaxSize     *int `json:"maxSize"`
	DesiredSize *int `json:"desiredSize"`
}

// eksCheckScaling refuses sizes outside NodegroupScalingConfig's ranges (minSize and desiredSize
// ZeroCapacity, at least 0; maxSize Capacity, at least 1) or that contradict each other. The
// messages are substrate's own.
func eksCheckScaling(s EKSScalingConfig, m *eksMembers) error {
	if s.MinSize < 0 || s.DesiredSize < 0 || s.MaxSize < 1 {
		return eksInvalidParameter("scalingConfig minSize and desiredSize must be at least 0, and maxSize at least 1.", m)
	}
	if s.MinSize > s.MaxSize || s.DesiredSize < s.MinSize || s.DesiredSize > s.MaxSize {
		return eksInvalidParameter("scalingConfig requires minSize <= desiredSize <= maxSize.", m)
	}
	return nil
}

// eksCheckTaints refuses a taint with no key or an effect outside TaintEffect.
func eksCheckTaints(taints []EKSTaint, m *eksMembers) error {
	for _, t := range taints {
		if t.Key == "" {
			return eksInvalidParameter("A taint's key is required.", m)
		}
		if !slices.Contains(eksTaintEffects, t.Effect) {
			return eksInvalidParameter(fmt.Sprintf("Taint effect %q is not one of %v.", t.Effect, eksTaintEffects), m)
		}
	}
	return nil
}

// eksCheckUpdateConfig refuses an updateConfig naming both of its exclusive members, or values outside
// their ranges (maxUnavailable at least 1, maxUnavailablePercentage 1 to 100).
func eksCheckUpdateConfig(u *EKSNodegroupUpdateConfig, m *eksMembers) error {
	if u == nil {
		return nil
	}
	if u.MaxUnavailable != nil && u.MaxUnavailablePercentage != nil {
		return eksInvalidParameter("updateConfig takes maxUnavailable or maxUnavailablePercentage, not both.", m)
	}
	if (u.MaxUnavailable != nil && *u.MaxUnavailable < 1) ||
		(u.MaxUnavailablePercentage != nil && (*u.MaxUnavailablePercentage < 1 || *u.MaxUnavailablePercentage > 100)) {
		return eksInvalidParameter("updateConfig maxUnavailable must be at least 1, and maxUnavailablePercentage 1 to 100.", m)
	}
	return eksCheckEnum("updateConfig.updateStrategy", u.UpdateStrategy, eksUpdateStrategies)
}

// eksWindowsAMI reports whether an AMI type is a Windows one, whose default disk is 50 GiB.
func eksWindowsAMI(amiType string) bool {
	return strings.HasPrefix(amiType, "WINDOWS_")
}

// createNodegroup handles CreateNodegroup (POST /clusters/{name}/node-groups).
//
// Defaults, from CreateNodegroup's page unless noted: capacityType ON_DEMAND ("By default ... the
// managed node group is provisioned with On-Demand Instances", managed-node-groups.html);
// instanceTypes t3.medium ("If you don't specify an instance type in a launch template or for
// instanceTypes, then t3.medium is used"); diskSize 20, or 50 for Windows ("The default disk size is
// 20 GiB for Linux and Bottlerocket. The default disk size is 50 GiB for Windows"), and none with a
// launch template, which carries its own; version the cluster's, and releaseVersion that version's
// latest AMI; updateConfig maxUnavailable 1, the CLI example's; amiType [eksDefaultAMIType]; and
// scalingConfig minSize 1, maxSize 2, desiredSize 2, which is substrate's reading, since no page
// publishes it.
//
// The refusals whose wording EKS was observed using: a duplicate is ResourceInUseException
// "NodeGroup already exists with name X and cluster name Y" (terraform-aws-modules/terraform-aws-eks
// #1191); a name over 63 characters is "nodeGroupName can't be longer than 63 characters!"; a version
// the cluster cannot run is "Cluster Kubernetes version 1.35 supports the following Nodegroup
// Kubernetes versions: [...]"; diskSize beside a launch template is "Disk size must be specified
// within the launch template"; CUSTOM without one is "Launch template details can't be null for
// Custom ami type node group" (all aws/aws-emulator#816); and an AL2 AMI type on a version after 1.32
// is InvalidRequestException "AMI Type AL2_x86_64 is only supported for kubernetes versions 1.32 or
// earlier" (aws/aws-cdk#39558). Every other message is substrate's own.
func (p *EKSPlugin) createNodegroup(reqCtx *RequestContext, req *AWSRequest, pp eksPathParams) (*AWSResponse, error) {
	var in eksNodegroupIn
	if err := eksDecodeBody(req, &in); err != nil {
		return nil, err
	}
	m := &eksMembers{Cluster: pp.Cluster, Nodegroup: in.NodegroupName}
	if in.NodegroupName == "" {
		return nil, eksInvalidParameter("nodegroupName is required.", m)
	}
	if len(in.NodegroupName) > eksNodegroupNameMax {
		return nil, eksInvalidParameter("nodeGroupName can't be longer than 63 characters!", m)
	}
	if err := eksCheckName("nodegroupName", in.NodegroupName, eksNodegroupNameMax); err != nil {
		return nil, err
	}
	if len(in.Subnets) == 0 {
		return nil, eksInvalidParameter("subnets is required.", m)
	}
	if err := eksCheckRoleARN("nodeRole", in.NodeRole, m); err != nil {
		return nil, err
	}
	amiType := in.AMIType
	if amiType == "" {
		amiType = eksDefaultAMIType
	}
	capacity := in.CapacityType
	if capacity == "" {
		capacity = "ON_DEMAND"
	}
	for _, check := range []error{
		eksCheckEnum("amiType", amiType, eksAMITypes),
		eksCheckEnum("capacityType", capacity, eksCapacityTypes),
		eksCheckTaints(in.Taints, m),
		eksCheckUpdateConfig(in.UpdateConfig, m),
	} {
		if check != nil {
			return nil, check
		}
	}
	scaling := EKSScalingConfig{MinSize: 1, MaxSize: 2, DesiredSize: 2}
	if s := in.ScalingConfig; s != nil {
		if s.MinSize == nil || s.MaxSize == nil || s.DesiredSize == nil {
			// NodegroupScalingConfig: "When creating a node group, you must specify all or none of the
			// properties."
			return nil, eksInvalidParameter("When creating a node group, specify all or none of scalingConfig's minSize, maxSize and desiredSize.", m)
		}
		scaling = EKSScalingConfig{MinSize: *s.MinSize, MaxSize: *s.MaxSize, DesiredSize: *s.DesiredSize}
	}
	if err := eksCheckScaling(scaling, m); err != nil {
		return nil, err
	}
	if in.LaunchTemplate != nil && in.DiskSize != nil {
		return nil, eksInvalidParameter("Disk size must be specified within the launch template", m)
	}
	if amiType == "CUSTOM" && in.LaunchTemplate == nil {
		return nil, eksInvalidParameter("Launch template details can't be null for Custom ami type node group", m)
	}

	p.mu.Lock()
	defer p.mu.Unlock()
	c, err := p.requireActiveCluster(reqCtx, pp.Cluster)
	if err != nil {
		return nil, err
	}
	version := in.Version
	if version == "" {
		version = c.Version
	}
	if allowed := eksNodegroupVersions(c.Version); !slices.Contains(allowed, version) {
		return nil, eksInvalidParameter(fmt.Sprintf("Cluster Kubernetes version %s supports the following Nodegroup Kubernetes versions: [%s]",
			c.Version, strings.Join(allowed, ", ")), m)
	}
	if err := eksRefuseAL2(amiType, version, m); err != nil {
		return nil, err
	}
	ctx := context.Background()
	scope := eksScope(reqCtx)
	key := eksChildKey(eksNodegroupPrefix, scope, c.Name, in.NodegroupName)
	var existing EKSNodegroup
	found, err := eksGetRecord(ctx, p.state, key, &existing)
	if err != nil {
		return nil, err
	}
	if found {
		return nil, eksResourceInUse("NodeGroup already exists with name "+in.NodegroupName+" and cluster name "+c.Name, m)
	}
	if _, err := p.resolveSubnets(reqCtx, in.Subnets, c.VpcConfig.VpcID, false, m); err != nil {
		return nil, err
	}
	lt, err := p.resolveLaunchTemplate(reqCtx, in.LaunchTemplate, m)
	if err != nil {
		return nil, err
	}
	kv, _ := eksLookupVersion(version)
	release := in.ReleaseVersion
	if release == "" {
		release = kv.ReleaseVersion
	}
	uuid := eksUUIDResourceID(reqCtx.IDs)
	now := p.eksNow()
	ng := EKSNodegroup{
		Name:                 in.NodegroupName,
		ARN:                  "arn:aws:eks:" + reqCtx.Region + ":" + reqCtx.AccountID + ":nodegroup/" + c.Name + "/" + in.NodegroupName + "/" + uuid,
		ClusterName:          c.Name,
		Version:              version,
		ReleaseVersion:       release,
		Status:               "ACTIVE",
		CapacityType:         capacity,
		ScalingConfig:        scaling,
		Subnets:              slices.Clone(in.Subnets),
		AMIType:              amiType,
		NodeRole:             in.NodeRole,
		Labels:               in.Labels,
		Taints:               in.Taints,
		LaunchTemplate:       lt,
		UpdateConfig:         EKSNodegroupUpdateConfig{MaxUnavailable: eksIntPtr(1)},
		AutoScalingGroupName: "eks-" + in.NodegroupName + "-" + uuid,
		Echoed:               eksEchoed(map[string]json.RawMessage{"remoteAccess": in.RemoteAccess, "nodeRepairConfig": in.NodeRepairConfig, "warmPoolConfig": in.WarmPoolConfig}),
		Tags:                 in.Tags,
		AccountID:            reqCtx.AccountID,
		Region:               reqCtx.Region,
		CreatedAt:            now,
		ModifiedAt:           now,
	}
	if in.UpdateConfig != nil {
		ng.UpdateConfig = *in.UpdateConfig
	}
	if lt == nil {
		ng.InstanceTypes = []string{"t3.medium"}
		size := 20
		if eksWindowsAMI(amiType) {
			size = 50
		}
		ng.DiskSize = &size
	}
	if len(in.InstanceTypes) > 0 {
		ng.InstanceTypes = slices.Clone(in.InstanceTypes)
	}
	if in.DiskSize != nil {
		ng.DiskSize = in.DiskSize
	}
	if err := eksPutRecord(ctx, p.state, key, ng); err != nil {
		return nil, err
	}
	if c.AuthenticationMode != "CONFIG_MAP" {
		entryType := "EC2_LINUX"
		if eksWindowsAMI(amiType) {
			entryType = "EC2_WINDOWS"
		}
		if err := p.ensureNodeEntry(reqCtx, c, in.NodeRole, entryType, reqCtx.IDs.Stream("node-role-access-entry")); err != nil {
			return nil, err
		}
	}
	obs, err := eksObserve(p, eksNodegroupProgressions, eksSeedID(c.Name, ng.Name), ng.Status, ng.Transition, false)
	if err != nil {
		return nil, err
	}
	return eksJSONResponse(map[string]any{"nodegroup": eksNodegroupWire(&ng, obs)})
}

// eksIntPtr returns a pointer to n.
func eksIntPtr(n int) *int { return &n }

// eksEchoed keeps the echo-only members a request carried, dropping absent and null ones.
func eksEchoed(members map[string]json.RawMessage) map[string]json.RawMessage {
	out := map[string]json.RawMessage{}
	for k, v := range members {
		if len(v) > 0 && string(v) != "null" {
			out[k] = v
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

// resolveLaunchTemplate resolves a node group's launch template in EC2, filling in the name or ID
// the request left out and, when it names no version, the template's default version. A template
// that does not exist is refused with substrate's own message.
func (p *EKSPlugin) resolveLaunchTemplate(reqCtx *RequestContext, in *EKSLaunchTemplate, m *eksMembers) (*EKSLaunchTemplate, error) {
	if in == nil {
		return nil, nil
	}
	if in.ID == "" && in.Name == "" {
		return nil, eksInvalidParameter("launchTemplate requires an id or a name.", m)
	}
	lt := ec2LookupLaunchTemplate(context.Background(), p.state, reqCtx, in.ID, in.Name)
	if lt == nil || (in.Name != "" && lt.LaunchTemplateName != in.Name) {
		return nil, eksInvalidParameter("The launch template "+in.ID+in.Name+" does not exist.", m)
	}
	out := &EKSLaunchTemplate{Name: lt.LaunchTemplateName, ID: lt.LaunchTemplateID, Version: in.Version}
	if out.Version == "" {
		out.Version = strconv.FormatInt(lt.DefaultVersionNum, 10)
	}
	return out, nil
}

// loadNodegroup loads a node group under a cluster, refusing one that does not exist. The message is
// the one EKS was observed answering for a missing node group (mulgadc/spinifex#1684).
func (p *EKSPlugin) loadNodegroup(reqCtx *RequestContext, cluster, name string) (*EKSNodegroup, error) {
	m := &eksMembers{Cluster: cluster, Nodegroup: name}
	if name == "" {
		return nil, eksInvalidParameter("nodegroupName is required.", m)
	}
	var ng EKSNodegroup
	found, err := eksGetRecord(context.Background(), p.state, eksChildKey(eksNodegroupPrefix, eksScope(reqCtx), cluster, name), &ng)
	if err != nil {
		return nil, err
	}
	if !found {
		return nil, eksResourceNotFound("The requested resource does not exist.", m)
	}
	return &ng, nil
}

// observedNodegroup loads a node group and reports it as this read observes it, removing one whose
// seeded delete has run its course.
func (p *EKSPlugin) observedNodegroup(reqCtx *RequestContext, cluster, name string, spend bool) (*EKSNodegroup, eksObservation, error) {
	if _, err := p.loadCluster(reqCtx, cluster); err != nil {
		return nil, eksObservation{}, err
	}
	ng, err := p.loadNodegroup(reqCtx, cluster, name)
	if err != nil {
		return nil, eksObservation{}, err
	}
	id := eksSeedID(cluster, name)
	obs, err := eksObserve(p, eksNodegroupProgressions, id, ng.Status, ng.Transition, spend)
	if err != nil {
		return nil, eksObservation{}, err
	}
	if obs.Gone {
		if err := p.removeChild(eksNodegroupPrefix, reqCtx, cluster, name); err != nil {
			return nil, eksObservation{}, err
		}
		if err := eksNodegroupProgressions.reset(context.Background(), p.state, id); err != nil {
			return nil, eksObservation{}, err
		}
		return nil, eksObservation{}, eksResourceNotFound("The requested resource does not exist.", &eksMembers{Cluster: cluster, Nodegroup: name})
	}
	return ng, obs, nil
}

// removeChild deletes the record of a resource under a cluster.
func (p *EKSPlugin) removeChild(prefix string, reqCtx *RequestContext, cluster, name string) error {
	if err := p.state.Delete(context.Background(), eksNamespace, eksChildKey(prefix, eksScope(reqCtx), cluster, name)); err != nil {
		return fmt.Errorf("eks remove %s%s/%s: %w", prefix, cluster, name, err)
	}
	return nil
}

// describeNodegroup handles DescribeNodegroup (GET /clusters/{name}/node-groups/{nodegroupName}).
func (p *EKSPlugin) describeNodegroup(reqCtx *RequestContext, pp eksPathParams) (*AWSResponse, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	ng, obs, err := p.observedNodegroup(reqCtx, pp.Cluster, pp.Nodegroup, true)
	if err != nil {
		return nil, err
	}
	return eksJSONResponse(map[string]any{"nodegroup": eksNodegroupWire(ng, obs)})
}

// listNodegroups handles ListNodegroups (GET /clusters/{name}/node-groups): the cluster's node group
// names, sorted, each observed.
func (p *EKSPlugin) listNodegroups(reqCtx *RequestContext, req *AWSRequest, pp eksPathParams) (*AWSResponse, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if _, err := p.loadCluster(reqCtx, pp.Cluster); err != nil {
		return nil, err
	}
	groups, err := eksListRecords[EKSNodegroup](context.Background(), p.state, eksChildPrefix(eksNodegroupPrefix, eksScope(reqCtx), pp.Cluster))
	if err != nil {
		return nil, err
	}
	var names []string
	for _, ng := range groups {
		if _, _, err := p.observedNodegroup(reqCtx, pp.Cluster, ng.Name, true); err != nil {
			if eksIsNotFound(err) {
				continue
			}
			return nil, err
		}
		names = append(names, ng.Name)
	}
	items, next, err := eksPage(req, "ListNodegroups", nil, names, func(s string) string { return s })
	if err != nil {
		return nil, err
	}
	return eksPageResponse("nodegroups", items, next)
}

// deleteNodegroup handles DeleteNodegroup (DELETE /clusters/{name}/node-groups/{nodegroupName}). It
// answers the node group DELETING; unseeded the record is removed at once, and under a seed with
// pending observations it is kept for the countdown, as a cluster's is.
func (p *EKSPlugin) deleteNodegroup(reqCtx *RequestContext, pp eksPathParams) (*AWSResponse, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	ng, _, err := p.observedNodegroup(reqCtx, pp.Cluster, pp.Nodegroup, false)
	if err != nil {
		return nil, err
	}
	deleting := eksObservation{Status: eksTransitionDeleting}
	if ng.Transition != eksTransitionDeleting {
		keep, err := eksDeleteKeeps(p, eksNodegroupProgressions, eksSeedID(ng.ClusterName, ng.Name))
		if err != nil {
			return nil, err
		}
		if keep {
			ng.Transition = eksTransitionDeleting
			if err := eksPutRecord(context.Background(), p.state, eksChildKey(eksNodegroupPrefix, eksScope(reqCtx), ng.ClusterName, ng.Name), ng); err != nil {
				return nil, err
			}
		} else if err := p.removeChild(eksNodegroupPrefix, reqCtx, ng.ClusterName, ng.Name); err != nil {
			return nil, err
		}
	}
	return eksJSONResponse(map[string]any{"nodegroup": eksNodegroupWire(ng, deleting)})
}

// requireActiveNodegroup loads a node group for an update, which needs it ACTIVE. The message is
// substrate's own.
func (p *EKSPlugin) requireActiveNodegroup(reqCtx *RequestContext, cluster, name string) (*EKSNodegroup, error) {
	ng, obs, err := p.observedNodegroup(reqCtx, cluster, name, false)
	if err != nil {
		return nil, err
	}
	if obs.Status != "ACTIVE" && obs.Status != "DEGRADED" {
		return nil, eksInvalidRequest("Nodegroup "+name+" is not in ACTIVE status.", &eksMembers{Cluster: cluster, Nodegroup: name})
	}
	return ng, nil
}

// updateNodegroupConfig handles UpdateNodegroupConfig
// (POST /clusters/{name}/node-groups/{nodegroupName}/update-config): labels and taints to add or
// remove, scalingConfig (any of its members), updateConfig, nodeRepairConfig and warmPoolConfig,
// recorded as a ConfigUpdate with a param per changed member.
func (p *EKSPlugin) updateNodegroupConfig(reqCtx *RequestContext, req *AWSRequest, pp eksPathParams) (*AWSResponse, error) {
	var in struct {
		Labels *struct {
			AddOrUpdateLabels map[string]string `json:"addOrUpdateLabels"`
			RemoveLabels      []string          `json:"removeLabels"`
		} `json:"labels"`
		Taints *struct {
			AddOrUpdateTaints []EKSTaint `json:"addOrUpdateTaints"`
			RemoveTaints      []EKSTaint `json:"removeTaints"`
		} `json:"taints"`
		ScalingConfig    *eksScalingIn             `json:"scalingConfig"`
		UpdateConfig     *EKSNodegroupUpdateConfig `json:"updateConfig"`
		NodeRepairConfig json.RawMessage           `json:"nodeRepairConfig"`
		WarmPoolConfig   json.RawMessage           `json:"warmPoolConfig"`
	}
	if err := eksDecodeBody(req, &in); err != nil {
		return nil, err
	}
	m := &eksMembers{Cluster: pp.Cluster, Nodegroup: pp.Nodegroup}
	p.mu.Lock()
	defer p.mu.Unlock()
	if _, err := p.requireActiveCluster(reqCtx, pp.Cluster); err != nil {
		return nil, err
	}
	ng, err := p.requireActiveNodegroup(reqCtx, pp.Cluster, pp.Nodegroup)
	if err != nil {
		return nil, err
	}
	var params []EKSUpdateParam
	if l := in.Labels; l != nil {
		if ng.Labels == nil {
			ng.Labels = map[string]string{}
		}
		if len(l.AddOrUpdateLabels) > 0 {
			for k, v := range l.AddOrUpdateLabels {
				ng.Labels[k] = v
			}
			params = append(params, EKSUpdateParam{Type: "LabelsToAdd", Value: eksJSONParam(l.AddOrUpdateLabels)})
		}
		if len(l.RemoveLabels) > 0 {
			for _, k := range l.RemoveLabels {
				delete(ng.Labels, k)
			}
			params = append(params, EKSUpdateParam{Type: "LabelsToRemove", Value: eksJSONParam(l.RemoveLabels)})
		}
	}
	if t := in.Taints; t != nil {
		if err := eksCheckTaints(t.AddOrUpdateTaints, m); err != nil {
			return nil, err
		}
		if len(t.RemoveTaints) > 0 {
			ng.Taints = slices.DeleteFunc(ng.Taints, func(have EKSTaint) bool {
				return slices.ContainsFunc(t.RemoveTaints, func(r EKSTaint) bool { return r.Key == have.Key && r.Effect == have.Effect })
			})
			params = append(params, EKSUpdateParam{Type: "TaintsToRemove", Value: eksJSONParam(t.RemoveTaints)})
		}
		if len(t.AddOrUpdateTaints) > 0 {
			for _, add := range t.AddOrUpdateTaints {
				ng.Taints = slices.DeleteFunc(ng.Taints, func(have EKSTaint) bool { return have.Key == add.Key && have.Effect == add.Effect })
				ng.Taints = append(ng.Taints, add)
			}
			params = append(params, EKSUpdateParam{Type: "TaintsToAdd", Value: eksJSONParam(t.AddOrUpdateTaints)})
		}
	}
	if s := in.ScalingConfig; s != nil {
		for _, f := range []struct {
			v     *int
			field *int
			typ   string
		}{{s.MinSize, &ng.ScalingConfig.MinSize, "MinSize"}, {s.MaxSize, &ng.ScalingConfig.MaxSize, "MaxSize"}, {s.DesiredSize, &ng.ScalingConfig.DesiredSize, "DesiredSize"}} {
			if f.v != nil {
				*f.field = *f.v
				params = append(params, EKSUpdateParam{Type: f.typ, Value: strconv.Itoa(*f.v)})
			}
		}
		if err := eksCheckScaling(ng.ScalingConfig, m); err != nil {
			return nil, err
		}
	}
	if u := in.UpdateConfig; u != nil {
		if err := eksCheckUpdateConfig(u, m); err != nil {
			return nil, err
		}
		ng.UpdateConfig = *u
		if u.MaxUnavailable != nil {
			params = append(params, EKSUpdateParam{Type: "MaxUnavailable", Value: strconv.Itoa(*u.MaxUnavailable)})
		}
		if u.MaxUnavailablePercentage != nil {
			params = append(params, EKSUpdateParam{Type: "MaxUnavailablePercentage", Value: strconv.Itoa(*u.MaxUnavailablePercentage)})
		}
		if u.UpdateStrategy != "" {
			params = append(params, EKSUpdateParam{Type: "UpdateStrategy", Value: u.UpdateStrategy})
		}
	}
	for _, e := range []struct {
		name, typ string
		raw       json.RawMessage
	}{{"nodeRepairConfig", "NodeRepairConfig", in.NodeRepairConfig}, {"warmPoolConfig", "WarmPoolEnabled", in.WarmPoolConfig}} {
		if len(e.raw) > 0 && string(e.raw) != "null" {
			if ng.Echoed == nil {
				ng.Echoed = map[string]json.RawMessage{}
			}
			ng.Echoed[e.name] = e.raw
			params = append(params, EKSUpdateParam{Type: e.typ, Value: string(e.raw)})
		}
	}
	if len(params) == 0 {
		return nil, eksInvalidParameter("The request specifies no configuration to update.", m)
	}
	return p.commitNodegroupUpdate(reqCtx, ng, "ConfigUpdate", params)
}

// commitNodegroupUpdate records an update of ng and, when it is applied, stores ng as changed.
func (p *EKSPlugin) commitNodegroupUpdate(reqCtx *RequestContext, ng *EKSNodegroup, typ string, params []EKSUpdateParam) (*AWSResponse, error) {
	u, apply, err := p.recordUpdate(reqCtx, eksUpdateTarget{Cluster: ng.ClusterName, Nodegroup: ng.Name}, typ, params)
	if err != nil {
		return nil, err
	}
	if apply {
		ng.ModifiedAt = p.eksNow()
		if err := eksPutRecord(context.Background(), p.state, eksChildKey(eksNodegroupPrefix, eksScope(reqCtx), ng.ClusterName, ng.Name), ng); err != nil {
			return nil, err
		}
	}
	return p.updateResponse(u, nil)
}

// updateNodegroupVersion handles UpdateNodegroupVersion
// (POST /clusters/{name}/node-groups/{nodegroupName}/update-version), a VersionUpdate. version
// defaults to the cluster's, and must be one the cluster accepts for a node group; releaseVersion
// defaults to that version's latest AMI; launchTemplate, when given, moves the group to that template
// version. The version refusal is EKS's observed wording, as on create.
func (p *EKSPlugin) updateNodegroupVersion(reqCtx *RequestContext, req *AWSRequest, pp eksPathParams) (*AWSResponse, error) {
	var in struct {
		Version        string             `json:"version"`
		ReleaseVersion string             `json:"releaseVersion"`
		LaunchTemplate *EKSLaunchTemplate `json:"launchTemplate"`
	}
	if err := eksDecodeBody(req, &in); err != nil {
		return nil, err
	}
	m := &eksMembers{Cluster: pp.Cluster, Nodegroup: pp.Nodegroup}
	p.mu.Lock()
	defer p.mu.Unlock()
	c, err := p.requireActiveCluster(reqCtx, pp.Cluster)
	if err != nil {
		return nil, err
	}
	ng, err := p.requireActiveNodegroup(reqCtx, pp.Cluster, pp.Nodegroup)
	if err != nil {
		return nil, err
	}
	version := in.Version
	if version == "" {
		version = c.Version
	}
	if allowed := eksNodegroupVersions(c.Version); !slices.Contains(allowed, version) {
		return nil, eksInvalidParameter(fmt.Sprintf("Cluster Kubernetes version %s supports the following Nodegroup Kubernetes versions: [%s]",
			c.Version, strings.Join(allowed, ", ")), m)
	}
	if err := eksRefuseAL2(ng.AMIType, version, m); err != nil {
		return nil, err
	}
	kv, _ := eksLookupVersion(version)
	release := in.ReleaseVersion
	if release == "" {
		release = kv.ReleaseVersion
	}
	params := []EKSUpdateParam{{Type: "Version", Value: version}, {Type: "ReleaseVersion", Value: release}}
	if in.LaunchTemplate != nil {
		if ng.LaunchTemplate == nil {
			return nil, eksInvalidParameter("The node group was not created with a launch template.", m)
		}
		lt, err := p.resolveLaunchTemplate(reqCtx, in.LaunchTemplate, m)
		if err != nil {
			return nil, err
		}
		ng.LaunchTemplate = lt
		params = append(params, EKSUpdateParam{Type: "LaunchTemplateName", Value: lt.Name}, EKSUpdateParam{Type: "LaunchTemplateVersion", Value: lt.Version})
	}
	ng.Version, ng.ReleaseVersion = version, release
	return p.commitNodegroupUpdate(reqCtx, ng, "VersionUpdate", params)
}

// eksRefuseAL2 refuses an Amazon Linux 2 AMI type on a Kubernetes version after 1.32, which a create
// and a version update both are: InvalidRequestException "AMI Type AL2_x86_64 is only supported for
// kubernetes versions 1.32 or earlier" (observed, aws/aws-cdk#39558).
func eksRefuseAL2(amiType, version string, m *eksMembers) error {
	if strings.HasPrefix(amiType, "AL2_") && eksMinor(version) > 32 {
		return eksInvalidRequest("AMI Type "+amiType+" is only supported for kubernetes versions 1.32 or earlier", m)
	}
	return nil
}

// eksIsNotFound reports whether err is a not-found refusal, the answer a resource whose seeded
// delete has finished gives a list's observation of it.
func eksIsNotFound(err error) bool {
	var awsErr *AWSError
	return errors.As(err, &awsErr) && (awsErr.Code == "ResourceNotFoundException" || awsErr.Code == "NotFoundException")
}
