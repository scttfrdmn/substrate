package emulator

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
)

// EKS updates: the record every in-place change produces, DescribeUpdate and ListUpdates, and the
// two cluster updates, UpdateClusterConfig and UpdateClusterVersion. Node group, add-on and identity
// provider config updates are made in their own files through [EKSPlugin.recordUpdate].
//
// An update is applied when it is made unless the update seed in force settles it Failed or
// Cancelled, in which case the resource is left as it was (see eks_progression.go). Its ID is the
// first draw from the request's [IDMint].

// eksUpdateTarget names what an update is of: a cluster, or a node group or add-on under it.
type eksUpdateTarget struct {
	Cluster   string
	Nodegroup string
	Addon     string
}

// recordUpdate mints and stores an update of target, returning it and whether it is to be applied.
func (p *EKSPlugin) recordUpdate(reqCtx *RequestContext, target eksUpdateTarget, typ string, params []EKSUpdateParam) (*EKSUpdate, bool, error) {
	id := reqCtx.IDs.UUID()
	status, errs, err := p.eksSettledUpdate(id)
	if err != nil {
		return nil, false, err
	}
	u := &EKSUpdate{
		ID:            id,
		ClusterName:   target.Cluster,
		NodegroupName: target.Nodegroup,
		AddonName:     target.Addon,
		Status:        status,
		Type:          typ,
		Params:        params,
		Errors:        errs,
		AccountID:     reqCtx.AccountID,
		Region:        reqCtx.Region,
		CreatedAt:     p.eksNow(),
	}
	if err := eksPutRecord(context.Background(), p.state, eksChildKey(eksUpdatePrefix, eksScope(reqCtx), target.Cluster, id), u); err != nil {
		return nil, false, err
	}
	return u, status == "Successful", nil
}

// updateResponse renders an update as the operation that made it answers: InProgress while a seed's
// countdown is pending, otherwise its settled status. It peeks, so the countdown is spent by
// DescribeUpdate alone.
func (p *EKSPlugin) updateResponse(u *EKSUpdate, extra map[string]any) (*AWSResponse, error) {
	seed, seen, err := eksUpdateProgressions.peek(context.Background(), p.state, u.ID)
	if err != nil {
		return nil, fmt.Errorf("eks update response: %w", err)
	}
	status := u.Status
	if seed != nil && seen < seed.PendingObservations {
		status = "InProgress"
	}
	out := map[string]any{"update": eksUpdateWire(u, status)}
	for k, v := range extra {
		out[k] = v
	}
	return eksJSONResponse(out)
}

// eksJSONParam renders a structured update param value as JSON text, the form EKS reports one in.
func eksJSONParam(v any) string {
	b, err := json.Marshal(v)
	if err != nil {
		return ""
	}
	return string(b)
}

// describeUpdate handles DescribeUpdate (GET /clusters/{name}/updates/{updateId}). The optional
// nodegroupName and addonName query parameters say which resource the update is of; an update of a
// different resource is not found. The not-found message is substrate's own.
func (p *EKSPlugin) describeUpdate(reqCtx *RequestContext, req *AWSRequest, pp eksPathParams) (*AWSResponse, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if _, err := p.loadCluster(reqCtx, pp.Cluster); err != nil {
		return nil, err
	}
	var u EKSUpdate
	found, err := eksGetRecord(context.Background(), p.state, eksChildKey(eksUpdatePrefix, eksScope(reqCtx), pp.Cluster, pp.UpdateID), &u)
	if err != nil {
		return nil, err
	}
	ng, addon := req.Params["nodegroupName"], req.Params["addonName"]
	if !found || u.NodegroupName != ng || u.AddonName != addon {
		return nil, eksResourceNotFound("No update found for ID: "+pp.UpdateID+".",
			&eksMembers{Cluster: pp.Cluster, Nodegroup: ng, Addon: addon})
	}
	status, err := p.observeUpdate(&u)
	if err != nil {
		return nil, err
	}
	return eksJSONResponse(map[string]any{"update": eksUpdateWire(&u, status)})
}

// listUpdates handles ListUpdates (GET /clusters/{name}/updates): the IDs of the updates of the
// cluster, or of the node group or add-on its query names, oldest first.
func (p *EKSPlugin) listUpdates(reqCtx *RequestContext, req *AWSRequest, pp eksPathParams) (*AWSResponse, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if _, err := p.loadCluster(reqCtx, pp.Cluster); err != nil {
		return nil, err
	}
	ng, addon := req.Params["nodegroupName"], req.Params["addonName"]
	updates, err := eksListRecords[EKSUpdate](context.Background(), p.state, eksChildPrefix(eksUpdatePrefix, eksScope(reqCtx), pp.Cluster))
	if err != nil {
		return nil, err
	}
	var listed []EKSUpdate
	for _, u := range updates {
		if u.NodegroupName == ng && u.AddonName == addon {
			listed = append(listed, u)
		}
	}
	filter := map[string][]string{"nodegroupName": {ng}, "addonName": {addon}}
	items, next, err := eksPage(req, "ListUpdates", filter, listed, func(u EKSUpdate) string {
		return strconv.FormatInt(u.CreatedAt.UnixNano(), 10) + "/" + u.ID
	})
	if err != nil {
		return nil, err
	}
	ids := make([]string, len(items))
	for i, u := range items {
		ids[i] = u.ID
	}
	return eksPageResponse("updateIds", ids, next)
}

// eksClusterUpdateKind classifies an UpdateClusterConfig request by the UpdateType its members make,
// refusing a request that makes none or more than one. Each request member belongs to one kind.
func eksClusterUpdateKind(in *eksClusterConfigIn) ([]string, error) {
	var kinds []string
	add := func(k string) {
		for _, have := range kinds {
			if have == k {
				return
			}
		}
		kinds = append(kinds, k)
	}
	if v := in.ResourcesVpcConfig; v != nil {
		if v.EndpointPublicAccess != nil || v.EndpointPrivateAccess != nil || v.PublicAccessCidrs != nil {
			add("EndpointAccessUpdate")
		}
		if v.SubnetIDs != nil || v.SecurityGroupIDs != nil {
			add("VpcConfigUpdate")
		}
		if v.ControlPlaneEgressMode != "" {
			add("ControlPlaneEgressUpdate")
		}
	}
	if in.Logging != nil {
		add("LoggingUpdate")
	}
	if in.AccessConfig != nil {
		add("AccessConfigUpdate")
	}
	if in.UpgradePolicy != nil {
		add("UpgradePolicyUpdate")
	}
	if len(in.ZonalShiftConfig) > 0 {
		add("ZonalShiftConfigUpdate")
	}
	if len(in.ComputeConfig) > 0 || len(in.StorageConfig) > 0 || in.KubernetesNetworkConfig != nil {
		add("AutoModeUpdate")
	}
	if len(in.RemoteNetworkConfig) > 0 {
		add("RemoteNetworkConfigUpdate")
	}
	if in.DeletionProtection != nil {
		add("DeletionProtectionUpdate")
	}
	if len(in.ControlPlaneScalingConfig) > 0 {
		add("ControlPlaneScalingConfigUpdate")
	}
	if len(in.KubeAPIServerConfig) > 0 || len(in.KubeSchedulerConfig) > 0 || len(in.KubeControllerManagerConfig) > 0 {
		add("ControlPlaneComponentConfigUpdate")
	}
	switch len(kinds) {
	case 0:
		return nil, eksInvalidParameter("The request specifies no configuration to update.", nil)
	case 1:
		return kinds, nil
	}
	return nil, eksInvalidParameter("Only one type of update can be made per request; this request makes "+strings.Join(kinds, " and ")+".", nil)
}

// eksAuthModeOrder is the order authentication modes may move in: "you can't change the
// authentication mode back to a mode that removes the EKS API and access entries"
// (setting-up-access-entries.html), so CONFIG_MAP may move to API_AND_CONFIG_MAP or API, and
// API_AND_CONFIG_MAP to API.
var eksAuthModeOrder = map[string]int{"CONFIG_MAP": 0, "API_AND_CONFIG_MAP": 1, "API": 2}

// updateClusterConfig handles UpdateClusterConfig (POST /clusters/{name}/update-config).
//
// One kind of change is made per request — a request whose members span two kinds, or that names
// none, is refused with InvalidParameterException (the messages are substrate's own) — and it is
// recorded as an update of the matching UpdateType, with the UpdateParamType params its members
// map to. The cluster must be ACTIVE ([EKSPlugin.requireActiveCluster]).
func (p *EKSPlugin) updateClusterConfig(reqCtx *RequestContext, req *AWSRequest, pp eksPathParams) (*AWSResponse, error) {
	var in eksClusterConfigIn
	if err := eksDecodeBody(req, &in); err != nil {
		return nil, err
	}
	kinds, err := eksClusterUpdateKind(&in)
	if err != nil {
		return nil, err
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	c, err := p.requireActiveCluster(reqCtx, pp.Cluster)
	if err != nil {
		return nil, err
	}
	next := *c
	params, err := p.applyClusterConfig(reqCtx, &next, &in, kinds[0])
	if err != nil {
		return nil, err
	}
	u, apply, err := p.recordUpdate(reqCtx, eksUpdateTarget{Cluster: c.Name}, kinds[0], params)
	if err != nil {
		return nil, err
	}
	if apply {
		if err := eksPutRecord(context.Background(), p.state, eksClusterPrefix+eksScope(reqCtx)+"/"+c.Name, next); err != nil {
			return nil, err
		}
	}
	return p.updateResponse(u, nil)
}

// applyClusterConfig applies one kind of UpdateClusterConfig change to c and returns its params.
func (p *EKSPlugin) applyClusterConfig(reqCtx *RequestContext, c *EKSCluster, in *eksClusterConfigIn, kind string) ([]EKSUpdateParam, error) {
	m := &eksMembers{Cluster: c.Name}
	echo := func(names ...string) []EKSUpdateParam {
		var params []EKSUpdateParam
		if c.Echoed == nil {
			c.Echoed = map[string]json.RawMessage{}
		}
		given := in.echoed()
		for _, name := range names {
			if raw, ok := given[name]; ok {
				c.Echoed[name] = raw
				params = append(params, EKSUpdateParam{Type: strings.ToUpper(name[:1]) + name[1:], Value: string(raw)})
			}
		}
		return params
	}
	switch kind {
	case "EndpointAccessUpdate":
		v := in.ResourcesVpcConfig
		var params []EKSUpdateParam
		if v.EndpointPublicAccess != nil {
			c.VpcConfig.EndpointPublicAccess = *v.EndpointPublicAccess
			params = append(params, EKSUpdateParam{Type: "EndpointPublicAccess", Value: strconv.FormatBool(*v.EndpointPublicAccess)})
		}
		if v.EndpointPrivateAccess != nil {
			c.VpcConfig.EndpointPrivateAccess = *v.EndpointPrivateAccess
			params = append(params, EKSUpdateParam{Type: "EndpointPrivateAccess", Value: strconv.FormatBool(*v.EndpointPrivateAccess)})
		}
		if v.PublicAccessCidrs != nil {
			c.VpcConfig.PublicAccessCidrs = append([]string(nil), v.PublicAccessCidrs...)
			params = append(params, EKSUpdateParam{Type: "PublicAccessCidrs", Value: eksJSONParam(v.PublicAccessCidrs)})
		}
		return params, nil
	case "VpcConfigUpdate":
		v := in.ResourcesVpcConfig
		var params []EKSUpdateParam
		if v.SubnetIDs != nil {
			if _, err := p.resolveSubnets(reqCtx, v.SubnetIDs, c.VpcConfig.VpcID, true, m); err != nil {
				return nil, err
			}
			c.VpcConfig.SubnetIDs = append([]string(nil), v.SubnetIDs...)
			params = append(params, EKSUpdateParam{Type: "Subnets", Value: eksJSONParam(v.SubnetIDs)})
		}
		if v.SecurityGroupIDs != nil {
			if len(v.SecurityGroupIDs) > 5 {
				return nil, eksInvalidParameter("You can specify up to five security groups.", m)
			}
			c.VpcConfig.SecurityGroupIDs = append([]string(nil), v.SecurityGroupIDs...)
			params = append(params, EKSUpdateParam{Type: "SecurityGroups", Value: eksJSONParam(v.SecurityGroupIDs)})
		}
		return params, nil
	case "ControlPlaneEgressUpdate":
		c.VpcConfig.ControlPlaneEgressMode = in.ResourcesVpcConfig.ControlPlaneEgressMode
		return []EKSUpdateParam{{Type: "ControlPlaneEgressMode", Value: c.VpcConfig.ControlPlaneEgressMode}}, nil
	case "LoggingUpdate":
		enabled, err := in.Logging.apply(c.EnabledLogTypes)
		if err != nil {
			return nil, err
		}
		c.EnabledLogTypes = enabled
		return []EKSUpdateParam{{Type: "ClusterLogging", Value: eksJSONParam(eksLoggingWire(enabled))}}, nil
	case "AccessConfigUpdate":
		mode := in.AccessConfig.AuthenticationMode
		if err := eksCheckEnum("accessConfig.authenticationMode", mode, eksAuthenticationModes); err != nil {
			return nil, err
		}
		if mode != "" && eksAuthModeOrder[mode] < eksAuthModeOrder[c.AuthenticationMode] {
			return nil, eksInvalidParameter(fmt.Sprintf("The authentication mode can't be changed from %s to %s.", c.AuthenticationMode, mode), m)
		}
		if mode != "" {
			c.AuthenticationMode = mode
		}
		return []EKSUpdateParam{{Type: "AuthenticationMode", Value: c.AuthenticationMode}}, nil
	case "UpgradePolicyUpdate":
		if err := eksCheckEnum("upgradePolicy.supportType", in.UpgradePolicy.SupportType, eksSupportTypes); err != nil {
			return nil, err
		}
		if in.UpgradePolicy.SupportType != "" {
			c.SupportType = in.UpgradePolicy.SupportType
		}
		return []EKSUpdateParam{{Type: "UpgradePolicy", Value: eksJSONParam(map[string]string{"supportType": c.SupportType})}}, nil
	case "DeletionProtectionUpdate":
		c.DeletionProtection = *in.DeletionProtection
		return []EKSUpdateParam{{Type: "DeletionProtection", Value: strconv.FormatBool(c.DeletionProtection)}}, nil
	case "AutoModeUpdate":
		params := echo("computeConfig", "storageConfig")
		if k := in.KubernetesNetworkConfig; k != nil {
			if len(k.ElasticLoadBalancing) > 0 {
				c.KubernetesNetworkConfig.ElasticLoadBalancing = k.ElasticLoadBalancing
			}
			params = append(params, EKSUpdateParam{Type: "KubernetesNetworkConfig", Value: eksJSONParam(k)})
		}
		return params, nil
	case "ZonalShiftConfigUpdate":
		return echo("zonalShiftConfig"), nil
	case "RemoteNetworkConfigUpdate":
		return echo("remoteNetworkConfig"), nil
	case "ControlPlaneScalingConfigUpdate":
		previous := c.Echoed["controlPlaneScalingConfig"]
		params := []EKSUpdateParam{{Type: "PreviousTier", Value: string(previous)}}
		echo("controlPlaneScalingConfig")
		return append(params, EKSUpdateParam{Type: "UpdatedTier", Value: string(c.Echoed["controlPlaneScalingConfig"])}), nil
	default: // ControlPlaneComponentConfigUpdate
		return echo("kubeApiServerConfig", "kubeSchedulerConfig", "kubeControllerManagerConfig"), nil
	}
}

// updateClusterVersion handles UpdateClusterVersion (POST /clusters/{name}/updates).
//
// The version must be the next minor after the cluster's, and in the catalog: anything else is
// InvalidParameterException "Unsupported Kubernetes minor version update from 1.34 to 1.36", EKS's
// observed wording (linuxhq/ansible-collection-aws#336), which it answers for a skipped, repeated
// or lower version alike. The update reports Version and PlatformVersion params, and moves the
// cluster to the new version's platform version.
func (p *EKSPlugin) updateClusterVersion(reqCtx *RequestContext, req *AWSRequest, pp eksPathParams) (*AWSResponse, error) {
	var in struct {
		Version string `json:"version"`
	}
	if err := eksDecodeBody(req, &in); err != nil {
		return nil, err
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	c, err := p.requireActiveCluster(reqCtx, pp.Cluster)
	if err != nil {
		return nil, err
	}
	m := &eksMembers{Cluster: c.Name}
	if in.Version == "" {
		return nil, eksInvalidParameter("version is required.", m)
	}
	kv, ok := eksLookupVersion(in.Version)
	if !ok || eksMinor(in.Version) != eksMinor(c.Version)+1 {
		return nil, eksInvalidParameter("Unsupported Kubernetes minor version update from "+c.Version+" to "+in.Version, m)
	}
	params := []EKSUpdateParam{{Type: "Version", Value: kv.Version}, {Type: "PlatformVersion", Value: kv.PlatformVersion}}
	u, apply, err := p.recordUpdate(reqCtx, eksUpdateTarget{Cluster: c.Name}, "VersionUpdate", params)
	if err != nil {
		return nil, err
	}
	if apply {
		c.Version, c.PlatformVersion = kv.Version, kv.PlatformVersion
		if err := eksPutRecord(context.Background(), p.state, eksClusterPrefix+eksScope(reqCtx)+"/"+c.Name, c); err != nil {
			return nil, err
		}
	}
	return p.updateResponse(u, nil)
}
