package emulator

import (
	"context"
	"encoding/json"
	"slices"
	"strconv"
)

// EKS add-ons: CreateAddon, DescribeAddon, ListAddons, UpdateAddon, DeleteAddon and
// DescribeAddonVersions.
//
// An add-on is recorded intent: its version, role and configuration values are stored and
// reported, and nothing is installed. The add-ons and versions accepted are [eksAddonCatalog]'s.
// CreateAddon draws one identifier from the request's [IDMint], the UUID its ARN ends in; UpdateAddon
// draws the update's ID.

// eksResolveConflicts is the ResolveConflicts enumeration (botocore eks service-2.json).
var eksResolveConflicts = []string{"OVERWRITE", "NONE", "PRESERVE"}

// eksAddonNotFound is the refusal for an add-on that does not exist: ResourceNotFoundException "The
// requested resource does not exist.", the wording DescribeAddon was observed answering
// (DataDog/datadog-operator#3560, aws/eks-node-monitoring-agent#276).
func eksAddonNotFound(cluster, name string) *AWSError {
	return eksResourceNotFound("The requested resource does not exist.", &eksMembers{Cluster: cluster, Addon: name})
}

// eksAddonVersionUnsupported is the refusal for an addonVersion the catalog does not list for the
// cluster's Kubernetes version: InvalidParameterException "Addon version specified is not supported"
// (hashicorp/terraform-provider-aws#33385, aws/aws-sdk-go-v2#2554).
func eksAddonVersionUnsupported(cluster, name string) *AWSError {
	return eksInvalidParameter("Addon version specified is not supported", &eksMembers{Cluster: cluster, Addon: name})
}

// createAddon handles CreateAddon (POST /clusters/{name}/addons).
//
// The add-on must be in the catalog for the cluster's Kubernetes version, or the create is
// InvalidParameterException "Addon X specified is not supported in V kubernetes version", EKS's
// observed wording (aws/aws-emulator#816); a named addonVersion must be one of its versions for that
// Kubernetes version ([eksAddonVersionUnsupported]); absent, it is the catalog's default. A name in
// use is ResourceInUseException "Addon already exists." (crossplane-contrib/provider-aws#1310,
// eksctl-io/eksctl#5444). configurationValues is stored unvalidated: its schema is the add-on's
// (DescribeAddonConfiguration), which substrate does not carry.
//
// podIdentityAssociations is refused: substrate does not model EKS Pod Identity, and accepting the
// member would report associations that do not exist (TODO(#1767): model Pod Identity associations).
func (p *EKSPlugin) createAddon(reqCtx *RequestContext, req *AWSRequest, pp eksPathParams) (*AWSResponse, error) {
	var in struct {
		AddonName               string            `json:"addonName"`
		AddonVersion            string            `json:"addonVersion"`
		ServiceAccountRoleARN   string            `json:"serviceAccountRoleArn"`
		ResolveConflicts        string            `json:"resolveConflicts"`
		ClientRequestToken      string            `json:"clientRequestToken"`
		Tags                    map[string]string `json:"tags"`
		ConfigurationValues     string            `json:"configurationValues"`
		PodIdentityAssociations json.RawMessage   `json:"podIdentityAssociations"`
		NamespaceConfig         json.RawMessage   `json:"namespaceConfig"`
	}
	if err := eksDecodeBody(req, &in); err != nil {
		return nil, err
	}
	m := &eksMembers{Cluster: pp.Cluster, Addon: in.AddonName}
	if in.AddonName == "" {
		return nil, eksInvalidParameter("addonName is required.", m)
	}
	if in.ServiceAccountRoleARN != "" {
		if err := eksCheckRoleARN("serviceAccountRoleArn", in.ServiceAccountRoleARN, m); err != nil {
			return nil, err
		}
	}
	if err := eksCheckEnum("resolveConflicts", in.ResolveConflicts, eksResolveConflicts); err != nil {
		return nil, err
	}
	if err := eksRefusePodIdentity(in.PodIdentityAssociations, m); err != nil {
		return nil, err
	}

	p.mu.Lock()
	defer p.mu.Unlock()
	c, err := p.requireActiveCluster(reqCtx, pp.Cluster)
	if err != nil {
		return nil, err
	}
	entry, known := eksLookupAddon(in.AddonName)
	defaultVersion, supported := entry.defaultFor(c.Version)
	if !known || !supported {
		return nil, eksInvalidParameter("Addon "+in.AddonName+" specified is not supported in "+c.Version+" kubernetes version", m)
	}
	version := in.AddonVersion
	if version == "" {
		version = defaultVersion
	} else if !entry.supports(version, c.Version) {
		return nil, eksAddonVersionUnsupported(c.Name, in.AddonName)
	}
	ctx := context.Background()
	key := eksChildKey(eksAddonPrefix, eksScope(reqCtx), c.Name, in.AddonName)
	var existing EKSAddon
	found, err := eksGetRecord(ctx, p.state, key, &existing)
	if err != nil {
		return nil, err
	}
	if found {
		return nil, eksResourceInUse("Addon already exists.", m)
	}
	now := p.eksNow()
	a := EKSAddon{
		Name:                  in.AddonName,
		ClusterName:           c.Name,
		ARN:                   "arn:aws:eks:" + reqCtx.Region + ":" + reqCtx.AccountID + ":addon/" + c.Name + "/" + in.AddonName + "/" + eksUUIDResourceID(reqCtx.IDs),
		Version:               version,
		Status:                "ACTIVE",
		ServiceAccountRoleARN: in.ServiceAccountRoleARN,
		ConfigurationValues:   in.ConfigurationValues,
		Echoed:                eksEchoed(map[string]json.RawMessage{"namespaceConfig": in.NamespaceConfig}),
		Tags:                  in.Tags,
		AccountID:             reqCtx.AccountID,
		Region:                reqCtx.Region,
		CreatedAt:             now,
		ModifiedAt:            now,
	}
	if err := eksPutRecord(ctx, p.state, key, a); err != nil {
		return nil, err
	}
	obs, err := eksObserve(p, eksAddonProgressions, eksSeedID(c.Name, a.Name), a.Status, a.Transition, false)
	if err != nil {
		return nil, err
	}
	return eksJSONResponse(map[string]any{"addon": eksAddonWire(&a, obs)})
}

// eksRefusePodIdentity refuses a non-empty podIdentityAssociations member, which substrate does not
// model. The message is substrate's own.
func eksRefusePodIdentity(raw json.RawMessage, m *eksMembers) error {
	var list []json.RawMessage
	if len(raw) == 0 || string(raw) == "null" || (json.Unmarshal(raw, &list) == nil && len(list) == 0) {
		return nil
	}
	return eksInvalidParameter("podIdentityAssociations are not emulated: substrate does not model EKS Pod Identity.", m)
}

// observedAddon loads an add-on and reports it as this read observes it, removing one whose seeded
// delete has run its course.
func (p *EKSPlugin) observedAddon(reqCtx *RequestContext, cluster, name string, spend bool) (*EKSAddon, eksObservation, error) {
	if _, err := p.loadCluster(reqCtx, cluster); err != nil {
		return nil, eksObservation{}, err
	}
	var a EKSAddon
	found, err := eksGetRecord(context.Background(), p.state, eksChildKey(eksAddonPrefix, eksScope(reqCtx), cluster, name), &a)
	if err != nil {
		return nil, eksObservation{}, err
	}
	if !found {
		return nil, eksObservation{}, eksAddonNotFound(cluster, name)
	}
	id := eksSeedID(cluster, name)
	obs, err := eksObserve(p, eksAddonProgressions, id, a.Status, a.Transition, spend)
	if err != nil {
		return nil, eksObservation{}, err
	}
	if obs.Gone {
		if err := p.removeChild(eksAddonPrefix, reqCtx, cluster, name); err != nil {
			return nil, eksObservation{}, err
		}
		if err := eksAddonProgressions.reset(context.Background(), p.state, id); err != nil {
			return nil, eksObservation{}, err
		}
		return nil, eksObservation{}, eksAddonNotFound(cluster, name)
	}
	return &a, obs, nil
}

// describeAddon handles DescribeAddon (GET /clusters/{name}/addons/{addonName}).
func (p *EKSPlugin) describeAddon(reqCtx *RequestContext, pp eksPathParams) (*AWSResponse, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	a, obs, err := p.observedAddon(reqCtx, pp.Cluster, pp.Addon, true)
	if err != nil {
		return nil, err
	}
	return eksJSONResponse(map[string]any{"addon": eksAddonWire(a, obs)})
}

// listAddons handles ListAddons (GET /clusters/{name}/addons): the cluster's add-on names, sorted,
// each observed.
func (p *EKSPlugin) listAddons(reqCtx *RequestContext, req *AWSRequest, pp eksPathParams) (*AWSResponse, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if _, err := p.loadCluster(reqCtx, pp.Cluster); err != nil {
		return nil, err
	}
	addons, err := eksListRecords[EKSAddon](context.Background(), p.state, eksChildPrefix(eksAddonPrefix, eksScope(reqCtx), pp.Cluster))
	if err != nil {
		return nil, err
	}
	var names []string
	for _, a := range addons {
		if _, _, err := p.observedAddon(reqCtx, pp.Cluster, a.Name, true); err != nil {
			if eksIsNotFound(err) {
				continue
			}
			return nil, err
		}
		names = append(names, a.Name)
	}
	items, next, err := eksPage(req, "ListAddons", nil, names, func(s string) string { return s })
	if err != nil {
		return nil, err
	}
	return eksPageResponse("addons", items, next)
}

// updateAddon handles UpdateAddon (POST /clusters/{name}/addons/{addonName}/update), an AddonUpdate
// with a param per member the request carries. A new addonVersion must be one the catalog lists for
// the cluster's Kubernetes version; an empty serviceAccountRoleArn removes the role. An add-on that
// is not ACTIVE or DEGRADED is refused with InvalidRequestException; the message is substrate's
// own.
func (p *EKSPlugin) updateAddon(reqCtx *RequestContext, req *AWSRequest, pp eksPathParams) (*AWSResponse, error) {
	var in struct {
		AddonVersion            *string         `json:"addonVersion"`
		ServiceAccountRoleARN   *string         `json:"serviceAccountRoleArn"`
		ResolveConflicts        string          `json:"resolveConflicts"`
		ClientRequestToken      string          `json:"clientRequestToken"`
		ConfigurationValues     *string         `json:"configurationValues"`
		PodIdentityAssociations json.RawMessage `json:"podIdentityAssociations"`
	}
	if err := eksDecodeBody(req, &in); err != nil {
		return nil, err
	}
	m := &eksMembers{Cluster: pp.Cluster, Addon: pp.Addon}
	if err := eksCheckEnum("resolveConflicts", in.ResolveConflicts, eksResolveConflicts); err != nil {
		return nil, err
	}
	if err := eksRefusePodIdentity(in.PodIdentityAssociations, m); err != nil {
		return nil, err
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	c, err := p.requireActiveCluster(reqCtx, pp.Cluster)
	if err != nil {
		return nil, err
	}
	a, obs, err := p.observedAddon(reqCtx, pp.Cluster, pp.Addon, false)
	if err != nil {
		return nil, err
	}
	if obs.Status != "ACTIVE" && obs.Status != "DEGRADED" {
		return nil, eksInvalidRequest("Addon "+a.Name+" is "+obs.Status+" and cannot be updated until it is ACTIVE.", m)
	}
	var params []EKSUpdateParam
	if v := in.AddonVersion; v != nil && *v != "" {
		entry, _ := eksLookupAddon(a.Name)
		if !entry.supports(*v, c.Version) {
			return nil, eksAddonVersionUnsupported(c.Name, a.Name)
		}
		a.Version = *v
		params = append(params, EKSUpdateParam{Type: "AddonVersion", Value: *v})
	}
	if r := in.ServiceAccountRoleARN; r != nil {
		if *r != "" {
			if err := eksCheckRoleARN("serviceAccountRoleArn", *r, m); err != nil {
				return nil, err
			}
		}
		a.ServiceAccountRoleARN = *r
		params = append(params, EKSUpdateParam{Type: "ServiceAccountRoleArn", Value: *r})
	}
	if in.ResolveConflicts != "" {
		params = append(params, EKSUpdateParam{Type: "ResolveConflicts", Value: in.ResolveConflicts})
	}
	if cv := in.ConfigurationValues; cv != nil {
		a.ConfigurationValues = *cv
		params = append(params, EKSUpdateParam{Type: "ConfigurationValues", Value: *cv})
	}
	u, apply, err := p.recordUpdate(reqCtx, eksUpdateTarget{Cluster: c.Name, Addon: a.Name}, "AddonUpdate", params)
	if err != nil {
		return nil, err
	}
	if apply {
		a.ModifiedAt = p.eksNow()
		if err := eksPutRecord(context.Background(), p.state, eksChildKey(eksAddonPrefix, eksScope(reqCtx), c.Name, a.Name), a); err != nil {
			return nil, err
		}
	}
	return p.updateResponse(u, nil)
}

// deleteAddon handles DeleteAddon (DELETE /clusters/{name}/addons/{addonName}). The preserve query
// parameter says whether the add-on's software stays on the cluster; nothing is installed, so it
// changes nothing EKS reports. The response reports the add-on DELETING; unseeded the record is
// removed at once.
func (p *EKSPlugin) deleteAddon(reqCtx *RequestContext, req *AWSRequest, pp eksPathParams) (*AWSResponse, error) {
	if raw, ok := req.Params["preserve"]; ok {
		if _, err := strconv.ParseBool(raw); err != nil {
			return nil, eksInvalidParameter("preserve must be true or false.", &eksMembers{Cluster: pp.Cluster, Addon: pp.Addon})
		}
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	a, _, err := p.observedAddon(reqCtx, pp.Cluster, pp.Addon, false)
	if err != nil {
		return nil, err
	}
	deleting := eksObservation{Status: eksTransitionDeleting}
	if a.Transition != eksTransitionDeleting {
		keep, err := eksDeleteKeeps(p, eksAddonProgressions, eksSeedID(a.ClusterName, a.Name))
		if err != nil {
			return nil, err
		}
		if keep {
			a.Transition = eksTransitionDeleting
			if err := eksPutRecord(context.Background(), p.state, eksChildKey(eksAddonPrefix, eksScope(reqCtx), a.ClusterName, a.Name), a); err != nil {
				return nil, err
			}
		} else if err := p.removeChild(eksAddonPrefix, reqCtx, a.ClusterName, a.Name); err != nil {
			return nil, err
		}
	}
	return eksJSONResponse(map[string]any{"addon": eksAddonWire(a, deleting)})
}

// eksAddonInfoOut is the AddonInfo structure.
type eksAddonInfoOut struct {
	AddonName        string               `json:"addonName"`
	Type             string               `json:"type"`
	AddonVersions    []eksAddonVersionOut `json:"addonVersions"`
	Publisher        string               `json:"publisher"`
	Owner            string               `json:"owner"`
	DefaultNamespace string               `json:"defaultNamespace"`
}

// eksAddonVersionOut is the AddonVersionInfo structure.
type eksAddonVersionOut struct {
	AddonVersion          string                `json:"addonVersion"`
	Architecture          []string              `json:"architecture"`
	Compatibilities       []eksCompatibilityOut `json:"compatibilities"`
	RequiresConfiguration bool                  `json:"requiresConfiguration"`
}

// eksCompatibilityOut is the Compatibility structure.
type eksCompatibilityOut struct {
	ClusterVersion   string   `json:"clusterVersion"`
	PlatformVersions []string `json:"platformVersions"`
	DefaultVersion   bool     `json:"defaultVersion"`
}

// describeAddonVersions handles DescribeAddonVersions (GET /addons/supported-versions): the catalog,
// narrowed by the kubernetesVersion, addonName, types, publishers and owners query parameters, in
// pages of add-ons sorted by name. With kubernetesVersion, an add-on lists only the versions
// compatible with it, and one with none is left out. Each version is listed for amd64 and arm64
// with every platform version ("*"), and is the default for the Kubernetes versions whose newest it
// is ([eksAddonCatalogEntry.defaultFor]); the architectures and the wildcard are substrate's reading.
func (p *EKSPlugin) describeAddonVersions(_ *RequestContext, req *AWSRequest) (*AWSResponse, error) {
	k8s, name := req.Params["kubernetesVersion"], req.Params["addonName"]
	types, publishers, owners := eksMultiParam(req, "types"), eksMultiParam(req, "publishers"), eksMultiParam(req, "owners")
	var infos []eksAddonInfoOut
	for _, entry := range eksAddonCatalog {
		if (name != "" && entry.Name != name) || (len(types) > 0 && !slices.Contains(types, entry.Type)) ||
			(len(publishers) > 0 && !slices.Contains(publishers, eksAddonPublisher)) ||
			(len(owners) > 0 && !slices.Contains(owners, eksAddonOwner)) {
			continue
		}
		info := eksAddonInfoOut{AddonName: entry.Name, Type: entry.Type, Publisher: eksAddonPublisher, Owner: eksAddonOwner,
			DefaultNamespace: "kube-system", AddonVersions: []eksAddonVersionOut{}}
		for _, av := range entry.Versions {
			if k8s != "" && !slices.Contains(av.Clusters, k8s) {
				continue
			}
			v := eksAddonVersionOut{AddonVersion: av.Version, Architecture: []string{"amd64", "arm64"}, Compatibilities: []eksCompatibilityOut{}}
			for _, cv := range av.Clusters {
				def, _ := entry.defaultFor(cv)
				v.Compatibilities = append(v.Compatibilities, eksCompatibilityOut{ClusterVersion: cv, PlatformVersions: []string{"*"}, DefaultVersion: def == av.Version})
			}
			info.AddonVersions = append(info.AddonVersions, v)
		}
		if k8s != "" && len(info.AddonVersions) == 0 {
			continue
		}
		infos = append(infos, info)
	}
	filter := map[string][]string{"kubernetesVersion": {k8s}, "addonName": {name}, "types": types, "publishers": publishers, "owners": owners}
	items, next, err := eksPage(req, "DescribeAddonVersions", filter, infos, func(i eksAddonInfoOut) string { return i.AddonName })
	if err != nil {
		return nil, err
	}
	return eksPageResponse("addons", items, next)
}

// eksMultiParam returns every value of a repeated query parameter.
func eksMultiParam(req *AWSRequest, name string) []string {
	if vals := req.MultiValueParams[name]; len(vals) > 0 {
		return vals
	}
	if v, ok := req.Params[name]; ok && v != "" {
		return []string{v}
	}
	return nil
}
