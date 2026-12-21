package emulator

// StackDeployer helpers for CloudFormation's EKS resource types (#1716).
//
// Each type's Ref and attributes follow its page in the CloudFormation Template Reference: a
// cluster's Ref is its name; a node group's and a Fargate profile's are "cluster/name"; an add-on's
// is "cluster|addon"; an identity provider config's is "cluster/oidc/name"; and an access entry's
// Ref "returns the ARN of the access entry".
//
// A template declares its members in PascalCase and the EKS API reads lowerCamel, so a declaration
// is renamed member by member ([eksCFNMembers]), except where the two shapes differ: a cluster's
// Logging, a Fargate selector's Labels and an OIDC config's RequiredClaims are lists of {Key, Value}
// or of {Type} in a template and maps or lists of names on the wire.
//
// A create that a seed leaves in a transition is polled until it settles, as CloudFormation waits
// for a resource to stabilize, and a settled failure fails the resource. The failure states are
// each kind's Active waiter's (botocore's eks waiters-2.json).

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
	"strconv"
	"strings"
)

// eksCFNSettleLimit bounds the observations a deploy spends waiting for a create to settle. A seed's
// pendingObservations beyond it leave the resource created in its transition.
const eksCFNSettleLimit = 100

// eksCFNUserData are the template members whose values are maps a caller keyed, which keep their
// keys when the rest of a declaration is renamed.
var eksCFNUserData = map[string]bool{"Labels": true, "Tags": true}

// eksCFNBoolMembers and eksCFNIntMembers are the wire members whose values the API types. A Ref
// resolves to a string, so a Ref-fed member is converted back to the type the API reads.
var (
	eksCFNBoolMembers = map[string]bool{
		"bootstrapClusterCreatorAdminPermissions": true, "bootstrapSelfManagedAddons": true,
		"deletionProtection": true, "enabled": true, "endpointPrivateAccess": true,
		"endpointPublicAccess": true,
	}
	eksCFNIntMembers = map[string]bool{
		"desiredSize": true, "diskSize": true, "maxGroupPreparedCapacity": true,
		"maxParallelNodesRepairedCount": true, "maxParallelNodesRepairedPercentage": true,
		"maxSize": true, "maxUnavailable": true, "maxUnavailablePercentage": true,
		"maxUnhealthyNodeThresholdCount": true, "maxUnhealthyNodeThresholdPercentage": true,
		"minSize": true,
	}
)

// eksCFNKind is what a deploy reads back about one EKS resource kind: the member its responses
// carry it under, and the statuses its Active waiter fails on.
type eksCFNKind struct {
	member   string
	failures []string
}

var (
	eksCFNCluster     = eksCFNKind{member: "cluster", failures: []string{"FAILED", "DELETING"}}
	eksCFNNodegroup   = eksCFNKind{member: "nodegroup", failures: []string{"CREATE_FAILED"}}
	eksCFNFargate     = eksCFNKind{member: "fargateProfile", failures: []string{"CREATE_FAILED"}}
	eksCFNAddon       = eksCFNKind{member: "addon", failures: []string{"CREATE_FAILED", "DEGRADED"}}
	eksCFNTransitions = []string{"CREATING", "PENDING"}
)

// eksCFNMembers renames a resolved template value's keys to lowerCamel, at every depth, leaving a
// user-data map's keys as written and converting a Ref-fed boolean or integer member to its type.
func eksCFNMembers(v interface{}) interface{} {
	switch val := v.(type) {
	case map[string]interface{}:
		out := make(map[string]interface{}, len(val))
		for k, item := range val {
			name := cfnLowerCamel(k)
			if eksCFNUserData[k] {
				out[name] = item
				continue
			}
			out[name] = eksCFNScalar(name, eksCFNMembers(item))
		}
		return out
	case []interface{}:
		out := make([]interface{}, len(val))
		for i, item := range val {
			out[i] = eksCFNMembers(item)
		}
		return out
	}
	return v
}

// eksCFNScalar converts a string value of a typed member to its type. A value that does not parse is
// left as it is, for the plugin to refuse.
func eksCFNScalar(name string, v interface{}) interface{} {
	s, ok := v.(string)
	if !ok {
		return v
	}
	switch {
	case eksCFNBoolMembers[name]:
		if b, err := strconv.ParseBool(s); err == nil {
			return b
		}
	case eksCFNIntMembers[name]:
		if n, err := strconv.Atoi(strings.TrimSpace(s)); err == nil {
			return n
		}
	}
	return v
}

// eksCFNKeyValues converts a template's list of {Key, Value} to a map.
func eksCFNKeyValues(v interface{}) map[string]string {
	list, _ := v.([]interface{})
	out := make(map[string]string, len(list))
	for _, item := range list {
		m, ok := item.(map[string]interface{})
		if !ok {
			continue
		}
		if k := fmt.Sprint(m["Key"]); m["Key"] != nil && k != "" {
			out[k] = fmt.Sprint(m["Value"])
		}
	}
	return out
}

// eksCFNBody resolves a declaration and renames its members, leaving out skip (the members the
// deployer places itself) and adding Tags, a list of {Key, Value}, as the API's map.
func eksCFNBody(props map[string]interface{}, cctx *cfnContext, skip ...string) map[string]interface{} {
	resolved, _ := resolveNested(props, cctx).(map[string]interface{})
	declared := make(map[string]interface{}, len(resolved))
	for k, v := range resolved {
		if k != "Tags" && !slices.Contains(skip, k) {
			declared[k] = v
		}
	}
	body, _ := eksCFNMembers(declared).(map[string]interface{})
	if tags := cfnTagMap(props["Tags"], cctx); len(tags) > 0 {
		body["tags"] = tags
	}
	return body
}

// eksCFNRequest builds an in-process EKS request.
func eksCFNRequest(method, path string, body []byte, params map[string]string) *AWSRequest {
	if params == nil {
		params = map[string]string{}
	}
	return &AWSRequest{Service: "eks", Operation: method, Path: path, Body: body,
		Headers: map[string]string{"Content-Type": "application/json"}, Params: params}
}

// eksCFNSend marshals body and dispatches it.
func (d *StackDeployer) eksCFNSend(ctx context.Context, method, path string, body interface{}, streamID string) (*AWSResponse, float64, error) {
	raw, err := json.Marshal(body)
	if err != nil {
		return nil, 0, fmt.Errorf("eks %s %s marshal: %w", method, path, err)
	}
	return d.dispatch(ctx, eksCFNRequest(method, path, raw, nil), streamID)
}

// eksCFNObject decodes a response's kind member.
func eksCFNObject(body []byte, member string) map[string]interface{} {
	var out map[string]map[string]interface{}
	if json.Unmarshal(body, &out) != nil {
		return nil
	}
	return out[member]
}

// eksCFNString reads a string at a path of members, "" when any step is absent.
func eksCFNString(obj map[string]interface{}, path ...string) string {
	var cur interface{} = obj
	for _, p := range path {
		m, ok := cur.(map[string]interface{})
		if !ok {
			return ""
		}
		cur = m[p]
	}
	s, _ := cur.(string)
	return s
}

// settle polls describePath while the created resource reports a transition, and returns the last
// observation. A status the kind's waiter fails on is returned as an error.
func (d *StackDeployer) eksCFNSettle(ctx context.Context, kind eksCFNKind, describePath string,
	created []byte, streamID string) (map[string]interface{}, float64, error) {
	obj := eksCFNObject(created, kind.member)
	var cost float64
	for i := 0; i < eksCFNSettleLimit && slices.Contains(eksCFNTransitions, eksCFNString(obj, "status")); i++ {
		resp, c, err := d.dispatch(ctx, eksCFNRequest(http.MethodGet, describePath, nil, nil), streamID)
		cost += c
		if err != nil {
			return obj, cost, err
		}
		obj = eksCFNObject(resp.Body, kind.member)
	}
	if status := eksCFNString(obj, "status"); slices.Contains(kind.failures, status) {
		return obj, cost, fmt.Errorf("the %s settled in status %s", kind.member, status)
	}
	return obj, cost, nil
}

// eksCFNClusterLogging converts a template's Logging, {ClusterLogging: {EnabledTypes: [{Type}]}}, to
// the API's {clusterLogging: [{types, enabled: true}]}; nil when no type is enabled.
func eksCFNClusterLogging(v interface{}) interface{} {
	logging, _ := v.(map[string]interface{})
	cl, _ := logging["ClusterLogging"].(map[string]interface{})
	list, _ := cl["EnabledTypes"].([]interface{})
	var types []string
	for _, item := range list {
		if m, ok := item.(map[string]interface{}); ok && m["Type"] != nil {
			types = append(types, fmt.Sprint(m["Type"]))
		}
	}
	if len(types) == 0 {
		return nil
	}
	return map[string]interface{}{"clusterLogging": []interface{}{
		map[string]interface{}{"types": types, "enabled": true},
	}}
}

// eksCFNFailed returns dr carrying err as its failure.
func eksCFNFailed(dr DeployedResource, err error) DeployedResource {
	dr.Error = err.Error()
	return dr
}

// deployEKSCluster creates an EKS cluster. Its attributes are read from the settled cluster: the
// endpoint, certificate authority data and OIDC issuer are null while a cluster is CREATING. Id is
// a local Outposts cluster's alone, which substrate does not model, and Force is an update-time
// setting CreateCluster carries no member for.
func (d *StackDeployer) deployEKSCluster(ctx context.Context, logicalID string, props map[string]interface{},
	streamID string, cctx *cfnContext) (DeployedResource, float64, error) {
	const typ = "AWS::EKS::Cluster"
	name := resolveStringProp(props, "Name", "", cctx)
	if name == "" {
		name = cfnGeneratedName(cctx, typ, logicalID)
	}
	dr := DeployedResource{LogicalID: logicalID, Type: typ, PhysicalID: name, Metadata: map[string]interface{}{}}
	body := eksCFNBody(props, cctx, "Name", "Force", "Logging", "CertificateAuthority",
		"ActiveCertificateAuthorityId", "RollbackConfig")
	body["name"] = name
	if knc, ok := body["kubernetesNetworkConfig"].(map[string]interface{}); ok {
		delete(knc, "serviceIpv6Cidr") // read-only: answered, never declared.
	}
	if logging := eksCFNClusterLogging(resolveNested(props["Logging"], cctx)); logging != nil {
		body["logging"] = logging
	}
	resp, cost, err := d.eksCFNSend(ctx, http.MethodPost, "/clusters", body, streamID)
	if err != nil {
		return eksCFNFailed(dr, err), cost, nil
	}
	obj, waited, err := d.eksCFNSettle(ctx, eksCFNCluster, "/clusters/"+name, resp.Body, streamID)
	cost += waited
	dr.ARN = eksCFNString(obj, "arn")
	cfnSetMetadata(&dr, "Arn", dr.ARN)
	cfnSetMetadata(&dr, "Endpoint", eksCFNString(obj, "endpoint"))
	cfnSetMetadata(&dr, "CertificateAuthorityData", eksCFNString(obj, "certificateAuthority", "data"))
	cfnSetMetadata(&dr, "CertificateAuthority.Data", eksCFNString(obj, "certificateAuthority", "data"))
	cfnSetMetadata(&dr, "ClusterSecurityGroupId", eksCFNString(obj, "resourcesVpcConfig", "clusterSecurityGroupId"))
	cfnSetMetadata(&dr, "OpenIdConnectIssuerUrl", eksCFNString(obj, "identity", "oidc", "issuer"))
	cfnSetMetadata(&dr, "KubernetesNetworkConfig.ServiceIpv6Cidr",
		eksCFNString(obj, "kubernetesNetworkConfig", "serviceIpv6Cidr"))
	if list, ok := obj["encryptionConfig"].([]interface{}); ok && len(list) > 0 {
		first, _ := list[0].(map[string]interface{})
		cfnSetMetadata(&dr, "EncryptionConfigKeyArn", eksCFNString(first, "provider", "keyArn"))
	}
	if err != nil {
		return eksCFNFailed(dr, err), cost, nil
	}
	return dr, cost, nil
}

// deployEKSNodegroup creates a managed node group. Its Tags and Labels are maps in the template, as on
// the wire. ForceUpdateEnabled is an update-time setting CreateNodegroup carries no member for.
func (d *StackDeployer) deployEKSNodegroup(ctx context.Context, logicalID string, props map[string]interface{},
	streamID string, cctx *cfnContext) (DeployedResource, float64, error) {
	const typ = "AWS::EKS::Nodegroup"
	cluster := resolveStringProp(props, "ClusterName", "", cctx)
	name := resolveStringProp(props, "NodegroupName", "", cctx)
	if name == "" {
		name = cfnGeneratedName(cctx, typ, logicalID)
	}
	dr := DeployedResource{LogicalID: logicalID, Type: typ, PhysicalID: cluster + "/" + name,
		Metadata: map[string]interface{}{}}
	body := eksCFNBody(props, cctx, "ClusterName", "NodegroupName", "ForceUpdateEnabled")
	body["nodegroupName"] = name
	if tags, ok := resolveNested(props["Tags"], cctx).(map[string]interface{}); ok {
		body["tags"] = tags
	}
	base := "/clusters/" + cluster + "/node-groups"
	resp, cost, err := d.eksCFNSend(ctx, http.MethodPost, base, body, streamID)
	if err != nil {
		return eksCFNFailed(dr, err), cost, nil
	}
	obj, waited, err := d.eksCFNSettle(ctx, eksCFNNodegroup, base+"/"+name, resp.Body, streamID)
	cost += waited
	dr.ARN = eksCFNString(obj, "nodegroupArn")
	cfnSetMetadata(&dr, "Arn", dr.ARN)
	cfnSetMetadata(&dr, "ClusterName", cluster)
	cfnSetMetadata(&dr, "NodegroupName", name)
	if err != nil {
		return eksCFNFailed(dr, err), cost, nil
	}
	return dr, cost, nil
}

// deployEKSFargateProfile creates a Fargate profile. A selector's Labels are a list of {Key, Value}
// in the template and a map on the wire.
func (d *StackDeployer) deployEKSFargateProfile(ctx context.Context, logicalID string, props map[string]interface{},
	streamID string, cctx *cfnContext) (DeployedResource, float64, error) {
	const typ = "AWS::EKS::FargateProfile"
	cluster := resolveStringProp(props, "ClusterName", "", cctx)
	name := resolveStringProp(props, "FargateProfileName", "", cctx)
	if name == "" {
		name = cfnGeneratedName(cctx, typ, logicalID)
	}
	dr := DeployedResource{LogicalID: logicalID, Type: typ, PhysicalID: cluster + "/" + name,
		Metadata: map[string]interface{}{}}
	body := eksCFNBody(props, cctx, "ClusterName", "FargateProfileName", "Selectors")
	body["fargateProfileName"] = name
	selectors, _ := resolveNested(props["Selectors"], cctx).([]interface{})
	wire := make([]interface{}, 0, len(selectors))
	for _, s := range selectors {
		m, _ := s.(map[string]interface{})
		sel := map[string]interface{}{"namespace": m["Namespace"]}
		if labels := eksCFNKeyValues(m["Labels"]); len(labels) > 0 {
			sel["labels"] = labels
		}
		wire = append(wire, sel)
	}
	body["selectors"] = wire
	base := "/clusters/" + cluster + "/fargate-profiles"
	resp, cost, err := d.eksCFNSend(ctx, http.MethodPost, base, body, streamID)
	if err != nil {
		return eksCFNFailed(dr, err), cost, nil
	}
	obj, waited, err := d.eksCFNSettle(ctx, eksCFNFargate, base+"/"+name, resp.Body, streamID)
	cost += waited
	dr.ARN = eksCFNString(obj, "fargateProfileArn")
	cfnSetMetadata(&dr, "Arn", dr.ARN)
	if err != nil {
		return eksCFNFailed(dr, err), cost, nil
	}
	return dr, cost, nil
}

// deployEKSAddon creates an add-on. PreserveOnDelete is read by the delete.
func (d *StackDeployer) deployEKSAddon(ctx context.Context, logicalID string, props map[string]interface{},
	streamID string, cctx *cfnContext) (DeployedResource, float64, error) {
	cluster := resolveStringProp(props, "ClusterName", "", cctx)
	addon := resolveStringProp(props, "AddonName", "", cctx)
	dr := DeployedResource{LogicalID: logicalID, Type: "AWS::EKS::Addon", PhysicalID: cluster + "|" + addon,
		Metadata: map[string]interface{}{}}
	body := eksCFNBody(props, cctx, "ClusterName", "PreserveOnDelete")
	base := "/clusters/" + cluster + "/addons"
	resp, cost, err := d.eksCFNSend(ctx, http.MethodPost, base, body, streamID)
	if err != nil {
		return eksCFNFailed(dr, err), cost, nil
	}
	obj, waited, err := d.eksCFNSettle(ctx, eksCFNAddon, base+"/"+addon, resp.Body, streamID)
	cost += waited
	dr.ARN = eksCFNString(obj, "addonArn")
	cfnSetMetadata(&dr, "Arn", dr.ARN)
	if err != nil {
		return eksCFNFailed(dr, err), cost, nil
	}
	return dr, cost, nil
}

// deployEKSAccessEntry creates an access entry and associates its AccessPolicies, one
// AssociateAccessPolicy each.
func (d *StackDeployer) deployEKSAccessEntry(ctx context.Context, logicalID string, props map[string]interface{},
	streamID string, cctx *cfnContext) (DeployedResource, float64, error) {
	cluster := resolveStringProp(props, "ClusterName", "", cctx)
	principal := resolveStringProp(props, "PrincipalArn", "", cctx)
	dr := DeployedResource{LogicalID: logicalID, Type: "AWS::EKS::AccessEntry", PhysicalID: principal,
		Metadata: map[string]interface{}{}}
	body := eksCFNBody(props, cctx, "ClusterName", "AccessPolicies")
	base := "/clusters/" + cluster + "/access-entries"
	resp, cost, err := d.eksCFNSend(ctx, http.MethodPost, base, body, streamID)
	if err != nil {
		return eksCFNFailed(dr, err), cost, nil
	}
	if arn := eksCFNString(eksCFNObject(resp.Body, "accessEntry"), "accessEntryArn"); arn != "" {
		dr.PhysicalID, dr.ARN = arn, arn
		cfnSetMetadata(&dr, "AccessEntryArn", arn)
	}
	policies, _ := eksCFNMembers(resolveNested(props["AccessPolicies"], cctx)).([]interface{})
	for _, p := range policies {
		_, c, err := d.eksCFNSend(ctx, http.MethodPost, base+"/"+principal+"/access-policies", p, streamID)
		cost += c
		if err != nil {
			return eksCFNFailed(dr, err), cost, nil
		}
	}
	return dr, cost, nil
}

// deployEKSIdentityProviderConfig associates an OIDC identity provider config. The association
// answers an update rather than the config, so its ARN is read from a describe of it.
func (d *StackDeployer) deployEKSIdentityProviderConfig(ctx context.Context, logicalID string,
	props map[string]interface{}, streamID string, cctx *cfnContext) (DeployedResource, float64, error) {
	const typ = "AWS::EKS::IdentityProviderConfig"
	cluster := resolveStringProp(props, "ClusterName", "", cctx)
	name := resolveStringProp(props, "IdentityProviderConfigName", "", cctx)
	if name == "" {
		name = cfnGeneratedName(cctx, typ, logicalID)
	}
	kind := resolveStringProp(props, "Type", "", cctx)
	dr := DeployedResource{LogicalID: logicalID, Type: typ, PhysicalID: cluster + "/" + kind + "/" + name,
		Metadata: map[string]interface{}{}}
	if kind != eksIDPConfigType {
		dr.Error = fmt.Sprintf("Type of %s must be %q", typ, eksIDPConfigType)
		return dr, 0, nil
	}
	resolved, _ := resolveNested(props["Oidc"], cctx).(map[string]interface{})
	oidc, _ := eksCFNMembers(resolved).(map[string]interface{})
	if oidc == nil {
		oidc = map[string]interface{}{}
	}
	delete(oidc, "requiredClaims")
	if claims := eksCFNKeyValues(resolved["RequiredClaims"]); len(claims) > 0 {
		oidc["requiredClaims"] = claims
	}
	oidc["identityProviderConfigName"] = name
	body := map[string]interface{}{"oidc": oidc}
	if tags := cfnTagMap(props["Tags"], cctx); len(tags) > 0 {
		body["tags"] = tags
	}
	base := "/clusters/" + cluster + "/identity-provider-configs"
	_, cost, err := d.eksCFNSend(ctx, http.MethodPost, base+"/associate", body, streamID)
	if err != nil {
		return eksCFNFailed(dr, err), cost, nil
	}
	ref := map[string]interface{}{"identityProviderConfig": map[string]string{"type": kind, "name": name}}
	resp, c, err := d.eksCFNSend(ctx, http.MethodPost, base+"/describe", ref, streamID)
	cost += c
	if err != nil {
		return eksCFNFailed(dr, err), cost, nil
	}
	dr.ARN = eksCFNString(eksCFNObject(resp.Body, "identityProviderConfig"), "oidc", "identityProviderConfigArn")
	cfnSetMetadata(&dr, "IdentityProviderConfigArn", dr.ARN)
	return dr, cost, nil
}

// cfnEKSChildDeleter deletes a node group or Fargate profile, whose physical ID is "cluster/name".
func cfnEKSChildDeleter(collection string) cfnDeleteRequestFunc {
	return func(_ *StackDeployer, dr DeployedResource, _ map[string]interface{}, _ *cfnContext) *AWSRequest {
		cluster, name, ok := strings.Cut(dr.PhysicalID, "/")
		if !ok || cluster == "" || name == "" {
			return nil
		}
		return eksCFNRequest(http.MethodDelete, "/clusters/"+cluster+"/"+collection+"/"+name, nil, nil)
	}
}

// cfnEKSAddonDeleter deletes an add-on, whose physical ID is "cluster|addon", preserving its
// software on the cluster when the template's PreserveOnDelete is true.
func cfnEKSAddonDeleter(_ *StackDeployer, dr DeployedResource, props map[string]interface{}, cctx *cfnContext) *AWSRequest {
	cluster, addon, ok := strings.Cut(dr.PhysicalID, "|")
	if !ok || cluster == "" || addon == "" {
		return nil
	}
	var params map[string]string
	if preserve, ok := cfnBoolValue(resolveNested(props["PreserveOnDelete"], cctx)); ok && preserve {
		params = map[string]string{"preserve": "true"}
	}
	return eksCFNRequest(http.MethodDelete, "/clusters/"+cluster+"/addons/"+addon, nil, params)
}

// cfnEKSAccessEntryDeleter deletes an access entry. Its physical ID is the entry's ARN, which does
// not carry the principal's path, so the cluster and principal come from the template.
func cfnEKSAccessEntryDeleter(_ *StackDeployer, _ DeployedResource, props map[string]interface{}, cctx *cfnContext) *AWSRequest {
	cluster := resolveStringProp(props, "ClusterName", "", cctx)
	principal := resolveStringProp(props, "PrincipalArn", "", cctx)
	if cluster == "" || principal == "" {
		return nil
	}
	return eksCFNRequest(http.MethodDelete, "/clusters/"+cluster+"/access-entries/"+principal, nil, nil)
}

// cfnEKSIdentityProviderConfigDeleter disassociates an identity provider config, whose physical ID
// is "cluster/type/name".
func cfnEKSIdentityProviderConfigDeleter(_ *StackDeployer, dr DeployedResource, _ map[string]interface{}, _ *cfnContext) *AWSRequest {
	parts := strings.SplitN(dr.PhysicalID, "/", 3)
	if len(parts) != 3 || parts[0] == "" || parts[2] == "" {
		return nil
	}
	body, err := json.Marshal(map[string]interface{}{
		"identityProviderConfig": map[string]string{"type": parts[1], "name": parts[2]},
	})
	if err != nil {
		return nil
	}
	return eksCFNRequest(http.MethodPost, "/clusters/"+parts[0]+"/identity-provider-configs/disassociate", body, nil)
}

// cfnDeleteEKSAndWait dispatches the delete build makes, then waits, as a stack delete waits, until
// the resource is gone. A seeded delete holds a cluster, node group, Fargate profile or add-on
// DELETING for its countdown, and DeleteCluster is refused while a node group or Fargate profile is
// still DELETING, so a sweep that did not wait would wedge on the cluster. The wait reads the
// delete's own path with GET, at most [eksCFNSettleLimit] times, until it answers not found. An
// identity provider config's disassociation is an update instead, so its wait reads DescribeUpdate
// until the update leaves InProgress; a Failed or Cancelled one fails the resource.
func cfnDeleteEKSAndWait(build cfnDeleteRequestFunc) func(context.Context, *StackDeployer, DeployedResource,
	map[string]interface{}, *cfnContext, string) *CFNResourceDeletion {
	return func(ctx context.Context, d *StackDeployer, dr DeployedResource, props map[string]interface{},
		cctx *cfnContext, streamID string) *CFNResourceDeletion {
		req := build(d, dr, props, cctx)
		if req == nil {
			return &CFNResourceDeletion{LogicalID: dr.LogicalID, Type: dr.Type, Status: cfnDeleteSkipped,
				Reason: "the delete request for " + dr.Type + " could not be built"}
		}
		resp, _, err := d.dispatch(ctx, req, streamID)
		if err == nil {
			err = d.eksCFNAwaitDeleted(ctx, req, resp, streamID)
		}
		if err != nil && !cfnDeleteIsAbsent(err) {
			return &CFNResourceDeletion{LogicalID: dr.LogicalID, Type: dr.Type, Status: cfnDeleteFailed, Reason: err.Error()}
		}
		return nil
	}
}

// eksCFNAwaitDeleted waits for the delete req answered resp to complete; see [cfnDeleteEKSAndWait].
func (d *StackDeployer) eksCFNAwaitDeleted(ctx context.Context, req *AWSRequest, resp *AWSResponse, streamID string) error {
	if cluster, ok := strings.CutSuffix(strings.TrimPrefix(req.Path, "/clusters/"), "/identity-provider-configs/disassociate"); ok {
		update := eksCFNObject(resp.Body, "update")
		id := eksCFNString(update, "id")
		if id == "" {
			return fmt.Errorf("DisassociateIdentityProviderConfig answered no update to wait on")
		}
		status := eksCFNString(update, "status")
		for i := 0; i < eksCFNSettleLimit && status == "InProgress"; i++ {
			out, _, err := d.dispatch(ctx, eksCFNRequest(http.MethodGet, "/clusters/"+cluster+"/updates/"+id, nil, nil), streamID)
			if err != nil {
				return err
			}
			status = eksCFNString(eksCFNObject(out.Body, "update"), "status")
		}
		if status != "Successful" {
			return fmt.Errorf("the disassociation update %s ended in status %s", id, status)
		}
		return nil
	}
	describe := eksCFNRequest(http.MethodGet, req.Path, nil, nil)
	for i := 0; i < eksCFNSettleLimit; i++ {
		if _, _, err := d.dispatch(ctx, describe, streamID); err != nil {
			return err
		}
	}
	return fmt.Errorf("the resource was still being deleted after %d observations", eksCFNSettleLimit)
}

// eksCFNUpdateUnmodelled is why a change to an EKS resource's updatable property fails the
// resource rather than being applied in place.
const eksCFNUpdateUnmodelled = "EKS updates this property in place through its Update* operations, " +
	"which a stack update does not dispatch (#1780)"
