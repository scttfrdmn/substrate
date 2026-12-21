package emulator

import (
	"context"
	"encoding/json"
	"fmt"
	"regexp"
	"slices"
	"strings"
)

// EKS access entries and access policies: CreateAccessEntry, DescribeAccessEntry,
// ListAccessEntries, UpdateAccessEntry, DeleteAccessEntry, AssociateAccessPolicy,
// DisassociateAccessPolicy, ListAssociatedAccessPolicies and ListAccessPolicies.
//
// An access entry is recorded intent: it is what EKS reports a principal is mapped to, and no
// Kubernetes RBAC stands behind it. CreateAccessEntry draws one identifier from the request's
// [IDMint], the UUID its ARN ends in. The entries EKS creates on its own — the cluster creator's, a
// node group's node role's, a Fargate profile's pod execution role's — draw theirs from the side
// stream the creating operation names.

// eksAccessEntryTypes is the access entry type enumeration: the list EKS was observed refusing an
// unknown type with, "AccessEntry type must be one of [EC2_LINUX, EC2_WINDOWS, FARGATE_LINUX,
// HYBRID_LINUX, EC2, STANDARD]" (hashicorp/terraform-provider-aws#36742), and HYPERPOD_LINUX, which
// CreateAccessEntry's page adds.
var eksAccessEntryTypes = []string{"EC2_LINUX", "EC2_WINDOWS", "FARGATE_LINUX", "HYBRID_LINUX", "EC2", "STANDARD", "HYPERPOD_LINUX"}

// eksPrincipalARNPattern is the shape an access entry's principalArn takes: an IAM role or user. The
// page: "The ARN of the IAM principal for the AccessEntry. You can specify one ARN for each access
// entry. You can't specify the same ARN in more than one access entry" (CreateAccessEntry).
var eksPrincipalARNPattern = regexp.MustCompile(`^arn:aws[a-z-]*:iam::(\d{12}):(role|user)/(.+)$`)

// eksRoutablePrincipal reports whether s is a principal an access entry can be held for: an IAM role
// or user ([eksPrincipalARNPattern]), or the account root, whose entry a cluster created by an
// unattributed caller carries ([EKSPlugin.creatorPrincipal]).
func eksRoutablePrincipal(s string) bool {
	return eksPrincipalARNPattern.MatchString(s) || eksRootPrincipalPattern.MatchString(s)
}

// eksRootPrincipalPattern is an account root's ARN.
var eksRootPrincipalPattern = regexp.MustCompile(`^arn:aws[a-z-]*:iam::\d{12}:root$`)

// eksAccessPolicyARNPattern is the shape an access policy's ARN takes ([eksAccessPolicyARN]).
var eksAccessPolicyARNPattern = regexp.MustCompile(`^arn:aws[a-z-]*:eks::aws:cluster-access-policy/[^/]+$`)

// eksAccessPolicies are the access policies ListAccessPolicies lists and AssociateAccessPolicy
// accepts, in the order the user guide's access-policy-permissions.html gives them.
var eksAccessPolicies = []string{
	"AmazonEKSAdminPolicy", "AmazonEKSClusterAdminPolicy", "AmazonEKSAdminViewPolicy", "AmazonEKSEditPolicy",
	"AmazonEKSViewPolicy", "AmazonEKSPodIdentityPolicy", "AmazonEKSSecretAdminPolicy", "AmazonEKSSecretReaderPolicy",
	"AmazonEKSAutoNodePolicy", "AmazonEKSBlockStoragePolicy", "AmazonEKSLoadBalancingPolicy", "AmazonEKSNetworkingPolicy",
	"AmazonEKSComputePolicy", "AmazonEKSBlockStorageClusterPolicy", "AmazonEKSComputeClusterPolicy",
	"AmazonEKSLoadBalancingClusterPolicy", "AmazonEKSNetworkingClusterPolicy", "AmazonEKSHybridPolicy",
	"AmazonEKSClusterInsightsPolicy", "AWSBackupFullAccessPolicyForBackup", "AWSBackupFullAccessPolicyForRestore",
	"AmazonEKSACKPolicy", "AmazonEKSArgoCDClusterPolicy", "AmazonEKSArgoCDPolicy", "AmazonEKSKROPolicy",
}

// eksAccessPolicyARN is an access policy's ARN: arn:aws:eks::aws:cluster-access-policy/{name}.
func eksAccessPolicyARN(name string) string {
	return "arn:aws:eks::aws:cluster-access-policy/" + name
}

// eksAccessEntryNotFound is the refusal for a principal with no access entry: ResourceNotFoundException
// "The specified principalArn could not be found. You can view your available access entries with
// 'list-access-entries'.", EKS's observed wording (terraform-aws-modules/terraform-aws-eks#3024).
func eksAccessEntryNotFound(cluster string) *AWSError {
	return eksResourceNotFound("The specified principalArn could not be found. You can view your available access entries with 'list-access-entries'.",
		&eksMembers{Cluster: cluster})
}

// requireAccessEntryCluster loads a cluster for an access-entry operation. A cluster whose
// authentication mode is CONFIG_MAP admits none: InvalidRequestException "The cluster's
// authentication mode must be set to one of [API, API_AND_CONFIG_MAP] to perform this operation.",
// EKS's observed wording (terraform-aws-modules/terraform-aws-eks#3048).
func (p *EKSPlugin) requireAccessEntryCluster(reqCtx *RequestContext, name string) (*EKSCluster, error) {
	c, _, err := p.observedCluster(reqCtx, name, false)
	if err != nil {
		return nil, err
	}
	if c.AuthenticationMode == "CONFIG_MAP" {
		return nil, eksInvalidRequest("The cluster's authentication mode must be set to one of [API, API_AND_CONFIG_MAP] to perform this operation.",
			&eksMembers{Cluster: name})
	}
	return c, nil
}

// eksAccessEntryKey is the key of a principal's access entry.
func eksAccessEntryKey(reqCtx *RequestContext, cluster, principal string) string {
	return eksChildKey(eksAccessEntryPrefix, eksScope(reqCtx), cluster, principal)
}

// loadAccessEntry loads a principal's access entry, refusing one that does not exist.
func (p *EKSPlugin) loadAccessEntry(reqCtx *RequestContext, cluster, principal string) (*EKSAccessEntry, error) {
	var e EKSAccessEntry
	found, err := eksGetRecord(context.Background(), p.state, eksAccessEntryKey(reqCtx, cluster, principal), &e)
	if err != nil {
		return nil, err
	}
	if !found {
		return nil, eksAccessEntryNotFound(cluster)
	}
	return &e, nil
}

// eksDefaultUsername is the Kubernetes username an access entry of type for principal takes when the
// request names none, per CreateAccessEntry's page: for STANDARD, an IAM role's
// arn:aws:sts::{account}:assumed-role/{role name}/{{SessionName}}, with any path removed, and an IAM
// user's ARN; for EC2_LINUX and EC2_WINDOWS, system:node:{{EC2PrivateDNSName}}; and for the other
// node types, system:node:{{SessionName}}.
func eksDefaultUsername(entryType, principal string) string {
	switch entryType {
	case "STANDARD":
		match := eksPrincipalARNPattern.FindStringSubmatch(principal)
		if match == nil || match[2] != "role" {
			return principal
		}
		partition := strings.Split(principal, ":")[1]
		return "arn:" + partition + ":sts::" + match[1] + ":assumed-role/" + iamFriendlyName(match[3]) + "/{{SessionName}}"
	case "EC2_LINUX", "EC2_WINDOWS":
		return "system:node:{{EC2PrivateDNSName}}"
	default:
		return "system:node:{{SessionName}}"
	}
}

// eksAccessEntryARN is an access entry's ARN:
// arn:aws:eks:{region}:{account}:access-entry/{cluster}/{role|user}/{principal account}/{name}/{uuid}.
func eksAccessEntryARN(reqCtx *RequestContext, cluster, principal, uuid string) string {
	kind, account, name := "user", reqCtx.AccountID, "root"
	if match := eksPrincipalARNPattern.FindStringSubmatch(principal); match != nil {
		account, kind, name = match[1], match[2], iamFriendlyName(match[3])
	}
	return "arn:aws:eks:" + reqCtx.Region + ":" + reqCtx.AccountID + ":access-entry/" + cluster + "/" + kind + "/" + account + "/" + name + "/" + uuid
}

// eksCheckEntryPrincipal refuses a principalArn that is absent, not an IAM role or user ARN, or a
// service-linked role, which EKS refuses with InvalidParameterException "The caller is not allowed
// to modify access entries with a principalArn value of a Service Linked Role" (observed,
// hashicorp/terraform-provider-aws#36742). The other messages are substrate's own.
func eksCheckEntryPrincipal(principal string, m *eksMembers) error {
	if principal == "" {
		return eksInvalidParameter("principalArn is required.", m)
	}
	if !eksPrincipalARNPattern.MatchString(principal) {
		return eksInvalidParameter(fmt.Sprintf("principalArn %q is not an IAM role or user ARN.", principal), m)
	}
	if strings.Contains(principal, ":role/aws-service-role/") {
		return eksInvalidParameter("The caller is not allowed to modify access entries with a principalArn value of a Service Linked Role", m)
	}
	return nil
}

// eksCheckEntryGroups refuses kubernetesGroups or a username on an entry type that takes neither:
// every type but STANDARD. The kubernetesGroups wording is EKS's observed one, "The specified
// kubernetesGroups is invalid: setting kubernetesGroups is not allowed when the type is
// \"EC2_LINUX\"" (hashicorp/terraform-provider-aws#36742); the username one is substrate's own.
func eksCheckEntryGroups(entryType string, groups []string, username string, m *eksMembers) error {
	if entryType == "STANDARD" {
		return nil
	}
	if len(groups) > 0 {
		return eksInvalidParameter(fmt.Sprintf("The specified kubernetesGroups is invalid: setting kubernetesGroups is not allowed when the type is %q", entryType), m)
	}
	if username != "" {
		return eksInvalidParameter(fmt.Sprintf("username can't be set on an access entry of type %q.", entryType), m)
	}
	return nil
}

// createAccessEntry handles CreateAccessEntry (POST /clusters/{name}/access-entries). type defaults
// to STANDARD and username to [eksDefaultUsername]. A principal that already has an entry is
// ResourceInUseException "The specified access entry resource is already in use on this cluster.",
// EKS's observed wording (hashicorp/terraform-provider-aws#36742); so is a principal a node group or
// Fargate profile already made one for.
func (p *EKSPlugin) createAccessEntry(reqCtx *RequestContext, req *AWSRequest, pp eksPathParams) (*AWSResponse, error) {
	var in struct {
		PrincipalARN       string            `json:"principalArn"`
		KubernetesGroups   []string          `json:"kubernetesGroups"`
		Tags               map[string]string `json:"tags"`
		ClientRequestToken string            `json:"clientRequestToken"`
		Username           string            `json:"username"`
		Type               string            `json:"type"`
	}
	if err := eksDecodeBody(req, &in); err != nil {
		return nil, err
	}
	m := &eksMembers{Cluster: pp.Cluster}
	if err := eksCheckEntryPrincipal(in.PrincipalARN, m); err != nil {
		return nil, err
	}
	entryType := in.Type
	if entryType == "" {
		entryType = "STANDARD"
	}
	if !slices.Contains(eksAccessEntryTypes, entryType) {
		return nil, eksInvalidParameter("AccessEntry type must be one of ["+strings.Join(eksAccessEntryTypes, ", ")+"]", m)
	}
	if err := eksCheckEntryGroups(entryType, in.KubernetesGroups, in.Username, m); err != nil {
		return nil, err
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	c, err := p.requireAccessEntryCluster(reqCtx, pp.Cluster)
	if err != nil {
		return nil, err
	}
	key := eksAccessEntryKey(reqCtx, c.Name, in.PrincipalARN)
	var existing EKSAccessEntry
	found, err := eksGetRecord(context.Background(), p.state, key, &existing)
	if err != nil {
		return nil, err
	}
	if found {
		return nil, eksResourceInUse("The specified access entry resource is already in use on this cluster.", m)
	}
	username := in.Username
	if username == "" {
		username = eksDefaultUsername(entryType, in.PrincipalARN)
	}
	now := p.eksNow()
	e := EKSAccessEntry{
		ClusterName:      c.Name,
		PrincipalARN:     in.PrincipalARN,
		ARN:              eksAccessEntryARN(reqCtx, c.Name, in.PrincipalARN, eksUUIDResourceID(reqCtx.IDs)),
		KubernetesGroups: slices.Clone(in.KubernetesGroups),
		Username:         username,
		Type:             entryType,
		Tags:             in.Tags,
		AccountID:        reqCtx.AccountID,
		Region:           reqCtx.Region,
		CreatedAt:        now,
		ModifiedAt:       now,
	}
	if err := eksPutRecord(context.Background(), p.state, key, e); err != nil {
		return nil, err
	}
	return eksJSONResponse(map[string]any{"accessEntry": eksAccessEntryWire(&e)})
}

// ensureNodeEntry creates the access entry EKS makes for a node group's node role or a Fargate
// profile's pod execution role, unless the principal has one. Its ARN's UUID is drawn from stream,
// the side stream the creating operation names, so the draw changes no main-stream identifier.
func (p *EKSPlugin) ensureNodeEntry(reqCtx *RequestContext, c *EKSCluster, principal, entryType string, stream *IDMint) error {
	key := eksAccessEntryKey(reqCtx, c.Name, principal)
	var existing EKSAccessEntry
	found, err := eksGetRecord(context.Background(), p.state, key, &existing)
	if err != nil || found {
		return err
	}
	now := p.eksNow()
	return eksPutRecord(context.Background(), p.state, key, EKSAccessEntry{
		ClusterName:  c.Name,
		PrincipalARN: principal,
		ARN:          eksAccessEntryARN(reqCtx, c.Name, principal, eksUUIDResourceID(stream)),
		Username:     eksDefaultUsername(entryType, principal),
		Type:         entryType,
		AccountID:    reqCtx.AccountID,
		Region:       reqCtx.Region,
		CreatedAt:    now,
		ModifiedAt:   now,
	})
}

// creatorPrincipal is the IAM principal a cluster's creator access entry names: the caller's IAM
// user or role, the role behind an assumed-role session, or the account root for a caller substrate
// cannot attribute to either. A session's ARN carries its role's name but not the role's path, so
// the role's ARN is read from IAM's record of it, which keeps a path such as an IAM Identity Center
// role's /aws-reserved/sso.amazonaws.com/. A session whose role IAM holds no record of — a
// credential registered without creating the role — names the role at the root path, the one ARN
// its name alone gives.
func (p *EKSPlugin) creatorPrincipal(reqCtx *RequestContext) (string, error) {
	root := "arn:aws:iam::" + reqCtx.AccountID + ":root"
	if reqCtx.Principal == nil {
		return root, nil
	}
	entity, ok := iamEntityForPrincipalARN(reqCtx.Principal.ARN)
	if !ok {
		return root, nil
	}
	if !strings.Contains(reqCtx.Principal.ARN, ":assumed-role/") {
		return reqCtx.Principal.ARN, nil
	}
	raw, err := p.state.Get(context.Background(), iamNamespace, iamRoleKey(entity.Account, entity.Name))
	if err != nil {
		return "", fmt.Errorf("eks creator role %s: %w", entity.Name, err)
	}
	if raw != nil {
		var role IAMRole
		if err := json.Unmarshal(raw, &role); err != nil {
			return "", fmt.Errorf("eks creator role %s: %w", entity.Name, err)
		}
		if role.ARN != "" {
			return role.ARN, nil
		}
	}
	return "arn:aws:iam::" + entity.Account + ":role/" + entity.Name, nil
}

// bootstrapCreatorEntry creates the cluster creator's access entry, a STANDARD entry with
// AmazonEKSClusterAdminPolicy associated at cluster scope, as CreateAccessConfigRequest's
// bootstrapClusterCreatorAdminPermissions documents ("the IAM principal creating the cluster has
// Kubernetes cluster administrator access"); the policy is the one EKS was observed associating
// (terraform-aws-modules/terraform-aws-eks#3293). Its ARN's UUID comes from the
// "creator-access-entry" side stream.
func (p *EKSPlugin) bootstrapCreatorEntry(reqCtx *RequestContext, c *EKSCluster) error {
	principal, err := p.creatorPrincipal(reqCtx)
	if err != nil {
		return err
	}
	now := c.CreatedAt
	return eksPutRecord(context.Background(), p.state, eksAccessEntryKey(reqCtx, c.Name, principal), EKSAccessEntry{
		ClusterName:  c.Name,
		PrincipalARN: principal,
		ARN:          eksAccessEntryARN(reqCtx, c.Name, principal, eksUUIDResourceID(reqCtx.IDs.Stream("creator-access-entry"))),
		Username:     eksDefaultUsername("STANDARD", principal),
		Type:         "STANDARD",
		Policies: []EKSAssociatedPolicy{{
			PolicyARN:    eksAccessPolicyARN("AmazonEKSClusterAdminPolicy"),
			AccessScope:  EKSAccessScope{Type: "cluster"},
			AssociatedAt: now,
			ModifiedAt:   now,
		}},
		AccountID:  reqCtx.AccountID,
		Region:     reqCtx.Region,
		CreatedAt:  now,
		ModifiedAt: now,
	})
}

// describeAccessEntry handles DescribeAccessEntry (GET /clusters/{name}/access-entries/{principalArn}).
func (p *EKSPlugin) describeAccessEntry(reqCtx *RequestContext, pp eksPathParams) (*AWSResponse, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if _, err := p.requireAccessEntryCluster(reqCtx, pp.Cluster); err != nil {
		return nil, err
	}
	e, err := p.loadAccessEntry(reqCtx, pp.Cluster, pp.PrincipalARN)
	if err != nil {
		return nil, err
	}
	return eksJSONResponse(map[string]any{"accessEntry": eksAccessEntryWire(e)})
}

// listAccessEntries handles ListAccessEntries (GET /clusters/{name}/access-entries): the cluster's
// entries' principal ARNs, sorted, narrowed to those with associatedPolicyArn associated when the
// query names one.
func (p *EKSPlugin) listAccessEntries(reqCtx *RequestContext, req *AWSRequest, pp eksPathParams) (*AWSResponse, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if _, err := p.requireAccessEntryCluster(reqCtx, pp.Cluster); err != nil {
		return nil, err
	}
	entries, err := eksListRecords[EKSAccessEntry](context.Background(), p.state, eksChildPrefix(eksAccessEntryPrefix, eksScope(reqCtx), pp.Cluster))
	if err != nil {
		return nil, err
	}
	policy := req.Params["associatedPolicyArn"]
	var principals []string
	for _, e := range entries {
		if policy == "" || slices.ContainsFunc(e.Policies, func(ap EKSAssociatedPolicy) bool { return ap.PolicyARN == policy }) {
			principals = append(principals, e.PrincipalARN)
		}
	}
	items, next, err := eksPage(req, "ListAccessEntries", map[string][]string{"associatedPolicyArn": {policy}}, principals, func(s string) string { return s })
	if err != nil {
		return nil, err
	}
	return eksPageResponse("accessEntries", items, next)
}

// updateAccessEntry handles UpdateAccessEntry (POST /clusters/{name}/access-entries/{principalArn}):
// kubernetesGroups replaces the entry's groups, and username its username, each when the request
// carries it.
func (p *EKSPlugin) updateAccessEntry(reqCtx *RequestContext, req *AWSRequest, pp eksPathParams) (*AWSResponse, error) {
	var in struct {
		KubernetesGroups   *[]string `json:"kubernetesGroups"`
		ClientRequestToken string    `json:"clientRequestToken"`
		Username           *string   `json:"username"`
	}
	if err := eksDecodeBody(req, &in); err != nil {
		return nil, err
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if _, err := p.requireAccessEntryCluster(reqCtx, pp.Cluster); err != nil {
		return nil, err
	}
	e, err := p.loadAccessEntry(reqCtx, pp.Cluster, pp.PrincipalARN)
	if err != nil {
		return nil, err
	}
	var groups []string
	if in.KubernetesGroups != nil {
		groups = *in.KubernetesGroups
	}
	username := ""
	if in.Username != nil {
		username = *in.Username
	}
	if err := eksCheckEntryGroups(e.Type, groups, username, &eksMembers{Cluster: pp.Cluster}); err != nil {
		return nil, err
	}
	if in.KubernetesGroups != nil {
		e.KubernetesGroups = slices.Clone(groups)
	}
	if username != "" {
		e.Username = username
	}
	e.ModifiedAt = p.eksNow()
	if err := eksPutRecord(context.Background(), p.state, eksAccessEntryKey(reqCtx, e.ClusterName, e.PrincipalARN), e); err != nil {
		return nil, err
	}
	return eksJSONResponse(map[string]any{"accessEntry": eksAccessEntryWire(e)})
}

// deleteAccessEntry handles DeleteAccessEntry (DELETE /clusters/{name}/access-entries/{principalArn}),
// removing the entry and its policy associations.
func (p *EKSPlugin) deleteAccessEntry(reqCtx *RequestContext, pp eksPathParams) (*AWSResponse, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if _, err := p.requireAccessEntryCluster(reqCtx, pp.Cluster); err != nil {
		return nil, err
	}
	if _, err := p.loadAccessEntry(reqCtx, pp.Cluster, pp.PrincipalARN); err != nil {
		return nil, err
	}
	if err := p.state.Delete(context.Background(), eksNamespace, eksAccessEntryKey(reqCtx, pp.Cluster, pp.PrincipalARN)); err != nil {
		return nil, fmt.Errorf("eks deleteAccessEntry: %w", err)
	}
	return eksJSONResponse(map[string]any{})
}

// associateAccessPolicy handles AssociateAccessPolicy
// (POST /clusters/{name}/access-entries/{principalArn}/access-policies). The policy must be one
// ListAccessPolicies lists, or the request is ResourceNotFoundException "The specified policyArn
// could not be found. You can view your available access policies with 'list-access-policies'.",
// EKS's observed wording (hashicorp/terraform-provider-aws#36742). accessScope.type is cluster or
// namespace, and a namespace scope names at least one namespace. Associating a policy already
// associated replaces its scope. Only a STANDARD entry takes policies. The scope and type messages
// are substrate's own.
func (p *EKSPlugin) associateAccessPolicy(reqCtx *RequestContext, req *AWSRequest, pp eksPathParams) (*AWSResponse, error) {
	var in struct {
		PolicyARN   string          `json:"policyArn"`
		AccessScope *EKSAccessScope `json:"accessScope"`
	}
	if err := eksDecodeBody(req, &in); err != nil {
		return nil, err
	}
	m := &eksMembers{Cluster: pp.Cluster}
	if in.PolicyARN == "" {
		return nil, eksInvalidParameter("policyArn is required.", m)
	}
	if in.AccessScope == nil {
		return nil, eksInvalidParameter("accessScope is required.", m)
	}
	scope := *in.AccessScope
	switch {
	case scope.Type != "cluster" && scope.Type != "namespace":
		return nil, eksInvalidParameter(fmt.Sprintf("accessScope type %q is not one of [cluster, namespace].", scope.Type), m)
	case scope.Type == "namespace" && len(scope.Namespaces) == 0:
		return nil, eksInvalidParameter("An accessScope of type namespace requires at least one namespace.", m)
	case scope.Type == "cluster" && len(scope.Namespaces) > 0:
		return nil, eksInvalidParameter("An accessScope of type cluster takes no namespaces.", m)
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if _, err := p.requireAccessEntryCluster(reqCtx, pp.Cluster); err != nil {
		return nil, err
	}
	e, err := p.loadAccessEntry(reqCtx, pp.Cluster, pp.PrincipalARN)
	if err != nil {
		return nil, err
	}
	if !slices.ContainsFunc(eksAccessPolicies, func(name string) bool { return eksAccessPolicyARN(name) == in.PolicyARN }) {
		return nil, eksResourceNotFound("The specified policyArn could not be found. You can view your available access policies with 'list-access-policies'.", m)
	}
	if e.Type != "STANDARD" {
		return nil, eksInvalidRequest(fmt.Sprintf("An access entry of type %q takes no access policies.", e.Type), m)
	}
	now := p.eksNow()
	ap := EKSAssociatedPolicy{PolicyARN: in.PolicyARN, AccessScope: scope, AssociatedAt: now, ModifiedAt: now}
	if i := slices.IndexFunc(e.Policies, func(have EKSAssociatedPolicy) bool { return have.PolicyARN == in.PolicyARN }); i >= 0 {
		ap.AssociatedAt = e.Policies[i].AssociatedAt
		e.Policies[i] = ap
	} else {
		e.Policies = append(e.Policies, ap)
	}
	if err := eksPutRecord(context.Background(), p.state, eksAccessEntryKey(reqCtx, e.ClusterName, e.PrincipalARN), e); err != nil {
		return nil, err
	}
	return eksJSONResponse(map[string]any{
		"clusterName":            e.ClusterName,
		"principalArn":           e.PrincipalARN,
		"associatedAccessPolicy": eksAssociatedPolicyWire(ap),
	})
}

// disassociateAccessPolicy handles DisassociateAccessPolicy
// (DELETE /clusters/{name}/access-entries/{principalArn}/access-policies/{policyArn}). A policy not
// associated with the entry is ResourceNotFoundException; the message is substrate's own.
func (p *EKSPlugin) disassociateAccessPolicy(reqCtx *RequestContext, pp eksPathParams) (*AWSResponse, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if _, err := p.requireAccessEntryCluster(reqCtx, pp.Cluster); err != nil {
		return nil, err
	}
	e, err := p.loadAccessEntry(reqCtx, pp.Cluster, pp.PrincipalARN)
	if err != nil {
		return nil, err
	}
	i := slices.IndexFunc(e.Policies, func(have EKSAssociatedPolicy) bool { return have.PolicyARN == pp.PolicyARN })
	if i < 0 {
		return nil, eksResourceNotFound("The access policy "+pp.PolicyARN+" is not associated with the access entry.", &eksMembers{Cluster: pp.Cluster})
	}
	e.Policies = slices.Delete(e.Policies, i, i+1)
	if err := eksPutRecord(context.Background(), p.state, eksAccessEntryKey(reqCtx, e.ClusterName, e.PrincipalARN), e); err != nil {
		return nil, err
	}
	return eksJSONResponse(map[string]any{})
}

// listAssociatedAccessPolicies handles ListAssociatedAccessPolicies
// (GET /clusters/{name}/access-entries/{principalArn}/access-policies), in pages sorted by policy ARN.
func (p *EKSPlugin) listAssociatedAccessPolicies(reqCtx *RequestContext, req *AWSRequest, pp eksPathParams) (*AWSResponse, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if _, err := p.requireAccessEntryCluster(reqCtx, pp.Cluster); err != nil {
		return nil, err
	}
	e, err := p.loadAccessEntry(reqCtx, pp.Cluster, pp.PrincipalARN)
	if err != nil {
		return nil, err
	}
	items, next, err := eksPage(req, "ListAssociatedAccessPolicies", map[string][]string{"principalArn": {e.PrincipalARN}}, e.Policies,
		func(ap EKSAssociatedPolicy) string { return ap.PolicyARN })
	if err != nil {
		return nil, err
	}
	out := make([]eksAssociatedPolicyOut, len(items))
	for i, ap := range items {
		out[i] = eksAssociatedPolicyWire(ap)
	}
	body := map[string]any{"clusterName": e.ClusterName, "principalArn": e.PrincipalARN, "associatedAccessPolicies": out}
	if next != "" {
		body["nextToken"] = next
	}
	return eksJSONResponse(body)
}

// eksAccessPolicyOut is the AccessPolicy structure.
type eksAccessPolicyOut struct {
	Name string `json:"name"`
	ARN  string `json:"arn"`
}

// listAccessPolicies handles ListAccessPolicies (GET /access-policies): [eksAccessPolicies], in pages
// sorted by name.
func (p *EKSPlugin) listAccessPolicies(_ *RequestContext, req *AWSRequest) (*AWSResponse, error) {
	policies := make([]eksAccessPolicyOut, len(eksAccessPolicies))
	for i, name := range eksAccessPolicies {
		policies[i] = eksAccessPolicyOut{Name: name, ARN: eksAccessPolicyARN(name)}
	}
	items, next, err := eksPage(req, "ListAccessPolicies", nil, policies, func(ap eksAccessPolicyOut) string { return ap.Name })
	if err != nil {
		return nil, err
	}
	return eksPageResponse("accessPolicies", items, next)
}
