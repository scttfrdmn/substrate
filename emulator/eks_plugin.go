package emulator

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"
)

// EKSPlugin emulates the Amazon Elastic Kubernetes Service control-plane API (#1716): clusters,
// managed node groups, Fargate profiles, add-ons, access entries, OIDC identity provider configs,
// updates and tags, over the REST-JSON protocol botocore's eks 2017-11-01 model declares.
//
// It models what the EKS API reports, never what runs inside a cluster: there is no Kubernetes API
// server behind a cluster's endpoint, a node group launches no instances, and an add-on installs
// nothing. A node group reports the Auto Scaling group name EKS would create, but no group exists
// (#1764 tracks backing it with one). The one resource created outside EKS is the cluster security
// group, which EKS creates in the cluster's VPC and Terraform modules tag and reference; see
// eks_cluster_sg.go.
type EKSPlugin struct {
	state    StateManager
	logger   Logger
	tc       *TimeController
	registry *PluginRegistry

	// mu serializes every read-check-write of an EKS record: a create's duplicate check and
	// write, a delete's dependency check and removal, an update's read and rewrite, and a tag
	// merge. It is taken before seedMu, never after it, and EC2 never takes it, so holding it
	// across the cluster security group's creation in EC2 cannot deadlock.
	mu sync.Mutex
	// seedMu serializes the read-modify-write of a progression's observation counter; see
	// [progression.observe].
	seedMu sync.Mutex
}

// eksNamespace is the [StateManager] namespace EKS records live in.
const eksNamespace = "eks"

// Name returns the service name "eks".
func (p *EKSPlugin) Name() string { return eksNamespace }

// Initialize sets up the EKSPlugin with the provided configuration.
func (p *EKSPlugin) Initialize(_ context.Context, cfg PluginConfig) error {
	p.state = cfg.State
	p.logger = cfg.Logger
	if tc, ok := cfg.Options["time_controller"].(*TimeController); ok {
		p.tc = tc
	} else {
		p.tc = NewTimeController(time.Now())
	}
	if reg, ok := cfg.Options["registry"].(*PluginRegistry); ok {
		p.registry = reg
	}
	return nil
}

// Shutdown is a no-op for EKSPlugin.
func (p *EKSPlugin) Shutdown(_ context.Context) error { return nil }

// eksPathParams are the path parameters an EKS route carries. Each is empty when the route has
// none of that kind.
type eksPathParams struct {
	Cluster        string
	Nodegroup      string
	FargateProfile string
	Addon          string
	PrincipalARN   string
	PolicyARN      string
	UpdateID       string
	ResourceARN    string
}

// HandleRequest dispatches an EKS REST-JSON request to its handler.
func (p *EKSPlugin) HandleRequest(ctx *RequestContext, req *AWSRequest) (*AWSResponse, error) {
	op, params := parseEKSOperation(requestMethod(req), req.Path, req.RawPath)
	switch op {
	case "CreateCluster":
		return p.createCluster(ctx, req)
	case "DescribeCluster":
		return p.describeCluster(ctx, params)
	case "ListClusters":
		return p.listClusters(ctx, req)
	case "DeleteCluster":
		return p.deleteCluster(ctx, params)
	case "UpdateClusterConfig":
		return p.updateClusterConfig(ctx, req, params)
	case "UpdateClusterVersion":
		return p.updateClusterVersion(ctx, req, params)
	case "DescribeUpdate":
		return p.describeUpdate(ctx, req, params)
	case "ListUpdates":
		return p.listUpdates(ctx, req, params)
	case "CreateNodegroup":
		return p.createNodegroup(ctx, req, params)
	case "DescribeNodegroup":
		return p.describeNodegroup(ctx, params)
	case "ListNodegroups":
		return p.listNodegroups(ctx, req, params)
	case "DeleteNodegroup":
		return p.deleteNodegroup(ctx, params)
	case "UpdateNodegroupConfig":
		return p.updateNodegroupConfig(ctx, req, params)
	case "UpdateNodegroupVersion":
		return p.updateNodegroupVersion(ctx, req, params)
	case "CreateFargateProfile":
		return p.createFargateProfile(ctx, req, params)
	case "DescribeFargateProfile":
		return p.describeFargateProfile(ctx, params)
	case "ListFargateProfiles":
		return p.listFargateProfiles(ctx, req, params)
	case "DeleteFargateProfile":
		return p.deleteFargateProfile(ctx, params)
	case "CreateAddon":
		return p.createAddon(ctx, req, params)
	case "DescribeAddon":
		return p.describeAddon(ctx, params)
	case "ListAddons":
		return p.listAddons(ctx, req, params)
	case "UpdateAddon":
		return p.updateAddon(ctx, req, params)
	case "DeleteAddon":
		return p.deleteAddon(ctx, req, params)
	case "DescribeAddonVersions":
		return p.describeAddonVersions(ctx, req)
	case "CreateAccessEntry":
		return p.createAccessEntry(ctx, req, params)
	case "DescribeAccessEntry":
		return p.describeAccessEntry(ctx, params)
	case "ListAccessEntries":
		return p.listAccessEntries(ctx, req, params)
	case "UpdateAccessEntry":
		return p.updateAccessEntry(ctx, req, params)
	case "DeleteAccessEntry":
		return p.deleteAccessEntry(ctx, params)
	case "AssociateAccessPolicy":
		return p.associateAccessPolicy(ctx, req, params)
	case "DisassociateAccessPolicy":
		return p.disassociateAccessPolicy(ctx, params)
	case "ListAssociatedAccessPolicies":
		return p.listAssociatedAccessPolicies(ctx, req, params)
	case "ListAccessPolicies":
		return p.listAccessPolicies(ctx, req)
	case "AssociateIdentityProviderConfig":
		return p.associateIdentityProviderConfig(ctx, req, params)
	case "DescribeIdentityProviderConfig":
		return p.describeIdentityProviderConfig(ctx, req, params)
	case "DisassociateIdentityProviderConfig":
		return p.disassociateIdentityProviderConfig(ctx, req, params)
	case "ListIdentityProviderConfigs":
		return p.listIdentityProviderConfigs(ctx, req, params)
	case "TagResource":
		return p.tagResource(ctx, req, params)
	case "UntagResource":
		return p.untagResource(ctx, req, params)
	case "ListTagsForResource":
		return p.listTagsForResource(ctx, params)
	default:
		return nil, unknownRouteError(p.Name(), requestMethod(req), req.Path)
	}
}

// parseEKSOperation derives the EKS operation and its path parameters from the method and the
// path, against the requestUri each operation declares in botocore's eks model. rawPath is the
// path as the caller escaped it ([AWSRequest.RawPath]), or "" when it is path's default encoding.
//
// Two kinds of parameter carry slashes once decoded, so neither is read as one segment of path. A
// tag route's resourceArn is everything after /tags/, as Scheduler's is. An access entry's
// principalArn sits between /access-entries/ and either the end of the path, /access-policies, or
// /access-policies/{policyArn}, and an IAM role ARN may carry a path of its own, which may itself
// hold an access-policies segment. Every AWS SDK escapes a non-greedy label's slashes as %2F, so
// the access-entry arms route on rawPath's segments when the principal arrives that way
// ([parseEKSAccessEntryRaw]); only a principal sent with literal slashes is routed on the decoded
// path ([parseEKSAccessEntryPath]). Every other parameter is one segment, and a path with a further
// segment matches nothing.
func parseEKSOperation(method, path, rawPath string) (string, eksPathParams) {
	var pp eksPathParams
	switch {
	case path == "/clusters":
		return eksPick(method, map[string]string{http.MethodPost: "CreateCluster", http.MethodGet: "ListClusters"}), pp
	case path == "/addons/supported-versions":
		return eksPick(method, map[string]string{http.MethodGet: "DescribeAddonVersions"}), pp
	case path == "/access-policies":
		return eksPick(method, map[string]string{http.MethodGet: "ListAccessPolicies"}), pp
	case strings.HasPrefix(path, "/tags/"):
		pp.ResourceARN = strings.TrimPrefix(path, "/tags/")
		return eksPick(method, map[string]string{
			http.MethodPost: "TagResource", http.MethodGet: "ListTagsForResource", http.MethodDelete: "UntagResource",
		}), pp
	case !strings.HasPrefix(path, "/clusters/"):
		return "", pp
	}

	rest := strings.TrimPrefix(path, "/clusters/")
	name, sub, hasSub := strings.Cut(rest, "/")
	pp.Cluster = name
	if !hasSub {
		return eksPick(method, map[string]string{http.MethodGet: "DescribeCluster", http.MethodDelete: "DeleteCluster"}), pp
	}

	if principal, ok := strings.CutPrefix(sub, "access-entries/"); ok {
		if op, raw, ok := parseEKSAccessEntryRaw(method, rawPath, pp); ok {
			return op, raw
		}
		return parseEKSAccessEntryPath(method, principal, pp)
	}

	segs := strings.Split(sub, "/")
	switch segs[0] {
	case "update-config":
		if len(segs) == 1 {
			return eksPick(method, map[string]string{http.MethodPost: "UpdateClusterConfig"}), pp
		}
	case "updates":
		switch len(segs) {
		case 1:
			return eksPick(method, map[string]string{http.MethodPost: "UpdateClusterVersion", http.MethodGet: "ListUpdates"}), pp
		case 2:
			pp.UpdateID = segs[1]
			return eksPick(method, map[string]string{http.MethodGet: "DescribeUpdate"}), pp
		}
	case "node-groups":
		switch len(segs) {
		case 1:
			return eksPick(method, map[string]string{http.MethodPost: "CreateNodegroup", http.MethodGet: "ListNodegroups"}), pp
		case 2:
			pp.Nodegroup = segs[1]
			return eksPick(method, map[string]string{http.MethodGet: "DescribeNodegroup", http.MethodDelete: "DeleteNodegroup"}), pp
		case 3:
			pp.Nodegroup = segs[1]
			switch segs[2] {
			case "update-config":
				return eksPick(method, map[string]string{http.MethodPost: "UpdateNodegroupConfig"}), pp
			case "update-version":
				return eksPick(method, map[string]string{http.MethodPost: "UpdateNodegroupVersion"}), pp
			}
		}
	case "fargate-profiles":
		switch len(segs) {
		case 1:
			return eksPick(method, map[string]string{http.MethodPost: "CreateFargateProfile", http.MethodGet: "ListFargateProfiles"}), pp
		case 2:
			pp.FargateProfile = segs[1]
			return eksPick(method, map[string]string{http.MethodGet: "DescribeFargateProfile", http.MethodDelete: "DeleteFargateProfile"}), pp
		}
	case "addons":
		switch len(segs) {
		case 1:
			return eksPick(method, map[string]string{http.MethodPost: "CreateAddon", http.MethodGet: "ListAddons"}), pp
		case 2:
			pp.Addon = segs[1]
			return eksPick(method, map[string]string{http.MethodGet: "DescribeAddon", http.MethodDelete: "DeleteAddon"}), pp
		case 3:
			if segs[2] == "update" {
				pp.Addon = segs[1]
				return eksPick(method, map[string]string{http.MethodPost: "UpdateAddon"}), pp
			}
		}
	case "access-entries":
		if len(segs) == 1 {
			return eksPick(method, map[string]string{http.MethodPost: "CreateAccessEntry", http.MethodGet: "ListAccessEntries"}), pp
		}
	case "identity-provider-configs":
		switch len(segs) {
		case 1:
			return eksPick(method, map[string]string{http.MethodGet: "ListIdentityProviderConfigs"}), pp
		case 2:
			ops := map[string]string{
				"associate":    "AssociateIdentityProviderConfig",
				"describe":     "DescribeIdentityProviderConfig",
				"disassociate": "DisassociateIdentityProviderConfig",
			}
			if op, ok := ops[segs[1]]; ok && method == http.MethodPost {
				return op, pp
			}
		}
	}
	return "", eksPathParams{}
}

// parseEKSAccessEntryRaw routes an access-entry path on its escaped segments, which is exact: the
// principal and the policy ARN are one segment each, whatever slashes they hold once decoded. It
// reports false, leaving [parseEKSAccessEntryPath] to route, when rawPath is empty, is not an
// access-entry path, or carries the principal with literal slashes, so that its first segment
// decodes to no complete IAM role or user ARN.
func parseEKSAccessEntryRaw(method, rawPath string, pp eksPathParams) (string, eksPathParams, bool) {
	segs := strings.Split(strings.TrimPrefix(rawPath, "/"), "/")
	if rawPath == "" || len(segs) < 4 || segs[0] != "clusters" || segs[2] != "access-entries" {
		return "", pp, false
	}
	decoded := make([]string, 0, len(segs)-3)
	for _, seg := range segs[3:] {
		d, err := url.PathUnescape(seg)
		if err != nil {
			return "", pp, false
		}
		decoded = append(decoded, d)
	}
	if !eksPrincipalARNPattern.MatchString(decoded[0]) {
		return "", pp, false
	}
	pp.PrincipalARN = decoded[0]
	switch {
	case len(decoded) == 1:
		return eksPick(method, map[string]string{
			http.MethodGet: "DescribeAccessEntry", http.MethodPost: "UpdateAccessEntry", http.MethodDelete: "DeleteAccessEntry",
		}), pp, true
	case len(decoded) == 2 && decoded[1] == "access-policies":
		return eksPick(method, map[string]string{
			http.MethodPost: "AssociateAccessPolicy", http.MethodGet: "ListAssociatedAccessPolicies",
		}), pp, true
	case len(decoded) == 3 && decoded[1] == "access-policies":
		pp.PolicyARN = decoded[2]
		return eksPick(method, map[string]string{http.MethodDelete: "DisassociateAccessPolicy"}), pp, true
	}
	return "", eksPathParams{}, true
}

// parseEKSAccessEntryPath routes the part of a decoded access-entry path after /access-entries/,
// for a principal sent with literal slashes. A suffix is read as /access-policies or
// /access-policies/{policyArn} only when what precedes it is a complete IAM role or user ARN and
// the policy part an EKS access-policy ARN; otherwise the whole remainder is the principal. That
// still leaves one reading ambiguous — a role named access-policies under a path — which no SDK
// sends, since each escapes the principal's slashes ([parseEKSAccessEntryRaw]).
func parseEKSAccessEntryPath(method, rest string, pp eksPathParams) (string, eksPathParams) {
	const policies = "/access-policies"
	if i := strings.LastIndex(rest, policies+"/"); i >= 0 {
		principal, policy := rest[:i], rest[i+len(policies)+1:]
		if eksPrincipalARNPattern.MatchString(principal) && eksAccessPolicyARNPattern.MatchString(policy) {
			pp.PrincipalARN = principal
			pp.PolicyARN = policy
			return eksPick(method, map[string]string{http.MethodDelete: "DisassociateAccessPolicy"}), pp
		}
	}
	if principal, ok := strings.CutSuffix(rest, policies); ok && eksPrincipalARNPattern.MatchString(principal) {
		pp.PrincipalARN = principal
		return eksPick(method, map[string]string{
			http.MethodPost: "AssociateAccessPolicy", http.MethodGet: "ListAssociatedAccessPolicies",
		}), pp
	}
	pp.PrincipalARN = rest
	return eksPick(method, map[string]string{
		http.MethodGet: "DescribeAccessEntry", http.MethodPost: "UpdateAccessEntry", http.MethodDelete: "DeleteAccessEntry",
	}), pp
}

// eksPick returns the operation a route serves for method, or "" when the route serves none.
func eksPick(method string, ops map[string]string) string {
	return ops[method]
}

// eksScope is the account-and-Region prefix every EKS key carries.
func eksScope(reqCtx *RequestContext) string {
	return reqCtx.AccountID + "/" + reqCtx.Region
}

// eksDecodeBody decodes a request body into v. An empty body decodes as {}. A body that is not JSON
// is refused as InvalidParameterException with substrate's own message: EKS publishes no wording
// for it.
func eksDecodeBody(req *AWSRequest, v any) error {
	if len(req.Body) == 0 {
		return nil
	}
	if err := json.Unmarshal(req.Body, v); err != nil {
		return eksInvalidParameter("The request body is not valid JSON.", nil)
	}
	return nil
}

// eksJSONResponse serializes v as a 200 JSON response.
func eksJSONResponse(v any) (*AWSResponse, error) {
	body, err := json.Marshal(v)
	if err != nil {
		return nil, fmt.Errorf("eks json marshal: %w", err)
	}
	return &AWSResponse{
		StatusCode: http.StatusOK,
		Headers:    map[string]string{"Content-Type": "application/json"},
		Body:       body,
	}, nil
}

// eksTimestamp renders t as the REST-JSON protocol's default timestamp form, epoch seconds, kept to
// the millisecond.
func eksTimestamp(t time.Time) float64 {
	return float64(t.UnixMilli()) / 1000
}

// eksMaxResultsLimit is the largest page every EKS list operation takes. Each *MaxResults shape in
// the model is "min": 1, "max": 100, and each page says an absent maxResults returns 100 results.
const eksMaxResultsLimit = 100

// eksPage cuts one page of a listing for op, sorted by key, reading maxResults and nextToken from
// the query. The token is the shared cursor ([page]); filter names the request members that
// select the listing, so a token is refused when they change. maxResults outside 1 to 100 and a
// token this operation did not issue are InvalidParameterException with substrate's own messages:
// EKS publishes no wording for either.
func eksPage[T any](req *AWSRequest, op string, filter map[string][]string, items []T, key func(T) string) ([]T, string, error) {
	size := eksMaxResultsLimit
	if raw, ok := req.Params["maxResults"]; ok {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 1 || n > eksMaxResultsLimit {
			return nil, "", eksInvalidParameter("maxResults must be an integer from 1 to 100.", nil)
		}
		size = n
	}
	res, err := page(items, func(item T) cursorKey { return cursorKey{Sort: key(item)} },
		pageRequest{Op: op, Filter: filter, Token: req.Params["nextToken"], Size: size})
	if err != nil {
		if errors.Is(err, errPageToken) {
			return nil, "", eksInvalidParameter("The nextToken is not one this operation issued.", nil)
		}
		return nil, "", fmt.Errorf("eks %s page: %w", op, err)
	}
	return res.Items, res.Next, nil
}

// eksPageResponse renders a list response: items under member, and nextToken only when a further
// page exists, since the member is omitted on the last page rather than sent empty.
func eksPageResponse[T any](member string, items []T, next string) (*AWSResponse, error) {
	if items == nil {
		items = []T{}
	}
	out := map[string]any{member: items}
	if next != "" {
		out["nextToken"] = next
	}
	return eksJSONResponse(out)
}

// eksGetRecord loads the JSON record at key into v. found is false when no record is there.
func eksGetRecord(ctx context.Context, state StateManager, key string, v any) (bool, error) {
	data, err := state.Get(ctx, eksNamespace, key)
	if err != nil {
		return false, fmt.Errorf("eks get %s: %w", key, err)
	}
	if data == nil {
		return false, nil
	}
	if err := json.Unmarshal(data, v); err != nil {
		return false, fmt.Errorf("eks unmarshal %s: %w", key, err)
	}
	return true, nil
}

// eksPutRecord stores v as JSON at key.
func eksPutRecord(ctx context.Context, state StateManager, key string, v any) error {
	data, err := json.Marshal(v)
	if err != nil {
		return fmt.Errorf("eks marshal %s: %w", key, err)
	}
	if err := state.Put(ctx, eksNamespace, key, data); err != nil {
		return fmt.Errorf("eks put %s: %w", key, err)
	}
	return nil
}

// eksListRecords decodes every record under prefix, in key order.
func eksListRecords[T any](ctx context.Context, state StateManager, prefix string) ([]T, error) {
	keys, err := state.List(ctx, eksNamespace, prefix)
	if err != nil {
		return nil, fmt.Errorf("eks list %s: %w", prefix, err)
	}
	out := make([]T, 0, len(keys))
	for _, k := range keys {
		var rec T
		found, err := eksGetRecord(ctx, state, k, &rec)
		if err != nil {
			return nil, err
		}
		if found {
			out = append(out, rec)
		}
	}
	return out, nil
}

// eksDeletePrefix deletes every record under prefix.
func eksDeletePrefix(ctx context.Context, state StateManager, prefix string) error {
	keys, err := state.List(ctx, eksNamespace, prefix)
	if err != nil {
		return fmt.Errorf("eks list %s: %w", prefix, err)
	}
	for _, k := range keys {
		if err := state.Delete(ctx, eksNamespace, k); err != nil {
			return fmt.Errorf("eks delete %s: %w", k, err)
		}
	}
	return nil
}

// eksUUIDResourceID mints the UUID a node group, Fargate profile, add-on, access entry or identity
// provider config ARN ends in. EKS publishes no pattern for it; the ARNs on its pages end in a UUID.
func eksUUIDResourceID(m *IDMint) string {
	return m.UUID()
}

// eksCopyTags returns a copy of tags that is never nil, the form the wire's tags member takes: EKS
// answers {} for an untagged resource.
func eksCopyTags(tags map[string]string) map[string]string {
	out := make(map[string]string, len(tags))
	for k, v := range tags {
		out[k] = v
	}
	return out
}

// eksStringList returns list, or an empty list for nil, so a list member reads [] rather than null.
func eksStringList(list []string) []string {
	if list == nil {
		return []string{}
	}
	return list
}
