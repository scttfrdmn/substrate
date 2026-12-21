package emulator

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
)

// The resource an EKS request is authorized against.
//
// The Service Authorization Reference (vendored as emulator/authzref/eks.json) gives each EKS
// action the resource types it is decided against, in these ARN formats:
//
//	arn:${Partition}:eks:${Region}:${Account}:cluster/${ClusterName}
//	arn:${Partition}:eks:${Region}:${Account}:nodegroup/${ClusterName}/${NodegroupName}/${UUID}
//	arn:${Partition}:eks:${Region}:${Account}:fargateprofile/${ClusterName}/${FargateProfileName}/${UUID}
//	arn:${Partition}:eks:${Region}:${Account}:addon/${ClusterName}/${AddonName}/${UUID}
//	arn:${Partition}:eks:${Region}:${Account}:access-entry/${ClusterName}/${IamIdentityType}/${IamIdentityAccountID}/${IamIdentityName}/${UUID}
//	arn:${Partition}:eks:${Region}:${Account}:identityproviderconfig/${ClusterName}/${IdentityProviderType}/${IdentityProviderConfigName}/${UUID}
//
// CreateCluster, ListClusters, DescribeAddonVersions and ListAccessPolicies support none, so they
// are decided against "*". A create or list under a cluster (CreateNodegroup, ListAddons, …)
// supports only cluster, and is decided against the cluster the path names. A request about one
// child is decided against that child.
//
// Every child ARN ends in a UUID minted at creation and known only to the stored record, so the
// ARN is read rather than assembled. A child that does not exist has none, and is named with the
// UUID segment as the literal "*", as an Auto Scaling group is ([asgAuthzResourceARN]): a statement
// naming the child by that pattern or naming the whole type matches it, and one naming another
// child does not. The resource carries the stored record's tags, so aws:ResourceTag conditions
// read what the resource carries. A record that cannot be read — a store failure, not an absent
// record — is reported as the resource's ReadErr, which refuses the request rather than deciding it
// without the tags a tag-conditioned Deny would match, as an EC2 security group rule's is (#1490).
//
// DescribeUpdate and ListUpdates support cluster, nodegroup and addon, and name a node group's or
// add-on's updates through the nodegroupName and addonName query members, so either of those makes
// the request about that child. A tag route is about the ARN its path names, when that ARN names an
// existing resource of a type the action supports; any other is decided against "*".

// eksAuthzResource is the resource an EKS request is decided against.
func eksAuthzResource(state StateManager, reqCtx *RequestContext, req *AWSRequest) authzResource {
	op, pp := parseEKSOperation(requestMethod(req), req.Path, req.RawPath)
	if op == "" {
		op = req.Operation
	}
	supports := func(kind string) bool { return authzActionSupportsResourceType(eksNamespace, op, kind) }
	scope := eksScope(reqCtx)
	base := "arn:aws:eks:" + reqCtx.Region + ":" + reqCtx.AccountID + ":"
	switch {
	case pp.ResourceARN != "":
		return eksAuthzTagTarget(state, reqCtx, pp.ResourceARN, supports)
	case pp.Cluster == "":
		return authzResource{ARN: "*"}
	}
	nodegroup, addon := pp.Nodegroup, pp.Addon
	if op == "DescribeUpdate" || op == "ListUpdates" {
		nodegroup, addon = req.Params["nodegroupName"], req.Params["addonName"]
	}
	switch {
	case nodegroup != "" && supports("nodegroup"):
		return eksAuthzStored(state, eksChildKey(eksNodegroupPrefix, scope, pp.Cluster, nodegroup),
			base+"nodegroup/"+pp.Cluster+"/"+nodegroup+"/*")
	case addon != "" && supports("addon"):
		return eksAuthzStored(state, eksChildKey(eksAddonPrefix, scope, pp.Cluster, addon),
			base+"addon/"+pp.Cluster+"/"+addon+"/*")
	case pp.FargateProfile != "" && supports("fargateprofile"):
		return eksAuthzStored(state, eksChildKey(eksFargateProfilePrefix, scope, pp.Cluster, pp.FargateProfile),
			base+"fargateprofile/"+pp.Cluster+"/"+pp.FargateProfile+"/*")
	case pp.PrincipalARN != "" && supports("access-entry"):
		return eksAuthzStored(state, eksAccessEntryKey(reqCtx, pp.Cluster, pp.PrincipalARN),
			eksAccessEntryARN(reqCtx, pp.Cluster, pp.PrincipalARN, "*"))
	case supports("identityproviderconfig"):
		var in struct {
			IdentityProviderConfig eksIDPConfigRef `json:"identityProviderConfig"`
		}
		if json.Unmarshal(req.Body, &in) != nil || in.IdentityProviderConfig.Name == "" {
			return authzResource{ARN: base + "identityproviderconfig/" + pp.Cluster + "/*"}
		}
		kind := in.IdentityProviderConfig.Type
		if kind == "" {
			kind = "*"
		}
		return eksAuthzStored(state, eksChildKey(eksIDPConfigPrefix, scope, pp.Cluster, in.IdentityProviderConfig.Name),
			base+"identityproviderconfig/"+pp.Cluster+"/"+kind+"/"+in.IdentityProviderConfig.Name+"/*")
	case supports("cluster"):
		return eksAuthzStored(state, eksClusterPrefix+scope+"/"+pp.Cluster, base+"cluster/"+pp.Cluster)
	}
	return authzResource{ARN: "*"}
}

// eksAuthzStored is the resource the record at key describes: its own ARN and tags, or absent
// when no record is there, which names the resource by the UUID-wildcard ARN. A record that cannot
// be read or decoded is absent with the failure as ReadErr.
func eksAuthzStored(state StateManager, key, absent string) authzResource {
	var stored struct {
		ARN  string            `json:"arn"`
		Tags map[string]string `json:"tags"`
	}
	found, err := eksGetRecord(context.Background(), state, key, &stored)
	if err != nil {
		return authzResource{ARN: absent, ReadErr: err}
	}
	if !found || stored.ARN == "" {
		return authzResource{ARN: absent}
	}
	return authzResource{ARN: stored.ARN, Tags: stored.Tags}
}

// eksAuthzTagTarget is the resource a tag route's ARN names: the ARN itself when it is an EKS ARN of
// a type the action supports, carrying the stored record's tags when it names an existing resource
// ([eksTagTargetKey]). An ARN of any other shape or type is decided against "*", and the handler
// refuses it as BadRequestException or NotFoundException after the decision.
func eksAuthzTagTarget(state StateManager, reqCtx *RequestContext, arn string, supports func(string) bool) authzResource {
	parts := strings.SplitN(arn, ":", 6)
	if len(parts) != 6 || parts[0] != "arn" || parts[2] != eksNamespace {
		return authzResource{ARN: "*"}
	}
	kind, _, _ := strings.Cut(parts[5], "/")
	if !supports(kind) {
		return authzResource{ARN: "*"}
	}
	key, err := eksTagTargetKey(state, reqCtx, arn)
	if err != nil {
		// BadRequestException or NotFoundException: the ARN names nothing stored, so it carries no
		// tags. Anything else is a store failure.
		var awsErr *AWSError
		if errors.As(err, &awsErr) {
			return authzResource{ARN: arn}
		}
		return authzResource{ARN: arn, ReadErr: err}
	}
	res := eksAuthzStored(state, key, arn)
	res.ARN = arn
	return res
}
