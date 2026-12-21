package emulator_test

import (
	"encoding/json"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/scttfrdmn/substrate/emulator"
)

// eksBookkeepingMembers are the members EKS's records persist for substrate's own use and no EKS
// response shape publishes.
var eksBookkeepingMembers = []string{"accountId", "region"}

// eksRecordOnlyMembers are record members that are not wire members under the same name: a record's
// transition, the raw echo store, and fields the projections rename or nest.
var eksRecordOnlyMembers = []string{
	"accountId", "region", "transition", "echoed", "enabledLogTypes", "vpcConfig", "oidcIssuer",
	"autoScalingGroupName", "policies",
}

// eksWalk calls visit for every member of every object in a decoded JSON value.
func eksWalk(v any, visit func(key string, value any)) {
	switch x := v.(type) {
	case map[string]any:
		for k, child := range x {
			visit(k, child)
			eksWalk(child, visit)
		}
	case []any:
		for _, child := range x {
			eksWalk(child, visit)
		}
	}
}

// TestEKSWire_ResponsesCarryNoBookkeepingMember is the raw-bytes assertion
// scripts/wire-bookkeeping-projected.txt cites for EKS's seven records (#756, #1716).
//
// Each record declares AccountID and Region under wire-visible json tags, and all but
// EKSIdentityProviderConfig a CreatedAt, so the records are read back from state first: an absence
// below is not vacuous. No record reaches a body: every response is rendered through the wire
// structs in eks_wire.go, which copy published members and render createdAt as epoch seconds rather
// than the record's RFC 3339 time. Every routed operation that answers a resource is driven.
func TestEKSWire_ResponsesCarryNoBookkeepingMember(t *testing.T) {
	t.Parallel()
	e := newEKSEnv(t)
	var bodies []struct {
		op  string
		raw []byte
	}
	record := func(op, method, path string, body any) map[string]any {
		t.Helper()
		status, out, raw := e.call(method, path, body)
		require.Less(t, status, 300, "%s: %s", op, raw)
		bodies = append(bodies, struct {
			op  string
			raw []byte
		}{op, raw})
		return out
	}

	record("CreateCluster", "POST", "/clusters", e.clusterBody("wire", map[string]any{
		"accessConfig": map[string]any{"authenticationMode": "API"}, "tags": map[string]string{"a": "b"},
	}))
	record("DescribeCluster", "GET", "/clusters/wire", nil)
	record("ListClusters", "GET", "/clusters", nil)
	record("CreateNodegroup", "POST", "/clusters/wire/node-groups", e.nodegroupBody("ng", nil))
	record("DescribeNodegroup", "GET", "/clusters/wire/node-groups/ng", nil)
	ngUpdate := record("UpdateNodegroupConfig", "POST", "/clusters/wire/node-groups/ng/update-config",
		map[string]any{"scalingConfig": map[string]any{"desiredSize": 1}})["update"].(map[string]any)["id"].(string)
	record("DescribeUpdate", "GET", "/clusters/wire/updates/"+ngUpdate+"?nodegroupName=ng", nil)
	record("ListUpdates", "GET", "/clusters/wire/updates?nodegroupName=ng", nil)
	record("UpdateNodegroupVersion", "POST", "/clusters/wire/node-groups/ng/update-version", map[string]any{})
	record("CreateFargateProfile", "POST", "/clusters/wire/fargate-profiles", map[string]any{
		"fargateProfileName": "fp", "podExecutionRoleArn": eksTestNodeRole, "selectors": []any{map[string]any{"namespace": "default"}},
	})
	record("DescribeFargateProfile", "GET", "/clusters/wire/fargate-profiles/fp", nil)
	record("CreateAddon", "POST", "/clusters/wire/addons", map[string]any{"addonName": "vpc-cni"})
	record("DescribeAddon", "GET", "/clusters/wire/addons/vpc-cni", nil)
	record("UpdateAddon", "POST", "/clusters/wire/addons/vpc-cni/update", map[string]any{"resolveConflicts": "OVERWRITE"})
	record("DescribeAddonVersions", "GET", "/addons/supported-versions", nil)
	role := "arn:aws:iam::123456789012:role/wire"
	record("CreateAccessEntry", "POST", "/clusters/wire/access-entries", map[string]any{"principalArn": role})
	record("DescribeAccessEntry", "GET", eksEntryPath("wire", role), nil)
	record("UpdateAccessEntry", "POST", eksEntryPath("wire", role), map[string]any{"username": "w"})
	record("AssociateAccessPolicy", "POST", eksEntryPath("wire", role)+"/access-policies", map[string]any{
		"policyArn": "arn:aws:eks::aws:cluster-access-policy/AmazonEKSViewPolicy", "accessScope": map[string]any{"type": "cluster"},
	})
	record("ListAssociatedAccessPolicies", "GET", eksEntryPath("wire", role)+"/access-policies", nil)
	record("ListAccessEntries", "GET", "/clusters/wire/access-entries", nil)
	record("AssociateIdentityProviderConfig", "POST", "/clusters/wire/identity-provider-configs/associate", map[string]any{
		"oidc": map[string]any{"identityProviderConfigName": "corp", "issuerUrl": "https://issuer.example.com", "clientId": "k"},
	})
	ref := map[string]any{"identityProviderConfig": map[string]any{"type": "oidc", "name": "corp"}}
	record("DescribeIdentityProviderConfig", "POST", "/clusters/wire/identity-provider-configs/describe", ref)
	record("ListIdentityProviderConfigs", "GET", "/clusters/wire/identity-provider-configs", nil)
	clusterUpdate := record("UpdateClusterConfig", "POST", "/clusters/wire/update-config",
		map[string]any{"resourcesVpcConfig": map[string]any{"endpointPrivateAccess": true}})["update"].(map[string]any)["id"].(string)
	record("DescribeUpdate", "GET", "/clusters/wire/updates/"+clusterUpdate, nil)
	record("ListTagsForResource", "GET", "/tags/"+url.PathEscape("arn:aws:eks:us-east-1:123456789012:cluster/wire"), nil)

	state := e.ts.StateManager()
	for _, key := range []string{
		"cluster:123456789012/us-east-1/wire",
		"nodegroup:123456789012/us-east-1/wire/ng",
		"fargateprofile:123456789012/us-east-1/wire/fp",
		"addon:123456789012/us-east-1/wire/vpc-cni",
		"accessentry:123456789012/us-east-1/wire/" + role,
		"idpconfig:123456789012/us-east-1/wire/corp",
		"update:123456789012/us-east-1/wire/" + clusterUpdate,
	} {
		data, err := state.Get(t.Context(), "eks", key)
		require.NoError(t, err, key)
		require.NotNil(t, data, "no record at %s", key)
		var rec map[string]json.RawMessage
		require.NoError(t, json.Unmarshal(data, &rec), key)
		for _, member := range eksBookkeepingMembers {
			require.NotEmptyf(t, rec[member], "%s must persist %s before an absence assertion on it means anything", key, member)
			require.NotEqualf(t, `""`, string(rec[member]), "%s persists an empty %s", key, member)
		}
		if !strings.HasPrefix(key, "idpconfig:") {
			require.Truef(t, strings.HasPrefix(string(rec["createdAt"]), `"`), "%s persists createdAt as a time, so a leak would show as a string", key)
		}
	}

	record("DisassociateAccessPolicy", "DELETE", eksEntryPath("wire", role)+"/access-policies/"+
		url.PathEscape("arn:aws:eks::aws:cluster-access-policy/AmazonEKSViewPolicy"), nil)
	record("DeleteAccessEntry", "DELETE", eksEntryPath("wire", role), nil)
	record("DisassociateIdentityProviderConfig", "POST", "/clusters/wire/identity-provider-configs/disassociate", ref)
	record("DeleteAddon", "DELETE", "/clusters/wire/addons/vpc-cni", nil)
	record("DeleteFargateProfile", "DELETE", "/clusters/wire/fargate-profiles/fp", nil)
	record("DeleteNodegroup", "DELETE", "/clusters/wire/node-groups/ng", nil)
	record("DeleteCluster", "DELETE", "/clusters/wire", nil)

	for _, b := range bodies {
		var decoded any
		require.NoError(t, json.Unmarshal(b.raw, &decoded), "%s: %s", b.op, b.raw)
		eksWalk(decoded, func(key string, value any) {
			assert.NotContainsf(t, eksRecordOnlyMembers, key, "%s answers record member %q: %s", b.op, key, b.raw)
			if key == "createdAt" || key == "modifiedAt" || key == "associatedAt" {
				_, isNumber := value.(float64)
				assert.Truef(t, isNumber, "%s renders %s as %v, not epoch seconds", b.op, key, value)
			}
		})
	}
}

// TestEKSWire_SameCallsMintTheSameIdentifiers pins EKS's draw order: two servers given the same
// calls answer byte-identical bodies, endpoint, certificate data, security group, ARNs and update
// IDs included.
func TestEKSWire_SameCallsMintTheSameIdentifiers(t *testing.T) {
	t.Parallel()
	run := func() []string {
		e := newEKSEnv(t, emulator.WithDeterministicRun(time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)))
		var out []string
		for _, call := range []struct {
			method, path string
			body         any
		}{
			{"POST", "/clusters", e.clusterBody("same", map[string]any{
				"accessConfig":            map[string]any{"authenticationMode": "API"},
				"kubernetesNetworkConfig": map[string]any{"ipFamily": "ipv6"},
			})},
			{"POST", "/clusters/same/node-groups", e.nodegroupBody("ng", nil)},
			{"POST", "/clusters/same/fargate-profiles", map[string]any{
				"fargateProfileName": "fp", "podExecutionRoleArn": "arn:aws:iam::123456789012:role/pods",
				"selectors": []any{map[string]any{"namespace": "default"}},
			}},
			{"POST", "/clusters/same/addons", map[string]any{"addonName": "coredns"}},
			{"POST", "/clusters/same/update-config", map[string]any{"upgradePolicy": map[string]any{"supportType": "STANDARD"}}},
			{"GET", "/clusters/same/access-entries", nil},
			{"GET", eksEntryPath("same", "arn:aws:iam::123456789012:root"), nil},
			{"GET", eksEntryPath("same", eksTestNodeRole), nil},
			{"GET", eksEntryPath("same", "arn:aws:iam::123456789012:role/pods"), nil},
		} {
			status, _, raw := e.call(call.method, call.path, call.body)
			require.Less(t, status, 300, "%s %s: %s", call.method, call.path, raw)
			out = append(out, string(raw))
		}
		return out
	}
	first, second := run(), run()
	assert.Equal(t, first, second)
	assert.Contains(t, first[0], `"serviceIpv6Cidr":"fd`, "an ipv6 cluster draws its service CIDR from a side stream")
}
