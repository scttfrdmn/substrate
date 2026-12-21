package emulator_test

import (
	"encoding/json"
	"encoding/xml"
	"io"
	"net/http"
	"net/url"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// eksEntryPath is an access entry's path, the principal ARN carried as a path parameter.
func eksEntryPath(cluster, principal string) string {
	return "/clusters/" + cluster + "/access-entries/" + url.PathEscape(principal)
}

func TestEKS_AccessEntriesNeedAnAPIAuthenticationMode(t *testing.T) {
	t.Parallel()
	e := newEKSEnv(t)
	e.cluster("cm", nil)
	want := "The cluster's authentication mode must be set to one of [API, API_AND_CONFIG_MAP] to perform this operation."
	assert.Equal(t, want, e.refused(400, "InvalidRequestException", "GET", "/clusters/cm/access-entries", nil))
	assert.Equal(t, want, e.refused(400, "InvalidRequestException", "POST", "/clusters/cm/access-entries",
		map[string]any{"principalArn": eksTestNodeRole}))

	update := e.ok("POST", "/clusters/cm/update-config", map[string]any{"accessConfig": map[string]any{"authenticationMode": "API_AND_CONFIG_MAP"}})
	assert.Equal(t, "AccessConfigUpdate", update["update"].(map[string]any)["type"])
	assert.Equal(t, []any{}, e.ok("GET", "/clusters/cm/access-entries", nil)["accessEntries"],
		"a mode change to an API mode makes no creator entry")
	e.refused(400, "InvalidParameterException", "POST", "/clusters/cm/update-config",
		map[string]any{"accessConfig": map[string]any{"authenticationMode": "CONFIG_MAP"}})
}

func TestEKS_TheCreatorGetsClusterAdmin(t *testing.T) {
	t.Parallel()
	e := newEKSEnv(t)
	e.apiCluster("boot")
	root := "arn:aws:iam::123456789012:root"
	assert.Equal(t, []any{root}, e.ok("GET", "/clusters/boot/access-entries", nil)["accessEntries"])
	entry := e.ok("GET", eksEntryPath("boot", root), nil)["accessEntry"].(map[string]any)
	assert.Equal(t, "STANDARD", entry["type"])
	assert.Regexp(t, `^arn:aws:eks:us-east-1:123456789012:access-entry/boot/user/123456789012/root/[0-9a-f-]{36}$`, entry["accessEntryArn"])
	policies := e.ok("GET", eksEntryPath("boot", root)+"/access-policies", nil)
	require.Len(t, policies["associatedAccessPolicies"], 1)
	ap := policies["associatedAccessPolicies"].([]any)[0].(map[string]any)
	assert.Equal(t, "arn:aws:eks::aws:cluster-access-policy/AmazonEKSClusterAdminPolicy", ap["policyArn"])
	assert.Equal(t, map[string]any{"type": "cluster", "namespaces": []any{}}, ap["accessScope"])
	assert.Equal(t, []any{root}, e.ok("GET", "/clusters/boot/access-entries?associatedPolicyArn="+
		url.QueryEscape("arn:aws:eks::aws:cluster-access-policy/AmazonEKSClusterAdminPolicy"), nil)["accessEntries"])

	e.cluster("noboot", map[string]any{"accessConfig": map[string]any{"authenticationMode": "API", "bootstrapClusterCreatorAdminPermissions": false}})
	assert.Equal(t, []any{}, e.ok("GET", "/clusters/noboot/access-entries", nil)["accessEntries"])
}

func TestEKS_AccessEntryLifecycle(t *testing.T) {
	t.Parallel()
	e := newEKSEnv(t)
	e.cluster("ae", map[string]any{"accessConfig": map[string]any{"authenticationMode": "API", "bootstrapClusterCreatorAdminPermissions": false}})
	role := "arn:aws:iam::123456789012:role/teams/dev"
	entry := e.ok("POST", "/clusters/ae/access-entries", map[string]any{
		"principalArn": role, "kubernetesGroups": []string{"devs"}, "tags": map[string]string{"t": "1"},
	})["accessEntry"].(map[string]any)
	assert.Equal(t, "STANDARD", entry["type"])
	assert.Equal(t, "arn:aws:sts::123456789012:assumed-role/dev/{{SessionName}}", entry["username"])
	assert.Equal(t, []any{"devs"}, entry["kubernetesGroups"])
	assert.Regexp(t, `^arn:aws:eks:us-east-1:123456789012:access-entry/ae/role/123456789012/dev/[0-9a-f-]{36}$`, entry["accessEntryArn"])

	user := e.ok("POST", "/clusters/ae/access-entries", map[string]any{"principalArn": "arn:aws:iam::123456789012:user/alice"})["accessEntry"].(map[string]any)
	assert.Equal(t, "arn:aws:iam::123456789012:user/alice", user["username"])
	node := e.ok("POST", "/clusters/ae/access-entries", map[string]any{"principalArn": eksTestNodeRole, "type": "EC2_LINUX"})["accessEntry"].(map[string]any)
	assert.Equal(t, "system:node:{{EC2PrivateDNSName}}", node["username"])

	for _, tc := range []struct {
		name   string
		body   map[string]any
		status int
		code   string
		msg    string
	}{
		{"duplicate", map[string]any{"principalArn": role}, 409, "ResourceInUseException", "The specified access entry resource is already in use on this cluster."},
		{"bad type", map[string]any{"principalArn": "arn:aws:iam::123456789012:role/x", "type": "LINUX"}, 400, "InvalidParameterException",
			"AccessEntry type must be one of [EC2_LINUX, EC2_WINDOWS, FARGATE_LINUX, HYBRID_LINUX, EC2, STANDARD, HYPERPOD_LINUX]"},
		{"groups on node type", map[string]any{"principalArn": "arn:aws:iam::123456789012:role/y", "type": "EC2_LINUX", "kubernetesGroups": []string{"g"}},
			400, "InvalidParameterException", `The specified kubernetesGroups is invalid: setting kubernetesGroups is not allowed when the type is "EC2_LINUX"`},
		{"service-linked role", map[string]any{"principalArn": "arn:aws:iam::123456789012:role/aws-service-role/eks.amazonaws.com/AWSServiceRoleForAmazonEKS"},
			400, "InvalidParameterException", "The caller is not allowed to modify access entries with a principalArn value of a Service Linked Role"},
		{"not a principal", map[string]any{"principalArn": "arn:aws:s3:::bucket"}, 400, "InvalidParameterException", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			msg := e.refused(tc.status, tc.code, "POST", "/clusters/ae/access-entries", tc.body)
			if tc.msg != "" {
				assert.Equal(t, tc.msg, msg)
			}
		})
	}

	updated := e.ok("POST", eksEntryPath("ae", role), map[string]any{"kubernetesGroups": []string{"admins"}, "username": "dev"})["accessEntry"].(map[string]any)
	assert.Equal(t, []any{"admins"}, updated["kubernetesGroups"])
	assert.Equal(t, "dev", updated["username"])
	e.refused(400, "InvalidParameterException", "POST", eksEntryPath("ae", eksTestNodeRole), map[string]any{"kubernetesGroups": []string{"g"}})

	policy := "arn:aws:eks::aws:cluster-access-policy/AmazonEKSViewPolicy"
	assoc := e.ok("POST", eksEntryPath("ae", role)+"/access-policies", map[string]any{
		"policyArn": policy, "accessScope": map[string]any{"type": "namespace", "namespaces": []string{"dev"}},
	})
	assert.Equal(t, role, assoc["principalArn"])
	assert.Equal(t, "ae", assoc["clusterName"])
	assert.Equal(t, map[string]any{"type": "namespace", "namespaces": []any{"dev"}}, assoc["associatedAccessPolicy"].(map[string]any)["accessScope"])
	e.ok("POST", eksEntryPath("ae", role)+"/access-policies", map[string]any{"policyArn": policy, "accessScope": map[string]any{"type": "cluster"}})
	listed := e.ok("GET", eksEntryPath("ae", role)+"/access-policies", nil)["associatedAccessPolicies"].([]any)
	require.Len(t, listed, 1, "re-associating a policy replaces its scope")
	assert.Equal(t, map[string]any{"type": "cluster", "namespaces": []any{}}, listed[0].(map[string]any)["accessScope"])

	assert.Equal(t, "The specified policyArn could not be found. You can view your available access policies with 'list-access-policies'.",
		e.refused(404, "ResourceNotFoundException", "POST", eksEntryPath("ae", role)+"/access-policies",
			map[string]any{"policyArn": "arn:aws:eks::aws:cluster-access-policy/Nope", "accessScope": map[string]any{"type": "cluster"}}))
	e.refused(400, "InvalidParameterException", "POST", eksEntryPath("ae", role)+"/access-policies",
		map[string]any{"policyArn": policy, "accessScope": map[string]any{"type": "namespace"}})
	e.refused(400, "InvalidRequestException", "POST", eksEntryPath("ae", eksTestNodeRole)+"/access-policies",
		map[string]any{"policyArn": policy, "accessScope": map[string]any{"type": "cluster"}})

	e.ok("DELETE", eksEntryPath("ae", role)+"/access-policies/"+url.PathEscape(policy), nil)
	assert.Equal(t, []any{}, e.ok("GET", eksEntryPath("ae", role)+"/access-policies", nil)["associatedAccessPolicies"])
	e.refused(404, "ResourceNotFoundException", "DELETE", eksEntryPath("ae", role)+"/access-policies/"+url.PathEscape(policy), nil)

	e.ok("DELETE", eksEntryPath("ae", role), nil)
	assert.Equal(t, "The specified principalArn could not be found. You can view your available access entries with 'list-access-entries'.",
		e.refused(404, "ResourceNotFoundException", "GET", eksEntryPath("ae", role), nil))
	assert.Equal(t, []any{eksTestNodeRole, "arn:aws:iam::123456789012:user/alice"}, e.ok("GET", "/clusters/ae/access-entries", nil)["accessEntries"])
}

func TestEKS_NodeGroupsAndFargateProfilesCreateTheirRolesEntries(t *testing.T) {
	t.Parallel()
	e := newEKSEnv(t)
	e.cluster("auto", map[string]any{"accessConfig": map[string]any{"authenticationMode": "API", "bootstrapClusterCreatorAdminPermissions": false}})
	e.ok("POST", "/clusters/auto/node-groups", e.nodegroupBody("ng", nil))
	podRole := "arn:aws:iam::123456789012:role/pods"
	e.ok("POST", "/clusters/auto/fargate-profiles", map[string]any{
		"fargateProfileName": "fp", "podExecutionRoleArn": podRole, "selectors": []any{map[string]any{"namespace": "default"}},
	})

	node := e.ok("GET", eksEntryPath("auto", eksTestNodeRole), nil)["accessEntry"].(map[string]any)
	assert.Equal(t, "EC2_LINUX", node["type"])
	pods := e.ok("GET", eksEntryPath("auto", podRole), nil)["accessEntry"].(map[string]any)
	assert.Equal(t, "FARGATE_LINUX", pods["type"])
	assert.Equal(t, "system:node:{{SessionName}}", pods["username"])
	assert.Equal(t, "The specified access entry resource is already in use on this cluster.",
		e.refused(409, "ResourceInUseException", "POST", "/clusters/auto/access-entries", map[string]any{"principalArn": eksTestNodeRole, "type": "EC2_LINUX"}))
}

func TestEKS_ListAccessPolicies(t *testing.T) {
	t.Parallel()
	e := newEKSEnv(t)
	all := e.ok("GET", "/access-policies", nil)["accessPolicies"].([]any)
	assert.Len(t, all, 25)
	assert.Contains(t, all, map[string]any{"name": "AmazonEKSClusterAdminPolicy", "arn": "arn:aws:eks::aws:cluster-access-policy/AmazonEKSClusterAdminPolicy"})
	page := e.ok("GET", "/access-policies?maxResults=10", nil)
	assert.Len(t, page["accessPolicies"], 10)
	assert.NotEmpty(t, page["nextToken"])
}

func TestEKS_IdentityProviderConfigs(t *testing.T) {
	t.Parallel()
	e := newEKSEnv(t)
	e.cluster("idp", nil)
	oidc := map[string]any{"identityProviderConfigName": "corp", "issuerUrl": "https://issuer.example.com", "clientId": "kubernetes",
		"usernameClaim": "email", "requiredClaims": map[string]string{"aud": "k8s"}}
	associated := e.ok("POST", "/clusters/idp/identity-provider-configs/associate", map[string]any{"oidc": oidc, "tags": map[string]string{"k": "v"}})
	update := associated["update"].(map[string]any)
	assert.Equal(t, "AssociateIdentityProviderConfig", update["type"])
	assert.Equal(t, []any{map[string]any{"type": "IdentityProviderConfig", "value": `[{"type":"oidc","name":"corp"}]`}}, update["params"])
	assert.Equal(t, map[string]any{"k": "v"}, associated["tags"])

	ref := map[string]any{"identityProviderConfig": map[string]any{"type": "oidc", "name": "corp"}}
	described := e.ok("POST", "/clusters/idp/identity-provider-configs/describe", ref)["identityProviderConfig"].(map[string]any)["oidc"].(map[string]any)
	assert.Equal(t, "corp", described["identityProviderConfigName"])
	assert.Regexp(t, `^arn:aws:eks:us-east-1:123456789012:identityproviderconfig/idp/oidc/corp/[0-9a-f-]{36}$`, described["identityProviderConfigArn"])
	assert.Equal(t, "https://issuer.example.com", described["issuerUrl"])
	assert.Equal(t, map[string]any{"aud": "k8s"}, described["requiredClaims"])
	assert.Equal(t, "ACTIVE", described["status"])
	assert.Equal(t, []any{map[string]any{"type": "oidc", "name": "corp"}}, e.ok("GET", "/clusters/idp/identity-provider-configs", nil)["identityProviderConfigs"])

	e.refused(409, "ResourceInUseException", "POST", "/clusters/idp/identity-provider-configs/associate",
		map[string]any{"oidc": map[string]any{"identityProviderConfigName": "second", "issuerUrl": "https://b.example.com", "clientId": "c"}})
	e.refused(400, "InvalidParameterException", "POST", "/clusters/idp/identity-provider-configs/associate",
		map[string]any{"oidc": map[string]any{"identityProviderConfigName": "plain", "issuerUrl": "http://b.example.com", "clientId": "c"}})
	e.refused(400, "InvalidParameterException", "POST", "/clusters/idp/identity-provider-configs/describe",
		map[string]any{"identityProviderConfig": map[string]any{"type": "saml", "name": "corp"}})

	dis := e.ok("POST", "/clusters/idp/identity-provider-configs/disassociate", ref)["update"].(map[string]any)
	assert.Equal(t, "DisassociateIdentityProviderConfig", dis["type"])
	e.refused(404, "ResourceNotFoundException", "POST", "/clusters/idp/identity-provider-configs/describe", ref)
	assert.Equal(t, []any{}, e.ok("GET", "/clusters/idp/identity-provider-configs", nil)["identityProviderConfigs"])
}

func TestEKS_TagsOnEveryResourceKind(t *testing.T) {
	t.Parallel()
	e := newEKSEnv(t)
	c := e.apiCluster("tagged")
	ng := e.ok("POST", "/clusters/tagged/node-groups", e.nodegroupBody("ng", nil))["nodegroup"].(map[string]any)
	fp := e.ok("POST", "/clusters/tagged/fargate-profiles", map[string]any{
		"fargateProfileName": "fp", "podExecutionRoleArn": eksTestNodeRole, "selectors": []any{map[string]any{"namespace": "default"}},
	})["fargateProfile"].(map[string]any)
	addon := e.ok("POST", "/clusters/tagged/addons", map[string]any{"addonName": "kube-proxy"})["addon"].(map[string]any)
	entry := e.ok("GET", eksEntryPath("tagged", "arn:aws:iam::123456789012:root"), nil)["accessEntry"].(map[string]any)
	e.ok("POST", "/clusters/tagged/identity-provider-configs/associate", map[string]any{
		"oidc": map[string]any{"identityProviderConfigName": "corp", "issuerUrl": "https://issuer.example.com", "clientId": "k"},
	})
	idp := e.ok("POST", "/clusters/tagged/identity-provider-configs/describe",
		map[string]any{"identityProviderConfig": map[string]any{"type": "oidc", "name": "corp"}})["identityProviderConfig"].(map[string]any)["oidc"].(map[string]any)

	for _, arn := range []string{
		c["arn"].(string), ng["nodegroupArn"].(string), fp["fargateProfileArn"].(string), addon["addonArn"].(string),
		entry["accessEntryArn"].(string), idp["identityProviderConfigArn"].(string),
	} {
		t.Run(arn, func(t *testing.T) {
			path := "/tags/" + url.PathEscape(arn)
			e.ok("POST", path, map[string]any{"tags": map[string]string{"env": "test", "owner": "me"}})
			assert.Equal(t, map[string]any{"env": "test", "owner": "me"}, e.ok("GET", path, nil)["tags"])
			e.ok("DELETE", path+"?tagKeys=owner", nil)
			assert.Equal(t, map[string]any{"env": "test"}, e.ok("GET", path, nil)["tags"])
		})
	}
	got := e.ok("GET", "/clusters/tagged", nil)["cluster"].(map[string]any)
	assert.Equal(t, map[string]any{"env": "test"}, got["tags"], "the cluster's describe reports the tags TagResource set")

	e.refused(404, "NotFoundException", "GET", "/tags/"+url.PathEscape("arn:aws:eks:us-east-1:123456789012:cluster/none"), nil)
	e.refused(404, "NotFoundException", "GET", "/tags/"+url.PathEscape("arn:aws:eks:us-west-2:123456789012:cluster/tagged"), nil)
	e.refused(404, "NotFoundException", "GET", "/tags/"+url.PathEscape("arn:aws:eks:us-east-1:123456789012:nodegroup/tagged/ng/00000000-0000-0000-0000-000000000000"), nil)
	e.refused(400, "BadRequestException", "GET", "/tags/"+url.PathEscape("arn:aws:s3:::bucket"), nil)
	e.refused(400, "BadRequestException", "GET", "/tags/"+url.PathEscape("arn:aws:eks:us-east-1:123456789012:widget/x"), nil)
	e.refused(400, "BadRequestException", "POST", "/tags/"+url.PathEscape(c["arn"].(string)), map[string]any{"tags": map[string]string{}})
	e.refused(400, "BadRequestException", "POST", "/tags/"+url.PathEscape(c["arn"].(string)), map[string]any{"tags": map[string]string{"aws:x": "y"}})
	e.refused(400, "BadRequestException", "DELETE", "/tags/"+url.PathEscape(c["arn"].(string)), nil)
	many := map[string]string{}
	for i := range 51 {
		many["k"+string(rune('A'+i/26))+string(rune('a'+i%26))] = "v"
	}
	e.refused(400, "BadRequestException", "POST", "/tags/"+url.PathEscape(c["arn"].(string)), map[string]any{"tags": many})
}

// TestEKS_AccessEntryPrincipalsThatLookLikeRoutes checks that a principal whose role is named
// access-policies, or whose path holds an access-policies segment followed by an ARN-like one, is
// routed as one principal when its slashes are escaped, as every SDK sends them, and that a
// principal sent with literal slashes is read whole unless a policy route's ARN shape follows it.
func TestEKS_AccessEntryPrincipalsThatLookLikeRoutes(t *testing.T) {
	t.Parallel()
	e := newEKSEnv(t)
	e.apiCluster("routes")
	policy := "arn:aws:eks::aws:cluster-access-policy/AmazonEKSViewPolicy"
	scope := map[string]any{"policyArn": policy, "accessScope": map[string]any{"type": "cluster"}}
	for _, principal := range []string{
		"arn:aws:iam::123456789012:role/access-policies",
		"arn:aws:iam::123456789012:role/access-policies/arn:aws:x/ops",
		"arn:aws:iam::123456789012:role/team/access-policies",
	} {
		t.Run(principal, func(t *testing.T) {
			e.ok("POST", "/clusters/routes/access-entries", map[string]any{"principalArn": principal})
			path := eksEntryPath("routes", principal)
			assert.Equal(t, principal, e.ok("GET", path, nil)["accessEntry"].(map[string]any)["principalArn"])
			assert.Equal(t, principal, e.ok("POST", path+"/access-policies", scope)["principalArn"])
			listed := e.ok("GET", path+"/access-policies", nil)
			assert.Equal(t, principal, listed["principalArn"])
			require.Len(t, listed["associatedAccessPolicies"], 1)
			e.ok("DELETE", path+"/access-policies/"+url.PathEscape(policy), nil)
			assert.Empty(t, e.ok("GET", path+"/access-policies", nil)["associatedAccessPolicies"])
			e.ok("DELETE", path, nil)
			e.refused(404, "ResourceNotFoundException", "GET", path, nil)
		})
	}

	literal := "arn:aws:iam::123456789012:role/access-policies"
	e.ok("POST", "/clusters/routes/access-entries", map[string]any{"principalArn": literal})
	assert.Equal(t, literal, e.ok("GET", "/clusters/routes/access-entries/"+literal, nil)["accessEntry"].(map[string]any)["principalArn"],
		"a literal role/access-policies is a principal, since arn:...:role alone names none")
	e.ok("POST", "/clusters/routes/access-entries/"+literal+"/access-policies", scope)
	assert.Len(t, e.ok("GET", "/clusters/routes/access-entries/"+literal+"/access-policies", nil)["associatedAccessPolicies"], 1)
	e.ok("DELETE", "/clusters/routes/access-entries/"+literal+"/access-policies/"+policy, nil)
	e.ok("DELETE", "/clusters/routes/access-entries/"+literal, nil)
	status, _, raw := e.call("GET", "/clusters/routes/access-entries/"+url.PathEscape(literal)+"/extra", nil)
	assert.GreaterOrEqualf(t, status, 400, "an escaped principal followed by an unrouted segment matches nothing: %s", raw)
	e.ts.AssertReplay(t)
}

// TestEKS_TheCreatorEntryKeepsTheRolesPath checks that an assumed-role creator's access entry names
// the role's own ARN, path included, as IAM records it.
func TestEKS_TheCreatorEntryKeepsTheRolesPath(t *testing.T) {
	t.Parallel()
	e := newEKSEnv(t)
	send := func(host, method, path, auth, contentType, body string) (int, []byte) {
		t.Helper()
		req, err := http.NewRequestWithContext(t.Context(), method, e.ts.URL+path, strings.NewReader(body))
		require.NoError(t, err)
		req.Host = host
		req.Header.Set("Content-Type", contentType)
		req.Header.Set("Authorization", "AWS4-HMAC-SHA256 Credential="+auth+", SignedHeaders=host, Signature=unverified")
		resp, err := http.DefaultClient.Do(req)
		require.NoError(t, err)
		raw, err := io.ReadAll(resp.Body)
		require.NoError(t, err)
		require.NoError(t, resp.Body.Close())
		return resp.StatusCode, raw
	}
	const ssoPath = "/aws-reserved/sso.amazonaws.com/"
	trust := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"arn:aws:iam::123456789012:root"},"Action":"sts:AssumeRole"}]}`
	form := url.Values{"Action": {"CreateRole"}, "Version": {"2010-05-08"}, "RoleName": {"AWSReservedSSO_Admin_0123"},
		"Path": {ssoPath}, "AssumeRolePolicyDocument": {trust}}
	status, raw := send("iam.amazonaws.com", "POST", "/", "AKIAIOSFODNN7EXAMPLE/20260101/us-east-1/iam/aws4_request",
		"application/x-www-form-urlencoded", form.Encode())
	require.Equal(t, http.StatusOK, status, "%s", raw)
	form = url.Values{"Action": {"PutRolePolicy"}, "Version": {"2010-05-08"}, "RoleName": {"AWSReservedSSO_Admin_0123"},
		"PolicyName": {"eks"}, "PolicyDocument": {`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"eks:*","Resource":"*"}]}`}}
	status, raw = send("iam.amazonaws.com", "POST", "/", "AKIAIOSFODNN7EXAMPLE/20260101/us-east-1/iam/aws4_request",
		"application/x-www-form-urlencoded", form.Encode())
	require.Equal(t, http.StatusOK, status, "%s", raw)
	roleARN := "arn:aws:iam::123456789012:role" + ssoPath + "AWSReservedSSO_Admin_0123"
	form = url.Values{"Action": {"AssumeRole"}, "Version": {"2011-06-15"}, "RoleArn": {roleARN}, "RoleSessionName": {"alice"}}
	status, raw = send("sts.amazonaws.com", "POST", "/", "AKIAIOSFODNN7EXAMPLE/20260101/us-east-1/sts/aws4_request",
		"application/x-www-form-urlencoded", form.Encode())
	require.Equal(t, http.StatusOK, status, "%s", raw)
	var assumed struct {
		AccessKeyID string `xml:"AssumeRoleResult>Credentials>AccessKeyId"`
	}
	require.NoError(t, xml.Unmarshal(raw, &assumed))
	require.NotEmpty(t, assumed.AccessKeyID)

	body, err := json.Marshal(e.clusterBody("sso", map[string]any{"accessConfig": map[string]any{"authenticationMode": "API"}}))
	require.NoError(t, err)
	status, raw = send("eks.us-east-1.amazonaws.com", "POST", "/clusters", assumed.AccessKeyID+"/20260101/us-east-1/eks/aws4_request",
		"application/json", string(body))
	require.Equal(t, http.StatusOK, status, "%s", raw)
	assert.Equal(t, []any{roleARN}, e.ok("GET", "/clusters/sso/access-entries", nil)["accessEntries"])
	entry := e.ok("GET", eksEntryPath("sso", roleARN), nil)["accessEntry"].(map[string]any)
	assert.Equal(t, "arn:aws:sts::123456789012:assumed-role/AWSReservedSSO_Admin_0123/{{SessionName}}", entry["username"],
		"the default username drops the path, as the access entries guide says")
}
