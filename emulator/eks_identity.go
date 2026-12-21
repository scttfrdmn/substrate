package emulator

import (
	"context"
	"strings"
)

// EKS OIDC identity provider configs: AssociateIdentityProviderConfig,
// DescribeIdentityProviderConfig, DisassociateIdentityProviderConfig and
// ListIdentityProviderConfigs.
//
// A config is recorded intent: nothing validates tokens against the issuer. Associating and
// disassociating are cluster updates, of types AssociateIdentityProviderConfig and
// DisassociateIdentityProviderConfig, applied when made unless the update seed in force settles them
// Failed or Cancelled. AssociateIdentityProviderConfig draws the update's ID and then the UUID the
// config's ARN ends in from the request's [IDMint]; DisassociateIdentityProviderConfig draws the
// update's ID.

// eksIDPConfigType is the one identity provider config type EKS publishes.
const eksIDPConfigType = "oidc"

// eksIDPConfigNotFound is the refusal for a config that does not exist. EKS publishes no wording for
// it; the message is substrate's own.
func eksIDPConfigNotFound(cluster, name string) *AWSError {
	return eksResourceNotFound("Identity provider config "+name+" does not exist in cluster "+cluster+".", &eksMembers{Cluster: cluster})
}

// eksIDPConfigRef is IdentityProviderConfig, the {type, name} pair naming a config.
type eksIDPConfigRef struct {
	Type string `json:"type"`
	Name string `json:"name"`
}

// check refuses a reference with no name or a type other than oidc. The messages are substrate's
// own.
func (r *eksIDPConfigRef) check(m *eksMembers) error {
	if r.Name == "" {
		return eksInvalidParameter("identityProviderConfig.name is required.", m)
	}
	if r.Type != eksIDPConfigType {
		return eksInvalidParameter("identityProviderConfig.type must be oidc.", m)
	}
	return nil
}

// eksIDPConfigParam renders the IdentityProviderConfig update param: the config's {type, name} as
// a JSON list.
func eksIDPConfigParam(name string) []EKSUpdateParam {
	return []EKSUpdateParam{{Type: "IdentityProviderConfig", Value: eksJSONParam([]eksIDPConfigRef{{Type: eksIDPConfigType, Name: name}})}}
}

// associateIdentityProviderConfig handles AssociateIdentityProviderConfig
// (POST /clusters/{name}/identity-provider-configs/associate). identityProviderConfigName, issuerUrl
// and clientId are required, and issuerUrl must be an https URL: the page says "The URL must begin
// with https://". The user guide allows one OIDC identity provider per cluster
// (authenticate-oidc-identity-provider.html: "You can associate one OIDC identity provider to your
// cluster"), so a second is ResourceInUseException. Every message is substrate's own. The response
// carries the update and the config's tags.
func (p *EKSPlugin) associateIdentityProviderConfig(reqCtx *RequestContext, req *AWSRequest, pp eksPathParams) (*AWSResponse, error) {
	var in struct {
		OIDC *struct {
			Name           string            `json:"identityProviderConfigName"`
			IssuerURL      string            `json:"issuerUrl"`
			ClientID       string            `json:"clientId"`
			UsernameClaim  string            `json:"usernameClaim"`
			UsernamePrefix string            `json:"usernamePrefix"`
			GroupsClaim    string            `json:"groupsClaim"`
			GroupsPrefix   string            `json:"groupsPrefix"`
			RequiredClaims map[string]string `json:"requiredClaims"`
		} `json:"oidc"`
		Tags               map[string]string `json:"tags"`
		ClientRequestToken string            `json:"clientRequestToken"`
	}
	if err := eksDecodeBody(req, &in); err != nil {
		return nil, err
	}
	m := &eksMembers{Cluster: pp.Cluster}
	switch {
	case in.OIDC == nil:
		return nil, eksInvalidParameter("oidc is required.", m)
	case in.OIDC.Name == "" || in.OIDC.ClientID == "":
		return nil, eksInvalidParameter("oidc requires identityProviderConfigName, issuerUrl and clientId.", m)
	case !strings.HasPrefix(in.OIDC.IssuerURL, "https://"):
		return nil, eksInvalidParameter("issuerUrl must begin with https://.", m)
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	c, err := p.requireActiveCluster(reqCtx, pp.Cluster)
	if err != nil {
		return nil, err
	}
	ctx := context.Background()
	configs, err := eksListRecords[EKSIdentityProviderConfig](ctx, p.state, eksChildPrefix(eksIDPConfigPrefix, eksScope(reqCtx), c.Name))
	if err != nil {
		return nil, err
	}
	if len(configs) > 0 {
		return nil, eksResourceInUse("Cluster "+c.Name+" already has identity provider config "+configs[0].Name+"; a cluster takes one OIDC identity provider.", m)
	}
	u, apply, err := p.recordUpdate(reqCtx, eksUpdateTarget{Cluster: c.Name}, "AssociateIdentityProviderConfig", eksIDPConfigParam(in.OIDC.Name))
	if err != nil {
		return nil, err
	}
	uuid := eksUUIDResourceID(reqCtx.IDs)
	if apply {
		o := in.OIDC
		if err := eksPutRecord(ctx, p.state, eksChildKey(eksIDPConfigPrefix, eksScope(reqCtx), c.Name, o.Name), EKSIdentityProviderConfig{
			Name:           o.Name,
			ARN:            "arn:aws:eks:" + reqCtx.Region + ":" + reqCtx.AccountID + ":identityproviderconfig/" + c.Name + "/oidc/" + o.Name + "/" + uuid,
			ClusterName:    c.Name,
			IssuerURL:      o.IssuerURL,
			ClientID:       o.ClientID,
			UsernameClaim:  o.UsernameClaim,
			UsernamePrefix: o.UsernamePrefix,
			GroupsClaim:    o.GroupsClaim,
			GroupsPrefix:   o.GroupsPrefix,
			RequiredClaims: o.RequiredClaims,
			Status:         "ACTIVE",
			Tags:           in.Tags,
			AccountID:      reqCtx.AccountID,
			Region:         reqCtx.Region,
		}); err != nil {
			return nil, err
		}
	}
	return p.updateResponse(u, map[string]any{"tags": eksCopyTags(in.Tags)})
}

// loadIDPConfig loads the config a {type, name} reference names.
func (p *EKSPlugin) loadIDPConfig(reqCtx *RequestContext, cluster string, ref *eksIDPConfigRef) (*EKSIdentityProviderConfig, error) {
	if err := ref.check(&eksMembers{Cluster: cluster}); err != nil {
		return nil, err
	}
	var cfg EKSIdentityProviderConfig
	found, err := eksGetRecord(context.Background(), p.state, eksChildKey(eksIDPConfigPrefix, eksScope(reqCtx), cluster, ref.Name), &cfg)
	if err != nil {
		return nil, err
	}
	if !found {
		return nil, eksIDPConfigNotFound(cluster, ref.Name)
	}
	return &cfg, nil
}

// describeIdentityProviderConfig handles DescribeIdentityProviderConfig
// (POST /clusters/{name}/identity-provider-configs/describe).
func (p *EKSPlugin) describeIdentityProviderConfig(reqCtx *RequestContext, req *AWSRequest, pp eksPathParams) (*AWSResponse, error) {
	var in struct {
		IdentityProviderConfig eksIDPConfigRef `json:"identityProviderConfig"`
	}
	if err := eksDecodeBody(req, &in); err != nil {
		return nil, err
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if _, err := p.loadCluster(reqCtx, pp.Cluster); err != nil {
		return nil, err
	}
	cfg, err := p.loadIDPConfig(reqCtx, pp.Cluster, &in.IdentityProviderConfig)
	if err != nil {
		return nil, err
	}
	return eksJSONResponse(map[string]any{"identityProviderConfig": map[string]any{"oidc": eksOIDCConfigWire(cfg)}})
}

// disassociateIdentityProviderConfig handles DisassociateIdentityProviderConfig
// (POST /clusters/{name}/identity-provider-configs/disassociate), a DisassociateIdentityProviderConfig
// update that removes the config when applied.
func (p *EKSPlugin) disassociateIdentityProviderConfig(reqCtx *RequestContext, req *AWSRequest, pp eksPathParams) (*AWSResponse, error) {
	var in struct {
		IdentityProviderConfig eksIDPConfigRef `json:"identityProviderConfig"`
		ClientRequestToken     string          `json:"clientRequestToken"`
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
	cfg, err := p.loadIDPConfig(reqCtx, c.Name, &in.IdentityProviderConfig)
	if err != nil {
		return nil, err
	}
	u, apply, err := p.recordUpdate(reqCtx, eksUpdateTarget{Cluster: c.Name}, "DisassociateIdentityProviderConfig", eksIDPConfigParam(cfg.Name))
	if err != nil {
		return nil, err
	}
	if apply {
		if err := p.removeChild(eksIDPConfigPrefix, reqCtx, c.Name, cfg.Name); err != nil {
			return nil, err
		}
	}
	return p.updateResponse(u, nil)
}

// listIdentityProviderConfigs handles ListIdentityProviderConfigs
// (GET /clusters/{name}/identity-provider-configs): the cluster's configs as {type, name} pairs,
// sorted by name.
func (p *EKSPlugin) listIdentityProviderConfigs(reqCtx *RequestContext, req *AWSRequest, pp eksPathParams) (*AWSResponse, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if _, err := p.loadCluster(reqCtx, pp.Cluster); err != nil {
		return nil, err
	}
	configs, err := eksListRecords[EKSIdentityProviderConfig](context.Background(), p.state, eksChildPrefix(eksIDPConfigPrefix, eksScope(reqCtx), pp.Cluster))
	if err != nil {
		return nil, err
	}
	refs := make([]eksIDPConfigRef, len(configs))
	for i, cfg := range configs {
		refs[i] = eksIDPConfigRef{Type: eksIDPConfigType, Name: cfg.Name}
	}
	items, next, err := eksPage(req, "ListIdentityProviderConfigs", nil, refs, func(r eksIDPConfigRef) string { return r.Name })
	if err != nil {
		return nil, err
	}
	return eksPageResponse("identityProviderConfigs", items, next)
}
