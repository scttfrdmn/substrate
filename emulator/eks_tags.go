package emulator

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
)

// EKS tagging: TagResource, UntagResource and ListTagsForResource, on any EKS resource with an ARN —
// a cluster, node group, Fargate profile, add-on, access entry or identity provider config.
//
// The three operations answer BadRequestException and NotFoundException, the only errors the model
// gives them, rather than the InvalidParameterException and ResourceNotFoundException the rest of
// EKS answers. Every message is substrate's own: EKS publishes no wording for them.

// eksTagLimit is the most tags a resource carries, TagMap's "max": 50 (botocore eks
// service-2.json).
const eksTagLimit = 50

// eksTagPrefixes maps the resource type an EKS ARN names to the state key prefix its records live
// under.
var eksTagPrefixes = map[string]string{
	"cluster":                eksClusterPrefix,
	"nodegroup":              eksNodegroupPrefix,
	"fargateprofile":         eksFargateProfilePrefix,
	"addon":                  eksAddonPrefix,
	"access-entry":           eksAccessEntryPrefix,
	"identityproviderconfig": eksIDPConfigPrefix,
}

// tagTargetKey resolves an EKS resource ARN to the state key of the record it names. An ARN that is
// not an EKS resource ARN is BadRequestException; one naming a resource that does not exist, or one
// in another account or Region, is NotFoundException.
func (p *EKSPlugin) tagTargetKey(reqCtx *RequestContext, arn string) (string, error) {
	return eksTagTargetKey(p.state, reqCtx, arn)
}

// eksTagTargetKey is [EKSPlugin.tagTargetKey] over state, which the authorization gate resolves a
// tag route's resource with too ([eksAuthzResource]).
func eksTagTargetKey(state StateManager, reqCtx *RequestContext, arn string) (string, error) {
	parts := strings.SplitN(arn, ":", 6)
	if len(parts) != 6 || parts[0] != "arn" || parts[2] != "eks" {
		return "", eksBadRequest(fmt.Sprintf("%q is not an EKS resource ARN.", arn))
	}
	kind, rest, _ := strings.Cut(parts[5], "/")
	prefix, ok := eksTagPrefixes[kind]
	segs := strings.Split(rest, "/")
	if !ok || segs[0] == "" {
		return "", eksBadRequest(fmt.Sprintf("%q is not an EKS resource ARN.", arn))
	}
	notFound := eksNotFound("No EKS resource has the ARN " + arn + ".")
	if parts[3] != reqCtx.Region || parts[4] != reqCtx.AccountID {
		return "", notFound
	}
	scope := eksScope(reqCtx)
	var key string
	switch {
	case kind == "cluster":
		key = prefix + scope + "/" + rest
	case kind == "identityproviderconfig" && len(segs) == 4:
		key = eksChildKey(prefix, scope, segs[0], segs[2])
	case kind == "access-entry":
		// An access entry is keyed by its principal's ARN, which its own ARN does not carry whole, so
		// the cluster's entries are searched for the one with this ARN.
		entries, err := eksListRecords[EKSAccessEntry](context.Background(), state, eksChildPrefix(prefix, scope, segs[0]))
		if err != nil {
			return "", err
		}
		for _, e := range entries {
			if e.ARN == arn {
				return eksAccessEntryKey(reqCtx, e.ClusterName, e.PrincipalARN), nil
			}
		}
		return "", notFound
	case len(segs) == 3:
		key = eksChildKey(prefix, scope, segs[0], segs[1])
	default:
		return "", eksBadRequest(fmt.Sprintf("%q is not an EKS resource ARN.", arn))
	}
	rec, err := eksRawRecord(state, key)
	if err != nil {
		return "", err
	}
	var recARN string
	if rec == nil || json.Unmarshal(rec["arn"], &recARN) != nil || recARN != arn {
		return "", notFound
	}
	return key, nil
}

// tagRecord loads the record at key as raw members, so the tag operations read and rewrite its tags
// without knowing its kind. It is nil when no record is there.
func (p *EKSPlugin) tagRecord(key string) (map[string]json.RawMessage, error) {
	return eksRawRecord(p.state, key)
}

// eksRawRecord loads the record at key in state as raw members, or nil when none is there.
func eksRawRecord(state StateManager, key string) (map[string]json.RawMessage, error) {
	var rec map[string]json.RawMessage
	found, err := eksGetRecord(context.Background(), state, key, &rec)
	if err != nil || !found {
		return nil, err
	}
	return rec, nil
}

// retag applies change to the tags of the record at key and stores it.
func (p *EKSPlugin) retag(key string, change func(tags map[string]string) error) error {
	rec, err := p.tagRecord(key)
	if err != nil {
		return err
	}
	tags := map[string]string{}
	if raw, ok := rec["tags"]; ok {
		if err := json.Unmarshal(raw, &tags); err != nil {
			return fmt.Errorf("eks tags of %s: %w", key, err)
		}
		if tags == nil {
			tags = map[string]string{}
		}
	}
	if err := change(tags); err != nil {
		return err
	}
	if len(tags) == 0 {
		delete(rec, "tags")
	} else {
		raw, err := json.Marshal(tags)
		if err != nil {
			return fmt.Errorf("eks marshal tags of %s: %w", key, err)
		}
		rec["tags"] = raw
	}
	return eksPutRecord(context.Background(), p.state, key, rec)
}

// eksCheckTags refuses tags outside TagKey's 1 to 128 characters or TagValue's 256, and a key in the
// aws: prefix, which AWS reserves for its own tags.
func eksCheckTags(tags map[string]string) error {
	for k, v := range tags {
		if len(k) < 1 || len(k) > 128 || len(v) > 256 {
			return eksBadRequest(fmt.Sprintf("Tag key %q or its value is outside the 1 to 128 and 0 to 256 character limits.", k))
		}
		if strings.HasPrefix(strings.ToLower(k), "aws:") {
			return eksBadRequest(fmt.Sprintf("Tag key %q uses the reserved aws: prefix.", k))
		}
	}
	return nil
}

// tagResource handles TagResource (POST /tags/{resourceArn}), merging tags into the resource's.
func (p *EKSPlugin) tagResource(reqCtx *RequestContext, req *AWSRequest, pp eksPathParams) (*AWSResponse, error) {
	var in struct {
		Tags map[string]string `json:"tags"`
	}
	if err := json.Unmarshal(req.Body, &in); err != nil && len(req.Body) > 0 {
		return nil, eksBadRequest("The request body is not valid JSON.")
	}
	if len(in.Tags) == 0 {
		return nil, eksBadRequest("tags is required and takes 1 to 50 tags.")
	}
	if err := eksCheckTags(in.Tags); err != nil {
		return nil, err
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	key, err := p.tagTargetKey(reqCtx, pp.ResourceARN)
	if err != nil {
		return nil, err
	}
	if err := p.retag(key, func(tags map[string]string) error {
		for k, v := range in.Tags {
			tags[k] = v
		}
		if len(tags) > eksTagLimit {
			return eksBadRequest(fmt.Sprintf("A resource takes at most %d tags.", eksTagLimit))
		}
		return nil
	}); err != nil {
		return nil, err
	}
	return eksJSONResponse(map[string]any{})
}

// untagResource handles UntagResource (DELETE /tags/{resourceArn}?tagKeys=…), removing each key the
// repeated tagKeys query parameter names.
func (p *EKSPlugin) untagResource(reqCtx *RequestContext, req *AWSRequest, pp eksPathParams) (*AWSResponse, error) {
	keys := eksMultiParam(req, "tagKeys")
	if len(keys) == 0 {
		return nil, eksBadRequest("tagKeys is required and takes 1 to 50 keys.")
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	key, err := p.tagTargetKey(reqCtx, pp.ResourceARN)
	if err != nil {
		return nil, err
	}
	if err := p.retag(key, func(tags map[string]string) error {
		for _, k := range keys {
			delete(tags, k)
		}
		return nil
	}); err != nil {
		return nil, err
	}
	return eksJSONResponse(map[string]any{})
}

// listTagsForResource handles ListTagsForResource (GET /tags/{resourceArn}).
func (p *EKSPlugin) listTagsForResource(reqCtx *RequestContext, pp eksPathParams) (*AWSResponse, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	key, err := p.tagTargetKey(reqCtx, pp.ResourceARN)
	if err != nil {
		return nil, err
	}
	rec, err := p.tagRecord(key)
	if err != nil {
		return nil, err
	}
	tags := map[string]string{}
	if raw, ok := rec["tags"]; ok {
		if err := json.Unmarshal(raw, &tags); err != nil {
			return nil, fmt.Errorf("eks tags of %s: %w", key, err)
		}
	}
	return eksJSONResponse(map[string]any{"tags": eksCopyTags(tags)})
}
