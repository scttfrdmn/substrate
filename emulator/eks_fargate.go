package emulator

import (
	"context"
	"slices"
)

// EKS Fargate profiles: CreateFargateProfile, DescribeFargateProfile, ListFargateProfiles and
// DeleteFargateProfile.
//
// A Fargate profile is recorded intent: its selectors are stored and reported, and no pod is ever
// scheduled. CreateFargateProfile draws one identifier from the request's [IDMint], the UUID its ARN
// ends in. When the cluster's authentication mode admits access entries, EKS creates a FARGATE_LINUX
// access entry for the pod execution role (fargate-profile.html); its ARN's UUID comes from the
// "pod-execution-role-access-entry" side stream.

// eksFargateSelectorMax is how many selectors a profile takes: "You can add up to five selectors to
// a Fargate profile" (fargate-profile.html).
const eksFargateSelectorMax = 5

// eksFargateProfileNotFound is the refusal for a Fargate profile that does not exist. EKS publishes
// no wording for it; the message is substrate's own.
func eksFargateProfileNotFound(cluster, name string) *AWSError {
	return eksResourceNotFound("Fargate profile "+name+" does not exist in cluster "+cluster+".",
		&eksMembers{Cluster: cluster, FargateProfile: name})
}

// createFargateProfile handles CreateFargateProfile (POST /clusters/{name}/fargate-profiles).
//
// fargateProfileName and podExecutionRoleArn are required. More than five selectors is
// InvalidParameterException "Request contains more than 5 Selectors" (aws/aws-emulator#816), and a
// selector with no namespace is refused with substrate's own message. The subnets must exist in the
// cluster's VPC, refused as a cluster's are ([EKSPlugin.resolveSubnets]); absent, the profile takes
// the cluster's, which is substrate's reading. Whether a subnet is private, which Fargate requires,
// is not checked. A name in use is ResourceInUseException "A Fargate Profile already exists with
// this name in this cluster." (eksctl-io/eksctl#2591, #5652).
//
// CreateFargateProfile's page: "Only one Fargate profile in a cluster can be in the CREATING status
// at a time. If a Fargate profile in a cluster is in the DELETING status, you must wait for that
// Fargate profile to finish deleting before you can create any other profiles in that cluster." A
// seeded profile still CREATING or DELETING therefore refuses another create with
// InvalidRequestException; the message is substrate's own.
func (p *EKSPlugin) createFargateProfile(reqCtx *RequestContext, req *AWSRequest, pp eksPathParams) (*AWSResponse, error) {
	var in struct {
		FargateProfileName  string               `json:"fargateProfileName"`
		PodExecutionRoleARN string               `json:"podExecutionRoleArn"`
		Subnets             []string             `json:"subnets"`
		Selectors           []EKSFargateSelector `json:"selectors"`
		ClientRequestToken  string               `json:"clientRequestToken"`
		Tags                map[string]string    `json:"tags"`
	}
	if err := eksDecodeBody(req, &in); err != nil {
		return nil, err
	}
	m := &eksMembers{Cluster: pp.Cluster, FargateProfile: in.FargateProfileName}
	if err := eksCheckName("fargateProfileName", in.FargateProfileName, 100); err != nil {
		return nil, err
	}
	if err := eksCheckRoleARN("podExecutionRoleArn", in.PodExecutionRoleARN, m); err != nil {
		return nil, err
	}
	if len(in.Selectors) > eksFargateSelectorMax {
		return nil, eksInvalidParameter("Request contains more than 5 Selectors", m)
	}
	for _, s := range in.Selectors {
		if s.Namespace == "" {
			return nil, eksInvalidParameter("Each Fargate profile selector requires a namespace.", m)
		}
	}

	p.mu.Lock()
	defer p.mu.Unlock()
	c, err := p.requireActiveCluster(reqCtx, pp.Cluster)
	if err != nil {
		return nil, err
	}
	ctx := context.Background()
	scope := eksScope(reqCtx)
	key := eksChildKey(eksFargateProfilePrefix, scope, c.Name, in.FargateProfileName)
	var existing EKSFargateProfile
	found, err := eksGetRecord(ctx, p.state, key, &existing)
	if err != nil {
		return nil, err
	}
	if found {
		return nil, eksResourceInUse("A Fargate Profile already exists with this name in this cluster.", m)
	}
	if err := p.refuseFargateInTransition(reqCtx, c.Name, true, m); err != nil {
		return nil, err
	}
	subnets := in.Subnets
	if len(subnets) == 0 {
		subnets = c.VpcConfig.SubnetIDs
	}
	if _, err := p.resolveSubnets(reqCtx, subnets, c.VpcConfig.VpcID, false, m); err != nil {
		return nil, err
	}
	fp := EKSFargateProfile{
		Name:                in.FargateProfileName,
		ARN:                 "arn:aws:eks:" + reqCtx.Region + ":" + reqCtx.AccountID + ":fargateprofile/" + c.Name + "/" + in.FargateProfileName + "/" + eksUUIDResourceID(reqCtx.IDs),
		ClusterName:         c.Name,
		PodExecutionRoleARN: in.PodExecutionRoleARN,
		Subnets:             slices.Clone(subnets),
		Selectors:           in.Selectors,
		Status:              "ACTIVE",
		Tags:                in.Tags,
		AccountID:           reqCtx.AccountID,
		Region:              reqCtx.Region,
		CreatedAt:           p.eksNow(),
	}
	if fp.Selectors == nil {
		fp.Selectors = []EKSFargateSelector{}
	}
	if err := eksPutRecord(ctx, p.state, key, fp); err != nil {
		return nil, err
	}
	if c.AuthenticationMode != "CONFIG_MAP" {
		if err := p.ensureNodeEntry(reqCtx, c, in.PodExecutionRoleARN, "FARGATE_LINUX", reqCtx.IDs.Stream("pod-execution-role-access-entry")); err != nil {
			return nil, err
		}
	}
	obs, err := eksObserve(p, eksFargateProfileProgressions, eksSeedID(c.Name, fp.Name), fp.Status, fp.Transition, false)
	if err != nil {
		return nil, err
	}
	return eksJSONResponse(map[string]any{"fargateProfile": eksFargateProfileWire(&fp, obs)})
}

// refuseFargateInTransition refuses a Fargate profile create or delete while another profile in the
// cluster is CREATING or DELETING, the one-at-a-time rule CreateFargateProfile's and
// DeleteFargateProfile's pages state. A CREATING profile blocks only a create (create is true); a
// DELETING one blocks both. The message is substrate's own.
func (p *EKSPlugin) refuseFargateInTransition(reqCtx *RequestContext, cluster string, create bool, m *eksMembers) error {
	profiles, err := eksListRecords[EKSFargateProfile](context.Background(), p.state, eksChildPrefix(eksFargateProfilePrefix, eksScope(reqCtx), cluster))
	if err != nil {
		return err
	}
	for _, other := range profiles {
		if other.Name == m.FargateProfile {
			continue
		}
		obs, err := eksObserve(p, eksFargateProfileProgressions, eksSeedID(cluster, other.Name), other.Status, other.Transition, false)
		if err != nil {
			return err
		}
		if obs.Status == eksTransitionDeleting || (create && obs.Status == "CREATING") {
			return eksInvalidRequest("Fargate profile "+other.Name+" in cluster "+cluster+" is "+obs.Status+
				"; only one Fargate profile in a cluster can be creating or deleting at a time.", m)
		}
	}
	return nil
}

// observedFargateProfile loads a Fargate profile and reports it as this read observes it, removing
// one whose seeded delete has run its course.
func (p *EKSPlugin) observedFargateProfile(reqCtx *RequestContext, cluster, name string, spend bool) (*EKSFargateProfile, eksObservation, error) {
	if _, err := p.loadCluster(reqCtx, cluster); err != nil {
		return nil, eksObservation{}, err
	}
	var fp EKSFargateProfile
	found, err := eksGetRecord(context.Background(), p.state, eksChildKey(eksFargateProfilePrefix, eksScope(reqCtx), cluster, name), &fp)
	if err != nil {
		return nil, eksObservation{}, err
	}
	if !found {
		return nil, eksObservation{}, eksFargateProfileNotFound(cluster, name)
	}
	id := eksSeedID(cluster, name)
	obs, err := eksObserve(p, eksFargateProfileProgressions, id, fp.Status, fp.Transition, spend)
	if err != nil {
		return nil, eksObservation{}, err
	}
	if obs.Gone {
		if err := p.removeChild(eksFargateProfilePrefix, reqCtx, cluster, name); err != nil {
			return nil, eksObservation{}, err
		}
		if err := eksFargateProfileProgressions.reset(context.Background(), p.state, id); err != nil {
			return nil, eksObservation{}, err
		}
		return nil, eksObservation{}, eksFargateProfileNotFound(cluster, name)
	}
	return &fp, obs, nil
}

// describeFargateProfile handles DescribeFargateProfile
// (GET /clusters/{name}/fargate-profiles/{fargateProfileName}).
func (p *EKSPlugin) describeFargateProfile(reqCtx *RequestContext, pp eksPathParams) (*AWSResponse, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	fp, obs, err := p.observedFargateProfile(reqCtx, pp.Cluster, pp.FargateProfile, true)
	if err != nil {
		return nil, err
	}
	return eksJSONResponse(map[string]any{"fargateProfile": eksFargateProfileWire(fp, obs)})
}

// listFargateProfiles handles ListFargateProfiles (GET /clusters/{name}/fargate-profiles): the
// cluster's profile names, sorted, each observed.
func (p *EKSPlugin) listFargateProfiles(reqCtx *RequestContext, req *AWSRequest, pp eksPathParams) (*AWSResponse, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if _, err := p.loadCluster(reqCtx, pp.Cluster); err != nil {
		return nil, err
	}
	profiles, err := eksListRecords[EKSFargateProfile](context.Background(), p.state, eksChildPrefix(eksFargateProfilePrefix, eksScope(reqCtx), pp.Cluster))
	if err != nil {
		return nil, err
	}
	var names []string
	for _, fp := range profiles {
		if _, _, err := p.observedFargateProfile(reqCtx, pp.Cluster, fp.Name, true); err != nil {
			if eksIsNotFound(err) {
				continue
			}
			return nil, err
		}
		names = append(names, fp.Name)
	}
	items, next, err := eksPage(req, "ListFargateProfiles", nil, names, func(s string) string { return s })
	if err != nil {
		return nil, err
	}
	return eksPageResponse("fargateProfileNames", items, next)
}

// deleteFargateProfile handles DeleteFargateProfile
// (DELETE /clusters/{name}/fargate-profiles/{fargateProfileName}). DeleteFargateProfile's page: "Only
// one Fargate profile in a cluster can be in the DELETING status at a time", so a seeded profile
// still DELETING refuses another delete. The response reports the profile DELETING; unseeded the
// record is removed at once.
func (p *EKSPlugin) deleteFargateProfile(reqCtx *RequestContext, pp eksPathParams) (*AWSResponse, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	fp, _, err := p.observedFargateProfile(reqCtx, pp.Cluster, pp.FargateProfile, false)
	if err != nil {
		return nil, err
	}
	deleting := eksObservation{Status: eksTransitionDeleting}
	if fp.Transition != eksTransitionDeleting {
		if err := p.refuseFargateInTransition(reqCtx, fp.ClusterName, false, &eksMembers{Cluster: fp.ClusterName, FargateProfile: fp.Name}); err != nil {
			return nil, err
		}
		keep, err := eksDeleteKeeps(p, eksFargateProfileProgressions, eksSeedID(fp.ClusterName, fp.Name))
		if err != nil {
			return nil, err
		}
		if keep {
			fp.Transition = eksTransitionDeleting
			if err := eksPutRecord(context.Background(), p.state, eksChildKey(eksFargateProfilePrefix, eksScope(reqCtx), fp.ClusterName, fp.Name), fp); err != nil {
				return nil, err
			}
		} else if err := p.removeChild(eksFargateProfilePrefix, reqCtx, fp.ClusterName, fp.Name); err != nil {
			return nil, err
		}
	}
	return eksJSONResponse(map[string]any{"fargateProfile": eksFargateProfileWire(fp, deleting)})
}
