package emulator

import (
	"encoding/json"
	"slices"
	"time"
)

// EKS's wire shapes: the members botocore's eks model gives each response structure, rendered from
// a stored record by a projection, so no bookkeeping field of a record reaches a response body.

// eksLogTypes is the LogType enumeration, in its published order.
var eksLogTypes = []string{"api", "audit", "authenticator", "controllerManager", "scheduler"}

// eksLogSetupOut is one LogSetup.
type eksLogSetupOut struct {
	Types   []string `json:"types"`
	Enabled bool     `json:"enabled"`
}

// eksLoggingWire renders logging as EKS reports it: one LogSetup for the enabled types and one for
// the rest, each omitted when it would be empty. A cluster with no logging enabled answers every
// type disabled, as the CreateCluster example response shows.
func eksLoggingWire(enabled []string) map[string]any {
	var on, off []string
	for _, t := range eksLogTypes {
		if slices.Contains(enabled, t) {
			on = append(on, t)
		} else {
			off = append(off, t)
		}
	}
	var setups []eksLogSetupOut
	if len(on) > 0 {
		setups = append(setups, eksLogSetupOut{Types: on, Enabled: true})
	}
	if len(off) > 0 {
		setups = append(setups, eksLogSetupOut{Types: off, Enabled: false})
	}
	return map[string]any{"clusterLogging": setups}
}

// eksClusterOut is the Cluster structure.
type eksClusterOut struct {
	Name                     string                        `json:"name"`
	ARN                      string                        `json:"arn"`
	CreatedAt                float64                       `json:"createdAt"`
	Version                  string                        `json:"version"`
	Endpoint                 *string                       `json:"endpoint"`
	RoleARN                  string                        `json:"roleArn"`
	ResourcesVpcConfig       EKSVpcConfig                  `json:"resourcesVpcConfig"`
	KubernetesNetworkConfig  EKSKubernetesNetworkConfig    `json:"kubernetesNetworkConfig"`
	Logging                  map[string]any                `json:"logging"`
	Identity                 map[string]map[string]*string `json:"identity"`
	Status                   string                        `json:"status"`
	CertificateAuthority     map[string]*string            `json:"certificateAuthority"`
	ClientRequestToken       string                        `json:"clientRequestToken,omitempty"`
	PlatformVersion          string                        `json:"platformVersion"`
	Tags                     map[string]string             `json:"tags"`
	Health                   map[string][]eksIssue         `json:"health"`
	AccessConfig             map[string]string             `json:"accessConfig"`
	UpgradePolicy            map[string]string             `json:"upgradePolicy"`
	DeletionProtection       bool                          `json:"deletionProtection"`
	EncryptionConfig         json.RawMessage               `json:"encryptionConfig,omitempty"`
	OutpostConfig            json.RawMessage               `json:"outpostConfig,omitempty"`
	ZonalShiftConfig         json.RawMessage               `json:"zonalShiftConfig,omitempty"`
	RemoteNetworkConfig      json.RawMessage               `json:"remoteNetworkConfig,omitempty"`
	ComputeConfig            json.RawMessage               `json:"computeConfig,omitempty"`
	StorageConfig            json.RawMessage               `json:"storageConfig,omitempty"`
	ControlPlaneScaling      json.RawMessage               `json:"controlPlaneScalingConfig,omitempty"`
	KubeAPIServerConfig      json.RawMessage               `json:"kubeApiServerConfig,omitempty"`
	KubeSchedulerConfig      json.RawMessage               `json:"kubeSchedulerConfig,omitempty"`
	KubeControllerManagerCfg json.RawMessage               `json:"kubeControllerManagerConfig,omitempty"`
}

// eksClusterEchoed are the Cluster members answered back from the request unchanged.
var eksClusterEchoed = []string{
	"encryptionConfig", "outpostConfig", "zonalShiftConfig", "remoteNetworkConfig", "computeConfig",
	"storageConfig", "controlPlaneScalingConfig", "kubeApiServerConfig", "kubeSchedulerConfig",
	"kubeControllerManagerConfig",
}

// eksClusterWire projects a cluster as one observation reports it.
//
// While a cluster is CREATING or PENDING its endpoint, certificate authority data and OIDC issuer
// are null, as DescribeCluster's example shows them: "The API server endpoint and certificate
// authority data aren't available until the cluster reaches the ACTIVE state."
//
// accessConfig carries authenticationMode alone. bootstrapClusterCreatorAdminPermissions is a
// member of AccessConfigResponse, but EKS does not return it, which the Terraform AWS provider works
// around in its read (citing aws/containers-roadmap#185).
func eksClusterWire(c *EKSCluster, obs eksObservation) eksClusterOut {
	out := eksClusterOut{
		Name:                     c.Name,
		ARN:                      c.ARN,
		CreatedAt:                eksTimestamp(c.CreatedAt),
		Version:                  c.Version,
		RoleARN:                  c.RoleARN,
		ResourcesVpcConfig:       c.VpcConfig,
		KubernetesNetworkConfig:  c.KubernetesNetworkConfig,
		Logging:                  eksLoggingWire(c.EnabledLogTypes),
		Status:                   obs.Status,
		ClientRequestToken:       c.ClientRequestToken,
		PlatformVersion:          c.PlatformVersion,
		Tags:                     eksCopyTags(c.Tags),
		Health:                   map[string][]eksIssue{"issues": eksIssues(obs.Issues)},
		AccessConfig:             map[string]string{"authenticationMode": c.AuthenticationMode},
		UpgradePolicy:            map[string]string{"supportType": c.SupportType},
		DeletionProtection:       c.DeletionProtection,
		EncryptionConfig:         c.Echoed["encryptionConfig"],
		OutpostConfig:            c.Echoed["outpostConfig"],
		ZonalShiftConfig:         c.Echoed["zonalShiftConfig"],
		RemoteNetworkConfig:      c.Echoed["remoteNetworkConfig"],
		ComputeConfig:            c.Echoed["computeConfig"],
		StorageConfig:            c.Echoed["storageConfig"],
		ControlPlaneScaling:      c.Echoed["controlPlaneScalingConfig"],
		KubeAPIServerConfig:      c.Echoed["kubeApiServerConfig"],
		KubeSchedulerConfig:      c.Echoed["kubeSchedulerConfig"],
		KubeControllerManagerCfg: c.Echoed["kubeControllerManagerConfig"],
	}
	out.ResourcesVpcConfig.SubnetIDs = eksStringList(out.ResourcesVpcConfig.SubnetIDs)
	out.ResourcesVpcConfig.SecurityGroupIDs = eksStringList(out.ResourcesVpcConfig.SecurityGroupIDs)
	out.ResourcesVpcConfig.PublicAccessCidrs = eksStringList(out.ResourcesVpcConfig.PublicAccessCidrs)
	var endpoint, ca, issuer *string
	if obs.Status != "CREATING" && obs.Status != "PENDING" {
		endpoint, ca, issuer = &c.Endpoint, &c.CertificateAuthorityData, &c.OIDCIssuer
	}
	out.Endpoint = endpoint
	out.CertificateAuthority = map[string]*string{"data": ca}
	out.Identity = map[string]map[string]*string{"oidc": {"issuer": issuer}}
	return out
}

// eksIssues returns issues, or an empty list for nil: EKS answers health.issues as [].
func eksIssues(issues []eksIssue) []eksIssue {
	if issues == nil {
		return []eksIssue{}
	}
	return issues
}

// eksNodegroupOut is the Nodegroup structure.
type eksNodegroupOut struct {
	NodegroupName  string                   `json:"nodegroupName"`
	NodegroupARN   string                   `json:"nodegroupArn"`
	ClusterName    string                   `json:"clusterName"`
	Version        string                   `json:"version"`
	ReleaseVersion string                   `json:"releaseVersion"`
	CreatedAt      float64                  `json:"createdAt"`
	ModifiedAt     float64                  `json:"modifiedAt"`
	Status         string                   `json:"status"`
	CapacityType   string                   `json:"capacityType"`
	ScalingConfig  EKSScalingConfig         `json:"scalingConfig"`
	InstanceTypes  []string                 `json:"instanceTypes,omitempty"`
	Subnets        []string                 `json:"subnets"`
	RemoteAccess   json.RawMessage          `json:"remoteAccess,omitempty"`
	AMIType        string                   `json:"amiType"`
	NodeRole       string                   `json:"nodeRole"`
	Labels         map[string]string        `json:"labels"`
	Taints         []EKSTaint               `json:"taints,omitempty"`
	Resources      map[string]any           `json:"resources"`
	DiskSize       *int                     `json:"diskSize,omitempty"`
	Health         map[string][]eksIssue    `json:"health"`
	UpdateConfig   EKSNodegroupUpdateConfig `json:"updateConfig"`
	NodeRepair     json.RawMessage          `json:"nodeRepairConfig,omitempty"`
	LaunchTemplate *EKSLaunchTemplate       `json:"launchTemplate,omitempty"`
	WarmPool       json.RawMessage          `json:"warmPoolConfig,omitempty"`
	Tags           map[string]string        `json:"tags"`
}

// eksNodegroupWire projects a node group as one observation reports it. resources names the Auto
// Scaling group EKS would create; while CREATING it is null, as CreateNodegroup's example response
// shows it.
func eksNodegroupWire(ng *EKSNodegroup, obs eksObservation) eksNodegroupOut {
	out := eksNodegroupOut{
		NodegroupName:  ng.Name,
		NodegroupARN:   ng.ARN,
		ClusterName:    ng.ClusterName,
		Version:        ng.Version,
		ReleaseVersion: ng.ReleaseVersion,
		CreatedAt:      eksTimestamp(ng.CreatedAt),
		ModifiedAt:     eksTimestamp(ng.ModifiedAt),
		Status:         obs.Status,
		CapacityType:   ng.CapacityType,
		ScalingConfig:  ng.ScalingConfig,
		InstanceTypes:  ng.InstanceTypes,
		Subnets:        eksStringList(ng.Subnets),
		RemoteAccess:   ng.Echoed["remoteAccess"],
		AMIType:        ng.AMIType,
		NodeRole:       ng.NodeRole,
		Labels:         eksCopyTags(ng.Labels),
		Taints:         ng.Taints,
		DiskSize:       ng.DiskSize,
		Health:         map[string][]eksIssue{"issues": eksIssues(obs.Issues)},
		UpdateConfig:   ng.UpdateConfig,
		NodeRepair:     ng.Echoed["nodeRepairConfig"],
		LaunchTemplate: ng.LaunchTemplate,
		WarmPool:       ng.Echoed["warmPoolConfig"],
		Tags:           eksCopyTags(ng.Tags),
	}
	if obs.Status != "CREATING" {
		out.Resources = map[string]any{"autoScalingGroups": []map[string]string{{"name": ng.AutoScalingGroupName}}}
	}
	return out
}

// eksFargateProfileOut is the FargateProfile structure.
type eksFargateProfileOut struct {
	FargateProfileName  string                `json:"fargateProfileName"`
	FargateProfileARN   string                `json:"fargateProfileArn"`
	ClusterName         string                `json:"clusterName"`
	CreatedAt           float64               `json:"createdAt"`
	PodExecutionRoleARN string                `json:"podExecutionRoleArn"`
	Subnets             []string              `json:"subnets"`
	Selectors           []EKSFargateSelector  `json:"selectors"`
	Status              string                `json:"status"`
	Tags                map[string]string     `json:"tags"`
	Health              map[string][]eksIssue `json:"health"`
}

// eksFargateProfileWire projects a Fargate profile as one observation reports it.
func eksFargateProfileWire(fp *EKSFargateProfile, obs eksObservation) eksFargateProfileOut {
	return eksFargateProfileOut{
		FargateProfileName:  fp.Name,
		FargateProfileARN:   fp.ARN,
		ClusterName:         fp.ClusterName,
		CreatedAt:           eksTimestamp(fp.CreatedAt),
		PodExecutionRoleARN: fp.PodExecutionRoleARN,
		Subnets:             eksStringList(fp.Subnets),
		Selectors:           fp.Selectors,
		Status:              obs.Status,
		Tags:                eksCopyTags(fp.Tags),
		Health:              map[string][]eksIssue{"issues": eksIssues(obs.Issues)},
	}
}

// eksAddonOut is the Addon structure.
type eksAddonOut struct {
	AddonName             string                `json:"addonName"`
	ClusterName           string                `json:"clusterName"`
	Status                string                `json:"status"`
	AddonVersion          string                `json:"addonVersion"`
	Health                map[string][]eksIssue `json:"health"`
	AddonARN              string                `json:"addonArn"`
	CreatedAt             float64               `json:"createdAt"`
	ModifiedAt            float64               `json:"modifiedAt"`
	ServiceAccountRoleARN string                `json:"serviceAccountRoleArn,omitempty"`
	Tags                  map[string]string     `json:"tags"`
	Publisher             string                `json:"publisher"`
	Owner                 string                `json:"owner"`
	ConfigurationValues   string                `json:"configurationValues,omitempty"`
	NamespaceConfig       json.RawMessage       `json:"namespaceConfig,omitempty"`
}

// eksAddonPublisher and eksAddonOwner are what an AWS add-on reports as its publisher and owner.
const (
	eksAddonPublisher = "eks"
	eksAddonOwner     = "aws"
)

// eksAddonWire projects an add-on as one observation reports it.
func eksAddonWire(a *EKSAddon, obs eksObservation) eksAddonOut {
	return eksAddonOut{
		AddonName:             a.Name,
		ClusterName:           a.ClusterName,
		Status:                obs.Status,
		AddonVersion:          a.Version,
		Health:                map[string][]eksIssue{"issues": eksIssues(obs.Issues)},
		AddonARN:              a.ARN,
		CreatedAt:             eksTimestamp(a.CreatedAt),
		ModifiedAt:            eksTimestamp(a.ModifiedAt),
		ServiceAccountRoleARN: a.ServiceAccountRoleARN,
		Tags:                  eksCopyTags(a.Tags),
		Publisher:             eksAddonPublisher,
		Owner:                 eksAddonOwner,
		ConfigurationValues:   a.ConfigurationValues,
		NamespaceConfig:       a.Echoed["namespaceConfig"],
	}
}

// eksAccessEntryOut is the AccessEntry structure.
type eksAccessEntryOut struct {
	ClusterName      string            `json:"clusterName"`
	PrincipalARN     string            `json:"principalArn"`
	KubernetesGroups []string          `json:"kubernetesGroups"`
	AccessEntryARN   string            `json:"accessEntryArn"`
	CreatedAt        float64           `json:"createdAt"`
	ModifiedAt       float64           `json:"modifiedAt"`
	Tags             map[string]string `json:"tags"`
	Username         string            `json:"username"`
	Type             string            `json:"type"`
}

// eksAccessEntryWire projects an access entry.
func eksAccessEntryWire(e *EKSAccessEntry) eksAccessEntryOut {
	return eksAccessEntryOut{
		ClusterName:      e.ClusterName,
		PrincipalARN:     e.PrincipalARN,
		KubernetesGroups: eksStringList(e.KubernetesGroups),
		AccessEntryARN:   e.ARN,
		CreatedAt:        eksTimestamp(e.CreatedAt),
		ModifiedAt:       eksTimestamp(e.ModifiedAt),
		Tags:             eksCopyTags(e.Tags),
		Username:         e.Username,
		Type:             e.Type,
	}
}

// eksAssociatedPolicyOut is the AssociatedAccessPolicy structure.
type eksAssociatedPolicyOut struct {
	PolicyARN    string            `json:"policyArn"`
	AccessScope  eksAccessScopeOut `json:"accessScope"`
	AssociatedAt float64           `json:"associatedAt"`
	ModifiedAt   float64           `json:"modifiedAt"`
}

// eksAccessScopeOut is the AccessScope structure. namespaces is [] on a cluster scope, as the
// list-associated-access-policies CLI example shows it.
type eksAccessScopeOut struct {
	Type       string   `json:"type"`
	Namespaces []string `json:"namespaces"`
}

// eksAssociatedPolicyWire projects one associated access policy.
func eksAssociatedPolicyWire(ap EKSAssociatedPolicy) eksAssociatedPolicyOut {
	return eksAssociatedPolicyOut{
		PolicyARN:    ap.PolicyARN,
		AccessScope:  eksAccessScopeOut{Type: ap.AccessScope.Type, Namespaces: eksStringList(ap.AccessScope.Namespaces)},
		AssociatedAt: eksTimestamp(ap.AssociatedAt),
		ModifiedAt:   eksTimestamp(ap.ModifiedAt),
	}
}

// eksOIDCConfigOut is the OidcIdentityProviderConfig structure.
type eksOIDCConfigOut struct {
	IdentityProviderConfigName string            `json:"identityProviderConfigName"`
	IdentityProviderConfigARN  string            `json:"identityProviderConfigArn"`
	ClusterName                string            `json:"clusterName"`
	IssuerURL                  string            `json:"issuerUrl"`
	ClientID                   string            `json:"clientId"`
	UsernameClaim              string            `json:"usernameClaim,omitempty"`
	UsernamePrefix             string            `json:"usernamePrefix,omitempty"`
	GroupsClaim                string            `json:"groupsClaim,omitempty"`
	GroupsPrefix               string            `json:"groupsPrefix,omitempty"`
	RequiredClaims             map[string]string `json:"requiredClaims"`
	Tags                       map[string]string `json:"tags"`
	Status                     string            `json:"status"`
}

// eksOIDCConfigWire projects an OIDC identity provider config.
func eksOIDCConfigWire(c *EKSIdentityProviderConfig) eksOIDCConfigOut {
	return eksOIDCConfigOut{
		IdentityProviderConfigName: c.Name,
		IdentityProviderConfigARN:  c.ARN,
		ClusterName:                c.ClusterName,
		IssuerURL:                  c.IssuerURL,
		ClientID:                   c.ClientID,
		UsernameClaim:              c.UsernameClaim,
		UsernamePrefix:             c.UsernamePrefix,
		GroupsClaim:                c.GroupsClaim,
		GroupsPrefix:               c.GroupsPrefix,
		RequiredClaims:             eksCopyTags(c.RequiredClaims),
		Tags:                       eksCopyTags(c.Tags),
		Status:                     c.Status,
	}
}

// eksUpdateOut is the Update structure.
type eksUpdateOut struct {
	ID        string           `json:"id"`
	Status    string           `json:"status"`
	Type      string           `json:"type"`
	Params    []EKSUpdateParam `json:"params"`
	CreatedAt float64          `json:"createdAt"`
	Errors    []EKSErrorDetail `json:"errors"`
}

// eksUpdateWire projects an update reporting status. Its errors are reported once it settles
// Failed, and are [] otherwise.
func eksUpdateWire(u *EKSUpdate, status string) eksUpdateOut {
	errs := []EKSErrorDetail{}
	if status == "Failed" && u.Errors != nil {
		errs = u.Errors
	}
	params := u.Params
	if params == nil {
		params = []EKSUpdateParam{}
	}
	return eksUpdateOut{
		ID:        u.ID,
		Status:    status,
		Type:      u.Type,
		Params:    params,
		CreatedAt: eksTimestamp(u.CreatedAt),
		Errors:    errs,
	}
}

// eksNow returns the simulated clock's now, in UTC.
func (p *EKSPlugin) eksNow() time.Time {
	return p.tc.Now().UTC()
}
