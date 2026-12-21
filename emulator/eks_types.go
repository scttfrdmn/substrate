package emulator

import (
	"encoding/json"
	"time"
)

// EKS's stored records. Each is rendered through a wire struct of its own (eks_wire.go), so the
// bookkeeping members a record carries — its account, Region and timestamps as Go values, its
// transition — never reach a response body.
//
// Several request members EKS answers back unchanged and substrate gives no behaviour (auto mode's
// computeConfig and storageConfig, zonal shift, remote networks, the control-plane component
// configs, a node group's warm pool and repair config, …). Those are held as the raw JSON the
// request carried and echoed, so a Terraform read finds what it wrote and plans no change.

// State keys, all under [eksNamespace]; scope is "{account}/{region}".
//
//	cluster:{scope}/{name}
//	nodegroup:{scope}/{cluster}/{name}
//	fargateprofile:{scope}/{cluster}/{name}
//	addon:{scope}/{cluster}/{name}
//	accessentry:{scope}/{cluster}/{principalArn}
//	idpconfig:{scope}/{cluster}/{name}
//	update:{scope}/{cluster}/{updateId}
const (
	eksClusterPrefix        = "cluster:"
	eksNodegroupPrefix      = "nodegroup:"
	eksFargateProfilePrefix = "fargateprofile:"
	eksAddonPrefix          = "addon:"
	eksAccessEntryPrefix    = "accessentry:"
	eksIDPConfigPrefix      = "idpconfig:"
	eksUpdatePrefix         = "update:"
)

// eksChildKey is the key of a record nested under a cluster.
func eksChildKey(prefix, scope, cluster, name string) string {
	return prefix + scope + "/" + cluster + "/" + name
}

// eksChildPrefix is the key prefix every record of one kind under a cluster shares.
func eksChildPrefix(prefix, scope, cluster string) string {
	return prefix + scope + "/" + cluster + "/"
}

// eksTransitionDeleting is the Transition a record carries once a seeded delete keeps it for its
// countdown.
const eksTransitionDeleting = "DELETING"

// EKSCluster is one cluster's stored record.
type EKSCluster struct {
	// Name is the cluster's name, unique in its account and Region.
	Name string `json:"name"`
	// ARN is arn:aws:eks:{region}:{account}:cluster/{name}.
	ARN string `json:"arn"`
	// Version is the Kubernetes minor version, "1.34".
	Version string `json:"version"`
	// PlatformVersion is the EKS platform version, "eks.N".
	PlatformVersion string `json:"platformVersion"`
	// RoleARN is the cluster IAM role.
	RoleARN string `json:"roleArn"`
	// Endpoint is the API server endpoint the cluster reports. Nothing serves it.
	Endpoint string `json:"endpoint"`
	// CertificateAuthorityData is the base64 certificate authority data the cluster reports.
	CertificateAuthorityData string `json:"certificateAuthorityData"`
	// OIDCIssuer is identity.oidc.issuer.
	OIDCIssuer string `json:"oidcIssuer"`
	// Status is the settled status, ACTIVE. A seed governs what an observation reports instead.
	Status string `json:"status"`
	// Transition is empty, or DELETING once a seeded delete keeps the record for its countdown.
	Transition string `json:"transition,omitempty"`
	// VpcConfig is resourcesVpcConfig.
	VpcConfig EKSVpcConfig `json:"vpcConfig"`
	// KubernetesNetworkConfig is kubernetesNetworkConfig.
	KubernetesNetworkConfig EKSKubernetesNetworkConfig `json:"kubernetesNetworkConfig"`
	// EnabledLogTypes are the control-plane log types logging enables, in LogType order.
	EnabledLogTypes []string `json:"enabledLogTypes,omitempty"`
	// AuthenticationMode is accessConfig.authenticationMode.
	AuthenticationMode string `json:"authenticationMode"`
	// SupportType is upgradePolicy.supportType.
	SupportType string `json:"supportType"`
	// DeletionProtection is deletionProtection.
	DeletionProtection bool `json:"deletionProtection"`
	// ClientRequestToken is the token the create carried.
	ClientRequestToken string `json:"clientRequestToken,omitempty"`
	// Echoed holds the request members answered back unchanged, by wire name.
	Echoed map[string]json.RawMessage `json:"echoed,omitempty"`
	// Tags are the cluster's tags.
	Tags map[string]string `json:"tags,omitempty"`
	// AccountID is the owning account.
	AccountID string `json:"accountId"`
	// Region is the owning Region.
	Region string `json:"region"`
	// CreatedAt is when the cluster was created, on the simulated clock.
	CreatedAt time.Time `json:"createdAt"`
}

// EKSVpcConfig is a cluster's resourcesVpcConfig.
type EKSVpcConfig struct {
	SubnetIDs              []string `json:"subnetIds"`
	SecurityGroupIDs       []string `json:"securityGroupIds"`
	ClusterSecurityGroupID string   `json:"clusterSecurityGroupId"`
	VpcID                  string   `json:"vpcId"`
	EndpointPublicAccess   bool     `json:"endpointPublicAccess"`
	EndpointPrivateAccess  bool     `json:"endpointPrivateAccess"`
	PublicAccessCidrs      []string `json:"publicAccessCidrs"`
	ControlPlaneEgressMode string   `json:"controlPlaneEgressMode,omitempty"`
}

// EKSKubernetesNetworkConfig is a cluster's kubernetesNetworkConfig.
type EKSKubernetesNetworkConfig struct {
	ServiceIPv4CIDR      string          `json:"serviceIpv4Cidr,omitempty"`
	ServiceIPv6CIDR      string          `json:"serviceIpv6Cidr,omitempty"`
	IPFamily             string          `json:"ipFamily"`
	ElasticLoadBalancing json.RawMessage `json:"elasticLoadBalancing,omitempty"`
}

// EKSScalingConfig is a node group's scalingConfig.
type EKSScalingConfig struct {
	MinSize     int `json:"minSize"`
	MaxSize     int `json:"maxSize"`
	DesiredSize int `json:"desiredSize"`
}

// EKSTaint is one Kubernetes taint a node group applies.
type EKSTaint struct {
	Key    string `json:"key"`
	Value  string `json:"value,omitempty"`
	Effect string `json:"effect"`
}

// EKSLaunchTemplate is a node group's launchTemplate.
type EKSLaunchTemplate struct {
	Name    string `json:"name,omitempty"`
	Version string `json:"version,omitempty"`
	ID      string `json:"id,omitempty"`
}

// EKSNodegroupUpdateConfig is a node group's updateConfig.
type EKSNodegroupUpdateConfig struct {
	MaxUnavailable           *int   `json:"maxUnavailable,omitempty"`
	MaxUnavailablePercentage *int   `json:"maxUnavailablePercentage,omitempty"`
	UpdateStrategy           string `json:"updateStrategy,omitempty"`
}

// EKSNodegroup is one managed node group's stored record. It describes the group EKS would run;
// no Auto Scaling group, launch template or instance is created for it.
type EKSNodegroup struct {
	Name           string                   `json:"name"`
	ARN            string                   `json:"arn"`
	ClusterName    string                   `json:"clusterName"`
	Version        string                   `json:"version"`
	ReleaseVersion string                   `json:"releaseVersion"`
	Status         string                   `json:"status"`
	Transition     string                   `json:"transition,omitempty"`
	CapacityType   string                   `json:"capacityType"`
	ScalingConfig  EKSScalingConfig         `json:"scalingConfig"`
	InstanceTypes  []string                 `json:"instanceTypes,omitempty"`
	Subnets        []string                 `json:"subnets"`
	AMIType        string                   `json:"amiType"`
	NodeRole       string                   `json:"nodeRole"`
	Labels         map[string]string        `json:"labels,omitempty"`
	Taints         []EKSTaint               `json:"taints,omitempty"`
	DiskSize       *int                     `json:"diskSize,omitempty"`
	UpdateConfig   EKSNodegroupUpdateConfig `json:"updateConfig"`
	LaunchTemplate *EKSLaunchTemplate       `json:"launchTemplate,omitempty"`
	// AutoScalingGroupName is resources.autoScalingGroups[0].name; no group of that name exists.
	AutoScalingGroupName string                     `json:"autoScalingGroupName"`
	Echoed               map[string]json.RawMessage `json:"echoed,omitempty"`
	Tags                 map[string]string          `json:"tags,omitempty"`
	AccountID            string                     `json:"accountId"`
	Region               string                     `json:"region"`
	CreatedAt            time.Time                  `json:"createdAt"`
	ModifiedAt           time.Time                  `json:"modifiedAt"`
}

// EKSFargateSelector is one Fargate profile selector.
type EKSFargateSelector struct {
	Namespace string            `json:"namespace"`
	Labels    map[string]string `json:"labels,omitempty"`
}

// EKSFargateProfile is one Fargate profile's stored record.
type EKSFargateProfile struct {
	Name                string               `json:"name"`
	ARN                 string               `json:"arn"`
	ClusterName         string               `json:"clusterName"`
	PodExecutionRoleARN string               `json:"podExecutionRoleArn"`
	Subnets             []string             `json:"subnets"`
	Selectors           []EKSFargateSelector `json:"selectors"`
	Status              string               `json:"status"`
	Transition          string               `json:"transition,omitempty"`
	Tags                map[string]string    `json:"tags,omitempty"`
	AccountID           string               `json:"accountId"`
	Region              string               `json:"region"`
	CreatedAt           time.Time            `json:"createdAt"`
}

// EKSAddon is one add-on's stored record. It records the add-on's configuration; nothing is
// installed.
type EKSAddon struct {
	Name                  string                     `json:"name"`
	ClusterName           string                     `json:"clusterName"`
	ARN                   string                     `json:"arn"`
	Version               string                     `json:"version"`
	Status                string                     `json:"status"`
	Transition            string                     `json:"transition,omitempty"`
	ServiceAccountRoleARN string                     `json:"serviceAccountRoleArn,omitempty"`
	ConfigurationValues   string                     `json:"configurationValues,omitempty"`
	Echoed                map[string]json.RawMessage `json:"echoed,omitempty"`
	Tags                  map[string]string          `json:"tags,omitempty"`
	AccountID             string                     `json:"accountId"`
	Region                string                     `json:"region"`
	CreatedAt             time.Time                  `json:"createdAt"`
	ModifiedAt            time.Time                  `json:"modifiedAt"`
}

// EKSAccessScope is an associated access policy's accessScope.
type EKSAccessScope struct {
	Type       string   `json:"type"`
	Namespaces []string `json:"namespaces,omitempty"`
}

// EKSAssociatedPolicy is one access policy associated with an access entry.
type EKSAssociatedPolicy struct {
	PolicyARN    string         `json:"policyArn"`
	AccessScope  EKSAccessScope `json:"accessScope"`
	AssociatedAt time.Time      `json:"associatedAt"`
	ModifiedAt   time.Time      `json:"modifiedAt"`
}

// EKSAccessEntry is one access entry's stored record.
type EKSAccessEntry struct {
	ClusterName      string                `json:"clusterName"`
	PrincipalARN     string                `json:"principalArn"`
	ARN              string                `json:"arn"`
	KubernetesGroups []string              `json:"kubernetesGroups,omitempty"`
	Username         string                `json:"username"`
	Type             string                `json:"type"`
	Policies         []EKSAssociatedPolicy `json:"policies,omitempty"`
	Tags             map[string]string     `json:"tags,omitempty"`
	AccountID        string                `json:"accountId"`
	Region           string                `json:"region"`
	CreatedAt        time.Time             `json:"createdAt"`
	ModifiedAt       time.Time             `json:"modifiedAt"`
}

// EKSIdentityProviderConfig is one OIDC identity provider config's stored record.
type EKSIdentityProviderConfig struct {
	Name           string            `json:"name"`
	ARN            string            `json:"arn"`
	ClusterName    string            `json:"clusterName"`
	IssuerURL      string            `json:"issuerUrl"`
	ClientID       string            `json:"clientId"`
	UsernameClaim  string            `json:"usernameClaim,omitempty"`
	UsernamePrefix string            `json:"usernamePrefix,omitempty"`
	GroupsClaim    string            `json:"groupsClaim,omitempty"`
	GroupsPrefix   string            `json:"groupsPrefix,omitempty"`
	RequiredClaims map[string]string `json:"requiredClaims,omitempty"`
	Status         string            `json:"status"`
	Tags           map[string]string `json:"tags,omitempty"`
	AccountID      string            `json:"accountId"`
	Region         string            `json:"region"`
}

// EKSUpdateParam is one of an update's params.
type EKSUpdateParam struct {
	Type  string `json:"type"`
	Value string `json:"value"`
}

// EKSErrorDetail is one entry of a failed update's errors.
type EKSErrorDetail struct {
	ErrorCode    string   `json:"errorCode,omitempty"`
	ErrorMessage string   `json:"errorMessage,omitempty"`
	ResourceIDs  []string `json:"resourceIds,omitempty"`
}

// EKSUpdate is one update's stored record: a cluster's, or a node group's or add-on's under it.
type EKSUpdate struct {
	ID            string `json:"id"`
	ClusterName   string `json:"clusterName"`
	NodegroupName string `json:"nodegroupName,omitempty"`
	AddonName     string `json:"addonName,omitempty"`
	// Status is the settled status: Successful, or the Failed or Cancelled a seed in force when the
	// update was made ends in. A seed's countdown governs the InProgress observations before it.
	Status    string           `json:"status"`
	Type      string           `json:"type"`
	Params    []EKSUpdateParam `json:"params"`
	Errors    []EKSErrorDetail `json:"errors,omitempty"`
	AccountID string           `json:"accountId"`
	Region    string           `json:"region"`
	CreatedAt time.Time        `json:"createdAt"`
}
