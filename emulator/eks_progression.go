package emulator

import (
	"context"
	"fmt"
	"net/http"
	"slices"
)

// EKS's seeded lifecycles (#1716), on the shared [progression].
//
// Unseeded, every EKS resource is born in its settled state — a cluster, node group, Fargate
// profile and add-on ACTIVE, an update Successful — and a delete removes the record at once, so a
// wait loop exits on its first poll. A seed makes the transitions a poller exists for observable,
// and the failures reachable, without changing what an unseeded resource reports.
//
// # Four resource kinds
//
// Clusters, node groups, Fargate profiles and add-ons each have a namespace of their own and the
// same seed shape: pendingObservations, the transient status those observations report (CREATING
// by default), the finalStatus the resource settles in once they are spent (the record's own,
// ACTIVE, by default), and the health issues reported beside a failed finalStatus. A cluster can
// settle FAILED, a node group CREATE_FAILED or DEGRADED, a Fargate profile CREATE_FAILED, and an
// add-on CREATE_FAILED or DEGRADED: the failure states each kind's status enumeration publishes and
// its Active waiter fails on (botocore's eks waiters-2.json). A seed's countdown restarts on the
// resource's delete, which then reports DELETING for that many observations and afterwards answers
// ResourceNotFoundException, the error every *Deleted waiter succeeds on.
//
// A cluster's seed is keyed by its name; a node group's, Fargate profile's and add-on's by
// clusterName and the resource's own name together; and any of them by "*", or by leaving the
// names out. A name is not scoped to an account or a Region, so a seed naming one governs that name
// everywhere.
//
// # Updates
//
// An update's seed is keyed by updateId or "*". Its pendingObservations are DescribeUpdate
// observations reporting InProgress, and its finalStatus — Successful by default, or Failed or
// Cancelled, with the errors a failed update reports — is fixed for every update made while the seed
// is in force. An update that ends Failed or Cancelled leaves its resource unchanged; one that ends
// Successful is applied when it is made. Terraform polls DescribeUpdate until Successful after every
// in-place change, so this is the seed that exercises its update waits.
//
// Describes and lists observe, spending an observation; creates, updates and every precondition
// read peek.

// eksIssue is one health issue: a ClusterIssue, Issue, FargateProfileIssue or AddonIssue, which
// share the shape {code, message, resourceIds}.
type eksIssue struct {
	Code        string   `json:"code,omitempty"`
	Message     string   `json:"message,omitempty"`
	ResourceIDs []string `json:"resourceIds,omitempty"`
}

// eksSeedBase is the part of a resource seed every kind shares.
type eksSeedBase struct {
	// PendingObservations is how many observations of a transition report its transient status.
	PendingObservations int `json:"pendingObservations"`
	// Status is what a create's countdown reports; CREATING when empty. A delete's reports DELETING.
	Status string `json:"status,omitempty"`
	// FinalStatus is what the resource settles in after a create's countdown; the record's own
	// status, ACTIVE, when empty.
	FinalStatus string `json:"finalStatus,omitempty"`
	// Issues are reported as health.issues beside a failed FinalStatus.
	Issues []eksIssue `json:"issues,omitempty"`
}

func (s eksSeedBase) progressionObservations() int { return s.PendingObservations }

// validate refuses statuses outside the kind's enumeration, a finalStatus that is a transition, and
// an issue code outside the kind's issue-code enumeration.
func (s eksSeedBase) validate(kind string, statuses, finals, issueCodes []string) error {
	if err := progressionStates(kind, statuses, s.Status); err != nil {
		return err
	}
	if s.FinalStatus != "" && !slices.Contains(finals, s.FinalStatus) {
		return fmt.Errorf("finalStatus %q is not a status a %s settles in, want one of %v", s.FinalStatus, kind, finals)
	}
	for _, is := range s.Issues {
		if is.Code != "" && !slices.Contains(issueCodes, is.Code) {
			return fmt.Errorf("unknown %s issue code %q, want one of %v", kind, is.Code, issueCodes)
		}
	}
	return nil
}

// eksSeedID is the key of a seed naming a resource under a cluster: "{cluster}/{name}", or the
// wildcard when both are empty.
func eksSeedID(cluster, name string) string {
	if cluster == "" && name == "" {
		return "*"
	}
	return cluster + "/" + name
}

// eksCheckSeedNames refuses a nested seed naming only one of its two names.
func eksCheckSeedNames(cluster, name, nameField string) error {
	if (cluster == "") != (name == "") {
		return fmt.Errorf("clusterName and %s are given together, or both left out for every resource", nameField)
	}
	return nil
}

// The published enumerations (botocore eks service-2.json) the seeds validate against.
var (
	eksClusterStatuses        = []string{"CREATING", "ACTIVE", "DELETING", "FAILED", "UPDATING", "PENDING"}
	eksNodegroupStatuses      = []string{"CREATING", "ACTIVE", "UPDATING", "DELETING", "CREATE_FAILED", "DELETE_FAILED", "DEGRADED"}
	eksFargateProfileStatuses = []string{"CREATING", "ACTIVE", "DELETING", "CREATE_FAILED", "DELETE_FAILED"}
	eksAddonStatuses          = []string{"CREATING", "ACTIVE", "CREATE_FAILED", "UPDATING", "DELETING", "DELETE_FAILED", "DEGRADED", "UPDATE_FAILED"}
	eksUpdateStatuses         = []string{"InProgress", "Failed", "Cancelled", "Successful"}

	eksClusterIssueCodes = []string{"AccessDenied", "ClusterUnreachable", "ConfigurationConflict", "InternalFailure",
		"ResourceLimitExceeded", "ResourceNotFound", "IamRoleNotFound", "VpcNotFound", "InsufficientFreeAddresses",
		"Ec2ServiceNotSubscribed", "Ec2SubnetNotFound", "Ec2SecurityGroupNotFound", "KmsGrantRevoked", "KmsKeyNotFound",
		"KmsKeyMarkedForDeletion", "KmsKeyDisabled", "StsRegionalEndpointDisabled", "UnsupportedVersion", "Other"}
	eksNodegroupIssueCodes = []string{"AutoScalingGroupNotFound", "AutoScalingGroupInvalidConfiguration",
		"Ec2SecurityGroupNotFound", "Ec2SecurityGroupDeletionFailure", "Ec2LaunchTemplateNotFound",
		"Ec2LaunchTemplateVersionMismatch", "Ec2SubnetNotFound", "Ec2SubnetInvalidConfiguration",
		"IamInstanceProfileNotFound", "Ec2SubnetMissingIpv6Assignment", "IamLimitExceeded", "IamNodeRoleNotFound",
		"NodeCreationFailure", "AsgInstanceLaunchFailures", "InstanceLimitExceeded", "InsufficientFreeAddresses",
		"AccessDenied", "InternalFailure", "ClusterUnreachable", "AmiIdNotFound", "AutoScalingGroupOptInRequired",
		"AutoScalingGroupRateLimitExceeded", "Ec2LaunchTemplateDeletionFailure", "Ec2LaunchTemplateInvalidConfiguration",
		"Ec2LaunchTemplateMaxLimitExceeded", "Ec2SubnetListTooLong", "IamThrottling", "NodeTerminationFailure",
		"PodEvictionFailure", "SourceEc2LaunchTemplateNotFound", "LimitExceeded", "Unknown",
		"AutoScalingGroupInstanceRefreshActive", "KubernetesLabelInvalid", "Ec2LaunchTemplateVersionMaxLimitExceeded",
		"Ec2InstanceTypeDoesNotExist"}
	eksFargateProfileIssueCodes = []string{"PodExecutionRoleAlreadyInUse", "AccessDenied", "ClusterUnreachable", "InternalFailure"}
	eksAddonIssueCodes          = []string{"AccessDenied", "InternalFailure", "ClusterUnreachable", "InsufficientNumberOfReplicas",
		"ConfigurationConflict", "AdmissionRequestDenied", "UnsupportedAddonModification", "K8sResourceNotFound",
		"AddonSubscriptionNeeded", "AddonPermissionFailure"}
	eksErrorCodes = []string{"SubnetNotFound", "SecurityGroupNotFound", "EniLimitReached", "IpNotAvailable", "AccessDenied",
		"OperationNotPermitted", "VpcIdNotFound", "Unknown", "NodeCreationFailure", "PodEvictionFailure",
		"InsufficientFreeAddresses", "ClusterUnreachable", "InsufficientNumberOfReplicas", "ConfigurationConflict",
		"AdmissionRequestDenied", "UnsupportedAddonModification", "K8sResourceNotFound"}
)

// eksClusterSeed is the body of POST /v1/eks/cluster-status:
// {"name","pendingObservations","status","finalStatus","issues"}.
type eksClusterSeed struct {
	// Name is the cluster the seed governs; empty or "*" governs every cluster.
	Name string `json:"name"`
	eksSeedBase
}

func (s eksClusterSeed) progressionID() string { return s.Name }
func (s eksClusterSeed) base() eksSeedBase     { return s.eksSeedBase }
func (s eksClusterSeed) validateProgression() error {
	return s.validate("cluster", eksClusterStatuses, []string{"ACTIVE", "FAILED"}, eksClusterIssueCodes)
}

// eksNodegroupSeed is the body of POST /v1/eks/nodegroup-status:
// {"clusterName","nodegroupName","pendingObservations","status","finalStatus","issues"}.
type eksNodegroupSeed struct {
	ClusterName   string `json:"clusterName"`
	NodegroupName string `json:"nodegroupName"`
	eksSeedBase
}

func (s eksNodegroupSeed) progressionID() string { return eksSeedID(s.ClusterName, s.NodegroupName) }
func (s eksNodegroupSeed) base() eksSeedBase     { return s.eksSeedBase }
func (s eksNodegroupSeed) validateProgression() error {
	if err := eksCheckSeedNames(s.ClusterName, s.NodegroupName, "nodegroupName"); err != nil {
		return err
	}
	return s.validate("node group", eksNodegroupStatuses, []string{"ACTIVE", "CREATE_FAILED", "DEGRADED"}, eksNodegroupIssueCodes)
}

// eksFargateProfileSeed is the body of POST /v1/eks/fargate-profile-status:
// {"clusterName","fargateProfileName","pendingObservations","status","finalStatus","issues"}.
type eksFargateProfileSeed struct {
	ClusterName        string `json:"clusterName"`
	FargateProfileName string `json:"fargateProfileName"`
	eksSeedBase
}

func (s eksFargateProfileSeed) progressionID() string {
	return eksSeedID(s.ClusterName, s.FargateProfileName)
}
func (s eksFargateProfileSeed) base() eksSeedBase { return s.eksSeedBase }
func (s eksFargateProfileSeed) validateProgression() error {
	if err := eksCheckSeedNames(s.ClusterName, s.FargateProfileName, "fargateProfileName"); err != nil {
		return err
	}
	return s.validate("Fargate profile", eksFargateProfileStatuses, []string{"ACTIVE", "CREATE_FAILED"}, eksFargateProfileIssueCodes)
}

// eksAddonSeed is the body of POST /v1/eks/addon-status:
// {"clusterName","addonName","pendingObservations","status","finalStatus","issues"}.
type eksAddonSeed struct {
	ClusterName string `json:"clusterName"`
	AddonName   string `json:"addonName"`
	eksSeedBase
}

func (s eksAddonSeed) progressionID() string { return eksSeedID(s.ClusterName, s.AddonName) }
func (s eksAddonSeed) base() eksSeedBase     { return s.eksSeedBase }
func (s eksAddonSeed) validateProgression() error {
	if err := eksCheckSeedNames(s.ClusterName, s.AddonName, "addonName"); err != nil {
		return err
	}
	return s.validate("add-on", eksAddonStatuses, []string{"ACTIVE", "CREATE_FAILED", "DEGRADED"}, eksAddonIssueCodes)
}

// eksUpdateSeed is the body of POST /v1/eks/update-status:
// {"updateId","pendingObservations","finalStatus","errors"}.
type eksUpdateSeed struct {
	// UpdateID is the update the seed governs; empty or "*" governs every update.
	UpdateID string `json:"updateId"`
	// PendingObservations is how many DescribeUpdate observations report InProgress.
	PendingObservations int `json:"pendingObservations"`
	// FinalStatus is Successful (the default), Failed or Cancelled.
	FinalStatus string `json:"finalStatus,omitempty"`
	// Errors are the update's errors when FinalStatus is Failed.
	Errors []EKSErrorDetail `json:"errors,omitempty"`
}

func (s eksUpdateSeed) progressionID() string        { return s.UpdateID }
func (s eksUpdateSeed) progressionObservations() int { return s.PendingObservations }
func (s eksUpdateSeed) validateProgression() error {
	if s.FinalStatus != "" && !slices.Contains([]string{"Successful", "Failed", "Cancelled"}, s.FinalStatus) {
		return fmt.Errorf("finalStatus %q is not a status an update settles in, want Successful, Failed or Cancelled", s.FinalStatus)
	}
	for _, e := range s.Errors {
		if e.ErrorCode != "" && !slices.Contains(eksErrorCodes, e.ErrorCode) {
			return fmt.Errorf("unknown update error code %q, want one of %v", e.ErrorCode, eksErrorCodes)
		}
	}
	return nil
}

// The five countdowns, each in a namespace of its own.
var (
	eksClusterProgressions        = newProgression[eksClusterSeed]("eks-cluster-ctrl", "name", "pendingObservations")
	eksNodegroupProgressions      = newProgression[eksNodegroupSeed]("eks-nodegroup-ctrl", "nodegroup", "pendingObservations")
	eksFargateProfileProgressions = newProgression[eksFargateProfileSeed]("eks-fargateprofile-ctrl", "fargateProfile", "pendingObservations")
	eksAddonProgressions          = newProgression[eksAddonSeed]("eks-addon-ctrl", "addon", "pendingObservations")
	eksUpdateProgressions         = newProgression[eksUpdateSeed]("eks-update-ctrl", "updateId", "pendingObservations")
)

// eksResourceSeed is a resource kind's seed type.
type eksResourceSeed interface {
	progressionSeed
	base() eksSeedBase
}

// eksObservation is what one observation of a resource reports.
type eksObservation struct {
	// Status is the reported status.
	Status string
	// Issues are health.issues, set beside a seeded failure.
	Issues []eksIssue
	// Gone is true once a seeded delete's countdown is spent: the record is removed and the
	// observation answers not-found.
	Gone bool
}

// eksObserve reports what one read of a resource shows. id is its progression key, settled its
// record's status, and transition its record's Transition; spend selects an observation over a peek.
func eksObserve[S eksResourceSeed](p *EKSPlugin, pg progression[S], id, settled, transition string, spend bool) (eksObservation, error) {
	var (
		seed *S
		seen int
		err  error
	)
	if spend {
		seed, seen, err = pg.observe(context.Background(), p.state, &p.seedMu, id)
	} else {
		seed, seen, err = pg.peek(context.Background(), p.state, id)
	}
	if err != nil {
		return eksObservation{}, fmt.Errorf("eks observation: %w", err)
	}
	deleting := transition == eksTransitionDeleting
	if seed == nil {
		// A delete kept by a seed since cleared settles at once.
		return eksObservation{Status: settled, Gone: deleting}, nil
	}
	b := (*seed).base()
	if deleting {
		if seen < b.PendingObservations {
			return eksObservation{Status: eksTransitionDeleting}, nil
		}
		return eksObservation{Gone: true}, nil
	}
	status, terminal := countdownState(seen, b.PendingObservations, b.Status, b.FinalStatus, "CREATING", settled)
	obs := eksObservation{Status: status}
	if terminal && status != settled {
		obs.Issues = b.Issues
	}
	return obs, nil
}

// eksDeleteKeeps reports whether a delete of the resource at id is held for a seeded countdown,
// rather than removing the record at once.
func eksDeleteKeeps[S eksResourceSeed](p *EKSPlugin, pg progression[S], id string) (bool, error) {
	seed, _, err := pg.peek(context.Background(), p.state, id)
	if err != nil {
		return false, fmt.Errorf("eks delete seed: %w", err)
	}
	if seed == nil || (*seed).base().PendingObservations == 0 {
		return false, nil
	}
	if err := pg.reset(context.Background(), p.state, id); err != nil {
		return false, fmt.Errorf("eks delete seed reset: %w", err)
	}
	return true, nil
}

// eksSettledUpdate returns the status an update made now settles in and the errors it reports,
// from the update seed in force; Successful when none is.
func (p *EKSPlugin) eksSettledUpdate(id string) (string, []EKSErrorDetail, error) {
	seed, _, err := eksUpdateProgressions.peek(context.Background(), p.state, id)
	if err != nil {
		return "", nil, fmt.Errorf("eks update seed: %w", err)
	}
	if seed == nil || seed.FinalStatus == "" || seed.FinalStatus == "Successful" {
		return "Successful", nil, nil
	}
	if seed.FinalStatus == "Failed" {
		return seed.FinalStatus, seed.Errors, nil
	}
	return seed.FinalStatus, nil, nil
}

// observeUpdate reports the status a DescribeUpdate of u shows: InProgress while a seed's countdown
// runs, then the update's settled status.
func (p *EKSPlugin) observeUpdate(u *EKSUpdate) (string, error) {
	seed, seen, err := eksUpdateProgressions.observe(context.Background(), p.state, &p.seedMu, u.ID)
	if err != nil {
		return "", fmt.Errorf("eks update observation: %w", err)
	}
	if seed != nil && seen < seed.PendingObservations {
		return "InProgress", nil
	}
	return u.Status, nil
}

// handleEKSSeedClusterStatus handles POST /v1/eks/cluster-status.
func (s *Server) handleEKSSeedClusterStatus(w http.ResponseWriter, r *http.Request) {
	eksClusterProgressions.serveSeed(w, r, s.state, s.logger)
}

// handleEKSClearClusterStatus handles DELETE /v1/eks/cluster-status: ?name=… clears one seed, none
// clears all.
func (s *Server) handleEKSClearClusterStatus(w http.ResponseWriter, r *http.Request) {
	eksClusterProgressions.serveClear(w, r, s.state, s.logger)
}

// handleEKSSeedNodegroupStatus handles POST /v1/eks/nodegroup-status.
func (s *Server) handleEKSSeedNodegroupStatus(w http.ResponseWriter, r *http.Request) {
	eksNodegroupProgressions.serveSeed(w, r, s.state, s.logger)
}

// handleEKSClearNodegroupStatus handles DELETE /v1/eks/nodegroup-status:
// ?clusterName=…&nodegroupName=… clears one seed, neither clears all.
func (s *Server) handleEKSClearNodegroupStatus(w http.ResponseWriter, r *http.Request) {
	eksServeNestedClear(w, r, s, eksNodegroupProgressions, "nodegroupName")
}

// handleEKSSeedFargateProfileStatus handles POST /v1/eks/fargate-profile-status.
func (s *Server) handleEKSSeedFargateProfileStatus(w http.ResponseWriter, r *http.Request) {
	eksFargateProfileProgressions.serveSeed(w, r, s.state, s.logger)
}

// handleEKSClearFargateProfileStatus handles DELETE /v1/eks/fargate-profile-status:
// ?clusterName=…&fargateProfileName=… clears one seed, neither clears all.
func (s *Server) handleEKSClearFargateProfileStatus(w http.ResponseWriter, r *http.Request) {
	eksServeNestedClear(w, r, s, eksFargateProfileProgressions, "fargateProfileName")
}

// handleEKSSeedAddonStatus handles POST /v1/eks/addon-status.
func (s *Server) handleEKSSeedAddonStatus(w http.ResponseWriter, r *http.Request) {
	eksAddonProgressions.serveSeed(w, r, s.state, s.logger)
}

// handleEKSClearAddonStatus handles DELETE /v1/eks/addon-status: ?clusterName=…&addonName=…
// clears one seed, neither clears all.
func (s *Server) handleEKSClearAddonStatus(w http.ResponseWriter, r *http.Request) {
	eksServeNestedClear(w, r, s, eksAddonProgressions, "addonName")
}

// handleEKSSeedUpdateStatus handles POST /v1/eks/update-status.
func (s *Server) handleEKSSeedUpdateStatus(w http.ResponseWriter, r *http.Request) {
	eksUpdateProgressions.serveSeed(w, r, s.state, s.logger)
}

// handleEKSClearUpdateStatus handles DELETE /v1/eks/update-status: ?updateId=… clears one seed,
// none clears all.
func (s *Server) handleEKSClearUpdateStatus(w http.ResponseWriter, r *http.Request) {
	eksUpdateProgressions.serveClear(w, r, s.state, s.logger)
}

// eksServeNestedClear clears a nested kind's seed named by clusterName and the kind's own name
// parameter, or every seed of the kind when both are absent. Like [progression.serveClear], it must
// be mounted inside the control-plane group.
func eksServeNestedClear[S progressionSeed](w http.ResponseWriter, r *http.Request, s *Server, pg progression[S], nameParam string) {
	q := r.URL.Query()
	cluster, name := q.Get("clusterName"), q.Get(nameParam)
	if err := eksCheckSeedNames(cluster, name, nameParam); err != nil {
		http.Error(w, fmt.Sprintf(`{"error":%q}`, err.Error()), http.StatusBadRequest)
		return
	}
	id := ""
	if cluster != "" {
		id = eksSeedID(cluster, name)
	}
	if err := pg.clear(r.Context(), s.state, id); err != nil {
		http.Error(w, fmt.Sprintf(`{"error":%q}`, err.Error()), http.StatusInternalServerError)
		return
	}
	writeJSONDebug(w, s.logger, map[string]any{"ok": true})
}
