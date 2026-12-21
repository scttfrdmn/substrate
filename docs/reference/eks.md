# EKS

**Endpoint:** `eks.{region}.amazonaws.com`
**Protocol:** REST-JSON (botocore `eks` 2017-11-01); errors carry their code in `X-Amzn-ErrorType`

Substrate models the EKS control-plane API: what `DescribeCluster`, `DescribeNodegroup` and the
rest report, and how those reports move through a resource's lifecycle. It does not model what
runs inside a cluster. There is no Kubernetes API server behind a cluster's `endpoint`, so
`kubectl` and the Kubernetes and Helm Terraform providers have nothing to talk to. A node group
starts no instances, an add-on installs nothing, and a Fargate profile schedules no pods. Test
those against a real cluster or a local Kubernetes distribution.

## Supported operations

| Operation | Notes |
|-----------|-------|
| CreateCluster | `name`, `roleArn` and `resourcesVpcConfig` are required. The subnets must exist in EC2, share one VPC and span two Availability Zones. `version` defaults to `1.36` and must be one of `1.32`–`1.37`. Creates the [cluster security group](#the-cluster-security-group-is-created-in-ec2) and, unless the authentication mode is `CONFIG_MAP`, the [creator's access entry](#access-entries-eks-creates-for-you). A name in use is `ResourceInUseException`/409 |
| DescribeCluster | An observation (see [Lifecycles are seeded](#lifecycles-are-seeded)). While a cluster is `CREATING`, `endpoint`, `certificateAuthority.data` and `identity.oidc.issuer` are null |
| ListClusters | Sorted by name. Pages on `nextToken`/`maxResults` (1–100, default 100). `include` names connected clusters, which substrate does not model, so it adds nothing |
| DeleteCluster | A cluster with node groups or Fargate profiles is `ResourceInUseException`/409. `deletionProtection` is `InvalidRequestException`/400. Deletes the cluster security group and every add-on, access entry, identity provider config and update |
| UpdateClusterConfig | One kind of change per request, recorded as an update of the matching type: endpoint access (`EndpointAccessUpdate`), subnets and security groups (`VpcConfigUpdate`), `controlPlaneEgressMode`, `logging`, `accessConfig`, `upgradePolicy`, `zonalShiftConfig`, `computeConfig`/`storageConfig`/`kubernetesNetworkConfig` together (`AutoModeUpdate`), `remoteNetworkConfig` or `deletionProtection`. A request spanning two kinds, or naming none, is `InvalidParameterException`. `authenticationMode` moves only from `CONFIG_MAP` toward `API`. The cluster must be `ACTIVE` |
| UpdateClusterVersion | The next minor version only. Anything else is `InvalidParameterException` "Unsupported Kubernetes minor version update from X to Y" (observed). Moves `platformVersion` to the new version's |
| CreateNodegroup | `nodeRole` and `subnets` are required, and the subnets must be in the cluster's VPC. Defaults: `amiType` `AL2023_x86_64_STANDARD`, `instanceTypes` `[t3.medium]`, `diskSize` 20 (50 for a Windows AMI, none with a launch template), `capacityType` `ON_DEMAND`, `scalingConfig` 1/2/2 and `updateConfig.maxUnavailable` 1. An `AL2_*` AMI type is refused on 1.33 and later. A named launch template must exist in EC2. [Name only](#a-node-group-is-a-name-not-an-auto-scaling-group) |
| DescribeNodegroup | An observation. `resources.autoScalingGroups` names `eks-{nodegroup}-{uuid}`, and `resources` is null while the node group is `CREATING` |
| ListNodegroups | Sorted by name, paged as ListClusters |
| DeleteNodegroup | |
| UpdateNodegroupConfig | `labels` (`addOrUpdateLabels`/`removeLabels`), `taints` (`addOrUpdateTaints`/`removeTaints`), any member of `scalingConfig`, `updateConfig`, `nodeRepairConfig` and `warmPoolConfig`. Records a `ConfigUpdate` with a param per changed member |
| UpdateNodegroupVersion | `version` defaults to the cluster's and must be one the cluster accepts for a node group, and an `AL2_*` node group is refused one past 1.32; `releaseVersion` defaults to that version's latest AMI; `launchTemplate` moves the group to that template version. Records a `VersionUpdate` |
| CreateFargateProfile | `podExecutionRoleArn` and 1–5 `selectors`, each with a `namespace`. `subnets` default to the cluster's. Only one profile in a cluster may be `CREATING` or `DELETING` at a time, as the API reference states. A duplicate is `ResourceInUseException` "A Fargate Profile already exists with this name in this cluster." (observed) |
| DescribeFargateProfile | An observation |
| ListFargateProfiles | Paged as ListClusters |
| DeleteFargateProfile | Subject to the same one-in-transition rule |
| CreateAddon | The add-on and version must be in [the catalog](#the-add-on-catalog) for the cluster's version. `addonVersion` defaults to the catalog's default. `podIdentityAssociations` is refused until [#1767](https://github.com/scttfrdmn/substrate/issues/1767) models Pod Identity |
| DescribeAddon | An observation |
| ListAddons | Paged as ListClusters |
| UpdateAddon | `addonVersion`, `serviceAccountRoleArn` (an empty value clears it), `configurationValues` and `resolveConflicts`. The add-on must be `ACTIVE` or `DEGRADED`. Records an `AddonUpdate` |
| DeleteAddon | `preserve` is accepted and changes nothing, because nothing is installed |
| DescribeAddonVersions | The catalog, filtered by `kubernetesVersion`, `addonName`, `types`, `publishers` and `owners`, paged as ListClusters |
| CreateAccessEntry | Needs an `API` or `API_AND_CONFIG_MAP` cluster. `principalArn` is an IAM role or user ARN, not a service-linked role or an STS session. `type` defaults to `STANDARD`. A node type takes neither `kubernetesGroups` nor a custom `username`. `username` defaults as EKS documents it (see below). A principal with an entry, one EKS made for a node group or Fargate profile included, is `ResourceInUseException`/409 |
| DescribeAccessEntry | The principal ARN is the path's last segments, URL-encoded |
| ListAccessEntries | `associatedPolicyArn` filters to the entries a policy is associated with |
| UpdateAccessEntry | `kubernetesGroups` and `username`, under the same rules as create |
| DeleteAccessEntry | Removes its policy associations |
| AssociateAccessPolicy | One of the [25 published access policies](#access-policies), scoped `cluster` or `namespace` (`namespace` needs namespaces). A re-association replaces the scope. `STANDARD` entries only |
| DisassociateAccessPolicy | |
| ListAssociatedAccessPolicies | |
| ListAccessPolicies | The 25 published access policies |
| AssociateIdentityProviderConfig | One OIDC config per cluster. A second is `ResourceInUseException`/409. `issuerUrl` must be `https`. Answers an `AssociateIdentityProviderConfig` update |
| DescribeIdentityProviderConfig | `identityProviderConfig.type` must be `oidc` |
| DisassociateIdentityProviderConfig | Answers a `DisassociateIdentityProviderConfig` update |
| ListIdentityProviderConfigs | |
| DescribeUpdate | An observation (see [Updates](#updates-are-seeded-too)). `nodegroupName` or `addonName` names the resource the update is of |
| ListUpdates | The cluster's updates, or a node group's or add-on's, oldest first |
| TagResource | A cluster, node group, Fargate profile, add-on, access entry or identity provider config, by ARN. At most 50 tags; `aws:` keys are refused. A malformed ARN is `BadRequestException`/400; one that names nothing is `NotFoundException`/404 |
| UntagResource | `tagKeys` repeated in the query |
| ListTagsForResource | |

## The cluster security group is created in EC2

EKS creates a security group for every cluster and reports it as
`resourcesVpcConfig.clusterSecurityGroupId`. Substrate creates it in EC2, in the cluster's VPC. It
is named `eks-cluster-sg-{cluster}-{suffix}` and tagged `aws:eks:cluster-name`,
`kubernetes.io/cluster/{cluster}=owned` and `Name`, as the user guide's cluster security group page
publishes. It allows inbound all traffic from itself and outbound all traffic to `0.0.0.0/0`, plus,
for Kubernetes 1.33 and later, outbound all traffic to itself. Its description is the text EKS is
observed setting; the page publishes none. `DescribeSecurityGroups` and the Terraform EKS module's
lookups find it, and deleting the cluster deletes it.

The group is deleted by the rule `DeleteSecurityGroup` applies. While another group's rule in the
VPC references it, or a network interface or instance uses it, DeleteCluster still completes, and
the group is left behind with its tags, as EKS is observed leaving it. Its owner deletes it with
`DeleteSecurityGroup` once nothing uses it, and until then `DeleteVpc` answers
`DependencyViolation`.

## A node group is a name, not an Auto Scaling group

A managed node group reports the Auto Scaling group name EKS would give it, but substrate creates no
Auto Scaling group, launch template or instances. Nodes never register, so `DescribeNodegroup`
reports the node group's configuration and status but there are no nodes to list. Backing a node
group with a real Auto Scaling group is [#1764](https://github.com/scttfrdmn/substrate/issues/1764).

## Lifecycles are seeded

Unseeded, every resource is born settled: a cluster, node group, Fargate profile and add-on
`ACTIVE`, an update `Successful`. A delete removes the record at once, so every `Wait*` loop exits on
its first poll. A seed makes the transitions a poller exists for observable, and the failures
reachable. Describes and lists spend an observation; creates, updates and precondition reads
only peek.

| Seed | Keyed by | Body |
|---|---|---|
| `POST /v1/eks/cluster-status` | `name` | `{"name": "c", "pendingObservations": 2, "status": "CREATING", "finalStatus": "FAILED", "issues": [{"code": "Ec2SubnetNotFound", "message": "…"}]}` |
| `POST /v1/eks/nodegroup-status` | `clusterName` and `nodegroupName` | `finalStatus` `ACTIVE`, `CREATE_FAILED` or `DEGRADED` |
| `POST /v1/eks/fargate-profile-status` | `clusterName` and `fargateProfileName` | `finalStatus` `ACTIVE` or `CREATE_FAILED` |
| `POST /v1/eks/addon-status` | `clusterName` and `addonName` | `finalStatus` `ACTIVE`, `CREATE_FAILED` or `DEGRADED` |
| `POST /v1/eks/update-status` | `updateId` | `{"updateId": "*", "pendingObservations": 1, "finalStatus": "Failed", "errors": [{"errorCode": "SubnetNotFound", "errorMessage": "…"}]}` |

Leaving a key out, or passing `"*"`, makes the seed match every resource of its kind. `pendingObservations` is how many
observations report the transient `status` (`CREATING` by default). After that, the resource settles in
`finalStatus` (its own status by default), with `issues` reported under `health.issues`.

The seed also governs the resource's delete. The countdown restarts, the resource reports
`DELETING` for as many observations, and then it answers `ResourceNotFoundException`, which every
`*Deleted` waiter succeeds on.

`DELETE` on the same path clears one seed (by its key, in the query) or all of them.

### Updates are seeded too

An update's seed fixes the outcome of every update made while it is in force. `DescribeUpdate`
reports `InProgress` for `pendingObservations` observations, then `finalStatus`: `Successful`,
`Failed` or `Cancelled`, with `errors` beside a failure. An update that ends `Failed` or
`Cancelled` leaves its resource unchanged. Terraform polls `DescribeUpdate` after every in-place
change, so this is the seed that exercises its update waits.

## Access entries EKS creates for you

When a cluster's authentication mode admits access entries (`API` or `API_AND_CONFIG_MAP`), EKS
creates the entries a working cluster needs, and so does substrate:

- **The cluster creator**, unless `bootstrapClusterCreatorAdminPermissions` is false. This is a
  `STANDARD` entry for the calling principal, with `AmazonEKSClusterAdminPolicy` associated at
  cluster scope. An assumed-role caller's entry names the role, not the session, with the role's
  ARN read from IAM so that a path such as `/aws-reserved/sso.amazonaws.com/` is kept. A session
  whose role IAM has no record of names the role at the root path. An unauthenticated caller's
  entry names the account root.
- **A node group's node role**, as an `EC2_LINUX` entry (`EC2_WINDOWS` for a Windows AMI), unless
  one exists.
- **A Fargate profile's pod execution role**, as a `FARGATE_LINUX` entry, unless one exists.

A default `username` follows the access entries guide. A role's is
`arn:aws:sts::{account}:assumed-role/{role}/{{SessionName}}`, a user's is the user's ARN, and a
node entry's is `system:node:{{EC2PrivateDNSName}}` (`system:node:{{SessionName}}` for Fargate).

### Access policies

`ListAccessPolicies` answers the 25 policies the EKS user guide publishes, from
`AmazonAIOpsAssistantPolicy` to `AmazonSagemakerHyperpodSystemNamespacePolicy`. An association
records the policy and its scope; nothing is authorized against it.

## The add-on catalog

`DescribeAddonVersions`, and the versions `CreateAddon` and `UpdateAddon` accept, come from a seeded
catalog of the three default networking add-ons: `vpc-cni`, `coredns` and `kube-proxy`. Each has
the latest version the user guide gives per Kubernetes version, and that version is the default. An
add-on outside the catalog is `InvalidParameterException` "Addon X specified is not supported in V
kubernetes version", and a version outside it "Addon version specified is not supported" (both
observed). Widening the catalog is [#1766](https://github.com/scttfrdmn/substrate/issues/1766).

## Identifiers and replay

`CreateCluster` draws from the request's ID stream in a fixed order. It draws the 32-hex-digit
host label the endpoint (`https://{label}.yl4.{region}.eks.amazonaws.com`) and the OIDC issuer
(`https://oidc.eks.{region}.amazonaws.com/id/{label}`) share, then the certificate-authority
placeholder. Everything else comes from a named side stream, drawn only when needed: the cluster
security group, an ipv6 cluster's service CIDR, and each access entry EKS creates. A replayed
request therefore reproduces every identifier its recording minted, and two runs of the same
calls under one seed answer identical bodies.

`certificateAuthority.data` is base64 of a PEM-framed block of minted bytes. It is shaped like
the real value but is not a certificate, because no API server presents one.

The service IPv4 CIDR defaults to `172.20.0.0/16` when the VPC's CIDR is in `10.0.0.0/8`, and
`10.100.0.0/16` otherwise. The API reference names both blocks without the rule; the rule is the one
amazon-eks-ami's bootstrap script applies, so it is observed rather than published.

## CloudFormation resource types

`AWS::EKS::Cluster`, `AWS::EKS::Nodegroup`, `AWS::EKS::FargateProfile`, `AWS::EKS::Addon`,
`AWS::EKS::AccessEntry` and `AWS::EKS::IdentityProviderConfig` deploy through the plugin, with the Ref
and attributes each type's page publishes:

| Type | Ref | Attributes |
|---|---|---|
| `AWS::EKS::Cluster` | name | `Arn`, `Endpoint`, `CertificateAuthorityData`, `CertificateAuthority.Data`, `ClusterSecurityGroupId`, `OpenIdConnectIssuerUrl`, `EncryptionConfigKeyArn`, `KubernetesNetworkConfig.ServiceIpv6Cidr` |
| `AWS::EKS::Nodegroup` | `cluster/nodegroup` | `Arn`, `ClusterName`, `NodegroupName` |
| `AWS::EKS::FargateProfile` | `cluster/profile` | `Arn` |
| `AWS::EKS::Addon` | `cluster\|addon` | `Arn` |
| `AWS::EKS::AccessEntry` | the access entry's ARN | `AccessEntryArn` |
| `AWS::EKS::IdentityProviderConfig` | `cluster/oidc/name` | `IdentityProviderConfigArn` |

A cluster, node group, Fargate profile or identity provider config declared without a name gets a
generated one. An access entry's `AccessPolicies` are associated one by one after the entry is
created. A create that a seed leaves `CREATING` is polled until it settles, as CloudFormation waits
for a resource to stabilize. A status the type's `Active` waiter fails on (a cluster's `FAILED`, an
add-on's `DEGRADED`) fails the resource and rolls the stack back. A stack delete waits the same
way: each cluster, node group, Fargate profile and add-on is read until it is gone, so a seeded
`DELETING` countdown on a node group does not leave the cluster's delete refused. An identity
provider config's disassociation is an update, which is read until it leaves `InProgress`; a
`Failed` one fails the resource's delete.

A property whose update requires replacement replaces the resource. A change to any other property
fails the resource and rolls the update back, because the stack update path does not yet dispatch
EKS's `Update*` operations ([#1780](https://github.com/scttfrdmn/substrate/issues/1780)).

The CDK's L2 `aws-eks` `Cluster` construct deploys its cluster through custom resources
(`Custom::AWSCDK-EKS-Cluster` and its kubectl provider), which a Lambda function would run.
Substrate cannot run them, so [strict mode](/reference/cloudformation#strict-mode-and-template-validation)
refuses the template. The `aws-eks-v2` constructs and the L1 `CfnCluster` family declare the
`AWS::EKS::*` types directly and deploy.

## IAM managed policies

The bundled AWS managed policy catalog carries the policies an EKS cluster's roles attach:
`AmazonEKSClusterPolicy`, `AmazonEKSVPCResourceController`, `AmazonEKSWorkerNodePolicy`,
`AmazonEKS_CNI_Policy`, `AmazonEC2ContainerRegistryReadOnly` and
`AmazonEKSFargatePodExecutionRolePolicy`. See [AWS managed policies are a seeded
catalog](/reference/iam#aws-managed-policies-are-a-seeded-catalog).

## A request is authorized against the resource it names

With IAM enforcement on, each EKS request is decided against the resource the Service
Authorization Reference (vendored as `emulator/authzref/eks.json`) gives its action:

- A request about one cluster, node group, Fargate profile, add-on, access entry or identity
  provider config is decided against that resource's ARN.
- A create or list under a cluster, such as CreateNodegroup or ListAddons, is decided against the
  cluster's ARN.
- CreateCluster, ListClusters, DescribeAddonVersions and ListAccessPolicies are decided against
  `*`.
- DescribeUpdate and ListUpdates are decided against the node group or add-on that `nodegroupName`
  or `addonName` names, and otherwise against the cluster.
- A tag route is decided against the ARN in its path.

A child's ARN ends in a UUID minted at creation. One that does not exist yet is named with that
segment as `*`, so `arn:aws:eks:us-east-1:123456789012:nodegroup/dev/*` covers every node group
of `dev`, created or not. The resource's stored tags are reported as `aws:ResourceTag/<key>`.

## What a refusal reports

Codes and HTTP statuses follow the model: `InvalidParameterException`/400,
`InvalidRequestException`/400, `ResourceInUseException`/409, `ResourceNotFoundException`/404,
`BadRequestException`/400 and `NotFoundException`/404. Where a refusal names a resource, its body
carries the `clusterName`, `nodegroupName`, `fargateProfileName` or `addonName` members the
exception declares. The messages EKS has been observed answering are reproduced, each cited in the
source. Where EKS publishes no wording, as for a malformed tag key or an out-of-range scaling size,
the message is substrate's own.
