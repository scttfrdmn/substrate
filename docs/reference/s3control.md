# S3 Control

**Endpoint:** `{AccountId}.s3-control.us-east-1.amazonaws.com`
**Protocol:** REST/XML

S3 Control is the account-scoped half of Amazon S3: the account-level Block Public Access
configuration, access points and their policies, and the tagging of access points and general
purpose buckets. Every operation names the account it acts on in the `x-amz-account-id` header.

## Pointing a client at substrate

Every S3 Control operation substrate routes declares the endpoint host prefix `{AccountId}.`, and
both botocore and aws-sdk-go-v2 apply it to a custom endpoint as well. botocore's
`inject_host_prefix=False` does not turn it off for S3 Control, and the Go SDK's endpoint rules
build the account label into the host. So a client given `http://localhost:4566` sends
`123456789012.localhost:4566`, which resolves to the loopback address on macOS and on Linux with
systemd-resolved. Give the client a `localhost` endpoint, not `127.0.0.1`: with an IP address the
prefixed host (`123456789012.127.0.0.1`) does not resolve.

```sh
aws s3control get-public-access-block --account-id 123456789012 \
  --endpoint-url http://localhost:4566
```

Where `*.localhost` does not resolve, map the name in `/etc/hosts`, or give the client a transport
that dials substrate whatever the host says (`test/e2e/journey_s3control_test.go` does this for
aws-sdk-go-v2). Terraform's `endpoints { s3control = "http://localhost:4566" }` works the same way.
Its `aws_s3_access_point` reads its tags with the provider's account ID, so it needs the account
lookup that `skip_requesting_account_id = true` turns off.

S3 Control signs for `s3`, the same signing name as S3, so substrate separates the two by path and
header rather than by credential scope: a request on a custom endpoint whose path begins
`/v20180820/` and which carries `x-amz-account-id` is S3 Control. No S3 operation sends that
header, so a path-style request to a bucket named `v20180820` is still S3. See
[Request routing](/reference/concepts/routing#plugins-that-are-deliberately-not-addressable-three-ways).

## Supported operations

| Operation | Notes |
|-----------|-------|
| CreateAccessPoint | 200 with `AccessPointArn` and a minted `Alias`. The bucket must exist, in the request's Region, owned by `BucketAccountId` or the caller ([access points](#access-points)). `AccessPointAlreadyOwnedByYou`/409 for a name the account already has in the Region |
| DeleteAccessPoint | 200; the policy and tags go with it. `NoSuchAccessPoint`/404 |
| DeleteAccessPointPolicy | 200, also when there is no policy. `NoSuchAccessPoint`/404 |
| DeletePublicAccessBlock | 200, also when there is no configuration. The account's S3 writes are then governed by each bucket's configuration alone |
| GetAccessPoint | Name, bucket, `NetworkOrigin`, `VpcConfiguration`, Block Public Access settings, `CreationDate` from the simulated clock, alias, ARN, `Endpoints` and `BucketAccountId` |
| GetAccessPointPolicy | `NoSuchAccessPointPolicy`/404 when none is set |
| GetAccessPointPolicyStatus | `IsPublic` by the bucket-policy rules ([policies](#access-point-policies)). `NoSuchAccessPointPolicy`/404 when none is set |
| GetPublicAccessBlock | The account's four settings. `NoSuchPublicAccessBlockConfiguration`/404 when none is set |
| ListAccessPoints | The account's access points in the Region, in name order, optionally only one `bucket`'s. `maxResults` up to 1,000 (the default), `nextToken` paging ([listing](#listing-access-points)) |
| ListTagsForResource | An access point's or a general purpose bucket's tags, in key order ([tags](#tags)) |
| PutAccessPointPolicy | 200. `MalformedPolicy`/400 for a policy that is not JSON. A public policy is `AccessDenied`/403 when [Block Public Access](#access-point-policies) blocks it |
| PutPublicAccessBlock | 200. Replaces the whole configuration; a setting the body omits is `false`. [Enforced](#account-level-block-public-access) on the account's S3 writes |
| TagResource | 204. Merges into the resource's tags, up to 50 |
| UntagResource | 204. Removes the repeated `tagKeys`; a key the resource lacks is ignored |

## Account-level Block Public Access

The configuration `PutPublicAccessBlock` writes is the one the S3 plugin enforces. Each S3 refusal
in [Block Public Access](/reference/s3#block-public-access) reads the bucket's own configuration
combined with its owner's account-level one, the most restrictive setting winning (*"If the block
public access settings for the access point, bucket, or account differ, then Amazon S3 applies the
most restrictive combination of the access point, bucket, and account settings"*, S3 User Guide).

- `BlockPublicAcls` refuses a public ACL on `PutBucketAcl`, `PutObjectAcl`, `PutObject`,
  `CopyObject` and `CreateMultipartUpload` for every bucket the account owns, and on `CreateBucket`
  (*"PUT Bucket calls fail if the request includes a public ACL"*).
- `BlockPublicPolicy` refuses a public `PutBucketPolicy` on every bucket the account owns, and a
  public `PutAccessPointPolicy` on the account's access points.
- `IgnorePublicAcls` and `RestrictPublicBuckets` are recorded and reported, as they are on a
  bucket, and govern no request substrate serves.

The account is the bucket's **owner**, not the caller, and one account's configuration never
governs another's buckets. S3's `GetPublicAccessBlock` on a bucket still reports the bucket's own
configuration alone. The configuration is account-wide, as AWS's is (*"apply to all AWS Regions
globally"*). Deleting it restores what each bucket's own configuration allows.

An organization-level Block Public Access policy is not modelled.

## Access points

An access point name is 3 to 50 lowercase letters, digits and hyphens, beginning and ending with a
letter or digit, and not ending in `-s3alias` or `-ext-s3alias` (S3 User Guide, *Naming rules for
access points*). Any other name is `InvalidAccessPoint`/400, a code from S3's error list, with
substrate's own message. A name is unique per account and Region.

- **The alias** is the first 20 characters of the name, a hyphen, 34 lowercase letters and digits
  minted from the request ID, and `-s3alias`, the `NAME-METADATA-s3alias` shape the User Guide
  shows. It is deterministic per request, so a replay mints the same alias.
- **`NetworkOrigin`** is `VPC` when the create named a `VpcConfiguration` and `Internet` otherwise.
  The VPC ID is recorded as given; it is not checked against EC2.
- **Block Public Access.** An access point created without `PublicAccessBlockConfiguration` has all
  four settings on, as the User Guide's GetAccessPoint example shows; one created with the element
  records each member it omits as `false`. No operation changes them afterwards, as on AWS.
- **`Endpoints`** are the four the User Guide's example lists: `ipv4`
  (`s3-accesspoint.{region}.amazonaws.com`), `fips`, `fips_dualstack` and `dualstack`.
- **The bucket.** `NoSuchBucket`/404 for a bucket with no record, and `InvalidRequest`/400 for one
  in another Region (*"Amazon S3 AccessPoint can only be created for bucket in the same region"*).
  A bucket another account owns needs `BucketAccountId` naming that account, and without it is
  `AccessDenied`/403. `BucketAccountId` is reported, the caller's account when the create omitted
  it.
- **Accounts.** The access point operations *"don't support cross-account calls"* (User Guide,
  *Access points restrictions and limitations*), so an `x-amz-account-id` naming another account is
  `AccessDenied`/403 on every operation.

Data-plane access through an access point, an alias or an access point ARN in place of a bucket
name on `GetObject` and the rest, is not modelled
([#1765](https://github.com/scttfrdmn/substrate/issues/1765)). Neither are access points for
directory buckets, S3 on Outposts or FSx volumes, nor Multi-Region Access Points. S3's
`DeleteBucket` does not refuse a bucket with access points attached
([#1781](https://github.com/scttfrdmn/substrate/issues/1781)), so an access point can outlive its
bucket.

### Listing access points

`ListAccessPoints` lists the account's access points in the request's Region, in name order.
`bucket` narrows it to one bucket's. `maxResults` above 1,000 or not a number, and a `nextToken`
substrate did not issue for the same `bucket`, are `InvalidArgument`/400 with substrate's own
messages. The listing *"returns only access points attached to S3 buckets by default. To return all
access points specify DataSourceType as ALL"*. Every access point substrate models is attached to a
bucket, so `ALL` lists the same ones, and any other `dataSourceType`, or a `dataSourceId`, lists
none.

## Access point policies

`PutAccessPointPolicy` stores the policy as given; `GetAccessPointPolicy` returns it unchanged. An
access point policy is public by the rules a bucket policy is
([Block Public Access](/reference/s3#block-public-access)), with two differences: an access point
whose `NetworkOrigin` is `VPC` is never public, and an `s3:DataAccessPointArn` condition pins
access only when every value is fixed.

A public policy is refused with `AccessDenied`/403 (`Access Denied`) when any of these sets
`BlockPublicPolicy`: the access point's own settings, the account's, or the attached bucket's when
the bucket is the same account's (*"Setting this option to TRUE for a bucket also causes Amazon S3
to reject calls to PutAccessPointPolicy for all of the bucket's same-account access points"*). The
refused policy is not stored.

## Tags

`TagResource`, `UntagResource` and `ListTagsForResource` take two kinds of ARN:

| ARN | Tags read and written |
|-----|-----------------------|
| `arn:aws:s3:{region}:{account}:accesspoint/{name}` | the access point's own. The ARN's account must be the caller's |
| `arn:aws:s3:::{bucket}` | the bucket's tag set, which `PutBucketTagging` and `GetBucketTagging` read and write too. The bucket must be the caller's |

Any other ARN, including a directory bucket, a Storage Lens group and an S3 Access Grants
resource, is `InvalidRequest`/400 with substrate's own message. A resource with no record is
`NoSuchAccessPoint` or `NoSuchBucket`/404. The rules are S3's tag rules: at most 50 tags a caller
set, each key 1 to 128 characters and each value up to 256, and no key with the reserved `aws:`
prefix, which also may not be removed. A set breaking one is `InvalidTag`/400 and changes nothing.
Substrate's Resource Groups Tagging API does not reach access points, and CloudFormation's
`aws:cloudformation:*` stamp does not land on one
([#1782](https://github.com/scttfrdmn/substrate/issues/1782)).

## IAM actions

There is no `s3control:` IAM service. S3 Control's operations authorize under `s3:`, as the
Service Authorization Reference lists them, so a policy granting `s3control:*` grants nothing.

| Operation | Action | Resource |
|-----------|--------|----------|
| GetPublicAccessBlock | `s3:GetAccountPublicAccessBlock` | `*` |
| PutPublicAccessBlock, DeletePublicAccessBlock | `s3:PutAccountPublicAccessBlock` | `*` |
| ListAccessPoints | `s3:ListAccessPoints` | `*` |
| CreateAccessPoint, GetAccessPoint, DeleteAccessPoint, PutAccessPointPolicy, GetAccessPointPolicy, DeleteAccessPointPolicy, GetAccessPointPolicyStatus | `s3:` and the operation's name | the access point's ARN |
| TagResource, UntagResource, ListTagsForResource | `s3:` and the operation's name | the ARN in the path |

The account-level actions come from the S3 User Guide's *Blocking public access* permissions table,
which gives `s3:PutAccountPublicAccessBlock` for both the PUT and the DELETE. They are not the
bucket-level `s3:GetBucketPublicAccessBlock` and `s3:PutBucketPublicAccessBlock`.

A policy can condition on `aws:ResourceTag/{key}` (the access point's or bucket's tags),
`aws:RequestTag/{key}` and `aws:TagKeys` (TagResource's and CreateAccessPoint's `Tags`, and
UntagResource's `tagKeys`), and `aws:ResourceAccount` and `s3:ResourceAccount`.

Six access point operations also report the access point condition keys: CreateAccessPoint,
GetAccessPoint, DeleteAccessPoint, GetAccessPointPolicy, GetAccessPointPolicyStatus and
DeleteAccessPointPolicy. These are the operations the Service Authorization Reference lists the
keys on.

- `s3:DataAccessPointArn` is the access point's ARN.
- `s3:DataAccessPointAccount` is the account that owns the access point.
- `s3:AccessPointNetworkOrigin` is `VPC` or `Internet`. CreateAccessPoint reads it from the
  request's `VpcConfiguration`; the other operations read it from the stored access point.

An SCP that denies CreateAccessPoint unless the origin is `VPC` therefore holds, as in the
S3 User Guide's access point policy examples. If the stored access point cannot be read, the
request fails with that state error rather than being evaluated without the keys.

## Errors

S3 Control answers a refusal with an `<ErrorResponse>` document (`<Error><Code>`, `<Message>`), the
envelope its REST-XML model and the SDKs' parsers expect, not S3's bare `<Error>`. An operation
substrate does not route, such as `GET /v20180820/jobs`, is `InvalidAction`/400 ([An operation
substrate does not implement](/reference/concepts/routing#an-operation-substrate-does-not-implement)).

| Code | HTTP | When | Message |
|------|------|------|---------|
| `InvalidRequest` | 400 | `x-amz-account-id` absent, or not 12 digits | substrate's own |
| `AccessDenied` | 403 | `x-amz-account-id` names another account; a public policy Block Public Access blocks | `Access Denied` |
| `NoSuchPublicAccessBlockConfiguration` | 404 | GetPublicAccessBlock with none set | substrate's own |
| `NoSuchAccessPoint` | 404 | an access point the account does not have | `The specified accesspoint does not exist` (observed) |
| `AccessPointAlreadyOwnedByYou` | 409 | CreateAccessPoint of an existing name | `Your previous request to create the named accesspoint succeeded and you already own it.` (observed) |
| `NoSuchAccessPointPolicy` | 404 | a policy read with none set | substrate's own |
| `MalformedXML` | 400 | a body that does not parse, or lacks a required member | S3's |
| `MalformedPolicy` | 400 | a policy that is not JSON | substrate's own |

The two observed messages are as real S3 Control returns them, reported against Terraform and
other emulators; AWS's API reference publishes neither.

## CloudFormation resource types

| Type | Ref | Notes |
|------|-----|-------|
| AWS::S3::AccessPoint | the access point name | `Fn::GetAtt` `Arn`, `Alias`, `Name` and `NetworkOrigin`. A template naming none gets a generated lowercase name of at most 50 characters. `Policy` and `Tags` update in place; `Bucket`, `BucketAccountId`, `Name` and `VpcConfiguration` are replacements. So is `PublicAccessBlockConfiguration`, which the page calls No interruption: S3 Control has no operation that changes it after the access point is created. The delete is DeleteAccessPoint |

CloudFormation has no resource type for the account-level Block Public Access configuration.

## Cost

S3 Control requests are not priced; every operation records a cost of 0.
