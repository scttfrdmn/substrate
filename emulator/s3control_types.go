package emulator

import (
	"encoding/xml"
	"time"
)

// S3AccessPoint is one access point S3 Control's CreateAccessPoint created (#1717), stored at
// access_point:{account}/{region}/{name} in the s3control namespace. Names are "unique within a
// single AWS account and AWS Region" (S3 User Guide, Naming rules for access points), which the
// key makes true here.
type S3AccessPoint struct {
	// Name is the access point's name.
	Name string `json:"name"`

	// Bucket is the bucket the access point is attached to.
	Bucket string `json:"bucket"`

	// BucketAccountID is the account that owns Bucket.
	BucketAccountID string `json:"bucket_account_id"`

	// AccountID is the account that owns the access point, which its ARN names.
	AccountID string `json:"account_id"`

	// Region is the Region the access point was created in, which its ARN names.
	Region string `json:"region"`

	// Alias is the bucket-name-shaped alias S3 generated for the access point.
	Alias string `json:"alias"`

	// VpcID is the VPC the access point is restricted to, empty for an Internet access point.
	VpcID string `json:"vpc_id,omitempty"`

	// PublicAccessBlock is the access point's own Block Public Access settings, fixed at
	// creation: "You can't change an access point's block public access settings after creating
	// the access point" (S3 User Guide, Blocking public access).
	PublicAccessBlock S3PublicAccessBlockConfiguration `json:"public_access_block"`

	// Policy is the access point policy, empty when none is attached.
	Policy string `json:"policy,omitempty"`

	// Tags are the access point's tags.
	Tags map[string]string `json:"tags,omitempty"`

	// CreationDate is when the access point was created, on the simulated clock.
	CreationDate time.Time `json:"creation_date"`
}

// networkOrigin is "VPC" for an access point with a VPC configuration and "Internet" otherwise:
// "If VpcConfiguration is specified for this access point, then NetworkOrigin is VPC ... Otherwise,
// NetworkOrigin is Internet" (API_control_GetAccessPoint).
func (ap S3AccessPoint) networkOrigin() string {
	if ap.VpcID != "" {
		return "VPC"
	}
	return "Internet"
}

// s3controlPublicAccessBlock is the PublicAccessBlockConfiguration element of the s3control
// model, in the member order its pages show.
type s3controlPublicAccessBlock struct {
	BlockPublicAcls       bool `xml:"BlockPublicAcls"`
	IgnorePublicAcls      bool `xml:"IgnorePublicAcls"`
	BlockPublicPolicy     bool `xml:"BlockPublicPolicy"`
	RestrictPublicBuckets bool `xml:"RestrictPublicBuckets"`
}

// s3controlPABWire renders a stored configuration as its wire element.
func s3controlPABWire(cfg S3PublicAccessBlockConfiguration) s3controlPublicAccessBlock {
	return s3controlPublicAccessBlock{
		BlockPublicAcls:       cfg.BlockPublicAcls,
		IgnorePublicAcls:      cfg.IgnorePublicAcls,
		BlockPublicPolicy:     cfg.BlockPublicPolicy,
		RestrictPublicBuckets: cfg.RestrictPublicBuckets,
	}
}

// s3controlVpcConfiguration is the VpcConfiguration element.
type s3controlVpcConfiguration struct {
	VpcID string `xml:"VpcId"`
}

// s3controlTag is one Tag element of a TagList.
type s3controlTag struct {
	Key   string `xml:"Key"`
	Value string `xml:"Value"`
}

// s3controlEndpointEntry is one entry of the Endpoints map, which the REST-XML protocol renders as
// <entry><key/><value/></entry> since the model names no key or value element.
type s3controlEndpointEntry struct {
	Key   string `xml:"key"`
	Value string `xml:"value"`
}

// s3controlGetAccessPointResult is GetAccessPoint's response body, in the order of its page's
// response syntax.
type s3controlGetAccessPointResult struct {
	XMLName                        xml.Name                   `xml:"GetAccessPointResult"`
	Name                           string                     `xml:"Name"`
	Bucket                         string                     `xml:"Bucket"`
	NetworkOrigin                  string                     `xml:"NetworkOrigin"`
	VpcConfiguration               *s3controlVpcConfiguration `xml:"VpcConfiguration,omitempty"`
	PublicAccessBlockConfiguration s3controlPublicAccessBlock `xml:"PublicAccessBlockConfiguration"`
	CreationDate                   string                     `xml:"CreationDate"`
	Alias                          string                     `xml:"Alias"`
	AccessPointArn                 string                     `xml:"AccessPointArn"`
	Endpoints                      []s3controlEndpointEntry   `xml:"Endpoints>entry"`
	BucketAccountID                string                     `xml:"BucketAccountId"`
}

// s3controlAccessPointSummary is one AccessPoint element of ListAccessPoints.
type s3controlAccessPointSummary struct {
	Name             string                     `xml:"Name"`
	NetworkOrigin    string                     `xml:"NetworkOrigin"`
	VpcConfiguration *s3controlVpcConfiguration `xml:"VpcConfiguration,omitempty"`
	Bucket           string                     `xml:"Bucket"`
	AccessPointArn   string                     `xml:"AccessPointArn"`
	Alias            string                     `xml:"Alias"`
	BucketAccountID  string                     `xml:"BucketAccountId"`
}

// s3controlListAccessPointsResult is ListAccessPoints' response body.
type s3controlListAccessPointsResult struct {
	XMLName         xml.Name                      `xml:"ListAccessPointsResult"`
	AccessPointList []s3controlAccessPointSummary `xml:"AccessPointList>AccessPoint"`
	NextToken       string                        `xml:"NextToken,omitempty"`
}
