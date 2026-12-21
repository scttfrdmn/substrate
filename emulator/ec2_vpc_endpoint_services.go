package emulator

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/xml"
	"net/http"
	"sort"
	"strings"
)

// DescribeVpcEndpointServices and the AWS-service catalog a VPC endpoint is created against
// (#1718).
//
// An endpoint names its service as com.amazonaws.{region}.{service}. Substrate's catalog is the
// AWS services an infrastructure-as-code VPC most often reaches privately — the gateway services
// Amazon S3 and DynamoDB, and the interface services behind ECR image pulls, SSM Session Manager,
// CloudWatch, Secrets Manager, KMS, the messaging services, Lambda, API Gateway and the rest of
// [ec2EndpointServiceCatalog] — with each name as the PrivateLink guide's "AWS services that
// integrate with AWS PrivateLink" lists it. The same catalog serves every Region, with the Region's
// name in each service name and DNS name. A service outside it is refused at CreateVpcEndpoint as
// AWS refuses one that does not exist ([ec2InvalidServiceNameError]); endpoint services a provider
// publishes (com.amazonaws.vpce.{region}.vpce-svc-…) are not modeled.
//
// Amazon S3 and DynamoDB offer both endpoint types, and each type is a ServiceDetail of its own
// under the one name, as AWS reports them, so a caller selecting one names its service-type.
//
// A ServiceDetail reports what AWS's DescribeVpcEndpointServices sample shows for an AWS service:
// owner amazon, acceptanceRequired false, managesVpcEndpoints false, every one of the Region's
// zones, the base endpoint DNS name — {service}.{region}.amazonaws.com for a gateway service, and
// {service}.{region}.vpce.amazonaws.com for an interface one — and, for an interface service with
// one, its private DNS name, verified. The sample's services differ in vpcEndpointPolicySupported;
// substrate reports true for every one, its reading of the services' current endpoint-policy
// support, and supportedIpAddressTypeSet ipv4, the one address family substrate's endpoints carry.
// A service's serviceId is vpce-svc- and seventeen hex characters derived from its Region, name and
// type, so it is the same on every call.

// ec2AWSServiceName is the name an AWS service's endpoint names it by in region.
func ec2AWSServiceName(region, service string) string {
	return "com.amazonaws." + region + "." + service
}

// ec2EndpointServiceSpec is one AWS service in the endpoint catalog.
type ec2EndpointServiceSpec struct {
	// service is the name's suffix, after com.amazonaws.{region}.
	service string

	// gateway and iface report the endpoint types the service offers.
	gateway, iface bool

	// host is the DNS label an interface endpoint's names are built on, before the Region: the
	// service suffix unless the service's DNS names differ from it (ecr.dkr's are dkr.ecr).
	host string

	// privateHost is the host part of the interface service's private DNS name, host unless it
	// differs (ecr.dkr's is the wildcard *.dkr.ecr); "-" for a service with no private DNS name.
	privateHost string
}

// ec2EndpointServiceCatalog is every AWS service a VPC endpoint can be created for, ordered by
// name.
func ec2EndpointServiceCatalog() []ec2EndpointServiceSpec {
	iface := func(service string) ec2EndpointServiceSpec {
		return ec2EndpointServiceSpec{service: service, iface: true}
	}
	return []ec2EndpointServiceSpec{
		iface("application-autoscaling"),
		iface("athena"),
		iface("autoscaling"),
		iface("bedrock-runtime"),
		iface("cloudformation"),
		iface("codebuild"),
		iface("codepipeline"),
		{service: "dynamodb", gateway: true, iface: true, privateHost: "-"},
		iface("ebs"),
		iface("ec2"),
		iface("ec2messages"),
		{service: "ecr.api", iface: true, host: "api.ecr"},
		{service: "ecr.dkr", iface: true, host: "dkr.ecr", privateHost: "*.dkr.ecr"},
		iface("ecs"),
		iface("eks"),
		iface("elasticache"),
		iface("elasticfilesystem"),
		iface("elasticloadbalancing"),
		iface("events"),
		{service: "execute-api", iface: true, privateHost: "*.execute-api"},
		iface("glue"),
		{service: "kinesis-streams", iface: true, host: "kinesis"},
		iface("kms"),
		iface("lambda"),
		iface("logs"),
		iface("monitoring"),
		iface("rds"),
		{service: "s3", gateway: true, iface: true, privateHost: "*.s3"},
		{service: "sagemaker.api", iface: true, host: "api.sagemaker"},
		{service: "sagemaker.runtime", iface: true, host: "runtime.sagemaker"},
		iface("secretsmanager"),
		iface("servicediscovery"),
		iface("sns"),
		iface("sqs"),
		iface("ssm"),
		iface("ssmmessages"),
		iface("states"),
		iface("sts"),
		iface("xray"),
	}
}

// dnsHost is the label an interface endpoint's DNS names are built on.
func (s ec2EndpointServiceSpec) dnsHost() string {
	if s.host != "" {
		return s.host
	}
	return s.service
}

// privateDNSName is the interface service's private DNS name in region, or "" when it has none.
func (s ec2EndpointServiceSpec) privateDNSName(region string) string {
	switch s.privateHost {
	case "-":
		return ""
	case "":
		return s.dnsHost() + "." + region + ".amazonaws.com"
	default:
		return s.privateHost + "." + region + ".amazonaws.com"
	}
}

// types lists the endpoint types the service offers, Gateway first.
func (s ec2EndpointServiceSpec) types() []string {
	var out []string
	if s.gateway {
		out = append(out, ec2VpcEndpointGateway)
	}
	if s.iface {
		out = append(out, ec2VpcEndpointInterface)
	}
	return out
}

// offers reports whether the service offers endpointType.
func (s ec2EndpointServiceSpec) offers(endpointType string) bool {
	return (endpointType == ec2VpcEndpointGateway && s.gateway) || (endpointType == ec2VpcEndpointInterface && s.iface)
}

// baseDNSName is the base endpoint DNS name of the service's endpointType endpoints in region.
func (s ec2EndpointServiceSpec) baseDNSName(region, endpointType string) string {
	if endpointType == ec2VpcEndpointGateway {
		return s.service + "." + region + ".amazonaws.com"
	}
	return s.dnsHost() + "." + region + ".vpce.amazonaws.com"
}

// ec2LookupEndpointService returns the catalog entry serviceName names in region.
func ec2LookupEndpointService(region, serviceName string) (ec2EndpointServiceSpec, bool) {
	suffix, ok := strings.CutPrefix(serviceName, "com.amazonaws."+region+".")
	if !ok {
		return ec2EndpointServiceSpec{}, false
	}
	for _, s := range ec2EndpointServiceCatalog() {
		if s.service == suffix {
			return s, true
		}
	}
	return ec2EndpointServiceSpec{}, false
}

// ec2InvalidServiceNameError refuses a service name the catalog does not hold: InvalidServiceName,
// the client-error table's "The name of the service is not valid.", with EC2's observed message,
// "The Vpc Endpoint Service '…' does not exist" (Stack Overflow questions 58699697 and 75624925).
func ec2InvalidServiceNameError(serviceName string) *AWSError {
	return &AWSError{
		Code:       "InvalidServiceName",
		Message:    "The Vpc Endpoint Service '" + serviceName + "' does not exist",
		HTTPStatus: http.StatusBadRequest,
	}
}

// ec2EndpointTypeMismatchError refuses an endpoint type the service does not offer, with EC2's
// observed answer, InvalidParameter "Endpoint type (Gateway) does not match available service
// types ([Interface])." (hashicorp/terraform-provider-aws#12551, hashicorp/terraform#24478).
func ec2EndpointTypeMismatchError(endpointType string, offered []string) *AWSError {
	return &AWSError{
		Code: "InvalidParameter",
		Message: "Endpoint type (" + endpointType + ") does not match available service types ([" +
			strings.Join(offered, ", ") + "]).",
		HTTPStatus: http.StatusBadRequest,
	}
}

// ec2EndpointServiceID derives a service's serviceId.
func ec2EndpointServiceID(region, serviceName, endpointType string) string {
	sum := sha256.Sum256([]byte("vpce-svc/" + region + "/" + serviceName + "/" + endpointType))
	return "vpce-svc-" + hex.EncodeToString(sum[:9])[:17]
}

// ec2ServiceDetail is one catalog service of one endpoint type in a Region.
type ec2ServiceDetail struct {
	spec         ec2EndpointServiceSpec
	name         string
	endpointType string
}

// ec2ServiceTypeItem renders a ServiceTypeDetail.
type ec2ServiceTypeItem struct {
	// ServiceType is Gateway or Interface.
	ServiceType string `xml:"serviceType"`
}

// ec2PrivateDNSDetailsItem renders a PrivateDnsDetails.
type ec2PrivateDNSDetailsItem struct {
	// PrivateDNSName is the private DNS name.
	PrivateDNSName string `xml:"privateDnsName"`
}

// ec2ServiceDetailItem renders a ServiceDetail, in the member order AWS's
// DescribeVpcEndpointServices sample shows.
type ec2ServiceDetailItem struct {
	Owner                      string                     `xml:"owner"`
	ServiceType                []ec2ServiceTypeItem       `xml:"serviceType>item"`
	BaseEndpointDNSNames       []string                   `xml:"baseEndpointDnsNameSet>item"`
	AcceptanceRequired         bool                       `xml:"acceptanceRequired"`
	PrivateDNSName             string                     `xml:"privateDnsName,omitempty"`
	PrivateDNSNames            []ec2PrivateDNSDetailsItem `xml:"privateDnsNameSet>item,omitempty"`
	PrivateDNSNameVerification string                     `xml:"privateDnsNameVerificationState,omitempty"`
	AvailabilityZones          []string                   `xml:"availabilityZoneSet>item"`
	AvailabilityZoneIDs        []string                   `xml:"availabilityZoneIdSet>item"`
	ServiceName                string                     `xml:"serviceName"`
	ServiceID                  string                     `xml:"serviceId"`
	ServiceRegion              string                     `xml:"serviceRegion"`
	VpcEndpointPolicySupported bool                       `xml:"vpcEndpointPolicySupported"`
	ManagesVpcEndpoints        bool                       `xml:"managesVpcEndpoints"`
	SupportedIPAddressTypes    []string                   `xml:"supportedIpAddressTypeSet>item"`
}

// ec2ServiceDetailXML renders d in region.
func ec2ServiceDetailXML(region string, d ec2ServiceDetail) ec2ServiceDetailItem {
	item := ec2ServiceDetailItem{
		Owner:                      "amazon",
		ServiceType:                []ec2ServiceTypeItem{{ServiceType: d.endpointType}},
		BaseEndpointDNSNames:       []string{d.spec.baseDNSName(region, d.endpointType)},
		ServiceName:                d.name,
		ServiceID:                  ec2EndpointServiceID(region, d.name, d.endpointType),
		ServiceRegion:              region,
		VpcEndpointPolicySupported: true,
		SupportedIPAddressTypes:    []string{"ipv4"},
	}
	for _, z := range ec2SeededZones(region) {
		item.AvailabilityZones = append(item.AvailabilityZones, z.ZoneName)
		item.AvailabilityZoneIDs = append(item.AvailabilityZoneIDs, z.ZoneID)
	}
	if d.endpointType == ec2VpcEndpointInterface {
		if name := d.spec.privateDNSName(region); name != "" {
			item.PrivateDNSName = name
			item.PrivateDNSNames = []ec2PrivateDNSDetailsItem{{PrivateDNSName: name}}
			item.PrivateDNSNameVerification = "verified"
		}
	}
	return item
}

// ec2EndpointServiceFilterSpec is DescribeVpcEndpointServices' filter set, from
// https://docs.aws.amazon.com/AWSEC2/latest/APIReference/API_DescribeVpcEndpointServices.html.
// Every documented name is evaluated; an AWS service carries no tags, so a tag filter selects
// nothing.
func ec2EndpointServiceFilterSpec() ec2FilterSpec {
	return ec2FilterSpec{
		tagValueFilter: true,
		evaluated: []string{
			"owner", "service-name", "service-region", "service-type", "supported-ip-address-types", "tag-key",
		},
	}
}

// ec2ServiceDetailMatches evaluates one DescribeVpcEndpointServices filter.
func ec2ServiceDetailMatches(region string, d ec2ServiceDetail, name string, values []string) bool {
	if matched, isTag := ec2TagFilterMatch(nil, name, values); isTag {
		return matched
	}
	switch name {
	case "owner":
		return ec2FilterAccepts(values, "amazon")
	case "service-name":
		return ec2FilterAccepts(values, d.name)
	case "service-region":
		return ec2FilterAccepts(values, region)
	case "service-type":
		return ec2FilterAccepts(values, d.endpointType)
	case "supported-ip-address-types":
		return ec2FilterAccepts(values, "ipv4")
	default:
		return true
	}
}

// ec2ClampedMaxResults reads the MaxResults of a page publishing "If the value is greater than
// 1,000, we return only 1,000 items": a value above that is answered with 1000 items rather than
// refused, and the floor, which the page does not publish, is [ec2MinUnpublishedMaxResults].
func ec2ClampedMaxResults(params map[string]string) (int, *AWSError) {
	n, awsErr := ec2MaxResults(params, ec2MinUnpublishedMaxResults, ec2NoMaxResultsCeiling)
	if awsErr != nil {
		return 0, awsErr
	}
	return min(n, ec2MaxPublishedMaxResults1000), nil
}

// describeVpcEndpointServices handles DescribeVpcEndpointServices: the catalog's services in the
// Region, narrowed by ServiceName.N, ServiceRegion.N and Filter.N, ordered by name and then type,
// one page at a time. serviceNameSet names the services the page's details describe, each once.
//
// A ServiceName.N naming no service is InvalidServiceName ([ec2InvalidServiceNameError]), which
// the Terraform AWS provider's data.aws_vpc_endpoint_service reads as not found. Only the
// request's own Region holds services, so a ServiceRegion.N naming others narrows the answer to
// nothing.
func (p *EC2Plugin) describeVpcEndpointServices(reqCtx *RequestContext, req *AWSRequest) (*AWSResponse, error) {
	maxResults, awsErr := ec2ClampedMaxResults(req.Params)
	if awsErr != nil {
		return nil, awsErr
	}
	offset, awsErr := ec2NextTokenOffset(req.Params)
	if awsErr != nil {
		return nil, awsErr
	}
	if err := ec2EndpointServiceFilterSpec().check(req.Params); err != nil {
		return nil, err
	}
	region := reqCtx.Region
	names := extractIndexedParams(req.Params, "ServiceName")
	for _, name := range names {
		if _, ok := ec2LookupEndpointService(region, name); !ok {
			return nil, ec2InvalidServiceNameError(name)
		}
	}
	regions := extractIndexedParams(req.Params, "ServiceRegion")
	filters := extractEC2Filters(req.Params)
	var details []ec2ServiceDetail
	if len(regions) == 0 || containsStr(regions, region) {
		for _, spec := range ec2EndpointServiceCatalog() {
			name := ec2AWSServiceName(region, spec.service)
			if len(names) > 0 && !containsStr(names, name) {
				continue
			}
			for _, endpointType := range spec.types() {
				d := ec2ServiceDetail{spec: spec, name: name, endpointType: endpointType}
				selected := true
				for filter, values := range filters {
					if !ec2ServiceDetailMatches(region, d, filter, values) {
						selected = false
						break
					}
				}
				if selected {
					details = append(details, d)
				}
			}
		}
	}
	sort.SliceStable(details, func(i, j int) bool { return details[i].name < details[j].name })
	page, next := ec2Page(details, offset, maxResults)
	type response struct {
		XMLName        xml.Name               `xml:"DescribeVpcEndpointServicesResponse"`
		XMLNS          string                 `xml:"xmlns,attr"`
		ServiceNames   []string               `xml:"serviceNameSet>item"`
		ServiceDetails []ec2ServiceDetailItem `xml:"serviceDetailSet>item"`
		NextToken      string                 `xml:"nextToken,omitempty"`
	}
	resp := response{XMLNS: ec2XMLNS, NextToken: next}
	for _, d := range page {
		if len(resp.ServiceNames) == 0 || resp.ServiceNames[len(resp.ServiceNames)-1] != d.name {
			resp.ServiceNames = append(resp.ServiceNames, d.name)
		}
		resp.ServiceDetails = append(resp.ServiceDetails, ec2ServiceDetailXML(region, d))
	}
	return ec2XMLResponse(http.StatusOK, resp)
}
