package emulator_test

import (
	"bytes"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/scttfrdmn/substrate/emulator"
)

// VPC peering connections (#1719): a requester and an accepter that may be in different accounts
// and Regions, each seeing the connection in its own scope.

// The two accounts the cross-account tests sign as.
const (
	pcxAccountA = "111122223333"
	pcxAccountB = "444455556666"
)

// pcxEpoch is the simulated time every peering test starts at.
var pcxEpoch = time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)

// pcxSide is one account in one Region of a test server, signing its requests as that account.
type pcxSide struct {
	srv             *emulator.TestServer
	account, region string
}

// newPcxServer starts a server holding pcxAccountA and pcxAccountB, its clock frozen at pcxEpoch.
func newPcxServer(t *testing.T) *emulator.TestServer {
	t.Helper()
	srv := emulator.StartTestServer(t, emulator.WithAccounts(pcxAccountA, pcxAccountB))
	srv.SetTime(pcxEpoch)
	srv.SetScale(0)
	return srv
}

// as returns the side signing as account in region.
func pcxAs(srv *emulator.TestServer, account, region string) pcxSide {
	return pcxSide{srv: srv, account: account, region: region}
}

// call sends one EC2 action and returns the status and body.
func (s pcxSide) call(t *testing.T, params map[string]string) (int, []byte) {
	t.Helper()
	form := url.Values{"Version": {"2016-11-15"}}
	for k, v := range params {
		form.Set(k, v)
	}
	body := []byte(form.Encode())
	req, err := http.NewRequest(http.MethodPost, s.srv.URL+"/", bytes.NewReader(body))
	require.NoError(t, err)
	req.Host = "ec2." + s.region + ".amazonaws.com"
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	if creds, ok := s.srv.CredentialsFor(s.account); ok {
		signAs(req, creds, "ec2", s.region, body)
	}
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer resp.Body.Close() //nolint:errcheck
	got, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	return resp.StatusCode, got
}

// try sends params and returns the status, for a goroutine, which may not fail the test.
func (s pcxSide) try(params map[string]string) (int, error) {
	form := url.Values{"Version": {"2016-11-15"}}
	for k, v := range params {
		form.Set(k, v)
	}
	body := []byte(form.Encode())
	req, err := http.NewRequest(http.MethodPost, s.srv.URL+"/", bytes.NewReader(body))
	if err != nil {
		return 0, err
	}
	req.Host = "ec2." + s.region + ".amazonaws.com"
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	if creds, ok := s.srv.CredentialsFor(s.account); ok {
		signAs(req, creds, "ec2", s.region, body)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close() //nolint:errcheck
	if _, err := io.Copy(io.Discard, resp.Body); err != nil {
		return 0, err
	}
	return resp.StatusCode, nil
}

// ok sends params, requires a 200 and decodes the body into v when v is not nil.
func (s pcxSide) ok(t *testing.T, params map[string]string, v any) []byte {
	t.Helper()
	status, body := s.call(t, params)
	require.Equal(t, http.StatusOK, status, "%v: %s", params, body)
	if v != nil {
		require.NoError(t, xml.Unmarshal(body, v))
	}
	return body
}

// refuse sends params, requires a 400 carrying code and returns the message.
func (s pcxSide) refuse(t *testing.T, params map[string]string, code string) string {
	t.Helper()
	status, body := s.call(t, params)
	var doc struct {
		Code    string `xml:"Errors>Error>Code"`
		Message string `xml:"Errors>Error>Message"`
	}
	require.NoError(t, xml.Unmarshal(body, &doc), string(body))
	require.Equal(t, http.StatusBadRequest, status, "%v: %s", params, body)
	require.Equal(t, code, doc.Code, "%v: %s", params, doc.Message)
	return doc.Message
}

// vpc creates a VPC in cidr and returns its ID.
func (s pcxSide) vpc(t *testing.T, cidr string) string {
	t.Helper()
	var doc struct {
		ID string `xml:"vpc>vpcId"`
	}
	s.ok(t, map[string]string{"Action": "CreateVpc", "CidrBlock": cidr}, &doc)
	require.NotEmpty(t, doc.ID)
	return doc.ID
}

// pcxVpcInfo is a decoded VpcPeeringConnectionVpcInfo.
type pcxVpcInfo struct {
	OwnerID    string   `xml:"ownerId"`
	VpcID      string   `xml:"vpcId"`
	CidrBlock  string   `xml:"cidrBlock"`
	CidrBlocks []string `xml:"cidrBlockSet>item>cidrBlock"`
	Region     string   `xml:"region"`
	Options    *struct {
		DNS       bool   `xml:"allowDnsResolutionFromRemoteVpc"`
		Multipath bool   `xml:"allowMultipathResilience"`
		Mode      string `xml:"multipathResilienceMode"`
	} `xml:"peeringOptions"`
}

// pcxDoc is a decoded VpcPeeringConnection.
type pcxDoc struct {
	ID        string     `xml:"vpcPeeringConnectionId"`
	Requester pcxVpcInfo `xml:"requesterVpcInfo"`
	Accepter  pcxVpcInfo `xml:"accepterVpcInfo"`
	Status    struct {
		Code    string `xml:"code"`
		Message string `xml:"message"`
	} `xml:"status"`
	ExpirationTime string `xml:"expirationTime"`
	Tags           []struct {
		Key   string `xml:"key"`
		Value string `xml:"value"`
	} `xml:"tagSet>item"`
	Multipath string `xml:"multipathResilienceStatus"`
}

// create requests a connection with params added to VpcId and PeerVpcId.
func (s pcxSide) create(t *testing.T, vpcID, peerVpcID string, params map[string]string) pcxDoc {
	t.Helper()
	all := map[string]string{"Action": "CreateVpcPeeringConnection", "VpcId": vpcID, "PeerVpcId": peerVpcID}
	for k, v := range params {
		all[k] = v
	}
	var doc struct {
		Conn pcxDoc `xml:"vpcPeeringConnection"`
	}
	s.ok(t, all, &doc)
	require.True(t, strings.HasPrefix(doc.Conn.ID, "pcx-"), doc.Conn.ID)
	return doc.Conn
}

// describe answers DescribeVpcPeeringConnections with params.
func (s pcxSide) describe(t *testing.T, params map[string]string) []pcxDoc {
	t.Helper()
	all := map[string]string{"Action": "DescribeVpcPeeringConnections"}
	for k, v := range params {
		all[k] = v
	}
	var doc struct {
		Items []pcxDoc `xml:"vpcPeeringConnectionSet>item"`
	}
	s.ok(t, all, &doc)
	return doc.Items
}

// one describes the connection id names, requiring it to be listed.
func (s pcxSide) one(t *testing.T, id string) pcxDoc {
	t.Helper()
	items := s.describe(t, map[string]string{"VpcPeeringConnectionId.1": id})
	require.Len(t, items, 1)
	return items[0]
}

// sees reports whether a describe of every connection lists id.
func (s pcxSide) sees(t *testing.T, id string) bool {
	t.Helper()
	for _, c := range s.describe(t, nil) {
		if c.ID == id {
			return true
		}
	}
	return false
}

// ec2CreatePeeringID requests a connection within the default account and Region from vpcID to a
// new VPC in peerCIDR, and returns its ID, for a test that needs a route target to exist.
func ec2CreatePeeringID(t *testing.T, ts *httptest.Server, vpcID, peerCIDR string) string {
	t.Helper()
	var doc struct {
		ID string `xml:"vpcPeeringConnection>vpcPeeringConnectionId"`
	}
	ec2FleetXML(t, ts, map[string]string{
		"Action": "CreateVpcPeeringConnection", "VpcId": vpcID, "PeerVpcId": ec2CreateVPC(t, ts, peerCIDR),
	}, &doc)
	require.True(t, strings.HasPrefix(doc.ID, "pcx-"), doc.ID)
	return doc.ID
}

// act sends an operation that names a connection by VpcPeeringConnectionId.
func pcxAct(action, id string) map[string]string {
	return map[string]string{"Action": action, "VpcPeeringConnectionId": id}
}

// TestEC2_VpcPeering_SameAccountLifecycle pins a connection within one account and Region:
// requested pending-acceptance, accepted, its options modified, routed to, deleted and hidden.
func TestEC2_VpcPeering_SameAccountLifecycle(t *testing.T) {
	t.Parallel()
	srv := newPcxServer(t)
	a := pcxAs(srv, pcxAccountA, "us-east-1")
	vpc1, vpc2 := a.vpc(t, "10.1.0.0/16"), a.vpc(t, "10.2.0.0/16")

	created := a.create(t, vpc1, vpc2, map[string]string{
		"TagSpecification.1.ResourceType": "vpc-peering-connection",
		"TagSpecification.1.Tag.1.Key":    "Name", "TagSpecification.1.Tag.1.Value": "pair",
	})
	assert.Equal(t, "pending-acceptance", created.Status.Code)
	assert.Equal(t, "Pending Acceptance by "+pcxAccountA, created.Status.Message)
	assert.Equal(t, pcxEpoch.Add(7*24*time.Hour).Format("2006-01-02T15:04:05.000Z"), created.ExpirationTime)
	assert.Equal(t, pcxVpcInfo{OwnerID: pcxAccountA, VpcID: vpc1, CidrBlock: "10.1.0.0/16", CidrBlocks: []string{"10.1.0.0/16"},
		Region: "us-east-1", Options: created.Requester.Options}, created.Requester)
	require.NotNil(t, created.Requester.Options, "the requester's own side renders its options")
	assert.Empty(t, created.Accepter.CidrBlock, "the accepter's block is rendered once accepted")
	assert.Nil(t, created.Accepter.Options)
	assert.Equal(t, "us-east-1", created.Accepter.Region)
	assert.Empty(t, created.Multipath, "multipathResilienceStatus is for an inter-Region connection")
	require.Len(t, created.Tags, 1)
	assert.Equal(t, "pair", created.Tags[0].Value)

	var accepted struct {
		Conn pcxDoc `xml:"vpcPeeringConnection"`
	}
	a.ok(t, pcxAct("AcceptVpcPeeringConnection", created.ID), &accepted)
	assert.Equal(t, "active", accepted.Conn.Status.Code)
	assert.Equal(t, "Active", accepted.Conn.Status.Message)
	assert.Equal(t, "10.2.0.0/16", accepted.Conn.Accepter.CidrBlock)
	require.NotNil(t, accepted.Conn.Accepter.Options, "one account and Region owns both sides")
	assert.Empty(t, accepted.Conn.ExpirationTime, "an accepted connection does not expire")

	// DNS resolution needs DNS hostnames on both VPCs.
	modify := map[string]string{
		"Action": "ModifyVpcPeeringConnectionOptions", "VpcPeeringConnectionId": created.ID,
		"RequesterPeeringConnectionOptions.AllowDnsResolutionFromRemoteVpc": "true",
	}
	assert.Equal(t, "To enable DNS hostname resolution for the VPC peering connection, DNS hostname support must be enabled for the VPCs.",
		a.refuse(t, modify, "InvalidVpcPeeringConnectionState.DnsHostnamesDisabled"))
	for _, id := range []string{vpc1, vpc2} {
		a.ok(t, map[string]string{"Action": "ModifyVpcAttribute", "VpcId": id, "EnableDnsHostnames.Value": "true"}, nil)
	}
	body := a.ok(t, modify, nil)
	assert.Contains(t, string(body), "<requesterPeeringConnectionOptions><allowDnsResolutionFromRemoteVpc>true</allowDnsResolutionFromRemoteVpc></requesterPeeringConnectionOptions>",
		"the response echoes the members the request set")
	assert.NotContains(t, string(body), "accepterPeeringConnectionOptions")
	assert.True(t, a.one(t, created.ID).Requester.Options.DNS)
	assert.False(t, a.one(t, created.ID).Accepter.Options.DNS)

	// A route to the connection is active.
	rtb := ec2MainRouteOf(t, a, vpc1)
	a.ok(t, map[string]string{"Action": "CreateRoute", "RouteTableId": rtb, "DestinationCidrBlock": "10.2.0.0/16",
		"VpcPeeringConnectionId": created.ID}, nil)
	assert.Contains(t, string(a.ok(t, map[string]string{"Action": "DescribeRouteTables", "RouteTableId.1": rtb}, nil)),
		"<vpcPeeringConnectionId>"+created.ID+"</vpcPeeringConnectionId><state>active</state>")

	var deleted struct {
		Return bool `xml:"return"`
	}
	a.ok(t, pcxAct("DeleteVpcPeeringConnection", created.ID), &deleted)
	assert.True(t, deleted.Return)
	gone := a.one(t, created.ID)
	assert.Equal(t, "deleted", gone.Status.Code)
	assert.Equal(t, "Deleted by "+pcxAccountA, gone.Status.Message)
	assert.Contains(t, a.refuse(t, pcxAct("DeleteVpcPeeringConnection", created.ID), "InvalidStateTransition"),
		"attempted to transition from deleted to deleting")

	// A deleted connection within one account is visible for 2 hours.
	srv.AdvanceTime(2*time.Hour - time.Minute)
	assert.True(t, a.sees(t, created.ID))
	srv.AdvanceTime(time.Minute)
	assert.False(t, a.sees(t, created.ID))
	assert.Equal(t, "The vpcPeeringConnection ID '"+created.ID+"' does not exist",
		a.refuse(t, pcxAct("DeleteVpcPeeringConnection", created.ID), "InvalidVpcPeeringConnectionID.NotFound"))
}

// ec2MainRouteOf returns vpcID's main route table as side s sees it.
func ec2MainRouteOf(t *testing.T, s pcxSide, vpcID string) string {
	t.Helper()
	var doc struct {
		IDs []string `xml:"routeTableSet>item>routeTableId"`
	}
	s.ok(t, map[string]string{
		"Action":        "DescribeRouteTables",
		"Filter.1.Name": "vpc-id", "Filter.1.Value.1": vpcID,
		"Filter.2.Name": "association.main", "Filter.2.Value.1": "true",
	}, &doc)
	require.Len(t, doc.IDs, 1)
	return doc.IDs[0]
}

// TestEC2_VpcPeering_CrossAccountAndRegion pins a connection from account A in us-east-1 to
// account B in us-west-2: who sees it where, who may accept, per-side tags and options, and
// the delete's visibility to each party.
func TestEC2_VpcPeering_CrossAccountAndRegion(t *testing.T) {
	t.Parallel()
	srv := newPcxServer(t)
	a, b := pcxAs(srv, pcxAccountA, "us-east-1"), pcxAs(srv, pcxAccountB, "us-west-2")
	bEast := pcxAs(srv, pcxAccountB, "us-east-1")
	vpcA, vpcB := a.vpc(t, "10.10.0.0/16"), b.vpc(t, "10.20.0.0/16")

	created := a.create(t, vpcA, vpcB, map[string]string{
		"PeerOwnerId": pcxAccountB, "PeerRegion": "us-west-2",
		"TagSpecification.1.ResourceType": "vpc-peering-connection",
		"TagSpecification.1.Tag.1.Key":    "side", "TagSpecification.1.Tag.1.Value": "requester",
	})
	assert.Equal(t, "Pending Acceptance by "+pcxAccountB, created.Status.Message)
	assert.Equal(t, pcxAccountB, created.Accepter.OwnerID)
	assert.Equal(t, "us-west-2", created.Accepter.Region)
	assert.Equal(t, "disabled", created.Multipath)

	// The accepter sees it in its own Region, without the requester's tags or options.
	seen := b.one(t, created.ID)
	assert.Equal(t, "pending-acceptance", seen.Status.Code)
	assert.Empty(t, seen.Tags, "tags apply only in the account and Region they are created in")
	assert.Nil(t, seen.Requester.Options)
	assert.Equal(t, "10.10.0.0/16", seen.Requester.CidrBlock)
	assert.False(t, bEast.sees(t, created.ID), "the accepter's account sees it only in the accepter's Region")

	assert.Equal(t, "User "+pcxAccountA+" cannot accept peering "+created.ID,
		a.refuse(t, pcxAct("AcceptVpcPeeringConnection", created.ID), "OperationNotPermitted"))
	a.refuse(t, pcxAct("RejectVpcPeeringConnection", created.ID), "OperationNotPermitted")
	b.refuse(t, pcxAct("DeleteVpcPeeringConnection", created.ID), "OperationNotPermitted")
	bEast.refuse(t, pcxAct("AcceptVpcPeeringConnection", created.ID), "InvalidVpcPeeringConnectionID.NotFound")

	b.ok(t, pcxAct("AcceptVpcPeeringConnection", created.ID), nil)
	activeA := a.one(t, created.ID)
	assert.Equal(t, "active", activeA.Status.Code)
	assert.Equal(t, "10.20.0.0/16", activeA.Accepter.CidrBlock)
	assert.Nil(t, activeA.Accepter.Options, "the requester does not see the accepter's options")
	require.Len(t, activeA.Tags, 1)

	// Each side tags its own copy.
	b.ok(t, map[string]string{"Action": "CreateTags", "ResourceId.1": created.ID, "Tag.1.Key": "side", "Tag.1.Value": "accepter"}, nil)
	assert.Equal(t, "accepter", b.one(t, created.ID).Tags[0].Value)
	assert.Equal(t, "requester", a.one(t, created.ID).Tags[0].Value)
	assert.Contains(t, string(b.ok(t, map[string]string{"Action": "DescribeTags", "Filter.1.Name": "resource-type",
		"Filter.1.Value.1": "vpc-peering-connection"}, nil)), "<value>accepter</value>")

	// Each owner modifies its own side, in its own Region.
	a.refuse(t, map[string]string{"Action": "ModifyVpcPeeringConnectionOptions", "VpcPeeringConnectionId": created.ID,
		"AccepterPeeringConnectionOptions.AllowMultipathResilience": "true"}, "OperationNotPermitted")
	b.ok(t, map[string]string{"Action": "ModifyVpcPeeringConnectionOptions", "VpcPeeringConnectionId": created.ID,
		"AccepterPeeringConnectionOptions.AllowMultipathResilience": "true"}, nil)
	assert.Equal(t, "pending", a.one(t, created.ID).Multipath, "one side allows multipath resilience")
	accepterOpts := b.one(t, created.ID).Accepter.Options
	require.NotNil(t, accepterOpts)
	assert.Equal(t, "always-on", accepterOpts.Mode, "the default mode")

	// The accepter deletes it: 2 hours visible to it, 2 days to the other party.
	b.ok(t, pcxAct("DeleteVpcPeeringConnection", created.ID), nil)
	assert.Equal(t, "Deleted by "+pcxAccountB, a.one(t, created.ID).Status.Message)
	srv.AdvanceTime(3 * time.Hour)
	assert.False(t, b.sees(t, created.ID))
	assert.True(t, a.sees(t, created.ID))
	srv.AdvanceTime(2 * 24 * time.Hour)
	assert.False(t, a.sees(t, created.ID))
}

// TestEC2_VpcPeering_RejectAndExpiry pins a rejected request's visibility, an expired one's, and
// the state transitions each refuses.
func TestEC2_VpcPeering_RejectAndExpiry(t *testing.T) {
	t.Parallel()
	t.Run("rejected", func(t *testing.T) {
		t.Parallel()
		srv := newPcxServer(t)
		a, b := pcxAs(srv, pcxAccountA, "us-east-1"), pcxAs(srv, pcxAccountB, "us-east-1")
		created := a.create(t, a.vpc(t, "10.30.0.0/16"), b.vpc(t, "10.31.0.0/16"), map[string]string{"PeerOwnerId": pcxAccountB})
		var rejected struct {
			Return bool `xml:"return"`
		}
		b.ok(t, pcxAct("RejectVpcPeeringConnection", created.ID), &rejected)
		assert.True(t, rejected.Return)
		got := a.one(t, created.ID)
		assert.Equal(t, "rejected", got.Status.Code)
		assert.Equal(t, "Rejected by "+pcxAccountB, got.Status.Message)
		assert.Empty(t, got.ExpirationTime)
		assert.Contains(t, a.refuse(t, pcxAct("DeleteVpcPeeringConnection", created.ID), "InvalidStateTransition"),
			"from rejected to deleting")
		assert.Contains(t, b.refuse(t, pcxAct("AcceptVpcPeeringConnection", created.ID), "InvalidStateTransition"),
			"from rejected to provisioning")
		assert.Contains(t, b.refuse(t, pcxAct("RejectVpcPeeringConnection", created.ID), "InvalidStateTransition"),
			"from rejected to rejected")
		srv.AdvanceTime(3 * time.Hour)
		assert.False(t, b.sees(t, created.ID), "the accepter sees a rejection for 2 hours")
		assert.True(t, a.sees(t, created.ID), "the requester sees it for 2 days")
		srv.AdvanceTime(2 * 24 * time.Hour)
		assert.False(t, a.sees(t, created.ID))
	})
	t.Run("expired", func(t *testing.T) {
		t.Parallel()
		srv := newPcxServer(t)
		a, b := pcxAs(srv, pcxAccountA, "us-east-1"), pcxAs(srv, pcxAccountB, "us-east-1")
		created := a.create(t, a.vpc(t, "10.32.0.0/16"), b.vpc(t, "10.33.0.0/16"), map[string]string{"PeerOwnerId": pcxAccountB})
		srv.AdvanceTime(7*24*time.Hour - time.Second)
		assert.Equal(t, "pending-acceptance", b.one(t, created.ID).Status.Code)
		srv.AdvanceTime(time.Second)
		got := b.one(t, created.ID)
		assert.Equal(t, "expired", got.Status.Code)
		assert.Equal(t, "Expired", got.Status.Message)
		assert.Equal(t, created.ExpirationTime, got.ExpirationTime)
		assert.Contains(t, b.refuse(t, pcxAct("AcceptVpcPeeringConnection", created.ID), "InvalidStateTransition"),
			"from expired to provisioning")
		a.refuse(t, pcxAct("DeleteVpcPeeringConnection", created.ID), "InvalidStateTransition")
		// An expired request no longer holds the pair: a new one may be made.
		a.create(t, created.Requester.VpcID, created.Accepter.VpcID, map[string]string{"PeerOwnerId": pcxAccountB})
		srv.AdvanceTime(2*24*time.Hour - time.Second)
		assert.True(t, a.sees(t, created.ID))
		srv.AdvanceTime(time.Second)
		assert.False(t, a.sees(t, created.ID), "an expired connection is visible for 2 days")
		assert.False(t, b.sees(t, created.ID))
	})
}

// TestEC2_VpcPeering_CreateRefusalsAndFailures pins CreateVpcPeeringConnection's refusals, and the
// failed connection an overlapping or absent accepter VPC makes.
func TestEC2_VpcPeering_CreateRefusalsAndFailures(t *testing.T) {
	t.Parallel()
	srv := newPcxServer(t)
	a, b := pcxAs(srv, pcxAccountA, "us-east-1"), pcxAs(srv, pcxAccountB, "us-east-1")
	vpc1, vpc2 := a.vpc(t, "10.40.0.0/16"), a.vpc(t, "10.41.0.0/16")
	overlap := b.vpc(t, "10.40.128.0/17")

	refusals := []struct {
		name   string
		params map[string]string
		code   string
	}{
		{"no VpcId", map[string]string{"PeerVpcId": vpc2}, "MissingParameter"},
		{"no PeerVpcId", map[string]string{"VpcId": vpc1}, "MissingParameter"},
		{"unknown VpcId", map[string]string{"VpcId": "vpc-0000000000000dead", "PeerVpcId": vpc2}, "InvalidVpcID.NotFound"},
		{"malformed VpcId", map[string]string{"VpcId": "bogus", "PeerVpcId": vpc2}, "InvalidVpcID.Malformed"},
		{"reserved tag", map[string]string{"VpcId": vpc1, "PeerVpcId": vpc2, "TagSpecification.1.ResourceType": "vpc-peering-connection",
			"TagSpecification.1.Tag.1.Key": "aws:x", "TagSpecification.1.Tag.1.Value": "y"}, "InvalidParameterValue"},
		{"bad multipath mode", map[string]string{"VpcId": vpc1, "PeerVpcId": vpc2,
			"RequesterPeeringConnectionOptions.AllowMultipathResilience": "true",
			"RequesterPeeringConnectionOptions.MultipathResilienceMode":  "sometimes"}, "InvalidParameterValue"},
		{"mode without multipath", map[string]string{"VpcId": vpc1, "PeerVpcId": vpc2,
			"RequesterPeeringConnectionOptions.MultipathResilienceMode": "always-on"}, "InvalidParameterValue"},
	}
	for _, tc := range refusals {
		params := map[string]string{"Action": "CreateVpcPeeringConnection"}
		for k, v := range tc.params {
			params[k] = v
		}
		a.refuse(t, params, tc.code)
	}

	// A pair already joined, either way round, is refused.
	first := a.create(t, vpc1, vpc2, nil)
	for _, pair := range [][2]string{{vpc1, vpc2}, {vpc2, vpc1}} {
		assert.Equal(t, "A VPC peering connection between the VPCs already exists.", a.refuse(t, map[string]string{
			"Action": "CreateVpcPeeringConnection", "VpcId": pair[0], "PeerVpcId": pair[1]}, "VpcPeeringConnectionAlreadyExists"))
	}
	a.ok(t, pcxAct("DeleteVpcPeeringConnection", first.ID), nil)
	a.create(t, vpc2, vpc1, nil)

	for _, tc := range []struct {
		name, peer string
	}{
		{"overlapping CIDR", overlap},
		{"absent accepter VPC", "vpc-0000000000000beef"},
	} {
		failed := a.create(t, vpc1, tc.peer, map[string]string{"PeerOwnerId": pcxAccountB})
		assert.Equal(t, "failed", failed.Status.Code, tc.name)
		assert.Equal(t, "Failed due to incorrect VPC-ID, Account ID, or overlapping CIDR range", failed.Status.Message, tc.name)
		assert.Empty(t, failed.ExpirationTime, tc.name)
		assert.False(t, b.sees(t, failed.ID), "%s: a failed connection is visible to the requester only", tc.name)
		assert.Contains(t, a.refuse(t, pcxAct("DeleteVpcPeeringConnection", failed.ID), "InvalidStateTransition"),
			"Invalid state transition for "+failed.ID+", attempted to transition from failed to deleting")
	}
	srv.AdvanceTime(2 * time.Hour)
	for _, c := range a.describe(t, nil) {
		assert.NotEqual(t, "failed", c.Status.Code, "a failed connection is visible for 2 hours")
	}
}

// TestEC2_VpcPeering_OperationRefusals pins what accept, reject, delete and modify refuse for an
// absent, malformed or wrongly placed connection.
func TestEC2_VpcPeering_OperationRefusals(t *testing.T) {
	t.Parallel()
	srv := newPcxServer(t)
	a := pcxAs(srv, pcxAccountA, "us-east-1")
	created := a.create(t, a.vpc(t, "10.50.0.0/16"), a.vpc(t, "10.51.0.0/16"), nil)
	for _, action := range []string{"AcceptVpcPeeringConnection", "RejectVpcPeeringConnection",
		"DeleteVpcPeeringConnection", "ModifyVpcPeeringConnectionOptions"} {
		a.refuse(t, map[string]string{"Action": action}, "MissingParameter")
		a.refuse(t, pcxAct(action, "pcx-0000000000000dead"), "InvalidVpcPeeringConnectionID.NotFound")
		a.refuse(t, pcxAct(action, "nope"), "InvalidVpcPeeringConnectionId.Malformed")
	}
	assert.Equal(t, "Peering "+created.ID+" is not active. Peering options can be added only to active peerings.",
		a.refuse(t, map[string]string{"Action": "ModifyVpcPeeringConnectionOptions", "VpcPeeringConnectionId": created.ID,
			"RequesterPeeringConnectionOptions.AllowDnsResolutionFromRemoteVpc": "true"}, "OperationNotPermitted"))
	a.ok(t, pcxAct("AcceptVpcPeeringConnection", created.ID), nil)
	assert.Contains(t, a.refuse(t, pcxAct("AcceptVpcPeeringConnection", created.ID), "InvalidStateTransition"),
		"from active to provisioning")
	a.refuse(t, map[string]string{"Action": "ModifyVpcPeeringConnectionOptions", "VpcPeeringConnectionId": created.ID,
		"AccepterPeeringConnectionOptions.MultipathResilienceMode": "bogus"}, "InvalidParameterValue")
}

// TestEC2_DescribeVpcPeeringConnections_FiltersAndPages pins every documented filter, the refusal of
// an undocumented one, the ID list and MaxResults paging.
func TestEC2_DescribeVpcPeeringConnections_FiltersAndPages(t *testing.T) {
	t.Parallel()
	srv := newPcxServer(t)
	a := pcxAs(srv, pcxAccountA, "us-east-1")
	hub := a.vpc(t, "10.60.0.0/16")
	var spokes []string
	var ids []string
	for i := range 6 {
		spoke := a.vpc(t, fmt.Sprintf("10.%d.0.0/16", 61+i))
		spokes = append(spokes, spoke)
		ids = append(ids, a.create(t, hub, spoke, map[string]string{
			"TagSpecification.1.ResourceType": "vpc-peering-connection",
			"TagSpecification.1.Tag.1.Key":    "n", "TagSpecification.1.Tag.1.Value": strconv.Itoa(i),
		}).ID)
	}
	a.ok(t, pcxAct("AcceptVpcPeeringConnection", ids[0]), nil)
	expiry := pcxEpoch.Add(7 * 24 * time.Hour).Format("2006-01-02T15:04:05.000Z")

	filters := []struct {
		name, value string
		want        []string
	}{
		{"accepter-vpc-info.cidr-block", "10.61.0.0/16", ids[:1]},
		{"accepter-vpc-info.cidr-block", "*", ids[:1]},
		{"accepter-vpc-info.owner-id", pcxAccountA, ids},
		{"accepter-vpc-info.vpc-id", spokes[2], ids[2:3]},
		{"expiration-time", expiry, ids[1:]},
		{"requester-vpc-info.cidr-block", "10.60.0.0/16", ids},
		{"requester-vpc-info.owner-id", pcxAccountB, nil},
		{"requester-vpc-info.vpc-id", hub, ids},
		{"status-code", "active", ids[:1]},
		{"status-message", "Pending Acceptance by " + pcxAccountA, ids[1:]},
		{"tag:n", "3", ids[3:4]},
		{"tag-key", "n", ids},
		{"vpc-peering-connection-id", ids[4], ids[4:5]},
	}
	for _, f := range filters {
		var got []string
		for _, c := range a.describe(t, map[string]string{"Filter.1.Name": f.name, "Filter.1.Value.1": f.value}) {
			got = append(got, c.ID)
		}
		assert.ElementsMatch(t, f.want, got, "%s=%s", f.name, f.value)
	}
	a.refuse(t, map[string]string{"Action": "DescribeVpcPeeringConnections", "Filter.1.Name": "vpc-id", "Filter.1.Value.1": hub},
		"InvalidParameterValue")

	assert.Len(t, a.describe(t, map[string]string{"VpcPeeringConnectionId.1": ids[1], "VpcPeeringConnectionId.2": ids[2]}), 2)
	a.refuse(t, map[string]string{"Action": "DescribeVpcPeeringConnections", "VpcPeeringConnectionId.1": "pcx-0000000000000dead"},
		"InvalidVpcPeeringConnectionID.NotFound")
	a.refuse(t, map[string]string{"Action": "DescribeVpcPeeringConnections", "MaxResults": "4"}, "InvalidParameterValue")

	var page struct {
		Items []pcxDoc `xml:"vpcPeeringConnectionSet>item"`
		Next  string   `xml:"nextToken"`
	}
	a.ok(t, map[string]string{"Action": "DescribeVpcPeeringConnections", "MaxResults": "5"}, &page)
	require.Len(t, page.Items, 5)
	require.NotEmpty(t, page.Next)
	var rest struct {
		Items []pcxDoc `xml:"vpcPeeringConnectionSet>item"`
		Next  string   `xml:"nextToken"`
	}
	a.ok(t, map[string]string{"Action": "DescribeVpcPeeringConnections", "MaxResults": "5", "NextToken": page.Next}, &rest)
	require.Len(t, rest.Items, 1)
	assert.Empty(t, rest.Next)
}

// pcxSeed POSTs a VPC peering progression seed and returns the status.
func pcxSeed(t *testing.T, srv *emulator.TestServer, body string) int {
	t.Helper()
	resp, err := http.Post(srv.URL+"/v1/ec2/vpc-peering-connection-state", "application/json", strings.NewReader(body))
	require.NoError(t, err)
	defer resp.Body.Close() //nolint:errcheck
	_, err = io.ReadAll(resp.Body)
	require.NoError(t, err)
	return resp.StatusCode
}

// pcxStates returns the status codes of n successive observations of id.
func pcxStates(t *testing.T, s pcxSide, id string, n int) []string {
	t.Helper()
	var states []string
	for range n {
		states = append(states, s.one(t, id).Status.Code)
	}
	return states
}

// TestEC2_VpcPeering_SeededProgression pins the seeded transitional states — initiating-request,
// provisioning and deleting — the seedable failure, and the seed endpoint's refusals and clear.
func TestEC2_VpcPeering_SeededProgression(t *testing.T) {
	t.Parallel()
	t.Run("transitions", func(t *testing.T) {
		t.Parallel()
		srv := newPcxServer(t)
		a := pcxAs(srv, pcxAccountA, "us-east-1")
		require.Equal(t, http.StatusOK, pcxSeed(t, srv, `{"vpcPeeringConnectionId":"*","pendingObservations":2}`))
		created := a.create(t, a.vpc(t, "10.70.0.0/16"), a.vpc(t, "10.71.0.0/16"), nil)
		assert.Equal(t, "initiating-request", created.Status.Code, "the create's own response does not spend an observation")
		assert.Equal(t, "Initiating Request to "+pcxAccountA, created.Status.Message)
		assert.NotEmpty(t, created.ExpirationTime)
		assert.Contains(t, a.refuse(t, pcxAct("AcceptVpcPeeringConnection", created.ID), "InvalidStateTransition"),
			"from initiating-request to provisioning")
		assert.Equal(t, []string{"initiating-request", "initiating-request", "pending-acceptance"}, pcxStates(t, a, created.ID, 3))

		var accepted struct {
			Conn pcxDoc `xml:"vpcPeeringConnection"`
		}
		a.ok(t, pcxAct("AcceptVpcPeeringConnection", created.ID), &accepted)
		assert.Equal(t, "provisioning", accepted.Conn.Status.Code)
		a.refuse(t, map[string]string{"Action": "ModifyVpcPeeringConnectionOptions", "VpcPeeringConnectionId": created.ID,
			"RequesterPeeringConnectionOptions.AllowMultipathResilience": "true"}, "OperationNotPermitted")
		assert.Equal(t, []string{"provisioning", "provisioning", "active"}, pcxStates(t, a, created.ID, 3))

		a.ok(t, pcxAct("DeleteVpcPeeringConnection", created.ID), nil)
		got := pcxStates(t, a, created.ID, 3)
		assert.Equal(t, []string{"deleting", "deleting", "deleted"}, got)
	})
	t.Run("failure", func(t *testing.T) {
		t.Parallel()
		srv := newPcxServer(t)
		a, b := pcxAs(srv, pcxAccountA, "us-east-1"), pcxAs(srv, pcxAccountB, "us-east-1")
		created := a.create(t, a.vpc(t, "10.72.0.0/16"), b.vpc(t, "10.73.0.0/16"), map[string]string{"PeerOwnerId": pcxAccountB})
		require.Equal(t, http.StatusOK, pcxSeed(t, srv, `{"vpcPeeringConnectionId":"`+created.ID+
			`","pendingObservations":1,"finalState":"failed","statusMessage":"seeded failure"}`))
		assert.Equal(t, []string{"initiating-request", "failed"}, pcxStates(t, a, created.ID, 2))
		assert.Equal(t, "seeded failure", a.one(t, created.ID).Status.Message)
		assert.False(t, b.sees(t, created.ID), "a failure is visible to the requester only")
		b.refuse(t, pcxAct("AcceptVpcPeeringConnection", created.ID), "InvalidVpcPeeringConnectionID.NotFound")
		// The failed connection holds the pair no longer.
		a.create(t, created.Requester.VpcID, created.Accepter.VpcID, map[string]string{"PeerOwnerId": pcxAccountB})

		req, err := http.NewRequest(http.MethodDelete, srv.URL+"/v1/ec2/vpc-peering-connection-state?vpcPeeringConnectionId="+created.ID, nil)
		require.NoError(t, err)
		resp, err := http.DefaultClient.Do(req)
		require.NoError(t, err)
		require.NoError(t, resp.Body.Close())
		require.Equal(t, http.StatusOK, resp.StatusCode)
		assert.Equal(t, "pending-acceptance", a.one(t, created.ID).Status.Code, "clearing the seed restores the record's state")
	})
	t.Run("a request that failed stays failed", func(t *testing.T) {
		t.Parallel()
		srv := newPcxServer(t)
		a := pcxAs(srv, pcxAccountA, "us-east-1")
		vpc1 := a.vpc(t, "10.74.0.0/16")
		require.Equal(t, http.StatusOK, pcxSeed(t, srv, `{"vpcPeeringConnectionId":"*","pendingObservations":1,"finalState":"pending-acceptance"}`))
		failed := a.create(t, vpc1, a.vpc(t, "10.74.0.0/17"), nil)
		assert.Equal(t, []string{"initiating-request", "failed"}, pcxStates(t, a, failed.ID, 2))
		assert.Contains(t, a.refuse(t, pcxAct("AcceptVpcPeeringConnection", failed.ID), "InvalidStateTransition"), "from failed")
	})
	t.Run("seed refusals", func(t *testing.T) {
		t.Parallel()
		srv := newPcxServer(t)
		for _, body := range []string{
			`{"vpcPeeringConnectionId":"*","state":"active"}`,
			`{"vpcPeeringConnectionId":"*","finalState":"active"}`,
			`{"vpcPeeringConnectionId":"*","statusMessage":"x"}`,
		} {
			assert.Equal(t, http.StatusBadRequest, pcxSeed(t, srv, body), body)
		}
	})
}

// TestEC2_VpcPeering_DeleteVpc pins DeleteVpc's interaction with peering: a pending request from
// another account holds the accepter's VPC, and a VPC's live connections go with it.
func TestEC2_VpcPeering_DeleteVpc(t *testing.T) {
	t.Parallel()
	srv := newPcxServer(t)
	a, b := pcxAs(srv, pcxAccountA, "us-east-1"), pcxAs(srv, pcxAccountB, "us-east-1")
	vpcA, vpcB := a.vpc(t, "10.80.0.0/16"), b.vpc(t, "10.81.0.0/16")
	pending := a.create(t, vpcA, vpcB, map[string]string{"PeerOwnerId": pcxAccountB})

	b.refuse(t, map[string]string{"Action": "DeleteVpc", "VpcId": vpcB}, "DependencyViolation")
	// The requester's VPC goes, taking the unaccepted request with it.
	a.ok(t, map[string]string{"Action": "DeleteVpc", "VpcId": vpcA}, nil)
	assert.Equal(t, "deleted", a.one(t, pending.ID).Status.Code)
	assert.Equal(t, "deleted", b.one(t, pending.ID).Status.Code)
	b.ok(t, map[string]string{"Action": "DeleteVpc", "VpcId": vpcB}, nil)

	// An active connection goes with either VPC.
	vpcA2, vpcB2 := a.vpc(t, "10.82.0.0/16"), b.vpc(t, "10.83.0.0/16")
	active := a.create(t, vpcA2, vpcB2, map[string]string{"PeerOwnerId": pcxAccountB})
	b.ok(t, pcxAct("AcceptVpcPeeringConnection", active.ID), nil)
	b.ok(t, map[string]string{"Action": "DeleteVpc", "VpcId": vpcB2}, nil)
	got := a.one(t, active.ID)
	assert.Equal(t, "deleted", got.Status.Code)
	assert.Equal(t, "Deleted by "+pcxAccountB, got.Status.Message)

	// A rejected request does not hold the VPC.
	vpcB3 := b.vpc(t, "10.84.0.0/16")
	rejected := a.create(t, vpcA2, vpcB3, map[string]string{"PeerOwnerId": pcxAccountB})
	b.ok(t, pcxAct("RejectVpcPeeringConnection", rejected.ID), nil)
	b.ok(t, map[string]string{"Action": "DeleteVpc", "VpcId": vpcB3}, nil)
	assert.Equal(t, "rejected", a.one(t, rejected.ID).Status.Code)
}

// TestEC2_VpcPeering_RouteTargets pins a route naming a connection: refused when the connection
// does not exist or is malformed, blackhole when it is finished.
func TestEC2_VpcPeering_RouteTargets(t *testing.T) {
	t.Parallel()
	srv := newPcxServer(t)
	a, b := pcxAs(srv, pcxAccountA, "us-east-1"), pcxAs(srv, pcxAccountB, "us-east-1")
	vpcA := a.vpc(t, "10.90.0.0/16")
	rtb := ec2MainRouteOf(t, a, vpcA)
	route := func(dest, pcx string) map[string]string {
		return map[string]string{"Action": "CreateRoute", "RouteTableId": rtb, "DestinationCidrBlock": dest, "VpcPeeringConnectionId": pcx}
	}
	a.refuse(t, route("10.91.0.0/16", "pcx-0000000000000dead"), "InvalidVpcPeeringConnectionID.NotFound")
	a.refuse(t, route("10.91.0.0/16", "bogus"), "InvalidVpcPeeringConnectionId.Malformed")

	pending := a.create(t, vpcA, b.vpc(t, "10.91.0.0/16"), map[string]string{"PeerOwnerId": pcxAccountB})
	a.ok(t, route("10.91.0.0/16", pending.ID), nil)
	b.ok(t, pcxAct("RejectVpcPeeringConnection", pending.ID), nil)
	a.ok(t, map[string]string{"Action": "ReplaceRoute", "RouteTableId": rtb, "DestinationCidrBlock": "10.91.0.0/16",
		"VpcPeeringConnectionId": pending.ID}, nil)
	body := string(a.ok(t, map[string]string{"Action": "DescribeRouteTables", "RouteTableId.1": rtb}, nil))
	assert.Contains(t, body, "<vpcPeeringConnectionId>"+pending.ID+"</vpcPeeringConnectionId><state>blackhole</state>")
	// The accepter sees a rejection for 2 hours, and then a route cannot name it.
	srv.AdvanceTime(3 * time.Hour)
	b.refuse(t, map[string]string{"Action": "CreateRoute", "RouteTableId": ec2MainRouteOf(t, b, pending.Accepter.VpcID),
		"DestinationCidrBlock": "10.90.0.0/16", "VpcPeeringConnectionId": pending.ID}, "InvalidVpcPeeringConnectionID.NotFound")
}

// TestEC2_VpcPeering_MultipathOnAccept pins that accepting a request whose requester allows
// multipath resilience allows it for the accepter too.
func TestEC2_VpcPeering_MultipathOnAccept(t *testing.T) {
	t.Parallel()
	srv := newPcxServer(t)
	a, b := pcxAs(srv, pcxAccountA, "us-east-1"), pcxAs(srv, pcxAccountA, "eu-west-1")
	created := a.create(t, a.vpc(t, "10.95.0.0/16"), b.vpc(t, "10.96.0.0/16"), map[string]string{
		"PeerRegion": "eu-west-1", "RequesterPeeringConnectionOptions.AllowMultipathResilience": "true",
	})
	assert.Equal(t, "pending", created.Multipath)
	require.NotNil(t, created.Requester.Options)
	assert.Equal(t, "always-on", created.Requester.Options.Mode)
	b.ok(t, pcxAct("AcceptVpcPeeringConnection", created.ID), nil)
	got := b.one(t, created.ID)
	assert.Equal(t, "enabled", got.Multipath)
	require.NotNil(t, got.Accepter.Options)
	assert.True(t, got.Accepter.Options.Multipath)
	assert.Nil(t, got.Requester.Options, "the requester's options render in its own Region")

	b.ok(t, map[string]string{"Action": "ModifyVpcPeeringConnectionOptions", "VpcPeeringConnectionId": created.ID,
		"AccepterPeeringConnectionOptions.AllowMultipathResilience": "false"}, nil)
	got = b.one(t, created.ID)
	assert.Equal(t, "pending", got.Multipath)
	assert.Empty(t, got.Accepter.Options.Mode, "the mode is present only while the side allows multipath")
}

// TestEC2_VpcPeering_ConcurrentAcceptAndDelete races the accepter's accept against the requester's
// delete. Whichever wins, both sides' copies agree on the outcome.
func TestEC2_VpcPeering_ConcurrentAcceptAndDelete(t *testing.T) {
	t.Parallel()
	srv := newPcxServer(t)
	a, b := pcxAs(srv, pcxAccountA, "us-east-1"), pcxAs(srv, pcxAccountB, "us-east-1")
	vpcA := a.vpc(t, "10.100.0.0/16")
	for i := range 8 {
		created := a.create(t, vpcA, b.vpc(t, fmt.Sprintf("10.%d.0.0/16", 101+i)), map[string]string{"PeerOwnerId": pcxAccountB})
		var wg sync.WaitGroup
		statuses := make([]int, 2)
		errs := make([]error, 2)
		wg.Add(2)
		go func() {
			defer wg.Done()
			statuses[0], errs[0] = b.try(pcxAct("AcceptVpcPeeringConnection", created.ID))
		}()
		go func() {
			defer wg.Done()
			statuses[1], errs[1] = a.try(pcxAct("DeleteVpcPeeringConnection", created.ID))
		}()
		wg.Wait()
		require.NoError(t, errs[0])
		require.NoError(t, errs[1])
		fromA, fromB := a.one(t, created.ID).Status.Code, b.one(t, created.ID).Status.Code
		assert.Equal(t, fromA, fromB, "both copies agree")
		assert.Equal(t, http.StatusOK, statuses[1], "the requester's delete succeeds on a pending or an active connection")
		assert.Equal(t, "deleted", fromA)
	}

	// Concurrent requests for one pair: exactly one is made.
	vpcB := b.vpc(t, "10.120.0.0/16")
	var wg sync.WaitGroup
	var mu sync.Mutex
	made := 0
	for range 6 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			status, err := a.try(map[string]string{"Action": "CreateVpcPeeringConnection", "VpcId": vpcA,
				"PeerVpcId": vpcB, "PeerOwnerId": pcxAccountB})
			if err == nil && status == http.StatusOK {
				mu.Lock()
				made++
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	assert.Equal(t, 1, made)
}

// TestEC2_VpcPeering_StoreFaultsAreInternalErrors pins that a store failure on any of the peering
// paths' reads and writes is a 500, never a success built on a half-read or half-written record.
func TestEC2_VpcPeering_StoreFaultsAreInternalErrors(t *testing.T) {
	t.Parallel()
	type world struct {
		ts                     *httptest.Server
		state                  *eniFaultState
		vpc1, vpc2, vpc3, free string
		pending, active        string
	}
	build := func(t *testing.T) world {
		t.Helper()
		state := &eniFaultState{StateManager: emulator.NewMemoryStateManager()}
		ts := newEC2TestServerWithState(t, state)
		w := world{ts: ts, state: state, vpc1: ec2CreateVPC(t, ts, "10.1.0.0/16")}
		w.vpc2, w.vpc3, w.free = ec2CreateVPC(t, ts, "10.2.0.0/16"), ec2CreateVPC(t, ts, "10.3.0.0/16"), ec2CreateVPC(t, ts, "10.4.0.0/16")
		for _, id := range []string{w.vpc1, w.vpc3} {
			ec2OK(t, ts, map[string]string{"Action": "ModifyVpcAttribute", "VpcId": id, "EnableDnsHostnames.Value": "true"})
		}
		var doc struct {
			ID string `xml:"vpcPeeringConnection>vpcPeeringConnectionId"`
		}
		ec2FleetXML(t, ts, map[string]string{"Action": "CreateVpcPeeringConnection", "VpcId": w.vpc1, "PeerVpcId": w.vpc2}, &doc)
		w.pending = doc.ID
		ec2FleetXML(t, ts, map[string]string{"Action": "CreateVpcPeeringConnection", "VpcId": w.vpc1, "PeerVpcId": w.vpc3}, &doc)
		w.active = doc.ID
		ec2OK(t, ts, pcxAct("AcceptVpcPeeringConnection", w.active))
		resp, err := http.Post(ts.URL+"/v1/ec2/vpc-peering-connection-state", "application/json",
			strings.NewReader(`{"vpcPeeringConnectionId":"*","pendingObservations":1}`))
		require.NoError(t, err)
		require.NoError(t, resp.Body.Close())
		// One observation spends the seed's countdown, so each connection reports its settled
		// state and the seed is still read on every path.
		ec2OK(t, ts, map[string]string{"Action": "DescribeVpcPeeringConnections"})
		return w
	}
	cases := []struct {
		name, method, prefix string
		call                 func(w world) map[string]string
	}{
		{"create, VPC read", "Get", "vpc:", func(w world) map[string]string {
			return map[string]string{"Action": "CreateVpcPeeringConnection", "VpcId": w.vpc2, "PeerVpcId": w.free}
		}},
		{"create, pair scan", "List", "pcx:", func(w world) map[string]string {
			return map[string]string{"Action": "CreateVpcPeeringConnection", "VpcId": w.vpc2, "PeerVpcId": w.free}
		}},
		{"create, pair seed read", "Get", "status:", func(w world) map[string]string {
			return map[string]string{"Action": "CreateVpcPeeringConnection", "VpcId": w.vpc2, "PeerVpcId": w.free}
		}},
		{"create, write", "Put", "pcx:", func(w world) map[string]string {
			return map[string]string{"Action": "CreateVpcPeeringConnection", "VpcId": w.vpc2, "PeerVpcId": w.free}
		}},
		{"accept, read", "Get", "pcx:", func(w world) map[string]string { return pcxAct("AcceptVpcPeeringConnection", w.pending) }},
		{"accept, seed read", "Get", "status:", func(w world) map[string]string { return pcxAct("AcceptVpcPeeringConnection", w.pending) }},
		{"accept, observation read", "Get", "observed:", func(w world) map[string]string {
			return pcxAct("AcceptVpcPeeringConnection", w.pending)
		}},
		{"accept, write", "Put", "pcx:", func(w world) map[string]string { return pcxAct("AcceptVpcPeeringConnection", w.pending) }},
		{"reject, write", "Put", "pcx:", func(w world) map[string]string { return pcxAct("RejectVpcPeeringConnection", w.pending) }},
		{"delete, write", "Put", "pcx:", func(w world) map[string]string { return pcxAct("DeleteVpcPeeringConnection", w.active) }},
		{"delete, countdown reset", "Delete", "observed:", func(w world) map[string]string {
			return pcxAct("DeleteVpcPeeringConnection", w.active)
		}},
		{"modify, VPC read", "Get", "vpc:", func(w world) map[string]string {
			return map[string]string{"Action": "ModifyVpcPeeringConnectionOptions", "VpcPeeringConnectionId": w.active,
				"RequesterPeeringConnectionOptions.AllowDnsResolutionFromRemoteVpc": "true"}
		}},
		{"modify, write", "Put", "pcx:", func(w world) map[string]string {
			return map[string]string{"Action": "ModifyVpcPeeringConnectionOptions", "VpcPeeringConnectionId": w.active,
				"RequesterPeeringConnectionOptions.AllowMultipathResilience": "true"}
		}},
		{"describe, scan", "List", "pcx:", func(world) map[string]string {
			return map[string]string{"Action": "DescribeVpcPeeringConnections"}
		}},
		{"describe, observation read", "Get", "observed:", func(world) map[string]string {
			return map[string]string{"Action": "DescribeVpcPeeringConnections"}
		}},
		{"delete VPC, peering scan", "List", "pcx:", func(w world) map[string]string {
			return map[string]string{"Action": "DeleteVpc", "VpcId": w.free}
		}},
		{"delete VPC, peering write", "Put", "pcx:", func(w world) map[string]string {
			return map[string]string{"Action": "DeleteVpc", "VpcId": w.vpc3}
		}},
		{"route, connection read", "Get", "pcx:", func(w world) map[string]string {
			return map[string]string{"Action": "CreateRoute", "RouteTableId": ec2MainRouteTableOf(t, w.ts, w.vpc1),
				"DestinationCidrBlock": "10.3.0.0/16", "VpcPeeringConnectionId": w.active}
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			w := build(t)
			params := tc.call(w)
			w.state.arm(tc.method, tc.prefix)
			resp := ec2Request(t, w.ts, params)
			_ = resp.Body.Close()
			assert.Equal(t, http.StatusInternalServerError, resp.StatusCode, "%v", params)
		})
	}

	// A connection whose record cannot be decoded is an error for every path that reads it.
	w := build(t)
	require.NoError(t, w.state.StateManager.Put(t.Context(), "ec2", "pcx:123456789012/us-east-1/"+w.pending, []byte("{")))
	for _, params := range []map[string]string{
		{"Action": "DescribeVpcPeeringConnections"},
		pcxAct("AcceptVpcPeeringConnection", w.pending),
	} {
		resp := ec2Request(t, w.ts, params)
		_ = resp.Body.Close()
		assert.Equal(t, http.StatusInternalServerError, resp.StatusCode, "%v", params)
	}
}

// TestEC2Wire_VpcPeeringResponsesCarryNoBookkeepingMember covers every VPC peering response: the
// connection record persists created_at, and each side its region, and no response renders a
// bookkeeping member — region only as VpcPeeringConnectionVpcInfo's published member, inside
// requesterVpcInfo and accepterVpcInfo.
func TestEC2Wire_VpcPeeringResponsesCarryNoBookkeepingMember(t *testing.T) {
	t.Parallel()
	p, ctx, state := setupEC2WirePlugin(t)
	vpc := func(cidr string) string {
		return ec2WireElement(t, "CreateVpc", ec2Wire(t, p, ctx, "CreateVpc", map[string]string{"CidrBlock": cidr}), "vpcId")
	}
	vpc1, vpc2, vpc3 := vpc("10.1.0.0/16"), vpc("10.2.0.0/16"), vpc("10.3.0.0/16")
	created := ec2Wire(t, p, ctx, "CreateVpcPeeringConnection", map[string]string{"VpcId": vpc1, "PeerVpcId": vpc2})
	id := ec2WireElement(t, "CreateVpcPeeringConnection", created, "vpcPeeringConnectionId")
	record := ec2WireRecord(t, state, ec2WireKey("pcx", id))
	require.Contains(t, record, "created_at", "the record must persist created_at before an absence assertion on it means anything")
	require.Contains(t, string(record["requester"]), `"region":"`+ec2WireRegion+`"`)
	rejectable := ec2WireElement(t, "CreateVpcPeeringConnection",
		ec2Wire(t, p, ctx, "CreateVpcPeeringConnection", map[string]string{"VpcId": vpc1, "PeerVpcId": vpc3}), "vpcPeeringConnectionId")

	anchor := "<vpcPeeringConnectionId>" + id + "</vpcPeeringConnectionId>"
	for _, tc := range []struct {
		action string
		params map[string]string
		held   []byte
		anchor string
	}{
		{action: "CreateVpcPeeringConnection", held: created, anchor: anchor},
		{action: "AcceptVpcPeeringConnection", params: map[string]string{"VpcPeeringConnectionId": id}, anchor: anchor},
		{action: "DescribeVpcPeeringConnections", params: map[string]string{"VpcPeeringConnectionId.1": id}, anchor: anchor},
		{action: "ModifyVpcPeeringConnectionOptions", params: map[string]string{"VpcPeeringConnectionId": id,
			"AccepterPeeringConnectionOptions.AllowMultipathResilience": "true"}, anchor: "<allowMultipathResilience>true"},
		{action: "RejectVpcPeeringConnection", params: map[string]string{"VpcPeeringConnectionId": rejectable}, anchor: ec2WireReturn},
		{action: "DeleteVpcPeeringConnection", params: map[string]string{"VpcPeeringConnectionId": id}, anchor: ec2WireReturn},
	} {
		body := tc.held
		if body == nil {
			body = ec2Wire(t, p, ctx, tc.action, tc.params)
		}
		require.Containsf(t, string(body), tc.anchor, "presence anchor: %s", tc.action)
		pcxAssertNoBookkeepingMember(t, tc.action, body)
	}
}

// pcxAssertNoBookkeepingMember is [ec2WireAssertNoBookkeepingMember] for a body in which region is
// a published member of VpcPeeringConnectionVpcInfo: a region element anywhere else fails, as does
// any other bookkeeping element at any depth.
func pcxAssertNoBookkeepingMember(t *testing.T, action string, body []byte) {
	t.Helper()
	dec := xml.NewDecoder(bytes.NewReader(body))
	var path []string
	for {
		tok, err := dec.Token()
		if errors.Is(err, io.EOF) {
			break
		}
		require.NoError(t, err, "%s: decode body: %s", action, body)
		switch el := tok.(type) {
		case xml.StartElement:
			path = append(path, el.Name.Local)
			name := el.Name.Local
			if strings.EqualFold(name, "region") {
				parent := ""
				if len(path) > 1 {
					parent = path[len(path)-2]
				}
				assert.Containsf(t, []string{"requesterVpcInfo", "accepterVpcInfo"}, parent,
					"%s answered %s: region is published only on VpcPeeringConnectionVpcInfo", action, strings.Join(path, "/"))
				continue
			}
			for _, member := range []string{"AccountID", "account_id", "EverTagged", "ever_tagged", "CreatedAt", "created_at"} {
				assert.Falsef(t, strings.EqualFold(name, member),
					"%s answered %s: %s is substrate's bookkeeping", action, strings.Join(path, "/"), member)
			}
		case xml.EndElement:
			path = path[:len(path)-1]
		}
	}
}
