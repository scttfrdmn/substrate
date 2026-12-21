package emulator_test

import (
	"bytes"
	"context"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"runtime"
	"slices"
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

// fetch sends params and returns the status and body, for a goroutine, which may not fail the
// test.
func (s pcxSide) fetch(params map[string]string) (int, []byte, error) {
	form := url.Values{"Version": {"2016-11-15"}}
	for k, v := range params {
		form.Set(k, v)
	}
	body := []byte(form.Encode())
	req, err := http.NewRequest(http.MethodPost, s.srv.URL+"/", bytes.NewReader(body))
	if err != nil {
		return 0, nil, err
	}
	req.Host = "ec2." + s.region + ".amazonaws.com"
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	if creds, ok := s.srv.CredentialsFor(s.account); ok {
		signAs(req, creds, "ec2", s.region, body)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close() //nolint:errcheck
	got, err := io.ReadAll(resp.Body)
	if err != nil {
		return 0, nil, err
	}
	return resp.StatusCode, got, nil
}

// try sends params and returns the status, for a goroutine, which may not fail the test.
func (s pcxSide) try(params map[string]string) (int, error) {
	status, _, err := s.fetch(params)
	return status, err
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

// ec2CreatePeeringID makes an active connection within the default account and Region from vpcID
// to a new VPC in peerCIDR, and returns its ID, for a test that needs a route target that exists
// and carries traffic.
func ec2CreatePeeringID(t *testing.T, ts *httptest.Server, vpcID, peerCIDR string) string {
	t.Helper()
	var doc struct {
		ID string `xml:"vpcPeeringConnection>vpcPeeringConnectionId"`
	}
	ec2FleetXML(t, ts, map[string]string{
		"Action": "CreateVpcPeeringConnection", "VpcId": vpcID, "PeerVpcId": ec2CreateVPC(t, ts, peerCIDR),
	}, &doc)
	require.True(t, strings.HasPrefix(doc.ID, "pcx-"), doc.ID)
	ec2OK(t, ts, pcxAct("AcceptVpcPeeringConnection", doc.ID))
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
		ec2OK(t, ts, map[string]string{"Action": "CreateRoute", "RouteTableId": ec2MainRouteTableOf(t, ts, w.vpc1),
			"DestinationCidrBlock": "10.3.0.0/16", "VpcPeeringConnectionId": w.active})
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
				"DestinationCidrBlock": "10.9.0.0/16", "VpcPeeringConnectionId": w.active}
		}},
		{"route table describe, connection read", "Get", "pcx:", func(world) map[string]string {
			return map[string]string{"Action": "DescribeRouteTables"}
		}},
		{"route table describe, seed read", "Get", "status:", func(world) map[string]string {
			return map[string]string{"Action": "DescribeRouteTables"}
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

	// DescribeTags leaves out a copy whose seed it cannot read, as it skips any record it cannot.
	w := build(t)
	ec2OK(t, w.ts, map[string]string{"Action": "CreateTags", "ResourceId.1": w.pending, "Tag.1.Key": "k", "Tag.1.Value": "v"})
	describeTags := func() string {
		t.Helper()
		status, body := pcxRegionCall(t, w.ts, "us-east-1", map[string]string{"Action": "DescribeTags"})
		require.Equal(t, http.StatusOK, status, string(body))
		return string(body)
	}
	require.Contains(t, describeTags(), w.pending)
	w.state.arm("Get", "status:")
	assert.NotContains(t, describeTags(), w.pending)
	w.state.arm("", "")

	// A connection whose record cannot be decoded is an error for every path that reads it, and
	// left out of DescribeTags.
	require.NoError(t, w.state.StateManager.Put(t.Context(), "ec2", "pcx:123456789012/us-east-1/"+w.pending, []byte("{")))
	assert.NotContains(t, describeTags(), w.pending)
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

// TestEC2_DescribeVpcPeeringConnections_SpendsOnlyWhatItReturns pins that a describe naming one
// connection spends that connection's seeded countdown alone.
func TestEC2_DescribeVpcPeeringConnections_SpendsOnlyWhatItReturns(t *testing.T) {
	t.Parallel()
	srv := newPcxServer(t)
	a := pcxAs(srv, pcxAccountA, "us-east-1")
	require.Equal(t, http.StatusOK, pcxSeed(t, srv, `{"vpcPeeringConnectionId":"*","pendingObservations":2}`))
	polled := a.create(t, a.vpc(t, "10.130.0.0/16"), a.vpc(t, "10.131.0.0/16"), nil)
	other := a.create(t, a.vpc(t, "10.132.0.0/16"), a.vpc(t, "10.133.0.0/16"), nil)
	assert.Equal(t, []string{"initiating-request", "initiating-request", "pending-acceptance"}, pcxStates(t, a, polled.ID, 3))
	assert.Equal(t, []string{"initiating-request", "initiating-request", "pending-acceptance"}, pcxStates(t, a, other.ID, 3),
		"polling another connection spent none of this one's observations")
}

// TestEC2_VpcPeering_RouteStateFollowsTheConnection pins that a route to a connection is blackhole
// until the connection is active, active while it is, and blackhole again once it is deleted, as
// each describe reads it, and that route.state selects on the same value.
func TestEC2_VpcPeering_RouteStateFollowsTheConnection(t *testing.T) {
	t.Parallel()
	srv := newPcxServer(t)
	a, b := pcxAs(srv, pcxAccountA, "us-east-1"), pcxAs(srv, pcxAccountB, "us-west-2")
	vpcA, vpcB := a.vpc(t, "10.140.0.0/16"), b.vpc(t, "10.141.0.0/16")
	rtbA, rtbB := ec2MainRouteOf(t, a, vpcA), ec2MainRouteOf(t, b, vpcB)
	created := a.create(t, vpcA, vpcB, map[string]string{"PeerOwnerId": pcxAccountB, "PeerRegion": "us-west-2"})
	routeState := func(s pcxSide, rtb string) string {
		t.Helper()
		var doc struct {
			Routes []struct {
				Pcx   string `xml:"vpcPeeringConnectionId"`
				State string `xml:"state"`
			} `xml:"routeTableSet>item>routeSet>item"`
		}
		s.ok(t, map[string]string{"Action": "DescribeRouteTables", "RouteTableId.1": rtb}, &doc)
		for _, r := range doc.Routes {
			if r.Pcx == created.ID {
				return r.State
			}
		}
		t.Fatalf("%s has no route to %s", rtb, created.ID)
		return ""
	}
	selects := func(s pcxSide, state string) []string {
		t.Helper()
		var doc struct {
			IDs []string `xml:"routeTableSet>item>routeTableId"`
		}
		s.ok(t, map[string]string{"Action": "DescribeRouteTables", "Filter.1.Name": "route.state", "Filter.1.Value.1": state}, &doc)
		return doc.IDs
	}

	a.ok(t, map[string]string{"Action": "CreateRoute", "RouteTableId": rtbA, "DestinationCidrBlock": "10.141.0.0/16",
		"VpcPeeringConnectionId": created.ID}, nil)
	assert.Equal(t, "blackhole", routeState(a, rtbA), "a route to a pending-acceptance connection")
	assert.Equal(t, []string{rtbA}, selects(a, "blackhole"))

	b.ok(t, pcxAct("AcceptVpcPeeringConnection", created.ID), nil)
	assert.Equal(t, "active", routeState(a, rtbA), "the accept makes the route written while pending active")
	assert.Empty(t, selects(a, "blackhole"))
	b.ok(t, map[string]string{"Action": "CreateRoute", "RouteTableId": rtbB, "DestinationCidrBlock": "10.140.0.0/16",
		"VpcPeeringConnectionId": created.ID}, nil)
	assert.Equal(t, "active", routeState(b, rtbB))

	a.ok(t, pcxAct("DeleteVpcPeeringConnection", created.ID), nil)
	assert.Equal(t, "blackhole", routeState(a, rtbA))
	assert.Equal(t, "blackhole", routeState(b, rtbB))
	srv.AdvanceTime(3 * 24 * time.Hour)
	assert.Equal(t, "blackhole", routeState(b, rtbB), "a route to a connection no longer visible stays blackhole")
	assert.Equal(t, []string{rtbB}, selects(b, "blackhole"))
}

// TestEC2_VpcPeering_RouteFromAnotherVPCIsRefused pins that CreateRoute and ReplaceRoute refuse a
// connection the route table's VPC is not a side of, and accept either VPC's table for a connection
// within one account and Region.
func TestEC2_VpcPeering_RouteFromAnotherVPCIsRefused(t *testing.T) {
	t.Parallel()
	srv := newPcxServer(t)
	a := pcxAs(srv, pcxAccountA, "us-east-1")
	vpc1, vpc2, vpc3 := a.vpc(t, "10.150.0.0/16"), a.vpc(t, "10.151.0.0/16"), a.vpc(t, "10.152.0.0/16")
	created := a.create(t, vpc1, vpc2, nil)
	a.ok(t, pcxAct("AcceptVpcPeeringConnection", created.ID), nil)
	rtb3 := ec2MainRouteOf(t, a, vpc3)
	want := "route table " + rtb3 + " and network gateway " + created.ID + " belong to different networks"

	assert.Equal(t, want, a.refuse(t, map[string]string{"Action": "CreateRoute", "RouteTableId": rtb3,
		"DestinationCidrBlock": "10.151.0.0/16", "VpcPeeringConnectionId": created.ID}, "InvalidParameterValue"))
	a.ok(t, map[string]string{"Action": "CreateRoute", "RouteTableId": rtb3, "DestinationCidrBlock": "10.151.0.0/16",
		"TransitGatewayId": "tgw-0123456789abcdef0"}, nil)
	assert.Equal(t, want, a.refuse(t, map[string]string{"Action": "ReplaceRoute", "RouteTableId": rtb3,
		"DestinationCidrBlock": "10.151.0.0/16", "VpcPeeringConnectionId": created.ID}, "InvalidParameterValue"))

	for _, vpc := range []string{vpc1, vpc2} {
		a.ok(t, map[string]string{"Action": "CreateRoute", "RouteTableId": ec2MainRouteOf(t, a, vpc),
			"DestinationCidrBlock": "10.200.0.0/16", "VpcPeeringConnectionId": created.ID}, nil)
	}
}

// TestEC2_VpcPeering_ModifyChecksDNSHostnamesOnlyToAllowDNS pins that the DNS-hostnames check
// refuses only a request allowing DNS resolution: turning it off, or changing another member of a
// connection that already allows it, succeeds whatever the VPCs' DNS hostnames.
func TestEC2_VpcPeering_ModifyChecksDNSHostnamesOnlyToAllowDNS(t *testing.T) {
	t.Parallel()
	srv := newPcxServer(t)
	a := pcxAs(srv, pcxAccountA, "us-east-1")
	vpc1, vpc2 := a.vpc(t, "10.160.0.0/16"), a.vpc(t, "10.161.0.0/16")
	created := a.create(t, vpc1, vpc2, nil)
	a.ok(t, pcxAct("AcceptVpcPeeringConnection", created.ID), nil)
	modify := func(member, value string) map[string]string {
		return map[string]string{"Action": "ModifyVpcPeeringConnectionOptions", "VpcPeeringConnectionId": created.ID,
			"RequesterPeeringConnectionOptions." + member: value}
	}
	hostnames := func(value string) {
		for _, id := range []string{vpc1, vpc2} {
			a.ok(t, map[string]string{"Action": "ModifyVpcAttribute", "VpcId": id, "EnableDnsHostnames.Value": value}, nil)
		}
	}

	a.ok(t, modify("AllowDnsResolutionFromRemoteVpc", "false"), nil)
	a.refuse(t, modify("AllowDnsResolutionFromRemoteVpc", "true"), "InvalidVpcPeeringConnectionState.DnsHostnamesDisabled")
	hostnames("true")
	a.ok(t, modify("AllowDnsResolutionFromRemoteVpc", "true"), nil)
	hostnames("false")
	a.ok(t, modify("AllowEgressFromLocalClassicLinkToRemoteVpc", "true"), nil)
	assert.True(t, a.one(t, created.ID).Requester.Options.DNS, "a change to another member keeps DNS resolution")
	a.ok(t, modify("AllowDnsResolutionFromRemoteVpc", "false"), nil)
	assert.False(t, a.one(t, created.ID).Requester.Options.DNS)
}

// TestEC2_VpcPeering_DescribeTagsHidesAVanishedConnection pins that DescribeTags stops listing a
// connection's tags when DescribeVpcPeeringConnections stops listing the connection.
func TestEC2_VpcPeering_DescribeTagsHidesAVanishedConnection(t *testing.T) {
	t.Parallel()
	srv := newPcxServer(t)
	a := pcxAs(srv, pcxAccountA, "us-east-1")
	created := a.create(t, a.vpc(t, "10.170.0.0/16"), a.vpc(t, "10.171.0.0/16"), map[string]string{
		"TagSpecification.1.ResourceType": "vpc-peering-connection",
		"TagSpecification.1.Tag.1.Key":    "Name", "TagSpecification.1.Tag.1.Value": "gone-soon",
	})
	tags := func() []string {
		var doc struct {
			IDs []string `xml:"tagSet>item>resourceId"`
		}
		a.ok(t, map[string]string{"Action": "DescribeTags", "Filter.1.Name": "resource-type",
			"Filter.1.Value.1": "vpc-peering-connection"}, &doc)
		return doc.IDs
	}
	a.ok(t, pcxAct("DeleteVpcPeeringConnection", created.ID), nil)
	assert.Equal(t, []string{created.ID}, tags(), "a deleted connection is visible for 2 hours")
	srv.AdvanceTime(2 * time.Hour)
	require.False(t, a.sees(t, created.ID))
	assert.Empty(t, tags())
}

// TestEC2_VpcPeering_SeededFailureStaysVisible pins that a failure a seed reports is visible to
// the requester for as long as the seed governs it, however old the request.
func TestEC2_VpcPeering_SeededFailureStaysVisible(t *testing.T) {
	t.Parallel()
	srv := newPcxServer(t)
	a, b := pcxAs(srv, pcxAccountA, "us-east-1"), pcxAs(srv, pcxAccountB, "us-east-1")
	created := a.create(t, a.vpc(t, "10.180.0.0/16"), b.vpc(t, "10.181.0.0/16"), map[string]string{"PeerOwnerId": pcxAccountB})
	srv.AdvanceTime(3 * time.Hour)
	require.Equal(t, http.StatusOK, pcxSeed(t, srv, `{"vpcPeeringConnectionId":"*","finalState":"failed"}`))
	assert.Equal(t, "failed", a.one(t, created.ID).Status.Code, "a late wildcard seed does not hide an older request")
	srv.AdvanceTime(3 * time.Hour)
	assert.True(t, a.sees(t, created.ID))
	assert.False(t, b.sees(t, created.ID), "a failure is visible to the requester only")
	assert.Contains(t, a.refuse(t, pcxAct("DeleteVpcPeeringConnection", created.ID), "InvalidStateTransition"), "from failed to deleting")
}

// pcxDescribeCodes describes id from s and returns each listed connection's status code, for a
// goroutine, which may not fail the test.
func pcxDescribeCodes(s pcxSide, id string) ([]string, error) {
	status, body, err := s.fetch(map[string]string{"Action": "DescribeVpcPeeringConnections", "VpcPeeringConnectionId.1": id})
	if err != nil {
		return nil, err
	}
	if status != http.StatusOK {
		return nil, fmt.Errorf("describe %s: %d: %s", id, status, body)
	}
	var doc struct {
		Codes []string `xml:"vpcPeeringConnectionSet>item>status>code"`
	}
	if err := xml.Unmarshal(body, &doc); err != nil {
		return nil, err
	}
	return doc.Codes, nil
}

// TestEC2_VpcPeering_ConcurrentDescribeSeesTheAcceptWhole races describes against an accept that
// restarts a seeded countdown. Each describe sees the connection from one side of the accept or
// the other, so no describe reports a state from before the accept on the restarted countdown,
// and the accept's provisioning observations number exactly the seed's count.
func TestEC2_VpcPeering_ConcurrentDescribeSeesTheAcceptWhole(t *testing.T) {
	t.Parallel()
	srv := newPcxServer(t)
	a := pcxAs(srv, pcxAccountA, "us-east-1")
	const pending = 2
	require.Equal(t, http.StatusOK, pcxSeed(t, srv, fmt.Sprintf(`{"vpcPeeringConnectionId":"*","pendingObservations":%d}`, pending)))
	for i := range 6 {
		vpc := a.vpc(t, fmt.Sprintf("10.%d.0.0/16", 190+2*i))
		created := a.create(t, vpc, a.vpc(t, fmt.Sprintf("10.%d.0.0/16", 191+2*i)), nil)
		pcxStates(t, a, created.ID, pending+1)
		rtb := ec2MainRouteOf(t, a, vpc)
		a.ok(t, map[string]string{"Action": "CreateRoute", "RouteTableId": rtb, "DestinationCidrBlock": fmt.Sprintf("10.%d.0.0/16", 191+2*i),
			"VpcPeeringConnectionId": created.ID}, nil)

		var mu sync.Mutex
		var codes []string
		var errs []error
		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
			status, err := a.try(pcxAct("AcceptVpcPeeringConnection", created.ID))
			if err == nil && status != http.StatusOK {
				err = fmt.Errorf("accept: %d", status)
			}
			mu.Lock()
			errs = append(errs, err)
			mu.Unlock()
		}()
		for range 4 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for range 3 {
					got, err := pcxDescribeCodes(a, created.ID)
					mu.Lock()
					codes = append(codes, got...)
					errs = append(errs, err)
					mu.Unlock()
				}
			}()
		}
		// A route turns active only once the connection reports active, and never back: a read
		// pairing the accepted record with the countdown the accept has yet to restart would
		// report it active before provisioning and blackhole after.
		var routes [][]string
		for range 2 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				var seen []string
				for range 6 {
					state, err := pcxRouteState(a, rtb, created.ID)
					seen = append(seen, state)
					mu.Lock()
					errs = append(errs, err)
					mu.Unlock()
				}
				mu.Lock()
				routes = append(routes, seen)
				mu.Unlock()
			}()
		}
		wg.Wait()
		for _, seen := range routes {
			if i := slices.Index(seen, "active"); i >= 0 {
				assert.NotContains(t, seen[i:], "blackhole", "a route reads blackhole, then active, and never back: %v", seen)
			}
		}
		for _, err := range errs {
			require.NoError(t, err)
		}
		for range pending + 1 {
			codes = append(codes, a.one(t, created.ID).Status.Code)
		}
		provisioning := 0
		for _, code := range codes {
			assert.Contains(t, []string{"pending-acceptance", "provisioning", "active"}, code)
			if code == "provisioning" {
				provisioning++
			}
		}
		assert.Equal(t, pending, provisioning, "the accept's countdown is spent once per observation: %v", codes)
		state, err := pcxRouteState(a, rtb, created.ID)
		require.NoError(t, err)
		assert.Equal(t, "active", state)
	}
}

// pcxRouteState describes rtb from s and returns the state of its route to id, for a goroutine,
// which may not fail the test.
func pcxRouteState(s pcxSide, rtb, id string) (string, error) {
	status, body, err := s.fetch(map[string]string{"Action": "DescribeRouteTables", "RouteTableId.1": rtb})
	if err != nil {
		return "", err
	}
	if status != http.StatusOK {
		return "", fmt.Errorf("describe %s: %d: %s", rtb, status, body)
	}
	var doc struct {
		Routes []struct {
			Pcx   string `xml:"vpcPeeringConnectionId"`
			State string `xml:"state"`
		} `xml:"routeTableSet>item>routeSet>item"`
	}
	if err := xml.Unmarshal(body, &doc); err != nil {
		return "", err
	}
	for _, r := range doc.Routes {
		if r.Pcx == id {
			return r.State, nil
		}
	}
	return "", fmt.Errorf("%s has no route to %s", rtb, id)
}

// TestEC2_VpcPeering_RouteReadsTheAcceptWhole holds an accept after it has written both copies and
// before it restarts the seeded countdown, and describes a route to the connection meanwhile. The
// describe waits for the accept and reads the route blackhole, the connection provisioning: a
// read that paired the accepted record with the countdown not yet restarted would report active.
func TestEC2_VpcPeering_RouteReadsTheAcceptWhole(t *testing.T) {
	t.Parallel()
	state := &pcxFaultState{StateManager: emulator.NewMemoryStateManager()}
	ts := newEC2TestServerWithState(t, state)
	resp, err := http.Post(ts.URL+"/v1/ec2/vpc-peering-connection-state", "application/json",
		strings.NewReader(`{"vpcPeeringConnectionId":"*","pendingObservations":1}`))
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())
	vpc1 := ec2CreateVPC(t, ts, "10.1.0.0/16")
	var doc struct {
		ID string `xml:"vpcPeeringConnection>vpcPeeringConnectionId"`
	}
	ec2FleetXML(t, ts, map[string]string{"Action": "CreateVpcPeeringConnection", "VpcId": vpc1,
		"PeerVpcId": ec2CreateVPC(t, ts, "10.2.0.0/16")}, &doc)
	rtb := ec2MainRouteTableOf(t, ts, vpc1)
	ec2OK(t, ts, map[string]string{"Action": "CreateRoute", "RouteTableId": rtb, "DestinationCidrBlock": "10.2.0.0/16",
		"VpcPeeringConnectionId": doc.ID})
	w := pcxVpcWorld{ts: ts, state: state, ids: []string{doc.ID}}
	require.Equal(t, []string{"initiating-request"}, w.codes(t))
	require.Equal(t, []string{"pending-acceptance"}, w.codes(t))
	routeState := func(body []byte) string {
		var got struct {
			States []string `xml:"routeTableSet>item>routeSet>item>state"`
		}
		require.NoError(t, xml.Unmarshal(body, &got))
		require.Len(t, got.States, 2, "the local route and the route to the connection")
		return got.States[1]
	}

	restart := &pcxHook{method: "Delete", prefix: "observed:", reached: make(chan struct{}), release: make(chan struct{})}
	state.hook(restart)
	accepted := make(chan int, 1)
	go func() {
		status, _ := pcxRegionCallNoT(ts, "us-east-1", pcxAct("AcceptVpcPeeringConnection", doc.ID))
		accepted <- status
	}()
	<-restart.reached
	tableRead := &pcxHook{method: "Get", prefix: "rtb:", reached: make(chan struct{})}
	state.hook(tableRead)
	described := make(chan []byte, 1)
	go func() {
		_, body := pcxRegionCallNoT(ts, "us-east-1", map[string]string{"Action": "DescribeRouteTables", "RouteTableId.1": rtb})
		described <- body
	}()
	<-tableRead.reached
	for range 1000 {
		runtime.Gosched()
	}
	close(restart.release)
	require.Equal(t, http.StatusOK, <-accepted)
	assert.Equal(t, "blackhole", routeState(<-described), "the route read waits for the accept, and the connection is provisioning")
	assert.Equal(t, []string{"provisioning"}, w.codes(t))
	assert.Equal(t, []string{"active"}, w.codes(t))
	status, body := pcxRegionCall(t, ts, "us-east-1", map[string]string{"Action": "DescribeRouteTables", "RouteTableId.1": rtb})
	require.Equal(t, http.StatusOK, status)
	assert.Equal(t, "active", routeState(body))
}

// pcxRegionCallNoT is [pcxRegionCall] for a goroutine, which may not fail the test: a request that
// cannot be made reports status 0.
func pcxRegionCallNoT(ts *httptest.Server, region string, params map[string]string) (int, []byte) {
	form := url.Values{"Version": {"2016-11-15"}}
	for k, v := range params {
		form.Set(k, v)
	}
	req, err := http.NewRequest(http.MethodPost, ts.URL+"/", strings.NewReader(form.Encode()))
	if err != nil {
		return 0, nil
	}
	req.Host = "ec2." + region + ".amazonaws.com"
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0, nil
	}
	defer resp.Body.Close() //nolint:errcheck
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return 0, nil
	}
	return resp.StatusCode, body
}

// pcxRegionCall sends params to ts as its default account in region and returns the status and
// body.
func pcxRegionCall(t *testing.T, ts *httptest.Server, region string, params map[string]string) (int, []byte) {
	t.Helper()
	form := url.Values{"Version": {"2016-11-15"}}
	for k, v := range params {
		form.Set(k, v)
	}
	req, err := http.NewRequest(http.MethodPost, ts.URL+"/", strings.NewReader(form.Encode()))
	require.NoError(t, err)
	req.Host = "ec2." + region + ".amazonaws.com"
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer resp.Body.Close() //nolint:errcheck
	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	return resp.StatusCode, body
}

// pcxFaultRule faults one StateManager method for keys under a prefix.
type pcxFaultRule struct{ method, prefix string }

// pcxHook holds the first StateManager call of method on a key under prefix: it closes reached
// when the call arrives, and, when release is not nil, holds the call until release is closed.
type pcxHook struct {
	method, prefix   string
	reached, release chan struct{}
	once             sync.Once
}

// pcxFaultState faults every armed rule, so a test can fail a write and the rollback after it,
// and runs every added hook, so a test can act while a request is part way through.
type pcxFaultState struct {
	emulator.StateManager
	mu    sync.Mutex
	rules []pcxFaultRule
	hooks []*pcxHook
}

func (m *pcxFaultState) hook(h *pcxHook) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.hooks = append(m.hooks, h)
}

// run fires the first hook matching the call, if its call has not arrived yet.
func (m *pcxFaultState) run(method, key string) {
	m.mu.Lock()
	var hit *pcxHook
	for _, h := range m.hooks {
		if h.method == method && strings.HasPrefix(key, h.prefix) {
			hit = h
			break
		}
	}
	m.mu.Unlock()
	if hit == nil {
		return
	}
	first := false
	hit.once.Do(func() {
		first = true
		close(hit.reached)
	})
	if first && hit.release != nil {
		<-hit.release
	}
}

func (m *pcxFaultState) arm(rules ...pcxFaultRule) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.rules = rules
}

func (m *pcxFaultState) faults(method, key string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, r := range m.rules {
		if r.method == method && strings.HasPrefix(key, r.prefix) {
			return true
		}
	}
	return false
}

var errPcxFault = errors.New("pcx test store fault")

func (m *pcxFaultState) Get(ctx context.Context, ns, key string) ([]byte, error) {
	m.run("Get", key)
	if m.faults("Get", key) {
		return nil, errPcxFault
	}
	return m.StateManager.Get(ctx, ns, key)
}

func (m *pcxFaultState) Put(ctx context.Context, ns, key string, value []byte) error {
	m.run("Put", key)
	if m.faults("Put", key) {
		return errPcxFault
	}
	return m.StateManager.Put(ctx, ns, key, value)
}

func (m *pcxFaultState) Delete(ctx context.Context, ns, key string) error {
	m.run("Delete", key)
	if m.faults("Delete", key) {
		return errPcxFault
	}
	return m.StateManager.Delete(ctx, ns, key)
}

// TestEC2_VpcPeering_FailedWriteLeavesBothCopiesAsTheyWere pins that a store failure part way
// through writing a connection's two copies restores the copy already written, so the sides agree
// and a retry succeeds. The connection runs from us-east-1 to us-west-2 within the default account,
// so each copy has a key of its own.
func TestEC2_VpcPeering_FailedWriteLeavesBothCopiesAsTheyWere(t *testing.T) {
	t.Parallel()
	const (
		east = "pcx:123456789012/us-east-1/"
		west = "pcx:123456789012/us-west-2/"
	)
	type world struct {
		ts                   *httptest.Server
		state                *pcxFaultState
		vpcEast, vpcWest, id string
	}
	call := func(t *testing.T, w world, region string, params map[string]string) int {
		t.Helper()
		status, _ := pcxRegionCall(t, w.ts, region, params)
		return status
	}
	vpc := func(t *testing.T, ts *httptest.Server, region, cidr string) string {
		t.Helper()
		status, body := pcxRegionCall(t, ts, region, map[string]string{"Action": "CreateVpc", "CidrBlock": cidr})
		require.Equal(t, http.StatusOK, status, string(body))
		var doc struct {
			ID string `xml:"vpc>vpcId"`
		}
		require.NoError(t, xml.Unmarshal(body, &doc))
		return doc.ID
	}
	createParams := func(w world) map[string]string {
		return map[string]string{"Action": "CreateVpcPeeringConnection", "VpcId": w.vpcEast, "PeerVpcId": w.vpcWest,
			"PeerRegion": "us-west-2"}
	}
	build := func(t *testing.T, accept bool) world {
		t.Helper()
		state := &pcxFaultState{StateManager: emulator.NewMemoryStateManager()}
		ts := newEC2TestServerWithState(t, state)
		w := world{ts: ts, state: state, vpcEast: vpc(t, ts, "us-east-1", "10.1.0.0/16"), vpcWest: vpc(t, ts, "us-west-2", "10.2.0.0/16")}
		status, body := pcxRegionCall(t, ts, "us-east-1", createParams(w))
		require.Equal(t, http.StatusOK, status, string(body))
		var doc struct {
			ID string `xml:"vpcPeeringConnection>vpcPeeringConnectionId"`
		}
		require.NoError(t, xml.Unmarshal(body, &doc))
		w.id = doc.ID
		if accept {
			require.Equal(t, http.StatusOK, call(t, w, "us-west-2", pcxAct("AcceptVpcPeeringConnection", w.id)))
		}
		return w
	}
	codes := func(t *testing.T, w world, region string) []string {
		t.Helper()
		status, body := pcxRegionCall(t, w.ts, region, map[string]string{"Action": "DescribeVpcPeeringConnections"})
		require.Equal(t, http.StatusOK, status, string(body))
		var doc struct {
			Codes []string `xml:"vpcPeeringConnectionSet>item>status>code"`
		}
		require.NoError(t, xml.Unmarshal(body, &doc))
		return doc.Codes
	}

	t.Run("create", func(t *testing.T) {
		t.Parallel()
		state := &pcxFaultState{StateManager: emulator.NewMemoryStateManager()}
		ts := newEC2TestServerWithState(t, state)
		w := world{ts: ts, state: state, vpcEast: vpc(t, ts, "us-east-1", "10.1.0.0/16"), vpcWest: vpc(t, ts, "us-west-2", "10.2.0.0/16")}
		w.state.arm(pcxFaultRule{"Put", east})
		assert.Equal(t, http.StatusInternalServerError, call(t, w, "us-east-1", createParams(w)))
		w.state.arm()
		assert.Empty(t, codes(t, w, "us-west-2"), "the accepter's copy, written first, is deleted again")
		assert.Empty(t, codes(t, w, "us-east-1"))
		assert.Equal(t, http.StatusOK, call(t, w, "us-east-1", createParams(w)), "a retry is not VpcPeeringConnectionAlreadyExists")
	})
	for _, tc := range []struct {
		name     string
		accepted bool
		region   string
		action   string
		rules    []pcxFaultRule
		before   string
		after    string
	}{
		{"accept, the caller's copy", false, "us-west-2", "AcceptVpcPeeringConnection", []pcxFaultRule{{"Put", west}}, "pending-acceptance", "active"},
		{"accept, countdown restart", false, "us-west-2", "AcceptVpcPeeringConnection", []pcxFaultRule{{"Delete", "observed:"}}, "pending-acceptance", "active"},
		{"accept, the other copy unreadable", false, "us-west-2", "AcceptVpcPeeringConnection", []pcxFaultRule{{"Get", east}}, "pending-acceptance", "active"},
		{"delete, the caller's copy", true, "us-east-1", "DeleteVpcPeeringConnection", []pcxFaultRule{{"Put", east}}, "active", "deleted"},
		{"reject, the caller's copy", false, "us-west-2", "RejectVpcPeeringConnection", []pcxFaultRule{{"Put", west}}, "pending-acceptance", "rejected"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			w := build(t, tc.accepted)
			w.state.arm(tc.rules...)
			assert.Equal(t, http.StatusInternalServerError, call(t, w, tc.region, pcxAct(tc.action, w.id)))
			w.state.arm()
			assert.Equal(t, []string{tc.before}, codes(t, w, "us-east-1"))
			assert.Equal(t, []string{tc.before}, codes(t, w, "us-west-2"), "both copies agree")
			require.Equal(t, http.StatusOK, call(t, w, tc.region, pcxAct(tc.action, w.id)), "a retry succeeds")
			assert.Equal(t, []string{tc.after}, codes(t, w, "us-east-1"))
			assert.Equal(t, []string{tc.after}, codes(t, w, "us-west-2"))
		})
	}
	t.Run("a restore that fails is reported", func(t *testing.T) {
		t.Parallel()
		w := build(t, false)
		w.state.arm(pcxFaultRule{"Put", west}, pcxFaultRule{"Put", east})
		assert.Equal(t, http.StatusInternalServerError, call(t, w, "us-west-2", pcxAct("AcceptVpcPeeringConnection", w.id)))
		w.state.arm(pcxFaultRule{"Delete", "observed:"}, pcxFaultRule{"Put", east})
		assert.Equal(t, http.StatusInternalServerError, call(t, w, "us-west-2", pcxAct("AcceptVpcPeeringConnection", w.id)))
	})
	t.Run("the other copy undecodable", func(t *testing.T) {
		t.Parallel()
		w := build(t, false)
		require.NoError(t, w.state.StateManager.Put(t.Context(), "ec2", east+w.id, []byte("{")))
		assert.Equal(t, http.StatusInternalServerError, call(t, w, "us-west-2", pcxAct("AcceptVpcPeeringConnection", w.id)))
		assert.Equal(t, []string{"pending-acceptance"}, codes(t, w, "us-west-2"))
	})
}

// TestEC2_VpcPeering_FailedDeleteVpcKeepsItsConnections pins that a DeleteVpc a store failure
// refuses leaves the VPC and its connections as they were: a failure marking a connection deleted
// keeps the VPC and takes back any mark already made, and a failure deleting the VPC's own records
// after the marks restores each connection, its seeded countdown included.
func TestEC2_VpcPeering_FailedDeleteVpcKeepsItsConnections(t *testing.T) {
	t.Parallel()
	type world = pcxVpcWorld
	build := func(t *testing.T, peers int) world {
		t.Helper()
		state := &pcxFaultState{StateManager: emulator.NewMemoryStateManager()}
		ts := newEC2TestServerWithState(t, state)
		resp, err := http.Post(ts.URL+"/v1/ec2/vpc-peering-connection-state", "application/json",
			strings.NewReader(`{"vpcPeeringConnectionId":"*","pendingObservations":1}`))
		require.NoError(t, err)
		require.NoError(t, resp.Body.Close())
		w := world{ts: ts, state: state, vpc1: ec2CreateVPC(t, ts, "10.1.0.0/16")}
		for i := range peers {
			var doc struct {
				ID string `xml:"vpcPeeringConnection>vpcPeeringConnectionId"`
			}
			ec2FleetXML(t, ts, map[string]string{"Action": "CreateVpcPeeringConnection", "VpcId": w.vpc1,
				"PeerVpcId": ec2CreateVPC(t, ts, fmt.Sprintf("10.%d.0.0/16", 10+i))}, &doc)
			w.ids = append(w.ids, doc.ID)
		}
		slices.Sort(w.ids)
		// Each connection is accepted and its countdown spent, so it reports active.
		w.codes(t)
		for _, id := range w.ids {
			ec2OK(t, ts, pcxAct("AcceptVpcPeeringConnection", id))
		}
		w.codes(t)
		require.Equal(t, slices.Repeat([]string{"active"}, peers), w.codes(t))
		return w
	}
	refused := func(t *testing.T, w world, rules ...pcxFaultRule) {
		t.Helper()
		w.state.arm(rules...)
		status, _ := pcxRegionCall(t, w.ts, "us-east-1", map[string]string{"Action": "DeleteVpc", "VpcId": w.vpc1})
		w.state.arm()
		require.Equal(t, http.StatusInternalServerError, status)
		var vpcs struct {
			IDs []string `xml:"vpcSet>item>vpcId"`
		}
		ec2FleetXML(t, w.ts, map[string]string{"Action": "DescribeVpcs", "VpcId.1": w.vpc1}, &vpcs)
		assert.Equal(t, []string{w.vpc1}, vpcs.IDs, "the VPC stands")
		assert.Equal(t, slices.Repeat([]string{"active"}, len(w.ids)), w.codes(t),
			"every connection reads as it did, its countdown spent")
	}

	t.Run("a failure marking a connection keeps the VPC", func(t *testing.T) {
		t.Parallel()
		w := build(t, 1)
		refused(t, w, pcxFaultRule{"Put", "pcx:"})
	})
	t.Run("a failure marking the second connection takes back the first", func(t *testing.T) {
		t.Parallel()
		w := build(t, 2)
		refused(t, w, pcxFaultRule{"Put", "pcx:123456789012/us-east-1/" + w.ids[1]})
	})
	t.Run("a failure after the marks restores the connections", func(t *testing.T) {
		t.Parallel()
		w := build(t, 2)
		refused(t, w, pcxFaultRule{"Delete", "vpc:"})
		ec2OK(t, w.ts, map[string]string{"Action": "DeleteVpc", "VpcId": w.vpc1})
		assert.Equal(t, []string{"deleting", "deleting"}, w.codes(t), "a retry deletes them")
	})
	t.Run("a failed restore is reported", func(t *testing.T) {
		t.Parallel()
		w := build(t, 1)
		w.state.arm(pcxFaultRule{"Delete", "vpc:"}, pcxFaultRule{"Put", "observed:"})
		status, _ := pcxRegionCall(t, w.ts, "us-east-1", map[string]string{"Action": "DeleteVpc", "VpcId": w.vpc1})
		w.state.arm()
		assert.Equal(t, http.StatusInternalServerError, status)
	})
}

// pcxVpcWorld is a VPC peered with others in the default account and Region, on a store a test
// can fault.
type pcxVpcWorld struct {
	ts    *httptest.Server
	state *pcxFaultState
	vpc1  string
	ids   []string
}

// codes describes every connection in the default account and Region and returns their status
// codes, in ID order.
func (w pcxVpcWorld) codes(t *testing.T) []string {
	t.Helper()
	var doc struct {
		Codes []string `xml:"vpcPeeringConnectionSet>item>status>code"`
	}
	ec2FleetXML(t, w.ts, map[string]string{"Action": "DescribeVpcPeeringConnections"}, &doc)
	return doc.Codes
}
