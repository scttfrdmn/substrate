package emulator_test

import (
	"encoding/xml"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/scttfrdmn/substrate/emulator"
)

// RunInstances and CreateNetworkInterface ClientToken idempotency (#1758, #1739).

// ec2TokenCtx returns a request context for account and region whose mint is seeded with seed, as
// the server seeds each request's mint with that request's id.
func ec2TokenCtx(account, region, seed string) *emulator.RequestContext {
	return &emulator.RequestContext{AccountID: account, Region: region, RequestID: seed, IDs: emulator.NewIDMint(seed)}
}

// ec2TokenCall sends one EC2 action through p as ctx and returns the response or the AWS error.
func ec2TokenCall(t *testing.T, p *emulator.EC2Plugin, ctx *emulator.RequestContext, action string, params map[string]string) (*emulator.AWSResponse, *emulator.AWSError) {
	t.Helper()
	full := map[string]string{"Action": action, "Version": "2016-11-15"}
	maps.Copy(full, params)
	resp, err := p.HandleRequest(ctx, &emulator.AWSRequest{Service: "ec2", Operation: action, Path: "/", Params: full})
	if err != nil {
		var awsErr *emulator.AWSError
		require.Truef(t, errors.As(err, &awsErr), "%s: %v is not an AWS error", action, err)
		return nil, awsErr
	}
	require.Equal(t, http.StatusOK, resp.StatusCode, "%s: %s", action, resp.Body)
	return resp, nil
}

// ec2TokenLaunch is one RunInstances response, decoded.
type ec2TokenLaunch struct {
	ReservationID string `xml:"reservationId"`
	Instances     []struct {
		InstanceID  string `xml:"instanceId"`
		ClientToken string `xml:"clientToken"`
		State       string `xml:"instanceState>name"`
	} `xml:"instancesSet>item"`
}

// ids returns the launch's instance IDs in response order.
func (l ec2TokenLaunch) ids() []string {
	out := make([]string, 0, len(l.Instances))
	for _, inst := range l.Instances {
		out = append(out, inst.InstanceID)
	}
	return out
}

// ec2TokenRun sends RunInstances with the test image and params through p as ctx, failing on a
// refusal, and decodes the response.
func ec2TokenRun(t *testing.T, p *emulator.EC2Plugin, ctx *emulator.RequestContext, params map[string]string) ec2TokenLaunch {
	t.Helper()
	full := map[string]string{"ImageId": emulator.BundledImageID(ctx.Region, ec2TestImageParameter), "MinCount": "1", "MaxCount": "1"}
	maps.Copy(full, params)
	resp, awsErr := ec2TokenCall(t, p, ctx, "RunInstances", full)
	require.Nil(t, awsErr, "RunInstances")
	var out ec2TokenLaunch
	require.NoError(t, xml.Unmarshal(resp.Body, &out), "decode RunInstances: %s", resp.Body)
	return out
}

// ec2TokenInstanceCount returns how many instances the account holds in the region.
func ec2TokenInstanceCount(t *testing.T, p *emulator.EC2Plugin, account, region string) int {
	t.Helper()
	resp, awsErr := ec2TokenCall(t, p, ec2TokenCtx(account, region, "req-count"), "DescribeInstances", nil)
	require.Nil(t, awsErr)
	return strings.Count(string(resp.Body), "<instanceId>")
}

// ec2AssertMintUntouched asserts that nothing was drawn from m, on its own ordinal or on the
// interface stream a launch draws from: the next draw from each is a fresh mint's first.
func ec2AssertMintUntouched(t *testing.T, m *emulator.IDMint, seed string) {
	t.Helper()
	fresh := emulator.NewIDMint(seed)
	assert.Equal(t, fresh.Hex(8), m.Hex(8), "the request's own mint advanced")
	assert.Equal(t, fresh.Stream("eni").Hex(8), m.Stream("eni").Hex(8), "the request's interface stream advanced")
}

const ec2TestImageParameter = "/aws/service/ami-amazon-linux-latest/al2023-ami-kernel-default-x86_64"

func TestEC2RunInstances_ARetryWithTheSameTokenAnswersTheFirstReservation(t *testing.T) {
	t.Parallel()
	p, first, _ := setupEC2WirePlugin(t)
	params := map[string]string{"ClientToken": "tok-1", "InstanceType": "t3.micro", "MaxCount": "2"}

	launched := ec2TokenRun(t, p, first, params)
	require.Len(t, launched.Instances, 2)
	for _, inst := range launched.Instances {
		assert.Equal(t, "tok-1", inst.ClientToken, "the launch echoes its token on each instance")
		assert.Equal(t, "pending", inst.State, "a launch reports pending")
	}

	const seed = "req-retry"
	retry := ec2TokenCtx(ec2WireAccount, ec2WireRegion, seed)
	again := ec2TokenRun(t, p, retry, params)
	assert.Equal(t, launched.ReservationID, again.ReservationID, "the retry answers the first reservation")
	assert.Equal(t, launched.ids(), again.ids(), "with the first launch's instances, in order")
	for _, inst := range again.Instances {
		assert.Equal(t, "tok-1", inst.ClientToken)
		assert.Equal(t, "running", inst.State, "as they are now: an unseeded launch has settled")
	}
	ec2AssertMintUntouched(t, retry.IDs, seed)
	assert.Equal(t, 2, ec2TokenInstanceCount(t, p, ec2WireAccount, ec2WireRegion), "and launches nothing")

	described, awsErr := ec2TokenCall(t, p, first, "DescribeInstances", map[string]string{"InstanceId.1": launched.ids()[0]})
	require.Nil(t, awsErr)
	assert.Contains(t, string(described.Body), "<clientToken>tok-1</clientToken>", "DescribeInstances reports the token")
}

func TestEC2RunInstances_ATokenSeenWithOtherParametersIsAMismatch(t *testing.T) {
	t.Parallel()
	p, ctx, _ := setupEC2WirePlugin(t)
	ec2TokenRun(t, p, ctx, map[string]string{"ClientToken": "tok-m", "InstanceType": "t3.micro"})

	const seed = "req-mismatch"
	other := ec2TokenCtx(ec2WireAccount, ec2WireRegion, seed)
	_, awsErr := ec2TokenCall(t, p, other, "RunInstances", map[string]string{
		"ImageId": ec2TestImage, "MinCount": "1", "MaxCount": "1", "ClientToken": "tok-m", "InstanceType": "t3.small",
	})
	require.NotNil(t, awsErr)
	assert.Equal(t, "IdempotentParameterMismatch", awsErr.Code)
	assert.Equal(t, http.StatusBadRequest, awsErr.HTTPStatus)
	assert.Equal(t, "Arguments on this idempotent request are inconsistent with arguments used in previous request(s).", awsErr.Message)
	ec2AssertMintUntouched(t, other.IDs, seed)
	assert.Equal(t, 1, ec2TokenInstanceCount(t, p, ec2WireAccount, ec2WireRegion))
}

func TestEC2RunInstances_AFailedLaunchRecordsNoToken(t *testing.T) {
	t.Parallel()
	p, ctx, _ := setupEC2WirePlugin(t)
	params := map[string]string{
		"ImageId": ec2TestImage, "MinCount": "1", "MaxCount": "1",
		"ClientToken": "tok-f", "LaunchTemplate.LaunchTemplateName": "later",
	}
	_, awsErr := ec2TokenCall(t, p, ctx, "RunInstances", params)
	require.NotNil(t, awsErr, "the template does not exist yet")

	_, awsErr = ec2TokenCall(t, p, ctx, "CreateLaunchTemplate", map[string]string{
		"LaunchTemplateName": "later", "LaunchTemplateData.InstanceType": "t3.small",
	})
	require.Nil(t, awsErr)
	launched := ec2TokenRun(t, p, ctx, params)
	assert.Len(t, launched.Instances, 1, "the same request, retried after its failure, launches")
}

func TestEC2RunInstances_TokensAreScopedToAccountRegionAndZone(t *testing.T) {
	t.Parallel()
	p, ctx, _ := setupEC2WirePlugin(t)
	base := map[string]string{"ClientToken": "tok-s", "InstanceType": "t3.micro"}
	first := ec2TokenRun(t, p, ctx, base)

	otherAccount := ec2TokenRun(t, p, ec2TokenCtx("210987654321", ec2WireRegion, "req-acct"), base)
	assert.NotEqual(t, first.ReservationID, otherAccount.ReservationID, "another account launches its own")

	otherRegion := ec2TokenRun(t, p, ec2TokenCtx(ec2WireAccount, "us-west-2", "req-region"), base)
	assert.NotEqual(t, first.ReservationID, otherRegion.ReservationID, "another Region launches its own")

	// A token naming a zone is zonal: the same token launches once per zone, and a request naming
	// the zone through its subnet is the same request as one naming it through Placement.
	zoneA := map[string]string{"ClientToken": "tok-z", "InstanceType": "t3.micro", "Placement.AvailabilityZone": "us-east-1a"}
	inA := ec2TokenRun(t, p, ctx, zoneA)
	zoneB := maps.Clone(zoneA)
	zoneB["Placement.AvailabilityZone"] = "us-east-1b"
	inB := ec2TokenRun(t, p, ctx, zoneB)
	assert.NotEqual(t, inA.ReservationID, inB.ReservationID, "the same token launches again in another zone")
	assert.Equal(t, inA.ReservationID, ec2TokenRun(t, p, ctx, zoneA).ReservationID, "and once in each")

	vpc := ec2WireElement(t, "CreateVpc", ec2Wire(t, p, ctx, "CreateVpc", map[string]string{"CidrBlock": "10.9.0.0/16"}), "vpcId")
	subnet := ec2WireElement(t, "CreateSubnet", ec2Wire(t, p, ctx, "CreateSubnet", map[string]string{
		"VpcId": vpc, "CidrBlock": "10.9.1.0/24", "AvailabilityZone": "us-east-1c",
	}), "subnetId")
	viaSubnet := map[string]string{"ClientToken": "tok-sub", "InstanceType": "t3.micro", "SubnetId": subnet}
	inC := ec2TokenRun(t, p, ctx, viaSubnet)
	alsoPlaced := maps.Clone(viaSubnet)
	alsoPlaced["Placement.AvailabilityZone"] = "us-east-1c"
	assert.Equal(t, inC.ReservationID, ec2TokenRun(t, p, ctx, alsoPlaced).ReservationID,
		"the zone is not one of the compared parameters")
	elsewhere := maps.Clone(viaSubnet)
	elsewhere["Placement.AvailabilityZone"] = "us-east-1b"
	_, awsErr := ec2TokenCall(t, p, ctx, "RunInstances", withImage(elsewhere))
	require.NotNil(t, awsErr, "the subnet's token, named with another zone, is the same token with other parameters")
	assert.Equal(t, "IdempotentParameterMismatch", awsErr.Code)
	viaInterface := map[string]string{
		"ClientToken": "tok-sub", "InstanceType": "t3.micro",
		"NetworkInterface.1.DeviceIndex": "0", "NetworkInterface.1.SubnetId": subnet,
	}
	_, awsErr = ec2TokenCall(t, p, ctx, "RunInstances", withImage(viaInterface))
	require.NotNil(t, awsErr, "the primary interface's subnet names the same zone, so this is the same token with other parameters")
	assert.Equal(t, "IdempotentParameterMismatch", awsErr.Code)

	// So does another subnet in that zone.
	sibling := ec2WireElement(t, "CreateSubnet", ec2Wire(t, p, ctx, "CreateSubnet", map[string]string{
		"VpcId": vpc, "CidrBlock": "10.9.2.0/24", "AvailabilityZone": "us-east-1c",
	}), "subnetId")
	viaSibling := maps.Clone(viaSubnet)
	viaSibling["SubnetId"] = sibling
	_, awsErr = ec2TokenCall(t, p, ctx, "RunInstances", withImage(viaSibling))
	require.NotNil(t, awsErr, "another subnet in the zone is the same token with other parameters")
	assert.Equal(t, "IdempotentParameterMismatch", awsErr.Code)
}

// TestEC2RunInstances_ARetryFindsItsTokenAfterItsSubnetIsDeleted pins that a zonal token's scope is
// read off the request: once the subnet is gone its zone cannot be read, and the retry still
// answers the first reservation, drawing nothing.
func TestEC2RunInstances_ARetryFindsItsTokenAfterItsSubnetIsDeleted(t *testing.T) {
	t.Parallel()
	p, ctx, _ := setupEC2WirePlugin(t)
	vpc := ec2WireElement(t, "CreateVpc", ec2Wire(t, p, ctx, "CreateVpc", map[string]string{"CidrBlock": "10.8.0.0/16"}), "vpcId")
	subnet := ec2WireElement(t, "CreateSubnet", ec2Wire(t, p, ctx, "CreateSubnet", map[string]string{
		"VpcId": vpc, "CidrBlock": "10.8.1.0/24", "AvailabilityZone": "us-east-1b",
	}), "subnetId")
	type launch struct {
		name     string
		params   map[string]string
		launched ec2TokenLaunch
	}
	launches := []launch{
		{name: "SubnetId", params: map[string]string{"SubnetId": subnet}},
		{name: "primary interface", params: map[string]string{
			"NetworkInterface.1.DeviceIndex": "0", "NetworkInterface.1.SubnetId": subnet,
		}},
	}
	for i := range launches {
		l := &launches[i]
		l.params["ClientToken"], l.params["InstanceType"] = "tok-gone-"+l.name, "t3.micro"
		l.launched = ec2TokenRun(t, p, ctx, l.params)
		_, awsErr := ec2TokenCall(t, p, ctx, "TerminateInstances", map[string]string{"InstanceId.1": l.launched.ids()[0]})
		require.Nil(t, awsErr, "%s: TerminateInstances", l.name)
	}
	_, awsErr := ec2TokenCall(t, p, ctx, "DeleteSubnet", map[string]string{"SubnetId": subnet})
	require.Nil(t, awsErr, "DeleteSubnet")

	for _, l := range launches {
		const seed = "req-gone"
		retry := ec2TokenCtx(ec2WireAccount, ec2WireRegion, seed)
		again := ec2TokenRun(t, p, retry, l.params)
		assert.Equal(t, l.launched.ReservationID, again.ReservationID, "%s: the retry answers the first reservation", l.name)
		assert.Equal(t, l.launched.ids(), again.ids(), l.name)
		assert.Equal(t, "terminated", again.Instances[0].State, "%s: as it is now", l.name)
		ec2AssertMintUntouched(t, retry.IDs, seed)

		// The zone the launch was made in is still compared when the request names one.
		elsewhere := maps.Clone(l.params)
		elsewhere["Placement.AvailabilityZone"] = "us-east-1a"
		_, awsErr := ec2TokenCall(t, p, ctx, "RunInstances", withImage(elsewhere))
		require.NotNil(t, awsErr, "%s: another zone is the same token with other parameters", l.name)
		assert.Equal(t, "IdempotentParameterMismatch", awsErr.Code, l.name)
	}
}

// withImage returns params with the test image added.
func withImage(params map[string]string) map[string]string {
	out := map[string]string{"ImageId": ec2TestImage, "MinCount": "1", "MaxCount": "1"}
	maps.Copy(out, params)
	return out
}

func TestEC2RunInstances_TheClientTokenFilterSelectsTheLaunch(t *testing.T) {
	t.Parallel()
	p, ctx, _ := setupEC2WirePlugin(t)
	tagged := ec2TokenRun(t, p, ctx, map[string]string{"ClientToken": "tok-filter"})
	ec2TokenRun(t, p, ctx, nil)
	ec2TokenRun(t, p, ctx, map[string]string{"ClientToken": "tok-other"})

	for _, tc := range []struct {
		value string
		want  int
	}{
		{"tok-filter", 1},
		{"tok-*", 2},
		{"nothing", 0},
	} {
		resp, awsErr := ec2TokenCall(t, p, ctx, "DescribeInstances", map[string]string{
			"Filter.1.Name": "client-token", "Filter.1.Value.1": tc.value,
		})
		require.Nil(t, awsErr)
		assert.Equalf(t, tc.want, strings.Count(string(resp.Body), "<instanceId>"), "client-token=%s", tc.value)
		if tc.value == "tok-filter" {
			assert.Contains(t, string(resp.Body), tagged.ids()[0])
		}
	}
}

func TestEC2RunInstances_AnInvalidTokenIsRefused(t *testing.T) {
	t.Parallel()
	p, ctx, _ := setupEC2WirePlugin(t)
	for _, token := range []string{strings.Repeat("x", 65), "tab\there"} {
		_, awsErr := ec2TokenCall(t, p, ctx, "RunInstances", withImage(map[string]string{"ClientToken": token}))
		require.NotNilf(t, awsErr, "token %q", token)
		assert.Equal(t, "InvalidParameterValue", awsErr.Code)
	}
	ec2TokenRun(t, p, ctx, map[string]string{"ClientToken": strings.Repeat("y", 64)})
}

// TestEC2RunInstances_ConcurrentRetriesLaunchOnce sends one token from many goroutines at once:
// exactly one launches and every other answers its reservation.
func TestEC2RunInstances_ConcurrentRetriesLaunchOnce(t *testing.T) {
	t.Parallel()
	p, _, _ := setupEC2WirePlugin(t)
	const n = 16
	reservations := make([]string, n)
	errs := make([]error, n)
	var wg sync.WaitGroup
	for i := range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ctx := ec2TokenCtx(ec2WireAccount, ec2WireRegion, fmt.Sprintf("req-race-%d", i))
			resp, err := p.HandleRequest(ctx, &emulator.AWSRequest{Service: "ec2", Operation: "RunInstances", Path: "/",
				Params: map[string]string{
					"Action": "RunInstances", "ImageId": ec2TestImage, "MinCount": "1", "MaxCount": "1", "ClientToken": "tok-race",
				}})
			if err != nil {
				errs[i] = err
				return
			}
			var out ec2TokenLaunch
			errs[i] = xml.Unmarshal(resp.Body, &out)
			reservations[i] = out.ReservationID
		}()
	}
	wg.Wait()
	for i := range n {
		require.NoError(t, errs[i], "request %d", i)
		assert.Equal(t, reservations[0], reservations[i], "request %d answered another reservation", i)
	}
	assert.Equal(t, 1, ec2TokenInstanceCount(t, p, ec2WireAccount, ec2WireRegion), "one launch")
}

func TestEC2RunInstances_ARetryReportsASeededTransitionWithoutSpendingIt(t *testing.T) {
	t.Parallel()
	ts := newEC2TestServerFrozenClock(t)
	ec2SeedInstanceState(t, ts, `{"instanceId":"*","transientObservations":2}`)
	params := map[string]string{"Action": "RunInstances", "ImageId": ec2TestImage, "MinCount": "1", "MaxCount": "1", "ClientToken": "tok-seed"}
	runInstance(t, ts, params)

	resp := ec2Request(t, ts, params)
	defer resp.Body.Close() //nolint:errcheck
	var retried ec2TokenLaunch
	require.NoError(t, xml.NewDecoder(resp.Body).Decode(&retried))
	require.Len(t, retried.Instances, 1)
	assert.Equal(t, "pending", retried.Instances[0].State, "the seeded countdown has not run")
	assert.Equal(t, []string{"pending", "pending"},
		[]string{describeInstanceState(t, ts, retried.ids()[0]), describeInstanceState(t, ts, retried.ids()[0])},
		"and the retry spent none of it")
	assert.Equal(t, "running", describeInstanceState(t, ts, retried.ids()[0]))
}

// describeInstanceState returns the state DescribeInstances reports for id, one observation.
func describeInstanceState(t *testing.T, ts *httptest.Server, id string) string {
	t.Helper()
	body := ec2ReadOK(t, ts, map[string]string{"Action": "DescribeInstances", "InstanceId.1": id})
	var out struct {
		State string `xml:"reservationSet>item>instancesSet>item>instanceState>name"`
	}
	require.NoError(t, xml.Unmarshal(body, &out))
	return out.State
}

// TestEC2RunInstances_ARecordedRetryReplaysIdentically records a launch and its retry, then
// replays the stream: the replayed retry launches nothing and answers what the recording did.
func TestEC2RunInstances_ARecordedRetryReplaysIdentically(t *testing.T) {
	t.Parallel()
	ts := emulator.StartTestServer(t, emulator.WithRecordedBodies())
	ts.FreezeTime()
	params := url.Values{"ImageId": {ec2TestImage}, "MinCount": {"1"}, "MaxCount": {"1"}, "ClientToken": {"tok-replay"}}
	first := natReplayElement(t, ts, "RunInstances", params, "reservationId")
	require.Equal(t, first, natReplayElement(t, ts, "RunInstances", params, "reservationId"))
	ec2ReplayCall(t, ts, "DescribeInstances", nil)

	results, err := pipelineReplayEngine(ts, emulator.ReplayPipeline{}).Replay(t.Context(), replayStreamID)
	require.NoError(t, err)
	assert.Zero(t, results.FailedEvents)
	assert.Empty(t, results.Differences, "the replayed retry answers the recorded one: %s", replayDifferenceSummary(results))
	keys, err := ts.StateManager().List(t.Context(), "ec2", "instance:")
	require.NoError(t, err)
	assert.Len(t, keys, 1, "the replayed retry launched nothing")
}

func TestEC2RunInstances_AStoreFaultOnTheTokenIsAnError(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		arm    func(*cfFaultStateManager)
		params map[string]string
	}{
		{"token read", func(m *cfFaultStateManager) { m.failGet = "run_token:" }, nil},
		{"corrupt token", func(m *cfFaultStateManager) { m.corruptGet = "run_token:" }, nil},
		{"token write", func(m *cfFaultStateManager) { m.failPut = "run_token:" }, nil},
		{"zone subnet read", func(m *cfFaultStateManager) { m.failGet = "subnet:" }, map[string]string{"SubnetId": "subnet-0123456789abcdef0"}},
		{"corrupt zone subnet", func(m *cfFaultStateManager) { m.corruptGet = "subnet:" }, map[string]string{"SubnetId": "subnet-0123456789abcdef0"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			fault := &cfFaultStateManager{inner: emulator.NewMemoryStateManager()}
			ts := newEC2TestServerWithState(t, fault)
			params := map[string]string{"Action": "RunInstances", "ImageId": ec2TestImage, "MinCount": "1", "MaxCount": "1", "ClientToken": "tok-fault"}
			maps.Copy(params, tc.params)
			runInstance(t, ts, map[string]string{"ImageId": ec2TestImage}) // seeds the default VPC before the fault is armed
			tc.arm(fault)
			status, _, msg := ec2ErrorDetail(t, ts, params)
			assert.GreaterOrEqualf(t, status, http.StatusInternalServerError, "%s: %s", tc.name, msg)
		})
	}
}

// TestEC2RunInstances_AMissingInstanceUnderATokenIsAnError covers a token whose record names an
// instance state does not hold, which no sequence of requests produces.
func TestEC2RunInstances_AMissingInstanceUnderATokenIsAnError(t *testing.T) {
	t.Parallel()
	p, ctx, state := setupEC2WirePlugin(t)
	launched := ec2TokenRun(t, p, ctx, map[string]string{"ClientToken": "tok-gone"})
	require.NoError(t, state.Delete(t.Context(), "ec2", "instance:"+ec2WireAccount+"/"+ec2WireRegion+"/"+launched.ids()[0]))
	_, err := p.HandleRequest(ctx, &emulator.AWSRequest{Service: "ec2", Operation: "RunInstances", Path: "/",
		Params: withImage(map[string]string{"Action": "RunInstances", "ClientToken": "tok-gone"})})
	require.Error(t, err)
	var awsErr *emulator.AWSError
	assert.False(t, errors.As(err, &awsErr), "an internal error, not a published refusal: %v", err)
}

// ec2TokenENI creates a network interface in subnet through p as ctx with params and returns its
// ID and the response body.
func ec2TokenENI(t *testing.T, p *emulator.EC2Plugin, ctx *emulator.RequestContext, params map[string]string) (string, string) {
	t.Helper()
	resp, awsErr := ec2TokenCall(t, p, ctx, "CreateNetworkInterface", params)
	require.Nil(t, awsErr, "CreateNetworkInterface")
	return ec2WireElement(t, "CreateNetworkInterface", resp.Body, "networkInterfaceId"), string(resp.Body)
}

func TestEC2CreateNetworkInterface_ClientTokenMakesTheCreateIdempotent(t *testing.T) {
	t.Parallel()
	p, ctx, _ := setupEC2WirePlugin(t)
	vpc := ec2WireElement(t, "CreateVpc", ec2Wire(t, p, ctx, "CreateVpc", map[string]string{"CidrBlock": "10.8.0.0/16"}), "vpcId")
	subnet := ec2WireElement(t, "CreateSubnet", ec2Wire(t, p, ctx, "CreateSubnet", map[string]string{
		"VpcId": vpc, "CidrBlock": "10.8.1.0/24",
	}), "subnetId")
	params := map[string]string{"SubnetId": subnet, "Description": "retried", "ClientToken": "eni-tok"}

	id, body := ec2TokenENI(t, p, ctx, params)
	assert.Contains(t, body, "<clientToken>eni-tok</clientToken>", "the token is echoed")

	const seed = "req-eni-retry"
	retry := ec2TokenCtx(ec2WireAccount, ec2WireRegion, seed)
	again, body := ec2TokenENI(t, p, retry, params)
	assert.Equal(t, id, again, "the retry answers the first interface")
	assert.Contains(t, body, "<clientToken>eni-tok</clientToken>")
	ec2AssertMintUntouched(t, retry.IDs, seed)
	described, awsErr := ec2TokenCall(t, p, ctx, "DescribeNetworkInterfaces", map[string]string{"Filter.1.Name": "subnet-id", "Filter.1.Value.1": subnet})
	require.Nil(t, awsErr)
	assert.Equal(t, 1, strings.Count(string(described.Body), "<networkInterfaceId>"), "one interface: %s", described.Body)

	// A request without the token is a new create, and the token sent to RunInstances is a
	// different token.
	withoutToken := maps.Clone(params)
	delete(withoutToken, "ClientToken")
	other, body := ec2TokenENI(t, p, ctx, withoutToken)
	assert.NotEqual(t, id, other)
	assert.NotContains(t, body, "<clientToken>")
	ec2TokenRun(t, p, ctx, map[string]string{"ClientToken": "eni-tok"})

	changed := maps.Clone(params)
	changed["Description"] = "different"
	_, awsErr = ec2TokenCall(t, p, ctx, "CreateNetworkInterface", changed)
	require.NotNil(t, awsErr)
	assert.Equal(t, "IdempotentParameterMismatch", awsErr.Code)

	_, awsErr = ec2TokenCall(t, p, ctx, "DeleteNetworkInterface", map[string]string{"NetworkInterfaceId": id})
	require.Nil(t, awsErr)
	_, awsErr = ec2TokenCall(t, p, ctx, "CreateNetworkInterface", params)
	require.NotNil(t, awsErr, "a retry whose interface was deleted")
	assert.Equal(t, "InvalidNetworkInterfaceID.NotFound", awsErr.Code)

	_, awsErr = ec2TokenCall(t, p, ctx, "CreateNetworkInterface", map[string]string{"SubnetId": subnet, "ClientToken": strings.Repeat("z", 65)})
	require.NotNil(t, awsErr)
	assert.Equal(t, "InvalidParameterValue", awsErr.Code)
}

func TestEC2CreateNetworkInterface_AStoreFaultOnTheTokenIsAnError(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		arm  func(*cfFaultStateManager)
	}{
		{"token read", func(m *cfFaultStateManager) { m.failGet = "eni_token:" }},
		{"token write", func(m *cfFaultStateManager) { m.failPut = "eni_token:" }},
		{"interface read on retry", func(m *cfFaultStateManager) { m.failGet = "/eni-" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			fault := &cfFaultStateManager{inner: emulator.NewMemoryStateManager()}
			ts := newEC2TestServerWithState(t, fault)
			subnet := ec2CreateSubnetIn(t, ts, ec2CreateVPC(t, ts, "10.7.0.0/16"), "10.7.1.0/24")
			params := map[string]string{"Action": "CreateNetworkInterface", "SubnetId": subnet, "ClientToken": "tok-eni-fault"}
			if tc.name == "interface read on retry" {
				resp := ec2Request(t, ts, params)
				require.Equal(t, http.StatusOK, resp.StatusCode)
				require.NoError(t, resp.Body.Close())
			}
			tc.arm(fault)
			status, _, msg := ec2ErrorDetail(t, ts, params)
			assert.GreaterOrEqualf(t, status, http.StatusInternalServerError, "%s: %s", tc.name, msg)
		})
	}
}
