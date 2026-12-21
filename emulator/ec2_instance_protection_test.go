package emulator_test

import (
	"encoding/json"
	"encoding/xml"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/scttfrdmn/substrate/emulator"
)

// Instance-initiated shutdown behavior, stop protection, EBS optimization and the instance's
// source/destination check (#1738).

// recordedAttributes is the four attributes #1738 records, as DescribeInstanceAttribute reports
// them.
type recordedAttributes struct {
	ShutdownBehavior, DisableAPIStop, EbsOptimized, SourceDestCheck string
}

// describeRecordedAttributes reads the four attributes off instID, one DescribeInstanceAttribute
// each, requiring each to be present.
func describeRecordedAttributes(t *testing.T, ts *httptest.Server, instID string) recordedAttributes {
	t.Helper()
	read := func(attr string) string {
		body := ec2ReadOK(t, ts, map[string]string{"Action": "DescribeInstanceAttribute", "InstanceId": instID, "Attribute": attr})
		var doc struct {
			Items []struct {
				XMLName xml.Name
				Value   *string `xml:"value"`
			} `xml:",any"`
		}
		require.NoError(t, xml.Unmarshal(body, &doc), "%s: %s", attr, body)
		for _, item := range doc.Items {
			if item.XMLName.Local == attr {
				require.NotNilf(t, item.Value, "%s has no <value>: %s", attr, body)
				return *item.Value
			}
		}
		t.Fatalf("DescribeInstanceAttribute(%s) reported no <%s>: %s", attr, attr, body)
		return ""
	}
	return recordedAttributes{
		ShutdownBehavior: read("instanceInitiatedShutdownBehavior"),
		DisableAPIStop:   read("disableApiStop"),
		EbsOptimized:     read("ebsOptimized"),
		SourceDestCheck:  read("sourceDestCheck"),
	}
}

func TestEC2_InstanceAttribute_RecordedAttributes(t *testing.T) {
	t.Parallel()
	ts := newEC2TestServer(t)
	createLaunchTemplate(t, ts, "protected", map[string]string{
		"LaunchTemplateData.ImageId":                           ec2TestImage,
		"LaunchTemplateData.DisableApiStop":                    "true",
		"LaunchTemplateData.EbsOptimized":                      "true",
		"LaunchTemplateData.InstanceInitiatedShutdownBehavior": "terminate",
	})

	for _, tc := range []struct {
		name   string
		params map[string]string
		want   recordedAttributes
	}{
		{"published defaults", map[string]string{"ImageId": ec2TestImage},
			recordedAttributes{"stop", "false", "false", "true"}},
		{"stated on the launch", map[string]string{
			"ImageId": ec2TestImage, "InstanceInitiatedShutdownBehavior": "terminate",
			"DisableApiStop": "true", "EbsOptimized": "true",
		}, recordedAttributes{"terminate", "true", "true", "true"}},
		{"from a launch template", map[string]string{"LaunchTemplate.LaunchTemplateName": "protected"},
			recordedAttributes{"terminate", "true", "true", "true"}},
		{"the request over the template", map[string]string{
			"LaunchTemplate.LaunchTemplateName": "protected", "InstanceInitiatedShutdownBehavior": "stop",
			"DisableApiStop": "false", "EbsOptimized": "false",
		}, recordedAttributes{"stop", "false", "false", "true"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			id := runInstance(t, ts, tc.params)
			assert.Equal(t, tc.want, describeRecordedAttributes(t, ts, id))
		})
	}
}

func TestEC2_InstanceAttribute_ModifyRecordedAttributes(t *testing.T) {
	t.Parallel()
	ts := newEC2TestServer(t)
	id := runInstance(t, ts, map[string]string{"ImageId": ec2TestImage})
	// EbsOptimized is modifiable only on a stopped instance, and stop protection, once set,
	// refuses the stop, so the instance is stopped first.
	stopInstance(t, ts, id)

	for _, params := range []map[string]string{
		{"EbsOptimized.Value": "true"},
		{"InstanceInitiatedShutdownBehavior.Value": "terminate"},
		{"DisableApiStop.Value": "true"},
		{"SourceDestCheck.Value": "false"},
	} {
		params["Action"], params["InstanceId"] = "ModifyInstanceAttribute", id
		ec2ReadOK(t, ts, params)
	}
	assert.Equal(t, recordedAttributes{"terminate", "true", "true", "false"}, describeRecordedAttributes(t, ts, id))

	// DescribeInstances agrees, for the instance and for its primary interface, and its filters
	// select on what it reports.
	body := string(ec2ReadOK(t, ts, map[string]string{"Action": "DescribeInstances", "InstanceId.1": id}))
	var out struct {
		EbsOptimized    string `xml:"reservationSet>item>instancesSet>item>ebsOptimized"`
		SourceDestCheck string `xml:"reservationSet>item>instancesSet>item>sourceDestCheck"`
		Interface       string `xml:"reservationSet>item>instancesSet>item>networkInterfaceSet>item>sourceDestCheck"`
	}
	require.NoError(t, xml.Unmarshal([]byte(body), &out))
	assert.Equal(t, "true", out.EbsOptimized)
	assert.Equal(t, "false", out.SourceDestCheck)
	assert.Equal(t, "false", out.Interface, "the instance's sourceDestCheck is its primary interface's")

	other := runInstance(t, ts, map[string]string{"ImageId": ec2TestImage})
	for _, tc := range []struct {
		filter, value, want, notWant string
	}{
		{"ebs-optimized", "true", id, other},
		{"ebs-optimized", "false", other, id},
		{"source-dest-check", "false", id, other},
		{"source-dest-check", "true", other, id},
	} {
		body := string(ec2ReadOK(t, ts, map[string]string{
			"Action": "DescribeInstances", "Filter.1.Name": tc.filter, "Filter.1.Value.1": tc.value,
		}))
		assert.Containsf(t, body, tc.want, "%s=%s", tc.filter, tc.value)
		assert.NotContainsf(t, body, tc.notWant, "%s=%s", tc.filter, tc.value)
	}

	// And the setting is the interface's: ModifyNetworkInterfaceAttribute turns it back on.
	eni := ec2WireElementIn(t, body, "networkInterfaceId")
	ec2ReadOK(t, ts, map[string]string{
		"Action": "ModifyNetworkInterfaceAttribute", "NetworkInterfaceId": eni, "SourceDestCheck.Value": "true",
	})
	assert.Equal(t, "true", describeRecordedAttributes(t, ts, id).SourceDestCheck)
}

// ec2WireElementIn returns the text of the first element named name in body.
func ec2WireElementIn(t *testing.T, body, name string) string {
	t.Helper()
	start := strings.Index(body, "<"+name+">")
	require.GreaterOrEqualf(t, start, 0, "no <%s>: %s", name, body)
	rest := body[start+len(name)+2:]
	return rest[:strings.Index(rest, "<")]
}

func TestEC2_InstanceAttribute_InvalidValuesAreRefused(t *testing.T) {
	t.Parallel()
	ts := newEC2TestServer(t)
	id := runInstance(t, ts, map[string]string{"ImageId": ec2TestImage})
	for _, tc := range []struct {
		name   string
		params map[string]string
		msg    string
	}{
		{"RunInstances", map[string]string{
			"Action": "RunInstances", "ImageId": ec2TestImage, "MinCount": "1", "MaxCount": "1",
			"InstanceInitiatedShutdownBehavior": "halt",
		}, "Value (halt) for parameter InstanceInitiatedShutdownBehavior is invalid. Valid values: stop, terminate."},
		{"ModifyInstanceAttribute", map[string]string{
			"Action": "ModifyInstanceAttribute", "InstanceId": id, "InstanceInitiatedShutdownBehavior.Value": "halt",
		}, "Value (halt) for parameter InstanceInitiatedShutdownBehavior is invalid. Valid values: stop, terminate."},
		{"CreateLaunchTemplate shutdown behavior", map[string]string{
			"Action": "CreateLaunchTemplate", "LaunchTemplateName": "bad-shutdown",
			"LaunchTemplateData.InstanceInitiatedShutdownBehavior": "halt",
		}, "Value (halt) for parameter LaunchTemplateData.InstanceInitiatedShutdownBehavior is invalid. Valid values: stop, terminate."},
		{"CreateLaunchTemplate boolean", map[string]string{
			"Action": "CreateLaunchTemplate", "LaunchTemplateName": "bad-stop",
			"LaunchTemplateData.DisableApiStop": "yes",
		}, "Value (yes) for parameter LaunchTemplateData.DisableApiStop is invalid. Valid values: true, false."},
	} {
		t.Run(tc.name, func(t *testing.T) {
			status, code, msg := ec2ErrorDetail(t, ts, tc.params)
			assert.Equal(t, http.StatusBadRequest, status)
			assert.Equal(t, "InvalidParameterValue", code)
			assert.Equal(t, tc.msg, msg)
		})
	}
	assert.Equal(t, "stop", describeRecordedAttributes(t, ts, id).ShutdownBehavior, "the refused modification wrote nothing")
}

func TestEC2_StopProtection_RefusesStopAndTermination(t *testing.T) {
	t.Parallel()
	ts := newEC2TestServer(t)
	protected := runInstance(t, ts, map[string]string{"ImageId": ec2TestImage, "DisableApiStop": "true"})
	plain := runInstance(t, ts, map[string]string{"ImageId": ec2TestImage})

	status, code, msg := ec2ErrorDetail(t, ts, map[string]string{
		"Action": "StopInstances", "InstanceId.1": plain, "InstanceId.2": protected,
	})
	assert.Equal(t, http.StatusBadRequest, status)
	assert.Equal(t, "OperationNotPermitted", code)
	assert.Equal(t, "The instance '"+protected+"' may not be stopped. Modify its 'disableApiStop' instance attribute and try again.", msg)
	assert.Equal(t, "running", instanceState(t, ts, plain), "a refused stop stops none of the instances it names")

	status, body := terminateInstances(t, ts, protected)
	assert.Equal(t, http.StatusBadRequest, status)
	assert.Equal(t, "OperationNotPermitted", ec2ErrorCodeOf(t, body))
	assert.Equal(t, "The instance '"+protected+"' may not be terminated. Modify its 'disableApiStop' instance attribute and try again.",
		ec2ErrorMessageOf(t, body))

	// Termination protection is named first when both are set.
	ec2ReadOK(t, ts, map[string]string{"Action": "ModifyInstanceAttribute", "InstanceId": protected, "DisableApiTermination.Value": "true"})
	_, body = terminateInstances(t, ts, protected)
	assert.Contains(t, ec2ErrorMessageOf(t, body), "Modify its 'disableApiTermination' instance attribute")
	ec2ReadOK(t, ts, map[string]string{"Action": "ModifyInstanceAttribute", "InstanceId": protected, "DisableApiTermination.Value": "false"})

	ec2ReadOK(t, ts, map[string]string{"Action": "ModifyInstanceAttribute", "InstanceId": protected, "DisableApiStop.Value": "false"})
	stopInstance(t, ts, protected)
	status, body = terminateInstances(t, ts, protected)
	assert.Equal(t, http.StatusOK, status, body)
}

// ec2ErrorMessageOf extracts the message from an already-read EC2 error document, as
// ec2ErrorCodeOf extracts the code.
func ec2ErrorMessageOf(t *testing.T, body string) string {
	t.Helper()
	var out struct {
		Message string `xml:"Errors>Error>Message"`
	}
	require.NoError(t, xml.Unmarshal([]byte(body), &out), "body was %s", body)
	return out.Message
}

func TestEC2_LaunchTemplate_RecordsStopProtectionEbsAndShutdownBehavior(t *testing.T) {
	t.Parallel()
	ts := newEC2TestServer(t)
	ltID := createLaunchTemplate(t, ts, "lt-attrs", map[string]string{
		"LaunchTemplateData.ImageId":                           ec2TestImage,
		"LaunchTemplateData.DisableApiStop":                    "TRUE",
		"LaunchTemplateData.EbsOptimized":                      "true",
		"LaunchTemplateData.InstanceInitiatedShutdownBehavior": "terminate",
	})
	ec2ReadOK(t, ts, map[string]string{
		"Action": "CreateLaunchTemplateVersion", "LaunchTemplateId": ltID, "SourceVersion": "1",
		"LaunchTemplateData.EbsOptimized": "false",
	})
	bare := createLaunchTemplate(t, ts, "lt-bare", map[string]string{"LaunchTemplateData.ImageId": ec2TestImage})

	type data struct {
		DisableAPIStop   *string `xml:"launchTemplateData>disableApiStop"`
		EbsOptimized     *string `xml:"launchTemplateData>ebsOptimized"`
		ShutdownBehavior *string `xml:"launchTemplateData>instanceInitiatedShutdownBehavior"`
	}
	versions := func(id string) []data {
		body := ec2ReadOK(t, ts, map[string]string{"Action": "DescribeLaunchTemplateVersions", "LaunchTemplateId": id})
		var out struct {
			Versions []data `xml:"launchTemplateVersionSet>item"`
		}
		require.NoError(t, xml.Unmarshal(body, &out), "%s", body)
		return out.Versions
	}
	deref := func(s *string) string {
		if s == nil {
			return "<absent>"
		}
		return *s
	}
	got := versions(ltID)
	require.Len(t, got, 2)
	byEbs := map[string]data{}
	for _, v := range got {
		byEbs[deref(v.EbsOptimized)] = v
	}
	require.Contains(t, byEbs, "true")
	require.Contains(t, byEbs, "false")
	for ebs, v := range byEbs {
		assert.Equalf(t, "true", deref(v.DisableAPIStop), "version with ebsOptimized=%s", ebs)
		assert.Equalf(t, "terminate", deref(v.ShutdownBehavior), "version with ebsOptimized=%s: a source version's members carry over", ebs)
	}
	for _, v := range versions(bare) {
		assert.Nil(t, v.DisableAPIStop, "a template stating none reports none")
		assert.Nil(t, v.EbsOptimized)
		assert.Nil(t, v.ShutdownBehavior)
	}

	id := runInstance(t, ts, map[string]string{"LaunchTemplate.LaunchTemplateId": ltID, "LaunchTemplate.Version": "2"})
	assert.Equal(t, recordedAttributes{"terminate", "true", "false", "true"}, describeRecordedAttributes(t, ts, id))
}

// TestEC2_ModifyInstanceAttribute_SerializesWithStateChanges races ModifyInstanceAttribute against
// StopInstances on one instance. Both succeed, so the instance must end stopped and protected:
// a modification that wrote back the running instance it read would undo the stop.
func TestEC2_ModifyInstanceAttribute_SerializesWithStateChanges(t *testing.T) {
	t.Parallel()
	ts := newEC2TestServer(t)
	for i := range 20 {
		id := runInstance(t, ts, map[string]string{"ImageId": ec2TestImage})
		var wg sync.WaitGroup
		statuses := make([]int, 2)
		for j, params := range []map[string]string{
			{"Action": "StopInstances", "InstanceId.1": id},
			{"Action": "ModifyInstanceAttribute", "InstanceId": id, "DisableApiTermination.Value": "true"},
		} {
			wg.Add(1)
			go func() {
				defer wg.Done()
				resp := ec2Request(t, ts, params)
				statuses[j] = resp.StatusCode
				_ = resp.Body.Close()
			}()
		}
		wg.Wait()
		require.Equal(t, []int{http.StatusOK, http.StatusOK}, statuses, fmt.Sprintf("round %d", i))
		assert.Equalf(t, "stopped", instanceState(t, ts, id), "round %d: the stop was undone", i)
		assert.Equalf(t, "true", describeInstanceAttribute(t, ts, id, "disableApiTermination").DisableAPI.Value, "round %d", i)
	}
}

// TestEC2_TerminateInstances_AnEndedInstanceProtectsNothing pins that a terminated instance's
// protection attributes refuse nothing: TerminateInstances is idempotent by default, so naming a
// terminated instance beside a running one in its zone terminates the running one. A termination
// that does not honor protection (an Auto Scaling scale-in, a Spot interruption, an experiment)
// leaves the attributes set; the test writes that record directly.
func TestEC2_TerminateInstances_AnEndedInstanceProtectsNothing(t *testing.T) {
	t.Parallel()
	for _, attr := range []string{"DisableApiStop", "DisableApiTermination"} {
		t.Run(attr, func(t *testing.T) {
			t.Parallel()
			p, ctx, state := setupEC2WirePlugin(t)
			zone := map[string]string{"InstanceType": "t3.micro", "Placement.AvailabilityZone": "us-east-1a"}
			ended := ec2TokenRun(t, p, ctx, zone).Instances[0].InstanceID
			running := ec2TokenRun(t, p, ctx, zone).Instances[0].InstanceID

			key := "instance:" + ec2WireAccount + "/" + ec2WireRegion + "/" + ended
			raw, err := state.Get(t.Context(), "ec2", key)
			require.NoError(t, err)
			var inst emulator.EC2Instance
			require.NoError(t, json.Unmarshal(raw, &inst))
			inst.State = emulator.EC2InstanceState{Code: 48, Name: "terminated"}
			inst.DisableAPIStop = attr == "DisableApiStop"
			inst.DisableAPITermination = attr == "DisableApiTermination"
			raw, err = json.Marshal(inst)
			require.NoError(t, err)
			require.NoError(t, state.Put(t.Context(), "ec2", key, raw))

			_, awsErr := ec2TokenCall(t, p, ctx, "TerminateInstances", map[string]string{
				"InstanceId.1": ended, "InstanceId.2": running,
			})
			require.Nil(t, awsErr, "an ended instance refuses nothing, for itself or for its zone")
			resp, awsErr := ec2TokenCall(t, p, ctx, "DescribeInstances", map[string]string{"InstanceId.1": running})
			require.Nil(t, awsErr)
			assert.Contains(t, string(resp.Body), "<name>terminated</name>", "the running instance in the ended one's zone is terminated")
		})
	}
}
