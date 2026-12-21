package emulator_test

import (
	"encoding/xml"
	"fmt"
	"net/url"
	"sort"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/scttfrdmn/substrate/emulator"
)

// launchIDsVolume is one volume in DescribeVolumes, as the pinning test reads it.
type launchIDsVolume struct {
	VolumeID    string `xml:"volumeId"`
	Attachments []struct {
		InstanceID string `xml:"instanceId"`
		Device     string `xml:"device"`
	} `xml:"attachmentSet>item"`
}

// launchIDs runs one launch and returns, in launch order, each instance's ID, its interfaces'
// IDs and its volumes' IDs by device, as "label=id" lines.
func launchIDs(t *testing.T, ts *emulator.TestServer, label string, params url.Values) []string {
	t.Helper()
	body := ec2ReplayCall(t, ts, "RunInstances", params)
	var run struct {
		ReservationID string `xml:"reservationId"`
		Instances     []struct {
			InstanceID string `xml:"instanceId"`
			Interfaces []struct {
				ID         string `xml:"networkInterfaceId"`
				Attachment string `xml:"attachment>attachmentId"`
			} `xml:"networkInterfaceSet>item"`
		} `xml:"instancesSet>item"`
	}
	require.NoError(t, xml.Unmarshal(body, &run))
	var vols struct {
		Volumes []launchIDsVolume `xml:"volumeSet>item"`
	}
	require.NoError(t, xml.Unmarshal(ec2ReplayCall(t, ts, "DescribeVolumes", nil), &vols))

	out := []string{label + "/reservation=" + run.ReservationID}
	for i, inst := range run.Instances {
		prefix := fmt.Sprintf("%s/i%d", label, i)
		out = append(out, prefix+"="+inst.InstanceID)
		for n, ifc := range inst.Interfaces {
			out = append(out, fmt.Sprintf("%s/eni%d=%s", prefix, n, ifc.ID), fmt.Sprintf("%s/attach%d=%s", prefix, n, ifc.Attachment))
		}
		var devices []string
		for _, v := range vols.Volumes {
			for _, att := range v.Attachments {
				if att.InstanceID == inst.InstanceID {
					devices = append(devices, prefix+"/"+att.Device+"="+v.VolumeID)
				}
			}
		}
		sort.Strings(devices)
		out = append(out, devices...)
	}
	return out
}

// TestEC2RunInstances_LaunchIDsKeepTheirDraws pins the identifiers four launches mint on a seeded
// server, so a recorded launch replays to the same IDs (#1786).
//
// Every line without a note holds the value a recording an older build made of the same requests
// holds: that build put every root volume at /dev/sda1, launched none of an AMI's own devices,
// and drew a root's ID whenever no mapping named /dev/sda1 or /dev/xvda. The root volume keeps its
// ID where it moves to the AMI's root device, /dev/xvda here; a volume this build adds draws from a
// side stream; and a root a mapping configures under another name still has its ID drawn. So no
// instance, interface or volume ID after them moves, and the second instance of each launch is the
// check. The noted lines are the volumes this build adds.
func TestEC2RunInstances_LaunchIDsKeepTheirDraws(t *testing.T) {
	t.Parallel()
	ts := emulator.StartTestServer(t, emulator.WithDeterministicRun(time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)))

	// An AMI with a 30 GiB root snapshot at /dev/sda1 and a 50 GiB /dev/sdh of its own.
	volID := natReplayElement(t, ts, "CreateVolume", url.Values{"AvailabilityZone": {"us-east-1a"}, "Size": {"30"}}, "volumeId")
	snapID := natReplayElement(t, ts, "CreateSnapshot", url.Values{"VolumeId": {volID}}, "snapshotId")
	amiID := natReplayElement(t, ts, "RegisterImage", url.Values{
		"Name": {"with-a-data-device"}, "Architecture": {"x86_64"}, "VirtualizationType": {"hvm"},
		"RootDeviceName":                      {"/dev/sda1"},
		"BlockDeviceMapping.1.DeviceName":     {"/dev/sda1"},
		"BlockDeviceMapping.1.Ebs.SnapshotId": {snapID},
		"BlockDeviceMapping.2.DeviceName":     {"/dev/sdh"},
		"BlockDeviceMapping.2.Ebs.VolumeSize": {"50"},
	}, "imageId")
	// An AMI whose root device is neither spelling a launch defaulted to.
	exoticID := natReplayElement(t, ts, "RegisterImage", url.Values{
		"Name": {"exotic-root"}, "Architecture": {"x86_64"}, "VirtualizationType": {"hvm"},
		"RootDeviceName": {"/dev/sda"},
	}, "imageId")

	var got []string
	got = append(got, launchIDs(t, ts, "plain", url.Values{
		"ImageId": {ec2TestImage}, "InstanceType": {"t3.micro"}, "MinCount": {"2"}, "MaxCount": {"2"},
	})...)
	got = append(got, launchIDs(t, ts, "mapped", url.Values{
		"ImageId": {ec2TestImage}, "InstanceType": {"t3.micro"}, "MinCount": {"2"}, "MaxCount": {"2"},
		"BlockDeviceMapping.1.DeviceName": {"/dev/sda1"}, "BlockDeviceMapping.1.Ebs.VolumeSize": {"20"},
		"BlockDeviceMapping.2.DeviceName": {"/dev/sdf"}, "BlockDeviceMapping.2.Ebs.VolumeSize": {"10"},
	})...)
	got = append(got, launchIDs(t, ts, "registered", url.Values{
		"ImageId": {amiID}, "InstanceType": {"t3.micro"}, "MinCount": {"2"}, "MaxCount": {"2"},
	})...)
	got = append(got, launchIDs(t, ts, "exotic", url.Values{
		"ImageId": {exoticID}, "InstanceType": {"t3.micro"}, "MinCount": {"2"}, "MaxCount": {"2"},
		"BlockDeviceMapping.1.DeviceName": {"/dev/sda"}, "BlockDeviceMapping.1.Ebs.VolumeSize": {"20"},
	})...)
	assert.Equal(t, []string{
		"plain/reservation=r-12c137f2060d7ab5",
		"plain/i0=i-44c582660b588042",
		"plain/i0/eni0=eni-a3f305f5bfd777f3",
		"plain/i0/attach0=eni-attach-7202ec1e934828c0",
		"plain/i0//dev/xvda=vol-f8b53076456150ba", // the ID it had at /dev/sda1
		"plain/i1=i-8d9c56932a032023",
		"plain/i1/eni0=eni-f5c0c511c4737be4",
		"plain/i1/attach0=eni-attach-d8a3eddf8b9eeada",
		"plain/i1//dev/xvda=vol-c7435fad1bc4e83c", // the ID it had at /dev/sda1
		"mapped/reservation=r-09a7b3b9bc9d0a62",
		"mapped/i0=i-b056e3e83549f88c",
		"mapped/i0/eni0=eni-a488b5fdd5dadc1e",
		"mapped/i0/attach0=eni-attach-a46939ad79f67389",
		"mapped/i0//dev/sda1=vol-9ef284904e5966a8",
		"mapped/i0//dev/sdf=vol-3048700e35dd5072",
		"mapped/i0//dev/xvda=vol-6958b895770943dc", // added: the AMI's root, beside a /dev/sda1 data volume, from the side stream
		"mapped/i1=i-969b435313e35174",
		"mapped/i1/eni0=eni-c529f0536e814660",
		"mapped/i1/attach0=eni-attach-425cafa68446592c",
		"mapped/i1//dev/sda1=vol-d0424ba7c252f8bd",
		"mapped/i1//dev/sdf=vol-649000ec9dc985f6",
		"mapped/i1//dev/xvda=vol-eb2fee64259a7a21", // added
		"registered/reservation=r-09d103115e6faa41",
		"registered/i0=i-6bac96995981eb26",
		"registered/i0/eni0=eni-90c455559f24e25a",
		"registered/i0/attach0=eni-attach-427612b165bb3d73",
		"registered/i0//dev/sda1=vol-aa41e5d2e79995bf",
		"registered/i0//dev/sdh=vol-bd7de7cb3dd6dd0b", // added: the AMI's own /dev/sdh, from the side stream
		"registered/i1=i-2075b2425d167c93",
		"registered/i1/eni0=eni-a5e65dbdc218ee44",
		"registered/i1/attach0=eni-attach-4571bb850fc5c545",
		"registered/i1//dev/sda1=vol-877d40465f3c0c69",
		"registered/i1//dev/sdh=vol-d7ab54a8b90f320d", // added
		"exotic/reservation=r-1b117cf9871ab1b1",
		"exotic/i0=i-35dde40bda0cfd2d",
		"exotic/i0/eni0=eni-1a8351b70a1d49eb",
		"exotic/i0/attach0=eni-attach-955ddbc4ba88777d",
		"exotic/i0//dev/sda=vol-faba67a25c180bd5", // the root; the /dev/sda1 root the request's own mint drew beside it is drawn and unused
		"exotic/i1=i-01380809e624d67e",
		"exotic/i1/eni0=eni-9c6e2ed4a90e15bd",
		"exotic/i1/attach0=eni-attach-a73b02e97b404d0c",
		"exotic/i1//dev/sda=vol-a970077cf54e7500",
	}, got)
}
