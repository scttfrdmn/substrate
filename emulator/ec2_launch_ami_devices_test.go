package emulator_test

import (
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// ec2RegisterImageWithDevices registers an AMI whose root is a 30 GiB snapshot at /dev/sda1 and
// whose mapping holds a 50 GiB gp3 /dev/sdh of its own, and returns its ID.
func ec2RegisterImageWithDevices(t *testing.T, ts *httptest.Server) string {
	t.Helper()
	var snap struct {
		ID string `xml:"snapshotId"`
	}
	ec2FleetXML(t, ts, map[string]string{
		"Action": "CreateSnapshot", "VolumeId": ec2CreateSizedVolume(t, ts, 30, nil),
	}, &snap)
	var img struct {
		ID string `xml:"imageId"`
	}
	ec2FleetXML(t, ts, map[string]string{
		"Action": "RegisterImage", "Name": "with-devices", "Architecture": "x86_64",
		"VirtualizationType": "hvm", "RootDeviceName": "/dev/sda1",
		"BlockDeviceMapping.1.DeviceName":     "/dev/sda1",
		"BlockDeviceMapping.1.Ebs.SnapshotId": snap.ID,
		"BlockDeviceMapping.2.DeviceName":     "/dev/sdh",
		"BlockDeviceMapping.2.Ebs.VolumeSize": "50",
		"BlockDeviceMapping.2.Ebs.VolumeType": "gp3",
	}, &img)
	require.NotEmpty(t, img.ID)
	return img.ID
}

// TestEC2RunInstances_LaunchesTheAMIsOwnDevices is #1786's third criterion through the API: a
// launch from an AMI whose mapping holds a data device creates it beside the root, an override
// naming it keeps the rest of its configuration, and NoDevice leaves it out. The instance reports
// both as its block devices and the AMI's root as its rootDeviceName.
func TestEC2RunInstances_LaunchesTheAMIsOwnDevices(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		params map[string]string
		want   map[string]int
		types  map[string]string
	}{
		{
			name:  "as the AMI states them",
			want:  map[string]int{"/dev/sda1": 30, "/dev/sdh": 50},
			types: map[string]string{"/dev/sda1": "gp2", "/dev/sdh": "gp3"},
		},
		{
			name: "an override of /dev/sdh",
			params: map[string]string{
				"BlockDeviceMapping.1.DeviceName": "/dev/sdh", "BlockDeviceMapping.1.Ebs.VolumeSize": "300",
			},
			want:  map[string]int{"/dev/sda1": 30, "/dev/sdh": 300},
			types: map[string]string{"/dev/sda1": "gp2", "/dev/sdh": "gp3"},
		},
		{
			name: "/dev/sdh suppressed",
			params: map[string]string{
				"BlockDeviceMapping.1.DeviceName": "/dev/sdh", "BlockDeviceMapping.1.NoDevice": "",
			},
			want: map[string]int{"/dev/sda1": 30},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ts := newEC2TestServer(t)
			params := map[string]string{"ImageId": ec2RegisterImageWithDevices(t, ts), "InstanceType": "t3.micro"}
			for k, v := range tc.params {
				params[k] = v
			}
			id := runInstance(t, ts, params)

			vols := bdmDescribeVolumes(t, ts, map[string]string{
				"Filter.1.Name": "attachment.instance-id", "Filter.1.Value.1": id,
			})
			got := map[string]int{}
			for _, v := range vols {
				got[v.bdmDevice()] = v.Size
				if want, ok := tc.types[v.bdmDevice()]; ok {
					assert.Equal(t, want, v.VolumeType, v.bdmDevice())
				}
				assert.Equal(t, v.bdmDevice() == "/dev/sda1", v.Attachments[0].DeleteOnTermination,
					"%s: the root deletes on termination and the AMI's data device, which states nothing, does not", v.bdmDevice())
			}
			assert.Equal(t, tc.want, got)

			described := ec2DescribeInstanceViews(t, ts, map[string]string{"InstanceId.1": id})
			require.Len(t, described, 1)
			assert.Equal(t, "/dev/sda1", described[0].RootDeviceName)
			assert.Len(t, described[0].Mappings, len(tc.want), "the instance reports every volume it was launched with")
		})
	}
}

// TestEC2_CreateImage_TakesTheInstancesRootDevice pins the AMI CreateImage mints from an instance
// launched with a data volume at /dev/sda1 from an AMI whose root is /dev/xvda: its snapshot is
// the /dev/xvda root's, and it records /dev/xvda as its root device, so the two cannot be
// confused by a device name that is a root device on some other AMI.
func TestEC2_CreateImage_TakesTheInstancesRootDevice(t *testing.T) {
	t.Parallel()
	ts := newEC2TestServer(t)
	id := runInstance(t, ts, map[string]string{
		"ImageId":                             ec2TestImage,
		"BlockDeviceMapping.1.DeviceName":     "/dev/sda1",
		"BlockDeviceMapping.1.Ebs.VolumeSize": "40",
		"BlockDeviceMapping.2.DeviceName":     "/dev/xvda",
		"BlockDeviceMapping.2.Ebs.VolumeSize": "12",
	})
	var img struct {
		ID string `xml:"imageId"`
	}
	ec2FleetXML(t, ts, map[string]string{"Action": "CreateImage", "InstanceId": id, "Name": "imaged"}, &img)

	var described struct {
		RootDeviceName string `xml:"imagesSet>item>rootDeviceName"`
		Size           int64  `xml:"imagesSet>item>blockDeviceMapping>item>ebs>volumeSize"`
	}
	ec2FleetXML(t, ts, map[string]string{"Action": "DescribeImages", "ImageId.1": img.ID}, &described)
	assert.Equal(t, "/dev/xvda", described.RootDeviceName)
	assert.Equal(t, int64(12), described.Size, "the snapshot is the root volume's, not the 40 GiB /dev/sda1's")

	// And CreateSnapshots tells the two apart the same way.
	got := ec2CreateSnapshots(t, ts, map[string]string{
		"InstanceSpecification.InstanceId":        id,
		"InstanceSpecification.ExcludeBootVolume": "true",
	})
	require.Len(t, got, 1)
	assert.Equal(t, int64(40), got[0].VolumeSize, "ExcludeBootVolume leaves /dev/sda1, a data volume here")
}
