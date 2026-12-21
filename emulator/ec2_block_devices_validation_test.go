package emulator_test

import (
	"encoding/json"
	"encoding/xml"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/scttfrdmn/substrate/emulator"
)

// #671's surface: a block device mapping real EC2 refuses is refused here too, before
// anything is written.
//
// Every case below produced a volume through v0.104.0 — the mapping was parsed,
// materialized and reported by DescribeVolumes, so a consumer whose IaC carried a
// mapping AWS would reject got a green test and a failure on real AWS. That is the
// same class of defect #412 closed for an empty ImageId.
//
// The error code is documented: EC2's client-error table lists
// InvalidBlockDeviceMapping as "A block device mapping parameter is not valid. The
// returned message indicates the incorrect value." Every message is substrate's own,
// since AWS publishes no wording, and the 400 is a class-level inference — the table
// says only that client errors are "accompanied by a 400-series HTTP response code".

// ec2InvalidBDM sends a RunInstances carrying one or more mappings and returns the
// error it is refused with.
func ec2InvalidBDM(t *testing.T, ts *httptest.Server, extra map[string]string) (int, string, string) {
	t.Helper()
	params := map[string]string{
		"Action":   "RunInstances",
		"ImageId":  ec2TestImage,
		"MinCount": "1",
		"MaxCount": "1",
	}
	for k, v := range extra {
		params[k] = v
	}
	return ec2ErrorDetail(t, ts, params)
}

func TestEC2_BlockDeviceMapping_Invalid(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		params map[string]string
		msg    string
	}{
		{
			// Documented verbatim on EbsBlockDevice.VolumeSize: "You must specify
			// either a snapshot ID or a volume size."
			name: "an Ebs structure naming neither a size nor a snapshot",
			params: map[string]string{
				"BlockDeviceMapping.1.DeviceName":     "/dev/sdf",
				"BlockDeviceMapping.1.Ebs.VolumeType": "gp3",
			},
			msg: "Invalid block device mapping for /dev/sdf: you must specify either a snapshot ID or a volume size",
		},
		{
			name: "a duplicate device name",
			params: map[string]string{
				"BlockDeviceMapping.1.DeviceName":     "/dev/sdf",
				"BlockDeviceMapping.1.Ebs.VolumeSize": "20",
				"BlockDeviceMapping.2.DeviceName":     "/dev/sdf",
				"BlockDeviceMapping.2.Ebs.VolumeSize": "30",
			},
			msg: "Invalid block device mapping: device /dev/sdf is named by more than one mapping",
		},
		{
			name: "a virtual name beside an Ebs member",
			params: map[string]string{
				"BlockDeviceMapping.1.DeviceName":     "/dev/sdb",
				"BlockDeviceMapping.1.VirtualName":    "ephemeral0",
				"BlockDeviceMapping.1.Ebs.VolumeSize": "20",
			},
			msg: "Invalid block device mapping for /dev/sdb: virtualName names an instance store device and cannot be combined with an Ebs member",
		},
		{
			// Documented verbatim on EbsBlockDevice.Throughput: "This parameter is
			// valid only for gp3 volumes."
			name: "throughput on a volume type that is not gp3",
			params: map[string]string{
				"BlockDeviceMapping.1.DeviceName":     "/dev/sdf",
				"BlockDeviceMapping.1.Ebs.VolumeSize": "20",
				"BlockDeviceMapping.1.Ebs.VolumeType": "gp2",
				"BlockDeviceMapping.1.Ebs.Throughput": "250",
			},
			msg: "Invalid block device mapping for /dev/sdf: Ebs.Throughput is valid only for gp3 volumes, not gp2",
		},
		{
			name: "iops on a volume type that has none",
			params: map[string]string{
				"BlockDeviceMapping.1.DeviceName":     "/dev/sdf",
				"BlockDeviceMapping.1.Ebs.VolumeSize": "500",
				"BlockDeviceMapping.1.Ebs.VolumeType": "st1",
				"BlockDeviceMapping.1.Ebs.Iops":       "3000",
			},
			msg: "Invalid block device mapping for /dev/sdf: Ebs.Iops is not supported for st1 volumes",
		},
		{
			// The refusal #666 made necessary. Ebs.VolumeSize=60GB parsed as absent
			// and silently produced an 8 GiB volume, which is the value a consumer
			// then asserted against.
			name: "an unparseable size",
			params: map[string]string{
				"BlockDeviceMapping.1.DeviceName":     "/dev/sdf",
				"BlockDeviceMapping.1.Ebs.VolumeSize": "60GB",
			},
			msg: `Invalid block device mapping for /dev/sdf: Ebs.VolumeSize value "60GB" is not an integer`,
		},
		{
			name: "an unparseable iops",
			params: map[string]string{
				"BlockDeviceMapping.1.DeviceName":     "/dev/sdf",
				"BlockDeviceMapping.1.Ebs.VolumeSize": "20",
				"BlockDeviceMapping.1.Ebs.Iops":       "lots",
			},
			msg: `Invalid block device mapping for /dev/sdf: Ebs.Iops value "lots" is not an integer`,
		},
		{
			name: "an unparseable throughput",
			params: map[string]string{
				"BlockDeviceMapping.1.DeviceName":     "/dev/sdf",
				"BlockDeviceMapping.1.Ebs.VolumeSize": "20",
				"BlockDeviceMapping.1.Ebs.VolumeType": "gp3",
				"BlockDeviceMapping.1.Ebs.Throughput": "125MiB",
			},
			msg: `Invalid block device mapping for /dev/sdf: Ebs.Throughput value "125MiB" is not an integer`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ts := newEC2TestServer(t)
			status, code, msg := ec2InvalidBDM(t, ts, tc.params)
			assert.Equal(t, http.StatusBadRequest, status)
			assert.Equal(t, "InvalidBlockDeviceMapping", code)
			assert.Equal(t, tc.msg, msg)
		})
	}
}

// TestEC2_BlockDeviceMapping_ValidIsAccepted is the other half, and it is the half that
// matters more: the settled scope for this change is "only what the API model states",
// because a rule substrate invents is a false deny, and a false deny is worse than the
// silence it replaces — the consumer cannot work around it.
func TestEC2_BlockDeviceMapping_ValidIsAccepted(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		params map[string]string
		// snapshotGiB, when set, creates a snapshot of that size first and puts its ID in
		// BlockDeviceMapping.1.Ebs.SnapshotId. Before #689 a row could name any
		// well-formed snap- ID and be accepted; now the ID must resolve, so a row about
		// snapshots has to have one.
		snapshotGiB int
	}{
		{
			// AWS's sentence is on EbsBlockDevice.VolumeSize, a member of the Ebs
			// structure. A mapping with no Ebs structure at all names no EBS block
			// device for the requirement to apply to.
			name:   "a device name with no Ebs structure",
			params: map[string]string{"BlockDeviceMapping.1.DeviceName": "/dev/sdf"},
		},
		{
			// A snapshot and no size is legal and inherits the snapshot's; see
			// TestEC2_BlockDeviceMapping_InheritsTheSnapshotSize for the value.
			name:        "a snapshot with no size",
			params:      map[string]string{"BlockDeviceMapping.1.DeviceName": "/dev/sdf"},
			snapshotGiB: 30,
		},
		{
			// The size rule is "equal to or larger", so equal is accepted — the boundary
			// the refusal table's own row stops one below.
			name: "a size equal to the snapshot's",
			params: map[string]string{
				"BlockDeviceMapping.1.DeviceName":     "/dev/sdf",
				"BlockDeviceMapping.1.Ebs.VolumeSize": "30",
			},
			snapshotGiB: 30,
		},
		{
			// Iops and Throughput with no VolumeType. Substrate resolves an absent
			// type to gp2, but on real EC2 it comes from the AMI's own mapping, which
			// is commonly gp3 — so keying either rule off the *resolved* type would
			// refuse a request real EC2 accepts.
			name: "iops and throughput with no volume type named",
			params: map[string]string{
				"BlockDeviceMapping.1.DeviceName":     "/dev/sdf",
				"BlockDeviceMapping.1.Ebs.VolumeSize": "20",
				"BlockDeviceMapping.1.Ebs.Iops":       "3000",
				"BlockDeviceMapping.1.Ebs.Throughput": "125",
			},
		},
		{
			// The "only" sentence on the launch-template sibling shape excludes gp2,
			// but the same member's own paragraph describes what Iops means for a gp2
			// volume. Where AWS contradicts itself, substrate takes the permissive
			// reading.
			name: "iops on gp2",
			params: map[string]string{
				"BlockDeviceMapping.1.DeviceName":     "/dev/sdf",
				"BlockDeviceMapping.1.Ebs.VolumeSize": "20",
				"BlockDeviceMapping.1.Ebs.VolumeType": "gp2",
				"BlockDeviceMapping.1.Ebs.Iops":       "100",
			},
		},
		{
			// Two documented-legal forms that rule 1 would refuse if it were not
			// scoped to a mapping that asks for an EBS volume.
			name: "a suppressed device and an instance store device",
			params: map[string]string{
				"BlockDeviceMapping.1.DeviceName":  "/dev/sdb",
				"BlockDeviceMapping.1.NoDevice":    "",
				"BlockDeviceMapping.2.DeviceName":  "/dev/sdc",
				"BlockDeviceMapping.2.VirtualName": "ephemeral0",
			},
		},
		{
			// NoDevice and VirtualName are not device names for the duplicate rule:
			// neither materializes a volume, so neither can collide with one.
			name: "a suppressed device sharing a name with a volume",
			params: map[string]string{
				"BlockDeviceMapping.1.DeviceName":     "/dev/sdf",
				"BlockDeviceMapping.1.Ebs.VolumeSize": "20",
				"BlockDeviceMapping.2.DeviceName":     "/dev/sdf",
				"BlockDeviceMapping.2.NoDevice":       "",
			},
		},
		{
			// A size in the documented range for no type in particular. Per-type size
			// and IOPS ranges are deliberately not encoded: they change, and a stale
			// range is a false deny.
			name: "a size outside the documented range for the resolved type",
			params: map[string]string{
				"BlockDeviceMapping.1.DeviceName":     "/dev/sdf",
				"BlockDeviceMapping.1.Ebs.VolumeSize": "99999",
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ts := newEC2TestServer(t)
			params := map[string]string{
				"Action":   "RunInstances",
				"ImageId":  ec2TestImage,
				"MinCount": "1",
				"MaxCount": "1",
			}
			for k, v := range tc.params {
				params[k] = v
			}
			if tc.snapshotGiB > 0 {
				_, snapID := ec2SnapshotOfSize(t, ts, tc.snapshotGiB)
				params["BlockDeviceMapping.1.Ebs.SnapshotId"] = snapID
			}
			resp := ec2Request(t, ts, params)
			body, err := io.ReadAll(resp.Body)
			require.NoError(t, err)
			require.NoError(t, resp.Body.Close())
			assert.Equal(t, http.StatusOK, resp.StatusCode, string(body))
			assert.NotContains(t, string(body), "InvalidBlockDeviceMapping")
		})
	}
}

// TestEC2_BlockDeviceMapping_RefusalWritesNothing is #671's ordering criterion, and the
// reason the validator sits where it does.
//
// runInstancesWithTags was validate-then-write in its error *returns* but not in its
// writes: ensureDefaultVPC committed a VPC, subnet, security group, internet gateway,
// route table and four index mutations before the security-group validation below it.
// A refusal that leaves a VPC behind is worse than no validation, because the next
// request in the same test sees state the refused one created.
func TestEC2_BlockDeviceMapping_RefusalWritesNothing(t *testing.T) {
	t.Parallel()
	ts := newEC2TestServer(t)
	before := ec2ListingSizes(t, ts)

	_, code, _ := ec2InvalidBDM(t, ts, map[string]string{
		"BlockDeviceMapping.1.DeviceName":     "/dev/sdf",
		"BlockDeviceMapping.1.Ebs.VolumeType": "gp3",
	})
	require.Equal(t, "InvalidBlockDeviceMapping", code)

	assert.Empty(t, bdmDescribeVolumes(t, ts, nil), "a refused launch materializes no volume")
	// The default VPC is seeded on the account's first request, not by the launch (#1464), so
	// it is on both sides of the comparison: what is asserted is that the refusal added nothing.
	assert.Equal(t, before, ec2ListingSizes(t, ts), "a refused launch changes no listing")
}

// TestEC2_BlockDeviceMapping_TemplateMappingRefusedAtLaunch pins that the validator sits
// after the launch-template merge, so a mapping that reaches a launch through a template
// is refused at RunInstances time rather than materialized.
//
// CreateLaunchTemplate deliberately does not refuse it. Its response carries a
// documented `warning` member of type ValidationWarning, which exists precisely for
// "parameters or parameter combinations that are not valid", and its Errors section
// lists none — so a 400 there would be substrate's invention. That an invalid *block
// device mapping* lands in the warning rather than in an error is substrate's reading;
// #693 renders the element, so the diagnosis now reaches the caller at create time as
// well as at launch. What is pinned here is that the warning does not become a refusal:
// the template is still created and the launch is still the operation that fails.
// TestEC2_CreateLaunchTemplate_WarnsAboutAnInvalidMapping pins the warning itself.
func TestEC2_BlockDeviceMapping_TemplateMappingRefusedAtLaunch(t *testing.T) {
	t.Parallel()
	ts := newEC2TestServer(t)

	resp := ec2Request(t, ts, map[string]string{
		"Action":                     "CreateLaunchTemplate",
		"LaunchTemplateName":         "bad-mapping",
		"LaunchTemplateData.ImageId": ec2TestImage,
		"LaunchTemplateData.BlockDeviceMapping.1.DeviceName":     "/dev/sdf",
		"LaunchTemplateData.BlockDeviceMapping.1.Ebs.VolumeType": "gp3",
	})
	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())
	require.Equal(t, http.StatusOK, resp.StatusCode, string(body),
		"CreateLaunchTemplate does not refuse; the warning member is where AWS puts this")

	status, code, msg := ec2ErrorDetail(t, ts, map[string]string{
		"Action":                            "RunInstances",
		"MinCount":                          "1",
		"MaxCount":                          "1",
		"LaunchTemplate.LaunchTemplateName": "bad-mapping",
	})
	assert.Equal(t, http.StatusBadRequest, status)
	assert.Equal(t, "InvalidBlockDeviceMapping", code)
	assert.Equal(t,
		"Invalid block device mapping for /dev/sdf: you must specify either a snapshot ID or a volume size",
		msg, "a template-carried mapping is refused at launch, where it materializes")
}

// TestEC2_BlockDeviceMapping_AnOverrideTakesTheImageDevicesSize pins that a launch mapping
// naming one of the AMI's own devices, with neither a snapshot nor a size, overrides that device
// rather than being refused: the user guide's override example names an AMI device with only
// Ebs.VolumeSize and says "you don't need to specify the snapshot ID again". A root override
// carrying only Ebs.Encrypted is what Terraform's aws_instance root_block_device sends.
func TestEC2_BlockDeviceMapping_AnOverrideTakesTheImageDevicesSize(t *testing.T) {
	t.Parallel()
	ts := newEC2TestServer(t)
	_, snapshotID := ec2ImageWithSnapshot(t, ts)
	registered := ec2CreateImageID(t, ts, map[string]string{
		"Action": "RegisterImage", "Name": "with-a-data-device", "RootDeviceName": "/dev/sda1",
		"BlockDeviceMapping.1.DeviceName": "/dev/sda1", "BlockDeviceMapping.1.Ebs.SnapshotId": snapshotID,
		"BlockDeviceMapping.2.DeviceName": "/dev/sdh", "BlockDeviceMapping.2.Ebs.VolumeSize": "30",
	})
	for _, tc := range []struct {
		name, image, device, size string
	}{
		{"the bundled image's root device", ec2TestImage, "/dev/xvda", "8"},
		{"a registered image's data device", registered, "/dev/sdh", "30"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			id := runInstance(t, ts, map[string]string{
				"ImageId":                         tc.image,
				"BlockDeviceMapping.1.DeviceName": tc.device, "BlockDeviceMapping.1.Ebs.Encrypted": "true",
			})
			var out struct {
				Volumes []struct {
					Size      string `xml:"size"`
					Encrypted string `xml:"encrypted"`
					Device    string `xml:"attachmentSet>item>device"`
				} `xml:"volumeSet>item"`
			}
			ec2FleetXML(t, ts, map[string]string{
				"Action": "DescribeVolumes", "Filter.1.Name": "attachment.instance-id", "Filter.1.Value.1": id,
			}, &out)
			found := false
			for _, v := range out.Volumes {
				if v.Device == tc.device {
					found = true
					assert.Equal(t, tc.size, v.Size, "the override takes the image device's size")
					assert.Equal(t, "true", v.Encrypted, "and the encryption it names")
				}
			}
			assert.Truef(t, found, "no volume at %s: %+v", tc.device, out.Volumes)
		})
	}
}

// TestEC2_BlockDeviceMapping_AnOverrideKeepsTheImageDevicesConfiguration pins that an override
// takes what it leaves unset from the AMI's device — its type, provisioned IOPS and encryption,
// here from an encrypted snapshot — and changes only what it states.
func TestEC2_BlockDeviceMapping_AnOverrideKeepsTheImageDevicesConfiguration(t *testing.T) {
	t.Parallel()
	p, ctx, _ := setupEC2WirePlugin(t)
	volume := ec2WireElement(t, "CreateVolume", ec2Wire(t, p, ctx, "CreateVolume", map[string]string{
		"AvailabilityZone": "us-east-1a", "Size": "20", "Encrypted": "true",
	}), "volumeId")
	snapshot := ec2WireElement(t, "CreateSnapshot", ec2Wire(t, p, ctx, "CreateSnapshot", map[string]string{
		"VolumeId": volume,
	}), "snapshotId")
	image := ec2WireElement(t, "RegisterImage", ec2Wire(t, p, ctx, "RegisterImage", map[string]string{
		"Name": "provisioned-data-device", "RootDeviceName": "/dev/sda1",
		"BlockDeviceMapping.1.DeviceName": "/dev/sda1", "BlockDeviceMapping.1.Ebs.VolumeSize": "8",
		"BlockDeviceMapping.2.DeviceName": "/dev/sdh", "BlockDeviceMapping.2.Ebs.SnapshotId": snapshot,
		"BlockDeviceMapping.2.Ebs.VolumeType": "gp3", "BlockDeviceMapping.2.Ebs.Iops": "6000",
	}), "imageId")

	launched := ec2WireElement(t, "RunInstances", ec2Wire(t, p, ctx, "RunInstances", map[string]string{
		"ImageId": image, "MinCount": "1", "MaxCount": "1",
		"BlockDeviceMapping.1.DeviceName": "/dev/sdh", "BlockDeviceMapping.1.Ebs.DeleteOnTermination": "true",
	}), "instanceId")
	var out struct {
		Volumes []struct {
			Size                string `xml:"size"`
			VolumeType          string `xml:"volumeType"`
			IOPS                string `xml:"iops"`
			Encrypted           string `xml:"encrypted"`
			Device              string `xml:"attachmentSet>item>device"`
			DeleteOnTermination string `xml:"attachmentSet>item>deleteOnTermination"`
		} `xml:"volumeSet>item"`
	}
	require.NoError(t, xml.Unmarshal(ec2Wire(t, p, ctx, "DescribeVolumes", map[string]string{
		"Filter.1.Name": "attachment.instance-id", "Filter.1.Value.1": launched,
	}), &out))
	for _, v := range out.Volumes {
		if v.Device != "/dev/sdh" {
			continue
		}
		assert.Equal(t, "20", v.Size, "the snapshot's size")
		assert.Equal(t, "gp3", v.VolumeType, "the image device's type")
		assert.Equal(t, "6000", v.IOPS, "the image device's IOPS")
		assert.Equal(t, "true", v.Encrypted, "the snapshot's encryption")
		assert.Equal(t, "true", v.DeleteOnTermination, "and the one member the override states")
		return
	}
	t.Fatalf("no volume at /dev/sdh: %+v", out.Volumes)
}

// TestEC2_BlockDeviceMapping_AnImageWithoutAnEBSRootStillHasItsRoot pins that an AMI whose mapping
// holds only instance store and NoDevice entries still has its root device: a launch that maps the
// root with only Ebs.Encrypted gets the 8 GiB root volume, encrypted, rather than being refused for
// naming no snapshot or size.
func TestEC2_BlockDeviceMapping_AnImageWithoutAnEBSRootStillHasItsRoot(t *testing.T) {
	t.Parallel()
	p, ctx, _ := setupEC2WirePlugin(t)
	image := ec2WireElement(t, "RegisterImage", ec2Wire(t, p, ctx, "RegisterImage", map[string]string{
		"Name": "instance-store-only", "RootDeviceName": "/dev/xvda",
		"BlockDeviceMapping.1.DeviceName": "/dev/sdb", "BlockDeviceMapping.1.VirtualName": "ephemeral0",
		"BlockDeviceMapping.2.DeviceName": "/dev/sdc", "BlockDeviceMapping.2.NoDevice": "",
	}), "imageId")

	launched := ec2WireElement(t, "RunInstances", ec2Wire(t, p, ctx, "RunInstances", map[string]string{
		"ImageId": image, "MinCount": "1", "MaxCount": "1",
		"BlockDeviceMapping.1.DeviceName": "/dev/xvda", "BlockDeviceMapping.1.Ebs.Encrypted": "true",
	}), "instanceId")
	var out struct {
		Volumes []struct {
			Size      string `xml:"size"`
			Encrypted string `xml:"encrypted"`
			Device    string `xml:"attachmentSet>item>device"`
		} `xml:"volumeSet>item"`
	}
	require.NoError(t, xml.Unmarshal(ec2Wire(t, p, ctx, "DescribeVolumes", map[string]string{
		"Filter.1.Name": "attachment.instance-id", "Filter.1.Value.1": launched,
	}), &out))
	require.Len(t, out.Volumes, 1, "the root volume alone: %+v", out.Volumes)
	assert.Equal(t, "/dev/xvda", out.Volumes[0].Device)
	assert.Equal(t, "8", out.Volumes[0].Size, "the default root size")
	assert.Equal(t, "true", out.Volumes[0].Encrypted, "the one member the override states")
}

// TestEC2_BlockDeviceMapping_ATemplateSizeWithoutItsRawStringIsKept pins that an override's size
// is the request's whenever it has one: a launch template recorded before #671 carries the size
// with no raw string, and its 100 GiB root stays 100 GiB rather than taking the image's 8.
func TestEC2_BlockDeviceMapping_ATemplateSizeWithoutItsRawStringIsKept(t *testing.T) {
	t.Parallel()
	p, ctx, state := setupEC2WirePlugin(t)
	image := emulator.BundledImageID(ec2WireRegion, ec2TestImageParameter)
	template := ec2WireElement(t, "CreateLaunchTemplate", ec2Wire(t, p, ctx, "CreateLaunchTemplate", map[string]string{
		"LaunchTemplateName":                                     "pre-671",
		"LaunchTemplateData.ImageId":                             image,
		"LaunchTemplateData.BlockDeviceMapping.1.DeviceName":     "/dev/xvda",
		"LaunchTemplateData.BlockDeviceMapping.1.Ebs.VolumeSize": "100",
	}), "launchTemplateId")

	key := "lt:" + ec2WireAccount + "/" + ec2WireRegion + "/" + template
	raw, err := state.Get(t.Context(), "ec2", key)
	require.NoError(t, err)
	var record any
	require.NoError(t, json.Unmarshal(raw, &record))
	var dropRaw func(v any) int
	dropRaw = func(v any) int {
		n := 0
		switch v := v.(type) {
		case map[string]any:
			if _, ok := v["volume_size_raw"]; ok {
				delete(v, "volume_size_raw")
				n++
			}
			for _, child := range v {
				n += dropRaw(child)
			}
		case []any:
			for _, child := range v {
				n += dropRaw(child)
			}
		}
		return n
	}
	require.Positive(t, dropRaw(record), "the template recorded a raw size to remove")
	raw, err = json.Marshal(record)
	require.NoError(t, err)
	require.NoError(t, state.Put(t.Context(), "ec2", key, raw))

	launched := ec2WireElement(t, "RunInstances", ec2Wire(t, p, ctx, "RunInstances", map[string]string{
		"LaunchTemplate.LaunchTemplateId": template, "MinCount": "1", "MaxCount": "1",
	}), "instanceId")
	var out struct {
		Volumes []struct {
			Size   string `xml:"size"`
			Device string `xml:"attachmentSet>item>device"`
		} `xml:"volumeSet>item"`
	}
	require.NoError(t, xml.Unmarshal(ec2Wire(t, p, ctx, "DescribeVolumes", map[string]string{
		"Filter.1.Name": "attachment.instance-id", "Filter.1.Value.1": launched,
	}), &out))
	require.Len(t, out.Volumes, 1)
	assert.Equal(t, "/dev/xvda", out.Volumes[0].Device)
	assert.Equal(t, "100", out.Volumes[0].Size, "the template's size, not the image's")
}
