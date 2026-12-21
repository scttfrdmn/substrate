package emulator

import (
	"context"
	"encoding/json"
	"encoding/xml"
	"fmt"
	"net/http"
	"time"
)

// ec2SnapshotResolver returns a lookup from snapshot ID to the stored snapshot, for the
// account and region of one request.
//
// It exists so the block-device-mapping validator can check a snapshot's existence and
// size while staying a pure function over its mappings: it takes this lookup rather than
// a [StateManager], which keeps it unit-testable with no state fixture and lets a caller
// that has already resolved the snapshots supply them directly.
//
// A read error reports the snapshot as absent rather than propagating, matching
// [ec2ResourceTags]: substrate's state
// backends fail only for reasons a caller cannot act on, and reporting "not found" for an
// unreadable record is the same answer a caller gets for one that was never written.
func (p *EC2Plugin) ec2SnapshotResolver(reqCtx *RequestContext) func(string) (EC2Snapshot, bool) {
	return func(snapshotID string) (EC2Snapshot, bool) {
		if snapshotID == "" {
			return EC2Snapshot{}, false
		}
		key := ec2SnapshotStateKey(reqCtx.AccountID, reqCtx.Region, snapshotID)
		data, err := p.state.Get(context.Background(), ec2Namespace, key)
		if err != nil || data == nil {
			return EC2Snapshot{}, false
		}
		var snap EC2Snapshot
		if json.Unmarshal(data, &snap) != nil {
			return EC2Snapshot{}, false
		}
		return snap, true
	}
}

// createSnapshot creates an EBS snapshot of a volume the account holds.
//
// Before #689 substrate had no CreateSnapshot at all: the only snapshots it held were the
// ones CreateImage mints for an AMI's root device, every one of them recording
// [EC2Snapshot.VolumeSize] as the literal 8. So a consumer could neither create a
// snapshot of a known size nor observe one, which made every size-dependent rule — the
// filter on volume-size, the mapping whose size must not be smaller than its snapshot's —
// a comparison against a constant.
//
// # What is read
//
// VolumeId is the one required parameter and is checked against state, so a snapshot
// cannot exist for a volume that does not. Description and TagSpecification.N are read;
// the tags come through [ec2LaunchTagsForResource] scoped to "snapshot", the same walk
// CreateImage already uses for the snapshots it mints, and they are checked before
// anything is written, per the rollback rule in [ec2CheckReservedTagKeys].
//
// VolumeSize and Encrypted come from the source volume rather than from the request,
// which is what AWS documents: volumeSize is "the size of the volume, in GiB", and
// "snapshots that are taken from encrypted volumes are automatically encrypted".
//
// Location and OutpostArn are not read. Both are documented as supported only for volumes
// in a Local Zone or on an Outpost, neither of which substrate models, so honoring them
// would place the snapshot somewhere substrate cannot describe it from.
//
// # The state it reports
//
// status is "completed" immediately by default, not the "pending" AWS's own sample response
// shows: substrate advances no snapshot asynchronously — CreateImage's snapshots have always
// been born completed — so a caller's waiter succeeds on its first poll rather than depending
// on wall-clock time.
//
// A "*" seed in place changes what this reports (#715), which is what makes the whole
// create → poll → completed sequence testable rather than only its tail: a snapshot created
// under a seed is born in the seeded pending state at 0%, so a consumer's waiter has something
// to wait for. The record is still written as "completed" — a seed governs observations, never
// state — and [EC2Plugin.peekSnapshotStatus] is deliberately the non-consuming read, so
// creating a snapshot does not spend one of the polls the seed budgeted.
//
// progress is rendered here where it was not before #715, because CreateSnapshot returns a
// Snapshot and AWS documents progress as one of its members — its own sample response shows
// `<progress>60%</progress>`. statusMessage is not rendered, because AWS scopes it: "this
// parameter is only returned by DescribeSnapshots".
func (p *EC2Plugin) createSnapshot(reqCtx *RequestContext, req *AWSRequest) (*AWSResponse, error) {
	volumeID := req.Params["VolumeId"]
	if volumeID == "" {
		return nil, ec2MissingParameter("VolumeId")
	}

	vol, found, err := p.ec2Volume(reqCtx, volumeID)
	if err != nil {
		return nil, err
	}
	if awsErr := ec2RequireResource(ec2VolumeIDKind, volumeID, found); awsErr != nil {
		return nil, awsErr
	}

	tags := ec2LaunchTagsForResource(req.Params, "snapshot")
	if awsErr := ec2CheckTagRules(tags); awsErr != nil {
		return nil, awsErr
	}
	if awsErr := ec2CheckTagLimit(nil, tags); awsErr != nil {
		return nil, awsErr
	}

	snap := EC2Snapshot{
		SnapshotID:  generateEBSSnapshotID(reqCtx.IDs),
		VolumeID:    vol.VolumeID,
		VolumeSize:  int64(vol.Size),
		State:       "completed",
		StartTime:   p.tc.Now().UTC().Format(time.RFC3339),
		Encrypted:   vol.Encrypted,
		Description: req.Params["Description"],
		Tags:        tags,
		AccountID:   reqCtx.AccountID,
		Region:      reqCtx.Region,
	}
	data, err := json.Marshal(snap)
	if err != nil {
		return nil, fmt.Errorf("ec2 createSnapshot marshal: %w", err)
	}
	key := ec2SnapshotStateKey(reqCtx.AccountID, reqCtx.Region, snap.SnapshotID)
	if err := p.state.Put(context.Background(), ec2Namespace, key, data); err != nil {
		return nil, fmt.Errorf("ec2 createSnapshot state.Put: %w", err)
	}

	observed, err := p.peekSnapshotStatus(snap)
	if err != nil {
		return nil, err
	}

	// Member order follows AWS's own sample response — snapshotId, volumeId, status,
	// startTime, progress, ownerId, volumeSize, description — with the one documented element
	// it does not show appended. progress carries no omitempty because it is always rendered:
	// AWS's sample shows it beside a pending status, and an unseeded snapshot is complete.
	// tagSet carries none either, for the reason CreateVolume's does not: an SDK maps a
	// present-but-empty element to an empty slice where it maps an omitted one to nil, so
	// omitting it would report "unknown" where AWS reports "none".
	type response struct {
		XMLName     xml.Name     `xml:"CreateSnapshotResponse"`
		XMLNS       string       `xml:"xmlns,attr"`
		SnapshotID  string       `xml:"snapshotId"`
		VolumeID    string       `xml:"volumeId"`
		Status      string       `xml:"status"`
		StartTime   string       `xml:"startTime"`
		Progress    string       `xml:"progress"`
		OwnerID     string       `xml:"ownerId"`
		VolumeSize  int64        `xml:"volumeSize"`
		Description string       `xml:"description,omitempty"`
		Encrypted   bool         `xml:"encrypted"`
		Tags        []ec2TagItem `xml:"tagSet>item"`
	}
	return ec2XMLResponse(http.StatusOK, response{
		XMLNS:       "http://ec2.amazonaws.com/doc/2016-11-15/",
		SnapshotID:  snap.SnapshotID,
		VolumeID:    snap.VolumeID,
		Status:      observed.State,
		StartTime:   snap.StartTime,
		Progress:    observed.Progress,
		OwnerID:     snap.AccountID,
		VolumeSize:  snap.VolumeSize,
		Description: snap.Description,
		Encrypted:   snap.Encrypted,
		Tags:        ec2TagItems(snap.Tags),
	})
}

// ec2Volume loads one volume by ID, reporting whether it exists.
//
// A read error is returned rather than swallowed, unlike [EC2Plugin.ec2SnapshotResolver]'s
// treatment of the same failure: this is the source of a snapshot a caller asked for by
// ID, so answering "no such volume" for a volume that is there would report a state
// failure as the caller's mistake.
func (p *EC2Plugin) ec2Volume(reqCtx *RequestContext, volumeID string) (EC2Volume, bool, error) {
	key := ec2VolumeStateKey(reqCtx.AccountID, reqCtx.Region, volumeID)
	data, err := p.state.Get(context.Background(), ec2Namespace, key)
	if err != nil {
		return EC2Volume{}, false, fmt.Errorf("ec2 volume get %s: %w", volumeID, err)
	}
	if data == nil {
		return EC2Volume{}, false, nil
	}
	var vol EC2Volume
	if err := json.Unmarshal(data, &vol); err != nil {
		return EC2Volume{}, false, fmt.Errorf("ec2 volume unmarshal %s: %w", volumeID, err)
	}
	return vol, true, nil
}

// ec2InstanceSourceImage is the AMI an instance was launched from, resolved through
// [EC2Plugin.resolveImage] so a bundled public AMI answers as readily as a registered one.
//
// CreateImage needs it because the AMI it mints inherits the members the operating system
// decides — architecture, platform, virtualization type, root device name — from the image
// the source instance runs. It reports false rather than an error for an instance that is
// gone or an AMI that no longer resolves: CreateImage's own answer does not depend on
// either, and the members it would have inherited are all omitempty, so the AMI is
// reported without them rather than with values nothing backs.
//
// It sits beside [EC2Plugin.ec2InstanceRootVolume] because the two are the same idea — read
// the source instance rather than fabricate a constant for the AMI — and the constants that
// idea replaced are what #689 and #750 each had to undo.
func (p *EC2Plugin) ec2InstanceSourceImage(reqCtx *RequestContext, inst EC2Instance) (EC2Image, bool) {
	if inst.ImageID == "" {
		return EC2Image{}, false
	}
	return p.resolveImage(reqCtx, inst.ImageID)
}

// ec2SourceInstance reads the instance CreateImage images. An instance that is gone, or whose
// record does not read, is reported as a record carrying only its ID, which is what
// [EC2Plugin.ec2InstanceRootVolume] and [EC2Plugin.ec2InstanceSourceImage] need to answer for it.
func (p *EC2Plugin) ec2SourceInstance(reqCtx *RequestContext, instanceID string) EC2Instance {
	data, err := p.state.Get(context.Background(), ec2Namespace,
		"instance:"+reqCtx.AccountID+"/"+reqCtx.Region+"/"+instanceID)
	if err != nil || data == nil {
		return EC2Instance{InstanceID: instanceID}
	}
	var inst EC2Instance
	if json.Unmarshal(data, &inst) != nil {
		return EC2Instance{InstanceID: instanceID}
	}
	return inst
}

// ec2InstanceRootVolume is the ID and size in GiB of the volume attached to inst at its
// root device ([ec2InstanceIsRootDevice]). It reports an empty ID and [ec2DefaultVolumeSizeGiB]
// when the instance has no root volume in state.
//
// CreateImage needs both, because the snapshot it mints backs the AMI's root device: its
// size was the literal 8 through v0.105.0 — so an AMI made from an instance whose root
// volume was 40 GiB reported 8, and a consumer restoring from that AMI sized their volume
// off a constant — and it recorded no source volume at all, which left the volume-id
// filter #685 added with nothing to select on for the only snapshots substrate could
// produce.
//
// The fallback is not defensive padding: an instance written straight into state by a test
// has no volumes at all, and every launch since #666 materializes a root volume, so the
// fallback is reached only where there is nothing better to read. It is the same constant
// DescribeImages fabricates a mapping for, so the two still agree in that case.
func (p *EC2Plugin) ec2InstanceRootVolume(reqCtx *RequestContext, inst EC2Instance) (volumeID string, sizeGiB int64, err error) {
	ctx := context.Background()
	keys, err := p.state.List(ctx, ec2Namespace, ec2VolumeStatePrefix(reqCtx.AccountID, reqCtx.Region))
	if err != nil {
		return "", 0, fmt.Errorf("ec2 root volume list: %w", err)
	}
	for _, key := range keys {
		data, getErr := p.state.Get(ctx, ec2Namespace, key)
		if getErr != nil || data == nil {
			continue
		}
		var vol EC2Volume
		if json.Unmarshal(data, &vol) != nil {
			continue
		}
		for _, att := range vol.Attachments {
			if att.InstanceID == inst.InstanceID && ec2InstanceIsRootDevice(inst, att.Device) {
				return vol.VolumeID, int64(vol.Size), nil
			}
		}
	}
	return "", ec2DefaultVolumeSizeGiB, nil
}
