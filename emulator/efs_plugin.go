package emulator

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"time"
)

// EFSPlugin emulates the Amazon Elastic File System service.
// It supports file system, access point, and mount target CRUD operations
// using the EFS REST/JSON API at /2015-02-01/... paths.
type EFSPlugin struct {
	state  StateManager
	logger Logger
	tc     *TimeController
}

// Name returns the service name "efs".
func (p *EFSPlugin) Name() string { return efsNamespace }

// Initialize sets up the EFSPlugin with the provided configuration.
func (p *EFSPlugin) Initialize(_ context.Context, cfg PluginConfig) error {
	p.state = cfg.State
	p.logger = cfg.Logger
	if tc, ok := cfg.Options["time_controller"].(*TimeController); ok {
		p.tc = tc
	} else {
		p.tc = NewTimeController(time.Now())
	}
	return nil
}

// Shutdown is a no-op for EFSPlugin.
func (p *EFSPlugin) Shutdown(_ context.Context) error { return nil }

// HandleRequest dispatches an EFS REST/JSON request to the appropriate handler.
func (p *EFSPlugin) HandleRequest(ctx *RequestContext, req *AWSRequest) (*AWSResponse, error) {
	op, resourceID := parseEFSOperation(requestMethod(req), req.Path)
	switch op {
	case "CreateFileSystem":
		return p.createFileSystem(ctx, req)
	case "DescribeFileSystems":
		return p.describeFileSystems(ctx, req, resourceID)
	case "UpdateFileSystem":
		return p.updateFileSystem(ctx, req, resourceID)
	case "DeleteFileSystem":
		return p.deleteFileSystem(ctx, req, resourceID)
	case "CreateAccessPoint":
		return p.createAccessPoint(ctx, req)
	case "DescribeAccessPoints":
		return p.describeAccessPoints(ctx, req, resourceID)
	case "DeleteAccessPoint":
		return p.deleteAccessPoint(ctx, req, resourceID)
	case "CreateMountTarget":
		return p.createMountTarget(ctx, req)
	case "DescribeMountTargets":
		return p.describeMountTargets(ctx, req, resourceID)
	case "DeleteMountTarget":
		return p.deleteMountTarget(ctx, req, resourceID)
	case "TagResource":
		return p.tagResource(ctx, req, resourceID)
	case "ListTagsForResource":
		return p.listTagsForResource(ctx, req, resourceID)
	case "UntagResource":
		return p.untagResource(ctx, req, resourceID)
	default:
		return nil, unknownRouteError(p.Name(), requestMethod(req), req.Path)
	}
}

// --- FileSystem operations ---

func (p *EFSPlugin) createFileSystem(reqCtx *RequestContext, req *AWSRequest) (*AWSResponse, error) {
	var input struct {
		CreationToken   string   `json:"CreationToken"`
		PerformanceMode string   `json:"PerformanceMode"`
		ThroughputMode  string   `json:"ThroughputMode"`
		Encrypted       bool     `json:"Encrypted"`
		Tags            []EFSTag `json:"Tags"`
	}
	if len(req.Body) > 0 {
		if err := json.Unmarshal(req.Body, &input); err != nil {
			return nil, efsInvalidBody()
		}
	}

	if input.PerformanceMode == "" {
		input.PerformanceMode = "generalPurpose"
	}
	if input.ThroughputMode == "" {
		input.ThroughputMode = "bursting"
	}

	fsID := generateEFSFileSystemID(reqCtx.IDs)
	arn := fmt.Sprintf("arn:aws:elasticfilesystem:%s:%s:file-system/%s",
		reqCtx.Region, reqCtx.AccountID, fsID)

	var name string
	for _, t := range input.Tags {
		if t.Key == "Name" {
			name = t.Value
			break
		}
	}

	fs := EFSFileSystem{
		FileSystemID:         fsID,
		FileSystemArn:        arn,
		OwnerID:              reqCtx.AccountID,
		CreationToken:        input.CreationToken,
		LifeCycleState:       "available",
		Name:                 name,
		NumberOfMountTargets: 0,
		PerformanceMode:      input.PerformanceMode,
		ThroughputMode:       input.ThroughputMode,
		Encrypted:            input.Encrypted,
		Tags:                 input.Tags,
		CreatedAt:            p.tc.Now(),
		AccountID:            reqCtx.AccountID,
		Region:               reqCtx.Region,
	}

	data, err := json.Marshal(fs)
	if err != nil {
		return nil, fmt.Errorf("efs createFileSystem marshal: %w", err)
	}
	goCtx := context.Background()
	key := "filesystem:" + reqCtx.AccountID + "/" + reqCtx.Region + "/" + fsID
	if err := p.state.Put(goCtx, efsNamespace, key, data); err != nil {
		return nil, fmt.Errorf("efs createFileSystem put: %w", err)
	}
	if err := updateStringIndex(goCtx, p.state, efsNamespace, "filesystem_ids:"+reqCtx.AccountID+"/"+reqCtx.Region, fsID); err != nil {
		return nil, fmt.Errorf("efs createFileSystem index: %w", err)
	}

	return efsJSONResponse(http.StatusCreated, efsFileSystemToWire(fs))
}

func (p *EFSPlugin) describeFileSystems(reqCtx *RequestContext, req *AWSRequest, resourceID string) (*AWSResponse, error) {
	goCtx := context.Background()
	prefix := "filesystem:" + reqCtx.AccountID + "/" + reqCtx.Region + "/"

	fsIDFilter := resourceID
	if fsIDFilter == "" {
		fsIDFilter = req.Params["FileSystemId"]
	}

	if fsIDFilter != "" {
		data, err := p.state.Get(goCtx, efsNamespace, prefix+fsIDFilter)
		if err != nil {
			return nil, fmt.Errorf("efs describeFileSystems get: %w", err)
		}
		if data == nil {
			return nil, &AWSError{Code: "FileSystemNotFound", Message: "File system " + fsIDFilter + " does not exist.", HTTPStatus: http.StatusNotFound}
		}
		var fs EFSFileSystem
		if err := json.Unmarshal(data, &fs); err != nil {
			return nil, fmt.Errorf("efs describeFileSystems unmarshal: %w", err)
		}
		return efsJSONResponse(http.StatusOK, map[string]interface{}{
			"FileSystems": efsFileSystemsToWire([]EFSFileSystem{fs}),
		})
	}

	ids, err := loadStringIndex(goCtx, p.state, efsNamespace, "filesystem_ids:"+reqCtx.AccountID+"/"+reqCtx.Region)
	if err != nil {
		return nil, fmt.Errorf("efs describeFileSystems list: %w", err)
	}
	var filesystems []EFSFileSystem
	for _, id := range ids {
		data, err := p.state.Get(goCtx, efsNamespace, prefix+id)
		if err != nil || data == nil {
			continue
		}
		var fs EFSFileSystem
		if json.Unmarshal(data, &fs) != nil {
			continue
		}
		filesystems = append(filesystems, fs)
	}
	return efsJSONResponse(http.StatusOK, map[string]interface{}{
		"FileSystems": efsFileSystemsToWire(filesystems),
	})
}

func (p *EFSPlugin) updateFileSystem(reqCtx *RequestContext, req *AWSRequest, fsID string) (*AWSResponse, error) {
	if fsID == "" {
		return nil, efsBadRequest("FileSystemId is required")
	}

	var input struct {
		ThroughputMode               string  `json:"ThroughputMode"`
		ProvisionedThroughputInMibps float64 `json:"ProvisionedThroughputInMibps"`
	}
	if len(req.Body) > 0 {
		if err := json.Unmarshal(req.Body, &input); err != nil {
			return nil, efsInvalidBody()
		}
	}

	goCtx := context.Background()
	key := "filesystem:" + reqCtx.AccountID + "/" + reqCtx.Region + "/" + fsID
	data, err := p.state.Get(goCtx, efsNamespace, key)
	if err != nil {
		return nil, fmt.Errorf("efs updateFileSystem get: %w", err)
	}
	if data == nil {
		return nil, &AWSError{Code: "FileSystemNotFound", Message: "File system " + fsID + " does not exist.", HTTPStatus: http.StatusNotFound}
	}
	var fs EFSFileSystem
	if err := json.Unmarshal(data, &fs); err != nil {
		return nil, fmt.Errorf("efs updateFileSystem unmarshal: %w", err)
	}
	if input.ThroughputMode != "" {
		fs.ThroughputMode = input.ThroughputMode
	}
	updated, err := json.Marshal(fs)
	if err != nil {
		return nil, fmt.Errorf("efs updateFileSystem marshal: %w", err)
	}
	if err := p.state.Put(goCtx, efsNamespace, key, updated); err != nil {
		return nil, fmt.Errorf("efs updateFileSystem put: %w", err)
	}
	return efsJSONResponse(http.StatusAccepted, efsFileSystemToWire(fs))
}

func (p *EFSPlugin) deleteFileSystem(reqCtx *RequestContext, _ *AWSRequest, fsID string) (*AWSResponse, error) {
	if fsID == "" {
		return nil, efsBadRequest("FileSystemId is required")
	}
	goCtx := context.Background()
	key := "filesystem:" + reqCtx.AccountID + "/" + reqCtx.Region + "/" + fsID
	if err := p.state.Delete(goCtx, efsNamespace, key); err != nil {
		return nil, fmt.Errorf("efs deleteFileSystem delete: %w", err)
	}
	if err := removeFromStringIndex(goCtx, p.state, efsNamespace, "filesystem_ids:"+reqCtx.AccountID+"/"+reqCtx.Region, fsID); err != nil {
		return nil, fmt.Errorf("efs deleteFileSystem index: %w", err)
	}
	return &AWSResponse{StatusCode: http.StatusNoContent, Headers: map[string]string{}, Body: nil}, nil
}

// --- AccessPoint operations ---

func (p *EFSPlugin) createAccessPoint(reqCtx *RequestContext, req *AWSRequest) (*AWSResponse, error) {
	var input efsCreateAccessPointInput
	if err := decodeEFSBody(req.Body, &input); err != nil {
		return nil, efsInvalidBody()
	}
	if input.FileSystemID == "" {
		return nil, efsBadRequest("FileSystemId is required")
	}
	fsID, err := p.resolveEFSFileSystem(context.Background(), reqCtx, input.FileSystemID)
	if err != nil {
		return nil, err
	}

	apID := generateEFSAccessPointID(reqCtx.IDs)
	arn := fmt.Sprintf("arn:aws:elasticfilesystem:%s:%s:access-point/%s",
		reqCtx.Region, reqCtx.AccountID, apID)

	var name string
	for _, t := range input.Tags {
		if t.Key == "Name" {
			name = t.Value
			break
		}
	}

	ap := EFSAccessPoint{
		AccessPointID:  apID,
		AccessPointArn: arn,
		FileSystemID:   fsID,
		LifeCycleState: "available",
		Name:           name,
		PosixUser:      input.PosixUser,
		RootDirectory:  input.RootDirectory,
		Tags:           input.Tags,
		AccountID:      reqCtx.AccountID,
		Region:         reqCtx.Region,
	}

	data, err := json.Marshal(ap)
	if err != nil {
		return nil, fmt.Errorf("efs createAccessPoint marshal: %w", err)
	}
	goCtx := context.Background()
	key := "accesspoint:" + reqCtx.AccountID + "/" + reqCtx.Region + "/" + apID
	if err := p.state.Put(goCtx, efsNamespace, key, data); err != nil {
		return nil, fmt.Errorf("efs createAccessPoint put: %w", err)
	}
	if err := updateStringIndex(goCtx, p.state, efsNamespace, "accesspoint_ids:"+reqCtx.AccountID+"/"+reqCtx.Region, apID); err != nil {
		return nil, fmt.Errorf("efs createAccessPoint index: %w", err)
	}

	return efsJSONResponse(http.StatusOK, efsAccessPointToWire(ap))
}

func (p *EFSPlugin) describeAccessPoints(reqCtx *RequestContext, req *AWSRequest, resourceID string) (*AWSResponse, error) {
	goCtx := context.Background()
	prefix := "accesspoint:" + reqCtx.AccountID + "/" + reqCtx.Region + "/"

	apIDFilter := resourceID
	if apIDFilter == "" {
		apIDFilter = req.Params["AccessPointId"]
	}

	if apIDFilter != "" {
		data, err := p.state.Get(goCtx, efsNamespace, prefix+apIDFilter)
		if err != nil {
			return nil, fmt.Errorf("efs describeAccessPoints get: %w", err)
		}
		if data == nil {
			return nil, &AWSError{Code: "AccessPointNotFound", Message: "Access point " + apIDFilter + " does not exist.", HTTPStatus: http.StatusNotFound}
		}
		var ap EFSAccessPoint
		if err := json.Unmarshal(data, &ap); err != nil {
			return nil, fmt.Errorf("efs describeAccessPoints unmarshal: %w", err)
		}
		return efsJSONResponse(http.StatusOK, map[string]interface{}{
			"AccessPoints": efsAccessPointsToWire([]EFSAccessPoint{ap}),
		})
	}

	fsIDFilter := req.Params["FileSystemId"]

	ids, err := loadStringIndex(goCtx, p.state, efsNamespace, "accesspoint_ids:"+reqCtx.AccountID+"/"+reqCtx.Region)
	if err != nil {
		return nil, fmt.Errorf("efs describeAccessPoints list: %w", err)
	}
	var accessPoints []EFSAccessPoint
	for _, id := range ids {
		data, err := p.state.Get(goCtx, efsNamespace, prefix+id)
		if err != nil || data == nil {
			continue
		}
		var ap EFSAccessPoint
		if json.Unmarshal(data, &ap) != nil {
			continue
		}
		if fsIDFilter != "" && ap.FileSystemID != fsIDFilter {
			continue
		}
		accessPoints = append(accessPoints, ap)
	}
	return efsJSONResponse(http.StatusOK, map[string]interface{}{
		"AccessPoints": efsAccessPointsToWire(accessPoints),
	})
}

func (p *EFSPlugin) deleteAccessPoint(reqCtx *RequestContext, _ *AWSRequest, apID string) (*AWSResponse, error) {
	if apID == "" {
		return nil, efsBadRequest("AccessPointId is required")
	}
	goCtx := context.Background()
	key := "accesspoint:" + reqCtx.AccountID + "/" + reqCtx.Region + "/" + apID
	if err := p.state.Delete(goCtx, efsNamespace, key); err != nil {
		return nil, fmt.Errorf("efs deleteAccessPoint delete: %w", err)
	}
	if err := removeFromStringIndex(goCtx, p.state, efsNamespace, "accesspoint_ids:"+reqCtx.AccountID+"/"+reqCtx.Region, apID); err != nil {
		return nil, fmt.Errorf("efs deleteAccessPoint index: %w", err)
	}
	return &AWSResponse{StatusCode: http.StatusNoContent, Headers: map[string]string{}, Body: nil}, nil
}

// --- MountTarget operations ---

func (p *EFSPlugin) createMountTarget(reqCtx *RequestContext, req *AWSRequest) (*AWSResponse, error) {
	var input efsCreateMountTargetInput
	if err := decodeEFSBody(req.Body, &input); err != nil {
		return nil, efsInvalidBody()
	}
	if input.FileSystemID == "" {
		return nil, efsBadRequest("FileSystemId is required")
	}
	fsID, err := p.resolveEFSFileSystem(context.Background(), reqCtx, input.FileSystemID)
	if err != nil {
		return nil, err
	}

	mtID := generateEFSMountTargetID(reqCtx.IDs)
	mt := EFSMountTarget{
		MountTargetID:  mtID,
		FileSystemID:   fsID,
		SubnetID:       input.SubnetID,
		LifeCycleState: "available",
		IPAddress:      input.IPAddress,
		AccountID:      reqCtx.AccountID,
		Region:         reqCtx.Region,
	}

	data, err := json.Marshal(mt)
	if err != nil {
		return nil, fmt.Errorf("efs createMountTarget marshal: %w", err)
	}
	goCtx := context.Background()
	key := "mounttarget:" + reqCtx.AccountID + "/" + reqCtx.Region + "/" + mtID
	if err := p.state.Put(goCtx, efsNamespace, key, data); err != nil {
		return nil, fmt.Errorf("efs createMountTarget put: %w", err)
	}
	if err := updateStringIndex(goCtx, p.state, efsNamespace, "mounttarget_ids:"+reqCtx.AccountID+"/"+reqCtx.Region, mtID); err != nil {
		return nil, fmt.Errorf("efs createMountTarget index: %w", err)
	}
	if err := updateStringIndex(goCtx, p.state, efsNamespace, "mounttarget_by_fs:"+reqCtx.AccountID+"/"+reqCtx.Region+"/"+fsID, mtID); err != nil {
		return nil, fmt.Errorf("efs createMountTarget index: %w", err)
	}
	if err := p.incrementMountTargetCount(goCtx, reqCtx, fsID); err != nil {
		return nil, err
	}

	return efsJSONResponse(http.StatusOK, efsMountTargetToWire(mt))
}

func (p *EFSPlugin) describeMountTargets(reqCtx *RequestContext, req *AWSRequest, resourceID string) (*AWSResponse, error) {
	goCtx := context.Background()
	prefix := "mounttarget:" + reqCtx.AccountID + "/" + reqCtx.Region + "/"

	mtIDFilter := resourceID
	if mtIDFilter == "" {
		mtIDFilter = req.Params["MountTargetId"]
	}
	fsIDFilter := req.Params["FileSystemId"]

	// An access point names its file system, whose mount targets are the ones listed
	// (API_DescribeMountTargets, AccessPointId). A MountTargetId or FileSystemId in the same
	// request is read first, in the order authorization reads them ([efsAuthzResourceARN]).
	if mtIDFilter == "" && fsIDFilter == "" {
		if apID := req.Params["AccessPointId"]; apID != "" {
			data, err := p.state.Get(goCtx, efsNamespace, "accesspoint:"+reqCtx.AccountID+"/"+reqCtx.Region+"/"+apID)
			if err != nil {
				return nil, fmt.Errorf("efs describeMountTargets access point get: %w", err)
			}
			if data == nil {
				return nil, &AWSError{Code: "AccessPointNotFound", Message: "Access point " + apID + " does not exist.", HTTPStatus: http.StatusNotFound}
			}
			var ap EFSAccessPoint
			if err := json.Unmarshal(data, &ap); err != nil {
				return nil, fmt.Errorf("efs describeMountTargets access point unmarshal: %w", err)
			}
			fsIDFilter = ap.FileSystemID
		}
	}

	if mtIDFilter != "" {
		data, err := p.state.Get(goCtx, efsNamespace, prefix+mtIDFilter)
		if err != nil {
			return nil, fmt.Errorf("efs describeMountTargets get: %w", err)
		}
		if data == nil {
			return nil, &AWSError{Code: "MountTargetNotFound", Message: "Mount target " + mtIDFilter + " does not exist.", HTTPStatus: http.StatusNotFound}
		}
		var mt EFSMountTarget
		if err := json.Unmarshal(data, &mt); err != nil {
			return nil, fmt.Errorf("efs describeMountTargets unmarshal: %w", err)
		}
		return efsJSONResponse(http.StatusOK, map[string]interface{}{
			"MountTargets": efsMountTargetsToWire([]EFSMountTarget{mt}),
		})
	}

	var (
		ids []string
		err error
	)
	if fsIDFilter != "" {
		ids, err = loadStringIndex(goCtx, p.state, efsNamespace, "mounttarget_by_fs:"+reqCtx.AccountID+"/"+reqCtx.Region+"/"+fsIDFilter)
	} else {
		ids, err = loadStringIndex(goCtx, p.state, efsNamespace, "mounttarget_ids:"+reqCtx.AccountID+"/"+reqCtx.Region)
	}
	if err != nil {
		return nil, fmt.Errorf("efs describeMountTargets list: %w", err)
	}

	var mountTargets []EFSMountTarget
	for _, id := range ids {
		data, err := p.state.Get(goCtx, efsNamespace, prefix+id)
		if err != nil || data == nil {
			continue
		}
		var mt EFSMountTarget
		if json.Unmarshal(data, &mt) != nil {
			continue
		}
		mountTargets = append(mountTargets, mt)
	}
	return efsJSONResponse(http.StatusOK, map[string]interface{}{
		"MountTargets": efsMountTargetsToWire(mountTargets),
	})
}

func (p *EFSPlugin) deleteMountTarget(reqCtx *RequestContext, _ *AWSRequest, mtID string) (*AWSResponse, error) {
	if mtID == "" {
		return nil, efsBadRequest("MountTargetId is required")
	}
	goCtx := context.Background()
	key := "mounttarget:" + reqCtx.AccountID + "/" + reqCtx.Region + "/" + mtID

	data, err := p.state.Get(goCtx, efsNamespace, key)
	if err != nil {
		return nil, fmt.Errorf("efs deleteMountTarget get: %w", err)
	}
	var fsID string
	if data != nil {
		var mt EFSMountTarget
		if json.Unmarshal(data, &mt) == nil {
			fsID = mt.FileSystemID
		}
	}

	if err := p.state.Delete(goCtx, efsNamespace, key); err != nil {
		return nil, fmt.Errorf("efs deleteMountTarget delete: %w", err)
	}
	if err := removeFromStringIndex(goCtx, p.state, efsNamespace, "mounttarget_ids:"+reqCtx.AccountID+"/"+reqCtx.Region, mtID); err != nil {
		return nil, fmt.Errorf("efs deleteMountTarget index: %w", err)
	}
	if fsID != "" {
		if err := removeFromStringIndex(goCtx, p.state, efsNamespace, "mounttarget_by_fs:"+reqCtx.AccountID+"/"+reqCtx.Region+"/"+fsID, mtID); err != nil {
			return nil, fmt.Errorf("efs deleteMountTarget index: %w", err)
		}
		if err := p.decrementMountTargetCount(goCtx, reqCtx, fsID); err != nil {
			return nil, err
		}
	}
	return &AWSResponse{StatusCode: http.StatusNoContent, Headers: map[string]string{}, Body: nil}, nil
}

// --- Tagging operations ---

func (p *EFSPlugin) tagResource(reqCtx *RequestContext, req *AWSRequest, resourceID string) (*AWSResponse, error) {
	if resourceID == "" {
		return nil, efsBadRequest("ResourceId is required")
	}
	var input struct {
		Tags []EFSTag `json:"Tags"`
	}
	if err := json.Unmarshal(req.Body, &input); err != nil {
		return nil, efsInvalidBody()
	}

	goCtx := context.Background()
	if err := p.mergeEFSTags(goCtx, reqCtx, resourceID, input.Tags, nil); err != nil {
		return nil, err
	}
	return &AWSResponse{StatusCode: http.StatusNoContent, Headers: map[string]string{}, Body: nil}, nil
}

func (p *EFSPlugin) listTagsForResource(reqCtx *RequestContext, _ *AWSRequest, resourceID string) (*AWSResponse, error) {
	if resourceID == "" {
		return nil, efsBadRequest("ResourceId is required")
	}
	goCtx := context.Background()
	tags, err := p.loadEFSTags(goCtx, reqCtx, resourceID)
	if err != nil {
		return nil, err
	}
	if tags == nil {
		tags = []EFSTag{}
	}
	return efsJSONResponse(http.StatusOK, map[string]interface{}{"Tags": tags})
}

func (p *EFSPlugin) untagResource(reqCtx *RequestContext, req *AWSRequest, resourceID string) (*AWSResponse, error) {
	if resourceID == "" {
		return nil, efsBadRequest("ResourceId is required")
	}
	tagKeysParam := req.Params["tagKeys"]
	var keys []string
	if tagKeysParam != "" {
		keys = strings.Split(tagKeysParam, ",")
	}

	goCtx := context.Background()
	if err := p.mergeEFSTags(goCtx, reqCtx, resourceID, nil, keys); err != nil {
		return nil, err
	}
	return &AWSResponse{StatusCode: http.StatusNoContent, Headers: map[string]string{}, Body: nil}, nil
}

// --- Internal helpers ---

func (p *EFSPlugin) mergeEFSTags(goCtx context.Context, reqCtx *RequestContext, resourceID string, addTags []EFSTag, removeKeys []string) error {
	if strings.HasPrefix(resourceID, "fs-") {
		key := "filesystem:" + reqCtx.AccountID + "/" + reqCtx.Region + "/" + resourceID
		raw, err := p.state.Get(goCtx, efsNamespace, key)
		if err != nil {
			return fmt.Errorf("efs mergeEFSTags get fs: %w", err)
		}
		if raw == nil {
			return &AWSError{Code: "FileSystemNotFound", Message: "File system " + resourceID + " does not exist.", HTTPStatus: http.StatusNotFound}
		}
		var fs EFSFileSystem
		if err := json.Unmarshal(raw, &fs); err != nil {
			return fmt.Errorf("efs mergeEFSTags unmarshal fs: %w", err)
		}
		fs.EverTagged = taggingEverTagged(fs.EverTagged, len(fs.Tags), len(addTags))
		fs.Tags = mergeEFSTagSlice(fs.Tags, addTags, removeKeys)
		updated, err := json.Marshal(fs)
		if err != nil {
			return fmt.Errorf("efs mergeEFSTags marshal: %w", err)
		}
		return p.state.Put(goCtx, efsNamespace, key, updated)
	}

	if strings.HasPrefix(resourceID, "fsap-") {
		key := "accesspoint:" + reqCtx.AccountID + "/" + reqCtx.Region + "/" + resourceID
		raw, err := p.state.Get(goCtx, efsNamespace, key)
		if err != nil {
			return fmt.Errorf("efs mergeEFSTags get ap: %w", err)
		}
		if raw == nil {
			return &AWSError{Code: "AccessPointNotFound", Message: "Access point " + resourceID + " does not exist.", HTTPStatus: http.StatusNotFound}
		}
		var ap EFSAccessPoint
		if err := json.Unmarshal(raw, &ap); err != nil {
			return fmt.Errorf("efs mergeEFSTags unmarshal ap: %w", err)
		}
		ap.EverTagged = taggingEverTagged(ap.EverTagged, len(ap.Tags), len(addTags))
		ap.Tags = mergeEFSTagSlice(ap.Tags, addTags, removeKeys)
		updated, err := json.Marshal(ap)
		if err != nil {
			return fmt.Errorf("efs mergeEFSTags marshal: %w", err)
		}
		return p.state.Put(goCtx, efsNamespace, key, updated)
	}

	return efsBadRequest("Unknown resource ID prefix for " + resourceID)
}

func (p *EFSPlugin) loadEFSTags(goCtx context.Context, reqCtx *RequestContext, resourceID string) ([]EFSTag, error) {
	if strings.HasPrefix(resourceID, "fs-") {
		key := "filesystem:" + reqCtx.AccountID + "/" + reqCtx.Region + "/" + resourceID
		raw, err := p.state.Get(goCtx, efsNamespace, key)
		if err != nil {
			return nil, fmt.Errorf("efs loadEFSTags get fs: %w", err)
		}
		if raw == nil {
			return nil, &AWSError{Code: "FileSystemNotFound", Message: "File system " + resourceID + " does not exist.", HTTPStatus: http.StatusNotFound}
		}
		var fs EFSFileSystem
		if err := json.Unmarshal(raw, &fs); err != nil {
			return nil, fmt.Errorf("efs loadEFSTags unmarshal: %w", err)
		}
		return fs.Tags, nil
	}

	if strings.HasPrefix(resourceID, "fsap-") {
		key := "accesspoint:" + reqCtx.AccountID + "/" + reqCtx.Region + "/" + resourceID
		raw, err := p.state.Get(goCtx, efsNamespace, key)
		if err != nil {
			return nil, fmt.Errorf("efs loadEFSTags get ap: %w", err)
		}
		if raw == nil {
			return nil, &AWSError{Code: "AccessPointNotFound", Message: "Access point " + resourceID + " does not exist.", HTTPStatus: http.StatusNotFound}
		}
		var ap EFSAccessPoint
		if err := json.Unmarshal(raw, &ap); err != nil {
			return nil, fmt.Errorf("efs loadEFSTags unmarshal: %w", err)
		}
		return ap.Tags, nil
	}

	return nil, efsBadRequest("Unknown resource ID prefix for " + resourceID)
}

// mergeEFSTagSlice applies add and remove operations to an []EFSTag slice.
func mergeEFSTagSlice(existing []EFSTag, add []EFSTag, removeKeys []string) []EFSTag {
	m := make(map[string]string, len(existing))
	for _, t := range existing {
		m[t.Key] = t.Value
	}
	for _, t := range add {
		m[t.Key] = t.Value
	}
	for _, k := range removeKeys {
		delete(m, k)
	}
	out := make([]EFSTag, 0, len(m))
	for k, v := range m {
		out = append(out, EFSTag{Key: k, Value: v})
	}
	return out
}

// resolveEFSFileSystem returns the ID of the file system a create's FileSystemId names, read with
// [efsFileSystemID], or FileSystemNotFound (404) when it names none in the caller's account and
// region. The message is the plugin's own, the one its describe answers an absent file system with.
func (p *EFSPlugin) resolveEFSFileSystem(goCtx context.Context, reqCtx *RequestContext, value string) (string, error) {
	if id, local := efsFileSystemID(value, reqCtx.Region, reqCtx.AccountID); local {
		raw, err := p.state.Get(goCtx, efsNamespace, "filesystem:"+reqCtx.AccountID+"/"+reqCtx.Region+"/"+id)
		if err != nil {
			return "", fmt.Errorf("efs resolve file system get: %w", err)
		}
		if raw != nil {
			return id, nil
		}
	}
	return "", &AWSError{Code: "FileSystemNotFound", Message: "File system " + value + " does not exist.", HTTPStatus: http.StatusNotFound}
}

// incrementMountTargetCount increments NumberOfMountTargets on a file system.
func (p *EFSPlugin) incrementMountTargetCount(goCtx context.Context, reqCtx *RequestContext, fsID string) error {
	return p.adjustMountTargetCount(goCtx, reqCtx, fsID, 1)
}

// decrementMountTargetCount decrements NumberOfMountTargets on a file system, never below zero.
func (p *EFSPlugin) decrementMountTargetCount(goCtx context.Context, reqCtx *RequestContext, fsID string) error {
	return p.adjustMountTargetCount(goCtx, reqCtx, fsID, -1)
}

// adjustMountTargetCount adds delta to a file system's NumberOfMountTargets, clamped at zero.
//
// A file system that no longer exists is left alone. A store or encoding failure is returned
// rather than dropped, so a mount-target write never answers success over a count it failed to
// record (#1365).
func (p *EFSPlugin) adjustMountTargetCount(goCtx context.Context, reqCtx *RequestContext, fsID string, delta int) error {
	key := "filesystem:" + reqCtx.AccountID + "/" + reqCtx.Region + "/" + fsID
	raw, err := p.state.Get(goCtx, efsNamespace, key)
	if err != nil {
		return fmt.Errorf("efs adjustMountTargetCount get: %w", err)
	}
	if raw == nil {
		return nil
	}
	var fs EFSFileSystem
	if err := json.Unmarshal(raw, &fs); err != nil {
		return fmt.Errorf("efs adjustMountTargetCount unmarshal: %w", err)
	}
	fs.NumberOfMountTargets += delta
	if fs.NumberOfMountTargets < 0 {
		fs.NumberOfMountTargets = 0
	}
	updated, err := json.Marshal(fs)
	if err != nil {
		return fmt.Errorf("efs adjustMountTargetCount marshal: %w", err)
	}
	if err := p.state.Put(goCtx, efsNamespace, key, updated); err != nil {
		return fmt.Errorf("efs adjustMountTargetCount put: %w", err)
	}
	return nil
}

// efsJSONResponse serializes v to JSON and returns an AWSResponse.
func efsJSONResponse(status int, v interface{}) (*AWSResponse, error) {
	body, err := json.Marshal(v)
	if err != nil {
		return nil, fmt.Errorf("efs json marshal: %w", err)
	}
	return &AWSResponse{
		StatusCode: status,
		Headers:    map[string]string{"Content-Type": "application/json"},
		Body:       body,
	}, nil
}

// generateEFSFileSystemID mints an EFS file system ID (fs- + 16 hex chars) from m.
func generateEFSFileSystemID(m *IDMint) string {
	return "fs-" + m.Hex(8)
}

// generateEFSAccessPointID mints an EFS access point ID (fsap- + 16 hex chars) from m.
func generateEFSAccessPointID(m *IDMint) string {
	return "fsap-" + m.Hex(8)
}

// generateEFSMountTargetID mints an EFS mount target ID (fsmt- + 16 hex chars) from m.
func generateEFSMountTargetID(m *IDMint) string {
	return "fsmt-" + m.Hex(8)
}
