package emulator_test

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/scttfrdmn/substrate/emulator"
)

// newEFSTestServer builds a minimal server with the EFS plugin registered.
func newEFSTestServer(t *testing.T) *httptest.Server {
	t.Helper()
	registry := emulator.NewPluginRegistry()
	store := emulator.NewEventStore(emulator.EventStoreConfig{Enabled: true, Backend: "memory"})
	state := emulator.NewMemoryStateManager()
	tc := emulator.NewTimeController(time.Now())
	logger := emulator.NewDefaultLogger(0, false)

	p := &emulator.EFSPlugin{}
	if err := p.Initialize(t.Context(), emulator.PluginConfig{ //nolint:contextcheck
		State:   state,
		Logger:  logger,
		Options: map[string]any{"time_controller": tc},
	}); err != nil {
		t.Fatalf("initialize efs plugin: %v", err)
	}
	registry.Register(p)

	cfg := emulator.DefaultConfig()
	srv := emulator.NewServer(*cfg, registry, store, state, tc, logger)
	ts := httptest.NewServer(srv)
	t.Cleanup(ts.Close)
	return ts
}

// efsRequest sends an EFS REST/JSON request and returns the response.
func efsRequest(t *testing.T, ts *httptest.Server, method, path string, body interface{}) *http.Response {
	t.Helper()
	var bodyReader io.Reader
	if body != nil {
		data, err := json.Marshal(body)
		if err != nil {
			t.Fatalf("marshal efs request body: %v", err)
		}
		bodyReader = bytes.NewReader(data)
	}
	req, err := http.NewRequest(method, ts.URL+path, bodyReader)
	if err != nil {
		t.Fatalf("build efs request: %v", err)
	}
	req.Host = "elasticfilesystem.us-east-1.amazonaws.com"
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("do efs request: %v", err)
	}
	return resp
}

// efsBody reads and closes the response body.
func efsBody(t *testing.T, r *http.Response) []byte {
	t.Helper()
	defer r.Body.Close() //nolint:errcheck
	b, err := io.ReadAll(r.Body)
	if err != nil {
		t.Fatalf("read efs response body: %v", err)
	}
	return b
}

func TestEFSPlugin_CreateDescribeDeleteFileSystem(t *testing.T) {
	ts := newEFSTestServer(t)

	// Create a file system.
	resp := efsRequest(t, ts, http.MethodPost, "/2015-02-01/file-systems", map[string]interface{}{
		"CreationToken":   "my-token",
		"PerformanceMode": "generalPurpose",
		"Tags":            []map[string]string{{"Key": "Name", "Value": "my-fs"}},
	})
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("CreateFileSystem: expected 201, got %d: %s", resp.StatusCode, efsBody(t, resp))
	}
	var created struct {
		FileSystemID   string `json:"FileSystemId"`
		FileSystemArn  string `json:"FileSystemArn"`
		LifeCycleState string `json:"LifeCycleState"`
		Name           string `json:"Name"`
	}
	if err := json.Unmarshal(efsBody(t, resp), &created); err != nil {
		t.Fatalf("decode create response: %v", err)
	}
	if created.FileSystemID == "" {
		t.Fatal("FileSystemId empty")
	}
	if created.LifeCycleState != "available" {
		t.Errorf("expected available, got %s", created.LifeCycleState)
	}
	if created.Name != "my-fs" {
		t.Errorf("expected Name=my-fs, got %s", created.Name)
	}
	if created.FileSystemArn == "" {
		t.Error("FileSystemArn empty")
	}
	fsID := created.FileSystemID

	// DescribeFileSystems — list all.
	resp2 := efsRequest(t, ts, http.MethodGet, "/2015-02-01/file-systems", nil)
	if resp2.StatusCode != http.StatusOK {
		t.Fatalf("DescribeFileSystems list: expected 200, got %d", resp2.StatusCode)
	}
	var list struct {
		FileSystems []struct {
			FileSystemID string `json:"FileSystemId"`
		} `json:"FileSystems"`
	}
	if err := json.Unmarshal(efsBody(t, resp2), &list); err != nil {
		t.Fatalf("decode list: %v", err)
	}
	if len(list.FileSystems) == 0 {
		t.Fatal("expected at least 1 filesystem")
	}

	// DescribeFileSystems — by path ID.
	resp3 := efsRequest(t, ts, http.MethodGet, "/2015-02-01/file-systems/"+fsID, nil)
	if resp3.StatusCode != http.StatusOK {
		t.Fatalf("DescribeFileSystems by ID: expected 200, got %d", resp3.StatusCode)
	}
	var single struct {
		FileSystems []struct {
			FileSystemID string `json:"FileSystemId"`
		} `json:"FileSystems"`
	}
	if err := json.Unmarshal(efsBody(t, resp3), &single); err != nil {
		t.Fatalf("decode single: %v", err)
	}
	if len(single.FileSystems) != 1 || single.FileSystems[0].FileSystemID != fsID {
		t.Errorf("expected fsID %s in response", fsID)
	}

	// DeleteFileSystem.
	resp4 := efsRequest(t, ts, http.MethodDelete, "/2015-02-01/file-systems/"+fsID, nil)
	if resp4.StatusCode != http.StatusNoContent {
		t.Fatalf("DeleteFileSystem: expected 204, got %d", resp4.StatusCode)
	}
	_ = efsBody(t, resp4)

	// Confirm gone.
	resp5 := efsRequest(t, ts, http.MethodGet, "/2015-02-01/file-systems/"+fsID, nil)
	if resp5.StatusCode != http.StatusNotFound {
		t.Fatalf("expected 404 after delete, got %d", resp5.StatusCode)
	}
	_ = efsBody(t, resp5)
}

func TestEFSPlugin_AccessPoint(t *testing.T) {
	ts := newEFSTestServer(t)

	// Create a file system.
	resp := efsRequest(t, ts, http.MethodPost, "/2015-02-01/file-systems", map[string]interface{}{
		"CreationToken": "ap-test",
	})
	var fs struct {
		FileSystemID string `json:"FileSystemId"`
	}
	if err := json.Unmarshal(efsBody(t, resp), &fs); err != nil {
		t.Fatalf("decode fs: %v", err)
	}

	// Create access point.
	resp2 := efsRequest(t, ts, http.MethodPost, "/2015-02-01/access-points", map[string]interface{}{
		"FileSystemId": fs.FileSystemID,
		"Tags":         []map[string]string{{"Key": "Name", "Value": "my-ap"}},
	})
	if resp2.StatusCode != http.StatusOK {
		t.Fatalf("CreateAccessPoint: expected 200, got %d: %s", resp2.StatusCode, efsBody(t, resp2))
	}
	var ap struct {
		AccessPointID  string `json:"AccessPointId"`
		AccessPointArn string `json:"AccessPointArn"`
		FileSystemID   string `json:"FileSystemId"`
		LifeCycleState string `json:"LifeCycleState"`
	}
	if err := json.Unmarshal(efsBody(t, resp2), &ap); err != nil {
		t.Fatalf("decode ap: %v", err)
	}
	if ap.AccessPointID == "" {
		t.Fatal("AccessPointId empty")
	}
	if ap.FileSystemID != fs.FileSystemID {
		t.Errorf("FileSystemId mismatch: got %s", ap.FileSystemID)
	}
	if ap.LifeCycleState != "available" {
		t.Errorf("expected available, got %s", ap.LifeCycleState)
	}

	// DescribeAccessPoints — filter by FS ID.
	resp3 := efsRequest(t, ts, http.MethodGet, "/2015-02-01/access-points?FileSystemId="+fs.FileSystemID, nil)
	if resp3.StatusCode != http.StatusOK {
		t.Fatalf("DescribeAccessPoints: expected 200, got %d", resp3.StatusCode)
	}
	var apList struct {
		AccessPoints []struct {
			AccessPointID string `json:"AccessPointId"`
		} `json:"AccessPoints"`
	}
	if err := json.Unmarshal(efsBody(t, resp3), &apList); err != nil {
		t.Fatalf("decode apList: %v", err)
	}
	if len(apList.AccessPoints) != 1 {
		t.Fatalf("expected 1 access point, got %d", len(apList.AccessPoints))
	}

	// DeleteAccessPoint.
	resp4 := efsRequest(t, ts, http.MethodDelete, "/2015-02-01/access-points/"+ap.AccessPointID, nil)
	if resp4.StatusCode != http.StatusNoContent {
		t.Fatalf("DeleteAccessPoint: expected 204, got %d", resp4.StatusCode)
	}
	_ = efsBody(t, resp4)
}

func TestEFSPlugin_MountTarget(t *testing.T) {
	ts := newEFSTestServer(t)

	// Create file system.
	resp := efsRequest(t, ts, http.MethodPost, "/2015-02-01/file-systems", map[string]interface{}{
		"CreationToken": "mt-test",
	})
	var fs struct {
		FileSystemID         string `json:"FileSystemId"`
		NumberOfMountTargets int    `json:"NumberOfMountTargets"`
	}
	if err := json.Unmarshal(efsBody(t, resp), &fs); err != nil {
		t.Fatalf("decode fs: %v", err)
	}

	// Create mount target.
	resp2 := efsRequest(t, ts, http.MethodPost, "/2015-02-01/mount-targets", map[string]interface{}{
		"FileSystemId": fs.FileSystemID,
		"SubnetId":     "subnet-abc123",
	})
	if resp2.StatusCode != http.StatusOK {
		t.Fatalf("CreateMountTarget: expected 200, got %d: %s", resp2.StatusCode, efsBody(t, resp2))
	}
	var mt struct {
		MountTargetID  string `json:"MountTargetId"`
		FileSystemID   string `json:"FileSystemId"`
		SubnetID       string `json:"SubnetId"`
		LifeCycleState string `json:"LifeCycleState"`
	}
	if err := json.Unmarshal(efsBody(t, resp2), &mt); err != nil {
		t.Fatalf("decode mt: %v", err)
	}
	if mt.MountTargetID == "" {
		t.Fatal("MountTargetId empty")
	}
	if mt.LifeCycleState != "available" {
		t.Errorf("expected available, got %s", mt.LifeCycleState)
	}

	// DescribeMountTargets by FileSystemId.
	resp3 := efsRequest(t, ts, http.MethodGet, "/2015-02-01/mount-targets?FileSystemId="+fs.FileSystemID, nil)
	if resp3.StatusCode != http.StatusOK {
		t.Fatalf("DescribeMountTargets: expected 200, got %d", resp3.StatusCode)
	}
	var mtList struct {
		MountTargets []struct {
			MountTargetID string `json:"MountTargetId"`
		} `json:"MountTargets"`
	}
	if err := json.Unmarshal(efsBody(t, resp3), &mtList); err != nil {
		t.Fatalf("decode mtList: %v", err)
	}
	if len(mtList.MountTargets) != 1 {
		t.Fatalf("expected 1 mount target, got %d", len(mtList.MountTargets))
	}

	// Verify mount target count incremented on FS.
	resp4 := efsRequest(t, ts, http.MethodGet, "/2015-02-01/file-systems/"+fs.FileSystemID, nil)
	var fsUpdated struct {
		FileSystems []struct {
			NumberOfMountTargets int `json:"NumberOfMountTargets"`
		} `json:"FileSystems"`
	}
	if err := json.Unmarshal(efsBody(t, resp4), &fsUpdated); err != nil {
		t.Fatalf("decode fsUpdated: %v", err)
	}
	if len(fsUpdated.FileSystems) == 1 && fsUpdated.FileSystems[0].NumberOfMountTargets != 1 {
		t.Errorf("expected NumberOfMountTargets=1, got %d", fsUpdated.FileSystems[0].NumberOfMountTargets)
	}

	// DeleteMountTarget.
	resp5 := efsRequest(t, ts, http.MethodDelete, "/2015-02-01/mount-targets/"+mt.MountTargetID, nil)
	if resp5.StatusCode != http.StatusNoContent {
		t.Fatalf("DeleteMountTarget: expected 204, got %d", resp5.StatusCode)
	}
	_ = efsBody(t, resp5)
}

func TestEFSPlugin_TagResourceAndList(t *testing.T) {
	ts := newEFSTestServer(t)

	// Create file system.
	resp := efsRequest(t, ts, http.MethodPost, "/2015-02-01/file-systems", map[string]interface{}{
		"CreationToken": "tag-test",
	})
	var fs struct {
		FileSystemID string `json:"FileSystemId"`
	}
	if err := json.Unmarshal(efsBody(t, resp), &fs); err != nil {
		t.Fatalf("decode fs: %v", err)
	}

	// TagResource.
	resp2 := efsRequest(t, ts, http.MethodPost, "/2015-02-01/resource-tags/"+fs.FileSystemID, map[string]interface{}{
		"Tags": []map[string]string{
			{"Key": "Env", "Value": "test"},
			{"Key": "Owner", "Value": "alice"},
		},
	})
	if resp2.StatusCode != http.StatusNoContent {
		t.Fatalf("TagResource: expected 204, got %d: %s", resp2.StatusCode, efsBody(t, resp2))
	}
	_ = efsBody(t, resp2)

	// ListTagsForResource.
	resp3 := efsRequest(t, ts, http.MethodGet, "/2015-02-01/resource-tags/"+fs.FileSystemID, nil)
	if resp3.StatusCode != http.StatusOK {
		t.Fatalf("ListTagsForResource: expected 200, got %d", resp3.StatusCode)
	}
	var tagList struct {
		Tags []struct {
			Key   string `json:"Key"`
			Value string `json:"Value"`
		} `json:"Tags"`
	}
	if err := json.Unmarshal(efsBody(t, resp3), &tagList); err != nil {
		t.Fatalf("decode tags: %v", err)
	}
	if len(tagList.Tags) < 2 {
		t.Fatalf("expected >=2 tags, got %d", len(tagList.Tags))
	}

	// UntagResource — remove Owner.
	resp4 := efsRequest(t, ts, http.MethodDelete, "/2015-02-01/resource-tags/"+fs.FileSystemID+"?tagKeys=Owner", nil)
	if resp4.StatusCode != http.StatusNoContent {
		t.Fatalf("UntagResource: expected 204, got %d: %s", resp4.StatusCode, efsBody(t, resp4))
	}
	_ = efsBody(t, resp4)

	// Verify Owner tag removed.
	resp5 := efsRequest(t, ts, http.MethodGet, "/2015-02-01/resource-tags/"+fs.FileSystemID, nil)
	var tagList2 struct {
		Tags []struct {
			Key   string `json:"Key"`
			Value string `json:"Value"`
		} `json:"Tags"`
	}
	if err := json.Unmarshal(efsBody(t, resp5), &tagList2); err != nil {
		t.Fatalf("decode tags2: %v", err)
	}
	for _, tag := range tagList2.Tags {
		if tag.Key == "Owner" {
			t.Error("Owner tag should have been removed")
		}
	}
}

func TestEFSPlugin_AccessPointTagging(t *testing.T) {
	ts := newEFSTestServer(t)

	// Create file system.
	resp := efsRequest(t, ts, http.MethodPost, "/2015-02-01/file-systems", map[string]interface{}{
		"CreationToken": "aptag-test",
	})
	var fs struct {
		FileSystemID string `json:"FileSystemId"`
	}
	if err := json.Unmarshal(efsBody(t, resp), &fs); err != nil {
		t.Fatalf("decode fs: %v", err)
	}

	// Create access point.
	resp2 := efsRequest(t, ts, http.MethodPost, "/2015-02-01/access-points", map[string]interface{}{
		"FileSystemId": fs.FileSystemID,
	})
	var ap struct {
		AccessPointID string `json:"AccessPointId"`
	}
	if err := json.Unmarshal(efsBody(t, resp2), &ap); err != nil {
		t.Fatalf("decode ap: %v", err)
	}

	// TagResource on access point.
	resp3 := efsRequest(t, ts, http.MethodPost, "/2015-02-01/resource-tags/"+ap.AccessPointID, map[string]interface{}{
		"Tags": []map[string]string{{"Key": "Team", "Value": "infra"}},
	})
	if resp3.StatusCode != http.StatusNoContent {
		t.Fatalf("TagResource (AP): expected 204, got %d: %s", resp3.StatusCode, efsBody(t, resp3))
	}
	_ = efsBody(t, resp3)

	// ListTagsForResource on access point.
	resp4 := efsRequest(t, ts, http.MethodGet, "/2015-02-01/resource-tags/"+ap.AccessPointID, nil)
	if resp4.StatusCode != http.StatusOK {
		t.Fatalf("ListTagsForResource (AP): expected 200, got %d: %s", resp4.StatusCode, efsBody(t, resp4))
	}
	var tagList struct {
		Tags []struct {
			Key   string `json:"Key"`
			Value string `json:"Value"`
		} `json:"Tags"`
	}
	if err := json.Unmarshal(efsBody(t, resp4), &tagList); err != nil {
		t.Fatalf("decode tags: %v", err)
	}
	found := false
	for _, tag := range tagList.Tags {
		if tag.Key == "Team" {
			found = true
		}
	}
	if !found {
		t.Error("expected Team tag")
	}

	// DescribeAccessPoints by path ID.
	resp5 := efsRequest(t, ts, http.MethodGet, "/2015-02-01/access-points/"+ap.AccessPointID, nil)
	if resp5.StatusCode != http.StatusOK {
		t.Fatalf("DescribeAccessPoints by ID: expected 200, got %d", resp5.StatusCode)
	}
	var apSingle struct {
		AccessPoints []struct {
			AccessPointID string `json:"AccessPointId"`
		} `json:"AccessPoints"`
	}
	if err := json.Unmarshal(efsBody(t, resp5), &apSingle); err != nil {
		t.Fatalf("decode apSingle: %v", err)
	}
	if len(apSingle.AccessPoints) != 1 {
		t.Fatalf("expected 1 AP, got %d", len(apSingle.AccessPoints))
	}
}

func TestEFSPlugin_DescribeMountTargetsByID(t *testing.T) {
	ts := newEFSTestServer(t)

	// Create FS.
	resp := efsRequest(t, ts, http.MethodPost, "/2015-02-01/file-systems", map[string]interface{}{
		"CreationToken": "mt-id-test",
	})
	var fs struct {
		FileSystemID string `json:"FileSystemId"`
	}
	_ = json.Unmarshal(efsBody(t, resp), &fs)

	// Create mount target.
	resp2 := efsRequest(t, ts, http.MethodPost, "/2015-02-01/mount-targets", map[string]interface{}{
		"FileSystemId": fs.FileSystemID,
		"SubnetId":     "subnet-xyz789",
	})
	var mt struct {
		MountTargetID string `json:"MountTargetId"`
	}
	if err := json.Unmarshal(efsBody(t, resp2), &mt); err != nil {
		t.Fatalf("decode mt: %v", err)
	}

	// DescribeMountTargets by MountTargetId.
	resp3 := efsRequest(t, ts, http.MethodGet, "/2015-02-01/mount-targets?MountTargetId="+mt.MountTargetID, nil)
	if resp3.StatusCode != http.StatusOK {
		t.Fatalf("DescribeMountTargets by ID: expected 200, got %d", resp3.StatusCode)
	}
	var mtList struct {
		MountTargets []struct {
			MountTargetID string `json:"MountTargetId"`
		} `json:"MountTargets"`
	}
	if err := json.Unmarshal(efsBody(t, resp3), &mtList); err != nil {
		t.Fatalf("decode mtList: %v", err)
	}
	if len(mtList.MountTargets) != 1 {
		t.Fatalf("expected 1 MT, got %d", len(mtList.MountTargets))
	}
}

func TestEFSPlugin_UpdateFileSystem(t *testing.T) {
	ts := newEFSTestServer(t)

	// Create a file system.
	resp := efsRequest(t, ts, http.MethodPost, "/2015-02-01/file-systems", map[string]interface{}{
		"CreationToken": "upd-test",
	})
	var fs struct {
		FileSystemID string `json:"FileSystemId"`
	}
	if err := json.Unmarshal(efsBody(t, resp), &fs); err != nil {
		t.Fatalf("decode fs: %v", err)
	}

	// UpdateFileSystem — change throughput mode.
	resp2 := efsRequest(t, ts, http.MethodPut, "/2015-02-01/file-systems/"+fs.FileSystemID, map[string]interface{}{
		"ThroughputMode": "provisioned",
	})
	if resp2.StatusCode != http.StatusAccepted {
		t.Fatalf("UpdateFileSystem: expected 202, got %d: %s", resp2.StatusCode, efsBody(t, resp2))
	}
	var updated struct {
		ThroughputMode string `json:"ThroughputMode"`
	}
	if err := json.Unmarshal(efsBody(t, resp2), &updated); err != nil {
		t.Fatalf("decode updated: %v", err)
	}
	if updated.ThroughputMode != "provisioned" {
		t.Errorf("expected ThroughputMode=provisioned, got %s", updated.ThroughputMode)
	}
}

// An AccessPointId lists the mount targets of the access point's file system, which is the
// resource authorization decides such a request against (#1793).
func TestEFSPlugin_DescribeMountTargetsByAccessPoint(t *testing.T) {
	ts := newEFSTestServer(t)

	decodeID := func(r *http.Response, field string) string {
		t.Helper()
		var out map[string]any
		if err := json.Unmarshal(efsBody(t, r), &out); err != nil {
			t.Fatalf("decode %s: %v", field, err)
		}
		id, _ := out[field].(string)
		if id == "" {
			t.Fatalf("%s empty in %v", field, out)
		}
		return id
	}
	var fsIDs, mtIDs []string
	for _, token := range []string{"ap-mt-1", "ap-mt-2"} {
		fsID := decodeID(efsRequest(t, ts, http.MethodPost, "/2015-02-01/file-systems",
			map[string]any{"CreationToken": token}), "FileSystemId")
		fsIDs = append(fsIDs, fsID)
		mtIDs = append(mtIDs, decodeID(efsRequest(t, ts, http.MethodPost, "/2015-02-01/mount-targets",
			map[string]any{"FileSystemId": fsID, "SubnetId": "subnet-1"}), "MountTargetId"))
	}
	apID := decodeID(efsRequest(t, ts, http.MethodPost, "/2015-02-01/access-points",
		map[string]any{"FileSystemId": fsIDs[0]}), "AccessPointId")

	tests := []struct {
		name     string
		query    string
		wantCode int
		wantIDs  []string
	}{
		{"an access point lists its file system's mount targets", "AccessPointId=" + apID, http.StatusOK, mtIDs[:1]},
		{"a FileSystemId beside it is read first", "FileSystemId=" + fsIDs[1] + "&AccessPointId=" + apID, http.StatusOK, mtIDs[1:]},
		{"an absent access point is AccessPointNotFound", "AccessPointId=fsap-0000000000000000", http.StatusNotFound, nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			resp := efsRequest(t, ts, http.MethodGet, "/2015-02-01/mount-targets?"+tt.query, nil)
			body := efsBody(t, resp)
			if resp.StatusCode != tt.wantCode {
				t.Fatalf("status %d, want %d: %s", resp.StatusCode, tt.wantCode, body)
			}
			if tt.wantCode != http.StatusOK {
				if !bytes.Contains(body, []byte("AccessPointNotFound")) {
					t.Fatalf("want AccessPointNotFound, got %s", body)
				}
				return
			}
			var out struct {
				MountTargets []struct {
					MountTargetID string `json:"MountTargetId"`
				} `json:"MountTargets"`
			}
			if err := json.Unmarshal(body, &out); err != nil {
				t.Fatalf("decode: %v", err)
			}
			var got []string
			for _, mt := range out.MountTargets {
				got = append(got, mt.MountTargetID)
			}
			if len(got) != len(tt.wantIDs) || (len(got) > 0 && got[0] != tt.wantIDs[0]) {
				t.Fatalf("mount targets %v, want %v", got, tt.wantIDs)
			}
		})
	}
}

// A create names its file system by ID or by ARN, as the FileSystemId shape allows, and is
// refused FileSystemNotFound when neither names a file system in the caller's account and region.
func TestEFSPlugin_CreateNamesItsFileSystemByIDOrARN(t *testing.T) {
	ts := newEFSTestServer(t)

	resp := efsRequest(t, ts, http.MethodPost, "/2015-02-01/file-systems", map[string]any{"CreationToken": "by-arn"})
	var fs struct {
		FileSystemID  string `json:"FileSystemId"`
		FileSystemArn string `json:"FileSystemArn"`
	}
	if err := json.Unmarshal(efsBody(t, resp), &fs); err != nil {
		t.Fatalf("decode fs: %v", err)
	}
	if fs.FileSystemID == "" || fs.FileSystemArn == "" {
		t.Fatalf("file system without an ID or ARN: %+v", fs)
	}
	region, account := "", ""
	if parts := strings.Split(fs.FileSystemArn, ":"); len(parts) == 6 {
		region, account = parts[3], parts[4]
	}
	otherRegion := strings.Replace(fs.FileSystemArn, ":"+region+":", ":eu-west-1:", 1)
	otherAccount := strings.Replace(fs.FileSystemArn, ":"+account+":", ":210987654321:", 1)
	notAFileSystem := strings.Replace(fs.FileSystemArn, ":file-system/", ":access-point/", 1)

	tests := []struct {
		name     string
		path     string
		value    string
		wantCode int
	}{
		{"an access point names it by ARN", "/2015-02-01/access-points", fs.FileSystemArn, http.StatusOK},
		{"a mount target names it by ARN", "/2015-02-01/mount-targets", fs.FileSystemArn, http.StatusOK},
		{"an access point on an absent file system", "/2015-02-01/access-points", "fs-0fedcba9876543210", http.StatusNotFound},
		{"a mount target on an absent file system", "/2015-02-01/mount-targets", "fs-0fedcba9876543210", http.StatusNotFound},
		{"an ARN in another region", "/2015-02-01/access-points", otherRegion, http.StatusNotFound},
		{"an ARN in another account", "/2015-02-01/mount-targets", otherAccount, http.StatusNotFound},
		{"an ARN naming something else", "/2015-02-01/access-points", notAFileSystem, http.StatusNotFound},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := efsRequest(t, ts, http.MethodPost, tt.path, map[string]any{"FileSystemId": tt.value, "SubnetId": "subnet-1"})
			body := efsBody(t, r)
			if r.StatusCode != tt.wantCode {
				t.Fatalf("status %d, want %d: %s", r.StatusCode, tt.wantCode, body)
			}
			if tt.wantCode != http.StatusOK {
				if !bytes.Contains(body, []byte("FileSystemNotFound")) {
					t.Fatalf("want FileSystemNotFound, got %s", body)
				}
				return
			}
			var out struct {
				FileSystemID string `json:"FileSystemId"`
			}
			if err := json.Unmarshal(body, &out); err != nil {
				t.Fatalf("decode: %v", err)
			}
			if out.FileSystemID != fs.FileSystemID {
				t.Fatalf("FileSystemId %q, want the ID %q", out.FileSystemID, fs.FileSystemID)
			}
		})
	}

	// The mount target created by ARN is indexed and counted under the file system's ID.
	r := efsRequest(t, ts, http.MethodGet, "/2015-02-01/mount-targets?FileSystemId="+fs.FileSystemID, nil)
	var listed struct {
		MountTargets []struct {
			FileSystemID string `json:"FileSystemId"`
		} `json:"MountTargets"`
	}
	if err := json.Unmarshal(efsBody(t, r), &listed); err != nil {
		t.Fatalf("decode list: %v", err)
	}
	if len(listed.MountTargets) != 1 {
		t.Fatalf("mount targets under %s: %d, want 1", fs.FileSystemID, len(listed.MountTargets))
	}
	r = efsRequest(t, ts, http.MethodGet, "/2015-02-01/file-systems/"+fs.FileSystemID, nil)
	var described struct {
		FileSystems []struct {
			NumberOfMountTargets int `json:"NumberOfMountTargets"`
		} `json:"FileSystems"`
	}
	if err := json.Unmarshal(efsBody(t, r), &described); err != nil {
		t.Fatalf("decode fs: %v", err)
	}
	if len(described.FileSystems) != 1 || described.FileSystems[0].NumberOfMountTargets != 1 {
		t.Fatalf("NumberOfMountTargets: %+v, want 1", described.FileSystems)
	}
}
