package emulator

import "strings"

// efsAuthzResourceARN returns the resource an EFS request is authorized against, or "*" when
// the request names none substrate can resolve without reading state.
//
// The identifier comes from [parseEFSOperation], the parser the handler dispatches with, so
// the resource decided is the one the handler acts on, however the path is spelled: the
// handler accepts a path with or without the /2015-02-01 version, and a resource builder
// that required it would decide an unversioned delete against "*", where a Deny scoped to
// the file system does not apply (#1793). The query parameters a Describe falls back to are
// read the same way the handler reads them.
//
// The ARN formats are the reference's: arn:${Partition}:elasticfilesystem:${Region}:${Account}:file-system/${FileSystemId}
// and …:access-point/${AccessPointId}. A mount target is authorized against its file system,
// which only the stored mount target names, and a create names its file system in the body;
// those stay "*".
func efsAuthzResourceARN(req *AWSRequest, region, acct string) string {
	op, id := parseEFSOperation(requestMethod(req), req.Path)
	fileSystem := func(id string) string {
		return "arn:aws:elasticfilesystem:" + region + ":" + acct + ":file-system/" + id
	}
	accessPoint := func(id string) string {
		return "arn:aws:elasticfilesystem:" + region + ":" + acct + ":access-point/" + id
	}
	switch op {
	case "DescribeFileSystems":
		if id == "" {
			id = req.Params["FileSystemId"]
		}
		if id != "" {
			return fileSystem(id)
		}
	case "UpdateFileSystem", "DeleteFileSystem":
		if id != "" {
			return fileSystem(id)
		}
	case "DescribeAccessPoints":
		if id == "" {
			id = req.Params["AccessPointId"]
		}
		if id != "" {
			return accessPoint(id)
		}
		if fs := req.Params["FileSystemId"]; fs != "" {
			return fileSystem(fs)
		}
	case "DeleteAccessPoint":
		if id != "" {
			return accessPoint(id)
		}
	case "TagResource", "UntagResource", "ListTagsForResource":
		// The handler tells the two kinds apart by the ID's prefix ([EFSPlugin.mergeEFSTags]).
		switch {
		case strings.HasPrefix(id, "fs-"):
			return fileSystem(id)
		case strings.HasPrefix(id, "fsap-"):
			return accessPoint(id)
		}
	}
	return "*"
}
