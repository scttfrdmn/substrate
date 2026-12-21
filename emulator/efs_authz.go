package emulator

import (
	"fmt"
	"net/http"
	"strings"
)

// efsAuthzResourceARN returns the resource an EFS request is authorized against, or "*" when
// the request names none substrate can resolve without reading state.
//
// The identifier comes from [parseEFSOperation], the parser the handler dispatches with, so
// the resource decided is the one the handler acts on, however the path is spelled: the
// handler accepts a path with or without the /2015-02-01 version, and a resource builder
// that required it would decide an unversioned delete against "*", where a Deny scoped to
// the file system does not apply (#1793). The query parameters and bodies the handlers read
// are read the same way, in the same order.
//
// The resource types are the Service Authorization Reference's for each action, and the ARN
// formats its arn:${Partition}:elasticfilesystem:${Region}:${Account}:file-system/${FileSystemId}
// and …:access-point/${AccessPointId}. Three requests stay "*":
//
//   - CreateFileSystem, whose resource type the reference leaves empty.
//   - DeleteMountTarget and a DescribeMountTargets naming a mount target, which the reference
//     authorizes against the mount target's file system; only the stored mount target names it.
//   - A DescribeMountTargets, DescribeFileSystems or DescribeAccessPoints that names nothing,
//     which lists every resource in the account and has no one resource to be decided on.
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
	case "CreateAccessPoint", "CreateMountTarget":
		// The reference authorizes both against the file system the body names. A body that
		// does not decode is refused before any resource is decided ([efsAuthzUnreadableBodyError]);
		// one naming no file system is refused by the handler with BadRequest before it creates
		// anything, so the "*" it is decided against authorizes nothing.
		//
		// The member may be the file system's ARN. One naming this region and account is read as
		// its ID ([efsFileSystemID]), so a statement on the file system's ARN applies however the
		// request spells it. Any other ARN is decided as itself, the resource it names; the
		// handler answers it FileSystemNotFound, creating nothing.
		if fs, _ := efsAuthzCreateFileSystemID(req); fs != "" {
			if id, local := efsFileSystemID(fs, region, acct); local {
				return fileSystem(id)
			}
			return fs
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
	case "DescribeMountTargets":
		// The handler reads a mount target first, then a file system, then an access point,
		// and so does this: a FileSystemId beside a MountTargetId is not the resource the
		// handler describes, so it is not the one decided either.
		if id != "" || req.Params["MountTargetId"] != "" {
			return "*"
		}
		if fs := req.Params["FileSystemId"]; fs != "" {
			return fileSystem(fs)
		}
		if ap := req.Params["AccessPointId"]; ap != "" {
			return accessPoint(ap)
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

// efsAuthzCreateFileSystemID returns the file system a CreateAccessPoint or CreateMountTarget
// body names, decoded into the handler's own request type with the handler's own decoder, and
// false when that body does not decode. Any other request names none here and reports true.
func efsAuthzCreateFileSystemID(req *AWSRequest) (string, bool) {
	op, _ := parseEFSOperation(requestMethod(req), req.Path)
	switch op {
	case "CreateAccessPoint":
		var in efsCreateAccessPointInput
		if err := decodeEFSBody(req.Body, &in); err != nil {
			return "", false
		}
		return in.FileSystemID, true
	case "CreateMountTarget":
		var in efsCreateMountTargetInput
		if err := decodeEFSBody(req.Body, &in); err != nil {
			return "", false
		}
		return in.FileSystemID, true
	}
	return "", true
}

// efsAuthzUnreadableBodyError is the denial for an EFS create whose body
// [efsAuthzCreateFileSystemID] could not read. The request is refused rather than decided against
// "*", where a Deny scoped to the file system it names would not apply. The message is
// substrate's own, in the form of the other denials.
func efsAuthzUnreadableBodyError(reqCtx *RequestContext, action, deniedCode string) error {
	return &AWSError{
		Code: deniedCode,
		Message: fmt.Sprintf("User: %s is not authorized to perform: %s because the request body "+
			"could not be read", reqCtx.Principal.ARN, action),
		HTTPStatus: http.StatusForbidden,
	}
}
