package emulator

import (
	"encoding/xml"
	"errors"
	"fmt"
	"net/http"
	"time"
)

// S3 request tags for authorization, and the extra permissions an S3 create needs when it also
// applies tags or an ownership setting (#1434, #1445, #1463).

// s3AuthzRequestTags returns the tag set an S3 request applies, read with the same parsers the
// handlers use so the condition and the stored set cannot disagree: CreateBucket's
// CreateBucketConfiguration Tags, and the x-amz-tagging header for every other operation.
//
// ok is false when the request names a tag set that cannot be read as one: a header that is not
// query-encoded, a CreateBucket body that does not parse, or a key named twice. Each handler
// refuses such a request, but authorization runs first, so it must not evaluate a condition on
// aws:RequestTag against a set it could not read — [AuthController.CheckAccess] denies instead.
// Before this, the reader was url.ParseQuery, which disagreed with the handler: a ";" in a value
// made it read no tags at all while the handler stored them, and a duplicate key was read as its
// first value where the handler refuses it.
func s3AuthzRequestTags(req *AWSRequest) (map[string]string, bool) {
	tags := make(map[string]string)
	add := func(set []s3Tag) bool {
		for _, t := range set {
			if _, dup := tags[t.Key]; dup {
				return false
			}
			tags[t.Key] = t.Value
		}
		return true
	}

	if _, _, op := parseS3Operation(req); op == "CreateBucket" {
		cfg, errResp := parseCreateBucketConfiguration(req)
		if errResp != nil || !add(cfg.Tags.Tags) {
			return nil, false
		}
	}
	if tagging := headerValueFold(req.Headers, "x-amz-tagging"); tagging != "" {
		set, ok := parseS3TaggingHeaderValue(tagging)
		if !ok || !add(set) {
			return nil, false
		}
	}
	return tags, true
}

// s3AuthzUnreadableTagsError is the denial for a request whose tag set [s3AuthzRequestTags] could
// not read.
func s3AuthzUnreadableTagsError(reqCtx *RequestContext, action, deniedCode string) error {
	return &AWSError{
		Code: deniedCode,
		Message: fmt.Sprintf("User: %s is not authorized to perform: %s because the request's tag set "+
			"could not be read", reqCtx.Principal.ARN, action),
		HTTPStatus: http.StatusForbidden,
	}
}

// s3AuthzCreateSideEffectActions returns the additional actions an S3 request needs because of
// what it applies beyond its own operation, each from the operation's page:
//
//   - PutObject with a non-empty x-amz-tagging: s3:PutObjectTagging — "To successfully set the
//     tag-set with your PutObject request, you must have the s3:PutObjectTagging" (API_PutObject).
//   - CreateBucket with CreateBucketConfiguration Tags: s3:TagResource — "You must have the
//     s3:TagResource permission to create a general purpose bucket with tags"
//     (API_CreateBucketConfiguration).
//   - CreateBucket with x-amz-object-ownership: s3:PutBucketOwnershipControls — "If your
//     CreateBucket request includes the x-amz-object-ownership header, then the
//     s3:PutBucketOwnershipControls permission is required" (API_CreateBucket).
//
// CreateMultipartUpload and CopyObject also apply x-amz-tagging, but neither page, nor the
// multipart-upload permissions table in the User Guide, states an extra permission for it, so none
// is invented here.
func s3AuthzCreateSideEffectActions(req *AWSRequest, requestTags map[string]string) []string {
	_, _, op := parseS3Operation(req)
	var actions []string
	switch op {
	case "PutObject":
		if headerValueFold(req.Headers, "x-amz-tagging") != "" && len(requestTags) > 0 {
			actions = append(actions, "s3:PutObjectTagging")
		}
	case "CreateBucket":
		if cfg, errResp := parseCreateBucketConfiguration(req); errResp == nil && len(cfg.Tags.Tags) > 0 {
			actions = append(actions, "s3:TagResource")
		}
		if v, ok := headerLookupFold(req.Headers, "x-amz-object-ownership"); ok && v != "" {
			actions = append(actions, "s3:PutBucketOwnershipControls")
		}
	}
	return actions
}

// s3AuthzCopySource returns the object a CopyObject or UploadPartCopy request reads, and false for
// any other request or one whose x-amz-copy-source does not parse.
//
// The header is read by [parseS3CopySource], the parser both handlers use, so the object the read
// is evaluated against is the object the copy reads: the bucket and URL-decoded key before the first
// unencoded "?", whose ARN carries no version suffix, since a version is not part of an object's
// ARN. A header that does not parse — no key, or an access-point ARN substrate does not model —
// needs no second pass, because the handler refuses it with the same parser's answer before reading
// anything.
func s3AuthzCopySource(req *AWSRequest) (s3CopySource, bool) {
	if _, _, op := parseS3Operation(req); op != "CopyObject" && op != "UploadPartCopy" {
		return s3CopySource{}, false
	}
	src, errResp := parseS3CopySource(headerValueFold(req.Headers, "x-amz-copy-source"))
	if errResp != nil {
		return s3CopySource{}, false
	}
	return src, true
}

// checkS3CopySource runs the second authorization pass a copy needs: s3:GetObject on the source
// object, or s3:GetObjectVersion when the source names a version, in addition to s3:PutObject on
// the destination the primary decision already allowed.
// Both API_CopyObject and API_UploadPartCopy state it — "If the source object is in a general
// purpose bucket, you must have s3:GetObject permission to read the source object that is being
// copied" — and so does the multipart permissions table for UploadPartCopy. Until #1489 no copy
// read its source's permission at all, so a caller allowed to write anywhere could copy an object
// it could not read.
//
// The pass follows [AuthController.checkS3CreateSideEffects]: it runs after the primary decision,
// against the identity policies and the boundary, with the request's time and principal keys. It
// reports no aws:ResourceTag/* for the source, matching the primary S3 pass, which reports a
// bucket's tags only.
func (a *AuthController) checkS3CopySource(reqCtx *RequestContext, req *AWSRequest,
	docs []PolicyDocument, boundary *PolicyDocument, deniedCode string, now time.Time, haveClock bool) error {
	if req.Service != "s3" {
		return nil
	}
	src, ok := s3AuthzCopySource(req)
	if !ok {
		return nil
	}
	source := src.ARN()
	// A source naming a version is read as that version: s3:GetObjectVersion is "Required if
	// you want to copy a specific version of an object from the source bucket by specifying
	// versionId in the request" (S3 User Guide, "Required permissions for Amazon S3 API
	// operations", CopyObject and UploadPartCopy).
	action := "s3:GetObject"
	if src.VersionID != "" {
		action = "s3:GetObjectVersion"
	}
	condCtx := make(map[string]string, 5)
	a.authzTimeContext(condCtx, now, haveClock)
	authzPrincipalContext(condCtx, reqCtx.Principal)
	// The version read is the source's, so s3:VersionId reports it, as it does for a GET of
	// that version (s3AuthzRequestContext).
	if src.VersionID != "" {
		condCtx[s3VersionIDCondKey] = src.VersionID
	}
	evalReq := EvaluationRequest{
		Principal: reqCtx.Principal.ARN,
		Action:    action,
		Resource:  source,
		Context:   condCtx,
	}
	if Evaluate(docs, evalReq).Decision != DecisionAllow {
		return &AWSError{
			Code: deniedCode,
			Message: fmt.Sprintf("User: %s is not authorized to perform: %s on resource: %s",
				reqCtx.Principal.ARN, action, source),
			HTTPStatus: http.StatusForbidden,
		}
	}
	if boundary != nil && Evaluate([]PolicyDocument{*boundary}, evalReq).Decision != DecisionAllow {
		return &AWSError{
			Code: deniedCode,
			Message: fmt.Sprintf("User: %s is not authorized to perform: %s (blocked by permission boundary)",
				reqCtx.Principal.ARN, action),
			HTTPStatus: http.StatusForbidden,
		}
	}
	return authzSessionPolicyEval(reqCtx.Principal, evalReq, deniedCode)
}

// checkS3CreateSideEffects runs the additional authorization pass S3 documents for a create that
// also tags, or sets ownership controls, returning nil when the request needs none or the caller
// holds every one. It follows [AuthController.checkEC2TagOnCreate]: it runs after the primary
// decision, against the same resources, with the request's tags as aws:RequestTag/* and
// aws:TagKeys, and with no aws:ResourceTag/*, because the object or bucket does not exist yet.
func (a *AuthController) checkS3CreateSideEffects(reqCtx *RequestContext, req *AWSRequest,
	docs []PolicyDocument, boundary *PolicyDocument, resources []authzResource,
	requestTags map[string]string, deniedCode string, now time.Time, haveClock bool) error {
	if req.Service != "s3" {
		return nil
	}
	actions := s3AuthzCreateSideEffectActions(req, requestTags)
	if len(actions) == 0 {
		return nil
	}

	condCtx := make(map[string]string, len(requestTags)+4)
	for k, v := range requestTags {
		condCtx[k] = v
	}
	a.authzTimeContext(condCtx, now, haveClock)
	authzPrincipalContext(condCtx, reqCtx.Principal)
	tagKeysMulti := make(map[string][]string, 1)
	if keys := requestTagKeys(condCtx); len(keys) > 0 {
		tagKeysMulti["aws:TagKeys"] = keys
	}

	for _, action := range actions {
		for _, res := range resources {
			evalReq := EvaluationRequest{
				Principal:    reqCtx.Principal.ARN,
				Action:       action,
				Resource:     res.ARN,
				Context:      condCtx,
				MultiContext: tagKeysMulti,
			}
			if Evaluate(docs, evalReq).Decision != DecisionAllow {
				return &AWSError{
					Code: deniedCode,
					Message: fmt.Sprintf("User: %s is not authorized to perform: %s on resource: %s",
						reqCtx.Principal.ARN, action, res.ARN),
					HTTPStatus: http.StatusForbidden,
				}
			}
			if boundary != nil && Evaluate([]PolicyDocument{*boundary}, evalReq).Decision != DecisionAllow {
				return &AWSError{
					Code: deniedCode,
					Message: fmt.Sprintf("User: %s is not authorized to perform: %s (blocked by permission boundary)",
						reqCtx.Principal.ARN, action),
					HTTPStatus: http.StatusForbidden,
				}
			}
			if err := authzSessionPolicyEval(reqCtx.Principal, evalReq, deniedCode); err != nil {
				return err
			}
		}
	}
	return nil
}

// s3DeleteRequest is a DeleteObjects request body. The handler and the authorization pass over
// its entries read it with the one parser, [parseS3DeleteRequest], so the entries authorization
// decided are the entries the handler deletes.
type s3DeleteRequest struct {
	XMLName xml.Name        `xml:"Delete"`
	Objects []s3DeleteEntry `xml:"Object"`
	Quiet   bool            `xml:"Quiet"`
}

// parseS3DeleteRequest parses a DeleteObjects body. An empty body is a request naming no object,
// and false is a body that does not parse, which the handler refuses as MalformedXML.
func parseS3DeleteRequest(body []byte) (s3DeleteRequest, bool) {
	var parsed s3DeleteRequest
	if len(body) == 0 {
		return parsed, true
	}
	if err := xml.Unmarshal(body, &parsed); err != nil {
		return s3DeleteRequest{}, false
	}
	return parsed, true
}

// s3DeleteEntry is one <Object> of a DeleteObjects request: a key and the version it names, ""
// when it names none.
type s3DeleteEntry struct {
	Key       string `xml:"Key"`
	VersionID string `xml:"VersionId"`
}

// s3DeniedDeletesKey is the [RequestContext.Metadata] key under which
// [AuthController.decideS3DeleteEntries] records the entries of a DeleteObjects request it refused,
// as an s3DeniedDeletes, for the handler to report rather than delete.
const s3DeniedDeletesKey = "s3:denied-deletes"

// s3DeniedDeletes is the set of DeleteObjects entries authorization refused.
type s3DeniedDeletes map[s3DeleteEntry]bool

// s3DeniedDeletesFor returns the DeleteObjects entries authorization refused for the request
// reqCtx belongs to, nil when it refused none or did not run.
func s3DeniedDeletesFor(reqCtx *RequestContext) s3DeniedDeletes {
	if reqCtx == nil {
		return nil
	}
	denied, _ := reqCtx.Metadata[s3DeniedDeletesKey].(s3DeniedDeletes)
	return denied
}

// s3AuthzDeleteEntries returns the entries of an S3 DeleteObjects request, the ones the handler
// deletes: every <Object> with a key. It returns false for any other request, and for one whose
// body does not parse or names no object, which [AuthController.decide] authorizes as
// s3:DeleteObject on the bucket, the request-level decision, since such a request deletes nothing.
func s3AuthzDeleteEntries(req *AWSRequest) ([]s3DeleteEntry, bool) {
	if _, _, op := parseS3Operation(req); op != "DeleteObjects" {
		return nil, false
	}
	parsed, ok := parseS3DeleteRequest(req.Body)
	if !ok {
		return nil, false
	}
	entries := make([]s3DeleteEntry, 0, len(parsed.Objects))
	for _, obj := range parsed.Objects {
		if obj.Key != "" {
			entries = append(entries, obj)
		}
	}
	return entries, len(entries) > 0
}

// decideS3DeleteEntries authorizes a DeleteObjects request one entry at a time, as S3 does: "For
// each key, Amazon S3 performs a delete operation and returns the result of that delete, success
// or failure, in the response" (API_DeleteObjects). Each entry is decided as the DeleteObject
// request it stands for, against its own object's ARN, so an entry naming a version needs
// s3:DeleteObjectVersion and one naming none needs s3:DeleteObject — "s3:DeleteObjectVersion -
// To delete a specific version of an object from a versioning-enabled bucket, you must specify the
// s3:DeleteObjectVersion permission".
//
// A refused entry is not an error for the request: AWS's sample answers 200 with the entry under
// <Error> and the rest deleted. The refusals are recorded in reqCtx.Metadata under
// [s3DeniedDeletesKey], and the handler reports each as AccessDenied instead of deleting it. A
// failure other than a refusal, such as a tag read that failed, fails the whole request, so no
// entry is deleted that was not decided.
func (a *AuthController) decideS3DeleteEntries(reqCtx *RequestContext, req *AWSRequest, entries []s3DeleteEntry,
	docs []PolicyDocument, boundary *PolicyDocument, deniedCode string, now time.Time, haveClock bool) error {
	bucket, _, _ := parseS3Operation(req)
	decided := make(map[s3DeleteEntry]bool, len(entries))
	denied := s3DeniedDeletes{}
	for _, entry := range entries {
		if decided[entry] {
			continue
		}
		decided[entry] = true
		entryReq := &AWSRequest{
			Service:    "s3",
			Operation:  "DeleteObject",
			HTTPMethod: http.MethodDelete,
			Path:       "/" + bucket + "/" + entry.Key,
			Params:     map[string]string{},
			Headers:    req.Headers,
		}
		if entry.VersionID != "" {
			entryReq.Params["versionId"] = entry.VersionID
		}
		resources := a.buildResourceARNs(reqCtx, entryReq)
		for _, r := range resources {
			if r.ReadErr != nil {
				return fmt.Errorf("authz: read the tags of %s: %w", r.ARN, r.ReadErr)
			}
		}
		action := serviceToAction(entryReq, entryReq.Service, entryReq.Operation)
		err := a.decide(reqCtx, entryReq, action, resources, docs, boundary, deniedCode, now, haveClock)
		var awsErr *AWSError
		switch {
		case err == nil:
		case errors.As(err, &awsErr) && awsErr.HTTPStatus == http.StatusForbidden:
			denied[entry] = true
		default:
			return err
		}
	}
	if reqCtx.Metadata == nil {
		reqCtx.Metadata = make(map[string]interface{})
	}
	reqCtx.Metadata[s3DeniedDeletesKey] = denied
	return nil
}

// s3VersionIDCondKey is the condition key S3 reports the version a request names under. The
// Service Authorization Reference publishes it, as s3:versionid, on s3:GetObjectVersion,
// s3:DeleteObjectVersion and the other version actions; condition key names match
// case-insensitively, so a policy may spell it either way.
const s3VersionIDCondKey = "s3:VersionId"

// s3AuthzRequestContext adds the S3 condition keys that describe the request rather than any
// resource: s3:VersionId, from the versionId the request names. A DeleteObjects entry is decided
// as the DeleteObject it stands for, with its own versionId, so each entry reports its own version
// ([AuthController.decideS3DeleteEntries]).
func s3AuthzRequestContext(condCtx map[string]string, req *AWSRequest) {
	if req.Service != "s3" {
		return
	}
	if v := req.Params["versionId"]; v != "" {
		condCtx[s3VersionIDCondKey] = v
	}
}
