package emulator

import "net/http"

// EKS's refusals. Each code and status is an error shape botocore's eks model declares, with its
// httpStatusCode; the shapes carry message plus the identifiers of the resource the refusal is
// about (clusterName, nodegroupName, fargateProfileName, addonName), which travel in
// [AWSError.Members] and render beside message. Message text is cited at each call site: EKS's API
// reference publishes the codes but almost no wording, so most messages are the text the Terraform
// AWS provider matches on (recorded in the PR's Provenance), and the rest are substrate's own.

// eksMembers names the resource a refusal is about, as the error shape's members.
type eksMembers struct {
	Cluster        string
	Nodegroup      string
	FargateProfile string
	Addon          string
}

// apply copies the non-empty identifiers onto e.Members.
func (m *eksMembers) apply(e *AWSError) *AWSError {
	if m == nil {
		return e
	}
	set := func(k, v string) {
		if v == "" {
			return
		}
		if e.Members == nil {
			e.Members = map[string]string{}
		}
		e.Members[k] = v
	}
	set("clusterName", m.Cluster)
	set("nodegroupName", m.Nodegroup)
	set("fargateProfileName", m.FargateProfile)
	set("addonName", m.Addon)
	return e
}

// eksInvalidParameter is InvalidParameterException/400: "The specified parameter is invalid".
func eksInvalidParameter(message string, m *eksMembers) *AWSError {
	return m.apply(&AWSError{Code: "InvalidParameterException", Message: message, HTTPStatus: http.StatusBadRequest})
}

// eksInvalidRequest is InvalidRequestException/400: "The request is invalid given the state of the
// cluster".
func eksInvalidRequest(message string, m *eksMembers) *AWSError {
	return m.apply(&AWSError{Code: "InvalidRequestException", Message: message, HTTPStatus: http.StatusBadRequest})
}

// eksResourceNotFound is ResourceNotFoundException/404: "The specified resource could not be
// found". It is the code every *Deleted waiter succeeds on.
func eksResourceNotFound(message string, m *eksMembers) *AWSError {
	return m.apply(&AWSError{Code: "ResourceNotFoundException", Message: message, HTTPStatus: http.StatusNotFound})
}

// eksResourceInUse is ResourceInUseException/409: "The specified resource is in use".
func eksResourceInUse(message string, m *eksMembers) *AWSError {
	return m.apply(&AWSError{Code: "ResourceInUseException", Message: message, HTTPStatus: http.StatusConflict})
}

// eksNotFound is NotFoundException/404, the not-found code the three tag operations list: "A service
// resource associated with the request could not be found".
func eksNotFound(message string) *AWSError {
	return &AWSError{Code: "NotFoundException", Message: message, HTTPStatus: http.StatusNotFound}
}

// eksBadRequest is BadRequestException/400, the refusal the three tag operations list: "the request
// contains a semantic error".
func eksBadRequest(message string) *AWSError {
	return &AWSError{Code: "BadRequestException", Message: message, HTTPStatus: http.StatusBadRequest}
}

// eksClusterNotFound refuses a request naming a cluster that does not exist. The wording is the
// one the Terraform AWS provider records EKS answering ("No cluster found for name: ..."), observed
// rather than published.
func eksClusterNotFound(name string) *AWSError {
	return eksResourceNotFound("No cluster found for name: "+name+".", &eksMembers{Cluster: name})
}
