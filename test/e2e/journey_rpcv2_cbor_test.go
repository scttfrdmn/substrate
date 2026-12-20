package e2e_test

import (
	"context"
	"errors"
	"net/http"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/codebuild"
	cbtypes "github.com/aws/aws-sdk-go-v2/service/codebuild/types"
	"github.com/aws/aws-sdk-go-v2/service/codedeploy"
	cdtypes "github.com/aws/aws-sdk-go-v2/service/codedeploy/types"
	"github.com/aws/aws-sdk-go-v2/service/codepipeline"
	cptypes "github.com/aws/aws-sdk-go-v2/service/codepipeline/types"
	"github.com/aws/aws-sdk-go-v2/service/resourcegroupstaggingapi"
	rgtypes "github.com/aws/aws-sdk-go-v2/service/resourcegroupstaggingapi/types"
	"github.com/aws/aws-sdk-go-v2/service/servicediscovery"
	sdtypes "github.com/aws/aws-sdk-go-v2/service/servicediscovery/types"

	emulator "github.com/scttfrdmn/substrate/emulator"
)

// TestJourney_RPCV2CBORForJSONPlugins is #1733 at the SDK level. The aws-sdk-go-v2 modules for
// Cloud Map (v1.50.0+), CodeBuild (v1.79.0+), CodeDeploy (v1.47.0+), CodePipeline (v1.57.0+) and
// the Resource Groups Tagging API (v1.42.0+) prefer Smithy RPC v2 CBOR, and the Terraform AWS
// provider's next release bundles them, while substrate's plugins speak JSON 1.1. A typed client is
// the only test that can tell: it rejects a timestamp that is not tag 1, an integer that is a
// double and an error whose message member is spelled in the wrong case.
//
// The journey proves each request really went out as rpc-v2-cbor, runs a create, read and list
// per service, maps one refusal per service to its typed error with the message intact, and
// replays the recorded CBOR stream, which passes through the bridge again.
func TestJourney_RPCV2CBORForJSONPlugins(t *testing.T) {
	emulator.RunTwice(t, journeyEpoch, journeyRPCV2CBOR)
}

// journeyRPCV2CBOR is TestJourney_RPCV2CBORForJSONPlugins's body.
func journeyRPCV2CBOR(t *testing.T, ts *emulator.TestServer) {
	now := time.Date(2026, 11, 24, 12, 0, 0, 0, time.UTC)
	ts.FreezeTimeAt(now)

	cfg, err := journeyConfig(ts)
	if err != nil {
		t.Fatalf("config: %v", err)
	}
	rec := &cwRecorder{next: http.DefaultTransport}
	cfg.HTTPClient = &http.Client{Transport: rec}
	ctx := context.Background()
	noRetry := func(o *int) { *o = 1 }

	// --- Cloud Map ---
	sd := servicediscovery.NewFromConfig(cfg, func(o *servicediscovery.Options) { noRetry(&o.RetryMaxAttempts) })
	created, err := sd.CreateHttpNamespace(ctx, &servicediscovery.CreateHttpNamespaceInput{
		// Set, not left to the SDK: an idempotency token it fills in is random, and the namespace
		// echoes it back.
		Name: aws.String("cbor-journey"), CreatorRequestId: aws.String("cbor-ns-1"),
	})
	if err != nil {
		t.Fatalf("CreateHttpNamespace: %v — a CBOR request the bridge cannot route or read is #1733", err)
	}
	requireCBOR(t, rec, "CreateHttpNamespace")
	var op *sdtypes.Operation
	for range 20 {
		got, err := sd.GetOperation(ctx, &servicediscovery.GetOperationInput{OperationId: created.OperationId})
		if err != nil {
			t.Fatalf("GetOperation: %v", err)
		}
		op = got.Operation
		if op.Status == sdtypes.OperationStatusSuccess {
			break
		}
	}
	if op.Status != sdtypes.OperationStatusSuccess {
		t.Fatalf("the namespace operation settled at %s", op.Status)
	}
	if op.CreateDate == nil || !op.CreateDate.Equal(now) {
		t.Errorf("Operation.CreateDate = %v, want %v: a timestamp is tag 1 over epoch seconds", op.CreateDate, now)
	}
	nsID := op.Targets[string(sdtypes.OperationTargetTypeNamespace)]
	listed, err := sd.ListNamespaces(ctx, &servicediscovery.ListNamespacesInput{})
	if err != nil {
		t.Fatalf("ListNamespaces: %v", err)
	}
	if len(listed.Namespaces) != 1 || aws.ToString(listed.Namespaces[0].Id) != nsID {
		t.Fatalf("ListNamespaces = %+v, want the one namespace %s", listed.Namespaces, nsID)
	}
	if got := aws.ToInt32(listed.Namespaces[0].ServiceCount); got != 0 {
		t.Errorf("ServiceCount = %d, want 0", got)
	}
	ns, err := sd.GetNamespace(ctx, &servicediscovery.GetNamespaceInput{Id: aws.String(nsID)})
	if err != nil {
		t.Fatalf("GetNamespace: %v", err)
	}
	if aws.ToString(ns.Namespace.CreatorRequestId) != "cbor-ns-1" || ns.Namespace.Type != sdtypes.NamespaceTypeHttp {
		t.Errorf("GetNamespace = %+v", ns.Namespace)
	}
	svc, err := sd.CreateService(ctx, &servicediscovery.CreateServiceInput{
		Name: aws.String("worker"), NamespaceId: aws.String(nsID), CreatorRequestId: aws.String("cbor-svc-1"),
		HealthCheckCustomConfig: &sdtypes.HealthCheckCustomConfig{},
	})
	if err != nil {
		t.Fatalf("CreateService: %v", err)
	}
	if _, err := sd.RegisterInstance(ctx, &servicediscovery.RegisterInstanceInput{
		ServiceId: svc.Service.Id, InstanceId: aws.String("i-1"), CreatorRequestId: aws.String("cbor-inst-1"),
		Attributes: map[string]string{"AWS_INSTANCE_IPV4": "10.0.0.1"},
	}); err != nil {
		t.Fatalf("RegisterInstance: %v", err)
	}
	// A smithy.api#Unit output: no body and no Content-Type.
	if _, err := sd.UpdateInstanceCustomHealthStatus(ctx, &servicediscovery.UpdateInstanceCustomHealthStatusInput{
		ServiceId: svc.Service.Id, InstanceId: aws.String("i-1"), Status: sdtypes.CustomHealthStatusHealthy,
	}); err != nil {
		t.Fatalf("UpdateInstanceCustomHealthStatus: %v", err)
	}
	if unit, ok := rec.find("UpdateInstanceCustomHealthStatus"); !ok || unit.ResponseContentType != "" || unit.ContentLength != 0 {
		t.Errorf("UpdateInstanceCustomHealthStatus answered %+v; a Unit output carries no body and no Content-Type", unit)
	}
	_, err = sd.GetNamespace(ctx, &servicediscovery.GetNamespaceInput{Id: aws.String("ns-missing")})
	var notFound *sdtypes.NamespaceNotFound
	if !errors.As(err, &notFound) {
		t.Fatalf("GetNamespace(ns-missing) = %v, want *types.NamespaceNotFound", err)
	}
	if notFound.ErrorMessage() == "" {
		t.Error("NamespaceNotFound has no message: Cloud Map's model spells the member Message, and a CBOR client reads it by exact name")
	}

	// --- the tagging API, over the namespace Cloud Map created ---
	tagging := resourcegroupstaggingapi.NewFromConfig(cfg, func(o *resourcegroupstaggingapi.Options) { noRetry(&o.RetryMaxAttempts) })
	tagged, err := tagging.TagResources(ctx, &resourcegroupstaggingapi.TagResourcesInput{
		ResourceARNList: []string{aws.ToString(ns.Namespace.Arn)}, Tags: map[string]string{"team": "cbor"},
	})
	if err != nil {
		t.Fatalf("TagResources: %v", err)
	}
	requireCBOR(t, rec, "TagResources")
	if len(tagged.FailedResourcesMap) != 0 {
		t.Errorf("TagResources failed %v", tagged.FailedResourcesMap)
	}
	resources, err := tagging.GetResources(ctx, &resourcegroupstaggingapi.GetResourcesInput{
		TagFilters: []rgtypes.TagFilter{{Key: aws.String("team")}},
	})
	if err != nil {
		t.Fatalf("GetResources: %v", err)
	}
	if len(resources.ResourceTagMappingList) != 1 || aws.ToString(resources.ResourceTagMappingList[0].ResourceARN) != aws.ToString(ns.Namespace.Arn) {
		t.Errorf("GetResources = %+v, want the tagged namespace", resources.ResourceTagMappingList)
	}
	_, err = tagging.GetResources(ctx, &resourcegroupstaggingapi.GetResourcesInput{ResourcesPerPage: aws.Int32(0)})
	var invalid *rgtypes.InvalidParameterException
	if !errors.As(err, &invalid) || invalid.ErrorMessage() == "" {
		t.Errorf("GetResources(ResourcesPerPage 0) = %v, want *types.InvalidParameterException with its message", err)
	}

	// --- CodeBuild ---
	cb := codebuild.NewFromConfig(cfg, func(o *codebuild.Options) { noRetry(&o.RetryMaxAttempts) })
	if _, err := cb.CreateProject(ctx, &codebuild.CreateProjectInput{
		Name:        aws.String("cbor-build"),
		ServiceRole: aws.String("arn:aws:iam::123456789012:role/build"),
		Source:      &cbtypes.ProjectSource{Type: cbtypes.SourceTypeNoSource, Buildspec: aws.String("version: 0.2")},
		Artifacts:   &cbtypes.ProjectArtifacts{Type: cbtypes.ArtifactsTypeNoArtifacts},
		Environment: &cbtypes.ProjectEnvironment{Type: cbtypes.EnvironmentTypeLinuxContainer,
			Image: aws.String("aws/codebuild/standard:7.0"), ComputeType: cbtypes.ComputeTypeBuildGeneral1Small},
	}); err != nil {
		t.Fatalf("CreateProject: %v", err)
	}
	requireCBOR(t, rec, "CreateProject")
	projects, err := cb.BatchGetProjects(ctx, &codebuild.BatchGetProjectsInput{Names: []string{"cbor-build", "gone"}})
	if err != nil {
		t.Fatalf("BatchGetProjects: %v", err)
	}
	if len(projects.Projects) != 1 || projects.Projects[0].Created == nil || !projects.Projects[0].Created.Equal(now) {
		t.Errorf("BatchGetProjects = %+v, want cbor-build created at %v", projects.Projects, now)
	}
	if len(projects.ProjectsNotFound) != 1 || projects.ProjectsNotFound[0] != "gone" {
		t.Errorf("ProjectsNotFound = %v", projects.ProjectsNotFound)
	}
	list, err := cb.ListProjects(ctx, &codebuild.ListProjectsInput{})
	if err != nil || len(list.Projects) != 1 {
		t.Errorf("ListProjects = %v, %v", list, err)
	}
	_, err = cb.UpdateProject(ctx, &codebuild.UpdateProjectInput{Name: aws.String("missing")})
	var noProject *cbtypes.ResourceNotFoundException
	if !errors.As(err, &noProject) || noProject.ErrorMessage() == "" {
		t.Errorf("UpdateProject(missing) = %v, want *types.ResourceNotFoundException with its message", err)
	}

	// --- CodeDeploy ---
	cd := codedeploy.NewFromConfig(cfg, func(o *codedeploy.Options) { noRetry(&o.RetryMaxAttempts) })
	if _, err := cd.CreateApplication(ctx, &codedeploy.CreateApplicationInput{ApplicationName: aws.String("cbor-app")}); err != nil {
		t.Fatalf("CreateApplication: %v", err)
	}
	requireCBOR(t, rec, "CreateApplication")
	app, err := cd.GetApplication(ctx, &codedeploy.GetApplicationInput{ApplicationName: aws.String("cbor-app")})
	if err != nil {
		t.Fatalf("GetApplication: %v", err)
	}
	if app.Application.CreateTime == nil || !app.Application.CreateTime.Equal(now) {
		t.Errorf("CreateTime = %v, want %v", app.Application.CreateTime, now)
	}
	apps, err := cd.ListApplications(ctx, &codedeploy.ListApplicationsInput{})
	if err != nil || len(apps.Applications) != 1 {
		t.Errorf("ListApplications = %v, %v", apps, err)
	}
	if _, err := cd.DeleteApplication(ctx, &codedeploy.DeleteApplicationInput{ApplicationName: aws.String("cbor-app")}); err != nil {
		t.Fatalf("DeleteApplication: %v", err)
	}
	_, err = cd.GetApplication(ctx, &codedeploy.GetApplicationInput{ApplicationName: aws.String("cbor-app")})
	var noApp *cdtypes.ApplicationDoesNotExistException
	if !errors.As(err, &noApp) || noApp.ErrorMessage() == "" {
		t.Errorf("GetApplication after delete = %v, want *types.ApplicationDoesNotExistException with its message", err)
	}

	// --- CodePipeline ---
	cp := codepipeline.NewFromConfig(cfg, func(o *codepipeline.Options) { noRetry(&o.RetryMaxAttempts) })
	if _, err := cp.CreatePipeline(ctx, &codepipeline.CreatePipelineInput{Pipeline: &cptypes.PipelineDeclaration{
		Name: aws.String("cbor-pipe"), RoleArn: aws.String("arn:aws:iam::123456789012:role/pipe"),
		ArtifactStore: &cptypes.ArtifactStore{Type: cptypes.ArtifactStoreTypeS3, Location: aws.String("artifacts")},
		Stages: []cptypes.StageDeclaration{
			{Name: aws.String("Source"), Actions: []cptypes.ActionDeclaration{}},
			{Name: aws.String("Deploy"), Actions: []cptypes.ActionDeclaration{}},
		},
	}}); err != nil {
		t.Fatalf("CreatePipeline: %v", err)
	}
	requireCBOR(t, rec, "CreatePipeline")
	pipe, err := cp.GetPipeline(ctx, &codepipeline.GetPipelineInput{Name: aws.String("cbor-pipe")})
	if err != nil {
		t.Fatalf("GetPipeline: %v", err)
	}
	if aws.ToInt32(pipe.Pipeline.Version) != 1 || pipe.Metadata.Created == nil || !pipe.Metadata.Created.Equal(now) {
		t.Errorf("GetPipeline = version %d, created %v; want 1 and %v", aws.ToInt32(pipe.Pipeline.Version), pipe.Metadata.Created, now)
	}
	pipes, err := cp.ListPipelines(ctx, &codepipeline.ListPipelinesInput{})
	if err != nil || len(pipes.Pipelines) != 1 {
		t.Errorf("ListPipelines = %v, %v", pipes, err)
	}
	_, err = cp.GetPipeline(ctx, &codepipeline.GetPipelineInput{Name: aws.String("missing")})
	var noPipe *cptypes.PipelineNotFoundException
	if !errors.As(err, &noPipe) || noPipe.ErrorMessage() == "" {
		t.Errorf("GetPipeline(missing) = %v, want *types.PipelineNotFoundException with its message", err)
	}

	// Every recorded request is the CBOR one, so replaying it goes through the bridge again and
	// must reproduce each response byte for byte.
	ts.AssertReplay(t)
}

// requireCBOR fails the journey unless operation went over the wire as Smithy RPC v2 CBOR, which
// is what makes the journey mean anything, and was answered in it.
func requireCBOR(t *testing.T, rec *cwRecorder, operation string) {
	t.Helper()
	e, ok := rec.find(operation)
	if !ok {
		t.Fatalf("%s never reached the wire", operation)
	}
	if e.RequestProtocol != "rpc-v2-cbor" {
		t.Fatalf("%s went out as Smithy-Protocol %q; the module no longer prefers CBOR, so this journey proves nothing",
			operation, e.RequestProtocol)
	}
	if e.ResponseProtocol != "rpc-v2-cbor" || e.ResponseContentType != "application/cbor" {
		t.Errorf("%s answered Smithy-Protocol %q, Content-Type %q", operation, e.ResponseProtocol, e.ResponseContentType)
	}
}
