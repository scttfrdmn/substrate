package emulator

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"github.com/go-chi/cors"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

// ServerOptions holds optional middleware controllers for the server pipeline.
// A nil field disables that feature.
type ServerOptions struct {
	// Quota enforces per-service and per-operation rate limits. Nil disables
	// quota checking.
	Quota *QuotaController

	// Consistency simulates eventual-consistency propagation delays. Nil
	// disables consistency simulation.
	Consistency *ConsistencyController

	// Costs computes per-request cost estimates recorded in the event store.
	// Nil means cost=0 for every request.
	Costs *CostController

	// Credentials resolves access key IDs to account IDs and secrets.
	// When non-nil, a request whose access key the registry holds is attributed
	// to that key's account. Signature verification is a separate decision; see
	// VerifySignatures.
	Credentials *CredentialRegistry

	// VerifySignatures enforces SigV4 on every request carrying an
	// Authorization header, refusing an access key Credentials does not hold
	// with InvalidClientTokenId 403.
	//
	// This is separate from Credentials because the two are unrelated questions
	// — "which account is this key's" and "is this signature valid" — and
	// answering only the first is the combination a multi-account test needs
	// (#630). While one field meant both, wiring a registry in order to
	// attribute accounts also refused every credential substrate documents.
	//
	// True with a nil Credentials has no key material to check against, so
	// [NewServer] logs a warning and downgrades it to off rather than returning
	// a server that refuses every signed request. Refusing at construction
	// would be the better answer, but NewServer returns no error and changing
	// its signature is out of proportion to the mistake.
	VerifySignatures bool

	// Auth enforces IAM policy decisions across all services.
	// When non-nil, every request is checked against the caller's attached
	// policies before being routed to a plugin.
	Auth *AuthController

	// Metrics collects and exposes Prometheus-format operational metrics.
	// When non-nil and cfg.Metrics.Enabled is true, the /metrics endpoint is
	// registered and request counters are updated on every request.
	Metrics *MetricsCollector

	// Tracer emits OpenTelemetry distributed traces for each request. Nil
	// disables tracing.
	Tracer *Tracer

	// Fault injects configurable errors and latency into the request pipeline.
	// When non-nil and FaultConfig.Enabled is true, faults are evaluated after
	// the consistency check (Step 4) and before plugin dispatch (Step 5).
	Fault *FaultController

	// DisableKeepAlives closes every connection after one response, so no client
	// can pool a connection to this server and reuse it later.
	//
	// Off by default: a real emulator run wants keep-alives, and an AWS SDK opens
	// one connection per client and reuses it for every call. It exists for
	// [StartTestServer], where the hazard is the other way round (#798): a test
	// server is torn down at the end of its test, ports are recycled inside one
	// `go test` process, and a connection pooled against a dead server fails on
	// *read* — after the request was written — which surfaces as a bare
	// "connection reset by peer" in whichever later test drew the recycled port,
	// not in the test that leaked it. Closing server-side is what makes that
	// impossible for all 149 call sites at once rather than per client.
	DisableKeepAlives bool
}

// Server is the Substrate HTTP server. It receives AWS SDK requests, parses
// them, dispatches them to the appropriate [Plugin] via a [PluginRegistry],
// records events in an [EventStore], and writes the HTTP response.
type Server struct {
	config   Config
	router   *chi.Mux
	registry *PluginRegistry
	store    *EventStore
	state    StateManager
	tc       *TimeController
	logger   Logger
	opts     ServerOptions
	httpSrv  *http.Server

	// ids assigns every request ID the server mints for itself; see [RequestIDSource].
	ids *RequestIDSource

	// runMu guards the pinned epoch, and is held across every change to it *and* the
	// clock call that goes with it, so "pinned" and "the clock is frozen at the epoch"
	// change together: POST /v1/control/run, POST /v1/control/time and POST
	// /v1/state/reset can all run while requests are in flight.
	runMu sync.Mutex
	// epoch is the instant the clock is pinned at, when pinned is set; see [RunCfg.Epoch].
	epoch  time.Time
	pinned bool
}

// NewServer creates a Server wired to the provided dependencies. Start must be
// called to begin accepting connections.
func NewServer(
	cfg Config,
	registry *PluginRegistry,
	store *EventStore,
	state StateManager,
	tc *TimeController,
	logger Logger,
	opts ...ServerOptions,
) *Server {
	s := &Server{
		config:   cfg,
		registry: registry,
		store:    store,
		state:    state,
		tc:       tc,
		logger:   logger,
	}
	if len(opts) > 0 {
		s.opts = opts[0]
	}
	if s.opts.VerifySignatures && s.opts.Credentials == nil {
		// Nothing to verify against: every signed request would be refused with
		// InvalidClientTokenId. Downgrade rather than serve that, and say so —
		// see [ServerOptions.VerifySignatures] for why this is not an error.
		s.opts.VerifySignatures = false
		if s.logger != nil {
			s.logger.Warn("verify_signatures is set with no credential registry; " +
				"signature verification is off")
		}
	}
	s.ids = NewRequestIDSource(cfg.Run.Seed)
	if epoch, ok, err := cfg.Run.ParseEpoch(); err != nil {
		// [Validate] refuses this for a loaded config, so only a hand-built Config reaches
		// here. Say so rather than fail: NewServer has no error to return.
		if s.logger != nil {
			s.logger.Warn("run.epoch is not usable; the clock is not pinned", "err", err)
		}
	} else if ok {
		s.pinClock(epoch)
	}
	s.router = s.buildRouter()
	return s
}

// RequestIDs returns the source the server assigns request IDs from, so an in-process
// caller that dispatches on the server's behalf — a [Client] built over the same registry,
// for one — can draw from the same sequence ([WithClientRequestIDs]).
func (s *Server) RequestIDs() *RequestIDSource { return s.ids }

// pinClock freezes the clock at epoch and records it as the instant a reset returns to.
func (s *Server) pinClock(epoch time.Time) {
	s.runMu.Lock()
	defer s.runMu.Unlock()
	s.pinClockLocked(epoch)
}

// pinClockLocked is pinClock for a caller holding runMu. Freeze before SetTime, for the
// reason [TimeController.Freeze] gives.
func (s *Server) pinClockLocked(epoch time.Time) {
	s.epoch, s.pinned = epoch, true
	if s.tc != nil {
		s.tc.Freeze()
		s.tc.SetTime(epoch)
	}
}

// unpinClock forgets the pinned epoch and resumes the clock from where it stands.
func (s *Server) unpinClock() {
	s.runMu.Lock()
	defer s.runMu.Unlock()
	s.epoch, s.pinned = time.Time{}, false
	if s.tc != nil {
		s.tc.Unfreeze()
	}
}

// repinClock returns a pinned clock to its epoch, and leaves an unpinned one alone. The read
// of the epoch and the re-pin are one step, so a concurrent unpin cannot land between them
// and leave the clock frozen at an epoch nothing reports.
func (s *Server) repinClock() {
	s.runMu.Lock()
	defer s.runMu.Unlock()
	if s.pinned {
		s.pinClockLocked(s.epoch)
	}
}

// runState returns the pinned epoch, whether there is one, and whether the clock is frozen,
// read together.
func (s *Server) runState() (epoch time.Time, pinned, frozen bool) {
	s.runMu.Lock()
	defer s.runMu.Unlock()
	return s.epoch, s.pinned, s.tc != nil && s.tc.Frozen()
}

// Start binds the listener and begins accepting requests. It blocks until ctx
// is canceled or an unrecoverable error occurs. A nil error is returned only
// when shutdown is initiated via ctx cancellation or [Server.Stop].
//
// All three server timeouts are parsed up front, so an unusable duration is a
// startup error rather than a surprise later. shutdown_timeout in particular is only
// read by Stop, and a Stop that failed on it returned before closing the listener —
// which left Start blocked forever on a canceled context, and now with the flush wait
// would have blocked there too.
func (s *Server) Start(ctx context.Context) error {
	readTimeout, err := time.ParseDuration(s.config.Server.ReadTimeout)
	if err != nil {
		return fmt.Errorf("parse read_timeout: %w", err)
	}
	writeTimeout, err := time.ParseDuration(s.config.Server.WriteTimeout)
	if err != nil {
		return fmt.Errorf("parse write_timeout: %w", err)
	}
	if _, err := time.ParseDuration(s.config.Server.ShutdownTimeout); err != nil {
		return fmt.Errorf("parse shutdown_timeout: %w", err)
	}

	s.httpSrv = &http.Server{
		Addr:         s.config.Server.Address,
		Handler:      s.router,
		ReadTimeout:  readTimeout,
		WriteTimeout: writeTimeout,
	}
	if s.opts.DisableKeepAlives {
		s.httpSrv.SetKeepAlivesEnabled(false)
	}

	s.logger.Info("substrate server starting", "address", s.config.Server.Address)

	done := s.stopOnCancel(ctx)

	if err := s.httpSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		return fmt.Errorf("listen and serve: %w", err)
	}
	s.awaitStop(ctx, done)
	return nil
}

// Serve accepts connections on the provided listener. Unlike [Server.Start],
// it does not create a new listener, eliminating the TOCTOU race between
// port reservation and binding. It blocks until ctx is canceled or an
// unrecoverable error occurs.
func (s *Server) Serve(ctx context.Context, ln net.Listener) error {
	readTimeout, err := time.ParseDuration(s.config.Server.ReadTimeout)
	if err != nil {
		return fmt.Errorf("parse read_timeout: %w", err)
	}
	writeTimeout, err := time.ParseDuration(s.config.Server.WriteTimeout)
	if err != nil {
		return fmt.Errorf("parse write_timeout: %w", err)
	}
	if _, err := time.ParseDuration(s.config.Server.ShutdownTimeout); err != nil {
		return fmt.Errorf("parse shutdown_timeout: %w", err)
	}

	s.httpSrv = &http.Server{
		Handler:      s.router,
		ReadTimeout:  readTimeout,
		WriteTimeout: writeTimeout,
	}
	if s.opts.DisableKeepAlives {
		s.httpSrv.SetKeepAlivesEnabled(false)
	}

	s.logger.Info("substrate server starting", "address", ln.Addr().String())

	done := s.stopOnCancel(ctx)

	if err := s.httpSrv.Serve(ln); err != nil && err != http.ErrServerClosed {
		return fmt.Errorf("serve: %w", err)
	}
	s.awaitStop(ctx, done)
	return nil
}

// stopOnCancel calls [Server.Stop] when ctx is canceled, returning a channel closed
// once that Stop has returned. Pass it to [Server.awaitStop].
func (s *Server) stopOnCancel(ctx context.Context) <-chan struct{} {
	done := make(chan struct{})
	go func() {
		defer close(done)
		<-ctx.Done()
		if stopErr := s.Stop(context.Background()); stopErr != nil {
			s.logger.Error("graceful shutdown error", "err", stopErr)
		}
	}()
	return done
}

// awaitStop waits for a cancellation-triggered [Server.Stop] to finish before Start
// or Serve returns.
//
// Necessary because http.Server.Shutdown makes Serve return as soon as the listener
// closes, while the rest of Stop — notably the event-store flush (#599) — is still
// running on the goroutine. Without this wait, main returns and the process exits
// first, so a SIGTERM'd server dropped everything recorded since the last automatic
// flush. The unit test for Stop could not catch that: it calls Stop directly.
//
// Bounded by the same ShutdownTimeout Stop honors, so a wedged flush delays exit
// rather than hanging it. Only waits when ctx is what ended the serve loop; a Stop
// called directly by the caller has already completed by the time it returns.
func (s *Server) awaitStop(ctx context.Context, done <-chan struct{}) {
	if ctx.Err() == nil {
		return
	}
	// Start and Serve both parse this before reaching here, so the error cannot
	// happen; the fallback keeps a wedge from becoming an unbounded wait if that ever
	// stops being true.
	timeout, err := time.ParseDuration(s.config.Server.ShutdownTimeout)
	if err != nil {
		timeout = 30 * time.Second
	}
	select {
	case <-done:
	case <-time.After(timeout):
		s.logger.Warn("shutdown did not finish within shutdown_timeout",
			"timeout", timeout)
	}
}

// Stop initiates graceful shutdown, waiting up to the configured
// ShutdownTimeout for active connections to finish, then flushing the event store
// so events recorded since the last automatic flush are persisted rather than lost
// on exit.
func (s *Server) Stop(ctx context.Context) error {
	if s.httpSrv == nil {
		return nil
	}
	shutdownTimeout, err := time.ParseDuration(s.config.Server.ShutdownTimeout)
	if err != nil {
		return fmt.Errorf("parse shutdown_timeout: %w", err)
	}
	shutCtx, cancel := context.WithTimeout(ctx, shutdownTimeout)
	defer cancel()

	s.logger.Info("substrate server shutting down")
	if err := s.httpSrv.Shutdown(shutCtx); err != nil {
		return fmt.Errorf("shutdown: %w", err)
	}

	// Persist what the automatic threshold has not reached yet (#599). Without this
	// the events recorded since the last crossing are lost on exit, and with the
	// default max_in_memory of 1000 a short run would persist nothing at all despite
	// a file or sqlite backend being configured. Run after Shutdown returns, so no
	// request is still recording. A failure here loses recorded history rather than
	// breaking a request, so unlike an automatic flush it is reported to the caller.
	//
	// On its own deadline rather than shutCtx, which Shutdown may have already
	// consumed — a flush that inherited an expired context would fail every time the
	// drain used its full budget, which is exactly when there is most to write. And
	// detached from ctx's cancellation, because the usual caller is the signal
	// handler, whose ctx is canceled by definition.
	if s.store != nil {
		flushCtx, flushCancel := context.WithTimeout(context.WithoutCancel(ctx), shutdownTimeout)
		defer flushCancel()
		if err := s.store.Flush(flushCtx); err != nil {
			return fmt.Errorf("flush event store: %w", err)
		}
	}
	return nil
}

// ServeHTTP implements [http.Handler], allowing the server to be used directly
// in httptest scenarios without calling [Server.Start].
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.router.ServeHTTP(w, r)
}

// buildRouter constructs the chi router with health/ready endpoints and a
// catch-all AWS request handler.
func (s *Server) buildRouter() *chi.Mux {
	r := chi.NewRouter()
	r.Use(middleware.Recoverer)

	// CORS for browser-based AWS SDK clients (opt-in). The AWS SDK issues a
	// preflight OPTIONS before non-simple requests and sends many x-amz-*/
	// amz-sdk-* headers; reflect them and expose the request-id/error-type
	// headers the SDK reads. Off by default — non-browser callers need no CORS.
	if s.config.Server.CORS.Enabled {
		origins := s.config.Server.CORS.AllowedOrigins
		if len(origins) == 0 {
			origins = []string{"*"}
		}
		r.Use(cors.Handler(cors.Options{
			AllowedOrigins:   origins,
			AllowedMethods:   []string{"GET", "POST", "PUT", "DELETE", "HEAD", "OPTIONS"},
			AllowedHeaders:   []string{"*"},
			ExposedHeaders:   []string{"x-amzn-RequestId", "x-amz-request-id", "x-amzn-ErrorType", "x-amz-id-2"},
			AllowCredentials: false,
			MaxAge:           300,
		}))
	}

	healthPath := s.config.Server.HealthPath
	if healthPath == "" {
		healthPath = "/health"
	}
	readyPath := s.config.Server.ReadyPath
	if readyPath == "" {
		readyPath = "/ready"
	}
	r.Get(healthPath, s.handleHealth)
	r.Get(readyPath, s.handleReady)

	r.Get("/_localstack/health", s.handleLocalStackHealth)
	r.Get("/_localstack/info", s.handleLocalStackHealth)
	r.Post("/v1/state/reset", s.handleStateReset)
	r.Post("/_substrate/reset", s.handleStateReset)
	r.Get("/v1/emails", s.handleEmails)

	r.Get("/v1/control/time", s.handleGetTime)
	r.Post("/v1/control/time", s.handleSetTime)
	r.Post("/v1/control/scale", s.handleSetScale)
	// Outside the recorded group below, like the clock endpoints beside it: the seed and
	// the epoch live on the server rather than in the StateManager, so a replay's reset
	// does not wipe them and must not re-apply them (#1598).
	r.Get("/v1/control/run", s.handleGetRun)
	r.Post("/v1/control/run", s.handleSetRun)

	// Seed endpoints, grouped so that every write through one is recorded as an event
	// and replayed in position (#1140). Membership is not a taste question: an endpoint
	// belongs here when its write lands in the [StateManager], because that is what
	// [ReplayEngine.resetState] wipes at the start of a replay and therefore what a
	// replay has to re-apply. An endpoint whose write lands on a long-lived controller
	// instead — fault rules, pricing discounts and credits — survives the reset already
	// and must stay outside, or a replay would apply it twice. See
	// [Server.recordControlPlaneWrites] for the full rule and for why the alternative,
	// exempting the seed namespaces from the reset, does not work.
	r.Group(func(cp chi.Router) {
		cp.Use(s.recordControlPlaneWrites)

		cp.Post("/v1/redshift-data/results", s.handleRedshiftDataSeedResult)
		cp.Delete("/v1/redshift-data/results", s.handleRedshiftDataClearResults)
		cp.Post("/v1/quicksight/ingestion-status", func(w http.ResponseWriter, r *http.Request) {
			quicksightIngestionProgressions.serveSeed(w, r, s.state, s.logger)
		})
		cp.Delete("/v1/quicksight/ingestion-status", func(w http.ResponseWriter, r *http.Request) {
			quicksightIngestionProgressions.serveClear(w, r, s.state, s.logger)
		})
		cp.Post("/v1/quicksight/data-source-status", func(w http.ResponseWriter, r *http.Request) {
			quicksightDataSourceProgressions.serveSeed(w, r, s.state, s.logger)
		})
		cp.Delete("/v1/quicksight/data-source-status", func(w http.ResponseWriter, r *http.Request) {
			quicksightDataSourceProgressions.serveClear(w, r, s.state, s.logger)
		})
		cp.Post("/v1/redshift-data/status", func(w http.ResponseWriter, r *http.Request) {
			redshiftDataStatementProgressions.serveSeed(w, r, s.state, s.logger)
		})
		cp.Delete("/v1/redshift-data/status", func(w http.ResponseWriter, r *http.Request) {
			redshiftDataStatementProgressions.serveClear(w, r, s.state, s.logger)
		})

		cp.Post("/v1/athena/results", s.handleAthenaSeedResult)
		cp.Delete("/v1/athena/results", s.handleAthenaClearResults)
		cp.Post("/v1/athena/query-status", s.handleAthenaSeedQueryStatus)
		cp.Delete("/v1/athena/query-status", s.handleAthenaClearQueryStatus)
		cp.Post("/v1/codebuild/build-status", s.handleCodeBuildSeedBuildStatus)
		cp.Delete("/v1/codebuild/build-status", s.handleCodeBuildClearBuildStatus)
		cp.Post("/v1/codepipeline/execution-status", s.handleCodePipelineSeedExecutionStatus)
		cp.Delete("/v1/codepipeline/execution-status", s.handleCodePipelineClearExecutionStatus)

		// ECR ValidatePullThroughCacheRule outcome (#1461).
		cp.Post("/v1/ecr/pull-through-cache-validation", s.handleECRSeedPullThroughCacheValidation)
		cp.Delete("/v1/ecr/pull-through-cache-validation", s.handleECRClearPullThroughCacheValidation)

		cp.Post("/v1/timestream-query/results", s.handleTimestreamSeedResult)
		cp.Delete("/v1/timestream-query/results", s.handleTimestreamClearResults)

		cp.Post("/v1/sagemaker/training-job-status", func(w http.ResponseWriter, r *http.Request) {
			sagemakerTrainingJobProgressions.serveSeed(w, r, s.state, s.logger)
		})
		cp.Delete("/v1/sagemaker/training-job-status", func(w http.ResponseWriter, r *http.Request) {
			sagemakerTrainingJobProgressions.serveClear(w, r, s.state, s.logger)
		})

		cp.Post("/v1/ssm/command-invocation", s.handleSSMSeedCommandInvocation)
		cp.Delete("/v1/ssm/command-invocation", s.handleSSMClearCommandInvocation)

		// IAM control-plane endpoints (#747).
		cp.Post("/v1/iam/slr-deletion-status", s.handleIAMSeedSLRDeletionStatus)
		cp.Delete("/v1/iam/slr-deletion-status", s.handleIAMClearSLRDeletionStatus)
		cp.Post("/v1/iam/oidc-provider-outcome", s.handleIAMSeedOIDCProviderOutcome)
		cp.Delete("/v1/iam/oidc-provider-outcome", s.handleIAMClearOIDCProviderOutcome)
		cp.Post("/v1/sts/federation-outcome", s.handleSTSSeedFederationOutcome)
		cp.Delete("/v1/sts/federation-outcome", s.handleSTSClearFederationOutcome)

		// Organizations control-plane endpoints (#578).
		cp.Post("/v1/organizations/feature-set", s.handleOrganizationsSeedFeatureSet)
		cp.Delete("/v1/organizations/feature-set", s.handleOrganizationsClearFeatureSet)
		cp.Post("/v1/organizations/create-account-failure", s.handleOrganizationsSeedCreateAccountFailure)
		cp.Delete("/v1/organizations/create-account-failure", s.handleOrganizationsClearCreateAccountFailure)

		// Account Management control-plane endpoints (#629).
		cp.Post("/v1/account/region-opt-status", s.handleAccountSeedRegionOptStatus)
		cp.Delete("/v1/account/region-opt-status", s.handleAccountClearRegionOptStatus)

		// AWS Config control-plane endpoints (#580).
		cp.Post("/v1/config/recorder-status", s.handleConfigSeedRecorderStatus)
		cp.Delete("/v1/config/recorder-status", s.handleConfigClearRecorderStatus)
		cp.Post("/v1/config/delivery-status", s.handleConfigSeedDeliveryStatus)
		cp.Delete("/v1/config/delivery-status", s.handleConfigClearDeliveryStatus)
		cp.Post("/v1/config/delivery-policy", s.handleConfigSeedDeliveryPolicy)
		cp.Delete("/v1/config/delivery-policy", s.handleConfigClearDeliveryPolicy)
		cp.Post("/v1/config/rule-compliance/{name}", s.handleConfigSeedRuleCompliance)
		cp.Delete("/v1/config/rule-compliance/{name}", s.handleConfigClearRuleCompliance)
		cp.Delete("/v1/config/rule-compliance", s.handleConfigClearRuleCompliance)
		cp.Post("/v1/config/pack-status/{name}", s.handleConfigSeedPackStatus)
		cp.Delete("/v1/config/pack-status/{name}", s.handleConfigClearPackStatus)
		cp.Delete("/v1/config/pack-status", s.handleConfigClearPackStatus)
		cp.Post("/v1/config/pack-compliance/{name}", s.handleConfigSeedPackCompliance)
		cp.Delete("/v1/config/pack-compliance/{name}", s.handleConfigClearPackCompliance)
		cp.Delete("/v1/config/pack-compliance", s.handleConfigClearPackCompliance)

		// Lambda control-plane endpoints (#393).
		cp.Post("/v1/lambda/invoke-error", s.handleLambdaSeedInvokeError)
		cp.Delete("/v1/lambda/invoke-error", s.handleLambdaClearInvokeError)
		cp.Post("/v1/lambda/invoke-result", s.handleLambdaSeedInvokeResult)
		cp.Delete("/v1/lambda/invoke-result", s.handleLambdaClearInvokeResult)
		cp.Post("/v1/lambda/layer-versions", s.handleLambdaSeedLayerVersions)
		cp.Delete("/v1/lambda/layer-versions", s.handleLambdaClearLayerVersions)

		// SQS control-plane endpoints (#413).
		cp.Post("/v1/sqs/consistency", s.handleSQSSeedConsistency)
		cp.Delete("/v1/sqs/consistency", s.handleSQSClearConsistency)

		// EC2 Fleet partial-fulfillment control-plane endpoints (#387).
		cp.Post("/v1/ec2/fleet-shortfall", s.handleEC2SeedFleetShortfall)
		cp.Delete("/v1/ec2/fleet-shortfall", s.handleEC2ClearFleetShortfall)

		// EC2 snapshot progression control-plane endpoints (#715).
		cp.Post("/v1/ec2/snapshot-status", s.handleEC2SeedSnapshotStatus)
		cp.Delete("/v1/ec2/snapshot-status", s.handleEC2ClearSnapshotStatus)
		cp.Post("/v1/ec2/instance-state", s.handleEC2SeedInstanceState)
		cp.Delete("/v1/ec2/instance-state", s.handleEC2ClearInstanceState)
		cp.Post("/v1/ec2/vpc-endpoint-state", s.handleEC2SeedVpcEndpointState)
		cp.Delete("/v1/ec2/vpc-endpoint-state", s.handleEC2ClearVpcEndpointState)
		cp.Post("/v1/batch/job-status", s.handleBatchSeedJobStatus)
		cp.Delete("/v1/batch/job-status", s.handleBatchClearJobStatus)
		cp.Post("/v1/omics/run-status", s.handleOmicsSeedRunStatus)
		cp.Delete("/v1/omics/run-status", s.handleOmicsClearRunStatus)
		cp.Post("/v1/cloudfront/distribution-status", s.handleCloudFrontSeedDistributionStatus)
		cp.Delete("/v1/cloudfront/distribution-status", s.handleCloudFrontClearDistributionStatus)

		// Route 53 GetChange progression and GetHealthCheckStatus seeds (#1613).
		cp.Post("/v1/route53/change-status", s.handleRoute53SeedChangeStatus)
		cp.Delete("/v1/route53/change-status", s.handleRoute53ClearChangeStatus)
		cp.Post("/v1/route53/health-check-status", s.handleRoute53SeedHealthCheckStatus)
		cp.Delete("/v1/route53/health-check-status", s.handleRoute53ClearHealthCheckStatus)

		// Kinesis stream-status progression control-plane endpoints (#1119).
		cp.Post("/v1/kinesis/stream-status", s.handleKinesisSeedStreamStatus)
		cp.Delete("/v1/kinesis/stream-status", s.handleKinesisClearStreamStatus)
		cp.Post("/v1/kinesis/consumer-status", s.handleKinesisSeedConsumerStatus)
		cp.Delete("/v1/kinesis/consumer-status", s.handleKinesisClearConsumerStatus)

		// Cloud Map operation-status progression (#1614).
		cp.Post("/v1/servicediscovery/operation-status", s.handleServiceDiscoverySeedOperationStatus)
		cp.Delete("/v1/servicediscovery/operation-status", s.handleServiceDiscoveryClearOperationStatus)
		cp.Post("/v1/lambda/role-propagation", s.handleLambdaSeedRolePropagation)
		cp.Delete("/v1/lambda/role-propagation", s.handleLambdaClearRolePropagation)
		cp.Post("/v1/ec2/nat-gateway-state", s.handleEC2SeedNatGatewayState)
		cp.Delete("/v1/ec2/nat-gateway-state", s.handleEC2ClearNatGatewayState)
		cp.Post("/v1/ec2/vpc-peering-connection-state", s.handleEC2SeedVpcPeeringState)
		cp.Delete("/v1/ec2/vpc-peering-connection-state", s.handleEC2ClearVpcPeeringState)

		// Seeded status progressions on the shared helper (#1196; emulator/progression.go).
		cp.Post("/v1/codedeploy/deployment-status", s.handleCodeDeploySeedDeploymentStatus)
		cp.Delete("/v1/codedeploy/deployment-status", s.handleCodeDeployClearDeploymentStatus)
		cp.Post("/v1/emr-serverless/job-run-status", s.handleEMRServerlessSeedJobRunStatus)
		cp.Delete("/v1/emr-serverless/job-run-status", s.handleEMRServerlessClearJobRunStatus)
		cp.Post("/v1/emr-serverless/application-status", s.handleEMRServerlessSeedApplicationStatus)
		cp.Delete("/v1/emr-serverless/application-status", s.handleEMRServerlessClearApplicationStatus)
		cp.Post("/v1/fsx/file-system-status", s.handleFSxSeedFileSystemStatus)
		cp.Delete("/v1/fsx/file-system-status", s.handleFSxClearFileSystemStatus)
		cp.Post("/v1/timestream-write/table-status", s.handleTimestreamSeedTableStatus)
		cp.Delete("/v1/timestream-write/table-status", s.handleTimestreamClearTableStatus)
		// #1196: MSK cluster, Redshift cluster and snapshot, and Transfer server lifecycles, on the
		// shared seeded progression (emulator/progression.go).
		cp.Post("/v1/msk/cluster-status", s.handleMSKSeedClusterStatus)
		cp.Delete("/v1/msk/cluster-status", s.handleMSKClearClusterStatus)
		cp.Post("/v1/eks/cluster-status", s.handleEKSSeedClusterStatus)
		cp.Delete("/v1/eks/cluster-status", s.handleEKSClearClusterStatus)
		cp.Post("/v1/eks/nodegroup-status", s.handleEKSSeedNodegroupStatus)
		cp.Delete("/v1/eks/nodegroup-status", s.handleEKSClearNodegroupStatus)
		cp.Post("/v1/eks/fargate-profile-status", s.handleEKSSeedFargateProfileStatus)
		cp.Delete("/v1/eks/fargate-profile-status", s.handleEKSClearFargateProfileStatus)
		cp.Post("/v1/eks/addon-status", s.handleEKSSeedAddonStatus)
		cp.Delete("/v1/eks/addon-status", s.handleEKSClearAddonStatus)
		cp.Post("/v1/eks/update-status", s.handleEKSSeedUpdateStatus)
		cp.Delete("/v1/eks/update-status", s.handleEKSClearUpdateStatus)
		cp.Post("/v1/redshift/cluster-status", s.handleRedshiftSeedClusterStatus)
		cp.Delete("/v1/redshift/cluster-status", s.handleRedshiftClearClusterStatus)
		cp.Post("/v1/redshift/snapshot-status", s.handleRedshiftSeedSnapshotStatus)
		cp.Delete("/v1/redshift/snapshot-status", s.handleRedshiftClearSnapshotStatus)
		cp.Post("/v1/transfer/server-status", s.handleTransferSeedServerStatus)
		cp.Delete("/v1/transfer/server-status", s.handleTransferClearServerStatus)

		// SES identity verification status, read by SES v1 and SES v2 alike (#1614); see
		// ses_verification.go.
		cp.Post("/v1/ses/identity-verification", s.handleSESSeedIdentityVerification)
		cp.Delete("/v1/ses/identity-verification", s.handleSESClearIdentityVerification)

		// EC2 spot-placement-score control-plane endpoints (#892).
		cp.Post("/v1/ec2/spot-placement-scores", s.handleEC2SeedSpotPlacementScore)
		cp.Delete("/v1/ec2/spot-placement-scores", s.handleEC2ClearSpotPlacementScore)

		// EC2 Spot Instance request outcome control-plane endpoints (#1436).
		cp.Post("/v1/ec2/spot-request-outcomes", s.handleEC2SeedSpotRequestOutcome)
		cp.Delete("/v1/ec2/spot-request-outcomes", s.handleEC2ClearSpotRequestOutcome)

		// EC2 Capacity Reservation outcome control-plane endpoints (#891).
		cp.Post("/v1/ec2/capacity-reservation-outcomes", s.handleEC2SeedCapacityReservationOutcome)
		cp.Delete("/v1/ec2/capacity-reservation-outcomes", s.handleEC2ClearCapacityReservationOutcome)

		// EventBridge Scheduler invocation-outcome control-plane endpoints (#1501).
		cp.Post("/v1/scheduler/invocation-outcome", s.handleSchedulerSeedInvocationOutcome)
		cp.Delete("/v1/scheduler/invocation-outcome", s.handleSchedulerClearInvocationOutcome)

		// Auto Scaling launch-failure control-plane endpoints (#1460).
		cp.Post("/v1/autoscaling/launch-failure", s.handleAutoScalingSeedLaunchFailure)
		cp.Delete("/v1/autoscaling/launch-failure", s.handleAutoScalingClearLaunchFailure)

		// FIS experiment-result control-plane endpoints (#1619).
		cp.Post("/v1/fis/experiment-result", s.handleFISSeedExperimentResult)
		cp.Delete("/v1/fis/experiment-result", s.handleFISClearExperimentResult)

		// ELB account-limit control-plane endpoints (#885).
		cp.Post("/v1/elb/account-limits", s.handleELBSeedAccountLimit)
		cp.Delete("/v1/elb/account-limits", s.handleELBClearAccountLimit)

		// Bedrock Runtime control-plane endpoints.
		cp.Post("/v1/bedrock-runtime/responses", s.handleBedrockRuntimeSeedResponse)
		cp.Delete("/v1/bedrock-runtime/responses", s.handleBedrockRuntimeClearResponses)
		// The substrings a guardrail blocks, read by ApplyGuardrail and InvokeModel (#1183); see
		// bedrock_guardrail.go.
		cp.Post("/v1/bedrock/guardrail-blocklist", s.handleBedrockSeedGuardrailBlocklist)
		cp.Delete("/v1/bedrock/guardrail-blocklist", s.handleBedrockClearGuardrailBlocklist)
		// A Bedrock batch-inference job's status and stop countdowns (#1174), on the shared
		// progression helper; see bedrock_job_progression.go.
		cp.Post("/v1/bedrock/model-invocation-job-status", func(w http.ResponseWriter, r *http.Request) {
			bedrockJobStatusProgressions.serveSeed(w, r, s.state, s.logger)
		})
		cp.Delete("/v1/bedrock/model-invocation-job-status", func(w http.ResponseWriter, r *http.Request) {
			bedrockJobStatusProgressions.serveClear(w, r, s.state, s.logger)
		})
		cp.Post("/v1/bedrock/model-invocation-job-stop", func(w http.ResponseWriter, r *http.Request) {
			bedrockJobStopProgressions.serveSeed(w, r, s.state, s.logger)
		})
		cp.Delete("/v1/bedrock/model-invocation-job-stop", func(w http.ResponseWriter, r *http.Request) {
			bedrockJobStopProgressions.serveClear(w, r, s.state, s.logger)
		})

		// Pricing seed endpoints, as distinct from the discount and credit endpoints
		// below: these two write to the state manager, so they belong here.
		cp.Post("/v1/pricing/query-failures", s.handlePricingSeedQueryFailure)
		cp.Delete("/v1/pricing/query-failures", s.handlePricingClearQueryFailures)
		cp.Post("/v1/pricing/offers", s.handlePricingSeedOffer)
		cp.Delete("/v1/pricing/offers", s.handlePricingClearOffers)

		// Health control-plane endpoints.
		cp.Post("/v1/health/events", s.handleHealthSeedEvents)
		cp.Delete("/v1/health/events", s.handleHealthClearEvents)

		// S3 conditional-request conflict seeds. POST /v1/s3/presign is not here: it mints
		// a URL and writes nothing, so a replay has nothing to re-apply.
		cp.Post("/v1/s3/conditional-conflict", s.handleS3SeedConditionalConflict)
		cp.Delete("/v1/s3/conditional-conflict", s.handleS3ClearConditionalConflict)
		// Objects a GET or HEAD observes at a key nothing has written (#1611).
		cp.Post("/v1/s3/seeded-objects", s.handleS3SeedObject)
		cp.Delete("/v1/s3/seeded-objects", s.handleS3ClearSeededObjects)
	})

	// Fault injection control-plane endpoints. Outside the recorded group: a rule lives
	// on the [FaultController], which resetState rewinds rather than clears, so a replay
	// that re-armed the recorded rules would hold each of them twice.
	r.Post("/v1/fault/rules", s.handleFaultSetRules)
	r.Delete("/v1/fault/rules", s.handleFaultClearRules)
	r.Get("/v1/fault/rules", s.handleFaultGetRules)

	// Pricing control-plane endpoints. Outside the recorded group for the same reason:
	// a discount and a credit are held by the cost tracker, not the state manager. The
	// two pricing endpoints that do write state are registered in the group above.
	r.Post("/v1/pricing/refresh", s.handlePricingRefresh)
	r.Get("/v1/pricing", s.handlePricingGet)
	r.Get("/v1/pricing/lookup", s.handlePricingLookup)
	r.Post("/v1/pricing/discounts", s.handlePricingSetDiscounts)
	r.Get("/v1/pricing/discounts", s.handlePricingGetDiscounts)
	r.Delete("/v1/pricing/discounts", s.handlePricingClearDiscounts)
	r.Post("/v1/pricing/credits", s.handlePricingAddCredit)
	r.Get("/v1/pricing/credits", s.handlePricingListCredits)
	r.Delete("/v1/pricing/credits/{id}", s.handlePricingRemoveCredit)

	// S3 presigning. Not a seed: it mints a URL from the request and writes nothing.
	r.Post("/v1/s3/presign", s.handleS3Presign)

	r.Get("/ui", s.handleDebugUI)
	r.Get("/v1/debug/events", s.handleDebugEvents)
	r.Get("/v1/debug/events/{seq}/state", s.handleDebugStateAt)
	r.Get("/v1/debug/state/diff", s.handleDebugStateDiff)
	r.Get("/v1/debug/costs", s.handleDebugCosts)
	r.Get("/v1/debug/export", s.handleDebugExport)

	if s.opts.Metrics != nil && s.config.Metrics.Enabled {
		metricsPath := s.config.Metrics.Path
		if metricsPath == "" {
			metricsPath = "/metrics"
		}
		r.Get(metricsPath, s.handleMetrics)
	}

	r.HandleFunc("/*", s.handleAWSRequest)
	return r
}

// handleLocalStackHealth returns a LocalStack-compatible health response listing
// all registered plugins as available services. This allows tools that poll
// /_localstack/health (e.g. Prism) to use Substrate as a drop-in replacement.
func (s *Server) handleLocalStackHealth(w http.ResponseWriter, _ *http.Request) {
	names := s.registry.Names()
	services := make(map[string]string, len(names))
	for _, name := range names {
		services[name] = "available"
	}
	resp := struct {
		Services map[string]string `json:"services"`
		Version  string            `json:"version"`
	}{Services: services, Version: Version}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	if err := json.NewEncoder(w).Encode(resp); err != nil {
		s.logger.Warn("failed to write localstack health response", "err", err)
	}
}

// handleStateReset wipes emulator state: the [StateManager]'s contents, any
// mutable state the plugins keep on themselves ([ResettablePlugin]), and any active
// fault rules. Only available when the [StateManager] implements
// [SnapshotableStateManager]. Returns 501 otherwise. Primarily used by
// [TestServer.ResetState] between test cases.
//
// The plugin half is the same reset a replay performs (#886) and is here for the
// same reason: a minting counter that survived the reset made the identifiers a
// test case observes depend on how many test cases ran before it. It now also
// releases what a plugin holds outside its own struct — S3's object payloads
// (#902) and the set of Lambda event-source mappings it polls (#903).
//
// The one exception is a filesystem a caller injected into the S3 plugin as
// Options["filesystem"], which substrate does not own and leaves alone; it cannot
// be injected through this server at all, only by an in-process embedder that
// builds the registry itself.
func (s *Server) handleStateReset(w http.ResponseWriter, r *http.Request) {
	sm, ok := s.state.(SnapshotableStateManager)
	if !ok {
		http.Error(w, `{"error":"state manager does not support reset"}`, http.StatusNotImplemented)
		return
	}
	if err := sm.Reset(r.Context()); err != nil {
		http.Error(w, fmt.Sprintf(`{"error":%q}`, err.Error()), http.StatusInternalServerError)
		return
	}
	// Plugins after the state manager, matching [ReplayEngine.resetState]: a plugin's
	// reset may write its start-of-run state into the state manager, and clearing the
	// store afterwards would erase it.
	if s.registry != nil {
		if err := s.registry.ResetPlugins(r.Context()); err != nil {
			http.Error(w, fmt.Sprintf(`{"error":%q}`, err.Error()), http.StatusInternalServerError)
			return
		}
	}
	// Also clear any active fault injection rules so tests start clean.
	if s.opts.Fault != nil {
		s.opts.Fault.UpdateConfig(FaultConfig{Enabled: false})
	}
	// Rewind the request IDs, and return a pinned clock to its epoch, so a test case that
	// shares a server answers what it would answer on a fresh one (#1598). An unpinned
	// clock is left where it stands: nothing configured an instant to return it to.
	s.ids.Rewind()
	s.repinClock()
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(`{"status":"ok"}`))
}

// handleEmails returns all captured SES outbound emails, from either SES API, as JSON.
// It is intended for test assertions and accepts optional ?to= (matched against To, Cc
// and Bcc) and ?subject= query parameters for substring filtering.
func (s *Server) handleEmails(w http.ResponseWriter, r *http.Request) {
	filterTo := r.URL.Query().Get("to")
	filterSubject := r.URL.Query().Get("subject")

	keys, err := s.state.List(r.Context(), sesv2Namespace, "captured_email:")
	if err != nil {
		http.Error(w, fmt.Sprintf(`{"error":%q}`, err.Error()), http.StatusInternalServerError)
		return
	}

	var emails []SESv2CapturedEmail
	for _, k := range keys {
		data, getErr := s.state.Get(r.Context(), sesv2Namespace, k)
		if getErr != nil || data == nil {
			continue
		}
		var email SESv2CapturedEmail
		if json.Unmarshal(data, &email) != nil {
			continue
		}
		// Apply to filter, over every recipient field.
		if filterTo != "" {
			matched := false
			for _, addr := range slices.Concat(email.To, email.Cc, email.Bcc) {
				if strings.Contains(addr, filterTo) {
					matched = true
					break
				}
			}
			if !matched {
				continue
			}
		}
		// Apply subject filter.
		if filterSubject != "" && !strings.Contains(email.Subject, filterSubject) {
			continue
		}
		emails = append(emails, email)
	}
	if emails == nil {
		emails = []SESv2CapturedEmail{}
	}

	result := map[string]interface{}{
		"Emails": emails,
		"Count":  len(emails),
	}
	body, err := json.Marshal(result)
	if err != nil {
		s.logger.Warn("failed to marshal emails response", "err", err)
		http.Error(w, "failed to marshal emails response", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	if _, err := w.Write(body); err != nil { // nosemgrep
		s.logger.Warn("failed to write emails response", "err", err)
	}
}

// handleMetrics writes a Prometheus text-format v0.0.4 metrics snapshot.
func (s *Server) handleMetrics(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	s.opts.Metrics.Render(w, s.store)
}

// handleHealth returns a JSON liveness response. It always returns 200.
func (s *Server) handleHealth(w http.ResponseWriter, _ *http.Request) {
	body, err := json.Marshal(map[string]string{"status": "ok", "version": Version})
	if err != nil {
		s.logger.Warn("failed to marshal health response", "err", err)
		http.Error(w, "failed to marshal health response", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	if _, err := w.Write(body); err != nil { // nosemgrep
		s.logger.Warn("failed to write health response", "err", err)
	}
}

// handleReady returns a JSON readiness response listing registered plugins.
// It always returns 200.
func (s *Server) handleReady(w http.ResponseWriter, _ *http.Request) {
	body, err := json.Marshal(map[string]interface{}{
		"status":  "ok",
		"plugins": s.registry.Names(),
	})
	if err != nil {
		s.logger.Warn("failed to marshal ready response", "err", err)
		http.Error(w, "failed to marshal ready response", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	if _, err := w.Write(body); err != nil { // nosemgrep
		s.logger.Warn("failed to write ready response", "err", err)
	}
}

// handleAWSRequest is the single catch-all handler for all AWS API requests.
// Pipeline:
//  1. Parse → AWSRequest + RequestContext
//     1.5. Credential resolution — account from Credentials (when non-nil),
//     principal from state (always; see [resolvePrincipal])
//     1.6. SigV4 signature verification (when VerifySignatures is set)
//     1.7. stateBefore := recordedStateHash() (only when the store records hashes)
//  2. auth.CheckAccess()        → 403 AccessDenied / AccessDeniedException
//     (per the service's wire protocol; see accessDeniedCodeForRequest)
//  3. quota.CheckQuota()        → 429 ThrottlingException, or 503 SlowDown for S3
//  4. consistency.CheckRead()   → 409 InconsistentStateException
//     4.5. fault injection      → the armed rule's own code, or a latency delay
//     4.6. validateRequest()    → the service's validation refusal (wire_validate_errors.go)
//  5. registry.RouteRequest()   (plugin dispatch)
//  6. cost := costs.CostForRequest(req)
//  7. if success && mutating: consistency.RecordWrite(req)
//  8. store.RecordRequest(…, cost, routeErr, WithStateHashes(before, after))
//  9. write response
//
// Steps 2 through 4.6 are the gates of [prePluginGates], which
// [ReplayEngine.replayEvent] runs as well: a refusal before plugin dispatch is part
// of what a recorded run means, so replaying it has to reach the same decisions
// (#833). Everything above step 2 reads the live *http.Request and is skipped on
// replay, with the reason for each recorded on [ReplayEngine.replayEvent].
func (s *Server) handleAWSRequest(w http.ResponseWriter, r *http.Request) {
	start := time.Now()

	// One instant for the whole request (#1396). Every read the handler, the gates, any
	// nested internal dispatch and the clock-driven work make returns it, and so does the
	// event's timestamp, so the instant a replay freezes at (#1217) is the instant this
	// request used. Released after the response is written; see [TimeController.Hold] for
	// why an overlapping request does not extend it.
	defer s.tc.Hold()()

	// Pre-read the body so it is available for both ParseAWSRequest (which
	// may call r.ParseForm for query-protocol services) and SigV4 verification.
	ctx := r.Context()
	var rawBody []byte
	if r.Body != nil {
		var readErr error
		rawBody, readErr = io.ReadAll(r.Body)
		if readErr != nil {
			s.logger.Error("failed to read request body", "err", readErr)
		}
		r.Body = io.NopCloser(bytes.NewReader(rawBody))
	}

	// Drawn before the parse can fail, so every top-level request takes one ID in arrival
	// order, a refused one included, and the IDs a later request is assigned do not depend
	// on whether an earlier one parsed (#1598).
	requestID := s.ids.Next()
	req, reqCtx, parseErr := ParseAWSRequest(r)
	if parseErr != nil {
		s.logger.Error("failed to parse AWS request", "err", parseErr)
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}
	// [ParseAWSRequest] has neither the server's ID source nor its clock, so the request ID
	// it fills in and the wall-clock timestamp are placeholders the server's answers
	// replace, as with the account below. Every identifier the request mints derives from
	// this ID, and the timestamp is the instant the hold above took.
	reqCtx.RequestID = requestID
	reqCtx.IDs = NewIDMint(requestID)
	reqCtx.Timestamp = s.tc.Now()

	// Step 1.1: refuse an RPC v2 CBOR request that also carries a target header, whether
	// the Smithy-Protocol header or a CBOR body at an RPC v2 path made it one. The
	// specification requires a server to reject it, and substrate has a concrete reason
	// to: it routes on X-Amz-Target before anything else, so honoring such a request
	// would mean invoking whatever the target named while answering in the serialization
	// the path asked for — silently ignoring the operation the client actually addressed.
	// Refusing is the only answer that cannot be wrong.
	if rpcV2CBORTargetConflict(r) {
		s.writeError(w, rpcV2CBORTargetConflictError(), r, req.Service, reqCtx.RequestID)
		return
	}

	// [ParseAWSRequest] is pure and has no configuration to read, so it fills in
	// [defaultAccountID]; the configured account, if any, is the server's answer.
	// Step 1.5 below may still override it from a credential registry or an STS
	// session, both of which know more than a config file does.
	if s.config.Account.Default != "" {
		reqCtx.AccountID = s.config.Account.Default
	}

	// Assign body. For S3 and other REST-protocol services rawBody holds the
	// full binary payload. For query-protocol services (IAM, STS) ParseAWSRequest
	// consumes the form body; we rebuild req.Body as JSON from the parsed params.
	//
	// "monitoring" left this list with #757. It was a no-op — a CBOR or JSON-RPC
	// CloudWatch request has no form body and no query string, so req.Params is empty
	// and the guard above never fires — but it said the opposite of what is now true:
	// CloudWatch reads its request body directly on those two protocols, and a rule
	// that would overwrite the body with a re-encoding of the parsed form is exactly
	// the thing that must not be here when it does.
	req.Body = rawBody
	if len(req.Params) > 0 && (req.Service == "iam" || req.Service == "sts" ||
		req.Service == "sqs" || req.Service == "sns") {
		if jsonBody, jsonErr := json.Marshal(req.Params); jsonErr == nil {
			req.Body = jsonBody
		}
	}

	// Start tracing span for this request.
	var reqSpan trace.Span
	if s.opts.Tracer != nil {
		ctx, reqSpan = s.opts.Tracer.StartRequest(ctx, req.Service, req.Operation)
		reqSpan.SetAttributes(
			attribute.String("aws.region", reqCtx.Region),
			attribute.String("aws.account_id", reqCtx.AccountID),
		)
		defer reqSpan.End()
	}

	// Step 1.4: region validation — reject requests targeting disallowed regions.
	if len(s.config.Region.Allowed) > 0 && reqCtx.Region != "" {
		allowed := false
		for _, r2 := range s.config.Region.Allowed {
			if r2 == reqCtx.Region {
				allowed = true
				break
			}
		}
		if !allowed {
			s.writeError(w, &AWSError{
				Code:       "InvalidClientTokenId",
				Message:    fmt.Sprintf("region %q is not in the allowed list", reqCtx.Region),
				HTTPStatus: http.StatusBadRequest,
			}, r, req.Service, reqCtx.RequestID)
			return
		}
	}

	// Step 1.5: credential resolution — enrich RequestContext with the caller's
	// account and principal.
	//
	// The two are resolved from different places on purpose. The account comes
	// from the registry. The *principal* comes from state, because only IAM's own
	// records map an access key to the entity holding it. See [resolvePrincipal]
	// and #411.
	//
	// Resolution and the authorization gate below read IAM's users and groups, so they hold
	// IAM's entity lock for reading ([PluginRegistry.iamEntityReadLock]) until the gates have
	// decided. A user or group rename holds it for writing, so a request is resolved and
	// decided against one side of a rename, never against a principal the rename has moved
	// out from under it. It is released before the latency sleep and the plugin call, and by
	// the deferred call on every refusal in between.
	releaseEntities := s.registry.iamEntityReadLock()
	defer releaseEntities()
	if accessKey := requestAccessKey(r, rawBody, !s.opts.VerifySignatures); accessKey != "" {
		registryHit := false
		if s.opts.Credentials != nil {
			if entry, ok := s.opts.Credentials.Lookup(accessKey); ok {
				reqCtx.AccountID = entry.AccountID
				registryHit = true
			}
		}
		if principal, sessionAccount := resolvePrincipal(ctx, s.state, reqCtx.AccountID, accessKey); principal != nil {
			reqCtx.Principal = principal
			// An STS session names the account it was issued for. Adopt it unless
			// the registry already spoke: the session record is the only thing that
			// knows which account a temporary credential belongs to, and it may
			// differ from the configured default — an AssumeRole across accounts is
			// the case that matters.
			if sessionAccount != "" && !registryHit {
				reqCtx.AccountID = sessionAccount
			}
		} else if registryHit && s.opts.VerifySignatures {
			// A registered key with no IAM entity behind it. The ARN names the key
			// rather than a user, so it resolves to no policies and authorizes
			// nothing — which is the pre-#411 behavior every existing caller of a
			// credential-wired server relies on, and what GetCallerIdentity reports.
			//
			// Gated on verification, not on the registry hit alone, because this
			// fallback belongs to *verification* rather than to account resolution
			// (#630). A key whose signature was checked has proven it holds the
			// secret, so naming it as a principal is a statement about a caller
			// substrate authenticated. A key merely present in a table has proven
			// nothing, and synthesizing a principal for it would flip
			// GetCallerIdentity's ARN from :root and turn GetUser from a validation
			// error into a NoSuchEntity lookup for every test server that wires a
			// registry only to attribute accounts.
			//
			// UserName is deliberately left empty, so aws:username is absent rather
			// than wrong: the ARN's last segment here is the access key ID, and a
			// substituted ${aws:username} carrying a credential ID into a resource
			// comparison would be a worse answer than no key at all (#745).
			reqCtx.Principal = &Principal{
				ARN:  buildCallerARN(reqCtx.AccountID, accessKey),
				Type: "IAMUser",
			}
		}
	}

	// Step 1.6: SigV4 signature verification.
	if s.opts.VerifySignatures {
		if sigErr := VerifySigV4(r, rawBody, s.opts.Credentials); sigErr != nil {
			s.writeError(w, sigErr, r, req.Service, reqCtx.RequestID)
			return
		}
	}

	// Step 1.65: presigned URL expiry check.
	// Presigned requests carry X-Amz-Algorithm in the query string; verify
	// X-Amz-Date + X-Amz-Expires have not elapsed.
	if checkPresignedExpiry(r.URL.Query(), s.tc.Now()) {
		s.writeError(w, &AWSError{Code: "AccessDenied", Message: "Request has expired.", HTTPStatus: http.StatusForbidden}, r, req.Service, reqCtx.RequestID)
		return
	}

	// Step 1.7: capture the state hash the recorded event will carry as its
	// "before" value.
	//
	// It is taken here, before the first step that can refuse, so that every
	// recorded event has a before-hash — a refusal changes nothing, so its before
	// and after hashes are the same value, and that is asserted by taking both
	// rather than by assuming it. Empty when the store is not recording hashes, in
	// which case this is free (#833).
	stateBefore := s.recordedStateHash(ctx)

	// Steps 2, 3, 4, 4.5 and 4.6: authorization, quota, consistency, fault injection and
	// request validation, run through the same [prePluginGates] a replay runs — so a request the recording
	// refused before it reached a plugin is refused on replay too, instead of being
	// re-executed and succeeding (#833).
	gate := s.prePluginGates().check(reqCtx, req)
	releaseEntities()
	if gate.latency > 0 {
		// A latency rule delays the response and lets the request through, so this is
		// deliberately not gated on gate.err. A replay does not sleep here; see
		// [prePluginOutcome.latency].
		time.Sleep(gate.latency)
	}
	if gate.err != nil {
		duration := time.Since(start)
		if recordErr := s.store.RecordRequest(ctx, reqCtx, req, nil, duration, 0, gate.err,
			WithStateHashes(stateBefore, s.recordedStateHash(ctx)), gate.recordOption()); recordErr != nil {
			s.logger.Warn("failed to record refused event", "step", string(gate.step), "err", recordErr)
		}
		// Quota and consistency have counters of their own and validation counts as a request; the
		// switch says which rather than every gate publishing one it does not have.
		if s.opts.Metrics != nil {
			switch gate.step {
			case stepQuota:
				s.opts.Metrics.RecordQuotaHit(req.Service, req.Operation)
				// The code comes from the refusal rather than being spelled here,
				// because it is not one code: S3 answers SlowDown where every other
				// service answers ThrottlingException (#818), and a metric naming a
				// code the caller never saw is worse than one naming none.
				s.opts.Metrics.RecordRequest(req.Service, req.Operation, true, refusalErrorCode(gate.err))
			case stepConsistency:
				s.opts.Metrics.RecordConsistencyDelay(req.Service)
				s.opts.Metrics.RecordRequest(req.Service, req.Operation, true, refusalErrorCode(gate.err))
			case stepValidate:
				// A validation refusal is the service's own answer, so it is counted as one, under
				// the code the service answered.
				s.opts.Metrics.RecordRequest(req.Service, req.Operation, true, refusalErrorCode(gate.err))
			case stepAuth, stepFault:
			}
		}
		s.writeError(w, gate.err, r, req.Service, reqCtx.RequestID)
		return
	}

	// Step 4.9: work that came due because simulated time passed — an event-source
	// mapping's polls — runs before the request it was due by, at the same step a replay
	// runs it (#1292). Its failure is logged rather than answered: the caller's request
	// did not ask for it.
	if err := s.registry.RunClockDriven(reqCtx, s.dispatchClockDriven(ctx)); err != nil {
		s.logger.Warn("clock-driven work failed", "err", err)
	}

	// Step 5: route to plugin.
	resp, routeErr := s.registry.RouteRequest(reqCtx, req)

	// Step 6: compute cost.
	var cost float64
	if s.opts.Costs != nil {
		// Plus whatever the plugin dispatched on the request's behalf — the execute-api proxy's
		// stage charge and the Lambda invocation behind it — folded into this one event (#1202).
		cost = s.opts.Costs.CostForRequest(req) + s.opts.Costs.costOnBehalf(reqCtx)
	}

	// Step 7: record write for consistency tracking on success.
	if routeErr == nil && s.opts.Consistency != nil && isMutating(req.Operation) {
		s.opts.Consistency.RecordWrite(reqCtx, req)
	}

	duration := time.Since(start)

	// Step 8: always record the event regardless of routing outcome.
	if recordErr := s.store.RecordRequest(ctx, reqCtx, req, resp, duration, cost, routeErr,
		WithStateHashes(stateBefore, s.recordedStateHash(ctx)), gate.recordOption()); recordErr != nil {
		s.logger.Warn("failed to record event", "err", recordErr)
	}

	// Record metrics counters and latency histogram.
	if s.opts.Metrics != nil {
		isError := routeErr != nil
		errorCode := ""
		if isError {
			if awsErr, ok := routeErr.(*AWSError); ok {
				errorCode = awsErr.Code
			}
		}
		s.opts.Metrics.RecordRequest(req.Service, req.Operation, isError, errorCode)
		s.opts.Metrics.RecordLatency(req.Service, req.Operation, duration)
	}

	// Attach cost and stream_id to the tracing span.
	if reqSpan != nil {
		reqSpan.SetAttributes(
			attribute.Float64("substrate.cost", cost),
			attribute.String("substrate.stream_id", streamIDFromContext(reqCtx)),
		)
	}

	if routeErr != nil {
		RecordSpanError(reqSpan, routeErr)
		s.writeError(w, routeErr, r, req.Service, reqCtx.RequestID)
		return
	}

	s.writeResponse(w, resp)
}

// recordedStateHash returns the hash to record on an event, or "" when the store
// is not recording state hashes.
//
// Gated on the store rather than on the server's own config so that the decision
// is read from the same field the store honors; a hash the store would discard is
// never computed, and a full state snapshot is not taken twice per request for
// every consumer who left [EventStoreConfig.IncludeStateHashes] off (#833).
//
// It shares [stateSnapshotHash] with [ReplayEngine.computeStateHash] because the
// recorded value and the replayed value have to be produced identically to be
// comparable at all.
func (s *Server) recordedStateHash(ctx context.Context) string {
	if s.store == nil || !s.store.RecordsStateHashes() {
		return ""
	}
	return stateSnapshotHash(ctx, s.state)
}

// writeResponse serializes resp into the HTTP response writer.
func (s *Server) writeResponse(w http.ResponseWriter, resp *AWSResponse) {
	for k, v := range resp.Headers {
		w.Header().Set(k, v)
	}
	// Set Content-Length if the plugin didn't already supply one, so the AWS SDK
	// can drain the body cleanly and reuse the connection (avoids "failed to
	// close HTTP response body" warnings).
	if _, alreadySet := resp.Headers["Content-Length"]; !alreadySet {
		w.Header().Set("Content-Length", strconv.Itoa(len(resp.Body)))
	}
	w.WriteHeader(resp.StatusCode)
	if len(resp.Body) > 0 {
		if _, err := w.Write(resp.Body); err != nil { // nosemgrep
			s.logger.Warn("failed to write response body", "err", err)
		}
	}
}

// writeError converts err into an AWS-style error response, serialized in the
// wire format the target service's protocol uses. The service name selects the
// protocol (see errorProtocolForRequest) because the incoming Content-Type cannot
// distinguish REST-JSON from a plain JSON body, and picking the wrong shape
// leaves the SDK unable to recover the error code at all (#392). For a service whose
// model declares several protocols the request selects it instead (#757).
//
// requestID is reqCtx.RequestID, which the XML documents carry so a failed call can be
// correlated by the same id its recorded event holds (#1241).
func (s *Server) writeError(w http.ResponseWriter, err error, r *http.Request, service, requestID string) {
	var awsErr *AWSError
	if asAWSErr, ok := err.(*AWSError); ok {
		awsErr = asAWSErr
	} else {
		awsErr = &AWSError{
			Code:       "InternalFailure",
			Message:    err.Error(),
			HTTPStatus: http.StatusInternalServerError,
		}
	}

	body, respCT, extraHeaders := marshalAWSError(awsErr, errorWireContextFor(service, r, requestID))
	if body == nil {
		http.Error(w, awsErr.Message, awsErr.HTTPStatus)
		return
	}

	w.Header().Set("Content-Type", respCT)
	for k, v := range extraHeaders {
		w.Header().Set(k, v)
	}
	w.WriteHeader(awsErr.HTTPStatus)
	if _, writeErr := w.Write(body); writeErr != nil { // nosemgrep
		s.logger.Warn("failed to write error body", "err", writeErr)
	}
}

// recordedStatusCode is the HTTP status a completed request was answered with, for
// [Event.StatusCode] to record.
//
// It lives beside [Server.writeError] because it has to agree with it: an error is
// written with the status its [AWSError] carries, and anything that is not an AWSError
// is written as an InternalFailure at 500. A recorded status that disagreed with the
// written one would be worse than none, because a consumer counting refusals would
// count the wrong ones and have no way to notice.
//
// The error is read before the response because that is the order the server answers
// in: when a plugin returns both, the error is what reaches the caller.
func recordedStatusCode(resp *AWSResponse, err error) int {
	if err != nil {
		if awsErr, ok := err.(*AWSError); ok {
			return awsErr.HTTPStatus
		}
		return http.StatusInternalServerError
	}
	if resp != nil {
		return resp.StatusCode
	}
	return 0
}

// checkPresignedExpiry reports whether the request is a presigned URL whose
// expiry has elapsed.  A presigned request is identified by the presence of
// X-Amz-Algorithm in the query string (SigV4 pre-signed URL format).
// If X-Amz-Date or X-Amz-Expires are absent or malformed the function returns
// false (conservative — treat as unexpired).
func checkPresignedExpiry(q url.Values, now time.Time) bool {
	if q.Get("X-Amz-Algorithm") == "" {
		return false
	}
	dateStr := q.Get("X-Amz-Date")
	expiresStr := q.Get("X-Amz-Expires")
	if dateStr == "" || expiresStr == "" {
		return false
	}
	t, err := time.Parse("20060102T150405Z", dateStr)
	if err != nil {
		return false
	}
	secs, err := strconv.ParseInt(expiresStr, 10, 64)
	if err != nil {
		return false
	}
	return now.After(t.Add(time.Duration(secs) * time.Second))
}

// dispatchClockDriven returns the [InternalDispatch] the live path gives clock-driven work:
// it routes the request and records it, so the event log shows what the work did. A replay
// skips the recorded copy, because replaying the triggering request re-derives it; see
// [isClockDrivenDispatchEvent].
func (s *Server) dispatchClockDriven(ctx context.Context) InternalDispatch {
	return func(reqCtx *RequestContext, req *AWSRequest) (*AWSResponse, error) {
		start := s.tc.Now()
		resp, err := s.registry.RouteRequest(reqCtx, req)
		if recordErr := s.store.RecordRequest(ctx, reqCtx, req, resp, s.tc.Now().Sub(start), 0, err); recordErr != nil {
			s.logger.Warn("failed to record clock-driven dispatch", "err", recordErr)
		}
		return resp, err
	}
}
