package emulator

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"
)

// AWSRequest represents a parsed AWS API request received by the emulator.
type AWSRequest struct {
	// Service is the AWS service name (e.g., "s3", "iam", "dynamodb").
	Service string

	// Operation is the API operation name (e.g., "PutObject", "CreateUser").
	//
	// For a REST service the operation is carried by the shape of the URL and
	// nothing else, so ParseAWSRequest derives it from Method and Path (#480,
	// #572). Until that resolution succeeds — and for an in-process caller that
	// builds an AWSRequest by hand — this may still hold a bare HTTP method, which
	// is why HTTPMethod exists separately: resolving Operation must not destroy the
	// verb the resolvers need.
	Operation string

	// HTTPMethod is the verb of the underlying HTTP request ("GET", "PUT", …).
	//
	// It is set by ParseAWSRequest and is what a REST plugin's path resolver keys
	// on, because a REST operation is identified by verb *and* path: POST and
	// DELETE on /v1/apis/{id} are different operations. Empty for an in-process
	// AWSRequest built by hand, in which case Operation carries the verb; use
	// requestMethod to read whichever holds it.
	HTTPMethod string

	// Headers contains HTTP request headers, including AWS authentication headers.
	Headers map[string]string

	// Body contains the raw request body bytes.
	Body []byte

	// Params contains parsed query-string or form parameters.
	Params map[string]string

	// MultiValueParams holds every value of a query-string parameter the request repeated, keyed by
	// name. Params keeps only a key's first value, which is right for every scalar member but drops
	// a list: a restJson1 list bound to the query string is sent as a repeated key
	// (`states=FAILED&states=CANCELLED`), so a handler reading one reads it here.
	//
	// It is set only for a key that repeats, and is omitted from a recorded event when no key does,
	// so a request without a repeated key records exactly the bytes it did before the field existed.
	MultiValueParams map[string][]string `json:"MultiValueParams,omitempty"`

	// Path is the effective URL path of the HTTP request. For S3 virtual-hosted
	// requests the bucket is prepended so the plugin always sees /bucket[/key].
	//
	// On a recorded control-plane write — an AWSRequest no plugin ever sees, built by
	// [Server.recordControlPlaneWrites] — it is the full request target including the
	// query string, because replaying such a write means re-issuing that exact request
	// and most of the clear endpoints carry their key in the query (#1140).
	Path string

	// RawPath is Path as the caller escaped it, set only when that escaping differs from
	// Path's default encoding (url.URL.RawPath) and Path is the URL's own path, not an S3
	// virtual-hosted rewrite. A REST label that can itself hold a slash, sent as %2F, is one
	// segment here and several in Path; [parseEKSOperation] routes an access entry's
	// principalArn on it. Empty for an in-process AWSRequest built by hand, which is routed on
	// Path alone.
	RawPath string `json:"RawPath,omitempty"`

	// Protocol is the wire serialization the caller used, classified by
	// [detectWireProtocol] during parsing.
	//
	// It matters for a service whose model declares more than one — CloudWatch
	// declares awsQuery, awsJson1_0 and rpcv2Cbor at once, and its clients disagree
	// about which to send — because the answer's serialization has to follow the
	// question's. A single-protocol plugin can ignore this field; the zero value,
	// [WireQuery], is what a request carrying none of the newer protocols' markers
	// is (#757).
	Protocol WireProtocol

	// QueryMode reports whether the caller sent X-Amzn-Query-Mode: true, which a
	// client of an aws.protocols#awsQueryCompatible service sets when its own callers
	// may still be matching on the Query protocol's error codes. A server seeing it
	// must return those codes in an x-amzn-query-error response header; substrate does
	// that in [marshalAWSError] rather than in each plugin.
	QueryMode bool
}

// AWSResponse represents an AWS API response produced by the emulator.
type AWSResponse struct {
	// StatusCode is the HTTP status code of the response.
	StatusCode int

	// Headers contains HTTP response headers.
	Headers map[string]string

	// Body contains the raw response body bytes.
	Body []byte
}

// AWSError represents a structured AWS-style error response.
type AWSError struct {
	// Code is the AWS error code (e.g., "NoSuchBucket", "AccessDenied").
	Code string

	// Message is the human-readable error description.
	Message string

	// HTTPStatus is the HTTP status code associated with this error.
	HTTPStatus int

	// Members holds further members of the error shape the service publishes, rendered into a
	// REST-JSON error body beside message. It exists for MSK, whose Error shape is
	// {message, invalidParameter} with no code member, so invalidParameter is the only
	// machine-readable field a caller gets (#1211). A key never replaces message, Message or Code.
	// The other protocols ignore it.
	Members map[string]string
}

// Error implements the error interface.
func (e *AWSError) Error() string {
	return fmt.Sprintf("%s: %s", e.Code, e.Message)
}

// RequestContext holds per-request metadata propagated through the handling chain.
type RequestContext struct {
	// RequestID is a unique identifier for this request.
	RequestID string

	// AccountID is the AWS account ID associated with the request.
	AccountID string

	// Region is the AWS region targeted by the request.
	Region string

	// Timestamp is the time at which the request was received.
	Timestamp time.Time

	// Principal is the authenticated caller, or nil for unauthenticated requests.
	Principal *Principal

	// IDs mints the identifiers this request publishes, derived from RequestID so that
	// replaying the request mints the same ones (#856). Nil is usable: an [IDMint] method
	// on a nil receiver draws from crypto/rand.
	IDs *IDMint

	// Metadata holds arbitrary key-value pairs for cross-cutting concerns
	// such as stream IDs and replay context.
	Metadata map[string]interface{}
}

// Principal represents the authenticated caller of an AWS API request.
type Principal struct {
	// ARN is the Amazon Resource Name that identifies the caller.
	ARN string

	// Type is the principal type: "User", "Role", "Service", or "AssumedRole".
	Type string

	// UserName is the IAM user name behind the request, or empty when there is
	// none.
	//
	// It is what [authzPrincipalContext] publishes as `aws:username`, and it is
	// carried here rather than parsed back out of ARN because not every ARN in
	// that field names a user: a registry hit with no IAM entity behind it
	// synthesizes `…:user/<access-key-id>` (see [buildCallerARN]),
	// and publishing that as a user name would put a credential ID in a policy
	// comparison. Empty for every principal for which AWS publishes no
	// `aws:username` — the account root, an assumed role, and a federated or
	// service-linked caller (#745).
	UserName string

	// UserID is the caller's unique identifier — the `aws:userid` value, already in
	// the form AWS documents for this caller's own principal kind — or empty when
	// substrate has none to report.
	//
	// AWS publishes a different shape per kind: an IAM user's `AIDA…`, and
	// `<role-id>:<session-name>` for an assumed role, an EC2 instance role and a
	// federated session. So the value is *recorded* when the credential is minted
	// rather than assembled here — the pairing an assumed role publishes is known
	// only to the `AssumeRole` call that made it, since the session's ARN carries the
	// role's name and not its ID.
	//
	// [authzPrincipalContext] publishes no `aws:userid` at all when this is empty,
	// which is the #737/#745 fallback shape: a credential resolved from a registry
	// entry with no IAM entity behind it has no unique ID, nor does a record written
	// before #771, and a policy can test an absent key with `Null` where a guessed
	// one would silently match or silently refuse.
	//
	// The account root is the one kind AWS documents that substrate cannot carry
	// here, because it models no root principal: an unauthenticated caller resolves
	// to a nil *Principal, which [AuthController.CheckAccess] leaves unenforced and
	// `sts:GetCallerIdentity` reports as `…:root`.
	UserID string

	// Tags are the IAM tags on the entity behind the request, keyed by tag key, and
	// empty when it carries none or is not an entity that holds tags.
	//
	// [authzPrincipalContext] publishes one `aws:PrincipalTag/<key>` per entry. They
	// are read from the entity's own record when the credential is resolved rather
	// than recorded beside the credential, because `TagUser` and `UntagUser` change
	// them after a key is minted: a snapshot taken at `CreateAccessKey` time would
	// authorize a long-lived key against tags its principal no longer has.
	//
	// For a federated session — AssumeRoleWithWebIdentity or AssumeRoleWithSAML — the
	// session tags the token or assertion passed are merged over the role's, a session
	// tag replacing a role tag of the same key regardless of case, as the IAM User Guide
	// documents. `AssumeRole` reads no `Tags` parameter, so its sessions carry the role's
	// own tags only (#771).
	Tags map[string]string

	// SessionPolicies are the session policies the credential was minted with — the
	// `Policy` and `PolicyArns` an AssumeRole* call passed — or nil when it passed none.
	// A session's permissions are "the intersection of the role's identity-based policy
	// and the session policies", so every authorization door evaluates these after the
	// identity policies and the permissions boundary, and a request they do not allow is
	// refused.
	SessionPolicies []PolicyDocument

	// SourceIdentity is the source identity the session was minted with, published as
	// `aws:SourceIdentity` on every request the session makes, or empty.
	SourceIdentity string

	// SessionTags are the session tags the credential was minted with, before they are merged
	// over the role's own tags into Tags. A role-chained AssumeRole reads them to carry the
	// transitive ones forward.
	SessionTags map[string]string

	// TransitiveTagKeys are the session tag keys that persist through role chaining.
	TransitiveTagKeys []string

	// iamCredential records that [resolvePrincipal] built this principal from an IAM access
	// key's record or an STS session's, both of which name an IAM entity. When that entity is
	// then absent the credential's owner has vanished, by a delete or a rename racing the
	// request, rather than never having been created, so the authorization doors deny instead
	// of leaving the request unenforced.
	iamCredential bool
}

// StateManager defines the interface for reading and writing emulator state.
// Implementations may store state in memory (for testing) or SQLite (for
// persistence across runs).
type StateManager interface {
	// Get retrieves the value stored at namespace/key.
	// Returns (nil, nil) if the key does not exist.
	Get(ctx context.Context, namespace, key string) ([]byte, error)

	// Put stores value at namespace/key, creating or overwriting as needed.
	Put(ctx context.Context, namespace, key string, value []byte) error

	// Delete removes namespace/key. No error is returned if the key is absent.
	Delete(ctx context.Context, namespace, key string) error

	// List returns all keys in namespace that share the given prefix, sorted
	// lexicographically.
	//
	// The ordering is part of the contract: a caller may rely on it, and an
	// implementation that returns keys in an arbitrary order — Go map iteration
	// order, say — does not satisfy this interface. Substrate's replay guarantee
	// depends on it, because a listing rendered into a response body, or paged
	// over with a cursor, cannot reproduce byte-for-byte otherwise (#865).
	List(ctx context.Context, namespace, prefix string) ([]string, error)
}

// SnapshotableStateManager extends [StateManager] with the ability to capture
// and restore its entire contents as opaque bytes, and to wipe all state.
type SnapshotableStateManager interface {
	StateManager

	// Snapshot serializes the entire state into opaque bytes.
	Snapshot(ctx context.Context) ([]byte, error)

	// Restore deserializes previously snapshotted bytes back into the manager,
	// replacing all existing state.
	Restore(ctx context.Context, data []byte) error

	// Reset wipes all state, leaving the manager empty.
	Reset(ctx context.Context) error
}

// TimeController provides a controllable clock for deterministic testing and
// time-accelerated simulation.
//
// By replacing the system clock, Substrate produces identical event timestamps
// across replay runs.  When a scale factor greater than 1.0 is set via
// [TimeController.SetScale], the controlled clock advances faster than wall
// time: a scale of 3600 makes one real second equal one simulated hour.
//
// Implementation: the controller stores a (simulated baseline, wall baseline)
// pair.  Now() computes:
//
//	simulated_baseline + (wall_now - wall_baseline) * scale
//
// Calling SetTime or SetScale resets both baselines atomically so the new
// value takes effect immediately without a discontinuous jump.
//
// The first sentence above is true only while the clock is **frozen**, which is
// what [TimeController.Freeze] is for. A baseline that advances with wall time
// means SetTime sets where the clock starts from, not what it reads: two reads of
// Now() after the same SetTime differ by however long the code between them took,
// so a value rendered from the clock is reproducible across runs only to within
// that latency. At second resolution — which is what RFC3339 without fractional
// seconds gives, and what most AWS timestamps are rendered at — that is a
// difference whenever the two reads straddle a second boundary, and identical
// otherwise. [ReplayEngine.replayEvent] freezes for exactly this reason (#1217).
type TimeController struct {
	mu           sync.RWMutex
	simBaseline  time.Time // simulated time at last SetTime/SetScale/Freeze call
	wallBaseline time.Time // real wall time at last SetTime/SetScale/Unfreeze call
	scale        float64
	frozen       bool // when set, Now returns simBaseline and ignores wall time

	// held is set while a [TimeController.Hold] is in force: Now returns heldAt.
	// Unlike frozen it does not touch the baselines, so the clock keeps advancing
	// underneath and a release resumes exactly where an unheld clock would read.
	held   bool
	heldAt time.Time
	// holdSeq identifies the hold in force, so only the release returned with it
	// ends it; see [TimeController.Hold].
	holdSeq uint64
}

// NewTimeController creates a TimeController whose simulated clock starts at t
// with a scale factor of 1.0 (real-time).
func NewTimeController(t time.Time) *TimeController {
	return &TimeController{
		simBaseline:  t,
		wallBaseline: time.Now(),
		scale:        1.0,
	}
}

// Now returns the current controlled time, advanced from the last SetTime or
// SetScale call by (wall elapsed) * scale.
//
// While the clock is frozen it returns the simulated baseline itself, so every
// read between a [TimeController.Freeze] and the matching
// [TimeController.Unfreeze] returns the same instant no matter how long the code
// between them takes.
//
// While a [TimeController.Hold] is in force it returns the instant the hold took.
func (c *TimeController) Now() time.Time {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if c.frozen {
		return c.simBaseline
	}
	if c.held {
		return c.heldAt
	}
	return c.running()
}

// running returns the time an unheld, unfrozen clock reads. The caller holds c.mu.
func (c *TimeController) running() time.Time {
	elapsed := time.Since(c.wallBaseline)
	return c.simBaseline.Add(time.Duration(float64(elapsed) * c.scale))
}

// Hold makes every read of Now return one instant, the one it reads now, until the
// returned release is called. It is how a request observes a single instant on a
// running clock (#1396).
//
// [Server.handleAWSRequest] holds the clock for the duration of each top-level request,
// so every read its handler makes and the timestamp its event is recorded with are the
// same instant. A replay freezes the clock at that recorded timestamp (#1217), so the
// handler reads on replay exactly what it read live, at any resolution. Without the
// hold, the event was stamped after the handler ran, and on a running clock that stamp
// was later than every instant the handler had rendered.
//
// A hold is not a freeze. It leaves the baselines alone, so the clock keeps advancing
// underneath, and a release resumes where an unheld clock would read rather than behind
// it by the held interval. Simulated time is not lost to request latency.
//
// Only the release returned by the hold that took the instant ends it. A Hold called
// while another is in force shares that instant and returns a release that does nothing.
// So overlapping requests cannot chain one hold indefinitely: it lasts as long as the
// request that took it. The precise guarantee is therefore for requests that do not
// overlap. A request that overlaps another reads the other's held instant for part of
// its life and the running clock for the rest, which a replay, re-applying events one
// at a time, cannot reproduce. That matches what replay can promise about overlapping
// requests generally, since their interleaving is not recorded.
//
// On a frozen clock a hold changes nothing: a frozen clock already reads one instant. Calling
// a release more than once is a no-op.
func (c *TimeController) Hold() (release func()) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.frozen || c.held {
		return func() {}
	}
	c.holdSeq++
	seq := c.holdSeq
	c.held = true
	c.heldAt = c.running()
	return func() {
		c.mu.Lock()
		defer c.mu.Unlock()
		if c.held && c.holdSeq == seq {
			c.held = false
		}
	}
}

// SetTime sets the simulated clock to ts.  The scale factor is preserved and
// wall-time tracking restarts from this point, so subsequent Now() calls
// advance from ts.
//
// The frozen state is preserved too, which is the combination a replay wants:
// freeze, then SetTime to the recorded timestamp, and every read of the clock
// returns that timestamp exactly rather than advancing from it.
//
// A [TimeController.Hold] in force is preserved as well: a request already holding the
// clock keeps reading its one instant, and the new time applies from the release.
func (c *TimeController) SetTime(ts time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.simBaseline = ts
	c.wallBaseline = time.Now()
}

// Freeze stops the simulated clock at the instant Now() currently reports, so
// every subsequent read returns that same instant until Unfreeze.  Freezing an
// already-frozen clock changes nothing.
//
// This is the mechanism that makes a value rendered from the clock *exactly*
// reproducible rather than nearly so (#1217). It is a distinct state rather than a
// scale of zero, because the scale is reported over the control plane
// (GET /v1/control/time) and that endpoint refuses to set a scale of zero — so a
// frozen clock reported as scale 0 would be a state a caller could read and not
// restore, and would conflate "stopped for the duration of one replayed event"
// with "running at a factor the API says is invalid".
//
// To stop the clock at a *chosen* instant, call Freeze and then SetTime, in that
// order. The reverse advances the clock by the wall interval between the two calls
// before stopping it, because Freeze stops the clock where it currently reads —
// tens of nanoseconds, which is invisible until something renders the difference.
// [TestServer.FreezeTimeAt] is the ordering written down once.
func (c *TimeController) Freeze() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.frozen {
		return
	}
	// Capture the time the clock currently reads, so freezing is not itself a jump.
	// While held, that is the held instant (#1396), and the hold ends: a frozen clock
	// reads one instant already, and leaving it set would make Unfreeze resume at the
	// held instant instead of from the freeze.
	if c.held {
		c.simBaseline = c.heldAt
		c.held = false
	} else {
		c.simBaseline = c.running()
	}
	c.wallBaseline = time.Now()
	c.frozen = true
}

// Unfreeze resumes advance from the instant the clock was stopped at, at the
// scale it was configured with.  Unfreezing a clock that is not frozen changes
// nothing.
func (c *TimeController) Unfreeze() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.frozen {
		return
	}
	// Restart wall tracking here rather than from the Freeze call, so the interval
	// the clock was stopped for is not paid back in one step.
	c.wallBaseline = time.Now()
	c.frozen = false
}

// Frozen reports whether the simulated clock is stopped.
func (c *TimeController) Frozen() bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.frozen
}

// Scale returns the current time acceleration factor.
func (c *TimeController) Scale() float64 {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.scale
}

// SetScale sets the time acceleration factor.  A scale of 1.0 is real-time;
// 3600.0 makes one real second equal one simulated hour; 86400.0 makes one
// real second equal one simulated day.  The current simulated time is
// captured atomically so there is no jump at the transition.
//
// A frozen clock stays frozen and does not advance: the capture below is skipped,
// because while frozen the simulated baseline already *is* the time the clock
// reads, and advancing it by the wall interval since the freeze would undo the
// freeze in the act of changing the scale.
func (c *TimeController) SetScale(scale float64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.frozen {
		// Capture current simulated time before changing scale.
		elapsed := time.Since(c.wallBaseline)
		c.simBaseline = c.simBaseline.Add(time.Duration(float64(elapsed) * c.scale))
		c.wallBaseline = time.Now()
	}
	c.scale = scale
}

// Logger is the structured logging interface used throughout Substrate.
// Arguments follow the key-value convention used by [log/slog].
type Logger interface {
	// Debug logs a message at debug level.
	Debug(msg string, args ...any)

	// Info logs a message at info level.
	Info(msg string, args ...any)

	// Warn logs a message at warning level.
	Warn(msg string, args ...any)

	// Error logs a message at error level.
	Error(msg string, args ...any)
}

// PluginConfig holds configuration passed to a [Plugin] during initialization.
type PluginConfig struct {
	// State is the state manager the plugin should use for persistence.
	State StateManager

	// Logger is the logger the plugin should use.
	Logger Logger

	// Options holds plugin-specific configuration values.
	Options map[string]any
}

// Plugin is the interface that all AWS service emulation plugins must implement.
type Plugin interface {
	// Name returns the AWS service name handled by this plugin (e.g., "s3").
	Name() string

	// Initialize sets up the plugin with the provided configuration.
	Initialize(ctx context.Context, config PluginConfig) error

	// HandleRequest processes an AWS API request and returns a response.
	HandleRequest(ctx *RequestContext, req *AWSRequest) (*AWSResponse, error)

	// Shutdown releases any resources held by the plugin.
	Shutdown(ctx context.Context) error
}

// ResettablePlugin is an optional capability a [Plugin] may implement when it
// keeps mutable state of its own — a sequence counter, a cache, a random source —
// outside the [StateManager].
//
// It exists because resetting the state manager is not the whole of resetting the
// emulator. A plugin that mints an identifier from a counter on its own struct
// carries that counter across a state reset, so a replay of one recorded stream
// produced different identifiers each time it ran in the same process (#886).
// Follow the [SnapshotableStateManager] pattern: the capability is discovered by
// type assertion, so the plugins that keep everything in the state manager — most
// of them — need no method at all.
type ResettablePlugin interface {
	// ResetForRun returns the plugin's own mutable state to the value it had at the
	// start of a run. It must be safe to call on a plugin that has never handled a
	// request, and safe to call concurrently with request handling.
	ResetForRun(ctx context.Context) error
}

// PluginRegistry routes incoming AWS API requests to the appropriate [Plugin].
type PluginRegistry struct {
	mu      sync.RWMutex
	plugins map[string]Plugin
}

// NewPluginRegistry creates an empty PluginRegistry.
func NewPluginRegistry() *PluginRegistry {
	return &PluginRegistry{plugins: make(map[string]Plugin)}
}

// Register adds p to the registry, keyed by [Plugin.Name].
// Registering two plugins with the same name replaces the first.
func (r *PluginRegistry) Register(p Plugin) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.plugins[p.Name()] = p
}

// RouteRequest dispatches req to the plugin registered for req.Service.
// Returns an [*AWSError] with code "ServiceNotAvailable" and HTTP 501 if no matching
// plugin is registered.
//
// The code, status and message are substrate's own: AWS has no answer for a service
// that does not exist, because such an endpoint does not resolve. 501 is Not
// Implemented, and it is outside the transient statuses both botocore
// (retries/standard.py, 500/502/503/504) and aws-sdk-go-v2 retry, so a client reports
// the refusal at once instead of backing off. The envelope carrying it follows the
// request's own protocol; see unclassifiedErrorProtocol.
//
// An RPC v2 CBOR request to a plugin that speaks JSON only is answered through the bridge in
// rpcv2_json_bridge.go, here rather than in the server so a replay of the recorded CBOR request
// takes the same path (#1733).
func (r *PluginRegistry) RouteRequest(ctx *RequestContext, req *AWSRequest) (*AWSResponse, error) {
	r.mu.RLock()
	p, ok := r.plugins[req.Service]
	r.mu.RUnlock()
	if !ok {
		return nil, &AWSError{
			Code:       "ServiceNotAvailable",
			Message:    "service not emulated: " + req.Service,
			HTTPStatus: 501,
		}
	}
	if rpcv2Bridged(req) {
		return routeRPCV2Bridged(p, ctx, req)
	}
	return p.HandleRequest(ctx, req)
}

// Plugin returns the plugin registered under name, and whether one is registered.
// It is how a caller asks what a registered plugin can do — for instance whether it
// implements [ResettablePlugin] — without routing a request to it.
func (r *PluginRegistry) Plugin(name string) (Plugin, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	p, ok := r.plugins[name]
	return p, ok
}

// ResetPlugins returns every registered [ResettablePlugin] to its start-of-run
// state. A plugin that does not implement [ResettablePlugin] is skipped, which is
// almost all of them: a plugin whose only mutable state lives in the
// [StateManager] is already reset by resetting the state manager.
//
// Every resettable plugin is visited even after one of them fails, and the errors
// are joined. Stopping at the first failure would leave the remaining plugins
// holding the previous run's counters — the exact condition this exists to
// remove — while reporting that a reset had been attempted.
//
// Plugins are visited in sorted name order so that a multi-plugin failure reports
// the same way on every run.
func (r *PluginRegistry) ResetPlugins(ctx context.Context) error {
	// The registry lock is released before any plugin is called: a plugin's reset may
	// re-enter the registry (S3 notifications route through it), and holding the read
	// lock across a callback risks deadlocking against a concurrent Register.
	r.mu.RLock()
	targets := make(map[string]ResettablePlugin, len(r.plugins))
	for name, p := range r.plugins {
		if rp, ok := p.(ResettablePlugin); ok {
			targets[name] = rp
		}
	}
	r.mu.RUnlock()

	names := make([]string, 0, len(targets))
	for name := range targets {
		names = append(names, name)
	}
	sort.Strings(names)

	var errs []error
	for _, name := range names {
		if err := targets[name].ResetForRun(ctx); err != nil {
			errs = append(errs, fmt.Errorf("reset plugin %s: %w", name, err))
		}
	}
	return errors.Join(errs...)
}

// Names returns the sorted list of service names registered in the registry.
func (r *PluginRegistry) Names() []string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	names := make([]string, 0, len(r.plugins))
	for name := range r.plugins {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}
