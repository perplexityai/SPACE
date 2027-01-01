package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math/rand/v2"
	"slices"
	"strconv"
	"strings"
	"time"

	gatewaypb "github.com/perplexityai/SPACE/shim/proto/net/gateway/v1"
	netpb "github.com/perplexityai/SPACE/shim/proto/net/policy/v1"
	pb "github.com/perplexityai/SPACE/shim/proto/sandbox/manager/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// The reference to the network policy a cluster-built Pod expects its sandbox
// to hold. The Pod renderer's constant for it is
// SANDBOX_EXPECTED_NETWORK_POLICY_REF_ANNOTATION in
// crates/l40_api/sandbox/pod/src/lib.rs; a test there checks both name the same
// key.
const sandboxExpectedNetworkPolicyRefAnnotation = "space.pplx.net/expected-network-policy-ref"

// sandbox-manager's trailers on a guarded call's refusal, the same names as
// POLICY_REF_MISMATCH_METADATA, TEMPLATE_POLICY_DEPENDENCY_METADATA and
// GUARDED_POLICY_WRITE_REQUIRED_METADATA in
// crates/l20_domain/sbx/mgr/protocol/src/lib.rs.
const (
	policyRefMismatchTrailer          = "x-space-policy-ref-mismatch"
	templatePolicyDependencyTrailer   = "x-space-template-policy-dependency"
	guardedPolicyWriteRequiredTrailer = "x-space-guarded-policy-write-required"
)

// The longest a guarded Create or Start keeps retrying after a first refusal
// that may clear, and the first and longest wait between two attempts, before jitter.
// Variables so tests can shorten them.
var (
	guardedPolicyRetryBudget  = 30 * time.Second
	guardedPolicyRetryInitial = 100 * time.Millisecond
	guardedPolicyRetryMax     = 2 * time.Second
)

// policyRef is a parsed effective network policy reference, in the form
// EffectiveNetworkPolicyRef in crates/l20_domain/net/common/src/lib.rs
// writes: cluster:<scope>:<owner>:generation:<n>:sha256:<hex>,
// local:<scope>:<owner>:sha256:<hex> or no-identity.
type policyRef struct {
	authority  string // "cluster", "local" or "no-identity"
	scope      string // "template" or "sandbox"
	owner      string
	generation uint64
	sha256     string // lowercase
}

func (r policyRef) String() string {
	switch r.authority {
	case "cluster":
		return fmt.Sprintf("cluster:%s:%s:generation:%d:sha256:%s", r.scope, r.owner, r.generation, r.sha256)
	case "local":
		return fmt.Sprintf("local:%s:%s:sha256:%s", r.scope, r.owner, r.sha256)
	default:
		return "no-identity"
	}
}

// parsePolicyRef parses a reference as sandbox-manager does, so two spellings
// of one digest name the same policy.
func parsePolicyRef(value string) (policyRef, error) {
	if value == "" {
		return policyRef{}, fmt.Errorf("the reference is empty")
	}
	if value == "no-identity" {
		return policyRef{authority: "no-identity"}, nil
	}
	parts := strings.Split(value, ":")
	var ref policyRef
	switch {
	case len(parts) == 7 && parts[0] == "cluster" && parts[3] == "generation" && parts[5] == "sha256":
		// Go is stricter here than Rust's u64 parse, which also accepts a
		// leading "+". Rust never prints that form, so no reference it
		// writes is refused.
		generation, err := strconv.ParseUint(parts[4], 10, 64)
		if err != nil {
			return policyRef{}, fmt.Errorf("the reference's generation is invalid")
		}
		ref = policyRef{authority: "cluster", scope: parts[1], owner: parts[2], generation: generation, sha256: parts[6]}
	case len(parts) == 5 && parts[0] == "local" && parts[3] == "sha256":
		ref = policyRef{authority: "local", scope: parts[1], owner: parts[2], sha256: parts[4]}
	default:
		return policyRef{}, fmt.Errorf("the reference has an invalid format")
	}
	if ref.scope != "template" && ref.scope != "sandbox" {
		return policyRef{}, fmt.Errorf("the reference's scope is invalid")
	}
	if ref.owner == "" {
		return policyRef{}, fmt.Errorf("the reference's owner is empty")
	}
	if len(ref.sha256) != 64 || strings.Trim(ref.sha256, "0123456789abcdefABCDEF") != "" {
		return policyRef{}, fmt.Errorf("the reference's sha256 digest is invalid")
	}
	ref.sha256 = strings.ToLower(ref.sha256)
	return ref, nil
}

// expectedNetworkPolicyRef reads and checks the Pod's reference. It returns
// nil when the Pod carries none. Only a cluster reference owned by the Pod's
// own sandbox or template is meaningful.
func (s *ociSpec) expectedNetworkPolicyRef(sandboxID, template string) (*policyRef, error) {
	raw, ok := s.Annotations[sandboxExpectedNetworkPolicyRefAnnotation]
	if !ok {
		return nil, nil
	}
	ref, err := parsePolicyRef(raw)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", sandboxExpectedNetworkPolicyRefAnnotation, err)
	}
	if ref.authority != "cluster" {
		return nil, fmt.Errorf("%s must name a cluster policy, not %s", sandboxExpectedNetworkPolicyRefAnnotation, ref.authority)
	}
	switch ref.scope {
	case "sandbox":
		if ref.owner != sandboxID {
			return nil, fmt.Errorf("%s names sandbox %q, not the Pod's sandbox %q", sandboxExpectedNetworkPolicyRefAnnotation, ref.owner, sandboxID)
		}
	case "template":
		if ref.owner != template {
			return nil, fmt.Errorf("%s names template %q, not the Pod's template %q", sandboxExpectedNetworkPolicyRefAnnotation, ref.owner, template)
		}
	}
	return &ref, nil
}

// checkColdCreatePolicyRef checks a cold create's reference against the
// policy it sends. Forward rules travel only with a reference, so
// sandbox-manager holds traffic until the gateway enforces them. A reference
// needs the policy body it names, a sandbox-scope one names the body's own
// generation, and a template-scope one uses either the dedicated pooled
// template-policy annotation or generation 0.
func checkColdCreatePolicyRef(spec *ociSpec, ref *policyRef, policy sandboxNetworkPolicyConfig, templatePolicy *netpb.NetworkPolicyV1) error {
	if templatePolicy != nil {
		if spec.Annotations[sandboxPoolSlotIDAnnotation] == "" {
			return fmt.Errorf("%s requires %s", sandboxTemplateNetworkPolicyAnnotation, sandboxPoolSlotIDAnnotation)
		}
		if policy.Policy != nil ||
			strings.TrimSpace(spec.Annotations[sandboxNetworkPolicyGenerationAnnotation]) != "" ||
			strings.TrimSpace(spec.Annotations[sandboxNetworkPolicyAuthorityAnnotation]) != "" {
			return fmt.Errorf("%s cannot be set with %s", sandboxTemplateNetworkPolicyAnnotation, sandboxNetworkPolicyAnnotation)
		}
		if ref == nil || ref.scope != "template" {
			return fmt.Errorf("%s requires a template-scope %s", sandboxTemplateNetworkPolicyAnnotation, sandboxExpectedNetworkPolicyRefAnnotation)
		}
		return nil
	}
	if ref == nil {
		if len(policy.Policy.GetEgressForwardRules()) > 0 {
			return fmt.Errorf("egress.forward_rules require %s", sandboxExpectedNetworkPolicyRefAnnotation)
		}
		return nil
	}
	if policy.Policy == nil {
		return fmt.Errorf("%s requires %s", sandboxExpectedNetworkPolicyRefAnnotation, sandboxNetworkPolicyAnnotation)
	}
	if ref.scope == "sandbox" && ref.generation != policy.Generation {
		return fmt.Errorf("%s names generation %d, not the policy's generation %d", sandboxExpectedNetworkPolicyRefAnnotation, ref.generation, policy.Generation)
	}
	if ref.scope == "template" && policy.Generation != 0 {
		return fmt.Errorf("%s names a template policy, so %s must be 0, not %d", sandboxExpectedNetworkPolicyRefAnnotation, sandboxNetworkPolicyGenerationAnnotation, policy.Generation)
	}
	return nil
}

// The warm-pool slot a pooled Pod was built for. The Pod renderer's constant
// for it is SANDBOX_POOL_SLOT_ID_KEY in crates/l40_api/sandbox/pod/src/lib.rs.
const sandboxPoolSlotIDAnnotation = "space.pplx.net/pool-slot-id"

// The template default network policy JSON carried by a warm-pool slot Pod.
// Keeping it distinct from sandboxNetworkPolicyAnnotation ensures shims that
// predate pooled template inheritance reject the Pod before calling Create.
const sandboxTemplateNetworkPolicyAnnotation = "space.pplx.net/template-network-policy"

func (s *ociSpec) sandboxTemplateNetworkPolicy() (*netpb.NetworkPolicyV1, error) {
	raw, ok := s.Annotations[sandboxTemplateNetworkPolicyAnnotation]
	if !ok || strings.TrimSpace(raw) == "" {
		return nil, nil
	}
	return parseNetworkPolicyJSON(raw)
}

// inheritsTemplatePolicy reports whether the Pod's Create sends its annotated
// policy as the template default its sandbox inherits: a warm-pool slot whose
// reference names its template's policy, carrying either the dedicated
// template-policy annotation or a generation-0 policy annotation.
func (s *ociSpec) inheritsTemplatePolicy(ref *policyRef, policy sandboxNetworkPolicyConfig, templatePolicy *netpb.NetworkPolicyV1) bool {
	if s.Annotations[sandboxPoolSlotIDAnnotation] == "" || ref == nil || ref.scope != "template" {
		return false
	}
	return templatePolicy != nil || (policy.Policy != nil && policy.Generation == 0)
}

// inheritTemplatePolicy moves request's policy to the template default ref
// names, at ref's generation, so the sandbox it creates has no policy of its
// own and follows its template's.
func inheritTemplatePolicy(request *pb.CreateRequest, ref policyRef, templatePolicy *netpb.NetworkPolicyV1) {
	if templatePolicy != nil {
		request.TemplateNetworkPolicy = templatePolicy
		request.TemplateNetworkPolicyAuthority = netpb.PolicyAuthority_POLICY_AUTHORITY_CLUSTER
	} else {
		request.TemplateNetworkPolicy = request.NetworkPolicy
		request.TemplateNetworkPolicyAuthority = request.NetworkPolicyAuthority
	}
	request.TemplateNetworkPolicyGeneration = ref.generation
	request.NetworkPolicy = nil
	request.NetworkPolicyGeneration = 0
	request.NetworkPolicyAuthority = netpb.PolicyAuthority_POLICY_AUTHORITY_UNSPECIFIED
}

// acceptedPolicyMatches reports whether sandbox-manager's answer accepted
// names the policy the Pod expects, or a later cluster write of it. It
// compares parsed fields and never recomputes a digest. seedForm allows the
// generation-0 sandbox policy an inheriting cold create seeds from the body
// a template reference names: the same digest, so the same body.
func acceptedPolicyMatches(expected policyRef, accepted policyRef, sandboxID string, seedForm bool) bool {
	if accepted == expected {
		return true
	}
	if accepted.authority == "cluster" && expected.authority == "cluster" &&
		accepted.scope == expected.scope && accepted.owner == expected.owner &&
		accepted.generation > expected.generation {
		return true
	}
	return seedForm && expected.authority == "cluster" && expected.scope == "template" &&
		accepted == policyRef{authority: "cluster", scope: "sandbox", owner: sandboxID, generation: 0, sha256: expected.sha256}
}

// guardedAnswer is what a guarded call's refusal asks of the shim.
type guardedAnswer int

const (
	// Return the refusal unchanged, as an unguarded call does.
	guardedAnswerFinal guardedAnswer = iota
	// The row holds another policy, possibly one a delivery will replace.
	guardedAnswerMismatch
	// The template's default couldn't be read, and this call wrote nothing:
	// Create reads it before committing, and after committing only to
	// acknowledge a reused row that holds no policy of its own. A failed
	// acknowledgement of a row this Create wrote carries no marker.
	guardedAnswerDependency
	// A cluster policy write needs a reference; terminal.
	guardedAnswerWriteRequired
)

func markedTrue(trailer metadata.MD, key string) bool {
	return slices.Contains(trailer.Get(key), "true")
}

// guardedRefusalMarked reports whether trailer marks a refusal the guarded
// loop classifies.
func guardedRefusalMarked(trailer metadata.MD) bool {
	return markedTrue(trailer, policyRefMismatchTrailer) ||
		markedTrue(trailer, guardedPolicyWriteRequiredTrailer) ||
		markedTrue(trailer, templatePolicyDependencyTrailer)
}

func classifyGuardedRefusal(err error, trailer metadata.MD) guardedAnswer {
	code := status.Code(err)
	switch {
	case code == codes.FailedPrecondition && markedTrue(trailer, policyRefMismatchTrailer):
		return guardedAnswerMismatch
	case code == codes.FailedPrecondition && markedTrue(trailer, guardedPolicyWriteRequiredTrailer):
		return guardedAnswerWriteRequired
	case markedTrue(trailer, templatePolicyDependencyTrailer):
		switch code {
		case codes.Internal, codes.DeadlineExceeded, codes.Unavailable, codes.Aborted:
			return guardedAnswerDependency
		}
	}
	return guardedAnswerFinal
}

// errGuardedRetry carries a refusal the guarded loop may retry, and the
// message to answer with once the budget runs out.
type errGuardedRetry struct {
	err     error
	message string
}

func (e *errGuardedRetry) Error() string { return e.err.Error() }

func (e *errGuardedRetry) final() error {
	return status.Errorf(status.Code(e.err), "%s: %s", e.message, status.Convert(e.err).Message())
}

// retryGuardedPolicy makes attempt, and makes it again while it answers
// errGuardedRetry: after 100 ms, then twice as long each time up to 2 s,
// each plus jitter, while guardedPolicyRetryBudget lasts from the first
// refusal and ctx hasn't ended. The budget starts once, so a first attempt
// that restores a snapshot doesn't use it up. No attempt starts once the
// budget or ctx has ended. Each attempt keeps ctx's own deadline for its
// calls. After the first refusal, the waits between calls inside an attempt
// (for an unreadable activation seal, or a stopped restart's admission) end
// with the budget, so the longest the loop runs is the first attempt, the
// budget and one call already in flight, never past ctx. Past the budget it
// answers the last refusal's message.
func retryGuardedPolicy(ctx context.Context, attempt func(context.Context) error) error {
	var budget context.Context
	attemptCtx := ctx
	delay := guardedPolicyRetryInitial
	for {
		err := attempt(attemptCtx)
		retry, ok := err.(*errGuardedRetry)
		if !ok {
			return err
		}
		if budget == nil {
			deadline := time.Now().Add(guardedPolicyRetryBudget)
			var cancel context.CancelFunc
			budget, cancel = context.WithDeadline(ctx, deadline)
			defer cancel()
			attemptCtx = context.WithValue(ctx, guardedBudgetDeadline{}, deadline)
		}
		wait := delay + time.Duration(rand.Int64N(int64(delay/2)+1))
		if sleepContext(budget, wait) != nil || budget.Err() != nil {
			return retry.final()
		}
		delay = min(2*delay, guardedPolicyRetryMax)
	}
}

// guardedBudgetDeadline keys the end of the guarded retry budget in an
// attempt's context.
type guardedBudgetDeadline struct{}

// guardedAttemptWait caps wait, a wait between calls inside one attempt, at
// what remains of the guarded retry budget, when ctx is a retry's. The first
// attempt runs before the budget starts and keeps wait. The calls themselves
// keep ctx's deadline.
func guardedAttemptWait(ctx context.Context, wait time.Duration) time.Duration {
	if deadline, ok := ctx.Value(guardedBudgetDeadline{}).(time.Time); ok {
		return min(wait, time.Until(deadline))
	}
	return wait
}

// refusalAnswer turns a guarded call's refusal into the loop's answer: a
// retry for a mismatch or a dependency, a terminal error with its own message
// for a missing reference, and the refusal itself otherwise. mismatch is the
// message a mismatch ends with.
func refusalAnswer(err error, trailer metadata.MD, ref policyRef, mismatch string) error {
	switch classifyGuardedRefusal(err, trailer) {
	case guardedAnswerMismatch:
		return &errGuardedRetry{err: err, message: mismatch}
	case guardedAnswerDependency:
		return &errGuardedRetry{err: err, message: fmt.Sprintf("the template's default network policy for expected policy reference %s couldn't be read", ref)}
	case guardedAnswerWriteRequired:
		return status.Errorf(status.Code(err), "sandbox-manager requires an expected network policy reference for this cluster policy write: %s", status.Convert(err).Message())
	}
	return err
}

// guardedCreate sends a cold create's Create with the Pod's reference, and
// checks the answer. A row this request created and that answers no
// acknowledgement, or another policy, is deleted before any Wake. A reused row
// is never deleted: the shim can't tell its own lost answer from a row an
// earlier Pod left, whose disk may hold data.
func guardedCreate(ctx context.Context, spec *ociSpec, client pb.SandboxManagerClient, request *pb.CreateRequest, ref policyRef, execution *podExecution) (*pb.CreateResponse, error) {
	request.ExpectedPolicyRef = spec.Annotations[sandboxExpectedNetworkPolicyRefAnnotation]
	seedForm := request.NetworkPolicy != nil && request.NetworkPolicyGeneration == 0 &&
		request.NetworkPolicyAuthority == netpb.PolicyAuthority_POLICY_AUTHORITY_CLUSTER
	var answer *pb.CreateResponse
	err := retryGuardedPolicy(ctx, func(ctx context.Context) error {
		var trailer metadata.MD
		response, err := spec.createSandbox(ctx, client.GuardedCreate, request, grpc.Trailer(&trailer))
		if status.Code(err) == codes.Unimplemented {
			return unservedGuardedCall("GuardedCreate", ref, err)
		}
		if err != nil {
			return refusalAnswer(err, trailer, ref, fmt.Sprintf("the existing sandbox holds another network policy than expected policy reference %s", ref))
		}
		sandboxID := response.GetSandboxId()
		acceptedRaw := response.GetAcceptedPolicyRef()
		var failure string
		if acceptedRaw == "" {
			failure = fmt.Sprintf("sandbox-manager didn't acknowledge expected network policy reference %s", ref)
		} else if accepted, parseErr := parsePolicyRef(acceptedRaw); parseErr != nil || !acceptedPolicyMatches(ref, accepted, sandboxID, seedForm) {
			failure = fmt.Sprintf("sandbox %s answered network policy %q, not expected policy reference %s", sandboxID, acceptedRaw, ref)
		}
		switch {
		case failure == "":
			answer = response
			return nil
		case response.GetReusedExisting() && acceptedRaw != "":
			return &errGuardedRetry{err: status.Error(codes.FailedPrecondition, failure), message: "the reused sandbox's answered network policy isn't the Pod's reference"}
		case response.GetReusedExisting():
			return status.Error(codes.FailedPrecondition, failure)
		}
		if err := deleteCreatedSandbox(client, sandboxID, "an unconfirmed network policy", execution); err != nil {
			failure += fmt.Sprintf("; the created sandbox may remain: its cleanup Delete failed: %v", err)
		} else {
			failure += "; the created sandbox's deletion was requested"
		}
		return status.Error(codes.FailedPrecondition, failure)
	})
	return answer, err
}

// deleteCreatedSandbox deletes a sandbox this Create created, never one it
// reused, and returns the Delete's error. An annotated Pod's execution is
// deleted with DeleteExecution (deleteCreatedExecution).
func deleteCreatedSandbox(client pb.SandboxManagerClient, sandboxID, stage string, execution *podExecution) error {
	var err error
	if execution != nil {
		err = deleteCreatedExecution(client, sandboxID, execution)
	} else {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_, err = client.Delete(cleanupCtx, &pb.DeleteRequest{SandboxId: sandboxID})
	}
	if err != nil {
		logShim("Create: cleanup after %s failed for sandbox %s: %v", stage, sandboxID, err)
	}
	return err
}

// checkReusedRowExecution reads a row GuardedCreate reused for an annotated
// Pod's execution before Wake is sent. A row on this Pod's UID, degraded or
// not, goes on to Wake, as do a row that isn't live and a row State no longer
// has. Any other degraded read, or a read that fails, is read again. A live
// row (rowLive) that names another pod UID, or none, fails with
// FailedPrecondition, and Wake isn't sent. A row still STOPPING or
// SUSPENDING, or STOPPED or SUSPENDED with a live process, under another pod
// UID is read again until it settles. The reads last as long
// as guardedPolicyRetryBudget, after which the call fails with
// FailedPrecondition, naming the last read. When ctx itself is cancelled or
// expires first, the call fails with ctx's own code.
func checkReusedRowExecution(ctx context.Context, client pb.SandboxManagerClient, sandboxID string, execution *podExecution) error {
	readCtx, cancel := context.WithTimeout(ctx, guardedPolicyRetryBudget)
	defer cancel()
	last := "unread"
	for {
		resp, err := sandboxStateWithRetry(readCtx, client, sandboxID)
		switch {
		case status.Code(err) == codes.NotFound:
			return nil
		case err != nil:
			last = fmt.Sprintf("unread (%v)", err)
		default:
			sandbox := firstSandboxState(resp)
			if sandbox == nil || sandbox.GetPodUid() == execution.podUID {
				return nil
			}
			if sandbox.GetStateDegraded() {
				last = sandbox.GetLifecycle().String() + " read degraded"
				break
			}
			lifecycle, err := observedSandboxLifecycle(sandbox)
			if err != nil {
				return err
			}
			last = lifecycle.String()
			switch {
			case !rowLive(sandbox, lifecycle):
				return nil
			case rowSettling(lifecycle):
				last += " for pod UID " + sandbox.GetPodUid()
			case sandbox.GetPodUid() == "":
				return status.Errorf(codes.FailedPrecondition, "reused sandbox %s is %s and names no pod UID; Wake wasn't sent", sandboxID, last)
			default:
				return status.Errorf(codes.FailedPrecondition, "reused sandbox %s is %s for pod UID %s, not %s; Wake wasn't sent", sandboxID, last, sandbox.GetPodUid(), execution.podUID)
			}
		}
		if err := sleepContext(readCtx, sandboxStateRetryDelay); err != nil {
			code := codes.FailedPrecondition
			if ctx.Err() != nil {
				code = status.FromContextError(ctx.Err()).Code()
			}
			return status.Errorf(code, "reused sandbox %s is %s; Wake wasn't sent", sandboxID, last)
		}
	}
}

// rowLive reports a row whose runtime is running or activating: State names
// a live process or a PID, or the lifecycle is any other than CREATED,
// STOPPED, SUSPENDED or FAILED.
func rowLive(sandbox *pb.SandboxInfo, lifecycle pb.SandboxLifecycleState) bool {
	if sandbox.GetRuntimeAlive() || sandbox.GetPid() != 0 {
		return true
	}
	return !isLifecycle(lifecycle,
		pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_CREATED,
		pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_STOPPED,
		pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_SUSPENDED,
		pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_FAILED)
}

// rowSettling reports a live row on its way to STOPPED or SUSPENDED: STOPPING
// or SUSPENDING, or already STOPPED or SUSPENDED while its process exits.
func rowSettling(lifecycle pb.SandboxLifecycleState) bool {
	return isLifecycle(lifecycle,
		pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_STOPPING,
		pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_SUSPENDING,
		pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_STOPPED,
		pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_SUSPENDED)
}

// errStartUnconfirmed is a Start that succeeded without confirming the Pod's
// policy. The sandbox may run.
type errStartUnconfirmed struct {
	err error
	// The execution the Start asked for and the one its answer names.
	launched launchedExecution
}

func (e *errStartUnconfirmed) Error() string              { return e.err.Error() }
func (e *errStartUnconfirmed) GRPCStatus() *status.Status { return status.Convert(e.err) }

// guardedStart sends a Start with the Pod's reference through call, which
// passes the trailer option on, and checks the answer. Start already compared
// the row's policy, so an answer that doesn't confirm it isn't retried.
//
// With execution set, the answer's route identity is compared first: an
// answer that doesn't name execution's pod UID and execution generation
// (answeredOther) fails with FailedPrecondition, before the policy checks,
// and nothing is stopped, suspended or deleted. A stopped materialization,
// which launches nothing and answers with no route identity, passes nil.
func guardedStart(ctx context.Context, spec *ociSpec, request *pb.StartRequest, ref policyRef, execution *podExecution, call func(context.Context, ...grpc.CallOption) (*pb.StartResponse, error)) (*pb.StartResponse, error) {
	request.ExpectedPolicyRef = spec.Annotations[sandboxExpectedNetworkPolicyRefAnnotation]
	var answer *pb.StartResponse
	err := retryGuardedPolicy(ctx, func(ctx context.Context) error {
		var trailer metadata.MD
		response, err := call(ctx, grpc.Trailer(&trailer))
		if status.Code(err) == codes.Unimplemented {
			return unservedGuardedCall("GuardedStart", ref, err)
		}
		if err != nil {
			return refusalAnswer(err, trailer, ref, fmt.Sprintf("the node's network policy for sandbox %s didn't reach expected policy reference %s", request.GetSandboxId(), ref))
		}
		if execution != nil {
			if other := execution.answeredOther(response.GetRouteIdentity()); other != "" {
				return status.Errorf(codes.FailedPrecondition, "sandbox-manager Start of sandbox %s answered %s; nothing was stopped, suspended or deleted", request.GetSandboxId(), other)
			}
		}
		answer = response
		acceptedRaw := response.GetAcceptedPolicyRef()
		if acceptedRaw == "" {
			return &errStartUnconfirmed{status.Errorf(codes.FailedPrecondition, "sandbox-manager Start didn't acknowledge expected network policy reference %s", ref), launchedExecution{request.GetRouteIdentity(), response.GetRouteIdentity()}}
		}
		if accepted, parseErr := parsePolicyRef(acceptedRaw); parseErr != nil || !acceptedPolicyMatches(ref, accepted, request.GetSandboxId(), true) {
			return &errStartUnconfirmed{status.Errorf(codes.FailedPrecondition, "sandbox-manager Start answered network policy %q, not expected policy reference %s", acceptedRaw, ref), launchedExecution{request.GetRouteIdentity(), response.GetRouteIdentity()}}
		}
		return nil
	})
	return answer, err
}

// launchedExecution is the execution a Start asked for (sent) and the one
// its answer names (answered). An answer can name another execution than the
// request: a Start that reattaches to a started sandbox answers with that
// sandbox's identity, and one sent without an activation attempt is answered
// with a provisional attempt that a later Wake may replace.
type launchedExecution struct {
	sent, answered *gatewaypb.SpaceApiRouteIdentity
}

// unconfirmedStartTeardownTimeout bounds the teardown after an unconfirmed
// Start. It runs detached from the Create's context.
const unconfirmedStartTeardownTimeout = 30 * time.Second

// tearDownUnconfirmedStart tears down a launching Start whose policy wasn't
// confirmed, never with a Delete, which would discard the sandbox's disk: the
// generation suspend for a durable-teardown Pod, otherwise a single Stop.
// launched is the execution the Start asked for and the one it answered for.
// It returns what finished, or an error when the sandbox may still be
// running. For the generation suspend, what finished is sandbox-manager's
// answer: this execution suspended durably, a delete committed for it or a
// newer one, or this execution no longer holding the sandbox (a newer
// execution or another Pod holds it, or it was retired), which says nothing
// about a runtime having stopped.
func tearDownUnconfirmedStart(ctx context.Context, client pb.SandboxManagerClient, t *task, sandboxID string, launched launchedExecution) (string, error) {
	identity := t.teardownIdentity()
	identity.sandboxID = sandboxID
	teardownCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), unconfirmedStartTeardownTimeout)
	defer cancel()
	var done string
	var err error
	if identity.generationTeardown {
		// The suspend names this execution's generation, which sbx-manager
		// answers as superseded once a newer execution holds the sandbox,
		// so a repeat never reaches another execution.
		var release generationRelease
		err = retryTransientTeardown(teardownCtx, func() error {
			var releaseErr error
			release, releaseErr = generationTeardownRelease(teardownCtx, client, identity)
			return releaseErr
		})
		done = release.done()
	} else {
		done, err = stopUnconfirmedLegacyStart(teardownCtx, client, sandboxID, launched, t.execution)
	}
	if err != nil {
		logShim("Create: teardown after an unconfirmed Start failed for sandbox %s (%s): %v", sandboxID, identity.logContext(), err)
	}
	return done, err
}

// retryTransientTeardown repeats teardown while it fails with Unavailable,
// DeadlineExceeded or Aborted and ctx lasts, backing off as the guarded calls
// do.
func retryTransientTeardown(ctx context.Context, teardown func() error) error {
	delay := guardedPolicyRetryInitial
	for {
		err := teardown()
		switch status.Code(err) {
		case codes.Unavailable, codes.DeadlineExceeded, codes.Aborted:
		default:
			return err
		}
		if ctx.Err() != nil || sleepContext(ctx, delay) != nil {
			return err
		}
		delay = min(2*delay, guardedPolicyRetryMax)
	}
}

// What stopUnconfirmedLegacyStart reports as finished.
const (
	legacyStopDone           = "the sandbox was stopped"
	legacyStopFoundNoRuntime = "sandbox-manager found no running runtime"
	legacyStopRowGone        = "sandbox-manager no longer has the sandbox"
)

// stopUnconfirmedLegacyStart stops a legacy Pod's unconfirmed launch with a
// StopExecution naming execution, and waits, until ctx ends, for the row to
// show it stopped, and returns what finished. It returns
// legacyStopFoundNoRuntime once StopExecution answers OK with no IDs: no
// registered runtime was running and, where a row exists, no activation,
// rollback or recovery held it when sandbox-manager decided; with no row, the
// row was read at selection, before the liveness read. It compared nothing.
// It returns legacyStopRowGone once State finds no row. It returns
// legacyStopDone once the row is STOPPED or SUSPENDED with
// no cleanup owning it, no live process and a full (not degraded) read. The
// Pod's own Kill and Delete keep their teardown.
//
// sandbox-manager admits StopExecution only while the row holds this
// execution. The Stop is non-blocking, so an OK with the sandbox's ID only
// admits it, and the row is read until it settles. While the row is RESTORING
// (a non-blocking checkpoint Start answers before the restore finishes),
// SUSPENDING, STOPPING, DELETING, or owned by a cleanup, nothing is sent. A
// suspend that rolls back to a live state gets the StopExecution then, if
// none was sent.
//
// A StopExecution refused before admission with Unavailable or Aborted
// (stopRefusalClears) is sent again after a State read that still holds this
// execution. Any other refusal marked as not admitted, followed by a row that
// holds this execution STARTING or STARTED, fails at once: the Start may
// still be running. An error without the marker may have been admitted, so
// it's never sent again, and only State is read after it. Unimplemented or
// PermissionDenied fails at once too: nothing ran.
//
// Before the call, otherExecution compares the execution the Start asked for
// with its answer and the row, and a row held by another execution isn't
// stopped. A degraded read that lacks a field the Start sent is read again
// instead.
func stopUnconfirmedLegacyStart(ctx context.Context, client pb.SandboxManagerClient, sandboxID string, launched launchedExecution, execution *podExecution) (string, error) {
	// stopSent: a StopExecution that may have been admitted, or that is
	// never sent again, was sent. resend: the last one was refused before
	// admission with a code that can clear. notAdmitted: it was refused
	// before admission with any other code.
	stopSent, resend, notAdmitted := false, false, false
	var stopErr error
	last := "unread"
	for {
		resp, err := sandboxStateWithRetry(ctx, client, sandboxID)
		switch {
		case status.Code(err) == codes.NotFound:
			return legacyStopRowGone, nil
		case err != nil:
			last = fmt.Sprintf("unread (%v)", err)
		default:
			sandbox := firstSandboxState(resp)
			if sandbox == nil {
				return legacyStopRowGone, nil
			}
			lifecycle, err := observedSandboxLifecycle(sandbox)
			if err != nil {
				return "", err
			}
			owned, err := cleanupOwned(sandbox, lifecycle)
			if err != nil {
				return "", err
			}
			settled := lifecycle == pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_STOPPED ||
				lifecycle == pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_SUSPENDED
			// A missing PID alone doesn't show the VM is gone: finishing a
			// cleanup to STOPPED clears the row's PID while the process may
			// still be exiting. State's runtime_alive reports the process
			// (from the runtime monitor, or the live-process check once a
			// Stop has dropped the sandbox from that monitor), State names a
			// PID only while the process is alive, and a degraded read can
			// omit both. Any of the three keeps the row from counting as stopped.
			running := sandbox.GetRuntimeAlive() || sandbox.GetPid() != 0
			live := running || sandbox.GetStateDegraded()
			last = lifecycle.String()
			switch {
			case owned:
				last += " under a cleanup"
			case settled && running:
				last += " with a live process"
			case sandbox.GetStateDegraded():
				last += " read degraded"
			}
			if notAdmitted && !owned && startMayRun(sandbox, execution) {
				return "", status.Errorf(codes.FailedPrecondition, "sandbox %s is %s for this execution, and its StopExecution wasn't admitted: %v; the Start may still be running", sandboxID, last, stopErr)
			}
			switch {
			case !owned && settled && !live:
				return legacyStopDone, nil
			case owned, stopSent, settled,
				lifecycle == pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_RESTORING,
				lifecycle == pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_SUSPENDING,
				lifecycle == pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_STOPPING,
				lifecycle == pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_DELETING:
			default:
				if sandbox.GetStateDegraded() && lacksSentExecution(sandbox, launched.sent) {
					// A degraded read can omit the row's execution; with a
					// field the request sent missing, nothing could be
					// compared, so read again.
					last += " without its execution"
					break
				}
				if other := otherExecution(sandbox, launched); other != "" {
					return "", status.Errorf(codes.FailedPrecondition, "sandbox %s now holds another execution (%s); it wasn't stopped", sandboxID, other)
				}
				if resend && !execution.holds(sandbox) {
					// Sent again only after a read that holds this
					// execution.
					last += " without this execution"
					break
				}
				var trailer metadata.MD
				var stopResp *pb.StopResponse
				stopResp, stopErr = client.StopExecution(ctx, &pb.StopExecutionRequest{SandboxId: sandboxID, ExpectedExecution: execution.identity()}, grpc.Trailer(&trailer))
				resend = false
				switch {
				case guardedMethodUnserved(stopErr):
					return "", status.Errorf(status.Code(stopErr), "sandbox %s is %s; sandbox-manager didn't run its StopExecution: %v", sandboxID, last, stopErr)
				case stopErr == nil && len(stopResp.GetStoppedIds()) == 0:
					// No registered runtime was running and, where a row
					// exists, no activation, rollback or recovery held it when
					// sandbox-manager decided. It compared nothing.
					return legacyStopFoundNoRuntime, nil
				case stopErr != nil && stopNotAdmitted(trailer) && stopRefusalClears(stopErr):
					resend = true
				case stopErr != nil && stopNotAdmitted(trailer):
					stopSent, notAdmitted = true, true
					if startMayRun(sandbox, execution) {
						return "", status.Errorf(codes.FailedPrecondition, "sandbox %s is %s for this execution, and its StopExecution wasn't admitted: %v; the Start may still be running", sandboxID, last, stopErr)
					}
				default:
					stopSent = true
				}
			}
		}
		if err := sleepContext(ctx, sandboxStateRetryDelay); err != nil {
			message := fmt.Sprintf("sandbox %s is %s", sandboxID, last)
			switch {
			case resend:
				message += fmt.Sprintf("; its StopExecution wasn't admitted: %v", stopErr)
			case notAdmitted:
				message += fmt.Sprintf("; its StopExecution wasn't admitted and wasn't sent again: %v", stopErr)
			case stopSent && stopErr != nil:
				message += fmt.Sprintf(" after its StopExecution answered %v; it wasn't sent again", stopErr)
			case stopSent:
				message += " after its StopExecution was admitted"
			default:
				message += "; no StopExecution was sent"
			}
			return "", status.Error(codes.DeadlineExceeded, message)
		}
	}
}

// stopNotAdmitted reports whether a Stop's trailer marks it as not admitted,
// with the markers stopRefused reads.
func stopNotAdmitted(trailer metadata.MD) bool {
	return slices.Contains(trailer.Get(stopNotAdmittedTrailer), "true") ||
		slices.Contains(trailer.Get(retryOnSuccessorTrailer), "true")
}

// stopRefusalClears reports whether a StopExecution refused before admission
// may be admitted when sent again. sandbox-manager refuses with Unavailable
// while its cleanup admission or storage is closing, an activation, its
// rollback or a quarantine recovery holds the row, or a restart drains, and
// with Aborted when the row moved under the admission's comparison. Its other
// refusals (permission, argument, precondition, internal) don't clear on
// their own.
func stopRefusalClears(err error) bool {
	switch status.Code(err) {
	case codes.Unavailable, codes.Aborted:
		return true
	default:
		return false
	}
}

// lacksSentExecution reports whether the row is missing a pod UID, execution
// generation or activation attempt that the Start request sent.
func lacksSentExecution(sandbox *pb.SandboxInfo, sent *gatewaypb.SpaceApiRouteIdentity) bool {
	return sent.GetPodUid() != "" && sandbox.GetPodUid() == "" ||
		sent.GetExecutionGeneration() > 0 && sandbox.GetExecutionGeneration() <= 0 ||
		sent.GetActivationAttemptId() != "" && sandbox.GetActivationAttemptId() == ""
}

// otherExecution names the first execution field that shows the row, or the
// Start's answer, isn't the execution the Start asked for, or returns "".
//
// The pod UID and the execution generation the Start sent are compared with
// the answer's and the row's; the answer's value stands in only for a field
// the request left out. The activation attempt is compared only when the
// request sent one, and not when the pod UID and the execution generation
// are both known on each side and match: an attempt the request left out is
// answered with a provisional one that a later Wake may replace on the same
// VM.
func otherExecution(sandbox *pb.SandboxInfo, launched launchedExecution) string {
	sent, answered := launched.sent, launched.answered
	podUID := sent.GetPodUid()
	if podUID == "" {
		podUID = answered.GetPodUid()
	} else if got := answered.GetPodUid(); got != "" && got != podUID {
		return fmt.Sprintf("the Start answered for pod UID %s, not %s", got, podUID)
	}
	if got := sandbox.GetPodUid(); podUID != "" && got != "" && got != podUID {
		return fmt.Sprintf("pod UID %s, not %s", got, podUID)
	}
	generation := sent.GetExecutionGeneration()
	if generation <= 0 {
		generation = answered.GetExecutionGeneration()
	} else if got := answered.GetExecutionGeneration(); got > 0 && got != generation {
		return fmt.Sprintf("the Start answered for execution generation %d, not %d", got, generation)
	}
	if got := sandbox.GetExecutionGeneration(); generation > 0 && got > 0 && got != generation {
		return fmt.Sprintf("execution generation %d, not %d", got, generation)
	}
	if podUID != "" && sandbox.GetPodUid() != "" && generation > 0 && sandbox.GetExecutionGeneration() > 0 {
		return ""
	}
	attempt := sent.GetActivationAttemptId()
	if attempt == "" {
		return ""
	}
	if got := answered.GetActivationAttemptId(); got != "" && got != attempt {
		return fmt.Sprintf("the Start answered for activation attempt %s, not %s", got, attempt)
	}
	if got := sandbox.GetActivationAttemptId(); got != "" && got != attempt {
		return fmt.Sprintf("activation attempt %s, not %s", got, attempt)
	}
	return ""
}

// unconfirmedStartError adds the teardown's outcome to an unconfirmed
// Start's error, keeping its code.
func unconfirmedStartError(err error, done string, teardown error) error {
	if teardown != nil {
		return status.Errorf(status.Code(err), "%s; the sandbox may still be running: its teardown didn't finish: %v", status.Convert(err).Message(), teardown)
	}
	return status.Errorf(status.Code(err), "%s; %s", status.Convert(err).Message(), done)
}

// The capabilities --print-capabilities names. guarded_policy_delivery: the
// shim sends a Pod's expected policy reference on Create and Start.
// egress_forward_rules_v2: it delivers forward rules through guarded calls
// only, and for an annotated Pod it wakes with GuardedWake and names kubelet's
// pod UID when it prepares a teardown.
var shimCapabilities = []string{"guarded_policy_delivery", "egress_forward_rules_v2"}

// printCapabilities writes the shim's capabilities as one JSON line and
// reports true when args, the arguments after the program name, are exactly
// --print-capabilities, with the write's error. Any other arguments go to the
// shim unchanged.
func printCapabilities(args []string, w io.Writer) (bool, error) {
	if len(args) != 1 || args[0] != "--print-capabilities" {
		return false, nil
	}
	line, err := json.Marshal(map[string][]string{"capabilities": shimCapabilities})
	if err != nil {
		return true, err
	}
	_, err = fmt.Fprintf(w, "%s\n", line)
	return true, err
}
