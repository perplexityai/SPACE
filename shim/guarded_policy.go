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

	netpb "github.com/perplexityai/SPACE/shim/proto/net/policy/v1"
	pb "github.com/perplexityai/SPACE/shim/proto/sandbox/manager/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// The reference to the network policy a cluster-built Pod expects its sandbox
// to hold. No Pod renderer sets it yet.
const sandboxExpectedNetworkPolicyRefAnnotation = "space.pplx.net/expected-network-policy-ref"

// The health service a sandbox-manager serves when it checks an expected
// policy reference on Create and Start and answers the policy it accepted,
// the same name as GUARDED_POLICY_DELIVERY_HEALTH_SERVICE in
// crates/l20_domain/sbx/mgr/protocol/src/lib.rs.
const guardedPolicyDeliveryCapability = "space.sandbox-manager.capability.guarded-policy-delivery.v1"

// sandbox-manager's trailers on a guarded call's refusal, the same names as
// POLICY_REF_MISMATCH_METADATA, TEMPLATE_POLICY_DEPENDENCY_METADATA and
// GUARDED_POLICY_WRITE_REQUIRED_METADATA in
// crates/l20_domain/sbx/mgr/protocol/src/lib.rs.
const (
	policyRefMismatchTrailer          = "x-space-policy-ref-mismatch"
	templatePolicyDependencyTrailer   = "x-space-template-policy-dependency"
	guardedPolicyWriteRequiredTrailer = "x-space-guarded-policy-write-required"
)

// The longest a guarded Create or Start keeps retrying a refusal that may
// clear, and the first and longest wait between two attempts, before jitter.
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
// needs the policy body it names, and a sandbox-scope one names the body's own
// generation.
func checkColdCreatePolicyRef(ref *policyRef, policy sandboxNetworkPolicyConfig) error {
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
	return nil
}

// requireGuardedPolicyDeliverySupport probes the connection the guarded call
// uses. An older sandbox-manager would drop the reference and launch under
// whatever policy its row holds.
func requireGuardedPolicyDeliverySupport(ctx context.Context, connection io.Closer) error {
	return requireSandboxManagerCapability(ctx, connection, guardedPolicyDeliveryCapability, "expected network policy references")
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
	// The template's default couldn't be read; nothing was written.
	guardedAnswerDependency
	// A cluster policy write needs a reference; terminal.
	guardedAnswerWriteRequired
)

func markedTrue(trailer metadata.MD, key string) bool {
	return slices.Contains(trailer.Get(key), "true")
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
// attempt and ctx hasn't ended. No attempt starts once either has. Each
// attempt keeps ctx's own deadline and may wait inside itself as before (for
// an unreadable activation seal, or a stopped restart's admission), so the
// longest the loop runs is the budget plus one attempt's own wait, never past
// ctx. Past the budget it answers the last refusal's message.
func retryGuardedPolicy(ctx context.Context, attempt func(context.Context) error) error {
	budget, cancel := context.WithTimeout(ctx, guardedPolicyRetryBudget)
	defer cancel()
	delay := guardedPolicyRetryInitial
	for {
		err := attempt(ctx)
		retry, ok := err.(*errGuardedRetry)
		if !ok {
			return err
		}
		wait := delay + time.Duration(rand.Int64N(int64(delay/2)+1))
		if sleepContext(budget, wait) != nil || budget.Err() != nil {
			return retry.final()
		}
		delay = min(2*delay, guardedPolicyRetryMax)
	}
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
func guardedCreate(ctx context.Context, spec *ociSpec, client pb.SandboxManagerClient, request *pb.CreateRequest, ref policyRef) (*pb.CreateResponse, error) {
	request.ExpectedPolicyRef = spec.Annotations[sandboxExpectedNetworkPolicyRefAnnotation]
	seedForm := request.NetworkPolicy != nil && request.NetworkPolicyGeneration == 0 &&
		request.NetworkPolicyAuthority == netpb.PolicyAuthority_POLICY_AUTHORITY_CLUSTER
	var answer *pb.CreateResponse
	err := retryGuardedPolicy(ctx, func(ctx context.Context) error {
		var trailer metadata.MD
		response, err := spec.createSandbox(ctx, client, request, grpc.Trailer(&trailer))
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
		deleteCreatedSandbox(client, sandboxID, "an unconfirmed network policy")
		return status.Error(codes.FailedPrecondition, failure)
	})
	return answer, err
}

// deleteCreatedSandbox deletes a sandbox this Create created, never one it
// reused.
func deleteCreatedSandbox(client pb.SandboxManagerClient, sandboxID, stage string) {
	cleanupCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := client.Delete(cleanupCtx, &pb.DeleteRequest{SandboxId: sandboxID}); err != nil {
		logShim("Create: cleanup after %s failed for sandbox %s: %v", stage, sandboxID, err)
	}
}

// errStartUnconfirmed is a Start that succeeded without confirming the Pod's
// policy. The sandbox may run.
type errStartUnconfirmed struct{ err error }

func (e *errStartUnconfirmed) Error() string              { return e.err.Error() }
func (e *errStartUnconfirmed) GRPCStatus() *status.Status { return status.Convert(e.err) }

// guardedStart sends a Start with the Pod's reference through call, which
// passes the trailer option on, and checks the answer. Start already compared
// the row's policy, so an answer that doesn't confirm it isn't retried.
func guardedStart(ctx context.Context, spec *ociSpec, request *pb.StartRequest, ref policyRef, call func(context.Context, ...grpc.CallOption) (*pb.StartResponse, error)) (*pb.StartResponse, error) {
	request.ExpectedPolicyRef = spec.Annotations[sandboxExpectedNetworkPolicyRefAnnotation]
	var answer *pb.StartResponse
	err := retryGuardedPolicy(ctx, func(ctx context.Context) error {
		var trailer metadata.MD
		response, err := call(ctx, grpc.Trailer(&trailer))
		if err != nil {
			return refusalAnswer(err, trailer, ref, fmt.Sprintf("the node's network policy for sandbox %s didn't reach expected policy reference %s", request.GetSandboxId(), ref))
		}
		answer = response
		acceptedRaw := response.GetAcceptedPolicyRef()
		if acceptedRaw == "" {
			return &errStartUnconfirmed{status.Errorf(codes.FailedPrecondition, "sandbox-manager Start didn't acknowledge expected network policy reference %s", ref)}
		}
		if accepted, parseErr := parsePolicyRef(acceptedRaw); parseErr != nil || !acceptedPolicyMatches(ref, accepted, request.GetSandboxId(), true) {
			return &errStartUnconfirmed{status.Errorf(codes.FailedPrecondition, "sandbox-manager Start answered network policy %q, not expected policy reference %s", acceptedRaw, ref)}
		}
		return nil
	})
	return answer, err
}

// tearDownUnconfirmedStart runs the teardown the Pod's own Delete would run
// for a launching Start whose policy wasn't confirmed: the generation suspend
// for a durable-teardown Pod, otherwise the legacy stop. Never a Delete,
// which would discard the sandbox's disk.
func tearDownUnconfirmedStart(ctx context.Context, client pb.SandboxManagerClient, t *task, sandboxID string) {
	identity := t.teardownIdentity()
	identity.sandboxID = sandboxID
	teardownCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
	defer cancel()
	var err error
	if identity.generationTeardown {
		err = releaseTaskAfterGenerationTeardown(teardownCtx, client, identity)
	} else {
		_, err = releaseLegacyTaskTeardown(teardownCtx, client, "kill", identity, nil)
	}
	if err != nil {
		logShim("Create: teardown after an unconfirmed Start failed for sandbox %s (%s): %v", sandboxID, identity.logContext(), err)
	}
}

// The capabilities --print-capabilities names. guarded_policy_delivery: the
// shim sends a Pod's expected policy reference on Create and Start.
// egress_forward_rules: it delivers forward rules, through guarded calls only.
var shimCapabilities = []string{"guarded_policy_delivery", "egress_forward_rules"}

// printCapabilities writes the shim's capabilities as one JSON line and
// reports true when args, the arguments after the program name, are exactly
// --print-capabilities. Any other arguments go to the shim unchanged.
func printCapabilities(args []string, w io.Writer) bool {
	if len(args) != 1 || args[0] != "--print-capabilities" {
		return false
	}
	line, _ := json.Marshal(map[string][]string{"capabilities": shimCapabilities})
	fmt.Fprintf(w, "%s\n", line)
	return true
}
