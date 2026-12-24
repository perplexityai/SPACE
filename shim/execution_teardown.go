package main

import (
	"context"
	"fmt"
	"strings"

	gatewaypb "github.com/perplexityai/SPACE/shim/proto/net/gateway/v1"
	pb "github.com/perplexityai/SPACE/shim/proto/sandbox/manager/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// podExecution is the execution a Pod with an expected network policy
// reference runs: its pod UID and execution generation. Its teardown names
// it in StopExecution and DeleteExecution, so sandbox-manager admits the call
// only while the row still holds it.
type podExecution struct {
	podUID     string
	generation int64
}

// guardedPodExecution returns the execution an annotated Pod names. Each of
// the pod UID, the execution generation, the route generation and the
// activation attempt must be set, as GuardedCreate and GuardedStart need the
// whole identity; otherwise it's InvalidArgument, before any call to
// sandbox-manager.
func guardedPodExecution(spec *ociSpec, podUID *string, generation *int64, attempt *string) (*podExecution, error) {
	var missing []string
	if podUID == nil {
		missing = append(missing, "pod UID")
	}
	if generation == nil {
		missing = append(missing, sandboxExecutionGenerationAnnotation)
	}
	if strings.TrimSpace(spec.Annotations[sandboxRouteGenerationAnnotation]) == "" {
		missing = append(missing, sandboxRouteGenerationAnnotation)
	}
	if attempt == nil {
		missing = append(missing, sandboxActivationAttemptIDAnnotation)
	}
	if len(missing) > 0 {
		return nil, status.Errorf(codes.InvalidArgument, "a Pod with %s must name its execution; missing %s", sandboxExpectedNetworkPolicyRefAnnotation, strings.Join(missing, ", "))
	}
	return &podExecution{podUID: *podUID, generation: *generation}, nil
}

// guardedPodUID is the pod UID a Pod with
// space.pplx.net/expected-network-policy-ref sends in every route identity:
// kubelet's UID (kubeletPodUID), which is new for every Pod. A Pod without
// it fails with InvalidArgument, as does one whose space.pplx.net/pod-uid
// names another UID. Pods without the reference keep sandboxPodUID.
func (s *ociSpec) guardedPodUID() (*string, error) {
	podUID, err := s.kubeletPodUID()
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "a Pod with %s: %v", sandboxExpectedNetworkPolicyRefAnnotation, err)
	}
	if podUID == nil {
		return nil, status.Errorf(codes.InvalidArgument, "a Pod with %s needs %s or %s", sandboxExpectedNetworkPolicyRefAnnotation, kubernetesPodUIDAnnotation, kubernetesCriSandboxUIDAnnotation)
	}
	if annotated := strings.TrimSpace(s.Annotations[sandboxPodUIDAnnotation]); annotated != "" && annotated != *podUID {
		return nil, status.Errorf(codes.InvalidArgument, "a Pod with %s has %s %q, not kubelet's pod UID %q", sandboxExpectedNetworkPolicyRefAnnotation, sandboxPodUIDAnnotation, annotated, *podUID)
	}
	return podUID, nil
}

// identity is what StopExecution and DeleteExecution compare: the pod UID
// and the execution generation, the fields holds and other read. A later
// Wake can replace the attempt on the same VM, so the attempt isn't sent.
func (e *podExecution) identity() *gatewaypb.SpaceApiRouteIdentity {
	return &gatewaypb.SpaceApiRouteIdentity{PodUid: ptr(e.podUID), ExecutionGeneration: ptr(e.generation)}
}

// holds reports whether a full read of the row names this execution's pod
// UID and execution generation.
func (e *podExecution) holds(sandbox *pb.SandboxInfo) bool {
	return !sandbox.GetStateDegraded() && sandbox.GetPodUid() == e.podUID && sandbox.GetExecutionGeneration() == e.generation
}

// other names the pod UID or execution generation a full read of the row
// holds in place of this execution's, or returns "".
func (e *podExecution) other(sandbox *pb.SandboxInfo) string {
	if sandbox.GetStateDegraded() {
		return ""
	}
	if got := sandbox.GetPodUid(); got != "" && got != e.podUID {
		return fmt.Sprintf("pod UID %s, not %s", got, e.podUID)
	}
	if got := sandbox.GetExecutionGeneration(); got > 0 && got != e.generation {
		return fmt.Sprintf("execution generation %d, not %d", got, e.generation)
	}
	return ""
}

// answeredOther describes how a sandbox-manager answer's route identity
// (answered) differs from this execution, or returns "". The answer must
// name both this execution's pod UID and its execution generation: a
// missing route identity, or a missing field, differs too.
func (e *podExecution) answeredOther(answered *gatewaypb.SpaceApiRouteIdentity) string {
	switch {
	case answered == nil:
		return "no route identity"
	case answered.PodUid == nil || answered.GetPodUid() == "":
		return "no pod UID"
	case answered.GetPodUid() != e.podUID:
		return fmt.Sprintf("pod UID %s, not %s", answered.GetPodUid(), e.podUID)
	case answered.ExecutionGeneration == nil || answered.GetExecutionGeneration() <= 0:
		return "no execution generation"
	case answered.GetExecutionGeneration() != e.generation:
		return fmt.Sprintf("execution generation %d, not %d", answered.GetExecutionGeneration(), e.generation)
	}
	return ""
}

// guardedMethodUnserved reports an answer that means sandbox-manager didn't
// run the guarded method at all: Unimplemented (a sandbox-manager without
// it; a newer one never answers that code from these methods) or
// PermissionDenied (refused before any effect).
func guardedMethodUnserved(err error) bool {
	switch status.Code(err) {
	case codes.Unimplemented, codes.PermissionDenied:
		return true
	}
	return false
}

// unservedGuardedCall turns a guarded Create or Start that sandbox-manager
// doesn't serve into FailedPrecondition. Nothing ran, so there's nothing to
// undo.
func unservedGuardedCall(method string, ref policyRef, err error) error {
	return status.Errorf(codes.FailedPrecondition, "sandbox-manager doesn't serve %s, so it can't take expected network policy reference %s: %s", method, ref, status.Convert(err).Message())
}

// wakeSandbox sends an annotated Pod's Wake as GuardedWake, which compares
// the pod UID its route identity names, and any other Pod's as Wake. A
// sandbox-manager that doesn't serve GuardedWake fails an annotated Pod's
// Wake with FailedPrecondition.
func wakeSandbox(ctx context.Context, client pb.SandboxManagerClient, request *pb.WakeRequest, execution *podExecution) (*pb.WakeResponse, error) {
	if execution == nil {
		return client.Wake(ctx, request)
	}
	response, err := client.GuardedWake(ctx, request)
	if status.Code(err) == codes.Unimplemented {
		return nil, status.Errorf(codes.FailedPrecondition, "sandbox-manager doesn't serve GuardedWake, so it can't compare pod UID %s: %s", execution.podUID, status.Convert(err).Message())
	}
	return response, err
}

// startMethod is the sandbox-manager method a Start request goes to:
// GuardedStart when it carries an expected policy reference, otherwise
// Start.
func startMethod(client pb.SandboxManagerClient, request *pb.StartRequest) func(context.Context, *pb.StartRequest, ...grpc.CallOption) (*pb.StartResponse, error) {
	if request.GetExpectedPolicyRef() != "" {
		return client.GuardedStart
	}
	return client.Start
}

// isLifecycle reports whether lifecycle is one of states.
func isLifecycle(lifecycle pb.SandboxLifecycleState, states ...pb.SandboxLifecycleState) bool {
	for _, state := range states {
		if lifecycle == state {
			return true
		}
	}
	return false
}

// executionTeardownOutcome is what a read of the row says about an
// execution's teardown.
type executionTeardownOutcome int

const (
	// Nothing settles it yet: read again.
	executionTeardownUnsettled executionTeardownOutcome = iota
	// The row is gone, or holds another execution: this one is gone.
	executionTeardownGone
	// The row holds this execution, STOPPED or STOPPING.
	executionTeardownStopped
)

// readExecutionTeardown reads the row once and says what it shows about
// execution, with the lifecycle it read for messages.
func readExecutionTeardown(ctx context.Context, client pb.SandboxManagerClient, sandboxID string, execution *podExecution) (executionTeardownOutcome, *pb.SandboxInfo, string, error) {
	resp, err := sandboxStateWithRetry(ctx, client, sandboxID)
	if status.Code(err) == codes.NotFound {
		return executionTeardownGone, nil, "gone", nil
	}
	if err != nil {
		return executionTeardownUnsettled, nil, fmt.Sprintf("unread (%v)", err), nil
	}
	sandbox := firstSandboxState(resp)
	if sandbox == nil {
		return executionTeardownGone, nil, "gone", nil
	}
	lifecycle, err := observedSandboxLifecycle(sandbox)
	if err != nil {
		return executionTeardownUnsettled, sandbox, "", err
	}
	if other := execution.other(sandbox); other != "" {
		return executionTeardownGone, sandbox, fmt.Sprintf("%s for %s", lifecycle, other), nil
	}
	last := lifecycle.String()
	if sandbox.GetStateDegraded() {
		last += " read degraded"
	}
	if execution.holds(sandbox) && isLifecycle(lifecycle,
		pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_STOPPED,
		pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_STOPPING) {
		return executionTeardownStopped, sandbox, last, nil
	}
	return executionTeardownUnsettled, sandbox, last, nil
}

// startMayRun reports a full read that shows execution STARTING or STARTED.
// After a refusal marked as not admitted, that row's activation may still be
// finishing.
func startMayRun(sandbox *pb.SandboxInfo, execution *podExecution) bool {
	if sandbox == nil || !execution.holds(sandbox) {
		return false
	}
	return isLifecycle(sandbox.GetLifecycle(),
		pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_STARTING,
		pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_STARTED)
}

// confirmExecutionTeardown follows a StopExecution or DeleteExecution (call)
// that didn't answer OK, and never sends it again. It reads the row until
// ctx ends: a row that's gone, or that holds another execution, returns
// gone, for either call. After StopExecution, a row that holds this
// execution STOPPED or STOPPING returns nil, and a refusal marked as not
// admitted followed by a row that holds this execution STARTING or STARTED
// fails at once: a Start may still be running. After DeleteExecution, a
// refusal marked as not admitted followed by a row that holds this
// execution, in any lifecycle, returns that refusal at once, so the
// caller sees it without waiting; a row that holds this execution
// STOPPED, STOPPING or DELETING doesn't end it. Anything else fails when ctx
// ends, with ctx's own code: DeadlineExceeded, or Canceled. A gone row is
// logged with the call's answer, so a refused call followed by no row reads
// as that, not as a finished stop.
func confirmExecutionTeardown(ctx context.Context, client pb.SandboxManagerClient, sandboxID string, execution *podExecution, call string, callErr error, notAdmitted bool) (bool, error) {
	last := "unread"
	for {
		outcome, sandbox, read, err := readExecutionTeardown(ctx, client, sandboxID, execution)
		if err != nil {
			return false, err
		}
		last = read
		switch outcome {
		case executionTeardownGone:
			logGoneAfterTeardownCall(sandboxID, read, call, callErr, notAdmitted)
			return true, nil
		case executionTeardownStopped:
			if call != "DeleteExecution" {
				return false, nil
			}
		}
		if call == "DeleteExecution" && notAdmitted && sandbox != nil && execution.holds(sandbox) {
			return false, status.Errorf(status.Code(callErr), "sandbox %s is %s for this execution, and its DeleteExecution wasn't admitted: %s", sandboxID, last, status.Convert(callErr).Message())
		}
		if notAdmitted && startMayRun(sandbox, execution) {
			return false, status.Errorf(codes.FailedPrecondition, "sandbox %s is %s for this execution, and its %s wasn't admitted: %v; a Start may still be running", sandboxID, last, call, callErr)
		}
		if err := sleepContext(ctx, sandboxStateRetryDelay); err != nil {
			return false, status.Errorf(status.FromContextError(err).Code(), "sandbox %s is %s; its %s answered %v and wasn't sent again", sandboxID, last, call, callErr)
		}
	}
}

// logGoneAfterTeardownCall logs a read that released the task after call
// answered callErr: the row was gone (read "gone") or held another execution.
func logGoneAfterTeardownCall(sandboxID, read, call string, callErr error, notAdmitted bool) {
	switch {
	case read != "gone":
		logShim("sandbox %s: its %s answered %v; the row is now %s, so the task is released", sandboxID, call, callErr, read)
	case notAdmitted:
		logShim("sandbox %s: sandbox-manager refused its %s (%v) and no longer has the sandbox; the task is released", sandboxID, call, callErr)
	default:
		logShim("sandbox %s: its %s answered %v, and sandbox-manager no longer has the sandbox; the task is released", sandboxID, call, callErr)
	}
}

// deleteCreatedExecution deletes a sandbox this Create created for an
// annotated Pod with one DeleteExecution, which sandbox-manager admits only
// while the row holds execution. An answer other than OK is followed by
// State reads only, within unconfirmedStartTeardownTimeout: it ends only
// once the row is gone or holds another execution, and a refusal marked as
// not admitted, with the row still holding execution, is returned at once.
func deleteCreatedExecution(client pb.SandboxManagerClient, sandboxID string, execution *podExecution) error {
	ctx, cancel := context.WithTimeout(context.Background(), unconfirmedStartTeardownTimeout)
	defer cancel()
	var trailer metadata.MD
	_, err := client.DeleteExecution(ctx, &pb.DeleteExecutionRequest{SandboxId: sandboxID, ExpectedExecution: execution.identity()}, grpc.Trailer(&trailer))
	if err == nil || status.Code(err) == codes.NotFound {
		return nil
	}
	if guardedMethodUnserved(err) {
		return status.Errorf(status.Code(err), "the created row was left: sandbox-manager didn't run DeleteExecution: %s", status.Convert(err).Message())
	}
	_, err = confirmExecutionTeardown(ctx, client, sandboxID, execution, "DeleteExecution", err, stopNotAdmitted(trailer))
	return err
}
