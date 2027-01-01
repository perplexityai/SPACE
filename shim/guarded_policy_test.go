package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"maps"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	taskAPI "github.com/containerd/containerd/api/runtime/task/v3"
	tasktypes "github.com/containerd/containerd/api/types/task"
	gatewaypb "github.com/perplexityai/SPACE/shim/proto/net/gateway/v1"
	netpb "github.com/perplexityai/SPACE/shim/proto/net/policy/v1"
	pb "github.com/perplexityai/SPACE/shim/proto/sandbox/manager/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

const (
	guardedSandboxID = "01900000-0000-7000-8000-000000000001"
	guardedDigest    = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	otherDigest      = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	guardedPolicy    = `{"version":"v1","egress":{"default_action":"deny","allow":[{"domain":"api.example.test"}]}}`
)

func sandboxPolicyRef(generation string) string {
	return "cluster:sandbox:" + guardedSandboxID + ":generation:" + generation + ":sha256:" + guardedDigest
}

func templatePolicyRef(generation string) string {
	return "cluster:template:seed:generation:" + generation + ":sha256:" + guardedDigest
}

// guardedCall is one scripted answer to Create or Start.
type guardedCall struct {
	accepted string
	reused   bool
	err      error
	trailer  metadata.MD
}

// guardedClient is a scriptable sandbox-manager: it serves or refuses the
// guarded-delivery probe, answers Create and Start from a script (the last
// entry repeats), and records every call in order.
type guardedClient struct {
	pb.SandboxManagerClient
	grpc.ClientConnInterface
	// unserved makes the four guarded methods answer Unimplemented, as a
	// sandbox-manager without them does.
	unserved bool
	// unservedWake makes GuardedWake alone answer Unimplemented, as a
	// sandbox-manager that serves the other guarded methods but not it does.
	unservedWake bool
	// The guarded methods called, in order, and the expected executions
	// StopExecution and DeleteExecution named.
	guarded                        []string
	stopExecution, deleteExecution []*gatewaypb.SpaceApiRouteIdentity
	creates                        []guardedCall
	starts                         []guardedCall
	calls                          []string
	createReqs                     []*pb.CreateRequest
	startReqs                      []*pb.StartRequest
	wakeReqs                       []*pb.WakeRequest
	upgradeReqs                    []*pb.UpgradeRuntimeRequest
	callOptions                    int
	deletes                        []string
	lifecycle                      pb.SandboxLifecycleState
	// lifecycles, when set, scripts State's answers in order (the last
	// entry repeats) in place of lifecycle.
	lifecycles []pb.SandboxLifecycleState
	// unspecified answers an UNSPECIFIED lifecycle as it is, instead of
	// STARTED.
	unspecified bool
	stateCalls  int
	stopErr     error
	stopBlocks  bool // Stop waits for its context to end
	deleteErr   error
	// Errors the first Stop and PrepareTeardownSuspend calls answer, in
	// order; later calls succeed.
	stopErrs     []error
	teardownErrs []error
	// teardownOutcome answers PrepareTeardownSuspend once teardownErrs are
	// spent (DURABLE when unset).
	teardownOutcome pb.TeardownSuspendOutcome
	// notAdmitted is how many Stops are refused first with the
	// not-admitted marker, with notAdmittedCode (Unavailable when unset).
	notAdmitted     int
	notAdmittedCode codes.Code
	// After a Stop answers OK, State answers stopLeaves (STOPPED when
	// unset) in place of the script.
	stopped    bool
	stopLeaves pb.SandboxLifecycleState
	// The execution State reports and the one Start answers for. With no
	// answerID, Start answers the identity it was sent, unless answerNoID.
	rowID, answerID *gatewaypb.SpaceApiRouteIdentity
	answerNoID      bool
	// wakeAnswerID, when set, is the identity Wake answers in place of the
	// one it was sent.
	wakeAnswerID *gatewaypb.SpaceApiRouteIdentity
	// rowIDs, when set, scripts the execution State reports in order (the
	// last entry repeats) in place of rowID.
	rowIDs []*gatewaypb.SpaceApiRouteIdentity
	// State names a PID and runtime_alive for a live lifecycle; for STOPPED
	// or SUSPENDED, a PID only with stoppedPID and runtime_alive only with
	// stoppedAlive. degraded marks every read degraded, degradedReads only the
	// first ones; a degraded read omits the PID, runtime_alive and the
	// execution, as sandbox-manager's does.
	stoppedPID, stoppedAlive, degraded bool
	// degradedWithExecution keeps rowID on a degraded read.
	degradedWithExecution bool
	// stateErr, when set, is every State call's answer.
	stateErr error
	// noRuntime makes a Stop that would succeed answer OK with no IDs and
	// leave the row, as one that finds no running runtime does. deleteGone
	// makes Delete answer OK with no IDs, as for a sandbox with no row.
	noRuntime, deleteGone bool
	degradedReads         int
	// startFn, when set, answers each Start in place of starts.
	startFn func() guardedCall
	// readsAtStop holds stateCalls at each StopExecution.
	readsAtStop []int
	// With gone, State answers NotFound from read goneFromRead (0-based)
	// on, as for a sandbox with no row.
	gone         bool
	goneFromRead int
	// deleteNotAdmitted is how many Deletes are refused first with
	// Unavailable and the not-admitted marker; deleteErrs are the errors the
	// Deletes after those answer, in order. Later Deletes succeed.
	deleteNotAdmitted int
	deleteErrs        []error
}

func (c *guardedClient) Close() error { return nil }

// Invoke answers every health check Unimplemented: the shim reads no
// capability before a guarded call.
func (c *guardedClient) Invoke(_ context.Context, method string, _, _ any, _ ...grpc.CallOption) error {
	c.calls = append(c.calls, "probe")
	return status.Errorf(codes.Unimplemented, "unexpected request %s", method)
}

func (c *guardedClient) unservedGuarded(method string) error {
	c.guarded = append(c.guarded, method)
	if c.unserved {
		return status.Errorf(codes.Unimplemented, "unknown method %s", method)
	}
	return nil
}

func (c *guardedClient) GuardedCreate(ctx context.Context, r *pb.CreateRequest, opts ...grpc.CallOption) (*pb.CreateResponse, error) {
	if err := c.unservedGuarded("GuardedCreate"); err != nil {
		c.calls = append(c.calls, "create")
		return nil, err
	}
	return c.Create(ctx, r, opts...)
}

func (c *guardedClient) GuardedStart(ctx context.Context, r *pb.StartRequest, opts ...grpc.CallOption) (*pb.StartResponse, error) {
	if err := c.unservedGuarded("GuardedStart"); err != nil {
		c.calls = append(c.calls, "start")
		return nil, err
	}
	return c.Start(ctx, r, opts...)
}

func (c *guardedClient) GuardedWake(ctx context.Context, r *pb.WakeRequest, opts ...grpc.CallOption) (*pb.WakeResponse, error) {
	if c.unservedWake {
		c.guarded = append(c.guarded, "GuardedWake")
		c.calls = append(c.calls, "wake")
		return nil, status.Errorf(codes.Unimplemented, "unknown method GuardedWake")
	}
	if err := c.unservedGuarded("GuardedWake"); err != nil {
		c.calls = append(c.calls, "wake")
		return nil, err
	}
	return c.Wake(ctx, r, opts...)
}

func (c *guardedClient) StopExecution(ctx context.Context, r *pb.StopExecutionRequest, opts ...grpc.CallOption) (*pb.StopResponse, error) {
	c.stopExecution = append(c.stopExecution, proto.Clone(r.GetExpectedExecution()).(*gatewaypb.SpaceApiRouteIdentity))
	c.readsAtStop = append(c.readsAtStop, c.stateCalls)
	if err := c.unservedGuarded("StopExecution"); err != nil {
		c.calls = append(c.calls, "stop")
		return nil, err
	}
	return c.Stop(ctx, &pb.StopRequest{SandboxId: r.GetSandboxId(), Blocking: r.GetBlocking(), ImmediateKill: r.GetImmediateKill()}, opts...)
}

func (c *guardedClient) DeleteExecution(ctx context.Context, r *pb.DeleteExecutionRequest, opts ...grpc.CallOption) (*pb.DeleteResponse, error) {
	c.deleteExecution = append(c.deleteExecution, proto.Clone(r.GetExpectedExecution()).(*gatewaypb.SpaceApiRouteIdentity))
	if err := c.unservedGuarded("DeleteExecution"); err != nil {
		c.calls = append(c.calls, "delete")
		return nil, err
	}
	return c.Delete(ctx, &pb.DeleteRequest{SandboxId: r.GetSandboxId(), Blocking: r.GetBlocking()}, opts...)
}

func (c *guardedClient) answer(script []guardedCall, index int, opts []grpc.CallOption) guardedCall {
	c.callOptions += len(opts)
	if len(script) == 0 {
		return guardedCall{}
	}
	answer := script[min(index, len(script)-1)]
	for _, opt := range opts {
		if option, ok := opt.(grpc.TrailerCallOption); ok {
			*option.TrailerAddr = answer.trailer
		}
	}
	return answer
}

func (c *guardedClient) Create(_ context.Context, r *pb.CreateRequest, opts ...grpc.CallOption) (*pb.CreateResponse, error) {
	c.calls = append(c.calls, "create")
	c.createReqs = append(c.createReqs, proto.Clone(r).(*pb.CreateRequest))
	answer := c.answer(c.creates, len(c.createReqs)-1, opts)
	if answer.err != nil {
		return nil, answer.err
	}
	return &pb.CreateResponse{SandboxId: r.GetSandboxId(), ReusedExisting: answer.reused, AcceptedPolicyRef: answer.accepted}, nil
}

func (c *guardedClient) Start(_ context.Context, r *pb.StartRequest, opts ...grpc.CallOption) (*pb.StartResponse, error) {
	c.calls = append(c.calls, "start")
	c.startReqs = append(c.startReqs, proto.Clone(r).(*pb.StartRequest))
	script, index := c.starts, len(c.startReqs)-1
	if c.startFn != nil {
		script, index = []guardedCall{c.startFn()}, 0
	}
	answer := c.answer(script, index, opts)
	if answer.err != nil {
		return nil, answer.err
	}
	response := &pb.StartResponse{SandboxId: r.GetSandboxId(), Pid: 123, AcceptedPolicyRef: answer.accepted}
	// A launch answers with the identity it was sent, as sandbox-manager's
	// does; answerID stands for the row a reattach answers from.
	response.RouteIdentity = c.answerID
	if response.RouteIdentity == nil && !c.answerNoID {
		response.RouteIdentity = proto.Clone(r.GetRouteIdentity()).(*gatewaypb.SpaceApiRouteIdentity)
	}
	return response, nil
}

func (c *guardedClient) UpgradeRuntime(_ context.Context, r *pb.UpgradeRuntimeRequest, opts ...grpc.CallOption) (*pb.UpgradeRuntimeResponse, error) {
	c.calls = append(c.calls, "upgrade")
	c.callOptions += len(opts)
	c.upgradeReqs = append(c.upgradeReqs, proto.Clone(r).(*pb.UpgradeRuntimeRequest))
	return &pb.UpgradeRuntimeResponse{Outcome: pb.RuntimeUpgradeOutcome_RUNTIME_UPGRADE_OUTCOME_UPGRADED}, nil
}

func (c *guardedClient) Wake(_ context.Context, r *pb.WakeRequest, opts ...grpc.CallOption) (*pb.WakeResponse, error) {
	c.calls = append(c.calls, "wake")
	c.callOptions += len(opts)
	c.wakeReqs = append(c.wakeReqs, proto.Clone(r).(*pb.WakeRequest))
	// Wake answers the identity it was sent, as a launch leaves it on the
	// row, unless wakeAnswerID scripts the row's.
	if c.wakeAnswerID != nil {
		return &pb.WakeResponse{RouteIdentity: c.wakeAnswerID}, nil
	}
	return &pb.WakeResponse{RouteIdentity: r.GetStartContext().GetRouteIdentity()}, nil
}

func (c *guardedClient) State(_ context.Context, r *pb.StateRequest, _ ...grpc.CallOption) (*pb.StateResponse, error) {
	lifecycle := c.lifecycle
	rowID := c.rowID
	if len(c.rowIDs) > 0 {
		rowID = c.rowIDs[min(c.stateCalls, len(c.rowIDs)-1)]
	}
	if len(c.lifecycles) > 0 {
		lifecycle = c.lifecycles[min(c.stateCalls, len(c.lifecycles)-1)]
	}
	degraded := c.degraded || c.stateCalls < c.degradedReads
	read := c.stateCalls
	c.stateCalls++
	if c.stateErr != nil {
		return nil, c.stateErr
	}
	if c.gone && read >= c.goneFromRead {
		return nil, status.Errorf(codes.NotFound, "sandbox %s not found", r.SandboxIds[0])
	}
	if c.stopped {
		lifecycle = c.stopLeaves
		if lifecycle == pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_UNSPECIFIED {
			lifecycle = pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_STOPPED
		}
	}
	if lifecycle == pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_UNSPECIFIED && !c.unspecified {
		lifecycle = pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_STARTED
	}
	info := &pb.SandboxInfo{SandboxId: r.SandboxIds[0], Lifecycle: lifecycle.Enum(), StateDegraded: degraded}
	if degraded {
		if c.degradedWithExecution && rowID != nil {
			info.PodUid = rowID.PodUid
			info.ExecutionGeneration = rowID.ExecutionGeneration
			info.ActivationAttemptId = rowID.ActivationAttemptId
		}
		return &pb.StateResponse{Sandboxes: []*pb.SandboxInfo{info}}, nil
	}
	switch lifecycle {
	case pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_STOPPED, pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_SUSPENDED:
		if c.stoppedPID {
			info.Pid = ptr(uint32(123))
		}
		info.RuntimeAlive = c.stoppedAlive
	default:
		info.Pid = ptr(uint32(123))
		info.RuntimeAlive = true
	}
	if rowID != nil {
		info.PodUid = rowID.PodUid
		info.ExecutionGeneration = rowID.ExecutionGeneration
		info.ActivationAttemptId = rowID.ActivationAttemptId
	}
	return &pb.StateResponse{Sandboxes: []*pb.SandboxInfo{info}}, nil
}

func (c *guardedClient) Delete(_ context.Context, r *pb.DeleteRequest, opts ...grpc.CallOption) (*pb.DeleteResponse, error) {
	c.calls = append(c.calls, "delete")
	c.deletes = append(c.deletes, r.GetSandboxId())
	if c.deleteNotAdmitted > 0 {
		c.deleteNotAdmitted--
		for _, opt := range opts {
			if option, ok := opt.(grpc.TrailerCallOption); ok {
				*option.TrailerAddr = marked(stopNotAdmittedTrailer)
			}
		}
		return nil, status.Error(codes.Unavailable, "not admitted")
	}
	if len(c.deleteErrs) > 0 {
		err := c.deleteErrs[0]
		c.deleteErrs = c.deleteErrs[1:]
		return nil, err
	}
	if c.deleteErr != nil {
		return nil, c.deleteErr
	}
	if c.deleteGone {
		return &pb.DeleteResponse{}, nil
	}
	return &pb.DeleteResponse{DeletedIds: []string{r.GetSandboxId()}}, nil
}

func (c *guardedClient) Stop(ctx context.Context, r *pb.StopRequest, opts ...grpc.CallOption) (*pb.StopResponse, error) {
	c.calls = append(c.calls, "stop")
	if c.notAdmitted > 0 {
		c.notAdmitted--
		for _, opt := range opts {
			if option, ok := opt.(grpc.TrailerCallOption); ok {
				*option.TrailerAddr = marked(stopNotAdmittedTrailer)
			}
		}
		code := c.notAdmittedCode
		if code == codes.OK {
			code = codes.Unavailable
		}
		return nil, status.Error(code, "not admitted")
	}
	if c.stopBlocks {
		<-ctx.Done()
		return nil, status.FromContextError(ctx.Err()).Err()
	}
	if c.stopErr != nil {
		return nil, c.stopErr
	}
	if len(c.stopErrs) > 0 {
		err := c.stopErrs[0]
		c.stopErrs = c.stopErrs[1:]
		return nil, err
	}
	if c.noRuntime {
		return &pb.StopResponse{}, nil
	}
	c.stopped = true
	return &pb.StopResponse{StoppedIds: []string{r.GetSandboxId()}}, nil
}

func (c *guardedClient) PrepareTeardownSuspend(context.Context, *pb.PrepareTeardownSuspendRequest, ...grpc.CallOption) (*pb.PrepareTeardownSuspendResponse, error) {
	c.calls = append(c.calls, "teardown-suspend")
	if len(c.teardownErrs) > 0 {
		err := c.teardownErrs[0]
		c.teardownErrs = c.teardownErrs[1:]
		return nil, err
	}
	outcome := c.teardownOutcome
	if outcome == pb.TeardownSuspendOutcome_TEARDOWN_SUSPEND_OUTCOME_UNSPECIFIED {
		outcome = pb.TeardownSuspendOutcome_TEARDOWN_SUSPEND_OUTCOME_DURABLE
	}
	return &pb.PrepareTeardownSuspendResponse{Outcome: outcome}, nil
}

func (c *guardedClient) count(call string) int {
	n := 0
	for _, made := range c.calls {
		if made == call {
			n++
		}
	}
	return n
}

// coldPod is a cold-create Pod with a cluster sandbox policy at generation 2.
func coldPod(extra map[string]string) map[string]string {
	annotations := map[string]string{
		sandboxIDAnnotation:                      guardedSandboxID,
		sandboxOwnerAnnotation:                   "review@example.test",
		sandboxNetworkPolicyAnnotation:           guardedPolicy,
		sandboxNetworkPolicyGenerationAnnotation: "2",
	}
	for key, value := range extra {
		annotations[key] = value
	}
	return annotations
}

// startPod is a Pod that restores the sandbox through Start.
func startPod(kind string, extra map[string]string) map[string]string {
	annotations := map[string]string{
		sandboxIDAnnotation:    guardedSandboxID,
		sandboxOwnerAnnotation: "review@example.test",
	}
	switch kind {
	case "checkpoint restore":
		annotations[sandboxCheckpointAnnotation] = "suspend"
	case "stopped restart":
		annotations[sandboxCheckpointAnnotation] = "stopped"
	case "stopped materialization":
		annotations[sandboxCheckpointAnnotation] = stoppedMaterializationCheckpoint
		annotations[sandboxSuspendRestoreStorageURIAnnotation] = "s3://space-test/suspend-snapshots/current?region=us-east-1"
		annotations[sandboxStoppedMaterializationArtifactID] = "019f8000-0000-7000-8000-000000000012"
	case "restore-as-new":
		annotations[sandboxArtifactRestoreAsNewAnnotation] = `{"sourceSandboxId":"019f8000-0000-7000-8000-000000000002","artifactSnapshotId":"019f8000-0000-7000-8000-000000000003","targetOwner":"review@example.test"}`
	}
	for key, value := range extra {
		annotations[key] = value
	}
	return annotations
}

var startPodKinds = []string{"checkpoint restore", "stopped restart", "stopped materialization", "restore-as-new"}

func withRef(ref string) map[string]string {
	return map[string]string{
		sandboxExpectedNetworkPolicyRefAnnotation: ref,
		sandboxPodUIDAnnotation:                   guardedPodUID,
		kubernetesCriSandboxUIDAnnotation:         guardedPodUID,
		sandboxExecutionGenerationAnnotation:      "1",
		sandboxRouteGenerationAnnotation:          "1",
		sandboxActivationAttemptIDAnnotation:      guardedAttemptID,
	}
}

// withExecution is withRef without the reference: the same execution on a
// Pod that sends the plain methods.
func withExecution() map[string]string {
	annotations := withRef("")
	delete(annotations, sandboxExpectedNetworkPolicyRefAnnotation)
	return annotations
}

// The execution withRef's Pod names.
const (
	guardedPodUID    = "pod-uid-guarded"
	guardedAttemptID = "6b0a3c43-4c1e-4f8e-9a51-0f8a5ad6a3d1"
)

// guardedExecution is the execution withRef's Pod names, as a row records
// it.
func guardedExecution() *gatewaypb.SpaceApiRouteIdentity {
	return &gatewaypb.SpaceApiRouteIdentity{PodUid: ptr(guardedPodUID), ExecutionGeneration: ptr(int64(1)), ActivationAttemptId: ptr(guardedAttemptID)}
}

// sentExecution is what StopExecution and DeleteExecution name for that
// execution: its pod UID and execution generation, without the attempt.
func sentExecution() *gatewaypb.SpaceApiRouteIdentity {
	return &gatewaypb.SpaceApiRouteIdentity{PodUid: ptr(guardedPodUID), ExecutionGeneration: ptr(int64(1))}
}

// guardedPodTimeout bounds each runGuardedPod call, so a retry loop that
// ignores its budget stops at this timeout and fails withinTheBudget instead
// of running until the test binary's own timeout.
const guardedPodTimeout = 10 * time.Second

// withinTheBudget fails t when a call that started at started ran long enough
// to have reached guardedPodTimeout instead of the shortened retry budget.
func withinTheBudget(t *testing.T, started time.Time) {
	t.Helper()
	if elapsed := time.Since(started); elapsed > guardedPodTimeout/2 {
		t.Fatalf("ran %s, past the retry budget", elapsed)
	}
}

// runGuardedPod runs the shim's Create for a pod sandbox with annotations
// against client within guardedPodTimeout, and returns the service so a test
// can inspect its task.
func runGuardedPod(t *testing.T, client *guardedClient, annotations map[string]string) (*spaceTaskService, error) {
	t.Helper()
	return runGuardedPodContext(t, context.Background(), client, annotations)
}

// runGuardedPodContext is runGuardedPod with Create's context derived from
// parent.
func runGuardedPodContext(t *testing.T, parent context.Context, client *guardedClient, annotations map[string]string) (*spaceTaskService, error) {
	t.Helper()
	bundle := t.TempDir()
	raw, err := json.Marshal(map[string]any{"annotations": annotations})
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(filepath.Join(bundle, "config.json"), raw, 0600); err != nil {
		t.Fatal(err)
	}
	svc := &spaceTaskService{tasks: map[string]*task{}, sandboxManagerClientFactory: func() (pb.SandboxManagerClient, io.Closer, error) { return client, client, nil }}
	ctx, cancel := context.WithTimeout(parent, guardedPodTimeout)
	defer cancel()
	_, err = svc.Create(ctx, &taskAPI.CreateTaskRequest{ID: "guarded", Bundle: bundle})
	return svc, err
}

// shortRetries shrinks the guarded retry budget and backoff for one test.
func shortRetries(t *testing.T, budget time.Duration) {
	t.Helper()
	savedBudget, savedInitial, savedMax := guardedPolicyRetryBudget, guardedPolicyRetryInitial, guardedPolicyRetryMax
	guardedPolicyRetryBudget, guardedPolicyRetryInitial, guardedPolicyRetryMax = budget, time.Millisecond, 4*time.Millisecond
	t.Cleanup(func() {
		guardedPolicyRetryBudget, guardedPolicyRetryInitial, guardedPolicyRetryMax = savedBudget, savedInitial, savedMax
	})
}

func marked(key string) metadata.MD { return metadata.Pairs(key, "true") }

func mismatch() guardedCall {
	return guardedCall{err: status.Error(codes.FailedPrecondition, "policy reference mismatch"), trailer: marked(policyRefMismatchTrailer)}
}

func TestPolicyRefComparison(t *testing.T) {
	parse := func(value string) policyRef {
		ref, err := parsePolicyRef(value)
		if err != nil {
			t.Fatalf("parse %q: %v", value, err)
		}
		return ref
	}
	seed := "cluster:sandbox:" + guardedSandboxID + ":generation:0:sha256:" + guardedDigest
	for _, tc := range []struct {
		name, expected, accepted string
		seedForm, want           bool
	}{
		{"equal", sandboxPolicyRef("2"), sandboxPolicyRef("2"), false, true},
		{"higher sandbox generation", sandboxPolicyRef("2"), sandboxPolicyRef("3"), false, true},
		{"higher template generation", templatePolicyRef("3"), templatePolicyRef("4"), false, true},
		{"lower generation", sandboxPolicyRef("2"), sandboxPolicyRef("1"), false, false},
		{"another scope", templatePolicyRef("3"), sandboxPolicyRef("3"), false, false},
		{"another owner", templatePolicyRef("3"), "cluster:template:other:generation:4:sha256:" + guardedDigest, false, false},
		{"same generation, another default", templatePolicyRef("3"), "cluster:template:seed:generation:3:sha256:" + otherDigest, false, false},
		{"local answer", sandboxPolicyRef("2"), "local:sandbox:" + guardedSandboxID + ":sha256:" + guardedDigest, false, false},
		{"no-identity answer", sandboxPolicyRef("2"), "no-identity", false, false},
		{"seed of the named body", templatePolicyRef("3"), seed, true, true},
		{"seed without a seeding body", templatePolicyRef("3"), seed, false, false},
		{"seed of another body", templatePolicyRef("3"), "cluster:sandbox:" + guardedSandboxID + ":generation:0:sha256:" + otherDigest, true, false},
		{"seed of another sandbox", templatePolicyRef("3"), "cluster:sandbox:019f8000-0000-7000-8000-000000000009:generation:0:sha256:" + guardedDigest, true, false},
		{"seed overwritten after the check", templatePolicyRef("3"), sandboxPolicyRef("1"), true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := acceptedPolicyMatches(parse(tc.expected), parse(tc.accepted), guardedSandboxID, tc.seedForm); got != tc.want {
				t.Fatalf("matches = %t, want %t", got, tc.want)
			}
		})
	}
	upper := "cluster:sandbox:" + guardedSandboxID + ":generation:2:sha256:" + strings.ToUpper(guardedDigest)
	if !acceptedPolicyMatches(parse(sandboxPolicyRef("2")), parse(upper), guardedSandboxID, false) {
		t.Fatal("either spelling of a digest names the same policy")
	}
}

// The Create goes to GuardedCreate with no capability read first, carries
// the annotation's reference, and GuardedWake, naming the Pod's UID, follows
// the acknowledgement.
func TestGuardedColdCreate(t *testing.T) {
	client := &guardedClient{creates: []guardedCall{{accepted: sandboxPolicyRef("2")}}}
	svc, err := runGuardedPod(t, client, coldPod(withRef(sandboxPolicyRef("2"))))
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	if got := strings.Join(client.calls, ","); got != "create,wake" {
		t.Fatalf("calls = %s, want create,wake", got)
	}
	if got := strings.Join(client.guarded, ","); got != "GuardedCreate,GuardedWake" {
		t.Fatalf("guarded calls = %s, want GuardedCreate,GuardedWake", got)
	}
	if got := client.wakeReqs[0].GetStartContext().GetRouteIdentity().GetPodUid(); got != guardedPodUID {
		t.Fatalf("GuardedWake pod UID = %q, want %q", got, guardedPodUID)
	}
	if got := client.createReqs[0].GetExpectedPolicyRef(); got != sandboxPolicyRef("2") {
		t.Fatalf("ExpectedPolicyRef = %q", got)
	}
	if svc.tasks["guarded"] == nil {
		t.Fatal("task not registered")
	}
}

// An inheriting cold create sends the template's body at generation 0, and
// sandbox-manager answers the seed it stored from that body.
func TestGuardedColdCreateAcceptsTheSeedOfTheNamedBody(t *testing.T) {
	seed := "cluster:sandbox:" + guardedSandboxID + ":generation:0:sha256:" + guardedDigest
	client := &guardedClient{creates: []guardedCall{{accepted: seed}}}
	pod := coldPod(withRef(templatePolicyRef("3")))
	pod[sandboxNetworkPolicyGenerationAnnotation] = "0"
	if _, err := runGuardedPod(t, client, pod); err != nil {
		t.Fatalf("Create: %v", err)
	}
	if client.count("wake") != 1 || client.count("delete") != 0 {
		t.Fatalf("calls = %v", client.calls)
	}
}

// A warm-pool slot's Create sends the annotated policy as the template default
// its sandbox inherits, at the reference's generation, and no policy of the
// sandbox's own. A slot that names no template policy, and a Pod outside a
// pool, send the annotated policy as the sandbox's own; a slot without policy
// annotations sends neither.
func TestWarmSlotCreateInheritsItsTemplatePolicy(t *testing.T) {
	slot := map[string]string{sandboxPoolSlotIDAnnotation: "019f8000-0000-7000-8000-000000000042"}
	for _, tc := range []struct {
		name, ref                               string
		pooled, annotated, templateAnn, inherit bool
		generation                              string
	}{
		{"slot with template-policy annotation", templatePolicyRef("3"), true, true, true, true, ""},
		{"slot with gen-0 policy annotation", templatePolicyRef("3"), true, true, false, true, "0"},
		{"slot naming its sandbox's policy", sandboxPolicyRef("2"), true, true, false, false, "2"},
		{"Pod outside a pool", templatePolicyRef("3"), false, true, false, false, "0"},
		{"slot without policy annotations", "", true, false, false, false, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := &guardedClient{creates: []guardedCall{{accepted: tc.ref}}}
			annotations := withExecution()
			if tc.ref != "" {
				annotations = withRef(tc.ref)
			}
			if tc.pooled {
				maps.Copy(annotations, slot)
			}
			pod := coldPod(annotations)
			if !tc.annotated || tc.templateAnn {
				delete(pod, sandboxNetworkPolicyAnnotation)
				delete(pod, sandboxNetworkPolicyGenerationAnnotation)
				delete(pod, sandboxNetworkPolicyAuthorityAnnotation)
			} else if tc.generation != "" {
				pod[sandboxNetworkPolicyGenerationAnnotation] = tc.generation
			}
			if tc.templateAnn {
				pod[sandboxTemplateNetworkPolicyAnnotation] = guardedPolicy
			}
			if _, err := runGuardedPod(t, client, pod); err != nil {
				t.Fatalf("Create: %v", err)
			}
			request := client.createReqs[0]
			own, inherited := request.GetNetworkPolicy(), request.GetTemplateNetworkPolicy()
			if (own != nil) != (tc.annotated && !tc.inherit) || (inherited != nil) != tc.inherit {
				t.Fatalf("network_policy = %v, template_network_policy = %v", own, inherited)
			}
			if !tc.inherit {
				if request.GetTemplateNetworkPolicyGeneration() != 0 || request.GetTemplateNetworkPolicyAuthority() != netpb.PolicyAuthority_POLICY_AUTHORITY_UNSPECIFIED {
					t.Fatalf("a request without a template default names one: %v", request)
				}
				return
			}
			if request.GetTemplateNetworkPolicyGeneration() != 3 || request.GetTemplateNetworkPolicyAuthority() != netpb.PolicyAuthority_POLICY_AUTHORITY_CLUSTER || request.GetExpectedPolicyRef() != tc.ref {
				t.Fatalf("template default = generation %d, authority %v, reference %q", request.GetTemplateNetworkPolicyGeneration(), request.GetTemplateNetworkPolicyAuthority(), request.GetExpectedPolicyRef())
			}
			if request.GetNetworkPolicyGeneration() != 0 || request.GetNetworkPolicyAuthority() != netpb.PolicyAuthority_POLICY_AUTHORITY_UNSPECIFIED {
				t.Fatalf("a request without a policy of its own names one: %v", request)
			}
		})
	}
}

// A template-scope reference requires either the pooled template-policy
// annotation (without sandbox network-policy annotations) or generation 0.
func TestWarmSlotTemplatePolicyValidation(t *testing.T) {
	slot := map[string]string{sandboxPoolSlotIDAnnotation: "019f8000-0000-7000-8000-000000000042"}
	for _, tc := range []struct {
		name  string
		build func() map[string]string
		want  string
	}{
		{
			name: "pooled slot with template ref and nonzero generation",
			build: func() map[string]string {
				a := withRef(templatePolicyRef("3"))
				maps.Copy(a, slot)
				pod := coldPod(a)
				pod[sandboxNetworkPolicyGenerationAnnotation] = "2"
				return pod
			},
			want: sandboxNetworkPolicyGenerationAnnotation + " must be 0",
		},
		{
			name: "non-pooled Pod with template ref and nonzero generation",
			build: func() map[string]string {
				pod := coldPod(withRef(templatePolicyRef("3")))
				pod[sandboxNetworkPolicyGenerationAnnotation] = "2"
				return pod
			},
			want: sandboxNetworkPolicyGenerationAnnotation + " must be 0",
		},
		{
			name: "template-policy annotation without pool-slot-id",
			build: func() map[string]string {
				pod := coldPod(withRef(templatePolicyRef("3")))
				delete(pod, sandboxNetworkPolicyAnnotation)
				delete(pod, sandboxNetworkPolicyGenerationAnnotation)
				delete(pod, sandboxNetworkPolicyAuthorityAnnotation)
				pod[sandboxTemplateNetworkPolicyAnnotation] = guardedPolicy
				return pod
			},
			want: sandboxTemplateNetworkPolicyAnnotation + " requires " + sandboxPoolSlotIDAnnotation,
		},
		{
			name: "template-policy annotation combined with network-policy",
			build: func() map[string]string {
				a := withRef(templatePolicyRef("3"))
				maps.Copy(a, slot)
				pod := coldPod(a)
				pod[sandboxTemplateNetworkPolicyAnnotation] = guardedPolicy
				return pod
			},
			want: sandboxTemplateNetworkPolicyAnnotation + " cannot be set with " + sandboxNetworkPolicyAnnotation,
		},
		{
			name: "template-policy annotation with sandbox-scope ref",
			build: func() map[string]string {
				a := withRef(sandboxPolicyRef("2"))
				maps.Copy(a, slot)
				pod := coldPod(a)
				delete(pod, sandboxNetworkPolicyAnnotation)
				delete(pod, sandboxNetworkPolicyGenerationAnnotation)
				delete(pod, sandboxNetworkPolicyAuthorityAnnotation)
				pod[sandboxTemplateNetworkPolicyAnnotation] = guardedPolicy
				return pod
			},
			want: sandboxTemplateNetworkPolicyAnnotation + " requires a template-scope",
		},
		{
			name: "template-policy annotation without expected ref",
			build: func() map[string]string {
				a := withExecution()
				maps.Copy(a, slot)
				pod := coldPod(a)
				delete(pod, sandboxNetworkPolicyAnnotation)
				delete(pod, sandboxNetworkPolicyGenerationAnnotation)
				delete(pod, sandboxNetworkPolicyAuthorityAnnotation)
				pod[sandboxTemplateNetworkPolicyAnnotation] = guardedPolicy
				return pod
			},
			want: sandboxTemplateNetworkPolicyAnnotation + " requires a template-scope",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := &guardedClient{creates: []guardedCall{{accepted: templatePolicyRef("3")}}}
			_, err := runGuardedPod(t, client, tc.build())
			if status.Code(err) != codes.InvalidArgument || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("Create: got %v, want InvalidArgument containing %q", err, tc.want)
			}
			if client.count("create") != 0 {
				t.Fatalf("calls = %v, want no create call", client.calls)
			}
		})
	}
}

// A slot whose template default Sandbox Manager can't yet confirm is retried
// within the budget; one it refuses for good fails after one Create.
func TestWarmSlotCreateRefusals(t *testing.T) {
	behind := guardedCall{err: status.Error(codes.Unavailable, "the template's policy isn't there yet"), trailer: marked(templatePolicyDependencyTrailer)}
	local := guardedCall{err: status.Error(codes.FailedPrecondition, "the template default is set on this node")}
	for _, tc := range []struct {
		name        string
		script      []guardedCall
		want        codes.Code
		wantCreates func(int) bool
	}{
		{"behind, then accepted", []guardedCall{behind, behind, {accepted: templatePolicyRef("3")}}, codes.OK, func(n int) bool { return n == 3 }},
		{"behind past the budget", []guardedCall{behind}, codes.Unavailable, func(n int) bool { return n > 1 }},
		{"set on the node", []guardedCall{local}, codes.FailedPrecondition, func(n int) bool { return n == 1 }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			shortRetries(t, 60*time.Millisecond)
			client := &guardedClient{creates: tc.script}
			annotations := withRef(templatePolicyRef("3"))
			annotations[sandboxPoolSlotIDAnnotation] = "019f8000-0000-7000-8000-000000000042"
			pod := coldPod(annotations)
			delete(pod, sandboxNetworkPolicyAnnotation)
			delete(pod, sandboxNetworkPolicyGenerationAnnotation)
			delete(pod, sandboxNetworkPolicyAuthorityAnnotation)
			pod[sandboxTemplateNetworkPolicyAnnotation] = guardedPolicy
			_, err := runGuardedPod(t, client, pod)
			if status.Code(err) != tc.want || !tc.wantCreates(client.count("create")) {
				t.Fatalf("Create: %v after %d creates, want %v", err, client.count("create"), tc.want)
			}
		})
	}
}

// A guarded Create that sandbox-manager doesn't serve fails with
// FailedPrecondition: nothing ran, so nothing is deleted or woken.
func TestGuardedCreateUnserved(t *testing.T) {
	client := &guardedClient{unserved: true}
	_, err := runGuardedPod(t, client, coldPod(withRef(sandboxPolicyRef("2"))))
	if status.Code(err) != codes.FailedPrecondition || !strings.Contains(err.Error(), "doesn't serve GuardedCreate") {
		t.Fatalf("Create: got %v, want FailedPrecondition naming GuardedCreate", err)
	}
	if got := strings.Join(client.calls, ","); got != "create" {
		t.Fatalf("calls = %s, want only the create", got)
	}
}

// A sandbox-manager that serves GuardedCreate but not GuardedWake fails an
// annotated Pod's Wake with FailedPrecondition, after one GuardedWake call
// and no plain Wake, and the sandbox the Create made is deleted.
func TestGuardedWakeUnserved(t *testing.T) {
	client := &guardedClient{creates: []guardedCall{{accepted: sandboxPolicyRef("2")}}, unservedWake: true}
	_, err := runGuardedPod(t, client, coldPod(withRef(sandboxPolicyRef("2"))))
	if status.Code(err) != codes.FailedPrecondition || !strings.Contains(err.Error(), "doesn't serve GuardedWake") || !strings.Contains(err.Error(), guardedPodUID) {
		t.Fatalf("Create: got %v, want FailedPrecondition naming GuardedWake and the pod UID", err)
	}
	if got := strings.Join(client.guarded, ","); got != "GuardedCreate,GuardedWake,DeleteExecution" {
		t.Fatalf("guarded calls = %s, want GuardedCreate,GuardedWake,DeleteExecution", got)
	}
	if client.count("wake") != 1 {
		t.Fatalf("calls = %v, want one wake", client.calls)
	}
}

// An annotated Pod that doesn't name its whole execution is refused before
// any call.
func TestGuardedPodNamesItsExecution(t *testing.T) {
	for _, missing := range []string{sandboxExecutionGenerationAnnotation, sandboxRouteGenerationAnnotation, sandboxActivationAttemptIDAnnotation} {
		t.Run(missing, func(t *testing.T) {
			pod := coldPod(withRef(sandboxPolicyRef("2")))
			delete(pod, missing)
			client := &guardedClient{}
			_, err := runGuardedPod(t, client, pod)
			if status.Code(err) != codes.InvalidArgument || !strings.Contains(err.Error(), "must name its execution") {
				t.Fatalf("Create: got %v, want InvalidArgument", err)
			}
			if len(client.calls) != 0 {
				t.Fatalf("calls = %v, want none", client.calls)
			}
		})
	}
}

// An annotated Pod's pod UID is kubelet's: a Pod without it, or whose
// space.pplx.net/pod-uid names another UID, is refused before any call, and
// every route identity it sends, and its execution, carry kubelet's UID. An
// unannotated Pod still sends space.pplx.net/pod-uid.
func TestGuardedPodUIDIsKubelets(t *testing.T) {
	for _, tc := range []struct {
		name       string
		annotate   func(map[string]string)
		refused    string // "" for a Pod that is created
		wantPodUID string
	}{
		{"space.pplx.net/pod-uid names another UID", func(a map[string]string) { a[sandboxPodUIDAnnotation] = "pod-previous" }, "not kubelet's pod UID", ""},
		{"no kubelet UID", func(a map[string]string) { delete(a, kubernetesCriSandboxUIDAnnotation) }, "needs " + kubernetesPodUIDAnnotation, ""},
		{"space.pplx.net/pod-uid absent", func(a map[string]string) { delete(a, sandboxPodUIDAnnotation) }, "", guardedPodUID},
		{"both name the same UID", func(map[string]string) {}, "", guardedPodUID},
		{"unannotated Pod", func(a map[string]string) {
			delete(a, sandboxExpectedNetworkPolicyRefAnnotation)
			a[sandboxPodUIDAnnotation] = "pod-control-plane"
		}, "", "pod-control-plane"},
	} {
		for _, kind := range []string{"created", "reused", "checkpoint restore"} {
			t.Run(tc.name+", "+kind, func(t *testing.T) {
				annotations := withRef(sandboxPolicyRef("2"))
				tc.annotate(annotations)
				_, annotated := annotations[sandboxExpectedNetworkPolicyRefAnnotation]
				call := guardedCall{reused: kind == "reused"}
				if annotated {
					call.accepted = sandboxPolicyRef("2")
				}
				client := &guardedClient{creates: []guardedCall{call}, starts: []guardedCall{call}, rowID: execution(tc.wantPodUID, 1, guardedAttemptID)}
				pod := coldPod(annotations)
				if kind == "checkpoint restore" {
					pod = startPod(kind, annotations)
				}
				svc, err := runGuardedPod(t, client, pod)
				if tc.refused != "" {
					if status.Code(err) != codes.InvalidArgument || !strings.Contains(err.Error(), tc.refused) || len(client.calls) != 0 || client.stateCalls != 0 {
						t.Fatalf("err = %v, calls = %v, %d State reads; want InvalidArgument with %q and no calls", err, client.calls, client.stateCalls, tc.refused)
					}
					return
				}
				if err != nil {
					t.Fatalf("Create error = %v", err)
				}
				var sent []*gatewaypb.SpaceApiRouteIdentity
				for _, r := range client.createReqs {
					sent = append(sent, r.GetRouteIdentity())
				}
				for _, r := range client.startReqs {
					sent = append(sent, r.GetRouteIdentity())
				}
				for _, r := range client.wakeReqs {
					sent = append(sent, r.GetStartContext().GetRouteIdentity())
				}
				creates, starts, wakes := 1, 0, 1
				if kind == "checkpoint restore" {
					creates, starts, wakes = 0, 1, 0
				}
				if client.count("create") != creates || client.count("start") != starts || client.count("wake") != wakes || len(sent) != creates+starts+wakes {
					t.Fatalf("calls = %v, want %d Create, %d Start and %d Wake", client.calls, creates, starts, wakes)
				}
				for _, id := range sent {
					if id.GetPodUid() != tc.wantPodUID {
						t.Fatalf("calls = %v sent pod UID %q, want %q", client.calls, id.GetPodUid(), tc.wantPodUID)
					}
				}
				execution := svc.tasks["guarded"].execution
				switch {
				case annotated && execution == nil:
					t.Fatal("annotated Pod recorded no execution")
				case annotated && execution.podUID != tc.wantPodUID:
					t.Fatalf("execution pod UID = %q, want %q", execution.podUID, tc.wantPodUID)
				case !annotated && execution != nil:
					t.Fatalf("unannotated Pod recorded execution %+v", execution)
				}
			})
		}
	}
}

// A row this request created that answers no acknowledgement, or names
// another policy, is deleted before any Wake; a reused row without an
// acknowledgement is refused and kept.
func TestGuardedCreateWithoutConfirmation(t *testing.T) {
	shortRetries(t, 50*time.Millisecond)
	for _, tc := range []struct {
		name        string
		answer      guardedCall
		wantDeletes int
		wantCreates int
		wantMessage string
	}{
		{"missing acknowledgement", guardedCall{}, 1, 1, "didn't acknowledge"},
		{"another policy", guardedCall{accepted: sandboxPolicyRef("1")}, 1, 1, "not expected policy reference"},
		{"unparseable answer", guardedCall{accepted: "cluster:sandbox"}, 1, 1, "not expected policy reference"},
		{"reused, missing acknowledgement", guardedCall{reused: true}, 0, 1, "didn't acknowledge"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := &guardedClient{creates: []guardedCall{tc.answer}}
			_, err := runGuardedPod(t, client, coldPod(withRef(sandboxPolicyRef("2"))))
			if status.Code(err) != codes.FailedPrecondition || !strings.Contains(err.Error(), tc.wantMessage) {
				t.Fatalf("Create: got %v, want FailedPrecondition with %q", err, tc.wantMessage)
			}
			if len(client.deletes) != tc.wantDeletes || client.count("wake") != 0 || client.count("create") != tc.wantCreates {
				t.Fatalf("calls = %v, want %d deletes, %d creates and no wake", client.calls, tc.wantDeletes, tc.wantCreates)
			}
			if tc.wantDeletes == 1 && (client.deletes[0] != guardedSandboxID || !strings.Contains(err.Error(), "the created sandbox's deletion was requested") || strings.Contains(err.Error(), "was deleted")) {
				t.Fatalf("deleted %v, err = %v", client.deletes, err)
			}
		})
	}
	// The cleanup reads the row until its 30 seconds end, on synctest's clock.
	t.Run("failed cleanup", inBubble(func(t *testing.T) {
		client := &guardedClient{creates: []guardedCall{{}}, deleteErr: status.Error(codes.Unavailable, "delete failed")}
		_, err := runGuardedPod(t, client, coldPod(withRef(sandboxPolicyRef("2"))))
		if status.Code(err) != codes.FailedPrecondition || !strings.Contains(err.Error(), "may remain: its cleanup Delete failed") || strings.Contains(err.Error(), "deletion was requested") || strings.Contains(err.Error(), "was deleted") {
			t.Fatalf("failed cleanup: err = %v", err)
		}
	}))
}

// A reused row that holds another policy is retried within the budget and
// never deleted, whether it's refused with the marker or answered with
// another policy.
func TestGuardedCreateRetriesAReusedRow(t *testing.T) {
	stale := guardedCall{accepted: sandboxPolicyRef("1"), reused: true}
	accepted := guardedCall{accepted: sandboxPolicyRef("2"), reused: true}
	for _, tc := range []struct {
		name     string
		script   []guardedCall
		wantErr  bool
		wantText string
	}{
		{"marker, then accepted", []guardedCall{mismatch(), mismatch(), accepted}, false, ""},
		{"another answer, then accepted", []guardedCall{stale, accepted}, false, ""},
		{"marker past the budget", []guardedCall{mismatch()}, true, "the existing sandbox holds another network policy"},
		{"another answer past the budget", []guardedCall{stale}, true, "isn't the Pod's reference"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			shortRetries(t, 60*time.Millisecond)
			client := &guardedClient{creates: tc.script, rowID: guardedExecution()}
			started := time.Now()
			_, err := runGuardedPod(t, client, coldPod(withRef(sandboxPolicyRef("2"))))
			withinTheBudget(t, started)
			if tc.wantErr {
				if status.Code(err) != codes.FailedPrecondition || !strings.Contains(err.Error(), tc.wantText) {
					t.Fatalf("Create: got %v, want FailedPrecondition with %q", err, tc.wantText)
				}
				if client.count("create") < 2 || client.count("wake") != 0 {
					t.Fatalf("calls = %v, want retries and no wake", client.calls)
				}
			} else {
				if err != nil {
					t.Fatalf("Create: %v", err)
				}
				if client.count("create") != len(tc.script) || client.count("wake") != 1 {
					t.Fatalf("calls = %v", client.calls)
				}
			}
			if len(client.deletes) != 0 {
				t.Fatalf("deleted a reused row: %v", client.calls)
			}
		})
	}
}

// Forward rules travel only with a reference, in the guarded Create.
func TestGuardedCreateCarriesForwardRules(t *testing.T) {
	policy := `{"version":"v1","egress":{"default_action":"deny","allow":[{"domain":"api.example.test"}],"forward_rules":[{"rule_id":"r1","destination":{"exact_host":"api.example.test"},"target":{"host":"proxy.example.net"}}]},"tls_interception":"on"}`
	client := &guardedClient{}
	pod := coldPod(withExecution())
	pod[sandboxNetworkPolicyAnnotation] = policy
	if _, err := runGuardedPod(t, client, pod); status.Code(err) != codes.InvalidArgument || len(client.calls) != 0 {
		t.Fatalf("without a reference: err = %v, calls = %v", err, client.calls)
	}
	client = &guardedClient{creates: []guardedCall{{accepted: sandboxPolicyRef("2")}}}
	pod[sandboxExpectedNetworkPolicyRefAnnotation] = sandboxPolicyRef("2")
	if _, err := runGuardedPod(t, client, pod); err != nil {
		t.Fatalf("with a reference: %v", err)
	}
	request := client.createReqs[0]
	if len(request.GetNetworkPolicy().GetEgressForwardRules()) != 1 || request.GetExpectedPolicyRef() != sandboxPolicyRef("2") {
		t.Fatalf("create = %v", request)
	}
}

// A reference that can't name this Pod's policy, or one without the policy
// it names, is InvalidArgument before any call.
func TestGuardedPodRefusesAnUnusableReference(t *testing.T) {
	for _, tc := range []struct {
		name string
		pod  map[string]string
	}{
		{"empty", coldPod(withRef(""))},
		{"malformed", coldPod(withRef("cluster:sandbox:" + guardedSandboxID))},
		{"short digest", coldPod(withRef("cluster:sandbox:" + guardedSandboxID + ":generation:2:sha256:abc"))},
		{"local", coldPod(withRef("local:sandbox:" + guardedSandboxID + ":sha256:" + guardedDigest))},
		{"no-identity", coldPod(withRef("no-identity"))},
		{"another sandbox", coldPod(withRef("cluster:sandbox:019f8000-0000-7000-8000-000000000009:generation:2:sha256:" + guardedDigest))},
		{"another template", coldPod(withRef("cluster:template:other:generation:3:sha256:" + guardedDigest))},
		{"another generation", coldPod(withRef(sandboxPolicyRef("3")))},
		{"start, another sandbox", startPod("checkpoint restore", withRef("cluster:sandbox:019f8000-0000-7000-8000-000000000009:generation:2:sha256:"+guardedDigest))},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := &guardedClient{}
			_, err := runGuardedPod(t, client, tc.pod)
			if status.Code(err) != codes.InvalidArgument {
				t.Fatalf("Create: got %v, want InvalidArgument", err)
			}
			if len(client.calls) != 0 {
				t.Fatalf("calls = %v, want none", client.calls)
			}
		})
	}
	// A cold Pod that names its whole execution still needs the policy body.
	pod := coldPod(withRef(sandboxPolicyRef("2")))
	delete(pod, sandboxNetworkPolicyAnnotation)
	delete(pod, sandboxNetworkPolicyGenerationAnnotation)
	client := &guardedClient{}
	want := sandboxExpectedNetworkPolicyRefAnnotation + " requires " + sandboxNetworkPolicyAnnotation
	if _, err := runGuardedPod(t, client, pod); status.Code(err) != codes.InvalidArgument || !strings.Contains(err.Error(), want) || len(client.calls) != 0 {
		t.Fatalf("without a policy: err = %v, calls = %v, want InvalidArgument with %q and no calls", err, client.calls, want)
	}
	// A Start keeps the stored policy, so its Pod needs no policy body.
	client = &guardedClient{starts: []guardedCall{{accepted: sandboxPolicyRef("2")}}}
	if _, err := runGuardedPod(t, client, startPod("checkpoint restore", withRef(sandboxPolicyRef("2")))); err != nil {
		t.Fatalf("Start without a policy body: %v", err)
	}
}

// A Pod without the annotation, and a runtime upgrade with one, send exactly
// the requests they sent before, with no probe and no call options; the
// reference is the only difference a guarded Pod makes.
func TestPodsWithoutAReferenceAreUnchanged(t *testing.T) {
	same := func(t *testing.T, plain, guarded proto.Message) {
		t.Helper()
		guarded = proto.Clone(guarded)
		switch request := guarded.(type) {
		case *pb.CreateRequest:
			request.ExpectedPolicyRef = ""
		case *pb.StartRequest:
			request.ExpectedPolicyRef = ""
		}
		options := proto.MarshalOptions{Deterministic: true}
		a, _ := options.Marshal(plain)
		b, _ := options.Marshal(guarded)
		if !bytes.Equal(a, b) {
			t.Fatalf("requests differ beyond the reference:\n%v\n%v", plain, guarded)
		}
	}
	unguarded := func(t *testing.T, client *guardedClient) {
		t.Helper()
		if client.count("probe") != 0 || client.callOptions != 0 || len(client.guarded) != 0 {
			t.Fatalf("calls = %v (guarded %v) with %d call options, want plain methods and no options", client.calls, client.guarded, client.callOptions)
		}
	}
	t.Run("cold create and wake", func(t *testing.T) {
		plain := &guardedClient{}
		if _, err := runGuardedPod(t, plain, coldPod(withExecution())); err != nil {
			t.Fatal(err)
		}
		unguarded(t, plain)
		if plain.createReqs[0].GetExpectedPolicyRef() != "" {
			t.Fatal("an unguarded create carries a reference")
		}
		guarded := &guardedClient{creates: []guardedCall{{accepted: sandboxPolicyRef("2")}}}
		if _, err := runGuardedPod(t, guarded, coldPod(withRef(sandboxPolicyRef("2")))); err != nil {
			t.Fatal(err)
		}
		same(t, plain.createReqs[0], guarded.createReqs[0])
		// The Wake carries no reference either way.
		same(t, plain.wakeReqs[0], guarded.wakeReqs[0])
	})
	for _, kind := range startPodKinds {
		t.Run(kind, func(t *testing.T) {
			plain := &guardedClient{}
			if _, err := runGuardedPod(t, plain, startPod(kind, withExecution())); err != nil {
				t.Fatal(err)
			}
			unguarded(t, plain)
			guarded := &guardedClient{starts: []guardedCall{{accepted: sandboxPolicyRef("2")}}}
			if _, err := runGuardedPod(t, guarded, startPod(kind, withRef(sandboxPolicyRef("2")))); err != nil {
				t.Fatal(err)
			}
			same(t, plain.startReqs[0], guarded.startReqs[0])
		})
	}
	t.Run("runtime upgrade", func(t *testing.T) {
		plain := &guardedClient{}
		if _, err := runGuardedPod(t, plain, runtimeUpgradeAnnotationsFor("stopped", false)); err != nil {
			t.Fatal(err)
		}
		guarded := &guardedClient{}
		// Not even a malformed reference stops an upgrade: it's never read.
		pod := runtimeUpgradeAnnotationsFor("stopped", false)
		pod[sandboxExpectedNetworkPolicyRefAnnotation] = "not a reference"
		if _, err := runGuardedPod(t, guarded, pod); err != nil {
			t.Fatal(err)
		}
		unguarded(t, plain)
		unguarded(t, guarded)
		if guarded.upgradeReqs[0].GetStart().GetExpectedPolicyRef() != "" {
			t.Fatal("the upgrade's Start carries a reference")
		}
		options := proto.MarshalOptions{Deterministic: true}
		a, _ := options.Marshal(plain.upgradeReqs[0])
		b, _ := options.Marshal(guarded.upgradeReqs[0])
		if !bytes.Equal(a, b) {
			t.Fatal("the upgrade's request changed")
		}
	})
}

// Every Start Pod sends GuardedStart with the reference and no capability
// read first; a seeded row's answer confirms a template reference.
func TestGuardedStart(t *testing.T) {
	seed := "cluster:sandbox:" + guardedSandboxID + ":generation:0:sha256:" + guardedDigest
	for _, kind := range startPodKinds {
		for name, answer := range map[string]string{"equal": sandboxPolicyRef("2"), "newer": sandboxPolicyRef("5")} {
			t.Run(kind+"/"+name, func(t *testing.T) {
				client := &guardedClient{starts: []guardedCall{{accepted: answer}}}
				if _, err := runGuardedPod(t, client, startPod(kind, withRef(sandboxPolicyRef("2")))); err != nil {
					t.Fatalf("Create: %v", err)
				}
				if client.count("probe") != 0 || client.guarded[0] != "GuardedStart" || client.count("start") != 1 || client.startReqs[0].GetExpectedPolicyRef() != sandboxPolicyRef("2") {
					t.Fatalf("calls = %v, start = %v", client.calls, client.startReqs)
				}
			})
		}
		t.Run(kind+"/seeded row", func(t *testing.T) {
			client := &guardedClient{starts: []guardedCall{{accepted: seed}}}
			if _, err := runGuardedPod(t, client, startPod(kind, withRef(templatePolicyRef("3")))); err != nil {
				t.Fatalf("Create: %v", err)
			}
			if client.count("stop") != 0 || client.count("teardown-suspend") != 0 {
				t.Fatalf("tore down a confirmed restore: %v", client.calls)
			}
		})
	}
	for _, kind := range startPodKinds {
		client := &guardedClient{unserved: true}
		_, err := runGuardedPod(t, client, startPod(kind, withRef(sandboxPolicyRef("2"))))
		if status.Code(err) != codes.FailedPrecondition || !strings.Contains(err.Error(), "doesn't serve GuardedStart") {
			t.Fatalf("%s unserved: err = %v", kind, err)
		}
		if client.count("start") != 1 || client.count("stop") != 0 || client.count("delete") != 0 || client.count("teardown-suspend") != 0 {
			t.Fatalf("%s unserved: calls = %v, want one start and no teardown", kind, client.calls)
		}
	}
}

// A Start refused with the mismatch marker is retried until the delivery
// lands.
func TestGuardedStartWaitsForDelivery(t *testing.T) {
	shortRetries(t, time.Second)
	for _, kind := range []string{"checkpoint restore", "stopped materialization"} {
		t.Run(kind, func(t *testing.T) {
			client := &guardedClient{starts: []guardedCall{mismatch(), mismatch(), {accepted: sandboxPolicyRef("2")}}}
			svc, err := runGuardedPod(t, client, startPod(kind, withRef(sandboxPolicyRef("2"))))
			if err != nil {
				t.Fatalf("Create: %v", err)
			}
			if client.count("start") != 3 || client.count("delete") != 0 || client.count("stop") != 0 {
				t.Fatalf("calls = %v", client.calls)
			}
			task := svc.tasks["guarded"]
			if task == nil {
				t.Fatal("task not registered")
			}
			if kind == "stopped materialization" && !task.materializedStopped {
				t.Fatalf("task = %+v, want materialized stopped", task)
			}
		})
	}
}

// A Start still refused with the mismatch marker once the budget runs out
// fails with the mismatch message.
func TestGuardedStartMismatchPastTheBudget(t *testing.T) {
	shortRetries(t, 50*time.Millisecond)
	client := &guardedClient{starts: []guardedCall{mismatch()}}
	started := time.Now()
	svc, err := runGuardedPod(t, client, startPod("checkpoint restore", withRef(sandboxPolicyRef("2"))))
	withinTheBudget(t, started)
	if status.Code(err) != codes.FailedPrecondition || !strings.Contains(err.Error(), "didn't reach expected policy reference") {
		t.Fatalf("Create: got %v", err)
	}
	if client.count("start") < 2 || client.count("delete") != 0 || client.count("stop") != 0 || client.count("teardown-suspend") != 0 {
		t.Fatalf("calls = %v", client.calls)
	}
	if len(svc.tasks) != 0 {
		t.Fatal("a failed Start registered its task")
	}
}

// The loop stops when the call's context ends, inside the budget.
func TestGuardedRetryStopsWithTheContext(t *testing.T) {
	shortRetries(t, time.Minute)
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	attempts := 0
	started := time.Now()
	err := retryGuardedPolicy(ctx, func(context.Context) error {
		attempts++
		return &errGuardedRetry{err: status.Error(codes.FailedPrecondition, "mismatch"), message: "still mismatched"}
	})
	if status.Code(err) != codes.FailedPrecondition || !strings.Contains(err.Error(), "still mismatched") {
		t.Fatalf("err = %v", err)
	}
	if elapsed := time.Since(started); elapsed > 5*time.Second || attempts < 2 {
		t.Fatalf("ran %s with %d attempts", elapsed, attempts)
	}
}

// The loop stops when the budget runs out, well before the call's context
// ends.
func TestGuardedRetryStopsAtTheBudget(t *testing.T) {
	shortRetries(t, 50*time.Millisecond)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	attempts := 0
	err := retryGuardedPolicy(ctx, func(context.Context) error {
		attempts++
		return &errGuardedRetry{err: status.Error(codes.FailedPrecondition, "mismatch"), message: "still mismatched"}
	})
	if status.Code(err) != codes.FailedPrecondition || !strings.Contains(err.Error(), "still mismatched") {
		t.Fatalf("err = %v", err)
	}
	if ctx.Err() != nil || attempts < 2 {
		t.Fatalf("stopped with the context (%v) after %d attempts, want the budget", ctx.Err(), attempts)
	}
}

// A refusal marked as an unreadable template default is retried on the
// listed codes only.
func TestGuardedDependencyRefusalIsRetried(t *testing.T) {
	shortRetries(t, time.Second)
	dependency := func(code codes.Code) guardedCall {
		return guardedCall{err: status.Error(code, "template default unavailable"), trailer: marked(templatePolicyDependencyTrailer)}
	}
	retried := map[codes.Code]bool{codes.Internal: true, codes.DeadlineExceeded: true, codes.Unavailable: true, codes.Aborted: true}
	for code := codes.Canceled; code <= codes.Unauthenticated; code++ {
		want, calls := "retried", 2
		if !retried[code] {
			want, calls = "terminal", 1
		}
		t.Run(code.String()+"/create/"+want, func(t *testing.T) {
			client := &guardedClient{creates: []guardedCall{dependency(code), {accepted: sandboxPolicyRef("2")}}}
			_, err := runGuardedPod(t, client, coldPod(withRef(sandboxPolicyRef("2"))))
			if (err == nil) != retried[code] || client.count("create") != calls || client.count("delete") != 0 {
				t.Fatalf("err = %v, calls = %v", err, client.calls)
			}
		})
		t.Run(code.String()+"/start/"+want, func(t *testing.T) {
			client := &guardedClient{starts: []guardedCall{dependency(code), {accepted: sandboxPolicyRef("2")}}}
			_, err := runGuardedPod(t, client, startPod("checkpoint restore", withRef(sandboxPolicyRef("2"))))
			if (err == nil) != retried[code] || client.count("start") != calls || client.count("delete") != 0 {
				t.Fatalf("err = %v, calls = %v", err, client.calls)
			}
		})
	}
	for name, answer := range map[string]guardedCall{
		"internal without the marker": {err: status.Error(codes.Internal, "boom")},
		"marker on another code":      {err: status.Error(codes.InvalidArgument, "bad"), trailer: marked(templatePolicyDependencyTrailer)},
	} {
		t.Run(name, func(t *testing.T) {
			client := &guardedClient{creates: []guardedCall{answer, {accepted: sandboxPolicyRef("2")}}}
			if _, err := runGuardedPod(t, client, coldPod(withRef(sandboxPolicyRef("2")))); err == nil || client.count("create") != 1 || client.count("delete") != 0 {
				t.Fatalf("err = %v, calls = %v", err, client.calls)
			}
		})
	}
	shortRetries(t, 30*time.Millisecond)
	client := &guardedClient{creates: []guardedCall{dependency(codes.Unavailable)}}
	started := time.Now()
	_, err := runGuardedPod(t, client, coldPod(withRef(sandboxPolicyRef("2"))))
	withinTheBudget(t, started)
	if status.Code(err) != codes.Unavailable || !strings.Contains(err.Error(), "default network policy") || client.count("delete") != 0 {
		t.Fatalf("past the budget: err = %v, calls = %v", err, client.calls)
	}
}

// A refusal marked as needing a reference for a cluster write, and the
// refusal a cold create meets when the node's template default is under
// local authority, are terminal: neither is retried nor deleted.
func TestGuardedTerminalRefusals(t *testing.T) {
	shortRetries(t, time.Second)
	writeRequired := guardedCall{err: status.Error(codes.FailedPrecondition, "a cluster policy write needs a reference"), trailer: marked(guardedPolicyWriteRequiredTrailer)}
	localDefault := guardedCall{err: status.Error(codes.FailedPrecondition, "the node's template default network policy is under local authority, so a sandbox inheriting it can't hold the cluster policy the expected policy reference names")}
	for name, answer := range map[string]guardedCall{"write required": writeRequired, "local template default": localDefault} {
		t.Run(name+"/create", func(t *testing.T) {
			client := &guardedClient{creates: []guardedCall{answer, {accepted: sandboxPolicyRef("2")}}}
			_, err := runGuardedPod(t, client, coldPod(withRef(sandboxPolicyRef("2"))))
			if status.Code(err) != codes.FailedPrecondition || client.count("create") != 1 || client.count("delete") != 0 || client.count("wake") != 0 {
				t.Fatalf("err = %v, calls = %v", err, client.calls)
			}
		})
		t.Run(name+"/start", func(t *testing.T) {
			client := &guardedClient{starts: []guardedCall{answer, {accepted: sandboxPolicyRef("2")}}}
			_, err := runGuardedPod(t, client, startPod("checkpoint restore", withRef(sandboxPolicyRef("2"))))
			if status.Code(err) != codes.FailedPrecondition || client.count("start") != 1 || client.count("delete") != 0 || client.count("stop") != 0 {
				t.Fatalf("err = %v, calls = %v", err, client.calls)
			}
		})
	}
	client := &guardedClient{creates: []guardedCall{writeRequired}}
	if _, err := runGuardedPod(t, client, coldPod(withRef(sandboxPolicyRef("2")))); !strings.Contains(err.Error(), "requires an expected network policy reference") {
		t.Fatalf("write required: err = %v", err)
	}
}

// A launching Start that doesn't confirm the policy runs the Pod's own
// teardown, never Delete; a stopped materialization launched nothing. Both
// fail, and neither is retried.
func TestGuardedStartWithoutConfirmation(t *testing.T) {
	durable := map[string]string{
		sandboxTeardownProtocolAnnotation:    sandboxTeardownProtocolDurableSuspend,
		sandboxExecutionGenerationAnnotation: "2",
	}
	for _, tc := range []struct {
		name, kind, accepted string
		extra                map[string]string
		wantTeardown         string
	}{
		{"legacy stop", "checkpoint restore", "", nil, "stop"},
		{"another policy, legacy stop", "stopped restart", sandboxPolicyRef("1"), nil, "stop"},
		{"generation suspend", "restore-as-new", "", durable, "teardown-suspend"},
		{"stopped materialization", "stopped materialization", "", nil, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := &guardedClient{starts: []guardedCall{{accepted: tc.accepted}}}
			extra := withRef(sandboxPolicyRef("2"))
			for key, value := range tc.extra {
				extra[key] = value
			}
			_, err := runGuardedPod(t, client, startPod(tc.kind, extra))
			if status.Code(err) != codes.FailedPrecondition {
				t.Fatalf("Create: got %v, want FailedPrecondition", err)
			}
			if client.count("start") != 1 || client.count("delete") != 0 {
				t.Fatalf("calls = %v", client.calls)
			}
			for _, teardown := range []string{"stop", "teardown-suspend"} {
				want := 0
				if teardown == tc.wantTeardown {
					want = 1
				}
				if client.count(teardown) != want {
					t.Fatalf("calls = %v, want teardown %q", client.calls, tc.wantTeardown)
				}
			}
		})
	}
}

// A StopExecution refused as not admitted for as long as the row holds this
// execution is sent until the teardown's timeout, and Create then fails with
// the last refusal.
func TestUnconfirmedStartStopRefusedUntilTheTimeout(t *testing.T) {
	shortRetries(t, 50*time.Millisecond)
	t.Run("marked Unavailable", inBubble(func(t *testing.T) {
		client := &guardedClient{starts: []guardedCall{{accepted: ""}}, notAdmitted: math.MaxInt, rowID: guardedExecution()}
		began := time.Now()
		_, err := runGuardedPod(t, client, startPod("checkpoint restore", withRef(sandboxPolicyRef("2"))))
		if elapsed := time.Since(began); elapsed < unconfirmedStartTeardownTimeout || elapsed > guardedPolicyRetryBudget+unconfirmedStartTeardownTimeout {
			t.Fatalf("ran %s, want the teardown's %s timeout", elapsed, unconfirmedStartTeardownTimeout)
		}
		want := "STARTED; its StopExecution wasn't admitted: rpc error: code = Unavailable desc = not admitted"
		if status.Code(err) != codes.FailedPrecondition || !strings.Contains(err.Error(), "may still be running") || !strings.Contains(err.Error(), want) {
			t.Fatalf("err = %v, want FailedPrecondition with %q", err, want)
		}
		if client.count("stop") < 2 || client.count("delete") != 0 {
			t.Fatalf("calls = %v, want repeated stops and no delete", client.calls)
		}
	}))
}

// The Create error says whether the teardown after an unconfirmed Start
// finished. A restoring row is waited on before the stop, since a
// non-blocking checkpoint Start answers while its row is still RESTORING.
func TestUnconfirmedStartReportsItsTeardown(t *testing.T) {
	restoring := pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_RESTORING
	started := pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_STARTED
	shortRetries(t, 50*time.Millisecond)
	transient := status.Error(codes.Unavailable, "sbx-manager restarting")
	stopped := "the sandbox was stopped"
	rowGone := "sandbox-manager no longer has the sandbox"
	// What a generation suspend reports, by sandbox-manager's answer.
	durable := "; sandbox-manager answered that this execution was suspended durably"
	superseded := "; sandbox-manager answered that this execution no longer holds the sandbox"
	deleted := "; sandbox-manager answered that a delete committed for this execution or a newer one"
	stopping := pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_STOPPING
	suspending := pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_SUSPENDING
	paused := pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_PAUSED
	for _, tc := range []struct {
		name      string
		client    *guardedClient
		want      string
		stops     int
		suspends  int
		generated bool
	}{
		{"stopped", &guardedClient{}, stopped, 1, 0, false},
		{"stop admitted, then the row is gone", &guardedClient{gone: true, goneFromRead: 1}, rowGone, 1, 0, false},
		{"marked Unavailable, this execution STARTED, then the row is gone: not sent again", &guardedClient{notAdmitted: 1, rowID: guardedExecution(), gone: true, goneFromRead: 1}, rowGone, 1, 0, false},
		{"the row is gone before the stop", &guardedClient{gone: true}, rowGone, 0, 0, false},
		{"stop refused", &guardedClient{stopErr: status.Error(codes.Internal, "stop failed")}, "may still be running", 1, 0, false},
		{"stop times out", &guardedClient{stopBlocks: true}, "may still be running", 1, 0, false},
		{"stop admitted, row stays STOPPING", &guardedClient{stopLeaves: stopping}, "may still be running", 1, 0, false},
		{"stop admitted, row RESTORING on the next read", &guardedClient{stopLeaves: restoring}, "may still be running", 1, 0, false},
		{"stop's answer lost, row STARTED", &guardedClient{stopErrs: []error{transient}}, "may still be running", 1, 0, false},
		{"marked Unavailable, the row names no execution: not sent again", &guardedClient{notAdmitted: 2}, "STARTED without this execution; its StopExecution wasn't admitted: rpc error: code = Unavailable desc = not admitted", 1, 0, false},
		{"marked Unavailable, this execution STARTED: sent again and admitted", &guardedClient{notAdmitted: 1, rowID: guardedExecution()}, stopped, 2, 0, false},
		{"marked Unavailable twice, this execution STARTED: sent again until admitted", &guardedClient{notAdmitted: 2, rowID: guardedExecution()}, stopped, 3, 0, false},
		{"marked Aborted, this execution STARTED: sent again and admitted", &guardedClient{notAdmitted: 1, notAdmittedCode: codes.Aborted, rowID: guardedExecution()}, stopped, 2, 0, false},
		{"marked Unavailable, then another execution: not sent again", &guardedClient{notAdmitted: 1, rowIDs: []*gatewaypb.SpaceApiRouteIdentity{guardedExecution(), execution("pod-b", 1, "")}}, "now holds another execution", 1, 0, false},
		{"marked FailedPrecondition, this execution STARTED: fails at once", &guardedClient{notAdmitted: 1, notAdmittedCode: codes.FailedPrecondition, rowID: guardedExecution()}, "its StopExecution wasn't admitted: rpc error: code = FailedPrecondition desc = not admitted; the Start may still be running", 1, 0, false},
		{"marked FailedPrecondition, this execution STARTING: fails at once", &guardedClient{notAdmitted: 1, notAdmittedCode: codes.FailedPrecondition, rowID: guardedExecution(), lifecycle: pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_STARTING}, "STARTING for this execution, and its StopExecution wasn't admitted", 1, 0, false},
		{"unmarked Unavailable, this execution STARTED: not sent again", &guardedClient{stopErrs: []error{transient}, rowID: guardedExecution()}, "after its StopExecution answered rpc error: code = Unavailable desc = sbx-manager restarting; it wasn't sent again", 1, 0, false},
		{"OK with no IDs: finished", &guardedClient{noRuntime: true, rowID: guardedExecution()}, "sandbox-manager found no running runtime", 1, 0, false},
		{"suspending, back to paused", &guardedClient{lifecycles: []pb.SandboxLifecycleState{suspending, suspending, paused}}, stopped, 1, 0, false},
		{"suspending, then suspended", &guardedClient{lifecycles: []pb.SandboxLifecycleState{suspending, pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_SUSPENDED}}, stopped, 0, 0, false},
		{"another execution holds the row", &guardedClient{answerID: guardedExecution(), rowID: execution("pod-b", 1, "")}, "another execution", 0, 0, false},
		{"the same execution", &guardedClient{answerID: guardedExecution(), rowID: guardedExecution()}, stopped, 1, 0, false},
		{"marked Aborted, the row names no execution: not sent again", &guardedClient{notAdmitted: 1, notAdmittedCode: codes.Aborted}, "without this execution; its StopExecution wasn't admitted: rpc error: code = Aborted", 1, 0, false},
		{"stop permission denied", &guardedClient{notAdmitted: 1, notAdmittedCode: codes.PermissionDenied}, "didn't run its StopExecution: rpc error: code = PermissionDenied", 1, 0, false},
		{"stop unserved", &guardedClient{stopErr: status.Error(codes.Unimplemented, "unknown method")}, "didn't run its StopExecution: rpc error: code = Unimplemented", 1, 0, false},
		{"stopped with a live process", &guardedClient{stoppedPID: true}, "STOPPED with a live process", 1, 0, false},
		{"stopped, read degraded", &guardedClient{degraded: true, degradedWithExecution: true, rowID: guardedExecution()}, "STOPPED read degraded after its StopExecution was admitted", 1, 0, false},
		{"stopped with no PID, runtime alive", &guardedClient{stoppedAlive: true}, "STOPPED with a live process", 1, 0, false},
		{"already stopped with a live process", &guardedClient{lifecycles: []pb.SandboxLifecycleState{pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_STOPPED}, stoppedPID: true}, "STOPPED with a live process; no StopExecution was sent", 0, 0, false},
		{"suspend unavailable, then done", &guardedClient{teardownErrs: []error{transient}}, durable, 0, 2, true},
		{"suspend deadline exceeded, then done", &guardedClient{teardownErrs: []error{status.Error(codes.DeadlineExceeded, "slow")}}, durable, 0, 2, true},
		{"suspend aborted, then done", &guardedClient{teardownErrs: []error{status.Error(codes.Aborted, "conflict")}}, durable, 0, 2, true},
		{"suspend refused", &guardedClient{teardownErrs: []error{status.Error(codes.FailedPrecondition, "no")}}, "may still be running", 0, 1, true},
		{"suspended durably", &guardedClient{}, durable, 0, 1, true},
		{"superseded", &guardedClient{teardownOutcome: pb.TeardownSuspendOutcome_TEARDOWN_SUSPEND_OUTCOME_SUPERSEDED}, superseded, 0, 1, true},
		{"deleted", &guardedClient{teardownOutcome: pb.TeardownSuspendOutcome_TEARDOWN_SUSPEND_OUTCOME_DELETED}, deleted, 0, 1, true},
		{"restoring, then started", &guardedClient{lifecycles: []pb.SandboxLifecycleState{restoring, restoring, started}}, stopped, 1, 0, false},
		{"still restoring", &guardedClient{lifecycles: []pb.SandboxLifecycleState{restoring}}, "RESTORING", 0, 0, false},
	} {

		t.Run(tc.name, inBubble(func(t *testing.T) {
			tc.client.starts = []guardedCall{{accepted: ""}}
			kind, annotations := "checkpoint restore", withRef(sandboxPolicyRef("2"))
			if tc.generated {
				kind = "restore-as-new"
				annotations[sandboxTeardownProtocolAnnotation] = sandboxTeardownProtocolDurableSuspend
				annotations[sandboxExecutionGenerationAnnotation] = "2"
			}
			began := time.Now()
			_, err := runGuardedPod(t, tc.client, startPod(kind, annotations))
			// The teardown runs detached from the Create's context, for
			// at most its own timeout after the guarded budget.
			if elapsed := time.Since(began); elapsed > guardedPolicyRetryBudget+unconfirmedStartTeardownTimeout {
				t.Fatalf("ran %s, past the budget and the teardown's timeout", elapsed)
			}
			if status.Code(err) != codes.FailedPrecondition || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("err = %v, want FailedPrecondition with %q; calls = %v, states = %d", err, tc.want, tc.client.calls, tc.client.stateCalls)
			}
			finished := []string{stopped, rowGone, durable, superseded, deleted}
			if !slices.Contains(finished, tc.want) && (strings.Contains(err.Error(), stopped) || strings.Contains(err.Error(), "sandbox-manager answered")) {
				t.Fatalf("err = %v reports a teardown that didn't finish", err)
			}
			// Only the answer that ended the suspend is reported.
			for _, other := range []string{durable, superseded, deleted} {
				if other != tc.want && strings.Contains(err.Error(), other) {
					t.Fatalf("err = %v reports %q, not what ended the suspend", err, other)
				}
			}
			if tc.want == rowGone && strings.Contains(err.Error(), stopped) {
				t.Fatalf("err = %v reports the sandbox stopped when it found no row", err)
			}
			if tc.client.count("stop") != tc.stops || tc.client.count("teardown-suspend") != tc.suspends {
				t.Fatalf("calls = %v, want %d stops and %d suspends", tc.client.calls, tc.stops, tc.suspends)
			}
			// The teardown never deletes, and a suspend's answer ends it.
			if n := len(tc.client.calls); tc.client.count("delete") != 0 || (tc.suspends > 0 && tc.client.calls[n-1] != "teardown-suspend") {
				t.Fatalf("calls = %v, want no delete and nothing after the last suspend", tc.client.calls)
			}
			// Every stop is a StopExecution that names the pod UID and
			// execution generation, without the attempt.
			if len(tc.client.stopExecution) != tc.stops {
				t.Fatalf("StopExecution sent %d times, want %d", len(tc.client.stopExecution), tc.stops)
			}
			for _, sent := range tc.client.stopExecution {
				if !proto.Equal(sent, sentExecution()) {
					t.Fatalf("StopExecution named %v, want %v", sent, sentExecution())
				}
			}
			// Each resend follows a State read of its own.
			for i := 1; i < len(tc.client.readsAtStop); i++ {
				if tc.client.readsAtStop[i] <= tc.client.readsAtStop[i-1] {
					t.Fatalf("StopExecution %d sent after reads %v, with no read since the one before", i+1, tc.client.readsAtStop)
				}
			}
		}))
	}
}

// A stopped restart's own admission wait hands a marked refusal to the
// guarded loop at once, and its own timeout is never read as a refusal.
func TestStoppedRestartHandsMarkedRefusalsToTheGuardedLoop(t *testing.T) {
	shortRetries(t, 30*time.Millisecond)
	dependency := guardedCall{err: status.Error(codes.Unavailable, "template default unavailable"), trailer: marked(templatePolicyDependencyTrailer)}
	client := &guardedClient{starts: []guardedCall{dependency}}
	began := time.Now()
	_, err := runGuardedPod(t, client, startPod("stopped restart", withRef(sandboxPolicyRef("2"))))
	withinTheBudget(t, began)
	if status.Code(err) != codes.Unavailable || !strings.Contains(err.Error(), "default network policy") {
		t.Fatalf("err = %v, calls = %v", err, client.calls)
	}

	saved := stoppedCheckpointAdmissionWait
	stoppedCheckpointAdmissionWait = 250 * time.Millisecond
	t.Cleanup(func() { stoppedCheckpointAdmissionWait = saved })
	shortRetries(t, time.Second)
	// Unguarded, every Unavailable is still retried here, marked or not.
	client = &guardedClient{starts: []guardedCall{{err: status.Error(codes.Unavailable, "staging"), trailer: marked(templatePolicyDependencyTrailer)}}}
	request := &pb.StartRequest{SandboxId: guardedSandboxID}
	if _, err := startStoppedCheckpoint(context.Background(), client, request); status.Code(err) != codes.DeadlineExceeded || client.count("start") < 2 {
		t.Fatalf("unguarded: err = %v, calls = %v", err, client.calls)
	}

	client = &guardedClient{starts: []guardedCall{{err: status.Error(codes.Unavailable, "staging"), trailer: metadata.Pairs("x-other", "1")}}}
	request.ExpectedPolicyRef = sandboxPolicyRef("2")
	trailerSeen := metadata.MD{}
	_, err = startStoppedCheckpoint(context.Background(), client, request, grpc.Trailer(&trailerSeen))
	if status.Code(err) != codes.DeadlineExceeded || len(trailerSeen) != 0 || client.count("start") < 2 {
		t.Fatalf("local timeout: err = %v, trailer = %v, calls = %v", err, trailerSeen, client.calls)
	}
	// Each call gets only its own trailer, never the caller's.
	if client.callOptions != client.count("start") {
		t.Fatalf("local timeout: %d call options over %d calls", client.callOptions, client.count("start"))
	}
}

func execution(podUID string, generation int64, attempt string) *gatewaypb.SpaceApiRouteIdentity {
	id := &gatewaypb.SpaceApiRouteIdentity{}
	if podUID != "" {
		id.PodUid = ptr(podUID)
	}
	if generation > 0 {
		id.ExecutionGeneration = ptr(generation)
	}
	if attempt != "" {
		id.ActivationAttemptId = ptr(attempt)
	}
	return id
}

// The StopExecution after an unconfirmed legacy Start (generation 1, so no
// durable teardown) compares the execution the Start asked for with its
// answer and the row: a pod UID or generation that differs in either sends
// nothing, and the attempt counts only when the pod UID and generation don't
// already settle it.
func TestUnconfirmedLegacyStopComparesTheExecution(t *testing.T) {
	shortRetries(t, 50*time.Millisecond)
	const attemptB = "019f8000-0000-7000-8000-0000000000b1"
	for _, tc := range []struct {
		name        string
		answer, row *gatewaypb.SpaceApiRouteIdentity
		stops       int
		// want is in the error; an answer for another execution fails before
		// the policy is read, so before any teardown.
		want string
	}{
		{"answer and row another pod", execution("pod-b", 1, ""), execution("pod-b", 1, ""), 0, "answered pod UID pod-b, not " + guardedPodUID},
		{"row another pod", guardedExecution(), execution("pod-b", 1, ""), 0, "another execution"},
		{"answer another pod", execution("pod-b", 1, ""), guardedExecution(), 0, "answered pod UID pod-b, not " + guardedPodUID},
		{"row another generation", nil, execution(guardedPodUID, 2, ""), 0, "another execution"},
		{"answer another generation", execution(guardedPodUID, 2, ""), guardedExecution(), 0, "answered execution generation 2, not 1"},
		{"attempt differs, no pod UID in the row", nil, execution("", 1, attemptB), 0, "another execution"},
		{"same pod and generation, another attempt", execution(guardedPodUID, 1, attemptB), execution(guardedPodUID, 1, attemptB), 1, "the sandbox was stopped"},
		{"the same execution", guardedExecution(), guardedExecution(), 1, "the sandbox was stopped"},
	} {
		t.Run(tc.name, inBubble(func(t *testing.T) {
			client := &guardedClient{starts: []guardedCall{{accepted: ""}}, answerID: tc.answer, rowID: tc.row}
			_, err := runGuardedPod(t, client, startPod("checkpoint restore", withRef(sandboxPolicyRef("2"))))
			if got := len(client.stopExecution); got != tc.stops || client.count("stop") != tc.stops {
				t.Fatalf("calls = %v, want %d StopExecution; err = %v", client.calls, tc.stops, err)
			}
			if status.Code(err) != codes.FailedPrecondition || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("err = %v, want %q", err, tc.want)
			}
		}))
	}
}

// A degraded read can omit the row's execution. While it does, the shim
// reads again and sends no StopExecution; once a read carries it, the usual
// comparison decides.
func TestUnconfirmedLegacyStopRereadsADegradedRow(t *testing.T) {
	shortRetries(t, 50*time.Millisecond)
	for _, tc := range []struct {
		name   string
		client *guardedClient
		stops  int
		want   string
	}{
		{"never readable", &guardedClient{degraded: true}, 0, "STARTED read degraded without its execution; no StopExecution was sent"},
		{"readable after three reads", &guardedClient{degradedReads: 3, rowID: guardedExecution()}, 1, "the sandbox was stopped"},
		{"readable after three reads, another pod", &guardedClient{degradedReads: 3, rowID: execution("pod-b", 1, "")}, 0, "another execution"},
	} {
		t.Run(tc.name, inBubble(func(t *testing.T) {
			tc.client.starts = []guardedCall{{accepted: ""}}
			_, err := runGuardedPod(t, tc.client, startPod("checkpoint restore", withRef(sandboxPolicyRef("2"))))
			if got := len(tc.client.stopExecution); got != tc.stops {
				t.Fatalf("calls = %v, want %d StopExecution; err = %v", tc.client.calls, tc.stops, err)
			}
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("err = %v, want %q", err, tc.want)
			}
		}))
	}
}

// Inside a guarded attempt, a wait is capped at what remains of the budget,
// not at the whole budget; outside one it's unchanged.
func TestGuardedAttemptWaitTakesWhatRemains(t *testing.T) {
	shortRetries(t, 5*time.Second)
	ctx := context.WithValue(context.Background(), guardedBudgetDeadline{}, time.Now().Add(100*time.Millisecond))
	if got := guardedAttemptWait(ctx, 10*time.Second); got <= 0 || got > 100*time.Millisecond {
		t.Fatalf("wait with 100ms of the budget left = %s", got)
	}
	if got := guardedAttemptWait(ctx, 10*time.Millisecond); got != 10*time.Millisecond {
		t.Fatalf("a wait shorter than the remainder = %s", got)
	}
	if got := guardedAttemptWait(context.Background(), 10*time.Second); got != 10*time.Second {
		t.Fatalf("unguarded wait = %s", got)
	}
}

// inBubble makes a test that runs f in a synctest bubble, after starting the shim's tracer and
// metrics sink outside it: they start once per process, and their background
// goroutines and exporter sockets must not belong to the bubble.
func inBubble(f func(*testing.T)) func(*testing.T) {
	return func(t *testing.T) {
		t.Helper()
		initTracer()
		telemetry()
		synctest.Test(t, f)
	}
}

// lateRetry is a client whose first Start answers a mismatch at once, which
// starts the budget, and whose second spends 1.8 s before another, so the
// next retry starts with about 200 ms left of a 2 s budget; every later Start
// answers then, counted in the returned count. Run inside synctest.Test, the
// 1.8 s passes on the bubble's clock: a late attempt capped at what remains
// ends at 2 s, and one given a fresh wait runs past it.
func lateRetry(then guardedCall) (*guardedClient, *int) {
	var calls, answered int
	return &guardedClient{startFn: func() guardedCall {
		calls++
		switch calls {
		case 1:
			return mismatch()
		case 2:
			time.Sleep(1800 * time.Millisecond)
			return mismatch()
		}
		answered++
		return then
	}}, &answered
}

// The budget starts at the first refusal. A Start whose first attempt runs
// for longer than the whole budget and is then refused is sent again, and
// further refusals end the call one budget after the first.
func TestGuardedBudgetStartsAtTheFirstRefusal(t *testing.T) {
	const first, budget = 5 * time.Second, 2 * time.Second
	for _, tc := range []struct {
		name    string
		then    guardedCall
		code    codes.Code
		elapsed time.Duration
	}{
		{"then accepted", guardedCall{accepted: sandboxPolicyRef("2")}, codes.OK, 0},
		{"refused throughout", mismatch(), codes.FailedPrecondition, first + budget},
	} {
		t.Run(tc.name, inBubble(func(t *testing.T) {
			shortRetries(t, budget)
			calls := 0
			client := &guardedClient{startFn: func() guardedCall {
				calls++
				if calls == 1 {
					time.Sleep(first)
					return mismatch()
				}
				return tc.then
			}}
			began := time.Now()
			_, err := runGuardedPod(t, client, startPod("checkpoint restore", withRef(sandboxPolicyRef("2"))))
			if status.Code(err) != tc.code || calls < 2 {
				t.Fatalf("err = %v after %d Starts, want %s after a retry", err, calls, tc.code)
			}
			if elapsed := time.Since(began); tc.elapsed != 0 && elapsed != tc.elapsed {
				t.Fatalf("ran %s, want %s", elapsed, tc.elapsed)
			}
		}))
	}
}

// A guarded retry that starts late in the budget gets only what remains of it
// for a stopped restart's admission wait, not a fresh wait. The test runs on
// synctest's clock, so the run ends exactly when the budget does.
func TestStoppedRestartAdmissionWaitEndsWithTheGuardedBudget(t *testing.T) {
	inBubble(func(t *testing.T) {
		shortRetries(t, 2*time.Second)
		saved := stoppedCheckpointAdmissionWait
		stoppedCheckpointAdmissionWait = 10 * time.Second
		t.Cleanup(func() { stoppedCheckpointAdmissionWait = saved })
		client, staged := lateRetry(guardedCall{err: status.Error(codes.Unavailable, "staging")})
		began := time.Now()
		_, err := runGuardedPod(t, client, startPod("stopped restart", withRef(sandboxPolicyRef("2"))))
		if elapsed := time.Since(began); elapsed != 2*time.Second {
			t.Fatalf("ran %s with a 2s budget, err = %v", elapsed, err)
		}
		if *staged == 0 || status.Code(err) != codes.DeadlineExceeded {
			t.Fatalf("err = %v after %d staging refusals, calls = %v", err, *staged, client.calls)
		}
	})(t)
}

// The same holds for the wait while sandbox-manager can't read its
// activation seal: a late guarded retry waits only what the budget has left.
func TestActivationSealWaitEndsWithTheGuardedBudget(t *testing.T) {
	inBubble(func(t *testing.T) {
		shortRetries(t, 2*time.Second)
		client, sealed := lateRetry(guardedCall{err: status.Error(codes.Unavailable, activationSealUnreadableMarker)})
		began := time.Now()
		_, err := runGuardedPod(t, client, startPod("checkpoint restore", withRef(sandboxPolicyRef("2"))))
		if elapsed := time.Since(began); elapsed != 2*time.Second {
			t.Fatalf("ran %s with a 2s budget, err = %v", elapsed, err)
		}
		if *sealed == 0 || status.Code(err) != codes.Unavailable || !strings.Contains(err.Error(), activationSealUnreadableMarker) {
			t.Fatalf("err = %v after %d seal refusals, calls = %v", err, *sealed, client.calls)
		}
	})(t)
}

// --print-capabilities alone prints one JSON line; any other arguments go to
// the shim.
func TestPrintCapabilities(t *testing.T) {
	var out bytes.Buffer
	if handled, err := printCapabilities([]string{"--print-capabilities"}, &out); !handled || err != nil {
		t.Fatalf("handled = %v, err = %v", handled, err)
	}
	if got := out.String(); got != `{"capabilities":["guarded_policy_delivery","egress_forward_rules_v2"]}`+"\n" {
		t.Fatalf("printed %q", got)
	}
	for _, args := range [][]string{nil, {"start"}, {"--print-capabilities", "start"}, {"-namespace", "k8s.io", "--print-capabilities"}} {
		out.Reset()
		if handled, err := printCapabilities(args, &out); handled || err != nil || out.Len() != 0 {
			t.Fatalf("%q intercepted", args)
		}
	}
	if handled, err := printCapabilities([]string{"--print-capabilities"}, failingWriter{}); !handled || err == nil {
		t.Fatalf("failing writer: handled = %v, err = %v", handled, err)
	}
}

type failingWriter struct{}

func (failingWriter) Write([]byte) (int, error) { return 0, io.ErrClosedPipe }

// main exits non-zero when it can't write the capabilities.
func TestPrintCapabilitiesExitsNonZeroOnAFailedWrite(t *testing.T) {
	if os.Getenv("SHIM_TEST_CAPABILITIES_TO_CLOSED_STDOUT") == "1" {
		os.Stdout.Close()
		os.Args = []string{"shim", "--print-capabilities"}
		main()
		os.Exit(0)
	}
	cmd := exec.Command(os.Args[0], "-test.run=^TestPrintCapabilitiesExitsNonZeroOnAFailedWrite$")
	cmd.Env = append(os.Environ(), "SHIM_TEST_CAPABILITIES_TO_CLOSED_STDOUT=1")
	var exit *exec.ExitError
	if err := cmd.Run(); !errors.As(err, &exit) || exit.ExitCode() != 1 {
		t.Fatalf("main with a closed stdout: %v, want exit status 1", err)
	}
}

// executionIdentity is the teardown identity of the task withRef's Pod
// creates, on a sandbox it hasn't stopped.
func executionIdentity() taskTeardownIdentity {
	return taskTeardownIdentity{sandboxID: guardedSandboxID, execution: &podExecution{podUID: guardedPodUID, generation: 1}}
}

// releaseExecution runs one legacy Kill or Delete release for identity and
// keeps the Kill's stop ownership on it, as the task does.
func releaseExecution(client *guardedClient, operation string, identity *taskTeardownIdentity) (bool, error) {
	return releaseLegacyTaskTeardown(context.Background(), client, operation, *identity, func(issued bool) { identity.legacyStopIssued = issued })
}

// A Kill reads the row, then sends one StopExecution naming the execution;
// an answer it doesn't get is followed by reads only. A retried Kill reads
// the row again and sends one more.
func TestExecutionKillSendsOneStopExecutionPerKill(t *testing.T) {
	t.Run("answered", inBubble(func(t *testing.T) {
		client := &guardedClient{rowID: guardedExecution()}
		identity := executionIdentity()
		released, err := releaseExecution(client, "kill", &identity)
		if err != nil || released {
			t.Fatalf("Kill = %v, %v; want held, nil", released, err)
		}
		if len(client.stopExecution) != 1 || client.stateCalls != 1 || !identity.legacyStopIssued {
			t.Fatalf("StopExecution %d after %d State reads, owned %v; want 1 after 1, owned", len(client.stopExecution), client.stateCalls, identity.legacyStopIssued)
		}
		if !proto.Equal(client.stopExecution[0], sentExecution()) {
			t.Fatalf("StopExecution named %v, want %v", client.stopExecution[0], sentExecution())
		}
		if client.count("delete") != 0 {
			t.Fatalf("calls = %v, want no delete", client.calls)
		}
	}))
	t.Run("answer lost, then retried", inBubble(func(t *testing.T) {
		client := &guardedClient{rowID: guardedExecution(), stopErrs: []error{status.Error(codes.DeadlineExceeded, "answer lost")}}
		identity := executionIdentity()
		if _, err := releaseExecution(client, "kill", &identity); status.Code(err) != codes.DeadlineExceeded {
			t.Fatalf("Kill error = %v, want DeadlineExceeded", err)
		}
		if len(client.stopExecution) != 1 || client.stateCalls < 2 {
			t.Fatalf("StopExecution %d with %d State reads; want 1, then reads", len(client.stopExecution), client.stateCalls)
		}
		if !identity.legacyStopIssued {
			t.Fatal("a lost answer dropped the stop's ownership")
		}
		reads := client.stateCalls
		if _, err := releaseExecution(client, "kill", &identity); err != nil {
			t.Fatalf("retried Kill error = %v", err)
		}
		if len(client.stopExecution) != 2 || client.stateCalls != reads+1 {
			t.Fatalf("retried Kill sent %d StopExecution after %d reads; want 2 after 1", len(client.stopExecution), client.stateCalls-reads)
		}
	}))
	t.Run("refused, then no row", func(t *testing.T) {
		// A runtime with no row: StopExecution is refused before admission,
		// and the next read finds no row.
		client := &guardedClient{rowID: guardedExecution(), notAdmitted: 1, gone: true, goneFromRead: 1}
		identity := executionIdentity()
		released, err := releaseExecution(client, "kill", &identity)
		if err != nil || !released {
			t.Fatalf("Kill = %v, %v; want released, nil", released, err)
		}
		if len(client.stopExecution) != 1 || client.stateCalls != 2 {
			t.Fatalf("StopExecution %d with %d State reads; want 1 with 2", len(client.stopExecution), client.stateCalls)
		}
	})
	t.Run("stopped by its own Kill", inBubble(func(t *testing.T) {
		client := &guardedClient{rowID: guardedExecution(), lifecycle: pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_STOPPING}
		identity := executionIdentity()
		identity.legacyStopIssued = true
		if released, err := releaseExecution(client, "kill", &identity); err != nil || released {
			t.Fatalf("Kill = %v, %v; want held, nil", released, err)
		}
		if len(client.stopExecution) != 0 || len(client.calls) != 0 {
			t.Fatalf("calls = %v, want only the read", client.calls)
		}
	}))
	t.Run("stopped by someone else", inBubble(func(t *testing.T) {
		client := &guardedClient{rowID: guardedExecution(), lifecycle: pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_STOPPED}
		identity := executionIdentity()
		if released, err := releaseExecution(client, "kill", &identity); err != nil || !released {
			t.Fatalf("Kill = %v, %v; want released, nil", released, err)
		}
		if len(client.calls) != 0 {
			t.Fatalf("calls = %v, want only the read", client.calls)
		}
	}))
}

// A row that names another pod UID or execution generation releases the
// task with no call.
func TestExecutionTeardownLeavesAMovedRow(t *testing.T) {
	for _, row := range []*gatewaypb.SpaceApiRouteIdentity{execution("pod-b", 1, ""), execution(guardedPodUID, 2, "")} {
		for _, operation := range []string{"kill", "delete"} {
			t.Run(operation+" "+row.String(), inBubble(func(t *testing.T) {
				client := &guardedClient{rowID: row}
				identity := executionIdentity()
				if released, err := releaseExecution(client, operation, &identity); err != nil || !released {
					t.Fatalf("%s = %v, %v; want released, nil", operation, released, err)
				}
				if len(client.calls) != 0 || identity.legacyStopIssued {
					t.Fatalf("calls = %v, owned %v; want none", client.calls, identity.legacyStopIssued)
				}
			}))
		}
	}
}

// StopExecution's OK with no IDs ends the Kill as a plain Stop's OK does,
// with the task kept: one call, and no read after it. Every lifecycle is
// covered. A row STOPPED or STOPPING whose stop the task doesn't own, or one
// SUSPENDING, SUSPENDED or RESTORING, releases the task before any call;
// UNSPECIFIED is refused before any call; every other lifecycle gets the one
// StopExecution. A lifecycle with no expectation here fails.
func TestExecutionKillEndsOnAStopWithNoIDs(t *testing.T) {
	const (
		stopsOnce = "one StopExecution, no read after it"
		released  = "released before any call"
		refused   = "refused before any call"
	)
	want := map[pb.SandboxLifecycleState]string{
		pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_UNSPECIFIED:   refused,
		pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_CREATING:      stopsOnce,
		pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_CREATED:       stopsOnce,
		pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_STARTING:      stopsOnce,
		pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_STARTED:       stopsOnce,
		pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_STOPPING:      released,
		pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_STOPPED:       released,
		pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_DELETING:      stopsOnce,
		pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_PAUSING:       stopsOnce,
		pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_PAUSED:        stopsOnce,
		pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_RESUMING:      stopsOnce,
		pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_CHECKPOINTING: stopsOnce,
		pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_SUSPENDING:    released,
		pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_SUSPENDED:     released,
		pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_RESTORING:     released,
		pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_QUARANTINED:   stopsOnce,
		pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_FAILED:        stopsOnce,
	}
	for value := range pb.SandboxLifecycleState_name {
		lifecycle := pb.SandboxLifecycleState(value)
		t.Run(lifecycle.String(), inBubble(func(t *testing.T) {
			expected, ok := want[lifecycle]
			if !ok {
				t.Fatalf("no expectation for %s", lifecycle)
			}
			client := &guardedClient{rowID: guardedExecution(), noRuntime: true, lifecycle: lifecycle, unspecified: true}
			identity := executionIdentity()
			got, err := releaseExecution(client, "kill", &identity)
			switch expected {
			case stopsOnce:
				if err != nil || got {
					t.Fatalf("Kill = %v, %v; want held, nil", got, err)
				}
				if len(client.stopExecution) != 1 || client.stateCalls != 1 || client.readsAtStop[0] != 1 {
					t.Fatalf("StopExecution %d after reads %v, %d reads in all; want 1 after 1, and no read after it", len(client.stopExecution), client.readsAtStop, client.stateCalls)
				}
			case released:
				if err != nil || !got || len(client.stopExecution) != 0 || client.stateCalls != 1 {
					t.Fatalf("Kill = %v, %v, with %d StopExecution and %d reads; want released, nil, after one read and no call", got, err, len(client.stopExecution), client.stateCalls)
				}
			case refused:
				if status.Code(err) != codes.FailedPrecondition || got || len(client.stopExecution) != 0 {
					t.Fatalf("Kill = %v, %v, with %d StopExecution; want FailedPrecondition and no call", got, err, len(client.stopExecution))
				}
			}
		}))
	}
}

// A Delete sends one DeleteExecution naming the pod UID and execution
// generation; its OK with no IDs means the sandbox is gone. An answer it
// doesn't get is followed by reads only.
func TestExecutionDeleteSendsOneDeleteExecution(t *testing.T) {
	deleteIdentity := execution(guardedPodUID, 1, "")
	t.Run("answered", inBubble(func(t *testing.T) {
		client := &guardedClient{rowID: guardedExecution()}
		identity := executionIdentity()
		if released, err := releaseExecution(client, "delete", &identity); err != nil || released {
			t.Fatalf("Delete = %v, %v; want held, nil", released, err)
		}
		if len(client.deleteExecution) != 1 || !proto.Equal(client.deleteExecution[0], deleteIdentity) {
			t.Fatalf("DeleteExecution = %v, want one naming %v", client.deleteExecution, deleteIdentity)
		}
	}))
	t.Run("OK with no IDs", inBubble(func(t *testing.T) {
		client := &guardedClient{rowID: guardedExecution(), deleteGone: true}
		identity := executionIdentity()
		if released, err := releaseExecution(client, "delete", &identity); err != nil || !released {
			t.Fatalf("Delete = %v, %v; want released, nil", released, err)
		}
		if len(client.deleteExecution) != 1 || client.stateCalls != 1 {
			t.Fatalf("DeleteExecution %d, State reads %d; want 1 and 1", len(client.deleteExecution), client.stateCalls)
		}
	}))
	t.Run("answer lost", inBubble(func(t *testing.T) {
		client := &guardedClient{rowID: guardedExecution(), deleteErr: status.Error(codes.DeadlineExceeded, "answer lost")}
		identity := executionIdentity()
		if _, err := releaseExecution(client, "delete", &identity); status.Code(err) != codes.DeadlineExceeded {
			t.Fatalf("Delete error = %v, want DeadlineExceeded", err)
		}
		if len(client.deleteExecution) != 1 || client.stateCalls < 2 {
			t.Fatalf("DeleteExecution %d with %d State reads; want 1, then reads", len(client.deleteExecution), client.stateCalls)
		}
	}))
	t.Run("answer lost, then another execution", inBubble(func(t *testing.T) {
		client := &guardedClient{rowIDs: []*gatewaypb.SpaceApiRouteIdentity{guardedExecution(), guardedExecution(), execution("pod-b", 1, "")}, deleteErr: status.Error(codes.Unavailable, "connection dropped")}
		identity := executionIdentity()
		if released, err := releaseExecution(client, "delete", &identity); err != nil || !released {
			t.Fatalf("Delete = %v, %v; want released, nil", released, err)
		}
		if len(client.deleteExecution) != 1 {
			t.Fatalf("DeleteExecution sent %d times, want 1", len(client.deleteExecution))
		}
	}))
	t.Run("answer lost, then no row", inBubble(func(t *testing.T) {
		client := &guardedClient{rowID: guardedExecution(), gone: true, goneFromRead: 2, deleteErr: status.Error(codes.Unavailable, "connection dropped")}
		identity := executionIdentity()
		if released, err := releaseExecution(client, "delete", &identity); err != nil || !released {
			t.Fatalf("Delete = %v, %v; want released, nil", released, err)
		}
		if len(client.deleteExecution) != 1 || client.stateCalls != 3 {
			t.Fatalf("DeleteExecution %d, State reads %d; want 1 and 3", len(client.deleteExecution), client.stateCalls)
		}
	}))
	t.Run("refused exit Delete", inBubble(func(t *testing.T) {
		client := &guardedClient{rowID: guardedExecution()}
		identity := executionIdentity()
		identity.exitDeleteRefused = true
		if _, err := releaseExecution(client, "delete", &identity); status.Code(err) != codes.FailedPrecondition {
			t.Fatalf("Delete error = %v, want FailedPrecondition", err)
		}
		if len(client.calls) != 0 || client.stateCalls != 1 {
			t.Fatalf("calls = %v after %d reads, want only one read", client.calls, client.stateCalls)
		}
	}))
}

// Unimplemented or PermissionDenied from StopExecution or DeleteExecution
// is returned at once, with no other call and no further read.
func TestExecutionTeardownUnserved(t *testing.T) {
	for _, operation := range []string{"kill", "delete"} {
		for _, tc := range []struct {
			name   string
			client *guardedClient
			code   codes.Code
		}{
			{"unimplemented", &guardedClient{unserved: true}, codes.Unimplemented},
			{"permission denied", &guardedClient{stopErr: status.Error(codes.PermissionDenied, "denied"), deleteErr: status.Error(codes.PermissionDenied, "denied")}, codes.PermissionDenied},
		} {
			t.Run(operation+" "+tc.name, inBubble(func(t *testing.T) {
				tc.client.rowID = guardedExecution()
				identity := executionIdentity()
				if _, err := releaseExecution(tc.client, operation, &identity); status.Code(err) != tc.code {
					t.Fatalf("%s error = %v, want %s", operation, err, tc.code)
				}
				if len(tc.client.calls) != 1 || tc.client.stateCalls != 1 {
					t.Fatalf("calls = %v after %d reads, want one call after one read", tc.client.calls, tc.client.stateCalls)
				}
			}))
		}
	}
}

// A task whose Pod names no execution keeps the plain Stop and Delete.
func TestUnannotatedTeardownUsesThePlainMethods(t *testing.T) {
	for _, operation := range []string{"kill", "delete"} {
		t.Run(operation, inBubble(func(t *testing.T) {
			client := &guardedClient{}
			identity := taskTeardownIdentity{sandboxID: guardedSandboxID}
			if _, err := releaseExecution(client, operation, &identity); err != nil {
				t.Fatalf("%s error = %v", operation, err)
			}
			if len(client.guarded) != 0 || len(client.calls) != 1 {
				t.Fatalf("guarded = %v, calls = %v; want one plain call", client.guarded, client.calls)
			}
		}))
	}
}

// Create's rollback for an annotated Pod sends one DeleteExecution and
// never sends it again.
func TestDeleteCreatedExecutionSendsOneDelete(t *testing.T) {
	exec := &podExecution{podUID: guardedPodUID, generation: 1}
	for _, tc := range []struct {
		name   string
		client *guardedClient
		code   codes.Code
	}{
		{"answered", &guardedClient{rowID: guardedExecution()}, codes.OK},
		{"OK with no IDs", &guardedClient{rowID: guardedExecution(), deleteGone: true}, codes.OK},
		{"answer lost, row still started", &guardedClient{rowID: guardedExecution(), deleteErr: status.Error(codes.DeadlineExceeded, "answer lost")}, codes.DeadlineExceeded},
		{"answer lost, then another execution", &guardedClient{rowIDs: []*gatewaypb.SpaceApiRouteIdentity{guardedExecution(), execution("pod-b", 1, "")}, deleteErr: status.Error(codes.DeadlineExceeded, "answer lost")}, codes.OK},
		{"answer lost, then no row", &guardedClient{rowID: guardedExecution(), gone: true, goneFromRead: 1, deleteErr: status.Error(codes.DeadlineExceeded, "answer lost")}, codes.OK},
		{"unimplemented", &guardedClient{unserved: true}, codes.Unimplemented},
	} {
		t.Run(tc.name, inBubble(func(t *testing.T) {
			if err := deleteCreatedExecution(tc.client, guardedSandboxID, exec); status.Code(err) != tc.code {
				t.Fatalf("err = %v, want %s", err, tc.code)
			}
			if len(tc.client.deleteExecution) != 1 || tc.client.count("delete") != 1 {
				t.Fatalf("calls = %v, want one DeleteExecution", tc.client.calls)
			}
			if !proto.Equal(tc.client.deleteExecution[0], sentExecution()) {
				t.Fatalf("DeleteExecution named %v, want %v", tc.client.deleteExecution[0], sentExecution())
			}
		}))
	}
}

// stoppedRowDeleteRefusals are the DeleteExecution answers after which the
// row still holds this execution STOPPED: a refusal marked as not admitted,
// returned at once, and an unmarked one, read until the time runs out, as is
// one followed by the row DELETING for this execution.
func stoppedRowDeleteRefusals() []struct {
	name   string
	client *guardedClient
	code   codes.Code
	reads  int
} {
	stopped := pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_STOPPED
	return []struct {
		name   string
		client *guardedClient
		code   codes.Code
		reads  int
	}{
		{"marked Unavailable", &guardedClient{rowID: guardedExecution(), lifecycle: stopped, deleteNotAdmitted: 1}, codes.Unavailable, 1},
		{"unmarked Unavailable", &guardedClient{rowID: guardedExecution(), lifecycle: stopped, deleteErrs: []error{status.Error(codes.Unavailable, "connection dropped")}}, codes.DeadlineExceeded, 2},
		{"unmarked Unavailable, then DELETING", &guardedClient{rowID: guardedExecution(), lifecycles: []pb.SandboxLifecycleState{stopped, pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_DELETING}, deleteErrs: []error{status.Error(codes.Unavailable, "connection dropped")}}, codes.DeadlineExceeded, 2},
	}
}

// A Delete after this execution's own Kill finds the row STOPPED. A
// DeleteExecution that isn't answered OK, followed by that row, doesn't end
// the Delete: it fails after one call, and a retried Delete, with no refused
// Delete recorded, sends one more.
func TestExecutionDeleteOfAStoppedRowNeedsItsDeleteExecution(t *testing.T) {
	for _, tc := range stoppedRowDeleteRefusals() {
		t.Run(tc.name, inBubble(func(t *testing.T) {
			client := tc.client
			identity := executionIdentity()
			identity.legacyStopIssued = true
			if released, err := releaseExecution(client, "delete", &identity); status.Code(err) != tc.code || released {
				t.Fatalf("Delete = %v, %v; want held, %s", released, err, tc.code)
			}
			if len(client.deleteExecution) != 1 || client.stateCalls < 1+tc.reads || (tc.code != codes.DeadlineExceeded && client.stateCalls != 1+tc.reads) {
				t.Fatalf("DeleteExecution %d, State reads %d; want 1 call and %d reads after the first", len(client.deleteExecution), client.stateCalls, tc.reads)
			}
			if released, err := releaseExecution(client, "delete", &identity); err != nil || released {
				t.Fatalf("retried Delete = %v, %v; want held, nil", released, err)
			}
			if len(client.deleteExecution) != 2 {
				t.Fatalf("DeleteExecution sent %d times, want 2", len(client.deleteExecution))
			}
		}))
	}
}

// Create's rollback that finds the row STOPPED for this execution after a
// DeleteExecution that isn't answered OK fails, and a later rollback sends
// one more.
func TestDeleteCreatedExecutionOfAStoppedRowNeedsItsDeleteExecution(t *testing.T) {
	exec := &podExecution{podUID: guardedPodUID, generation: 1}
	for _, tc := range stoppedRowDeleteRefusals() {
		t.Run(tc.name, inBubble(func(t *testing.T) {
			client := tc.client
			if err := deleteCreatedExecution(client, guardedSandboxID, exec); status.Code(err) != tc.code {
				t.Fatalf("rollback error = %v, want %s", err, tc.code)
			}
			if len(client.deleteExecution) != 1 || client.stateCalls < tc.reads || (tc.code != codes.DeadlineExceeded && client.stateCalls != tc.reads) {
				t.Fatalf("DeleteExecution %d, State reads %d; want 1 call and %d reads", len(client.deleteExecution), client.stateCalls, tc.reads)
			}
			if err := deleteCreatedExecution(client, guardedSandboxID, exec); err != nil {
				t.Fatalf("later rollback error = %v", err)
			}
			if len(client.deleteExecution) != 2 {
				t.Fatalf("DeleteExecution sent %d times, want 2", len(client.deleteExecution))
			}
		}))
	}
}

// containerd's Delete after the task's own Kill, with the row STOPPED for
// this execution and DeleteExecution refused as not admitted: the task is
// kept and records the refused exit Delete, so a retried Delete only reads,
// as for a plain Delete.
func TestExecutionExitDeleteRefusedKeepsTheTask(t *testing.T) {
	inBubble(func(t *testing.T) {
		client := &guardedClient{rowID: guardedExecution(), lifecycle: pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_STOPPED, deleteNotAdmitted: 1}
		podTask := &task{id: "task", sandboxID: guardedSandboxID, status: tasktypes.Status_STOPPED, legacyStopIssued: true, execution: &podExecution{podUID: guardedPodUID, generation: 1}}
		svc := &spaceTaskService{tasks: map[string]*task{"task": podTask}, sandboxManagerClientFactory: func() (pb.SandboxManagerClient, io.Closer, error) { return client, client, nil }}
		if _, err := svc.Delete(context.Background(), &taskAPI.DeleteRequest{ID: "task"}); status.Code(err) != codes.Unavailable {
			t.Fatalf("Delete error = %v, want Unavailable", err)
		}
		if _, ok := svc.tasks["task"]; !ok || !podTask.exitDeleteRefused || len(client.deleteExecution) != 1 {
			t.Fatalf("task kept %v, exitDeleteRefused %v, DeleteExecution %d; want kept, true, 1", ok, podTask.exitDeleteRefused, len(client.deleteExecution))
		}
		if _, err := svc.Delete(context.Background(), &taskAPI.DeleteRequest{ID: "task"}); status.Code(err) != codes.FailedPrecondition {
			t.Fatalf("retried Delete error = %v, want FailedPrecondition", err)
		}
		if _, ok := svc.tasks["task"]; !ok || len(client.deleteExecution) != 1 {
			t.Fatalf("retried Delete: task kept %v, DeleteExecution %d; want kept, 1", ok, len(client.deleteExecution))
		}
	})(t)
}

// After an unconfirmed Start, a StopExecution that answers OK with no IDs
// ends the teardown, reported as sandbox-manager finding no running runtime:
// one call, and no read after it.
func TestUnconfirmedLegacyStopWithNoIDs(t *testing.T) {
	shortRetries(t, 50*time.Millisecond)
	inBubble(func(t *testing.T) {
		client := &guardedClient{starts: []guardedCall{{accepted: ""}}, answerID: guardedExecution(), rowID: guardedExecution(), noRuntime: true}
		_, err := runGuardedPod(t, client, startPod("checkpoint restore", withRef(sandboxPolicyRef("2"))))
		if status.Code(err) != codes.FailedPrecondition || !strings.Contains(err.Error(), "sandbox-manager found no running runtime") {
			t.Fatalf("err = %v, want FailedPrecondition naming the empty answer", err)
		}
		if len(client.stopExecution) != 1 || client.readsAtStop[0] != client.stateCalls {
			t.Fatalf("calls = %v, StopExecution after reads %v of %d; want one, and no read after it", client.calls, client.readsAtStop, client.stateCalls)
		}
	})(t)
}

// A Kill's StopExecution that answers OK with no IDs leaves the stop
// ownership as it was, so the Delete after it sends DeleteExecution only for
// a stop an earlier Kill owned.
func TestExecutionStopWithNoIDsKeepsTheOwnership(t *testing.T) {
	started := pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_STARTED
	stopped := pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_STOPPED
	for _, tc := range []struct {
		name    string
		owned   bool
		deletes int
	}{
		{"stopped by someone else", false, 0},
		{"stop owned by an earlier Kill", true, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := &guardedClient{rowID: guardedExecution(), noRuntime: true, lifecycles: []pb.SandboxLifecycleState{started, stopped}}
			identity := executionIdentity()
			identity.legacyStopIssued = tc.owned
			if _, err := releaseExecution(client, "kill", &identity); err != nil {
				t.Fatalf("Kill error = %v", err)
			}
			if len(client.stopExecution) != 1 || identity.legacyStopIssued != tc.owned {
				t.Fatalf("StopExecution %d, ownership %v; want 1, %v", len(client.stopExecution), identity.legacyStopIssued, tc.owned)
			}
			if _, err := releaseExecution(client, "delete", &identity); err != nil {
				t.Fatalf("Delete error = %v", err)
			}
			if len(client.deleteExecution) != tc.deletes {
				t.Fatalf("calls = %v, DeleteExecution %d; want %d", client.calls, len(client.deleteExecution), tc.deletes)
			}
		})
	}
}

// A StopExecution error without the not-admitted trailer keeps the stop
// ownership: the Kill ends on a STOPPED row, and the Delete after it sends
// DeleteExecution.
func TestUnmarkedExecutionStopErrorKeepsTheOwnership(t *testing.T) {
	started := pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_STARTED
	stopped := pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_STOPPED
	client := &guardedClient{rowID: guardedExecution(), stopErrs: []error{status.Error(codes.Internal, "stop failed")}, lifecycles: []pb.SandboxLifecycleState{started, stopped}}
	identity := executionIdentity()
	if _, err := releaseExecution(client, "kill", &identity); err != nil {
		t.Fatalf("Kill error = %v", err)
	}
	if len(client.stopExecution) != 1 || !identity.legacyStopIssued {
		t.Fatalf("StopExecution %d, ownership %v; want 1, true", len(client.stopExecution), identity.legacyStopIssued)
	}
	if _, err := releaseExecution(client, "delete", &identity); err != nil {
		t.Fatalf("Delete error = %v", err)
	}
	if len(client.deleteExecution) != 1 {
		t.Fatalf("calls = %v, DeleteExecution %d; want 1", client.calls, len(client.deleteExecution))
	}
}

// A Kill or Delete whose context is cancelled while it reads the row fails
// with Canceled.
func TestCancelledExecutionTeardownIsCanceled(t *testing.T) {
	for _, operation := range []string{"kill", "delete"} {
		t.Run(operation, inBubble(func(t *testing.T) {
			transient := status.Error(codes.Unavailable, "sbx-manager restarting")
			client := &guardedClient{rowID: guardedExecution(), stopErrs: []error{transient}, deleteErrs: []error{transient}}
			if operation == "delete" {
				client.lifecycle = pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_STOPPED
			}
			identity := executionIdentity()
			identity.legacyStopIssued = true
			ctx, cancel := context.WithCancel(context.Background())
			time.AfterFunc(time.Second, cancel)
			_, err := releaseLegacyTaskTeardown(ctx, client, operation, identity, nil)
			if status.Code(err) != codes.Canceled {
				t.Fatalf("%s error = %v, want Canceled", operation, err)
			}
		}))
	}
}

// cancelledWhileWaiting is a context cancelled halfway through the wait
// before State is read again.
func cancelledWhileWaiting() (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancel(context.Background())
	time.AfterFunc(sandboxStateRetryDelay/2, cancel)
	return ctx, cancel
}

// A Kill or Delete whose context ends while it waits to read the row again
// fails with the context's code when the task has an execution, and with
// Unknown, as before, when it has none.
func TestTeardownFirstReadEndsWithTheContextsCode(t *testing.T) {
	for _, tc := range []struct {
		name     string
		identity taskTeardownIdentity
		ctx      func() (context.Context, context.CancelFunc)
		want     codes.Code
	}{
		{"cancelled", executionIdentity(), cancelledWhileWaiting, codes.Canceled},
		{"past its deadline", executionIdentity(), func() (context.Context, context.CancelFunc) {
			return context.WithTimeout(context.Background(), sandboxStateRetryDelay/2)
		}, codes.DeadlineExceeded},
		{"cancelled, no execution", taskTeardownIdentity{sandboxID: guardedSandboxID}, cancelledWhileWaiting, codes.Unknown},
	} {
		for _, operation := range []string{"kill", "delete"} {
			t.Run(tc.name+", "+operation, inBubble(func(t *testing.T) {
				client := &guardedClient{stateErr: status.Error(codes.Unavailable, "sbx-manager restarting")}
				ctx, cancel := tc.ctx()
				defer cancel()
				_, err := releaseLegacyTaskTeardown(ctx, client, operation, tc.identity, nil)
				if status.Code(err) != tc.want || client.stateCalls != 1 || len(client.calls) != 0 {
					t.Fatalf("%s error = %v after %d reads, calls = %v; want %v after the first read and no other call", operation, err, client.stateCalls, client.calls, tc.want)
				}
			}))
		}
	}
}

// A guarded Start's answer must name the Pod's pod UID and execution
// generation. Any other answer fails the Create with FailedPrecondition, and
// nothing is stopped, suspended or deleted, for either teardown. A stopped
// materialization's answer names no execution and isn't compared.
func TestGuardedStartComparesTheAnsweredExecution(t *testing.T) {
	durable := map[string]string{sandboxTeardownProtocolAnnotation: sandboxTeardownProtocolDurableSuspend}
	for _, tc := range []struct {
		name   string
		extra  map[string]string
		answer *gatewaypb.SpaceApiRouteIdentity
		noID   bool
		want   string
	}{
		{"another pod UID", nil, execution("pod-b", 1, ""), false, "answered pod UID pod-b, not " + guardedPodUID},
		{"another generation", nil, execution(guardedPodUID, 2, ""), false, "answered execution generation 2, not 1"},
		{"no pod UID", nil, execution("", 1, ""), false, "answered no pod UID"},
		{"no generation", nil, &gatewaypb.SpaceApiRouteIdentity{PodUid: ptr(guardedPodUID)}, false, "answered no execution generation"},
		{"no route identity", nil, nil, true, "answered no route identity"},
		{"another pod UID, generation teardown", durable, execution("pod-b", 1, ""), false, "answered pod UID pod-b, not " + guardedPodUID},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := &guardedClient{starts: []guardedCall{{accepted: sandboxPolicyRef("2")}}, answerID: tc.answer, answerNoID: tc.noID, rowID: guardedExecution()}
			extra := withRef(sandboxPolicyRef("2"))
			for key, value := range tc.extra {
				extra[key] = value
			}
			_, err := runGuardedPod(t, client, startPod("checkpoint restore", extra))
			if status.Code(err) != codes.FailedPrecondition || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("err = %v, want FailedPrecondition with %q", err, tc.want)
			}
			if client.count("start") != 1 || client.count("stop") != 0 || client.count("teardown-suspend") != 0 || client.count("delete") != 0 {
				t.Fatalf("calls = %v, want one Start and no stop, suspend or delete", client.calls)
			}
		})
	}
	t.Run("stopped materialization", func(t *testing.T) {
		client := &guardedClient{starts: []guardedCall{{accepted: sandboxPolicyRef("2")}}, answerNoID: true}
		if _, err := runGuardedPod(t, client, startPod("stopped materialization", withRef(sandboxPolicyRef("2")))); err != nil {
			t.Fatalf("Create error = %v", err)
		}
	})
}

// For an annotated Pod, a row GuardedCreate reused is read before Wake. A
// live row of another pod UID, or of none, fails the Create with no Wake,
// stop or delete. A row the Pod's UID holds, or one that isn't live, is woken.
// A row still settling under another pod UID is read until it settles. A
// Wake that answers for another execution fails the Create with no stop or
// delete.
func TestReusedRowIsReadBeforeWake(t *testing.T) {
	shortRetries(t, 2*time.Second)
	started := pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_STARTED
	stopped := pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_STOPPED
	stopping := pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_STOPPING
	suspending := pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_SUSPENDING
	previous := execution("pod-previous", 1, "")
	for _, tc := range []struct {
		name       string
		lifecycles []pb.SandboxLifecycleState
		rowIDs     []*gatewaypb.SpaceApiRouteIdentity
		degraded   int
		// degradedID keeps the row's execution on a degraded read; unspecified
		// answers UNSPECIFIED lifecycles as they are.
		degradedID, unspecified bool
		wakeAnswer              *gatewaypb.SpaceApiRouteIdentity
		wakes                   int
		reads                   int    // State reads, both sides of Wake; 0 leaves them unchecked
		want                    string // "" for a Create that succeeds
	}{
		{"live row, another pod UID", []pb.SandboxLifecycleState{started}, []*gatewaypb.SpaceApiRouteIdentity{execution("pod-b", 1, "")}, 0, false, false, nil, 0, 0, "for pod UID pod-b, not " + guardedPodUID + "; Wake wasn't sent"},
		{"live row, no pod UID", []pb.SandboxLifecycleState{started}, []*gatewaypb.SpaceApiRouteIdentity{nil}, 0, false, false, nil, 0, 0, "names no pod UID; Wake wasn't sent"},
		{"STOPPED row of the previous Pod", []pb.SandboxLifecycleState{stopped, started}, []*gatewaypb.SpaceApiRouteIdentity{previous, guardedExecution()}, 0, false, false, nil, 1, 0, ""},
		{"live row, this pod UID", []pb.SandboxLifecycleState{started}, []*gatewaypb.SpaceApiRouteIdentity{guardedExecution()}, 0, false, false, nil, 1, 0, ""},
		{"STOPPING under the previous Pod, then STOPPED", []pb.SandboxLifecycleState{stopping, stopping, stopped, started}, []*gatewaypb.SpaceApiRouteIdentity{previous, previous, previous, guardedExecution()}, 0, false, false, nil, 1, 0, ""},
		{"SUSPENDING under the previous Pod, then SUSPENDED", []pb.SandboxLifecycleState{suspending, pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_SUSPENDED, started}, []*gatewaypb.SpaceApiRouteIdentity{previous, previous, guardedExecution()}, 0, false, false, nil, 1, 0, ""},
		{"STOPPING under the previous Pod past the budget", []pb.SandboxLifecycleState{stopping}, []*gatewaypb.SpaceApiRouteIdentity{previous}, 0, false, false, nil, 0, 0, "for pod UID pod-previous; Wake wasn't sent"},
		{"degraded read naming this pod UID", []pb.SandboxLifecycleState{started}, []*gatewaypb.SpaceApiRouteIdentity{guardedExecution()}, 1, true, false, nil, 1, 2, ""},
		{"degraded read with no lifecycle, then this pod UID", []pb.SandboxLifecycleState{pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_UNSPECIFIED, started}, []*gatewaypb.SpaceApiRouteIdentity{nil, guardedExecution()}, 1, false, true, nil, 1, 3, ""},
		{"degraded reads, then this pod UID", []pb.SandboxLifecycleState{started}, []*gatewaypb.SpaceApiRouteIdentity{guardedExecution()}, 2, false, false, nil, 1, 0, ""},
		{"degraded reads under the previous Pod past the budget", []pb.SandboxLifecycleState{started}, []*gatewaypb.SpaceApiRouteIdentity{previous}, 1 << 20, true, false, nil, 0, 0, "read degraded; Wake wasn't sent"},
		{"row changes before Wake", []pb.SandboxLifecycleState{started}, []*gatewaypb.SpaceApiRouteIdentity{guardedExecution()}, 0, false, false, execution("pod-b", 1, ""), 1, 0, "Wake of sandbox " + guardedSandboxID + " answered pod UID pod-b, not " + guardedPodUID + "; nothing was stopped or deleted"},
	} {
		t.Run(tc.name, inBubble(func(t *testing.T) {
			client := &guardedClient{
				creates:               []guardedCall{{accepted: sandboxPolicyRef("2"), reused: true}},
				lifecycles:            tc.lifecycles,
				rowIDs:                tc.rowIDs,
				degradedReads:         tc.degraded,
				degradedWithExecution: tc.degradedID,
				unspecified:           tc.unspecified,
				wakeAnswerID:          tc.wakeAnswer,
			}
			started := time.Now()
			_, err := runGuardedPod(t, client, coldPod(withRef(sandboxPolicyRef("2"))))
			withinTheBudget(t, started)
			if tc.want == "" {
				if err != nil {
					t.Fatalf("Create error = %v", err)
				}
			} else if status.Code(err) != codes.FailedPrecondition || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("err = %v, want FailedPrecondition with %q", err, tc.want)
			}
			if client.count("wake") != tc.wakes || client.count("stop") != 0 || client.count("delete") != 0 {
				t.Fatalf("calls = %v, want %d Wake and no stop or delete", client.calls, tc.wakes)
			}
			if tc.reads != 0 && client.stateCalls != tc.reads {
				t.Fatalf("State reads = %d, want %d", client.stateCalls, tc.reads)
			}
		}))
	}
}

// An unannotated Pod's reused row isn't read before Wake, and its Wake's
// answer isn't compared: the calls are the ones it made before.
func TestUnannotatedReusedRowIsWokenAsBefore(t *testing.T) {
	client := &guardedClient{creates: []guardedCall{{reused: true}}, rowID: execution("pod-b", 1, ""), wakeAnswerID: execution("pod-b", 1, "")}
	if _, err := runGuardedPod(t, client, coldPod(nil)); err != nil {
		t.Fatalf("Create error = %v", err)
	}
	if client.count("wake") != 1 || client.stateCalls != 1 || client.count("stop") != 0 || client.count("delete") != 0 {
		t.Fatalf("calls = %v with %d State reads; want one Wake, one read after it, and no stop or delete", client.calls, client.stateCalls)
	}
}

// A read before Wake whose caller's context is cancelled fails with Canceled,
// and Wake isn't sent: through the read itself, and through Create.
func TestReusedRowReadIsCanceled(t *testing.T) {
	stopping := pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_STOPPING
	previous := execution("pod-previous", 1, "")
	t.Run("the read", inBubble(func(t *testing.T) {
		client := &guardedClient{lifecycle: stopping, rowID: previous}
		ctx, cancel := context.WithCancel(context.Background())
		time.AfterFunc(time.Second, cancel)
		err := checkReusedRowExecution(ctx, client, guardedSandboxID, &podExecution{podUID: guardedPodUID, generation: 1})
		if status.Code(err) != codes.Canceled || client.count("wake") != 0 {
			t.Fatalf("err = %v, calls = %v; want Canceled and no Wake", err, client.calls)
		}
	}))
	t.Run("through Create", inBubble(func(t *testing.T) {
		client := &guardedClient{creates: []guardedCall{{accepted: sandboxPolicyRef("2"), reused: true}}, lifecycle: stopping, rowID: previous}
		ctx, cancel := context.WithCancel(context.Background())
		time.AfterFunc(time.Second, cancel)
		_, err := runGuardedPodContext(t, ctx, client, coldPod(withRef(sandboxPolicyRef("2"))))
		if status.Code(err) != codes.Canceled || client.count("wake") != 0 || client.count("stop") != 0 || client.count("delete") != 0 {
			t.Fatalf("err = %v, calls = %v; want Canceled and no Wake, stop or delete", err, client.calls)
		}
	}))
}
