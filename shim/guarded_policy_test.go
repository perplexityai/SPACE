package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	taskAPI "github.com/containerd/containerd/api/runtime/task/v3"
	gatewaypb "github.com/perplexityai/SPACE/shim/proto/net/gateway/v1"
	pb "github.com/perplexityai/SPACE/shim/proto/sandbox/manager/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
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
	probe       error // nil serves the capability
	notServing  bool
	creates     []guardedCall
	starts      []guardedCall
	calls       []string
	createReqs  []*pb.CreateRequest
	startReqs   []*pb.StartRequest
	wakeReqs    []*pb.WakeRequest
	upgradeReqs []*pb.UpgradeRuntimeRequest
	callOptions int
	deletes     []string
	lifecycle   pb.SandboxLifecycleState
	// lifecycles, when set, scripts State's answers in order (the last
	// entry repeats) in place of lifecycle.
	lifecycles []pb.SandboxLifecycleState
	stateCalls int
	stopErr    error
	stopBlocks bool // Stop waits for its context to end
	deleteErr  error
	// Errors the first Stop and PrepareTeardownSuspend calls answer, in
	// order; later calls succeed.
	stopErrs     []error
	teardownErrs []error
	// notAdmitted is how many Stops are refused first with the
	// not-admitted marker, with notAdmittedCode (Unavailable when unset).
	notAdmitted     int
	notAdmittedCode codes.Code
	// After a Stop answers OK, State answers stopLeaves (STOPPED when
	// unset) in place of the script.
	stopped    bool
	stopLeaves pb.SandboxLifecycleState
	// The execution State reports and the one Start answers for.
	rowID, answerID *gatewaypb.SpaceApiRouteIdentity
	// State names a PID and runtime_alive for a live lifecycle; for STOPPED
	// or SUSPENDED, a PID only with stoppedPID and runtime_alive only with
	// stoppedAlive. degraded marks every read degraded, degradedReads only the
	// first ones; a degraded read omits the PID, runtime_alive and the
	// execution, as sandbox-manager's does.
	stoppedPID, stoppedAlive, degraded bool
	degradedReads                      int
	// startFn, when set, answers each Start in place of starts.
	startFn func() guardedCall
}

func (c *guardedClient) Close() error { return nil }

func (c *guardedClient) Invoke(_ context.Context, method string, request, response any, _ ...grpc.CallOption) error {
	service := request.(*healthpb.HealthCheckRequest).Service
	if method != healthpb.Health_Check_FullMethodName || service != guardedPolicyDeliveryCapability {
		return status.Error(codes.Unimplemented, "unexpected health request")
	}
	c.calls = append(c.calls, "probe")
	if c.probe != nil {
		return c.probe
	}
	if c.notServing {
		response.(*healthpb.HealthCheckResponse).Status = healthpb.HealthCheckResponse_NOT_SERVING
		return nil
	}
	response.(*healthpb.HealthCheckResponse).Status = healthpb.HealthCheckResponse_SERVING
	return nil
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
	response.RouteIdentity = c.answerID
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
	return &pb.WakeResponse{}, nil
}

func (c *guardedClient) State(_ context.Context, r *pb.StateRequest, _ ...grpc.CallOption) (*pb.StateResponse, error) {
	lifecycle := c.lifecycle
	if len(c.lifecycles) > 0 {
		lifecycle = c.lifecycles[min(c.stateCalls, len(c.lifecycles)-1)]
	}
	degraded := c.degraded || c.stateCalls < c.degradedReads
	c.stateCalls++
	if c.stopped {
		lifecycle = c.stopLeaves
		if lifecycle == pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_UNSPECIFIED {
			lifecycle = pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_STOPPED
		}
	}
	if lifecycle == pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_UNSPECIFIED {
		lifecycle = pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_STARTED
	}
	info := &pb.SandboxInfo{SandboxId: r.SandboxIds[0], Lifecycle: lifecycle.Enum(), StateDegraded: degraded}
	if degraded {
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
	if c.rowID != nil {
		info.PodUid = c.rowID.PodUid
		info.ExecutionGeneration = c.rowID.ExecutionGeneration
		info.ActivationAttemptId = c.rowID.ActivationAttemptId
	}
	return &pb.StateResponse{Sandboxes: []*pb.SandboxInfo{info}}, nil
}

func (c *guardedClient) Delete(_ context.Context, r *pb.DeleteRequest, _ ...grpc.CallOption) (*pb.DeleteResponse, error) {
	c.calls = append(c.calls, "delete")
	c.deletes = append(c.deletes, r.GetSandboxId())
	if c.deleteErr != nil {
		return nil, c.deleteErr
	}
	return &pb.DeleteResponse{}, nil
}

func (c *guardedClient) Stop(ctx context.Context, _ *pb.StopRequest, opts ...grpc.CallOption) (*pb.StopResponse, error) {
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
	c.stopped = true
	return &pb.StopResponse{}, nil
}

func (c *guardedClient) PrepareTeardownSuspend(context.Context, *pb.PrepareTeardownSuspendRequest, ...grpc.CallOption) (*pb.PrepareTeardownSuspendResponse, error) {
	c.calls = append(c.calls, "teardown-suspend")
	if len(c.teardownErrs) > 0 {
		err := c.teardownErrs[0]
		c.teardownErrs = c.teardownErrs[1:]
		return nil, err
	}
	return &pb.PrepareTeardownSuspendResponse{Outcome: pb.TeardownSuspendOutcome_TEARDOWN_SUSPEND_OUTCOME_DURABLE}, nil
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
	return map[string]string{sandboxExpectedNetworkPolicyRefAnnotation: ref}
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
	bundle := t.TempDir()
	raw, err := json.Marshal(map[string]any{"annotations": annotations})
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(filepath.Join(bundle, "config.json"), raw, 0600); err != nil {
		t.Fatal(err)
	}
	svc := &spaceTaskService{tasks: map[string]*task{}, sandboxManagerClientFactory: func() (pb.SandboxManagerClient, io.Closer, error) { return client, client, nil }}
	ctx, cancel := context.WithTimeout(context.Background(), guardedPodTimeout)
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

// The probe precedes Create on its connection, the Create carries the
// annotation's reference, and Wake follows the acknowledgement.
func TestGuardedColdCreate(t *testing.T) {
	client := &guardedClient{creates: []guardedCall{{accepted: sandboxPolicyRef("2")}}}
	svc, err := runGuardedPod(t, client, coldPod(withRef(sandboxPolicyRef("2"))))
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	if got := strings.Join(client.calls, ","); got != "probe,create,wake" {
		t.Fatalf("calls = %s, want probe,create,wake", got)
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

// A guarded Create fails closed when sandbox-manager doesn't serve the
// capability, before any Create.
func TestGuardedCreateNeedsTheCapability(t *testing.T) {
	for name, client := range map[string]*guardedClient{
		"not serving":     {notServing: true},
		"missing service": {probe: status.Error(codes.NotFound, "unknown service")},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := runGuardedPod(t, client, coldPod(withRef(sandboxPolicyRef("2"))))
			if status.Code(err) != codes.Unavailable {
				t.Fatalf("Create: got %v, want Unavailable", err)
			}
			if got := strings.Join(client.calls, ","); got != "probe" {
				t.Fatalf("calls = %s, want only the probe", got)
			}
		})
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
	client := &guardedClient{creates: []guardedCall{{}}, deleteErr: status.Error(codes.Unavailable, "delete failed")}
	_, err := runGuardedPod(t, client, coldPod(withRef(sandboxPolicyRef("2"))))
	if status.Code(err) != codes.FailedPrecondition || !strings.Contains(err.Error(), "may remain: its cleanup Delete failed") || strings.Contains(err.Error(), "deletion was requested") || strings.Contains(err.Error(), "was deleted") {
		t.Fatalf("failed cleanup: err = %v", err)
	}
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
			client := &guardedClient{creates: tc.script}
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
	pod := coldPod(nil)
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
		{"no policy", map[string]string{sandboxIDAnnotation: guardedSandboxID, sandboxOwnerAnnotation: "review@example.test", sandboxExpectedNetworkPolicyRefAnnotation: templatePolicyRef("3")}},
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
	// A Start keeps the stored policy, so its Pod needs no policy body.
	client := &guardedClient{starts: []guardedCall{{accepted: sandboxPolicyRef("2")}}}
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
		if client.count("probe") != 0 || client.callOptions != 0 {
			t.Fatalf("calls = %v with %d call options, want no probe and none", client.calls, client.callOptions)
		}
	}
	t.Run("cold create and wake", func(t *testing.T) {
		plain := &guardedClient{}
		if _, err := runGuardedPod(t, plain, coldPod(nil)); err != nil {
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
			if _, err := runGuardedPod(t, plain, startPod(kind, nil)); err != nil {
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

// Every Start Pod probes on its connection first and sends the reference; a
// seeded row's answer confirms a template reference.
func TestGuardedStart(t *testing.T) {
	seed := "cluster:sandbox:" + guardedSandboxID + ":generation:0:sha256:" + guardedDigest
	for _, kind := range startPodKinds {
		for name, answer := range map[string]string{"equal": sandboxPolicyRef("2"), "newer": sandboxPolicyRef("5")} {
			t.Run(kind+"/"+name, func(t *testing.T) {
				client := &guardedClient{starts: []guardedCall{{accepted: answer}}}
				if _, err := runGuardedPod(t, client, startPod(kind, withRef(sandboxPolicyRef("2")))); err != nil {
					t.Fatalf("Create: %v", err)
				}
				if client.calls[0] != "probe" || client.count("start") != 1 || client.startReqs[0].GetExpectedPolicyRef() != sandboxPolicyRef("2") {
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
	client := &guardedClient{notServing: true}
	if _, err := runGuardedPod(t, client, startPod("checkpoint restore", withRef(sandboxPolicyRef("2")))); status.Code(err) != codes.Unavailable || client.count("start") != 0 {
		t.Fatalf("not serving: err = %v, calls = %v", err, client.calls)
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

// The Create error says whether the teardown after an unconfirmed Start
// finished. A restoring row is waited on before the stop, since a
// non-blocking checkpoint Start answers while its row is still RESTORING.
func TestUnconfirmedStartReportsItsTeardown(t *testing.T) {
	restoring := pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_RESTORING
	started := pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_STARTED
	shortRetries(t, 50*time.Millisecond)
	transient := status.Error(codes.Unavailable, "sbx-manager restarting")
	stopped := "the sandbox was stopped"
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
		{"stop refused", &guardedClient{stopErr: status.Error(codes.Internal, "stop failed")}, "may still be running", 1, 0, false},
		{"stop times out", &guardedClient{stopBlocks: true}, "may still be running", 1, 0, false},
		{"stop admitted, row stays STOPPING", &guardedClient{stopLeaves: stopping}, "may still be running", 1, 0, false},
		{"stop admitted, row RESTORING on the next read", &guardedClient{stopLeaves: restoring}, "may still be running", 1, 0, false},
		{"stop's answer lost, row STARTED", &guardedClient{stopErrs: []error{transient}}, "may still be running", 1, 0, false},
		{"stop not admitted, then sent again", &guardedClient{notAdmitted: 2}, stopped, 3, 0, false},
		{"suspending, back to paused", &guardedClient{lifecycles: []pb.SandboxLifecycleState{suspending, suspending, paused}}, stopped, 1, 0, false},
		{"suspending, then suspended", &guardedClient{lifecycles: []pb.SandboxLifecycleState{suspending, pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_SUSPENDED}}, stopped, 0, 0, false},
		{"another execution holds the row", &guardedClient{answerID: execution("pod-a", 0, ""), rowID: execution("pod-b", 0, "")}, "another execution", 0, 0, false},
		{"the same execution", &guardedClient{answerID: execution("pod-a", 0, ""), rowID: execution("pod-a", 0, "")}, stopped, 1, 0, false},
		{"stop not admitted, aborted, then sent again", &guardedClient{notAdmitted: 1, notAdmittedCode: codes.Aborted}, stopped, 2, 0, false},
		{"stop not admitted, permission denied", &guardedClient{notAdmitted: 1, notAdmittedCode: codes.PermissionDenied}, "its Stop was refused: rpc error: code = PermissionDenied", 1, 0, false},
		{"stop not admitted until the end", &guardedClient{notAdmitted: 1000}, "no Stop was admitted: rpc error: code = Unavailable desc = not admitted", -1, 0, false},
		{"stopped with a live process", &guardedClient{stoppedPID: true}, "STOPPED with a live process", 1, 0, false},
		{"stopped, read degraded", &guardedClient{degraded: true}, "STOPPED read degraded", 1, 0, false},
		{"stopped with no PID, runtime alive", &guardedClient{stoppedAlive: true}, "STOPPED with a live process", 1, 0, false},
		{"already stopped with a live process", &guardedClient{lifecycles: []pb.SandboxLifecycleState{pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_STOPPED}, stoppedPID: true}, "STOPPED with a live process; no Stop was admitted", 0, 0, false},
		{"suspend unavailable, then done", &guardedClient{teardownErrs: []error{transient}}, "this execution was torn down", 0, 2, true},
		{"suspend deadline exceeded, then done", &guardedClient{teardownErrs: []error{status.Error(codes.DeadlineExceeded, "slow")}}, "this execution was torn down", 0, 2, true},
		{"suspend aborted, then done", &guardedClient{teardownErrs: []error{status.Error(codes.Aborted, "conflict")}}, "this execution was torn down", 0, 2, true},
		{"suspend refused", &guardedClient{teardownErrs: []error{status.Error(codes.FailedPrecondition, "no")}}, "may still be running", 0, 1, true},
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
			if tc.want != stopped && tc.want != "this execution was torn down" && (strings.Contains(err.Error(), stopped) || strings.Contains(err.Error(), "torn down")) {
				t.Fatalf("err = %v reports a teardown that didn't finish", err)
			}
			stops := tc.client.count("stop")
			if (tc.stops >= 0 && stops != tc.stops) || (tc.stops < 0 && stops < 2) || tc.client.count("teardown-suspend") != tc.suspends {
				t.Fatalf("calls = %v, want %d stops and %d suspends", tc.client.calls, tc.stops, tc.suspends)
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

// The legacy Stop after an unconfirmed Start (generation 1 at most, so no
// durable teardown) compares the execution the
// Start asked for with its answer and the row: the pod UID and generation it
// sent win over the answer's, the answer fills only what it left out, and
// the attempt counts only when the request sent one and the pod UID and
// generation don't already settle it.
func TestUnconfirmedLegacyStopComparesTheExecution(t *testing.T) {
	shortRetries(t, 50*time.Millisecond)
	const attemptA, attemptB = "019f8000-0000-7000-8000-0000000000a1", "019f8000-0000-7000-8000-0000000000b1"
	for _, tc := range []struct {
		name            string
		podUID, attempt string
		generation      int64
		answer, row     *gatewaypb.SpaceApiRouteIdentity
		stops           int
	}{
		{"request pod A, answer and row pod B", "pod-a", "", 0, execution("pod-b", 0, ""), execution("pod-b", 0, ""), 0},
		{"request pod A, answer pod A, row pod B", "pod-a", "", 0, execution("pod-a", 0, ""), execution("pod-b", 0, ""), 0},
		{"request pod A, answer pod B, row pod A", "pod-a", "", 0, execution("pod-b", 0, ""), execution("pod-a", 0, ""), 0},
		{"same pod and generation, another attempt", "pod-a", attemptA, 1, execution("pod-a", 1, attemptB), execution("pod-a", 1, attemptB), 1},
		{"generation alone differs in the row", "pod-a", "", 1, nil, execution("pod-a", 2, ""), 0},
		{"request generation 1, answer and row generation 2", "pod-a", "", 1, execution("pod-a", 2, ""), execution("pod-a", 2, ""), 0},
		{"generation alone differs in the answer", "pod-a", "", 1, execution("pod-a", 2, ""), execution("pod-a", 1, ""), 0},
		{"attempt alone differs, no pod UID in the row", "pod-a", attemptA, 1, nil, execution("", 1, attemptB), 0},
		{"attempt alone differs in the answer", "", attemptA, 0, execution("", 0, attemptB), execution("", 0, attemptA), 0},
		{"provisional attempt, request sent none", "pod-a", "", 1, execution("pod-a", 1, attemptB), execution("", 1, attemptA), 1},
		{"answer fills the pod UID the request left out", "", "", 0, execution("pod-a", 0, ""), execution("pod-b", 0, ""), 0},
		{"answer fills the generation the request left out", "", "", 0, execution("", 5, ""), execution("", 6, ""), 0},
		{"answer used only where the request is empty", "pod-a", "", 0, execution("", 5, ""), execution("pod-a", 5, ""), 1},
	} {
		t.Run(tc.name, inBubble(func(t *testing.T) {
			client := &guardedClient{starts: []guardedCall{{accepted: ""}}, answerID: tc.answer, rowID: tc.row}
			annotations := withRef(sandboxPolicyRef("2"))
			if tc.podUID != "" {
				annotations[sandboxPodUIDAnnotation] = tc.podUID
			}
			if tc.generation > 0 {
				annotations[sandboxExecutionGenerationAnnotation] = strconv.FormatInt(tc.generation, 10)
			}
			if tc.attempt != "" {
				annotations[sandboxActivationAttemptIDAnnotation] = tc.attempt
			}
			_, err := runGuardedPod(t, client, startPod("checkpoint restore", annotations))
			if got := client.count("stop"); got != tc.stops {
				t.Fatalf("calls = %v, want %d stops; err = %v", client.calls, tc.stops, err)
			}
			want := "the sandbox was stopped"
			if tc.stops == 0 {
				want = "another execution"
			}
			if status.Code(err) != codes.FailedPrecondition || !strings.Contains(err.Error(), want) {
				t.Fatalf("err = %v, want %q", err, want)
			}
		}))
	}
}

// A degraded read can omit the row's execution. While it lacks a field the
// Start request sent, the shim reads again and sends no Stop; once a read
// carries it, the usual comparison decides.
func TestUnconfirmedLegacyStopRereadsADegradedRow(t *testing.T) {
	shortRetries(t, 50*time.Millisecond)
	const attempt = "019f8000-0000-7000-8000-0000000000a1"
	for _, tc := range []struct {
		name            string
		podUID, attempt string
		generation      int64
		client          *guardedClient
		stops           int
		want            string
	}{
		{"pod UID sent, never readable", "pod-a", "", 0, &guardedClient{degraded: true}, 0, "STARTED read degraded without its execution; no Stop was admitted"},
		{"generation sent, never readable", "", "", 1, &guardedClient{degraded: true}, 0, "read degraded without its execution"},
		{"attempt sent, never readable", "", attempt, 0, &guardedClient{degraded: true}, 0, "read degraded without its execution"},
		{"readable after three reads", "pod-a", attempt, 1, &guardedClient{degradedReads: 3, rowID: execution("pod-a", 1, attempt)}, 1, "the sandbox was stopped"},
		{"readable after three reads, another pod", "pod-a", "", 0, &guardedClient{degradedReads: 3, rowID: execution("pod-b", 0, "")}, 0, "another execution"},
		{"nothing sent, Stop by ID", "", "", 0, &guardedClient{degraded: true}, 1, "STOPPED read degraded after its Stop was admitted"},
	} {
		t.Run(tc.name, inBubble(func(t *testing.T) {
			tc.client.starts = []guardedCall{{accepted: ""}}
			annotations := withRef(sandboxPolicyRef("2"))
			if tc.podUID != "" {
				annotations[sandboxPodUIDAnnotation] = tc.podUID
			}
			if tc.generation > 0 {
				annotations[sandboxExecutionGenerationAnnotation] = strconv.FormatInt(tc.generation, 10)
			}
			if tc.attempt != "" {
				annotations[sandboxActivationAttemptIDAnnotation] = tc.attempt
			}
			_, err := runGuardedPod(t, tc.client, startPod("checkpoint restore", annotations))
			if got := tc.client.count("stop"); got != tc.stops {
				t.Fatalf("calls = %v, want %d stops; err = %v", tc.client.calls, tc.stops, err)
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

// lateRetry is a client whose first Start spends 1.8 s and answers a
// mismatch, so the guarded retry starts with about 200 ms left of a 2 s
// budget; every later Start answers then, counted in the returned count. Run
// inside synctest.Test, the 1.8 s passes on the bubble's clock: a late
// attempt capped at what remains ends at 2 s, and one given a fresh wait runs
// past it.
func lateRetry(then guardedCall) (*guardedClient, *int) {
	var calls, answered int
	return &guardedClient{startFn: func() guardedCall {
		calls++
		if calls == 1 {
			time.Sleep(1800 * time.Millisecond)
			return mismatch()
		}
		answered++
		return then
	}}, &answered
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
	if got := out.String(); got != `{"capabilities":["guarded_policy_delivery","egress_forward_rules"]}`+"\n" {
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
