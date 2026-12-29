package main

import (
	"context"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	taskAPI "github.com/containerd/containerd/api/runtime/task/v3"
	netpb "github.com/perplexityai/SPACE/shim/proto/net/policy/v1"
	pb "github.com/perplexityai/SPACE/shim/proto/sandbox/manager/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type activationPolicyClient struct {
	pb.SandboxManagerClient
	grpc.ClientConnInterface
	installedSeconds int64
	runningSeconds   int64
	supportsPolicy   bool
	lastStartRequest *pb.StartRequest
}

func (c *activationPolicyClient) Close() error { return nil }
func (c *activationPolicyClient) Invoke(_ context.Context, method string, request, response any, _ ...grpc.CallOption) error {
	if method != healthpb.Health_Check_FullMethodName || request.(*healthpb.HealthCheckRequest).Service != "space.sandbox-manager.capability.activation-policy.v1" {
		return status.Error(codes.Unimplemented, "unexpected health request")
	}
	if !c.supportsPolicy {
		return status.Error(codes.NotFound, "unknown capability")
	}
	response.(*healthpb.HealthCheckResponse).Status = healthpb.HealthCheckResponse_SERVING
	return nil
}
func (c *activationPolicyClient) Start(_ context.Context, r *pb.StartRequest, _ ...grpc.CallOption) (*pb.StartResponse, error) {
	c.lastStartRequest = r
	if r.ActivationAutoLifecycle != nil {
		c.installedSeconds = r.ActivationAutoLifecycle.Stages[0].At.Seconds
	}
	c.runningSeconds = c.installedSeconds
	return &pb.StartResponse{SandboxId: r.GetSandboxId(), Pid: 123}, nil
}
func (c *activationPolicyClient) Create(_ context.Context, r *pb.CreateRequest, _ ...grpc.CallOption) (*pb.CreateResponse, error) {
	if r.AutoLifecycle != nil {
		c.installedSeconds = r.AutoLifecycle.Stages[0].At.Seconds
	}
	return &pb.CreateResponse{SandboxId: r.GetSandboxId()}, nil
}
func (c *activationPolicyClient) Wake(context.Context, *pb.WakeRequest, ...grpc.CallOption) (*pb.WakeResponse, error) {
	c.runningSeconds = c.installedSeconds
	return &pb.WakeResponse{}, nil
}
func (c *activationPolicyClient) State(_ context.Context, r *pb.StateRequest, _ ...grpc.CallOption) (*pb.StateResponse, error) {
	return &pb.StateResponse{Sandboxes: []*pb.SandboxInfo{{SandboxId: r.SandboxIds[0], Pid: ptr(uint32(123)), Lifecycle: pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_STARTED.Enum()}}}, nil
}

const unsupportedNetworkPolicy = `{"version":"v1","egress":{"default_action":"deny"},"future_field":[]}`

func TestActivationConsumesCurrentPolicy(t *testing.T) {
	for _, tc := range []struct {
		name, checkpoint  string
		policy, supported bool
		wantSeconds       int64
		wantCode          codes.Code
		networkPolicy     string
	}{
		{"cold", "", true, true, 60, codes.OK, ""},
		{"suspend", "suspend", true, true, 60, codes.OK, ""},
		{"checkpoint", "f-example", true, true, 60, codes.OK, ""},
		{"older_worker", "suspend", true, false, 0, codes.Unavailable, ""},
		{"omitted_policy", "suspend", false, false, 30, codes.OK, ""},
		// Only a cold create consumes the network-policy annotation.
		{"cold_unsupported_network_policy", "", true, true, 0, codes.InvalidArgument, unsupportedNetworkPolicy},
		{"suspend_unsupported_network_policy", "suspend", true, true, 60, codes.OK, unsupportedNetworkPolicy},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bundle := t.TempDir()
			annotations := map[string]string{
				sandboxIDAnnotation:         "01900000-0000-7000-8000-000000000001",
				sandboxCheckpointAnnotation: tc.checkpoint,
				sandboxOwnerAnnotation:      "review@example.test",
			}
			if tc.policy {
				annotations[sandboxAutoLifecycleAuthorityAnnotation] = "cluster"
				annotations[sandboxAutoLifecycleAnnotation] = `{"wake":{"on":["access"]},"condition_sets":{"access_idle":{"kind":"inactivity","activity_source":"access"}},"stages":[{"condition_set":"access_idle","at":"60s","action":"suspend"}]}`
			}
			if tc.networkPolicy != "" {
				annotations[sandboxNetworkPolicyAnnotation] = tc.networkPolicy
				annotations[sandboxNetworkPolicyGenerationAnnotation] = "1"
			}
			raw, err := json.Marshal(map[string]any{"annotations": annotations})
			if err != nil {
				t.Fatal(err)
			}
			if err = os.WriteFile(filepath.Join(bundle, "config.json"), raw, 0600); err != nil {
				t.Fatal(err)
			}
			client := &activationPolicyClient{installedSeconds: 30, supportsPolicy: tc.supported}
			svc := &spaceTaskService{tasks: map[string]*task{}, sandboxManagerClientFactory: func() (pb.SandboxManagerClient, io.Closer, error) { return client, client, nil }}
			_, err = svc.Create(context.Background(), &taskAPI.CreateTaskRequest{ID: "activation-policy", Bundle: bundle})
			if status.Code(err) != tc.wantCode {
				t.Fatalf("Create: got %v, want %s", err, tc.wantCode)
			}
			if client.runningSeconds != tc.wantSeconds {
				t.Fatalf("activated with policy %ds, want %ds", client.runningSeconds, tc.wantSeconds)
			}
		})
	}
}

// rateLimitedHealthConn refuses its first `refusals` health checks the way
// sandbox-manager's UDS rate limiter does, then serves the capability.
type rateLimitedHealthConn struct {
	grpc.ClientConnInterface
	refusals, calls int
}

func (c *rateLimitedHealthConn) Close() error { return nil }
func (c *rateLimitedHealthConn) Invoke(_ context.Context, _ string, _, response any, opts ...grpc.CallOption) error {
	c.calls++
	if c.calls <= c.refusals {
		for _, opt := range opts {
			if option, ok := opt.(grpc.TrailerCallOption); ok {
				*option.TrailerAddr = metadata.Pairs("x-space-retry-after-ms", "1")
			}
		}
		return status.Error(codes.ResourceExhausted, "UDS gRPC request-rate limit exceeded; retry_after_ms=1")
	}
	response.(*healthpb.HealthCheckResponse).Status = healthpb.HealthCheckResponse_SERVING
	return nil
}

func TestCapabilityProbeOutlastsRateLimit(t *testing.T) {
	conn := &rateLimitedHealthConn{refusals: 3}
	if err := requireActivationPolicySupport(context.Background(), conn); err != nil {
		t.Fatalf("probe after rate-limit refusals: %v", err)
	}
	if conn.calls != 4 {
		t.Fatalf("calls = %d, want 4", conn.calls)
	}
}

func TestCapabilityProbeRateLimitedPastDeadline(t *testing.T) {
	conn := &rateLimitedHealthConn{refusals: 1 << 30}
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	err := requireCreateRequiredEnvironmentSupport(ctx, conn)
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("err = %v, want Unavailable", err)
	}
}

func TestForkRestoreSeedsNetworkPolicy(t *testing.T) {
	sourceID := "01900000-0000-7000-8000-000000000010"
	snapID := "01900000-0000-7000-8000-000000000011"
	validPolicy := `{"version":"v1","egress":{"default_action":"deny","allow":[{"domain":"api.example.test"}]}}`
	forwardRulesPolicy := `{"version":"v1","egress":{"default_action":"deny","allow":[{"domain":"api.example.test"}],"forward_rules":[{"destination":{"exact_host":"api.example.test"},"target":{"host":"proxy.example.test","port":8443}}]},"tls_interception":"on"}`

	for _, tc := range []struct {
		name          string
		networkPolicy string
		wantCode      codes.Code
		wantErrSubstr string
		wantGen       uint64
	}{
		{"valid_fork_policy", validPolicy, codes.OK, "", 1},
		{"unsupported_fork_policy", unsupportedNetworkPolicy, codes.InvalidArgument, "", 0},
		{"forward_rules_fork_policy", forwardRulesPolicy, codes.InvalidArgument, egressForwardRulesNotSupported, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bundle := t.TempDir()
			annotations := map[string]string{
				sandboxIDAnnotation:                       "01900000-0000-7000-8000-000000000012",
				sandboxOwnerAnnotation:                    "review@example.test",
				sandboxSuspendRestoreStorageURIAnnotation: "s3://snapshots/suspend/" + sourceID + "/" + snapID + "?region=us-east-1",
				sandboxArtifactRestoreAsNewAnnotation:     `{"sourceSandboxId":"` + sourceID + `","artifactSnapshotId":"` + snapID + `","targetOwner":"user:01900000-0000-7000-8000-000000000013","artifactKind":"disk"}`,
				sandboxNetworkPolicyAnnotation:            tc.networkPolicy,
				sandboxNetworkPolicyGenerationAnnotation:  "1",
				sandboxNetworkPolicyAuthorityAnnotation:   "cluster",
			}
			raw, err := json.Marshal(map[string]any{"annotations": annotations})
			if err != nil {
				t.Fatal(err)
			}
			if err = os.WriteFile(filepath.Join(bundle, "config.json"), raw, 0600); err != nil {
				t.Fatal(err)
			}
			client := &activationPolicyClient{supportsPolicy: true}
			svc := &spaceTaskService{tasks: map[string]*task{}, sandboxManagerClientFactory: func() (pb.SandboxManagerClient, io.Closer, error) { return client, client, nil }}
			_, err = svc.Create(context.Background(), &taskAPI.CreateTaskRequest{ID: "fork-netpol", Bundle: bundle})
			if status.Code(err) != tc.wantCode {
				t.Fatalf("Create: got %v, want %s", err, tc.wantCode)
			}
			if tc.wantErrSubstr != "" && !strings.Contains(err.Error(), tc.wantErrSubstr) {
				t.Fatalf("Create: err %q does not contain %q", err.Error(), tc.wantErrSubstr)
			}
			if tc.wantCode != codes.OK {
				return
			}
			restore := client.lastStartRequest.GetRestoreArtifactAsNew()
			if restore == nil || restore.GetNetworkPolicy() == nil {
				t.Fatalf("RestoreArtifactAsNew.NetworkPolicy = nil, want seeded policy")
			}
			if restore.GetNetworkPolicyGeneration() != tc.wantGen {
				t.Fatalf("NetworkPolicyGeneration = %d, want %d", restore.GetNetworkPolicyGeneration(), tc.wantGen)
			}
			if restore.GetNetworkPolicy().GetEgressDefaultAction() != netpb.EgressDefaultAction_EGRESS_DEFAULT_ACTION_DENY {
				t.Fatalf("EgressDefaultAction = %v, want DENY", restore.GetNetworkPolicy().GetEgressDefaultAction())
			}
		})
	}
}
