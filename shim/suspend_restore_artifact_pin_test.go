package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"testing"

	taskAPI "github.com/containerd/containerd/api/runtime/task/v3"
	pb "github.com/perplexityai/SPACE/shim/proto/sandbox/manager/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"
)

type suspendRestoreArtifactPinClient struct {
	pb.SandboxManagerClient
	grpc.ClientConnInterface
	healthStatus healthpb.HealthCheckResponse_ServingStatus
	healthErr    error
	probes       int
	starts       []*pb.StartRequest
}

func (c *suspendRestoreArtifactPinClient) Close() error { return nil }
func (c *suspendRestoreArtifactPinClient) Invoke(_ context.Context, method string, request, response any, _ ...grpc.CallOption) error {
	if method != healthpb.Health_Check_FullMethodName || request.(*healthpb.HealthCheckRequest).Service != suspendRestoreArtifactPinCapability {
		return status.Error(codes.Unimplemented, "unexpected health request")
	}
	c.probes++
	if c.healthErr != nil {
		return c.healthErr
	}
	response.(*healthpb.HealthCheckResponse).Status = c.healthStatus
	return nil
}
func (c *suspendRestoreArtifactPinClient) Start(_ context.Context, r *pb.StartRequest, _ ...grpc.CallOption) (*pb.StartResponse, error) {
	c.starts = append(c.starts, r)
	return &pb.StartResponse{SandboxId: r.GetSandboxId(), Pid: 321}, nil
}
func (c *suspendRestoreArtifactPinClient) State(_ context.Context, _ *pb.StateRequest, _ ...grpc.CallOption) (*pb.StateResponse, error) {
	return nil, status.Error(codes.NotFound, "absent on node")
}

func TestSuspendRestoreArtifactPinCapabilityNegotiation(t *testing.T) {
	const artifactID = "019fe000-0000-7000-8000-000000000088"

	for _, tc := range []struct {
		name            string
		checkpoint      string
		annotationValue string
		healthStatus    healthpb.HealthCheckResponse_ServingStatus
		healthErr       error
		wantProbes      int
		wantPin         string
		wantCode        codes.Code
	}{
		{
			name:            "serving_forwards_expected_local_artifact_id",
			checkpoint:      "suspend",
			annotationValue: artifactID,
			healthStatus:    healthpb.HealthCheckResponse_SERVING,
			wantProbes:      1,
			wantPin:         artifactID,
			wantCode:        codes.OK,
		},
		{
			name:            "older_worker_not_found_refuses_explicit_pin",
			checkpoint:      "suspend",
			annotationValue: artifactID,
			healthErr:       status.Error(codes.NotFound, "unknown service"),
			wantProbes:      1,
			wantCode:        codes.Unavailable,
		},
		{
			name:            "older_worker_unimplemented_refuses_explicit_pin",
			checkpoint:      "suspend",
			annotationValue: artifactID,
			healthErr:       status.Error(codes.Unimplemented, "health unimplemented"),
			wantProbes:      1,
			wantCode:        codes.Unavailable,
		},
		{
			name:            "not_serving_fails_closed",
			checkpoint:      "suspend",
			annotationValue: artifactID,
			healthStatus:    healthpb.HealthCheckResponse_NOT_SERVING,
			wantProbes:      1,
			wantCode:        codes.Unavailable,
		},
		{
			name:            "service_unknown_refuses_explicit_pin",
			checkpoint:      "suspend",
			annotationValue: artifactID,
			healthStatus:    healthpb.HealthCheckResponse_SERVICE_UNKNOWN,
			wantProbes:      1,
			wantCode:        codes.Unavailable,
		},
		{
			name:            "transport_failure_fails_closed",
			checkpoint:      "suspend",
			annotationValue: artifactID,
			healthErr:       status.Error(codes.Unavailable, "socket closed"),
			wantProbes:      1,
			wantCode:        codes.Unavailable,
		},
		{
			name:            "absent_annotation_skips_probe",
			checkpoint:      "suspend",
			annotationValue: "",
			healthErr:       status.Error(codes.Unavailable, "must not probe"),
			wantProbes:      0,
			wantPin:         "",
			wantCode:        codes.OK,
		},
		{
			name:            "malformed_artifact_id_rejected_before_probe",
			checkpoint:      "suspend",
			annotationValue: "not-a-uuid",
			healthErr:       status.Error(codes.NotFound, "unknown service"),
			wantProbes:      0,
			wantCode:        codes.InvalidArgument,
		},
		{
			name:            "stopped_checkpoint_skips_probe_and_omits_pin",
			checkpoint:      "stopped",
			annotationValue: artifactID,
			healthErr:       status.Error(codes.Unavailable, "must not probe"),
			wantProbes:      0,
			wantPin:         "",
			wantCode:        codes.OK,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bundle := t.TempDir()
			annotations := map[string]string{
				sandboxIDAnnotation:         "01900000-0000-7000-8000-000000000001",
				sandboxCheckpointAnnotation: tc.checkpoint,
				sandboxOwnerAnnotation:      "review@example.test",
			}
			if tc.annotationValue != "" {
				annotations[sandboxSuspendRestoreArtifactIDAnnotation] = tc.annotationValue
			}
			if tc.checkpoint == "stopped" {
				annotations[sandboxSuspendRestoreStorageURIAnnotation] = "s3://snapshots/stopped-disk"
			}
			raw, err := json.Marshal(map[string]any{"annotations": annotations})
			if err != nil {
				t.Fatal(err)
			}
			if err = os.WriteFile(filepath.Join(bundle, "config.json"), raw, 0600); err != nil {
				t.Fatal(err)
			}
			client := &suspendRestoreArtifactPinClient{
				healthStatus: tc.healthStatus,
				healthErr:    tc.healthErr,
			}
			svc := &spaceTaskService{
				tasks: map[string]*task{},
				sandboxManagerClientFactory: func() (pb.SandboxManagerClient, io.Closer, error) {
					return client, client, nil
				},
			}
			_, err = svc.Create(context.Background(), &taskAPI.CreateTaskRequest{
				ID:     "suspend-restore-pin",
				Bundle: bundle,
			})
			if status.Code(err) != tc.wantCode {
				t.Fatalf("Create: got %v (%s), want %s", err, status.Code(err), tc.wantCode)
			}
			if client.probes != tc.wantProbes {
				t.Fatalf("probes: got %d, want %d", client.probes, tc.wantProbes)
			}
			if tc.wantCode != codes.OK {
				if len(client.starts) != 0 {
					t.Fatalf("expected no Start call on probe failure, got %d", len(client.starts))
				}
				return
			}
			if len(client.starts) != 1 {
				t.Fatalf("starts: got %d, want 1", len(client.starts))
			}
			if got := client.starts[0].GetExpectedLocalArtifactId(); got != tc.wantPin {
				t.Fatalf("ExpectedLocalArtifactId: got %q, want %q", got, tc.wantPin)
			}
		})
	}
}

func TestPrintShimCapabilities(t *testing.T) {
	var buf bytes.Buffer
	if err := printShimCapabilities(&buf); err != nil {
		t.Fatalf("printShimCapabilities: %v", err)
	}
	var parsed shimCapabilitiesLine
	if err := json.Unmarshal(bytes.TrimSuffix(buf.Bytes(), []byte("\n")), &parsed); err != nil {
		t.Fatalf("unmarshal capabilities %q: %v", buf.String(), err)
	}
	if len(parsed.Capabilities) != 1 || parsed.Capabilities[0] != suspendRestoreArtifactPinCapability {
		t.Fatalf("capabilities = %v, want [%s]", parsed.Capabilities, suspendRestoreArtifactPinCapability)
	}
}
