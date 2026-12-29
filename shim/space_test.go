package main

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"reflect"
	"strings"
	"sync"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	eventstypes "github.com/containerd/containerd/api/events"
	taskAPI "github.com/containerd/containerd/api/runtime/task/v3"
	tasktypes "github.com/containerd/containerd/api/types/task"
	"github.com/containerd/containerd/v2/core/events"
	"github.com/containerd/errdefs"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"

	gatewaypb "github.com/perplexityai/SPACE/shim/proto/net/gateway/v1"
	netpb "github.com/perplexityai/SPACE/shim/proto/net/policy/v1"
	pb "github.com/perplexityai/SPACE/shim/proto/sandbox/manager/v1"
	operationspb "github.com/perplexityai/SPACE/shim/proto/spaced/operations/v1"
)

type fakeConn struct{}

func (fakeConn) Read([]byte) (int, error)         { return 0, io.EOF }
func (fakeConn) Write(b []byte) (int, error)      { return len(b), nil }
func (fakeConn) Close() error                     { return nil }
func (fakeConn) LocalAddr() net.Addr              { return nil }
func (fakeConn) RemoteAddr() net.Addr             { return nil }
func (fakeConn) SetDeadline(time.Time) error      { return nil }
func (fakeConn) SetReadDeadline(time.Time) error  { return nil }
func (fakeConn) SetWriteDeadline(time.Time) error { return nil }

// Contract test: the SPACE API matches on "[space-err=<Code>]" in the shim's
// error message to detect permanent sandbox creation failures. The gRPC
// status code itself is lost at the containerd CRI boundary (see
// annotateStatus comment in space.go), so the namespaced marker is the
// contract surface.
func TestAnnotateStatusSbxManagerContract(t *testing.T) {
	tests := []struct {
		name string
		code codes.Code
	}{
		{"NotFound", codes.NotFound},
		{"Unavailable", codes.Unavailable},
		{"ResourceExhausted", codes.ResourceExhausted},
		{"Internal", codes.Internal},
		// sbx-manager answers these three when the node it landed on cannot
		// execute the sandbox at all (a missing guest kernel, an incomplete
		// runtime installation, a rejected request shape, a path it refuses on
		// principle). They are the codes that distinguish "fail this create"
		// from "retry it", so the marker has to carry them intact.
		{"FailedPrecondition", codes.FailedPrecondition},
		{"InvalidArgument", codes.InvalidArgument},
		{"PermissionDenied", codes.PermissionDenied},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			grpcErr := status.Errorf(tt.code, "some sbx-manager error")
			shimErr := annotateStatus("sbx-manager Create", grpcErr)
			msg := shimErr.Error()

			wantTag := fmt.Sprintf("[space-err=%s]", tt.code.String())
			if !strings.Contains(msg, wantTag) {
				t.Fatalf("expected %q in message, got %q", wantTag, msg)
			}

			st, ok := status.FromError(shimErr)
			if !ok {
				t.Fatalf("expected gRPC status, got %T", shimErr)
			}
			if st.Code() != tt.code {
				t.Fatalf("expected code %v, got %v", tt.code, st.Code())
			}
		})
	}
}

func TestCurrentNodeIDNormalizesKubernetesNodeName(t *testing.T) {
	t.Setenv("SPACE_NODE_ID", "ip-10-0-0-1.ec2.internal")

	got := currentNodeID()
	if got == nil {
		t.Fatal("currentNodeID returned nil")
	}
	if *got != "cf764732-f94b-5b17-a7c2-8aba4d40e511" {
		t.Fatalf("currentNodeID = %q, want deterministic worker node UUID", *got)
	}
}

func TestRouteIdentityDeclaresKubernetesSubstrate(t *testing.T) {
	generation := int64(1)

	identity := routeIdentity(nil, nil, &generation, nil, nil)

	if got, want := identity.GetSubstrateKind(), gatewaypb.SandboxSubstrateKind_SANDBOX_SUBSTRATE_KIND_KUBERNETES; got != want {
		t.Fatalf("substrate kind = %v, want %v", got, want)
	}
}

func TestCurrentNodeIDPreservesUuid(t *testing.T) {
	t.Setenv("SPACE_NODE_ID", "019f8000-0000-7000-8000-0000000000aa")

	got := currentNodeID()
	if got == nil {
		t.Fatal("currentNodeID returned nil")
	}
	if *got != "019f8000-0000-7000-8000-0000000000aa" {
		t.Fatalf("currentNodeID = %q, want original UUID", *got)
	}
}

func TestDialWithConnectRetryRetriesSocketConnectErrors(t *testing.T) {
	policy := connectRetryPolicy{
		budget:        time.Second,
		initialDelay:  0,
		maxDelay:      0,
		jitterPercent: 0,
	}
	attempts := 0
	sleeps := 0

	conn, err := dialWithConnectRetry(
		context.Background(),
		"sandbox-manager",
		sbxMgrSocket,
		policy,
		func(context.Context) (net.Conn, error) {
			attempts++
			if attempts == 1 {
				return nil, os.ErrNotExist
			}
			if attempts == 2 {
				return nil, syscall.ECONNREFUSED
			}
			return fakeConn{}, nil
		},
		func(context.Context, time.Duration) error {
			sleeps++
			return nil
		},
	)
	if err != nil {
		t.Fatalf("dialWithConnectRetry returned error: %v", err)
	}
	_ = conn.Close()
	if attempts != 3 {
		t.Fatalf("attempts = %d, want 3", attempts)
	}
	if sleeps != 2 {
		t.Fatalf("sleeps = %d, want 2", sleeps)
	}
}

func TestDialWithConnectRetryDoesNotRetryNonConnectError(t *testing.T) {
	boom := errors.New("permission denied")
	attempts := 0

	_, err := dialWithConnectRetry(
		context.Background(),
		"sandbox-manager",
		sbxMgrSocket,
		defaultConnectRetryPolicy,
		func(context.Context) (net.Conn, error) {
			attempts++
			return nil, boom
		},
		func(context.Context, time.Duration) error {
			t.Fatal("sleep should not be called for non-retryable errors")
			return nil
		},
	)
	if !errors.Is(err, boom) {
		t.Fatalf("err = %v, want %v", err, boom)
	}
	if attempts != 1 {
		t.Fatalf("attempts = %d, want 1", attempts)
	}
}

func TestDialWithConnectRetryExhaustsBudget(t *testing.T) {
	policy := connectRetryPolicy{
		budget:        time.Nanosecond,
		initialDelay:  time.Millisecond,
		maxDelay:      time.Millisecond,
		jitterPercent: 0,
	}
	attempts := 0

	_, err := dialWithConnectRetry(
		context.Background(),
		"sandbox-manager",
		sbxMgrSocket,
		policy,
		func(context.Context) (net.Conn, error) {
			attempts++
			return nil, syscall.ECONNREFUSED
		},
		func(context.Context, time.Duration) error {
			t.Fatal("sleep should not be called after budget exhaustion")
			return nil
		},
	)
	if err == nil {
		t.Fatal("expected retry exhaustion error")
	}
	if attempts != 1 {
		t.Fatalf("attempts = %d, want 1", attempts)
	}
}

func TestRequestedSandboxID(t *testing.T) {
	tests := []struct {
		name        string
		annotations map[string]string
		want        string
	}{
		{
			name: "annotation takes precedence",
			annotations: map[string]string{
				sandboxIDAnnotation:              "019ddc5a-0ab7-7722-85ab-aa26ccd74259",
				"io.kubernetes.cri.sandbox-name": "space-sbx-00000000000000000000000000000000",
			},
			want: "019ddc5a-0ab7-7722-85ab-aa26ccd74259",
		},
		{
			name: "generation pod name fallback",
			annotations: map[string]string{
				"io.kubernetes.cri.sandbox-name": "space-sbx-019ddc5a0ab7772285abaa26ccd74259-g1",
			},
			want: "019ddc5a-0ab7-7722-85ab-aa26ccd74259",
		},
		{
			name: "legacy pod name fallback",
			annotations: map[string]string{
				"io.kubernetes.cri.sandbox-name": "space-sbx-019ddc5a0ab7772285abaa26ccd74259",
			},
			want: "019ddc5a-0ab7-7722-85ab-aa26ccd74259",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			spec := &ociSpec{Annotations: tt.annotations}
			got := spec.requestedSandboxID()
			if got == nil {
				t.Fatalf("requestedSandboxID() = nil, want %s", tt.want)
			}
			if got.String() != tt.want {
				t.Fatalf("requestedSandboxID() = %s, want %s", got.String(), tt.want)
			}
		})
	}
}

func TestSandboxEnv(t *testing.T) {
	tests := []struct {
		name string
		env  []string
		want map[string]string
	}{
		{name: "nil process", want: nil},
		{
			name: "parses process env",
			env: []string{
				"PATH=/usr/bin",
				"SPACE_TOKEN=kept",
				"MALFORMED",
				"=empty-key",
				"VALUE_WITH_EQUALS=a=b=c",
				"PATH=/bin",
			},
			want: map[string]string{
				"PATH":              "/bin",
				"SPACE_TOKEN":       "kept",
				"VALUE_WITH_EQUALS": "a=b=c",
			},
		},
		{
			name: "ignores entries without keys",
			env:  []string{"MALFORMED", "=empty-key"},
			want: nil,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			spec := &ociSpec{}
			if tt.env != nil {
				spec.Process = &ociProcess{Env: tt.env}
			}
			if got := spec.sandboxEnv(); !reflect.DeepEqual(got, tt.want) {
				t.Fatalf("sandboxEnv() = %#v, want %#v", got, tt.want)
			}
		})
	}
}

func TestSpacedProcessExitCode(t *testing.T) {
	signal := int32(9)
	tests := []struct {
		name string
		exit *operationspb.ProcessExit
		want uint32
	}{
		{
			name: "exited",
			exit: &operationspb.ProcessExit{Outcome: &operationspb.ProcessExit_Exited{
				Exited: &operationspb.ProcessExited{ExitCode: 17},
			}},
			want: 17,
		},
		{
			name: "signaled",
			exit: &operationspb.ProcessExit{Outcome: &operationspb.ProcessExit_Signaled{
				Signaled: &operationspb.ProcessSignaled{Signal: &signal},
			}},
			want: 137,
		},
		{
			name: "timed out without signal",
			exit: &operationspb.ProcessExit{Outcome: &operationspb.ProcessExit_TimedOut{
				TimedOut: &operationspb.ProcessTimedOut{},
			}},
			want: 124,
		},
		{
			name: "unknown",
			exit: &operationspb.ProcessExit{Outcome: &operationspb.ProcessExit_Unknown{
				Unknown: &operationspb.ProcessUnknown{},
			}},
			want: 255,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := spacedProcessExitCode(tt.exit); got != tt.want {
				t.Fatalf("spacedProcessExitCode() = %d, want %d", got, tt.want)
			}
		})
	}
}

func TestSandboxCheckpoint(t *testing.T) {
	tests := []struct {
		name        string
		annotations map[string]string
		want        *string
	}{
		{
			name:        "missing",
			annotations: map[string]string{},
		},
		{
			name: "empty",
			annotations: map[string]string{
				sandboxCheckpointAnnotation: " ",
			},
		},
		{
			name: "trims suspend checkpoint",
			annotations: map[string]string{
				sandboxCheckpointAnnotation: " suspend ",
			},
			want: ptr("suspend"),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			spec := &ociSpec{Annotations: tt.annotations}
			got := spec.sandboxCheckpoint()
			if tt.want == nil {
				if got != nil {
					t.Fatalf("sandboxCheckpoint() = %q, want nil", *got)
				}
				return
			}
			if got == nil || *got != *tt.want {
				t.Fatalf("sandboxCheckpoint() = %v, want %q", got, *tt.want)
			}
		})
	}
}

func TestSandboxResourceAnnotationsOverrideOCIResources(t *testing.T) {
	cpuQuota := int64(100000)
	cpuPeriod := uint64(100000)
	memoryLimit := int64(1024 * 1024 * 1024)
	spec := &ociSpec{
		Annotations: map[string]string{
			sandboxVCPUAnnotation:      "2",
			sandboxMemoryMiBAnnotation: "8192",
		},
		Linux: &ociLinux{Resources: &ociLinuxResources{
			CPU:    &ociLinuxCPU{Quota: &cpuQuota, Period: &cpuPeriod},
			Memory: &ociLinuxMemory{Limit: &memoryLimit},
		}},
	}

	vcpu, err := spec.sandboxVCPU()
	if err != nil {
		t.Fatalf("sandboxVCPU() error = %v", err)
	}
	memoryMiB, err := spec.sandboxMemoryMiB()
	if err != nil {
		t.Fatalf("sandboxMemoryMiB() error = %v", err)
	}

	if vcpu == nil || *vcpu != 2 {
		t.Fatalf("sandboxVCPU() = %v, want 2", vcpu)
	}
	if memoryMiB == nil || *memoryMiB != 8192 {
		t.Fatalf("sandboxMemoryMiB() = %v, want 8192", memoryMiB)
	}
}

func TestSandboxResourceAnnotationsRejectInvalidValues(t *testing.T) {
	tests := []struct {
		name       string
		annotation string
		parse      func(*ociSpec) (*uint32, error)
	}{
		{
			name:       "vcpu",
			annotation: sandboxVCPUAnnotation,
			parse:      func(spec *ociSpec) (*uint32, error) { return spec.sandboxVCPU() },
		},
		{
			name:       "memory",
			annotation: sandboxMemoryMiBAnnotation,
			parse:      func(spec *ociSpec) (*uint32, error) { return spec.sandboxMemoryMiB() },
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			spec := &ociSpec{Annotations: map[string]string{test.annotation: "0"}}

			_, err := test.parse(spec)

			if err == nil {
				t.Fatal("expected zero annotation value to be rejected")
			}
		})
	}
}

func TestPositiveUint64Annotation(t *testing.T) {
	tests := []struct {
		name        string
		annotations map[string]string
		want        *uint64
		wantErr     bool
	}{
		{name: "missing", annotations: map[string]string{}},
		{name: "valid", annotations: map[string]string{sandboxDiskIOMaxOperationsPerSecAnnotation: "5000"}, want: ptr(uint64(5000))},
		{name: "zero", annotations: map[string]string{sandboxDiskIOMaxOperationsPerSecAnnotation: "0"}, wantErr: true},
		{name: "negative", annotations: map[string]string{sandboxDiskIOMaxOperationsPerSecAnnotation: "-1"}, wantErr: true},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got, err := (&ociSpec{Annotations: test.annotations}).positiveUint64Annotation(sandboxDiskIOMaxOperationsPerSecAnnotation)
			if (err != nil) != test.wantErr {
				t.Fatalf("positiveUint64Annotation() error = %v, wantErr %t", err, test.wantErr)
			}
			if test.want == nil {
				if got != nil {
					t.Fatalf("positiveUint64Annotation() = %d, want nil", *got)
				}
				return
			}
			if got == nil || *got != *test.want {
				t.Fatalf("positiveUint64Annotation() = %v, want %d", got, *test.want)
			}
		})
	}
}

func TestSandboxSuspendRestoreStorageURI(t *testing.T) {
	tests := []struct {
		name        string
		annotations map[string]string
		want        *string
	}{
		{
			name:        "missing",
			annotations: map[string]string{},
		},
		{
			name: "empty",
			annotations: map[string]string{
				sandboxSuspendRestoreStorageURIAnnotation: " ",
			},
		},
		{
			name: "trims URI",
			annotations: map[string]string{
				sandboxSuspendRestoreStorageURIAnnotation: " s3://space/snapshot?region=us-east-1 ",
			},
			want: ptr("s3://space/snapshot?region=us-east-1"),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			spec := &ociSpec{Annotations: tt.annotations}
			got := spec.sandboxSuspendRestoreStorageURI()
			if tt.want == nil {
				if got != nil {
					t.Fatalf("sandboxSuspendRestoreStorageURI() = %q, want nil", *got)
				}
				return
			}
			if got == nil || *got != *tt.want {
				t.Fatalf("sandboxSuspendRestoreStorageURI() = %v, want %q", got, *tt.want)
			}
		})
	}
}

func TestSandboxArtifactRestoreAsNew(t *testing.T) {
	const valid = `{"sourceSandboxId":"019f8000-0000-7000-8000-000000000002","artifactSnapshotId":"019f8000-0000-7000-8000-000000000003","targetOwner":"user:019f8000-0000-7000-8000-000000000004"}`
	// Keep this literal aligned with the annotation emitted by the Rust pod builder.
	spec := &ociSpec{Annotations: map[string]string{"space.pplx.net/fork-disk-restore": valid}}

	context, err := spec.sandboxArtifactRestoreAsNew()
	if err != nil {
		t.Fatalf("sandboxArtifactRestoreAsNew() error = %v", err)
	}
	if context == nil ||
		context.SourceSandboxId != "019f8000-0000-7000-8000-000000000002" ||
		context.ArtifactSnapshotId != "019f8000-0000-7000-8000-000000000003" ||
		context.ArtifactKind != pb.ArtifactKind_ARTIFACT_KIND_DISK {
		t.Fatalf("sandboxArtifactRestoreAsNew() = %#v", context)
	}
	for _, encrypted := range []bool{false, true} {
		spec.Annotations[sandboxVolumeEncryptionAnnotation] = fmt.Sprint(encrypted)
		context, err = spec.sandboxArtifactRestoreAsNew()
		if err != nil || context.GetVolumeEncryption() != encrypted {
			t.Fatalf("restore encryption = %v, error = %v, want %v", context.GetVolumeEncryption(), err, encrypted)
		}
	}

	spec.Annotations[sandboxArtifactRestoreAsNewAnnotation] = `{"artifactSnapshotId":"019f8000-0000-7000-8000-000000000003","targetOwner":"user:019f8000-0000-7000-8000-000000000004"}`
	if _, err := spec.sandboxArtifactRestoreAsNew(); err == nil {
		t.Fatal("sandboxArtifactRestoreAsNew() accepted an invalid context")
	}
}

func TestArtifactRestoreAsNewUsesColdStartRPC(t *testing.T) {
	const valid = `{"sourceSandboxId":"019f8000-0000-7000-8000-000000000002","artifactSnapshotId":"019f8000-0000-7000-8000-000000000003","targetOwner":"user:019f8000-0000-7000-8000-000000000004"}`
	spec := &ociSpec{Annotations: map[string]string{sandboxArtifactRestoreAsNewAnnotation: valid}}

	checkpoint, artifactRestoreAsNew, useStartRPC, err := spec.sandboxStartIntent()
	if err != nil {
		t.Fatalf("sandboxStartIntent() error = %v", err)
	}
	if checkpoint != nil {
		t.Fatalf("artifact restore-as-new checkpoint = %q, want nil", *checkpoint)
	}
	if artifactRestoreAsNew == nil {
		t.Fatal("artifact restore-as-new context is nil")
	}
	if !useStartRPC {
		t.Fatal("artifact restore-as-new would bypass Start and lose its restore context")
	}
	if got := sandboxRestoreModeForLog(checkpoint, artifactRestoreAsNew); got != "artifact_disk" {
		t.Fatalf("artifact restore-as-new log mode = %q, want artifact_disk", got)
	}
}

func TestSandboxSuspendRestoreSourceNode(t *testing.T) {
	tests := []struct {
		name        string
		annotations map[string]string
		want        *string
	}{
		{name: "missing", annotations: map[string]string{}, want: nil},
		{
			name: "empty",
			annotations: map[string]string{
				sandboxSuspendRestoreSourceNodeAnnotation: " ",
			},
			want: nil,
		},
		{
			name: "trims node name",
			annotations: map[string]string{
				sandboxSuspendRestoreSourceNodeAnnotation: " space-worker-a ",
			},
			want: ptr("space-worker-a"),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			spec := &ociSpec{Annotations: tt.annotations}
			got := spec.sandboxSuspendRestoreSourceNode()
			if tt.want == nil {
				if got != nil {
					t.Fatalf("sandboxSuspendRestoreSourceNode() = %q, want nil", *got)
				}
				return
			}
			if got == nil || *got != *tt.want {
				t.Fatalf("sandboxSuspendRestoreSourceNode() = %v, want %q", got, *tt.want)
			}
		})
	}
}

func TestSandboxExecutionGeneration(t *testing.T) {
	tests := []struct {
		name        string
		annotations map[string]string
		want        *int64
		wantErr     bool
	}{
		{name: "missing", annotations: map[string]string{}, want: nil},
		{
			name: "empty",
			annotations: map[string]string{
				sandboxExecutionGenerationAnnotation: " ",
			},
			want: nil,
		},
		{
			name: "valid",
			annotations: map[string]string{
				sandboxExecutionGenerationAnnotation: "2",
			},
			want: ptr(int64(2)),
		},
		{
			name: "invalid",
			annotations: map[string]string{
				sandboxExecutionGenerationAnnotation: "g2",
			},
			wantErr: true,
		},
		{
			name: "non-positive",
			annotations: map[string]string{
				sandboxExecutionGenerationAnnotation: "0",
			},
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			spec := &ociSpec{Annotations: tt.annotations}
			got, err := spec.sandboxExecutionGeneration()
			if tt.wantErr {
				if err == nil {
					t.Fatal("sandboxExecutionGeneration() error = nil")
				}
				return
			}
			if err != nil {
				t.Fatalf("sandboxExecutionGeneration() error = %v", err)
			}
			if tt.want == nil {
				if got != nil {
					t.Fatalf("sandboxExecutionGeneration() = %d, want nil", *got)
				}
				return
			}
			if got == nil || *got != *tt.want {
				t.Fatalf("sandboxExecutionGeneration() = %v, want %d", got, *tt.want)
			}
		})
	}
}

func TestSandboxOwner(t *testing.T) {
	tests := []struct {
		name        string
		annotations map[string]string
		want        string
		wantErr     string
	}{
		{
			name: "valid",
			annotations: map[string]string{
				sandboxOwnerAnnotation: "user:019de674-63d7-7ef0-a588-8e106a878093",
			},
			want: "user:019de674-63d7-7ef0-a588-8e106a878093",
		},
		{
			name: "trims whitespace",
			annotations: map[string]string{
				sandboxOwnerAnnotation: " root@local ",
			},
			want: "root@local",
		},
		{
			name: "falls back to legacy sandbox user annotation",
			annotations: map[string]string{
				sandboxUserAnnotation: " deploy@local ",
			},
			want: "deploy@local",
		},
		{
			name: "prefers sandbox owner annotation",
			annotations: map[string]string{
				sandboxOwnerAnnotation: "user:019de674-63d7-7ef0-a588-8e106a878093",
				sandboxUserAnnotation:  "deploy@local",
			},
			want: "user:019de674-63d7-7ef0-a588-8e106a878093",
		},
		{
			name:        "missing",
			annotations: map[string]string{},
			wantErr:     sandboxUserAnnotation,
		},
		{
			name: "empty",
			annotations: map[string]string{
				sandboxOwnerAnnotation: " ",
			},
			wantErr: sandboxOwnerAnnotation,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			spec := &ociSpec{Annotations: tt.annotations}
			got, err := spec.sandboxOwner()
			if tt.wantErr != "" {
				if err == nil {
					t.Fatalf("sandboxOwner() error = nil, want %q", tt.wantErr)
				}
				if !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("sandboxOwner() error = %q, want %q", err, tt.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("sandboxOwner() error = %v", err)
			}
			if got != tt.want {
				t.Fatalf("sandboxOwner() = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestSandboxVolumeEncryption(t *testing.T) {
	tests := []struct {
		name        string
		annotations map[string]string
		want        bool
		wantErr     string
	}{
		{
			name:        "absent means plaintext",
			annotations: map[string]string{},
			want:        false,
		},
		{
			name: "empty means plaintext",
			annotations: map[string]string{
				sandboxVolumeEncryptionAnnotation: "  ",
			},
			want: false,
		},
		{
			name: "explicit false",
			annotations: map[string]string{
				sandboxVolumeEncryptionAnnotation: "false",
			},
			want: false,
		},
		{
			name: "true",
			annotations: map[string]string{
				sandboxVolumeEncryptionAnnotation: "true",
			},
			want: true,
		},
		{
			name: "trims whitespace",
			annotations: map[string]string{
				sandboxVolumeEncryptionAnnotation: " true ",
			},
			want: true,
		},
		{
			// A malformed value must fail the create rather than silently
			// downgrade a BYOK-mandated sandbox to plaintext.
			name: "malformed value is rejected",
			annotations: map[string]string{
				sandboxVolumeEncryptionAnnotation: "yes",
			},
			wantErr: sandboxVolumeEncryptionAnnotation,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			spec := &ociSpec{Annotations: tt.annotations}
			got, err := spec.sandboxVolumeEncryption()
			if tt.wantErr != "" {
				if err == nil {
					t.Fatalf("sandboxVolumeEncryption() error = nil, want %q", tt.wantErr)
				}
				if !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("sandboxVolumeEncryption() error = %q, want %q", err, tt.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("sandboxVolumeEncryption() error = %v", err)
			}
			if got != tt.want {
				t.Fatalf("sandboxVolumeEncryption() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestSandboxRootfsSizeMb(t *testing.T) {
	tests := []struct {
		name        string
		annotations map[string]string
		want        *uint32
		wantErr     string
	}{
		{
			name:        "missing",
			annotations: map[string]string{},
		},
		{
			name: "empty",
			annotations: map[string]string{
				sandboxDiskMibAnnotation: "",
			},
		},
		{
			name: "valid",
			annotations: map[string]string{
				sandboxDiskMibAnnotation: "8192",
			},
			want: ptr(uint32(8192)),
		},
		{
			name: "zero",
			annotations: map[string]string{
				sandboxDiskMibAnnotation: "0",
			},
			wantErr: "must be positive",
		},
		{
			name: "invalid",
			annotations: map[string]string{
				sandboxDiskMibAnnotation: "large",
			},
			wantErr: "must be a positive uint32",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			spec := &ociSpec{Annotations: tt.annotations}
			got, err := spec.sandboxRootfsSizeMb()
			if tt.wantErr != "" {
				if err == nil {
					t.Fatalf("sandboxRootfsSizeMb() error = nil, want %q", tt.wantErr)
				}
				if !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("sandboxRootfsSizeMb() error = %q, want %q", err, tt.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("sandboxRootfsSizeMb() error = %v", err)
			}
			if tt.want == nil {
				if got != nil {
					t.Fatalf("sandboxRootfsSizeMb() = %v, want nil", *got)
				}
				return
			}
			if got == nil || *got != *tt.want {
				t.Fatalf("sandboxRootfsSizeMb() = %v, want %v", got, *tt.want)
			}
		})
	}
}

func TestSandboxCreateBootMode(t *testing.T) {
	if got := sandboxCreateBootMode(nil); got != pb.BootMode_BOOT_MODE_UNSPECIFIED {
		t.Fatalf("sandboxCreateBootMode(nil) = %v, want unspecified", got)
	}
	diskMib := uint32(32768)
	if got := sandboxCreateBootMode(&diskMib); got != pb.BootMode_BOOT_MODE_COLD {
		t.Fatalf("sandboxCreateBootMode(disk) = %v, want cold", got)
	}
}

func TestSandboxAutoLifecycleUsesConditionSetIDs(t *testing.T) {
	spec := &ociSpec{
		Annotations: map[string]string{
			sandboxAutoLifecycleAnnotation: `{
				"wake": {"on": ["access", "command"]},
				"condition_sets": {
					"access_idle": {
						"kind": "inactivity",
						"activity_source": "access"
					},
					"command_idle": {
						"kind": "inactivity",
						"activity_source": "command",
						"max_guest_idle_extension": "5m"
					},
					"guest_activity": {
						"kind": "guest_activity"
					}
				},
				"stages": [
					{"condition_set": "access_idle", "at": "30s", "action": "pause"},
					{"condition_set": "command_idle", "at": "1m", "action": "stop"}
				]
			}`,
		},
	}

	policy, err := spec.sandboxAutoLifecycle()
	if err != nil {
		t.Fatalf("sandboxAutoLifecycle() error = %v", err)
	}

	conditionSets := map[pb.AutoLifecycleConditionSetId]*pb.AutoLifecycleConditionSet{}
	for _, conditionSet := range policy.GetConditionSets() {
		conditionSets[conditionSet.GetId()] = conditionSet
	}

	accessIdle := conditionSets[pb.AutoLifecycleConditionSetId_AUTO_LIFECYCLE_CONDITION_SET_ID_ACCESS_IDLE]
	if accessIdle == nil {
		t.Fatalf("missing access_idle condition set")
	}
	if got, want := accessIdle.GetActivitySource(), pb.AutoLifecycleActivitySource_AUTO_LIFECYCLE_ACTIVITY_SOURCE_ACCESS; got != want {
		t.Fatalf("access_idle activity source = %v, want %v", got, want)
	}

	commandIdle := conditionSets[pb.AutoLifecycleConditionSetId_AUTO_LIFECYCLE_CONDITION_SET_ID_COMMAND_IDLE]
	if commandIdle == nil {
		t.Fatalf("missing command_idle condition set")
	}
	if got, want := commandIdle.GetMaxGuestIdleExtension().AsDuration(), 5*time.Minute; got != want {
		t.Fatalf("command_idle max guest idle extension = %v, want %v", got, want)
	}

	if got, want := policy.GetStages()[0].GetConditionSet(), pb.AutoLifecycleConditionSetId_AUTO_LIFECYCLE_CONDITION_SET_ID_ACCESS_IDLE; got != want {
		t.Fatalf("first stage condition_set = %v, want %v", got, want)
	}
	if got, want := policy.GetStages()[0].GetAt().AsDuration(), 30*time.Second; got != want {
		t.Fatalf("first stage at = %v, want %v", got, want)
	}
	if got, want := policy.GetStages()[1].GetConditionSet(), pb.AutoLifecycleConditionSetId_AUTO_LIFECYCLE_CONDITION_SET_ID_COMMAND_IDLE; got != want {
		t.Fatalf("second stage condition_set = %v, want %v", got, want)
	}
}

func TestSandboxAutoLifecycleRejectsUnknownConditionSet(t *testing.T) {
	spec := &ociSpec{
		Annotations: map[string]string{
			sandboxAutoLifecycleAnnotation: `{
				"condition_sets": {
					"legacy_string_name": {"kind": "inactivity"}
				}
			}`,
		},
	}

	_, err := spec.sandboxAutoLifecycle()
	if err == nil {
		t.Fatalf("sandboxAutoLifecycle() error = nil, want unsupported condition set")
	}
	if !strings.Contains(err.Error(), "unsupported auto lifecycle condition set") {
		t.Fatalf("sandboxAutoLifecycle() error = %q, want unsupported condition set", err)
	}
}

func TestSandboxNetworkPolicyFromAnnotations(t *testing.T) {
	spec := &ociSpec{
		Annotations: map[string]string{
			sandboxNetworkPolicyAnnotation: `{
				"version": "v1",
				"egress": {
					"default_action": "deny",
					"allow": [
						{"domain": "example.com"},
						{"cidr": "10.0.0.0/8"}
					]
				}
			}
			`,
			sandboxNetworkPolicyGenerationAnnotation: "42",
		},
	}

	config, err := spec.sandboxNetworkPolicy()
	if err != nil {
		t.Fatalf("sandboxNetworkPolicy() error = %v", err)
	}
	if config.Generation != 42 {
		t.Fatalf("generation = %d, want 42", config.Generation)
	}
	if config.Authority != netpb.PolicyAuthority_POLICY_AUTHORITY_CLUSTER {
		t.Fatalf("authority = %v, want cluster", config.Authority)
	}
	if config.Policy.GetEgressDefaultAction() != netpb.EgressDefaultAction_EGRESS_DEFAULT_ACTION_DENY {
		t.Fatalf("default action = %v, want deny", config.Policy.GetEgressDefaultAction())
	}
	if got := config.Policy.GetAllow()[0].GetDomain(); got != "example.com" {
		t.Fatalf("allow[0].domain = %q, want example.com", got)
	}
	if got := config.Policy.GetAllow()[1].GetCidr(); got != "10.0.0.0/8" {
		t.Fatalf("allow[1].cidr = %q, want 10.0.0.0/8", got)
	}
}

func TestSandboxNetworkPolicyTLSInterception(t *testing.T) {
	for _, test := range []struct {
		name     string
		field    string
		wantWire string
	}{
		// Off retains the pre-field protobuf bytes, including when explicit.
		{"missing", "", "08011001"},
		{"off", `,"tls_interception":"off"`, "08011001"},
		{"on", `,"tls_interception":"on"`, "080110012802"},
		{"unknown", `,"tls_interception":"enforce"`, ""},
		{"empty", `,"tls_interception":""`, ""},
		{"null", `,"tls_interception":null`, ""},
		{"boolean", `,"tls_interception":true`, ""},
		{"uppercase", `,"tls_interception":"ON"`, ""},
		{"whitespace", `,"tls_interception":" on "`, ""},
	} {
		t.Run(test.name, func(t *testing.T) {
			spec := &ociSpec{Annotations: map[string]string{
				sandboxNetworkPolicyAnnotation:           `{"version":"v1","egress":{"default_action":"allow"}` + test.field + `}`,
				sandboxNetworkPolicyGenerationAnnotation: "1",
			}}
			config, err := spec.sandboxNetworkPolicy()
			if test.wantWire == "" {
				if err == nil || !strings.Contains(err.Error(), "tls_interception") {
					t.Fatalf("error = %v, want invalid tls_interception", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			wire, err := proto.Marshal(config.Policy)
			if err != nil {
				t.Fatal(err)
			}
			if got := fmt.Sprintf("%x", wire); got != test.wantWire {
				t.Fatalf("policy protobuf = %s, want %s", got, test.wantWire)
			}
		})
	}
}

func TestSandboxNetworkPolicyTLSInterceptionExemptions(t *testing.T) {
	for _, test := range []struct {
		name       string
		exemptions string
		valid      bool
	}{
		{"all destinations", `[{"ip":"192.0.2.10"},{"cidr":"198.51.100.0/24"},{"domain":"sensor.example.test"},{"wildcard_domain":"*.example.test"}]`, true},
		{"empty destination", `[{}]`, false},
		{"ambiguous destination", `[{"ip":"192.0.2.10","domain":"sensor.example.test"}]`, false},
		{"wrong shape", `"sensor.example.test"`, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			spec := &ociSpec{Annotations: map[string]string{
				sandboxNetworkPolicyAnnotation:           `{"version":"v1","egress":{"default_action":"deny","allow":[{"domain":"sensor.example.test"}],"deny":[{"ip":"192.0.2.20"}]},"tls_interception":"on","tls_interception_exemptions":` + test.exemptions + `}`,
				sandboxNetworkPolicyGenerationAnnotation: "1",
			}}
			config, err := spec.sandboxNetworkPolicy()
			if !test.valid {
				if err == nil || !strings.Contains(err.Error(), "tls_interception_exemptions") {
					t.Fatalf("error = %v, want invalid tls_interception_exemptions", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			wire, err := proto.Marshal(config.Policy)
			if err != nil {
				t.Fatal(err)
			}
			var received netpb.NetworkPolicyV1
			if err := proto.Unmarshal(wire, &received); err != nil {
				t.Fatal(err)
			}
			want := &netpb.NetworkPolicyV1{
				Version:             netpb.NetworkPolicyVersion_NETWORK_POLICY_VERSION_V1,
				EgressDefaultAction: netpb.EgressDefaultAction_EGRESS_DEFAULT_ACTION_DENY,
				TlsInterception:     netpb.TlsInterception_TLS_INTERCEPTION_ON,
				Allow:               []*netpb.EgressDestinationV1{{Destination: &netpb.EgressDestinationV1_Domain{Domain: "sensor.example.test"}}},
				Deny:                []*netpb.EgressDestinationV1{{Destination: &netpb.EgressDestinationV1_Ip{Ip: "192.0.2.20"}}},
				TlsInterceptionExemptions: []*netpb.EgressDestinationV1{
					{Destination: &netpb.EgressDestinationV1_Ip{Ip: "192.0.2.10"}},
					{Destination: &netpb.EgressDestinationV1_Cidr{Cidr: "198.51.100.0/24"}},
					{Destination: &netpb.EgressDestinationV1_Domain{Domain: "sensor.example.test"}},
					{Destination: &netpb.EgressDestinationV1_WildcardDomain{WildcardDomain: "*.example.test"}},
				},
			}
			if !proto.Equal(&received, want) {
				t.Fatalf("received policy = %v, want %v", &received, want)
			}
		})
	}
}

func TestSandboxNetworkPolicyCredentialRules(t *testing.T) {
	const rule = `{"rule_id":"artifact-read","destination":{"exact_host":"artifacts.example.test","path_prefix":"/files"},"credential_header_bindings":[{"header_name":"X-Artifact-Key","credential_reference_id":"00000000-0000-4000-8000-000000000001"}],"supported_http_methods":["GET","POST","HEAD"]}`
	for _, test := range []struct {
		name  string
		rules string
		valid bool
	}{
		{"default port", `[` + rule + `]`, true},
		{"explicit port", `[` + strings.Replace(rule, `"exact_host":`, `"port":8443,"exact_host":`, 1) + `]`, true},
		{"unknown method", `[` + strings.Replace(rule, `"HEAD"`, `"PUT"`, 1) + `]`, false},
		{"numeric method", `[` + strings.Replace(rule, `"HEAD"`, `3`, 1) + `]`, false},
		{"missing methods", `[` + strings.Replace(rule, `["GET","POST","HEAD"]`, `[]`, 1) + `]`, false},
		{"unknown destination field", `[` + strings.Replace(rule, `"exact_host":`, `"wildcard_host":"*.example.test","exact_host":`, 1) + `]`, false},
		{"missing destination", `[` + strings.Replace(rule, `{"exact_host":"artifacts.example.test","path_prefix":"/files"}`, `null`, 1) + `]`, false},
		{"invalid reference", `[` + strings.Replace(rule, `00000000-0000-4000-8000-000000000001`, `invalid`, 1) + `]`, false},
		{"null rule", `[null]`, false},
		{"null binding", `[` + strings.Replace(rule, `{"header_name":"X-Artifact-Key","credential_reference_id":"00000000-0000-4000-8000-000000000001"}`, `null`, 1) + `]`, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			spec := &ociSpec{Annotations: map[string]string{
				sandboxNetworkPolicyAnnotation:           `{"version":"v1","egress":{"default_action":"allow"},"tls_interception":"on","network_credential_rules":` + test.rules + `}`,
				sandboxNetworkPolicyGenerationAnnotation: "42",
			}}
			config, err := spec.sandboxNetworkPolicy()
			if !test.valid {
				if err == nil {
					t.Fatal("malformed credential rules were accepted")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			wire, err := proto.Marshal(&pb.CreateRequest{NetworkPolicy: config.Policy, NetworkPolicyGeneration: config.Generation, NetworkPolicyAuthority: config.Authority})
			if err != nil {
				t.Fatal(err)
			}
			var received pb.CreateRequest
			if err := proto.Unmarshal(wire, &received); err != nil {
				t.Fatal(err)
			}
			var port *uint32
			if test.name == "explicit port" {
				port = ptr(uint32(8443))
			}
			wantRule := &netpb.NetworkCredentialRuleV1{
				RuleId:                   "artifact-read",
				Destination:              &netpb.NetworkCredentialDestinationV1{ExactHost: "artifacts.example.test", Port: port, PathPrefix: ptr("/files")},
				CredentialHeaderBindings: []*netpb.CredentialHeaderBindingV1{{HeaderName: "X-Artifact-Key", CredentialReferenceId: "00000000-0000-4000-8000-000000000001"}},
				SupportedHttpMethods:     []netpb.NetworkCredentialHttpMethodV1{netpb.NetworkCredentialHttpMethodV1_NETWORK_CREDENTIAL_HTTP_METHOD_V1_GET, netpb.NetworkCredentialHttpMethodV1_NETWORK_CREDENTIAL_HTTP_METHOD_V1_POST, netpb.NetworkCredentialHttpMethodV1_NETWORK_CREDENTIAL_HTTP_METHOD_V1_HEAD},
			}
			if received.NetworkPolicyGeneration != 42 || received.NetworkPolicyAuthority != netpb.PolicyAuthority_POLICY_AUTHORITY_CLUSTER {
				t.Fatalf("policy identity changed: %v", &received)
			}
			rules := received.GetNetworkPolicy().GetNetworkCredentialRules()
			if len(rules) != 1 || !proto.Equal(rules[0], wantRule) {
				t.Fatalf("credential rules = %v, want %v", rules, wantRule)
			}
		})
	}
}

// The Rust policy serializer renders this fixture; every field it emits must decode strictly here.
func TestParseNetworkPolicyJSONDecodesRustFixture(t *testing.T) {
	raw, err := os.ReadFile("testdata/network-policy-v1.json")
	if err != nil {
		t.Fatal(err)
	}
	policy, err := parseNetworkPolicyJSON(string(raw))
	if err != nil {
		t.Fatalf("parseNetworkPolicyJSON(fixture) error = %v", err)
	}
	if policy.GetTlsInterception() != netpb.TlsInterception_TLS_INTERCEPTION_ON {
		t.Fatalf("tls_interception = %v, want on", policy.GetTlsInterception())
	}
	for name, destinations := range map[string][]*netpb.EgressDestinationV1{
		"allow":                       policy.GetAllow(),
		"deny":                        policy.GetDeny(),
		"tls_interception_exemptions": policy.GetTlsInterceptionExemptions(),
	} {
		if len(destinations) != 6 {
			t.Fatalf("%s has %d destinations, want 6", name, len(destinations))
		}
		if got := destinations[3].GetCidr(); !strings.HasPrefix(got, "2001:db8:") {
			t.Fatalf("%s[3].cidr = %q, want an IPv6 CIDR", name, got)
		}
		if got := destinations[5].GetWildcardDomain(); !strings.HasPrefix(got, "*.") {
			t.Fatalf("%s[5].wildcard_domain = %q, want a wildcard", name, got)
		}
	}
	rules := policy.GetNetworkCredentialRules()
	if len(rules) != 2 {
		t.Fatalf("network_credential_rules has %d rules, want 2", len(rules))
	}
	custom := rules[0]
	if custom.GetDestination().GetPort() != 8443 || custom.GetDestination().GetPathPrefix() != "/v1" {
		t.Fatalf("custom destination = %v, want port 8443 and path /v1", custom.GetDestination())
	}
	if len(custom.GetCredentialHeaderBindings()) != 2 {
		t.Fatalf("custom bindings = %v, want 2", custom.GetCredentialHeaderBindings())
	}
	wantMethods := []netpb.NetworkCredentialHttpMethodV1{
		netpb.NetworkCredentialHttpMethodV1_NETWORK_CREDENTIAL_HTTP_METHOD_V1_GET,
		netpb.NetworkCredentialHttpMethodV1_NETWORK_CREDENTIAL_HTTP_METHOD_V1_POST,
		netpb.NetworkCredentialHttpMethodV1_NETWORK_CREDENTIAL_HTTP_METHOD_V1_HEAD,
	}
	if !reflect.DeepEqual(custom.GetSupportedHttpMethods(), wantMethods) {
		t.Fatalf("custom methods = %v, want %v", custom.GetSupportedHttpMethods(), wantMethods)
	}
	if destination := rules[1].GetDestination(); destination.Port != nil || destination.PathPrefix != nil {
		t.Fatalf("default destination = %v, want port and path omitted", destination)
	}
}

// The Rust serializer renders this fixture and its protobuf encoding; the shim
// must decode the JSON to exactly that protobuf.
func TestParseNetworkPolicyJSONDecodesRustForwardRulesFixture(t *testing.T) {
	raw, err := os.ReadFile("testdata/network-policy-v1-forward-rules.json")
	if err != nil {
		t.Fatal(err)
	}
	wire, err := os.ReadFile("testdata/network-policy-v1-forward-rules.binpb")
	if err != nil {
		t.Fatal(err)
	}
	want := &netpb.NetworkPolicyV1{}
	if err := proto.Unmarshal(wire, want); err != nil {
		t.Fatal(err)
	}
	got, err := parseNetworkPolicyJSON(string(raw))
	if err != nil {
		t.Fatalf("parseNetworkPolicyJSON(fixture) error = %v", err)
	}
	if !proto.Equal(got, want) {
		t.Fatalf("shim policy = %v, want Rust's %v", got, want)
	}
}

func TestParseNetworkPolicyAllowPorts(t *testing.T) {
	const prefix = `{"version":"v1","egress":{"default_action":"deny",`
	got, err := parseNetworkPolicyJSON(prefix + `"allow":[{"domain":"git.example.test","ports":"22, 60000-65535"}]}}`)
	if err != nil {
		t.Fatalf("parseNetworkPolicyJSON error = %v", err)
	}
	ports := []*netpb.Port{{Value: &netpb.Port_Port{Port: 22}}, {Value: &netpb.Port_Range{Range: &netpb.PortRange{Lower: 60000, Upper: 65535}}}}
	want := &netpb.EgressDestinationV1{Destination: &netpb.EgressDestinationV1_Domain{Domain: "git.example.test"}, Ports: ports}
	if allow := got.GetAllow(); len(allow) != 1 || !proto.Equal(allow[0], want) {
		t.Fatalf("allow = %v, want [%v]", allow, want)
	}
	for _, invalid := range []string{`"allow":[{"domain":"a.test","ports":null}]`, `"allow":[{"domain":"a.test","ports":""}]`, `"allow":[{"domain":"a.test","ports":[22]}]`, `"allow":[{"domain":"a.test","ports":"22,"}]`, `"allow":[{"domain":"a.test","ports":"22-"}]`, `"deny":[{"domain":"a.test","ports":"22"}]`} {
		if _, err := parseNetworkPolicyJSON(prefix + invalid + `}}`); err == nil {
			t.Fatalf("parseNetworkPolicyJSON(%s) succeeded, want an error", invalid)
		}
	}
}

func TestSandboxNetworkPolicyForwardRules(t *testing.T) {
	const binding = `{"header_name":"authorization","credential_reference_id":"00000000-0000-4000-8000-000000000001"}`
	const target = `{"host":"proxy.example.net","port":8443,"path_prefix":"/in"}`
	const rule = `{"rule_id":"r1","destination":{"exact_host":"api.example.test"},"target":` + target + `,"credential_header_bindings":[` + binding + `]}`
	full := &netpb.EgressForwardRuleV1{
		RuleId:      "r1",
		Destination: &netpb.NetworkCredentialDestinationV1{ExactHost: "api.example.test"},
		Target:      &netpb.EgressForwardTargetV1{Host: "proxy.example.net", Port: 8443, PathPrefix: "/in"},
		CredentialHeaderBindings: []*netpb.CredentialHeaderBindingV1{{
			HeaderName:            "authorization",
			CredentialReferenceId: "00000000-0000-4000-8000-000000000001",
		}},
	}
	minimal := &netpb.EgressForwardRuleV1{
		RuleId:      "r1",
		Destination: &netpb.NetworkCredentialDestinationV1{ExactHost: "api.example.test"},
		Target:      &netpb.EgressForwardTargetV1{Host: "proxy.example.net"},
	}
	for _, test := range []struct {
		name  string
		rules string
		valid bool
		want  []*netpb.EgressForwardRuleV1
	}{
		{"full rule", `[` + rule + `]`, true, []*netpb.EgressForwardRuleV1{full}},
		{"minimal rule", `[{"rule_id":"r1","destination":{"exact_host":"api.example.test"},"target":{"host":"proxy.example.net"}}]`, true, []*netpb.EgressForwardRuleV1{minimal}},
		{"empty list", `[]`, true, nil},
		{"null list", `null`, false, nil},
		{"null rule", `[null]`, false, nil},
		{"missing destination", `[` + strings.Replace(rule, `{"exact_host":"api.example.test"}`, `null`, 1) + `]`, false, nil},
		{"missing target", `[` + strings.Replace(rule, `,"target":`+target, ``, 1) + `]`, false, nil},
		{"unknown rule field", `[` + strings.Replace(rule, `"rule_id":`, `"weight":1,"rule_id":`, 1) + `]`, false, nil},
		{"unknown destination field", `[` + strings.Replace(rule, `"exact_host":`, `"wildcard_host":"*.example.test","exact_host":`, 1) + `]`, false, nil},
		{"unknown target field", `[` + strings.Replace(rule, `"host":"proxy.example.net"`, `"host":"proxy.example.net","scheme":"https"`, 1) + `]`, false, nil},
		{"unknown binding field", `[` + strings.Replace(rule, `"header_name":`, `"encoding":"raw","header_name":`, 1) + `]`, false, nil},
		{"null binding", `[` + strings.Replace(rule, binding, `null`, 1) + `]`, false, nil},
		{"invalid reference", `[` + strings.Replace(rule, `00000000-0000-4000-8000-000000000001`, `invalid`, 1) + `]`, false, nil},
	} {
		t.Run(test.name, func(t *testing.T) {
			spec := &ociSpec{Annotations: map[string]string{
				sandboxNetworkPolicyAnnotation:           `{"version":"v1","egress":{"default_action":"deny","allow":[{"domain":"api.example.test"}],"forward_rules":` + test.rules + `},"tls_interception":"on"}`,
				sandboxNetworkPolicyGenerationAnnotation: "42",
			}}
			config, err := spec.sandboxNetworkPolicy()
			if !test.valid {
				if err == nil {
					t.Fatal("malformed forward rules were accepted")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if config.Generation != 42 {
				t.Fatalf("generation = %d, want 42", config.Generation)
			}
			rules := config.Policy.GetEgressForwardRules()
			if len(rules) != len(test.want) {
				t.Fatalf("forward rules = %v, want %v", rules, test.want)
			}
			for index := range rules {
				if !proto.Equal(rules[index], test.want[index]) {
					t.Fatalf("forward rule %d = %v, want %v", index, rules[index], test.want[index])
				}
			}
		})
	}
}

// A cold create whose policy carries a forward rule and no expected policy
// reference is refused before the shim asks Sandbox Manager anything.
func TestCreateRefusesEgressForwardRulesWithoutAReference(t *testing.T) {
	policy := func(rules string) map[string]string {
		return map[string]string{
			sandboxNetworkPolicyAnnotation:           `{"version":"v1","egress":{"default_action":"deny","allow":[{"domain":"api.example.test"}],"forward_rules":` + rules + `},"tls_interception":"on"}`,
			sandboxNetworkPolicyGenerationAnnotation: "1",
		}
	}
	// A required environment makes the create probe Sandbox Manager first, so
	// the probe count shows the refusal comes before any call.
	refused := policy(`[{"rule_id":"r1","destination":{"exact_host":"api.example.test"},"target":{"host":"proxy.example.net"}}]`)
	refused[sandboxEnvironmentAnnotation] = "sha256:" + strings.Repeat("e", 64)
	refused[sandboxEnvironmentRequiredAnnotation] = "true"
	client := &requiredEnvironmentClient{supported: true}
	err := createPod(t, client, refused)
	if status.Code(err) != codes.InvalidArgument || !strings.Contains(err.Error(), sandboxExpectedNetworkPolicyRefAnnotation) {
		t.Fatalf("Create error = %v, want InvalidArgument naming %s", err, sandboxExpectedNetworkPolicyRefAnnotation)
	}
	if len(client.creates) != 0 || client.probes != 0 {
		t.Fatalf("sandbox-manager saw %d creates and %d probes, want none", len(client.creates), client.probes)
	}

	// An explicit empty list is no rules, and creates as before.
	client = &requiredEnvironmentClient{}
	if err := createPod(t, client, policy(`[]`)); err != nil {
		t.Fatal(err)
	}
	if len(client.creates) != 1 || len(client.creates[0].GetNetworkPolicy().GetEgressForwardRules()) != 0 {
		t.Fatalf("creates = %v, want one without forward rules", client.creates)
	}
}

func TestSandboxNetworkPolicyRequiresGeneration(t *testing.T) {
	spec := &ociSpec{
		Annotations: map[string]string{
			sandboxNetworkPolicyAnnotation: `{
				"version": "v1",
				"egress": {"default_action": "allow"}
			}`,
		},
	}

	_, err := spec.sandboxNetworkPolicy()
	if err == nil {
		t.Fatalf("sandboxNetworkPolicy() error = nil, want missing generation")
	}
	if !strings.Contains(err.Error(), sandboxNetworkPolicyGenerationAnnotation) {
		t.Fatalf("sandboxNetworkPolicy() error = %q, want generation annotation", err)
	}
}

func TestSandboxNetworkPolicyDefaultsMissingVersionToV1(t *testing.T) {
	spec := &ociSpec{
		Annotations: map[string]string{
			sandboxNetworkPolicyAnnotation:           `{"egress":{"default_action":"allow"}}`,
			sandboxNetworkPolicyGenerationAnnotation: "7",
		},
	}
	config, err := spec.sandboxNetworkPolicy()
	if err != nil {
		t.Fatalf("sandboxNetworkPolicy() error = %v", err)
	}
	if config.Policy.GetVersion() != netpb.NetworkPolicyVersion_NETWORK_POLICY_VERSION_V1 {
		t.Fatalf("version = %v, want v1", config.Policy.GetVersion())
	}
}

func TestSandboxNetworkPolicyRejectsV2FromAnnotations(t *testing.T) {
	spec := &ociSpec{
		Annotations: map[string]string{
			sandboxNetworkPolicyAnnotation: `{
				"version": "v2",
				"egress": {
					"deny": [{"wildcard_domain": "*.evil.example"}],
					"allow": [{"cidr": "0.0.0.0/0"}, {"domain": "example.com"}]
				}
			}`,
			sandboxNetworkPolicyGenerationAnnotation: "9",
		},
	}

	_, err := spec.sandboxNetworkPolicy()
	if err == nil {
		t.Fatal("sandboxNetworkPolicy() error = nil, want unsupported V2")
	}
	if !strings.Contains(err.Error(), `unsupported network policy version "v2"`) {
		t.Fatalf("sandboxNetworkPolicy() error = %q, want unsupported V2", err)
	}
}

func TestSandboxNetworkPolicyRejectsInvalidAnnotations(t *testing.T) {
	tests := []struct {
		name        string
		policy      string
		authority   string
		wantMessage string
	}{
		{
			name:        "unknown version",
			policy:      `{"version":"v3","egress":{"default_action":"allow"}}`,
			wantMessage: "unsupported network policy version",
		},
		{
			name:        "empty version",
			policy:      `{"version":"","egress":{"default_action":"allow"}}`,
			wantMessage: "unsupported network policy version",
		},
		{
			name:        "multi destination",
			policy:      `{"version":"v1","egress":{"default_action":"allow","allow":[{"ip":"1.1.1.1","domain":"example.com"}]}}`,
			wantMessage: "exactly one of ip, cidr, domain, wildcard_domain is required",
		},
		{
			name:        "bad default action",
			policy:      `{"version":"v1","egress":{"default_action":"sometimes"}}`,
			wantMessage: "unsupported network policy egress default_action",
		},
		{
			name:        "unknown top-level field",
			policy:      `{"version":"v1","egress":{"default_action":"deny"},"future_field":[{"domain":"example.test"}]}`,
			wantMessage: `unknown field "future_field"`,
		},
		{
			name:        "unknown egress field",
			policy:      `{"version":"v1","egress":{"default_action":"allow","future_field":[]}}`,
			wantMessage: `unknown field "future_field"`,
		},
		{
			name:        "unknown destination field",
			policy:      `{"version":"v1","egress":{"default_action":"deny","allow":[{"domain":"example.test","future_field":443}]}}`,
			wantMessage: `unknown field "future_field"`,
		},
		{
			name:        "trailing object",
			policy:      `{"version":"v1","egress":{"default_action":"deny"}}{"version":"v1","egress":{"default_action":"allow"}}`,
			wantMessage: "trailing content",
		},
		{
			name:        "trailing garbage",
			policy:      `{"version":"v1","egress":{"default_action":"deny"}}junk`,
			wantMessage: "trailing content",
		},
		{
			name:        "bad authority",
			policy:      `{"version":"v1","egress":{"default_action":"allow"}}`,
			authority:   "global",
			wantMessage: sandboxNetworkPolicyAuthorityAnnotation,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			annotations := map[string]string{
				sandboxNetworkPolicyAnnotation:           test.policy,
				sandboxNetworkPolicyGenerationAnnotation: "1",
			}
			if test.authority != "" {
				annotations[sandboxNetworkPolicyAuthorityAnnotation] = test.authority
			}
			spec := &ociSpec{Annotations: annotations}
			_, err := spec.sandboxNetworkPolicy()
			if err == nil {
				t.Fatalf("sandboxNetworkPolicy() error = nil, want %q", test.wantMessage)
			}
			if !strings.Contains(err.Error(), test.wantMessage) {
				t.Fatalf("sandboxNetworkPolicy() error = %q, want %q", err, test.wantMessage)
			}
		})
	}
}

func TestTeardownWaitsForSandboxDurability(t *testing.T) {
	identity := taskTeardownIdentity{sandboxID: "sbx", executionGeneration: 7}
	client := &fakeSandboxManagerClient{
		teardownResults: []teardownSuspendResult{
			{outcome: pb.TeardownSuspendOutcome_TEARDOWN_SUSPEND_OUTCOME_PENDING},
			{outcome: pb.TeardownSuspendOutcome_TEARDOWN_SUSPEND_OUTCOME_PENDING},
			{outcome: pb.TeardownSuspendOutcome_TEARDOWN_SUSPEND_OUTCOME_DURABLE},
		},
	}

	startedAt := time.Now()
	if err := releaseTaskAfterGenerationTeardown(context.Background(), client, identity); err != nil {
		t.Fatalf("releaseTaskAfterGenerationTeardown() error = %v", err)
	}
	if elapsed := time.Since(startedAt); elapsed < 2*teardownSuspendPoll {
		t.Fatalf("teardown wait elapsed = %v, want at least two %v poll delays", elapsed, teardownSuspendPoll)
	}
	assertTeardownRequests(t, client.teardownRequests, "sbx", 7)
	if client.stopCalls != 0 || client.deleteCalls != 0 {
		t.Fatalf("destructive RPC calls = stop:%d delete:%d, want zero", client.stopCalls, client.deleteCalls)
	}
}

func TestTeardownAcceptsLegacySupersededOutcome(t *testing.T) {
	identity := taskTeardownIdentity{sandboxID: "sbx", executionGeneration: 7}
	client := &fakeSandboxManagerClient{
		teardownResults: []teardownSuspendResult{
			{outcome: pb.TeardownSuspendOutcome_TEARDOWN_SUSPEND_OUTCOME_SUPERSEDED},
		},
	}

	if err := releaseTaskAfterGenerationTeardown(context.Background(), client, identity); err != nil {
		t.Fatalf("releaseTaskAfterGenerationTeardown() error = %v", err)
	}
	assertTeardownRequests(t, client.teardownRequests, "sbx", 7)
	if client.stopCalls != 0 || client.deleteCalls != 0 {
		t.Fatalf("destructive RPC calls = stop:%d delete:%d, want zero", client.stopCalls, client.deleteCalls)
	}

	replacementActiveClient := &fakeSandboxManagerClient{}
	identity.sandboxDetached = true
	if err := releaseTaskAfterGenerationTeardown(context.Background(), replacementActiveClient, identity); err != nil {
		t.Fatalf("released releaseTaskAfterGenerationTeardown() error = %v", err)
	}
	if len(replacementActiveClient.teardownRequests) != 0 || replacementActiveClient.stopCalls != 0 || replacementActiveClient.deleteCalls != 0 {
		t.Fatal("a released old task attempted to mutate a replacement execution")
	}
}

// An annotated Pod's teardown names its pod UID on every poll, so once
// another Pod holds the sandbox at the same generation, the next poll's
// SUPERSEDED releases the task with nothing stopped or deleted.
func TestAnnotatedTeardownNamesItsPodUID(t *testing.T) {
	identity := taskTeardownIdentity{
		sandboxID:           "sbx",
		executionGeneration: 7,
		execution:           &podExecution{podUID: "pod-a", generation: 7},
	}
	client := &fakeSandboxManagerClient{
		teardownResults: []teardownSuspendResult{
			{outcome: pb.TeardownSuspendOutcome_TEARDOWN_SUSPEND_OUTCOME_PENDING, ruleApplied: true},
			{outcome: pb.TeardownSuspendOutcome_TEARDOWN_SUSPEND_OUTCOME_SUPERSEDED, ruleApplied: true},
		},
	}

	if err := releaseTaskAfterGenerationTeardown(context.Background(), client, identity); err != nil {
		t.Fatalf("releaseTaskAfterGenerationTeardown() error = %v", err)
	}
	if len(client.teardownRequests) != 2 {
		t.Fatalf("PrepareTeardownSuspend() calls = %d, want 2", len(client.teardownRequests))
	}
	for _, request := range client.teardownRequests {
		if request.GetSandboxId() != "sbx" || request.GetExecutionGeneration() != 7 || request.PodUid == nil || request.GetPodUid() != "pod-a" {
			t.Fatalf("PrepareTeardownSuspend() request = %+v, want sandbox sbx, generation 7, pod UID pod-a", request)
		}
	}
	if client.stopCalls != 0 || client.deleteCalls != 0 {
		t.Fatalf("destructive RPC calls = stop:%d delete:%d, want zero", client.stopCalls, client.deleteCalls)
	}
}

// A sandbox-manager that doesn't apply the pod UID rule answers by the
// generation alone, and the shim acts on that answer as before: it polls
// again after PENDING and releases the task on DURABLE, naming the pod UID
// on every poll and stopping or deleting nothing.
func TestAnnotatedTeardownActsOnAnAnswerWithoutThePodUIDRule(t *testing.T) {
	identity := taskTeardownIdentity{
		sandboxID:           "sbx",
		executionGeneration: 7,
		execution:           &podExecution{podUID: "pod-a", generation: 7},
	}
	client := &fakeSandboxManagerClient{
		teardownResults: []teardownSuspendResult{
			{outcome: pb.TeardownSuspendOutcome_TEARDOWN_SUSPEND_OUTCOME_PENDING},
			{outcome: pb.TeardownSuspendOutcome_TEARDOWN_SUSPEND_OUTCOME_DURABLE},
		},
	}

	if err := releaseTaskAfterGenerationTeardown(context.Background(), client, identity); err != nil {
		t.Fatalf("releaseTaskAfterGenerationTeardown() error = %v", err)
	}
	if len(client.teardownRequests) != 2 {
		t.Fatalf("PrepareTeardownSuspend() calls = %d, want 2", len(client.teardownRequests))
	}
	for _, request := range client.teardownRequests {
		if request.GetPodUid() != "pod-a" {
			t.Fatalf("PrepareTeardownSuspend() request = %+v, want one naming pod-a", request)
		}
	}
	if client.stopCalls != 0 || client.deleteCalls != 0 {
		t.Fatalf("destructive RPC calls = stop:%d delete:%d, want zero", client.stopCalls, client.deleteCalls)
	}
}

func TestLaterExecutionUsesDurableSuspendWithoutOptIn(t *testing.T) {
	podTask := &task{
		id:                  "task",
		sandboxID:           "sbx",
		executionGeneration: 2,
		generationTeardown:  requiresGenerationTeardown(2, ""),
	}
	service := &spaceTaskService{tasks: map[string]*task{"task": podTask}}
	client := &fakeSandboxManagerClient{
		teardownResults: []teardownSuspendResult{
			{outcome: pb.TeardownSuspendOutcome_TEARDOWN_SUSPEND_OUTCOME_DURABLE},
		},
	}

	detached, err := service.waitForTaskTeardownRelease(context.Background(), client, "delete", "task", podTask)

	if err != nil {
		t.Fatalf("waitForTaskTeardownRelease() error = %v", err)
	}
	if !detached {
		t.Fatal("later execution was not detached after durable suspend")
	}
	assertTeardownRequests(t, client.teardownRequests, "sbx", 2)
	if client.calls != 0 || client.stopCalls != 0 || client.deleteCalls != 0 {
		t.Fatalf("legacy teardown calls = state:%d stop:%d delete:%d, want zero", client.calls, client.stopCalls, client.deleteCalls)
	}
}

func TestRequiresGenerationTeardown(t *testing.T) {
	tests := []struct {
		name                string
		executionGeneration int64
		teardownProtocol    string
		want                bool
	}{
		{name: "first generation without annotation", executionGeneration: 1},
		{
			name:                "first generation with annotation",
			executionGeneration: 1,
			teardownProtocol:    sandboxTeardownProtocolDurableSuspend,
			want:                true,
		},
		{name: "later generation without annotation", executionGeneration: 2, want: true},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := requiresGenerationTeardown(test.executionGeneration, test.teardownProtocol); got != test.want {
				t.Fatalf("requiresGenerationTeardown() = %t, want %t", got, test.want)
			}
		})
	}
}

func TestAutoSuspendPodTeardownWaitsForDurablePublication(t *testing.T) {
	pendingObserved := make(chan struct{})
	durablePollStarted := make(chan struct{})
	publishDurable := make(chan struct{})
	var releaseDurable sync.Once
	t.Cleanup(func() {
		releaseDurable.Do(func() { close(publishDurable) })
	})
	teardownCalls := 0
	scenario := newTeardownScenario(t, func(scenario *teardownScenario) {
		scenario.client.teardownResults = []teardownSuspendResult{
			{outcome: pb.TeardownSuspendOutcome_TEARDOWN_SUSPEND_OUTCOME_PENDING},
			{outcome: pb.TeardownSuspendOutcome_TEARDOWN_SUSPEND_OUTCOME_DURABLE},
		}
		scenario.client.onTeardownCall = func() {
			teardownCalls++
			switch teardownCalls {
			case 1:
				close(pendingObserved)
			case 2:
				close(durablePollStarted)
				<-publishDurable
			}
		}
	})

	killDone := make(chan error, 1)
	go func() {
		_, err := scenario.service.Kill(context.Background(), &taskAPI.KillRequest{ID: "task"})
		killDone <- err
	}()

	select {
	case <-pendingObserved:
	case err := <-killDone:
		t.Fatalf("Kill completed before suspend was durable: %v", err)
	case <-time.After(time.Second):
		t.Fatal("Kill did not request durable suspend")
	}
	select {
	case err := <-killDone:
		t.Fatalf("Kill completed while suspend was pending: %v", err)
	default:
	}
	scenario.service.mu.Lock()
	statusWhilePending := scenario.task.status
	detachedWhilePending := scenario.task.sandboxDetached
	scenario.service.mu.Unlock()
	if statusWhilePending != tasktypes.Status_RUNNING || detachedWhilePending {
		t.Fatalf("task released while suspend was pending: status=%s detached=%t", statusWhilePending, detachedWhilePending)
	}

	select {
	case <-durablePollStarted:
	case err := <-killDone:
		t.Fatalf("Kill completed before durable publication: %v", err)
	case <-time.After(time.Second):
		t.Fatal("Kill did not continue polling for durability")
	}
	releaseDurable.Do(func() { close(publishDurable) })
	select {
	case err := <-killDone:
		if err != nil {
			t.Fatalf("Kill() error = %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Kill did not complete after suspend became durable")
	}

	if scenario.task.status != tasktypes.Status_STOPPED || !scenario.task.sandboxDetached {
		t.Fatalf("task was not detached after durable suspend: %+v", scenario.task)
	}
	assertTeardownRequests(t, scenario.client.teardownRequests, "sbx", 2)
	if scenario.client.calls != 0 || scenario.client.stopCalls != 0 || scenario.client.deleteCalls != 0 {
		t.Fatalf("legacy teardown calls = state:%d stop:%d delete:%d, want zero", scenario.client.calls, scenario.client.stopCalls, scenario.client.deleteCalls)
	}
}

func TestConcurrentKillAndDeleteWaitForOneDurableTeardown(t *testing.T) {
	pendingObserved := make(chan struct{})
	durablePollStarted := make(chan struct{})
	publishDurable := make(chan struct{})
	var releaseDurable sync.Once
	t.Cleanup(func() {
		releaseDurable.Do(func() { close(publishDurable) })
	})
	teardownCalls := 0
	scenario := newTeardownScenario(t, func(scenario *teardownScenario) {
		scenario.client.teardownResults = []teardownSuspendResult{
			{outcome: pb.TeardownSuspendOutcome_TEARDOWN_SUSPEND_OUTCOME_PENDING},
			{outcome: pb.TeardownSuspendOutcome_TEARDOWN_SUSPEND_OUTCOME_DURABLE},
		}
		scenario.client.onTeardownCall = func() {
			teardownCalls++
			switch teardownCalls {
			case 1:
				close(pendingObserved)
			case 2:
				close(durablePollStarted)
				<-publishDurable
			}
		}
	})

	killDone := make(chan error, 1)
	go func() {
		_, err := scenario.service.Kill(context.Background(), &taskAPI.KillRequest{ID: "task"})
		killDone <- err
	}()
	select {
	case <-pendingObserved:
	case <-time.After(time.Second):
		t.Fatal("Kill did not reach pending teardown")
	}
	deleteDone := make(chan error, 1)
	go func() {
		_, err := scenario.service.Delete(context.Background(), &taskAPI.DeleteRequest{ID: "task"})
		deleteDone <- err
	}()

	select {
	case err := <-deleteDone:
		t.Fatalf("Delete completed while teardown was pending: %v", err)
	default:
	}
	select {
	case <-durablePollStarted:
	case <-time.After(time.Second):
		t.Fatal("Kill did not poll for durable teardown")
	}
	releaseDurable.Do(func() { close(publishDurable) })
	for operation, done := range map[string]<-chan error{"Kill": killDone, "Delete": deleteDone} {
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("%s() error = %v", operation, err)
			}
		case <-time.After(time.Second):
			t.Fatalf("%s did not complete after durable teardown", operation)
		}
	}

	if _, ok := scenario.service.tasks["task"]; ok {
		t.Fatal("concurrent Kill and Delete left the released task in the task map")
	}
	assertTeardownRequests(t, scenario.client.teardownRequests, "sbx", 2)
	if scenario.client.stopCalls != 0 || scenario.client.deleteCalls != 0 {
		t.Fatalf("destructive RPC calls = stop:%d delete:%d, want zero", scenario.client.stopCalls, scenario.client.deleteCalls)
	}
}

func TestFirecrackerExitDeleteFailsClosedWithoutDurablePublication(t *testing.T) {
	previous := t.TempDir()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	scenario := newTeardownScenario(t, func(scenario *teardownScenario) {
		scenario.task.podCgroup = &joinedPodCgroup{previousCgroupDir: previous}
		scenario.task.pid = 999_999_999
		scenario.client.teardownResults = []teardownSuspendResult{
			{outcome: pb.TeardownSuspendOutcome_TEARDOWN_SUSPEND_OUTCOME_PENDING},
		}
		scenario.client.onTeardownCall = cancel
	})

	_, err := scenario.service.Wait(context.Background(), &taskAPI.WaitRequest{ID: "task"})
	if err != nil {
		t.Fatalf("Wait() error = %v", err)
	}
	if scenario.task.status != tasktypes.Status_STOPPED || scenario.task.sandboxDetached {
		t.Fatalf("unexpected task state after runtime exit: %+v", scenario.task)
	}
	_, err = scenario.service.Delete(ctx, &taskAPI.DeleteRequest{ID: "task"})

	if status.Code(err) != codes.Canceled {
		t.Fatalf("Delete() code = %v, want Canceled (error: %v)", status.Code(err), err)
	}
	if scenario.service.tasks["task"] != scenario.task || scenario.task.sandboxDetached {
		t.Fatal("Delete released the task without durable publication")
	}
	if _, err := os.Stat(previous + "/cgroup.procs"); !os.IsNotExist(err) {
		t.Fatalf("shim must stay in the pod cgroup until release: %v", err)
	}
	if len(scenario.client.teardownRequests) != 1 || scenario.client.calls != 0 || scenario.client.stopCalls != 0 || scenario.client.deleteCalls != 0 {
		t.Fatalf("teardown calls = prepare:%d state:%d stop:%d delete:%d", len(scenario.client.teardownRequests), scenario.client.calls, scenario.client.stopCalls, scenario.client.deleteCalls)
	}
}

func TestLaterExecutionReleasesAfterGenerationFencedDelete(t *testing.T) {
	podTask := &task{id: "task", sandboxID: "sbx", executionGeneration: 2, generationTeardown: true}
	service := &spaceTaskService{tasks: map[string]*task{"task": podTask}}
	client := &fakeSandboxManagerClient{
		teardownResults: []teardownSuspendResult{
			{outcome: pb.TeardownSuspendOutcome_TEARDOWN_SUSPEND_OUTCOME_DELETED},
		},
	}

	detached, err := service.waitForTaskTeardownRelease(context.Background(), client, "delete", "task", podTask)

	if err != nil {
		t.Fatalf("waitForTaskTeardownRelease() error = %v", err)
	}
	if !detached {
		t.Fatal("deleted sandbox task was not detached")
	}
	if len(client.teardownRequests) != 1 || client.calls != 0 {
		t.Fatalf("teardown calls = prepare:%d state:%d, want prepare:1 state:0", len(client.teardownRequests), client.calls)
	}
	if client.stopCalls != 0 || client.deleteCalls != 0 {
		t.Fatalf("destructive RPC calls = stop:%d delete:%d, want zero", client.stopCalls, client.deleteCalls)
	}
}

func TestTeardownDoesNotTreatMissingLocalRowAsDeleteProof(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	client := &fakeSandboxManagerClient{
		teardownResults: []teardownSuspendResult{
			{outcome: pb.TeardownSuspendOutcome_TEARDOWN_SUSPEND_OUTCOME_PENDING},
		},
		results: []sandboxStateResult{
			{resp: &pb.StateResponse{MissingIds: []string{"sbx"}}},
		},
		onTeardownCall: cancel,
	}

	err := releaseTaskAfterGenerationTeardown(ctx, client, taskTeardownIdentity{sandboxID: "sbx", executionGeneration: 2})

	if status.Code(err) != codes.Canceled {
		t.Fatalf("releaseTaskAfterGenerationTeardown() code = %v, want Canceled (error: %v)", status.Code(err), err)
	}
	if client.calls != 0 {
		t.Fatalf("State() calls = %d, want zero", client.calls)
	}
}

func TestFirstExecutionWithoutOptInKeepsLegacyTeardown(t *testing.T) {
	podTask := &task{
		id:                  "task",
		sandboxID:           "sbx",
		executionGeneration: 1,
		generationTeardown:  requiresGenerationTeardown(1, ""),
	}
	service := &spaceTaskService{tasks: map[string]*task{"task": podTask}}
	client := &fakeSandboxManagerClient{
		results: []sandboxStateResult{
			{resp: &pb.StateResponse{Sandboxes: []*pb.SandboxInfo{{Lifecycle: pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_STARTED.Enum()}}}},
		},
	}

	detached, err := service.waitForTaskTeardownRelease(context.Background(), client, "delete", "task", podTask)

	if err != nil {
		t.Fatalf("waitForTaskTeardownRelease() error = %v", err)
	}
	if detached {
		t.Fatal("first execution was unexpectedly detached")
	}
	if client.calls != 1 || client.stopCalls != 0 || client.deleteCalls != 1 {
		t.Fatalf("legacy teardown calls = state:%d stop:%d delete:%d, want state:1 stop:0 delete:1", client.calls, client.stopCalls, client.deleteCalls)
	}
	if len(client.teardownRequests) != 0 {
		t.Fatal("first execution without opt-in invoked durable suspend")
	}
}

func TestDetachedTaskKillAndDeleteDoNotCallSandboxManager(t *testing.T) {
	for _, operation := range []string{"kill", "delete"} {
		t.Run(operation, func(t *testing.T) {
			podTask := &task{
				id:                  "task",
				sandboxID:           "sbx",
				executionGeneration: 7,
				status:              tasktypes.Status_RUNNING,
				sandboxDetached:     true,
			}
			client := &fakeSandboxManagerClient{
				teardownResults: []teardownSuspendResult{
					{outcome: pb.TeardownSuspendOutcome_TEARDOWN_SUSPEND_OUTCOME_DURABLE},
				},
			}
			managerCalls := 0
			service := &spaceTaskService{
				tasks: map[string]*task{"task": podTask},
				sandboxManagerClientFactory: func() (pb.SandboxManagerClient, io.Closer, error) {
					managerCalls++
					return client, fakeConn{}, nil
				},
			}

			var err error
			if operation == "kill" {
				_, err = service.Kill(context.Background(), &taskAPI.KillRequest{ID: "task"})
			} else {
				_, err = service.Delete(context.Background(), &taskAPI.DeleteRequest{ID: "task"})
			}
			if err != nil {
				t.Fatalf("%s() error = %v", operation, err)
			}
			if managerCalls != 0 || len(client.teardownRequests) != 0 {
				t.Fatalf("%s contacted sbx-manager for an already-detached task", operation)
			}
		})
	}
}

func TestKillOfExitedTaskWaitsForTeardownRelease(t *testing.T) {
	pending := teardownSuspendResult{outcome: pb.TeardownSuspendOutcome_TEARDOWN_SUSPEND_OUTCOME_PENDING}
	durable := teardownSuspendResult{outcome: pb.TeardownSuspendOutcome_TEARDOWN_SUSPEND_OUTCOME_DURABLE}

	t.Run("polls until durable", func(t *testing.T) {
		publisher := &fakePublisher{}
		scenario := newTeardownScenario(t, func(scenario *teardownScenario) {
			scenario.task.status = tasktypes.Status_STOPPED
			scenario.task.pid = 42
			scenario.client.teardownResults = []teardownSuspendResult{pending, durable}
		})
		scenario.service.publisher = publisher

		if _, err := scenario.service.Kill(context.Background(), &taskAPI.KillRequest{ID: "task"}); err != nil {
			t.Fatalf("Kill() error = %v", err)
		}
		if !scenario.task.sandboxDetached {
			t.Fatal("Kill() did not record the release proof")
		}
		assertTeardownRequests(t, scenario.client.teardownRequests, "sbx", 2)
		if len(scenario.client.teardownRequests) != 2 {
			t.Fatalf("Kill() polled %d times, want 2", len(scenario.client.teardownRequests))
		}
		// containerd's sandbox exit handling stopped when its Delete timed out;
		// the re-announced exit is what lets it delete the released task.
		if len(publisher.events) != 1 || publisher.topics[0] != "/tasks/exit" {
			t.Fatalf("published %v %v, want one task exit", publisher.topics, publisher.events)
		}
		if exit, ok := publisher.events[0].(*eventstypes.TaskExit); !ok || exit.ID != "task" || exit.ContainerID != "task" || exit.Pid != 42 {
			t.Fatalf("published exit = %+v, want the sandbox task's exit", publisher.events[0])
		}

		// Until Delete, each later Kill re-announces the exit without polling.
		if _, err := scenario.service.Kill(context.Background(), &taskAPI.KillRequest{ID: "task"}); err != nil {
			t.Fatalf("second Kill() error = %v", err)
		}
		if len(scenario.client.teardownRequests) != 2 || len(publisher.events) != 2 {
			t.Fatalf("second Kill: %d requests, %d events; want 2 and 2", len(scenario.client.teardownRequests), len(publisher.events))
		}
		if _, err := scenario.service.Delete(context.Background(), &taskAPI.DeleteRequest{ID: "task"}); err != nil {
			t.Fatalf("Delete() error = %v", err)
		}
		if _, exists := scenario.service.tasks["task"]; exists {
			t.Fatal("Delete() left the released task in the task map")
		}
		// containerd's handling has succeeded once Delete removed the task.
		if _, err := scenario.service.Kill(context.Background(), &taskAPI.KillRequest{ID: "task"}); err != nil {
			t.Fatalf("Kill() after Delete error = %v", err)
		}
		if len(scenario.client.teardownRequests) != 2 || len(publisher.events) != 2 {
			t.Fatalf("deleted task polled or published: %d requests, %d events", len(scenario.client.teardownRequests), len(publisher.events))
		}
	})

	t.Run("failed announcement is retried by the next Kill", func(t *testing.T) {
		publisher := &fakePublisher{failures: 1}
		scenario := newTeardownScenario(t, func(scenario *teardownScenario) {
			scenario.task.status = tasktypes.Status_STOPPED
			scenario.client.teardownResults = []teardownSuspendResult{durable}
		})
		scenario.service.publisher = publisher

		for attempt := 1; attempt <= 2; attempt++ {
			if _, err := scenario.service.Kill(context.Background(), &taskAPI.KillRequest{ID: "task"}); err != nil {
				t.Fatalf("Kill() attempt %d error = %v", attempt, err)
			}
		}
		if publisher.attempts != 2 || len(publisher.events) != 1 {
			t.Fatalf("publish attempts = %d, delivered = %d; want a retry after the failed send", publisher.attempts, len(publisher.events))
		}
		if len(scenario.client.teardownRequests) != 1 {
			t.Fatalf("retry polled sbx-manager again: %d requests", len(scenario.client.teardownRequests))
		}
	})

	t.Run("overlapping Kills each announce the exit", func(t *testing.T) {
		publisher := &fakePublisher{}
		firstPoll := make(chan struct{})
		releaseFirstPoll := make(chan struct{})
		scenario := newTeardownScenario(t, func(scenario *teardownScenario) {
			scenario.task.status = tasktypes.Status_STOPPED
			scenario.client.teardownResults = []teardownSuspendResult{durable}
			scenario.client.onTeardownCall = func() {
				close(firstPoll)
				<-releaseFirstPoll
			}
		})
		scenario.service.publisher = publisher

		errs := make(chan error, 2)
		kill := func() {
			_, err := scenario.service.Kill(context.Background(), &taskAPI.KillRequest{ID: "task"})
			errs <- err
		}
		go kill()
		<-firstPoll
		// The second Kill either waits behind the first or arrives after the
		// release; both paths announce, so the count holds for either order.
		go kill()
		close(releaseFirstPoll)
		for range 2 {
			if err := <-errs; err != nil {
				t.Fatalf("Kill() error = %v", err)
			}
		}
		if len(publisher.events) != 2 || len(scenario.client.teardownRequests) != 1 {
			t.Fatalf("overlapping Kills: %d events, %d polls; want 2 and 1", len(publisher.events), len(scenario.client.teardownRequests))
		}
	})

	t.Run("running task stop publishes nothing", func(t *testing.T) {
		publisher := &fakePublisher{}
		scenario := newTeardownScenario(t, func(scenario *teardownScenario) {
			scenario.client.teardownResults = []teardownSuspendResult{durable}
		})
		scenario.service.publisher = publisher

		if _, err := scenario.service.Kill(context.Background(), &taskAPI.KillRequest{ID: "task"}); err != nil {
			t.Fatalf("Kill() error = %v", err)
		}
		// containerd observes this stop through Wait and handles it itself,
		// so a later Kill of the stopped task has no exit to re-announce.
		if _, err := scenario.service.Kill(context.Background(), &taskAPI.KillRequest{ID: "task"}); err != nil {
			t.Fatalf("second Kill() error = %v", err)
		}
		if len(publisher.events) != 0 {
			t.Fatalf("Kill() of a running task published %v", publisher.events)
		}
	})

	t.Run("pending stays retryable", func(t *testing.T) {
		publisher := &fakePublisher{}
		scenario := newTeardownScenario(t, func(scenario *teardownScenario) {
			scenario.task.status = tasktypes.Status_STOPPED
			scenario.client.teardownResults = []teardownSuspendResult{pending}
		})
		scenario.service.publisher = publisher
		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancel()

		_, err := scenario.service.Kill(ctx, &taskAPI.KillRequest{ID: "task"})

		if status.Code(err) != codes.DeadlineExceeded || !retryableSandboxStatusError(err) {
			t.Fatalf("Kill() error = %v, want retryable DeadlineExceeded", err)
		}
		if scenario.service.tasks["task"] != scenario.task || scenario.task.sandboxDetached || len(publisher.events) != 0 {
			t.Fatal("Kill() released the task without durable publication")
		}
	})

	for _, tc := range []struct {
		name string
		task func(*task)
	}{
		{"released", func(task *task) { task.sandboxDetached = true }},
		{"legacy", func(task *task) {
			task.executionGeneration = 1
			task.generationTeardown = requiresGenerationTeardown(1, "")
		}},
	} {
		t.Run(tc.name+" returns immediately", func(t *testing.T) {
			managerCalls := 0
			scenario := newTeardownScenario(t, func(scenario *teardownScenario) {
				scenario.task.status = tasktypes.Status_STOPPED
				tc.task(scenario.task)
			})
			scenario.service.sandboxManagerClientFactory = func() (pb.SandboxManagerClient, io.Closer, error) {
				managerCalls++
				return scenario.client, fakeConn{}, nil
			}

			if _, err := scenario.service.Kill(context.Background(), &taskAPI.KillRequest{ID: "task"}); err != nil {
				t.Fatalf("Kill() error = %v", err)
			}
			if managerCalls != 0 {
				t.Fatalf("Kill() contacted sbx-manager %d times for a stopped %s task", managerCalls, tc.name)
			}
		})
	}
}

func TestWaitForTaskTeardownReleaseDoesNotHoldServiceLockWhilePolling(t *testing.T) {
	podTask := &task{id: "task", sandboxID: "sbx", executionGeneration: 7, generationTeardown: true}
	service := &spaceTaskService{tasks: map[string]*task{"task": podTask}}
	pollStarted := make(chan struct{})
	releasePoll := make(chan struct{})
	client := &fakeSandboxManagerClient{
		teardownResults: []teardownSuspendResult{
			{outcome: pb.TeardownSuspendOutcome_TEARDOWN_SUSPEND_OUTCOME_DURABLE},
		},
		onTeardownCall: func() {
			close(pollStarted)
			<-releasePoll
		},
	}

	waitDone := make(chan error, 1)
	go func() {
		_, err := service.waitForTaskTeardownRelease(context.Background(), client, "delete", "task", podTask)
		waitDone <- err
	}()
	<-pollStarted

	stateDone := make(chan error, 1)
	go func() {
		_, err := service.State(context.Background(), &taskAPI.StateRequest{ID: "task"})
		stateDone <- err
	}()
	select {
	case err := <-stateDone:
		if err != nil {
			t.Fatalf("State() while teardown polls returned error: %v", err)
		}
	case <-time.After(time.Second):
		close(releasePoll)
		<-waitDone
		t.Fatal("task service lock was held while teardown polled sbx-manager")
	}

	close(releasePoll)
	if err := <-waitDone; err != nil {
		t.Fatalf("waitForTaskTeardownRelease() error = %v", err)
	}
}

func TestTaskTeardownAbortsWhenTaskIsReplacedDuringManagerPoll(t *testing.T) {
	for _, operation := range []string{"kill", "delete"} {
		t.Run(operation, func(t *testing.T) {
			original := &task{
				id:                  "task",
				sandboxID:           "sbx",
				executionGeneration: 7,
				generationTeardown:  true,
				status:              tasktypes.Status_RUNNING,
			}
			replacement := &task{
				id:                  "task",
				sandboxID:           "sbx",
				executionGeneration: 8,
				generationTeardown:  true,
				status:              tasktypes.Status_RUNNING,
			}
			pollStarted := make(chan struct{})
			releasePoll := make(chan struct{})
			client := &fakeSandboxManagerClient{
				teardownResults: []teardownSuspendResult{
					{outcome: pb.TeardownSuspendOutcome_TEARDOWN_SUSPEND_OUTCOME_DURABLE},
				},
				onTeardownCall: func() {
					close(pollStarted)
					<-releasePoll
				},
			}
			service := &spaceTaskService{
				tasks: map[string]*task{"task": original},
				sandboxManagerClientFactory: func() (pb.SandboxManagerClient, io.Closer, error) {
					return client, fakeConn{}, nil
				},
			}

			callDone := make(chan error, 1)
			go func() {
				if operation == "kill" {
					_, err := service.Kill(context.Background(), &taskAPI.KillRequest{ID: "task"})
					callDone <- err
					return
				}
				_, err := service.Delete(context.Background(), &taskAPI.DeleteRequest{ID: "task"})
				callDone <- err
			}()

			<-pollStarted
			service.mu.Lock()
			service.tasks["task"] = replacement
			service.mu.Unlock()
			close(releasePoll)

			if err := <-callDone; status.Code(err) != codes.Aborted {
				t.Fatalf("%s code = %v, want Aborted (error: %v)", operation, status.Code(err), err)
			}
			service.mu.Lock()
			current := service.tasks["task"]
			service.mu.Unlock()
			if current != replacement {
				t.Fatalf("%s changed the replacement task entry", operation)
			}
			if replacement.status != tasktypes.Status_RUNNING || replacement.sandboxDetached {
				t.Fatalf("%s mutated replacement task: %+v", operation, replacement)
			}
			if original.status != tasktypes.Status_RUNNING || original.sandboxDetached {
				t.Fatalf("%s mutated stale task: %+v", operation, original)
			}
		})
	}
}

func TestKillAndDeleteReleaseRetiredExecution(t *testing.T) {
	for _, outcome := range []pb.TeardownSuspendOutcome{
		pb.TeardownSuspendOutcome_TEARDOWN_SUSPEND_OUTCOME_DURABLE,
		pb.TeardownSuspendOutcome_TEARDOWN_SUSPEND_OUTCOME_SUPERSEDED,
		pb.TeardownSuspendOutcome_TEARDOWN_SUSPEND_OUTCOME_DELETED,
	} {
		for _, operation := range []string{"kill", "delete"} {
			t.Run(outcome.String()+"/"+operation, func(t *testing.T) {
				scenario := newTeardownScenario(t, func(scenario *teardownScenario) {
					scenario.client.teardownResults = []teardownSuspendResult{{outcome: outcome}}
				})
				previous := t.TempDir()
				scenario.task.podCgroup = &joinedPodCgroup{previousCgroupDir: previous}
				var err error
				if operation == "kill" {
					_, err = scenario.service.Kill(context.Background(), &taskAPI.KillRequest{ID: "task"})
					if scenario.task.status != tasktypes.Status_STOPPED || !scenario.task.sandboxDetached {
						t.Fatalf("Kill left the retired task attached: %+v", scenario.task)
					}
				} else {
					_, err = scenario.service.Delete(context.Background(), &taskAPI.DeleteRequest{ID: "task"})
					if _, exists := scenario.service.tasks["task"]; exists {
						t.Fatal("Delete left the retired task in the task map")
					}
				}
				if err != nil {
					t.Fatalf("%s() error = %v", operation, err)
				}
				if pid, err := os.ReadFile(previous + "/cgroup.procs"); err != nil || string(pid) != fmt.Sprint(os.Getpid()) {
					t.Fatalf("shim didn't leave the retired pod cgroup: pid=%q err=%v", pid, err)
				}
				assertTeardownRequests(t, scenario.client.teardownRequests, "sbx", 2)
				if scenario.client.stopCalls != 0 || scenario.client.deleteCalls != 0 {
					t.Fatalf("release mutated sandbox: Stop=%d Delete=%d", scenario.client.stopCalls, scenario.client.deleteCalls)
				}
			})
		}
	}
}

func TestDeleteRemovesCurrentTaskAfterDurableTeardownProof(t *testing.T) {
	commands := withFakeCommands(t, func(_ string, args []string) ([]byte, error) {
		command := strings.Join(args, " ")
		switch {
		case strings.Contains(command, "-a list chain ip space_dataplane prerouting"):
			return []byte("comment \"space-sbx-sbx\" # handle 7\n"), nil
		case strings.Contains(command, "-a list chain ip space_dataplane postrouting"):
			return []byte("comment \"space-sbx-sbx\" # handle 8\n"), nil
		default:
			return nil, nil
		}
	})
	stdout, err := os.CreateTemp(t.TempDir(), "stdout")
	if err != nil {
		t.Fatalf("create stdout: %v", err)
	}
	stderr, err := os.CreateTemp(t.TempDir(), "stderr")
	if err != nil {
		t.Fatalf("create stderr: %v", err)
	}
	podTask := &task{
		id:                  "task",
		sandboxID:           "sbx",
		executionGeneration: 7,
		generationTeardown:  true,
		status:              tasktypes.Status_RUNNING,
		netnsPath:           "/var/run/netns/cni-test",
		stdout:              stdout,
		stderr:              stderr,
	}
	client := &fakeSandboxManagerClient{
		teardownResults: []teardownSuspendResult{
			{outcome: pb.TeardownSuspendOutcome_TEARDOWN_SUSPEND_OUTCOME_DURABLE},
		},
	}
	service := &spaceTaskService{
		tasks: map[string]*task{"task": podTask},
		sandboxManagerClientFactory: func() (pb.SandboxManagerClient, io.Closer, error) {
			return client, fakeConn{}, nil
		},
	}

	if _, err := service.Delete(context.Background(), &taskAPI.DeleteRequest{ID: "task"}); err != nil {
		t.Fatalf("Delete() error = %v", err)
	}
	if _, ok := service.tasks["task"]; ok {
		t.Fatal("Delete() left the released task in the task map")
	}
	if podTask.stdout != nil || podTask.stderr != nil {
		t.Fatalf("Delete() left task FIFOs open: stdout=%v stderr=%v", podTask.stdout, podTask.stderr)
	}
	assertCommand(t, *commands, "ip netns exec cni-test nft delete rule ip space_dataplane prerouting handle 7")
	assertCommand(t, *commands, "ip netns exec cni-test nft delete rule ip space_dataplane postrouting handle 8")
}

func TestTeardownSuspendBudget(t *testing.T) {
	tests := []struct {
		name        string
		remaining   time.Duration
		hasDeadline bool
		want        time.Duration
	}{
		{name: "no caller deadline", want: teardownSuspendNoDeadlineWait},
		{name: "short caller deadline", remaining: 2 * time.Second, hasDeadline: true, want: 2 * time.Second},
		{name: "long caller deadline", remaining: time.Minute, hasDeadline: true, want: teardownSuspendMaxWait},
		{name: "expired caller deadline", remaining: -time.Second, hasDeadline: true, want: time.Nanosecond},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := teardownSuspendBudget(tt.remaining, tt.hasDeadline); got != tt.want {
				t.Fatalf("teardownSuspendBudget() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestTeardownFailsClosed(t *testing.T) {
	pending := teardownSuspendResult{outcome: pb.TeardownSuspendOutcome_TEARDOWN_SUSPEND_OUTCOME_PENDING}
	refused := teardownSuspendResult{err: status.Error(codes.FailedPrecondition, "refused")}
	tests := []struct {
		name     string
		identity taskTeardownIdentity
		results  []teardownSuspendResult
		wantCode codes.Code
		// wantCalls PrepareTeardownSuspend calls are made; the wait ends
		// during call endWaitOnCall, or before any call when it is -1.
		wantCalls     int
		endWaitOnCall int
		// Only a wait that ended after sbx-manager answered PENDING is an
		// in-progress suspend; every refusal must stay a failure.
		wantPending bool
	}{
		{
			name:      "missing execution generation fails before the RPC",
			identity:  taskTeardownIdentity{sandboxID: "sbx"},
			results:   []teardownSuspendResult{{outcome: pb.TeardownSuspendOutcome_TEARDOWN_SUSPEND_OUTCOME_DURABLE}},
			wantCode:  codes.FailedPrecondition,
			wantCalls: 0,
		},
		{
			name:      "sandbox manager unavailable",
			identity:  taskTeardownIdentity{sandboxID: "sbx", executionGeneration: 8},
			results:   []teardownSuspendResult{{err: status.Error(codes.Unavailable, "unavailable")}},
			wantCode:  codes.Unavailable,
			wantCalls: 1,
		},
		{
			name:          "still pending at cancellation",
			identity:      taskTeardownIdentity{sandboxID: "sbx", executionGeneration: 8},
			results:       []teardownSuspendResult{pending},
			wantCode:      codes.Canceled,
			wantCalls:     1,
			endWaitOnCall: 1,
			wantPending:   true,
		},
		{
			name:          "pending until the wait ends during the next call",
			identity:      taskTeardownIdentity{sandboxID: "sbx", executionGeneration: 8},
			results:       []teardownSuspendResult{pending, {err: status.Error(codes.Canceled, "context canceled")}},
			wantCode:      codes.Canceled,
			wantCalls:     2,
			endWaitOnCall: 2,
			wantPending:   true,
		},
		{
			name:      "refused after pending while the wait runs",
			identity:  taskTeardownIdentity{sandboxID: "sbx", executionGeneration: 8},
			results:   []teardownSuspendResult{pending, refused},
			wantCode:  codes.FailedPrecondition,
			wantCalls: 2,
		},
		{
			name:          "refused after pending as the wait ends",
			identity:      taskTeardownIdentity{sandboxID: "sbx", executionGeneration: 8},
			results:       []teardownSuspendResult{pending, refused},
			wantCode:      codes.FailedPrecondition,
			wantCalls:     2,
			endWaitOnCall: 2,
		},
		{
			name:          "wait ended before any pending",
			identity:      taskTeardownIdentity{sandboxID: "sbx", executionGeneration: 8},
			results:       []teardownSuspendResult{pending},
			wantCode:      codes.Canceled,
			wantCalls:     0,
			endWaitOnCall: -1,
		},
		{
			name:      "unspecified outcome",
			identity:  taskTeardownIdentity{sandboxID: "sbx", executionGeneration: 8},
			results:   []teardownSuspendResult{{}},
			wantCode:  codes.Internal,
			wantCalls: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			client := &fakeSandboxManagerClient{teardownResults: tt.results}
			switch {
			case tt.endWaitOnCall < 0:
				cancel()
			case tt.endWaitOnCall > 0:
				client.onTeardownCall = func() {
					if len(client.teardownRequests) == tt.endWaitOnCall {
						cancel()
					}
				}
			}

			err := releaseTaskAfterGenerationTeardown(ctx, client, tt.identity)
			if status.Code(err) != tt.wantCode {
				t.Fatalf("releaseTaskAfterGenerationTeardown() code = %v, want %v (error: %v)", status.Code(err), tt.wantCode, err)
			}
			if len(client.teardownRequests) != tt.wantCalls {
				t.Fatalf("PrepareTeardownSuspend() calls = %d, want %d", len(client.teardownRequests), tt.wantCalls)
			}
			var pending *teardownReleasePendingError
			if got := errors.As(err, &pending); got != tt.wantPending {
				t.Fatalf("releaseTaskAfterGenerationTeardown() pending = %v, want %v (error: %v)", got, tt.wantPending, err)
			}
			if client.stopCalls != 0 || client.deleteCalls != 0 {
				t.Fatalf("destructive RPC calls = stop:%d delete:%d, want zero", client.stopCalls, client.deleteCalls)
			}
		})
	}
}

func TestLegacyPodTeardownPreservesUserStoppedRootfs(t *testing.T) {
	for _, tc := range []struct {
		name  string
		state sandboxStateResult
	}{
		{"stopped", sandboxStateResult{resp: &pb.StateResponse{Sandboxes: []*pb.SandboxInfo{{Lifecycle: pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_STOPPED.Enum()}}}}},
		// The guest can exit, and containerd tear its task down, before
		// sbx-manager finishes the user's stop.
		{"stopping", sandboxStateResult{resp: &pb.StateResponse{Sandboxes: []*pb.SandboxInfo{{Lifecycle: pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_STOPPING.Enum()}}}}},
		// A stop or suspend whose cleanup failed keeps its completion.
		{"stop cleanup required", ownedCleanup(pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_STOPPING, pb.SandboxCleanupState_SANDBOX_CLEANUP_STATE_REQUIRED, pb.SandboxCleanupCompletion_SANDBOX_CLEANUP_COMPLETION_MARK_STOPPED)},
		{"stop cleanup failed", ownedCleanup(pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_STOPPING, pb.SandboxCleanupState_SANDBOX_CLEANUP_STATE_FAILED, pb.SandboxCleanupCompletion_SANDBOX_CLEANUP_COMPLETION_MARK_STOPPED)},
		{"suspend cleanup failed", ownedCleanup(pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_SUSPENDING, pb.SandboxCleanupState_SANDBOX_CLEANUP_STATE_FAILED, pb.SandboxCleanupCompletion_SANDBOX_CLEANUP_COMPLETION_MARK_SUSPENDED)},
		{"missing", sandboxStateResult{err: status.Error(codes.NotFound, "sandbox absent")}},
		{"empty", sandboxStateResult{resp: &pb.StateResponse{}}},
	} {
		for _, operation := range []string{"kill", "delete"} {
			t.Run(tc.name+"/"+operation, func(t *testing.T) {
				client := &fakeSandboxManagerClient{results: []sandboxStateResult{tc.state}}
				identity := taskTeardownIdentity{sandboxID: "sbx", executionGeneration: 7}

				detached, err := releaseLegacyTaskTeardown(context.Background(), client, operation, identity, nil)
				if err != nil {
					t.Fatalf("releaseLegacyTaskTeardown() error = %v", err)
				}
				if !detached {
					t.Fatal("user-stopped sandbox must be detached from its terminating pod")
				}
				if len(client.teardownRequests) != 0 {
					t.Fatal("legacy pod teardown invoked planned suspend")
				}
				if client.stopCalls != 0 || client.deleteCalls != 0 {
					t.Fatalf("user-stopped sandbox mutated: stop:%d delete:%d", client.stopCalls, client.deleteCalls)
				}
			})
		}
	}
}

func cleanupState(lifecycle pb.SandboxLifecycleState, completion *pb.SandboxCleanupCompletion) sandboxStateResult {
	sandbox := &pb.SandboxInfo{Lifecycle: lifecycle.Enum()}
	if completion != nil {
		sandbox.Cleanup = &pb.SandboxCleanup{Completion: *completion}
	}
	return sandboxStateResult{resp: &pb.StateResponse{Sandboxes: []*pb.SandboxInfo{sandbox}}}
}

// ownedCleanup is a row the cleanup in state owns, published under the
// teardown transition it is over.
func ownedCleanup(lifecycle pb.SandboxLifecycleState, state pb.SandboxCleanupState, completion pb.SandboxCleanupCompletion) sandboxStateResult {
	sandbox := &pb.SandboxInfo{Lifecycle: lifecycle.Enum(), Cleanup: &pb.SandboxCleanup{Completion: completion, State: state}}
	return sandboxStateResult{resp: &pb.StateResponse{Sandboxes: []*pb.SandboxInfo{sandbox}}}
}

// Without a cleanup state, a published completion can be an armed activation's
// rollback target while the start runs. These are the shapes sbx-manager
// publishes today, each with its lifecycle's answer spelled out.
func TestLegacyTeardownKeepsTheLifecycleAnswerForArmedActivations(t *testing.T) {
	for _, tc := range []struct {
		name       string
		lifecycle  pb.SandboxLifecycleState
		completion pb.SandboxCleanupCompletion
		stopIssued bool
		release    bool
	}{
		{"cold start from stopped", pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_STARTING, pb.SandboxCleanupCompletion_SANDBOX_CLEANUP_COMPLETION_MARK_STOPPED, false, false},
		{"cold start from suspended", pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_STARTING, pb.SandboxCleanupCompletion_SANDBOX_CLEANUP_COMPLETION_MARK_SUSPENDED, false, false},
		{"first start", pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_STARTING, pb.SandboxCleanupCompletion_SANDBOX_CLEANUP_COMPLETION_MARK_CREATED, false, false},
		{"create", pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_CREATING, pb.SandboxCleanupCompletion_SANDBOX_CLEANUP_COMPLETION_DELETE_ROW, false, false},
		{"create guard", pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_CREATED, pb.SandboxCleanupCompletion_SANDBOX_CLEANUP_COMPLETION_DELETE_ROW, false, false},
		{"restore", pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_RESTORING, pb.SandboxCleanupCompletion_SANDBOX_CLEANUP_COMPLETION_MARK_SUSPENDED, false, true},
		{"restore after own stop", pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_RESTORING, pb.SandboxCleanupCompletion_SANDBOX_CLEANUP_COMPLETION_MARK_SUSPENDED, true, true},
		{"stopping with suspend target", pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_STOPPING, pb.SandboxCleanupCompletion_SANDBOX_CLEANUP_COMPLETION_MARK_SUSPENDED, false, true},
		{"stopping after own stop", pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_STOPPING, pb.SandboxCleanupCompletion_SANDBOX_CLEANUP_COMPLETION_MARK_SUSPENDED, true, false},
	} {
		for _, operation := range []string{"kill", "delete"} {
			t.Run(tc.name+"/"+operation, func(t *testing.T) {
				client := &fakeSandboxManagerClient{results: []sandboxStateResult{cleanupState(tc.lifecycle, tc.completion.Enum())}}
				identity := taskTeardownIdentity{sandboxID: "sbx", executionGeneration: 1, legacyStopIssued: tc.stopIssued}
				detached, err := releaseLegacyTaskTeardown(context.Background(), client, operation, identity, nil)
				if err != nil {
					t.Fatalf("releaseLegacyTaskTeardown() error = %v", err)
				}
				wantStop, wantDelete := 0, 0
				if !tc.release && operation == "kill" {
					wantStop = 1
				}
				if !tc.release && operation == "delete" {
					wantDelete = 1
				}
				if detached != tc.release || client.stopCalls != wantStop || client.deleteCalls != wantDelete {
					t.Fatalf("detached=%t stop:%d delete:%d, want detached=%t stop:%d delete:%d",
						detached, client.stopCalls, client.deleteCalls, tc.release, wantStop, wantDelete)
				}
			})
		}
	}
}

// Without a cleanup state, every lifecycle gets the same answer with any
// completion as with none, so a lifecycle or completion added later is covered
// too.
func TestLegacyTeardownIgnoresACompletionOutsideFailedCleanup(t *testing.T) {
	type outcome struct {
		detached         bool
		code             codes.Code
		stops, deletions int
	}
	run := func(lifecycle pb.SandboxLifecycleState, completion *pb.SandboxCleanupCompletion, operation string, stopIssued bool) outcome {
		client := &fakeSandboxManagerClient{results: []sandboxStateResult{cleanupState(lifecycle, completion)}}
		identity := taskTeardownIdentity{sandboxID: "sbx", executionGeneration: 1, legacyStopIssued: stopIssued}
		detached, err := releaseLegacyTaskTeardown(context.Background(), client, operation, identity, nil)
		return outcome{detached, status.Code(err), client.stopCalls, client.deleteCalls}
	}
	for lifecycleValue := range pb.SandboxLifecycleState_name {
		lifecycle := pb.SandboxLifecycleState(lifecycleValue)
		for completionValue := range pb.SandboxCleanupCompletion_name {
			completion := pb.SandboxCleanupCompletion(completionValue)
			for _, operation := range []string{"kill", "delete"} {
				for _, stopIssued := range []bool{false, true} {
					got := run(lifecycle, completion.Enum(), operation, stopIssued)
					want := run(lifecycle, nil, operation, stopIssued)
					if got != want {
						t.Errorf("%s with %s, %s, stop_issued=%t: got %+v, want the no-cleanup answer %+v",
							lifecycle, completion, operation, stopIssued, got, want)
					}
				}
			}
		}
	}
}

// A cleanup-owned row gets the same teardown answer whichever teardown
// transition it is published under.
func TestLegacyTeardownDecidesAnOwnedCleanupByItsCleanupStateNotItsLifecycle(t *testing.T) {
	type outcome struct {
		detached         bool
		code             codes.Code
		stops, deletions int
	}
	run := func(lifecycle pb.SandboxLifecycleState, cleanup *pb.SandboxCleanup, operation string, stopIssued bool) outcome {
		sandbox := &pb.SandboxInfo{Lifecycle: lifecycle.Enum(), Cleanup: cleanup}
		client := &fakeSandboxManagerClient{results: []sandboxStateResult{
			{resp: &pb.StateResponse{Sandboxes: []*pb.SandboxInfo{sandbox}}},
		}}
		identity := taskTeardownIdentity{sandboxID: "sbx", executionGeneration: 1, legacyStopIssued: stopIssued}
		detached, err := releaseLegacyTaskTeardown(context.Background(), client, operation, identity, nil)
		return outcome{detached, status.Code(err), client.stopCalls, client.deleteCalls}
	}
	for _, owner := range []pb.SandboxCleanupState{pb.SandboxCleanupState_SANDBOX_CLEANUP_STATE_REQUIRED, pb.SandboxCleanupState_SANDBOX_CLEANUP_STATE_FAILED} {
		for completionValue := range pb.SandboxCleanupCompletion_name {
			cleanup := &pb.SandboxCleanup{Completion: pb.SandboxCleanupCompletion(completionValue), State: owner}
			for _, operation := range []string{"kill", "delete"} {
				for _, stopIssued := range []bool{false, true} {
					want := run(pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_STOPPING, cleanup, operation, stopIssued)
					for _, lifecycle := range []pb.SandboxLifecycleState{
						pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_DELETING,
						pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_SUSPENDING,
					} {
						if got := run(lifecycle, cleanup, operation, stopIssued); got != want {
							t.Errorf("%s with %s %s, %s, stop_issued=%t: got %+v, want the STOPPING answer %+v",
								lifecycle, owner, cleanup.Completion, operation, stopIssued, got, want)
						}
					}
				}
			}
		}
	}

	// The one row the cleanup state flips from today's STOPPING answer: a
	// handed-off suspend after this task's own stop is released, not torn down.
	handedOff := &pb.SandboxCleanup{
		Completion: pb.SandboxCleanupCompletion_SANDBOX_CLEANUP_COMPLETION_MARK_SUSPENDED,
		State:      pb.SandboxCleanupState_SANDBOX_CLEANUP_STATE_REQUIRED,
	}
	if got := run(pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_STOPPING, handedOff, "kill", true); got != (outcome{detached: true}) {
		t.Errorf("handed-off suspend after own stop: got %+v, want a release", got)
	}

	// A cleanup over a lifecycle no cleanup can be over authorizes nothing.
	for _, lifecycle := range []pb.SandboxLifecycleState{
		pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_STARTED,
		pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_STOPPED,
		pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_SUSPENDED,
	} {
		misplaced := &pb.SandboxCleanup{
			Completion: pb.SandboxCleanupCompletion_SANDBOX_CLEANUP_COMPLETION_MARK_SUSPENDED,
			State:      pb.SandboxCleanupState_SANDBOX_CLEANUP_STATE_FAILED,
		}
		for _, operation := range []string{"kill", "delete"} {
			if got := run(lifecycle, misplaced, operation, false); got != (outcome{code: codes.FailedPrecondition}) {
				t.Errorf("%s with a cleanup, %s: got %+v, want FailedPrecondition", lifecycle, operation, got)
			}
		}
	}

	// A cleanup state this shim doesn't know authorizes nothing.
	unknown := &pb.SandboxCleanup{State: pb.SandboxCleanupState(99)}
	for _, lifecycle := range []pb.SandboxLifecycleState{
		pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_STOPPING,
		pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_DELETING,
	} {
		for _, operation := range []string{"kill", "delete"} {
			if got := run(lifecycle, unknown, operation, false); got != (outcome{code: codes.FailedPrecondition}) {
				t.Errorf("%s with an unknown cleanup state, %s: got %+v, want FailedPrecondition", lifecycle, operation, got)
			}
		}
	}
}

func TestStoppedRestartRefusesACleanupOwnedRowWhateverItsLifecycle(t *testing.T) {
	for _, state := range []pb.SandboxCleanupState{
		pb.SandboxCleanupState_SANDBOX_CLEANUP_STATE_REQUIRED,
		pb.SandboxCleanupState_SANDBOX_CLEANUP_STATE_FAILED,
		pb.SandboxCleanupState(99),
	} {
		for _, lifecycle := range []pb.SandboxLifecycleState{
			pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_STOPPING,
			pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_DELETING,
			pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_SUSPENDING,
		} {
			sandbox := &pb.SandboxInfo{Lifecycle: lifecycle.Enum(), Cleanup: &pb.SandboxCleanup{State: state}}
			client := &fakeSandboxManagerClient{results: []sandboxStateResult{
				{resp: &pb.StateResponse{Sandboxes: []*pb.SandboxInfo{sandbox}}},
			}}
			// A refusal answers at once; a missed one waits out this deadline.
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			checkpoint, err := stoppedRestartCheckpoint(ctx, client, "sandbox", nil)
			cancel()
			if checkpoint != nil || status.Code(err) != codes.FailedPrecondition {
				t.Errorf("%s with %s: stoppedRestartCheckpoint() = %v, %v; want FailedPrecondition without waiting", lifecycle, state, checkpoint, err)
			}
		}
	}
}

// A failed cleanup that doesn't end in a stopped or suspended sandbox, or
// whose completion this shim doesn't know, keeps the destructive teardown it
// had before completions were reported.
func TestLegacyTeardownStillTearsDownOtherFailedCleanups(t *testing.T) {
	for _, completion := range []pb.SandboxCleanupCompletion{
		pb.SandboxCleanupCompletion_SANDBOX_CLEANUP_COMPLETION_DELETE_ROW,
		pb.SandboxCleanupCompletion_SANDBOX_CLEANUP_COMPLETION_DELETE_POOL_CLONE,
		pb.SandboxCleanupCompletion_SANDBOX_CLEANUP_COMPLETION_MARK_CREATED,
		pb.SandboxCleanupCompletion_SANDBOX_CLEANUP_COMPLETION_QUARANTINE,
		pb.SandboxCleanupCompletion_SANDBOX_CLEANUP_COMPLETION_UNSPECIFIED,
		pb.SandboxCleanupCompletion(99),
	} {
		for _, owner := range []pb.SandboxCleanupState{pb.SandboxCleanupState_SANDBOX_CLEANUP_STATE_REQUIRED, pb.SandboxCleanupState_SANDBOX_CLEANUP_STATE_FAILED} {
			for _, operation := range []string{"kill", "delete"} {
				t.Run(fmt.Sprintf("%v/%s/%s", completion, owner, operation), func(t *testing.T) {
					client := &fakeSandboxManagerClient{results: []sandboxStateResult{ownedCleanup(pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_STOPPING, owner, completion)}}
					identity := taskTeardownIdentity{sandboxID: "sbx", executionGeneration: 1}
					detached, err := releaseLegacyTaskTeardown(context.Background(), client, operation, identity, nil)
					if err != nil || detached {
						t.Fatalf("releaseLegacyTaskTeardown() = %v, %v; want the destructive call", detached, err)
					}
					if client.stopCalls+client.deleteCalls != 1 {
						t.Fatalf("calls = stop:%d delete:%d, want one destructive call", client.stopCalls, client.deleteCalls)
					}
				})
			}
		}
	}
}

// A Stop that sbx-manager admits can still fail on the way back. The retried
// Kill then sees its own stop as STOPPING and must not mistake it for a
// user's, or the pod deletion leaves the sandbox behind. A Stop sbx-manager
// refuses was never this task's, so a user STOP that follows stays kept,
// including a refusal sbx-manager sends as Unavailable while shutting down
// or draining for a restart.
func TestLegacyKillOwnsOnlyAStopThatMayHaveBeenAdmitted(t *testing.T) {
	notAdmitted := metadata.Pairs(stopNotAdmittedTrailer, "true")
	for _, tc := range []struct {
		name        string
		stopError   error
		stopTrailer metadata.MD
		wantStops   int
		wantDelete  int
	}{
		{"reply lost", status.Error(codes.DeadlineExceeded, "reply lost"), nil, 2, 1},
		{"connection dropped", status.Error(codes.Unavailable, "transport is closing"), nil, 2, 1},
		{"refused", status.Error(codes.FailedPrecondition, "stop refused"), nil, 1, 0},
		{"refused while shutting down", status.Error(codes.Unavailable, "cleanup admission closed"), notAdmitted, 1, 0},
		{"refused by the restart drain", status.Error(codes.Unavailable, "retry on successor"), metadata.Pairs(retryOnSuccessorTrailer, "true"), 1, 0},
		// Only the value sbx-manager sends counts; any other is unmarked.
		{"marked false", status.Error(codes.Unavailable, "transport is closing"), metadata.Pairs(stopNotAdmittedTrailer, "false"), 2, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			podTask := &task{id: "task", sandboxID: "sbx", status: tasktypes.Status_RUNNING}
			client := &fakeSandboxManagerClient{
				results: []sandboxStateResult{
					cleanupState(pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_STARTED, nil),
					cleanupState(pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_STOPPING, nil),
					cleanupState(pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_STOPPING, nil),
				},
				stopErrors:   []error{tc.stopError},
				stopTrailers: []metadata.MD{tc.stopTrailer},
			}
			service := &spaceTaskService{
				tasks: map[string]*task{"task": podTask},
				sandboxManagerClientFactory: func() (pb.SandboxManagerClient, io.Closer, error) {
					return client, fakeConn{}, nil
				},
			}

			if _, err := service.Kill(context.Background(), &taskAPI.KillRequest{ID: "task"}); status.Code(err) != status.Code(tc.stopError) {
				t.Fatalf("first Kill() error = %v, want %v", err, status.Code(tc.stopError))
			}
			if _, err := service.Kill(context.Background(), &taskAPI.KillRequest{ID: "task"}); err != nil {
				t.Fatalf("retried Kill() error = %v", err)
			}
			if _, err := service.Delete(context.Background(), &taskAPI.DeleteRequest{ID: "task"}); err != nil {
				t.Fatalf("Delete() error = %v", err)
			}
			if client.stopCalls != tc.wantStops || client.deleteCalls != tc.wantDelete {
				t.Fatalf("legacy teardown calls = stop:%d delete:%d, want stop:%d delete:%d", client.stopCalls, client.deleteCalls, tc.wantStops, tc.wantDelete)
			}
		})
	}
}

func TestLegacyKillThenDeleteStillCallsManagerDelete(t *testing.T) {
	// Kill's Stop does not block, so Delete can see the row still STOPPING,
	// or its cleanup failed.
	for _, tc := range []struct {
		name      string
		afterKill sandboxStateResult
	}{
		{"stopped", cleanupState(pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_STOPPED, nil)},
		{"stopping", cleanupState(pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_STOPPING, nil)},
		{"stop cleanup failed", ownedCleanup(pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_STOPPING, pb.SandboxCleanupState_SANDBOX_CLEANUP_STATE_FAILED, pb.SandboxCleanupCompletion_SANDBOX_CLEANUP_COMPLETION_MARK_STOPPED)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			podTask := &task{
				id:        "task",
				sandboxID: "sbx",
				status:    tasktypes.Status_RUNNING,
			}
			client := &fakeSandboxManagerClient{
				results: []sandboxStateResult{
					{resp: &pb.StateResponse{Sandboxes: []*pb.SandboxInfo{{Lifecycle: pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_STARTED.Enum()}}}},
					tc.afterKill,
				},
			}
			managerCalls := 0
			service := &spaceTaskService{
				tasks: map[string]*task{"task": podTask},
				sandboxManagerClientFactory: func() (pb.SandboxManagerClient, io.Closer, error) {
					managerCalls++
					return client, fakeConn{}, nil
				},
			}

			if _, err := service.Kill(context.Background(), &taskAPI.KillRequest{ID: "task"}); err != nil {
				t.Fatalf("Kill() error = %v", err)
			}
			if _, err := service.Delete(context.Background(), &taskAPI.DeleteRequest{ID: "task"}); err != nil {
				t.Fatalf("Delete() error = %v", err)
			}

			if managerCalls != 2 {
				t.Fatalf("sandbox manager connections = %d, want 2", managerCalls)
			}
			if client.stopCalls != 1 || client.deleteCalls != 1 {
				t.Fatalf("legacy teardown calls = stop:%d delete:%d, want stop:1 delete:1", client.stopCalls, client.deleteCalls)
			}
			if _, ok := service.tasks["task"]; ok {
				t.Fatal("Delete() left the legacy task in the task map")
			}
		})
	}
}

// A legacy task whose VM exited while sbx-manager held its sandbox (a
// quarantined only copy) had its exit-path Delete refused, and containerd
// v2.1 doesn't retry it. StopPodSandbox's Kill retries that Delete's release:
// while the row is held it is still refused and the task is kept; once an
// operator discarded the row, the task is released and its exit re-announced,
// so containerd finishes stopping the pod.
func TestLegacyKillOfExitedTaskRetriesItsDeleteRelease(t *testing.T) {
	quarantined := sandboxStateResult{resp: &pb.StateResponse{Sandboxes: []*pb.SandboxInfo{{Lifecycle: pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_QUARANTINED.Enum()}}}}
	discarded := sandboxStateResult{resp: &pb.StateResponse{}}
	// containerd v2.1 doesn't retry the refused Delete; StopPodSandbox's Kill
	// arrives instead.
	client := &fakeSandboxManagerClient{
		results:     []sandboxStateResult{quarantined, discarded},
		deleteError: status.Error(codes.FailedPrecondition, "retained filesystem may be the only copy"),
	}
	publisher := &fakePublisher{}
	service := &spaceTaskService{
		tasks: map[string]*task{"task": {id: "task", sandboxID: "sbx", status: tasktypes.Status_STOPPED, pid: 42}},
		sandboxManagerClientFactory: func() (pb.SandboxManagerClient, io.Closer, error) {
			return client, fakeConn{}, nil
		},
		publisher: publisher,
	}

	// containerd's exit-path Delete, refused while the row is held.
	if _, err := service.Delete(context.Background(), &taskAPI.DeleteRequest{ID: "task"}); err == nil {
		t.Fatal("Delete() released a task whose sandbox sbx-manager still holds")
	}
	if client.deleteCalls != 1 || client.stopCalls != 0 || len(publisher.events) != 0 {
		t.Fatalf("held row: delete:%d stop:%d events:%d, want 1, 0, 0", client.deleteCalls, client.stopCalls, len(publisher.events))
	}
	if _, ok := service.tasks["task"]; !ok {
		t.Fatal("Delete() dropped a task sbx-manager refused to release")
	}

	if _, err := service.Kill(context.Background(), &taskAPI.KillRequest{ID: "task"}); err != nil {
		t.Fatalf("Kill() after the discard error = %v", err)
	}
	if client.deleteCalls != 1 || client.stopCalls != 0 {
		t.Fatalf("discarded row: delete:%d stop:%d, want no further destructive call", client.deleteCalls, client.stopCalls)
	}
	if len(publisher.events) != 1 || publisher.topics[0] != "/tasks/exit" {
		t.Fatalf("published %v %v, want the released task's exit", publisher.topics, publisher.events)
	}
	if exit, ok := publisher.events[0].(*eventstypes.TaskExit); !ok || exit.ID != "task" || exit.Pid != 42 {
		t.Fatalf("published exit = %+v, want the task's exit", publisher.events[0])
	}
	if !service.tasks["task"].sandboxDetached {
		t.Fatal("Kill() did not record the release")
	}
}

// An exit-path Delete that can't reach sbx-manager leaves the release
// unasked, just as a refused one does: the next Kill, with sbx-manager back
// and the row gone, releases the task and re-announces its exit.
func TestLegacyKillRetriesAnExitDeleteThatCouldNotReachTheManager(t *testing.T) {
	client := &fakeSandboxManagerClient{results: []sandboxStateResult{{resp: &pb.StateResponse{}}}}
	publisher := &fakePublisher{}
	connections := 0
	service := &spaceTaskService{
		tasks: map[string]*task{"task": {id: "task", sandboxID: "sbx", status: tasktypes.Status_STOPPED, pid: 7}},
		sandboxManagerClientFactory: func() (pb.SandboxManagerClient, io.Closer, error) {
			connections++
			if connections == 1 {
				return nil, nil, status.Error(codes.Unavailable, "sbx-manager restarting")
			}
			return client, fakeConn{}, nil
		},
		publisher: publisher,
	}

	if _, err := service.Delete(context.Background(), &taskAPI.DeleteRequest{ID: "task"}); err == nil {
		t.Fatal("Delete() released a task without reaching sbx-manager")
	}
	if _, err := service.Kill(context.Background(), &taskAPI.KillRequest{ID: "task"}); err != nil {
		t.Fatalf("Kill() error = %v", err)
	}
	if connections != 2 || client.deleteCalls != 0 || client.stopCalls != 0 {
		t.Fatalf("connections:%d delete:%d stop:%d, want 2, 0, 0", connections, client.deleteCalls, client.stopCalls)
	}
	if len(publisher.events) != 1 || !service.tasks["task"].sandboxDetached {
		t.Fatalf("events:%d detached:%v, want the released task's exit", len(publisher.events), service.tasks["task"].sandboxDetached)
	}
}

// A retried release never resends the id-only Delete. By the retry the row
// may belong to a successor execution started in another pod, and the Delete
// can't tell it from the one that exited, so the task stays until the row is
// gone or handed off.
func TestLegacyKillRetryNeverDeletesALiveRow(t *testing.T) {
	quarantined := sandboxStateResult{resp: &pb.StateResponse{Sandboxes: []*pb.SandboxInfo{{Lifecycle: pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_QUARANTINED.Enum()}}}}
	successor := sandboxStateResult{resp: &pb.StateResponse{Sandboxes: []*pb.SandboxInfo{{Lifecycle: pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_STARTED.Enum()}}}}
	client := &fakeSandboxManagerClient{
		results:     []sandboxStateResult{quarantined, successor},
		deleteError: status.Error(codes.FailedPrecondition, "retained filesystem may be the only copy"),
	}
	publisher := &fakePublisher{}
	service := &spaceTaskService{
		tasks: map[string]*task{"task": {id: "task", sandboxID: "sbx", status: tasktypes.Status_STOPPED, pid: 42}},
		sandboxManagerClientFactory: func() (pb.SandboxManagerClient, io.Closer, error) {
			return client, fakeConn{}, nil
		},
		publisher: publisher,
	}

	if _, err := service.Delete(context.Background(), &taskAPI.DeleteRequest{ID: "task"}); err == nil {
		t.Fatal("Delete() released a task whose sandbox sbx-manager still holds")
	}
	if _, err := service.Kill(context.Background(), &taskAPI.KillRequest{ID: "task"}); err == nil {
		t.Fatal("Kill() released a task whose row is live")
	}
	if client.deleteCalls != 1 || client.stopCalls != 0 {
		t.Fatalf("live row: delete:%d stop:%d, want only the exit-path delete", client.deleteCalls, client.stopCalls)
	}
	if task, ok := service.tasks["task"]; !ok || task.sandboxDetached || len(publisher.events) != 0 {
		t.Fatalf("retained:%v events:%d, want the task kept and no exit", ok, len(publisher.events))
	}
}

// Durable deletion can remove the row while Kill's Stop runs. The Stop then
// answers NotFound, which releases the task as Delete's NotFound does; any
// other failure keeps it for containerd's retry.
func TestLegacyKillAfterLiveStateReleasesADeletedSandbox(t *testing.T) {
	for _, code := range []codes.Code{codes.NotFound, codes.Unavailable} {
		t.Run(code.String(), func(t *testing.T) {
			client := &fakeSandboxManagerClient{
				results: []sandboxStateResult{
					{resp: &pb.StateResponse{Sandboxes: []*pb.SandboxInfo{{Lifecycle: pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_STARTED.Enum()}}}},
				},
				stopErrors: []error{status.Error(code, "stop raced with deletion")},
			}
			identity := taskTeardownIdentity{sandboxID: "sbx", executionGeneration: 1}
			detached, err := releaseLegacyTaskTeardown(context.Background(), client, "kill", identity, func(bool) {})
			if code == codes.NotFound {
				if err != nil || !detached {
					t.Fatalf("deleted sandbox was not released: detached=%v err=%v", detached, err)
				}
			} else if err == nil || detached {
				t.Fatalf("unavailable manager must keep the task: detached=%v err=%v", detached, err)
			}
			if client.calls != 1 || client.stopCalls != 1 || client.deleteCalls != 0 {
				t.Fatalf("manager calls = state:%d stop:%d delete:%d, want state:1 stop:1 delete:0", client.calls, client.stopCalls, client.deleteCalls)
			}
		})
	}
}

func TestLegacyDeleteAfterLiveStateHandlesManagerError(t *testing.T) {
	for _, code := range []codes.Code{codes.NotFound, codes.Unavailable} {
		t.Run(code.String(), func(t *testing.T) {
			client := &fakeSandboxManagerClient{
				results: []sandboxStateResult{
					{resp: &pb.StateResponse{Sandboxes: []*pb.SandboxInfo{{Lifecycle: pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_STARTED.Enum()}}}},
				},
				deleteError: status.Error(code, "delete raced with teardown"),
			}
			service := &spaceTaskService{
				tasks: map[string]*task{"task": {id: "task", sandboxID: "sbx", status: tasktypes.Status_RUNNING}},
				sandboxManagerClientFactory: func() (pb.SandboxManagerClient, io.Closer, error) {
					return client, fakeConn{}, nil
				},
			}
			_, err := service.Delete(context.Background(), &taskAPI.DeleteRequest{ID: "task"})
			_, retained := service.tasks["task"]
			if code == codes.NotFound {
				if err != nil || retained {
					t.Fatalf("already-deleted task was not released: retained=%v err=%v", retained, err)
				}
			} else if err == nil || !retained {
				t.Fatalf("unavailable manager must retain task: retained=%v err=%v", retained, err)
			}
			if client.calls != 1 || client.deleteCalls != 1 {
				t.Fatalf("manager calls = state:%d delete:%d, want one each", client.calls, client.deleteCalls)
			}
		})
	}
}

func TestLegacyKillAndDeleteSerializeManagerTeardown(t *testing.T) {
	podTask := &task{
		id:        "task",
		sandboxID: "sbx",
		status:    tasktypes.Status_RUNNING,
	}
	client := &blockingLegacyTeardownClient{
		firstStateEntered:  make(chan struct{}),
		secondStateEntered: make(chan struct{}),
		releaseFirstState:  make(chan struct{}),
		operations:         make(chan string, 2),
	}
	service := &spaceTaskService{
		tasks: map[string]*task{"task": podTask},
		sandboxManagerClientFactory: func() (pb.SandboxManagerClient, io.Closer, error) {
			return client, fakeConn{}, nil
		},
	}

	killDone := make(chan error, 1)
	go func() {
		_, err := service.Kill(context.Background(), &taskAPI.KillRequest{ID: "task"})
		killDone <- err
	}()
	<-client.firstStateEntered

	deleteDone := make(chan error, 1)
	go func() {
		_, err := service.Delete(context.Background(), &taskAPI.DeleteRequest{ID: "task"})
		deleteDone <- err
	}()

	overlappedManagerDecision := false
	select {
	case <-client.secondStateEntered:
		overlappedManagerDecision = true
	case <-time.After(100 * time.Millisecond):
	}
	close(client.releaseFirstState)

	if err := <-killDone; err != nil {
		t.Fatalf("Kill() error = %v", err)
	}
	if err := <-deleteDone; err != nil {
		t.Fatalf("Delete() error = %v", err)
	}
	if overlappedManagerDecision {
		t.Fatal("Delete reached the legacy manager decision while Kill teardown was still in flight")
	}

	first := <-client.operations
	second := <-client.operations
	if first != "stop" || second != "delete" {
		t.Fatalf("legacy manager operations = [%s %s], want [stop delete]", first, second)
	}
}

func TestLegacyKillHandoffDetachesBeforeNewerExecutionDelete(t *testing.T) {
	podTask := &task{
		id:        "task",
		sandboxID: "sbx",
		status:    tasktypes.Status_RUNNING,
	}
	client := &fakeSandboxManagerClient{
		results: []sandboxStateResult{
			{resp: &pb.StateResponse{Sandboxes: []*pb.SandboxInfo{{Lifecycle: pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_SUSPENDING.Enum()}}}},
			{resp: &pb.StateResponse{Sandboxes: []*pb.SandboxInfo{{Lifecycle: pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_STARTED.Enum()}}}},
		},
	}
	managerCalls := 0
	service := &spaceTaskService{
		tasks: map[string]*task{"task": podTask},
		sandboxManagerClientFactory: func() (pb.SandboxManagerClient, io.Closer, error) {
			managerCalls++
			return client, fakeConn{}, nil
		},
	}

	if _, err := service.Kill(context.Background(), &taskAPI.KillRequest{ID: "task"}); err != nil {
		t.Fatalf("Kill() error = %v", err)
	}
	if !podTask.sandboxDetached {
		t.Fatal("Kill() did not latch the observed suspend handoff")
	}
	if _, err := service.Delete(context.Background(), &taskAPI.DeleteRequest{ID: "task"}); err != nil {
		t.Fatalf("Delete() error = %v", err)
	}

	if managerCalls != 1 {
		t.Fatalf("sandbox manager connections = %d, want 1", managerCalls)
	}
	if client.stopCalls != 0 || client.deleteCalls != 0 {
		t.Fatalf("legacy handoff teardown calls = stop:%d delete:%d, want zero", client.stopCalls, client.deleteCalls)
	}
	if _, ok := service.tasks["task"]; ok {
		t.Fatal("Delete() left the detached legacy task in the task map")
	}
}

func assertTeardownRequests(t *testing.T, requests []*pb.PrepareTeardownSuspendRequest, sandboxID string, legacyJournalGeneration int64) {
	t.Helper()
	if len(requests) == 0 {
		t.Fatal("PrepareTeardownSuspend() received no requests")
	}
	for _, request := range requests {
		if request.GetSandboxId() != sandboxID || request.GetExecutionGeneration() != legacyJournalGeneration {
			t.Fatalf("PrepareTeardownSuspend() request = %+v, want sandbox %q and legacy journal generation %d", request, sandboxID, legacyJournalGeneration)
		}
	}
	for _, request := range requests {
		if request.GetAction() != pb.TeardownSuspendAction_TEARDOWN_SUSPEND_ACTION_BEGIN_OR_JOIN {
			t.Fatalf("teardown action = %v, want BEGIN_OR_JOIN", request.GetAction())
		}
		if request.PodUid != nil {
			t.Fatalf("PrepareTeardownSuspend() request names pod UID %q, want none for an unannotated Pod", request.GetPodUid())
		}
	}
}

func TestSandboxStateWithRetry(t *testing.T) {
	tests := []struct {
		name      string
		results   []sandboxStateResult
		wantErr   bool
		wantCalls int
	}{
		{
			name: "retries transient state error",
			results: []sandboxStateResult{
				{err: status.Error(codes.Unavailable, "sbx-manager unavailable")},
				{resp: &pb.StateResponse{Sandboxes: []*pb.SandboxInfo{{Lifecycle: pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_STARTED.Enum()}}}},
			},
			wantCalls: 2,
		},
		{
			name: "does not retry not found",
			results: []sandboxStateResult{
				{err: status.Error(codes.NotFound, "missing sandbox")},
			},
			wantErr:   true,
			wantCalls: 1,
		},
		{
			name: "does not retry non transient state error",
			results: []sandboxStateResult{
				{err: status.Error(codes.InvalidArgument, "bad sandbox id")},
			},
			wantErr:   true,
			wantCalls: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client := &fakeSandboxManagerClient{results: tt.results}

			_, err := sandboxStateWithRetry(context.Background(), client, "sbx")

			if (err != nil) != tt.wantErr {
				t.Fatalf("sandboxStateWithRetry() error = %v, wantErr %v", err, tt.wantErr)
			}
			if client.calls != tt.wantCalls {
				t.Fatalf("State() calls = %d, want %d", client.calls, tt.wantCalls)
			}
		})
	}
}

type sandboxStateResult struct {
	resp *pb.StateResponse
	err  error
}

type teardownScenario struct {
	task    *task
	client  *fakeSandboxManagerClient
	service *spaceTaskService
}

func newTeardownScenario(t *testing.T, configure ...func(*teardownScenario)) *teardownScenario {
	t.Helper()
	scenario := &teardownScenario{
		task: &task{
			id:                  "task",
			sandboxID:           "sbx",
			executionGeneration: 2,
			generationTeardown:  requiresGenerationTeardown(2, ""),
			status:              tasktypes.Status_RUNNING,
		},
		client: &fakeSandboxManagerClient{},
	}
	for _, configureScenario := range configure {
		configureScenario(scenario)
	}
	scenario.service = &spaceTaskService{
		tasks: map[string]*task{"task": scenario.task},
		sandboxManagerClientFactory: func() (pb.SandboxManagerClient, io.Closer, error) {
			return scenario.client, fakeConn{}, nil
		},
	}
	return scenario
}

type fakePublisher struct {
	mu       sync.Mutex
	failures int // fail this many sends before delivering
	attempts int
	topics   []string
	events   []events.Event
}

func (f *fakePublisher) Publish(_ context.Context, topic string, event events.Event) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.attempts++
	if f.attempts <= f.failures {
		return errors.New("events service unavailable")
	}
	f.topics = append(f.topics, topic)
	f.events = append(f.events, event)
	return nil
}

type fakeSandboxManagerClient struct {
	pb.SandboxManagerClient

	results          []sandboxStateResult
	calls            int
	gotSandboxIDs    []string
	teardownResults  []teardownSuspendResult
	teardownRequests []*pb.PrepareTeardownSuspendRequest
	onTeardownCall   func()
	stopCalls        int
	stopErrors       []error
	stopTrailers     []metadata.MD
	deleteCalls      int
	deleteError      error
}

func TestStoppedRestartCheckpoint(t *testing.T) {
	for _, tc := range []struct {
		name       string
		lifecycle  pb.SandboxLifecycleState
		stateError error
		storageURI *string
		checkpoint *string
		code       codes.Code
	}{
		{"retained disk", pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_STOPPED, nil, nil, nil, codes.OK},
		{"completed retry", pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_STARTED, nil, nil, ptr("suspend"), codes.OK},
		{"missing disk refuses historical snapshot", 0, status.Error(codes.NotFound, "absent"), nil, nil, codes.FailedPrecondition},
		{"suspended is not stopped", pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_SUSPENDED, nil, nil, nil, codes.FailedPrecondition},
		{"failed stays failed", pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_FAILED, nil, nil, nil, codes.FailedPrecondition},
		{"authorization failure", 0, status.Error(codes.PermissionDenied, "denied"), nil, nil, codes.PermissionDenied},
		{"interrupted remote stage", pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_RESTORING, nil, ptr("s3://example/disk"), ptr("suspend"), codes.OK},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := &fakeSandboxManagerClient{results: []sandboxStateResult{{resp: &pb.StateResponse{Sandboxes: []*pb.SandboxInfo{{Lifecycle: tc.lifecycle.Enum()}}}, err: tc.stateError}}}
			ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
			defer cancel()
			checkpoint, err := stoppedRestartCheckpoint(ctx, client, "sandbox", tc.storageURI)
			if status.Code(err) != tc.code {
				t.Fatalf("code = %s, want %s: %v", status.Code(err), tc.code, err)
			}
			if (checkpoint == nil) != (tc.checkpoint == nil) || (checkpoint != nil && tc.checkpoint != nil && *checkpoint != *tc.checkpoint) {
				t.Fatalf("checkpoint = %v, want %v", checkpoint, tc.checkpoint)
			}
		})
	}
}

func TestStoppedRestartWaitsForTransitionAndRequiresAnExplicitRemoteArtifact(t *testing.T) {
	for _, state := range []pb.SandboxLifecycleState{pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_STARTING, pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_STOPPING, pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_RESTORING} {
		client := &fakeSandboxManagerClient{results: []sandboxStateResult{
			{resp: &pb.StateResponse{Sandboxes: []*pb.SandboxInfo{{Lifecycle: state.Enum()}}}},
			{resp: &pb.StateResponse{Sandboxes: []*pb.SandboxInfo{{Lifecycle: pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_STOPPED.Enum()}}}},
		}}
		checkpoint, err := stoppedRestartCheckpoint(context.Background(), client, "sandbox", nil)
		if err != nil || checkpoint != nil {
			t.Fatalf("transition %s: checkpoint=%v err=%v", state, checkpoint, err)
		}
	}
	for _, stateError := range []error{nil, status.Error(codes.NotFound, "absent")} {
		client := &fakeSandboxManagerClient{results: []sandboxStateResult{{err: stateError}}}
		checkpoint, err := stoppedRestartCheckpoint(context.Background(), client, "sandbox", ptr("s3://example/disk"))
		if err != nil || checkpoint == nil || *checkpoint != "suspend" {
			t.Fatalf("selected artifact: checkpoint=%v err=%v", checkpoint, err)
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	client := &fakeSandboxManagerClient{results: []sandboxStateResult{{resp: &pb.StateResponse{Sandboxes: []*pb.SandboxInfo{{Lifecycle: pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_STOPPING.Enum()}}}}}}
	if _, err := stoppedRestartCheckpoint(ctx, client, "sandbox", nil); status.Code(err) != codes.Canceled {
		t.Fatalf("cancelled wait: %v", err)
	}
}

type checkpointStartClient struct {
	pb.SandboxManagerClient
	start func(context.Context, *pb.StartRequest) (*pb.StartResponse, error)
}

func (f checkpointStartClient) Start(ctx context.Context, request *pb.StartRequest, _ ...grpc.CallOption) (*pb.StartResponse, error) {
	return f.start(ctx, request)
}

func TestStoppedCheckpointContinuation(t *testing.T) {
	for _, tc := range []struct {
		name string
		code codes.Code
	}{
		{"interrupted stage", codes.OK},
		{"busy then admitted", codes.OK},
		{"healthy slow transfer", codes.OK},
		{"permanent rejection", codes.FailedPrecondition},
		{"cancelled admission", codes.Canceled},
		{"busy until deadline", codes.DeadlineExceeded},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
				defer cancel()
				request := &pb.StartRequest{
					SandboxId: "sandbox", Checkpoint: ptr("suspend"),
					SuspendRestoreStorageUri: ptr("s3://example/disk"),
				}
				original := proto.Clone(request)
				calls := 0
				client := checkpointStartClient{start: func(callCtx context.Context, got *pb.StartRequest) (*pb.StartResponse, error) {
					calls++
					if !proto.Equal(got, original) {
						t.Fatal("retry changed the selected restore intent")
					}
					switch tc.name {
					case "busy then admitted":
						if calls == 1 {
							return nil, status.Error(codes.Unavailable, "staging in progress")
						}
					case "healthy slow transfer":
						time.Sleep(35 * time.Second)
						if callCtx.Err() != nil {
							t.Fatal("admission budget cancelled a healthy transfer")
						}
					case "permanent rejection":
						return nil, status.Error(codes.FailedPrecondition, "pending deletion")
					case "cancelled admission":
						cancel()
						return nil, status.Error(codes.Unavailable, "staging in progress")
					case "busy until deadline":
						return nil, status.Error(codes.Unavailable, "staging in progress")
					}
					return &pb.StartResponse{Pid: 123}, nil
				}}
				began := time.Now()
				response, err := startStoppedCheckpoint(ctx, client, request)
				if status.Code(err) != tc.code {
					t.Fatalf("code=%s want=%s err=%v", status.Code(err), tc.code, err)
				}
				if err == nil && response.GetPid() != 123 {
					t.Fatal("lost admitted runtime")
				}
				if tc.name == "busy then admitted" && calls != 2 {
					t.Fatalf("Start calls=%d", calls)
				}
				if tc.name == "permanent rejection" && calls != 1 {
					t.Fatal("retried permanent rejection")
				}
				if tc.name == "busy until deadline" && time.Since(began) != 30*time.Second {
					t.Fatalf("admission wait=%s", time.Since(began))
				}
			})
		})
	}
}

type activationClient struct {
	pb.SandboxManagerClient
	answer func() error
}

func (f activationClient) Create(_ context.Context, request *pb.CreateRequest, _ ...grpc.CallOption) (*pb.CreateResponse, error) {
	if err := f.answer(); err != nil {
		return nil, err
	}
	return &pb.CreateResponse{SandboxId: request.GetSandboxId()}, nil
}

func (f activationClient) Start(context.Context, *pb.StartRequest, ...grpc.CallOption) (*pb.StartResponse, error) {
	if err := f.answer(); err != nil {
		return nil, err
	}
	return &pb.StartResponse{Pid: 123}, nil
}

func (f activationClient) Wake(context.Context, *pb.WakeRequest, ...grpc.CallOption) (*pb.WakeResponse, error) {
	if err := f.answer(); err != nil {
		return nil, err
	}
	return &pb.WakeResponse{}, nil
}

// A cold Create, Start or Wake refused because sandbox-manager can't read its
// activation seal is made again with the same request, backing off, until
// the seal reads; after 30 s, or at the caller's deadline if that comes
// first, the refusal is answered. Any other refusal, a sealed node's or
// another Unavailable, is answered after the first call.
func TestCallPastUnreadableSeal(t *testing.T) {
	unreadable := status.Error(codes.Unavailable, "activation seal unreadable; retrying; refusing the cold activation of sandbox sandbox")
	sealed := status.Error(codes.FailedPrecondition, "node activations are sealed (generation 3); refusing the cold activation of sandbox sandbox")
	for _, tc := range []struct {
		name     string
		deadline time.Duration
		refuse   func(call int) error
		code     codes.Code
		calls    int
		elapsed  time.Duration
	}{
		{"unreadable then readable", 0, func(call int) error {
			if call < 4 {
				return unreadable
			}
			return nil
		}, codes.OK, 4, 700 * time.Millisecond},
		{"unreadable throughout", 0, func(int) error { return unreadable }, codes.Unavailable, 19, activationSealUnreadableWait},
		{"unreadable past the caller's deadline", 5 * time.Second, func(int) error { return unreadable }, codes.Unavailable, 6, 5 * time.Second},
		{"sealed", 0, func(int) error { return sealed }, codes.FailedPrecondition, 1, 0},
		{"unreadable then sealed", 0, func(call int) error {
			if call == 1 {
				return unreadable
			}
			return sealed
		}, codes.FailedPrecondition, 2, 100 * time.Millisecond},
		{"another unavailable", 0, func(int) error {
			return status.Error(codes.Unavailable, "sandbox sandbox activation admission is busy; retry")
		}, codes.Unavailable, 1, 0},
	} {
		for _, rpc := range []string{"Create", "Start", "Wake"} {
			t.Run(rpc+"/"+tc.name, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					ctx := context.Background()
					if tc.deadline > 0 {
						var cancel context.CancelFunc
						ctx, cancel = context.WithTimeout(ctx, tc.deadline)
						defer cancel()
					}
					calls := 0
					client := activationClient{answer: func() error {
						calls++
						return tc.refuse(calls)
					}}
					began := time.Now()
					var err error
					switch rpc {
					case "Create":
						request := &pb.CreateRequest{SandboxId: ptr("sandbox"), Template: "seed"}
						var response *pb.CreateResponse
						response, err = (&ociSpec{}).createSandbox(ctx, client.Create, request)
						if err == nil && response.GetSandboxId() != "sandbox" {
							t.Fatal("lost created sandbox")
						}
					case "Start":
						request := &pb.StartRequest{SandboxId: "sandbox"}
						var response *pb.StartResponse
						response, err = callPastUnreadableSeal(ctx, func(ctx context.Context) (*pb.StartResponse, error) {
							return client.Start(ctx, request)
						})
						if err == nil && response.GetPid() != 123 {
							t.Fatal("lost admitted runtime")
						}
					case "Wake":
						request := &pb.WakeRequest{SandboxId: "sandbox"}
						_, err = callPastUnreadableSeal(ctx, func(ctx context.Context) (*pb.WakeResponse, error) {
							return client.Wake(ctx, request)
						})
					}
					if status.Code(err) != tc.code {
						t.Fatalf("code=%s want=%s err=%v", status.Code(err), tc.code, err)
					}
					if calls != tc.calls {
						t.Fatalf("calls=%d want=%d", calls, tc.calls)
					}
					if waited := time.Since(began); waited != tc.elapsed {
						t.Fatalf("waited %s want %s", waited, tc.elapsed)
					}
				})
			})
		}
	}
}

type blockingLegacyTeardownClient struct {
	pb.SandboxManagerClient

	mu                 sync.Mutex
	stateCalls         int
	firstStateEntered  chan struct{}
	secondStateEntered chan struct{}
	releaseFirstState  chan struct{}
	operations         chan string
}

func (f *blockingLegacyTeardownClient) State(context.Context, *pb.StateRequest, ...grpc.CallOption) (*pb.StateResponse, error) {
	f.mu.Lock()
	f.stateCalls++
	call := f.stateCalls
	f.mu.Unlock()

	if call == 1 {
		close(f.firstStateEntered)
		<-f.releaseFirstState
		return &pb.StateResponse{Sandboxes: []*pb.SandboxInfo{{Lifecycle: pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_STARTED.Enum()}}}, nil
	}
	if call == 2 {
		close(f.secondStateEntered)
		return &pb.StateResponse{Sandboxes: []*pb.SandboxInfo{{Lifecycle: pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_STOPPED.Enum()}}}, nil
	}
	return nil, status.Errorf(codes.Internal, "unexpected State call %d", call)
}

func (f *blockingLegacyTeardownClient) Stop(context.Context, *pb.StopRequest, ...grpc.CallOption) (*pb.StopResponse, error) {
	f.operations <- "stop"
	return &pb.StopResponse{}, nil
}

func (f *blockingLegacyTeardownClient) Delete(context.Context, *pb.DeleteRequest, ...grpc.CallOption) (*pb.DeleteResponse, error) {
	f.operations <- "delete"
	return &pb.DeleteResponse{}, nil
}

func (f *fakeSandboxManagerClient) State(ctx context.Context, in *pb.StateRequest, opts ...grpc.CallOption) (*pb.StateResponse, error) {
	f.gotSandboxIDs = in.GetSandboxIds()
	idx := f.calls
	if idx >= len(f.results) {
		idx = len(f.results) - 1
	}
	f.calls++
	result := f.results[idx]
	return result.resp, result.err
}

type teardownSuspendResult struct {
	outcome pb.TeardownSuspendOutcome
	err     error
	// ruleApplied is the answer's pod_uid_rule_applied.
	ruleApplied bool
}

func (f *fakeSandboxManagerClient) PrepareTeardownSuspend(ctx context.Context, in *pb.PrepareTeardownSuspendRequest, opts ...grpc.CallOption) (*pb.PrepareTeardownSuspendResponse, error) {
	f.teardownRequests = append(f.teardownRequests, in)
	idx := len(f.teardownRequests) - 1
	if idx >= len(f.teardownResults) {
		idx = len(f.teardownResults) - 1
	}
	result := f.teardownResults[idx]
	if f.onTeardownCall != nil {
		f.onTeardownCall()
	}
	return &pb.PrepareTeardownSuspendResponse{Outcome: result.outcome, PodUidRuleApplied: result.ruleApplied}, result.err
}

func (f *fakeSandboxManagerClient) Stop(ctx context.Context, in *pb.StopRequest, opts ...grpc.CallOption) (*pb.StopResponse, error) {
	f.stopCalls++
	if len(f.stopTrailers) > 0 {
		trailer := f.stopTrailers[0]
		f.stopTrailers = f.stopTrailers[1:]
		for _, opt := range opts {
			if option, ok := opt.(grpc.TrailerCallOption); ok {
				*option.TrailerAddr = trailer
			}
		}
	}
	if len(f.stopErrors) > 0 {
		err := f.stopErrors[0]
		f.stopErrors = f.stopErrors[1:]
		return nil, err
	}
	return &pb.StopResponse{}, nil
}

func (f *fakeSandboxManagerClient) Delete(ctx context.Context, in *pb.DeleteRequest, opts ...grpc.CallOption) (*pb.DeleteResponse, error) {
	f.deleteCalls++
	return &pb.DeleteResponse{}, f.deleteError
}

// The Rust renderer verifies this same pod contract. CRI forwards annotations
// to the infra OCI spec; workload env is intentionally NOT copied into Process.
func TestColdCreateReceivesRenderedPodEnv(t *testing.T) {
	wire, err := os.ReadFile("testdata/cold-create-env.json")
	if err != nil {
		t.Fatal(err)
	}
	var pod struct {
		Metadata struct{ Annotations map[string]string }
		Spec     struct {
			Containers []struct {
				Env []struct {
					Name  string
					Value string
				}
			}
		}
	}
	if err := json.Unmarshal(wire, &pod); err != nil {
		t.Fatal(err)
	}
	want := map[string]string{}
	for _, entry := range pod.Spec.Containers[0].Env {
		want[entry.Name] = entry.Value
	}
	spec := &ociSpec{Annotations: pod.Metadata.Annotations, Process: &ociProcess{Env: []string{"PATH=/usr/bin"}}}
	client := &initialCreateRecorder{}
	if _, err := spec.createSandbox(context.Background(), client.Create, &pb.CreateRequest{Template: "seed"}); err != nil {
		t.Fatal(err)
	}
	if client.calls != 1 || !reflect.DeepEqual(client.request.Env, want) {
		t.Fatal("first manager Create did not receive the exact rendered desired environment")
	}
}

type initialCreateRecorder struct {
	pb.SandboxManagerClient
	calls   int
	request *pb.CreateRequest
}

func (c *initialCreateRecorder) Create(_ context.Context, r *pb.CreateRequest, _ ...grpc.CallOption) (*pb.CreateResponse, error) {
	c.calls++
	c.request = r
	return &pb.CreateResponse{SandboxId: "test"}, nil
}

func TestInitialCreateEnvMetadataBoundaries(t *testing.T) {
	encode := func(raw string) string { return base64.StdEncoding.EncodeToString([]byte(raw)) }
	maximum := map[string]string{}
	var maximumWire strings.Builder
	for i := 0; i < 256; i++ {
		key := fmt.Sprintf("K%0127d", i)
		value := strings.Repeat("\x01", 128)
		maximum[key] = value
		maximumWire.WriteString(key + "=" + value + "\x00")
	}

	for _, tc := range []struct {
		name        string
		annotations map[string]string
		want        map[string]string
		invalid     bool
	}{
		{name: "maximum EnvMap", annotations: map[string]string{"space.pplx.net/process-env-v1": encode(maximumWire.String())}, want: maximum},
		{name: "legacy missing", want: map[string]string{"PATH": "/usr/bin"}},
		{name: "explicit empty", annotations: map[string]string{"space.pplx.net/process-env-v1": ""}, want: map[string]string{}},
		{name: "reserved filtered", annotations: map[string]string{"space.pplx.net/process-env-v1": encode("SPACE_INTERNAL_TOKEN=secret\x00SPACE_INTERNAL_CONTROL_TOKEN=secret\x00KEEP=\x00")}, want: map[string]string{"KEEP": ""}},
		{name: "control characters", annotations: map[string]string{"space.pplx.net/process-env-v1": encode("CONTROL=\x01\r\n\t=雪\x00")}, want: map[string]string{"CONTROL": "\x01\r\n\t=雪"}},
		{name: "unsupported version", annotations: map[string]string{"space.pplx.net/process-env-v2": ""}, invalid: true},
		{name: "encoded allocation bound", annotations: map[string]string{"space.pplx.net/process-env-v1": strings.Repeat("A", base64.StdEncoding.EncodedLen(64*1024+2*256)+4)}, invalid: true},
		{name: "maximum value", annotations: map[string]string{"space.pplx.net/process-env-v1": encode("KEY=" + strings.Repeat("x", 8192) + "\x00")}, want: map[string]string{"KEY": strings.Repeat("x", 8192)}},
		{name: "oversized key", annotations: map[string]string{"space.pplx.net/process-env-v1": encode(strings.Repeat("K", 129) + "=x\x00")}, invalid: true},
		{name: "too many entries", annotations: map[string]string{"space.pplx.net/process-env-v1": encode(func() string {
			var wire strings.Builder
			for i := 0; i < 257; i++ {
				fmt.Fprintf(&wire, "K%d=\x00", i)
			}
			return wire.String()
		}())}, invalid: true},
		{name: "too many total bytes", annotations: map[string]string{"space.pplx.net/process-env-v1": encode(func() string {
			var wire strings.Builder
			for i := 0; i < 8; i++ {
				fmt.Fprintf(&wire, "K%d=%s\x00", i, strings.Repeat("x", 8190))
			}
			wire.WriteString("Z=\x00")
			return wire.String()
		}())}, invalid: true},
		{name: "oversized value", annotations: map[string]string{"space.pplx.net/process-env-v1": encode("KEY=" + strings.Repeat("x", 8193) + "\x00")}, invalid: true},
		{name: "base64 newline", annotations: map[string]string{"space.pplx.net/process-env-v1": encode("KEY=x\x00") + "\n"}, invalid: true},
		{name: "base64 pad bits", annotations: map[string]string{"space.pplx.net/process-env-v1": "Sz0AAB=="}, invalid: true},
		{name: "bad base64", annotations: map[string]string{"space.pplx.net/process-env-v1": "!"}, invalid: true},
		{name: "missing terminator", annotations: map[string]string{"space.pplx.net/process-env-v1": encode("KEY=value")}, invalid: true},
		{name: "bad UTF8", annotations: map[string]string{"space.pplx.net/process-env-v1": encode("KEY=\xff\x00")}, invalid: true},
		{name: "key grammar", annotations: map[string]string{"space.pplx.net/process-env-v1": encode("_aZ09=value\x00")}, want: map[string]string{"_aZ09": "value"}},
		{name: "bad continuation", annotations: map[string]string{"space.pplx.net/process-env-v1": encode("A-B=value\x00")}, invalid: true},
		{name: "Unicode first", annotations: map[string]string{"space.pplx.net/process-env-v1": encode("éA=value\x00")}, invalid: true},
		{name: "Unicode continuation", annotations: map[string]string{"space.pplx.net/process-env-v1": encode("Aé=value\x00")}, invalid: true},
		{name: "bad key", annotations: map[string]string{"space.pplx.net/process-env-v1": encode("1KEY=value\x00")}, invalid: true},
		{name: "duplicate key", annotations: map[string]string{"space.pplx.net/process-env-v1": encode("KEY=a\x00KEY=b\x00")}, invalid: true},
		{name: "embedded NUL", annotations: map[string]string{"space.pplx.net/process-env-v1": encode("KEY=a\x00b\x00")}, invalid: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			spec := &ociSpec{Annotations: tc.annotations, Process: &ociProcess{Env: []string{"PATH=/usr/bin"}}}
			client := &initialCreateRecorder{}
			_, err := spec.createSandbox(context.Background(), client.Create, &pb.CreateRequest{})
			if tc.invalid {
				if status.Code(err) != codes.InvalidArgument || status.Convert(err).Message() != "invalid cold-create environment metadata" || client.calls != 0 {
					t.Fatal("malformed explicit metadata reached initial Create")
				}
			} else if err != nil || client.calls != 1 || !reflect.DeepEqual(client.request.Env, tc.want) {
				t.Fatal("initial Create environment contract mismatch")
			}
		})
	}
}

func TestSandboxResourceDefaultsAreDelegated(t *testing.T) {
	spec := &ociSpec{}
	cpu, err := spec.sandboxVCPU()
	if err != nil || cpu != nil {
		t.Fatalf("omitted CPU = %v, %v", cpu, err)
	}
	memory, err := spec.sandboxMemoryMiB()
	if err != nil || memory != nil {
		t.Fatalf("omitted memory = %v, %v", memory, err)
	}
	quota, period, limit := int64(150000), uint64(100000), int64(1024*1024+1)
	spec.Linux = &ociLinux{Resources: &ociLinuxResources{
		CPU:    &ociLinuxCPU{Quota: &quota, Period: &period},
		Memory: &ociLinuxMemory{Limit: &limit},
	}}
	cpu, err = spec.sandboxVCPU()
	if err != nil || cpu == nil || *cpu != 2 {
		t.Fatalf("OCI CPU = %v, %v", cpu, err)
	}
	memory, err = spec.sandboxMemoryMiB()
	if err != nil || memory == nil || *memory != 2 {
		t.Fatalf("OCI memory = %v, %v", memory, err)
	}
}

// A stopped re-placement pod's Start asks sbx-manager to materialize exactly
// the named disk artifact and leave the sandbox stopped. Each field is one
// sbx-manager requires together for that target, or refuses alongside it.
func TestStoppedMaterializationRequest(t *testing.T) {
	newRequest := func() *pb.StartRequest {
		return &pb.StartRequest{
			SandboxId:                "sbx",
			Checkpoint:               ptr(stoppedMaterializationCheckpoint),
			NetnsPath:                ptr("/var/run/netns/cni-1"),
			SuspendRestoreStorageUri: ptr("s3://example/disk"),
			SuspendRestoreSourceNode: ptr("drained-node"),
		}
	}

	request := newRequest()
	if err := stoppedMaterializationRequest(request, "019f8000-0000-7000-8000-000000000001"); err != nil {
		t.Fatalf("stoppedMaterializationRequest() error = %v", err)
	}
	if request.GetCheckpoint() != "suspend" {
		t.Fatalf("checkpoint = %q, want suspend", request.GetCheckpoint())
	}
	if request.GetTargetState() != pb.WakeTargetState_WAKE_TARGET_STATE_STOPPED {
		t.Fatalf("target state = %s, want STOPPED", request.GetTargetState())
	}
	if request.GetExpectedLocalArtifactId() != "019f8000-0000-7000-8000-000000000001" {
		t.Fatalf("expected artifact = %q", request.GetExpectedLocalArtifactId())
	}
	if request.NetnsPath != nil || request.SuspendRestoreSourceNode != nil {
		t.Fatal("a materialization launches nothing and has no source node")
	}
	if request.GetSuspendRestoreStorageUri() != "s3://example/disk" {
		t.Fatal("the exact artifact URI must reach sbx-manager")
	}

	for _, tc := range []struct {
		name       string
		artifactID string
		clearURI   bool
	}{
		{"no artifact id", "", false},
		{"no storage URI", "019f8000-0000-7000-8000-000000000001", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			request := newRequest()
			if tc.clearURI {
				request.SuspendRestoreStorageUri = nil
			}
			err := stoppedMaterializationRequest(request, tc.artifactID)
			if status.Code(err) != codes.InvalidArgument {
				t.Fatalf("code = %s, want InvalidArgument (err=%v)", status.Code(err), err)
			}
			if request.GetTargetState() == pb.WakeTargetState_WAKE_TARGET_STATE_STOPPED {
				t.Fatal("a refused request must not be turned into a materialization")
			}
		})
	}
}

// The pod of a sandbox materialized stopped owns no runtime: killing and
// deleting it, as the next start's pod replacement does, must not reach
// sbx-manager, which would otherwise be asked to release or delete the stopped
// row the next start boots from. A legacy pod task beside it still reaches the
// manager, so the fake below is one that would record the calls.
func TestMaterializedStoppedTaskIsTornDownWithoutTheManager(t *testing.T) {
	client := &fakeSandboxManagerClient{
		results: []sandboxStateResult{
			{resp: &pb.StateResponse{Sandboxes: []*pb.SandboxInfo{{Lifecycle: pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_STARTED.Enum()}}}},
			{resp: &pb.StateResponse{Sandboxes: []*pb.SandboxInfo{{Lifecycle: pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_STOPPED.Enum()}}}},
		},
	}
	managerCalls := 0
	materialized := &task{id: "materialized", status: tasktypes.Status_RUNNING}
	markMaterializedStopped(materialized, "sbx", "", "")
	if materialized.pid != os.Getpid() {
		t.Fatalf("pid = %d, want the shim's own pid", materialized.pid)
	}
	service := &spaceTaskService{
		tasks: map[string]*task{"materialized": materialized},
		sandboxManagerClientFactory: func() (pb.SandboxManagerClient, io.Closer, error) {
			managerCalls++
			return client, fakeConn{}, nil
		},
	}

	if _, err := service.Kill(context.Background(), &taskAPI.KillRequest{ID: "materialized"}); err != nil {
		t.Fatalf("Kill() error = %v", err)
	}
	if _, err := service.Delete(context.Background(), &taskAPI.DeleteRequest{ID: "materialized"}); err != nil {
		t.Fatalf("Delete() error = %v", err)
	}
	if managerCalls != 0 || client.stopCalls != 0 || client.deleteCalls != 0 || len(client.teardownRequests) != 0 {
		t.Fatalf("materialized task reached sbx-manager: connections:%d stop:%d delete:%d teardown:%d",
			managerCalls, client.stopCalls, client.deleteCalls, len(client.teardownRequests))
	}
	if _, ok := service.tasks["materialized"]; ok {
		t.Fatal("Delete() left the materialized task in the task map")
	}

	// The same service with a legacy pod task does reach the manager, so the
	// zero counts above are not a fake that records nothing.
	service.tasks["legacy"] = &task{id: "legacy", sandboxID: "sbx", status: tasktypes.Status_RUNNING}
	if _, err := service.Kill(context.Background(), &taskAPI.KillRequest{ID: "legacy"}); err != nil {
		t.Fatalf("legacy Kill() error = %v", err)
	}
	if managerCalls == 0 {
		t.Fatal("a legacy pod task must reach sbx-manager on Kill")
	}
}

// A materialized stopped pod's task is still running, unlike an ordinarily
// stopped sandbox's, so containerd lets an exec into it through to the shim.
// The shim must turn it away: forwarded, the exec is guest activity to
// sbx-manager, and a wake-on-access policy cold-starts the sandbox on it. The
// same holds for pause, resume and checkpoint. The same exec into a pod with no
// materialized task is accepted, so the refusal is the marker's.
func TestMaterializedStoppedPodRefusesWhatWouldWakeIt(t *testing.T) {
	spec := &anypb.Any{Value: []byte(`{"args":["true"]}`)}
	newService := func(materialized bool) *spaceTaskService {
		pod := &task{id: "pod", status: tasktypes.Status_RUNNING}
		if materialized {
			markMaterializedStopped(pod, "sbx", "", "")
		} else {
			pod.sandboxID = "sbx"
		}
		return &spaceTaskService{tasks: map[string]*task{
			"pod": pod,
			"app": {id: "app", status: tasktypes.Status_RUNNING},
		}}
	}

	service := newService(true)
	_, err := service.Exec(context.Background(), &taskAPI.ExecProcessRequest{ID: "app", ExecID: "e1", Spec: spec})
	if !errors.Is(err, errdefs.ErrFailedPrecondition) {
		t.Fatalf("Exec() error = %v, want a failed precondition", err)
	}
	if len(service.tasks["app"].execs) != 0 {
		t.Fatal("a refused exec must not be recorded")
	}
	// An exec recorded before the pod was marked still can't start.
	service.tasks["app"].execs = map[string]*execProcess{"e0": {id: "e0", args: []string{"true"}, done: make(chan struct{})}}
	if _, err := service.Start(context.Background(), &taskAPI.StartRequest{ID: "app", ExecID: "e0"}); !errors.Is(err, errdefs.ErrFailedPrecondition) {
		t.Fatalf("Start(exec) error = %v, want a failed precondition", err)
	}
	if _, err := service.Pause(context.Background(), &taskAPI.PauseRequest{ID: "pod"}); !errors.Is(err, errdefs.ErrFailedPrecondition) {
		t.Fatalf("Pause() error = %v, want a failed precondition", err)
	}
	if _, err := service.Resume(context.Background(), &taskAPI.ResumeRequest{ID: "pod"}); !errors.Is(err, errdefs.ErrFailedPrecondition) {
		t.Fatalf("Resume() error = %v, want a failed precondition", err)
	}
	if _, err := service.Checkpoint(context.Background(), &taskAPI.CheckpointTaskRequest{ID: "pod"}); !errors.Is(err, errdefs.ErrFailedPrecondition) {
		t.Fatalf("Checkpoint() error = %v, want a failed precondition", err)
	}

	ordinary := newService(false)
	if _, err := ordinary.Exec(context.Background(), &taskAPI.ExecProcessRequest{ID: "app", ExecID: "e1", Spec: spec}); err != nil {
		t.Fatalf("Exec() into a pod with no materialized task error = %v", err)
	}
	if _, ok := ordinary.tasks["app"].execs["e1"]; !ok {
		t.Fatal("an exec into a pod with no materialized task must be recorded")
	}
}
