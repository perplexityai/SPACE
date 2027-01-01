package main

import (
	"context"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
	"unicode/utf8"

	cgroupsv2 "github.com/containerd/cgroups/v3/cgroup2/stats"
	eventstypes "github.com/containerd/containerd/api/events"
	taskAPI "github.com/containerd/containerd/api/runtime/task/v3"
	apitypes "github.com/containerd/containerd/api/types"
	tasktypes "github.com/containerd/containerd/api/types/task"
	"github.com/containerd/containerd/v2/core/events"
	"github.com/containerd/containerd/v2/pkg/namespaces"
	ptypes "github.com/containerd/containerd/v2/pkg/protobuf/types"
	"github.com/containerd/containerd/v2/pkg/shim"
	"github.com/containerd/containerd/v2/pkg/shutdown"
	"github.com/containerd/containerd/v2/plugins"
	"github.com/containerd/errdefs"
	"github.com/containerd/plugin"
	"github.com/containerd/plugin/registry"
	"github.com/containerd/ttrpc"
	"github.com/containerd/typeurl/v2"
	"github.com/google/uuid"
	"go.opentelemetry.io/otel/attribute"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	gatewaypb "github.com/perplexityai/SPACE/shim/proto/net/gateway/v1"
	netpb "github.com/perplexityai/SPACE/shim/proto/net/policy/v1"
	pb "github.com/perplexityai/SPACE/shim/proto/sandbox/manager/v1"
	operationspb "github.com/perplexityai/SPACE/shim/proto/spaced/operations/v1"
)

const (
	sbxMgrSocket       = "/space/run/sandbox-manager/sandbox-manager.sock"
	runtime            = "fc"
	defaultTemplate    = "seed"
	defaultProxyPort   = 9800
	defaultNodeAPIPort = 9800
	maxRouteGeneration = uint64(1<<63 - 1)

	sandboxIDAnnotation                          = "space.pplx.net/sandbox-id"
	sandboxAutoLifecycleAnnotation               = "space.pplx.net/auto-lifecycle"
	sandboxAutoLifecycleAuthorityAnnotation      = "space.pplx.net/auto-lifecycle-authority"
	sandboxNetworkPolicyAnnotation               = "space.pplx.net/network-policy"
	sandboxNetworkPolicyGenerationAnnotation     = "space.pplx.net/network-policy-generation"
	sandboxNetworkPolicyAuthorityAnnotation      = "space.pplx.net/network-policy-authority"
	sandboxCheckpointAnnotation                  = "space.pplx.net/checkpoint"
	sandboxVCPUAnnotation                        = "space.pplx.net/vcpu"
	sandboxMemoryMiBAnnotation                   = "space.pplx.net/memory-mib"
	sandboxMemoryDeclaredAnnotation              = "space.pplx.net/memory-declared"
	sandboxExecutionGenerationAnnotation         = "space.pplx.net/execution-generation"
	sandboxActivationAttemptIDAnnotation         = "space.pplx.net/activation-attempt-id"
	sandboxRouteGenerationAnnotation             = "space.pplx.net/route-generation"
	sandboxPodUIDAnnotation                      = "space.pplx.net/pod-uid"
	sandboxTeardownProtocolAnnotation            = "space.pplx.net/teardown-protocol"
	sandboxTeardownProtocolDurableSuspend        = "generation-suspend-v1"
	sandboxSuspendRestoreStorageURIAnnotation    = "space.pplx.net/suspend-restore-storage-uri"
	sandboxSuspendRestoreSourceNodeAnnotation    = "space.pplx.net/suspend-restore-source-node"
	sandboxRestoreTargetEnvironmentAnnotation    = "space.pplx.net/restore-target-environment"
	sandboxArtifactRestoreAsNewAnnotation        = "space.pplx.net/fork-disk-restore"
	sandboxStoppedMaterializationArtifactID      = "space.pplx.net/stopped-materialization-artifact-id"
	sandboxDiskMibAnnotation                     = "space.pplx.net/disk-mib"
	sandboxDiskIOMaxOperationsPerSecAnnotation   = "space.pplx.net/disk-io-max-operations-per-sec"
	sandboxDiskIOMaxBandwidthMiBPerSecAnnotation = "space.pplx.net/disk-io-max-bandwidth-mib-per-sec"
	sandboxOwnerAnnotation                       = "space.pplx.net/sandbox-owner"
	sandboxUserAnnotation                        = "space.pplx.net/sandbox-user"
	sandboxVolumeEncryptionAnnotation            = "space.pplx.net/volume-encryption"
	// The environment a bound pod's work runs under, and whether the
	// environment placement gate requires it. They mirror
	// SANDBOX_ENVIRONMENT_ANNOTATION and
	// SANDBOX_ENVIRONMENT_REQUIRED_ANNOTATION in
	// crates/l40_api/sandbox/pod/src/environment_labels.rs, which renders
	// them. The shim reads the environment only when it's required.
	sandboxEnvironmentAnnotation         = "space.pplx.net/environment"
	sandboxEnvironmentRequiredAnnotation = "space.pplx.net/environment-required"
	kubernetesPodUIDAnnotation           = "io.kubernetes.pod.uid"
	kubernetesCriSandboxUIDAnnotation    = "io.kubernetes.cri.sandbox-uid"

	sandboxStateMaxAttempts       = 3
	sandboxStateRetryDelay        = 100 * time.Millisecond
	teardownSuspendMaxWait        = 45 * time.Second
	teardownSuspendNoDeadlineWait = 5 * time.Second
	teardownSuspendPoll           = 250 * time.Millisecond
	// containerd's runtime.TaskExitEventTopic, whose package needs more modules.
	taskExitEventTopic = "/tasks/exit"

	sbxMgrConnectTimeout      = 5 * time.Second
	connectRetryBudget        = 10 * time.Second
	connectRetryInitialDelay  = 100 * time.Millisecond
	connectRetryMaxDelay      = 1 * time.Second
	connectRetryJitterPercent = 20
)

var (
	errReadOCISpec  = errors.New("read OCI spec")
	errParseOCISpec = errors.New("parse OCI spec")

	spaceK8sNodeIDNamespace = uuid.MustParse("2a5fef2d-8a55-4d2a-b87f-1d2f77d0c3a1")
)

func ptr[T any](value T) *T {
	return &value
}

func proxyPort() int {
	return defaultProxyPort
}

func nodeAPIProxyTargetPort() int {
	return defaultNodeAPIPort
}

func init() {
	registry.Register(&plugin.Registration{
		Type: plugins.TTRPCPlugin,
		ID:   "task",
		Requires: []plugin.Type{
			plugins.EventPlugin,
			plugins.InternalPlugin,
		},
		InitFn: func(ic *plugin.InitContext) (interface{}, error) {
			pp, err := ic.GetByID(plugins.EventPlugin, "publisher")
			if err != nil {
				return nil, err
			}
			ss, err := ic.GetByID(plugins.InternalPlugin, "shutdown")
			if err != nil {
				return nil, err
			}
			return newTaskService(pp.(shim.Publisher), ss.(shutdown.Service))
		},
	})
}

// --- Manager ---

func NewManager(name string) shim.Manager { return &manager{name: name} }

type manager struct{ name string }

func (m manager) Name() string { return m.name }

func (m manager) Start(ctx context.Context, id string, opts shim.StartOpts) (_ shim.BootstrapParams, retErr error) {
	// Reject bad startup configuration without blocking containerd's separate
	// delete command, which must still return the dead shim's cleanup response.
	if err := validateMetricsConfiguration(); err != nil {
		return shim.BootstrapParams{}, fmt.Errorf("invalid metrics configuration: %w", err)
	}
	if err := validateTraceConfiguration(); err != nil {
		return shim.BootstrapParams{}, fmt.Errorf("invalid tracing configuration: %w", err)
	}
	var params shim.BootstrapParams
	params.Version = 3
	params.Protocol = "ttrpc"

	ns, err := namespaces.NamespaceRequired(ctx)
	if err != nil {
		return params, err
	}

	self, err := os.Executable()
	if err != nil {
		return params, err
	}

	cwd, err := os.Getwd()
	if err != nil {
		return params, err
	}

	// Group tasks by sandbox-id so pod sandbox + container share one shim.
	grouping := id
	if spec, err := readSpec(); err == nil {
		if sandboxID, ok := spec.Annotations["io.kubernetes.cri.sandbox-id"]; ok {
			grouping = sandboxID
		}
	}

	address, err := shim.SocketAddress(ctx, opts.Address, grouping, false)
	if err != nil {
		return params, err
	}

	socket, err := shim.NewSocket(address)
	if err != nil {
		if !shim.SocketEaddrinuse(err) {
			return params, fmt.Errorf("create shim socket: %w", err)
		}
		if shim.CanConnect(address) {
			params.Address = address
			return params, nil
		}
		if err := shim.RemoveSocket(address); err != nil {
			return params, fmt.Errorf("remove stale socket: %w", err)
		}
		if socket, err = shim.NewSocket(address); err != nil {
			return params, fmt.Errorf("recreate shim socket: %w", err)
		}
	}

	defer func() {
		if retErr != nil {
			socket.Close()
			shim.RemoveSocket(address)
		}
	}()

	f, err := socket.File()
	if err != nil {
		return params, err
	}
	defer f.Close()

	cmd := exec.Command(self, "-namespace", ns, "-id", id, "-address", opts.Address)
	cmd.Dir = cwd
	cmd.Env = append(os.Environ(), "GOMAXPROCS=2")
	cmd.ExtraFiles = append(cmd.ExtraFiles, f)

	if err := cmd.Start(); err != nil {
		return params, fmt.Errorf("start shim process: %w", err)
	}
	defer func() {
		if retErr != nil {
			cmd.Process.Kill()
		}
	}()
	go cmd.Wait()

	_ = shim.AdjustOOMScore(cmd.Process.Pid)

	params.Address = address
	return params, nil
}

func (m manager) Stop(ctx context.Context, id string) (shim.StopStatus, error) {
	return shim.StopStatus{ExitedAt: time.Now()}, nil
}

func (m manager) Info(ctx context.Context, optionsR io.Reader) (*apitypes.RuntimeInfo, error) {
	return &apitypes.RuntimeInfo{
		Name:    m.name,
		Version: &apitypes.RuntimeVersion{Version: "v0.2.0"},
	}, nil
}

// --- Task Service ---

// annotateStatus wraps a gRPC error from sbx-manager with the operation name
// and a namespaced marker carrying the gRPC code name
// (e.g. "[space-err=NotFound]"). The code is embedded in the message because
// containerd's CRI layer loses the gRPC status code by the time it surfaces
// as a K8s pod event:
//
//	shim (ttrpc) → containerd errgrpc.ToNative [1] → fmt.Errorf wrapping [2] → CRI gRPC → kubelet event
//
// The "space-err=" prefix namespaces the marker so the SPACE API's classifier
// won't false-match arbitrary bracketed text in upstream error messages.
//
// [1] https://github.com/containerd/errdefs/blob/main/pkg/errgrpc/grpc.go#L207
// [2] https://github.com/containerd/containerd/blob/main/internal/cri/server/podsandbox/sandbox_run.go#L267
func annotateStatus(op string, originalError error) error {
	if originalError == nil {
		return nil
	}

	st, ok := status.FromError(originalError)
	if !ok {
		return status.Errorf(codes.Unknown, "%s: %v", op, originalError)
	}

	p := st.Proto()
	p.Message = fmt.Sprintf("%s [space-err=%s]: %s", op, st.Code().String(), p.Message)
	return status.FromProto(p).Err()
}

type task struct {
	podCgroup           *joinedPodCgroup
	teardownMu          sync.Mutex // serializes manager teardown decisions with local task mutation
	id                  string
	sandboxID           string // sbx-manager sandbox ID (only set for pod sandbox tasks)
	executionGeneration int64  // canonical Kubernetes execution generation from the OCI annotation
	traceparent         string // create's serialized trace context, which teardown spans link to
	generationTeardown  bool   // final durable-teardown policy captured from the pod contract
	sandboxDetached     bool   // sbx-manager released this execution; teardown never polls it again
	materializedStopped bool   // the sandbox was staged stopped with no VM; nothing may wake it through this pod
	legacyStopIssued    bool   // this task initiated the stop preceding legacy deletion
	// exitDeleteRefused records that a Delete of this stopped task ended
	// without sbx-manager's release, refused or unreachable. containerd v2.1
	// doesn't retry that exit-path Delete, so Kill retries its release instead.
	exitDeleteRefused bool
	releasedAfterExit bool // release proof arrived after the VM exited; Kill re-announces the exit
	// execution is the execution an annotated Pod names; its legacy teardown
	// uses StopExecution and DeleteExecution. nil for any other Pod.
	execution   *podExecution
	containerID string // OCI container type
	pid         int
	podIP       string
	netnsPath   string
	status      tasktypes.Status
	exitCode    uint32
	exitedAt    time.Time
	bundle      string
	stdout      *os.File
	stderr      *os.File
	execs       map[string]*execProcess
}

type execProcess struct {
	id       string
	args     []string
	status   tasktypes.Status
	exitCode uint32
	exitedAt time.Time
	stdout   *os.File
	stderr   *os.File
	done     chan struct{} // closed when exec completes
}

type sandboxManagerClientFactory func() (pb.SandboxManagerClient, io.Closer, error)

type spaceTaskService struct {
	mu                          sync.Mutex
	tasks                       map[string]*task
	sd                          shutdown.Service
	publisher                   events.Publisher
	sandboxManagerClientFactory sandboxManagerClientFactory
}

func newTaskService(publisher shim.Publisher, sd shutdown.Service) (*spaceTaskService, error) {
	if err := validateMetricsConfiguration(); err != nil {
		return nil, fmt.Errorf("invalid metrics configuration: %w", err)
	}
	if err := validateTraceConfiguration(); err != nil {
		return nil, fmt.Errorf("invalid tracing configuration: %w", err)
	}
	return &spaceTaskService{
		tasks:     make(map[string]*task),
		sd:        sd,
		publisher: publisher,
	}, nil
}

var _ shim.TTRPCService = (*spaceTaskService)(nil)

func (s *spaceTaskService) RegisterTTRPC(server *ttrpc.Server) error {
	taskAPI.RegisterTTRPCTaskService(server, s)
	return nil
}

func (s *spaceTaskService) Create(ctx context.Context, r *taskAPI.CreateTaskRequest) (_ *taskAPI.CreateTaskResponse, retErr error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	logShim("Create: id=%s bundle=%s", r.ID, r.Bundle)
	createStartedAt := time.Now()

	spec, err := readSpecFrom(r.Bundle)
	if err != nil {
		emitShimStepError("create", "read_spec", "read_spec", err)
		if errors.Is(err, errParseOCISpec) {
			return nil, status.Errorf(codes.InvalidArgument, "%s: %v", r.Bundle, err)
		}
		return nil, status.Errorf(codes.Internal, "%s: %v", r.Bundle, err)
	}
	containerType := spec.Annotations["io.kubernetes.cri.container-type"]
	sandboxTemplate := spec.sandboxTemplate()
	sandboxContentHash := spec.sandboxContentHash()
	sandboxAutoLifecycle, err := spec.sandboxAutoLifecycle()
	if err != nil {
		emitShimStepError("create", "parse_auto_lifecycle", "parse_auto_lifecycle", err)
		return nil, status.Errorf(codes.InvalidArgument, "parse sandbox auto lifecycle: %v", err)
	}
	sandboxAutoLifecycleAuthority, err := spec.sandboxAutoLifecycleAuthority(sandboxAutoLifecycle != nil)
	if err != nil {
		emitShimStepError("create", "parse_auto_lifecycle_authority", "parse_auto_lifecycle_authority", err)
		return nil, status.Errorf(codes.InvalidArgument, "parse sandbox auto lifecycle authority: %v", err)
	}
	sandboxEnv := spec.sandboxEnv()
	sandboxExecutionGeneration, err := spec.sandboxExecutionGeneration()
	if err != nil {
		emitShimStepError("create", "parse_execution_generation", "parse_execution_generation", err)
		return nil, status.Errorf(codes.InvalidArgument, "parse sandbox execution generation: %v", err)
	}
	sandboxRouteGeneration, err := spec.sandboxRouteGeneration(sandboxExecutionGeneration)
	if err != nil {
		emitShimStepError("create", "parse_route_generation", "parse_route_generation", err)
		return nil, status.Errorf(codes.InvalidArgument, "parse sandbox route generation: %v", err)
	}
	sandboxCurrentNodeID := currentNodeID()
	sandboxPodUID := spec.sandboxPodUID()
	sandboxActivationAttemptID, err := spec.sandboxActivationAttemptID()
	if err != nil {
		emitShimStepError("create", "parse_activation_attempt_id", "parse_activation_attempt_id", err)
		return nil, status.Errorf(codes.InvalidArgument, "parse sandbox activation attempt id: %v", err)
	}
	sandboxVCPU, err := spec.sandboxVCPU()
	if err != nil {
		emitShimStepError("create", "parse_vcpu", "parse_vcpu", err)
		return nil, status.Errorf(codes.InvalidArgument, "parse sandbox vcpu: %v", err)
	}
	sandboxMemoryMiB, err := spec.sandboxMemoryMiB()
	if err != nil {
		emitShimStepError("create", "parse_memory_mib", "parse_memory_mib", err)
		return nil, status.Errorf(codes.InvalidArgument, "parse sandbox memory: %v", err)
	}
	sandboxDiskIOMaxOperationsPerSec, err := spec.positiveUint64Annotation(sandboxDiskIOMaxOperationsPerSecAnnotation)
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "parse sandbox disk IOPS: %v", err)
	}
	sandboxDiskIOMaxBandwidthMiBPerSec, err := spec.positiveUint64Annotation(sandboxDiskIOMaxBandwidthMiBPerSecAnnotation)
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "parse sandbox disk bandwidth: %v", err)
	}

	t := &task{id: r.ID, status: tasktypes.Status_CREATED, bundle: r.Bundle, containerID: containerType}
	if sandboxExecutionGeneration != nil {
		t.executionGeneration = *sandboxExecutionGeneration
	}
	t.generationTeardown = requiresGenerationTeardown(
		t.executionGeneration,
		spec.Annotations[sandboxTeardownProtocolAnnotation],
	)

	// Open I/O FIFOs to prevent containerd from killing the task.
	if r.Stdout != "" {
		t.stdout, _ = openFIFO(r.Stdout)
	}
	if r.Stderr != "" {
		t.stderr, _ = openFIFO(r.Stderr)
	}

	if containerType == "container" {
		// Container task — share the pod sandbox's FC process.
		for _, existing := range s.tasks {
			if existing.sandboxID != "" {
				t.pid = existing.pid
				logShim("Create: container %s sharing sandbox %s (pid %d)", r.ID, existing.sandboxID, t.pid)
				s.tasks[r.ID] = t
				emitShimOperationLatency("create", createStartedAt, shimMetricResultSuccess, metricTag("kind", "container"))
				return &taskAPI.CreateTaskResponse{Pid: uint32(t.pid)}, nil
			}
		}
		// No sandbox found — return shim PID as fallback.
		t.pid = os.Getpid()
		s.tasks[r.ID] = t
		emitShimOperationLatency("create", createStartedAt, shimMetricResultSuccess, metricTag("kind", "container_fallback"))
		return &taskAPI.CreateTaskResponse{Pid: uint32(t.pid)}, nil
	}

	// Pod sandbox task — join pod cgroup, then create + start via sbx-manager.
	requestedSandboxID := spec.requestedSandboxID()
	createSpanOpts := []attribute.KeyValue{
		attribute.String("template", sandboxTemplate),
		attribute.String("task_id", r.ID),
	}
	if requestedSandboxID != nil {
		createSpanOpts = append(createSpanOpts, attribute.String("sandbox_id", requestedSandboxID.String()))
	}
	// Every attempt joins the annotated API trace, including kubelet retries.
	// task_id distinguishes attempts; a crash loop intentionally grows one trace.
	span, ctx := startChildSpan(
		ctx,
		"shim.create",
		spec.traceparent(),
		createSpanOpts...,
	)
	defer func() { span.End(retErr) }()
	t.traceparent = serializedTraceparent(ctx)

	joinedCgroup, err := joinPodCgroup(r.Bundle)
	if err != nil {
		logShim("Create: joinPodCgroup failed (non-fatal): %v", err)
	}
	createSucceeded := false
	defer func() {
		if !createSucceeded {
			joinedCgroup.cleanupAfterFailedCreate()
		} else {
			t.podCgroup = joinedCgroup
		}
	}()

	client, conn, err := s.sandboxManagerClient()
	if err != nil {
		emitShimStepError("create", "dial_sbxmgr", "dial_sbxmgr", err)
		return nil, status.Errorf(codes.Unavailable, "connect to sbx-manager: %v", err)
	}
	defer conn.Close()

	// Create the sandbox.
	sandboxCheckpoint, artifactRestore, useStartRPC, parseErr := spec.sandboxStartIntent()
	if parseErr != nil {
		return nil, status.Errorf(codes.InvalidArgument, "invalid sandbox start annotations: %v", parseErr)
	}
	runtimeUpgrade, parseErr := spec.sandboxRuntimeUpgrade()
	if parseErr != nil {
		return nil, status.Errorf(codes.InvalidArgument, "invalid sandbox runtime upgrade annotations: %v", parseErr)
	}
	// A runtime upgrade isn't guarded: sandbox-manager refuses a reference on
	// it, and the gateway still takes the stored policy from its own pull.
	var expectedRef *policyRef
	var execution *podExecution
	if _, ok := spec.Annotations[sandboxExpectedNetworkPolicyRefAnnotation]; ok && runtimeUpgrade != nil {
		logShim("Create: a runtime upgrade sends no expected network policy reference; ignoring %s", sandboxExpectedNetworkPolicyRefAnnotation)
	} else if ok {
		refSandboxID := ""
		if requestedSandboxID != nil {
			refSandboxID = requestedSandboxID.String()
		}
		if expectedRef, err = spec.expectedNetworkPolicyRef(refSandboxID, sandboxTemplate); err != nil {
			emitShimStepError("create", "parse_expected_policy_ref", "parse_expected_policy_ref", err)
			return nil, status.Errorf(codes.InvalidArgument, "parse expected network policy reference: %v", err)
		}
		if sandboxPodUID, err = spec.guardedPodUID(); err != nil {
			emitShimStepError("create", "guarded_pod_uid", "guarded_pod_uid", err)
			return nil, err
		}
		if execution, err = guardedPodExecution(spec, sandboxPodUID, sandboxExecutionGeneration, sandboxActivationAttemptID); err != nil {
			emitShimStepError("create", "guarded_pod_execution", "guarded_pod_execution", err)
			return nil, err
		}
		t.execution = execution
	}
	// A restore target only means something on a cold-boot checkpoint start.
	// Without a checkpoint the pod would take the ordinary create path below,
	// so refuse it here rather than silently creating a fresh sandbox.
	if !useStartRPC && spec.sandboxRestoreTargetEnvironment() != nil {
		err := coldBootTargetWithoutCheckpoint()
		emitShimStepError("create", "cold_boot_restore", "cold_boot_restore", err)
		return nil, err
	}
	if artifactRestore != nil {
		// A restore-as-new fork creates a brand-new sandbox from an artifact,
		// so it has no stored node-local policy and must seed net-gateway from
		// the pod annotation before guest_ready just like cold create.
		sandboxNetworkPolicy, err := spec.sandboxNetworkPolicy()
		if err != nil {
			emitShimStepError("create", "parse_network_policy", "parse_network_policy", err)
			return nil, status.Errorf(codes.InvalidArgument, "parse sandbox network policy: %v", err)
		}
		if len(sandboxNetworkPolicy.Policy.GetEgressForwardRules()) > 0 {
			err := errors.New(egressForwardRulesNotSupported)
			emitShimStepError("create", "unsupported_network_policy", "unsupported_network_policy", err)
			return nil, status.Errorf(codes.InvalidArgument, "parse sandbox network policy: %v", err)
		}
		artifactRestore.DiskIoMaxOperationsPerSec = sandboxDiskIOMaxOperationsPerSec
		artifactRestore.DiskIoMaxBandwidthMibPerSec = sandboxDiskIOMaxBandwidthMiBPerSec
		artifactRestore.NetworkPolicy = sandboxNetworkPolicy.Policy
		artifactRestore.NetworkPolicyGeneration = sandboxNetworkPolicy.Generation
		artifactRestore.NetworkPolicyAuthority = sandboxNetworkPolicy.Authority
	}
	if useStartRPC {
		if requestedSandboxID == nil {
			emitShimStepError("create", "parse_checkpoint_sandbox_id", "parse_checkpoint_sandbox_id", fmt.Errorf("%s requires %s", sandboxCheckpointAnnotation, sandboxIDAnnotation))
			return nil, status.Errorf(codes.InvalidArgument, "%s requires %s", sandboxCheckpointAnnotation, sandboxIDAnnotation)
		}
		sbxID := requestedSandboxID.String()
		span.SetAttributes(attribute.String("sandbox_id", sbxID))
		netnsPath := spec.networkNamespace()
		if netnsPath != "" {
			logShim("Create: using CNI network namespace %s", netnsPath)
		}
		restoreMode := sandboxRestoreModeForLog(sandboxCheckpoint, artifactRestore)
		redirectCh := make(chan dataPlaneRedirectResult, 1)
		go prepareDataPlaneRedirect(ctx, sbxID, netnsPath, sandboxTemplate, redirectCh)
		startRPCStartedAt := time.Now()
		startSpanSbxmgr, startCtx := startSpan(ctx, "shim.sbxmgr.start",
			attribute.String("template", sandboxTemplate),
			attribute.String("sandbox_id", sbxID),
			attribute.String("restore_mode", restoreMode),
		)
		startRequest := &pb.StartRequest{
			SandboxId:                sbxID,
			Vcpu:                     sandboxVCPU,
			MemoryMib:                sandboxMemoryMiB,
			MemoryDeclared:           spec.Annotations[sandboxMemoryDeclaredAnnotation] == "true",
			Checkpoint:               sandboxCheckpoint,
			Blocking:                 false,
			NetnsPath:                ptr(netnsPath),
			SuspendRestoreStorageUri: spec.sandboxSuspendRestoreStorageURI(),
			SuspendRestoreSourceNode: spec.sandboxSuspendRestoreSourceNode(),
			RestoreArtifactAsNew:     artifactRestore,
			RouteIdentity: routeIdentity(
				sandboxRouteGeneration,
				sandboxCurrentNodeID,
				sandboxExecutionGeneration,
				sandboxPodUID,
				sandboxActivationAttemptID,
			),
		}
		if err = applyColdBootRestoreRequest(
			startRequest,
			spec.sandboxRestoreTargetEnvironment(),
			spec.sandboxStoppedMaterializationArtifactID(),
		); err != nil {
			startSpanSbxmgr.End(err)
			emitShimStepError("create", "cold_boot_restore", "cold_boot_restore", err)
			redirect := <-redirectCh
			if redirect.podIP != "" {
				removeDataPlaneRedirect(netnsPath, sbxID)
			}
			return nil, err
		}
		materializeStopped := sandboxCheckpoint != nil && *sandboxCheckpoint == stoppedMaterializationCheckpoint
		if materializeStopped {
			err = stoppedMaterializationRequest(startRequest, spec.sandboxStoppedMaterializationArtifactID())
			if err != nil {
				startSpanSbxmgr.End(err)
				emitShimStepError("create", "stopped_materialization", "stopped_materialization", err)
				redirect := <-redirectCh
				if redirect.podIP != "" {
					removeDataPlaneRedirect(netnsPath, sbxID)
				}
				return nil, err
			}
		}
		if sandboxCheckpoint != nil && *sandboxCheckpoint == "stopped" {
			startRequest.Checkpoint, err = stoppedRestartCheckpoint(startCtx, client, sbxID, startRequest.SuspendRestoreStorageUri)
			if err != nil {
				startSpanSbxmgr.End(err)
				emitShimStepError("create", "stopped_restart", "stopped_restart", err)
				redirect := <-redirectCh
				if redirect.podIP != "" {
					removeDataPlaneRedirect(netnsPath, sbxID)
				}
				return nil, err
			}
		}
		var startResp *pb.StartResponse
		upgradedStopped := runtimeUpgrade != nil && runtimeUpgrade.stopped()
		startStep, startLabel := "sbxmgr_start", "sbx-manager Start"
		if runtimeUpgrade != nil {
			startStep, startLabel = "sbxmgr_upgrade_runtime", "sbx-manager UpgradeRuntime"
		}
		if sandboxAutoLifecycle != nil && sandboxAutoLifecycleAuthority == netpb.PolicyAuthority_POLICY_AUTHORITY_CLUSTER {
			startRequest.ActivationAutoLifecycle = sandboxAutoLifecycle
			err = requireActivationPolicySupport(startCtx, conn)
		}
		start := func(ctx context.Context, opts ...grpc.CallOption) (*pb.StartResponse, error) {
			if materializeStopped || (sandboxCheckpoint != nil && *sandboxCheckpoint == "stopped" && startRequest.Checkpoint != nil) {
				return startStoppedCheckpoint(ctx, client, startRequest, opts...)
			}
			return callPastUnreadableSeal(ctx, func(ctx context.Context) (*pb.StartResponse, error) {
				return startMethod(client, startRequest)(ctx, startRequest, opts...)
			})
		}
		if err == nil {
			switch {
			case runtimeUpgrade != nil:
				// The upgrade is the whole of this create: any refusal or
				// failure fails it, and nothing here falls back to a Start,
				// which would boot the environment the upgrade moves off.
				startResp, err = upgradeRuntime(startCtx, client, startRequest, runtimeUpgrade)
			case expectedRef != nil:
				// A stopped materialization launches nothing and answers
				// with no route identity, so its answer isn't compared.
				answerExecution := execution
				if materializeStopped {
					answerExecution = nil
				}
				startResp, err = guardedStart(startCtx, spec, startRequest, *expectedRef, answerExecution, start)
			default:
				startResp, err = start(startCtx)
			}
		}
		startSpanSbxmgr.End(err)
		redirect := <-redirectCh
		if err != nil {
			if redirect.podIP != "" {
				removeDataPlaneRedirect(netnsPath, sbxID)
			}
			// A launching Start may have left a VM running under a policy
			// it didn't confirm. A stopped materialization launched nothing.
			var unconfirmed *errStartUnconfirmed
			if errors.As(err, &unconfirmed) && !materializeStopped {
				done, teardownErr := tearDownUnconfirmedStart(ctx, client, t, sbxID, unconfirmed.launched)
				err = unconfirmedStartError(err, done, teardownErr)
			}
			emitShimStepError("create", startStep, startStep, err, metricTag("template", sandboxTemplate))
			return nil, annotateStatus(startLabel, err)
		}
		if redirect.err != nil {
			if redirect.podIP != "" {
				removeDataPlaneRedirect(netnsPath, sbxID)
			}
			emitShimStepError("create", "dataplane_redirect", "dataplane_redirect", redirect.err, metricTag("template", sandboxTemplate))
			return nil, status.Errorf(codes.Unavailable, "prepare data-plane redirect: %v", redirect.err)
		}
		emitShimStepLatency("create", startStep, startRPCStartedAt, shimMetricResultSuccess, metricTag("template", sandboxTemplate))
		if materializeStopped || upgradedStopped {
			// sbx-manager staged the disk, or upgraded it and stopped it
			// again, and left the sandbox stopped. The data-plane redirect
			// stays, so the control plane can confirm the outcome through it.
			markMaterializedStopped(t, sbxID, redirect.podIP, netnsPath)
			s.tasks[r.ID] = t
			createSucceeded = true
			logShim("Create: left sandbox %s stopped without a VM (template=%s restore_mode=%s)", sbxID, sandboxTemplate, restoreMode)
			emitShimOperationLatency("create", createStartedAt, shimMetricResultSuccess, metricTag("template", sandboxTemplate))
			return &taskAPI.CreateTaskResponse{Pid: uint32(t.pid)}, nil
		}
		if startResp.GetPid() == 0 {
			if redirect.podIP != "" {
				removeDataPlaneRedirect(netnsPath, sbxID)
			}
			emitShimStepError("create", "sbxmgr_start_pid", "missing_sandbox_pid", nil, metricTag("template", sandboxTemplate))
			return nil, status.Errorf(codes.Internal, "sbx-manager Start did not return a running sandbox pid")
		}

		t.sandboxID = sbxID
		t.pid = int(startResp.GetPid())
		t.podIP = redirect.podIP
		t.netnsPath = netnsPath
		s.tasks[r.ID] = t
		createSucceeded = true
		if t.podIP != "" {
			logShim(
				"Create: data-plane redirect installed for sandbox %s at %s:%d -> node-api:%d",
				sbxID,
				t.podIP,
				proxyPort(),
				nodeAPIProxyTargetPort(),
			)
		}
		logShim("Create: restored sandbox %s active (template=%s restore_mode=%s vcpu=%v memory_mib=%v env_count=%d pid=%d, ns=%s)",
			sbxID, sandboxTemplate, restoreMode, optionalResource(sandboxVCPU), optionalResource(sandboxMemoryMiB), len(sandboxEnv), t.pid, startResp.GetNamespace())
		emitShimOperationLatency("create", createStartedAt, shimMetricResultSuccess, metricTag("template", sandboxTemplate))
		return &taskAPI.CreateTaskResponse{Pid: uint32(t.pid)}, nil
	}
	sandboxOwner, err := spec.sandboxOwner()
	if err != nil {
		emitShimStepError("create", "parse_sandbox_owner", "parse_sandbox_owner", err)
		return nil, status.Errorf(codes.InvalidArgument, "parse sandbox owner: %v", err)
	}
	rootfsSizeMb, err := spec.sandboxRootfsSizeMb()
	if err != nil {
		emitShimStepError("create", "parse_rootfs_size", "parse_rootfs_size", err)
		return nil, status.Errorf(codes.InvalidArgument, "parse sandbox rootfs size: %v", err)
	}
	volumeEncryption, err := spec.sandboxVolumeEncryption()
	if err != nil {
		emitShimStepError("create", "parse_volume_encryption", "parse_volume_encryption", err)
		return nil, status.Errorf(codes.InvalidArgument, "parse sandbox volume encryption: %v", err)
	}
	requiredEnvironment, err := spec.sandboxRequiredEnvironment()
	if err != nil {
		emitShimStepError("create", "parse_required_environment", "parse_required_environment", err)
		return nil, status.Errorf(codes.InvalidArgument, "parse sandbox required environment: %v", err)
	}
	// Only a cold create seeds the manager's policy; restores keep the stored one.
	sandboxNetworkPolicy, err := spec.sandboxNetworkPolicy()
	if err != nil {
		emitShimStepError("create", "parse_network_policy", "parse_network_policy", err)
		return nil, status.Errorf(codes.InvalidArgument, "parse sandbox network policy: %v", err)
	}
	sandboxTemplateNetworkPolicy, err := spec.sandboxTemplateNetworkPolicy()
	if err != nil {
		emitShimStepError("create", "parse_network_policy", "parse_network_policy", err)
		return nil, status.Errorf(codes.InvalidArgument, "parse sandbox template network policy: %v", err)
	}
	if err := checkColdCreatePolicyRef(spec, expectedRef, sandboxNetworkPolicy, sandboxTemplateNetworkPolicy); err != nil {
		emitShimStepError("create", "unsupported_network_policy", "unsupported_network_policy", err)
		return nil, status.Errorf(codes.InvalidArgument, "parse sandbox network policy: %v", err)
	}
	createReq := &pb.CreateRequest{
		Template:                sandboxTemplate,
		Owner:                   sandboxOwner,
		Runtime:                 runtime,
		ContentHash:             sandboxContentHash,
		AutoLifecycle:           sandboxAutoLifecycle,
		AutoLifecycleAuthority:  sandboxAutoLifecycleAuthority,
		RootfsSizeMb:            rootfsSizeMb,
		BootMode:                sandboxCreateBootMode(rootfsSizeMb),
		NetworkPolicy:           sandboxNetworkPolicy.Policy,
		NetworkPolicyGeneration: sandboxNetworkPolicy.Generation,
		NetworkPolicyAuthority:  sandboxNetworkPolicy.Authority,
		RouteIdentity: routeIdentity(
			sandboxRouteGeneration,
			sandboxCurrentNodeID,
			sandboxExecutionGeneration,
			sandboxPodUID,
			sandboxActivationAttemptID,
		),
		VolumeEncryption:            volumeEncryption,
		DiskIoMaxOperationsPerSec:   sandboxDiskIOMaxOperationsPerSec,
		DiskIoMaxBandwidthMibPerSec: sandboxDiskIOMaxBandwidthMiBPerSec,
	}
	if spec.inheritsTemplatePolicy(expectedRef, sandboxNetworkPolicy, sandboxTemplateNetworkPolicy) {
		inheritTemplatePolicy(createReq, *expectedRef, sandboxTemplateNetworkPolicy)
	}
	if requestedSandboxID != nil {
		createReq.SandboxId = ptr(requestedSandboxID.String())
	}
	if requiredEnvironment != nil {
		if err := requireCreateRequiredEnvironmentSupport(ctx, conn); err != nil {
			emitShimStepError("create", "required_environment_support", "required_environment_support", err)
			return nil, err
		}
		createReq.RequiredEnvironment = requiredEnvironment
		// The required build's binding names the runtime, so the create
		// names none. A sandbox-manager that predates required_environment
		// drops it and then refuses a create without a runtime, rather than
		// boot whichever build it prefers. That closes the window between the
		// probe above and this create, if a rollback swaps the manager.
		createReq.Runtime = ""
	}
	createRPCStartedAt := time.Now()
	createSpan, createCtx := startSpan(ctx, "shim.sbxmgr.create", attribute.String("template", sandboxTemplate))
	var createResp *pb.CreateResponse
	if expectedRef != nil {
		createResp, err = guardedCreate(createCtx, spec, client, createReq, *expectedRef, execution)
	} else {
		createResp, err = spec.createSandbox(createCtx, client.Create, createReq)
	}
	createSpan.End(err)
	if err != nil {
		emitShimStepError("create", "sbxmgr_create", "sbxmgr_create", err, metricTag("template", sandboxTemplate))
		return nil, annotateStatus("sbx-manager Create", err)
	}
	emitShimStepLatency("create", "sbxmgr_create", createRPCStartedAt, shimMetricResultSuccess, metricTag("template", sandboxTemplate))
	sbxID := createResp.SandboxId
	reusedExisting := createResp.ReusedExisting
	span.SetAttributes(attribute.String("sandbox_id", sbxID))
	logShim("Create: sbx-manager created sandbox %s", sbxID)
	cleanupCreatedSandbox := func(stage string) {
		if reusedExisting {
			return
		}
		deleteCreatedSandbox(client, sbxID, stage, execution)
	}

	// Wake the sandbox. For newly-created sandboxes this starts it; for existing
	// sandboxes it reattaches and resumes/restores as needed. The dataplane
	// redirect can be installed as soon as CNI assigns the pod IP, so do that in
	// parallel with sbx-manager Wake to avoid API readiness probes racing the nft
	// rule.
	netnsPath := spec.networkNamespace()
	if netnsPath != "" {
		logShim("Create: using CNI network namespace %s", netnsPath)
	}
	// A reused row is read first for an annotated Pod: a live row of
	// another pod UID isn't woken.
	if execution != nil && reusedExisting {
		if err := checkReusedRowExecution(ctx, client, sbxID, execution); err != nil {
			emitShimStepError("create", "reused_row_execution", "reused_row_execution", err, metricTag("template", sandboxTemplate))
			return nil, annotateStatus("sbx-manager State before Wake", err)
		}
	}
	redirectCh := make(chan dataPlaneRedirectResult, 1)
	go prepareDataPlaneRedirect(ctx, sbxID, netnsPath, sandboxTemplate, redirectCh)

	wakeRPCStartedAt := time.Now()
	wakeSpanSbxmgr, wakeCtx := startSpan(ctx, "shim.sbxmgr.wake",
		attribute.String("template", sandboxTemplate),
		attribute.String("sandbox_id", sbxID),
	)
	wakeRequest := &pb.WakeRequest{
		SandboxId: sbxID,
		Blocking:  false,
		StartContext: &pb.WakeStartContext{
			Vcpu:           sandboxVCPU,
			MemoryMib:      sandboxMemoryMiB,
			MemoryDeclared: spec.Annotations[sandboxMemoryDeclaredAnnotation] == "true",
			NetnsPath:      ptr(netnsPath),
			RouteIdentity: routeIdentity(
				sandboxRouteGeneration,
				sandboxCurrentNodeID,
				sandboxExecutionGeneration,
				sandboxPodUID,
				sandboxActivationAttemptID,
			),
		},
	}
	wakeResp, err := callPastUnreadableSeal(wakeCtx, func(ctx context.Context) (*pb.WakeResponse, error) {
		return wakeSandbox(ctx, client, wakeRequest, execution)
	})
	wakeSpanSbxmgr.End(err)
	redirect := <-redirectCh
	if err != nil {
		// Clean up the created sandbox on wake failure, but never delete a
		// pre-existing sandbox we merely reattached to.
		if redirect.podIP != "" {
			removeDataPlaneRedirect(netnsPath, sbxID)
		}
		cleanupCreatedSandbox("wake failure")
		emitShimStepError("create", "sbxmgr_wake", "sbxmgr_wake", err, metricTag("template", sandboxTemplate))
		return nil, annotateStatus("sbx-manager Wake", err)
	}
	// An annotated Pod's Wake must answer for its execution. Another one
	// fails the Create, and nothing is stopped or deleted.
	if execution != nil {
		if other := execution.answeredOther(wakeResp.GetRouteIdentity()); other != "" {
			if redirect.podIP != "" {
				removeDataPlaneRedirect(netnsPath, sbxID)
			}
			err := status.Errorf(codes.FailedPrecondition, "sbx-manager Wake of sandbox %s answered %s; nothing was stopped or deleted", sbxID, other)
			emitShimStepError("create", "sbxmgr_wake_execution", "sbxmgr_wake_execution", err, metricTag("template", sandboxTemplate))
			return nil, err
		}
	}
	if redirect.err != nil {
		if redirect.podIP != "" {
			removeDataPlaneRedirect(netnsPath, sbxID)
		}
		cleanupCreatedSandbox("data-plane redirect failure")
		emitShimStepError("create", "dataplane_redirect", "dataplane_redirect", redirect.err, metricTag("template", sandboxTemplate))
		return nil, status.Errorf(codes.Unavailable, "prepare data-plane redirect: %v", redirect.err)
	}
	emitShimStepLatency("create", "sbxmgr_wake", wakeRPCStartedAt, shimMetricResultSuccess, metricTag("template", sandboxTemplate))

	stateResp, err := sandboxStateWithRetry(ctx, client, sbxID)
	if err != nil {
		if redirect.podIP != "" {
			removeDataPlaneRedirect(netnsPath, sbxID)
		}
		cleanupCreatedSandbox("post-wake state failure")
		emitShimStepError("create", "sbxmgr_state", "sbxmgr_state", err, metricTag("template", sandboxTemplate))
		return nil, annotateStatus("sbx-manager State after Wake", err)
	}
	sandboxState := firstSandboxState(stateResp)
	if sandboxState == nil || sandboxState.GetPid() == 0 {
		if redirect.podIP != "" {
			removeDataPlaneRedirect(netnsPath, sbxID)
		}
		cleanupCreatedSandbox("post-wake state pid failure")
		emitShimStepError("create", "sbxmgr_state_pid", "missing_sandbox_pid", nil, metricTag("template", sandboxTemplate))
		return nil, status.Errorf(codes.Internal, "sbx-manager State after Wake did not return a running sandbox pid")
	}

	t.sandboxID = sbxID
	t.pid = int(sandboxState.GetPid())
	t.podIP = redirect.podIP
	t.netnsPath = netnsPath
	if t.podIP != "" {
		logShim(
			"Create: data-plane redirect installed for sandbox %s at %s:%d -> node-api:%d",
			sbxID,
			t.podIP,
			proxyPort(),
			nodeAPIProxyTargetPort(),
		)
	}
	logShim("Create: sandbox %s active (template=%s vcpu=%v memory_mib=%v disk_mib=%v env_count=%d pid=%d, ns=%s, reused_existing=%t)",
		sbxID, sandboxTemplate, optionalResource(sandboxVCPU), optionalResource(sandboxMemoryMiB), optionalResource(rootfsSizeMb), len(createReq.Env), t.pid, sandboxState.GetNamespace(), reusedExisting)

	s.tasks[r.ID] = t
	createSucceeded = true
	emitShimOperationLatency("create", createStartedAt, shimMetricResultSuccess, metricTag("template", sandboxTemplate))
	return &taskAPI.CreateTaskResponse{Pid: uint32(t.pid)}, nil
}

func (s *spaceTaskService) Start(ctx context.Context, r *taskAPI.StartRequest) (*taskAPI.StartResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	logShim("Start: id=%s exec_id=%s", r.ID, r.ExecID)
	startedAt := time.Now()

	t, ok := s.tasks[r.ID]
	if !ok {
		return nil, errdefs.ErrNotFound
	}

	if r.ExecID != "" {
		ep, ok := t.execs[r.ExecID]
		if !ok {
			return nil, errdefs.ErrNotFound
		}
		if err := s.refuseMaterializedStoppedLocked("exec"); err != nil {
			return nil, err
		}
		ep.status = tasktypes.Status_RUNNING
		sandboxID := s.findSandboxIDLocked()
		if sandboxID == "" {
			return nil, fmt.Errorf("no sandbox found for exec")
		}
		go s.runExec(sandboxID, ep)
		emitShimOperationLatency("start", startedAt, shimMetricResultSuccess, metricTag("kind", "exec"))
		return &taskAPI.StartResponse{Pid: uint32(t.pid)}, nil
	}

	t.status = tasktypes.Status_RUNNING
	emitShimOperationLatency("start", startedAt, shimMetricResultSuccess, metricTag("kind", "task"))
	return &taskAPI.StartResponse{Pid: uint32(t.pid)}, nil
}

type taskTeardownIdentity struct {
	sandboxID           string
	executionGeneration int64
	generationTeardown  bool
	sandboxDetached     bool
	legacyStopIssued    bool
	exitDeleteRefused   bool
	execution           *podExecution
}

func (task *task) teardownIdentity() taskTeardownIdentity {
	return taskTeardownIdentity{
		sandboxID:           task.sandboxID,
		executionGeneration: task.executionGeneration,
		generationTeardown:  task.generationTeardown,
		sandboxDetached:     task.sandboxDetached,
		legacyStopIssued:    task.legacyStopIssued,
		exitDeleteRefused:   task.exitDeleteRefused,
		execution:           task.execution,
	}
}

// logContext names the sbx-manager row and the teardown path a refusal log
// line is about.
func (identity taskTeardownIdentity) logContext() string {
	path := "legacy"
	if identity.generationTeardown {
		path = "generation"
	}
	return fmt.Sprintf("sandbox=%s generation=%d teardown=%s", identity.sandboxID, identity.executionGeneration, path)
}

// Generation one requires the pod annotation because it predates the durable
// teardown contract. Every later generation must use generation-fenced
// teardown even when an older controller omitted the annotation.
func requiresGenerationTeardown(executionGeneration int64, teardownProtocol string) bool {
	return executionGeneration > 1 || strings.TrimSpace(teardownProtocol) == sandboxTeardownProtocolDurableSuspend
}

// releaseTaskAfterGenerationTeardown waits for generation-fenced proof that
// the task is durable, superseded, or intentionally deleted.
func releaseTaskAfterGenerationTeardown(ctx context.Context, client pb.SandboxManagerClient, identity taskTeardownIdentity) error {
	_, err := generationTeardownRelease(ctx, client, identity)
	return err
}

// generationRelease is the answer that released a task after a generation
// teardown.
type generationRelease int

const (
	// The task was already detached, so nothing was asked.
	generationReleaseDetached generationRelease = iota + 1
	generationReleaseDurable
	generationReleaseSuperseded
	generationReleaseDeleted
)

// done is what the release reports as finished.
func (release generationRelease) done() string {
	switch release {
	case generationReleaseDetached:
		return "sandbox-manager had already released this execution"
	case generationReleaseDurable:
		return "sandbox-manager answered that this execution was suspended durably"
	case generationReleaseSuperseded:
		return "sandbox-manager answered that this execution no longer holds the sandbox"
	case generationReleaseDeleted:
		return "sandbox-manager answered that a delete committed for this execution or a newer one"
	}
	return ""
}

// generationTeardownRelease is releaseTaskAfterGenerationTeardown, also
// returning the answer that released the task when it returns nil.
func generationTeardownRelease(ctx context.Context, client pb.SandboxManagerClient, identity taskTeardownIdentity) (generationRelease, error) {
	if identity.sandboxDetached {
		return generationReleaseDetached, nil
	}
	if identity.executionGeneration <= 0 {
		return 0, status.Error(codes.FailedPrecondition, "durable teardown requires an execution generation")
	}
	waitCtx, cancel := teardownSuspendWaitContext(ctx)
	defer cancel()
	pending := false
	loggedWithoutRule := false
	waitEnded := func(err error) error {
		if pending {
			return &teardownReleasePendingError{err: err}
		}
		return err
	}
	for {
		if err := waitCtx.Err(); err != nil {
			return 0, waitEnded(status.FromContextError(err).Err())
		}
		request := &pb.PrepareTeardownSuspendRequest{
			SandboxId:           identity.sandboxID,
			ExecutionGeneration: identity.executionGeneration,
			Action:              pb.TeardownSuspendAction_TEARDOWN_SUSPEND_ACTION_BEGIN_OR_JOIN,
		}
		// An annotated Pod names its pod UID, so sandbox-manager answers
		// SUPERSEDED once another Pod holds the sandbox at this generation.
		if identity.execution != nil {
			request.PodUid = ptr(identity.execution.podUID)
		}
		response, err := client.PrepareTeardownSuspend(waitCtx, request)
		if err != nil {
			err = annotateStatus("sbx-manager PrepareTeardownSuspend", err)
			// Only the wait ending can leave a release pending. Any other
			// answer is sbx-manager's own, a refusal that arrives as the
			// deadline passes included, and stays an error.
			if waitCtx.Err() != nil && endedByContext(err) {
				return 0, waitEnded(err)
			}
			return 0, err
		}
		// Logged once per release, on the first answer without the rule.
		if request.PodUid != nil && !response.GetPodUidRuleApplied() && !loggedWithoutRule {
			loggedWithoutRule = true
			logShim("PrepareTeardownSuspend: sandbox-manager didn't apply the pod UID rule for sandbox %s, pod %s, generation %d; the generation alone decides its answer %s", identity.sandboxID, request.GetPodUid(), identity.executionGeneration, response.GetOutcome())
		}
		switch response.GetOutcome() {
		case pb.TeardownSuspendOutcome_TEARDOWN_SUSPEND_OUTCOME_DURABLE:
			return generationReleaseDurable, nil
		case pb.TeardownSuspendOutcome_TEARDOWN_SUSPEND_OUTCOME_SUPERSEDED:
			return generationReleaseSuperseded, nil
		case pb.TeardownSuspendOutcome_TEARDOWN_SUSPEND_OUTCOME_DELETED:
			return generationReleaseDeleted, nil
		case pb.TeardownSuspendOutcome_TEARDOWN_SUSPEND_OUTCOME_PENDING:
			pending = true
			if err := sleepContext(waitCtx, teardownSuspendPoll); err != nil {
				return 0, waitEnded(status.FromContextError(err).Err())
			}
		default:
			return 0, status.Errorf(
				codes.Internal,
				"sbx-manager returned unknown teardown suspend outcome %d",
				response.GetOutcome(),
			)
		}
	}
}

// sbx-manager's markers for a Stop it answered before admitting it
// (crates/l20_domain/sbx/mgr/protocol/src/lib.rs): STOP_NOT_ADMITTED_METADATA
// from the Stop handler, and RESTART_RETRY_ON_SUCCESSOR_METADATA from the
// restart drain, which refuses before any handler runs.
const (
	stopNotAdmittedTrailer  = "x-space-stop-not-admitted"
	retryOnSuccessorTrailer = "x-space-retry-on-successor"
)

// stopRefused reports whether a failed Stop was certainly not admitted. A
// Stop sbx-manager marks as not admitted was refused, whatever its code. An
// unmarked call that ended on this side, or that failed with Unavailable,
// may have been admitted unseen: a transport drop after admission reports
// Unavailable too, as do refusals from an sbx-manager that predates the mark.
// Any other answer is sbx-manager refusing the stop.
func stopRefused(err error, trailer metadata.MD) bool {
	if err == nil {
		return false
	}
	if slices.Contains(trailer.Get(stopNotAdmittedTrailer), "true") ||
		slices.Contains(trailer.Get(retryOnSuccessorTrailer), "true") {
		return true
	}
	return !endedByContext(err) && status.Code(err) != codes.Unavailable
}

// endedByContext reports whether an RPC failed because its context ended
// rather than because the server answered.
func endedByContext(err error) bool {
	code := status.Code(err)
	return code == codes.Canceled || code == codes.DeadlineExceeded
}

// teardownReleasePendingError reports a release wait that ended while
// sbx-manager still answered PENDING: the suspend is in progress, possibly for
// as long as its remote upload takes, and the task keeps running so containerd
// retries. It carries the wait's own status, which containerd sees unchanged.
type teardownReleasePendingError struct {
	err error
}

func (e *teardownReleasePendingError) Error() string { return e.err.Error() }

func (e *teardownReleasePendingError) Unwrap() error { return e.err }

func (e *teardownReleasePendingError) GRPCStatus() *status.Status {
	return status.Convert(e.err)
}

// endTeardownSpan ends a span that waited for sbx-manager's release. A release
// still pending when the wait ended is the retry containerd needs, not a
// failure, so the span records it as teardown.release=pending instead of an
// error. Every other refusal stays an error.
func endTeardownSpan(span shimSpan, err error) {
	var pending *teardownReleasePendingError
	if errors.As(err, &pending) {
		span.SetAttributes(attribute.String("teardown.release", "pending"))
		span.End(nil)
		return
	}
	span.End(err)
}

func teardownSuspendWaitContext(ctx context.Context) (context.Context, context.CancelFunc) {
	remaining := time.Duration(0)
	hasDeadline := false
	if deadline, ok := ctx.Deadline(); ok {
		remaining = time.Until(deadline)
		hasDeadline = true
	}
	return context.WithTimeout(ctx, teardownSuspendBudget(remaining, hasDeadline))
}

func teardownSuspendBudget(remaining time.Duration, hasDeadline bool) time.Duration {
	if !hasDeadline {
		return teardownSuspendNoDeadlineWait
	}
	if remaining <= 0 {
		return time.Nanosecond
	}
	if remaining > teardownSuspendMaxWait {
		return teardownSuspendMaxWait
	}
	return remaining
}

func sandboxStateWithRetry(ctx context.Context, client pb.SandboxManagerClient, sandboxID string) (*pb.StateResponse, error) {
	var lastErr error
	for attempt := 1; attempt <= sandboxStateMaxAttempts; attempt++ {
		resp, err := client.State(ctx, &pb.StateRequest{SandboxIds: []string{sandboxID}})
		if err == nil {
			return resp, nil
		}
		lastErr = err
		if !retryableSandboxStatusError(err) || attempt == sandboxStateMaxAttempts {
			break
		}
		logShim("State: retrying sbx-manager State after transient error: sandbox_id=%s attempt=%d err=%v", sandboxID, attempt, err)
		if err := sleepContext(ctx, sandboxStateRetryDelay); err != nil {
			return nil, err
		}
	}
	return nil, lastErr
}

// releaseLegacyTaskTeardown preserves the behavior for pods created before
// the durable-teardown marker was rolled out. Their controller first
// stops and backs up retirements, so the shim must not invoke the new suspend
// protocol against an already-stopped row. It returns true when the observed
// row shows the sandbox is gone, belongs to a stop this task didn't issue, or
// belongs to a suspend/restore handoff, so the task must not issue a later
// destructive teardown against the sandbox. recordStopIssued, when set,
// records on the task whether this task's Kill owns a stop: true just before
// Kill sends Stop, so a lost reply keeps the ownership, and the prior value
// again when sbx-manager answers with a refusal.
func releaseLegacyTaskTeardown(ctx context.Context, client pb.SandboxManagerClient, operation string, identity taskTeardownIdentity, recordStopIssued func(bool)) (bool, error) {
	if identity.sandboxDetached {
		return true, nil
	}
	resp, err := sandboxStateWithRetry(ctx, client, identity.sandboxID)
	if err != nil {
		if status.Code(err) == codes.NotFound {
			return true, nil
		}
		// A task with an execution reports a context that ended between
		// reads with the context's own code.
		if _, isStatus := status.FromError(err); !isStatus && identity.execution != nil && ctx.Err() != nil {
			err = status.FromContextError(ctx.Err()).Err()
		}
		return false, annotateStatus("sbx-manager State", err)
	}
	sandbox := firstSandboxState(resp)
	if sandbox == nil {
		return true, nil
	}
	lifecycle, err := observedSandboxLifecycle(sandbox)
	if err != nil {
		return false, err
	}
	owned, err := cleanupOwned(sandbox, lifecycle)
	if err != nil {
		return false, err
	}
	stop := false
	switch {
	case owned:
		// The recorded completion says what the cleanup returns the row to.
		// MARK_SUSPENDED releases the task, and MARK_STOPPED does unless this
		// task's own Kill issued the stop. Any other completion, or none,
		// still falls through to the destructive call.
		// Only cleanup-owned rows read it: on other rows a completion can be
		// an armed activation's rollback target, published while the start
		// runs.
		switch sandbox.GetCleanup().GetCompletion() {
		case pb.SandboxCleanupCompletion_SANDBOX_CLEANUP_COMPLETION_MARK_STOPPED:
			stop = true
		case pb.SandboxCleanupCompletion_SANDBOX_CLEANUP_COMPLETION_MARK_SUSPENDED:
			return true, nil
		}
	case lifecycle == pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_STOPPED,
		lifecycle == pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_STOPPING:
		stop = true
	case lifecycle == pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_SUSPENDING,
		lifecycle == pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_SUSPENDED,
		lifecycle == pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_RESTORING:
		return true, nil
	}
	// Any cleanup that returns the row to STOPPED (a user's STOP, an
	// sbx-manager stop, a failed start of a stopped sandbox, or a recovery)
	// keeps the rootfs for a later START. Releasing the pod must not turn that
	// into DELETE, including when the guest exits before sbx-manager finishes
	// the stop or when the stop's cleanup fails. A stop issued by this task's
	// own Kill remains part of intentional legacy pod deletion.
	if stop && !identity.legacyStopIssued {
		return true, nil
	}
	if identity.execution != nil {
		return releaseLegacyExecutionTeardown(ctx, client, operation, identity, sandbox, stop, recordStopIssued)
	}

	switch operation {
	case "kill":
		if recordStopIssued != nil {
			recordStopIssued(true)
		}
		var trailer metadata.MD
		_, err = client.Stop(ctx, &pb.StopRequest{SandboxId: identity.sandboxID}, grpc.Trailer(&trailer))
		// A Stop that may have been admitted keeps the ownership. Treating a
		// refused Stop as this task's would turn a later user STOP into DELETE.
		if stopRefused(err, trailer) && recordStopIssued != nil {
			recordStopIssued(identity.legacyStopIssued)
		}
		// Durable deletion may finish while the Stop runs, as for Delete.
		if status.Code(err) == codes.NotFound {
			return true, nil
		}
	case "delete":
		// A retried release only observes. The id-only Delete carries no
		// execution, and by the retry the row may belong to a successor
		// execution started in another pod, so the task waits for the row to
		// go or be handed off instead.
		if identity.exitDeleteRefused {
			return false, status.Error(codes.FailedPrecondition, "sbx-manager still holds the sandbox; a retried exit release doesn't resend its delete")
		}
		_, err = client.Delete(ctx, &pb.DeleteRequest{SandboxId: identity.sandboxID})
		// Durable deletion may finish after State observed the live sandbox.
		if status.Code(err) == codes.NotFound {
			return true, nil
		}
	default:
		return false, status.Errorf(codes.Internal, "unsupported legacy teardown operation %q", operation)
	}
	if err != nil {
		return false, annotateStatus("sbx-manager legacy teardown", err)
	}
	return false, nil
}

// releaseLegacyExecutionTeardown is releaseLegacyTaskTeardown's call for an
// annotated Pod's task, once its State read (sandbox) didn't release it. A row
// that names another pod UID or execution generation releases the task with no
// call. Kill sends nothing to a row its own stop already left STOPPED or
// STOPPING, and otherwise one StopExecution; Delete sends one DeleteExecution,
// unless a refused exit Delete keeps it to reads. StopExecution's OK, with or
// without IDs, ends the Kill as a plain Stop's OK does. With no IDs,
// sandbox-manager found no registered runtime running and, where a row exists,
// no activation, rollback or recovery holding it when it decided; it compared
// nothing. The task owns the stop (legacyStopIssued) once its StopExecution
// may have been admitted; an answer that admitted nothing
// (executionStopAdmittedNothing) leaves the ownership as it was.
// DeleteExecution's OK with no IDs means the sandbox has no row and no
// sandbox cache directory on this node. Any other answer than OK or NotFound
// is followed by State reads only (confirmExecutionTeardown), within
// unconfirmedStartTeardownTimeout. A retried Kill is a new call, and reads the
// row again first; so is a retried Delete, unless the task recorded a refused
// Delete, which only reads.
func releaseLegacyExecutionTeardown(ctx context.Context, client pb.SandboxManagerClient, operation string, identity taskTeardownIdentity, sandbox *pb.SandboxInfo, stop bool, recordStopIssued func(bool)) (bool, error) {
	execution := identity.execution
	if execution.other(sandbox) != "" {
		return true, nil
	}
	var call string
	var err error
	var ids []string
	var trailer metadata.MD
	switch operation {
	case "kill":
		if stop {
			return false, nil
		}
		call = "StopExecution"
		if recordStopIssued != nil {
			recordStopIssued(true)
		}
		var resp *pb.StopResponse
		resp, err = client.StopExecution(ctx, &pb.StopExecutionRequest{SandboxId: identity.sandboxID, ExpectedExecution: execution.identity()}, grpc.Trailer(&trailer))
		ids = resp.GetStoppedIds()
		// The ownership goes back to what it was when sandbox-manager admitted
		// nothing: an OK with no IDs, a refusal marked as not admitted, or a
		// method it didn't serve. Any other error keeps it.
		if recordStopIssued != nil && executionStopAdmittedNothing(err, len(ids), trailer) {
			recordStopIssued(identity.legacyStopIssued)
		}
	case "delete":
		if identity.exitDeleteRefused {
			return false, status.Error(codes.FailedPrecondition, "sbx-manager still holds the sandbox; a retried exit release doesn't resend its delete")
		}
		call = "DeleteExecution"
		var resp *pb.DeleteResponse
		resp, err = client.DeleteExecution(ctx, &pb.DeleteExecutionRequest{SandboxId: identity.sandboxID, ExpectedExecution: execution.identity()}, grpc.Trailer(&trailer))
		ids = resp.GetDeletedIds()
	default:
		return false, status.Errorf(codes.Internal, "unsupported legacy teardown operation %q", operation)
	}
	switch {
	case err == nil && (operation == "kill" || len(ids) > 0):
		return false, nil
	case err == nil:
		// DeleteExecution answers OK with no IDs only for a sandbox with
		// no row and no sandbox cache directory.
		return true, nil
	case status.Code(err) == codes.NotFound:
		return true, nil
	case guardedMethodUnserved(err):
		return false, annotateStatus("sbx-manager "+call, err)
	}
	confirmCtx, cancel := context.WithTimeout(ctx, unconfirmedStartTeardownTimeout)
	defer cancel()
	gone, err := confirmExecutionTeardown(confirmCtx, client, identity.sandboxID, execution, call, err, stopNotAdmitted(trailer))
	if err != nil {
		return false, annotateStatus("sbx-manager legacy teardown", err)
	}
	return gone, nil
}

// executionStopAdmittedNothing reports a StopExecution answer that admitted
// nothing: OK with no IDs (stopped is how many it answered), a refusal marked
// as not admitted, or a method sandbox-manager didn't serve
// (guardedMethodUnserved). Each of its other errors may follow an admission.
func executionStopAdmittedNothing(err error, stopped int, trailer metadata.MD) bool {
	if err == nil {
		return stopped == 0
	}
	return stopNotAdmitted(trailer) || guardedMethodUnserved(err)
}

// cleanupOwned reports whether a node-local cleanup owns the row, whatever
// teardown transition its lifecycle names. A cleanup state this build doesn't
// know, or a cleanup over a lifecycle no cleanup can be over, can't authorize
// teardown, as an unknown lifecycle can't (observedSandboxLifecycle), so each
// is an error.
func cleanupOwned(sandbox *pb.SandboxInfo, lifecycle pb.SandboxLifecycleState) (bool, error) {
	state := sandbox.GetCleanup().GetState()
	if _, known := pb.SandboxCleanupState_name[int32(state)]; !known {
		return false, status.Errorf(codes.FailedPrecondition, "unknown sandbox cleanup state value %d", state)
	}
	if state == pb.SandboxCleanupState_SANDBOX_CLEANUP_STATE_UNSPECIFIED {
		return false, nil
	}
	switch lifecycle {
	case pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_STOPPING,
		pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_DELETING,
		pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_SUSPENDING:
		return true, nil
	}
	return false, status.Errorf(codes.FailedPrecondition, "sandbox cleanup %s over lifecycle %s, which no cleanup can be over", state, lifecycle)
}

func firstSandboxState(resp *pb.StateResponse) *pb.SandboxInfo {
	if resp == nil {
		return nil
	}
	sandboxes := resp.GetSandboxes()
	if len(sandboxes) == 0 {
		return nil
	}
	return sandboxes[0]
}

// A stopped restart uses its retained disk or an explicitly selected artifact.
// Never fall back to the latest historical suspend snapshot when that disk is
// missing: it may predate writes the user already observed.
func stoppedRestartCheckpoint(ctx context.Context, client pb.SandboxManagerClient, sandboxID string, storageURI *string) (*string, error) {
	waitCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	for {
		resp, err := sandboxStateWithRetry(waitCtx, client, sandboxID)
		if err != nil && status.Code(err) != codes.NotFound {
			return nil, annotateStatus("sbx-manager State for stopped restart", err)
		}
		sandbox := firstSandboxState(resp)
		if status.Code(err) == codes.NotFound || sandbox == nil {
			if storageURI != nil && strings.TrimSpace(*storageURI) != "" {
				return ptr("suspend"), nil
			}
			return nil, status.Error(codes.FailedPrecondition, "stopped rootfs is absent and no exact disk artifact was selected")
		}
		lifecycle, err := observedSandboxLifecycle(sandbox)
		if err != nil {
			return nil, err
		}
		owned, err := cleanupOwned(sandbox, lifecycle)
		if err != nil {
			return nil, err
		}
		if owned {
			// A cleanup owns the row whatever transition it reports.
			return nil, status.Errorf(codes.FailedPrecondition, "stopped restart cannot use local lifecycle %s under cleanup %s", lifecycle, sandbox.GetCleanup().GetState())
		}
		switch lifecycle {
		case pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_STOPPED:
			return nil, nil
		case pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_STARTED:
			return ptr("suspend"), nil
		case pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_RESTORING:
			if storageURI != nil && strings.TrimSpace(*storageURI) != "" {
				// An interrupted stage can retain this state with no active
				// request. Start owns continuation and checks staging ownership,
				// runtime evidence and cleanup intent before resuming it.
				return ptr("suspend"), nil
			}
			fallthrough
		case pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_STARTING,
			pb.SandboxLifecycleState_SANDBOX_LIFECYCLE_STATE_STOPPING:
			// containerd turns a failed task Create into an exited container.
			// With restartPolicy Never, wait here within the admission budget
			// instead of requiring a fresh Kubernetes execution for each poll.
			if err := sleepContext(waitCtx, sandboxStateRetryDelay); err != nil {
				return nil, status.FromContextError(err).Err()
			}
		default:
			return nil, status.Errorf(codes.FailedPrecondition, "stopped restart cannot use local lifecycle %s", lifecycle)
		}
	}
}

// stoppedCheckpointAdmissionWait bounds how long a stopped checkpoint Start
// waits for admission.
var stoppedCheckpointAdmissionWait = 30 * time.Second

// A selected checkpoint Start may find another request staging its artifact.
// Retry the same intent for at most 30 seconds of admission waiting. An
// admitted transfer keeps the caller's original RPC deadline: the wait budget
// must not repeatedly cancel a healthy artifact pull that takes longer.
//
// A Start without an expected policy reference sends opts unchanged. A
// guarded Start's refusal marked as the guarded loop's own is returned at
// once, so that loop decides on it, and a trailer option in opts receives
// only the trailer of the call whose answer is returned: a wait that ends
// here leaves it empty, so its timeout isn't read as sandbox-manager's
// refusal.
func startStoppedCheckpoint(ctx context.Context, client pb.SandboxManagerClient, request *pb.StartRequest, opts ...grpc.CallOption) (*pb.StartResponse, error) {
	if request.GetExpectedPolicyRef() == "" {
		waitCtx, cancel := context.WithTimeout(ctx, stoppedCheckpointAdmissionWait)
		defer cancel()
		for {
			if err := waitCtx.Err(); err != nil {
				return nil, status.FromContextError(err).Err()
			}
			response, err := client.Start(ctx, request, opts...)
			if status.Code(err) != codes.Unavailable {
				return response, err
			}
			if err := sleepContext(waitCtx, sandboxStateRetryDelay); err != nil {
				return nil, status.FromContextError(err).Err()
			}
		}
	}
	var callerTrailer *metadata.MD
	callOpts := make([]grpc.CallOption, 0, len(opts)+1)
	for _, opt := range opts {
		if option, ok := opt.(grpc.TrailerCallOption); ok {
			callerTrailer = option.TrailerAddr
			continue
		}
		callOpts = append(callOpts, opt)
	}
	answer := func(trailer metadata.MD) {
		if callerTrailer != nil {
			*callerTrailer = trailer
		}
	}
	// A guarded attempt's admission wait ends with the guarded budget; the
	// Start itself keeps ctx's deadline, and the first is always sent.
	waitCtx, cancel := context.WithTimeout(ctx, guardedAttemptWait(ctx, stoppedCheckpointAdmissionWait))
	defer cancel()
	for {
		var trailer metadata.MD
		response, err := startMethod(client, request)(ctx, request, append(callOpts, grpc.Trailer(&trailer))...)
		if status.Code(err) != codes.Unavailable || guardedRefusalMarked(trailer) {
			answer(trailer)
			return response, err
		}
		if err := sleepContext(waitCtx, sandboxStateRetryDelay); err != nil {
			answer(nil)
			return nil, status.FromContextError(err).Err()
		}
	}
}

// While sandbox-manager can't read its activation seal, it refuses cold
// Create before inserting a row and VM activations before launching, with
// this marker and Unavailable.
const activationSealUnreadableMarker = "activation seal unreadable; retrying"

const (
	// The longest a call waits for sandbox-manager to read its activation
	// seal again before it answers the refusal.
	activationSealUnreadableWait = 30 * time.Second
	// The first and the longest wait between two calls.
	activationSealRetryInitial = 100 * time.Millisecond
	activationSealRetryMax     = 2 * time.Second
)

// callPastUnreadableSeal makes call, and makes it again, with the same
// request, while sandbox-manager refuses the work because it can't
// read its activation seal: after 100 ms, then twice as long each time up to
// 2 s, for at most activationSealUnreadableWait, or what remains of the
// guarded retry budget when ctx is a guarded attempt's, and never past ctx's
// deadline. Each call keeps ctx's own deadline. Any other answer, a sealed
// node's FailedPrecondition or another Unavailable included, is returned at
// once.
func callPastUnreadableSeal[T any](ctx context.Context, call func(context.Context) (T, error)) (T, error) {
	waitCtx, cancel := context.WithTimeout(ctx, guardedAttemptWait(ctx, activationSealUnreadableWait))
	defer cancel()
	delay := activationSealRetryInitial
	for {
		response, err := call(ctx)
		if status.Code(err) != codes.Unavailable || !strings.Contains(status.Convert(err).Message(), activationSealUnreadableMarker) {
			return response, err
		}
		if sleepContext(waitCtx, delay) != nil {
			return response, err
		}
		delay = min(2*delay, activationSealRetryMax)
	}
}

func retryableSandboxStatusError(err error) bool {
	switch status.Code(err) {
	case codes.Unavailable, codes.DeadlineExceeded, codes.ResourceExhausted, codes.Aborted:
		return true
	default:
		return false
	}
}

func sleepContext(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()

	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// waitForTaskTeardownRelease snapshots one task under the service lock, then
// releases the lock for the potentially long manager poll. The caller holds
// the task's teardown lock and must revalidate and mutate the task atomically
// after this returns.
func (s *spaceTaskService) waitForTaskTeardownRelease(
	ctx context.Context,
	client pb.SandboxManagerClient,
	operation string,
	taskID string,
	expected *task,
) (bool, error) {
	s.mu.Lock()
	current, ok := s.tasks[taskID]
	if !ok {
		s.mu.Unlock()
		return false, nil
	}
	if current != expected {
		s.mu.Unlock()
		logShim("%s: task %s changed while preparing teardown; containerd will retry", operation, taskID)
		return false, status.Error(codes.Aborted, "task changed while preparing teardown")
	}
	identity := current.teardownIdentity()
	s.mu.Unlock()

	var detach bool
	var err error
	if identity.generationTeardown {
		err = releaseTaskAfterGenerationTeardown(ctx, client, identity)
		detach = err == nil
	} else {
		// A Stop whose reply is lost may still have been admitted, so the
		// marker is recorded before the call rather than after it succeeds.
		recordStopIssued := func(issued bool) {
			s.mu.Lock()
			defer s.mu.Unlock()
			if current, ok := s.tasks[taskID]; ok && current == expected {
				current.legacyStopIssued = issued
			}
		}
		detach, err = releaseLegacyTaskTeardown(ctx, client, operation, identity, recordStopIssued)
	}
	// The task stays running until sbx-manager releases it, and each retry
	// otherwise leaves only a metric; this line is what names the refusal
	// when a pod sits in Terminating.
	if err != nil {
		logShim("%s: task %s keeps running because sbx-manager has not released it (%s); containerd will retry: %v", operation, taskID, identity.logContext(), err)
		s.markExitDeleteUnreleased(operation, taskID, expected)
	}
	return detach, err
}

// The refusal for a restore-as-new fork whose policy carries egress forward
// rules, the same text as EGRESS_FORWARD_RULES_NOT_SUPPORTED in
// crates/l20_domain/net/common/src/lib.rs.
const egressForwardRulesNotSupported = "egress.forward_rules is not supported yet"

// The health services naming sandbox-manager capabilities the shim probes
// for. They mirror ACTIVATION_POLICY_HEALTH_SERVICE and
// CREATE_REQUIRED_ENVIRONMENT_HEALTH_SERVICE in
// crates/l20_domain/sbx/mgr/protocol/src/lib.rs.
const (
	activationPolicyCapability          = "space.sandbox-manager.capability.activation-policy.v1"
	createRequiredEnvironmentCapability = "space.sandbox-manager.capability.create-required-environment.v1"
)

// Probe the same connection used by Start, without caching across reconnects.
// An old worker would otherwise accept Start and silently discard its policy.
func requireActivationPolicySupport(ctx context.Context, connection io.Closer) error {
	return requireSandboxManagerCapability(ctx, connection, activationPolicyCapability, "activation policy")
}

// Probe the connection Create uses. An old worker would otherwise accept the
// create, ignore its required environment and boot whichever build of the
// digest it prefers.
func requireCreateRequiredEnvironmentSupport(ctx context.Context, connection io.Closer) error {
	return requireSandboxManagerCapability(ctx, connection, createRequiredEnvironmentCapability, "a create's required environment")
}

const (
	// The trailer sandbox-manager's rate limiter puts its retry hint in, the
	// same name as RETRY_AFTER_MS_METADATA in
	// crates/l10_foundation/common/grpc/transport/src/status.rs.
	retryAfterMsTrailer = "x-space-retry-after-ms"
	// The bounds on one wait between rate-limited capability probes, before
	// jitter. The probe's own 5 s timeout bounds the total.
	capabilityProbeRetryInitial = 20 * time.Millisecond
	capabilityProbeRetryMax     = time.Second
)

// retryAfterHint reads a rate-limit refusal's retry hint.
func retryAfterHint(trailer metadata.MD) (time.Duration, bool) {
	values := trailer.Get(retryAfterMsTrailer)
	if len(values) == 0 {
		return 0, false
	}
	ms, err := strconv.ParseUint(values[0], 10, 32)
	if err != nil {
		return 0, false
	}
	return time.Duration(ms) * time.Millisecond, true
}

// requireSandboxManagerCapability fails with Unavailable unless the
// sandbox-manager on connection serves the health service that names a
// capability, probing again while sandbox-manager's rate limiter refuses the
// probe. what names the capability in the error.
func requireSandboxManagerCapability(ctx context.Context, connection io.Closer, service, what string) error {
	channel, ok := connection.(grpc.ClientConnInterface)
	if !ok {
		return status.Errorf(codes.Internal, "sandbox-manager connection cannot check support for %s", what)
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	client := healthpb.NewHealthClient(channel)
	request := &healthpb.HealthCheckRequest{Service: service}
	delay := capabilityProbeRetryInitial
	var response *healthpb.HealthCheckResponse
	var err error
	for {
		var trailer metadata.MD
		response, err = client.Check(ctx, request, grpc.Trailer(&trailer))
		// Every shim on a node shares one peer bucket for health checks, so
		// a burst of creates can outrun it. That refusal admitted nothing;
		// wait out its hint and probe again rather than fail the create.
		if status.Code(err) != codes.ResourceExhausted {
			break
		}
		wait := delay
		if hinted, ok := retryAfterHint(trailer); ok {
			wait = hinted
		}
		wait = min(max(wait, capabilityProbeRetryInitial), capabilityProbeRetryMax)
		// Shims refused together would otherwise return together.
		wait += time.Duration(rand.Int64N(int64(wait)))
		if sleepContext(ctx, wait) != nil {
			break
		}
		delay = min(2*delay, capabilityProbeRetryMax)
	}
	if err != nil {
		return status.Errorf(codes.Unavailable, "sandbox-manager support for %s: %v", what, err)
	}
	if response.GetStatus() != healthpb.HealthCheckResponse_SERVING {
		return status.Errorf(codes.Unavailable, "sandbox-manager does not support %s", what)
	}
	return nil
}

func (s *spaceTaskService) sandboxManagerClient() (pb.SandboxManagerClient, io.Closer, error) {
	if s.sandboxManagerClientFactory != nil {
		return s.sandboxManagerClientFactory()
	}
	conn, err := dialSbxManager()
	if err != nil {
		return nil, nil, err
	}
	return pb.NewSandboxManagerClient(conn), conn, nil
}

// markExitDeleteUnreleased records that a Delete of a stopped task ended
// without sbx-manager's release, refused or unreachable, so a later Kill
// retries the release that containerd won't.
func (s *spaceTaskService) markExitDeleteUnreleased(operation, taskID string, expected *task) {
	if operation != "delete" {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if current, ok := s.tasks[taskID]; ok && current == expected && current.status == tasktypes.Status_STOPPED {
		current.exitDeleteRefused = true
	}
}

func (s *spaceTaskService) mutateTaskAfterTeardownRelease(
	ctx context.Context,
	operation string,
	taskID string,
	expected *task,
	needsTeardown bool,
	mutate func(*task),
) (bool, error) {
	expected.teardownMu.Lock()
	defer expected.teardownMu.Unlock()

	detachSandbox := false
	if needsTeardown {
		client, closer, err := s.sandboxManagerClient()
		if err != nil {
			emitShimStepError(operation, "dial_sbxmgr", "dial_sbxmgr", err)
			s.mu.Lock()
			identity := expected.teardownIdentity()
			s.mu.Unlock()
			logShim("%s: task %s keeps running because sbx-manager is unreachable (%s); containerd will retry: %v", operation, taskID, identity.logContext(), err)
			s.markExitDeleteUnreleased(operation, taskID, expected)
			return false, status.Errorf(codes.Unavailable, "connect to sbx-manager during task %s: %v", operation, err)
		}
		defer func() {
			if closeErr := closer.Close(); closeErr != nil {
				logShim("%s: close sbx-manager connection failed: %v", operation, closeErr)
			}
		}()

		s.mu.Lock()
		sandboxID := expected.sandboxID
		s.mu.Unlock()
		// The wait for sbx-manager to release the task is what holds a pod in
		// Terminating, so it is the span a slow or refused teardown shows up in.
		releaseSpan, releaseCtx := startSpan(ctx, "shim.sbxmgr.teardown_release",
			attribute.String("op", operation),
			attribute.String("task_id", taskID),
			attribute.String("sandbox_id", sandboxID),
		)
		detachSandbox, err = s.waitForTaskTeardownRelease(releaseCtx, client, operation, taskID, expected)
		endTeardownSpan(releaseSpan, err)
		if err != nil {
			emitShimStepError(operation, "prepare_teardown_suspend", "prepare_teardown_suspend", err)
			return false, err
		}
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	current, ok := s.tasks[taskID]
	if !ok {
		return false, nil
	}
	if current != expected {
		logShim("%s: task %s changed after sbx-manager released it; containerd will retry", operation, taskID)
		return false, status.Error(codes.Aborted, "task changed after teardown release")
	}
	if detachSandbox {
		current.sandboxDetached = true
	}
	mutate(current)
	// The shim can outlive TaskExit. Once teardown is authorized, don't
	// keep the pod populated until containerd eventually calls Shutdown.
	// Leave directory removal to kubelet; Delete can retry a failed move.
	if c := current.podCgroup; c != nil && c.previousCgroupDir != "" {
		if err := moveSelfToCgroup(c.previousCgroupDir); err != nil {
			logShim("%s: leave pod cgroup %s failed: %v", operation, c.childPath, err)
		} else {
			current.podCgroup = nil
		}
	}
	return true, nil
}

func (s *spaceTaskService) Delete(ctx context.Context, r *taskAPI.DeleteRequest) (_ *taskAPI.DeleteResponse, retErr error) {
	s.mu.Lock()
	logShim("Delete: id=%s exec_id=%s", r.ID, r.ExecID)
	startedAt := time.Now()

	t, ok := s.tasks[r.ID]
	if !ok {
		s.mu.Unlock()
		return &taskAPI.DeleteResponse{ExitedAt: timestamppb.Now()}, nil
	}

	if r.ExecID != "" {
		ep, ok := t.execs[r.ExecID]
		if !ok {
			s.mu.Unlock()
			return &taskAPI.DeleteResponse{ExitedAt: timestamppb.Now()}, nil
		}
		pid := t.pid
		closeExecFIFOs(ep)
		delete(t.execs, r.ExecID)
		s.mu.Unlock()
		emitShimOperationLatency("delete", startedAt, shimMetricResultSuccess, metricTag("kind", "exec"))
		return &taskAPI.DeleteResponse{
			Pid:        uint32(pid),
			ExitedAt:   timestamppb.New(ep.exitedAt),
			ExitStatus: ep.exitCode,
		}, nil
	}
	needsTeardown := t.sandboxID != "" && !t.sandboxDetached
	sandboxID := t.sandboxID
	traceparent := t.traceparent
	s.mu.Unlock()

	// Only a sandbox task is traced: starting a span initializes the exporter,
	// which a container-share shim does not need.
	if sandboxID != "" {
		span, spanCtx := startLinkedSpan(ctx, "shim.delete", traceparent,
			attribute.String("task_id", r.ID),
			attribute.String("sandbox_id", sandboxID),
			attribute.Bool("needs_teardown", needsTeardown),
		)
		ctx = spanCtx
		defer func() { endTeardownSpan(span, retErr) }()
	}

	var response *taskAPI.DeleteResponse
	found, err := s.mutateTaskAfterTeardownRelease(ctx, "delete", r.ID, t, needsTeardown, func(current *task) {
		pid := current.pid
		removeDataPlaneRedirect(current.netnsPath, current.sandboxID)
		closeFIFOs(current)
		delete(s.tasks, r.ID)
		emitShimOperationLatency("delete", startedAt, shimMetricResultSuccess, metricTag("kind", "task"))
		response = &taskAPI.DeleteResponse{
			Pid:        uint32(pid),
			ExitedAt:   timestamppb.Now(),
			ExitStatus: 0,
		}
	})
	if err != nil {
		return nil, err
	}
	if !found {
		return &taskAPI.DeleteResponse{ExitedAt: timestamppb.Now()}, nil
	}
	return response, nil
}

func (s *spaceTaskService) State(ctx context.Context, r *taskAPI.StateRequest) (*taskAPI.StateResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	t, ok := s.tasks[r.ID]
	if !ok {
		// Critical: return ErrNotFound for unknown tasks.
		// Returning Status_STOPPED causes stale NOTREADY sandbox cascading kills.
		return nil, errdefs.ErrNotFound
	}

	if r.ExecID != "" {
		ep, ok := t.execs[r.ExecID]
		if !ok {
			return nil, errdefs.ErrNotFound
		}
		return &taskAPI.StateResponse{
			ID:         r.ID,
			ExecID:     r.ExecID,
			Pid:        uint32(t.pid),
			Status:     ep.status,
			ExitStatus: ep.exitCode,
			ExitedAt:   timestamppb.New(ep.exitedAt),
		}, nil
	}

	return &taskAPI.StateResponse{
		ID:         r.ID,
		Pid:        uint32(t.pid),
		Status:     t.status,
		Bundle:     t.bundle,
		ExitStatus: t.exitCode,
		ExitedAt:   timestamppb.New(t.exitedAt),
	}, nil
}

func (s *spaceTaskService) Kill(ctx context.Context, r *taskAPI.KillRequest) (_ *ptypes.Empty, retErr error) {
	s.mu.Lock()
	logShim("Kill: id=%s exec_id=%s signal=%d", r.ID, r.ExecID, r.Signal)

	t, ok := s.tasks[r.ID]
	if !ok {
		s.mu.Unlock()
		return &ptypes.Empty{}, nil
	}

	// Exec process cancellation is not currently implemented; the stream
	// completes naturally and Wait/Delete handle cleanup.
	if r.ExecID != "" {
		s.mu.Unlock()
		return &ptypes.Empty{}, nil
	}

	needsTeardown := t.sandboxID != "" && !t.sandboxDetached
	// A VM that exits stops its task without release proof. containerd's
	// exit-path Delete can time out before a slow durable suspend finishes,
	// or be refused while sbx-manager still holds the sandbox, and its
	// retries arrive here first, so a stopped generation task still waits for
	// the release, as does a legacy one whose Delete was refused. Other legacy
	// and released tasks have nothing to wait for.
	if t.status == tasktypes.Status_STOPPED && !(needsTeardown && (t.generationTeardown || t.exitDeleteRefused)) {
		// Until Delete removes the task, containerd has not finished handling
		// its exit, and an earlier announcement may have been lost.
		var exit *eventstypes.TaskExit
		if t.releasedAfterExit {
			exit = t.exitEvent()
		}
		s.mu.Unlock()
		if exit != nil {
			s.publishReleasedExit(ctx, exit)
		}
		return &ptypes.Empty{}, nil
	}
	operation := "kill"
	if t.status == tasktypes.Status_STOPPED {
		if t.generationTeardown {
			logShim("Kill: task %s stopped before sbx-manager released it; waiting for release", r.ID)
		} else {
			// A legacy task's exit-path Delete is refused while sbx-manager
			// holds the sandbox, such as a quarantined only copy, and
			// containerd v2.1 doesn't retry it, so StopPodSandbox waits on a
			// task nothing releases. Re-check that Delete's release here: a
			// row that's gone (an operator discarded it) or handed off
			// releases the task and its exit is re-announced; any other row
			// keeps it, and the Delete isn't sent again.
			logShim("Kill: legacy task %s stopped before sbx-manager released it; retrying its delete release", r.ID)
			operation = "delete"
		}
	}
	sandboxID := t.sandboxID
	traceparent := t.traceparent
	s.mu.Unlock()

	// Teardown starts here, so a refused or failed one shows as this span's
	// error. Only a sandbox task is traced, as in Delete.
	if sandboxID != "" {
		span, spanCtx := startLinkedSpan(ctx, "shim.kill", traceparent,
			attribute.String("task_id", r.ID),
			attribute.String("sandbox_id", sandboxID),
			attribute.Int64("signal", int64(r.Signal)),
			attribute.Bool("needs_teardown", needsTeardown),
		)
		ctx = spanCtx
		defer func() { endTeardownSpan(span, retErr) }()
	}

	// A pod task may stop only after its exact execution has a remotely durable
	// suspend or has been superseded. Any inconclusive outcome leaves the task
	// running so containerd can retry without destroying guest state.
	var exit *eventstypes.TaskExit
	_, err := s.mutateTaskAfterTeardownRelease(ctx, operation, r.ID, t, needsTeardown, func(current *task) {
		if current.status == tasktypes.Status_STOPPED {
			// Overlapping Kills of one exited task each reach this point and
			// each announce the exit; containerd handles a repeated exit of a
			// sandbox it has already handled as a no-op.
			current.releasedAfterExit = true
			exit = current.exitEvent()
			return
		}
		current.status = tasktypes.Status_STOPPED
		current.exitedAt = time.Now()
		removeDataPlaneRedirect(current.netnsPath, current.sandboxID)
		closeFIFOs(current)
	})
	if err != nil {
		return nil, err
	}
	if exit != nil {
		s.publishReleasedExit(ctx, exit)
	}

	return &ptypes.Empty{}, nil
}

func (t *task) exitEvent() *eventstypes.TaskExit {
	return &eventstypes.TaskExit{
		ContainerID: t.id,
		ID:          t.id,
		Pid:         uint32(t.pid),
		ExitStatus:  t.exitCode,
		ExitedAt:    timestamppb.New(t.exitedAt),
	}
}

// publishReleasedExit re-announces the exit of a task whose release proof
// arrived after containerd's exit handling gave up. containerd v2.1's pod
// sandbox controller drops its own retry of that handling, so the sandbox
// stays ready and StopPodSandbox waits on it while it retries this Kill. The
// event drives that handling again; its Delete no longer polls. A send that
// fails, or handling that fails, is retried by the next Kill.
func (s *spaceTaskService) publishReleasedExit(ctx context.Context, exit *eventstypes.TaskExit) {
	if s.publisher == nil {
		return
	}
	// The publisher requeues a failed send under this context after Kill returns.
	if err := s.publisher.Publish(context.WithoutCancel(ctx), taskExitEventTopic, exit); err != nil {
		logShim("Kill: publish exit for released task %s failed: %v", exit.ID, err)
	}
}

func (s *spaceTaskService) Wait(ctx context.Context, r *taskAPI.WaitRequest) (*taskAPI.WaitResponse, error) {
	// Handle exec process wait.
	if r.ExecID != "" {
		s.mu.Lock()
		t := s.tasks[r.ID]
		if t == nil {
			s.mu.Unlock()
			return nil, errdefs.ErrNotFound
		}
		ep := t.execs[r.ExecID]
		if ep == nil {
			s.mu.Unlock()
			return nil, errdefs.ErrNotFound
		}
		done := ep.done
		s.mu.Unlock()

		select {
		case <-done:
		case <-ctx.Done():
			return nil, ctx.Err()
		}

		s.mu.Lock()
		defer s.mu.Unlock()
		return &taskAPI.WaitResponse{
			ExitStatus: ep.exitCode,
			ExitedAt:   timestamppb.New(ep.exitedAt),
		}, nil
	}

	for {
		s.mu.Lock()
		t := s.tasks[r.ID]
		if t == nil || t.status == tasktypes.Status_STOPPED {
			s.mu.Unlock()
			ea := time.Time{}
			ec := uint32(0)
			if t != nil {
				ea = t.exitedAt
				ec = t.exitCode
			}
			return &taskAPI.WaitResponse{ExitStatus: ec, ExitedAt: timestamppb.New(ea)}, nil
		}
		pid := t.pid
		s.mu.Unlock()

		// FC is not a child of this shim (jailer double-forks), so we poll.
		if pid > 0 && !processAlive(pid) {
			s.mu.Lock()
			if t := s.tasks[r.ID]; t != nil && t.status != tasktypes.Status_STOPPED {
				t.status = tasktypes.Status_STOPPED
				t.exitedAt = time.Now()
				removeDataPlaneRedirect(t.netnsPath, t.sandboxID)
				closeFIFOs(t)
			}
			s.mu.Unlock()
			continue
		}

		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(1 * time.Second):
		}
	}
}

func (s *spaceTaskService) Connect(ctx context.Context, r *taskAPI.ConnectRequest) (*taskAPI.ConnectResponse, error) {
	return &taskAPI.ConnectResponse{ShimPid: uint32(os.Getpid())}, nil
}

func (s *spaceTaskService) Shutdown(ctx context.Context, r *taskAPI.ShutdownRequest) (*ptypes.Empty, error) {
	s.mu.Lock()
	remaining := len(s.tasks)
	s.mu.Unlock()
	if remaining == 0 {
		stopTelemetry()
		s.sd.Shutdown()
	}
	return &ptypes.Empty{}, nil
}

// --- Lifecycle hooks ---

func (s *spaceTaskService) Pause(ctx context.Context, r *taskAPI.PauseRequest) (*ptypes.Empty, error) {
	s.mu.Lock()
	t := s.tasks[r.ID]
	refused := s.refuseMaterializedStoppedLocked("pause")
	s.mu.Unlock()
	if refused != nil {
		return nil, refused
	}
	if t == nil || t.sandboxID == "" {
		return &ptypes.Empty{}, nil
	}
	logShim("Pause: %s (sandbox %s)", r.ID, t.sandboxID)
	startedAt := time.Now()
	conn, err := dialSbxManager()
	if err != nil {
		emitShimStepError("pause", "dial_sbxmgr", "dial_sbxmgr", err)
		return nil, err
	}
	defer conn.Close()
	_, err = pb.NewSandboxManagerClient(conn).Pause(ctx, &pb.PauseRequest{SandboxId: t.sandboxID})
	if err == nil {
		emitShimOperationLatency("pause", startedAt, shimMetricResultSuccess)
	} else {
		emitShimStepError("pause", "sbxmgr_pause", "sbxmgr_pause", err)
	}
	return &ptypes.Empty{}, err
}

func (s *spaceTaskService) Resume(ctx context.Context, r *taskAPI.ResumeRequest) (*ptypes.Empty, error) {
	s.mu.Lock()
	t := s.tasks[r.ID]
	refused := s.refuseMaterializedStoppedLocked("resume")
	s.mu.Unlock()
	if refused != nil {
		return nil, refused
	}
	if t == nil || t.sandboxID == "" {
		return &ptypes.Empty{}, nil
	}
	logShim("Resume: %s (sandbox %s)", r.ID, t.sandboxID)
	startedAt := time.Now()
	conn, err := dialSbxManager()
	if err != nil {
		emitShimStepError("resume", "dial_sbxmgr", "dial_sbxmgr", err)
		return nil, err
	}
	defer conn.Close()
	_, err = pb.NewSandboxManagerClient(conn).Resume(ctx, &pb.ResumeRequest{SandboxId: t.sandboxID})
	if err == nil {
		emitShimOperationLatency("resume", startedAt, shimMetricResultSuccess)
	} else {
		emitShimStepError("resume", "sbxmgr_resume", "sbxmgr_resume", err)
	}
	return &ptypes.Empty{}, err
}

func (s *spaceTaskService) Checkpoint(ctx context.Context, r *taskAPI.CheckpointTaskRequest) (*ptypes.Empty, error) {
	s.mu.Lock()
	t := s.tasks[r.ID]
	refused := s.refuseMaterializedStoppedLocked("checkpoint")
	s.mu.Unlock()
	if refused != nil {
		return nil, refused
	}
	if t == nil || t.sandboxID == "" {
		return &ptypes.Empty{}, nil
	}
	logShim("Checkpoint (Suspend): %s (sandbox %s)", r.ID, t.sandboxID)
	startedAt := time.Now()
	conn, err := dialSbxManager()
	if err != nil {
		emitShimStepError("checkpoint", "dial_sbxmgr", "dial_sbxmgr", err)
		return nil, err
	}
	defer conn.Close()
	_, err = pb.NewSandboxManagerClient(conn).Suspend(ctx, &pb.SuspendRequest{SandboxId: t.sandboxID})
	if err == nil {
		emitShimOperationLatency("checkpoint", startedAt, shimMetricResultSuccess)
	} else {
		emitShimStepError("checkpoint", "sbxmgr_suspend", "sbxmgr_suspend", err)
	}
	return &ptypes.Empty{}, err
}

// --- Exec ---

func (s *spaceTaskService) Exec(ctx context.Context, r *taskAPI.ExecProcessRequest) (*ptypes.Empty, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	logShim("Exec: id=%s exec_id=%s terminal=%v", r.ID, r.ExecID, r.Terminal)

	t, ok := s.tasks[r.ID]
	if !ok {
		return nil, errdefs.ErrNotFound
	}
	if err := s.refuseMaterializedStoppedLocked("exec"); err != nil {
		return nil, err
	}

	if t.execs != nil {
		if _, exists := t.execs[r.ExecID]; exists {
			return nil, errdefs.ErrAlreadyExists
		}
	}

	// Parse the OCI process spec to extract the command args.
	var proc ociProcess
	if r.Spec != nil && r.Spec.Value != nil {
		if err := json.Unmarshal(r.Spec.Value, &proc); err != nil {
			return nil, fmt.Errorf("unmarshal exec process spec: %w", err)
		}
	}
	if len(proc.Args) == 0 {
		return nil, fmt.Errorf("exec process spec has no args")
	}
	logShim("Exec: id=%s exec_id=%s arg_count=%d", r.ID, r.ExecID, len(proc.Args))

	ep := &execProcess{
		id:     r.ExecID,
		args:   proc.Args,
		status: tasktypes.Status_CREATED,
		done:   make(chan struct{}),
	}

	if r.Stdout != "" {
		ep.stdout, _ = openFIFO(r.Stdout)
	}
	if r.Stderr != "" {
		ep.stderr, _ = openFIFO(r.Stderr)
	}
	if t.execs == nil {
		t.execs = make(map[string]*execProcess)
	}
	t.execs[r.ExecID] = ep

	return &ptypes.Empty{}, nil
}

func (s *spaceTaskService) ResizePty(ctx context.Context, r *taskAPI.ResizePtyRequest) (*ptypes.Empty, error) {
	return &ptypes.Empty{}, nil
}

func (s *spaceTaskService) CloseIO(ctx context.Context, r *taskAPI.CloseIORequest) (*ptypes.Empty, error) {
	return &ptypes.Empty{}, nil
}

func (s *spaceTaskService) Update(ctx context.Context, r *taskAPI.UpdateTaskRequest) (*ptypes.Empty, error) {
	return &ptypes.Empty{}, nil
}

func (s *spaceTaskService) Stats(ctx context.Context, r *taskAPI.StatsRequest) (*taskAPI.StatsResponse, error) {
	s.mu.Lock()
	var sandboxID string
	if t, ok := s.tasks[r.ID]; ok {
		sandboxID = t.sandboxID
	}
	if sandboxID == "" {
		// Container-type tasks share the pod sandbox's microVM; report the
		// sandbox's stats for them too.
		sandboxID = s.findSandboxIDLocked()
	}
	s.mu.Unlock()

	// Always return a typed cgroup v2 Metrics, the payload containerd's CRI
	// decodes. A figure sandbox-manager could not read leaves its section
	// absent, which CRI reports as no sample, rather than zero, which reads as
	// an idle sandbox and, for the cumulative CPU counter, as a reset.
	metrics := &cgroupsv2.Metrics{}
	if sandboxID != "" {
		resp, err := s.fetchSandboxStats(ctx, sandboxID)
		switch {
		case err != nil:
			statsFailures.report(time.Now(), "Stats: sbx-manager Stats(%s) failed: %v", sandboxID, err)
		case resp.MemoryCurrent == 0:
			// A running VM always charges memory to its cgroup. Zero means
			// sandbox-manager answered without the cgroup figures.
			statsFailures.report(time.Now(), "Stats: sbx-manager Stats(%s) answered without cgroup figures", sandboxID)
		default:
			metrics.Memory = &cgroupsv2.MemoryStat{Usage: resp.MemoryCurrent, UsageLimit: resp.MemoryMax}
			metrics.Pids = &cgroupsv2.PidsStat{Current: resp.PidsCurrent, Limit: resp.PidsMax}
			// A running VM has used CPU time. Zero means the cgroup's
			// cpu.stat had no usage line, so CPU is reported as no sample.
			if resp.CpuUsageUsec != 0 {
				metrics.CPU = &cgroupsv2.CPUStat{UsageUsec: resp.CpuUsageUsec}
			}
		}
	}

	any, err := typeurl.MarshalAny(metrics)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "marshal stats: %v", err)
	}
	return &taskAPI.StatsResponse{
		Stats: &anypb.Any{
			TypeUrl: any.GetTypeUrl(),
			Value:   any.GetValue(),
		},
	}, nil
}

func (s *spaceTaskService) fetchSandboxStats(ctx context.Context, sandboxID string) (*pb.StatsResponse, error) {
	client, closer, err := s.sandboxManagerClient()
	if err != nil {
		return nil, err
	}
	defer closer.Close()
	return client.Stats(ctx, &pb.StatsRequest{SandboxId: sandboxID})
}

// statsFailureLogInterval bounds how often one shim logs failed stats
// samples. kubelet polls container stats every few seconds, so an outage of
// sandbox-manager would otherwise log on every poll in every shim.
const statsFailureLogInterval = time.Minute

var statsFailures failureLog

// failureLog logs at most one line per statsFailureLogInterval and counts
// the failures it held back in the next line.
type failureLog struct {
	mu         sync.Mutex
	logged     time.Time
	suppressed int
}

func (l *failureLog) report(now time.Time, format string, args ...any) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if !l.logged.IsZero() && now.Sub(l.logged) < statsFailureLogInterval {
		l.suppressed++
		return
	}
	if l.suppressed > 0 {
		format += " (%d more failed samples since the last log)"
		args = append(args, l.suppressed)
	}
	logShim(format, args...)
	l.logged = now
	l.suppressed = 0
}

func (s *spaceTaskService) Pids(ctx context.Context, r *taskAPI.PidsRequest) (*taskAPI.PidsResponse, error) {
	return &taskAPI.PidsResponse{}, nil
}

// --- Helpers ---

type connectRetryPolicy struct {
	budget        time.Duration
	initialDelay  time.Duration
	maxDelay      time.Duration
	jitterPercent int
}

var defaultConnectRetryPolicy = connectRetryPolicy{
	budget:        connectRetryBudget,
	initialDelay:  connectRetryInitialDelay,
	maxDelay:      connectRetryMaxDelay,
	jitterPercent: connectRetryJitterPercent,
}

func dialWithConnectRetry(
	ctx context.Context,
	service string,
	endpoint string,
	policy connectRetryPolicy,
	dial func(context.Context) (net.Conn, error),
	sleep func(context.Context, time.Duration) error,
) (net.Conn, error) {
	startedAt := time.Now()
	attempts := 0

	for {
		attempts++
		conn, err := dial(ctx)
		if err == nil {
			return conn, nil
		}
		if !retryableConnectError(err) {
			return nil, err
		}

		delay := connectRetryDelay(policy, attempts-1)
		elapsed := time.Since(startedAt)
		if elapsed >= policy.budget || delay > policy.budget-elapsed {
			logShim(
				"connect retry exhausted service=%s endpoint=%s elapsed=%s attempts=%d last_error=%v",
				service,
				endpoint,
				elapsed,
				attempts,
				err,
			)
			return nil, fmt.Errorf("connect %s at %s after %d attempts in %s: %w", service, endpoint, attempts, elapsed, err)
		}

		if sleepErr := sleep(ctx, delay); sleepErr != nil {
			return nil, sleepErr
		}
	}
}

func retryableConnectError(err error) bool {
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	return errors.Is(err, os.ErrNotExist) ||
		errors.Is(err, syscall.ENOENT) ||
		errors.Is(err, syscall.ECONNREFUSED)
}

func connectRetryDelay(policy connectRetryPolicy, retry int) time.Duration {
	delay := policy.initialDelay
	for i := 0; i < retry && delay < policy.maxDelay; i++ {
		delay *= 2
		if delay > policy.maxDelay {
			delay = policy.maxDelay
		}
	}
	if delay <= 0 || policy.jitterPercent <= 0 {
		return delay
	}

	jitterRange := policy.jitterPercent*2 + 1
	offset := int((time.Now().UnixNano() + int64(retry*7919)) % int64(jitterRange))
	if offset < 0 {
		offset = -offset
	}
	percent := 100 - policy.jitterPercent + offset
	return delay * time.Duration(percent) / 100
}

func sleepForConnectRetry(ctx context.Context, delay time.Duration) error {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func dialSbxManager() (*grpc.ClientConn, error) {
	return grpc.NewClient(
		"unix://"+sbxMgrSocket,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, addr string) (net.Conn, error) {
			return dialWithConnectRetry(
				ctx,
				"sandbox-manager",
				sbxMgrSocket,
				defaultConnectRetryPolicy,
				func(ctx context.Context) (net.Conn, error) {
					dialCtx, cancel := context.WithTimeout(ctx, sbxMgrConnectTimeout)
					defer cancel()
					var dialer net.Dialer
					return dialer.DialContext(dialCtx, "unix", sbxMgrSocket)
				},
				sleepForConnectRetry,
			)
		}),
		grpc.WithUnaryInterceptor(traceparentInjectingUnaryInterceptor),
	)
}

func processAlive(pid int) bool {
	_, err := os.Stat(fmt.Sprintf("/proc/%d/stat", pid))
	return err == nil
}

func openFIFO(path string) (*os.File, error) {
	f, err := os.OpenFile(path, os.O_WRONLY, 0)
	if err != nil {
		return nil, err
	}
	return f, nil
}

func closeFIFOs(t *task) {
	if t.stdout != nil {
		t.stdout.Close()
		t.stdout = nil
	}
	if t.stderr != nil {
		t.stderr.Close()
		t.stderr = nil
	}
}

func closeExecFIFOs(ep *execProcess) {
	if ep.stdout != nil {
		ep.stdout.Close()
		ep.stdout = nil
	}
	if ep.stderr != nil {
		ep.stderr.Close()
		ep.stderr = nil
	}
}

// refuseMaterializedStoppedLocked refuses an operation that would reach the
// sandbox through a pod whose sandbox was materialized stopped (see
// markMaterializedStopped). Must be called with s.mu held.
func (s *spaceTaskService) refuseMaterializedStoppedLocked(op string) error {
	for _, t := range s.tasks {
		if t.materializedStopped {
			return fmt.Errorf("%w: %s refused: sandbox %s was materialized stopped and runs no VM in this pod",
				errdefs.ErrFailedPrecondition, op, t.sandboxID)
		}
	}
	return nil
}

// findSandboxIDLocked returns the sandbox ID from the pod sandbox task.
// Must be called with s.mu held.
func (s *spaceTaskService) findSandboxIDLocked() string {
	for _, t := range s.tasks {
		if t.sandboxID != "" {
			return t.sandboxID
		}
	}
	return ""
}

func spacedProcessExitCode(exit *operationspb.ProcessExit) uint32 {
	if exit == nil {
		return 255
	}
	switch outcome := exit.Outcome.(type) {
	case *operationspb.ProcessExit_Exited:
		if outcome.Exited.ExitCode < 0 {
			return 255
		}
		return uint32(outcome.Exited.ExitCode)
	case *operationspb.ProcessExit_Signaled:
		return spacedSignalExitCode(outcome.Signaled.Signal, 255)
	case *operationspb.ProcessExit_TimedOut:
		return spacedSignalExitCode(outcome.TimedOut.Signal, 124)
	default:
		return 255
	}
}

func spacedSignalExitCode(signal *int32, fallback uint32) uint32 {
	if signal == nil || *signal <= 0 {
		return fallback
	}
	return uint32(128 + *signal)
}

// runExec forwards a containerd exec through the spaced process stream.
func (s *spaceTaskService) runExec(sandboxID string, ep *execProcess) {
	defer close(ep.done)
	logShim("runExec %s: starting arg_count=%d sandbox=%s", ep.id, len(ep.args), sandboxID)
	execStartedAt := time.Now()

	conn, err := dialSbxManager()
	if err != nil {
		logShim("runExec %s: connect to sbx-manager failed: %v", ep.id, err)
		emitShimStepError("exec", "dial_sbxmgr", "dial_sbxmgr", err)
		s.mu.Lock()
		ep.exitCode = 255
		ep.status = tasktypes.Status_STOPPED
		ep.exitedAt = time.Now()
		closeExecFIFOs(ep)
		s.mu.Unlock()
		return
	}
	defer conn.Close()

	stream, err := pb.NewSandboxManagerClient(conn).SpacedStartProcess(context.Background(), &pb.SpacedStartProcessRequest{
		SandboxId: sandboxID,
		Operation: &operationspb.StartRequest{Command: ep.args},
	})
	if err != nil {
		logShim("runExec %s: sbx-manager SpacedStartProcess failed: %v", ep.id, err)
		emitShimStepError("exec", "sbxmgr_spaced_start_process", "sbxmgr_spaced_start_process", err)
		s.mu.Lock()
		ep.exitCode = 255
		if ep.stderr != nil {
			fmt.Fprintf(ep.stderr, "exec failed: %v\n", err)
		}
		ep.status = tasktypes.Status_STOPPED
		ep.exitedAt = time.Now()
		closeExecFIFOs(ep)
		s.mu.Unlock()
		return
	}

	exitCode := uint32(255)
	var streamErr error
	for {
		event, recvErr := stream.Recv()
		if errors.Is(recvErr, io.EOF) {
			streamErr = errors.New("spaced process stream ended before an exit event")
			break
		}
		if recvErr != nil {
			streamErr = recvErr
			break
		}
		if output := event.GetStdout(); output != nil {
			s.mu.Lock()
			if ep.stdout != nil {
				_, _ = ep.stdout.Write(output.Data)
			}
			s.mu.Unlock()
		}
		if output := event.GetStderr(); output != nil {
			s.mu.Lock()
			if ep.stderr != nil {
				_, _ = ep.stderr.Write(output.Data)
			}
			s.mu.Unlock()
		}
		if exit := event.GetExit(); exit != nil {
			exitCode = spacedProcessExitCode(exit)
			break
		}
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if streamErr != nil {
		logShim("runExec %s: sbx-manager process stream failed: %v", ep.id, streamErr)
		emitShimStepError("exec", "sbxmgr_spaced_process_stream", "sbxmgr_spaced_process_stream", streamErr)
		ep.exitCode = 255
		if ep.stderr != nil {
			fmt.Fprintf(ep.stderr, "exec failed: %v\n", streamErr)
		}
	} else {
		logShim("runExec %s: exit_code=%d", ep.id, exitCode)
		emitShimOperationLatency("exec", execStartedAt, shimMetricResultSuccess)
		ep.exitCode = exitCode
	}

	ep.status = tasktypes.Status_STOPPED
	ep.exitedAt = time.Now()
	closeExecFIFOs(ep)
}

func logShim(f string, a ...any) {
	fmt.Fprintf(os.Stderr, "[space-shim] "+f+"\n", a...)
}

type ociProcess struct {
	Args []string `json:"args"`
	Env  []string `json:"env,omitempty"`
}

type ociSpec struct {
	Annotations map[string]string `json:"annotations,omitempty"`
	Process     *ociProcess       `json:"process,omitempty"`
	Linux       *ociLinux         `json:"linux,omitempty"`
}

type ociLinux struct {
	CgroupsPath string             `json:"cgroupsPath,omitempty"`
	Namespaces  []ociNamespace     `json:"namespaces,omitempty"`
	Resources   *ociLinuxResources `json:"resources,omitempty"`
}

type ociLinuxResources struct {
	CPU    *ociLinuxCPU    `json:"cpu,omitempty"`
	Memory *ociLinuxMemory `json:"memory,omitempty"`
}

type ociLinuxCPU struct {
	Quota  *int64  `json:"quota,omitempty"`
	Period *uint64 `json:"period,omitempty"`
}

type ociLinuxMemory struct {
	Limit *int64 `json:"limit,omitempty"`
}

type ociNamespace struct {
	Type string `json:"type"`
	Path string `json:"path,omitempty"`
}

type autoLifecyclePolicyJSON struct {
	Wake          autoLifecycleWakePolicyJSON           `json:"wake"`
	ConditionSets map[string]autoLifecycleConditionJSON `json:"condition_sets"`
	Stages        []autoLifecycleStageJSON              `json:"stages"`
}

type autoLifecycleWakePolicyJSON struct {
	On []string `json:"on"`
}

type autoLifecycleConditionJSON struct {
	Kind                  string `json:"kind"`
	ActivitySource        string `json:"activity_source"`
	MaxGuestIdleExtension string `json:"max_guest_idle_extension"`
}

type autoLifecycleStageJSON struct {
	ConditionSet string `json:"condition_set"`
	At           string `json:"at"`
	Action       string `json:"action"`
}

type networkPolicyJSON struct {
	Version                   *string                 `json:"version"`
	Egress                    *egressPolicyJSON       `json:"egress"`
	TLSInterception           json.RawMessage         `json:"tls_interception"`
	TLSInterceptionExemptions []egressDestinationJSON `json:"tls_interception_exemptions"`
	NetworkCredentialRules    json.RawMessage         `json:"network_credential_rules"`
}

type sandboxNetworkPolicyConfig struct {
	Policy     *netpb.NetworkPolicyV1
	Generation uint64
	Authority  netpb.PolicyAuthority
}

type egressPolicyJSON struct {
	DefaultAction string                  `json:"default_action"`
	Allow         []egressDestinationJSON `json:"allow"`
	Deny          []egressDestinationJSON `json:"deny"`
	ForwardRules  json.RawMessage         `json:"forward_rules"`
}

type egressDestinationJSON struct {
	IP             string `json:"ip"`
	CIDR           string `json:"cidr"`
	Domain         string `json:"domain"`
	WildcardDomain string `json:"wildcard_domain"`
	// "443,60000-65535"; absent admits every port. On the wire so does an
	// empty list, so the shim refuses null and "" and the manager checks bounds.
	Ports json.RawMessage `json:"ports"`
}

// networkNamespace returns the network namespace path from the OCI spec, if set.
func (s *ociSpec) networkNamespace() string {
	if s.Linux == nil {
		return ""
	}
	for _, ns := range s.Linux.Namespaces {
		if ns.Type == "network" && ns.Path != "" {
			return ns.Path
		}
	}
	return ""
}

func (s *ociSpec) sandboxTemplate() string {
	if value, ok := s.Annotations["space.pplx.net/template"]; ok && value != "" {
		return value
	}
	return defaultTemplate
}

func (s *ociSpec) sandboxContentHash() *string {
	if value, ok := s.Annotations["space.pplx.net/content-hash"]; ok && value != "" {
		return ptr(value)
	}
	return nil
}

func (s *ociSpec) sandboxCheckpoint() *string {
	value := strings.TrimSpace(s.Annotations[sandboxCheckpointAnnotation])
	if value == "" {
		return nil
	}
	return ptr(value)
}

func (s *ociSpec) sandboxSuspendRestoreStorageURI() *string {
	value := strings.TrimSpace(s.Annotations[sandboxSuspendRestoreStorageURIAnnotation])
	if value == "" {
		return nil
	}
	return ptr(value)
}

func (s *ociSpec) sandboxStoppedMaterializationArtifactID() string {
	return strings.TrimSpace(s.Annotations[sandboxStoppedMaterializationArtifactID])
}

// stoppedMaterializationCheckpoint is the checkpoint annotation of a pod that
// re-places an evacuated stopped sandbox. A shim that predates it forwards the
// value to sbx-manager unchanged, and sbx-manager neither restores from nor
// boots on a checkpoint it doesn't know, so an old shim fails closed.
const stoppedMaterializationCheckpoint = "stopped-materialization"

// suspendColdBootCheckpoint is the checkpoint annotation of an ordinary
// suspended restore that cold-boots the checkpoint's disk under an explicit
// target environment without restoring VM memory. An older shim forwards it
// unchanged, and an older sbx-manager only resumes memory for "suspend", so it
// refuses this checkpoint instead of silently resuming memory.
const suspendColdBootCheckpoint = "suspend-cold-boot"

func (s *ociSpec) sandboxRestoreTargetEnvironment() *string {
	value := strings.TrimSpace(s.Annotations[sandboxRestoreTargetEnvironmentAnnotation])
	if value == "" {
		return nil
	}
	return ptr(value)
}

func coldBootTargetWithoutCheckpoint() error {
	return status.Errorf(
		codes.InvalidArgument,
		"%s requires %s=%s",
		sandboxRestoreTargetEnvironmentAnnotation,
		sandboxCheckpointAnnotation,
		suspendColdBootCheckpoint,
	)
}

func applyColdBootRestoreRequest(
	request *pb.StartRequest,
	targetEnv *string,
	stoppedMaterializationArtifactID string,
) error {
	isColdBoot := request.Checkpoint != nil && *request.Checkpoint == suspendColdBootCheckpoint
	if !isColdBoot {
		if targetEnv != nil {
			return coldBootTargetWithoutCheckpoint()
		}
		return nil
	}
	if stoppedMaterializationArtifactID != "" {
		return status.Errorf(
			codes.InvalidArgument,
			"%s conflicts with %s",
			suspendColdBootCheckpoint,
			sandboxStoppedMaterializationArtifactID,
		)
	}
	if targetEnv == nil {
		return status.Errorf(
			codes.InvalidArgument,
			"%s requires %s",
			suspendColdBootCheckpoint,
			sandboxRestoreTargetEnvironmentAnnotation,
		)
	}
	// The cold boot belongs to exactly one activation attempt, the one the
	// pod's route identity names. sbx-manager checks it, and parses the target
	// reference, too; refusing here keeps a malformed pod from reaching it.
	if request.GetRouteIdentity().GetActivationAttemptId() == "" {
		return status.Errorf(
			codes.InvalidArgument,
			"%s requires %s",
			suspendColdBootCheckpoint,
			sandboxActivationAttemptIDAnnotation,
		)
	}
	request.ColdBootTargetEnvironment = targetEnv
	request.Blocking = true
	return nil
}

// markMaterializedStopped makes t the task of a pod whose sandbox was
// materialized stopped, or upgraded to a stopped target: no VM, so the task
// stands in on the shim's own pid,
// and detached, so Kill and Delete never ask sbx-manager to release, suspend or
// delete the sandbox the next start boots from. Unlike an ordinarily stopped
// sandbox's task, this one is still running, so containerd would let an exec
// through; refuseMaterializedStoppedLocked turns those away before they reach
// sbx-manager, where an exec counts as guest activity and a wake-on-access
// policy would cold-start the sandbox.
func markMaterializedStopped(t *task, sandboxID, podIP, netnsPath string) {
	t.sandboxID = sandboxID
	t.sandboxDetached = true
	t.materializedStopped = true
	t.pid = os.Getpid()
	t.podIP = podIP
	t.netnsPath = netnsPath
}

// stoppedMaterializationRequest turns a stopped re-placement pod's Start into
// the materialization sbx-manager expects: the exact disk artifact by URI and
// id, the suspend checkpoint, the stopped target, and no network namespace,
// since nothing launches.
func stoppedMaterializationRequest(request *pb.StartRequest, artifactID string) error {
	if request.SuspendRestoreStorageUri == nil {
		return status.Errorf(codes.InvalidArgument, "%s requires %s", stoppedMaterializationCheckpoint, sandboxSuspendRestoreStorageURIAnnotation)
	}
	if artifactID == "" {
		return status.Errorf(codes.InvalidArgument, "%s requires %s", stoppedMaterializationCheckpoint, sandboxStoppedMaterializationArtifactID)
	}
	request.Checkpoint = ptr("suspend")
	request.TargetState = pb.WakeTargetState_WAKE_TARGET_STATE_STOPPED
	request.ExpectedLocalArtifactId = ptr(artifactID)
	request.NetnsPath = nil
	request.SuspendRestoreSourceNode = nil
	return nil
}

func (s *ociSpec) sandboxSuspendRestoreSourceNode() *string {
	value := strings.TrimSpace(s.Annotations[sandboxSuspendRestoreSourceNodeAnnotation])
	if value == "" {
		return nil
	}
	return ptr(value)
}

func (s *ociSpec) sandboxArtifactRestoreAsNew() (*pb.RestoreArtifactAsNewContext, error) {
	value := strings.TrimSpace(s.Annotations[sandboxArtifactRestoreAsNewAnnotation])
	if value == "" {
		return nil, nil
	}
	var context struct {
		SourceSandboxID    string `json:"sourceSandboxId"`
		ArtifactSnapshotID string `json:"artifactSnapshotId"`
		TargetOwner        string `json:"targetOwner"`
	}
	if err := json.Unmarshal([]byte(value), &context); err != nil {
		return nil, err
	}
	if _, err := uuid.Parse(context.SourceSandboxID); err != nil {
		return nil, fmt.Errorf("sourceSandboxId must be a UUID: %w", err)
	}
	if _, err := uuid.Parse(context.ArtifactSnapshotID); err != nil {
		return nil, fmt.Errorf("artifactSnapshotId must be a UUID: %w", err)
	}
	if strings.TrimSpace(context.TargetOwner) == "" {
		return nil, fmt.Errorf("targetOwner must not be empty")
	}
	volumeEncryption, err := s.sandboxVolumeEncryption()
	if err != nil {
		return nil, err
	}
	return &pb.RestoreArtifactAsNewContext{
		SourceSandboxId:    context.SourceSandboxID,
		ArtifactSnapshotId: context.ArtifactSnapshotID,
		TargetOwner:        context.TargetOwner,
		ArtifactKind:       pb.ArtifactKind_ARTIFACT_KIND_DISK,
		VolumeEncryption:   volumeEncryption,
	}, nil
}

func (s *ociSpec) sandboxStartIntent() (*string, *pb.RestoreArtifactAsNewContext, bool, error) {
	checkpoint := s.sandboxCheckpoint()
	artifactRestoreAsNew, err := s.sandboxArtifactRestoreAsNew()
	if err != nil {
		return nil, nil, false, err
	}
	if checkpoint != nil && artifactRestoreAsNew != nil {
		return nil, nil, false, fmt.Errorf("%s cannot be combined with %s", sandboxCheckpointAnnotation, sandboxArtifactRestoreAsNewAnnotation)
	}
	return checkpoint, artifactRestoreAsNew, checkpoint != nil || artifactRestoreAsNew != nil, nil
}

func sandboxRestoreModeForLog(checkpoint *string, artifactRestoreAsNew *pb.RestoreArtifactAsNewContext) string {
	if checkpoint != nil {
		return *checkpoint
	}
	if artifactRestoreAsNew != nil {
		return "artifact_" + strings.ToLower(strings.TrimPrefix(artifactRestoreAsNew.ArtifactKind.String(), "ARTIFACT_KIND_"))
	}
	return "unknown"
}

func (s *ociSpec) sandboxExecutionGeneration() (*int64, error) {
	raw := strings.TrimSpace(s.Annotations[sandboxExecutionGenerationAnnotation])
	if raw == "" {
		return nil, nil
	}
	generation, err := strconv.ParseInt(raw, 10, 64)
	if err != nil {
		return nil, fmt.Errorf("%s must be an int64: %w", sandboxExecutionGenerationAnnotation, err)
	}
	if generation <= 0 {
		return nil, fmt.Errorf("%s must be positive", sandboxExecutionGenerationAnnotation)
	}
	return ptr(generation), nil
}

func (s *ociSpec) sandboxRouteGeneration(executionGeneration *int64) (*uint64, error) {
	raw := strings.TrimSpace(s.Annotations[sandboxRouteGenerationAnnotation])
	if raw == "" {
		if executionGeneration == nil {
			generation := uint64(1)
			return &generation, nil
		}
		generation := uint64(*executionGeneration)
		return &generation, nil
	}
	generation, err := strconv.ParseUint(raw, 10, 64)
	if err != nil {
		return nil, fmt.Errorf("%s must be a uint64: %w", sandboxRouteGenerationAnnotation, err)
	}
	if generation == 0 {
		return nil, fmt.Errorf("%s must be positive", sandboxRouteGenerationAnnotation)
	}
	if generation > maxRouteGeneration {
		return nil, fmt.Errorf("%s must fit in int64", sandboxRouteGenerationAnnotation)
	}
	return ptr(generation), nil
}

func currentNodeID() *string {
	value := strings.TrimSpace(os.Getenv("SPACE_NODE_ID"))
	if value == "" {
		return nil
	}
	if parsed, err := uuid.Parse(value); err == nil {
		return ptr(parsed.String())
	}
	nodeID := uuid.NewSHA1(spaceK8sNodeIDNamespace, []byte(value+"\x00worker")).String()
	return ptr(nodeID)
}

func routeIdentity(
	routeGeneration *uint64,
	currentNodeID *string,
	executionGeneration *int64,
	podUID *string,
	activationAttemptID *string,
) *gatewaypb.SpaceApiRouteIdentity {
	if routeGeneration == nil && currentNodeID == nil && executionGeneration == nil && podUID == nil && activationAttemptID == nil {
		return nil
	}
	return &gatewaypb.SpaceApiRouteIdentity{
		RouteGeneration:     routeGeneration,
		CurrentNodeId:       currentNodeID,
		ExecutionGeneration: executionGeneration,
		PodUid:              podUID,
		ActivationAttemptId: activationAttemptID,
		SubstrateKind:       gatewaypb.SandboxSubstrateKind_SANDBOX_SUBSTRATE_KIND_KUBERNETES,
	}
}

func (s *ociSpec) sandboxActivationAttemptID() (*string, error) {
	value := strings.TrimSpace(s.Annotations[sandboxActivationAttemptIDAnnotation])
	if value == "" {
		return nil, nil
	}
	parsed, err := uuid.Parse(value)
	if err != nil {
		return nil, fmt.Errorf("%s must be a UUID: %w", sandboxActivationAttemptIDAnnotation, err)
	}
	return ptr(parsed.String()), nil
}

func (s *ociSpec) sandboxPodUID() *string {
	for _, annotation := range []string{
		sandboxPodUIDAnnotation,
		kubernetesPodUIDAnnotation,
		kubernetesCriSandboxUIDAnnotation,
	} {
		if value := strings.TrimSpace(s.Annotations[annotation]); value != "" {
			return ptr(value)
		}
	}
	return nil
}

// kubeletPodUID is the UID kubelet gave the pod, or nil outside Kubernetes.
// Unlike sandboxPodUID it never reads space.pplx.net/pod-uid: the control
// plane writes that annotation, so a replacement pod could carry an earlier
// pod's value, while kubelet's UID is the pod's own and new for every pod.
// The pod UID and CRI sandbox UID annotations both carry it; a pod whose two
// disagree names no pod for certain, and is refused.
func (s *ociSpec) kubeletPodUID() (*string, error) {
	pod := strings.TrimSpace(s.Annotations[kubernetesPodUIDAnnotation])
	cri := strings.TrimSpace(s.Annotations[kubernetesCriSandboxUIDAnnotation])
	switch {
	case pod != "" && cri != "" && pod != cri:
		return nil, fmt.Errorf("%s %q and %s %q name different pods", kubernetesPodUIDAnnotation, pod, kubernetesCriSandboxUIDAnnotation, cri)
	case pod != "":
		return ptr(pod), nil
	case cri != "":
		return ptr(cri), nil
	}
	return nil, nil
}

func (s *ociSpec) sandboxOwner() (string, error) {
	value := strings.TrimSpace(s.Annotations[sandboxOwnerAnnotation])
	if value == "" {
		value = strings.TrimSpace(s.Annotations[sandboxUserAnnotation])
	}
	if value == "" {
		return "", fmt.Errorf("%s or %s is required", sandboxOwnerAnnotation, sandboxUserAnnotation)
	}
	return value, nil
}

func (s *ociSpec) sandboxRootfsSizeMb() (*uint32, error) {
	value, ok := s.Annotations[sandboxDiskMibAnnotation]
	value = strings.TrimSpace(value)
	if !ok || value == "" {
		return nil, nil
	}

	parsed, err := strconv.ParseUint(value, 10, 32)
	if err != nil {
		return nil, fmt.Errorf("%s must be a positive uint32: %w", sandboxDiskMibAnnotation, err)
	}
	if parsed == 0 {
		return nil, fmt.Errorf("%s must be positive", sandboxDiskMibAnnotation)
	}

	return ptr(uint32(parsed)), nil
}

func sandboxCreateBootMode(rootfsSizeMb *uint32) pb.BootMode {
	if rootfsSizeMb != nil {
		return pb.BootMode_BOOT_MODE_COLD
	}
	return pb.BootMode_BOOT_MODE_UNSPECIFIED
}

// sandboxRequiredEnvironment is the environment a cold create must boot a
// build of: the pod's environment annotation while its environment-required
// annotation is "true", which the control plane renders only with the
// environment placement gate on. In shadow the environment is recorded for
// the census alone and the create names none, so the worker boots what it
// would with the gate off. sbx-manager parses the reference.
func (s *ociSpec) sandboxRequiredEnvironment() (*string, error) {
	environment := strings.TrimSpace(s.Annotations[sandboxEnvironmentAnnotation])
	switch required := strings.TrimSpace(s.Annotations[sandboxEnvironmentRequiredAnnotation]); required {
	case "", "false":
		return nil, nil
	case "true":
		if environment == "" {
			return nil, fmt.Errorf("%s requires %s", sandboxEnvironmentRequiredAnnotation, sandboxEnvironmentAnnotation)
		}
		return &environment, nil
	default:
		return nil, fmt.Errorf("%s must be \"true\" or \"false\", not %q", sandboxEnvironmentRequiredAnnotation, required)
	}
}

// sandboxVolumeEncryption reads the BYOK immutable encrypted-volumes flag.
// Absent/empty means plaintext (every pod predating the annotation reads as
// plaintext); only exact "true"/"false" are accepted otherwise, so a
// malformed value fails the create instead of silently downgrading an
// encrypted sandbox to plaintext.
func (s *ociSpec) sandboxVolumeEncryption() (bool, error) {
	value := strings.TrimSpace(s.Annotations[sandboxVolumeEncryptionAnnotation])
	switch value {
	case "", "false":
		return false, nil
	case "true":
		return true, nil
	default:
		return false, fmt.Errorf("%s must be \"true\" or \"false\", got %q", sandboxVolumeEncryptionAnnotation, value)
	}
}

func (s *ociSpec) sandboxAutoLifecycle() (*pb.AutoLifecyclePolicy, error) {
	raw, ok := s.Annotations[sandboxAutoLifecycleAnnotation]
	if !ok || strings.TrimSpace(raw) == "" {
		return nil, nil
	}

	var decoded autoLifecyclePolicyJSON
	if err := json.Unmarshal([]byte(raw), &decoded); err != nil {
		return nil, fmt.Errorf("invalid JSON: %w", err)
	}

	policy := &pb.AutoLifecyclePolicy{
		Wake: &pb.AutoLifecycleWakePolicy{},
	}

	for _, source := range decoded.Wake.On {
		parsed, err := parseAutoLifecycleWakeSource(source)
		if err != nil {
			return nil, err
		}
		policy.Wake.On = append(policy.Wake.On, parsed)
	}

	for name, condition := range decoded.ConditionSets {
		parsed, err := parseAutoLifecycleCondition(name, condition)
		if err != nil {
			return nil, err
		}
		policy.ConditionSets = append(policy.ConditionSets, parsed)
	}

	for _, stage := range decoded.Stages {
		parsed, err := parseAutoLifecycleStage(stage)
		if err != nil {
			return nil, err
		}
		policy.Stages = append(policy.Stages, parsed)
	}

	return policy, nil
}

func (s *ociSpec) sandboxAutoLifecycleAuthority(hasPolicy bool) (netpb.PolicyAuthority, error) {
	return s.sandboxPolicyAuthority(sandboxAutoLifecycleAuthorityAnnotation, hasPolicy)
}

func (s *ociSpec) sandboxNetworkPolicy() (sandboxNetworkPolicyConfig, error) {
	raw, ok := s.Annotations[sandboxNetworkPolicyAnnotation]
	if !ok || strings.TrimSpace(raw) == "" {
		return sandboxNetworkPolicyConfig{}, nil
	}

	policy, err := parseNetworkPolicyJSON(raw)
	if err != nil {
		return sandboxNetworkPolicyConfig{}, err
	}
	generation, err := s.sandboxNetworkPolicyGeneration()
	if err != nil {
		return sandboxNetworkPolicyConfig{}, err
	}
	authority, err := s.sandboxPolicyAuthority(sandboxNetworkPolicyAuthorityAnnotation, true)
	if err != nil {
		return sandboxNetworkPolicyConfig{}, err
	}
	return sandboxNetworkPolicyConfig{
		Policy:     policy,
		Generation: generation,
		Authority:  authority,
	}, nil
}

func (s *ociSpec) sandboxNetworkPolicyGeneration() (uint64, error) {
	raw, ok := s.Annotations[sandboxNetworkPolicyGenerationAnnotation]
	raw = strings.TrimSpace(raw)
	if !ok || raw == "" {
		return 0, fmt.Errorf("%s is required when %s is set", sandboxNetworkPolicyGenerationAnnotation, sandboxNetworkPolicyAnnotation)
	}
	generation, err := strconv.ParseUint(raw, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("%s must be a uint64: %w", sandboxNetworkPolicyGenerationAnnotation, err)
	}
	return generation, nil
}

func (s *ociSpec) sandboxPolicyAuthority(annotation string, defaultToCluster bool) (netpb.PolicyAuthority, error) {
	raw := strings.TrimSpace(s.Annotations[annotation])
	if raw == "" {
		if defaultToCluster {
			return netpb.PolicyAuthority_POLICY_AUTHORITY_CLUSTER, nil
		}
		return netpb.PolicyAuthority_POLICY_AUTHORITY_UNSPECIFIED, nil
	}
	switch strings.ToLower(raw) {
	case "cluster":
		return netpb.PolicyAuthority_POLICY_AUTHORITY_CLUSTER, nil
	case "local":
		return netpb.PolicyAuthority_POLICY_AUTHORITY_LOCAL, nil
	default:
		return netpb.PolicyAuthority_POLICY_AUTHORITY_UNSPECIFIED, fmt.Errorf("%s must be cluster or local", annotation)
	}
}

// The manager stores the converted policy at the annotation's generation, so
// reject fields the shim cannot represent instead of dropping them.
func parseNetworkPolicyJSON(raw string) (*netpb.NetworkPolicyV1, error) {
	var decoded networkPolicyJSON
	decoder := json.NewDecoder(strings.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&decoded); err != nil {
		return nil, fmt.Errorf("invalid JSON: %w", err)
	}
	if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return nil, errors.New("invalid JSON: trailing content after the policy object")
	}
	version := "v1"
	if decoded.Version != nil {
		version = *decoded.Version
	}
	if version != "v1" {
		return nil, fmt.Errorf("unsupported network policy version %q", version)
	}
	if decoded.Egress == nil {
		return nil, fmt.Errorf("network policy egress is required")
	}
	// Unspecified means Off and preserves the pre-field protobuf encoding.
	tlsInterception := netpb.TlsInterception_TLS_INTERCEPTION_UNSPECIFIED
	if len(decoded.TLSInterception) != 0 {
		var mode string
		if err := json.Unmarshal(decoded.TLSInterception, &mode); err != nil {
			return nil, fmt.Errorf("invalid network policy tls_interception: %w", err)
		}
		switch mode {
		case "off":
		case "on":
			tlsInterception = netpb.TlsInterception_TLS_INTERCEPTION_ON
		default:
			return nil, fmt.Errorf("unsupported network policy tls_interception %q", mode)
		}
	}
	action, err := parseEgressDefaultAction(decoded.Egress.DefaultAction)
	if err != nil {
		return nil, err
	}
	allow, err := parseEgressDestinations(decoded.Egress.Allow, "egress allow")
	if err != nil {
		return nil, err
	}
	deny, err := parseEgressDestinations(decoded.Egress.Deny, "egress deny")
	if err != nil {
		return nil, err
	}
	exemptions, err := parseEgressDestinations(decoded.TLSInterceptionExemptions, "tls_interception_exemptions")
	if err != nil {
		return nil, err
	}
	credentialRules, err := parseNetworkCredentialRules(decoded.NetworkCredentialRules)
	if err != nil {
		return nil, fmt.Errorf("network policy network_credential_rules: %w", err)
	}
	forwardRules, err := parseEgressForwardRules(decoded.Egress.ForwardRules)
	if err != nil {
		return nil, fmt.Errorf("network policy egress.forward_rules: %w", err)
	}
	return &netpb.NetworkPolicyV1{
		Version:                   netpb.NetworkPolicyVersion_NETWORK_POLICY_VERSION_V1,
		EgressDefaultAction:       action,
		Allow:                     allow,
		Deny:                      deny,
		TlsInterception:           tlsInterception,
		TlsInterceptionExemptions: exemptions,
		NetworkCredentialRules:    credentialRules,
		EgressForwardRules:        forwardRules,
	}, nil
}

// Like credential rules, the manager owns semantic validation of forward
// rules. Preserve every rule here, rejecting fields or shapes the shim cannot
// represent instead of dropping them.
func parseEgressForwardRules(raw json.RawMessage) ([]*netpb.EgressForwardRuleV1, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	var decoded []*struct {
		RuleID                   string                                `json:"rule_id"`
		Destination              *netpb.NetworkCredentialDestinationV1 `json:"destination"`
		Target                   *netpb.EgressForwardTargetV1          `json:"target"`
		CredentialHeaderBindings []*netpb.CredentialHeaderBindingV1    `json:"credential_header_bindings"`
	}
	decoder := json.NewDecoder(strings.NewReader(string(raw)))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&decoded); err != nil {
		return nil, err
	}
	if decoded == nil {
		return nil, errors.New("expected an array")
	}
	rules := make([]*netpb.EgressForwardRuleV1, 0, len(decoded))
	for index, rule := range decoded {
		if rule == nil || rule.Destination == nil || rule.Target == nil {
			return nil, fmt.Errorf("rule %d requires a destination and a target", index)
		}
		for _, binding := range rule.CredentialHeaderBindings {
			if binding == nil {
				return nil, fmt.Errorf("rule %d has a null binding", index)
			}
			if _, err := uuid.Parse(binding.CredentialReferenceId); err != nil {
				return nil, fmt.Errorf("rule %d has an invalid credential reference", index)
			}
		}
		rules = append(rules, &netpb.EgressForwardRuleV1{
			RuleId:                   rule.RuleID,
			Destination:              rule.Destination,
			Target:                   rule.Target,
			CredentialHeaderBindings: rule.CredentialHeaderBindings,
		})
	}
	return rules, nil
}

// The manager owns semantic policy validation. Preserve all credential intent
// here, rejecting fields or methods the shim cannot represent instead of dropping them.
func parseNetworkCredentialRules(raw json.RawMessage) ([]*netpb.NetworkCredentialRuleV1, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	var decoded []*struct {
		RuleID                   string                                `json:"rule_id"`
		Destination              *netpb.NetworkCredentialDestinationV1 `json:"destination"`
		CredentialHeaderBindings []*netpb.CredentialHeaderBindingV1    `json:"credential_header_bindings"`
		SupportedHTTPMethods     []string                              `json:"supported_http_methods"`
	}
	decoder := json.NewDecoder(strings.NewReader(string(raw)))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&decoded); err != nil {
		return nil, err
	}
	if decoded == nil {
		return nil, errors.New("expected an array")
	}
	rules := make([]*netpb.NetworkCredentialRuleV1, 0, len(decoded))
	for index, rule := range decoded {
		if rule == nil || rule.Destination == nil || len(rule.CredentialHeaderBindings) == 0 || len(rule.SupportedHTTPMethods) == 0 {
			return nil, fmt.Errorf("rule %d requires a destination, bindings and methods", index)
		}
		for _, binding := range rule.CredentialHeaderBindings {
			if binding == nil {
				return nil, fmt.Errorf("rule %d has a null binding", index)
			}
			if _, err := uuid.Parse(binding.CredentialReferenceId); err != nil {
				return nil, fmt.Errorf("rule %d has an invalid credential reference", index)
			}
		}
		methods := make([]netpb.NetworkCredentialHttpMethodV1, 0, len(rule.SupportedHTTPMethods))
		for _, method := range rule.SupportedHTTPMethods {
			switch method {
			case "GET":
				methods = append(methods, netpb.NetworkCredentialHttpMethodV1_NETWORK_CREDENTIAL_HTTP_METHOD_V1_GET)
			case "POST":
				methods = append(methods, netpb.NetworkCredentialHttpMethodV1_NETWORK_CREDENTIAL_HTTP_METHOD_V1_POST)
			case "HEAD":
				methods = append(methods, netpb.NetworkCredentialHttpMethodV1_NETWORK_CREDENTIAL_HTTP_METHOD_V1_HEAD)
			default:
				return nil, fmt.Errorf("rule %d has an unsupported HTTP method", index)
			}
		}
		rules = append(rules, &netpb.NetworkCredentialRuleV1{
			RuleId:                   rule.RuleID,
			Destination:              rule.Destination,
			CredentialHeaderBindings: rule.CredentialHeaderBindings,
			SupportedHttpMethods:     methods,
		})
	}
	return rules, nil
}

func parseEgressDefaultAction(raw string) (netpb.EgressDefaultAction, error) {
	switch strings.TrimSpace(strings.ToLower(raw)) {
	case "allow":
		return netpb.EgressDefaultAction_EGRESS_DEFAULT_ACTION_ALLOW, nil
	case "deny":
		return netpb.EgressDefaultAction_EGRESS_DEFAULT_ACTION_DENY, nil
	default:
		return netpb.EgressDefaultAction_EGRESS_DEFAULT_ACTION_UNSPECIFIED, fmt.Errorf("unsupported network policy egress default_action %q", raw)
	}
}

func parseEgressDestinations(raw []egressDestinationJSON, field string) ([]*netpb.EgressDestinationV1, error) {
	out := make([]*netpb.EgressDestinationV1, 0, len(raw))
	for index, destination := range raw {
		parsed, err := parseEgressDestination(destination)
		if err == nil && destination.Ports != nil {
			err = fmt.Errorf("ports are only supported on allow entries")
			if field == "egress allow" {
				parsed.Ports, err = parseEgressPorts(destination.Ports)
			}
		}
		if err != nil {
			return nil, fmt.Errorf("network policy %s[%d]: %w", field, index, err)
		}
		out = append(out, parsed)
	}
	return out, nil
}

func parseEgressPorts(raw json.RawMessage) ([]*netpb.Port, error) {
	var list string
	if err := json.Unmarshal(raw, &list); err != nil || list == "" {
		return nil, fmt.Errorf("ports must be a string like \"443,60000-65535\"")
	}
	var ports []*netpb.Port
	for _, item := range strings.Split(list, ",") {
		lower, upper, isRange := strings.Cut(item, "-")
		low, lowErr := strconv.ParseUint(strings.TrimSpace(lower), 10, 32)
		high, highErr := strconv.ParseUint(strings.TrimSpace(upper), 10, 32)
		switch {
		case lowErr != nil || (isRange && highErr != nil):
			return nil, fmt.Errorf("invalid port %q", item)
		case isRange:
			ports = append(ports, &netpb.Port{Value: &netpb.Port_Range{Range: &netpb.PortRange{Lower: uint32(low), Upper: uint32(high)}}})
		default:
			ports = append(ports, &netpb.Port{Value: &netpb.Port_Port{Port: uint32(low)}})
		}
	}
	return ports, nil
}

func parseEgressDestination(destination egressDestinationJSON) (*netpb.EgressDestinationV1, error) {
	values := []string{
		strings.TrimSpace(destination.IP),
		strings.TrimSpace(destination.CIDR),
		strings.TrimSpace(destination.Domain),
		strings.TrimSpace(destination.WildcardDomain),
	}
	count := 0
	for _, value := range values {
		if value != "" {
			count++
		}
	}
	if count != 1 {
		return nil, fmt.Errorf("exactly one of ip, cidr, domain, wildcard_domain is required")
	}
	switch {
	case values[0] != "":
		return &netpb.EgressDestinationV1{Destination: &netpb.EgressDestinationV1_Ip{Ip: values[0]}}, nil
	case values[1] != "":
		return &netpb.EgressDestinationV1{Destination: &netpb.EgressDestinationV1_Cidr{Cidr: values[1]}}, nil
	case values[2] != "":
		return &netpb.EgressDestinationV1{Destination: &netpb.EgressDestinationV1_Domain{Domain: values[2]}}, nil
	default:
		return &netpb.EgressDestinationV1{Destination: &netpb.EgressDestinationV1_WildcardDomain{WildcardDomain: values[3]}}, nil
	}
}

// traceparent returns the W3C context of the Rust operation that materialized
// the Pod. Containerd copies the annotation into the OCI spec so shim.create
// can join that trace after asynchronous scheduling.
func (s *ociSpec) traceparent() string {
	return s.Annotations["space.pplx.net/traceparent"]
}

// createSandbox assembles the initial manager request before the caller can Wake.
func (s *ociSpec) createSandbox(ctx context.Context, create func(context.Context, *pb.CreateRequest, ...grpc.CallOption) (*pb.CreateResponse, error), request *pb.CreateRequest, opts ...grpc.CallOption) (*pb.CreateResponse, error) {
	env, err := s.initialSandboxEnv()
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, "invalid cold-create environment metadata")
	}
	request.Env = env
	return callPastUnreadableSeal(ctx, func(ctx context.Context) (*pb.CreateResponse, error) {
		return create(ctx, request, opts...)
	})
}

// Only initial Create consumes this annotation. Restore retains the manager's
// environment, and warm adoption updates it through its existing explicit RPC.
func (s *ociSpec) initialSandboxEnv() (map[string]string, error) {
	// EnvMap's generated limits, plus one '=' and NUL per entry. Bound both
	// encoded input and decoded storage before the base64 decoder allocates.
	const maxWireBytes = envMaxTotalBytes + 2*envMaxEntries
	for key := range s.Annotations {
		if strings.HasPrefix(key, "space.pplx.net/process-env-") && key != "space.pplx.net/process-env-v1" {
			return nil, errors.New("unsupported environment metadata version")
		}
	}
	raw, present := s.Annotations["space.pplx.net/process-env-v1"]
	if !present {
		return s.sandboxEnv(), nil
	}
	if len(raw) > base64.StdEncoding.EncodedLen(maxWireBytes) || base64.StdEncoding.DecodedLen(len(raw)) > maxWireBytes {
		return nil, errors.New("environment metadata exceeds EnvMap bounds")
	}
	wire, err := base64.StdEncoding.Strict().DecodeString(raw)
	if err != nil || !utf8.Valid(wire) || base64.StdEncoding.EncodeToString(wire) != raw {
		return nil, errors.New("invalid environment encoding")
	}
	env := map[string]string{}
	totalBytes := 0
	remaining := string(wire)
	for remaining != "" {
		entry, rest, terminated := strings.Cut(remaining, "\x00")
		if !terminated {
			return nil, errors.New("unterminated environment entry")
		}
		remaining = rest
		key, value, found := strings.Cut(entry, "=")
		if !found || key == "" {
			return nil, errors.New("invalid environment entry")
		}
		totalBytes += len(key) + len(value)
		if len(env) >= envMaxEntries || len(key) > envMaxKeyBytes || len(value) > envMaxValueBytes || totalBytes > envMaxTotalBytes {
			return nil, errors.New("environment exceeds EnvMap bounds")
		}
		if !validEnvKeyGrammar(key) {
			return nil, errors.New("invalid environment key")
		}
		if _, duplicate := env[key]; duplicate {
			return nil, errors.New("duplicate environment key")
		}
		env[key] = value
	}
	delete(env, "SPACE_INTERNAL_TOKEN")
	delete(env, "SPACE_INTERNAL_CONTROL_TOKEN")
	return env, nil
}

func (s *ociSpec) sandboxEnv() map[string]string {
	if s.Process == nil || len(s.Process.Env) == 0 {
		return nil
	}
	env := map[string]string{}
	for _, entry := range s.Process.Env {
		key, value, ok := strings.Cut(entry, "=")
		if ok && key != "" {
			env[key] = value
		}
	}
	if len(env) == 0 {
		return nil
	}
	return env
}

func (s *ociSpec) requestedSandboxID() *uuid.UUID {
	if rawID := strings.TrimSpace(s.Annotations[sandboxIDAnnotation]); rawID != "" {
		parsed, err := uuid.Parse(rawID)
		if err == nil {
			return &parsed
		}
	}

	name := s.Annotations["io.kubernetes.cri.sandbox-name"]
	const prefix = "space-sbx-"
	if !strings.HasPrefix(name, prefix) {
		return nil
	}

	rawHex := strings.TrimPrefix(name, prefix)
	if sandboxHex, _, ok := strings.Cut(rawHex, "-g"); ok {
		rawHex = sandboxHex
	}
	if len(rawHex) != 32 {
		return nil
	}

	raw, err := hex.DecodeString(rawHex)
	if err != nil {
		return nil
	}

	parsed, err := uuid.FromBytes(raw)
	if err != nil {
		return nil
	}

	return &parsed
}

// Omitted shape belongs to the template or captured snapshot, not the shim.
func (s *ociSpec) sandboxVCPU() (*uint32, error) {
	if value, err := s.positiveUint32Annotation(sandboxVCPUAnnotation); err != nil {
		return nil, err
	} else if value != nil {
		return value, nil
	}
	if s.Linux != nil && s.Linux.Resources != nil && s.Linux.Resources.CPU != nil &&
		s.Linux.Resources.CPU.Quota != nil && s.Linux.Resources.CPU.Period != nil &&
		*s.Linux.Resources.CPU.Quota > 0 && *s.Linux.Resources.CPU.Period > 0 {
		quota := uint64(*s.Linux.Resources.CPU.Quota)
		period := *s.Linux.Resources.CPU.Period
		rounded := (quota + period - 1) / period
		if rounded > 0 {
			return ptr(uint32(rounded)), nil
		}
	}
	return nil, nil
}

func (s *ociSpec) sandboxMemoryMiB() (*uint32, error) {
	if value, err := s.positiveUint32Annotation(sandboxMemoryMiBAnnotation); err != nil {
		return nil, err
	} else if value != nil {
		return value, nil
	}
	if s.Linux != nil && s.Linux.Resources != nil && s.Linux.Resources.Memory != nil &&
		s.Linux.Resources.Memory.Limit != nil && *s.Linux.Resources.Memory.Limit > 0 {
		limitBytes := uint64(*s.Linux.Resources.Memory.Limit)
		return ptr(uint32((limitBytes + 1024*1024 - 1) / (1024 * 1024))), nil
	}
	return nil, nil
}

func (s *ociSpec) positiveUint32Annotation(annotation string) (*uint32, error) {
	raw := strings.TrimSpace(s.Annotations[annotation])
	if raw == "" {
		return nil, nil
	}
	value, err := strconv.ParseUint(raw, 10, 32)
	if err != nil || value == 0 {
		return nil, fmt.Errorf("%s must be a positive uint32", annotation)
	}
	parsed := uint32(value)
	return &parsed, nil
}

func (s *ociSpec) positiveUint64Annotation(annotation string) (*uint64, error) {
	raw := strings.TrimSpace(s.Annotations[annotation])
	if raw == "" {
		return nil, nil
	}
	value, err := strconv.ParseUint(raw, 10, 64)
	if err != nil || value == 0 {
		return nil, fmt.Errorf("%s must be a positive uint64", annotation)
	}
	return ptr(value), nil
}

func parseAutoLifecycleWakeSource(raw string) (pb.AutoLifecycleWakeSource, error) {
	switch raw {
	case "access":
		return pb.AutoLifecycleWakeSource_AUTO_LIFECYCLE_WAKE_SOURCE_ACCESS, nil
	case "command":
		return pb.AutoLifecycleWakeSource_AUTO_LIFECYCLE_WAKE_SOURCE_COMMAND, nil
	default:
		return pb.AutoLifecycleWakeSource_AUTO_LIFECYCLE_WAKE_SOURCE_UNSPECIFIED, fmt.Errorf("unsupported auto lifecycle wake source %q", raw)
	}
}

func parseAutoLifecycleConditionSetID(raw string) (pb.AutoLifecycleConditionSetId, error) {
	switch strings.TrimSpace(raw) {
	case "access_idle":
		return pb.AutoLifecycleConditionSetId_AUTO_LIFECYCLE_CONDITION_SET_ID_ACCESS_IDLE, nil
	case "command_idle":
		return pb.AutoLifecycleConditionSetId_AUTO_LIFECYCLE_CONDITION_SET_ID_COMMAND_IDLE, nil
	case "guest_activity":
		return pb.AutoLifecycleConditionSetId_AUTO_LIFECYCLE_CONDITION_SET_ID_GUEST_ACTIVITY, nil
	case "":
		return pb.AutoLifecycleConditionSetId_AUTO_LIFECYCLE_CONDITION_SET_ID_UNSPECIFIED, fmt.Errorf("auto lifecycle condition set cannot be empty")
	default:
		return pb.AutoLifecycleConditionSetId_AUTO_LIFECYCLE_CONDITION_SET_ID_UNSPECIFIED, fmt.Errorf("unsupported auto lifecycle condition set %q", raw)
	}
}

func parseAutoLifecycleCondition(name string, condition autoLifecycleConditionJSON) (*pb.AutoLifecycleConditionSet, error) {
	id, err := parseAutoLifecycleConditionSetID(name)
	if err != nil {
		return nil, err
	}

	result := &pb.AutoLifecycleConditionSet{Id: id}
	switch condition.Kind {
	case "inactivity":
		result.Kind = pb.AutoLifecycleConditionKind_AUTO_LIFECYCLE_CONDITION_KIND_INACTIVITY
	case "guest_activity":
		result.Kind = pb.AutoLifecycleConditionKind_AUTO_LIFECYCLE_CONDITION_KIND_GUEST_ACTIVITY
	default:
		return nil, fmt.Errorf("unsupported auto lifecycle condition kind %q", condition.Kind)
	}

	switch condition.ActivitySource {
	case "":
		result.ActivitySource = nil
	case "access":
		result.ActivitySource = ptr(pb.AutoLifecycleActivitySource_AUTO_LIFECYCLE_ACTIVITY_SOURCE_ACCESS)
	case "command":
		result.ActivitySource = ptr(pb.AutoLifecycleActivitySource_AUTO_LIFECYCLE_ACTIVITY_SOURCE_COMMAND)
	default:
		return nil, fmt.Errorf("unsupported auto lifecycle activity source %q", condition.ActivitySource)
	}

	if condition.MaxGuestIdleExtension != "" {
		duration, err := parseSimpleDuration(condition.MaxGuestIdleExtension)
		if err != nil {
			return nil, fmt.Errorf("invalid auto lifecycle max_guest_idle_extension: %w", err)
		}
		result.MaxGuestIdleExtension = durationpb.New(duration)
	}

	return result, nil
}

func parseAutoLifecycleStage(stage autoLifecycleStageJSON) (*pb.AutoLifecycleStage, error) {
	conditionSet, err := parseAutoLifecycleConditionSetID(stage.ConditionSet)
	if err != nil {
		return nil, fmt.Errorf("invalid auto lifecycle stage condition_set: %w", err)
	}

	seconds, err := parseAutoLifecycleStageSeconds(stage.At)
	if err != nil {
		return nil, err
	}

	result := &pb.AutoLifecycleStage{
		ConditionSet: conditionSet,
		At:           durationpb.New(time.Duration(seconds) * time.Second),
	}
	switch stage.Action {
	case "none":
		result.Action = pb.AutoLifecycleIdleAction_AUTO_LIFECYCLE_IDLE_ACTION_NONE
	case "pause":
		result.Action = pb.AutoLifecycleIdleAction_AUTO_LIFECYCLE_IDLE_ACTION_PAUSE
	case "suspend":
		result.Action = pb.AutoLifecycleIdleAction_AUTO_LIFECYCLE_IDLE_ACTION_SUSPEND
	case "stop":
		result.Action = pb.AutoLifecycleIdleAction_AUTO_LIFECYCLE_IDLE_ACTION_STOP
	case "delete":
		result.Action = pb.AutoLifecycleIdleAction_AUTO_LIFECYCLE_IDLE_ACTION_DELETE
	default:
		return nil, fmt.Errorf("unsupported auto lifecycle action %q", stage.Action)
	}

	return result, nil
}

func parseAutoLifecycleStageSeconds(raw string) (int64, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return 0, fmt.Errorf("auto lifecycle stage duration cannot be empty")
	}

	if strings.HasSuffix(raw, "d") {
		daysRaw := strings.TrimSuffix(raw, "d")
		days, err := strconv.ParseInt(daysRaw, 10, 64)
		if err != nil || days <= 0 {
			return 0, fmt.Errorf("invalid auto lifecycle stage duration %q", raw)
		}
		return days * 24 * 60 * 60, nil
	}

	duration, err := time.ParseDuration(raw)
	if err != nil || duration <= 0 || duration%time.Second != 0 {
		return 0, fmt.Errorf("invalid auto lifecycle stage duration %q", raw)
	}

	return int64(duration / time.Second), nil
}

func parseSimpleDuration(raw string) (time.Duration, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return 0, fmt.Errorf("duration cannot be empty")
	}

	unit := raw[len(raw)-1]
	number := strings.TrimSpace(raw[:len(raw)-1])
	if number == "" {
		return 0, fmt.Errorf("invalid duration %q", raw)
	}

	scale := time.Second
	switch unit {
	case 's':
		scale = time.Second
	case 'm':
		scale = time.Minute
	case 'h':
		scale = time.Hour
	case 'd':
		scale = 24 * time.Hour
	default:
		return 0, fmt.Errorf("unsupported duration unit in %q", raw)
	}

	value, err := strconv.ParseFloat(number, 64)
	if err != nil || value <= 0 {
		return 0, fmt.Errorf("invalid duration %q", raw)
	}

	nanos := value * float64(scale)
	if nanos > float64(int64(^uint64(0)>>1)) {
		return 0, fmt.Errorf("duration %q is too large", raw)
	}

	return time.Duration(nanos), nil
}

func readSpec() (*ociSpec, error) {
	return readSpecFrom(".")
}

func readSpecFrom(bundlePath string) (*ociSpec, error) {
	data, err := os.ReadFile(filepath.Join(bundlePath, "config.json"))
	if err != nil {
		return nil, fmt.Errorf("%w: %w", errReadOCISpec, err)
	}
	var spec ociSpec
	if err := json.Unmarshal(data, &spec); err != nil {
		return nil, fmt.Errorf("%w: %w", errParseOCISpec, err)
	}
	return &spec, nil
}

func optionalResource(value *uint32) any {
	if value == nil {
		return "inherited"
	}
	return *value
}
