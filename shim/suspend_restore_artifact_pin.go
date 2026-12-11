package main

import (
	"context"
	"io"
	"strings"
	"time"

	"github.com/google/uuid"
	pb "github.com/perplexityai/SPACE/shim/proto/sandbox/manager/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"
)

const (
	// Mirrors SANDBOX_SUSPEND_RESTORE_ARTIFACT_ID_ANNOTATION in
	// crates/l40_api/sandbox/pod/src/lib.rs.
	sandboxSuspendRestoreArtifactIDAnnotation = "space.pplx.net/suspend-restore-artifact-id"

	// Mirrors SUSPEND_RESTORE_ARTIFACT_PIN_HEALTH_SERVICE in
	// crates/l20_domain/sbx/mgr/protocol/src/lib.rs.
	suspendRestoreArtifactPinCapability = "space.sandbox-manager.capability.suspend-restore-artifact-pin.v1"
)

func (s *ociSpec) sandboxSuspendRestoreArtifactID() string {
	return strings.TrimSpace(s.Annotations[sandboxSuspendRestoreArtifactIDAnnotation])
}

// applySuspendRestoreArtifactPin forwards the control plane's expected
// suspended artifact pin on `Start` when the worker's sandbox-manager serves
// the suspend-restore artifact-pin capability. A pre-upgrade sandbox-manager
// that doesn't register the capability returns NotFound/Unimplemented (or
// SERVICE_UNKNOWN), in which case the pin is omitted so normal suspend restores
// continue across a mixed-version rollout before `SPACE_MEMORY_DROP_ENABLED` is
// turned on. NOT_SERVING fails closed as Unavailable so a shutting-down or
// unhealthy upgraded sandbox-manager does not bypass pin verification.
func applySuspendRestoreArtifactPin(
	ctx context.Context,
	connection io.Closer,
	request *pb.StartRequest,
	artifactID string,
) error {
	if artifactID == "" {
		return nil
	}
	if _, err := uuid.Parse(artifactID); err != nil {
		return status.Errorf(codes.InvalidArgument, "invalid suspend-restore artifact id %q: %v", artifactID, err)
	}
	supported, err := probeSuspendRestoreArtifactPinSupport(ctx, connection)
	if err != nil {
		return err
	}
	if supported {
		request.ExpectedLocalArtifactId = ptr(artifactID)
	}
	return nil
}

func probeSuspendRestoreArtifactPinSupport(ctx context.Context, connection io.Closer) (bool, error) {
	channel, ok := connection.(grpc.ClientConnInterface)
	if !ok {
		return false, status.Errorf(
			codes.Internal,
			"sandbox-manager connection cannot check support for suspend-restore artifact pin",
		)
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	response, err := healthpb.NewHealthClient(channel).Check(ctx, &healthpb.HealthCheckRequest{
		Service: suspendRestoreArtifactPinCapability,
	})
	if err != nil {
		switch status.Code(err) {
		case codes.NotFound, codes.Unimplemented:
			return false, nil
		default:
			return false, status.Errorf(
				codes.Unavailable,
				"sandbox-manager support for suspend-restore artifact pin: %v",
				err,
			)
		}
	}
	switch response.GetStatus() {
	case healthpb.HealthCheckResponse_SERVING:
		return true, nil
	case healthpb.HealthCheckResponse_SERVICE_UNKNOWN:
		return false, nil
	default:
		return false, status.Errorf(
			codes.Unavailable,
			"sandbox-manager reported unexpected status %s for suspend-restore artifact pin",
			response.GetStatus(),
		)
	}
}
