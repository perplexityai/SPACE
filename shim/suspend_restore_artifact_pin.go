package main

import (
	"context"
	"encoding/json"
	"io"
	"strings"

	"github.com/google/uuid"
	pb "github.com/perplexityai/SPACE/shim/proto/sandbox/manager/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	// Mirrors SANDBOX_SUSPEND_RESTORE_ARTIFACT_ID_ANNOTATION in
	// crates/l40_api/sandbox/pod/src/lib.rs.
	sandboxSuspendRestoreArtifactIDAnnotation = "space.pplx.net/suspend-restore-artifact-id"

	// Mirrors SUSPEND_RESTORE_ARTIFACT_PIN_HEALTH_SERVICE in
	// crates/l20_domain/sbx/mgr/protocol/src/lib.rs.
	suspendRestoreArtifactPinCapability = "space.sandbox-manager.capability.suspend-restore-artifact-pin.v1"

	// CLI flag used by node-api to probe which capabilities the installed shim
	// binary supports before advertising the Kubernetes pod path as capable.
	printCapabilitiesFlag = "--print-capabilities"
)

type shimCapabilitiesLine struct {
	Capabilities []string `json:"capabilities"`
}

func printShimCapabilities(w io.Writer) error {
	payload, err := json.Marshal(shimCapabilitiesLine{
		Capabilities: []string{suspendRestoreArtifactPinCapability},
	})
	if err != nil {
		return err
	}
	_, err = w.Write(append(payload, '\n'))
	return err
}

func (s *ociSpec) sandboxSuspendRestoreArtifactID() string {
	return strings.TrimSpace(s.Annotations[sandboxSuspendRestoreArtifactIDAnnotation])
}

// applySuspendRestoreArtifactPin forwards the control plane's expected
// suspended artifact pin on `Start` after verifying that sandbox-manager
// advertises the suspend-restore artifact-pin capability. Pods without the
// annotation omit the pin without probing, keeping unpinned restores working
// across mixed-version rollouts. Explicitly pinned pods fail closed when
// sandbox-manager does not support the capability instead of silently sending
// an unpinned `Start`.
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
	if err := requireSandboxManagerCapability(
		ctx,
		connection,
		suspendRestoreArtifactPinCapability,
		"suspend-restore artifact pin",
	); err != nil {
		return err
	}
	request.ExpectedLocalArtifactId = ptr(artifactID)
	return nil
}
