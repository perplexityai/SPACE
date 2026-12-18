package main

import (
	"strings"
	"testing"

	gatewaypb "github.com/perplexityai/SPACE/shim/proto/net/gateway/v1"
	pb "github.com/perplexityai/SPACE/shim/proto/sandbox/manager/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestApplyColdBootRestoreRequest(t *testing.T) {
	target := "sha256:1111111111111111111111111111111111111111111111111111111111111111"
	attempt := &gatewaypb.SpaceApiRouteIdentity{
		ActivationAttemptId: ptr("019de674-63d7-7ef0-a588-8e106a878093"),
	}

	t.Run("sets target and blocking for suspend-cold-boot checkpoint", func(t *testing.T) {
		req := &pb.StartRequest{Checkpoint: ptr(suspendColdBootCheckpoint), RouteIdentity: attempt}
		if err := applyColdBootRestoreRequest(req, ptr(target), ""); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if req.ColdBootTargetEnvironment == nil || *req.ColdBootTargetEnvironment != target {
			t.Fatalf("got ColdBootTargetEnvironment=%v, want %q", req.ColdBootTargetEnvironment, target)
		}
		if !req.Blocking {
			t.Fatalf("got Blocking=false, want true for validated suspend-cold-boot upgrade")
		}
	})

	t.Run("rejects suspend-cold-boot without target", func(t *testing.T) {
		req := &pb.StartRequest{Checkpoint: ptr(suspendColdBootCheckpoint), RouteIdentity: attempt}
		err := applyColdBootRestoreRequest(req, nil, "")
		if status.Code(err) != codes.InvalidArgument {
			t.Fatalf("got code %v (err=%v), want InvalidArgument", status.Code(err), err)
		}
		if req.Blocking {
			t.Fatalf("a refused request must keep Blocking=false")
		}
		if req.ColdBootTargetEnvironment != nil {
			t.Fatalf("a refused request must not carry the target")
		}
	})

	t.Run("rejects suspend-cold-boot with conflicting stopped materialization artifact", func(t *testing.T) {
		req := &pb.StartRequest{Checkpoint: ptr(suspendColdBootCheckpoint), RouteIdentity: attempt}
		err := applyColdBootRestoreRequest(req, ptr(target), "019f8000-0000-7000-8000-000000000001")
		if status.Code(err) != codes.InvalidArgument {
			t.Fatalf("got code %v (err=%v), want InvalidArgument", status.Code(err), err)
		}
		if req.Blocking {
			t.Fatalf("a refused request must keep Blocking=false")
		}
		if req.ColdBootTargetEnvironment != nil {
			t.Fatalf("a refused request must not carry the target")
		}
	})

	t.Run("rejects suspend-cold-boot without an activation attempt", func(t *testing.T) {
		for name, route := range map[string]*gatewaypb.SpaceApiRouteIdentity{
			"no route identity":   nil,
			"no attempt in route": {RouteGeneration: ptr(uint64(3))},
		} {
			req := &pb.StartRequest{Checkpoint: ptr(suspendColdBootCheckpoint), RouteIdentity: route}
			err := applyColdBootRestoreRequest(req, ptr(target), "")
			if status.Code(err) != codes.InvalidArgument {
				t.Fatalf("%s: got code %v (err=%v), want InvalidArgument", name, status.Code(err), err)
			}
			if req.Blocking {
				t.Fatalf("%s: a refused request must keep Blocking=false", name)
			}
			if req.ColdBootTargetEnvironment != nil {
				t.Fatalf("%s: a refused request must not carry the target", name)
			}
		}
	})

	t.Run("rejects stray target on ordinary suspend checkpoint", func(t *testing.T) {
		req := &pb.StartRequest{Checkpoint: ptr("suspend"), RouteIdentity: attempt}
		err := applyColdBootRestoreRequest(req, ptr(target), "")
		if status.Code(err) != codes.InvalidArgument {
			t.Fatalf("got code %v (err=%v), want InvalidArgument", status.Code(err), err)
		}
		if req.Blocking {
			t.Fatalf("a refused request must keep Blocking=false")
		}
		if req.ColdBootTargetEnvironment != nil {
			t.Fatalf("a refused request must not carry the target")
		}
	})

	t.Run("leaves ordinary suspend untouched without target", func(t *testing.T) {
		req := &pb.StartRequest{Checkpoint: ptr("suspend")}
		if err := applyColdBootRestoreRequest(req, nil, ""); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if req.Blocking {
			t.Fatalf("ordinary suspend must keep Blocking=false")
		}
		if req.ColdBootTargetEnvironment != nil {
			t.Fatalf("unexpected ColdBootTargetEnvironment=%v", *req.ColdBootTargetEnvironment)
		}
	})
}

// A target with no checkpoint never reaches the Start branch, so Create itself
// must refuse it before the ordinary create path makes a fresh sandbox.
func TestCreateRefusesColdBootTargetWithoutCheckpoint(t *testing.T) {
	client := &requiredEnvironmentClient{}
	err := createPod(t, client, map[string]string{
		sandboxRestoreTargetEnvironmentAnnotation: "sha256:" + strings.Repeat("1", 64),
	})
	if status.Code(err) != codes.InvalidArgument || !strings.Contains(err.Error(), sandboxRestoreTargetEnvironmentAnnotation) {
		t.Fatalf("Create error = %v, want InvalidArgument naming %s", err, sandboxRestoreTargetEnvironmentAnnotation)
	}
	if len(client.creates) != 0 || client.probes != 0 {
		t.Fatalf("sandbox-manager saw %d creates and %d probes, want none", len(client.creates), client.probes)
	}

	// Without the target, the same pod creates as before.
	client = &requiredEnvironmentClient{}
	if err := createPod(t, client, map[string]string{}); err != nil {
		t.Fatal(err)
	}
	if len(client.creates) != 1 {
		t.Fatalf("creates = %d, want 1", len(client.creates))
	}
}
