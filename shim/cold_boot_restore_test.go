package main

import (
	"testing"

	pb "github.com/perplexityai/SPACE/shim/proto/sandbox/manager/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestApplyColdBootRestoreRequest(t *testing.T) {
	target := "sha256:1111111111111111111111111111111111111111111111111111111111111111"

	t.Run("sets target for suspend-cold-boot checkpoint", func(t *testing.T) {
		req := &pb.StartRequest{Checkpoint: ptr(suspendColdBootCheckpoint)}
		if err := applyColdBootRestoreRequest(req, ptr(target)); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if req.ColdBootTargetEnvironment == nil || *req.ColdBootTargetEnvironment != target {
			t.Fatalf("got ColdBootTargetEnvironment=%v, want %q", req.ColdBootTargetEnvironment, target)
		}
	})

	t.Run("rejects suspend-cold-boot without target", func(t *testing.T) {
		req := &pb.StartRequest{Checkpoint: ptr(suspendColdBootCheckpoint)}
		err := applyColdBootRestoreRequest(req, nil)
		if status.Code(err) != codes.InvalidArgument {
			t.Fatalf("got code %v (err=%v), want InvalidArgument", status.Code(err), err)
		}
	})

	t.Run("rejects stray target on ordinary suspend checkpoint", func(t *testing.T) {
		req := &pb.StartRequest{Checkpoint: ptr("suspend")}
		err := applyColdBootRestoreRequest(req, ptr(target))
		if status.Code(err) != codes.InvalidArgument {
			t.Fatalf("got code %v (err=%v), want InvalidArgument", status.Code(err), err)
		}
	})

	t.Run("leaves ordinary suspend untouched without target", func(t *testing.T) {
		req := &pb.StartRequest{Checkpoint: ptr("suspend")}
		if err := applyColdBootRestoreRequest(req, nil); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if req.ColdBootTargetEnvironment != nil {
			t.Fatalf("unexpected ColdBootTargetEnvironment=%v", *req.ColdBootTargetEnvironment)
		}
	})
}
