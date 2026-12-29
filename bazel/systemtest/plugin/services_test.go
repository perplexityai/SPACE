package main

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

func observabilityFixture(t *testing.T, forward string) (*fixtureServices, string) {
	t.Helper()
	dir := t.TempDir()
	scripts := filepath.Join(dir, "infra/space/kind/scripts")
	if err := os.MkdirAll(scripts, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(scripts, "port-forward.sh"), []byte(forward), 0600); err != nil {
		t.Fatal(err)
	}
	output, err := os.CreateTemp(dir, "log")
	if err != nil {
		t.Fatal(err)
	}
	svc := newServices(dir, nil, output, "fixture")
	t.Cleanup(svc.stop)
	// Unblock even a synchronous regression or a lost forward deadline.
	watchdog := time.AfterFunc(10*time.Second, svc.cancel)
	t.Cleanup(func() { watchdog.Stop() })
	return svc, dir
}

func TestObservabilityDoesNotGateStack(t *testing.T) {
	svc, dir := observabilityFixture(t, "")
	progress := make(chan struct{})
	if err := svc.startObservability(dir, time.Minute, func() error {
		select {
		case <-progress:
			return os.ErrPermission
		case <-svc.ctx.Done():
			return svc.ctx.Err()
		}
	}); err != nil {
		t.Fatal(err)
	}
	receipt := filepath.Join(dir, "observability.status")
	status, err := os.Open(receipt)
	if err != nil {
		t.Fatal(err)
	}
	defer status.Close()
	// Startup must return with the installer pending and telemetry gated.
	if err := syscall.Flock(int(status.Fd()), syscall.LOCK_SH|syscall.LOCK_NB); err != syscall.EWOULDBLOCK {
		t.Fatalf("expected pending observability lock, got %v", err)
	}
	close(progress)
	if err := <-svc.installed; err != os.ErrPermission {
		t.Fatalf("lost installer error: %v", err)
	}
	svc.wg.Wait()
	data, err := os.ReadFile(receipt)
	if err != nil || string(data) != "failed: installation\n" {
		t.Fatalf("failed installation receipt: %q, %v", data, err)
	}
}

func TestObservabilityForwardDeadline(t *testing.T) {
	svc, dir := observabilityFixture(t, "exec tail -f /dev/null")
	if err := svc.startObservability(dir, 100*time.Millisecond, func() error { return nil }); err != nil {
		t.Fatal(err)
	}
	svc.wg.Wait()
	data, err := os.ReadFile(filepath.Join(dir, "observability.status"))
	if err != nil || !strings.Contains(string(data), "prometheus forward (19090:9090): context deadline exceeded") || svc.ctx.Err() != nil {
		t.Fatalf("expected failed readiness without fixture cancellation: %q, %v, %v", data, err, svc.ctx.Err())
	}
}

func TestBackendForwardLifecycle(t *testing.T) {
	dir := t.TempDir()
	scripts := filepath.Join(dir, "infra/space/kind/scripts")
	if err := os.MkdirAll(scripts, 0700); err != nil {
		t.Fatal(err)
	}
	script := `set -eu
[[ $3 == svc/prometheus && $4 == 19090:9090 ]]
echo "Forwarding from 127.0.0.1:19090 -> 9090"
exec tail -f /dev/null
`
	if err := os.WriteFile(filepath.Join(scripts, "port-forward.sh"), []byte(script), 0600); err != nil {
		t.Fatal(err)
	}
	output, err := os.CreateTemp(dir, "log")
	if err != nil {
		t.Fatal(err)
	}
	svc := newServices(dir, nil, output, "fixture")
	defer svc.stop()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := svc.startForward(ctx, forward{"space-metrics", "prometheus", "19090:9090"}); err != nil {
		t.Fatal(err)
	}
}
