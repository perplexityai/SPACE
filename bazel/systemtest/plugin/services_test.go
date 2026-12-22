package main

import (
	"context"
	"os"
	"path/filepath"
	"testing"
)

func TestObservabilityDoesNotGateStack(t *testing.T) {
	dir := t.TempDir()
	scripts := filepath.Join(dir, "infra/space/kind/scripts")
	if err := os.MkdirAll(scripts, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(scripts, "install-observability.sh"), []byte("exit 1\n"), 0600); err != nil {
		t.Fatal(err)
	}
	output, err := os.CreateTemp(dir, "log")
	if err != nil {
		t.Fatal(err)
	}
	svc := newServices(dir, nil, output, "fixture")
	if err := svc.startObservability(dir); err != nil {
		t.Fatal(err)
	}
	svc.wg.Wait()
	svc.stop()
	data, err := os.ReadFile(filepath.Join(dir, "observability.status"))
	if err != nil || string(data) == "ready\n" || len(data) == 0 {
		t.Fatalf("failed installation receipt: %q, %v", data, err)
	}
}

func TestApplicationForwardLifecycle(t *testing.T) {
	dir := t.TempDir()
	scripts := filepath.Join(dir, "infra/space/kind/scripts")
	if err := os.MkdirAll(scripts, 0700); err != nil {
		t.Fatal(err)
	}
	script := `set -eu
[[ $3 == svc/object-store && $4 == 8333:8333 ]]
echo "Forwarding from 127.0.0.1:8333 -> 8333"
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
	if err := svc.applicationForwards(context.Background(), true); err != nil {
		t.Fatal(err)
	}
}
