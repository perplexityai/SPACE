package main

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"
)

// Fixture processes outlive CreateFixture's RPC context, not DestroyFixture.
// Kill the whole group: the port-forward supervisor owns a kubectl child and
// each observability release spawns its own Helm process.
func ownedCommand(ctx context.Context, root string, env []string, output io.Writer, argv ...string) *exec.Cmd {
	cmd := exec.CommandContext(ctx, argv[0], argv[1:]...)
	cmd.Dir, cmd.Env = root, env
	cmd.Stdout, cmd.Stderr = output, output
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error {
		return syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
	}
	return cmd
}

type fixtureServices struct {
	ctx       context.Context
	cancel    context.CancelFunc
	wg        sync.WaitGroup
	root      string
	env       []string
	log       *os.File
	cluster   string
	installed chan error
}

func newServices(root string, env []string, log *os.File, cluster string) *fixtureServices {
	ctx, cancel := context.WithCancel(context.Background())
	return &fixtureServices{ctx: ctx, cancel: cancel, root: root, env: env, log: log, cluster: cluster}
}

func (s *fixtureServices) stop() {
	s.cancel()
	s.wg.Wait()
	_ = s.log.Close()
}

type forward struct {
	namespace, service, mapping string
}

func (s *fixtureServices) startForward(ctx context.Context, f forward) error {
	// Stop an unbound supervisor on timeout, but keep a successful one
	// alive for the fixture, not just the readiness window.
	lifetime, cancel := context.WithCancel(s.ctx)
	cmd := ownedCommand(lifetime, s.root, s.env, s.log, "bash", "infra/space/kind/scripts/port-forward.sh",
		"kind-"+s.cluster, f.namespace, "svc/"+f.service, f.mapping)
	cmd.Stdout = nil
	pipe, err := cmd.StdoutPipe()
	if err != nil {
		cancel()
		return err
	}
	if err := cmd.Start(); err != nil {
		cancel()
		return err
	}
	ready := make(chan error, 1)
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		defer cancel()
		scanner := bufio.NewScanner(pipe)
		announced := false
		for scanner.Scan() {
			line := scanner.Text()
			fmt.Fprintln(s.log, line)
			if !announced && strings.HasPrefix(line, "Forwarding from 127.0.0.1:"+strings.Split(f.mapping, ":")[0]+" ->") {
				announced = true
				ready <- nil
			}
		}
		err := cmd.Wait()
		if !announced {
			ready <- fmt.Errorf("forward %s stopped before binding: %v", f.service, err)
		}
	}()
	select {
	case <-ctx.Done():
		cancel()
		return fmt.Errorf("waiting for %s forward (%s): %w", f.service, f.mapping, ctx.Err())
	case err := <-ready:
		return err
	}
}

func (s *fixtureServices) applicationForwards(ctx context.Context, skipUI bool) error {
	if err := s.startForward(ctx, forward{"space", "object-store", "8333:8333"}); err != nil {
		return err
	}
	if !skipUI {
		return s.startForward(ctx, forward{"space", "space-ui", "3000:3000"})
	}
	return nil
}

// Hold an exclusive lock before starting the installation. A smoke selection
// that queries the backends takes a shared lock; unrelated tests do not wait.
// Early process exit releases the lock but never leaves a successful receipt.
func (s *fixtureServices) startObservability(dir string, forwardTimeout time.Duration, install func() error) error {
	status, err := os.OpenFile(filepath.Join(dir, "observability.status"), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	if err := syscall.Flock(int(status.Fd()), syscall.LOCK_EX); err != nil {
		_ = status.Close()
		return err
	}
	s.installed = make(chan error, 1)
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		defer status.Close()
		// Release installation gates the lease, not the start of the stack.
		// Only telemetry consumers need to wait for the local forwards too.
		err := install()
		s.installed <- err
		if err != nil {
			fmt.Fprintln(status, "failed: installation")
			return
		}
		if err := s.backendForwards(forwardTimeout); err != nil {
			fmt.Fprintf(s.log, "observability setup: %v\n", err)
			fmt.Fprintf(status, "failed: %v\n", err)
			return
		}
		fmt.Fprintln(status, "ready")
	}()
	return nil
}

func (s *fixtureServices) backendForwards(forwardTimeout time.Duration) error {
	// The supervisor retries forever on bind failure. Bound the entire
	// batch after Helm finishes so a blocked port releases the receipt.
	ready, cancel := context.WithTimeout(s.ctx, forwardTimeout)
	defer cancel()
	for _, f := range []forward{
		{"space-metrics", "prometheus", "19090:9090"},
		{"space-traces", "tempo", "13200:3200"},
		{"space-logs", "loki", "13101:3100"},
	} {
		if err := s.startForward(ready, f); err != nil {
			return err
		}
	}
	return nil
}
