package main

import (
	"archive/tar"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/hermeticbuild/rules_systemtest/src/proto/systemtestpb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// testProvisionConfig returns a config carrying every Bazel-built artifact
// buildProvisionPlan requires.
func testProvisionConfig() provisionConfig {
	return provisionConfig{
		ClusterName:      "space-local",
		Substrate:        "direct",
		RustBuild:        "release",
		StorageCreds:     "static",
		TelemetryMode:    "otel",
		ObsLayout:        "ci",
		BootstrapTimeout: "1800",
		SeedGuestBinDir:  "/tmp/guest-bins",
		ShimBin:          "/abs/containerd-shim-space-v2",
		SeedRootfs: &seedRootfsPaths{
			RootfsPath:  "/abs/rootfs.ext4",
			DebugfsPath: "/abs/debugfs",
			E2fsckPath:  "/abs/e2fsck",
			SHA256:      "deadbeef0123456789abcdef",
		},
	}
}

func TestProvisionFailureBoundaries(t *testing.T) {
	for _, tc := range []struct {
		name, commands string
	}{
		{"concurrent", ""},
		{"precreate", "precreate\n"},
		{"registration", "precreate\nregistration\n"},
		{"stack", "precreate\nregistration\nstack\n"},
		{"observability", "precreate\nregistration\nstack\n"},
		{"deadline", "precreate\nregistration\nstack\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			t.Setenv("TEST_UNDECLARED_OUTPUTS_DIR", root)
			for name, path := range map[string]string{
				"precreate":     "bazel/systemtest/precreate",
				"registration":  "infra/space/kind/scripts/check-kind-node-image.sh",
				"observability": "infra/space/kind/scripts/install-observability.sh",
				"stack":         "bazel/systemtest/stack",
			} {
				path = filepath.Join(root, path)
				if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
					t.Fatal(err)
				}
				body := "#!/bin/sh\necho " + name + " >>commands\n"
				if name == tc.name {
					body += "exit 42\n"
				}
				if name == "stack" && tc.name == "deadline" {
					body += "exec sleep 60\n"
				}
				if tc.name == "observability" {
					switch name {
					case "stack":
						body += "touch stack-started\nexec sleep 60\n"
					case "observability":
						body = "while [[ ! -e stack-started ]]; do sleep 0.01; done\necho 'release failed'\nexit 42\n"
					}
				}
				if err := os.WriteFile(path, []byte(body), 0755); err != nil {
					t.Fatal(err)
				}
			}
			p := kindPlugin{clusterExistsFn: func(context.Context, string) (bool, error) { return tc.name == "concurrent", nil }}
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			cfg := testProvisionConfig()
			if tc.name != "observability" {
				cfg.TelemetryMode = "off"
			}
			touched, err := p.provisionKindCluster(ctx, root, filepath.Join(root, "config"), cfg, nil)
			if tc.name == "observability" && (err == nil || !strings.Contains(err.Error(), "install-observability.sh") ||
				!strings.Contains(err.Error(), "exit status 42") || !strings.Contains(err.Error(), "release failed")) {
				t.Fatalf("expected installer failure, not a canceled stack: %v", err)
			}
			got, readErr := os.ReadFile(filepath.Join(root, "commands"))
			if err == nil || touched != (tc.commands != "") || string(got) != tc.commands {
				t.Fatalf("touched=%t, err=%v, got %q (%v)", touched, err, got, readErr)
			}
			if (tc.name == "deadline") != errors.Is(ctx.Err(), context.DeadlineExceeded) {
				t.Fatal(err)
			}
		})
	}
}

func TestBuildProvisionAndTeardownPlans(t *testing.T) {
	steps, env, err := buildProvisionPlan(testProvisionConfig())
	if err != nil {
		t.Fatalf("buildProvisionPlan failed: %v", err)
	}

	wantSteps := [][]string{
		{"bazel/systemtest/precreate"},
		{"bazel/systemtest/stack"},
	}
	if !reflect.DeepEqual(steps, wantSteps) {
		t.Fatalf("steps = %#v, want %#v", steps, wantSteps)
	}

	wantEnv := map[string]string{
		"SPACE_KIND_CLUSTER":              "space-local",
		"SPACE_KIND_SUBSTRATE":            "direct",
		"SPACE_KIND_RUST_BUILD":           "release",
		"SPACE_KIND_STORAGE_CREDENTIALS":  "static",
		"SPACE_BOOTSTRAP_TIMEOUT":         "1800",
		"SPACE_KIND_TELEMETRY_MODE":       "otel",
		"SPACE_KIND_OBSERVABILITY_LAYOUT": "ci",

		"SPACE_SEED_GUEST_BIN_DIR":               "/tmp/guest-bins",
		"SPACE_SHIM_BIN":                         "/abs/containerd-shim-space-v2",
		"SPACE_KIND_PREBUILT_SEED_ROOTFS":        "/abs/rootfs.ext4",
		"SPACE_KIND_PREBUILT_SEED_ROOTFS_SHA256": "deadbeef0123456789abcdef",
		"SPACE_KIND_PREBUILT_SEED_DEBUGFS":       "/abs/debugfs",
		"SPACE_KIND_PREBUILT_SEED_E2FSCK":        "/abs/e2fsck",
	}
	if !reflect.DeepEqual(env, wantEnv) {
		t.Fatalf("env = %#v, want %#v", env, wantEnv)
	}

	offCfg := testProvisionConfig()
	offCfg.TelemetryMode = "off"
	offSteps, _, err := buildProvisionPlan(offCfg)
	if err != nil {
		t.Fatalf("buildProvisionPlan(TelemetryMode=off) failed: %v", err)
	}
	wantOffSteps := [][]string{
		{"bazel/systemtest/precreate"},
		{"bazel/systemtest/stack"},
	}
	if !reflect.DeepEqual(offSteps, wantOffSteps) {
		t.Fatalf("offSteps = %#v, want %#v", offSteps, wantOffSteps)
	}

	preCfg := testProvisionConfig()
	preCfg.PrebuiltTarballsManifest = "/tmp/prebuilt-tarballs.json"
	preCfg.PrecreatedCluster = true
	preSteps, preEnv, err := buildProvisionPlan(preCfg)
	if err != nil {
		t.Fatalf("buildProvisionPlan(PrecreatedCluster=true) failed: %v", err)
	}
	wantPreSteps := [][]string{
		{"bazel/systemtest/stack"},
	}
	if !reflect.DeepEqual(preSteps, wantPreSteps) {
		t.Fatalf("precreated steps = %#v, want %#v", preSteps, wantPreSteps)
	}
	if got := preEnv["SPACE_KIND_PREBUILT_TARBALLS_MANIFEST"]; got != "/tmp/prebuilt-tarballs.json" {
		t.Fatalf("SPACE_KIND_PREBUILT_TARBALLS_MANIFEST = %q, want /tmp/prebuilt-tarballs.json", got)
	}

	tunedCfg := testProvisionConfig()
	tunedCfg.APIMaxSurge = "100%"
	tunedCfg.NodectlPollIntervalSecs = "5"
	tunedCfg.SkipUI = "0"
	tunedCfg.CIImageMirror = "ghcr"
	_, tunedEnv, err := buildProvisionPlan(tunedCfg)
	if err != nil {
		t.Fatalf("buildProvisionPlan(tuned) failed: %v", err)
	}
	for key, want := range map[string]string{
		"SPACE_KIND_API_MAX_SURGE":              "100%",
		"SPACE_KIND_NODECTL_POLL_INTERVAL_SECS": "5",
		"SPACE_KIND_SKIP_UI":                    "0",
		"SPACE_CI_IMAGE_MIRROR":                 "ghcr",
	} {
		if got := tunedEnv[key]; got != want {
			t.Fatalf("%s = %q, want %q", key, got, want)
		}
	}

	noSHA := testProvisionConfig()
	noSHA.SeedRootfs.SHA256 = ""
	_, noSHAEnv, err := buildProvisionPlan(noSHA)
	if err != nil {
		t.Fatalf("buildProvisionPlan(no seed sha) failed: %v", err)
	}
	if _, ok := noSHAEnv["SPACE_KIND_PREBUILT_SEED_ROOTFS_SHA256"]; ok {
		t.Fatal("expected SPACE_KIND_PREBUILT_SEED_ROOTFS_SHA256 to be omitted without a digest")
	}

	for name, mutate := range map[string]func(*provisionConfig){
		"SeedGuestBinDir": func(c *provisionConfig) { c.SeedGuestBinDir = "" },
		"ShimBin":         func(c *provisionConfig) { c.ShimBin = " " },
		"SeedRootfs":      func(c *provisionConfig) { c.SeedRootfs = nil },
		"RootfsPath":      func(c *provisionConfig) { c.SeedRootfs.RootfsPath = "" },
	} {
		cfg := testProvisionConfig()
		mutate(&cfg)
		if _, _, err := buildProvisionPlan(cfg); err == nil {
			t.Fatalf("expected error when %s is missing", name)
		}
	}

	tdArgv, tdEnv := buildTeardownPlan("/repo", "space-local")
	wantTDArgv := []string{"kind", "delete", "cluster", "--name", "space-local"}
	if !reflect.DeepEqual(tdArgv, wantTDArgv) {
		t.Fatalf("teardown argv = %#v, want %#v", tdArgv, wantTDArgv)
	}
	if !reflect.DeepEqual(tdEnv, map[string]string{"KUBECONFIG": "/repo"}) {
		t.Fatalf("teardown env = %#v", tdEnv)
	}
}

func TestKindPluginDryRunLifecycle(t *testing.T) {
	t.Setenv("SPACE_SYSTEMTEST_DRY_RUN", "1")

	p := &kindPlugin{}
	ctx := context.Background()

	desc, err := p.DescribePlugin(ctx, &systemtestpb.Empty{})
	if err != nil {
		t.Fatalf("DescribePlugin failed: %v", err)
	}
	if len(desc.GetResponses()) != 1 || desc.GetResponses()[0].GetImplId() != implID {
		t.Fatalf("unexpected DescribePlugin response: %+v", desc)
	}

	manifestBytes, err := json.Marshal(withRequiredArtifacts(imagesManifest{
		RustBuild: "test-hooks",
		Images: []imageEntry{
			{Tag: "space-api:local", Rlocation: "_main/docker/kind_api_load/tarball.tar", SHA256: "abc123"},
		},
	}))
	if err != nil {
		t.Fatalf("marshal manifest: %v", err)
	}

	createResp, err := p.CreateFixture(ctx, &systemtestpb.CreateRequest{
		Inputs: map[string]*systemtestpb.Value{
			"cluster_name":    {Value: &systemtestpb.Value_Str{Str: "space-unit-test"}},
			"substrate":       {Value: &systemtestpb.Value_Str{Str: "direct"}},
			"images_manifest": {Value: &systemtestpb.Value_Data{Data: manifestBytes}},
		},
	})
	if err != nil {
		t.Fatalf("CreateFixture failed: %v", err)
	}

	clusterBlob := createResp.GetOutputs()["cluster"].GetSchemaBlob()
	if clusterBlob == nil || clusterBlob.GetSchemaId() != kindClusterSchema {
		t.Fatalf("missing space.kind.cluster output: %+v", createResp.GetOutputs())
	}
	var co clusterOutput
	if err := json.Unmarshal(clusterBlob.GetContents(), &co); err != nil {
		t.Fatalf("unmarshal cluster output: %v", err)
	}
	if co.ClusterName != "space-unit-test" || co.Substrate != "direct" || co.RustBuild != "test-hooks" || co.StorageCredentials != defaultStorageCred || co.TelemetryMode != defaultTelemetry {
		t.Fatalf("unexpected cluster output: %+v", co)
	}
	fileInfo, err := os.Stat(co.Kubeconfig)
	if err != nil {
		t.Fatalf("expected kubeconfig file to exist at %s: %v", co.Kubeconfig, err)
	}
	if perm := fileInfo.Mode().Perm(); perm != 0o600 {
		t.Fatalf("expected kubeconfig mode 0600, got %04o", perm)
	}
	kubeconfigDir := filepath.Dir(co.Kubeconfig)
	dirInfo, err := os.Stat(kubeconfigDir)
	if err != nil {
		t.Fatalf("expected private kubeconfig dir %s to exist: %v", kubeconfigDir, err)
	}
	if perm := dirInfo.Mode().Perm(); perm != 0o700 {
		t.Fatalf("expected private kubeconfig dir mode 0700, got %04o", perm)
	}
	if err := writePrivateFile(co.Kubeconfig, []byte("overwrite")); !os.IsExist(err) {
		t.Fatalf("expected writePrivateFile to refuse existing file with os.ErrExist, got %v", err)
	}

	infoResp, err := p.GetFixtureInfo(ctx, &systemtestpb.GetFixtureInfoRequest{
		InstanceData: createResp.GetInstanceData(),
	})
	if err != nil {
		t.Fatalf("GetFixtureInfo failed: %v", err)
	}
	if infoResp.GetStatus() != systemtestpb.InstanceStatus_INSTANCE_RUNNING {
		t.Fatalf("expected INSTANCE_RUNNING status, got %v", infoResp.GetStatus())
	}

	if _, err := p.DestroyFixture(ctx, &systemtestpb.DestroyRequest{
		InstanceData: createResp.GetInstanceData(),
	}); err != nil {
		t.Fatalf("DestroyFixture failed: %v", err)
	}
	if _, err := os.Stat(co.Kubeconfig); !os.IsNotExist(err) {
		t.Fatalf("expected kubeconfig %s to be removed on destroy", co.Kubeconfig)
	}
	if _, err := os.Stat(kubeconfigDir); !os.IsNotExist(err) {
		t.Fatalf("expected private kubeconfig dir %s to be removed on destroy", kubeconfigDir)
	}
}

// fakeLoadedImages returns a load result whose guest binaries exist, so
// CreateFixture can stage them.
func fakeLoadedImages(t *testing.T) *loadedImagesResult {
	t.Helper()
	dir := t.TempDir()
	res := &loadedImagesResult{
		SpacedPath:    filepath.Join(dir, "spaced"),
		SpacedSvcPath: filepath.Join(dir, "spaced-svc"),
		ShimPath:      filepath.Join(dir, "containerd-shim-space-v2"),
		SeedRootfs:    &seedRootfsPaths{RootfsPath: filepath.Join(dir, "rootfs.ext4")},
	}
	for _, p := range []string{res.SpacedPath, res.SpacedSvcPath, res.ShimPath} {
		if err := os.WriteFile(p, []byte("bin"), 0o755); err != nil {
			t.Fatalf("write fake %s: %v", p, err)
		}
	}
	return res
}

// withRequiredArtifacts fills in the guest binaries, shim and seed rootfs
// that parseImagesManifest requires.
func withRequiredArtifacts(m imagesManifest) imagesManifest {
	m.GuestBins = &guestBinsEntry{
		Spaced:    "_main/spaced/spaced",
		SpacedSvc: "_main/spaced/spaced-svc",
	}
	m.Shim = "_main/shim/containerd-shim-space-v2_/containerd-shim-space-v2"
	m.SeedRootfs = &seedRootfsEntry{
		Rootfs:  "_main/docker/seed_rootfs/rootfs.ext4",
		Debugfs: "_main/docker/seed_rootfs/debugfs",
		E2fsck:  "_main/docker/seed_rootfs/e2fsck",
	}
	return m
}

func TestKindPluginRefusesExistingCluster(t *testing.T) {
	t.Setenv("SPACE_SYSTEMTEST_DRY_RUN", "")

	clusterExistsCalled := false
	loadCalled := false
	provisionCalled := false
	teardownCalled := false
	p := &kindPlugin{
		root:          t.TempDir(),
		lockClusterFn: func(string) (func(), error) { return func() {}, nil },
		clusterExistsFn: func(context.Context, string) (bool, error) {
			clusterExistsCalled = true
			return true, nil
		},
		loadImagesFn: func(context.Context, *imagesManifest) (*loadedImagesResult, error) {
			loadCalled = true
			return &loadedImagesResult{}, nil
		},
		provisionFn: func(context.Context, string, string, provisionConfig) (bool, error) {
			provisionCalled = true
			return false, nil
		},
		teardownFn: func(context.Context, string, string, string) error {
			teardownCalled = true
			return nil
		},
	}

	manifestBytes, err := json.Marshal(withRequiredArtifacts(imagesManifest{
		RustBuild: "release",
		Images:    []imageEntry{{Tag: "space-api:local", Rlocation: "_main/docker/kind_api_load/tarball.tar"}},
	}))
	if err != nil {
		t.Fatalf("marshal manifest: %v", err)
	}

	_, err = p.CreateFixture(context.Background(), &systemtestpb.CreateRequest{
		Inputs: map[string]*systemtestpb.Value{
			"cluster_name":    {Value: &systemtestpb.Value_Str{Str: "space-local"}},
			"images_manifest": {Value: &systemtestpb.Value_Data{Data: manifestBytes}},
		},
	})
	if status.Code(err) != codes.FailedPrecondition || !strings.Contains(err.Error(), "already exists") {
		t.Fatalf("expected FailedPrecondition for existing cluster, got %v", err)
	}
	if !clusterExistsCalled {
		t.Fatal("expected clusterExistsFn to be called")
	}
	if loadCalled || provisionCalled || teardownCalled {
		t.Fatalf("expected no side effects when cluster exists: load=%v provision=%v teardown=%v", loadCalled, provisionCalled, teardownCalled)
	}
}

func TestKindPluginRollsBackOnProvisionFailure(t *testing.T) {
	t.Setenv("SPACE_SYSTEMTEST_DRY_RUN", "")

	ctx, cancel := context.WithCancel(context.Background())
	teardownCalled := false
	var teardownCtxErr error
	var teardownHasDeadline bool
	var teardownCluster string

	p := &kindPlugin{
		root:            t.TempDir(),
		lockClusterFn:   func(string) (func(), error) { return func() {}, nil },
		clusterExistsFn: func(context.Context, string) (bool, error) { return false, nil },
		loadImagesFn: func(context.Context, *imagesManifest) (*loadedImagesResult, error) {
			return fakeLoadedImages(t), nil
		},
		provisionFn: func(context.Context, string, string, provisionConfig) (bool, error) {
			cancel()
			return true, errors.New("stack timed out")
		},
		teardownFn: func(rbCtx context.Context, _ string, clusterName string, _ string) error {
			teardownCalled = true
			teardownCtxErr = rbCtx.Err()
			_, teardownHasDeadline = rbCtx.Deadline()
			teardownCluster = clusterName
			return nil
		},
	}

	manifestBytes, err := json.Marshal(withRequiredArtifacts(imagesManifest{
		RustBuild: "release",
		Images:    []imageEntry{{Tag: "space-api:local", Rlocation: "_main/docker/kind_api_load/tarball.tar"}},
	}))
	if err != nil {
		t.Fatalf("marshal manifest: %v", err)
	}

	_, err = p.CreateFixture(ctx, &systemtestpb.CreateRequest{
		Inputs: map[string]*systemtestpb.Value{
			"cluster_name":    {Value: &systemtestpb.Value_Str{Str: "space-local"}},
			"images_manifest": {Value: &systemtestpb.Value_Data{Data: manifestBytes}},
		},
	})
	if status.Code(err) != codes.Internal || !strings.Contains(err.Error(), "stack timed out") {
		t.Fatalf("expected original provisioning error, got %v", err)
	}
	if !teardownCalled {
		t.Fatal("expected teardown rollback to run on provisioning failure")
	}
	if teardownCtxErr != nil {
		t.Fatalf("expected fresh non-canceled rollback context, got err=%v", teardownCtxErr)
	}
	if !teardownHasDeadline {
		t.Fatal("expected rollback context to have a bounded timeout")
	}
	if teardownCluster != "space-local" {
		t.Fatalf("expected rollback for space-local, got %q", teardownCluster)
	}
}

func TestKindPluginFailsOnClusterLookupError(t *testing.T) {
	t.Setenv("SPACE_SYSTEMTEST_DRY_RUN", "")

	loadCalled := false
	provisionCalled := false
	teardownCalled := false
	p := &kindPlugin{
		root:          t.TempDir(),
		lockClusterFn: func(string) (func(), error) { return func() {}, nil },
		clusterExistsFn: func(context.Context, string) (bool, error) {
			return false, errors.New("docker daemon unavailable")
		},
		loadImagesFn: func(context.Context, *imagesManifest) (*loadedImagesResult, error) {
			loadCalled = true
			return &loadedImagesResult{}, nil
		},
		provisionFn: func(context.Context, string, string, provisionConfig) (bool, error) {
			provisionCalled = true
			return false, nil
		},
		teardownFn: func(context.Context, string, string, string) error {
			teardownCalled = true
			return nil
		},
	}

	manifestBytes, err := json.Marshal(withRequiredArtifacts(imagesManifest{
		RustBuild: "release",
		Images:    []imageEntry{{Tag: "space-api:local", Rlocation: "_main/docker/kind_api_load/tarball.tar"}},
	}))
	if err != nil {
		t.Fatalf("marshal manifest: %v", err)
	}

	_, err = p.CreateFixture(context.Background(), &systemtestpb.CreateRequest{
		Inputs: map[string]*systemtestpb.Value{
			"cluster_name":    {Value: &systemtestpb.Value_Str{Str: "space-local"}},
			"images_manifest": {Value: &systemtestpb.Value_Data{Data: manifestBytes}},
		},
	})
	if status.Code(err) != codes.Internal || !strings.Contains(err.Error(), "docker daemon unavailable") {
		t.Fatalf("expected Internal lookup error, got %v", err)
	}
	if loadCalled || provisionCalled || teardownCalled {
		t.Fatalf("expected no side effects on cluster lookup error: load=%v provision=%v teardown=%v", loadCalled, provisionCalled, teardownCalled)
	}
}

func TestEmptyInstanceDataDuringCreation(t *testing.T) {
	p := &kindPlugin{}
	ctx := context.Background()

	infoResp, err := p.GetFixtureInfo(ctx, &systemtestpb.GetFixtureInfoRequest{})
	if err != nil {
		t.Fatalf("GetFixtureInfo with empty instance_data returned error: %v", err)
	}
	if infoResp.GetStatus() != systemtestpb.InstanceStatus_INSTANCE_STARTING {
		t.Fatalf("expected INSTANCE_STARTING for empty instance_data, got %v", infoResp.GetStatus())
	}

	if _, err := p.DestroyFixture(ctx, &systemtestpb.DestroyRequest{}); err != nil {
		t.Fatalf("DestroyFixture with empty instance_data returned error: %v", err)
	}
}

func TestKindPluginSkipsRollbackBeforeClusterCreation(t *testing.T) {
	t.Setenv("SPACE_SYSTEMTEST_DRY_RUN", "")

	var observedKubeconfigDir string
	teardownCalled := false
	p := &kindPlugin{
		root:            t.TempDir(),
		lockClusterFn:   func(string) (func(), error) { return func() {}, nil },
		clusterExistsFn: func(context.Context, string) (bool, error) { return false, nil },
		loadImagesFn: func(context.Context, *imagesManifest) (*loadedImagesResult, error) {
			return fakeLoadedImages(t), nil
		},
		provisionFn: func(_ context.Context, _, kubeconfigPath string, _ provisionConfig) (bool, error) {
			observedKubeconfigDir = filepath.Dir(kubeconfigPath)
			return false, errors.New("waiting for precreated cluster: not ready")
		},
		teardownFn: func(context.Context, string, string, string) error {
			teardownCalled = true
			return nil
		},
	}

	manifestBytes, err := json.Marshal(withRequiredArtifacts(imagesManifest{
		RustBuild: "release",
		Images:    []imageEntry{{Tag: "space-api:local", Rlocation: "_main/docker/kind_api_load/tarball.tar"}},
	}))
	if err != nil {
		t.Fatalf("marshal manifest: %v", err)
	}

	_, err = p.CreateFixture(context.Background(), &systemtestpb.CreateRequest{
		Inputs: map[string]*systemtestpb.Value{
			"cluster_name":    {Value: &systemtestpb.Value_Str{Str: "space-local"}},
			"images_manifest": {Value: &systemtestpb.Value_Data{Data: manifestBytes}},
		},
	})
	if status.Code(err) != codes.Internal || !strings.Contains(err.Error(), "not ready") {
		t.Fatalf("expected Internal pre-cluster error, got %v", err)
	}
	if teardownCalled {
		t.Fatal("expected teardown rollback NOT to run when failure occurs before cluster creation")
	}
	if observedKubeconfigDir == "" {
		t.Fatal("expected provisionFn to receive a private kubeconfig path")
	}
	if _, statErr := os.Stat(observedKubeconfigDir); !os.IsNotExist(statErr) {
		t.Fatalf("expected private kubeconfig dir %s to be cleaned up on pre-cluster failure", observedKubeconfigDir)
	}

	if !isClusterCreatingStep([]string{"bazel/systemtest/precreate"}) {
		t.Fatal("precreate must be treated as a cluster-creating step")
	}
	if isClusterCreatingStep([]string{"bazel/systemtest/stack"}) {
		t.Fatal("stack must not be treated as a cluster-creating step")
	}
}

func writeTestTar(t *testing.T, files map[string]string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "image.tar")
	f, err := os.Create(path)
	if err != nil {
		t.Fatalf("create tar: %v", err)
	}
	tw := tar.NewWriter(f)
	for name, body := range files {
		hdr := &tar.Header{Name: name, Mode: 0o644, Size: int64(len(body))}
		if err := tw.WriteHeader(hdr); err != nil {
			t.Fatalf("write tar header: %v", err)
		}
		if _, err := tw.Write([]byte(body)); err != nil {
			t.Fatalf("write tar body: %v", err)
		}
	}
	if err := tw.Close(); err != nil {
		t.Fatalf("close tar writer: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("close tar file: %v", err)
	}
	return path
}

func TestExtractDockerTarballDiffIDs(t *testing.T) {
	hexDigest := strings.Repeat("a1", 32)
	want := []string{"sha256:" + strings.Repeat("b2", 32)}
	cfgJSON := `{"rootfs":{"type":"layers","diff_ids":["` + want[0] + `"]}}`

	dockerSaveTar := writeTestTar(t, map[string]string{
		"manifest.json":     `[{"Config":"` + hexDigest + `.json","RepoTags":["space-kind-node:local"]}]`,
		hexDigest + ".json": cfgJSON,
	})
	got, err := extractDockerTarballDiffIDs(dockerSaveTar)
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("docker save format: got (%v, %v), want (%v, nil)", got, err, want)
	}

	ociTar := writeTestTar(t, map[string]string{
		"manifest.json":             `[{"Config":"blobs/sha256/` + hexDigest + `","RepoTags":["space-kind-node:local"]}]`,
		"blobs/sha256/" + hexDigest: cfgJSON,
	})
	got, err = extractDockerTarballDiffIDs(ociTar)
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("oci blobs format: got (%v, %v), want (%v, nil)", got, err, want)
	}

	badTar := writeTestTar(t, map[string]string{"other.txt": "hello"})
	if _, err := extractDockerTarballDiffIDs(badTar); err == nil {
		t.Fatal("expected error when manifest.json is missing")
	}
}

func TestProvisionLogPathPrefersUndeclaredOutputsDir(t *testing.T) {
	homeDir := t.TempDir()
	t.Setenv("HOME", homeDir)

	outputsDir := t.TempDir()
	t.Setenv("TEST_UNDECLARED_OUTPUTS_DIR", outputsDir)
	got := provisionLogPath("space-local")
	want := filepath.Join(outputsDir, "plugin-provision-space-local.log")
	if got != want {
		t.Fatalf("provisionLogPath with TEST_UNDECLARED_OUTPUTS_DIR = %q, want %q", got, want)
	}

	// Cluster mutex lock must remain host-scoped under kindStateDir().
	wantLockDir := filepath.Join(homeDir, ".space-devbox", "kind")
	if gotStateDir := kindStateDir(); gotStateDir != wantLockDir {
		t.Fatalf("kindStateDir() = %q, want %q", gotStateDir, wantLockDir)
	}

	t.Setenv("TEST_UNDECLARED_OUTPUTS_DIR", "")
	gotFallback := provisionLogPath("space-local")
	wantFallback := filepath.Join(wantLockDir, "plugin-provision-space-local.log")
	if gotFallback != wantFallback {
		t.Fatalf("provisionLogPath fallback = %q, want %q", gotFallback, wantFallback)
	}
}

func TestAcquireClusterLockSerializesAccess(t *testing.T) {
	t.Setenv("HOME", t.TempDir())

	unlock, err := acquireClusterLock("space-lock-test")
	if err != nil {
		t.Fatalf("acquireClusterLock failed: %v", err)
	}

	lockPath := filepath.Join(kindStateDir(), "cluster-space-lock-test.lock")
	probe, err := os.OpenFile(lockPath, os.O_RDWR, 0o600)
	if err != nil {
		unlock()
		t.Fatalf("open lockfile for probe: %v", err)
	}
	defer probe.Close()

	if err := syscall.Flock(int(probe.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); !errors.Is(err, syscall.EWOULDBLOCK) {
		unlock()
		t.Fatalf("expected EWOULDBLOCK while cluster lock is held, got %v", err)
	}

	unlock()

	if err := syscall.Flock(int(probe.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		t.Fatalf("expected lock to be acquirable after unlock, got %v", err)
	}
	_ = syscall.Flock(int(probe.Fd()), syscall.LOCK_UN)
}

func TestDestroyFixtureSkipsTeardownWhenConfigured(t *testing.T) {
	t.Setenv("SPACE_KIND_SKIP_TEARDOWN", "1")

	kubeDir := t.TempDir()
	kubePath := filepath.Join(kubeDir, "kubeconfig")
	if err := os.WriteFile(kubePath, []byte("apiVersion: v1\n"), 0o600); err != nil {
		t.Fatalf("write kubeconfig: %v", err)
	}
	stateBytes, err := json.Marshal(instanceState{
		ClusterName:   "space-local",
		Kubeconfig:    kubePath,
		KubeconfigDir: kubeDir,
		RepoRoot:      "/repo",
		DryRun:        false,
	})
	if err != nil {
		t.Fatalf("marshal state: %v", err)
	}

	teardownCalled := false
	lockCalled := false
	p := &kindPlugin{
		root: t.TempDir(),
		lockClusterFn: func(string) (func(), error) {
			lockCalled = true
			return func() {}, nil
		},
		teardownFn: func(context.Context, string, string, string) error {
			teardownCalled = true
			return nil
		},
	}

	if _, err := p.DestroyFixture(context.Background(), &systemtestpb.DestroyRequest{
		InstanceData: stateBytes,
	}); err != nil {
		t.Fatalf("DestroyFixture failed: %v", err)
	}
	if teardownCalled || lockCalled {
		t.Fatalf("expected teardown and lock to be skipped: teardown=%v lock=%v", teardownCalled, lockCalled)
	}
	if _, err := os.Stat(kubeDir); !os.IsNotExist(err) {
		t.Fatalf("expected kubeconfig dir %s to still be removed", kubeDir)
	}
}

func TestLoadOCIImagesParallel(t *testing.T) {
	images := []imageEntry{
		{Tag: "space-api:local"},
		{Tag: "space-kind-node:local"},
		{Tag: "space-data-plane:local"},
	}
	paths := []string{"/a.tar", "/b.tar", "/c.tar"}

	// Verify concurrent execution and node image ID propagation.
	var inFlight atomic.Int32
	allStarted := make(chan struct{})
	ids, err := loadOCIImagesParallel(context.Background(), images, paths, func(_ context.Context, img imageEntry, _ string) (string, error) {
		if inFlight.Add(1) == int32(len(images)) {
			close(allStarted)
		}
		<-allStarted
		if img.Tag == "space-kind-node:local" {
			return "sha256:node-id", nil
		}
		return "", nil
	})
	if err != nil {
		t.Fatalf("loadOCIImagesParallel failed: %v", err)
	}
	if id := ids["space-kind-node:local"]; id != "sha256:node-id" {
		t.Fatalf("got node image ID %q, want sha256:node-id", id)
	}

	// Verify the originating failure is not masked by a sibling killed on cancel
	// (such as exec.CommandContext returning "signal: killed" in an earlier index).
	rootErr := errors.New("docker load failed")
	_, err = loadOCIImagesParallel(context.Background(), images, paths, func(ctx context.Context, img imageEntry, _ string) (string, error) {
		if img.Tag == "space-data-plane:local" {
			return "", rootErr
		}
		<-ctx.Done()
		return "", errors.New("signal: killed")
	})
	if !errors.Is(err, rootErr) {
		t.Fatalf("got err %v, want %v", err, rootErr)
	}
}

func successfulPrecreate(t *testing.T) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "precreate.done")
	if err := os.WriteFile(path, []byte("0\n"), 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("SPACE_KIND_PRECREATE_DONE_FILE", path)
}

func TestPrecreatedClusterFailurePreservesFirstAttempt(t *testing.T) {
	t.Setenv("SPACE_SYSTEMTEST_DRY_RUN", "")
	t.Setenv("SPACE_KIND_PRECREATED_CLUSTER", "1")
	successfulPrecreate(t)
	root := t.TempDir()
	t.Setenv("TEST_UNDECLARED_OUTPUTS_DIR", root)
	t.Setenv("PATH", root+":"+os.Getenv("PATH"))
	for name, body := range map[string]string{
		"kind": "echo config",
		"infra/space/kind/scripts/check-kind-node-image.sh": "exit 0",
		"bazel/systemtest/stack": `printf '%80000s\n' x
printf 'invalid byte: \377\nfirst stack failure\n'
exit 42`,
	} {
		path := filepath.Join(root, name)
		if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte("#!/bin/sh\n"+body+"\n"), 0755); err != nil {
			t.Fatal(err)
		}
	}
	manifest, err := json.Marshal(withRequiredArtifacts(imagesManifest{
		RustBuild: "release",
		Images:    []imageEntry{{Tag: "space-api:local", Rlocation: "_main/docker/kind_api_load/tarball.tar"}},
	}))
	if err != nil {
		t.Fatal(err)
	}
	req := &systemtestpb.CreateRequest{
		Metadata: &systemtestpb.CreationMetadata{FixtureId: "fixture"},
		Inputs: map[string]*systemtestpb.Value{
			"images_manifest": {Value: &systemtestpb.Value_Data{Data: manifest}},
			"telemetry_mode":  {Value: &systemtestpb.Value_Str{Str: "off"}},
		},
	}
	images := fakeLoadedImages(t)
	var loads int
	p := &kindPlugin{
		root:            root,
		lockClusterFn:   func(string) (func(), error) { return func() {}, nil },
		clusterExistsFn: func(context.Context, string) (bool, error) { return true, nil },
		loadImagesFn: func(context.Context, *imagesManifest) (*loadedImagesResult, error) {
			loads++
			return images, nil
		},
	}
	logPath := filepath.Join(root, "plugin-provision-space-local.log")
	for i, code := range []codes.Code{codes.Internal, codes.FailedPrecondition} {
		req.Metadata.Attempt = uint32(i)
		_, err := p.CreateFixture(context.Background(), req)
		msg := status.Convert(err).Message()
		if status.Code(err) != code || len(msg) > 4096 || !utf8.ValidString(msg) ||
			!strings.Contains(msg, "bazel/systemtest/stack") || !strings.Contains(msg, logPath) ||
			!strings.Contains(msg, "exit status 42") || !strings.HasSuffix(msg, "\nfirst stack failure\n") ||
			strings.Count(msg, "first stack failure") != 1 || strings.Contains(msg, "    x") {
			t.Fatalf("attempt %d: unexpected status (%d bytes): %.512s", i, len(msg), msg)
		}
	}
	log, err := os.ReadFile(logPath)
	if err != nil || loads != 1 || len(log) < 80000 || strings.Count(string(log), "first stack failure") != 1 {
		t.Fatalf("expected one complete failed handoff: %d loads, %d log bytes, %v", loads, len(log), err)
	}
}

func TestKindPluginPrecreatedCluster(t *testing.T) {
	t.Setenv("SPACE_SYSTEMTEST_DRY_RUN", "")
	t.Setenv("SPACE_KIND_PRECREATED_CLUSTER", "1")

	manifestBytes, err := json.Marshal(withRequiredArtifacts(imagesManifest{
		RustBuild: "release",
		Images:    []imageEntry{{Tag: "space-api:local", Rlocation: "_main/docker/kind_api_load/tarball.tar"}},
	}))
	if err != nil {
		t.Fatalf("marshal manifest: %v", err)
	}

	// Refuse receipt-free adoption before looking for a cluster or loading images.
	t.Setenv("SPACE_KIND_PRECREATE_DONE_FILE", "")
	pMissing := &kindPlugin{
		lockClusterFn: func(string) (func(), error) { return func() {}, nil },
		clusterExistsFn: func(context.Context, string) (bool, error) {
			t.Fatal("unexpected cluster lookup")
			return false, nil
		},
	}
	req := &systemtestpb.CreateRequest{
		Inputs: map[string]*systemtestpb.Value{
			"cluster_name":    {Value: &systemtestpb.Value_Str{Str: "space-local"}},
			"images_manifest": {Value: &systemtestpb.Value_Data{Data: manifestBytes}},
		},
	}
	_, err = pMissing.CreateFixture(context.Background(), req)
	if status.Code(err) != codes.FailedPrecondition || !strings.Contains(err.Error(), "SPACE_KIND_PRECREATE_DONE_FILE") {
		t.Fatalf("expected refusal without a precreation receipt, got %v", err)
	}

	// A successful receipt still requires a live cluster.
	successfulPrecreate(t)
	pMissing.clusterExistsFn = func(context.Context, string) (bool, error) { return false, nil }
	pMissing.loadImagesFn = func(context.Context, *imagesManifest) (*loadedImagesResult, error) { return nil, nil }
	_, err = pMissing.CreateFixture(context.Background(), req)
	if status.Code(err) != codes.FailedPrecondition || !strings.Contains(err.Error(), "does not exist") {
		t.Fatalf("expected FailedPrecondition for missing precreated cluster, got %v", err)
	}

	// Existing precreated cluster loads images and forwards precreatedCluster=true
	// plus the generated prebuilt-tarballs.json manifest.
	var sawPrecreated bool
	var sawTarballsManifest string
	srcDir := t.TempDir()
	spacedSrc := filepath.Join(srcDir, "spaced")
	spacedSvcSrc := filepath.Join(srcDir, "spaced-svc")
	if err := os.WriteFile(spacedSrc, []byte("spaced-bin"), 0o755); err != nil {
		t.Fatalf("write fake spaced: %v", err)
	}
	if err := os.WriteFile(spacedSvcSrc, []byte("spaced-svc-bin"), 0o755); err != nil {
		t.Fatalf("write fake spaced-svc: %v", err)
	}
	var sawSeedGuestBinDir string
	var sawShimBin string
	var sawSeedRootfs *seedRootfsPaths
	var sawCfg provisionConfig
	pExists := &kindPlugin{
		lockClusterFn:   func(string) (func(), error) { return func() {}, nil },
		clusterExistsFn: func(context.Context, string) (bool, error) { return true, nil },
		loadImagesFn: func(context.Context, *imagesManifest) (*loadedImagesResult, error) {
			return &loadedImagesResult{
				ServiceTarballs: map[string]string{
					"space-api":    "/abs/space-api.tar",
					"space-worker": "/abs/space-worker.tar",
				},
				SpacedPath:    spacedSrc,
				SpacedSvcPath: spacedSvcSrc,
				ShimPath:      "/abs/containerd-shim-space-v2",
				SeedRootfs: &seedRootfsPaths{
					RootfsPath:  "/abs/rootfs.ext4",
					DebugfsPath: "/abs/debugfs",
					E2fsckPath:  "/abs/e2fsck",
				},
			}, nil
		},
		provisionFn: func(_ context.Context, _, kubeconfigPath string, cfg provisionConfig) (bool, error) {
			sawCfg = cfg
			sawPrecreated = cfg.PrecreatedCluster
			sawShimBin = cfg.ShimBin
			sawTarballsManifest = cfg.PrebuiltTarballsManifest
			sawSeedGuestBinDir = cfg.SeedGuestBinDir
			sawSeedRootfs = cfg.SeedRootfs
			return false, writePrivateFile(kubeconfigPath, []byte("apiVersion: v1\n"))
		},
	}
	resp, err := pExists.CreateFixture(context.Background(), &systemtestpb.CreateRequest{
		Inputs: map[string]*systemtestpb.Value{
			"cluster_name":               {Value: &systemtestpb.Value_Str{Str: "space-local"}},
			"api_max_surge":              {Value: &systemtestpb.Value_Str{Str: "100%"}},
			"nodectl_poll_interval_secs": {Value: &systemtestpb.Value_Str{Str: "5"}},
			"skip_ui":                    {Value: &systemtestpb.Value_Str{Str: "0"}},
			"ci_image_mirror":            {Value: &systemtestpb.Value_Str{Str: "ghcr"}},
			"images_manifest":            {Value: &systemtestpb.Value_Data{Data: manifestBytes}},
		},
	})
	if err != nil {
		t.Fatalf("CreateFixture with precreated cluster failed: %v", err)
	}
	if !sawPrecreated {
		t.Fatal("expected precreatedCluster=true to propagate to provisionFn")
	}
	if sawCfg.RustBuild != "release" || sawCfg.APIMaxSurge != "100%" || sawCfg.NodectlPollIntervalSecs != "5" || sawCfg.SkipUI != "0" || sawCfg.CIImageMirror != "ghcr" {
		t.Fatalf("expected manifest rust_build and kind_cluster settings to reach provisionFn, got %+v", sawCfg)
	}
	if sawTarballsManifest == "" {
		t.Fatal("expected prebuilt tarballs manifest path to propagate to provisionFn")
	}
	if sawSeedGuestBinDir == "" {
		t.Fatal("expected seedGuestBinDir to propagate to provisionFn")
	}
	if sawShimBin != "/abs/containerd-shim-space-v2" {
		t.Fatalf("expected the Bazel-built shim path to propagate to provisionFn, got %q", sawShimBin)
	}
	if sawSeedRootfs == nil || sawSeedRootfs.RootfsPath != "/abs/rootfs.ext4" {
		t.Fatalf("expected seedRootfs to propagate to provisionFn, got %#v", sawSeedRootfs)
	}
	for name, want := range map[string]string{"spaced": "spaced-bin", "spaced-svc": "spaced-svc-bin"} {
		st, err := os.Lstat(filepath.Join(sawSeedGuestBinDir, name))
		if err != nil {
			t.Fatalf("lstat staged %s: %v", name, err)
		}
		if !st.Mode().IsRegular() || st.Mode().Perm()&0o111 == 0 {
			t.Fatalf("expected regular executable %s, got mode %v", name, st.Mode())
		}
		got, err := os.ReadFile(filepath.Join(sawSeedGuestBinDir, name))
		if err != nil || string(got) != want {
			t.Fatalf("staged %s = %q (err=%v), want %q", name, string(got), err, want)
		}
	}
	rawManifest, err := os.ReadFile(sawTarballsManifest)
	if err != nil {
		t.Fatalf("read prebuilt tarballs manifest %s: %v", sawTarballsManifest, err)
	}
	var parsedTarballs map[string]string
	if err := json.Unmarshal(rawManifest, &parsedTarballs); err != nil {
		t.Fatalf("parse prebuilt tarballs manifest: %v", err)
	}
	if parsedTarballs["space-api"] != "/abs/space-api.tar" {
		t.Fatalf("unexpected prebuilt tarballs manifest: %#v", parsedTarballs)
	}
	var state instanceState
	if err := json.Unmarshal(resp.GetInstanceData(), &state); err == nil && state.KubeconfigDir != "" {
		_ = os.RemoveAll(state.KubeconfigDir)
	}
}

func TestWaitPrecreateDone(t *testing.T) {
	dir := t.TempDir()
	doneOK := filepath.Join(dir, "ok.done")
	go func() {
		time.Sleep(50 * time.Millisecond)
		tmp := doneOK + ".tmp"
		if err := os.WriteFile(tmp, []byte("0\n"), 0o644); err == nil {
			_ = os.Rename(tmp, doneOK)
		}
	}()
	if err := waitPrecreateDone(context.Background(), doneOK); err != nil {
		t.Fatalf("waitPrecreateDone(0) failed: %v", err)
	}

	doneFail := filepath.Join(dir, "fail.done")
	if err := os.WriteFile(doneFail, []byte("2\n"), 0o644); err != nil {
		t.Fatalf("write fail.done: %v", err)
	}
	if err := waitPrecreateDone(context.Background(), doneFail); err == nil || !strings.Contains(err.Error(), "2") {
		t.Fatalf("expected failure for status 2, got %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Millisecond)
	defer cancel()
	if err := waitPrecreateDone(ctx, filepath.Join(dir, "missing.done")); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected context.DeadlineExceeded, got %v", err)
	}
}

func TestParseImagesManifestRequiresArtifacts(t *testing.T) {
	parse := func(m imagesManifest) (*imagesManifest, error) {
		raw, err := json.Marshal(m)
		if err != nil {
			t.Fatalf("marshal manifest: %v", err)
		}
		return parseImagesManifest(map[string]*systemtestpb.Value{
			"images_manifest": {Value: &systemtestpb.Value_Data{Data: raw}},
		})
	}
	m, err := parse(withRequiredArtifacts(imagesManifest{RustBuild: "release"}))
	if err != nil {
		t.Fatalf("parseImagesManifest failed: %v", err)
	}
	if m.Shim != "_main/shim/containerd-shim-space-v2_/containerd-shim-space-v2" {
		t.Fatalf("Shim = %q", m.Shim)
	}
	if m.GuestBins.SpacedSvc != "_main/spaced/spaced-svc" || m.SeedRootfs.E2fsck != "_main/docker/seed_rootfs/e2fsck" {
		t.Fatalf("unexpected parsed manifest: %+v %+v", m.GuestBins, m.SeedRootfs)
	}

	for name, mutate := range map[string]func(*imagesManifest){
		"guest_bins":          func(m *imagesManifest) { m.GuestBins = nil },
		"guest_bins.spaced":   func(m *imagesManifest) { m.GuestBins.Spaced = "" },
		"shim":                func(m *imagesManifest) { m.Shim = "" },
		"seed_rootfs":         func(m *imagesManifest) { m.SeedRootfs = nil },
		"seed_rootfs.debugfs": func(m *imagesManifest) { m.SeedRootfs.Debugfs = "" },
		"rust_build":          func(m *imagesManifest) { m.RustBuild = "debug" },
	} {
		broken := withRequiredArtifacts(imagesManifest{RustBuild: "release"})
		mutate(&broken)
		if _, err := parse(broken); err == nil {
			t.Fatalf("expected parseImagesManifest to reject a manifest without %s", name)
		}
	}
}
