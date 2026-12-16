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

	"github.com/hermeticbuild/rules_systemtest/src/proto/systemtestpb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestBuildProvisionAndTeardownPlans(t *testing.T) {
	steps, env, err := buildProvisionPlan(provisionConfig{
		ClusterName:         "space-local",
		Substrate:           "direct",
		RustBuild:           "release",
		StorageCreds:        "static",
		TelemetryMode:       "otel",
		ObsLayout:           "ci",
		BootstrapTimeout:    "1800",
		PrebuiltRustImageID: "sha256:deadbeef",
		PrebuiltRustSHA:     "0123456789abcdef",
	})
	if err != nil {
		t.Fatalf("buildProvisionPlan failed: %v", err)
	}

	wantSteps := [][]string{
		{"bash", "infra/space/kind/scripts/kind-node-image.sh", "ensure"},
		{"bash", "infra/space/kind/scripts/prepare-cluster.sh", "--observability"},
		{"bash", "infra/space/kind/scripts/up.sh"},
	}
	if !reflect.DeepEqual(steps, wantSteps) {
		t.Fatalf("steps = %#v, want %#v", steps, wantSteps)
	}

	offSteps, _, err := buildProvisionPlan(provisionConfig{
		ClusterName:         "space-local",
		Substrate:           "direct",
		RustBuild:           "release",
		StorageCreds:        "static",
		TelemetryMode:       "off",
		ObsLayout:           "ci",
		BootstrapTimeout:    "1800",
		PrebuiltRustImageID: "sha256:deadbeef",
		PrebuiltRustSHA:     "0123456789abcdef",
	})
	if err != nil {
		t.Fatalf("buildProvisionPlan(TelemetryMode=off) failed: %v", err)
	}
	wantOffSteps := [][]string{
		{"bash", "infra/space/kind/scripts/kind-node-image.sh", "ensure"},
		{"bash", "infra/space/kind/scripts/prepare-cluster.sh"},
		{"bash", "infra/space/kind/scripts/up.sh"},
	}
	if !reflect.DeepEqual(offSteps, wantOffSteps) {
		t.Fatalf("offSteps = %#v, want %#v", offSteps, wantOffSteps)
	}

	preSteps, preEnv, err := buildProvisionPlan(provisionConfig{
		ClusterName:              "space-local",
		Substrate:                "direct",
		RustBuild:                "release",
		StorageCreds:             "static",
		TelemetryMode:            "otel",
		ObsLayout:                "ci",
		BootstrapTimeout:         "1800",
		PrebuiltRustImageID:      "sha256:deadbeef",
		PrebuiltRustSHA:          "0123456789abcdef",
		PrebuiltTarballsManifest: "/tmp/prebuilt-tarballs.json",
		PrecreatedCluster:        true,
	})
	if err != nil {
		t.Fatalf("buildProvisionPlan(PrecreatedCluster=true) failed: %v", err)
	}
	wantPreSteps := [][]string{
		{"bash", "infra/space/kind/scripts/up.sh"},
	}
	if !reflect.DeepEqual(preSteps, wantPreSteps) {
		t.Fatalf("precreated steps = %#v, want %#v", preSteps, wantPreSteps)
	}
	if got := preEnv["SPACE_KIND_PREBUILT_TARBALLS_MANIFEST"]; got != "/tmp/prebuilt-tarballs.json" {
		t.Fatalf("SPACE_KIND_PREBUILT_TARBALLS_MANIFEST = %q, want /tmp/prebuilt-tarballs.json", got)
	}

	wantEnv := map[string]string{
		"SPACE_KIND_CLUSTER":                 "space-local",
		"SPACE_KIND_SUBSTRATE":               "direct",
		"SPACE_KIND_RUST_BUILD":              "release",
		"SPACE_KIND_STORAGE_CREDENTIALS":     "static",
		"SPACE_BOOTSTRAP_TIMEOUT":            "1800",
		"SPACE_KIND_TELEMETRY_MODE":          "otel",
		"SPACE_KIND_OBSERVABILITY_LAYOUT":    "ci",
		"SPACE_KIND_RUST_ARTIFACTS":          "prebuilt",
		"SPACE_KIND_PREBUILT_RUST_IMAGE_ID":  "sha256:deadbeef",
		"SPACE_KIND_PREBUILT_RUST_SHA":       "0123456789abcdef",
		"SPACE_KIND_PREBUILT_SERVICE_IMAGES": "1",
	}
	if !reflect.DeepEqual(env, wantEnv) {
		t.Fatalf("env = %#v, want %#v", env, wantEnv)
	}

	guestSteps, guestEnv, err := buildProvisionPlan(provisionConfig{
		ClusterName:              "space-local",
		Substrate:                "direct",
		RustBuild:                "release",
		StorageCreds:             "static",
		TelemetryMode:            "off",
		ObsLayout:                "ci",
		BootstrapTimeout:         "1800",
		PrebuiltTarballsManifest: "/tmp/prebuilt-tarballs.json",
		SeedGuestBinDir:          "/tmp/guest-bins",
		ShimBin:                  "/abs/containerd-shim-space-v2",
		PrecreatedCluster:        true,
	})
	if err != nil {
		t.Fatalf("buildProvisionPlan(SeedGuestBinDir) failed: %v", err)
	}
	if !reflect.DeepEqual(guestSteps, wantPreSteps) {
		t.Fatalf("guestSteps = %#v, want %#v", guestSteps, wantPreSteps)
	}
	if got := guestEnv["SPACE_SEED_GUEST_BIN_DIR"]; got != "/tmp/guest-bins" {
		t.Fatalf("SPACE_SEED_GUEST_BIN_DIR = %q, want /tmp/guest-bins", got)
	}
	if got := guestEnv["SPACE_SHIM_BIN"]; got != "/abs/containerd-shim-space-v2" {
		t.Fatalf("SPACE_SHIM_BIN = %q, want /abs/containerd-shim-space-v2", got)
	}
	for _, legacyKey := range []string{"SPACE_KIND_RUST_ARTIFACTS", "SPACE_KIND_PREBUILT_RUST_IMAGE_ID", "SPACE_KIND_PREBUILT_RUST_SHA"} {
		if _, ok := guestEnv[legacyKey]; ok {
			t.Fatalf("expected %s to be omitted when SeedGuestBinDir is set", legacyKey)
		}
	}

	_, seedEnv, err := buildProvisionPlan(provisionConfig{
		ClusterName:  "space-local",
		Substrate:    "direct",
		RustBuild:    "release",
		StorageCreds: "static",
		SeedRootfs: &seedRootfsPaths{
			RootfsPath:  "/abs/rootfs.ext4",
			DebugfsPath: "/abs/debugfs",
			E2fsckPath:  "/abs/e2fsck",
			SHA256:      "deadbeef0123456789abcdef",
		},
		PrecreatedCluster: true,
	})
	if err != nil {
		t.Fatalf("buildProvisionPlan(SeedRootfs) failed: %v", err)
	}
	if got := seedEnv["SPACE_KIND_PREBUILT_SEED_ROOTFS"]; got != "/abs/rootfs.ext4" {
		t.Fatalf("SPACE_KIND_PREBUILT_SEED_ROOTFS = %q, want /abs/rootfs.ext4", got)
	}
	if got := seedEnv["SPACE_KIND_PREBUILT_SEED_ROOTFS_SHA256"]; got != "deadbeef0123456789abcdef" {
		t.Fatalf("SPACE_KIND_PREBUILT_SEED_ROOTFS_SHA256 = %q, want deadbeef0123456789abcdef", got)
	}
	if got := seedEnv["SPACE_KIND_PREBUILT_SEED_DEBUGFS"]; got != "/abs/debugfs" {
		t.Fatalf("SPACE_KIND_PREBUILT_SEED_DEBUGFS = %q, want /abs/debugfs", got)
	}
	if got := seedEnv["SPACE_KIND_PREBUILT_SEED_E2FSCK"]; got != "/abs/e2fsck" {
		t.Fatalf("SPACE_KIND_PREBUILT_SEED_E2FSCK = %q, want /abs/e2fsck", got)
	}

	if _, _, err := buildProvisionPlan(provisionConfig{PrebuiltRustSHA: "abc"}); err == nil {
		t.Fatal("expected error when PrebuiltRustImageID is empty")
	}
	if _, _, err := buildProvisionPlan(provisionConfig{PrebuiltRustImageID: "sha256:1"}); err == nil {
		t.Fatal("expected error when PrebuiltRustSHA is empty")
	}

	tdArgv, tdEnv := buildTeardownPlan("/repo", "space-local")
	wantTDArgv := []string{"bash", "/repo/infra/space/kind/scripts/teardown.sh"}
	if !reflect.DeepEqual(tdArgv, wantTDArgv) {
		t.Fatalf("teardown argv = %#v, want %#v", tdArgv, wantTDArgv)
	}
	if !reflect.DeepEqual(tdEnv, map[string]string{"SPACE_KIND_CLUSTER": "space-local"}) {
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

	manifestBytes, err := json.Marshal(imagesManifest{
		RustBuild: "release",
		Images: []imageEntry{
			{Tag: "space-api:local", Rlocation: "_main/docker/kind_api_load/tarball.tar", SHA256: "abc123"},
		},
	})
	if err != nil {
		t.Fatalf("marshal manifest: %v", err)
	}

	createResp, err := p.CreateFixture(ctx, &systemtestpb.CreateRequest{
		Inputs: map[string]*systemtestpb.Value{
			"cluster_name":    {Value: &systemtestpb.Value_Str{Str: "space-unit-test"}},
			"substrate":       {Value: &systemtestpb.Value_Str{Str: "direct"}},
			"rust_build":      {Value: &systemtestpb.Value_Str{Str: "release"}},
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
	if co.ClusterName != "space-unit-test" || co.Substrate != "direct" {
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

func makeFakeRepoRoot(t *testing.T) string {
	t.Helper()
	repoRoot := t.TempDir()
	scriptPath := filepath.Join(repoRoot, "infra", "space", "kind", "scripts", "up.sh")
	if err := os.MkdirAll(filepath.Dir(scriptPath), 0o755); err != nil {
		t.Fatalf("mkdir fake repo root: %v", err)
	}
	if err := os.WriteFile(scriptPath, []byte("#!/usr/bin/env bash\n"), 0o755); err != nil {
		t.Fatalf("write fake up.sh: %v", err)
	}
	return repoRoot
}

func TestKindPluginRefusesExistingCluster(t *testing.T) {
	t.Setenv("SPACE_SYSTEMTEST_DRY_RUN", "")
	t.Setenv("SPACE_REPO_ROOT", makeFakeRepoRoot(t))

	clusterExistsCalled := false
	loadCalled := false
	provisionCalled := false
	teardownCalled := false
	p := &kindPlugin{
		lockClusterFn: func(string) (func(), error) { return func() {}, nil },
		clusterExistsFn: func(context.Context, string) (bool, error) {
			clusterExistsCalled = true
			return true, nil
		},
		loadImagesFn: func(context.Context, *imagesManifest) (*loadedImagesResult, error) {
			loadCalled = true
			return &loadedImagesResult{}, nil
		},
		provisionFn: func(context.Context, string, string, string, string, string, string, string, string, string, string, string, string, *seedRootfsPaths, bool) (bool, error) {
			provisionCalled = true
			return false, nil
		},
		teardownFn: func(context.Context, string, string, string) error {
			teardownCalled = true
			return nil
		},
	}

	manifestBytes, err := json.Marshal(imagesManifest{
		RustBuild: "release",
		Images:    []imageEntry{{Tag: "space-api:local", Rlocation: "_main/docker/kind_api_load/tarball.tar"}},
	})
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
	t.Setenv("SPACE_REPO_ROOT", makeFakeRepoRoot(t))

	ctx, cancel := context.WithCancel(context.Background())
	teardownCalled := false
	var teardownCtxErr error
	var teardownHasDeadline bool
	var teardownCluster string

	p := &kindPlugin{
		lockClusterFn:   func(string) (func(), error) { return func() {}, nil },
		clusterExistsFn: func(context.Context, string) (bool, error) { return false, nil },
		loadImagesFn: func(context.Context, *imagesManifest) (*loadedImagesResult, error) {
			return &loadedImagesResult{RustImageID: "sha256:abc"}, nil
		},
		provisionFn: func(context.Context, string, string, string, string, string, string, string, string, string, string, string, string, *seedRootfsPaths, bool) (bool, error) {
			cancel()
			return true, errors.New("tilt up timed out")
		},
		teardownFn: func(rbCtx context.Context, _ string, clusterName string, _ string) error {
			teardownCalled = true
			teardownCtxErr = rbCtx.Err()
			_, teardownHasDeadline = rbCtx.Deadline()
			teardownCluster = clusterName
			return nil
		},
	}

	manifestBytes, err := json.Marshal(imagesManifest{
		RustBuild: "release",
		Images:    []imageEntry{{Tag: "space-api:local", Rlocation: "_main/docker/kind_api_load/tarball.tar"}},
	})
	if err != nil {
		t.Fatalf("marshal manifest: %v", err)
	}

	_, err = p.CreateFixture(ctx, &systemtestpb.CreateRequest{
		Inputs: map[string]*systemtestpb.Value{
			"cluster_name":    {Value: &systemtestpb.Value_Str{Str: "space-local"}},
			"images_manifest": {Value: &systemtestpb.Value_Data{Data: manifestBytes}},
		},
	})
	if status.Code(err) != codes.Internal || !strings.Contains(err.Error(), "tilt up timed out") {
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
	t.Setenv("SPACE_REPO_ROOT", makeFakeRepoRoot(t))

	loadCalled := false
	provisionCalled := false
	teardownCalled := false
	p := &kindPlugin{
		lockClusterFn: func(string) (func(), error) { return func() {}, nil },
		clusterExistsFn: func(context.Context, string) (bool, error) {
			return false, errors.New("docker daemon unavailable")
		},
		loadImagesFn: func(context.Context, *imagesManifest) (*loadedImagesResult, error) {
			loadCalled = true
			return &loadedImagesResult{}, nil
		},
		provisionFn: func(context.Context, string, string, string, string, string, string, string, string, string, string, string, string, *seedRootfsPaths, bool) (bool, error) {
			provisionCalled = true
			return false, nil
		},
		teardownFn: func(context.Context, string, string, string) error {
			teardownCalled = true
			return nil
		},
	}

	manifestBytes, err := json.Marshal(imagesManifest{
		RustBuild: "release",
		Images:    []imageEntry{{Tag: "space-api:local", Rlocation: "_main/docker/kind_api_load/tarball.tar"}},
	})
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
	t.Setenv("SPACE_REPO_ROOT", makeFakeRepoRoot(t))

	var observedKubeconfigDir string
	var observedRustImageID string
	teardownCalled := false
	p := &kindPlugin{
		lockClusterFn:   func(string) (func(), error) { return func() {}, nil },
		clusterExistsFn: func(context.Context, string) (bool, error) { return false, nil },
		loadImagesFn: func(context.Context, *imagesManifest) (*loadedImagesResult, error) {
			return &loadedImagesResult{RustImageID: "sha256:loaded"}, nil
		},
		provisionFn: func(_ context.Context, _, _, _, _, _, _, _, kubeconfigPath, rustImageID, _, _, _ string, _ *seedRootfsPaths, _ bool) (bool, error) {
			observedKubeconfigDir = filepath.Dir(kubeconfigPath)
			observedRustImageID = rustImageID
			return false, errors.New("inspecting space-rust-build-kind:local image ID: not found")
		},
		teardownFn: func(context.Context, string, string, string) error {
			teardownCalled = true
			return nil
		},
	}

	manifestBytes, err := json.Marshal(imagesManifest{
		RustBuild: "release",
		Images:    []imageEntry{{Tag: "space-api:local", Rlocation: "_main/docker/kind_api_load/tarball.tar"}},
	})
	if err != nil {
		t.Fatalf("marshal manifest: %v", err)
	}

	_, err = p.CreateFixture(context.Background(), &systemtestpb.CreateRequest{
		Inputs: map[string]*systemtestpb.Value{
			"cluster_name":    {Value: &systemtestpb.Value_Str{Str: "space-local"}},
			"images_manifest": {Value: &systemtestpb.Value_Data{Data: manifestBytes}},
		},
	})
	if status.Code(err) != codes.Internal || !strings.Contains(err.Error(), "space-rust-build-kind:local") {
		t.Fatalf("expected Internal inspection error, got %v", err)
	}
	if teardownCalled {
		t.Fatal("expected teardown rollback NOT to run when failure occurs before cluster creation")
	}
	if observedKubeconfigDir == "" {
		t.Fatal("expected provisionFn to receive a private kubeconfig path")
	}
	if observedRustImageID != "sha256:loaded" {
		t.Fatalf("expected loaded rust image ID to propagate to provisionFn, got %q", observedRustImageID)
	}
	if _, statErr := os.Stat(observedKubeconfigDir); !os.IsNotExist(statErr) {
		t.Fatalf("expected private kubeconfig dir %s to be cleaned up on pre-cluster failure", observedKubeconfigDir)
	}

	if isClusterCreatingStep([]string{"bash", "infra/space/kind/scripts/kind-node-image.sh", "ensure"}) {
		t.Fatal("kind-node-image.sh ensure must not be treated as a cluster-creating step")
	}
	if !isClusterCreatingStep([]string{"bash", "infra/space/kind/scripts/prepare-cluster.sh", "--observability"}) {
		t.Fatal("prepare-cluster.sh must be treated as a cluster-creating step")
	}
	if !isClusterCreatingStep([]string{"bash", "infra/space/kind/scripts/up.sh"}) {
		t.Fatal("up.sh must be treated as a cluster-creating step")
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
		"manifest.json":     `[{"Config":"` + hexDigest + `.json","RepoTags":["space-rust-build-kind:local"]}]`,
		hexDigest + ".json": cfgJSON,
	})
	got, err := extractDockerTarballDiffIDs(dockerSaveTar)
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("docker save format: got (%v, %v), want (%v, nil)", got, err, want)
	}

	ociTar := writeTestTar(t, map[string]string{
		"manifest.json":             `[{"Config":"blobs/sha256/` + hexDigest + `","RepoTags":["space-rust-build-kind:local"]}]`,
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
		{Tag: rustBuildKindTag},
		{Tag: "space-data-plane:local"},
	}
	paths := []string{"/a.tar", "/b.tar", "/c.tar"}

	// Verify concurrent execution and rust image ID propagation.
	var inFlight atomic.Int32
	allStarted := make(chan struct{})
	id, err := loadOCIImagesParallel(context.Background(), images, paths, func(_ context.Context, img imageEntry, _ string) (string, error) {
		if inFlight.Add(1) == int32(len(images)) {
			close(allStarted)
		}
		<-allStarted
		if img.Tag == rustBuildKindTag {
			return "sha256:rust-id", nil
		}
		return "", nil
	})
	if err != nil {
		t.Fatalf("loadOCIImagesParallel failed: %v", err)
	}
	if id != "sha256:rust-id" {
		t.Fatalf("got rust image ID %q, want sha256:rust-id", id)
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

func TestKindPluginPrecreatedCluster(t *testing.T) {
	t.Setenv("SPACE_SYSTEMTEST_DRY_RUN", "")
	t.Setenv("SPACE_KIND_PRECREATED_CLUSTER", "1")
	t.Setenv("SPACE_REPO_ROOT", makeFakeRepoRoot(t))

	manifestBytes, err := json.Marshal(imagesManifest{
		RustBuild: "release",
		Images:    []imageEntry{{Tag: "space-api:local", Rlocation: "_main/docker/kind_api_load/tarball.tar"}},
	})
	if err != nil {
		t.Fatalf("marshal manifest: %v", err)
	}

	// Missing precreated cluster fails with FailedPrecondition.
	pMissing := &kindPlugin{
		lockClusterFn:   func(string) (func(), error) { return func() {}, nil },
		clusterExistsFn: func(context.Context, string) (bool, error) { return false, nil },
	}
	_, err = pMissing.CreateFixture(context.Background(), &systemtestpb.CreateRequest{
		Inputs: map[string]*systemtestpb.Value{
			"cluster_name":    {Value: &systemtestpb.Value_Str{Str: "space-local"}},
			"images_manifest": {Value: &systemtestpb.Value_Data{Data: manifestBytes}},
		},
	})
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
		provisionFn: func(_ context.Context, _, _, _, _, _, _, _, kubeconfigPath, _, tarballsManifest, seedGuestBinDir, shimBin string, seedRootfs *seedRootfsPaths, precreated bool) (bool, error) {
			sawPrecreated = precreated
			sawShimBin = shimBin
			sawTarballsManifest = tarballsManifest
			sawSeedGuestBinDir = seedGuestBinDir
			sawSeedRootfs = seedRootfs
			return false, writePrivateFile(kubeconfigPath, []byte("apiVersion: v1\n"))
		},
	}
	resp, err := pExists.CreateFixture(context.Background(), &systemtestpb.CreateRequest{
		Inputs: map[string]*systemtestpb.Value{
			"cluster_name":    {Value: &systemtestpb.Value_Str{Str: "space-local"}},
			"images_manifest": {Value: &systemtestpb.Value_Data{Data: manifestBytes}},
		},
	})
	if err != nil {
		t.Fatalf("CreateFixture with precreated cluster failed: %v", err)
	}
	if !sawPrecreated {
		t.Fatal("expected precreatedCluster=true to propagate to provisionFn")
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

func TestParseImagesManifestReadsShim(t *testing.T) {
	const shimRlocation = "_main/shim/containerd-shim-space-v2_/containerd-shim-space-v2"
	m, err := parseImagesManifest(map[string]*systemtestpb.Value{
		"images_manifest": {Value: &systemtestpb.Value_Data{Data: []byte(
			`{"rust_build": "release", "shim": "` + shimRlocation + `", "images": []}`,
		)}},
	})
	if err != nil {
		t.Fatalf("parseImagesManifest failed: %v", err)
	}
	if m.Shim != shimRlocation {
		t.Fatalf("Shim = %q, want %q", m.Shim, shimRlocation)
	}
}
