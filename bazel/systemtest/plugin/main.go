// Package main implements the `rules_systemtest` CoordinatorPlugin for SPACE's
// local Kind cluster lifecycle.
//
// The plugin loads Bazel-built OCI service image tarballs from runfiles into
// the host Docker daemon, brings up (or reuses) a Kind cluster using SPACE's
// existing `infra/space/kind/scripts/` helpers, emits `systemtest.ports` and
// `space.kind.cluster` outputs (including KUBECONFIG), and tears the cluster
// down cleanly on DestroyFixture.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"

	"github.com/bazelbuild/rules_go/go/runfiles"
	"github.com/hermeticbuild/rules_systemtest/src/proto/systemtestpb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	implID             = "//bazel/systemtest:kind_cluster"
	pluginVersion      = "0.1.0"
	portsSchemaID      = "systemtest.ports"
	kindClusterSchema  = "space.kind.cluster"
	defaultClusterName = "space-local"
	defaultSubstrate   = "direct"
	defaultRustBuild   = "release"
	defaultStorageCred = "none"
	defaultTelemetry   = "otel"
	defaultObsLayout   = "ci"
	defaultAPIHost     = "127.0.0.1"
	defaultAPIPort     = 8080
	defaultDPHost      = "127.0.0.1"
	defaultDPPort      = 8090
)

// imageEntry mirrors one item in `//docker:kind_service_images_manifest`.
type imageEntry struct {
	Tag       string `json:"tag"`
	Rlocation string `json:"rlocation"`
	SHA256    string `json:"sha256"`
}

// imagesManifest mirrors `//docker:kind_service_images_manifest`.
type imagesManifest struct {
	RustBuild string       `json:"rust_build"`
	Images    []imageEntry `json:"images"`
}

// instanceState is serialized into CreateResponse.InstanceData so
// GetFixtureInfo and DestroyFixture stay stateless across restarts.
type instanceState struct {
	ClusterName   string `json:"cluster_name"`
	Substrate     string `json:"substrate"`
	RustBuild     string `json:"rust_build"`
	Kubeconfig    string `json:"kubeconfig"`
	APIURL        string `json:"api_url"`
	DataPlaneURL  string `json:"data_plane_url"`
	RepoRoot      string `json:"repo_root"`
	DryRun        bool   `json:"dry_run,omitempty"`
}

// clusterOutput mirrors the `space.kind.cluster` schema blob.
type clusterOutput struct {
	ClusterName  string `json:"cluster_name"`
	Substrate    string `json:"substrate"`
	Kubeconfig   string `json:"kubeconfig"`
	APIURL       string `json:"api_url"`
	DataPlaneURL string `json:"data_plane_url"`
}

type portEntry struct {
	Name     string `json:"name"`
	Protocol string `json:"protocol"`
	Tunnel   bool   `json:"tunnel"`
	Host     string `json:"host"`
	Port     int    `json:"port"`
}

type portsOutput struct {
	Ports []portEntry `json:"ports"`
}

type kindPlugin struct {
	systemtestpb.UnimplementedCoordinatorPluginServer
	mu sync.Mutex
}

func (p *kindPlugin) DescribePlugin(context.Context, *systemtestpb.Empty) (*systemtestpb.DescribeResponses, error) {
	return &systemtestpb.DescribeResponses{
		Responses: []*systemtestpb.DescribeResponse{
			{
				ImplId:  implID,
				Version: pluginVersion,
				Schemas: map[string]string{
					portsSchemaID:     "{}",
					kindClusterSchema: "{}",
				},
			},
		},
	}, nil
}

func (p *kindPlugin) GetResourcePool(context.Context, *systemtestpb.CreateRequest) (*systemtestpb.ResourcePool, error) {
	return &systemtestpb.ResourcePool{
		PoolId: "local-kvm",
		Resources: []*systemtestpb.ResourceAmount{
			{Name: "kind-cluster", Unit: "count", Quantity: 1},
		},
	}, nil
}

func (p *kindPlugin) GetResourceRequests(context.Context, *systemtestpb.CreateRequest) (*systemtestpb.ResourceRequests, error) {
	return &systemtestpb.ResourceRequests{
		Consumes: []*systemtestpb.ResourcePool{
			{
				PoolId: "local-kvm",
				Resources: []*systemtestpb.ResourceAmount{
					{Name: "kind-cluster", Unit: "count", Quantity: 1},
				},
			},
		},
	}, nil
}

func (p *kindPlugin) CreateFixture(ctx context.Context, req *systemtestpb.CreateRequest) (*systemtestpb.CreateResponse, error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	clusterName := stringInput(req.GetInputs(), "cluster_name", defaultClusterName)
	substrate := stringInput(req.GetInputs(), "substrate", defaultSubstrate)
	rustBuild := stringInput(req.GetInputs(), "rust_build", defaultRustBuild)
	storageCreds := stringInput(req.GetInputs(), "storage_credentials", defaultStorageCred)
	telemetryMode := stringInput(req.GetInputs(), "telemetry_mode", defaultTelemetry)
	obsLayout := stringInput(req.GetInputs(), "observability_layout", defaultObsLayout)

	manifest, err := parseImagesManifest(req.GetInputs())
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "parsing images_manifest: %v", err)
	}

	dryRun := os.Getenv("SPACE_SYSTEMTEST_DRY_RUN") == "1"
	repoRoot, err := resolveRepoRoot(dryRun)
	if err != nil {
		return nil, status.Errorf(codes.FailedPrecondition, "resolving SPACE repo root: %v", err)
	}

	kubeconfigPath := filepath.Join(os.TempDir(), fmt.Sprintf("space-systemtest-%s.kubeconfig", sanitizeFileToken(clusterName)))
	state := instanceState{
		ClusterName:  clusterName,
		Substrate:    substrate,
		RustBuild:    rustBuild,
		Kubeconfig:   kubeconfigPath,
		APIURL:       fmt.Sprintf("http://%s:%d", defaultAPIHost, defaultAPIPort),
		DataPlaneURL: fmt.Sprintf("http://%s:%d", defaultDPHost, defaultDPPort),
		RepoRoot:     repoRoot,
		DryRun:       dryRun,
	}

	if dryRun {
		if err := os.WriteFile(kubeconfigPath, []byte("apiVersion: v1\nkind: Config\n"), 0o600); err != nil {
			return nil, status.Errorf(codes.Internal, "writing dry-run kubeconfig: %v", err)
		}
	} else {
		if err := loadOCIImages(ctx, manifest); err != nil {
			return nil, status.Errorf(codes.Internal, "loading Bazel OCI service images: %v", err)
		}
		if err := provisionKindCluster(ctx, repoRoot, clusterName, substrate, rustBuild, storageCreds, telemetryMode, obsLayout, kubeconfigPath); err != nil {
			return nil, status.Errorf(codes.Internal, "provisioning Kind cluster %q: %v", clusterName, err)
		}
	}

	stateBytes, err := json.Marshal(state)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "encoding instance state: %v", err)
	}
	outputs, err := buildOutputs(state)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "building fixture outputs: %v", err)
	}

	return &systemtestpb.CreateResponse{
		InstanceData: stateBytes,
		Outputs:      outputs,
		Consumed: []*systemtestpb.ResourcePool{
			{
				PoolId: "local-kvm",
				Resources: []*systemtestpb.ResourceAmount{
					{Name: "kind-cluster", Unit: "count", Quantity: 1},
				},
			},
		},
		IdleTimeoutSeconds: 60,
	}, nil
}

func (p *kindPlugin) GetFixtureInfo(ctx context.Context, req *systemtestpb.GetFixtureInfoRequest) (*systemtestpb.GetFixtureInfoResponse, error) {
	var state instanceState
	if err := json.Unmarshal(req.GetInstanceData(), &state); err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "decoding instance data: %v", err)
	}

	healthy := false
	if state.DryRun {
		_, err := os.Stat(state.Kubeconfig)
		healthy = err == nil
	} else {
		healthy = kindClusterExists(ctx, state.ClusterName) && fileExists(state.Kubeconfig)
	}

	if !healthy {
		return &systemtestpb.GetFixtureInfoResponse{
			Status: systemtestpb.InstanceStatus_INSTANCE_DEFUNCT,
		}, nil
	}

	outputs, err := buildOutputs(state)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "building fixture outputs: %v", err)
	}
	return &systemtestpb.GetFixtureInfoResponse{
		Status:  systemtestpb.InstanceStatus_INSTANCE_RUNNING,
		Outputs: outputs,
	}, nil
}

func (p *kindPlugin) IssueAccessCredentials(context.Context, *systemtestpb.IssueAccessCredentialsRequest) (*systemtestpb.IssueAccessCredentialsResponse, error) {
	return &systemtestpb.IssueAccessCredentialsResponse{
		Credentials: map[string]*systemtestpb.Value{},
	}, nil
}

func (p *kindPlugin) ReleaseAccessCredentials(context.Context, *systemtestpb.ReleaseAccessCredentialsRequest) (*systemtestpb.Empty, error) {
	return &systemtestpb.Empty{}, nil
}

func (p *kindPlugin) DestroyFixture(ctx context.Context, req *systemtestpb.DestroyRequest) (*systemtestpb.DestroyResponse, error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	var state instanceState
	if err := json.Unmarshal(req.GetInstanceData(), &state); err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "decoding instance data: %v", err)
	}

	if !state.DryRun && state.RepoRoot != "" && state.ClusterName != "" {
		argv, extraEnv := buildTeardownPlan(state.RepoRoot, state.ClusterName)
		cmd := exec.CommandContext(ctx, argv[0], argv[1:]...)
		cmd.Dir = state.RepoRoot
		cmd.Env = mergeEnv(os.Environ(), extraEnv)
		if out, err := cmd.CombinedOutput(); err != nil {
			return nil, status.Errorf(codes.Internal, "tearing down Kind cluster %q: %v\n%s", state.ClusterName, err, string(out))
		}
	}
	if state.Kubeconfig != "" {
		_ = os.Remove(state.Kubeconfig)
	}
	return &systemtestpb.DestroyResponse{}, nil
}

func stringInput(inputs map[string]*systemtestpb.Value, key, fallback string) string {
	v, ok := inputs[key]
	if !ok || v == nil {
		return fallback
	}
	if s := strings.TrimSpace(v.GetStr()); s != "" {
		return s
	}
	return fallback
}

func parseImagesManifest(inputs map[string]*systemtestpb.Value) (*imagesManifest, error) {
	v, ok := inputs["images_manifest"]
	if !ok || v == nil {
		return &imagesManifest{}, nil
	}
	raw := v.GetData()
	if len(raw) == 0 {
		return &imagesManifest{}, nil
	}
	var m imagesManifest
	if err := json.Unmarshal(raw, &m); err != nil {
		return nil, err
	}
	return &m, nil
}

func buildOutputs(state instanceState) (map[string]*systemtestpb.Value, error) {
	portsJSON, err := json.Marshal(portsOutput{
		Ports: []portEntry{
			{Name: "api", Protocol: "http", Tunnel: false, Host: defaultAPIHost, Port: defaultAPIPort},
			{Name: "data_plane", Protocol: "http", Tunnel: false, Host: defaultDPHost, Port: defaultDPPort},
		},
	})
	if err != nil {
		return nil, err
	}

	clusterJSON, err := json.Marshal(clusterOutput{
		ClusterName:  state.ClusterName,
		Substrate:    state.Substrate,
		Kubeconfig:   state.Kubeconfig,
		APIURL:       state.APIURL,
		DataPlaneURL: state.DataPlaneURL,
	})
	if err != nil {
		return nil, err
	}

	return map[string]*systemtestpb.Value{
		"endpoints": {
			Value: &systemtestpb.Value_SchemaBlob_{
				SchemaBlob: &systemtestpb.Value_SchemaBlob{
					SchemaId: portsSchemaID,
					Contents: portsJSON,
				},
			},
		},
		"cluster": {
			Value: &systemtestpb.Value_SchemaBlob_{
				SchemaBlob: &systemtestpb.Value_SchemaBlob{
					SchemaId: kindClusterSchema,
					Contents: clusterJSON,
				},
			},
		},
	}, nil
}

func loadOCIImages(ctx context.Context, manifest *imagesManifest) error {
	if manifest == nil || len(manifest.Images) == 0 {
		return nil
	}
	rf, err := runfiles.New()
	if err != nil {
		return fmt.Errorf("initializing Bazel runfiles: %w", err)
	}
	for _, img := range manifest.Images {
		tarPath, err := rf.Rlocation(img.Rlocation)
		if err != nil {
			return fmt.Errorf("resolving runfile %q for %s: %w", img.Rlocation, img.Tag, err)
		}
		cmd := exec.CommandContext(ctx, "docker", "load", "-i", tarPath)
		if out, err := cmd.CombinedOutput(); err != nil {
			return fmt.Errorf("docker load -i %s (%s): %w\n%s", tarPath, img.Tag, err, string(out))
		}
	}
	return nil
}

type provisionConfig struct {
	ClusterName         string
	Substrate           string
	RustBuild           string
	StorageCreds        string
	TelemetryMode       string
	ObsLayout           string
	BootstrapTimeout    string
	PrebuiltRustImageID string
	PrebuiltRustSHA     string
}

func buildProvisionPlan(cfg provisionConfig) ([][]string, map[string]string, error) {
	if strings.TrimSpace(cfg.PrebuiltRustImageID) == "" {
		return nil, nil, errors.New("SPACE_KIND_PREBUILT_RUST_IMAGE_ID must be populated from the loaded space-rust-build-kind:local image")
	}
	if strings.TrimSpace(cfg.PrebuiltRustSHA) == "" {
		return nil, nil, errors.New("SPACE_KIND_PREBUILT_RUST_SHA must be populated from the SPACE repository HEAD")
	}
	timeout := cfg.BootstrapTimeout
	if timeout == "" {
		timeout = "1800"
	}
	env := map[string]string{
		"SPACE_KIND_CLUSTER":                 cfg.ClusterName,
		"SPACE_KIND_SUBSTRATE":               cfg.Substrate,
		"SPACE_KIND_RUST_BUILD":              cfg.RustBuild,
		"SPACE_KIND_STORAGE_CREDENTIALS":     cfg.StorageCreds,
		"SPACE_BOOTSTRAP_TIMEOUT":            timeout,
		"SPACE_KIND_TELEMETRY_MODE":          cfg.TelemetryMode,
		"SPACE_KIND_OBSERVABILITY_LAYOUT":    cfg.ObsLayout,
		"SPACE_KIND_RUST_ARTIFACTS":          "prebuilt",
		"SPACE_KIND_PREBUILT_RUST_IMAGE_ID":  cfg.PrebuiltRustImageID,
		"SPACE_KIND_PREBUILT_RUST_SHA":       cfg.PrebuiltRustSHA,
		"SPACE_KIND_PREBUILT_SERVICE_IMAGES": "1",
	}
	steps := [][]string{
		{"bash", "infra/space/kind/scripts/kind-node-image.sh", "ensure"},
		{"bash", "infra/space/kind/scripts/prepare-cluster.sh", "--observability"},
		{"bash", "infra/space/kind/scripts/up.sh"},
	}
	return steps, env, nil
}

func buildTeardownPlan(repoRoot, clusterName string) ([]string, map[string]string) {
	return []string{
			"bash",
			filepath.Join(repoRoot, "infra/space/kind/scripts/teardown.sh"),
		}, map[string]string{
			"SPACE_KIND_CLUSTER": clusterName,
		}
}

func mergeEnv(base []string, overrides map[string]string) []string {
	out := make([]string, 0, len(base)+len(overrides))
	for _, kv := range base {
		k, _, ok := strings.Cut(kv, "=")
		if ok {
			if _, replaced := overrides[k]; replaced {
				continue
			}
		}
		out = append(out, kv)
	}
	for k, v := range overrides {
		out = append(out, k+"="+v)
	}
	return out
}

func inspectPrebuiltRustHandoff(ctx context.Context, repoRoot string) (string, string, error) {
	idOut, err := exec.CommandContext(ctx, "docker", "image", "inspect", "-f", "{{.Id}}", "space-rust-build-kind:local").Output()
	if err != nil {
		return "", "", fmt.Errorf("inspecting space-rust-build-kind:local image ID: %w", err)
	}
	imageID := strings.TrimSpace(string(idOut))
	if imageID == "" {
		return "", "", errors.New("docker image inspect returned empty ID for space-rust-build-kind:local")
	}

	shaOut, err := exec.CommandContext(ctx, "git", "-C", repoRoot, "rev-parse", "HEAD").Output()
	if err != nil {
		return "", "", fmt.Errorf("resolving git HEAD SHA in %s: %w", repoRoot, err)
	}
	gitSHA := strings.TrimSpace(string(shaOut))
	if gitSHA == "" {
		return "", "", errors.New("git rev-parse HEAD returned empty SHA")
	}
	return imageID, gitSHA, nil
}

func provisionKindCluster(
	ctx context.Context,
	repoRoot, clusterName, substrate, rustBuild, storageCreds, telemetryMode, obsLayout, kubeconfigPath string,
) error {
	rustImageID, rustSHA, err := inspectPrebuiltRustHandoff(ctx, repoRoot)
	if err != nil {
		return err
	}

	steps, extraEnv, err := buildProvisionPlan(provisionConfig{
		ClusterName:         clusterName,
		Substrate:           substrate,
		RustBuild:           rustBuild,
		StorageCreds:        storageCreds,
		TelemetryMode:       telemetryMode,
		ObsLayout:           obsLayout,
		BootstrapTimeout:    "1800",
		PrebuiltRustImageID: rustImageID,
		PrebuiltRustSHA:     rustSHA,
	})
	if err != nil {
		return err
	}
	env := mergeEnv(os.Environ(), extraEnv)

	for _, argv := range steps {
		cmd := exec.CommandContext(ctx, argv[0], argv[1:]...)
		cmd.Dir = repoRoot
		cmd.Env = env
		if out, err := cmd.CombinedOutput(); err != nil {
			return fmt.Errorf("running %q: %w\n%s", strings.Join(argv, " "), err, string(out))
		}
	}

	kubeCmd := exec.CommandContext(ctx, "kind", "get", "kubeconfig", "--name", clusterName)
	kubeOut, err := kubeCmd.Output()
	if err != nil {
		return fmt.Errorf("kind get kubeconfig --name %s: %w", clusterName, err)
	}
	if err := os.WriteFile(kubeconfigPath, kubeOut, 0o600); err != nil {
		return fmt.Errorf("writing kubeconfig %s: %w", kubeconfigPath, err)
	}
	return nil
}

func kindClusterExists(ctx context.Context, clusterName string) bool {
	out, err := exec.CommandContext(ctx, "kind", "get", "clusters").Output()
	if err != nil {
		return false
	}
	for _, line := range bytes.Split(out, []byte("\n")) {
		if strings.TrimSpace(string(line)) == clusterName {
			return true
		}
	}
	return false
}

func resolveRepoRoot(dryRun bool) (string, error) {
	candidates := []string{
		os.Getenv("SPACE_REPO_ROOT"),
		os.Getenv("BUILD_WORKSPACE_DIRECTORY"),
	}
	if cwd, err := os.Getwd(); err == nil {
		candidates = append(candidates, cwd)
	}
	for _, start := range candidates {
		if start == "" {
			continue
		}
		dir := start
		for {
			if fileExists(filepath.Join(dir, "infra/space/kind/scripts/up.sh")) {
				return dir, nil
			}
			parent := filepath.Dir(dir)
			if parent == dir {
				break
			}
			dir = parent
		}
	}
	if dryRun {
		return "", nil
	}
	return "", errors.New("set SPACE_REPO_ROOT to the SPACE repository checkout")
}

func fileExists(path string) bool {
	info, err := os.Stat(path)
	return err == nil && !info.IsDir()
}

func sanitizeFileToken(s string) string {
	var b strings.Builder
	for _, r := range s {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_' {
			b.WriteRune(r)
		} else {
			b.WriteByte('_')
		}
	}
	if b.Len() == 0 {
		return "default"
	}
	return b.String()
}

func main() {
	socketPath := flag.String("socket", "", "Unix domain socket path to serve CoordinatorPlugin on")
	flag.Parse()
	if *socketPath == "" {
		fmt.Fprintln(os.Stderr, "kind-plugin: --socket is required")
		os.Exit(2)
	}

	if err := os.MkdirAll(filepath.Dir(*socketPath), 0o755); err != nil {
		fmt.Fprintf(os.Stderr, "kind-plugin: creating socket dir: %v\n", err)
		os.Exit(1)
	}
	_ = os.Remove(*socketPath)

	lis, err := net.Listen("unix", *socketPath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "kind-plugin: listening on %s: %v\n", *socketPath, err)
		os.Exit(1)
	}
	defer lis.Close()

	srv := grpc.NewServer()
	systemtestpb.RegisterCoordinatorPluginServer(srv, &kindPlugin{})
	if err := srv.Serve(lis); err != nil {
		fmt.Fprintf(os.Stderr, "kind-plugin: serving gRPC: %v\n", err)
		os.Exit(1)
	}
}
