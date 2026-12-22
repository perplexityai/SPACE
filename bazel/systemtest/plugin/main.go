// Package main implements the `rules_systemtest` CoordinatorPlugin for SPACE's
// local Kind cluster lifecycle.
//
// The plugin verifies OCI tarballs, starts an isolated Kind stack from
// runfiles, supervises its local forwards and tears down owned resources.
package main

import (
	"archive/tar"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"syscall"
	"time"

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

// guestBinsEntry mirrors the optional `guest_bins` field in
// `//docker:kind_service_images_manifest`.
type guestBinsEntry struct {
	Spaced    string `json:"spaced"`
	SpacedSvc string `json:"spaced_svc"`
}

// seedRootfsEntry mirrors the required `seed_rootfs` field in
// `//docker:kind_service_images_manifest`.
type seedRootfsEntry struct {
	Rootfs  string `json:"rootfs"`
	Debugfs string `json:"debugfs"`
	E2fsck  string `json:"e2fsck"`
	SHA256  string `json:"sha256,omitempty"`
}

// seedRootfsPaths holds resolved host paths for the Bazel-built seed rootfs
// and optional hermetic e2fsprogs helpers passed to `build-seed.sh`.
type seedRootfsPaths struct {
	RootfsPath  string
	DebugfsPath string
	E2fsckPath  string
	SHA256      string
}

// imagesManifest mirrors `//docker:kind_service_images_manifest`.
type imagesManifest struct {
	RustBuild string          `json:"rust_build"`
	GuestBins *guestBinsEntry `json:"guest_bins"`
	// Shim is the rlocation of `//shim:containerd-shim-space-v2`.
	Shim       string           `json:"shim"`
	SeedRootfs *seedRootfsEntry `json:"seed_rootfs"`
	Images     []imageEntry     `json:"images"`
}

// instanceState is serialized into CreateResponse.InstanceData so
// GetFixtureInfo and DestroyFixture stay stateless across restarts.
type instanceState struct {
	ClusterName   string `json:"cluster_name"`
	Substrate     string `json:"substrate"`
	RustBuild     string `json:"rust_build"`
	StorageCreds  string `json:"storage_credentials,omitempty"`
	TelemetryMode string `json:"telemetry_mode,omitempty"`
	Kubeconfig    string `json:"kubeconfig"`
	KubeconfigDir string `json:"kubeconfig_dir,omitempty"`
	APIURL        string `json:"api_url"`
	DataPlaneURL  string `json:"data_plane_url"`
	RepoRoot      string `json:"repo_root"`
	DryRun        bool   `json:"dry_run,omitempty"`
}

// clusterOutput mirrors the `space.kind.cluster` schema blob.
// The runner exports every field to the test, so the test reads the settings
// the cluster was brought up with instead of repeating them in its env.
type clusterOutput struct {
	ClusterName        string `json:"cluster_name"`
	Substrate          string `json:"substrate"`
	RustBuild          string `json:"rust_build"`
	StorageCredentials string `json:"storage_credentials"`
	TelemetryMode      string `json:"telemetry_mode"`
	Kubeconfig         string `json:"kubeconfig"`
	APIURL             string `json:"api_url"`
	DataPlaneURL       string `json:"data_plane_url"`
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

type loadedImagesResult struct {
	NodeEnv         map[string]string
	ServiceTarballs map[string]string
	SpacedPath      string
	SpacedSvcPath   string
	ShimPath        string
	SeedRootfs      *seedRootfsPaths
}

type kindPlugin struct {
	systemtestpb.UnimplementedCoordinatorPluginServer
	mu       sync.Mutex
	root     string
	services map[string]*fixtureServices
	// Protected by mu. A CI handoff belongs to this plugin's lifetime, not
	// to an individual CreateFixture RPC. Never replay a failed deployment.
	failedHandoffs map[string]error

	// Optional test hooks; nil falls back to the real host implementations.
	lockClusterFn   func(clusterName string) (func(), error)
	clusterExistsFn func(ctx context.Context, clusterName string) (bool, error)
	loadImagesFn    func(ctx context.Context, manifest *imagesManifest) (*loadedImagesResult, error)
	provisionFn     func(ctx context.Context, repoRoot, kubeconfigPath string, cfg provisionConfig) (bool, error)
	teardownFn      func(ctx context.Context, repoRoot, clusterName, kubeconfigPath string) error
}

func (p *kindPlugin) lockCluster(clusterName string) (func(), error) {
	if p.lockClusterFn != nil {
		return p.lockClusterFn(clusterName)
	}
	return acquireClusterLock(clusterName)
}

func (p *kindPlugin) clusterExists(ctx context.Context, clusterName string) (bool, error) {
	if p.clusterExistsFn != nil {
		return p.clusterExistsFn(ctx, clusterName)
	}
	return kindClusterExists(ctx, clusterName)
}

func (p *kindPlugin) loadImages(ctx context.Context, manifest *imagesManifest) (*loadedImagesResult, error) {
	if p.loadImagesFn != nil {
		return p.loadImagesFn(ctx, manifest)
	}
	return loadOCIImages(ctx, manifest)
}

func (p *kindPlugin) provision(ctx context.Context, repoRoot, kubeconfigPath string, cfg provisionConfig, nodeEnv map[string]string) (bool, error) {
	if p.provisionFn != nil {
		return p.provisionFn(ctx, repoRoot, kubeconfigPath, cfg)
	}
	return p.provisionKindCluster(ctx, repoRoot, kubeconfigPath, cfg, nodeEnv)
}

func (p *kindPlugin) teardown(ctx context.Context, repoRoot, clusterName, kubeconfigPath string) error {
	if p.teardownFn != nil {
		return p.teardownFn(ctx, repoRoot, clusterName, kubeconfigPath)
	}
	return teardownKindCluster(ctx, repoRoot, clusterName, kubeconfigPath)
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

	inputs := req.GetInputs()
	clusterName := stringInput(inputs, "cluster_name", defaultClusterName)
	substrate := stringInput(inputs, "substrate", defaultSubstrate)
	storageCreds := stringInput(inputs, "storage_credentials", defaultStorageCred)
	telemetryMode := stringInput(inputs, "telemetry_mode", defaultTelemetry)
	obsLayout := stringInput(inputs, "observability_layout", defaultObsLayout)

	manifest, err := parseImagesManifest(inputs)
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "parsing images_manifest: %v", err)
	}
	// The manifest's binaries were built in this mode, so it is the only
	// source of the mode bring-up and the test are told.
	rustBuild := manifest.RustBuild
	if rustBuild == "" {
		rustBuild = defaultRustBuild
	}

	dryRun := os.Getenv("SPACE_SYSTEMTEST_DRY_RUN") == "1"
	repoRoot := p.root
	kubeconfigDir, err := os.MkdirTemp(os.Getenv("TEST_TMPDIR"), fmt.Sprintf("space-systemtest-%s-*", sanitizeFileToken(clusterName)))
	if err != nil {
		return nil, status.Errorf(codes.Internal, "creating private kubeconfig directory: %v", err)
	}
	cleanupKubeconfigDir := true
	defer func() {
		if cleanupKubeconfigDir {
			_ = os.RemoveAll(kubeconfigDir)
		}
	}()
	kubeconfigPath := filepath.Join(kubeconfigDir, "kubeconfig")
	state := instanceState{
		ClusterName:   clusterName,
		Substrate:     substrate,
		RustBuild:     rustBuild,
		StorageCreds:  storageCreds,
		TelemetryMode: telemetryMode,
		Kubeconfig:    kubeconfigPath,
		KubeconfigDir: kubeconfigDir,
		APIURL:        fmt.Sprintf("http://%s:%d", defaultAPIHost, defaultAPIPort),
		DataPlaneURL:  fmt.Sprintf("http://%s:%d", defaultDPHost, defaultDPPort),
		RepoRoot:      repoRoot,
		DryRun:        dryRun,
	}

	if dryRun {
		if err := writePrivateFile(kubeconfigPath, []byte("apiVersion: v1\nkind: Config\n")); err != nil {
			return nil, status.Errorf(codes.Internal, "writing dry-run kubeconfig: %v", err)
		}
	} else {
		unlock, err := p.lockCluster(clusterName)
		if err != nil {
			return nil, status.Errorf(codes.Internal, "acquiring cluster lock for %q: %v", clusterName, err)
		}
		defer unlock()

		precreatedCluster := os.Getenv("SPACE_KIND_PRECREATED_CLUSTER") == "1"
		precreateDoneFile := strings.TrimSpace(os.Getenv("SPACE_KIND_PRECREATE_DONE_FILE"))
		if cause := p.failedHandoffs[clusterName]; precreatedCluster && cause != nil {
			return nil, provisionStatus(codes.FailedPrecondition, fmt.Sprintf(
				"refusing to redeploy precreated Kind cluster %q after failed provisioning; first error: %v", clusterName, cause))
		}

		var loaded *loadedImagesResult
		if precreatedCluster {
			// The producer runs host mount and storage preflight. Node
			// image IDs alone do not establish that a cluster is safe to use.
			if precreateDoneFile == "" {
				return nil, status.Error(codes.FailedPrecondition,
					"SPACE_KIND_PRECREATED_CLUSTER=1 requires SPACE_KIND_PRECREATE_DONE_FILE from this run's :precreate")
			}
			// Overlap verifying/loading OCI tarballs with waiting for the
			// background cluster precreation to finish.
			subCtx, subCancel := context.WithCancel(ctx)
			defer subCancel()
			var (
				waitErr error
				loadErr error
				wg      sync.WaitGroup
			)
			loadStart := time.Now()
			wg.Add(2)
			go func() {
				defer wg.Done()
				if err := waitPrecreateDone(subCtx, precreateDoneFile); err != nil {
					waitErr = err
					subCancel()
				}
			}()
			go func() {
				defer wg.Done()
				res, err := p.loadImages(subCtx, manifest)
				if err != nil {
					loadErr = err
					subCancel()
					return
				}
				loaded = res
			}()
			wg.Wait()
			if loadErr != nil && (waitErr == nil || errors.Is(waitErr, context.Canceled)) {
				return nil, status.Errorf(codes.Internal, "loading Bazel OCI service images: %v", loadErr)
			}
			if waitErr != nil {
				return nil, status.Errorf(codes.FailedPrecondition, "waiting for precreated Kind cluster %q: %v", clusterName, waitErr)
			}
			if loadErr != nil {
				return nil, status.Errorf(codes.Internal, "loading Bazel OCI service images: %v", loadErr)
			}
			log.Printf("prepared Bazel OCI service images and precreated cluster %q in %s", clusterName, time.Since(loadStart).Round(time.Millisecond))

			exists, err := p.clusterExists(ctx, clusterName)
			if err != nil {
				return nil, status.Errorf(codes.Internal, "checking existing Kind clusters: %v", err)
			}
			if !exists {
				return nil, status.Errorf(
					codes.FailedPrecondition,
					"SPACE_KIND_PRECREATED_CLUSTER=1 was set, but Kind cluster %q does not exist",
					clusterName,
				)
			}
		} else {
			exists, err := p.clusterExists(ctx, clusterName)
			if err != nil {
				return nil, status.Errorf(codes.Internal, "checking existing Kind clusters: %v", err)
			}
			if exists {
				return nil, status.Errorf(
					codes.FailedPrecondition,
					"Kind cluster %q already exists; refusing to hijack or reuse an unowned cluster (delete it first with 'kind delete cluster --name %s')",
					clusterName,
					clusterName,
				)
			}
			loadStart := time.Now()
			loaded, err = p.loadImages(ctx, manifest)
			if err != nil {
				return nil, status.Errorf(codes.Internal, "loading Bazel OCI service images: %v", err)
			}
			log.Printf("prepared Bazel OCI service images for %q in %s", clusterName, time.Since(loadStart).Round(time.Millisecond))
		}

		var nodeEnv map[string]string
		var tarballsManifestPath string
		var seedGuestBinDir string
		var shimBin string
		var seedRootfs *seedRootfsPaths
		if loaded != nil {
			nodeEnv = loaded.NodeEnv
			if len(loaded.ServiceTarballs) > 0 {
				tarballsJSON, err := json.MarshalIndent(loaded.ServiceTarballs, "", "  ")
				if err != nil {
					return nil, status.Errorf(codes.Internal, "encoding prebuilt tarballs manifest: %v", err)
				}
				tarballsManifestPath = filepath.Join(kubeconfigDir, "prebuilt-tarballs.json")
				if err := writePrivateFile(tarballsManifestPath, append(tarballsJSON, '\n')); err != nil {
					return nil, status.Errorf(codes.Internal, "writing prebuilt tarballs manifest: %v", err)
				}
			}
			seedGuestBinDir = filepath.Join(kubeconfigDir, "guest-bins")
			if err := stageGuestBinDir(seedGuestBinDir, loaded.SpacedPath, loaded.SpacedSvcPath); err != nil {
				return nil, status.Errorf(codes.Internal, "staging guest binaries: %v", err)
			}
			shimBin = loaded.ShimPath
			seedRootfs = loaded.SeedRootfs
		}

		provisionStart := time.Now()
		clusterTouched, err := p.provision(ctx, repoRoot, kubeconfigPath, provisionConfig{
			ClusterName:              clusterName,
			Substrate:                substrate,
			RustBuild:                rustBuild,
			StorageCreds:             storageCreds,
			TelemetryMode:            telemetryMode,
			ObsLayout:                obsLayout,
			APIMaxSurge:              stringInput(inputs, "api_max_surge", ""),
			NodectlPollIntervalSecs:  stringInput(inputs, "nodectl_poll_interval_secs", ""),
			SkipUI:                   stringInput(inputs, "skip_ui", ""),
			CIImageMirror:            stringInput(inputs, "ci_image_mirror", ""),
			PrebuiltTarballsManifest: tarballsManifestPath,
			SeedGuestBinDir:          seedGuestBinDir,
			ShimBin:                  shimBin,
			SeedRootfs:               seedRootfs,
			PrecreatedCluster:        precreatedCluster,
		}, nodeEnv)
		log.Printf("provisioned Kind cluster %q (precreated=%t) in %s (err=%v)", clusterName, precreatedCluster, time.Since(provisionStart).Round(time.Millisecond), err)
		if err != nil {
			// The coordinator retries CreateFixture once. Unlike a cluster we
			// created and can roll back, this external cluster may already have
			// Jobs, CA material and an SSH secret for the discarded seed.
			if precreatedCluster {
				if p.failedHandoffs == nil {
					p.failedHandoffs = make(map[string]error)
				}
				p.failedHandoffs[clusterName] = err
			}
			if clusterTouched {
				rollbackCtx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
				defer cancel()
				if rbErr := p.teardown(rollbackCtx, repoRoot, clusterName, kubeconfigPath); rbErr != nil {
					log.Printf("rollback of failed Kind cluster %q failed: %v", clusterName, rbErr)
				}
			}
			return nil, provisionStatus(codes.Internal, fmt.Sprintf("provisioning Kind cluster %q: %v", clusterName, err))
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

	cleanupKubeconfigDir = false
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
	// The coordinator persists a Creating fixture record with empty instance_data
	// before invoking CreateFixture and immediately begins polling GetFixtureInfo.
	// Returning an RPC error here exhausts the coordinator poller's consecutive
	// failure budget while Kind provisioning is still in flight, shutting down the
	// allocator and stranding the lease in PENDING until timeout.
	if len(req.GetInstanceData()) == 0 {
		return &systemtestpb.GetFixtureInfoResponse{
			Status: systemtestpb.InstanceStatus_INSTANCE_STARTING,
		}, nil
	}

	var state instanceState
	if err := json.Unmarshal(req.GetInstanceData(), &state); err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "decoding instance data: %v", err)
	}

	healthy := false
	if state.DryRun {
		_, err := os.Stat(state.Kubeconfig)
		healthy = err == nil
	} else {
		exists, err := p.clusterExists(ctx, state.ClusterName)
		healthy = err == nil && exists && fileExists(state.Kubeconfig)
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

	if len(req.GetInstanceData()) == 0 {
		return &systemtestpb.DestroyResponse{}, nil
	}

	var state instanceState
	if err := json.Unmarshal(req.GetInstanceData(), &state); err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "decoding instance data: %v", err)
	}

	if svc := p.services[state.Kubeconfig]; svc != nil {
		svc.stop()
		delete(p.services, state.Kubeconfig)
	}
	if !state.DryRun && state.RepoRoot != "" && state.ClusterName != "" {
		if os.Getenv("SPACE_KIND_SKIP_TEARDOWN") == "1" {
			log.Printf("skipping teardown of Kind cluster %q on ephemeral runner (SPACE_KIND_SKIP_TEARDOWN=1)", state.ClusterName)
		} else {
			unlock, err := p.lockCluster(state.ClusterName)
			if err != nil {
				return nil, status.Errorf(codes.Internal, "acquiring cluster lock for %q: %v", state.ClusterName, err)
			}
			defer unlock()
			if err := p.teardown(ctx, state.RepoRoot, state.ClusterName, state.Kubeconfig); err != nil {
				return nil, status.Errorf(codes.Internal, "tearing down Kind cluster %q: %v", state.ClusterName, err)
			}
		}
	}
	if state.KubeconfigDir != "" {
		_ = os.RemoveAll(state.KubeconfigDir)
	} else if state.Kubeconfig != "" {
		_ = os.Remove(state.Kubeconfig)
	}
	return &systemtestpb.DestroyResponse{}, nil
}

func teardownKindCluster(ctx context.Context, repoRoot, clusterName, kubeconfigPath string) error {
	argv, extraEnv := buildTeardownPlan(kubeconfigPath, clusterName)
	cmd := exec.CommandContext(ctx, argv[0], argv[1:]...)
	cmd.Dir = repoRoot
	cmd.Env = mergeEnv(os.Environ(), extraEnv)
	out, err := cmd.CombinedOutput()
	if kubeconfigPath != "" {
		_ = os.Remove(kubeconfigPath)
	}
	if err != nil {
		return fmt.Errorf("%v\n%s", err, string(out))
	}
	return nil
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
	if err := m.validate(); err != nil {
		return nil, err
	}
	return &m, nil
}

// validate requires every Bazel-built artifact the bring-up installs:
// `//docker:kind_service_images_manifest` always lists them, and the fixture has no
// other source for them.
func (m *imagesManifest) validate() error {
	if m.RustBuild != "release" && m.RustBuild != "test-hooks" {
		return fmt.Errorf("rust_build must be release or test-hooks, got %q", m.RustBuild)
	}
	if m.GuestBins == nil || m.GuestBins.Spaced == "" || m.GuestBins.SpacedSvc == "" {
		return errors.New("guest_bins must specify both spaced and spaced_svc rlocations")
	}
	if m.Shim == "" {
		return errors.New("shim must specify a rlocation")
	}
	if m.SeedRootfs == nil || m.SeedRootfs.Rootfs == "" || m.SeedRootfs.Debugfs == "" || m.SeedRootfs.E2fsck == "" {
		return errors.New("seed_rootfs must specify rootfs, debugfs and e2fsck rlocations")
	}
	return nil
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
		ClusterName:        state.ClusterName,
		Substrate:          state.Substrate,
		RustBuild:          state.RustBuild,
		StorageCredentials: state.StorageCreds,
		TelemetryMode:      state.TelemetryMode,
		Kubeconfig:         state.Kubeconfig,
		APIURL:             state.APIURL,
		DataPlaneURL:       state.DataPlaneURL,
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

func nodeImageKey(tag string) string {
	repo, _, _ := strings.Cut(tag, ":")
	switch repo {
	case "space-kind-node":
		return "SPACE_KIND_NODE_IMAGE"
	case "space-kind-base":
		return "SPACE_KIND_BASE_NODE_IMAGE"
	}
	return ""
}

// extractDockerTarballDiffIDs reads manifest.json and its referenced config
// JSON inside a Docker/OCI tarball and returns rootfs.diff_ids. Comparing
// these against `docker image inspect -f '{{json .RootFS.Layers}}'` works
// identically on both Docker's classic graphdriver and containerd image store
// (where {{.Id}} is the OCI manifest/index digest rather than the config digest).
func extractDockerTarballDiffIDs(tarPath string) ([]string, error) {
	readEntry := func(wantPath string) ([]byte, error) {
		f, err := os.Open(tarPath)
		if err != nil {
			return nil, fmt.Errorf("opening image tarball %s: %w", tarPath, err)
		}
		defer f.Close()

		wantClean := filepath.Clean(wantPath)
		tr := tar.NewReader(f)
		for {
			hdr, err := tr.Next()
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				return nil, fmt.Errorf("reading image tarball %s: %w", tarPath, err)
			}
			if filepath.Clean(hdr.Name) == wantClean {
				return io.ReadAll(io.LimitReader(tr, 4*1024*1024))
			}
		}
		return nil, fmt.Errorf("%s not found in %s", wantPath, tarPath)
	}

	manifestRaw, err := readEntry("manifest.json")
	if err != nil {
		return nil, err
	}
	var entries []struct {
		Config string `json:"Config"`
	}
	if err := json.Unmarshal(manifestRaw, &entries); err != nil {
		return nil, fmt.Errorf("parsing manifest.json in %s: %w", tarPath, err)
	}
	if len(entries) == 0 || strings.TrimSpace(entries[0].Config) == "" {
		return nil, fmt.Errorf("manifest.json in %s has no Config entry", tarPath)
	}

	cfgRaw, err := readEntry(strings.TrimSpace(entries[0].Config))
	if err != nil {
		return nil, err
	}
	var cfg struct {
		RootFS struct {
			DiffIDs []string `json:"diff_ids"`
		} `json:"rootfs"`
	}
	if err := json.Unmarshal(cfgRaw, &cfg); err != nil {
		return nil, fmt.Errorf("parsing image config in %s: %w", tarPath, err)
	}
	if len(cfg.RootFS.DiffIDs) == 0 {
		return nil, fmt.Errorf("image config in %s has no rootfs.diff_ids", tarPath)
	}
	return cfg.RootFS.DiffIDs, nil
}

func verifyFileSHA256(path, wantHex string) error {
	f, err := os.Open(path)
	if err != nil {
		return fmt.Errorf("opening %s for sha256 check: %w", path, err)
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return fmt.Errorf("hashing %s: %w", path, err)
	}
	got := hex.EncodeToString(h.Sum(nil))
	if !strings.EqualFold(got, strings.TrimSpace(wantHex)) {
		return fmt.Errorf("sha256 mismatch for %s: got %s, want %s", path, got, wantHex)
	}
	return nil
}

func inspectDockerImage(ctx context.Context, tag string) (string, []string, error) {
	idOut, err := exec.CommandContext(ctx, "docker", "image", "inspect", "-f", "{{.Id}}", tag).Output()
	if err != nil {
		return "", nil, fmt.Errorf("inspecting %s image ID: %w", tag, err)
	}
	imageID := strings.TrimSpace(string(idOut))
	if imageID == "" {
		return "", nil, fmt.Errorf("docker image inspect returned empty ID for %s", tag)
	}
	layersOut, err := exec.CommandContext(ctx, "docker", "image", "inspect", "-f", "{{json .RootFS.Layers}}", imageID).Output()
	if err != nil {
		return "", nil, fmt.Errorf("inspecting %s RootFS.Layers: %w", tag, err)
	}
	var layers []string
	if err := json.Unmarshal(bytes.TrimSpace(layersOut), &layers); err != nil {
		return "", nil, fmt.Errorf("parsing %s RootFS.Layers: %w", tag, err)
	}
	return imageID, layers, nil
}

func waitPrecreateDone(ctx context.Context, doneFile string) error {
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()
	for {
		raw, err := os.ReadFile(doneFile)
		if err == nil {
			statusText := strings.TrimSpace(string(raw))
			if statusText == "0" || statusText == "ok" {
				return nil
			}
			return fmt.Errorf("background cluster precreation failed (status %q from %s)", statusText, doneFile)
		}
		if !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("reading precreate status file %s: %w", doneFile, err)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

func loadSingleOCIImage(ctx context.Context, img imageEntry, tarPath string) (string, error) {
	if strings.TrimSpace(img.SHA256) != "" {
		if err := verifyFileSHA256(tarPath, img.SHA256); err != nil {
			return "", fmt.Errorf("verifying Bazel image tarball for %s: %w", img.Tag, err)
		}
	}
	if nodeImageKey(img.Tag) == "" {
		// Runtime service and helper image tarballs are streamed directly into
		// Kind node containerd via `ctr images import` in kind-load-image.py,
		// skipping host `docker load` and `docker save` completely.
		return "", nil
	}
	expectedDiffIDs, err := extractDockerTarballDiffIDs(tarPath)
	if err != nil {
		return "", fmt.Errorf("extracting expected diff_ids for %s: %w", img.Tag, err)
	}
	// CI loads the nodes before background cluster creation. Compare the
	// loaded layers with this invocation's runfiles in either case.
	if os.Getenv("SPACE_KIND_PRECREATED_CLUSTER") != "1" {
		cmd := exec.CommandContext(ctx, "docker", "load", "-i", tarPath)
		if out, err := cmd.CombinedOutput(); err != nil {
			return "", fmt.Errorf("docker load -i %s (%s): %w\n%s", tarPath, img.Tag, err, string(out))
		}
	}
	id, layers, err := inspectDockerImage(ctx, img.Tag)
	if err != nil {
		return "", err
	}
	if !reflect.DeepEqual(layers, expectedDiffIDs) {
		return "", fmt.Errorf(
			"%s RootFS.Layers mismatch after docker load: got %v, expected Bazel tarball %v",
			img.Tag,
			layers,
			expectedDiffIDs,
		)
	}
	return id, nil
}

func loadOCIImagesParallel(
	ctx context.Context,
	images []imageEntry,
	tarPaths []string,
	loadFn func(ctx context.Context, img imageEntry, tarPath string) (string, error),
) (map[string]string, error) {
	loadCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	var (
		firstErrOnce sync.Once
		firstErr     error
	)
	ids := make([]string, len(images))
	var wg sync.WaitGroup
	for i := range images {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			id, err := loadFn(loadCtx, images[idx], tarPaths[idx])
			if err != nil {
				// Record the originating failure before cancelling sibling loads so
				// a killed sibling (e.g. "signal: killed") cannot mask it.
				firstErrOnce.Do(func() { firstErr = err })
				cancel()
				return
			}
			ids[idx] = id
		}(i)
	}
	wg.Wait()

	if firstErr != nil {
		return nil, firstErr
	}
	loaded := make(map[string]string)
	for i, id := range ids {
		if id != "" {
			loaded[images[i].Tag] = id
		}
	}
	return loaded, nil
}

func loadOCIImages(ctx context.Context, manifest *imagesManifest) (*loadedImagesResult, error) {
	if manifest == nil || len(manifest.Images) == 0 {
		return nil, errors.New("missing Kind images manifest")
	}
	rf, err := runfiles.New()
	if err != nil {
		return nil, fmt.Errorf("initializing Bazel runfiles: %w", err)
	}
	tarPaths := make([]string, len(manifest.Images))
	serviceTarballs := make(map[string]string, len(manifest.Images))
	for i, img := range manifest.Images {
		tarPath, err := rf.Rlocation(img.Rlocation)
		if err != nil {
			return nil, fmt.Errorf("resolving runfile %q for %s: %w", img.Rlocation, img.Tag, err)
		}
		absPath, err := filepath.Abs(tarPath)
		if err != nil {
			return nil, fmt.Errorf("resolving absolute path for %s: %w", tarPath, err)
		}
		tarPaths[i] = absPath
		if nodeImageKey(img.Tag) == "" {
			name, _, _ := strings.Cut(img.Tag, ":")
			if name != "" {
				serviceTarballs[name] = absPath
			}
		}
	}
	ids, err := loadOCIImagesParallel(ctx, manifest.Images, tarPaths, loadSingleOCIImage)
	if err != nil {
		return nil, err
	}
	nodeEnv := map[string]string{"SPACE_KIND_PREBUILT_NODES": "1"}
	for tag, id := range ids {
		if key := nodeImageKey(tag); key != "" {
			nodeEnv[key], nodeEnv[key+"_ID"] = tag, id
		}
	}
	if nodeEnv["SPACE_KIND_NODE_IMAGE"] == "" || nodeEnv["SPACE_KIND_BASE_NODE_IMAGE"] == "" {
		return nil, errors.New("Kind images manifest must include both node images")
	}
	if err := manifest.validate(); err != nil {
		return nil, err
	}
	res := &loadedImagesResult{
		NodeEnv:         nodeEnv,
		ServiceTarballs: serviceTarballs,
	}
	if res.SpacedPath, err = absRunfile(rf, manifest.GuestBins.Spaced, "guest binary spaced"); err != nil {
		return nil, err
	}
	if res.SpacedSvcPath, err = absRunfile(rf, manifest.GuestBins.SpacedSvc, "guest binary spaced-svc"); err != nil {
		return nil, err
	}
	shimPath, err := absRunfile(rf, manifest.Shim, "shim")
	if err != nil {
		return nil, err
	}
	// install-shim.sh hands the path to `docker cp`, which copies a
	// symlink as a symlink; a runfile is one, so pass the file behind it.
	if res.ShimPath, err = filepath.EvalSymlinks(shimPath); err != nil {
		return nil, fmt.Errorf("resolving shim runfile %s: %w", shimPath, err)
	}
	sr := &seedRootfsPaths{SHA256: strings.TrimSpace(manifest.SeedRootfs.SHA256)}
	if sr.RootfsPath, err = absRunfile(rf, manifest.SeedRootfs.Rootfs, "seed rootfs"); err != nil {
		return nil, err
	}
	if sr.SHA256 != "" {
		if err := verifyFileSHA256(sr.RootfsPath, sr.SHA256); err != nil {
			return nil, fmt.Errorf("verifying Bazel seed rootfs: %w", err)
		}
	}
	if sr.DebugfsPath, err = absRunfile(rf, manifest.SeedRootfs.Debugfs, "seed debugfs"); err != nil {
		return nil, err
	}
	if sr.E2fsckPath, err = absRunfile(rf, manifest.SeedRootfs.E2fsck, "seed e2fsck"); err != nil {
		return nil, err
	}
	res.SeedRootfs = sr
	return res, nil
}

// absRunfile resolves rlocation to an absolute path.
func absRunfile(rf *runfiles.Runfiles, rlocation, what string) (string, error) {
	p, err := rf.Rlocation(rlocation)
	if err != nil {
		return "", fmt.Errorf("resolving %s (%q): %w", what, rlocation, err)
	}
	abs, err := filepath.Abs(p)
	if err != nil {
		return "", fmt.Errorf("resolving absolute path for %s: %w", p, err)
	}
	return abs, nil
}

func copyExecutableFile(srcPath, dstPath string) error {
	src, err := os.Open(srcPath)
	if err != nil {
		return err
	}
	defer src.Close()
	dst, err := os.OpenFile(dstPath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o755)
	if err != nil {
		return err
	}
	if _, err := io.Copy(dst, src); err != nil {
		_ = dst.Close()
		_ = os.Remove(dstPath)
		return err
	}
	if err := dst.Close(); err != nil {
		_ = os.Remove(dstPath)
		return err
	}
	return nil
}

func stageGuestBinDir(dir, spacedPath, spacedSvcPath string) error {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	if err := copyExecutableFile(spacedPath, filepath.Join(dir, "spaced")); err != nil {
		return fmt.Errorf("copying spaced: %w", err)
	}
	if err := copyExecutableFile(spacedSvcPath, filepath.Join(dir, "spaced-svc")); err != nil {
		return fmt.Errorf("copying spaced-svc: %w", err)
	}
	return nil
}

type provisionConfig struct {
	ClusterName              string
	Substrate                string
	RustBuild                string
	StorageCreds             string
	TelemetryMode            string
	ObsLayout                string
	APIMaxSurge              string
	NodectlPollIntervalSecs  string
	SkipUI                   string
	CIImageMirror            string
	BootstrapTimeout         string
	PrebuiltTarballsManifest string
	SeedGuestBinDir          string
	ShimBin                  string
	SeedRootfs               *seedRootfsPaths
	PrecreatedCluster        bool
}

func buildProvisionPlan(cfg provisionConfig) ([][]string, map[string]string, error) {
	seedGuestBinDir := strings.TrimSpace(cfg.SeedGuestBinDir)
	if seedGuestBinDir == "" {
		return nil, nil, errors.New("SeedGuestBinDir must hold the Bazel-built guest binaries")
	}
	shimBin := strings.TrimSpace(cfg.ShimBin)
	if shimBin == "" {
		return nil, nil, errors.New("ShimBin must be the Bazel-built containerd shim")
	}
	if cfg.SeedRootfs == nil || strings.TrimSpace(cfg.SeedRootfs.RootfsPath) == "" {
		return nil, nil, errors.New("SeedRootfs must be the Bazel-built seed rootfs")
	}
	timeout := cfg.BootstrapTimeout
	if timeout == "" {
		timeout = "1800"
	}
	env := map[string]string{
		"SPACE_KIND_CLUSTER":              cfg.ClusterName,
		"SPACE_KIND_SUBSTRATE":            cfg.Substrate,
		"SPACE_KIND_RUST_BUILD":           cfg.RustBuild,
		"SPACE_KIND_STORAGE_CREDENTIALS":  cfg.StorageCreds,
		"SPACE_BOOTSTRAP_TIMEOUT":         timeout,
		"SPACE_KIND_TELEMETRY_MODE":       cfg.TelemetryMode,
		"SPACE_KIND_OBSERVABILITY_LAYOUT": cfg.ObsLayout,

		"SPACE_SEED_GUEST_BIN_DIR": seedGuestBinDir,
		// install-shim.sh installs this binary instead of building ./shim
		// with the host Go toolchain, so the shim under test is the one Bazel built.
		"SPACE_SHIM_BIN":                  shimBin,
		"SPACE_KIND_PREBUILT_SEED_ROOTFS": strings.TrimSpace(cfg.SeedRootfs.RootfsPath),
	}
	if sha := strings.TrimSpace(cfg.SeedRootfs.SHA256); sha != "" {
		env["SPACE_KIND_PREBUILT_SEED_ROOTFS_SHA256"] = sha
	}
	if p := strings.TrimSpace(cfg.SeedRootfs.DebugfsPath); p != "" {
		env["SPACE_KIND_PREBUILT_SEED_DEBUGFS"] = p
	}
	if p := strings.TrimSpace(cfg.SeedRootfs.E2fsckPath); p != "" {
		env["SPACE_KIND_PREBUILT_SEED_E2FSCK"] = p
	}
	// Bring-up tuning from the kind_cluster target; unset keeps chart defaults.
	for key, value := range map[string]string{
		"SPACE_KIND_API_MAX_SURGE":              cfg.APIMaxSurge,
		"SPACE_KIND_NODECTL_POLL_INTERVAL_SECS": cfg.NodectlPollIntervalSecs,
		"SPACE_KIND_SKIP_UI":                    cfg.SkipUI,
		"SPACE_CI_IMAGE_MIRROR":                 cfg.CIImageMirror,
	} {
		if value = strings.TrimSpace(value); value != "" {
			env[key] = value
		}
	}
	if strings.TrimSpace(cfg.PrebuiltTarballsManifest) != "" {
		env["SPACE_KIND_PREBUILT_TARBALLS_MANIFEST"] = cfg.PrebuiltTarballsManifest
	}
	steps := [][]string{}
	if !cfg.PrecreatedCluster {
		steps = append(steps, []string{"bazel/systemtest/precreate"})
	}
	return append(steps, []string{"bazel/systemtest/stack"}), env, nil
}

func buildTeardownPlan(kubeconfig, clusterName string) ([]string, map[string]string) {
	return []string{"kind", "delete", "cluster", "--name", clusterName}, map[string]string{"KUBECONFIG": kubeconfig}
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

func kindStateDir() string {
	if home := strings.TrimSpace(os.Getenv("HOME")); home != "" {
		return filepath.Join(home, ".space-devbox", "kind")
	}
	return filepath.Join(os.TempDir(), "space-kind")
}

func provisionLogPath(clusterName string) string {
	dir := strings.TrimSpace(os.Getenv("TEST_UNDECLARED_OUTPUTS_DIR"))
	if dir == "" {
		dir = kindStateDir()
	}
	return filepath.Join(dir, fmt.Sprintf("plugin-provision-%s.log", clusterName))
}

// acquireClusterLock takes a cross-process advisory flock scoped to clusterName
// so concurrent plugin invocations cannot race between checking cluster absence
// and creating or rolling back the Kind cluster.
func acquireClusterLock(clusterName string) (func(), error) {
	dir := kindStateDir()
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("creating cluster lock directory %s: %w", dir, err)
	}
	lockPath := filepath.Join(dir, fmt.Sprintf("cluster-%s.lock", sanitizeFileToken(clusterName)))
	f, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, fmt.Errorf("opening cluster lock %s: %w", lockPath, err)
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX); err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("locking %s: %w", lockPath, err)
	}
	return func() {
		_ = syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
		_ = f.Close()
	}, nil
}

// Hyper advertises a 16 KiB header list. grpc-message percent encoding can
// triple the byte count; exceeding the limit resets the stream instead of
// delivering the error. Keep the command summary and the last whole lines.
const maxProvisionStatus = 4 << 10

func provisionStatus(code codes.Code, message string) error {
	if len(message) > maxProvisionStatus {
		summary, _, _ := strings.Cut(message, "\n")
		if budget := maxProvisionStatus - len(summary); budget > 0 {
			_, tail, _ := strings.Cut(message[len(message)-budget:], "\n")
			message = summary + "\n" + tail
		} else {
			message = summary[:maxProvisionStatus]
		}
	}
	return status.Error(code, strings.ToValidUTF8(message, "?"))
}

func readFileTail(path string, maxBytes int64) string {
	f, err := os.Open(path)
	if err != nil {
		return ""
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil || info.Size() == 0 {
		return ""
	}
	size := info.Size()
	if size > maxBytes {
		if _, err := f.Seek(size-maxBytes, 0); err != nil {
			return ""
		}
		size = maxBytes
	}
	buf := make([]byte, size)
	n, _ := f.Read(buf)
	return string(buf[:n])
}

func isClusterCreatingStep(argv []string) bool {
	return len(argv) == 1 && argv[0] == "bazel/systemtest/precreate"
}

func (p *kindPlugin) provisionKindCluster(ctx context.Context, root, kubeconfig string, cfg provisionConfig, nodeEnv map[string]string) (bool, error) {
	if cfg.BootstrapTimeout == "" {
		cfg.BootstrapTimeout = "1200"
	}
	steps, extra, err := buildProvisionPlan(cfg)
	if err != nil {
		return false, err
	}
	dir := filepath.Dir(kubeconfig)
	extra["KUBECONFIG"] = kubeconfig
	extra["SPACE_TILT_STATE_DIR"] = dir
	extra["SPACE_OBSERVABILITY_PACKAGED_CHARTS_DIR"] = filepath.Join(root, "infra/space/observability/charts")
	env := mergeEnv(mergeEnv(os.Environ(), extra), nodeEnv)
	logPath := provisionLogPath(cfg.ClusterName)
	if err := os.MkdirAll(filepath.Dir(logPath), 0755); err != nil {
		return false, err
	}
	output, err := os.OpenFile(logPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0600)
	if err != nil {
		return false, err
	}
	svc := newServices(root, env, output, cfg.ClusterName)
	keep := false
	defer func() {
		if !keep {
			svc.stop()
		}
	}()

	// Fail both concurrent setup commands with the first error. Their child
	// processes are short-lived; the forwards still use the fixture context.
	ctx, fail := context.WithCancelCause(ctx)
	defer fail(nil)
	touched := false
	run := func(stage string, argv ...string) error {
		start := time.Now()
		defer func() {
			line := fmt.Sprintf("[kind-stage] %s seconds=%.3f", stage, time.Since(start).Seconds())
			fmt.Fprintln(output, line)
			log.Print(line)
		}()
		fmt.Fprintf(output, "=== [%s] running %v ===\n", start.UTC().Format(time.RFC3339), argv)
		if err := ownedCommand(ctx, root, env, output, argv...).Run(); err != nil {
			fail(fmt.Errorf("running %v (log: %s): %w\n%s", argv, logPath, err, readFileTail(logPath, maxProvisionStatus)))
			return context.Cause(ctx)
		}
		fmt.Fprintf(output, "=== finished %v (%s) ===\n", argv, time.Since(start).Round(time.Millisecond))
		return nil
	}
	for _, step := range steps {
		if isClusterCreatingStep(step) {
			exists, err := p.clusterExists(ctx, cfg.ClusterName)
			if err != nil {
				return false, err
			}
			if exists {
				return false, fmt.Errorf("Kind cluster %q appeared concurrently; refusing to take ownership", cfg.ClusterName)
			}
			touched = true
		} else {
			if cfg.PrecreatedCluster {
				config, err := exec.CommandContext(ctx, "kind", "get", "kubeconfig", "--name", cfg.ClusterName).Output()
				if err != nil {
					return false, fmt.Errorf("reading precreated kubeconfig: %w", err)
				}
				if err := writePrivateFile(kubeconfig, config); err != nil {
					return false, err
				}
			}
			// Check registration and image IDs before labeling or installing anything.
			if err := run("registration", "bash", "infra/space/kind/scripts/check-kind-node-image.sh", cfg.ClusterName, "--fresh"); err != nil {
				return touched, err
			}
			if cfg.TelemetryMode == "otel" {
				if err := svc.startObservability(dir, time.Minute, func() error {
					return run("observability", "bash", "infra/space/kind/scripts/install-observability.sh")
				}); err != nil {
					return touched, err
				}
			}
		}
		if err := run(filepath.Base(step[0]), filepath.Join(root, step[0])); err != nil {
			return touched, err
		}
	}
	if svc.installed != nil {
		select {
		case err := <-svc.installed:
			if err != nil {
				return touched, err
			}
		case <-ctx.Done():
			return touched, context.Cause(ctx)
		}
	}
	if err := svc.applicationForwards(ctx, cfg.SkipUI == "1"); err != nil {
		return touched, err
	}
	if p.services == nil {
		p.services = make(map[string]*fixtureServices)
	}
	p.services[kubeconfig] = svc
	keep = true
	return touched, nil
}

// writePrivateFile exclusively creates path with mode 0600 so it cannot follow
// a pre-existing file or symlink placed by another user.
func writePrivateFile(path string, data []byte) error {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	_, writeErr := f.Write(data)
	closeErr := f.Close()
	if writeErr != nil {
		_ = os.Remove(path)
		return writeErr
	}
	if closeErr != nil {
		_ = os.Remove(path)
		return closeErr
	}
	return nil
}

func kindClusterExists(ctx context.Context, clusterName string) (bool, error) {
	out, err := exec.CommandContext(ctx, "kind", "get", "clusters").CombinedOutput()
	if err != nil {
		return false, fmt.Errorf("kind get clusters: %w\n%s", err, string(out))
	}
	for _, line := range bytes.Split(out, []byte("\n")) {
		if strings.TrimSpace(string(line)) == clusterName {
			return true, nil
		}
	}
	return false, nil
}

// The systemtest runner supplies one runfiles tree for the plugin, its
// child launchers and the smoke test. Never walk up into the checkout.
func fixtureRoot() (string, error) {
	rf, err := runfiles.New()
	if err != nil {
		return "", err
	}
	stack, err := absRunfile(rf, "_main/bazel/systemtest/stack", "Kind stack")
	if err != nil {
		return "", err
	}
	root := filepath.Dir(filepath.Dir(filepath.Dir(stack)))
	var path []string
	for _, target := range []string{"kind", "kubectl", "kind_helm", "grpcurl", "jq", "python3"} {
		name := strings.TrimPrefix(target, "kind_")
		bin := filepath.Join(root, "bazel/system_tools", target, "bin")
		if _, err := exec.LookPath(filepath.Join(bin, name)); err != nil {
			return "", fmt.Errorf("missing pinned %s under %s", name, bin)
		}
		path = append(path, bin)
	}
	if err := os.Setenv("RUNFILES_DIR", filepath.Dir(root)); err != nil {
		return "", err
	}
	return root, os.Setenv("PATH", strings.Join(append(path, os.Getenv("PATH")), string(os.PathListSeparator)))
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
	plugin := &kindPlugin{}
	if os.Getenv("SPACE_SYSTEMTEST_DRY_RUN") != "1" {
		plugin.root, err = fixtureRoot()
		if err != nil {
			log.Fatal(err)
		}
	}
	systemtestpb.RegisterCoordinatorPluginServer(srv, plugin)
	if err := srv.Serve(lis); err != nil {
		fmt.Fprintf(os.Stderr, "kind-plugin: serving gRPC: %v\n", err)
		os.Exit(1)
	}
}
