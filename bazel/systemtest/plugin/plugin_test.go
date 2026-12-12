package main

import (
	"context"
	"encoding/json"
	"os"
	"reflect"
	"testing"

	"github.com/hermeticbuild/rules_systemtest/src/proto/systemtestpb"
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
	if _, err := os.Stat(co.Kubeconfig); err != nil {
		t.Fatalf("expected kubeconfig file to exist at %s: %v", co.Kubeconfig, err)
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
}
