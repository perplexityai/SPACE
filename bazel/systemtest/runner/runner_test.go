package main

import (
	"testing"

	"github.com/hermeticbuild/rules_systemtest/src/proto/systemtestpb"
	"github.com/hermeticbuild/rules_systemtest/src/runner/pkg/runner"
)

func TestEnvFromLeaseInjectsPortsAndKindCluster(t *testing.T) {
	lease := &runner.Lease{
		LeaseID:     "lease-1",
		FixtureName: "kind_direct_cluster",
		Outputs: map[string]*systemtestpb.Value{
			"endpoints": {
				Value: &systemtestpb.Value_SchemaBlob_{
					SchemaBlob: &systemtestpb.Value_SchemaBlob{
						SchemaId: portsSchemaID,
						Contents: []byte(`{"ports":[{"name":"api","protocol":"http","tunnel":false,"host":"127.0.0.1","port":8080}]}`),
					},
				},
			},
			"cluster": {
				Value: &systemtestpb.Value_SchemaBlob_{
					SchemaBlob: &systemtestpb.Value_SchemaBlob{
						SchemaId: kindClusterSchema,
						Contents: []byte(`{"cluster_name":"space-local","substrate":"direct","rust_build":"test-hooks","storage_credentials":"static","telemetry_mode":"off","kubeconfig":"/tmp/kc","api_url":"http://127.0.0.1:8080","data_plane_url":"http://127.0.0.1:8090"}`),
					},
				},
			},
		},
	}

	env, err := envFromLease(lease)
	if err != nil {
		t.Fatalf("envFromLease failed: %v", err)
	}

	want := map[string]string{
		"KIND_DIRECT_CLUSTER_API_HOST":   "127.0.0.1",
		"KIND_DIRECT_CLUSTER_API_PORT":   "8080",
		"KUBECONFIG":                     "/tmp/kc",
		"SPACE_KIND_CLUSTER":             "space-local",
		"SPACE_KIND_SUBSTRATE":           "direct",
		"SPACE_KIND_RUST_BUILD":          "test-hooks",
		"SPACE_KIND_STORAGE_CREDENTIALS": "static",
		"SPACE_KIND_TELEMETRY_MODE":      "off",
		"SPACE_API_URL":                  "http://127.0.0.1:8080",
		"SPACE_DATA_PLANE_URL":           "http://127.0.0.1:8090",
	}
	for k, v := range want {
		if got := env[k]; got != v {
			t.Errorf("env[%q] = %q, want %q", k, got, v)
		}
	}
}
