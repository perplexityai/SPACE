// Package main implements SPACE's custom `rules_systemtest` runner binary.
//
// It composes the upstream `runner` package with an AroundHook that injects
// both standard `systemtest.ports` environment variables and `space.kind.cluster`
// variables (`KUBECONFIG`, `SPACE_KIND_CLUSTER`, `SPACE_KIND_SUBSTRATE`,
// `SPACE_API_URL`, `SPACE_DATA_PLANE_URL`) into the inner test command.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"regexp"
	"strconv"
	"strings"

	"github.com/hermeticbuild/rules_systemtest/src/runner/pkg/runner"
)

const (
	portsSchemaID     = "systemtest.ports"
	kindClusterSchema = "space.kind.cluster"
)

type portsSchema struct {
	Ports []struct {
		Name   string `json:"name"`
		Tunnel bool   `json:"tunnel"`
		Host   string `json:"host"`
		Port   int    `json:"port"`
	} `json:"ports"`
}

type kindClusterOutput struct {
	ClusterName        string `json:"cluster_name"`
	Substrate          string `json:"substrate"`
	RustBuild          string `json:"rust_build"`
	StorageCredentials string `json:"storage_credentials"`
	TelemetryMode      string `json:"telemetry_mode"`
	Kubeconfig         string `json:"kubeconfig"`
	APIURL             string `json:"api_url"`
	DataPlaneURL       string `json:"data_plane_url"`
}

var nonAlnum = regexp.MustCompile(`[^A-Za-z0-9]+`)

func envFragment(s string) string {
	return strings.ToUpper(nonAlnum.ReplaceAllString(s, "_"))
}

// envFromLease extracts both `systemtest.ports` and `space.kind.cluster`
// environment variables from a leased fixture's outputs.
func envFromLease(lease *runner.Lease) (map[string]string, error) {
	env := map[string]string{}
	prefix := envFragment(lease.FixtureName)

	for outputName, v := range lease.Outputs {
		blob := v.GetSchemaBlob()
		if blob == nil {
			continue
		}
		switch blob.GetSchemaId() {
		case portsSchemaID:
			var parsed portsSchema
			if err := json.Unmarshal(blob.GetContents(), &parsed); err != nil {
				return nil, fmt.Errorf("fixture %q output %q: parsing %s: %w", lease.FixtureName, outputName, portsSchemaID, err)
			}
			for _, p := range parsed.Ports {
				if p.Tunnel {
					continue
				}
				portName := envFragment(p.Name)
				env[fmt.Sprintf("%s_%s_HOST", prefix, portName)] = p.Host
				env[fmt.Sprintf("%s_%s_PORT", prefix, portName)] = strconv.Itoa(p.Port)
			}
		case kindClusterSchema:
			var parsed kindClusterOutput
			if err := json.Unmarshal(blob.GetContents(), &parsed); err != nil {
				return nil, fmt.Errorf("fixture %q output %q: parsing %s: %w", lease.FixtureName, outputName, kindClusterSchema, err)
			}
			if parsed.Kubeconfig != "" {
				env["KUBECONFIG"] = parsed.Kubeconfig
			}
			if parsed.ClusterName != "" {
				env["SPACE_KIND_CLUSTER"] = parsed.ClusterName
			}
			if parsed.Substrate != "" {
				env["SPACE_KIND_SUBSTRATE"] = parsed.Substrate
			}
			if parsed.RustBuild != "" {
				env["SPACE_KIND_RUST_BUILD"] = parsed.RustBuild
			}
			if parsed.StorageCredentials != "" {
				env["SPACE_KIND_STORAGE_CREDENTIALS"] = parsed.StorageCredentials
			}
			if parsed.TelemetryMode != "" {
				env["SPACE_KIND_TELEMETRY_MODE"] = parsed.TelemetryMode
			}
			if parsed.APIURL != "" {
				env["SPACE_API_URL"] = parsed.APIURL
			}
			if parsed.DataPlaneURL != "" {
				env["SPACE_DATA_PLANE_URL"] = parsed.DataPlaneURL
			}
		}
	}
	return env, nil
}

type kindEnvHook struct{}

func (kindEnvHook) Name() string { return "space-kind-env" }

func (kindEnvHook) Setup(_ runner.HookCtx, lease *runner.Lease) (runner.Wrapping, error) {
	env, err := envFromLease(lease)
	if err != nil {
		return runner.Wrapping{}, err
	}
	if len(env) == 0 {
		return runner.Wrapping{}, nil
	}
	return runner.Wrapping{
		Wrap: func(cmd *exec.Cmd) *exec.Cmd {
			for k, v := range env {
				cmd.Env = append(cmd.Env, k+"="+v)
			}
			return cmd
		},
	}, nil
}

func main() {
	if len(os.Args) < 2 || os.Args[1] != "run" {
		fmt.Fprintln(os.Stderr, "usage: kind-runner run --run-config <path>")
		os.Exit(2)
	}
	fs := flag.NewFlagSet("run", flag.ExitOnError)
	cfgPath := fs.String("run-config", "", "path or rlocation to run_config.json")
	if err := fs.Parse(os.Args[2:]); err != nil {
		os.Exit(2)
	}
	if *cfgPath == "" {
		fmt.Fprintln(os.Stderr, "kind-runner: --run-config is required")
		os.Exit(2)
	}

	r := runner.New().WithAroundHook(kindEnvHook{})
	os.Exit(r.Run(context.Background(), runner.RunArgs{RunConfigPath: *cfgPath}))
}
