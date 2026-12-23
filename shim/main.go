package main

import (
	"context"
	"os"

	"github.com/containerd/containerd/v2/pkg/shim"
)

func main() {
	if !printCapabilities(os.Args[1:], os.Stdout) {
		shim.Run(context.Background(), NewManager("io.containerd.space.v2"))
	}
}
