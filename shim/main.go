package main

import (
	"context"
	"fmt"
	"os"

	"github.com/containerd/containerd/v2/pkg/shim"
)

func main() {
	if handled, err := printCapabilities(os.Args[1:], os.Stdout); handled {
		// A failed write exits non-zero, so a prober never reads an empty
		// success.
		if err != nil {
			fmt.Fprintf(os.Stderr, "print capabilities: %v\n", err)
			os.Exit(1)
		}
		return
	}
	shim.Run(context.Background(), NewManager("io.containerd.space.v2"))
}
