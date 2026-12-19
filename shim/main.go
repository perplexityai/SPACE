package main

import (
	"context"
	"fmt"
	"os"

	"github.com/containerd/containerd/v2/pkg/shim"
)

func main() {
	if len(os.Args) == 2 && os.Args[1] == printCapabilitiesFlag {
		if err := printShimCapabilities(os.Stdout); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		return
	}
	shim.Run(context.Background(), NewManager("io.containerd.space.v2"))
}
