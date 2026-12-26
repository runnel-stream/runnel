// Command guardcmd applies the kind tests' kubeconfig guard (kind.Guard)
// to the file named by its argument and exits 1 when it refuses. The
// Makefile runs it before every target that talks to the kind cluster.
//
//	go run ./test/kind/guardcmd bin/kind-kubeconfig
package main

import (
	"fmt"
	"os"

	"runnel.stream/runnel/test/kind"
)

func main() {
	if len(os.Args) != 2 {
		fmt.Fprintln(os.Stderr, "usage: guardcmd KUBECONFIG")
		os.Exit(2)
	}
	if _, err := kind.Guard(os.Args[1]); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
