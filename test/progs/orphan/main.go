// Command orphan leaves a child behind that holds its output open, for
// tests of the shim's process handling:
//
//	orphan -hold D [-exit N] [-child-ignores-term]
//
// It starts a child (itself, re-executed) that inherits its stdout and
// stderr and sleeps D, then writes the line "orphan" to stdout and exits N
// (default 0) at once, without waiting for the child; before that line it
// writes "orphan: child PID" to stderr. The child stays in orphan's process
// group. With -child-ignores-term the child ignores
// SIGTERM. -hold is required (exit 2 without it).
package main

import (
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"os/signal"
	"syscall"
	"time"
)

// childFlag marks the re-executed child; it is not for users.
const childFlag = "-orphan-child"

func main() {
	if len(os.Args) == 4 && os.Args[1] == childFlag {
		child(os.Args[2], os.Args[3] == "1")
		return
	}
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

func run(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("orphan", flag.ContinueOnError)
	fs.SetOutput(stderr)
	hold := fs.Duration("hold", 0, "how long the child sleeps holding stdout and stderr (required)")
	code := fs.Int("exit", 0, "orphan's exit code")
	ignores := fs.Bool("child-ignores-term", false, "the child ignores SIGTERM")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	set := false
	fs.Visit(func(f *flag.Flag) { set = set || f.Name == "hold" })
	if !set {
		fmt.Fprintln(stderr, "orphan: -hold is required")
		fs.Usage()
		return 2
	}
	self, err := os.Executable()
	if err != nil {
		fmt.Fprintln(stderr, "orphan:", err)
		return 2
	}
	ign := "0"
	if *ignores {
		ign = "1"
	}
	c := exec.Command(self, childFlag, hold.String(), ign)
	c.Stdout, c.Stderr = os.Stdout, os.Stderr // the files themselves: no copying goroutine
	if err := c.Start(); err != nil {
		fmt.Fprintln(stderr, "orphan:", err)
		return 2
	}
	fmt.Fprintf(stderr, "orphan: child %d\n", c.Process.Pid)
	fmt.Fprintln(stdout, "orphan")
	return *code
}

// child sleeps hold, ignoring SIGTERM when ignores is set.
func child(hold string, ignores bool) {
	if ignores {
		signal.Ignore(syscall.SIGTERM)
	}
	d, err := time.ParseDuration(hold)
	if err != nil {
		os.Exit(2)
	}
	time.Sleep(d)
}
