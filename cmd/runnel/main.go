// Command runnel is Runnel's command-line tool: `runnel install` applies
// Runnel to a cluster (package install), `runnel console` opens its console
// in the browser (package consolecli), `runnel mcp` serves the console's
// MCP tools on stdio for a coding agent (package mcpcli), and
// `runnel queue …` pushes items to a Queue, waits for them and reports how
// they ended, and shows, requeues and drops items (package queuecli), and
// `runnel credential …` creates, rotates, deletes and lists Credentials
// with the user's kubeconfig (package credcli), and `runnel runs …` lists
// runs, shows one and prints a node's log from the console's run history
// (package runscli), and `runnel cost` prints what the cluster's machines
// cost, by project, pipeline, queue and the rest (package costcli), and
// `runnel recipe …` lists the ready-made pipelines, shows and saves one and
// applies one to an environment (package recipecli), and
// `runnel up`, `runnel down` and `runnel status` run Runnel on this machine
// in a cluster of its own in Docker, and `runnel status --context` shows
// another cluster's Runnel and its nodes (package localcli). Run `runnel help`.
package main

import (
	"context"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"

	"runnel.stream/runnel/internal/consolecli"
	"runnel.stream/runnel/internal/costcli"
	"runnel.stream/runnel/internal/credcli"
	"runnel.stream/runnel/internal/democli"
	"runnel.stream/runnel/internal/install"
	"runnel.stream/runnel/internal/localcli"
	"runnel.stream/runnel/internal/mcpcli"
	"runnel.stream/runnel/internal/queuecli"
	"runnel.stream/runnel/internal/recipecli"
	"runnel.stream/runnel/internal/runscli"
)

func main() {
	os.Exit(run(os.Args[1:], os.Stdin, os.Stdout, os.Stderr, os.Getenv))
}

const installUsage = `runnel up runs Runnel on this machine, in Docker; see 'runnel up --help'.
runnel down stops it and keeps its data; see 'runnel down --help'.
runnel status shows whether it runs and the nodes of each node class, here or in a cluster; see 'runnel status --help'.
runnel install applies Runnel to a cluster; see 'runnel install --help'.
runnel console opens Runnel's console in your browser; see 'runnel console --help'.
runnel mcp serves Runnel's MCP tools on stdio, for a coding agent; see 'runnel mcp --help'.
runnel credential creates, rotates, deletes and lists Credentials; see 'runnel credential --help'.
runnel runs lists runs, shows one and prints a node's log; see 'runnel runs --help'.
runnel cost prints what the cluster's machines cost (an estimate); see 'runnel cost --help'.
runnel recipe lists ready-made pipelines and applies one to an environment; see 'runnel recipe --help'.
runnel demo shows a Run that survives the loss of a pod, on the cluster of runnel up; see 'runnel demo --help'.
runnel version prints the version of this binary.

`

// localSignals end `runnel up` and its companions in order. SIGHUP, from a
// terminal that is closed, is one: killed by it, `up` would leave a cluster
// half made. Under nohup it stays ignored.
func localSignals() []os.Signal {
	sigs := []os.Signal{os.Interrupt, syscall.SIGTERM}
	if !signal.Ignored(syscall.SIGHUP) {
		sigs = append(sigs, syscall.SIGHUP)
	}
	return sigs
}

// run dispatches the top-level commands. Everything but up, down, status,
// install, console, mcp, credential, runs, cost, recipe, demo and version goes to queuecli, which
// keeps its own usage and errors.
func run(args []string, stdin io.Reader, stdout, stderr io.Writer, getenv func(string) string) int {
	if len(args) > 0 {
		switch args[0] {
		case "up", "down", "status":
			ctx, stop := signal.NotifyContext(context.Background(), localSignals()...)
			defer stop()
			return localcli.Main(ctx, args, stdout, stderr)
		case "install":
			ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
			defer stop()
			return install.Main(ctx, args[1:], stdin, stdout, stderr, getenv)
		case "console":
			ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
			defer stop()
			return consolecli.Main(ctx, args[1:], stdin, stdout, stderr)
		case "mcp":
			// No signal context: stdin is the protocol and the agent ends
			// the process by closing it (or by a signal's default action).
			return mcpcli.Main(args[1:], stdin, stdout, stderr)
		case "credential":
			ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
			defer stop()
			return credcli.Main(ctx, args[1:], stdout, stderr)
		case "runs":
			ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
			defer stop()
			return runscli.Main(ctx, args[1:], stdout, stderr)
		case "cost":
			ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
			defer stop()
			return costcli.Main(ctx, args[1:], stdout, stderr)
		case "recipe":
			ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
			defer stop()
			return recipecli.Main(ctx, args[1:], stdout, stderr)
		case "demo":
			ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
			defer stop()
			return democli.Main(ctx, args[1:], stdout, stderr)
		case "version", "-version", "--version":
			fmt.Fprintln(stdout, "runnel", install.CLIVersion())
			return 0
		case "help", "-h", "-help", "--help":
			fmt.Fprint(stdout, installUsage)
		}
	} else {
		fmt.Fprint(stderr, installUsage)
	}
	return queuecli.Main(args, stdin, stdout, stderr, getenv)
}
