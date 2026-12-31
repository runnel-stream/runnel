// Command runnel-shim runs a pipeline node's process and bridges it to the
// coordinator:
//
//	runnel-shim -- <command> [args...]
//
// It reads the coordinator address, the token (from a file, or directly),
// the state file path, the comma-separated list of addresses a REDIRECT
// may lead to, the connect deadline, a parallel node's drain seconds and, for TLS, the CA bundle file and
// the name to verify the coordinator under from the environment (see
// shim.Env*), and exits with shim.Run's code.
//
//	runnel-shim install <dest>
//
// copies the shim's own executable to dest, for an init container to place
// it in a volume the node's container shares. It needs no environment and
// exits 0 on success, 1 otherwise. Usage errors exit 2.
package main

import (
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/shim"
)

// terminationLog is where the shim writes the reason of a final exit (see
// shim.Options.TerminationLog); tests point it elsewhere.
var terminationLog = names.TerminationLog

func main() {
	os.Exit(run(os.Args[1:], os.Stderr))
}

func run(args []string, stderr io.Writer) int {
	if len(args) > 0 && args[0] == names.ShimInstallCommand {
		if len(args) != 2 {
			return usage(stderr)
		}
		if err := install(args[1]); err != nil {
			fmt.Fprintf(stderr, "%s-shim: %s: %v\n", names.Product, names.ShimInstallCommand, err)
			return 1
		}
		return 0
	}
	if len(args) < 2 || args[0] != "--" {
		return usage(stderr)
	}
	o := shim.Options{
		CoordinatorAddr: os.Getenv(shim.EnvCoordinatorAddr),
		Token:           os.Getenv(shim.EnvToken),
		TokenFile:       os.Getenv(shim.EnvTokenFile),
		StateFile:       os.Getenv(shim.EnvStateFile),
		CAFile:          os.Getenv(shim.EnvCAFile),
		ServerName:      os.Getenv(shim.EnvServerName),
		Command:         args[1:],
		TerminationLog:  terminationLog,
	}
	// fatal ends the shim with ExitFatal before Run, its reason logged and
	// written to the termination log, as Run writes its own final errors.
	fatal := func(format string, args ...any) int {
		msg := fmt.Sprintf(format, args...)
		fmt.Fprintf(stderr, "%s-shim: %s\n", names.Product, msg)
		shim.WriteTermination(terminationLog, msg, func(f string, a ...any) {
			fmt.Fprintf(stderr, "%s-shim: "+f+"\n", append([]any{names.Product}, a...)...)
		})
		return shim.ExitFatal
	}
	allow, err := shim.ParseRedirectAllow(os.Getenv(shim.EnvRedirectAllow))
	if err != nil {
		return fatal("%s: %v", shim.EnvRedirectAllow, err)
	}
	o.RedirectAllow = allow
	if o.ConnectDeadline, err = shim.ParseConnectDeadline(os.Getenv(shim.EnvConnectDeadline)); err != nil {
		return fatal("%s: %v", shim.EnvConnectDeadline, err)
	}
	if o.DrainSeconds, err = shim.ParseDrainSeconds(os.Getenv(names.EnvDrainSeconds)); err != nil {
		return fatal("%s: %v", names.EnvDrainSeconds, err)
	}
	o.GPU = os.Getenv(names.EnvGPU) == "1"
	o.RunUID, o.NodeID = os.Getenv(names.EnvRunUID), os.Getenv(names.EnvNodeID)
	o.AnnouncesReady = os.Getenv(names.EnvAnnouncesReady) == "1"
	o.StartAfterInput = os.Getenv(names.EnvStartAfterInput) == "1"
	if o.Credentials, err = shim.ParseCredentials(os.Getenv(names.EnvCredentials)); err != nil {
		return fatal("%s: %v", names.EnvCredentials, err)
	}
	o.BrokerAddr = os.Getenv(names.EnvBrokerAddr)
	if o.CoordinatorAddr == "" || (o.Token == "" && o.TokenFile == "") {
		return fatal("%s and %s or %s must be set", shim.EnvCoordinatorAddr, shim.EnvTokenFile, shim.EnvToken)
	}
	if o.CAFile != "" && o.ServerName == "" {
		return fatal("%s needs %s", shim.EnvCAFile, shim.EnvServerName)
	}
	return shim.Run(context.Background(), o)
}

func usage(stderr io.Writer) int {
	fmt.Fprintf(stderr, "usage: %[1]s-shim -- <command> [args...]\n       %[1]s-shim %[2]s <dest>\n", names.Product, names.ShimInstallCommand)
	return 2
}

// install copies the running executable to dest, creating dest's parent
// directories: to a temporary file beside dest, then renamed over it.
func install(dest string) (err error) {
	self, err := os.Executable()
	if err != nil {
		return err
	}
	if self, err = filepath.EvalSymlinks(self); err != nil {
		return err
	}
	src, err := os.Open(self)
	if err != nil {
		return err
	}
	defer src.Close()
	dir := filepath.Dir(dest)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, "."+filepath.Base(dest)+".*")
	if err != nil {
		return err
	}
	defer func() {
		if err != nil {
			_ = tmp.Close()
			_ = os.Remove(tmp.Name())
		}
	}()
	if _, err = io.Copy(tmp, src); err != nil {
		return err
	}
	if err = tmp.Chmod(0o755); err != nil {
		return err
	}
	if err = tmp.Sync(); err != nil {
		return err
	}
	if err = tmp.Close(); err != nil {
		return err
	}
	return os.Rename(tmp.Name(), dest)
}
