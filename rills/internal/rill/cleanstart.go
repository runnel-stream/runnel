package rill

import (
	"fmt"
	"io"
	"log"
	"os"
	"strings"
	"syscall"
)

// startEnv names the variables of the environment that change what the Go
// runtime and its libraries do before main runs, so that unsetting them in
// main is too late: GODEBUG can make net/http print every header it sends,
// a login among them, GOTRACEBACK adds to what a crash prints, and the two
// SSL_CERT ones name the trusted authorities.
var startEnv = []string{"GODEBUG", "GOTRACEBACK", "SSL_CERT_FILE", "SSL_CERT_DIR"}

// CleanStart is the first call of main in a rill that holds a credential.
// The author of a Pipeline sets a node's environment, and what a rill sends
// under a login must not depend on it. When one of the variables of startEnv
// is set, the program starts itself again without them; when none is, it
// returns at once. It also turns off package log, which no rill writes
// through and libraries may.
func CleanStart() {
	log.SetOutput(io.Discard)
	env, dropped := cleanEnv(os.Environ())
	if len(dropped) == 0 {
		return
	}
	exe, err := os.Executable()
	if err == nil {
		err = syscall.Exec(exe, os.Args, env)
	}
	// Going on with them set is what this is here to prevent.
	fmt.Fprintf(os.Stderr, "the node's env sets %s, which this rill does not run under, and it could not start again without: %v\n",
		strings.Join(dropped, ", "), err)
	os.Exit(1)
}

// cleanEnv is env without the variables of startEnv, and the names of
// those it had.
func cleanEnv(env []string) (clean, dropped []string) {
	for _, kv := range env {
		name, _, _ := strings.Cut(kv, "=")
		drop := false
		for _, s := range startEnv {
			drop = drop || name == s
		}
		if drop {
			dropped = append(dropped, name)
			continue
		}
		clean = append(clean, kv)
	}
	return clean, dropped
}
