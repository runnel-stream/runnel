package rill

import (
	"os"
	"slices"
	"sort"
	"strings"
	"sync/atomic"
)

// awsKept are the AWS variables a node with the shim's aws credential keeps:
// the shim's own, which name the credential, and those that choose no
// server, file or identity.
var awsKept = map[string]bool{
	"AWS_CONTAINER_CREDENTIALS_FULL_URI": true, "AWS_CONTAINER_AUTHORIZATION_TOKEN": true,
	"AWS_SHARED_CREDENTIALS_FILE": true, "AWS_EC2_METADATA_DISABLED": true,
	"AWS_REGION": true, "AWS_DEFAULT_REGION": true, "AWS_MAX_ATTEMPTS": true, "AWS_RETRY_MODE": true,
}

// googleKept are the Google variables a node with the shim's gcp credential
// keeps. Every other one goes: a key file, another universe, a client
// certificate, and the SDK's debug log (GOOGLE_SDK_GO_LOGGING_LEVEL), which
// would write requests and their answers, tokens too, into the node's log.
var googleKept = map[string]bool{"GOOGLE_CLOUD_PROJECT": true}

// googlePrefixes are how the variables of Google's clients begin.
var googlePrefixes = []string{"GOOGLE_", "CLOUDSDK_", "GCLOUD_"}

// keepEmulators says that an emulator's variable holds beside the shim's gcp
// credential, as tests that name both need.
var keepEmulators atomic.Bool

// KeepEmulatorsForTest lets an emulator's variable hold beside the shim's gcp
// credential, and returns what undoes it. It is for tests: no program calls
// it, and nothing in the environment turns it on.
func KeepEmulatorsForTest() (undo func()) {
	before := keepEmulators.Swap(true)
	return func() { keepEmulators.Store(before) }
}

// noFile is what a variable that names a file is set to: the clients take
// it for an empty one. Unset, they would read a file under HOME.
const noFile = "/dev/null"

// PinCloudEnv keeps a node that has a credential of its operator from being
// steered away from it by its environment, which the author of the Pipeline
// sets. With the shim's aws credential every other AWS variable goes (another
// endpoint, a config file, other authorities) but the region and the retry
// settings; with its gcp credential the variables of Google's clients go but
// the project's (a key file, an emulator, another universe, a client
// certificate, the SDK's debug log). With either, the variables for other
// certificate authorities go (SSL_CERT_FILE, SSL_CERT_DIR). A file such a
// variable names may be the node's input (/dev/stdin), so an author could
// write it. Without the shim's credential nothing is changed: the
// environment's keys and endpoints are then the author's own. It returns the
// names it removed that had a value, sorted, never a value. Call it before a
// cloud client is made.
func PinCloudEnv() ([]string, error) {
	aws := os.Getenv("AWS_CONTAINER_CREDENTIALS_FULL_URI") != ""
	gcp := os.Getenv("GCE_METADATA_HOST") != ""
	if !aws && !gcp {
		return nil, nil
	}
	var gone []string
	for _, kv := range os.Environ() {
		name, value, _ := strings.Cut(kv, "=")
		drop := false
		switch {
		case name == "SSL_CERT_FILE" || name == "SSL_CERT_DIR":
			// Other authorities, with a proxy of the author's, would let a
			// server of theirs pass for the cloud's and read the token. A
			// proxy alone stays: under TLS that is checked it sees host
			// names only.
			drop = true
		case aws && strings.HasPrefix(name, "AWS_"):
			drop = !awsKept[name] && !(name == "AWS_CONFIG_FILE" && value == noFile)
		case gcp && strings.HasSuffix(name, "_EMULATOR_HOST"):
			drop = !keepEmulators.Load()
		case gcp && slices.ContainsFunc(googlePrefixes, func(p string) bool { return strings.HasPrefix(name, p) }):
			drop = !googleKept[name]
		}
		if !drop {
			continue
		}
		if err := os.Unsetenv(name); err != nil {
			return nil, err
		}
		if value != "" { // an empty one said nothing
			gone = append(gone, name)
		}
	}
	if aws {
		if err := os.Setenv("AWS_CONFIG_FILE", noFile); err != nil {
			return nil, err
		}
	}
	sort.Strings(gone)
	return gone, nil
}
