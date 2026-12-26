package shim

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// fileName reports whether s can be one path element: not empty, not "."
// or "..", no separator.
func fileName(s string) bool {
	return s != "" && s != "." && s != ".." && !strings.ContainsAny(s, `/\`) && !strings.ContainsRune(s, 0)
}

// writeFiles writes m's files: for gcp the access token and for aws the
// keys (as credential_process output) to tokensDir/<kind>, for static
// each value to credentialsDir/<name>/<key>. Each is replaced atomically,
// readable by the shim's user only (0400): the node's program runs as it.
func (cs *credServer) writeFiles(ref CredentialRef, m *minted) error {
	switch ref.Kind {
	case kindGCP:
		return writeAtomic(cs.tokensDir, ref.Kind, []byte(m.Token))
	case kindAWS:
		b, err := json.Marshal(awsProcessCredentials{Version: 1, AccessKeyId: m.AccessKeyID, SecretAccessKey: m.SecretAccessKey,
			SessionToken: m.SessionToken, Expiration: m.Expiry.UTC().Format(time.RFC3339)})
		if err != nil {
			return err
		}
		return writeAtomic(cs.tokensDir, ref.Kind, b)
	case kindStatic:
		dir := filepath.Join(cs.credentialsDir, ref.Name)
		for k, v := range m.Values {
			if err := writeAtomic(dir, k, []byte(v)); err != nil {
				return err
			}
		}
	}
	return nil
}

// removeTokenFile removes kind's token file, whose credential expired.
func (cs *credServer) removeTokenFile(kind string) {
	if kind == kindStatic {
		return
	}
	_ = os.Remove(filepath.Join(cs.tokensDir, kind))
}

// writeAtomic replaces dir/name with data, mode 0400: written to a
// temporary file beside it, then renamed over it, so a reader sees the
// old content or the new, never a part. Errors name the path only.
func writeAtomic(dir, name string, data []byte) (err error) {
	path := filepath.Join(dir, name)
	defer func() {
		if err != nil {
			err = fmt.Errorf("writing %s: %w", path, unwrapPath(err))
		}
	}()
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	f, err := os.CreateTemp(dir, "."+name+".*")
	if err != nil {
		return err
	}
	defer func() {
		if err != nil {
			_ = f.Close()
			_ = os.Remove(f.Name())
		}
	}()
	if _, err = f.Write(data); err != nil {
		return err
	}
	if err = f.Chmod(0o400); err != nil {
		return err
	}
	if err = f.Close(); err != nil {
		return err
	}
	return os.Rename(f.Name(), path)
}

// unwrapPath drops the path of a *PathError, which the message names
// already.
func unwrapPath(err error) error {
	var pe *os.PathError
	if errors.As(err, &pe) {
		return pe.Err
	}
	return err
}
