package main

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
)

// profileName is the profile the rill makes, whatever name the project's
// own dbt_project.yml has: dbt is told to use this one.
const profileName = "runnel"

// passwordEnv is the variable the profile takes the password from. dbt masks
// variables with this prefix in what it logs, and lets no model read them.
const passwordEnv = "DBT_ENV_SECRET_PASSWORD"

// systemCA is the image's bundle of public certificate authorities. libpq
// has none of its own to check a server with.
const systemCA = "/etc/ssl/certs/ca-certificates.crt"

// writeProfile makes dir with profiles.yml, and the CA's file if there is
// one. The password is in neither.
func (c *config) writeProfile(dir string, s secrets) error {
	if err := os.Mkdir(dir, 0o700); err != nil {
		return err
	}
	t := c.Target
	out := map[string]any{"type": t.Type, "threads": t.Threads}
	switch t.Type {
	case typePostgres:
		out["host"], out["port"], out["database"], out["user"], out["schema"] = t.Host, t.Port, t.Database, t.User, t.Schema
		out["password"] = "{{ env_var('" + passwordEnv + "') }}"
		out["sslmode"] = t.SSLMode
		// With require, libpq would check a CA it is given; as in the sql
		// rill, that mode only encrypts.
		if t.SSLMode == sslVerifyFull {
			ca := systemCA
			if s.ca != nil {
				ca = filepath.Join(dir, "ca.pem")
				if err := os.WriteFile(ca, s.ca, 0o600); err != nil {
					return err
				}
			}
			out["sslrootcert"] = ca
		}
	case typeBigQuery:
		out["method"] = "oauth" // Google's default credentials
		out["project"], out["dataset"], out["priority"] = t.Project, t.Dataset, t.Priority
		if t.Location != "" {
			out["location"] = t.Location
		}
		if t.MaximumBytesBilled > 0 {
			out["maximum_bytes_billed"] = t.MaximumBytesBilled
		}
	default:
		return errors.New("no such target type")
	}
	// JSON is YAML, and leaves no question of quoting.
	b, err := json.MarshalIndent(map[string]any{
		profileName: map[string]any{"target": t.Name, "outputs": map[string]any{t.Name: out}},
	}, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(dir, "profiles.yml"), append(b, '\n'), 0o600)
}
