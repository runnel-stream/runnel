package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sync"
	"time"
)

// envMetadata names the address of the server the node's gcp credential
// comes from. The shim sets it, over whatever the node's env has.
const envMetadata = "GCE_METADATA_HOST"

const tokenPath = "/computeMetadata/v1/instance/service-accounts/default/token"

const (
	tokenTries = 5
	// A token is replaced so long before it ends.
	tokenEarly = time.Minute
	// One that cannot be replaced is used until so long before its end.
	tokenLast = 5 * time.Second
)

// tokenSource gives the token to send; "" is none.
type tokenSource interface {
	token(context.Context) (string, error)
	// drop forgets the token t, which Google did not take.
	drop(t string)
}

// tokenError says why there is no token. Its cause is left out where a
// server's text would be in it.
type tokenError struct{ reason string }

func (e tokenError) Error() string {
	return "the node's Google credential could not produce a token: " + e.reason
}

// metadata gets the tokens of the node's gcp credential from the shim, which
// serves them as Google's metadata server does. It is not the Google auth
// library, which would look first for GOOGLE_APPLICATION_CREDENTIALS and a
// file under HOME. The author of a Pipeline sets both, and a key file of the
// kind external_account names a URL to read a token from and another to send
// it to.
type metadata struct {
	host   string
	http   *http.Client
	limits limits

	mu     sync.Mutex
	value  string
	expiry time.Time
}

func newMetadata(host string, l limits) *metadata {
	return &metadata{host: host, http: newHTTP(), limits: l}
}

func (m *metadata) token(ctx context.Context) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.value != "" && time.Until(m.expiry) > tokenEarly {
		return m.value, nil
	}
	const needs = "the node needs credentials: {gcp: <name>}"
	if m.host == "" {
		// Not the metadata server of the machine: its account is not the
		// node's.
		return "", tokenError{"the node has no Google credential; " + needs}
	}
	tctx, cancel := context.WithTimeout(ctx, m.limits.token)
	defer cancel()
	wait := m.limits.backoff / 2
	var err error
	for n := 1; ; n++ {
		var again bool
		if again, err = m.fetch(tctx); err == nil {
			return m.value, nil
		}
		if !again || n == tokenTries || !pause(tctx, wait) {
			break
		}
		wait *= 2
	}
	if ctx.Err() != nil {
		return "", context.Cause(ctx)
	}
	if m.value != "" && time.Until(m.expiry) > tokenLast {
		return m.value, nil // still good
	}
	if tctx.Err() != nil {
		return "", tokenError{fmt.Sprintf("nothing answered within %v where the node gets it; %s", m.limits.token, needs)}
	}
	return "", tokenError{err.Error()}
}

// fetch asks once. again: another try may do better.
func (m *metadata) fetch(ctx context.Context) (again bool, err error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+m.host+tokenPath, nil)
	if err != nil {
		return false, errors.New("the address the node gets it from is not one")
	}
	req.Header.Set("Metadata-Flavor", "Google")
	req.Header.Set("User-Agent", userAgent)
	resp, err := m.http.Do(req)
	if err != nil {
		return true, errors.New("nothing answers where the node gets it")
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if s := resp.StatusCode; s != http.StatusOK {
		return s == http.StatusTooManyRequests || s >= 500,
			fmt.Errorf("HTTP %d: see the node's log lines starting \"credential gcp:\", and whether the Credential is granted to the project", s)
	}
	var t struct {
		Value   string `json:"access_token"`
		Seconds int64  `json:"expires_in"`
	}
	if err != nil || json.Unmarshal(body, &t) != nil || t.Value == "" || t.Seconds <= 0 {
		return true, errors.New("the answer has none")
	}
	m.value, m.expiry = t.Value, time.Now().Add(time.Duration(t.Seconds)*time.Second)
	return false, nil
}

func (m *metadata) drop(t string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.value == t {
		m.value = ""
	}
}
