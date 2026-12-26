package broker

import (
	"context"
	"errors"
	"net"
	"net/http"
	"time"
)

// Source types (spec.source.type).
const (
	sourceGCPKey         = "gcp-key"
	sourceGCPImpersonate = "gcp-impersonate"
	sourceAWSKeys        = "aws-keys"
	sourceAWSAssumeRole  = "aws-assume-role"
	sourceStatic         = "static"
)

// mintLifetime is the lifetime the broker asks of every cloud source: AWS
// sessions and impersonated GCP tokens (a key's own token is about as
// long; Google sets it).
const mintLifetime = time.Hour

// sourceTimeout bounds one request to a source when Sources.HTTPClient is
// nil.
const sourceTimeout = 30 * time.Second

// Sources configures the minters of NewMinters. The endpoints are for
// tests; production leaves them empty for the real ones.
type Sources struct {
	// STSEndpoint replaces AWS STS's endpoint (default: the regional
	// endpoint of the credential's region, us-east-1 when it has none).
	STSEndpoint string
	// GoogleTokenURL replaces the token URL of service-account keys
	// (default: the key file's token_uri, else Google's).
	GoogleTokenURL string
	// IAMCredentialsEndpoint replaces the IAM Credentials API's base URL
	// (default: https://iamcredentials.googleapis.com/).
	IAMCredentialsEndpoint string
	// HTTPClient makes every request to a source; nil: a client with a
	// 30 s timeout.
	HTTPClient *http.Client
}

// NewMinters are the broker's minters by source type, for Config.Minters.
func NewMinters(s Sources) map[string]Minter {
	if s.HTTPClient == nil {
		s.HTTPClient = &http.Client{Timeout: sourceTimeout}
	}
	return map[string]Minter{
		sourceGCPKey:         &gcpKeyMinter{src: s},
		sourceGCPImpersonate: &gcpImpersonateMinter{src: s},
		sourceAWSKeys:        &awsMinter{src: s},
		sourceAWSAssumeRole:  &awsMinter{src: s, assumeRole: true},
		sourceStatic:         staticMinter{},
	}
}

// SourceError is a minter's failure in its own words (never the source's
// text, which may echo material). Permanent is a failure that trying again
// will not mend (bad material, access denied, a role that does not exist):
// the broker answers it 403; otherwise (timeouts, throttling, 5xx) 503.
// Code is the HTTP status the source answered, 0 when it did not answer.
// Cause is the underlying error, for errors.Is and errors.As; it is never
// logged nor told (an oauth2 RetrieveError, for one, echoes the response
// body): the broker logs Msg and Code.
type SourceError struct {
	Msg       string
	Permanent bool
	Code      int
	Cause     error
}

func (e *SourceError) Error() string { return e.Msg }
func (e *SourceError) Unwrap() error { return e.Cause }

func permanent(msg string, cause error) error {
	return &SourceError{Msg: msg, Permanent: true, Cause: cause}
}

func transient(msg string, cause error) error {
	return &SourceError{Msg: msg, Cause: cause}
}

// unreachable is the transient error of a request to what that got no
// answer: timed out, or not reached.
func unreachable(what string, err error) error {
	var ne net.Error
	if errors.Is(err, context.DeadlineExceeded) || (errors.As(err, &ne) && ne.Timeout()) {
		return transient(what+": timed out", err)
	}
	if errors.Is(err, context.Canceled) {
		return transient(what+": cancelled", err)
	}
	return transient(what+": no answer", err)
}

// statusError is the error of an answer with HTTP status code: transient
// for 429 and 5xx, else permanent. reason names the failure (an error
// code the source returned, or the status text).
func statusError(what string, code int, reason string, cause error) error {
	if reason == "" {
		reason = http.StatusText(code)
	}
	msg := what + ": " + reason
	return &SourceError{Msg: msg, Permanent: code != http.StatusTooManyRequests && code < 500, Code: code, Cause: cause}
}
