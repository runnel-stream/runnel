package shim

import (
	"crypto/subtle"
	"encoding/json"
	"net/http"
	"time"
)

// awsPath is the AWS container-credentials endpoint of the credential
// server (AWS_CONTAINER_CREDENTIALS_FULL_URI).
const awsPath = "/aws"

// awsCredentials is the answer of the AWS container-credentials endpoint.
type awsCredentials struct {
	AccessKeyId     string //nolint:revive // the AWS SDKs' field names
	SecretAccessKey string
	Token           string
	Expiration      string // RFC 3339
}

// awsProcessCredentials is the aws token file: the output format of an
// AWS credential_process, so that `cat` of it can be one.
type awsProcessCredentials struct {
	Version         int
	AccessKeyId     string //nolint:revive // the AWS SDKs' field names
	SecretAccessKey string
	SessionToken    string
	Expiration      string // RFC 3339
}

// serveAWS answers GET /aws for the program holding the server's bearer
// (AWS_CONTAINER_AUTHORIZATION_TOKEN, sent as the Authorization header).
func (cs *credServer) serveAWS(w http.ResponseWriter, r *http.Request, e *credEntry) {
	if subtle.ConstantTimeCompare([]byte(r.Header.Get("Authorization")), []byte(cs.bearer)) != 1 {
		writeAWSError(w, http.StatusUnauthorized, "Unauthorized", "the Authorization header is not this pod's AWS_CONTAINER_AUTHORIZATION_TOKEN")
		return
	}
	if r.Method != http.MethodGet {
		writeAWSError(w, http.StatusMethodNotAllowed, "MethodNotAllowed", "only GET")
		return
	}
	m, reason := cs.current(r.Context(), e)
	if m == nil {
		writeAWSError(w, http.StatusServiceUnavailable, "CredentialsUnavailable", "credential aws: "+reason)
		return
	}
	writeCredJSON(w, http.StatusOK, awsCredentials{AccessKeyId: m.AccessKeyID, SecretAccessKey: m.SecretAccessKey,
		Token: m.SessionToken, Expiration: m.Expiry.UTC().Format(time.RFC3339)})
}

func writeAWSError(w http.ResponseWriter, code int, awsCode, msg string) {
	writeCredJSON(w, code, map[string]string{"code": awsCode, "message": msg})
}

func writeCredJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}
