// Package gcsx is the Google Cloud Storage counterpart of s3x: the client,
// the way an object is named in messages, and errors put in words that are
// safe to log.
package gcsx

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"unicode"

	"cloud.google.com/go/storage"
	"google.golang.org/api/googleapi"
)

// URL names an object, or a prefix: gs://bucket/name, the name as it is.
func URL(bucket, name string) string { return "gs://" + bucket + "/" + name }

// LogURL is URL for a log line: quoted when the name has characters that do
// not print, a line end among them, so that the line stays one.
func LogURL(bucket, name string) string {
	u := URL(bucket, name)
	if strings.ContainsFunc(u, func(r rune) bool { return !unicode.IsPrint(r) }) {
		return strconv.Quote(u)
	}
	return u
}

// Explain puts err in one line that is safe to log. For an answer of Google
// that is its HTTP status and a plain sentence: the answer's message and
// body are left out, since they may name accounts. An answer of the
// metadata server, where the client gets its tokens, is left out too. For
// anything else it is the cause without the client's wrapping, or only its
// type when the cause may tell a request's URL: that of an upload lets its
// holder go on with the upload.
func Explain(err error) string {
	if err == nil {
		return ""
	}
	var te tokenError
	var st stalled
	var gu gaveUp
	switch {
	case errors.As(err, &te):
		return te.Error()
	case errors.As(err, &st):
		return st.Error()
	case errors.As(err, &gu):
		return "gave up after failing again and again: " + Explain(gu.last)
	}
	for _, e := range []error{context.Canceled, context.DeadlineExceeded} {
		if errors.Is(err, e) {
			return e.Error()
		}
	}
	if errors.Is(err, storage.ErrBucketNotExist) {
		return "no such bucket"
	}
	// A read of a missing bucket gives this too: the client does not tell.
	if errors.Is(err, storage.ErrObjectNotExist) {
		return "no such object or bucket"
	}
	var answer *googleapi.Error
	if errors.As(err, &answer) {
		return fmt.Sprintf("HTTP %d: %s", answer.Code, words(answer.Code))
	}
	inner := err
	var ue *url.Error
	if errors.As(err, &ue) {
		inner = ue.Err // the URL may name an object by the words below
	}
	// The client has no error types for these.
	switch text := inner.Error(); {
	case strings.Contains(text, "could not find default credentials"):
		return "no Google credentials: give the node a gcp credential"
	case tokenRE.MatchString(text):
		return tokenError{tokenReason(inner)}.Error()
	}
	reason := cause(err)
	if strings.Contains(reason, goAway) { // with text of the server's
		return "the storage server closed the connection (HTTP/2 GOAWAY)"
	}
	for _, text := range []string{"://", "?", "upload_id", "Location header", "malformed HTTP"} {
		if strings.Contains(reason, text) {
			return fmt.Sprintf("the request to Google Cloud Storage failed (%T)", inner)
		}
	}
	return reason
}

// goAway is in the errors of an HTTP/2 connection the server ends.
const goAway = "GOAWAY"

// words says what an HTTP status of Google's answer means.
func words(status int) string {
	switch {
	case status == http.StatusUnauthorized:
		return "Google does not accept the credential"
	case status == http.StatusForbidden:
		return "not allowed by the credential's permissions or the bucket's policy"
	case status == http.StatusNotFound:
		return "no such bucket"
	case status == http.StatusTooManyRequests:
		return "Google asks for fewer requests"
	case status >= 500:
		return "Google failed to answer; try again"
	}
	return "Google refused the request"
}

// cause is the innermost error that still says what failed: a network
// error with its address, else the last of the chain.
func cause(err error) string {
	var ue *url.Error
	if errors.As(err, &ue) {
		err = ue.Err // without the request's URL
	}
	var ne *net.OpError
	if errors.As(err, &ne) {
		return ne.Error()
	}
	for {
		in := errors.Unwrap(err)
		if in == nil {
			return err.Error()
		}
		err = in
	}
}
