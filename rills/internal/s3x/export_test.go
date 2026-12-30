package s3x

import (
	"testing"

	"github.com/aws/aws-sdk-go-v2/service/s3"
)

var SameServer = sameServer

// SetGuard replaces what New does to the SDK's client, until undo.
func SetGuard(f func(s3.HTTPClient) (s3.HTTPClient, error)) (undo func()) {
	before := guard
	guard = f
	return func() { guard = before }
}

// SetTestEndpoint sends the clients New makes to url until t ends.
func SetTestEndpoint(t *testing.T, url string) {
	testEndpoint = url
	t.Cleanup(func() { testEndpoint = "" })
}
