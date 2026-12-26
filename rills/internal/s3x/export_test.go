package s3x

import "github.com/aws/aws-sdk-go-v2/service/s3"

var SameServer = sameServer

// SetGuard replaces what New does to the SDK's client, until undo.
func SetGuard(f func(s3.HTTPClient) (s3.HTTPClient, error)) (undo func()) {
	before := guard
	guard = f
	return func() { guard = before }
}
