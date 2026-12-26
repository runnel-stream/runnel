package gcsx

import (
	"context"
	"net/http"

	"google.golang.org/api/option"
)

// SetHTTPClient replaces what finds the credentials, until undo.
func SetHTTPClient(f func(context.Context, ...option.ClientOption) (*http.Client, string, error)) (undo func()) {
	before := newHTTPClient
	newHTTPClient = f
	return func() { newHTTPClient = before }
}
