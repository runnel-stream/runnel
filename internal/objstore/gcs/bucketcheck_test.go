package gcs

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"cloud.google.com/go/storage"
	"github.com/stretchr/testify/require"
	"google.golang.org/api/option"

	"runnel.stream/runnel/internal/objstore"
)

// fakeCheck is a bucket check that counts its calls and answers err.
type fakeCheck struct {
	calls int
	err   error
}

func (f *fakeCheck) check(context.Context) error {
	f.calls++
	return f.err
}

// storeWithCheck returns a store without a client whose bucket check is f
// and whose clock is *now.
func storeWithCheck(f *fakeCheck, now *time.Time) *Store {
	return &Store{checkBucket: f.check, now: func() time.Time { return *now }}
}

func TestNotFoundTrustsConfirmationFor30s(t *testing.T) {
	ctx := context.Background()
	now := time.Unix(1000, 0)
	f := &fakeCheck{}
	s := storeWithCheck(f, &now)

	err := s.notFoundOr(ctx, objstore.OpGet, "k", storage.ErrObjectNotExist)
	require.ErrorIs(t, err, objstore.ErrNotFound)
	require.Equal(t, 1, f.calls)

	now = now.Add(bucketTrust - time.Second)
	require.ErrorIs(t, s.notFoundOr(ctx, objstore.OpHead, "k", storage.ErrObjectNotExist), objstore.ErrNotFound)
	require.NoError(t, s.bucketExists(ctx, objstore.OpDelete, "k"))
	require.Equal(t, 1, f.calls, "a confirmation is trusted for bucketTrust")

	now = now.Add(time.Second)
	require.ErrorIs(t, s.notFoundOr(ctx, objstore.OpGet, "k", storage.ErrObjectNotExist), objstore.ErrNotFound)
	require.Equal(t, 2, f.calls, "past bucketTrust the bucket is checked again")
}

func TestNotFoundOfMissingBucket(t *testing.T) {
	ctx := context.Background()
	now := time.Unix(1000, 0)
	f := &fakeCheck{err: storage.ErrBucketNotExist}
	s := storeWithCheck(f, &now)

	err := s.notFoundOr(ctx, objstore.OpGet, "k", storage.ErrObjectNotExist)
	require.ErrorContains(t, err, "objstore: gcs get k:")
	require.ErrorIs(t, err, storage.ErrBucketNotExist)
	require.NotErrorIs(t, err, objstore.ErrNotFound)

	err = s.bucketExists(ctx, objstore.OpDelete, "k")
	require.ErrorContains(t, err, "objstore: gcs delete k:")
	require.ErrorIs(t, err, storage.ErrBucketNotExist)
	require.Equal(t, 2, f.calls, "a missing bucket is not cached")
}

func TestNotFoundWhenCheckFails(t *testing.T) {
	ctx := context.Background()
	now := time.Unix(1000, 0)
	denied := errors.New("permission denied")
	f := &fakeCheck{err: denied}
	s := storeWithCheck(f, &now)

	err := s.notFoundOr(ctx, objstore.OpHead, "k", storage.ErrObjectNotExist)
	require.ErrorContains(t, err, "objstore: gcs head k:")
	require.ErrorIs(t, err, denied)
	require.NotErrorIs(t, err, objstore.ErrNotFound)

	f.err = nil
	require.ErrorIs(t, s.notFoundOr(ctx, objstore.OpHead, "k", storage.ErrObjectNotExist), objstore.ErrNotFound)
	require.Equal(t, 2, f.calls, "a failed check is not cached")
}

func TestOtherErrorsSkipBucketCheck(t *testing.T) {
	now := time.Unix(1000, 0)
	f := &fakeCheck{}
	s := storeWithCheck(f, &now)
	boom := errors.New("boom")
	err := s.notFoundOr(context.Background(), objstore.OpGet, "k", boom)
	require.ErrorIs(t, err, boom)
	require.ErrorContains(t, err, "objstore: gcs get k:")
	require.Zero(t, f.calls)
}

// TestBucketListable runs the real bucket check against a local stand-in
// for the JSON API (no Google Cloud): it asks for one object and maps the
// answers.
func TestBucketListable(t *testing.T) {
	for _, c := range []struct {
		name    string
		status  int
		body    string
		wantErr error // nil: the bucket exists
		other   bool  // an error that is not ErrBucketNotExist
	}{
		{name: "empty bucket", status: http.StatusOK, body: `{"kind":"storage#objects"}`},
		{name: "one object", status: http.StatusOK, body: `{"kind":"storage#objects","items":[{"name":"a"}],"nextPageToken":"t"}`},
		{name: "missing bucket", status: http.StatusNotFound, body: `{"error":{"code":404,"message":"The specified bucket does not exist."}}`, wantErr: storage.ErrBucketNotExist},
		{name: "denied", status: http.StatusForbidden, body: `{"error":{"code":403,"message":"denied"}}`, other: true},
	} {
		t.Run(c.name, func(t *testing.T) {
			var maxResults []string
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				maxResults = append(maxResults, r.URL.Query().Get("maxResults"))
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(c.status)
				w.Write([]byte(c.body))
			}))
			defer srv.Close()
			ctx := context.Background()
			client, err := storage.NewClient(ctx, option.WithEndpoint(srv.URL+"/storage/v1/"), option.WithoutAuthentication())
			require.NoError(t, err)
			defer client.Close()

			err = bucketListable(ctx, client.Bucket("b"))
			switch {
			case c.wantErr != nil:
				require.ErrorIs(t, err, c.wantErr)
			case c.other:
				require.Error(t, err)
				require.NotErrorIs(t, err, storage.ErrBucketNotExist)
			default:
				require.NoError(t, err)
			}
			require.NotEmpty(t, maxResults)
			require.Equal(t, "1", maxResults[0])
		})
	}
}
