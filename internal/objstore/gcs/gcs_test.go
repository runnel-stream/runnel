package gcs

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strconv"
	"sync"
	"testing"
	"time"

	"cloud.google.com/go/storage"
	"github.com/stretchr/testify/require"
	"google.golang.org/api/iterator"

	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/objstore"
	"runnel.stream/runnel/internal/objstore/storetest"
	"runnel.stream/runnel/internal/wire"
)

// projectEnv names the Google Cloud project the tests create their buckets
// in; without it they skip. Credentials come from Application Default
// Credentials.
const projectEnv = names.EnvPrefix + "TEST_GCS_PROJECT"

// locationEnv names the location of the test buckets; defaultLocation
// when it is empty.
const locationEnv = names.EnvPrefix + "TEST_GCS_LOCATION"

const defaultLocation = "europe-west2"

// newTestStore returns a store on a fresh bucket in the project named by
// RUNNEL_TEST_GCS_PROJECT, emptied and removed when t ends; it skips t when
// the variable is not set.
func newTestStore(t *testing.T) *Store {
	t.Helper()
	project := os.Getenv(projectEnv)
	if project == "" {
		t.Skipf("%s not set", projectEnv)
	}
	location := os.Getenv(locationEnv)
	if location == "" {
		location = defaultLocation
	}
	ctx := context.Background()
	bucket := fmt.Sprintf("%s-test-%d", names.Product, time.Now().UnixNano())
	s, err := New(ctx, Config{Bucket: bucket})
	require.NoError(t, err)
	b := s.client.Bucket(bucket)
	err = b.Create(ctx, project, &storage.BucketAttrs{
		Location:                 location,
		UniformBucketLevelAccess: storage.UniformBucketLevelAccess{Enabled: true},
		SoftDeletePolicy:         &storage.SoftDeletePolicy{RetentionDuration: 0},
	})
	if err != nil {
		s.Close()
		require.NoError(t, err)
	}
	t.Cleanup(func() {
		defer s.Close()
		// The bucket is emptied through the client and not through
		// Store.List, so that cleanup does not depend on the store's
		// listing.
		it := b.Objects(ctx, &storage.Query{Prefix: ""})
		for {
			o, err := it.Next()
			if errors.Is(err, iterator.Done) {
				break
			}
			require.NoError(t, err)
			require.NoError(t, s.Delete(ctx, o.Name))
		}
		require.NoError(t, b.Delete(ctx))
	})
	return s
}

func TestContract(t *testing.T) {
	storetest.Run(t, func(t *testing.T) objstore.Store { return newTestStore(t) })
}

func TestDeleteMissing(t *testing.T) {
	s := newTestStore(t)
	require.NoError(t, s.Delete(context.Background(), "never/written"))
}

func TestErrorsNameOpAndKey(t *testing.T) {
	if os.Getenv(projectEnv) == "" {
		t.Skipf("%s not set", projectEnv)
	}
	s, err := New(context.Background(), Config{Bucket: "runnel-no-such-bucket-" + strconv.FormatInt(time.Now().UnixNano(), 36)})
	require.NoError(t, err)
	_, _, err = s.Get(context.Background(), "k")
	require.ErrorContains(t, err, "objstore: gcs get k:")
	require.NotErrorIs(t, err, objstore.ErrNotFound)
}

func TestMissingBucketIsNotNotFound(t *testing.T) {
	if os.Getenv(projectEnv) == "" {
		t.Skipf("%s not set", projectEnv)
	}
	ctx := context.Background()
	s, err := New(ctx, Config{Bucket: "runnel-no-such-bucket-" + strconv.FormatInt(time.Now().UnixNano(), 36)})
	require.NoError(t, err)
	t.Cleanup(func() { s.Close() })

	_, _, err = s.Head(ctx, "k")
	require.ErrorContains(t, err, "objstore: gcs head k:")
	require.NotErrorIs(t, err, objstore.ErrNotFound)
	require.ErrorIs(t, err, storage.ErrBucketNotExist)

	err = s.Delete(ctx, "k")
	require.ErrorContains(t, err, "objstore: gcs delete k:")
	require.NotErrorIs(t, err, objstore.ErrNotFound)
	require.ErrorIs(t, err, storage.ErrBucketNotExist)
}

func TestConcurrentPutIfAbsent(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	const writers = 8
	errs := make([]error, writers)
	var wg sync.WaitGroup
	for i := range writers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			data := []byte(fmt.Sprintf("writer-%d", i))
			errs[i] = s.PutIfAbsent(ctx, "race/k", data, wire.CRC32C(data))
		}()
	}
	wg.Wait()
	won := -1
	for i, err := range errs {
		if err == nil {
			require.Equal(t, -1, won, "two writers won")
			won = i
			continue
		}
		require.ErrorIs(t, err, objstore.ErrExists)
	}
	require.NotEqual(t, -1, won)
	got, _, err := s.Get(ctx, "race/k")
	require.NoError(t, err)
	require.Equal(t, fmt.Sprintf("writer-%d", won), string(got))
}

func TestListAfterWrite(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	for i := range 200 {
		k := fmt.Sprintf("law/%04d", i)
		data := []byte(k)
		require.NoError(t, s.PutIfAbsent(ctx, k, data, wire.CRC32C(data)))
		objs, err := s.List(ctx, "law/")
		require.NoError(t, err)
		require.Len(t, objs, i+1)
		require.Equal(t, k, objs[i].Key)
	}
}

func TestBoundedListDirsSmallPages(t *testing.T) {
	// Through objstore.Bounded, as the coordinator uses it.
	s := newTestStore(t)
	s.SetPageSize(2)
	ctx := context.Background()
	for _, k := range []string{"p/a/1", "p/a/2", "p/a0", "p/b/1", "p/c", "p/d/1", "p/e/1"} {
		require.NoError(t, s.PutIfAbsent(ctx, k, []byte(k), wire.CRC32C([]byte(k))))
	}
	dirs, err := objstore.Bounded(s, 10*time.Second).ListDirs(ctx, "p/")
	require.NoError(t, err)
	require.Equal(t, []string{"a", "b", "d", "e"}, dirs)
}
