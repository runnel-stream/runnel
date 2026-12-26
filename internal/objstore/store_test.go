package objstore

import (
	"context"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/wire"
)

// s3EndpointEnv names the env var that enables TestS3.
var s3EndpointEnv = names.EnvPrefix + "TEST_S3_ENDPOINT"

func put(t *testing.T, s Store, key string, data []byte) {
	t.Helper()
	require.NoError(t, s.PutIfAbsent(context.Background(), key, data, wire.CRC32C(data)))
}

// TestMemGetDetectsCorruption is not a case of the contract (storetest):
// stored bytes can only be altered behind the store's back in Mem.
func TestMemGetDetectsCorruption(t *testing.T) {
	ctx := context.Background()
	m := NewMem()
	put(t, m, "corrupt/a", []byte("pristine"))
	corrupt(m, "corrupt/a")
	_, _, err := m.Get(ctx, "corrupt/a")
	require.Error(t, err)
	require.NotErrorIs(t, err, ErrNotFound)
}

// corrupt flips a bit of the stored bytes of key without updating its CRC.
func corrupt(m *Mem, key string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	o := m.objects[key]
	o.data[0] ^= 0x01
}

func TestMemFailNext(t *testing.T) {
	ctx := context.Background()
	boom := errors.New("boom")
	m := NewMem()
	data := []byte("x")

	m.FailNext("put", 2, boom)
	for range 2 {
		require.ErrorIs(t, m.PutIfAbsent(ctx, "k", data, wire.CRC32C(data)), boom)
	}
	_, _, err := m.Get(ctx, "k")
	require.ErrorIs(t, err, ErrNotFound, "failed puts must have no effect")
	put(t, m, "k", data)

	m.FailNext("get", 1, boom)
	_, _, err = m.Get(ctx, "k")
	require.ErrorIs(t, err, boom)
	_, _, err = m.Get(ctx, "k")
	require.NoError(t, err)

	m.FailNext("head", 1, boom)
	_, _, err = m.Head(ctx, "k")
	require.ErrorIs(t, err, boom)
	_, _, err = m.Head(ctx, "k")
	require.NoError(t, err)

	m.FailNext("list", 1, boom)
	_, err = m.List(ctx, "")
	require.ErrorIs(t, err, boom)
	got, err := m.List(ctx, "")
	require.NoError(t, err)
	require.Len(t, got, 1)
}

func TestMemPutSucceedsButReportsError(t *testing.T) {
	ctx := context.Background()
	m := NewMem()
	data := []byte("landed")

	m.PutSucceedsButReportsError(1)
	err := m.PutIfAbsent(ctx, "k", data, wire.CRC32C(data))
	require.Error(t, err)
	require.NotErrorIs(t, err, ErrExists)
	got, _, err := m.Get(ctx, "k")
	require.NoError(t, err)
	require.Equal(t, data, got)

	// A retry by the caller now sees the write that landed.
	require.ErrorIs(t, m.PutIfAbsent(ctx, "k", data, wire.CRC32C(data)), ErrExists)
	put(t, m, "k2", data) // the injection is used up
}

func TestMemConcurrentPutIfAbsent(t *testing.T) {
	ctx := context.Background()
	m := NewMem()
	const n = 32
	errs := make(chan error, n)
	for i := range n {
		go func() {
			data := []byte{byte(i)}
			errs <- m.PutIfAbsent(ctx, "race", data, wire.CRC32C(data))
		}()
	}
	wins := 0
	for range n {
		err := <-errs
		if err == nil {
			wins++
		} else {
			require.ErrorIs(t, err, ErrExists)
		}
	}
	require.Equal(t, 1, wins)
}

// overwriting is a Store whose PutIfAbsent never reports ErrExists, like an
// S3-compatible store that ignores If-None-Match.
type overwriting struct{ Store }

func (o overwriting) PutIfAbsent(ctx context.Context, key string, data []byte, crc32c uint32) error {
	_ = o.Store.Delete(ctx, key)
	return o.Store.PutIfAbsent(ctx, key, data, crc32c)
}

func TestProbeDetectsMissingConditionalCreate(t *testing.T) {
	ctx := context.Background()
	m := NewMem()
	err := Probe(ctx, overwriting{m}, "probe/")
	require.ErrorIs(t, err, ErrNoConditionalCreate)
	left, err := m.List(ctx, "probe/")
	require.NoError(t, err)
	require.Empty(t, left)
}

// newTestS3 returns an S3 store on a fresh bucket of the store named by
// RUNNEL_TEST_S3_ENDPOINT, emptied and removed when t ends; it skips t when
// the variable is not set.
func newTestS3(t *testing.T) *S3 {
	t.Helper()
	endpoint := os.Getenv(s3EndpointEnv)
	if endpoint == "" {
		t.Skipf("%s not set", s3EndpointEnv)
	}
	ctx := context.Background()
	bucket := fmt.Sprintf("%s-test-%d", names.Product, time.Now().UnixNano())
	s, err := NewS3(ctx, S3Config{
		Endpoint:  endpoint,
		Region:    "us-east-1",
		Bucket:    bucket,
		AccessKey: "minioadmin",
		SecretKey: "minioadmin",
		PathStyle: true,
	})
	require.NoError(t, err)
	_, err = s.client.CreateBucket(ctx, &s3.CreateBucketInput{Bucket: aws.String(bucket)})
	require.NoError(t, err)
	t.Cleanup(func() {
		objs, err := s.List(ctx, "")
		require.NoError(t, err)
		for _, o := range objs {
			require.NoError(t, s.Delete(ctx, o.Key))
		}
		_, err = s.client.DeleteBucket(ctx, &s3.DeleteBucketInput{Bucket: aws.String(bucket)})
		require.NoError(t, err)
	})
	return s
}

// putMany writes n keys prefix%05d, out of order and concurrently, and
// returns them sorted.
func putMany(t *testing.T, s Store, prefix string, n int) []ObjectInfo {
	t.Helper()
	ctx := context.Background()
	want := make([]ObjectInfo, n)
	for i := range n {
		key := fmt.Sprintf("%s%05d", prefix, i)
		want[i] = ObjectInfo{Key: key, Size: int64(len(key))}
	}
	const workers = 16
	errs := make(chan error, workers)
	for w := range workers {
		go func() {
			var err error
			for i := w; i < n && err == nil; i += workers {
				key := want[(i*7919)%n].Key // written out of order
				err = s.PutIfAbsent(ctx, key, []byte(key), wire.CRC32C([]byte(key)))
			}
			errs <- err
		}()
	}
	for range workers {
		require.NoError(t, <-errs)
	}
	return want
}

func TestMemStall(t *testing.T) {
	ctx := context.Background()
	m := NewMem()
	put(t, m, "k", []byte("x"))

	release := m.Stall(OpGet)
	got := make(chan error, 1)
	go func() {
		_, _, err := m.Get(ctx, "k")
		got <- err
	}()
	require.Eventually(t, func() bool { return m.Calls(OpGet) == 1 }, time.Second, time.Millisecond)
	_, _, err := m.Head(ctx, "k") // other ops pass
	require.NoError(t, err)
	select {
	case err := <-got:
		t.Fatalf("stalled Get returned %v", err)
	case <-time.After(20 * time.Millisecond):
	}
	release()
	require.NoError(t, <-got)
	release() // twice is harmless

	release = m.Stall() // every op
	defer release()
	cctx, cancel := context.WithTimeout(ctx, 20*time.Millisecond)
	defer cancel()
	require.ErrorIs(t, m.Delete(cctx, "k"), context.DeadlineExceeded)
	require.ErrorIs(t, m.ListPages(cctx, "", "", func([]ObjectInfo) error { return nil }), context.DeadlineExceeded)
	require.Equal(t, 1, m.Calls(OpDelete))
	require.Equal(t, 1, m.Calls(OpList))
	require.Equal(t, 1, m.Calls(OpHead))
}

// A stall composes with an armed failure: the call waits, then fails.
func TestMemStallThenFail(t *testing.T) {
	ctx := context.Background()
	m := NewMem()
	boom := errors.New("boom")
	m.FailNext(OpGet, 1, boom)
	release := m.Stall(OpGet)
	time.AfterFunc(10*time.Millisecond, release)
	_, _, err := m.Get(ctx, "k")
	require.ErrorIs(t, err, boom)
}
