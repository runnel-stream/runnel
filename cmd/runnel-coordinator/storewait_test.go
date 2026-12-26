package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"cloud.google.com/go/storage"
	"github.com/aws/smithy-go"
	"github.com/stretchr/testify/require"
	"google.golang.org/api/googleapi"

	"runnel.stream/runnel/internal/objstore"
)

// downStore fails every write until up is set, like a store that is not
// running yet. Like the S3 store, each error names the random probe key,
// so no two error texts are equal. Its first failures cannot connect, the
// later ones find no bucket.
type downStore struct {
	*objstore.Mem
	up    atomic.Bool
	tries atomic.Int32
}

func (s *downStore) PutIfAbsent(ctx context.Context, key string, data []byte, crc uint32) error {
	if !s.up.Load() {
		n := s.tries.Add(1)
		if n <= 3 {
			return fmt.Errorf("objstore: s3 put %s: dial tcp 10.0.0.9:9000: %w", key, syscall.ECONNREFUSED)
		}
		return fmt.Errorf("objstore: s3 put %s: request id %d: %w", key, n,
			&smithy.GenericAPIError{Code: "NoSuchBucket", Message: "The specified bucket does not exist"})
	}
	return s.Mem.PutIfAbsent(ctx, key, data, crc)
}

// fastStoreBackoff shortens the start-up retry for the test.
func fastStoreBackoff(t *testing.T) {
	minB, maxB := storeBackoffMin, storeBackoffMax
	storeBackoffMin, storeBackoffMax = time.Millisecond, 4*time.Millisecond
	t.Cleanup(func() { storeBackoffMin, storeBackoffMax = minB, maxB })
}

func TestStoreWaitRetriesUntilUp(t *testing.T) {
	fastStoreBackoff(t)
	s := &downStore{Mem: objstore.NewMem()}
	var stderr syncBuffer
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan int, 1)
	go func() { done <- run(ctx, baseArgs, noEnv, &stderr, storeOf(s)) }()
	require.Eventually(t, func() bool { return s.tries.Load() >= 5 }, 5*time.Second, time.Millisecond)
	s.up.Store(true)
	require.Eventually(t, func() bool { return strings.Contains(stderr.String(), "listening on") }, 5*time.Second, 5*time.Millisecond)
	cancel()
	require.Equal(t, exitOK, <-done, stderr.String())
	out := stderr.String()
	require.Equal(t, 1, strings.Count(out, "connection refused"), "each reason is logged once: %s", out)
	require.Equal(t, 1, strings.Count(out, "NoSuchBucket"), "each reason is logged once: %s", out)
	require.Equal(t, 1, strings.Count(out, "object store available after"), out)
}

func TestClassifyStoreError(t *testing.T) {
	for want, err := range map[string]error{
		reasonConnect: fmt.Errorf("put k1: %w", syscall.ECONNREFUSED),
		reasonBucket:  fmt.Errorf("put k2: %w", &smithy.GenericAPIError{Code: "NoSuchBucket"}),
		reasonDenied:  fmt.Errorf("put k3: %w", &smithy.GenericAPIError{Code: "InvalidAccessKeyId"}),
		reasonTimeout: fmt.Errorf("put k4: %w", context.DeadlineExceeded),
		reasonOther:   errors.New("put k5: something else"),
	} {
		require.Equal(t, want, classifyStoreError(err), err.Error())
	}
	require.Equal(t, reasonConnect, classifyStoreError(&net.DNSError{Name: "minio", IsNotFound: true}))
	require.Equal(t, reasonDenied, classifyStoreError(&smithy.GenericAPIError{Code: "AccessDenied"}))
}

// The GCS adapter's errors classify like the S3 backend's: a missing bucket
// (from its bucket check or listings, or a 404 on the probe's write of a
// fresh key) and a refusal of the credentials.
func TestClassifyGCSStoreError(t *testing.T) {
	for _, tc := range []struct {
		err  error
		want string
	}{
		{fmt.Errorf("get k1: %w", &googleapi.Error{Code: 401}), reasonDenied},
		{fmt.Errorf("put k2: %w", &googleapi.Error{Code: 403}), reasonDenied},
		{fmt.Errorf("head k3: %w", storage.ErrBucketNotExist), reasonBucket},
		{fmt.Errorf("put k4: %w", &googleapi.Error{Code: 404}), reasonBucket},
		{fmt.Errorf("put k5: %w", &googleapi.Error{Code: 500}), reasonOther},
	} {
		require.Equal(t, tc.want, classifyStoreError(tc.err), tc.err.Error())
	}
}

// A signal during the wait is a clean shutdown.
func TestStoreWaitStoppedBySignal(t *testing.T) {
	fastStoreBackoff(t)
	s := &downStore{Mem: objstore.NewMem()}
	var stderr syncBuffer
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan int, 1)
	go func() { done <- run(ctx, baseArgs, noEnv, &stderr, storeOf(s)) }()
	require.Eventually(t, func() bool { return s.tries.Load() >= 2 }, 5*time.Second, time.Millisecond)
	cancel()
	require.Equal(t, exitOK, <-done, stderr.String())
	require.Contains(t, stderr.String(), "stopped while waiting for the object store")
}

// hangingStore never answers a write before its context ends.
type hangingStore struct{ *objstore.Mem }

func (hangingStore) PutIfAbsent(ctx context.Context, _ string, _ []byte, _ uint32) error {
	<-ctx.Done()
	return ctx.Err()
}

// An attempt's own timeout is capped by the time left of the wait.
func TestStoreWaitBoundsAttempts(t *testing.T) {
	fastStoreBackoff(t)
	var stderr syncBuffer
	began := time.Now()
	code := run(context.Background(), append(baseArgs, "--store-wait", "300ms"), noEnv, &stderr,
		storeOf(hangingStore{objstore.NewMem()}))
	require.Equal(t, exitError, code)
	require.Less(t, time.Since(began), 3*time.Second, stderr.String())
}

func TestStoreWaitGivesUp(t *testing.T) {
	fastStoreBackoff(t)
	s := &downStore{Mem: objstore.NewMem()}
	var stderr syncBuffer
	began := time.Now()
	code := run(context.Background(), append(baseArgs, "--store-wait", "100ms"), noEnv, &stderr, storeOf(s))
	require.Equal(t, exitError, code)
	require.Less(t, time.Since(began), 2*time.Second)
	require.Greater(t, s.tries.Load(), int32(1))
	require.Contains(t, stderr.String(), "connection refused")
}

func TestStoreWaitZeroTriesOnce(t *testing.T) {
	fastStoreBackoff(t)
	s := &downStore{Mem: objstore.NewMem()}
	var stderr syncBuffer
	code := run(context.Background(), append(baseArgs, "--store-wait", "0"), noEnv, &stderr, storeOf(s))
	require.Equal(t, exitError, code)
	require.Equal(t, int32(1), s.tries.Load())
}

// A store without conditional create is not waited for.
func TestNoConditionalCreateNotRetried(t *testing.T) {
	var stderr syncBuffer
	began := time.Now()
	code := run(context.Background(), baseArgs, noEnv, &stderr, storeOf(noConditionalCreate{objstore.NewMem()}))
	require.Equal(t, exitError, code)
	require.Less(t, time.Since(began), time.Second)
}

func TestStoreBackoffSteps(t *testing.T) {
	var got []time.Duration
	d := time.Duration(0)
	for range 6 {
		d = nextStoreBackoff(d)
		got = append(got, d)
	}
	require.Equal(t, []time.Duration{time.Second, 2 * time.Second, 4 * time.Second, 8 * time.Second, 10 * time.Second, 10 * time.Second}, got)
}
