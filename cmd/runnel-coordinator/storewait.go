package main

import (
	"context"
	"errors"
	"net"
	"net/http"
	"syscall"
	"time"

	"cloud.google.com/go/storage"
	"github.com/aws/smithy-go"
	"google.golang.org/api/googleapi"

	"runnel.stream/runnel/internal/objstore"
)

// The start-up probe is retried after storeBackoffMin, doubling up to
// storeBackoffMax. Variables so tests can shorten them.
var (
	storeBackoffMin = time.Second
	storeBackoffMax = 10 * time.Second
)

// minAttemptTimeout is the shortest timeout of one probe attempt, however
// little of the wait is left.
const minAttemptTimeout = time.Second

// errStoreWaitStopped: the context ended while the store was waited for.
var errStoreWaitStopped = errors.New("stopped while waiting for the object store")

// Why a probe failed. Error texts name the random probe key and request
// ids, so failures are compared by these instead.
const (
	reasonConnect = "cannot connect"
	reasonBucket  = "bucket does not exist"
	reasonDenied  = "access denied"
	reasonTimeout = "timeout"
	reasonOther   = "other"
)

// classifyStoreError maps a probe failure to one of the reasons.
func classifyStoreError(err error) string {
	var apiErr smithy.APIError
	if errors.As(err, &apiErr) {
		switch apiErr.ErrorCode() {
		case "NoSuchBucket":
			return reasonBucket
		case "AccessDenied", "InvalidAccessKeyId", "SignatureDoesNotMatch", "Forbidden":
			return reasonDenied
		}
	}
	var gErr *googleapi.Error
	if errors.As(err, &gErr) {
		switch gErr.Code {
		case http.StatusNotFound:
			// The probe writes and reads a fresh key, so a 404 means the
			// bucket is missing.
			return reasonBucket
		case http.StatusUnauthorized, http.StatusForbidden:
			return reasonDenied
		}
	}
	if errors.Is(err, storage.ErrBucketNotExist) {
		return reasonBucket
	}
	var netErr net.Error
	switch {
	case errors.Is(err, context.DeadlineExceeded), errors.As(err, &netErr) && netErr.Timeout():
		return reasonTimeout
	case errors.Is(err, syscall.ECONNREFUSED), errors.Is(err, syscall.ECONNRESET), errors.Is(err, syscall.EHOSTUNREACH):
		return reasonConnect
	}
	var dnsErr *net.DNSError
	var opErr *net.OpError
	if errors.As(err, &dnsErr) || errors.As(err, &opErr) {
		return reasonConnect
	}
	return reasonOther
}

// nextStoreBackoff returns the wait after one of d.
func nextStoreBackoff(d time.Duration) time.Duration {
	if d <= 0 {
		return storeBackoffMin
	}
	return min(2*d, storeBackoffMax)
}

// probeStore probes store until it passes, retrying for up to wait (zero:
// one attempt), so a coordinator started together with its object store,
// or before its bucket exists, waits instead of exiting. A store that
// lacks conditional create is not retried. The first failure of each
// reason is logged with its text; the last failure is returned, or
// errStoreWaitStopped when ctx ends.
func probeStore(ctx context.Context, store objstore.Store, prefix string, wait time.Duration,
	logf func(string, ...any)) error {
	deadline := time.Now().Add(wait)
	logged := map[string]bool{}
	var backoff time.Duration
	for attempt := 1; ; attempt++ {
		timeout := probeTimeout
		if wait > 0 {
			timeout = min(timeout, max(time.Until(deadline), minAttemptTimeout))
		}
		pctx, cancel := context.WithTimeout(ctx, timeout)
		err := objstore.Probe(pctx, store, prefix)
		cancel()
		switch {
		case ctx.Err() != nil:
			return errStoreWaitStopped
		case err == nil:
			if attempt > 1 {
				logf("object store available after %d attempts", attempt)
			}
			return nil
		case errors.Is(err, objstore.ErrNoConditionalCreate):
			return err
		}
		backoff = nextStoreBackoff(backoff)
		if time.Now().Add(backoff).After(deadline) {
			return err
		}
		if reason := classifyStoreError(err); !logged[reason] {
			logf("object store not ready (%s), retrying for up to %s: %v", reason, wait, err)
			logged[reason] = true
		}
		select {
		case <-ctx.Done():
			return errStoreWaitStopped
		case <-time.After(backoff):
		}
	}
}
