//go:build kind

package kind

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os/exec"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	v1 "runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/batch"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/objstore"
	"runnel.stream/runnel/internal/stream"
	"runnel.stream/runnel/test/harness"
)

// Streams are read for assertions straight from the dev MinIO, through a
// `kubectl port-forward` to its Service that this test process starts,
// with the credentials of the rendered manifests. A port-forward is not
// filtered by NetworkPolicy, which lets only the coordinator reach MinIO.
// (The read API, tested in its own right, is reached through readapi.go.)

const (
	// minioService and minioPort are the dev MinIO Service (deploy/dev).
	minioService = "svc/minio"
	minioPort    = "9000"
	// forwardStart bounds waiting for the port-forward to listen.
	forwardStart = 30 * time.Second
	// storeAttempts is how often a store operation is tried, restarting
	// the port-forward in between.
	storeAttempts = 3
)

// keyPrefix is the coordinator's object key prefix: deploy/base leaves its
// --prefix flag at the default, the product name.
var keyPrefix = names.Product

// forwarder is the port-forward to MinIO and a store client through it,
// started on first use and restarted when it has died.
type forwarder struct {
	mu    sync.Mutex
	cmd   *exec.Cmd
	done  chan struct{} // closed when cmd has exited
	store *objstore.S3
}

// get returns a store client through a live port-forward.
func (f *forwarder) get(e *env) (*objstore.S3, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.cmd != nil {
		select {
		case <-f.done:
			f.cmd = nil
		default:
			return f.store, nil
		}
	}
	pf, err := startPortForward(e, names.SystemNamespace, minioService, minioPort)
	if err != nil {
		return nil, err
	}
	store, err := objstore.NewS3(context.Background(), objstore.S3Config{
		Endpoint: "http://127.0.0.1:" + strconv.Itoa(pf.port), Region: e.storage.Region, Bucket: e.storage.Bucket,
		AccessKey: e.storage.AccessKey, SecretKey: e.storage.SecretKey, PathStyle: true,
	})
	if err != nil {
		pf.stop()
		return nil, err
	}
	f.cmd, f.done, f.store = pf.cmd, pf.done, store
	return store, nil
}

// stop ends the port-forward.
func (f *forwarder) stop() {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.cmd != nil {
		_ = f.cmd.Process.Kill()
		<-f.done
		f.cmd = nil
	}
}

// portForward is a running `kubectl port-forward` to one remote port.
type portForward struct {
	cmd  *exec.Cmd
	done chan struct{} // closed when cmd has exited
	port int           // the local port, on 127.0.0.1
}

// startPortForward starts `kubectl port-forward` in ns to target (such as
// svc/minio or pod/<name>) on remotePort and waits until it listens.
func startPortForward(e *env, ns, target, remotePort string) (*portForward, error) {
	cmd := e.kubectl("-n", ns, "port-forward", "--address", "127.0.0.1", target, ":"+remotePort)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, err
	}
	// Read only after the process has exited (done is closed).
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("kubectl port-forward: %w", err)
	}
	done := make(chan struct{})
	ports := make(chan int, 1)
	go func() {
		// Keep reading: kubectl writes a line per connection and would
		// block on a full pipe.
		sc := bufio.NewScanner(stdout)
		for sc.Scan() {
			if p, ok := ForwardedPort(sc.Text()); ok {
				select {
				case ports <- p:
				default:
				}
			}
		}
		_, _ = io.Copy(io.Discard, stdout)
		_ = cmd.Wait()
		close(done)
	}()
	select {
	case port := <-ports:
		return &portForward{cmd: cmd, done: done, port: port}, nil
	case <-done:
		return nil, fmt.Errorf("kubectl port-forward to %s/%s exited before it listened: %s", ns, target, bytes.TrimSpace(stderr.Bytes()))
	case <-time.After(forwardStart):
		_ = cmd.Process.Kill()
		<-done
		return nil, fmt.Errorf("kubectl port-forward to %s/%s did not listen within %v: %s", ns, target, forwardStart, bytes.TrimSpace(stderr.Bytes()))
	}
}

// stop ends the port-forward.
func (p *portForward) stop() {
	_ = p.cmd.Process.Kill()
	<-p.done
}

// withStore runs op against the store, restarting the port-forward and
// retrying when it fails.
func withStore(t *testing.T, op func(*objstore.S3) error) {
	t.Helper()
	var err error
	for i := range storeAttempts {
		var s *objstore.S3
		if s, err = cluster.fwd.get(cluster); err == nil {
			if err = op(s); err == nil {
				return
			}
		}
		t.Logf("store operation, try %d: %v", i+1, err)
		cluster.fwd.stop()
	}
	require.NoError(t, err)
}

// storeDo is withStore that returns the error instead of failing the test
// (for a caller that must clean up first).
func storeDo(op func(*objstore.S3) error) error {
	var err error
	for range storeAttempts {
		var s *objstore.S3
		if s, err = cluster.fwd.get(cluster); err == nil {
			if err = op(s); err == nil {
				return nil
			}
		}
		cluster.fwd.stop()
	}
	return err
}

// storedBytes is the size and number of the objects under prefix, from a
// paged listing.
func storedBytes(t *testing.T, prefix string) (size int64, objects int) {
	t.Helper()
	withStore(t, func(s *objstore.S3) error {
		size, objects = 0, 0
		return s.ListPages(context.Background(), prefix, "", func(page []objstore.ObjectInfo) error {
			for _, o := range page {
				size += o.Size
				objects++
			}
			return nil
		})
	})
	return size, objects
}

// deletePrefix deletes every object under prefix (a test's own run, after
// an abort); it returns how many it deleted.
func deletePrefix(prefix string) (int, error) {
	n := 0
	err := storeDo(func(s *objstore.S3) error {
		ctx := context.Background()
		return s.ListPages(ctx, prefix, "", func(page []objstore.ObjectInfo) error {
			keys := make([]string, 0, len(page))
			for _, o := range page {
				keys = append(keys, o.Key)
			}
			n += len(keys)
			return s.DeleteMany(ctx, keys)
		})
	})
	return n, err
}

func streamKey(run *v1.Run, node, port string) stream.Key {
	return stream.Key{Namespace: run.Namespace, RunUID: string(run.UID), Node: node, Port: port}
}

// readStream lists node's port stream, calls begin with where its view
// begins (its trim point, Index.Start) and ends, and then each with the
// valid bytes of every segment of the view in order, as test/harness does.
// A retry calls begin again.
func readStream(t *testing.T, run *v1.Run, node, port string, begin func(start, end uint64), each func([]byte)) {
	t.Helper()
	withStore(t, func(s *objstore.S3) error {
		ctx := context.Background()
		objs, err := s.List(ctx, stream.PortPrefix(keyPrefix, streamKey(run, node, port)))
		if err != nil {
			return err
		}
		ix, err := stream.BuildIndex(objs)
		if err != nil {
			return err
		}
		begin(ix.Start, ix.End)
		for _, seg := range ix.Segments {
			data, _, err := s.Get(ctx, seg.Key)
			if err != nil {
				return err
			}
			each(data[:seg.ValidLen])
		}
		return nil
	})
}

// streamBytes is node's port stream from its trim point.
func streamBytes(t *testing.T, run *v1.Run, node, port string) []byte {
	t.Helper()
	var out []byte
	readStream(t, run, node, port, func(start, end uint64) { out = make([]byte, 0, end-start) },
		func(b []byte) { out = append(out, b...) })
	return out
}

// streamLen is the length of node's port stream as the store holds it
// (its whole length, a trimmed prefix included).
func streamLen(t *testing.T, run *v1.Run, node, port string) uint64 {
	t.Helper()
	var n uint64
	withStore(t, func(s *objstore.S3) error {
		objs, err := s.List(context.Background(), stream.PortPrefix(keyPrefix, streamKey(run, node, port)))
		if err != nil {
			return err
		}
		ix, err := stream.BuildIndex(objs)
		n = ix.End
		return err
	})
	return n
}

// streamDigest is the length and SHA-256 of node's port stream from its
// trim point (harness.Digest.Start), computed one segment at a time.
func streamDigest(t *testing.T, run *v1.Run, node, port string) harness.Digest {
	t.Helper()
	var d harness.Digest
	h := sha256.New()
	readStream(t, run, node, port, func(start, _ uint64) { h.Reset(); d.Start, d.Len = start, 0 }, func(b []byte) {
		h.Write(b)
		d.Len += uint64(len(b))
	})
	h.Sum(d.SHA256[:0])
	return d
}

// sealed reports whether node's port stream is sealed, by the rule every
// reader of the store applies (stream.StoredNode), as test/harness reads
// it: the successor key of its newest epoch says so, or its sealed.json
// exists. sealed.json is written after the key, so its presence settles
// it; it is also the only mark of a sealed parallel node's port, which has
// no successor key and is not read with StoredNode.
//
// It supports the ports of a node that is not parallel, and a parallel
// node's port only once it is sealed: a port without sealed.json is read
// with StoredNode, which is not meant for a parallel node's records. No
// caller asks it about an unsealed parallel node. A caller that needs to
// tell whether a parallel node's port is sealed yet checks its sealed.json
// alone, as test/harness does.
func sealed(t *testing.T, run *v1.Run, node, port string) bool {
	t.Helper()
	var found bool
	withStore(t, func(s *objstore.S3) error {
		ctx := context.Background()
		_, _, err := s.Head(ctx, stream.SealedKey(keyPrefix, streamKey(run, node, port)))
		if found = err == nil; found || !errors.Is(err, objstore.ErrNotFound) {
			return err
		}
		// Whether a port is sealed depends neither on the node's other
		// ports nor on its mode, which only decide what is released.
		ports, err := stream.StoredNode(ctx, s, keyPrefix, run.Namespace, string(run.UID), node, []string{port}, stream.ModeReplay)
		if err != nil {
			return err
		}
		found = ports[port].Sealed
		return nil
	})
	return found
}

// A parallel node's output is not stored as segments of its own: release
// records place committed batch output in the stream (internal/batch).

func batchKey(run *v1.Run, node string) batch.Key {
	return batch.Key{Prefix: keyPrefix, Namespace: run.Namespace, RunUID: string(run.UID), Node: node}
}

// readReleased is readStream for a parallel node's port: its release
// records, read through internal/batch from the port's trim point (0 when
// the node's records are not trimmed) up to the released end.
func readReleased(t *testing.T, run *v1.Run, node, port string, begin func(start, end uint64), each func([]byte)) {
	t.Helper()
	withStore(t, func(s *objstore.S3) error {
		ctx := context.Background()
		o, err := batch.OpenOutput(ctx, s, batchKey(run, node), port, nil)
		if err != nil {
			return err
		}
		start, end := o.TrimPoint(), o.End()
		begin(start, end)
		for off := start; off < end; {
			b, err := o.ReadAt(ctx, off, 8<<20)
			if err != nil {
				return fmt.Errorf("reading %s/%s at %d: %w", node, port, off, err)
			}
			if len(b) == 0 {
				return fmt.Errorf("reading %s/%s at %d: nothing below the released end %d", node, port, off, end)
			}
			each(b)
			off += uint64(len(b))
		}
		return nil
	})
}

// parallelBytes is a parallel node's port stream from its trim point.
func parallelBytes(t *testing.T, run *v1.Run, node, port string) []byte {
	t.Helper()
	var out []byte
	readReleased(t, run, node, port, func(start, end uint64) { out = make([]byte, 0, end-start) },
		func(b []byte) { out = append(out, b...) })
	return out
}

// parallelDigest is the length and SHA-256 of a parallel node's port
// stream from its trim point (harness.Digest.Start).
func parallelDigest(t *testing.T, run *v1.Run, node, port string) harness.Digest {
	t.Helper()
	var d harness.Digest
	h := sha256.New()
	readReleased(t, run, node, port, func(start, _ uint64) { h.Reset(); d.Start, d.Len = start, 0 }, func(b []byte) {
		h.Write(b)
		d.Len += uint64(len(b))
	})
	h.Sum(d.SHA256[:0])
	return d
}

// batchState is a parallel node's batches as the store holds them: cuts,
// commit markers and failure records.
func batchState(t *testing.T, run *v1.Run, node string) *batch.State {
	t.Helper()
	var st *batch.State
	withStore(t, func(s *objstore.S3) error {
		var err error
		st, err = batch.Load(context.Background(), s, batchKey(run, node))
		return err
	})
	return st
}
