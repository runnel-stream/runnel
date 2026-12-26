package batch

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/objstore"
	"runnel.stream/runnel/internal/wire"
)

// s3EndpointEnv enables the S3 variant of every store test, as in
// internal/objstore.
var s3EndpointEnv = names.EnvPrefix + "TEST_S3_ENDPOINT"

// eachStore runs f against a fresh Mem and, when s3EndpointEnv is set,
// against a fresh bucket of that S3 endpoint.
func eachStore(t *testing.T, f func(t *testing.T, s objstore.Store)) {
	t.Run("mem", func(t *testing.T) { f(t, objstore.NewMem()) })
	endpoint := os.Getenv(s3EndpointEnv)
	if endpoint == "" {
		return
	}
	t.Run("s3", func(t *testing.T) { f(t, newS3(t, endpoint)) })
}

// newS3 creates a bucket on the MinIO at endpoint (the fixture of
// internal/objstore's TestS3) and removes it, with its objects, when t ends.
func newS3(t *testing.T, endpoint string) objstore.Store {
	t.Helper()
	ctx := context.Background()
	bucket := fmt.Sprintf("%s-batch-test-%d", names.Product, time.Now().UnixNano())
	cfg, err := config.LoadDefaultConfig(ctx,
		config.WithRegion("us-east-1"),
		config.WithCredentialsProvider(credentials.NewStaticCredentialsProvider("minioadmin", "minioadmin", "")),
	)
	require.NoError(t, err)
	client := s3.NewFromConfig(cfg, func(o *s3.Options) {
		o.BaseEndpoint = aws.String(endpoint)
		o.UsePathStyle = true
	})
	_, err = client.CreateBucket(ctx, &s3.CreateBucketInput{Bucket: aws.String(bucket)})
	require.NoError(t, err)
	s, err := objstore.NewS3(ctx, objstore.S3Config{
		Endpoint: endpoint, Region: "us-east-1", Bucket: bucket,
		AccessKey: "minioadmin", SecretKey: "minioadmin", PathStyle: true,
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		objs, err := s.List(ctx, "")
		require.NoError(t, err)
		for _, o := range objs {
			require.NoError(t, s.Delete(ctx, o.Key))
		}
		_, err = client.DeleteBucket(ctx, &s3.DeleteBucketInput{Bucket: aws.String(bucket)})
		require.NoError(t, err)
	})
	return s
}

// counting counts the requests made through it.
type counting struct {
	objstore.Store
	puts, gets, heads, lists, deletes, deleteManys atomic.Int64
}

func (c *counting) PutIfAbsent(ctx context.Context, key string, data []byte, crc uint32) error {
	c.puts.Add(1)
	return c.Store.PutIfAbsent(ctx, key, data, crc)
}

func (c *counting) Get(ctx context.Context, key string) ([]byte, uint32, error) {
	c.gets.Add(1)
	return c.Store.Get(ctx, key)
}

func (c *counting) Head(ctx context.Context, key string) (int64, uint32, error) {
	c.heads.Add(1)
	return c.Store.Head(ctx, key)
}

func (c *counting) List(ctx context.Context, prefix string) ([]objstore.ObjectInfo, error) {
	c.lists.Add(1)
	return c.Store.List(ctx, prefix)
}

// ListPages counts a listing once, whatever its pages, as List does.
func (c *counting) ListPages(ctx context.Context, prefix, after string, fn func([]objstore.ObjectInfo) error) error {
	c.lists.Add(1)
	return c.Store.ListPages(ctx, prefix, after, fn)
}

func (c *counting) Delete(ctx context.Context, key string) error {
	c.deletes.Add(1)
	return c.Store.Delete(ctx, key)
}

// ListDirs counts a listing once, as List does.
func (c *counting) ListDirs(ctx context.Context, prefix string) ([]string, error) {
	c.lists.Add(1)
	return c.Store.ListDirs(ctx, prefix)
}

func (c *counting) DeleteMany(ctx context.Context, keys []string) error {
	c.deleteManys.Add(1)
	return c.Store.DeleteMany(ctx, keys)
}

func output(parts ...string) PortOutput {
	var o PortOutput
	for _, p := range parts {
		crc := wire.CRC32C([]byte(p))
		o.Parts = append(o.Parts, Part{Len: uint64(len(p)), CRC32C: crc})
		o.CRC32C = wire.CRC32CCombine(o.CRC32C, crc, int64(len(p)))
		o.Bytes += uint64(len(p))
	}
	return o
}

func keys(t *testing.T, s objstore.Store, prefix string) []string {
	t.Helper()
	objs, err := s.List(context.Background(), prefix)
	require.NoError(t, err)
	var out []string
	for _, o := range objs {
		out = append(out, strings.TrimPrefix(o.Key, prefix))
	}
	return out
}

func TestCutFirstWriterWins(t *testing.T) {
	eachStore(t, func(t *testing.T, s objstore.Store) {
		ctx := context.Background()
		got, err := Cut(ctx, s, fixture, Range{Start: 0, End: 100})
		require.NoError(t, err)
		require.Equal(t, Range{Start: 0, End: 100}, got)
		got, err = Cut(ctx, s, fixture, Range{Start: 0, End: 150})
		require.NoError(t, err)
		require.Equal(t, Range{Start: 0, End: 100}, got)
		got, err = Cut(ctx, s, fixture, Range{Start: 0, End: 100})
		require.NoError(t, err)
		require.Equal(t, Range{Start: 0, End: 100}, got)

		_, err = Cut(ctx, s, fixture, Range{Start: 100, End: 100})
		require.Error(t, err, "an empty batch")
	})
}

func TestCommitOneWinner(t *testing.T) {
	eachStore(t, func(t *testing.T, s objstore.Store) {
		ctx := context.Background()
		e1, e2 := Execution{Slot: 0, Attempt: 1, Seq: 4}, Execution{Slot: 1, Attempt: 1, Seq: 0}
		c1 := Commit{Execution: e1, Ports: map[string]PortOutput{"out": output("abc", "de"), "err": {}}}
		c2 := Commit{Execution: e2, Ports: map[string]PortOutput{"out": output("xyz")}}

		none, err := LoadCommit(ctx, s, fixture, 0)
		require.NoError(t, err)
		require.Nil(t, none)

		winner, won, err := CommitBatch(ctx, s, fixture, 0, c1)
		require.NoError(t, err)
		require.True(t, won)
		require.Equal(t, c1, winner)

		winner, won, err = CommitBatch(ctx, s, fixture, 0, c2)
		require.NoError(t, err)
		require.False(t, won)
		require.Equal(t, c1, winner)

		winner, won, err = CommitBatch(ctx, s, fixture, 0, c1)
		require.NoError(t, err)
		require.True(t, won, "the same execution committing again wins again")
		require.Equal(t, c1, winner)

		changed := Commit{Execution: e1, Ports: map[string]PortOutput{"out": output("abc")}}
		_, _, err = CommitBatch(ctx, s, fixture, 0, changed)
		require.Error(t, err, "the same execution with different content")

		got, err := LoadCommit(ctx, s, fixture, 0)
		require.NoError(t, err)
		require.Equal(t, &c1, got)
	})
}

func TestPutPartIdempotent(t *testing.T) {
	eachStore(t, func(t *testing.T, s objstore.Store) {
		ctx := context.Background()
		e := Execution{Slot: 2, Attempt: 1, Seq: 9}
		require.NoError(t, PutPart(ctx, s, fixture, 0, e, "out", 0, []byte("hello")))
		require.NoError(t, PutPart(ctx, s, fixture, 0, e, "out", 0, []byte("hello")))
		data, _, err := s.Get(ctx, PartKey(fixture, 0, e, "out", 0))
		require.NoError(t, err)
		require.Equal(t, []byte("hello"), data)

		require.Error(t, PutPart(ctx, s, fixture, 0, e, "out", 1, nil), "an empty part")
		require.Error(t, PutPart(ctx, s, fixture, 0, e, "out", -1, []byte("x")))
		require.Error(t, PutPart(ctx, s, fixture, 0, Execution{Slot: -1}, "out", 1, []byte("x")))
		require.Equal(t, []string{"s2-a1-9/out/00000000000000000000.part"},
			keys(t, s, "runnel/ns1/runs/uid-1/nodes/embed/batches/out/00000000000000000000/"))
	})
}

func TestPutPartConflict(t *testing.T) {
	eachStore(t, func(t *testing.T, s objstore.Store) {
		ctx := context.Background()
		e := Execution{Slot: 2, Attempt: 1, Seq: 9}
		require.NoError(t, PutPart(ctx, s, fixture, 0, e, "out", 0, []byte("hello")))
		require.Error(t, PutPart(ctx, s, fixture, 0, e, "out", 0, []byte("world")))
		data, _, err := s.Get(ctx, PartKey(fixture, 0, e, "out", 0))
		require.NoError(t, err)
		require.Equal(t, []byte("hello"), data)
	})
}

func TestRecordFailureRepeatable(t *testing.T) {
	eachStore(t, func(t *testing.T, s objstore.Store) {
		ctx := context.Background()
		_, err := Cut(ctx, s, fixture, Range{Start: 0, End: 10})
		require.NoError(t, err)
		e := Execution{Slot: 0, Attempt: 2, Seq: 1}
		f := Failure{Execution: e, ExitCode: 3, Message: "boom"}
		require.NoError(t, RecordFailure(ctx, s, fixture, 0, f))
		require.NoError(t, RecordFailure(ctx, s, fixture, 0, f))
		// A second report of the same execution (say the operator's, after
		// the shim's) is accepted; the first record stands.
		require.NoError(t, RecordFailure(ctx, s, fixture, 0, Failure{Execution: e, ExitCode: 137, Message: "OOMKilled"}))

		st, err := Load(ctx, s, fixture)
		require.NoError(t, err)
		require.Equal(t, map[uint64][]Execution{0: {e}}, st.Failures)
		got, err := LoadFailure(ctx, s, fixture, 0, e)
		require.NoError(t, err)
		require.Equal(t, &f, got)
	})
}

// TestFailurePodFlag: a record written for a pod's death report carries
// "pod": true; any other record has no such key.
func TestFailurePodFlag(t *testing.T) {
	eachStore(t, func(t *testing.T, s objstore.Store) {
		ctx := context.Background()
		_, err := Cut(ctx, s, fixture, Range{Start: 0, End: 10})
		require.NoError(t, err)
		pod, shim := Execution{Slot: 0, Attempt: 1, Seq: 1}, Execution{Slot: 1, Attempt: 1, Seq: 1}
		require.NoError(t, RecordFailure(ctx, s, fixture, 0, Failure{Execution: pod, ExitCode: 137, Pod: true}))
		require.NoError(t, RecordFailure(ctx, s, fixture, 0, Failure{Execution: shim, ExitCode: 3}))
		data, _, err := s.Get(ctx, failureKey(fixture, 0, pod))
		require.NoError(t, err)
		require.Contains(t, string(data), `"pod":true`)
		data, _, err = s.Get(ctx, failureKey(fixture, 0, shim))
		require.NoError(t, err)
		require.NotContains(t, string(data), `"pod"`)
		got, err := LoadFailure(ctx, s, fixture, 0, pod)
		require.NoError(t, err)
		require.True(t, got.Pod)
	})
}

func TestLoadFailure(t *testing.T) {
	eachStore(t, func(t *testing.T, s objstore.Store) {
		ctx := context.Background()
		e := Execution{Slot: 1, Attempt: 1, Seq: 0}
		none, err := LoadFailure(ctx, s, fixture, 0, e)
		require.NoError(t, err)
		require.Nil(t, none)

		long := strings.Repeat("ж", 600) // 1200 bytes; 1 KiB falls inside a rune
		require.NoError(t, RecordFailure(ctx, s, fixture, 0, Failure{Execution: e, ExitCode: 1, Message: long}))
		got, err := LoadFailure(ctx, s, fixture, 0, e)
		require.NoError(t, err)
		require.Equal(t, e, got.Execution)
		require.Equal(t, 1, got.ExitCode)
		require.Equal(t, strings.Repeat("ж", 512), got.Message)
		require.True(t, utf8.ValidString(got.Message))
	})
}

func TestReleaseRepeatable(t *testing.T) {
	eachStore(t, func(t *testing.T, s objstore.Store) {
		ctx := context.Background()
		e := Execution{Slot: 0, Attempt: 1, Seq: 2}
		o := output("abc", "de")
		require.NoError(t, release(ctx, s, fixture, "out", 300, 1024, 7, e, o))
		require.NoError(t, release(ctx, s, fixture, "out", 300, 1024, 7, e, o))
		require.ErrorIs(t, release(ctx, s, fixture, "out", 300, 1024, 7, e, output("abc")), errOtherBody)
		require.ErrorIs(t, release(ctx, s, fixture, "out", 300, 1024, 8, e, o), errOtherBody)
		require.Error(t, release(ctx, s, fixture, "out", 300, 1024, 7, Execution{Slot: 1, Attempt: 1}, o))
		// A batch without output on a port still fixes its place.
		require.NoError(t, release(ctx, s, fixture, "out", 305, 2048, 7, e, PortOutput{}))

		dir := "runnel/ns1/runs/uid-1/nodes/embed/ports/out/released/"
		require.Equal(t, []string{
			"00000000000000000300.00000000000000001024",
			"00000000000000000305.00000000000000002048",
		}, keys(t, s, dir))
		data, _, err := s.Get(ctx, releaseKey(fixture, "out", 300, 1024))
		require.NoError(t, err)
		var r releaseRecord
		require.NoError(t, json.Unmarshal(data, &r))
		require.Equal(t, releaseRecord{Execution: e, PortOutput: o, StreamCRC32C: 7}, r)
	})
}

func TestDeleteExecution(t *testing.T) {
	eachStore(t, func(t *testing.T, s objstore.Store) {
		ctx := context.Background()
		_, err := Cut(ctx, s, fixture, Range{Start: 0, End: 100})
		require.NoError(t, err)
		e1, e2 := Execution{Slot: 0, Attempt: 1, Seq: 1}, Execution{Slot: 0, Attempt: 1, Seq: 10}
		for _, e := range []Execution{e1, e2} {
			require.NoError(t, PutPart(ctx, s, fixture, 0, e, "out", 0, []byte("a")))
			require.NoError(t, PutPart(ctx, s, fixture, 0, e, "out", 1, []byte("b")))
			require.NoError(t, PutPart(ctx, s, fixture, 0, e, "err", 0, []byte("c")))
		}
		require.NoError(t, RecordFailure(ctx, s, fixture, 0, Failure{Execution: e1, ExitCode: 2}))

		require.NoError(t, DeleteExecution(ctx, s, fixture, 0, e1))
		require.NoError(t, DeleteExecution(ctx, s, fixture, 0, e1), "nothing left to delete")
		require.Equal(t, []string{
			"cut/00000000000000000000",
			"fail/00000000000000000000/s0-a1-1",
			"out/00000000000000000000/s0-a1-10/err/00000000000000000000.part",
			"out/00000000000000000000/s0-a1-10/out/00000000000000000000.part",
			"out/00000000000000000000/s0-a1-10/out/00000000000000000001.part",
		}, keys(t, s, "runnel/ns1/runs/uid-1/nodes/embed/batches/"))
	})
}

// TestAmbiguousWrite: a PUT that lands but reports an error is an error,
// never a decision; the retry finds its own object and succeeds.
func TestAmbiguousWrite(t *testing.T) {
	ctx := context.Background()
	e := Execution{Slot: 1, Attempt: 2, Seq: 3}
	c := Commit{Execution: e, Ports: map[string]PortOutput{"out": output("abc")}}
	for name, op := range map[string]func(s objstore.Store) error{
		"CommitBatch": func(s objstore.Store) error {
			winner, won, err := CommitBatch(ctx, s, fixture, 0, c)
			if err == nil {
				require.True(t, won)
				require.Equal(t, c, winner)
			}
			return err
		},
		"Cut": func(s objstore.Store) error {
			got, err := Cut(ctx, s, fixture, Range{Start: 0, End: 100})
			if err == nil {
				require.Equal(t, Range{Start: 0, End: 100}, got)
			}
			return err
		},
		"PutPart": func(s objstore.Store) error {
			return PutPart(ctx, s, fixture, 0, e, "out", 0, []byte("abc"))
		},
		"RecordFailure": func(s objstore.Store) error {
			return RecordFailure(ctx, s, fixture, 0, Failure{Execution: e, ExitCode: 1, Message: "x"})
		},
	} {
		t.Run(name, func(t *testing.T) {
			m := objstore.NewMem()
			m.PutSucceedsButReportsError(1)
			require.Error(t, op(m), "the first write landed but reported an error")
			require.NoError(t, op(m), "the retry")
		})
	}

	got, err := LoadCommit(ctx, func() objstore.Store {
		m := objstore.NewMem()
		m.PutSucceedsButReportsError(1)
		_, _, err := CommitBatch(ctx, m, fixture, 0, c)
		require.Error(t, err)
		return m
	}(), fixture, 0)
	require.NoError(t, err)
	require.Equal(t, &c, got, "the marker that landed is the one committed")
}

// TestCommitUnreadableMarker: when the marker exists but cannot be read or
// decoded, CommitBatch and Cut return an error, never a winner.
func TestCommitUnreadableMarker(t *testing.T) {
	ctx := context.Background()
	e := Execution{Slot: 0, Attempt: 1, Seq: 0}
	c := Commit{Execution: e, Ports: map[string]PortOutput{"out": output("abc")}}
	raw := func(m *objstore.Mem, key, body string) {
		require.NoError(t, m.PutIfAbsent(ctx, key, []byte(body), wire.CRC32C([]byte(body))))
	}
	for name, setup := range map[string]func(m *objstore.Mem){
		"not JSON": func(m *objstore.Mem) {
			raw(m, commitKey(fixture, 0), "{not json")
			raw(m, cutKey(fixture, 0), "{not json")
		},
		"malformed execution": func(m *objstore.Mem) {
			raw(m, commitKey(fixture, 0), `{"execution":"s0-a1-0/.."}`)
			raw(m, cutKey(fixture, 0), `{"end":"x"}`)
		},
		"crc mismatch on read": func(m *objstore.Mem) {
			_, _, err := CommitBatch(ctx, m, fixture, 0, Commit{Execution: Execution{Slot: 9}})
			require.NoError(t, err)
			_, err = Cut(ctx, m, fixture, Range{Start: 0, End: 50})
			require.NoError(t, err)
			m.FailNext("get", 2, errors.New("objstore: crc32c mismatch"))
		},
	} {
		t.Run(name, func(t *testing.T) {
			m := objstore.NewMem()
			setup(m)
			winner, won, err := CommitBatch(ctx, m, fixture, 0, c)
			require.Error(t, err)
			require.False(t, won)
			require.Equal(t, Commit{}, winner)
			_, err = Cut(ctx, m, fixture, Range{Start: 0, End: 100})
			require.Error(t, err)
		})
	}
}
